package db

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestScanCandidateExternalReferencesSinglePassWhenNoExtraCollectionRoots(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)

	ptr := appendPointersInNewSegment(t, db.dir, 0, 1, 510_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("single-pass-candidate-scan|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	writeLeafGenerationKeys(t, db, "outer", 512, 's')
	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("ptr/key"), ptr); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	var scanCalls atomic.Int64
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scanCalls.Add(1)
	})
	defer restore()

	var scanned candidateValueLogRefCountsV1
	refs, err := db.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
	if err != nil {
		t.Fatalf("scanCandidateExternalReferencesWithCountsAndLimitsV1: %v", err)
	}
	defer scanned.counts.close()
	defer scanned.rawCounts.close()

	if got := scanCalls.Load(); got != 1 {
		t.Fatalf("maintenanceReachabilityScan calls=%d want 1 when no extra collection roots exist", got)
	}
	if _, ok := refs[ptr.FileID]; !ok {
		t.Fatalf("expected value-log file %d in references %v", ptr.FileID, refs)
	}
	if got := scanned.counts.get(ptr.FileID); got != 1 {
		t.Fatalf("scanned count for file %d = %d want 1", ptr.FileID, got)
	}
}

func TestScanCandidateExternalReferencesPreservesMultiRootAndUnregisteredRetry(t *testing.T) {
	t.Run("unregistered_producer_segment_retry", func(t *testing.T) {
		db, _ := openLeafGenerationGCTestDB(t)
		writeLeafGenerationKeys(t, db, "outer", 256, 'u')

		// Create a segment on disk and write a pointer to it, WITHOUT calling RefreshValueLogSet.
		ptr := appendPointersInNewSegment(t, db.dir, 0, 7, 520_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("unregistered-producer|"), 32)
		})[0]

		b := db.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("ptr/unreg"), ptr); err != nil {
			t.Fatalf("SetPointer: %v", err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync: %v", err)
		}
		closeNoErr(t, b)

		// Build a fresh snapshot whose ValueLogSet does NOT yet include ptr.FileID
		// by constructing a filtered copy of the snapshot state.
		snap := db.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer closeNoErr(t, snap)

		// Verify via a snapshot with a stripped ValueLogSet that ErrFileNotFound
		// triggers registerValuePointers + rebind + retry and succeeds.
		origSet := snap.state.ValueLogSet
		if origSet != nil {
			if snap.vlogPinned {
				// Keep origSet pinned for the duration of this test so its
				// *valuelog.File entries remain valid while snap temporarily
				// holds the synthetic filtered set, and clear snap.vlogPinned
				// so rebindCandidateValueLogSetWithLimitsV1 does not try to
				// release the synthetic set back to valueLogManager.
				defer func(s *valuelog.Set) {
					if err := db.valueLogManager.Release(s); err != nil {
						t.Errorf("Release origSet: %v", err)
					}
				}(origSet)
				snap.vlogPinned = false
			}
			stateCopy := *snap.state
			filteredFiles := make(map[uint32]*valuelog.File, len(origSet.Files))
			for id, f := range origSet.Files {
				if id != ptr.FileID {
					filteredFiles[id] = f
				}
			}
			emptySet := &valuelog.Set{Files: filteredFiles}
			stateCopy.ValueLogSet = emptySet
			snap.state = &stateCopy
			snap.reader.reconfigure(emptySet, db.leafPageReadCache)
		}

		var scanned candidateValueLogRefCountsV1
		refs, err := db.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
		if err != nil {
			t.Fatalf("scanCandidateExternalReferencesWithCountsAndLimitsV1 unregistered retry: %v", err)
		}
		defer scanned.counts.close()
		defer scanned.rawCounts.close()

		if _, ok := refs[ptr.FileID]; !ok {
			t.Fatalf("expected unregistered file %d in references %v", ptr.FileID, refs)
		}
		if got := scanned.counts.get(ptr.FileID); got != 1 {
			t.Fatalf("scanned count for file %d = %d want 1", ptr.FileID, got)
		}
	})

	t.Run("multi_root_collection_descriptor_discovery", func(t *testing.T) {
		db, _ := openLeafGenerationGCTestDB(t)
		ptr := appendPointersInNewSegment(t, db.dir, 0, 9, 530_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("collection-root-value|"), 32)
		})[0]
		if err := db.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		// Allocate a standalone leaf page as a collection root containing ptr.
		idx := db.idx.Load()
		colRootID, err := idx.allocator.Alloc(0)
		if err != nil {
			t.Fatalf("Alloc collection root: %v", err)
		}
		buf, err := idx.pager.GetForWrite(colRootID)
		if err != nil {
			t.Fatalf("GetForWrite: %v", err)
		}
		n := node.NewNode(buf)
		n.SetPageID(colRootID)
		n.SetType(page.PageTypeLeaf)
		if err := n.AddLeafEntry([]byte("col/k"), nil, node.FlagPointer, ptr); err != nil {
			t.Fatalf("AddLeafEntry: %v", err)
		}
		n.UpdateChecksum()

		var rootVal [8]byte
		binary.BigEndian.PutUint64(rootVal[:], colRootID)
		if err := db.ApplySystemOps([]SystemKVOp{
			{Key: []byte(collectionRootDescriptorPrefix + "col1"), Value: rootVal[:]},
		}, true); err != nil {
			t.Fatalf("ApplySystemOps collection descriptor: %v", err)
		}

		snap := db.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer closeNoErr(t, snap)

		var scanned candidateValueLogRefCountsV1
		refs, err := db.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
		if err != nil {
			t.Fatalf("scanCandidateExternalReferencesWithCountsAndLimitsV1 multi-root: %v", err)
		}
		defer scanned.counts.close()
		defer scanned.rawCounts.close()

		if _, ok := refs[ptr.FileID]; !ok {
			t.Fatalf("expected collection-root file %d in references %v", ptr.FileID, refs)
		}
		if got := scanned.counts.get(ptr.FileID); got != 1 {
			t.Fatalf("scanned count for collection file %d = %d want 1", ptr.FileID, got)
		}
		_ = fmt.Sprint(colRootID)
	})
}
