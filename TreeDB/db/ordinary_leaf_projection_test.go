package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/leafrefscan"
	"github.com/snissn/gomap/TreeDB/page"
)

func assertOrdinaryRawCensusWithSystem(t *testing.T, d *DB) {
	t.Helper()
	snap := d.AcquireSnapshot()
	defer snap.Close()
	want := map[uint32]uint64{}
	if err := leafrefscan.WalkRoots(context.Background(), []uint64{snap.state.RootPageID, snap.state.SystemRootPageID}, snap.idx.pager.Get, nil, func(ptr page.LeafLogPtr) error {
		want[ptr.ValueLogFileID()]++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tracker := d.valueLogRefTracker
	tracker.mu.RLock()
	got := tracker.rawCounts.toMap()
	valid := tracker.rawValid && tracker.rawCommitSeq == snap.state.CommitSeq && tracker.rawUserRoot == snap.state.RootPageID && tracker.rawSystemRoot == snap.state.SystemRootPageID
	tracker.mu.RUnlock()
	if !valid || !maps.Equal(got, want) {
		t.Fatalf("raw census valid=%v got=%v want=%v", valid, got, want)
	}
}

func TestOrdinaryRawProjectionAllowsInlineSystemRootMetadata(t *testing.T) {
	for _, freshSystemPagerLeaves := range []bool{false, true} {
		name := "outer_leaf_system_root"
		if freshSystemPagerLeaves {
			name = "pager_leaf_system_root"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, err := Open(Options{
				Dir:                        dir,
				Durability:                 DurabilityWALOffRelaxed,
				DisableBackgroundPrune:     true,
				IndexOuterLeavesInValueLog: true,
				FreshSystemPagerLeaves:     freshSystemPagerLeaves,
				LeafPrefixCompression:      true,
				IndexColumnarLeaves:        true,
				IndexPackedValuePtr:        true,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
			leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
			d.SetLeafPageLog(leafLog)
			t.Cleanup(func() { closeNoErr(t, leafLog) })
			t.Cleanup(func() { closeNoErr(t, d) })

			putRound := func(round int) {
				t.Helper()
				b := d.NewBatch()
				defer b.Close()
				for i := 0; i < 600; i++ {
					if err := b.Set([]byte(fmt.Sprintf("key/%05d", i)), bytes.Repeat([]byte{byte(round)}, 128)); err != nil {
						t.Fatal(err)
					}
				}
				if err := b.WriteSync(); err != nil {
					t.Fatal(err)
				}
			}

			// Bootstrap initial data and establish the ordinary raw census.
			putRound(1)
			assertOrdinaryRawCensusWithSystem(t, d)

			// Publish inline metadata (e.g., dict/template entries with no FlagPointer
			// and no collection descriptor prefix) into SystemRootPageID.
			if err := d.ApplySystemOps([]SystemKVOp{
				{Key: SystemDictBytesKey(1), Value: append([]byte{SystemDictEncodingInline}, bytes.Repeat([]byte("d"), 64)...)},
				{Key: SystemTemplateDefKey(1), Value: []byte("inline-template-metadata")},
			}, true); err != nil {
				t.Fatalf("ApplySystemOps inline metadata: %v", err)
			}

			// The updated SystemRootPageID is still a single inline non-descriptor leaf
			// (either pager-backed or 1-child leaf_vlog), so eligibility must hold.
			idx := d.idx.Load()
			d.mu.RLock()
			meta := d.meta
			d.mu.RUnlock()
			if ok, _, _ := d.ordinaryRawRootEligibleWithReader(idx, meta.UserRootPageID, meta.SystemRootPageID, nil); !ok {
				t.Fatalf("expected ordinaryRawRootEligibleWithReader=true for inline-only SystemRootPageID")
			}

			// The first user-tree flush after a SystemRootPageID transition re-captures
			// the ordinary raw census for the new SystemRootPageID.
			putRound(2)
			assertOrdinaryRawCensusWithSystem(t, d)

			// All subsequent ordinary user-tree flushes must hit projectOrdinaryRawReferences
			// without firing testScanCandidateExternalReferencesHook.
			scans := 0
			restore := d.SetScanCandidateExternalReferencesHookForTesting(func() { scans++ })
			defer restore()

			for round := 3; round <= 5; round++ {
				putRound(round)
				assertOrdinaryRawCensusWithSystem(t, d)
			}
			if scans != 0 {
				t.Fatalf("ordinary user-tree flushes after inline SystemRootPageID metadata performed %d full candidate scans, want 0", scans)
			}
			assertCandidateTrackerMatchesFullScan(t, d)
		})
	}
}

func TestOrdinaryRawRootEligibleRejectsUnsafeSystemRoots(t *testing.T) {
	t.Run("flag_pointer_in_system_root", func(t *testing.T) {
		d, _ := openLeafGenerationGCTestDB(t)

		ptr := appendPointersInNewSegment(t, d.dir, 0, 1, 90_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("sys-pointer-val"), 32)
		})[0]
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		if err := d.ApplySystemOps([]SystemKVOp{
			{Key: SystemDictBytesKey(2), ValuePtr: ptr, IsPointer: true},
		}, true); err != nil {
			t.Fatalf("ApplySystemOps pointer: %v", err)
		}

		idx := d.idx.Load()
		d.mu.RLock()
		meta := d.meta
		d.mu.RUnlock()
		if ok, _, _ := d.ordinaryRawRootEligibleWithReader(idx, meta.UserRootPageID, meta.SystemRootPageID, nil); ok {
			t.Fatalf("expected ordinaryRawRootEligible=false when SystemRootPageID contains FlagPointer")
		}
	})

	t.Run("collection_descriptor_in_system_root", func(t *testing.T) {
		for _, prefix := range []string{collectionRootDescriptorPrefix, collectionRootOverlayDescriptorPrefix} {
			t.Run(prefix, func(t *testing.T) {
				d, _ := openLeafGenerationGCTestDB(t)

				var rootVal [8]byte
				binary.BigEndian.PutUint64(rootVal[:], 0)
				if err := d.ApplySystemOps([]SystemKVOp{
					{Key: []byte(prefix + "testcol"), Value: rootVal[:]},
				}, true); err != nil {
					t.Fatalf("ApplySystemOps descriptor: %v", err)
				}

				idx := d.idx.Load()
				d.mu.RLock()
				meta := d.meta
				d.mu.RUnlock()
				if ok, _, _ := d.ordinaryRawRootEligibleWithReader(idx, meta.UserRootPageID, meta.SystemRootPageID, nil); ok {
					t.Fatalf("expected ordinaryRawRootEligible=false when SystemRootPageID contains descriptor prefix %q", prefix)
				}
			})
		}
	})

	t.Run("internal_node_system_root", func(t *testing.T) {
		d, _ := openLeafGenerationGCTestDB(t)

		// Insert enough inline system entries to force SystemRootPageID to split into a multi-leaf internal node.
		ops := make([]SystemKVOp, 0, 40)
		for i := 0; i < 40; i++ {
			ops = append(ops, SystemKVOp{
				Key:   []byte(fmt.Sprintf("meta/inline/%04d", i)),
				Value: bytes.Repeat([]byte{'m'}, 200),
			})
		}
		if err := d.ApplySystemOps(ops, true); err != nil {
			t.Fatalf("ApplySystemOps split: %v", err)
		}

		idx := d.idx.Load()
		d.mu.RLock()
		meta := d.meta
		d.mu.RUnlock()
		if ok, _, _ := d.ordinaryRawRootEligibleWithReader(idx, meta.UserRootPageID, meta.SystemRootPageID, nil); ok {
			t.Fatalf("expected ordinaryRawRootEligible=false when SystemRootPageID is a multi-leaf internal node")
		}
	})

	t.Run("system_root_change_rejects_projection", func(t *testing.T) {
		d, _ := openLeafGenerationGCTestDB(t)

		b := d.NewBatch()
		for i := 0; i < 400; i++ {
			if err := b.Set([]byte(fmt.Sprintf("k/%04d", i)), bytes.Repeat([]byte{'a'}, 128)); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatal(err)
		}
		_ = b.Close()
		assertOrdinaryRawCensus(t, d)

		idx := d.idx.Load()
		d.mu.RLock()
		meta := d.meta
		d.mu.RUnlock()

		// Construct a synthetic next meta whose SystemRootPageID differs from tracker.rawSystemRoot.
		next := meta
		next.CommitSeq++
		next.SystemRootPageID = meta.UserRootPageID
		delta := &valueLogRefDelta{
			rawExact:   true,
			rawIndexID: idx.id,
			rawInput:   meta.UserRootPageID,
			rawOutput:  next.UserRootPageID,
		}
		var cand candidateValueLogRefCountsV1
		_, ok, err := d.projectOrdinaryRawReferences(idx, next, delta, &cand)
		if err != nil {
			t.Fatalf("projectOrdinaryRawReferences: %v", err)
		}
		if ok {
			t.Fatalf("expected projectOrdinaryRawReferences=false when SystemRootPageID changed")
		}
	})
}
