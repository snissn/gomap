package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/page"
)

// detachableSealedLaneTestLeafLog models a multi-lane leaf page log where one
// worker lane remains parked on an already-sealed leaf segment until
// DetachSealedLeafPageLogSegments detaches it, after which appends land in the
// active/next writable segment.
type detachableSealedLaneTestLeafLog struct {
	mu           sync.Mutex
	sealedLane   *rewriteWriter
	activeLane   *rewriteWriter
	useSealed    bool
	detached     bool
	sealedRawID  uint32
	activeRotate func() error
}

func (l *detachableSealedLaneTestLeafLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.useSealed && !l.detached && l.sealedLane != nil {
		return l.sealedLane.AppendLeafPage(leafPage)
	}
	return l.activeLane.AppendLeafPage(leafPage)
}

func (l *detachableSealedLaneTestLeafLog) Flush() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var err error
	if l.sealedLane != nil && !l.detached {
		err = errors.Join(err, l.sealedLane.Flush())
	}
	if l.activeLane != nil {
		err = errors.Join(err, l.activeLane.Flush())
	}
	return err
}

func (l *detachableSealedLaneTestLeafLog) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var err error
	if l.sealedLane != nil && !l.detached {
		err = errors.Join(err, l.sealedLane.Sync())
	}
	if l.activeLane != nil {
		err = errors.Join(err, l.activeLane.Sync())
	}
	return err
}

func (l *detachableSealedLaneTestLeafLog) CurrentValueLogSegment() (string, uint32, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.useSealed && !l.detached && l.sealedLane != nil {
		return l.sealedLane.CurrentValueLogSegment()
	}
	return l.activeLane.CurrentValueLogSegment()
}

func (l *detachableSealedLaneTestLeafLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []LeafPageLogSegment
	if l.sealedLane != nil && !l.detached {
		if p, id, ok := l.sealedLane.CurrentValueLogSegment(); ok && p != "" && id != 0 {
			out = append(out, LeafPageLogSegment{Path: p, FileID: id})
		}
	}
	if l.activeLane != nil {
		if p, id, ok := l.activeLane.CurrentValueLogSegment(); ok && p != "" && id != 0 {
			out = append(out, LeafPageLogSegment{Path: p, FileID: id})
		}
	}
	return out, nil
}

func (l *detachableSealedLaneTestLeafLog) DetachSealedLeafPageLogSegments(sealedRawFileIDs map[uint32]struct{}) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.detached || l.sealedLane == nil {
		return nil
	}
	if _, ok := sealedRawFileIDs[l.sealedRawID]; !ok {
		return nil
	}
	err := l.sealedLane.Flush()
	err = errors.Join(err, l.sealedLane.Sync(), l.sealedLane.Close())
	l.detached = true
	l.useSealed = false
	return err
}

func (l *detachableSealedLaneTestLeafLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var err error
	if l.sealedLane != nil && !l.detached {
		err = errors.Join(err, l.sealedLane.Close())
		l.detached = true
	}
	if l.activeLane != nil {
		err = errors.Join(err, l.activeLane.Close())
	}
	return err
}

var (
	_ LeafPageLog                       = (*detachableSealedLaneTestLeafLog)(nil)
	_ LeafPageLogCurrentSegmentProvider = (*detachableSealedLaneTestLeafLog)(nil)
	_ LeafPageLogSealedSegmentDetacher  = (*detachableSealedLaneTestLeafLog)(nil)
)

func TestOptimisticBatchWriteAbortsWhenLeafGenerationGCRetiresAppendedSegment(t *testing.T) {
	cases := []struct {
		name           string
		commandWAL     bool
		pinWithSnap    bool
		wantStateAfter string
	}{
		{
			name:           "non_command_wal_retiring",
			commandWAL:     false,
			pinWithSnap:    true,
			wantStateAfter: leafGenerationStateRetiring,
		},
		{
			name:           "non_command_wal_deleted",
			commandWAL:     false,
			pinWithSnap:    false,
			wantStateAfter: leafGenerationStateDeleted,
		},
		{
			name:           "command_wal_retiring",
			commandWAL:     true,
			pinWithSnap:    true,
			wantStateAfter: leafGenerationStateRetiring,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{
				Dir:                        dir,
				Durability:                 DurabilityWALOffRelaxed,
				DisableBackgroundPrune:     true,
				IndexOuterLeavesInValueLog: true,
				LeafPrefixCompression:      true,
				IndexColumnarLeaves:        true,
				IndexPackedValuePtr:        true,
			}
			if tc.commandWAL {
				opts.Durability = DurabilityDurable
				opts.CommandWAL = true
			}
			db, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			closed := false
			defer func() {
				if !closed {
					closeNoErr(t, db)
				}
			}()

			// Lane A owns segment 1; lane B starts at segment 2.
			laneA := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
			laneA.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
			laneB := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
			laneB.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)

			leafLog := &detachableSealedLaneTestLeafLog{
				sealedLane: laneA,
				activeLane: laneB,
				useSealed:  true,
			}
			db.SetLeafPageLog(leafLog)
			defer func() {
				_ = leafLog.Close()
			}()

			// Commit 1 writes outer leaves into segment 1 (laneA).
			writeLeafGenerationKeys(t, db, "k", 64, 'a')
			_, fileID1 := currentLeafSegmentOrFatal(t, laneA)
			rawFileID1 := page.ValueLogSegmentID(fileID1)
			var heldSnap *Snapshot
			if tc.pinWithSnap {
				// Pin gen 1 while it is still live so GC transitions it to
				// retiring (not deleted), matching the manifest.durable rev=68 shape.
				heldSnap = db.AcquireSnapshot()
				if heldSnap == nil {
					t.Fatal("AcquireSnapshot returned nil")
				}
				defer func() {
					if heldSnap != nil {
						closeNoErr(t, heldSnap)
					}
				}()
			}
			leafLog.mu.Lock()
			leafLog.sealedRawID = rawFileID1
			// Switch to laneB so segment 2 becomes writable and segment 1 becomes sealed.
			leafLog.useSealed = false
			leafLog.mu.Unlock()

			// Overwrite all keys into segment 2 (laneB) across multiple commits so
			// segment 1 has zero live pages in the visible root (and both durable
			// slots advance past segment 1 when pinWithSnap is false).
			for round := byte('b'); round <= 'e'; round++ {
				writeLeafGenerationKeys(t, db, "k", 64, round)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint after overwrites: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("second Checkpoint after overwrites: %v", err)
			}

			// Verify gen 1 is currently sealed in the manifest.
			db.mu.RLock()
			gen1Before := findLeafGenerationByFileID(t, db.leafGenerationManifest, rawFileID1)
			db.mu.RUnlock()
			if gen1Before.State != leafGenerationStateSealed {
				t.Fatalf("gen1 state before race=%q, want %q", gen1Before.State, leafGenerationStateSealed)
			}

			// Park the worker lane back on the already-sealed segment 1 (just like
			// an idle cachingLeafPageLogGroup worker lane before DetachSealedCurrentWriters).
			leafLog.mu.Lock()
			leafLog.useSealed = true
			leafLog.mu.Unlock()

			var gcTriggered atomic.Bool
			var gcErr error
			db.testWhileOptimisticPublishPrepareUnlockedHook = func() {
				if !gcTriggered.CompareAndSwap(false, true) {
					return
				}
				// Runs while Batch.writeOptimistic has dropped writeMu.RUnlock()
				// AFTER z.Apply already appended outer-leaf pages into sealed segment 1.
				_, gcErr = db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
					DetachSealedCurrentWriters: true,
				})
			}
			defer func() {
				db.testWhileOptimisticPublishPrepareUnlockedHook = nil
			}()

			// Optimistic write: attempt 1 appends to sealed segment 1, drops writeMu
			// during prepareFlushApplyPublish, GC detaches and retires/deletes segment 1,
			// and writeOptimistic MUST detect leafGenerationStateVersion mismatch,
			// abort its stale candidate, and retry onto laneB (segment 2).
			writeLeafGenerationKeys(t, db, "k", 64, 'z')

			if !gcTriggered.Load() {
				t.Fatal("expected optimistic publish-prepare hook to trigger LeafGenerationGC")
			}
			if gcErr != nil {
				t.Fatalf("LeafGenerationGC during optimistic prepare: %v", gcErr)
			}

			if heldSnap != nil {
				closeNoErr(t, heldSnap)
				heldSnap = nil
			}

			// Verify segment 1 transitioned to retiring or deleted (or pruned).
			db.mu.RLock()
			var foundGen1 bool
			var gen1State string
			for _, gen := range db.leafGenerationManifest.Generations {
				for _, fid := range gen.FileIDs {
					if fid == rawFileID1 {
						foundGen1 = true
						gen1State = gen.State
					}
				}
			}
			db.mu.RUnlock()
			if foundGen1 && gen1State != tc.wantStateAfter {
				t.Fatalf("gen1 state after race=%q, want %q", gen1State, tc.wantStateAfter)
			}

			// Rotate laneB to a brand-new segment 3 and publish another durable
			// commit so bindPublicationLeafManifest MUST replace the durable manifest
			// from db.leafGenerationManifest and verify every reachable leaf file is covered.
			if err := laneB.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf laneB: %v", err)
			}
			writeLeafGenerationKeys(t, db, "k", 64, 'w')

			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint after rotation: %v", err)
			}
			closeNoErr(t, db)
			closed = true
			_ = leafLog.Close()

			// Reopen and verify every key matches the final committed value.
			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen Open: %v", err)
			}
			defer closeNoErr(t, reopened)
			wantVal := bytes.Repeat([]byte{'w'}, 32)
			for i := 0; i < 64; i++ {
				key := []byte(fmt.Sprintf("k-%04d", i))
				got, err := reopened.Get(key)
				if err != nil {
					t.Fatalf("reopened.Get(%q): %v", key, err)
				}
				if !bytes.Equal(got, wantVal) {
					t.Fatalf("reopened.Get(%q)=%x, want %x", key, got, wantVal)
				}
			}
		})
	}
}

func TestOptimisticOrderedRootGroupPublishAbortsWhenLeafGenerationGCRetiresAppendedSegment(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			closeNoErr(t, db)
		}
	}()

	laneA := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	laneA.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	laneB := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	laneB.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)

	leafLog := &detachableSealedLaneTestLeafLog{
		sealedLane: laneA,
		activeLane: laneB,
		useSealed:  true,
	}
	db.SetLeafPageLog(leafLog)
	defer func() {
		_ = leafLog.Close()
	}()

	// Seed system root and a collection root in segment 1 (laneA).
	const rootKey = "collections/root/items/primary"
	publishCollectionKeys := func(baseRoot uint64, fill byte) uint64 {
		t.Helper()
		b := batch.New(nil, db.InlineThreshold())
		defer b.Close()
		for i := 0; i < 64; i++ {
			k := []byte(fmt.Sprintf("item-%04d", i))
			v := bytes.Repeat([]byte{fill}, 32)
			if err := b.Set(k, v); err != nil {
				t.Fatalf("batch.Set: %v", err)
			}
		}
		_, roots, err := db.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
			[]OrderedRootDeltaBatchPublishInput{{
				BaseRoot: baseRoot,
				Delta:    b,
			}},
			func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
				var encoded [8]byte
				binary.BigEndian.PutUint64(encoded[:], rootIDs[0])
				sysBatch := batch.New(nil, db.InlineThreshold())
				if err := sysBatch.Set([]byte(rootKey), encoded[:]); err != nil {
					_ = sysBatch.Close()
					return nil, err
				}
				return newOrderedRootDeltaBatchIterator(sysBatch, true), nil
			},
		)
		if err != nil {
			t.Fatalf("PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder: %v", err)
		}
		if len(roots) != 1 || roots[0] == 0 {
			t.Fatalf("unexpected roots=%v", roots)
		}
		return roots[0]
	}

	colRoot := publishCollectionKeys(0, 'a')
	_, fileID1 := currentLeafSegmentOrFatal(t, laneA)
	rawFileID1 := page.ValueLogSegmentID(fileID1)
	// Pin segment 1 while it is live so GC transitions it to retiring.
	heldSnap := db.AcquireSnapshot()
	if heldSnap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() {
		if heldSnap != nil {
			closeNoErr(t, heldSnap)
		}
	}()
	leafLog.mu.Lock()
	leafLog.sealedRawID = rawFileID1
	leafLog.useSealed = false
	leafLog.mu.Unlock()

	for round := byte('b'); round <= 'e'; round++ {
		colRoot = publishCollectionKeys(colRoot, round)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	leafLog.mu.Lock()
	leafLog.useSealed = true
	leafLog.mu.Unlock()

	var gcTriggered atomic.Bool
	var gcErr error
	db.testWhileOptimisticPublishPrepareUnlockedHook = func() {
		if !gcTriggered.CompareAndSwap(false, true) {
			return
		}
		_, gcErr = db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
			DetachSealedCurrentWriters: true,
		})
	}
	defer func() {
		db.testWhileOptimisticPublishPrepareUnlockedHook = nil
	}()

	colRoot = publishCollectionKeys(colRoot, 'z')
	if !gcTriggered.Load() {
		t.Fatal("expected ordered-root optimistic hook to trigger LeafGenerationGC")
	}
	if gcErr != nil {
		t.Fatalf("LeafGenerationGC during ordered-root optimistic prepare: %v", gcErr)
	}
	closeNoErr(t, heldSnap)
	heldSnap = nil

	if err := laneB.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf laneB: %v", err)
	}
	colRoot = publishCollectionKeys(colRoot, 'w')

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("final Checkpoint: %v", err)
	}
	closeNoErr(t, db)
	closed = true
	_ = leafLog.Close()

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}
	defer closeNoErr(t, reopened)
	snap := reopened.AcquireSnapshot()
	if snap == nil {
		t.Fatal("reopened AcquireSnapshot nil")
	}
	defer closeNoErr(t, snap)
	wantVal := bytes.Repeat([]byte{'w'}, 32)
	for i := 0; i < 64; i++ {
		key := []byte(fmt.Sprintf("item-%04d", i))
		got, err := snap.GetAtRoot(colRoot, key)
		if err != nil {
			t.Fatalf("GetAtRoot(%q): %v", key, err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("GetAtRoot(%q)=%x, want %x", key, got, wantVal)
		}
	}
}

func TestLeafGenerationGCManifestUpdatesRaceFreeWithConcurrentReaders(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	writeLeafGenerationKeys(t, db, "k", 64, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1: %v", err)
	}
	writeLeafGenerationKeys(t, db, "k", 64, 'b')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				db.mu.RLock()
				if db.leafGenerationManifest != nil {
					_ = len(db.leafGenerationManifest.Generations)
				}
				db.mu.RUnlock()
				if st := db.State(); st != nil && st.LeafGenerations != nil {
					_ = st.LeafGenerations.CurrentGenerationID
				}
			}
		}()
	}

	for i := 0; i < 6; i++ {
		if err := leafLog.rotateLeaf(); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("rotateLeaf %d: %v", i, err)
		}
		writeLeafGenerationKeys(t, db, "k", 64, byte('c'+i))
		if _, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("LeafGenerationGC %d: %v", i, err)
		}
	}

	close(stop)
	wg.Wait()
}
