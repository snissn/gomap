package db

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

type parallel7054NonConcurrentLeafLog struct{}

func (parallel7054NonConcurrentLeafLog) AppendLeafPage([]byte) (page.LeafLogPtr, error) {
	return page.LeafLogPtr{}, errors.New("unsupported")
}
func (parallel7054NonConcurrentLeafLog) Flush() error { return nil }
func (parallel7054NonConcurrentLeafLog) Sync() error  { return nil }

type parallel7054ConcurrentRecLenLeafLog struct {
	parallel7054NonConcurrentLeafLog
}

func (parallel7054ConcurrentRecLenLeafLog) ConcurrentLeafPageAppends() bool { return true }
func (parallel7054ConcurrentRecLenLeafLog) LastLeafPageRecordLength() uint32 {
	return 64
}

type parallel7054LaneTrackingLeafLog struct {
	mu       sync.Mutex
	lanesHit map[int]int
}

func (l *parallel7054LaneTrackingLeafLog) AppendLeafPage([]byte) (page.LeafLogPtr, error) {
	return page.LeafLogPtr{FileID: page.ValueLogFileID(1), Offset: 16}, nil
}
func (l *parallel7054LaneTrackingLeafLog) Flush() error                    { return nil }
func (l *parallel7054LaneTrackingLeafLog) Sync() error                     { return nil }
func (l *parallel7054LaneTrackingLeafLog) ConcurrentLeafPageAppends() bool { return true }
func (l *parallel7054LaneTrackingLeafLog) LeafPageLogLane(workerIndex int) (LeafPageLog, bool) {
	l.mu.Lock()
	if l.lanesHit == nil {
		l.lanesHit = make(map[int]int)
	}
	l.lanesHit[workerIndex]++
	l.mu.Unlock()
	return l, true
}

func TestSupportsConcurrentNativeOrderedRootBuilds7054(t *testing.T) {
	t.Run("pager-leaves", func(t *testing.T) {
		database, err := Open(Options{Dir: t.TempDir(), Durability: DurabilityWALOffRelaxed, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()
		group, err := database.BeginRootPublicationBuildGroup()
		if err != nil {
			t.Fatal(err)
		}
		defer group.Close()
		if !group.SupportsConcurrentNativeOrderedRootBuilds() {
			t.Fatal("expected pager-leaf build group to support concurrent native ordered root builds")
		}
		restore := durabilitycut.Install(func(durabilitycut.Event) error { return nil })
		defer restore()
		if group.SupportsConcurrentNativeOrderedRootBuilds() {
			t.Fatal("expected durabilitycut.Enabled() to disable concurrent native ordered root builds")
		}
	})

	t.Run("outer-leaves-standalone-lane-group", func(t *testing.T) {
		dir := t.TempDir()
		database, err := Open(Options{Dir: dir, Durability: DurabilityWALOffRelaxed, DisableBackgroundPrune: true, IndexOuterLeavesInValueLog: true})
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()
		leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{Compression: ValueLogCompressionOff})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = leafLog.Close() }()
		database.SetLeafPageLog(leafLog)

		group, err := database.BeginRootPublicationBuildGroup()
		if err != nil {
			t.Fatal(err)
		}
		defer group.Close()
		if !group.SupportsConcurrentNativeOrderedRootBuilds() {
			t.Fatal("expected standalone wrapped lane group to support concurrent native ordered root builds")
		}
	})

	t.Run("outer-leaves-raw-nonconcurrent-and-reclen-rejected", func(t *testing.T) {
		database, err := Open(Options{Dir: t.TempDir(), Durability: DurabilityWALOffRelaxed, DisableBackgroundPrune: true, IndexOuterLeavesInValueLog: true})
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()

		database.setLeafPageLogRaw(parallel7054NonConcurrentLeafLog{})
		group, err := database.BeginRootPublicationBuildGroup()
		if err != nil {
			t.Fatal(err)
		}
		if group.SupportsConcurrentNativeOrderedRootBuilds() {
			_ = group.Close()
			t.Fatal("expected non-concurrent raw leaf log to reject concurrent native ordered root builds")
		}
		if err := group.Close(); err != nil {
			t.Fatal(err)
		}

		wrappedRecLen := &leafPageLogWithRecordLengthHints{db: database, inner: parallel7054ConcurrentRecLenLeafLog{}}
		database.setLeafPageLogRaw(wrappedRecLen)
		group, err = database.BeginRootPublicationBuildGroup()
		if err != nil {
			t.Fatal(err)
		}
		if group.SupportsConcurrentNativeOrderedRootBuilds() {
			_ = group.Close()
			t.Fatal("expected unsynchronized record-length provider leaf log to reject concurrent native ordered root builds")
		}
		if err := group.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("lane-selection-preserves-withoutReadCache", func(t *testing.T) {
		database, err := Open(Options{Dir: t.TempDir(), Durability: DurabilityWALOffRelaxed, DisableBackgroundPrune: true, IndexOuterLeavesInValueLog: true})
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()
		database.nativeSemanticActive.Store(true)

		tracker := &parallel7054LaneTrackingLeafLog{}
		wrapped := &leafPageLogWithRecordLengthHints{db: database, inner: tracker}
		noCache := wrapped.withoutReadCache()
		laneLog, ok := noCache.LeafPageLogLane(2)
		if !ok || laneLog == nil {
			t.Fatal("expected LeafPageLogLane to succeed")
		}
		hintLane, ok := laneLog.(*leafPageLogWithRecordLengthHints)
		if !ok || !hintLane.skipReadCache {
			t.Fatalf("expected LeafPageLogLane to preserve skipReadCache=true, got %T skip=%v", laneLog, ok && hintLane.skipReadCache)
		}

		selected := selectNativeOrderedRootLeafPageLog(database, wrapped, 3, true)
		hintSelected, ok := selected.(*leafPageLogWithRecordLengthHints)
		if !ok || !hintSelected.skipReadCache {
			t.Fatalf("expected selectNativeOrderedRootLeafPageLog to apply withoutReadCache after lane selection, got %T", selected)
		}
		tracker.mu.Lock()
		hits2, hits3 := tracker.lanesHit[2], tracker.lanesHit[3]
		tracker.mu.Unlock()
		if hits2 != 1 || hits3 != 1 {
			t.Fatalf("expected lane hits 2->1 and 3->1, got %d and %d", hits2, hits3)
		}
	})
}

func TestBuildNativeOrderedRootConcurrentColdScanAndWarmDelta7054(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)

	for _, outerLeaves := range []bool{false, true} {
		name := "pager_leaves"
		if outerLeaves {
			name = "outer_leaves"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			openOpts := Options{
				Dir:                        dir,
				Durability:                 DurabilityWALOffRelaxed,
				DisableBackgroundPrune:     true,
				IndexOuterLeavesInValueLog: outerLeaves,
				ValueLog:                   ValueLogOptions{PointerThreshold: 256},
			}
			database, err := Open(openOpts)
			if err != nil {
				t.Fatal(err)
			}
			var leafLog LeafPageLogCloser
			if outerLeaves {
				leafLog, err = NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{Compression: ValueLogCompressionOff})
				if err != nil {
					_ = database.Close()
					t.Fatal(err)
				}
				database.SetLeafPageLog(leafLog)
			}
			appender, err := newReplayInlineAppender(database, nil, nil)
			if err != nil {
				if leafLog != nil {
					_ = leafLog.Close()
				}
				_ = database.Close()
				t.Fatal(err)
			}
			database.SetValueLogAppender(appender)

			const numDomains = 6
			// Mix non-pipelined (<4096) and pipelined (>=4096) cold scans.
			rowCounts := [numDomains]int{120, 4100, 200, 4105, 150, 300}
			coldRoots := make([]uint64, numDomains)

			// Phase 1: concurrent cold-scan builds across numDomains goroutines.
			group, err := database.BeginRootPublicationBuildGroup()
			if err != nil {
				t.Fatal(err)
			}
			if !group.SupportsConcurrentNativeOrderedRootBuilds() {
				_ = group.Close()
				t.Fatal("expected concurrent native ordered root builds to be supported")
			}

			errs := make([]error, numDomains)
			var wg sync.WaitGroup
			for d := 0; d < numDomains; d++ {
				wg.Add(1)
				go func(domainIdx int) {
					defer wg.Done()
					count := rowCounts[domainIdx]
					root, buildErr := group.BuildNativeOrderedRootColdScan(OrderedRootColdScanPublishInput{
						EntryCount:           count,
						CheckInlineThreshold: domainIdx%2 == 0,
						ImmutableSlices:      true,
						Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
							for i := 0; i < count; i++ {
								k := []byte(fmt.Sprintf("d%02d-k%06d", domainIdx, i))
								var v []byte
								if domainIdx%2 == 0 && i%17 == 0 {
									v = bytes.Repeat([]byte(fmt.Sprintf("D%02d-%06d-", domainIdx, i)), 40)
								} else {
									v = []byte(fmt.Sprintf("v-%02d-%06d", domainIdx, i))
								}
								if err := emit(k, v, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1)); err != nil {
									return err
								}
							}
							return nil
						},
					})
					if buildErr != nil {
						errs[domainIdx] = buildErr
						return
					}
					coldRoots[domainIdx] = root
				}(d)
			}
			wg.Wait()
			for d, buildErr := range errs {
				if buildErr != nil {
					_ = group.Close()
					t.Fatalf("cold scan domain %d: %v", d, buildErr)
				}
			}
			sysDelta := batch.New(nil, 64)
			for d, r := range coldRoots {
				var raw [8]byte
				binary.BigEndian.PutUint64(raw[:], r)
				if err := sysDelta.Set([]byte(fmt.Sprintf("collections/roots/parallel7054/d%02d", d)), raw[:]); err != nil {
					_ = sysDelta.Close()
					_ = group.Close()
					t.Fatal(err)
				}
			}
			if err := group.BuildNativeSystemDelta(sysDelta); err != nil {
				_ = sysDelta.Close()
				_ = group.Close()
				t.Fatalf("system delta cold: %v", err)
			}
			_ = sysDelta.Close()
			finalBatch := database.NewPhysicalBatch().(*Batch)
			if err := finalBatch.SetRootPublicationBuildGroup(group, true); err != nil {
				_ = finalBatch.Close()
				_ = group.Close()
				t.Fatal(err)
			}
			if err := finalBatch.WriteSync(); err != nil {
				_ = finalBatch.Close()
				_ = group.Close()
				t.Fatalf("publish cold group: %v", err)
			}
			_ = finalBatch.Close()
			if err := group.Close(); err != nil {
				t.Fatalf("close cold group: %v", err)
			}

			// Phase 2: concurrent warm-delta builds across all numDomains roots.
			warmRoots := make([]uint64, numDomains)
			group2, err := database.BeginRootPublicationBuildGroup()
			if err != nil {
				t.Fatal(err)
			}
			errs2 := make([]error, numDomains)
			for d := 0; d < numDomains; d++ {
				wg.Add(1)
				go func(domainIdx int) {
					defer wg.Done()
					b := batch.NewRetainingLargeEntries(nil, int(^uint(0)>>1))
					defer b.Close()
					// Overwrite first 20 keys (including oversized values), delete next 10, insert 20 new keys.
					for i := 0; i < 20; i++ {
						k := []byte(fmt.Sprintf("d%02d-k%06d", domainIdx, i))
						var v []byte
						if i%3 == 0 {
							v = bytes.Repeat([]byte(fmt.Sprintf("UPD%02d-%06d-", domainIdx, i)), 32)
						} else {
							v = []byte(fmt.Sprintf("upd-%02d-%06d", domainIdx, i))
						}
						if err := b.Set(k, v); err != nil {
							errs2[domainIdx] = err
							return
						}
					}
					for i := 20; i < 30; i++ {
						k := []byte(fmt.Sprintf("d%02d-k%06d", domainIdx, i))
						if err := b.Delete(k); err != nil {
							errs2[domainIdx] = err
							return
						}
					}
					baseCount := rowCounts[domainIdx]
					for i := baseCount; i < baseCount+20; i++ {
						k := []byte(fmt.Sprintf("d%02d-k%06d", domainIdx, i))
						v := []byte(fmt.Sprintf("new-%02d-%06d", domainIdx, i))
						if err := b.Set(k, v); err != nil {
							errs2[domainIdx] = err
							return
						}
					}
					root, buildErr := group2.BuildNativeOrderedRoot(OrderedRootDeltaBatchPublishInput{
						BaseRoot:             coldRoots[domainIdx],
						Delta:                b,
						CheckInlineThreshold: true,
					})
					if buildErr != nil {
						errs2[domainIdx] = buildErr
						return
					}
					warmRoots[domainIdx] = root
				}(d)
			}
			wg.Wait()
			for d, buildErr := range errs2 {
				if buildErr != nil {
					_ = group2.Close()
					t.Fatalf("warm delta domain %d: %v", d, buildErr)
				}
			}
			sysDelta2 := batch.New(nil, 64)
			for d, r := range warmRoots {
				var raw [8]byte
				binary.BigEndian.PutUint64(raw[:], r)
				if err := sysDelta2.Set([]byte(fmt.Sprintf("collections/roots/parallel7054/d%02d", d)), raw[:]); err != nil {
					_ = sysDelta2.Close()
					_ = group2.Close()
					t.Fatal(err)
				}
			}
			if err := group2.BuildNativeSystemDelta(sysDelta2); err != nil {
				_ = sysDelta2.Close()
				_ = group2.Close()
				t.Fatalf("system delta warm: %v", err)
			}
			_ = sysDelta2.Close()
			finalBatch2 := database.NewPhysicalBatch().(*Batch)
			if err := finalBatch2.SetRootPublicationBuildGroup(group2, true); err != nil {
				_ = finalBatch2.Close()
				_ = group2.Close()
				t.Fatal(err)
			}
			if err := finalBatch2.WriteSync(); err != nil {
				_ = finalBatch2.Close()
				_ = group2.Close()
				t.Fatalf("publish warm group: %v", err)
			}
			_ = finalBatch2.Close()
			if err := group2.Close(); err != nil {
				t.Fatalf("close warm group: %v", err)
			}

			database.pendingValueLogAppendMu.Lock()
			leakedPtrs, leakedFiles := len(database.pendingValueLogAppendPtrRefs), len(database.pendingValueLogAppendFileIDRefs)
			database.pendingValueLogAppendMu.Unlock()
			if leakedPtrs != 0 || leakedFiles != 0 {
				t.Fatalf("leaked pending append pins: ptrs=%d files=%d", leakedPtrs, leakedFiles)
			}

			database.SetValueLogAppender(nil)
			_ = appender.close()
			if leafLog != nil {
				if err := leafLog.Close(); err != nil {
					t.Fatalf("close leafLog: %v", err)
				}
			}
			if err := database.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}

			// Reopen and verify every domain root and every row!
			reopened, err := Open(openOpts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer reopened.Close()
			snap := reopened.AcquireSnapshot()
			defer snap.Close()
			idx := reopened.idx.Load()
			for d := 0; d < numDomains; d++ {
				tr := tree.New(idx.pager, newValueReader(reopened.valueLogManager), warmRoots[d])
				it := tr.Iterator(nil, nil)
				gotCount := 0
				for ; it.Valid(); it.Next() {
					gotCount++
				}
				if err := it.Error(); err != nil {
					_ = it.Close()
					t.Fatalf("reopened domain %d iter err: %v", d, err)
				}
				if err := it.Close(); err != nil {
					t.Fatalf("reopened domain %d iter close: %v", d, err)
				}
				wantCount := rowCounts[d] - 10 + 20
				if gotCount != wantCount {
					t.Fatalf("reopened domain %d count=%d want=%d", d, gotCount, wantCount)
				}
				// Spot check updated, deleted, and newly inserted rows.
				for i := 0; i < 20; i++ {
					k := []byte(fmt.Sprintf("d%02d-k%06d", d, i))
					var wantVal []byte
					if i%3 == 0 {
						wantVal = bytes.Repeat([]byte(fmt.Sprintf("UPD%02d-%06d-", d, i)), 32)
					} else {
						wantVal = []byte(fmt.Sprintf("upd-%02d-%06d", d, i))
					}
					gotVal, err := tr.Get(k)
					if err != nil || !bytes.Equal(gotVal, wantVal) {
						t.Fatalf("domain %d key %q got=%q err=%v want=%q", d, k, gotVal, err, wantVal)
					}
				}
				for i := 20; i < 30; i++ {
					k := []byte(fmt.Sprintf("d%02d-k%06d", d, i))
					if _, err := tr.Get(k); !errors.Is(err, tree.ErrKeyNotFound) {
						t.Fatalf("domain %d deleted key %q err=%v want ErrKeyNotFound", d, k, err)
					}
				}
			}
		})
	}
}

func TestBuildNativeOrderedRootConcurrentErrorUnwinding7054(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)

	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		ValueLog:                   ValueLogOptions{PointerThreshold: 128},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{Compression: ValueLogCompressionOff})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = leafLog.Close() }()
	database.SetLeafPageLog(leafLog)
	appender, err := newReplayInlineAppender(database, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer appender.close()
	database.SetValueLogAppender(appender)
	defer database.SetValueLogAppender(nil)

	group, err := database.BeginRootPublicationBuildGroup()
	if err != nil {
		t.Fatal(err)
	}

	const workers = 6
	injectedErr := errors.New("parallel7054 injected scan failure")
	entered := make(chan struct{}, workers)
	release := make(chan struct{})
	var failStarted atomic.Bool

	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			_, buildErr := group.BuildNativeOrderedRootColdScan(OrderedRootColdScanPublishInput{
				EntryCount:           256,
				CheckInlineThreshold: true,
				ImmutableSlices:      true,
				Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
					for i := 0; i < 64; i++ {
						k := []byte(fmt.Sprintf("w%02d-k%04d", workerID, i))
						v := bytes.Repeat([]byte("V"), 256)
						if err := emit(k, v, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1)); err != nil {
							return err
						}
					}
					entered <- struct{}{}
					if workerID == 2 {
						<-release
						failStarted.Store(true)
						return injectedErr
					}
					<-release
					for i := 64; i < 256; i++ {
						k := []byte(fmt.Sprintf("w%02d-k%04d", workerID, i))
						v := bytes.Repeat([]byte("W"), 256)
						if err := emit(k, v, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1)); err != nil {
							return err
						}
					}
					return nil
				},
			})
			errs[workerID] = buildErr
		}(w)
	}

	for i := 0; i < workers; i++ {
		<-entered
	}
	close(release)
	wg.Wait()

	if !failStarted.Load() {
		t.Fatal("failing worker did not execute")
	}
	if !errors.Is(errs[2], injectedErr) {
		t.Fatalf("worker 2 err=%v want %v", errs[2], injectedErr)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close after concurrent failure: %v", err)
	}
	database.pendingValueLogAppendMu.Lock()
	leakedPtrs, leakedFiles := len(database.pendingValueLogAppendPtrRefs), len(database.pendingValueLogAppendFileIDRefs)
	database.pendingValueLogAppendMu.Unlock()
	if leakedPtrs != 0 || leakedFiles != 0 {
		t.Fatalf("abandoned concurrent group leaked append pins: ptrs=%d files=%d", leakedPtrs, leakedFiles)
	}
	// Verify DB remains healthy for a subsequent serial group after unwinding.
	basis2 := database.AcquireSnapshot()
	defer basis2.Close()
	group2, err := database.BeginRootPublicationBuildGroupFromSnapshot(basis2)
	if err != nil {
		t.Fatalf("begin group after unwind: %v", err)
	}
	defer group2.Close()
	root, err := group2.BuildNativeOrderedRootColdScan(OrderedRootColdScanPublishInput{
		EntryCount:      2,
		ImmutableSlices: true,
		Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
			if err := emit([]byte("ok-1"), []byte("v1"), page.ValuePtr{}, node.FlagInline, 1); err != nil {
				return err
			}
			return emit([]byte("ok-2"), []byte("v2"), page.ValuePtr{}, node.FlagInline, 2)
		},
	})
	if err != nil || root == 0 {
		t.Fatalf("subsequent build after unwind root=%d err=%v", root, err)
	}
	if err := database.leafPageLog.Flush(); err != nil {
		t.Fatalf("flush leaf log before read: %v", err)
	}
	if err := group2.WithNativeConstructionRoots([]uint64{root}, func(readers []iterator.UnsafeIterator) error {
		count := 0
		for it := readers[0]; it.Valid(); it.Next() {
			count++
		}
		if count != 2 {
			return fmt.Errorf("count=%d want 2", count)
		}
		return readers[0].Error()
	}); err != nil {
		t.Fatalf("verify subsequent build: %v", err)
	}
}

type parallel7071LaneTrackingWrapper struct {
	*leafPageLogLaneGroup
	mu       sync.Mutex
	lanesHit map[int]int
}

func (w *parallel7071LaneTrackingWrapper) LeafPageLogLane(workerIndex int) (LeafPageLog, bool) {
	w.mu.Lock()
	if w.lanesHit == nil {
		w.lanesHit = make(map[int]int)
	}
	w.lanesHit[workerIndex]++
	w.mu.Unlock()
	return w.leafPageLogLaneGroup.LeafPageLogLane(workerIndex)
}

func (w *parallel7071LaneTrackingWrapper) resetAndSnapshotHits() map[int]int {
	w.mu.Lock()
	snap := w.lanesHit
	w.lanesHit = make(map[int]int)
	w.mu.Unlock()
	return snap
}

func TestNativeOrderedRootLeafLaneLimitAndPool7071(t *testing.T) {
	t.Run("limit-clamped-by-gomaxprocs", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(1)
		defer runtime.GOMAXPROCS(prevProcs)

		cases := []struct {
			procs int
			want  int
		}{
			{procs: 1, want: 1},
			{procs: 2, want: 2},
			{procs: 4, want: 4},
			{procs: 8, want: nativeOrderedRootMaxLeafLanes},
			{procs: 16, want: nativeOrderedRootMaxLeafLanes},
		}
		for _, tc := range cases {
			runtime.GOMAXPROCS(tc.procs)
			if got := nativeOrderedRootLeafLaneLimit(); got != tc.want {
				t.Fatalf("GOMAXPROCS(%d): nativeOrderedRootLeafLaneLimit()=%d want %d", tc.procs, got, tc.want)
			}
		}
	})

	t.Run("pool-concurrent-balanced-distribution", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(16)
		defer runtime.GOMAXPROCS(prevProcs)

		limit := nativeOrderedRootLeafLaneLimit()
		if limit != nativeOrderedRootMaxLeafLanes {
			t.Fatalf("limit=%d want %d", limit, nativeOrderedRootMaxLeafLanes)
		}

		const workers = 16
		var pool nativeLeafLaneSlotPool
		if idx, tracked := pool.acquire(1); idx != 0 || tracked {
			t.Fatalf("acquire(1)=(%d,%v) want (0,false)", idx, tracked)
		}
		if idx, tracked := pool.acquire(0); idx != 0 || tracked {
			t.Fatalf("acquire(0)=(%d,%v) want (0,false)", idx, tracked)
		}

		start := make(chan struct{})
		acquired := make(chan struct{}, workers)
		release := make(chan struct{})
		chosen := make([]int, workers)
		trackedFlags := make([]bool, workers)

		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				laneIdx, tracked := pool.acquire(nativeOrderedRootLeafLaneLimit())
				chosen[id] = laneIdx
				trackedFlags[id] = tracked
				acquired <- struct{}{}
				<-release
				pool.release(laneIdx, tracked)
			}(w)
		}

		close(start)
		for i := 0; i < workers; i++ {
			<-acquired
		}

		lanesHit := make(map[int]int)
		for w := 0; w < workers; w++ {
			if !trackedFlags[w] {
				close(release)
				wg.Wait()
				t.Fatalf("worker %d tracked=false want true", w)
			}
			lane := chosen[w]
			if lane < 0 || lane >= nativeOrderedRootMaxLeafLanes {
				close(release)
				wg.Wait()
				t.Fatalf("worker %d acquired out-of-range lane %d (limit=%d)", w, lane, nativeOrderedRootMaxLeafLanes)
			}
			lanesHit[lane]++
		}
		if len(lanesHit) != nativeOrderedRootMaxLeafLanes {
			close(release)
			wg.Wait()
			t.Fatalf("len(lanesHit)=%d want %d (hits=%v)", len(lanesHit), nativeOrderedRootMaxLeafLanes, lanesHit)
		}
		wantPerLane := workers / nativeOrderedRootMaxLeafLanes
		for lane := 0; lane < nativeOrderedRootMaxLeafLanes; lane++ {
			if lanesHit[lane] != wantPerLane {
				close(release)
				wg.Wait()
				t.Fatalf("lane %d count=%d want %d (hits=%v)", lane, lanesHit[lane], wantPerLane, lanesHit)
			}
		}

		close(release)
		wg.Wait()

		// Defensive releases must clamp cleanly at 0 without underflowing or panicking.
		pool.release(0, true)
		pool.release(-1, true)
		pool.release(nativeOrderedRootMaxLeafLanes+5, true)
		pool.release(0, false)

		pool.mu.Lock()
		for i, c := range pool.inUse {
			if c != 0 {
				pool.mu.Unlock()
				t.Fatalf("pool.inUse[%d]=%d after all releases, want 0", i, c)
			}
		}
		pool.mu.Unlock()
	})

	t.Run("pool-concurrent-churn-race", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(16)
		defer runtime.GOMAXPROCS(prevProcs)

		const (
			workers = 16
			iters   = 200
		)
		var pool nativeLeafLaneSlotPool
		var mu sync.Mutex
		lanesHit := make(map[int]int)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				localHits := make(map[int]int, nativeOrderedRootMaxLeafLanes)
				for i := 0; i < iters; i++ {
					laneIdx, tracked := pool.acquire(nativeOrderedRootLeafLaneLimit())
					if !tracked || laneIdx < 0 || laneIdx >= nativeOrderedRootMaxLeafLanes {
						t.Errorf("invalid acquire result (%d, %v)", laneIdx, tracked)
					}
					localHits[laneIdx]++
					runtime.Gosched()
					pool.release(laneIdx, tracked)
				}
				mu.Lock()
				for lane, count := range localHits {
					lanesHit[lane] += count
				}
				mu.Unlock()
			}()
		}
		wg.Wait()

		if len(lanesHit) == 0 || len(lanesHit) > nativeOrderedRootMaxLeafLanes {
			t.Fatalf("len(lanesHit)=%d want in [1,%d] (hits=%v)", len(lanesHit), nativeOrderedRootMaxLeafLanes, lanesHit)
		}
		total := 0
		for lane, count := range lanesHit {
			if lane < 0 || lane >= nativeOrderedRootMaxLeafLanes {
				t.Fatalf("lane %d out of range [0,%d)", lane, nativeOrderedRootMaxLeafLanes)
			}
			total += count
		}
		if total != workers*iters {
			t.Fatalf("total acquires=%d want %d", total, workers*iters)
		}
		pool.mu.Lock()
		for i, c := range pool.inUse {
			if c != 0 {
				pool.mu.Unlock()
				t.Fatalf("pool.inUse[%d]=%d after churn, want 0", i, c)
			}
		}
		pool.mu.Unlock()
	})
}

func TestBuildNativeOrderedRootLeafLaneCap7071(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(16)
	defer runtime.GOMAXPROCS(prevProcs)

	dir := t.TempDir()
	openOpts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	}
	database, err := Open(openOpts)
	if err != nil {
		t.Fatal(err)
	}
	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{Compression: ValueLogCompressionOff})
	if err != nil {
		_ = database.Close()
		t.Fatal(err)
	}
	database.SetLeafPageLog(leafLog)

	laneGroup, ok := database.leafPageLog.(*leafPageLogLaneGroup)
	if !ok {
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("expected *leafPageLogLaneGroup, got %T", database.leafPageLog)
	}
	defer func() {
		_ = laneGroup.CloseSelectedLanes()
	}()
	tracker := &parallel7071LaneTrackingWrapper{leafPageLogLaneGroup: laneGroup}
	database.setLeafPageLogRaw(tracker)

	const workers = 16
	const rowsPerDomain = 64

	// Phase 1: 16 concurrent BuildNativeOrderedRootColdScan workers overlapping
	// while holding their acquired leaf-log lanes.
	coldRoots := make([]uint64, workers)
	group1, err := database.BeginRootPublicationBuildGroup()
	if err != nil {
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatal(err)
	}
	if !group1.SupportsConcurrentNativeOrderedRootBuilds() {
		_ = group1.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatal("expected concurrent native ordered root builds to be supported")
	}

	entered := make(chan struct{}, workers)
	release := make(chan struct{})
	coldErrs := make([]error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(domainIdx int) {
			defer wg.Done()
			root, buildErr := group1.BuildNativeOrderedRootColdScan(OrderedRootColdScanPublishInput{
				EntryCount:      rowsPerDomain,
				ImmutableSlices: true,
				Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
					entered <- struct{}{}
					<-release
					for i := 0; i < rowsPerDomain; i++ {
						k := []byte(fmt.Sprintf("p7071-d%02d-k%04d", domainIdx, i))
						v := []byte(fmt.Sprintf("cold-%02d-%04d", domainIdx, i))
						if err := emit(k, v, page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1)); err != nil {
							return err
						}
					}
					return nil
				},
			})
			if buildErr != nil {
				coldErrs[domainIdx] = buildErr
				return
			}
			coldRoots[domainIdx] = root
		}(w)
	}
	for i := 0; i < workers; i++ {
		<-entered
	}
	close(release)
	wg.Wait()

	for w, buildErr := range coldErrs {
		if buildErr != nil {
			_ = group1.Close()
			_ = leafLog.Close()
			_ = database.Close()
			t.Fatalf("cold scan worker %d: %v", w, buildErr)
		}
	}

	coldHits := tracker.resetAndSnapshotHits()
	if len(coldHits) != nativeOrderedRootMaxLeafLanes {
		_ = group1.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("cold scan len(lanesHit)=%d want %d (hits=%v)", len(coldHits), nativeOrderedRootMaxLeafLanes, coldHits)
	}
	wantPerLane := workers / nativeOrderedRootMaxLeafLanes
	for lane, count := range coldHits {
		if lane < 0 || lane >= nativeOrderedRootMaxLeafLanes {
			_ = group1.Close()
			_ = leafLog.Close()
			_ = database.Close()
			t.Fatalf("cold scan selected out-of-range lane %d (hits=%v)", lane, coldHits)
		}
		if count != wantPerLane {
			_ = group1.Close()
			_ = leafLog.Close()
			_ = database.Close()
			t.Fatalf("cold scan lane %d count=%d want %d (hits=%v)", lane, count, wantPerLane, coldHits)
		}
	}
	laneGroup.mu.RLock()
	openedColdLanes := len(laneGroup.lanes)
	laneGroup.mu.RUnlock()
	if openedColdLanes > nativeOrderedRootMaxLeafLanes {
		_ = group1.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("cold scan opened %d physical leaf lanes, want <= %d", openedColdLanes, nativeOrderedRootMaxLeafLanes)
	}

	sysDelta1 := batch.New(nil, 64)
	for d, r := range coldRoots {
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], r)
		if err := sysDelta1.Set([]byte(fmt.Sprintf("collections/roots/parallel7071/d%02d", d)), raw[:]); err != nil {
			_ = sysDelta1.Close()
			_ = group1.Close()
			_ = leafLog.Close()
			_ = database.Close()
			t.Fatal(err)
		}
	}
	if err := group1.BuildNativeSystemDelta(sysDelta1); err != nil {
		_ = sysDelta1.Close()
		_ = group1.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("system delta cold: %v", err)
	}
	_ = sysDelta1.Close()
	finalBatch1 := database.NewPhysicalBatch().(*Batch)
	if err := finalBatch1.SetRootPublicationBuildGroup(group1, true); err != nil {
		_ = finalBatch1.Close()
		_ = group1.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatal(err)
	}
	if err := finalBatch1.WriteSync(); err != nil {
		_ = finalBatch1.Close()
		_ = group1.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("publish cold group: %v", err)
	}
	_ = finalBatch1.Close()
	if err := group1.Close(); err != nil {
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("close cold group: %v", err)
	}

	// Phase 2: 16 concurrent BuildNativeOrderedRoot warm-delta builds.
	warmRoots := make([]uint64, workers)
	group2, err := database.BeginRootPublicationBuildGroup()
	if err != nil {
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatal(err)
	}
	startWarm := make(chan struct{})
	warmErrs := make([]error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(domainIdx int) {
			defer wg.Done()
			b := batch.NewRetainingLargeEntries(nil, int(^uint(0)>>1))
			defer b.Close()
			for i := 0; i < 16; i++ {
				k := []byte(fmt.Sprintf("p7071-d%02d-k%04d", domainIdx, i))
				v := []byte(fmt.Sprintf("warm-%02d-%04d", domainIdx, i))
				if err := b.Set(k, v); err != nil {
					warmErrs[domainIdx] = err
					return
				}
			}
			<-startWarm
			root, buildErr := group2.BuildNativeOrderedRoot(OrderedRootDeltaBatchPublishInput{
				BaseRoot: coldRoots[domainIdx],
				Delta:    b,
			})
			if buildErr != nil {
				warmErrs[domainIdx] = buildErr
				return
			}
			warmRoots[domainIdx] = root
		}(w)
	}
	close(startWarm)
	wg.Wait()

	for w, buildErr := range warmErrs {
		if buildErr != nil {
			_ = group2.Close()
			_ = leafLog.Close()
			_ = database.Close()
			t.Fatalf("warm delta worker %d: %v", w, buildErr)
		}
	}

	warmHits := tracker.resetAndSnapshotHits()
	if len(warmHits) == 0 || len(warmHits) > nativeOrderedRootMaxLeafLanes {
		_ = group2.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("warm delta len(lanesHit)=%d want in [1,%d] (hits=%v)", len(warmHits), nativeOrderedRootMaxLeafLanes, warmHits)
	}
	warmTotal := 0
	for lane, count := range warmHits {
		if lane < 0 || lane >= nativeOrderedRootMaxLeafLanes {
			_ = group2.Close()
			_ = leafLog.Close()
			_ = database.Close()
			t.Fatalf("warm delta selected out-of-range lane %d (hits=%v)", lane, warmHits)
		}
		warmTotal += count
	}
	if warmTotal != workers {
		_ = group2.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("warm delta total lane hits=%d want %d (hits=%v)", warmTotal, workers, warmHits)
	}
	laneGroup.mu.RLock()
	openedWarmLanes := len(laneGroup.lanes)
	laneGroup.mu.RUnlock()
	if openedWarmLanes > nativeOrderedRootMaxLeafLanes {
		_ = group2.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("warm delta opened %d physical leaf lanes, want <= %d", openedWarmLanes, nativeOrderedRootMaxLeafLanes)
	}

	sysDelta2 := batch.New(nil, 64)
	for d, r := range warmRoots {
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], r)
		if err := sysDelta2.Set([]byte(fmt.Sprintf("collections/roots/parallel7071/d%02d", d)), raw[:]); err != nil {
			_ = sysDelta2.Close()
			_ = group2.Close()
			_ = leafLog.Close()
			_ = database.Close()
			t.Fatal(err)
		}
	}
	if err := group2.BuildNativeSystemDelta(sysDelta2); err != nil {
		_ = sysDelta2.Close()
		_ = group2.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("system delta warm: %v", err)
	}
	_ = sysDelta2.Close()
	finalBatch2 := database.NewPhysicalBatch().(*Batch)
	if err := finalBatch2.SetRootPublicationBuildGroup(group2, true); err != nil {
		_ = finalBatch2.Close()
		_ = group2.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatal(err)
	}
	if err := finalBatch2.WriteSync(); err != nil {
		_ = finalBatch2.Close()
		_ = group2.Close()
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("publish warm group: %v", err)
	}
	_ = finalBatch2.Close()
	if err := group2.Close(); err != nil {
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("close warm group: %v", err)
	}

	if err := laneGroup.CloseSelectedLanes(); err != nil {
		_ = leafLog.Close()
		_ = database.Close()
		t.Fatalf("close selected leaf lanes: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		_ = database.Close()
		t.Fatalf("close leafLog: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	reopened, err := Open(openOpts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	snap := reopened.AcquireSnapshot()
	defer snap.Close()
	idx := reopened.idx.Load()
	for d := 0; d < workers; d++ {
		tr := tree.New(idx.pager, newValueReader(reopened.valueLogManager), warmRoots[d])
		gotVal, err := tr.Get([]byte(fmt.Sprintf("p7071-d%02d-k%04d", d, 0)))
		wantVal := []byte(fmt.Sprintf("warm-%02d-%04d", d, 0))
		if err != nil || !bytes.Equal(gotVal, wantVal) {
			t.Fatalf("reopened domain %d warm key got=%q err=%v want=%q", d, gotVal, err, wantVal)
		}
		gotCold, err := tr.Get([]byte(fmt.Sprintf("p7071-d%02d-k%04d", d, rowsPerDomain-1)))
		wantCold := []byte(fmt.Sprintf("cold-%02d-%04d", d, rowsPerDomain-1))
		if err != nil || !bytes.Equal(gotCold, wantCold) {
			t.Fatalf("reopened domain %d cold key got=%q err=%v want=%q", d, gotCold, err, wantCold)
		}
	}
}
