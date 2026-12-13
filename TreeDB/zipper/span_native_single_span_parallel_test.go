package zipper

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

func allocEmptyLeafRoot(tb testing.TB, p *pager.Pager) uint64 {
	tb.Helper()
	initRootID, err := p.Alloc(1)
	if err != nil {
		tb.Fatalf("p.Alloc(root): %v", err)
	}
	initData, err := p.GetForWrite(initRootID)
	if err != nil {
		tb.Fatalf("p.GetForWrite(root): %v", err)
	}
	initB := node.NewBuilder(initData, page.PageTypeLeaf)
	initB.SetPageID(initRootID)
	initB.FinishNoNode()
	return initRootID
}

func verifyTreeStructureAndFences(t *testing.T, z *Zipper, rootID uint64) {
	t.Helper()
	scratch := z.acquireApplyScratch()
	defer z.releaseApplyScratch(scratch)

	var walk func(ref page.ChildRef, low, high []byte, depth int)
	walk = func(ref page.ChildRef, low, high []byte, depth int) {
		n, _, leafScratch, leafScratchRef, _, err := z.loadNodeRef(ref, scratch)
		if err != nil {
			t.Fatalf("loadNodeRef(%+v) depth=%d: %v", ref, depth, err)
		}
		if leafScratchRef {
			defer releaseLeafPageScratch(scratch, leafScratch)
		}
		switch n.Type() {
		case page.PageTypeLeaf, 0:
			if keyScratch := scratch.acquireNodeKeyScratch(); keyScratch != nil {
				n.SetKeyScratch(keyScratch)
				defer func() { scratch.releaseNodeKeyScratch(n.TakeKeyScratch()) }()
			}
			var prev []byte
			for i := uint16(0); i < n.Count(); i++ {
				k, _, err := n.GetLeafKeyFlagsView(i)
				if err != nil {
					t.Fatalf("GetLeafKeyFlagsView(%d): %v", i, err)
				}
				if low != nil && bytes.Compare(k, low) < 0 {
					t.Fatalf("leaf key %q < low fence %q", k, low)
				}
				if high != nil && bytes.Compare(k, high) >= 0 {
					t.Fatalf("leaf key %q >= high fence %q", k, high)
				}
				if i > 0 && bytes.Compare(prev, k) >= 0 {
					t.Fatalf("non-increasing leaf key at %d: prev=%q cur=%q", i, prev, k)
				}
				prev = append(prev[:0], k...)
			}
		case page.PageTypeInternal:
			count := n.Count()
			if count == 0 {
				t.Fatalf("empty internal node at depth %d", depth)
			}
			keys := make([][]byte, count)
			refs := make([]page.ChildRef, count)
			for i := uint16(0); i < count; i++ {
				k, childRef, err := n.GetInternalEntryRefView(i)
				if err != nil {
					t.Fatalf("GetInternalEntryRefView(%d): %v", i, err)
				}
				keys[i] = append([]byte(nil), k...)
				refs[i] = childRef
				if i > 0 && bytes.Compare(keys[i-1], keys[i]) >= 0 {
					t.Fatalf("non-increasing internal separator at %d: prev=%q cur=%q", i, keys[i-1], keys[i])
				}
			}
			for i := uint16(0); i < count; i++ {
				childLow := low
				if len(keys[i]) > 0 {
					childLow = keys[i]
				}
				childHigh := high
				if i+1 < count {
					childHigh = keys[i+1]
				}
				walk(refs[i], childLow, childHigh, depth+1)
			}
		default:
			t.Fatalf("unexpected page type %d", n.Type())
		}
	}
	walk(page.PageChildRef(rootID), nil, nil, 0)
}

func TestSpanNativeSingleSpanParallelMatchesSerial(t *testing.T) {
	configs := []struct {
		name               string
		prefixCompression  bool
		columnarLeaves     bool
		shortestSeparators bool
		adaptiveLeaf       bool
		useWorkerPool      bool
		overlapOps         int
	}{
		{name: "pager_prefix_col_shortsep_pool", prefixCompression: true, columnarLeaves: true, shortestSeparators: true, useWorkerPool: true},
		{name: "pager_prefix_col_fullsep_pool", prefixCompression: true, columnarLeaves: true, shortestSeparators: false, useWorkerPool: true},
		{name: "pager_noprefix_shortsep_nopool", prefixCompression: false, columnarLeaves: false, shortestSeparators: true, useWorkerPool: false},
		{name: "pager_adaptive_shortsep_overlap", prefixCompression: true, columnarLeaves: true, shortestSeparators: true, adaptiveLeaf: true, useWorkerPool: true, overlapOps: 24},
	}

	for _, tc := range configs {
		t.Run(tc.name, func(t *testing.T) {
			setup := func() (*pager.Pager, *Zipper, uint64) {
				p, z := newReadOnlyPrepareZipper(t)
				z.SetLeafPrefixCompression(tc.prefixCompression)
				z.SetIndexColumnarLeaves(tc.columnarLeaves)
				z.SetIndexShortestSeparators(tc.shortestSeparators)
				z.SetAdaptiveLeafEncoding(tc.adaptiveLeaf)
				// Seed a single leaf root with 40 variable-length keys.
				b0 := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
				defer func() { _ = b0.Close() }()
				for i := 0; i < 40; i++ {
					k := []byte(fmt.Sprintf("alpha/%02d/seed-key-%06d", i%4, i))
					v := bytes.Repeat([]byte{byte('a' + i%26)}, 48)
					if err := b0.Set(k, v); err != nil {
						t.Fatalf("seed Set %d: %v", i, err)
					}
				}
				initRoot := allocEmptyLeafRoot(t, p)
				rootID, _, _, err := z.Apply(initRoot, b0)
				if err != nil {
					t.Fatalf("seed Apply: %v", err)
				}
				return p, z, rootID
			}

			_, serial, serialRoot := setup()
			nativePager, native, nativeRoot := setup()

			// Build a large single-span varlen append batch (with optional overwrites
			// into the seeded range) that forces parallel chunking of the single leaf.
			delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
			defer func() { _ = delta.Close() }()
			for i := 0; i < tc.overlapOps; i++ {
				k := []byte(fmt.Sprintf("alpha/%02d/seed-key-%06d", i%4, i))
				v := bytes.Repeat([]byte{byte('A' + i%26)}, 52)
				if err := delta.Set(k, v); err != nil {
					t.Fatalf("overlap Set %d: %v", i, err)
				}
			}
			const tailOps = 4500
			for i := 0; i < tailOps; i++ {
				var k []byte
				if i%5 == 0 {
					// >64-byte key to exercise prevLeafKeyBuf growth beyond stack buffer.
					k = []byte(fmt.Sprintf("zeta/very-long-variable-length-prefix/tenant-0001/partition-0002/record-%08d/extra-suffix", i))
				} else {
					k = []byte(fmt.Sprintf("zeta/k/%08d", i))
				}
				v := bytes.Repeat([]byte{byte('0' + i%10)}, 96+(i%33))
				if err := delta.Set(k, v); err != nil {
					t.Fatalf("tail Set %d: %v", i, err)
				}
			}

			serialRes, err := serial.ApplyWithOptions(serialRoot, delta, ApplyOptions{
				ParallelApplyConcurrency: 1,
				CollectOldPointerRefs:    true,
			})
			if err != nil {
				t.Fatalf("serial ApplyWithOptions: %v", err)
			}

			var pool *ApplyWorkerPool
			if tc.useWorkerPool {
				pool = NewApplyWorkerPool(4)
				defer pool.Close()
			}
			nativeRes, err := native.ApplyWithOptions(nativeRoot, delta, ApplyOptions{
				SpanNativeApply:          true,
				ParallelApplyConcurrency: 4,
				ParallelApplyWorkerPool:  pool,
				CollectOldPointerRefs:    true,
			})
			if err != nil {
				t.Fatalf("native ApplyWithOptions: %v", err)
			}
			if !nativeRes.SpanNativeEligible || !nativeRes.SpanNativeUsed {
				t.Fatalf("span-native flags eligible/used=%v/%v want true/true", nativeRes.SpanNativeEligible, nativeRes.SpanNativeUsed)
			}
			if nativeRes.SpanNativeWorkers < 2 {
				t.Fatalf("SpanNativeWorkers=%d want >= 2 for large single span", nativeRes.SpanNativeWorkers)
			}
			if nativeRes.Metrics.ZipperSpanNativeQueueDepthMax < 2 || nativeRes.Metrics.ZipperSpanNativeScheduledWorkersMax < 2 {
				t.Fatalf("queue_depth_max=%d scheduled_workers_max=%d want >= 2",
					nativeRes.Metrics.ZipperSpanNativeQueueDepthMax,
					nativeRes.Metrics.ZipperSpanNativeScheduledWorkersMax)
			}
			if nativeRes.OldEntriesRemoved != serialRes.OldEntriesRemoved {
				t.Fatalf("OldEntriesRemoved=%d want %d", nativeRes.OldEntriesRemoved, serialRes.OldEntriesRemoved)
			}

			serialPairs := collectRootLeafPairs(t, serial, serialRes.RootID)
			nativePairs := collectRootLeafPairs(t, native, nativeRes.RootID)
			if !bytes.Equal(serialPairs, nativePairs) {
				t.Fatalf("leaf pair mismatch between serial (len=%d) and parallel single-span (len=%d)", len(serialPairs), len(nativePairs))
			}

			verifyTreeStructureAndFences(t, native, nativeRes.RootID)

			// Spot-check lookups via tree.Tree.
			tr := tree.New(nativePager, nil, nativeRes.RootID)
			for _, idx := range []int{0, 1, 500, 1125, 2250, 3375, tailOps - 1} {
				var k []byte
				if idx%5 == 0 {
					k = []byte(fmt.Sprintf("zeta/very-long-variable-length-prefix/tenant-0001/partition-0002/record-%08d/extra-suffix", idx))
				} else {
					k = []byte(fmt.Sprintf("zeta/k/%08d", idx))
				}
				wantV := bytes.Repeat([]byte{byte('0' + idx%10)}, 96+(idx%33))
				gotV, err := tr.Get(k)
				if err != nil {
					t.Fatalf("tree.Get(%q): %v", k, err)
				}
				if !bytes.Equal(gotV, wantV) {
					t.Fatalf("tree.Get(%q) mismatch", k)
				}
			}
		})
	}
}

func TestSpanNativeSingleSpanParallelFailClosedCases(t *testing.T) {
	t.Run("non_append_falls_back_serial", func(t *testing.T) {
		pSerial, serial := newReadOnlyPrepareZipper(t)
		pNative, native := newReadOnlyPrepareZipper(t)

		seed := func(p *pager.Pager, z *Zipper) uint64 {
			b := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
			defer func() { _ = b.Close() }()
			// Put a single very high key so all subsequent keys sort BEFORE oldMaxKey.
			if err := b.Set([]byte("zzzz/sentinel"), []byte("v")); err != nil {
				t.Fatalf("Set sentinel: %v", err)
			}
			root, _, _, err := z.Apply(allocEmptyLeafRoot(t, p), b)
			if err != nil {
				t.Fatalf("seed Apply: %v", err)
			}
			return root
		}
		serialRoot := seed(pSerial, serial)
		nativeRoot := seed(pNative, native)

		delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
		defer func() { _ = delta.Close() }()
		for i := 0; i < 3000; i++ {
			k := []byte(fmt.Sprintf("aaa/key/%08d", i))
			if err := delta.Set(k, []byte("val")); err != nil {
				t.Fatalf("Set %d: %v", i, err)
			}
		}

		serialNew, _, _, err := serial.Apply(serialRoot, delta)
		if err != nil {
			t.Fatalf("serial Apply: %v", err)
		}
		pool := NewApplyWorkerPool(4)
		defer pool.Close()
		res, err := native.ApplyWithOptions(nativeRoot, delta, ApplyOptions{
			SpanNativeApply:          true,
			ParallelApplyConcurrency: 4,
			ParallelApplyWorkerPool:  pool,
		})
		if err != nil {
			t.Fatalf("native ApplyWithOptions: %v", err)
		}
		if !res.SpanNativeUsed || res.SpanNativeWorkers != 1 {
			t.Fatalf("expected fail-closed serial single-span (used=true, workers=1), got used=%v workers=%d", res.SpanNativeUsed, res.SpanNativeWorkers)
		}
		if !bytes.Equal(collectRootLeafPairs(t, serial, serialNew), collectRootLeafPairs(t, native, res.RootID)) {
			t.Fatalf("output mismatch on non-append fallback")
		}
	})

	t.Run("outer_leaves_in_vlog_falls_back_serial", func(t *testing.T) {
		setup := func() (*Zipper, uint64) {
			p, z := newReadOnlyPrepareZipper(t)
			z.SetOuterLeavesInValueLog(true)
			store := newBatchMemoryLeafPageStore()
			z.SetLeafPageLog(store)
			z.SetLeafPageReader(store)
			b0 := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
			defer func() { _ = b0.Close() }()
			if err := b0.Set([]byte("alpha/0"), []byte("v")); err != nil {
				t.Fatalf("Set: %v", err)
			}
			root, _, _, err := z.Apply(allocEmptyLeafRoot(t, p), b0)
			if err != nil {
				t.Fatalf("seed Apply: %v", err)
			}
			return z, root
		}
		serial, serialRoot := setup()
		native, nativeRoot := setup()

		delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
		defer func() { _ = delta.Close() }()
		for i := 0; i < 3000; i++ {
			if err := delta.Set([]byte(fmt.Sprintf("zeta/%08d", i)), []byte("val")); err != nil {
				t.Fatalf("Set %d: %v", i, err)
			}
		}

		serialNew, _, _, err := serial.Apply(serialRoot, delta)
		if err != nil {
			t.Fatalf("serial Apply: %v", err)
		}
		pool := NewApplyWorkerPool(4)
		defer pool.Close()
		res, err := native.ApplyWithOptions(nativeRoot, delta, ApplyOptions{
			SpanNativeApply:          true,
			ParallelApplyConcurrency: 4,
			ParallelApplyWorkerPool:  pool,
		})
		if err != nil {
			t.Fatalf("native ApplyWithOptions: %v", err)
		}
		if !res.SpanNativeUsed || res.SpanNativeWorkers != 1 {
			t.Fatalf("expected fail-closed serial single-span for outerLeavesInValueLog (used=true, workers=1), got used=%v workers=%d", res.SpanNativeUsed, res.SpanNativeWorkers)
		}
		if !bytes.Equal(collectRootLeafPairs(t, serial, serialNew), collectRootLeafPairs(t, native, res.RootID)) {
			t.Fatalf("output mismatch on outerLeavesInValueLog fallback")
		}
	})

	t.Run("closed_worker_pool_returns_error", func(t *testing.T) {
		pNative, native := newReadOnlyPrepareZipper(t)
		b0 := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
		defer func() { _ = b0.Close() }()
		if err := b0.Set([]byte("alpha/0"), []byte("v")); err != nil {
			t.Fatalf("Set: %v", err)
		}
		root, _, _, err := native.Apply(allocEmptyLeafRoot(t, pNative), b0)
		if err != nil {
			t.Fatalf("seed Apply: %v", err)
		}

		delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
		defer func() { _ = delta.Close() }()
		for i := 0; i < 3000; i++ {
			if err := delta.Set([]byte(fmt.Sprintf("zeta/%08d", i)), []byte("val")); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		pool := NewApplyWorkerPool(4)
		pool.Close()
		_, err = native.ApplyWithOptions(root, delta, ApplyOptions{
			SpanNativeApply:          true,
			ParallelApplyConcurrency: 4,
			ParallelApplyWorkerPool:  pool,
		})
		if !errors.Is(err, errApplyWorkerPoolClosed) {
			t.Fatalf("err=%v want errApplyWorkerPoolClosed", err)
		}
	})
}

type atomicCyclingAllocator struct {
	ids  []uint64
	next atomic.Uint64
}

func (a *atomicCyclingAllocator) Alloc(hint uint64) (uint64, error) {
	idx := a.next.Add(1) - 1
	return a.ids[idx%uint64(len(a.ids))], nil
}

func BenchmarkSpanNativeApplyLargeSingleSpanVarlen(b *testing.B) {
	const opCount = 16000
	val := bytes.Repeat([]byte("v"), 128)
	delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
	defer func() { _ = delta.Close() }()
	for i := 0; i < opCount; i++ {
		var k []byte
		if i%4 == 0 {
			k = []byte(fmt.Sprintf("zeta/varlen/tenant-0001/shard-0002/record-%08d/payload", i))
		} else {
			k = []byte(fmt.Sprintf("zeta/k/%08d", i))
		}
		if err := delta.Set(k, val); err != nil {
			b.Fatalf("delta.Set: %v", err)
		}
	}
	// Pre-sort batch entries once outside the timed loop.
	_ = delta.SortedEntries()

	for _, workers := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			p, err := pager.Open(filepath.Join(b.TempDir(), "index.db"), 65536)
			if err != nil {
				b.Fatalf("pager.Open: %v", err)
			}
			defer func() { _ = p.Close() }()

			seedZ := New(p, &MockAllocator{p: p})
			seedZ.SetLeafPrefixCompression(true)
			seedZ.SetIndexColumnarLeaves(true)
			seedZ.SetIndexShortestSeparators(true)

			seed := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
			for i := 0; i < 32; i++ {
				if err := seed.Set([]byte(fmt.Sprintf("alpha/%06d", i)), val); err != nil {
					b.Fatalf("seed.Set: %v", err)
				}
			}
			baseRoot, _, _, err := seedZ.Apply(allocEmptyLeafRoot(b, p), seed)
			_ = seed.Close()
			if err != nil {
				b.Fatalf("seed.Apply: %v", err)
			}

			// Pre-allocate a fixed pool of page IDs outside the timed loop so
			// benchmark iterations measure parallel leaf-page build scaling rather
			// than multi-GiB file-growth throttling.
			const poolPages = 2048
			firstPoolID, err := p.Alloc(poolPages)
			if err != nil {
				b.Fatalf("p.Alloc(pool): %v", err)
			}
			ids := make([]uint64, poolPages)
			for i := range ids {
				ids[i] = firstPoolID + uint64(i)
			}
			alloc := &atomicCyclingAllocator{ids: ids}
			z := New(p, alloc)
			z.SetLeafPrefixCompression(true)
			z.SetIndexColumnarLeaves(true)
			z.SetIndexShortestSeparators(true)

			var pool *ApplyWorkerPool
			if workers > 1 {
				pool = NewApplyWorkerPool(workers)
				defer pool.Close()
			}
			opts := ApplyOptions{
				SpanNativeApply:          true,
				ParallelApplyConcurrency: workers,
				ParallelApplyWorkerPool:  pool,
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				alloc.next.Store(0)
				res, err := z.ApplyWithOptions(baseRoot, delta, opts)
				if err != nil {
					b.Fatalf("ApplyWithOptions: %v", err)
				}
				if workers > 1 && res.SpanNativeWorkers != workers {
					b.Fatalf("SpanNativeWorkers=%d want %d", res.SpanNativeWorkers, workers)
				}
			}
			b.ReportMetric(float64(opCount*b.N)/b.Elapsed().Seconds(), "ops/s")
		})
	}
}
