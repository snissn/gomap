package tree

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

func buildTestInternalNode(t *testing.T, pageID uint64, opts node.BuilderOptions, seps [][]byte, children []uint64, fenceLow, fenceHigh []byte, setFence bool) *node.Node {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
	b.SetPageID(pageID)
	if setFence {
		b.SetInternalFenceBounds(fenceLow, fenceHigh)
	}
	for i := range seps {
		if err := b.AddInternalChildRef(seps[i], page.PageChildRef(children[i])); err != nil {
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	return b.Finish()
}

func TestInternalRouteEntryEquivalenceVarlenKeys(t *testing.T) {
	encodings := []struct {
		name string
		opts node.BuilderOptions
	}{
		{name: "plain", opts: node.BuilderOptions{}},
		{name: "base_delta", opts: node.BuilderOptions{InternalBaseDelta: true}},
		{name: "prefix_compressed", opts: node.BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: true}},
	}

	keySets := []struct {
		name   string
		seps   [][]byte
		probes [][]byte
	}{
		{
			name: "empty_and_short_mixed",
			seps: [][]byte{
				{},
				[]byte("a"),
				[]byte("ab"),
				[]byte("abc"),
				[]byte("b"),
				[]byte("zzzzzzzzzz"),
			},
			probes: [][]byte{
				{},
				{0x00},
				[]byte("a"),
				[]byte("aa"),
				[]byte("ab"),
				[]byte("abb"),
				[]byte("abc"),
				[]byte("abcd"),
				[]byte("b"),
				[]byte("ba"),
				[]byte("zzzzzzzzzz"),
				[]byte("zzzzzzzzzzz"),
				{0xff, 0xff},
			},
		},
		{
			name: "shared_prefix_varlen_1B_to_200B",
			seps: func() [][]byte {
				pfx := "tenant/prod/collection/orders/2026/"
				out := [][]byte{
					[]byte(pfx + "a"),
					[]byte(pfx + "aa"),
					[]byte(pfx + "ab/item-0001"),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("x"), 64))),
					[]byte(pfx + "c/" + string(bytes.Repeat([]byte("y"), 140))),
					[]byte(pfx + "d/end"),
				}
				return out
			}(),
			probes: func() [][]byte {
				pfx := "tenant/prod/collection/orders/2026/"
				return [][]byte{
					{},
					[]byte("a"),
					[]byte("tenant"),
					[]byte("tenant/prod/collection/orders/2026"),
					[]byte("tenant/prod/collection/orders/2025/z"),
					[]byte("tenant/prod/collection/orders/2027/a"),
					[]byte("z"),
					[]byte(pfx),
					[]byte(pfx + "0"),
					[]byte(pfx + "a"),
					[]byte(pfx + "a0"),
					[]byte(pfx + "aa"),
					[]byte(pfx + "aa0"),
					[]byte(pfx + "ab/item-0000"),
					[]byte(pfx + "ab/item-0001"),
					[]byte(pfx + "ab/item-0002"),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("x"), 63))),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("x"), 64))),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("x"), 65))),
					[]byte(pfx + "c/" + string(bytes.Repeat([]byte("y"), 140))),
					[]byte(pfx + "d/end"),
					[]byte(pfx + "d/end2"),
					[]byte(pfx + "z"),
				}
			}(),
		},
		{
			name: "single_entry_with_prefix",
			seps: [][]byte{
				[]byte("only-separator-key"),
			},
			probes: [][]byte{
				{},
				[]byte("a"),
				[]byte("only"),
				[]byte("only-separator-key"),
				[]byte("only-separator-key-2"),
				[]byte("zzz"),
			},
		},
		{
			name: "hex32_keys",
			seps: func() [][]byte {
				var seps [][]byte
				for i := 0; i < 40; i++ {
					raw := make([]byte, 16)
					raw[0] = byte(i * 6)
					raw[1] = byte(i * 3)
					raw[15] = byte(i)
					seps = append(seps, []byte(hex.EncodeToString(raw)))
				}
				sort.Slice(seps, func(i, j int) bool { return bytes.Compare(seps[i], seps[j]) < 0 })
				return seps
			}(),
			probes: func() [][]byte {
				var probes [][]byte
				probes = append(probes, []byte{}, []byte("0"), []byte("ffffffffffffffffffffffffffffffff"))
				for i := 0; i < 40; i++ {
					raw := make([]byte, 16)
					raw[0] = byte(i * 6)
					raw[1] = byte(i * 3)
					raw[15] = byte(i)
					k := []byte(hex.EncodeToString(raw))
					probes = append(probes, k)
					k2 := append([]byte(nil), k...)
					k2[len(k2)-1]++
					probes = append(probes, k2)
				}
				return probes
			}(),
		},
	}

	for _, enc := range encodings {
		for _, ks := range keySets {
			t.Run(enc.name+"/"+ks.name, func(t *testing.T) {
				children := make([]uint64, len(ks.seps))
				for i := range children {
					children[i] = uint64(100 + i)
				}
				n := buildTestInternalNode(t, 7, enc.opts, ks.seps, children, nil, nil, false)
				entry := buildInternalRouteEntry(7, n)
				if entry == nil {
					t.Fatalf("buildInternalRouteEntry returned nil for eligible page")
				}
				for _, probe := range ks.probes {
					want, _, err := n.SearchInternalChildID(probe)
					if err != nil {
						t.Fatalf("SearchInternalChildID(%q): %v", probe, err)
					}
					got := searchInternalRoute(entry, probe)
					if got != want {
						t.Fatalf("probe=%q: searchInternalRoute=%d, want %d", probe, got, want)
					}
				}
			})
		}
	}
}

func TestInternalRouteEntryOwnedMemoryNoMmapAlias(t *testing.T) {
	seps := [][]byte{
		[]byte("doc/alpha/1"),
		[]byte("doc/alpha/2"),
		[]byte("doc/alpha/3"),
	}
	children := []uint64{10, 20, 30}
	n := buildTestInternalNode(t, 5, node.BuilderOptions{InternalBaseDelta: true}, seps, children, []byte("doc/alpha/0"), []byte("doc/alpha/9"), true)
	entry := buildInternalRouteEntry(5, n)
	if entry == nil {
		t.Fatal("expected non-nil entry")
	}

	// Clobber the original page bytes completely.
	data := n.Data()
	for i := range data {
		data[i] = 0xFF
	}

	if got := searchInternalRoute(entry, []byte("doc/alpha/2")); got != 20 {
		t.Fatalf("after clobbering source page, got child %d, want 20", got)
	}
	if !entry.HasFenceBounds || string(entry.FenceLow) != "doc/alpha/0" || string(entry.FenceHigh) != "doc/alpha/9" {
		t.Fatalf("fence bounds aliased source page: low=%q high=%q", entry.FenceLow, entry.FenceHigh)
	}
}

func TestInternalRouteCacheIneligibleZeroAllocs(t *testing.T) {
	// 1. Leaf page -> ineligible, 0 allocs.
	leafBuf := make([]byte, page.PageSize)
	lb := node.NewBuilder(leafBuf, page.PageTypeLeaf)
	lb.SetPageID(10)
	if err := lb.AddLeafEntry([]byte("k1"), []byte("v1"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("AddLeafEntry: %v", err)
	}
	leafNode := lb.Finish()
	if allocs := testing.AllocsPerRun(500, func() {
		if buildInternalRouteEntry(10, leafNode) != nil {
			t.Fatal("expected nil for leaf page")
		}
	}); allocs != 0 {
		t.Fatalf("leaf buildInternalRouteEntry allocs = %v, want 0", allocs)
	}

	// 2. Internal page with leaf-log refs -> ineligible, 0 allocs.
	llBuf := make([]byte, page.PageSize)
	llb := node.NewBuilder(llBuf, page.PageTypeInternal)
	llb.SetPageID(11)
	if err := llb.AddInternalChildRef([]byte("k1"), page.LeafLogChildRef(page.LogRecordRef{FileID: 1, Offset: 64})); err != nil {
		t.Fatalf("AddInternalChildRef: %v", err)
	}
	llNode := llb.Finish()
	if !llNode.InternalLeafLogRefsEnabled() {
		t.Fatalf("expected InternalLeafLogRefsEnabled=true")
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if buildInternalRouteEntry(11, llNode) != nil {
			t.Fatal("expected nil for leaf-log-ref internal page")
		}
	}); allocs != 0 {
		t.Fatalf("leaf-log-ref buildInternalRouteEntry allocs = %v, want 0", allocs)
	}

	// 3. Empty internal page -> ineligible, 0 allocs.
	emptyBuf := make([]byte, page.PageSize)
	eb := node.NewBuilder(emptyBuf, page.PageTypeInternal)
	eb.SetPageID(12)
	emptyNode := eb.Finish()
	if allocs := testing.AllocsPerRun(500, func() {
		if buildInternalRouteEntry(12, emptyNode) != nil {
			t.Fatal("expected nil for empty internal page")
		}
	}); allocs != 0 {
		t.Fatalf("empty internal buildInternalRouteEntry allocs = %v, want 0", allocs)
	}
}

type testThreeLevelTree struct {
	pager   *pager.Pager
	tree    *Tree
	rootID  uint64
	midIDs  []uint64
	leafIDs []uint64
	keys    [][]byte
	vals    [][]byte
}

func buildTestThreeLevelVarlenTree(t testing.TB, internalOpts node.BuilderOptions, withRootFence bool) *testThreeLevelTree {
	t.Helper()
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 256*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	// Reserve pages 0, 1 for meta pages.
	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("Alloc meta: %v", err)
	}

	const (
		numMids        = 8
		leavesPerMid   = 8
		keysPerLeaf    = 16
		totalLeafPages = numMids * leavesPerMid
	)

	var (
		leafIDs []uint64
		leafMin [][]byte
		allKeys [][]byte
		allVals [][]byte
	)

	for l := 0; l < totalLeafPages; l++ {
		pid, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc leaf: %v", err)
		}
		buf := make([]byte, page.PageSize)
		lb := node.NewBuilder(buf, page.PageTypeLeaf)
		lb.SetPageID(pid)
		for j := 0; j < keysPerLeaf; j++ {
			idx := l*keysPerLeaf + j
			// Varying-length keys from ~24B to ~96B with shared prefix.
			padLen := (idx * 7) % 64
			k := []byte(fmt.Sprintf("app/v2/records/%04d/%02d/%s", l, j, bytes.Repeat([]byte{'a' + byte(idx%26)}, padLen)))
			v := []byte(fmt.Sprintf("val-%06d", idx))
			if err := lb.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("AddLeafEntry(%d): %v", idx, err)
			}
			if j == 0 {
				leafMin = append(leafMin, k)
			}
			allKeys = append(allKeys, k)
			allVals = append(allVals, v)
		}
		lb.Finish()
		if err := p.Write(pid, buf); err != nil {
			t.Fatalf("Write leaf %d: %v", pid, err)
		}
		leafIDs = append(leafIDs, pid)
	}

	var (
		midIDs []uint64
		midMin [][]byte
	)
	for m := 0; m < numMids; m++ {
		pid, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc mid: %v", err)
		}
		buf := make([]byte, page.PageSize)
		ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, internalOpts)
		ib.SetPageID(pid)
		for k := 0; k < leavesPerMid; k++ {
			li := m*leavesPerMid + k
			if k == 0 {
				midMin = append(midMin, leafMin[li])
			}
			if err := ib.AddInternalChildRef(leafMin[li], page.PageChildRef(leafIDs[li])); err != nil {
				t.Fatalf("AddInternalChildRef mid: %v", err)
			}
		}
		ib.Finish()
		if err := p.Write(pid, buf); err != nil {
			t.Fatalf("Write mid %d: %v", pid, err)
		}
		midIDs = append(midIDs, pid)
	}

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	rootBuf := make([]byte, page.PageSize)
	rb := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, internalOpts)
	rb.SetPageID(rootID)
	if withRootFence {
		rb.SetInternalFenceBounds(allKeys[0], []byte("app/v2/records/9999"))
	}
	for m := 0; m < numMids; m++ {
		if err := rb.AddInternalChildRef(midMin[m], page.PageChildRef(midIDs[m])); err != nil {
			t.Fatalf("AddInternalChildRef root: %v", err)
		}
	}
	rb.Finish()
	if err := p.Write(rootID, rootBuf); err != nil {
		t.Fatalf("Write root: %v", err)
	}

	return &testThreeLevelTree{
		pager:   p,
		tree:    New(p, nil, rootID),
		rootID:  rootID,
		midIDs:  midIDs,
		leafIDs: leafIDs,
		keys:    allKeys,
		vals:    allVals,
	}
}

func TestInternalRouteCacheEndToEndZeroAllocsAndInvalidation(t *testing.T) {
	tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, true)

	// Cold lookups populate the route cache for root and all mid internal nodes.
	dst := make([]byte, 0, 64)
	for i, k := range tt.keys {
		got, err := tt.tree.GetAppend(k, dst[:0])
		if err != nil {
			t.Fatalf("GetAppend(%d): %v", i, err)
		}
		if !bytes.Equal(got, tt.vals[i]) {
			t.Fatalf("GetAppend(%d) = %q, want %q", i, got, tt.vals[i])
		}
	}

	if tt.pager.GetInternalRoute(tt.rootID) == nil {
		t.Fatalf("expected root %d to be cached", tt.rootID)
	}
	for _, midID := range tt.midIDs {
		if tt.pager.GetInternalRoute(midID) == nil {
			t.Fatalf("expected mid %d to be cached", midID)
		}
	}

	// Fence bounds must still reject out-of-range keys on warm cache hit.
	if _, err := tt.tree.GetAppend([]byte("app/v1/before"), dst[:0]); err != ErrKeyNotFound {
		t.Fatalf("below low fence: err = %v, want ErrKeyNotFound", err)
	}
	if _, err := tt.tree.GetAppend([]byte("app/v2/records/9999"), dst[:0]); err != ErrKeyNotFound {
		t.Fatalf("at high fence: err = %v, want ErrKeyNotFound", err)
	}

	// Verify 0 allocations on warm cache hit via GetAppend.
	probeKey := tt.keys[len(tt.keys)/2]
	wantVal := tt.vals[len(tt.vals)/2]
	allocs := testing.AllocsPerRun(500, func() {
		got, err := tt.tree.GetAppend(probeKey, dst[:0])
		if err != nil || !bytes.Equal(got, wantVal) {
			t.Fatalf("warm GetAppend failed: got=%q err=%v", got, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm GetAppend allocs = %v, want 0", allocs)
	}

	// Verify GetUnsafe and GetEntry also match on warm cache.
	if got, err := tt.tree.GetUnsafe(probeKey); err != nil || !bytes.Equal(got, wantVal) {
		t.Fatalf("GetUnsafe = %q, %v; want %q", got, err, wantVal)
	}
	if ent, err := tt.tree.GetEntry(probeKey); err != nil || !bytes.Equal(ent.Value, wantVal) {
		t.Fatalf("GetEntry = %q, %v; want %q", ent.Value, err, wantVal)
	}

	// Verify VerifyOnRead(true) bypasses route cache and catches corruption.
	tt.pager.SetVerifyOnRead(true)
	raw, err := tt.pager.Get(tt.rootID)
	if err != nil {
		t.Fatalf("pager.Get(root): %v", err)
	}
	savedByte := raw[page.PageSize-1]
	raw[page.PageSize-1] ^= 0xFF
	if _, err := tt.tree.GetAppend(probeKey, dst[:0]); err == nil {
		t.Fatalf("expected checksum error with VerifyOnRead=true on corrupted root")
	}
	raw[page.PageSize-1] = savedByte
	tt.pager.SetVerifyOnRead(false)

	// COW invalidation: overwriting root via pager.Write invalidates route cache immediately.
	newRootBuf := make([]byte, page.PageSize)
	rb := node.NewBuilderWithOptions(newRootBuf, page.PageTypeInternal, node.BuilderOptions{InternalBaseDelta: true})
	rb.SetPageID(tt.rootID)
	// Point everything to leafIDs[0] only.
	if err := rb.AddInternalChildRef(tt.keys[0], page.PageChildRef(tt.leafIDs[0])); err != nil {
		t.Fatalf("AddInternalChildRef: %v", err)
	}
	rb.Finish()
	if err := tt.pager.Write(tt.rootID, newRootBuf); err != nil {
		t.Fatalf("pager.Write(root): %v", err)
	}
	if tt.pager.GetInternalRoute(tt.rootID) != nil {
		t.Fatalf("expected root route cache invalidated after Write")
	}
	// Now probeKey (from middle of tree) must return ErrKeyNotFound, while keys[0] is still found.
	if _, err := tt.tree.GetAppend(probeKey, dst[:0]); err != ErrKeyNotFound {
		t.Fatalf("after root rewrite, probeKey err = %v, want ErrKeyNotFound", err)
	}
	if got, err := tt.tree.GetAppend(tt.keys[0], dst[:0]); err != nil || !bytes.Equal(got, tt.vals[0]) {
		t.Fatalf("after root rewrite, keys[0] = %q, %v; want %q", got, err, tt.vals[0])
	}
}

func TestInternalRouteCacheConcurrentTreeReads(t *testing.T) {
	tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, false)

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dst := make([]byte, 0, 64)
			for i := 0; i < 400; i++ {
				idx := (i*13 + id*7) % len(tt.keys)
				got, err := tt.tree.GetAppend(tt.keys[idx], dst[:0])
				if err != nil {
					t.Errorf("GetAppend(%d): %v", idx, err)
					return
				}
				if !bytes.Equal(got, tt.vals[idx]) {
					t.Errorf("GetAppend(%d) = %q, want %q", idx, got, tt.vals[idx])
					return
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			tt.pager.InvalidateInternalRoute(tt.midIDs[i%len(tt.midIDs)])
			if i%25 == 0 {
				tt.pager.ClearInternalRouteCache()
			}
		}
	}()
	wg.Wait()
}

func BenchmarkTreeVarlenLookup(b *testing.B) {
	for _, enc := range []struct {
		name string
		opts node.BuilderOptions
	}{
		{name: "base_delta", opts: node.BuilderOptions{InternalBaseDelta: true}},
		{name: "plain", opts: node.BuilderOptions{}},
	} {
		b.Run(enc.name, func(b *testing.B) {
			tt := buildTestThreeLevelVarlenTree(b, enc.opts, false)
			dst := make([]byte, 0, 64)
			// Warm route cache.
			for _, k := range tt.keys {
				if _, err := tt.tree.GetAppend(k, dst[:0]); err != nil {
					b.Fatalf("warm GetAppend: %v", err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				idx := (i * 17) % len(tt.keys)
				var err error
				dst, err = tt.tree.GetAppend(tt.keys[idx], dst[:0])
				if err != nil {
					b.Fatalf("GetAppend: %v", err)
				}
			}
		})
	}
}

func TestInternalRouteCacheWideKeyPrefixAndColdMissZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "wide_cold.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	// Wide keys (>256B, <=512B) exercise the widened 512B prefixStack in buildInternalRouteEntry.
	widePrefix := string(bytes.Repeat([]byte("tenant-wide-key-prefix/"), 14)) // 322 bytes
	seps := [][]byte{
		[]byte(widePrefix + "0001"),
		[]byte(widePrefix + "0002"),
		[]byte(widePrefix + "0003"),
		[]byte(widePrefix + "0004"),
	}
	children := []uint64{10, 20, 30, 40}
	n := buildTestInternalNode(t, 50000, node.BuilderOptions{InternalBaseDelta: true}, seps, children, nil, nil, false)

	entry := buildInternalRouteEntry(50000, n)
	if entry == nil {
		t.Fatalf("expected non-nil entry for wide-key internal node")
	}
	if len(entry.Prefix) != len(widePrefix)+3 {
		t.Fatalf("unexpected prefix len=%d want %d", len(entry.Prefix), len(widePrefix)+3)
	}
	for i, k := range seps {
		if got := searchInternalRoute(entry, k); got != children[i] {
			t.Fatalf("searchInternalRoute(%d) = %d, want %d", i, got, children[i])
		}
	}

	// Fill all 8192 x 2 = 16384 ways in the pager cache so every set is full.
	// Use a deterministic pageID range well below 50000.
	for id := uint64(2); id < 2+32768; id++ {
		if p.ShouldCacheInternalRoute(id) {
			p.PutInternalRoute(id, &pager.InternalRouteEntry{PageID: id, Children: []uint64{1}})
		}
	}

	tr := New(p, nil, 2)
	probeKey := seps[2]
	var coldID uint64 = 100000
	allocs := testing.AllocsPerRun(500, func() {
		coldID++
		if _, ok := tr.cacheInternalRouteAndSearch(coldID, n, probeKey, false); ok {
			t.Fatalf("expected 1-hit cold page %d to skip route allocation", coldID)
		}
	})
	if allocs != 0 {
		t.Fatalf("cold 1-hit cacheInternalRouteAndSearch allocs = %v, want 0", allocs)
	}
}

func buildWideMultiLevelTree(b *testing.B, numL2 int) (*pager.Pager, *Tree, [][]byte) {
	b.Helper()
	dir := b.TempDir()
	p, err := pager.Open(filepath.Join(dir, "wide_tree.db"), 4*1024*1024)
	if err != nil {
		b.Fatalf("pager.Open: %v", err)
	}
	b.Cleanup(func() { _ = p.Close() })

	if _, err := p.Alloc(2); err != nil {
		b.Fatalf("Alloc meta: %v", err)
	}

	// Build a 4-level tree: 1 root -> L1 pages -> numL2 L2 pages -> leaves.
	// Keys are ~120B varlen_wide keys so internal pages have realistic fanout.
	const (
		keysPerLeaf   = 16
		l2PerL1       = 16
		l1FanoutLimit = 24
	)
	numLeaves := (numL2 + keysPerLeaf - 1) / keysPerLeaf
	widePad := string(bytes.Repeat([]byte("w"), 88))
	keys := make([][]byte, numL2)
	leafIDs := make([]uint64, numLeaves)

	for l := 0; l < numLeaves; l++ {
		pid, err := p.Alloc(1)
		if err != nil {
			b.Fatalf("Alloc leaf: %v", err)
		}
		buf := make([]byte, page.PageSize)
		lb := node.NewBuilder(buf, page.PageTypeLeaf)
		lb.SetPageID(pid)
		start := l * keysPerLeaf
		end := start + keysPerLeaf
		if end > numL2 {
			end = numL2
		}
		for i := start; i < end; i++ {
			k := []byte(fmt.Sprintf("wide/tenant/%06d/%s", i, widePad))
			v := []byte(fmt.Sprintf("v%06d", i))
			if err := lb.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
				b.Fatalf("AddLeafEntry(%d): %v", i, err)
			}
			keys[i] = k
		}
		lb.Finish()
		if err := p.Write(pid, buf); err != nil {
			b.Fatalf("Write leaf %d: %v", pid, err)
		}
		leafIDs[l] = pid
	}

	opts := node.BuilderOptions{InternalBaseDelta: true}
	l2IDs := make([]uint64, numL2)
	for i := 0; i < numL2; i++ {
		pid, err := p.Alloc(1)
		if err != nil {
			b.Fatalf("Alloc L2: %v", err)
		}
		buf := make([]byte, page.PageSize)
		ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		ib.SetPageID(pid)
		if err := ib.AddInternalChildRef(keys[i], page.PageChildRef(leafIDs[i/keysPerLeaf])); err != nil {
			b.Fatalf("AddInternalChildRef L2(%d): %v", i, err)
		}
		ib.Finish()
		if err := p.Write(pid, buf); err != nil {
			b.Fatalf("Write L2 %d: %v", pid, err)
		}
		l2IDs[i] = pid
	}

	// Build internal levels bottom-up until a single root remains.
	currIDs := l2IDs
	currMins := keys
	for len(currIDs) > 1 {
		fanout := l2PerL1
		if len(currIDs) <= l1FanoutLimit {
			fanout = len(currIDs)
		}
		nextCount := (len(currIDs) + fanout - 1) / fanout
		nextIDs := make([]uint64, nextCount)
		nextMins := make([][]byte, nextCount)
		for g := 0; g < nextCount; g++ {
			pid, err := p.Alloc(1)
			if err != nil {
				b.Fatalf("Alloc internal: %v", err)
			}
			buf := make([]byte, page.PageSize)
			ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
			ib.SetPageID(pid)
			start := g * fanout
			end := start + fanout
			if end > len(currIDs) {
				end = len(currIDs)
			}
			nextMins[g] = currMins[start]
			for j := start; j < end; j++ {
				if err := ib.AddInternalChildRef(currMins[j], page.PageChildRef(currIDs[j])); err != nil {
					b.Fatalf("AddInternalChildRef internal: %v", err)
				}
			}
			ib.Finish()
			if err := p.Write(pid, buf); err != nil {
				b.Fatalf("Write internal %d: %v", pid, err)
			}
			nextIDs[g] = pid
		}
		currIDs = nextIDs
		currMins = nextMins
	}

	return p, New(p, nil, currIDs[0]), keys
}

func BenchmarkInternalRouteCacheWideWorkingSet(b *testing.B) {
	for _, tc := range []struct {
		name  string
		numL2 int
	}{
		{name: "6000_internal_pages", numL2: 6000},
		{name: "20000_internal_pages", numL2: 20000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			_, tr, keys := buildWideMultiLevelTree(b, tc.numL2)
			dst := make([]byte, 0, 64)
			// Warmup pass across all keys.
			for _, k := range keys {
				var err error
				dst, err = tr.GetAppend(k, dst[:0])
				if err != nil {
					b.Fatalf("warmup GetAppend: %v", err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				idx := (i * 1009) % len(keys)
				var err error
				dst, err = tr.GetAppend(keys[idx], dst[:0])
				if err != nil {
					b.Fatalf("GetAppend(%d): %v", idx, err)
				}
			}
		})
	}
}
