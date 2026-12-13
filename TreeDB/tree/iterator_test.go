package tree

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

type countingValueReader struct {
	inner *mapValueReader
	reads int
}

func newCountingValueReader() *countingValueReader {
	return &countingValueReader{inner: newMapValueReader()}
}

func (r *countingValueReader) Add(value []byte) page.ValuePtr {
	return r.inner.Add(value)
}

func (r *countingValueReader) Read(ptr page.ValuePtr) ([]byte, error) {
	r.reads++
	return r.inner.Read(ptr)
}

func (r *countingValueReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	r.reads++
	return r.inner.ReadUnsafe(ptr)
}

type readOnlyLeafRefReader struct {
	values map[page.ValuePtr][]byte
}

func (r *readOnlyLeafRefReader) Read(ptr page.ValuePtr) ([]byte, error) {
	return r.ReadUnsafe(ptr)
}

func (r *readOnlyLeafRefReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	val, ok := r.values[ptr]
	if !ok {
		return nil, fmt.Errorf("value pointer not found")
	}
	return append([]byte(nil), val...), nil
}

func TestIterator_LeafRefFallbackCountsAsIteratorLoad(t *testing.T) {
	savedSampleMod := outerLeafReadSampleMod
	savedEstimator := outerLeafRecentReadEstimator
	resetOuterLeafReadStatsForTest()
	outerLeafReadSampleMod = 1
	outerLeafRecentReadEstimator = newOuterLeafRecentReadEstimator()
	defer func() {
		outerLeafReadSampleMod = savedSampleMod
		outerLeafRecentReadEstimator = savedEstimator
	}()

	leafPtr := page.LeafLogPtr{FileID: 1, Offset: 8}

	leafData := make([]byte, page.PageSize)
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(0)
	leaf.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{})
	leaf.UpdateChecksum()

	reader := &readOnlyLeafRefReader{
		values: map[page.ValuePtr][]byte{
			leafPtr.ValuePtr(): leafData,
		},
	}
	tr, closeTree := newTreeWithLeafLogRoot(t, reader, []byte{}, leafPtr)
	defer closeTree()
	it := tr.Iterator(nil, nil)
	defer it.Close()
	if !it.Valid() {
		t.Fatalf("expected valid iterator, err=%v", it.Error())
	}
	if got := string(it.Key()); got != "k" {
		t.Fatalf("Key=%q want %q", got, "k")
	}
	stats := OuterLeafReadStatsSnapshot()
	if stats.LoadsTotal == 0 {
		t.Fatalf("expected outer-leaf load to be counted")
	}
	if stats.IteratorLoadsTotal == 0 {
		t.Fatalf("expected iterator load to be counted")
	}
	if stats.PointLoadsTotal != 0 {
		t.Fatalf("PointLoadsTotal=%d want 0", stats.PointLoadsTotal)
	}
}

func TestIterator_LeafRefChecksumPolicyHonored(t *testing.T) {
	makeTree := func(checksumEnabled bool) *Tree {
		tracked := &trackedValueReaderWithChecksumMode{
			trackedValueReader:  &trackedValueReader{mapValueReader: newMapValueReader()},
			readChecksumEnabled: checksumEnabled,
		}
		leafData := make([]byte, page.PageSize)
		leaf := node.NewNode(leafData)
		leaf.SetType(page.PageTypeLeaf)
		leaf.SetPageID(1)
		leaf.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{})
		leaf.UpdateChecksum()
		leafData[8] ^= 0x01 // checksum field

		ptr := page.LeafLogPtr{
			FileID: 1,
			Offset: 8,
		}
		tracked.values[ptr.ValuePtr()] = leafData
		tr, _ := newTreeWithLeafLogRoot(t, tracked, []byte{}, ptr)
		return tr
	}

	t.Run("verify_enabled", func(t *testing.T) {
		tr := makeTree(true)
		it := tr.Iterator(nil, nil)
		defer it.Close()
		if it.Valid() {
			t.Fatalf("expected invalid iterator on checksum mismatch")
		}
		if err := it.Error(); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("expected checksum mismatch error, got %v", err)
		}
	})

	t.Run("verify_disabled", func(t *testing.T) {
		tr := makeTree(false)
		it := tr.Iterator(nil, nil)
		defer it.Close()
		if !it.Valid() {
			t.Fatalf("expected valid iterator")
		}
		if got := string(it.Key()); got != "k" {
			t.Fatalf("key=%q want %q", got, "k")
		}
		if got := string(it.Value()); got != "v" {
			t.Fatalf("value=%q want %q", got, "v")
		}
		if err := it.Error(); err != nil {
			t.Fatalf("unexpected iterator error: %v", err)
		}
	})
}

func TestIteratorTrimReusableBuffers(t *testing.T) {
	it := &Iterator{}
	it.ptrScratch = make([]byte, 0, 128)
	it.prefetchPtrs = make([]page.ValuePtr, 0, 8)
	it.stack = make([]CursorItem, 0, 64)
	buf := it.trimReusableBuffers()
	if cap(buf.ptrScratch) != 128 {
		t.Fatalf("ptr scratch cap=%d want=128", cap(buf.ptrScratch))
	}
	if cap(buf.prefetchPtrs) != 8 {
		t.Fatalf("prefetch ptr cap=%d want=8", cap(buf.prefetchPtrs))
	}
	if cap(buf.stack) != 64 {
		t.Fatalf("stack cap=%d want=64", cap(buf.stack))
	}

	it = &Iterator{}
	it.ptrScratch = make([]byte, 0, iteratorPoolMaxScratchBytes+1)
	it.prefetchPtrs = make([]page.ValuePtr, 0, iteratorPoolMaxPrefetchCap+1)
	it.stack = make([]CursorItem, 0, iteratorPoolMaxStackCap+1)
	buf = it.trimReusableBuffers()
	if cap(buf.ptrScratch) != 0 {
		t.Fatalf("oversized ptr scratch should be dropped (cap=%d)", cap(buf.ptrScratch))
	}
	if cap(buf.prefetchPtrs) != 0 {
		t.Fatalf("oversized prefetch ptrs should be dropped (cap=%d)", cap(buf.prefetchPtrs))
	}
	if cap(buf.stack) != 0 {
		t.Fatalf("oversized stack should be dropped (cap=%d)", cap(buf.stack))
	}
}

func TestIteratorInstallReusableBuffersFallbacksToStackBuf(t *testing.T) {
	it := &Iterator{}
	it.installReusableBuffers(iteratorReusableBuffers{})
	if cap(it.stack) != len(it.stackBuf) {
		t.Fatalf("stack cap=%d want inline=%d", cap(it.stack), len(it.stackBuf))
	}
	if len(it.stack) != 0 {
		t.Fatalf("stack len=%d want 0", len(it.stack))
	}
}

func TestIterator(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Build Tree
	// Root (0) -> Internal
	// Child 1 (Left) -> "A", "C"
	// Child 2 (Right) -> "E", "G"

	p.Alloc(3) // 0, 1, 2

	// Leaf 1
	d1, _ := p.Get(1)
	n1 := node.NewNode(d1)
	n1.SetPageID(1)
	n1.SetType(page.PageTypeLeaf)
	n1.AddLeafEntry([]byte("A"), []byte("valA"), node.FlagInline, page.ValuePtr{})
	n1.AddLeafEntry([]byte("C"), []byte("valC"), node.FlagInline, page.ValuePtr{})
	n1.UpdateChecksum()

	// Leaf 2
	d2, _ := p.Get(2)
	n2 := node.NewNode(d2)
	n2.SetPageID(2)
	n2.SetType(page.PageTypeLeaf)
	n2.AddLeafEntry([]byte("E"), []byte("valE"), node.FlagInline, page.ValuePtr{})
	n2.AddLeafEntry([]byte("G"), []byte("valG"), node.FlagInline, page.ValuePtr{})
	n2.UpdateChecksum()

	// Root
	d0, _ := p.Get(0)
	n0 := node.NewNode(d0)
	n0.SetPageID(0)
	n0.SetType(page.PageTypeInternal)
	n0.AddInternalChild([]byte(""), 1)  // Min key
	n0.AddInternalChild([]byte("D"), 2) // Split key
	n0.UpdateChecksum()

	tr := New(p, panicValueReader{}, 0)

	// 1. Full Forward
	t.Run("Forward", func(t *testing.T) {
		it := tr.Iterator(nil, nil)
		expected := []string{"A", "C", "E", "G"}
		i := 0
		for ; it.Valid(); it.Next() {
			k := string(it.Key())
			if k != expected[i] {
				t.Errorf("Idx %d: expected %s, got %s", i, expected[i], k)
			}
			i++
		}
		if i != len(expected) {
			t.Errorf("Expected %d items, got %d", len(expected), i)
		}
		it.Close()
	})

	// 2. Full Reverse
	t.Run("Reverse", func(t *testing.T) {
		it := tr.ReverseIterator(nil, nil)
		expected := []string{"G", "E", "C", "A"}
		i := 0
		for ; it.Valid(); it.Next() {
			k := string(it.Key())
			if k != expected[i] {
				t.Errorf("Idx %d: expected %s, got %s", i, expected[i], k)
			}
			i++
		}
		if i != len(expected) {
			t.Errorf("Expected %d items, got %d", len(expected), i)
		}
		it.Close()
	})

	// 3. Range Forward [B, F) -> C, E
	t.Run("RangeForward", func(t *testing.T) {
		it := tr.Iterator([]byte("B"), []byte("F"))
		expected := []string{"C", "E"}
		i := 0
		for ; it.Valid(); it.Next() {
			k := string(it.Key())
			if k != expected[i] {
				t.Errorf("Idx %d: expected %s, got %s", i, expected[i], k)
			}
			i++
		}
		if i != len(expected) {
			t.Errorf("Expected %d items, got %d", len(expected), i)
		}
		it.Close()
	})

	// 4. Range Reverse [B, F) -> E, C
	t.Run("RangeReverse", func(t *testing.T) {
		it := tr.ReverseIterator([]byte("B"), []byte("F"))
		expected := []string{"E", "C"}
		i := 0
		for ; it.Valid(); it.Next() {
			k := string(it.Key())
			if k != expected[i] {
				t.Errorf("Idx %d: expected %s, got %s", i, expected[i], k)
			}
			i++
		}
		if i != len(expected) {
			t.Errorf("Expected %d items, got %d", len(expected), i)
		}
		it.Close()
	})

	t.Run("OpenEndedLowerBoundSeekRemainsEmpty", func(t *testing.T) {
		start := []byte("Z")
		targets := []struct {
			name string
			key  []byte
		}{
			{name: "nil", key: nil},
			{name: "below", key: []byte("A")},
			{name: "inside", key: []byte("Z")},
			{name: "above", key: []byte{0xff}},
		}
		for _, reverse := range []bool{false, true} {
			name := map[bool]string{false: "forward", true: "reverse"}[reverse]
			t.Run(name, func(t *testing.T) {
				var it iterator.UnsafeIterator
				if reverse {
					it = tr.ReverseIterator(start, nil)
				} else {
					it = tr.Iterator(start, nil)
				}
				defer it.Close()
				if it.Valid() {
					t.Fatalf("iterator construction exposed key %q below start %q", it.Key(), start)
				}
				for _, target := range targets {
					t.Run(target.name, func(t *testing.T) {
						it.Seek(target.key)
						if it.Valid() {
							t.Fatalf("Seek(%x) exposed key %q below start %q", target.key, it.Key(), start)
						}
						if err := it.Error(); err != nil {
							t.Fatalf("Seek(%x) error=%v", target.key, err)
						}
					})
				}
			})
		}
	})

	t.Run("OpenEndedLowerBoundSeekClampsToDomain", func(t *testing.T) {
		start := []byte("D")
		tests := []struct {
			name    string
			target  []byte
			forward string
			reverse string
		}{
			{name: "nil", target: nil, forward: "E", reverse: "G"},
			{name: "below", target: []byte("A"), forward: "E"},
			{name: "inside", target: []byte("F"), forward: "G", reverse: "E"},
			{name: "above", target: []byte{0xff}, reverse: "G"},
		}
		for _, reverse := range []bool{false, true} {
			name := map[bool]string{false: "forward", true: "reverse"}[reverse]
			t.Run(name, func(t *testing.T) {
				var it iterator.UnsafeIterator
				if reverse {
					it = tr.ReverseIterator(start, nil)
				} else {
					it = tr.Iterator(start, nil)
				}
				defer it.Close()
				for _, test := range tests {
					t.Run(test.name, func(t *testing.T) {
						it.Seek(test.target)
						want := test.forward
						if reverse {
							want = test.reverse
						}
						if want == "" {
							if it.Valid() {
								t.Fatalf("Seek(%x) key=%q want invalid", test.target, it.Key())
							}
						} else if !it.Valid() || string(it.Key()) != want {
							t.Fatalf("Seek(%x) valid=%v key=%q want %q", test.target, it.Valid(), it.Key(), want)
						}
						if err := it.Error(); err != nil {
							t.Fatalf("Seek(%x) error=%v", test.target, err)
						}
					})
				}
			})
		}
	})

	t.Run("ViewSemantics", func(t *testing.T) {
		it := tr.Iterator(nil, nil)
		if !it.Valid() {
			t.Fatalf("expected iterator to be valid")
		}

		k := it.Key()
		uk := it.UnsafeKey()
		if len(k) == 0 || len(uk) == 0 {
			t.Fatalf("expected non-empty key views")
		}
		if unsafe.Pointer(&k[0]) != unsafe.Pointer(&uk[0]) {
			t.Fatalf("expected Key() to be a view (same backing) as UnsafeKey()")
		}

		v := it.Value()
		uv := it.UnsafeValue()
		if len(v) == 0 || len(uv) == 0 {
			t.Fatalf("expected non-empty value views")
		}
		if unsafe.Pointer(&v[0]) != unsafe.Pointer(&uv[0]) {
			t.Fatalf("expected Value() to be a view (same backing) as UnsafeValue()")
		}

		kc := it.KeyCopy(nil)
		vc := it.ValueCopy(nil)
		if len(kc) == 0 || len(vc) == 0 {
			t.Fatalf("expected KeyCopy/ValueCopy to return bytes")
		}
		if unsafe.Pointer(&kc[0]) == unsafe.Pointer(&k[0]) {
			t.Fatalf("expected KeyCopy to allocate a distinct buffer")
		}
		if unsafe.Pointer(&vc[0]) == unsafe.Pointer(&v[0]) {
			t.Fatalf("expected ValueCopy to allocate a distinct buffer")
		}
		it.Close()
	})
}

func TestIterator_SkipsTombstones(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1) // 0

	d0, _ := p.Get(0)
	n0 := node.NewNode(d0)
	n0.SetPageID(0)
	n0.SetType(page.PageTypeLeaf)
	n0.AddLeafEntry([]byte("A"), []byte("valA"), node.FlagInline, page.ValuePtr{})
	n0.AddLeafEntry([]byte("B"), nil, node.FlagTombstone, page.ValuePtr{})
	n0.AddLeafEntry([]byte("C"), []byte("valC"), node.FlagInline, page.ValuePtr{})
	n0.UpdateChecksum()

	tr := New(p, panicValueReader{}, 0)

	it := tr.Iterator(nil, nil)
	got := make([]string, 0, 2)
	for ; it.Valid(); it.Next() {
		got = append(got, string(it.Key()))
	}
	_ = it.Close()

	if len(got) != 2 || got[0] != "A" || got[1] != "C" {
		t.Fatalf("expected [A C], got %v", got)
	}
}

func TestIterator_IncludeTombstones(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1) // 0

	d0, _ := p.Get(0)
	n0 := node.NewNode(d0)
	n0.SetPageID(0)
	n0.SetType(page.PageTypeLeaf)
	n0.AddLeafEntry([]byte("A"), []byte("valA"), node.FlagInline, page.ValuePtr{})
	n0.AddLeafEntry([]byte("B"), nil, node.FlagTombstone, page.ValuePtr{})
	n0.AddLeafEntry([]byte("C"), []byte("valC"), node.FlagInline, page.ValuePtr{})
	n0.UpdateChecksum()

	tr := New(p, panicValueReader{}, 0)
	it := tr.IteratorWithOptions(nil, nil, IteratorOptions{
		Mode:              IteratorModePointerProjection,
		IncludeTombstones: true,
	})
	defer it.Close()

	type row struct {
		key   string
		flags byte
	}
	rows := make([]row, 0, 3)
	for ; it.Valid(); it.Next() {
		_, _, flags := it.UnsafeEntry()
		rows = append(rows, row{key: string(it.Key()), flags: flags})
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}
	if rows[0].key != "A" || rows[1].key != "B" || rows[2].key != "C" {
		t.Fatalf("expected [A B C], got [%s %s %s]", rows[0].key, rows[1].key, rows[2].key)
	}
	if rows[1].flags&node.FlagTombstone == 0 {
		t.Fatalf("expected B to be tombstoned, flags=%08b", rows[1].flags)
	}
}

func TestReverseIterator_IncludeTombstones(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1) // 0

	d0, _ := p.Get(0)
	n0 := node.NewNode(d0)
	n0.SetPageID(0)
	n0.SetType(page.PageTypeLeaf)
	n0.AddLeafEntry([]byte("A"), []byte("valA"), node.FlagInline, page.ValuePtr{})
	n0.AddLeafEntry([]byte("B"), nil, node.FlagTombstone, page.ValuePtr{})
	n0.AddLeafEntry([]byte("C"), []byte("valC"), node.FlagInline, page.ValuePtr{})
	n0.UpdateChecksum()

	tr := New(p, panicValueReader{}, 0)
	it := tr.ReverseIteratorWithOptions(nil, nil, IteratorOptions{
		Mode:              IteratorModePointerProjection,
		IncludeTombstones: true,
	})
	defer it.Close()

	type row struct {
		key   string
		flags byte
	}
	rows := make([]row, 0, 3)
	for ; it.Valid(); it.Next() {
		_, _, flags := it.UnsafeEntry()
		rows = append(rows, row{key: string(it.Key()), flags: flags})
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}
	if rows[0].key != "C" || rows[1].key != "B" || rows[2].key != "A" {
		t.Fatalf("expected [C B A], got [%s %s %s]", rows[0].key, rows[1].key, rows[2].key)
	}
	if rows[1].flags&node.FlagTombstone == 0 {
		t.Fatalf("expected B to be tombstoned, flags=%08b", rows[1].flags)
	}
}

func TestIterator_PointerKeysOnly_DoesNotReadValues(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1) // 0

	d0, _ := p.Get(0)
	n0 := node.NewNode(d0)
	n0.SetPageID(0)
	n0.SetType(page.PageTypeLeaf)
	n0.AddLeafEntry([]byte("A"), nil, node.FlagPointer, page.ValuePtr{Offset: 1, Length: 3, FileID: 1})
	n0.AddLeafEntry([]byte("B"), nil, node.FlagTombstone, page.ValuePtr{})
	n0.AddLeafEntry([]byte("C"), nil, node.FlagPointer, page.ValuePtr{Offset: 5, Length: 3, FileID: 1})
	n0.UpdateChecksum()

	tr := New(p, panicValueReader{}, 0)
	it := tr.Iterator(nil, nil)
	defer it.Close()

	var keys []string
	for ; it.Valid(); it.Next() {
		keys = append(keys, string(it.Key()))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(keys) != 2 || keys[0] != "A" || keys[1] != "C" {
		t.Fatalf("expected [A C], got %v", keys)
	}
}

func TestIterator_KeysOnly_DoesNotResolveValuePointers(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1)
	reader := newCountingValueReader()
	ptrA := reader.Add([]byte("pointer-A"))
	ptrC := reader.Add([]byte("pointer-C"))

	d0, _ := p.Get(0)
	n0 := node.NewNode(d0)
	n0.SetPageID(0)
	n0.SetType(page.PageTypeLeaf)
	n0.AddLeafEntry([]byte("A"), nil, node.FlagPointer, ptrA)
	n0.AddLeafEntry([]byte("B"), []byte("inline-B"), node.FlagInline, page.ValuePtr{})
	n0.AddLeafEntry([]byte("C"), nil, node.FlagPointer, ptrC)
	n0.UpdateChecksum()

	tr := New(p, reader, 0)
	it := tr.IteratorWithOptions(nil, nil, IteratorOptions{Mode: IteratorModeKeysOnly})
	defer it.Close()

	var keys []string
	for ; it.Valid(); it.Next() {
		keys = append(keys, string(it.Key()))
		if got := it.Value(); got != nil {
			t.Fatalf("keys-only iterator returned value for key %q", string(it.Key()))
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(keys) != 3 || keys[0] != "A" || keys[1] != "B" || keys[2] != "C" {
		t.Fatalf("expected [A B C], got %v", keys)
	}
	if reader.reads != 0 {
		t.Fatalf("keys-only iterator performed %d pointer reads, want 0", reader.reads)
	}
}

func TestIterator_ProjectionMode_PartialDecodeParity(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1)
	reader := newCountingValueReader()
	ptrA := reader.Add([]byte("pointer-A"))
	ptrC := reader.Add([]byte("pointer-C"))

	d0, _ := p.Get(0)
	n0 := node.NewNode(d0)
	n0.SetPageID(0)
	n0.SetType(page.PageTypeLeaf)
	n0.AddLeafEntry([]byte("A"), nil, node.FlagPointer, ptrA)
	n0.AddLeafEntry([]byte("B"), []byte("inline-B"), node.FlagInline, page.ValuePtr{})
	n0.AddLeafEntry([]byte("C"), nil, node.FlagPointer, ptrC)
	n0.UpdateChecksum()

	type row struct {
		key   []byte
		value []byte
		ptr   page.ValuePtr
		flags byte
	}

	tr := New(p, reader, 0)
	proj := tr.IteratorWithOptions(nil, nil, IteratorOptions{Mode: IteratorModePointerProjection})
	projRows := make([]row, 0, 3)
	for ; proj.Valid(); proj.Next() {
		val, ptr, flags := proj.UnsafeEntry()
		projRows = append(projRows, row{
			key:   append([]byte(nil), proj.Key()...),
			value: append([]byte(nil), val...),
			ptr:   ptr,
			flags: flags,
		})
	}
	if err := proj.Error(); err != nil {
		_ = proj.Close()
		t.Fatalf("projection iterator error: %v", err)
	}
	_ = proj.Close()
	if reader.reads != 0 {
		t.Fatalf("projection iterator performed %d pointer reads, want 0", reader.reads)
	}

	full := tr.Iterator(nil, nil)
	fullRows := make([]row, 0, 3)
	for ; full.Valid(); full.Next() {
		_, ptr, flags := full.UnsafeEntry()
		val := full.Value()
		fullRows = append(fullRows, row{
			key:   append([]byte(nil), full.Key()...),
			value: append([]byte(nil), val...),
			ptr:   ptr,
			flags: flags,
		})
	}
	if err := full.Error(); err != nil {
		_ = full.Close()
		t.Fatalf("full iterator error: %v", err)
	}
	_ = full.Close()

	if len(projRows) != len(fullRows) {
		t.Fatalf("row count mismatch: projection=%d full=%d", len(projRows), len(fullRows))
	}
	for i := range fullRows {
		if !bytes.Equal(projRows[i].key, fullRows[i].key) {
			t.Fatalf("key mismatch at %d: projection=%q full=%q", i, projRows[i].key, fullRows[i].key)
		}
		if projRows[i].flags != fullRows[i].flags {
			t.Fatalf("flags mismatch at %d: projection=%d full=%d", i, projRows[i].flags, fullRows[i].flags)
		}
		if fullRows[i].flags&node.FlagPointer != 0 {
			if projRows[i].value != nil {
				t.Fatalf("projection expected nil value for pointer key %q", projRows[i].key)
			}
			if projRows[i].ptr != fullRows[i].ptr {
				t.Fatalf("pointer metadata mismatch for key %q", projRows[i].key)
			}
			continue
		}
		if !bytes.Equal(projRows[i].value, fullRows[i].value) {
			t.Fatalf("inline projection mismatch for key %q", projRows[i].key)
		}
	}
	if reader.reads == 0 {
		t.Fatalf("full iterator expected to perform pointer reads")
	}
}

func TestIterator_CombinedColumnarPrefixV2(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1) // root leaf page 0

	data0, _ := p.Get(0)
	b := node.NewBuilderWithOptions(data0, page.PageTypeLeaf, node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		PackedValuePtr:        true,
	})
	b.SetPageID(0)

	type entry struct {
		key   string
		value []byte
		flags byte
		ptr   page.ValuePtr
	}
	entries := []entry{
		{key: "aa00", flags: node.FlagPointer, ptr: page.ValuePtr{Offset: 1, Length: 10, FileID: 1}},
		{key: "aa01", flags: node.FlagInline, value: []byte("v1")},
		{key: "aa02", flags: node.FlagTombstone},
		{key: "aa03", flags: node.FlagPointer, ptr: page.ValuePtr{Offset: 2, Length: 11, FileID: 1}},
		{key: "aa04", flags: node.FlagInline, value: []byte("v4")},
	}
	for _, e := range entries {
		if err := b.AddLeafEntry([]byte(e.key), e.value, e.flags, e.ptr); err != nil {
			t.Fatalf("AddLeafEntry(%s): %v", e.key, err)
		}
	}
	n := b.Finish()
	if !n.VerifyChecksum() {
		t.Fatalf("checksum mismatch")
	}

	tr := New(p, panicValueReader{}, 0)

	t.Run("Forward", func(t *testing.T) {
		it := tr.Iterator(nil, nil)
		defer it.Close()
		var keys []string
		for ; it.Valid(); it.Next() {
			keys = append(keys, string(it.Key()))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iterator error: %v", err)
		}
		want := []string{"aa00", "aa01", "aa03", "aa04"}
		if len(keys) != len(want) {
			t.Fatalf("expected %v, got %v", want, keys)
		}
		for i := range want {
			if keys[i] != want[i] {
				t.Fatalf("expected %v, got %v", want, keys)
			}
		}
	})

	t.Run("Reverse", func(t *testing.T) {
		it := tr.ReverseIterator(nil, nil)
		defer it.Close()
		var keys []string
		for ; it.Valid(); it.Next() {
			keys = append(keys, string(it.Key()))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iterator error: %v", err)
		}
		want := []string{"aa04", "aa03", "aa01", "aa00"}
		if len(keys) != len(want) {
			t.Fatalf("expected %v, got %v", want, keys)
		}
		for i := range want {
			if keys[i] != want[i] {
				t.Fatalf("expected %v, got %v", want, keys)
			}
		}
	})

	t.Run("Range", func(t *testing.T) {
		it := tr.Iterator([]byte("aa01"), []byte("aa04"))
		defer it.Close()
		var keys []string
		for ; it.Valid(); it.Next() {
			keys = append(keys, string(it.Key()))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iterator error: %v", err)
		}
		want := []string{"aa01", "aa03"}
		if len(keys) != len(want) {
			t.Fatalf("expected %v, got %v", want, keys)
		}
		for i := range want {
			if keys[i] != want[i] {
				t.Fatalf("expected %v, got %v", want, keys)
			}
		}
	})
}

func TestIterator_SeekPrunesByFence(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1) // root internal page 0

	data0, _ := p.Get(0)
	b := node.NewBuilderWithOptions(data0, page.PageTypeInternal, node.BuilderOptions{
		InternalBaseDelta: true,
	})
	b.SetPageID(0)
	b.SetInternalFenceBounds([]byte("10"), []byte("20"))
	if err := b.AddInternalChild([]byte("10"), 9999); err != nil {
		t.Fatalf("AddInternalChild: %v", err)
	}
	b.Finish()

	tr := New(p, panicValueReader{}, 0)
	it := tr.Iterator([]byte("20"), nil)
	defer it.Close()

	if it.Valid() {
		t.Fatalf("expected iterator to be invalid when seek key is out of fenced range")
	}
	if err := it.Error(); err != nil {
		t.Fatalf("expected seek prune without descent error, got %v", err)
	}
}

func TestIterator_CombinedColumnarPrefixV2_MultiRestartBlocks(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1) // root leaf page 0

	data0, _ := p.Get(0)
	b := node.NewBuilderWithOptions(data0, page.PageTypeLeaf, node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		PackedValuePtr:        true,
	})
	b.SetPageID(0)

	var allLive []string
	for i := 0; i < 48; i++ {
		key := fmt.Sprintf("aa%04d", i)
		flags := byte(node.FlagInline)
		value := []byte{byte(i)}
		ptr := page.ValuePtr{}
		switch {
		case i%9 == 0:
			flags = node.FlagTombstone
			value = nil
		case i%2 == 0:
			flags = node.FlagPointer
			value = nil
			ptr = page.ValuePtr{Offset: uint64(100 + i), Length: uint32(10 + i), FileID: 1}
		}
		if flags&node.FlagTombstone == 0 {
			allLive = append(allLive, key)
		}
		if err := b.AddLeafEntry([]byte(key), value, flags, ptr); err != nil {
			t.Fatalf("AddLeafEntry(%s): %v", key, err)
		}
	}
	n := b.Finish()
	if !n.VerifyChecksum() {
		t.Fatalf("checksum mismatch")
	}

	tr := New(p, panicValueReader{}, 0)

	t.Run("Forward", func(t *testing.T) {
		it := tr.Iterator(nil, nil)
		defer it.Close()

		var got []string
		for ; it.Valid(); it.Next() {
			got = append(got, string(it.Key()))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iterator error: %v", err)
		}
		if len(got) != len(allLive) {
			t.Fatalf("expected %d keys, got %d", len(allLive), len(got))
		}
		for i := range allLive {
			if got[i] != allLive[i] {
				t.Fatalf("forward mismatch at %d: expected %q, got %q", i, allLive[i], got[i])
			}
		}
	})

	t.Run("Reverse", func(t *testing.T) {
		it := tr.ReverseIterator(nil, nil)
		defer it.Close()

		var got []string
		for ; it.Valid(); it.Next() {
			got = append(got, string(it.Key()))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iterator error: %v", err)
		}
		if len(got) != len(allLive) {
			t.Fatalf("expected %d keys, got %d", len(allLive), len(got))
		}
		for i := range allLive {
			want := allLive[len(allLive)-1-i]
			if got[i] != want {
				t.Fatalf("reverse mismatch at %d: expected %q, got %q", i, want, got[i])
			}
		}
	})

	t.Run("Range", func(t *testing.T) {
		start := []byte("aa0010")
		end := []byte("aa0030")
		it := tr.Iterator(start, end)
		defer it.Close()

		var got []string
		for ; it.Valid(); it.Next() {
			got = append(got, string(it.Key()))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iterator error: %v", err)
		}

		var want []string
		for _, k := range allLive {
			if k >= string(start) && k < string(end) {
				want = append(want, k)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("expected %d keys, got %d", len(want), len(got))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("range mismatch at %d: expected %q, got %q", i, want[i], got[i])
			}
		}
	})
}

type countingBatchValueReader struct {
	values      map[page.ValuePtr][]byte
	singleCalls int
	batchCalls  int
	batchSizes  []int
}

func newCountingBatchValueReader() *countingBatchValueReader {
	return &countingBatchValueReader{
		values: make(map[page.ValuePtr][]byte),
	}
}

func (r *countingBatchValueReader) add(fileID uint32, offset uint64, value string) page.ValuePtr {
	ptr := page.ValuePtr{
		FileID: fileID,
		Offset: offset,
		Length: uint32(len(value)),
	}
	r.values[ptr] = []byte(value)
	return ptr
}

func (r *countingBatchValueReader) addPtr(ptr page.ValuePtr, value string) page.ValuePtr {
	r.values[ptr] = []byte(value)
	return ptr
}

func (r *countingBatchValueReader) Read(ptr page.ValuePtr) ([]byte, error) {
	v, ok := r.values[ptr]
	if !ok {
		return nil, fmt.Errorf("value pointer not found: %+v", ptr)
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out, nil
}

func (r *countingBatchValueReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	v, ok := r.values[ptr]
	if !ok {
		return nil, fmt.Errorf("value pointer not found: %+v", ptr)
	}
	return v, nil
}

func (r *countingBatchValueReader) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	r.singleCalls++
	v, err := r.ReadUnsafe(ptr)
	if err != nil {
		return nil, err
	}
	dst = append(dst[:0], v...)
	return dst, nil
}

func (r *countingBatchValueReader) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	r.batchCalls++
	r.batchSizes = append(r.batchSizes, len(ptrs))
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	for i, ptr := range ptrs {
		v, err := r.ReadUnsafe(ptr)
		if err != nil {
			return nil, err
		}
		dst[i] = append(dst[i][:0], v...)
	}
	return dst, nil
}

func TestIterator_GroupedPointerBatching_StableOrdering(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1)
	data, _ := p.Get(0)
	n := node.NewNode(data)
	n.SetPageID(0)
	n.SetType(page.PageTypeLeaf)

	reader := newCountingBatchValueReader()
	var wantKeys []string
	var wantVals []string
	for i := 0; i < 12; i++ {
		key := fmt.Sprintf("k%02d", i)
		val := fmt.Sprintf("v%02d", i)
		ptr := reader.add(page.ValueLogFileID(1), uint64(100+i*8), val)
		if err := n.AddLeafEntry([]byte(key), nil, node.FlagPointer, ptr); err != nil {
			t.Fatalf("AddLeafEntry(%s): %v", key, err)
		}
		wantKeys = append(wantKeys, key)
		wantVals = append(wantVals, val)
	}
	n.UpdateChecksum()

	tr := New(p, reader, 0)
	it := tr.Iterator(nil, nil)
	defer it.Close()

	var gotKeys []string
	var gotVals []string
	for ; it.Valid(); it.Next() {
		gotKeys = append(gotKeys, string(it.Key()))
		gotVals = append(gotVals, string(it.ValueCopy(nil)))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(gotKeys) != len(wantKeys) {
		t.Fatalf("keys length mismatch: got=%d want=%d", len(gotKeys), len(wantKeys))
	}
	for i := range wantKeys {
		if gotKeys[i] != wantKeys[i] || gotVals[i] != wantVals[i] {
			t.Fatalf("entry %d mismatch: got=(%q,%q) want=(%q,%q)", i, gotKeys[i], gotVals[i], wantKeys[i], wantVals[i])
		}
	}
	if reader.batchCalls == 0 {
		t.Fatalf("expected batched pointer reads, got batchCalls=0")
	}
	if reader.singleCalls != 0 {
		t.Fatalf("expected no single pointer reads for contiguous pointer run, got singleCalls=%d", reader.singleCalls)
	}
}

func TestIterator_GroupedRecordPointerPrefetch_ExtendsSameRecordRun(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1)
	data, _ := p.Get(0)
	n := node.NewNode(data)
	n.SetPageID(0)
	n.SetType(page.PageTypeLeaf)

	reader := newCountingBatchValueReader()
	const groupedRecordLen = 4096
	for i := 0; i < 8; i++ {
		key := fmt.Sprintf("k%02d", i)
		val := fmt.Sprintf("grouped-v%02d", i)
		ptr := page.ValuePtr{
			FileID: page.ValueLogFileID(1),
			Offset: 2048,
			Length: page.ValuePtrMarkGrouped(groupedRecordLen, uint8(i)),
		}
		reader.addPtr(ptr, val)
		if err := n.AddLeafEntry([]byte(key), nil, node.FlagPointer, ptr); err != nil {
			t.Fatalf("AddLeafEntry(%s): %v", key, err)
		}
	}
	n.UpdateChecksum()

	tr := New(p, reader, 0)
	it := tr.Iterator(nil, nil)
	defer it.Close()

	count := 0
	for ; it.Valid(); it.Next() {
		want := fmt.Sprintf("grouped-v%02d", count)
		if got := string(it.ValueCopy(nil)); got != want {
			t.Fatalf("value[%d]=%q want %q", count, got, want)
		}
		count++
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if count != 8 {
		t.Fatalf("iterated %d values want 8", count)
	}
	if reader.batchCalls != 1 {
		t.Fatalf("batchCalls=%d want 1 for one operation-local grouped-record prefetch", reader.batchCalls)
	}
	if len(reader.batchSizes) != 1 || reader.batchSizes[0] != 8 {
		t.Fatalf("batchSizes=%v want [8]", reader.batchSizes)
	}
	if reader.singleCalls != 0 {
		t.Fatalf("singleCalls=%d want 0", reader.singleCalls)
	}
}

func TestIterator_GroupedRecordPrefetchStopsAtIteratorEndBound(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1)
	data, _ := p.Get(0)
	n := node.NewNode(data)
	n.SetPageID(0)
	n.SetType(page.PageTypeLeaf)

	reader := newCountingBatchValueReader()
	const groupedRecordLen = 4096
	inRangePtr := page.ValuePtr{
		FileID: page.ValueLogFileID(1),
		Offset: 2048,
		Length: page.ValuePtrMarkGrouped(groupedRecordLen, 0),
	}
	outOfRangeMissingPtr := page.ValuePtr{
		FileID: page.ValueLogFileID(2),
		Offset: 4096,
		Length: page.ValuePtrMarkGrouped(groupedRecordLen, 0),
	}
	reader.addPtr(inRangePtr, "in-range")
	if err := n.AddLeafEntry([]byte("k00"), nil, node.FlagPointer, inRangePtr); err != nil {
		t.Fatalf("AddLeafEntry(k00): %v", err)
	}
	if err := n.AddLeafEntry([]byte("k01"), nil, node.FlagPointer, outOfRangeMissingPtr); err != nil {
		t.Fatalf("AddLeafEntry(k01): %v", err)
	}
	n.UpdateChecksum()

	tr := New(p, reader, 0)
	it := tr.Iterator(nil, []byte("k01"))
	defer it.Close()
	if !it.Valid() {
		t.Fatalf("iterator invalid before value read: %v", it.Error())
	}
	if got := string(it.ValueCopy(nil)); got != "in-range" {
		t.Fatalf("value=%q want in-range", got)
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error after bounded value read: %v", err)
	}
	it.Next()
	if it.Valid() {
		t.Fatalf("iterator should stop before end-exclusive k01")
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error after end bound: %v", err)
	}
	if reader.batchCalls != 0 {
		t.Fatalf("batchCalls=%d want 0; out-of-range missing pointer must not be prefetched", reader.batchCalls)
	}
	if reader.singleCalls != 1 {
		t.Fatalf("singleCalls=%d want 1", reader.singleCalls)
	}
}

func TestIterator_KeysOnlyDoesNotReadPointerValues(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1)
	data, _ := p.Get(0)
	n := node.NewNode(data)
	n.SetPageID(0)
	n.SetType(page.PageTypeLeaf)

	reader := newCountingBatchValueReader()
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("k%02d", i)
		ptr := reader.add(page.ValueLogFileID(1), uint64(100+i*8), fmt.Sprintf("v%02d", i))
		if err := n.AddLeafEntry([]byte(key), nil, node.FlagPointer, ptr); err != nil {
			t.Fatalf("AddLeafEntry(%s): %v", key, err)
		}
	}
	n.UpdateChecksum()

	tr := New(p, reader, 0)
	it := tr.IteratorWithOptions(nil, nil, IteratorOptions{Mode: IteratorModeKeysOnly})
	defer it.Close()

	var keys []string
	for ; it.Valid(); it.Next() {
		keys = append(keys, string(it.KeyCopy(nil)))
		if val := it.Value(); val != nil {
			t.Fatalf("keys-only Value()=%q want nil", val)
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if got, want := strings.Join(keys, ","), "k00,k01,k02,k03"; got != want {
		t.Fatalf("keys=%q want %q", got, want)
	}
	if reader.singleCalls != 0 || reader.batchCalls != 0 {
		t.Fatalf("keys-only iteration read pointer values: single=%d batch=%d", reader.singleCalls, reader.batchCalls)
	}
}

func TestIterator_GroupedPointerBatching_MixedInlineAndPtr(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1)
	data, _ := p.Get(0)
	n := node.NewNode(data)
	n.SetPageID(0)
	n.SetType(page.PageTypeLeaf)

	reader := newCountingBatchValueReader()
	ptr := func(off uint64, val string) page.ValuePtr {
		return reader.add(page.ValueLogFileID(1), off, val)
	}

	type kv struct {
		key   string
		flags byte
		val   string
		ptr   page.ValuePtr
	}
	entries := []kv{
		{key: "k00", flags: node.FlagPointer, val: "pv00", ptr: ptr(10, "pv00")},
		{key: "k01", flags: node.FlagPointer, val: "pv01", ptr: ptr(18, "pv01")},
		{key: "k02", flags: node.FlagInline, val: "iv02"},
		{key: "k03", flags: node.FlagPointer, val: "pv03", ptr: ptr(26, "pv03")},
		{key: "k04", flags: node.FlagInline, val: "iv04"},
		{key: "k05", flags: node.FlagPointer, val: "pv05", ptr: ptr(34, "pv05")},
		{key: "k06", flags: node.FlagPointer, val: "pv06", ptr: ptr(42, "pv06")},
	}
	for _, e := range entries {
		var value []byte
		if e.flags&node.FlagPointer == 0 {
			value = []byte(e.val)
		}
		if err := n.AddLeafEntry([]byte(e.key), value, e.flags, e.ptr); err != nil {
			t.Fatalf("AddLeafEntry(%s): %v", e.key, err)
		}
	}
	n.UpdateChecksum()

	tr := New(p, reader, 0)
	it := tr.Iterator(nil, nil)
	defer it.Close()

	var got []string
	for ; it.Valid(); it.Next() {
		got = append(got, fmt.Sprintf("%s=%s", it.Key(), it.ValueCopy(nil)))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}

	want := []string{
		"k00=pv00",
		"k01=pv01",
		"k02=iv02",
		"k03=pv03",
		"k04=iv04",
		"k05=pv05",
		"k06=pv06",
	}
	if len(got) != len(want) {
		t.Fatalf("result length mismatch: got=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("result mismatch at %d: got=%q want=%q", i, got[i], want[i])
		}
	}
	if reader.batchCalls == 0 {
		t.Fatalf("expected at least one batched pointer read")
	}
	if reader.singleCalls == 0 {
		t.Fatalf("expected isolated pointer fallback to single read in mixed stream")
	}
}

type keyAwareBatchValueReader struct {
	values      map[page.ValuePtr]map[string][]byte
	singleCalls int
	batchCalls  int
}

func newKeyAwareBatchValueReader() *keyAwareBatchValueReader {
	return &keyAwareBatchValueReader{
		values: make(map[page.ValuePtr]map[string][]byte),
	}
}

func (r *keyAwareBatchValueReader) add(fileID uint32, offset uint64, key, value string) page.ValuePtr {
	ptr := page.ValuePtr{
		FileID: fileID,
		Offset: offset,
		Length: uint32(len(value)),
	}
	m := r.values[ptr]
	if m == nil {
		m = make(map[string][]byte)
		r.values[ptr] = m
	}
	m[key] = []byte(value)
	return ptr
}

func (r *keyAwareBatchValueReader) lookup(ptr page.ValuePtr, key []byte) ([]byte, error) {
	m, ok := r.values[ptr]
	if !ok {
		return nil, fmt.Errorf("value pointer not found: %+v", ptr)
	}
	v, ok := m[string(key)]
	if !ok {
		return nil, fmt.Errorf("key lookup miss for ptr=%+v key=%q", ptr, key)
	}
	return v, nil
}

func (r *keyAwareBatchValueReader) Read(ptr page.ValuePtr) ([]byte, error) {
	return nil, fmt.Errorf("unexpected keyless read for ptr=%+v", ptr)
}

func (r *keyAwareBatchValueReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	return nil, fmt.Errorf("unexpected keyless read for ptr=%+v", ptr)
}

func (r *keyAwareBatchValueReader) ReadUnsafeForKey(ptr page.ValuePtr, key []byte) ([]byte, error) {
	r.singleCalls++
	return r.lookup(ptr, key)
}

func (r *keyAwareBatchValueReader) ReadUnsafeAppendForKey(ptr page.ValuePtr, key []byte, dst []byte) ([]byte, error) {
	r.singleCalls++
	v, err := r.lookup(ptr, key)
	if err != nil {
		return nil, err
	}
	return append(dst[:0], v...), nil
}

func (r *keyAwareBatchValueReader) ReadUnsafeAppendBatchForKeys(ptrs []page.ValuePtr, keys [][]byte, dst [][]byte) ([][]byte, error) {
	r.batchCalls++
	if len(ptrs) != len(keys) {
		return nil, fmt.Errorf("ptr/key mismatch %d/%d", len(ptrs), len(keys))
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	for i := range ptrs {
		v, err := r.lookup(ptrs[i], keys[i])
		if err != nil {
			return nil, err
		}
		dst[i] = append(dst[i][:0], v...)
	}
	return dst, nil
}

func TestIterator_GroupedPointerBatching_KeyAwareCombinedColumnarPrefixV2(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	p.Alloc(1)
	data, _ := p.Get(0)
	b := node.NewBuilderWithOptions(data, page.PageTypeLeaf, node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		PackedValuePtr:        true,
	})
	b.SetPageID(0)

	reader := newKeyAwareBatchValueReader()
	want := make([]string, 0, 8)
	for i := 0; i < 8; i++ {
		key := fmt.Sprintf("aa%04d", i)
		val := fmt.Sprintf("pv%04d", i)
		ptr := reader.add(page.ValueLogFileID(1), uint64(64+i*32), key, val)
		if err := b.AddLeafEntry([]byte(key), nil, node.FlagPointer, ptr); err != nil {
			t.Fatalf("AddLeafEntry(%s): %v", key, err)
		}
		want = append(want, fmt.Sprintf("%s=%s", key, val))
	}
	n := b.Finish()
	if !n.VerifyChecksum() {
		t.Fatalf("checksum mismatch")
	}

	tr := New(p, reader, 0)
	it := tr.Iterator(nil, nil)
	defer it.Close()

	var got []string
	for ; it.Valid(); it.Next() {
		got = append(got, fmt.Sprintf("%s=%s", it.Key(), it.ValueCopy(nil)))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("result length mismatch: got=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("result mismatch at %d: got=%q want=%q", i, got[i], want[i])
		}
	}
	if reader.batchCalls == 0 {
		t.Fatalf("expected key-aware batched pointer reads")
	}
	if reader.singleCalls != 0 {
		t.Fatalf("expected no single key-aware pointer reads, got %d", reader.singleCalls)
	}
}

func TestSearchInternalRouteIndexParity(t *testing.T) {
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
			name: "empty_and_nil_and_short",
			seps: [][]byte{
				{},
				[]byte("a"),
				[]byte("ab"),
				[]byte("abc"),
				[]byte("b"),
				[]byte("zzzzzzzzzz"),
			},
			probes: [][]byte{
				nil,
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
			name: "varlen_wide_shared_prefix",
			seps: func() [][]byte {
				pfx := "org/alpha/ns/records/2026/"
				return [][]byte{
					[]byte(pfx + "a"),
					[]byte(pfx + "aa"),
					[]byte(pfx + "ab/" + string(bytes.Repeat([]byte("k"), 48))),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("m"), 120))),
					[]byte(pfx + "c/" + string(bytes.Repeat([]byte("z"), 180))),
				}
			}(),
			probes: func() [][]byte {
				pfx := "org/alpha/ns/records/2026/"
				return [][]byte{
					nil,
					{},
					[]byte("a"),
					[]byte("org"),
					[]byte("org/alpha/ns/records/2025/z"),
					[]byte("org/alpha/ns/records/2026"),
					[]byte("org/alpha/ns/records/2027/a"),
					[]byte("zzz"),
					[]byte(pfx),
					[]byte(pfx + "0"),
					[]byte(pfx + "a"),
					[]byte(pfx + "a0"),
					[]byte(pfx + "aa"),
					[]byte(pfx + "aa0"),
					[]byte(pfx + "ab/" + string(bytes.Repeat([]byte("k"), 47))),
					[]byte(pfx + "ab/" + string(bytes.Repeat([]byte("k"), 48))),
					[]byte(pfx + "ab/" + string(bytes.Repeat([]byte("k"), 49))),
					[]byte(pfx + "b/" + string(bytes.Repeat([]byte("m"), 120))),
					[]byte(pfx + "c/" + string(bytes.Repeat([]byte("z"), 180))),
					[]byte(pfx + "c/" + string(bytes.Repeat([]byte("z"), 181))),
					[]byte(pfx + "d"),
				}
			}(),
		},
		{
			name: "single_child_page",
			seps: [][]byte{[]byte("only-key-with-prefix")},
			probes: [][]byte{
				nil,
				{},
				[]byte("a"),
				[]byte("only"),
				[]byte("only-key-with-prefix"),
				[]byte("only-key-with-prefix-more"),
				[]byte("zzz"),
			},
		},
	}

	for _, enc := range encodings {
		for _, ks := range keySets {
			t.Run(enc.name+"/"+ks.name, func(t *testing.T) {
				children := make([]uint64, len(ks.seps))
				for i := range children {
					children[i] = uint64(200 + i)
				}
				n := buildTestInternalNode(t, 9, enc.opts, ks.seps, children, nil, nil, false)
				entry := buildInternalRouteEntry(9, n)
				if entry == nil {
					t.Fatalf("buildInternalRouteEntry returned nil")
				}
				for _, probe := range ks.probes {
					wantIdx, _ := n.SearchInternal(probe)
					gotIdx := searchInternalRouteIndex(entry, probe)
					if gotIdx != int(wantIdx) {
						t.Fatalf("probe=%q: searchInternalRouteIndex=%d, want %d", probe, gotIdx, wantIdx)
					}
				}
			})
		}
	}
}

func TestIteratorRouteCacheForwardAndReverseParity(t *testing.T) {
	configs := []struct {
		name  string
		opts  node.BuilderOptions
		fence bool
	}{
		{name: "base_delta_fenced", opts: node.BuilderOptions{InternalBaseDelta: true}, fence: true},
		{name: "base_delta_unfenced", opts: node.BuilderOptions{InternalBaseDelta: true}, fence: false},
		{name: "prefix_compressed_fenced", opts: node.BuilderOptions{InternalPrefixCompression: true, InternalCompactChildRefs: true}, fence: true},
	}

	collectForward := func(tr *Tree, start, end []byte) ([]string, bool) {
		it := tr.Iterator(start, end)
		defer it.Close()
		var out []string
		sawRoute := false
		if raw, ok := it.(*Iterator); ok {
			for i := 0; i < len(raw.stack)-1; i++ {
				if raw.stack[i].Route != nil {
					sawRoute = true
				}
			}
		}
		for ; it.Valid(); it.Next() {
			out = append(out, string(it.KeyCopy(nil))+"="+string(it.ValueCopy(nil)))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("forward iterator err: %v", err)
		}
		return out, sawRoute
	}

	collectReverse := func(tr *Tree, start, end []byte) ([]string, bool) {
		it := tr.ReverseIterator(start, end)
		defer it.Close()
		var out []string
		sawRoute := false
		if raw, ok := it.(*Iterator); ok {
			for i := 0; i < len(raw.stack)-1; i++ {
				if raw.stack[i].Route != nil {
					sawRoute = true
				}
			}
		}
		for ; it.Valid(); it.Next() {
			out = append(out, string(it.KeyCopy(nil))+"="+string(it.ValueCopy(nil)))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("reverse iterator err: %v", err)
		}
		return out, sawRoute
	}

	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			tt := buildTestThreeLevelVarlenTree(t, cfg.opts, cfg.fence)

			// Baseline with VerifyOnRead=true (route cache disabled).
			tt.pager.SetVerifyOnRead(true)
			wantFullFwd, sawVerifyFwd := collectForward(tt.tree, nil, nil)
			if sawVerifyFwd {
				t.Fatalf("expected Route=nil when VerifyOnRead=true")
			}
			wantFullRev, sawVerifyRev := collectReverse(tt.tree, nil, nil)
			if sawVerifyRev {
				t.Fatalf("expected Route=nil when VerifyOnRead=true (reverse)")
			}
			if len(wantFullFwd) != len(tt.keys) || len(wantFullRev) != len(tt.keys) {
				t.Fatalf("unexpected baseline counts fwd=%d rev=%d want=%d", len(wantFullFwd), len(wantFullRev), len(tt.keys))
			}

			// Enable route cache (VerifyOnRead=false). First full scan warms internal routes.
			tt.pager.SetVerifyOnRead(false)
			warmFwd, _ := collectForward(tt.tree, nil, nil)
			if strings.Join(warmFwd, "\n") != strings.Join(wantFullFwd, "\n") {
				t.Fatalf("cold->warm forward scan mismatch")
			}

			// Second full forward & reverse scans must hit Route != nil on internal levels and match baseline.
			gotFwd, sawRouteFwd := collectForward(tt.tree, nil, nil)
			if !sawRouteFwd {
				t.Fatalf("expected warm forward iterator to use Route-backed internal stack items")
			}
			if strings.Join(gotFwd, "\n") != strings.Join(wantFullFwd, "\n") {
				t.Fatalf("warm forward scan mismatch")
			}

			gotRev, sawRouteRev := collectReverse(tt.tree, nil, nil)
			if !sawRouteRev {
				t.Fatalf("expected warm reverse iterator to use Route-backed internal stack items")
			}
			if strings.Join(gotRev, "\n") != strings.Join(wantFullRev, "\n") {
				t.Fatalf("warm reverse scan mismatch")
			}

			// Bounded ranges, out-of-fence ranges, and multi-leaf seeks.
			ranges := [][2][]byte{
				{[]byte("app/v2/records/0000"), []byte("app/v2/records/0005")},
				{[]byte("app/v2/records/0015"), []byte("app/v2/records/0033")},
				{[]byte("app/v2/records/0050"), []byte("app/v2/records/0064")},
				{[]byte("aaa-before-all"), []byte("app/v2/records/0002")},
				{[]byte("app/v2/records/9999"), []byte("zzz-after-all")},
				{tt.keys[len(tt.keys)/2], tt.keys[len(tt.keys)/2+25]},
			}
			for _, r := range ranges {
				tt.pager.SetVerifyOnRead(true)
				wFwd, _ := collectForward(tt.tree, r[0], r[1])
				wRev, _ := collectReverse(tt.tree, r[0], r[1])

				tt.pager.SetVerifyOnRead(false)
				gFwd, _ := collectForward(tt.tree, r[0], r[1])
				gRev, _ := collectReverse(tt.tree, r[0], r[1])

				if strings.Join(gFwd, "\n") != strings.Join(wFwd, "\n") {
					t.Fatalf("forward range [%q, %q) mismatch: got %d want %d", r[0], r[1], len(gFwd), len(wFwd))
				}
				if strings.Join(gRev, "\n") != strings.Join(wRev, "\n") {
					t.Fatalf("reverse range [%q, %q) mismatch: got %d want %d", r[0], r[1], len(gRev), len(wRev))
				}
			}

			// Verify 0 allocs/op for warm Iterator.Seek + short scan.
			tt.pager.SetVerifyOnRead(false)
			it := tt.tree.Iterator(nil, nil)
			defer it.Close()
			seekKey := tt.keys[len(tt.keys)/2]
			var sink int
			allocs := testing.AllocsPerRun(200, func() {
				it.Seek(seekKey)
				for steps := 0; steps < 8 && it.Valid(); steps++ {
					sink += len(it.UnsafeKey()) + len(it.UnsafeValue())
					it.Next()
				}
			})
			if allocs != 0 {
				t.Fatalf("warm Iterator.Seek+8xNext allocs/op = %v, want 0 (sink=%d)", allocs, sink)
			}
		})
	}
}

func BenchmarkTreeIteratorPrefixSeek_RouteCache(b *testing.B) {
	tt := buildTestThreeLevelVarlenTree(b, node.BuilderOptions{InternalBaseDelta: true}, true)
	seekKeys := make([][]byte, 64)
	for i := range seekKeys {
		seekKeys[i] = tt.keys[(i*17)%len(tt.keys)]
	}

	// Warm internal route cache.
	tt.pager.SetVerifyOnRead(false)
	warmIt := tt.tree.Iterator(nil, nil)
	for ; warmIt.Valid(); warmIt.Next() {
	}
	_ = warmIt.Close()

	for _, verify := range []bool{false, true} {
		name := "route_cache_on"
		if verify {
			name = "verify_on_read_off"
		}
		b.Run(name, func(b *testing.B) {
			tt.pager.SetVerifyOnRead(verify)
			it := tt.tree.Iterator(nil, nil)
			defer it.Close()
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				it.Seek(seekKeys[i&(len(seekKeys)-1)])
				for steps := 0; steps < 8 && it.Valid(); steps++ {
					sink += len(it.UnsafeKey()) + len(it.UnsafeValue())
					it.Next()
				}
			}
			_ = sink
		})
	}
}

func TestIteratorFullScanNoRouteCacheChurnAndZeroAllocs(t *testing.T) {
	t.Run("ForwardNoRouteCachePopulation", func(t *testing.T) {
		tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, true)
		tt.pager.SetVerifyOnRead(false)

		it := tt.tree.Iterator(nil, nil)
		count := 0
		for ; it.Valid(); it.Next() {
			if !bytes.Equal(it.UnsafeKey(), tt.keys[count]) {
				t.Fatalf("forward key[%d] = %q, want %q", count, it.UnsafeKey(), tt.keys[count])
			}
			if !bytes.Equal(it.UnsafeValue(), tt.vals[count]) {
				t.Fatalf("forward val[%d] = %q, want %q", count, it.UnsafeValue(), tt.vals[count])
			}
			count++
		}
		if err := it.Error(); err != nil {
			t.Fatalf("forward iterator error: %v", err)
		}
		_ = it.Close()
		if count != len(tt.keys) {
			t.Fatalf("forward scan count = %d, want %d", count, len(tt.keys))
		}

		// midIDs[0] was visited during seek(nil), whereas midIDs[1:] were visited
		// only during sequential stepForward transitions and must not be cached.
		for i := 1; i < len(tt.midIDs); i++ {
			if got := tt.pager.GetInternalRoute(tt.midIDs[i]); got != nil {
				t.Fatalf("stepForward polluted route cache for internal page midIDs[%d]=%d", i, tt.midIDs[i])
			}
		}

		// Warm pooled iterator and verify 0 allocs/op on full forward scan.
		var sink int
		allocs := testing.AllocsPerRun(50, func() {
			scanIt := tt.tree.Iterator(nil, nil)
			for ; scanIt.Valid(); scanIt.Next() {
				sink += len(scanIt.UnsafeKey()) + len(scanIt.UnsafeValue())
			}
			if err := scanIt.Error(); err != nil {
				t.Fatalf("forward scan error: %v", err)
			}
			_ = scanIt.Close()
		})
		if allocs != 0 {
			t.Fatalf("pooled full forward scan allocs/op = %v, want 0 (sink=%d)", allocs, sink)
		}
	})

	t.Run("ReverseNoRouteCachePopulation", func(t *testing.T) {
		tt := buildTestThreeLevelVarlenTree(t, node.BuilderOptions{InternalBaseDelta: true}, true)
		tt.pager.SetVerifyOnRead(false)

		it := tt.tree.ReverseIterator(nil, nil)
		count := 0
		for ; it.Valid(); it.Next() {
			wantIdx := len(tt.keys) - 1 - count
			if !bytes.Equal(it.UnsafeKey(), tt.keys[wantIdx]) {
				t.Fatalf("reverse key[%d] = %q, want %q", count, it.UnsafeKey(), tt.keys[wantIdx])
			}
			if !bytes.Equal(it.UnsafeValue(), tt.vals[wantIdx]) {
				t.Fatalf("reverse val[%d] = %q, want %q", count, it.UnsafeValue(), tt.vals[wantIdx])
			}
			count++
		}
		if err := it.Error(); err != nil {
			t.Fatalf("reverse iterator error: %v", err)
		}
		_ = it.Close()
		if count != len(tt.keys) {
			t.Fatalf("reverse scan count = %d, want %d", count, len(tt.keys))
		}

		// midIDs[last] was visited during seekRightMost(), whereas midIDs[:last]
		// were visited only during sequential stepBackward transitions and must not be cached.
		for i := 0; i < len(tt.midIDs)-1; i++ {
			if got := tt.pager.GetInternalRoute(tt.midIDs[i]); got != nil {
				t.Fatalf("stepBackward polluted route cache for internal page midIDs[%d]=%d", i, tt.midIDs[i])
			}
		}

		// Warm pooled iterator and verify 0 allocs/op on full reverse scan.
		var sink int
		allocs := testing.AllocsPerRun(50, func() {
			scanIt := tt.tree.ReverseIterator(nil, nil)
			for ; scanIt.Valid(); scanIt.Next() {
				sink += len(scanIt.UnsafeKey()) + len(scanIt.UnsafeValue())
			}
			if err := scanIt.Error(); err != nil {
				t.Fatalf("reverse scan error: %v", err)
			}
			_ = scanIt.Close()
		})
		if allocs != 0 {
			t.Fatalf("pooled full reverse scan allocs/op = %v, want 0 (sink=%d)", allocs, sink)
		}
	})

	t.Run("CacheInternalRouteHonorsAdmissionGate", func(t *testing.T) {
		dir := t.TempDir()
		p, err := pager.Open(filepath.Join(dir, "iter_admit.db"), 64*1024)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer p.Close()

		seps := [][]byte{[]byte("k/001"), []byte("k/002"), []byte("k/003"), []byte("k/004")}
		children := []uint64{10, 20, 30, 40}
		n := buildTestInternalNode(t, 60000, node.BuilderOptions{InternalBaseDelta: true}, seps, children, nil, nil, false)

		// Fill all 8192 x 2 ways in the pager route cache so every set is full.
		for id := uint64(2); id < 2+32768; id++ {
			if p.ShouldCacheInternalRoute(id) {
				p.PutInternalRoute(id, &pager.InternalRouteEntry{PageID: id, Children: []uint64{1}})
			}
		}

		tr := New(p, nil, 2)
		it := &Iterator{tree: tr}
		var coldID uint64 = 100000
		allocs := testing.AllocsPerRun(200, func() {
			coldID++
			it.cacheInternalRoute(page.PageChildRef(coldID), n)
			if p.GetInternalRoute(coldID) != nil {
				t.Fatalf("expected cold 1-hit page %d to be rejected by admission gate", coldID)
			}
		})
		if allocs != 0 {
			t.Fatalf("cold 1-hit Iterator.cacheInternalRoute allocs/op = %v, want 0", allocs)
		}
	})
}

func buildTestFullScanVarlenTree(b *testing.B) (*pager.Pager, *Tree, [][]byte, int) {
	b.Helper()
	dir := b.TempDir()
	p, err := pager.Open(filepath.Join(dir, "fullscan_50k.db"), 8*1024*1024)
	if err != nil {
		b.Fatalf("pager.Open: %v", err)
	}
	b.Cleanup(func() { _ = p.Close() })

	// Reserve meta pages 0, 1.
	if _, err := p.Alloc(2); err != nil {
		b.Fatalf("Alloc meta: %v", err)
	}

	const (
		numMids        = 40
		leavesPerMid   = 40
		keysPerLeaf    = 32
		totalLeafPages = numMids * leavesPerMid // 1600 leaves -> 51,200 keys
	)

	leafOpts := node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		PackedValuePtr:        true,
	}
	internalOpts := node.BuilderOptions{
		InternalBaseDelta: true,
	}

	leafIDs := make([]uint64, totalLeafPages)
	leafMin := make([][]byte, totalLeafPages)
	totalKeys := 0

	for l := 0; l < totalLeafPages; l++ {
		pid, err := p.Alloc(1)
		if err != nil {
			b.Fatalf("Alloc leaf %d: %v", l, err)
		}
		buf, err := p.Get(pid)
		if err != nil {
			b.Fatalf("Get leaf %d: %v", pid, err)
		}
		lb := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, leafOpts)
		lb.SetPageID(pid)
		for k := 0; k < keysPerLeaf; k++ {
			key := []byte(fmt.Sprintf("app/v2/records/%04d/item-%02d", l, k))
			val := []byte(fmt.Sprintf("val-%04d-%02d", l, k))
			if k == 0 {
				leafMin[l] = key
			}
			if err := lb.AddLeafEntry(key, val, node.FlagInline, page.ValuePtr{}); err != nil {
				b.Fatalf("AddLeafEntry(%d,%d): %v", l, k, err)
			}
			totalKeys++
		}
		lb.Finish()
		leafIDs[l] = pid
	}

	midIDs := make([]uint64, numMids)
	midMin := make([][]byte, numMids)
	for m := 0; m < numMids; m++ {
		pid, err := p.Alloc(1)
		if err != nil {
			b.Fatalf("Alloc mid %d: %v", m, err)
		}
		buf, err := p.Get(pid)
		if err != nil {
			b.Fatalf("Get mid %d: %v", pid, err)
		}
		ib := node.NewBuilderWithOptions(buf, page.PageTypeInternal, internalOpts)
		ib.SetPageID(pid)
		base := m * leavesPerMid
		for j := 0; j < leavesPerMid; j++ {
			sep := leafMin[base+j]
			if j == 0 {
				midMin[m] = sep
			}
			if err := ib.AddInternalChildRef(sep, page.PageChildRef(leafIDs[base+j])); err != nil {
				b.Fatalf("AddInternalChildRef mid %d[%d]: %v", m, j, err)
			}
		}
		ib.Finish()
		midIDs[m] = pid
	}

	rootID, err := p.Alloc(1)
	if err != nil {
		b.Fatalf("Alloc root: %v", err)
	}
	rootBuf, err := p.Get(rootID)
	if err != nil {
		b.Fatalf("Get root: %v", err)
	}
	rb := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, internalOpts)
	rb.SetPageID(rootID)
	for m := 0; m < numMids; m++ {
		if err := rb.AddInternalChildRef(midMin[m], page.PageChildRef(midIDs[m])); err != nil {
			b.Fatalf("AddInternalChildRef root[%d]: %v", m, err)
		}
	}
	rb.Finish()

	return p, New(p, panicValueReader{}, rootID), midMin, totalKeys
}

func BenchmarkTreeFullScan(b *testing.B) {
	p, tr, midMin, totalKeys := buildTestFullScanVarlenTree(b)
	p.SetVerifyOnRead(false)

	// Warm internal route cache via point seeks (simulating prior reads before
	// a full scan) so both warm-route and leaf-transition paths are exercised
	// identically.
	warmSeekIt := tr.Iterator(nil, nil)
	for _, k := range midMin {
		warmSeekIt.Seek(k)
	}
	_ = warmSeekIt.Close()

	b.Run("Forward", func(b *testing.B) {
		// Warm pooled iterator.
		warm := tr.Iterator(nil, nil)
		for ; warm.Valid(); warm.Next() {
		}
		_ = warm.Close()

		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			it := tr.Iterator(nil, nil)
			count := 0
			for ; it.Valid(); it.Next() {
				sink += len(it.UnsafeKey()) + len(it.UnsafeValue())
				count++
			}
			if err := it.Error(); err != nil {
				b.Fatalf("forward scan error: %v", err)
			}
			_ = it.Close()
			if count != totalKeys {
				b.Fatalf("forward scan count=%d want=%d", count, totalKeys)
			}
		}
		_ = sink
	})

	b.Run("Reverse", func(b *testing.B) {
		// Warm pooled iterator.
		warm := tr.ReverseIterator(nil, nil)
		for ; warm.Valid(); warm.Next() {
		}
		_ = warm.Close()

		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			it := tr.ReverseIterator(nil, nil)
			count := 0
			for ; it.Valid(); it.Next() {
				sink += len(it.UnsafeKey()) + len(it.UnsafeValue())
				count++
			}
			if err := it.Error(); err != nil {
				b.Fatalf("reverse scan error: %v", err)
			}
			_ = it.Close()
			if count != totalKeys {
				b.Fatalf("reverse scan count=%d want=%d", count, totalKeys)
			}
		}
		_ = sink
	})
}
