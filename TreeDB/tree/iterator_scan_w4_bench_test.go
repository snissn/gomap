package tree_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

type w4ScanEntry struct {
	key       []byte
	val       []byte
	ptr       page.ValuePtr
	flags     byte
	tombstone bool
}

func buildW4TestTree(tb testing.TB, entries []w4ScanEntry, opts node.BuilderOptions, vlog *valuelog.Manager) (*tree.Tree, func()) {
	tb.Helper()
	p, err := pager.Open(filepath.Join(tb.TempDir(), "index.db"), 64*1024)
	if err != nil {
		tb.Fatalf("pager.Open: %v", err)
	}
	cleanup := func() { _ = p.Close() }

	type childRef struct {
		firstKey []byte
		pageID   uint64
	}

	var leaves []childRef
	if len(entries) == 0 {
		pid, err := p.Alloc(1)
		if err != nil {
			cleanup()
			tb.Fatalf("Alloc empty root: %v", err)
		}
		buf, err := p.GetForWrite(pid)
		if err != nil {
			cleanup()
			tb.Fatalf("GetForWrite empty root: %v", err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
		b.SetPageID(pid)
		b.FinishNoNode()
		return tree.New(p, vlog, pid), cleanup
	}

	idx := 0
	for idx < len(entries) {
		pid, err := p.Alloc(1)
		if err != nil {
			cleanup()
			tb.Fatalf("Alloc leaf: %v", err)
		}
		buf, err := p.GetForWrite(pid)
		if err != nil {
			cleanup()
			tb.Fatalf("GetForWrite leaf: %v", err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
		b.SetPageID(pid)
		firstKey := entries[idx].key
		added := 0
		for idx < len(entries) {
			e := entries[idx]
			err := b.AddLeafEntry(e.key, e.val, e.flags, e.ptr)
			if err != nil {
				if added == 0 {
					cleanup()
					tb.Fatalf("AddLeafEntry(%q) failed on empty leaf: %v", e.key, err)
				}
				break
			}
			added++
			idx++
		}
		b.FinishNoNode()
		leaves = append(leaves, childRef{firstKey: firstKey, pageID: pid})
	}

	level := leaves
	for len(level) > 1 {
		var parents []childRef
		pos := 0
		for pos < len(level) {
			pid, err := p.Alloc(1)
			if err != nil {
				cleanup()
				tb.Fatalf("Alloc internal: %v", err)
			}
			buf, err := p.GetForWrite(pid)
			if err != nil {
				cleanup()
				tb.Fatalf("GetForWrite internal: %v", err)
			}
			b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, node.BuilderOptions{
				InternalBaseDelta: opts.InternalBaseDelta,
			})
			b.SetPageID(pid)
			firstKey := level[pos].firstKey
			added := 0
			for pos < len(level) {
				if err := b.AddInternalChild(level[pos].firstKey, level[pos].pageID); err != nil {
					if added == 0 {
						cleanup()
						tb.Fatalf("AddInternalChild failed on empty node: %v", err)
					}
					break
				}
				added++
				pos++
			}
			b.FinishNoNode()
			parents = append(parents, childRef{firstKey: firstKey, pageID: pid})
		}
		level = parents
	}

	return tree.New(p, vlog, level[0].pageID), cleanup
}

func makeW4Key(i int) []byte {
	var buf [16]byte
	copy(buf[:8], "w4scan//")
	binary.BigEndian.PutUint64(buf[8:], uint64(i))
	return buf[:]
}

func makeW4InlineValue(i int, valSize int) []byte {
	v := make([]byte, valSize)
	for j := range v {
		v[j] = byte((i + j*31) & 0xff)
	}
	return v
}

func buildW4VLogManager(tb testing.TB, count int, valSize int) (*valuelog.Manager, []page.ValuePtr, [][]byte, func()) {
	tb.Helper()
	dir := tb.TempDir()
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		tb.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		tb.Fatalf("NewWriter: %v", err)
	}

	ptrs := make([]page.ValuePtr, 0, count)
	vals := make([][]byte, 0, count)
	const groupSize = 16
	recs := make([]valuelog.Record, 0, groupSize)
	for i := 0; i < count; i++ {
		val := makeW4InlineValue(i, valSize)
		vals = append(vals, val)
		recs = append(recs, valuelog.Record{RID: uint64(i + 1), Value: val})
		if len(recs) == groupSize || i == count-1 {
			framePtrs, err := w.AppendFrame(0, nil, recs)
			if err != nil {
				_ = w.Close()
				tb.Fatalf("AppendFrame: %v", err)
			}
			ptrs = append(ptrs, framePtrs...)
			recs = recs[:0]
		}
	}
	if err := w.Close(); err != nil {
		tb.Fatalf("Close writer: %v", err)
	}
	mgr, err := valuelog.NewManager(dir)
	if err != nil {
		tb.Fatalf("NewManager: %v", err)
	}
	return mgr, ptrs, vals, func() { _ = mgr.Close() }
}

func TestIteratorScanW4_ParityAcrossLayoutsAndModes(t *testing.T) {
	const totalKeys = 1200
	mgr, vlogPtrs, vlogVals, closeVLog := buildW4VLogManager(t, totalKeys, 96)
	defer closeVLog()

	entries := make([]w4ScanEntry, totalKeys)
	expectedVals := make([][]byte, totalKeys)
	for i := 0; i < totalKeys; i++ {
		k := makeW4Key(i)
		switch {
		case i%17 == 0:
			entries[i] = w4ScanEntry{
				key:       k,
				flags:     node.FlagTombstone,
				tombstone: true,
			}
		case i%3 == 0:
			entries[i] = w4ScanEntry{
				key:   k,
				ptr:   vlogPtrs[i],
				flags: node.FlagPointer,
			}
			expectedVals[i] = vlogVals[i]
		default:
			v := makeW4InlineValue(i, 48+(i%29))
			entries[i] = w4ScanEntry{
				key:   k,
				val:   v,
				flags: node.FlagInline,
			}
			expectedVals[i] = v
		}
	}

	layouts := []struct {
		name string
		opts node.BuilderOptions
	}{
		{
			name: "ColumnarPrefixV2",
			opts: node.BuilderOptions{LeafPrefixCompression: true, LeafColumnar: true, PackedValuePtr: true},
		},
		{
			name: "ColumnarPrefixV2_Revisions",
			opts: node.BuilderOptions{LeafPrefixCompression: true, LeafColumnar: true, PackedValuePtr: true, EntryRevisions: true},
		},
		{
			name: "ColumnarV2",
			opts: node.BuilderOptions{LeafPrefixCompression: false, LeafColumnar: true, PackedValuePtr: true},
		},
		{
			name: "PlainPacked",
			opts: node.BuilderOptions{LeafPrefixCompression: false, LeafColumnar: false, PackedValuePtr: true},
		},
	}

	for _, layout := range layouts {
		t.Run(layout.name, func(t *testing.T) {
			tr, cleanup := buildW4TestTree(t, entries, layout.opts, mgr)
			defer cleanup()

			verifyRange := func(name string, start, end []byte, reverse bool, includeTombstones bool, mode tree.IteratorMode) {
				t.Helper()
				var want []int
				for i := 0; i < totalKeys; i++ {
					if !includeTombstones && entries[i].tombstone {
						continue
					}
					if start != nil && bytes.Compare(entries[i].key, start) < 0 {
						continue
					}
					if end != nil && bytes.Compare(entries[i].key, end) >= 0 {
						continue
					}
					want = append(want, i)
				}
				if reverse {
					for l, r := 0, len(want)-1; l < r; l, r = l+1, r-1 {
						want[l], want[r] = want[r], want[l]
					}
				}

				opts := tree.IteratorOptions{Mode: mode, IncludeTombstones: includeTombstones}
				var it interface {
					Valid() bool
					Next()
					Key() []byte
					Value() []byte
					UnsafeKey() []byte
					UnsafeValue() []byte
					KeyCopy([]byte) []byte
					ValueCopy([]byte) []byte
					IsDeleted() bool
					Error() error
					Close() error
				}
				if reverse {
					it = tr.ReverseIteratorWithOptions(start, end, opts)
				} else {
					it = tr.IteratorWithOptions(start, end, opts)
				}
				defer func() {
					if err := it.Close(); err != nil {
						t.Fatalf("%s: Close: %v", name, err)
					}
				}()

				var kBuf, vBuf []byte
				got := 0
				for it.Valid() {
					if got >= len(want) {
						t.Fatalf("%s: extra entry at pos %d: key=%x", name, got, it.Key())
					}
					wi := want[got]
					if !bytes.Equal(it.UnsafeKey(), entries[wi].key) {
						t.Fatalf("%s[%d]: UnsafeKey=%x want %x", name, got, it.UnsafeKey(), entries[wi].key)
					}
					kBuf = it.KeyCopy(kBuf[:0])
					if !bytes.Equal(kBuf, entries[wi].key) {
						t.Fatalf("%s[%d]: KeyCopy=%x want %x", name, got, kBuf, entries[wi].key)
					}
					if it.IsDeleted() != entries[wi].tombstone {
						t.Fatalf("%s[%d]: IsDeleted=%v want %v", name, got, it.IsDeleted(), entries[wi].tombstone)
					}
					if mode == tree.IteratorModeFull && !entries[wi].tombstone {
						if !bytes.Equal(it.UnsafeValue(), expectedVals[wi]) {
							t.Fatalf("%s[%d]: UnsafeValue mismatch for key %d", name, got, wi)
						}
						vBuf = it.ValueCopy(vBuf[:0])
						if !bytes.Equal(vBuf, expectedVals[wi]) {
							t.Fatalf("%s[%d]: ValueCopy mismatch for key %d", name, got, wi)
						}
					}
					got++
					it.Next()
				}
				if err := it.Error(); err != nil {
					t.Fatalf("%s: Error=%v", name, err)
				}
				if got != len(want) {
					t.Fatalf("%s: got %d entries want %d", name, got, len(want))
				}
			}

			ranges := []struct {
				name  string
				start []byte
				end   []byte
			}{
				{"full", nil, nil},
				{"single_key", makeW4Key(100), makeW4Key(101)},
				{"empty_equal", makeW4Key(100), makeW4Key(100)},
				{"empty_inverted", makeW4Key(200), makeW4Key(100)},
				{"mid_single_leaf", makeW4Key(10), makeW4Key(25)},
				{"cross_multi_leaf", makeW4Key(50), makeW4Key(700)},
				{"open_start", nil, makeW4Key(300)},
				{"open_end", makeW4Key(900), nil},
				{"past_end", makeW4Key(totalKeys + 10), makeW4Key(totalKeys + 50)},
				{"tombstone_only", makeW4Key(17), makeW4Key(18)},
			}

			for _, r := range ranges {
				for _, rev := range []bool{false, true} {
					for _, inclTomb := range []bool{false, true} {
						for _, mode := range []tree.IteratorMode{tree.IteratorModeFull, tree.IteratorModeKeysOnly, tree.IteratorModePointerProjection} {
							label := fmt.Sprintf("%s/rev=%v/tomb=%v/mode=%d", r.name, rev, inclTomb, mode)
							verifyRange(label, r.start, r.end, rev, inclTomb, mode)
						}
					}
				}
			}

			// Verify OwnedPointerProjectionIterator forward & reverse parity.
			for _, rev := range []bool{false, true} {
				var oit interface {
					Valid() bool
					Next()
					UnsafeKey() []byte
					IsDeleted() bool
					Error() error
					Close() error
				}
				if rev {
					oit = tr.OwnedReversePointerProjectionIterator(makeW4Key(50), makeW4Key(500), nil)
				} else {
					oit = tr.OwnedPointerProjectionIterator(makeW4Key(50), makeW4Key(500), nil)
				}
				count := 0
				for oit.Valid() {
					expectedIdx := 50 + count
					if rev {
						expectedIdx = 499 - count
					}
					if !bytes.Equal(oit.UnsafeKey(), entries[expectedIdx].key) {
						t.Fatalf("owned(rev=%v)[%d]: key=%x want %x", rev, count, oit.UnsafeKey(), entries[expectedIdx].key)
					}
					if oit.IsDeleted() != entries[expectedIdx].tombstone {
						t.Fatalf("owned(rev=%v)[%d]: deleted=%v want %v", rev, count, oit.IsDeleted(), entries[expectedIdx].tombstone)
					}
					count++
					oit.Next()
				}
				if err := oit.Error(); err != nil {
					t.Fatalf("owned(rev=%v) Error=%v", rev, err)
				}
				if count != 450 {
					t.Fatalf("owned(rev=%v) count=%d want 450", rev, count)
				}
				if err := oit.Close(); err != nil {
					t.Fatalf("owned(rev=%v) Close=%v", rev, err)
				}
			}

			// Verify empty tree handling.
			emptyTr, closeEmpty := buildW4TestTree(t, nil, layout.opts, nil)
			defer closeEmpty()
			for _, rev := range []bool{false, true} {
				var it interface {
					Valid() bool
					Error() error
					Close() error
				}
				if rev {
					it = emptyTr.ReverseIterator(nil, nil)
				} else {
					it = emptyTr.Iterator(nil, nil)
				}
				if it.Valid() {
					t.Fatalf("empty tree rev=%v should not be valid", rev)
				}
				if err := it.Error(); err != nil {
					t.Fatalf("empty tree rev=%v err=%v", rev, err)
				}
				if err := it.Close(); err != nil {
					t.Fatalf("empty tree rev=%v close=%v", rev, err)
				}
			}
		})
	}
}

func buildW4BenchTreeInline(b *testing.B, count int, valSize int) (*tree.Tree, func()) {
	b.Helper()
	entries := make([]w4ScanEntry, count)
	for i := 0; i < count; i++ {
		entries[i] = w4ScanEntry{
			key:   makeW4Key(i),
			val:   makeW4InlineValue(i, valSize),
			flags: node.FlagInline,
		}
	}
	opts := node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		PackedValuePtr:        true,
	}
	return buildW4TestTree(b, entries, opts, nil)
}

func buildW4BenchTreeVLog(b *testing.B, count int, valSize int) (*tree.Tree, func()) {
	b.Helper()
	mgr, ptrs, _, closeVLog := buildW4VLogManager(b, count, valSize)
	entries := make([]w4ScanEntry, count)
	for i := 0; i < count; i++ {
		entries[i] = w4ScanEntry{
			key:   makeW4Key(i),
			ptr:   ptrs[i],
			flags: node.FlagPointer,
		}
	}
	opts := node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		PackedValuePtr:        true,
	}
	tr, closeTree := buildW4TestTree(b, entries, opts, mgr)
	return tr, func() {
		closeTree()
		closeVLog()
	}
}

func BenchmarkTreeIteratorW4_FullScanInline_100K(b *testing.B) {
	const count = 100000
	tr, cleanup := buildW4BenchTreeInline(b, count, 64)
	defer cleanup()

	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it := tr.Iterator(nil, nil)
		n := 0
		for it.Valid() {
			sink += len(it.Key()) + len(it.Value())
			it.Next()
			n++
		}
		if err := it.Error(); err != nil {
			b.Fatal(err)
		}
		if err := it.Close(); err != nil {
			b.Fatal(err)
		}
		if n != count {
			b.Fatalf("got %d want %d", n, count)
		}
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}

func BenchmarkTreeIteratorW4_FullScanKeysOnly_100K(b *testing.B) {
	const count = 100000
	tr, cleanup := buildW4BenchTreeInline(b, count, 64)
	defer cleanup()

	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it := tr.Iterator(nil, nil)
		n := 0
		for it.Valid() {
			sink += len(it.Key())
			it.Next()
			n++
		}
		if err := it.Error(); err != nil {
			b.Fatal(err)
		}
		if err := it.Close(); err != nil {
			b.Fatal(err)
		}
		if n != count {
			b.Fatalf("got %d want %d", n, count)
		}
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}

func BenchmarkTreeIteratorW4_RangeScan_100K(b *testing.B) {
	const count = 100000
	const span = 64
	const queriesPerOp = 100
	tr, cleanup := buildW4BenchTreeInline(b, count, 64)
	defer cleanup()

	starts := make([][]byte, queriesPerOp)
	ends := make([][]byte, queriesPerOp)
	for q := 0; q < queriesPerOp; q++ {
		s := (q * 997) % (count - span)
		starts[q] = makeW4Key(s)
		ends[q] = makeW4Key(s + span)
	}

	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for q := 0; q < queriesPerOp; q++ {
			it := tr.Iterator(starts[q], ends[q])
			n := 0
			for it.Valid() {
				sink += len(it.Key()) + len(it.Value())
				it.Next()
				n++
			}
			if err := it.Error(); err != nil {
				b.Fatal(err)
			}
			if err := it.Close(); err != nil {
				b.Fatal(err)
			}
			if n != span {
				b.Fatalf("got %d want %d", n, span)
			}
		}
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}

func BenchmarkTreeIteratorW4_RangeScanKeysOnly_100K(b *testing.B) {
	const count = 100000
	const span = 64
	const queriesPerOp = 100
	tr, cleanup := buildW4BenchTreeInline(b, count, 64)
	defer cleanup()

	starts := make([][]byte, queriesPerOp)
	ends := make([][]byte, queriesPerOp)
	for q := 0; q < queriesPerOp; q++ {
		s := (q * 997) % (count - span)
		starts[q] = makeW4Key(s)
		ends[q] = makeW4Key(s + span)
	}

	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for q := 0; q < queriesPerOp; q++ {
			it := tr.Iterator(starts[q], ends[q])
			n := 0
			for it.Valid() {
				sink += len(it.Key())
				it.Next()
				n++
			}
			if err := it.Error(); err != nil {
				b.Fatal(err)
			}
			if err := it.Close(); err != nil {
				b.Fatal(err)
			}
			if n != span {
				b.Fatalf("got %d want %d", n, span)
			}
		}
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}

func BenchmarkTreeIteratorW4_FullScanVLogPtr_100K(b *testing.B) {
	const count = 100000
	tr, cleanup := buildW4BenchTreeVLog(b, count, 128)
	defer cleanup()

	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it := tr.Iterator(nil, nil)
		n := 0
		for it.Valid() {
			sink += len(it.Key()) + len(it.Value())
			it.Next()
			n++
		}
		if err := it.Error(); err != nil {
			b.Fatal(err)
		}
		if err := it.Close(); err != nil {
			b.Fatal(err)
		}
		if n != count {
			b.Fatalf("got %d want %d", n, count)
		}
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}

func BenchmarkTreeIteratorW4_ReverseFullScanInline_100K(b *testing.B) {
	const count = 100000
	tr, cleanup := buildW4BenchTreeInline(b, count, 64)
	defer cleanup()

	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it := tr.ReverseIterator(nil, nil)
		n := 0
		for it.Valid() {
			sink += len(it.Key()) + len(it.Value())
			it.Next()
			n++
		}
		if err := it.Error(); err != nil {
			b.Fatal(err)
		}
		if err := it.Close(); err != nil {
			b.Fatal(err)
		}
		if n != count {
			b.Fatalf("got %d want %d", n, count)
		}
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}
