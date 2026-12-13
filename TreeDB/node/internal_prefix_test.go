package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestShortestSeparator(t *testing.T) {
	cases := []struct {
		left, right string
		want        string
	}{
		{"compiler/pkg/File.ts::sym_001\x00tailA", "compiler/pkg/File.ts::sym_002\x00tailB", "compiler/pkg/File.ts::sym_002"},
		{"compiler/pkg/File.ts::sym_001\x00tailA", "compiler/pkg/File.ts::sym_009\x00tailB", "compiler/pkg/File.ts::sym_009"},
		{"abc", "abcdef", "abcd"},
		{"", "xyz", "xyz"},
		{"same", "same", "same"},
		{"zzz", "aaa", "aaa"},
	}
	for _, tc := range cases {
		got := ShortestSeparator([]byte(tc.left), []byte(tc.right))
		if string(got) != tc.want {
			t.Fatalf("ShortestSeparator(%q, %q) = %q, want %q", tc.left, tc.right, got, tc.want)
		}
		if tc.left != "" && bytes.Compare([]byte(tc.left), []byte(tc.right)) < 0 {
			if bytes.Compare([]byte(tc.left), got) >= 0 || bytes.Compare(got, []byte(tc.right)) > 0 {
				t.Fatalf("invalid separator %q not in (%q, %q]", got, tc.left, tc.right)
			}
		}
		var arena []byte
		gotArena := ShortestSeparatorInto([]byte(tc.left), []byte(tc.right), &arena)
		if !bytes.Equal(got, gotArena) {
			t.Fatalf("ShortestSeparatorInto mismatch: %q vs %q", gotArena, got)
		}
	}
}

func TestInternalPrefixRoundTripAndSearch(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		for _, compact := range []bool{false, true} {
			name := fmt.Sprintf("leafLog=%v/compact=%v", leafLog, compact)
			t.Run(name, func(t *testing.T) {
				buf := make([]byte, page.PageSize)
				b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
					InternalPrefixCompression: true,
					InternalCompactChildRefs:  compact,
				})
				b.SetPageID(42)

				type item struct {
					key []byte
					ref page.ChildRef
				}
				var items []item

				// Start with empty key (leftmost branch invariant)
				for i := 0; i < 200; i++ {
					var k []byte
					if i == 0 {
						k = []byte{}
					} else {
						k = []byte(fmt.Sprintf("e\x00compiler/packages/babel-plugin-react-compiler/src/Validation/ValidateNoDerivedComputationsInEffects.ts::sym_%04d", i))
					}
					var ref page.ChildRef
					if leafLog {
						// Mix multiple files (>15 when i gets large), grouped subindex, and varying lengths
						fileID := uint32(10 + (i / 10))
						offset := uint64(4096 * (1000 + i*3 - (i%5)*2))
						lenHint := uint32(1024 + (i%7)*128)
						subIdx := uint16(0)
						if i%3 == 0 {
							lenHint |= 1 << 31
							subIdx = uint16(i % 16)
						}
						ref = page.LeafLogChildRef(page.LogRecordRef{
							FileID:           fileID,
							Offset:           offset,
							RecordLengthHint: lenHint,
							SubIndex:         subIdx,
						})
					} else {
						// Include decreasing page IDs to exercise minChild recomputation and negative zigzag deltas
						pid := uint64(5000 + i*7)
						if i == 5 {
							pid = 100
						} else if i == 17 {
							pid = 50
						}
						ref = page.PageChildRef(pid)
					}
					if err := b.AddInternalChildRef(k, ref); err != nil {
						if err == ErrNodeFull {
							break
						}
						t.Fatalf("AddInternalChildRef(%d): %v", i, err)
					}
					items = append(items, item{key: k, ref: ref})
				}

				if len(items) < 40 {
					t.Fatalf("expected high fanout (>=40), got only %d", len(items))
				}

				n := b.Finish()
				if !n.InternalPrefixCompressedEnabled() {
					t.Fatalf("expected InternalPrefixCompressedEnabled=true")
				}
				if int(n.Count()) != len(items) {
					t.Fatalf("count=%d want %d", n.Count(), len(items))
				}

				// Verify GetInternalEntryRefView and GetInternalChildRef
				for i, want := range items {
					gotKey, gotRef, err := n.GetInternalEntryRefView(uint16(i))
					if err != nil {
						t.Fatalf("GetInternalEntryRefView(%d): %v", i, err)
					}
					if !bytes.Equal(gotKey, want.key) {
						t.Fatalf("key[%d] = %q, want %q", i, gotKey, want.key)
					}
					if gotRef != want.ref {
						t.Fatalf("ref[%d] = %+v, want %+v", i, gotRef, want.ref)
					}
					gotRef2, err := n.GetInternalChildRef(uint16(i))
					if err != nil || gotRef2 != want.ref {
						t.Fatalf("GetInternalChildRef(%d) = %+v, %v; want %+v", i, gotRef2, err, want.ref)
					}
				}

				// Verify WalkInternalChildren
				var walkedPages []uint64
				var walkedLogs []page.LeafLogPtr
				if err := n.WalkInternalChildren(&walkedPages, func(ptr page.LeafLogPtr) error {
					walkedLogs = append(walkedLogs, ptr)
					return nil
				}); err != nil {
					t.Fatalf("WalkInternalChildren: %v", err)
				}
				if leafLog {
					if len(walkedLogs) != len(items) {
						t.Fatalf("walkedLogs=%d want %d", len(walkedLogs), len(items))
					}
					for i, w := range items {
						if walkedLogs[i] != w.ref.Log {
							t.Fatalf("walkedLogs[%d]=%+v want %+v", i, walkedLogs[i], w.ref.Log)
						}
					}
				} else {
					if len(walkedPages) != len(items) {
						t.Fatalf("walkedPages=%d want %d", len(walkedPages), len(items))
					}
					for i, w := range items {
						if walkedPages[i] != w.ref.Page {
							t.Fatalf("walkedPages[%d]=%d want %d", i, walkedPages[i], w.ref.Page)
						}
					}
				}

				// Verify SearchInternal and SearchInternalChildRef on exact keys, between keys, and after last key
				for i, want := range items {
					idx, found := n.SearchInternal(want.key)
					if !found || int(idx) != i {
						t.Fatalf("SearchInternal(exact %d) = (%d, %v), want (%d, true)", i, idx, found, i)
					}
					ref, found2, err := n.SearchInternalChildRef(want.key)
					if err != nil || !found2 || ref != want.ref {
						t.Fatalf("SearchInternalChildRef(exact %d) = (%+v, %v, %v), want (%+v, true, nil)", i, ref, found2, err, want.ref)
					}
					// Slightly greater key should still route to i
					probe := append(append([]byte(nil), want.key...), byte(0))
					if i+1 < len(items) && bytes.Compare(probe, items[i+1].key) < 0 {
						idx, found = n.SearchInternal(probe)
						if !found || int(idx) != i {
							t.Fatalf("SearchInternal(between %d) = (%d, %v), want (%d, true)", i, idx, found, i)
						}
					}
				}
				// Key greater than all entries
				idx, found := n.SearchInternal([]byte("zzzzzzzz"))
				if !found || int(idx) != len(items)-1 {
					t.Fatalf("SearchInternal(max) = (%d, %v), want (%d, true)", idx, found, len(items)-1)
				}

				// Verify Split
				rightBuf := make([]byte, page.PageSize)
				rightNode := NewNode(rightBuf)
				rightNode.SetPageID(43)
				pivot, err := n.Split(rightNode)
				if err != nil {
					t.Fatalf("Split: %v", err)
				}
				if int(n.Count())+int(rightNode.Count()) != len(items) {
					t.Fatalf("split counts %d + %d != %d", n.Count(), rightNode.Count(), len(items))
				}
				r0, _, err := rightNode.GetInternalEntryRefView(0)
				if err != nil || !bytes.Equal(pivot, r0) {
					t.Fatalf("split pivot=%q right[0]=%q err=%v", pivot, r0, err)
				}
			})
		}
	}
}

func TestInternalPrefixLiveBytesAndFreeSpace(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		for _, compact := range []bool{false, true} {
			name := fmt.Sprintf("leafLog=%t_compact=%t", leafLog, compact)
			t.Run(name, func(t *testing.T) {
				buf := make([]byte, page.PageSize)
				b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
					InternalPrefixCompression: true,
					InternalCompactChildRefs:  compact,
				})
				b.SetPageID(10)
				ref := page.PageChildRef(100)
				if leafLog {
					ref = page.LeafLogChildRef(page.LogRecordRef{
						FileID:           7,
						Offset:           4096,
						RecordLengthHint: 1200,
						SubIndex:         0,
					})
				}
				if err := b.AddInternalChildRef([]byte("only-key"), ref); err != nil {
					t.Fatalf("AddInternalChildRef: %v", err)
				}
				builderFree := b.heapStart - b.dirEnd
				n := b.Finish()
				if !n.InternalPrefixCompressedEnabled() {
					t.Fatalf("expected prefix compression enabled")
				}
				gotFree := n.FreeSpace()
				if gotFree != builderFree || gotFree < 4000 {
					t.Fatalf("FreeSpace()=%d want %d (>4000)", gotFree, builderFree)
				}
			})
		}
	}
}

func TestInternalPrefixRepeatedFinishPreservesFlags(t *testing.T) {
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	b.SetPageID(10)
	for i := 0; i < 20; i++ {
		k := []byte(fmt.Sprintf("pkg/sub/key_%04d", i))
		if err := b.AddInternalChildRef(k, page.PageChildRef(uint64(1000+i))); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}
	n1 := b.Finish()
	if !n1.InternalPrefixCompressedEnabled() || !n1.InternalCompactChildRefsEnabled() {
		t.Fatalf("first Finish: prefix=%t compact=%t, want true/true",
			n1.InternalPrefixCompressedEnabled(), n1.InternalCompactChildRefsEnabled())
	}
	// Simulate BuildWithScan calling Finish a second time (with updated page ID).
	b.SetPageID(20)
	n2 := b.Finish()
	if !n2.InternalPrefixCompressedEnabled() || !n2.InternalCompactChildRefsEnabled() {
		t.Fatalf("second Finish: prefix=%t compact=%t, want true/true",
			n2.InternalPrefixCompressedEnabled(), n2.InternalCompactChildRefsEnabled())
	}
	if !n2.VerifyChecksum() {
		t.Fatalf("second Finish checksum mismatch")
	}
	if n2.PageID() != 20 || n2.Count() != 20 {
		t.Fatalf("second Finish pageID=%d count=%d, want 20/20", n2.PageID(), n2.Count())
	}
	for i := 0; i < 20; i++ {
		wantK := []byte(fmt.Sprintf("pkg/sub/key_%04d", i))
		k, ref, err := n2.GetInternalEntryRefView(uint16(i))
		if err != nil || !bytes.Equal(k, wantK) || ref != page.PageChildRef(uint64(1000+i)) {
			t.Fatalf("entry %d after second Finish: k=%q ref=%+v err=%v", i, k, ref, err)
		}
	}
}

func TestAddInternalLeafLogChildFromNodePrefixToPlain(t *testing.T) {
	srcBuf := make([]byte, page.PageSize)
	sb := NewBuilderWithOptions(srcBuf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	sb.SetPageID(1)
	type item struct {
		key []byte
		ref page.ChildRef
	}
	var items []item
	for i := 0; i < 24; i++ {
		k := []byte(fmt.Sprintf("alpha/beta/key_%03d", i))
		r := page.LeafLogChildRef(page.LogRecordRef{
			FileID:           uint32(3 + i%2),
			Offset:           uint64(i * 512),
			RecordLengthHint: 400,
			SubIndex:         uint16(i % 4),
		})
		items = append(items, item{key: k, ref: r})
		if err := sb.AddInternalChildRef(k, r); err != nil {
			t.Fatalf("src add %d: %v", i, err)
		}
	}
	src := sb.Finish()

	// Copy from prefix-compressed source into a PLAIN destination builder.
	dstBuf := make([]byte, page.PageSize)
	db := NewBuilderWithOptions(dstBuf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: false,
		InternalCompactChildRefs:  false,
	})
	db.SetPageID(2)
	for i := uint16(0); i < src.Count(); i++ {
		if err := db.AddInternalLeafLogChildFromNode(src, i); err != nil {
			t.Fatalf("AddInternalLeafLogChildFromNode(%d): %v", i, err)
		}
	}
	dst := db.Finish()
	if dst.InternalPrefixCompressedEnabled() {
		t.Fatalf("expected plain destination node")
	}
	if dst.Count() != src.Count() {
		t.Fatalf("dst.Count()=%d want %d", dst.Count(), src.Count())
	}
	for i, want := range items {
		k, ref, err := dst.GetInternalEntryRefView(uint16(i))
		if err != nil || !bytes.Equal(k, want.key) || ref != want.ref {
			t.Fatalf("dst[%d] = (%q, %+v, %v), want (%q, %+v, nil)", i, k, ref, err, want.key, want.ref)
		}
	}
}

func TestInternalPrefixFourthEntryReserves32ByteHeadroom(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		name := fmt.Sprintf("leafLog=%t", leafLog)
		t.Run(name, func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			})
			b.SetPageID(1)
			makeRef := func(i int) page.ChildRef {
				if leafLog {
					return page.LeafLogChildRef(page.LogRecordRef{
						FileID:           1,
						Offset:           uint64((i + 1) * 64),
						RecordLengthHint: 64,
					})
				}
				return page.PageChildRef(uint64(100 + i))
			}
			// Fill 3 entries consuming most of the page.
			for i := 0; i < 3; i++ {
				k := make([]byte, 1200)
				k[0] = byte('a' + i)
				if err := b.AddInternalChildRef(k, makeRef(i)); err != nil {
					t.Fatalf("add %d: %v", i, err)
				}
			}
			// Compute remaining bytes before adding the 4th entry.
			freeBefore := b.heapStart - b.dirEnd
			// Craft a 4th key that would fit without the 32-byte headroom
			// (leaving e.g. 16 bytes free) but must be rejected once headroom=32 applies.
			k4Len := freeBefore - 24
			if k4Len <= 0 {
				t.Fatalf("unexpected freeBefore=%d", freeBefore)
			}
			k4 := make([]byte, k4Len)
			k4[0] = 'd'
			err := b.AddInternalChildRef(k4, makeRef(3))
			if !errors.Is(err, ErrNodeFull) {
				t.Fatalf("4th entry with <32B headroom: got err=%v, want ErrNodeFull (freeBefore=%d)", err, freeBefore)
			}
			if b.Count() != 3 {
				t.Fatalf("rejected 4th entry mutated count to %d", b.Count())
			}
			// A slightly smaller 4th entry leaving >=32B free must succeed.
			k4Small := make([]byte, freeBefore-48)
			k4Small[0] = 'd'
			if err := b.AddInternalChildRef(k4Small, makeRef(3)); err != nil {
				t.Fatalf("4th entry with >=32B headroom failed: %v", err)
			}
			n := b.Finish()
			if n.FreeSpace() < 32 {
				t.Fatalf("4-entry page FreeSpace()=%d, want >= 32", n.FreeSpace())
			}
		})
	}
}

func TestInternalPrefixFixedKeyScratchLimit(t *testing.T) {
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	b.SetPageID(1)
	if err := b.AddInternalChildRef([]byte("ab"), page.PageChildRef(10)); err != nil {
		t.Fatalf("add: %v", err)
	}
	n := b.Finish()
	scratch := make([]byte, 1)
	n.SetFixedKeyScratch(scratch)
	if _, _, err := n.GetInternalEntryRefView(0); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("expected ErrCorruptedNode with 1-byte fixed scratch for 2-byte key, got %v", err)
	}
}

func TestInternalPrefixCorruptVarintLengthOverflow(t *testing.T) {
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	b.SetPageID(1)
	if err := b.AddInternalChildRef([]byte("key0"), page.PageChildRef(10)); err != nil {
		t.Fatalf("add 0: %v", err)
	}
	if err := b.AddInternalChildRef([]byte("key1"), page.PageChildRef(11)); err != nil {
		t.Fatalf("add 1: %v", err)
	}
	n := b.Finish()

	// Overwrite restart entry 0's keyLen varint with uint64 max (10 bytes, >= 1<<63).
	streamStart := NodeHeaderSize + DirectoryEntrySize
	var maxVarint [binary.MaxVarintLen64]byte
	vn := binary.PutUvarint(maxVarint[:], ^uint64(0))
	// Ensure streamEnd covers the overwritten varint.
	tailPos := len(buf) - internalPrefixFooterTailSize
	putUint16At(buf, tailPos, uint16(streamStart+vn+8))
	copy(buf[streamStart:], maxVarint[:vn])

	if _, _, err := n.SearchInternalChildRef([]byte("key0")); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("SearchInternalChildRef overflow: got %v, want ErrCorruptedNode", err)
	}
	if _, err := n.GetInternalChildRef(0); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("GetInternalChildRef overflow: got %v, want ErrCorruptedNode", err)
	}
	if _, _, err := n.GetInternalEntryRefView(0); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("GetInternalEntryRefView overflow: got %v, want ErrCorruptedNode", err)
	}
	var stack []uint64
	if err := n.WalkInternalChildren(&stack, nil); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("WalkInternalChildren overflow: got %v, want ErrCorruptedNode", err)
	}
	if err := n.ForEachInternalChildID(func(uint64) error { return nil }); !errors.Is(err, ErrCorruptedNode) {
		t.Fatalf("ForEachInternalChildID overflow: got %v, want ErrCorruptedNode", err)
	}
}

func TestInternalChildCursor_MatchesGetInternalChildRef(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		t.Run(fmt.Sprintf("leafLog=%t", leafLog), func(t *testing.T) {
			buf := make([]byte, page.PageSize)
			b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			})
			const pageID = uint64(42)
			b.SetPageID(pageID)
			const count = 40 // spans multiple 16-entry restart blocks
			for i := 0; i < count; i++ {
				k := []byte(fmt.Sprintf("shared/prefix/key-%04d", i))
				var ref page.ChildRef
				if leafLog {
					ref = page.LeafLogChildRef(page.LogRecordRef{
						FileID:           uint32(1 + (i % 3)),
						Offset:           uint64((i + 1) * 4096),
						RecordLengthHint: 4096,
					})
				} else {
					ref = page.PageChildRef(uint64(1000 + i*3))
				}
				if err := b.AddInternalChildRef(k, ref); err != nil {
					t.Fatalf("AddInternalChildRef(%d): %v", i, err)
				}
			}
			n := b.Finish()

			var cur InternalChildCursor
			// Sequential forward walk across restart boundaries.
			for i := 0; i < count; i++ {
				want, err := n.GetInternalChildRef(uint16(i))
				if err != nil {
					t.Fatalf("GetInternalChildRef(%d): %v", i, err)
				}
				got, err := cur.ChildRef(n, pageID, uint16(i))
				if err != nil {
					t.Fatalf("ChildRef(%d): %v", i, err)
				}
				if got != want {
					t.Fatalf("sequential ChildRef(%d) = %+v, want %+v", i, got, want)
				}
			}
			// Non-sequential jump + resume forward.
			for _, i := range []int{7, 8, 9, 31, 32, 33, 0, 1} {
				want, err := n.GetInternalChildRef(uint16(i))
				if err != nil {
					t.Fatalf("GetInternalChildRef(%d): %v", i, err)
				}
				got, err := cur.ChildRef(n, pageID, uint16(i))
				if err != nil {
					t.Fatalf("ChildRef(%d): %v", i, err)
				}
				if got != want {
					t.Fatalf("jump ChildRef(%d) = %+v, want %+v", i, got, want)
				}
			}
		})
	}
}
