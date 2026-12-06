package node

import (
	"bytes"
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
