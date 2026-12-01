package tree

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

func buildTestLeafPage(t *testing.T, p *pager.Pager, keys [][]byte) uint64 {
	t.Helper()
	pid, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("pager.Alloc leaf: %v", err)
	}
	buf := make([]byte, page.PageSize)
	b := node.NewBuilder(buf, page.PageTypeLeaf)
	b.SetPageID(pid)
	for _, k := range keys {
		if err := b.AddLeafEntry(k, k, node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry(%q): %v", k, err)
		}
	}
	b.Finish()
	if err := p.Write(pid, buf); err != nil {
		t.Fatalf("pager.Write leaf %d: %v", pid, err)
	}
	return pid
}

func buildTestInternalPage(t *testing.T, p *pager.Pager, seps [][]byte, children []uint64, baseDelta bool) uint64 {
	t.Helper()
	if len(seps) != len(children) {
		t.Fatalf("seps len %d != children len %d", len(seps), len(children))
	}
	pid, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("pager.Alloc internal: %v", err)
	}
	buf := make([]byte, page.PageSize)
	b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, node.BuilderOptions{
		InternalBaseDelta: baseDelta,
	})
	b.SetPageID(pid)
	for i := range seps {
		if err := b.AddInternalChild(seps[i], children[i]); err != nil {
			t.Fatalf("AddInternalChildID(%d, %q): %v", i, seps[i], err)
		}
	}
	b.Finish()
	if err := p.Write(pid, buf); err != nil {
		t.Fatalf("pager.Write internal %d: %v", pid, err)
	}
	return pid
}

func collectKeysInRange(t *testing.T, tr *Tree, start, end []byte) [][]byte {
	t.Helper()
	it := tr.Iterator(start, end)
	defer func() {
		if err := it.Close(); err != nil {
			t.Fatalf("it.Close: %v", err)
		}
	}()
	var out [][]byte
	for it.Valid() {
		out = append(out, bytes.Clone(it.UnsafeKey()))
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("it.Error: %v", err)
	}
	return out
}

func assertPartitionParity(t *testing.T, tr *Tree, start, end []byte, maxPartitions int) []KeyRange {
	t.Helper()
	ranges, err := tr.PartitionKeyRanges(start, end, maxPartitions)
	if err != nil {
		t.Fatalf("PartitionKeyRanges(%q, %q, %d): %v", start, end, maxPartitions, err)
	}
	if maxPartitions >= 1 && len(ranges) > maxPartitions {
		t.Fatalf("got %d ranges > maxPartitions=%d", len(ranges), maxPartitions)
	}
	// Verify ranges are contiguous, non-empty, and stay within [start, end).
	for i, kr := range ranges {
		if len(kr.Start) > 0 && len(kr.End) > 0 && bytes.Compare(kr.Start, kr.End) >= 0 {
			t.Fatalf("range[%d] empty/inverted: [%q, %q)", i, kr.Start, kr.End)
		}
		if i > 0 {
			if !bytes.Equal(ranges[i-1].End, kr.Start) {
				t.Fatalf("non-contiguous ranges[%d].End=%q vs ranges[%d].Start=%q", i-1, ranges[i-1].End, i, kr.Start)
			}
		}
	}
	want := collectKeysInRange(t, tr, start, end)
	var got [][]byte
	for _, kr := range ranges {
		got = append(got, collectKeysInRange(t, tr, kr.Start, kr.End)...)
	}
	if len(got) != len(want) {
		t.Fatalf("partition union len=%d want=%d (maxPartitions=%d, ranges=%d, bounds=[%q,%q))", len(got), len(want), maxPartitions, len(ranges), start, end)
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("mismatch at index %d: got %q want %q", i, got[i], want[i])
		}
	}
	return ranges
}

func TestPartitionKeyRanges_EdgeCases(t *testing.T) {
	var nilTree *Tree
	if ranges, err := nilTree.PartitionKeyRanges(nil, nil, 4); err != nil || ranges != nil {
		t.Fatalf("nil tree: got (%v, %v), want (nil, nil)", ranges, err)
	}

	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()
	if err := p.GrowTo(2); err != nil {
		t.Fatalf("pager.GrowTo(2): %v", err)
	}

	emptyTree := New(p, panicValueReader{}, 0)
	if ranges, err := emptyTree.PartitionKeyRanges(nil, nil, 4); err != nil || ranges != nil {
		t.Fatalf("empty root=0: got (%v, %v), want (nil, nil)", ranges, err)
	}

	leafID := buildTestLeafPage(t, p, [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	leafTree := New(p, panicValueReader{}, leafID)

	// Inverted / equal bounds -> empty result.
	if ranges, err := leafTree.PartitionKeyRanges([]byte("b"), []byte("b"), 4); err != nil || ranges != nil {
		t.Fatalf("start==end: got (%v, %v), want (nil, nil)", ranges, err)
	}
	if ranges, err := leafTree.PartitionKeyRanges([]byte("c"), []byte("a"), 4); err != nil || ranges != nil {
		t.Fatalf("start>end: got (%v, %v), want (nil, nil)", ranges, err)
	}

	// maxPartitions <= 1 -> single cloned range.
	start := []byte("a")
	end := []byte("z")
	ranges, err := leafTree.PartitionKeyRanges(start, end, 1)
	if err != nil || len(ranges) != 1 {
		t.Fatalf("maxPartitions=1: got (%v, %v)", ranges, err)
	}
	start[0] = 'X'
	end[0] = 'Y'
	if !bytes.Equal(ranges[0].Start, []byte("a")) || !bytes.Equal(ranges[0].End, []byte("z")) {
		t.Fatalf("expected cloned bounds, got [%q, %q)", ranges[0].Start, ranges[0].End)
	}

	// Leaf root with maxPartitions > 1 -> single range.
	ranges = assertPartitionParity(t, leafTree, nil, nil, 8)
	if len(ranges) != 1 {
		t.Fatalf("leaf root expected 1 range, got %d", len(ranges))
	}
}

func TestPartitionKeyRanges_MultiLevelAndKeysBelowSep0(t *testing.T) {
	for _, baseDelta := range []bool{false, true} {
		name := "plain"
		if baseDelta {
			name = "base_delta"
		}
		t.Run(name, func(t *testing.T) {
			p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*1024)
			if err != nil {
				t.Fatalf("pager.Open: %v", err)
			}
			defer func() { _ = p.Close() }()

			// Build 16 leaves, 4 keys each = 64 keys.
			// Deliberately put keys < sep[0] in leaf 0 ("k0000" < sep[0]="k0002")!
			const numLeaves = 16
			leafIDs := make([]uint64, numLeaves)
			leafFirst := make([][]byte, numLeaves)
			for i := 0; i < numLeaves; i++ {
				keys := make([][]byte, 4)
				for j := 0; j < 4; j++ {
					keys[j] = []byte(fmt.Sprintf("k%04d", i*4+j))
				}
				leafIDs[i] = buildTestLeafPage(t, p, keys)
				leafFirst[i] = keys[0]
			}
			// Shift sep[0] forward to k0002 so k0000 and k0001 are strictly < sep[0].
			leafFirst[0] = []byte("k0002")

			// Build 4 mid-level internal pages (4 leaves each).
			midIDs := make([]uint64, 4)
			midSeps := make([][]byte, 4)
			for g := 0; g < 4; g++ {
				seps := leafFirst[g*4 : (g+1)*4]
				kids := leafIDs[g*4 : (g+1)*4]
				midIDs[g] = buildTestInternalPage(t, p, seps, kids, baseDelta)
				midSeps[g] = seps[0]
			}
			// Also shift root sep[0] forward to k0003 so k0000..k0002 are < root sep[0].
			midSeps[0] = []byte("k0003")
			rootID := buildTestInternalPage(t, p, midSeps, midIDs, baseDelta)

			tr := New(p, panicValueReader{}, rootID)

			bounds := [][2][]byte{
				{nil, nil},
				{[]byte("k0000"), nil},
				{nil, []byte("k0063")},
				{[]byte("k0001"), []byte("k0060")},
				{[]byte("k0016"), []byte("k0048")}, // exact internal separator boundaries
				{[]byte("k0015"), []byte("k0017")}, // straddling a separator
				{[]byte("k0000"), []byte("k0003")}, // entirely < root sep[0]
				{[]byte("k0062"), []byte("k9999")}, // tail
			}
			for _, b := range bounds {
				for _, maxP := range []int{1, 2, 3, 4, 8, 16, 32} {
					ranges := assertPartitionParity(t, tr, b[0], b[1], maxP)
					if b[0] == nil && b[1] == nil && maxP == 8 && len(ranges) < 4 {
						t.Fatalf("expected multi-partition split for maxP=8, got %d ranges", len(ranges))
					}
				}
			}
		})
	}
}

func TestPartitionKeyRanges_ZeroLeafVlogIO(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()
	if err := p.GrowTo(2); err != nil {
		t.Fatalf("pager.GrowTo(2): %v", err)
	}

	// Build an internal root whose children are ChildRefLeafLog pointers.
	// Using panicValueReader proves PartitionKeyRanges never touches leaf_vlog!
	pid, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("pager.Alloc: %v", err)
	}
	buf := make([]byte, page.PageSize)
	b := node.NewBuilder(buf, page.PageTypeInternal)
	b.SetPageID(pid)
	for i := 0; i < 8; i++ {
		sep := []byte(fmt.Sprintf("k%04d", i*10))
		ref := page.LeafLogChildRef(page.LogRecordRef{
			FileID:           page.ValueLogFileID(1),
			Offset:           uint64(i * page.PageSize),
			RecordLengthHint: page.PageSize,
		})
		if err := b.AddInternalChildRef(sep, ref); err != nil {
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	b.Finish()
	if err := p.Write(pid, buf); err != nil {
		t.Fatalf("pager.Write: %v", err)
	}

	tr := New(p, panicValueReader{}, pid)
	ranges, err := tr.PartitionKeyRanges(nil, nil, 4)
	if err != nil {
		t.Fatalf("PartitionKeyRanges: %v", err)
	}
	if len(ranges) != 4 {
		t.Fatalf("got %d ranges want 4", len(ranges))
	}
	if ranges[0].Start != nil || ranges[len(ranges)-1].End != nil {
		t.Fatalf("expected unbounded outer endpoints, got first=%q last=%q", ranges[0].Start, ranges[len(ranges)-1].End)
	}
}

func TestPartitionKeyRanges_RespectsPageLimit(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()
	if err := p.GrowTo(2); err != nil {
		t.Fatalf("pager.GrowTo(2): %v", err)
	}

	leafID := buildTestLeafPage(t, p, [][]byte{[]byte("a")})
	tr := NewWithPageLimit(p, panicValueReader{}, leafID, leafID)
	if _, err := tr.PartitionKeyRanges(nil, nil, 4); err == nil {
		t.Fatalf("expected pageLimit error, got nil")
	}
}
