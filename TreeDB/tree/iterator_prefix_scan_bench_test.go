package tree

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

func buildPrefixScanTestTree(tb testing.TB, count int) (*Tree, func()) {
	tb.Helper()
	p, err := pager.Open(tb.TempDir()+"/index.db", 64*1024)
	if err != nil {
		tb.Fatalf("pager.Open: %v", err)
	}
	rootID, err := p.Alloc(1)
	if err != nil {
		_ = p.Close()
		tb.Fatalf("Alloc: %v", err)
	}
	buf, err := p.GetForWrite(rootID)
	if err != nil {
		_ = p.Close()
		tb.Fatalf("GetForWrite: %v", err)
	}
	n := node.NewNode(buf)
	n.SetType(page.PageTypeLeaf)
	n.SetPageID(rootID)
	for i := 0; i < count; i++ {
		k := []byte(fmt.Sprintf("prefix/%06d", i))
		v := []byte(fmt.Sprintf("val-%06d", i))
		if err := n.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
			break
		}
	}
	n.UpdateChecksum()
	tr := New(p, nil, rootID)
	return tr, func() { _ = p.Close() }
}

func TestTreeIterator_PrefixScanAllocsAndDoubleClose(t *testing.T) {
	tr, cleanup := buildPrefixScanTestTree(t, 120)
	defer cleanup()

	start := []byte("prefix/000010")
	end := []byte("prefix/000060")

	// Warm up iterator pool.
	for i := 0; i < 4; i++ {
		it := tr.Iterator(start, end)
		for it.Valid() {
			_ = it.Key()
			it.Next()
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
		// Double Close must be safe.
		if err := it.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	}

	allocs := testing.AllocsPerRun(100, func() {
		it := tr.Iterator(start, end)
		count := 0
		for it.Valid() {
			_ = it.Key()
			it.Next()
			count++
		}
		if count == 0 {
			t.Fatalf("expected non-empty scan")
		}
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
	if allocs > 0 {
		t.Fatalf("steady-state Tree.Iterator Prefix Scan allocated %.1f allocs/run (want 0)", allocs)
	}
}

func BenchmarkTreeIterator_PrefixScan(b *testing.B) {
	tr, cleanup := buildPrefixScanTestTree(b, 120)
	defer cleanup()

	start := []byte("prefix/000010")
	end := []byte("prefix/000060")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it := tr.Iterator(start, end)
		for it.Valid() {
			_ = it.Key()
			it.Next()
		}
		if err := it.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
