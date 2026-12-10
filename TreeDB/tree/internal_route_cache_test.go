package tree

import (
	"bytes"
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

func TestInternalRouteCache_EquivalenceBE8(t *testing.T) {
	buf := make([]byte, page.PageSize)
	n := node.NewNode(buf)
	n.SetPageID(42)
	n.SetType(page.PageTypeInternal)

	seps := []uint64{100, 200, 300, 500, 1000}
	children := []uint64{10, 20, 30, 50, 100}
	var kb [8]byte
	for i, s := range seps {
		binary.BigEndian.PutUint64(kb[:], s)
		if err := n.AddInternalChild(kb[:], children[i]); err != nil {
			t.Fatalf("AddInternalChild(%d): %v", i, err)
		}
	}
	n.UpdateChecksum()

	entry := buildInternalRouteEntry(42, n)
	if entry == nil {
		t.Fatalf("buildInternalRouteEntry returned nil for valid BE8 internal node")
	}
	if len(entry.KeysBE8) != len(seps) {
		t.Fatalf("KeysBE8 len = %d, want %d", len(entry.KeysBE8), len(seps))
	}

	probes := []uint64{0, 1, 99, 100, 101, 199, 200, 250, 300, 499, 500, 999, 1000, 1001, ^uint64(0)}
	for _, probe := range probes {
		binary.BigEndian.PutUint64(kb[:], probe)
		wantChild, _, err := n.SearchInternalChildID(kb[:])
		if err != nil {
			t.Fatalf("SearchInternalChildID(%d): %v", probe, err)
		}
		gotChild := searchInternalRouteBE8(entry.KeysBE8, entry.Children, probe)
		if gotChild != wantChild {
			t.Fatalf("probe=%d: got child %d, want %d", probe, gotChild, wantChild)
		}
	}
}

func TestInternalRouteCache_NonBE8Fallback(t *testing.T) {
	buf := make([]byte, page.PageSize)
	n := node.NewNode(buf)
	n.SetPageID(7)
	n.SetType(page.PageTypeInternal)
	if err := n.AddInternalChild([]byte("alpha"), 10); err != nil {
		t.Fatalf("AddInternalChild: %v", err)
	}
	if err := n.AddInternalChild([]byte("beta"), 20); err != nil {
		t.Fatalf("AddInternalChild: %v", err)
	}
	n.UpdateChecksum()

	if entry := buildInternalRouteEntry(7, n); entry != nil {
		t.Fatalf("expected nil route entry for non-8-byte keys, got %+v", entry)
	}
	allocs := testing.AllocsPerRun(20, func() {
		if entry := buildInternalRouteEntry(7, n); entry != nil {
			t.Fatalf("unexpected non-nil entry")
		}
	})
	if allocs != 0 {
		t.Fatalf("buildInternalRouteEntry on non-8-byte node allocated %.1f times, want 0", allocs)
	}
}

func TestInternalRouteCache_TreeLookupAndInvalidation(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	if _, err := p.Alloc(6); err != nil {
		t.Fatalf("Alloc: %v", err)
	}

	// Build two leaves (pages 3 and 4) and one internal root (page 2).
	makeKey := func(v uint64) []byte {
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, v)
		return b
	}
	writeLeaf := func(pid uint64, kv map[uint64]string) {
		buf := make([]byte, page.PageSize)
		ln := node.NewNode(buf)
		ln.SetPageID(pid)
		ln.SetType(page.PageTypeLeaf)
		// Insert in sorted order.
		var keys []uint64
		for k := range kv {
			keys = append(keys, k)
		}
		for i := 0; i < len(keys); i++ {
			for j := i + 1; j < len(keys); j++ {
				if keys[j] < keys[i] {
					keys[i], keys[j] = keys[j], keys[i]
				}
			}
		}
		for _, k := range keys {
			if err := ln.AddLeafEntry(makeKey(k), []byte(kv[k]), node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("AddLeafEntry: %v", err)
			}
		}
		ln.UpdateChecksum()
		if err := p.Write(pid, buf); err != nil {
			t.Fatalf("Write leaf %d: %v", pid, err)
		}
	}

	writeLeaf(3, map[uint64]string{10: "v10", 20: "v20"})
	writeLeaf(4, map[uint64]string{100: "v100", 200: "v200"})

	rootBuf := make([]byte, page.PageSize)
	rn := node.NewNode(rootBuf)
	rn.SetPageID(2)
	rn.SetType(page.PageTypeInternal)
	if err := rn.AddInternalChild(makeKey(10), 3); err != nil {
		t.Fatalf("AddInternalChild: %v", err)
	}
	if err := rn.AddInternalChild(makeKey(100), 4); err != nil {
		t.Fatalf("AddInternalChild: %v", err)
	}
	rn.UpdateChecksum()
	if err := p.Write(2, rootBuf); err != nil {
		t.Fatalf("Write root: %v", err)
	}

	tr := New(p, nil, 2)

	// First lookup populates the internal route cache for page 2.
	for _, tc := range []struct {
		k uint64
		v string
	}{{10, "v10"}, {20, "v20"}, {100, "v100"}, {200, "v200"}} {
		got, err := tr.Get(makeKey(tc.k))
		if err != nil {
			t.Fatalf("Get(%d): %v", tc.k, err)
		}
		if !bytes.Equal(got, []byte(tc.v)) {
			t.Fatalf("Get(%d) = %q, want %q", tc.k, got, tc.v)
		}
	}
	if p.GetInternalRoute(2) == nil {
		t.Fatalf("expected root page 2 to be populated in internal route cache")
	}

	// Missing keys (< first separator, between, > last).
	for _, miss := range []uint64{1, 15, 50, 150, 999} {
		if _, err := tr.Get(makeKey(miss)); err != ErrKeyNotFound {
			t.Fatalf("Get(%d) err = %v, want ErrKeyNotFound", miss, err)
		}
	}

	// Overwrite root page 2 to point both separators to leaf 5; cache must invalidate.
	writeLeaf(5, map[uint64]string{10: "v10-new", 100: "v100-new"})
	rootBuf2 := make([]byte, page.PageSize)
	rn2 := node.NewNode(rootBuf2)
	rn2.SetPageID(2)
	rn2.SetType(page.PageTypeInternal)
	if err := rn2.AddInternalChild(makeKey(10), 5); err != nil {
		t.Fatalf("AddInternalChild: %v", err)
	}
	rn2.UpdateChecksum()
	if err := p.Write(2, rootBuf2); err != nil {
		t.Fatalf("Write root2: %v", err)
	}
	if p.GetInternalRoute(2) != nil {
		t.Fatalf("expected root page 2 route cache entry to be invalidated after Write")
	}
	got, err := tr.Get(makeKey(100))
	if err != nil || !bytes.Equal(got, []byte("v100-new")) {
		t.Fatalf("after root rewrite, Get(100) = %q, %v; want v100-new", got, err)
	}
}
