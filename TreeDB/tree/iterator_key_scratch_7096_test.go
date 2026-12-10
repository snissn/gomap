package tree_test

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

func TestIterator_ReusesNodeKeyScratchAcrossLeaves_7096(t *testing.T) {
	const (
		leafCount      = 24
		keysPerLeaf    = 20
		totalKeyCount  = leafCount * keysPerLeaf
	)

	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("pager.Alloc root: %v", err)
	}

	leafIDs := make([]uint64, leafCount)
	firstKeys := make([][]byte, leafCount)
	allKeys := make([][]byte, 0, totalKeyCount)

	for l := 0; l < leafCount; l++ {
		id, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("pager.Alloc leaf %d: %v", l, err)
		}
		leafIDs[l] = id
		data, err := p.Get(id)
		if err != nil {
			t.Fatalf("pager.Get leaf %d: %v", l, err)
		}
		b := node.NewBuilderWithOptions(data, page.PageTypeLeaf, node.BuilderOptions{
			LeafPrefixCompression: true,
		})
		b.SetPageID(id)
		for k := 0; k < keysPerLeaf; k++ {
			key := []byte(fmt.Sprintf("shared-prefix-namespace/leaf-%03d/key-%04d", l, k))
			if k == 0 {
				firstKeys[l] = key
			}
			allKeys = append(allKeys, key)
			if err := b.AddLeafEntry(key, key, node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("AddLeafEntry(%d,%d): %v", l, k, err)
			}
		}
		b.Finish()
	}

	rootData, err := p.Get(rootID)
	if err != nil {
		t.Fatalf("pager.Get root: %v", err)
	}
	rb := node.NewBuilderWithOptions(rootData, page.PageTypeInternal, node.BuilderOptions{
		InternalPrefixCompression: true,
	})
	rb.SetPageID(rootID)
	for l := 0; l < leafCount; l++ {
		if err := rb.AddInternalChild(firstKeys[l], leafIDs[l]); err != nil {
			t.Fatalf("AddInternalChild(%d): %v", l, err)
		}
	}
	rb.Finish()

	tr := tree.New(p, nil, rootID)

	// Correctness check across all leaves.
	it := tr.Iterator(nil, nil)
	idx := 0
	for ; it.Valid(); it.Next() {
		if idx >= len(allKeys) {
			t.Fatalf("extra key at index %d", idx)
		}
		if !bytes.Equal(it.UnsafeKey(), allKeys[idx]) {
			t.Fatalf("key[%d] = %q, want %q", idx, it.UnsafeKey(), allKeys[idx])
		}
		idx++
	}
	if err := it.Error(); err != nil {
		t.Fatalf("it.Error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("it.Close: %v", err)
	}
	if idx != len(allKeys) {
		t.Fatalf("scanned %d keys, want %d", idx, len(allKeys))
	}

	// Allocation regression check: pooled iterator must reuse nodeKeyScratch across all 24 leaves.
	allocs := testing.AllocsPerRun(5, func() {
		it := tr.Iterator(nil, nil)
		count := 0
		for ; it.Valid(); it.Next() {
			count++
		}
		if err := it.Error(); err != nil {
			t.Fatalf("it.Error: %v", err)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("it.Close: %v", err)
		}
		if count != totalKeyCount {
			t.Fatalf("count = %d, want %d", count, totalKeyCount)
		}
	})
	if allocs > 4 {
		t.Fatalf("AllocsPerRun = %.1f across %d prefix-compressed leaves, want <= 4", allocs, leafCount)
	}
}
