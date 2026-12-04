package tree_test

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

func TestIterator_PrefetchPointerRunPreservesUnsafeKey_6223(t *testing.T) {
	layouts := []struct {
		name string
		opts node.BuilderOptions
	}{
		{name: "prefix", opts: node.BuilderOptions{LeafPrefixCompression: true}},
		{name: "columnar_prefix", opts: node.BuilderOptions{LeafPrefixCompression: true, LeafColumnar: true}},
	}

	for _, layout := range layouts {
		t.Run(layout.name, func(t *testing.T) {
			const recordCount = 24
			dir := t.TempDir()
			_, _, ptrs, vals := writeIteratorGroupedFrame(t, dir, recordCount)

			mgr, err := valuelog.NewManager(dir)
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			defer func() { _ = mgr.Close() }()

			p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
			if err != nil {
				t.Fatalf("pager.Open: %v", err)
			}
			defer p.Close()

			if _, err := p.Alloc(1); err != nil {
				t.Fatalf("pager.Alloc: %v", err)
			}
			data, err := p.Get(0)
			if err != nil {
				t.Fatalf("pager.Get: %v", err)
			}

			keys := make([][]byte, recordCount)
			b := node.NewBuilderWithOptions(data, page.PageTypeLeaf, layout.opts)
			b.SetPageID(0)
			for i, ptr := range ptrs {
				keys[i] = []byte(fmt.Sprintf("doc-prefix-%06d", i))
				if err := b.AddLeafEntry(keys[i], nil, node.FlagPointer, ptr); err != nil {
					t.Fatalf("AddLeafEntry(%d): %v", i, err)
				}
			}
			b.Finish()

			tr := tree.New(p, mgr, 0)

			// Start at keys[1] (a prefix-compressed entry, not restart index 0)
			// with end != nil so prefetchPointerRun triggers while currKey is
			// backed by the leaf node key scratch buffer.
			t.Run("forward_bounded_end", func(t *testing.T) {
				start := keys[1]
				end := keys[recordCount-2]
				it := tr.Iterator(start, end)
				defer it.Close()

				idx := 1
				for ; it.Valid(); it.Next() {
					k := it.UnsafeKey()
					v := it.UnsafeValue()
					if err := it.Error(); err != nil {
						t.Fatalf("entry %d iterator error: %v", idx, err)
					}
					if !bytes.Equal(k, keys[idx]) {
						t.Fatalf("entry %d UnsafeKey() clobbered after UnsafeValue(): got %q want %q (value=%q)", idx, k, keys[idx], v)
					}
					if !bytes.Equal(it.UnsafeKey(), keys[idx]) {
						t.Fatalf("entry %d subsequent UnsafeKey() mismatch: got %q want %q", idx, it.UnsafeKey(), keys[idx])
					}
					if !bytes.Equal(v, vals[idx]) {
						t.Fatalf("entry %d UnsafeValue() mismatch: got %q want %q", idx, v, vals[idx])
					}
					idx++
				}
				if err := it.Error(); err != nil {
					t.Fatalf("iterator error: %v", err)
				}
				if idx != recordCount-2 {
					t.Fatalf("visited up to idx=%d, want %d", idx, recordCount-2)
				}
			})

			t.Run("reverse_bounded_start", func(t *testing.T) {
				start := keys[2]
				it := tr.ReverseIterator(start, nil)
				defer it.Close()

				idx := recordCount - 1
				for ; it.Valid(); it.Next() {
					k := it.UnsafeKey()
					v := it.UnsafeValue()
					if err := it.Error(); err != nil {
						t.Fatalf("entry %d reverse iterator error: %v", idx, err)
					}
					if !bytes.Equal(k, keys[idx]) {
						t.Fatalf("entry %d reverse UnsafeKey() clobbered after UnsafeValue(): got %q want %q (value=%q)", idx, k, keys[idx], v)
					}
					if !bytes.Equal(it.UnsafeKey(), keys[idx]) {
						t.Fatalf("entry %d reverse subsequent UnsafeKey() mismatch: got %q want %q", idx, it.UnsafeKey(), keys[idx])
					}
					if !bytes.Equal(v, vals[idx]) {
						t.Fatalf("entry %d reverse UnsafeValue() mismatch: got %q want %q", idx, v, vals[idx])
					}
					idx--
				}
				if err := it.Error(); err != nil {
					t.Fatalf("reverse iterator error: %v", err)
				}
				if idx != 1 {
					t.Fatalf("reverse stopped at idx=%d, want 1", idx)
				}
			})
		})
	}
}
