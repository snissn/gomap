package zipper

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

func TestMergeLeaf_MultiSplitVarlenKeysAndShortestSeparators(t *testing.T) {
	cases := []struct {
		name               string
		prefixCompression  bool
		columnarLeaves     bool
		shortestSeparators bool
		adaptiveLeaf       bool
	}{
		{name: "prefix_columnar_shortest", prefixCompression: true, columnarLeaves: true, shortestSeparators: true},
		{name: "prefix_columnar_fullsep", prefixCompression: true, columnarLeaves: true, shortestSeparators: false},
		{name: "noprefix_shortest", prefixCompression: false, columnarLeaves: false, shortestSeparators: true},
		{name: "prefix_adaptive_shortest", prefixCompression: true, columnarLeaves: true, shortestSeparators: true, adaptiveLeaf: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
			if err != nil {
				t.Fatalf("pager.Open: %v", err)
			}
			defer func() { _ = p.Close() }()

			alloc := &MockAllocator{p: p}
			z := New(p, alloc)
			z.SetLeafPrefixCompression(tc.prefixCompression)
			z.SetIndexColumnarLeaves(tc.columnarLeaves)
			z.SetIndexShortestSeparators(tc.shortestSeparators)
			z.SetAdaptiveLeafEncoding(tc.adaptiveLeaf)

			// Initialize an empty root leaf page.
			initRootID, err := p.Alloc(1)
			if err != nil {
				t.Fatalf("p.Alloc(root): %v", err)
			}
			initData, err := p.GetForWrite(initRootID)
			if err != nil {
				t.Fatalf("p.GetForWrite(root): %v", err)
			}
			initB := node.NewBuilder(initData, page.PageTypeLeaf)
			initB.SetPageID(initRootID)
			initB.FinishNoNode()

			// Seed initial root with a handful of variable-length keys.
			b0 := batch.New(nil, page.DefaultInlineThreshold)
			expected := make(map[string][]byte)
			for i := 0; i < 32; i++ {
				k := []byte(fmt.Sprintf("alpha/%03d/seed/key/%06d", i%5, i))
				v := bytes.Repeat([]byte{byte('a' + i%26)}, 96)
				if err := b0.Set(k, v); err != nil {
					t.Fatalf("seed Set: %v", err)
				}
				expected[string(k)] = v
			}
			rootID, _, _, err := z.Apply(initRootID, b0)
			_ = b0.Close()
			if err != nil {
				t.Fatalf("seed Apply: %v", err)
			}

			// Apply a large append-heavy variable-length batch that forces dozens
			// of consecutive splits inside a single mergeLeaf call.
			b1 := batch.New(nil, page.DefaultInlineThreshold)
			for i := 0; i < 2000; i++ {
				var k []byte
				if i%4 == 0 {
					// Long key (>64 bytes) to exercise prevLeafKeyBuf growth beyond stack array.
					k = []byte(fmt.Sprintf("zeta/very-long-variable-length-prefix/tenant-0001/partition-0002/record-%08d/tail-extra-bytes", i))
				} else {
					k = []byte(fmt.Sprintf("zeta/k/%08d", i))
				}
				v := bytes.Repeat([]byte{byte('0' + i%10)}, 112)
				if err := b1.Set(k, v); err != nil {
					t.Fatalf("batch Set: %v", err)
				}
				expected[string(k)] = v
			}
			res, err := z.ApplyWithOptions(rootID, b1, ApplyOptions{
				ParallelApplyConcurrency: 4,
				SpanNativeApply:          true,
			})
			_ = b1.Close()
			if err != nil {
				t.Fatalf("ApplyWithOptions: %v", err)
			}
			if res.Metrics.Splits < 20 {
				t.Fatalf("expected >= 20 leaf splits, got %d", res.Metrics.Splits)
			}

			// Verify every key is readable via tree.Tree.
			tr := tree.New(p, nil, res.RootID)
			for k, wantV := range expected {
				gotV, err := tr.Get([]byte(k))
				if err != nil {
					t.Fatalf("Get(%q): %v", k, err)
				}
				if !bytes.Equal(gotV, wantV) {
					t.Fatalf("Get(%q) mismatch: got len=%d want len=%d", k, len(gotV), len(wantV))
				}
			}

			// Verify shortest-separator ordering on root internal node.
			rootData, err := p.Get(res.RootID)
			if err != nil {
				t.Fatalf("pager.Get(root): %v", err)
			}
			rn := node.NewNodeView(rootData)
			if rn.Type() != page.PageTypeInternal {
				t.Fatalf("expected internal root after splits, got type=%d", rn.Type())
			}
			var prevSep []byte
			for i := uint16(0); i < rn.Count(); i++ {
				sep, _, err := rn.GetInternalEntryRefView(i)
				if err != nil {
					t.Fatalf("GetInternalEntryRefView(%d): %v", i, err)
				}
				if i > 0 && bytes.Compare(prevSep, sep) >= 0 {
					t.Fatalf("non-increasing root separator at %d: prev=%q cur=%q", i, prevSep, sep)
				}
				prevSep = append(prevSep[:0], sep...)
			}
		})
	}
}
