package tree

import (
	"context"
	"errors"
	"sync"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

// ErrRangeCountScanLimitExceeded is returned by CountRange and
// CountRangeWithFixedScratch when maxScan > 0 entries have been counted and
// at least one additional matching entry exists in [start, end).
var ErrRangeCountScanLimitExceeded = errors.New("tree: range count scan limit exceeded")

type rangeCountFrame struct {
	node         node.Node
	idx          uint16
	lo           uint16
	hi           uint16
	leftBounded  bool
	rightBounded bool
}

type rangeCountScratch struct {
	key  [page.PageSize]byte
	leaf [page.PageSize]byte
}

var rangeCountScratchPool = sync.Pool{
	New: func() any {
		return new(rangeCountScratch)
	},
}

// CountRange counts physical leaf entries in [start, end) by walking B-tree
// leaves and adding leaf.Count() directly in O(1) for strictly interior leaves
// without decoding or copying interior keys. Boundary leaves use binary search
// (SearchLeaf) on start and/or end.
//
// Returns supported=false when the root uses a representation that cannot be
// counted directly without merging (such as PageTypePrimaryDirectory). Callers
// should fall back to key-by-key iteration when supported is false.
//
// Assumes physical leaves contain no tombstone entries (the invariant for all
// persisted base B-tree roots written by zipper).
func (t *Tree) CountRange(
	ctx context.Context,
	start, end []byte,
	limit, maxScan int64,
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, error),
) (int64, bool, error) {
	sc := rangeCountScratchPool.Get().(*rangeCountScratch)
	defer rangeCountScratchPool.Put(sc)
	return t.countRange(ctx, start, end, limit, maxScan, sc.key[:], sc.leaf[:], readLeaf, readLeaf != nil)
}

// CountRangeWithFixedScratch is the caller-admitted fixed-scratch variant of
// CountRange for bounded native reads. keyScratch and leafScratch must each
// have capacity >= page.PageSize.
func (t *Tree) CountRangeWithFixedScratch(
	ctx context.Context,
	start, end []byte,
	limit, maxScan int64,
	keyScratch, leafScratch []byte,
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, error),
) (int64, bool, error) {
	if cap(keyScratch) < page.PageSize || cap(leafScratch) < page.PageSize {
		return 0, false, node.ErrCorruptedNode
	}
	return t.countRange(ctx, start, end, limit, maxScan, keyScratch, leafScratch, readLeaf, true)
}

func (t *Tree) countRange(
	ctx context.Context,
	start, end []byte,
	limit, maxScan int64,
	keyScratch, leafScratch []byte,
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, error),
	bounded bool,
) (int64, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, true, err
		}
	}
	if t == nil {
		return 0, false, errors.New("missing tree")
	}
	if limit < 0 || maxScan < 0 {
		return 0, false, errors.New("tree: range count limit/maxScan cannot be negative")
	}
	if start != nil && end != nil && compareTreeKey(start, end) >= 0 {
		return 0, true, nil
	}
	if t.rootPageID == 0 {
		return 0, true, nil
	}

	verify := t.pager != nil && t.pager.VerifyOnRead()
	var root node.Node
	if err := t.loadReadRefInto(&root, page.PageChildRef(t.rootPageID), verify, keyScratch, leafScratch, readLeaf, bounded); err != nil {
		return 0, true, err
	}

	switch root.Type() {
	case page.PageTypePrimaryDirectory:
		// PRIMARY directories carry delta components / inline absences that
		// must be merged with the base tree; let the caller fall back.
		return 0, false, nil
	case page.PageTypeLeaf:
		n, err := countLeafEntriesInRange(&root, start, end, start != nil, end != nil)
		if err != nil {
			return 0, true, err
		}
		count, _, err := addRangeCount(0, n, limit, maxScan)
		return count, true, err
	case page.PageTypeInternal:
		// Multi-level B+Tree traversal below.
	default:
		return 0, true, page.ErrInvalidPageType
	}

	var frames [maxTraversalDepth]rangeCountFrame
	depth := 0
	pushInternal := func(n node.Node, leftBounded, rightBounded bool) error {
		if depth >= maxTraversalDepth {
			return node.ErrCorruptedNode
		}
		cnt := n.Count()
		if cnt == 0 {
			return nil
		}
		lo := uint16(0)
		if leftBounded {
			lo, _ = n.SearchInternal(start)
		}
		hi := cnt - 1
		if rightBounded {
			hi, _ = n.SearchInternal(end)
		}
		if lo > hi {
			return nil
		}
		frames[depth] = rangeCountFrame{
			node:         n,
			idx:          lo,
			lo:           lo,
			hi:           hi,
			leftBounded:  leftBounded,
			rightBounded: rightBounded,
		}
		depth++
		return nil
	}

	if err := pushInternal(root, start != nil, end != nil); err != nil {
		return 0, true, err
	}

	var count int64
	var leafVisits uint32
	for depth > 0 {
		frame := &frames[depth-1]
		if frame.idx > frame.hi {
			depth--
			continue
		}
		childIdx := frame.idx
		frame.idx++
		childLeftBounded := frame.leftBounded && childIdx == frame.lo
		childRightBounded := frame.rightBounded && childIdx == frame.hi

		childRef, err := frame.node.GetInternalChildRef(childIdx)
		if err != nil {
			return count, true, err
		}
		var child node.Node
		if err := t.loadReadRefInto(&child, childRef, verify, keyScratch, leafScratch, readLeaf, bounded); err != nil {
			return count, true, err
		}
		switch child.Type() {
		case page.PageTypeLeaf:
			leafVisits++
			if ctx != nil && (leafVisits&63) == 0 {
				if err := ctx.Err(); err != nil {
					return count, true, err
				}
			}
			n, err := countLeafEntriesInRange(&child, start, end, childLeftBounded, childRightBounded)
			if err != nil {
				return count, true, err
			}
			var done bool
			count, done, err = addRangeCount(count, n, limit, maxScan)
			if err != nil || done {
				return count, true, err
			}
		case page.PageTypeInternal:
			if err := pushInternal(child, childLeftBounded, childRightBounded); err != nil {
				return count, true, err
			}
		default:
			return count, true, page.ErrInvalidPageType
		}
	}
	return count, true, nil
}

func countLeafEntriesInRange(leaf *node.Node, start, end []byte, leftBounded, rightBounded bool) (int64, error) {
	cnt := leaf.Count()
	if cnt == 0 {
		return 0, nil
	}
	// Strictly interior leaf: every entry is guaranteed to lie in [start, end).
	if !leftBounded && !rightBounded {
		return int64(cnt), nil
	}
	startIdx := uint16(0)
	if leftBounded {
		idx, _, err := leaf.SearchLeaf(start)
		if err != nil {
			return 0, err
		}
		startIdx = idx
	}
	endIdx := cnt
	if rightBounded {
		idx, _, err := leaf.SearchLeaf(end)
		if err != nil {
			return 0, err
		}
		endIdx = idx
	}
	if endIdx <= startIdx {
		return 0, nil
	}
	return int64(endIdx - startIdx), nil
}

func addRangeCount(count, n, limit, maxScan int64) (int64, bool, error) {
	if n <= 0 {
		return count, false, nil
	}
	if maxScan > 0 && (limit == 0 || limit > maxScan) && count+n > maxScan {
		return maxScan, true, ErrRangeCountScanLimitExceeded
	}
	if limit > 0 && count+n >= limit {
		return limit, true, nil
	}
	return count + n, false, nil
}
