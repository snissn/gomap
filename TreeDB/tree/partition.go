package tree

import (
	"bytes"
	"errors"

	"github.com/snissn/gomap/TreeDB/page"
)

// KeyRange represents a half-open key interval [Start, End).
// A nil or empty Start is unbounded below; a nil or empty End is unbounded above.
type KeyRange struct {
	Start []byte
	End   []byte
}

const (
	maxPartitionBFSDepth      = 3
	maxPartitionInternalPages = 256
)

type partitionInterval struct {
	start    []byte // nil means unbounded below (-inf)
	end      []byte // nil means unbounded above (+inf)
	childRef page.ChildRef
	isLeaf   bool
}

func normalizeKeyBound(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return bytes.Clone(b)
}

func maxLowerBound(a, b []byte) []byte {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	if bytes.Compare(a, b) >= 0 {
		return a
	}
	return b
}

func minUpperBound(a, b []byte) []byte {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	if bytes.Compare(a, b) <= 0 {
		return a
	}
	return b
}

func isEmptyKeyInterval(lo, hi []byte) bool {
	return len(lo) > 0 && len(hi) > 0 && bytes.Compare(lo, hi) >= 0
}

// PartitionKeyRanges splits [start, end) into at most maxPartitions contiguous,
// non-empty KeyRanges by inspecting only internal routing pages (never reading
// outer-leaf / leaf-vlog pages). The union of the returned ranges covers every
// key in [start, end) exactly once.
func (t *Tree) PartitionKeyRanges(start, end []byte, maxPartitions int) ([]KeyRange, error) {
	if t == nil || t.rootPageID == 0 || isEmptyKeyInterval(start, end) {
		return nil, nil
	}
	normStart := normalizeKeyBound(start)
	normEnd := normalizeKeyBound(end)
	if maxPartitions <= 1 {
		return []KeyRange{{Start: normStart, End: normEnd}}, nil
	}
	if t.pager == nil {
		return nil, errors.New("missing pager")
	}

	verifyAlways := t.pager.VerifyOnRead()
	rootNode, err := t.loadNodeView(t.rootPageID, verifyAlways)
	if err != nil {
		return nil, err
	}
	switch rootNode.Type() {
	case page.PageTypeLeaf, page.PageTypePrimaryDirectory:
		return []KeyRange{{Start: normStart, End: normEnd}}, nil
	case page.PageTypeInternal:
		if rootNode.Count() == 0 {
			return []KeyRange{{Start: normStart, End: normEnd}}, nil
		}
	default:
		return nil, errors.New("invalid page type")
	}

	targetIntervals := maxPartitions * 2
	if targetIntervals < maxPartitions {
		// Overflow guard for extreme maxPartitions.
		targetIntervals = maxPartitions
	}

	level := []partitionInterval{{
		start:    normStart,
		end:      normEnd,
		childRef: page.PageChildRef(t.rootPageID),
	}}
	visited := make(map[uint64]struct{}, 16)
	internalPagesRead := 0

	for depth := 0; depth < maxPartitionBFSDepth; depth++ {
		if len(level) >= targetIntervals || internalPagesRead >= maxPartitionInternalPages {
			break
		}
		nextLevel := make([]partitionInterval, 0, len(level)*2)
		expandedAny := false
		for i := 0; i < len(level); i++ {
			item := level[i]
			if item.isLeaf || item.childRef.Kind != page.ChildRefPage || item.childRef.Page == 0 {
				nextLevel = append(nextLevel, item)
				continue
			}
			if internalPagesRead >= maxPartitionInternalPages {
				nextLevel = append(nextLevel, level[i:]...)
				break
			}
			if _, seen := visited[item.childRef.Page]; seen {
				item.isLeaf = true
				nextLevel = append(nextLevel, item)
				continue
			}

			n := rootNode
			if !(depth == 0 && i == 0 && item.childRef.Page == t.rootPageID) {
				var loadErr error
				n, loadErr = t.loadNodeView(item.childRef.Page, verifyAlways)
				if loadErr != nil {
					return nil, loadErr
				}
			}
			switch n.Type() {
			case page.PageTypeLeaf, page.PageTypePrimaryDirectory:
				item.isLeaf = true
				nextLevel = append(nextLevel, item)
				continue
			case page.PageTypeInternal:
				// Expand below.
			default:
				return nil, errors.New("invalid page type")
			}

			visited[item.childRef.Page] = struct{}{}
			internalPagesRead++

			count := int(n.Count())
			if count == 0 {
				item.isLeaf = true
				nextLevel = append(nextLevel, item)
				continue
			}

			// Decode and clone all entries up front because InternalBaseDelta
			// views reuse a per-node scratch buffer across calls.
			seps := make([][]byte, count)
			refs := make([]page.ChildRef, count)
			for idx := 0; idx < count; idx++ {
				keyView, childRef, entryErr := n.GetInternalEntryRefView(uint16(idx))
				if entryErr != nil {
					return nil, entryErr
				}
				if idx > 0 {
					seps[idx] = bytes.Clone(keyView)
				}
				refs[idx] = childRef
			}

			expandedAny = true
			for idx := 0; idx < count; idx++ {
				var childLow []byte
				if idx == 0 {
					childLow = item.start
				} else {
					childLow = seps[idx]
				}
				var childHigh []byte
				if idx < count-1 {
					childHigh = seps[idx+1]
				} else {
					childHigh = item.end
				}

				lo := maxLowerBound(childLow, item.start)
				hi := minUpperBound(childHigh, item.end)
				if isEmptyKeyInterval(lo, hi) {
					continue
				}
				nextLevel = append(nextLevel, partitionInterval{
					start:    lo,
					end:      hi,
					childRef: refs[idx],
					isLeaf:   refs[idx].Kind != page.ChildRefPage,
				})
			}
		}
		level = nextLevel
		if !expandedAny || len(level) == 0 {
			break
		}
	}

	if len(level) == 0 {
		return nil, nil
	}
	if len(level) <= maxPartitions {
		out := make([]KeyRange, len(level))
		for i, iv := range level {
			out[i] = KeyRange{
				Start: bytes.Clone(iv.start),
				End:   bytes.Clone(iv.end),
			}
		}
		return out, nil
	}

	out := make([]KeyRange, maxPartitions)
	for g := 0; g < maxPartitions; g++ {
		from := (g * len(level)) / maxPartitions
		to := ((g + 1) * len(level)) / maxPartitions
		out[g] = KeyRange{
			Start: bytes.Clone(level[from].start),
			End:   bytes.Clone(level[to-1].end),
		}
	}
	return out, nil
}
