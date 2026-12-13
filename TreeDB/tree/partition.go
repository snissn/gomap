package tree

import (
	"bytes"
	"errors"

	"github.com/snissn/gomap/TreeDB/node"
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

type partitionSpan struct {
	start    []byte // nil means unbounded below (-inf)
	end      []byte // nil means unbounded above (+inf)
	node     node.Node
	hasNode  bool
	loIdx    int // inclusive child index in node (valid when hasNode)
	hiIdx    int // exclusive child index in node (valid when hasNode)
	childRef page.ChildRef
	isLeaf   bool
}

func (s *partitionSpan) units() int {
	if s.hasNode {
		return s.hiIdx - s.loIdx
	}
	return 1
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

// internalChildIndexRange finds the half-open child index range [loIdx, hiIdx)
// of internal node n whose key intervals overlap [start, end). It uses O(log N)
// binary search and decodes at most one separator key instead of materializing
// all entries of the internal page.
func internalChildIndexRange(n *node.Node, start, end []byte) (loIdx, hiIdx int, err error) {
	count := int(n.Count())
	if count == 0 {
		return 0, 0, nil
	}
	if count == 1 {
		return 0, 1, nil
	}
	loIdx = 0
	if len(start) > 0 {
		idx, _ := n.SearchInternal(start)
		loIdx = int(idx)
	}
	hiIdx = count
	if len(end) > 0 {
		idx, _ := n.SearchInternal(end)
		if idx == 0 {
			hiIdx = 1
		} else {
			sep, _, entryErr := n.GetInternalEntryRefView(idx)
			if entryErr != nil {
				return 0, 0, entryErr
			}
			if bytes.Compare(sep, end) >= 0 {
				hiIdx = int(idx)
			} else {
				hiIdx = int(idx) + 1
			}
		}
	}
	if loIdx >= hiIdx {
		return 0, 0, nil
	}
	return loIdx, hiIdx, nil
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

	rootLo, rootHi, err := internalChildIndexRange(&rootNode, normStart, normEnd)
	if err != nil {
		return nil, err
	}
	if rootHi <= rootLo {
		return nil, nil
	}

	visited := make(map[uint64]struct{}, 16)
	visited[t.rootPageID] = struct{}{}
	internalPagesRead := 1

	frontier := []partitionSpan{{
		start:    normStart,
		end:      normEnd,
		node:     rootNode,
		hasNode:  true,
		loIdx:    rootLo,
		hiIdx:    rootHi,
		childRef: page.PageChildRef(t.rootPageID),
	}}
	totalUnits := rootHi - rootLo

	// Expand BFS levels only while the frontier has fewer child slots than
	// maxPartitions. Because totalUnits < maxPartitions on every expanded level,
	// we only ever inspect at most maxPartitions-1 child internal pages per
	// level, and we never decode all separator keys of the final level's nodes.
	for depth := 1; depth < maxPartitionBFSDepth && totalUnits < maxPartitions && internalPagesRead < maxPartitionInternalPages; depth++ {
		nextFrontier := make([]partitionSpan, 0, totalUnits)
		nextTotal := 0
		expandedAny := false

		for i := 0; i < len(frontier); i++ {
			sp := &frontier[i]
			if !sp.hasNode || sp.isLeaf {
				nextFrontier = append(nextFrontier, *sp)
				nextTotal += sp.units()
				continue
			}

			spanLen := sp.hiIdx - sp.loIdx
			// Decode only the active [loIdx, hiIdx) slice of this internal node
			// (total across the entire level is < maxPartitions).
			seps := make([][]byte, spanLen)
			refs := make([]page.ChildRef, spanLen)
			for off := 0; off < spanLen; off++ {
				idx := sp.loIdx + off
				keyView, childRef, entryErr := sp.node.GetInternalEntryRefView(uint16(idx))
				if entryErr != nil {
					return nil, entryErr
				}
				if idx > 0 {
					seps[off] = bytes.Clone(keyView)
				}
				refs[off] = childRef
			}

			for off := 0; off < spanLen; off++ {
				idx := sp.loIdx + off
				var childLow []byte
				if idx == 0 {
					childLow = sp.start
				} else {
					childLow = seps[off]
				}
				var childHigh []byte
				if off+1 < spanLen {
					childHigh = seps[off+1]
				} else if sp.hiIdx < int(sp.node.Count()) {
					nextKey, _, entryErr := sp.node.GetInternalEntryRefView(uint16(sp.hiIdx))
					if entryErr != nil {
						return nil, entryErr
					}
					childHigh = bytes.Clone(nextKey)
				} else {
					childHigh = sp.end
				}

				lo := maxLowerBound(childLow, sp.start)
				hi := minUpperBound(childHigh, sp.end)
				if isEmptyKeyInterval(lo, hi) {
					continue
				}

				ref := refs[off]
				if ref.Kind != page.ChildRefPage || ref.Page == 0 || internalPagesRead >= maxPartitionInternalPages {
					nextFrontier = append(nextFrontier, partitionSpan{
						start:    lo,
						end:      hi,
						childRef: ref,
						isLeaf:   true,
					})
					nextTotal++
					continue
				}
				if _, seen := visited[ref.Page]; seen {
					nextFrontier = append(nextFrontier, partitionSpan{
						start:    lo,
						end:      hi,
						childRef: ref,
						isLeaf:   true,
					})
					nextTotal++
					continue
				}

				childNode, loadErr := t.loadNodeView(ref.Page, verifyAlways)
				if loadErr != nil {
					return nil, loadErr
				}
				switch childNode.Type() {
				case page.PageTypeLeaf, page.PageTypePrimaryDirectory:
					nextFrontier = append(nextFrontier, partitionSpan{
						start:    lo,
						end:      hi,
						childRef: ref,
						isLeaf:   true,
					})
					nextTotal++
					continue
				case page.PageTypeInternal:
					// Expand lazily via [cLo, cHi) without decoding all entries.
				default:
					return nil, errors.New("invalid page type")
				}

				visited[ref.Page] = struct{}{}
				internalPagesRead++
				if childNode.Count() == 0 {
					nextFrontier = append(nextFrontier, partitionSpan{
						start:    lo,
						end:      hi,
						childRef: ref,
						isLeaf:   true,
					})
					nextTotal++
					continue
				}

				cLo, cHi, rangeErr := internalChildIndexRange(&childNode, lo, hi)
				if rangeErr != nil {
					return nil, rangeErr
				}
				if cHi <= cLo {
					continue
				}
				expandedAny = true
				nextFrontier = append(nextFrontier, partitionSpan{
					start:    lo,
					end:      hi,
					node:     childNode,
					hasNode:  true,
					loIdx:    cLo,
					hiIdx:    cHi,
					childRef: ref,
				})
				nextTotal += cHi - cLo
			}
		}

		frontier = nextFrontier
		totalUnits = nextTotal
		if !expandedAny || len(frontier) == 0 || totalUnits == 0 {
			break
		}
	}

	if len(frontier) == 0 || totalUnits == 0 {
		return nil, nil
	}

	numParts := totalUnits
	if numParts > maxPartitions {
		numParts = maxPartitions
	}
	if numParts <= 1 {
		return []KeyRange{{Start: normStart, End: normEnd}}, nil
	}

	out := make([]KeyRange, 0, numParts)
	prev := normStart
	fIdx := 0
	fStartUnit := 0

	for g := 1; g < numParts; g++ {
		targetUnit := (g * totalUnits) / numParts
		for fIdx < len(frontier) {
			u := frontier[fIdx].units()
			if targetUnit < fStartUnit+u {
				break
			}
			fStartUnit += u
			fIdx++
		}
		if fIdx >= len(frontier) {
			break
		}
		sp := &frontier[fIdx]
		local := targetUnit - fStartUnit
		var splitKey []byte
		if local == 0 {
			splitKey = bytes.Clone(sp.start)
		} else {
			childIdx := sp.loIdx + local
			keyView, _, entryErr := sp.node.GetInternalEntryRefView(uint16(childIdx))
			if entryErr != nil {
				return nil, entryErr
			}
			clamped := maxLowerBound(keyView, sp.start)
			clamped = minUpperBound(clamped, sp.end)
			splitKey = bytes.Clone(clamped)
		}
		if isEmptyKeyInterval(prev, splitKey) {
			continue
		}
		out = append(out, KeyRange{Start: prev, End: splitKey})
		prev = splitKey
	}

	if len(out) == 0 || !isEmptyKeyInterval(prev, normEnd) {
		out = append(out, KeyRange{Start: prev, End: normEnd})
	}
	return out, nil
}
