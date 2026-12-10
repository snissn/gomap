package tree

import (
	"encoding/binary"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/pager"
)

// buildInternalRouteEntry decodes a verified immutable internal page into a
// flat routing entry for lock-free B+Tree descent. Currently it caches pages
// whose separator keys are all fixed 8-byte big-endian keys and whose children
// are all page IDs (ChildRefPage). Non-matching pages return nil and fall back
// cleanly to node.SearchInternalChildID.
func buildInternalRouteEntry(pageID uint64, n *node.Node) *pager.InternalRouteEntry {
	if n == nil || n.InternalLeafLogRefsEnabled() {
		return nil
	}
	count := int(n.Count())
	if count == 0 {
		return nil
	}
	low, high, hasFence, err := n.InternalFenceBounds()
	if err != nil {
		return nil
	}
	// Verify eligibility before allocating routing slices so non-8-byte
	// internal pages incur zero heap allocations.
	for i := 0; i < count; i++ {
		k, _, err := n.GetInternalEntryView(uint16(i))
		if err != nil || len(k) != 8 {
			return nil
		}
	}
	keys := make([]uint64, count)
	children := make([]uint64, count)
	for i := 0; i < count; i++ {
		k, childID, err := n.GetInternalEntryView(uint16(i))
		if err != nil || len(k) != 8 {
			return nil
		}
		keys[i] = binary.BigEndian.Uint64(k)
		children[i] = childID
	}
	entry := &pager.InternalRouteEntry{
		PageID:   pageID,
		KeysBE8:  keys,
		Children: children,
		HasFence: hasFence,
	}
	if hasFence {
		if len(low) > 0 {
			entry.FenceLow = append([]byte(nil), low...)
		}
		if len(high) > 0 {
			entry.FenceHigh = append([]byte(nil), high...)
		}
	}
	return entry
}

// searchInternalRouteBE8 finds the child page ID for target in a sorted slice
// of 8-byte big-endian separator keys, matching Node.SearchInternalChildID:
// largest index i with keys[i] <= target, or children[0] if target < keys[0].
func searchInternalRouteBE8(keys []uint64, children []uint64, target uint64) uint64 {
	lo, hi := 0, len(keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[mid] <= target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return children[0]
	}
	return children[lo-1]
}
