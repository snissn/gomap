package tree

import (
	"bytes"
	"math"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

func commonPrefixLen(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// buildInternalRouteEntry decodes a verified B+Tree internal page whose
// children are all pager page IDs (ChildRefPage) into an immutable,
// key-agnostic, GC-friendly InternalRouteEntry. Returns nil with zero
// allocations for ineligible pages (leaf pages, leaf-log-ref internal pages,
// or empty pages).
func buildInternalRouteEntry(pageID uint64, n *node.Node) *pager.InternalRouteEntry {
	if n == nil || n.Type() != page.PageTypeInternal || n.InternalLeafLogRefsEnabled() {
		return nil
	}
	count := n.Count()
	if count == 0 {
		return nil
	}
	low, high, hasFence, err := n.InternalFenceBounds()
	if err != nil {
		return nil
	}

	firstKey, firstRef, err := n.GetInternalEntryRefView(0)
	if err != nil || firstRef.Kind != page.ChildRefPage {
		return nil
	}

	var prefixStack [512]byte
	var prefix []byte
	if len(firstKey) <= len(prefixStack) {
		prefix = prefixStack[:len(firstKey)]
		copy(prefix, firstKey)
	} else {
		prefix = make([]byte, len(firstKey))
		copy(prefix, firstKey)
	}

	totalKeyBytes := len(firstKey)
	for i := uint16(1); i < count; i++ {
		k, ref, err := n.GetInternalEntryRefView(i)
		if err != nil || ref.Kind != page.ChildRefPage {
			return nil
		}
		totalKeyBytes += len(k)
		if len(prefix) > 0 {
			prefix = prefix[:commonPrefixLen(prefix, k)]
		}
	}

	prefixLen := len(prefix)
	totalSuffixBytes := totalKeyBytes - int(count)*prefixLen
	if totalSuffixBytes < 0 || totalSuffixBytes > math.MaxUint16 {
		return nil
	}

	lowLen := 0
	highLen := 0
	if hasFence {
		lowLen = len(low)
		highLen = len(high)
	}

	blobLen := prefixLen + totalSuffixBytes + lowLen + highLen
	var (
		blob       []byte
		prefixCopy []byte
		suffixData []byte
		fenceLow   []byte
		fenceHigh  []byte
	)
	if blobLen > 0 {
		blob = make([]byte, blobLen)
		off := 0
		if prefixLen > 0 {
			prefixCopy = blob[off : off+prefixLen : off+prefixLen]
			copy(prefixCopy, prefix)
			off += prefixLen
		}
		if totalSuffixBytes > 0 {
			suffixData = blob[off : off+totalSuffixBytes : off+totalSuffixBytes]
			off += totalSuffixBytes
		}
		if lowLen > 0 {
			fenceLow = blob[off : off+lowLen : off+lowLen]
			copy(fenceLow, low)
			off += lowLen
		}
		if highLen > 0 {
			fenceHigh = blob[off : off+highLen : off+highLen]
			copy(fenceHigh, high)
		}
	}

	suffixEnds := make([]uint16, count)
	children := make([]uint64, count)

	pos := 0
	for i := uint16(0); i < count; i++ {
		k, ref, err := n.GetInternalEntryRefView(i)
		if err != nil || ref.Kind != page.ChildRefPage || len(k) < prefixLen {
			return nil
		}
		suffix := k[prefixLen:]
		if pos+len(suffix) > totalSuffixBytes {
			return nil
		}
		copy(suffixData[pos:], suffix)
		pos += len(suffix)
		suffixEnds[i] = uint16(pos)
		children[i] = ref.Page
	}

	return &pager.InternalRouteEntry{
		PageID:         pageID,
		Prefix:         prefixCopy,
		SuffixData:     suffixData,
		SuffixEnds:     suffixEnds,
		Children:       children,
		FenceLow:       fenceLow,
		FenceHigh:      fenceHigh,
		HasFenceBounds: hasFence,
	}
}

// searchInternalRoute performs a 100% key-agnostic binary search over the
// packed suffix table in entry, returning the child page ID matching
// Node.SearchInternalChildID for any arbitrary byte key.
func searchInternalRoute(entry *pager.InternalRouteEntry, key []byte) uint64 {
	children := entry.Children
	if len(children) == 1 {
		return children[0]
	}

	keySuffix := key
	if prefixLen := len(entry.Prefix); prefixLen > 0 {
		if len(key) < prefixLen {
			if bytes.Compare(entry.Prefix[:len(key)], key) < 0 {
				return children[len(children)-1]
			}
			return children[0]
		}
		cmp := bytes.Compare(entry.Prefix, key[:prefixLen])
		if cmp != 0 {
			if cmp < 0 {
				return children[len(children)-1]
			}
			return children[0]
		}
		keySuffix = key[prefixLen:]
	}

	suffixData := entry.SuffixData
	suffixEnds := entry.SuffixEnds
	lo, hi := 0, len(suffixEnds)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		start := 0
		if mid > 0 {
			start = int(suffixEnds[mid-1])
		}
		end := int(suffixEnds[mid])
		if bytes.Compare(suffixData[start:end], keySuffix) <= 0 {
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

func (t *Tree) lookupCachedInternalChild(pageID uint64, key []byte, depth int, verifyAlways bool) (childID uint64, hit bool, outOfBounds bool) {
	if t.pager == nil || verifyAlways {
		return 0, false, false
	}
	if t.pageNamespace != 0 && pageID < t.pageNamespace+2 {
		return 0, false, false
	}
	if t.pageLimit != 0 && (pageID < 2 || pageID >= t.pageLimit) {
		return 0, false, false
	}
	mappingID := pageID
	if t.primaryLocal {
		mappingID -= page.PrimaryBankNamespace
	}
	route := t.pager.GetInternalRoute(mappingID)
	if route == nil {
		return 0, false, false
	}
	if depth == 0 && route.HasFenceBounds {
		if len(route.FenceLow) > 0 && bytes.Compare(key, route.FenceLow) < 0 {
			return 0, true, true
		}
		if len(route.FenceHigh) > 0 && bytes.Compare(key, route.FenceHigh) >= 0 {
			return 0, true, true
		}
	}
	return searchInternalRoute(route, key), true, false
}

func (t *Tree) cacheInternalRouteAndSearch(pageID uint64, n *node.Node, key []byte, verifyAlways bool) (childID uint64, ok bool) {
	if t.pager == nil || verifyAlways {
		return 0, false
	}
	mappingID := pageID
	if t.primaryLocal {
		mappingID -= page.PrimaryBankNamespace
	}
	if !t.pager.ShouldCacheInternalRoute(mappingID) {
		return 0, false
	}
	route := buildInternalRouteEntry(mappingID, n)
	if route == nil {
		return 0, false
	}
	t.pager.PutInternalRoute(mappingID, route)
	return searchInternalRoute(route, key), true
}
