package tree

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

type CursorItem struct {
	PageID uint64
	Ref    page.ChildRef
	Node   node.Node
	Route  *pager.InternalRouteEntry
	Index  int
}

// searchInternalRouteIndex performs a 100% key-agnostic binary search over the
// packed suffix table in entry, returning the child index matching
// Node.SearchInternal(key) for any arbitrary byte key.
func searchInternalRouteIndex(entry *pager.InternalRouteEntry, key []byte) int {
	children := entry.Children
	if len(children) <= 1 {
		return 0
	}

	keySuffix := key
	if prefixLen := len(entry.Prefix); prefixLen > 0 {
		if len(key) < prefixLen {
			if bytes.Compare(entry.Prefix[:len(key)], key) < 0 {
				return len(children) - 1
			}
			return 0
		}
		cmp := bytes.Compare(entry.Prefix, key[:prefixLen])
		if cmp != 0 {
			if cmp < 0 {
				return len(children) - 1
			}
			return 0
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
		return 0
	}
	return lo - 1
}

var iteratorPool = sync.Pool{
	New: func() any {
		return &Iterator{}
	},
}

const (
	// Drop unusually large iterator scratch/state buffers instead of returning
	// them to the pool. This keeps long-tail scans from inflating steady-state
	// pool footprint.
	iteratorPoolMaxStackCap     = 128
	iteratorPoolMaxPrefetchCap  = 32
	iteratorPoolMaxScratchBytes = 256 << 10 // 256 KiB
)

type iteratorReusableBuffers struct {
	stack              []CursorItem
	prefetchPtrs       []page.ValuePtr
	prefetchKeys       [][]byte
	prefetchKeysArena  []byte
	prefetchVals       [][]byte
	prefetchKeyScratch []byte
	ptrScratch         []byte
	leafRefScratch     []byte
	nodeKeyScratch     []byte
	keyScratch         []byte
}

func retainSliceCap[T any](s []T, maxCap int) []T {
	if cap(s) == 0 || cap(s) > maxCap {
		return nil
	}
	full := s[:cap(s)]
	clear(full)
	return full[:0]
}

// IteratorMode controls value materialization behavior while scanning.
type IteratorMode uint8

const (
	// IteratorModeFull resolves inline and pointer-backed values on demand.
	IteratorModeFull IteratorMode = iota
	// IteratorModeKeysOnly skips value materialization entirely.
	IteratorModeKeysOnly
	// IteratorModePointerProjection keeps pointer metadata visible via UnsafeEntry
	// but skips pointer payload decoding.
	IteratorModePointerProjection
)

// IteratorOptions configures scan-time value materialization behavior.
type IteratorOptions struct {
	Mode IteratorMode
	// IncludeTombstones keeps tombstone rows visible to iteration callers.
	// Default false preserves user-facing behavior (tombstones hidden).
	IncludeTombstones bool
}

const (
	iteratorLeafPrefixCompressedFlag uint16 = 0x8000
	iteratorLeafColumnarFlag         uint16 = 0x4000
	iteratorLeafPrefixV2Flag         uint16 = 0x2000
	iteratorLeafPackedValuePtrFlag   uint16 = 0x1000
	iteratorLeafEntryRevisionFlag    uint16 = 0x0040
	iteratorLeafRestartInterval             = 16
)

type combinedLeafKeyState struct {
	valid bool

	ref          page.ChildRef
	data         []byte
	count        uint16
	valDirStart  int
	flagsStart   int
	prefixStart  int
	headerEnd    int
	keysBlobBase int
	packedPtr    bool
	keyInScratch bool

	keyScratch   []byte
	fixedScratch bool
	key          []byte
	flags        byte
	index        uint16
	keyValid     bool
	keyStart     int
	keyEnd       int
}

func getUint16LE(b []byte) uint16 {
	return uint16(b[0]) | uint16(b[1])<<8
}

func getUint16LEAt(b []byte, off int) uint16 {
	_ = b[off+1]
	return uint16(b[off]) | uint16(b[off+1])<<8
}

func (s *combinedLeafKeyState) resetPage() {
	s.valid = false
	s.ref = page.ChildRef{}
	s.data = nil
	s.count = 0
	s.valDirStart = 0
	s.flagsStart = 0
	s.prefixStart = 0
	s.headerEnd = 0
	s.keysBlobBase = 0
	s.packedPtr = false
	s.keyInScratch = false
	s.key = nil
	s.flags = 0
	s.index = 0
	s.keyValid = false
	s.keyStart = 0
	s.keyEnd = 0
}

func sameChildRef(a, b page.ChildRef) bool {
	if a.Kind != b.Kind {
		return false
	}
	if a.Kind == page.ChildRefPage {
		return a.Page == b.Page
	}
	return a.Log.FileID == b.Log.FileID && a.Log.Offset == b.Log.Offset && a.Log.SubIndex == b.Log.SubIndex
}

func (s *combinedLeafKeyState) init(ref page.ChildRef, n *node.Node) (bool, error) {
	if s.valid && sameChildRef(s.ref, ref) {
		return true, nil
	}

	s.resetPage()

	if n.Type() != page.PageTypeLeaf {
		return false, nil
	}

	data := n.Data()
	if len(data) < node.NodeHeaderSize {
		return false, node.ErrCorruptedNode
	}
	rawFlags := getUint16LE(data[12:14])
	required := iteratorLeafPrefixCompressedFlag | iteratorLeafColumnarFlag | iteratorLeafPrefixV2Flag
	if rawFlags&required != required {
		return false, nil
	}

	count := n.Count()
	valDirStart := node.NodeHeaderSize + int(count)*node.DirectoryEntrySize
	flagsStart := valDirStart + int(count)*node.DirectoryEntrySize
	prefixStart := flagsStart + int(count)
	headerEnd := prefixStart + int(count)*node.DirectoryEntrySize
	if rawFlags&iteratorLeafEntryRevisionFlag != 0 {
		headerEnd += int(count) * page.EntryRevisionSize
	}
	if headerEnd > len(data) {
		return false, node.ErrCorruptedNode
	}

	keysBlobBase := len(data)
	if count > 0 {
		firstKeyOff := node.NodeHeaderSize
		if firstKeyOff+2 > len(data) {
			return false, node.ErrCorruptedNode
		}
		keysBlobBase = int(getUint16LEAt(data, firstKeyOff))
		if keysBlobBase < headerEnd || keysBlobBase > len(data) {
			return false, node.ErrCorruptedNode
		}
	}

	s.valid = true
	s.ref = ref
	s.data = data
	s.count = count
	s.valDirStart = valDirStart
	s.flagsStart = flagsStart
	s.prefixStart = prefixStart
	s.headerEnd = headerEnd
	s.keysBlobBase = keysBlobBase
	s.packedPtr = rawFlags&iteratorLeafPackedValuePtrFlag != 0
	return true, nil
}

func (s *combinedLeafKeyState) ensureScratch(size int) []byte {
	if size == 0 {
		return []byte{}
	}
	if cap(s.keyScratch) < size {
		if s.fixedScratch {
			return nil
		}
		s.keyScratch = make([]byte, size)
	}
	s.keyScratch = s.keyScratch[:size]
	return s.keyScratch
}

func (s *combinedLeafKeyState) setKey(index uint16, key []byte, flags byte, keyStart int, keyEnd int, inScratch bool) {
	s.index = index
	s.key = key
	s.flags = flags
	s.keyValid = true
	s.keyStart = keyStart
	s.keyEnd = keyEnd
	s.keyInScratch = inScratch
}

func (s *combinedLeafKeyState) inlineValueAt(index uint16) ([]byte, error) {
	data := s.data
	valStartOff := s.valDirStart + int(index)*2
	valStart := int(getUint16LEAt(data, valStartOff))
	valEnd := s.keysBlobBase
	if index+1 < s.count {
		valEnd = int(getUint16LEAt(data, valStartOff+2))
	}
	if valStart < s.headerEnd || valEnd < valStart || valEnd > s.keysBlobBase {
		return nil, node.ErrCorruptedNode
	}
	return data[valStart:valEnd], nil
}

func (s *combinedLeafKeyState) pointerAt(index uint16) (page.ValuePtr, error) {
	data := s.data
	valStartOff := s.valDirStart + int(index)*2
	valStart := int(getUint16LEAt(data, valStartOff))
	valEnd := s.keysBlobBase
	if index+1 < s.count {
		valEnd = int(getUint16LEAt(data, valStartOff+2))
	}
	if valStart < s.headerEnd || valEnd < valStart || valEnd > s.keysBlobBase {
		return page.ValuePtr{}, node.ErrCorruptedNode
	}
	if s.packedPtr {
		if valEnd-valStart != page.PackedValuePtrSize {
			return page.ValuePtr{}, node.ErrCorruptedNode
		}
		return page.DecodePackedValuePtr(data[valStart : valStart+page.PackedValuePtrSize]), nil
	}
	if valEnd-valStart != page.ValuePtrSize {
		return page.ValuePtr{}, node.ErrCorruptedNode
	}
	return page.DecodeValuePtr(data[valStart : valStart+page.ValuePtrSize]), nil
}

func (s *combinedLeafKeyState) keyMetaAt(index uint16) (prefixLen int, keyStart int, keyEnd int, suffix []byte, flags byte, err error) {
	if !s.valid || index >= s.count {
		return 0, 0, 0, nil, 0, node.ErrCorruptedNode
	}
	data := s.data

	keyOff := node.NodeHeaderSize + int(index)*2
	keyStart = int(getUint16LEAt(data, keyOff))
	keyEnd = len(data)
	if index+1 < s.count {
		keyEnd = int(getUint16LEAt(data, keyOff+2))
	}
	if keyStart < s.keysBlobBase || keyEnd < keyStart || keyEnd > len(data) {
		return 0, 0, 0, nil, 0, node.ErrCorruptedNode
	}

	flags = data[s.flagsStart+int(index)]
	prefixLen = int(getUint16LEAt(data, s.prefixStart+int(index)*2))
	if prefixLen > len(data) {
		return 0, 0, 0, nil, 0, node.ErrCorruptedNode
	}
	return prefixLen, keyStart, keyEnd, data[keyStart:keyEnd], flags, nil
}

func (s *combinedLeafKeyState) keyFlagsAt(index uint16) (key []byte, flags byte, err error) {
	if !s.valid || index >= s.count {
		return nil, 0, node.ErrCorruptedNode
	}
	if s.keyValid {
		if s.index == index {
			return s.key, s.flags, nil
		}
		if s.index+1 == index {
			return s.advanceOne(index)
		}
	}
	return s.rebuildAt(index)
}

func (s *combinedLeafKeyState) advanceOne(index uint16) (key []byte, flags byte, err error) {
	data := s.data
	flags = data[s.flagsStart+int(index)]
	prefixLen := int(getUint16LEAt(data, s.prefixStart+int(index)*2))
	if prefixLen > len(s.key) {
		return nil, 0, node.ErrCorruptedNode
	}

	keyStart := s.keyEnd
	keyEnd := len(data)
	if index+1 < s.count {
		keyEnd = int(getUint16LEAt(data, node.NodeHeaderSize+int(index+1)*2))
	}
	if keyStart < s.keysBlobBase || keyEnd < keyStart || keyEnd > len(data) {
		return nil, 0, node.ErrCorruptedNode
	}
	suffix := data[keyStart:keyEnd]

	if index&(iteratorLeafRestartInterval-1) == 0 {
		if prefixLen != 0 {
			return nil, 0, node.ErrCorruptedNode
		}
		s.setKey(index, suffix, flags, keyStart, keyEnd, false)
		return suffix, flags, nil
	}
	if prefixLen == 0 {
		s.setKey(index, suffix, flags, keyStart, keyEnd, false)
		return suffix, flags, nil
	}
	totalLen := prefixLen + len(suffix)
	if s.keyInScratch && cap(s.keyScratch) >= totalLen {
		cur := s.keyScratch[:totalLen]
		copy(cur[prefixLen:], suffix)
		s.keyScratch = cur
		s.setKey(index, cur, flags, keyStart, keyEnd, true)
		return cur, flags, nil
	}
	prevKey := s.key
	cur := s.ensureScratch(totalLen)
	if len(cur) != totalLen {
		return nil, 0, node.ErrCorruptedNode
	}
	copy(cur, prevKey[:prefixLen])
	copy(cur[prefixLen:], suffix)
	s.setKey(index, cur, flags, keyStart, keyEnd, true)
	return cur, flags, nil
}

func (s *combinedLeafKeyState) rebuildAt(index uint16) (key []byte, flags byte, err error) {
	restart := index - (index & (iteratorLeafRestartInterval - 1))
	prefixLen, keyStart, keyEnd, suffix, flags, err := s.keyMetaAt(restart)
	if err != nil {
		return nil, 0, err
	}
	if prefixLen != 0 {
		return nil, 0, node.ErrCorruptedNode
	}
	key = suffix
	if restart == index {
		s.setKey(index, key, flags, keyStart, keyEnd, false)
		return key, flags, nil
	}

	prev := key
	prevInScratch := false
	prevStart := keyStart
	prevEnd := keyEnd
	for i := restart + 1; i <= index; i++ {
		prefixLen, keyStart, keyEnd, suffix, flags, err = s.keyMetaAt(i)
		if err != nil {
			return nil, 0, err
		}
		if prefixLen > len(prev) {
			return nil, 0, node.ErrCorruptedNode
		}
		if prefixLen == 0 {
			key = suffix
			prev = key
			prevInScratch = false
			prevStart = keyStart
			prevEnd = keyEnd
			continue
		}
		totalLen := prefixLen + len(suffix)
		if prevInScratch && cap(s.keyScratch) >= totalLen {
			cur := s.keyScratch[:totalLen]
			copy(cur[prefixLen:], suffix)
			s.keyScratch = cur
			key = cur
			prev = key
			prevInScratch = true
			prevStart = keyStart
			prevEnd = keyEnd
			continue
		}
		cur := s.ensureScratch(totalLen)
		if len(cur) != totalLen {
			return nil, 0, node.ErrCorruptedNode
		}
		copy(cur, prev[:prefixLen])
		copy(cur[prefixLen:], suffix)
		key = cur
		prev = key
		prevInScratch = true
		prevStart = keyStart
		prevEnd = keyEnd
	}
	s.setKey(index, key, flags, prevStart, prevEnd, prevInScratch)
	return key, flags, nil
}

type Iterator struct {
	owned               bool
	nodeKeyScratch      []byte
	ownedStack          []CursorItem
	boundedLeafReader   func(page.LeafLogPtr, []byte) ([]byte, error)
	tree                *Tree
	stack               []CursorItem
	stackBuf            [16]CursorItem
	leafState           combinedLeafKeyState
	internalChildCursor node.InternalChildCursor
	start               []byte
	end                 []byte
	valid               bool
	err                 error
	currKey             []byte
	currVal             []byte
	currPtr             page.ValuePtr
	flags               byte
	valOK               bool
	ptrOK               bool
	ptrScratch          []byte
	leafRefScratch      []byte
	leafSession         LeafLogReadAheadSession
	vlogAppender        vlogUnsafeAppender
	vlogBatcher         vlogUnsafeBatchAppender
	vlogKeyReader       vlogUnsafeKeyReader
	vlogKeyAppender     vlogUnsafeKeyAppender
	vlogKeyBatcher      vlogUnsafeKeyBatchAppender

	prefetchRef        page.ChildRef
	prefetchStart      int
	prefetchLen        int
	prefetchStep       int
	prefetchPtrs       []page.ValuePtr
	prefetchKeys       [][]byte
	prefetchKeysArena  []byte
	prefetchVals       [][]byte
	prefetchKeyScratch []byte
	prefetchArmed      bool
	leafEndBound       int
	leafSamePageSteps  int
	mode               IteratorMode
	includeTombstones  bool
	reverse            bool
	emptyDomain        bool
	verifyAlways       bool
}

const (
	iteratorPointerBatchMax = 2
	// When iteration reaches a grouped value-log record, prefetch a larger
	// same-record run so checksum-verified scans validate the record once for the
	// operation-local batch instead of once per small pair. Non-grouped or large
	// records stay on the conservative two-value lookahead path to avoid broad
	// read-ahead memory growth for callers that may stop early.
	iteratorGroupedRecordBatchMax        = 32
	iteratorGroupedRecordPrefetchMaxHint = 1 << 20 // 1 MiB record-length hint
)

func iteratorGroupedRecordPrefetchEligible(ptr page.ValuePtr) bool {
	if !page.ValuePtrIsGrouped(ptr) {
		return false
	}
	recordLen := page.ValuePtrRecordLength(ptr)
	return recordLen > 0 && recordLen <= iteratorGroupedRecordPrefetchMaxHint
}

func iteratorSamePrefetchGroupedRecord(first, ptr page.ValuePtr) bool {
	if !iteratorGroupedRecordPrefetchEligible(first) || !page.ValuePtrIsGrouped(ptr) {
		return false
	}
	return ptr.FileID == first.FileID &&
		ptr.Offset == first.Offset &&
		page.ValuePtrRecordLength(ptr) == page.ValuePtrRecordLength(first)
}

func (t *Tree) Iterator(start, end []byte) iterator.UnsafeIterator {
	return t.IteratorWithOptions(start, end, IteratorOptions{})
}

func normalizeIteratorMode(mode IteratorMode) IteratorMode {
	switch mode {
	case IteratorModeKeysOnly, IteratorModePointerProjection:
		return mode
	default:
		return IteratorModeFull
	}
}

func (it *Iterator) trimReusableBuffers() iteratorReusableBuffers {
	buf := iteratorReusableBuffers{}
	if cap(it.stack) > len(it.stackBuf) {
		buf.stack = retainSliceCap(it.stack, iteratorPoolMaxStackCap)
	}
	buf.prefetchPtrs = retainSliceCap(it.prefetchPtrs, iteratorPoolMaxPrefetchCap)
	buf.prefetchKeys = retainSliceCap(it.prefetchKeys, iteratorPoolMaxPrefetchCap)
	buf.prefetchKeysArena = retainSliceCap(it.prefetchKeysArena, iteratorPoolMaxScratchBytes)
	buf.prefetchVals = retainSliceCap(it.prefetchVals, iteratorPoolMaxPrefetchCap)
	buf.prefetchKeyScratch = retainSliceCap(it.prefetchKeyScratch, iteratorPoolMaxScratchBytes)
	buf.ptrScratch = retainSliceCap(it.ptrScratch, iteratorPoolMaxScratchBytes)
	buf.leafRefScratch = retainSliceCap(it.leafRefScratch, page.PageSize)
	buf.nodeKeyScratch = retainSliceCap(it.nodeKeyScratch, iteratorPoolMaxScratchBytes)
	buf.keyScratch = retainSliceCap(it.leafState.keyScratch, iteratorPoolMaxScratchBytes)
	return buf
}

func (it *Iterator) installReusableBuffers(buf iteratorReusableBuffers) {
	if cap(buf.stack) > 0 {
		it.stack = buf.stack[:0]
	} else {
		it.stack = it.stackBuf[:0]
	}
	it.prefetchPtrs = buf.prefetchPtrs[:0]
	it.prefetchKeys = buf.prefetchKeys[:0]
	it.prefetchKeysArena = buf.prefetchKeysArena[:0]
	it.prefetchVals = buf.prefetchVals[:0]
	it.prefetchKeyScratch = buf.prefetchKeyScratch[:0]
	it.ptrScratch = buf.ptrScratch[:0]
	it.leafRefScratch = buf.leafRefScratch[:0]
	it.nodeKeyScratch = buf.nodeKeyScratch[:0]
	it.leafState.keyScratch = buf.keyScratch[:0]
}

func (t *Tree) acquireIterator(start, end []byte, mode IteratorMode, includeTombstones bool, reverse bool) *Iterator {
	it := iteratorPool.Get().(*Iterator)
	it.tree = t
	it.start = start
	it.end = end
	it.mode = mode
	it.includeTombstones = includeTombstones
	it.reverse = reverse
	it.emptyDomain = start != nil && end != nil && compareTreeKey(start, end) >= 0
	it.verifyAlways = t.pager != nil && t.pager.VerifyOnRead()
	it.vlogAppender = t.vlogAppender
	it.vlogBatcher = t.vlogBatcher
	it.vlogKeyReader = t.vlogKeyReader
	it.vlogKeyAppender = t.vlogKeyAppender
	it.vlogKeyBatcher = t.vlogKeyBatcher
	it.leafEndBound = -1
	it.leafSamePageSteps = 0
	if cap(it.stack) == 0 {
		it.stack = it.stackBuf[:0]
	} else {
		it.stack = it.stack[:0]
	}
	return it
}

// IteratorWithOptions returns a forward iterator over [start, end) using the
// provided value materialization mode.
func (t *Tree) IteratorWithOptions(start, end []byte, opts IteratorOptions) iterator.UnsafeIterator {
	mode := normalizeIteratorMode(opts.Mode)
	if start != nil && end != nil && compareTreeKey(start, end) >= 0 {
		return t.acquireIterator(start, end, mode, opts.IncludeTombstones, false)
	}
	it := t.acquireIterator(start, end, mode, opts.IncludeTombstones, false)
	if p, err := t.initPrimaryIterator(nil, it, start, end, opts, false, nil, nil, false); p != nil || err != nil {
		if err != nil {
			it.err = err
			return it
		}
		return p
	}
	it.Seek(start)
	if start == nil {
		it.prefetchArmed = true
	}
	return it
}

func (t *Tree) ReverseIterator(start, end []byte) iterator.UnsafeIterator {
	return t.ReverseIteratorWithOptions(start, end, IteratorOptions{})
}

// ReverseIteratorWithOptions returns a reverse iterator over [start, end)
// using the provided value materialization mode.
func (t *Tree) ReverseIteratorWithOptions(start, end []byte, opts IteratorOptions) iterator.UnsafeIterator {
	mode := normalizeIteratorMode(opts.Mode)
	if start != nil && end != nil && compareTreeKey(start, end) >= 0 {
		return t.acquireIterator(start, end, mode, opts.IncludeTombstones, true)
	}
	it := t.acquireIterator(start, end, mode, opts.IncludeTombstones, true)
	if p, err := t.initPrimaryIterator(nil, it, start, end, opts, true, nil, nil, false); p != nil || err != nil {
		if err != nil {
			it.err = err
			return it
		}
		return p
	}
	it.Seek(nil)

	// Check Start bound
	if it.valid && it.start != nil && compareTreeKey(it.currKey, it.start) < 0 {
		it.valid = false
	}
	if end == nil {
		it.prefetchArmed = true
	}

	return it
}

func (it *Iterator) lookupInternalRoute(ref page.ChildRef) *pager.InternalRouteEntry {
	if it.owned || it.verifyAlways || it.tree == nil || it.tree.pager == nil || ref.Kind != page.ChildRefPage {
		return nil
	}
	t := it.tree
	pageID := ref.Page
	if t.pageNamespace != 0 && pageID < t.pageNamespace+2 {
		return nil
	}
	if t.pageLimit != 0 && (pageID < 2 || pageID >= t.pageLimit) {
		return nil
	}
	mappingID := pageID
	if t.primaryLocal {
		mappingID -= page.PrimaryBankNamespace
	}
	route := t.pager.GetInternalRoute(mappingID)
	if route == nil || len(route.Children) == 0 {
		return nil
	}
	return route
}

func (it *Iterator) cacheInternalRoute(ref page.ChildRef, n *node.Node) {
	if it.owned || it.verifyAlways || it.tree == nil || it.tree.pager == nil || ref.Kind != page.ChildRefPage {
		return
	}
	mappingID := ref.Page
	if it.tree.primaryLocal {
		mappingID -= page.PrimaryBankNamespace
	}
	if !it.tree.pager.ShouldCacheInternalRoute(mappingID) {
		return
	}
	route := buildInternalRouteEntry(mappingID, n)
	if route == nil {
		return
	}
	it.tree.pager.PutInternalRoute(mappingID, route)
}

func (it *Iterator) seekRightMost() {
	it.resetStack()
	it.resetPointerPrefetch()
	it.prefetchArmed = false
	it.leafState.resetPage()
	it.internalChildCursor.Reset()
	it.leafEndBound = -1
	it.leafSamePageSteps = 0
	it.valid = false
	it.err = nil
	currRef := page.PageChildRef(it.tree.rootPageID)

	for {
		if route := it.lookupInternalRoute(currRef); route != nil {
			if len(it.stack) >= maxTraversalDepth {
				it.err = errors.New("tree traversal depth exceeded")
				return
			}
			index := len(route.Children) - 1
			it.stack = append(it.stack, CursorItem{PageID: currRef.Page, Ref: currRef, Route: route, Index: index})
			currRef = page.PageChildRef(route.Children[index])
			continue
		}
		n, err := it.loadNodeRef(currRef)
		if err != nil {
			it.err = err
			return
		}

		if n.Count() == 0 {
			it.valid = false
			return
		}

		index := int(n.Count() - 1)
		it.stack = append(it.stack, CursorItem{PageID: currRef.Page, Ref: currRef, Node: n, Index: index})

		if n.Type() == page.PageTypeLeaf {
			it.loadCurrent()
			return
		} else if n.Type() == page.PageTypeInternal {
			it.cacheInternalRoute(currRef, &n)
			childRef, err := n.GetInternalChildRef(uint16(index))
			if err != nil {
				it.err = err
				return
			}
			currRef = childRef
		} else {
			it.err = page.ErrInvalidPageType
			return
		}
	}
}

func (it *Iterator) seek(key []byte) {
	it.resetStack()
	it.resetPointerPrefetch()
	it.prefetchArmed = false
	it.leafState.resetPage()
	it.internalChildCursor.Reset()
	it.leafEndBound = -1
	it.leafSamePageSteps = 0
	it.valid = false
	it.err = nil
	it.currKey = nil
	it.currVal = nil
	it.currPtr = page.ValuePtr{}
	it.flags = 0
	it.valOK = false
	it.ptrOK = false

	currRef := page.PageChildRef(it.tree.rootPageID)

	for {
		if route := it.lookupInternalRoute(currRef); route != nil {
			if len(it.stack) >= maxTraversalDepth {
				it.err = errors.New("tree traversal depth exceeded")
				return
			}
			var index int
			if key == nil {
				index = 0
			} else if len(it.stack) == 0 && route.HasFenceBounds {
				if len(route.FenceHigh) > 0 && bytes.Compare(key, route.FenceHigh) >= 0 {
					it.valid = false
					return
				}
				if len(route.FenceLow) > 0 && bytes.Compare(key, route.FenceLow) < 0 {
					index = 0
				} else {
					index = searchInternalRouteIndex(route, key)
				}
			} else {
				index = searchInternalRouteIndex(route, key)
			}
			it.stack = append(it.stack, CursorItem{PageID: currRef.Page, Ref: currRef, Route: route, Index: index})
			currRef = page.PageChildRef(route.Children[index])
			continue
		}
		n, err := it.loadNodeRef(currRef)
		if err != nil {
			it.err = err
			return
		}

		var index int
		if n.Type() == page.PageTypeInternal {
			it.cacheInternalRoute(currRef, &n)
			if key == nil {
				index = 0
			} else {
				// Fence pruning is most effective at the root and cheapest to
				// apply there; deeper levels can rely on separator descent.
				if len(it.stack) == 0 {
					if low, high, ok, err := n.InternalFenceBounds(); err != nil {
						it.err = err
						return
					} else if ok {
						if len(high) > 0 && compareTreeKey(key, high) >= 0 {
							it.valid = false
							return
						}
						if len(low) > 0 && compareTreeKey(key, low) < 0 {
							index = 0
						} else {
							idx, _ := n.SearchInternal(key)
							index = int(idx)
						}
					} else {
						idx, _ := n.SearchInternal(key)
						index = int(idx)
					}
				} else {
					idx, _ := n.SearchInternal(key)
					index = int(idx)
				}
			}

			it.stack = append(it.stack, CursorItem{PageID: currRef.Page, Ref: currRef, Node: n, Index: index})

			childRef, err := n.GetInternalChildRef(uint16(index))
			if err != nil {
				it.err = err
				return
			}
			currRef = childRef

		} else if n.Type() == page.PageTypeLeaf {
			if key == nil {
				index = 0
			} else {
				idx, _, err := n.SearchLeaf(key)
				if err != nil {
					it.err = err
					return
				}
				index = int(idx)
			}
			it.stack = append(it.stack, CursorItem{PageID: currRef.Page, Ref: currRef, Node: n, Index: index})

			it.loadCurrent()
			return
		} else {
			it.err = page.ErrInvalidPageType
			return
		}
	}
}

func (it *Iterator) resetStack() {
	if !it.owned {
		for i := range it.stack {
			if it.stack[i].Route == nil {
				it.reclaimNodeKeyScratch(&it.stack[i].Node)
			}
		}
	}
	clear(it.stack)
	if it.owned {
		it.stack = it.ownedStack[:0]
	} else {
		it.stack = it.stackBuf[:0]
	}
}

func (it *Iterator) loadCurrent() {
	for {
		if len(it.stack) == 0 {
			it.valid = false
			return
		}

		top := &it.stack[len(it.stack)-1]

		// Check Bounds
		if top.Index < 0 {
			it.stepBackward()
			return
		}
		if top.Index >= int(top.Node.Count()) {
			it.stepForward()
			return
		}

		keyView, flags, err := it.getLeafKeyFlags(top)
		if err != nil {
			it.err = err
			it.valid = false
			return
		}

		// Forward scans can stop as soon as the physical leaf key reaches the
		// upper bound because all following keys are >= this key.
		if !it.reverse && it.end != nil {
			if it.leafEndBound >= 0 {
				if top.Index >= it.leafEndBound {
					it.valid = false
					return
				}
			} else if compareTreeKey(keyView, it.end) >= 0 {
				it.valid = false
				return
			}
		}

		// By default tombstones are hidden from iteration. Internal maintenance
		// paths can opt in to keep them visible via IncludeTombstones.
		if !it.includeTombstones && flags&node.FlagTombstone != 0 {
			if it.reverse {
				top.Index--
			} else {
				top.Index++
			}
			continue
		}

		if it.reverse && it.start != nil && compareTreeKey(keyView, it.start) < 0 {
			it.valid = false
			return
		}

		it.currKey = keyView
		it.flags = flags
		it.currPtr = page.ValuePtr{}
		it.ptrOK = flags&node.FlagPointer == 0
		it.currVal = nil
		it.valOK = it.mode == IteratorModeKeysOnly

		it.valid = true
		return
	}
}

func (it *Iterator) getLeafKeyFlags(top *CursorItem) (key []byte, flags byte, err error) {
	if top.Node.Type() != page.PageTypeLeaf {
		return nil, 0, node.ErrInvalidType
	}
	isCombined, err := it.leafState.init(top.Ref, &top.Node)
	if err != nil {
		return nil, 0, err
	}
	if isCombined {
		return it.leafState.keyFlagsAt(uint16(top.Index))
	}
	return top.Node.GetLeafKeyFlagsView(uint16(top.Index))
}

func (it *Iterator) stepForward() {
	levelsPopped := 0
	for len(it.stack) > 0 {
		idx := len(it.stack) - 1
		top := &it.stack[idx]

		top.Index++

		if top.Route == nil && top.Node.Type() == page.PageTypeLeaf {
			if top.Index < int(top.Node.Count()) {
				it.loadCurrent()
				return
			}
			if !it.owned {
				it.reclaimNodeKeyScratch(&it.stack[idx].Node)
			}
			it.stack[idx] = CursorItem{}
			it.stack = it.stack[:idx]
			levelsPopped++
			continue
		}

		var currRef page.ChildRef
		if top.Route != nil {
			if top.Index >= len(top.Route.Children) {
				it.stack[idx] = CursorItem{}
				it.stack = it.stack[:idx]
				levelsPopped++
				continue
			}
			currRef = page.PageChildRef(top.Route.Children[top.Index])
		} else if top.Index < int(top.Node.Count()) {
			childRef, err := it.internalChildCursor.ChildRef(&top.Node, top.PageID, uint16(top.Index))
			if err != nil {
				it.err = err
				it.valid = false
				return
			}
			currRef = childRef
		} else {
			if !it.owned {
				it.reclaimNodeKeyScratch(&it.stack[idx].Node)
			}
			it.stack[idx] = CursorItem{}
			it.stack = it.stack[:idx]
			levelsPopped++
			continue
		}

		for {
			if levelsPopped > 1 {
				if route := it.lookupInternalRoute(currRef); route != nil {
					if len(it.stack) >= maxTraversalDepth {
						it.err = errors.New("tree traversal depth exceeded")
						it.valid = false
						return
					}
					it.stack = append(it.stack, CursorItem{PageID: currRef.Page, Ref: currRef, Route: route, Index: 0})
					levelsPopped--
					currRef = page.PageChildRef(route.Children[0])
					continue
				}
			}
			n, err := it.loadNodeRef(currRef)
			if err != nil {
				it.err = err
				it.valid = false
				return
			}

			item := CursorItem{PageID: currRef.Page, Ref: currRef, Node: n, Index: 0}
			it.stack = append(it.stack, item)

			if n.Type() == page.PageTypeLeaf {
				it.leafState.resetPage()
				it.leafEndBound = -1
				it.leafSamePageSteps = 0
				it.loadCurrent()
				return
			}

			levelsPopped--
			childRef, err := n.GetInternalChildRef(0)
			if err != nil {
				it.err = err
				it.valid = false
				return
			}
			currRef = childRef
		}
	}
	it.valid = false
}

func (it *Iterator) stepBackward() {
	levelsPopped := 0
	for len(it.stack) > 0 {
		idx := len(it.stack) - 1
		top := &it.stack[idx]

		top.Index--

		if top.Route == nil && top.Node.Type() == page.PageTypeLeaf {
			if top.Index >= 0 {
				it.loadCurrent()
				return
			}
			if !it.owned {
				it.reclaimNodeKeyScratch(&it.stack[idx].Node)
			}
			it.stack[idx] = CursorItem{}
			it.stack = it.stack[:idx]
			levelsPopped++
			continue
		}

		if top.Index >= 0 {
			var currRef page.ChildRef
			if top.Route != nil {
				currRef = page.PageChildRef(top.Route.Children[top.Index])
			} else {
				childRef, err := it.internalChildCursor.ChildRef(&top.Node, top.PageID, uint16(top.Index))
				if err != nil {
					it.err = err
					it.valid = false
					return
				}
				currRef = childRef
			}

			for {
				if levelsPopped > 1 {
					if route := it.lookupInternalRoute(currRef); route != nil {
						if len(it.stack) >= maxTraversalDepth {
							it.err = errors.New("tree traversal depth exceeded")
							it.valid = false
							return
						}
						lastIdx := len(route.Children) - 1
						it.stack = append(it.stack, CursorItem{PageID: currRef.Page, Ref: currRef, Route: route, Index: lastIdx})
						levelsPopped--
						currRef = page.PageChildRef(route.Children[lastIdx])
						continue
					}
				}
				n, err := it.loadNodeRef(currRef)
				if err != nil {
					it.err = err
					it.valid = false
					return
				}
				count := int(n.Count())
				item := CursorItem{PageID: currRef.Page, Ref: currRef, Node: n, Index: count - 1}
				it.stack = append(it.stack, item)

				if count == 0 {
					// Defensive: empty pages can appear transiently during churny
					// delete-heavy workloads. Forward iteration implicitly skips them
					// via bounds checks + stepForward; mirror that behavior here by
					// letting loadCurrent/stepBackward unwind and continue.
					it.loadCurrent()
					return
				}

				if n.Type() == page.PageTypeLeaf {
					it.leafState.resetPage()
					it.leafEndBound = -1
					it.leafSamePageSteps = 0
					it.loadCurrent()
					return
				}

				levelsPopped--
				childRef, err := n.GetInternalChildRef(uint16(count - 1))
				if err != nil {
					it.err = err
					it.valid = false
					return
				}
				currRef = childRef
			}
		}
		if !it.owned && it.stack[idx].Route == nil {
			it.reclaimNodeKeyScratch(&it.stack[idx].Node)
		}
		it.stack[idx] = CursorItem{}
		it.stack = it.stack[:idx]
		levelsPopped++
	}
	it.valid = false
}

func (it *Iterator) Next() {
	if !it.valid {
		panic("iterator invalid")
	}
	if len(it.stack) == 0 {
		return
	}
	it.prefetchArmed = true
	top := &it.stack[len(it.stack)-1]
	if !it.reverse {
		nextIdx := top.Index + 1
		top.Index = nextIdx
		if it.leafState.valid && it.leafState.keyValid && nextIdx < int(it.leafState.count) && uint16(nextIdx) == it.leafState.index+1 {
			if it.end != nil {
				if it.leafEndBound >= 0 {
					if nextIdx >= it.leafEndBound {
						it.valid = false
						return
					}
				} else {
					it.leafSamePageSteps++
					if it.leafSamePageSteps == 4 && int(it.leafState.count)-nextIdx >= 8 {
						if endIdx, _, err := top.Node.SearchLeaf(it.end); err == nil {
							it.leafEndBound = int(endIdx)
							if nextIdx >= it.leafEndBound {
								it.valid = false
								return
							}
						}
					}
				}
			}
			keyView, flags, err := it.leafState.advanceOne(uint16(nextIdx))
			if err != nil {
				it.err = err
				it.valid = false
				return
			}
			if it.end != nil && it.leafEndBound < 0 && compareTreeKey(keyView, it.end) >= 0 {
				it.valid = false
				return
			}
			if !it.includeTombstones && flags&node.FlagTombstone != 0 {
				top.Index++
				it.loadCurrent()
				return
			}
			it.currKey = keyView
			it.flags = flags
			it.currPtr = page.ValuePtr{}
			it.ptrOK = flags&node.FlagPointer == 0
			it.currVal = nil
			it.valOK = it.mode == IteratorModeKeysOnly
			return
		}
		it.loadCurrent()
		return
	}
	top.Index--
	it.loadCurrent()
}

func (it *Iterator) Valid() bool {
	return it.valid && it.err == nil
}

func (it *Iterator) Error() error {
	return it.err
}

func (it *Iterator) UnsafeKey() []byte {
	if it.currKey == nil {
		return nil
	}
	return it.currKey
}

func (it *Iterator) UnsafeValue() []byte {
	if it.currKey == nil {
		return nil
	}
	if it.mode == IteratorModeKeysOnly {
		return nil
	}
	if it.flags&node.FlagPointer == 0 {
		if it.valOK {
			return it.currVal
		}
		if it.flags&node.FlagTombstone != 0 {
			it.currVal = nil
			it.valOK = true
			it.ptrOK = true
			return nil
		}
		if it.leafState.valid && it.leafState.keyValid {
			val, err := it.leafState.inlineValueAt(it.leafState.index)
			if err != nil {
				it.err = err
				it.valid = false
				return nil
			}
			it.currVal = val
			it.valOK = true
			it.ptrOK = true
			return val
		}
		if !it.ensureInlineValueLoaded() {
			return nil
		}
		return it.currVal
	}
	if it.mode == IteratorModePointerProjection {
		if !it.ensurePointerLoaded() {
			return nil
		}
		return nil
	}
	if it.valOK {
		return it.currVal
	}
	if it.tryUsePrefetchedPointerValue() {
		return it.currVal
	}
	if it.prefetchArmed {
		if it.prefetchPointerRun() && it.tryUsePrefetchedPointerValue() {
			return it.currVal
		}
		if it.err != nil || !it.valid {
			return nil
		}
	}
	if !it.ensurePointerLoaded() {
		return nil
	}
	if it.vlogKeyAppender != nil {
		val, err := it.vlogKeyAppender.ReadUnsafeAppendForKey(it.currPtr, it.currKey, it.ptrScratch[:0])
		if err != nil {
			it.err = err
			it.valid = false
			return nil
		}
		it.ptrScratch = val
		it.currVal = it.ptrScratch
		it.valOK = true
		return it.currVal
	}
	if it.vlogKeyReader != nil {
		val, err := it.vlogKeyReader.ReadUnsafeForKey(it.currPtr, it.currKey)
		if err != nil {
			it.err = err
			it.valid = false
			return nil
		}
		it.currVal = val
		it.valOK = true
		return it.currVal
	}
	if it.vlogAppender != nil {
		val, err := it.vlogAppender.ReadUnsafeAppend(it.currPtr, it.ptrScratch[:0])
		if err != nil {
			it.err = err
			it.valid = false
			return nil
		}
		it.ptrScratch = val
		it.currVal = it.ptrScratch
		it.valOK = true
		return it.currVal
	}
	val, err := it.tree.vlogReader.ReadUnsafe(it.currPtr)
	if err != nil {
		it.err = err
		it.valid = false
		return nil
	}
	it.currVal = val
	it.valOK = true
	return it.currVal
}

func (it *Iterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	if it.currKey == nil {
		return nil, page.ValuePtr{}, 0
	}
	if it.mode == IteratorModeKeysOnly {
		return nil, page.ValuePtr{}, it.flags
	}
	if it.flags&node.FlagPointer != 0 {
		if !it.ensurePointerLoaded() {
			return nil, page.ValuePtr{}, it.flags
		}
		if it.mode == IteratorModePointerProjection {
			return nil, it.currPtr, it.flags
		}
	} else if !it.ensureInlineValueLoaded() {
		return nil, page.ValuePtr{}, it.flags
	}
	return it.currVal, it.currPtr, it.flags
}

func (it *Iterator) UnsafeEntryWithRevision() ([]byte, page.ValuePtr, byte, page.EntryRevision) {
	if it == nil {
		return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision
	}
	val, ptr, flags := it.UnsafeEntry()
	if !it.valid || len(it.stack) == 0 {
		return val, ptr, flags, page.LegacyEntryRevision
	}
	top := &it.stack[len(it.stack)-1]
	if top.Node.Type() != page.PageTypeLeaf || top.Index < 0 || top.Index >= int(top.Node.Count()) {
		return val, ptr, flags, page.LegacyEntryRevision
	}
	// Key reconstruction already belongs to the cursor. Reading only value
	// metadata preserves that key view and avoids a second key scratch cohort.
	_, _, _, revision, err := top.Node.GetLeafValueViewWithRevision(uint16(top.Index))
	if err != nil {
		it.err = err
		it.valid = false
		return val, ptr, flags, page.LegacyEntryRevision
	}
	return val, ptr, flags, revision
}

func (it *Iterator) Key() []byte {
	return it.UnsafeKey()
}

func (it *Iterator) Value() []byte {
	return it.UnsafeValue()
}

func (it *Iterator) KeyCopy(dst []byte) []byte {
	k := it.UnsafeKey()
	if k == nil {
		return nil
	}
	return append(dst[:0], k...)
}

func (it *Iterator) ValueCopy(dst []byte) []byte {
	v := it.UnsafeValue()
	if v == nil {
		return nil
	}
	return append(dst[:0], v...)
}

func (it *Iterator) Close() error {
	if it == nil || it.tree == nil {
		return nil
	}
	if it.leafSession != nil {
		it.leafSession.Close()
		it.leafSession = nil
	}
	if it.owned {
		*it = Iterator{}
		return nil
	}
	for i := range it.stack {
		if it.stack[i].Route == nil {
			it.reclaimNodeKeyScratch(&it.stack[i].Node)
		}
	}
	clear(it.stack)
	buf := it.trimReusableBuffers()
	it.owned = false
	it.ownedStack = nil
	it.boundedLeafReader = nil
	it.tree = nil
	it.leafState.resetPage()
	it.internalChildCursor.Reset()
	it.leafState.fixedScratch = false
	it.start = nil
	it.end = nil
	it.valid = false
	it.err = nil
	it.currKey = nil
	it.currVal = nil
	it.currPtr = page.ValuePtr{}
	it.flags = 0
	it.valOK = false
	it.ptrOK = false
	it.vlogAppender = nil
	it.vlogBatcher = nil
	it.vlogKeyReader = nil
	it.vlogKeyAppender = nil
	it.vlogKeyBatcher = nil
	it.prefetchRef = page.ChildRef{}
	it.prefetchStart = 0
	it.prefetchLen = 0
	it.prefetchStep = 0
	it.prefetchArmed = false
	it.leafEndBound = -1
	it.leafSamePageSteps = 0
	it.mode = 0
	it.includeTombstones = false
	it.reverse = false
	it.emptyDomain = false
	it.verifyAlways = false
	it.installReusableBuffers(buf)
	iteratorPool.Put(it)
	return nil
}

func sliceOverlapsBacking(a, b []byte) bool {
	if len(a) == 0 || cap(b) == 0 {
		return false
	}
	bFull := b[:cap(b)]
	aStart := uintptr(unsafe.Pointer(&a[0]))
	aEnd := aStart + uintptr(len(a))
	bStart := uintptr(unsafe.Pointer(&bFull[0]))
	bEnd := bStart + uintptr(len(bFull))
	return aStart < bEnd && bStart < aEnd
}

func (it *Iterator) preserveAliasedSeekKey(key []byte) []byte {
	if it == nil || it.owned || len(key) == 0 {
		return key
	}
	if sliceOverlapsBacking(key, it.nodeKeyScratch) || sliceOverlapsBacking(key, it.currKey) {
		return append([]byte(nil), key...)
	}
	return key
}

func (it *Iterator) Seek(key []byte) {
	if it.emptyDomain {
		return
	}
	key = it.preserveAliasedSeekKey(key)
	if it.reverse {
		it.seekReverse(key)
		return
	}
	if it.start != nil && (key == nil || compareTreeKey(key, it.start) < 0) {
		key = it.start
	}
	if it.owned && it.valid && it.err == nil && key != nil && len(it.stack) > 0 && compareTreeKey(key, it.currKey) >= 0 {
		top := &it.stack[len(it.stack)-1]
		if top.Node.Type() == page.PageTypeLeaf && top.Node.Count() > 0 && len(key) <= cap(it.leafState.keyScratch) {
			// SearchLeaf and last-key reconstruction share nodeKeyScratch. The
			// target may itself be the current borrowed key in that scratch, so
			// preserve it in the other already-owned fixed buffer first. Keep
			// this copy for the original seek too if leaf coverage is unproved.
			target := it.leafState.keyScratch[:len(key)]
			copy(target, key)
			key = target
			last, _, err := top.Node.GetLeafKeyFlagsView(top.Node.Count() - 1)
			if err == nil && compareTreeKey(key, last) <= 0 {
				index, _, err := top.Node.SearchLeaf(key)
				if err == nil {
					// The exact immutable leaf was authenticated on load. Reuse
					// its path, but discard every prior row/prefetch result just
					// as root positioning does. loadCurrent enforces end bounds.
					it.resetPointerPrefetch()
					it.prefetchArmed = false
					it.leafState.resetPage()
					it.leafEndBound = -1
					it.leafSamePageSteps = 0
					it.valid = false
					it.currKey, it.currVal = nil, nil
					it.currPtr = page.ValuePtr{}
					it.flags, it.valOK, it.ptrOK = 0, false, false
					top.Index = int(index)
					it.loadCurrent()
					return
				}
			}
		}
	}
	it.seek(key)
	// Check bounds? Handled in loadCurrent
}

func (it *Iterator) seekReverse(key []byte) {
	if key == nil || (it.end != nil && compareTreeKey(key, it.end) >= 0) {
		if it.end == nil {
			it.seekRightMost()
		} else {
			it.seek(it.end)
			if it.valid {
				if compareTreeKey(it.currKey, it.end) >= 0 {
					it.stepBackward()
				}
			} else if it.err == nil {
				it.seekRightMost()
			}
		}
		if it.valid && it.start != nil && compareTreeKey(it.currKey, it.start) < 0 {
			it.valid = false
		}
		return
	}

	it.seek(key)
	if it.valid {
		if compareTreeKey(it.currKey, key) > 0 {
			it.stepBackward()
		}
	} else if it.err == nil && (it.start == nil || compareTreeKey(key, it.start) >= 0) {
		it.seekRightMost()
	}
	if it.valid && it.start != nil && compareTreeKey(it.currKey, it.start) < 0 {
		it.valid = false
	}
}

func (it *Iterator) IsDeleted() bool {
	return it != nil && it.valid && it.flags&node.FlagTombstone != 0
}

// CurrentIndexLeafPageID reports the ordinary index page containing the current
// entry. It grants no mutation authority; callers must keep the iterator's root
// lease alive. External leaf-log pages and invalid positions return false.
func (it *Iterator) CurrentIndexLeafPageID() (uint64, bool) {
	if it == nil || !it.Valid() || len(it.stack) == 0 {
		return 0, false
	}
	leaf := &it.stack[len(it.stack)-1]
	if leaf.Ref.Kind != page.ChildRefPage || leaf.Node.Type() != page.PageTypeLeaf {
		return 0, false
	}
	return leaf.PageID, true
}

func (it *Iterator) Domain() (start, end []byte) {
	return it.start, it.end
}

func (it *Iterator) attachNodeKeyScratch(n *node.Node) {
	if it == nil || n == nil {
		return
	}
	if it.owned {
		n.SetFixedKeyScratch(it.nodeKeyScratch)
		return
	}
	if cap(it.nodeKeyScratch) == 0 {
		it.nodeKeyScratch = make([]byte, 0, 256)
	}
	n.SetKeyScratch(it.nodeKeyScratch)
}

func (it *Iterator) reclaimNodeKeyScratch(n *node.Node) {
	if it == nil || it.owned || n == nil {
		return
	}
	if s := n.TakeKeyScratch(); cap(s) > cap(it.nodeKeyScratch) {
		it.nodeKeyScratch = s[:0]
	}
}

func (it *Iterator) loadNode(pageID uint64) (node.Node, error) {
	return it.loadNodeRef(page.PageChildRef(pageID))
}

func (it *Iterator) loadNodeRef(ref page.ChildRef) (node.Node, error) {
	if it != nil && len(it.stack) >= maxTraversalDepth {
		return node.Node{}, errors.New("tree traversal depth exceeded")
	}
	if it == nil || it.tree == nil {
		return node.Node{}, errors.New("missing tree")
	}
	if it.owned && ref.Kind == page.ChildRefLeafLog {
		if it.boundedLeafReader == nil {
			return node.Node{}, ErrOwnedIteratorLeafReader
		}
		data, err := it.boundedLeafReader(ref.Log, it.leafRefScratch[:0])
		if err != nil {
			return node.Node{}, err
		}
		if len(data) != page.PageSize || cap(data) != page.PageSize || &data[0] != &it.leafRefScratch[:page.PageSize][0] {
			return node.Node{}, ErrOwnedIteratorLeafReader
		}
		n, err := validateLeafLogNode(data, ref.Log, it.tree.shouldVerifyLeafRefChecksum(), true)
		if err == nil {
			n.SetFixedKeyScratch(it.nodeKeyScratch)
		}
		return n, err
	}
	if ref.Kind == page.ChildRefLeafLog && (it.tree.leafLogToState != nil || it.tree.leafLogToReader != nil) {
		ptr := ref.Log
		if cap(it.leafRefScratch) != page.PageSize {
			it.leafRefScratch = make([]byte, 0, page.PageSize)
		}
		var (
			data    []byte
			usedDst bool
			state   LeafLogPageReadState
			err     error
		)
		if it.tree.leafLogReadAhead != nil {
			if it.leafSession == nil {
				it.leafSession = it.tree.leafLogReadAhead.NewLeafLogReadAheadSession()
			}
			data, usedDst, state, err = it.leafSession.ReadLeafLogPageUnsafeToWithState(ptr, it.leafRefScratch[:0])
		} else if it.tree.leafLogToState != nil {
			data, usedDst, state, err = it.tree.leafLogToState.ReadLeafLogPageUnsafeToWithState(ptr, it.leafRefScratch[:0])
		} else {
			data, usedDst, err = it.tree.leafLogToReader.ReadLeafLogPageUnsafeTo(ptr, it.leafRefScratch[:0])
		}
		if err != nil {
			return node.Node{}, err
		}
		var n node.Node
		verifiedNow, err := validateLeafLogNodeIntoWithState(&n, data, ptr, it.tree.shouldVerifyLeafRefChecksum(), true, state)
		if err != nil {
			it.leafRefScratch = it.leafRefScratch[:0]
			return node.Node{}, err
		}
		if verifiedNow && state.RecordChecksumVerified && state.CacheEntryPresent {
			it.tree.markLeafLogPageChecksumVerified(ptr)
		}
		if usedDst {
			it.leafRefScratch = data[:0]
		} else {
			it.leafRefScratch = it.leafRefScratch[:0]
		}
		it.attachNodeKeyScratch(&n)
		return n, nil
	}
	if ref.Kind == page.ChildRefLeafLog && it.vlogAppender != nil {
		ptr := ref.Log
		if cap(it.leafRefScratch) != page.PageSize {
			it.leafRefScratch = make([]byte, 0, page.PageSize)
		}
		data, err := it.vlogAppender.ReadUnsafeAppend(ptr.ValuePtr(), it.leafRefScratch[:0])
		if err != nil {
			return node.Node{}, err
		}
		n, err := validateLeafLogNode(data, ptr, it.tree.shouldVerifyLeafRefChecksum(), true)
		if err != nil {
			it.leafRefScratch = it.leafRefScratch[:0]
			return node.Node{}, err
		}
		it.leafRefScratch = data[:0]
		it.attachNodeKeyScratch(&n)
		return n, nil
	}
	n, err := it.tree.loadChildRefView(ref, it.verifyAlways, true)
	if err == nil {
		it.attachNodeKeyScratch(&n)
	}
	return n, err
}

func (it *Iterator) ensurePointerLoaded() bool {
	if it.ptrOK {
		return true
	}
	if it.flags&node.FlagPointer == 0 {
		it.ptrOK = true
		return true
	}
	if len(it.stack) == 0 {
		it.err = fmt.Errorf("iterator pointer load: empty stack")
		it.valid = false
		return false
	}
	top := &it.stack[len(it.stack)-1]
	if it.leafState.valid && it.leafState.keyValid && uint16(top.Index) == it.leafState.index {
		ptr, err := it.leafState.pointerAt(uint16(top.Index))
		if err != nil {
			it.err = err
			it.valid = false
			return false
		}
		it.currPtr = ptr
		it.ptrOK = true
		return true
	}
	_, ptr, flags, err := top.Node.GetLeafValueView(uint16(top.Index))
	if err != nil {
		it.err = err
		it.valid = false
		return false
	}
	if flags&node.FlagPointer == 0 {
		it.err = fmt.Errorf("iterator pointer load: entry is not a pointer")
		it.valid = false
		return false
	}
	it.currPtr = ptr
	it.ptrOK = true
	return true
}

func (it *Iterator) ensureInlineValueLoaded() bool {
	if it.valOK {
		return true
	}
	if it.flags&node.FlagPointer != 0 {
		return true
	}
	if len(it.stack) == 0 {
		it.err = fmt.Errorf("iterator inline value load: empty stack")
		it.valid = false
		return false
	}
	if it.flags&node.FlagTombstone != 0 {
		it.currVal = nil
		it.valOK = true
		it.ptrOK = true
		return true
	}
	top := &it.stack[len(it.stack)-1]
	if it.leafState.valid && it.leafState.keyValid && uint16(top.Index) == it.leafState.index {
		val, err := it.leafState.inlineValueAt(uint16(top.Index))
		if err != nil {
			it.err = err
			it.valid = false
			return false
		}
		it.currVal = val
		it.valOK = true
		it.ptrOK = true
		return true
	}
	val, _, flags, err := top.Node.GetLeafValueView(uint16(top.Index))
	if err != nil {
		it.err = err
		it.valid = false
		return false
	}
	if flags&node.FlagPointer != 0 {
		it.err = fmt.Errorf("iterator inline value load: entry is a pointer")
		it.valid = false
		return false
	}
	it.currVal = val
	it.valOK = true
	it.ptrOK = true
	return true
}

func (it *Iterator) resetPointerPrefetch() {
	it.prefetchRef = page.ChildRef{}
	it.prefetchStart = 0
	it.prefetchLen = 0
	it.prefetchStep = 0
	it.prefetchPtrs = it.prefetchPtrs[:0]
	it.prefetchKeys = it.prefetchKeys[:0]
	it.prefetchKeysArena = it.prefetchKeysArena[:0]
	it.prefetchVals = it.prefetchVals[:0]
}

func (it *Iterator) tryUsePrefetchedPointerValue() bool {
	if len(it.stack) == 0 || it.prefetchLen == 0 {
		return false
	}
	top := &it.stack[len(it.stack)-1]
	if !sameChildRef(it.prefetchRef, top.Ref) {
		return false
	}
	var pos int
	switch it.prefetchStep {
	case 1:
		pos = top.Index - it.prefetchStart
	case -1:
		pos = it.prefetchStart - top.Index
	default:
		return false
	}
	if pos < 0 || pos >= it.prefetchLen {
		return false
	}
	it.currVal = it.prefetchVals[pos]
	it.valOK = true
	return true
}

func (it *Iterator) prefetchPointerRun() bool {
	if len(it.stack) == 0 {
		return false
	}
	top := &it.stack[len(it.stack)-1]
	if top.Node.Type() != page.PageTypeLeaf {
		return false
	}
	count := int(top.Node.Count())
	if count == 0 {
		return false
	}
	step := 1
	if it.reverse {
		step = -1
	}

	it.prefetchRef = top.Ref
	it.prefetchStart = top.Index
	it.prefetchLen = 0
	it.prefetchStep = step
	it.prefetchPtrs = it.prefetchPtrs[:0]
	it.prefetchKeys = it.prefetchKeys[:0]
	it.prefetchKeysArena = it.prefetchKeysArena[:0]
	needsKeys := it.vlogKeyBatcher != nil || it.vlogKeyAppender != nil || it.vlogKeyReader != nil
	needsBoundsKey := (!it.reverse && it.end != nil && it.leafEndBound < 0) || (it.reverse && it.start != nil)
	if !it.reverse && it.leafEndBound >= 0 && it.leafEndBound < count {
		count = it.leafEndBound
	}
	useLeafState := !needsKeys && !needsBoundsKey && it.leafState.valid && sameChildRef(it.leafState.ref, top.Ref)

	// Reconstruct lookahead keys on an isolated Node view backed by
	// it.prefetchKeyScratch so prefix-compressed key decoding never overwrites
	// top.Node's key scratch backing it.currKey / UnsafeKey().
	var prefetchNode node.Node
	if needsKeys || needsBoundsKey {
		node.InitNodeView(&prefetchNode, top.Node.Data())
		prefetchNode.SetKeyScratch(it.prefetchKeyScratch)
	}

	limit := iteratorPointerBatchMax
	var firstPtr page.ValuePtr
	for idx := top.Index; idx >= 0 && idx < count; idx += step {
		if len(it.prefetchPtrs) >= limit {
			break
		}
		var (
			key   []byte
			ptr   page.ValuePtr
			flags byte
			err   error
		)
		if useLeafState {
			flags = it.leafState.data[it.leafState.flagsStart+idx]
			if flags&node.FlagPointer == 0 || flags&node.FlagTombstone != 0 {
				break
			}
			ptr, err = it.leafState.pointerAt(uint16(idx))
		} else if needsKeys || needsBoundsKey {
			key, _, ptr, flags, err = prefetchNode.GetLeafEntryView(uint16(idx))
		} else {
			_, ptr, flags, err = top.Node.GetLeafValueView(uint16(idx))
		}
		if err != nil {
			if needsKeys || needsBoundsKey {
				it.prefetchKeyScratch = prefetchNode.TakeKeyScratch()
			}
			it.err = err
			it.valid = false
			it.resetPointerPrefetch()
			return false
		}
		if needsBoundsKey {
			if !it.reverse && it.end != nil && compareTreeKey(key, it.end) >= 0 {
				break
			}
			if it.reverse && it.start != nil && compareTreeKey(key, it.start) < 0 {
				break
			}
		}
		if !useLeafState && (flags&node.FlagPointer == 0 || flags&node.FlagTombstone != 0) {
			break
		}
		if len(it.prefetchPtrs) == 0 {
			firstPtr = ptr
			if iteratorGroupedRecordPrefetchEligible(firstPtr) {
				limit = iteratorGroupedRecordBatchMax
			}
		} else if len(it.prefetchPtrs) >= iteratorPointerBatchMax && !iteratorSamePrefetchGroupedRecord(firstPtr, ptr) {
			break
		}
		it.prefetchPtrs = append(it.prefetchPtrs, ptr)
		if needsKeys {
			// GetLeafEntryView may return a scratch-backed key for prefix-compressed
			// leaves; copy into the reusable arena so batched key-aware pointer reads
			// see stable bytes without per-key heap allocations.
			startOff := len(it.prefetchKeysArena)
			it.prefetchKeysArena = append(it.prefetchKeysArena, key...)
			it.prefetchKeys = append(it.prefetchKeys, it.prefetchKeysArena[startOff:len(it.prefetchKeysArena):len(it.prefetchKeysArena)])
		}
	}
	if needsKeys || needsBoundsKey {
		it.prefetchKeyScratch = prefetchNode.TakeKeyScratch()
	}

	// Keep isolated pointers on the single-read path.
	prefetchLen := len(it.prefetchPtrs)
	if prefetchLen < 2 {
		it.resetPointerPrefetch()
		return false
	}

	if cap(it.prefetchVals) < prefetchLen {
		it.prefetchVals = make([][]byte, prefetchLen)
	} else {
		it.prefetchVals = it.prefetchVals[:prefetchLen]
	}
	for i := range it.prefetchVals {
		it.prefetchVals[i] = it.prefetchVals[i][:0]
	}

	var err error
	if it.vlogKeyBatcher != nil {
		it.prefetchVals, err = it.vlogKeyBatcher.ReadUnsafeAppendBatchForKeys(it.prefetchPtrs, it.prefetchKeys, it.prefetchVals)
	} else if it.vlogBatcher != nil {
		it.prefetchVals, err = it.vlogBatcher.ReadUnsafeAppendBatch(it.prefetchPtrs, it.prefetchVals)
	} else if it.vlogKeyAppender != nil {
		for i := range it.prefetchPtrs {
			it.prefetchVals[i], err = it.vlogKeyAppender.ReadUnsafeAppendForKey(it.prefetchPtrs[i], it.prefetchKeys[i], it.prefetchVals[i][:0])
			if err != nil {
				break
			}
		}
	} else if it.vlogAppender != nil {
		for i := range it.prefetchPtrs {
			it.prefetchVals[i], err = it.vlogAppender.ReadUnsafeAppend(it.prefetchPtrs[i], it.prefetchVals[i][:0])
			if err != nil {
				break
			}
		}
	} else if it.vlogKeyReader != nil {
		for i := range it.prefetchPtrs {
			var val []byte
			val, err = it.vlogKeyReader.ReadUnsafeForKey(it.prefetchPtrs[i], it.prefetchKeys[i])
			if err != nil {
				break
			}
			it.prefetchVals[i] = append(it.prefetchVals[i][:0], val...)
		}
	} else {
		for i := range it.prefetchPtrs {
			var val []byte
			val, err = it.tree.vlogReader.ReadUnsafe(it.prefetchPtrs[i])
			if err != nil {
				break
			}
			it.prefetchVals[i] = append(it.prefetchVals[i][:0], val...)
		}
	}
	if err != nil {
		it.err = err
		it.valid = false
		it.resetPointerPrefetch()
		return false
	}
	it.prefetchLen = prefetchLen
	return true
}
