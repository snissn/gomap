package node

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/snissn/gomap/TreeDB/page"
)

const (
	internalPrefixRestartInterval = 16
	internalPrefixFooterTailSize  = 4 // u16 streamEnd + u16 metaSize
)

// ShortestSeparator returns a separator key S such that left < S <= right
// (when left < right and len(right) > 0), truncating unnecessary trailing bytes
// after the first differing byte.
//
// If left is empty or left >= right, it returns a copy of right.
func ShortestSeparator(left, right []byte) []byte {
	if len(right) == 0 {
		return nil
	}
	if len(left) == 0 || bytes.Compare(left, right) >= 0 {
		return append([]byte(nil), right...)
	}
	lcp := sharedPrefixLen(left, right)
	sepLen := lcp + 1
	if sepLen > len(right) {
		sepLen = len(right)
	}
	out := make([]byte, sepLen)
	copy(out, right[:sepLen])
	return out
}

// ShortestSeparatorInto appends ShortestSeparator(left, right) into *arena
// and returns the subslice.
func ShortestSeparatorInto(left, right []byte, arena *[]byte) []byte {
	if len(right) == 0 {
		return nil
	}
	sepLen := len(right)
	if len(left) > 0 && bytes.Compare(left, right) < 0 {
		lcp := sharedPrefixLen(left, right)
		if lcp+1 < sepLen {
			sepLen = lcp + 1
		}
	}
	start := len(*arena)
	*arena = append(*arena, right[:sepLen]...)
	return (*arena)[start : start+sepLen]
}

func zigzagEncode64(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}

func zigzagDecode64(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

// readUvarintFast decodes an unsigned varint from data[pos:limit] with a
// single-byte fast path for values < 128.
func readUvarintFast(data []byte, pos, limit int) (uint64, int, bool) {
	if pos >= limit {
		return 0, pos, false
	}
	b := data[pos]
	if b < 0x80 {
		return uint64(b), pos + 1, true
	}
	v, n := binary.Uvarint(data[pos:limit])
	if n <= 0 {
		return 0, pos, false
	}
	return v, pos + n, true
}

type internalPrefixEntry struct {
	key []byte
	ref page.ChildRef
}

type internalPrefixMeta struct {
	count            int
	numRestarts      int
	streamStart      int
	streamEnd        int
	metaStart        int
	metaSize         int
	leafLogRefs      bool
	compactChildRefs bool
	baseChildID      uint64
	numFiles         int
	filesStart       int
}

func (n *Node) parseInternalPrefixMeta() (internalPrefixMeta, error) {
	data := n.data
	if len(data) < NodeHeaderSize+internalPrefixFooterTailSize {
		return internalPrefixMeta{}, ErrCorruptedNode
	}
	count := int(n.Count())
	tailPos := len(data) - internalPrefixFooterTailSize
	streamEnd := int(getUint16At(data, tailPos))
	metaSize := int(getUint16At(data, tailPos+2))
	metaStart := tailPos - metaSize
	if metaStart < NodeHeaderSize || streamEnd > metaStart {
		return internalPrefixMeta{}, ErrCorruptedNode
	}

	numRestarts := 0
	if count > 0 {
		numRestarts = (count + internalPrefixRestartInterval - 1) / internalPrefixRestartInterval
	}
	streamStart := NodeHeaderSize + numRestarts*DirectoryEntrySize
	if streamStart > streamEnd {
		return internalPrefixMeta{}, ErrCorruptedNode
	}

	leafLog := n.internalLeafLogRefs()
	compact := n.internalCompactChildRefs()

	m := internalPrefixMeta{
		count:            count,
		numRestarts:      numRestarts,
		streamStart:      streamStart,
		streamEnd:        streamEnd,
		metaStart:        metaStart,
		metaSize:         metaSize,
		leafLogRefs:      leafLog,
		compactChildRefs: compact,
	}

	if compact {
		if leafLog {
			if metaSize < 2 {
				return internalPrefixMeta{}, ErrCorruptedNode
			}
			numFiles := int(getUint16At(data, metaStart))
			if metaSize != 2+numFiles*4 {
				return internalPrefixMeta{}, ErrCorruptedNode
			}
			m.numFiles = numFiles
			m.filesStart = metaStart + 2
		} else {
			if metaSize != 8 {
				return internalPrefixMeta{}, ErrCorruptedNode
			}
			m.baseChildID = getUint64LEAt(data, metaStart)
		}
	} else if metaSize != 0 {
		return internalPrefixMeta{}, ErrCorruptedNode
	}

	return m, nil
}

func (m *internalPrefixMeta) fileIDAt(data []byte, idx int) (uint32, error) {
	if idx < 0 || idx >= m.numFiles {
		return 0, ErrCorruptedNode
	}
	off := m.filesStart + idx*4
	return binary.LittleEndian.Uint32(data[off : off+4]), nil
}

type internalPrefixChildDecodeState struct {
	prevChildID  uint64
	prevOffset   uint64
	prevLenFlags byte
	prevLen24    uint32
	fileIdx      int
	subIdx       uint16
	rawPos       int
}

// Entry layout (Key-Before-ChildRef for fast binary search & early-exit scan):
//   Restart entry (i%K == 0):     [suffixLen (uvarint)] [key bytes] [childRef]
//   Non-restart entry (i%K != 0): [sharedLen (uvarint)] [suffixLen (uvarint)] [suffix bytes] [childRef]

// advanceInternalPrefixChild advances the encoded child-ref stream by one entry
// and updates st in place without reading the file table or constructing a
// page.ChildRef until materializeInternalPrefixChild is called on the winner.
func advanceInternalPrefixChild(
	data []byte,
	pos int,
	limit int,
	isRestart bool,
	m *internalPrefixMeta,
	st *internalPrefixChildDecodeState,
) (int, error) {
	if m.leafLogRefs {
		if !m.compactChildRefs {
			if pos+page.LogRecordRefSize > limit {
				return 0, ErrCorruptedNode
			}
			st.rawPos = pos
			return pos + page.LogRecordRefSize, nil
		}
		if pos >= limit {
			return 0, ErrCorruptedNode
		}
		if isRestart {
			st.prevOffset = 0
			st.prevLenFlags = 0
			st.prevLen24 = 0
		}
		tag := data[pos]
		pos++
		var fileIdx int
		var subIdx uint16
		lenFlags := st.prevLenFlags
		len24 := st.prevLen24
		if tag < 0x0F {
			// Common case: inline fileIdx < 15, subIdx == 0, unchanged lenFlags & len24.
			fileIdx = int(tag)
			if fileIdx >= m.numFiles {
				return 0, ErrCorruptedNode
			}
		} else {
			fileIdx = int(tag & 0x0F)
			if fileIdx == 0x0F {
				fv, npos, ok := readUvarintFast(data, pos, limit)
				if !ok || fv > uint64(math.MaxInt) {
					return 0, ErrCorruptedNode
				}
				fileIdx = int(fv)
				pos = npos
			}
			if fileIdx < 0 || fileIdx >= m.numFiles {
				return 0, ErrCorruptedNode
			}
			if tag&0x10 != 0 {
				sv, npos, ok := readUvarintFast(data, pos, limit)
				if !ok || sv > uint64(^uint16(0)) {
					return 0, ErrCorruptedNode
				}
				subIdx = uint16(sv)
				pos = npos
			}
			if tag&0x20 != 0 {
				if pos >= limit {
					return 0, ErrCorruptedNode
				}
				lenFlags = data[pos]
				pos++
			}
			if tag&0x40 != 0 {
				lv, npos, ok := readUvarintFast(data, pos, limit)
				if !ok || lv > 0x00FFFFFF {
					return 0, ErrCorruptedNode
				}
				len24 = uint32(lv)
				pos = npos
			}
		}
		ov, npos, ok := readUvarintFast(data, pos, limit)
		if !ok {
			return 0, ErrCorruptedNode
		}
		pos = npos
		var offset uint64
		if isRestart {
			offset = ov
		} else {
			offset = uint64(int64(st.prevOffset) + zigzagDecode64(ov))
		}
		st.prevOffset = offset
		st.prevLenFlags = lenFlags
		st.prevLen24 = len24
		st.fileIdx = fileIdx
		st.subIdx = subIdx
		return pos, nil
	}

	// ChildRefPage
	if !m.compactChildRefs {
		if pos+8 > limit {
			return 0, ErrCorruptedNode
		}
		st.rawPos = pos
		return pos + 8, nil
	}
	dv, npos, ok := readUvarintFast(data, pos, limit)
	if !ok {
		return 0, ErrCorruptedNode
	}
	var childID uint64
	if isRestart {
		childID = m.baseChildID + dv
	} else {
		childID = uint64(int64(st.prevChildID) + zigzagDecode64(dv))
	}
	st.prevChildID = childID
	return npos, nil
}

func materializeInternalPrefixChild(data []byte, m *internalPrefixMeta, st *internalPrefixChildDecodeState) page.ChildRef {
	if m.leafLogRefs {
		if !m.compactChildRefs {
			return page.LeafLogChildRef(page.DecodeLogRecordRef(data[st.rawPos : st.rawPos+page.LogRecordRefSize]))
		}
		off := m.filesStart + st.fileIdx*4
		fileID := binary.LittleEndian.Uint32(data[off : off+4])
		return page.LeafLogChildRef(page.LogRecordRef{
			FileID:           fileID,
			Offset:           st.prevOffset,
			RecordLengthHint: (uint32(st.prevLenFlags) << 24) | st.prevLen24,
			SubIndex:         st.subIdx,
		})
	}
	if !m.compactChildRefs {
		return page.PageChildRef(getUint64LEAt(data, st.rawPos))
	}
	return page.PageChildRef(st.prevChildID)
}

func decodeInternalPrefixChild(
	data []byte,
	pos int,
	limit int,
	isRestart bool,
	m *internalPrefixMeta,
	st *internalPrefixChildDecodeState,
) (page.ChildRef, int, error) {
	npos, err := advanceInternalPrefixChild(data, pos, limit, isRestart, m, st)
	if err != nil {
		return page.ChildRef{}, 0, err
	}
	return materializeInternalPrefixChild(data, m, st), npos, nil
}

// searchInternalPrefix performs O(log(count/K)) binary search on restart points
// (reading only keys, never child refs) followed by a zero-allocation, zero-copy
// prefix-aware linear scan of at most K-1 entries with early exit before childRef decode.
func (n *Node) searchInternalPrefix(target []byte) (idx uint16, ref page.ChildRef, found bool, err error) {
	m, err := n.parseInternalPrefixMeta()
	if err != nil {
		return 0, page.ChildRef{}, false, err
	}
	if m.count == 0 {
		return 0, page.ChildRef{}, false, nil
	}
	data := n.data
	limit := m.streamEnd

	// Binary search restart points to find largest r where restartKey[r] <= target.
	// Because restart entries store [keyLen][keyBytes][childRef], we never decode childRef here!
	lo, hi := 0, m.numRestarts
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		off := int(getUint16At(data, NodeHeaderSize+mid*DirectoryEntrySize))
		if off < m.streamStart || off >= limit {
			return 0, page.ChildRef{}, false, ErrCorruptedNode
		}
		kLen, kStart, ok := readUvarintFast(data, off, limit)
		if !ok || kLen > uint64(limit-kStart) {
			return 0, page.ChildRef{}, false, ErrCorruptedNode
		}
		if bytes.Compare(data[kStart:kStart+int(kLen)], target) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	if lo == 0 {
		// target < restartKey[0]: return entry 0 with found=false.
		off := int(getUint16At(data, NodeHeaderSize))
		if off < m.streamStart || off >= limit {
			return 0, page.ChildRef{}, false, ErrCorruptedNode
		}
		kLen, kStart, ok := readUvarintFast(data, off, limit)
		if !ok || kLen > uint64(limit-kStart) {
			return 0, page.ChildRef{}, false, ErrCorruptedNode
		}
		var tmpSt internalPrefixChildDecodeState
		child0, _, derr := decodeInternalPrefixChild(data, kStart+int(kLen), limit, true, &m, &tmpSt)
		if derr != nil {
			return 0, page.ChildRef{}, false, derr
		}
		return 0, child0, false, nil
	}

	r := lo - 1
	pos := int(getUint16At(data, NodeHeaderSize+r*DirectoryEntrySize))
	if pos < m.streamStart || pos >= limit {
		return 0, page.ChildRef{}, false, ErrCorruptedNode
	}

	kLen, kStart, ok := readUvarintFast(data, pos, limit)
	if !ok || kLen > uint64(limit-kStart) {
		return 0, page.ChildRef{}, false, ErrCorruptedNode
	}
	restartKey := data[kStart : kStart+int(kLen)]
	var st internalPrefixChildDecodeState
	nextPos, derr := advanceInternalPrefixChild(data, kStart+int(kLen), limit, true, &m, &st)
	if derr != nil {
		return 0, page.ChildRef{}, false, derr
	}
	pos = nextPos

	curIdx := r * internalPrefixRestartInterval
	matchedLen := sharedPrefixLen(restartKey, target)
	if matchedLen == len(restartKey) && matchedLen == len(target) {
		return uint16(curIdx), materializeInternalPrefixChild(data, &m, &st), true, nil
	}

	endIdx := curIdx + internalPrefixRestartInterval
	if endIdx > m.count {
		endIdx = m.count
	}
	for i := curIdx + 1; i < endIdx; i++ {
		sv, p1, ok := readUvarintFast(data, pos, limit)
		if !ok || sv > uint64(len(data)) {
			return 0, page.ChildRef{}, false, ErrCorruptedNode
		}
		sLen := int(sv)
		if sLen < matchedLen {
			// Entry diverges from curKey before matchedLen => entryKey > target!
			// Early exit without even reading suffixLen or childRef!
			break
		}
		sufV, p2, ok := readUvarintFast(data, p1, limit)
		if !ok || sufV > uint64(limit-p2) {
			return 0, page.ChildRef{}, false, ErrCorruptedNode
		}
		sufLen := int(sufV)
		childPos := p2 + sufLen

		if sLen > matchedLen {
			// Entry shares more prefix with curKey than curKey matched target => entryKey < target!
			np, derr := advanceInternalPrefixChild(data, childPos, limit, false, &m, &st)
			if derr != nil {
				return 0, page.ChildRef{}, false, derr
			}
			curIdx = i
			pos = np
			continue
		}

		// sLen == matchedLen: compare suffix against target[matchedLen:].
		suffix := data[p2:childPos]
		tTail := target[matchedLen:]
		lcp := sharedPrefixLen(suffix, tTail)
		if lcp == sufLen {
			np, derr := advanceInternalPrefixChild(data, childPos, limit, false, &m, &st)
			if derr != nil {
				return 0, page.ChildRef{}, false, derr
			}
			if lcp == len(tTail) {
				return uint16(i), materializeInternalPrefixChild(data, &m, &st), true, nil
			}
			matchedLen += lcp
			curIdx = i
			pos = np
			continue
		}
		if lcp == len(tTail) {
			// target is a strict prefix of entryKey => entryKey > target!
			break
		}
		if suffix[lcp] < tTail[lcp] {
			np, derr := advanceInternalPrefixChild(data, childPos, limit, false, &m, &st)
			if derr != nil {
				return 0, page.ChildRef{}, false, derr
			}
			matchedLen += lcp
			curIdx = i
			pos = np
			continue
		}
		// suffix[lcp] > tTail[lcp] => entryKey > target! Early exit without decoding childRef!
		break
	}

	return uint16(curIdx), materializeInternalPrefixChild(data, &m, &st), true, nil
}

func (n *Node) getInternalPrefixChildRef(index uint16) (page.ChildRef, error) {
	m, err := n.parseInternalPrefixMeta()
	if err != nil {
		return page.ChildRef{}, err
	}
	idx := int(index)
	if idx < 0 || idx >= m.count {
		return page.ChildRef{}, ErrCorruptedNode
	}
	r := idx / internalPrefixRestartInterval
	pos := int(getUint16At(n.data, NodeHeaderSize+r*DirectoryEntrySize))
	if pos < m.streamStart || pos >= m.streamEnd {
		return page.ChildRef{}, ErrCorruptedNode
	}
	data := n.data
	limit := m.streamEnd
	var st internalPrefixChildDecodeState
	startIdx := r * internalPrefixRestartInterval
	for i := startIdx; i <= idx; i++ {
		isRestart := i == startIdx
		if !isRestart {
			_, npos, ok := readUvarintFast(data, pos, limit)
			if !ok {
				return page.ChildRef{}, ErrCorruptedNode
			}
			pos = npos
		}
		sufV, npos, ok := readUvarintFast(data, pos, limit)
		if !ok || sufV > uint64(limit-npos) {
			return page.ChildRef{}, ErrCorruptedNode
		}
		pos = npos + int(sufV)
		np, derr := advanceInternalPrefixChild(data, pos, limit, isRestart, &m, &st)
		if derr != nil {
			return page.ChildRef{}, derr
		}
		pos = np
	}
	return materializeInternalPrefixChild(data, &m, &st), nil
}

// InternalChildCursor caches sequential child-ref decoding state for a single
// prefix-compressed internal node so forward scans advance in O(1) per leaf
// instead of rescanning from the restart boundary on every step.
type InternalChildCursor struct {
	valid  bool
	pageID uint64
	index  uint16
	pos    int
	meta   internalPrefixMeta
	st     internalPrefixChildDecodeState
}

func (c *InternalChildCursor) Reset() {
	*c = InternalChildCursor{}
}

func (c *InternalChildCursor) ChildRef(n *Node, pageID uint64, index uint16) (page.ChildRef, error) {
	if !n.internalPrefixCompressed() {
		return n.GetInternalChildRef(index)
	}
	data := n.data
	idx := int(index)
	if c.valid && c.pageID == pageID && idx < c.meta.count {
		if index == c.index+1 {
			isRestart := idx&(internalPrefixRestartInterval-1) == 0
			pos := c.pos
			limit := c.meta.streamEnd
			if isRestart {
				r := idx / internalPrefixRestartInterval
				pos = int(getUint16At(data, NodeHeaderSize+r*DirectoryEntrySize))
				if pos < c.meta.streamStart || pos >= limit {
					c.valid = false
					return page.ChildRef{}, ErrCorruptedNode
				}
				c.st = internalPrefixChildDecodeState{}
			} else {
				_, npos, ok := readUvarintFast(data, pos, limit)
				if !ok {
					c.valid = false
					return page.ChildRef{}, ErrCorruptedNode
				}
				pos = npos
			}
			sufV, npos, ok := readUvarintFast(data, pos, limit)
			if !ok || sufV > uint64(limit-npos) {
				c.valid = false
				return page.ChildRef{}, ErrCorruptedNode
			}
			pos = npos + int(sufV)
			np, derr := advanceInternalPrefixChild(data, pos, limit, isRestart, &c.meta, &c.st)
			if derr != nil {
				c.valid = false
				return page.ChildRef{}, derr
			}
			c.pos = np
			c.index = index
			return materializeInternalPrefixChild(data, &c.meta, &c.st), nil
		}
	}

	m, err := n.parseInternalPrefixMeta()
	if err != nil {
		c.valid = false
		return page.ChildRef{}, err
	}
	if idx < 0 || idx >= m.count {
		c.valid = false
		return page.ChildRef{}, ErrCorruptedNode
	}
	r := idx / internalPrefixRestartInterval
	pos := int(getUint16At(data, NodeHeaderSize+r*DirectoryEntrySize))
	if pos < m.streamStart || pos >= m.streamEnd {
		c.valid = false
		return page.ChildRef{}, ErrCorruptedNode
	}
	limit := m.streamEnd
	var st internalPrefixChildDecodeState
	startIdx := r * internalPrefixRestartInterval
	for i := startIdx; i <= idx; i++ {
		isRestart := i == startIdx
		if !isRestart {
			_, npos, ok := readUvarintFast(data, pos, limit)
			if !ok {
				c.valid = false
				return page.ChildRef{}, ErrCorruptedNode
			}
			pos = npos
		}
		sufV, npos, ok := readUvarintFast(data, pos, limit)
		if !ok || sufV > uint64(limit-npos) {
			c.valid = false
			return page.ChildRef{}, ErrCorruptedNode
		}
		pos = npos + int(sufV)
		np, derr := advanceInternalPrefixChild(data, pos, limit, isRestart, &m, &st)
		if derr != nil {
			c.valid = false
			return page.ChildRef{}, derr
		}
		pos = np
	}
	c.valid = true
	c.pageID = pageID
	c.index = index
	c.pos = pos
	c.meta = m
	c.st = st
	return materializeInternalPrefixChild(data, &m, &st), nil
}

func (n *Node) getInternalPrefixEntryRefView(index uint16) ([]byte, page.ChildRef, error) {
	m, err := n.parseInternalPrefixMeta()
	if err != nil {
		return nil, page.ChildRef{}, err
	}
	idx := int(index)
	if idx < 0 || idx >= m.count {
		return nil, page.ChildRef{}, ErrCorruptedNode
	}
	r := idx / internalPrefixRestartInterval
	pos := int(getUint16At(n.data, NodeHeaderSize+r*DirectoryEntrySize))
	if pos < m.streamStart || pos >= m.streamEnd {
		return nil, page.ChildRef{}, ErrCorruptedNode
	}
	data := n.data
	limit := m.streamEnd
	var st internalPrefixChildDecodeState
	startIdx := r * internalPrefixRestartInterval
	var ref page.ChildRef
	keyBuf := n.keyScratch[:0]
	for i := startIdx; i <= idx; i++ {
		isRestart := i == startIdx
		sLen := 0
		if !isRestart {
			sv, npos, ok := readUvarintFast(data, pos, limit)
			if !ok || sv > uint64(len(keyBuf)) {
				return nil, page.ChildRef{}, ErrCorruptedNode
			}
			sLen = int(sv)
			pos = npos
		}
		sufV, npos, ok := readUvarintFast(data, pos, limit)
		if !ok || sufV > uint64(limit-npos) {
			return nil, page.ChildRef{}, ErrCorruptedNode
		}
		sufLen := int(sufV)
		if n.fixedKeyScratch && sLen+sufLen > cap(keyBuf) {
			return nil, page.ChildRef{}, ErrCorruptedNode
		}
		keyBuf = append(keyBuf[:sLen], data[npos:npos+sufLen]...)
		pos = npos + sufLen
		rRef, np, derr := decodeInternalPrefixChild(data, pos, limit, isRestart, &m, &st)
		if derr != nil {
			return nil, page.ChildRef{}, derr
		}
		ref = rRef
		pos = np
	}
	n.keyScratch = keyBuf
	return keyBuf, ref, nil
}

func (n *Node) walkInternalPrefixChildren(stack *[]uint64, visit func(page.LeafLogPtr) error) error {
	m, err := n.parseInternalPrefixMeta()
	if err != nil {
		return err
	}
	if m.count == 0 {
		return nil
	}
	data := n.data
	limit := m.streamEnd
	pos := m.streamStart
	var st internalPrefixChildDecodeState
	children := *stack
	for i := 0; i < m.count; i++ {
		isRestart := i%internalPrefixRestartInterval == 0
		if !isRestart {
			_, npos, ok := readUvarintFast(data, pos, limit)
			if !ok {
				return ErrCorruptedNode
			}
			pos = npos
		}
		sufV, npos, ok := readUvarintFast(data, pos, limit)
		if !ok || sufV > uint64(limit-npos) {
			return ErrCorruptedNode
		}
		pos = npos + int(sufV)
		ref, np, derr := decodeInternalPrefixChild(data, pos, limit, isRestart, &m, &st)
		if derr != nil {
			return derr
		}
		pos = np
		if m.leafLogRefs {
			if visit != nil {
				if err := visit(ref.Log); err != nil {
					return err
				}
			}
		} else {
			children = append(children, ref.Page)
		}
	}
	*stack = children
	return nil
}

func (n *Node) forEachInternalPrefixChildID(fn func(uint64) error) error {
	m, err := n.parseInternalPrefixMeta()
	if err != nil {
		return err
	}
	if m.leafLogRefs {
		return ErrInvalidType
	}
	data := n.data
	limit := m.streamEnd
	pos := m.streamStart
	var st internalPrefixChildDecodeState
	for i := 0; i < m.count; i++ {
		isRestart := i%internalPrefixRestartInterval == 0
		if !isRestart {
			_, npos, ok := readUvarintFast(data, pos, limit)
			if !ok {
				return ErrCorruptedNode
			}
			pos = npos
		}
		sufV, npos, ok := readUvarintFast(data, pos, limit)
		if !ok || sufV > uint64(limit-npos) {
			return ErrCorruptedNode
		}
		pos = npos + int(sufV)
		ref, np, derr := decodeInternalPrefixChild(data, pos, limit, isRestart, &m, &st)
		if derr != nil {
			return derr
		}
		pos = np
		if err := fn(ref.Page); err != nil {
			return err
		}
	}
	return nil
}

// --- Builder support for internalPrefixCompression ---

func internalPrefixChildBytes(
	ref page.ChildRef,
	isRestart bool,
	compact bool,
	baseChildID uint64,
	fileIdx int,
	st *internalPrefixChildDecodeState,
) int {
	if ref.Kind == page.ChildRefLeafLog {
		if !compact {
			return page.LogRecordRefSize
		}
		if isRestart {
			st.prevOffset = 0
			st.prevLenFlags = 0
			st.prevLen24 = 0
		}
		size := 1 // tag
		if fileIdx >= 0x0F {
			size += uvarintLen(uint64(fileIdx))
		}
		if ref.Log.SubIndex != 0 {
			size += uvarintLen(uint64(ref.Log.SubIndex))
		}
		lenFlags := byte(ref.Log.RecordLengthHint >> 24)
		if lenFlags != st.prevLenFlags {
			size++
		}
		len24 := ref.Log.RecordLengthHint & 0x00FFFFFF
		if len24 != st.prevLen24 {
			size += uvarintLen(uint64(len24))
		}
		if isRestart {
			size += uvarintLen(ref.Log.Offset)
		} else {
			size += uvarintLen(zigzagEncode64(int64(ref.Log.Offset) - int64(st.prevOffset)))
		}
		st.prevOffset = ref.Log.Offset
		st.prevLenFlags = lenFlags
		st.prevLen24 = len24
		return size
	}
	// ChildRefPage
	if !compact {
		return 8
	}
	var size int
	if isRestart {
		size = uvarintLen(ref.Page - baseChildID)
	} else {
		size = uvarintLen(zigzagEncode64(int64(ref.Page) - int64(st.prevChildID)))
	}
	st.prevChildID = ref.Page
	return size
}

func (b *Builder) internalPrefixFileIndex(fileID uint32) (int, bool) {
	for i, fid := range b.internalPrefixFiles {
		if fid == fileID {
			return i, false
		}
	}
	return len(b.internalPrefixFiles), true
}

func (b *Builder) internalPrefixMetaSize(leafLog bool, numFiles int) int {
	if !b.internalCompactChildRefs {
		return 0
	}
	if leafLog {
		return 2 + numFiles*4
	}
	return 8
}

func (b *Builder) recomputeInternalPrefixPageStreamBytes(baseChildID uint64, extraKey []byte, extraRef page.ChildRef) int {
	var st internalPrefixChildDecodeState
	total := 0
	var prevKey []byte
	n := len(b.internalPrefixEntries)
	for i := 0; i <= n; i++ {
		var k []byte
		var r page.ChildRef
		if i < n {
			k = b.internalPrefixEntries[i].key
			r = b.internalPrefixEntries[i].ref
		} else {
			k = extraKey
			r = extraRef
		}
		isRestart := i%internalPrefixRestartInterval == 0
		sharedLen := 0
		if !isRestart {
			sharedLen = sharedPrefixLen(prevKey, k)
			total += uvarintLen(uint64(sharedLen))
		}
		suffixLen := len(k) - sharedLen
		total += uvarintLen(uint64(suffixLen)) + suffixLen
		total += internalPrefixChildBytes(r, isRestart, b.internalCompactChildRefs, baseChildID, 0, &st)
		prevKey = k
	}
	return total
}

func (b *Builder) addInternalPrefixChild(key []byte, ref page.ChildRef) error {
	isLeafLog := ref.Kind == page.ChildRefLeafLog
	if b.count > 0 && b.internalLeafLogRefs != isLeafLog {
		return b.internalChildTypeError("add internal prefix child", "mixed child ref kinds", ref.Kind)
	}

	idx := int(b.count)
	isRestart := idx%internalPrefixRestartInterval == 0
	sharedLen := 0
	sharedBytes := 0
	if !isRestart && idx > 0 {
		sharedLen = sharedPrefixLen(b.internalPrefixEntries[idx-1].key, key)
		sharedBytes = uvarintLen(uint64(sharedLen))
	}
	suffixLen := len(key) - sharedLen

	newNumRestarts := (idx + 1 + internalPrefixRestartInterval - 1) / internalPrefixRestartInterval
	var newStreamBytes int
	var newMinChild uint64
	var addFile bool
	var nextSt internalPrefixChildDecodeState

	if isLeafLog {
		fileIdx := 0
		if b.internalCompactChildRefs {
			fileIdx, addFile = b.internalPrefixFileIndex(ref.Log.FileID)
		}
		nextSt = b.internalPrefixState
		entryBytes := sharedBytes + uvarintLen(uint64(suffixLen)) + suffixLen +
			internalPrefixChildBytes(ref, isRestart, b.internalCompactChildRefs, 0, fileIdx, &nextSt)
		newStreamBytes = b.internalPrefixStreamBytes + entryBytes
		numFiles := len(b.internalPrefixFiles)
		if addFile {
			numFiles++
		}
		metaSize := b.internalPrefixMetaSize(true, numFiles)
		headroom := 0
		if idx+1 >= 4 {
			headroom = 32
		}
		total := NodeHeaderSize + newNumRestarts*DirectoryEntrySize + newStreamBytes + internalPrefixFooterTailSize + metaSize
		if total+headroom > len(b.data) {
			return ErrNodeFull
		}
		if addFile {
			b.internalPrefixFiles = append(b.internalPrefixFiles, ref.Log.FileID)
		}
		b.internalLeafLogRefs = true
		b.internalPrefixState = nextSt
		b.internalPrefixStreamBytes = newStreamBytes
		b.dirEnd = NodeHeaderSize + newNumRestarts*DirectoryEntrySize + newStreamBytes
		b.heapStart = len(b.data) - internalPrefixFooterTailSize - metaSize
	} else {
		newMinChild = ref.Page
		recompute := false
		if b.count > 0 {
			if b.internalBaseMinChild <= ref.Page {
				newMinChild = b.internalBaseMinChild
			} else if b.internalCompactChildRefs {
				recompute = true
			}
		}
		if recompute {
			newStreamBytes = b.recomputeInternalPrefixPageStreamBytes(newMinChild, key, ref)
			nextSt = b.internalPrefixState
			nextSt.prevChildID = ref.Page
		} else {
			nextSt = b.internalPrefixState
			entryBytes := sharedBytes + uvarintLen(uint64(suffixLen)) + suffixLen +
				internalPrefixChildBytes(ref, isRestart, b.internalCompactChildRefs, newMinChild, 0, &nextSt)
			newStreamBytes = b.internalPrefixStreamBytes + entryBytes
		}
		metaSize := b.internalPrefixMetaSize(false, 0)
		headroom := 0
		if idx+1 >= 4 {
			headroom = 32
		}
		total := NodeHeaderSize + newNumRestarts*DirectoryEntrySize + newStreamBytes + internalPrefixFooterTailSize + metaSize
		if total+headroom > len(b.data) {
			return ErrNodeFull
		}
		b.internalBaseMinChild = newMinChild
		b.internalPrefixState = nextSt
		b.internalPrefixStreamBytes = newStreamBytes
		b.dirEnd = NodeHeaderSize + newNumRestarts*DirectoryEntrySize + newStreamBytes
		b.heapStart = len(b.data) - internalPrefixFooterTailSize - metaSize
	}

	keyCopy := b.internalBaseCopyBytes(key)
	b.internalPrefixEntries = append(b.internalPrefixEntries, internalPrefixEntry{
		key: keyCopy,
		ref: ref,
	})
	b.count++
	return nil
}

func (b *Builder) finishInternalPrefix() bool {
	if b.internalPrefixFinalized {
		return true
	}
	count := len(b.internalPrefixEntries)
	if count == 0 {
		b.releaseInternalPrefixScratch()
		return false
	}

	numRestarts := (count + internalPrefixRestartInterval - 1) / internalPrefixRestartInterval
	pos := NodeHeaderSize + numRestarts*DirectoryEntrySize
	leafLog := b.internalLeafLogRefs
	compact := b.internalCompactChildRefs
	baseChildID := b.internalBaseMinChild

	metaSize := b.internalPrefixMetaSize(leafLog, len(b.internalPrefixFiles))
	tailPos := len(b.data) - internalPrefixFooterTailSize
	metaStart := tailPos - metaSize

	var st internalPrefixChildDecodeState
	var prevKey []byte
	for i := 0; i < count; i++ {
		e := &b.internalPrefixEntries[i]
		isRestart := i%internalPrefixRestartInterval == 0
		if isRestart {
			r := i / internalPrefixRestartInterval
			putUint16At(b.data, NodeHeaderSize+r*DirectoryEntrySize, uint16(pos))
		}
		sharedLen := 0
		if !isRestart {
			sharedLen = sharedPrefixLen(prevKey, e.key)
			pos += binary.PutUvarint(b.data[pos:], uint64(sharedLen))
		}
		suffix := e.key[sharedLen:]
		pos += binary.PutUvarint(b.data[pos:], uint64(len(suffix)))
		copy(b.data[pos:pos+len(suffix)], suffix)
		pos += len(suffix)

		if leafLog {
			if !compact {
				page.EncodeLogRecordRef(b.data[pos:pos+page.LogRecordRefSize], e.ref.Log)
				pos += page.LogRecordRefSize
			} else {
				if isRestart {
					st.prevOffset = 0
					st.prevLenFlags = 0
					st.prevLen24 = 0
				}
				fileIdx, _ := b.internalPrefixFileIndex(e.ref.Log.FileID)
				var tag byte
				if fileIdx < 0x0F {
					tag = byte(fileIdx)
				} else {
					tag = 0x0F
				}
				if e.ref.Log.SubIndex != 0 {
					tag |= 0x10
				}
				lenFlags := byte(e.ref.Log.RecordLengthHint >> 24)
				if lenFlags != st.prevLenFlags {
					tag |= 0x20
				}
				len24 := e.ref.Log.RecordLengthHint & 0x00FFFFFF
				if len24 != st.prevLen24 {
					tag |= 0x40
				}
				b.data[pos] = tag
				pos++
				if fileIdx >= 0x0F {
					pos += binary.PutUvarint(b.data[pos:], uint64(fileIdx))
				}
				if e.ref.Log.SubIndex != 0 {
					pos += binary.PutUvarint(b.data[pos:], uint64(e.ref.Log.SubIndex))
				}
				if lenFlags != st.prevLenFlags {
					b.data[pos] = lenFlags
					pos++
				}
				if len24 != st.prevLen24 {
					pos += binary.PutUvarint(b.data[pos:], uint64(len24))
				}
				if isRestart {
					pos += binary.PutUvarint(b.data[pos:], e.ref.Log.Offset)
				} else {
					pos += binary.PutUvarint(b.data[pos:], zigzagEncode64(int64(e.ref.Log.Offset)-int64(st.prevOffset)))
				}
				st.prevOffset = e.ref.Log.Offset
				st.prevLenFlags = lenFlags
				st.prevLen24 = len24
			}
		} else {
			if !compact {
				putUint64At(b.data, pos, e.ref.Page)
				pos += 8
			} else {
				if isRestart {
					pos += binary.PutUvarint(b.data[pos:], e.ref.Page-baseChildID)
				} else {
					pos += binary.PutUvarint(b.data[pos:], zigzagEncode64(int64(e.ref.Page)-int64(st.prevChildID)))
				}
				st.prevChildID = e.ref.Page
			}
		}

		prevKey = e.key
	}

	if pos > metaStart {
		panic("internal prefix packing overflow")
	}

	if compact {
		if leafLog {
			putUint16At(b.data, metaStart, uint16(len(b.internalPrefixFiles)))
			for i, fid := range b.internalPrefixFiles {
				putUint32(b.data[metaStart+2+i*4:metaStart+6+i*4], fid)
			}
		} else {
			putUint64At(b.data, metaStart, baseChildID)
		}
	}

	putUint16At(b.data, tailPos, uint16(pos))
	putUint16At(b.data, tailPos+2, uint16(metaSize))

	b.dirEnd = pos
	b.heapStart = metaStart
	b.internalPrefixFinalized = true
	b.releaseInternalPrefixScratch()
	return true
}

func (b *Builder) releaseInternalPrefixScratch() {
	b.internalPrefixEntries = b.internalPrefixEntries[:0]
	b.internalPrefixFiles = b.internalPrefixFiles[:0]
	b.internalPrefixStreamBytes = 0
	b.internalPrefixState = internalPrefixChildDecodeState{}
	b.releaseInternalBaseDeltaScratch()
}
