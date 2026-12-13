package valuelog

import "io"

const (
	readAheadWindowSlots        = 24
	readAheadWindowSlotBytes    = 128 << 10                                       // 128 KiB per slot
	defaultReadAheadWindowBytes = readAheadWindowSlots * readAheadWindowSlotBytes // 3 MiB max total (grown lazily per used slot)
)

type readAheadWindowSlot struct {
	fileID uint32
	base   io.ReaderAt
	start  int64
	end    int64
	tick   uint64
}

// ReadAheadWindow is a bounded, caller-owned multi-slot sequential read-ahead
// buffer (up to 24 x 128 KiB = 3 MiB contiguous backing, grown lazily per used
// slot) for unmapped value-log ReadAt paths (such as scan iterators reading
// leaf_vlog segments when CurrentWritableMmap=false). Maintaining up to 24
// segment slots prevents LRU thrashing when a sorted B+Tree scan alternates
// across parallel flush-apply leaf_vlog segments, while single-segment scans
// allocate only 128 KiB. It supports both forward and reverse scans, is not
// concurrency-safe, and must be Reset before reuse.
type ReadAheadWindow struct {
	slots  [readAheadWindowSlots]readAheadWindowSlot
	active int
	clock  uint64
	buf    []byte
	reads  uint64
	hits   uint64
}

// Reset clears all cached ranges and file bindings while preserving the
// contiguous backing slice for pooled iterator reuse.
func (w *ReadAheadWindow) Reset() {
	if w == nil {
		return
	}
	clear(w.slots[:])
	w.active = 0
	w.clock = 0
}

// ReleaseBacking returns the backing buffer for pool retention and resets the
// window metadata.
func (w *ReadAheadWindow) ReleaseBacking() []byte {
	if w == nil {
		return nil
	}
	buf := w.buf
	w.buf = nil
	w.Reset()
	return buf
}

// InstallBacking installs a previously retained backing buffer.
func (w *ReadAheadWindow) InstallBacking(buf []byte) {
	if w == nil {
		return
	}
	w.Reset()
	w.buf = buf
}

// Reads returns the number of underlying ReadAt calls issued by this window.
func (w *ReadAheadWindow) Reads() uint64 {
	if w == nil {
		return 0
	}
	return w.reads
}

// Hits returns the number of ReadAt calls satisfied from the buffered window.
func (w *ReadAheadWindow) Hits() uint64 {
	if w == nil {
		return 0
	}
	return w.hits
}

// Name delegates to the underlying reader so leaf-log path checks preserve
// identical diagnostics and classification.
func (w *ReadAheadWindow) Name() string {
	if w == nil {
		return ""
	}
	return readerAtName(w.slots[w.active].base)
}

func (w *ReadAheadWindow) bind(fileID uint32, base io.ReaderAt) io.ReaderAt {
	if w == nil || base == nil {
		return base
	}
	w.clock++
	// Fast path: already bound to active slot.
	if s := &w.slots[w.active]; s.base == base && s.fileID == fileID {
		s.tick = w.clock
		return w
	}
	// Check other slots for an existing warm window for this segment.
	evict := 0
	evictTick := ^uint64(0)
	for i := range w.slots {
		s := &w.slots[i]
		if s.base == base && s.fileID == fileID {
			w.active = i
			s.tick = w.clock
			return w
		}
		if s.base == nil {
			if evictTick != 0 {
				evict = i
				evictTick = 0
			}
		} else if s.tick < evictTick {
			evict = i
			evictTick = s.tick
		}
	}
	w.active = evict
	w.slots[evict] = readAheadWindowSlot{
		fileID: fileID,
		base:   base,
		tick:   w.clock,
	}
	return w
}

// ReadAt satisfies p from the active slot's buffered 128 KiB window when
// present, otherwise refills that slot (forward-aligned by default, or
// reverse-aligned when scanning backwards). All record CRC and framing checks
// remain unchanged in the caller.
func (w *ReadAheadWindow) ReadAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	slot := &w.slots[w.active]
	if off < 0 || len(p) > readAheadWindowSlotBytes {
		w.reads++
		return slot.base.ReadAt(p, off)
	}
	needCap := (w.active + 1) * readAheadWindowSlotBytes
	if len(w.buf) < needCap {
		if cap(w.buf) >= needCap {
			w.buf = w.buf[:needCap]
		} else {
			nextCap := max(needCap, len(w.buf)*2)
			if nextCap > defaultReadAheadWindowBytes {
				nextCap = defaultReadAheadWindowBytes
			}
			nextBuf := make([]byte, nextCap)
			copy(nextBuf, w.buf)
			w.buf = nextBuf
		}
	}
	slotOff := w.active * readAheadWindowSlotBytes
	slotBuf := w.buf[slotOff : slotOff+readAheadWindowSlotBytes]

	needEnd := off + int64(len(p))
	if off >= slot.start && needEnd <= slot.end {
		w.hits++
		return copy(p, slotBuf[off-slot.start:]), nil
	}
	fillStart := off
	// If the caller stepped backwards into the region immediately preceding the
	// previous window, align the refill so earlier offsets land inside the window.
	if slot.end > slot.start && off < slot.start && slot.start-off <= readAheadWindowSlotBytes/2 {
		if needEnd > readAheadWindowSlotBytes {
			fillStart = needEnd - readAheadWindowSlotBytes
		} else {
			fillStart = 0
		}
	}
	w.reads++
	n, err := slot.base.ReadAt(slotBuf, fillStart)
	fillEnd := fillStart + int64(n)
	if off >= fillStart && needEnd <= fillEnd {
		slot.start = fillStart
		slot.end = fillEnd
		return copy(p, slotBuf[off-fillStart:needEnd-fillStart]), nil
	}
	// If reverse alignment didn't reach needEnd (e.g., short read), retry exact
	// forward read at off before failing.
	if fillStart != off {
		w.reads++
		n, err = slot.base.ReadAt(slotBuf, off)
		if n >= len(p) {
			slot.start = off
			slot.end = off + int64(n)
			return copy(p, slotBuf[:len(p)]), nil
		}
	}
	slot.start = 0
	slot.end = 0
	if n > 0 && off >= fillStart {
		avail := min(len(p), n-int(off-fillStart))
		if avail > 0 {
			copy(p, slotBuf[off-fillStart:off-fillStart+int64(avail)])
			if err == nil {
				return avail, io.ErrUnexpectedEOF
			}
			return avail, err
		}
	}
	if err == nil {
		return 0, io.ErrUnexpectedEOF
	}
	return 0, err
}
