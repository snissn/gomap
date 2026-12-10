package valuelog

import "io"

const defaultReadAheadWindowBytes = 128 << 10 // 128 KiB

// ReadAheadWindow is a bounded, caller-owned sequential read-ahead buffer for
// unmapped value-log ReadAt paths (such as scan iterators reading leaf_vlog
// segments when CurrentWritableMmap=false). It supports both forward and
// reverse scans, is not concurrency-safe, and must be Reset before reuse.
type ReadAheadWindow struct {
	fileID uint32
	base   io.ReaderAt
	start  int64
	end    int64
	buf    []byte
	reads  uint64
	hits   uint64
}

// Reset clears the cached range and file binding while optionally preserving
// the backing slice for pooled iterator reuse.
func (w *ReadAheadWindow) Reset() {
	if w == nil {
		return
	}
	w.fileID = 0
	w.base = nil
	w.start = 0
	w.end = 0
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
	return readerAtName(w.base)
}

func (w *ReadAheadWindow) bind(fileID uint32, base io.ReaderAt) io.ReaderAt {
	if w == nil || base == nil {
		return base
	}
	if w.fileID != fileID || w.base != base {
		w.fileID = fileID
		w.base = base
		w.start = 0
		w.end = 0
	}
	return w
}

// ReadAt satisfies p from the buffered 128 KiB window when present, otherwise
// refills the window (forward-aligned by default, or reverse-aligned when
// scanning backwards). All record CRC and framing checks remain unchanged in
// the caller.
func (w *ReadAheadWindow) ReadAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if off < 0 || len(p) > defaultReadAheadWindowBytes {
		w.reads++
		return w.base.ReadAt(p, off)
	}
	needEnd := off + int64(len(p))
	if off >= w.start && needEnd <= w.end {
		w.hits++
		return copy(p, w.buf[off-w.start:]), nil
	}
	if cap(w.buf) < defaultReadAheadWindowBytes {
		w.buf = make([]byte, defaultReadAheadWindowBytes)
	} else {
		w.buf = w.buf[:defaultReadAheadWindowBytes]
	}
	fillStart := off
	// If the caller stepped backwards into the region immediately preceding the
	// previous window, align the refill so earlier offsets land inside the window.
	if w.end > w.start && off < w.start && w.start-off <= defaultReadAheadWindowBytes/2 {
		if needEnd > defaultReadAheadWindowBytes {
			fillStart = needEnd - defaultReadAheadWindowBytes
		} else {
			fillStart = 0
		}
	}
	w.reads++
	n, err := w.base.ReadAt(w.buf, fillStart)
	fillEnd := fillStart + int64(n)
	if off >= fillStart && needEnd <= fillEnd {
		w.start = fillStart
		w.end = fillEnd
		return copy(p, w.buf[off-fillStart:needEnd-fillStart]), nil
	}
	// If reverse alignment didn't reach needEnd (e.g., short read), retry exact
	// forward read at off before failing.
	if fillStart != off {
		w.reads++
		n, err = w.base.ReadAt(w.buf, off)
		if n >= len(p) {
			w.start = off
			w.end = off + int64(n)
			return copy(p, w.buf[:len(p)]), nil
		}
	}
	w.start = 0
	w.end = 0
	if n > 0 && off >= fillStart {
		avail := min(len(p), n-int(off-fillStart))
		if avail > 0 {
			copy(p, w.buf[off-fillStart:off-fillStart+int64(avail)])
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
