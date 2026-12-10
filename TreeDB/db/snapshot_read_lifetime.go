package db

import (
	"sync/atomic"
	"unsafe"
)

const (
	snapshotReadClosedBit   uint64 = 1 << 63
	snapshotReadStripeCount        = 16
	snapshotReadStripeMask         = snapshotReadStripeCount - 1
)

type snapshotReadStripe struct {
	state atomic.Uint64
	_     [64 - unsafe.Sizeof(atomic.Uint64{})]byte
}

func snapshotReadStripeIndex() int {
	var local uintptr
	p := uintptr(unsafe.Pointer(&local))
	return int(((p >> 11) ^ (p >> 15)) & snapshotReadStripeMask)
}

// beginRead pins the snapshot's readable state against concurrent Close.
// Callers must pair a nil error result with endRead(stripe).
func (s *Snapshot) beginRead() (int, error) {
	if s == nil {
		return 0, ErrClosed
	}
	idx := snapshotReadStripeIndex()
	if s.readStripes[idx].state.Add(1)&snapshotReadClosedBit != 0 {
		if s.readStripes[idx].state.Add(^uint64(0)) == snapshotReadClosedBit && !s.finalized.Load() {
			_ = s.finalizeCloseIfUnreferenced()
		}
		return 0, ErrClosed
	}
	return idx, nil
}

func (s *Snapshot) endRead(idx int) {
	if s == nil {
		return
	}
	if s.readStripes[idx].state.Add(^uint64(0)) == snapshotReadClosedBit && !s.finalized.Load() {
		_ = s.finalizeCloseIfUnreferenced()
	}
}

func (s *Snapshot) resetReadStripes() {
	for i := range s.readStripes {
		if s.readStripes[i].state.Load() != 0 {
			s.readStripes[i].state.Store(0)
		}
	}
}

func (s *Snapshot) markReadStripesClosed() {
	for i := range s.readStripes {
		if s.readStripes[i].state.Load()&snapshotReadClosedBit == 0 {
			s.readStripes[i].state.Or(snapshotReadClosedBit)
		}
	}
}

func (s *Snapshot) allReadStripesClosedAndZero() bool {
	for i := range s.readStripes {
		if s.readStripes[i].state.Load() != snapshotReadClosedBit {
			return false
		}
	}
	return true
}

func (s *Snapshot) readStateSummary() uint64 {
	var active uint64
	allClosed := true
	for i := range s.readStripes {
		v := s.readStripes[i].state.Load()
		if v&snapshotReadClosedBit == 0 {
			allClosed = false
		}
		active += v &^ snapshotReadClosedBit
	}
	if allClosed {
		return snapshotReadClosedBit | active
	}
	return active
}
