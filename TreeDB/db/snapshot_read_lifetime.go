package db

import (
	"sync/atomic"
	"unsafe"
)

const (
	snapshotReadClosedBit   uint64 = 1 << 63
	snapshotReadStripedBit  uint64 = 1 << 62
	snapshotReadCountMask   uint64 = (1 << 62) - 1
	snapshotReadStripeCount        = 16
	snapshotReadStripeMask         = snapshotReadStripeCount - 1
)

type snapshotReadStripe struct {
	state atomic.Uint64
	_     [64 - unsafe.Sizeof(atomic.Uint64{})]byte
}

type snapshotReadStripes [snapshotReadStripeCount]snapshotReadStripe

func snapshotReadStripeIndex() int {
	var local uintptr
	p := uintptr(unsafe.Pointer(&local))
	return int(((p >> 11) ^ (p >> 15)) & snapshotReadStripeMask)
}

func (s *Snapshot) tryUpgradeReadStripes() {
	if s.noLazyStripes {
		return
	}
	s.iteratorMu.Lock()
	if s.readState.Load()&snapshotReadClosedBit == 0 && s.readStripes.Load() == nil {
		s.readStripes.Store(new(snapshotReadStripes))
		s.readState.Or(snapshotReadStripedBit)
	}
	s.iteratorMu.Unlock()
}

// beginRead pins the snapshot's readable state against concurrent Close.
// Callers must pair a nil error result with endRead(token).
func (s *Snapshot) beginRead() (int, error) {
	if s == nil {
		return 0, ErrClosed
	}
	if stripes := s.readStripes.Load(); stripes != nil {
		idx := snapshotReadStripeIndex()
		if stripes[idx].state.Add(1)&snapshotReadClosedBit != 0 {
			if stripes[idx].state.Add(^uint64(0)) == snapshotReadClosedBit && !s.finalized.Load() {
				_ = s.finalizeCloseIfUnreferenced()
			}
			return 0, ErrClosed
		}
		if s.snapshotBody == nil {
			s.endRead(idx)
			return 0, ErrClosed
		}
		return idx, nil
	}
	v := s.readState.Add(1)
	if v&snapshotReadClosedBit != 0 {
		if s.readState.Add(^uint64(0))&snapshotReadCountMask == 0 && !s.finalized.Load() {
			_ = s.finalizeCloseIfUnreferenced()
		}
		return 0, ErrClosed
	}
	if s.snapshotBody == nil {
		s.endRead(-1)
		return 0, ErrClosed
	}
	if v&snapshotReadCountMask >= 2 && v&snapshotReadStripedBit == 0 && !s.noLazyStripes {
		s.tryUpgradeReadStripes()
	}
	return -1, nil
}

func (s *Snapshot) endRead(idx int) {
	if s == nil {
		return
	}
	if idx < 0 {
		v := s.readState.Add(^uint64(0))
		if v&snapshotReadClosedBit != 0 && v&snapshotReadCountMask == 0 && !s.finalized.Load() {
			_ = s.finalizeCloseIfUnreferenced()
		}
		return
	}
	stripes := s.readStripes.Load()
	if stripes == nil {
		return
	}
	if stripes[idx].state.Add(^uint64(0)) == snapshotReadClosedBit && !s.finalized.Load() {
		_ = s.finalizeCloseIfUnreferenced()
	}
}

func (s *Snapshot) resetReadStripes() {
	if s.readState.Load() != 0 {
		s.readState.Store(0)
	}
	if stripes := s.readStripes.Load(); stripes != nil {
		for i := range stripes {
			if stripes[i].state.Load() != 0 {
				stripes[i].state.Store(0)
			}
		}
	}
}

func (s *Snapshot) markReadStripesClosed() {
	_ = s.markReadStripesClosedAndCheckZero()
}

func (s *Snapshot) markReadStripesClosedAndCheckZero() bool {
	old := s.readState.Or(snapshotReadClosedBit)
	allZero := old&snapshotReadCountMask == 0
	if stripes := s.readStripes.Load(); stripes != nil {
		for i := range stripes {
			if stripes[i].state.Or(snapshotReadClosedBit)&^snapshotReadClosedBit != 0 {
				allZero = false
			}
		}
	}
	return allZero
}

func (s *Snapshot) allReadStripesClosedAndZero() bool {
	v := s.readState.Load()
	if v&snapshotReadClosedBit == 0 || v&snapshotReadCountMask != 0 {
		return false
	}
	if stripes := s.readStripes.Load(); stripes != nil {
		for i := range stripes {
			if stripes[i].state.Load() != snapshotReadClosedBit {
				return false
			}
		}
	}
	return true
}

func (s *Snapshot) readStateSummary() uint64 {
	v := s.readState.Load()
	allClosed := v&snapshotReadClosedBit != 0
	active := v & snapshotReadCountMask
	if stripes := s.readStripes.Load(); stripes != nil {
		for i := range stripes {
			sv := stripes[i].state.Load()
			if sv&snapshotReadClosedBit == 0 {
				allClosed = false
			}
			active += sv &^ snapshotReadClosedBit
		}
	}
	if allClosed {
		return snapshotReadClosedBit | active
	}
	return active
}
