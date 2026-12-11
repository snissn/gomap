package caching

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/mvcckey"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/merging"
)

var cowIteratorStripeSeq atomic.Uint32

type snapshotBoundIterator struct {
	lease          *memtable.COWExternalLease
	previous, next *snapshotBoundIterator
	cow            bool
	stripe         uint32
	moveMu         sync.Mutex
	owner          *Snapshot
	inner          merging.Iterator

	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
	start     []byte
	end       []byte
}

func (s *Snapshot) bindNewIterator(create func() (merging.Iterator, error)) (merging.Iterator, error) {
	if s == nil || create == nil {
		return nil, backenddb.ErrClosed
	}
	return s.bindNewIteratorAtGeneration(s.generation.Load(), create)
}

func (s *Snapshot) bindNewIteratorAtGeneration(generation uint64, create func() (merging.Iterator, error)) (merging.Iterator, error) {
	if s == nil || create == nil {
		return nil, backenddb.ErrClosed
	}
	stripe := cowIteratorStripeSeq.Add(1) & cowReadGateMask
	if s.cowCache != nil {
		if err := s.beginReadStripe(stripe); err != nil {
			return nil, err
		}
		defer s.endReadStripe(stripe)
	}
	s.iteratorMu.Lock()
	defer s.iteratorMu.Unlock()
	if s.closed.Load() || s.cachingSnapshotBody == nil || generation != s.generation.Load() {
		return nil, backenddb.ErrClosed
	}
	var lease *memtable.COWExternalLease
	if s.cowCache != nil {
		var err error
		lease, err = s.cowCache.budget.AcquireExternal(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(snapshotBoundIterator{}))))
		if err != nil {
			return nil, err
		}
	}
	inner, err := create()
	if err != nil {
		lease.Close()
		return nil, err
	}
	it, err := s.bindIteratorWithLeaseLocked(inner, lease, stripe)
	if err != nil {
		_ = inner.Close()
		lease.Close()
	}
	return it, err
}

// bindIteratorWithLeaseLocked registers an admitted wrapper under iteratorMu.
func (s *Snapshot) bindIteratorWithLeaseLocked(inner merging.Iterator, lease *memtable.COWExternalLease, stripe uint32) (merging.Iterator, error) {
	if inner == nil {
		return nil, backenddb.ErrClosed
	}
	start, end := inner.Domain()
	it := &snapshotBoundIterator{lease: lease, cow: s.cowCache != nil, stripe: stripe & cowReadGateMask, owner: s, inner: inner, start: start, end: end}
	if s.cowCache != nil {
		it.next = s.cowIterators
		if it.next != nil {
			it.next.previous = it
		}
		s.cowIterators = it
		s.cowIteratorCount++
		return it, nil
	}
	if s.iterators == nil {
		s.iterators = make(map[*snapshotBoundIterator]struct{})
	}
	s.iterators[it] = struct{}{}
	return it, nil
}

func (s *Snapshot) invalidateBoundIteratorsLocked() {
	if s.cachingSnapshotBody == nil {
		return
	}
	for it := s.cowIterators; it != nil; it = it.next {
		it.closed.Store(true)
	}
	for it := range s.iterators {
		it.closed.Store(true)
	}
}

func (it *snapshotBoundIterator) begin() bool {
	if it == nil {
		return false
	}
	if it.cow {
		it.moveMu.Lock()
	}
	valid := !it.closed.Load() && it.inner != nil
	if valid && it.cow {
		valid = it.owner != nil && it.owner.beginReadStripe(it.stripe) == nil
	}
	if !valid && it.cow {
		it.moveMu.Unlock()
	}
	return valid
}
func (it *snapshotBoundIterator) endOperation() {
	if it.cow {
		it.owner.endReadStripe(it.stripe)
		it.moveMu.Unlock()
	}
}

// ForEachKey iterates forward from the iterator's current position, invoking fn
// with each borrowed read-only key view until the iterator is exhausted, fn
// returns false, an iterator error occurs, or the iterator/snapshot is closed.
//
// The key slice passed to fn is valid only for the duration of that call.
// Callers must not close or mutate this iterator or its parent Snapshot from
// within fn.
func (it *snapshotBoundIterator) ForEachKey(fn func(key []byte) bool) error {
	if it == nil || fn == nil {
		return backenddb.ErrClosed
	}
	const chunkKeys = 1024
	for {
		more, err := it.forEachKeyChunk(fn, chunkKeys)
		if err != nil || !more {
			return err
		}
	}
}

func (it *snapshotBoundIterator) forEachKeyChunk(fn func(key []byte) bool, limit int) (more bool, err error) {
	if !it.begin() {
		return false, backenddb.ErrClosed
	}
	defer it.endOperation()
	inner := it.inner
	for i := 0; i < limit; i++ {
		if !inner.Valid() {
			return false, inner.Error()
		}
		if !fn(inner.Key()) {
			return false, inner.Error()
		}
		inner.Next()
	}
	if !inner.Valid() {
		return false, inner.Error()
	}
	return true, nil
}

func (it *snapshotBoundIterator) Valid() bool {
	if !it.begin() {
		return false
	}
	defer it.endOperation()
	return it.inner.Valid()
}

func (it *snapshotBoundIterator) Next() {
	if !it.begin() {
		return
	}
	defer it.endOperation()
	it.inner.Next()
}

func (it *snapshotBoundIterator) Seek(key []byte) {
	if !it.begin() {
		return
	}
	defer it.endOperation()
	it.inner.Seek(key)
}

// SeekForward keeps the complete composite movement under the original pin.
// Legacy/reverse sources without the optional capability retain full Seek.
func (it *snapshotBoundIterator) SeekForward(key []byte) {
	if !it.begin() {
		return
	}
	defer it.endOperation()
	if it.cow {
		seekForwardIterator(it.inner, key)
	} else {
		it.inner.Seek(key)
	}
}

// AdvanceMVCCKey advances a forward MVCC scan past its current logical key.
// upper is the independent, canonical exclusive bound of that key's versions.
// It is borrowed only for this call. The caller must not use this operation on
// a reverse iterator. Like Next and Seek, it invalidates borrowed entry views.
//
// At most eight visible physical records are stepped before seeking to upper.
// A capable COW composite may retain aligned sources already beyond that bound.
// Inspected keys below upper are validated without reading values;
// visited includes a malformed key, while skipped counts only validated keys.
// The first record at or above upper is neither validated nor counted here.
// Negative limits behave as zero; a zero limit seeks directly to upper.
// Malformed-key and storage errors are separate so the MVCC facade can retain
// its existing error classes. No source routing or merge policy is bypassed.
func (it *snapshotBoundIterator) AdvanceMVCCKey(upper []byte, limit int) (visited, skipped uint64, malformed, storage error) {
	if !it.begin() {
		return 0, 0, nil, backenddb.ErrClosed
	}
	defer it.endOperation()
	if !it.inner.Valid() {
		return 0, 0, nil, it.inner.Error()
	}
	if limit < 0 {
		limit = 0
	} else if limit > 8 {
		limit = 8
	}
	for step := 0; step < limit; step++ {
		it.inner.Next()
		if !it.inner.Valid() {
			return visited, skipped, nil, it.inner.Error()
		}
		key := it.inner.Key()
		if bytes.Compare(key, upper) >= 0 {
			return visited, skipped, nil, it.inner.Error()
		}
		visited++
		if _, valid := mvcckey.VersionPrefix(key); !valid {
			// DecodeAppend validates the complete input before allocating. It
			// therefore preserves the precise codec error on this exceptional
			// path without allocating a decoded key on the ordinary path.
			_, _, malformed = mvcckey.DecodeAppend(nil, key)
			return visited, skipped, malformed, it.inner.Error()
		}
		skipped++
	}
	if it.cow {
		seekForwardIterator(it.inner, upper)
	} else {
		it.inner.Seek(upper)
	}
	return visited, skipped, nil, it.inner.Error()
}

func (it *snapshotBoundIterator) Key() []byte {
	if !it.begin() {
		return nil
	}
	defer it.endOperation()
	return it.inner.Key()
}

func (it *snapshotBoundIterator) Value() []byte {
	if !it.begin() {
		return nil
	}
	defer it.endOperation()
	return it.inner.Value()
}

func (it *snapshotBoundIterator) KeyCopy(dst []byte) []byte {
	if !it.begin() {
		return dst[:0]
	}
	defer it.endOperation()
	return it.inner.KeyCopy(dst)
}

func (it *snapshotBoundIterator) ValueCopy(dst []byte) []byte {
	if !it.begin() {
		return dst[:0]
	}
	defer it.endOperation()
	return it.inner.ValueCopy(dst)
}

func (it *snapshotBoundIterator) Error() error {
	if !it.begin() {
		return backenddb.ErrClosed
	}
	defer it.endOperation()
	return it.inner.Error()
}

func (it *snapshotBoundIterator) Close() error {
	if it == nil {
		return nil
	}
	it.closed.Store(true)
	it.closeOnce.Do(func() {
		if it.cow {
			it.moveMu.Lock()
			defer it.moveMu.Unlock()
		}
		if it.inner != nil {
			it.closeErr = it.inner.Close()
			it.inner = nil
		}
		owner := it.owner
		it.owner = nil
		if owner != nil {
			owner.iteratorMu.Lock()
			shouldFinalize := false
			if owner.cachingSnapshotBody != nil {
				if it.cow {
					if it.previous != nil {
						it.previous.next = it.next
					} else {
						owner.cowIterators = it.next
					}
					if it.next != nil {
						it.next.previous = it.previous
					}
					it.previous, it.next = nil, nil
					owner.cowIteratorCount--
				} else {
					delete(owner.iterators, it)
				}
				shouldFinalize = owner.closed.Load() && len(owner.iterators) == 0 && owner.cowIteratorCount == 0
			}
			owner.iteratorMu.Unlock()
			if shouldFinalize {
				it.closeErr = errors.Join(it.closeErr, owner.finalizeCloseIfUnreferenced())
			}
		}
		it.lease.Close()
	})
	return it.closeErr
}

func (it *snapshotBoundIterator) Domain() ([]byte, []byte) { return it.start, it.end }
