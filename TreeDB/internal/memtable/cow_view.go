package memtable

import (
	"math/bits"
	"sync"
	"unsafe"

	btree "github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
)

// COWView is an independently closable pin. Close races safely with Get/Seek
// and cursor traversal. No published-header Copy or mutable traversal occurs.
type COWView struct {
	mu           sync.Mutex
	root         *COWRoot
	leaseStorage cowViewReleaseLease
}

func (r *COWRoot) Acquire(extraBytes uint64) (*COWView, error) {
	if !r.RetainOwned() {
		return nil, ErrCOWClosed
	}
	b := r.generation.budget
	charge, ok := cowAdd(cowAllocation(uint64(unsafe.Sizeof(COWView{}))), extraBytes)
	if !ok {
		retired := r.Release()
		retired.Drain()
		return nil, ErrCOWCapacity
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		retired := r.Release()
		retired.Drain()
		return nil, ErrCOWClosed
	}
	if b.stats.Views >= b.limits.MaxViews || !b.addLocked(charge) {
		b.mu.Unlock()
		retired := r.Release()
		retired.Drain()
		return nil, ErrCOWCapacity
	}
	b.stats.Views++
	// Admission and the generation pin are complete. Allocate the admitted
	// wrapper outside the budget lock; the retained reference from RetainOwned
	// keeps the root alive even if its previous owners or the budget close
	// before allocation completes.
	b.mu.Unlock()
	return &COWView{root: r, leaseStorage: cowViewReleaseLease{budget: b, charge: charge}}, nil
}

func (v *COWView) Get(key []byte) (COWRecord, bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.root == nil {
		return COWRecord{}, false, ErrCOWClosed
	}
	r, ok := v.root.Get(key)
	return r, ok, nil
}

// ReleaseWithWork transfers original generation retirement and the admitted
// view allocation lease. The caller clears its view/cursor aliases before
// consuming that receipt. It performs no resource callback or capacity refund.
func (v *COWView) ReleaseWithWork(w *iterator.OrdinalScanWork) (COWRetirement, bool, error) {
	if w != nil && !w.Reserve(3, 2*uint64(unsafe.Sizeof(COWView{}))+
		2*uint64(unsafe.Sizeof(COWRoot{}))+2*uint64(unsafe.Sizeof(cowGeneration{}))+
		2*uint64(unsafe.Sizeof(COWBudget{}))) {
		return COWRetirement{}, false, nil
	}
	v.mu.Lock()
	r := v.root
	if r == nil {
		v.mu.Unlock()
		return COWRetirement{}, true, nil
	}
	v.root = nil
	lease := &v.leaseStorage
	v.mu.Unlock()
	v = nil
	retirement := r.Release()
	r = nil
	b := lease.budget
	b.mu.Lock()
	b.stats.Views--
	b.stats.DeferredBytes += lease.charge
	b.updateFastHeadroomLocked()
	b.mu.Unlock()
	retirement.viewLease = lease
	return retirement, true, nil
}

// Release delegates the ordinary API to the same physical retirement stages.
func (v *COWView) Release() COWRetirement {
	retirement, _, _ := v.ReleaseWithWork(nil)
	return retirement
}

func (v *COWView) Close() {
	_ = v.CloseAndPutIdleReadScratch3(nil, [3]*COWExternalLease{})
}

// CloseAndPutIdleReadScratch3 closes the view and, when value is non-nil,
// attempts to park caller-owned read scratch under the same budget mutex
// acquisition. It always closes the view; when it returns false, the caller
// retains its original leases and must restore or close them.
func (v *COWView) CloseAndPutIdleReadScratch3(value any, leases [3]*COWExternalLease) bool {
	if v == nil {
		return false
	}
	v.mu.Lock()
	r := v.root
	if r == nil {
		v.mu.Unlock()
		return false
	}
	v.root = nil
	lease := &v.leaseStorage
	v.mu.Unlock()
	v = nil
	retirement := r.Release()
	r = nil
	b := lease.budget
	parked := false
	if retirement.generation == nil {
		b.mu.Lock()
		if value != nil {
			parked = b.putIdleReadScratch3Locked(value, leases)
		}
		if !lease.closed {
			lease.closed = true
			charge := lease.charge
			lease.charge = 0
			b.stats.Views--
			b.stats.TotalBytes -= charge
			b.releaseControlLocked()
			b.updateFastHeadroomLocked()
		}
		b.mu.Unlock()
		b.releaseMaintenanceReservation()
		return parked
	}
	b.mu.Lock()
	if value != nil {
		parked = b.putIdleReadScratch3Locked(value, leases)
	}
	b.stats.Views--
	b.stats.DeferredBytes += lease.charge
	b.updateFastHeadroomLocked()
	b.mu.Unlock()
	retirement.viewLease = lease
	retirement.Drain()
	return parked
}

// COWCursor owns its own view, so closing the creating cut/view does not revoke
// it. Record returns immutable strings, avoiding per-entry defensive copies.
// One cursor serializes Next/Seek/Record/Close; independent cursors read together.
type COWCursor struct {
	mu                                    sync.Mutex
	view                                  *COWView
	iter                                  btree.MapIter[string, cowValue]
	ordered                               cowOrderedCursor
	delta                                 []cowDeltaEntry
	l1                                    *cowDeltaL1
	bulk                                  *cowBulkRuns
	bulkIdx                               [cowBulkMaxRuns]int
	bulkValidMask                         uint32
	bulkStepMask                          uint32
	deltaIdx                              int
	l1Chunk, l1Entry                      int
	record                                COWRecord
	rawValid, orderedValid, rawSelected   bool
	deltaValid, l1Valid                   bool
	hasDelta                              bool
	stepL0, stepL1, stepTree              bool
	start, end                            string
	bounded, lowerBounded, valid, reverse bool
	stickyActive                          bool
	stickyRun                             uint8
	stickyHasBound                        bool
	stickyBound                           string
}

func (r *COWRoot) Cursor(start, end []byte) (*COWCursor, error) {
	return r.CursorWithExtraBytes(start, end, 0)
}

// Charge every discarded stack backing, not only its retained final capacity.
// Through 32 frames Go doubles capacity. For larger synthetic heights, Go1.26
// nextslicecap grows by at least 1.25 and at most 2; allocator/header rounding
// adds slack. Eight times the rounded 2*height backing bounds the geometric
// sum (the unrounded sum is at most five times the final backing). Degree-32
// trees on supported int cardinalities never need this conservative tail.
func cowCursorStackCharge(height int) (uint64, bool) {
	if height < 1 {
		return 0, true
	}
	frame := 2 * uint64(unsafe.Sizeof(uintptr(0)))
	if height > 32 {
		if uint64(height) > (^uint64(0)-16)/(2*frame) {
			return 0, false
		}
		last := cowAllocation(2*uint64(height)*frame + 16)
		if last > ^uint64(0)/8 {
			return 0, false
		}
		return 8 * last, true
	}
	var sum uint64
	for capacity := 1; ; capacity *= 2 {
		var ok bool
		sum, ok = cowAdd(sum, cowAllocation(uint64(capacity)*frame))
		if !ok {
			return 0, false
		}
		if capacity >= height {
			return sum, true
		}
	}
}

// CursorWithExtraBytes reserves an existing iterator adapter's wrapper and
// copied domain bounds in the same view admission as the cursor itself.
func (r *COWRoot) CursorWithExtraBytes(start, end []byte, extraBytes uint64) (*COWCursor, error) {
	return r.cursorWithExtraBytes(start, end, extraBytes, false)
}

// ReverseCursorWithExtraBytes uses the same admitted immutable tree/view owner
// and bounded traversal stack, moving Last/Prev without materializing records.
func (r *COWRoot) ReverseCursorWithExtraBytes(start, end []byte, extraBytes uint64) (*COWCursor, error) {
	return r.cursorWithExtraBytes(start, end, extraBytes, true)
}
func (r *COWRoot) cursorWithExtraBytes(start, end []byte, extraBytes uint64, reverse bool) (*COWCursor, error) {
	stack, ok := cowCursorStackCharge(r.Height())
	if !ok {
		return nil, ErrCOWCapacity
	}
	if r.ordered != nil {
		orderedStack, fits := cowOrderedCursorStackCharge(r.ordered)
		if !fits {
			return nil, ErrCOWCapacity
		}
		stack, ok = cowAdd(stack, orderedStack)
		if !ok {
			return nil, ErrCOWCapacity
		}
	}
	extra, ok := cowAdd(cowAllocation(uint64(unsafe.Sizeof(COWCursor{}))), stack)
	if !ok {
		return nil, ErrCOWCapacity
	}
	extra, ok = cowAdd(extra, cowAllocation(uint64(len(end))))
	if !ok {
		return nil, ErrCOWCapacity
	}
	if reverse {
		extra, ok = cowAdd(extra, cowAllocation(uint64(len(start))))
		if !ok {
			return nil, ErrCOWCapacity
		}
	}
	extra, ok = cowAdd(extra, extraBytes)
	if !ok {
		return nil, ErrCOWCapacity
	}
	v, err := r.Acquire(extra)
	if err != nil {
		return nil, err
	}
	c := &COWCursor{view: v, iter: r.tree.Iter(), delta: r.delta, l1: r.l1, bulk: r.bulk, hasDelta: r.hasDelta(), end: string(end), bounded: end != nil, reverse: reverse}
	if r.ordered != nil {
		c.ordered = r.ordered.cursor()
	}
	if reverse {
		c.start = string(start)
		c.lowerBounded = start != nil
		c.seekReverse(nil)
	} else {
		c.rawValid = cowIteratorSeek(r.tree, &c.iter, start)
		c.orderedValid = c.ordered.seekGE(start)
		if c.hasDelta {
			if len(c.delta) > 0 {
				c.deltaIdx = cowDeltaSeekGE(c.delta, start)
				c.deltaValid = c.deltaIdx < len(c.delta)
			}
			if c.l1 != nil {
				c.l1Chunk, c.l1Entry, c.l1Valid = c.l1.seekGE(start)
			}
			c.seekBulkGE(start)
		}
		c.selectRecord()
		c.checkEnd()
	}
	return c, nil
}

func (c *COWCursor) seekBulkGE(key []byte) {
	c.bulkValidMask = 0
	if c.bulk == nil {
		return
	}
	for i := range c.bulk.runs {
		entries := c.bulk.runs[i].entries
		idx := 0
		if len(key) > 0 {
			idx = cowDeltaSeekGE(entries, key)
		}
		c.bulkIdx[i] = idx
		if idx < len(entries) {
			c.bulkValidMask |= uint32(1) << uint(i)
		}
	}
}

func (c *COWCursor) seekBulkLE(key []byte) {
	c.bulkValidMask = 0
	if c.bulk == nil {
		return
	}
	for i := range c.bulk.runs {
		entries := c.bulk.runs[i].entries
		idx := cowDeltaSeekLE(entries, key)
		c.bulkIdx[i] = idx
		if idx >= 0 {
			c.bulkValidMask |= uint32(1) << uint(i)
		}
	}
}

func (c *COWCursor) seekBulkLTString(end string) {
	c.bulkValidMask = 0
	if c.bulk == nil {
		return
	}
	for i := range c.bulk.runs {
		entries := c.bulk.runs[i].entries
		idx := cowDeltaSeekLTString(entries, end)
		c.bulkIdx[i] = idx
		if idx >= 0 {
			c.bulkValidMask |= uint32(1) << uint(i)
		}
	}
}

func (c *COWCursor) seekBulkLast() {
	c.bulkValidMask = 0
	if c.bulk == nil {
		return
	}
	for i := range c.bulk.runs {
		idx := len(c.bulk.runs[i].entries) - 1
		c.bulkIdx[i] = idx
		if idx >= 0 {
			c.bulkValidMask |= uint32(1) << uint(i)
		}
	}
}

func (v *COWView) Cursor(start, end []byte) (*COWCursor, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.root == nil {
		return nil, ErrCOWClosed
	}
	return v.root.Cursor(start, end)
}
func (c *COWCursor) checkEnd() {
	if c.valid && ((c.bounded && c.record.Key >= c.end) || (c.reverse && c.lowerBounded && c.record.Key < c.start)) {
		c.valid = false
	}
}

func (c *COWCursor) selectRecord() {
	c.stickyActive = false
	if c.hasDelta {
		c.orderedValid = false
		c.rawSelected = false
		c.stepL0, c.stepL1, c.stepTree = false, false, false
		c.bulkStepMask = 0
		c.record = COWRecord{}

		var bestKey string
		var bestVal cowValue
		bestRaw := false
		found := false

		// Evaluate in ascending priority order (tree, bulk[0..len-1], L1, L0)
		// so ties overwrite with higher-precedence value (L0 > L1 > bulk > tree).
		if c.rawValid {
			bestKey = c.iter.Key()
			bestVal = c.iter.Value()
			found = true
			c.stepTree = true
		}
		for m := c.bulkValidMask; m != 0; {
			r := bits.TrailingZeros32(m)
			bit := uint32(1) << uint(r)
			m &^= bit
			e := c.bulk.runs[r].entries[c.bulkIdx[r]]
			if !found {
				bestKey, bestVal, bestRaw, found = e.key, e.value, c.bulk.runs[r].rawInline, true
				c.bulkStepMask = bit
			} else if e.key == bestKey {
				bestVal, bestRaw = e.value, c.bulk.runs[r].rawInline
				c.bulkStepMask |= bit
			} else if (!c.reverse && e.key < bestKey) || (c.reverse && e.key > bestKey) {
				bestKey, bestVal, bestRaw = e.key, e.value, c.bulk.runs[r].rawInline
				c.stepTree = false
				c.bulkStepMask = bit
			}
		}
		if c.l1Valid {
			e := c.l1.chunks[c.l1Chunk].entries[c.l1Entry]
			if !found {
				bestKey, bestVal, bestRaw, found = e.key, e.value, false, true
				c.stepL1 = true
			} else if e.key == bestKey {
				bestVal, bestRaw = e.value, false
				c.stepL1 = true
			} else if (!c.reverse && e.key < bestKey) || (c.reverse && e.key > bestKey) {
				bestKey, bestVal, bestRaw = e.key, e.value, false
				c.stepTree = false
				c.bulkStepMask = 0
				c.stepL1 = true
			}
		}
		if c.deltaValid {
			e := c.delta[c.deltaIdx]
			if !found {
				bestKey, bestVal, bestRaw, found = e.key, e.value, false, true
				c.stepL0 = true
			} else if e.key == bestKey {
				bestVal, bestRaw = e.value, false
				c.stepL0 = true
			} else if (!c.reverse && e.key < bestKey) || (c.reverse && e.key > bestKey) {
				bestKey, bestVal, bestRaw = e.key, e.value, false
				c.stepTree = false
				c.bulkStepMask = 0
				c.stepL1 = false
				c.stepL0 = true
			}
		}
		c.valid = found
		if found {
			if bestRaw {
				c.record = cowRawInlineRecord(bestKey, bestVal)
			} else {
				c.record = bestVal.record(bestKey)
			}
			if !c.reverse && !c.stepTree && !c.stepL1 && !c.stepL0 && bits.OnesCount32(c.bulkStepMask) == 1 {
				r := uint8(bits.TrailingZeros32(c.bulkStepMask))
				hasBound := c.bounded
				bound := c.end
				if c.rawValid {
					k := c.iter.Key()
					if !hasBound || k < bound {
						hasBound, bound = true, k
					}
				}
				if c.l1Valid {
					k := c.l1.chunks[c.l1Chunk].entries[c.l1Entry].key
					if !hasBound || k < bound {
						hasBound, bound = true, k
					}
				}
				if c.deltaValid {
					k := c.delta[c.deltaIdx].key
					if !hasBound || k < bound {
						hasBound, bound = true, k
					}
				}
				for m := c.bulkValidMask &^ c.bulkStepMask; m != 0; {
					o := bits.TrailingZeros32(m)
					m &^= uint32(1) << uint(o)
					k := c.bulk.runs[o].entries[c.bulkIdx[o]].key
					if !hasBound || k < bound {
						hasBound, bound = true, k
					}
				}
				c.stickyActive = true
				c.stickyRun = r
				c.stickyHasBound = hasBound
				c.stickyBound = bound
			}
		}
		return
	}
	ordered, ord := c.ordered.current()
	c.orderedValid = c.orderedValid && ord
	c.rawSelected = c.rawValid && (!c.orderedValid || (!c.reverse && c.iter.Key() <= ordered.Key) || (c.reverse && c.iter.Key() >= ordered.Key))
	c.valid = c.rawValid || c.orderedValid
	c.record = COWRecord{}
	if c.rawSelected {
		c.record = c.iter.Value().record(c.iter.Key())
	} else if c.orderedValid {
		c.record = ordered
	}
}
func (c *COWCursor) Seek(key []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.view == nil {
		return ErrCOWClosed
	}
	if c.reverse {
		c.seekReverse(key)
		return nil
	}
	c.rawValid = cowIteratorSeek(c.view.root.tree, &c.iter, key)
	c.orderedValid = c.ordered.seekGE(key)
	if c.hasDelta {
		if len(c.delta) > 0 {
			c.deltaIdx = cowDeltaSeekGE(c.delta, key)
			c.deltaValid = c.deltaIdx < len(c.delta)
		}
		if c.l1 != nil {
			c.l1Chunk, c.l1Entry, c.l1Valid = c.l1.seekGE(key)
		}
		c.seekBulkGE(key)
	}
	c.selectRecord()
	c.checkEnd()
	return nil
}
func (c *COWCursor) advanceLocked() {
	if c.stickyActive {
		r := c.stickyRun
		run := &c.bulk.runs[r]
		entries := run.entries
		idx := c.bulkIdx[r] + 1
		if idx < len(entries) {
			e := entries[idx]
			if !c.stickyHasBound || e.key < c.stickyBound {
				c.bulkIdx[r] = idx
				if run.rawInline {
					c.record = cowRawInlineRecord(e.key, e.value)
				} else {
					c.record = e.value.record(e.key)
				}
				return
			}
		}
		c.stickyActive = false
		c.bulkIdx[r] = idx
		if idx >= len(entries) {
			c.bulkValidMask &^= uint32(1) << r
		}
		c.selectRecord()
		c.checkEnd()
		return
	}
	if c.hasDelta {
		if c.stepL0 {
			if c.reverse {
				c.deltaIdx--
				c.deltaValid = c.deltaIdx >= 0
			} else {
				c.deltaIdx++
				c.deltaValid = c.deltaIdx < len(c.delta)
			}
		}
		if c.stepL1 {
			if c.reverse {
				c.l1Chunk, c.l1Entry, c.l1Valid = c.l1.prevPos(c.l1Chunk, c.l1Entry)
			} else {
				c.l1Chunk, c.l1Entry, c.l1Valid = c.l1.nextPos(c.l1Chunk, c.l1Entry)
			}
		}
		for m := c.bulkStepMask; m != 0; {
			r := bits.TrailingZeros32(m)
			bit := uint32(1) << uint(r)
			m &^= bit
			if c.reverse {
				c.bulkIdx[r]--
				if c.bulkIdx[r] < 0 {
					c.bulkValidMask &^= bit
				}
			} else {
				c.bulkIdx[r]++
				if c.bulkIdx[r] >= len(c.bulk.runs[r].entries) {
					c.bulkValidMask &^= bit
				}
			}
		}
		if c.stepTree {
			if c.reverse {
				c.rawValid = c.iter.Prev()
			} else {
				c.rawValid = c.iter.Next()
			}
		}
	} else if c.rawSelected {
		if c.reverse {
			c.rawValid = c.iter.Prev()
		} else {
			c.rawValid = c.iter.Next()
		}
	} else {
		if c.reverse {
			c.orderedValid = c.ordered.prev()
		} else {
			c.orderedValid = c.ordered.next()
		}
	}
	c.selectRecord()
	c.checkEnd()
}

func (c *COWCursor) Next() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.view == nil {
		return ErrCOWClosed
	}
	if c.valid {
		c.advanceLocked()
	}
	return nil
}

// NextRecord advances the cursor by one entry and returns the resulting record
// under a single lock acquisition.
func (c *COWCursor) NextRecord() (COWRecord, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.view == nil {
		return COWRecord{}, false, ErrCOWClosed
	}
	if c.valid {
		c.advanceLocked()
	}
	if !c.valid {
		return COWRecord{}, false, nil
	}
	return c.record, true, nil
}

// ForEach iterates all remaining records from the cursor's current position
// under a single lock acquisition. When scanning forward across bulk runs, it
// uses a winner-stickiness upper bound (nextBound) to emit contiguous runs
// from a single winning bulk slice without per-key mutex or multi-run merge
// overhead.
func (c *COWCursor) ForEach(fn func(COWRecord) error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.view == nil {
		return ErrCOWClosed
	}
	if !c.valid {
		return nil
	}
	if !c.reverse && c.hasDelta {
		for c.valid {
			if !c.stepTree && !c.stepL1 && !c.stepL0 && bits.OnesCount32(c.bulkStepMask) == 1 {
				r := bits.TrailingZeros32(c.bulkStepMask)
				bit := uint32(1) << uint(r)
				hasBound := c.bounded
				bound := c.end
				if c.rawValid {
					k := c.iter.Key()
					if !hasBound || k < bound {
						hasBound, bound = true, k
					}
				}
				if c.l1Valid {
					k := c.l1.chunks[c.l1Chunk].entries[c.l1Entry].key
					if !hasBound || k < bound {
						hasBound, bound = true, k
					}
				}
				if c.deltaValid {
					k := c.delta[c.deltaIdx].key
					if !hasBound || k < bound {
						hasBound, bound = true, k
					}
				}
				for m := c.bulkValidMask &^ bit; m != 0; {
					o := bits.TrailingZeros32(m)
					m &^= uint32(1) << uint(o)
					k := c.bulk.runs[o].entries[c.bulkIdx[o]].key
					if !hasBound || k < bound {
						hasBound, bound = true, k
					}
				}
				if err := fn(c.record); err != nil {
					return err
				}
				run := &c.bulk.runs[r]
				entries := run.entries
				rawInline := run.rawInline
				idx := c.bulkIdx[r] + 1
				for idx < len(entries) {
					e := entries[idx]
					if hasBound && e.key >= bound {
						break
					}
					var rec COWRecord
					if rawInline {
						rec = cowRawInlineRecord(e.key, e.value)
					} else {
						rec = e.value.record(e.key)
					}
					if err := fn(rec); err != nil {
						c.bulkIdx[r] = idx
						c.selectRecord()
						c.checkEnd()
						return err
					}
					idx++
				}
				c.bulkIdx[r] = idx
				if idx >= len(entries) {
					c.bulkValidMask &^= bit
				}
				c.selectRecord()
				c.checkEnd()
				continue
			}
			if err := fn(c.record); err != nil {
				return err
			}
			c.advanceLocked()
		}
		return nil
	}
	for c.valid {
		if err := fn(c.record); err != nil {
			return err
		}
		c.advanceLocked()
	}
	return nil
}
func (c *COWCursor) seekReverse(key []byte) {
	if key == nil || (c.bounded && cowKeyCompare(c.end, key) <= 0) {
		if c.bounded {
			if c.iter.Seek(c.end) {
				c.rawValid = c.iter.Prev()
			} else {
				c.rawValid = c.iter.Last()
			}
			c.orderedValid = c.ordered.seekLE([]byte(c.end))
			if r, ok := c.ordered.current(); ok && r.Key >= c.end {
				c.orderedValid = c.ordered.prev()
			}
			if c.hasDelta {
				if len(c.delta) > 0 {
					c.deltaIdx = cowDeltaSeekLTString(c.delta, c.end)
					c.deltaValid = c.deltaIdx >= 0
				}
				if c.l1 != nil {
					c.l1Chunk, c.l1Entry, c.l1Valid = c.l1.seekLTString(c.end)
				}
				c.seekBulkLTString(c.end)
			}
		} else {
			c.rawValid = c.iter.Last()
			c.orderedValid = c.ordered.last()
			if c.hasDelta {
				if len(c.delta) > 0 {
					c.deltaIdx = len(c.delta) - 1
					c.deltaValid = c.deltaIdx >= 0
				}
				if c.l1 != nil {
					c.l1Chunk, c.l1Entry, c.l1Valid = c.l1.seekLT(nil)
				}
				c.seekBulkLast()
			}
		}
	} else if cowIteratorSeek(c.view.root.tree, &c.iter, key) {
		c.rawValid = true
		if cowKeyCompare(c.iter.Key(), key) > 0 {
			c.rawValid = c.iter.Prev()
		}
		c.orderedValid = c.ordered.seekLE(key)
		if c.hasDelta {
			if len(c.delta) > 0 {
				c.deltaIdx = cowDeltaSeekLE(c.delta, key)
				c.deltaValid = c.deltaIdx >= 0
			}
			if c.l1 != nil {
				c.l1Chunk, c.l1Entry, c.l1Valid = c.l1.seekLE(key)
			}
			c.seekBulkLE(key)
		}
	} else {
		c.rawValid = c.iter.Last()
		c.orderedValid = c.ordered.seekLE(key)
		if c.hasDelta {
			if len(c.delta) > 0 {
				c.deltaIdx = cowDeltaSeekLE(c.delta, key)
				c.deltaValid = c.deltaIdx >= 0
			}
			if c.l1 != nil {
				c.l1Chunk, c.l1Entry, c.l1Valid = c.l1.seekLE(key)
			}
			c.seekBulkLE(key)
		}
	}
	c.selectRecord()
	c.checkEnd()
}
func (c *COWCursor) Record() (COWRecord, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.view == nil {
		return COWRecord{}, false, ErrCOWClosed
	}
	if !c.valid {
		return COWRecord{}, false, nil
	}
	return c.record, true, nil
}
func (c *COWCursor) Close() {
	c.mu.Lock()
	v := c.view
	c.view = nil
	c.valid = false
	c.iter = btree.MapIter[string, cowValue]{}
	c.ordered.clear()
	c.delta = nil
	c.l1 = nil
	c.bulk = nil
	c.bulkIdx = [cowBulkMaxRuns]int{}
	c.bulkValidMask = 0
	c.bulkStepMask = 0
	c.deltaIdx = 0
	c.l1Chunk, c.l1Entry = 0, 0
	c.deltaValid, c.l1Valid, c.hasDelta = false, false, false
	c.stepL0, c.stepL1, c.stepTree = false, false, false
	c.record = COWRecord{}
	c.end = ""
	c.start = ""
	c.stickyActive = false
	c.stickyHasBound = false
	c.stickyBound = ""
	c.mu.Unlock()
	if v != nil {
		v.Close()
	}
}
