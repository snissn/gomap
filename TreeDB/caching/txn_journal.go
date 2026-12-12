package caching

import (
	"unsafe"

	"errors"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
)

var (
	ErrTxnTooOld       = txnhistory.ErrTooOld
	ErrTxnIteratorOpen = errors.New("treedb: mutation with open transaction iterator")
)

type txnJournal = txnhistory.History
type txnMutationOwner = txnhistory.Prepared

// txnJournalControlCharge includes the same external lease wrapper as New.
func txnJournalControlCharge(n int) uint64 {
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	for _, size := range txnhistory.ControlAllocationSizes(n) {
		charge += memtable.COWAllocationCharge(size)
	}
	return charge
}

const (
	defaultTxnJournalCapacity = 4096
	maxTxnJournalCapacity     = 65536
	defaultCOWInFlightBudget  = 64 << 20
)

func (c *cowCache) txnJournalCapacity() int {
	limit := c.budget.Limits().MaxInFlightBytes
	maxCharge := limit / 16
	n := defaultTxnJournalCapacity
	// Preserve the 4096-slot ring for DefaultCOWLimits() (64 MiB) and smaller
	// test budgets, while scaling up to 65536 slots for larger budgets such as
	// StandaloneCOWMemtableLimits() (1 GiB) within the same 1/16 control cap.
	if limit > defaultCOWInFlightBudget {
		for n < maxTxnJournalCapacity && txnJournalControlCharge(n*2) <= maxCharge {
			n *= 2
		}
	}
	for n > 8 && txnJournalControlCharge(n) > maxCharge {
		n /= 2
	}
	return n
}

func (c *cowCache) ensureTxnJournal() error {
	if c.journal != nil || c.txnOwner == nil {
		if c.journal != nil {
			c.journalReady.Store(true)
		}
		return nil
	}
	n := c.txnJournalCapacity()
	var err error
	c.journal, err = txnhistory.New(n, c.budget.Limits().MaxInFlightBytes/8, func(a, b, d, e, f uint64) (txnhistory.Lease, error) {
		var charge uint64
		for _, size := range [5]uint64{a, b, d, e, f} {
			part := memtable.COWAllocationCharge(size)
			if part > ^uint64(0)-charge {
				return nil, memtable.ErrCOWCapacity
			}
			charge += part
		}
		return c.budget.AcquireExternal(charge)
	})
	if err == nil && c.journal != nil {
		c.journalReady.Store(true)
	}
	return err
}
func (tx *ConditionalTxn) validateCOWJournal() error {
	j := tx.db.cow.journal
	if err := j.Check(tx.startSeq); err != nil {
		return err
	}
	if j.BarrierConflict(tx.startSeq) {
		return backenddb.ErrConcurrentModification
	}
	for _, r := range tx.reads {
		if j.PointChanged(tx.startSeq, r.key) {
			return backenddb.ErrConcurrentModification
		}
	}
	for _, w := range tx.batch.entries {
		if j.PointChanged(tx.startSeq, w.Key) {
			return backenddb.ErrConcurrentModification
		}
	}
	for _, r := range tx.cow.ranges {
		if j.RangeChanged(tx.startSeq, r.start, r.end) {
			return backenddb.ErrConcurrentModification
		}
	}
	return nil
}

func (c *cowCache) updateTxnStats() {
	if c.journal == nil {
		return
	}
	n, bytes, floor := c.journal.State()
	points, ranges, _ := c.journal.Counts()
	c.journalCount.Store(uint64(n))
	c.journalBytes.Store(bytes)
	c.journalFloor.Store(floor)
	c.journalPoints.Store(uint64(points))
	c.journalRanges.Store(uint64(ranges))
	s := c.journal.BarrierStats()
	if s.Active || s.EffectCapacity != 0 || s.ByteCapacity != 0 || s.LogicalReplacement != 0 || s.Conflicts != 0 || c.journalBarrierActive.Load() {
		c.journalBarrierActive.Store(s.Active)
		c.journalBarrierEffects.Store(s.EffectCapacity)
		c.journalBarrierBytes.Store(s.ByteCapacity)
		c.journalBarrierReplacement.Store(s.LogicalReplacement)
		c.journalBarrierConflicts.Store(s.Conflicts)
	}
}
