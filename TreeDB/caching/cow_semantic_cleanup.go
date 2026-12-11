package caching

import (
	"context"

	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

// Queue metadata is part of the original admitted cowCache control. Only the
// existing flushLoop consumes it. The same latch serializes enqueue, active-cut
// withdrawal and the cleanup-only worker's terminal decision.
func (c *cowCache) enqueueSemanticLocked(record *rootpublication.SemanticCleanup) {
	if record == nil {
		return
	}
	if !record.EnqueueOnce() {
		panic("semantic cleanup record transferred twice")
	}
	if c.semanticEnqueued == ^uint64(0) {
		panic("semantic cleanup frontier exhausted")
	}
	c.semanticEnqueued++
	record.Next = nil
	if c.semanticTail == nil {
		c.semanticHead = record
	} else {
		c.semanticTail.Next = record
	}
	c.semanticTail = record
}
func (c *cowCache) wakeSemanticCleanup() {
	if c == nil || c.flushWake == nil {
		return
	}
	if c.semanticWakePending.Load() {
		return
	}
	if c.semanticWakePending.Swap(true) {
		return
	}
	wakeSemanticCleanup(c.flushWake)
}

func wakeSemanticCleanup(wake chan struct{}) {
	if wake != nil {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

func (cut *cowReadCut) detachSemanticState() (c *cowCache, semantic, frozen, projection *rootpublication.SemanticCleanup) {
	c = cut.cache
	cut.cache = nil
	// Native Release only detaches one original record. It cannot traverse
	// catalogs, invoke destructors, block, or allocate.
	// No capture remains at last-cut retirement, so no initializer can hold
	// this slot. Detach before Release; enqueue on the original cleanup owner.
	if cut.catalogProjection.state != nil {
		state := cut.catalogProjection.state
		cut.catalogProjection.state = nil
		projection = state.Release()
	}
	if cut.semanticRootSet != nil {
		semantic = cut.semanticRootSet.Release()
		cut.semanticRootSet = nil
	}
	if cut.frozenSemanticRootSet != nil {
		frozen = cut.frozenSemanticRootSet.Release()
		cut.frozenSemanticRootSet = nil
	}
	return c, semantic, frozen, projection
}

func (c *cowCache) finishSemanticStateRelease(semantic, frozen, projection *rootpublication.SemanticCleanup) {
	var refund *memtable.COWExternalLease
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(semantic)
	c.enqueueSemanticLocked(frozen)
	c.enqueueSemanticLocked(projection)
	// Enqueue MUST precede the last cut leaving the terminal predicate.
	remaining := c.activeCuts.Add(-1)
	if c.flushWake == nil && c.closeCleanupDone && c.readClosed.Load() && c.activeCuts.Load() == 0 && c.semanticHead == nil && c.semanticFailed == nil && !c.semanticRunning && (c.prefix == nil || !c.prefix.AcceptedCleanupFailed()) {
		refund = c.lease
		c.lease = nil
	}
	// Raw publications and retained semantic edges need no worker turn. The
	// final closed cut must still wake the cleanup-only worker even without a
	// record, so it can make the serialized terminal decision.
	needWake := semantic != nil || frozen != nil || projection != nil || (remaining == 0 && c.readClosed.Load())
	c.semanticMu.Unlock()
	if needWake {
		c.wakeSemanticCleanup()
	}
	if refund != nil {
		c.closePhysicalReader()
		c.clearRecycledCut()
	}
	refund.Close()
}

func (cut *cowReadCut) releaseSemanticState() {
	c, semantic, frozen, projection := cut.detachSemanticState()
	if c != nil {
		c.finishSemanticStateRelease(semantic, frozen, projection)
	}
}

func retainCOWSemanticState(cut *cowReadCut) {
	if cut.semanticRootSet != nil {
		cut.semanticRootSet.Retain()
	}
	if cut.frozenSemanticRootSet != nil {
		cut.frozenSemanticRootSet.Retain()
	}
}

func (db *DB) drainSemanticCleanup() {
	db.drainSemanticCleanupWithGID(0)
}

func (db *DB) drainSemanticCleanupWithGID(workerGID uint64) {
	c := db.cow
	if c == nil {
		return
	}
	// One synchronous drain keeps the same caller identity. Scope the original
	// marker to this invocation, including completion refunds, never flushLoop:
	// the same worker may publish again after this function returns.
	guard := db.ownedCloseGuard
	entered := false
	defer func() {
		if entered {
			guard.LeaveCleanup()
		}
	}()
	c.semanticMu.Lock()
	record := c.semanticHead
	if record == nil {
		c.semanticWakePending.Store(false)
		c.semanticMu.Unlock()
		return
	}
	c.semanticHead = record.Next
	if c.semanticHead == nil {
		c.semanticTail = nil
	}
	record.Next = nil
	c.semanticRunning = true
	c.semanticMu.Unlock()
	for {
		// Guard actual destruction AND the synchronous NotifyError callback. Close
		// from this caller must refuse before public/cache waits on this worker.
		var completion rootpublication.SemanticCleanupCompletion
		var err error
		if !entered {
			err = guard.EnterCleanupWithGoroutineID(workerGID)
			if err == nil {
				entered = true
			}
		}
		if err == nil {
			completion, err = record.Finish()
			if err != nil {
				c.semanticMu.Lock()
				if c.prefix != nil {
					c.prefix.PoisonAccepted(err)
				}
				c.semanticMu.Unlock()
				db.retainOriginalCleanupError(err)
				if db.notifyError != nil {
					db.notifyError(err)
				}
			}
		} else {
			// No protected callback scope exists on this protocol failure. Publish the
			// terminal error and wake prefix waiters without recursively notifying.
			c.semanticMu.Lock()
			if c.prefix != nil {
				c.prefix.PoisonAccepted(err)
			}
			c.semanticMu.Unlock()
			db.retainOriginalCleanupError(err)
		}
		if err != nil {
			c.semanticMu.Lock()
			// Parking retains this SAME record, Work, failure and charge. Future
			// wakes drain eligible siblings; this record is never runnable again.
			if record.Err == nil {
				record.Err = err
			}
			record.Next = c.semanticFailed
			c.semanticFailed = record
			c.semanticMu.Unlock()
		}
		// The record can be embedded in the refunded EngineVersion. No record
		// or Work access may follow completion of the independent receipt.
		record = nil
		completion.Complete()
		c.semanticMu.Lock()
		c.semanticCompleted++
		if c.semanticWaiters > 0 {
			c.semanticCond.Broadcast()
		}
		record = c.semanticHead
		if record == nil {
			c.semanticRunning = false
			c.semanticWakePending.Store(false)
			c.semanticMu.Unlock()
			return
		}
		c.semanticHead = record.Next
		if c.semanticHead == nil {
			c.semanticTail = nil
		}
		record.Next = nil
		c.semanticMu.Unlock()
	}
}

// Join only work already transferred after the producer's checkpoint. The
// existing FIFO flush worker remains the sole destructor; retained cuts and
// cleanup queued by later producers are outside this fixed frontier.
func (c *cowCache) hasPendingSemanticCleanup() bool {
	if c == nil {
		return false
	}
	c.semanticMu.Lock()
	pending := c.semanticCompleted < c.semanticEnqueued || c.semanticFailed != nil
	c.semanticMu.Unlock()
	return pending
}

func (db *DB) joinSemanticCleanupFrontier() error {
	return db.joinSemanticCleanupFrontierContext(context.Background())
}

func (db *DB) joinSemanticCleanupFrontierContext(ctx context.Context) error {
	c := db.cow
	if ctx != nil && ctx.Done() != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		stop := context.AfterFunc(ctx, func() {
			c.semanticMu.Lock()
			c.semanticCond.Broadcast()
			c.semanticMu.Unlock()
		})
		defer stop()
	}
	c.semanticMu.Lock()
	target := c.semanticEnqueued
	c.semanticWaiters++
	wakeSemanticCleanup(c.flushWake)
	defer func() {
		c.semanticWaiters--
		c.semanticMu.Unlock()
	}()
	for {
		if c.semanticFailed != nil {
			return c.semanticFailed.Err
		}
		if c.semanticCompleted >= target {
			return nil
		}
		if c.semanticStopped {
			return memtable.ErrCOWClosed
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		c.semanticCond.Wait()
	}
}

func (db *DB) semanticCleanupTerminal() bool {
	c := db.cow
	if c == nil {
		return true
	}
	c.semanticMu.Lock()
	if !c.readClosed.Load() || !c.closeCleanupDone || c.activeCuts.Load() != 0 || c.semanticHead != nil || c.semanticRunning {
		c.semanticMu.Unlock()
		return false
	}
	c.semanticStopped = true
	c.semanticCond.Broadcast()
	var refund *memtable.COWExternalLease
	// Failed original work remains in terminal custody and keeps its charge.
	if c.semanticFailed == nil && (c.prefix == nil || !c.prefix.AcceptedCleanupFailed()) {
		refund = c.lease
		c.lease = nil
	}
	c.semanticMu.Unlock()
	if refund != nil {
		c.closePhysicalReader()
		c.clearRecycledCut()
	}
	refund.Close()
	return true
}

// A private successor has no activeCuts edge. Its opening retained cut remains
// alive until cancellation has released/enqueued these private semantic edges.
func (c *cowCache) releasePrivateSemanticState(cut *cowReadCut) {
	var semantic, frozen *rootpublication.SemanticCleanup
	if cut.semanticRootSet != nil {
		semantic = cut.semanticRootSet.Release()
		cut.semanticRootSet = nil
	}
	if cut.frozenSemanticRootSet != nil {
		frozen = cut.frozenSemanticRootSet.Release()
		cut.frozenSemanticRootSet = nil
	}
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(semantic)
	c.enqueueSemanticLocked(frozen)
	c.semanticMu.Unlock()
	c.wakeSemanticCleanup()
}
