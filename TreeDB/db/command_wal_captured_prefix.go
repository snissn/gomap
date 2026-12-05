package db

import (
	"errors"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
)

// CommandWALCapturedPrefix is a single-use complete-frame durability target.
// Capture owns teardown, the original dependency-debt retention lease and an
// exact active-file pin until Sync.
// It never borrows mutable journal buffers after capture returns.
type CommandWALCapturedPrefix struct {
	db                         *DB
	journal                    *commitlog.CapturedSync
	journalCapture             commitlog.CapturedSync
	journalPool                *commitlog.CommandJournalPool
	poolCaptures               []*commitlog.CapturedSync
	poolFrontier               uint64
	poolNeedsDurableBarrier    bool
	preAssignmentDepErr        bool
	result                     CommandWALBarrierResult
	deferRotationNamespaceSync bool
	once                       sync.Once
	err                        error
}

// PreAssignmentDependencyError reports whether Sync failed while draining
// non-WAL dependencies before any deferred barrier LSN was assigned.
func (target *CommandWALCapturedPrefix) PreAssignmentDependencyError() bool {
	return target != nil && target.preAssignmentDepErr
}

// CaptureCommandWALPrefix drains publishers, appends the existing durable V2
// barrier when necessary, flushes its complete bytes and pins the dependency
// closure under append authority. Captured WAL sync is deferred to target.Sync.
// Every successful capture must be consumed by Sync; abandoning it pins Close.
func (db *DB) CaptureCommandWALPrefix() (_ *CommandWALCapturedPrefix, result CommandWALBarrierResult, err error) {
	return db.captureCommandWALPrefix(nil, nil)
}

// CaptureCommandWALPrefixInto uses caller-owned, unused storage. The caller
// must own it exclusively until Sync returns, including every deferred pin
// release. Only then may the caller zero it and start a new capture. No waiter
// or other consumer may retain an earlier pointer across that reuse boundary.
// A nil owner selects ordinary authority; native semantic mode still requires
// the original private COW owner. That owner's fully prepared commands need
// teardown and raw append authority, without legacy publisher admission held
// by an overlapping physical checkpoint.
func (db *DB) CaptureCommandWALPrefixInto(target *CommandWALCapturedPrefix, owner *transactionowner.Owner) (*CommandWALCapturedPrefix, CommandWALBarrierResult, error) {
	if target == nil || target.db != nil {
		return nil, CommandWALBarrierResult{}, errors.New("command WAL capture target must be unused")
	}
	if owner != nil && (db == nil || owner != db.privateCOWOwner) {
		return nil, CommandWALBarrierResult{}, ErrNativeSemanticUnsupported
	}
	return db.captureCommandWALPrefix(owner, target)
}

// CapturePrivateCOWCommandWALPrefixInto uses the durable epoch's existing
// admission. It clears the reservation when the exact capture spends or
// cancels it. The caller retains an unspent ticket on preflight failure.
func (db *DB) CapturePrivateCOWCommandWALPrefixInto(target *CommandWALCapturedPrefix, owner *transactionowner.Owner, barrier *rootpublication.AcceptedTicket) (*CommandWALCapturedPrefix, CommandWALBarrierResult, error) {
	if target == nil || target.db != nil {
		return nil, CommandWALBarrierResult{}, errors.New("command WAL capture target must be unused")
	}
	if db == nil || owner == nil || owner != db.privateCOWOwner {
		return nil, CommandWALBarrierResult{}, ErrNativeSemanticUnsupported
	}
	if barrier == nil || !barrier.Valid() {
		return nil, CommandWALBarrierResult{}, rootpublication.ErrAcceptedReceipt
	}
	return db.captureCommandWALPrefixAfterAppend(owner, target, 0, barrier)
}

func (db *DB) captureCommandWALPrefix(owner *transactionowner.Owner, target *CommandWALCapturedPrefix) (_ *CommandWALCapturedPrefix, result CommandWALBarrierResult, err error) {
	return db.captureCommandWALPrefixAfterAppend(owner, target, 0, nil)
}

// The exact already-assigned identity enables only failure poisoning. Capture
// always reacquires its original authority, reruns hooks and samples a fresh cut.
func (db *DB) captureCommandWALPrefixAfterAppend(owner *transactionowner.Owner, target *CommandWALCapturedPrefix, assignedLSN uint64, barrier *rootpublication.AcceptedTicket) (_ *CommandWALCapturedPrefix, result CommandWALBarrierResult, err error) {
	// The fixed COW owner appends only fully prepared commands under its typed
	// staging guard. As with LockPrivateCOWStagingGuard, it needs raw append
	// authority, not legacy prepared-publisher admission. A physical checkpoint
	// can retain that admission through I/O while COW successor cuts advance.
	privateOwner := db != nil && owner != nil && owner == db.privateCOWOwner
	if privateOwner {
		db.teardownMu.RLock()
		if db.closing.Load() {
			db.teardownMu.RUnlock()
			return nil, result, ErrClosed
		}
		db.commandWALRawPublishMu.Lock()
	} else if err = db.acquireCommandWALPublishWithBarriersAfterAppend(owner, assignedLSN); err != nil {
		return nil, result, err
	}
	retained := false
	defer func() {
		if !retained {
			if assignedLSN != 0 {
				db.commandWALFlushPoisoned.Store(true)
			}
			db.commandWALRawPublishMu.Unlock()
			if !privateOwner {
				db.commandWALRawAdmissionMu.Unlock()
			}
			db.teardownMu.RUnlock()
		}
	}()
	target, result, err = db.captureCommandWALPrefixLocked(owner, target, barrier)
	if err != nil {
		return nil, result, err
	}
	// Transfer the original teardown lease; Sync releases it exactly once.
	db.commandWALRawPublishMu.Unlock()
	if !privateOwner {
		db.commandWALRawAdmissionMu.Unlock()
	}
	retained = true
	return target, result, nil
}

// captureCommandWALPrefixLocked samples the actual journal/dependency frontier
// under existing teardown/raw publication custody. The caller retains ownership
// of those locks on failure; success transfers only the captured resources, and
// the caller must transfer its original teardown lease to target.Sync.
func (db *DB) captureCommandWALPrefixLocked(owner *transactionowner.Owner, target *CommandWALCapturedPrefix, barrier *rootpublication.AcceptedTicket) (_ *CommandWALCapturedPrefix, result CommandWALBarrierResult, err error) {
	if db.closing.Load() {
		return nil, result, ErrClosed
	}
	if db == nil || !db.commandWAL || db.commandJournal == nil {
		return nil, result, ErrCommandWALUnsupported
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return nil, result, err
	}
	if barrier != nil {
		if err := barrier.CheckUnassignedBarrier(db.acceptedPrefix.Load()); err != nil {
			return nil, result, err
		}
	}
	frontier := db.commandJournal.AppendedLSN()
	if db.commandJournalPool != nil {
		frontier = db.commandJournalPool.AppendedLSN()
	}
	if frontier != 0 {
		result.AttemptedDependencyEntries = db.commandWALDebt.entryCountThrough(frontier)
	}
	deferRotNS := db.commandJournalPool == nil && !durabilitycut.Enabled() && db.commandJournal.CanShareFixedWriter()
	poolDeferBarrier := db.commandJournalPool != nil && db.commandJournalPool.LaneCount() > 1 && barrier == nil && db.acceptedPrefix.Load() == nil
	needsDurableBarrier := frontier != 0 && db.commandWALDurableLSN.Load() < frontier && db.commandWALDurableMarkerLSN.Load() < frontier
	if needsDurableBarrier && !poolDeferBarrier {
		// The barrier's beforeAppend hook drains all existing dependency debt
		// under the journal mutex, before rotation, LSN assignment or marker
		// bytes. On fixed-container WALs when durabilitycut is inactive,
		// defer only the maindb/wal directory fsync for already-synced fixed
		// segment renames so Sync() can overlap it with fdatasync(active) outside
		// commandWALRawPublishMu and j.mu.
		result.LSN, err = db.appendCommandWALPrefixBarrierForOwnerWithOptions(true, owner, barrier, frontier, deferRotNS)
		if err != nil {
			return nil, result, err
		}
	} else if barrier != nil {
		ticket := *barrier
		*barrier = rootpublication.AcceptedTicket{}
		if err = ticket.CancelAccepted(); err != nil {
			return nil, result, err
		}
	}
	// Every earlier rotation was stabilized before the V2 marker (including
	// a rotation performed while appending that marker), except any fixed-WAL
	// rotation namespace sync intentionally deferred to overlap with active sync.
	if target == nil {
		target = new(CommandWALCapturedPrefix)
	}
	*target = CommandWALCapturedPrefix{db: db, result: result, deferRotationNamespaceSync: deferRotNS}
	if db.commandJournalPool != nil {
		flushStarted := time.Now()
		captures, capturedFrontier, err := db.commandJournalPool.CaptureSyncs()
		db.observeCommandWALFlush(commandWALAppendStatsBarrier, false, time.Since(flushStarted))
		if err != nil {
			db.commandWALFlushPoisoned.Store(true)
			return nil, result, err
		}
		db.commandWALDebt.retainCapture()
		target.journalPool = db.commandJournalPool
		target.poolCaptures = captures
		target.poolFrontier = capturedFrontier
		target.poolNeedsDurableBarrier = needsDurableBarrier && poolDeferBarrier
		return target, result, nil
	}
	flushStarted := time.Now()
	journal, err := db.commandJournal.CaptureSyncInto(&target.journalCapture, nil)
	db.observeCommandWALFlush(commandWALAppendStatsBarrier, false, time.Since(flushStarted))
	if err != nil {
		db.commandWALFlushPoisoned.Store(true)
		return nil, result, err
	}
	db.commandWALDebt.retainCapture()
	target.journal = journal
	return target, result, nil
}

// Sync certifies only the captured prefix after all captured persistent value
// and auxiliary dependencies. A failure is commit-ambiguous and poisons later
// acceptance; every caller receives the same single-use result.
func (target *CommandWALCapturedPrefix) Sync() (CommandWALBarrierResult, error) {
	target.once.Do(func() {
		db := target.db
		defer db.teardownMu.RUnlock()
		var retiredPhysicalDebt bool
		capturedLSN := target.poolFrontier
		if target.journal != nil {
			capturedLSN = target.journal.LSN
		}
		defer func() {
			if retiredPhysicalDebt {
				_ = durabilitycut.EmitLSN(durabilitycut.AfterCapturedWALRetirement, durabilitycut.ResourceCommandWAL, db.Dir(), capturedLSN)
			}
		}()
		if target.journal != nil {
			defer target.journal.Release()
		}
		if len(target.poolCaptures) != 0 {
			defer func() {
				for _, c := range target.poolCaptures {
					if c != nil {
						c.Release()
					}
				}
			}()
		}
		rawPublishHeld := false
		defer func() {
			// A panic during physical sync still drops the capture. Hold
			// raw-publish through debt release, since a checkpoint borrows
			// these handles for its dependency drain under that same lock.
			if !rawPublishHeld {
				db.commandWALRawPublishMu.Lock()
			}
			defer db.commandWALRawPublishMu.Unlock()
			retiredPhysicalDebt = db.commandWALDebt.releaseCapture()
		}()
		started := time.Now()
		var err error
		preBarrierDepErr := false
		if target.journalPool != nil {
			closedErr := target.journalPool.SyncRecoveredClosedSegments()
			var activeCaptures []*commitlog.CapturedSync
			for _, capSync := range target.poolCaptures {
				if capSync != nil {
					activeCaptures = append(activeCaptures, capSync)
				}
			}
			switch len(activeCaptures) {
			case 0:
				err = closedErr
			case 1:
				err = errors.Join(closedErr, activeCaptures[0].Sync())
			default:
				errs := make([]error, len(activeCaptures)+1)
				panics := make([]any, len(activeCaptures))
				errs[0] = closedErr
				var wg sync.WaitGroup
				wg.Add(len(activeCaptures))
				for i, capSync := range activeCaptures {
					go func(idx int, cs *commitlog.CapturedSync) {
						defer wg.Done()
						defer func() {
							if r := recover(); r != nil {
								panics[idx] = r
							}
						}()
						errs[idx+1] = cs.Sync()
					}(i, capSync)
				}
				wg.Wait()
				for _, r := range panics {
					if r != nil {
						panic(r)
					}
				}
				err = errors.Join(errs...)
			}
			if err == nil {
				target.journalPool.MarkCapturedPrefixSynced(target.poolCaptures, target.poolFrontier)
				if target.poolNeedsDurableBarrier && target.poolFrontier != 0 {
					// Pre-sync any dirty sibling lanes up to the current
					// frontier before acquiring commandWALRawPublishMu so
					// CaptureContiguousDurableBarrier finds zero dirty lanes
					// in the common case and avoids fdatasync under the lock.
					if preSyncErr := target.journalPool.SyncDirtyLanesThroughCurrent(); preSyncErr != nil {
						err = preSyncErr
					} else {
						var (
							barrierLSN uint64
							barrierCap *commitlog.CapturedSync
							barrierErr error
							depErr     error
						)
						// Hold db.commandWALRawPublishMu only across the short
						// in-memory barrier append + CaptureSync pin so the
						// deferred barrier cannot split a concurrent writer's
						// contiguous LSN group, and release it immediately before
						// running lane 0's fdatasync.
						func() {
							db.commandWALRawPublishMu.Lock()
							defer db.commandWALRawPublishMu.Unlock()
							barrierLSN, barrierCap, barrierErr = target.journalPool.CaptureContiguousDurableBarrier(
								capturedLSN,
								func(depTarget uint64) error {
									depErr = db.syncCommandWALDependenciesThrough(depTarget, nil)
									return depErr
								},
							)
							if barrierLSN != 0 {
								db.registerCommandWALPoolBarrierLSN(barrierLSN)
							}
							if barrierErr == nil && barrierLSN == 0 && barrierCap == nil {
								if depErr = db.syncCommandWALDependenciesThrough(capturedLSN, nil); depErr != nil {
									barrierErr = depErr
								}
							}
						}()
						if barrierCap != nil {
							syncErr := func() error {
								defer barrierCap.Release()
								return barrierCap.Sync()
							}()
							barrierErr = target.journalPool.CompleteContiguousDurableBarrier(barrierLSN, syncErr)
						}
						if barrierLSN != 0 {
							target.result.LSN = barrierLSN
						}
						if barrierErr != nil {
							if barrierLSN == 0 && depErr != nil && errors.Is(barrierErr, depErr) && db.commandWALPoisonedError() == nil {
								preBarrierDepErr = true
							}
							err = barrierErr
						} else if barrierLSN != 0 {
							if barrierLSN == capturedLSN+1 {
								commandWALStoreMax(&db.commandWALDurableMarkerLSN, barrierLSN)
								capturedLSN = barrierLSN
							} else {
								commandWALStoreMax(&db.commandWALDurableMarkerLSN, capturedLSN)
							}
						}
					}
				}
			}
		} else if target.deferRotationNamespaceSync && target.journal.LSN != 0 && db.commandWALDebt.hasPendingRotationNamespacesThrough(target.journal.LSN) {
			nsErrCh := make(chan error, 1)
			var nsPanic any
			go func() {
				defer func() {
					if r := recover(); r != nil {
						nsPanic = r
						nsErrCh <- nil
					}
				}()
				nsErrCh <- db.commandWALDebt.stabilizeRotationNamespacesThrough(db.dir, db.commandWALDir, target.journal.LSN)
			}()
			syncErr := target.journal.Sync()
			nsErr := <-nsErrCh
			if nsPanic != nil {
				panic(nsPanic)
			}
			if nsErr != nil {
				db.commandWALDebt.noteRetryThrough(target.journal.LSN)
			}
			err = errors.Join(syncErr, nsErr)
		} else {
			err = target.journal.Sync()
		}
		if err == nil && db.testFailCommandWALFlush.Load() {
			err = errTestCommandWALFlushFailpoint
		}
		db.observeCommandWALFlush(commandWALAppendStatsBarrier, true, time.Since(started))
		// Publish completion and release eligible debt under the same append
		// authority so the next dependency drain sees a complete frontier.
		db.commandWALRawPublishMu.Lock()
		rawPublishHeld = true
		if err != nil {
			if preBarrierDepErr {
				target.preAssignmentDepErr = true
				target.err = err
			} else {
				db.commandWALFlushPoisoned.Store(true)
				target.err = errors.Join(err, ErrRecoveryRequired)
			}
		} else if poison := db.commandWALPoisonedError(); poison != nil {
			target.err = poison
		} else {
			db.closeCommandWALDurablePrefixThrough(capturedLSN)
			target.result.CoveredDependencyEntries = target.result.AttemptedDependencyEntries
		}
	})
	return target.result, target.err
}
