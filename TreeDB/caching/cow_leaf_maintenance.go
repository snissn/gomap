package caching

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
)

// A slice does not own cache write admission. flushMu prevents a checkpoint,
// backend handoff, or Close from replacing/discarding its exact physical basis.
// Normal private COW writers continue; writers requiring a flush and explicit
// checkpoints can wait for this cooperative timeout, including native I/O.
const (
	privateCOWLeafPackCopyBytes                 = 32 << 20
	privateCOWLeafPackGenerations               = 2
	privateCOWLeafPackInterval                  = 30 * time.Second
	privateCOWLeafPackDebtGenerations           = 6
	privateCOWLeafPackDebtBytes                 = 64 << 20
	privateCOWLeafPackEmergencyDebtBytes        = 256 << 20
	privateCOWLeafPackDebtInterval              = 3 * time.Second
	privateCOWLeafPackDebtGenerationsBatch      = 6
	privateCOWLeafPackDebtCopyBytes             = 64 << 20
	privateCOWLeafPackTimeout                   = 5 * time.Second
	privateCOWLeafPackDefaultWriteBurstGrace    = 2 * time.Second
	privateCOWCheckpointLeafPackTimeout         = 30 * time.Second
	privateCOWCheckpointLeafPackCopyBytes       = 256 << 20
	privateCOWCheckpointLeafPackDebtGenerations = 2
	privateCOWCheckpointLeafPackDebtBytes       = 32 << 20
	privateCOWCheckpointDirtyLeafPackDebtBytes  = 96 << 20
	privateCOWCheckpointLeafPackMaxGenerations  = 12
	privateCOWCheckpointLeafPackMaxPasses       = 8
	privateCOWLeafGCFallbackTimeout             = 15 * time.Second
)

func privateCOWLeafPackWriteBurstGrace() time.Duration {
	if _, set := os.LookupEnv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis); set {
		return leafGenerationPackMaintenanceWriteBurstGrace()
	}
	return privateCOWLeafPackDefaultWriteBurstGrace
}

func (db *DB) cowHasPendingFrozenCut() bool {
	if db == nil || db.cow == nil {
		return false
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false
	}
	hasFrozen := len(cut.frozen) > 0
	_ = db.cow.releaseCut(cut)
	return hasFrozen
}

type backendPrivateCOWLeafPackRunner interface {
	LeafGenerationPackRunOnceForPrivateCOW(*transactionowner.Owner, context.Context, backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error)
}

type backendLeafGenerationSealedDebtReader interface {
	LeafGenerationSealedDebt() (generations int, bytes int64)
}

type backendLeafGenerationDeletedPruner interface {
	PruneDeletedLeafGenerations() (generationsDeleted int, filesDeleted int, err error)
}

func (db *DB) privateCOWLeafPackPolicy() (interval time.Duration, maxGenerations int, maxCopyBytes int64) {
	interval = privateCOWLeafPackInterval
	maxGenerations = privateCOWLeafPackGenerations
	maxCopyBytes = privateCOWLeafPackCopyBytes
	if db == nil {
		return interval, maxGenerations, maxCopyBytes
	}
	reader, ok := db.backend.(backendLeafGenerationSealedDebtReader)
	if !ok {
		return interval, maxGenerations, maxCopyBytes
	}
	sealedGenerations, sealedBytes := reader.LeafGenerationSealedDebt()
	if sealedGenerations < privateCOWLeafPackDebtGenerations && sealedBytes < privateCOWLeafPackDebtBytes {
		return interval, maxGenerations, maxCopyBytes
	}
	maxGenerations = privateCOWLeafPackDebtGenerationsBatch
	maxCopyBytes = privateCOWLeafPackDebtCopyBytes
	// Preserve existing backoff after no-progress selection skips or errors,
	// while tightening cadence when draining active debt or transitioning out
	// of an idle/no-candidate state into high sealed-generation debt.
	lastAttempt := db.vlogGenerationPrivateCOWPackLastAttemptNS.Load()
	lastSkipReason := atomicValueString(&db.vlogGenerationLeafPackLastSkipReason)
	lastDeleted := db.vlogGenerationLeafPackGCLastDeletedGenerations.Load()
	if !db.vlogGenerationLeafPackLastAttemptErrored.Load() && (lastAttempt == 0 ||
		lastSkipReason == "" ||
		lastDeleted > 0 ||
		lastSkipReason == "plan_admission:no_candidates" ||
		lastSkipReason == "plan_admission:too_few_generations" ||
		lastSkipReason == "write_burst" ||
		lastSkipReason == "foreground_iterators" ||
		lastSkipReason == "queue_pressure") {
		interval = privateCOWLeafPackDebtInterval
	}
	return interval, maxGenerations, maxCopyBytes
}

func (db *DB) shouldRunPeriodicPrivateCOWLeafPack(now time.Time) (bool, string) {
	admission := db.foregroundLeafPackAdmission(now)
	if admission.allowed && db != nil {
		if grace := privateCOWLeafPackWriteBurstGrace(); grace > 0 && !db.foregroundWriteQuietFor(now, grace) {
			admission = leafGenerationPackMaintenanceAdmission{reason: "write_burst"}
		} else if db.checkpointing.Load() || db.cowHasPendingFrozenCut() {
			admission = leafGenerationPackMaintenanceAdmission{reason: "queue_pressure"}
		}
	}
	if admission.allowed {
		return true, ""
	}
	if db != nil {
		if reader, ok := db.backend.(backendLeafGenerationSealedDebtReader); ok {
			if _, sealedBytes := reader.LeafGenerationSealedDebt(); sealedBytes >= privateCOWLeafPackEmergencyDebtBytes {
				return true, ""
			}
		}
	}
	return false, admission.reason
}

// Initial WAL-on scheduler state is not an opt-out. Explicit disables, unlike
// that initial state, remain authoritative. All private-COW stores with
// outer-leaf generational storage (both command-WAL and NoWALFast) use this
// bounded path; non-COW stores remain unchanged.
func (db *DB) privateCOWLeafPackEnabled() bool {
	if db == nil || db.cow == nil || db.cow.txnOwner == nil || db.disablePrivateCOWLeafPack || !db.indexOuterLeavesInValueLog ||
		db.valueLogGenerationPolicy != uint8(backenddb.ValueLogGenerationHotWarmCold) || envBool(envDisableVlogGenerationLoop) {
		return false
	}
	if _, set := os.LookupEnv(envEnableLeafGenerationPackMaintenance); set && !envBool(envEnableLeafGenerationPackMaintenance) {
		return false
	}
	_, ok := db.backend.(backendPrivateCOWLeafPackRunner)
	return ok
}

// Creating a writable leaf file can advance only the physical manifest view
// before its references enter a backend root. Compare every logical operand;
// the captured snapshot itself retains its exact older file/view capabilities.
func samePrivateCOWLeafLogicalBasis(a, b backenddb.StateToken) bool {
	return a.CommitSeq == b.CommitSeq && a.RootPageID == b.RootPageID &&
		a.SystemRootPageID == b.SystemRootPageID && a.AppliedCommandLSN == b.AppliedCommandLSN && a.MaxEntryRevision == b.MaxEntryRevision
}

// runPrivateCOWLeafPackSlice performs one planner/selection/pack pass and at most
// one ensuing GC. It never drains a plan to completion, waits for quiet traffic,
// or retries until useful work appears. Both no-progress and failures back off.
func (db *DB) runPrivateCOWLeafPackSlice() (attempted bool, retErr error) {
	if !db.privateCOWLeafPackEnabled() || db.closing.Load() || db.suppressBackgroundVlogGenerationForMaintenancePhase() ||
		db.coalesceDeferredVectorBuildVlogMaintenance() || db.maintenanceActive.Load() {
		return false, nil
	}
	if paused, _ := vlogGenerationMaintenancePausedByFile(); paused {
		db.vlogGenerationMaintenanceSkipPauseFile.Add(1)
		return false, nil
	}
	interval, maxGenerations, maxCopyBytes := db.privateCOWLeafPackPolicy()
	if last := db.vlogGenerationPrivateCOWPackLastAttemptNS.Load(); last != 0 && time.Since(time.Unix(0, last)) < interval {
		return false, nil
	}
	if !db.vlogGenerationMaintenanceActive.CompareAndSwap(false, true) {
		return false, nil
	}
	defer db.vlogGenerationMaintenanceActive.Store(false)
	// Do not queue this background slice behind a pending foreground owner.
	if !db.flushMu.TryLock() {
		return false, nil
	}
	defer db.flushMu.Unlock()
	if db.closing.Load() || db.maintenanceActive.Load() || db.suppressBackgroundVlogGenerationForMaintenancePhase() {
		return false, nil
	}
	return db.runPrivateCOWLeafPackLocked(context.Background(), maxGenerations, maxCopyBytes)
}

// maybeRunPrivateCOWLeafPackAtCheckpointLocked reclaims dead sealed leaf-log
// generations at explicit Checkpoint() boundaries when sealed debt is elevated.
// Clean-load checkpoints have zero or one sealed generation and return in O(1)
// without scanning the index or issuing I/O. Dirty checkpoints (which flushed
// pending writes) require heavy debt before running synchronous pack+GC so
// frequent post-burst drains stay fast, while idle/clean explicit checkpoints
// reclaim once sealed debt exceeds the lower settle threshold. Caller holds
// flushMu.
func (db *DB) maybeRunPrivateCOWLeafPackAtCheckpointLocked(parentCtx context.Context, flushedDirty bool) error {
	if !db.privateCOWLeafPackEnabled() || db.closing.Load() || db.suppressBackgroundVlogGenerationForMaintenancePhase() ||
		db.coalesceDeferredVectorBuildVlogMaintenance() || db.maintenanceActive.Load() {
		return nil
	}
	if paused, _ := vlogGenerationMaintenancePausedByFile(); paused {
		db.vlogGenerationMaintenanceSkipPauseFile.Add(1)
		return nil
	}
	reader, ok := db.backend.(backendLeafGenerationSealedDebtReader)
	if !ok {
		return nil
	}
	sealedGenerations, sealedBytes := reader.LeafGenerationSealedDebt()
	debtBytes := int64(privateCOWCheckpointLeafPackDebtBytes)
	if flushedDirty {
		debtBytes = privateCOWCheckpointDirtyLeafPackDebtBytes
	}
	shouldPack := func(gens int, bytes int64) bool {
		if flushedDirty {
			return bytes >= debtBytes
		}
		return gens >= privateCOWCheckpointLeafPackDebtGenerations || bytes >= debtBytes
	}
	if !shouldPack(sealedGenerations, sealedBytes) {
		return nil
	}
	if !db.vlogGenerationMaintenanceActive.CompareAndSwap(false, true) {
		return nil
	}
	defer db.vlogGenerationMaintenanceActive.Store(false)
	var (
		cumDeletedGens  int64
		cumDeletedFiles int64
		cumDeletedBytes int64
		passesRan       int
	)
	// First reclaim any already-100%-dead sealed leaf generations via zero-copy
	// LeafGenerationGC before committing to synchronous copy-packing.
	if gcGens, gcFiles, gcBytes, err := db.runPrivateCOWLeafGCOnlyLocked(parentCtx); err != nil {
		return err
	} else if gcGens > 0 || gcFiles > 0 || gcBytes > 0 {
		cumDeletedGens += gcGens
		cumDeletedFiles += gcFiles
		cumDeletedBytes += gcBytes
		sealedGenerations, sealedBytes = reader.LeafGenerationSealedDebt()
		if !shouldPack(sealedGenerations, sealedBytes) {
			return nil
		}
	}
	for pass := 0; pass < privateCOWCheckpointLeafPackMaxPasses; pass++ {
		if db.closing.Load() || db.maintenanceActive.Load() || db.suppressBackgroundVlogGenerationForMaintenancePhase() {
			break
		}
		if parentCtx != nil && parentCtx.Err() != nil {
			break
		}
		if pass > 0 {
			sealedGenerations, sealedBytes = reader.LeafGenerationSealedDebt()
			if !shouldPack(sealedGenerations, sealedBytes) {
				break
			}
		}
		maxGenerations := max(privateCOWLeafPackDebtGenerationsBatch, min(sealedGenerations, privateCOWCheckpointLeafPackMaxGenerations))
		_, hitSliceCap, err := db.runPrivateCOWLeafPackWithTimeoutLocked(parentCtx, privateCOWCheckpointLeafPackTimeout, maxGenerations, privateCOWCheckpointLeafPackCopyBytes)
		passesRan++
		cumDeletedGens += db.vlogGenerationLeafPackGCLastDeletedGenerations.Load()
		cumDeletedFiles += db.vlogGenerationLeafPackGCLastDeletedFiles.Load()
		cumDeletedBytes += db.vlogGenerationLeafPackGCLastDeletedBytes.Load()
		if err != nil {
			if passesRan > 1 || cumDeletedGens > 0 || cumDeletedFiles > 0 || cumDeletedBytes > 0 {
				db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(cumDeletedGens)
				db.vlogGenerationLeafPackGCLastDeletedFiles.Store(cumDeletedFiles)
				db.vlogGenerationLeafPackGCLastDeletedBytes.Store(cumDeletedBytes)
			}
			if errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) && !db.cow.refreshRequired.Load() {
				return nil
			}
			return err
		}
		if !hitSliceCap {
			break
		}
	}
	if passesRan > 1 || (passesRan > 0 && (cumDeletedGens > 0 || cumDeletedFiles > 0 || cumDeletedBytes > 0)) {
		db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(cumDeletedGens)
		db.vlogGenerationLeafPackGCLastDeletedFiles.Store(cumDeletedFiles)
		db.vlogGenerationLeafPackGCLastDeletedBytes.Store(cumDeletedBytes)
	}
	return nil
}

// runPrivateCOWLeafGCOnlyLocked performs a zero-copy whole-generation leaf GC
// pass under flushMu (plus NoWAL fallback-slot convergence and deleted-record
// pruning) so already-100%-dead sealed generations are reclaimed before deciding
// whether synchronous copy-packing is needed.
func (db *DB) runPrivateCOWLeafGCOnlyLocked(parentCtx context.Context) (deletedGens int64, deletedFiles int64, deletedBytes int64, retErr error) {
	if envBool(envDisableVlogGenerationGC) || db.closing.Load() || db.cow.refreshRequired.Load() {
		return 0, 0, 0, nil
	}
	gc, ok := db.backend.(backendLeafGenerationGCRunner)
	if !ok {
		return 0, 0, 0, nil
	}
	if err := db.completeCOWHandoff(); err != nil {
		return 0, 0, 0, err
	}
	reader, ok := db.backend.(backendStateTokenReader)
	if !ok {
		return 0, 0, 0, ErrCOWUnsupported
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return 0, 0, 0, backenddb.ErrClosed
	}
	original, live := cut.basis.snapshot.StateToken()
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: original.AppliedCommandLSN}
	if err := db.cow.releaseCut(cut); err != nil {
		return 0, 0, 0, err
	}
	actual, available := reader.StateToken()
	if !live || !available || !samePrivateCOWLeafLogicalBasis(original, actual) {
		err := backenddb.ErrRootPublicationBasisMismatch
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(err)
		return 0, 0, 0, err
	}
	gcCtx, gcCancel := db.leafGenerationPackMaintenanceContext(privateCOWLeafGCFallbackTimeout)
	defer gcCancel()
	if parentCtx != nil && parentCtx.Done() != nil {
		stopGC := context.AfterFunc(parentCtx, gcCancel)
		defer stopGC()
	}
	prevMaintOwner := db.maintenanceOwnerGID.Swap(currentMaintenanceGoroutineID())
	defer db.maintenanceOwnerGID.Store(prevMaintOwner)
	runGCOnce := func() (backenddb.LeafGenerationGCStats, error) {
		gcStats, gcErr := gc.LeafGenerationGC(gcCtx, db.leafGenerationGCOptions())
		db.vlogGenerationLeafPackGCRuns.Add(1)
		if gcStats.GenerationsEligible > 0 {
			db.vlogGenerationLeafPackGCEligibleGenerations.Add(uint64(gcStats.GenerationsEligible))
		}
		db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(int64(gcStats.GenerationsEligible))
		if gcStats.GenerationsDeleted > 0 {
			db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(gcStats.GenerationsDeleted))
		}
		if gcStats.FilesDeleted > 0 {
			db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(gcStats.FilesDeleted))
		}
		if gcStats.BytesDeleted > 0 {
			db.vlogGenerationLeafPackGCDeletedBytes.Add(uint64(gcStats.BytesDeleted))
		}
		db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(gcStats.GenerationsDeleted))
		db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(gcStats.FilesDeleted))
		db.vlogGenerationLeafPackGCLastDeletedBytes.Store(gcStats.BytesDeleted)
		return gcStats, gcErr
	}
	gcStats, gcErr := runGCOnce()
	if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
		return int64(gcStats.GenerationsDeleted), int64(gcStats.FilesDeleted), gcStats.BytesDeleted, errors.Join(gcErr, err)
	}
	deletedGens = int64(gcStats.GenerationsDeleted)
	deletedFiles = int64(gcStats.FilesDeleted)
	deletedBytes = gcStats.BytesDeleted
	if !db.externalCommandWAL && gcErr == nil && gcStats.GenerationsRetiring > 0 && gcCtx.Err() == nil && !db.closing.Load() {
		converged, fbErr := db.refreshNoWALPrivateCOWLeafPackFallback(gcCtx, through, false)
		if fbErr != nil {
			fbErr = db.privateCOWLeafMaintenanceError(fbErr)
			if db.cow.refreshRequired.Load() {
				return deletedGens, deletedFiles, deletedBytes, fbErr
			}
			if errors.Is(fbErr, context.Canceled) || errors.Is(fbErr, context.DeadlineExceeded) || errors.Is(fbErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
				return deletedGens, deletedFiles, deletedBytes, nil
			}
			return deletedGens, deletedFiles, deletedBytes, fbErr
		}
		if converged && gcCtx.Err() == nil && !db.closing.Load() {
			gcStats2, gcErr2 := runGCOnce()
			deletedGens += int64(gcStats2.GenerationsDeleted)
			deletedFiles += int64(gcStats2.FilesDeleted)
			deletedBytes += gcStats2.BytesDeleted
			db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(deletedGens)
			db.vlogGenerationLeafPackGCLastDeletedFiles.Store(deletedFiles)
			db.vlogGenerationLeafPackGCLastDeletedBytes.Store(deletedBytes)
			gcStats, gcErr = gcStats2, gcErr2
			if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
				return deletedGens, deletedFiles, deletedBytes, errors.Join(gcErr, err)
			}
		}
	}
	if gcErr == nil && (gcStats.GenerationsEligible > 0 || deletedBytes > 0) && gcCtx.Err() == nil && !db.closing.Load() {
		if pruner, ok := db.backend.(backendLeafGenerationDeletedPruner); ok {
			prunedGens, prunedFiles, pruneErr := pruner.PruneDeletedLeafGenerations()
			if prunedGens > 0 {
				db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(prunedGens))
				deletedGens += int64(prunedGens)
				db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(deletedGens)
			}
			if prunedFiles > 0 {
				db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(prunedFiles))
				deletedFiles += int64(prunedFiles)
				db.vlogGenerationLeafPackGCLastDeletedFiles.Store(deletedFiles)
			}
			if prunedGens > 0 || prunedFiles > 0 || pruneErr != nil {
				if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
					return deletedGens, deletedFiles, deletedBytes, errors.Join(pruneErr, err)
				}
			}
			if pruneErr != nil {
				gcErr = pruneErr
			}
		}
	}
	if gcErr != nil {
		gcErr = db.privateCOWLeafMaintenanceError(gcErr)
		if db.cow.refreshRequired.Load() {
			return deletedGens, deletedFiles, deletedBytes, gcErr
		}
		if errors.Is(gcErr, context.Canceled) || errors.Is(gcErr, context.DeadlineExceeded) || errors.Is(gcErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
			return deletedGens, deletedFiles, deletedBytes, nil
		}
		return deletedGens, deletedFiles, deletedBytes, gcErr
	}
	return deletedGens, deletedFiles, deletedBytes, nil
}

func (db *DB) runPrivateCOWLeafPackLocked(parentCtx context.Context, maxGenerations int, maxCopyBytes int64) (attempted bool, retErr error) {
	attempted, _, retErr = db.runPrivateCOWLeafPackWithTimeoutLocked(parentCtx, privateCOWLeafPackTimeout, maxGenerations, maxCopyBytes)
	return attempted, retErr
}

func (db *DB) runPrivateCOWLeafPackWithTimeoutLocked(parentCtx context.Context, timeout time.Duration, maxGenerations int, maxCopyBytes int64) (attempted bool, hitSliceCap bool, retErr error) {
	// A failed accepted handoff must not be retried at every scheduler tick.
	db.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().UnixNano())
	defer func() {
		if retErr != nil {
			db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
		}
	}()
	if err := db.completeCOWHandoff(); err != nil {
		return true, false, err
	}
	if db.cow.refreshRequired.Load() {
		return false, false, backenddb.ErrRecoveryRequired
	}
	reader, ok := db.backend.(backendStateTokenReader)
	if !ok {
		return false, false, ErrCOWUnsupported
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false, false, backenddb.ErrClosed
	}
	original, live := cut.basis.snapshot.StateToken()
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: original.AppliedCommandLSN}
	releaseErr := db.cow.releaseCut(cut)
	if releaseErr != nil {
		return false, false, releaseErr
	}
	actual, available := reader.StateToken()
	if !live || !available || !samePrivateCOWLeafLogicalBasis(original, actual) {
		err := backenddb.ErrRootPublicationBasisMismatch
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(err)
		return false, false, err
	}
	db.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().UnixNano())
	db.vlogGenerationLeafPackAttempts.Add(1)
	db.vlogGenerationLeafPackAdmitted.Add(1)
	db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedFiles.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedBytes.Store(0)
	db.vlogGenerationLeafPackLastReclaimedBytes.Store(0) // no inferred physical reclaim credit
	db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerRunning)
	db.vlogGenerationLastReason.Store(vlogGenerationReasonLeafPack)
	started := time.Now()
	defer func() {
		db.vlogGenerationLeafPackLastWallNanos.Store(uint64(time.Since(started)))
		db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerIdle)
		if retErr != nil {
			db.vlogGenerationLeafPackErrors.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(retErr.Error())
		}
	}()
	if timeout <= 0 {
		timeout = privateCOWLeafPackTimeout
	}
	ctx, cancel := db.leafGenerationPackMaintenanceContext(timeout)
	defer cancel()
	if parentCtx != nil && parentCtx.Done() != nil {
		stop := context.AfterFunc(parentCtx, cancel)
		defer stop()
	}
	prevMaintOwner := db.maintenanceOwnerGID.Swap(currentMaintenanceGoroutineID())
	defer db.maintenanceOwnerGID.Store(prevMaintOwner)
	roots, systemRoots := db.publishedLeafGenerationProtectionIDs()
	stats, packErr := db.backend.(backendPrivateCOWLeafPackRunner).LeafGenerationPackRunOnceForPrivateCOW(db.cow.txnOwner, ctx, backenddb.LeafGenerationPackFromPlanOptions{
		Sync: true, MinPublishedAgeCommits: 1, MinCandidateGenerations: 1,
		MinReclaimPerByteCopiedPPM: leafGenerationPackMaintenanceDefaultMinReclaimPerByteCopiedPPM,
		MaxGenerations:             maxGenerations, MaxBytesToCopy: maxCopyBytes,
		ReserveRIDs: db.ReserveValueLogRIDs, ProtectedRootIDs: roots, ProtectedSystemRootIDs: systemRoots,
		OnAfterDictPrepare: func() error {
			return db.adoptPrivateCOWLeafBasis(original)
		},
	})
	// Observation only: an already accepted pack must still reach the original
	// basis adopter even if this nil-by-default test observer returns an error.
	// Join, rather than replace, the original backend error and keep stats.Ran.
	if db.testAfterPrivateCOWLeafPack != nil && stats.Ran {
		packErr = errors.Join(packErr, db.testAfterPrivateCOWLeafPack(ctx, stats))
	}
	db.vlogGenerationLeafPackLastSelectionGenerations.Store(int64(len(stats.Selection.GenerationIDs)))
	db.vlogGenerationLeafPackLastSelectionBytesToCopy.Store(stats.Selection.BytesToCopy)
	db.vlogGenerationLeafPackLastSelectionBytesDead.Store(stats.Selection.BytesDead)
	db.vlogGenerationLeafPackLastExpectedReclaimPerByteCopiedPPM.Store(int64(stats.Selection.ExpectedReclaimPerByteCopiedPPM))
	if stats.Selection.BytesToCopy > 0 {
		db.vlogGenerationLeafPackSelectionBytesToCopy.Add(uint64(stats.Selection.BytesToCopy))
	}
	if stats.Selection.BytesDead > 0 {
		db.vlogGenerationLeafPackSelectionBytesDead.Add(uint64(stats.Selection.BytesDead))
	}
	if len(stats.Selection.GenerationIDs) > 0 {
		db.vlogGenerationLeafPackSelectionGenerations.Add(uint64(len(stats.Selection.GenerationIDs)))
	}
	if stats.Selection.ExpectedReclaimPerByteCopiedPPM > 0 {
		db.vlogGenerationLeafPackExpectedReclaimPerByteCopiedPPM.Add(uint64(stats.Selection.ExpectedReclaimPerByteCopiedPPM))
	}
	db.vlogGenerationLeafPackLastExpectedReclaimBytes.Store(stats.Selection.ExpectedReclaimBytes)
	if stats.Selection.ExpectedReclaimBytes > 0 {
		db.vlogGenerationLeafPackExpectedReclaimBytes.Add(uint64(stats.Selection.ExpectedReclaimBytes))
	}
	if stats.Pack.BytesCopied > 0 {
		db.vlogGenerationLeafPackBytesCopied.Add(uint64(stats.Pack.BytesCopied))
	}
	db.vlogGenerationLeafPackLastBytesCopied.Store(stats.Pack.BytesCopied)
	if stats.Ran {
		db.vlogGenerationLeafPackRuns.Add(1)
		db.vlogGenerationLeafPackLastUnixNano.Store(time.Now().UnixNano())
	}
	// A failed finalizer can already have accepted a replacement. Reconcile on
	// every error as well; a declined plan with no error made no publication.
	if stats.Ran || packErr != nil {
		if err := db.adoptPrivateCOWLeafBasisWithTransition(original, stats.Transition); err != nil {
			return true, stats.Ran, errors.Join(packErr, err)
		}
	}
	packTimedOut := false
	if packErr != nil {
		packErr = db.privateCOWLeafMaintenanceError(packErr)
		if db.cow.refreshRequired.Load() {
			return true, stats.Ran, packErr
		}
		if !stats.Ran && errors.Is(packErr, rootpublication.ErrNamespacePersistenceUnsupported) {
			// Platforms without relative-namespace pack promotion still support
			// whole-generation LeafGenerationGC. Record the pack skip and fall
			// through so already-dead sealed generations are reclaimed.
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			packErr = nil
		} else if errors.Is(packErr, context.Canceled) || errors.Is(packErr, context.DeadlineExceeded) || errors.Is(packErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
			db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			if parentCtx != nil && parentCtx.Err() != nil {
				return true, stats.Ran, nil
			}
			// Pack exceeded its slice budget/timeout; still fall through to
			// whole-generation LeafGenerationGC with a fresh bounded context so
			// already-100%-dead sealed generations are reclaimed immediately.
			packTimedOut = true
			packErr = nil
		} else {
			return true, stats.Ran, packErr
		}
	}
	if !stats.Ran {
		if atomicValueString(&db.vlogGenerationLeafPackLastSkipReason) == "" || stats.SkipReason != "" {
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(stats.SkipReason)
		}
	} else {
		db.storeVlogGenerationLeafPackLastSkipReason("")
	}
	gcCtx := ctx
	var gcCancel context.CancelFunc
	if packTimedOut || ctx.Err() != nil {
		if parentCtx == nil || parentCtx.Err() == nil {
			gcCtx, gcCancel = db.leafGenerationPackMaintenanceContext(privateCOWLeafGCFallbackTimeout)
			defer gcCancel()
			if parentCtx != nil && parentCtx.Done() != nil {
				stopGC := context.AfterFunc(parentCtx, gcCancel)
				defer stopGC()
			}
		}
	}
	// A previous slice may have adopted an accepted pack and then timed out or
	// returned a finalization error before converging its recovery slot. Retry
	// that lawful work even if this plan is a no-op, using the existing backend
	// predicate and this slice's captured applied endpoint. No extra timeout,
	// pending owner or logical coverage is created. Mutable suffixes survive;
	// newer frozen suffixes defer to their own checkpoint as before.
	if db.externalCommandWAL {
		if err := db.refreshCOWAutomaticCheckpointFallback(gcCtx, through); err != nil {
			return true, stats.Ran, db.privateCOWLeafMaintenanceError(err)
		}
	} else if stats.Ran {
		if _, err := db.refreshNoWALPrivateCOWLeafPackFallback(gcCtx, through, true); err != nil {
			return true, stats.Ran, db.privateCOWLeafMaintenanceError(err)
		}
	}
	// Even a no-op pack plan reaches GC: a later checkpoint may have released
	// the fallback/pin that prevented an earlier retirement.
	// No forced reclaim: both recoverable roots and historical reader pins still
	// govern deletion. BytesDeleted is logical retirement, not proved unlink.
	if gc, ok := db.backend.(backendLeafGenerationGCRunner); ok && !envBool(envDisableVlogGenerationGC) && gcCtx.Err() == nil && !db.closing.Load() {
		runGCOnce := func() (backenddb.LeafGenerationGCStats, error) {
			gcStats, gcErr := gc.LeafGenerationGC(gcCtx, db.leafGenerationGCOptions())
			db.vlogGenerationLeafPackGCRuns.Add(1)
			if gcStats.GenerationsEligible > 0 {
				db.vlogGenerationLeafPackGCEligibleGenerations.Add(uint64(gcStats.GenerationsEligible))
			}
			db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(int64(gcStats.GenerationsEligible))
			if gcStats.GenerationsDeleted > 0 {
				db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(gcStats.GenerationsDeleted))
			}
			if gcStats.FilesDeleted > 0 {
				db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(gcStats.FilesDeleted))
			}
			if gcStats.BytesDeleted > 0 {
				db.vlogGenerationLeafPackGCDeletedBytes.Add(uint64(gcStats.BytesDeleted))
			}
			db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(gcStats.GenerationsDeleted))
			db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(gcStats.FilesDeleted))
			db.vlogGenerationLeafPackGCLastDeletedBytes.Store(gcStats.BytesDeleted)
			return gcStats, gcErr
		}
		gcStats, gcErr := runGCOnce()
		// GC can publish a manifest view even when it returns a later error.
		if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
			return true, stats.Ran, errors.Join(gcErr, err)
		}
		// In NoWAL private-COW mode, a no-op pack pass (e.g. 100%-dead sealed
		// generations awaiting whole-generation GC) can leave generations
		// retiring solely behind the alternate durable meta slot. Converge that
		// fallback slot once per distinct root pair and re-run GC so dead
		// generations reclaim immediately without waiting for another write.
		totalDeletedGens := gcStats.GenerationsDeleted
		totalDeletedFiles := gcStats.FilesDeleted
		totalDeletedBytes := gcStats.BytesDeleted
		if !db.externalCommandWAL && !stats.Ran && gcErr == nil && gcStats.GenerationsRetiring > 0 && gcCtx.Err() == nil && !db.closing.Load() {
			converged, fbErr := db.refreshNoWALPrivateCOWLeafPackFallback(gcCtx, through, false)
			if fbErr != nil {
				return true, stats.Ran || totalDeletedGens > 0, db.privateCOWLeafMaintenanceError(fbErr)
			}
			if converged && gcCtx.Err() == nil && !db.closing.Load() {
				gcStats2, gcErr2 := runGCOnce()
				totalDeletedGens += gcStats2.GenerationsDeleted
				totalDeletedFiles += gcStats2.FilesDeleted
				totalDeletedBytes += gcStats2.BytesDeleted
				db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(totalDeletedGens))
				db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(totalDeletedFiles))
				db.vlogGenerationLeafPackGCLastDeletedBytes.Store(totalDeletedBytes)
				gcStats, gcErr = gcStats2, gcErr2
				if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
					return true, stats.Ran || totalDeletedGens > 0, errors.Join(gcErr, err)
				}
			}
		}
		// Adopting the post-GC basis releases the previous COW basis snapshot
		// and synchronously unlinks newly unpinned zombie segments. Prune any
		// already-Deleted manifest records whose files are now gone from disk
		// without re-running a full index reachability scan.
		if gcErr == nil && (gcStats.GenerationsEligible > 0 || gcStats.BytesDeleted > 0) && gcCtx.Err() == nil && !db.closing.Load() {
			if pruner, ok := db.backend.(backendLeafGenerationDeletedPruner); ok {
				prunedGens, prunedFiles, pruneErr := pruner.PruneDeletedLeafGenerations()
				if prunedGens > 0 {
					db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(prunedGens))
					db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(totalDeletedGens + prunedGens))
					totalDeletedGens += prunedGens
				}
				if prunedFiles > 0 {
					db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(prunedFiles))
					db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(totalDeletedFiles + prunedFiles))
					totalDeletedFiles += prunedFiles
				}
				if prunedGens > 0 || prunedFiles > 0 || pruneErr != nil {
					if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
						return true, stats.Ran || totalDeletedGens > 0 || totalDeletedFiles > 0, errors.Join(pruneErr, err)
					}
				}
				if pruneErr != nil {
					gcErr = pruneErr
				}
			}
		}
		sliceCapped := packTimedOut || (stats.Ran && (len(stats.Selection.GenerationIDs) >= maxGenerations || stats.Selection.BytesToCopy >= maxCopyBytes/2))
		gcErr = db.privateCOWLeafMaintenanceError(gcErr)
		if db.cow.refreshRequired.Load() {
			db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
			return true, sliceCapped, gcErr
		}
		if errors.Is(gcErr, context.Canceled) || errors.Is(gcErr, context.DeadlineExceeded) || errors.Is(gcErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
			db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
			return true, sliceCapped, nil
		}
		if gcErr != nil {
			return true, sliceCapped, gcErr
		}
		db.vlogGenerationLeafPackLastAttemptErrored.Store(packTimedOut)
		return true, sliceCapped, nil
	}
	sliceCapped := packTimedOut || (stats.Ran && (len(stats.Selection.GenerationIDs) >= maxGenerations || stats.Selection.BytesToCopy >= maxCopyBytes/2))
	if gcCtx.Err() != nil {
		db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
		return true, sliceCapped, nil
	}
	db.vlogGenerationLeafPackLastAttemptErrored.Store(packTimedOut)
	return true, sliceCapped, nil
}

// Caller holds flushMu, not maintenanceActive or writerMu. The actual snapshot
// and its admitted resources come from the original backend. Nil coverage is
// essential: this physical maintenance cannot consume any logical COW source.
func (db *DB) adoptPrivateCOWLeafBasis(original backenddb.StateToken) error {
	return db.adoptPrivateCOWLeafBasisWithTransition(original, backenddb.LeafGenerationPackTransition{})
}

func (db *DB) adoptPrivateCOWLeafBasisWithTransition(original backenddb.StateToken, transition backenddb.LeafGenerationPackTransition) error {
	// A declined/failed pre-publication operation needs no new cut or credit.
	current, live := db.backend.(backendStateTokenReader).StateToken()
	cut := db.cow.retainCut()
	if cut == nil {
		return backenddb.ErrClosed
	}
	prior, priorLive := cut.basis.snapshot.StateToken()
	releaseErr := db.cow.releaseCut(cut)
	if releaseErr != nil {
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(releaseErr)
		return releaseErr
	}
	if live && priorLive && current == prior {
		return nil
	}
	basis, err := db.cow.captureBackendBasis(db.backend.(backendSnapshotProvider))
	if err == nil {
		defer db.releaseCOWBasisOnUnwind(&basis)
		next, ok := basis.snapshot.StateToken()
		if !ok || next.AppliedCommandLSN != original.AppliedCommandLSN || next.MaxEntryRevision != original.MaxEntryRevision {
			err = fmt.Errorf("private COW leaf maintenance changed logical frontier: %w", backenddb.ErrRootPublicationBasisMismatch)
		}
		if err == nil {
			var old *cowReadCut
			old, err = db.installCOWBasisWithLeafPack(basis, transition, db.cow.budget.Limits().MaxSources, false)
			if old != nil {
				err = joinCOWCleanupError(err, old.drain())
			}
		}
		err = joinCOWCleanupError(err, basis.release())
		basis = nil
	}
	if err == nil && db.valueLogReader != nil {
		err = db.valueLogReader.Refresh()
	}
	if err != nil {
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(err)
		return backendMaintenanceError("private COW leaf basis adoption", err)
	}
	db.cow.refreshRequired.Store(false)
	return nil
}

// refreshNoWALPrivateCOWLeafPackFallback converges the alternate durable meta
// slot for NoWAL private-COW stores after leaf-generation pack or when dead
// generations are retiring behind the fallback slot. Like
// refreshCOWAutomaticCheckpointFallback, it runs under flushMu while mutable
// suffixes remain admitted and untouched.
func (db *DB) refreshNoWALPrivateCOWLeafPackFallback(ctx context.Context, through rootpublication.SealedPrefix, forceAfterPack bool) (converged bool, retErr error) {
	c := db.cow
	cut := c.retainCut()
	defer func() { retErr = joinCOWCleanupError(retErr, c.releaseCut(cut)) }()
	if cut == nil || c.prefix == nil {
		return false, backenddb.ErrClosed
	}
	basis, live := cut.basis.snapshot.StateToken()
	if !live {
		return false, backenddb.ErrClosed
	}
	if len(cut.frozen) != 0 ||
		cut.basis.logicalSeq != through.LogicalSequence || basis.AppliedCommandLSN != 0 ||
		cut.frozenCommandLSN != 0 ||
		(!forceAfterPack && cut.frozenLogicalSeq != through.LogicalSequence) ||
		(forceAfterPack && cut.frozenLogicalSeq > through.LogicalSequence) {
		return false, nil
	}
	if !forceAfterPack &&
		basis.RootPageID == db.vlogGenerationNoWALFallbackConvergedRootPageID.Load() &&
		basis.SystemRootPageID == db.vlogGenerationNoWALFallbackConvergedSystemRootPageID.Load() {
		return false, nil
	}
	if err := c.prefix.WaitAccepted(ctx, through); err != nil {
		return false, err
	}
	if c.prefix.LogicalFrontiers().S != through {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	err := db.flushCOWFrozenCutForFallback(true, nil, cut, true)
	cut = nil // flushCOWFrozenCutForFallback consumes this exact retained cut
	if err != nil {
		return false, err
	}
	db.vlogGenerationNoWALFallbackConvergedRootPageID.Store(basis.RootPageID)
	db.vlogGenerationNoWALFallbackConvergedSystemRootPageID.Store(basis.SystemRootPageID)
	return true, nil
}

// A late backend publication error may already have poisoned its original
// owner. Do not clear that uncertainty merely because a snapshot could be read.
func (db *DB) privateCOWLeafMaintenanceError(err error) error {
	if err == nil {
		return nil
	}
	if ready, ok := db.backend.(interface{ CheckStorageMaintenanceReady() error }); ok {
		if cause := ready.CheckStorageMaintenanceReady(); cause != nil {
			db.cow.refreshRequired.Store(true)
			db.poisonNativeHandoff(cause)
			return errors.Join(err, cause)
		}
	}
	return err
}
