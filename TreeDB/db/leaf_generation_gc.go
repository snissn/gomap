package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

type LeafGenerationGCOptions struct {
	MaintenanceLimits LeafGenerationMaintenanceLimits
	DryRun            bool
	// ConvergeFallback, when true on a destructive writable non-native-semantic
	// LeafGenerationGC call, converges the alternate durable fallback root slot
	// onto the current root (and refreshes conservative outer-leaf durable slot
	// pins if deleted records remain unpruned) when unpinned dead generations
	// are retained solely by an older recoverable fallback root, then runs a
	// settle pass to reclaim them. Ordinary GC (false) retains existing
	// fallback roots.
	ConvergeFallback bool

	// ProtectedRootIDs are additional ordinary root page IDs whose leaf-log
	// children must be treated as live even when they are not reachable from the
	// backend meta roots. Cached named roots use this during online maintenance.
	ProtectedRootIDs []uint64
	// ProtectedSystemRootIDs are system-root page IDs whose collection root
	// descriptors should be expanded into additional protected roots.
	ProtectedSystemRootIDs []uint64

	// DetachSealedCurrentWriters, when true on a destructive LeafGenerationGC
	// call, flushes, syncs (unless relaxed sync is active), and detaches any
	// multi-lane leaf-page-log writer lanes still parked on already-sealed
	// generations before evaluating retention. Ordinary/background GC keeps this
	// false so unrelated current append writers retain their own files;
	// CompactStorage enables it so dead sealed generations pinned only by idle
	// worker lanes can be reclaimed without allocating empty replacement files.
	DetachSealedCurrentWriters bool
}

type LeafGenerationGCStats struct {
	GenerationsTotal    int
	GenerationsWritable int
	GenerationsLive     int
	GenerationsRetiring int
	GenerationsEligible int
	GenerationsDeleted  int
	FilesDeleted        int
	BytesEligible       int64
	BytesDeleted        int64

	// Immutable manifest revisions are accounted separately from leaf segments.
	ManifestRevisionGCUnsupported     bool
	ManifestRevisionsTotal            int
	ManifestRevisionsProtected        int
	ManifestRevisionsEligible         int
	ManifestRevisionsDeleted          int
	ManifestRevisionBytesEligible     int64
	ManifestRevisionBytesDeleted      int64
	RemoteImmutableSkippedGenerations int
	RemoteImmutableSkippedBytes       int64
}

func (db *DB) leafGenerationHasRemoteSegment(set *valuelog.Set, gen leafGenerationRecord) bool {
	if db == nil {
		return false
	}
	for _, rawID := range gen.FileIDs {
		if rawID == 0 {
			continue
		}
		fileID := page.ValueLogFileID(rawID)
		if set != nil {
			if f := set.Files[fileID]; f != nil && f.IsRemote() {
				return true
			}
		}
		if db.valueLogManager != nil && db.valueLogManager.HasRemoteSegment(fileID) {
			return true
		}
	}
	return false
}

func (db *DB) leafGenerationRemoteBytes(set *valuelog.Set, gen leafGenerationRecord) int64 {
	var releaseSet *valuelog.Set
	if set == nil && db != nil && db.valueLogManager != nil {
		releaseSet = db.valueLogManager.CurrentSetNoRefresh()
		set = releaseSet
		defer func() {
			if releaseSet != nil {
				_ = db.valueLogManager.Release(releaseSet)
			}
		}()
	}
	var total int64
	for _, rawID := range gen.FileIDs {
		if rawID == 0 {
			continue
		}
		total += leafGenerationRawFilePhysicalSize(db.dir, set, rawID)
	}
	return total
}

type leafGenerationGCAttemptOutcome struct {
	stats                   LeafGenerationGCStats
	retiringRecoverableOnly bool
	hasUnprunedDeleted      bool
}

func mergeLeafGenerationGCStats(prior, next LeafGenerationGCStats) LeafGenerationGCStats {
	next.GenerationsEligible += prior.GenerationsEligible
	next.GenerationsDeleted += prior.GenerationsDeleted
	next.FilesDeleted += prior.FilesDeleted
	next.BytesEligible += prior.BytesEligible
	next.BytesDeleted += prior.BytesDeleted
	next.ManifestRevisionsEligible += prior.ManifestRevisionsEligible
	next.ManifestRevisionsDeleted += prior.ManifestRevisionsDeleted
	next.ManifestRevisionBytesEligible += prior.ManifestRevisionBytesEligible
	next.ManifestRevisionBytesDeleted += prior.ManifestRevisionBytesDeleted
	return next
}

func manifestHasDeletedLeafGenerationRecord(manifest *leafGenerationManifest) bool {
	if manifest == nil {
		return false
	}
	for _, gen := range manifest.Generations {
		if gen.State == leafGenerationStateDeleted {
			return true
		}
	}
	return false
}

func (db *DB) LeafGenerationGC(ctx context.Context, opts LeafGenerationGCOptions) (LeafGenerationGCStats, error) {
	return db.leafGenerationGCWithOwner(ctx, opts, nil)
}

func (db *DB) leafGenerationGCWithOwner(ctx context.Context, opts LeafGenerationGCOptions, owner *transactionowner.Owner) (LeafGenerationGCStats, error) {
	if db == nil {
		return LeafGenerationGCStats{}, fmt.Errorf("missing db")
	}
	if db.readOnly && !opts.DryRun {
		return LeafGenerationGCStats{}, ErrReadOnly
	}
	if !db.indexOuterLeavesInValueLog {
		return LeafGenerationGCStats{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	db.maintenanceMu.Lock()
	defer db.maintenanceMu.Unlock()

	outcome, err := db.leafGenerationGCWithOutcome(ctx, opts, false)
	if err != nil || opts.DryRun || !opts.ConvergeFallback || (db.nativeSemanticActive.Load() && owner != db.privateCOWOwner) {
		return outcome.stats, err
	}
	stats := outcome.stats
	if outcome.retiringRecoverableOnly && !db.closing.Load() {
		// Unpinned dead generations were retained solely because the alternate
		// durable root slot still points to a pre-pack / older root. Converge
		// both durable slots to the current root while holding maintenanceMu
		// (matching CompactStorage's lock order) so Close cannot tear down the
		// publication runtime between passes and recovery remains valid on
		// either slot.
		if err := db.refreshDurableRootFallbackWithOwner(owner); err != nil {
			return stats, err
		}
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		outcome, err = db.leafGenerationGCWithOutcome(ctx, opts, false)
		stats = mergeLeafGenerationGCStats(stats, outcome.stats)
		if err != nil {
			return stats, err
		}
	}
	if outcome.hasUnprunedDeleted && !db.closing.Load() {
		refreshed, err := db.refreshDurableRootSlotsForDeletedOuterLeafFiles(owner)
		if err != nil {
			return stats, err
		}
		if refreshed {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			outcome, err = db.leafGenerationGCWithOutcome(ctx, opts, false)
			stats = mergeLeafGenerationGCStats(stats, outcome.stats)
			if err != nil {
				return stats, err
			}
		}
	}
	return stats, nil
}

func (db *DB) leafGenerationGC(ctx context.Context, opts LeafGenerationGCOptions, lockMaintenance bool) (LeafGenerationGCStats, error) {
	outcome, err := db.leafGenerationGCWithOutcome(ctx, opts, lockMaintenance)
	return outcome.stats, err
}

func (db *DB) leafGenerationGCWithOutcome(ctx context.Context, opts LeafGenerationGCOptions, lockMaintenance bool) (leafGenerationGCAttemptOutcome, error) {
	var outcome leafGenerationGCAttemptOutcome
	if db == nil {
		return outcome, fmt.Errorf("missing db")
	}
	if db.readOnly && !opts.DryRun {
		return outcome, ErrReadOnly
	}
	if !db.indexOuterLeavesInValueLog {
		return outcome, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if lockMaintenance {
		db.maintenanceMu.Lock()
		defer db.maintenanceMu.Unlock()
	}
	if !opts.DryRun {
		if err := db.CheckStorageMaintenanceReady(); err != nil {
			return outcome, err
		}
	}

	attempts := 1
	if opts.DryRun {
		attempts++
	}
	for attempt := 0; attempt < attempts; attempt++ {
		outcome, stale, err := db.leafGenerationGCAttempt(ctx, opts)
		if err != nil {
			return outcome, err
		}
		if !stale {
			if err := db.gcLeafManifestRevisions(ctx, opts, &outcome.stats); err != nil {
				// Inspection has the same bounded stale-authority retry contract
				// in both phases. Apply failures remain errors, never deletion permission.
				if !opts.DryRun || !errors.Is(err, ErrRecoverableRootSetStale) {
					return outcome, err
				}
			} else {
				return outcome, nil
			}
		}
		if err := ctx.Err(); err != nil {
			return leafGenerationGCAttemptOutcome{}, err
		}
	}
	return leafGenerationGCAttemptOutcome{}, ErrLeafGenerationGCStaleScan
}

func (db *DB) leafGenerationGCAttempt(ctx context.Context, opts LeafGenerationGCOptions) (leafGenerationGCAttemptOutcome, bool, error) {
	var outcome leafGenerationGCAttemptOutcome

	// Refresh, snapshot acquisition, and the live scan intentionally run outside
	// writeMu. Pin their backing resources against Close without joining the lock
	// used by checkpoints and foreground publishes.
	db.teardownMu.RLock()
	teardownHeld := true
	releaseTeardown := func() {
		if teardownHeld {
			db.teardownMu.RUnlock()
			teardownHeld = false
		}
	}
	defer releaseTeardown()
	if db.closing.Load() {
		return outcome, false, nil
	}

	stats, prepared, err := db.prepareLeafGenerationGCScan(ctx, opts.MaintenanceLimits, opts.DryRun, opts.DetachSealedCurrentWriters)
	outcome.stats = stats
	if err != nil || !prepared {
		return outcome, false, err
	}
	var recoverableRoots *RecoverableRootSet
	if opts.DryRun {
		recoverableRoots, err = db.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(ctx)
	} else {
		recoverableRoots, err = db.captureRecoverableRootSetWithMaintenanceLockHeld(ctx)
	}
	if err != nil {
		return outcome, false, err
	}
	defer recoverableRoots.Release()

	snap := db.AcquireSnapshot()
	if snap == nil {
		return outcome, false, ErrClosed
	}
	if len(snap.leafGenerationIDs) > 0 {
		snap.releaseLeafGenerationPins()
	}
	if snap.state == nil || snap.state.LeafGenerations == nil {
		_ = snap.Close()
		return outcome, false, nil
	}
	if err := opts.MaintenanceLimits.admitSnapshot(ctx, snap); err != nil {
		_ = snap.Close()
		return outcome, false, err
	}

	basis, ok, err := db.captureLeafGenerationGCScanBasis(snap, opts.MaintenanceLimits)
	if err != nil {
		_ = snap.Close()
		return outcome, false, err
	}
	if !ok {
		_ = snap.Close()
		return outcome, opts.DryRun, nil
	}

	liveGenerations, err := collectLiveLeafGenerationIDs(ctx, snap, opts.ProtectedRootIDs, opts.ProtectedSystemRootIDs)
	if err != nil {
		_ = snap.Close()
		return outcome, false, err
	}
	var recoverableLive map[uint64]struct{}
	if recoverableRoots != nil {
		recoverableLive, err = db.collectRecoverableLeafGenerationIDs(ctx, recoverableRoots, snap.state.LeafGenerations, opts.MaintenanceLimits)
		if err != nil {
			_ = snap.Close()
			if opts.DryRun && errors.Is(err, ErrRecoverableRootSetStale) {
				return outcome, true, nil
			}
			return outcome, false, err
		}
	}
	if err := snap.Close(); err != nil {
		return outcome, false, err
	}
	snap = nil
	releaseTeardown()

	if opts.DryRun {
		dryStats, stale, err := db.leafGenerationGCDryRunFromScan(basis, liveGenerations, recoverableLive, recoverableRoots)
		outcome.stats = dryStats
		return outcome, stale, err
	}
	outcome, err = db.leafGenerationGCApplyScan(basis, liveGenerations, recoverableLive, recoverableRoots)
	return outcome, false, err
}

type leafGenerationGCScanBasis struct {
	commitSeq                  uint64
	leafGenerationStateVersion uint64
	manifest                   *leafGenerationManifest
}

type leafGenerationGCDecision struct {
	stats                   LeafGenerationGCStats
	intermediateChanged     bool
	retiringRecoverableOnly bool
	zombieFileIDs           map[uint32]struct{}
}

func (db *DB) prepareLeafGenerationGCScan(ctx context.Context, limits LeafGenerationMaintenanceLimits, dryRun bool, detachSealedCurrentWriters bool) (LeafGenerationGCStats, bool, error) {
	var stats LeafGenerationGCStats
	if err := ctx.Err(); err != nil {
		return stats, false, err
	}
	if db.closing.Load() {
		return stats, false, nil
	}
	if err := db.admitLeafGenerationMaintenance(ctx, limits); err != nil {
		return stats, false, err
	}
	db.mu.RLock()
	if db.leafGenerationManifest == nil || db.valueLogManager == nil {
		db.mu.RUnlock()
		return stats, false, nil
	}
	valueLogManager := db.valueLogManager
	db.mu.RUnlock()

	// The caller's teardown read lock keeps Close from clearing or closing this
	// manager. Manager synchronization handles concurrent normal DB activity.
	if err := valueLogManager.Refresh(); err != nil {
		return stats, false, err
	}

	db.writeMu.Lock()
	runLeafGenerationGCExclusivePhaseHook(true)
	defer func() {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
	}()
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()

	if db.closing.Load() || db.leafGenerationManifest == nil || db.valueLogManager == nil {
		return stats, false, nil
	}
	if err := limits.admitManifest(db.leafGenerationManifest); err != nil {
		return stats, false, err
	}
	commitSeq := uint64(1)
	if state, ok := db.StateToken(); ok && state.CommitSeq != 0 {
		commitSeq = state.CommitSeq
	}
	if _, err := db.reconcileLeafGenerationManifestWithDirLocked(commitSeq); err != nil {
		return stats, false, err
	}
	var detachedSealedRawFileIDs map[uint32]struct{}
	if !dryRun {
		if err := db.flushDeferredLeafGenerationManifestLocked(); err != nil {
			return stats, false, err
		}
		if detachSealedCurrentWriters && db.leafPageLog != nil {
			db.mu.RLock()
			if db.leafGenerationManifest != nil {
				for _, gen := range db.leafGenerationManifest.Generations {
					if (gen.State != leafGenerationStateSealed && gen.State != leafGenerationStateRetiring) || len(gen.FileIDs) == 0 {
						continue
					}
					if detachedSealedRawFileIDs == nil {
						detachedSealedRawFileIDs = make(map[uint32]struct{}, len(db.leafGenerationManifest.Generations))
					}
					for _, rawID := range gen.FileIDs {
						if rawID != 0 {
							detachedSealedRawFileIDs[rawID] = struct{}{}
						}
					}
				}
			}
			db.mu.RUnlock()
			if len(detachedSealedRawFileIDs) > 0 {
				if err := detachSealedLeafPageLogSegments(db.leafPageLog, detachedSealedRawFileIDs); err != nil {
					return stats, false, err
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return stats, false, err
	}
	currentFileIDs, err := db.currentLeafPageLogRawFileIDSet()
	if err != nil {
		return stats, false, err
	}
	if len(detachedSealedRawFileIDs) > 0 {
		db.demoteSealedLeafLogCurrentWritable(detachedSealedRawFileIDs, currentFileIDs)
	}
	// Optimistic root publishers also replace the manifest under db.mu.
	db.mu.RLock()
	defer db.mu.RUnlock()
	// These are the decision builder's unconditional retention cases. They
	// cannot retire or normalize any segment, regardless of root reachability
	// or pins. Inspect the reconciled manifest under the same writer exclusion;
	// do not cache this negative result across producer changes. A rotation
	// after this sample can only defer reclamation until the next pass.
	for _, gen := range db.leafGenerationManifest.Generations {
		if db.leafGenerationHasRemoteSegment(nil, gen) {
			stats.RemoteImmutableSkippedGenerations++
			stats.RemoteImmutableSkippedBytes += db.leafGenerationRemoteBytes(nil, gen)
			continue
		}
		stats.GenerationsTotal++
		switch {
		case gen.State == leafGenerationStateWritable:
			stats.GenerationsWritable++
		case gen.State == leafGenerationStateSealed && leafGenerationRecordIntersectsFileIDSet(gen, currentFileIDs):
			stats.GenerationsLive++
		default:
			return LeafGenerationGCStats{}, true, nil
		}
	}
	// The caller still runs immutable manifest revision GC with its own fresh
	// recoverable-root capture. All-current producers do not prove old revision
	// debt absent, and this segment-only shortcut never authorizes a deletion.
	return stats, false, nil
}

func (db *DB) captureLeafGenerationGCScanBasis(snap *Snapshot, limits LeafGenerationMaintenanceLimits) (leafGenerationGCScanBasis, bool, error) {
	var basis leafGenerationGCScanBasis
	if snap == nil || snap.state == nil || snap.state.LeafGenerations == nil {
		return basis, false, nil
	}

	// Optimistic publishers swap the state and manifest under db.mu, so capture
	// the pair under that lock. The teardown read lock protects backing resources
	// from Close; snapshot references handle normal index-generation cutovers.
	db.mu.RLock()
	if err := limits.admitManifest(db.leafGenerationManifest); err != nil {
		db.mu.RUnlock()
		return basis, false, err
	}
	current := db.state.Load()
	var manifest *leafGenerationManifest
	if db.leafGenerationManifest != nil {
		manifest = db.leafGenerationManifest.clone()
	}
	db.mu.RUnlock()

	if current == nil || current.CommitSeq != snap.state.CommitSeq || current.LeafGenerationStateVersion != snap.state.LeafGenerationStateVersion {
		return basis, false, nil
	}
	if manifest == nil {
		return basis, false, nil
	}
	basis.commitSeq = snap.state.CommitSeq
	basis.leafGenerationStateVersion = snap.state.LeafGenerationStateVersion
	basis.manifest = manifest
	return basis, true, nil
}

func (db *DB) leafGenerationGCValidatedManifestClone(basis leafGenerationGCScanBasis) (*leafGenerationManifest, bool) {
	// See captureLeafGenerationGCScanBasis: db.mu serializes manifest swaps from
	// optimistic publishers that share writeMu.RLock with this maintenance path.
	db.mu.RLock()
	defer db.mu.RUnlock()

	current := db.state.Load()
	if current == nil || current.CommitSeq != basis.commitSeq || current.LeafGenerationStateVersion != basis.leafGenerationStateVersion {
		return nil, false
	}
	if !leafGenerationManifestsEqualForGC(basis.manifest, db.leafGenerationManifest) {
		return nil, false
	}
	manifest := db.leafGenerationManifest.clone()
	if manifest == nil {
		return nil, false
	}
	return manifest, true
}

func (db *DB) leafGenerationGCDryRunFromScan(basis leafGenerationGCScanBasis, liveGenerations, recoverableGenerations map[uint64]struct{}, recoverableRoots *RecoverableRootSet) (LeafGenerationGCStats, bool, error) {
	var stats LeafGenerationGCStats

	db.writeMu.Lock()
	runLeafGenerationGCExclusivePhaseHook(true)
	if db.closing.Load() {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
		return stats, false, nil
	}
	manifest, ok := db.leafGenerationGCValidatedManifestClone(basis)
	if !ok {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
		return stats, true, nil
	}
	currentLeafLogRawFileIDs, err := db.currentLeafPageLogRawFileIDSet()
	if err != nil {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
		return stats, false, err
	}
	filePaths := db.leafGenerationFilePaths(manifest)
	if err := recoverableRoots.Revalidate(); err != nil {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
		if errors.Is(err, ErrRecoverableRootSetStale) {
			return stats, true, nil
		}
		return stats, false, err
	}
	recoverableRoots.Release()
	runLeafGenerationGCExclusivePhaseHook(false)
	db.writeMu.Unlock()

	decision := db.buildLeafGenerationGCDecision(manifest, filePaths, currentLeafLogRawFileIDs, liveGenerations, recoverableGenerations, basis.commitSeq, true)
	return decision.stats, false, nil
}

func (db *DB) leafGenerationGCApplyScan(basis leafGenerationGCScanBasis, liveGenerations, recoverableGenerations map[uint64]struct{}, recoverableRoots *RecoverableRootSet) (leafGenerationGCAttemptOutcome, error) {
	var outcome leafGenerationGCAttemptOutcome

	db.writeMu.Lock()
	runLeafGenerationGCExclusivePhaseHook(true)
	defer func() {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
	}()
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	if db.closing.Load() {
		return outcome, nil
	}

	manifest, ok := db.leafGenerationGCValidatedManifestClone(basis)
	if !ok {
		return outcome, nil
	}
	currentLeafLogRawFileIDs, err := db.currentLeafPageLogRawFileIDSet()
	if err != nil {
		return outcome, err
	}
	filePaths := db.leafGenerationFilePaths(manifest)
	decision := db.buildLeafGenerationGCDecision(manifest, filePaths, currentLeafLogRawFileIDs, liveGenerations, recoverableGenerations, basis.commitSeq, false)
	outcome.stats = decision.stats
	outcome.retiringRecoverableOnly = decision.retiringRecoverableOnly
	if err := recoverableRoots.revalidateWithDurablePublishLockHeld(); err != nil {
		return outcome, err
	}
	recoverableRoots.Release()

	if len(decision.zombieFileIDs) > 0 {
		for fileID := range decision.zombieFileIDs {
			if err := db.valueLogManager.MarkZombie(fileID); err != nil && !errors.Is(err, valuelog.ErrFileNotFound) {
				return outcome, err
			}
			// A maintenance refresh can discover a previously deleted segment
			// that was never part of a published ValueLogSet. Such a file has no
			// Set release to trigger zombie deletion, so attempt the unpinned
			// removal directly. Snapshot- or identity-pinned files remain marked
			// zombie and are retried by the manager when their final pin releases.
			if _, err := db.valueLogManager.RemoveSegmentIfUnpinned(fileID); err != nil && !errors.Is(err, valuelog.ErrFileNotFound) {
				return outcome, err
			}
		}
		db.evictLeafPageReadCacheFileIDs(decision.zombieFileIDs)
	}

	if decision.intermediateChanged {
		if err := db.replaceLeafGenerationManifest(manifest); err != nil {
			return outcome, err
		}
		db.mu.Lock()
		db.leafGenerationManifest = manifest
		db.mu.Unlock()
	}
	if decision.intermediateChanged || len(decision.zombieFileIDs) > 0 {
		if err := db.publishLeafGenerationState(len(decision.zombieFileIDs) > 0); err != nil {
			return outcome, err
		}
	}
	if len(decision.zombieFileIDs) > 0 && db.valueLogManager != nil {
		// Await any bounded in-flight deletion workers and unlink newly-unpinned
		// zombie segments released by publishLeafGenerationState above so
		// pruneDeletedLeafGenerationRecords observes the completed unlink on disk.
		if err := db.valueLogManager.RemoveUnpinnedZombies(); err != nil {
			return outcome, err
		}
	}

	prePrune := manifest.clone()
	manifest, pruned, filesDeleted, err := db.pruneDeletedLeafGenerationRecords(manifest, filePaths)
	if err != nil {
		return outcome, fmt.Errorf("leaf generation gc: prune deleted generation records: %w", err)
	}
	outcome.hasUnprunedDeleted = manifestHasDeletedLeafGenerationRecord(manifest)
	if !pruned {
		return outcome, nil
	}
	outcome.stats.GenerationsDeleted = countPrunedLeafGenerations(prePrune, manifest)
	outcome.stats.FilesDeleted = filesDeleted
	if err := db.replaceLeafGenerationManifest(manifest); err != nil {
		return outcome, err
	}
	db.mu.Lock()
	db.leafGenerationManifest = manifest
	db.mu.Unlock()
	return outcome, db.publishLeafGenerationState(false)
}

// PruneDeletedLeafGenerations prunes already-Deleted leaf-generation manifest
// records whose segment files are no longer present on disk and removes their
// auxiliary record-length index files. It performs no index reachability scan
// and never marks live or sealed generations deleted.
func (db *DB) PruneDeletedLeafGenerations() (generationsDeleted int, filesDeleted int, err error) {
	return db.pruneDeletedLeafGenerations(true)
}

func (db *DB) pruneDeletedLeafGenerations(lockMaintenance bool) (generationsDeleted int, filesDeleted int, err error) {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {
		return 0, 0, nil
	}
	if lockMaintenance {
		db.maintenanceMu.Lock()
		defer db.maintenanceMu.Unlock()
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return 0, 0, err
	}
	db.teardownMu.RLock()
	if db.closing.Load() {
		db.teardownMu.RUnlock()
		return 0, 0, nil
	}
	db.mu.RLock()
	hasDeleted := manifestHasDeletedLeafGenerationRecord(db.leafGenerationManifest)
	valueLogManager := db.valueLogManager
	db.mu.RUnlock()
	if !hasDeleted {
		db.teardownMu.RUnlock()
		return 0, 0, nil
	}
	if valueLogManager != nil {
		if err := valueLogManager.RemoveUnpinnedZombies(); err != nil {
			db.teardownMu.RUnlock()
			return 0, 0, err
		}
	}
	db.teardownMu.RUnlock()

	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	if db.closing.Load() {
		return 0, 0, nil
	}
	db.mu.RLock()
	hasDeleted = manifestHasDeletedLeafGenerationRecord(db.leafGenerationManifest)
	var manifest *leafGenerationManifest
	if hasDeleted {
		manifest = db.leafGenerationManifest.clone()
	}
	db.mu.RUnlock()
	if !hasDeleted || manifest == nil {
		return 0, 0, nil
	}
	filePaths := db.leafGenerationFilePaths(manifest)
	prePrune := manifest.clone()
	prunedManifest, pruned, prunedFiles, err := db.pruneDeletedLeafGenerationRecords(manifest, filePaths)
	if err != nil {
		return 0, 0, fmt.Errorf("leaf generation gc: prune deleted generation records: %w", err)
	}
	if !pruned {
		return 0, 0, nil
	}
	prunedGens := countPrunedLeafGenerations(prePrune, prunedManifest)
	if err := db.replaceLeafGenerationManifest(prunedManifest); err != nil {
		return 0, 0, err
	}
	db.mu.Lock()
	db.leafGenerationManifest = prunedManifest
	db.mu.Unlock()
	if err := db.publishLeafGenerationState(false); err != nil {
		return 0, 0, err
	}
	return prunedGens, prunedFiles, nil
}

func (db *DB) collectRecoverableLeafGenerationIDs(ctx context.Context, roots *RecoverableRootSet, current *leafGenerationView, limits LeafGenerationMaintenanceLimits) (map[uint64]struct{}, error) {
	captured := roots.Roots()
	if len(captured) == 0 {
		return nil, ErrRecoverableRootSetStale
	}
	snap := roots.AcquireSnapshotForRoot(captured[0])
	if snap == nil {
		return nil, ErrRecoverableRootSetStale
	}
	if err := limits.admitSnapshot(ctx, snap); err != nil {
		_ = snap.Close()
		return nil, err
	}
	protectedRootIDs := make([]uint64, 0, len(captured))
	protectedSystemRootIDs := make([]uint64, 0, len(captured))
	for _, root := range captured {
		protectedRootIDs = append(protectedRootIDs, root.UserRootPageID)
		protectedSystemRootIDs = append(protectedSystemRootIDs, root.SystemRootPageID)
	}
	scan, err := db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:             maintenanceReachabilityLeafFileIDs,
		ProtectedRootIDs:       protectedRootIDs,
		ProtectedSystemRootIDs: protectedSystemRootIDs,
	})
	closeErr := snap.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return roots.leafGenerationIDsForFiles(scan.leafFileIDs, current)
}

func (db *DB) buildLeafGenerationGCDecision(manifest *leafGenerationManifest, filePaths map[uint32]string, currentLeafLogRawFileIDs map[uint32]struct{}, liveGenerations, recoverableGenerations map[uint64]struct{}, currentCommitSeq uint64, dryRun bool) leafGenerationGCDecision {
	decision := leafGenerationGCDecision{zombieFileIDs: make(map[uint32]struct{})}
	activeFileRefs := leafGenerationActiveFileRefCounts(manifest)
	for i := range manifest.Generations {
		gen := &manifest.Generations[i]
		if db.leafGenerationHasRemoteSegment(nil, *gen) {
			decision.stats.RemoteImmutableSkippedGenerations++
			decision.stats.RemoteImmutableSkippedBytes += db.leafGenerationRemoteBytes(nil, *gen)
			continue
		}
		genBytes := int64(0)
		genBytesKnown := false
		loadGenBytes := func() int64 {
			if !genBytesKnown {
				genBytes = leafGenerationRecordBytesTotal(*gen, filePaths, db.reportError)
				genBytesKnown = true
			}
			return genBytes
		}
		decision.stats.GenerationsTotal++
		if gen.State == leafGenerationStateDeleted {
			// Zombie state is in-memory only. After a reopen, deleted manifest records
			// whose files are still present must be marked zombie again so deletion is
			// retried, unless another active generation has legitimately reused the ID.
			seenFiles := make(map[uint32]struct{}, len(gen.FileIDs))
			for _, fileID := range gen.FileIDs {
				if fileID == 0 {
					continue
				}
				if _, seen := seenFiles[fileID]; seen {
					continue
				}
				seenFiles[fileID] = struct{}{}
				if activeFileRefs[fileID] > 0 {
					continue
				}
				if _, current := currentLeafLogRawFileIDs[fileID]; current {
					continue
				}
				decision.zombieFileIDs[page.ValueLogFileID(fileID)] = struct{}{}
			}
			continue
		}
		if gen.State == leafGenerationStateWritable {
			decision.stats.GenerationsWritable++
			continue
		}
		// Multiple physical leaf-log append writers can be current at once while
		// the generation manifest still records one file per generation. A sealed
		// generation that owns an active current writer must not be zombied just
		// because the current root no longer references its older pages; future
		// appends may still land in that file until the lane rotates or closes.
		if leafGenerationRecordIntersectsFileIDSet(*gen, currentLeafLogRawFileIDs) {
			decision.stats.GenerationsLive++
			if gen.State != leafGenerationStateSealed {
				gen.State = leafGenerationStateSealed
				decision.intermediateChanged = true
			}
			continue
		}
		if _, ok := liveGenerations[gen.GenerationID]; ok {
			decision.stats.GenerationsLive++
			if gen.State != leafGenerationStateSealed {
				gen.State = leafGenerationStateSealed
				decision.intermediateChanged = true
			}
			continue
		}
		// A generation referenced only by an independently recoverable root is
		// retained debt, not part of the currently visible tree. Keep it retiring
		// so a later pass can reclaim it after every durable fallback advances.
		if _, ok := recoverableGenerations[gen.GenerationID]; ok {
			decision.stats.GenerationsRetiring++
			if db.leafGenerationPins.count(gen.GenerationID) == 0 {
				decision.retiringRecoverableOnly = true
			}
			if gen.State != leafGenerationStateRetiring {
				gen.State = leafGenerationStateRetiring
				if currentCommitSeq > gen.RetiredCommitSeq {
					gen.RetiredCommitSeq = currentCommitSeq
				}
				decision.intermediateChanged = true
			}
			continue
		}
		if db.leafGenerationPins.count(gen.GenerationID) > 0 {
			decision.stats.GenerationsRetiring++
			if gen.State != leafGenerationStateRetiring {
				gen.State = leafGenerationStateRetiring
				if currentCommitSeq > gen.RetiredCommitSeq {
					gen.RetiredCommitSeq = currentCommitSeq
				}
				decision.intermediateChanged = true
			}
			continue
		}
		decision.stats.GenerationsEligible++
		if bytes := loadGenBytes(); bytes > 0 {
			decision.stats.BytesEligible += bytes
		}
		if dryRun {
			continue
		}
		if gen.State != leafGenerationStateDeleted {
			gen.State = leafGenerationStateDeleted
			if currentCommitSeq > gen.DeletedCommitSeq {
				gen.DeletedCommitSeq = currentCommitSeq
			}
			if bytes := loadGenBytes(); bytes > 0 {
				decision.stats.BytesDeleted += bytes
			}
			seenFiles := make(map[uint32]struct{}, len(gen.FileIDs))
			for _, fileID := range gen.FileIDs {
				if fileID == 0 {
					continue
				}
				if _, seen := seenFiles[fileID]; seen {
					continue
				}
				seenFiles[fileID] = struct{}{}
				// Malformed legacy manifests may mention a physical leaf segment in
				// more than one active generation. Deleting this generation must not
				// unlink a segment another active generation still references, but it
				// should still reclaim the file when this pass deletes the final active
				// reference.
				if activeFileRefs[fileID] > 0 {
					activeFileRefs[fileID]--
				}
				if activeFileRefs[fileID] > 0 {
					continue
				}
				decision.zombieFileIDs[page.ValueLogFileID(fileID)] = struct{}{}
			}
			decision.intermediateChanged = true
		}
	}
	return decision
}

func leafGenerationManifestsEqualForGC(a, b *leafGenerationManifest) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Version != b.Version || a.CurrentGenerationID != b.CurrentGenerationID || a.NextGenerationID != b.NextGenerationID || len(a.Generations) != len(b.Generations) {
		return false
	}
	for i := range a.Generations {
		ag, bg := a.Generations[i], b.Generations[i]
		if ag.GenerationID != bg.GenerationID || ag.State != bg.State || ag.CreatedCommitSeq != bg.CreatedCommitSeq || ag.SealedCommitSeq != bg.SealedCommitSeq || ag.RetiredCommitSeq != bg.RetiredCommitSeq || ag.DeletedCommitSeq != bg.DeletedCommitSeq || ag.PublishedCommitSeq != bg.PublishedCommitSeq {
			return false
		}
		if !leafGenerationFileIDsEqualForGC(ag.FileIDs, bg.FileIDs) {
			return false
		}
	}
	return true
}

func leafGenerationFileIDsEqualForGC(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (db *DB) currentLeafPageLogRawFileIDSet() (map[uint32]struct{}, error) {
	if db == nil || db.leafPageLog == nil {
		return nil, nil
	}
	segments, err := leafPageLogCurrentSegments(db.leafPageLog)
	if err != nil {
		return nil, err
	}
	if len(segments) == 0 {
		return nil, nil
	}
	out := make(map[uint32]struct{}, len(segments))
	for _, seg := range segments {
		rawFileID, ok := rawLeafGenerationFileID(seg.FileID)
		if !ok {
			continue
		}
		out[rawFileID] = struct{}{}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func leafGenerationRecordIntersectsFileIDSet(gen leafGenerationRecord, fileIDs map[uint32]struct{}) bool {
	if len(fileIDs) == 0 || len(gen.FileIDs) == 0 {
		return false
	}
	for _, fileID := range gen.FileIDs {
		if _, ok := fileIDs[fileID]; ok {
			return true
		}
	}
	return false
}

func leafGenerationActiveFileRefCounts(manifest *leafGenerationManifest) map[uint32]int {
	counts := make(map[uint32]int)
	if manifest == nil {
		return counts
	}
	for _, gen := range manifest.Generations {
		if gen.State == leafGenerationStateDeleted {
			continue
		}
		seen := make(map[uint32]struct{}, len(gen.FileIDs))
		for _, fileID := range gen.FileIDs {
			if fileID == 0 {
				continue
			}
			if _, ok := seen[fileID]; ok {
				continue
			}
			seen[fileID] = struct{}{}
			counts[fileID]++
		}
	}
	return counts
}

func collectLiveLeafGenerationIDs(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64) (map[uint64]struct{}, error) {
	live := make(map[uint64]struct{})
	if snap == nil || snap.db == nil {
		return live, nil
	}
	// GC deletion must not trust cached subtree/live reachability. A stale cache
	// can turn a live generation into a deletion candidate, while a fresh scan is
	// maintenance-only work outside the write/read happy path.
	scan, err := snap.db.leafGenerationLiveStatsForSnapshotUncachedWithProtectedRoots(ctx, snap, protectedRootIDs, protectedSystemRootIDs)
	if err != nil {
		return nil, err
	}
	for generationID, totals := range scan.Generations {
		if generationID == 0 || (totals.LiveBytes <= 0 && totals.LivePages <= 0) {
			continue
		}
		live[generationID] = struct{}{}
	}
	return live, nil
}

func (db *DB) leafGenerationFilePaths(manifest *leafGenerationManifest) map[uint32]string {
	paths := make(map[uint32]string)
	if db == nil || manifest == nil || db.valueLogManager == nil {
		return paths
	}
	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil {
		return paths
	}
	defer func() { _ = db.valueLogManager.Release(set) }()
	for _, gen := range manifest.Generations {
		for _, fileID := range gen.FileIDs {
			if fileID == 0 {
				continue
			}
			if f := set.Files[page.ValueLogFileID(fileID)]; f != nil && f.Path != "" {
				paths[fileID] = f.Path
				continue
			}
			paths[fileID] = leafGenerationFallbackPath(db.dir, fileID)
		}
	}
	return paths
}

func leafGenerationFallbackPath(rootDir string, fileID uint32) string {
	if rootDir == "" || fileID == 0 {
		return ""
	}
	lane, seq := valuelog.DecodeFileID(fileID)
	return filepath.Join(LeafLogDirPath(rootDir), fmt.Sprintf("value-l%d-%06d.log", lane, seq))
}

func leafGenerationRecordBytesTotal(gen leafGenerationRecord, filePaths map[uint32]string, report func(error)) int64 {
	var total int64
	for _, fileID := range gen.FileIDs {
		if fileID == 0 {
			continue
		}
		path := filePaths[fileID]
		if path == "" {
			continue
		}
		info, err := os.Stat(path)
		if err != nil {
			if report != nil && !os.IsNotExist(err) {
				report(fmt.Errorf("treedb: stat leaf generation file %d (%s): %w", fileID, path, err))
			}
			continue
		}
		total += info.Size()
	}
	return total
}

func (db *DB) pruneDeletedLeafGenerationRecords(manifest *leafGenerationManifest, filePaths map[uint32]string) (*leafGenerationManifest, bool, int, error) {
	if manifest == nil {
		return nil, false, 0, nil
	}
	pruned := false
	filesDeleted := 0
	var prunedFileIDs []uint32
	for _, gen := range manifest.Generations {
		if gen.State != leafGenerationStateDeleted || !leafGenerationFilesMissing(gen.FileIDs, filePaths) {
			continue
		}
		pruned = true
		filesDeleted += len(gen.FileIDs)
		prunedFileIDs = append(prunedFileIDs, gen.FileIDs...)
	}
	if !pruned {
		return manifest, false, 0, nil
	}
	if err := db.removeLeafGenerationRecordLengthIndexes(prunedFileIDs); err != nil {
		return manifest, false, 0, err
	}
	// The input may already back a published view. Pruning must not mutate it.
	next := manifest.clone()
	kept := next.Generations[:0]
	for _, gen := range next.Generations {
		if gen.State == leafGenerationStateDeleted && leafGenerationFilesMissing(gen.FileIDs, filePaths) {
			continue
		}
		kept = append(kept, gen)
	}
	next.Generations = kept
	return next, true, filesDeleted, nil
}

func (db *DB) removeLeafGenerationRecordLengthIndexes(fileIDs []uint32) error {
	if db == nil || len(fileIDs) == 0 {
		return nil
	}
	var errs []error
	for _, fileID := range fileIDs {
		if fileID == 0 {
			continue
		}
		path := leafGenerationRecordLengthIndexPath(db.dir, fileID)
		_, err := removePersistentFile(filepath.Dir(path), path, durabilitycut.ResourceAuxiliary)
		if err != nil {
			errs = append(errs, fmt.Errorf("remove leaf generation record-length index %d (%s): %w", fileID, path, err))
			continue
		}
		db.leafGenerationRecordLengthMu.Lock()
		delete(db.leafGenerationRecordLengthByFile, fileID)
		db.leafGenerationRecordLengthMu.Unlock()
	}
	return errors.Join(errs...)
}

func leafGenerationFilesMissing(fileIDs []uint32, filePaths map[uint32]string) bool {
	if len(fileIDs) == 0 {
		return true
	}
	for _, fileID := range fileIDs {
		path := filePaths[fileID]
		if path == "" {
			return false
		}
		if _, err := os.Stat(path); err == nil {
			return false
		} else if !os.IsNotExist(err) {
			return false
		}
	}
	return true
}

func countPrunedLeafGenerations(before, after *leafGenerationManifest) int {
	if before == nil {
		return 0
	}
	afterSet := make(map[uint64]struct{})
	if after != nil {
		for _, gen := range after.Generations {
			afterSet[gen.GenerationID] = struct{}{}
		}
	}
	count := 0
	for _, gen := range before.Generations {
		if gen.State != leafGenerationStateDeleted {
			continue
		}
		if _, ok := afterSet[gen.GenerationID]; ok {
			continue
		}
		count++
	}
	return count
}

func (db *DB) publishLeafGenerationState(refreshValueLogSet bool) error {
	if db == nil {
		return nil
	}
	db.rootReuseMu.Lock()
	defer db.rootReuseMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	oldState := db.state.Load()
	if oldState == nil {
		return nil
	}

	var valueLogSet = oldState.ValueLogSet
	if refreshValueLogSet {
		if db.valueLogManager != nil {
			if err := db.valueLogManager.Refresh(); err != nil {
				return err
			}
			valueLogSet = db.valueLogManager.CurrentSetNoRefresh()
		}
	} else if valueLogSet != nil && db.valueLogManager != nil {
		db.valueLogManager.Acquire(valueLogSet)
	}

	newState := &DBState{
		primaryRoot:       oldState.primaryRoot,
		CommitSeq:         oldState.CommitSeq,
		RootPageID:        oldState.RootPageID,
		SystemRootPageID:  oldState.SystemRootPageID,
		AppliedCommandLSN: oldState.AppliedCommandLSN,
		MaxEntryRevision:  oldState.MaxEntryRevision,
		ValueLogSet:       valueLogSet,
		LeafGenerations:   db.currentLeafGenerationView(),
	}
	if newState.LeafGenerations != nil {
		db.leafGenerationStateVersion++
		newState.LeafGenerationStateVersion = db.leafGenerationStateVersion
	} else {
		newState.LeafGenerationStateVersion = oldState.LeafGenerationStateVersion
	}
	db.state.Store(newState)
	db.publishSnapshotView(db.idx.Load(), newState, db.valueLogManager, nil)
	if oldState.ValueLogSet != nil && db.valueLogManager != nil {
		return db.valueLogManager.Release(oldState.ValueLogSet)
	}
	return nil
}
