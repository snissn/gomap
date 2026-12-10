package collections

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

// ColumnAssetGCOptions controls safe M15B column asset segment reclamation.
type ColumnAssetGCOptions struct {
	DryRun bool
	// TruncateUnpublishedTails enables opt-in recovery of strictly trailing
	// unpublished append bytes [maxRefEnd..segment.bytes) on canonical regular
	// .tca segments when reachability fails closed solely due to
	// unknown_segments. Default false preserves strict fail-closed behavior.
	// Ignored when DryRun is true.
	TruncateUnpublishedTails bool
	// MaxStalePlanRetries bounds how many additional fresh-plan GC passes
	// ColumnAssetGC executes when a pass aborts with ErrColumnAssetGCPlanStale
	// or ErrRecoverableRootSetStale (including after partial deletion progress
	// when a concurrent background root publication advances mid-loop).
	// Zero (default) preserves strict single-pass fail-closed semantics.
	MaxStalePlanRetries int
	maxReplayAssetBytes int64 // internal bounded epoch input; zero preserves existing callers
	// Discovery limits have the same semantics as ColumnAssetReachabilityOptions.
	MaxSegmentEntries   int
	MaxManifestRecords  int
	MaxManifestBytes    int64
	MaxLifecycleEntries int
	// Detailed keeps detailed ref and segment entries in the returned plan.
	Detailed bool
	// SegmentDetails keeps segment-level entries in the returned plan without
	// retaining per-ref entries.
	SegmentDetails                   bool
	CandidateRefs                    []ColumnAssetRef
	PendingRefs                      []ColumnAssetRef
	PreparedRefs                     []ColumnAssetRef
	PreparedQueryRefs                []ColumnAssetRef
	QuarantineRefs                   []ColumnAssetRef
	QuarantineSegments               []ColumnAssetQuarantineSegment
	PinnedRefs                       []ColumnAssetRef
	releaseVectorPartitionReclaimIDs map[string]struct{}
}

// ColumnAssetGCStats summarizes safe whole-segment column asset reclamation.
type ColumnAssetGCStats struct {
	DryRun bool

	Plan ColumnAssetReachabilityPlan

	SegmentsEligible               int
	SegmentsDeleted                int
	SegmentsRetained               int
	BytesEligible                  int64
	BytesDeleted                   int64
	BytesRetained                  int64
	RemoteImmutableSkippedSegments int
	RemoteImmutableSkippedBytes    int64
}

// ErrColumnAssetGCPlanStale reports that a parent directory, candidate file,
// exact byte frontier, or committed-root witness no longer matches GC
// planning. Callers may retry from a fresh reachability plan; changed storage
// is never touched.
var ErrColumnAssetGCPlanStale = errors.New("collections: column asset GC plan identity changed")

// Use the same bounded convergence budget as RecoverableRootSet capture. A
// durable-root candidate can advance after GC captures its recovery closure;
// only a pass that has not deleted anything may be rebuilt from fresh roots.
const columnAssetGCRecoverableRootAttempts = 8

func shouldRetryColumnAssetGCFromFreshRecoverableRoots(err error, stats ColumnAssetGCStats, attempt int) bool {
	return errors.Is(err, backenddb.ErrRecoverableRootSetStale) &&
		stats.SegmentsDeleted == 0 &&
		attempt+1 < columnAssetGCRecoverableRootAttempts
}

var (
	columnAssetGCTestHookMu             sync.RWMutex
	removeColumnAssetGCSegment          func(string) error
	syncColumnAssetGCDeletedSegmentsDir func(string) error
	columnAssetStableDeleteBeforeUnlink func()
	columnAssetStableDeleteAfterPlan    func()
)

type columnAssetGCPlannedSegment struct {
	entry          ColumnAssetReachabilitySegmentEntry
	parentIdentity rootpublication.StableIdentity
	childIdentity  rootpublication.StableIdentity
}

type columnAssetStableSegmentDeleter struct {
	segmentDir     string
	parent         *os.File
	registry       *rootpublication.IdentityPinRegistry
	parentIdentity rootpublication.StableIdentity
	leases         []*rootpublication.IdentityDeleteLease
	removed        bool
}

func newColumnAssetStableSegmentDeleter(segmentDir string, registry *rootpublication.IdentityPinRegistry) (*columnAssetStableSegmentDeleter, error) {
	if registry == nil {
		return nil, errors.New("collections: stable column segment delete requires identity pin registry")
	}
	parent, err := os.Open(segmentDir)
	if err != nil {
		return nil, err
	}
	parentIdentity, err := rootpublication.StableIdentityFromFile(parent)
	if err != nil {
		_ = parent.Close()
		return nil, err
	}
	return &columnAssetStableSegmentDeleter{segmentDir: segmentDir, parent: parent, registry: registry, parentIdentity: parentIdentity}, nil
}

func (deleter *columnAssetStableSegmentDeleter) delete(planned columnAssetGCPlannedSegment, validatePlanCurrent func() error) (bool, error) {
	fileID := planned.entry.FileID
	if deleter == nil || deleter.parent == nil || fileID == 0 {
		return false, errors.New("collections: incomplete stable column segment delete")
	}
	if !rootpublication.SamePhysicalIdentity(deleter.parentIdentity, planned.parentIdentity) {
		return false, fmt.Errorf("%w: parent directory rebound for file_id=%d", ErrColumnAssetGCPlanStale, fileID)
	}
	name := columnAssetSegmentFileName(fileID)
	resource, err := rootpublication.OpenStableChildFile(deleter.parent, name, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer resource.Close()
	identity, err := rootpublication.StableIdentityFromFile(resource)
	if err != nil {
		return false, err
	}
	if !rootpublication.SamePhysicalIdentity(identity, planned.childIdentity) {
		return false, fmt.Errorf("%w: candidate rebound for file_id=%d", ErrColumnAssetGCPlanStale, fileID)
	}
	// Detect publications that completed after planning before consulting the
	// pin registry. Such a publication may itself pin this identity; returning a
	// generic retained result would hide that the destructive plan is stale.
	if validatePlanCurrent != nil {
		if err := validatePlanCurrent(); err != nil {
			return false, err
		}
	}
	namespace := filepath.ToSlash(filepath.Join(filepath.Clean(deleter.segmentDir), name))
	lease, err := deleter.registry.BeginDeleteAt(identity, namespace)
	if err != nil {
		return false, err
	}
	abort := true
	defer func() {
		if abort {
			lease.Abort()
		}
	}()
	removeHook, _, beforeUnlink := columnAssetStableDeleteHooks()
	if beforeUnlink != nil {
		beforeUnlink()
	}
	info, err := resource.Stat()
	if err != nil {
		return false, err
	}
	if info.Size() != planned.entry.Bytes {
		return false, fmt.Errorf("%w: candidate frontier changed for file_id=%d planned_bytes=%d current_bytes=%d",
			ErrColumnAssetGCPlanStale, fileID, planned.entry.Bytes, info.Size())
	}
	if err := rootpublication.ValidateStableChildLink(deleter.parent, resource, name); err != nil {
		return false, err
	}
	if validatePlanCurrent != nil {
		if err := validatePlanCurrent(); err != nil {
			return false, err
		}
	}
	if removeHook != nil {
		err = removeHook(filepath.Join(deleter.segmentDir, name))
	} else {
		err = rootpublication.RemoveStableChildFile(deleter.parent, name)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := deleter.registry.ForgetStableNamespaceLink(deleter.parent, resource, name); err != nil {
		return false, err
	}
	abort = false
	deleter.leases = append(deleter.leases, lease)
	deleter.removed = true
	return true, nil
}

func (deleter *columnAssetStableSegmentDeleter) finish(cause error) error {
	err, _ := deleter.finishWithStatus(cause)
	return err
}

func (deleter *columnAssetStableSegmentDeleter) finishWithStatus(cause error) (error, bool) {
	if deleter == nil {
		return cause, false
	}
	var syncErr error
	if deleter.removed {
		_, syncHook, _ := columnAssetStableDeleteHooks()
		if syncHook != nil {
			syncErr = syncHook(deleter.segmentDir)
		} else if deleter.parent != nil {
			syncErr = deleter.parent.Sync()
		}
	}
	for _, lease := range deleter.leases {
		lease.Commit()
	}
	deleter.leases = nil
	var closeErr error
	if deleter.parent != nil {
		closeErr = deleter.parent.Close()
		deleter.parent = nil
	}
	return errors.Join(cause, syncErr, closeErr), syncErr != nil || closeErr != nil
}

func deleteColumnAssetSegmentWithStableLease(segmentDir string, fileID uint32, registry *rootpublication.IdentityPinRegistry) (bool, error) {
	planned, found, err := planColumnAssetStableSegmentDelete(segmentDir, fileID)
	if err != nil || !found {
		return false, err
	}
	deleter, err := newColumnAssetStableSegmentDeleter(segmentDir, registry)
	if err != nil {
		return false, err
	}
	deleted, err := deleter.delete(planned, nil)
	return deleted, deleter.finish(err)
}

func planColumnAssetStableSegmentDelete(segmentDir string, fileID uint32) (columnAssetGCPlannedSegment, bool, error) {
	var planned columnAssetGCPlannedSegment
	parent, err := os.Open(segmentDir)
	if err != nil {
		return planned, false, err
	}
	defer parent.Close()
	planned.parentIdentity, err = rootpublication.StableIdentityFromFile(parent)
	if err != nil {
		return planned, false, err
	}
	resource, err := rootpublication.OpenStableChildFile(parent, columnAssetSegmentFileName(fileID), os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return planned, false, nil
	}
	if err != nil {
		return planned, false, err
	}
	defer resource.Close()
	planned.childIdentity, err = rootpublication.StableIdentityFromFile(resource)
	if err != nil {
		return planned, false, err
	}
	info, err := resource.Stat()
	if err != nil {
		return planned, false, err
	}
	planned.entry.FileID = fileID
	planned.entry.Bytes = info.Size()
	return planned, true, nil
}

func columnAssetStableDeleteHooks() (func(string) error, func(string) error, func()) {
	columnAssetGCTestHookMu.RLock()
	defer columnAssetGCTestHookMu.RUnlock()
	return removeColumnAssetGCSegment, syncColumnAssetGCDeletedSegmentsDir, columnAssetStableDeleteBeforeUnlink
}

func setColumnAssetStableDeleteBeforeUnlinkTestHook(hook func()) func() {
	columnAssetGCTestHookMu.Lock()
	previous := columnAssetStableDeleteBeforeUnlink
	columnAssetStableDeleteBeforeUnlink = hook
	columnAssetGCTestHookMu.Unlock()
	return func() {
		columnAssetGCTestHookMu.Lock()
		columnAssetStableDeleteBeforeUnlink = previous
		columnAssetGCTestHookMu.Unlock()
	}
}

func columnAssetStableDeleteAfterPlanHook() func() {
	columnAssetGCTestHookMu.RLock()
	defer columnAssetGCTestHookMu.RUnlock()
	return columnAssetStableDeleteAfterPlan
}

func setColumnAssetStableDeleteAfterPlanTestHook(hook func()) func() {
	columnAssetGCTestHookMu.Lock()
	previous := columnAssetStableDeleteAfterPlan
	columnAssetStableDeleteAfterPlan = hook
	columnAssetGCTestHookMu.Unlock()
	return func() {
		columnAssetGCTestHookMu.Lock()
		columnAssetStableDeleteAfterPlan = previous
		columnAssetGCTestHookMu.Unlock()
	}
}

// ColumnAssetGC reclaims only complete, canonical column asset segments that
// M15A reachability proves wholly reclaimable. Mixed segments remain rewrite
// debt for M15C; incomplete reachability fails closed before deletion.
func (c *Collection) ColumnAssetGC(ctx context.Context, opts ColumnAssetGCOptions) (ColumnAssetGCStats, error) {
	var stats ColumnAssetGCStats
	if c == nil {
		return stats, errCollectionNil
	}
	if c.db == nil {
		return stats, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	maxRetries := opts.MaxStalePlanRetries
	if maxRetries < 0 {
		maxRetries = 0
	}
	runPass := func(passOpts ColumnAssetGCOptions) (ColumnAssetGCStats, columnAssetGCPassMeta, error) {
		if passOpts.DryRun {
			return c.columnAssetGCWithMeta(ctx, passOpts)
		}
		if err := c.db.CheckStorageMaintenanceReady(); err != nil {
			return ColumnAssetGCStats{}, columnAssetGCPassMeta{}, err
		}
		// Destructive GC and durable vector-partition publication both protect
		// column assets. Keep their shared order storage barrier -> collection
		// mutation, including planning and recoverable-root revalidation. Taking
		// only the mutation lock here would let publication reserve the storage
		// barrier and then advance root-publication state between the GC plan and
		// its delete witness.
		var passStats ColumnAssetGCStats
		var passMeta columnAssetGCPassMeta
		var mutationErr error
		mutationErr = c.withVectorPartitionStorageMutationV1("column_asset_gc", func() error {
			passStats, passMeta, mutationErr = c.columnAssetGCWithMeta(ctx, passOpts)
			return mutationErr
		})
		return passStats, passMeta, mutationErr
	}

	var cumulativeDeletedSegments int
	var cumulativeDeletedBytes int64
	var deletedFileIDSet map[uint32]struct{}
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		passOpts := opts
		if len(deletedFileIDSet) > 0 && len(opts.CandidateRefs) > 0 {
			filtered := make([]ColumnAssetRef, 0, len(opts.CandidateRefs))
			for _, ref := range opts.CandidateRefs {
				if _, deleted := deletedFileIDSet[ref.FileID]; deleted {
					continue
				}
				filtered = append(filtered, ref)
			}
			passOpts.CandidateRefs = filtered
		}
		passStats, passMeta, err := runPass(passOpts)
		if len(passMeta.deletedFileIDs) > 0 {
			if deletedFileIDSet == nil {
				deletedFileIDSet = make(map[uint32]struct{}, len(passMeta.deletedFileIDs))
			}
			for _, fid := range passMeta.deletedFileIDs {
				if fid != 0 {
					deletedFileIDSet[fid] = struct{}{}
				}
			}
		}
		stats = mergeColumnAssetGCPassStats(stats, cumulativeDeletedSegments, cumulativeDeletedBytes, passStats)
		cumulativeDeletedSegments = stats.SegmentsDeleted
		cumulativeDeletedBytes = stats.BytesDeleted
		if err == nil {
			return stats, nil
		}
		if attempt >= maxRetries || !passMeta.retryableStale {
			return stats, err
		}
		if waitErr := waitColumnAssetGCStaleRetryBackoff(ctx, attempt); waitErr != nil {
			return stats, waitErr
		}
	}
	return stats, nil
}

type columnAssetGCPassMeta struct {
	deletedFileIDs []uint32
	retryableStale bool
}

func isColumnAssetGCStalePlanError(err error) bool {
	return errors.Is(err, ErrColumnAssetGCPlanStale) || errors.Is(err, backenddb.ErrRecoverableRootSetStale)
}

func mergeColumnAssetGCPassStats(prior ColumnAssetGCStats, priorDeletedSegments int, priorDeletedBytes int64, pass ColumnAssetGCStats) ColumnAssetGCStats {
	if pass.Plan.PlanCommitSeq == 0 && pass.SegmentsEligible == 0 && pass.SegmentsDeleted == 0 && pass.SegmentsRetained == 0 && prior.Plan.PlanCommitSeq != 0 {
		return prior
	}
	merged := pass
	merged.SegmentsDeleted = priorDeletedSegments + pass.SegmentsDeleted
	merged.BytesDeleted = addColumnAssetReachabilityBytes(priorDeletedBytes, pass.BytesDeleted)
	merged.SegmentsEligible = priorDeletedSegments + pass.SegmentsEligible
	merged.BytesEligible = addColumnAssetReachabilityBytes(priorDeletedBytes, pass.BytesEligible)
	return merged
}

func waitColumnAssetGCStaleRetryBackoff(ctx context.Context, attempt int) error {
	shift := attempt
	if shift > 3 {
		shift = 3
	}
	delay := 5 * time.Millisecond << shift
	if delay > 50*time.Millisecond {
		delay = 50 * time.Millisecond
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Destructive callers must hold withVectorPartitionStorageMutationV1 across
// planning, deletion and any accounting refresh. A successful return includes
// required directory sync; partial deletion stats on error are not refund credit.
func (c *Collection) columnAssetGC(ctx context.Context, opts ColumnAssetGCOptions) (ColumnAssetGCStats, error) {
	stats, _, err := c.columnAssetGCWithMeta(ctx, opts)
	return stats, err
}

func (c *Collection) columnAssetGCWithMeta(ctx context.Context, opts ColumnAssetGCOptions) (stats ColumnAssetGCStats, meta columnAssetGCPassMeta, err error) {
	var nonRetryableErr bool
	defer func() {
		stats.Plan = columnAssetGCPlanForDetail(stats.Plan, opts.Detailed, opts.SegmentDetails)
		if err != nil && !nonRetryableErr && isColumnAssetGCStalePlanError(err) {
			meta.retryableStale = true
		}
	}()
	needSegmentEntries := !opts.DryRun || opts.Detailed || opts.SegmentDetails
	planOpts, err := c.columnAssetLifecycleAugmentReachabilityOptionsWithContext(ctx, ColumnAssetReachabilityOptions{
		MaxSegmentEntries:                     opts.MaxSegmentEntries,
		MaxManifestRecords:                    opts.MaxManifestRecords,
		MaxManifestBytes:                      opts.MaxManifestBytes,
		MaxLifecycleEntries:                   opts.MaxLifecycleEntries,
		Detailed:                              opts.Detailed,
		SegmentDetails:                        needSegmentEntries,
		ProtectCandidateRefsForOlderSnapshots: true,
		CandidateRefs:                         opts.CandidateRefs,
		PendingRefs:                           opts.PendingRefs,
		PreparedRefs:                          opts.PreparedRefs,
		PreparedQueryRefs:                     opts.PreparedQueryRefs,
		QuarantineRefs:                        opts.QuarantineRefs,
		QuarantineSegments:                    opts.QuarantineSegments,
		PinnedRefs:                            opts.PinnedRefs,
		releaseVectorPartitionReclaimIDs:      opts.releaseVectorPartitionReclaimIDs,
	})
	if err != nil {
		return ColumnAssetGCStats{}, meta, err
	}
	plan, _, err := c.planColumnAssetReachability(ctx, columnAssetReachabilityOptionsInternal{
		ColumnAssetReachabilityOptions: planOpts,
	})
	stats = ColumnAssetGCStats{
		DryRun:                         opts.DryRun,
		Plan:                           plan,
		SegmentsRetained:               columnAssetGCExistingSegmentCount(plan),
		BytesRetained:                  plan.Segments.BytesTotal,
		RemoteImmutableSkippedSegments: plan.Segments.RemoteImmutableSkipped,
		RemoteImmutableSkippedBytes:    plan.Segments.BytesRemoteImmutableSkipped,
	}
	if err != nil {
		return stats, meta, c.columnAssetGCNormalizeMaintenanceRaceError(err)
	}
	if !plan.Complete {
		if opts.DryRun {
			return stats, meta, nil
		}
		if opts.TruncateUnpublishedTails && columnAssetGCPlanEligibleForTailTruncation(plan) {
			truncated, truncErr := c.truncateUnpublishedColumnAssetTails(ctx, plan, planOpts, opts)
			if truncErr != nil {
				return stats, meta, truncErr
			}
			if truncated {
				planOpts, err = c.columnAssetLifecycleAugmentReachabilityOptionsWithContext(ctx, ColumnAssetReachabilityOptions{
					MaxSegmentEntries:                     opts.MaxSegmentEntries,
					MaxManifestRecords:                    opts.MaxManifestRecords,
					MaxManifestBytes:                      opts.MaxManifestBytes,
					MaxLifecycleEntries:                   opts.MaxLifecycleEntries,
					Detailed:                              opts.Detailed,
					SegmentDetails:                        needSegmentEntries,
					ProtectCandidateRefsForOlderSnapshots: true,
					CandidateRefs:                         opts.CandidateRefs,
					PendingRefs:                           opts.PendingRefs,
					PreparedRefs:                          opts.PreparedRefs,
					PreparedQueryRefs:                     opts.PreparedQueryRefs,
					QuarantineRefs:                        opts.QuarantineRefs,
					QuarantineSegments:                    opts.QuarantineSegments,
					PinnedRefs:                            opts.PinnedRefs,
					releaseVectorPartitionReclaimIDs:      opts.releaseVectorPartitionReclaimIDs,
				})
				if err != nil {
					return stats, meta, err
				}
				plan, _, err = c.planColumnAssetReachability(ctx, columnAssetReachabilityOptionsInternal{
					ColumnAssetReachabilityOptions: planOpts,
				})
				stats = ColumnAssetGCStats{
					DryRun:                         opts.DryRun,
					Plan:                           plan,
					SegmentsRetained:               columnAssetGCExistingSegmentCount(plan),
					BytesRetained:                  plan.Segments.BytesTotal,
					RemoteImmutableSkippedSegments: plan.Segments.RemoteImmutableSkipped,
					RemoteImmutableSkippedBytes:    plan.Segments.BytesRemoteImmutableSkipped,
				}
				if err != nil {
					return stats, meta, c.columnAssetGCNormalizeMaintenanceRaceError(err)
				}
			}
		}
	}
	if !plan.Complete {
		if opts.DryRun {
			return stats, meta, nil
		}
		return stats, meta, fmt.Errorf("%w: collection=%q namespace=%q uncertain_refs=%d unknown_segments=%d missing_segments=%d out_of_bounds_refs=%d quarantine_segment_mismatches=%d unconvertible_pins=%d",
			ErrColumnAssetReachabilityIncomplete,
			plan.Collection,
			plan.Namespace,
			plan.Refs.Uncertain,
			plan.Segments.Unknown,
			plan.Segments.Missing,
			plan.Segments.OutOfBoundsRefs,
			plan.Segments.QuarantineSegmentMismatches,
			plan.MappedResources.UnconvertiblePins,
		)
	}
	if opts.DryRun && !needSegmentEntries {
		stats.SegmentsEligible = plan.Segments.Reclaimable
		stats.BytesEligible = plan.Segments.BytesWholeReclaimable
		return stats, meta, nil
	}

	if opts.DryRun {
		if len(plan.SegmentEntries) == 0 {
			// Non-detailed dry-runs keep the allocation profile bounded by using
			// the canonical segment summary instead of materializing entries.
			stats.SegmentsEligible = plan.Segments.Reclaimable
			stats.BytesEligible = plan.Segments.BytesWholeReclaimable
			return stats, meta, nil
		}
		namespace, err := columnAssetManagerNamespaceForRoot(c.db.ColumnAssetRootDir(), plan.Namespace)
		if err != nil {
			return stats, meta, err
		}
		for _, entry := range plan.SegmentEntries {
			if err := ctx.Err(); err != nil {
				return stats, meta, err
			}
			if !columnAssetGCSegmentEligibleForDelete(namespace.SegmentDir, entry) {
				continue
			}
			stats.SegmentsEligible++
			stats.BytesEligible += entry.Bytes
		}
		return stats, meta, nil
	}

	namespace, err := columnAssetManagerNamespaceForRoot(c.db.ColumnAssetRootDir(), plan.Namespace)
	if err != nil {
		return stats, meta, err
	}
	eligible := make([]columnAssetGCPlannedSegment, 0, plan.Segments.Reclaimable)
	exactDeleteSupported := rootpublication.StableRelativeNamespaceSupported()
	legacyEligible := 0
	for _, entry := range plan.SegmentEntries {
		if err := ctx.Err(); err != nil {
			return stats, meta, err
		}
		if !columnAssetGCSegmentEligibleForDelete(namespace.SegmentDir, entry) {
			continue
		}
		if exactDeleteSupported {
			if !rootpublication.SamePhysicalIdentity(entry.plannedParentIdentity, entry.plannedParentIdentity) ||
				!rootpublication.SamePhysicalIdentity(entry.plannedChildIdentity, entry.plannedChildIdentity) {
				continue
			}
		} else {
			legacyEligible++
		}
		stats.SegmentsEligible++
		stats.BytesEligible = addColumnAssetReachabilityBytes(stats.BytesEligible, entry.ReclaimableBytes)
		if exactDeleteSupported {
			eligible = append(eligible, columnAssetGCPlannedSegment{
				entry: entry, parentIdentity: entry.plannedParentIdentity, childIdentity: entry.plannedChildIdentity,
			})
		}
	}
	// Re-check after planning while still under the mutation lock so destructive
	// deletion cannot proceed if the handle became closed, read-only, or
	// command-WAL-poisoned while reachability was being computed.
	if err := c.db.CheckStorageMaintenanceReady(); err != nil {
		return stats, meta, err
	}
	if !exactDeleteSupported && legacyEligible != 0 {
		return stats, meta, fmt.Errorf("%w: destructive column asset GC requires exact relative namespace authority", rootpublication.ErrNamespacePersistenceUnsupported)
	}
	if len(eligible) == 0 {
		return stats, meta, nil
	}
	recoverableRoots, err := c.db.CaptureRecoverableRootSet(ctx)
	if err != nil {
		return stats, meta, err
	}
	defer recoverableRoots.Release()
	if err := c.pinRecoverableColumnAssetSegments(ctx, recoverableRoots, planOpts.CandidateRefs, opts); err != nil {
		return stats, meta, err
	}
	if hook := columnAssetStableDeleteAfterPlanHook(); hook != nil {
		hook()
	}
	deleter, err := newColumnAssetStableSegmentDeleter(namespace.SegmentDir, c.db.StableResourceIdentityPinRegistry())
	if err != nil {
		return stats, meta, err
	}

	for _, planned := range eligible {
		entry := planned.entry
		if err := ctx.Err(); err != nil {
			finishErr, persistenceFailed := deleter.finishWithStatus(err)
			if persistenceFailed {
				nonRetryableErr = true
			}
			return stats, meta, finishErr
		}
		deleted, err := deleter.delete(planned, func() error {
			if err := recoverableRoots.Revalidate(); err != nil {
				if !errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
					nonRetryableErr = true
				}
				return errors.Join(ErrColumnAssetGCPlanStale, err)
			}
			currentCommitSeq, currentSystemRoot := dbCommitSeqAndSystemRoot(c.db)
			if currentCommitSeq != plan.PlanCommitSeq || currentSystemRoot != plan.SystemRoot {
				return fmt.Errorf("%w: committed root changed for collection=%q planned_commit_seq=%d current_commit_seq=%d planned_system_root=%d current_system_root=%d",
					ErrColumnAssetGCPlanStale,
					plan.Collection,
					plan.PlanCommitSeq,
					currentCommitSeq,
					plan.SystemRoot,
					currentSystemRoot,
				)
			}
			return nil
		})
		if err != nil {
			// A publication owner can pin an otherwise unreachable segment
			// between planning and deletion. Retain it for a later GC pass.
			if errors.Is(err, rootpublication.ErrResourcePinned) {
				continue
			}
			finishErr, persistenceFailed := deleter.finishWithStatus(err)
			if persistenceFailed {
				nonRetryableErr = true
			}
			return stats, meta, finishErr
		}
		if !deleted {
			continue
		}
		meta.deletedFileIDs = append(meta.deletedFileIDs, entry.FileID)
		stats.SegmentsDeleted++
		stats.BytesDeleted = addColumnAssetReachabilityBytes(stats.BytesDeleted, entry.ReclaimableBytes)
		stats.SegmentsRetained--
		stats.BytesRetained = subColumnAssetReachabilityBytesFloor(stats.BytesRetained, entry.ReclaimableBytes)
	}
	if err := deleter.finish(nil); err != nil {
		nonRetryableErr = true
		return stats, meta, err
	}
	return stats, meta, nil
}

func columnAssetGCPlanEligibleForTailTruncation(plan ColumnAssetReachabilityPlan) bool {
	return !plan.Complete &&
		!plan.pinStateIncomplete &&
		plan.Segments.Unknown > 0 &&
		plan.Refs.Uncertain == 0 &&
		plan.Segments.Missing == 0 &&
		plan.Segments.OutOfBoundsRefs == 0 &&
		plan.Segments.QuarantineSegmentMismatches == 0 &&
		plan.MappedResources.UnconvertiblePins == 0
}

func (c *Collection) truncateUnpublishedColumnAssetTails(
	ctx context.Context,
	plan ColumnAssetReachabilityPlan,
	planOpts ColumnAssetReachabilityOptions,
	opts ColumnAssetGCOptions,
) (bool, error) {
	namespace, err := columnAssetManagerNamespaceForRoot(c.db.ColumnAssetRootDir(), plan.Namespace)
	if err != nil {
		return false, err
	}
	unknowns := make([]ColumnAssetReachabilitySegmentEntry, 0, plan.Segments.Unknown)
	for _, entry := range plan.SegmentEntries {
		if entry.Status != ColumnAssetReachabilitySegmentUnknown {
			continue
		}
		unknowns = append(unknowns, entry)
	}
	if len(unknowns) == 0 || len(unknowns) != plan.Segments.Unknown {
		return false, nil
	}
	for _, entry := range unknowns {
		if !entry.tailTruncateEligible ||
			entry.FileID == 0 ||
			entry.tailTruncateEnd <= 0 ||
			entry.tailTruncateEnd >= entry.Bytes ||
			entry.Path != columnAssetReachabilitySegmentPath(namespace.SegmentDir, columnAssetSegmentFileName(entry.FileID)) ||
			!rootpublication.SamePhysicalIdentity(entry.plannedParentIdentity, entry.plannedParentIdentity) ||
			!rootpublication.SamePhysicalIdentity(entry.plannedChildIdentity, entry.plannedChildIdentity) {
			// Any non-eligible unknown segment keeps GC strictly fail-closed
			// without mutating any sibling segment.
			return false, nil
		}
	}
	// Never truncate trailing bytes while an older reader snapshot is pinned
	// (or in-flight acquiring an older view) below PlanCommitSeq: superseded
	// refs on a live segment may still be read by that older snapshot without
	// appearing in the active manifest. This check runs before
	// CaptureRecoverableRootSet because CaptureRecoverableRootSet itself
	// registers a reader-capable pin at the oldest recoverable durable root;
	// once no older reader pin exists or is in flight at PlanCommitSeq,
	// monotonic commitSeq prevents any future AcquireSnapshot from observing a
	// catalog older than PlanCommitSeq, while recoverableRoots plus
	// maxRecoverableEndByFile protects every durable fallback root.
	if plan.PlanCommitSeq == 0 || c.columnAssetReachabilityOlderSnapshotPinned(plan.PlanCommitSeq) {
		return false, nil
	}
	if err := c.db.CheckStorageMaintenanceReady(); err != nil {
		return false, err
	}
	if !rootpublication.StableRelativeNamespaceSupported() {
		return false, fmt.Errorf("%w: destructive column asset GC tail truncation requires exact relative namespace authority", rootpublication.ErrNamespacePersistenceUnsupported)
	}
	registry := c.db.StableResourceIdentityPinRegistry()
	if registry == nil {
		return false, errors.New("collections: stable column segment tail truncation requires identity pin registry")
	}
	recoverableRoots, err := c.db.CaptureRecoverableRootSet(ctx)
	if err != nil {
		return false, err
	}
	defer recoverableRoots.Release()
	maxRecoverableEndByFile, err := c.pinRecoverableColumnAssetSegmentsWithMaxEnds(ctx, recoverableRoots, planOpts.CandidateRefs, opts, plan.Namespace)
	if err != nil {
		return false, err
	}
	for _, entry := range unknowns {
		if registry.IsRetired(entry.plannedChildIdentity) {
			return false, nil
		}
		if maxRecoverableEndByFile[entry.FileID] > entry.tailTruncateEnd {
			return false, nil
		}
	}

	validatePlanCurrent := func() error {
		if err := recoverableRoots.Revalidate(); err != nil {
			return errors.Join(ErrColumnAssetGCPlanStale, err)
		}
		currentCommitSeq, currentSystemRoot := dbCommitSeqAndSystemRoot(c.db)
		if currentCommitSeq != plan.PlanCommitSeq || currentSystemRoot != plan.SystemRoot {
			return fmt.Errorf("%w: committed root changed for collection=%q planned_commit_seq=%d current_commit_seq=%d planned_system_root=%d current_system_root=%d",
				ErrColumnAssetGCPlanStale,
				plan.Collection,
				plan.PlanCommitSeq,
				currentCommitSeq,
				plan.SystemRoot,
				currentSystemRoot,
			)
		}
		return nil
	}

	truncatedAny := false
	for _, entry := range unknowns {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := truncateOneUnpublishedColumnAssetTail(namespace.SegmentDir, entry, registry, validatePlanCurrent); err != nil {
			if errors.Is(err, rootpublication.ErrResourcePinned) && !truncatedAny {
				return false, nil
			}
			return false, err
		}
		truncatedAny = true
	}
	return true, nil
}

func truncateOneUnpublishedColumnAssetTail(
	segmentDir string,
	entry ColumnAssetReachabilitySegmentEntry,
	registry *rootpublication.IdentityPinRegistry,
	validatePlanCurrent func() error,
) (retErr error) {
	lock := columnAssetSegmentWriteLock(entry.Path)
	lock.Lock()
	defer lock.Unlock()

	if registry.IsRetired(entry.plannedChildIdentity) {
		return fmt.Errorf("%w: candidate retired for file_id=%d", ErrColumnAssetGCPlanStale, entry.FileID)
	}
	parent, err := rootpublication.OpenStableParent(segmentDir)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, parent.Close()) }()

	parentID, err := rootpublication.StableIdentityFromFile(parent)
	if err != nil {
		return err
	}
	if !rootpublication.SamePhysicalIdentity(parentID, entry.plannedParentIdentity) {
		return fmt.Errorf("%w: parent directory rebound for file_id=%d", ErrColumnAssetGCPlanStale, entry.FileID)
	}
	name := columnAssetSegmentFileName(entry.FileID)
	child, err := rootpublication.OpenStableChildFile(parent, name, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, child.Close()) }()

	childID, err := rootpublication.StableIdentityFromFile(child)
	if err != nil {
		return err
	}
	if !rootpublication.SamePhysicalIdentity(childID, entry.plannedChildIdentity) {
		return fmt.Errorf("%w: candidate rebound for file_id=%d", ErrColumnAssetGCPlanStale, entry.FileID)
	}
	truncateNamespace := filepath.ToSlash(filepath.Join(filepath.Clean(segmentDir), name))
	truncateLease, err := registry.BeginTruncateAt(childID, truncateNamespace, uint64(entry.tailTruncateEnd))
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			truncateLease.Abort()
		}
	}()
	if err := rootpublication.ValidateStableChildLink(parent, child, name); err != nil {
		return err
	}
	info, err := child.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != entry.Bytes {
		return fmt.Errorf("%w: candidate frontier changed for file_id=%d planned_bytes=%d current_bytes=%d",
			ErrColumnAssetGCPlanStale, entry.FileID, entry.Bytes, info.Size())
	}
	if validatePlanCurrent != nil {
		if err := validatePlanCurrent(); err != nil {
			return err
		}
	}
	if err := child.Truncate(entry.tailTruncateEnd); err != nil {
		return err
	}
	if err := rootpublication.SyncStableFile(child); err != nil {
		return err
	}
	if err := rootpublication.SyncStableNamespace(parent); err != nil {
		return err
	}
	truncateLease.Commit()
	committed = true
	return nil
}

type recoverableColumnAssetReplayBasis struct {
	minimumGeneration  uint64
	appliedCommandLSN  uint64
	manifestGeneration uint64
	collection         string
	config             ColumnStoreConfig
}

type recoverableColumnAssetReplayClassifier func(ColumnAssetRef, recoverableColumnAssetReplayBasis) (bool, error)

func recoverableColumnAssetReplayRefs(
	candidateRefs []ColumnAssetRef,
	bases []recoverableColumnAssetReplayBasis,
	requiresReplayBefore func(uint64) bool,
	classify recoverableColumnAssetReplayClassifier,
) ([]ColumnAssetRef, error) {
	if len(candidateRefs) == 0 || len(bases) == 0 || requiresReplayBefore == nil || classify == nil {
		return nil, nil
	}
	replayRefs := make([]ColumnAssetRef, 0, len(candidateRefs))
	for _, ref := range candidateRefs {
		if ref.Generation == 0 {
			continue
		}
		for _, basis := range bases {
			if basis.minimumGeneration != 0 && ref.Generation < basis.minimumGeneration && basis.config.AssetManager != nil && ref.Namespace == basis.config.AssetManager.Namespace {
				continue
			}
			if basis.appliedCommandLSN == 0 || basis.manifestGeneration == 0 ||
				ref.Generation > basis.manifestGeneration || !requiresReplayBefore(basis.appliedCommandLSN) {
				continue
			}
			replayable, err := classify(ref, basis)
			if err != nil {
				return nil, err
			}
			if replayable {
				replayRefs = append(replayRefs, ref)
				break
			}
		}
	}
	return replayRefs, nil
}

func (c *Collection) pinRecoverableColumnAssetSegments(ctx context.Context, roots *backenddb.RecoverableRootSet, candidateRefs []ColumnAssetRef, opts ColumnAssetGCOptions) error {
	_, err := c.pinRecoverableColumnAssetSegmentsWithMaxEnds(ctx, roots, candidateRefs, opts, "")
	return err
}

func (c *Collection) pinRecoverableColumnAssetSegmentsWithMaxEnds(ctx context.Context, roots *backenddb.RecoverableRootSet, candidateRefs []ColumnAssetRef, opts ColumnAssetGCOptions, trackNamespace string) (map[uint32]int64, error) {
	if c == nil || c.db == nil || roots == nil {
		return nil, backenddb.ErrRecoverableRootSetStale
	}
	seenPaths := make(map[string]struct{})
	var maxEndByFile map[uint32]int64
	if trackNamespace != "" {
		maxEndByFile = make(map[uint32]int64)
	}
	visibleReplayBases := make([]recoverableColumnAssetReplayBasis, 0, 2)
	// This lower bound is valid only for the supported continuously managed
	// command-WAL collection. Missing or incompatible roots disable it; never
	// infer an incarnation from a schema hash or skip an unknown predecessor.
	floorKnown := c.db.CommandWALEnabled() && c.db.ResolvedProfile() == backenddb.ProfileCommandWALDurable
	var minimumGeneration uint64
	var floorMeta *CollectionMeta
	pinRefs := func(refs []ColumnAssetRef) error {
		for _, ref := range refs {
			if trackNamespace != "" && ref.Namespace == trackNamespace && ref.FileID != 0 {
				if ref.Offset < 0 || ref.Length < 0 || ref.Offset > (1<<63-1)-ref.Length {
					return fmt.Errorf("collections: invalid recoverable column asset range ref=%+v", ref)
				}
				if end := ref.Offset + ref.Length; end > maxEndByFile[ref.FileID] {
					maxEndByFile[ref.FileID] = end
				}
			}
			path, err := columnAssetSegmentPath(c.db.ColumnAssetRootDir(), ref)
			if err != nil {
				return err
			}
			path = filepath.Clean(path)
			if _, ok := seenPaths[path]; ok {
				continue
			}
			if opts.MaxLifecycleEntries > 0 && len(seenPaths) >= opts.MaxLifecycleEntries {
				return ErrColumnAssetReachabilityLifecycleLimit
			}
			file, err := os.Open(path)
			if err != nil {
				return fmt.Errorf("collections: open recoverable column asset %q: %w", path, err)
			}
			pinErr := roots.PinStableFile(file)
			closeErr := file.Close()
			if pinErr != nil {
				return fmt.Errorf("collections: pin recoverable column asset %q: %w", path, pinErr)
			}
			if closeErr != nil {
				return closeErr
			}
			seenPaths[path] = struct{}{}
		}
		return nil
	}
	for _, root := range roots.Roots() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		snapshot := roots.AcquireSnapshotForRoot(root)
		if snapshot == nil {
			return nil, backenddb.ErrRecoverableRootSetStale
		}
		// Recoverable roots may intentionally be older than the collection's
		// current catalog. Loading one is an audit operation: it must not replace
		// the handle-local latest catalog cache with historical state.
		catalog, err := loadCollectionCatalog(snapshot, c.collectionName())
		if err != nil {
			_ = snapshot.Close()
			if errors.Is(err, errCollectionNotFound) {
				floorKnown = false
				continue
			}
			return nil, fmt.Errorf("collections: capture recoverable column catalog at commit_seq=%d: %w", root.CommitSeq, err)
		}
		if catalog == nil {
			floorKnown = false
			_ = snapshot.Close()
			continue
		}
		cfgPtr := catalog.meta.Options.ColumnStore
		if cfgPtr == nil || !cfgPtr.Enabled {
			floorKnown = false
			_ = snapshot.Close()
			continue
		}
		cfg := *cfgPtr
		if cfg.ActiveManifest == nil {
			floorKnown = false
			if cfg.RecoveryAuthoritativeManifest != nil {
				_ = snapshot.Close()
				return nil, fmt.Errorf("collections: recoverable column catalog at commit_seq=%d has recovery manifest without active manifest", root.CommitSeq)
			}
			_ = snapshot.Close()
			continue
		}
		rootName := catalog.columnManifestRootName
		if rootName == "" && cfg.ManifestRoot != nil {
			rootName = cfg.ManifestRoot.Name
		}
		if rootName == "" {
			rootName = collectionColumnManifestRootName(catalog.meta.Name)
		}
		if cfg.ActiveManifest.Format != columnSourceDirectoryFormatV2 && (opts.MaxManifestRecords > 0 || opts.MaxManifestBytes > 0) {
			if err := validateColumnManifestScanBudget(ctx, snapshot, catalog.rootID(rootName), opts.MaxManifestRecords, opts.MaxManifestBytes); err != nil {
				_ = snapshot.Close()
				return nil, err
			}
		}
		var view columnPhysicalScanSnapshotView
		var viewErr error
		if cfg.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
			view, viewErr = c.prepareColumnSourceDirectoryReachabilityAtSnapshotV2(ctx, snapshot, catalog, catalog.rootID(rootName), cfg, opts.MaxManifestRecords, opts.MaxManifestBytes)
		} else {
			view, viewErr = c.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(snapshot, catalog, catalog.meta.Name, catalog.rootID(rootName), cfg, true, columnManifestScanAllSidecars())
		}
		var capturedBaseRefs []ColumnAssetRef
		if viewErr == nil && catalog.typedGraphBase != nil {
			if opts.MaxManifestRecords > 0 || opts.MaxManifestBytes > 0 {
				if baseRoot := catalog.typedGraphBase.roots[collectionColumnManifestRootName(catalog.meta.Name)]; baseRoot != 0 {
					viewErr = validateColumnManifestScanBudget(ctx, snapshot, baseRoot, opts.MaxManifestRecords, opts.MaxManifestBytes)
				}
			}
			if viewErr == nil {
				requirements, _, reqErr := catalog.typedGraphBase.requirementsAtSnapshot(snapshot)
				if reqErr != nil {
					viewErr = reqErr
				} else if len(requirements.Obligations) != 0 {
					capturedBaseRefs = make([]ColumnAssetRef, 0, len(requirements.Obligations))
					for _, obligation := range requirements.Obligations {
						capturedBaseRefs = append(capturedBaseRefs, ColumnAssetRef{
							Kind:       ColumnAssetKind(obligation.Kind),
							Namespace:  obligation.Namespace,
							Generation: obligation.Generation,
							PartID:     obligation.PartID,
							FileID:     uint32(obligation.FileID),
							Offset:     obligation.Offset,
							Length:     obligation.Length,
							Checksum:   obligation.Checksum,
						})
					}
				}
			}
		}
		closeErr := snapshot.Close()
		if viewErr != nil {
			return nil, fmt.Errorf("collections: capture recoverable column assets at commit_seq=%d: %w", root.CommitSeq, viewErr)
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if !recoverableColumnAssetReplayFloorCompatible(floorKnown, floorMeta, &catalog.meta) {
			floorKnown = false
		} else {
			if floorMeta == nil {
				meta := catalog.meta
				floorMeta = &meta
			}
			if minimumGeneration == 0 || cfg.ActiveManifest.Generation < minimumGeneration {
				minimumGeneration = cfg.ActiveManifest.Generation
			}
		}
		if root.Visible {
			if identity := view.FullConfig.RecoveryAuthoritativeManifest; identity != nil &&
				identity.Generation != 0 && view.FullConfig.RecoveryAuthoritativeAppliedCommandLSN != 0 {
				visibleReplayBases = append(visibleReplayBases, recoverableColumnAssetReplayBasis{
					appliedCommandLSN:  view.FullConfig.RecoveryAuthoritativeAppliedCommandLSN,
					manifestGeneration: identity.Generation,
					collection:         catalog.meta.Name,
					config:             view.FullConfig,
				})
			}
		}
		if err := pinRefs(columnPhysicalScanSnapshotViewAssetRefs(view)); err != nil {
			return nil, err
		}
		if err := pinRefs(capturedBaseRefs); err != nil {
			return nil, err
		}
	}
	// A durable fallback behind any visible command-WAL frontier can replay
	// authoritative generations that the corresponding visible manifest has
	// since superseded. Preserve each root's LSN, generation, collection, and
	// configuration as one basis so candidate parsing never mixes authorities.
	if floorKnown {
		for i := range visibleReplayBases {
			visibleReplayBases[i].minimumGeneration = minimumGeneration
		}
	}
	replayRefs, err := recoverableColumnAssetReplayRefs(
		candidateRefs,
		visibleReplayBases,
		roots.RequiresReplayBefore,
		func(ref ColumnAssetRef, basis recoverableColumnAssetReplayBasis) (bool, error) {
			if opts.maxReplayAssetBytes > 0 && (ref.Length < 0 || ref.Length > opts.maxReplayAssetBytes) {
				return false, errTypedGraphOverlayFoldNeeded
			}
			return recoverableColumnAssetReplayCandidate(
				c.db.ColumnAssetRootDir(), ref, basis.collection, basis.config, basis.appliedCommandLSN,
			)
		},
	)
	if err != nil {
		return nil, err
	}
	if err := pinRefs(replayRefs); err != nil {
		return nil, err
	}
	if err := roots.Revalidate(); err != nil {
		return nil, err
	}
	return maxEndByFile, nil
}

func recoverableColumnAssetReplayFloorCompatible(managedCommandWAL bool, first, next *CollectionMeta) bool {
	if !managedCommandWAL || next == nil {
		return false
	}
	cfg := next.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.ActiveManifest == nil || cfg.ActiveManifest.Generation == 0 || cfg.RecoveryAuthoritativeManifest == nil || cfg.RecoveryAuthoritativeManifest.Generation == 0 || cfg.RecoveryAuthoritativeAppliedCommandLSN == 0 || cfg.AssetManager == nil || cfg.AssetManager.Namespace == "" {
		return false
	}
	if first == nil {
		return true
	}
	previous := first.Options.ColumnStore
	return previous != nil && previous.AssetManager != nil && previous.SchemaHash == cfg.SchemaHash && previous.AssetManager.Namespace == cfg.AssetManager.Namespace && sameCollectionMetaIgnoringColumnManifestProgress(*first, *next)
}

func recoverableColumnAssetReplayCandidate(rootDir string, ref ColumnAssetRef, collection string, cfg ColumnStoreConfig, visibleRecoveryLSN uint64) (bool, error) {
	if visibleRecoveryLSN == 0 {
		return false, nil
	}
	raw, err := readColumnPhysicalAssetFromManager(rootDir, ref)
	if err != nil {
		// An unreadable candidate is ambiguous until exact namespace/identity
		// validation immediately before deletion. Fail closed so a transient I/O
		// error cannot silently drop a required replay input.
		return false, fmt.Errorf("collections: read recoverable column asset kind=%q namespace=%q file_id=%d: %w", ref.Kind, ref.Namespace, ref.FileID, err)
	}
	switch ref.Kind {
	case ColumnAssetKindTCS1PartImage:
		header, _, _, err := parseColumnPhysicalAssetScanHeader(raw, ref, collection, &cfg, "")
		if err != nil {
			return false, nil
		}
		return header.AppliedCommandLSN != 0 && header.AppliedCommandLSN <= visibleRecoveryLSN, nil
	case ColumnAssetKindTCS1TypedColumnPart:
		image, err := typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			return false, nil
		}
		return image.PartID == ref.PartID, nil
	default:
		// Aggregate metadata, dictionary/int64 sidecars, HNSW packs, and
		// query-ready assets are rebuildable derived accelerators.
		return false, nil
	}
}

func columnAssetGCExistingSegmentCount(plan ColumnAssetReachabilityPlan) int {
	segments := plan.Segments.Total - plan.Segments.Missing
	if segments < 0 {
		return 0
	}
	return segments
}

func columnAssetGCSegmentEligibleForDelete(segmentDir string, entry ColumnAssetReachabilitySegmentEntry) bool {
	if entry.Status != ColumnAssetReachabilitySegmentReclaimable ||
		entry.FileID == 0 ||
		entry.Path == "" ||
		entry.Bytes < 0 ||
		entry.ProtectedBytes != 0 ||
		entry.UnknownBytes != 0 ||
		entry.ReclaimableBytes != entry.Bytes {
		return false
	}
	expected := columnAssetReachabilitySegmentPath(segmentDir, columnAssetSegmentFileName(entry.FileID))
	if entry.Path != expected {
		return false
	}
	return true
}

func (c *Collection) columnAssetGCNormalizeMaintenanceRaceError(err error) error {
	if err == nil || c == nil || c.db == nil {
		return err
	}
	maintenanceErr := c.db.CheckStorageMaintenanceReady()
	if maintenanceErr != nil {
		return errors.Join(err, maintenanceErr)
	}
	return err
}

func columnAssetGCPlanForDetail(plan ColumnAssetReachabilityPlan, detailed, segmentDetails bool) ColumnAssetReachabilityPlan {
	if detailed {
		return plan
	}
	plan.Entries = nil
	if !segmentDetails {
		plan.SegmentEntries = nil
	}
	return plan
}

func setColumnAssetGCTestHooks(remove func(string) error, syncDeletedDir func(string) error) func() {
	columnAssetGCTestHookMu.Lock()
	prevRemove := removeColumnAssetGCSegment
	prevSync := syncColumnAssetGCDeletedSegmentsDir
	if remove != nil {
		removeColumnAssetGCSegment = remove
	}
	if syncDeletedDir != nil {
		syncColumnAssetGCDeletedSegmentsDir = syncDeletedDir
	}
	columnAssetGCTestHookMu.Unlock()
	return func() {
		columnAssetGCTestHookMu.Lock()
		removeColumnAssetGCSegment = prevRemove
		syncColumnAssetGCDeletedSegmentsDir = prevSync
		columnAssetGCTestHookMu.Unlock()
	}
}

func subColumnAssetReachabilityBytesFloor(total, delta int64) int64 {
	if delta <= 0 {
		return total
	}
	if total <= delta {
		return 0
	}
	return total - delta
}
