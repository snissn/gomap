package db

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	batchpkg "github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/adaptive"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/primaryarena"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/zipper"
)

// Only temporary refusal of the frozen group's pre-enqueue snapshot receipt
// can set these markers. Cleanup must also succeed before retry.
var (
	errRootPublicationSnapshotRegistryRefused   = fmt.Errorf("candidate snapshot registry: %w", ErrSnapshotCapacity)
	errRootPublicationSnapshotAllocationRefused = fmt.Errorf("candidate snapshot allocation: %w", memtable.ErrCOWCapacity)
)

// IsOnlyRootPublicationSnapshotAdmissionRefusal recognizes the receipt
// through wrapped errors without suppressing any candidate or group cleanup.
func IsOnlyRootPublicationSnapshotAdmissionRefusal(err error) bool {
	for err != nil {
		if err == errRootPublicationSnapshotRegistryRefused || err == errRootPublicationSnapshotAllocationRefused {
			return true
		}
		switch e := err.(type) {
		case interface{ Unwrap() []error }:
			causes := e.Unwrap()
			if len(causes) != 1 {
				return false
			}
			err = causes[0]
		case interface{ Unwrap() error }:
			err = e.Unwrap()
		default:
			return false
		}
	}
	return false
}

type privatePrimaryConstructionV6 interface {
	primaryarena.ReadRootConstructionV6
	AbortPrivatePrimaryConstructionV6() error
}

type nativeOrderedRootTransition struct {
	base uint64
	next uint64
}

// RootPublicationBuildGroup stages a logical cached apply across bounded
// backend batches. Intermediate batches build private COW roots only. The final
// batch transfers one complete root into one PreparedRootCandidate.
//
// This is an internal cross-package bridge for caching; callers outside TreeDB
// internals must not depend on it as a stable API.
type RootPublicationBuildGroup struct {
	// Only the four newest current outputs can be borrowed synchronously.
	// This is a read-capability window, never a construction limit or registry.
	nativeBuiltRoots             [4]uint64
	nativeBuiltRootCount         uint8
	nativeRootTransitions        []nativeOrderedRootTransition
	startLeafSegments            []LeafPageLogSegment
	startLeafSegmentsErr         error
	leafSegmentObservationActive bool
	outerLeafSegmentsAdded       bool
	vlogRefDeltaUncovered        bool
	nativeResources              *rootpublication.StableResourceSet
	nativeRequirements           rootpublication.StableLogicalObligationRequirements
	nativeAppend                 rootpublication.StableLogicalObligationMutation
	nativeRequirementWork        rootpublication.StableResourceClosureWork
	nativeRequirementsFallback   func() (rootpublication.StableLogicalObligationRequirements, rootpublication.StableResourceClosureWork, error)
	negativeCoverage             *negativeRootCoverage
	mu                           sync.Mutex
	activeConcurrentNativeBuilds atomic.Int32

	db                  *DB
	coordinator         *rootpublication.Coordinator
	builder             *rootpublication.BuilderToken
	idx                 *indexGen
	tracker             *allocTracker
	registryID          int64
	registered          bool
	capturedBasis       *Snapshot
	capturedBasisStripe int
	captureLease        *StableResourceCaptureLease
	snapshotAdmit       func(SnapshotAllocationSizes) error
	snapshotAdopt       func(*Snapshot) error
	snapshotCancel      func() error
	snapshotReceipt     *Snapshot
	physicalSeal        rootpublication.PhysicalSealReceipt
	acceptedPrefixCut   rootpublication.AcceptedCut

	retrySnapshotAdmission bool

	// Only original factory outputs enter these two custody cells. baseRoot is
	// borrowed and never enters them. A failed disposal preserves both originals.
	primaryCurrent         primaryarena.ReadRootConstructionV6
	primaryNext            primaryarena.ReadRootConstructionV6
	primaryNextAbortErr    error
	primaryCurrentAbortErr error
	cleanupErr             error
	primaryFailedNext      *RootPublicationBuildGroup
	primaryFailure         primaryCleanupFailureV5
	dataCleanupFailure     originalDBCleanupFailure

	baseRoot    uint64
	currentRoot uint64
	systemRoot  uint64
	baseSeq     uint64

	retired                 []uint64
	metrics                 adaptive.Metrics
	vlogRefDelta            *valueLogRefDelta
	touchedValueLogSegments map[uint32]struct{}
	pinnedValueLogSegments  map[uint32]struct{}
	maxEntryRevision        page.EntryRevision
	vacuumMutations         []rootPublicationBuildGroupVacuumMutation

	teardownLocked       bool
	writeLocked          bool
	durablePublishLocked bool
	skipStagedSystemOps  bool
	failed               bool
	accepted             bool
	closed               bool
}

type rootPublicationBuildGroupVacuumMutation struct {
	entries []batchpkg.Entry
	ranges  []batchpkg.DeleteRange
}

// BeginRootPublicationBuildGroup admits one logical multi-batch root build.
// Every batch must attach the returned group, marking exactly one final batch.
// Close is mandatory on every path and aborts an unfinished build.
func (db *DB) BeginRootPublicationBuildGroup() (*RootPublicationBuildGroup, error) {
	return db.beginRootPublicationBuildGroup(nil, nil)
}

var ErrRootPublicationBasisMismatch = errors.New("root publication captured basis mismatch")

// BeginRootPublicationBuildGroupFromSnapshot uses the captured user tree as
// the build basis. The active snapshot pin excludes in-place changes and page
// reuse, so identical index handle/root identity proves the same user tree.
// The semantic system root belongs to the same complete logical basis. A
// changed root set requires an explicit coherent handoff; this never rebases.
func (db *DB) BeginRootPublicationBuildGroupFromSnapshot(basis *Snapshot) (*RootPublicationBuildGroup, error) {
	if basis == nil {
		return nil, ErrRootPublicationBasisMismatch
	}
	return db.beginRootPublicationBuildGroup(basis, nil)
}

// BeginRootPublicationBuildGroupBorrowingLease uses the original admitted job's
// teardown ownership. Borrowers neither reacquire nor release teardownMu.
func (db *DB) BeginRootPublicationBuildGroupBorrowingLease(basis *Snapshot, lease *StableResourceCaptureLease) (*RootPublicationBuildGroup, error) {
	if basis == nil || lease == nil {
		return nil, ErrRootPublicationBasisMismatch
	}
	if err := lease.ValidateDBV1(db); err != nil {
		return nil, err
	}
	return db.beginRootPublicationBuildGroup(basis, lease)
}

func (db *DB) beginRootPublicationBuildGroup(basis *Snapshot, lease *StableResourceCaptureLease) (_ *RootPublicationBuildGroup, retErr error) {
	if db == nil {
		return nil, ErrClosed
	}
	group := &RootPublicationBuildGroup{db: db, captureLease: lease}
	group.dataCleanupFailure.payload = group
	if lease == nil {
		db.teardownMu.RLock()
		group.teardownLocked = true
	} else if err := lease.ValidateDBV1(db); err != nil {
		return nil, err
	}
	if basis != nil {
		basisStripe, err := basis.beginRead()
		if err != nil {
			if group.teardownLocked {
				db.teardownMu.RUnlock()
			}
			return nil, err
		}
		group.capturedBasis = basis
		group.capturedBasisStripe = basisStripe
	}

	defer func() {
		if retErr == nil {
			return
		}
		group.mu.Lock()
		retErr = errors.Join(retErr, group.cleanupLocked(true))
		group.mu.Unlock()
	}()
	if db.readOnly {
		return nil, ErrReadOnly
	}
	if lease == nil && db.closing.Load() {
		return nil, ErrClosed
	}
	if err := db.publicationPoisonedError(); err != nil {
		return nil, err
	}
	for {
		// The teardown admission keeps Close out. Vacuum replaces the runtime
		// under db.mu, then retires it outside the cutover. Capture both
		// pointers while the runtime is still current, without holding db.mu
		// across builder admission, which can wait for publication.
		db.mu.RLock()
		runtime := db.rootPublication
		var coordinator *rootpublication.Coordinator
		if runtime != nil {
			coordinator = runtime.coordinator
		}
		db.mu.RUnlock()
		if coordinator == nil {
			return nil, errors.New("missing root publication coordinator")
		}
		if hook := db.testBuildGroupAfterRuntimeCaptureHook; hook != nil {
			hook()
		}
		builder, err := coordinator.AcquireBuilder(context.Background())
		if err != nil {
			if err == rootpublication.ErrClosed && !db.closing.Load() {
				db.mu.RLock()
				displaced := db.rootPublication != nil && db.rootPublication != runtime
				db.mu.RUnlock()
				if displaced {
					if poison := db.publicationPoisonedError(); poison != nil {
						return nil, poison
					}
					continue
				}
			}
			return nil, publicRootPublicationErrorV1(err)
		}

		db.writeMu.Lock()
		var admissionErr error
		if lease == nil {
			admissionErr = db.checkWriteAdmissionLocked()
		} else {
			db.waitForVacuumCutoverWriteLocked()
			admissionErr = lease.ValidateDBV1(db)
			if admissionErr == nil {
				admissionErr = db.publicationPoisonedError()
			}
		}
		if err := admissionErr; err != nil {
			db.writeMu.Unlock()
			builder.Release()
			return nil, err
		}
		if db.rootPublication != runtime {
			db.writeMu.Unlock()
			builder.Release()
			if db.closing.Load() {
				return nil, ErrClosed
			}
			continue
		}
		group.coordinator = coordinator
		group.builder = builder
		group.writeLocked = true
		break
	}
	db.durablePublishMu.Lock()
	group.durablePublishLocked = true
	db.beginBuildGroupLeafSegmentObservation()
	group.leafSegmentObservationActive = true
	if err := db.commandWALPoisonedError(); err != nil {
		return nil, err
	}
	idx := db.idx.Load()
	if idx == nil {
		return nil, errors.New("missing index")
	}
	group.idx = idx
	group.tracker = newAllocTracker(idx.allocator)

	db.rootReuseMu.RLock()
	db.mu.RLock()

	if basis != nil && (basis.db != db || basis.idx != idx || basis.treeRoot != db.meta.UserRootPageID || basis.state == nil || basis.state.SystemRootPageID != db.meta.SystemRootPageID) {
		db.mu.RUnlock()
		db.rootReuseMu.RUnlock()
		return nil, ErrRootPublicationBasisMismatch
	}
	group.baseRoot = db.meta.UserRootPageID
	group.currentRoot = group.baseRoot
	group.systemRoot = db.meta.SystemRootPageID
	group.baseSeq = db.meta.CommitSeq
	if basis == nil {
		var registerErr error
		group.registryID, registerErr = idx.registry.Register(group.baseSeq)
		if registerErr != nil {
			db.mu.RUnlock()
			db.rootReuseMu.RUnlock()
			return nil, registerErr
		}
	} else {
		group.registryID, _ = idx.registry.RegisterFastWithHint(group.baseSeq, -1)
		if group.registryID == 0 {
			db.mu.RUnlock()
			db.rootReuseMu.RUnlock()
			return nil, ErrSnapshotCapacity
		}
	}
	group.registered = true
	group.negativeCoverage = db.prepareNegativeCoverage(idx, group.baseSeq, group.baseRoot, group.baseRoot, nil)
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	if db.leafPageLog != nil {
		group.startLeafSegments, group.startLeafSegmentsErr = leafPageLogCurrentSegments(db.leafPageLog)
	}
	return group, nil
}

func (group *RootPublicationBuildGroup) validateBatchLocked(b *Batch, syncWrite bool) error {
	if group == nil || group.db == nil || group.closed || group.failed {
		return errors.New("invalid root publication build group")
	}
	if b == nil || b.db != group.db || b.batch == nil || !b.physicalOnly {
		return errors.New("root publication build group requires a physical batch from the same database")
	}
	if !group.writeLocked || !group.durablePublishLocked || group.idx == nil || group.tracker == nil || group.builder == nil {
		return errors.New("root publication build group lost build ownership")
	}
	if !b.rootPublicationBuildGroupFinal && syncWrite {
		return errors.New("intermediate root publication build group batch cannot sync")
	}
	if !b.rootPublicationBuildGroupFinal && b.commandWALPublishIntent != nil {
		return errors.New("intermediate root publication build group batch cannot publish command WAL progress")
	}
	return nil
}

func (group *RootPublicationBuildGroup) pinBatchValueLogSegmentsLocked(delta *batchpkg.Batch) {
	if group == nil || group.db == nil || delta == nil {
		return
	}
	for _, fileID := range delta.TouchedValueLogSegments() {
		group.pinValueLogSegmentLocked(fileID)
	}
}

// The group mutex protects the original physical build's segment ledger. A
// segment pin may precede its first DATA root so failed construction and GC
// retain the same ownership boundary as an ordinary pointer-bearing batch.
func (group *RootPublicationBuildGroup) pinValueLogSegmentLocked(fileID uint32) {
	if fileID == 0 {
		return
	}
	if group.touchedValueLogSegments == nil {
		group.touchedValueLogSegments = make(map[uint32]struct{})
	}
	group.touchedValueLogSegments[fileID] = struct{}{}
	if _, ok := group.pinnedValueLogSegments[fileID]; ok {
		return
	}
	if group.pinnedValueLogSegments == nil {
		group.pinnedValueLogSegments = make(map[uint32]struct{})
	}
	group.db.pendingValueLogAppendMu.Lock()
	defer group.db.pendingValueLogAppendMu.Unlock()
	if group.db.pendingValueLogAppendFileIDRefs == nil {
		group.db.pendingValueLogAppendFileIDRefs = make(map[uint32]int)
	}
	group.db.pendingValueLogAppendFileIDRefs[fileID]++
	group.pinnedValueLogSegments[fileID] = struct{}{}
}

func (group *RootPublicationBuildGroup) mergeValueLogRefDeltaLocked(delta *valueLogRefDelta) {
	mergeValueLogRefDeltaInto(&group.vlogRefDelta, delta)
}

func (group *RootPublicationBuildGroup) recordVacuumMutationLocked(entries []batchpkg.Entry, ranges []batchpkg.DeleteRange) {
	if group == nil || group.db == nil || !group.db.vacuum.Active() || (len(entries) == 0 && len(ranges) == 0) {
		return
	}
	mutation := rootPublicationBuildGroupVacuumMutation{
		entries: make([]batchpkg.Entry, 0, len(entries)),
		ranges:  make([]batchpkg.DeleteRange, 0, len(ranges)),
	}
	for i := range entries {
		mutation.entries = append(mutation.entries, vacuumRecordCopyEntry(entries[i]))
	}
	for i := range ranges {
		mutation.ranges = append(mutation.ranges, vacuumRecordCopyRange(ranges[i]))
	}
	group.vacuumMutations = append(group.vacuumMutations, mutation)
}

func (group *RootPublicationBuildGroup) applyBatchLocked(b *Batch) error {
	db := group.db
	rootID := group.currentRoot
	applyOpts := b.flushApplyOptions()
	applyOpts.CollectOldPointerRefs = db.shouldCollectValueLogRefDelta(group.baseSeq)
	prepareBuf := db.acquireFlushApplyReadOnlyPrepareBuffer(applyOpts)
	if prepareBuf != nil {
		applyOpts.ReadOnlyPrepare = prepareBuf.opts
	}
	z := group.idx.zipper.CloneWithAllocator(group.tracker)
	z.SetPrimaryConstructionOutputV6(&group.primaryNext, &group.primaryNextAbortErr)
	var (
		newRoot   uint64
		retired   []uint64
		metrics   adaptive.Metrics
		result    zipper.ApplyResult
		applyErr  error
		spanState flushApplySpanNativePublishSnapshot
	)
	useOptions := flushApplyUseOptions(applyOpts)
	if useOptions {
		result, applyErr = z.ApplyWithOptions(rootID, b.batch, applyOpts)
		spanState = newFlushApplySpanNativePublishSnapshot(result)
		db.observeFlushApplyPrepareResult(result, applyErr)
		db.releaseFlushApplyReadOnlyPrepareBuffer(prepareBuf, &result)
		newRoot = result.RootID
		retired = result.PendingRetiredPages
		metrics = result.Metrics
	} else {
		newRoot, retired, metrics, applyErr = z.Apply(rootID, b.batch)
	}
	db.observeRawSpanNativeApplyResult(b.rawSpanNativeBatchPlan(), result, applyErr, useOptions, applyOpts.SpanNativeApply)
	db.observeFlushApplyMetrics(metrics, time.Duration(metrics.ZipperApplyWallNs), applyErr)
	db.observeFlushApplyPreparedOutput(metrics, len(retired))
	if applyErr != nil {
		db.observeRawBatchSpanNativePublishFallback(b.rawSpanNativeBatchPlan(), spanState, FlushSpanRunFallbackOutputOwnershipFailure)
		db.observeFlushApplyAbandonedOutput(metrics, len(retired))
		return applyErr
	}

	entries, ranges := b.batch.ApplyPlan()
	if c := group.negativeCoverage; c != nil {
		for i := range entries {
			c.filter.Add(entries[i].Key)
		}
		c.nextRoot = newRoot
	}
	delta, err := db.buildValueLogRefDeltaForApply(
		group.idx, rootID, newRoot, group.baseSeq, entries, ranges, &result,
	)
	if err != nil {
		db.observeRawBatchSpanNativePublishFallback(b.rawSpanNativeBatchPlan(), spanState, FlushSpanRunFallbackOutputOwnershipFailure)
		db.observeFlushApplyAbandonedOutput(metrics, len(retired))
		return err
	}
	if delta != nil && (len(entries) != 0 || len(ranges) != 0 || newRoot != rootID) && delta.outerLeafDependencyReuse {
		group.outerLeafSegmentsAdded = true
	}
	group.mergeValueLogRefDeltaLocked(delta)
	releaseValueLogRefDelta(delta)
	group.recordVacuumMutationLocked(entries, ranges)
	// The successor has sealed its real closure, including genuine edges to
	// surviving predecessor components. Only now can its private predecessor
	// relinquish the original construction edge.
	if group.primaryNext != nil {
		if group.primaryNext.PrimaryConstructionReferenceV6().PageID != newRoot {
			return rootpublication.ErrDurableRootOwnership
		}
		if err := group.disposePrimaryLocked(&group.primaryCurrent); err != nil {
			group.primaryCurrentAbortErr = err
			return err
		}
		group.primaryCurrent, group.primaryNext = group.primaryNext, nil
	}
	group.currentRoot = newRoot
	group.retired = append(group.retired, retired...)
	mergeOrderedRootPublishMetrics(&group.metrics, metrics)
	return nil
}

func (group *RootPublicationBuildGroup) releaseWriteLocked() {
	if group == nil || !group.writeLocked {
		return
	}
	group.writeLocked = false
	group.db.writeMu.Unlock()
}

func (group *RootPublicationBuildGroup) finishLeafSegmentObservationLocked() []uint32 {
	if group == nil || !group.leafSegmentObservationActive {
		return nil
	}
	group.leafSegmentObservationActive = false
	if group.db == nil {
		return nil
	}
	return group.db.finishBuildGroupLeafSegmentObservation()
}

func (group *RootPublicationBuildGroup) releaseDurablePublishLocked() {
	if group == nil || !group.durablePublishLocked {
		return
	}
	group.durablePublishLocked = false
	group.db.durablePublishMu.Unlock()
}

func (group *RootPublicationBuildGroup) touchedValueLogSegmentSliceLocked() []uint32 {
	if len(group.touchedValueLogSegments) == 0 {
		return nil
	}
	ids := make([]uint32, 0, len(group.touchedValueLogSegments))
	for fileID := range group.touchedValueLogSegments {
		ids = append(ids, fileID)
	}
	return ids
}

func (group *RootPublicationBuildGroup) observeAcceptedOutputLocked() {
	group.accepted = true
	group.vlogRefDelta = nil
	group.db.observeFlushApplyInstalledOutput(group.metrics, len(group.retired))
	group.db.invalidateLeafGenerationSubtreeStats(group.tracker.Pages())
}

func (group *RootPublicationBuildGroup) hasExactCapturedCoverage(intent *commandWALBatchIntent) bool {
	cut := group.acceptedPrefixCut
	if group.capturedBasis == nil || group.capturedBasis.state == nil {
		return false
	}
	basis := group.capturedBasis.state.AppliedCommandLSN
	through := cut.Through().CanonicalLSN
	if intent == nil {
		return through == basis && cut.ValidatePhysicalCoverage(group.coordinator, basis) == nil
	}
	// Check the pre-existing assignment and exact range before the append call.
	// Do not admit fresh, replay or unrelated intents to the exception.
	return through > basis && !intent.fromReplay && intent.lsn == through &&
		intent.coveredRange[0].First == basis+1 && intent.coveredRange[0].Last == through &&
		cut.ValidatePhysicalCoverage(group.coordinator, intent.lsn) == nil
}

func (group *RootPublicationBuildGroup) finalizeLocked(b *Batch, syncWrite bool) error {
	db := group.db
	var piggybacked *piggybackedSystemOps
	piggybackedCommitted := false
	defer func() {
		if piggybacked != nil && !piggybackedCommitted {
			db.requeuePiggybackedSystemOps(piggybacked)
		}
	}()
	if !group.skipStagedSystemOps &&
		db.stagedSystemOpsCount.Load() > 0 &&
		group.nativeResources == nil &&
		len(group.nativeRequirements.ScopedFields) == 0 &&
		len(group.nativeRequirements.Obligations) == 0 &&
		len(group.nativeRequirements.Streams) == 0 &&
		group.nativeRequirementsFallback == nil {
		var err error
		piggybacked, err = db.preparePiggybackedSystemOpsLocked(group.systemRoot, group.baseSeq, syncWrite, group.tracker)
		if err != nil {
			return err
		}
		if piggybacked != nil {
			group.systemRoot = piggybacked.newSystemRoot
			group.retired = append(group.retired, piggybacked.retired...)
			mergeOrderedRootPublishMetrics(&group.metrics, piggybacked.metrics)
			for _, fileID := range piggybacked.touchedValueLogSegments {
				if fileID == 0 {
					continue
				}
				if group.touchedValueLogSegments == nil {
					group.touchedValueLogSegments = make(map[uint32]struct{})
				}
				group.touchedValueLogSegments[fileID] = struct{}{}
			}
			if piggybacked.vlogRefDelta != nil {
				group.mergeValueLogRefDeltaLocked(piggybacked.vlogRefDelta)
				releaseValueLogRefDelta(piggybacked.vlogRefDelta)
				piggybacked.vlogRefDelta = nil
			}
		}
	}
	group.releaseWriteLocked()
	publishPrepareGuard, err := db.prepareFlushApplyPublish(syncWrite)
	if err != nil {
		return err
	}
	defer publishPrepareGuard.Release()

	for _, transition := range group.nativeRootTransitions {
		if transition.base != transition.next {
			group.vlogRefDeltaUncovered = true
			break
		}
	}
	group.nativeRootTransitions = nil
	if group.vlogRefDeltaUncovered && group.vlogRefDelta != nil && (db.indexOuterLeavesInValueLog || group.vlogRefDelta.outerLeafDependencyReuse) {
		releaseValueLogRefDelta(group.vlogRefDelta)
		group.vlogRefDelta = nil
	}
	if !group.outerLeafSegmentsAdded && group.vlogRefDelta != nil && group.vlogRefDelta.outerLeafDependencyReuse && !group.vlogRefDelta.ordinaryRawProducer && db.leafPageLog != nil {
		endLeafSegments, err := leafPageLogCurrentSegments(db.leafPageLog)
		if err != nil {
			return err
		}
		createdLeafSegments, err := leafPageLogCreatedSegments(db.leafPageLog)
		if err != nil {
			return err
		}
		observedLeafSegmentIDs := group.finishLeafSegmentObservationLocked()
		knownLeafSegmentIDs := make(map[uint32]struct{}, len(group.startLeafSegments)+len(observedLeafSegmentIDs)+len(createdLeafSegments))
		for _, seg := range group.startLeafSegments {
			if seg.FileID != 0 {
				knownLeafSegmentIDs[seg.FileID] = struct{}{}
			}
		}
		for _, fileID := range observedLeafSegmentIDs {
			if fileID != 0 {
				knownLeafSegmentIDs[fileID] = struct{}{}
			}
		}
		for _, seg := range createdLeafSegments {
			if seg.FileID != 0 {
				knownLeafSegmentIDs[seg.FileID] = struct{}{}
			}
		}
		allEndCovered := group.startLeafSegmentsErr == nil
		if allEndCovered {
			for _, seg := range endLeafSegments {
				if seg.FileID == 0 {
					continue
				}
				if _, ok := knownLeafSegmentIDs[seg.FileID]; !ok {
					allEndCovered = false
					break
				}
			}
		}
		var allIDs []uint32
		if allEndCovered {
			for _, seg := range endLeafSegments {
				if seg.FileID != 0 {
					knownLeafSegmentIDs[seg.FileID] = struct{}{}
				}
			}
			if len(knownLeafSegmentIDs) > 0 {
				allIDs = make([]uint32, 0, len(knownLeafSegmentIDs))
				for fileID := range knownLeafSegmentIDs {
					allIDs = append(allIDs, fileID)
				}
			}
			allEndCovered = db.outerLeafReuseDependenciesActive(allIDs)
		}
		if !allEndCovered {
			// One or more end leaf-log segments were not accounted for by
			// startLeafSegments ∪ observedLeafSegmentIDs ∪ createdLeafSegments,
			// or a carried-forward / candidate outer-leaf segment was retired
			// or unregistered by GC. Fail closed to the exact candidate scanner
			// to capture only live reachable segments.
			group.vlogRefDelta.requiresCandidateProjection = true
			group.vlogRefDelta.allowEmptyDependencyReuse = false
		} else {
			if len(allIDs) > 0 {
				addOuterLeafSegmentIDsToValueLogRefDelta(group.vlogRefDelta, allIDs)
			}
			group.outerLeafSegmentsAdded = true
		}
	} else {
		group.finishLeafSegmentObservationLocked()
	}

	intent := b.commandWALPublishIntent
	group.retrySnapshotAdmission = group.retrySnapshotAdmission && group.hasExactCapturedCoverage(intent)
	commandAppended := false
	if intent != nil {
		if _, err := db.appendRawKVCommandWALIntent(intent, syncWrite); err != nil {
			return err
		}
		commandAppended = true
	}
	recordVacuumMutation := func() {
		for i := range group.vacuumMutations {
			mutation := group.vacuumMutations[i]
			db.vacuum.RecordApplyPlan(mutation.entries, mutation.ranges)
		}
	}
	opts := finalizeCommitOptions{
		negativeCoverage:                    group.negativeCoverage,
		durableResources:                    group.nativeResources,
		durableResourceRequirements:         group.nativeRequirements,
		durableResourceAppendMutation:       group.nativeAppend,
		durableResourceRequirementWork:      group.nativeRequirementWork,
		durableResourceRequirementsFallback: group.nativeRequirementsFallback,
		prepareSnapshotReceipt:              group.prepareSnapshotReceiptLocked,
		abortSnapshotReceipt:                group.snapshotCancel,
		skipPrePublishFlush:                 true,
		skipConditionalRootConflict:         true,
		maxEntryRevision:                    group.maxEntryRevision,
		durablePublishLocked:                true,
		durablePublishRelease:               group.releaseDurablePublishLocked,
		rootPublicationBuilder:              group.builder,
		closeTeardownPinned:                 true,
		expectedBaseCommitSeq:               group.baseSeq,
		hasExpectedBaseCommitSeq:            true,
		releaseRootSerialization:            func() {},
		recordVacuumMutation:                recordVacuumMutation,
		durableIndex:                        group.idx,
	}
	if group.acceptedPrefixCut.Valid() {
		opts.acceptedPrefixCut = &group.acceptedPrefixCut
	}
	if intent != nil {
		commandOpts := commandWALFinalizeOptions(intent)
		commandOpts.skipPrePublishFlush = opts.skipPrePublishFlush
		commandOpts.skipConditionalRootConflict = opts.skipConditionalRootConflict
		commandOpts.maxEntryRevision = opts.maxEntryRevision
		commandOpts.durablePublishLocked = opts.durablePublishLocked
		commandOpts.durablePublishRelease = opts.durablePublishRelease
		commandOpts.rootPublicationBuilder = opts.rootPublicationBuilder
		commandOpts.closeTeardownPinned = opts.closeTeardownPinned
		commandOpts.expectedBaseCommitSeq = opts.expectedBaseCommitSeq
		commandOpts.hasExpectedBaseCommitSeq = opts.hasExpectedBaseCommitSeq
		commandOpts.releaseRootSerialization = opts.releaseRootSerialization
		commandOpts.recordVacuumMutation = opts.recordVacuumMutation
		commandOpts.durableIndex = opts.durableIndex
		commandOpts.negativeCoverage = opts.negativeCoverage
		commandOpts.prepareSnapshotReceipt = opts.prepareSnapshotReceipt
		commandOpts.abortSnapshotReceipt = opts.abortSnapshotReceipt
		commandOpts.acceptedPrefixCut = opts.acceptedPrefixCut
		commandOpts.durableResources = opts.durableResources
		commandOpts.durableResourceRequirements = opts.durableResourceRequirements
		commandOpts.durableResourceAppendMutation = opts.durableResourceAppendMutation
		commandOpts.durableResourceRequirementWork = opts.durableResourceRequirementWork
		commandOpts.durableResourceRequirementsFallback = opts.durableResourceRequirementsFallback
		opts = commandOpts
	}
	group.nativeResources = nil // finalize owns the original closure on every exit
	clear(group.nativeBuiltRoots[:])
	group.nativeBuiltRootCount = 0
	group.nativeRootTransitions = nil
	group.startLeafSegments = nil
	group.startLeafSegmentsErr = nil
	group.outerLeafSegmentsAdded = false
	group.vlogRefDeltaUncovered = false
	group.nativeRequirementsFallback = nil // finalize borrows the original captured fallback only synchronously
	forceValueLogRefresh := db.indexOuterLeavesInValueLog || (piggybacked != nil && piggybacked.hasPointer)
	post, err := db.finalizeCommitLockedWithOptions(
		group.currentRoot, group.systemRoot, group.retired, syncWrite, group.metrics,
		group.touchedValueLogSegmentSliceLocked(), forceValueLogRefresh,
		group.vlogRefDelta, nil, nil, opts,
	)
	// finalizeCommitLockedWithOptions always consumes or releases its builder
	// handle. Keep cleanup from treating the same token as live ownership.
	group.builder = nil
	if post.accepted {
		group.physicalSeal = post.physicalSeal
		if piggybacked != nil {
			piggybackedCommitted = true
			db.commitPiggybackedSystemOps(piggybacked, post.commitSeq, post.physicallyDurable)
		}
	}
	if err != nil {
		// The authenticated cut's coverage intent refers to an already
		// installed WAL range. A clean pre-enqueue admission refusal never
		// appends a new command or changes that range.
		retryReceipt := group.retrySnapshotAdmission && IsOnlyRootPublicationSnapshotAdmissionRefusal(err)
		if commandAppended && !post.accepted && !retryReceipt {
			db.poisonCommandWALAfterPostAppendFailure(intent)
		}
		if post.accepted {
			// Accepted error post-work intentionally leaves this producer-owned
			// delta for cleanup. Observation clears the pointer, so release first.
			releaseValueLogRefDelta(group.vlogRefDelta)
			group.observeAcceptedOutputLocked()
			db.clearLeafGenerationReachabilityCaches()
		} else {
			db.observeFlushApplyAbandonedOutput(group.metrics, len(group.retired))
		}
		return err
	}
	group.observeAcceptedOutputLocked()
	db.finalizeCommitPostWork(post)
	db.clearLeafGenerationReachabilityCaches()
	return nil
}

func (group *RootPublicationBuildGroup) writeBatch(b *Batch, syncWrite bool, maxEntryRevision page.EntryRevision) (retErr error) {
	group.mu.Lock()
	defer group.mu.Unlock()
	if err := group.validateBatchLocked(b, syncWrite); err != nil {
		return err
	}
	group.pinBatchValueLogSegmentsLocked(b.batch)
	defer group.db.releasePendingValueLogAppendFileIDsFromBatch(b.batch)
	if maxEntryRevision > group.maxEntryRevision {
		group.maxEntryRevision = maxEntryRevision
	}
	if err := group.applyBatchLocked(b); err != nil {
		group.failed = true
		return err
	}
	if !b.rootPublicationBuildGroupFinal {
		return nil
	}
	err := group.finalizeLocked(b, syncWrite)
	group.failed = err != nil
	cleanupErr := group.cleanupLocked(!group.accepted)
	if cleanupErr != nil && group.retrySnapshotAdmission && IsOnlyRootPublicationSnapshotAdmissionRefusal(err) {
		group.db.poisonCommandWALAfterPostAppendFailure(b.commandWALPublishIntent)
	}
	return errors.Join(err, cleanupErr)
}

// disposePrimaryLocked uses the original transaction's phase as the transfer
// receipt. A Bind/Detach-owned candidate is untouched; failed Abort keeps this
// exact constructor and all remaining physical custody in the original cell.
func (group *RootPublicationBuildGroup) disposePrimaryLocked(owner *primaryarena.ReadRootConstructionV6) error {
	if *owner == nil {
		return nil
	}
	original, ok := (*owner).(privatePrimaryConstructionV6)
	if !ok {
		return rootpublication.ErrDurableRootOwnership
	}
	if err := original.AbortPrivatePrimaryConstructionV6(); err != nil {
		return err
	}
	*owner = nil
	return nil
}

func (group *RootPublicationBuildGroup) cleanupLocked(abandon bool) error {
	if group != nil {
		// Requirement streams borrow the exact captured basis only through
		// synchronous finalize. Drop all aliases before endRead on every exit.
		clear(group.nativeBuiltRoots[:])
		group.nativeBuiltRootCount = 0
		group.nativeRootTransitions = nil
		group.startLeafSegments = nil
		group.startLeafSegmentsErr = nil
		group.outerLeafSegmentsAdded = false
		group.vlogRefDeltaUncovered = false
		group.nativeRequirementsFallback = nil
		group.nativeRequirements = rootpublication.StableLogicalObligationRequirements{}
		group.nativeAppend = rootpublication.StableLogicalObligationMutation{}
		group.nativeRequirementWork = rootpublication.StableResourceClosureWork{}
	}
	if group == nil {
		return nil
	}
	if group.closed {
		return group.cleanupErr
	}
	group.finishLeafSegmentObservationLocked()
	var primaryErr error
	if group.primaryCurrentAbortErr != nil {
		// A sealed successor still owns genuine edges into this failed predecessor.
		// Preserve both original cells after the FIRST refusal; neither cleanup
		// action may be retried or refunded by Close.
		primaryErr = group.primaryCurrentAbortErr
	} else if group.primaryNextAbortErr != nil {
		primaryErr = group.primaryNextAbortErr
	} else {
		primaryErr = group.disposePrimaryLocked(&group.primaryNext)
	}
	if primaryErr == nil {
		primaryErr = group.disposePrimaryLocked(&group.primaryCurrent)
	}
	if primaryErr != nil {
		group.failed = true
		group.closed = true
		// The same physical owner retains the exact group, DATA tracker, pins,
		// and failed original constructors before caller serialization is released.
		group.cleanupErr = group.retainFailureLocked(primaryErr)
		if group.capturedBasis != nil {
			group.capturedBasis.endRead(group.capturedBasisStripe)
			group.capturedBasis = nil
		}
		group.releaseBuildLocksLocked()
		return group.cleanupErr
	}
	if group.nativeResources != nil {
		if err := group.nativeResources.ReleaseWithError(); err != nil {
			// Retain the SAME group, original closure, tracker and charge on
			// existing terminal build-failure custody, never retry destruction.
			group.failed = true
			group.closed = true
			group.cleanupErr = group.retainFailureLocked(err)
			if group.capturedBasis != nil {
				group.capturedBasis.endRead(group.capturedBasisStripe)
				group.capturedBasis = nil
			}
			group.releaseBuildLocksLocked()
			return group.cleanupErr
		}
		group.nativeResources = nil
	}
	if group.capturedBasis != nil {
		group.capturedBasis.endRead(group.capturedBasisStripe)
		group.capturedBasis = nil
	}
	group.closed = true
	var cleanupErr error
	if abandon && group.tracker != nil {
		cleanupErr = errors.Join(cleanupErr, group.tracker.FreeAll())
	}
	if group.vlogRefDelta != nil {
		releaseValueLogRefDelta(group.vlogRefDelta)
		group.vlogRefDelta = nil
	}
	if group.idx != nil && group.registered {
		group.idx.registry.Unregister(group.registryID)
		group.registered = false
	}
	if len(group.pinnedValueLogSegments) != 0 && group.db != nil {
		release := make(map[uint32]int64, len(group.pinnedValueLogSegments))
		for fileID := range group.pinnedValueLogSegments {
			release[fileID] = 1
		}
		group.db.releasePendingValueLogAppendFileIDCounts(release)
		group.pinnedValueLogSegments = nil
	}
	group.releaseBuildLocksLocked()
	return cleanupErr
}

func (group *RootPublicationBuildGroup) releaseBuildLocksLocked() {
	group.releaseWriteLocked()
	group.releaseDurablePublishLocked()
	if group.builder != nil {
		group.builder.Release()
		group.builder = nil
	}
	if group.teardownLocked && group.db != nil {
		group.teardownLocked = false
		group.db.teardownMu.RUnlock()
	}
}

// Failure custody extends the existing original physical-owner chain. It
// neither refunds unresolved charge nor introduces another cleanup lifecycle.
func (group *RootPublicationBuildGroup) retainFailureLocked(err error) error {
	group.db.publicationPoisoned.Store(true)
	owner := group.idx.primaryOwner
	if owner == nil {
		// DATA groups retain their original closure, tracker and pins on the
		// existing DB failure graph. There is no PRIMARY physical owner here.
		group.dataCleanupFailure.retainCause(0, err)
		group.dataCleanupFailure.retainCause(1, rootpublication.ErrResourceOwnership)
		group.db.retainOriginalCleanupError(&group.dataCleanupFailure)
		if group.idx.metadata != nil {
			group.idx.metadata.CleanupFailed()
		}
		return &group.dataCleanupFailure
	}
	group.primaryFailure.causes = [3]error{err, rootpublication.ErrResourceOwnership}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	group.primaryFailedNext = owner.failedBuildGroups
	owner.failedBuildGroups = group
	group.primaryFailure.causes[2] = owner.cleanupErr
	owner.cleanupErr = &group.primaryFailure
	owner.arena.MetadataOwner().CleanupFailed()
	return &group.primaryFailure
}

// Accepted reports the existing publication receipt independently of write or
// cleanup errors. Acceptance is irreversible and remains observable after Close.
// Coordinators must retain coverage of an accepted group when later work fails.
func (group *RootPublicationBuildGroup) Accepted() bool {
	if group == nil {
		return false
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	return group.accepted
}

// Close aborts an unfinished logical build. It is idempotent.
func (group *RootPublicationBuildGroup) Close() error {
	if group == nil {
		return nil
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	return group.cleanupLocked(!group.accepted)
}

// PrepareAcceptedSnapshot binds admission and original finalizer custody before
// the final batch can accept. adopt must retain even a Snapshot whose later
// publication fails; its caller owns cancellation as well as accepted handoff.
func (group *RootPublicationBuildGroup) PrepareAcceptedSnapshot(admit func(SnapshotAllocationSizes) error, adopt func(*Snapshot) error, cancel func() error) error {
	return group.prepareAcceptedSnapshot(admit, adopt, cancel, false)
}

// PrepareGenerationAcceptedSnapshot uses the already-bound captured prefix.
// For the exact preassigned WAL range, admit may return memtable.ErrCOWCapacity
// for temporary allocation exhaustion. Fixed limits must use a distinct error.
// Reader registry exhaustion after successful allocation is also retryable.
func (group *RootPublicationBuildGroup) PrepareGenerationAcceptedSnapshot(admit func(SnapshotAllocationSizes) error, adopt func(*Snapshot) error, cancel func() error) error {
	return group.prepareAcceptedSnapshot(admit, adopt, cancel, true)
}

func (group *RootPublicationBuildGroup) prepareAcceptedSnapshot(admit func(SnapshotAllocationSizes) error, adopt func(*Snapshot) error, cancel func() error, retryAdmission bool) error {
	if group == nil || admit == nil || adopt == nil || cancel == nil {
		return ErrRootPublicationBasisMismatch
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if group.closed || group.accepted || group.snapshotAdmit != nil || (retryAdmission && !group.acceptedPrefixCut.Valid()) {
		return ErrRootPublicationBasisMismatch
	}
	group.snapshotAdmit, group.snapshotAdopt, group.snapshotCancel = admit, adopt, cancel
	group.retrySnapshotAdmission = retryAdmission
	return nil
}

func (group *RootPublicationBuildGroup) prepareSnapshotReceiptLocked(install *rootPublicationVisibleInstallV1) error {
	if group.snapshotAdmit == nil {
		return nil
	}
	if install == nil || install.idx != group.idx || group.snapshotReceipt != nil {
		return ErrRootPublicationBasisMismatch
	}
	if install.preparedView == nil {
		return ErrRootPublicationBasisMismatch
	}
	admit := group.snapshotAdmit
	admitted := false
	if group.retrySnapshotAdmission {
		admit = func(s SnapshotAllocationSizes) error {
			err := group.snapshotAdmit(s)
			if err == memtable.ErrCOWCapacity {
				return errRootPublicationSnapshotAllocationRefused
			}
			admitted = err == nil
			return err
		}
	}
	snapshot, err := group.db.captureSnapshotViewBoundedLocked(nil, admit, true, install.preparedView, false)
	if err != nil {
		if admitted && err == ErrSnapshotCapacity {
			return errRootPublicationSnapshotRegistryRefused
		}
		return err
	}
	group.snapshotReceipt = snapshot
	return group.snapshotAdopt(snapshot)
}

// AcceptedSnapshot identifies the exact pre-admitted generation. Ownership is
// already with PrepareAcceptedSnapshot's adopter, including accepted-plus-error.
func (group *RootPublicationBuildGroup) AcceptedSnapshot() *Snapshot {
	if group == nil {
		return nil
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if !group.accepted {
		return nil
	}
	return group.snapshotReceipt
}

// AcceptedSealReceipt is the actual physical acceptance capability, retained
// even when a later durability or cleanup step reports an error.
func (group *RootPublicationBuildGroup) AcceptedSealReceipt() rootpublication.PhysicalSealReceipt {
	if group == nil {
		return rootpublication.PhysicalSealReceipt{}
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	return group.physicalSeal
}

// BindAcceptedPrefixCut binds the exact caller-retained complete native root set
// to this private physical build. All participating plans must be applied from
// this cut before the final batch; the captured Snapshot already fixes the
// complete physical user/semantic basis. Enqueue validates the same opaque cut
// and its actual canonical frontier before making the candidate visible.
func (group *RootPublicationBuildGroup) BindAcceptedPrefixCut(cut rootpublication.AcceptedCut) error {
	if group == nil || !cut.Valid() {
		return ErrRootPublicationBasisMismatch
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if group.closed || group.accepted || group.acceptedPrefixCut.Valid() || group.capturedBasis == nil {
		return ErrRootPublicationBasisMismatch
	}
	group.acceptedPrefixCut = cut
	return nil
}

// SetSkipStagedSystemOps prevents this build group from piggybacking staged
// SystemRootPageID mutations. Used by sealed same-root fallback convergence
// passes that must republish an exact existing (UserRootPageID, SystemRootPageID).
func (group *RootPublicationBuildGroup) SetSkipStagedSystemOps(skip bool) {
	if group == nil {
		return
	}
	group.mu.Lock()
	group.skipStagedSystemOps = skip
	group.mu.Unlock()
}
