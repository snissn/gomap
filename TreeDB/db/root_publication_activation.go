package db

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"time"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/freelist"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/mvccadmission"
	"github.com/snissn/gomap/TreeDB/internal/primaryarena"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

// rootPublicationRuntimeV1 is the live coordinator bridge. The coordinator
// owns queued logical candidates and their resource closures. This runtime
// owns only the independently cloned visible closure and publisher-time seals
// needed to turn an ordered visible prefix into one recovery-selectable root.
var testHookPrimaryDataCertificateV6 func(string, *rootPublicationRuntimeV1, *rootpublication.PreparedPrimaryRootV5)

type rootPublicationRuntimeV1 struct {
	db      *DB
	idx     *indexGen
	lineage rootpublication.DurableRootLineageID

	mu sync.Mutex

	coordinator        *rootpublication.Coordinator
	visibleResources   *rootpublication.StableResourceSet
	visibleMembers     []*rootPublicationVisibleMemberV1
	metadataCharge     uint64
	metadata           *retainedalloc.Owner
	generationBorrowed bool
	disposalMu         sync.Mutex
	disposalAttempted  bool
	disposalErr        error
	disposalFailure    originalDBCleanupFailure
	visibleHead        int
	debt               []*freelist.PreparedCOWCandidateV1
	seals              []*rootPublicationSealV1
	activeSeal         *rootPublicationSealV1
	poison             error
	// Borrowed immutable proof; only a successfully installed current root supplies
	// its allowance. Detach before terminal withdrawal of that root.
	primaryDataCertificateV6 *rootpublication.PrimaryDataCertificateV6
}

// rootPublicationVisibleMemberV1 contains only precomputed, non-fallible
// activation state. It is installed by the transaction Activate callback
// before the coordinator advances its visible frontier.
type rootPublicationVisibleMemberV1 struct {
	transaction              *rootpublication.DurableRootTransaction
	primary                  *rootpublication.PreparedPrimaryRootV5
	primaryRecordTransferred bool
	dependenciesPreSynced    bool
	sequence                 uint64
	next                     page.MetaPageBody
	prepared                 *freelist.PreparedCOWCandidateV1
	resources                *rootpublication.StableResourceSet
	install                  *rootPublicationVisibleInstallV1
	preparedLimits           *PreparedRootPublicationLimits
}

// rootPublicationVisibleInstallV1 owns all state that could otherwise make
// visible activation fail after the allocator generation has crossed its
// visibility boundary. Preparation resolves the value-log set and leaf view;
// activate performs only bounded in-memory swaps and bookkeeping.
type rootPublicationVisibleInstallV1 struct {
	metadata         *retainedalloc.Owner
	abortAttempted   bool
	abortFailure     originalDBCleanupFailure
	metadataCharge   uint64
	visibleHead      int
	primaryRoot      *primaryStateRootV5
	preparedState    *DBState
	preparedView     *snapshotView
	negativeCoverage *negativeRootCoverage
	db               *DB
	idx              *indexGen
	next             page.MetaPageBody

	post                            finalizeCommitPost
	previousVisibleResources        *rootpublication.StableResourceSet
	vlogRefCounts                   *candidateValueLogRefCountsV1
	valueLogSet                     *valuelog.Set
	leafManifest                    *leafGenerationManifest
	installLeafManifest             bool
	leafGenerationView              *leafGenerationView
	commandWALPublish               bool
	skipConditionalRootConflict     bool
	oldUserRootID                   uint64
	newUserRootID                   uint64
	retired                         []uint64
	physicalRootRewrites            map[uint64]uint64
	recordVacuumMutation            func()
	conditionalMutation             conditionalCommitMutation
	rootReuseLocked                 bool
	recordConditionalInsideActivate bool
	conditionalRecorded             bool
	activated                       bool
	postActivationCompleted         bool
	publishedWriteBytes             int64
}

// rootPublicationSealBaseV1 preserves only the publisher-time fields that
// survive installation. Arrays are value copies; resource/candidate ownership
// remains with the existing runtime and seal, without consulting newer DB state.
type rootPublicationSealBaseV1 struct {
	slotCommit    [2]uint64
	slotResources [2]*rootpublication.StableResourceSet
	slotMeta      [2]page.DurableMetaV1
	slotRecord    [2]rootpublication.DurableRootRecordV1
	ambiguous     []*durableRootPublishCandidateV1
}

// rootPublicationSealV1 freezes the exact publisher-time durable base,
// alternate slot, dependency union, allocator prefix and index authority. A
// pre-meta retry reuses this object byte-for-byte. If later visible work joins
// the retry, Prepare creates a successor seal and retains this seal as ordered
// allocator debt until the successor publishes.
type rootPublicationSealV1 struct {
	disposalMu                    sync.Mutex
	disposalErr                   error
	disposalFailure               originalDBCleanupFailure
	metadata                      *retainedalloc.Owner
	metadataCharge                uint64
	primary                       *primaryPublicationSealV5
	latestSequence                uint64
	groupLength                   int
	idx                           *indexGen
	base                          rootPublicationSealBaseV1
	next                          page.MetaPageBody
	resources                     *rootpublication.StableResourceSet
	dependenciesCovered           bool
	dependenciesPreSynced         bool
	singleBarrierSameRootFallback bool
	manifest                      *rootpublication.DependencyManifestV1
	prepared                      *freelist.PreparedCOWCandidateV1
	prefix                        []*freelist.PreparedCOWCandidateV1
	token                         *rootpublication.StableResourceToken
	record                        rootpublication.DurableRootRecordV1
	meta                          page.DurableMetaV1
	target                        uint64
	materialized                  bool
	released                      bool
}

// publicRootPublicationErrorV1 preserves coordinator diagnostics while making
// an ambiguous/post-meta publication failure recognizable through TreeDB's
// public recovery-required sentinel.
func publicRootPublicationErrorV1(err error) error {
	if err == nil || !errors.Is(err, rootpublication.ErrRecoveryRequired) || errors.Is(err, ErrRecoveryRequired) {
		return err
	}
	return errors.Join(err, ErrRecoveryRequired)
}

func (db *DB) acquireRootPublicationBuilderV1() (*rootpublication.BuilderToken, error) {
	_, builder, err := db.acquireRootPublicationBuilderForRuntimeV1()
	return builder, err
}

func (db *DB) acquireRootPublicationBuilderForRuntimeV1() (*rootPublicationRuntimeV1, *rootpublication.BuilderToken, error) {
	if db == nil || db.rootPublication == nil {
		return nil, nil, nil
	}
	runtime := db.rootPublication
	if runtime.coordinator == nil {
		return runtime, nil, nil
	}
	builder, err := runtime.coordinator.AcquireBuilder(context.Background())
	if err != nil {
		return nil, nil, fmt.Errorf("acquire root-publication builder: %w", publicRootPublicationErrorV1(err))
	}
	return runtime, builder, nil
}

// acquireCommandWALPublicationBuilderV1 returns with writeMu held and the
// builder bound to the runtime that is still live under that lock.
func (db *DB) acquireCommandWALPublicationBuilderV1() (*rootpublication.BuilderToken, error) {
	for {
		runtime, builder, err := db.acquireRootPublicationBuilderForRuntimeV1()
		if err != nil {
			return nil, err
		}
		if hook := db.testCommandWALAfterBuilderAcquireHook; hook != nil {
			hook()
		}
		db.writeMu.Lock()
		if err := db.checkWriteAdmissionLocked(); err != nil {
			db.writeMu.Unlock()
			if builder != nil {
				builder.Release()
			}
			return nil, err
		}
		if db.rootPublication == runtime {
			return builder, nil
		}
		db.writeMu.Unlock()
		if builder != nil {
			builder.Release()
		}
	}
}

func (runtime *rootPublicationRuntimeV1) cloneVisibleStableResource(selector rootpublication.StableResourceSelector) (*rootpublication.StableResourceSet, error) {
	return runtime.cloneVisibleStableResourceWithMax(selector, -1)
}

func (runtime *rootPublicationRuntimeV1) cloneVisibleStableResourceWithMax(selector rootpublication.StableResourceSelector, maxResources int) (*rootpublication.StableResourceSet, error) {
	if runtime == nil {
		return nil, rootpublication.ErrResourceOwnership
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.poison != nil {
		return nil, runtime.poison
	}
	if maxResources >= 0 && runtime.visibleResources.Len() > maxResources {
		return nil, fmt.Errorf("prepared visible resources: %d exceed limit %d", runtime.visibleResources.Len(), maxResources)
	}
	return rootpublication.CloneStableResourceForSelector(runtime.visibleResources, selector)
}

func (runtime *rootPublicationRuntimeV1) cloneVisibleResources() (*rootpublication.StableResourceSet, error) {
	resources, _, err := runtime.cloneVisibleResourcesWithWork()
	return resources, err
}

func (runtime *rootPublicationRuntimeV1) cloneVisibleResourcesWithWork() (*rootpublication.StableResourceSet, rootpublication.StableResourceClosureWork, error) {
	return runtime.cloneVisibleResourcesWithWorkMax(-1)
}

func (runtime *rootPublicationRuntimeV1) cloneVisibleResourcesWithWorkMax(maxResources int) (*rootpublication.StableResourceSet, rootpublication.StableResourceClosureWork, error) {
	if runtime == nil {
		return nil, rootpublication.StableResourceClosureWork{}, errors.New("missing root-publication runtime")
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.poison != nil {
		return nil, rootpublication.StableResourceClosureWork{}, runtime.poison
	}
	if maxResources >= 0 && runtime.visibleResources.Len() > maxResources {
		return nil, rootpublication.StableResourceClosureWork{}, fmt.Errorf("prepared visible resources: %d exceed limit %d", runtime.visibleResources.Len(), maxResources)
	}
	resources, work, err := rootpublication.CloneStableResourceSetForLogicalObligationsWithWork(
		runtime.visibleResources, rootpublication.StableLogicalObligationRequirements{},
	)
	if err != nil {
		return nil, work, fmt.Errorf("clone visible root resources: %w", err)
	}
	return resources, work, nil
}

func (seal *rootPublicationSealV1) release() error {
	completion, _, err := releaseRootPublicationSealV6(seal)
	seal = nil
	completion.complete()
	return err
}

func rootPublicationLineageIDV1(db *DB, idx *indexGen, durable durableRootRuntimeV1) rootpublication.DurableRootLineageID {
	var material [80]byte
	if db != nil {
		binary.LittleEndian.PutUint64(material[0:8], durable.record.CommitSeq)
		binary.LittleEndian.PutUint64(material[8:16], durable.record.Freelist.GenerationID)
		binary.LittleEndian.PutUint64(material[16:24], durable.record.Freelist.HighWater)
		copy(material[24:56], durable.meta.RootRecordDigest[:])
		copy(material[56:72], []byte(db.dir))
	}
	if idx != nil {
		binary.LittleEndian.PutUint64(material[72:80], idx.id)
	}
	digest := sha256.Sum256(material[:])
	var lineage rootpublication.DurableRootLineageID
	copy(lineage[:], digest[:len(lineage)])
	if lineage == (rootpublication.DurableRootLineageID{}) {
		lineage[0] = 1
	}
	return lineage
}

func rootPublicationFrontierV1(meta page.MetaPageBody) rootpublication.Frontier {
	return rootpublication.NewFrontier(
		meta.CommitSeq,
		meta.UserRootPageID,
		meta.SystemRootPageID,
		meta.AppliedCommandLSN,
		meta.MaxEntryRevision,
	)
}

func (db *DB) initializeRootPublicationRuntimeV1(idx *indexGen) error {
	return db.initializeRootPublicationRuntimeModeV1(idx, false)
}

func (db *DB) seedStableIndexNamespaceProof(idx *indexGen) error {
	if db == nil || db.readOnly || db.dir == "" || idx == nil || idx.pager == nil || !rootpublication.StableRelativeNamespaceSupported() {
		return nil
	}
	ns, err := idx.stableIndexNamespaceToken(db.dir)
	if err != nil {
		return err
	}
	return ns.ReleaseWithError()
}

func (db *DB) initializeRootPublicationRuntimeModeV1(idx *indexGen, startup bool) error {
	if db == nil || idx == nil || db.durableRoot.record.CommitSeq == 0 {
		return errors.New("missing root-publication durable base")
	}
	if err := db.seedStableIndexNamespaceProof(idx); err != nil {
		return err
	}
	runtime, err := newRootPublicationRuntimeModeV1(db, idx, db.durableRoot, db.meta, startup)
	if err != nil {
		return err
	}
	db.rootPublication = runtime
	return nil
}

func newRootPublicationRuntimeV1(db *DB, idx *indexGen, durable durableRootRuntimeV1, visible page.MetaPageBody) (*rootPublicationRuntimeV1, error) {
	return newRootPublicationRuntimeModeV1(db, idx, durable, visible, false)
}

func newRootPublicationRuntimeModeV1(db *DB, idx *indexGen, durable durableRootRuntimeV1, visible page.MetaPageBody, startup bool) (*rootPublicationRuntimeV1, error) {
	if idx != nil && idx.primary != nil && idx.primary.CapsuleFormatV6() {
		idx.zipper.SetPrimaryConstructorV6(rootpublication.NewPrimaryConstructionTransactionV6)
	}
	if db == nil || idx == nil || durable.record.CommitSeq == 0 {
		return nil, errors.New("missing root-publication durable base")
	}
	baseResources, err := rootpublication.CloneStableResourceSetExcludingKinds(
		durable.slotResources[durable.slot],
	)
	if err != nil {
		return nil, fmt.Errorf("clone initial visible root resources: %w", err)
	}
	metadata := db.valueLogIdentityPins.MetadataOwner()
	if idx.primary != nil {
		metadata = idx.primary.MetadataOwner()
	}
	metadataCharge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(rootPublicationRuntimeV1{})))
	if err = metadata.AddPending(metadataCharge); err != nil {
		return nil, errors.Join(err, baseResources.ReleaseWithError())
	}
	runtime := &rootPublicationRuntimeV1{
		db: db, idx: idx, lineage: rootPublicationLineageIDV1(db, idx, durable),
		visibleResources: baseResources, metadataCharge: metadataCharge, metadata: metadata,
		generationBorrowed: true,
	}
	runtime.disposalFailure.payload = runtime
	idx.retainWrapperBorrow()
	oldest, err := oldestRecoverableSlotCommitV1(durable.slotCommit)
	if err != nil {
		return nil, errors.Join(err, runtime.release())
	}
	coordinator, err := rootpublication.New(rootpublication.Options{
		Publisher:                  runtime,
		StartupSynchronous:         startup,
		FixedPublishDelay:          db.rootPublicationFixedDelay,
		InitialDurableFrontier:     rootPublicationFrontierV1(visible),
		OldestRecoverableCommitSeq: oldest,
		DurableRootLineage:         runtime.lineage,
		DurableRootSequence:        durable.record.CommitSeq,
		AcceptedPrefixOwner:        db.acceptedPrefix.Load(),
		MetadataOwner:              metadata,
	})
	if err != nil {
		return nil, errors.Join(err, runtime.release())
	}
	runtime.coordinator = coordinator
	if idx.primary != nil && idx.primary.CapsuleFormatV6() {
		idx.zipper.SetPrimaryConstructionFailureV6(runtime)
	}
	return runtime, nil
}

// The existing runtime bridges failed physical custody to DB admission. The
// SAME primary owner remains the sole owner of the original failed transaction.
func (runtime *rootPublicationRuntimeV1) RetainPrimaryConstructionFailureV6(original primaryarena.ReadRootConstructionV6, cause error) error {
	if runtime == nil || runtime.idx == nil || runtime.idx.primaryOwner == nil {
		return errors.Join(cause, rootpublication.ErrResourceOwnership)
	}
	retained := runtime.idx.primaryOwner.RetainPrimaryConstructionFailureV6(original, cause)
	runtime.db.publicationPoisoned.Store(true)
	return errors.Join(retained, ErrRecoveryRequired)
}

func stopRootPublicationRuntimeV1(runtime *rootPublicationRuntimeV1) (*rootpublication.RecoveryResourceHandoff, error) {
	if runtime == nil || runtime.coordinator == nil {
		return nil, nil
	}
	stopErr := runtime.coordinator.Stop(context.Background())
	handoff, handoffErr := runtime.coordinator.TakeRecoveryHandoff()
	if handoffErr != nil {
		handoffErr = runtime.retainFailedRecoveryHandoff(handoffErr)
	}
	if stopErr != nil || handoffErr != nil {
		return handoff, errors.Join(publicRootPublicationErrorV1(stopErr), publicRootPublicationErrorV1(handoffErr))
	}
	return handoff, nil
}

func rootPublicationLogicalCandidateIDV1(lineage rootpublication.DurableRootLineageID, generationID uint64, next page.MetaPageBody) freelist.CandidateIDV1 {
	var material [80]byte
	copy(material[0:16], lineage[:])
	binary.LittleEndian.PutUint64(material[16:24], generationID)
	binary.LittleEndian.PutUint64(material[24:32], next.CommitSeq)
	binary.LittleEndian.PutUint64(material[32:40], next.UserRootPageID)
	binary.LittleEndian.PutUint64(material[40:48], next.SystemRootPageID)
	binary.LittleEndian.PutUint64(material[48:56], next.AppliedCommandLSN)
	binary.LittleEndian.PutUint64(material[56:64], next.MaxEntryRevision)
	binary.LittleEndian.PutUint64(material[64:72], next.LastCommitHeight)
	binary.LittleEndian.PutUint64(material[72:80], next.TotalPages)
	digest := sha256.Sum256(material[:])
	var candidate freelist.CandidateIDV1
	copy(candidate[:], digest[:len(candidate)])
	return candidate
}

func (db *DB) prepareRootPublicationVisibleInstallV1(
	idx *indexGen,
	next page.MetaPageBody,
	oldUserRootID uint64,
	newUserRootID uint64,
	retired []uint64,
	syncWrite bool,
	post finalizeCommitPost,
	leafManifest *leafGenerationManifest,
	leafManifestRawFileIDs []uint32,
	opts finalizeCommitOptions,
) (_ *rootPublicationVisibleInstallV1, retErr error) {
	metadata := db.valueLogIdentityPins.MetadataOwner()
	if idx.primary != nil {
		metadata = idx.primary.MetadataOwner()
	}
	metadataCharge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(rootPublicationVisibleInstallV1{})))
	if err := metadata.AddPending(metadataCharge); err != nil {
		return nil, err
	}
	install := &rootPublicationVisibleInstallV1{
		metadata: metadata, metadataCharge: metadataCharge, db: db, idx: idx, next: next,
		oldUserRootID: oldUserRootID, newUserRootID: newUserRootID, retired: retired,
		physicalRootRewrites: opts.physicalRootRewrites, post: post,
		negativeCoverage: opts.negativeCoverage, commandWALPublish: opts.commandWALPublish,
		skipConditionalRootConflict: opts.skipConditionalRootConflict,
		recordVacuumMutation:        opts.recordVacuumMutation, conditionalMutation: opts.conditionalMutation,
	}
	abort := true
	defer func() {
		if abort {
			if cleanupErr := install.abort(); cleanupErr != nil {
				retErr = errors.Join(retErr, cleanupErr)
			}
		}
	}()

	if db.valueLogManager != nil {
		var err error
		install.valueLogSet, err = db.currentValueLogSetForPublication(opts.preparedLimits)
		if err != nil {
			return nil, err
		}
	}
	manifestBasis := db.leafGenerationManifest
	if leafManifest != nil {
		manifestBasis = leafManifest
		install.leafManifest = leafManifest
		install.installLeafManifest = true
		install.post.persistLeafGenerationManifest = !opts.leafManifestAlreadyPersistent
		install.post.persistLeafGenerationIndexesOnly = opts.leafManifestAlreadyPersistent
		install.post.persistLeafGenerationManifestView = leafManifest
		install.post.persistLeafGenerationRawFileIDs = append(install.post.persistLeafGenerationRawFileIDs[:0], leafManifestRawFileIDs...)
		install.leafGenerationView = db.leafGenerationViewForManifest(leafManifest)
	}
	if db.leafPageLog != nil && !opts.ordinaryLeafManifestBound {
		staged, err := db.stagedLeafGenerationManifestWithPendingResultAndLimit(manifestBasis, 0, next.CommitSeq, opts.preparedLimits)
		if err != nil {
			return nil, err
		}
		if staged.changed {
			install.leafGenerationView = db.leafGenerationViewForManifest(staged.manifest)
			install.post.persistLeafGenerationManifest = true
			install.post.persistLeafGenerationManifestView = staged.manifest
			install.post.persistLeafGenerationStateView = install.leafGenerationView
			install.post.persistLeafGenerationRawFileIDs = append(install.post.persistLeafGenerationRawFileIDs, staged.rawFileIDs...)
			install.post.clearLeafGenerationPendingFileIDs = append(install.post.clearLeafGenerationPendingFileIDs[:0], staged.pendingFileIDs...)
		}
	}
	if install.leafGenerationView == nil {
		install.leafGenerationView = db.currentLeafGenerationView()
	}
	if db.leafPageLog != nil && len(install.post.clearLeafGenerationPendingFileIDs) == 0 {
		install.post.drainLeafGenerationPending = true
	}
	install.post.commitSeq = next.CommitSeq
	install.post.vlogRefIndexID = install.idx.id
	install.post.sync = syncWrite
	abort = false
	return install, nil
}

func (install *rootPublicationVisibleInstallV1) abort() error {
	if install == nil || install.activated {
		return nil
	}
	if install.abortAttempted {
		if install.abortFailure.causes[0] != nil {
			return &install.abortFailure
		}
		return nil
	}
	install.abortAttempted = true
	if install.valueLogSet != nil && install.db != nil && install.db.valueLogManager != nil {
		// Release consumes the original Set/file reference edges even on error.
		// Keep the exact payload/first receipt on refusal, and never Release again.
		if err := install.db.valueLogManager.Release(install.valueLogSet); err != nil {
			install.abortFailure.payload, install.abortFailure.causes[0] = install, err
			install.metadata.CleanupFailed()
			install.db.retainOriginalCleanupError(&install.abortFailure)
			return &install.abortFailure
		}
		install.valueLogSet = nil
	}
	install.releaseReferenceCountEvidence()
	if install.metadataCharge != 0 {
		owner, charge := install.metadata, install.metadataCharge
		install.metadata, install.metadataCharge = nil, 0
		owner.RemovePending(charge)
	}
	return nil
}

// prepareState freezes the same candidate tuple used by activation and an
// optional accepted-generation Snapshot. The build fence excludes another
// publisher until activation; no current snapshot is sampled afterward.
func (install *rootPublicationVisibleInstallV1) prepareState() *DBState {
	if install.preparedState != nil {
		return install.preparedState
	}
	db := install.db
	state := &DBState{
		primaryRoot:       install.primaryRoot,
		CommitSeq:         install.next.CommitSeq,
		RootPageID:        install.next.UserRootPageID,
		SystemRootPageID:  install.next.SystemRootPageID,
		AppliedCommandLSN: install.next.AppliedCommandLSN,
		MaxEntryRevision:  page.EntryRevision(install.next.MaxEntryRevision),
		ValueLogSet:       install.valueLogSet,
		LeafGenerations:   install.leafGenerationView,
	}
	if install.leafGenerationView != nil {
		state.LeafGenerationStateVersion = db.leafGenerationStateVersion + 1
	}
	install.preparedState = state
	return state
}

func (install *rootPublicationVisibleInstallV1) activate(activateAllocator func() error) error {
	if install == nil || install.db == nil || install.idx == nil || install.activated {
		return errors.New("invalid root-publication visible install")
	}
	if activateAllocator == nil {
		return errors.New("missing root-publication allocator activation")
	}
	db := install.db
	boundedLocked := false
	for {
		if !install.rootReuseLocked && !boundedLocked && db.boundedSnapshotCaptureCount.Load() > 0 {
			db.boundedSnapshotCaptureMu.Lock()
			boundedLocked = true
		}
		db.mu.Lock()
		if !install.rootReuseLocked && !boundedLocked && db.boundedSnapshotCaptureCount.Load() > 0 {
			db.mu.Unlock()
			db.boundedSnapshotCaptureMu.Lock()
			boundedLocked = true
			continue
		}
		break
	}
	if boundedLocked {
		defer db.boundedSnapshotCaptureMu.Unlock()
	}
	if db.meta.CommitSeq+1 != install.next.CommitSeq {
		db.mu.Unlock()
		return fmt.Errorf("%w: visible=%d candidate=%d", errDurableRootCandidateStale, db.meta.CommitSeq, install.next.CommitSeq)
	}
	if scanned := install.vlogRefCounts; scanned != nil && (scanned.idx != install.idx ||
		scanned.commitSeq != install.next.CommitSeq || scanned.userRootID != install.next.UserRootPageID ||
		scanned.systemRootID != install.next.SystemRootPageID || scanned.counts.metadata == nil ||
		scanned.incarnation.indexID != install.idx.id || !scanned.incarnation.valid()) {
		db.mu.Unlock()
		return errors.New("root-publication scanned reference counts do not match candidate")
	}
	if db.testFailDurableRootVisibleInstall.Load() {
		db.mu.Unlock()
		return errTestDurableRootVisibleInstallFailpoint
	}
	// Allocator activation is the visibility point of no return. Hold db.mu
	// across the final sequence check and this transition; every operation below
	// it is a bounded, non-fallible in-memory install. An activation error leaves
	// both the allocator and DB root at their prior visible generation.
	admission := mvccadmission.Cut{}
	if !install.conditionalMutation.physicalOnly {
		admission = db.mvccAdmission.Begin()
		if install.conditionalMutation.admission.Observed() {
			admission.ObserveSummary(install.conditionalMutation.admission)
		} else {
			for _, entry := range install.conditionalMutation.entries {
				if entry.Type == batch.OpPut {
					admission.Observe(entry.Key, entry.MVCCInput)
				} else {
					admission.Refuse()
				}
			}
		}
		if len(install.conditionalMutation.ranges) != 0 {
			admission.Refuse()
		}
	}
	if view := install.preparedView; view != nil && (view.idx != install.idx || view.state != install.preparedState || view.vlogManager != db.valueLogManager || view.systemRootPublishEpoch != db.snapshotPublicationEpoch(install.idx, install.preparedState)) {
		admission.Abort()
		db.mu.Unlock()
		return ErrRootPublicationBasisMismatch
	}
	if err := activateAllocator(); err != nil {
		admission.Abort()
		db.mu.Unlock()
		return err
	}
	if install.recordConditionalInsideActivate {
		// Record conditional conflict history before exposing next.CommitSeq
		// via db.meta / db.state / snapshotViewRO so no reader or ConditionalTxn
		// can observe the successor without its conflict history already
		// installed, avoiding an exclusive rootReuseMu.Lock() reader stall.
		install.conditionalMutation.record(db, install.next.CommitSeq)
		if !install.skipConditionalRootConflict {
			db.conditionalRecordRootCommit(install.oldUserRootID, install.newUserRootID, install.post.commitSeq)
		}
		install.conditionalRecorded = true
	}
	oldTotalPages := db.meta.TotalPages
	oldSysRootID := db.meta.SystemRootPageID
	db.meta = install.next
	db.advanceEntryRevisionFloor(page.EntryRevision(install.next.MaxEntryRevision))
	install.post.oldState = db.state.Load()
	if install.installLeafManifest {
		db.leafGenerationManifest = install.leafManifest
	}
	newState := install.prepareState()
	if install.leafGenerationView != nil {
		db.leafGenerationStateVersion = newState.LeafGenerationStateVersion
	}

	db.applyPhysicalRootRewriteCommit(install.idx.pager, install.retired, install.physicalRootRewrites, install.next.CommitSeq)
	db.state.Store(newState)
	if install.commandWALPublish {
		previousApplied := uint64(0)
		if install.post.oldState != nil {
			previousApplied = install.post.oldState.AppliedCommandLSN
		}
		db.observeCommandWALCovered(previousApplied, install.next.AppliedCommandLSN)
	}
	db.publishSnapshotView(install.idx, newState, db.valueLogManager, install.preparedView, install.negativeCoverage)
	admission.Commit()
	db.mu.Unlock()
	commitWriteBytes := int64(len(install.retired)) * page.PageSize
	if install.next.TotalPages > oldTotalPages {
		if allocBytes := int64(install.next.TotalPages-oldTotalPages) * page.PageSize; allocBytes > commitWriteBytes {
			commitWriteBytes = allocBytes
		}
	}
	if commitWriteBytes == 0 && (install.newUserRootID != install.oldUserRootID || install.next.SystemRootPageID != oldSysRootID) {
		commitWriteBytes = page.PageSize
	}
	install.publishedWriteBytes = commitWriteBytes
	install.valueLogSet = nil
	install.activated = true
	return nil
}

// recordConditionalPostActivation records visible-root conflict history while
// rootReuseMu is still held so conditional transactions cannot observe the new
// visible root before its conflict history is recorded.
func (install *rootPublicationVisibleInstallV1) recordConditionalPostActivation() error {
	if install == nil || install.db == nil || !install.activated {
		return errors.New("invalid root-publication conditional post-activation")
	}
	db := install.db
	install.conditionalMutation.record(db, install.next.CommitSeq)
	if !install.skipConditionalRootConflict {
		db.conditionalRecordRootCommit(install.oldUserRootID, install.newUserRootID, install.post.commitSeq)
	}
	return nil
}

// completeOrderedPostActivationAfterReuse performs ordered bookkeeping that
// only requires durablePublishMu (not rootReuseMu), such as advancing the
// value-log reference tracker and recording vacuum mutations.
func (install *rootPublicationVisibleInstallV1) completeOrderedPostActivationAfterReuse() error {
	if install == nil || install.db == nil || !install.activated || install.postActivationCompleted {
		return errors.New("invalid root-publication post-activation completion")
	}
	install.postActivationCompleted = true
	db := install.db
	var reportErr error
	if db.valueLogRefTracker != nil {
		if scanned := install.vlogRefCounts; scanned != nil {
			// The full fallback scan already counted this exact candidate. Only
			// its successful activation makes those counts current; aborted or
			// stale candidates must leave the tracker untouched. This work stays
			// ordered by durablePublishMu, like incremental delta application.
			if scanned.commitSeq != install.next.CommitSeq || scanned.idx != install.idx || scanned.incarnation.indexID != install.idx.id || !scanned.incarnation.valid() {
				db.valueLogRefTracker.invalidate()
				reportErr = errors.New("value-log ref candidate incarnation mismatch")
			} else {
				db.valueLogRefTracker.replaceOwned(&scanned.counts, scanned.commitSeq, scanned.incarnation, true)
			}
		} else if install.post.vlogRefDelta != nil {
			if err := db.valueLogRefTracker.applyDelta(install.post.commitSeq, install.idx.id, install.post.vlogRefDelta); err != nil {
				db.valueLogRefTracker.invalidate()
				reportErr = err
			}
		} else {
			db.valueLogRefTracker.invalidate()
		}
		tracker := db.valueLogRefTracker
		tracker.mu.Lock()
		tracker.rawCounts.close()
		tracker.rawValid = false
		if scanned := install.vlogRefCounts; scanned != nil && scanned.rawEligible && tracker.valid && tracker.commitSeq == scanned.commitSeq && tracker.incarnation == scanned.incarnation {
			tracker.rawCounts = scanned.rawCounts.take()
			tracker.rawValid = true
			tracker.rawCommitSeq, tracker.rawUserRoot, tracker.rawSystemRoot = scanned.commitSeq, scanned.userRootID, scanned.systemRootID
			tracker.rawIncarnation = scanned.incarnation
		}
		tracker.mu.Unlock()
		install.post.vlogRefTrackerAdvanced = true
	}
	install.releaseReferenceCountEvidence()
	install.post.kickPrune = db.pruner.Enabled()
	install.post.doPrune = !install.post.kickPrune
	if install.recordVacuumMutation != nil {
		install.recordVacuumMutation()
	}
	return reportErr
}

// completeOrderedPostActivation performs bookkeeping that must observe the
// newly visible root before another DB builder can pass durablePublishMu. It is
// deliberately outside the coordinator mutex: value-log deltas and vacuum
// batches are not bounded activation work, and reportError may invoke user
// code. The returned error is reported only after the caller releases every
// root-build lock.
func (install *rootPublicationVisibleInstallV1) completeOrderedPostActivation() error {
	if err := install.recordConditionalPostActivation(); err != nil {
		return err
	}
	return install.completeOrderedPostActivationAfterReuse()
}

func (runtime *rootPublicationRuntimeV1) prepareVisibleCandidate(
	next page.MetaPageBody,
	retired []uint64,
	resources *rootpublication.StableResourceSet,
	install *rootPublicationVisibleInstallV1,
	dependencyBytes uint64,
	indexBytes uint64,
	dependenciesPreSynced bool,
	timing *CommandWALPublishTiming,
	limits *PreparedRootPublicationLimits,
) (_ *rootpublication.PreparedRootCandidate, transferred bool, err error) {
	if runtime == nil || runtime.db == nil || runtime.idx == nil || install == nil {
		return nil, false, errors.New("missing visible root candidate input")
	}
	visibleCloneStart := time.Now()
	visibleResources, visibleWork, err := rootpublication.CloneStableResourceSetForLogicalObligationsWithWork(
		resources, rootpublication.StableLogicalObligationRequirements{},
	)
	if timing != nil {
		timing.FinalizeCandidateVisibleClone += time.Since(visibleCloneStart)
		timing.FinalizeCandidateResourceWork.Add(visibleWork)
	}
	if err != nil {
		return nil, false, fmt.Errorf("clone visible root resource closure: %w", err)
	}
	visibleResourcesOwned := true
	defer func() {
		if visibleResourcesOwned {
			visibleResources.Release()
		}
	}()

	var prepared *freelist.PreparedCOWCandidateV1
	liveGeneration := runtime.idx.allocator.COWGenerationV1()
	if liveGeneration == nil {
		return nil, false, errors.New("missing actual DATA generation")
	}
	profile := runtime.idx.allocator.COWPrepareProfileV1()
	// Only inherited BeginCandidate metadata bookkeeping may stay deferred.
	// Actual allocator edits and explicit output retirement/allocation obligations
	// always take the original COW producer path.
	dataChanged := runtime.idx.primary == nil || len(retired) != 0 || !profile.Valid ||
		profile.RequiresGeneration || profile.AllocatedPages != 0 || profile.AbandonedAppendExtents != 0
	if dataChanged {
		// Derive the reuse capability under durablePublishMu without taking
		// rootReuseMu.Lock(), avoiding reader stalls during candidate prep.
		capability, err := runtime.db.durableRootReuseCapabilityForPublishV1(runtime.db.durableRoot)
		if err != nil {
			return nil, false, err
		}
		if liveGeneration == nil || liveGeneration.GenerationID() == ^uint64(0) {
			return nil, false, errors.New("missing live COW generation for visible root")
		}
		generationID := liveGeneration.GenerationID() + 1
		retirements := make([]freelist.COWRetirementV1, 0, 1)
		if len(retired) != 0 {
			retirements = append(retirements, freelist.COWRetirementV1{
				PageIDs: retired, LastReachableCommitSeq: next.CommitSeq - 1,
			})
		}
		cowPrepareStart := time.Now()
		var cowLimits *freelist.COWPrepareLimitsV1
		if limits != nil {
			cowLimits = &limits.FreelistCOW
		}
		prepared, err = runtime.idx.allocator.PrepareCOWCandidateRetiringWithLimitsV1(
			generationID,
			next.CommitSeq,
			rootPublicationLogicalCandidateIDV1(runtime.lineage, generationID, next),
			capability,
			retirements,
			0,
			freelist.NewCandidatePageSinkV1(),
			cowLimits,
		)
		if timing != nil {
			timing.FinalizeCandidateCOWPrepare += time.Since(cowPrepareStart)
		}
		if err != nil {
			return nil, false, fmt.Errorf("prepare visible root COW generation: %w", err)
		}

	}
	preparedOwned := true
	defer func() {
		if preparedOwned && prepared != nil {
			if abortErr := runtime.idx.allocator.AbortCOWCandidateV1(prepared); abortErr != nil {
				cause := errors.Join(err, fmt.Errorf("abort visible root COW candidate: %w", abortErr), ErrRecoveryRequired)
				runtime.db.publicationPoisoned.Store(true)
				if failErr := runtime.idx.allocator.FailCOWCandidateV1(prepared, cause); failErr != nil {
					cause = errors.Join(cause, fmt.Errorf("fail visible root COW candidate: %w", failErr))
				}
				err = cause
			}
		}
	}()
	if runtime.db.testFailDurableRootAfterCOWPrepare.Load() {
		return nil, false, errTestDurableRootAfterCOWPrepareFailpoint
	}
	generation := liveGeneration
	if prepared != nil {
		generation = prepared.Candidate().Generation()
	}
	if generation == nil {
		return nil, false, errors.New("visible root COW candidate has no generation")
	}
	if indexBytes == 0 && prepared != nil {
		pageCount := uint64(prepared.Candidate().PageCount())
		if pageCount > ^uint64(0)/page.PageSize {
			indexBytes = ^uint64(0)
		} else {
			indexBytes = pageCount * page.PageSize
		}
	}
	next.TotalPages = generation.HighWater()
	next.FreelistHeadID = 0
	install.next = next
	install.post.commitSeq = next.CommitSeq
	install.post.vlogRefIndexID = install.idx.id
	var primary *rootpublication.PreparedPrimaryRootV5
	var transaction *rootpublication.DurableRootTransaction
	if runtime.idx.primary != nil {
		var bundle primaryarena.PublicationBundle
		var certificate *primaryarena.ReadRootCertificateV6
		var ok bool
		var e error
		if runtime.idx.primary.CapsuleFormatV6() {
			work := &iterator.OrdinalScanWork{RecordLimit: ^uint64(0), ByteLimit: ^uint64(0)}
			owner, ready, err := runtime.idx.primary.ReadRootConstructionOwnerV6(next.UserRootPageID, work)
			if !ready || err != nil {
				return nil, false, err
			}
			var valid bool
			transaction, valid = owner.(*rootpublication.DurableRootTransaction)
			if !valid {
				return nil, false, rootpublication.ErrDurableRootOwnership
			}
			cert := transaction.PrimaryConstructionCertificateV6()
			if cert == nil {
				return nil, false, rootpublication.ErrDurableRootOwnership
			}
			certificate = cert
			bundle.Directory = cert.Reference()
			runtime.mu.Lock()
			previous := runtime.primaryDataCertificateV6
			runtime.mu.Unlock()
			primary, ok, e = rootpublication.NewPreparedPrimaryReadRootCertificateV6(cert, generation, prepared, rootPublicationFrontierV1(next), runtime.idx.pager, previous, nil)
		} else {
			bundle, ok, e = runtime.idx.primary.TakePublicationBundle(next.UserRootPageID, nil)
			if !ok || e != nil {
				return nil, false, e
			}
			primary, ok, e = prepareSelectedPrimaryRoot(runtime.idx.primary, bundle, generation, prepared, rootPublicationFrontierV1(next), runtime.idx.pager, nil)
		}
		if !ok || e != nil {
			if transaction == nil {
				_, directoryErr := runtime.idx.primary.Drop(bundle.Directory, nil)
				_, recordErr := runtime.idx.primary.Drop(bundle.Record, nil)
				e = errors.Join(e, directoryErr, recordErr)
			}
			// The original capsule constructor still owns its exact edge.
			// Its creating group/copy caller disposes it; never raw-Drop it.
			return nil, false, e
		}
		if runtime.idx.primary.CapsuleFormatV6() {
			if testHookPrimaryDataCertificateV6 != nil {
				testHookPrimaryDataCertificateV6("prepared", runtime, primary)
			}
			if e = runtime.idx.primary.AdmitRootMetadata(bundle.Directory, retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(primaryStateRootV5{})))); e != nil {
				return nil, false, e
			}
		}
		install.primaryRoot = &primaryStateRootV5{arena: runtime.idx.primary, ref: bundle.Directory, dataCommit: generation.CommitSeq(), certificate: certificate}
	}
	memberMetadata := primaryVisibleMetadataV6()
	if e := runtime.metadata.AddPending(memberMetadata); e != nil {
		return nil, false, e
	}
	memberMetadataOwned := true
	defer func() {
		if memberMetadataOwned {
			runtime.metadata.RemovePending(memberMetadata)
		}
	}()
	member := &rootPublicationVisibleMemberV1{
		sequence: next.CommitSeq, next: next, prepared: prepared, primary: primary,
		dependenciesPreSynced: dependenciesPreSynced,
		resources:             visibleResources, install: install, preparedLimits: limits,
	}

	runtime.mu.Lock()
	err = runtime.reserveVisibleCapacity(prepared != nil)
	runtime.mu.Unlock()
	if err != nil {
		return nil, false, err
	}

	transactionCOW := prepared
	if primary != nil {
		transactionCOW = nil
	}
	transactionSpec := rootpublication.DurableRootTransactionSpec{
		PrimaryMetadataBytesV6: memberMetadata + install.metadataCharge,
		Lineage:                runtime.lineage, Sequence: next.CommitSeq, PreparedCOW: transactionCOW, PreparedPrimary: primary, PublicationProjection: member,
		Activate: func(input rootpublication.DurableRootCallbackInput) error {
			if input.PreparedCOW != transactionCOW || input.PreparedPrimary != member.primary || input.Sequence != member.sequence {
				return rootpublication.ErrDurableRootOwnership
			}
			if limits != nil {
				runtime.mu.Lock()
				over := len(runtime.visibleMembers)-runtime.visibleHead >= limits.MaxVisibleMembers || len(runtime.debt) >= limits.MaxAllocatorDebt
				runtime.mu.Unlock()
				if over {
					return errors.New("prepared visible root runtime exceeds admission limits")
				}
			}
			if err := member.install.activate(func() error {
				if member.prepared != nil {
					return runtime.idx.allocator.ActivateCOWCandidateV1(member.prepared)
				}
				return nil
			}); err != nil {
				return err
			}
			runtime.mu.Lock()
			// The SAME transaction has installed its current root and allowance.
			// Refused preparation/activation must never replace this borrowed cache.
			if member.primary != nil && member.primary.ReadCertificateV6() != nil {
				runtime.primaryDataCertificateV6 = member.primary.DataCertificateV6()
			}
			previousResources := runtime.visibleResources
			runtime.visibleResources = member.resources
			runtime.visibleMembers = append(runtime.visibleMembers, member)
			if member.prepared != nil {
				runtime.debt = append(runtime.debt, member.prepared)
			}
			runtime.mu.Unlock()
			// Defer closing previous visible resource handles until after
			// coordinator.mu and db.rootReuseMu are released.
			member.install.previousVisibleResources = previousResources
			return nil
		},
		Consume: func(input rootpublication.DurableRootCallbackInput) error {
			if input.PreparedCOW != transactionCOW || input.PreparedPrimary != member.primary || input.Sequence != member.sequence {
				return rootpublication.ErrDurableRootOwnership
			}
			runtime.mu.Lock()
			runtime.removeVisibleMember(member.sequence)
			if member.primary != nil && member.primary.Bundle().Record != (primaryarena.Ref{}) && !member.primaryRecordTransferred {
				_, e := runtime.idx.primary.Drop(member.primary.Bundle().Record, nil)
				if e != nil {
					runtime.mu.Unlock()
					return e
				}
			}
			runtime.mu.Unlock()
			return nil
		},
		Abort: func(input rootpublication.DurableRootCallbackInput) error {
			if input.PreparedCOW != transactionCOW || input.PreparedPrimary != member.primary || input.Sequence != member.sequence {
				return rootpublication.ErrDurableRootOwnership
			}
			if member.primary != nil {
				var e error
				if member.primary.Bundle().Record != (primaryarena.Ref{}) {
					_, e = runtime.idx.primary.Drop(member.primary.Bundle().Record, nil)
				}
				if e != nil {
					return e
				}
				if !member.install.activated {
					if _, e = runtime.idx.primary.Drop(member.primary.Bundle().Directory, nil); e != nil {
						return e
					}
				}
			}
			if member.prepared != nil {
				if err := runtime.idx.allocator.AbortCOWCandidateV1(member.prepared); err != nil {
					return err
				}
			}
			return nil
		},
		AbortComplete: func(input rootpublication.DurableRootCallbackInput) error {
			if input.PreparedCOW != transactionCOW || input.PreparedPrimary != member.primary || input.Sequence != member.sequence {
				return rootpublication.ErrDurableRootOwnership
			}
			// Observe the SAME transaction's final physical abort, including its
			// original constructor root. No callback evidence is refunded earlier.
			if !member.install.activated {
				if err := member.resources.ReleaseWithError(); err != nil {
					return err
				}
				member.resources = nil
			}
			if err := member.install.abort(); err != nil {
				return err
			}
			return nil
		},
		Fail: func(input rootpublication.DurableRootCallbackInput, cause error) error {
			if input.PreparedCOW != transactionCOW || input.PreparedPrimary != member.primary || input.Sequence != member.sequence {
				return rootpublication.ErrDurableRootOwnership
			}
			if member.prepared != nil {
				return runtime.idx.allocator.FailCOWCandidateV1(member.prepared, cause)
			}
			return nil
		},
	}
	if transaction != nil {
		work := &iterator.OrdinalScanWork{RecordLimit: ^uint64(0), ByteLimit: ^uint64(0)}
		ready, e := transaction.BindPrimaryVisibilityV6(transactionSpec, resources, work)
		if !ready || e != nil {
			return nil, false, errors.Join(e, rootpublication.ErrDurableRootOwnership)
		}
		memberMetadataOwned = false
		install.metadataCharge = 0
	} else {
		transactionSpec.TerminalMetadataOwnerV6 = install.metadata
		transaction, err = rootpublication.NewDurableRootTransaction(transactionSpec)
		if err != nil {
			return nil, false, err
		}
		memberMetadataOwned = false
		install.metadataCharge = 0 // SAME transaction terminal owns the admitted member/header.
	}
	member.transaction = transaction
	preparedOwned = false
	visibleResourcesOwned = false
	candidate, err := rootpublication.NewPreparedRootCandidate(rootpublication.CandidateSpec{
		Frontier:        rootPublicationFrontierV1(next),
		FreelistHeadID:  0,
		TotalPages:      generation.HighWater(),
		DependencyBytes: dependencyBytes,
		IndexBytes:      indexBytes,
		ResourceSet:     resources,
		DurableRoot:     transaction,
	})
	if err != nil {
		if abortErr := transaction.Abort(); abortErr != nil {
			runtime.db.publicationPoisoned.Store(true)
			if runtime.idx.primaryOwner != nil {
				abortErr = runtime.idx.primaryOwner.retainFailedTransactionV6(transaction, abortErr)
			}
			return nil, true, errors.Join(err, abortErr, ErrRecoveryRequired)
		}
		return nil, false, err
	}
	return candidate, true, nil
}

// rootPublicationDependencyBytesV1 runs under durablePublishMu and rootReuseMu,
// the same locks that install a successfully published durable slot. Visible
// predecessors and producer-synced content cannot substitute for that authority.
func (db *DB) rootPublicationDependencyBytesV1(resources *rootpublication.StableResourceSet) (uint64, error) {
	return resources.BytesNotCoveredBy(db.durableRoot.slotResources[db.durableRoot.slot])
}

// queuedPrimaryConstructionV6 holds the original zipper's retained outputs.
// It is born only for a PRIMARY publication, never for ordinary DATA-only work.
type queuedPrimaryConstructionV6 struct {
	root     primaryarena.ReadRootConstructionV6
	abortErr error
	legacy   uint64
}

func (c *queuedPrimaryConstructionV6) release(db *DB, idx *indexGen) error {
	defer func() {
		if c.legacy != 0 {
			bundle, ready, _ := idx.primary.TakePublicationBundle(c.legacy, nil)
			if ready {
				_, _ = idx.primary.Drop(bundle.Directory, nil)
				_, _ = idx.primary.Drop(bundle.Record, nil)
			}
		}
	}()
	if c.root == nil {
		return nil
	}
	if c.abortErr == nil {
		c.abortErr = c.root.Abort()
	}
	if c.abortErr == nil {
		return nil
	}
	// The first actual abort owns any incomplete physical debt. Never retry it
	// or discard its exact original transaction on a construction failure.
	if original, ok := c.root.(*rootpublication.DurableRootTransaction); ok {
		c.abortErr = idx.primaryOwner.retainFailedTransactionV6(original, c.abortErr)
	}
	db.publicationPoisoned.Store(true)
	return errors.Join(c.abortErr, ErrRecoveryRequired)
}

// finalizeQueuedRootPublicationV1 transfers one fully built logical root from
// caller serialization into the coordinator. The ordinary manifest producer
// persists newly required leaf authority before handoff. The allocator,
// visible DB state, resource closure, and coordinator frontier cross
// visibility atomically inside EnqueueBuilt's activation callback; only then
// are rootReuseMu and durablePublishMu released.
func (db *DB) finalizeQueuedRootPublicationV1(
	runtime *rootPublicationRuntimeV1,
	builder *rootpublication.BuilderToken,
	idx *indexGen,
	next page.MetaPageBody,
	oldUserRootID uint64,
	newUserRootID uint64,
	retired []uint64,
	syncWrite bool,
	post finalizeCommitPost,
	vlogRefDelta *valueLogRefDelta,
	leafManifest *leafGenerationManifest,
	leafManifestRawFileIDs []uint32,
	opts finalizeCommitOptions,
	inlinePrepareGuard *finalizeCommitPrepareGuard,
	releaseDurablePublish func(),
) (retPost finalizeCommitPost, retErr error) {
	candidateBuildStart := time.Now()
	var candidateTiming CommandWALPublishTiming
	prePublishErr := func(err error) error { return wrapFinalizeCommitError(err, true) }
	if runtime == nil || runtime.coordinator == nil || builder == nil || idx == nil || releaseDurablePublish == nil {
		return post, prePublishErr(errors.New("incomplete queued root-publication handoff"))
	}
	// The receipt and its waits belong to this coordinator. Online vacuum
	// can stop it and clear runtime.coordinator once we release the gate.
	coordinator := runtime.coordinator
	// Each publication owns an independently complete PRIMARY construction.
	// System-only changes copy the immutable directory; bulk/manual DATA
	// builders enter the same construction boundary as zipper mutations.
	var copied *queuedPrimaryConstructionV6
	if idx.primary != nil {
		// Output pointers are retained by the original zipper only when PRIMARY
		// construction is active. DATA-only publication needs no heap outputs.
		copied = &queuedPrimaryConstructionV6{}
		defer func() { retErr = errors.Join(retErr, copied.release(db, idx)) }()
		var id uint64
		var err error
		z := idx.zipper.CloneWithAllocator(idx.allocator)
		z.SetPrimaryConstructionOutputV6(&copied.root, &copied.abortErr)
		switch {
		case next.UserRootPageID == db.meta.UserRootPageID:
			id, err = z.CopyPrimaryRoot(next.UserRootPageID)
		case !primaryarena.IsPage(next.UserRootPageID):
			id, err = z.BuildPrimaryRoot(next.UserRootPageID, next.CommitSeq)
		case idx.primary.CapsuleFormatV6():
			// The zipper already produced this exact private construction. Retain
			// its original abort edge through fallible preparation, before Bind
			// transfers disposal to the candidate. Copy/Build fill the same cell.
			work := &iterator.OrdinalScanWork{RecordLimit: ^uint64(0), ByteLimit: ^uint64(0)}
			var ready bool
			copied.root, ready, err = idx.primary.ReadRootConstructionOwnerV6(next.UserRootPageID, work)
			if original, ok := copied.root.(*rootpublication.DurableRootTransaction); !ready || !ok || original == nil {
				err = errors.Join(err, rootpublication.ErrDurableRootOwnership)
			}
		}
		if err != nil {
			return post, prePublishErr(err)
		}
		if id != 0 {
			next.UserRootPageID, newUserRootID = id, id
			if copied.root == nil {
				copied.legacy = id
			}
		}
		dataRetired := retired[:0]
		for _, id := range retired {
			if !primaryarena.IsPage(id) {
				dataRetired = append(dataRetired, id)
			}
		}
		retired = dataRetired
	}
	visibleBaseCloneStart := time.Now()
	maxVisibleResources := -1
	if opts.preparedLimits != nil {
		maxVisibleResources = opts.preparedLimits.MaxVisibleResources
	}
	visibleBase, visibleBaseWork, err := runtime.cloneVisibleResourcesWithWorkMax(maxVisibleResources)
	candidateTiming.FinalizeCandidateVisibleBaseClone += time.Since(visibleBaseCloneStart)
	candidateTiming.FinalizeCandidateResourceWork.Add(visibleBaseWork)
	if err != nil {
		return post, prePublishErr(err)
	}
	defer func() { retErr = errors.Join(retErr, db.releaseCapturedRootResources(visibleBase)) }()

	var scanned candidateValueLogRefCountsV1
	defer scanned.counts.close()
	defer scanned.rawCounts.close()
	resources, err := db.captureDurableRootResourcesFromBaseWithRefCountsV1(
		idx, next, vlogRefDelta, visibleBase, opts.durableResources,
		opts.durableResourceRequirements, opts.durableResourceMutation,
		opts.durableResourceAppendMutation, opts.durableResourceRequirementWork, opts.durableResourceRequirementsFallback,
		opts.valueLogPublicationLocked,
		&candidateTiming, &scanned,
		opts.preparedLimits,
	)
	if err != nil {
		return post, prePublishErr(fmt.Errorf("capture queued root dependencies: %w", err))
	}
	var manifestUpdate ordinaryLeafManifestPublication
	manifestAccepted := false
	if leafManifest == nil || (opts.packedRootPublication != nil && !opts.leafManifestAlreadyPersistent) {
		resources, manifestUpdate, err = db.bindPublicationLeafManifest(resources, idx, next, leafManifest, leafManifestRawFileIDs, &opts)
		if err != nil {
			return post, prePublishErr(err)
		}
		if manifestUpdate.prepared != nil {
			defer func() {
				retErr = errors.Join(retErr, manifestUpdate.finish(manifestAccepted || db.publicationPoisoned.Load()))
			}()
			leafManifest, leafManifestRawFileIDs = manifestUpdate.staged.manifest, manifestUpdate.staged.rawFileIDs
			manifestUpdate.bind(&post, &opts)
		}
	}
	resourcesOwned := true
	defer func() {
		if resourcesOwned {
			retErr = errors.Join(retErr, db.releaseCapturedRootResources(resources))
		}
	}()
	dependenciesPreSynced := manifestUpdate.dependenciesPreSynced
	if manifestUpdate.prepared == nil && leafManifest == nil {
		opManifest, opRawFileIDs, opPreSynced, opErr := db.prepareSyncOperationalLeafManifest(resources, next, syncWrite, &post, &opts)
		if opErr != nil {
			return post, prePublishErr(opErr)
		}
		if opManifest != nil {
			leafManifest, leafManifestRawFileIDs = opManifest, opRawFileIDs
		}
		if opPreSynced {
			dependenciesPreSynced = true
		}
	}

	rootReuseLocked := false
	releaseReuse := func() {
		if rootReuseLocked {
			db.rootReuseMu.Unlock()
			rootReuseLocked = false
		}
	}
	defer releaseReuse()

	post.vlogRefDelta = vlogRefDelta
	install, err := db.prepareRootPublicationVisibleInstallV1(
		idx, next, oldUserRootID, newUserRootID, retired, syncWrite, post,
		leafManifest, leafManifestRawFileIDs, opts,
	)
	if err != nil {
		return post, prePublishErr(fmt.Errorf("prepare queued visible root: %w", err))
	}
	if scanned.counts.metadata != nil {
		// Retain evidence only after a fallback scan, keeping the ordinary
		// publication's scratch value on the stack.
		owner := db.valueLogIdentityPins.MetadataOwner()
		charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(candidateValueLogRefCountsV1{})))
		if err := owner.AddPending(charge); err != nil {
			return post, prePublishErr(errors.Join(err, install.abort()))
		}
		captured := scanned
		captured.counts = scanned.counts.take()
		captured.rawCounts = scanned.rawCounts.take()
		captured.metadata, captured.metadataCharge = owner, charge
		install.vlogRefCounts = &captured
	}
	installOwned := true
	defer func() {
		if installOwned {
			retErr = errors.Join(retErr, install.abort())
		}
	}()

	baseDirectory, err := visibleBase.DependencyDirectoryV2()
	if err != nil {
		return post, prePublishErr(err)
	}
	if baseDirectory != nil {
		bound, directoryRetired, err := db.prepareDependencyDirectoryV2WithReuseLock(idx, next.CommitSeq, visibleBase, resources, false)
		if err != nil {
			return post, prePublishErr(fmt.Errorf("prepare queued dependency directory: %w", err))
		}
		resources.Release()
		resources = bound
		retired = append(retired, directoryRetired...)
	}

	dependencyBytes, err := db.rootPublicationDependencyBytesV1(resources)
	if err != nil {
		return post, prePublishErr(fmt.Errorf("account unpublished root dependencies: %w", err))
	}
	if forced := db.testRootPublicationDependencyBytes.Load(); forced != 0 {
		dependencyBytes = forced
	}
	candidate, transferred, err := runtime.prepareVisibleCandidate(
		next, retired, resources, install,
		dependencyBytes, 0, dependenciesPreSynced, &candidateTiming, opts.preparedLimits,
	)
	if transferred {
		if copied != nil {
			copied.root, copied.legacy = nil, 0
		}
		resourcesOwned = false
		installOwned = false
	}
	if err != nil {
		return post, prePublishErr(err)
	}
	candidateOwned := true
	defer func() {
		if candidateOwned {
			if opts.abortSnapshotReceipt != nil {
				retErr = errors.Join(retErr, opts.abortSnapshotReceipt())
			}
			if abandonErr := candidate.Abandon(); abandonErr != nil {
				if idx.primaryOwner != nil {
					abandonErr = idx.primaryOwner.retainFailedTransactionV6(candidate.DurableRoot(), abandonErr)
				}
				db.publicationPoisoned.Store(true)
				retErr = errors.Join(retErr, abandonErr, ErrRecoveryRequired)
			}
		}
	}()

	// Ordinary DATA publications without an accepted-snapshot receipt, active
	// conditional transactions, or visible-install test hooks publish their
	// snapshotViewRO under db.mu.Lock() (recording conditional conflict history
	// first) and then drain prior in-flight captures via the lock-free 2-phase
	// acquisition epoch instead of stalling concurrent readers on rootReuseMu.Lock().
	needRootReuseLock := opts.prepareSnapshotReceipt != nil ||
		idx.primary != nil ||
		db.conditionalActiveTxnCount.Load() > 0 ||
		db.testDurableRootCandidatePreparedHook != nil ||
		db.testAfterDurableRootVisibleInstallHook != nil
	if needRootReuseLock {
		db.rootReuseMu.Lock()
		rootReuseLocked = true
		install.rootReuseLocked = true

		// Prepare the exact visible tuple before acceptance and the installation
		// latch, including the filter and predicted system-root publication epoch.
		state := install.prepareState()
		db.mu.RLock()
		install.preparedView = db.prepareSnapshotView(idx, state, db.valueLogManager, opts.negativeCoverage)
		db.mu.RUnlock()

		if opts.prepareSnapshotReceipt != nil {
			if err := opts.prepareSnapshotReceipt(install); err != nil {
				return post, prePublishErr(fmt.Errorf("prepare accepted snapshot receipt: %w", err))
			}
		}
	} else {
		install.recordConditionalInsideActivate = true
	}

	releaseConstruction := func() {
		opts.releaseRootConstruction()
		if inlinePrepareGuard != nil {
			inlinePrepareGuard.Release()
			inlinePrepareGuard = nil
		}
	}
	if needRootReuseLock {
		// rootReuseMu.Lock() already fences subsequent writers from sampling
		// db.meta.CommitSeq before EnqueueBuilt activates this root, so caller
		// root construction locks can release before test hooks and EnqueueBuilt.
		releaseConstruction()
	} else {
		defer releaseConstruction()
	}
	if hook := db.testDurableRootCandidatePreparedHook; hook != nil {
		hook()
	}
	if opts.publishTiming != nil {
		candidateTiming.FinalizeCandidateBuild = time.Since(candidateBuildStart)
		accounted := candidateTiming.FinalizeCandidateVisibleBaseClone +
			candidateTiming.FinalizeCandidateInheritedFilter +
			candidateTiming.FinalizeCandidateFreshCapture +
			candidateTiming.FinalizeCandidateClosureAssemble +
			candidateTiming.FinalizeCandidateVisibleClone +
			candidateTiming.FinalizeCandidateCOWPrepare
		if candidateTiming.FinalizeCandidateBuild > accounted {
			candidateTiming.FinalizeCandidateOther = candidateTiming.FinalizeCandidateBuild - accounted
		}
		opts.publishTiming.Add(candidateTiming)
	}

	enqueueStart := time.Now()
	var receipt *rootpublication.BuilderHandoffReceipt
	var enqueueErr error
	if opts.acceptedPrefixCut != nil {
		receipt, enqueueErr = coordinator.EnqueueBuiltAcceptedCut(candidate, builder, *opts.acceptedPrefixCut)
	} else {
		receipt, enqueueErr = coordinator.EnqueueBuilt(candidate, builder)
	}
	if !needRootReuseLock {
		// Release root construction locks only after EnqueueBuilt has activated
		// next.CommitSeq (or failed), preventing a serialized writer such as
		// ValueLogRewriteOnline from capturing the pre-activation baseSeq.
		releaseConstruction()
	}
	if opts.publishTiming != nil {
		opts.publishTiming.FinalizeEnqueueActivation += time.Since(enqueueStart)
	}
	if enqueueErr != nil {
		if prev := install.previousVisibleResources; prev != nil {
			install.previousVisibleResources = nil
			prev.Release()
		}
		enqueueErr = publicRootPublicationErrorV1(enqueueErr)
		if opts.abortSnapshotReceipt != nil {
			enqueueErr = errors.Join(enqueueErr, opts.abortSnapshotReceipt())
		}
		if abandonErr := candidate.Abandon(); abandonErr != nil {
			if idx.primaryOwner != nil {
				abandonErr = idx.primaryOwner.retainFailedTransactionV6(candidate.DurableRoot(), abandonErr)
			}
			enqueueErr = errors.Join(enqueueErr, abandonErr, ErrRecoveryRequired)
			db.publicationPoisoned.Store(true)
		}
		candidateOwned = false
		return post, prePublishErr(enqueueErr)
	}
	candidateOwned = false
	manifestAccepted = true
	install.post.physicalSeal = receipt.SealReceipt()
	if opts.commandWALSeal != nil {
		opts.commandWALSeal.bind(install.post.physicalSeal)
	}
	for _, intent := range opts.commandWALSealGroup {
		if intent != nil && intent.inner.sealedReceipt != nil {
			intent.inner.sealedReceipt.bind(install.post.physicalSeal)
		}
	}
	if opts.publishTiming != nil {
		opts.publishTiming.FinalizeCandidateDependencyBytes += candidate.DependencyBytes()
		opts.publishTiming.FinalizeCandidateOwnedBytes += candidate.OwnedBytes()
		pendingBytes, pendingCommits, hard := receipt.AdmissionSnapshot()
		opts.publishTiming.FinalizeAdmissionPendingBytes = max(opts.publishTiming.FinalizeAdmissionPendingBytes, pendingBytes)
		opts.publishTiming.FinalizeAdmissionPendingCommits = max(opts.publishTiming.FinalizeAdmissionPendingCommits, pendingCommits)
		if hard {
			opts.publishTiming.FinalizeHardAdmissionCount++
		}
	}
	var conditionalErr error
	if needRootReuseLock {
		if hook := db.testAfterDurableRootVisibleInstallHook; hook != nil {
			hook()
		}
		if !install.conditionalRecorded {
			conditionalErr = install.recordConditionalPostActivation()
		}
		// Release rootReuseMu as soon as visible activation and conflict-history
		// recording finish so readers do not wait on handle closes or ref-tracker updates.
		releaseReuse()
	} else {
		if !install.conditionalRecorded {
			conditionalErr = install.recordConditionalPostActivation()
		}
		visibleFloor := uint64(0)
		if install.preparedState != nil {
			visibleFloor = install.preparedState.primaryRetentionCommitV5()
		}
		oldState := install.post.oldState
		oldSetReplaced := oldState != nil && (oldState.primaryRoot != nil ||
			(install.preparedState != nil && oldState.ValueLogSet != install.preparedState.ValueLogSet))
		if oldSetReplaced {
			// Only drain prior in-flight captures when ValueLogSet or
			// primaryRoot ownership actually changed before post-work releases
			// the replaced object.
			db.drainPriorSnapshotAcquires(visibleFloor)
		} else {
			// Wait-free epoch advance: keeps the conservative floor current
			// without stalling the writer on any OS-preempted reader.
			db.tryAdvanceSnapshotAcquirePhase(visibleFloor)
		}
	}
	if prev := install.previousVisibleResources; prev != nil {
		install.previousVisibleResources = nil
		prev.Release()
	}
	reportErr := errors.Join(conditionalErr, install.completeOrderedPostActivationAfterReuse())
	post = install.post
	post.accepted = true
	opts.privateCOWRewrite.captureAcceptedState(install.preparedState)
	if pack := opts.packedRootPublication; pack != nil {
		pack.afterActivation()
	}
	releaseDurablePublish()
	publishedBytes := install.publishedWriteBytes
	prevDep := db.lastPublishedDepBytes.Swap(dependencyBytes)
	var deltaDep uint64
	if dependencyBytes > prevDep {
		deltaDep = dependencyBytes - prevDep
	} else if dependencyBytes < prevDep {
		// Durable seal/checkpoint rebased rootPublicationDependencyBytesV1;
		// count the newly accumulated dependency bytes since the seal.
		deltaDep = dependencyBytes
	}
	if deltaDep > 0 {
		depInt64 := int64(math.MaxInt64)
		if deltaDep <= uint64(math.MaxInt64) {
			depInt64 = int64(deltaDep)
		}
		publishedBytes = saturatingAddInt64(publishedBytes, depInt64)
	}
	if publishedBytes > 0 {
		db.observePublishedWriteBytes(publishedBytes)
	}
	if opts.onAccepted != nil {
		opts.onAccepted()
	}
	if reportErr != nil {
		db.reportError(reportErr)
	}
	// Explicit sealed APIs carry the SAME receipt out to their original owner.
	// That owner must first unwind staging/collection/teardown and publication
	// in-flight custody. Waiting here would retain those caller-owned gates even
	// though this function released the backend build locks. Its later exact
	// WaitThrough covers both hard admission and final physical sealing.
	if opts.commandWALSeal != nil {
		return post, nil
	}
	if hook := db.testBeforeAcceptedRootPublicationWaitHook; hook != nil {
		hook(install.post.physicalSeal)
	}
	drainedAfterStop := func(waitErr error) bool {
		// A physical frontier doesn't prove an attached logical owner's
		// post-publication custody join has finished successfully.
		return !db.commandWAL && opts.acceptedPrefixCut == nil && db.acceptedPrefix.Load() == nil &&
			coordinator.HandoffDrainedAfterStop(receipt, waitErr) && !db.publicationPoisoned.Load()
	}
	admissionStart := time.Now()
	if err := coordinator.WaitForAdmission(context.Background(), receipt); err != nil && !drainedAfterStop(err) {
		if opts.publishTiming != nil {
			opts.publishTiming.FinalizeAdmissionWait += time.Since(admissionStart)
		}
		post = db.finalizeAcceptedCommitPostWorkOnError(post)
		return post, wrapAcceptedFinalizeCommitError(publicRootPublicationErrorV1(err))
	}
	if opts.publishTiming != nil {
		opts.publishTiming.FinalizeAdmissionWait += time.Since(admissionStart)
	}
	// Prepared callers charge the seal resource clone, manifest, COW candidate,
	// and debt prefix in their fixed publisher tranche. Keep their admission
	// token live until the coordinator has completed that work, including on
	// command-WAL databases where ordinary commits may return after admission.
	if coordinator.StartupSynchronous() || opts.preparedLimits != nil || (syncWrite && !db.commandWAL) {
		durabilityStart := time.Now()
		if err := coordinator.WaitThrough(context.Background(), next.CommitSeq); err != nil && !drainedAfterStop(err) {
			if opts.publishTiming != nil {
				opts.publishTiming.FinalizeDurabilityWait += time.Since(durabilityStart)
			}
			post = db.finalizeAcceptedCommitPostWorkOnError(post)
			return post, wrapAcceptedFinalizeCommitError(publicRootPublicationErrorV1(err))
		}
		if opts.publishTiming != nil {
			opts.publishTiming.FinalizeDurabilityWait += time.Since(durabilityStart)
		}
		post.physicallyDurable = true
	}
	return post, nil
}

func rootPublicationSealCandidateIDV1(base durableRootRuntimeV1, next page.MetaPageBody, generationID uint64) freelist.CandidateIDV1 {
	var material [104]byte
	copy(material[0:16], []byte("root-seal-v1"))
	binary.LittleEndian.PutUint64(material[16:24], generationID)
	binary.LittleEndian.PutUint64(material[24:32], next.CommitSeq)
	binary.LittleEndian.PutUint64(material[32:40], next.UserRootPageID)
	binary.LittleEndian.PutUint64(material[40:48], next.SystemRootPageID)
	binary.LittleEndian.PutUint64(material[48:56], next.AppliedCommandLSN)
	binary.LittleEndian.PutUint64(material[56:64], next.MaxEntryRevision)
	binary.LittleEndian.PutUint64(material[64:72], base.slot)
	binary.LittleEndian.PutUint64(material[72:80], base.record.CommitSeq)
	copy(material[80:104], base.meta.RootRecordDigest[:24])
	digest := sha256.Sum256(material[:])
	var candidate freelist.CandidateIDV1
	copy(candidate[:], digest[:len(candidate)])
	return candidate
}

// Prepare is the optional coordinator preparation callback. The coordinator's
// preparation-only gate guarantees that no builder can activate while this
// method samples the exact visible prefix and activates its final seal. The
// gate opens as soon as this method returns; dependency/index/meta I/O happens
// later in Publish while new builders are admitted.
func (runtime *rootPublicationRuntimeV1) Prepare(ctx context.Context, candidate *rootpublication.PreparedRootCandidate) (err error) {
	if runtime == nil || runtime.db == nil || runtime.idx == nil || candidate == nil {
		return errors.New("missing root-publication prepare input")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	group := candidate.DurableRootGroup()
	latest := group.Latest()
	if latest == nil || group.Lineage() != runtime.lineage || latest.Sequence() != candidate.Frontier().CommitSeq() {
		return fmt.Errorf("%w: publisher group does not match live lineage", rootpublication.ErrDurableRootLineage)
	}

	db := runtime.db
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	if runtime.idx.primary != nil {
		db.rootReuseMu.Lock()
		defer db.rootReuseMu.Unlock()
		runtime.mu.Lock()
		defer runtime.mu.Unlock()
		if runtime.poison != nil {
			return runtime.poison
		}
		if seal := runtime.activeSeal; seal != nil && seal.latestSequence == latest.Sequence() && seal.groupLength == group.Len() {
			return nil
		}
		member := runtime.visibleMember(latest.Sequence())
		if member == nil || member.primary != latest.PreparedPrimary() {
			return rootpublication.ErrDurableRootOwnership
		}
		return runtime.preparePrimarySealV5(ctx, candidate, member)
	}
	runtime.mu.Lock()
	if runtime.poison != nil {
		err = runtime.poison
		runtime.mu.Unlock()
		return err
	}
	if seal := runtime.activeSeal; seal != nil && seal.latestSequence == latest.Sequence() && seal.groupLength == group.Len() {
		runtime.mu.Unlock()
		return nil
	}
	member := runtime.visibleMember(latest.Sequence())
	if member == nil || member.prepared != latest.PreparedCOW() || member.next.CommitSeq != latest.Sequence() {
		runtime.mu.Unlock()
		return fmt.Errorf("%w: visible member %d is not activated", rootpublication.ErrDurableRootLineage, latest.Sequence())
	}
	if len(runtime.debt) == 0 || runtime.debt[len(runtime.debt)-1] != member.prepared {
		runtime.mu.Unlock()
		return fmt.Errorf("%w: visible allocator debt is not the captured prefix", rootpublication.ErrDurableRootLineage)
	}
	limits := member.preparedLimits
	if limits != nil {
		if member.resources.Len() > limits.MaxVisibleResources ||
			len(runtime.debt) >= limits.MaxAllocatorDebt || len(runtime.seals) >= limits.MaxSeals ||
			len(runtime.debt)+1 > limits.MaxSealPrefixEntries {
			runtime.mu.Unlock()
			return errors.New("prepared root-publication seal exceeds admission limits")
		}
	}
	// Seals from retryable attempts may be interleaved in allocator debt, but
	// every logical member captured by the coordinator must appear exactly once
	// and in group order. This prevents a malformed coalesced group from using a
	// later seal to publish an allocator prefix it does not own.
	debtCursor := 0
	for _, transaction := range group.Members() {
		if transaction == nil || transaction.Lineage() != runtime.lineage {
			runtime.mu.Unlock()
			return fmt.Errorf("%w: malformed root-publication group", rootpublication.ErrDurableRootLineage)
		}
		groupMember := runtime.visibleMember(transaction.Sequence())
		if groupMember == nil || groupMember.prepared != transaction.PreparedCOW() {
			runtime.mu.Unlock()
			return fmt.Errorf("%w: visible member %d is absent from runtime debt", rootpublication.ErrDurableRootLineage, transaction.Sequence())
		}
		found := -1
		for i := debtCursor; i < len(runtime.debt); i++ {
			if runtime.debt[i] == transaction.PreparedCOW() {
				found = i
				break
			}
		}
		if found < 0 {
			runtime.mu.Unlock()
			return fmt.Errorf("%w: allocator debt omits visible member %d", rootpublication.ErrDurableRootLineage, transaction.Sequence())
		}
		debtCursor = found + 1
	}
	memberResources := member.resources
	memberNext := member.next
	memberDependenciesPreSynced := member.dependenciesPreSynced
	var previousAuxiliary []uint64
	if previous := runtime.activeSeal; previous != nil {
		previousAuxiliary = previous.prepared.AuxiliaryPageIDs()
	}
	runtime.mu.Unlock()

	base := db.durableRoot
	if base.pending != nil || len(base.ambiguous) != 0 || base.record.CommitSeq >= memberNext.CommitSeq {
		return fmt.Errorf("%w: durable=%d visible=%d", errDurableRootCandidateStale, base.record.CommitSeq, memberNext.CommitSeq)
	}
	// The durable slot names only the latest visible root. A coalesced candidate's
	// aggregate resource set also contains dependencies reachable exclusively
	// from superseded intermediate roots; retaining that union in the slot would
	// pin unreachable value-log and leaf-log files for an extra slot lifetime.
	// The latest activated member owns the exact closure for the root we seal.
	resources, err := rootpublication.CloneStableResourceSetExcludingKinds(memberResources)
	if err != nil {
		return fmt.Errorf("clone latest root resources: %w", err)
	}
	releaseResources := true
	defer func() {
		if releaseResources {
			resources.Release()
		}
	}()
	directory, err := resources.DependencyDirectoryV2()
	if err != nil {
		return err
	}
	var manifest *rootpublication.DependencyManifestV1
	defer func() {
		if releaseResources {
			manifest.ReleaseOwnedMetadataV1()
		}
	}()
	var directoryRef rootpublication.DependencyDirectoryRefV2
	if directory != nil {
		directoryRef = directory.Reference()
	} else {
		manifest, err = db.durableManifestFromResourcesV1WithStats(resources)
		if err != nil {
			return err
		}
	}

	// Close drains the coordinator before index/resource teardown. Publication
	// already admitted before closing therefore retains valid teardown authority
	// and must be allowed to capture the exact stable index handle while Drain
	// waits outside maintenanceMu.
	stableSnapshot := db.acquireDurableCandidateStableIndexSnapshotV1(runtime.idx, true)
	if stableSnapshot == nil {
		return errors.New("capture root-publication stable index snapshot")
	}
	token, err := stableSnapshot.CaptureStableIndexFileResource()
	if err != nil {
		_ = stableSnapshot.Close()
		return fmt.Errorf("capture root-publication index resource: %w", err)
	}
	releaseToken := true
	defer func() {
		if releaseToken {
			token.Release()
		}
	}()

	target := uint64(MetaPage0ID)
	if base.slot == MetaPage0ID {
		target = MetaPage1ID
	}
	var retirementStorage [3]freelist.COWRetirementV1
	retirements, err := appendDurableRootSlotRetirementsV1(retirementStorage[:0], base.slotMeta[target], base.slotRecord[target], base.record)
	if err != nil {
		return err
	}
	if len(previousAuxiliary) != 0 {
		retirements = append(retirements, freelist.COWRetirementV1{
			PageIDs: previousAuxiliary, LastReachableCommitSeq: base.record.CommitSeq,
		})
	}
	// Derive the reuse capability under durablePublishMu without stalling
	// concurrent snapshot captures on rootReuseMu.Lock().
	capability, err := db.durableRootReuseCapabilityForPublishV1(base)
	if err != nil {
		return err
	}
	liveGeneration := runtime.idx.allocator.COWGenerationV1()
	if liveGeneration == nil || liveGeneration.GenerationID() == ^uint64(0) {
		return errors.New("missing live COW generation for root-publication seal")
	}
	generationID := liveGeneration.GenerationID() + 1
	auxiliaryCount := 1
	if manifest != nil {
		auxiliaryCount += int(manifest.PageCount())
	}
	var cowLimits *freelist.COWPrepareLimitsV1
	if limits != nil {
		cowLimits = &limits.FreelistCOW
	}
	prepared, err := runtime.idx.allocator.PrepareCOWCandidateRetiringWithLimitsV1(
		generationID,
		memberNext.CommitSeq,
		rootPublicationSealCandidateIDV1(base, memberNext, generationID),
		capability,
		retirements,
		auxiliaryCount,
		freelist.NewCandidatePageSinkV1(),
		cowLimits,
	)
	if err != nil {
		return fmt.Errorf("prepare root-publication seal generation: %w", err)
	}
	preparedOwned := true
	defer func() {
		if !preparedOwned {
			return
		}
		if abortErr := runtime.idx.allocator.AbortCOWCandidateV1(prepared); abortErr != nil {
			cause := errors.Join(err, fmt.Errorf("abort root-publication seal: %w", abortErr), ErrRecoveryRequired)
			db.publicationPoisoned.Store(true)
			runtime.mu.Lock()
			runtime.poison = cause
			runtime.mu.Unlock()
			_ = runtime.idx.allocator.FailCOWCandidateV1(prepared, cause)
			err = cause
		}
	}()

	generation := prepared.Candidate().Generation()
	auxiliary := prepared.AuxiliaryPageIDs()
	if generation == nil || len(auxiliary) != auxiliaryCount {
		return errors.New("incomplete root-publication seal generation")
	}
	next := memberNext
	next.TotalPages = generation.HighWater()
	next.FreelistHeadID = 0
	var manifestRef rootpublication.DependencyManifestRefV1
	if manifest != nil {
		manifestRef, err = manifest.Reference(auxiliary[0])
		if err != nil {
			return err
		}
	}
	recordPageID := auxiliary[len(auxiliary)-1]
	if base.record.DurableSeq == ^uint64(0) {
		return errors.New("durable root publication sequence overflow")
	}
	durableSeq := base.record.DurableSeq + 1
	if durableSeq > next.CommitSeq {
		return errors.New("durable root publication sequence exceeds commit frontier")
	}
	record := rootpublication.DurableRootRecordV1{
		CommitSeq: next.CommitSeq, DurableSeq: durableSeq,
		UserRootPageID: next.UserRootPageID, SystemRootPageID: next.SystemRootPageID,
		TotalPages: next.TotalPages, MaxEntryRevision: next.MaxEntryRevision,
		AppliedCommandLSN: next.AppliedCommandLSN, LastCommitHeight: next.LastCommitHeight,
		Freelist: generation.GenerationRef(), FreelistFreeCount: generation.FreeCount(), FreelistRetiredCount: generation.RetiredCount(),
		Manifest:             manifestRef,
		Directory:            directoryRef,
		ParentRecordPageID:   base.meta.RootRecordPageID,
		ParentCommitSeq:      base.meta.CommitSeq,
		ParentRecordDigest:   base.meta.RootRecordDigest,
		MetaProjectionDigest: page.DurableMetaProjectionDigestV1(next.CommitSeq, durableSeq, recordPageID),
	}
	_, recordDigest, err := record.EncodePage(recordPageID)
	if err != nil {
		return err
	}
	meta, err := page.NewDurableMetaV1(next.CommitSeq, durableSeq, recordPageID, recordDigest)
	if err != nil {
		return err
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.poison != nil {
		return runtime.poison
	}
	sealCharge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(rootPublicationSealV1{}))) +
		retainedalloc.AllocationCharge(uint64(len(runtime.debt)+1)*uint64(unsafe.Sizeof(uintptr(0))))
	if err := runtime.metadata.AddPending(sealCharge); err != nil {
		return err
	}
	sealTransferred := false
	defer func() {
		if !sealTransferred {
			runtime.metadata.RemovePending(sealCharge)
		}
	}()
	prefix := append([]*freelist.PreparedCOWCandidateV1(nil), runtime.debt...)
	prefix = append(prefix, prepared)
	if err := growPrimaryRuntimeSlice(runtime, &runtime.debt, len(runtime.debt)+1); err != nil {
		return err
	}
	if err := growPrimaryRuntimeSlice(runtime, &runtime.seals, len(runtime.seals)+1); err != nil {
		return err
	}
	if err := runtime.idx.allocator.ActivateCOWCandidateV1(prepared); err != nil {
		return fmt.Errorf("activate root-publication seal generation: %w", err)
	}
	preparedOwned = false
	dependenciesCovered := false
	if !durabilitycut.Enabled() && resources != nil && token != nil && runtime.idx != nil &&
		base.pending == nil && len(base.ambiguous) == 0 && base.slot <= 1 && base.slotResources[base.slot] != nil {
		completed := base.dataCompletion
		if completed.pager == runtime.idx.pager && completed.incarnation == token.Generation() && completed.identity == token.Identity() {
			if covered, covErr := resources.DependenciesCoveredBy(base.slotResources[base.slot]); covErr == nil {
				dependenciesCovered = covered
			}
		}
	}
	singleBarrierSameRootFallback := !durabilitycut.Enabled() &&
		base.primary == nil &&
		dependenciesCovered &&
		group.Len() == 1 && len(runtime.debt) <= 1 &&
		base.pending == nil && len(base.ambiguous) == 0 &&
		base.slot <= 1 && base.slot != target &&
		base.slotRecord[base.slot].CommitSeq != 0 &&
		base.slotRecord[base.slot].CommitSeq == base.record.CommitSeq &&
		next.UserRootPageID == base.record.UserRootPageID &&
		next.SystemRootPageID == base.record.SystemRootPageID &&
		next.AppliedCommandLSN == base.record.AppliedCommandLSN &&
		next.AppliedCommandLSN != 0
	seal := &rootPublicationSealV1{
		metadata: runtime.metadata, metadataCharge: sealCharge,
		latestSequence: memberNext.CommitSeq, groupLength: group.Len(),
		idx: runtime.idx, base: rootPublicationSealBaseV1{
			slotCommit: base.slotCommit, slotResources: base.slotResources,
			slotMeta: base.slotMeta, slotRecord: base.slotRecord, ambiguous: base.ambiguous,
		}, next: next, resources: resources, manifest: manifest,
		prepared: prepared, prefix: prefix, token: token, record: record, meta: meta,
		target: target, dependenciesCovered: dependenciesCovered, dependenciesPreSynced: memberDependenciesPreSynced,
		singleBarrierSameRootFallback: singleBarrierSameRootFallback,
	}
	seal.disposalFailure.payload = seal
	runtime.debt = append(runtime.debt, prepared)
	runtime.seals = append(runtime.seals, seal)
	runtime.activeSeal = seal
	sealTransferred = true
	releaseResources = false
	releaseToken = false
	return nil
}

func (runtime *rootPublicationRuntimeV1) materializeSeal(seal *rootPublicationSealV1) error {
	if seal != nil && seal.primary != nil {
		return runtime.materializePrimarySealV5(seal)
	}
	if seal == nil || seal.idx == nil || seal.prepared == nil {
		return errors.New("missing root-publication seal")
	}
	if seal.materialized {
		return nil
	}
	generation := seal.prepared.Candidate().Generation()
	if generation == nil {
		return errors.New("missing root-publication seal generation")
	}
	if err := seal.idx.pager.GrowTo(generation.HighWater()); err != nil {
		return fmt.Errorf("grow root-publication index: %w", err)
	}
	if err := seal.idx.allocator.ValidateCOWPhysicalTailV1(generation.HighWater()); err != nil {
		return fmt.Errorf("validate root-publication physical tail: %w", err)
	}
	for _, prepared := range seal.prefix {
		if prepared == nil || prepared.Candidate() == nil {
			return errors.New("root-publication prefix contains no COW candidate")
		}
		if err := prepared.Candidate().WritePagesToV1(durablePagerSinkV1{pager: seal.idx.pager}); err != nil {
			return fmt.Errorf("write root-publication COW pages: %w", err)
		}
	}
	auxiliary := seal.prepared.AuxiliaryPageIDs()
	expectedAuxiliary := 1
	if seal.manifest != nil {
		expectedAuxiliary += int(seal.manifest.PageCount())
	}
	if len(auxiliary) != expectedAuxiliary {
		return errors.New("root-publication seal auxiliary inventory changed")
	}
	if seal.manifest != nil {
		if _, err := seal.manifest.Materialize(auxiliary[0], durablePagerSinkV1{pager: seal.idx.pager}); err != nil {
			return err
		}
	}
	recordPageID := auxiliary[len(auxiliary)-1]
	recordImage, recordDigest, err := seal.record.EncodePage(recordPageID)
	if err != nil {
		return err
	}
	if recordDigest != seal.meta.RootRecordDigest {
		return errors.New("root-publication record digest changed after preparation")
	}
	recordOffset := int64(recordPageID) * int64(page.PageSize)
	indexPath := filepath.Join(runtime.db.dir, indexFileName)
	if err := durabilitycut.EmitRange(durabilitycut.BeforePublicationSealWrite, durabilitycut.ResourceSeal, runtime.db.dir, indexPath, recordOffset, int64(page.PageSize)); err != nil {
		return err
	}
	if err := seal.idx.pager.Write(recordPageID, recordImage); err != nil {
		return fmt.Errorf("write root-publication record: %w", err)
	}
	if err := durabilitycut.EmitRange(durabilitycut.AfterPublicationSealWrite, durabilitycut.ResourceSeal, runtime.db.dir, indexPath, recordOffset, int64(page.PageSize)); err != nil {
		return err
	}
	seal.materialized = true
	return nil
}

func (runtime *rootPublicationRuntimeV1) preparedSealFor(candidate *rootpublication.PreparedRootCandidate) (*rootPublicationSealV1, error) {
	if runtime == nil || candidate == nil {
		return nil, errors.New("missing root-publication candidate")
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.poison != nil {
		return nil, runtime.poison
	}
	seal := runtime.activeSeal
	if seal == nil || seal.latestSequence != candidate.Frontier().CommitSeq() || seal.groupLength != candidate.DurableRootGroup().Len() {
		return nil, errors.New("root-publication attempt has no exact prepared seal")
	}
	return seal, nil
}

// emitPrimaryAuthorityCutV6 labels the authority role on the actual three-page
// PRIMARY slot. The pinned identity is the SAME physical publication operand.
func (runtime *rootPublicationRuntimeV1) emitPrimaryAuthorityCutV6(seal *rootPublicationSealV1, point durabilitycut.Point) error {
	if !durabilitycut.Enabled() {
		return nil
	}
	return seal.primary.token.WithPinnedFile(func(file *os.File) error {
		return durabilitycut.EmitStableRange(point, durabilitycut.ResourceMeta, runtime.db.dir,
			filepath.Join(runtime.db.dir, primaryIndexFileName), file,
			int64(2+seal.target*3)*int64(page.PageSize), 3*int64(page.PageSize))
	})
}

// Publish performs only stable I/O and the post-I/O allocator/durable-state
// transition. No DB write, commit, root-build, or preparation lock is held
// across executeDurableRootStorageTransactionV1.
func (runtime *rootPublicationRuntimeV1) Publish(ctx context.Context, candidate *rootpublication.PreparedRootCandidate) rootpublication.PublishResult {
	if err := ctx.Err(); err != nil {
		return rootpublication.PublishResult{Outcome: rootpublication.PublishRetryableFailure, Err: err}
	}
	seal, err := runtime.preparedSealFor(candidate)
	if err != nil {
		return rootpublication.PublishResult{Outcome: rootpublication.PublishRetryableFailure, Err: err}
	}
	db := runtime.db
	metaPath := filepath.Join(db.dir, indexFileName)
	var installAuthority func() (bool, error)
	if seal.primary != nil && seal.primary.promotion != nil {
		installAuthority = func() (bool, error) {
			if e := runtime.emitPrimaryAuthorityCutV6(seal, durabilitycut.BeforeMetaWrite); e != nil {
				return false, e
			}
			if db.testFailWriteMeta.Load() {
				return false, errTestWriteMetaFailpoint
			}
			if e := ctx.Err(); e != nil {
				return false, e
			}
			// Installation begins here. The selected slot and both of its
			// physical closures remain pinned until this attempt completes.
			// Every later failure is ambiguous, including observation errors.
			if _, _, e := seal.idx.primary.Pager().StagePrimaryCapsuleV6(2+seal.target*3, seal.primary.promotion.Image, nil); e != nil {
				return true, e
			}
			if e := runtime.emitPrimaryAuthorityCutV6(seal, durabilitycut.AfterMetaWrite); e != nil {
				return true, e
			}
			if e := runtime.emitPrimaryAuthorityCutV6(seal, durabilitycut.BeforeMetaSync); e != nil {
				return true, e
			}
			if db.testFailSyncMeta.Load() {
				return true, errTestSyncMetaFailpoint
			}
			if e := ctx.Err(); e != nil {
				return true, e
			}
			// This fresh captured token has no pre-stage completion credit.
			// Its original all-dirty operation covers banks AND the capsule,
			// including mapped flushing where required, on the retained file.
			// Staging has released the pager lock before entering this call.
			if e := seal.primary.token.SyncThrough(); e != nil {
				return true, e
			}
			if e := seal.primary.token.Namespace().Stabilize(); e != nil {
				return true, e
			}
			if e := runtime.emitPrimaryAuthorityCutV6(seal, durabilitycut.AfterMetaSync); e != nil {
				return true, e
			}
			return true, nil
		}
	}
	mutated, err := executeDurableRootStorageTransactionV1(durableRootStorageTransactionV1{
		installAuthority:              installAuthority,
		resources:                     seal.resources,
		dependenciesCovered:           seal.dependenciesCovered || (!durabilitycut.Enabled() && seal.dependenciesPreSynced),
		singleBarrierSameRootFallback: seal.singleBarrierSameRootFallback && installAuthority == nil && !durabilitycut.Enabled(),
		syncPendingLeafLogDir:         db.syncPendingLeafLogDirIfNeeded,
		hintIndexWriteback: func() {
			if seal.token != nil {
				_ = seal.token.WithPinnedFile(func(file *os.File) error {
					hintStableFileWriteback(file)
					return nil
				})
			}
		},
		materialize: func() error { return runtime.materializeSeal(seal) },
		syncIndex: func() error {
			// V6 stages its opposite capsule before the sole PRIMARY fence.
			// Other PRIMARY formats retain the original pre-authority sync.
			if seal.primary != nil && seal.primary.promotion == nil {
				if e := seal.primary.token.SyncThrough(); e != nil {
					return e
				}
				if e := seal.primary.token.Namespace().Stabilize(); e != nil {
					return e
				}
			}
			if seal.primary != nil && seal.primary.dataParentCoverage.valid() {
				return nil
			}
			if e := seal.token.SyncThrough(); e != nil {
				return e
			}
			if seal.primary != nil {
				seal.primary.dataSynced = true
			}
			return nil
		},
		sink:   durablePagerSinkV1{pager: seal.idx.pager},
		target: seal.target,
		meta:   seal.meta,
		syncMeta: func() error {
			return seal.token.WithPinnedFile(func(file *os.File) error {
				return seal.idx.pager.SyncPagesWithStableFile(file, []uint64{seal.target})
			})
		},
		dir: db.dir, indexPath: metaPath,
		beforeMetaWrite: func() error {
			if db.testFailWriteMeta.Load() {
				return errTestWriteMetaFailpoint
			}
			return ctx.Err()
		},
		beforeMetaSync: func() error {
			if db.testFailSyncMeta.Load() {
				return errTestSyncMetaFailpoint
			}
			return ctx.Err()
		},
	})
	if err != nil {
		if mutated {
			runtime.failAmbiguousSeal(seal, err)
			return rootpublication.PublishResult{Outcome: rootpublication.PublishAmbiguous, Err: err}
		}
		return rootpublication.PublishResult{Outcome: rootpublication.PublishRetryableFailure, Err: err}
	}
	oldest, err := runtime.commitPublishedSeal(seal)
	if err != nil {
		runtime.failAmbiguousSeal(seal, err)
		return rootpublication.PublishResult{Outcome: rootpublication.PublishAmbiguous, Err: err}
	}
	runtime.db.notifySystemOpsSyncedThrough(seal.latestSequence)
	return rootpublication.PublishResult{
		Outcome: rootpublication.PublishSucceeded, DurableCommitSeq: seal.latestSequence,
		OldestRecoverableCommitSeq: oldest,
	}
}

func (runtime *rootPublicationRuntimeV1) commitPublishedSeal(seal *rootPublicationSealV1) (uint64, error) {
	if seal.primary != nil {
		return runtime.commitPrimarySealV5(seal)
	}
	db := runtime.db
	db.durablePublishMu.Lock()
	runtime.mu.Lock()
	if runtime.activeSeal != seal || runtime.poison != nil {
		runtime.mu.Unlock()
		db.durablePublishMu.Unlock()
		return 0, errors.New("root-publication seal lost exact attempt ownership")
	}
	if len(seal.prefix) == 0 || len(runtime.debt) < len(seal.prefix) || seal.prefix[len(seal.prefix)-1] != seal.prepared {
		runtime.mu.Unlock()
		db.durablePublishMu.Unlock()
		return 0, errors.New("published root seal has no exact allocator prefix")
	}
	for i, prepared := range seal.prefix {
		if runtime.debt[i] != prepared {
			runtime.mu.Unlock()
			db.durablePublishMu.Unlock()
			return 0, fmt.Errorf("published root seal allocator prefix diverged at member %d", i)
		}
	}
	current := durableRootRuntimeV1{
		meta: seal.meta, record: seal.record, manifest: seal.manifest.DiagnosticProjectionV1(), slot: seal.target,
		slotCommit: seal.base.slotCommit, slotResources: seal.base.slotResources,
		slotMeta: seal.base.slotMeta, slotRecord: seal.base.slotRecord, ambiguous: seal.base.ambiguous,
	}
	if seal.idx != nil && seal.token != nil {
		current.dataCompletion = primaryDataCompletionV6{
			pager:       seal.idx.pager,
			incarnation: seal.token.Generation(),
			identity:    seal.token.Identity(),
		}
	}
	current.slotCommit[seal.target] = seal.next.CommitSeq
	current.slotMeta[seal.target] = seal.meta
	current.slotRecord[seal.target] = seal.record
	previousResources := current.slotResources[seal.target]
	current.slotResources[seal.target] = seal.resources
	oldest, err := oldestRecoverableSlotCommitV1(current.slotCommit)
	if err != nil {
		runtime.mu.Unlock()
		db.durablePublishMu.Unlock()
		return 0, err
	}
	runtime.mu.Unlock()

	// Sample the post-publication reuse capability under durablePublishMu
	// without taking rootReuseMu.Lock(), keeping readers unblocked across seal
	// commit and allocator prefix publication.
	nextCapability, err := db.durableRootReuseCapabilityForPublishV1(current)
	if err != nil {
		db.durablePublishMu.Unlock()
		return 0, fmt.Errorf("derive post-publication reuse capability: %w", err)
	}
	// This is the final fallible transition. Validate every runtime invariant
	// above before consuming the allocator prefix so no error can leave the
	// allocator published while db.durableRoot still names the older slot.
	if err := seal.idx.allocator.PublishActivatedCOWPrefixV1(seal.prefix, nextCapability); err != nil {
		db.durablePublishMu.Unlock()
		return 0, fmt.Errorf("publish activated root COW prefix: %w", err)
	}
	runtime.mu.Lock()
	db.durableRoot = current
	db.metaPageID = seal.target
	seal.resources = nil
	clear(runtime.debt[:len(seal.prefix)])
	remainingDebt := copy(runtime.debt, runtime.debt[len(seal.prefix):])
	clear(runtime.debt[remainingDebt:])
	runtime.debt = runtime.debt[:remainingDebt]
	var retiredSeals []*rootPublicationSealV1
	keptSeals := runtime.seals[:0]
	for _, candidateSeal := range runtime.seals {
		if candidateSeal == seal || candidateSeal.latestSequence <= seal.latestSequence {
			retiredSeals = append(retiredSeals, candidateSeal)
			continue
		}
		keptSeals = append(keptSeals, candidateSeal)
	}
	clear(runtime.seals[len(keptSeals):])
	runtime.seals = keptSeals
	runtime.activeSeal = nil
	runtime.mu.Unlock()
	db.durablePublishMu.Unlock()

	var cleanupErr error
	for _, retired := range retiredSeals {
		if err := retired.release(); err != nil {
			db.retainOriginalCleanupError(err)
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	if err := previousResources.ReleaseWithError(); err != nil {
		db.retainOriginalCleanupError(err)
		cleanupErr = errors.Join(cleanupErr, err)
	}
	return oldest, cleanupErr
}

func (runtime *rootPublicationRuntimeV1) failAmbiguousSeal(seal *rootPublicationSealV1, cause error) {
	if runtime == nil || seal == nil {
		return
	}
	runtime.mu.Lock()
	if runtime.poison == nil {
		runtime.poison = errors.Join(cause, ErrRecoveryRequired)
	}
	poison := runtime.poison
	runtime.mu.Unlock()
	runtime.db.publicationPoisoned.Store(true)
	if seal.prepared != nil {
		_ = seal.idx.allocator.FailCOWCandidateV1(seal.prepared, poison)
	}
}

// A refused handoff still owns the SAME coordinator's original recovery
// arrays. Publish that runtime through its embedded physical-failure receipt
// before any caller can withdraw discovery or attempt containing refund.
func (runtime *rootPublicationRuntimeV1) retainFailedRecoveryHandoff(cause error) error {
	runtime.disposalMu.Lock()
	if !runtime.disposalAttempted {
		runtime.disposalAttempted = true
		runtime.disposalFailure.retainCause(0, cause)
		runtime.disposalErr = &runtime.disposalFailure
		if runtime.metadata != nil {
			runtime.metadata.CleanupFailed()
		}
	}
	err, db := runtime.disposalErr, runtime.db
	runtime.disposalMu.Unlock()
	db.retainOriginalCleanupError(err)
	return err
}

// The coordinator is stopped before terminal disposal. Physical callbacks do
// not call runtime.release; the private completion mutex serializes only this
// original outcome, outside runtime.mu and the DB publication locks.
func (runtime *rootPublicationRuntimeV1) release() error {
	if runtime == nil {
		return nil
	}
	runtime.disposalMu.Lock()
	if runtime.disposalAttempted {
		err := runtime.disposalErr
		runtime.disposalMu.Unlock()
		return err
	}
	runtime.disposalAttempted = true
	runtime.mu.Lock()
	// Withdraw borrowed aliases before releasing any supplying root/resource.
	runtime.primaryDataCertificateV6 = nil
	seals, visibleResources := runtime.seals, runtime.visibleResources
	runtime.mu.Unlock()
	var first error
	for _, seal := range seals {
		if err := seal.release(); err != nil && first == nil {
			first = err
		}
	}
	if first == nil {
		if err := visibleResources.ReleaseWithError(); err != nil {
			first = err
		}
	}
	var publicationCompletion rootpublication.StableResourceTokenReleaseCompletionV6
	if first == nil {
		publicationCompletion, first = runtime.coordinator.ReleasePhysicalMetadata()
	}
	if first != nil {
		runtime.disposalFailure.retainCause(0, first)
		runtime.disposalErr = &runtime.disposalFailure
		if runtime.metadata != nil {
			runtime.metadata.CleanupFailed()
		}
		err := runtime.disposalErr
		db := runtime.db
		runtime.disposalMu.Unlock()
		// Publish the SAME original graph before it leaves DB discovery.
		db.retainOriginalCleanupError(err)
		return err
	}
	runtime.mu.Lock()
	runtime.visibleResources = nil
	clear(runtime.seals)
	runtime.seals = nil
	runtime.activeSeal = nil
	clear(runtime.visibleMembers)
	runtime.visibleMembers = nil
	runtime.visibleHead = 0
	clear(runtime.debt)
	runtime.debt = nil
	runtime.primaryDataCertificateV6 = nil
	runtime.coordinator = nil
	runtime.mu.Unlock()
	owner, charge := runtime.metadata, runtime.metadataCharge
	idx, borrowed := runtime.idx, runtime.generationBorrowed
	runtime.metadata, runtime.metadataCharge = nil, 0
	runtime.idx, runtime.db, runtime.generationBorrowed = nil, nil, false
	runtime.disposalFailure.payload = nil
	var generationOwner *retainedalloc.Owner
	var generationCharge uint64
	var generationErr error
	if borrowed {
		generationOwner, generationCharge, generationErr = idx.releaseWrapperBorrowCompletionV6(nil, nil)
	}
	idx = nil
	runtime.disposalMu.Unlock()
	runtime = nil
	publicationCompletion.Complete()
	if owner != nil {
		owner.RemovePending(charge)
	}
	if generationCharge != 0 {
		generationOwner.RemovePending(generationCharge)
	}
	return generationErr
}

// visibleMember is a borrowed DB projection of the actual registered owner.
// runtime.mu protects map publication; callers already hold it where required.
func (runtime *rootPublicationRuntimeV1) visibleMember(sequence uint64) *rootPublicationVisibleMemberV1 {
	members := runtime.visibleMembers[runtime.visibleHead:]
	i := sort.Search(len(members), func(i int) bool { return members[i].sequence >= sequence })
	if i < len(members) && members[i].sequence == sequence {
		return members[i]
	}
	return nil
}
func (runtime *rootPublicationRuntimeV1) removeVisibleMember(sequence uint64) {
	members := runtime.visibleMembers[runtime.visibleHead:]
	i := sort.Search(len(members), func(i int) bool { return members[i].sequence >= sequence })
	if i == len(members) || members[i].sequence != sequence {
		return
	}
	i += runtime.visibleHead
	if i == runtime.visibleHead {
		runtime.visibleMembers[i] = nil
		runtime.visibleHead++
		if runtime.visibleHead == len(runtime.visibleMembers) {
			runtime.visibleMembers = runtime.visibleMembers[:0]
			runtime.visibleHead = 0
		} else if runtime.visibleHead >= 64 && runtime.visibleHead*2 >= len(runtime.visibleMembers) {
			remaining := copy(runtime.visibleMembers, runtime.visibleMembers[runtime.visibleHead:])
			clear(runtime.visibleMembers[remaining:])
			runtime.visibleMembers = runtime.visibleMembers[:remaining]
			runtime.visibleHead = 0
		}
		return
	}
	// A non-prefix terminal removal preserves sequence order without leaving
	// holes that could authorize a different transaction.
	copy(runtime.visibleMembers[i:], runtime.visibleMembers[i+1:])
	runtime.visibleMembers[len(runtime.visibleMembers)-1] = nil
	runtime.visibleMembers = runtime.visibleMembers[:len(runtime.visibleMembers)-1]
}

func (install *rootPublicationVisibleInstallV1) releaseReferenceCountEvidence() {
	if install.vlogRefCounts == nil {
		return
	}
	evidence := install.vlogRefCounts
	owner, charge := evidence.metadata, evidence.metadataCharge
	evidence.counts.close()
	evidence.rawCounts.close()
	*evidence = candidateValueLogRefCountsV1{}
	install.vlogRefCounts = nil
	if owner != nil {
		owner.RemovePending(charge)
	}
}
