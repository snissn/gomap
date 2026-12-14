package db

import (
	"context"
	"errors"
	"fmt"
	"github.com/snissn/gomap/TreeDB/internal/mvccadmission"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
	"io"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/freelist"
	"github.com/snissn/gomap/TreeDB/internal/adaptive"
	"github.com/snissn/gomap/TreeDB/internal/bulk"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/compression"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/keyupdate"
	"github.com/snissn/gomap/TreeDB/internal/lockfile"
	"github.com/snissn/gomap/TreeDB/internal/primaryarena"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/lifecycle"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/template"
	"github.com/snissn/gomap/TreeDB/tree"
	"github.com/snissn/gomap/TreeDB/zipper"
	"golang.org/x/sys/cpu"
)

const (
	MetaPage0ID = 0
	MetaPage1ID = 1
	KeepRecent  = 1

	defaultFlushApplyMinEntries = 4096
	defaultFlushApplyMinSpans   = 2
	defaultFlushApplyMinBytes   = 64 * 1024

	closeSnapshotDrainTimeout = 10 * time.Second
	closeSnapshotDrainSleep   = 500 * time.Microsecond

	snapshotAcquireShardCount = 64
	snapshotAcquireShardMask  = snapshotAcquireShardCount - 1
	snapshotRootTreeRetainMax = 16
)

type snapshotAcquireShardCounter struct {
	atomic.Int32               // phase 0 in-flight counter (embedded for compatibility)
	alt          atomic.Int32  // phase 1 in-flight counter
	epoch        atomic.Uint64 // per-shard snapshot acquire epoch (same cache line as phase counters)
	_            [112]byte     // pad to 128-byte cache line (covers 64B x86_64 and 128B arm64)
}

func (c *snapshotAcquireShardCounter) addPhase(phase uint32, delta int32) {
	if phase&1 == 0 {
		c.Add(delta)
	} else {
		c.alt.Add(delta)
	}
}

func (c *snapshotAcquireShardCounter) loadPhase(phase uint32) int32 {
	if phase&1 == 0 {
		return c.Load()
	}
	return c.alt.Load()
}

type paddedAtomicUint32 struct {
	atomic.Uint32
	_ [124]byte
}

type paddedAtomicUint64 struct {
	atomic.Uint64
	_ [120]byte
}

func normalizeFlushApplyConcurrency(workers int) int {
	return normalizeFlushApplyConcurrencyForGOMAXPROCS(workers, runtimeGOMAXPROCS())
}

type DBState struct {
	primaryRoot                *primaryStateRootV5
	CommitSeq                  uint64
	RootPageID                 uint64
	SystemRootPageID           uint64
	AppliedCommandLSN          uint64
	MaxEntryRevision           page.EntryRevision
	ValueLogSet                *valuelog.Set
	LeafGenerations            *leafGenerationView
	LeafGenerationStateVersion uint64
}

// StateToken is an allocation-free, immutable scalar view of one coherently
// published DB state. It intentionally excludes pointer-bearing state.
type StateToken struct {
	CommitSeq                  uint64
	RootPageID                 uint64
	SystemRootPageID           uint64
	AppliedCommandLSN          uint64
	MaxEntryRevision           page.EntryRevision
	LeafGenerationStateVersion uint64
}

// snapshotView is the coherent publication unit for snapshot acquisition.
// AcquireSnapshot reads this single pointer so index, state, value-log manager,
// and publication epoch always come from the same publish event.
type snapshotView struct {
	negativeFilter         *tree.NegativeFilter
	idx                    *indexGen
	state                  *DBState
	vlogManager            *valuelog.Manager
	systemRootPublishEpoch uint64
}

type DB struct {
	privateCOWOwner                   *transactionowner.Owner
	nativeSemanticActive              atomic.Bool
	bulkIngestActive                  atomic.Int32
	bulkIngestEndObserver             atomic.Pointer[func()]
	bgStorageMaintIdleWaiter          atomic.Pointer[func(context.Context) error]
	legacyCommandProducers            uint64 // commandWALRawBarrierMu
	semanticUnownedInFlight           uint64 // commandWALRawBarrierMu
	nativeSemanticBridge              NativeSemanticBridge
	nativeCommandWALCompletion        NativeCommandWALCompletionBridge
	acceptedPrefix                    atomic.Pointer[rootpublication.Coordinator] // immutable logical owner after private binding
	mvccAdmission                     mvccadmission.Authority
	valueLogManager                   *valuelog.Manager
	frameCipher                       *crypto.FrameCipher
	valueLogIdentityPins              *rootpublication.IdentityPinRegistry
	snapshotViewRO                    atomic.Pointer[snapshotView]
	_                                 [120]byte
	snapshotAcquirePhase              paddedAtomicUint32
	snapshotAcquireRO                 [snapshotAcquireShardCount]snapshotAcquireShardCounter
	snapshotAcquireEpoch              paddedAtomicUint64
	snapshotAcquirePhaseMu            sync.Mutex
	snapshotAcquirePhaseFloor         [2]atomic.Uint64
	snapshotAcquireZeroEpochValid     bool
	snapshotAcquireLastZeroEpoch      uint64
	flushReadContentionLastEpoch      atomic.Uint64
	flushReadContentionLastSampleNano atomic.Int64
	flushReadContentionUntilNano      atomic.Int64
	valueLogRefTracker                *valueLogRefTracker
	valueLogAppender                  atomic.Pointer[valueLogAppenderHolder]
	leafPageLog                       LeafPageLog
	leafPageLogVersion                uint64
	leafPageReadCache                 *leafPageReadCache
	leafGenerationManifest            *leafGenerationManifest
	leafPackFallbackSeqMu             sync.Mutex
	leafPackFallbackSeq               *leafLogSeqAllocator
	leafGenerationManifestStore       *leafGenerationManifestStore
	leafGenerationManifestDirty       atomic.Bool
	leafLogDirUnsyncedSeq             atomic.Uint64
	leafLogDirSyncedSeq               atomic.Uint64
	leafGenerationPendingMu           sync.Mutex
	leafGenerationPendingFileIDs      []uint32
	leafGenerationPendingSet          map[uint32]struct{}
	leafGenerationPendingCommitSeq    map[uint32]uint64
	leafSegmentObserverMu             sync.Mutex
	leafSegmentObserverActive         bool
	leafSegmentObserverIDs            []uint32
	lock                              *lockfile.Lock

	adaptive           *adaptive.Controller
	pruner             pruneWorker
	leafGenerationPins leafGenerationPinTracker
	// Test hooks used for exact compaction phase-boundary coordination.
	compactStorageBeforePhase           func(string)
	compactStorageAfterPhase            func(string)
	compactStorageVacuumIndexOnlineHook func(context.Context, bool) error
	// Test hook used to observe whether fenced value-log reclaim resolved
	// referenced segments through the tracker or the full-scan fallback.
	compactStorageFencedValueLogRefHook func(compactStorageFencedValueLogRefEvent)
	// Test hook used to invalidate a shared CompactStorage audit immediately
	// before its exact publication-basis revalidation.
	compactStorageAuditBeforeRevalidate func(attempt int)
	// Test hook used to advance protected-root providers at deterministic
	// capture boundaries.
	compactStorageAuditProtectedBasisHook func(stage string, attempt int)
	// Test hook used to invalidate a value-log GC recoverable-root capability
	// immediately before its destructive revalidation.
	testValueLogGCBeforeRevalidateHook func()

	postValueLogGCHookMu sync.Mutex
	postValueLogGCHook   func() error

	// idx is the current index generation (pager + MVCC lifecycle state).
	idx atomic.Pointer[indexGen]

	idxMu   sync.Mutex
	idxAll  map[uint64]*indexGen
	idxNext uint64

	snapPool         *SnapshotPool
	oneShotReadCache [dbOneShotReadCacheSlots]atomic.Pointer[oneShotRead]
	ghostManager     *indexGhostManager

	dir                     string
	commandWALDir           string
	columnAssetRootDir      string
	remoteColumnAssets      map[string]remoteColumnAssetEntry
	remoteColumnUnregisters []func() error
	chunkSize               int64
	preferAppendAlloc       bool
	freelistRegionPages     uint64
	freelistRegionRadius    int

	readOnly                       bool
	allowHybridRemoteReadWrite     bool
	resolvedProfile                DurabilityProfile
	deprecatedProfileAlias         DurabilityProfile
	durability                     DurabilityMode
	commandWAL                     bool
	commandWALStatsScan            bool
	walMaxSegmentBytes             int64
	commandWALSegmentTargetBytes   int64
	keepRecent                     uint64
	policy                         WritePolicy
	valueLogCompression            ValueLogCompressionMode
	valueLogAutoPolicy             ValueLogAutoPolicy
	valueLogBlockCodec             ValueLogBlockCodec
	allowOuterLeafZSTD             bool
	valueLogDictLookup             valuelog.DictLookup
	valueLogDictCurrentForClass    func(context.Context, string) (uint64, error)
	valueLogDictLeafPayloadMode    func(context.Context, uint64) (bool, bool, error)
	valueLogDictPut                func(context.Context, []byte) (uint64, error)
	valueLogDictSetCurrentForClass func(context.Context, string, uint64) error
	valueLogDictSetLeafPayloadMode func(context.Context, uint64, bool) error
	valueLogDictPublishRewriteLeaf func(context.Context, []byte, string, bool) (uint64, error)
	valueLogDictSampleCollector    atomic.Pointer[func([][]byte)]
	systemDictCache                sync.Map
	systemTemplateCache            sync.Map
	systemMetaSegIDCache           sync.Map
	systemMetaSegIDCacheCount      atomic.Int64
	recentSystemMetaMu             sync.Mutex
	recentPublishedDictIDs         []uint64
	recentPublishedTemplateIDs     []uint64
	defaultTemplateDecodeOpts      template.DecodeOptions
	systemVLogMu                   sync.Mutex
	systemVLogWriter               *valuelog.Writer
	systemVLogFileID               uint32
	systemVLogSeq                  uint32
	systemVLogNextRID              uint64
	systemRootMutationFenceMu      sync.RWMutex
	systemRootMutationFence        func() (func() error, error)
	systemMetaPublishMu            sync.RWMutex
	systemMetaCacheMu              sync.RWMutex
	systemMetaGCEpoch              atomic.Uint64
	stagedSystemOpsCount           atomic.Int32
	stagedSystemOpsInFlightCount   atomic.Int32
	stagedSystemSyncWaitersCount   atomic.Int32
	stagedSystemInFlightUnsynced   atomic.Int32
	stagedSystemDurableSeq         atomic.Uint64
	stagedSystemOpsMu              sync.Mutex
	stagedSystemOps                []stagedSystemOpBatch
	stagedSystemOpsInFlightSeq     uint64
	stagedSystemOpsInFlight        []inFlightStagedSystemOps
	stagedSystemSyncWaiters        []stagedSystemSyncWaiter
	valueLogDomainThresholds       []ValueLogDomainThreshold
	leafFillTargetPPM              uint32
	internalFillTargetPPM          uint32
	leafPrefixCompression          bool
	indexColumnarLeaves            bool
	indexPackedValuePtr            bool
	indexInternalBaseDelta         bool
	indexInternalPrefixCompression bool
	indexInternalCompactChildRefs  bool
	indexShortestSeparators        bool
	indexOuterLeavesInValueLog     bool
	indexSystemLeavesInPager       bool
	indexAdaptiveLeafEncoding      bool
	piggybackCompaction            bool
	maintenanceOpsPerCoalesce      int
	zipperParallelMergeSource      zipper.ParallelMergePressureSource

	mu                        sync.RWMutex
	writeMu                   sync.RWMutex
	teardownMu                sync.RWMutex // Pins Close-sensitive resources outside writeMu.
	commitMu                  sync.Mutex
	durablePublishMu          sync.Mutex
	rootPublication           *rootPublicationRuntimeV1
	rootPublicationFixedDelay time.Duration

	// Protected by durablePublishMu.
	ordinaryLeafManifestCache ordinaryLeafManifestCache
	inlineLeafManifest        *inlineLeafManifestPublication

	// rootReuseMu seals acquisition of a visible root generation while durable
	// publication converts retired COW pages into reusable pages. Existing
	// readers remain concurrent; only new generation captures wait for the
	// matching durable and visible root install.
	rootReuseMu sync.RWMutex
	// boundedSnapshotCaptureMu serializes AcquireSnapshotWithAllocationAdmission
	// against ordinary DATA root activations that bypass rootReuseMu.Lock(),
	// preserving view-revalidation stability without stalling ordinary readers.
	// Lock order: valueLogPublicationMu -> boundedSnapshotCaptureMu -> rootReuseMu -> db.mu.
	boundedSnapshotCaptureMu    sync.RWMutex
	boundedSnapshotCaptureCount atomic.Int32
	publishPrepareMu            sync.RWMutex
	// valueLogPublicationMu prevents snapshots and RefreshValueLogSet from
	// observing segments while maintenance is promoting/registering them before
	// the root/meta publication that makes them authoritative.
	valueLogPublicationMu           sync.RWMutex
	pendingValueLogAppendMu         sync.Mutex
	pendingValueLogAppendFileIDRefs map[uint32]int
	pendingValueLogAppendPtrRefs    map[page.ValuePtr]int
	updateLocks                     keyupdate.Locks
	maintenanceMu                   sync.Mutex
	stableIndexCaptures             atomic.Int64
	durableCandidateIndexCaptures   atomic.Int64
	combineMu                       sync.RWMutex
	combineReqCh                    chan *commitCombineReq
	combineStopCh                   chan struct{}
	combineDoneCh                   chan struct{}
	vacuumInProgress                atomic.Bool
	// initializedThisOpen distinguishes a new index from a recovered index
	// with an unusable alternate slot. Immutable after Open.
	initializedThisOpen bool
	// vacuumCutoverInProgress is narrower than vacuumInProgress: online vacuum
	// keeps accepting ordinary durable publications while it builds the
	// replacement, then raises this gate only while it seals and installs the
	// replacement namespace.
	vacuumCutoverInProgress atomic.Bool
	// vacuumCutoverGateMu protects the completion channel for the narrow online
	// vacuum cutover. A writer that acquires writeMu while the replacement pager
	// is being synced drops writeMu, waits for this channel, then retries
	// admission. That lets the cutover perform dependency/index/meta sync with no
	// DB write lock held without exposing an old-generation mutation window.
	vacuumCutoverGateMu    sync.Mutex
	vacuumCutoverDone      chan struct{}
	vacuum                 vacuumRecorder
	systemRootPublishEpoch atomic.Uint64
	vacuumOnlineAttemptID  atomic.Uint64
	vacuumOnlineLast       atomic.Pointer[VacuumOnlineStats]
	vacuumOnlinePhase      atomic.Value // string
	// Package-private deterministic hooks for online-vacuum concurrency tests.
	vacuumCollectionClonePageHook    func(vacuumCollectionClonePhase, uint64)
	vacuumSystemTreePageHook         func(uint64)
	vacuumBeforeCutoverHook          func(int)
	vacuumAfterCutoverLockHook       func()
	vacuumBeforeMaintenanceHook      func()
	vacuumBeforeRecorderFenceHook    func()
	vacuumPagerSyncHook              func(vacuumPagerSyncPhase)
	vacuumPreflushHook               func() error
	vacuumLateCatchupHook            func(points, ranges int)
	vacuumReplacementRuntimeHook     func(*rootPublicationRuntimeV1) error
	vacuumOldRootPublicationStopHook func() error
	vacuumAfterSwapPublishHook       func(VacuumOnlineStats)
	meta                             page.MetaPageBody
	metaPageID                       uint64
	durableRoot                      durableRootRuntimeV1
	entryRevisionFloor               atomic.Uint64
	commandJournal                   *commitlog.CommandJournal
	commandJournalPool               *commitlog.CommandJournalPool
	commandWALPoolBarrierMu          sync.Mutex
	commandWALPoolBarrierLSNs        map[uint64]struct{}
	conditionalActiveTxnCount        atomic.Int64
	conditionalOracle                conditionalConflictOracle

	state atomic.Pointer[DBState]

	// readRetryRefresh* deduplicates read-triggered value-log refreshes
	// (ErrFileNotFound retry path) so concurrent readers share one refresh scan.
	readRetryRefreshMu            sync.Mutex
	readRetryRefreshInFlight      bool
	readRetryRefreshDone          chan struct{}
	readRetryRefreshErr           error
	readRetryRefreshEpoch         atomic.Uint64
	readRetryRefreshLeaderCount   atomic.Uint64
	readRetryRefreshFollowerCount atomic.Uint64
	readRetryRefreshSkippedEpoch  atomic.Uint64

	notifyError   func(error)
	bgErrMu       sync.Mutex
	bgErr         error
	bgErrRevision uint64 // original graph publication revision; protected by bgErrMu
	closeHooksMu  sync.Mutex
	// closeHooksBefore run before ordinary closeHooks. Use this for hooks that
	// must drain buffered writes before lower-level resource cleanup hooks run.
	closeHooksBefore []func() error
	closeHooks       []func() error

	storageMaintenanceHooksMu    sync.Mutex
	storageMaintenanceHooks      []storageMaintenanceHookEntry
	storageMaintenanceCoordHooks []storageMaintenanceCoordHookEntry
	storageMaintenanceCoordEpoch atomic.Uint64
	nextStorageMaintenanceHookID uint64
	publishedWriteBytes          atomic.Uint64
	lastPublishedDepBytes        atomic.Uint64
	writeVolumeObserver          atomic.Pointer[func(int64)]
	statsProvidersMu             sync.Mutex
	statsProviders               []statsProviderEntry
	nextStatsProviderID          uint64
	// closeHooksClosed is set when close hook draining begins. Close hooks run
	// while writes are still available, so registrations after that point would
	// otherwise be silently lost.
	closeHooksClosed bool
	// closeHooksRunning is protected by closeHooksMu. A reentrant Close from a
	// user callback is folded into the active outer close operation.
	closeHooksRunning bool
	// closeHooksOwner identifies the goroutine executing user callbacks. It is
	// non-zero only while closeHooksRunning is true.
	closeHooksOwner          uint64
	closeHooksCloseRequested bool
	closeHooksErr            error
	// closeHooksWaitHook is a deterministic test seam for the concurrent waiter.
	closeHooksWaitHook      func()
	closeHooksWG            sync.WaitGroup
	closeTeardownOnce       sync.Once
	closeTeardownErr        error
	closeTeardownCleanupErr error
	closeTeardownCompleted  bool

	ownedFinishGuardV6 *OwnedCallbackCloseGuard

	internalTeardownHooksMu     sync.Mutex
	internalTeardownHooks       []func() error
	internalTeardownHooksClosed bool
	// captureTeardownHooks are registered by producers while they hold a
	// teardownMu read lease. Close drains them only after acquiring teardownMu
	// exclusively, so a recovery callback cannot race its admitted producer.
	captureTeardownHooksMu     sync.Mutex
	captureTeardownHooks       []captureTeardownHook
	captureTeardownHooksClosed bool
	captureTeardownHooksOwner  *retainedalloc.Owner
	captureTeardownHooksCharge uint64
	captureTeardownFailure     captureTeardownFailure
	captureTeardownErrorCharge uint64

	leafGenerationLiveStatsMu                 sync.RWMutex
	leafGenerationLiveStatsCache              leafGenerationLiveStatsCache
	leafGenerationSubtreeStatsMu              sync.RWMutex
	leafGenerationSubtreeStatsByPage          map[uint64]leafGenerationSubtreeStats
	leafGenerationRecordLengthMu              sync.RWMutex
	leafGenerationRecordLengthByFile          map[uint32]*leafGenerationRecordLengthIndex
	leafGenerationDeferredRecordLengthFileIDs map[uint32]struct{}
	leafGenerationStateVersion                uint64

	rewritePlanLiveBytesMu    sync.RWMutex
	rewritePlanLiveBytesCache valueLogRewriteLiveBytesCache

	// Stage-5 publish watermark metrics (backend commit publish path).
	publishWatermarkWaitTotalNs    atomic.Uint64
	publishWatermarkHoldTotalNs    atomic.Uint64
	publishWatermarkLatencySamples atomic.Uint64
	publishWatermarkLatencyMaxNs   atomic.Uint64
	publishWatermarkLatencyBuckets [publishWatermarkLatencyBucketCount]atomic.Uint64

	// Ordered-root delta groups are the collection multi-root publish hot path.
	orderedRootDeltaGroupCalls                                  atomic.Uint64
	orderedRootDeltaGroupErrors                                 atomic.Uint64
	orderedRootDeltaGroupRoots                                  atomic.Uint64
	orderedRootDeltaGroupWaitTotalNs                            atomic.Uint64
	orderedRootDeltaGroupHoldTotalNs                            atomic.Uint64
	orderedRootDeltaGroupLatencyMaxNs                           atomic.Uint64
	orderedRootDeltaGroupLatencyBuckets                         [publishWatermarkLatencyBucketCount]atomic.Uint64
	orderedRootDeltaGroupPreflightNs                            atomic.Uint64
	orderedRootDeltaGroupRootApplyNs                            atomic.Uint64
	orderedRootDeltaGroupRootApplyCalls                         atomic.Uint64
	orderedRootDeltaGroupRootApplyParallelGroups                atomic.Uint64
	orderedRootDeltaGroupRootApplyParallelRoots                 atomic.Uint64
	orderedRootDeltaGroupRootApplyOps                           atomic.Uint64
	orderedRootDeltaGroupRootApplyNodeLoads                     atomic.Uint64
	orderedRootDeltaGroupRootApplyPagerNodeLoads                atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogNodeLoads              atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogCacheHits              atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogReaderCalls            atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogViewReads              atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogScratchReads           atomic.Uint64
	orderedRootDeltaGroupRootApplyPagerNodeBytesRead            atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogNodeBytesRead          atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogRecordHintBytesRead    atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafMerges                    atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalMerges                atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalParallelMerges        atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalParallelChildren      atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalParallelWorkers       atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalParallelOps           atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafPagesWritten              atomic.Uint64
	orderedRootDeltaGroupRootApplyPagerLeafPagesWritten         atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogPagesWritten           atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafPageBytesWritten          atomic.Uint64
	orderedRootDeltaGroupRootApplyPagerLeafPageBytesWritten     atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogPageBytesWritten       atomic.Uint64
	orderedRootDeltaGroupRootApplyLeafLogRecordHintBytesWritten atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalPagesWritten          atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalPageBytesWritten      atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalChildRefs             atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalPageChildRefs         atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalLeafLogRefs           atomic.Uint64
	orderedRootDeltaGroupRootApplyInternalLeafLogRefCopies      atomic.Uint64
	orderedRootDeltaGroupRootApplyRootSplitLevels               atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareNs             atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareCalls          atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareErrors         atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareValidationFail atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareRequested      atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareRequestedMax   atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareSpans          atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareSpanOps        atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareSpanBytes      atomic.Uint64
	orderedRootDeltaGroupRootApplyReadOnlyPrepareWorkerRanges   atomic.Uint64
	orderedRootDeltaGroupSystemBuildNs                          atomic.Uint64
	orderedRootDeltaGroupSystemApplyNs                          atomic.Uint64
	orderedRootDeltaGroupSystemApplyCalls                       atomic.Uint64
	orderedRootDeltaGroupSystemApplyOps                         atomic.Uint64
	orderedRootDeltaGroupSystemApplyNodeLoads                   atomic.Uint64
	orderedRootDeltaGroupPublishPrepareNs                       atomic.Uint64
	orderedRootDeltaGroupPublishPrepareCalls                    atomic.Uint64
	orderedRootDeltaGroupPublishPrepareErrors                   atomic.Uint64
	orderedRootDeltaGroupFinalizeNs                             atomic.Uint64
	orderedRootDeltaGroupFinalizeCalls                          atomic.Uint64
	logicalOrderedRootObserverMu                                sync.Mutex
	logicalOrderedRootObserverID                                uint64
	logicalOrderedRootObserver                                  func()
	foregroundReadObserverMu                                    sync.Mutex
	foregroundReadObserverID                                    uint64
	foregroundReadObserver                                      atomic.Pointer[foregroundReadObserver]
	orderedRootSpanNativeCandidateOps                           atomic.Uint64
	orderedRootSpanNativeCandidateSpans                         atomic.Uint64
	orderedRootSpanNativeEligibleOps                            atomic.Uint64
	orderedRootSpanNativeEligibleSpans                          atomic.Uint64
	orderedRootSpanNativeUsedOps                                atomic.Uint64
	orderedRootSpanNativeUsedSpans                              atomic.Uint64
	orderedRootSpanNativeIneligibleOps                          atomic.Uint64
	orderedRootSpanNativeIneligibleSpans                        atomic.Uint64
	orderedRootSpanNativeFallbacks                              atomic.Uint64
	orderedRootSpanNativeFallbackReasonCounts                   [FlushSpanRunFallbackReasonCount]atomic.Uint64
	orderedRootSpanNativeFallbackOps                            [FlushSpanRunFallbackReasonCount]atomic.Uint64
	orderedRootSpanNativeFallbackSpans                          [FlushSpanRunFallbackReasonCount]atomic.Uint64
	orderedRootSpanNativeRouteCounters                          [orderedRootSpanNativeRouteCount]orderedRootSpanNativeRouteCounters
	rawSpanNativeCandidateOps                                   atomic.Uint64
	rawSpanNativeCandidateSpans                                 atomic.Uint64
	rawSpanNativeEligibleOps                                    atomic.Uint64
	rawSpanNativeEligibleSpans                                  atomic.Uint64
	rawSpanNativeUsedOps                                        atomic.Uint64
	rawSpanNativeUsedSpans                                      atomic.Uint64
	rawSpanNativeIneligibleOps                                  atomic.Uint64
	rawSpanNativeIneligibleSpans                                atomic.Uint64
	rawSpanNativeFallbacks                                      atomic.Uint64
	rawSpanNativeFallbackReasonCounts                           [FlushSpanRunFallbackReasonCount]atomic.Uint64
	rawSpanNativeFallbackOps                                    [FlushSpanRunFallbackReasonCount]atomic.Uint64
	rawSpanNativeFallbackSpans                                  [FlushSpanRunFallbackReasonCount]atomic.Uint64
	rawSpanNativeRouteCounters                                  [rawSpanNativeRouteCount]rawSpanNativeRouteCounters

	// Cached-flush/root-apply M0 counters. These are coarse per-apply counters
	// used by benchmark artifacts; avoid per-node timing in zipper recursion.
	flushApplyCalls                               atomic.Uint64
	flushApplyErrors                              atomic.Uint64
	flushApplyOps                                 atomic.Uint64
	flushApplyNs                                  atomic.Uint64
	flushApplyOldNodeLoads                        atomic.Uint64
	flushApplyOldPagerNodeLoads                   atomic.Uint64
	flushApplyOldLeafLogNodeLoads                 atomic.Uint64
	flushApplyOldLeafLogCacheHits                 atomic.Uint64
	flushApplyOldLeafLogReaderCalls               atomic.Uint64
	flushApplyOldLeafLogViewReads                 atomic.Uint64
	flushApplyOldLeafLogScratchReads              atomic.Uint64
	flushApplyOldPagerNodeBytesRead               atomic.Uint64
	flushApplyOldLeafLogNodeBytesRead             atomic.Uint64
	flushApplyOldLeafLogRecordHintBytesRead       atomic.Uint64
	flushApplyLeafMerges                          atomic.Uint64
	flushApplyInternalMerges                      atomic.Uint64
	flushApplyInternalParallelMerges              atomic.Uint64
	flushApplyInternalParallelChildren            atomic.Uint64
	flushApplyInternalParallelWorkers             atomic.Uint64
	flushApplyInternalParallelOps                 atomic.Uint64
	flushApplyLeafPagesWritten                    atomic.Uint64
	flushApplyPagerLeafPagesWritten               atomic.Uint64
	flushApplyLeafLogPagesWritten                 atomic.Uint64
	flushApplyLeafPageBytesWritten                atomic.Uint64
	flushApplyPagerLeafPageBytesWritten           atomic.Uint64
	flushApplyLeafLogPageBytesWritten             atomic.Uint64
	flushApplyLeafLogRecordHintBytesWritten       atomic.Uint64
	flushApplyPreparedOutputLeafLogPagesPrepared  atomic.Uint64
	flushApplyPreparedOutputLeafLogBytesPrepared  atomic.Uint64
	flushApplyPreparedOutputLeafLogPagesInstalled atomic.Uint64
	flushApplyPreparedOutputLeafLogBytesInstalled atomic.Uint64
	flushApplyPreparedOutputLeafLogPagesAbandoned atomic.Uint64
	flushApplyPreparedOutputLeafLogBytesAbandoned atomic.Uint64
	flushApplyPreparedOutputRetiredPagesPrepared  atomic.Uint64
	flushApplyPreparedOutputRetiredPagesInstalled atomic.Uint64
	flushApplyPreparedOutputRetiredPagesAbandoned atomic.Uint64
	flushApplyInternalPagesWritten                atomic.Uint64
	flushApplyInternalPageBytesWritten            atomic.Uint64
	flushApplyInternalChildRefs                   atomic.Uint64
	flushApplyRootSplitLevels                     atomic.Uint64
	flushApplyRootReduceNs                        atomic.Uint64
	flushApplyReadOnlyPrepareCalls                atomic.Uint64
	flushApplyReadOnlyPrepareErrors               atomic.Uint64
	flushApplyReadOnlyPrepareValidationFail       atomic.Uint64
	flushApplyReadOnlyPrepareNs                   atomic.Uint64
	flushApplyReadOnlyPrepareRequested            atomic.Uint64
	flushApplyReadOnlyPrepareRequestedMax         atomic.Uint64
	flushApplyReadOnlyPrepareSpans                atomic.Uint64
	flushApplyReadOnlyPrepareSpansMax             atomic.Uint64
	flushApplyReadOnlyPrepareSpanOps              atomic.Uint64
	flushApplyReadOnlyPrepareSpanOpsMax           atomic.Uint64
	flushApplyReadOnlyPrepareSpanBytes            atomic.Uint64
	flushApplyReadOnlyPrepareSpanBytesMax         atomic.Uint64
	flushApplyReadOnlyPrepareSingleOpSpans        atomic.Uint64
	flushApplyReadOnlyPrepareSingleOpSpansMax     atomic.Uint64
	flushApplyReadOnlyPrepareWorkerRanges         atomic.Uint64
	flushApplyReadOnlyPrepareWorkerRangesMax      atomic.Uint64
	flushApplySpanNativeCandidateOps              atomic.Uint64
	flushApplySpanNativeCandidateSpans            atomic.Uint64
	flushApplySpanNativeEligibleOps               atomic.Uint64
	flushApplySpanNativeEligibleSpans             atomic.Uint64
	flushApplySpanNativeUsedOps                   atomic.Uint64
	flushApplySpanNativeUsedSpans                 atomic.Uint64
	flushApplySpanNativeIneligibleOps             atomic.Uint64
	flushApplySpanNativeIneligibleSpans           atomic.Uint64
	flushApplySpanNativeFallbacks                 atomic.Uint64
	flushApplySpanNativeFallbackOps               [FlushSpanRunFallbackReasonCount]atomic.Uint64
	flushApplySpanNativeFallbackSpans             [FlushSpanRunFallbackReasonCount]atomic.Uint64
	flushApplyCommitWaitNs                        atomic.Uint64
	flushApplyPublishPrepareCalls                 atomic.Uint64
	flushApplyPublishPrepareErrors                atomic.Uint64
	flushApplyPublishPrepareNs                    atomic.Uint64
	flushApplyPublishFinalInstallCalls            atomic.Uint64
	flushApplyPublishFinalInstallNs               atomic.Uint64
	flushApplyGuardedPublishCalls                 atomic.Uint64
	flushApplyGuardedPublishNs                    atomic.Uint64
	flushApplyLeafLogOutputReservationWaitNs      atomic.Uint64
	flushApplyLeafLogOutputAppendWaitNs           atomic.Uint64
	flushApplyLeafLogOutputAppendCalls            atomic.Uint64
	flushApplyLeafLogOutputAppendPages            atomic.Uint64
	flushApplyLeafLogOutputLaneTasks              [adaptive.ZipperLeafLogOutputLaneStatsMax + 1]atomic.Uint64
	flushApplyLeafLogOutputLaneTaskOverflow       atomic.Uint64
	flushApplySpanNativeWorkerBusyNs              atomic.Uint64
	flushApplySpanNativeWorkerIdleNs              atomic.Uint64
	flushApplySpanNativeWorkerWaitNs              atomic.Uint64
	flushApplySpanNativeReadyTasks                atomic.Uint64
	flushApplySpanNativeDispatchedTasks           atomic.Uint64
	flushApplySpanNativeCompletedTasks            atomic.Uint64
	flushApplySpanNativeQueueDepthMax             atomic.Uint64
	flushApplySpanNativeScheduledWorkers          atomic.Uint64
	flushApplySpanNativeScheduledWorkersMax       atomic.Uint64
	flushApplySpanNativeTaskSpansTotal            atomic.Uint64
	flushApplySpanNativeTaskSpansMin              atomic.Uint64
	flushApplySpanNativeTaskSpansMax              atomic.Uint64
	flushApplySpanNativeTaskOpsTotal              atomic.Uint64
	flushApplySpanNativeTaskOpsMin                atomic.Uint64
	flushApplySpanNativeTaskOpsMax                atomic.Uint64
	flushApplySpanNativeTaskBytesTotal            atomic.Uint64
	flushApplySpanNativeTaskBytesMin              atomic.Uint64
	flushApplySpanNativeTaskBytesMax              atomic.Uint64
	flushApplySpanNativeSingleSpanTasks           atomic.Uint64
	flushApplyRetries                             atomic.Uint64
	flushApplyMismatches                          atomic.Uint64

	flushApplySpanNativeReducerValidationGuard      atomic.Bool
	flushApplySpanNativeReducerValidationGuardTrips atomic.Uint64

	flushAdmission FlushAdmissionDecision

	flushApplyConcurrency int
	flushApplyMinEntries  int
	flushApplyMinSpans    int
	flushApplyMinBytes    int
	flushApplySpanNative  bool
	flushApplyWorkerPool  *zipper.ApplyWorkerPool

	flushApplyReadOnlyPrepareMu   sync.Mutex
	flushApplyReadOnlyPrepareFree []*flushApplyReadOnlyPrepareBuffer

	// R4 warm-publish counters. Warm native apply is used for bounded deltas;
	// larger or ineligible deltas record an explicit rebuild fallback selection.
	systemRootWarmPublishAttempts         atomic.Uint64
	systemRootWarmNativeApplyAttempts     atomic.Uint64
	systemRootWarmPublishRebuildFallbacks atomic.Uint64
	systemRootWarmPreservedPages          atomic.Uint64
	systemRootWarmRewrittenPages          atomic.Uint64

	rootProbeKeyFallbackCalls    atomic.Uint64
	rootProbeKeyFallbackItems    atomic.Uint64
	rootProbePrefixFallbackCalls atomic.Uint64
	rootProbePrefixFallbackItems atomic.Uint64

	// testFailFinalizeCommit forces finalizeCommitLocked to fail before writing
	// the next meta page. Used by crash-safety tests.
	testFailFinalizeCommit        atomic.Bool
	testBatchCreateHook           func()
	testOrderedRootPublishHook    func(baseRoot uint64)
	testValueLogStateCapturedHook func(string, *valuelog.Set, uint64)
	testSystemRootWarmMaxDeltaOps int
	// testFailWriteMeta forces writeMeta to fail before mutating the target meta
	// page so tests can exercise pre-publish cleanup paths.
	testFailWriteMeta atomic.Bool
	// testFailSyncMeta fails after the alternate meta page has been written but
	// before its durability outcome is known.
	testFailSyncMeta atomic.Bool
	// testFailDurableRootVisibleInstall fails after the alternate meta page is
	// durably selected but before the matching in-memory state is installed.
	// The writable handle must poison because recovery now owns reconciliation.
	testFailDurableRootVisibleInstall atomic.Bool
	// testFailDurableRootAfterCOWPrepare fails after allocator preparation but
	// before the DB candidate owns that prepared state. Preparation must abort
	// atomically so a later publication cannot inherit stale retirements.
	testFailDurableRootAfterCOWPrepare             atomic.Bool
	testFailCommandWALFlush                        atomic.Bool
	testAfterOptimisticBaseCaptureHook             func()
	testAfterOptimisticApplyHook                   func()
	testWhileOptimisticPublishPrepareUnlockedHook  func()
	testAfterOptimisticPublishPrepareHook          func()
	testCommandWALAfterBuilderAcquireHook          func()
	testCommandWALBeforeDurablePublishLockHook     func()
	testCommandWALCleanupHooks                     *commandWALCleanupTestHooks
	testBeforeFinalizeCommitHook                   func()
	testAfterFinalizeRootSerializationReleaseHook  func()
	testDurableRootCandidatePreparedHook           func()
	testAfterDurableRootVisibleInstallHook         func()
	testBuildGroupAfterRuntimeCaptureHook          func()
	testBeforeAcceptedRootPublicationWaitHook      func(rootpublication.PhysicalSealReceipt)
	testRootPublicationDependencyBytes             atomic.Uint64
	testScanCandidateExternalReferencesHook        func()
	testCheckpointAfterPoisonPreflightHook         func()
	testConditionalReadOnlyAfterClosePreflight     func()
	testOrderedRootBatchAfterClosePreflightHook    func()
	testStorageMaintenanceBeforeLockHook           func(string)
	testStorageMaintenanceAfterLockHook            func(string) error
	testCompactStorageRemoveValueLogSegmentHook    func(uint32) (bool, error)
	testCommandWALRecoveryFailAfterLSN             atomic.Uint64
	testCommandWALRecoveryFailBeforeDependencySync atomic.Bool
	commandWALReplayNativeCollectionLayout         bool
	commandWALReplayLSN                            atomic.Uint64
	commandWALReplayToken                          atomic.Uint64
	commandWALReplayTokenSeq                       atomic.Uint64
	commandWALReplayFinalizersMu                   sync.Mutex
	commandWALReplayFinalizers                     []func() error
	// commandWALFlushPoisoned is intentionally cleared only by closing and
	// reopening the DB. After an append reached the journal but flush/sync or
	// root publication failed, continuing on the same handle could create an
	// unrecoverable LSN gap.
	commandWALFlushPoisoned    atomic.Bool
	commandWALDurableLSN       atomic.Uint64
	commandWALDurableMarkerLSN atomic.Uint64 // Emitted durable class, distinct from physically certified prefix.
	// commandWALSessionAppliedLSN is the durable-root applied frontier used to
	// seed this journal owner's LSN sequence. When recovery classified a lower
	// physical durable-WAL frontier, checkpoint must not bridge that pre-session
	// gap merely by syncing an empty or newly-created successor segment.
	commandWALSessionAppliedLSN uint64
	commandWALDebt              CommandWALDependencyDebt
	commandWALAfterAppendHook   func(uint64, []*commitlog.CommandJournalStableRotation) error
	// publicationPoisoned is set after an outcome-ambiguous root/meta publish or
	// after bounded pre-meta retry exhaustion leaves a prepared COW candidate.
	// It is intentionally cleared only by close/reopen.
	publicationPoisoned atomic.Bool

	durableRootManifestBuildCount      atomic.Uint64
	durableRootManifestBuildNs         atomic.Uint64
	durableRootManifestEntriesSeen     atomic.Uint64
	durableRootManifestEntriesEncoded  atomic.Uint64
	durableRootManifestBytesEncoded    atomic.Uint64
	durableRootDirectoryBytesEncoded   atomic.Uint64
	durableRootDirectoryRecordsEncoded atomic.Uint64
	durableRootDirectoryPagesWritten   atomic.Uint64

	dependencyDirectoryRequiredFeature bool

	commandWALStatsMu                  sync.Mutex
	commandWALRequiredFeature          bool
	commandWALRequiredErr              string
	commandWALStatsAppliedLSN          uint64
	commandWALStatsSummary             commandWALStatsSummary
	commandWALStatsOK                  bool
	commandWALLiveAccepted             atomic.Uint64
	commandWALLiveAcceptedMax          atomic.Uint64
	commandWALLiveCovered              atomic.Uint64
	commandWALLiveCoveredMax           atomic.Uint64
	commandWALAppendCount              atomic.Uint64
	commandWALAppendNs                 atomic.Uint64
	commandWALAppendPointCount         atomic.Uint64
	commandWALAppendPointNs            atomic.Uint64
	commandWALAppendPayloadCount       atomic.Uint64
	commandWALAppendPayloadNs          atomic.Uint64
	commandWALAppendEntryScanCount     atomic.Uint64
	commandWALAppendEntryScanNs        atomic.Uint64
	commandWALAppendIntentCount        atomic.Uint64
	commandWALAppendIntentNs           atomic.Uint64
	commandWALFlushCount               atomic.Uint64
	commandWALFlushNs                  atomic.Uint64
	commandWALSyncCount                atomic.Uint64
	commandWALSyncNs                   atomic.Uint64
	commandWALFlushPathCount           [commandWALStatsPathCount]atomic.Uint64
	commandWALFlushPathNs              [commandWALStatsPathCount]atomic.Uint64
	commandWALSyncPathCount            [commandWALStatsPathCount]atomic.Uint64
	commandWALSyncPathNs               [commandWALStatsPathCount]atomic.Uint64
	commandWALCleanupScans             atomic.Uint64
	commandWALCleanupScanNs            atomic.Uint64
	commandWALCleanupScanBytes         atomic.Uint64
	commandWALCleanupScanFrames        atomic.Uint64
	commandWALCleanupCachedSummaryHits atomic.Uint64
	commandWALCleanupProofs            atomic.Uint64
	commandWALCleanupProofNs           atomic.Uint64
	commandWALCleanupNs                atomic.Uint64
	commandWALCleanupCovered           atomic.Uint64
	commandWALCleanupCoveredBytes      atomic.Uint64
	commandWALCleanupRetained          atomic.Uint64
	commandWALCleanupRetainedBytes     atomic.Uint64
	commandWALCleanupRetainedActive    atomic.Uint64
	commandWALCleanupRetainedUncover   atomic.Uint64
	commandWALCleanupRetainedPinned    atomic.Uint64
	commandWALCleanupRetainedError     atomic.Uint64
	commandWALCleanupRetries           atomic.Uint64
	commandWALCleanupNamespaceSyncs    atomic.Uint64
	commandWALCleanupNamespaceErrors   atomic.Uint64
	commandWALCleanupProofFrontier     atomic.Uint64
	commandWALCleanupProofDurableLSN   atomic.Uint64
	commandWALCleanupSelectedRoot      atomic.Uint64
	commandWALCleanupOlderRoot         atomic.Uint64
	commandWALCleanupCaptureEpoch      atomic.Uint64
	commandWALCleanupNamespaceGen      atomic.Uint64
	commandWALCleanupOldestPinnedLSN   atomic.Uint64
	commandWALCleanupNamespaceDirty    atomic.Bool
	commandWALCleanupUnlinkedPending   atomic.Uint64
	commandWALCleanupBytesPending      atomic.Uint64
	commandWALCleanupMu                sync.Mutex
	commandWALCleanupRemoved           atomic.Uint64
	commandWALCleanupBytes             atomic.Uint64
	commandWALClosedBytes              atomic.Int64
	conditionalTxnStarted              atomic.Uint64
	conditionalTxnClosed               atomic.Uint64
	conditionalTxnCommitAttempts       atomic.Uint64
	conditionalTxnCommits              atomic.Uint64
	conditionalTxnConflicts            atomic.Uint64
	conditionalTxnReadSetSamples       atomic.Uint64
	conditionalTxnReadSetEntries       atomic.Uint64
	conditionalTxnReadSetMax           atomic.Uint64
	conditionalTxnCommandWALPayloads   atomic.Uint64
	conditionalOracleRecordedPoints    atomic.Uint64
	conditionalOracleRecordedRanges    atomic.Uint64
	conditionalOracleRootMarkers       atomic.Uint64
	conditionalOraclePrunes            atomic.Uint64
	conditionalOraclePrunedPoints      atomic.Uint64
	conditionalOraclePrunedRanges      atomic.Uint64
	commandWALRawPublishMu             sync.RWMutex
	// commandWALRawAdmissionMu keeps expensive prepared publishers outside the
	// raw-publish critical section. A quiescent boundary takes it exclusively
	// before raw; a prepared publisher must use TryLockCommandWALPreparedPublish
	// immediately before its short atomic publish.
	commandWALRawAdmissionMu   sync.RWMutex
	commandWALRawBarrierMu     sync.Mutex
	commandWALRawBarrierNextID uint64
	commandWALRawBarriers      []*commandWALRawBarrier

	// Cache-line-isolated count of registered raw-publish barriers so the
	// uncontended point-write fast path skips commandWALRawBarrierMu when 0.
	_                         cpu.CacheLinePad
	commandWALRawBarrierCount atomic.Int32
	_                         cpu.CacheLinePad

	closing                    atomic.Bool
	collectionRelocationMu     sync.Mutex
	collectionRelocationID     uint64
	collectionRelocation       CollectionRootRelocationPrepare
	physicalRootRewritesActive atomic.Bool
	physicalRootRewritesMu     sync.RWMutex
	physicalRootRewritesPager  *pager.Pager
	physicalRootRewrites       map[uint64]physicalRootRewriteEntry
	physicalRootRewritesByLive map[uint64][]uint64
	physicalRootRetiredSeq     map[uint64]uint64
	physicalRootRetiredFloor   uint64
}

// These hooks let package tests attach producer-side fixtures to the exact DB
// handle that owns their value-log manager. Production leaves them nil.
var (
	testDBOpenHook  func(*DB) error
	testDBCloseHook func(*DB)
)

type valueLogRewriteLiveBytesKey struct {
	commitSeq  uint64
	rootID     uint64
	systemRoot uint64
}

type valueLogRewriteLiveBytesCache struct {
	key valueLogRewriteLiveBytesKey
	// liveByID is published by clone-and-replace and treated as immutable after
	// publication, so readers may snapshot the map header under RLock and clone
	// after unlocking without racing a writer mutating the same map.
	liveByID map[uint32]int64
}

type treeReachabilityCacheKey struct {
	commitSeq           uint64
	rootID              uint64
	systemRoot          uint64
	leafGenerationStamp uint64
	protectedRoots      [32]byte
}

type leafGenerationLiveStatsCache struct {
	key   treeReachabilityCacheKey
	stats leafGenerationLiveScanStats
	ok    bool
}

const (
	defaultChunkSize                 = 256 * 1024
	defaultMaintenanceOpsPerCoalesce = 400_000
)

const snapshotShardHintUnset = -1

var errTestFinalizeCommitFailpoint = errors.New("treedb: finalize commit failpoint")
var errTestCommandWALFlushFailpoint = errors.New("treedb: command wal flush failpoint")
var errTestCommandWALRecoveryDependencySyncFailpoint = errors.New("treedb: command wal recovery dependency sync failpoint")
var errTestWriteMetaFailpoint = errors.New("treedb: write meta failpoint")
var errTestSyncMetaFailpoint = errors.New("treedb: sync meta failpoint")
var errTestDurableRootVisibleInstallFailpoint = errors.New("treedb: durable root visible install failpoint")
var errTestDurableRootAfterCOWPrepareFailpoint = errors.New("treedb: durable root post-COW-prepare failpoint")

const (
	commandWALWriterBufferSize              = 16 << 20
	commandWALDeferredPointBufferSize       = 64 << 20
	commandWALDeferredPointBufferRetainSize = 4 << 20
)

type finalizeCommitError struct {
	err                        error
	cleanupCreatedSegmentsSafe bool
}

func (e *finalizeCommitError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *finalizeCommitError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func wrapFinalizeCommitError(err error, cleanupCreatedSegmentsSafe bool) error {
	if err == nil {
		return nil
	}
	return &finalizeCommitError{
		err:                        err,
		cleanupCreatedSegmentsSafe: cleanupCreatedSegmentsSafe,
	}
}

type acceptedFinalizeCommitError struct {
	err error
}

func (e *acceptedFinalizeCommitError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *acceptedFinalizeCommitError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func (e *acceptedFinalizeCommitError) CommitPublicationAccepted() bool {
	return e != nil
}

func wrapAcceptedFinalizeCommitError(err error) error {
	if err == nil {
		return nil
	}
	return &acceptedFinalizeCommitError{err: err}
}

// CommitPublicationAccepted reports whether err was returned after root
// publication ownership transferred and the candidate became visible. Such an
// error may still describe an unsatisfied admission or durability obligation;
// callers must not replay the logical mutation as though publication never
// happened.
func CommitPublicationAccepted(err error) bool {
	var accepted interface {
		CommitPublicationAccepted() bool
	}
	return errors.As(err, &accepted) && accepted.CommitPublicationAccepted()
}

func finalizeCommitErrorAllowsCreatedSegmentCleanup(err error) bool {
	var commitErr *finalizeCommitError
	return errors.As(err, &commitErr) && commitErr.cleanupCreatedSegmentsSafe
}

// DurabilityMode configures cached-mode durability semantics.
//
// These modes are explicit and intentionally replace the previous boolean
// combination of DisableWAL + RelaxedSync + AllowUnsafe.
type DurabilityMode uint8

const (
	// DurabilityDurable enables WAL (journal) and uses fsync for sync operations.
	DurabilityDurable DurabilityMode = iota
	// DurabilityWALOnRelaxed keeps WAL enabled but disables fsync (crash-consistent).
	DurabilityWALOnRelaxed
	// DurabilityWALOffRelaxed disables WAL and fsync (unsafe; recent writes
	// may be lost and sync calls may defer backend publication until a later
	// checkpoint/flush boundary).
	DurabilityWALOffRelaxed
)

// IntegrityMode configures value-log read integrity checks.
//
// It intentionally replaces the previous DisableReadChecksum boolean.
type IntegrityMode uint8

const (
	// IntegrityVerify enables checksum verification on value-log reads.
	IntegrityVerify IntegrityMode = iota
	// IntegritySkipChecksums disables checksum verification on value-log reads (unsafe).
	IntegritySkipChecksums
)

// ValueLogCompressionMode selects value-log compression behavior in cached mode.
type ValueLogCompressionMode uint8

const (
	// ValueLogCompressionOff stores value-log grouped frames uncompressed.
	//
	// Zero is intentionally reserved as "unset/default".
	// db.Open normalizes zero to ValueLogCompressionAuto.
	ValueLogCompressionOff ValueLogCompressionMode = iota + 1
	// ValueLogCompressionBlock uses block compression without dictionaries.
	ValueLogCompressionBlock
	// ValueLogCompressionDict uses dictionary compression when available.
	ValueLogCompressionDict
	// ValueLogCompressionAuto adaptively chooses off/block/dict.
	ValueLogCompressionAuto
)

// ValueLogBlockCodec selects the block codec used for block compression modes.
type ValueLogBlockCodec uint8

const (
	ValueLogBlockSnappy ValueLogBlockCodec = iota
	ValueLogBlockLZ4
	ValueLogBlockZSTD
	ValueLogBlockMinLZ
)

// ValueLogAutoPolicy controls auto-mode dict vs block selection bias.
type ValueLogAutoPolicy uint8

const (
	ValueLogAutoBalanced ValueLogAutoPolicy = iota
	ValueLogAutoThroughput
	ValueLogAutoSize
)

// ValueLogDictClassMode controls whether dictionary state is shared across all
// value-log payloads or split by payload class.
type ValueLogDictClassMode uint8

const (
	// ValueLogDictClassSingle keeps one shared dictionary stream for all
	// value-log payloads.
	ValueLogDictClassSingle ValueLogDictClassMode = iota
	// ValueLogDictClassSplitOuterLeaf keeps separate dictionary streams for
	// outer-leaf payloads and single-value payloads.
	ValueLogDictClassSplitOuterLeaf
)

// ValueLogGenerationPolicy controls generation-aware value-log placement.
// PR1 scaffolding: behavior remains legacy append-only until allocator/rewrite
// phases land; this policy is currently configuration + observability only.
type ValueLogGenerationPolicy uint8

const (
	// ValueLogGenerationDefault selects the library default (currently
	// hot/warm/cold in cached mode).
	//
	// This is intentionally the zero value so callers can opt into the default
	// behavior without explicitly setting a policy.
	ValueLogGenerationDefault ValueLogGenerationPolicy = iota
	// ValueLogGenerationOff keeps legacy single-generation behavior (no
	// background generation maintenance).
	ValueLogGenerationOff
	// ValueLogGenerationHotWarmCold enables hot/warm/cold generation policy.
	ValueLogGenerationHotWarmCold
)

// ValueLogGenerationConfig configures generational value-log behavior.
type ValueLogGenerationConfig struct {
	// Policy selects generation behavior. Off preserves current behavior.
	Policy ValueLogGenerationPolicy
	// LeafSegmentTargetBytes configures target segment size for leaf_vlog
	// generations when outer leaves are stored out-of-line.
	//
	// 0 uses the implementation default leaf-generation target.
	LeafSegmentTargetBytes int64
	// HotSegmentTargetBytes configures target segment size for hot generation.
	// 0 uses implementation default.
	HotSegmentTargetBytes int64
	// WarmSegmentTargetBytes configures target segment size for warm generation.
	// 0 uses implementation default.
	WarmSegmentTargetBytes int64
	// ColdSegmentTargetBytes configures target segment size for cold generation.
	// 0 uses implementation default.
	ColdSegmentTargetBytes int64
	// RewriteBudgetBytesPerSec bounds background incremental rewrite bandwidth.
	// 0 disables byte-budget trigger.
	RewriteBudgetBytesPerSec int64
	// RewriteBudgetRecordsPerSec bounds background incremental rewrite records/s.
	// 0 disables record-budget trigger.
	RewriteBudgetRecordsPerSec int
	// RewriteTriggerStaleRatioPPM triggers rewrite when stale/live ratio exceeds
	// threshold (parts-per-million, 0 disables).
	RewriteTriggerStaleRatioPPM uint32
	// RewriteTriggerTotalBytes triggers rewrite when total retained bytes exceeds
	// threshold (0 disables).
	RewriteTriggerTotalBytes int64
	// RewriteTriggerChurnPerSec triggers rewrite when churn rate exceeds
	// threshold (0 disables).
	RewriteTriggerChurnPerSec int64
	// RewriteMinSegmentAge gates online rewrite to source segments that are at
	// least this old.
	//
	// 0 uses the implementation default.
	RewriteMinSegmentAge time.Duration
}

// ValueLogDomainThreshold overrides inline-vs-pointer placement policy for keys
// under a domain prefix.
//
// A key belongs to the first matching prefix after normalization
// (longest-prefix wins).
type ValueLogDomainThreshold struct {
	// Prefix selects the key domain this override applies to.
	Prefix []byte
	// InlineThreshold is the maximum inline value size for keys in Prefix.
	// Values larger than this threshold are eligible for value-log pointers.
	// Zero forces all non-empty values in this domain to pointer placement.
	InlineThreshold int
}

// RemoteValueLogSegment describes an immutable read-only value-log or leaf-log
// segment backed by an io.ReaderAt (for example, a block-cached HTTP Range or
// S3 reader) instead of a local file on disk.
type RemoteValueLogSegment struct {
	// FileID is the canonical TreeDB value-log or leaf-log FileID. When 0, it is
	// derived from Path via ParseValueLogSegmentFileID.
	FileID uint32
	// Path is the logical path relative to the DB directory (for example,
	// "leaf_vlog/value-l255-000004.log" or "value_vlog/value-l0-000001.log").
	Path string
	// Size is the exact immutable byte length of the remote segment.
	Size int64
	// Reader serves random-access byte reads for this segment.
	Reader io.ReaderAt
	// Closer, when non-nil, is closed when the DB closes.
	Closer io.Closer
}

// RemoteColumnAsset describes an immutable read-only typed-column or
// vector-graph asset file under column_assets/ backed by an io.ReaderAt (for
// example, a block-cached HTTP Range or S3 reader) instead of a local file on
// disk.
type RemoteColumnAsset struct {
	// Path is the logical path relative to the DB directory (for example,
	// "column_assets/<namespace>/assets/segments/segment-000001.tca").
	Path string
	// Size is the exact immutable byte length of the remote asset file.
	Size int64
	// Reader serves random-access byte reads for this column asset file.
	Reader io.ReaderAt
	// Closer, when non-nil, is closed when the DB closes.
	Closer io.Closer
}

type remoteColumnAssetEntry struct {
	reader io.ReaderAt
	size   int64
}

// HasRemoteColumnAsset reports whether diagnosticPath (relative to the DB dir,
// e.g. "column_assets/...") is backed by a registered read-only remote reader.
func (db *DB) HasRemoteColumnAsset(diagnosticPath string) bool {
	if !db.remoteValueLogSegmentsAdmitted() || len(db.remoteColumnAssets) == 0 {
		return false
	}
	_, ok := db.remoteColumnAssets[filepath.ToSlash(filepath.Clean(diagnosticPath))]
	return ok
}

func (db *DB) remoteValueLogSegmentsAdmitted() bool {
	return db != nil && (db.readOnly || db.allowHybridRemoteReadWrite)
}

// RemoteValueLogMaxSeqByLane returns the highest registered remote value-log or
// leaf-log segment sequence per lane. Local segment allocators use this floor
// so newly created local segments always start strictly above mounted remote
// segment IDs.
func (db *DB) RemoteValueLogMaxSeqByLane() map[uint32]uint32 {
	if db == nil || db.valueLogManager == nil {
		return nil
	}
	return db.valueLogManager.RemoteMaxSeqByLane()
}

func (db *DB) lookupRemoteColumnAsset(diagnosticPath string) (io.ReaderAt, int64, bool) {
	if !db.remoteValueLogSegmentsAdmitted() || len(db.remoteColumnAssets) == 0 {
		return nil, 0, false
	}
	entry, ok := db.remoteColumnAssets[filepath.ToSlash(filepath.Clean(diagnosticPath))]
	if !ok {
		return nil, 0, false
	}
	return entry.reader, entry.size, true
}

func (db *DB) closeRemoteColumnAssets() error {
	if db == nil {
		return nil
	}
	unregisters := db.remoteColumnUnregisters
	db.remoteColumnUnregisters = nil
	db.remoteColumnAssets = nil
	var closeErr error
	for _, unreg := range unregisters {
		if unreg != nil {
			closeErr = errors.Join(closeErr, unreg())
		}
	}
	return closeErr
}

// ParseValueLogSegmentFileID parses a value-log or leaf-log segment filename
// (or path ending in "value-l<lane>-<seq>.log") into its canonical FileID.
func ParseValueLogSegmentFileID(pathOrName string) (uint32, bool) {
	return valuelog.ParseSegmentFileID(pathOrName)
}

// ValueLogOptions configures value-log pointer behavior and optional compression/dict tuning.
type ValueLogOptions struct {
	// Compression selects value-log compression behavior.
	Compression ValueLogCompressionMode
	// BlockCodec selects the block codec for block compression.
	BlockCodec ValueLogBlockCodec
	// AllowOuterLeafZSTD opts outer-leaf (leaf_vlog) pages into ZSTD / Dict-ZSTD
	// compression when BlockCodec is ValueLogBlockZSTD instead of silently
	// falling back to LZ4.
	AllowOuterLeafZSTD bool
	// BlockTargetCompressedBytes guides grouped block size adaptation.
	//
	// 0 uses a default.
	BlockTargetCompressedBytes int
	// IncompressibleHoldBytes configures auto-mode suppression duration after
	// repeated incompressible probes.
	//
	// 0 uses a default.
	IncompressibleHoldBytes int
	// IncompressibleProbeIntervalBytes controls probe cadence while
	// incompressible hold is active.
	//
	// 0 uses a default.
	IncompressibleProbeIntervalBytes int
	// AutoPolicy controls auto-mode bias (throughput, balanced, size).
	AutoPolicy ValueLogAutoPolicy
	// DictClassMode controls dictionary-state partitioning:
	// 0=single (default shared dict stream), 1=split_outer_leaf.
	DictClassMode ValueLogDictClassMode

	// PointerThreshold controls when value-log pointers are used.
	// Values <= 0 use a default threshold. In cached mode, relaxed durability
	// settings may choose a smaller default to avoid large-scale update cliffs by
	// pushing moderate values into the value log.
	PointerThreshold int
	// Generational configures generation-aware value-log placement and rewrite
	// scheduling. PR1 wires config and stats only; behavior remains legacy until
	// follow-on phases land.
	Generational ValueLogGenerationConfig
	// ForcePointers stores all values out-of-line in the value log (no inline values).
	ForcePointers bool
	// DomainInlineThresholds provides optional per-domain overrides for
	// inline-vs-pointer placement. These overrides are evaluated by
	// longest-prefix match and fall back to PointerThreshold/default behavior
	// when no domain matches.
	DomainInlineThresholds []ValueLogDomainThreshold
	// RawWritevMinAvgBytes controls raw grouped-frame writev usage.
	//
	// 0 enables adaptive mode (no average-bytes floor).
	RawWritevMinAvgBytes int
	// RawWritevMinBatchRecords controls minimum grouped records before raw writev
	// is considered.
	//
	// <=0 uses the default.
	RawWritevMinBatchRecords int

	// ReadIntegrity configures checksum verification on value-log reads.
	ReadIntegrity IntegrityMode
	// RemoteSegments registers immutable read-only value-log and leaf-log
	// segments backed by io.ReaderAt (e.g. HTTP Range / S3) instead of local
	// files on disk. Supported when Options.ReadOnly is true, or in hybrid
	// read-write mode when AllowHybridRemoteReadWrite is explicitly enabled.
	RemoteSegments []RemoteValueLogSegment
	// AllowHybridRemoteReadWrite opts a read-write DB into mounting immutable
	// cold RemoteSegments read-only while directing all new local mutations to
	// fresh local segments. Default is false (fail closed).
	AllowHybridRemoteReadWrite bool
	// CurrentWritableMmap enables mmap-backed reads for current writable
	// value-log segments. This reduces random-read ReadAt syscall pressure at
	// the cost of a larger mapped virtual-address window.
	CurrentWritableMmap bool

	// GroupedFrameCacheEntries overrides the per-segment decoded grouped-frame
	// cache entry cap (0 uses the default 2048; <0 disables).
	GroupedFrameCacheEntries int
	// GroupedFrameCacheMaxBytes overrides the manager-wide decoded grouped-frame
	// cache byte budget (0 uses the default 64 MiB; <0 disables).
	GroupedFrameCacheMaxBytes int64

	// MaxRetainedBytes emits a warning when retained value-log bytes exceed this
	// threshold (0 disables warnings). Cached mode only.
	MaxRetainedBytes int64
	// MaxRetainedBytesHard disables value-log pointers for new large values once
	// retained bytes exceed this threshold (0 disables the cap).
	MaxRetainedBytesHard int64

	// DictLookup provides dictionary bytes for value-log decoding.
	DictLookup valuelog.DictLookup
	// DictCurrentForClass resolves the current dictionary ID for a payload class.
	// Offline/maintenance rewrite uses this to seed class-specific rewrite codecs.
	DictCurrentForClass func(context.Context, string) (uint64, error)
	// DictLeafPayloadMode reports whether a published leaf dictionary expects raw
	// 4KiB leaf pages (useRawPages=true) or compact split-leaf payloads
	// (useRawPages=false). The returned ok flag is false when no explicit mode is
	// recorded and callers should fall back to legacy defaults.
	DictLeafPayloadMode func(context.Context, uint64) (useRawPages bool, ok bool, err error)
	// DictPut persists dictionary bytes and returns the stable dictionary ID.
	// Offline/maintenance rewrite may use this to bootstrap a class-specific dict
	// before rewriting into dict-compressed frames.
	DictPut func(context.Context, []byte) (uint64, error)
	// DictSetCurrentForClass marks a dictionary ID as the current dict for the
	// provided payload class. Rewrite bootstrap uses this after publishing a new
	// class-specific dict.
	DictSetCurrentForClass func(context.Context, string, uint64) error
	// DictSetLeafPayloadMode records whether a published leaf dictionary expects
	// raw 4KiB leaf pages or compact split-leaf payloads.
	DictSetLeafPayloadMode func(context.Context, uint64, bool) error
	// DictPublishRewriteLeaf atomically persists a newly trained rewrite leaf
	// dictionary, marks it current for class, and records its leaf payload mode
	// in a single system-root commit.
	DictPublishRewriteLeaf func(context.Context, []byte, string, bool) (uint64, error)

	// DictTrain configures background dictionary training for value-log frame
	// compression in cached mode.
	DictTrain compression.TrainConfig
	// DictAdaptiveRatio enables best-effort adaptive disable/pause of value-log
	// dictionary compression when payload compression ratios degrade (0 disables).
	DictAdaptiveRatio float64
	// DictMetricsWindowBytes controls the rolling window size for ratio tracking (0=default).
	DictMetricsWindowBytes int
	// DictMetricsMinRecords controls how many records must be observed in a window
	// before adaptive pause triggers (0=default).
	DictMetricsMinRecords int
	// DictMetricsPauseBytes controls how long to pause dict compression after a degraded
	// window is detected (0=default).
	DictMetricsPauseBytes int
	// DictIncompressibleHoldBytes enables classifier-driven hold mode for
	// high-entropy streams. While hold mode is active, dict attempts and trainer
	// collection are bypassed until hold bytes are consumed.
	//
	// 0 uses profile/default hold configuration; <0 explicitly disables hold
	// mode and opts out of profile defaults.
	DictIncompressibleHoldBytes int
	// DictProbeIntervalBytes controls periodic probe attempts while
	// incompressible hold mode is active.
	//
	// <=0 uses a default derived from hold bytes.
	DictProbeIntervalBytes int
	// DictMinPayloadSavingsRatio rejects newly trained dictionaries whose payload
	// ratio does not improve by at least this fraction (0 uses a cached-mode
	// throughput-oriented default: 0.02 normally, 0.05 with ForcePointers or
	// WAL disabled).
	DictMinPayloadSavingsRatio float64
	// DictMaxK clamps the maximum group size (K) used for value-log dict-compressed
	// frames.
	//
	// Larger K can improve compression ratio (more cross-record matches) and can
	// reduce framing overhead, but may increase CPU and tail latency due to larger
	// encode/decode units.
	//
	// Values <= 0 use the default (32). Values above the engine maximum are clamped.
	DictMaxK int
	// DictFrameEncodeLevel controls the zstd encoder level used for dict-compressed
	// value-log frames.
	//
	// Values <= 0 use the default (SpeedFastest).
	DictFrameEncodeLevel zstd.EncoderLevel
	// DictFrameEnableEntropy enables entropy coding for dict-compressed value-log
	// frames (higher ratio, lower throughput).
	//
	// Default is false (throughput-focused: no-entropy compression).
	DictFrameEnableEntropy bool

	// CompressionAutotune configures the wall-time value-log compression autotuner.
	CompressionAutotune valuelog.AutotuneOptions

	// TemplateMode controls template-based compression for value-log values.
	TemplateMode template.Mode
	// TemplateConfig controls template creation and encoding behavior.
	TemplateConfig template.Config
	// TemplateReadStrict controls strict template decode behavior.
	TemplateReadStrict bool
	// TemplateStore provides template routing/definition lookups for template
	// encoding (for example in offline rewrite prepass experiments).
	TemplateStore template.Store
	// TemplateLookup provides template definition bytes for value-log decoding.
	TemplateLookup valuelog.TemplateLookup
	// TemplateDecodeOptions controls decode caps for template payloads.
	TemplateDecodeOptions template.DecodeOptions
}

type Options struct {
	// NegativeLookupFilterBytes enables a fixed monotonic point-read filter.
	// Zero disables it; valid enabled budgets are 8 bytes through 64 MiB.
	NegativeLookupFilterBytes int
	Dir                       string
	// RemoteColumnAssets registers immutable read-only typed-column and
	// vector-graph asset files under column_assets/ backed by io.ReaderAt
	// (e.g. HTTP Range / S3) instead of local files on disk. Supported only
	// when ReadOnly is true.
	RemoteColumnAssets []RemoteColumnAsset

	// EncryptionKeyRing optionally enables Tier-3 compress-then-encrypt AEAD
	// framing for value-log segments, commitlog WAL segments, and column assets.
	// When nil, encryption is disabled with zero hot-path overhead.
	EncryptionKeyRing crypto.KeyRing

	// ResolvedProfile is the canonical public durability contract selected by
	// the TreeDB profile resolver. Public constructors populate it before any
	// backend or cached-layer routing decision is made.
	ResolvedProfile DurabilityProfile
	// DeprecatedProfileAlias records a legacy Go alias that resolved to
	// ResolvedProfile. It is diagnostic-only and never controls behavior.
	DeprecatedProfileAlias DurabilityProfile
	// UnsafeBenchmarkProfile proves that bench_unsafe entered through an explicit
	// benchmark/test constructor boundary. Ordinary production opens reject the
	// profile when this marker is false.
	UnsafeBenchmarkProfile bool
	// IgnoreFormatConfig disables best-effort persisted format.json loading in
	// TreeDB open paths that auto-apply index-format knobs from disk (e.g.
	// treedb.Open, treedb.OpenBackend) and in offline maintenance helpers
	// (VacuumIndexOffline, ValueLogRewriteOffline, treemap vacuum/rewrite/vlog-gc).
	IgnoreFormatConfig bool
	// CommandWAL enables the compatibility-breaking command-WAL mode for direct
	// backend raw KV writes. It is also enabled automatically when format.json
	// advertises the command_wal_v2 required feature.
	//
	// Public treedb.Open write handles route raw KV writes through the direct
	// backend command-WAL path while command_wal_v2 is active, avoiding the
	// legacy cached redo journal until cached writes are converted to typed
	// command frames.
	CommandWAL bool
	// AllowLegacyCachedRedoJournalReplay permits explicit forensic recovery of
	// pre-command-WAL cached redo-journal segments. Normal command-WAL and public
	// profile opens should leave this false so dirty legacy journals fail closed
	// instead of being silently replayed by the old compatibility path.
	//
	// Deprecated: this compatibility escape hatch exists only for pre-alpha
	// legacy directories and focused recovery tests.
	AllowLegacyCachedRedoJournalReplay bool
	// CommandWALStatsScan enables expensive diagnostic Stats() counters that scan
	// command-WAL segment files for frame counts and max LSN. Keep this disabled
	// for normal telemetry; benchmark proof paths can opt in explicitly.
	CommandWALStatsScan bool
	// PublicBatchWriteSyncPhaseStats enables request-scoped phase timing for
	// command-WAL public Batch.WriteSync calls. It is intended for focused
	// profiling only and remains disabled by default so normal writes do not pay
	// the additional clock and atomic-counter overhead.
	PublicBatchWriteSyncPhaseStats bool
	// ReadOnly opens the database without acquiring an exclusive lock and without
	// modifying on-disk state (no recovery truncation, no WAL replay, no background
	// maintenance). Only read operations are supported. Under the collection WAL
	// target contract, read-only open must fail with a recovery-required error if
	// committed unapplied collection WAL needs mutating recovery.
	ReadOnly   bool
	ChunkSize  int64  // Default 256KiB
	KeepRecent uint64 // Default 1
	// PagerSyncConcurrency controls how many goroutines may msync dirty chunks
	// in parallel during Sync. Values <= 0 use the default (1).
	PagerSyncConcurrency int
	// PagerMmapPopulate enables MAP_POPULATE on Linux when mmapping index.db
	// chunks. This can reduce minor-fault overhead under random access patterns
	// at the cost of increased work at map/grow time.
	PagerMmapPopulate bool
	// PagerPrefetchOnRead enables best-effort prefetch hints (madvise WILLNEED)
	// for mmapped index chunks (Linux only). When enabled, TreeDB may issue
	// prefetch requests opportunistically (e.g. before rewriting child pages
	// during checkpoint/merge). It is a no-op on unsupported platforms.
	PagerPrefetchOnRead bool
	// LeafPageReadCacheEntries controls the bounded process-local cache used for
	// B-tree leaf pages stored in the value log. The cache stores decoded 4KiB
	// leaf pages and is most useful for sparse update/publish/read workloads that
	// revisit recently-written outer leaves.
	//
	// Semantics:
	//   - 0 uses the process default/env override.
	//   - <0 disables the cache for this DB.
	//   - >0 sets the exact number of set-associative cache entries.
	LeafPageReadCacheEntries int
	// LeafPageReadCacheWriteAdmission controls write-side cache population for
	// outer-leaf pages stored in the value log. The field's zero value is the
	// historical immediate admission behavior for explicit/off policies; the
	// default auto flush-admission policy upgrades it to the measured adaptive
	// write-admission candidate. Adaptive admission only changes in-memory cache
	// population, not persistent leaf-log/value-log writes or pointer validity.
	LeafPageReadCacheWriteAdmission LeafPageReadCacheWriteAdmissionPolicy

	// Durability configures cached-mode durability semantics.
	//
	// The default (zero) is DurabilityDurable.
	Durability DurabilityMode
	// rootPublicationFixedDelay is a package-local benchmark control. Zero uses
	// the adaptive production policy; non-zero values run the same coordinator
	// and publisher path with a fixed timer delay.
	rootPublicationFixedDelay time.Duration
	// DisableBackgroundPrune keeps pruning on the commit critical path (legacy
	// behavior). When false (default), a bounded background pruner frees pages
	// asynchronously to reduce commit latency under churn.
	DisableBackgroundPrune bool
	// PruneInterval controls how often the background pruner wakes up (0 uses a
	// default).
	PruneInterval time.Duration
	// PruneMaxPages bounds how many pages are freed per pruner tick (0 uses a
	// default; <0 means unlimited).
	PruneMaxPages int
	// PruneMaxDuration bounds how long a pruner tick may run (0 uses a default;
	// <0 means unlimited).
	PruneMaxDuration time.Duration

	FlushThreshold int64
	// MemtableMode selects the cached-mode memtable implementation.
	// Supported values: "", "auto", "skiplist", "hash_sorted", "btree",
	// "append_only", "adaptive", and explicit immutable "cow_btree" or
	// experimental "cow_ordered".
	// "adaptive:<mode>" accepts ordinary mutable modes; immutable COW modes
	// require their exact explicit selector and cannot use an adaptive wrapper.
	// When MemtableMode is "" or "auto", MemtableWorkload determines the
	// Open-time selection policy.
	MemtableMode      string
	MemtableWorkload  MemtableWorkload
	COWMemtableLimits COWMemtableLimits
	// MemtableShards controls the number of mutable memtable shards in cached
	// mode. Values <= 0 use a runtime-dependent default.
	MemtableShards int
	// DomainIngressWorkers enables experimental domain-local ingress workers in
	// cached mode. Values <= 0 keep the legacy direct write path.
	DomainIngressWorkers int
	// DomainIngressQueueSize configures the per-worker ingress queue length when
	// DomainIngressWorkers is enabled. Values <= 0 use a default.
	DomainIngressQueueSize int
	// PreferAppendAlloc makes the page allocator ignore the freelist and append
	// new pages instead. This can improve scan locality under churn at the cost
	// of file growth (space is reclaimed later via vacuum).
	PreferAppendAlloc bool
	// FreelistRegionPages and FreelistRegionRadius bias freelist reuse toward
	// nearby page regions to improve locality. Leave both at 0 to disable the
	// bias (default). If either is set, missing values will use defaults.
	// Set FreelistRegionRadius < 0 to force-disable the bias.
	FreelistRegionPages  uint64
	FreelistRegionRadius int

	// LeafFillTargetPPM and InternalFillTargetPPM control how full newly-written
	// B+Tree pages are allowed to become before forcing a split (soft-full).
	// Lower values reduce split churn and slow re-fragmentation under updates, at
	// the cost of higher page count (more index bytes).
	//
	// Values are in parts-per-million where 1_000_000 means "allow full pages"
	// (current behavior). Zero uses the default (1_000_000).
	LeafFillTargetPPM     uint32
	InternalFillTargetPPM uint32
	// MaintenanceOpsPerCoalesce controls the maintenance budget during zipper
	// merge. It bounds coalesce work to roughly len(ops)/K operations per batch.
	// 0 uses the default; negative disables the budget (full maintenance).
	MaintenanceOpsPerCoalesce int
	// LeafPrefixCompression enables prefix-compressed leaf nodes for new pages.
	LeafPrefixCompression bool
	// IndexColumnarLeaves enables the experimental columnar leaf encoding for new pages.
	IndexColumnarLeaves bool
	// IndexPackedValuePtr enables the experimental packed 12-byte ValuePtr encoding
	// for pointer entries in new leaf pages.
	//
	// Packed pointers store ValuePtr.Offset as u32 on disk. Callers must ensure
	// value-log segments are rotated such that offsets remain representable.
	IndexPackedValuePtr bool
	// IndexInternalBaseDelta enables the experimental internal-node base-delta encoding.
	IndexInternalBaseDelta bool

	// IndexInternalPrefixCompression enables restart-point prefix compression on
	// internal index pages (for both page-ID and leaf-log child refs).
	IndexInternalPrefixCompression bool

	// IndexInternalCompactChildRefs enables compact delta/table child reference
	// encoding alongside IndexInternalPrefixCompression.
	IndexInternalCompactChildRefs bool

	// IndexShortestSeparators enables shortest-separator suffix truncation on
	// leaf splits and bulk builds.
	IndexShortestSeparators bool
	// IndexPrimaryDirectory explicitly selects the pre-alpha complete base-and-delta PRIMARY.
	// Fresh stores default to DATA; existing PRIMARY arenas retain their original format.
	IndexPrimaryDirectory bool

	// IndexOuterLeavesInValueLog stores B+Tree leaf pages (the pages containing
	// key/value entries) in the persistent value log instead of index.db.
	//
	// When enabled, internal nodes store encoded value-log pointers for leaf
	// children. This is pre-alpha and changes on-disk format/assumptions.
	IndexOuterLeavesInValueLog bool
	// FreshSystemPagerLeaves keeps the system tree in index.db when a new
	// store uses IndexOuterLeavesInValueLog. The selected policy is persisted;
	// opens of an existing store use its original system-leaf policy.
	FreshSystemPagerLeaves bool
	// FreshRelaxedStandaloneWALStream requests the ext4 stream creation policy
	// for a new native standalone relaxed gateway store.
	FreshRelaxedStandaloneWALStream bool
	// IndexAdaptiveLeafEncoding enables per-page adaptive selection of leaf
	// encoding flags using deterministic heuristics from key/value shape.
	//
	// This option only affects newly-written leaf pages.
	IndexAdaptiveLeafEncoding bool
	// MaxQueuedMemtables controls how much immutable-memtable backlog the cached
	// layer will allow before applying backpressure (i.e. forcing flush work on
	// writers). A negative value disables backpressure entirely (higher short-term
	// ingest, but potentially unbounded flush debt). Zero uses the default.
	MaxQueuedMemtables int

	// SlowdownBacklogSeconds begins applying writer backpressure when queued flush
	// backlog exceeds this many seconds of estimated flush work (0 disables).
	SlowdownBacklogSeconds float64
	// StopBacklogSeconds blocks writers when queued flush backlog exceeds this many
	// seconds of estimated flush work (0 disables).
	StopBacklogSeconds float64
	// MaxBacklogBytes is an absolute cap on queued flush backlog bytes (0 disables).
	MaxBacklogBytes int64

	// WriterFlushMaxMemtables bounds how much queued work a writer will help flush
	// per write when backpressure is active (0 uses a default).
	WriterFlushMaxMemtables int
	// WriterFlushMaxDuration bounds how long a writer will spend helping flush per
	// write when backpressure is active (0 disables the time bound).
	WriterFlushMaxDuration time.Duration
	// FlushBuildConcurrency controls how many goroutines may be used to build a
	// combined flush batch from multiple immutable memtables in cached mode.
	// Values <= 1 disable parallelism.
	FlushBuildConcurrency int
	// FlushBuildMinEntries gates the parallel build path by total entries.
	// Values <= 0 use a default of 16k.
	FlushBuildMinEntries int
	// FlushBuildMinUnits gates the parallel build path by number of queued units.
	// Values <= 0 use a default of 2.
	FlushBuildMinUnits int
	// FlushBuildChunkCap controls the maximum entries per build chunk.
	// A value of 0 enables adaptive chunk sizing, values < 0 use the fixed default of 8192,
	// and values > 0 set an explicit cap.
	FlushBuildChunkCap int
	// FlushBuildChunkTargetBytes controls adaptive chunk sizing (bytes per chunk).
	// Values <= 0 use a default of 2MiB.
	FlushBuildChunkTargetBytes int
	// FlushBuildChunkMinBytes clamps adaptive chunk sizes (minimum bytes).
	// Values <= 0 use a default of 1MiB.
	FlushBuildChunkMinBytes int
	// FlushBuildChunkMaxBytes clamps adaptive chunk sizes (maximum bytes).
	// Values <= 0 use a default of 4MiB.
	FlushBuildChunkMaxBytes int
	// FlushBuildPrefetchUnits controls how many memtables to start building ahead
	// of the consumer. Values <= 0 use FlushBuildConcurrency.
	FlushBuildPrefetchUnits int

	// FlushAdmissionPolicy selects how TreeDB admits the span-native/backlog
	// flush/apply candidate path. The zero value (auto) admits the measured
	// hardware-aware adaptive candidate, selecting up to the detected physical
	// core count capped by GOMAXPROCS and a conservative upper bound on
	// sufficiently parallel hosts. If physical-core detection is unavailable, auto
	// falls back to the existing GOMAXPROCS-capped bound. Explicit preserves
	// caller-supplied knobs; Off force-disables span-native/backlog/concurrency as
	// a rollback policy.
	FlushAdmissionPolicy FlushAdmissionPolicy

	// FlushApplyConcurrency enables M2 parallel COW apply for backend flush/write
	// batches using a bounded reusable worker pool. It is separate from
	// FlushBuildConcurrency. Values <=1 keep the worker-pool path off for
	// explicit policy; the default auto admission policy chooses a hardware-aware
	// candidate capped by GOMAXPROCS when the low-concurrency guardrail passes.
	FlushApplyConcurrency int
	// FlushApplyMinEntries gates opt-in parallel apply by planned span-local ops.
	// Values <=0 use the internal default.
	FlushApplyMinEntries int
	// FlushApplyMinSpans gates opt-in parallel apply by planned leaf span count.
	// Values <=0 use the internal default.
	FlushApplyMinSpans int
	// FlushApplyMinBytes gates opt-in parallel apply by planned span bytes.
	// Values <=0 use the internal default.
	FlushApplyMinBytes int
	// FlushApplySpanNative enables the M10 span-native apply candidate path. The
	// default auto admission policy enables it only for the measured capped
	// adaptive candidate; explicit policy preserves caller-provided values.
	// Unsupported runs fall back to recursive apply.
	FlushApplySpanNative bool

	// FlushBackendMaxEntries caps how many operations are buffered into one
	// backend apply chunk before continuing with a fresh batch.
	//
	// TreeDB stages all chunks from one logical flush in a private root-build
	// transaction. Only the final complete root is publication-eligible; no
	// intermediate chunk is independently visible or recoverable.
	//
	// 0 uses the internal default. Negative disables chunking (single backend
	// apply per flush).
	FlushBackendMaxEntries int
	// FlushBackendMaxBatches caps how many backend apply chunks a single flush may
	// emit (0=default, <0=disable cap).
	FlushBackendMaxBatches int

	// FlushSpanRunTargetPlanning enables diagnostic read-only target-leaf planning
	// for canonical cached flush runs. It is default-off; M9's default write path
	// builds canonical multi-memtable runs but does not pay the extra target-span
	// traversal unless this diagnostic knob is explicitly enabled.
	FlushSpanRunTargetPlanning bool

	// FlushBacklogCoalescing enables the M11 bounded adaptive cached-flush
	// coalescing controller. The default auto admission policy enables it for the
	// measured capped adaptive candidate; when enabled the cache layer may
	// include additional already-sealed eligible memtables in one canonical flush
	// run under observed cumulative single-op-span pressure and explicit budgets.
	FlushBacklogCoalescing bool
	// FlushBacklogCoalescingMaxMemtables bounds memtables per coalesced point run
	// after preserving the pre-existing base collector minimum (0=default, capped
	// internally).
	FlushBacklogCoalescingMaxMemtables int
	// FlushBacklogCoalescingMaxBytes is a soft queued-byte budget per coalesced
	// point run. It is checked before adding the next memtable after at least one
	// unit, so a selected run can exceed this value by one whole memtable and the
	// budget never tightens the pre-existing base collector (0=default).
	FlushBacklogCoalescingMaxBytes int64
	// FlushBacklogCoalescingMaxOps is a soft queued point-op budget per coalesced
	// point run. It is checked before adding the next memtable after at least one
	// unit, so a selected run can exceed this value by one whole memtable and the
	// budget never tightens the pre-existing base collector (0=default).
	FlushBacklogCoalescingMaxOps int
	// FlushBacklogCoalescingMinAge requires the oldest queued memtable to be at
	// least this old before adaptive coalescing admits extra work (0=no age floor).
	FlushBacklogCoalescingMinAge time.Duration
	// FlushBacklogCoalescingSingleOpSpanRatio is the observed single-op span ratio
	// that triggers coalescing (0=default). Pressure gates use cumulative apply/span
	// counters; after workload-shape changes, eligibility may decay only as
	// cumulative ratios change, while each admitted run remains bounded by the
	// explicit budgets above.
	FlushBacklogCoalescingSingleOpSpanRatio float64
	// FlushBacklogCoalescingMaxOpsPerSpan is the observed ops/span ceiling that
	// still counts as single-op pressure (0=default).
	FlushBacklogCoalescingMaxOpsPerSpan float64
	// FlushBacklogCoalescingMinOldLeafBytesPerOp optionally requires observed
	// old-leaf decode bytes/op before coalescing (0=disabled).
	FlushBacklogCoalescingMinOldLeafBytesPerOp float64

	flushAdmissionDecision   FlushAdmissionDecision
	flushAdmissionNormalized bool

	// JournalLanes controls the number of active commit/value log lanes (0=default).
	// Max supported lanes is 255; value-log segment sequence per lane is capped at 8,388,607.
	JournalLanes int
	// WALMaxSegmentBytes caps the size of a single WAL segment payload.
	// 0 uses the default limit.
	WALMaxSegmentBytes int64
	// CommandWALSegmentTargetBytes bounds command-WAL active segment growth by
	// rotating to a fresh command-WAL segment before an append would make a
	// non-empty active segment exceed the target. It is separate from
	// WALMaxSegmentBytes, which remains a per-frame payload cap. 0 disables
	// runtime command-WAL rotation.
	CommandWALSegmentTargetBytes int64
	// JournalCompression enables best-effort zstd compression for generic cached-mode
	// journal/commitlog segments (metadata only).
	//
	// The redo log will only keep compressed bytes when they are smaller than the
	// raw payload, so compression never causes size amplification.
	JournalCompression bool

	// ValueLog configures value-log pointer behavior and read integrity.
	ValueLog ValueLogOptions

	// NotifyError is an optional hook for background maintenance failures.
	NotifyError func(error)

	// VerifyOnRead forces checksum verification on every index page read,
	// bypassing the verified-page cache.
	VerifyOnRead bool

	// testCommandWALRecoveryFailAfterLSN injects a one-shot recovery failure
	// after the given LSN is published. It is package-private test plumbing so
	// crash-recovery tests can avoid process-global failpoints.
	testCommandWALRecoveryFailAfterLSN uint64
	// testCommandWALRecoveryFailBeforeDependencySync injects a one-shot
	// recovery failure after exact relaxed-tail dependencies are captured but
	// before they are synced or any replayed root can be published.
	testCommandWALRecoveryFailBeforeDependencySync bool

	// DisablePiggybackCompaction disables opportunistic defragmentation during writes.
	// When false (default), nodes are rewritten if their siblings are physically
	// distant, keeping the tree clustered. Set to true to maximize write speed.
	DisablePiggybackCompaction bool

	// BackgroundCheckpointInterval enables periodic automatic WAL maintenance in
	// cached mode. External command-WAL mode trims only segments covered by
	// recovery-selectable durable roots; legacy or otherwise unwired modes use a
	// full checkpoint.
	//
	// Semantics:
	// - `0` uses a default.
	// - `<0` disables the periodic interval trigger.
	BackgroundCheckpointInterval time.Duration
	// BackgroundCheckpointIdleDuration triggers the same automatic WAL maintenance
	// after a period of write-idleness in cached mode.
	//
	// Semantics:
	// - `0` uses a default.
	// - `<0` disables the idle trigger.
	BackgroundCheckpointIdleDuration time.Duration
	// BackgroundIndexVacuumInterval enables periodic online index vacuum passes.
	// `0` uses a default; `<0` disables.
	BackgroundIndexVacuumInterval time.Duration
	// BackgroundStorageCompactionInterval enables periodic debt-gated storage
	// compaction passes (value-log rewrite/GC, leaf-generation pack/GC, index
	// vacuum, and registered CollectionManager typed-storage / .tca GC hooks)
	// for writable DBs.
	//
	// Semantics:
	// - `0` uses a conservative low-frequency default (10m).
	// - `<0` disables background storage compaction.
	// - Automatically disabled when ReadOnly is true.
	BackgroundStorageCompactionInterval time.Duration
	// BackgroundIndexVacuumSpanRatioPPM sets the user-tree span ratio threshold
	// that triggers a vacuum pass (0 uses a default).
	BackgroundIndexVacuumSpanRatioPPM uint32
	// BackgroundIndexVacuumMaxBacklogSkips bounds consecutive cached-backlog skips
	// before a trigger probe is forced (0 uses a conservative default).
	BackgroundIndexVacuumMaxBacklogSkips uint32
	// BackgroundIndexVacuumFreelistReclaimableRatioPPM and
	// BackgroundIndexVacuumFreelistReclaimablePages trigger vacuum when both
	// freelist reclaimable debt thresholds are met (0 uses conservative defaults).
	BackgroundIndexVacuumFreelistReclaimableRatioPPM uint32
	BackgroundIndexVacuumFreelistReclaimablePages    uint64
	// BackgroundIndexVacuumCollectionRootSpanRatioPPM and
	// BackgroundIndexVacuumCollectionRootPages trigger vacuum when both
	// collection-root span debt thresholds are met (0 uses conservative defaults).
	BackgroundIndexVacuumCollectionRootSpanRatioPPM uint32
	BackgroundIndexVacuumCollectionRootPages        uint64
	// MaxWALBytes triggers immediate automatic WAL maintenance in cached mode when
	// reclaimable WAL bytes exceed this many bytes (0 uses a default; <0 disables
	// the size trigger). External command-WAL maintenance does not publish the
	// visible root frontier or make each write durable (use *Sync APIs for that).
	MaxWALBytes int64
}

// Snapshot is a consistent point-in-time database view.
//
// Snapshot pointers are single-use: after Close returns, callers must discard
// the pointer and any later method call remains invalid even after subsequent
// snapshots are acquired.
//
// The exported handle stays compact (~80 B) and unpooled so stale post-Close
// aliases always observe ErrClosed without risking address reuse. Cold/heavy
// state lives in *snapshotBody, which is pooled for ordinary snapshots and
// detached only after all readers/iterators drain and cleanup succeeds.
type Snapshot struct {
	*snapshotBody
	readStripes       atomic.Pointer[snapshotReadStripes]
	cleanupCompletion SnapshotCleanupCompletion
	cleanupErr        error
	readState         atomic.Uint64
	generation        atomic.Uint64
	iteratorMu        sync.Mutex

	closed    atomic.Bool
	finalized atomic.Bool
	// noLazyStripes keeps allocation-admitted/bounded snapshots unstriped so
	// overlapping reads never trigger an un-admitted readStripes allocation.
	noLazyStripes            bool
	bodyPooled               bool
	cleanupCompletionAdopted bool
	cleanupFinished          bool
}

type snapshotBody struct {
	indexWrapperBorrowed          bool
	vlogWrapperBorrowed           bool
	vlogPinned                    bool
	foregroundReadMarked          bool
	stableIndexCapture            bool
	stableIndexCaptureTransferred bool

	db                     *DB
	idx                    *indexGen
	state                  *DBState
	vlogManager            *valuelog.Manager
	systemRootPublishEpoch uint64
	registryID             int64
	// registryShardHint is used to route reader registrations to a stable fast
	// registry shard for this snapshot object across operations.
	registryShardHint int
	treePager         *pager.Pager
	treeRoot          uint64
	reader            valueReader
	tree              tree.Tree

	leafGenerationPinSet *leafGenerationPinSet
	leafGenerationIDs    []uint64
	// leafGenerationPinnedIDs mirrors the generation IDs retained by this
	// snapshot for stats/debugging. Release follows leafGenerationPinSet or
	// leafGenerationRefs when those optimized paths are present.
	leafGenerationPinnedIDs []uint64
	leafGenerationRefs      []*leafGenerationPinRef

	rootTreesMu sync.Mutex
	rootTrees   []snapshotRootTree
	// The first alternate root shares this Snapshot's lifetime and admission.
	// Independently retained exported handles remain single-use; only overflow
	// roots need separate cache backing storage.
	rootTreeFirst [1]snapshotRootTree

	iterators         map[*snapshotBoundIterator]struct{}
	foregroundReadEnd func()

	stableIndexCaptureCounter *atomic.Int64
	// The one transferred capture callback shares this actual finalizer; nil
	// Close does not imply its retained state or metadata can be disposed.
	stablePagerCompletion *stablePagerOwnedOperations

	// A failed historical rebind retains both exact original root operands.
	primaryRoot          *primaryStateRootV5
	primaryOwner         *primaryArenaOwnerV5
	primaryFailedNext    *Snapshot
	generationFailedNext *Snapshot
	primaryMetadata      *retainedalloc.Enrollment
	primaryRelease       primaryarena.ReleaseQueue
	primaryRebindRoot    primaryStateRootV5
	primaryRebindErr     error
	primaryFailure       primaryCleanupFailureV5
}

// boundedSnapshot pairs an exported Snapshot handle with its inline
// snapshotBody in a single admitted allocation for bounded COW captures.
type boundedSnapshot struct {
	snap Snapshot
	body snapshotBody
}

type snapshotRootTree struct {
	root uint64
	tree tree.Tree
}

func registryHintFromSnapshot(s *Snapshot) int {
	if s == nil || s.snapshotBody == nil {
		return snapshotShardHintUnset
	}
	if s.registryShardHint != snapshotShardHintUnset {
		return s.registryShardHint
	}
	h := uint64(uintptr(unsafe.Pointer(s)))
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return int(h & uint64(lifecycle.FastReaderShardMask))
}

func (s *Snapshot) Pager() *pager.Pager {
	readStripe, err := s.beginRead()
	if err != nil {
		return nil
	}
	defer s.endRead(readStripe)
	if s.idx == nil {
		return nil
	}
	return s.idx.pager
}

func (s *Snapshot) State() *DBState {
	readStripe, err := s.beginRead()
	if err != nil {
		return nil
	}
	defer s.endRead(readStripe)
	return cloneDBState(s.state)
}

// StateToken returns the immutable scalar state pinned by the snapshot.
func (s *Snapshot) StateToken() (StateToken, bool) {
	readStripe, err := s.beginRead()
	if err != nil {
		return StateToken{}, false
	}
	defer s.endRead(readStripe)
	return stateTokenFromState(s.state)
}

// AcquireSnapshot returns a new snapshot.
func (db *DB) AcquireSnapshot() *Snapshot {
	if db == nil {
		return nil
	}
	db.valueLogPublicationMu.RLock()
	defer db.valueLogPublicationMu.RUnlock()
	return db.acquireSnapshotWithValueLogPublicationLockHeld()
}

// AcquireSnapshotInto initializes caller-owned storage dst as an active
// snapshot without heap-allocating the Snapshot wrapper struct.
//
// Safety contract: the caller must remain the exclusive owner of dst (dst must
// never be exposed directly to external callers who could retain a stale
// pointer past Close) and must close it via CloseAndResetInline, reusing dst's
// backing storage only when CloseAndResetInline reports reusable == true.
// Passing dst == nil falls back to AcquireSnapshot.
func (db *DB) AcquireSnapshotInto(dst *Snapshot) *Snapshot {
	if db == nil {
		return nil
	}
	if dst == nil {
		return db.AcquireSnapshot()
	}
	db.valueLogPublicationMu.RLock()
	defer db.valueLogPublicationMu.RUnlock()
	return db.acquireSnapshotIntoWithValueLogPublicationLockHeld(dst)
}

// acquireSnapshotWithValueLogPublicationLockHeld captures a normal snapshot
// when the caller already owns either side of valueLogPublicationMu. It exists
// for publication paths that hold the exclusive side while sealing a candidate;
// recursively taking RLock on sync.RWMutex would deadlock. All other snapshot
// lifetime, root-reuse, value-log, and generation pins remain identical to
// AcquireSnapshot.
func (db *DB) acquireSnapshotWithValueLogPublicationLockHeld() *Snapshot {
	if db == nil {
		return nil
	}
	snap := db.snapPool.Get()
	if !db.captureSnapshotWithValueLogPublicationLockHeld(snap) {
		db.snapPool.Put(snap)
		return nil
	}
	return snap
}

func (db *DB) acquireSnapshotIntoWithValueLogPublicationLockHeld(dst *Snapshot) *Snapshot {
	if db == nil {
		return nil
	}
	if dst == nil {
		return db.acquireSnapshotWithValueLogPublicationLockHeld()
	}
	*dst = Snapshot{
		snapshotBody: getSnapshotBody(),
		bodyPooled:   true,
	}
	dst.generation.Store(1)
	dst.closed.Store(true)
	if !db.captureSnapshotWithValueLogPublicationLockHeld(dst) {
		db.snapPool.Put(dst)
		*dst = Snapshot{}
		return nil
	}
	return dst
}

// SnapshotAllocationSizes reports raw allocation capacities. Round each field
// independently; PinRef is the raw size of one existing retained counter.
// PrimaryMetadata and RegistryMetadata identify already-rounded shared owners.
// They enroll/adopt as one fixed pair against the SAME governing budget; neither
// may be added as a scalar allocation charge. Producer custody and temporary
// capture borrowing retain their distinct actual cleanup lifetimes.
type SnapshotAllocationSizes struct {
	Wrapper, PrimaryRoot, PinSet, Refs, IDs, PinRef uint64
	PinRefCount                                     int
	ValueLog                                        valuelog.SetRetentionSizes
	// PrimaryMetadata is the actual shared producer owner. The admission caller
	// must enroll its governing budget and keep the returned handle through the
	// snapshot's real cleanup. It is not an uncharged metadata exemption.
	PrimaryMetadata *retainedalloc.Owner
	// RegistryMetadata is the distinct physical identity/namespace authority
	// owner. PRIMARY capture must enroll both in the same governing budget.
	RegistryMetadata *retainedalloc.Owner
	// IdentityRegistry is the SAME original cleanup authority, never a new registry.
	IdentityRegistry *rootpublication.IdentityPinRegistry
}

// ErrSnapshotCapacity reports fixed reader cohort or manual leaf-pin refusal.
// Legacy AcquireSnapshot retains its growable registry path, with fallback
// capacity now governed by the original generation owner; refusal returns nil.
var ErrSnapshotCapacity = errors.New("bounded snapshot capacity exhausted")

// AcquireSnapshotWithAllocationAdmission captures one backend basis without
// growing shared reader-registry or leaf-pin storage. admit receives raw sizes
// of the new wrapper and retained existing PinSet storage before wrapper
// allocation and pin acquisition; the caller owns its charge through Close.
// Fixed registry storage admits at most FastReaderShardCount distinct sequence
// cohorts; snapshots of the same sequence share a cohort.
// admit runs inside the capture fence and must not synchronously publish,
// refresh, or close this DB. It may reserve charges for the selected owners.
func (db *DB) AcquireSnapshotWithAllocationAdmission(admit func(SnapshotAllocationSizes) error) (*Snapshot, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if admit == nil {
		return nil, errors.New("snapshot allocation admission required")
	}
	db.valueLogPublicationMu.RLock()
	defer db.valueLogPublicationMu.RUnlock()
	return db.captureSnapshotBoundedWithValueLogPublicationLockHeld(nil, admit, true)
}

// Ordinary snapshots keep the established fast capture path. Bounded COW
// captures below use their separate admission and fixed-registry policy.
func (db *DB) captureSnapshotWithValueLogPublicationLockHeld(snap *Snapshot) bool {
	return db.captureSnapshotForReadWithValueLogPublicationLockHeld(snap, false)
}

// Private one-shot reads cannot mint a later stable resource capture. Only
// their immutable empty Sets can omit the original containing Manager borrow.
func (db *DB) captureSnapshotForReadWithValueLogPublicationLockHeld(snap *Snapshot, oneShot bool) bool {
	var rollbackManager *valuelog.Manager
	var acqShard int
	var acqPhase uint32
	acquisitionStarted := false
	db.rootReuseMu.RLock()
	// One capture-exit defer keeps the ordinary read on Go's open-coded path.
	// Nested cleanup preserves the original rollback, acquisition, unlock order
	// even when an original Manager cleanup panics.
	defer func() {
		defer db.rootReuseMu.RUnlock()
		if acquisitionStarted {
			defer db.endSnapshotAcquire(acqShard, acqPhase)
		}
		if rollbackManager != nil {
			rollbackManager.ReleaseSnapshotWrapper()
		}
	}()
	if db.closing.Load() || db.publicationPoisoned.Load() {
		return false
	}
	if snap.registryShardHint == snapshotShardHintUnset {
		snap.registryShardHint = registryHintFromSnapshot(snap)
	}
	acqShard = snapshotAcquireShard()
	acqPhase = db.beginSnapshotAcquire(acqShard)
	acquisitionStarted = true
	if db.closing.Load() {
		return false
	}

	view := db.snapshotViewRO.Load()
	if view == nil || view.idx == nil || view.state == nil {
		return false
	}
	idx := view.idx
	state := view.state
	vm := view.vlogManager
	vlogSet := state.ValueLogSet
	vlogNeedsPin := vlogSet != nil
	if oneShot && vlogSet != nil {
		if sizes, known := vlogSet.RetentionSizes(); known && sizes.FileCount == 0 {
			vlogNeedsPin = false
		}
	}
	if oneShot && !vlogNeedsPin {
		vm = nil
	}
	if vm != nil {
		if !vm.RetainSnapshotWrapper() {
			return false
		}
		rollbackManager = vm
	}
	if vlogNeedsPin {
		if vm == nil {
			return false
		}
		vm.Acquire(vlogSet)
	}

	var registryID int64
	if idx != nil {
		if idx.registry == nil {
			if vlogNeedsPin && vm != nil {
				_ = vm.Release(vlogSet)
			}
			return false
		}
		var registerErr error
		registryID, snap.registryShardHint, registerErr = idx.registry.RegisterWithHint(state.primaryRetentionCommitV5(), snap.registryShardHint)
		if registerErr != nil {
			if vlogNeedsPin && vm != nil {
				_ = vm.Release(vlogSet)
			}
			return false
		}
	}
	if state.primaryRoot != nil {
		if e := snap.acquirePrimaryRoot(idx, state.primaryRoot); e != nil {
			if registryID != 0 {
				idx.registry.Unregister(registryID)
			}
			if vlogNeedsPin && vm != nil {
				_ = vm.Release(vlogSet)
			}
			return false
		}
	}
	if state.LeafGenerations != nil {
		snap.leafGenerationIDs = state.LeafGenerations.GenerationOrder
		if state.LeafGenerations.PinSet != nil {
			snap.leafGenerationPinSet = state.LeafGenerations.PinSet
			if db.retainLeafGenerationPinSet(snap.leafGenerationPinSet) {
				snap.leafGenerationPinnedIDs = snap.leafGenerationIDs
			} else {
				snap.leafGenerationPinnedIDs = nil
			}
			snap.leafGenerationRefs = snap.leafGenerationRefs[:0]
		} else if len(state.LeafGenerations.PinRefs) == len(state.LeafGenerations.GenerationOrder) && len(state.LeafGenerations.PinRefs) > 0 {
			snap.leafGenerationRefs = append(snap.leafGenerationRefs[:0], state.LeafGenerations.PinRefs...)
			db.pinLeafGenerationRefs(snap.leafGenerationRefs)
			snap.leafGenerationPinnedIDs = snap.leafGenerationIDs
		} else {
			snap.leafGenerationRefs = snap.leafGenerationRefs[:0]
			db.pinLeafGenerationIDs(snap.leafGenerationIDs)
			snap.leafGenerationPinnedIDs = snap.leafGenerationIDs
		}
	} else {
		snap.leafGenerationIDs = nil
		snap.leafGenerationPinnedIDs = nil
		snap.leafGenerationRefs = snap.leafGenerationRefs[:0]
		snap.leafGenerationPinSet = nil
	}

	idx.retainWrapperBorrow()
	snap.indexWrapperBorrowed = true
	snap.db = db
	snap.idx = idx
	snap.state = state
	snap.vlogManager = vm
	snap.vlogWrapperBorrowed = vm != nil
	rollbackManager = nil
	snap.vlogPinned = vlogNeedsPin
	snap.systemRootPublishEpoch = view.systemRootPublishEpoch
	if oneShot && !vlogNeedsPin {
		// The reader must not access the empty Set after publication releases it.
		// state still retains the legacy DBState/empty wrapper until putRead;
		// it supplies scalar root state, not value-log reads or a Manager edge.
		snap.reader.reconfigure(nil, db.leafPageReadCache)
	} else {
		snap.reader.reconfigure(vlogSet, db.leafPageReadCache)
	}
	for i := range snap.rootTrees {
		snap.rootTrees[i].root = 0
		snap.rootTrees[i].tree.Reset(nil, nil, 0)
	}
	if cap(snap.rootTrees) > snapshotRootTreeRetainMax {
		snap.rootTrees = nil
	} else {
		snap.rootTrees = snap.rootTrees[:0]
	}
	snap.registryID = registryID
	if idx != nil {
		sameTree := snap.treePager == idx.pager &&
			snap.treeRoot == state.RootPageID
		if !sameTree {
			bindings := snap.reader.appendReadBindings()
			snap.tree.ResetAppendReadBindings(idx.pager, &bindings, state.RootPageID)
			snap.treePager = idx.pager
			snap.treeRoot = state.RootPageID
		}
	} else {
		if snap.treePager != nil || snap.treeRoot != 0 {
			snap.tree.Reset(nil, nil, 0)
			snap.treePager = nil
			snap.treeRoot = 0
		}
	}
	snap.tree.SetNegativeFilter(view.negativeFilter)
	// The private synchronous reader cannot publish an iterator or Snapshot
	// alias, and exported captures from acquireSnapshotWithValueLogPublicationLockHeld
	// are freshly allocated and not yet published. Plain atomic stores avoid
	// unnecessary mutex acquisition before publication.
	snap.closed.Store(false)
	snap.resetReadStripes()
	return true
}

func (db *DB) captureSnapshotBoundedWithValueLogPublicationLockHeld(snap *Snapshot, admit func(SnapshotAllocationSizes) error, bounded bool) (*Snapshot, error) {
	db.boundedSnapshotCaptureCount.Add(1)
	defer db.boundedSnapshotCaptureCount.Add(-1)
	db.boundedSnapshotCaptureMu.RLock()
	defer db.boundedSnapshotCaptureMu.RUnlock()
	db.rootReuseMu.RLock()
	defer db.rootReuseMu.RUnlock()
	if db.closing.Load() || db.publicationPoisoned.Load() {
		return nil, ErrClosed
	}
	// Sample the initial view under db.mu.RLock() after advertising this bounded
	// capture and acquiring boundedSnapshotCaptureMu.RLock(). Any wait-free
	// activate() either already published before this RLock or observes
	// boundedSnapshotCaptureCount > 0 under db.mu.Lock() and waits for
	// boundedSnapshotCaptureMu.Lock() until this capture completes.
	db.mu.RLock()
	view := db.snapshotViewRO.Load()
	db.mu.RUnlock()
	return db.captureSnapshotViewBoundedLocked(snap, admit, bounded, view, true)
}

// captureSnapshotViewBoundedLocked constructs from one explicit immutable tuple.
// The caller owns rootReuseMu and the tuple's original construction/teardown
// custody. Candidate receipts pass current=false before acceptance; they never
// rediscover a newer visible basis or acquire teardown recursively.
func (db *DB) captureSnapshotViewBoundedLocked(snap *Snapshot, admit func(SnapshotAllocationSizes) error, bounded bool, view *snapshotView, current bool) (*Snapshot, error) {
	acqShard := snapshotAcquireShard()
	acqPhase := db.beginSnapshotAcquire(acqShard)
	defer db.endSnapshotAcquire(acqShard, acqPhase)
	if current && db.closing.Load() {
		return nil, ErrClosed
	}

	if view == nil || view.idx == nil || view.state == nil {
		return nil, ErrClosed
	}
	idx := view.idx
	state := view.state
	vm := view.vlogManager
	managerBorrowAdopted := false

	if bounded && state.LeafGenerations != nil && len(state.LeafGenerations.GenerationOrder) != 0 && state.LeafGenerations.PinSet == nil {
		// The manual-view fallback creates tracker/ref arrays during capture. COW
		// uses only the already-published shared PinSet path.
		return nil, ErrSnapshotCapacity
	}
	if admit != nil {
		sizes := SnapshotAllocationSizes{Wrapper: uint64(unsafe.Sizeof(boundedSnapshot{}))}
		sizes.RegistryMetadata = db.valueLogIdentityPins.MetadataOwner()
		sizes.IdentityRegistry = db.valueLogIdentityPins
		if state.primaryRoot != nil {
			sizes.PrimaryRoot = uint64(unsafe.Sizeof(primaryStateRootV5{}))
			sizes.PrimaryMetadata = state.primaryRoot.arena.MetadataOwner()
		}
		if state.LeafGenerations != nil && state.LeafGenerations.PinSet != nil {
			sizes.PinSet = uint64(unsafe.Sizeof(leafGenerationPinSet{}))
			sizes.Refs = uint64(cap(state.LeafGenerations.PinSet.refs)) * uint64(unsafe.Sizeof((*leafGenerationPinRef)(nil)))
			sizes.IDs = uint64(cap(state.LeafGenerations.GenerationOrder)) * uint64(unsafe.Sizeof(uint64(0)))
			// Each referenced pin counter is retained, though the backend created it.
			sizes.PinRefCount = len(state.LeafGenerations.PinSet.refs)
			sizes.PinRef = uint64(unsafe.Sizeof(leafGenerationPinRef{}))
		}
		var known bool
		sizes.ValueLog, known = state.ValueLogSet.RetentionSizes()
		if !known {
			return nil, ErrSnapshotCapacity
		}
		if err := admit(sizes); err != nil {
			return nil, err
		}
	}
	if snap == nil {
		if bounded || admit != nil {
			snap = newBoundedSnapshot()
		} else {
			snap = db.snapPool.Get()
		}
	}
	if snap.registryShardHint == snapshotShardHintUnset {
		snap.registryShardHint = registryHintFromSnapshot(snap)
	}
	vlogSet := state.ValueLogSet
	vlogNeedsPin := vlogSet != nil
	if vlogNeedsPin {
		if vm == nil {
			return nil, ErrClosed
		}
	}

	// Revalidate and acquire original references under the existing state lock,
	// after external admission and before any capture reference effects. Every
	// replacing publisher also excludes this capture through rootReuseMu.
	// This is the same rootReuseMu -> db.mu order as original build groups.
	db.mu.RLock()
	if current && db.closing.Load() {
		db.mu.RUnlock()
		return nil, ErrClosed
	}
	if current && db.snapshotViewRO.Load() != view {
		db.mu.RUnlock()
		return nil, ErrSnapshotCapacity
	}
	var registryID int64
	if idx != nil {
		if idx.registry == nil {
			db.mu.RUnlock()
			return nil, ErrClosed
		}

		if bounded {
			registryID, snap.registryShardHint = idx.registry.RegisterFastWithHint(state.primaryRetentionCommitV5(), snap.registryShardHint)
		} else {
			var registerErr error
			registryID, snap.registryShardHint, registerErr = idx.registry.RegisterWithHint(state.primaryRetentionCommitV5(), snap.registryShardHint)
			if registerErr != nil {
				db.mu.RUnlock()
				return nil, registerErr
			}
		}
		if registryID == 0 {
			db.mu.RUnlock()
			return nil, ErrSnapshotCapacity
		}
	}
	if vm != nil {
		if !vm.RetainSnapshotWrapper() {
			if registryID != 0 {
				idx.registry.Unregister(registryID)
			}
			db.mu.RUnlock()
			return nil, ErrClosed
		}
		defer func() {
			if !managerBorrowAdopted {
				vm.ReleaseSnapshotWrapper()
			}
		}()
	}
	if state.primaryRoot != nil {
		if e := snap.acquirePrimaryRoot(idx, state.primaryRoot); e != nil {
			if registryID != 0 {
				idx.registry.Unregister(registryID)
			}
			db.mu.RUnlock()
			return nil, e
		}
	}
	// Existing state and root-reuse read locks retain this exact view.
	// Acquire VLog only after fallible reader-floor and PRIMARY admission;
	// refusal has no last-file cleanup to discard or retry. From here onward
	// capture performs only the already-admitted original reference setup.
	if vlogNeedsPin {
		vm.Acquire(vlogSet)
	}
	db.mu.RUnlock() // no leaf materialization or consumer callback under state lock
	if state.LeafGenerations != nil {
		snap.leafGenerationIDs = state.LeafGenerations.GenerationOrder
		if state.LeafGenerations.PinSet != nil {
			snap.leafGenerationPinSet = state.LeafGenerations.PinSet
			if db.retainLeafGenerationPinSet(snap.leafGenerationPinSet) {
				snap.leafGenerationPinnedIDs = snap.leafGenerationIDs
			} else {
				snap.leafGenerationPinnedIDs = nil
			}
			snap.leafGenerationRefs = snap.leafGenerationRefs[:0]
		} else if len(state.LeafGenerations.PinRefs) == len(state.LeafGenerations.GenerationOrder) && len(state.LeafGenerations.PinRefs) > 0 {
			snap.leafGenerationRefs = append(snap.leafGenerationRefs[:0], state.LeafGenerations.PinRefs...)
			db.pinLeafGenerationRefs(snap.leafGenerationRefs)
			snap.leafGenerationPinnedIDs = snap.leafGenerationIDs
		} else {
			snap.leafGenerationRefs = snap.leafGenerationRefs[:0]
			db.pinLeafGenerationIDs(snap.leafGenerationIDs)
			snap.leafGenerationPinnedIDs = snap.leafGenerationIDs
		}
	} else {
		snap.leafGenerationIDs = nil
		snap.leafGenerationPinnedIDs = nil
		snap.leafGenerationRefs = snap.leafGenerationRefs[:0]
		snap.leafGenerationPinSet = nil
	}

	idx.retainWrapperBorrow()
	snap.indexWrapperBorrowed = true
	snap.db = db
	snap.idx = idx
	snap.state = state
	snap.vlogManager = vm
	snap.vlogWrapperBorrowed = vm != nil
	managerBorrowAdopted = true
	snap.vlogPinned = vlogNeedsPin
	snap.systemRootPublishEpoch = view.systemRootPublishEpoch
	snap.reader.reconfigure(vlogSet, db.leafPageReadCache)
	for i := range snap.rootTrees {
		snap.rootTrees[i].root = 0
		snap.rootTrees[i].tree.Reset(nil, nil, 0)
	}
	if cap(snap.rootTrees) > snapshotRootTreeRetainMax {
		snap.rootTrees = nil
	} else {
		snap.rootTrees = snap.rootTrees[:0]
	}
	snap.registryID = registryID
	if idx != nil {
		sameTree := snap.treePager == idx.pager &&
			snap.treeRoot == state.RootPageID
		if !sameTree {
			bindings := snap.reader.appendReadBindings()
			snap.tree.ResetAppendReadBindings(idx.pager, &bindings, state.RootPageID)
			snap.treePager = idx.pager
			snap.treeRoot = state.RootPageID
		}
	} else {
		if snap.treePager != nil || snap.treeRoot != 0 {
			snap.tree.Reset(nil, nil, 0)
			snap.treePager = nil
			snap.treeRoot = 0
		}
	}
	snap.tree.SetNegativeFilter(view.negativeFilter)
	snap.noLazyStripes = bounded || admit != nil
	snap.iteratorMu.Lock()
	snap.closed.Store(false)
	snap.resetReadStripes()
	snap.iteratorMu.Unlock()
	return snap, nil
}

// AcquireStableSnapshot pins the current index generation against online
// vacuum namespace replacement. Close releases the maintenance pin only after
// every snapshot-bound reader has drained.
func (db *DB) AcquireStableSnapshot() *Snapshot {
	if db == nil {
		return nil
	}
	db.maintenanceMu.Lock()
	defer db.maintenanceMu.Unlock()
	snapshot := db.AcquireSnapshot()
	if snapshot == nil {
		return nil
	}
	db.stableIndexCaptures.Add(1)
	snapshot.stableIndexCapture = true
	snapshot.stableIndexCaptureCounter = &db.stableIndexCaptures
	return snapshot
}

// acquireStableSnapshotWithMaintenanceLockHeld captures the same stable-index
// lease as AcquireStableSnapshot when the caller already owns maintenanceMu.
// Maintenance operations must use this path to avoid recursively locking the
// non-reentrant maintenance gate during durable-root candidate preparation.
func (db *DB) acquireStableSnapshotWithMaintenanceLockHeld() *Snapshot {
	if db == nil {
		return nil
	}
	snapshot := db.AcquireSnapshot()
	if snapshot == nil {
		return nil
	}
	db.stableIndexCaptures.Add(1)
	snapshot.stableIndexCapture = true
	snapshot.stableIndexCaptureCounter = &db.stableIndexCaptures
	return snapshot
}

func (s *Snapshot) releaseLeafGenerationPins() {
	if s == nil {
		return
	}
	if s.db != nil {
		switch {
		case s.leafGenerationPinSet != nil:
			s.db.releaseLeafGenerationPinSet(s.leafGenerationPinSet)
		case len(s.leafGenerationRefs) > 0:
			s.db.unpinLeafGenerationRefs(s.leafGenerationRefs)
		case len(s.leafGenerationIDs) > 0:
			s.db.unpinLeafGenerationIDs(s.leafGenerationIDs)
		}
	}
	s.leafGenerationIDs = nil
	s.leafGenerationPinnedIDs = nil
	s.leafGenerationPinSet = nil
	clear(s.leafGenerationRefs)
	s.leafGenerationRefs = s.leafGenerationRefs[:0]
}

// MarkForegroundRead keeps a logical collection read active until this
// snapshot and every iterator bound to it have released their pinned state.
// Repeated calls on the same snapshot are idempotent.
func (s *Snapshot) MarkForegroundRead() {
	if s == nil {
		return
	}
	s.iteratorMu.Lock()
	if s.closed.Load() || s.snapshotBody == nil || s.foregroundReadMarked {
		s.iteratorMu.Unlock()
		return
	}
	s.foregroundReadMarked = true
	if s.db != nil {
		s.foregroundReadEnd = s.db.beginForegroundRead()
	}
	s.iteratorMu.Unlock()
}

// DetachForegroundRead ends this snapshot's automatic foreground lifetime
// without closing its pinned state. The snapshot remains marked so later
// collection helpers cannot accidentally reattach a permanent lease. Callers
// retaining the snapshot must bracket each actual operation with
// DB.BeginForegroundRead.
func (s *Snapshot) DetachForegroundRead() {
	if s == nil {
		return
	}
	s.iteratorMu.Lock()
	var end func()
	if s.snapshotBody != nil {
		end = s.foregroundReadEnd
		s.foregroundReadEnd = nil
	}
	s.iteratorMu.Unlock()
	if end != nil {
		end()
	}
}

// Close releases the snapshot.
func (s *Snapshot) Close() error {
	return s.closeRead(false)
}

// CloseAndResetInline closes a caller-owned Snapshot initialized via
// DB.AcquireSnapshotInto and resets *s to the zero value if and only if
// cleanup finalized cleanly with no error, no adopted cleanup completion, and
// no remaining readers or iterators. Callers may reuse the storage backing s
// only when reusable is true.
func (s *Snapshot) CloseAndResetInline() (reusable bool, err error) {
	if s == nil {
		return false, nil
	}
	reusable, err = s.closeReadWithReusable(false)
	if reusable {
		*s = Snapshot{}
	}
	return reusable, err
}

// The private branch is used only by oneShotRead, which exposes no Snapshot,
// iterator or completion callback. Both branches drain the same finalizer.
func (s *Snapshot) closeRead(oneShot bool) error {
	_, err := s.closeReadWithReusable(oneShot)
	return err
}

func (s *Snapshot) closeReadWithReusable(oneShot bool) (bool, error) {
	if s == nil {
		return false, nil
	}
	if !oneShot {
		s.iteratorMu.Lock()
	}
	if s.closed.Load() {
		if !oneShot {
			s.iteratorMu.Unlock()
		}
		return false, nil
	}
	s.closed.Store(true)
	readStripesZero := s.markReadStripesClosedAndCheckZero()
	if !oneShot {
		s.invalidateBoundIteratorsLocked()
		return s.finalizeCloseReadLockedWithReusable(false, readStripesZero)
	}
	return s.finalizeCloseReadLockedWithReusable(true, readStripesZero)
}

func (s *Snapshot) finalizeCloseIfUnreferenced() error {
	return s.finalizeCloseRead(false)
}

func (s *Snapshot) finalizeCloseRead(oneShot bool) error {
	if !oneShot {
		s.iteratorMu.Lock()
	}
	_, err := s.finalizeCloseReadLockedWithReusable(oneShot, s.allReadStripesClosedAndZero())
	return err
}

func (s *Snapshot) finalizeCloseReadLockedWithReusable(oneShot bool, readStripesZero bool) (bool, error) {
	if s.snapshotBody == nil {
		if s.finalized.Load() {
			if !oneShot {
				s.iteratorMu.Unlock()
			}
			return false, nil
		}
		s.finalized.Store(true)
		s.cleanupFinished = true
		completion := s.cleanupCompletion
		s.cleanupCompletion = nil
		if !oneShot {
			s.iteratorMu.Unlock()
		}
		if completion != nil {
			completion.SnapshotCleanupCompleted(nil)
		}
		return false, nil
	}
	if len(s.iterators) != 0 || !readStripesZero || s.finalized.Load() {
		if !oneShot {
			s.iteratorMu.Unlock()
		}
		return false, nil
	}
	s.finalized.Store(true)
	originalIndex, originalDB := s.idx, s.db
	originalManager, managerBorrowed := s.vlogManager, s.vlogWrapperBorrowed
	indexBorrowed := s.indexWrapperBorrowed
	s.indexWrapperBorrowed = false
	pagerCompletion := s.stablePagerCompletion
	s.stablePagerCompletion = nil
	endForegroundRead := s.foregroundReadEnd
	s.foregroundReadEnd = nil
	s.foregroundReadMarked = false
	if !oneShot {
		s.iteratorMu.Unlock()
	}
	var err error
	primaryCleanupErr := s.primaryRebindErr
	if s.primaryRoot != nil && primaryCleanupErr == nil {
		arena := s.primaryRoot.arena
		if s.primaryMetadata == nil {
			_, primaryCleanupErr = arena.Drop(s.primaryRoot.ref, nil)
		} else {
			_, primaryCleanupErr = arena.DropToReleaseQueue(s.primaryRoot.ref, &s.primaryRelease, nil)
			if primaryCleanupErr == nil {
				for {
					ready, progress, e := arena.ReleaseQueueStep(&s.primaryRelease, nil)
					if e != nil || !ready {
						primaryCleanupErr = errors.Join(e, rootpublication.ErrResourceOwnership)
						break
					}
					if !progress {
						break
					}
				}
			}
			if primaryCleanupErr != nil {
				primaryCleanupErr = errors.Join(primaryCleanupErr, arena.PreserveOrdinaryReleaseQueue(&s.primaryRelease))
			}
		}
		err = errors.Join(err, primaryCleanupErr)
		if primaryCleanupErr == nil {
			s.primaryRoot = nil
		}
	}
	err = errors.Join(err, primaryCleanupErr)
	if s.vlogPinned && s.state != nil && s.state.ValueLogSet != nil && s.vlogManager != nil {
		if relErr := s.vlogManager.Release(s.state.ValueLogSet); relErr != nil {
			err = errors.Join(err, relErr)
			// DB discovery may already be withdrawn. Retain the SAME original
			// Manager receipt before this last borrower can lose its aliases,
			// including DATA-only snapshots without a PRIMARY physical owner.
			// Release has finished its Manager/File locks before entering DB.
			if s.db != nil {
				s.db.retainOriginalCleanupError(s.vlogManager.CleanupError())
			}
		}
	}
	if s.idx != nil {
		if s.registryID != 0 {
			s.idx.registry.Unregister(s.registryID)
		}
		if s.db != nil {
			if s.db.idx.Load() != s.idx {
				s.db.maybeReleaseRetiredIndex(s.idx)
			}
		}
	}
	s.releaseLeafGenerationPins()
	if s.stableIndexCapture && s.stableIndexCaptureCounter != nil && !s.stableIndexCaptureTransferred {
		s.stableIndexCaptureCounter.Add(-1)
	}
	if s.stableIndexCapture {
		s.stableIndexCapture = false
	}
	s.stableIndexCaptureCounter = nil
	if endForegroundRead != nil {
		endForegroundRead()
	}
	var primaryOwnerCompletion primaryRuntimeDisposalCompletionV6
	if owner := s.primaryOwner; owner != nil {
		if err != nil {
			// Failed original cleanup keeps this existing physical edge and exact
			// Snapshot payload on the same owner; a Close request is not disposal.
			owner.retainFailedSnapshot(s, err)
		} else {
			consumed, debt, completion, releaseErr := owner.releaseOriginalWithOutcome()
			if consumed && !debt {
				s.primaryOwner = nil
				primaryOwnerCompletion = completion
			}
			err = releaseErr
			if !consumed || debt {
				owner.retainFailedSnapshot(s, releaseErr)
			}
		}
	}
	// The original pager callback can perform the actual last physical action.
	// Keep this SAME enrollment live through that outcome and alias scrub.
	metadata := s.primaryMetadata
	if metadata != nil {
		s.primaryMetadata = nil
		s.primaryRelease = primaryarena.ReleaseQueue{}
	}
	// Success includes actual exported-handle scrub, not just claiming the
	// finalizer. Failed cleanup retains the exact wrapper with its debt owner.
	if err == nil && s.db != nil {
		s.db.snapPool.putRead(s, oneShot)
	}
	if pagerCompletion != nil {
		err = pagerCompletion.snapshotFinalized(err)
	}
	if err == nil && managerBorrowed {
		s.vlogManager = nil
		s.vlogWrapperBorrowed = false
		originalManager.ReleaseSnapshotWrapper()
	}
	metadata.CloseAfterCleanup(err)
	if indexBorrowed {
		generationMetadata, generationCharge, generationErr := originalIndex.releaseWrapperBorrowCompletionV6(s, err)
		if generationErr != nil && originalDB != nil {
			originalDB.retainOriginalCleanupError(&originalIndex.closeFailure)
		}
		err = errors.Join(err, generationErr)
		originalIndex = nil
		if generationCharge != 0 {
			generationMetadata.RemovePending(generationCharge)
		}
	}
	var pooledBody *snapshotBody
	// Publish actual completion after alias scrub and every original callback's
	// available final action. Private postcapture refusal can adopt while this
	// same finalizer is running, or consume its retained exact outcome afterward.
	if !oneShot {
		s.iteratorMu.Lock()
	}
	if err == nil && !oneShot && s.bodyPooled && s.snapshotBody != nil {
		pooledBody = s.snapshotBody
		s.snapshotBody = nil
	}
	reusable := err == nil && !oneShot && s.bodyPooled && s.snapshotBody == nil && !s.cleanupCompletionAdopted
	s.cleanupFinished, s.cleanupErr = true, err
	completion := s.cleanupCompletion
	s.cleanupCompletion = nil
	if !oneShot {
		s.iteratorMu.Unlock()
	}
	if pooledBody != nil {
		putSnapshotBody(pooledBody)
	}
	if completion != nil {
		completion.SnapshotCleanupCompleted(err)
		if err == nil && originalManager != nil {
			// A cleanup completion (such as cowBackendBasis) can hold identity
			// pins on the same segments that Release() just unreferenced above.
			// Now that the completion succeeded and released its pins, reap any
			// newly unpinned zombies synchronously instead of waiting for the
			// asynchronous retry backoff timer.
			_ = originalManager.RemoveUnpinnedZombies()
		}
	}
	s = nil
	primaryOwnerCompletion.complete()
	return reusable, err
}

// Open opens the database.
func Open(opts Options) (*DB, error) {
	return open(opts, false)
}

// OpenForNativeSemanticOwner opens the backend for a public native COW owner.
// Recovery runs before that owner can bind its in-memory semantic bridge.
func OpenForNativeSemanticOwner(opts Options) (*DB, error) {
	return open(opts, true)
}

func open(opts Options, nativeSemanticOwner bool) (*DB, error) {
	if opts.NegativeLookupFilterBytes < 0 || opts.NegativeLookupFilterBytes > 64<<20 || (opts.NegativeLookupFilterBytes > 0 && opts.NegativeLookupFilterBytes < 8) {
		return nil, errors.New("negative lookup filter budget must be zero or 8 bytes through 64 MiB")
	}
	if opts.Dir == "" {
		return nil, errors.New("db dir required")
	}
	if err := ValidateDurabilityProfileGate(opts.Dir, opts.ResolvedProfile); err != nil {
		return nil, err
	}
	if opts.IgnoreFormatConfig {
		requiresCommandWAL, err := CommandWALRequiredFeatureEnabled(opts.Dir)
		if err != nil {
			return nil, err
		}
		opts.CommandWAL = opts.CommandWAL || requiresCommandWAL
	} else {
		if cfg, ok, err := LoadFormatConfig(opts.Dir); err != nil {
			return nil, err
		} else if ok {
			opts.CommandWAL = opts.CommandWAL || cfg.RequiresCommandWALV1()
			cfg.ApplyIndexFormatToOptions(&opts)
		}
	}
	if opts.ChunkSize == 0 {
		opts.ChunkSize = defaultChunkSize
	}
	if opts.KeepRecent == 0 {
		opts.KeepRecent = KeepRecent
	}
	if opts.LeafFillTargetPPM == 0 {
		opts.LeafFillTargetPPM = 1_000_000
	}
	if opts.InternalFillTargetPPM == 0 {
		opts.InternalFillTargetPPM = 1_000_000
	}
	if opts.MaintenanceOpsPerCoalesce == 0 {
		opts.MaintenanceOpsPerCoalesce = defaultMaintenanceOpsPerCoalesce
	} else if opts.MaintenanceOpsPerCoalesce < 0 {
		opts.MaintenanceOpsPerCoalesce = 0
	}
	if opts.PruneInterval == 0 {
		opts.PruneInterval = 250 * time.Millisecond
	}
	if opts.PruneMaxPages == 0 {
		opts.PruneMaxPages = 4096
	}
	if opts.PruneMaxDuration == 0 {
		opts.PruneMaxDuration = 25 * time.Millisecond
	}
	NormalizeFlushAdmissionOptions(&opts)
	if opts.FlushApplyMinEntries <= 0 {
		opts.FlushApplyMinEntries = defaultFlushApplyMinEntries
	}
	if opts.FlushApplyMinSpans <= 0 {
		opts.FlushApplyMinSpans = defaultFlushApplyMinSpans
	}
	if opts.FlushApplyMinBytes <= 0 {
		opts.FlushApplyMinBytes = defaultFlushApplyMinBytes
	}
	if opts.FreelistRegionRadius < 0 {
		opts.FreelistRegionPages = 0
		opts.FreelistRegionRadius = 0
	} else if opts.FreelistRegionPages > 0 || opts.FreelistRegionRadius > 0 {
		if opts.FreelistRegionPages == 0 {
			opts.FreelistRegionPages = 8192
		}
		if opts.FreelistRegionRadius == 0 {
			opts.FreelistRegionRadius = 1
		}
	} else if !opts.PreferAppendAlloc {
		opts.FreelistRegionPages = 8192
		opts.FreelistRegionRadius = 1
	}
	if opts.ValueLog.Compression == 0 {
		opts.ValueLog.Compression = ValueLogCompressionAuto
	}
	if opts.IndexOuterLeavesInValueLog && opts.IndexInternalBaseDelta {
		// Leaf refs encode value-log pointers in internal child IDs, which are
		// incompatible with internal base-delta child ID encodings. Enforce the
		// effective behavior early so Options and persisted format config remain
		// consistent.
		opts.IndexInternalBaseDelta = false
	}

	if err := validateOptions(opts); err != nil {
		return nil, err
	}
	patriciaFeature, err := validateFreelistTopologyGateV2(opts.Dir)
	if err != nil {
		return nil, err
	}
	warnInsecureDir(opts.Dir, opts.NotifyError)
	if err := ensureNoLegacyMixedWALValueSegments(opts.Dir); err != nil {
		return nil, err
	}

	if opts.ReadOnly {
		return openReadOnly(opts)
	}

	if err := ensureStorageLayoutDirs(opts.Dir); err != nil {
		return nil, err
	}

	lock, err := lockfile.Acquire(filepath.Join(opts.Dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	if !patriciaFeature {
		// Recheck under the store lock before persisting a fresh-store marker.
		hasFormat, gateErr := validateFreelistTopologyGateV2(opts.Dir)
		if gateErr != nil {
			_ = lock.Close()
			return nil, gateErr
		}
		if !hasFormat {
			if configErr := saveFreshFreelistFormatConfig(opts, nativeSemanticOwner); configErr != nil {
				_ = lock.Close()
				return nil, configErr
			}
		}
	}
	db, err := openWithLock(opts, lock, nativeSemanticOwner)
	if err != nil {
		if !recoveryCleanupOwnsLockV6(err, lock) {
			err = errors.Join(err, lock.Close())
		}
		return nil, err
	}
	return db, nil
}

func validateOptions(opts Options) error {
	if _, err := resolveLeafPageReadCacheEntries(opts.LeafPageReadCacheEntries); err != nil {
		return err
	}
	switch opts.LeafPageReadCacheWriteAdmission {
	case LeafPageReadCacheWriteAdmissionImmediate, LeafPageReadCacheWriteAdmissionAdaptive:
	default:
		return fmt.Errorf("treedb: invalid leaf page read cache write admission policy %d", opts.LeafPageReadCacheWriteAdmission)
	}
	if !opts.FlushAdmissionPolicy.Valid() {
		return fmt.Errorf("treedb: invalid flush admission policy %d", opts.FlushAdmissionPolicy)
	}
	if err := validateResolvedDurabilityProfile(opts); err != nil {
		return err
	}
	if opts.ReadOnly {
		// Read-only opens never mutate on-disk state, so "unsafe" write options do
		// not apply.
		return nil
	}
	if len(opts.ValueLog.RemoteSegments) > 0 && !opts.ValueLog.AllowHybridRemoteReadWrite {
		return errors.New("treedb: ValueLog.RemoteSegments requires ReadOnly mode or ValueLog.AllowHybridRemoteReadWrite")
	}
	if len(opts.RemoteColumnAssets) > 0 && !opts.ValueLog.AllowHybridRemoteReadWrite {
		return errors.New("treedb: RemoteColumnAssets requires ReadOnly mode or ValueLog.AllowHybridRemoteReadWrite")
	}
	switch opts.Durability {
	case DurabilityDurable, DurabilityWALOnRelaxed, DurabilityWALOffRelaxed:
	default:
		return fmt.Errorf("treedb: invalid durability mode %d", opts.Durability)
	}
	if opts.CommandWAL && opts.Durability == DurabilityWALOffRelaxed {
		return fmt.Errorf("%w: WAL-off durability is incompatible with command WAL", ErrCommandWALUnsupported)
	}
	switch opts.ValueLog.ReadIntegrity {
	case IntegrityVerify, IntegritySkipChecksums:
	default:
		return fmt.Errorf("treedb: invalid value-log integrity mode %d", opts.ValueLog.ReadIntegrity)
	}
	switch opts.ValueLog.Compression {
	case 0:
		// Unset/default mode is allowed for backward-compatible behavior.
	case ValueLogCompressionOff, ValueLogCompressionBlock, ValueLogCompressionDict, ValueLogCompressionAuto:
	default:
		return fmt.Errorf("treedb: invalid value-log compression mode %d", opts.ValueLog.Compression)
	}
	switch opts.ValueLog.BlockCodec {
	case ValueLogBlockSnappy, ValueLogBlockLZ4, ValueLogBlockZSTD, ValueLogBlockMinLZ:
	default:
		return fmt.Errorf("treedb: invalid value-log block codec %d", opts.ValueLog.BlockCodec)
	}
	if opts.ValueLog.BlockTargetCompressedBytes < 0 {
		return fmt.Errorf("treedb: invalid value-log block target compressed bytes %d", opts.ValueLog.BlockTargetCompressedBytes)
	}
	if opts.ValueLog.BlockTargetCompressedBytes > 0 {
		const (
			minBlockTargetCompressedBytes = 256
			maxBlockTargetCompressedBytes = 1 << 20
		)
		if opts.ValueLog.BlockTargetCompressedBytes < minBlockTargetCompressedBytes || opts.ValueLog.BlockTargetCompressedBytes > maxBlockTargetCompressedBytes {
			return fmt.Errorf("treedb: value-log block target compressed bytes out of range [%d,%d]: %d", minBlockTargetCompressedBytes, maxBlockTargetCompressedBytes, opts.ValueLog.BlockTargetCompressedBytes)
		}
	}
	if opts.ValueLog.IncompressibleHoldBytes < 0 {
		return fmt.Errorf("treedb: invalid value-log incompressible hold bytes %d", opts.ValueLog.IncompressibleHoldBytes)
	}
	if opts.ValueLog.IncompressibleProbeIntervalBytes < 0 {
		return fmt.Errorf("treedb: invalid value-log incompressible probe interval bytes %d", opts.ValueLog.IncompressibleProbeIntervalBytes)
	}
	switch opts.ValueLog.AutoPolicy {
	case ValueLogAutoThroughput, ValueLogAutoBalanced, ValueLogAutoSize:
	default:
		return fmt.Errorf("treedb: invalid value-log auto policy %d", opts.ValueLog.AutoPolicy)
	}
	switch opts.ValueLog.Generational.Policy {
	case ValueLogGenerationDefault, ValueLogGenerationOff, ValueLogGenerationHotWarmCold:
	default:
		return fmt.Errorf("treedb: invalid value-log generation policy %d", opts.ValueLog.Generational.Policy)
	}
	if opts.ValueLog.Generational.HotSegmentTargetBytes < 0 {
		return fmt.Errorf("treedb: invalid value-log generational hot segment target bytes %d", opts.ValueLog.Generational.HotSegmentTargetBytes)
	}
	if opts.ValueLog.Generational.LeafSegmentTargetBytes < 0 {
		return fmt.Errorf("treedb: invalid value-log generational leaf segment target bytes %d", opts.ValueLog.Generational.LeafSegmentTargetBytes)
	}
	if opts.ValueLog.Generational.WarmSegmentTargetBytes < 0 {
		return fmt.Errorf("treedb: invalid value-log generational warm segment target bytes %d", opts.ValueLog.Generational.WarmSegmentTargetBytes)
	}
	if opts.ValueLog.Generational.ColdSegmentTargetBytes < 0 {
		return fmt.Errorf("treedb: invalid value-log generational cold segment target bytes %d", opts.ValueLog.Generational.ColdSegmentTargetBytes)
	}
	if opts.ValueLog.Generational.RewriteBudgetBytesPerSec < 0 {
		return fmt.Errorf("treedb: invalid value-log generational rewrite budget bytes/sec %d", opts.ValueLog.Generational.RewriteBudgetBytesPerSec)
	}
	if opts.ValueLog.Generational.RewriteBudgetRecordsPerSec < 0 {
		return fmt.Errorf("treedb: invalid value-log generational rewrite budget records/sec %d", opts.ValueLog.Generational.RewriteBudgetRecordsPerSec)
	}
	if opts.ValueLog.Generational.RewriteTriggerTotalBytes < 0 {
		return fmt.Errorf("treedb: invalid value-log generational rewrite trigger total bytes %d", opts.ValueLog.Generational.RewriteTriggerTotalBytes)
	}
	if opts.ValueLog.Generational.RewriteTriggerChurnPerSec < 0 {
		return fmt.Errorf("treedb: invalid value-log generational rewrite trigger churn/sec %d", opts.ValueLog.Generational.RewriteTriggerChurnPerSec)
	}
	if opts.ValueLog.Generational.RewriteMinSegmentAge < 0 {
		return fmt.Errorf("treedb: invalid value-log generational rewrite min segment age %s", opts.ValueLog.Generational.RewriteMinSegmentAge)
	}
	seenDomains := make(map[string]struct{}, len(opts.ValueLog.DomainInlineThresholds))
	for i := range opts.ValueLog.DomainInlineThresholds {
		d := opts.ValueLog.DomainInlineThresholds[i]
		if len(d.Prefix) == 0 {
			return fmt.Errorf("treedb: value-log domain threshold[%d] has empty prefix", i)
		}
		if d.InlineThreshold < 0 {
			return fmt.Errorf("treedb: value-log domain threshold[%d] has negative inline threshold %d", i, d.InlineThreshold)
		}
		key := string(d.Prefix)
		if _, dup := seenDomains[key]; dup {
			return fmt.Errorf("treedb: duplicate value-log domain threshold prefix %q", d.Prefix)
		}
		seenDomains[key] = struct{}{}
	}
	return nil
}

func applyValueLogGroupedFrameCacheOptions(vm *valuelog.Manager, opts ValueLogOptions) {
	if vm == nil {
		return
	}
	if opts.GroupedFrameCacheEntries < 0 || opts.GroupedFrameCacheMaxBytes < 0 {
		vm.SetGroupedFrameCacheEntries(0)
		vm.SetGroupedFrameCacheMaxBytes(0)
		return
	}
	if opts.GroupedFrameCacheEntries > 0 {
		vm.SetGroupedFrameCacheEntries(opts.GroupedFrameCacheEntries)
	}
	if opts.GroupedFrameCacheMaxBytes > 0 {
		vm.SetGroupedFrameCacheMaxBytes(opts.GroupedFrameCacheMaxBytes)
	}
}

// ShareValueLogGroupedFrameCacheBudget attaches dst to this DB's value-log
// manager grouped-frame cache budget and configuration so layered readers
// (such as caching.DB.valueLogReader) enforce a single combined heap budget
// instead of duplicating cache retention.
func (db *DB) ShareValueLogGroupedFrameCacheBudget(dst *valuelog.Manager) {
	if db == nil || dst == nil || db.valueLogManager == nil {
		return
	}
	dst.ShareGroupedFrameCacheBudget(db.valueLogManager)
}

func resolveInlineThresholdAndAdaptive(opts Options) (*adaptive.Controller, int) {
	inlineThreshold := page.DefaultInlineThreshold
	adaptiveCtrl := adaptive.New()
	if opts.ValueLog.PointerThreshold > 0 {
		inlineThreshold = opts.ValueLog.PointerThreshold
		adaptiveCtrl = nil
	}
	if opts.ValueLog.ForcePointers {
		inlineThreshold = 0
		adaptiveCtrl = nil
	}
	return adaptiveCtrl, inlineThreshold
}

func openWithLock(opts Options, lock *lockfile.Lock, nativeSemanticOwner bool) (result *DB, retErr error) {
	valueLogIdentityPins := rootpublication.NewIdentityPinRegistry()
	registryTransferred := false
	defer func() {
		if !registryTransferred {
			valueLogIdentityPins.Close()
		}
	}()
	requiresDependencyDirectory, err := requiredFormatFeatureEnabled(opts.Dir, RequiredFeatureDependencyDirectoryV2)
	if err != nil {
		return nil, err
	}
	systemPagerLeaves, err := requiredFormatFeatureEnabled(opts.Dir, RequiredFeatureSystemPagerLeaves)
	if err != nil {
		return nil, err
	}
	if opts.ReadOnly {
		return nil, errors.New("BUG: treedb: openWithLock called with read-only options")
	}
	if err := recoverIndexSwapWithRegistryV6(opts.Dir, valueLogIdentityPins, lock); err != nil {
		return nil, err
	}
	if err := cleanupLeafGenerationPackStagingDirs(resolveStorageLayout(opts.Dir).leafVLogDir); err != nil {
		return nil, err
	}

	db := &DB{dir: opts.Dir, lock: lock, valueLogIdentityPins: valueLogIdentityPins, ownedFinishGuardV6: &OwnedCallbackCloseGuard{}}
	gen, err := newStartupIndexGeneration(db, lock)
	if err != nil {
		return nil, err
	}
	defer func() {
		if result != nil && retErr == nil {
			gen.finishStartupSuccess()
		} else {
			metadata, charge, err := gen.finishStartupFailure(retErr, true)
			gen = nil
			retErr = err
			if metadata != nil && charge != 0 {
				metadata.RemovePending(charge)
			}
		}
	}()
	ghostManager, err := newIndexGhostManager(valueLogIdentityPins.MetadataOwner())
	if err != nil {
		return nil, err
	}
	db.ghostManager = ghostManager

	idxPath := filepath.Join(opts.Dir, "index.db")
	p, err := pager.OpenWithOptions(idxPath, opts.ChunkSize, pager.OpenOptions{
		MmapPopulate:   opts.PagerMmapPopulate,
		PrefetchOnRead: opts.PagerPrefetchOnRead,
	})
	if err != nil {
		return nil, err
	}
	gen.pager = p
	if opts.PagerSyncConcurrency > 0 {
		p.SetSyncConcurrency(opts.PagerSyncConcurrency)
	}
	p.SetVerifyOnRead(opts.VerifyOnRead)

	var frameCipher *crypto.FrameCipher
	if opts.EncryptionKeyRing != nil {
		var fcErr error
		frameCipher, fcErr = crypto.NewFrameCipher(opts.EncryptionKeyRing)
		if fcErr != nil {
			return nil, fcErr
		}
	}

	layout := resolveStorageLayout(opts.Dir)
	vm, err := valuelog.NewManagerForBoundedRecoveryWithStableResourcePinRegistry(layout.valueVLogDir, valueLogIdentityPins)
	if err != nil {
		return nil, err
	}
	dirCipherRegistered := false
	if frameCipher != nil {
		vm.SetCipher(frameCipher)
		crypto.RegisterDirCipher(opts.Dir, frameCipher)
		dirCipherRegistered = true
	}
	dirCipherTransferred := false
	defer func() {
		if dirCipherRegistered && !dirCipherTransferred {
			crypto.UnregisterDirCipher(opts.Dir)
		}
	}()
	gen.startupManager, db.valueLogManager = vm, vm
	if err := vm.AddScanDirForBoundedRecovery(layout.leafVLogDir); err != nil {
		return nil, err
	}
	if len(opts.ValueLog.RemoteSegments) > 0 {
		if err := registerRemoteValueLogSegments(vm, opts.Dir, opts.ValueLog.RemoteSegments); err != nil {
			return nil, err
		}
		if err := validateHybridRemoteSegmentSeqHeadroom(vm); err != nil {
			return nil, err
		}
	}
	remoteColAssets, remoteColUnregs, err := registerRemoteColumnAssets(opts.Dir, opts.RemoteColumnAssets)
	if err != nil {
		return nil, err
	}
	remoteColTransferred := false
	defer func() {
		if !remoteColTransferred {
			for _, unreg := range remoteColUnregs {
				if unreg != nil {
					_ = unreg()
				}
			}
		}
	}()
	vm.SetDisableReadChecksum(opts.ValueLog.ReadIntegrity == IntegritySkipChecksums)
	vm.SetCurrentWritableMmapEnabled(opts.ValueLog.CurrentWritableMmap)
	applyValueLogGroupedFrameCacheOptions(vm, opts.ValueLog)
	vm.SetMultiCurrentWritableLane(valuelog.ReservedLeafLogLaneID, opts.IndexOuterLeavesInValueLog)
	dictLookup := opts.ValueLog.DictLookup
	if dictLookup == nil {
		dictLookup = db.LookupSystemDictBytes
	}
	vm.SetDictLookup(dictLookup)
	templateLookup := opts.ValueLog.TemplateLookup
	if templateLookup == nil && opts.ValueLog.TemplateMode != template.TemplateOff {
		templateLookup = db.LookupSystemTemplateDef
	}
	templateDecodeOpts := normalizeTemplateDecodeOptions(opts.ValueLog)
	vm.SetTemplateLookup(templateLookup, templateDecodeOpts)

	alloc := freelist.New(p, 0)
	alloc.SetPreferAppend(opts.PreferAppendAlloc)
	alloc.SetFreelistRegion(opts.FreelistRegionPages, opts.FreelistRegionRadius)

	z := zipper.New(p, alloc)

	gen.allocator, gen.zipper = alloc, z

	adaptiveCtrl, inlineThreshold := resolveInlineThresholdAndAdaptive(opts)
	flushApplyConcurrency := normalizeFlushApplyConcurrency(opts.FlushApplyConcurrency)
	var flushApplyWorkerPool *zipper.ApplyWorkerPool
	if flushApplyConcurrency > 1 {
		flushApplyWorkerPool = zipper.NewApplyWorkerPool(flushApplyConcurrency)
	}

	*db = DB{
		ownedFinishGuardV6:                     db.ownedFinishGuardV6,
		commandWALReplayNativeCollectionLayout: nativeSemanticOwner,
		dependencyDirectoryRequiredFeature:     requiresDependencyDirectory,

		valueLogManager:                vm,
		frameCipher:                    frameCipher,
		valueLogIdentityPins:           valueLogIdentityPins,
		lock:                           lock,
		adaptive:                       adaptiveCtrl,
		keepRecent:                     opts.KeepRecent,
		valueLogCompression:            opts.ValueLog.Compression,
		valueLogAutoPolicy:             opts.ValueLog.AutoPolicy,
		valueLogBlockCodec:             opts.ValueLog.BlockCodec,
		allowOuterLeafZSTD:             opts.ValueLog.AllowOuterLeafZSTD,
		valueLogDictLookup:             dictLookup,
		valueLogDictCurrentForClass:    opts.ValueLog.DictCurrentForClass,
		valueLogDictLeafPayloadMode:    opts.ValueLog.DictLeafPayloadMode,
		valueLogDictPut:                opts.ValueLog.DictPut,
		valueLogDictSetCurrentForClass: opts.ValueLog.DictSetCurrentForClass,
		valueLogDictSetLeafPayloadMode: opts.ValueLog.DictSetLeafPayloadMode,
		valueLogDictPublishRewriteLeaf: opts.ValueLog.DictPublishRewriteLeaf,
		defaultTemplateDecodeOpts:      templateDecodeOpts,
		valueLogDomainThresholds:       NormalizeValueLogDomainThresholds(opts.ValueLog.DomainInlineThresholds),
		leafFillTargetPPM:              opts.LeafFillTargetPPM,
		internalFillTargetPPM:          opts.InternalFillTargetPPM,
		leafPrefixCompression:          opts.LeafPrefixCompression,
		indexColumnarLeaves:            opts.IndexColumnarLeaves,
		indexPackedValuePtr:            opts.IndexPackedValuePtr,
		indexInternalBaseDelta:         opts.IndexInternalBaseDelta,
		indexInternalPrefixCompression: opts.IndexInternalPrefixCompression,
		indexInternalCompactChildRefs:  opts.IndexInternalCompactChildRefs,
		indexShortestSeparators:        opts.IndexShortestSeparators,
		indexOuterLeavesInValueLog:     opts.IndexOuterLeavesInValueLog,
		indexSystemLeavesInPager:       systemPagerLeaves,
		indexAdaptiveLeafEncoding:      opts.IndexAdaptiveLeafEncoding,
		piggybackCompaction:            !opts.DisablePiggybackCompaction,
		maintenanceOpsPerCoalesce:      opts.MaintenanceOpsPerCoalesce,
		flushAdmission:                 FlushAdmissionDecisionForOptions(opts),
		flushApplyConcurrency:          flushApplyConcurrency,
		flushApplyMinEntries:           opts.FlushApplyMinEntries,
		flushApplyMinSpans:             opts.FlushApplyMinSpans,
		flushApplyMinBytes:             opts.FlushApplyMinBytes,
		flushApplySpanNative:           opts.FlushApplySpanNative,
		flushApplyWorkerPool:           flushApplyWorkerPool,
		dir:                            opts.Dir,
		allowHybridRemoteReadWrite:     opts.ValueLog.AllowHybridRemoteReadWrite,
		commandWALDir:                  layout.walDir,
		columnAssetRootDir:             layout.columnAssetDir,
		remoteColumnAssets:             remoteColAssets,
		remoteColumnUnregisters:        remoteColUnregs,
		chunkSize:                      opts.ChunkSize,
		preferAppendAlloc:              opts.PreferAppendAlloc,
		freelistRegionPages:            opts.FreelistRegionPages,
		freelistRegionRadius:           opts.FreelistRegionRadius,
		durability:                     opts.Durability,
		resolvedProfile:                opts.ResolvedProfile,
		deprecatedProfileAlias:         opts.DeprecatedProfileAlias,
		rootPublicationFixedDelay:      opts.rootPublicationFixedDelay,
		commandWAL:                     opts.CommandWAL,
		commandWALStatsScan:            opts.CommandWALStatsScan,
		walMaxSegmentBytes:             opts.WALMaxSegmentBytes,
		commandWALSegmentTargetBytes:   opts.CommandWALSegmentTargetBytes,
		policy: WritePolicy{
			InlineThreshold: inlineThreshold,
			FlushThreshold:  opts.FlushThreshold,
		},

		idxAll:  map[uint64]*indexGen{gen.id: gen},
		idxNext: gen.id + 1,

		snapPool:     NewSnapshotPool(),
		ghostManager: ghostManager,
		notifyError:  opts.NotifyError,
	}
	registryTransferred = true
	vm.SetDeferredDeletionSync(func(dir string, resource durabilitycut.Resource) error {
		return db.syncDeletionNamespaceDirectoryOrPoison(
			dir,
			resource,
			"treedb: sync deferred value-log deletion namespace",
		)
	})
	db.initializeLeafGenerationManifestStore(layout.leafVLogDir, valueLogIdentityPins)
	db.ghostManager.start(db)
	db.idx.Store(gen)
	gen.startupConstructed = true
	dirCipherTransferred = true
	remoteColTransferred = true
	if opts.testCommandWALRecoveryFailAfterLSN != 0 {
		db.testCommandWALRecoveryFailAfterLSN.Store(opts.testCommandWALRecoveryFailAfterLSN)
	}
	if opts.testCommandWALRecoveryFailBeforeDependencySync {
		db.testCommandWALRecoveryFailBeforeDependencySync.Store(true)
	}

	gen.zipper.SetFillTargets(opts.LeafFillTargetPPM, opts.InternalFillTargetPPM)
	gen.zipper.SetPiggybackCompaction(!opts.DisablePiggybackCompaction)
	gen.zipper.SetLeafPrefixCompression(opts.LeafPrefixCompression)
	gen.zipper.SetIndexColumnarLeaves(opts.IndexColumnarLeaves)
	gen.zipper.SetIndexPackedValuePtr(opts.IndexPackedValuePtr)
	gen.zipper.SetIndexInternalBaseDelta(opts.IndexInternalBaseDelta)
	gen.zipper.SetIndexInternalPrefixCompression(opts.IndexInternalPrefixCompression, opts.IndexInternalCompactChildRefs)
	gen.zipper.SetIndexShortestSeparators(opts.IndexShortestSeparators)
	gen.zipper.SetPrimaryDirectory(opts.IndexPrimaryDirectory)
	if err := db.attachPrimaryArenaV5(gen, opts); err != nil {
		return nil, err
	}
	gen.zipper.SetOuterLeavesInValueLog(opts.IndexOuterLeavesInValueLog)
	db.leafPageReadCache = newLeafPageReadCacheWithWriteAdmission(configuredLeafPageReadCacheEntries(opts.LeafPageReadCacheEntries), opts.LeafPageReadCacheWriteAdmission)
	if opts.ResolvedProfile == ProfileNoWALFast && opts.ValueLog.CurrentWritableMmap && db.leafPageReadCache != nil {
		vm.SetSkipCurrentMappedLeafFrameCache(true)
	}
	gen.zipper.SetLeafPageReader(db.leafPageReader(vm))
	gen.zipper.SetAdaptiveLeafEncoding(opts.IndexAdaptiveLeafEncoding)
	gen.zipper.SetMaintenanceOpsPerCoalesce(opts.MaintenanceOpsPerCoalesce)

	if err := db.recover(); err != nil {
		return nil, err
	}
	db.seedEntryRevisionFloor()

	// Typed replay can build several roots in one original publication group.
	// DATA WAL replay and original PRIMARY capsules use the same coordinator
	// and exact captured frontier, synchronously until readiness.
	if opts.CommandWAL || (gen.primary != nil && gen.primary.CapsuleFormatV6()) {
		if opts.IndexOuterLeavesInValueLog {
			manifest, selectedExact, err := db.loadSelectedDurableLeafGenerationManifest()
			if err == nil && selectedExact {
				err = cleanupLeafGenerationPackDirectIntentMarkers(layout.leafVLogDir, manifest)
			} else if err == nil && !selectedExact {
				manifest, err = loadOrCreateLeafGenerationManifestWithStoreAndRemote(layout.leafVLogDir, db.meta.CommitSeq, false, db.leafGenerationManifestStore, db.valueLogManager)
			}
			if err != nil {
				return nil, err
			}
			db.leafGenerationManifest = manifest
		}
		db.initializeRecoveredSnapshotV1(gen, vm)
		if err := db.initializeRootPublicationRuntimeModeV1(gen, true); err != nil {
			return nil, err
		}
	}

	segments, err := listRecoverySegmentsWithOptions(opts.Dir, opts.CommandWAL)
	if err != nil {
		return nil, err
	}
	needsCommandWALFormat, err := commandWALFormatNeedsActivation(opts)
	if err != nil {
		return nil, err
	}
	if needsCommandWALFormat {
		if err := ValidateCommandWALActivationClean(opts.Dir); err != nil {
			return nil, err
		}
		// Persist the required feature gate before running typed recovery so that
		// if recovery mutates WAL segments (cleanup pass) and then the open fails,
		// the next open uses typed recovery rather than the legacy path.
		cfg, err := formatConfigFromOptionsPreservingRequiredFeatures(opts)
		if err != nil {
			return nil, err
		}
		// Use the raw writer here because ValidateCommandWALActivationClean was
		// already called above. Re-checking after recovery would make first
		// activation depend on the transient post-recovery WAL directory shape
		// instead of the explicit activation boundary.
		if err := writeFormatConfig(opts.Dir, cfg); err != nil {
			return nil, err
		}
	}
	if opts.CommandWAL {
		if err := replayCommandWALIntoBackend(db, segments, opts.WALMaxSegmentBytes, dictLookup); err != nil {
			return nil, err
		}
		// Re-list segments after replay because V2 recovery may repair or remove
		// an incomplete suffix. Open the default writer on lane 0 before ordinary
		// cleanup so every destructive proof includes the owned journal namespace
		// generation and active identity. When lane 0's
		// active segment has a terminal tail, reopen that segment so
		// OpenCommandJournal can truncate the tail. Otherwise, append to a fresh
		// lane-0 segment to avoid extending a covered segment.
		commandSegmentSeq := uint64(0)
		journalSegments, err := listRecoverySegments(opts.Dir)
		if err != nil {
			return nil, err
		}
		activeSeqByLane := commandWALActiveSeqByLane(journalSegments)
		commandSegmentSeq = activeSeqByLane[0]
		if commandSegmentSeq == ^uint64(0) {
			return nil, fmt.Errorf("%w: dir=%s lane=0 active_seq=%d", ErrCommandWALSegmentSeqExhausted, WALDirPath(opts.Dir), commandSegmentSeq)
		}
		hasTerminalTail, err := commandWALLaneActiveHasTerminalTailWithCipher(journalSegments, 0, opts.WALMaxSegmentBytes, db.frameCipher)
		if err != nil {
			return nil, err
		}
		if commandSegmentSeq != 0 && !hasTerminalTail {
			commandSegmentSeq++
		}
		preferExt4Stream := false
		if !opts.IgnoreFormatConfig && opts.requestsRelaxedStandaloneWALStream(nativeSemanticOwner) {
			cfg, _, err := LoadFormatConfig(opts.Dir)
			if err != nil {
				return nil, err
			}
			preferExt4Stream = cfg.RelaxedStandaloneWALStream
		}
		segmentTargetBytes := opts.CommandWALSegmentTargetBytes
		if opts.WALMaxSegmentBytes > 0 && (segmentTargetBytes <= 0 || opts.WALMaxSegmentBytes < segmentTargetBytes) {
			segmentTargetBytes = opts.WALMaxSegmentBytes
		}
		commandJournalOpts := commitlog.CommandJournalOptions{
			PreferExt4Stream:                preferExt4Stream,
			MaxSegmentSize:                  commitlog.EffectiveMaxFrameSize(opts.WALMaxSegmentBytes),
			SegmentTargetBytes:              segmentTargetBytes,
			BufferSize:                      commandWALWriterBufferSize,
			DeferredCommandBufferSize:       commandWALDeferredPointBufferSize,
			DeferredCommandBufferRetainSize: commandWALDeferredPointBufferRetainSize,
			Compress:                        opts.JournalCompression,
			Cipher:                          db.frameCipher,
			OnSegmentRotated:                db.observeCommandWALSegmentRotated,
			OnFileSyncError:                 func() { db.commandWALFlushPoisoned.Store(true) },
			InitialLSN:                      db.meta.AppliedCommandLSN,
			SegmentSeq:                      commandSegmentSeq,
			CaptureStableResources:          true,
		}
		hasRetiredNonZeroLane := false
		for lane := range activeSeqByLane {
			if lane > 0 {
				hasRetiredNonZeroLane = true
				break
			}
		}
		if opts.JournalLanes > 1 || hasRetiredNonZeroLane {
			laneCount := 1
			if opts.JournalLanes > 1 {
				laneCount = min(opts.JournalLanes, commitlog.MaxCommandJournalLane+1)
			}
			laneSeqs := make(map[int]uint64, laneCount)
			for lane := 0; lane < laneCount; lane++ {
				seq := activeSeqByLane[lane]
				if seq == ^uint64(0) {
					return nil, fmt.Errorf("%w: dir=%s lane=%d active_seq=%d", ErrCommandWALSegmentSeqExhausted, WALDirPath(opts.Dir), lane, seq)
				}
				laneTerminalTail, err := commandWALLaneActiveHasTerminalTailWithCipher(journalSegments, lane, opts.WALMaxSegmentBytes, db.frameCipher)
				if err != nil {
					return nil, err
				}
				if seq != 0 && !laneTerminalTail {
					seq++
				}
				if seq != 0 {
					laneSeqs[lane] = seq
				}
			}
			pool, err := commitlog.OpenCommandJournalPool(WALDirPath(opts.Dir), commitlog.CommandJournalPoolOptions{
				CommandJournalOptions:           commandJournalOpts,
				Lanes:                           laneCount,
				LaneSegmentSeqs:                 laneSeqs,
				OnDurableBarrierAppended:        db.recordCommandWALPoolBarrierLSN,
				DurableInitialLSN:               db.commandWALDurableLSN.Load(),
				HasDurableInitialLSN:            true,
				AllowCoveredActiveTerminalTails: true,
			})
			if err != nil {
				return nil, err
			}
			db.commandJournalPool = pool
			db.commandJournal = pool.Lane(0)
		} else {
			journal, err := commitlog.OpenCommandJournal(WALDirPath(opts.Dir), commandJournalOpts)
			if err != nil {
				return nil, err
			}
			db.commandJournal = journal
		}
		db.commandWALAfterAppendHook = db.recordCommandWALStableRotations
		db.commandWALSessionAppliedLSN = db.meta.AppliedCommandLSN
		// replayCommandWALIntoBackend records the physically classified durable
		// frontier. A recovered durable root may advance AppliedCommandLSN beyond
		// that WAL frontier, but opening a writer does not sync the recovered WAL
		// lineage and therefore must not mint cleanup authority from root state.
		db.refreshCommandWALClosedBytes()
		if !db.readOnly {
			if err := db.CleanupCommandWALCoveredSegments(true); err != nil &&
				!errors.Is(err, errDurableWALCleanupProofUnavailable) {
				return nil, err
			}
		}
		db.cacheCommandWALRequiredFeatureStats()
	} else {
		// If a directory requires command replay but this open is not command-WAL
		// enabled, fail closed before legacy replay can misinterpret typed frames.
		// Frames already covered by AppliedCommandLSN are filtered below.
		if err := requireNoUnappliedCommandWALFrames(opts.Dir, db.meta.AppliedCommandLSN, opts.WALMaxSegmentBytes, db.frameCipher); err != nil {
			return nil, err
		}
		legacySegments, hasLegacyRedoJournal, err := legacyCachedRedoJournalReplaySegments(db, segments, opts.WALMaxSegmentBytes)
		if err != nil {
			return nil, err
		}
		if hasLegacyRedoJournal && !opts.AllowLegacyCachedRedoJournalReplay {
			return nil, legacyCachedRedoJournalReplayDisabledError(legacySegments, opts.WALMaxSegmentBytes, db.frameCipher)
		}
		// The explicit compatibility escape hatch also classifies incomplete-only
		// legacy segments. They contain no replayable batch, but the authorized
		// forensic recovery pass must still remove the torn suffix so it is not
		// rediscovered on every reopen.
		if opts.Durability != DurabilityWALOffRelaxed || hasLegacyRedoJournal || opts.AllowLegacyCachedRedoJournalReplay {
			if err := replayWALIntoBackend(db, legacySegments, opts.WALMaxSegmentBytes, dictLookup); err != nil {
				return nil, err
			}
		}
	}

	// Recovery registers the exact resource paths named by each viable durable
	// manifest, and replay producers register newly created segments directly.
	// Reapply decode hooks without replacing that bounded inventory with a
	// directory-wide discovery pass.
	vm.SetDictLookup(dictLookup)
	if templateLookup == nil && db.hasSystemTemplateDefs(p, vm) {
		templateLookup = db.LookupSystemTemplateDef
	}
	vm.SetTemplateLookup(templateLookup, templateDecodeOpts)
	recoverySet := vm.CurrentSetNoRefresh()
	reader := newValueReader(recoverySet)
	releaseRecoverySet := func() error {
		if recoverySet == nil {
			return nil
		}
		err := vm.Release(recoverySet)
		recoverySet = nil
		return err
	}
	_, err = recoverLeafGenerationResetAfterOfflineVacuum(opts.Dir, p, reader, db.meta.UserRootPageID, db.meta.SystemRootPageID, db.meta.CommitSeq, releaseRecoverySet, vm.EvictSegment)
	if releaseErr := releaseRecoverySet(); err == nil && releaseErr != nil {
		err = releaseErr
	}
	if err != nil {
		return nil, err
	}
	if opts.IndexOuterLeavesInValueLog {
		manifest, selectedExact, err := db.loadSelectedDurableLeafGenerationManifest()
		if err == nil && selectedExact {
			err = cleanupLeafGenerationPackDirectIntentMarkers(layout.leafVLogDir, manifest)
		} else if err == nil && !selectedExact {
			manifest, err = loadOrCreateLeafGenerationManifestWithStoreAndRemote(layout.leafVLogDir, db.meta.CommitSeq, false, db.leafGenerationManifestStore, db.valueLogManager)
		}
		if err != nil {
			return nil, err
		}
		db.leafGenerationManifest = manifest
	}

	// Replay may already have installed visible states through the SAME
	// synchronous coordinator; publish the final selected state here.
	db.initializeRecoveredSnapshotV1(gen, vm)
	if err := db.initValueLogRefTracker(); err != nil {
		return nil, err
	}
	if opts.CommandWAL {
		if err := db.installCommandWALValueLogAppender(); err != nil {
			return nil, err
		}
	}
	// Recovery, replay, the visible snapshot, reachability tracking, and any
	// command-WAL appender must all name the same root before asynchronous root
	// publication can admit its first builder.
	if db.rootPublication == nil {
		if err := db.initializeRootPublicationRuntimeV1(gen); err != nil {
			return nil, err
		}
	} else if err := db.rootPublication.coordinator.CompleteStartup(); err != nil {
		return nil, err
	}
	// Replay handlers may restore derived state that must become durable before
	// Open returns. Run those callbacks only after the command journal, visible
	// state, value-log appender, and root-publication runtime are ready so their
	// ordinary command-WAL-covered publications use the same production path as
	// foreground persistence. A later checkpoint can then fence and clean both
	// the replayed document command and this derived-state publication.
	if err := db.runCommandWALReplayFinalizers(); err != nil {
		return nil, fmt.Errorf("treedb: finalize command WAL replay: %w", err)
	}

	db.bootstrapNegativeFilter(opts.NegativeLookupFilterBytes)
	db.pruner.Start(db, pruneWorkerOptions{
		enabled:     !opts.DisableBackgroundPrune,
		interval:    opts.PruneInterval,
		maxPages:    opts.PruneMaxPages,
		maxDuration: opts.PruneMaxDuration,
	})
	db.startCommitCombiner()

	// Best-effort: persist the format knobs used for this DB directory so
	// offline maintenance tooling (treemap, offline vacuum/rewrite) can preserve
	// the intended on-disk layout without requiring callers to re-specify flags.
	if err := saveOpenFormatConfig(opts); err != nil {
		if opts.ResolvedProfile != "" {
			return nil, fmt.Errorf("treedb: persist durability profile manifest: %w", err)
		}
		if opts.NotifyError != nil {
			opts.NotifyError(err)
		}
	}

	if testDBOpenHook != nil {
		if err := testDBOpenHook(db); err != nil {
			return nil, err
		}
	}
	return db, nil
}

// initializeRecoveredSnapshotV1 publishes the exact selected startup frontier.
// The existing state owner releases its prior Set only after the new view is visible.
func (db *DB) initializeRecoveredSnapshotV1(gen *indexGen, vm *valuelog.Manager) {
	initialState := &DBState{
		primaryRoot:                db.primaryCurrentRootV5(),
		CommitSeq:                  db.meta.CommitSeq,
		RootPageID:                 db.meta.UserRootPageID,
		SystemRootPageID:           db.meta.SystemRootPageID,
		AppliedCommandLSN:          db.meta.AppliedCommandLSN,
		MaxEntryRevision:           page.EntryRevision(db.meta.MaxEntryRevision),
		ValueLogSet:                vm.CurrentSetNoRefresh(),
		LeafGenerations:            db.currentLeafGenerationView(),
		LeafGenerationStateVersion: db.leafGenerationStateVersion,
	}
	oldInitialState := db.state.Swap(initialState)
	db.publishSnapshotView(gen, initialState, vm, nil)
	if oldInitialState != nil && oldInitialState.ValueLogSet != nil {
		_ = vm.Release(oldInitialState.ValueLogSet)
	}
}

func (db *DB) acceptingCloseHooksLocked() bool {
	return db != nil && !db.closeHooksClosed && !db.closing.Load()
}

// RegisterCloseHook registers a callback that runs before Close marks the DB as
// closing, while normal write/publish APIs are still available.
func (db *DB) RegisterCloseHook(hook func() error) func() {
	unregister, _ := db.RegisterCloseHookIfOpen(hook)
	return unregister
}

// RegisterCloseHookBefore registers a callback that runs before ordinary close
// hooks. It is intended for high-level owners that must flush buffered state
// while lower-level resources registered during DB open are still available.
func (db *DB) RegisterCloseHookBefore(hook func() error) func() {
	if db == nil || hook == nil {
		return func() {}
	}
	db.closeHooksMu.Lock()
	defer db.closeHooksMu.Unlock()
	if !db.acceptingCloseHooksLocked() {
		return func() {}
	}
	idx := len(db.closeHooksBefore)
	db.closeHooksBefore = append(db.closeHooksBefore, hook)

	var once sync.Once
	return func() {
		once.Do(func() {
			db.closeHooksMu.Lock()
			if idx >= 0 && idx < len(db.closeHooksBefore) && db.closeHooksBefore[idx] != nil {
				db.closeHooksBefore[idx] = nil
			}
			db.closeHooksMu.Unlock()
		})
	}
}

// RegisterCloseHookIfOpen is like RegisterCloseHook, but also reports whether
// the hook was retained. Callers that attach external state to the hook can use
// this to avoid leaks when registration races DB close.
func (db *DB) RegisterCloseHookIfOpen(hook func() error) (func(), bool) {
	return db.RegisterCloseHookIfOpenAfter(nil, hook)
}

// RegisterCloseHookIfOpenAfter runs setup while close-hook registration is
// serialized with RunCloseHooks, then registers hook if setup returns true. The
// returned bool reports that the DB was still accepting close-hook registration
// and setup, if any, ran inside that accepted registration window. If setup
// returns false, no hook is retained even though the registration window was
// accepted.
func (db *DB) RegisterCloseHookIfOpenAfter(setup func() bool, hook func() error) (func(), bool) {
	if db == nil || hook == nil {
		return func() {}, false
	}
	db.closeHooksMu.Lock()
	defer db.closeHooksMu.Unlock()
	if !db.acceptingCloseHooksLocked() {
		return func() {}, false
	}
	if setup != nil && !setup() {
		return func() {}, true
	}
	idx := len(db.closeHooks)
	db.closeHooks = append(db.closeHooks, hook)

	var once sync.Once
	return func() {
		once.Do(func() {
			db.closeHooksMu.Lock()
			if idx >= 0 && idx < len(db.closeHooks) && db.closeHooks[idx] != nil {
				db.closeHooks[idx] = nil
			}
			db.closeHooksMu.Unlock()
		})
	}, true
}

// RunCloseHooks runs and clears registered user close hooks. Callbacks run
// outside DB maintenance and before Close marks the DB as closing, so they may
// call normal DB APIs, including RunCloseHooks and maintenance operations.
func (db *DB) RunCloseHooks() error {
	if db == nil {
		return nil
	}
	hookErr := db.runCloseHooks()
	db.closeHooksMu.Lock()
	closeHooksRunning := db.closeHooksRunning
	closeHooksOwner := db.closeHooksOwner
	closeHooksWaitHook := db.closeHooksWaitHook
	db.closeHooksMu.Unlock()
	if closeHooksRunning {
		if caller := currentGoroutineID(); caller != 0 && caller == closeHooksOwner {
			return hookErr
		}
		if closeHooksWaitHook != nil {
			closeHooksWaitHook()
		}
		db.closeHooksWG.Wait()
	}

	db.closeHooksMu.Lock()
	closeRequested := db.closeHooksCloseRequested
	db.closeHooksCloseRequested = false
	db.closeHooksMu.Unlock()
	if closeRequested {
		return errors.Join(hookErr, db.closeAfterHooksOnce())
	}
	return hookErr
}

func (db *DB) runCloseHooks() (retErr error) {
	db.closeHooksMu.Lock()
	if db.closeHooksClosed {
		db.closeHooksMu.Unlock()
		return nil
	}
	db.closeHooksClosed = true
	hooksBefore := append([]func() error(nil), db.closeHooksBefore...)
	clear(db.closeHooksBefore)
	db.closeHooksBefore = nil
	hooks := append([]func() error(nil), db.closeHooks...)
	clear(db.closeHooks)
	db.closeHooks = nil
	db.closeHooksRunning = true
	db.closeHooksOwner = currentGoroutineID()
	db.closeHooksWG.Add(1)
	db.closeHooksMu.Unlock()
	defer func() {
		db.closeHooksMu.Lock()
		db.closeHooksErr = retErr
		db.closeHooksOwner = 0
		db.closeHooksRunning = false
		db.closeHooksMu.Unlock()
		db.closeHooksWG.Done()
	}()

	var errs []error
	for _, hook := range hooksBefore {
		if hook == nil {
			continue
		}
		if err := hook(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, hook := range hooks {
		if hook == nil {
			continue
		}
		if err := hook(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (db *DB) registerInternalTeardownHook(hook func() error) func() {
	if db == nil || hook == nil {
		return func() {}
	}
	db.internalTeardownHooksMu.Lock()
	defer db.internalTeardownHooksMu.Unlock()
	if db.internalTeardownHooksClosed || db.closing.Load() {
		return func() {}
	}
	idx := len(db.internalTeardownHooks)
	db.internalTeardownHooks = append(db.internalTeardownHooks, hook)

	var once sync.Once
	return func() {
		once.Do(func() {
			db.internalTeardownHooksMu.Lock()
			if idx >= 0 && idx < len(db.internalTeardownHooks) && db.internalTeardownHooks[idx] != nil {
				db.internalTeardownHooks[idx] = nil
			}
			db.internalTeardownHooksMu.Unlock()
		})
	}
}

// runInternalTeardownHooksMaintenanceLocked runs DB-owned resource teardown
// only after active maintenance has drained and closing rejects new work.
func (db *DB) runInternalTeardownHooksMaintenanceLocked() error {
	db.internalTeardownHooksMu.Lock()
	if db.internalTeardownHooksClosed {
		db.internalTeardownHooksMu.Unlock()
		return nil
	}
	db.internalTeardownHooksClosed = true
	hooks := append([]func() error(nil), db.internalTeardownHooks...)
	clear(db.internalTeardownHooks)
	db.internalTeardownHooks = nil
	db.internalTeardownHooksMu.Unlock()

	var errs []error
	for _, hook := range hooks {
		if hook == nil {
			continue
		}
		if err := hook(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// registerCaptureTeardownHook retains recovery work discovered by a producer
// that already owns a teardownMu read lease. Unlike ordinary internal teardown
// hooks, these callbacks must not run until every admitted producer has
// released its lease.
func (db *DB) registerCaptureTeardownHook(hook func() error) func() {
	cancel, _ := db.tryRegisterCaptureTeardownHook(hook)
	return cancel
}

// tryRegisterCaptureTeardownHook reports whether the hook was accepted. A
// producer holding teardownMu for reading must always observe accepted=true;
// the explicit result lets lease-backed callers fail closed if that invariant
// is ever violated.
func (db *DB) tryRegisterCaptureTeardownHook(hook func() error) (func(), bool) {
	if db == nil || hook == nil {
		return func() {}, false
	}
	db.captureTeardownHooksMu.Lock()
	defer db.captureTeardownHooksMu.Unlock()
	if db.captureTeardownHooksClosed {
		return func() {}, false
	}
	idx := len(db.captureTeardownHooks)
	var metadata *retainedalloc.Owner
	if db.valueLogIdentityPins != nil {
		metadata = db.valueLogIdentityPins.MetadataOwner()
	}
	if err := db.appendCaptureTeardownHookLocked(captureTeardownHook{hook: hook}, metadata); err != nil {
		return func() {}, false
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			db.captureTeardownHooksMu.Lock()
			if !db.captureTeardownHooksClosed && idx >= 0 && idx < len(db.captureTeardownHooks) && db.captureTeardownHooks[idx].hook != nil {
				db.captureTeardownHooks[idx] = captureTeardownHook{}
			}
			db.captureTeardownHooksMu.Unlock()
		})
	}, true
}

// runCaptureTeardownHooksLocked runs after Close owns teardownMu exclusively.
// Producers holding capture leases have therefore finished registering and
// can no longer race their retained recovery authority.
func (db *DB) runCaptureTeardownHooksLocked() error {
	db.captureTeardownHooksMu.Lock()
	if db.captureTeardownHooksClosed {
		db.captureTeardownHooksMu.Unlock()
		if len(db.captureTeardownFailure.causes) != 0 {
			return &db.captureTeardownFailure
		}
		return nil
	}
	metadata := db.captureTeardownHooksOwner
	hooks, charge := db.captureTeardownHooks, db.captureTeardownHooksCharge
	errorCharge := retainedalloc.AllocationCharge(uint64(len(hooks)) * uint64(unsafe.Sizeof(error(nil))))
	if metadata != nil && len(hooks) != 0 {
		if err := metadata.AddPending(errorCharge); err != nil {
			db.captureTeardownHooksMu.Unlock()
			return err
		}
	}
	var errs []error
	if len(hooks) != 0 {
		errs = make([]error, 0, len(hooks))
	}
	// Transfer the original backing. All producers are excluded by teardownMu.
	db.captureTeardownHooksClosed = true
	db.captureTeardownHooks = nil
	db.captureTeardownHooksCharge = 0
	db.captureTeardownHooksMu.Unlock()
	for i := range hooks {
		hook := hooks[i].hook
		if hook == nil {
			continue
		}
		err := hook()
		// Clear the local method value before consuming containing/control charge.
		hook = nil
		if err != nil {
			errs = append(errs, err)
			continue
		}
		hooks[i].hook = nil
		completionOwner, completionCharge := hooks[i].completionOwner, hooks[i].completionCharge
		hooks[i].completionOwner, hooks[i].completionCharge = nil, 0
		if completionOwner != nil && completionCharge != 0 {
			completionOwner.RemovePending(completionCharge)
		}
	}
	if len(errs) != 0 {
		// Keep the SAME backing: each failed method value still retains its exact
		// original authority and admitted completion charge. Never retry callbacks.
		db.captureTeardownHooks = hooks
		db.captureTeardownHooksCharge = charge
		db.captureTeardownFailure.causes = errs
		db.captureTeardownErrorCharge = errorCharge
		return &db.captureTeardownFailure
	}
	clear(hooks)
	hooks = nil
	if metadata != nil && charge != 0 {
		metadata.RemovePending(charge)
	}

	errs = nil
	if metadata != nil && errorCharge != 0 && charge != 0 {
		metadata.RemovePending(errorCharge)
	}
	return nil
}

func (db *DB) Close() error {
	err, _, _ := db.closeWithCleanupOutcome()
	return err
}

// Publication outcome and physical teardown are independent. Startup consumes
// this original completion result; a failed drain alone cannot retain LOCK.
func (db *DB) closeWithCleanupOutcome() (outcome, cleanup error, completed bool) {
	if db == nil {
		return nil, nil, true
	}
	if err := db.ownedFinishGuardV6.CheckClose(); err != nil {
		return err, err, false
	}
	db.closeHooksMu.Lock()
	closeHooksRunning := db.closeHooksRunning
	closeHooksOwner := db.closeHooksOwner
	closeHooksWaitHook := db.closeHooksWaitHook
	db.closeHooksMu.Unlock()
	if closeHooksRunning {
		if caller := currentGoroutineID(); caller != 0 && caller == closeHooksOwner {
			// A user hook cannot synchronously wait for the hook drain that is
			// invoking it. Record teardown for the active outer Close or standalone
			// RunCloseHooks owner to complete after callbacks return.
			db.closeHooksMu.Lock()
			db.closeHooksCloseRequested = true
			db.closeHooksMu.Unlock()
			return nil, nil, false
		}
		if closeHooksWaitHook != nil {
			closeHooksWaitHook()
		}
		db.closeHooksWG.Wait()
	}

	var errs []error
	if err := db.runCloseHooks(); err != nil {
		errs = append(errs, err)
	}
	// Another caller may have started the once-only hook drain. Do not begin
	// production teardown until those callbacks have returned.
	db.closeHooksWG.Wait()
	if err := db.closeAfterHooksOnce(); err != nil {
		errs = append(errs, err)
	}
	db.closeHooksMu.Lock()
	hookCleanup := db.closeHooksErr
	db.closeHooksMu.Unlock()
	return errors.Join(errs...), errors.Join(hookCleanup, db.closeTeardownCleanupErr), db.closeTeardownCompleted
}

func (db *DB) closeAfterHooksOnce() error {
	db.closeTeardownOnce.Do(func() {
		if testDBCloseHook != nil {
			testDBCloseHook(db)
		}
		db.closeTeardownErr, db.closeTeardownCleanupErr = db.closeAfterHooks()
		db.closeTeardownCompleted = true
	})
	return db.closeTeardownErr
}

func (db *DB) closeAfterHooks() (outcome, cleanup error) {
	defer func() {
		db.conditionalOracle.mu.Lock()
		defer db.conditionalOracle.mu.Unlock()
		if db.conditionalOracle.history != nil {
			db.conditionalOracle.history.Close()
			db.conditionalOracle.history = nil
		}
	}()
	startupGen := db.idx.Load()
	if startupGen != nil && startupGen.startupDB != db {
		startupGen = nil
	}
	var errs, cleanupErrs []error
	cleanupFailed := func(err error) {
		if err != nil {
			errs = append(errs, err)
			cleanupErrs = append(cleanupErrs, err)
		}
	}

	// User callbacks have flushed their higher-level buffers. First pass through
	// maintenanceMu so an already-admitted maintenance operation can finish
	// before closing becomes visible. Release it immediately after closing the
	// admission gate: stable root publication must never run while it is held.
	db.maintenanceMu.Lock()
	db.closing.Store(true)
	db.drainOneShotReadCache()
	db.mvccAdmission.Close()
	db.maintenanceMu.Unlock()
	// Wait for every already-admitted writer to finish constructing and handing
	// off its immutable root candidate.
	db.writeMu.Lock()
	if db.flushApplyWorkerPool != nil {
		db.flushApplyWorkerPool.Close()
		db.flushApplyWorkerPool = nil
	}
	db.clearFlushApplyReadOnlyPrepareBuffers()
	db.writeMu.Unlock()

	// A root producer releases writeMu after transferring its immutable build to
	// the durable publisher, but it keeps teardownMu for reading until enqueue,
	// admission, and ordered post-work have completed. Cross the teardown gate
	// before stopping the coordinator so Close cannot strand such an admitted
	// producer between build handoff and enqueue. Release the gate before taking
	// maintenanceMu below: a closing dry-run maintenance caller may already hold
	// maintenanceMu while waiting to observe the teardown barrier.
	db.teardownMu.Lock()
	db.teardownMu.Unlock()
	var (
		rootRuntime *rootPublicationRuntimeV1
		rootHandoff *rootpublication.RecoveryResourceHandoff
	)
	if rootRuntime = db.rootPublication; rootRuntime != nil && rootRuntime.coordinator != nil {
		if err := rootRuntime.coordinator.Drain(context.Background()); err != nil {
			errs = append(errs, fmt.Errorf("drain root publication: %w", publicRootPublicationErrorV1(err)))
		}
		if err := rootRuntime.coordinator.Stop(context.Background()); err != nil {
			errs = append(errs, fmt.Errorf("stop root publication: %w", publicRootPublicationErrorV1(err)))
		}
		var err error
		rootHandoff, err = rootRuntime.coordinator.TakeRecoveryHandoff()
		if err != nil {
			cleanupFailed(rootRuntime.retainFailedRecoveryHandoff(err))
		} else {
			db.rootPublication = nil
		}
	}
	// Writers and durable-root publication are now drained, while the command
	// journal and its exact active namespace identity are still owned by this
	// handle. Unavailable proof is the expected conservative result when relaxed
	// roots run ahead of the dependency-closed WAL frontier; retain those files
	// and let a later checkpoint/reopen converge. A pre-existing post-append or
	// publication poison is likewise not cleanup authority: retain the complete
	// WAL unchanged for the next owner. Healthy handles surface actual cleanup
	// failures, but teardown continues so cleanup errors never strand resources.
	// A pure pin refusal also retains the namespace without failing Close:
	// dependency debt and recovery handoffs stay pinned until shutdown below.
	// Only the exact pre-unlink sentinel qualifies; joined failures must surface.
	if db.commandWAL && !db.readOnly && db.commandJournal != nil && db.commandWALPoisonedError() == nil {
		if err := db.cleanupCommandWALCoveredSegmentsV1(false, true); err != nil &&
			err != rootpublication.ErrResourcePinned &&
			!errors.Is(err, errDurableWALCleanupProofUnavailable) &&
			!errors.Is(err, errDurableWALCleanupProofStale) &&
			!errors.Is(err, commitlog.ErrCommandWALCleanupSnapshotStale) {
			cleanupFailed(fmt.Errorf("cleanup command WAL during close: %w", err))
		}
	}

	// No stable root I/O can begin beyond this point. Maintenance and teardown
	// may now close producer resources and the index without racing Publisher.
	db.maintenanceMu.Lock()
	defer db.maintenanceMu.Unlock()
	if err := db.runInternalTeardownHooksMaintenanceLocked(); err != nil {
		cleanupFailed(err)
	}
	leafPageLog := db.leafPageLog
	leafGenerationManifestStore := db.leafGenerationManifestStore
	if err := db.finishFailedInlineLeafManifest(); err != nil {
		cleanupFailed(err)
	}
	if !db.readOnly && !db.publicationPoisoned.Load() {
		if err := db.flushDeferredLeafGenerationManifest(); err != nil {
			cleanupFailed(err)
		}
		db.flushDeferredLeafGenerationRecordLengthIndexes()
	}
	if leafGenerationManifestStore != nil {
		leafGenerationManifestStore.Close()
	}
	// Operations using teardownMu may briefly take writeMu while preparing or
	// revalidating work. Never wait for them while holding writeMu.
	db.teardownMu.Lock()
	defer db.teardownMu.Unlock()
	if err := db.runCaptureTeardownHooksLocked(); err != nil {
		cleanupFailed(err)
	}
	db.stopCommitCombiner()
	db.pruner.Stop()
	db.clearStagedSystemOpsOnClose()
	if err := db.closeSystemValueLogWriter(); err != nil {
		cleanupFailed(err)
	}
	if db.valueLogRefTracker != nil {
		if err := db.persistValueLogRefTracker(); err != nil {
			cleanupFailed(err)
		}
	}
	if err := db.valueLogRefTracker.close(); err != nil {
		db.retainOriginalCleanupError(err)
		cleanupFailed(err)
	}
	if db.frameCipher != nil {
		crypto.UnregisterDirCipher(db.dir)
	}
	if db.ghostManager != nil {
		db.closeGhostManagerCompletionV6(true)
	}

	db.mu.Lock()
	db.clearSnapshotView()
	vm := db.valueLogManager
	terminalState := db.state.Load()
	db.valueLogManager = nil
	commandJournal := db.commandJournal
	db.commandJournal = nil
	commandJournalPool := db.commandJournalPool
	db.commandJournalPool = nil
	lock := db.lock
	db.lock = nil
	db.mu.Unlock()

	drainDeadline := time.Now().Add(closeSnapshotDrainTimeout)
	for db.snapshotAcquireInFlight() > 0 {
		if time.Now().After(drainDeadline) {
			break
		}
		time.Sleep(closeSnapshotDrainSleep)
	}
	if remaining := db.snapshotAcquireInFlight(); remaining > 0 {
		cleanupFailed(fmt.Errorf("db: Close timed out waiting for %d in-flight read-only snapshot acquisitions to complete", remaining))
	}
	if rootRuntime != nil {
		// Current/slot/parent roots still carry the cached proof allowance here.
		// Terminal root withdrawal must not leave a runtime alias after refund.
		rootRuntime.mu.Lock()
		rootRuntime.primaryDataCertificateV6 = nil
		rootRuntime.mu.Unlock()
		if testHookPrimaryDataCertificateV6 != nil {
			testHookPrimaryDataCertificateV6("terminal-detached", rootRuntime, nil)
		}
	}
	if err := db.releaseDurableRootResourcesV1(); err != nil {
		cleanupFailed(err)
	}
	if err := db.closeRemoteColumnAssets(); err != nil {
		cleanupFailed(err)
	}
	if err := db.closeAllIndexes(); err != nil {
		cleanupFailed(err)
	}
	if group, ok := leafPageLog.(*leafPageLogLaneGroup); ok {
		if err := group.CloseSelectedLanes(); err != nil {
			cleanupFailed(err)
		}
	}
	db.commandWALDebt.releaseAll()
	if vm != nil {
		// Consume the original DB-held Set edge once. Held Snapshots retain
		// their independent references to this immutable shared state; never
		// mutate ValueLogSet or infer final physical disposal from terminal Close.
		if terminalState != nil {
			if err := vm.Release(terminalState.ValueLogSet); err != nil {
				db.retainOriginalCleanupError(vm.CleanupError())
				cleanupFailed(err)
			}
		}
		var err error
		if startupGen != nil {
			err = startupGen.closeStartupManager()
		} else {
			err = vm.Close()
		}
		if err != nil {
			cleanupFailed(err)
		}
	}
	if commandJournalPool != nil {
		if err := commandJournalPool.Close(); err != nil {
			cleanupFailed(err)
		}
	} else if commandJournal != nil {
		if err := commandJournal.Close(); err != nil {
			cleanupFailed(err)
		}
	}
	// Pending candidate handles and allocator transactions stay pinned through
	// resource and index shutdown. Only now may the live-runtime clones and the
	// coordinator's exact recovery handoff be released.
	if rootRuntime != nil {
		if err := rootRuntime.release(); err != nil {
			cleanupFailed(err)
		}
	}
	if rootHandoff != nil {
		if err := rootHandoff.ReleaseWithError(); err != nil {
			db.retainOriginalCleanupError(err)
			cleanupFailed(err)
		}
	}
	// Namespace sync proofs are valid only for this DB lifetime. Stable
	// publication closures retain exact handles independently and remain usable
	// after shutdown, while a later DB instance establishes fresh evidence.
	db.valueLogIdentityPins.Close()
	if err := db.valueLogIdentityPins.CleanupError(); err != nil {
		cleanupFailed(err)
	}
	if lock != nil && startupGen == nil {
		if err := lock.Close(); err != nil {
			cleanupFailed(err)
		}
	}
	if bgErr := db.backgroundError(); bgErr != nil {
		cleanupFailed(bgErr)
	}
	return errors.Join(errs...), errors.Join(cleanupErrs...)
}

func currentGoroutineID() uint64 {
	// The runtime stack header begins with "goroutine <id> ". Recording that ID
	// once around callback execution gives Close an explicit, depth-independent
	// reentrancy marker without treating unrelated concurrent callers as hooks.
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	if n <= len(prefix) || string(buf[:len(prefix)]) != prefix {
		return 0
	}
	end := len(prefix)
	for end < n && buf[end] >= '0' && buf[end] <= '9' {
		end++
	}
	if end == len(prefix) || end >= n || buf[end] != ' ' {
		return 0
	}
	id, err := strconv.ParseUint(string(buf[len(prefix):end]), 10, 64)
	if err != nil {
		return 0
	}
	return id
}

// The first physical outcome lives in the SAME pre-admitted original object.
// Its embedded error links earlier background failures without allocating a
// failure-time keeper, and keeps that original payload reachable after return.
type originalDBCleanupFailure struct {
	payload any
	mu      sync.Mutex
	causes  [4]error
}

func (f *originalDBCleanupFailure) Error() string { return "original DB physical cleanup failed" }

// Snapshot the fixed original receipt before traversing arbitrary error methods.
// A live multi-Unwrap slice would expose late original completion writes.
func (f *originalDBCleanupFailure) Is(target error) bool {
	f.mu.Lock()
	causes := f.causes
	f.mu.Unlock()
	for _, cause := range causes {
		if cause != nil && errors.Is(cause, target) {
			return true
		}
	}
	return false
}
func (f *originalDBCleanupFailure) As(target any) bool {
	f.mu.Lock()
	causes := f.causes
	f.mu.Unlock()
	for _, cause := range causes {
		if cause != nil && errors.As(cause, target) {
			return true
		}
	}
	return false
}
func (f *originalDBCleanupFailure) retainCause(index int, cause error) {
	if cause == nil || cause == f || errors.Is(cause, f) {
		// The prior original receipt may already be in this cause's chain.
		// Payload links preserve custody; error links must remain acyclic.
		return
	}
	f.mu.Lock()
	if f.causes[index] == nil {
		f.causes[index] = cause
	}
	f.mu.Unlock()
}
func (f *originalDBCleanupFailure) LinkPriorCleanupError(prior error) {
	if prior == nil || prior == f || errors.Is(prior, f) {
		return
	}
	f.TryLinkPriorCleanupError(prior)
}
func (f *originalDBCleanupFailure) OriginalCleanupPriorAvailable() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.causes[3] == nil
}
func (f *originalDBCleanupFailure) OriginalCleanupPriorBinding() rootpublication.OriginalCleanupPriorBinding {
	return rootpublication.BindOriginalCleanupPrior(&f.mu, &f.causes[3])
}
func (f *originalDBCleanupFailure) TryLinkPriorCleanupError(prior error) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.causes[3] != nil || prior == nil || prior == f {
		return false
	}
	f.causes[3] = prior
	return true
}

func (db *DB) retainOriginalCleanupError(err error) {
	if err == nil {
		return
	}
	for {
		db.bgErrMu.Lock()
		prior, revision := db.bgErr, db.bgErrRevision
		if prior == nil {
			db.bgErr, db.bgErrRevision = err, revision+1
			db.bgErrMu.Unlock()
			return
		}
		db.bgErrMu.Unlock()
		// Error methods may read DB state or report another original failure.
		// No original edge is consumed until the unchanged root is locked again.
		if errors.Is(prior, err) {
			return
		}
		containsPrior := errors.Is(err, prior)
		var original rootpublication.OriginalCleanupPriorBinding
		if !containsPrior {
			original = rootpublication.SelectOriginalCleanupPrior(err, prior)
		}
		db.bgErrMu.Lock()
		if db.bgErrRevision != revision {
			db.bgErrMu.Unlock()
			continue
		}
		if containsPrior || original.TryLink(prior) {
			db.bgErr, db.bgErrRevision = err, revision+1
			db.bgErrMu.Unlock()
			return
		}
		db.bgErrMu.Unlock()
		// Existing ordinary errors keep first-error semantics. Actual cleanup
		// receipts provide the preborn edge needed to retain original custody.
		if !original.Valid() {
			return
		}
	}
}
func (db *DB) reportError(err error) {
	if err == nil {
		return
	}
	// Retain BEFORE user notification, including any reentrant Close.
	db.retainOriginalCleanupError(err)
	if db.notifyError != nil {
		db.notifyError(err)
	}
}

func (db *DB) backgroundError() error {
	db.bgErrMu.Lock()
	defer db.bgErrMu.Unlock()
	return db.bgErr
}

func (db *DB) beginSnapshotAcquire(acqShard int) uint32 {
	for {
		phase := db.snapshotAcquirePhase.Load() & 1
		db.snapshotAcquireRO[acqShard].addPhase(phase, 1)
		if db.snapshotAcquirePhase.Load()&1 == phase {
			db.snapshotAcquireRO[acqShard].epoch.Add(1)
			return phase
		}
		db.snapshotAcquireRO[acqShard].addPhase(phase, -1)
	}
}

func (db *DB) endSnapshotAcquire(acqShard int, phase uint32) {
	// Publish completion before dropping the in-flight count so a
	// minimum-reader scan cannot miss a just-registered snapshot.
	db.snapshotAcquireRO[acqShard].epoch.Add(1)
	db.snapshotAcquireRO[acqShard].addPhase(phase, -1)
}

func (db *DB) snapshotAcquireEpochTotal() uint64 {
	total := db.snapshotAcquireEpoch.Load()
	for i := range db.snapshotAcquireRO {
		total += db.snapshotAcquireRO[i].epoch.Load()
	}
	return total
}

func (db *DB) snapshotAcquirePhaseInFlight(phase uint32) int32 {
	var total int32
	for i := range db.snapshotAcquireRO {
		total += db.snapshotAcquireRO[i].loadPhase(phase)
	}
	return total
}

func (db *DB) waitSnapshotAcquirePhaseZero(phase uint32) {
	spinLimit := 512
	if runtime.GOMAXPROCS(0) <= 1 {
		spinLimit = 0
	}
	for spins := 0; ; spins++ {
		if db.snapshotAcquirePhaseInFlight(phase) <= 0 {
			return
		}
		if spins < spinLimit {
			continue
		}
		if spins < spinLimit+512 {
			runtime.Gosched()
		} else {
			time.Sleep(50 * time.Microsecond)
		}
	}
}

// tryAdvanceSnapshotAcquirePhase advances the 2-phase acquisition epoch without
// waiting if the inactive phase is already drained. Callers must invoke this
// after publishing snapshotViewRO with visibleRetentionFloor.
func (db *DB) tryAdvanceSnapshotAcquirePhase(visibleRetentionFloor uint64) {
	if db == nil || visibleRetentionFloor == 0 {
		return
	}
	db.snapshotAcquirePhaseMu.Lock()
	defer db.snapshotAcquirePhaseMu.Unlock()
	epochBefore := db.snapshotAcquireEpochTotal()
	if db.snapshotAcquireZeroEpochValid && epochBefore == db.snapshotAcquireLastZeroEpoch {
		// No snapshot capture has incremented snapshotAcquireEpoch since both
		// phases were last confirmed empty; avoid scanning all 64 padded shards.
		db.snapshotAcquirePhaseFloor[0].Store(visibleRetentionFloor)
		db.snapshotAcquirePhaseFloor[1].Store(visibleRetentionFloor)
		return
	}
	active := db.snapshotAcquirePhase.Load() & 1
	old := active ^ 1
	if db.snapshotAcquirePhaseInFlight(old) != 0 {
		return
	}
	db.snapshotAcquirePhaseFloor[old].Store(visibleRetentionFloor)
	db.snapshotAcquirePhase.Store(old)
	if db.snapshotAcquirePhaseInFlight(active) == 0 && db.snapshotAcquireEpochTotal() == epochBefore {
		db.snapshotAcquirePhaseFloor[active].Store(visibleRetentionFloor)
		db.snapshotAcquireLastZeroEpoch = epochBefore
		db.snapshotAcquireZeroEpochValid = true
	} else {
		db.snapshotAcquireZeroEpochValid = false
	}
}

// drainPriorSnapshotAcquires drains every in-flight snapshot capture that could
// have loaded an earlier snapshotViewRO (across both phases) without blocking
// new readers on rootReuseMu.Lock(). Used only when the replaced state changes
// ValueLogSet or primaryRoot ownership.
func (db *DB) drainPriorSnapshotAcquires(visibleRetentionFloor uint64) {
	db.snapshotAcquirePhaseMu.Lock()
	defer db.snapshotAcquirePhaseMu.Unlock()
	db.snapshotAcquireZeroEpochValid = false
	active := db.snapshotAcquirePhase.Load() & 1
	old := active ^ 1
	db.waitSnapshotAcquirePhaseZero(old)
	db.snapshotAcquirePhaseFloor[old].Store(visibleRetentionFloor)
	db.snapshotAcquirePhase.Store(old)
	db.waitSnapshotAcquirePhaseZero(active)
}

func (db *DB) snapshotAcquireInFlight() int32 {
	var total int32
	for i := range db.snapshotAcquireRO {
		total += db.snapshotAcquireRO[i].Load() + db.snapshotAcquireRO[i].alt.Load()
	}
	return total
}

func snapshotAcquireShard() int {
	var marker int
	p := uintptr(unsafe.Pointer(&marker))
	return int((p ^ (p >> 7) ^ (p >> 13)) & uintptr(snapshotAcquireShardMask))
}

// recover reads meta pages and restores state.
func (db *DB) recover() error {
	idx := db.idx.Load()
	if idx == nil || idx.pager == nil {
		return errors.New("missing pager")
	}
	p := idx.pager

	if p.PageCount() < 2 {
		if db.readOnly {
			return errors.New("read-only open requires an existing index with meta pages")
		}
		var err error
		if idx.primary != nil {
			err = db.initializeDurablePrimaryV5(idx)
		} else {
			err = db.initializeDurableRootV1(idx)
		}
		db.initializedThisOpen = err == nil
		return err
	}

	if idx.primary != nil {
		return db.recoverDurablePrimaryV5(idx)
	}
	selected, err := selectDurableRootWithMetadataV1(p, p.PageCount(), db.valueLogIdentityPins.MetadataOwner(), db.validateDurableDependencyManifestV1, db.dependencyDirectoryValidatorV2(idx))
	if err != nil {
		return err
	}
	selectionInstalled := false
	defer func() {
		if selectionInstalled {
			return
		}
		for i := range selected.SlotResources {
			selected.SlotResources[i].Release()
			selected.SlotResources[i] = nil
		}
	}()
	for _, record := range selected.SlotRecords {
		if record.CommitSeq != 0 && (record.Directory.RootPageID != 0) != db.dependencyDirectoryRequiredFeature {
			return fmt.Errorf("%w: dependency_directory_v2 feature and persisted root disagree; rebuild required", ErrLegacyFormatRebuildRequired)
		}
	}
	p.SetPageCount(selected.Record.TotalPages)
	if err := idx.allocator.EnableCOWV1(selected.Freelist, freelist.NewReservationLedger()); err != nil {
		return fmt.Errorf("enable recovered COW freelist: %w", err)
	}
	db.installDurableRootSelectionV1(selected)
	selectionInstalled = true
	return nil
}

func (db *DB) rootPageValid(p *pager.Pager, pageID uint64) bool {
	if pageID == 0 || p == nil {
		return false
	}
	data, err := p.Get(pageID)
	if err != nil {
		return false
	}
	n := node.NewNode(data)
	verifyAlways := p.VerifyOnRead()
	if verifyAlways || !p.IsVerified(pageID) {
		if !n.VerifyChecksum() {
			return false
		}
		if !verifyAlways {
			p.MarkVerified(pageID)
		}
	}
	switch n.Type() {
	case page.PageTypeLeaf, page.PageTypeInternal, page.PageTypePrimaryDirectory:
		return true
	default:
		return false
	}
}

func (db *DB) freelistHeadValid(p *pager.Pager, head uint64) bool {
	if head == 0 || p == nil {
		return true
	}
	data, err := p.Get(head)
	if err != nil {
		return false
	}
	n := node.NewNode(data)
	verifyAlways := p.VerifyOnRead()
	if verifyAlways || !p.IsVerified(head) {
		if !n.VerifyChecksum() {
			return false
		}
		if !verifyAlways {
			p.MarkVerified(head)
		}
	}
	return n.Type() == page.PageTypeFreelist
}

func (db *DB) readMeta(pageID uint64) (page.MetaPageBody, bool) {
	idx := db.idx.Load()
	if idx == nil || idx.pager == nil {
		return page.MetaPageBody{}, false
	}

	data, err := idx.pager.Get(pageID)
	if err != nil {
		return page.MetaPageBody{}, false
	}
	n := node.NewNode(data)

	verifyAlways := idx.pager.VerifyOnRead()
	if verifyAlways || !idx.pager.IsVerified(pageID) {
		if !n.VerifyChecksum() {
			return page.MetaPageBody{}, false
		}
		if !verifyAlways {
			idx.pager.MarkVerified(pageID)
		}
	}

	if n.Type() != page.PageTypeMeta {
		return page.MetaPageBody{}, false
	}
	body := data[page.PageHeaderSize:]
	// Meta page selection is still commit-sequence based. The command-WAL V1
	// decoder only changes how the selected page interprets the reserved
	// AppliedCommandLSN extension bytes: unmarked legacy pages decode as zero.
	return page.DecodeMetaBodyCommandWALV1(body), true
}

type finalizeCommitPost struct {
	accepted                          bool
	physicalSeal                      rootpublication.PhysicalSealReceipt
	oldState                          *DBState
	metrics                           adaptive.Metrics
	vlogRefDelta                      *valueLogRefDelta
	vlogRefTrackerAdvanced            bool
	commitSeq                         uint64
	vlogRefIndexID                    uint64
	kickPrune                         bool
	doPrune                           bool
	debug                             bool
	sync                              bool
	physicallyDurable                 bool
	start                             time.Time
	durSync1                          time.Duration
	durMeta                           time.Duration
	durSync2                          time.Duration
	persistLeafGenerationManifest     bool
	persistLeafGenerationIndexesOnly  bool
	persistLeafGenerationManifestView *leafGenerationManifest
	persistLeafGenerationStateView    *leafGenerationView
	persistLeafGenerationRawFileIDs   []uint32
	clearLeafGenerationPendingFileIDs []uint32
	drainLeafGenerationPending        bool
}

// finalizeCommitLockedWithOptions performs the durability-critical publish
// path. Every caller must bind its constructed roots to the exact visible
// commit sequence from which they were derived.
func (db *DB) finalizeCommitLockedWithOptions(newRootID uint64, sysRootID uint64, retired []uint64, sync bool, metrics adaptive.Metrics, touchedValueLogSegments []uint32, forceValueLogRefresh bool, vlogRefDelta *valueLogRefDelta, leafManifest *leafGenerationManifest, leafManifestRawFileIDs []uint32, opts finalizeCommitOptions) (retPost finalizeCommitPost, retErr error) {
	post := finalizeCommitPost{
		metrics: metrics,
	}
	// Producer closures are move-only inputs. Merge transfers their handles to
	// the durable candidate; every earlier exit releases them here.
	defer opts.durableResources.Release()
	prePublishErr := func(err error) error { return wrapFinalizeCommitError(err, true) }
	var admissionErr error
	owner := opts.privateCOWRewrite.rewriteOwner()
	if owner != nil {
		if owner != db.privateCOWOwner || opts.acceptedPrefixCut != nil || opts.commandWALPublish || opts.commandWALSeal != nil || len(opts.commandWALSealGroup) != 0 || opts.appliedCommandLSN != 0 || len(opts.appliedRanges) != 0 || opts.maxEntryRevision != 0 {
			admissionErr = ErrNativeSemanticUnsupported
		}
	}
	var tracked bool
	if admissionErr == nil {
		tracked, admissionErr = db.beginSemanticBackendOperation(owner, opts.acceptedPrefixCut != nil && opts.acceptedPrefixCut.Valid())
	}
	if admissionErr != nil {
		if opts.rootPublicationBuilder != nil {
			opts.rootPublicationBuilder.Release()
		}
		return post, prePublishErr(admissionErr)
	}
	defer db.endSemanticBackendOperation(tracked)
	if db.readOnly {
		return post, ErrReadOnly
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return post, err
	}
	if !opts.hasExpectedBaseCommitSeq {
		return post, errors.New("missing expected base commit sequence")
	}
	rootRuntime := db.rootPublication
	builder := opts.rootPublicationBuilder
	if rootRuntime != nil && builder == nil {
		var err error
		builder, err = rootRuntime.coordinator.AcquireBuilder(context.Background())
		if err != nil {
			return post, prePublishErr(fmt.Errorf("acquire root-publication builder: %w", publicRootPublicationErrorV1(err)))
		}
	}
	if builder != nil {
		defer builder.Release()
	}
	// Serialize before reading the visible meta projection. A preceding
	// publication may already have synced its durable meta while it is still
	// installing the matching in-memory state; preparing nextMeta before this
	// gate would then reuse the just-published commit sequence.
	durablePublishLocked := true
	releaseDurablePublishAction := opts.durablePublishRelease
	if opts.durablePublishLocked {
		if releaseDurablePublishAction == nil {
			// Preserve legacy test/caller safety while making the transferred-lock
			// contract explicit for every production prelocked path.
			releaseDurablePublishAction = func() { db.durablePublishMu.Unlock() }
		}
	} else {
		db.durablePublishMu.Lock()
		releaseDurablePublishAction = func() {
			db.durablePublishMu.Unlock()
		}
	}
	releaseDurablePublish := func() {
		if !durablePublishLocked {
			return
		}
		durablePublishLocked = false
		releaseDurablePublishAction()
	}
	if opts.packedRootPublication == nil {
		defer releaseDurablePublish()
	}
	// A pack that has not activated owns the durable gate through rollback
	// of its promoted children. Queued activation releases the transferred gate.
	if opts.poisonUnacceptedRawWAL {
		defer func() {
			if retErr != nil && !retPost.accepted {
				db.commandWALFlushPoisoned.Store(true)
			}
		}()
	}
	// A publication that owned the durable gate while this caller waited may
	// have crossed an outcome-ambiguous cut and poisoned the open handle. The
	// admission check above cannot authorize work after that predecessor, and
	// dependency capture is allowed to use projections that take no snapshot.
	// Recheck while serialized before deriving or materializing another meta.
	if err := db.commandWALPoisonedError(); err != nil {
		return post, err
	}
	if opts.hasExpectedBaseCommitSeq {
		db.mu.RLock()
		currentCommitSeq := db.meta.CommitSeq
		db.mu.RUnlock()
		if currentCommitSeq != opts.expectedBaseCommitSeq {
			return post, wrapFinalizeCommitError(fmt.Errorf("%w: base=%d current=%d", errDurableRootCandidateStale, opts.expectedBaseCommitSeq, currentCommitSeq), true)
		}
	}
	idx := opts.durableIndex
	if idx == nil {
		idx = db.idx.Load()
	}
	if idx == nil {
		return post, errors.New("missing index")
	}
	valueLogAppender := db.currentValueLogAppender()

	debugTiming := commitTimingEnabled()
	var (
		start    time.Time
		durSync1 time.Duration
		durMeta  time.Duration
		durSync2 time.Duration
	)
	if debugTiming {
		start = time.Now()
	}
	var inlinePublishPrepareGuard *finalizeCommitPrepareGuard
	if !opts.skipPrePublishFlush {
		db.publishPrepareMu.RLock()
		inlinePublishPrepareGuard = &finalizeCommitPrepareGuard{db: db}
		defer inlinePublishPrepareGuard.Release()
		t0 := time.Now()
		if err := db.flushFinalizeCommitDurability(idx, valueLogAppender, sync); err != nil {
			return post, prePublishErr(err)
		}
		if debugTiming {
			durSync1 = time.Since(t0)
		}
	}
	var watermarkWait, watermarkHold time.Duration

	// 1. Data/leaf-log/value-log flush is complete here. Prepared publish callers
	// may have done it outside commit serialization; ordinary callers did it
	// above through flushFinalizeCommitDurability.

	// 2. Prepare Meta - Short Lock
	lockStart := time.Now()
	db.mu.Lock()
	watermarkWait += time.Since(lockStart)
	holdStart := time.Now()
	oldUserRootID := db.meta.UserRootPageID
	oldSysRootID := db.meta.SystemRootPageID
	oldTotalPages := db.meta.TotalPages
	nextMeta := db.meta
	nextMeta.CommitSeq++
	nextMeta.UserRootPageID = newRootID
	nextMeta.SystemRootPageID = sysRootID
	nextMeta.FreelistHeadID = idx.allocator.Head()
	nextMeta.TotalPages = idx.pager.PageCount()
	if opts.commandWALPublish {
		if db.commandJournalPool != nil {
			db.absorbCommandWALPoolBarriersLocked(&opts)
		}
		if err := durabilitycut.EmitLSN(durabilitycut.BeforeAppliedLSNAdvance, durabilitycut.ResourceMeta, db.dir, opts.appliedCommandLSN); err != nil {
			db.mu.Unlock()
			watermarkHold += time.Since(holdStart)
			return post, prePublishErr(err)
		}
		if err := validateCommandWALPublishLocked(db.meta, newRootID, sysRootID, opts); err != nil {
			db.mu.Unlock()
			watermarkHold += time.Since(holdStart)
			return post, prePublishErr(err)
		}
		nextMeta.AppliedCommandLSN = opts.appliedCommandLSN
		if err := durabilitycut.EmitLSN(durabilitycut.AfterAppliedLSNAdvance, durabilitycut.ResourceMeta, db.dir, opts.appliedCommandLSN); err != nil {
			db.mu.Unlock()
			watermarkHold += time.Since(holdStart)
			return post, prePublishErr(err)
		}
	}
	if opts.maxEntryRevision != page.LegacyEntryRevision && uint64(opts.maxEntryRevision) > nextMeta.MaxEntryRevision {
		nextMeta.MaxEntryRevision = uint64(opts.maxEntryRevision)
	}

	db.mu.Unlock()
	watermarkHold += time.Since(holdStart)

	if db.testFailFinalizeCommit.Load() {
		return post, prePublishErr(errTestFinalizeCommitFailpoint)
	}
	// Every newly reachable external segment must be registered before the
	// immutable manifest captures its exact identity. Visible-state installation
	// consumes that bounded registered inventory without a directory scan.
	if db.valueLogManager != nil {
		if _, err := db.registerLeafPageLogSegmentsForPublish(); err != nil {
			return post, prePublishErr(err)
		}
		if valueLogAppender != nil {
			segments, err := valueLogAppenderCurrentSegments(valueLogAppender)
			if err != nil {
				return post, prePublishErr(err)
			}
			for _, segment := range segments {
				if segment.Path == "" || segment.FileID == 0 {
					continue
				}
				if _, err := db.ensureValueLogSegmentRegisteredAt(segment.Path, segment.FileID); err != nil {
					return post, prePublishErr(err)
				}
			}
		}
	}
	if rootRuntime != nil {
		return db.finalizeQueuedRootPublicationV1(
			rootRuntime, builder, idx, nextMeta, oldUserRootID, newRootID,
			retired, sync, post, vlogRefDelta, leafManifest,
			leafManifestRawFileIDs, opts, inlinePublishPrepareGuard,
			releaseDurablePublish,
		)
	}

	// 3. Materialize the COW inventory, sync the exact index identity, write the
	// alternate durable-meta slot once, and sync that slot. The durable-root
	// publisher owns the only V1 meta mutation path.
	t0 := time.Now()
	var err error
	// Capture the candidate's external closure before taking rootReuseMu. The
	// full-scan fallback uses an ordinary snapshot, which must enter through the
	// reader side of that gate. Root serialization and durablePublishMu keep the
	// logical candidate fixed while the closure is captured; the exclusive gate
	// below then seals new old-generation readers before reuse is sampled.
	var durableResources *rootpublication.StableResourceSet
	var manifestUpdate ordinaryLeafManifestPublication
	var opDependenciesPreSynced bool
	if db.durableRoot.pending == nil {
		durableResources, err = db.captureDurableRootResourcesV1(idx, nextMeta, vlogRefDelta, opts.durableResources, opts.durableResourceRequirements, opts.durableResourceMutation, opts.durableResourceAppendMutation, opts.durableResourceRequirementWork, opts.durableResourceRequirementsFallback, opts.valueLogPublicationLocked, opts.publishTiming)
		if err != nil {
			return post, wrapFinalizeCommitError(fmt.Errorf("capture durable-root dependencies: %w", err), true)
		}
		if leafManifest == nil || (opts.packedRootPublication != nil && !opts.leafManifestAlreadyPersistent) {
			durableResources, manifestUpdate, err = db.bindPublicationLeafManifest(durableResources, idx, nextMeta, leafManifest, leafManifestRawFileIDs, &opts)
			if err != nil {
				return post, prePublishErr(err)
			}
			if manifestUpdate.prepared != nil {
				defer func() {
					retErr = errors.Join(retErr, manifestUpdate.finish(db.publicationPoisoned.Load()))
				}()
			}
		}
		if manifestUpdate.prepared == nil && leafManifest == nil {
			opManifest, opRawFileIDs, opPreSynced, opErr := db.prepareSyncOperationalLeafManifest(durableResources, nextMeta, sync, &post, &opts)
			if opErr != nil {
				return post, prePublishErr(errors.Join(opErr, db.releaseCapturedRootResources(durableResources)))
			}
			if opManifest != nil {
				leafManifest, leafManifestRawFileIDs = opManifest, opRawFileIDs
			}
			opDependenciesPreSynced = opPreSynced
		}
	} else if opts.durableResources != nil {
		opts.durableResources.Release()
		return post, wrapFinalizeCommitError(errors.New("durable-root retry received replacement producer resources"), true)
	}
	// Seal new base-generation captures before the reuse capability is sampled.
	// The gate remains held until publishSnapshotView exposes the same root that
	// the durable meta and allocator generation make authoritative.
	db.rootReuseMu.Lock()
	rootReuseLocked := true
	defer func() {
		if rootReuseLocked {
			db.rootReuseMu.Unlock()
		}
	}()
	candidate, prepareErr := db.prepareOrResumeDurableRootCandidateV1(idx, nextMeta, retired, durableResources, opts.closeTeardownPinned)
	if prepareErr != nil {
		return post, wrapFinalizeCommitError(prepareErr, !errors.Is(prepareErr, ErrRecoveryRequired))
	}
	if opDependenciesPreSynced {
		candidate.dependenciesPreSynced = true
	}
	if manifestUpdate.prepared != nil {
		if manifestUpdate.dependenciesPreSynced {
			candidate.dependenciesPreSynced = true
		}
		db.inlineLeafManifest = &inlineLeafManifestPublication{candidate: candidate, update: manifestUpdate}
		manifestUpdate = ordinaryLeafManifestPublication{}
	}
	inline := db.inlineLeafManifest
	hasInlineManifest := inline != nil && inline.candidate == candidate
	if hasInlineManifest {
		leafManifest, leafManifestRawFileIDs = inline.update.staged.manifest, inline.update.staged.rawFileIDs
		inline.update.bind(&post, &opts)
	}
	// The immutable candidate now owns its allocator reservations and exact
	// resource handles. Any remaining build locks can be released before sync.
	opts.releaseRootConstruction()
	if hook := db.testDurableRootCandidatePreparedHook; hook != nil {
		hook()
	}
	nextMeta, err = db.executeDurableRootCandidateWithRetryV1(candidate)
	if err != nil {
		if hasInlineManifest && !db.publicationPoisoned.Load() {
			// A completed durable install can still report a resource cleanup
			// failure. The visible predecessor cannot admit another write.
			db.publicationPoisoned.Store(true)
			err = wrapFinalizeCommitError(errors.Join(err, ErrRecoveryRequired), false)
		}
		return post, err
	}
	poisonVisibleInstall := func(err error) (finalizeCommitPost, error) {
		db.publicationPoisoned.Store(true)
		return post, wrapFinalizeCommitError(errors.Join(err, ErrRecoveryRequired), false)
	}
	if db.testFailDurableRootVisibleInstall.Load() {
		return poisonVisibleInstall(errTestDurableRootVisibleInstallFailpoint)
	}
	if debugTiming {
		durMeta = time.Since(t0)
	}

	// 4. Update visible state. Page retirement is part of the COW generation
	// sealed by publishDurableRootV1, never an in-memory graveyard side effect.
	lockStart = time.Now()
	db.mu.Lock()
	watermarkWait += time.Since(lockStart)
	holdStart = time.Now()
	db.meta = nextMeta
	if opts.commandWALPublish && db.commandJournalPool != nil {
		db.pruneCommandWALPoolBarriersThrough(nextMeta.AppliedCommandLSN)
	}
	db.advanceEntryRevisionFloor(page.EntryRevision(nextMeta.MaxEntryRevision))
	db.metaPageID = db.durableRoot.slot
	post.oldState = db.state.Load()
	var valueLogSet *valuelog.Set
	if db.valueLogManager != nil {
		// The exact durable-root closure has already resolved and retained every
		// reachable external segment, and unresolved producer registrations fail
		// before the alternate meta is mutated. A broad directory scan here would
		// add unrelated files rather than strengthen the candidate closure.
		valueLogSet = db.valueLogManager.CurrentSetNoRefresh()
	}
	var leafGenerationView *leafGenerationView
	if leafManifest != nil {
		db.leafGenerationManifest = leafManifest
		post.persistLeafGenerationManifest = !opts.leafManifestAlreadyPersistent
		post.persistLeafGenerationIndexesOnly = opts.leafManifestAlreadyPersistent
		post.persistLeafGenerationManifestView = leafManifest
		post.persistLeafGenerationRawFileIDs = append(post.persistLeafGenerationRawFileIDs[:0], leafManifestRawFileIDs...)
		leafGenerationView = db.leafGenerationViewForManifest(leafManifest)
	}
	if db.leafPageLog != nil && !opts.ordinaryLeafManifestBound {
		stagedLeafManifest, err := db.stagedLeafGenerationManifestWithPendingResult(db.leafGenerationManifest, 0, nextMeta.CommitSeq)
		if err != nil {
			db.mu.Unlock()
			return poisonVisibleInstall(err)
		}
		if stagedLeafManifest.changed {
			leafGenerationView = db.leafGenerationViewForManifest(stagedLeafManifest.manifest)
			post.persistLeafGenerationManifest = true
			post.persistLeafGenerationManifestView = stagedLeafManifest.manifest
			post.persistLeafGenerationStateView = leafGenerationView
			post.persistLeafGenerationRawFileIDs = append(post.persistLeafGenerationRawFileIDs, stagedLeafManifest.rawFileIDs...)
			post.clearLeafGenerationPendingFileIDs = append(post.clearLeafGenerationPendingFileIDs[:0], stagedLeafManifest.pendingFileIDs...)
		}
	}
	if leafGenerationView == nil {
		leafGenerationView = db.currentLeafGenerationView()
	}
	newState := &DBState{
		CommitSeq:         nextMeta.CommitSeq,
		RootPageID:        nextMeta.UserRootPageID,
		SystemRootPageID:  nextMeta.SystemRootPageID,
		AppliedCommandLSN: nextMeta.AppliedCommandLSN,
		MaxEntryRevision:  page.EntryRevision(nextMeta.MaxEntryRevision),
		ValueLogSet:       valueLogSet,
		LeafGenerations:   leafGenerationView,
	}
	if leafGenerationView != nil {
		db.leafGenerationStateVersion++
		newState.LeafGenerationStateVersion = db.leafGenerationStateVersion
	}
	db.state.Store(newState)
	opts.privateCOWRewrite.captureAcceptedState(newState)
	if opts.commandWALPublish {
		previousApplied := uint64(0)
		if post.oldState != nil {
			previousApplied = post.oldState.AppliedCommandLSN
		}
		db.observeCommandWALCovered(previousApplied, nextMeta.AppliedCommandLSN)
	}
	db.publishSnapshotView(idx, newState, db.valueLogManager, nil, opts.negativeCoverage)
	post.commitSeq = nextMeta.CommitSeq
	post.vlogRefIndexID = idx.id
	post.vlogRefDelta = vlogRefDelta
	if db.leafPageLog != nil && len(post.clearLeafGenerationPendingFileIDs) == 0 {
		post.drainLeafGenerationPending = true
	}
	db.applyPhysicalRootRewriteCommit(idx.pager, retired, opts.physicalRootRewrites, nextMeta.CommitSeq)
	db.mu.Unlock()
	opts.conditionalMutation.record(db, nextMeta.CommitSeq)
	db.rootReuseMu.Unlock()
	rootReuseLocked = false
	watermarkHold += time.Since(holdStart)
	db.observePublishWatermark(watermarkWait, watermarkHold, watermarkWait+watermarkHold)
	commitWriteBytes := int64(metrics.IndexWriteBytes) + int64(metrics.PrimaryBytesWritten)
	if retiredBytes := int64(len(retired)) * page.PageSize; retiredBytes > commitWriteBytes {
		commitWriteBytes = retiredBytes
	}
	if nextMeta.TotalPages > oldTotalPages {
		if allocBytes := int64(nextMeta.TotalPages-oldTotalPages) * page.PageSize; allocBytes > commitWriteBytes {
			commitWriteBytes = allocBytes
		}
	}
	if commitWriteBytes == 0 && (newRootID != oldUserRootID || sysRootID != oldSysRootID) {
		commitWriteBytes = page.PageSize
	}

	// The reachability tracker is publication input for the next durable
	// candidate, so advance it before durablePublishMu can pass to another
	// publisher. Deferring this to caller post-work permits out-of-order deltas
	// and can make a sequence-current tracker carry counts from an older root.
	if db.valueLogRefTracker != nil {
		if post.vlogRefDelta != nil {
			if err := db.valueLogRefTracker.applyDelta(post.commitSeq, post.vlogRefIndexID, post.vlogRefDelta); err != nil {
				db.valueLogRefTracker.invalidate()
				db.reportError(err)
			}
		} else {
			db.valueLogRefTracker.invalidate()
		}
		post.vlogRefTrackerAdvanced = true
	}
	post.kickPrune = db.pruner.Enabled()
	post.doPrune = !post.kickPrune
	post.sync = sync
	post.physicallyDurable = sync
	if debugTiming {
		post.debug = true
		post.start = start
		post.durSync1 = durSync1
		post.durMeta = durMeta
		post.durSync2 = durSync2
	}
	if !opts.skipConditionalRootConflict {
		db.conditionalRecordRootCommit(oldUserRootID, newRootID, post.commitSeq)
	}
	if opts.recordVacuumMutation != nil {
		opts.recordVacuumMutation()
	}
	if hasInlineManifest {
		db.inlineLeafManifest = nil
		_ = inline.update.finish(true)
	}
	releaseDurablePublish()
	if commitWriteBytes > 0 {
		db.observePublishedWriteBytes(commitWriteBytes)
	}
	if opts.onAccepted != nil {
		opts.onAccepted()
	}

	return post, nil
}

func (db *DB) finalizeCommitPostWork(post finalizeCommitPost) {
	var durPrune time.Duration
	if post.physicallyDurable {
		db.notifySystemOpsSyncedThrough(post.commitSeq)
	}

	if post.vlogRefDelta != nil {
		defer releaseValueLogRefDelta(post.vlogRefDelta)
	}
	if db.valueLogRefTracker != nil && !post.vlogRefTrackerAdvanced {
		if post.vlogRefDelta != nil {
			if err := db.valueLogRefTracker.applyDelta(post.commitSeq, post.vlogRefIndexID, post.vlogRefDelta); err != nil {
				db.valueLogRefTracker.invalidate()
				db.reportError(err)
			}
		} else {
			db.valueLogRefTracker.invalidate()
		}
	}

	// Keep pruning out of the commit serialization critical section.
	if post.kickPrune {
		db.pruner.Kick()
	} else if post.doPrune {
		t0 := time.Now()
		db.Prune()
		if post.debug {
			durPrune = time.Since(t0)
		}
	}

	if post.oldState != nil {
		if post.oldState.primaryRoot != nil {
			_, e := post.oldState.primaryRoot.arena.Drop(post.oldState.primaryRoot.ref, nil)
			if e != nil {
				db.reportError(e)
			}
		}
		_ = db.valueLogManager.Release(post.oldState.ValueLogSet)
	}
	if post.persistLeafGenerationManifest || post.persistLeafGenerationIndexesOnly || post.drainLeafGenerationPending || len(post.clearLeafGenerationPendingFileIDs) > 0 || (post.sync && db.indexOuterLeavesInValueLog && db.leafGenerationManifestDirty.Load()) {
		var (
			persistErr                 error
			pendingErr                 error
			clearPending               bool
			assignPersisted            bool
			manifestPersisted          bool
			persistRecordLengthFileIDs []uint32
		)
		db.commitMu.Lock()
		if post.persistLeafGenerationManifest {
			db.durablePublishMu.Lock()
			db.mu.RLock()
			currentManifest := db.leafGenerationManifest
			db.mu.RUnlock()
			currentState := db.state.Load()
			switch {
			case currentManifest == post.persistLeafGenerationManifestView:
				manifestPersisted = true
			case post.persistLeafGenerationStateView != nil && currentState != nil && currentState.LeafGenerations == post.persistLeafGenerationStateView:
				manifestPersisted = true
				assignPersisted = true
			}
			if manifestPersisted {
				if post.sync {
					persistErr = db.replaceLeafGenerationManifest(post.persistLeafGenerationManifestView)
					if persistErr == nil {
						db.leafGenerationManifestDirty.Store(false)
						clearPending = len(post.clearLeafGenerationPendingFileIDs) > 0
						if assignPersisted {
							db.mu.Lock()
							if state := db.state.Load(); state != nil && state.LeafGenerations == post.persistLeafGenerationStateView {
								db.leafGenerationManifest = post.persistLeafGenerationManifestView
							}
							db.mu.Unlock()
						}
					}
				} else {
					// Operational manifest updates on relaxed commits are deferred
					// until a sync commit, Checkpoint, Close, or leaf-generation
					// maintenance call. Crash reopen reconciles any unrecorded
					// leaf-log segments directly from disk.
					clearPending = len(post.clearLeafGenerationPendingFileIDs) > 0
					if assignPersisted {
						db.mu.Lock()
						if state := db.state.Load(); state != nil && state.LeafGenerations == post.persistLeafGenerationStateView {
							db.leafGenerationManifest = post.persistLeafGenerationManifestView
						}
						db.mu.Unlock()
					}
					db.leafGenerationManifestDirty.Store(true)
				}
			}
			db.durablePublishMu.Unlock()
			if manifestPersisted && persistErr == nil {
				if post.sync {
					persistRecordLengthFileIDs = post.persistLeafGenerationRawFileIDs
				} else {
					db.queueDeferredLeafGenerationRecordLengthIndexes(post.persistLeafGenerationRawFileIDs)
				}
			}
		} else if post.persistLeafGenerationIndexesOnly {
			if post.sync {
				persistRecordLengthFileIDs = post.persistLeafGenerationRawFileIDs
			} else {
				db.queueDeferredLeafGenerationRecordLengthIndexes(post.persistLeafGenerationRawFileIDs)
			}
			clearPending = len(post.clearLeafGenerationPendingFileIDs) > 0
		} else if len(post.clearLeafGenerationPendingFileIDs) > 0 {
			clearPending = true
		}
		if clearPending {
			db.clearLeafGenerationPendingFileIDs(post.clearLeafGenerationPendingFileIDs)
		}
		if post.drainLeafGenerationPending {
			state := db.state.Load()
			if state != nil {
				pendingErr = db.noteLeafGenerationPendingFileIDs(0, state.CommitSeq)
			}
		}
		db.commitMu.Unlock()
		if post.sync && persistErr == nil && db.leafGenerationManifestDirty.Load() {
			if err := db.flushDeferredLeafGenerationManifest(); err != nil {
				persistErr = err
			}
		}
		if len(persistRecordLengthFileIDs) > 0 {
			db.persistLeafGenerationRecordLengthIndexes(persistRecordLengthFileIDs)
		}
		if persistErr != nil {
			// The commit is already durable and published at this point. Returning
			// this error to the caller would make retry behavior unsafe.
			db.reportError(persistErr)
		}
		if pendingErr != nil {
			db.reportError(pendingErr)
		}
	}

	if db.adaptive != nil {
		db.adaptive.RecordCommit(post.metrics)
	}

	if post.debug {
		commitTimingPrintf(
			"treedb: commit_timing sync=%t sync1=%s meta=%s sync2=%s prune=%s total=%s\n",
			post.sync,
			post.durSync1,
			post.durMeta,
			post.durSync2,
			durPrune,
			time.Since(post.start),
		)
	}
}

// finalizeAcceptedCommitPostWorkOnError completes the non-serialized work for
// a candidate whose ownership and visible-state activation already crossed the
// point of no return, even though a later admission or durability wait failed.
//
// The value-log ref delta remains producer-owned on every error return. Clear
// it from this post-work copy so the producer's existing error cleanup releases
// it exactly once; all other accepted-publication work belongs to the DB and
// must not be deferred to a later durability retry.
func (db *DB) finalizeAcceptedCommitPostWorkOnError(post finalizeCommitPost) finalizeCommitPost {
	if !post.accepted {
		return post
	}
	post.vlogRefDelta = nil
	db.finalizeCommitPostWork(post)
	// Accepted COW groups still need this exact physical receipt to complete
	// their original handoff when the durability wait reports an interruption.
	return finalizeCommitPost{accepted: true, commitSeq: post.commitSeq, physicalSeal: post.physicalSeal}
}

// finalizeCommitReleasingRootSerialization transfers a completed root build to
// the durable publisher. The caller must hold every lock named by release. The
// expected base sequence must be the visible commit observed before root
// construction began; sampling it in this helper would let a predecessor
// activate after construction but before finalization and bless a stale root.
//
// The helper acquires publication serialization in root-lock order, releases those
// locks before legacy dependency preparation, and keeps the durable publisher
// locked through candidate preparation, exact I/O, and visible-state install.
func (db *DB) finalizeCommitReleasingRootSerialization(
	newRootID uint64,
	sysRootID uint64,
	retired []uint64,
	sync bool,
	metrics adaptive.Metrics,
	touchedValueLogSegments []uint32,
	forceValueLogRefresh bool,
	vlogRefDelta *valueLogRefDelta,
	leafManifest *leafGenerationManifest,
	leafManifestRawFileIDs []uint32,
	opts finalizeCommitOptions,
	expectedBaseCommitSeq uint64,
	release func(),
	onError func(error),
) (finalizeCommitPost, error) {
	if release == nil {
		return finalizeCommitPost{}, errors.New("missing root-serialization release")
	}
	if hook := db.testBeforeFinalizeCommitHook; hook != nil {
		hook()
	}
	if opts.durableIndex == nil {
		opts.durableIndex = db.idx.Load()
	}
	opts.expectedBaseCommitSeq = expectedBaseCommitSeq
	opts.hasExpectedBaseCommitSeq = true
	rootRuntime := db.rootPublication
	var builder *rootpublication.BuilderToken
	if rootRuntime != nil {
		var err error
		builder, err = rootRuntime.coordinator.AcquireBuilder(context.Background())
		if err != nil {
			err = publicRootPublicationErrorV1(err)
			if onError != nil {
				onError(err)
			}
			return finalizeCommitPost{}, fmt.Errorf("acquire root-publication builder: %w", err)
		}
		defer builder.Release()
	}
	durablePublishLocked := false
	releaseDurablePublish := func() {
		if durablePublishLocked {
			db.durablePublishMu.Unlock()
			durablePublishLocked = false
		}
	}
	db.durablePublishMu.Lock()
	durablePublishLocked = true
	defer releaseDurablePublish()
	release()
	if hook := db.testAfterFinalizeRootSerializationReleaseHook; hook != nil {
		hook()
	}

	prepareStart := time.Now()
	guard, err := db.prepareFinalizeCommitDurability(sync)
	if opts.publishTiming != nil {
		opts.publishTiming.FinalizePrepareDurability += time.Since(prepareStart)
	}
	if err != nil {
		if onError != nil {
			onError(err)
		}
		return finalizeCommitPost{}, err
	}
	defer guard.Release()

	opts.skipPrePublishFlush = true
	opts.durablePublishLocked = true
	opts.durablePublishRelease = releaseDurablePublish
	opts.rootPublicationBuilder = builder
	opts.releaseRootSerialization = func() {}
	post, err := db.finalizeCommitLockedWithOptions(
		newRootID, sysRootID, retired, sync, metrics, touchedValueLogSegments,
		forceValueLogRefresh, vlogRefDelta, leafManifest, leafManifestRawFileIDs, opts,
	)
	if err != nil && !post.accepted && onError != nil {
		onError(err)
	}
	return post, err
}

// CommitAtState synchronously persists a manually constructed user root only
// when the visible commit sequence and roots still match the caller's basis.
// Callers must capture basis before constructing newRootID.
func (db *DB) CommitAtState(newRootID uint64, basis StateToken) error {
	return db.commitManualRoot(newRootID, basis, true)
}

// ForceCommit synchronously force-sets a manually constructed user root. It
// intentionally does not detect publications that occurred while newRootID was
// constructed. Prefer CommitAtState unless last-writer-wins replacement is the
// explicit operation.
func (db *DB) ForceCommit(newRootID uint64) error {
	return db.commitManualRoot(newRootID, StateToken{}, false)
}

func (db *DB) commitManualRoot(newRootID uint64, basis StateToken, conditional bool) error {
	if db.readOnly {
		return ErrReadOnly
	}
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	if err := db.rejectUnloggedCommandWALRootPublish(); err != nil {
		return err
	}
	for {
		post, err := db.commitManualRootAttempt(newRootID, basis, conditional)
		if err == nil {
			db.finalizeCommitPostWork(post)
			return nil
		}
		if !errors.Is(err, errDurableRootCandidateStale) {
			return err
		}
		if conditional {
			return fmt.Errorf(
				"%w: manual root basis advanced during publication from commit=%d",
				ErrConcurrentModification,
				basis.CommitSeq,
			)
		}
	}
}

func (db *DB) commitManualRootAttempt(newRootID uint64, basis StateToken, conditional bool) (finalizeCommitPost, error) {
	db.writeMu.Lock()
	writeLocked := true
	defer func() {
		if writeLocked {
			db.writeMu.Unlock()
		}
	}()
	if err := db.checkWriteAdmissionLocked(); err != nil {
		return finalizeCommitPost{}, err
	}

	db.mu.RLock()
	userRoot := db.meta.UserRootPageID
	sysRoot := db.meta.SystemRootPageID
	baseSeq := db.meta.CommitSeq
	db.mu.RUnlock()
	if conditional && (baseSeq != basis.CommitSeq || userRoot != basis.RootPageID || sysRoot != basis.SystemRootPageID) {
		return finalizeCommitPost{}, fmt.Errorf(
			"%w: manual root basis commit=%d/%d user_root=%d/%d system_root=%d/%d",
			ErrConcurrentModification,
			basis.CommitSeq, baseSeq,
			basis.RootPageID, userRoot,
			basis.SystemRootPageID, sysRoot,
		)
	}

	return db.finalizeCommitReleasingRootSerialization(
		newRootID, sysRoot, nil, true, adaptive.Metrics{}, nil, true, nil, nil, nil,
		finalizeCommitOptions{closeTeardownPinned: true},
		baseSeq,
		func() {
			db.writeMu.Unlock()
			writeLocked = false
		},
		nil,
	)
}

// Checkpoint forces a durable boundary for previously-published backend state.
//
// Registered higher-level executors may first publish pending acknowledged
// writes through an unlocked barrier drain. The checkpoint itself does not
// advance CommitSeq; it seals the resulting previously-published backend state.
func (db *DB) Checkpoint() error {
	return db.checkpoint(false)
}

// CheckpointAndConvergeCommandWAL establishes a durable checkpoint boundary
// and, when command-WAL is enabled on a direct backend DB (without a private
// COW owner), converges the alternate durable root slot so covered command-WAL
// segments are removed immediately instead of lingering until a later write or
// Close. Callers that require CommitSeq to remain unchanged should call
// Checkpoint directly.
func (db *DB) CheckpointAndConvergeCommandWAL() error {
	if db == nil {
		return ErrClosed
	}
	if !db.commandWAL || db.privateCOWOwner != nil {
		return db.Checkpoint()
	}
	if err := db.CheckpointForImmediateCommandWALCleanup(); err != nil {
		return err
	}
	preScan := db.StartCommandWALClosedSegmentPreScan()
	if err := db.RefreshCommandWALCheckpointFallback(); err != nil {
		preScan.Close()
		return err
	}
	return db.CleanupCommandWALCoveredSegmentsAtCheckpointWithPreScan(true, preScan)
}

// CheckpointWithoutCommandWALCleanup establishes the same durable boundary as
// Checkpoint while retaining covered command-WAL segments on disk (for example,
// for PITR backup export). It preserves full rotated-segment sync barriers.
func (db *DB) CheckpointWithoutCommandWALCleanup() error {
	return db.checkpointWithCommandWALCleanupMode(false, false, false)
}

// CheckpointForImmediateCommandWALCleanup establishes the durable checkpoint
// boundary for callers (such as CheckpointAndConvergeCommandWAL and public
// treedb.DB.Checkpoint) that immediately converge the fallback root slot and
// unlink covered command-WAL segments before returning. Under
// DurabilityWALOnRelaxed, once the durable root covers frontier, it may skip
// fsyncing already-closed rotated WAL segments that cleanup is about to remove.
func (db *DB) CheckpointForImmediateCommandWALCleanup() error {
	return db.checkpointWithCommandWALCleanupMode(false, false, true)
}

// MaintainCommandWALCoveredPrefix rotates the physical command-WAL prefix and
// removes only segments already covered by recovery-selectable durable roots.
// Automatic cache maintenance uses this instead of Checkpoint so deferred root
// publication remains under the existing coordinator's debt policy.
func (db *DB) MaintainCommandWALCoveredPrefix() error {
	if db == nil {
		return ErrClosed
	}
	for {
		db.maintenanceMu.Lock()
		pending, err := db.prepareCommandWALCoveredPrefixCleanupLocked(false)
		if err == nil && pending {
			err = db.cleanupCommandWALCoveredSegmentsAtCheckpointV1(true)
		}
		db.maintenanceMu.Unlock()
		drain := commandWALPendingDrain(err)
		if drain == nil {
			return err
		}
		if err := drain.Drain(); err != nil {
			return err
		}
	}
}

// PrepareCommandWALCoveredPrefixCleanup closes the recovery-covered physical
// prefix without scanning or deleting covered segments. The caching layer uses
// this internal capability during automatic checkpoints so it can release its
// writer frontier before consuming cleanup debt on its existing worker.
func (db *DB) PrepareCommandWALCoveredPrefixCleanup() (bool, error) {
	if db == nil {
		return false, ErrClosed
	}
	for {
		db.maintenanceMu.Lock()
		pending, err := db.prepareCommandWALCoveredPrefixCleanupLocked(true)
		db.maintenanceMu.Unlock()
		drain := commandWALPendingDrain(err)
		if drain == nil {
			return pending, err
		}
		if err := drain.Drain(); err != nil {
			return false, err
		}
	}
}

// durableRootAppliedCommandLSN returns the minimum AppliedCommandLSN across all
// non-empty recovery-selectable on-disk durable root slots under
// durablePublishMu (matching command_wal_cleanup_proof.go). Using the minimum
// across every recovery-selectable slot ensures any skipped relaxed WAL segment
// is covered by both durable roots and remains eligible for deferred cleanup
// even if crash recovery trims a torn frame at or below this frontier. It fails
// closed to 0 whenever durable-root publication is pending, ambiguous, or
// inconsistent so callers fall back to full barriers.
func (db *DB) durableRootAppliedCommandLSN() uint64 {
	if db == nil {
		return 0
	}
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	if db.durableRoot.pending != nil || len(db.durableRoot.ambiguous) != 0 || db.durableRoot.slot > 1 {
		return 0
	}
	selectedCommit := db.durableRoot.slotCommit[db.durableRoot.slot]
	if selectedCommit == 0 ||
		db.durableRoot.record.CommitSeq != selectedCommit ||
		db.durableRoot.slotRecord[db.durableRoot.slot] != db.durableRoot.record ||
		db.durableRoot.slotMeta[db.durableRoot.slot] != db.durableRoot.meta {
		return 0
	}
	var (
		rootCount      int
		cleanupThrough uint64
	)
	for slot := uint64(0); slot < 2; slot++ {
		commitSeq := db.durableRoot.slotCommit[slot]
		if commitSeq == 0 {
			continue
		}
		record := db.durableRoot.slotRecord[slot]
		meta := db.durableRoot.slotMeta[slot]
		if record.CommitSeq != commitSeq || meta.CommitSeq != commitSeq {
			return 0
		}
		if rootCount == 0 || record.AppliedCommandLSN < cleanupThrough {
			cleanupThrough = record.AppliedCommandLSN
		}
		rootCount++
	}
	if rootCount == 0 {
		return 0
	}
	return cleanupThrough
}

func (db *DB) prepareCommandWALCoveredPrefixCleanupLocked(automatic bool) (bool, error) {
	if db.closing.Load() {
		return false, ErrClosed
	}
	if db.readOnly {
		return false, ErrReadOnly
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return false, err
	}
	if hook := db.testStorageMaintenanceAfterLockHook; hook != nil {
		if err := hook("command-wal-covered-prefix"); err != nil {
			return false, err
		}
	}
	// Keep the runtime and journal alive from the capability check through
	// rotation and cleanup. Close takes this lock exclusively before tearing
	// either resource down.
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	// Online vacuum replaces the runtime under db.mu. Snapshot it there before
	// deciding whether covered-prefix maintenance is available; teardownMu keeps
	// the DB runtime and journal alive through this pass.
	db.mu.RLock()
	hasRootPublication := db.rootPublication != nil && db.rootPublication.coordinator != nil
	db.mu.RUnlock()
	if !db.commandWAL || db.commandJournal == nil || !hasRootPublication {
		return false, db.checkpointTeardownPinned(true, true, false)
	}

	var sealed commitlog.SealedRotationDebt
	if automatic && db.commandJournalPool == nil && db.nativeSemanticActive.Load() && db.durability == DurabilityWALOnRelaxed {
		candidate, volume := db.commandJournal.SealedDebtForMaintenance()
		if volume != (rootpublication.StableIdentity{}) {
			dedicated, err := db.commandWALHasDedicatedVolume(volume)
			if err != nil {
				db.retainOriginalCleanupError(err)
				return false, err
			}
			if dedicated {
				sealed = candidate
			}
		}
	}
	// Covered-prefix maintenance is retryable. Never wait for a public vacuum's
	// publish guard while holding maintenanceMu: vacuum takes those locks in the
	// opposite order before entering backend maintenance.
	if !db.commandWALRawPublishMu.TryLock() {
		return false, nil
	}
	unlockCommandWALPublish := db.commandWALRawPublishMu.Unlock
	var (
		rotated, advanced bool
		err               error
	)
	if automatic && db.durability == DurabilityWALOnRelaxed {
		durableAppliedLSN := db.durableRootAppliedCommandLSN()
		rotated, advanced, err = db.closeCommandWALCheckpointPrefixWithMode(sealed, durableAppliedLSN, true, true)
	} else {
		rotated, advanced, err = db.closeCommandWALCheckpointPrefix(sealed)
	}
	unlockCommandWALPublish()
	if err != nil {
		return false, err
	}
	// A durable root can advance between automatic passes without another
	// command-WAL append. Recheck already-closed segments in that case; the
	// closed-byte counter avoids a cleanup scan for a truly idle journal.
	return rotated || advanced || db.commandWALClosedBytes.Load() > 0, nil
}

// checkpoint runs with maintenanceAlreadyHeld only for an enclosing backend
// maintenance operation such as CompactStorage. Command-WAL cleanup must not
// recursively acquire maintenanceMu in that case.
func (db *DB) checkpoint(maintenanceAlreadyHeld bool) error {
	return db.checkpointWithCommandWALCleanup(maintenanceAlreadyHeld, true)
}

func (db *DB) checkpointWithCommandWALCleanup(maintenanceAlreadyHeld, cleanupCommandWAL bool) error {
	return db.checkpointWithCommandWALCleanupMode(maintenanceAlreadyHeld, cleanupCommandWAL, false)
}

func (db *DB) checkpointWithCommandWALCleanupMode(maintenanceAlreadyHeld, cleanupCommandWAL, deferCoveredRelaxedRotationSync bool) error {
	if db == nil {
		return ErrClosed
	}
	if db.stagedSystemOpsCount.Load() > 0 && db.privateCOWOwner == nil {
		if err := db.flushStagedSystemOpsDirect(true); err != nil {
			return err
		}
	}
	for {
		if !db.commandWAL {
			if err := db.drainNoWALSyncPublishBarriers(); err != nil {
				return err
			}
		}
		db.teardownMu.RLock()
		err := db.checkpointTeardownPinned(maintenanceAlreadyHeld, cleanupCommandWAL, deferCoveredRelaxedRotationSync)
		db.teardownMu.RUnlock()
		drain := commandWALPendingDrain(err)
		if drain == nil {
			return err
		}
		if err := drain.Drain(); err != nil {
			return err
		}
	}
}

// checkpointTeardownPinned runs while the caller holds teardownMu.RLock.
func (db *DB) checkpointTeardownPinned(maintenanceAlreadyHeld, cleanupCommandWAL, deferCoveredRelaxedRotationSync bool) error {
	if db == nil || db.closing.Load() {
		return ErrClosed
	}
	if db.readOnly {
		return ErrReadOnly
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return err
	}
	if db.testCheckpointAfterPoisonPreflightHook != nil {
		db.testCheckpointAfterPoisonPreflightHook()
	}

	// Command publishers take raw-publish before writeMu. Checkpoint must use
	// the same order so its command-WAL frontier cannot deadlock a writer that
	// has appended a frame and is waiting to publish the matching root.
	unlockCommandWALAdmission := db.lockCommandWALQuiescentAdmission()
	defer func() { unlockCommandWALAdmission() }()
	unlockCommandWALPublish := db.lockCommandWALRawPublish()
	defer func() { unlockCommandWALPublish() }()
	if db.commandWAL {
		if err := db.runCommandWALRawPublishBarriers(); err != nil {
			return err
		}
	}

	db.writeMu.Lock()
	if err := db.checkWriteAdmissionLocked(); err != nil {
		db.writeMu.Unlock()
		return err
	}
	if err := db.commandWALPoisonedError(); err != nil {
		db.writeMu.Unlock()
		return err
	}

	idx := db.idx.Load()
	if idx == nil || idx.pager == nil {
		db.writeMu.Unlock()
		return errors.New("missing index")
	}
	if runtime := db.rootPublication; runtime != nil && runtime.coordinator != nil {
		db.mu.RLock()
		visibleCommitSeq := db.meta.CommitSeq
		visibleAppliedLSN := db.meta.AppliedCommandLSN
		db.mu.RUnlock()
		db.writeMu.Unlock()
		// Let post-cut writers enter while the coordinator makes the captured
		// root prefix durable. Reacquire raw-publish afterwards and close the
		// exact then-current WAL prefix; a durable WAL frontier may safely run
		// ahead of the cleanup frontier selected from recovery-safe roots.
		unlockCommandWALPublish()
		unlockCommandWALPublish = func() {}
		// Checkpoint is a root durability boundary in every profile. Waiting is
		// deliberately outside write/commit/root-build locks; Publisher owns the
		// dependency -> index -> alternate-meta ordering for this exact prefix.
		if err := runtime.coordinator.WaitThrough(context.Background(), visibleCommitSeq); err != nil {
			return publicRootPublicationErrorV1(err)
		}
		db.notifySystemOpsSyncedThrough(visibleCommitSeq)
		if err := db.syncPendingLeafLogDirIfNeeded(); err != nil {
			return err
		}
		unlockCommandWALPublish = db.lockCommandWALRawPublish()
		rotatedCommandWAL, commandWALPrefixAdvanced, err := db.closeCommandWALCheckpointPrefixWithDurableApplied(commitlog.SealedRotationDebt{}, visibleAppliedLSN, deferCoveredRelaxedRotationSync)
		if err != nil {
			return err
		}
		if cleanupCommandWAL && (rotatedCommandWAL || commandWALPrefixAdvanced) {
			// Cleanup captures and revalidates its own exact journal namespace
			// snapshot. Release publish admission before maintenance cleanup so a
			// concurrent storage maintenance pass cannot invert those locks.
			unlockCommandWALPublish()
			unlockCommandWALPublish = func() {}
			unlockCommandWALAdmission()
			unlockCommandWALAdmission = func() {}
			if err := db.cleanupCommandWALCoveredSegmentsAtCheckpointV1(maintenanceAlreadyHeld); err != nil {
				return err
			}
		}
		if err := db.flushDeferredLeafGenerationManifest(); err != nil {
			return err
		}
		db.flushDeferredLeafGenerationRecordLengthIndexes()
		db.persistCommandWALValueLogRIDWatermarkBestEffort()
		return nil
	}
	writeLocked := true
	defer func() {
		if writeLocked {
			db.writeMu.Unlock()
		}
	}()
	debugTiming := commitTimingEnabled()
	var (
		start      time.Time
		durLeafLog time.Duration
		durPager   time.Duration
	)
	if debugTiming {
		start = time.Now()
	}
	if db.leafPageLog != nil {
		if debugTiming {
			t0 := time.Now()
			if err := db.leafPageLog.Sync(); err != nil {
				return err
			}
			if err := db.syncPendingLeafLogDirIfNeeded(); err != nil {
				return err
			}
			durLeafLog = time.Since(t0)
		} else {
			if err := db.leafPageLog.Sync(); err != nil {
				return err
			}
			if err := db.syncPendingLeafLogDirIfNeeded(); err != nil {
				return err
			}
		}
	}
	rotatedCommandWAL, commandWALPrefixAdvanced, err := db.closeCommandWALCheckpointPrefix(commitlog.SealedRotationDebt{})
	if err != nil {
		return err
	}
	if debugTiming {
		t1 := time.Now()
		if err := idx.pager.Sync(); err != nil {
			return err
		}
		durPager = time.Since(t1)
		commitTimingPrintf(
			"treedb: checkpoint_timing leaf_log=%s pager=%s total=%s\n",
			durLeafLog,
			durPager,
			time.Since(start),
		)
	} else if err := idx.pager.Sync(); err != nil {
		return err
	}
	db.mu.RLock()
	syncedSeq := db.meta.CommitSeq
	db.mu.RUnlock()
	db.notifySystemOpsSyncedThrough(syncedSeq)
	if cleanupCommandWAL && (rotatedCommandWAL || commandWALPrefixAdvanced) {
		// The cleanup proof independently rejects new appends and namespace
		// changes. Drop write/publish admission before maintenance cleanup to
		// keep the global maintenance -> publish -> write order acyclic.
		db.writeMu.Unlock()
		writeLocked = false
		unlockCommandWALPublish()
		unlockCommandWALPublish = func() {}
		unlockCommandWALAdmission()
		unlockCommandWALAdmission = func() {}
		if err := db.cleanupCommandWALCoveredSegmentsAtCheckpointV1(maintenanceAlreadyHeld); err != nil {
			return err
		}
	}
	if err := db.flushDeferredLeafGenerationManifest(); err != nil {
		return err
	}
	db.flushDeferredLeafGenerationRecordLengthIndexes()
	db.persistCommandWALValueLogRIDWatermarkBestEffort()
	return nil
}

// closeCommandWALCheckpointPrefix establishes the dependency-closed physical
// WAL frontier used by cleanup proofs. The caller must hold raw-publish so the
// latest assigned LSN, dependency debt, active segment sync, and frontier
// publication describe one append-serialization cut.
func (db *DB) closeCommandWALCheckpointPrefix(sealed commitlog.SealedRotationDebt) (rotated, advanced bool, err error) {
	return db.closeCommandWALCheckpointPrefixWithDurableApplied(sealed, 0, false)
}

func (db *DB) closeCommandWALCheckpointPrefixWithDurableApplied(sealed commitlog.SealedRotationDebt, durableAppliedLSN uint64, deferCoveredRelaxedRotationSync bool) (rotated, advanced bool, err error) {
	return db.closeCommandWALCheckpointPrefixWithMode(sealed, durableAppliedLSN, deferCoveredRelaxedRotationSync, false)
}

func (db *DB) closeCommandWALCheckpointPrefixWithMode(sealed commitlog.SealedRotationDebt, durableAppliedLSN uint64, deferCoveredRelaxedRotationSync, requireDurableAnchor bool) (rotated, advanced bool, err error) {
	if db == nil || !db.commandWAL || db.commandJournal == nil {
		return false, false, nil
	}
	nextLSN := db.CommandWALNextLSN()
	if nextLSN <= 1 {
		return false, false, nil
	}
	frontier := nextLSN - 1
	durableWALLSN := db.commandWALDurableLSN.Load()
	// A relaxed frame can be recovered into a durable root while remaining
	// above the physically classified durable-WAL frontier. The writer then
	// starts at AppliedCommandLSN+1, often with an empty successor. Syncing that
	// successor proves nothing about the older recovered segment, so only a
	// session whose classified frontier already covers its initial applied LSN
	// may promote the prefix through this checkpoint path. A later reopen can
	// establish that recovery baseline; an explicit durable append/barrier may
	// independently advance commandWALDurableLSN through its own contract.
	advanced = durableWALLSN >= db.commandWALSessionAppliedLSN && durableWALLSN < frontier
	coveredByDurableRoot := (db.durability == DurabilityWALOnRelaxed || db.durability == DurabilityDurable) &&
		!durabilitycut.Enabled() &&
		!db.testFailCommandWALFlush.Load() &&
		durableAppliedLSN >= frontier
	skipActiveSync := coveredByDurableRoot && !requireDurableAnchor
	var skipCoveredRotationThroughLSN uint64
	if deferCoveredRelaxedRotationSync &&
		db.durability == DurabilityWALOnRelaxed &&
		!durabilitycut.Enabled() &&
		!db.testFailCommandWALFlush.Load() &&
		durableAppliedLSN > 0 {
		if requireDurableAnchor {
			// Deferred cleanup may not unlink skipped segments before a crash
			// (or may decline due to pins/stale proof). Only skip rotated
			// relaxed segments on single-lane journals when a later segment in
			// the same lane with firstLSN <= durableAppliedLSN+1 remains synced
			// (either an uncovered rotated segment or the active segment
			// containing frontier) to provide a durable upper-bound recovery
			// proof.
			if db.commandJournalPool == nil && frontier > 1 {
				skipCoveredRotationThroughLSN = durableAppliedLSN
				if frontier-1 < skipCoveredRotationThroughLSN {
					skipCoveredRotationThroughLSN = frontier - 1
				}
			}
		} else if durableAppliedLSN >= frontier {
			skipCoveredRotationThroughLSN = durableAppliedLSN
		} else if db.commandJournalPool == nil {
			skipCoveredRotationThroughLSN = durableAppliedLSN
		}
	}
	if advanced {
		// On relaxed immediate-retirement / automatic-cleanup checkpoints whose
		// durable root already covers command frames through durableAppliedLSN,
		// skip fsyncing closed rotated WAL segments (and their rotation
		// namespaces) whose max LSN <= skipCoveredRotationThroughLSN even if
		// concurrent writes advanced frontier > durableAppliedLSN, while still
		// syncing all non-WAL resource dependencies, rotated segments above
		// skipCoveredRotationThroughLSN (including any required durable anchor),
		// and the active segment whenever !skipActiveSync. Direct callers that
		// retain WAL segments (such as CheckpointWithoutCommandWALCleanup /
		// PITR) keep full rotation file barriers.
		if err := db.syncCommandWALDependenciesWithRotationMode(frontier, nil, sealed, skipCoveredRotationThroughLSN >= frontier, skipCoveredRotationThroughLSN); err != nil {
			return false, false, err
		}
	}
	if db.CommandWALActiveBytes() > 0 {
		// When relaxed mode's active WAL segment is already 100% covered by the
		// durable root that just crossed WaitThrough and immediate cleanup does
		// not need it as a durable anchor, rotate without fsyncing the
		// superseded segment right before cleanup unlinks it.
		if err := db.RotateCommandWALActiveSegment(!skipActiveSync); err != nil {
			return false, false, err
		}
		rotated = true
	} else if advanced && !skipActiveSync {
		// Automatic rotations retain exact stable handles in dependency debt.
		// Sync the current (possibly empty) active target as the final journal
		// boundary after those older exact handles have crossed their barriers.
		if err := db.flushCommandWAL(true, true); err != nil {
			return false, false, err
		}
	}
	if advanced {
		db.closeCommandWALDurablePrefixThrough(frontier)
	}
	return rotated, advanced, nil
}

// Prune reclaims pages from the graveyard.
func (db *DB) Prune() {
	if db.readOnly {
		return
	}
	idx := db.acquireIndexWithWrapperBorrow()
	if idx == nil {
		return
	}
	defer func() {
		db.releaseIndex(idx)
		metadata, charge, err := idx.releaseWrapperBorrowCompletionV6(nil, nil)
		if err != nil {
			db.retainOriginalCleanupError(&idx.closeFailure)
		}
		idx = nil
		if charge != 0 {
			metadata.RemovePending(charge)
		}
	}()

	min := db.MinPinnedSnapshotCommitSeq()
	state := db.state.Load()
	if state == nil {
		return
	}
	current := state.CommitSeq

	freed := idx.graveyard.Extract(min, current, db.keepRecent)

	if len(freed) > 0 {
		for _, id := range freed {
			_ = idx.allocator.Free(id) // Ignore error?
		}
	}
}

// Get returns value from snapshot.
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	readStripe, err := s.beginRead()
	if err != nil {
		return nil, err
	}
	defer s.endRead(readStripe)
	return s.tree.Get(normalizeRawKVPointKey(key))
}

// GetAppend appends the value for key to dst and returns the grown slice.
// If key is not found, it returns dst and tree.ErrKeyNotFound.
func (s *Snapshot) GetAppend(key, dst []byte) ([]byte, error) {
	readStripe, err := s.beginRead()
	if err != nil {
		return dst, err
	}
	defer s.endRead(readStripe)
	return s.tree.GetAppend(normalizeRawKVPointKey(key), dst)
}

// GetVersionedAppend appends the value for key to dst and returns the native
// entry revision stored with the visible leaf entry.
func (s *Snapshot) GetVersionedAppend(key, dst []byte) ([]byte, page.EntryRevision, error) {
	readStripe, err := s.beginRead()
	if err != nil {
		return dst, page.LegacyEntryRevision, err
	}
	defer s.endRead(readStripe)
	return s.tree.GetVersionedAppend(normalizeRawKVPointKey(key), dst)
}

// GetVersioned returns a safe value copy plus the native entry revision stored
// with the visible leaf entry.
func (s *Snapshot) GetVersioned(key []byte) ([]byte, page.EntryRevision, error) {
	out, revision, err := s.GetVersionedAppend(key, nil)
	if err != nil {
		return nil, revision, err
	}
	if len(out) == 0 {
		return []byte{}, revision, nil
	}
	if cap(out) == len(out) {
		return out, revision, nil
	}
	owned := make([]byte, len(out))
	copy(owned, out)
	return owned, revision, nil
}

// GetManyView calls fn once for each key with a read-only value view.
// Values are valid until fn returns and must be copied before retaining.
func (s *Snapshot) GetManyView(keys [][]byte, fn GetManyViewFunc) error {
	readStripe, err := s.beginRead()
	if err != nil {
		return err
	}
	defer s.endRead(readStripe)
	keys = normalizeRawKVPointKeys(keys)
	return s.tree.GetManyView(keys, fn)
}

// GetUnsafe returns a zero-copy view of the value from the snapshot.
// The slice is valid until the snapshot is closed.
func (s *Snapshot) GetUnsafe(key []byte) ([]byte, error) {
	readStripe, err := s.beginRead()
	if err != nil {
		return nil, err
	}
	defer s.endRead(readStripe)
	return s.tree.GetUnsafe(normalizeRawKVPointKey(key))
}

func (s *Snapshot) Has(key []byte) (bool, error) {
	readStripe, err := s.beginRead()
	if err != nil {
		return false, err
	}
	defer s.endRead(readStripe)
	return s.tree.Has(normalizeRawKVPointKey(key))
}

func (s *Snapshot) HasMany(keys [][]byte) ([]bool, error) {
	readStripe, err := s.beginRead()
	if err != nil {
		return nil, err
	}
	defer s.endRead(readStripe)
	return s.tree.HasMany(normalizeRawKVPointKeys(keys))
}

func (s *Snapshot) HasPrefixes(prefixes [][]byte) ([]bool, error) {
	readStripe, err := s.beginRead()
	if err != nil {
		return nil, err
	}
	defer s.endRead(readStripe)
	return s.tree.HasPrefixes(prefixes)
}

// GetEntry returns the persisted leaf entry for key.
func (s *Snapshot) GetEntry(key []byte) (node.LeafEntry, error) {
	readStripe, err := s.beginRead()
	if err != nil {
		return node.LeafEntry{}, err
	}
	defer s.endRead(readStripe)
	return s.tree.GetEntry(normalizeRawKVPointKey(key))
}

// GetEntryExact is an alias for GetEntry.
func (s *Snapshot) GetEntryExact(key []byte) (node.LeafEntry, error) {
	return s.GetEntry(key)
}

// Getters
func (db *DB) Pager() *pager.Pager {
	idx := db.idx.Load()
	if idx == nil {
		return nil
	}
	return idx.pager
}
func (db *DB) Zipper() *zipper.Zipper {
	idx := db.idx.Load()
	if idx == nil {
		return nil
	}
	return idx.zipper
}

// SetPostValueLogGCHook registers an optional callback invoked after every
// non-dry-run ValueLogGC pass and at the end of non-dry-run CompactStorage
// after its final value-log retirement phases (such as zero-byte segment
// pruning and deferred snapshot release). The callback runs strictly outside
// publishPrepareMu and valueLogPublicationMu, while maintenanceMu may still be
// held; callbacks must not invoke APIs that acquire maintenanceMu (such as
// CaptureRecoverableRootSet or nested maintenance operations). Any non-nil
// error is propagated outward separately from primary deletion/sync
// ErrRecoveryRequired errors.
func (db *DB) SetPostValueLogGCHook(fn func() error) {
	if db == nil {
		return
	}
	db.postValueLogGCHookMu.Lock()
	db.postValueLogGCHook = fn
	db.postValueLogGCHookMu.Unlock()
}

func (db *DB) postValueLogGCHookSnapshot() func() error {
	if db == nil {
		return nil
	}
	db.postValueLogGCHookMu.Lock()
	fn := db.postValueLogGCHook
	db.postValueLogGCHookMu.Unlock()
	return fn
}

func (db *DB) runPostValueLogGCHook() error {
	if hook := db.postValueLogGCHookSnapshot(); hook != nil {
		return hook()
	}
	return nil
}

// SetValueLogSegmentRetiredHook registers an optional non-blocking notification
// callback invoked by the backend value-log manager after physical deletion and
// registry retirement complete for a segment (including deferred snapshot
// release, leaf-log GC, and retry completion). Callbacks must not acquire
// cross-layer locks or block.
func (db *DB) SetValueLogSegmentRetiredHook(fn func(fileID uint32)) {
	if db == nil {
		return
	}
	db.mu.RLock()
	vm := db.valueLogManager
	db.mu.RUnlock()
	if vm == nil {
		return
	}
	vm.SetOnSegmentRetired(fn)
}

// SetZipperParallelMergePressureSource installs an optional pressure signal for
// future zipper generations and the current live zipper.
func (db *DB) SetZipperParallelMergePressureSource(src zipper.ParallelMergePressureSource) {
	if db == nil {
		return
	}
	db.idxMu.Lock()
	db.zipperParallelMergeSource = src
	if idx := db.idx.Load(); idx != nil && idx.zipper != nil {
		idx.zipper.SetParallelMergePressureSource(src)
	}
	db.idxMu.Unlock()
}

func (db *DB) InlineThreshold() int {
	if db == nil {
		return page.DefaultInlineThreshold
	}
	if db.adaptive != nil {
		return db.adaptive.GetThreshold()
	}
	if db.policy.InlineThreshold >= 0 {
		return db.policy.InlineThreshold
	}
	return page.DefaultInlineThreshold
}

func (db *DB) InlineThresholdForKey(key []byte) int {
	if db == nil {
		return page.DefaultInlineThreshold
	}
	return ResolveInlineThresholdForKey(db.InlineThreshold(), key, db.valueLogDomainThresholds)
}

// State returns a shallow metadata observation, without retaining its Set or
// index generation. Pointer-bearing reads require a live Snapshot; copying this
// result does not extend the lifetime of ValueLogSet or its mutable backing.
func (db *DB) State() *DBState {
	if db == nil {
		return nil
	}
	return cloneDBState(db.state.Load())
}

// StateToken returns an immutable scalar state from one coherent publication.
func (db *DB) StateToken() (StateToken, bool) {
	if db == nil {
		return StateToken{}, false
	}
	view := db.snapshotViewRO.Load()
	if view == nil {
		return StateToken{}, false
	}
	return stateTokenFromState(view.state)
}

func stateTokenFromState(state *DBState) (StateToken, bool) {
	if state == nil {
		return StateToken{}, false
	}
	return StateToken{
		CommitSeq:                  state.CommitSeq,
		RootPageID:                 state.RootPageID,
		SystemRootPageID:           state.SystemRootPageID,
		AppliedCommandLSN:          state.AppliedCommandLSN,
		MaxEntryRevision:           state.MaxEntryRevision,
		LeafGenerationStateVersion: state.LeafGenerationStateVersion,
	}, true
}

func cloneDBState(state *DBState) *DBState {
	if state == nil {
		return nil
	}
	copyState := *state
	return &copyState
}

// IsClosing reports whether the database is closing. It returns true if db is nil.
func (db *DB) IsClosing() bool {
	return db == nil || db.closing.Load()
}

// beginVacuumCutoverGateLocked starts the narrow interval in which online
// vacuum has stopped recording old-generation mutations but deliberately does
// not hold writeMu while syncing the replacement. The caller holds writeMu.
func (db *DB) beginVacuumCutoverGateLocked() {
	db.vacuumCutoverGateMu.Lock()
	defer db.vacuumCutoverGateMu.Unlock()
	if db.vacuumCutoverDone != nil || db.vacuumCutoverInProgress.Load() {
		panic("treedb: vacuum cutover gate already active")
	}
	db.vacuumCutoverDone = make(chan struct{})
	db.vacuumCutoverInProgress.Store(true)
}

// endVacuumCutoverGateLocked releases writers after the replacement has either
// been installed or abandoned. The caller holds writeMu, so awakened writers
// cannot pass admission until the final cutover state is visible.
func (db *DB) endVacuumCutoverGateLocked() {
	db.vacuumCutoverGateMu.Lock()
	done := db.vacuumCutoverDone
	db.vacuumCutoverDone = nil
	db.vacuumCutoverInProgress.Store(false)
	if done != nil {
		close(done)
	}
	db.vacuumCutoverGateMu.Unlock()
}

// waitForVacuumCutoverWriteLocked keeps ordinary writers blocked while online
// vacuum syncs a replacement pager without writeMu. The caller must hold
// writeMu exclusively; it returns with writeMu held exclusively.
func (db *DB) waitForVacuumCutoverWriteLocked() {
	for db != nil && db.vacuumCutoverInProgress.Load() {
		db.vacuumCutoverGateMu.Lock()
		done := db.vacuumCutoverDone
		active := db.vacuumCutoverInProgress.Load() && done != nil
		db.vacuumCutoverGateMu.Unlock()
		if !active {
			return
		}
		db.writeMu.Unlock()
		<-done
		db.writeMu.Lock()
	}
}

// checkWriteAdmissionLocked rejects writers that lost the race with Close and
// waits out the sync-without-writeMu interval of an online-vacuum cutover.
// Callers must hold writeMu exclusively so a successful admission remains
// valid until their write-critical section completes.
func (db *DB) checkWriteAdmissionLocked() error {
	if db == nil {
		return ErrClosed
	}
	db.waitForVacuumCutoverWriteLocked()
	if db.closing.Load() {
		return ErrClosed
	}
	if err := db.publicationPoisonedError(); err != nil {
		return err
	}
	return nil
}

// checkReadAdmissionLocked is the read-lock counterpart used by validation and
// optimistic build phases that do not mutate the selected generation.
func (db *DB) checkReadAdmissionLocked() error {
	if db == nil || db.closing.Load() {
		return ErrClosed
	}
	if err := db.publicationPoisonedError(); err != nil {
		return err
	}
	return nil
}

func (db *DB) prepareSnapshotView(idx *indexGen, state *DBState, vm *valuelog.Manager, coverage ...*negativeRootCoverage) *snapshotView {
	old := db.snapshotViewRO.Load()
	var negativeFilter *tree.NegativeFilter
	if old != nil && old.idx == idx && old.state != nil {
		if old.state.CommitSeq == state.CommitSeq && old.state.RootPageID == state.RootPageID {
			negativeFilter = old.negativeFilter
		}
		if len(coverage) == 1 && coverage[0].matches(old, idx, state) {
			negativeFilter = coverage[0].filter
		}
	}
	publishEpoch := db.snapshotPublicationEpoch(idx, state)
	return &snapshotView{negativeFilter: negativeFilter, idx: idx, state: state, vlogManager: vm, systemRootPublishEpoch: publishEpoch}
}

// snapshotPublicationEpoch predicts the sole publishSnapshotView epoch change.
// Callers retain the original publication fence until validation and activation.
func (db *DB) snapshotPublicationEpoch(idx *indexGen, state *DBState) uint64 {
	old := db.snapshotViewRO.Load()
	epoch := db.systemRootPublishEpoch.Load()
	if old == nil || old.idx == nil || old.state == nil || old.idx.id != idx.id || old.state.SystemRootPageID != state.SystemRootPageID {
		epoch++
	}
	return epoch
}

func (db *DB) publishSnapshotView(idx *indexGen, state *DBState, vm *valuelog.Manager, prepared *snapshotView, coverage ...*negativeRootCoverage) {
	if db == nil {
		return
	}
	if idx == nil || state == nil {
		db.snapshotViewRO.Store(nil)
		return
	}
	old := db.snapshotViewRO.Load()
	if prepared == nil {
		prepared = db.prepareSnapshotView(idx, state, vm, coverage...)
	}
	if prepared.systemRootPublishEpoch != db.systemRootPublishEpoch.Load() {
		db.systemRootPublishEpoch.Add(1)
	}
	if old != nil && old.state != nil && old.state.LeafGenerations != nil && old.state.LeafGenerations != state.LeafGenerations {
		db.markLeafGenerationPinSetStale(old.state.LeafGenerations.PinSet)
	}
	db.snapshotViewRO.Store(prepared)
	if state.LeafGenerations != nil && db.snapshotAcquireInFlight() == 0 {
		db.leafGenerationPins.pruneInactiveGenerationIDs(state.LeafGenerations.GenerationOrder)
	}
}

func (db *DB) clearSnapshotView() {
	if db == nil {
		return
	}
	db.snapshotViewRO.Store(nil)
}

// RefreshValueLogSet publishes a new DBState with the current value-log set
// (excluding zombies) without creating a new commit.
func (db *DB) RefreshValueLogSet() error {
	if db == nil {
		return ErrClosed
	}
	db.valueLogPublicationMu.RLock()
	defer db.valueLogPublicationMu.RUnlock()
	if err := db.publicationPoisonedError(); err != nil {
		return err
	}
	// Capture pins the selected Set while holding the reader side of this gate.
	db.rootReuseMu.Lock()
	defer db.rootReuseMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.valueLogManager == nil {
		return nil
	}
	oldState := db.state.Load()
	if oldState == nil {
		return nil
	}
	if err := db.valueLogManager.Refresh(); err != nil {
		return err
	}

	newState := &DBState{
		primaryRoot:                oldState.primaryRoot,
		CommitSeq:                  oldState.CommitSeq,
		RootPageID:                 oldState.RootPageID,
		SystemRootPageID:           oldState.SystemRootPageID,
		AppliedCommandLSN:          oldState.AppliedCommandLSN,
		MaxEntryRevision:           oldState.MaxEntryRevision,
		ValueLogSet:                db.valueLogManager.CurrentSetNoRefresh(),
		LeafGenerations:            oldState.LeafGenerations,
		LeafGenerationStateVersion: oldState.LeafGenerationStateVersion,
	}
	db.state.Store(newState)
	db.publishSnapshotView(db.idx.Load(), newState, db.valueLogManager, nil)

	if oldState.ValueLogSet != nil {
		if err := db.valueLogManager.Release(oldState.ValueLogSet); err != nil {
			return errors.Join(err, ErrRecoveryRequired)
		}
	}
	return nil
}

// publishValueLogSetNoRefresh publishes a new DBState using the currently
// registered value-log set, avoiding a filesystem scan when possible.
func (db *DB) publishValueLogSetNoRefresh() error {
	// Capture pins the selected Set while holding the reader side of this gate.
	db.rootReuseMu.Lock()
	defer db.rootReuseMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.valueLogManager == nil {
		return nil
	}
	oldState := db.state.Load()
	if oldState == nil {
		return nil
	}

	valueLogSet := db.valueLogManager.CurrentSetNoRefresh()
	if valueLogSet == nil || len(valueLogSet.Files) == 0 {
		// Safety fallback: discover segments created out-of-process.
		if valueLogSet != nil {
			_ = db.valueLogManager.Release(valueLogSet)
		}
		if err := db.valueLogManager.Refresh(); err != nil {
			return err
		}
		valueLogSet = db.valueLogManager.CurrentSetNoRefresh()
	}

	newState := &DBState{
		primaryRoot:                oldState.primaryRoot,
		CommitSeq:                  oldState.CommitSeq,
		RootPageID:                 oldState.RootPageID,
		SystemRootPageID:           oldState.SystemRootPageID,
		AppliedCommandLSN:          oldState.AppliedCommandLSN,
		MaxEntryRevision:           oldState.MaxEntryRevision,
		ValueLogSet:                valueLogSet,
		LeafGenerations:            oldState.LeafGenerations,
		LeafGenerationStateVersion: oldState.LeafGenerationStateVersion,
	}
	db.state.Store(newState)
	db.publishSnapshotView(db.idx.Load(), newState, db.valueLogManager, nil)

	if oldState.ValueLogSet != nil {
		if err := db.valueLogManager.Release(oldState.ValueLogSet); err != nil {
			return errors.Join(err, ErrRecoveryRequired)
		}
	}
	return nil
}

// MarkValueLogZombie marks a value-log segment as zombie so it can be removed
// once all snapshots release it.
func (db *DB) MarkValueLogZombie(id uint32) error {
	if db == nil || db.valueLogManager == nil {
		return fmt.Errorf("value log manager unavailable")
	}
	stats, err := db.valueLogGC(context.Background(), ValueLogGCOptions{
		ObservedSourceFileIDs:            []uint32{id},
		ObservedSourceAssumeUnreferenced: true,
		ObservedSourceReclaimActive:      true,
		observedSourceMissingIsError:     true,
	}, true)
	if err != nil {
		// Current Sets omit zombies even while an older Snapshot retains their
		// original File. Preserve idempotent retirement instead of reporting an
		// orphan to cached-mode cleanup through its separate Manager.
		if errors.Is(err, valuelog.ErrFileNotFound) && db.valueLogManager.IsTrackedZombie(id) {
			return nil
		}
		if errors.Is(err, ErrRecoverableRootSetStale) {
			return errors.Join(
				fmt.Errorf("%w: file_id=%d", ErrValueLogZombieDeferred, id),
				err,
			)
		}
		return err
	}
	if stats.ObservedSourceSegmentsEligible != 1 {
		return fmt.Errorf(
			"%w: file_id=%d referenced=%d active=%d protected=%d",
			ErrValueLogZombieDeferred,
			id,
			stats.ObservedSourceSegmentsReferenced,
			stats.ObservedSourceSegmentsActive,
			stats.ObservedSourceSegmentsProtected,
		)
	}
	return nil
}

// CompactIndex rewrites the entire B-Tree sequentially to the end of the file.
// This improves Full Scan performance by restoring physical locality.
// Note: This operation causes file growth as old pages are not immediately reclaimed
// (they are leaked to the freelist but not reused during this append-only build).
func (db *DB) CompactIndex() (retErr error) {
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	db.writeMu.Lock()
	writeLocked := true
	defer func() {
		if writeLocked {
			db.writeMu.Unlock()
		}
	}()
	if err := db.checkWriteAdmissionLocked(); err != nil {
		return err
	}
	if err := db.rejectUnloggedCommandWALRootPublish(); err != nil {
		return err
	}

	idx := db.idx.Load()
	if idx == nil {
		return errors.New("missing index")
	}

	// Pin the exact selected Set before releasing publication exclusion.
	db.rootReuseMu.RLock()
	db.mu.RLock()
	state := db.state.Load()
	db.acquireStateValueLogSetLocked(state)
	reader := newValueReader(state.ValueLogSet)
	tr := tree.New(idx.pager, reader, state.RootPageID)
	rootID := state.RootPageID
	baseSeq := db.meta.CommitSeq
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	defer func() { retErr = errors.Join(retErr, db.releaseStateValueLogSet(state)) }()
	db.valueLogStateCaptured("compact-index", state)

	// Collect pages in the old tree so they can be retired after the swap.
	retired, err := tr.CollectPageIDs()
	if err != nil {
		return err
	}

	// Scan in pointer-projection mode so pointer-backed layouts preserve raw
	// pointer metadata during rebuild.
	iter := tr.IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
	defer iter.Close()

	// Build new tree sequentially
	alloc := appendOnlyPageAllocator{alloc: idx.allocator}
	var leafLog bulk.LeafPageAppender
	if db.indexOuterLeavesInValueLog {
		if db.leafPageLog == nil {
			return errors.New("compact index: leaf page log not configured")
		}
		leafLog = db.leafPageLog
	}
	newRoot, err := bulk.BuildWithOptions(iter, alloc, idx.pager, bulk.BuildOptions{
		LeafPrefixCompression:     db.leafPrefixCompression,
		LeafColumnar:              db.indexColumnarLeaves,
		PackedValuePtr:            db.indexPackedValuePtr,
		InternalBaseDelta:         db.indexInternalBaseDelta,
		InternalPrefixCompression: db.indexInternalPrefixCompression,
		InternalCompactChildRefs:  db.indexInternalCompactChildRefs,
		ShortestSeparators:        db.indexShortestSeparators,
		// Preserve the leaf storage kind so subsequent partial zipper writes
		// cannot mix pager and leaf-log children in one internal node. Ordinary
		// commit preparation below flushes and registers this producer's output.
		LeafPageLog: leafLog,
	})
	if err != nil {
		return err
	}

	db.mu.Lock()
	if db.meta.UserRootPageID != rootID {
		db.mu.Unlock()
		return fmt.Errorf("concurrent modification detected during compaction")
	}
	sysRoot := db.meta.SystemRootPageID
	db.mu.Unlock()

	// Commit new root and retire the old tree pages.
	post, err := db.finalizeCommitReleasingRootSerialization(
		newRoot, sysRoot, retired, true, adaptive.Metrics{}, nil, true, nil, nil, nil,
		finalizeCommitOptions{closeTeardownPinned: true},
		baseSeq,
		func() {
			db.writeMu.Unlock()
			writeLocked = false
		},
		nil,
	)
	if err != nil {
		return err
	}
	db.finalizeCommitPostWork(post)
	return nil
}

type pagerAllocator struct {
	p *pager.Pager
}

func (a *pagerAllocator) Alloc(hint uint64) (uint64, error) {
	return a.p.Alloc(1)
}

func isObservedLeafLaneFileID(fileID uint32) bool {
	if fileID == 0 {
		return false
	}
	lane, _ := valuelog.DecodeFileID(fileID)
	return lane == valuelog.ReservedLeafLogLaneID
}

func (db *DB) beginBuildGroupLeafSegmentObservation() {
	if db == nil {
		return
	}
	db.leafSegmentObserverMu.Lock()
	db.leafSegmentObserverActive = true
	db.leafSegmentObserverIDs = db.leafSegmentObserverIDs[:0]
	db.leafSegmentObserverMu.Unlock()
}

func (db *DB) recordObservedLeafSegmentRegistration(fileID, previousFileID uint32) {
	if db == nil {
		return
	}
	recordCurrent := isObservedLeafLaneFileID(fileID)
	recordPrevious := isObservedLeafLaneFileID(previousFileID)
	if !recordCurrent && !recordPrevious {
		return
	}
	db.leafSegmentObserverMu.Lock()
	if db.leafSegmentObserverActive {
		if recordCurrent {
			db.appendObservedLeafSegmentIDLocked(fileID)
		}
		if recordPrevious {
			db.appendObservedLeafSegmentIDLocked(previousFileID)
		}
	}
	db.leafSegmentObserverMu.Unlock()
}

func (db *DB) appendObservedLeafSegmentIDLocked(fileID uint32) {
	for _, existing := range db.leafSegmentObserverIDs {
		if existing == fileID {
			return
		}
	}
	db.leafSegmentObserverIDs = append(db.leafSegmentObserverIDs, fileID)
}

func (db *DB) finishBuildGroupLeafSegmentObservation() []uint32 {
	if db == nil {
		return nil
	}
	db.leafSegmentObserverMu.Lock()
	db.leafSegmentObserverActive = false
	var observed []uint32
	if len(db.leafSegmentObserverIDs) > 0 {
		observed = make([]uint32, len(db.leafSegmentObserverIDs))
		copy(observed, db.leafSegmentObserverIDs)
		if cap(db.leafSegmentObserverIDs) > 64 {
			db.leafSegmentObserverIDs = nil
		} else {
			db.leafSegmentObserverIDs = db.leafSegmentObserverIDs[:0]
		}
	}
	db.leafSegmentObserverMu.Unlock()
	return observed
}

// outerLeafReuseDependenciesActive verifies that every raw outer-leaf file
// carried forward from the predecessor visible closure and every candidate
// outer-leaf file produced by the current build group is still registered in
// valueLogManager and active (or pending publication) in leafGenerationManifest.
// If LeafGenerationGC retired or deleted an unreachable raw outer-leaf file
// that was still conservatively retained in visibleResources, this returns
// false so finalizeLocked fails closed to the exact candidate scanner and
// prunes the dead file from the successor closure.
func (db *DB) outerLeafReuseDependenciesActive(candidateFileIDs []uint32) bool {
	if db == nil || db.valueLogManager == nil {
		return false
	}
	var baseLeafIDs []uint32
	if runtime := db.rootPublication; runtime != nil {
		runtime.mu.Lock()
		if runtime.poison != nil {
			runtime.mu.Unlock()
			return false
		}
		kinds := [...]rootpublication.ResourceKind{rootpublication.ResourceOuterLeafLog}
		walkErr := runtime.visibleResources.WalkPhysicalResourceIdentities(kinds[:], func(_ rootpublication.ResourceKind, generation uint64, _ rootpublication.StableIdentity, _ [32]byte) error {
			if generation == 0 || generation > uint64(^uint32(0)) {
				return rootpublication.ErrResourceConflict
			}
			baseLeafIDs = append(baseLeafIDs, uint32(generation))
			return nil
		})
		runtime.mu.Unlock()
		if walkErr != nil {
			return false
		}
	} else if base := db.durableRoot.slotResources[db.durableRoot.slot]; base != nil {
		kinds := [...]rootpublication.ResourceKind{rootpublication.ResourceOuterLeafLog}
		walkErr := base.WalkPhysicalResourceIdentities(kinds[:], func(_ rootpublication.ResourceKind, generation uint64, _ rootpublication.StableIdentity, _ [32]byte) error {
			if generation == 0 || generation > uint64(^uint32(0)) {
				return rootpublication.ErrResourceConflict
			}
			baseLeafIDs = append(baseLeafIDs, uint32(generation))
			return nil
		})
		if walkErr != nil {
			return false
		}
	}

	for _, fileID := range baseLeafIDs {
		if !db.valueLogManager.HasSegment(fileID) {
			return false
		}
	}
	for _, fileID := range candidateFileIDs {
		if fileID == 0 {
			continue
		}
		if !db.valueLogManager.HasSegment(fileID) {
			return false
		}
	}

	var needPendingCheck []uint32
	db.mu.RLock()
	manifest := db.leafGenerationManifest
	if manifest != nil {
		for _, fileID := range baseLeafIDs {
			rawFileID, ok := rawLeafGenerationFileID(fileID)
			if !ok {
				db.mu.RUnlock()
				return false
			}
			if !leafManifestContainsActiveFile(manifest, rawFileID) {
				needPendingCheck = append(needPendingCheck, rawFileID)
			}
		}
		for _, fileID := range candidateFileIDs {
			if fileID == 0 {
				continue
			}
			rawFileID, ok := rawLeafGenerationFileID(fileID)
			if !ok {
				db.mu.RUnlock()
				return false
			}
			if !leafManifestContainsActiveFile(manifest, rawFileID) {
				needPendingCheck = append(needPendingCheck, rawFileID)
			}
		}
	}
	db.mu.RUnlock()

	if len(needPendingCheck) > 0 {
		db.leafGenerationPendingMu.Lock()
		for _, rawFileID := range needPendingCheck {
			if _, ok := db.leafGenerationPendingSet[rawFileID]; !ok {
				db.leafGenerationPendingMu.Unlock()
				return false
			}
		}
		db.leafGenerationPendingMu.Unlock()
	}
	return true
}
