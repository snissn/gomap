package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/freelist"
	"github.com/snissn/gomap/TreeDB/internal/bulk"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/primaryarena"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
	"github.com/snissn/gomap/TreeDB/zipper"
)

var ErrVacuumInProgress = errors.New("online vacuum already in progress")
var ErrVacuumUnsupported = errors.New("online vacuum unsupported on this platform")
var ErrVacuumPrimaryCapsuleCutover = errors.New("online vacuum requires atomic DATA and PRIMARY capsule cutover")
var ErrVacuumRecoverableRootSetRequired = errors.New("online vacuum requires recoverable-root-set maintenance fencing")
var ErrVacuumConcurrentMutation = errors.New("online vacuum aborted after concurrent mutations")

var errVacuumRequiresTwoSlots = errors.New("vacuum: replacement requires two recoverable durable slots")

type legacyOnlineVacuumCapabilityV1 interface {
	allowLegacyOnlineVacuumV1()
}

// testHookVacuumAfterBaseSnapshot coordinates writes that must be replayed by
// online vacuum tests. It remains nil in production.
var testHookVacuumAfterBaseSnapshot func()

const (
	vacuumDeltaBatchSize     = 4096
	vacuumCatchupPassesMax   = 3
	vacuumCatchupKeyTarget   = 4096
	vacuumCutoverMaxKeys     = 8192
	vacuumCutoverMaxDefers   = 3
	vacuumInlineThresholdMax = int(^uint(0) >> 1)
	vacuumMaxGrowthFactor    = 8
)

type vacuumCollectionClonePhase uint8

const (
	vacuumCollectionClonePreclone vacuumCollectionClonePhase = iota + 1
	vacuumCollectionCloneReclone
)

type vacuumPagerSyncPhase uint8

const (
	vacuumPagerSyncPrecutover vacuumPagerSyncPhase = iota + 1
	vacuumPagerSyncFinal
)

type VacuumOnlineStats struct {
	AttemptID                               uint64
	Phase                                   string
	TotalDuration                           time.Duration
	UserTreeDuration                        time.Duration
	SystemReserveDuration                   time.Duration
	CollectionBasisDuration                 time.Duration
	PreflushDuration                        time.Duration
	LateCatchupDuration                     time.Duration
	LateCatchupPasses                       uint64
	LateCatchupMutations                    uint64
	LateCatchupPointMutations               uint64
	LateCatchupRangeMutations               uint64
	CutoverDuration                         time.Duration
	SystemTreeDuration                      time.Duration
	FinalPagerSyncDuration                  time.Duration
	SwapPublishDuration                     time.Duration
	MaxWriterPause                          time.Duration
	PrecloneTraversalPages                  uint64
	RecloneTraversalPages                   uint64
	CutoverCloneTraversalPages              uint64
	DirtyDescriptors                        uint64
	UserTailMutations                       uint64
	UserTailPointMutations                  uint64
	UserTailRangeMutations                  uint64
	DeferredCutovers                        uint64
	ConcurrentMutationAborts                uint64
	RecoverableSetCaptureDuration           time.Duration
	RecoverableSetCaptureAttempts           uint64
	RecoverableSetCaptures                  uint64
	RecoverableSetRecaptureAttempts         uint64
	RecoverableSetRecaptures                uint64
	RecoverableRoots                        uint64
	OlderRootRebuildDuration                time.Duration
	OlderRootRebuilds                       uint64
	OlderRootDurableResourceCaptureDuration time.Duration
	OlderRootDurableResourceCaptures        uint64
	OlderRootDurableResourceDescriptors     uint64
	OlderRootDurableResourceBytes           uint64
	OlderRootExactCandidateScans            uint64
	OlderRootProjections                    uint64
	OlderRootProjectionFallbacks            uint64
	OlderRootProjectionFallbackReason       string
	OlderRootReusedNonValueLogDescriptors   uint64
	OlderRootUniqueExternalSegments         uint64
	DurableResourceCaptureDuration          time.Duration
	DurableResourceCaptures                 uint64
	DurableResourceDescriptors              uint64
	DurableResourceBytes                    uint64
	DurableResourceExactCandidateScans      uint64
	DurableResourceProjections              uint64
	DurableResourceProjectionFallbacks      uint64
	DurableResourceProjectionFallbackReason string
	OlderRootRebuiltPages                   uint64
	ReplacementPagerPages                   uint64
	ExactCandidateScan                      bool
	ReusedNonValueLogDescriptors            uint64
	UniqueExternalSegments                  uint64
	WorkCompleted                           bool
	Canceled                                bool
}

// vacuumReservedAllocator keeps prepared system-tree writes in pages reserved
// before the larger user and collection trees are built. A recording allocator
// above it owns both reserved pages and spills until the prepared basis is
// accepted or those exact private pages are reclaimed.
type vacuumReservedAllocator struct {
	base     vacuumCollectionAllocator
	pageHook func(uint64)
	next     uint64
	end      uint64
}

func newVacuumReservedAllocator(base vacuumCollectionAllocator, start, count uint64) *vacuumReservedAllocator {
	return &vacuumReservedAllocator{
		base: base,
		next: start,
		end:  start + count,
	}
}

func (a *vacuumReservedAllocator) Alloc(hint uint64) (uint64, error) {
	if a == nil || a.base == nil {
		return 0, errors.New("vacuum: missing reserved allocator")
	}
	var id uint64
	var err error
	if a.next < a.end {
		id = a.next
		a.next++
	} else {
		id, err = a.base.Alloc(hint)
	}
	if err == nil && a.pageHook != nil {
		a.pageHook(id)
	}
	return id, err
}

func (a *vacuumReservedAllocator) Free(id uint64) error {
	if a == nil || a.base == nil {
		return errors.New("vacuum: missing reserved allocator")
	}
	return a.base.Free(id)
}

func (a *vacuumReservedAllocator) ReleaseUnused() error {
	if a == nil || a.base == nil {
		return errors.New("vacuum: missing reserved allocator")
	}
	for a.next < a.end {
		id := a.next
		a.next++
		if err := a.base.Free(id); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) vacuumOnlineStatsSnapshot() VacuumOnlineStats {
	if db == nil {
		return VacuumOnlineStats{}
	}
	stats := db.vacuumOnlineLast.Load()
	if stats == nil {
		return VacuumOnlineStats{}
	}
	return *stats
}

func (db *DB) publishVacuumOnlineStats(stats VacuumOnlineStats) {
	for {
		current := db.vacuumOnlineLast.Load()
		if current != nil && current.AttemptID >= stats.AttemptID {
			return
		}
		published := stats
		if db.vacuumOnlineLast.CompareAndSwap(current, &published) {
			return
		}
	}
}

func vacuumDurableResourceSummary(resources *rootpublication.StableResourceSet) (descriptors, bytes uint64) {
	return resources.PhysicalSummary()
}

// VacuumOnlineStats returns an owned snapshot of the most recently completed
// online-vacuum attempt. It is safe to call while a vacuum is running.
func (db *DB) VacuumOnlineStats() VacuumOnlineStats { return db.vacuumOnlineStatsSnapshot() }

// VacuumOnlinePhase returns the most recent active or terminal online-vacuum
// phase. It remains available after an attempt returns so timeout diagnostics
// do not lose the last blocking boundary.
func (db *DB) VacuumOnlinePhase() string {
	if db == nil {
		return ""
	}
	phase, _ := db.vacuumOnlinePhase.Load().(string)
	return phase
}

func lockVacuumMaintenanceContext(ctx context.Context, mu *sync.Mutex) error {
	if ctx.Done() == nil {
		mu.Lock()
		return nil
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if mu.TryLock() {
			if err := ctx.Err(); err != nil {
				mu.Unlock()
				return err
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

type vacuumRecorder struct {
	active atomic.Bool
	mu     sync.Mutex
	ops    map[string]batch.Entry
	ranges []batch.DeleteRange
}

type vacuumRetiredPageFreer interface {
	FreeMany([]uint64) error
	Free(uint64) error
}

func freeVacuumRetired(freer vacuumRetiredPageFreer, retired []uint64) error {
	err := freer.FreeMany(retired)
	if err == nil {
		return nil
	}
	processed := 0
	var batchErr *freelist.FreeManyError
	if errors.As(err, &batchErr) && batchErr.Processed >= 0 && batchErr.Processed <= len(retired) {
		processed = batchErr.Processed
	}
	if processed == len(retired) {
		return fmt.Errorf("vacuum: free retired pages: %w", err)
	}
	var firstErr error
	for _, id := range retired[processed:] {
		if err := freer.Free(id); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("vacuum: free retired page %d: %w", id, err)
		}
	}
	return firstErr
}

func (r *vacuumRecorder) Active() bool {
	return r.active.Load()
}

func (r *vacuumRecorder) Start() {
	r.mu.Lock()
	r.ops = make(map[string]batch.Entry, 1024)
	r.ranges = nil
	r.mu.Unlock()
	r.active.Store(true)
}

func (r *vacuumRecorder) Stop() {
	r.active.Store(false)
}

// startVacuumRecorderWithBaseSnapshot establishes one mutation-recording cut:
// every root publication that began before the recorder is active is fully
// visible in the returned snapshot, while every later publication observes an
// active recorder. durablePublishMu closes the gap after a publisher releases
// writeMu but before its prepared root becomes visible.
func (db *DB) startVacuumRecorderWithBaseSnapshot() *Snapshot {
	if hook := db.vacuumBeforeRecorderFenceHook; hook != nil {
		hook()
	}
	db.writeMu.Lock()
	db.durablePublishMu.Lock()
	db.vacuum.Start()
	baseSnap := db.AcquireSnapshot()
	db.durablePublishMu.Unlock()
	db.writeMu.Unlock()
	return baseSnap
}

func vacuumRecordCopyEntry(entry batch.Entry) batch.Entry {
	out := entry
	out.Key = append([]byte(nil), entry.Key...)
	if entry.Type == batch.OpPut && !entry.IsPtr {
		out.Value = append([]byte(nil), entry.Value...)
	} else {
		out.Value = nil
	}
	return out
}

func vacuumRecordCopyRange(r batch.DeleteRange) batch.DeleteRange {
	cloneBound := func(bound []byte) []byte {
		if bound == nil {
			return nil
		}
		return append([]byte{}, bound...)
	}
	return batch.DeleteRange{
		Start: cloneBound(r.Start),
		End:   cloneBound(r.End),
	}
}

func (r *vacuumRecorder) RecordOps(ops map[string]batch.Entry) {
	if !r.active.Load() || len(ops) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.active.Load() {
		return
	}
	if r.ops == nil {
		r.ops = make(map[string]batch.Entry, len(ops))
	}
	for k, entry := range ops {
		r.ops[k] = vacuumRecordCopyEntry(entry)
	}
}

func (r *vacuumRecorder) RecordEntries(entries []batch.Entry) {
	r.RecordApplyPlan(entries, nil)
}

func (r *vacuumRecorder) RecordApplyPlan(entries []batch.Entry, ranges []batch.DeleteRange) {
	if !r.active.Load() || (len(entries) == 0 && len(ranges) == 0) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.active.Load() {
		return
	}
	if r.ops == nil && len(entries) > 0 {
		r.ops = make(map[string]batch.Entry, len(entries))
	}
	for _, rg := range ranges {
		if batch.IsDeleteRangeNoop(rg.Start, rg.End) {
			continue
		}
		copied := vacuumRecordCopyRange(rg)
		r.ranges = append(r.ranges, copied)
		if len(r.ops) == 0 {
			continue
		}
		start, end := string(copied.Start), string(copied.End)
		for key := range r.ops {
			if copied.Start != nil && key < start {
				continue
			}
			if copied.End != nil && key >= end {
				continue
			}
			delete(r.ops, key)
		}
	}
	for i := range entries {
		entry := entries[i]
		if len(entry.Key) == 0 {
			continue
		}
		if r.ops == nil {
			r.ops = make(map[string]batch.Entry, len(entries)-i)
		}
		r.ops[string(entry.Key)] = vacuumRecordCopyEntry(entry)
	}
}

func (r *vacuumRecorder) Drain() map[string]batch.Entry {
	ops, _ := r.DrainApplyPlan()
	return ops
}

func (r *vacuumRecorder) DrainApplyPlan() (map[string]batch.Entry, []batch.DeleteRange) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.ops) == 0 && len(r.ranges) == 0 {
		return nil, nil
	}
	outOps := r.ops
	if len(outOps) == 0 {
		outOps = nil
	}
	outRanges := r.ranges
	r.ops = make(map[string]batch.Entry, 1024)
	r.ranges = nil
	return outOps, outRanges
}

// VacuumIndexOnline rebuilds the index into a new file and swaps it in with a
// short writer pause. Old snapshots remain valid by pinning the previous index
// generation until readers drain; disk space is reclaimed once the old mmap is
// closed. A newly initialized index still at its initial publication on this
// open needs no replacement and returns success with WorkCompleted false.
func (db *DB) VacuumIndexOnline(ctx context.Context) error {
	return db.vacuumIndexOnline(ctx, true)
}

func (db *DB) vacuumIndexOnline(ctx context.Context, lockMaintenance bool) error {
	_, err := db.vacuumIndexOnlineWithStats(ctx, lockMaintenance)
	return err
}

// VacuumIndexOnlineWithStats runs an online vacuum and returns the owned
// snapshot for this invocation. A zero snapshot means it returned before the
// backend admitted an online-vacuum attempt.
func (db *DB) VacuumIndexOnlineWithStats(ctx context.Context) (VacuumOnlineStats, error) {
	return db.vacuumIndexOnlineWithStats(ctx, true)
}

// VacuumIndexOnlineWithStatsAndPostMaintenanceHook runs an online vacuum and
// invokes afterMaintenanceLock (if non-nil) immediately after acquiring
// maintenanceMu, releasing the returned unlock closure before unlocking
// maintenanceMu. This preserves the global maintenanceMu -> command-WAL
// admission lock order shared with CompactStorage.
func (db *DB) VacuumIndexOnlineWithStatsAndPostMaintenanceHook(ctx context.Context, afterMaintenanceLock func() (func(), error)) (VacuumOnlineStats, error) {
	var stats VacuumOnlineStats
	err := db.vacuumIndexOnlineProductionV1WithHook(ctx, true, afterMaintenanceLock, &stats)
	return stats, err
}

// A missing alternate alone can indicate a failed recovery candidate. Require
// both provenance from this open and a single shared visible and durable root
// in the same capture. A later publication disqualifies even an empty tree.
func (db *DB) pristineVacuumIndex(roots *RecoverableRootSet) bool {
	return db.initializedThisOpen && roots != nil && roots.visible.CommitSeq == 1 &&
		roots.durable.slot == 0 && roots.durable.slotCommit == [2]uint64{1, 0} &&
		roots.durable.pending == nil && len(roots.durable.ambiguous) == 0 &&
		len(roots.roots) == 1 && roots.roots[0].Visible && roots.roots[0].Durable
}

func vacuumReplacementChunkSize(configuredChunkSize int64, gen *indexGen) int64 {
	if configuredChunkSize <= 0 {
		return defaultChunkSize
	}
	if configuredChunkSize <= defaultChunkSize {
		return configuredChunkSize
	}
	var estLivePages uint64
	if gen != nil && gen.pager != nil {
		totalPages := gen.pager.PageCount()
		estLivePages = totalPages
		if gen.allocator != nil {
			if freePages := gen.allocator.Counters().ReclaimablePages(); freePages < totalPages {
				estLivePages = totalPages - freePages
			}
		}
	}
	// Keep the larger configured chunk size only when estimated live pages are
	// large enough that one trailing chunk is modest relative to index size.
	// Smaller compacted indexes cap at defaultChunkSize so vacuum shrinks
	// index.db proportionally to live pages.
	thresholdPages := uint64(configuredChunkSize/page.PageSize) * 4
	if estLivePages <= thresholdPages {
		return defaultChunkSize
	}
	return configuredChunkSize
}

func (db *DB) vacuumIndexOnlineWithStats(ctx context.Context, lockMaintenance bool) (VacuumOnlineStats, error) {
	var stats VacuumOnlineStats
	err := db.vacuumIndexOnlineProductionV1WithHook(ctx, lockMaintenance, nil, &stats)
	return stats, err
}

func (db *DB) vacuumIndexOnlineProductionV1WithHook(ctx context.Context, lockMaintenance bool, afterMaintenanceLock func() (func(), error), result *VacuumOnlineStats) (retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if db == nil {
		return ErrClosed
	}
	if runtime.GOOS == "windows" {
		return ErrVacuumUnsupported
	}
	if lockMaintenance {
		db.vacuumOnlinePhase.Store("publication-drain")
		if publication := db.rootPublication; publication != nil && publication.coordinator != nil {
			if err := publication.coordinator.Drain(ctx); err != nil {
				return publicRootPublicationErrorV1(err)
			}
		}
		if hook := db.vacuumBeforeMaintenanceHook; hook != nil {
			hook()
		}
		db.vacuumOnlinePhase.Store("maintenance-admission")
		if err := lockVacuumMaintenanceContext(ctx, &db.maintenanceMu); err != nil {
			return err
		}
		defer db.maintenanceMu.Unlock()
		if afterMaintenanceLock != nil {
			unlockHook, hookErr := afterMaintenanceLock()
			if hookErr != nil {
				return hookErr
			}
			if unlockHook != nil {
				defer unlockHook()
			}
		}
	}
	attemptID := db.vacuumOnlineAttemptID.Add(1)
	attemptStarted := time.Now()
	db.vacuumOnlinePhase.Store("recoverable-root-capture")
	seed := VacuumOnlineStats{AttemptID: attemptID, Phase: "recoverable-root-capture"}
	rebuildStarted := false
	defer func() {
		if retErr == nil || rebuildStarted {
			return
		}
		seed.TotalDuration = time.Since(attemptStarted)
		seed.Canceled = errors.Is(retErr, context.Canceled)
		published := seed
		db.publishVacuumOnlineStats(published)
		if result != nil {
			*result = published
		}
	}()
	captureStarted := time.Now()
	seed.RecoverableSetCaptureAttempts = 1
	roots, err := db.captureRecoverableRootSetWithMaintenanceLockHeld(ctx)
	seed.RecoverableSetCaptureDuration = time.Since(captureStarted)
	if err != nil {
		return err
	}
	seed.RecoverableSetCaptures = 1
	seed.RecoverableRoots = uint64(len(roots.Roots()))
	rebuildStarted = true
	db.vacuumOnlinePhase.Store("rebuild")
	seed.Phase = "rebuild"
	return db.vacuumIndexOnlineRebuildV1(ctx, false, nil, roots, &seed, attemptStarted, result)
}

// vacuumIndexOnlineLegacyV1 retains the pre-root-publication rebuild algorithm
// for focused regression coverage while recoverable-root-set maintenance
// fencing is implemented. Production callers cannot authorize this path: a
// root-publication runtime must never be rebound by this direct index/meta swap.
func (db *DB) vacuumIndexOnlineLegacyV1(ctx context.Context, lockMaintenance bool, capability legacyOnlineVacuumCapabilityV1) (retErr error) {
	if capability == nil {
		return errors.Join(ErrVacuumUnsupported, ErrVacuumRecoverableRootSetRequired)
	}
	return db.vacuumIndexOnlineRebuildV1(ctx, lockMaintenance, capability, nil, nil, time.Time{}, nil)
}

func (db *DB) vacuumIndexOnlineRebuildV1(ctx context.Context, lockMaintenance bool, capability legacyOnlineVacuumCapabilityV1, recoverableRoots *RecoverableRootSet, seed *VacuumOnlineStats, attemptStarted time.Time, result *VacuumOnlineStats) (retErr error) {
	if capability == nil && (recoverableRoots == nil || recoverableRoots.db != db || recoverableRoots.released.Load()) {
		return errors.Join(ErrVacuumUnsupported, ErrVacuumRecoverableRootSetRequired)
	}
	if recoverableRoots != nil {
		defer func() { retErr = errors.Join(retErr, recoverableRoots.ReleaseWithError()) }()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if db == nil {
		return ErrClosed
	}
	runStarted := time.Now()
	if !attemptStarted.IsZero() {
		runStarted = attemptStarted
	}
	runStats := &VacuumOnlineStats{}
	if seed != nil {
		*runStats = *seed
	}
	if runStats.AttemptID == 0 {
		runStats.AttemptID = db.vacuumOnlineAttemptID.Add(1)
	}
	publicationCompleted := false
	defer func() {
		runStats.TotalDuration = time.Since(runStarted)
		runStats.Canceled = errors.Is(retErr, context.Canceled)
		runStats.WorkCompleted = publicationCompleted
		published := *runStats
		db.publishVacuumOnlineStats(published)
		if result != nil {
			*result = published
		}
	}()
	if db.readOnly {
		return ErrReadOnly
	}
	if runtime.GOOS == "windows" {
		return ErrVacuumUnsupported
	}
	if lockMaintenance {
		db.maintenanceMu.Lock()
		defer db.maintenanceMu.Unlock()
	}
	if !db.vacuumInProgress.CompareAndSwap(false, true) {
		return ErrVacuumInProgress
	}
	defer db.vacuumInProgress.Store(false)
	allowedStableIndexCaptures := int64(0)
	if recoverableRoots != nil {
		allowedStableIndexCaptures = 1
	}
	if db.stableIndexCaptures.Load() != allowedStableIndexCaptures {
		return rootpublication.ErrResourcePinned
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return err
	}

	if db.dir == "" {
		return errors.New("vacuum: missing db dir")
	}

	if db.pristineVacuumIndex(recoverableRoots) {
		if err := ctx.Err(); err != nil {
			return err
		}
		runStats.Phase = "pristine"
		db.vacuumOnlinePhase.Store(runStats.Phase)
		return nil
	}

	indexPath := filepath.Join(db.dir, indexFileName)
	newPath := filepath.Join(db.dir, indexNewFileName)
	bakPath := filepath.Join(db.dir, indexBakFileName)
	readyPath := filepath.Join(db.dir, indexReadyFileName)

	// Clean up any previous partial artifacts (best-effort).
	if err := removePersistentFileBestEffort(db.dir, newPath, durabilitycut.ResourceIndex); err != nil {
		return err
	}
	if err := removePersistentFileBestEffort(db.dir, readyPath, durabilitycut.ResourceIndex); err != nil {
		return err
	}

	// Admit the SAME replacement containing generation before its Pager
	// exists, for both DATA-only and PRIMARY layouts.
	replacementGen, err := newIndexGenWithMetadata(db.nextIndexID(), nil, nil, nil, db.valueLogIdentityPins.MetadataOwner())
	if err != nil {
		return err
	}
	_, newStatErr := os.Stat(newPath)
	newCreated := os.IsNotExist(newStatErr)
	replacementChunkSize := vacuumReplacementChunkSize(db.chunkSize, db.idx.Load())
	newPager, err := pager.Open(newPath, replacementChunkSize)
	if err != nil {
		return errors.Join(err, replacementGen.close())
	}
	replacementGen.pager = newPager
	if err := observeCreatedPersistentFile(db.dir, newPath, durabilitycut.ResourceIndex, newCreated); err != nil {
		cleanupErr := replacementGen.close()
		if cleanupErr != nil {
			db.retainOriginalCleanupError(replacementGen.originalCloseFailure(cleanupErr))
			db.quiesceFailedRetiredGeneration(replacementGen)
		}
		return errors.Join(err, cleanupErr)
	}
	jointCommitted := false
	var replacementSelection *durableRootSelectionV1
	var replacementRuntime *rootPublicationRuntimeV1
	var replacementPrimary *primaryDurableRuntimeV5
	defer func() {
		if replacementPrimary != nil {
			cleanupErr := db.releaseOriginalPrimaryRuntimeV5(replacementGen.primary, replacementPrimary)
			retErr = errors.Join(retErr, cleanupErr)
		}
	}()
	var pendingDiagnosticResources *rootpublication.StableResourceSet
	defer func() {
		if pendingDiagnosticResources != nil {
			descriptors, bytes := vacuumDurableResourceSummary(pendingDiagnosticResources)
			runStats.DurableResourceDescriptors += descriptors
			runStats.DurableResourceBytes += bytes
			retErr = errors.Join(retErr, db.releaseCapturedRootResources(pendingDiagnosticResources))
		}
	}()
	defer func() {
		if replacementSelection == nil {
			return
		}
		for _, resources := range replacementSelection.SlotResources {
			retErr = errors.Join(retErr, db.releaseCapturedRootResources(resources))
		}
	}()
	// Refused private rebuilds must stop and consume their original handoff
	// while the replacement's physical metadata owner still admits it. Closing
	// the replacement pager first would make TakeRecoveryHandoff fail ErrClosed.
	releaseReplacementRuntime := func() error {
		runtime := replacementRuntime
		if runtime == nil {
			return nil
		}
		replacementRuntime = nil
		handoff, handoffErr := stopRootPublicationRuntimeV1(runtime)
		var cleanupErr error
		if handoffErr != nil {
			db.publicationPoisoned.Store(true)
			cleanupErr = errors.Join(ErrRecoveryRequired, handoffErr)
		}
		cleanupErr = errors.Join(cleanupErr, runtime.release())
		if err := handoff.ReleaseWithError(); err != nil {
			db.retainOriginalCleanupError(err)
			cleanupErr = errors.Join(cleanupErr, ErrRecoveryRequired, err)
		}
		return cleanupErr
	}
	defer func() { retErr = errors.Join(retErr, releaseReplacementRuntime()) }()
	var replacementCleanupErr error
	defer func() { retErr = errors.Join(retErr, replacementCleanupErr) }()
	closeNewPager := func() error {
		if err := releaseReplacementRuntime(); err != nil {
			replacementCleanupErr = errors.Join(replacementCleanupErr, err)
			return err // The retained original failure still owns its operands.
		}
		err := replacementGen.close()
		if err != nil && replacementCleanupErr == nil {
			replacementCleanupErr = err
			db.retainOriginalCleanupError(replacementGen.originalCloseFailure(err))
			db.quiesceFailedRetiredGeneration(replacementGen)
		}
		return err
	}
	cleanupNewPager := func() {
		if jointCommitted {
			return
		}
		primaryCreated := replacementGen.primary != nil && replacementGen.primary.CapsuleFormatV6()
		// Refused actual disposal is not authorization to unlink its original
		// operands or discard containing failure custody.
		if closeNewPager() != nil {
			return
		}
		_ = removePersistentFileBestEffort(db.dir, newPath, durabilitycut.ResourceIndex)
		_ = removePersistentFileBestEffort(db.dir, readyPath, durabilitycut.ResourceIndex)
		if primaryCreated {
			_ = removePersistentFileBestEffort(db.dir, filepath.Join(db.dir, primaryNewFileName), durabilitycut.ResourceIndex)
		}
	}

	oldGen := db.idx.Load()
	oldPages := uint64(0)
	if oldGen != nil && oldGen.pager != nil {
		oldPages = oldGen.pager.PageCount()
	}
	maxPages := uint64(0)
	if oldPages > 0 {
		maxPages = oldPages * uint64(vacuumMaxGrowthFactor)
	}
	checkGrowth := func() error {
		if maxPages == 0 {
			return nil
		}
		newPages := newPager.PageCount()
		if newPages > maxPages {
			return fmt.Errorf("vacuum: new index page count %d exceeds %dx old (%d)", newPages, vacuumMaxGrowthFactor, oldPages)
		}
		return nil
	}

	if _, err := newPager.Alloc(2); err != nil {
		cleanupNewPager()
		return err
	}

	newAlloc := freelist.New(newPager, 0)
	newAlloc.SetPreferAppend(db.preferAppendAlloc)
	newAlloc.SetFreelistRegion(db.freelistRegionPages, db.freelistRegionRadius)

	newZ := zipper.New(newPager, newAlloc)
	replacementGen.allocator, replacementGen.zipper = newAlloc, newZ
	newZ.SetFillTargets(db.leafFillTargetPPM, db.internalFillTargetPPM)
	newZ.SetPiggybackCompaction(db.piggybackCompaction)
	newZ.SetLeafPrefixCompression(db.leafPrefixCompression)
	newZ.SetIndexColumnarLeaves(db.indexColumnarLeaves)
	newZ.SetIndexPackedValuePtr(db.indexPackedValuePtr)
	newZ.SetIndexInternalBaseDelta(db.indexInternalBaseDelta)
	newZ.SetIndexInternalPrefixCompression(db.indexInternalPrefixCompression, db.indexInternalCompactChildRefs)
	newZ.SetIndexShortestSeparators(db.indexShortestSeparators)
	newZ.SetAdaptiveLeafEncoding(db.indexAdaptiveLeafEncoding)
	newZ.SetMaintenanceOpsPerCoalesce(db.maintenanceOpsPerCoalesce)
	newZ.SetLeafPageReader(db.leafPageReader(db.valueLogManager))
	newZ.SetLeafPageLog(db.leafPageLog)
	newZ.SetOuterLeavesInValueLog(db.indexOuterLeavesInValueLog)
	db.idxMu.Lock()
	parallelMergePressureSource := db.zipperParallelMergeSource
	db.idxMu.Unlock()
	newZ.SetParallelMergePressureSource(parallelMergePressureSource)
	if oldGen != nil && oldGen.primary != nil {
		if oldGen.primary.CapsuleFormatV6() {
			primaryPath := filepath.Join(db.dir, primaryNewFileName)
			if err := removePersistentFileBestEffort(db.dir, primaryPath, durabilitycut.ResourceIndex); err != nil {
				cleanupNewPager()
				return err
			}
			a, err := primaryarena.OpenCapsule(primaryPath)
			if err != nil {
				cleanupNewPager()
				return err
			}
			replacementGen.primary = a
			replacementGen.primaryOwner, err = newPrimaryArenaOwnerV5(a)
			if err != nil {
				replacementGen.primary = nil
				closeErr := a.Close()
				cleanupNewPager()
				return errors.Join(err, closeErr)
			}
			if err = a.SetOwnedMetadataDecoder(rootpublication.PrimaryBankMetadataEdgesV5, rootpublication.PrimaryBankMetadataEdgesOwnedV5); err != nil {
				cleanupNewPager()
				return err
			}
			if err = newPager.AttachPrimaryBankPager(a.Pager()); err != nil {
				cleanupNewPager()
				return err
			}
			newZ.SetPrimaryArena(a)
			// Maintenance construction is private, not an ordinary visible transaction.
			newZ.SetPrimaryConstructorV6(nil)
		} else if err := replacementGen.sharePrimaryArenaV5(oldGen); err != nil {
			cleanupNewPager()
			return err
		}
		// Catch-up and collection reconstruction materialize genuine DATA trees.
		// Complete immutable bank directories are sealed only after the final cut.
		newZ.SetPrimaryDirectory(false)
	}

	var sharedBase *vacuumSharedBase
	if replacementGen.primary != nil {
		sharedBase = &vacuumSharedBase{zipper: newZ, pager: newPager}
	}
	var systemLeavesAppended bool
	var olderReplacement *rebuiltDurableRootV1
	var olderReplacementSource rootpublication.DurableRootRecordV1
	var olderReplacementSharedPending bool
	buildOlderReplacement := func(olderRecord rootpublication.DurableRootRecordV1) (*rebuiltDurableRootV1, error) {
		olderSlot := recoverableRoots.durable.slot ^ 1
		olderReadRoot := olderRecord.UserRootPageID
		if recoverableRoots.durable.primaryReadRoots[olderSlot] != 0 {
			olderReadRoot = recoverableRoots.durable.primaryReadRoots[olderSlot]
		}
		olderRoot := RecoverableRoot{
			CommitSeq: olderRecord.CommitSeq, UserRootPageID: olderReadRoot,
			SystemRootPageID: olderRecord.SystemRootPageID, AppliedCommandLSN: olderRecord.AppliedCommandLSN,
			MaxEntryRevision: olderRecord.MaxEntryRevision, Durable: true,
		}
		recordingAlloc := newVacuumRecordingAllocator(newAlloc)
		rebuildStarted := time.Now()
		rebuilt, resourceWork, rebuildErr := db.rebuildRecoverableRootWithPublicationLockV1(ctx, recoverableRoots, olderRoot, newPager, recordingAlloc, false, sharedBase)
		systemLeavesAppended = systemLeavesAppended || resourceWork.SystemLeavesAppended
		runStats.OlderRootRebuildDuration += time.Since(rebuildStarted)
		runStats.OlderRootRebuilds++
		runStats.OlderRootDurableResourceCaptureDuration += resourceWork.CaptureDuration
		if rebuildErr != nil {
			return nil, rebuildErr
		}
		runStats.OlderRootDurableResourceCaptures++
		runStats.OlderRootDurableResourceDescriptors += resourceWork.Descriptors
		runStats.OlderRootDurableResourceBytes += resourceWork.Bytes
		runStats.OlderRootExactCandidateScans += resourceWork.ExactCandidateScans
		runStats.OlderRootProjections += resourceWork.Projections
		runStats.OlderRootProjectionFallbacks += resourceWork.ProjectionFallbacks
		if resourceWork.ProjectionFallbackReason != "" {
			runStats.OlderRootProjectionFallbackReason = resourceWork.ProjectionFallbackReason
		}
		runStats.OlderRootReusedNonValueLogDescriptors += resourceWork.ReusedNonValueLogDescriptors
		runStats.OlderRootUniqueExternalSegments += resourceWork.UniqueScannedExternalSegments
		runStats.OlderRootRebuiltPages += uint64(len(recordingAlloc.pages))
		rebuilt.meta.LastCommitHeight = olderRecord.LastCommitHeight
		rebuilt.pages = append([]uint64(nil), recordingAlloc.pages...)
		return &rebuilt, nil
	}
	if recoverableRoots != nil {
		olderSlot := recoverableRoots.durable.slot ^ 1
		olderRecord := recoverableRoots.durable.slotRecord[olderSlot]
		if olderRecord.CommitSeq == 0 {
			cleanupNewPager()
			return errVacuumRequiresTwoSlots
		}
		canShareOlder := replacementGen.primary == nil &&
			recoverableRoots.durable.primaryReadRoots[olderSlot] == 0 &&
			vacuumOlderRecordMatchesStateToken(olderRecord, recoverableRoots.visible)
		if canShareOlder {
			olderReplacementSharedPending = true
			olderReplacementSource = olderRecord
		} else {
			rebuilt, rebuildErr := buildOlderReplacement(olderRecord)
			if rebuildErr != nil {
				cleanupNewPager()
				return rebuildErr
			}
			olderReplacement = rebuilt
			olderReplacementSource = olderRecord
		}
	}
	defer func() {
		if olderReplacement != nil {
			retErr = errors.Join(retErr, db.releaseCapturedRootResources(olderReplacement.resources))
		}
	}()

	// Fence the initial recorder start against writers and in-flight prepared
	// roots so a private multi-chunk build cannot straddle the base snapshot.
	baseSnap := db.startVacuumRecorderWithBaseSnapshot()
	defer db.vacuum.Stop()

	// Build a fresh user tree from a stable snapshot.
	if baseSnap == nil {
		cleanupNewPager()
		if db.closing.Load() {
			return ErrClosed
		}
		return errors.New("vacuum: missing base snapshot")
	}
	if testHookVacuumAfterBaseSnapshot != nil {
		testHookVacuumAfterBaseSnapshot()
	}
	basis := &collectionBasis{snapshot: baseSnap}
	defer func() {
		if basis != nil && basis.snapshot != nil {
			retErr = errors.Join(retErr, basis.snapshot.Close())
			basis.snapshot = nil
		}
	}()
	baseState := baseSnap.state
	basePager := baseSnap.Pager()
	if baseState == nil || basePager == nil {
		cleanupNewPager()
		return errors.New("vacuum: missing base snapshot state")
	}
	reserveStarted := time.Now()
	systemTreePages, err := vacuumCountPagerTreePages(basePager, baseState.SystemRootPageID)
	if err != nil {
		cleanupNewPager()
		return err
	}
	maxInt := int(^uint(0) >> 1)
	if systemTreePages > uint64(maxInt) {
		cleanupNewPager()
		return fmt.Errorf("vacuum: system tree page count %d exceeds allocation limit", systemTreePages)
	}
	systemReserveStart, err := newPager.Alloc(int(systemTreePages))
	if err != nil {
		cleanupNewPager()
		return err
	}
	systemAlloc := newVacuumReservedAllocator(newAlloc, systemReserveStart, systemTreePages)
	systemAlloc.pageHook = db.vacuumSystemTreePageHook
	runStats.SystemReserveDuration += time.Since(reserveStarted)

	userTreeStarted := time.Now()
	var newRoot uint64
	userLeavesAppended := false
	var sharedHandled bool
	newRoot, sharedHandled, userLeavesAppended, err = sharedBase.build(db, baseSnap, baseState.RootPageID, newAlloc)
	if err != nil {
		cleanupNewPager()
		return err
	}
	if sharedHandled {
		// Exact materialized base plus this version's validated PRIMARY delta.
	} else if db.indexOuterLeavesInValueLog && !primaryarena.IsPage(baseState.RootPageID) {
		if db.leafPageLog == nil {
			cleanupNewPager()
			return fmt.Errorf("vacuum: leaf page log not configured")
		}

		rootData, err := basePager.Get(baseState.RootPageID)
		if err != nil {
			cleanupNewPager()
			return err
		}
		effectiveInternalBaseDelta := db.indexInternalBaseDelta && !db.indexOuterLeavesInValueLog
		rootNode := node.NewNode(rootData)
		if rootNode.Type() == page.PageTypeLeaf {
			newRoot, err = vacuumClonePagerTreeWithLeafRefs(basePager, baseState.RootPageID, newAlloc, newPager, effectiveInternalBaseDelta)
			if err != nil {
				cleanupNewPager()
				return err
			}
		} else {
			newRoot, err = vacuumBuildInternalTreeFromLeafRefs(basePager, baseState.RootPageID, newPager, newAlloc, effectiveInternalBaseDelta)
			if err != nil {
				cleanupNewPager()
				return err
			}
		}
	} else {
		baseIter := baseSnap.tree.IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
		var leafLog bulk.LeafPageAppender
		if db.indexOuterLeavesInValueLog {
			if db.leafPageLog == nil {
				cleanupNewPager()
				return errors.New("vacuum: leaf page log not configured")
			}
			leafLog = db.leafPageLog
		}
		buildOpts := bulk.BuildOptions{
			LeafPrefixCompression:     db.leafPrefixCompression,
			LeafColumnar:              db.indexColumnarLeaves,
			PackedValuePtr:            db.indexPackedValuePtr,
			InternalBaseDelta:         db.indexInternalBaseDelta && !db.indexOuterLeavesInValueLog,
			InternalPrefixCompression: db.indexInternalPrefixCompression,
			InternalCompactChildRefs:  db.indexInternalCompactChildRefs,
			ShortestSeparators:        db.indexShortestSeparators,
			LeafPageLog:               leafLog,
		}
		newRoot, err = bulk.BuildWithOptions(baseIter, newAlloc, newPager, buildOpts)
		err = errors.Join(err, baseIter.Close())
		if err == nil && leafLog != nil {
			err = db.vacuumFinishOuterLeafBuild(newPager, newRoot)
			userLeavesAppended = err == nil
		}
	}
	if err != nil {
		cleanupNewPager()
		return err
	}
	runStats.UserTreeDuration += time.Since(userTreeStarted)

	cutoverLocked := false
	collectionVisit := func(phase vacuumCollectionClonePhase) func(uint64) {
		return func(sourcePageID uint64) {
			switch phase {
			case vacuumCollectionClonePreclone:
				runStats.PrecloneTraversalPages++
			case vacuumCollectionCloneReclone:
				runStats.RecloneTraversalPages++
			}
			if cutoverLocked {
				runStats.CutoverCloneTraversalPages++
			}
			if hook := db.vacuumCollectionClonePageHook; hook != nil {
				hook(phase, sourcePageID)
			}
		}
	}
	basisStarted := time.Now()
	baseToken, err := db.collectionTokenForSnapshot(baseSnap)
	if err != nil {
		cleanupNewPager()
		return err
	}
	builtBasis, _, err := vacuumBuildCollectionBasisWithOptions(ctx, nil, baseSnap, baseToken, newAlloc, newPager, db.vacuumCollectionBuildOptions(), collectionVisit(vacuumCollectionClonePreclone))
	if err != nil {
		cleanupNewPager()
		return err
	}
	basis = builtBasis
	runStats.CollectionBasisDuration += time.Since(basisStarted)
	if err := checkGrowth(); err != nil {
		cleanupNewPager()
		return err
	}

	// Online catch-up: replay recorded keys in bounded passes.
	rebuiltExternalClosureChanged := userLeavesAppended
	userDeltaApplied := false
	for pass := 0; pass < vacuumCatchupPassesMax; pass++ {
		if err := ctx.Err(); err != nil {
			cleanupNewPager()
			return err
		}
		opsMap, ranges := db.vacuum.DrainApplyPlan()
		if len(opsMap) == 0 && len(ranges) == 0 {
			break
		}
		userDeltaApplied = true
		var retired []uint64
		newRoot, retired, err = db.applyVacuumDelta(newRoot, opsMap, ranges, newZ, nil)
		if err != nil {
			cleanupNewPager()
			return err
		}
		rebuiltExternalClosureChanged = rebuiltExternalClosureChanged || db.indexOuterLeavesInValueLog
		if err := sharedBase.release(newAlloc, retired); err != nil {
			cleanupNewPager()
			return err
		}
		if db.indexOuterLeavesInValueLog && db.leafPageLog != nil {
			if err := db.leafPageLog.Flush(); err != nil {
				cleanupNewPager()
				return err
			}
		}
		if err := checkGrowth(); err != nil {
			cleanupNewPager()
			return err
		}
		if len(opsMap)+len(ranges) <= vacuumCatchupKeyTarget {
			break
		}
	}

	applyTail := func(ops map[string]batch.Entry, ranges []batch.DeleteRange) error {
		if len(ops) == 0 && len(ranges) == 0 {
			return nil
		}
		userDeltaApplied = true
		var retired []uint64
		var err error
		newRoot, retired, err = db.applyVacuumDelta(newRoot, ops, ranges, newZ, nil)
		if err != nil {
			return err
		}
		rebuiltExternalClosureChanged = rebuiltExternalClosureChanged || db.indexOuterLeavesInValueLog
		if err := sharedBase.release(newAlloc, retired); err != nil {
			return err
		}
		if db.indexOuterLeavesInValueLog && db.leafPageLog != nil {
			if err := db.leafPageLog.Flush(); err != nil {
				return err
			}
		}
		return checkGrowth()
	}

	// Prepare the system tree outside cutover, then stop recording, validate its
	// pinned basis, apply only a bounded user tail, and perform the existing
	// durability/swap/publication sequence.
	defers := 0
	for {
		if err := ctx.Err(); err != nil {
			cleanupNewPager()
			return err
		}
		// Prepare against the pinned catalog before closing writer admission.
		// The existing cutover token/capability checks below decide whether this
		// exact private tree can be installed; stale pages are reclaimed before
		// the existing bounded recapture/reclone path.
		collectionRootReplacements, err := basis.replacements()
		if err != nil {
			cleanupNewPager()
			return err
		}

		systemPages := newVacuumRecordingAllocator(systemAlloc)
		var newSysRoot uint64
		var systemLeafAppended bool
		effectiveInternalBaseDelta := db.indexInternalBaseDelta && !db.indexOuterLeavesInValueLog
		systemTreeStarted := time.Now()
		if db.indexOuterLeavesInValueLog && len(collectionRootReplacements) == 0 {
			newSysRoot, err = vacuumClonePagerTreeWithLeafRefs(basis.snapshot.idx.pager, basis.token.systemRootPageID, systemPages, newPager, effectiveInternalBaseDelta)
		} else {
			newSysRoot, systemLeafAppended, err = db.vacuumBuildSystemRoot(basis.snapshot.idx.pager, &basis.snapshot.reader, basis.token.systemRootPageID, systemPages, newPager, bulk.BuildOptions{
				LeafPrefixCompression:     db.leafPrefixCompression,
				LeafColumnar:              db.indexColumnarLeaves,
				PackedValuePtr:            db.indexPackedValuePtr,
				InternalBaseDelta:         effectiveInternalBaseDelta,
				InternalPrefixCompression: db.indexInternalPrefixCompression,
				InternalCompactChildRefs:  db.indexInternalCompactChildRefs,
				ShortestSeparators:        db.indexShortestSeparators,
			}, collectionRootReplacements)
		}
		if err != nil {
			cleanupNewPager()
			return err
		}
		// Newly appended system leaves are outside the source resource closure.
		rebuiltExternalClosureChanged = rebuiltExternalClosureChanged || systemLeafAppended
		systemLeavesAppended = systemLeavesAppended || systemLeafAppended
		if err := systemAlloc.ReleaseUnused(); err != nil {
			cleanupNewPager()
			return err
		}
		runStats.SystemTreeDuration += time.Since(systemTreeStarted)
		if err := checkGrowth(); err != nil {
			cleanupNewPager()
			return err
		}

		// Write back the complete private tree, including its reserved system
		// chunks, while writers continue. This is not a durability fence and
		// grants no publication credit. Final-tail and metadata writes re-dirty
		// their actual chunks before the unchanged final storage transaction.
		if hook := db.vacuumPagerSyncHook; hook != nil {
			hook(vacuumPagerSyncPrecutover)
		}
		preflushStarted := time.Now()
		preflushErr := newPager.FlushDirtyChunksFrom(0)
		runStats.PreflushDuration += time.Since(preflushStarted)
		if preflushErr != nil {
			cleanupNewPager()
			return preflushErr
		}
		if hook := db.vacuumPreflushHook; hook != nil {
			if err := hook(); err != nil {
				cleanupNewPager()
				return err
			}
		}
		// Preparation and preflush can accumulate a new user delta. Detach and
		// apply it once while writers still enter the live generation; arrivals
		// after this drain stay in the active recorder for the final gated cut.
		// Do not chase writers or reuse this work as durability/capability credit.
		if err := ctx.Err(); err != nil {
			cleanupNewPager()
			return err
		}
		lateStarted := time.Now()
		lateOps, lateRanges := db.vacuum.DrainApplyPlan()
		runStats.LateCatchupPasses++
		runStats.LateCatchupPointMutations += uint64(len(lateOps))
		runStats.LateCatchupRangeMutations += uint64(len(lateRanges))
		runStats.LateCatchupMutations += uint64(len(lateOps) + len(lateRanges))
		if hook := db.vacuumLateCatchupHook; hook != nil {
			hook(len(lateOps), len(lateRanges))
		}
		lateErr := ctx.Err()
		if lateErr == nil {
			lateErr = applyTail(lateOps, lateRanges)
		}
		runStats.LateCatchupDuration += time.Since(lateStarted)
		if lateErr != nil {
			cleanupNewPager()
			return lateErr
		}
		// Publication debt must be durable before its coordinator can be retired.
		// Drain outside writeMu so stable I/O is not charged to the writer pause;
		// the capability check below forces a recapture when the drain advances a
		// durable slot, and catches any writer that races between drain and cutover.
		publication := db.rootPublication
		if publication != nil && publication.coordinator != nil {
			if err := publication.coordinator.Drain(ctx); err != nil {
				cleanupNewPager()
				return publicRootPublicationErrorV1(err)
			}
		} else if recoverableRoots != nil {
			cleanupNewPager()
			return ErrRecoveryRequired
		}
		if hook := db.vacuumBeforeCutoverHook; hook != nil {
			hook(defers)
		}
		if err := ctx.Err(); err != nil {
			cleanupNewPager()
			return err
		}

		db.writeMu.Lock()
		cutoverLocked = true
		durablePublishLocked := false
		cutoverGateActive := false
		holdStarted := time.Now()
		cutoverStarted := holdStarted
		var writerHold time.Duration
		holdActive := true
		if hook := db.vacuumAfterCutoverLockHook; hook != nil {
			hook()
		}
		recordWriterHold := func() {
			if !holdActive {
				return
			}
			hold := time.Since(holdStarted)
			writerHold += hold
			if hold > runStats.MaxWriterPause {
				runStats.MaxWriterPause = hold
			}
			holdActive = false
		}
		unlockCutover := func(completed bool) {
			recordWriterHold()
			if cutoverGateActive {
				// A writer already waiting on writeMu when the gate opens remains
				// blocked continuously through final replacement sync, so report
				// the union rather than either overlapping hold in isolation.
				if blocked := time.Since(cutoverStarted); blocked > runStats.MaxWriterPause {
					runStats.MaxWriterPause = blocked
				}
			}
			if completed {
				runStats.CutoverDuration = writerHold
			}
			if durablePublishLocked {
				db.endVacuumCutoverGateLocked()
				cutoverGateActive = false
				durablePublishLocked = false
				db.durablePublishMu.Unlock()
			}
			cutoverLocked = false
			db.writeMu.Unlock()
		}

		// Join durable publication before stopping the recorder. Successful
		// old-generation writers capture their user-tree mutation while holding
		// this fence, so every visible commit is either in the drained tail or
		// starts after the replacement generation becomes visible.
		db.durablePublishMu.Lock()
		durablePublishLocked = true
		db.vacuum.Stop()
		finalOps, finalRanges := db.vacuum.DrainApplyPlan()
		tailMutations := len(finalOps) + len(finalRanges)
		runStats.UserTailMutations += uint64(tailMutations)
		runStats.UserTailPointMutations += uint64(len(finalOps))
		runStats.UserTailRangeMutations += uint64(len(finalRanges))
		if db.closing.Load() {
			unlockCutover(false)
			cleanupNewPager()
			return ErrClosed
		}
		currentToken, err := db.currentCollectionTokenLocked()
		if err != nil {
			unlockCutover(false)
			cleanupNewPager()
			return err
		}
		coherentDirty := currentToken.indexGenerationID != basis.token.indexGenerationID || currentToken.systemRootPageID != basis.token.systemRootPageID
		epochDirty := currentToken.publishEpoch != basis.token.publishEpoch
		capabilityDirty := false
		if recoverableRoots != nil {
			capabilityDirty = errors.Is(recoverableRoots.revalidateWithDurablePublishLockHeld(), ErrRecoverableRootSetStale)
		}
		olderSharedInvalid := olderReplacementSharedPending &&
			(userDeltaApplied || tailMutations > 0 || basis.snapshot == nil ||
				!vacuumOlderRecordMatchesVisible(olderReplacementSource, basis.snapshot.state) ||
				!vacuumOlderRecordMatchesVisible(olderReplacementSource, db.state.Load()))
		needsDeferredCutover := coherentDirty || epochDirty || capabilityDirty || olderSharedInvalid || tailMutations > vacuumCutoverMaxKeys
		if needsDeferredCutover {
			if defers >= vacuumCutoverMaxDefers {
				runStats.ConcurrentMutationAborts++
				unlockCutover(false)
				cleanupNewPager()
				return ErrVacuumConcurrentMutation
			}
			successor := db.AcquireSnapshot()
			if successor == nil {
				unlockCutover(false)
				cleanupNewPager()
				if db.closing.Load() {
					return ErrClosed
				}
				return errors.New("vacuum: missing successor snapshot")
			}
			successorToken, tokenErr := db.collectionTokenForSnapshot(successor)
			if tokenErr != nil {
				successorCloseErr := successor.Close()
				unlockCutover(false)
				cleanupNewPager()
				return errors.Join(tokenErr, successorCloseErr)
			}
			db.vacuum.Start()
			unlockCutover(false)
			// No live root refers to this unaccepted system tree. Recordings cover
			// both the original reservation and fallback allocator spills; do not
			// reset the reservation or free any collection/user-tree pages here.
			if err := freeVacuumRetired(newAlloc, systemPages.pages); err != nil {
				successorCloseErr := successor.Close()
				cleanupNewPager()
				return errors.Join(err, successorCloseErr)
			}
			defers++
			runStats.DeferredCutovers++
			if recoverableRoots != nil {
				if cleanupErr := recoverableRoots.ReleaseWithError(); cleanupErr != nil {
					cleanupNewPager()
					return errors.Join(cleanupErr, successor.Close())
				}
				captureStarted := time.Now()
				recoverableRoots, err = db.captureRecoverableRootSetWithMaintenanceLockHeld(ctx)
				runStats.RecoverableSetCaptureDuration += time.Since(captureStarted)
				runStats.RecoverableSetCaptureAttempts++
				runStats.RecoverableSetRecaptureAttempts++
				if err != nil {
					successorCloseErr := successor.Close()
					cleanupNewPager()
					return errors.Join(err, successorCloseErr)
				}
				runStats.RecoverableSetCaptures++
				runStats.RecoverableSetRecaptures++
				runStats.RecoverableRoots = uint64(len(recoverableRoots.Roots()))
				olderSlot := recoverableRoots.durable.slot ^ 1
				olderRecord := recoverableRoots.durable.slotRecord[olderSlot]
				if olderRecord.CommitSeq == 0 {
					successorCloseErr := successor.Close()
					cleanupNewPager()
					return errors.Join(errors.New("vacuum: recaptured replacement requires two recoverable durable slots"), successorCloseErr)
				}
				canShareOlder := replacementGen.primary == nil &&
					recoverableRoots.durable.primaryReadRoots[olderSlot] == 0 &&
					!userDeltaApplied && len(finalOps) == 0 && len(finalRanges) == 0 &&
					vacuumOlderRecordMatchesVisible(olderRecord, successor.state) &&
					vacuumOlderRecordMatchesStateToken(olderRecord, recoverableRoots.visible)
				if canShareOlder {
					if olderReplacement != nil {
						if err := sharedBase.release(newAlloc, olderReplacement.pages); err != nil {
							successorCloseErr := successor.Close()
							cleanupNewPager()
							return errors.Join(err, successorCloseErr)
						}
						if cleanupErr := db.releaseCapturedRootResources(olderReplacement.resources); cleanupErr != nil {
							cleanupNewPager()
							return errors.Join(cleanupErr, successor.Close())
						}
						olderReplacement = nil
					}
					olderReplacementSharedPending = true
					olderReplacementSource = olderRecord
				} else if olderReplacement == nil || olderRecord != olderReplacementSource {
					rebuilt, rebuildErr := buildOlderReplacement(olderRecord)
					if rebuildErr != nil {
						successorCloseErr := successor.Close()
						cleanupNewPager()
						return errors.Join(rebuildErr, successorCloseErr)
					}
					if olderReplacement != nil {
						if err := sharedBase.release(newAlloc, olderReplacement.pages); err != nil {
							resourceCloseErr := db.releaseCapturedRootResources(rebuilt.resources)
							successorCloseErr := successor.Close()
							cleanupNewPager()
							return errors.Join(err, resourceCloseErr, successorCloseErr)
						}
						if cleanupErr := db.releaseCapturedRootResources(olderReplacement.resources); cleanupErr != nil {
							resourceCloseErr := db.releaseCapturedRootResources(rebuilt.resources)
							cleanupNewPager()
							return errors.Join(cleanupErr, resourceCloseErr, successor.Close())
						}
					}
					olderReplacement = rebuilt
					olderReplacementSharedPending = false
					olderReplacementSource = olderRecord
				}
			}

			if err := applyTail(finalOps, finalRanges); err != nil {
				successorCloseErr := successor.Close()
				cleanupNewPager()
				return errors.Join(err, successorCloseErr)
			}
			recloneStarted := time.Now()
			nextBasis, dirtyDescriptors, err := vacuumBuildCollectionBasisWithOptions(ctx, basis, successor, successorToken, newAlloc, newPager, db.vacuumCollectionBuildOptions(), collectionVisit(vacuumCollectionCloneReclone))
			if err != nil {
				successorCloseErr := successor.Close()
				cleanupNewPager()
				return errors.Join(err, successorCloseErr)
			}
			runStats.CollectionBasisDuration += time.Since(recloneStarted)
			runStats.DirtyDescriptors += uint64(dirtyDescriptors)
			oldSnapshot := basis.snapshot
			basis.snapshot = nil
			basis = nextBasis
			if err := oldSnapshot.Close(); err != nil {
				cleanupNewPager()
				return err
			}
			if err := checkGrowth(); err != nil {
				cleanupNewPager()
				return err
			}
			continue
		}

		if err := applyTail(finalOps, finalRanges); err != nil {
			unlockCutover(false)
			cleanupNewPager()
			return err
		}

		// The coherent token is clean, so the pinned basis is the exact system
		// catalog accepted for cutover. No collection-root clone occurs below.
		oldGen := db.idx.Load()
		state := db.state.Load()
		if oldGen == nil || state == nil || oldGen != basis.snapshot.idx {
			unlockCutover(false)
			cleanupNewPager()
			return errors.New("vacuum: collection basis generation changed")
		}
		db.mu.RLock()
		baseMeta := db.meta
		db.mu.RUnlock()

		// Prepare new meta.
		nextMeta := baseMeta
		nextMeta.CommitSeq++
		nextMeta.UserRootPageID = newRoot
		nextMeta.SystemRootPageID = newSysRoot
		nextMeta.FreelistHeadID = newAlloc.Head()
		nextMeta.TotalPages = newPager.PageCount()

		leafPageLogSegmentsRegistered := true
		if db.indexOuterLeavesInValueLog && db.leafPageLog != nil {
			var err error
			leafPageLogSegmentsRegistered, err = db.registerLeafPageLogSegmentsForPublish()
			if err != nil {
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
		}
		var stagedLeafGenerationView *leafGenerationView
		leafGenerationChanged := false
		if db.indexOuterLeavesInValueLog && db.leafPageLog != nil {
			db.mu.RLock()
			stagedLeafManifest, changed, err := db.stagedLeafGenerationManifestWithPending(db.leafGenerationManifest, 0, nextMeta.CommitSeq)
			db.mu.RUnlock()
			if err != nil {
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
			if changed || systemLeavesAppended {
				stagedLeafGenerationView = db.leafGenerationViewForManifest(stagedLeafManifest)
				leafGenerationChanged = true
			}
		}

		// Seal durable-root publication while the replacement receives its
		// recovery-selectable metas. A retained/ambiguous live-index candidate
		// cannot be transferred across the namespace replacement.
		db.beginVacuumCutoverGateLocked()
		cutoverGateActive = true
		if recoverableRoots != nil {
			if err := recoverableRoots.revalidateWithDurablePublishLockHeld(); err != nil {
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
		}
		if db.stableIndexCaptures.Load() != allowedStableIndexCaptures || db.durableCandidateIndexCaptures.Load() != 0 {
			unlockCutover(false)
			cleanupNewPager()
			return rootpublication.ErrResourcePinned
		}
		if db.durableRoot.pending != nil || len(db.durableRoot.ambiguous) != 0 {
			unlockCutover(false)
			cleanupNewPager()
			return ErrRecoveryRequired
		}
		var (
			sourceResources     *rootpublication.StableResourceSet
			sourceIndex         *indexGen
			sourceIndexID       uint64
			sourceIndexIdentity rootpublication.StableIdentity
			sourceExact         bool
		)
		if recoverableRoots != nil {
			// The production path only reuses the visible-root closure after the
			// cutover fence revalidates the captured RecoverableRootSet against the
			// exact current state token and durable frontier. Any write that lands
			// after capture changes that visible root, makes the set stale, and
			// forces a deferred recapture before we can reach this point. Replay can
			// still create new physical outer-leaf bytes while reconstructing that
			// logical frontier, so the projection gate below forces an exact scan
			// whenever such a delta was applied.
			visibleRoot := RecoverableRoot{
				CommitSeq:         recoverableRoots.visible.CommitSeq,
				UserRootPageID:    recoverableRoots.visible.RootPageID,
				SystemRootPageID:  recoverableRoots.visible.SystemRootPageID,
				AppliedCommandLSN: recoverableRoots.visible.AppliedCommandLSN,
				MaxEntryRevision:  uint64(recoverableRoots.visible.MaxEntryRevision),
			}
			sourceResources, sourceIndexID, sourceIndexIdentity, sourceExact = recoverableRoots.resourcesForRootExact(visibleRoot)
			sourceIndex = recoverableRoots.idx
		} else {
			sourceResources = db.durableRoot.slotResources[db.durableRoot.slot]
		}
		durableCaptureStarted := time.Now()
		projectionBlockedReason := ""
		if rebuiltExternalClosureChanged {
			projectionBlockedReason = rebuiltDurableResourceFallbackOuterLeafDelta
		}
		durableResources, resourceWork, err := db.captureRebuiltIndexDurableResourcesProjectedWithFallbackV1(
			sourceResources, sourceExact, true, projectionBlockedReason, sourceIndex, sourceIndexID, sourceIndexIdentity, newPager, nextMeta,
		)
		runStats.DurableResourceCaptureDuration += time.Since(durableCaptureStarted)
		if err != nil {
			unlockCutover(false)
			cleanupNewPager()
			return err
		}
		runStats.DurableResourceCaptures++
		pendingDiagnosticResources = durableResources
		runStats.ExactCandidateScan = resourceWork.ExactCandidateScan
		if resourceWork.ExactCandidateScan {
			runStats.DurableResourceExactCandidateScans++
		}
		if resourceWork.Projected {
			runStats.DurableResourceProjections++
		} else {
			runStats.DurableResourceProjectionFallbacks++
			if resourceWork.ProjectionFallbackReason != "" {
				runStats.DurableResourceProjectionFallbackReason = resourceWork.ProjectionFallbackReason
			}
		}
		runStats.ReusedNonValueLogDescriptors += resourceWork.ReusedNonValueLogDescriptors
		runStats.UniqueExternalSegments += resourceWork.UniqueScannedExternalSegments
		// The gate keeps all ordinary writers outside the old-generation
		// mutation critical section while dependency, replacement-index, and
		// durable-meta sync run with no DB write lock held.
		recordWriterHold()
		cutoverLocked = false
		db.writeMu.Unlock()
		if olderReplacementSharedPending && olderReplacement == nil {
			var olderResources *rootpublication.StableResourceSet
			if durableResources != nil {
				var cloneErr error
				olderResources, cloneErr = rootpublication.CloneStableResourceSetExcludingKinds(durableResources)
				if cloneErr != nil {
					db.writeMu.Lock()
					cutoverLocked = true
					holdStarted = time.Now()
					holdActive = true
					unlockCutover(false)
					cleanupNewPager()
					return cloneErr
				}
			}
			olderReplacement = &rebuiltDurableRootV1{
				meta: page.MetaPageBody{
					CommitSeq:         olderReplacementSource.CommitSeq,
					UserRootPageID:    nextMeta.UserRootPageID,
					SystemRootPageID:  nextMeta.SystemRootPageID,
					TotalPages:        nextMeta.TotalPages,
					LastCommitHeight:  olderReplacementSource.LastCommitHeight,
					AppliedCommandLSN: olderReplacementSource.AppliedCommandLSN,
					MaxEntryRevision:  olderReplacementSource.MaxEntryRevision,
				},
				resources: olderResources,
				pages:     nil,
			}
			olderReplacementSharedPending = false
		}
		if leafGenerationChanged {
			var olderResources *rootpublication.StableResourceSet
			if olderReplacement != nil {
				olderResources = olderReplacement.resources
			}
			persistedManifest, preparedCurrent, preparedOlder, prepareErr := db.prepareDurableRootManifestResourcesV1(
				stagedLeafGenerationView.sourceManifest, durableResources, olderResources,
			)
			if prepareErr != nil {
				db.writeMu.Lock()
				cutoverLocked = true
				holdStarted = time.Now()
				holdActive = true
				unlockCutover(false)
				cleanupNewPager()
				return prepareErr
			}
			durableResources = preparedCurrent
			pendingDiagnosticResources = durableResources
			if olderReplacement != nil {
				olderReplacement.resources = preparedOlder
			}
			stagedLeafGenerationView = db.leafGenerationViewForManifest(persistedManifest)
		}
		if hook := db.vacuumPagerSyncHook; hook != nil {
			hook(vacuumPagerSyncFinal)
		}
		finalSyncStarted := time.Now()
		var finalSyncErr error
		var selected durableRootSelectionV1
		if replacementGen != nil && replacementGen.primary != nil {
			if olderReplacement == nil {
				finalSyncErr = errors.New("vacuum primary: two independent slots required")
			} else {
				var persistedPrimaryManifest *leafGenerationManifest
				selected, replacementPrimary, finalSyncErr = db.writeRebuiltPrimaryRootsV5(ctx, replacementGen, recoverableRoots, *olderReplacement, rebuiltDurableRootV1{meta: nextMeta, resources: durableResources}, newPath, &persistedPrimaryManifest, sharedBase)
				if persistedPrimaryManifest != nil {
					stagedLeafGenerationView = db.leafGenerationViewForManifest(persistedPrimaryManifest)
					leafGenerationChanged = true
				}
			}
		} else if olderReplacement != nil {
			var initialFree []uint64
			initialFree, finalSyncErr = drainVacuumLegacyFreelistPages(newAlloc, newPager.PageCount(), db.preferAppendAlloc)
			if finalSyncErr == nil {
				var reader tree.ValueLogReader
				if db.valueLogManager != nil {
					reader = db.valueLogManager
				}
				finalSyncErr = writeRebuiltDurableRootsV1WithFreeAndReader(db.dir, newPath, newPager, reader, []rebuiltDurableRootV1{
					*olderReplacement,
					{meta: nextMeta, resources: durableResources},
				}, initialFree)
			}
		} else {
			var initialFree []uint64
			initialFree, finalSyncErr = drainVacuumLegacyFreelistPages(newAlloc, newPager.PageCount(), db.preferAppendAlloc)
			if finalSyncErr == nil {
				finalSyncErr = writeRebuiltDurableRootV1WithFree(db.dir, newPath, newPager, nextMeta, durableResources, initialFree)
			}
		}
		runStats.FinalPagerSyncDuration += time.Since(finalSyncStarted)
		db.writeMu.Lock()
		cutoverLocked = true
		holdStarted = time.Now()
		holdActive = true
		if finalSyncErr != nil {
			unlockCutover(false)
			cleanupNewPager()
			return finalSyncErr
		}
		var selectionErr error
		if replacementGen.primary == nil {
			selected, selectionErr = selectDurableRootWithMetadataV1(newPager, newPager.PageCount(), db.valueLogIdentityPins.MetadataOwner(), db.validateDurableDependencyManifestV1, db.dependencyDirectoryValidatorV2(replacementGen))
		}
		if selectionErr != nil {
			unlockCutover(false)
			cleanupNewPager()
			return selectionErr
		}
		if err := newAlloc.EnableCOWV1(selected.Freelist, freelist.NewReservationLedger()); err != nil {
			var cleanupErr error
			for _, resources := range selected.SlotResources {
				cleanupErr = errors.Join(cleanupErr, db.releaseCapturedRootResources(resources))
			}
			unlockCutover(false)
			cleanupNewPager()
			return errors.Join(fmt.Errorf("vacuum: enable replacement COW freelist: %w", err), cleanupErr)
		}
		nextMeta.TotalPages = selected.Record.TotalPages
		nextMeta.UserRootPageID = selected.Record.UserRootPageID
		runStats.ReplacementPagerPages = selected.Record.TotalPages
		replacementSelection = &selected
		rebuiltRuntime := durableRootRuntimeFromSelectionV1(selected)
		rebuiltRuntime.primary = replacementPrimary
		replacementRuntime, err = newRootPublicationRuntimeV1(
			db,
			replacementGen,
			rebuiltRuntime,
			nextMeta,
		)
		if err != nil {
			unlockCutover(false)
			cleanupNewPager()
			return err
		}
		if hook := db.vacuumReplacementRuntimeHook; hook != nil {
			if err := hook(replacementRuntime); err != nil {
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
		}
		relocationFinish, err := db.prepareCollectionRelocation(basis.snapshot, newPager, basis.sourceToDest)
		if err != nil {
			unlockCutover(false)
			cleanupNewPager()
			return err
		}
		relocationCommitted := false
		defer func() {
			if !relocationCommitted {
				relocationFinish(false)
			}
		}()
		// A fallback directory scan can fail. Complete it before renaming index.db
		// so an error cannot leave the live generation backed by an unlinked file.
		if !leafPageLogSegmentsRegistered {
			if err := db.valueLogManager.Refresh(); err != nil {
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
		}

		swapPublishStarted := time.Now()
		if replacementGen.primary != nil && replacementGen.primary.CapsuleFormatV6() {
			// The staged DATA producer supplies the original admitted operation
			// parent. Keep it through COMMIT, canonical proof rebinding and deletion;
			// its final Close belongs to the SAME generation's physical completion.
			stagedToken, err := replacementGen.stablePagerNamespaceToken(db.dir, indexNewFileName, newPager)
			if stagedToken != nil {
				err = errors.Join(err, stagedToken.ReleaseWithError())
			}
			if err != nil {
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
			replacementGen.stableNamespaceMu.Lock()
			parent := replacementGen.stableNamespaceParent
			replacementGen.stableNamespaceMu.Unlock()
			decision, err := primaryJointDecisionForV6(parent, replacementGen, selected)
			if err == nil {
				err = ctx.Err()
			}
			if err == nil {
				jointCommitted, err = writePrimaryJointCommitV6(db.dir, parent, decision)
			}
			if err == nil {
				err = rollForwardPrimaryJointV6(ctx, db.dir, parent, decision)
			}
			if err == nil {
				err = replacementGen.rebindPrimaryJointNamespaceV6(db.dir)
			}
			if err == nil {
				err = deletePrimaryJointCommitV6(ctx, db.dir, parent)
			}
			if err != nil {
				if jointCommitted {
					db.publicationPoisoned.Store(true)
					// Exact unpublished generation remains owned by DB teardown;
					// file staging/decision are deliberately not cleaned.
					db.trackIndex(replacementGen)
					replacementGen.unpublishedPrimary = replacementPrimary
					replacementGen.unpublishedSelection = replacementSelection
					replacementPrimary = nil
					replacementSelection = nil
				}
				unlockCutover(false)
				cleanupNewPager()
				return errors.Join(err, func() error {
					if jointCommitted {
						return ErrRecoveryRequired
					}
					return nil
				}())
			}
		} else {
			if err := writePersistentFile(db.dir, readyPath, []byte("ready\n"), 0o644, durabilitycut.ResourceIndex); err != nil {
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
			if runtime.GOOS != "windows" {
				if err := syncNewFileNamespaceDirectory(db.dir, durabilitycut.ResourceIndex); err != nil {
					if errors.Is(err, ErrRecoveryRequired) {
						db.publicationPoisoned.Store(true)
					}
					unlockCutover(false)
					cleanupNewPager()
					return err
				}
			}

			// Swap index.db -> index.db.bak, index.db.new -> index.db.
			if err := removePersistentFileBestEffort(db.dir, bakPath, durabilitycut.ResourceIndex); err != nil {
				db.publicationPoisoned.Store(true)
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
			if renamed, err := renamePersistentFile(db.dir, indexPath, bakPath, durabilitycut.ResourceIndex); err != nil {
				if errors.Is(err, ErrRecoveryRequired) {
					db.publicationPoisoned.Store(true)
				}
				unlockCutover(false)
				if renamed && errors.Is(err, ErrRecoveryRequired) {
					closeNewPager()
					return err
				}
				cleanupNewPager()
				return err
			}
			if renamed, err := renamePersistentFile(db.dir, newPath, indexPath, durabilitycut.ResourceIndex); err != nil {
				if errors.Is(err, ErrRecoveryRequired) {
					db.publicationPoisoned.Store(true)
				}
				if !renamed {
					_, rollbackErr := renamePersistentFile(db.dir, bakPath, indexPath, durabilitycut.ResourceIndex)
					err = errors.Join(err, rollbackErr)
					if errors.Is(rollbackErr, ErrRecoveryRequired) {
						db.publicationPoisoned.Store(true)
					}
				}
				unlockCutover(false)
				if renamed && errors.Is(err, ErrRecoveryRequired) {
					closeNewPager()
					return err
				}
				cleanupNewPager()
				return err
			}

			if err := removePersistentFileBestEffort(db.dir, readyPath, durabilitycut.ResourceIndex); err != nil {
				db.publicationPoisoned.Store(true)
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
			if err := removePersistentFileBestEffort(db.dir, bakPath, durabilitycut.ResourceIndex); err != nil {
				db.publicationPoisoned.Store(true)
				unlockCutover(false)
				cleanupNewPager()
				return err
			}
			if runtime.GOOS != "windows" {
				if err := syncNewFileNamespaceDirectory(db.dir, durabilitycut.ResourceIndex); err != nil {
					if errors.Is(err, ErrRecoveryRequired) {
						db.publicationPoisoned.Store(true)
					}
					unlockCutover(false)
					cleanupNewPager()
					return err
				}
			}

		}

		// Ensure the new generation preserves leaf-page-in-value-log wiring for
		// subsequent writes.
		newZ.SetLeafPageReader(db.leafPageReader(db.valueLogManager))
		newZ.SetLeafPageLog(db.leafPageLog)
		newZ.SetOuterLeavesInValueLog(db.indexOuterLeavesInValueLog)
		if replacementGen.primary != nil {
			newZ.SetPrimaryDirectory(true)
			if replacementGen.primary.CapsuleFormatV6() {
				newZ.SetPrimaryConstructorV6(rootpublication.NewPrimaryConstructionTransactionV6)
			}
		}

		// Publish the new index generation (old readers keep oldGen pinned).
		newGen := replacementGen
		nextRefIncarnation, incarnationErr := captureValueLogRefIncarnation(newGen)
		if incarnationErr != nil {
			unlockCutover(false)
			cleanupNewPager()
			return incarnationErr
		}
		db.trackIndex(newGen)

		var oldState *DBState
		var valueLogRefTrackerErr error
		oldRootPublication := db.rootPublication
		previousDurableResources := db.durableRoot.slotResources
		previousPrimary := db.durableRoot.primary
		// Finish every old-view Set capture before replacing its publication
		// reference. Its eventual release may run outside this short gate.
		db.rootReuseMu.Lock()
		db.mu.Lock()
		oldState = db.state.Load()
		if oldGen.primary != nil && oldGen.primary != newGen.primary {
			// The replaced physical owner (including ghost cleanup) keeps its governor.
			oldGen.primary.MetadataOwner().Retire()
		}
		db.idx.Store(newGen)
		db.installDurableRootSelectionV1(*replacementSelection)
		db.durableRoot.primary = replacementPrimary
		replacementSelection = nil
		db.meta = nextMeta
		db.metaPageID = db.durableRoot.slot
		valueLogSet := db.valueLogManager.CurrentSetNoRefresh()
		leafGenerationView := oldState.LeafGenerations
		if leafGenerationChanged {
			leafGenerationView = stagedLeafGenerationView
			db.leafGenerationManifest = stagedLeafGenerationView.sourceManifest
		}
		newState := &DBState{
			primaryRoot:                db.primaryCurrentRootV5(),
			CommitSeq:                  nextMeta.CommitSeq,
			RootPageID:                 nextMeta.UserRootPageID,
			SystemRootPageID:           nextMeta.SystemRootPageID,
			AppliedCommandLSN:          nextMeta.AppliedCommandLSN,
			MaxEntryRevision:           page.EntryRevision(nextMeta.MaxEntryRevision),
			ValueLogSet:                valueLogSet,
			LeafGenerations:            leafGenerationView,
			LeafGenerationStateVersion: oldState.LeafGenerationStateVersion,
		}
		if leafGenerationChanged {
			db.leafGenerationStateVersion++
			newState.LeafGenerationStateVersion = db.leafGenerationStateVersion
		}
		db.state.Store(newState)
		// Vacuum rewrites physical index pages without changing logical value-log
		// references, so advance the exact tracker with an empty delta.
		if err := db.valueLogRefTracker.advanceIncarnation(newState.CommitSeq, oldGen.id, nextRefIncarnation); err != nil {
			db.valueLogRefTracker.invalidate()
			valueLogRefTrackerErr = err
		}
		db.publishSnapshotView(newGen, newState, db.valueLogManager, nil)
		db.rootPublication = replacementRuntime
		replacementRuntime = nil
		replacementPrimary = nil
		db.mu.Unlock()
		db.rootReuseMu.Unlock()
		db.clearLeafGenerationReachabilityCaches()

		relocationFinish(true)
		relocationCommitted = true
		unlockCutover(true)
		publicationCompleted = true
		runStats.SwapPublishDuration += time.Since(swapPublishStarted)
		if hook := db.vacuumAfterSwapPublishHook; hook != nil {
			hook(*runStats)
		}
		descriptors, bytes := vacuumDurableResourceSummary(pendingDiagnosticResources)
		runStats.DurableResourceDescriptors += descriptors
		runStats.DurableResourceBytes += bytes
		retErr = errors.Join(retErr, db.releaseCapturedRootResources(pendingDiagnosticResources))
		pendingDiagnosticResources = nil
		if valueLogRefTrackerErr != nil {
			db.reportError(valueLogRefTrackerErr)
		}
		for _, resources := range previousDurableResources {
			retErr = errors.Join(retErr, db.releaseCapturedRootResources(resources))
		}
		if previousPrimary != nil {
			previousPrimary.current = nil
			if oldState != nil {
				previousPrimary.current = oldState.primaryRoot
			}
			if cleanupErr := db.releaseOriginalPrimaryRuntimeV5(oldGen.primary, previousPrimary); cleanupErr != nil {
				db.publicationPoisoned.Store(true)
				retErr = errors.Join(retErr, ErrRecoveryRequired, cleanupErr)
			}
		}
		if oldRootPublication != nil {
			// RecoverableRootSet still pins the old physical closure while the
			// stopped coordinator transfers its final recovery ownership.
			handoff, handoffErr := stopRootPublicationRuntimeV1(oldRootPublication)
			if hook := db.vacuumOldRootPublicationStopHook; hook != nil {
				handoffErr = errors.Join(handoffErr, hook())
			}
			handoffErr = errors.Join(handoffErr, oldRootPublication.release())
			if handoffErr != nil {
				db.publicationPoisoned.Store(true)
				cleanupErr := handoff.ReleaseWithError()
				db.retainOriginalCleanupError(cleanupErr)
				retErr = errors.Join(retErr, ErrRecoveryRequired, handoffErr, cleanupErr)
			} else if err := handoff.ReleaseWithError(); err != nil {
				db.retainOriginalCleanupError(err)
				db.publicationPoisoned.Store(true)
				retErr = errors.Join(retErr, ErrRecoveryRequired, err)
			}
		}

		if oldState != nil {
			retErr = errors.Join(retErr, db.valueLogManager.Release(oldState.ValueLogSet))
		}
		if db.leafPageLog != nil {
			db.commitMu.Lock()
			currentCommitSeq := db.meta.CommitSeq
			err := db.noteLeafGenerationPendingFileIDs(0, currentCommitSeq)
			db.commitMu.Unlock()
			if err != nil {
				db.reportError(err)
			}
		}

		// Drop the basis pin and DB-held reference to the previous generation
		// outside the writer pause; closing the old mmap can be expensive.
		if basis.snapshot != nil {
			if err := basis.snapshot.Close(); err != nil {
				db.retainOriginalCleanupError(err)
				retErr = errors.Join(retErr, err)
			}
			basis.snapshot = nil
		}
		db.releaseIndex(oldGen)
		if retErr != nil {
			db.publicationPoisoned.Store(true)
			return errors.Join(ErrRecoveryRequired, retErr)
		}
		return nil
	}
}

type rebuiltRecoverableRootWorkV1 struct {
	SystemLeavesAppended          bool
	CaptureDuration               time.Duration
	Descriptors                   uint64
	Bytes                         uint64
	ExactCandidateScans           uint64
	Projections                   uint64
	ProjectionFallbacks           uint64
	ProjectionFallbackReason      string
	ReusedNonValueLogDescriptors  uint64
	UniqueScannedExternalSegments uint64
}

func (db *DB) rebuildRecoverableRootV1(ctx context.Context, roots *RecoverableRootSet, root RecoverableRoot, newPager *pager.Pager, alloc vacuumCollectionAllocator) (rebuiltDurableRootV1, rebuiltRecoverableRootWorkV1, error) {
	return db.rebuildRecoverableRootWithPublicationLockV1(ctx, roots, root, newPager, alloc, false)
}

func (db *DB) rebuildRecoverableRootWithPublicationLockV1(ctx context.Context, roots *RecoverableRootSet, root RecoverableRoot, newPager *pager.Pager, alloc vacuumCollectionAllocator, durablePublishLockHeld bool, sharedBases ...*vacuumSharedBase) (rebuilt rebuiltDurableRootV1, work rebuiltRecoverableRootWorkV1, err error) {
	if roots == nil || newPager == nil || alloc == nil {
		return rebuiltDurableRootV1{}, work, errors.New("vacuum: missing recoverable-root rebuild input")
	}
	var snapshot *Snapshot
	if durablePublishLockHeld {
		snapshot = roots.acquireSnapshotForRootWithDurablePublishLockHeld(root)
	} else {
		snapshot = roots.AcquireSnapshotForRoot(root)
	}
	if snapshot == nil || snapshot.idx == nil || snapshot.idx.pager == nil || snapshot.state == nil {
		var closeErr error
		if snapshot != nil {
			closeErr = snapshot.Close()
		}
		return rebuiltDurableRootV1{}, work, errors.Join(ErrRecoverableRootSetStale, closeErr)
	}
	defer func() {
		if closeErr := snapshot.Close(); closeErr != nil {
			resourceCloseErr := db.releaseCapturedRootResources(rebuilt.resources)
			rebuilt = rebuiltDurableRootV1{}
			err = errors.Join(err, closeErr, resourceCloseErr)
		}
	}()

	effectiveInternalBaseDelta := db.indexInternalBaseDelta && !db.indexOuterLeavesInValueLog
	var (
		userRoot uint64
	)
	userLeavesAppended := false
	var sharedBase *vacuumSharedBase
	if len(sharedBases) != 0 {
		sharedBase = sharedBases[0]
	}
	var sharedHandled bool
	userRoot, sharedHandled, userLeavesAppended, err = sharedBase.build(db, snapshot, root.UserRootPageID, alloc)
	if err != nil {
		return rebuiltDurableRootV1{}, work, err
	}
	if sharedHandled {
		// Reuse only construction-local DATA, never a component in the old arena.
	} else if db.indexOuterLeavesInValueLog && !primaryarena.IsPage(root.UserRootPageID) {
		rootData, readErr := snapshot.idx.pager.Get(root.UserRootPageID)
		if readErr != nil {
			return rebuiltDurableRootV1{}, work, readErr
		}
		if node.NewNode(rootData).Type() == page.PageTypeLeaf {
			userRoot, err = vacuumClonePagerTreeWithLeafRefs(snapshot.idx.pager, root.UserRootPageID, alloc, newPager, effectiveInternalBaseDelta)
		} else {
			userRoot, err = vacuumBuildInternalTreeFromLeafRefs(snapshot.idx.pager, root.UserRootPageID, newPager, alloc, effectiveInternalBaseDelta)
		}
	} else {
		iter := snapshot.tree.IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
		var leafLog bulk.LeafPageAppender
		if db.indexOuterLeavesInValueLog {
			if db.leafPageLog == nil {
				return rebuiltDurableRootV1{}, work, errors.New("vacuum: leaf page log not configured")
			}
			leafLog = db.leafPageLog
		}
		userRoot, err = bulk.BuildWithOptions(iter, alloc, newPager, bulk.BuildOptions{
			LeafPrefixCompression:     db.leafPrefixCompression,
			LeafColumnar:              db.indexColumnarLeaves,
			PackedValuePtr:            db.indexPackedValuePtr,
			InternalBaseDelta:         db.indexInternalBaseDelta && !db.indexOuterLeavesInValueLog,
			InternalPrefixCompression: db.indexInternalPrefixCompression,
			InternalCompactChildRefs:  db.indexInternalCompactChildRefs,
			ShortestSeparators:        db.indexShortestSeparators,
			LeafPageLog:               leafLog,
		})
		err = errors.Join(err, iter.Close())
		if err == nil && leafLog != nil {
			err = db.vacuumFinishOuterLeafBuild(newPager, userRoot)
			userLeavesAppended = err == nil
		}
	}
	if err != nil {
		return rebuiltDurableRootV1{}, work, err
	}
	token, err := db.collectionTokenForSnapshot(snapshot)
	if err != nil {
		return rebuiltDurableRootV1{}, work, err
	}
	basis, _, err := vacuumBuildCollectionBasisWithOptions(ctx, nil, snapshot, token, alloc, newPager, db.vacuumCollectionBuildOptions(), nil)
	if err != nil {
		return rebuiltDurableRootV1{}, work, err
	}
	replacements, err := basis.replacements()
	if err != nil {
		return rebuiltDurableRootV1{}, work, err
	}
	var systemRoot uint64
	var systemLeafAppended bool
	if db.indexOuterLeavesInValueLog && len(replacements) == 0 {
		systemRoot, err = vacuumClonePagerTreeWithLeafRefs(snapshot.idx.pager, root.SystemRootPageID, alloc, newPager, effectiveInternalBaseDelta)
	} else {
		systemRoot, systemLeafAppended, err = db.vacuumBuildSystemRoot(snapshot.idx.pager, &snapshot.reader, root.SystemRootPageID, alloc, newPager, bulk.BuildOptions{
			LeafPrefixCompression:     db.leafPrefixCompression,
			LeafColumnar:              db.indexColumnarLeaves,
			PackedValuePtr:            db.indexPackedValuePtr,
			InternalBaseDelta:         effectiveInternalBaseDelta,
			InternalPrefixCompression: db.indexInternalPrefixCompression,
			InternalCompactChildRefs:  db.indexInternalCompactChildRefs,
			ShortestSeparators:        db.indexShortestSeparators,
		}, replacements)
	}
	if err != nil {
		return rebuiltDurableRootV1{}, work, err
	}
	meta := page.MetaPageBody{
		CommitSeq: root.CommitSeq, UserRootPageID: userRoot, SystemRootPageID: systemRoot,
		TotalPages: newPager.PageCount(), AppliedCommandLSN: root.AppliedCommandLSN,
		MaxEntryRevision: root.MaxEntryRevision,
	}
	captureStarted := time.Now()
	if err := ctx.Err(); err != nil {
		return rebuiltDurableRootV1{}, work, err
	}
	work.SystemLeavesAppended = systemLeafAppended || userLeavesAppended
	sourceResources, sourceIndexID, sourceIndexIdentity, sourceExact := roots.resourcesForRootExact(root)
	projectionBlockedReason := ""
	if systemLeafAppended || userLeavesAppended {
		projectionBlockedReason = rebuiltDurableResourceFallbackOuterLeafDelta
	}
	resources, resourceWork, err := db.captureRebuiltIndexDurableResourcesProjectedWithFallbackV1(
		sourceResources, sourceExact, false, projectionBlockedReason, snapshot.idx, sourceIndexID, sourceIndexIdentity, newPager, meta,
	)
	if err == nil {
		err = ctx.Err()
	}
	work.CaptureDuration = time.Since(captureStarted)
	if err != nil {
		return rebuiltDurableRootV1{}, work, errors.Join(err, db.releaseCapturedRootResources(resources))
	}
	work.Descriptors, work.Bytes = vacuumDurableResourceSummary(resources)
	if resourceWork.ExactCandidateScan {
		work.ExactCandidateScans = 1
	}
	if resourceWork.Projected {
		work.Projections = 1
	} else {
		work.ProjectionFallbacks = 1
		work.ProjectionFallbackReason = resourceWork.ProjectionFallbackReason
	}
	work.ReusedNonValueLogDescriptors = resourceWork.ReusedNonValueLogDescriptors
	work.UniqueScannedExternalSegments = resourceWork.UniqueScannedExternalSegments
	return rebuiltDurableRootV1{meta: meta, resources: resources}, work, nil
}

func vacuumOlderRecordMatchesStateToken(older rootpublication.DurableRootRecordV1, visible StateToken) bool {
	if older.CommitSeq == 0 {
		return false
	}
	return older.UserRootPageID == visible.RootPageID &&
		older.SystemRootPageID == visible.SystemRootPageID &&
		older.AppliedCommandLSN == visible.AppliedCommandLSN &&
		older.MaxEntryRevision == uint64(visible.MaxEntryRevision)
}

func vacuumOlderRecordMatchesVisible(older rootpublication.DurableRootRecordV1, visible *DBState) bool {
	if visible == nil || older.CommitSeq == 0 {
		return false
	}
	return older.UserRootPageID == visible.RootPageID &&
		older.SystemRootPageID == visible.SystemRootPageID &&
		older.AppliedCommandLSN == visible.AppliedCommandLSN &&
		older.MaxEntryRevision == uint64(visible.MaxEntryRevision)
}

func drainVacuumLegacyFreelistPages(alloc *freelist.Allocator, pageCount uint64, restorePreferAppend bool) ([]uint64, error) {
	if alloc == nil || alloc.Head() == 0 {
		return nil, nil
	}
	alloc.SetPreferAppend(false)
	defer alloc.SetPreferAppend(restorePreferAppend)
	var free []uint64
	for alloc.Head() != 0 {
		id, err := alloc.Alloc(0)
		if err != nil {
			return nil, fmt.Errorf("vacuum: drain private freelist: %w", err)
		}
		if id >= 2 && id < pageCount {
			free = append(free, id)
		}
	}
	return free, nil
}

func (db *DB) vacuumCollectionBuildOptions() bulk.BuildOptions {
	if db == nil {
		return bulk.BuildOptions{}
	}
	return bulk.BuildOptions{
		LeafPrefixCompression:     db.leafPrefixCompression,
		LeafColumnar:              db.indexColumnarLeaves,
		PackedValuePtr:            db.indexPackedValuePtr,
		InternalBaseDelta:         db.indexInternalBaseDelta && !db.indexOuterLeavesInValueLog,
		InternalPrefixCompression: db.indexInternalPrefixCompression,
		InternalCompactChildRefs:  db.indexInternalCompactChildRefs,
		ShortestSeparators:        db.indexShortestSeparators,
	}
}

func (db *DB) collectionTokenForSnapshot(snap *Snapshot) (collectionToken, error) {
	if db == nil || snap == nil || snap.idx == nil || snap.state == nil {
		return collectionToken{}, errors.New("vacuum: missing coherent collection snapshot")
	}
	return collectionToken{
		indexGenerationID: snap.idx.id,
		systemRootPageID:  snap.state.SystemRootPageID,
		commitSeq:         snap.state.CommitSeq,
		publishEpoch:      snap.systemRootPublishEpoch,
	}, nil
}

// currentCollectionTokenLocked must be called while writeMu is held. All root
// publication paths take writeMu, so idx/state form one coherent token here.
func (db *DB) currentCollectionTokenLocked() (collectionToken, error) {
	if db == nil {
		return collectionToken{}, ErrClosed
	}
	view := db.snapshotViewRO.Load()
	if view == nil || view.idx == nil || view.state == nil {
		return collectionToken{}, errors.New("vacuum: missing current coherent collection state")
	}
	return collectionToken{
		indexGenerationID: view.idx.id,
		systemRootPageID:  view.state.SystemRootPageID,
		commitSeq:         view.state.CommitSeq,
		publishEpoch:      view.systemRootPublishEpoch,
	}, nil
}

type vacuumRangeDeltaApplier func(root uint64, b *batch.Batch) (newRoot uint64, retired []uint64, err error)

func applyVacuumRangeDeltaBatches(root uint64, ranges []batch.DeleteRange, retired []uint64, reader batch.ValueReader, apply vacuumRangeDeltaApplier) (uint64, []uint64, error) {
	if len(ranges) == 0 {
		return root, retired, nil
	}
	if apply == nil {
		return 0, nil, errors.New("vacuum: missing range delta applier")
	}
	for start := 0; start < len(ranges); start += vacuumDeltaBatchSize {
		end := start + vacuumDeltaBatchSize
		if end > len(ranges) {
			end = len(ranges)
		}
		b := batch.New(reader, vacuumInlineThresholdMax)
		for _, r := range ranges[start:end] {
			if err := b.DeleteRange(r.Start, r.End); err != nil {
				_ = b.Close()
				return 0, nil, err
			}
		}
		if b.Len() == 0 {
			_ = b.Close()
			continue
		}
		newRoot, newRetired, err := apply(root, b)
		_ = b.Close()
		if err != nil {
			return 0, nil, err
		}
		root = newRoot
		if len(newRetired) > 0 {
			retired = append(retired, newRetired...)
		}
	}
	return root, retired, nil
}

func (db *DB) applyVacuumDelta(root uint64, opsMap map[string]batch.Entry, ranges []batch.DeleteRange, z *zipper.Zipper, retired []uint64) (uint64, []uint64, error) {
	if len(opsMap) == 0 && len(ranges) == 0 {
		return root, retired, nil
	}

	var err error
	root, retired, err = applyVacuumRangeDeltaBatches(root, ranges, retired, db.valueLogManager, func(root uint64, b *batch.Batch) (uint64, []uint64, error) {
		newRoot, newRetired, _, err := z.Apply(root, b)
		return newRoot, newRetired, err
	})
	if err != nil {
		return 0, nil, err
	}

	keys := make([]string, 0, len(opsMap))
	for k := range opsMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	ops := make([]batch.Entry, 0, vacuumDeltaBatchSize)
	applyOps := func() error {
		if len(ops) == 0 {
			return nil
		}
		b := batch.New(db.valueLogManager, vacuumInlineThresholdMax)
		defer func() { _ = b.Close() }()
		if err := b.SetOps(ops); err != nil {
			return err
		}
		newRoot, newRetired, _, err := z.Apply(root, b)
		if err != nil {
			return err
		}
		root = newRoot
		if len(newRetired) > 0 {
			retired = append(retired, newRetired...)
		}
		ops = ops[:0]
		return nil
	}

	for _, key := range keys {
		entry := opsMap[key]
		if len(entry.Key) == 0 {
			entry.Key = []byte(key)
		}
		ops = append(ops, entry)

		if len(ops) >= vacuumDeltaBatchSize {
			if err := applyOps(); err != nil {
				return 0, nil, err
			}
		}
	}

	if err := applyOps(); err != nil {
		return 0, nil, err
	}

	return root, retired, nil
}

type vacuumCloneCtx struct {
	oldPager          *pager.Pager
	newPager          *pager.Pager
	internalBaseDelta bool
	visitSourcePage   func(uint64)
	alloc             interface {
		Alloc(hint uint64) (uint64, error)
	}
	remap      map[uint64]uint64
	splitRemap map[uint64][]internalRewriteEntry
}

func vacuumCountPagerTreePages(p *pager.Pager, rootID uint64) (uint64, error) {
	if p == nil {
		return 0, errors.New("vacuum: missing pager")
	}
	if rootID == 0 {
		return 0, errors.New("vacuum: missing root id")
	}
	seen := make(map[uint64]struct{})
	var walk func(uint64) error
	walk = func(id uint64) error {
		if _, ok := seen[id]; ok {
			return nil
		}
		seen[id] = struct{}{}
		data, err := p.Get(id)
		if err != nil {
			return err
		}
		n := node.NewNode(data)
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			directory, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				return err
			}
			base, _ := directory.Base()
			baseImage, err := p.Get(base.Ref.Page)
			if err != nil {
				return err
			}
			if !node.VerifyPrimaryOperand(base, baseImage) {
				return node.ErrPrimaryDirectory
			}
			if err = walk(base.Ref.Page); err != nil {
				return err
			}
			for i := 0; i < directory.Count(); i++ {
				entry, _ := directory.Entry(i)
				if entry.InlineAbsence() {
					continue
				}
				if entry.Operand.Ref.Kind != page.ChildRefPage {
					return node.ErrPrimaryDirectory
				}
				image, err := p.Get(entry.Operand.Ref.Page)
				if err != nil {
					return err
				}
				if err = node.ValidatePrimaryComponent(entry, image); err != nil {
					return err
				}
				if err = walk(entry.Operand.Ref.Page); err != nil {
					return err
				}
			}
			return nil
		case page.PageTypeLeaf:
			return nil
		case page.PageTypeInternal:
			for i := uint16(0); i < n.Count(); i++ {
				_, childRef, err := n.GetInternalEntryRefView(i)
				if err != nil {
					return err
				}
				switch childRef.Kind {
				case page.ChildRefPage:
					if err := walk(childRef.Page); err != nil {
						return err
					}
				case page.ChildRefLeafLog:
					// The leaf page is persistent value-log data, not a pager page.
				default:
					return fmt.Errorf("vacuum: unexpected child ref kind %d at page %d", childRef.Kind, id)
				}
			}
			return nil
		default:
			return fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), id)
		}
	}
	if err := walk(rootID); err != nil {
		return 0, err
	}
	return uint64(len(seen)), nil
}

type vacuumLeafChild struct {
	key      []byte
	childRef page.ChildRef
}

type vacuumInternalTreeLevelBuilder struct {
	builder  *node.Builder
	startKey []byte
}

type vacuumInternalTreeBuilder struct {
	p     *pager.Pager
	alloc interface {
		Alloc(hint uint64) (uint64, error)
	}
	internalBaseDelta         bool
	internalPrefixCompression bool
	internalCompactChildRefs  bool
	levels                    []*vacuumInternalTreeLevelBuilder
	children                  int
}

func newVacuumInternalTreeBuilder(p *pager.Pager, alloc interface {
	Alloc(hint uint64) (uint64, error)
}, internalBaseDelta bool) (*vacuumInternalTreeBuilder, error) {
	return newVacuumInternalTreeBuilderWithOptions(p, alloc, internalBaseDelta, false, false)
}

func newVacuumInternalTreeBuilderWithOptions(p *pager.Pager, alloc interface {
	Alloc(hint uint64) (uint64, error)
}, internalBaseDelta, internalPrefixCompression, internalCompactChildRefs bool) (*vacuumInternalTreeBuilder, error) {
	if p == nil || alloc == nil {
		return nil, errors.New("vacuum: missing pager/allocator")
	}
	b := &vacuumInternalTreeBuilder{
		p:                         p,
		alloc:                     alloc,
		internalBaseDelta:         internalBaseDelta,
		internalPrefixCompression: internalPrefixCompression,
		internalCompactChildRefs:  internalCompactChildRefs,
	}
	if err := b.ensureLevel(0); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *vacuumInternalTreeBuilder) newNodeBuilder() (*node.Builder, error) {
	buf := make([]byte, page.PageSize)
	var nb *node.Builder
	if b.internalPrefixCompression || b.internalBaseDelta {
		nb = node.NewBuilderWithOptions(buf, page.PageTypeInternal, node.BuilderOptions{
			InternalBaseDelta:         b.internalBaseDelta && !b.internalPrefixCompression,
			InternalPrefixCompression: b.internalPrefixCompression,
			InternalCompactChildRefs:  b.internalCompactChildRefs,
		})
	} else {
		nb = node.NewBuilder(buf, page.PageTypeInternal)
	}
	pid, err := b.alloc.Alloc(0)
	if err != nil {
		return nil, err
	}
	nb.SetPageID(pid)
	return nb, nil
}

func (b *vacuumInternalTreeBuilder) ensureLevel(lvl int) error {
	for len(b.levels) <= lvl {
		nb, err := b.newNodeBuilder()
		if err != nil {
			return err
		}
		b.levels = append(b.levels, &vacuumInternalTreeLevelBuilder{builder: nb})
	}
	return nil
}

func (b *vacuumInternalTreeBuilder) addParentChild(lvl int, key []byte, childID uint64) error {
	if err := b.ensureLevel(lvl + 1); err != nil {
		return err
	}
	parent := b.levels[lvl+1]
	// An empty first separator clones to nil, so node occupancy determines
	// whether startKey has already been captured.
	if parent.builder.Count() == 0 {
		parent.startKey = append([]byte(nil), key...)
	}
	err := parent.builder.AddInternalChild(key, childID)
	if err == node.ErrNodeFull {
		if err := b.flush(lvl + 1); err != nil {
			return err
		}
		parent = b.levels[lvl+1]
		if parent.builder.Count() == 0 {
			parent.startKey = append([]byte(nil), key...)
		}
		err = parent.builder.AddInternalChild(key, childID)
	}
	return err
}

func (b *vacuumInternalTreeBuilder) flush(lvl int) error {
	lb := b.levels[lvl]
	if lb.builder.Count() == 0 {
		return nil
	}
	n := lb.builder.Finish()
	childID := lb.builder.PageID()
	if err := b.p.Write(childID, n.Data()); err != nil {
		return err
	}

	key := lb.startKey
	if key == nil {
		key = []byte{}
	}
	if err := b.addParentChild(lvl, key, childID); err != nil {
		return err
	}

	nb, err := b.newNodeBuilder()
	if err != nil {
		return err
	}
	lb.builder = nb
	lb.startKey = nil
	return nil
}

func (b *vacuumInternalTreeBuilder) append(key []byte, childRef page.ChildRef) error {
	lb := b.levels[0]
	if lb.builder.Count() == 0 {
		lb.startKey = append([]byte(nil), key...)
	}
	err := lb.builder.AddInternalChildRef(key, childRef)
	if err == node.ErrNodeFull {
		if err := b.flush(0); err != nil {
			return err
		}
		lb = b.levels[0]
		if lb.builder.Count() == 0 {
			lb.startKey = append([]byte(nil), key...)
		}
		err = lb.builder.AddInternalChildRef(key, childRef)
	}
	if err != nil {
		return err
	}
	b.children++
	return nil
}

func (b *vacuumInternalTreeBuilder) finish() (uint64, error) {
	if b.children == 0 {
		return 0, errors.New("vacuum: missing children")
	}

	currID := uint64(0)
	var root *node.Node
	for i := 0; i < len(b.levels); i++ {
		lb := b.levels[i]
		if lb.builder.Count() == 0 {
			continue
		}
		n := lb.builder.Finish()
		childID := lb.builder.PageID()
		if err := b.p.Write(childID, n.Data()); err != nil {
			return 0, err
		}
		currID = childID
		root = n

		if i < len(b.levels)-1 {
			key := lb.startKey
			if key == nil {
				key = []byte{}
			}
			if err := b.addParentChild(i, key, currID); err != nil {
				return 0, err
			}
		}
	}
	if currID == 0 {
		return 0, errors.New("vacuum: missing children")
	}

	if len(b.levels) > 1 && root != nil && root.Count() == 1 {
		childRef, err := root.GetInternalChildRef(0)
		if err == nil && childRef.Kind == page.ChildRefPage {
			return childRef.Page, nil
		}
	}

	return currID, nil
}

func vacuumBuildInternalTreeFromLeafRefs(src *pager.Pager, rootID uint64, dst *pager.Pager, alloc interface {
	Alloc(hint uint64) (uint64, error)
}, internalBaseDelta bool) (uint64, error) {
	return vacuumBuildInternalTreeFromLeafRefsWithObserver(src, rootID, dst, alloc, internalBaseDelta, nil)
}

func vacuumBuildInternalTreeFromLeafRefsWithObserver(src *pager.Pager, rootID uint64, dst *pager.Pager, alloc interface {
	Alloc(hint uint64) (uint64, error)
}, internalBaseDelta bool, visitSourcePage func(uint64)) (uint64, error) {
	if src == nil {
		return 0, errors.New("vacuum: missing pager")
	}
	if rootID == 0 {
		return 0, errors.New("vacuum: missing root id")
	}
	prefixComp := false
	compactCR := false
	if rootData, rerr := src.Get(rootID); rerr == nil {
		rn := node.NewNode(rootData)
		if rn.Type() == page.PageTypeInternal && rn.InternalPrefixCompressedEnabled() {
			prefixComp = true
			compactCR = rn.InternalCompactChildRefsEnabled()
		}
	}
	builder, err := newVacuumInternalTreeBuilderWithOptions(dst, alloc, internalBaseDelta, prefixComp, compactCR)
	if err != nil {
		return 0, err
	}
	var walk func(uint64) error
	walk = func(id uint64) error {
		if visitSourcePage != nil {
			visitSourcePage(id)
		}
		data, err := src.Get(id)
		if err != nil {
			return err
		}
		n := node.NewNode(data)
		switch n.Type() {
		case page.PageTypeInternal:
			count := n.Count()
			for i := uint16(0); i < count; i++ {
				keyView, childRef, err := n.GetInternalEntryRefView(i)
				if err != nil {
					return err
				}
				switch childRef.Kind {
				case page.ChildRefLeafLog:
					if err := builder.append(keyView, childRef); err != nil {
						return err
					}
				case page.ChildRefPage:
					if err := walk(childRef.Page); err != nil {
						return err
					}
				default:
					return fmt.Errorf("vacuum: unexpected child ref kind %d at page %d", childRef.Kind, id)
				}
			}
			return nil
		case page.PageTypeLeaf:
			return fmt.Errorf("vacuum: unexpected pager-backed leaf page %d while collecting leafrefs", id)
		default:
			return fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), id)
		}
	}
	if err := walk(rootID); err != nil {
		return 0, err
	}
	return builder.finish()
}

func vacuumTreeAllLeafRefsIfComplete(p *pager.Pager, rootID uint64) (bool, error) {
	return vacuumTreeAllLeafRefsIfCompleteWithObserver(p, rootID, nil)
}

func vacuumTreeAllLeafRefsIfCompleteWithObserver(p *pager.Pager, rootID uint64, visitSourcePage func(uint64)) (bool, error) {
	if p == nil {
		return false, errors.New("vacuum: missing pager")
	}
	if rootID == 0 {
		return false, errors.New("vacuum: missing root id")
	}

	leafRefs := 0
	var walk func(uint64) (bool, error)
	walk = func(id uint64) (bool, error) {
		if visitSourcePage != nil {
			visitSourcePage(id)
		}
		data, err := p.Get(id)
		if err != nil {
			return false, err
		}
		n := node.NewNode(data)
		switch n.Type() {
		case page.PageTypeInternal:
			count := n.Count()
			for i := uint16(0); i < count; i++ {
				_, childRef, err := n.GetInternalEntryRefView(i)
				if err != nil {
					return false, err
				}
				if childRef.Kind == page.ChildRefLeafLog {
					leafRefs++
					continue
				}
				if childRef.Kind != page.ChildRefPage {
					return false, fmt.Errorf("vacuum: unexpected child ref kind %d at page %d", childRef.Kind, id)
				}
				allLeafRefs, err := walk(childRef.Page)
				if err != nil || !allLeafRefs {
					return allLeafRefs, err
				}
			}
			return true, nil
		case page.PageTypePrimaryDirectory:
			if _, err := node.DecodePrimaryDirectory(data); err != nil {
				return false, err
			}
			return false, nil
		case page.PageTypeLeaf:
			return false, nil
		default:
			return false, fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), id)
		}
	}
	allLeafRefs, err := walk(rootID)
	if err != nil || !allLeafRefs || leafRefs == 0 {
		return false, err
	}
	return true, nil
}

func vacuumClonePagerTreeWithLeafRefs(oldPager *pager.Pager, rootID uint64, alloc interface {
	Alloc(hint uint64) (uint64, error)
}, newPager *pager.Pager, internalBaseDelta bool) (uint64, error) {
	return vacuumClonePagerTreeWithLeafRefsWithObserver(oldPager, rootID, alloc, newPager, internalBaseDelta, nil)
}

func vacuumClonePagerTreeWithLeafRefsWithObserver(oldPager *pager.Pager, rootID uint64, alloc interface {
	Alloc(hint uint64) (uint64, error)
}, newPager *pager.Pager, internalBaseDelta bool, visitSourcePage func(uint64)) (uint64, error) {
	if oldPager == nil {
		return 0, errors.New("vacuum: missing source pager")
	}
	if newPager == nil {
		return 0, errors.New("vacuum: missing destination pager")
	}
	c := &vacuumCloneCtx{
		oldPager:          oldPager,
		newPager:          newPager,
		internalBaseDelta: internalBaseDelta,
		visitSourcePage:   visitSourcePage,
		alloc:             alloc,
		remap:             make(map[uint64]uint64, 1024),
	}
	return c.cloneNode(rootID)
}

func (c *vacuumCloneCtx) cloneNode(oldID uint64) (uint64, error) {
	pages, rootOpts, err := c.cloneNodeSplit(oldID)
	if err != nil {
		return 0, err
	}
	if len(pages) == 1 {
		return pages[0].ref.Page, nil
	}
	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, err := c.alloc.Alloc(hint)
		if err != nil {
			return 0, nil, err
		}
		return pid, make([]byte, page.PageSize), nil
	}
	writePage := func(pid uint64, data []byte) error {
		return c.newPager.Write(pid, data)
	}
	newRoot, err := wrapSplitInternalRoot(pages, rootOpts, oldID, allocPage, writePage)
	if err != nil {
		return 0, err
	}
	c.remap[oldID] = newRoot
	return newRoot, nil
}

func (c *vacuumCloneCtx) cloneNodeSplit(oldID uint64) ([]internalRewriteEntry, node.BuilderOptions, error) {
	if c.splitRemap != nil {
		if splitPages, ok := c.splitRemap[oldID]; ok {
			return splitPages, node.BuilderOptions{}, nil
		}
	}
	if newID, ok := c.remap[oldID]; ok {
		return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, node.BuilderOptions{}, nil
	}
	if c.oldPager == nil || c.newPager == nil || c.alloc == nil {
		return nil, node.BuilderOptions{}, errors.New("vacuum: clone missing pager/allocator")
	}

	if c.visitSourcePage != nil {
		c.visitSourcePage(oldID)
	}
	data, err := c.oldPager.Get(oldID)
	if err != nil {
		return nil, node.BuilderOptions{}, err
	}
	n := node.NewNode(data)

	switch n.Type() {
	case page.PageTypePrimaryDirectory:
		return nil, node.BuilderOptions{}, errors.New("vacuum: primary root requires effective-tree materialization")
	case page.PageTypeInternal:
		count := n.Count()
		entries := make([]internalRewriteEntry, 0, int(count))
		for i := uint16(0); i < count; i++ {
			keyView, childRef, err := n.GetInternalEntryRefView(i)
			if err != nil {
				return nil, node.BuilderOptions{}, err
			}
			keyCopy := append([]byte(nil), keyView...)
			if childRef.Kind == page.ChildRefPage {
				subPages, _, err := c.cloneNodeSplit(childRef.Page)
				if err != nil {
					return nil, node.BuilderOptions{}, err
				}
				for j, sp := range subPages {
					entryKey := keyCopy
					if j > 0 {
						entryKey = sp.key
					}
					entries = append(entries, internalRewriteEntry{key: entryKey, ref: sp.ref})
				}
			} else {
				entries = append(entries, internalRewriteEntry{key: keyCopy, ref: childRef})
			}
		}

		builderOpts := node.BuilderOptions{
			InternalBaseDelta:         (c.internalBaseDelta || n.InternalBaseDeltaEnabled()) && !n.InternalPrefixCompressedEnabled(),
			InternalPrefixCompression: n.InternalPrefixCompressedEnabled(),
			InternalCompactChildRefs:  n.InternalCompactChildRefsEnabled(),
		}
		var reusableID uint64
		var reusableBuf []byte
		if len(entries) == int(count) {
			newID, err := c.alloc.Alloc(oldID)
			if err != nil {
				return nil, node.BuilderOptions{}, err
			}
			buf := make([]byte, page.PageSize)
			b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, builderOpts)
			b.SetPageID(newID)
			if low, high, ok, err := n.InternalFenceBounds(); err != nil {
				return nil, node.BuilderOptions{}, err
			} else if ok {
				b.SetInternalFenceBounds(low, high)
			}
			overflowed := false
			for _, e := range entries {
				if err := b.AddInternalChildRef(e.key, e.ref); err != nil {
					if errors.Is(err, node.ErrNodeFull) {
						overflowed = true
						reusableID = newID
						reusableBuf = buf
						break
					}
					return nil, node.BuilderOptions{}, err
				}
			}
			if !overflowed {
				out := b.Finish()
				if err := c.newPager.Write(newID, out.Data()); err != nil {
					return nil, node.BuilderOptions{}, err
				}
				c.remap[oldID] = newID
				return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, builderOpts, nil
			}
		}

		allocPage := func(hint uint64) (uint64, []byte, error) {
			pid, err := c.alloc.Alloc(hint)
			if err != nil {
				return 0, nil, err
			}
			return pid, make([]byte, page.PageSize), nil
		}
		writePage := func(pid uint64, pageData []byte) error {
			return c.newPager.Write(pid, pageData)
		}
		outPages, err := buildSplitInternalPages(entries, builderOpts, oldID, allocPage, writePage, reusableID, reusableBuf)
		if err != nil {
			return nil, node.BuilderOptions{}, err
		}
		if len(outPages) == 1 {
			c.remap[oldID] = outPages[0].ref.Page
		} else {
			if c.splitRemap == nil {
				c.splitRemap = make(map[uint64][]internalRewriteEntry)
			}
			c.splitRemap[oldID] = outPages
		}
		return outPages, builderOpts, nil

	case page.PageTypeLeaf:
		newID, err := c.alloc.Alloc(oldID)
		if err != nil {
			return nil, node.BuilderOptions{}, err
		}
		c.remap[oldID] = newID

		buf := make([]byte, page.PageSize)
		copy(buf, data)
		out := node.NewNode(buf)
		out.SetPageID(newID)
		out.UpdateChecksum()
		if err := c.newPager.Write(newID, out.Data()); err != nil {
			return nil, node.BuilderOptions{}, err
		}
		return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, node.BuilderOptions{}, nil

	default:
		return nil, node.BuilderOptions{}, fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), oldID)
	}
}
