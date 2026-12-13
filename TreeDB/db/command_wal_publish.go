package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/snissn/gomap/TreeDB/internal/mvccadmission"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	batchpkg "github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/adaptive"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
	"github.com/snissn/gomap/TreeDB/page"
)

var (
	ErrCommandWALSplitPublish         = errors.New("treedb: command wal roots changed without advancing applied lsn")
	ErrCommandWALAppliedLSNRegression = errors.New("treedb: command wal applied lsn regression")
	ErrCommandWALAppliedLSNNonContig  = errors.New("treedb: command wal applied lsn non-contiguous")
)

type CommandWALLSNRange struct {
	First uint64
	Last  uint64
}

type conditionalCommitMutation struct {
	physicalOnly bool
	admission    mvccadmission.Summary
	entries      []batchpkg.Entry
	ranges       []batchpkg.DeleteRange
}

func (mutation conditionalCommitMutation) record(db *DB, commitSeq uint64) {
	if mutation.physicalOnly {
		return
	}
	db.conditionalRecordCommittedEntries(mutation.entries, mutation.ranges, commitSeq)
}

// privateCOWRewriteFinalization keeps maintenance-only inputs and outputs in one
// borrowed envelope so ordinary commits do not copy an extra output pointer in
// every finalizeCommitOptions value. Its lifetime ends when finalization returns;
// it must never be retained in queued publication state.
type privateCOWRewriteFinalization struct {
	// owner authorizes an ordinary physical candidate, never a canonical append,
	// accepted cut, logical install, or frontier advancement.
	owner *transactionowner.Owner
	// acceptedStateToken is filled from this installation after acceptance and
	// before any accepted-error wait, rather than by resampling the current root.
	acceptedStateToken *StateToken
}

func newPrivateCOWRewriteFinalization(owner *transactionowner.Owner, out *StateToken) *privateCOWRewriteFinalization {
	if owner == nil && out == nil {
		return nil
	}
	return &privateCOWRewriteFinalization{owner: owner, acceptedStateToken: out}
}

func (rewrite *privateCOWRewriteFinalization) rewriteOwner() *transactionowner.Owner {
	if rewrite == nil {
		return nil
	}
	return rewrite.owner
}

func (rewrite *privateCOWRewriteFinalization) captureAcceptedState(state *DBState) {
	if rewrite == nil || rewrite.acceptedStateToken == nil {
		return
	}
	out := rewrite.acceptedStateToken
	if state == nil {
		*out = StateToken{}
		return
	}
	// Copy directly into the borrowed output. Returning a StateToken first can
	// reserve its 48-byte temporary in every ordinary finalizer's stack frame.
	out.CommitSeq = state.CommitSeq
	out.RootPageID = state.RootPageID
	out.SystemRootPageID = state.SystemRootPageID
	out.AppliedCommandLSN = state.AppliedCommandLSN
	out.MaxEntryRevision = state.MaxEntryRevision
	out.LeafGenerationStateVersion = state.LeafGenerationStateVersion
}

type finalizeCommitOptions struct {
	privateCOWRewrite    *privateCOWRewriteFinalization
	physicalRootRewrites map[uint64]uint64
	commandWALSeal       *commandWALSealReceipt
	commandWALSealGroup  []*CommandWALIntent
	negativeCoverage     *negativeRootCoverage
	// prepareSnapshotReceipt runs with candidate/teardown custody and rootReuseMu
	abortSnapshotReceipt func() error
	// before EnqueueBuilt. Failure is preaccept; original cleanup remains owned.
	prepareSnapshotReceipt      func(*rootPublicationVisibleInstallV1) error
	preparedLimits              *PreparedRootPublicationLimits
	commandWALPublish           bool
	poisonUnacceptedRawWAL      bool
	appliedCommandLSN           uint64
	appliedRanges               []CommandWALLSNRange
	skipPrePublishFlush         bool
	syncMetaPageOnly            bool
	skipConditionalRootConflict bool
	maxEntryRevision            page.EntryRevision
	durablePublishLocked        bool
	// durablePublishRelease transfers a caller-owned durablePublishMu lease to
	// the finalizer and clears the caller's ownership flag exactly once. It is
	// required whenever durablePublishLocked is true.
	durablePublishRelease func()
	// onAccepted runs once right after the new root state is installed in memory
	// and durablePublishMu is released, before waiting for physical root
	// publication or dispatching post-commit durability callbacks.
	onAccepted func()
	// rootPublicationBuilder is an admitted builder lease acquired before any
	// caller-owned durable publication lock. The finalizer consumes its final
	// handle atomically with the visible candidate handoff.
	rootPublicationBuilder *rootpublication.BuilderToken
	acceptedPrefixCut      *rootpublication.AcceptedCut
	// closeTeardownPinned proves the caller acquired teardownMu for reading
	// before Close could revoke write admission and will retain that lease
	// through commit post-work. It permits an already-admitted publication to
	// finish capturing its stable index identity after Close has set closing.
	closeTeardownPinned bool
	// durableIndex is the exact index generation against which the caller built
	// its roots. Root-releasing callers capture it before dropping construction
	// serialization so an online vacuum cannot redirect publication to a
	// replacement file with coincident page IDs.
	durableIndex *indexGen
	// expectedBaseCommitSeq binds a constructed root to the visible generation
	// it was derived from. Page IDs alone are ABA-unsafe once COW reuse begins.
	expectedBaseCommitSeq    uint64
	hasExpectedBaseCommitSeq bool
	// releaseRootSerialization releases the caller's root-construction locks
	// once the private roots and exact dependencies needed by the next phase
	// are captured. The durable publication gate continues to order visibility.
	releaseRootSerialization func()
	// recordVacuumMutation transfers a successful primary-tree mutation into the
	// online-vacuum tail before durablePublishMu can pass to cutover. Cutover
	// acquires that same fence before stopping and draining the recorder, so a
	// visible old-generation commit cannot fall between publication and capture.
	recordVacuumMutation func()
	// conditionalMutation installs exact conflict evidence after root swap,
	// outside the view latch and before durablePublishMu permits the next
	// builder/validator to proceed. New snapshots already include this sequence.
	conditionalMutation conditionalCommitMutation
	// durableResources transfers producer-owned exact external handles into the
	// candidate root's dependency manifest. The finalizer consumes the set.
	durableResources *rootpublication.StableResourceSet
	// leafManifestAlreadyPersistent marks an exact immutable manifest revision
	// already carried by durableResources. Post-work may build rebuildable
	// record-length indexes, but must not create a second manifest revision after
	// the meta has selected the producer's exact one.
	leafManifestAlreadyPersistent bool
	ordinaryLeafManifestBound     bool
	packedRootPublication         *packedRootPublication
	// durableResourceRequirements scopes exact logical obligations for external
	// resources whose physical files can outlive several root generations.
	durableResourceRequirements rootpublication.StableLogicalObligationRequirements
	// durableResourceMutation is exact root-local addition/removal evidence used
	// to derive inherited resource pins without replaying retained history.
	durableResourceMutation rootpublication.StableLogicalObligationMutation
	// durableResourceAppendMutation is collections-owned root-validated append
	// evidence whose exact requirement oracle remains lazy until capture cannot
	// certify it against the visible base and producer commitments.
	durableResourceAppendMutation       rootpublication.StableLogicalObligationMutation
	durableResourceRequirementWork      rootpublication.StableResourceClosureWork
	durableResourceRequirementsFallback func() (rootpublication.StableLogicalObligationRequirements, rootpublication.StableResourceClosureWork, error)
	// valueLogPublicationLocked proves the caller already owns the exclusive
	// valueLogPublicationMu lease. Candidate dependency capture must reuse that
	// lease instead of recursively acquiring its read side.
	valueLogPublicationLocked bool
	// publishTiming is optional request-scoped diagnostics owned by the
	// higher-level command-WAL publisher. It subdivides queued root
	// finalization without affecting publication ordering or durability.
	publishTiming *CommandWALPublishTiming
}

func (opts *finalizeCommitOptions) releaseRootConstruction() {
	if release := opts.releaseRootSerialization; release != nil {
		opts.releaseRootSerialization = nil
		release()
	}
}

func (db *DB) publishCommandWALRoots(newRootID uint64, sysRootID uint64, appliedLSN uint64, covered []CommandWALLSNRange, sync bool) error {
	return db.publishCommandWALRootsWithMode(newRootID, sysRootID, appliedLSN, covered, sync, false, false, false, nil)
}

func (db *DB) publishCurrentCommandWALRoots(appliedLSN uint64, covered []CommandWALLSNRange, sync bool) error {
	return db.publishCommandWALRootsWithMode(0, 0, appliedLSN, covered, sync, true, false, false, nil)
}

func (db *DB) publishCurrentCommandWALRootsTeardownPinned(appliedLSN uint64, covered []CommandWALLSNRange, sync bool) error {
	return db.publishCommandWALRootsWithMode(0, 0, appliedLSN, covered, sync, true, true, false, nil)
}

func (db *DB) publishCurrentCommandWALRootsExactTeardownPinned(appliedLSN uint64, covered []CommandWALLSNRange, sync bool, owner *transactionowner.Owner) error {
	return db.publishCommandWALRootsWithMode(0, 0, appliedLSN, covered, sync, true, true, true, owner)
}

func (db *DB) publishCommandWALRootsWithMode(newRootID uint64, sysRootID uint64, appliedLSN uint64, covered []CommandWALLSNRange, sync bool, currentRoots bool, teardownPinned bool, forceExactDependencyScan bool, owner *transactionowner.Owner) error {
	if db == nil {
		return ErrClosed
	}
	if !teardownPinned {
		db.teardownMu.RLock()
		defer db.teardownMu.RUnlock()
	}
	builder, err := db.acquireCommandWALPublicationBuilderV1()
	if err != nil {
		return err
	}
	if builder != nil {
		defer builder.Release()
	}
	durablePublishLocked := false
	releaseDurablePublish := func() {
		if durablePublishLocked {
			db.durablePublishMu.Unlock()
			durablePublishLocked = false
		}
	}
	defer releaseDurablePublish()
	var (
		baseSeq          uint64
		rootsUnchanged   bool
		negativeCoverage *negativeRootCoverage
	)
	if !currentRoots {
		db.mu.RLock()
		baseSeq = db.meta.CommitSeq
		rootsUnchanged = newRootID == db.meta.UserRootPageID && sysRootID == db.meta.SystemRootPageID
		db.mu.RUnlock()
	}
	if hook := db.testCommandWALBeforeDurablePublishLockHook; hook != nil {
		hook()
	}
	db.durablePublishMu.Lock()
	durablePublishLocked = true
	idx := db.idx.Load()
	if currentRoots {
		// Applied-LSN-only publications carry no constructed root candidate.
		// Bind them to the latest roots only after entering the durable publish
		// gate so a maintenance/manual publication that won the gate cannot be
		// overwritten by roots captured before the wait.
		db.mu.RLock()
		baseSeq = db.meta.CommitSeq
		newRootID = db.meta.UserRootPageID
		sysRootID = db.meta.SystemRootPageID
		db.mu.RUnlock()
		rootsUnchanged = true
		// This path binds the existing user root, rather than accepting a
		// constructed candidate. Transfer only coverage of this exact base.
		negativeCoverage = db.prepareNegativeCoverage(idx, baseSeq, newRootID, newRootID, nil)
	} else if rootsUnchanged {
		// Re-verify under durablePublishMu so rawIndexID matches idx.id at
		// publish time and concurrent commits/cutovers cannot alias a stale base.
		db.mu.RLock()
		rootsUnchanged = db.meta.CommitSeq == baseSeq && newRootID == db.meta.UserRootPageID && sysRootID == db.meta.SystemRootPageID
		db.mu.RUnlock()
	}
	var vlogRefDelta *valueLogRefDelta
	if rootsUnchanged && !forceExactDependencyScan {
		vlogRefDelta = db.newNoopValueLogRefDeltaForRootsIfTrackable(idx, baseSeq, newRootID)
	}
	db.writeMu.Unlock()
	publishPrepareGuard, err := db.prepareFlushApplyPublish(sync)
	if err != nil {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
		return err
	}
	defer publishPrepareGuard.Release()

	finalizeOpts := finalizeCommitOptions{
		negativeCoverage:         negativeCoverage,
		commandWALPublish:        owner == nil,
		appliedCommandLSN:        appliedLSN,
		appliedRanges:            covered,
		skipPrePublishFlush:      true,
		durablePublishLocked:     true,
		durablePublishRelease:    releaseDurablePublish,
		rootPublicationBuilder:   builder,
		closeTeardownPinned:      true,
		releaseRootSerialization: func() {},
		expectedBaseCommitSeq:    baseSeq,
		hasExpectedBaseCommitSeq: true,
	}
	if owner != nil {
		finalizeOpts.privateCOWRewrite = newPrivateCOWRewriteFinalization(owner, nil)
		finalizeOpts.appliedCommandLSN = 0
		finalizeOpts.appliedRanges = nil
	}
	post, err := db.finalizeCommitLockedWithOptions(
		newRootID,
		sysRootID,
		nil,
		sync,
		adaptive.Metrics{},
		nil,
		false,
		vlogRefDelta,
		nil,
		nil,
		finalizeOpts,
	)
	if err != nil {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
		return err
	}
	db.finalizeCommitPostWork(post)
	return nil
}

// PublishCommandWALAppliedLSN publishes the current roots with an advanced
// AppliedCommandLSN. Callers must only pass ranges for command frames already
// reflected in the current roots.
func (db *DB) PublishCommandWALAppliedLSN(appliedLSN uint64, covered []CommandWALLSNRange, sync bool) error {
	if db == nil {
		return ErrClosed
	}
	unlockCommandWALPublish := db.lockCommandWALRawPublishWithTeardown()
	defer unlockCommandWALPublish()
	return db.publishCurrentCommandWALRootsTeardownPinned(appliedLSN, covered, sync)
}

func commandWALCheckpointFallbackNeedsRefresh(appliedLSN uint64, selected, fallback rootpublication.DurableRootRecordV1) bool {
	return appliedLSN != 0 && selected.AppliedCommandLSN == appliedLSN &&
		(fallback.AppliedCommandLSN < selected.AppliedCommandLSN ||
			fallback.UserRootPageID != selected.UserRootPageID ||
			fallback.SystemRootPageID != selected.SystemRootPageID)
}

// commandWALCheckpointRootsEqualLocked compares the actual selected recovery
// operands under durablePublishMu. V6 gives each complete directory a distinct
// fixed-slot address; only that address and its checksum are physical labels.
// Every other directory byte, the arena identity and system authority must match.
func (db *DB) commandWALCheckpointRootsEqualLocked(selected, fallback rootpublication.DurableRootRecordV1) bool {
	if selected.SystemRootPageID != fallback.SystemRootPageID {
		return false
	}
	primary := db.durableRoot.primary
	if primary == nil || db.idx.Load() == nil || db.idx.Load().primary == nil || !db.idx.Load().primary.CapsuleFormatV6() {
		return selected.UserRootPageID == fallback.UserRootPageID
	}
	slot := db.durableRoot.slot
	if slot > 1 {
		return false
	}
	current, previous := primary.capsuleViews[slot], primary.capsuleViews[slot^1]
	if current.Slot() != slot || previous.Slot() != slot^1 || current.Current().Record != selected || previous.Current().Record != fallback || len(current.Image()) != rootpublication.PrimaryCapsuleSizeV6 || len(previous.Image()) != rootpublication.PrimaryCapsuleSizeV6 || len(primary.capsuleImages[slot]) != rootpublication.PrimaryCapsuleSizeV6 || len(primary.capsuleImages[slot^1]) != rootpublication.PrimaryCapsuleSizeV6 {
		return false
	}
	if !bytes.Equal(primary.capsuleImages[slot], current.Image()) || !bytes.Equal(primary.capsuleImages[slot^1], previous.Image()) {
		return false
	}
	cp, fp := current.Current().Primary, previous.Current().Primary
	if cp.ArenaUUID != db.idx.Load().primary.UUID() || cp.ArenaUUID != fp.ArenaUUID || cp.SystemDigest == ([32]byte{}) || cp.SystemDigest != fp.SystemDigest {
		return false
	}
	a, b := current.Directory(), previous.Directory()
	if len(a) != page.PageSize || len(b) != page.PageSize || page.DecodeHeader(a).PageID != selected.UserRootPageID || page.DecodeHeader(b).PageID != fallback.UserRootPageID || !page.VerifyChecksumNonMutating(a) || !page.VerifyChecksumNonMutating(b) || sha256.Sum256(a) != cp.DirectoryDigest || sha256.Sum256(b) != fp.DirectoryDigest {
		return false
	}
	// [0,8) is PageID; [8,12) is checksum. Retain flags/count [12,16)
	// and the entire canonical directory, including all reserved/padding bytes.
	return bytes.Equal(a[12:], b[12:])
}

func (db *DB) commandWALCheckpointFallbackNeedsRefreshLocked(appliedLSN uint64, selected, fallback rootpublication.DurableRootRecordV1) bool {
	idx := db.idx.Load()
	if idx == nil || idx.primary == nil || !idx.primary.CapsuleFormatV6() {
		return commandWALCheckpointFallbackNeedsRefresh(appliedLSN, selected, fallback)
	}
	return appliedLSN != 0 && selected.AppliedCommandLSN == appliedLSN && (fallback.AppliedCommandLSN != selected.AppliedCommandLSN || !db.commandWALCheckpointRootsEqualLocked(selected, fallback))
}

// RefreshCommandWALCheckpointFallback republishes the current durable root when
// the recovery fallback slot names older command coverage or different roots.
// It does not append a command frame or advance the LSN.
//
// Checkpoints and root-changing maintenance share this seam. The backend
// raw-publish lock excludes new command frames while it decides and refreshes.
func (db *DB) RefreshCommandWALCheckpointFallback() error {
	if db == nil || !db.commandWAL {
		return nil
	}
	return db.refreshDurableRootFallback()
}

var errDurableRootFallbackDidNotConverge = errors.New("command WAL checkpoint fallback refresh did not converge")

// Maintenance may also converge an unjournaled fallback after rebuilding the
// index. Both slots then retain the already-durable current closure; independent
// readers and prepared members keep their own old resources pinned through GC.
func (db *DB) refreshDurableRootFallback() error {
	return db.refreshDurableRootFallbackWithOwner(nil)
}

func (db *DB) refreshDurableRootFallbackWithOwner(owner *transactionowner.Owner) error {
	if db == nil {
		return ErrClosed
	}
	if db.nativeSemanticActive.Load() && owner != db.privateCOWOwner {
		return nil
	}
	// Keep the predicate and same-LSN publication in the raw-publish domain.
	// The public cached owner holds its operation gate as well, but backend
	// command-WAL publishers do not use that gate. Holding this existing
	// backend serialization prevents an intervening command frame from making
	// the sampled AppliedCommandLSN stale before the fallback is refreshed.
	var unlockCommandWALPublish func()
	if db.commandWAL && owner == nil {
		unlockCommandWALPublish = db.lockCommandWALRawPublishWithTeardown()
	} else {
		// The command-WAL raw-publish guard is either inactive in this profile
		// or the authenticated private COW owner already holds its writer fence.
		// The inner current-root publisher still requires original teardown custody.
		db.teardownMu.RLock()
		unlockCommandWALPublish = db.teardownMu.RUnlock
	}
	defer unlockCommandWALPublish()
	// Vacuum replaces the publication runtime while holding writeMu and db.mu.
	// Keep its cutover out through the matching durable-slot sample.
	db.writeMu.RLock()
	db.mu.RLock()
	runtime := db.rootPublication
	visible := db.state.Load()
	db.mu.RUnlock()
	if visible == nil {
		db.writeMu.RUnlock()
		return ErrClosed
	}
	if runtime != nil && runtime.coordinator != nil {
		if err := runtime.coordinator.WaitThrough(context.Background(), visible.CommitSeq); err != nil {
			db.writeMu.RUnlock()
			return publicRootPublicationErrorV1(err)
		}
	}
	db.durablePublishMu.Lock()
	if db.durableRoot.slot > 1 {
		db.durablePublishMu.Unlock()
		db.writeMu.RUnlock()
		return fmt.Errorf("command WAL checkpoint fallback: invalid selected root slot %d", db.durableRoot.slot)
	}
	selected := db.durableRoot.slotRecord[db.durableRoot.slot]
	fallback := db.durableRoot.slotRecord[db.durableRoot.slot^1]
	state := db.state.Load()
	needsRefresh := state != nil && db.commandWALCheckpointFallbackNeedsRefreshLocked(state.AppliedCommandLSN, selected, fallback)
	if !db.commandWAL {
		needsRefresh = state != nil && selected.AppliedCommandLSN == state.AppliedCommandLSN &&
			(fallback.AppliedCommandLSN != selected.AppliedCommandLSN || !db.commandWALCheckpointRootsEqualLocked(selected, fallback))
	}
	db.durablePublishMu.Unlock()
	db.writeMu.RUnlock()
	if !needsRefresh {
		return nil
	}
	// Call the inner publisher while retaining the raw-publish guard above;
	// PublishCommandWALAppliedLSN would otherwise reacquire it. This remains a
	// same-root, same-LSN metadata publication and cannot append a WAL frame.
	if err := db.publishCommandWALRootsWithMode(0, 0, state.AppliedCommandLSN, nil, true, true, true, false, owner); err != nil {
		return err
	}
	db.writeMu.RLock()
	db.mu.RLock()
	runtime = db.rootPublication
	refreshed := db.state.Load()
	db.mu.RUnlock()
	if refreshed == nil {
		db.writeMu.RUnlock()
		return ErrClosed
	}
	if runtime != nil && runtime.coordinator != nil {
		if err := runtime.coordinator.WaitThrough(context.Background(), refreshed.CommitSeq); err != nil {
			db.writeMu.RUnlock()
			return publicRootPublicationErrorV1(err)
		}
	}
	db.durablePublishMu.Lock()
	defer func() {
		db.durablePublishMu.Unlock()
		db.writeMu.RUnlock()
	}()
	if db.durableRoot.slot > 1 {
		return fmt.Errorf("command WAL checkpoint fallback: invalid refreshed root slot %d", db.durableRoot.slot)
	}
	selected = db.durableRoot.slotRecord[db.durableRoot.slot]
	fallback = db.durableRoot.slotRecord[db.durableRoot.slot^1]
	if selected.AppliedCommandLSN != state.AppliedCommandLSN || fallback.AppliedCommandLSN != state.AppliedCommandLSN ||
		!db.commandWALCheckpointRootsEqualLocked(selected, fallback) {
		return fmt.Errorf("%w: selected_lsn=%d fallback_lsn=%d want_lsn=%d selected_roots=%d/%d fallback_roots=%d/%d", errDurableRootFallbackDidNotConverge, selected.AppliedCommandLSN, fallback.AppliedCommandLSN, state.AppliedCommandLSN, selected.UserRootPageID, selected.SystemRootPageID, fallback.UserRootPageID, fallback.SystemRootPageID)
	}
	return nil
}

// refreshDurableRootSlotsForDeletedOuterLeafFiles converges durable meta slots
// whose on-disk dependency closures still conservatively pin raw outer-leaf
// segments that LeafGenerationGC has already proved unreachable from both live
// and recoverable roots (State == deleted). Each refresh is a same-root,
// same-LSN metadata publication using an exact dependency scan so both durable
// slots drop those dead raw-leaf identity pins safely on disk before GC unlinks
// the files.
func (db *DB) refreshDurableRootSlotsForDeletedOuterLeafFiles(owner *transactionowner.Owner) (bool, error) {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {
		return false, nil
	}
	if db.nativeSemanticActive.Load() && owner != db.privateCOWOwner {
		return false, nil
	}
	var unlockCommandWALPublish func()
	if db.commandWAL && owner == nil {
		unlockCommandWALPublish = db.lockCommandWALRawPublishWithTeardown()
	} else {
		db.teardownMu.RLock()
		unlockCommandWALPublish = db.teardownMu.RUnlock
	}
	defer unlockCommandWALPublish()

	refreshedAny := false
	for pass := 0; pass < 2; pass++ {
		db.writeMu.RLock()
		db.mu.RLock()
		runtime := db.rootPublication
		visible := db.state.Load()
		manifest := db.leafGenerationManifest
		db.mu.RUnlock()
		if visible == nil {
			db.writeMu.RUnlock()
			return refreshedAny, ErrClosed
		}
		if manifest == nil {
			db.writeMu.RUnlock()
			return refreshedAny, nil
		}
		activeFileRefs := leafGenerationActiveFileRefCounts(manifest)
		deletedRaw := make(map[uint32]struct{})
		for _, gen := range manifest.Generations {
			if gen.State != leafGenerationStateDeleted {
				continue
			}
			for _, rawFileID := range gen.FileIDs {
				if rawFileID == 0 || activeFileRefs[rawFileID] > 0 {
					continue
				}
				deletedRaw[rawFileID] = struct{}{}
			}
		}
		if len(deletedRaw) == 0 {
			db.writeMu.RUnlock()
			return refreshedAny, nil
		}
		if runtime != nil && runtime.coordinator != nil {
			if err := runtime.coordinator.WaitThrough(context.Background(), visible.CommitSeq); err != nil {
				db.writeMu.RUnlock()
				return refreshedAny, publicRootPublicationErrorV1(err)
			}
		}

		needsRefresh := false
		checkSet := func(resources *rootpublication.StableResourceSet) {
			if needsRefresh || resources == nil {
				return
			}
			kinds := [...]rootpublication.ResourceKind{rootpublication.ResourceOuterLeafLog}
			_ = resources.WalkPhysicalResourceIdentities(kinds[:], func(_ rootpublication.ResourceKind, generation uint64, _ rootpublication.StableIdentity, _ [32]byte) error {
				if generation == 0 || generation > uint64(^uint32(0)) {
					return nil
				}
				if rawFileID, ok := rawLeafGenerationFileID(uint32(generation)); ok {
					if _, deleted := deletedRaw[rawFileID]; deleted {
						needsRefresh = true
					}
				}
				return nil
			})
		}
		db.durablePublishMu.Lock()
		checkSet(db.durableRoot.slotResources[0])
		checkSet(db.durableRoot.slotResources[1])
		db.durablePublishMu.Unlock()
		if !needsRefresh && runtime != nil {
			runtime.mu.Lock()
			if runtime.poison == nil {
				checkSet(runtime.visibleResources)
			}
			runtime.mu.Unlock()
		}
		appliedLSN := visible.AppliedCommandLSN
		db.writeMu.RUnlock()
		if !needsRefresh {
			return refreshedAny, nil
		}

		if err := db.publishCurrentCommandWALRootsExactTeardownPinned(appliedLSN, nil, true, owner); err != nil {
			return refreshedAny, err
		}
		refreshedAny = true

		// Wait for the refreshed root to complete durable activation so the
		// superseded slot's StableResourceSet (and its identity pins) are
		// released before checking the remaining slot or returning to GC.
		db.writeMu.RLock()
		db.mu.RLock()
		runtime = db.rootPublication
		after := db.state.Load()
		db.mu.RUnlock()
		if after != nil && runtime != nil && runtime.coordinator != nil {
			if err := runtime.coordinator.WaitThrough(context.Background(), after.CommitSeq); err != nil {
				db.writeMu.RUnlock()
				return refreshedAny, publicRootPublicationErrorV1(err)
			}
		}
		db.writeMu.RUnlock()
	}
	return refreshedAny, nil
}

func validateCommandWALPublishLocked(current page.MetaPageBody, newRootID uint64, sysRootID uint64, opts finalizeCommitOptions) error {
	if !opts.commandWALPublish {
		return nil
	}
	rootsChanged := newRootID != current.UserRootPageID || sysRootID != current.SystemRootPageID
	if rootsChanged && opts.appliedCommandLSN == current.AppliedCommandLSN {
		return ErrCommandWALSplitPublish
	}
	return validateContiguousAppliedCommandLSN(current.AppliedCommandLSN, opts.appliedCommandLSN, opts.appliedRanges)
}

// validateContiguousAppliedCommandLSN verifies that covered spans advance the
// applied LSN without gaps. It never mutates the caller-owned covered slice.
func validateContiguousAppliedCommandLSN(current, next uint64, covered []CommandWALLSNRange) error {
	if next < current {
		return fmt.Errorf("%w: current=%d next=%d", ErrCommandWALAppliedLSNRegression, current, next)
	}
	if next == current {
		if len(covered) != 0 {
			return fmt.Errorf("%w: no-op publish with stale coverage ranges", ErrCommandWALAppliedLSNNonContig)
		}
		return nil
	}
	if current == ^uint64(0) {
		return fmt.Errorf("%w: current lsn exhausted", ErrCommandWALAppliedLSNNonContig)
	}
	if len(covered) == 0 {
		return fmt.Errorf("%w: missing coverage for [%d,%d]", ErrCommandWALAppliedLSNNonContig, current+1, next)
	}
	ranges := covered
	sorted := true
	for i := 1; i < len(ranges); i++ {
		prev, cur := ranges[i-1], ranges[i]
		if prev.First > cur.First || (prev.First == cur.First && prev.Last > cur.Last) {
			sorted = false
			break
		}
	}
	if !sorted {
		ranges = append([]CommandWALLSNRange(nil), covered...)
		sort.Slice(ranges, func(i, j int) bool {
			if ranges[i].First != ranges[j].First {
				return ranges[i].First < ranges[j].First
			}
			return ranges[i].Last < ranges[j].Last
		})
	}
	cursor := current + 1
	for _, r := range ranges {
		if r.First == 0 || r.Last < r.First {
			return fmt.Errorf("%w: invalid coverage range [%d,%d]", ErrCommandWALAppliedLSNNonContig, r.First, r.Last)
		}
		if r.Last < cursor {
			continue
		}
		if r.First > cursor {
			return fmt.Errorf("%w: gap before %d", ErrCommandWALAppliedLSNNonContig, cursor)
		}
		if r.Last >= next {
			return nil
		}
		if r.Last == ^uint64(0) {
			return fmt.Errorf("%w: lsn range exhausted", ErrCommandWALAppliedLSNNonContig)
		}
		nextCursor := r.Last + 1
		if nextCursor <= r.Last {
			return fmt.Errorf("%w: lsn range exhausted", ErrCommandWALAppliedLSNNonContig)
		}
		cursor = nextCursor
	}
	return fmt.Errorf("%w: gap before %d", ErrCommandWALAppliedLSNNonContig, cursor)
}

type commandWALSegmentCleanupDecision struct {
	Path            string
	Size            int64 // Physical file footprint, including initialized reserve.
	LogicalSize     int64 // Command-stream debt charged to commandWALClosedBytes.
	ScannedBytes    int64
	Frames          uint64
	MinLSN          uint64
	MaxLSN          uint64
	Active          bool
	Covered         bool
	Removed         bool
	Pinned          bool
	Error           string
	identity        rootpublication.StableIdentity
	file            *os.File
	lane            int
	seq             uint64
	generationKnown bool
}

type commandWALSegmentScanResult struct {
	maxLSN       uint64
	minLSN       uint64
	scannedBytes int64
	frames       uint64
	typed        bool
	terminalTail bool
	emptyFixed   bool // Positive whole-container validation, never inferred from EOF/LSN.
}

type commandWALSegmentScanOptions struct {
	seenLSNs          *commandWALSeenLSNSet
	seenLSNAppliedLSN uint64
	seenLSNMax        uint64
	maxWorkers        int
	cipher            *crypto.FrameCipher
	laneID            uint32
	segmentID         uint32
}

func requireNoUnappliedCommandWALFrames(dir string, appliedLSN uint64, maxSegmentBytes int64, fc *crypto.FrameCipher) error {
	segments, err := listWALSegments(dir)
	if err != nil {
		return err
	}
	activeByLane := commandWALActiveSeqByLane(segments)
	var seenLSNs commandWALSeenLSNSet
	for _, seg := range segments {
		if seg.valueLog || seg.size == 0 {
			continue
		}
		if !isCommandWALLaneSegment(seg) {
			continue
		}
		scan, err := scanCommandWALSegmentWithOptions(seg.path, maxSegmentBytes, seg.seq == activeByLane[seg.lane], commandWALSegmentScanOptions{
			seenLSNs:          &seenLSNs,
			seenLSNAppliedLSN: appliedLSN,
			cipher:            fc,
		})
		if err != nil {
			return err
		}
		if scan.typed && scan.maxLSN > appliedLSN {
			return fmt.Errorf("%w: command WAL segment %s max LSN %d exceeds applied LSN %d", ErrRecoveryRequired, filepath.Base(seg.path), scan.maxLSN, appliedLSN)
		}
	}
	return nil
}

func commandWALActiveSeqByLane(segments []logSegment) map[int]uint64 {
	activeByLane := make(map[int]uint64)
	for _, seg := range segments {
		if seg.valueLog {
			continue
		}
		if !isCommandWALLaneSegment(seg) {
			continue
		}
		if seg.seq > activeByLane[seg.lane] {
			activeByLane[seg.lane] = seg.seq
		}
	}
	return activeByLane
}

func isCommandWALLaneSegment(seg logSegment) bool {
	return commitlog.IsCommandSegmentName(filepath.Base(seg.path))
}

func commandWALSegmentMaxLSN(path string, maxSegmentBytes int64, allowTerminalTail bool) (maxLSN uint64, typed bool, err error) {
	scan, err := scanCommandWALSegment(path, maxSegmentBytes, allowTerminalTail)
	return scan.maxLSN, scan.typed, err
}

func scanCommandWALSegment(path string, maxSegmentBytes int64, allowTerminalTail bool) (commandWALSegmentScanResult, error) {
	return scanCommandWALSegmentWithOptions(path, maxSegmentBytes, allowTerminalTail, commandWALSegmentScanOptions{})
}

func scanCommandWALSegmentWithSeen(path string, maxSegmentBytes int64, allowTerminalTail bool, seenLSNs *commandWALSeenLSNSet, appliedLSN uint64) (commandWALSegmentScanResult, error) {
	return scanCommandWALSegmentWithOptions(path, maxSegmentBytes, allowTerminalTail, commandWALSegmentScanOptions{seenLSNs: seenLSNs, seenLSNAppliedLSN: appliedLSN})
}

func scanCommandWALSegmentWithOptions(path string, maxSegmentBytes int64, allowTerminalTail bool, opts commandWALSegmentScanOptions) (commandWALSegmentScanResult, error) {
	// PR2 has no durable per-segment max-LSN catalog yet, so open/cleanup
	// paths derive classification by streaming the segment without retaining
	// payloads. TODO(command-wal): cache validated per-segment min/max LSN
	// summaries once the cleanup manifest/catalog is introduced so restart
	// does not rescan old covered typed bytes.
	readOpts := commitlog.Options{
		MaxSegmentSize: commitlog.EffectiveMaxFrameSize(maxSegmentBytes),
		Cipher:         opts.cipher,
	}
	if opts.cipher != nil {
		if lane, seq, isVLog, ok := parseLogSeq(filepath.Base(path)); ok && !isVLog {
			readOpts.LaneID = uint32(lane)
			readOpts.SegmentID = uint32(seq)
		}
	}
	r, err := commitlog.NewReaderWithOptions(path, readOpts)
	if err != nil {
		return commandWALSegmentScanResult{}, err
	}
	defer r.Close()
	return scanCommandWALSegmentReader(r, allowTerminalTail, opts)
}

func scanCommandWALSegmentFileWithOptions(file *os.File, maxSegmentBytes int64, allowTerminalTail bool, opts commandWALSegmentScanOptions) (commandWALSegmentScanResult, error) {
	readOpts := commitlog.Options{
		MaxSegmentSize: commitlog.EffectiveMaxFrameSize(maxSegmentBytes),
		Cipher:         opts.cipher,
		LaneID:         opts.laneID,
		SegmentID:      opts.segmentID,
	}
	if readOpts.Cipher != nil && readOpts.LaneID == 0 && readOpts.SegmentID == 0 && file != nil {
		if lane, seq, isVLog, ok := parseLogSeq(filepath.Base(file.Name())); ok && !isVLog {
			readOpts.LaneID = uint32(lane)
			readOpts.SegmentID = uint32(seq)
		}
	}
	r, err := commitlog.NewReaderFromFileWithOptions(file, readOpts)
	if err != nil {
		return commandWALSegmentScanResult{}, err
	}
	defer r.Close()
	return scanCommandWALSegmentReader(r, allowTerminalTail, opts)
}

func scanCommandWALSegmentReader(r *commitlog.Reader, allowTerminalTail bool, opts commandWALSegmentScanOptions) (commandWALSegmentScanResult, error) {
	var lastLSN uint64
	var runFirst, runLast uint64
	var localSeen commandWALSeenLSNSet
	targetSeen := opts.seenLSNs
	mergeLocalAtEnd := false
	if opts.seenLSNs != nil && opts.seenLSNs.len() > 0 {
		targetSeen = &localSeen
		mergeLocalAtEnd = true
	}
	scan := commandWALSegmentScanResult{emptyFixed: r.IsEmptyFixedContainer()}
	flushRun := func() error {
		if runFirst == 0 || targetSeen == nil {
			return nil
		}
		first, last := runFirst, runLast
		runFirst, runLast = 0, 0
		if _, ok := targetSeen.addRange(first, last); !ok {
			scan.typed = true
			return commitlog.ErrCommandWALDuplicateLSN
		}
		return nil
	}
	finishSeen := func() error {
		if err := flushRun(); err != nil {
			return err
		}
		if mergeLocalAtEnd && localSeen.len() > 0 {
			if _, ok := opts.seenLSNs.mergeFiltered(&localSeen, 0, 0); !ok {
				scan.typed = true
				return commitlog.ErrCommandWALDuplicateLSN
			}
		}
		return nil
	}
	workers := opts.maxWorkers
	if workers <= 0 {
		workers = min(runtime.GOMAXPROCS(0), 8)
	}
	err := r.ScanValidatedCommandFrameLSNs(workers, func(lsn uint64, scannedBytes int64) error {
		scan.scannedBytes = scannedBytes
		if lastLSN != 0 && lsn <= lastLSN {
			scan.typed = true
			return commitlog.ErrCommandWALDuplicateLSN
		}
		if targetSeen != nil &&
			(opts.seenLSNAppliedLSN == 0 || lsn > opts.seenLSNAppliedLSN) &&
			(opts.seenLSNMax == 0 || lsn <= opts.seenLSNMax) {
			if runFirst == 0 {
				runFirst, runLast = lsn, lsn
			} else if runLast < math.MaxUint64 && lsn == runLast+1 {
				runLast = lsn
			} else {
				if dupErr := flushRun(); dupErr != nil {
					return dupErr
				}
				runFirst, runLast = lsn, lsn
			}
		}
		lastLSN = lsn
		scan.typed = true
		scan.frames++
		if scan.minLSN == 0 || lsn < scan.minLSN {
			scan.minLSN = lsn
		}
		if lsn > scan.maxLSN {
			scan.maxLSN = lsn
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, io.EOF) {
			if dupErr := finishSeen(); dupErr != nil {
				return scan, dupErr
			}
			return scan, nil
		}
		if errors.Is(err, commitlog.ErrCommandWALTerminalTail) {
			scan.terminalTail = true
			if allowTerminalTail {
				if dupErr := finishSeen(); dupErr != nil {
					return scan, dupErr
				}
				return scan, nil
			}
			return scan, err
		}
		if errors.Is(err, commitlog.ErrCommandWALLegacyPayload) && !scan.typed {
			return commandWALSegmentScanResult{}, nil
		}
		return scan, err
	}
	if dupErr := finishSeen(); dupErr != nil {
		return scan, dupErr
	}
	return scan, nil
}

func filterCommandWALSegmentsForLegacyReplay(segments []logSegment, appliedLSN uint64, maxSegmentBytes int64) ([]logSegment, error) {
	return filterCommandWALSegmentsForLegacyReplayWithCipher(segments, appliedLSN, maxSegmentBytes, nil)
}

func filterCommandWALSegmentsForLegacyReplayWithCipher(segments []logSegment, appliedLSN uint64, maxSegmentBytes int64, fc *crypto.FrameCipher) ([]logSegment, error) {
	var filtered []logSegment
	skipped := false
	activeByLane := commandWALActiveSeqByLane(segments)
	var seenLSNs commandWALSeenLSNSet
	for i, seg := range segments {
		if seg.valueLog || seg.size == 0 {
			if skipped {
				filtered = append(filtered, seg)
			}
			continue
		}
		if !isCommandWALLaneSegment(seg) {
			if skipped {
				filtered = append(filtered, seg)
			}
			continue
		}
		active := seg.seq == activeByLane[seg.lane]
		scan, err := scanCommandWALSegmentWithOptions(seg.path, maxSegmentBytes, active, commandWALSegmentScanOptions{
			seenLSNs:          &seenLSNs,
			seenLSNAppliedLSN: appliedLSN,
			cipher:            fc,
		})
		if err != nil {
			return nil, err
		}
		if !scan.typed {
			if skipped {
				filtered = append(filtered, seg)
			}
			continue
		}
		// Covered typed segments are skipped by the maxLSN check below. This
		// branch is only the crossing case where part of the segment is already
		// published and part would still need command replay. With appliedLSN=0
		// no command frame can be partly covered, so the first typed frame falls
		// through to the fully-unapplied branch below.
		if scan.maxLSN > appliedLSN && scan.minLSN <= appliedLSN {
			return nil, fmt.Errorf("%w: command WAL segment %s partially applied range [%d,%d] over applied LSN %d", ErrRecoveryRequired, filepath.Base(seg.path), scan.minLSN, scan.maxLSN, appliedLSN)
		}
		if scan.maxLSN <= appliedLSN {
			if !skipped {
				filtered = make([]logSegment, 0, len(segments)-1)
				filtered = append(filtered, segments[:i]...)
			}
			skipped = true
			continue
		}
		// scan.typed && scan.maxLSN > appliedLSN: the entire segment is
		// unapplied (partial-application and covered cases handled above).
		return nil, fmt.Errorf("%w: command WAL frame LSN %d exceeds applied LSN %d", ErrRecoveryRequired, scan.maxLSN, appliedLSN)
	}
	if !skipped {
		return segments, nil
	}
	return filtered, nil
}

func scanCommandWALSegmentsCoveredByAppliedLSN(dir string, appliedLSN uint64, maxSegmentBytes int64) ([]commandWALSegmentCleanupDecision, error) {
	return scanCommandWALSegmentsForCleanupProof(dir, appliedLSN, appliedLSN, maxSegmentBytes)
}

func scanCommandWALSegmentsForCleanupProof(dir string, cleanupThrough uint64, durableWALLSN uint64, maxSegmentBytes int64) ([]commandWALSegmentCleanupDecision, error) {
	if durableWALLSN < cleanupThrough {
		return nil, validateCommandWALCleanupReplayLineage(nil, cleanupThrough, durableWALLSN)
	}
	scan := newCommandWALCleanupScan(cleanupThrough, durableWALLSN, maxSegmentBytes, nil, nil)
	return scan.finish(scan.scanLockedDirectory(dir))
}

type commandWALCleanupScan struct {
	capturedJournal     *commitlog.CommandJournalCleanupSnapshot
	options             commandWALSegmentScanOptions
	maxSegmentBytes     int64
	cipher              *crypto.FrameCipher
	beforeSegment       func(string)
	lookupSealedSummary func(lane int, seq uint64, identity rootpublication.StableIdentity, fileSize int64) (commitlog.SealedCommandWALSegmentSummary, bool)
	cachedSummaryHits   uint64
	decisions           []commandWALSegmentCleanupDecision
	lineageErr          error
	hardErr             error
	closedStreamBuffer  *commitlog.CleanupReadBuffer
}

func newCommandWALCleanupScan(cleanupThrough, durableWALLSN uint64, maxSegmentBytes int64, beforeSegment func(string), captured *commitlog.CommandJournalCleanupSnapshot) *commandWALCleanupScan {
	return &commandWALCleanupScan{
		capturedJournal: captured,
		options: commandWALSegmentScanOptions{
			seenLSNs: new(commandWALSeenLSNSet), seenLSNAppliedLSN: cleanupThrough, seenLSNMax: durableWALLSN,
		},
		maxSegmentBytes: maxSegmentBytes,
		beforeSegment:   beforeSegment,
	}
}

func (s *commandWALCleanupScan) scanLockedDirectory(dir string) error {
	segments, err := listSegments(resolveStorageLayout(dir).walDir, true)
	if err != nil {
		return err
	}
	activeByLane := commandWALActiveSeqByLane(segments)
	cmdSegments := make([]logSegment, 0, len(segments))
	for _, seg := range segments {
		if !seg.valueLog && isCommandWALLaneSegment(seg) {
			cmdSegments = append(cmdSegments, seg)
		}
	}
	s.decisions = make([]commandWALSegmentCleanupDecision, 0, len(cmdSegments))
	workers := runtime.GOMAXPROCS(0)
	if s.beforeSegment != nil || len(cmdSegments) < 2 || workers <= 1 {
		for _, seg := range cmdSegments {
			if err := s.scanSegment(seg, seg.seq == activeByLane[seg.lane], nil); err != nil {
				s.hardErr = errors.Join(s.hardErr, err)
			}
		}
		return nil
	}
	if workers > len(cmdSegments) {
		workers = len(cmdSegments)
	}
	type segResult struct {
		decision          commandWALSegmentCleanupDecision
		hasDecision       bool
		cachedSummaryHits uint64
		hardErr           error
		lineageErr        error
		seenLSNs          *commandWALSeenLSNSet
	}
	results := make([]segResult, len(cmdSegments))
	var wg sync.WaitGroup
	var nextIdx atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var workerBuf *commitlog.CleanupReadBuffer
			if s.closedStreamBuffer != nil {
				workerBuf = new(commitlog.CleanupReadBuffer)
			}
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(cmdSegments) {
					return
				}
				seg := cmdSegments[idx]
				active := seg.seq == activeByLane[seg.lane]
				local := commandWALCleanupScan{
					maxSegmentBytes:     s.maxSegmentBytes,
					options:             s.options,
					capturedJournal:     s.capturedJournal,
					closedStreamBuffer:  workerBuf,
					cipher:              s.cipher,
					lookupSealedSummary: s.lookupSealedSummary,
				}
				if s.options.seenLSNs != nil {
					local.options.seenLSNs = new(commandWALSeenLSNSet)
				}
				if err := local.scanSegment(seg, active, nil); err != nil {
					local.hardErr = errors.Join(local.hardErr, err)
				}
				res := segResult{
					cachedSummaryHits: local.cachedSummaryHits,
					hardErr:           local.hardErr,
					lineageErr:        local.lineageErr,
					seenLSNs:          local.options.seenLSNs,
				}
				if len(local.decisions) == 1 {
					res.decision = local.decisions[0]
					res.hasDecision = true
				}
				results[idx] = res
			}
		}()
	}
	wg.Wait()
	for i := range results {
		res := &results[i]
		if res.hasDecision {
			s.decisions = append(s.decisions, res.decision)
		}
		s.cachedSummaryHits += res.cachedSummaryHits
		if res.hardErr != nil {
			s.hardErr = errors.Join(s.hardErr, res.hardErr)
		}
		if res.lineageErr != nil {
			s.lineageErr = errors.Join(s.lineageErr, res.lineageErr)
		}
		if s.options.seenLSNs != nil && res.seenLSNs.len() > 0 {
			if dupLSN, ok := s.options.seenLSNs.mergeFiltered(res.seenLSNs, 0, 0); !ok {
				s.lineageErr = errors.Join(s.lineageErr, fmt.Errorf("scan command WAL segment %s: %w: lsn %d", filepath.Base(cmdSegments[i].path), commitlog.ErrCommandWALDuplicateLSN, dupLSN))
			}
		}
	}
	return nil
}

// scanSegment returns only the descriptor acquisition error. Validation and
// close failures are recorded on the scan independently.
func (s *commandWALCleanupScan) scanSegment(seg logSegment, active bool, expected *rootpublication.StableIdentity) error {
	file, err := os.Open(seg.path)
	if err != nil {
		return fmt.Errorf("open command WAL segment %s: %w", filepath.Base(seg.path), err)
	}
	if !s.scanFile(seg, file, active, expected) {
		s.hardErr = errors.Join(s.hardErr, file.Close())
	}
	return nil
}

// scanFile scans this exact descriptor and reports whether it has transferred
// the handle into a deletion decision. The caller owns all other handles.
func (s *commandWALCleanupScan) scanFile(seg logSegment, file *os.File, active bool, expected *rootpublication.StableIdentity) bool {
	if s.beforeSegment != nil {
		s.beforeSegment(seg.path)
	}
	identity, identityErr := rootpublication.StableIdentityFromFile(file)
	info, statErr := file.Stat()
	if err := errors.Join(identityErr, statErr); err != nil {
		s.hardErr = errors.Join(s.hardErr, fmt.Errorf("identify command WAL segment %s: %w", filepath.Base(seg.path), err))
		return false
	}
	if expected != nil && !rootpublication.SamePhysicalIdentity(identity, *expected) {
		s.hardErr = errors.Join(s.hardErr, fmt.Errorf("%w: active command WAL segment identity changed: %s", ErrRecoveryRequired, filepath.Base(seg.path)))
		return false
	}
	if !active && s.lookupSealedSummary != nil && s.cipher == nil && s.beforeSegment == nil {
		if summary, ok := s.lookupSealedSummary(seg.lane, seg.seq, identity, info.Size()); ok &&
			summary.ContiguousLSNs && (summary.Fixed || summary.ModTime.IsZero() || info.ModTime().Equal(summary.ModTime)) {
			return s.applyCachedSummary(seg, file, info, identity, summary)
		}
	}
	readBuffer := s.closedStreamBuffer
	if active {
		readBuffer = nil
	}
	r, err := readBuffer.Open(file, commitlog.Options{
		MaxSegmentSize: commitlog.EffectiveMaxFrameSize(s.maxSegmentBytes),
		Cipher:         s.cipher,
		LaneID:         uint32(seg.lane),
		SegmentID:      uint32(seg.seq),
	})
	if err != nil {
		s.hardErr = errors.Join(s.hardErr, fmt.Errorf("open reader for command WAL segment %s: %w", filepath.Base(seg.path), err))
		return false
	}
	defer r.Close()
	logicalSize, fixed := r.FixedLogicalSize()
	if !fixed {
		logicalSize = info.Size()
	}
	scan, err := scanCommandWALSegmentReader(r, active, s.options)
	decision := commandWALSegmentCleanupDecision{
		Path: seg.path, Size: info.Size(), LogicalSize: logicalSize,
		ScannedBytes: scan.scannedBytes, Frames: scan.frames, MinLSN: scan.minLSN, MaxLSN: scan.maxLSN,
		Active: active, identity: identity, lane: seg.lane, seq: seg.seq, generationKnown: true,
	}
	if err != nil {
		decision.Error = err.Error()
		s.decisions = append(s.decisions, decision)
		wrapped := fmt.Errorf("scan command WAL segment %s: %w", filepath.Base(seg.path), err)
		if errors.Is(err, commitlog.ErrCommandWALDuplicateLSN) {
			s.lineageErr = errors.Join(s.lineageErr, wrapped)
		} else {
			s.hardErr = errors.Join(s.hardErr, wrapped)
		}
		return false
	}
	// Only positive whole-container validation can admit an empty fixed
	// segment. Empty streams and legacy/unrecognized files stay retained.
	if !scan.typed && !scan.emptyFixed {
		return false
	}
	decision.Covered = scan.maxLSN <= s.options.seenLSNAppliedLSN
	if decision.Covered && !decision.Active {
		// A rotation since proof capture can leave a sealed, covered file in
		// the protected suffix. Validate it as sealed, then release its reader.
		if s.capturedJournal != nil && decision.protectedByCapture(s.capturedJournal) {
			decision.Active = true
		} else {
			decision.file = file
		}
	}
	s.decisions = append(s.decisions, decision)
	return decision.file != nil
}

func (s *commandWALCleanupScan) applyCachedSummary(
	seg logSegment,
	file *os.File,
	info os.FileInfo,
	identity rootpublication.StableIdentity,
	summary commitlog.SealedCommandWALSegmentSummary,
) bool {
	s.cachedSummaryHits++
	if s.options.seenLSNs != nil && summary.Frames > 0 && summary.MinLSN > 0 && summary.MaxLSN >= summary.MinLSN {
		first := summary.MinLSN
		last := summary.MaxLSN
		if s.options.seenLSNAppliedLSN != 0 && first <= s.options.seenLSNAppliedLSN {
			first = s.options.seenLSNAppliedLSN + 1
		}
		if s.options.seenLSNMax != 0 && last > s.options.seenLSNMax {
			last = s.options.seenLSNMax
		}
		if first <= last {
			if _, ok := s.options.seenLSNs.addRange(first, last); !ok {
				s.lineageErr = errors.Join(s.lineageErr, fmt.Errorf("scan command WAL segment %s: %w", filepath.Base(seg.path), commitlog.ErrCommandWALDuplicateLSN))
			}
		}
	}
	if !summary.Typed && !summary.EmptyFixed {
		return false
	}
	decision := commandWALSegmentCleanupDecision{
		Path: seg.path, Size: info.Size(), LogicalSize: summary.LogicalSize,
		ScannedBytes: 0, Frames: summary.Frames, MinLSN: summary.MinLSN, MaxLSN: summary.MaxLSN,
		Active: false, identity: identity, lane: seg.lane, seq: seg.seq, generationKnown: true,
	}
	decision.Covered = summary.MaxLSN <= s.options.seenLSNAppliedLSN
	if decision.Covered {
		if s.capturedJournal != nil && decision.protectedByCapture(s.capturedJournal) {
			decision.Active = true
		} else {
			decision.file = file
		}
	}
	s.decisions = append(s.decisions, decision)
	return decision.file != nil
}

func (s *commandWALCleanupScan) finish(err error) ([]commandWALSegmentCleanupDecision, error) {
	if err == nil {
		s.lineageErr = errors.Join(s.lineageErr, validateCommandWALCleanupReplayLineage(s.options.seenLSNs, s.options.seenLSNAppliedLSN, s.options.seenLSNMax))
	}
	if err == nil && s.hardErr == nil && s.lineageErr == nil {
		return s.decisions, nil
	}
	s.hardErr = errors.Join(s.hardErr, closeCommandWALCleanupDecisions(s.decisions))
	hardErr := commandWALCleanupWithHardError(err, s.hardErr)
	if hardErr == nil {
		return s.decisions, errors.Join(errDurableWALCleanupProofUnavailable, s.lineageErr)
	}
	// A missing or duplicate frame is an unavailable proof, but must
	// never hide an unrelated I/O, namespace, or corruption error.
	return s.decisions, errors.Join(hardErr, s.lineageErr)
}

// validateCommandWALCleanupReplayLineage proves that every LSN which the
// oldest recoverable root may need is still present exactly once. Frames at
// or below cleanupThrough are already represented by every durable root and
// may legitimately be sparse after earlier multi-lane cleanup batches.
func validateCommandWALCleanupReplayLineage(seenLSNs *commandWALSeenLSNSet, cleanupThrough uint64, durableWALLSN uint64) error {
	if durableWALLSN < cleanupThrough {
		return fmt.Errorf("%w: durable WAL LSN %d is behind cleanup frontier %d", ErrCommandWALAppliedLSNNonContig, durableWALLSN, cleanupThrough)
	}
	if durableWALLSN == cleanupThrough {
		return nil
	}
	want := durableWALLSN - cleanupThrough
	have := seenLSNs.len()
	if have != want {
		return fmt.Errorf("%w: retained replay range [%d,%d] has %d complete frames, want %d", ErrCommandWALAppliedLSNNonContig, cleanupThrough+1, durableWALLSN, have, want)
	}
	return nil
}

func removeCoveredCommandWALSegments(decisions []commandWALSegmentCleanupDecision) ([]commandWALSegmentCleanupDecision, error) {
	return removeCoveredCommandWALSegmentsWithRegistry(decisions, nil)
}

func removeCoveredCommandWALSegmentsWithRegistry(decisions []commandWALSegmentCleanupDecision, registry *rootpublication.IdentityPinRegistry) ([]commandWALSegmentCleanupDecision, error) {
	if registry == nil {
		return removeCoveredCommandWALSegmentsWithRegistries(decisions, nil)
	}
	return removeCoveredCommandWALSegmentsWithRegistries(decisions, []*rootpublication.IdentityPinRegistry{registry})
}

func removeCoveredCommandWALSegmentsWithRegistries(decisions []commandWALSegmentCleanupDecision, registries []*rootpublication.IdentityPinRegistry) (_ []commandWALSegmentCleanupDecision, retErr error) {
	defer func() {
		if closeErr := closeCommandWALCleanupDecisions(decisions); closeErr != nil {
			retErr = errors.Join(retErr, closeErr)
		}
	}()
	type cleanupLease struct {
		decision int
		leases   []*rootpublication.IdentityDeleteLease
	}
	leases := make([]cleanupLease, 0, len(decisions))
	abortEntry := func(entry cleanupLease) {
		for _, l := range entry.leases {
			if l != nil {
				l.Abort()
			}
		}
	}
	abortLeases := func() {
		for i := range leases {
			abortEntry(leases[i])
		}
	}
	for i := range decisions {
		decision := &decisions[i]
		if !decision.Covered || decision.Active {
			continue
		}
		current, err := os.Open(decision.Path)
		if err != nil {
			decision.Error = err.Error()
			abortLeases()
			return decisions, errors.Join(ErrRecoveryRequired, fmt.Errorf("reopen command WAL cleanup target %s: %w", filepath.Base(decision.Path), err))
		}
		currentIdentity, identityErr := rootpublication.StableIdentityFromFile(current)
		closeErr := current.Close()
		if identityErr != nil {
			decision.Error = identityErr.Error()
			abortLeases()
			return decisions, identityErr
		}
		if closeErr != nil {
			decision.Error = closeErr.Error()
			abortLeases()
			return decisions, closeErr
		}
		if decision.file == nil || !rootpublication.SamePhysicalIdentity(decision.identity, currentIdentity) {
			err := errors.Join(ErrRecoveryRequired, fmt.Errorf("command WAL cleanup target identity changed: %s", filepath.Base(decision.Path)))
			decision.Error = err.Error()
			abortLeases()
			return decisions, err
		}
		var entryLeases []*rootpublication.IdentityDeleteLease
		for _, registry := range registries {
			if registry == nil {
				continue
			}
			lease, err := registry.BeginDeleteAt(decision.identity, filepath.Clean(decision.Path))
			if err != nil {
				for _, acquired := range entryLeases {
					acquired.Abort()
				}
				decision.Pinned = errors.Is(err, rootpublication.ErrResourcePinned)
				decision.Error = err.Error()
				abortLeases()
				return decisions, err
			}
			entryLeases = append(entryLeases, lease)
		}
		leases = append(leases, cleanupLease{decision: i, leases: entryLeases})
	}
	// The scan handles keep the discovered physical objects alive while every
	// deletion lease is acquired. Close those handles before the final pathname
	// revalidation and unlink: Windows forbids removing an otherwise-closed WAL
	// segment while our own scan handle remains open. Closing the handle here is
	// safe because the next loop reopens the pathname and compares its physical
	// identity immediately before each namespace mutation.
	for _, entry := range leases {
		decision := &decisions[entry.decision]
		file := decision.file
		decision.file = nil
		if file == nil {
			err := errors.Join(ErrRecoveryRequired, fmt.Errorf("command WAL cleanup target lost scan handle: %s", filepath.Base(decision.Path)))
			decision.Error = err.Error()
			abortLeases()
			return decisions, err
		}
		if err := file.Close(); err != nil {
			decision.Error = err.Error()
			abortLeases()
			return decisions, err
		}
	}
	if len(leases) > 1 && !durabilitycut.Enabled() {
		type unlinkResult struct {
			err     error
			removed bool
		}
		results := make([]unlinkResult, len(leases))
		wCount := min(len(leases), 4)
		var nextIdx atomic.Int64
		var wg sync.WaitGroup
		wg.Add(wCount)
		for w := 0; w < wCount; w++ {
			go func() {
				defer wg.Done()
				for {
					leaseIndex := int(nextIdx.Add(1) - 1)
					if leaseIndex >= len(leases) {
						return
					}
					decision := &decisions[leases[leaseIndex].decision]
					current, openErr := os.Open(decision.Path)
					if openErr != nil {
						results[leaseIndex].err = errors.Join(ErrRecoveryRequired, fmt.Errorf("revalidate command WAL cleanup target %s: %w", filepath.Base(decision.Path), openErr))
						continue
					}
					currentIdentity, identityErr := rootpublication.StableIdentityFromFile(current)
					closeErr := current.Close()
					if identityErr != nil || closeErr != nil || !rootpublication.SamePhysicalIdentity(decision.identity, currentIdentity) {
						revalidateErr := errors.Join(identityErr, closeErr)
						if revalidateErr == nil {
							revalidateErr = fmt.Errorf("command WAL cleanup target identity changed: %s", filepath.Base(decision.Path))
						}
						results[leaseIndex].err = errors.Join(ErrRecoveryRequired, revalidateErr)
						continue
					}
					removeErr := removeCommandWALSegmentWithRetry(decision.Path)
					if removeErr != nil && !os.IsNotExist(removeErr) {
						results[leaseIndex].err = removeErr
						continue
					}
					results[leaseIndex].removed = true
				}
			}()
		}
		wg.Wait()
		var firstErr error
		var recoveryErr error
		for leaseIndex := range leases {
			entry := &leases[leaseIndex]
			decision := &decisions[entry.decision]
			res := results[leaseIndex]
			if res.err != nil {
				decision.Error = res.err.Error()
				abortEntry(*entry)
				entry.leases = nil
				if firstErr == nil {
					firstErr = res.err
				} else if recoveryErr == nil && !errors.Is(firstErr, ErrRecoveryRequired) && errors.Is(res.err, ErrRecoveryRequired) {
					recoveryErr = res.err
				}
				continue
			}
			for _, l := range entry.leases {
				if l != nil {
					l.CommitDeleted()
				}
			}
			entry.leases = nil
			decision.Removed = res.removed
		}
		if recoveryErr != nil {
			firstErr = errors.Join(firstErr, recoveryErr)
		}
		return decisions, firstErr
	}
	for leaseIndex := range leases {
		entry := &leases[leaseIndex]
		decision := &decisions[entry.decision]
		if err := durabilitycut.EmitPath(durabilitycut.BeforeWALOrAssetUnlink, durabilitycut.ResourceCommandWAL, "", decision.Path); err != nil {
			decision.Error = err.Error()
			for i := leaseIndex; i < len(leases); i++ {
				abortEntry(leases[i])
			}
			return decisions, err
		}
		current, openErr := os.Open(decision.Path)
		if openErr != nil {
			decision.Error = openErr.Error()
			for i := leaseIndex; i < len(leases); i++ {
				abortEntry(leases[i])
			}
			return decisions, errors.Join(ErrRecoveryRequired, fmt.Errorf("revalidate command WAL cleanup target %s: %w", filepath.Base(decision.Path), openErr))
		}
		currentIdentity, identityErr := rootpublication.StableIdentityFromFile(current)
		closeErr := current.Close()
		if identityErr != nil || closeErr != nil || !rootpublication.SamePhysicalIdentity(decision.identity, currentIdentity) {
			revalidateErr := errors.Join(identityErr, closeErr)
			if revalidateErr == nil {
				revalidateErr = fmt.Errorf("command WAL cleanup target identity changed: %s", filepath.Base(decision.Path))
			}
			decision.Error = revalidateErr.Error()
			for i := leaseIndex; i < len(leases); i++ {
				abortEntry(leases[i])
			}
			return decisions, errors.Join(ErrRecoveryRequired, revalidateErr)
		}
		removeErr := removeCommandWALSegmentWithRetry(decision.Path)
		if removeErr != nil && !os.IsNotExist(removeErr) {
			decision.Error = removeErr.Error()
			for i := leaseIndex; i < len(leases); i++ {
				abortEntry(leases[i])
			}
			return decisions, removeErr
		}
		for _, l := range entry.leases {
			if l != nil {
				l.CommitDeleted()
			}
		}
		entry.leases = nil
		after := durabilitycut.Event{
			Point:    durabilitycut.AfterWALOrAssetUnlink,
			Resource: durabilitycut.ResourceCommandWAL,
			Path:     decision.Path,
		}
		if removeErr == nil {
			after.Namespace = durabilitycut.NamespaceUnlink
			after.OldPath = decision.Path
		}
		// Preserve the completed namespace mutation in the returned decisions
		// even when the post-unlink observer reports a simulated crash cut.
		decision.Removed = true
		if err := durabilitycut.Emit(after); err != nil {
			decision.Error = err.Error()
			for i := leaseIndex + 1; i < len(leases); i++ {
				abortEntry(leases[i])
			}
			if removeErr == nil {
				return decisions, errors.Join(err, ErrRecoveryRequired)
			}
			return decisions, err
		}
	}
	return decisions, nil
}

func closeCommandWALCleanupDecisions(decisions []commandWALSegmentCleanupDecision) error {
	var err error
	for i := range decisions {
		if decisions[i].file != nil {
			err = errors.Join(err, decisions[i].file.Close())
			decisions[i].file = nil
		}
	}
	return err
}

var commandWALSegmentRemoveFn = os.Remove

const (
	commandWALSegmentRemoveWindowsAttempts = 40
	commandWALSegmentRemoveWindowsBackoff  = 25 * time.Millisecond
)

func removeCommandWALSegmentWithRetry(path string) error {
	return removeCommandWALSegmentWithRetryPolicy(
		path,
		runtime.GOOS == "windows",
		commandWALSegmentRemoveWindowsAttempts,
		commandWALSegmentRemoveWindowsBackoff,
		commandWALSegmentRemoveFn,
		time.Sleep,
	)
}

func removeCommandWALSegmentWithRetryPolicy(
	path string,
	retryTransient bool,
	maxAttempts int,
	backoff time.Duration,
	removeFn func(string) error,
	sleepFn func(time.Duration),
) error {
	if removeFn == nil {
		removeFn = os.Remove
	}
	if !retryTransient || maxAttempts <= 1 {
		return removeFn(path)
	}
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = removeFn(path)
		if err == nil || os.IsNotExist(err) {
			return err
		}
		if attempt+1 < maxAttempts && sleepFn != nil && backoff > 0 {
			sleepFn(backoff)
		}
	}
	return err
}
