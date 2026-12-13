package db

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/freelist"
	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/leafrefscan"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/primaryarena"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

type durablePagerSinkV1 struct{ pager *pager.Pager }

var _ freelist.CandidatePageWriterV1 = durablePagerSinkV1{}

var (
	errDurableRootCandidateStale = errors.New("durable-root candidate base changed")
)

const maxDurableRootPreMetaRetriesV1 = 64

// Retain hard cleanup outcomes through the original preborn resource receipt.
func (db *DB) retainResourceCleanupError(err error) error {
	if err != nil && db != nil {
		db.retainOriginalCleanupError(err)
	}
	return err
}

func (db *DB) releaseCapturedRootResources(resources *rootpublication.StableResourceSet) error {
	return db.retainResourceCleanupError(resources.ReleaseWithError())
}

// Deferred disposal can fail after Freeze. Dispose that SAME nonnil result
// before returning an error; a physical refusal retains its original charge
// and payload through the DB's existing error graph.
func (db *DB) finishResourceCapture(result **rootpublication.StableResourceSet, retErr *error) {
	if *retErr == nil || *result == nil {
		return
	}
	original := *result
	*result = nil
	*retErr = errors.Join(*retErr, db.releaseCapturedRootResources(original))
}

func (db *DB) replaceDurableRootManifestResourcesV1(base, manifest *rootpublication.StableResourceSet) (result *rootpublication.StableResourceSet, retErr error) {
	defer db.finishResourceCapture(&result, &retErr)
	metadata := base.MetadataOwner()
	if metadata == nil {
		metadata = manifest.MetadataOwner()
	}
	if metadata != nil {
		admitted, err := rootpublication.ImportStableResourceSetMetadata(metadata, base)
		if err != nil {
			return nil, err
		}
		base = admitted
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(base)
		admitted, err = rootpublication.ImportStableResourceSetMetadata(metadata, manifest)
		if err != nil {
			return nil, err
		}
		manifest = admitted
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(manifest)
	}
	withoutManifest, err := rootpublication.CloneStableResourceSetExcludingKinds(base, rootpublication.ResourceOuterLeafManifest)
	if err != nil {
		return nil, err
	}
	manifestClone, err := rootpublication.CloneStableResourceSetExcludingKinds(manifest)
	if err != nil {
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(withoutManifest)
		return nil, err
	}
	var builder *rootpublication.StableResourceSetBuilder
	if metadata == nil {
		builder = rootpublication.NewStableResourceSetBuilder()
	} else {
		builder, err = rootpublication.NewStableResourceSetBuilderWithMetadata(metadata)
		if err != nil {
			defer func(original *rootpublication.StableResourceSet) {
				retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
			}(withoutManifest)
			defer func(original *rootpublication.StableResourceSet) {
				retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
			}(manifestClone)
			return nil, err
		}
	}
	if err := builder.Merge(withoutManifest); err != nil {
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(withoutManifest)
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(manifestClone)
		defer func() { retErr = errors.Join(retErr, db.retainResourceCleanupError(builder.AbandonWithError())) }()
		return nil, err
	}
	if err := builder.Merge(manifestClone); err != nil {
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(manifestClone)
		defer func() { retErr = errors.Join(retErr, db.retainResourceCleanupError(builder.AbandonWithError())) }()
		return nil, err
	}
	replaced, err := builder.Freeze()
	if err != nil {
		defer func() { retErr = errors.Join(retErr, db.retainResourceCleanupError(builder.AbandonWithError())) }()
		return nil, err
	}
	return replaced, nil
}

func (db *DB) replaceDurableRootPairManifestResourcesV1(current, older, manifest *rootpublication.StableResourceSet) (*rootpublication.StableResourceSet, *rootpublication.StableResourceSet, error) {
	replacedCurrent, err := db.replaceDurableRootManifestResourcesV1(current, manifest)
	if err != nil {
		return nil, nil, err
	}
	if older == nil {
		return replacedCurrent, nil, nil
	}
	replacedOlder, err := db.replaceDurableRootManifestResourcesV1(older, manifest)
	if err != nil {
		return nil, nil, errors.Join(err, db.releaseCapturedRootResources(replacedCurrent))
	}
	return replacedCurrent, replacedOlder, nil
}

func stableResourceSetHasKindV1(resources *rootpublication.StableResourceSet, kind rootpublication.ResourceKind) bool {
	if resources == nil {
		return false
	}
	return resources.HasKind(kind)
}

func (db *DB) prepareDurableRootManifestResourcesV1(candidate *leafGenerationManifest, current, older *rootpublication.StableResourceSet) (persistedResult *leafGenerationManifest, currentResult *rootpublication.StableResourceSet, olderResult *rootpublication.StableResourceSet, retErr error) {
	defer func() {
		db.finishResourceCapture(&currentResult, &retErr)
		db.finishResourceCapture(&olderResult, &retErr)
		if retErr != nil {
			persistedResult = nil
		}
	}()
	if db == nil || candidate == nil || db.leafGenerationManifestStore == nil {
		return nil, nil, nil, fmt.Errorf("%w: DB has no outer-leaf generation manifest producer", rootpublication.ErrUnresolvedResource)
	}
	if db.leafGenerationManifestStore.mode == leafGenerationManifestCompatibility {
		if stableResourceSetHasKindV1(current, rootpublication.ResourceOuterLeafManifest) || stableResourceSetHasKindV1(older, rootpublication.ResourceOuterLeafManifest) {
			return nil, nil, nil, fmt.Errorf("%w: compatibility manifest cannot replace exact durable-root authority", rootpublication.ErrResourceConflict)
		}
		persisted := candidate.clone()
		if err := db.persistLeafGenerationManifestAndRecordLengthIndexes(persisted, nil); err != nil {
			return nil, nil, nil, err
		}
		return persisted, current, older, nil
	}
	if db.leafGenerationManifestStore.mode != leafGenerationManifestStable {
		return nil, nil, nil, fmt.Errorf("%w: unsupported leaf-generation manifest replacement mode", rootpublication.ErrNamespacePersistenceUnsupported)
	}
	closure, persisted, err := db.prepareLeafGenerationManifestStableCandidate(candidate)
	if err != nil {
		return nil, nil, nil, err
	}
	// Retain the immutable revision on failure: recovery may select a root whose
	// exact resource closure names it after the durable-meta write begins.
	defer func() { retErr = errors.Join(retErr, closure.ReleaseWithError()) }()
	manifestResources, err := closure.TakeStableResources()
	if err != nil {
		return nil, nil, nil, err
	}
	replacedCurrent, replacedOlder, err := db.replaceDurableRootPairManifestResourcesV1(current, older, manifestResources)
	err = errors.Join(err, db.releaseCapturedRootResources(manifestResources))
	if err == nil {
		err = errors.Join(db.releaseCapturedRootResources(current), db.releaseCapturedRootResources(older))
	}
	if err != nil {
		return nil, nil, nil, errors.Join(err, db.releaseCapturedRootResources(replacedCurrent), db.releaseCapturedRootResources(replacedOlder))
	}
	return persisted, replacedCurrent, replacedOlder, nil
}

func (sink durablePagerSinkV1) WritePage(pageID uint64, image []byte) error {
	if sink.pager == nil {
		return errors.New("missing durable pager")
	}
	return sink.pager.Write(pageID, image)
}

func (sink durablePagerSinkV1) WriteCandidatePageV1(pageID uint64, view freelist.CandidatePageViewV1) error {
	if sink.pager == nil {
		return errors.New("missing durable pager")
	}
	return freelist.WriteCandidatePageToPagerV1(sink.pager, pageID, view)
}

type durableRootRuntimeV1 struct {
	primary        *primaryDurableRuntimeV5
	dataCompletion primaryDataCompletionV6
	meta           page.DurableMetaV1
	record         rootpublication.DurableRootRecordV1
	manifest       *rootpublication.DependencyManifestV1
	slot           uint64
	slotCommit     [2]uint64
	slotResources  [2]*rootpublication.StableResourceSet
	slotMeta       [2]page.DurableMetaV1
	slotRecord     [2]rootpublication.DurableRootRecordV1
	pending        *durableRootPublishCandidateV1
	ambiguous      []*durableRootPublishCandidateV1
}

// durableRootPublishCandidateV1 owns every identity and allocator reservation
// needed to retry one exact pre-meta publication. It is immutable after
// preparation except for the retry reuse capability and phase markers. The
// capability is refreshed immediately before a retry while durablePublishMu
// and the root-reuse admission gate are held; phase markers only move forward.
type durableRootPublishCandidateV1 struct {
	disposalMu         sync.Mutex
	disposalErr        error
	disposalFailure    originalDBCleanupFailure
	metadata           *retainedalloc.Owner
	metadataCharge     uint64
	generationBorrowed bool
	db                 *DB
	idx                *indexGen
	base               durableRootRuntimeV1
	next               page.MetaPageBody
	resources          *rootpublication.StableResourceSet
	manifest           *rootpublication.DependencyManifestV1
	prepared           *freelist.PreparedCOWCandidateV1
	capability         freelist.ReuseCapability
	token              *rootpublication.StableResourceToken
	record             rootpublication.DurableRootRecordV1
	meta               page.DurableMetaV1
	target             uint64

	materialized          bool
	metaMutated           bool
	released              bool
	dependenciesPreSynced bool
}

func (candidate *durableRootPublishCandidateV1) release() error {
	if candidate == nil {
		return nil
	}
	candidate.disposalMu.Lock()
	if candidate.released {
		err := candidate.disposalErr
		candidate.disposalMu.Unlock()
		return err
	}
	candidate.released = true
	first := candidate.resources.ReleaseWithError()
	if first == nil {
		candidate.resources = nil
	}
	if err := candidate.token.ReleaseWithError(); err != nil {
		if first == nil {
			first = err
		}
	} else {
		candidate.token = nil
	}
	if first != nil {
		candidate.disposalFailure.payload = candidate
		candidate.disposalFailure.retainCause(0, first)
		candidate.disposalErr = &candidate.disposalFailure
		if candidate.metadata != nil {
			candidate.metadata.CleanupFailed()
		}
		err, db := candidate.disposalErr, candidate.db
		candidate.disposalMu.Unlock()
		if db != nil {
			db.retainOriginalCleanupError(err)
		}
		return err
	}
	candidate.manifest.ReleaseOwnedMetadataV1()
	candidate.manifest = nil
	candidate.base = durableRootRuntimeV1{}
	candidate.prepared = nil
	owner, charge := candidate.metadata, candidate.metadataCharge
	idx, borrowed := candidate.idx, candidate.generationBorrowed
	candidate.metadata, candidate.metadataCharge = nil, 0
	candidate.idx, candidate.db, candidate.generationBorrowed = nil, nil, false
	var generationOwner *retainedalloc.Owner
	var generationCharge uint64
	var generationErr error
	if borrowed {
		generationOwner, generationCharge, generationErr = idx.releaseWrapperBorrowCompletionV6(nil, nil)
	}
	idx = nil
	candidate.disposalMu.Unlock()
	candidate = nil
	if owner != nil {
		owner.RemovePending(charge)
	}
	if generationCharge != 0 {
		generationOwner.RemovePending(generationCharge)
	}
	return generationErr
}

func durableRootCandidateIDV1(current durableRootRuntimeV1, next page.MetaPageBody) freelist.CandidateIDV1 {
	var material [88]byte
	binary.LittleEndian.PutUint64(material[0:8], current.record.Freelist.GenerationID+1)
	binary.LittleEndian.PutUint64(material[8:16], next.CommitSeq)
	binary.LittleEndian.PutUint64(material[16:24], next.UserRootPageID)
	binary.LittleEndian.PutUint64(material[24:32], next.SystemRootPageID)
	binary.LittleEndian.PutUint64(material[32:40], next.AppliedCommandLSN)
	binary.LittleEndian.PutUint64(material[40:48], next.MaxEntryRevision)
	copy(material[48:80], current.meta.RootRecordDigest[:])
	binary.LittleEndian.PutUint64(material[80:88], current.slot)
	digest := sha256.Sum256(material[:])
	var candidate freelist.CandidateIDV1
	copy(candidate[:], digest[:len(candidate)])
	return candidate
}

func oldestRecoverableSlotCommitV1(commits [2]uint64) (uint64, error) {
	oldest := uint64(0)
	for _, commit := range commits {
		if commit != 0 && (oldest == 0 || commit < oldest) {
			oldest = commit
		}
	}
	if oldest == 0 {
		return 0, errors.New("durable root has no recoverable slot")
	}
	return oldest, nil
}

func (db *DB) durableRootReuseCapabilityV1(current durableRootRuntimeV1) (freelist.ReuseCapability, error) {
	oldest, err := oldestRecoverableSlotCommitV1(current.slotCommit)
	if err != nil {
		return freelist.ReuseCapability{}, err
	}
	if current.primary != nil {
		for _, seq := range current.primary.dataFloor {
			if seq != 0 && seq < oldest {
				oldest = seq
			}
		}
	}
	return freelist.NewReuseCapability(oldest, db.MinPinnedSnapshotCommitSeq(), 0)
}

// durableRootReuseCapabilityForPublishV1 derives the reuse capability while
// durablePublishMu is held without taking rootReuseMu.Lock(), avoiding reader
// stop-the-world stalls on hot mixed read/write paths.
func (db *DB) durableRootReuseCapabilityForPublishV1(current durableRootRuntimeV1) (freelist.ReuseCapability, error) {
	oldest, err := oldestRecoverableSlotCommitV1(current.slotCommit)
	if err != nil {
		return freelist.ReuseCapability{}, err
	}
	if current.primary != nil {
		for _, seq := range current.primary.dataFloor {
			if seq != 0 && seq < oldest {
				oldest = seq
			}
		}
	}
	var visibleFloor uint64
	if state := db.state.Load(); state != nil {
		visibleFloor = state.primaryRetentionCommitV5()
	}
	return freelist.NewReuseCapability(oldest, db.minPinnedSnapshotCommitSeqForDurablePublish(visibleFloor), 0)
}

func durableManifestFromResourcesV1(resources *rootpublication.StableResourceSet) (*rootpublication.DependencyManifestV1, error) {
	manifest, _, err := durableManifestFromResourcesV1WithWork(resources)
	return manifest, err
}

func durableManifestFromResourcesV1WithWork(resources *rootpublication.StableResourceSet) (*rootpublication.DependencyManifestV1, rootpublication.DependencyManifestBuildWorkV1, error) {
	if resources == nil {
		return rootpublication.NewDependencyManifestV1WithWork(nil)
	}
	return resources.DependencyManifestV1()
}

func (db *DB) durableManifestFromResourcesV1WithStats(resources *rootpublication.StableResourceSet) (*rootpublication.DependencyManifestV1, error) {
	started := time.Now()
	manifest, work, err := durableManifestFromResourcesV1WithWork(resources)
	db.durableRootManifestBuildCount.Add(1)
	db.durableRootManifestBuildNs.Add(uint64(time.Since(started)))
	db.durableRootManifestEntriesSeen.Add(work.EntriesVisited)
	db.durableRootManifestEntriesEncoded.Add(work.EntriesEncoded)
	db.durableRootManifestBytesEncoded.Add(work.BytesEncoded)
	return manifest, err
}

func durableRootSlotAuxiliaryPagesV1(meta page.DurableMetaV1, record rootpublication.DurableRootRecordV1) ([]uint64, error) {
	if meta.CommitSeq == 0 && record.CommitSeq == 0 {
		return nil, nil
	}
	if record.Directory.RootPageID != 0 {
		if meta.CommitSeq == 0 || record.CommitSeq != meta.CommitSeq || meta.RootRecordPageID < 2 || meta.RootRecordPageID >= record.TotalPages || record.Directory.RootPageID < 2 || record.Directory.RootPageID >= record.TotalPages || record.Manifest != (rootpublication.DependencyManifestRefV1{}) {
			return nil, errors.New("invalid dependency-directory slot auxiliary inventory")
		}
		// Shared directory subtrees are retired by changed-path COW updates,
		// never as a contiguous manifest extent when a slot is overwritten.
		return []uint64{meta.RootRecordPageID}, nil
	}
	if meta.CommitSeq == 0 || record.CommitSeq != meta.CommitSeq || meta.RootRecordPageID < 2 || record.Manifest.FirstPageID < 2 || record.Manifest.PageCount == 0 {
		return nil, errors.New("incomplete durable-root slot auxiliary inventory")
	}
	lastManifestPage := record.Manifest.FirstPageID + uint64(record.Manifest.PageCount) - 1
	if lastManifestPage < record.Manifest.FirstPageID || lastManifestPage >= record.TotalPages || meta.RootRecordPageID >= record.TotalPages {
		return nil, errors.New("durable-root slot auxiliary inventory outside durable extent")
	}
	pages := make([]uint64, 0, int(record.Manifest.PageCount)+1)
	for pageID := record.Manifest.FirstPageID; pageID <= lastManifestPage; pageID++ {
		pages = append(pages, pageID)
	}
	pages = append(pages, meta.RootRecordPageID)
	return pages, nil
}

// appendDurableRootSlotRetirementsV1 separates a slot's manifest from its
// root record. Recovery validates the immediate parent of each selectable slot,
// so the record remains reachable through its surviving successor's actual
// commit sequence, which may skip logical commits between durable seals.
func appendDurableRootSlotRetirementsV1(retirements []freelist.COWRetirementV1, meta page.DurableMetaV1, record, successor rootpublication.DurableRootRecordV1) ([]freelist.COWRetirementV1, error) {
	pages, err := durableRootSlotAuxiliaryPagesV1(meta, record)
	if err != nil || len(pages) == 0 {
		return retirements, err
	}
	if manifest := pages[:len(pages)-1]; len(manifest) != 0 {
		retirements = append(retirements, freelist.COWRetirementV1{PageIDs: manifest, LastReachableCommitSeq: meta.CommitSeq})
	}
	lastReachable := meta.CommitSeq
	if successor.ParentRecordPageID == meta.RootRecordPageID {
		lastReachable = max(lastReachable, successor.CommitSeq)
	}
	return append(retirements, freelist.COWRetirementV1{PageIDs: pages[len(pages)-1:], LastReachableCommitSeq: lastReachable}), nil
}

func (db *DB) projectedValueLogReferencesV1(next page.MetaPageBody, delta *valueLogRefDelta) (_ map[uint32]struct{}, _ bool, retErr error) {
	// Logical counts alone cannot describe raw outer-leaf dependencies. The
	// bounded reuse planner composes them explicitly when it has certified
	// predecessor/current-segment evidence; every fallback must scan the full
	// candidate closure.
	if db.indexOuterLeavesInValueLog || delta != nil && delta.outerLeafDependencyReuse {
		return nil, false, nil
	}
	return db.projectedLogicalValueLogReferencesV1(next, delta)
}

func (db *DB) projectedLogicalValueLogReferencesV1(next page.MetaPageBody, delta *valueLogRefDelta) (_ map[uint32]struct{}, _ bool, retErr error) {
	// The persisted tracker projects logical ValuePtr counts. Raw outer-leaf
	// LogRecordRef dependencies are composed separately by the bounded
	// predecessor/current-segment plan below.
	tracker := db.valueLogRefTracker
	if tracker == nil {
		return nil, false, nil
	}
	tracker.mu.RLock()
	// The reachability tracker follows the visible root, not the last stable
	// meta slot. Once root publication is activated several visible generations
	// may legitimately be queued behind one durable generation. The candidate's
	// predecessor sequence is the exact projection base and avoids sampling
	// db.meta under a second lock while the tracker is pinned.
	expectedBaseCommitSeq := next.CommitSeq - 1
	if !tracker.valid || tracker.commitSeq != expectedBaseCommitSeq {
		tracker.mu.RUnlock()
		return nil, false, nil
	}
	counts := tracker.counts.toMap()
	tracker.mu.RUnlock()

	if delta == nil {
		if next.UserRootPageID != db.durableRoot.record.UserRootPageID || next.SystemRootPageID != db.durableRoot.record.SystemRootPageID {
			return nil, false, nil
		}
	} else if err := delta.forEachChange(func(fileID uint32, change int64) error {
		current := counts[fileID]
		switch {
		case change > 0:
			if uint64(change) > ^uint64(0)-current {
				return fmt.Errorf("value-log dependency count overflow for file %d", fileID)
			}
			counts[fileID] = current + uint64(change)
		case change < 0:
			decrement := uint64(-change)
			if decrement > current {
				return fmt.Errorf("value-log dependency count underflow for file %d: have=%d decrement=%d", fileID, current, decrement)
			}
			if decrement == current {
				delete(counts, fileID)
			} else {
				counts[fileID] = current - decrement
			}
		}
		return nil
	}); err != nil {
		return nil, false, err
	}

	references := make(map[uint32]struct{}, len(counts))
	for fileID, count := range counts {
		if count != 0 {
			references[fileID] = struct{}{}
		}
	}
	return references, true, nil
}

// candidateValueLogRefCountsV1 is exact logical-count evidence from the same
// full closure scan used to capture a candidate's resources. It is private to
// that candidate; preparation must never advance the live tracker.
type candidateValueLogRefCountsV1 struct {
	metadata       *retainedalloc.Owner
	metadataCharge uint64
	incarnation    valueLogRefIncarnation
	idx            *indexGen
	commitSeq      uint64
	userRootID     uint64
	systemRootID   uint64
	counts         valueLogRefCounts
	rawCounts      valueLogRefCounts
	rawEligible    bool
}

func (db *DB) scanCandidateValueLogReferencesV1(idx *indexGen, next page.MetaPageBody, valueLogPublicationLocked bool) (map[uint32]struct{}, error) {
	return db.scanCandidateValueLogReferencesWithCountsV1(idx, next, valueLogPublicationLocked, nil)
}

func (db *DB) scanCandidateValueLogReferencesWithCountsV1(idx *indexGen, next page.MetaPageBody, valueLogPublicationLocked bool, scanned *candidateValueLogRefCountsV1) (map[uint32]struct{}, error) {
	return db.scanCandidateValueLogReferencesWithCountsAndLimitsV1(idx, next, valueLogPublicationLocked, scanned, nil)
}

func (db *DB) scanCandidateValueLogReferencesWithCountsAndLimitsV1(idx *indexGen, next page.MetaPageBody, valueLogPublicationLocked bool, scanned *candidateValueLogRefCountsV1, limits *PreparedRootPublicationLimits) (map[uint32]struct{}, error) {
	var snapshot *Snapshot
	if valueLogPublicationLocked {
		snapshot = db.acquireSnapshotWithValueLogPublicationLockHeld()
	} else {
		snapshot = db.AcquireSnapshot()
	}
	if snapshot == nil {
		// Command-WAL recovery publishes roots before Open installs the first
		// public snapshot view. Build the same bounded candidate projection from
		// the already-recovered index and the manager's registered file set.
		// This fallback is recovery-only: once visible state exists, a failed
		// AcquireSnapshot must continue to fail closed rather than bypass its
		// publication and shutdown guards.
		if db.state.Load() != nil || db.valueLogManager == nil {
			return nil, errors.New("capture candidate dependency snapshot")
		}
		set, err := db.currentValueLogSetForPublication(limits)
		if err != nil {
			return nil, err
		}
		candidateState := DBState{
			ValueLogSet:                set,
			LeafGenerations:            db.currentLeafGenerationView(),
			LeafGenerationStateVersion: db.leafGenerationStateVersion,
		}
		applyDurableRootCandidateStateV1(&candidateState, next)
		recoverySnapshot := &Snapshot{
			snapshotBody: &snapshotBody{
				db:                db,
				idx:               idx,
				state:             &candidateState,
				vlogManager:       db.valueLogManager,
				vlogPinned:        set != nil,
				reader:            newValueReader(set),
				registryShardHint: snapshotShardHintUnset,
			},
		}
		idx.retainWrapperBorrow()
		recoverySnapshot.indexWrapperBorrowed = true
		references, scanErr := db.scanCandidateExternalReferencesWithCountsAndLimitsV1(recoverySnapshot, scanned, limits)
		closeErr := recoverySnapshot.Close()
		if scanErr != nil || closeErr != nil {
			return nil, errors.Join(scanErr, closeErr)
		}
		return references, nil
	}
	if snapshot.state == nil {
		return nil, errors.Join(errors.New("capture candidate dependency snapshot"), snapshot.Close())
	}
	if snapshot.idx != idx {
		return nil, errors.Join(errors.New("candidate dependency index changed"), snapshot.Close())
	}
	// Publication registers newly produced value/outer-leaf segments before
	// this scan, while the visible snapshot may still carry the pre-publication
	// value-log set. Rebind this private candidate view to a fresh manager set so
	// traversing a newly reachable outer leaf never consults the stale set.
	freshSet, err := db.currentValueLogSetForPublication(limits)
	if err != nil {
		return nil, errors.Join(err, snapshot.Close())
	}
	if freshSet != nil && len(freshSet.Files) == 0 {
		if releaseErr := db.valueLogManager.Release(freshSet); releaseErr != nil {
			return nil, errors.Join(releaseErr, snapshot.Close())
		}
		freshSet = nil
	}
	oldSet := snapshot.state.ValueLogSet
	oldSetPinned := snapshot.vlogPinned
	candidateState := *snapshot.state
	candidateState.ValueLogSet = freshSet
	applyDurableRootCandidateStateV1(&candidateState, next)
	snapshot.state = &candidateState
	snapshot.vlogPinned = freshSet != nil
	snapshot.reader.reconfigure(freshSet, db.leafPageReadCache)
	if oldSetPinned && oldSet != nil {
		if err := db.valueLogManager.Release(oldSet); err != nil {
			return nil, errors.Join(fmt.Errorf("release stale candidate dependency set: %w", err), snapshot.Close())
		}
	}
	references, scanErr := db.scanCandidateExternalReferencesWithCountsAndLimitsV1(snapshot, scanned, limits)
	closeErr := snapshot.Close()
	if scanErr != nil || closeErr != nil {
		return nil, errors.Join(scanErr, closeErr)
	}
	return references, nil
}

// scanCandidateExternalReferencesV1 computes the exact segment closure for
// values stored in value-log frames and for outer leaves stored as raw leaf-log
// records. The shared maintenance scan projects values inside an outer leaf;
// the leaf-ref walk separately records the segment that owns the outer leaf
// itself.
func (db *DB) scanCandidateExternalReferencesV1(snapshot *Snapshot) (map[uint32]struct{}, error) {
	return db.scanCandidateExternalReferencesWithCountsV1(snapshot, nil)
}

func (db *DB) scanCandidateExternalReferencesWithCountsV1(snapshot *Snapshot, scanned *candidateValueLogRefCountsV1) (map[uint32]struct{}, error) {
	return db.scanCandidateExternalReferencesWithCountsAndLimitsV1(snapshot, scanned, nil)
}

func (db *DB) scanCandidateExternalReferencesWithCountsAndLimitsV1(snapshot *Snapshot, scanned *candidateValueLogRefCountsV1, limits *PreparedRootPublicationLimits) (map[uint32]struct{}, error) {
	if db == nil || db.valueLogManager == nil || snapshot == nil || snapshot.state == nil || snapshot.idx == nil || snapshot.idx.pager == nil {
		return nil, errors.New("scan candidate external references: missing snapshot state")
	}
	if hook := db.testScanCandidateExternalReferencesHook; hook != nil {
		hook()
	}
	references := make(map[uint32]struct{})
	registerOuterLeaves := func(rootIDs []uint64) error {
		if err := leafrefscan.WalkRoots(context.Background(), rootIDs, snapshot.idx.pager.Get, nil, func(ptr page.LeafLogPtr) error {
			if ptr.FileID != 0 {
				// LeafLogPtr stores the unmarked segment ID; the manager and
				// dependency manifest use the ValuePtr-compatible marked ID.
				references[ptr.ValueLogFileID()] = struct{}{}
			}
			return nil
		}); err != nil {
			return err
		}
		if err := db.requireDurableValueLogReferencesRegisteredV1(references); err != nil {
			return err
		}
		return db.rebindCandidateValueLogSetWithLimitsV1(snapshot, limits)
	}
	registerValuePointers := func(rootIDs []uint64) error {
		result, err := db.maintenanceReachabilityScan(context.Background(), snapshot, maintenanceReachabilityScanOptions{
			Collectors:      maintenanceReachabilityValueLogRefCounts,
			ExplicitRootIDs: rootIDs,
		})
		if err != nil {
			return err
		}
		defer result.countRecords.close()
		for fileID := range result.valueLogReferencedSegments {
			references[fileID] = struct{}{}
		}
		if err := db.requireDurableValueLogReferencesRegisteredV1(references); err != nil {
			return err
		}
		return db.rebindCandidateValueLogSetWithLimitsV1(snapshot, limits)
	}
	owner := db.valueLogIdentityPins.MetadataOwner()
	// Raw outer-leaf pointers can be discovered without dereferencing their
	// segments. Register those exact canonical files first so an unreported but
	// valid producer segment remains readable during the full closure scan.
	primaryRootIDs := []uint64{snapshot.state.RootPageID, snapshot.state.SystemRootPageID}
	if err := registerOuterLeaves(primaryRootIDs); err != nil {
		return nil, err
	}
	// Pointer projection exposes the exact value-log IDs in the primary roots
	// without reading their records. Running with CountMetadata on the primary
	// frontier computes countRecords in a single pass when all referenced
	// segments are already registered; if an external producer wrote an
	// unregistered segment, ErrFileNotFound triggers the registration fallback
	// before descriptor decoding.
	var result maintenanceReachabilityResult
	defer func() {
		result.countRecords.close()
	}()
	havePrimaryResult := false
	result, err := db.maintenanceReachabilityScan(context.Background(), snapshot, maintenanceReachabilityScanOptions{
		Collectors:      maintenanceReachabilityValueLogRefCounts,
		CountMetadata:   owner,
		ExplicitRootIDs: primaryRootIDs,
	})
	if err == nil {
		havePrimaryResult = true
		for fileID := range result.valueLogReferencedSegments {
			references[fileID] = struct{}{}
		}
		if err := db.requireDurableValueLogReferencesRegisteredV1(references); err != nil {
			return nil, err
		}
		if err := db.rebindCandidateValueLogSetWithLimitsV1(snapshot, limits); err != nil {
			return nil, err
		}
	} else if errors.Is(err, valuelog.ErrFileNotFound) {
		if regErr := registerValuePointers(primaryRootIDs); regErr != nil {
			return nil, regErr
		}
	} else {
		return nil, err
	}
	roots, _, err := maintenanceReachabilityRoots(context.Background(), snapshot, nil, nil, false, false)
	if err != nil {
		return nil, err
	}
	rootIDs := maintenanceRootIDs(roots)
	if !(havePrimaryResult && rootIDSetsEqual(primaryRootIDs, rootIDs)) {
		result.countRecords.close()
		// System descriptors may expose collection/vector roots that have their own
		// raw outer leaves. Register that second bounded frontier before projecting
		// value pointers inside any of those leaves.
		if !rootIDSetsEqual(primaryRootIDs, rootIDs) {
			if err := registerOuterLeaves(rootIDs); err != nil {
				return nil, err
			}
		}
		result, err = db.maintenanceReachabilityScan(context.Background(), snapshot, maintenanceReachabilityScanOptions{
			Collectors:    maintenanceReachabilityValueLogRefCounts,
			CountMetadata: owner,
		})
		if errors.Is(err, valuelog.ErrFileNotFound) {
			if regErr := registerValuePointers(rootIDs); regErr != nil {
				return nil, regErr
			}
			result, err = db.maintenanceReachabilityScan(context.Background(), snapshot, maintenanceReachabilityScanOptions{
				Collectors:    maintenanceReachabilityValueLogRefCounts,
				CountMetadata: owner,
			})
		}
		if err != nil {
			return nil, err
		}
	}
	for fileID := range result.valueLogReferencedSegments {
		references[fileID] = struct{}{}
	}
	if err := db.requireDurableValueLogReferencesRegisteredV1(references); err != nil {
		return nil, err
	}
	if scanned != nil {
		incarnation, err := captureValueLogRefIncarnation(snapshot.idx)
		if err != nil {
			return nil, err
		}
		*scanned = candidateValueLogRefCountsV1{
			incarnation: incarnation,
			idx:         snapshot.idx, commitSeq: snapshot.state.CommitSeq,
			userRootID: snapshot.state.RootPageID, systemRootID: snapshot.state.SystemRootPageID,
			counts: result.countRecords.take(),
		}
		if err := db.captureOrdinaryRawCensus(snapshot, scanned); err != nil {
			scanned.counts.close()
			return nil, err
		}
	}
	return references, nil
}

func rootIDSetsEqual(a, b []uint64) bool {
	contains := func(list []uint64, target uint64) bool {
		for _, id := range list {
			if id == target {
				return true
			}
		}
		return false
	}
	for _, id := range a {
		if id != 0 && !contains(b, id) {
			return false
		}
	}
	for _, id := range b {
		if id != 0 && !contains(a, id) {
			return false
		}
	}
	return true
}

// rebindCandidateValueLogSetV1 refreshes only a private candidate snapshot
// from the manager's already-registered files. It never scans the filesystem;
// the caller must register every newly discovered canonical segment first.
func (db *DB) rebindCandidateValueLogSetV1(snapshot *Snapshot) error {
	return db.rebindCandidateValueLogSetWithLimitsV1(snapshot, nil)
}

func (db *DB) rebindCandidateValueLogSetWithLimitsV1(snapshot *Snapshot, limits *PreparedRootPublicationLimits) error {
	if db == nil || db.valueLogManager == nil || snapshot == nil || snapshot.state == nil {
		return errors.New("rebind candidate value-log set: missing snapshot state")
	}
	fresh, err := db.currentValueLogSetForPublication(limits)
	if err != nil {
		return err
	}
	old := snapshot.state.ValueLogSet
	oldPinned := snapshot.vlogPinned
	state := *snapshot.state
	state.ValueLogSet = fresh
	snapshot.state = &state
	snapshot.vlogPinned = fresh != nil
	snapshot.reader.reconfigure(fresh, db.leafPageReadCache)
	if oldPinned && old != nil {
		if err := db.valueLogManager.Release(old); err != nil {
			return fmt.Errorf("release stale candidate dependency set: %w", err)
		}
	}
	return nil
}

func applyDurableRootCandidateStateV1(state *DBState, next page.MetaPageBody) {
	state.CommitSeq = next.CommitSeq
	state.RootPageID = next.UserRootPageID
	state.SystemRootPageID = next.SystemRootPageID
	state.AppliedCommandLSN = next.AppliedCommandLSN
	state.MaxEntryRevision = page.EntryRevision(next.MaxEntryRevision)
}

func durableDiagnosticPathV1(root, path string) (string, error) {
	relative, err := filepath.Rel(root, path)
	if err != nil {
		return "", err
	}
	relative = filepath.Clean(relative)
	if relative == "." || filepath.IsAbs(relative) || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("resource path %q is outside database root", path)
	}
	return filepath.ToSlash(relative), nil
}

// requireDurableValueLogReferencesRegisteredV1 enforces producer ownership:
// every pointer made reachable by a candidate must already have been
// registered from the producer's exact open handle. Publication never stats a
// derived path to discover or authorize an otherwise unreported resource.
func (db *DB) requireDurableValueLogReferencesRegisteredV1(references map[uint32]struct{}) error {
	if db == nil || db.valueLogManager == nil || len(references) == 0 {
		return nil
	}
	fileIDs := make([]uint32, 0, len(references))
	for fileID := range references {
		fileIDs = append(fileIDs, fileID)
	}
	sort.Slice(fileIDs, func(i, j int) bool { return fileIDs[i] < fileIDs[j] })
	for _, fileID := range fileIDs {
		if !db.valueLogManager.HasSegment(fileID) {
			return fmt.Errorf("%w: value-log file %d was not registered by its producer", rootpublication.ErrUnresolvedResource, fileID)
		}
	}
	return nil
}

func (db *DB) captureDurableValueLogResourcesV1(idx *indexGen, next page.MetaPageBody, delta *valueLogRefDelta, exactPackedFileIDs map[uint32]struct{}, valueLogPublicationLocked bool, scanned *candidateValueLogRefCountsV1) (*rootpublication.StableResourceSet, error) {
	return db.captureDurableValueLogResourcesWithLimitsV1(idx, next, delta, exactPackedFileIDs, valueLogPublicationLocked, scanned, nil)
}

func (db *DB) captureDurableValueLogResourcesWithLimitsV1(idx *indexGen, next page.MetaPageBody, delta *valueLogRefDelta, exactPackedFileIDs map[uint32]struct{}, valueLogPublicationLocked bool, scanned *candidateValueLogRefCountsV1, limits *PreparedRootPublicationLimits) (*rootpublication.StableResourceSet, error) {
	metadata := db.valueLogIdentityPins.MetadataOwner()
	if idx != nil && idx.primary != nil {
		metadata = idx.primary.MetadataOwner()
	}
	return db.captureDurableValueLogResourcesWithMetadataV1(idx, next, delta, exactPackedFileIDs, valueLogPublicationLocked, scanned, limits, metadata)
}

func (db *DB) captureDurableValueLogResourcesWithMetadataV1(idx *indexGen, next page.MetaPageBody, delta *valueLogRefDelta, exactPackedFileIDs map[uint32]struct{}, valueLogPublicationLocked bool, scanned *candidateValueLogRefCountsV1, limits *PreparedRootPublicationLimits, metadata *retainedalloc.Owner, reuse ...*rootpublication.StableResourceSet) (*rootpublication.StableResourceSet, error) {

	if db.valueLogManager == nil {
		return nil, nil
	}
	references, projected, err := db.projectedValueLogReferencesV1(next, delta)
	if err != nil {
		return nil, err
	}
	if !projected {
		references, err = db.scanCandidateValueLogReferencesWithCountsAndLimitsV1(idx, next, valueLogPublicationLocked, scanned, limits)
		if err != nil {
			return nil, err
		}
	}
	// Packed outer-leaf files are captured by their promotion producer with a
	// stronger immutable digest and namespace token. Do not recapture the same
	// physical file as a generic raw outer-leaf segment: that would both weaken
	// its semantic classification and conflict with the producer token.
	for fileID := range exactPackedFileIDs {
		delete(references, fileID)
	}
	if len(references) == 0 {
		return nil, nil
	}
	if err := db.requireDurableValueLogReferencesRegisteredV1(references); err != nil {
		return nil, err
	}
	return db.captureRegisteredDurableValueLogResourcesWithMetadataV1(references, limits, metadata, reuse...)
}

// planOuterLeafBaseDependencyReuseV1 recognizes the common COW transition in
// which the preceding visible root's exact resource identities remain a
// complete bounded projection for the next candidate. Their handles are still
// recaptured so an append to an existing segment advances the stable frontier.
// Logical value-pointer additions are supplied by the apply delta. Raw
// outer-leaf identities remain safe as a predecessor dependency superset while
// producer-reported current segments are admitted. Ordinary DB-root
// destructive transitions keep requiresCandidateProjection set and therefore
// fall back to the exact scanner for leaf-generation GC. The ordered multi-root
// path may retain raw predecessor membership across segment rotation, while
// the exact logical ValuePtr tracker removes stale value-log membership.
// A replacement generation manifest does not invalidate this proof: the caller
// replaces that authoritative namespace token independently while this plan
// recaptures only the raw/value-log handles.
func (db *DB) planOuterLeafBaseDependencyReuseV1(base, additional *rootpublication.StableResourceSet, next page.MetaPageBody, delta *valueLogRefDelta) (_ map[uint32]struct{}, _ bool, retErr error) {
	if db == nil || delta == nil || (!db.indexOuterLeavesInValueLog && !delta.outerLeafDependencyReuse) {
		return nil, false, nil
	}
	if delta.requiresCandidateProjection {
		return nil, false, nil
	}
	known := make(map[uint32]struct{})
	references := make(map[uint32]struct{})
	baseReferences := make(map[uint32]struct{})
	additionalReferences := make(map[uint32]struct{})
	for _, item := range []struct {
		resources  *rootpublication.StableResourceSet
		additional bool
	}{{resources: base}, {resources: additional, additional: true}} {
		resources := item.resources
		diagnostics, captureErr := resources.AcquirePhysicalDiagnostics()
		if captureErr != nil {
			return nil, false, captureErr
		}
		for _, descriptor := range diagnostics.Physical() {
			switch descriptor.Kind {
			case rootpublication.ResourceValueLog, rootpublication.ResourceOuterLeafLog:
				if descriptor.Generation <= uint64(^uint32(0)) {
					fileID := uint32(descriptor.Generation)
					known[fileID] = struct{}{}
					if item.additional {
						additionalReferences[fileID] = struct{}{}
					} else {
						references[fileID] = struct{}{}
						baseReferences[fileID] = struct{}{}
					}
				}
			}
		}
		// Descriptor generations have been copied into the original numeric
		// maps. End this exact borrow now, before any later producer operation.
		if err := diagnostics.CloseWithError(); err != nil {
			return nil, false, err
		}
	}
	predecessorDependencyEmpty := len(known) == 0
	// Producer-reported positive identities include newly created/current raw
	// outer-leaf segments. Admit them before comparing the current segment set
	// with the predecessor closure; otherwise the first publication after a
	// rotation unnecessarily falls back to a full candidate scan.
	if err := delta.forEachPositive(func(fileID uint32, _ int64) error {
		known[fileID] = struct{}{}
		if _, ownedByAdditional := additionalReferences[fileID]; !ownedByAdditional {
			references[fileID] = struct{}{}
		}
		return nil
	}); err != nil {
		return nil, false, err
	}
	if predecessorDependencyEmpty && delta.allowEmptyDependencyReuse {
		created, err := leafPageLogCreatedSegments(db.leafPageLog)
		if err != nil {
			return nil, false, err
		}
		for _, segment := range created {
			if segment.FileID == 0 {
				continue
			}
			known[segment.FileID] = struct{}{}
			references[segment.FileID] = struct{}{}
		}
	}
	current, err := leafPageLogCurrentSegments(db.leafPageLog)
	if err != nil {
		return nil, false, err
	}
	if db.leafPageLog != nil && len(current) == 0 {
		// A producer that cannot report its current stable identity cannot prove
		// which raw leaf segment the new COW pages reference. Preserve the
		// fail-closed contract by projecting the candidate instead.
		return nil, false, nil
	}
	for _, segment := range current {
		if segment.FileID == 0 {
			continue
		}
		if _, ok := known[segment.FileID]; !ok {
			if predecessorDependencyEmpty && delta.allowEmptyDependencyReuse {
				// The empty predecessor has no value-log or raw-leaf
				// dependency to retire, so every producer-reported created and
				// current segment can be admitted without a candidate scan.
				references[segment.FileID] = struct{}{}
				known[segment.FileID] = struct{}{}
				continue
			}
			// The first publication into a new raw-leaf segment is the bounded
			// point where the old segment set is re-projected exactly.
			return nil, false, nil
		}
	}
	hasNegative := false
	if err := delta.forEachChange(func(fileID uint32, change int64) error {
		if change < 0 {
			hasNegative = true
		}
		if change > 0 {
			if _, ownedByAdditional := additionalReferences[fileID]; !ownedByAdditional {
				references[fileID] = struct{}{}
			}
		}
		return nil
	}); err != nil {
		return nil, false, err
	}
	if hasNegative {
		logicalReferences, projected, err := db.projectedLogicalValueLogReferencesV1(next, delta)
		if err != nil {
			return nil, false, err
		}
		if !projected {
			return nil, false, nil
		}
		for fileID := range references {
			lane, _ := valuelog.DecodeFileID(fileID)
			if lane != valuelog.ReservedLeafLogLaneID {
				delete(references, fileID)
			}
		}
		for fileID := range logicalReferences {
			lane, _ := valuelog.DecodeFileID(fileID)
			if lane == valuelog.ReservedLeafLogLaneID {
				continue
			}
			references[fileID] = struct{}{}
		}
	}
	for fileID := range additionalReferences {
		delete(references, fileID)
	}
	if db.valueLogManager != nil && len(references) > 0 {
		for fileID := range references {
			if _, fromBase := baseReferences[fileID]; fromBase {
				if !db.valueLogManager.HasLiveSegment(fileID) {
					// A predecessor-inherited raw outer-leaf or value-log segment
					// may have reached zero live references and been retired/zombied,
					// evicted, or closed by GC while still pinned by base. Decline
					// base reuse so the exact candidate scanner drops unreachable
					// retired segments while remaining strictly fail-closed if any
					// live pointer still references a retired or missing segment.
					return nil, false, nil
				}
				continue
			}
			if db.valueLogManager.IsTrackedZombie(fileID) {
				return nil, false, nil
			}
		}
	}
	return references, true, nil
}

// captureDurableRootResourcesV1 builds the candidate root's complete external
// closure. Immutable resources already retained by the selected durable slot
// are cloned from their exact handles; value-log and raw outer-leaf resources
// are replaced by a fresh candidate dependency capture. additional is a
// producer-owned exact closure for resources made reachable by this publish
// and is consumed on both success and failure.
func (db *DB) captureDurableRootResourcesV1(idx *indexGen, next page.MetaPageBody, delta *valueLogRefDelta, additional *rootpublication.StableResourceSet, requirements rootpublication.StableLogicalObligationRequirements, mutation rootpublication.StableLogicalObligationMutation, appendMutation rootpublication.StableLogicalObligationMutation, requirementWork rootpublication.StableResourceClosureWork, requirementsFallback func() (rootpublication.StableLogicalObligationRequirements, rootpublication.StableResourceClosureWork, error), valueLogPublicationLocked bool, timing *CommandWALPublishTiming) (*rootpublication.StableResourceSet, error) {
	selected := db.durableRoot.slotResources[db.durableRoot.slot]
	return db.captureDurableRootResourcesFromBaseV1(idx, next, delta, selected, additional, requirements, mutation, appendMutation, requirementWork, requirementsFallback, valueLogPublicationLocked, timing)
}

// captureDurableRootResourcesFromBaseV1 is the common closure builder for
// synchronous durable publication and queued visible publication. Synchronous
// callers pass the currently selected durable-slot closure. The coordinator
// path passes its independently owned visible-root closure so a candidate
// built while an earlier group is syncing inherits every transitive resource
// that remains reachable from the immediately preceding visible root.
func (db *DB) captureDurableRootResourcesFromBaseV1(idx *indexGen, next page.MetaPageBody, delta *valueLogRefDelta, base *rootpublication.StableResourceSet, additional *rootpublication.StableResourceSet, requirements rootpublication.StableLogicalObligationRequirements, mutation rootpublication.StableLogicalObligationMutation, appendMutation rootpublication.StableLogicalObligationMutation, requirementWork rootpublication.StableResourceClosureWork, requirementsFallback func() (rootpublication.StableLogicalObligationRequirements, rootpublication.StableResourceClosureWork, error), valueLogPublicationLocked bool, timing *CommandWALPublishTiming) (*rootpublication.StableResourceSet, error) {
	return db.captureDurableRootResourcesFromBaseWithRefCountsV1(idx, next, delta, base, additional, requirements, mutation, appendMutation, requirementWork, requirementsFallback, valueLogPublicationLocked, timing, nil, nil)
}

func (db *DB) isRemoteColumnAssetObligationV1(obligation rootpublication.StableLogicalObligation) bool {
	if db == nil || !db.allowHybridRemoteReadWrite || len(db.remoteColumnAssets) == 0 {
		return false
	}
	if obligation.Namespace == "" || obligation.FileID == 0 {
		return false
	}
	ns := filepath.ToSlash(filepath.Clean(obligation.Namespace))
	diagnosticPath := fmt.Sprintf("%s/%s/assets/segments/segment-%06d.tca", columnAssetDirName, ns, obligation.FileID)
	return db.HasRemoteColumnAsset(diagnosticPath)
}

func (db *DB) filterRemoteColumnAssetObligationsV1(in []rootpublication.StableLogicalObligation) []rootpublication.StableLogicalObligation {
	if len(in) == 0 || db == nil || !db.allowHybridRemoteReadWrite || len(db.remoteColumnAssets) == 0 {
		return in
	}
	var out []rootpublication.StableLogicalObligation
	for i, ob := range in {
		if db.isRemoteColumnAssetObligationV1(ob) {
			if out == nil {
				out = make([]rootpublication.StableLogicalObligation, 0, len(in)-1)
				out = append(out, in[:i]...)
			}
			continue
		}
		if out != nil {
			out = append(out, ob)
		}
	}
	if out != nil {
		return out
	}
	return in
}

type remoteFilteredObligationStreamV1 struct {
	db    *DB
	inner rootpublication.StableLogicalObligationRequirementStream
}

func (s remoteFilteredObligationStreamV1) Walk(visit func(rootpublication.StableLogicalObligation) error) (rootpublication.StableResourceClosureWork, error) {
	return s.inner.Walk(func(ob rootpublication.StableLogicalObligation) error {
		if s.db.isRemoteColumnAssetObligationV1(ob) {
			return nil
		}
		return visit(ob)
	})
}

func (s remoteFilteredObligationStreamV1) Lookup(ob rootpublication.StableLogicalObligation) (rootpublication.StableLogicalObligation, bool, error) {
	if s.db.isRemoteColumnAssetObligationV1(ob) {
		return rootpublication.StableLogicalObligation{}, false, nil
	}
	return s.inner.Lookup(ob)
}

func (db *DB) filterRemoteColumnAssetRequirementsV1(req rootpublication.StableLogicalObligationRequirements) rootpublication.StableLogicalObligationRequirements {
	if db == nil || !db.allowHybridRemoteReadWrite || len(db.remoteColumnAssets) == 0 {
		return req
	}
	req.Obligations = db.filterRemoteColumnAssetObligationsV1(req.Obligations)
	if len(req.Streams) > 0 {
		streams := make([]rootpublication.StableLogicalObligationRequirementStream, len(req.Streams))
		for i, s := range req.Streams {
			if s == nil {
				continue
			}
			streams[i] = remoteFilteredObligationStreamV1{db: db, inner: s}
		}
		req.Streams = streams
	}
	return req
}

func (db *DB) filterRemoteColumnAssetMutationV1(mut rootpublication.StableLogicalObligationMutation) rootpublication.StableLogicalObligationMutation {
	if db == nil || !db.allowHybridRemoteReadWrite || len(db.remoteColumnAssets) == 0 {
		return mut
	}
	mut.Added = db.filterRemoteColumnAssetObligationsV1(mut.Added)
	mut.Removed = db.filterRemoteColumnAssetObligationsV1(mut.Removed)
	return mut
}

func (db *DB) captureDurableRootResourcesFromBaseWithRefCountsV1(idx *indexGen, next page.MetaPageBody, delta *valueLogRefDelta, base *rootpublication.StableResourceSet, additional *rootpublication.StableResourceSet, requirements rootpublication.StableLogicalObligationRequirements, mutation rootpublication.StableLogicalObligationMutation, appendMutation rootpublication.StableLogicalObligationMutation, requirementWork rootpublication.StableResourceClosureWork, requirementsFallback func() (rootpublication.StableLogicalObligationRequirements, rootpublication.StableResourceClosureWork, error), valueLogPublicationLocked bool, timing *CommandWALPublishTiming, scanned *candidateValueLogRefCountsV1, limits *PreparedRootPublicationLimits) (result *rootpublication.StableResourceSet, retErr error) {
	defer db.finishResourceCapture(&result, &retErr)
	if db.allowHybridRemoteReadWrite && len(db.remoteColumnAssets) > 0 {
		requirements = db.filterRemoteColumnAssetRequirementsV1(requirements)
		mutation = db.filterRemoteColumnAssetMutationV1(mutation)
		appendMutation = db.filterRemoteColumnAssetMutationV1(appendMutation)
	}
	if additional != nil {
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(additional)
	}
	metadata := db.valueLogIdentityPins.MetadataOwner()
	if idx != nil && idx.primary != nil {
		metadata = idx.primary.MetadataOwner()
	}
	// DATA publication inherits its preceding selected closure's actual owner.
	// Select before constructing the builder or fresh physical descriptors.
	if metadata == nil {
		metadata = base.MetadataOwner()
	}
	if metadata == nil {
		metadata = additional.MetadataOwner()
	}
	// Absence of external resources needs no descriptor owner. In particular,
	// importing nil would manufacture an admitted empty closure on every DATA
	// write. Every nonnil input, including an empty directory lease, still goes
	// through the original import and release boundaries.
	if metadata != nil && base != nil {
		imported, importErr := rootpublication.ImportStableResourceSetMetadata(metadata, base)
		if importErr != nil {
			return nil, fmt.Errorf("admit current root metadata: %w", importErr)
		}
		base = imported
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(base)
	}
	if metadata != nil && additional != nil {
		imported, importErr := rootpublication.ImportStableResourceSetMetadata(metadata, additional)
		if importErr != nil {
			return nil, fmt.Errorf("admit additional root metadata: %w", importErr)
		}
		additional = imported
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(additional)
	}
	var builder *rootpublication.StableResourceSetBuilder
	// PRIMARY construction binds an explicit resource set. Ordinary DATA keeps
	// its original admitted transaction terminal even with no external closure.
	if metadata != nil && idx != nil && idx.primary != nil {
		var buildErr error
		builder, buildErr = rootpublication.NewStableResourceSetBuilderWithMetadata(metadata)
		if buildErr != nil {
			return nil, buildErr
		}
	}
	abandon := true
	defer func() {
		if abandon {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(builder.AbandonWithError()))
		}
	}()
	merge := func(resources *rootpublication.StableResourceSet) error {
		if resources == nil {
			return nil
		}
		if metadata != nil && resources.MetadataOwner() != metadata {
			admitted, err := rootpublication.ImportStableResourceSetMetadata(metadata, resources)
			if err != nil {
				return errors.Join(err, db.releaseCapturedRootResources(resources))
			}
			if err := db.releaseCapturedRootResources(resources); err != nil {
				return errors.Join(err, db.releaseCapturedRootResources(admitted))
			}
			resources = admitted
		}
		if builder == nil {
			if metadata != nil {
				var err error
				builder, err = rootpublication.NewStableResourceSetBuilderWithMetadata(metadata)
				if err != nil {
					return errors.Join(err, db.releaseCapturedRootResources(resources))
				}
			} else {
				builder = rootpublication.NewStableResourceSetBuilder()
			}
		}
		if err := builder.Merge(resources); err != nil {
			return errors.Join(err, db.releaseCapturedRootResources(resources))
		}
		return nil
	}

	exactPackedFileIDs := make(map[uint32]struct{})
	hasReplacementManifest := false
	for _, resources := range []*rootpublication.StableResourceSet{base, additional} {
		diagnostics, captureErr := resources.AcquirePhysicalDiagnostics()
		if captureErr != nil {
			return nil, captureErr
		}
		for _, descriptor := range diagnostics.Physical() {
			switch descriptor.Kind {
			case rootpublication.ResourceOuterLeafPack:
				if descriptor.Generation <= uint64(^uint32(0)) {
					exactPackedFileIDs[uint32(descriptor.Generation)] = struct{}{}
				}
			case rootpublication.ResourceOuterLeafManifest:
				if resources == additional {
					hasReplacementManifest = true
				}
			}
		}
		// Only scalar kind/generation values survive this iteration. End the
		// descriptor borrow after consumption rather than accumulating loop defers.
		if err := diagnostics.CloseWithError(); err != nil {
			return nil, err
		}
	}
	var err error
	var freshOuterLeafReferences map[uint32]struct{}
	var reuseOuterLeafBase bool
	if additional == nil && idx != nil {
		freshOuterLeafReferences, reuseOuterLeafBase, err = db.projectOrdinaryRawReferences(idx, next, delta, scanned)
		// Cloning the predecessor censuses is optional: their finite admission
		// can refuse even when the original planner or final-root scan fits.
		// Projection releases partial clones before returning; required capture
		// admission and all non-capacity/identity failures remain fail-closed.
		if err != nil {
			if !errors.Is(err, retainedalloc.ErrCapacity) && !errors.Is(err, memtable.ErrCOWCapacity) {
				return nil, err
			}
			err = nil // The maintained exact scanner owns fallback admission.
		}
	}
	// Ordinary DATA must use exact root-bound edge evidence or the maintained
	// final-root scanner. Registered/current producer files are not a complete
	// reachability inventory: COW can register multiple rotations during one
	// apply without retaining them as pending-created segments.
	// The index layout alone does not identify an ordinary DATA publication:
	// ordered collection groups also use a pager-backed DATA index. Their
	// independently proven descriptor/delta coverage retains the bounded planner.
	ordinaryData := delta != nil && delta.ordinaryRawProducer && db.indexOuterLeavesInValueLog
	if !reuseOuterLeafBase && !ordinaryData {
		freshOuterLeafReferences, reuseOuterLeafBase, err = db.planOuterLeafBaseDependencyReuseV1(base, additional, next, delta)
	}
	if err != nil {
		return nil, fmt.Errorf("plan outer-leaf candidate dependencies: %w", err)
	}
	excludedInheritedKinds := []rootpublication.ResourceKind{
		rootpublication.ResourceValueLog,
	}
	// A non-nil delta without outer-leaf evidence only changed pager-backed
	// roots. Raw outer-leaf dependencies are therefore unchanged and must remain
	// inherited; the logical value-pointer projection cannot rediscover them.
	if delta == nil || delta.outerLeafDependencyReuse {
		excludedInheritedKinds = append(excludedInheritedKinds, rootpublication.ResourceOuterLeafLog)
	}
	if hasReplacementManifest {
		excludedInheritedKinds = append(excludedInheritedKinds, rootpublication.ResourceOuterLeafManifest)
	}
	if timing != nil {
		timing.FinalizeCandidateResourceWork.Add(requirementWork)
	}
	appendRequirementsCertified := false
	if requirementsFallback != nil {
		fallback := requirementsFallback
		materializeRequirements := func() error {
			if fallback == nil {
				return errors.New("durable-root exact requirements fallback invoked more than once")
			}
			exact, fallbackWork, fallbackErr := fallback()
			fallback = nil
			fallbackWork.FinalRequirementProofFallbacks++
			if timing != nil {
				timing.FinalizeCandidateResourceWork.Add(fallbackWork)
			}
			if fallbackErr != nil {
				return fmt.Errorf("materialize durable-root exact requirements fallback: %w", fallbackErr)
			}
			if db.allowHybridRemoteReadWrite && len(db.remoteColumnAssets) > 0 {
				exact = db.filterRemoteColumnAssetRequirementsV1(exact)
			}
			mergedRequirements, mergeErr := rootpublication.MergeStableLogicalObligationRequirements(requirements, exact)
			if mergeErr != nil {
				return fmt.Errorf("merge durable-root exact requirements fallback: %w", mergeErr)
			}
			mergedMutation, mergeErr := rootpublication.MergeStableLogicalObligationMutations(mutation, appendMutation)
			if mergeErr != nil {
				return fmt.Errorf("merge durable-root append mutation fallback: %w", mergeErr)
			}
			requirements = mergedRequirements
			mutation = mergedMutation
			return nil
		}
		mixedGenericRegistration := len(requirements.ScopedFields) != 0 || len(requirements.ScopedNamespaces) != 0 || len(requirements.Obligations) != 0 || len(requirements.Streams) != 0 || len(mutation.ScopedFields) != 0 || len(mutation.Added) != 0 || len(mutation.Removed) != 0
		if mixedGenericRegistration || len(appendMutation.ScopedFields) == 0 || len(appendMutation.Removed) != 0 {
			if err := materializeRequirements(); err != nil {
				return nil, err
			}
		} else {
			proofWork, certified, proofErr := rootpublication.CertifyStableLogicalObligationAppendMutation(
				base, additional, appendMutation, excludedInheritedKinds...,
			)
			if timing != nil {
				timing.FinalizeCandidateResourceWork.Add(proofWork)
			}
			if proofErr != nil {
				return nil, fmt.Errorf("certify durable-root append requirements: %w", proofErr)
			}
			if certified {
				mutation = appendMutation
				appendRequirementsCertified = true
				if timing != nil {
					timing.FinalizeCandidateResourceWork.FinalRequirementProofFastPath++
				}
			} else if err := materializeRequirements(); err != nil {
				return nil, err
			}
		}
	} else if len(appendMutation.ScopedFields) != 0 || len(appendMutation.Added) != 0 || len(appendMutation.Removed) != 0 {
		return nil, errors.New("durable-root append mutation missing exact requirements fallback")
	}
	var inherited *rootpublication.StableResourceSet
	inheritedStart := time.Now()
	var inheritedWork rootpublication.StableResourceClosureWork
	// Mutation handling is fail-closed: uncertified evidence uses the full
	// inherited filter, destructive mutations require full closure validation,
	// and append-only merge declines fall back to ordinary merge plus validation.
	// The no-addition fast path is counted below; successful append-only merges
	// with additions are counted by MergeAppendOnlyLogicalObligations.
	hasMutationEvidence := len(mutation.ScopedFields) != 0
	mutationCertified := false
	if hasMutationEvidence && !appendRequirementsCertified {
		if err := rootpublication.ValidateStableLogicalObligationMutationFinalRequirements(mutation, requirements); err != nil {
			return nil, fmt.Errorf("validate durable-root logical mutation evidence: %w", err)
		}
		mutationCertified, err = rootpublication.CertifyStableLogicalObligationMutationFinalRequirements(
			base, mutation, requirements, excludedInheritedKinds...,
		)
		if err != nil {
			return nil, fmt.Errorf("certify durable-root logical mutation completeness: %w", err)
		}
	}
	if appendRequirementsCertified {
		mutationCertified = true
	}
	appendOnlyMutation := mutationCertified && len(mutation.Removed) == 0
	if mutationCertified {
		inherited, inheritedWork, err = rootpublication.CloneStableResourceSetApplyingLogicalObligationMutation(base, mutation, excludedInheritedKinds...)
	} else {
		inherited, inheritedWork, err = rootpublication.CloneStableResourceSetForLogicalObligationsWithWork(base, requirements, excludedInheritedKinds...)
		if hasMutationEvidence && len(mutation.Removed) == 0 {
			inheritedWork.AppendOnlyFallbacks++
		}
	}
	if timing != nil {
		timing.FinalizeCandidateInheritedFilter += time.Since(inheritedStart)
		timing.FinalizeCandidateResourceWork.Add(inheritedWork)
	}
	if err != nil {
		return nil, fmt.Errorf("clone base durable-root resources: %w", err)
	}
	if err := merge(inherited); err != nil {
		return nil, fmt.Errorf("merge base durable-root resources: %w", err)
	}
	var fresh *rootpublication.StableResourceSet
	freshStart := time.Now()
	if reuseOuterLeafBase {
		for fileID := range exactPackedFileIDs {
			delete(freshOuterLeafReferences, fileID)
		}
		fresh, err = db.captureRegisteredDurableValueLogResourcesWithMetadataV1(freshOuterLeafReferences, limits, metadata, base)
	} else {
		fresh, err = db.captureDurableValueLogResourcesWithMetadataV1(idx, next, delta, exactPackedFileIDs, valueLogPublicationLocked, scanned, limits, metadata, base)
	}
	if err != nil {
		return nil, err
	}
	if timing != nil {
		timing.FinalizeCandidateFreshCapture += time.Since(freshStart)
	}
	if err := merge(fresh); err != nil {
		return nil, fmt.Errorf("merge candidate value-log resources: %w", err)
	}
	appendOnlyCertified := appendOnlyMutation && len(mutation.Added) == 0 && additional == nil
	closureStart := time.Now()
	if appendOnlyMutation && additional != nil {
		if builder == nil {
			if metadata != nil {
				builder, err = rootpublication.NewStableResourceSetBuilderWithMetadata(metadata)
				if err != nil {
					return nil, err
				}
			} else {
				builder = rootpublication.NewStableResourceSetBuilder()
			}
		}
		appendWork, appendErr := builder.MergeAppendOnlyLogicalObligations(additional, mutation)
		if timing != nil {
			timing.FinalizeCandidateResourceWork.Add(appendWork)
		}
		if appendErr == nil {
			appendOnlyCertified = true
		} else if appendRequirementsCertified {
			return nil, fmt.Errorf("merge certified producer durable-root resources: %w", appendErr)
		} else if err := merge(additional); err != nil {
			return nil, fmt.Errorf("merge producer durable-root resources after append-only decline (%v): %w", appendErr, err)
		} else if timing != nil {
			timing.FinalizeCandidateResourceWork.AppendOnlyFallbacks++
		}
	} else if err := merge(additional); err != nil {
		return nil, fmt.Errorf("merge producer durable-root resources: %w", err)
	}
	var resources *rootpublication.StableResourceSet
	if builder != nil {
		resources, err = builder.Freeze()
		if err != nil {
			return nil, err
		}
		if timing != nil {
			timing.FinalizeCandidateResourceWork.Add(builder.ClosureWorkSnapshot())
		}
	}
	if !appendOnlyCertified {
		validationWork, validationErr := rootpublication.ValidateStableResourceSetLogicalObligationsWithWork(resources, requirements)
		if timing != nil {
			timing.FinalizeCandidateResourceWork.Add(validationWork)
			if len(mutation.Removed) != 0 {
				timing.FinalizeCandidateResourceWork.DestructiveFallbacks++
			}
		}
		if validationErr != nil {
			return nil, errors.Join(validationErr, db.releaseCapturedRootResources(resources))
		}
	} else if timing != nil && len(mutation.Added) == 0 {
		timing.FinalizeCandidateResourceWork.AppendOnlyFastPath++
	}
	if timing != nil {
		timing.FinalizeCandidateClosureAssemble += time.Since(closureStart)
		timing.FinalizeCandidateResourceWork.FreezeOperations++
	}
	abandon = false
	return resources, nil
}

func (db *DB) captureRegisteredDurableValueLogResourcesV1(references map[uint32]struct{}) (*rootpublication.StableResourceSet, error) {
	return db.captureRegisteredDurableValueLogResourcesWithLimitsV1(references, nil)
}

func (db *DB) captureRegisteredDurableValueLogResourcesWithLimitsV1(references map[uint32]struct{}, limits *PreparedRootPublicationLimits) (*rootpublication.StableResourceSet, error) {
	return db.captureRegisteredDurableValueLogResourcesWithMetadataV1(references, limits, nil)
}

func (db *DB) captureRegisteredDurableValueLogResourcesWithMetadataV1(references map[uint32]struct{}, limits *PreparedRootPublicationLimits, metadata *retainedalloc.Owner, reuse ...*rootpublication.StableResourceSet) (result *rootpublication.StableResourceSet, retErr error) {
	defer db.finishResourceCapture(&result, &retErr)
	if db == nil || db.valueLogManager == nil || len(references) == 0 {
		return nil, nil
	}
	if limits != nil && len(references) > limits.MaxRegisteredValueLogFiles {
		return nil, fmt.Errorf("candidate value-log references: %d files exceed prepared limit %d", len(references), limits.MaxRegisteredValueLogFiles)
	}
	set := db.valueLogManager.CurrentSubsetNoRefresh(references)
	defer func() { retErr = errors.Join(retErr, db.retainResourceCleanupError(db.valueLogManager.Release(set))) }()
	var fileIDScratch [8]uint32
	fileIDs := sortedDurableResourceFileIDs(references, fileIDScratch[:])
	localFileIDs := fileIDs[:0]
	required := make([]rootpublication.ReachabilityField, 0, 2)
	var requiresValueLog, requiresOuterLeafRaw bool
	for _, fileID := range fileIDs {
		file := set.Files[fileID]
		if db.allowHybridRemoteReadWrite && file != nil && file.IsRemote() && !file.IsZombie.Load() {
			continue
		}
		localFileIDs = append(localFileIDs, fileID)
		lane, _ := valuelog.DecodeFileID(fileID)
		if lane == valuelog.ReservedLeafLogLaneID {
			requiresOuterLeafRaw = true
		} else {
			requiresValueLog = true
		}
	}
	if len(localFileIDs) == 0 {
		return nil, nil
	}
	fileIDs = localFileIDs
	if requiresValueLog {
		required = append(required, rootpublication.ReachabilityValueLogPointer)
	}
	if requiresOuterLeafRaw {
		required = append(required, rootpublication.ReachabilityOuterLeafRawPointer)
	}
	var builder *rootpublication.StableResourceSetBuilder
	if metadata == nil {
		builder = rootpublication.NewStableResourceSetBuilder(required...)
	} else {
		var buildErr error
		builder, buildErr = rootpublication.NewStableResourceSetBuilderWithMetadata(metadata, required...)
		if buildErr != nil {
			return nil, buildErr
		}
	}
	abandon := true
	defer func() {
		if abandon {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(builder.AbandonWithError()))
		}
	}()
	for _, fileID := range fileIDs {
		file := set.Files[fileID]
		if file == nil || file.IsZombie.Load() || file.File == nil {
			return nil, fmt.Errorf("%w: value-log file %d is not registered", rootpublication.ErrUnresolvedResource, fileID)
		}
		diagnosticPath, err := durableDiagnosticPathV1(db.dir, file.Path)
		if err != nil {
			return nil, fmt.Errorf("%w: value-log file %d: %v", rootpublication.ErrUnresolvedResource, fileID, err)
		}
		kind := rootpublication.ResourceValueLog
		logicalLane := "db/value-log"
		reachability := rootpublication.ReachabilityValueLogPointer
		lane, _ := valuelog.DecodeFileID(fileID)
		if lane == valuelog.ReservedLeafLogLaneID {
			kind = rootpublication.ResourceOuterLeafLog
			logicalLane = "db/outer-leaf-raw"
			reachability = rootpublication.ReachabilityOuterLeafRawPointer
		}
		var token *rootpublication.StableResourceToken
		if kind == rootpublication.ResourceOuterLeafLog && len(reuse) != 0 && reuse[0] != nil && reuse[0].MetadataOwner() == metadata {
			identity, registered := file.RegisteredStableIdentity()
			if registered {
				info, statErr := file.File.Stat()
				if statErr != nil {
					return nil, statErr
				}
				if info.Size() >= 0 {
					token, err = rootpublication.CloneUnchangedRawLeafCapture(reuse[0], identity, file.RegisteredParentIdentity(), logicalLane, strconv.FormatUint(uint64(fileID), 10), diagnosticPath, uint64(fileID), uint64(info.Size()))
					if err != nil {
						return nil, err
					}
				}
			}
		}
		if token == nil {
			token, err = db.valueLogManager.StableResourceToken(fileID, valuelog.StableResourceRegistration{
				MetadataOwner: metadata, Kind: kind, LogicalLane: logicalLane,
				Generation: uint64(fileID), DiagnosticPath: diagnosticPath,
				Reachability: reachability,
			})
		}
		if err != nil {
			return nil, err
		}
		if err := builder.Add(token); err != nil {
			defer func(original *rootpublication.StableResourceToken) {
				retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
			}(token)
			return nil, err
		}
	}
	resources, err := builder.Freeze()
	if err != nil {
		return nil, err
	}
	abandon = false
	return resources, nil
}

// captureRebuiltIndexDurableResourcesV1 scans a replacement index before its
// namespace is made live. The replacement pager supplies the exact new roots;
// the current manager set supplies the immutable external handles those roots
// reference. This is maintenance-only and deliberately does not publish a
// snapshot or mutate the live DB generation.
func (db *DB) captureRebuiltIndexDurableResourcesV1(p *pager.Pager, meta page.MetaPageBody) (*rootpublication.StableResourceSet, error) {
	var inherited *rootpublication.StableResourceSet
	if db != nil {
		inherited = db.durableRoot.slotResources[db.durableRoot.slot]
	}
	return db.captureRebuiltIndexDurableResourcesFromV1(p, meta, inherited)
}

func (db *DB) captureRebuiltIndexDurableResourcesFromV1(p *pager.Pager, meta page.MetaPageBody, source *rootpublication.StableResourceSet) (*rootpublication.StableResourceSet, error) {
	resources, _, err := db.captureRebuiltIndexDurableResourcesWithWorkV1(p, meta, source)
	return resources, err
}

// rebuiltDurableResourceWorkV1 describes one completed rebuilt-index resource
// capture.  It deliberately counts external segment identities, not outer
// leaves: the shared leaf-reference scanner exposes segment IDs but not a
// stable outer-leaf record identity.
type rebuiltDurableResourceWorkV1 struct {
	ExactCandidateScan            bool
	Projected                     bool
	ProjectionFallbackReason      string
	ReusedNonValueLogDescriptors  uint64
	UniqueScannedExternalSegments uint64
}

const (
	rebuiltDurableResourceFallbackMissingSource  = "missing-exact-source"
	rebuiltDurableResourceFallbackPolicy         = "unsupported-source-policy"
	rebuiltDurableResourceFallbackIdentity       = "unresolved-index-identity"
	rebuiltDurableResourceFallbackOuterLeafDelta = "replayed-outer-leaf-delta"
)

// projectRebuiltOlderRootDurableResourcesV1 retains the exact external
// closure of an unchanged recovery-selectable root. Index pages, durable meta,
// and dependency-manifest pages are rebuilt and synced by the adjacent
// replacement-index transaction, so an inherited index token is deliberately
// excluded here.
func projectRebuiltOlderRootDurableResourcesV1(source *rootpublication.StableResourceSet) (output *rootpublication.StableResourceSet, exact bool, retErr error) {
	if source == nil {
		return nil, true, nil
	}
	diagnostics, captureErr := source.AcquirePhysicalDiagnostics()
	if captureErr != nil {
		return nil, false, captureErr
	}
	defer func() {
		if err := diagnostics.CloseWithError(); err != nil {
			if output != nil {
				err = errors.Join(err, output.ReleaseWithError())
				output = nil
			}
			exact = false
			retErr = errors.Join(retErr, err)
		}
	}()
	for _, entry := range diagnostics.Physical() {
		for _, field := range entry.ReachabilityFields() {
			policy, ok := rootpublication.StableResourcePolicyFor(field)
			if !ok || !policy.Registerable || policy.Kind != entry.Kind {
				return nil, false, nil
			}
		}
	}
	projected, err := rootpublication.CloneStableResourceSetExcludingKinds(source, rootpublication.ResourceIndex)
	if err != nil {
		return nil, false, err
	}
	return projected, true, nil
}

func rebuiltOlderRootIndexAuthorityV1(source *rootpublication.StableResourceSet, identity rootpublication.StableIdentity, generation uint64) (valid bool, retErr error) {
	diagnostics, captureErr := source.AcquirePhysicalDiagnostics()
	if captureErr != nil {
		return false, captureErr
	}
	defer func() {
		retErr = errors.Join(retErr, diagnostics.CloseWithError())
		if retErr != nil {
			valid = false
		}
	}()
	for _, descriptor := range diagnostics.Physical() {
		if descriptor.Kind != rootpublication.ResourceIndex {
			continue
		}
		if _, ok := descriptor.Namespace(); !ok || descriptor.Generation != generation || !rootpublication.SamePhysicalIdentity(descriptor.Identity(), identity) {
			return false, nil
		}
	}
	return true, nil
}

func (db *DB) captureRebuiltIndexDurableResourcesProjectedWithFallbackV1(
	source *rootpublication.StableResourceSet,
	sourceExact bool,
	projectCurrentPacked bool,
	projectionBlockedReason string,
	sourceIndex *indexGen,
	sourceIndexID uint64,
	sourceIndexIdentity rootpublication.StableIdentity,
	rebuiltPager *pager.Pager,
	meta page.MetaPageBody,
) (output *rootpublication.StableResourceSet, outputWork rebuiltDurableResourceWorkV1, retErr error) {
	defer db.finishResourceCapture(&output, &retErr)
	var work rebuiltDurableResourceWorkV1
	diagnostics, captureErr := source.AcquirePhysicalDiagnostics()
	if captureErr != nil {
		return nil, work, captureErr
	}
	defer func() {
		if err := diagnostics.CloseWithError(); err != nil {
			if output != nil {
				err = errors.Join(err, db.releaseCapturedRootResources(output))
				output = nil
			}
			retErr = errors.Join(retErr, err)
		}
	}()
	if projectCurrentPacked {
		for _, descriptor := range diagnostics.Physical() {
			if descriptor.Kind == rootpublication.ResourceOuterLeafPack {
				projectionBlockedReason = "current-packed-reachability"
				break
			}
		}
	}
	if projectionBlockedReason != "" {
		work.ProjectionFallbackReason = projectionBlockedReason
	} else if sourceExact && sourceIndex != nil && sourceIndex.pager != nil {
		var oldIdentity, newIdentity rootpublication.StableIdentity
		oldIdentityErr := sourceIndex.pager.WithStableResourceFile(func(file *os.File) error {
			var identityErr error
			oldIdentity, identityErr = rootpublication.StableIdentityFromFile(file)
			return identityErr
		})
		newIdentityErr := rebuiltPager.WithStableResourceFile(func(file *os.File) error {
			var identityErr error
			newIdentity, identityErr = rootpublication.StableIdentityFromFile(file)
			return identityErr
		})
		switch {
		case oldIdentityErr != nil || newIdentityErr != nil:
			work.ProjectionFallbackReason = rebuiltDurableResourceFallbackIdentity
		case rootpublication.SamePhysicalIdentity(oldIdentity, newIdentity):
			return nil, work, fmt.Errorf("vacuum: rebuilt index aliases source index: %w", rootpublication.ErrResourceConflict)
		case sourceIndexID != sourceIndex.id || !rootpublication.SamePhysicalIdentity(sourceIndexIdentity, oldIdentity):
			work.ProjectionFallbackReason = rebuiltDurableResourceFallbackIdentity
		default:
			authoritative, authorityErr := rebuiltOlderRootIndexAuthorityV1(source, oldIdentity, sourceIndex.id)
			if authorityErr != nil {
				return nil, work, authorityErr
			}
			if !authoritative {
				work.ProjectionFallbackReason = rebuiltDurableResourceFallbackIdentity
				break
			}
			projected, supported, err := projectRebuiltOlderRootDurableResourcesV1(source)
			if err != nil {
				return nil, work, db.retainResourceCleanupError(err)
			}
			if supported {
				work.Projected = true
				return projected, work, nil
			}
			work.ProjectionFallbackReason = rebuiltDurableResourceFallbackPolicy
		}
	} else {
		work.ProjectionFallbackReason = rebuiltDurableResourceFallbackMissingSource
	}
	fallbackReason := work.ProjectionFallbackReason
	resources, exactWork, err := db.captureRebuiltIndexDurableResourcesWithPackedSelectionV1(rebuiltPager, meta, source, projectCurrentPacked)
	if fallbackReason == "" {
		fallbackReason = rebuiltDurableResourceFallbackPolicy
	}
	exactWork.ProjectionFallbackReason = fallbackReason
	return resources, exactWork, err
}

func (db *DB) captureRebuiltIndexDurableResourcesWithWorkV1(p *pager.Pager, meta page.MetaPageBody, source *rootpublication.StableResourceSet) (*rootpublication.StableResourceSet, rebuiltDurableResourceWorkV1, error) {
	return db.captureRebuiltIndexDurableResourcesWithPackedSelectionV1(p, meta, source, true)
}

func (db *DB) captureRebuiltIndexDurableResourcesWithPackedSelectionV1(p *pager.Pager, meta page.MetaPageBody, source *rootpublication.StableResourceSet, projectCurrentPacked bool) (output *rootpublication.StableResourceSet, outputWork rebuiltDurableResourceWorkV1, retErr error) {
	defer db.finishResourceCapture(&output, &retErr)
	var work rebuiltDurableResourceWorkV1
	diagnostics, captureErr := source.AcquirePhysicalDiagnostics()
	if captureErr != nil {
		return nil, work, captureErr
	}
	defer func() {
		if err := diagnostics.CloseWithError(); err != nil {
			if output != nil {
				err = errors.Join(err, db.releaseCapturedRootResources(output))
				output = nil
			}
			retErr = errors.Join(retErr, err)
		}
	}()
	if db == nil || db.valueLogManager == nil || p == nil || meta.UserRootPageID < 2 || meta.SystemRootPageID < 2 {
		return nil, work, fmt.Errorf("%w: rebuilt index dependency scanner unavailable", rootpublication.ErrUnresolvedResource)
	}
	set := db.valueLogManager.CurrentSetNoRefresh()
	state := DBState{
		CommitSeq: meta.CommitSeq, RootPageID: meta.UserRootPageID, SystemRootPageID: meta.SystemRootPageID,
		AppliedCommandLSN: meta.AppliedCommandLSN, MaxEntryRevision: page.EntryRevision(meta.MaxEntryRevision),
		ValueLogSet: set, LeafGenerations: db.currentLeafGenerationView(),
		LeafGenerationStateVersion: db.leafGenerationStateVersion,
	}
	snapshot := &Snapshot{
		snapshotBody: &snapshotBody{
			db: db, idx: &indexGen{pager: p}, state: &state,
			vlogManager: db.valueLogManager, vlogPinned: true, reader: newValueReader(set),
			registryShardHint: snapshotShardHintUnset,
		},
	}
	references, scanErr := db.scanCandidateExternalReferencesV1(snapshot)
	closeErr := snapshot.Close()
	if scanErr != nil || closeErr != nil {
		return nil, work, errors.Join(scanErr, closeErr)
	}
	work.ExactCandidateScan = true
	work.UniqueScannedExternalSegments = uint64(len(references))
	// Packed resources retain their immutable producer token, not a raw-log
	// token reconstructed from a registered file. Validate every inherited pack
	// before consuming any scanner references, including obsolete entries.
	exactPackedFileIDs := make(map[uint32]rootpublication.StableIdentity)
	exactPackedIdentities := make(map[rootpublication.StableIdentity]struct{})
	var reachablePacks []rootpublication.StableIdentity
	for _, descriptor := range diagnostics.Physical() {
		if descriptor.Kind != rootpublication.ResourceOuterLeafPack {
			continue
		}
		generation := descriptor.Generation
		if generation == 0 || generation > uint64(^uint32(0)) || descriptor.ResourceID() != strconv.FormatUint(generation, 10) ||
			descriptor.Identity().Generation != generation || !page.IsValueLogFileID(uint32(generation)) {
			return nil, work, fmt.Errorf("%w: malformed inherited packed identity", rootpublication.ErrUnresolvedResource)
		}
		fileID := uint32(generation)
		if _, duplicate := exactPackedFileIDs[fileID]; duplicate {
			return nil, work, fmt.Errorf("%w: ambiguous inherited packed file %d", rootpublication.ErrResourceConflict, fileID)
		}
		physicalIdentity := descriptor.Identity()
		physicalIdentity.Generation = 0
		if _, alias := exactPackedIdentities[physicalIdentity]; alias {
			return nil, work, fmt.Errorf("%w: inherited packed file %d aliases another packed identity", rootpublication.ErrResourceConflict, fileID)
		}
		exactPackedIdentities[physicalIdentity] = struct{}{}
		managerIdentity, registered := db.valueLogManager.StableSegmentIdentity(fileID)
		// Manager identities bind the opened file, not the producer's logical
		// generation. The canonical generation was checked separately above.
		if !registered || !rootpublication.SamePhysicalIdentity(managerIdentity, descriptor.Identity()) {
			return nil, work, fmt.Errorf("%w: inherited packed file %d lacks exact registered authority", rootpublication.ErrUnresolvedResource, fileID)
		}
		exactPackedFileIDs[fileID] = descriptor.Identity()
		if _, reachable := references[fileID]; reachable {
			reachablePacks = append(reachablePacks, descriptor.Identity())
		}
	}
	for fileID := range exactPackedFileIDs {
		delete(references, fileID)
	}
	var inherited *rootpublication.StableResourceSet
	var err error
	if projectCurrentPacked && len(exactPackedFileIDs) != 0 {
		inherited, err = rootpublication.CloneStableResourceSetSelectingPhysicalKind(source, rootpublication.ResourceOuterLeafPack, reachablePacks,
			rootpublication.ResourceValueLog, rootpublication.ResourceOuterLeafLog)
	} else {
		// An independently selectable older recovery root keeps its inherited
		// packed closure even when its raw-log fallback requires an exact scan.
		inherited, err = rootpublication.CloneStableResourceSetExcludingKinds(source,
			rootpublication.ResourceValueLog, rootpublication.ResourceOuterLeafLog)
	}
	if err != nil {
		return nil, work, fmt.Errorf("clone rebuilt-index durable resources: %w", err)
	}
	work.ReusedNonValueLogDescriptors = uint64(inherited.Len())
	metadata := source.MetadataOwner()
	// Newly captured descriptors know their governing allocation context
	// before acquiring handles, identity pins, namespaces or operation views.
	fresh, err := db.captureRegisteredDurableValueLogResourcesWithMetadataV1(references, nil, metadata)
	if err != nil {
		defer func(original *rootpublication.StableResourceSet) {
			retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
		}(inherited)
		return nil, work, err
	}
	var builder *rootpublication.StableResourceSetBuilder
	if metadata == nil {
		builder = rootpublication.NewStableResourceSetBuilder()
	} else {
		builder, err = rootpublication.NewStableResourceSetBuilderWithMetadata(metadata)
		if err != nil {
			defer func(original *rootpublication.StableResourceSet) {
				retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
			}(inherited)
			defer func(original *rootpublication.StableResourceSet) {
				retErr = errors.Join(retErr, db.retainResourceCleanupError(original.ReleaseWithError()))
			}(fresh)
			return nil, work, err
		}
	}
	defer func() { retErr = errors.Join(retErr, db.retainResourceCleanupError(builder.AbandonWithError())) }()
	closures := []struct {
		label     string
		resources *rootpublication.StableResourceSet
	}{
		{label: "inherited", resources: inherited},
		{label: "fresh", resources: fresh},
	}
	for _, closure := range closures {
		resources := closure.resources
		if resources == nil {
			continue
		}
		if err := builder.Merge(resources); err != nil {
			err = errors.Join(err, db.releaseCapturedRootResources(resources))
			return nil, work, fmt.Errorf("merge %s rebuilt-index durable resources: %w", closure.label, err)
		}
	}
	resources, err := builder.Freeze()
	if err != nil {
		return nil, work, err
	}
	if resources.Len() == 0 {
		return nil, work, db.releaseCapturedRootResources(resources)
	}
	return resources, work, nil
}

// prepareDurableRootCandidateV1 validates and freezes one exact publication
// candidate without mutating either meta slot. COW pages are encoded into the
// allocator-owned memory store here but are not copied into the index until
// after external dependencies cross their flush and sync frontiers.
func (db *DB) prepareDurableRootCandidateV1(idx *indexGen, next page.MetaPageBody, retired []uint64, resources *rootpublication.StableResourceSet, closeTeardownPinned bool) (candidate *durableRootPublishCandidateV1, err error) {
	releaseResources := true
	defer func() {
		if releaseResources {
			err = errors.Join(err, resources.ReleaseWithError())
		}
	}()
	current := db.durableRoot
	if current.meta.CommitSeq == 0 || current.record.CommitSeq != current.meta.CommitSeq || next.CommitSeq != current.meta.CommitSeq+1 {
		return nil, fmt.Errorf("%w: durable=%d candidate=%d", errDurableRootCandidateStale, current.meta.CommitSeq, next.CommitSeq)
	}
	if next.UserRootPageID < 2 || next.SystemRootPageID < 2 {
		return nil, errors.New("durable-root candidate has invalid roots")
	}
	capability, err := db.durableRootReuseCapabilityV1(current)
	if err != nil {
		return nil, err
	}
	if current.record.Directory.RootPageID != 0 {
		bound, directoryRetired, buildErr := db.prepareDependencyDirectoryV2(idx, next.CommitSeq, current.slotResources[current.slot], resources)
		if buildErr != nil {
			return nil, buildErr
		}
		previousResources := resources
		resources = bound
		if releaseErr := previousResources.ReleaseWithError(); releaseErr != nil {
			return nil, releaseErr
		}
		retired = append(retired, directoryRetired...)
	}
	directory, err := resources.DependencyDirectoryV2()
	if err != nil {
		return nil, err
	}
	var directoryRef rootpublication.DependencyDirectoryRefV2
	var manifest *rootpublication.DependencyManifestV1
	defer func() {
		if releaseResources {
			manifest.ReleaseOwnedMetadataV1()
		}
	}()
	if directory != nil {
		directoryRef = directory.Reference()
	} else {
		manifest, err = db.durableManifestFromResourcesV1WithStats(resources)
		if err != nil {
			return nil, err
		}
	}
	// Capture the exact index identity before freezing the COW allocator. This
	// acquisition is deliberately maintenance-lock-free: online vacuum and the
	// capture use an atomic exclusion handshake, so candidate preparation never
	// waits for maintenance while it owns allocator reservations.
	stableSnapshot := db.acquireDurableCandidateStableIndexSnapshotV1(idx, closeTeardownPinned)
	if stableSnapshot == nil {
		return nil, errors.New("capture stable index snapshot")
	}
	if stableSnapshot.idx != idx {
		return nil, errors.Join(errors.New("stable index generation changed during durable-root preparation"), stableSnapshot.Close())
	}
	token, err := stableSnapshot.CaptureStableIndexFileResource()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("capture stable index resource: %w", err), stableSnapshot.Close())
	}
	releaseToken := true
	defer func() {
		if releaseToken {
			err = errors.Join(err, token.ReleaseWithError())
		}
	}()
	target := uint64(MetaPage0ID)
	if current.slot == MetaPage0ID {
		target = MetaPage1ID
	}
	var retirementStorage [3]freelist.COWRetirementV1
	retirements, err := appendDurableRootSlotRetirementsV1(retirementStorage[:0], current.slotMeta[target], current.slotRecord[target], current.record)
	if err != nil {
		return nil, err
	}
	auxiliaryCount := 1
	if manifest != nil {
		auxiliaryCount += int(manifest.PageCount())
	}
	prepared, err := idx.allocator.PrepareCOWCandidateRetiringV1(
		current.record.Freelist.GenerationID+1,
		next.CommitSeq,
		durableRootCandidateIDV1(current, next),
		capability,
		append(retirements, freelist.COWRetirementV1{PageIDs: retired, LastReachableCommitSeq: current.record.CommitSeq}),
		auxiliaryCount,
		freelist.NewCandidatePageSinkV1(),
	)
	if err != nil {
		return nil, fmt.Errorf("prepare COW generation: %w", err)
	}
	preparedOwned := true
	defer func() {
		if !preparedOwned {
			return
		}
		if abortErr := idx.allocator.AbortCOWCandidateV1(prepared); abortErr != nil {
			cause := errors.Join(err, fmt.Errorf("abort incomplete COW generation: %w", abortErr), ErrRecoveryRequired)
			db.publicationPoisoned.Store(true)
			if failErr := idx.allocator.FailCOWCandidateV1(prepared, cause); failErr != nil {
				cause = errors.Join(cause, fmt.Errorf("fail incomplete COW generation: %w", failErr))
			}
			err = cause
		}
	}()
	if db.testFailDurableRootAfterCOWPrepare.Load() {
		return nil, errTestDurableRootAfterCOWPrepareFailpoint
	}
	generation := prepared.Candidate().Generation()
	auxiliary := prepared.AuxiliaryPageIDs()
	if generation == nil || len(auxiliary) != auxiliaryCount {
		return nil, errors.New("incomplete durable-root COW candidate")
	}

	next.TotalPages = generation.HighWater()
	next.FreelistHeadID = 0
	recordPageID := auxiliary[len(auxiliary)-1]
	if current.record.DurableSeq == ^uint64(0) {
		return nil, errors.New("durable root publication sequence overflow")
	}
	durableSeq := current.record.DurableSeq + 1
	if durableSeq > next.CommitSeq {
		return nil, errors.New("durable root publication sequence exceeds commit frontier")
	}
	var manifestRef rootpublication.DependencyManifestRefV1
	if manifest != nil {
		manifestRef, err = manifest.Reference(auxiliary[0])
		if err != nil {
			return nil, err
		}
	}
	record := rootpublication.DurableRootRecordV1{
		CommitSeq: next.CommitSeq, DurableSeq: durableSeq,
		UserRootPageID: next.UserRootPageID, SystemRootPageID: next.SystemRootPageID,
		TotalPages: next.TotalPages, MaxEntryRevision: next.MaxEntryRevision,
		AppliedCommandLSN: next.AppliedCommandLSN, LastCommitHeight: next.LastCommitHeight,
		Freelist: generation.GenerationRef(), FreelistFreeCount: generation.FreeCount(), FreelistRetiredCount: generation.RetiredCount(),
		Manifest:           manifestRef,
		Directory:          directoryRef,
		ParentRecordPageID: current.meta.RootRecordPageID, ParentCommitSeq: current.meta.CommitSeq,
		ParentRecordDigest:   current.meta.RootRecordDigest,
		MetaProjectionDigest: page.DurableMetaProjectionDigestV1(next.CommitSeq, durableSeq, recordPageID),
	}
	_, recordDigest, err := record.EncodePage(recordPageID)
	if err != nil {
		return nil, err
	}
	meta, err := page.NewDurableMetaV1(next.CommitSeq, durableSeq, recordPageID, recordDigest)
	if err != nil {
		return nil, err
	}
	metadata := db.valueLogIdentityPins.MetadataOwner()
	charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(durableRootPublishCandidateV1{})))
	if err = metadata.AddPending(charge); err != nil {
		return nil, err
	}
	candidate = &durableRootPublishCandidateV1{
		metadata: metadata, metadataCharge: charge, generationBorrowed: true, db: db,
		idx: idx, base: current, next: next, resources: resources, manifest: manifest,
		prepared: prepared, capability: capability, token: token, record: record, meta: meta, target: target,
	}
	candidate.disposalFailure.payload = candidate
	idx.retainWrapperBorrow()
	preparedOwned = false
	releaseResources = false
	releaseToken = false
	return candidate, nil
}

// acquireDurableCandidateStableIndexSnapshotV1 pins exactly idx without taking
// maintenanceMu. vacuumCutoverInProgress is raised while durablePublishMu is
// held and before vacuum observes the stable capture count. Increment-then-check
// therefore makes either the capture or the replacement back out, with no
// unsafe window between them. The broader vacuumInProgress flag deliberately
// does not block durable publication while online vacuum builds its replacement.
func (db *DB) acquireDurableCandidateStableIndexSnapshotV1(idx *indexGen, closeTeardownPinned bool) *Snapshot {
	if db == nil || idx == nil || (db.closing.Load() && !closeTeardownPinned) {
		return nil
	}
	// Durable publication already owns rootReuseMu exclusively while capturing
	// this maintenance-only index lease, so it must not enter AcquireSnapshot's
	// reader-admission path. The lease never reads a logical tree; the stable
	// capture counter and generation identity are the required vacuum exclusion.
	if db.idx.Load() != idx {
		return nil
	}
	snapshot := db.snapPool.Get()
	idx.retainWrapperBorrow()
	snapshot.indexWrapperBorrowed = true
	snapshot.db = db
	snapshot.idx = idx
	snapshot.closed.Store(false)
	snapshot.resetReadStripes()
	db.durableCandidateIndexCaptures.Add(1)
	snapshot.stableIndexCapture = true
	snapshot.stableIndexCaptureCounter = &db.durableCandidateIndexCaptures
	if db.vacuumCutoverInProgress.Load() || db.idx.Load() != idx || (db.closing.Load() && !closeTeardownPinned) {
		if closeErr := snapshot.Close(); closeErr != nil {
			db.retainOriginalCleanupError(closeErr)
		}
		return nil
	}
	return snapshot
}

func (db *DB) materializeDurableRootCandidateV1(candidate *durableRootPublishCandidateV1) error {
	if candidate == nil || candidate.idx == nil || candidate.prepared == nil {
		return errors.New("missing durable-root candidate")
	}
	if candidate.materialized {
		return nil
	}
	generation := candidate.prepared.Candidate().Generation()
	if generation == nil {
		return errors.New("missing durable-root COW generation")
	}
	if err := candidate.idx.pager.Truncate(generation.HighWater()); err != nil {
		return fmt.Errorf("extend durable index: %w", err)
	}
	if err := candidate.prepared.Candidate().WritePagesToV1(durablePagerSinkV1{pager: candidate.idx.pager}); err != nil {
		return fmt.Errorf("write durable-root COW pages: %w", err)
	}
	auxiliary := candidate.prepared.AuxiliaryPageIDs()
	if candidate.manifest != nil {
		if _, err := candidate.manifest.Materialize(auxiliary[0], durablePagerSinkV1{pager: candidate.idx.pager}); err != nil {
			return err
		}
	}
	recordPageID := auxiliary[len(auxiliary)-1]
	recordImage, recordDigest, err := candidate.record.EncodePage(recordPageID)
	if err != nil {
		return err
	}
	if recordDigest != candidate.meta.RootRecordDigest {
		return errors.New("durable-root record digest changed after preparation")
	}
	recordOffset := int64(recordPageID) * int64(page.PageSize)
	indexPath := filepath.Join(db.dir, indexFileName)
	if err := durabilitycut.EmitRange(durabilitycut.BeforePublicationSealWrite, durabilitycut.ResourceSeal, db.dir, indexPath, recordOffset, int64(page.PageSize)); err != nil {
		return err
	}
	if err := candidate.idx.pager.Write(recordPageID, recordImage); err != nil {
		return fmt.Errorf("write durable root record: %w", err)
	}
	if err := durabilitycut.EmitRange(durabilitycut.AfterPublicationSealWrite, durabilitycut.ResourceSeal, db.dir, indexPath, recordOffset, int64(page.PageSize)); err != nil {
		return err
	}
	candidate.materialized = true
	return nil
}

func (db *DB) retainDurableRootRetryV1(candidate *durableRootPublishCandidateV1, err error) (page.MetaPageBody, error) {
	current := candidate.base
	current.pending = candidate
	db.durableRoot = current
	return page.MetaPageBody{}, wrapFinalizeCommitError(err, true)
}

func failDurableRootAllocatorWaitersV1(candidate *durableRootPublishCandidateV1) error {
	if candidate == nil || candidate.idx == nil || candidate.idx.allocator == nil || candidate.prepared == nil {
		return nil
	}
	cause := fmt.Errorf("%w: prepared durable-root publication cannot progress on this handle", ErrRecoveryRequired)
	if err := candidate.idx.allocator.FailCOWCandidateV1(candidate.prepared, cause); err != nil {
		return fmt.Errorf("fail prepared COW allocator waiters: %w", err)
	}
	return nil
}

func (db *DB) poisonDurableRootCandidateV1(candidate *durableRootPublishCandidateV1, err error) (page.MetaPageBody, error) {
	current := candidate.base
	current.pending = nil
	current.ambiguous = append(current.ambiguous, candidate)
	db.durableRoot = current
	db.publicationPoisoned.Store(true)
	if wakeErr := failDurableRootAllocatorWaitersV1(candidate); wakeErr != nil {
		err = errors.Join(err, wakeErr)
	}
	return page.MetaPageBody{}, wrapFinalizeCommitError(errors.Join(err, ErrRecoveryRequired), false)
}

type durableRootStorageTransactionV1 struct {
	dependenciesCovered           bool                 // exact completed parent proof, prepared by coordinator
	singleBarrierSameRootFallback bool                 // safe 1-barrier sync when opposite slot is already durable at identical roots/LSN
	installAuthority              func() (bool, error) // Selected complete capsule authority replaces DATA META.
	resources                     *rootpublication.StableResourceSet
	syncPendingLeafLogDir         func() error
	hintIndexWriteback            func()
	materialize                   func() error
	syncIndex                     func() error
	sink                          freelist.AppendPageSink
	target                        uint64
	meta                          page.DurableMetaV1
	syncMeta                      func() error
	dir                           string
	indexPath                     string
	beforeMetaWrite               func() error
	beforeMetaSync                func() error
}

type stableResourceDependencySyncPhaseV1 uint8

const (
	stableResourceDependencyObserveV1 stableResourceDependencySyncPhaseV1 = iota + 1
	stableResourceDependencyEmitBeforeV1
	stableResourceDependencySyncV1
	stableResourceDependencyEmitAfterV1
)

// executeDurableRootStorageTransactionV1 is the only V1 durable-meta mutation
// implementation. Live commits, initialization, and replacement-index
// maintenance all pass through the same dependency -> index -> meta ordering.
// metaMutated becomes true immediately before the one meta write, allowing a
// live caller to distinguish retryable pre-meta failures from ambiguous ones.
func executeDurableRootStorageTransactionV1(tx durableRootStorageTransactionV1) (metaMutated bool, err error) {
	if tx.syncIndex == nil || (tx.installAuthority == nil && (tx.sink == nil || tx.target > 1 || tx.syncMeta == nil)) {
		return false, errors.New("invalid durable-root storage transaction")
	}
	if tx.resources != nil {
		if err := tx.resources.FlushThrough(); err != nil {
			return false, fmt.Errorf("flush durable-root external dependencies: %w", err)
		}
		if !tx.dependenciesCovered {
			phase, err := syncStableResourceDependenciesV1(tx.resources, tx.dir, tx.resources.SyncThrough, nil)
			if err != nil {
				switch phase {
				case stableResourceDependencyObserveV1:
					return false, fmt.Errorf("observe durable-root external dependencies: %w", err)
				case stableResourceDependencySyncV1:
					return false, fmt.Errorf("sync durable-root external dependencies: %w", err)
				default:
					return false, err
				}
			}
		}
	}
	if tx.singleBarrierSameRootFallback && tx.installAuthority == nil && !durabilitycut.Enabled() {
		// The opposite durable slot is already persisted on disk at identical
		// UserRootPageID, SystemRootPageID, AppliedCommandLSN, and external
		// dependencies. Materialize only the disjoint successor COW/record
		// pages, write the alternate meta slot, and persist both together in
		// one full index sync. Any crash before sync completes either leaves
		// the opposite slot selected or fails checksum/digest validation on
		// the new slot and falls back cleanly to the already-durable opposite slot.
		if tx.syncPendingLeafLogDir != nil {
			if err := tx.syncPendingLeafLogDir(); err != nil {
				return false, fmt.Errorf("sync durable-root leaf-log directory: %w", err)
			}
		}
		if tx.materialize != nil {
			if err := tx.materialize(); err != nil {
				return false, err
			}
		}
		if tx.beforeMetaWrite != nil {
			if err := tx.beforeMetaWrite(); err != nil {
				return false, err
			}
		}
		metaMutated = true
		if err := writeDurableMetaSlotV1(tx.sink, tx.target, tx.meta); err != nil {
			return true, err
		}
		if tx.beforeMetaSync != nil {
			if err := tx.beforeMetaSync(); err != nil {
				return true, err
			}
		}
		if err := tx.syncIndex(); err != nil {
			return true, fmt.Errorf("sync durable-root fallback index: %w", err)
		}
		return true, nil
	}
	if !durabilitycut.Enabled() && tx.syncPendingLeafLogDir != nil {
		// Materialize index.db pages (including any GrowTo/size metadata updates)
		// BEFORE launching fsync(leaf_vlog) and fdatasync(index.db) concurrently
		// so both metadata/data updates belong to the same ext4 JBD2 transaction
		// and coalesce into one commit. Both barriers join strictly before writing
		// the alternate durable meta slot.
		if tx.materialize != nil {
			if err := tx.materialize(); err != nil {
				return false, err
			}
		}
		if tx.hintIndexWriteback != nil {
			tx.hintIndexWriteback()
		}
		dirErrCh := make(chan error, 1)
		go func() {
			dirErrCh <- tx.syncPendingLeafLogDir()
		}()
		idxErr := tx.syncIndex()
		dirErr := <-dirErrCh
		if dirErr != nil {
			return false, fmt.Errorf("sync durable-root leaf-log directory: %w", dirErr)
		}
		if idxErr != nil {
			return false, fmt.Errorf("sync durable-root index: %w", idxErr)
		}
	} else {
		if tx.syncPendingLeafLogDir != nil {
			if err := tx.syncPendingLeafLogDir(); err != nil {
				return false, fmt.Errorf("sync durable-root leaf-log directory: %w", err)
			}
		}
		if tx.materialize != nil {
			if err := tx.materialize(); err != nil {
				return false, err
			}
		}
		if err := tx.syncIndex(); err != nil {
			return false, fmt.Errorf("sync durable-root index: %w", err)
		}
	}

	if tx.installAuthority != nil {
		return tx.installAuthority()
	}
	metaOffset := int64(tx.target) * int64(page.PageSize)
	if tx.dir != "" {
		if err := durabilitycut.EmitRange(durabilitycut.BeforeMetaWrite, durabilitycut.ResourceMeta, tx.dir, tx.indexPath, metaOffset, int64(page.PageSize)); err != nil {
			return false, err
		}
	}
	if tx.beforeMetaWrite != nil {
		if err := tx.beforeMetaWrite(); err != nil {
			return false, err
		}
	}

	metaMutated = true
	if err := writeDurableMetaSlotV1(tx.sink, tx.target, tx.meta); err != nil {
		return true, err
	}
	if tx.dir != "" {
		if err := durabilitycut.EmitRange(durabilitycut.AfterMetaWrite, durabilitycut.ResourceMeta, tx.dir, tx.indexPath, metaOffset, int64(page.PageSize)); err != nil {
			return true, err
		}
		if err := durabilitycut.EmitPath(durabilitycut.BeforeMetaSync, durabilitycut.ResourceMeta, tx.dir, tx.indexPath); err != nil {
			return true, err
		}
	}
	if tx.beforeMetaSync != nil {
		if err := tx.beforeMetaSync(); err != nil {
			return true, err
		}
	}
	if err := tx.syncMeta(); err != nil {
		return true, err
	}
	if tx.dir != "" {
		if err := durabilitycut.EmitPath(durabilitycut.AfterMetaSync, durabilitycut.ResourceMeta, tx.dir, tx.indexPath); err != nil {
			return true, err
		}
	}
	return true, nil
}

// stableResourceDependencyObservationPathsV1 exposes only the names attached to
// the exact handles already retained by the resource set. It never reopens a
// diagnostic path. The list is collected only while the deterministic cut
// observer is active, so the production-disabled path remains allocation-free.
func stableResourceDependencyObservationPathsV1(resources *rootpublication.StableResourceSet, root string) ([]string, error) {
	if resources == nil || root == "" || !durabilitycut.Enabled() {
		return nil, nil
	}
	var paths []string
	err := resources.WithScopedTokens(func(tokens []*rootpublication.StableResourceToken) error {
		var err error
		paths, err = stableResourceDependencyObservationTokenPathsV1(tokens, root)
		return err
	})
	return paths, err
}
func stableResourceDependencyObservationTokenPathsV1(tokens []*rootpublication.StableResourceToken, root string) ([]string, error) {
	paths := make([]string, 0, len(tokens))
	for _, token := range tokens {
		if token == nil || token.Kind() == rootpublication.ResourceIndex {
			continue
		}
		var path string
		if err := token.WithPinnedFile(func(file *os.File) error {
			path = stableResourceDependencyObservationPathV1(file.Name())
			if path == "" {
				return errors.New("stable resource handle has no observation name")
			}
			// Outer-leaf manifest revisions are staged under manifest.stage.tmp.*
			// and published to manifest.durable.<rev>.json via hard link + temp
			// unlink while retaining the open file descriptor. Map the unlinked
			// staging basename back to the published sibling name recorded on the
			// token without reopening any diagnostic path.
			if token.Kind() == rootpublication.ResourceOuterLeafManifest &&
				strings.HasPrefix(filepath.Base(path), "manifest.stage.tmp.") {
				if resourceID := token.ResourceID(); resourceID != "" && resourceID != "." && resourceID != ".." && filepath.Base(resourceID) == resourceID {
					path = filepath.Join(filepath.Dir(path), resourceID)
				}
			}
			if !filepath.IsAbs(path) {
				path = filepath.Join(root, path)
			}
			return nil
		}); err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	sort.Strings(paths)
	unique := paths[:0]
	for _, path := range paths {
		if len(unique) == 0 || unique[len(unique)-1] != path {
			unique = append(unique, path)
		}
	}
	return unique, nil
}

// syncStableResourceDependenciesV1 keeps stable-resource cut observation and
// the corresponding sync operation in one sequence. onError lets callers
// retain retry debt before any error is returned.
func syncStableResourceDependenciesV1(
	resources *rootpublication.StableResourceSet,
	root string,
	sync func() error,
	onError func(),
) (stableResourceDependencySyncPhaseV1, error) {
	fail := func(phase stableResourceDependencySyncPhaseV1, err error) (stableResourceDependencySyncPhaseV1, error) {
		if onError != nil {
			onError()
		}
		return phase, err
	}
	dependencyPaths, err := stableResourceDependencyObservationPathsV1(resources, root)
	if err != nil {
		return fail(stableResourceDependencyObserveV1, err)
	}
	if len(dependencyPaths) != 0 {
		if err := durabilitycut.Emit(durabilitycut.Event{
			Point: durabilitycut.BeforeDependencyFileSync, Resource: durabilitycut.ResourceAuxiliary,
			Root: root, Paths: dependencyPaths,
		}); err != nil {
			return fail(stableResourceDependencyEmitBeforeV1, err)
		}
	}
	if err := sync(); err != nil {
		return fail(stableResourceDependencySyncV1, err)
	}
	if len(dependencyPaths) != 0 {
		if err := durabilitycut.Emit(durabilitycut.Event{
			Point: durabilitycut.AfterDependencyFileSync, Resource: durabilitycut.ResourceAuxiliary,
			Root: root, Paths: dependencyPaths,
		}); err != nil {
			return fail(stableResourceDependencyEmitAfterV1, err)
		}
	}
	return 0, nil
}

// stableResourceDependencyObservationPathV1 strips the private handle suffixes
// used by stable-resource pins. A resource may be cloned through several
// candidate closures, so normalize every trailing layer before exposing the
// underlying path to the deterministic power-loss observer.
func stableResourceDependencyObservationPathV1(path string) string {
	for {
		switch {
		case strings.HasSuffix(path, "#stable-sync-pin"):
			path = strings.TrimSuffix(path, "#stable-sync-pin")
		case strings.HasSuffix(path, "#stable-pin"):
			path = strings.TrimSuffix(path, "#stable-pin")
		default:
			return path
		}
	}
}

func (db *DB) executeDurableRootCandidateV1(candidate *durableRootPublishCandidateV1) (page.MetaPageBody, error) {
	if candidate == nil || candidate.released || candidate.metaMutated {
		return page.MetaPageBody{}, wrapFinalizeCommitError(errors.New("durable-root candidate is not retryable"), true)
	}
	dependenciesCovered := false
	if !durabilitycut.Enabled() && candidate.resources != nil && candidate.token != nil && candidate.idx != nil &&
		candidate.base.pending == nil && len(candidate.base.ambiguous) == 0 && candidate.base.slot <= 1 && candidate.base.slotResources[candidate.base.slot] != nil {
		completed := candidate.base.dataCompletion
		if completed.pager == candidate.idx.pager && completed.incarnation == candidate.token.Generation() && completed.identity == candidate.token.Identity() {
			if covered, covErr := candidate.resources.DependenciesCoveredBy(candidate.base.slotResources[candidate.base.slot]); covErr == nil {
				dependenciesCovered = covered
			}
		}
	}
	dependenciesPreSynced := !durabilitycut.Enabled() && candidate.dependenciesPreSynced &&
		candidate.base.pending == nil && len(candidate.base.ambiguous) == 0
	metaPath := filepath.Join(db.dir, indexFileName)
	mutated, err := executeDurableRootStorageTransactionV1(durableRootStorageTransactionV1{
		resources:             candidate.resources,
		dependenciesCovered:   dependenciesCovered || dependenciesPreSynced,
		syncPendingLeafLogDir: db.syncPendingLeafLogDirIfNeeded,
		materialize:           func() error { return db.materializeDurableRootCandidateV1(candidate) },
		syncIndex:             candidate.token.SyncThrough,
		sink:                  durablePagerSinkV1{pager: candidate.idx.pager},
		target:                candidate.target,
		meta:                  candidate.meta,
		syncMeta: func() error {
			return candidate.token.WithPinnedFile(func(file *os.File) error {
				return candidate.idx.pager.SyncPagesWithStableFile(file, []uint64{candidate.target})
			})
		},
		dir:       db.dir,
		indexPath: metaPath,
		beforeMetaWrite: func() error {
			if db.testFailWriteMeta.Load() {
				return errTestWriteMetaFailpoint
			}
			return nil
		},
		beforeMetaSync: func() error {
			if db.testFailSyncMeta.Load() {
				return errTestSyncMetaFailpoint
			}
			return nil
		},
	})
	candidate.metaMutated = mutated
	if err != nil {
		if mutated {
			return db.poisonDurableRootCandidateV1(candidate, err)
		}
		return db.retainDurableRootRetryV1(candidate, err)
	}
	if err := candidate.idx.allocator.PublishCOWCandidateV1(candidate.prepared, candidate.capability); err != nil {
		return db.poisonDurableRootCandidateV1(candidate, fmt.Errorf("publish COW generation: %w", err))
	}

	current := candidate.base
	if candidate.idx != nil && candidate.token != nil {
		current.dataCompletion = primaryDataCompletionV6{
			pager:       candidate.idx.pager,
			incarnation: candidate.token.Generation(),
			identity:    candidate.token.Identity(),
		}
	}
	current.meta = candidate.meta
	current.record = candidate.record
	current.manifest = candidate.manifest.DiagnosticProjectionV1()
	current.slot = candidate.target
	current.slotCommit[candidate.target] = candidate.next.CommitSeq
	current.slotMeta[candidate.target] = candidate.meta
	current.slotRecord[candidate.target] = candidate.record
	previousResources := current.slotResources[candidate.target]
	current.slotResources[candidate.target] = candidate.resources
	current.pending = nil
	db.durableRoot = current
	candidate.resources = nil
	cleanupErr := candidate.release()
	if err := previousResources.ReleaseWithError(); err != nil {
		db.retainOriginalCleanupError(err)
		cleanupErr = errors.Join(cleanupErr, err)
	}
	return candidate.next, cleanupErr
}

func (db *DB) executeDurableRootCandidateWithRetryV1(candidate *durableRootPublishCandidateV1) (page.MetaPageBody, error) {
	var lastErr error
	for attempt := 0; attempt < maxDurableRootPreMetaRetriesV1; attempt++ {
		next, err := db.executeDurableRootCandidateV1(candidate)
		if err == nil || candidate == nil || candidate.metaMutated || db.publicationPoisoned.Load() {
			return next, err
		}
		lastErr = err
		if attempt+1 < maxDurableRootPreMetaRetriesV1 {
			if attempt < 4 {
				runtime.Gosched()
			} else {
				shift := attempt - 4
				if shift > 6 {
					shift = 6
				}
				time.Sleep(time.Duration(1<<shift) * time.Microsecond)
			}
		}
	}
	// The prior durable slot remains authoritative, but this live allocator has
	// an immutable COW candidate prepared and cannot safely build another root.
	// Retain its exact ownership until Close and fail the handle closed instead
	// of allowing a later allocation to wait forever.
	db.publicationPoisoned.Store(true)
	if wakeErr := failDurableRootAllocatorWaitersV1(candidate); wakeErr != nil {
		lastErr = errors.Join(lastErr, wakeErr)
	}
	return page.MetaPageBody{}, wrapFinalizeCommitError(errors.Join(lastErr, ErrRecoveryRequired), true)
}

func sameDurableRootCandidateV1(candidate *durableRootPublishCandidateV1, idx *indexGen, next page.MetaPageBody) bool {
	if candidate == nil || candidate.idx != idx {
		return false
	}
	want := candidate.next
	return next.CommitSeq == want.CommitSeq && next.UserRootPageID == want.UserRootPageID &&
		next.SystemRootPageID == want.SystemRootPageID && next.AppliedCommandLSN == want.AppliedCommandLSN &&
		next.MaxEntryRevision == want.MaxEntryRevision && next.LastCommitHeight == want.LastCommitHeight
}

// prepareOrResumeDurableRootCandidateV1 runs with durablePublishMu held. A
// pre-meta failure retains the exact candidate, so only an identical logical
// publication may resume it; every competing root fails closed.
func (db *DB) prepareOrResumeDurableRootCandidateV1(idx *indexGen, next page.MetaPageBody, retired []uint64, resources *rootpublication.StableResourceSet, closeTeardownPinned bool) (*durableRootPublishCandidateV1, error) {
	if pending := db.durableRoot.pending; pending != nil {
		if resources != nil {
			resources.Release()
			return nil, errors.New("durable-root retry received replacement dependency resources")
		}
		if !sameDurableRootCandidateV1(pending, idx, next) {
			return nil, freelist.ErrCOWCandidatePrepared
		}
		capability, err := db.durableRootReuseCapabilityV1(pending.base)
		if err != nil {
			return nil, err
		}
		pending.capability = capability
		return pending, nil
	}
	return db.prepareDurableRootCandidateV1(idx, next, retired, resources, closeTeardownPinned)
}

var errDirectDurableRootPublisherDisabledV1 = errors.New("direct durable-root publisher disabled after coordinator activation")

// publishDurableRootV1 is retained only as a tripwire for stale internal call
// sites. Once the root-publication coordinator is active, every root must pass
// through its accepted-candidate handoff and stable publisher.
func (db *DB) publishDurableRootV1(idx *indexGen, next page.MetaPageBody, retired []uint64, vlogRefDelta *valueLogRefDelta) (page.MetaPageBody, error) {
	if db == nil || idx == nil || idx.pager == nil || idx.allocator == nil {
		return page.MetaPageBody{}, wrapFinalizeCommitError(errors.New("missing durable-root index"), true)
	}
	if db.rootPublication != nil {
		return page.MetaPageBody{}, wrapFinalizeCommitError(
			errors.Join(ErrRecoveryRequired, errDirectDurableRootPublisherDisabledV1), true,
		)
	}
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	var resources *rootpublication.StableResourceSet
	var err error
	if db.durableRoot.pending == nil {
		resources, err = db.captureDurableRootResourcesV1(idx, next, vlogRefDelta, nil, rootpublication.StableLogicalObligationRequirements{}, rootpublication.StableLogicalObligationMutation{}, rootpublication.StableLogicalObligationMutation{}, rootpublication.StableResourceClosureWork{}, nil, false, nil)
		if err != nil {
			return page.MetaPageBody{}, wrapFinalizeCommitError(fmt.Errorf("capture durable-root dependencies: %w", err), true)
		}
	}
	db.rootReuseMu.Lock()
	defer db.rootReuseMu.Unlock()
	candidate, err := db.prepareOrResumeDurableRootCandidateV1(idx, next, retired, resources, false)
	if err != nil {
		return page.MetaPageBody{}, wrapFinalizeCommitError(err, true)
	}
	return db.executeDurableRootCandidateV1(candidate)
}

func (db *DB) retryPendingDurableRootV1() (page.MetaPageBody, error) {
	if db == nil {
		return page.MetaPageBody{}, ErrClosed
	}
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	pending := db.durableRoot.pending
	if pending == nil {
		return page.MetaPageBody{}, errors.New("durable-root publication has no retry candidate")
	}
	return db.executeDurableRootCandidateV1(pending)
}

func (db *DB) initializeDurableRootV1(idx *indexGen) error {
	if db == nil || idx == nil || idx.pager == nil || idx.allocator == nil {
		return errors.New("missing durable-root index")
	}
	p := idx.pager
	if _, err := p.Alloc(2); err != nil {
		return err
	}
	rootIDs := make([]uint64, 2)
	for i := range rootIDs {
		pageID, err := p.Alloc(1)
		if err != nil {
			return err
		}
		image, err := p.GetForWrite(pageID)
		if err != nil {
			return err
		}
		builder := node.NewBuilderWithOptions(image, page.PageTypeLeaf, node.BuilderOptions{
			LeafPrefixCompression: db.leafPrefixCompression,
			LeafColumnar:          db.indexColumnarLeaves,
			PackedValuePtr:        db.indexPackedValuePtr,
			InternalBaseDelta:     db.indexInternalBaseDelta,
		})
		builder.SetPageID(pageID)
		builder.Finish()
		rootIDs[i] = pageID
	}

	var directoryRef rootpublication.DependencyDirectoryRefV2
	var resources *rootpublication.StableResourceSet
	if db.dependencyDirectoryRequiredFeature {
		var err error
		resources, _, err = db.prepareDependencyDirectoryV2(idx, 1, nil, nil)
		if err != nil {
			return err
		}
		defer resources.Release()
		directory, err := resources.DependencyDirectoryV2()
		if err != nil {
			return err
		}
		directoryRef = directory.Reference()
	}
	base, err := freelist.NewFreelistGenerationV1(1, p.PageCount(), nil, nil)
	if err != nil {
		return err
	}
	ledger := freelist.NewReservationLedger()
	if err := idx.allocator.EnableCOWV1(base, ledger); err != nil {
		return err
	}
	capability, err := freelist.NewReuseCapability(1, 1, 0)
	if err != nil {
		return err
	}
	var manifest *rootpublication.DependencyManifestV1
	auxiliaryCount := 1
	if directoryRef.RootPageID == 0 {
		manifest, err = rootpublication.NewDependencyManifestV1(nil)
		if err != nil {
			return err
		}
		auxiliaryCount++
	}
	var candidateID freelist.CandidateIDV1
	binary.LittleEndian.PutUint64(candidateID[:8], 1)
	prepared, err := idx.allocator.PrepareCOWCandidateV1(2, 1, candidateID, capability, auxiliaryCount, freelist.NewCandidatePageSinkV1())
	if err != nil {
		return err
	}
	auxiliary := prepared.AuxiliaryPageIDs()
	if len(auxiliary) != auxiliaryCount {
		return errors.New("durable-root initializer did not reserve manifest and record pages")
	}
	generation := prepared.Candidate().Generation()
	if err := p.Truncate(generation.HighWater()); err != nil {
		return err
	}
	if err := prepared.Candidate().WritePagesToV1(durablePagerSinkV1{pager: p}); err != nil {
		return fmt.Errorf("write initial COW freelist pages: %w", err)
	}
	sink := durablePagerSinkV1{pager: p}
	var manifestRef rootpublication.DependencyManifestRefV1
	if manifest != nil {
		manifestRef, err = manifest.Materialize(auxiliary[0], sink)
		if err != nil {
			return err
		}
	}
	recordPageID := auxiliary[len(auxiliary)-1]
	record := rootpublication.DurableRootRecordV1{
		CommitSeq: 1, DurableSeq: 1,
		UserRootPageID: rootIDs[0], SystemRootPageID: rootIDs[1], TotalPages: generation.HighWater(),
		Freelist: generation.GenerationRef(), FreelistFreeCount: generation.FreeCount(), FreelistRetiredCount: generation.RetiredCount(),
		Manifest: manifestRef, Directory: directoryRef, MetaProjectionDigest: page.DurableMetaProjectionDigestV1(1, 1, recordPageID),
	}
	recordImage, recordDigest, err := record.EncodePage(recordPageID)
	if err != nil {
		return err
	}
	if err := p.Write(recordPageID, recordImage); err != nil {
		return err
	}
	meta, err := page.NewDurableMetaV1(1, 1, recordPageID, recordDigest)
	if err != nil {
		return err
	}
	if _, err := executeDurableRootStorageTransactionV1(durableRootStorageTransactionV1{
		syncIndex: p.Sync,
		sink:      sink,
		target:    MetaPage0ID,
		meta:      meta,
		syncMeta: func() error {
			return p.SyncPages([]uint64{MetaPage0ID})
		},
		dir:       db.dir,
		indexPath: filepath.Join(db.dir, indexFileName),
	}); err != nil {
		return err
	}
	if err := idx.allocator.PublishCOWCandidateV1(prepared, capability); err != nil {
		return err
	}
	if resources != nil {
		resources, err = rootpublication.CloneStableResourceSetExcludingKinds(resources)
		if err != nil {
			return err
		}
	}
	db.installDurableRootSelectionV1(durableRootSelectionV1{
		Slot: MetaPage0ID, Meta: meta, Record: record, Freelist: generation, Manifest: manifest,
		SlotResources: [2]*rootpublication.StableResourceSet{resources, nil},
		SlotCommits:   [2]uint64{1, 0},
		SlotMetas:     [2]page.DurableMetaV1{meta, {}},
		SlotRecords:   [2]rootpublication.DurableRootRecordV1{record, {}},
	})
	return nil
}

func writeDurableMetaSlotV1(sink freelist.AppendPageSink, slot uint64, meta page.DurableMetaV1) error {
	if sink == nil || slot > 1 {
		return page.ErrDurableMetaFormat
	}
	image := make([]byte, page.PageSize)
	if err := meta.Encode(image[page.PageHeaderSize:]); err != nil {
		return err
	}
	header := page.PageHeader{PageID: slot, Flags: uint16(page.PageTypeMeta)}
	header.Encode(image)
	page.UpdateChecksum(image)
	return sink.WritePage(slot, image)
}

// writeRebuiltDurableRootV1 installs the first durable-root generation for an
// already materialized replacement index (offline vacuum/rewrite). The caller
// owns resources; this function only flushes/syncs their exact frontiers before
// the replacement index and its sole valid meta slot become durable.
func writeRebuiltDurableRootV1(dir, indexPath string, p *pager.Pager, meta page.MetaPageBody, resources *rootpublication.StableResourceSet) error {
	return writeRebuiltDurableRootV1WithFree(dir, indexPath, p, meta, resources, nil)
}

func writeRebuiltDurableRootV1WithFree(dir, indexPath string, p *pager.Pager, meta page.MetaPageBody, resources *rootpublication.StableResourceSet, initialFree []uint64) error {
	if p == nil || meta.CommitSeq == 0 || meta.UserRootPageID < 2 || meta.SystemRootPageID < 2 ||
		meta.UserRootPageID >= p.PageCount() || meta.SystemRootPageID >= p.PageCount() {
		return errors.New("invalid rebuilt durable-root input")
	}
	preDirectoryPages := p.PageCount()
	allocator := freelist.New(p, 0)
	directory, err := rebuildDependencyDirectoryV2(p, allocator, resources)
	if err != nil {
		return err
	}
	var manifest *rootpublication.DependencyManifestV1
	auxiliaryCount := 1
	if directory.RootPageID == 0 {
		manifest, err = durableManifestFromResourcesV1(resources)
		if err != nil {
			return err
		}
		defer manifest.ReleaseOwnedMetadataV1()
		auxiliaryCount += int(manifest.PageCount())
	}
	var cleanFree []uint64
	if len(initialFree) > 0 {
		seen := make(map[uint64]struct{}, len(initialFree))
		cleanFree = make([]uint64, 0, len(initialFree))
		for _, id := range initialFree {
			if id < 2 || id >= preDirectoryPages || id == meta.UserRootPageID || id == meta.SystemRootPageID {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			cleanFree = append(cleanFree, id)
		}
	}
	base, err := freelist.NewFreelistGenerationV1(1, p.PageCount(), cleanFree, nil)
	if err != nil {
		return err
	}
	ledger := freelist.NewReservationLedger()
	if err := allocator.EnableCOWV1(base, ledger); err != nil {
		return err
	}
	capability, err := freelist.NewReuseCapability(meta.CommitSeq, meta.CommitSeq, 0)
	if err != nil {
		return err
	}
	var candidateID freelist.CandidateIDV1
	binary.LittleEndian.PutUint64(candidateID[:8], meta.CommitSeq)
	binary.LittleEndian.PutUint64(candidateID[8:], meta.UserRootPageID^meta.SystemRootPageID)
	prepared, err := allocator.PrepareCOWCandidateV1(2, meta.CommitSeq, candidateID, capability, auxiliaryCount, freelist.NewCandidatePageSinkV1())
	if err != nil {
		return err
	}
	generation := prepared.Candidate().Generation()
	auxiliary := prepared.AuxiliaryPageIDs()
	if generation == nil || len(auxiliary) != auxiliaryCount {
		return errors.New("incomplete rebuilt durable-root COW generation")
	}
	if err := p.Truncate(generation.HighWater()); err != nil {
		return err
	}
	if err := prepared.Candidate().WritePagesToV1(durablePagerSinkV1{pager: p}); err != nil {
		return fmt.Errorf("write rebuilt COW pages: %w", err)
	}
	sink := durablePagerSinkV1{pager: p}
	var manifestRef rootpublication.DependencyManifestRefV1
	if manifest != nil {
		manifestRef, err = manifest.Materialize(auxiliary[0], sink)
		if err != nil {
			return err
		}
	}
	recordPageID := auxiliary[len(auxiliary)-1]
	meta.TotalPages = generation.HighWater()
	meta.FreelistHeadID = 0
	record := rootpublication.DurableRootRecordV1{
		CommitSeq: meta.CommitSeq, DurableSeq: meta.CommitSeq,
		UserRootPageID: meta.UserRootPageID, SystemRootPageID: meta.SystemRootPageID,
		TotalPages: meta.TotalPages, MaxEntryRevision: meta.MaxEntryRevision,
		AppliedCommandLSN: meta.AppliedCommandLSN, LastCommitHeight: meta.LastCommitHeight,
		Freelist: generation.GenerationRef(), FreelistFreeCount: generation.FreeCount(), FreelistRetiredCount: generation.RetiredCount(),
		Manifest: manifestRef, Directory: directory, MetaProjectionDigest: page.DurableMetaProjectionDigestV1(meta.CommitSeq, meta.CommitSeq, recordPageID),
	}
	recordImage, recordDigest, err := record.EncodePage(recordPageID)
	if err != nil {
		return err
	}
	if err := p.Write(recordPageID, recordImage); err != nil {
		return err
	}
	durableMeta, err := page.NewDurableMetaV1(meta.CommitSeq, meta.CommitSeq, recordPageID, recordDigest)
	if err != nil {
		return err
	}
	_, err = executeDurableRootStorageTransactionV1(durableRootStorageTransactionV1{
		resources: resources,
		syncIndex: p.Sync,
		sink:      sink,
		target:    MetaPage0ID,
		meta:      durableMeta,
		syncMeta: func() error {
			return p.SyncPages([]uint64{MetaPage0ID})
		},
		dir:       dir,
		indexPath: indexPath,
	})
	return err
}

type rebuiltDurableRootV1 struct {
	meta      page.MetaPageBody
	resources *rootpublication.StableResourceSet
	pages     []uint64
}

func writeRebuiltDurableRootsV1(dir, indexPath string, p *pager.Pager, roots []rebuiltDurableRootV1) error {
	return writeRebuiltDurableRootsV1WithFreeAndReader(dir, indexPath, p, nil, roots, nil)
}

func writeRebuiltDurableRootsV1WithFree(dir, indexPath string, p *pager.Pager, roots []rebuiltDurableRootV1, initialFree []uint64) error {
	return writeRebuiltDurableRootsV1WithFreeAndReader(dir, indexPath, p, nil, roots, initialFree)
}

func writeRebuiltDurableRootsV1WithFreeAndReader(dir, indexPath string, p *pager.Pager, reader tree.ValueLogReader, roots []rebuiltDurableRootV1, initialFree []uint64) error {
	if len(roots) != 2 || roots[0].meta.CommitSeq == 0 || roots[1].meta.CommitSeq <= roots[0].meta.CommitSeq {
		return errors.New("invalid rebuilt durable-root pair")
	}
	var filteredFree []uint64
	if len(initialFree) > 0 {
		var olderPagesSet map[uint64]struct{}
		if len(roots[0].pages) > 0 {
			olderPagesSet = make(map[uint64]struct{}, len(roots[0].pages))
			for _, id := range roots[0].pages {
				olderPagesSet[id] = struct{}{}
			}
		}
		filteredFree = make([]uint64, 0, len(initialFree))
		for _, id := range initialFree {
			if id == roots[1].meta.UserRootPageID || id == roots[1].meta.SystemRootPageID {
				continue
			}
			if _, inOlder := olderPagesSet[id]; inOlder {
				continue
			}
			filteredFree = append(filteredFree, id)
		}
	}
	if err := writeRebuiltDurableRootV1WithFree(dir, indexPath, p, roots[0].meta, roots[0].resources, filteredFree); err != nil {
		return err
	}
	selected, err := selectDurableRootV1(p, p.PageCount(), nil, dependencyDirectoryStructureValidatorV2(p))
	if err != nil {
		return err
	}
	return appendRebuiltDurableRootV1(dir, indexPath, p, reader, selected, roots[0], roots[1])
}

// collectRebuiltSuccessorReachablePagesV1 collects every pager-backed page ID
// reachable from the rebuilt successor slot: its user root, its system root,
// all pager-backed collection roots referenced by its system root, and its
// dependency directory (if present). Leaf-log child refs are skipped by
// tree.WalkPages.
func collectRebuiltSuccessorReachablePagesV1(
	p *pager.Pager,
	reader tree.ValueLogReader,
	meta page.MetaPageBody,
	directory rootpublication.DependencyDirectoryRefV2,
) (map[uint64]struct{}, error) {
	reachable := make(map[uint64]struct{})
	walkedRoots := make(map[uint64]struct{}, 4)
	walkRoot := func(rootID uint64) error {
		if rootID == 0 {
			return nil
		}
		if _, done := walkedRoots[rootID]; done {
			return nil
		}
		walkedRoots[rootID] = struct{}{}
		return tree.New(p, nil, rootID).WalkPages(func(id uint64, _ node.Node) error {
			reachable[id] = struct{}{}
			return nil
		})
	}
	if err := walkRoot(meta.UserRootPageID); err != nil {
		return nil, fmt.Errorf("collect rebuilt successor user root pages: %w", err)
	}
	if err := walkRoot(meta.SystemRootPageID); err != nil {
		return nil, fmt.Errorf("collect rebuilt successor system root pages: %w", err)
	}
	entries, err := vacuumCollectCollectionEntriesFromRoot(context.Background(), p, reader, meta.SystemRootPageID)
	if err != nil {
		return nil, fmt.Errorf("collect rebuilt successor collection root descriptors: %w", err)
	}
	for _, entry := range entries {
		for _, rootID := range entry.sourceRootIDs {
			if err := walkRoot(rootID); err != nil {
				return nil, fmt.Errorf("collect rebuilt successor collection root %d pages: %w", rootID, err)
			}
		}
	}
	if directory.RootPageID != 0 {
		if err := walkRoot(directory.RootPageID); err != nil {
			return nil, fmt.Errorf("collect rebuilt successor dependency directory pages: %w", err)
		}
	}
	return reachable, nil
}

func appendRebuiltDurableRootV1(dir, indexPath string, p *pager.Pager, reader tree.ValueLogReader, current durableRootSelectionV1, older rebuiltDurableRootV1, next rebuiltDurableRootV1) error {
	meta := next.meta
	if p == nil || current.Record.CommitSeq == 0 || meta.CommitSeq <= current.Record.CommitSeq ||
		meta.UserRootPageID < 2 || meta.SystemRootPageID < 2 ||
		meta.UserRootPageID >= p.PageCount() || meta.SystemRootPageID >= p.PageCount() {
		return errors.New("invalid rebuilt durable-root successor")
	}
	allocator := freelist.New(p, 0)
	if err := allocator.EnableCOWV1(current.Freelist, freelist.NewReservationLedger()); err != nil {
		return err
	}
	directory, err := rebuildDependencyDirectoryV2(p, allocator, next.resources)
	if err != nil {
		return err
	}
	var manifest *rootpublication.DependencyManifestV1
	auxiliaryCount := 1
	if directory.RootPageID == 0 {
		manifest, err = durableManifestFromResourcesV1(next.resources)
		if err != nil {
			return err
		}
		defer manifest.ReleaseOwnedMetadataV1()
		auxiliaryCount += int(manifest.PageCount())
	}
	// Retire every page owned exclusively by the older replacement slot
	// (roots[0]) with LastReachableCommitSeq == current.Record.CommitSeq.
	// Structurally exclude EVERY page reachable from the successor (user root,
	// system root, all collection roots under system root, and the successor's
	// dependency directory) so shared subtrees can never be retired. While
	// MetaPage0ID remains a recoverable slot, oldestCommit ==
	// current.Record.CommitSeq keeps all retired pages protected from reuse;
	// as soon as a subsequent commit or fallback refresh supersedes MetaPage0ID,
	// PruneWithCapability automatically promotes them to FreelistFree instead
	// of orphaning them permanently in index.db.
	var retirements []freelist.COWRetirementV1
	retiredSeen := make(map[uint64]struct{}, len(older.pages))
	var olderRetirePages []uint64
	retireOlderPages := len(older.pages) > 0 && (older.meta.UserRootPageID != meta.UserRootPageID || older.meta.SystemRootPageID != meta.SystemRootPageID)
	retireReplacedDir := current.Record.Directory.RootPageID != 0 && current.Record.Directory.RootPageID != directory.RootPageID
	var successorReachable map[uint64]struct{}
	if retireOlderPages {
		successorReachable, err = collectRebuiltSuccessorReachablePagesV1(p, reader, meta, directory)
		if err != nil {
			return err
		}
	} else if retireReplacedDir && directory.RootPageID != 0 {
		successorDirPages, err := tree.New(p, nil, directory.RootPageID).CollectPageIDs()
		if err != nil {
			return fmt.Errorf("collect rebuilt successor dependency directory pages: %w", err)
		}
		successorReachable = make(map[uint64]struct{}, len(successorDirPages))
		for _, id := range successorDirPages {
			successorReachable[id] = struct{}{}
		}
	}
	addOlderRetire := func(id uint64) {
		if id < 2 || id >= current.Freelist.HighWater() || id == meta.UserRootPageID || id == meta.SystemRootPageID {
			return
		}
		if _, reachable := successorReachable[id]; reachable {
			return
		}
		if current.Freelist.Allocatable(id) {
			return
		}
		if _, dup := retiredSeen[id]; dup {
			return
		}
		retiredSeen[id] = struct{}{}
		olderRetirePages = append(olderRetirePages, id)
	}
	if retireOlderPages {
		for _, id := range older.pages {
			addOlderRetire(id)
		}
	}
	if retireReplacedDir {
		dirPages, err := tree.New(p, nil, current.Record.Directory.RootPageID).CollectPageIDs()
		if err != nil {
			return fmt.Errorf("collect replaced dependency directory pages: %w", err)
		}
		for _, id := range dirPages {
			addOlderRetire(id)
		}
	}
	if len(olderRetirePages) > 0 {
		retirements = append(retirements, freelist.COWRetirementV1{
			PageIDs:                olderRetirePages,
			LastReachableCommitSeq: current.Record.CommitSeq,
		})
	}
	capability, err := freelist.NewReuseCapability(current.Record.CommitSeq, current.Record.CommitSeq, 0)
	if err != nil {
		return err
	}
	var candidateID freelist.CandidateIDV1
	binary.LittleEndian.PutUint64(candidateID[:8], meta.CommitSeq)
	binary.LittleEndian.PutUint64(candidateID[8:], meta.UserRootPageID^meta.SystemRootPageID^uint64(MetaPage1ID))
	prepared, err := allocator.PrepareCOWCandidateRetiringV1(
		current.Freelist.GenerationID()+1,
		meta.CommitSeq,
		candidateID,
		capability,
		retirements,
		auxiliaryCount,
		freelist.NewMemoryPageStoreV1(),
	)
	if err != nil {
		return err
	}
	generation := prepared.Candidate().Generation()
	auxiliary := prepared.AuxiliaryPageIDs()
	if generation == nil || len(auxiliary) != auxiliaryCount {
		return errors.New("incomplete rebuilt durable-root successor COW generation")
	}
	if err := p.Truncate(generation.HighWater()); err != nil {
		return err
	}
	for _, image := range prepared.Candidate().Pages() {
		if err := p.Write(image.PageID, image.Data); err != nil {
			return fmt.Errorf("write rebuilt successor COW page %d: %w", image.PageID, err)
		}
	}
	sink := durablePagerSinkV1{pager: p}
	var manifestRef rootpublication.DependencyManifestRefV1
	if manifest != nil {
		manifestRef, err = manifest.Materialize(auxiliary[0], sink)
		if err != nil {
			return err
		}
	}
	recordPageID := auxiliary[len(auxiliary)-1]
	meta.TotalPages = generation.HighWater()
	meta.FreelistHeadID = 0
	durableSeq := current.Record.DurableSeq + 1
	if durableSeq > meta.CommitSeq {
		return errors.New("rebuilt durable-root successor sequence exceeds commit frontier")
	}
	record := rootpublication.DurableRootRecordV1{
		CommitSeq: meta.CommitSeq, DurableSeq: durableSeq,
		UserRootPageID: meta.UserRootPageID, SystemRootPageID: meta.SystemRootPageID,
		TotalPages: meta.TotalPages, MaxEntryRevision: meta.MaxEntryRevision,
		AppliedCommandLSN: meta.AppliedCommandLSN, LastCommitHeight: meta.LastCommitHeight,
		Freelist: generation.GenerationRef(), FreelistFreeCount: generation.FreeCount(), FreelistRetiredCount: generation.RetiredCount(),
		Manifest:           manifestRef,
		Directory:          directory,
		ParentRecordPageID: current.Meta.RootRecordPageID, ParentCommitSeq: current.Meta.CommitSeq,
		ParentRecordDigest:   current.Meta.RootRecordDigest,
		MetaProjectionDigest: page.DurableMetaProjectionDigestV1(meta.CommitSeq, durableSeq, recordPageID),
	}
	recordImage, recordDigest, err := record.EncodePage(recordPageID)
	if err != nil {
		return err
	}
	if err := p.Write(recordPageID, recordImage); err != nil {
		return err
	}
	durableMeta, err := page.NewDurableMetaV1(meta.CommitSeq, durableSeq, recordPageID, recordDigest)
	if err != nil {
		return err
	}
	_, err = executeDurableRootStorageTransactionV1(durableRootStorageTransactionV1{
		resources: next.resources,
		syncIndex: p.Sync,
		sink:      sink,
		target:    MetaPage1ID,
		meta:      durableMeta,
		syncMeta:  func() error { return p.SyncPages([]uint64{MetaPage1ID}) },
		dir:       dir,
		indexPath: indexPath,
	})
	return err
}

func (db *DB) installDurableRootSelectionV1(selected durableRootSelectionV1) {
	db.durableRoot = durableRootRuntimeFromSelectionV1(selected)
	db.meta = page.MetaPageBody{
		CommitSeq: selected.Record.CommitSeq, UserRootPageID: selected.Record.UserRootPageID,
		SystemRootPageID: selected.Record.SystemRootPageID, TotalPages: selected.Record.TotalPages,
		LastCommitHeight: selected.Record.LastCommitHeight, AppliedCommandLSN: selected.Record.AppliedCommandLSN,
		MaxEntryRevision: selected.Record.MaxEntryRevision,
	}
	db.metaPageID = selected.Slot
}

func durableRootRuntimeFromSelectionV1(selected durableRootSelectionV1) durableRootRuntimeV1 {
	return durableRootRuntimeV1{
		meta: selected.Meta, record: selected.Record, manifest: selected.Manifest,
		slot: selected.Slot, slotCommit: selected.SlotCommits, slotResources: selected.SlotResources,
		slotMeta: selected.SlotMetas, slotRecord: selected.SlotRecords,
	}
}

// registerDurableManifestValueLogSegmentsV1 resolves only exact value-log and
// outer-leaf segment identities named by the bounded durable inventory. The
// physical path is derived from the resource kind and encoded file ID;
// DiagnosticPath is checked against that derivation and is never used as
// discovery authority.
func (db *DB) registerDurableManifestValueLogSegmentsV1(entries []rootpublication.DependencyManifestEntryV1) error {
	if db == nil || db.valueLogManager == nil {
		return fmt.Errorf("%w: value-log manager unavailable", rootpublication.ErrUnresolvedResource)
	}
	for _, entry := range entries {
		var dir string
		switch entry.Kind {
		case rootpublication.ResourceValueLog:
			dir = ValueLogDirPath(db.dir)
		case rootpublication.ResourceOuterLeafLog, rootpublication.ResourceOuterLeafPack:
			dir = LeafLogDirPath(db.dir)
		default:
			continue
		}
		fileID64, err := strconv.ParseUint(entry.ResourceID, 10, 32)
		if err != nil || fileID64 == 0 || entry.Generation != fileID64 {
			return fmt.Errorf("%w: invalid %s resource identity %q/%d", rootpublication.ErrUnresolvedResource, entry.Kind, entry.ResourceID, entry.Generation)
		}
		fileID := uint32(fileID64)
		lane, _ := valuelog.DecodeFileID(fileID)
		outerLeaf := entry.Kind == rootpublication.ResourceOuterLeafLog || entry.Kind == rootpublication.ResourceOuterLeafPack
		if outerLeaf != (lane == valuelog.ReservedLeafLogLaneID) {
			return fmt.Errorf("%w: file %d namespace does not match durable kind %q", rootpublication.ErrResourceConflict, fileID, entry.Kind)
		}
		path := valuelog.SegmentPath(dir, fileID)
		diagnosticPath, err := durableDiagnosticPathV1(db.dir, path)
		if err != nil || diagnosticPath != entry.DiagnosticPath {
			return fmt.Errorf("%w: %s file %d path %q differs from canonical namespace %q", rootpublication.ErrResourceConflict, entry.Kind, fileID, entry.DiagnosticPath, diagnosticPath)
		}
		if db.remoteValueLogSegmentsAdmitted() && db.valueLogManager.HasRemoteSegment(fileID) {
			continue
		}
		if err := db.valueLogManager.RegisterSegment(path, fileID); err != nil {
			return fmt.Errorf("register manifest %s file %d: %w", entry.Kind, fileID, err)
		}
	}
	return nil
}

func (db *DB) validateDurableDependencyManifestV1(manifest *rootpublication.DependencyManifestV1) (*rootpublication.StableResourceSet, error) {
	if manifest == nil {
		return nil, rootpublication.ErrDependencyManifestFormat
	}
	if manifest.HasOwnedMetadataV1() {
		var resources *rootpublication.StableResourceSet
		metadata := manifest.MetadataOwnerV1()
		err := manifest.WithEntriesV1(func(entries []rootpublication.DependencyManifestEntryV1) error {
			var err error
			resources, err = db.validateDurableDependencyEntriesWithMetadataV1(entries, false, metadata)
			return err
		})
		if err != nil {
			err = fmt.Errorf("dependency owned manifest validation: %w", err)
		}
		return resources, err
	}
	return db.validateDurableDependencyEntriesV1(manifest.Entries(), false)
}

// physicalOnly leaves directory logical records to the streaming validator.
func (db *DB) validateDurableDependencyEntriesV1(entries []rootpublication.DependencyManifestEntryV1, physicalOnly bool) (*rootpublication.StableResourceSet, error) {
	return db.validateDurableDependencyEntriesWithMetadataV1(entries, physicalOnly, nil)
}
func (db *DB) validateDurableDependencyEntriesWithMetadataV1(entries []rootpublication.DependencyManifestEntryV1, physicalOnly bool, metadata *retainedalloc.Owner) (_ *rootpublication.StableResourceSet, retErr error) {
	// Registered first so cleanup refusals retain the same stage context.
	defer func() {
		if retErr != nil {
			retErr = fmt.Errorf("dependency entry validation (physical-only=%t): %w", physicalOnly, retErr)
		}
	}()
	if len(entries) == 0 {
		return nil, nil
	}
	if db == nil || db.valueLogManager == nil {
		return nil, fmt.Errorf("%w: value-log manager unavailable", rootpublication.ErrUnresolvedResource)
	}
	if err := db.registerDurableManifestValueLogSegmentsV1(entries); err != nil {
		return nil, fmt.Errorf("dependency value-log registration: %w", err)
	}
	set := db.valueLogManager.CurrentSetNoRefresh()
	defer func() { retErr = errors.Join(retErr, db.valueLogManager.Release(set)) }()
	var builder *rootpublication.StableResourceSetBuilder
	if metadata == nil {
		builder = rootpublication.NewStableResourceSetBuilder()
	} else {
		var err error
		builder, err = rootpublication.NewStableResourceSetBuilderWithMetadata(metadata)
		if err != nil {
			return nil, err
		}
	}
	abandon := true
	defer func() {
		if abandon {
			retErr = errors.Join(retErr, builder.AbandonWithError())
		}
	}()
	for _, entry := range entries {
		var reachability rootpublication.ReachabilityField
		var logicalLane string
		switch entry.Kind {
		case rootpublication.ResourceValueLog:
			reachability = rootpublication.ReachabilityValueLogPointer
			logicalLane = "db/value-log"
		case rootpublication.ResourceOuterLeafLog:
			reachability = rootpublication.ReachabilityOuterLeafRawPointer
			logicalLane = "db/outer-leaf-raw"
		case rootpublication.ResourceOuterLeafPack:
			if db.remoteValueLogSegmentsAdmitted() {
				fileID64, err := strconv.ParseUint(entry.ResourceID, 10, 32)
				if err != nil || fileID64 == 0 || entry.Generation != fileID64 {
					return nil, fmt.Errorf("%w: invalid %s resource identity %q/%d", rootpublication.ErrUnresolvedResource, entry.Kind, entry.ResourceID, entry.Generation)
				}
				fileID := uint32(fileID64)
				lane, _ := valuelog.DecodeFileID(fileID)
				if lane != valuelog.ReservedLeafLogLaneID {
					return nil, fmt.Errorf("%w: file %d namespace does not match durable kind %q", rootpublication.ErrResourceConflict, fileID, entry.Kind)
				}
				file := set.Files[fileID]
				if file != nil && file.IsRemote() && !file.IsZombie.Load() {
					diagnosticPath, err := durableDiagnosticPathV1(db.dir, file.Path)
					if err != nil || diagnosticPath != entry.DiagnosticPath {
						return nil, fmt.Errorf("%w: %s file %d path differs from manifest", rootpublication.ErrResourceConflict, entry.Kind, fileID)
					}
					if uint64(file.RemoteSize()) < entry.Frontier.Bytes {
						return nil, fmt.Errorf("%w: remote %s file %d size %d < required frontier %d", rootpublication.ErrResourceConflict, entry.Kind, fileID, file.RemoteSize(), entry.Frontier.Bytes)
					}
					continue
				}
			}
			if err := db.validateGenericDurableDependencyEntryWithMetadataV1(builder, entry, physicalOnly, metadata); err != nil {
				return nil, fmt.Errorf("dependency kind=%q path=%q generic admission: %w", entry.Kind, entry.DiagnosticPath, err)
			}
			continue
		default:
			if err := db.validateGenericDurableDependencyEntryWithMetadataV1(builder, entry, physicalOnly, metadata); err != nil {
				return nil, fmt.Errorf("dependency kind=%q path=%q generic admission: %w", entry.Kind, entry.DiagnosticPath, err)
			}
			continue
		}
		fileID64, err := strconv.ParseUint(entry.ResourceID, 10, 32)
		if err != nil || fileID64 == 0 || entry.Generation != fileID64 || entry.LogicalLane != logicalLane {
			return nil, fmt.Errorf("%w: invalid %s resource identity %q/%d", rootpublication.ErrUnresolvedResource, entry.Kind, entry.ResourceID, entry.Generation)
		}
		if len(entry.Reachability) != 1 || entry.Reachability[0] != reachability || len(entry.LogicalObligations) != 0 {
			return nil, fmt.Errorf("%w: %s resource %q has invalid reachability or logical obligations", rootpublication.ErrUnresolvedResource, entry.Kind, entry.ResourceID)
		}
		fileID := uint32(fileID64)
		lane, _ := valuelog.DecodeFileID(fileID)
		if (entry.Kind == rootpublication.ResourceOuterLeafLog) != (lane == valuelog.ReservedLeafLogLaneID) {
			return nil, fmt.Errorf("%w: file %d namespace does not match durable kind %q", rootpublication.ErrResourceConflict, fileID, entry.Kind)
		}
		file := set.Files[fileID]
		if db.remoteValueLogSegmentsAdmitted() && file != nil && file.IsRemote() && !file.IsZombie.Load() {
			diagnosticPath, err := durableDiagnosticPathV1(db.dir, file.Path)
			if err != nil || diagnosticPath != entry.DiagnosticPath {
				return nil, fmt.Errorf("%w: %s file %d path differs from manifest", rootpublication.ErrResourceConflict, entry.Kind, fileID)
			}
			if uint64(file.RemoteSize()) < entry.Frontier.Bytes {
				return nil, fmt.Errorf("%w: remote %s file %d size %d < required frontier %d", rootpublication.ErrResourceConflict, entry.Kind, fileID, file.RemoteSize(), entry.Frontier.Bytes)
			}
			continue
		}
		if file == nil || file.File == nil || file.IsZombie.Load() {
			return nil, fmt.Errorf("%w: %s file %d is missing", rootpublication.ErrUnresolvedResource, entry.Kind, fileID)
		}
		diagnosticPath, err := durableDiagnosticPathV1(db.dir, file.Path)
		if err != nil || diagnosticPath != entry.DiagnosticPath {
			return nil, fmt.Errorf("%w: %s file %d path differs from manifest", rootpublication.ErrResourceConflict, entry.Kind, fileID)
		}
		token, err := db.valueLogManager.StableResourceToken(fileID, valuelog.StableResourceRegistration{
			Kind: entry.Kind, LogicalLane: entry.LogicalLane,
			Generation: entry.Generation, DiagnosticPath: entry.DiagnosticPath,
			Reachability: reachability, MetadataOwner: metadata,
		})
		if err != nil {
			return nil, fmt.Errorf("dependency kind=%q path=%q value-log constructor: %w", entry.Kind, entry.DiagnosticPath, err)
		}
		if err := token.WithPinnedFile(func(child *os.File) error {
			if entry.Namespace != nil && !rootpublication.SamePhysicalIdentity(file.RegisteredParentIdentity(), entry.Namespace.ParentIdentity) {
				return fmt.Errorf("%w: dependency kind=%q path=%q registered value-log parent identity", rootpublication.ErrResourceConflict, entry.Kind, entry.DiagnosticPath)
			}
			return validateDurableDependencyContentDescriptorV1(db.dir, child, entry, physicalOnly)
		}); err != nil {
			defer func(original *rootpublication.StableResourceToken) {
				retErr = errors.Join(retErr, original.ReleaseWithError())
			}(token)
			return nil, err
		}
		identity := token.Identity()
		frontier := token.Frontier()
		if identity.Generation != entry.Identity.Generation || !rootpublication.SamePhysicalIdentity(identity, entry.Identity) || token.Digest() != entry.Digest {
			defer func(original *rootpublication.StableResourceToken) {
				retErr = errors.Join(retErr, original.ReleaseWithError())
			}(token)
			return nil, fmt.Errorf("%w: %s file %d identity or digest differs from manifest", rootpublication.ErrResourceConflict, entry.Kind, fileID)
		}
		if frontier.Bytes < entry.Frontier.Bytes || frontier.MaxLSN < entry.Frontier.MaxLSN {
			defer func(original *rootpublication.StableResourceToken) {
				retErr = errors.Join(retErr, original.ReleaseWithError())
			}(token)
			return nil, fmt.Errorf("%w: %s file %d frontier is below required manifest frontier", rootpublication.ErrFrontierBeyondResource, entry.Kind, fileID)
		}
		if err := builder.Add(token); err != nil {
			defer func(original *rootpublication.StableResourceToken) {
				retErr = errors.Join(retErr, original.ReleaseWithError())
			}(token)
			return nil, fmt.Errorf("dependency kind=%q path=%q value-log builder Add: %w", entry.Kind, entry.DiagnosticPath, err)
		}
	}
	resources, err := builder.Freeze()
	if err != nil {
		return nil, fmt.Errorf("dependency resource builder Freeze: %w", err)
	}
	abandon = false
	return resources, nil
}

func durableDependencyPathV1(root, relative string) (string, error) {
	if root == "" || relative == "" || filepath.IsAbs(relative) {
		return "", rootpublication.ErrUnresolvedResource
	}
	clean := filepath.Clean(filepath.FromSlash(relative))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) || filepath.ToSlash(clean) != relative {
		return "", rootpublication.ErrUnresolvedResource
	}
	return filepath.Join(root, clean), nil
}

// durableDependencyPathForKindV1 resolves durable dependencies relative to the
// publishing backend directory (dictionaries and templates both live directly
// inside maindb's SystemRootPageID / value_vlog).
func durableDependencyPathForKindV1(mainDir, _ string, _ rootpublication.ResourceKind, relative string) (string, error) {
	return durableDependencyPathV1(mainDir, relative)
}

func durableColumnSegmentDigestV1(lane string, fileID uint32) [32]byte {
	namespace := []byte(lane)
	raw := make([]byte, 4+len(namespace)+4)
	binary.LittleEndian.PutUint32(raw[:4], uint32(len(namespace)))
	copy(raw[4:], namespace)
	binary.LittleEndian.PutUint32(raw[4+len(namespace):], fileID)
	return sha256.Sum256(raw)
}

func durableColumnLogicalObligationDigestV1(obligation rootpublication.StableLogicalObligation) [32]byte {
	appendString := func(raw []byte, value string) []byte {
		var size [4]byte
		binary.LittleEndian.PutUint32(size[:], uint32(len(value)))
		raw = append(raw, size[:]...)
		return append(raw, value...)
	}
	appendUint64 := func(raw []byte, value uint64) []byte {
		var encoded [8]byte
		binary.LittleEndian.PutUint64(encoded[:], value)
		return append(raw, encoded[:]...)
	}
	appendUint32 := func(raw []byte, value uint32) []byte {
		var encoded [4]byte
		binary.LittleEndian.PutUint32(encoded[:], value)
		return append(raw, encoded[:]...)
	}
	raw := make([]byte, 0, len(obligation.Class)+len(obligation.Kind)+len(obligation.Namespace)+len(obligation.Reachability)+75)
	raw = appendString(raw, obligation.Class)
	raw = appendString(raw, obligation.Kind)
	raw = appendString(raw, obligation.Namespace)
	raw = appendUint64(raw, obligation.Generation)
	raw = appendUint64(raw, obligation.PartID)
	raw = appendUint32(raw, uint32(obligation.FileID))
	raw = appendUint64(raw, uint64(obligation.Offset))
	raw = appendUint64(raw, uint64(obligation.Length))
	raw = appendUint32(raw, obligation.Checksum)
	raw = appendString(raw, string(obligation.Reachability))
	return sha256.Sum256(raw)
}

func validateDurableDependencyContentV1(file *os.File, entry rootpublication.DependencyManifestEntryV1) error {
	return validateDurableDependencyContent(file, entry, false)
}

func validateDurableDependencyContent(file *os.File, entry rootpublication.DependencyManifestEntryV1, physicalOnly bool) error {
	if file == nil || entry.Frontier.Bytes == 0 || entry.Frontier.MaxLSN != 0 || len(entry.Frontier.RIDs()) != 0 {
		return fmt.Errorf("%w: invalid external frontier for %q", rootpublication.ErrUnresolvedResource, entry.DiagnosticPath)
	}
	if entry.Frontier.Bytes > math.MaxInt64 {
		return fmt.Errorf("%w: external frontier exceeds readable range for %q", rootpublication.ErrFrontierBeyondResource, entry.DiagnosticPath)
	}
	switch entry.Kind {
	case rootpublication.ResourceColumnAsset, rootpublication.ResourceTypedColumnAsset, rootpublication.ResourceVectorGraphPack:
		fileID, err := strconv.ParseUint(entry.ResourceID, 10, 32)
		if err != nil || fileID == 0 || entry.Generation != fileID || entry.Digest != durableColumnSegmentDigestV1(entry.LogicalLane, uint32(fileID)) {
			return fmt.Errorf("%w: invalid column resource identity or digest", rootpublication.ErrResourceConflict)
		}
		if !physicalOnly && len(entry.LogicalObligations) == 0 {
			return fmt.Errorf("%w: column resource has no logical obligations", rootpublication.ErrUnresolvedResource)
		}
		for _, obligation := range entry.LogicalObligations {
			if obligation.Class != "column-asset-ref-v1" || obligation.Namespace != entry.LogicalLane || obligation.FileID != fileID ||
				obligation.Offset < 0 || obligation.Length <= 0 || uint64(obligation.Offset) > entry.Frontier.Bytes ||
				uint64(obligation.Length) > entry.Frontier.Bytes-uint64(obligation.Offset) ||
				obligation.Digest != durableColumnLogicalObligationDigestV1(obligation) {
				return fmt.Errorf("%w: invalid column logical obligation", rootpublication.ErrResourceConflict)
			}
		}
		if err := validateColumnLogicalObligationChecksums(file, entry.LogicalObligations); err != nil {
			return err
		}
	case rootpublication.ResourceOuterLeafPack:
		fileID, err := strconv.ParseUint(entry.ResourceID, 10, 32)
		if err != nil || fileID == 0 || entry.Generation != fileID {
			return fmt.Errorf("%w: invalid packed outer-leaf identity", rootpublication.ErrResourceConflict)
		}
		digest, err := stablePackedSegmentDigest(file, uint32(fileID), entry.Frontier.Bytes)
		if err != nil || digest != entry.Digest {
			return fmt.Errorf("%w: packed outer-leaf digest mismatch", rootpublication.ErrResourceConflict)
		}
	case rootpublication.ResourceOuterLeafManifest:
		data, err := io.ReadAll(io.NewSectionReader(file, 0, int64(entry.Frontier.Bytes)))
		if err != nil {
			return fmt.Errorf("read outer-leaf manifest: %w", err)
		}
		if sha256.Sum256(data) != entry.Digest {
			return fmt.Errorf("%w: outer-leaf manifest digest mismatch", rootpublication.ErrResourceConflict)
		}
		manifest, err := decodeLeafGenerationManifest(data, entry.ResourceID)
		if err != nil || manifest.ManifestRevision != entry.Generation {
			return fmt.Errorf("%w: outer-leaf manifest revision differs from durable dependency", rootpublication.ErrResourceConflict)
		}
	case rootpublication.ResourceDictionary, rootpublication.ResourceTemplate:
		// Their producer-canonical logical digests bind definitions while the
		// exact index/value-log identities and frontiers below fence replacement.
		// Traversing nested stores here would violate bounded root recovery.
		if !physicalOnly && len(entry.LogicalObligations) == 0 {
			return fmt.Errorf("%w: transitive resource has no logical obligations", rootpublication.ErrUnresolvedResource)
		}
	default:
		return fmt.Errorf("%w: unsupported durable dependency kind %q", rootpublication.ErrUnresolvedResource, entry.Kind)
	}
	return nil
}

func (db *DB) validateGenericDurableDependencyEntryV1(builder *rootpublication.StableResourceSetBuilder, entry rootpublication.DependencyManifestEntryV1) error {
	return db.validateGenericDurableDependencyEntry(builder, entry, false)
}

func (db *DB) validateGenericDurableDependencyEntry(builder *rootpublication.StableResourceSetBuilder, entry rootpublication.DependencyManifestEntryV1, physicalOnly bool) error {
	return db.validateGenericDurableDependencyEntryWithMetadataV1(builder, entry, physicalOnly, nil)
}
func isRemoteColumnAssetKindV1(kind rootpublication.ResourceKind) bool {
	switch kind {
	case rootpublication.ResourceColumnAsset, rootpublication.ResourceTypedColumnAsset, rootpublication.ResourceVectorGraphPack:
		return true
	default:
		return false
	}
}

func validateRemoteColumnDurableDependencyMetadataV1(size int64, entry rootpublication.DependencyManifestEntryV1, physicalOnly bool) error {
	if entry.Frontier.Bytes == 0 || entry.Frontier.MaxLSN != 0 || len(entry.Frontier.RIDs()) != 0 {
		return fmt.Errorf("%w: invalid external frontier for %q", rootpublication.ErrUnresolvedResource, entry.DiagnosticPath)
	}
	if entry.Frontier.Bytes > math.MaxInt64 {
		return fmt.Errorf("%w: external frontier exceeds readable range for %q", rootpublication.ErrFrontierBeyondResource, entry.DiagnosticPath)
	}
	if size < 0 || uint64(size) < entry.Frontier.Bytes {
		return fmt.Errorf("%w: remote %s %q size %d < required frontier %d", rootpublication.ErrResourceConflict, entry.Kind, entry.DiagnosticPath, size, entry.Frontier.Bytes)
	}
	fileID, err := strconv.ParseUint(entry.ResourceID, 10, 32)
	if err != nil || fileID == 0 || entry.Generation != fileID || entry.Digest != durableColumnSegmentDigestV1(entry.LogicalLane, uint32(fileID)) {
		return fmt.Errorf("%w: invalid column resource identity or digest", rootpublication.ErrResourceConflict)
	}
	if !physicalOnly && len(entry.LogicalObligations) == 0 {
		return fmt.Errorf("%w: column resource has no logical obligations", rootpublication.ErrUnresolvedResource)
	}
	for _, obligation := range entry.LogicalObligations {
		if obligation.Class != "column-asset-ref-v1" || obligation.Namespace != entry.LogicalLane || obligation.FileID != fileID ||
			obligation.Offset < 0 || obligation.Length <= 0 || uint64(obligation.Offset) > entry.Frontier.Bytes ||
			uint64(obligation.Length) > entry.Frontier.Bytes-uint64(obligation.Offset) ||
			obligation.Digest != durableColumnLogicalObligationDigestV1(obligation) {
			return fmt.Errorf("%w: invalid column logical obligation", rootpublication.ErrResourceConflict)
		}
	}
	return nil
}

func (db *DB) validateGenericDurableDependencyEntryWithMetadataV1(builder *rootpublication.StableResourceSetBuilder, entry rootpublication.DependencyManifestEntryV1, physicalOnly bool, metadata *retainedalloc.Owner) error {
	if db == nil || builder == nil {
		return fmt.Errorf("%w: durable dependency validator unavailable", rootpublication.ErrUnresolvedResource)
	}
	if db.remoteValueLogSegmentsAdmitted() && isRemoteColumnAssetKindV1(entry.Kind) {
		if _, size, ok := db.lookupRemoteColumnAsset(entry.DiagnosticPath); ok {
			if err := validateRemoteColumnDurableDependencyMetadataV1(size, entry, physicalOnly); err != nil {
				return err
			}
			for _, reachability := range entry.Reachability {
				policy, ok := rootpublication.StableResourcePolicyFor(reachability)
				if !ok || !policy.Registerable || policy.Kind != entry.Kind {
					return fmt.Errorf("%w: invalid reachability %q for kind %q", rootpublication.ErrResourceConflict, reachability, entry.Kind)
				}
			}
			return nil
		}
	}
	path, err := durableDependencyPathForKindV1(db.dir, "", entry.Kind, entry.DiagnosticPath)
	if err != nil {
		return err
	}
	parent, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer parent.Close()
	file, err := rootpublication.OpenStableChildFile(parent, filepath.Base(path), os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	if err = validateDurableDependencyDescriptorV1(db.dir, parent, file, entry, physicalOnly); err != nil {
		return err
	}
	identity, err := rootpublication.StableIdentityFromFile(file)
	if err != nil {
		return err
	}
	registry := db.StableResourceIdentityPinRegistry()
	for _, reachability := range entry.Reachability {
		policy, ok := rootpublication.StableResourcePolicyFor(reachability)
		if !ok || !policy.Registerable || policy.Kind != entry.Kind {
			return fmt.Errorf("%w: invalid reachability %q for kind %q", rootpublication.ErrResourceConflict, reachability, entry.Kind)
		}
		charge := retainedalloc.AllocationCharge(uint64(len(entry.LogicalObligations)) * uint64(unsafe.Sizeof(rootpublication.StableLogicalObligation{})))
		if metadata != nil {
			if err := metadata.AddPending(charge); err != nil {
				return err
			}
		}
		obligations := make([]rootpublication.StableLogicalObligation, 0, len(entry.LogicalObligations))
		// Constructor copies are independently admitted; the resolver scratch and
		// borrowed manifest fields never become the output's lifetime authority.
		defer func() {
			clear(obligations)
			if metadata != nil {
				metadata.RemovePending(charge)
			}
		}()
		for _, obligation := range entry.LogicalObligations {
			if obligation.Reachability == reachability {
				obligations = append(obligations, obligation)
			}
		}
		namespace, err := rootpublication.NewRecoveredStableNamespaceTokenWithMetadata(rootpublication.StableNamespaceSpec{
			Parent: parent, LinkedResource: file, ParentGeneration: entry.Namespace.ParentIdentity.Generation,
			Operation: entry.Namespace.Operation, OldName: entry.Namespace.OldName, NewName: entry.Namespace.NewName,
			DiagnosticPath: entry.Namespace.DiagnosticPath,
		}, entry.Namespace.ParentIdentity, metadata, registry)
		if err != nil {
			return fmt.Errorf("dependency kind=%q path=%q recovered namespace constructor: %w", entry.Kind, entry.DiagnosticPath, err)
		}
		if err := registry.Observe(identity); err != nil {
			return fmt.Errorf("dependency kind=%q path=%q observe: %w", entry.Kind, entry.DiagnosticPath, errors.Join(err, namespace.ReleaseWithError()))
		}
		observed := true
		token, err := rootpublication.NewStableProducerResourceToken(rootpublication.StableResourceSpec{
			Kind: entry.Kind, LogicalLane: entry.LogicalLane, ResourceID: entry.ResourceID,
			Generation: entry.Generation, DiagnosticPath: entry.DiagnosticPath, File: file,
			Frontier: entry.Frontier, Digest: entry.Digest, Reachability: reachability,
			Namespace: namespace, LogicalObligations: obligations, ContentSynced: true, PinRegistry: registry,
			OriginalObservation: registry, MetadataOwner: metadata,
		}, policy.Classification)
		if err != nil {
			if observed {
				err = errors.Join(err, registry.Unobserve(identity))
			}
			return fmt.Errorf("dependency kind=%q path=%q producer constructor field=%q: %w", entry.Kind, entry.DiagnosticPath, reachability, errors.Join(err, namespace.ReleaseWithError()))
		}
		observed = false
		if err := builder.Add(token); err != nil {
			return fmt.Errorf("dependency kind=%q path=%q builder Add field=%q: %w", entry.Kind, entry.DiagnosticPath, reachability, errors.Join(err, token.ReleaseWithError(), namespace.ReleaseWithError()))
		}
		if err := namespace.ReleaseWithError(); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) releaseDurableRootResourcesV1() error {
	if db == nil {
		return nil
	}
	db.durablePublishMu.Lock()
	db.ordinaryLeafManifestCache = ordinaryLeafManifestCache{}
	primary := db.durableRoot.primary
	resources := db.durableRoot.slotResources
	pending := db.durableRoot.pending
	ambiguous := db.durableRoot.ambiguous
	if primary != nil {
		// The actual terminal DBState owns one current root edge. Runtime.current
		// is only a projection alias and may lag foreground publications.
		primary.current = nil
		if state := db.state.Load(); state != nil {
			primary.current = state.primaryRoot
		}
		primary.slotResources = resources
	}
	db.durablePublishMu.Unlock()
	if primary != nil {
		var arena *primaryarena.Arena
		if idx := db.idx.Load(); idx != nil {
			arena = idx.primary
		}
		if err := db.releaseOriginalPrimaryRuntimeV5(arena, primary); err != nil {
			return err // SAME descriptor still reachable in original DB discovery.
		}
		db.durablePublishMu.Lock()
		db.durableRoot.primary = nil
		db.durableRoot.slotResources = [2]*rootpublication.StableResourceSet{}
		db.durablePublishMu.Unlock()
	} else {
		for slot, set := range resources {
			if err := set.ReleaseWithError(); err != nil {
				db.retainOriginalCleanupError(err)
				return err // Original slot remains on the DB on refusal.
			}
			db.durablePublishMu.Lock()
			db.durableRoot.slotResources[slot] = nil
			db.durablePublishMu.Unlock()
		}
	}
	var cleanupErr error
	if err := pending.release(); err != nil {
		cleanupErr = err
	}
	for _, candidate := range ambiguous {
		if err := candidate.release(); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	if cleanupErr != nil {
		return cleanupErr
	}
	db.durablePublishMu.Lock()
	db.durableRoot.pending, db.durableRoot.ambiguous = nil, nil
	db.durablePublishMu.Unlock()
	return nil
}

// sortedDurableResourceFileIDs returns transient capture scratch, never retained by a resource owner.
// Larger captures spill once without limiting the complete registered resource set.
func sortedDurableResourceFileIDs(references map[uint32]struct{}, scratch []uint32) []uint32 {
	ids := scratch[:0]
	if len(references) > cap(ids) {
		ids = make([]uint32, 0, len(references))
	}
	for id := range references {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

const columnObligationVerifyBufBytes = 256 << 10

func verifyColumnLogicalObligationChecksum(file *os.File, obligation rootpublication.StableLogicalObligation, buf []byte) error {
	hash := crc.NewIEEE()
	remaining := obligation.Length
	offset := obligation.Offset
	for remaining > 0 {
		chunk := len(buf)
		if int64(chunk) > remaining {
			chunk = int(remaining)
		}
		n, err := file.ReadAt(buf[:chunk], offset)
		if n > 0 {
			_, _ = hash.Write(buf[:n])
			offset += int64(n)
			remaining -= int64(n)
		}
		if err != nil {
			if err == io.EOF && remaining == 0 {
				break
			}
			return fmt.Errorf("read column logical obligation: %w", err)
		}
		if n == 0 {
			return fmt.Errorf("read column logical obligation: %w", io.ErrUnexpectedEOF)
		}
	}
	if hash.Sum32() != obligation.Checksum {
		return fmt.Errorf("%w: column logical obligation checksum mismatch", rootpublication.ErrResourceConflict)
	}
	return nil
}

func validateColumnLogicalObligationChecksums(file *os.File, obligations []rootpublication.StableLogicalObligation) error {
	if len(obligations) == 0 {
		return nil
	}
	if len(obligations) == 1 {
		bufSize := columnObligationVerifyBufBytes
		if obligations[0].Length < int64(bufSize) {
			bufSize = int(obligations[0].Length)
		}
		return verifyColumnLogicalObligationChecksum(file, obligations[0], make([]byte, bufSize))
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	if workers > len(obligations) {
		workers = len(obligations)
	}
	if workers < 1 {
		workers = 1
	}
	var (
		nextIdx  atomic.Int64
		failed   atomic.Bool
		errMu    sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			buf := make([]byte, columnObligationVerifyBufBytes)
			for !failed.Load() {
				i := int(nextIdx.Add(1) - 1)
				if i >= len(obligations) {
					return
				}
				if err := verifyColumnLogicalObligationChecksum(file, obligations[i], buf); err != nil {
					if failed.CompareAndSwap(false, true) {
						errMu.Lock()
						firstErr = err
						errMu.Unlock()
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}
