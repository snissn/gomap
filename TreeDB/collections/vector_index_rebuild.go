package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

const (
	columnVectorGraphNeighborInsertionLimit          = 32
	maxColumnVectorGraphAdjacencyOrdinal             = uint64(^uint32(0))
	columnVectorGraphLayeredAdjacencyMagic           = ^uint32(0)
	maxColumnGraphRebuildPhysicalRootRewriteAttempts = 3
)

const vectorPartitionConstructionCandidateSampleLimitV1 = 32
const vectorPartitionConstructionCandidateCaptureLimitV1 = 33

func vectorPartitionConstructionSampleIDsV1(rows []columnVectorGraphAssetRow) map[string]struct{} {
	type item struct {
		id   string
		hash [32]byte
	}
	items := make([]item, len(rows))
	for i := range rows {
		items[i] = item{id: string(rows[i].ID), hash: vectorPartitionConstructionSampleHashV1(rows[i].ID)}
	}
	sort.Slice(items, func(i, j int) bool {
		return vectorPartitionConstructionSampleLessV1(items[i].hash, []byte(items[i].id), items[j].hash, []byte(items[j].id))
	})
	if len(items) > vectorPartitionConstructionCandidateCaptureLimitV1 {
		items = items[:vectorPartitionConstructionCandidateCaptureLimitV1]
	}
	out := make(map[string]struct{}, len(items))
	for _, item := range items {
		out[item.id] = struct{}{}
	}
	return out
}

func vectorPartitionConstructionSampleHashV1(id []byte) [32]byte {
	return sha256.Sum256(append([]byte("treedb-4170-candidate-sample-v1/"), id...))
}

func vectorPartitionConstructionSampleLessV1(leftHash [32]byte, leftID []byte, rightHash [32]byte, rightID []byte) bool {
	if cmp := bytes.Compare(leftHash[:], rightHash[:]); cmp != 0 {
		return cmp < 0
	}
	return bytes.Compare(leftID, rightID) < 0
}

var (
	errColumnVectorGraphInvNormEmpty          = errors.New("collections: column_graph vector is empty")
	errColumnVectorGraphInvNormValueNotFinite = errors.New("collections: column_graph vector value is not finite")
	errColumnVectorGraphInvNormNormInvalid    = errors.New("collections: column_graph vector norm must be finite and non-zero")
	errColumnVectorGraphInvNormOutOfRange     = errors.New("collections: column_graph vector inverse norm must be finite and fit float32")
	errColumnGraphRebuildCleanupFailed        = errors.New("collections: column_graph rebuild unpublished asset cleanup failed")
)

var columnVectorGraphCanonicalRowsTestHook struct {
	sync.RWMutex
	hook func()
}

var columnVectorGraphRebuildBeforeBuildTestHook struct {
	sync.RWMutex
	hook func()
}

var columnVectorGraphRebuildBeforePublishTestHook struct {
	sync.RWMutex
	hook func()
}

func setColumnVectorGraphRebuildBeforePublishTestHook(hook func()) func() {
	columnVectorGraphRebuildBeforePublishTestHook.Lock()
	previous := columnVectorGraphRebuildBeforePublishTestHook.hook
	columnVectorGraphRebuildBeforePublishTestHook.hook = hook
	columnVectorGraphRebuildBeforePublishTestHook.Unlock()
	return func() {
		columnVectorGraphRebuildBeforePublishTestHook.Lock()
		columnVectorGraphRebuildBeforePublishTestHook.hook = previous
		columnVectorGraphRebuildBeforePublishTestHook.Unlock()
	}
}

func runColumnVectorGraphRebuildBeforePublishTestHook() {
	columnVectorGraphRebuildBeforePublishTestHook.RLock()
	hook := columnVectorGraphRebuildBeforePublishTestHook.hook
	columnVectorGraphRebuildBeforePublishTestHook.RUnlock()
	if hook != nil {
		hook()
	}
}

var columnVectorGraphRebuildBeforeRetryTestHook struct {
	sync.RWMutex
	hook func(attempt int)
}

func setColumnVectorGraphRebuildBeforeRetryTestHook(hook func(attempt int)) func() {
	columnVectorGraphRebuildBeforeRetryTestHook.Lock()
	previous := columnVectorGraphRebuildBeforeRetryTestHook.hook
	columnVectorGraphRebuildBeforeRetryTestHook.hook = hook
	columnVectorGraphRebuildBeforeRetryTestHook.Unlock()
	return func() {
		columnVectorGraphRebuildBeforeRetryTestHook.Lock()
		columnVectorGraphRebuildBeforeRetryTestHook.hook = previous
		columnVectorGraphRebuildBeforeRetryTestHook.Unlock()
	}
}

func runColumnVectorGraphRebuildBeforeRetryTestHook(attempt int) {
	columnVectorGraphRebuildBeforeRetryTestHook.RLock()
	hook := columnVectorGraphRebuildBeforeRetryTestHook.hook
	columnVectorGraphRebuildBeforeRetryTestHook.RUnlock()
	if hook != nil {
		hook(attempt)
	}
}

var columnVectorGraphRebuildAfterMutationReleaseTestHook struct {
	sync.RWMutex
	hook func(*Collection)
}

func setColumnVectorGraphRebuildAfterMutationReleaseTestHook(hook func(*Collection)) func() {
	columnVectorGraphRebuildAfterMutationReleaseTestHook.Lock()
	previous := columnVectorGraphRebuildAfterMutationReleaseTestHook.hook
	columnVectorGraphRebuildAfterMutationReleaseTestHook.hook = hook
	columnVectorGraphRebuildAfterMutationReleaseTestHook.Unlock()
	return func() {
		columnVectorGraphRebuildAfterMutationReleaseTestHook.Lock()
		columnVectorGraphRebuildAfterMutationReleaseTestHook.hook = previous
		columnVectorGraphRebuildAfterMutationReleaseTestHook.Unlock()
	}
}

func runColumnVectorGraphRebuildAfterMutationReleaseTestHook(c *Collection) {
	columnVectorGraphRebuildAfterMutationReleaseTestHook.RLock()
	hook := columnVectorGraphRebuildAfterMutationReleaseTestHook.hook
	columnVectorGraphRebuildAfterMutationReleaseTestHook.RUnlock()
	if hook != nil {
		hook(c)
	}
}

var columnVectorGraphConstructionMatrixBoundTestHook struct {
	sync.RWMutex
	hook func(*columnGraphHNSWBuilder)
}

var columnVectorGraphConstructionMatrixLastUseTestHook struct {
	sync.RWMutex
	hook func([]columnVectorGraphAssetRow, *columnVectorGraphConstructionMatrix) error
}

func setColumnVectorGraphCanonicalRowsTestHook(hook func()) func() {
	columnVectorGraphCanonicalRowsTestHook.Lock()
	previous := columnVectorGraphCanonicalRowsTestHook.hook
	columnVectorGraphCanonicalRowsTestHook.hook = hook
	columnVectorGraphCanonicalRowsTestHook.Unlock()
	return func() {
		columnVectorGraphCanonicalRowsTestHook.Lock()
		columnVectorGraphCanonicalRowsTestHook.hook = previous
		columnVectorGraphCanonicalRowsTestHook.Unlock()
	}
}

func runColumnVectorGraphCanonicalRowsTestHook() {
	columnVectorGraphCanonicalRowsTestHook.RLock()
	hook := columnVectorGraphCanonicalRowsTestHook.hook
	columnVectorGraphCanonicalRowsTestHook.RUnlock()
	if hook != nil {
		hook()
	}
}

func setColumnVectorGraphRebuildBeforeBuildTestHook(hook func()) func() {
	columnVectorGraphRebuildBeforeBuildTestHook.Lock()
	previous := columnVectorGraphRebuildBeforeBuildTestHook.hook
	columnVectorGraphRebuildBeforeBuildTestHook.hook = hook
	columnVectorGraphRebuildBeforeBuildTestHook.Unlock()
	return func() {
		columnVectorGraphRebuildBeforeBuildTestHook.Lock()
		columnVectorGraphRebuildBeforeBuildTestHook.hook = previous
		columnVectorGraphRebuildBeforeBuildTestHook.Unlock()
	}
}

func runColumnVectorGraphRebuildBeforeBuildTestHook() {
	columnVectorGraphRebuildBeforeBuildTestHook.RLock()
	hook := columnVectorGraphRebuildBeforeBuildTestHook.hook
	columnVectorGraphRebuildBeforeBuildTestHook.RUnlock()
	if hook != nil {
		hook()
	}
}

func setColumnVectorGraphConstructionMatrixBoundTestHook(hook func(*columnGraphHNSWBuilder)) func() {
	columnVectorGraphConstructionMatrixBoundTestHook.Lock()
	previous := columnVectorGraphConstructionMatrixBoundTestHook.hook
	columnVectorGraphConstructionMatrixBoundTestHook.hook = hook
	columnVectorGraphConstructionMatrixBoundTestHook.Unlock()
	return func() {
		columnVectorGraphConstructionMatrixBoundTestHook.Lock()
		columnVectorGraphConstructionMatrixBoundTestHook.hook = previous
		columnVectorGraphConstructionMatrixBoundTestHook.Unlock()
	}
}

func runColumnVectorGraphConstructionMatrixBoundTestHook(index *columnGraphHNSWBuilder) {
	columnVectorGraphConstructionMatrixBoundTestHook.RLock()
	hook := columnVectorGraphConstructionMatrixBoundTestHook.hook
	columnVectorGraphConstructionMatrixBoundTestHook.RUnlock()
	if hook != nil {
		hook(index)
	}
}

func setColumnVectorGraphConstructionMatrixLastUseTestHook(hook func([]columnVectorGraphAssetRow, *columnVectorGraphConstructionMatrix) error) func() {
	columnVectorGraphConstructionMatrixLastUseTestHook.Lock()
	previous := columnVectorGraphConstructionMatrixLastUseTestHook.hook
	columnVectorGraphConstructionMatrixLastUseTestHook.hook = hook
	columnVectorGraphConstructionMatrixLastUseTestHook.Unlock()
	return func() {
		columnVectorGraphConstructionMatrixLastUseTestHook.Lock()
		columnVectorGraphConstructionMatrixLastUseTestHook.hook = previous
		columnVectorGraphConstructionMatrixLastUseTestHook.Unlock()
	}
}

func runColumnVectorGraphConstructionMatrixLastUseTestHook(rows []columnVectorGraphAssetRow, matrix *columnVectorGraphConstructionMatrix) error {
	columnVectorGraphConstructionMatrixLastUseTestHook.RLock()
	hook := columnVectorGraphConstructionMatrixLastUseTestHook.hook
	columnVectorGraphConstructionMatrixLastUseTestHook.RUnlock()
	if hook != nil {
		return hook(rows, matrix)
	}
	return nil
}

func takeColumnVectorGraphDurablePublication(prepared *columnVectorGraphPreparedPhysicalAsset, records []columnManifestRecord, activeGeneration uint64, namespace string) (*rootpublication.StableResourceSet, rootpublication.StableLogicalObligationRequirements, error) {
	if err := runColumnVectorGraphStablePublishTestHook(prepared); err != nil {
		return nil, rootpublication.StableLogicalObligationRequirements{}, err
	}
	requirements, err := stableColumnManifestDurableRequirements(records, activeGeneration, namespace)
	if err != nil {
		return nil, rootpublication.StableLogicalObligationRequirements{}, err
	}
	if prepared == nil || prepared.stableResources == nil {
		return nil, rootpublication.StableLogicalObligationRequirements{}, fmt.Errorf("%w: column_graph rebuild produced no exact durable resources", rootpublication.ErrUnresolvedResource)
	}
	resources := prepared.stableResources
	prepared.stableResources = nil
	return resources, requirements, nil
}

func (c *Collection) registerColumnVectorGraphDurablePublication(ctx backenddb.CommandWALPublishContext, prepared *columnVectorGraphPreparedPhysicalAsset, records []columnManifestRecord, activeGeneration uint64, namespace string, base *typedGraphBaseAlias) error {
	resources, requirements, err := takeColumnVectorGraphDurablePublication(prepared, records, activeGeneration, namespace)
	if err != nil {
		return err
	}
	requirements, work, err := c.unionTypedGraphBaseRequirements(requirements, base)
	if err != nil {
		resources.Release()
		return err
	}
	if err := ctx.RecordDurableLogicalObligationRequirementWork(work); err != nil {
		resources.Release()
		return err
	}
	if err := ctx.RegisterDurableLogicalObligationRequirements(requirements); err != nil {
		resources.Release()
		return err
	}
	return ctx.RegisterDurableResources(resources)
}

func reconcileColumnGraphBuildTiming(timing *ColumnGraphBuildTiming) {
	timing.AssetPreparation = max(timing.AssetPreparation, timing.InvNormPreparation+timing.AdjacencyStatePreparation+timing.RowRefPreparation+timing.DocumentIDPreparation+timing.QuantizedPreparation+timing.SearchPackPreparation+timing.ManifestFinalization)
	timing.Publication = max(timing.Publication, timing.AssetPreparation)
	timing.Total = max(timing.Total, timing.Snapshot+timing.RowExtraction+timing.AdjacencyBuild+timing.LocalityRemap+timing.Publication)
}

func (c *Collection) rebuildVectorIndexWithCommandWALIntent(name string, replay *backenddb.CommandWALIntent) (VectorIndexStatus, error) {
	return c.rebuildVectorIndexWithCommandWALIntentAndOwner(name, replay, nil)
}

func (c *Collection) rebuildVectorIndexWithCommandWALIntentAndOwner(name string, replay *backenddb.CommandWALIntent, owner *CommandWALAdmittedCollection) (status VectorIndexStatus, err error) {
	_, fromReplay := replay.ReplayAssignedLSN()
	heldRaw := c != nil && (c.commandWALRawPublishLocked || replay.StagedForPublish())
	canRetryPhysicalRewrite := c != nil && c.db != nil && c.db.CommandWALEnabled() && !fromReplay && !heldRaw && owner == nil
	maxAttempts := 1
	if canRetryPhysicalRewrite {
		maxAttempts = maxColumnGraphRebuildPhysicalRootRewriteAttempts
	}
	var retryWitness *CollectionMeta
	var witnessPtr **CollectionMeta
	if canRetryPhysicalRewrite {
		witnessPtr = &retryWitness
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			runColumnVectorGraphRebuildBeforeRetryTestHook(attempt)
		}
		status, err = c.rebuildVectorIndexWithCommandWALIntentAndOwnerOnce(name, replay, owner, witnessPtr)
		if !canRetryPhysicalRewrite || !isRetriableColumnGraphRebuildPhysicalRootRewrite(err) || attempt+1 >= maxAttempts {
			return status, err
		}
	}
	return status, err
}

func (c *Collection) rebuildVectorIndexWithCommandWALIntentAndOwnerOnce(name string, replay *backenddb.CommandWALIntent, owner *CommandWALAdmittedCollection, retryWitness **CollectionMeta) (status VectorIndexStatus, err error) {
	started := time.Now()
	var timing ColumnGraphBuildTiming
	if err := ValidateIndexName(name); err != nil {
		return VectorIndexStatus{}, err
	}
	if c == nil {
		return VectorIndexStatus{}, errCollectionNil
	}
	if c.db == nil {
		return VectorIndexStatus{}, errCollectionDBNil
	}
	if owner != nil {
		if err := owner.validate(); err != nil {
			return VectorIndexStatus{}, err
		}
		if owner.collection != c {
			return VectorIndexStatus{}, errors.New("collections: foreign rebuild owner")
		}
	} else {
		unlockSchema := c.lockCollectionSchemaRead()
		defer unlockSchema()
	}
	var postUnlockCleanups []func() error
	defer func() {
		for i := len(postUnlockCleanups) - 1; i >= 0; i-- {
			if cleanupErr := postUnlockCleanups[i](); cleanupErr != nil && err != nil {
				err = errors.Join(err, cleanupErr)
			}
		}
	}()
	var unlockRawPublish func()
	defer func() {
		if unlockRawPublish != nil {
			unlockRawPublish()
		}
	}()
	var unlockMutation collectionMutationUnlock
	defer func() { unlockMutation.Unlock() }()
	_, fromReplay := replay.ReplayAssignedLSN()
	heldRaw := c.commandWALRawPublishLocked || replay.StagedForPublish()
	var registerPostUnlockCleanup func(func() error)
	if !heldRaw && owner == nil {
		registerPostUnlockCleanup = func(fn func() error) {
			if fn != nil {
				postUnlockCleanups = append(postUnlockCleanups, fn)
			}
		}
	}
	publicHandoff := c.db.CommandWALEnabled() && !fromReplay && !heldRaw
	acquirePublicationMutation := func() error {
		for {
			var err error
			unlockRawPublish, err = c.db.LockCommandWALPublishWithBarriers()
			if err != nil {
				return err
			}
			if c.writeDomain == nil {
				return nil
			}
			if mutation, ok := c.tryLockMutation(); ok {
				unlockMutation = mutation
				return nil
			}
			unlockRawPublish()
			unlockRawPublish = nil
			waiting := c.lockMutation()
			waiting.Unlock()
		}
	}
	// Pin the index generation before taking raw or mutation: stable capture
	// briefly takes maintenanceMu, which maintenance itself takes before raw.
	var sourcePin *backenddb.Snapshot
	if owner != nil {
		sourcePin = owner.partitionSourcePin
		if sourcePin == nil {
			return VectorIndexStatus{}, errors.New("collections: prepare rebuild lacks pre-raw generation pin")
		}
	}
	if publicHandoff {
		sourcePin = c.db.AcquireStableSnapshot()
		if sourcePin == nil {
			return VectorIndexStatus{}, backenddb.ErrClosed
		}
		defer sourcePin.Close()
		if err := acquirePublicationMutation(); err != nil {
			return VectorIndexStatus{}, err
		}
	} else if owner == nil {
		unlockMutation = c.lockMutation()
	}
	flush := func() error { return c.flushBufferedWritesWithRawPublishState(publicHandoff || heldRaw) }
	if owner != nil {
		flush = func() error { return c.flushBufferedWritesWithRawPublishStateAndCoverage(heldRaw, true, true, false) }
	}
	if err := flush(); err != nil {
		return VectorIndexStatus{}, err
	}

	snapshotStarted := time.Now()
	snap := sourcePin
	if snap == nil {
		snap = c.db.AcquireStableSnapshot()
	} else if commit, system := dbCommitSeqAndSystemRoot(c.db); commit != snapshotCommitSeq(snap) || system != snapshotSystemRoot(snap) {
		// Draining may publish a newer root. The earlier stable-generation pin
		// protects this current ordinary snapshot without a nested maintenance lock.
		snap = c.db.AcquireSnapshot()
	}
	if snap == nil {
		return VectorIndexStatus{}, backenddb.ErrClosed
	}
	if snap != sourcePin {
		defer func() { _ = snap.Close() }()
	}
	if publicHandoff {
		unlockRawPublish()
		unlockRawPublish = nil
	}
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if catalog == nil {
		return VectorIndexStatus{}, errCollectionNotFound
	}
	if err := rejectCatalogRootOverlaysForWrite(catalog); err != nil {
		return VectorIndexStatus{}, err
	}
	baseMeta := catalog.meta
	if retryWitness != nil {
		if *retryWitness == nil {
			copied := copyCollectionMeta(baseMeta)
			*retryWitness = &copied
		} else if !sameCollectionMeta(**retryWitness, baseMeta) {
			return VectorIndexStatus{}, ErrConcurrentMutation
		}
	}
	c.setMeta(baseMeta)
	// Construction keeps its existing source snapshot and mutation exclusion,
	// but must relinquish mutation before waiting for raw publication: a raw
	// barrier (or a staged writer) may already own raw and need that mutation
	// lock. Reacquire in raw -> mutation order without waiting on mutation while
	// holding raw, then reject a changed source before appending any frame.
	preparePublication := func() (bool, error) {
		if !publicHandoff {
			return heldRaw, nil
		}
		unlockMutation.Unlock()
		unlockMutation = collectionMutationUnlock{}
		runColumnVectorGraphRebuildAfterMutationReleaseTestHook(c)
		if err := acquirePublicationMutation(); err != nil {
			return false, err
		}
		if err := c.validateColumnGraphRebuildSource(catalog, snapshotCommitSeq(snap), snapshotSystemRoot(snap)); err != nil {
			return false, err
		}
		return true, nil
	}
	def, ok := findVectorIndex(baseMeta.VectorIndexes, name)
	if !ok {
		return VectorIndexStatus{}, ErrIndexNotFound
	}
	if def.Strategy != VectorIndexStrategyColumnGraph {
		return VectorIndexStatus{}, fmt.Errorf("%w: unsupported vector strategy %q", backenddb.ErrNativeSemanticUnsupported, def.Strategy)
	}
	cfg := baseMeta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.AssetManager == nil {
		status, statusErr := c.columnGraphVectorIndexStatus(def.Name)
		return c.finishRebuildVectorIndexNoopStatus(name, status, statusErr, replay, preparePublication)
	}
	if docFormat := normalizedDocumentFormat(baseMeta.Options.DocumentFormat); docFormat != DocumentFormatJSON && docFormat != DocumentFormatTemplateV1 {
		return VectorIndexStatus{}, fmt.Errorf("collections: column_graph rebuild for %q requires JSON or template-v1 documents, got %q", name, baseMeta.Options.DocumentFormat)
	}
	capture, err := typedGraphBaseCaptureAdmission(baseMeta)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	var baseCopy *typedGraphBaseCopy
	if capture {
		baseCopy, err = prepareTypedGraphBaseCopy(snap, catalog, typedGraphCaptureBudget{records: typedGraphCaptureMaxRecords, bytes: typedGraphCaptureMaxBytes})
		if err != nil {
			return VectorIndexStatus{}, err
		}
	}

	state, ok := snap.StateToken()
	if !ok {
		return VectorIndexStatus{}, backenddb.ErrClosed
	}
	baseCommitSeq := state.CommitSeq
	baseSystemRoot := state.SystemRootPageID
	rootName := collectionColumnManifestRootName(baseMeta.Name)
	baseManifestRootID := catalog.rootID(rootName)
	if baseManifestRootID == 0 {
		timing.Snapshot = collectionObservedElapsedSince(snapshotStarted)
		rowsStarted := time.Now()
		if columnStoreTypedScalarIndexesSupported(catalog.meta) {
			if err := validateColumnVectorGraphEmptyTypedSource(snap, catalog); err != nil {
				return VectorIndexStatus{}, err
			}
			timing.RowExtraction = collectionObservedElapsedSince(rowsStarted)
			return c.rebuildEmptyColumnGraphVectorIndexWithoutBaseManifestRoot(name, catalog, baseMeta, def, *cfg, baseCommitSeq, baseSystemRoot, rootName, replay, started, &timing, baseCopy, preparePublication, registerPostUnlockCleanup)
		}
		rows, err := c.columnVectorGraphRowsFromCatalogSnapshot(snap, catalog, def)
		timing.RowExtraction = collectionObservedElapsedSince(rowsStarted)
		if err != nil {
			return VectorIndexStatus{}, err
		}
		if len(rows) == 0 {
			return c.rebuildEmptyColumnGraphVectorIndexWithoutBaseManifestRoot(name, catalog, baseMeta, def, *cfg, baseCommitSeq, baseSystemRoot, rootName, replay, started, &timing, baseCopy, preparePublication, registerPostUnlockCleanup)
		}
		return VectorIndexStatus{}, fmt.Errorf("collections: column_graph rebuild for %q requires an initial physical column manifest root before rebuilding %d documents", name, len(rows))
	}
	if cfg.ActiveManifest == nil || cfg.RecoveryAuthoritativeManifest == nil {
		status, statusErr := c.columnGraphVectorIndexStatus(def.Name)
		return c.finishRebuildVectorIndexNoopStatus(name, status, statusErr, replay, preparePublication)
	}
	if err := validateColumnManifestIdentityAtRoot(snap, baseManifestRootID, *cfg.ActiveManifest); err != nil {
		status, statusErr := c.columnGraphVectorIndexStatus(def.Name)
		return c.finishRebuildVectorIndexNoopStatus(name, status, statusErr, replay, preparePublication)
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, baseManifestRootID)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	manifest, err := decodeColumnManifestSnapshotForScan(records)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if err := validateColumnManifestSnapshot(manifest, records, *cfg, *cfg.ActiveManifest, baseMeta.Name, "column vector graph rebuild"); err != nil {
		return VectorIndexStatus{}, err
	}
	timing.Snapshot = collectionObservedElapsedSince(snapshotStarted)
	rowsStarted := time.Now()
	rows, typedSource, usedTypedColumns, err := c.columnVectorGraphRowsFromTypedColumnCatalogSnapshot(snap, catalog, *cfg, records, manifest, def)
	if err == nil && !usedTypedColumns && columnStoreTypedScalarIndexesSupported(catalog.meta) {
		err = fmt.Errorf("%w: selected typed column_graph rebuild source unavailable", ErrColumnQueryPlanUnsupported)
	}
	if err == nil && !usedTypedColumns {
		rows, err = c.columnVectorGraphRowsFromCatalogSnapshot(snap, catalog, def)
	}
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if typedSource != nil {
		defer func() { _ = typedSource.Close() }()
	}
	if !usedTypedColumns {
		if err := c.assignColumnVectorGraphRowRefsFromBaseManifest(baseMeta.Name, *cfg, records, manifest.Generation, rows); err != nil {
			return VectorIndexStatus{}, err
		}
	}
	timing.RowExtraction = collectionObservedElapsedSince(rowsStarted)
	var constructionMatrix *columnVectorGraphConstructionMatrix
	if typedSource != nil && len(rows) > 0 && mappedresource.NativeLittleEndian() {
		constructionMatrix, err = stageColumnVectorGraphConstructionMatrix(c.db.ColumnAssetRootDir(), rows, def.Dimensions)
		if err != nil {
			if !errors.Is(err, mappedresource.ErrMmapUnsupported) {
				return VectorIndexStatus{}, err
			}
			// Platforms without mmap retain the prior heap-owned builder. The
			// qualified Linux path fails closed on every ordinary mmap error.
			constructionMatrix = nil
			err = nil
		} else {
			defer func() { err = errors.Join(err, constructionMatrix.CloseRows(rows)) }()
			if err := typedSource.Close(); err != nil {
				return VectorIndexStatus{}, err
			}
			typedSource = nil
		}
	}
	var decisionObserver *vectorIndexConstructionDecisionObserverV1
	if c.manager != nil && c.manager.vectorIndexConstructionDecisionObserver.Load() {
		decisionObserver = &vectorIndexConstructionDecisionObserverV1{}
	}
	runColumnVectorGraphRebuildBeforeBuildTestHook()

	if err := buildColumnVectorGraphAdjacencyTimedWithConstructionMatrixAndDecisionObserver(rows, def, constructionMatrix, decisionObserver, &timing); err != nil {
		return VectorIndexStatus{}, err
	}
	timing.ConstructionDecisions = decisionObserver.snapshot()
	if baseCopy != nil {
		if err := baseCopy.reserveManifest(def, rows); err != nil {
			return VectorIndexStatus{}, err
		}
	}
	if vectorIndexUsesCosineNormalizedF32V1(def) {
		return c.rebuildCosineNormalizedF32V1ColumnGraph(name, snap, catalog, baseMeta, *cfg, def, manifest, records, rows, constructionMatrix, baseCopy, baseCommitSeq, baseSystemRoot, rootName, baseManifestRootID, replay, started, &timing, preparePublication, registerPostUnlockCleanup)
	}
	rootNames := []string{rootName}
	baseRootIDs := map[string]uint64{rootName: baseManifestRootID}
	intent, err := c.newCollectionRebuildVectorIndexCommandWALIntent(name, replay)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	var newSystemRoot uint64
	var preflightCommitSeq, preflightSystemRoot uint64
	var rootIDs []uint64
	var captured *typedGraphBaseAlias
	if intent != nil {
		var prepared columnVectorGraphPreparedPhysicalAsset
		var preparedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		preparedPublished := false
		defer func() {
			prepared.releaseStableResources()
			if !preparedPublished && len(preparedCleanupTargets) != 0 &&
				!backenddb.CommitPublicationAccepted(err) &&
				!errors.Is(err, ErrCommitAmbiguous) &&
				!errors.Is(err, backenddb.ErrRecoveryRequired) &&
				registerPostUnlockCleanup != nil {
				targets := preparedCleanupTargets
				registerPostUnlockCleanup(func() error {
					return c.deleteUnpublishedRebuildOwnedSegments(targets)
				})
			}
		}()
		var updatedMeta CollectionMeta
		buildContextDeltas := func(ctx backenddb.CommandWALPublishContext) ([]backenddb.OrderedRootDeltaPublishInput, error) {
			var deltaRecords []columnManifestRecord
			var nextIdentity ColumnManifestIdentity
			prepareStarted := time.Now()
			preparedAsset, preparedRecords, preparedIdentity, prepareErr := prepareColumnVectorGraphRebuildManifestForPublicationTimedWithTypedSource(baseMeta.Name, *cfg, baseMeta.VectorIndexes, def, manifest, records, ctx.AppliedCommandLSN, rows, c.db.ColumnAssetRootDir(), c.db.StableResourceIdentityPinRegistry(), typedSource, &timing, nil, capture)
			timing.AssetPreparation = collectionObservedElapsedSince(prepareStarted)
			if prepareErr != nil {
				return nil, prepareErr
			}
			timing.FileSync = preparedAsset.stableFileSync
			timing.FileSyncCount = preparedAsset.stableContentSyncs
			timing.NamespaceSync = preparedAsset.stableNamespaceSync
			timing.NamespaceSyncCount = preparedAsset.stableNamespaceSyncs
			if len(preparedCleanupTargets) != 0 && registerPostUnlockCleanup != nil {
				replaced := preparedCleanupTargets
				registerPostUnlockCleanup(func() error {
					return c.deleteUnpublishedRebuildOwnedSegments(replaced)
				})
				preparedCleanupTargets = nil
			}
			replaceColumnVectorGraphPreparedPhysicalAsset(&prepared, preparedAsset)
			preparedCleanupTargets = collectUnpublishedRebuildStableResourceTargets(c.db.ColumnAssetRootDir(), prepared.stableResources)
			deltaRecords, nextIdentity = preparedRecords, preparedIdentity
			if prepared.RowCount != len(rows) {
				return nil, fmt.Errorf("collections: column_graph rebuild row count changed rows=%d prepared=%d", len(rows), prepared.RowCount)
			}
			if err := constructionMatrix.CloseRows(rows); err != nil {
				return nil, err
			}
			if err := runColumnVectorGraphConstructionMatrixLastUseTestHook(rows, constructionMatrix); err != nil {
				return nil, err
			}
			delta := ColumnManifestRootDelta{
				RootName:       rootName,
				BaseRootID:     baseManifestRootID,
				StoragePolicy:  cfg.ManifestRoot.StoragePolicy,
				Identity:       nextIdentity,
				IdentityRecord: encodeColumnManifestIdentityRecordArray(nextIdentity),
				Records:        deltaRecords,
			}
			ordered, err := delta.OrderedRootDeltaPublishInput()
			if err != nil {
				return nil, err
			}
			updated, metaErr := columnGraphRebuildUpdatedMeta(baseMeta, nextIdentity, ctx.AppliedCommandLSN)
			if metaErr != nil {
				return nil, metaErr
			}
			updatedMeta = updated
			retainedBase := catalog.typedGraphBase
			if capture {
				retainedBase = nil // Atomic cutover aliases the new complete manifest.
			}
			if err := c.registerColumnVectorGraphDurablePublication(ctx, &prepared, deltaRecords, nextIdentity.Generation, cfg.AssetManager.Namespace, retainedBase); err != nil {
				return nil, err
			}
			inputs := []backenddb.OrderedRootDeltaPublishInput{ordered}
			if baseCopy != nil {
				copies, err := baseCopy.inputs(delta.IdentityRecord, deltaRecords)
				if err != nil {
					return nil, errors.Join(err, ordered.Iter.Close())
				}
				inputs = append(inputs, copies...)
			}
			return inputs, nil
		}
		buildSystemDelta := func(ctx backenddb.CommandWALPublishContext, rootIDs []uint64) (iterator.UnsafeIterator, error) {
			if prepared.RowCount != len(rows) {
				return nil, errors.New("collections: column_graph rebuild did not prepare physical graph asset")
			}
			if updatedMeta.Name == "" {
				return nil, errors.New("collections: column_graph rebuild did not prepare updated metadata")
			}
			expectedRoots := 1
			if capture {
				expectedRoots += len(baseCopy.names)
			}
			if len(rootIDs) != expectedRoots || rootIDs[0] == 0 {
				return nil, unexpectedOrderedRootCountError(baseMeta.Name, expectedRoots, len(rootIDs))
			}
			if capture {
				var err error
				captured, err = baseCopy.captured(updatedMeta, rootIDs[1:])
				if err != nil {
					return nil, err
				}
			}
			return c.buildColumnGraphRebuildSystemDeltaIterator(baseMeta, updatedMeta, baseCommitSeq, baseSystemRoot, rootNames, baseRootIDs, rootIDs[:1], captured)
		}
		publicationStarted := time.Now()
		preflight := func() error {
			if err := c.validateColumnGraphRebuildSource(catalog, baseCommitSeq, baseSystemRoot); err != nil {
				return err
			}
			preflightCommitSeq, preflightSystemRoot = dbCommitSeqAndSystemRoot(c.db)
			return nil
		}
		heldRaw, prepareErr := preparePublication()
		if prepareErr != nil {
			return VectorIndexStatus{}, prepareErr
		}
		runColumnVectorGraphRebuildBeforePublishTestHook()
		publish := c.db.PublishOrderedRootDeltaGroupWithPreflightCommandWALContextRootBuilderAndSystemDeltaBuilder
		if heldRaw {
			publish = c.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextRootBuilderAndSystemDeltaBuilder
		}
		newSystemRoot, rootIDs, err = publish(nil, preflight, intent, buildContextDeltas, buildSystemDelta)
		timing.Publication = collectionObservedElapsedSince(publicationStarted)
		if err != nil {
			return VectorIndexStatus{}, err
		}
		preparedPublished = true
		c.setMeta(updatedMeta)
		if capture {
			rootIDs = rootIDs[:1]
		}
	} else {
		return VectorIndexStatus{}, fmt.Errorf("%w: column_graph rebuild for %q requires command WAL to publish exact durable resources", backenddb.ErrCommandWALRejected, name)
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 {
		return VectorIndexStatus{}, unexpectedOrderedRootCountError(baseMeta.Name, 1, len(rootIDs))
	}
	c.rememberColumnGraphRebuildPublishedCatalog(catalog, c.currentMeta(), baseCommitSeq, baseSystemRoot, preflightCommitSeq, preflightSystemRoot, newSystemRoot, rootNames, rootIDs, captured)
	status, err = c.columnGraphVectorIndexStatus(def.Name)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	timing.Total = collectionObservedElapsedSince(started)
	reconcileColumnGraphBuildTiming(&timing)
	status.Duration = timing.Total
	status.ColumnGraphBuild = timing
	return status, nil
}

// rebuildCosineNormalizedF32V1ColumnGraph fuses the first locality rewrite and
// graph rebuild into one command-WAL publication. The selected typed vector
// payload is therefore already the graph-ordinal canonical owner when the v4
// topology pack becomes visible; no live generation ever contains both that
// owner and an embedded normalized FP32 corpus.
func (c *Collection) rebuildCosineNormalizedF32V1ColumnGraph(name string, snap *backenddb.Snapshot, catalog *collectionCatalog, baseMeta CollectionMeta, cfg ColumnStoreConfig, def VectorIndexDefinition, manifest columnManifestSnapshot, records []columnManifestRecord, rows []columnVectorGraphAssetRow, constructionMatrix *columnVectorGraphConstructionMatrix, baseCopy *typedGraphBaseCopy, baseCommitSeq, baseSystemRoot uint64, rootName string, baseManifestRootID uint64, replay *backenddb.CommandWALIntent, started time.Time, timing *ColumnGraphBuildTiming, preparePublication func() (bool, error), registerPostUnlockCleanup func(func() error)) (status VectorIndexStatus, retErr error) {
	if baseCopy == nil || !vectorIndexUsesCosineNormalizedF32V1(def) || len(rows) == 0 {
		return VectorIndexStatus{}, errors.New("collections: canonical normalized column_graph rebuild requires non-empty captured typed base")
	}
	streamed, err := typedGraphFoldStreamedSourcesEligible(cfg, def)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if !streamed {
		return VectorIndexStatus{}, errors.New("collections: canonical normalized column_graph rebuild requires one streamed typed vector field")
	}
	state := columnStoreCompactionState{
		snap:           snap,
		catalog:        catalog,
		meta:           baseMeta,
		cfg:            cfg,
		rootName:       rootName,
		baseRoot:       baseManifestRootID,
		baseCommitSeq:  baseCommitSeq,
		baseSystemRoot: baseSystemRoot,
		manifest:       manifest,
		records:        records,
	}
	rowSource, err := newTypedGraphFoldRowSource(context.Background(), c, state, rows, baseCopy.lastMetadataGeneration != 0)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	typedSource := typedGraphFoldVectorSource{ctx: context.Background(), rows: rows, field: columnStoreTypedColumnPartFields(cfg)[0]}
	prepareStarted := time.Now()
	basePrepared, prepareErr := c.prepareTypedGraphCapturedAssetsFromSources(state, nil, rowSource, typedSource, nil)
	prepareErr = errors.Join(prepareErr, rowSource.Close())
	// Snapshot exact owned-segment cleanup identities while basePrepared.stableResources
	// is still populated (before registerCosineNormalizedF32V1RebuildDurability transfers
	// it to CommandWALPublishContext) so pre-acceptance publication failures also reclaim
	// unpublished owned segments.
	baseCleanupTargets := collectUnpublishedRebuildOwnedSegmentTargets(c.db.ColumnAssetRootDir(), &basePrepared)
	scheduleOwnedCleanup := func() {
		if basePrepared.stableResources != nil {
			basePrepared.stableResources.Release()
			basePrepared.stableResources = nil
		}
		if len(baseCleanupTargets) == 0 || registerPostUnlockCleanup == nil {
			return
		}
		targets := baseCleanupTargets
		registerPostUnlockCleanup(func() error {
			return c.deleteUnpublishedRebuildOwnedSegments(targets)
		})
	}
	if prepareErr != nil {
		retErr = prepareErr
		scheduleOwnedCleanup()
		return VectorIndexStatus{}, retErr
	}
	basePublished := false
	defer func() {
		if !basePublished && !backenddb.CommitPublicationAccepted(retErr) && !errors.Is(retErr, ErrCommitAmbiguous) && !errors.Is(retErr, backenddb.ErrRecoveryRequired) {
			scheduleOwnedCleanup()
			return
		}
		if basePrepared.stableResources != nil {
			basePrepared.stableResources.Release()
			basePrepared.stableResources = nil
		}
	}()
	baseManifest, err := encodeColumnManifestAtGeneration(ColumnPublishManifestEncodeInput{
		Collection: baseMeta.Name, ColumnStore: cfg, Operation: ColumnPublishOperationInsert,
		AppliedCommandLSN: manifest.AppliedCommandLSN, Prepared: basePrepared,
	}, manifest.Generation)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	baseHeader, err := decodeColumnManifestSnapshotForScan(baseManifest.Records)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	rowPart := uint64(0)
	for _, asset := range basePrepared.Assets {
		if asset.Ref.Kind == ColumnAssetKindTCS1PartImage {
			if rowPart != 0 {
				return VectorIndexStatus{}, errors.New("collections: canonical normalized rebuild prepared multiple physical row parts")
			}
			rowPart = asset.Ref.PartID
		}
	}
	if rowPart == 0 {
		return VectorIndexStatus{}, errors.New("collections: canonical normalized rebuild prepared no physical row part")
	}
	locators := make([]systemTargetEntry, len(rows))
	for ordinal := range rows {
		ref := DocumentRowRef{DocumentID: rows[ordinal].ID, Generation: manifest.Generation, PartID: rowPart, RowIndex: ordinal, AppliedCommandLSN: manifest.AppliedCommandLSN}
		rows[ordinal].BaseRowRef = ref
		locators[ordinal] = systemTargetEntry{key: bytes.Clone(rows[ordinal].ID), value: encodeColumnPrimaryRowLocator(ref)}
	}
	sort.Slice(locators, func(i, j int) bool { return bytes.Compare(locators[i].key, locators[j].key) < 0 })
	intent, err := c.newCollectionRebuildVectorIndexCommandWALIntent(name, replay)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if intent == nil {
		return VectorIndexStatus{}, fmt.Errorf("%w: canonical normalized column_graph rebuild requires command WAL", backenddb.ErrCommandWALRejected)
	}
	locatorName := collectionColumnRowLocatorRootName(baseMeta.Name)
	rootNames := []string{rootName, locatorName}
	baseRootIDs := map[string]uint64{rootName: baseManifestRootID, locatorName: catalog.rootID(locatorName)}
	locatorPolicy, err := collectionRootStoragePolicyForDB(c.db, baseMeta, locatorName)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	var graphPrepared columnVectorGraphPreparedPhysicalAsset
	var graphCleanupTargets []unpublishedRebuildOwnedSegmentTarget
	defer func() {
		graphPrepared.releaseStableResources()
		if !basePublished && len(graphCleanupTargets) != 0 &&
			!backenddb.CommitPublicationAccepted(retErr) &&
			!errors.Is(retErr, ErrCommitAmbiguous) &&
			!errors.Is(retErr, backenddb.ErrRecoveryRequired) &&
			registerPostUnlockCleanup != nil {
			targets := graphCleanupTargets
			registerPostUnlockCleanup(func() error {
				return c.deleteUnpublishedRebuildOwnedSegments(targets)
			})
		}
	}()
	var updatedMeta CollectionMeta
	var captured *typedGraphBaseAlias
	buildContextDeltas := func(ctx backenddb.CommandWALPublishContext) ([]backenddb.OrderedRootDeltaPublishInput, error) {
		graph, finalRecords, finalIdentity, err := prepareColumnVectorGraphRebuildManifestForPublicationTimed(baseMeta.Name, cfg, baseMeta.VectorIndexes, def, baseHeader, baseManifest.Records, ctx.AppliedCommandLSN, rows, c.db.ColumnAssetRootDir(), c.db.StableResourceIdentityPinRegistry(), timing, nil, true)
		if err != nil {
			return nil, err
		}
		if len(graphCleanupTargets) != 0 && registerPostUnlockCleanup != nil {
			replaced := graphCleanupTargets
			registerPostUnlockCleanup(func() error {
				return c.deleteUnpublishedRebuildOwnedSegments(replaced)
			})
			graphCleanupTargets = nil
		}
		replaceColumnVectorGraphPreparedPhysicalAsset(&graphPrepared, graph)
		graphCleanupTargets = collectUnpublishedRebuildStableResourceTargets(c.db.ColumnAssetRootDir(), graphPrepared.stableResources)
		if err := constructionMatrix.CloseRows(rows); err != nil {
			return nil, err
		}
		if err := runColumnVectorGraphConstructionMatrixLastUseTestHook(rows, constructionMatrix); err != nil {
			return nil, err
		}
		updatedMeta, err = columnGraphRebuildUpdatedMeta(baseMeta, finalIdentity, ctx.AppliedCommandLSN)
		if err != nil {
			return nil, err
		}
		mutations, err := buildColumnManifestMutationDelta(records, finalRecords)
		if err != nil {
			return nil, err
		}
		manifestDelta := ColumnManifestRootDelta{
			RootName: rootName, BaseRootID: baseManifestRootID, StoragePolicy: cfg.ManifestRoot.StoragePolicy,
			Identity: finalIdentity, IdentityRecord: encodeColumnManifestIdentityRecordArray(finalIdentity), Records: finalRecords,
			Mutations: mutations, MutationDelta: true,
		}
		manifestInput, err := manifestDelta.OrderedRootDeltaPublishInput()
		if err != nil {
			return nil, err
		}
		if err := c.registerCosineNormalizedF32V1RebuildDurability(ctx, &basePrepared, &graphPrepared, finalRecords, finalIdentity.Generation, cfg.AssetManager.Namespace); err != nil {
			return nil, errors.Join(err, manifestInput.Iter.Close())
		}
		inputs := []backenddb.OrderedRootDeltaPublishInput{
			manifestInput,
			{BaseRoot: catalog.rootID(locatorName), Iter: &systemTargetIterator{entries: cloneSystemTargetEntries(locators)}, StoragePolicy: locatorPolicy},
		}
		copies, err := baseCopy.inputsWithLocator(manifestDelta.IdentityRecord, finalRecords, &systemTargetIterator{entries: cloneSystemTargetEntries(locators)})
		if err != nil {
			for _, input := range inputs {
				_ = input.Iter.Close()
			}
			return nil, err
		}
		return append(inputs, copies...), nil
	}
	buildSystemDelta := func(_ backenddb.CommandWALPublishContext, rootIDs []uint64) (iterator.UnsafeIterator, error) {
		expected := len(rootNames) + len(baseCopy.names)
		if len(rootIDs) != expected || rootIDs[0] == 0 || rootIDs[1] == 0 {
			return nil, unexpectedOrderedRootCountError(baseMeta.Name, expected, len(rootIDs))
		}
		var err error
		captured, err = baseCopy.captured(updatedMeta, rootIDs[len(rootNames):])
		if err != nil {
			return nil, err
		}
		return c.buildColumnGraphRebuildSystemDeltaIterator(baseMeta, updatedMeta, baseCommitSeq, baseSystemRoot, rootNames, baseRootIDs, rootIDs[:len(rootNames)], captured)
	}
	publicationStarted := time.Now()
	var preflightCommitSeq, preflightSystemRoot uint64
	preflight := func() error {
		if err := c.validateColumnGraphRebuildSource(catalog, baseCommitSeq, baseSystemRoot); err != nil {
			return err
		}
		preflightCommitSeq, preflightSystemRoot = dbCommitSeqAndSystemRoot(c.db)
		return nil
	}
	heldRaw, err := preparePublication()
	if err != nil {
		return VectorIndexStatus{}, err
	}
	runColumnVectorGraphRebuildBeforePublishTestHook()
	publish := c.db.PublishOrderedRootDeltaGroupWithPreflightCommandWALContextRootBuilderAndSystemDeltaBuilder
	if heldRaw {
		publish = c.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextRootBuilderAndSystemDeltaBuilder
	}
	newSystemRoot, rootIDs, err := publish(nil, preflight, intent, buildContextDeltas, buildSystemDelta)
	if timing != nil {
		timing.AssetPreparation = max(timing.AssetPreparation, collectionObservedElapsedSince(prepareStarted))
		timing.Publication = collectionObservedElapsedSince(publicationStarted)
	}
	if err != nil {
		return VectorIndexStatus{}, err
	}
	basePublished = true
	if len(rootIDs) != len(rootNames)+len(baseCopy.names) {
		return VectorIndexStatus{}, unexpectedOrderedRootCountError(baseMeta.Name, len(rootNames)+len(baseCopy.names), len(rootIDs))
	}
	c.setMeta(updatedMeta)
	c.rememberColumnGraphRebuildPublishedCatalog(catalog, updatedMeta, baseCommitSeq, baseSystemRoot, preflightCommitSeq, preflightSystemRoot, newSystemRoot, rootNames, rootIDs[:len(rootNames)], captured)
	status, err = c.columnGraphVectorIndexStatus(def.Name)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if timing != nil {
		timing.Total = collectionObservedElapsedSince(started)
		reconcileColumnGraphBuildTiming(timing)
		status.Duration = timing.Total
		status.ColumnGraphBuild = *timing
	}
	return status, nil
}

func cloneSystemTargetEntries(entries []systemTargetEntry) []systemTargetEntry {
	cloned := make([]systemTargetEntry, len(entries))
	for i := range entries {
		cloned[i] = systemTargetEntry{key: bytes.Clone(entries[i].key), value: bytes.Clone(entries[i].value), flags: entries[i].flags}
	}
	return cloned
}

func (c *Collection) registerCosineNormalizedF32V1RebuildDurability(ctx backenddb.CommandWALPublishContext, base *ColumnPublishPreparedAssets, graph *columnVectorGraphPreparedPhysicalAsset, records []columnManifestRecord, generation uint64, namespace string) error {
	if base == nil || base.stableResources == nil {
		return fmt.Errorf("%w: canonical normalized rebuild produced no typed-base durable resources", rootpublication.ErrUnresolvedResource)
	}
	if err := validateStableColumnResourcesMatchPrepared(base.Assets, base.stableResources); err != nil {
		return err
	}
	resources := base.stableResources
	base.stableResources = nil
	if err := ctx.RegisterDurableResources(resources); err != nil {
		return err
	}
	return c.registerColumnVectorGraphDurablePublication(ctx, graph, records, generation, namespace, nil)
}

func validateColumnVectorGraphEmptyTypedSource(snap *backenddb.Snapshot, catalog *collectionCatalog) error {
	for _, root := range []string{collectionPrimaryRootName(catalog.meta.Name), collectionColumnRowLocatorRootName(catalog.meta.Name)} {
		it, err := collectionIteratorAtCatalogRoot(snap, catalog, root, nil, nil, false)
		if err != nil {
			return err
		}
		if it == nil {
			continue
		}
		nonempty, scanErr := it.Valid(), it.Error()
		closeErr := it.Close()
		if scanErr != nil {
			return scanErr
		}
		if closeErr != nil {
			return closeErr
		}
		if nonempty {
			return fmt.Errorf("collections: empty typed graph source has live entries in %s", root)
		}
	}
	return nil
}

// columnVectorGraphRowsFromTypedColumnCatalogSnapshot is the narrow rebuild
// source fast path for the currently certified publication shape. It retains
// manifest validation at its caller and falls back only for shapes the typed
// lifecycle explicitly does not support; bad or mismatched assets fail closed.
func (c *Collection) columnVectorGraphRowsFromTypedColumnCatalogSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, cfg ColumnStoreConfig, records []columnManifestRecord, manifest columnManifestSnapshot, def VectorIndexDefinition) ([]columnVectorGraphAssetRow, *columnVectorGraphTypedColumnVectorSource, bool, error) {
	return columnVectorGraphRowsFromTypedColumnSnapshot(c, c.db.ColumnAssetRootDir(), snap, catalog, cfg, records, manifest, def)
}

// The native captured builder supplies the original asset directory directly;
// only legacy callers may use the historical no-locator fallback.
func columnVectorGraphRowsFromTypedColumnSnapshot(c *Collection, rootDir string, snap *backenddb.Snapshot, catalog *collectionCatalog, cfg ColumnStoreConfig, records []columnManifestRecord, manifest columnManifestSnapshot, def VectorIndexDefinition) ([]columnVectorGraphAssetRow, *columnVectorGraphTypedColumnVectorSource, bool, error) {
	return columnVectorGraphRowsFromTypedColumnSnapshotWithRoots(c, rootDir, snap, catalog, cfg, records, manifest, def, nil, nil, false, 0)
}

// Supplied iterators borrow the original build group only for this synchronous
// call; the returned source owns asset mappings, never these iterator borrows.
func columnVectorGraphRowsFromTypedColumnSnapshotWithRoots(c *Collection, rootDir string, snap *backenddb.Snapshot, catalog *collectionCatalog, cfg ColumnStoreConfig, records []columnManifestRecord, manifest columnManifestSnapshot, def VectorIndexDefinition, primary, suppliedLocator iterator.UnsafeIterator, supplied bool, rowCapacity int) ([]columnVectorGraphAssetRow, *columnVectorGraphTypedColumnVectorSource, bool, error) {
	if snap == nil {
		return nil, nil, false, backenddb.ErrClosed
	}
	if catalog == nil {
		return nil, nil, false, errCollectionNotFound
	}
	field, adapterColumn, ok, err := columnVectorGraphTypedColumnVectorField(cfg, def.Field, def.Dimensions)
	if err != nil {
		return nil, nil, false, err
	}
	if !ok {
		return nil, nil, false, nil
	}
	physicalRefs, mutationParts, err := columnManifestAssetRefsFromRecordsForScan(records, manifest.Generation, cfg.AssetManager.Namespace)
	if err != nil {
		return nil, nil, false, err
	}
	typedRefs, err := typedColumnPartRefsByGenerationFromManifestRecords(records, cfg.AssetManager.Namespace)
	if err != nil {
		return nil, nil, false, err
	}
	if len(typedRefs) == 0 {
		if manifest.RowCount == 0 {
			if supplied {
				for _, it := range []iterator.UnsafeIterator{primary, suppliedLocator} {
					if it == nil {
						continue
					}
					if err := it.Error(); err != nil {
						return nil, nil, false, err
					}
					if it.Valid() {
						return nil, nil, false, errors.New("collections: empty graph source has primary or locator entries")
					}
				}
			} else if err := validateColumnVectorGraphEmptyTypedSource(snap, catalog); err != nil {
				return nil, nil, false, err
			}
			return nil, nil, true, nil
		}
		return nil, nil, false, errors.New("collections: column_graph rebuild missing typed_column_part refs")
	}
	if typedColumnRefsHaveSortKey(typedRefs) {
		return nil, nil, false, nil
	}
	physicalRowsByGeneration, physicalPartByGeneration, err := columnVectorGraphTypedColumnPhysicalRowsByGenerationFromRefs(physicalRefs)
	if errors.Is(err, errColumnVectorGraphTypedColumnMultipartDeferred) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	locatorRoot := collectionColumnRowLocatorRootName(catalog.meta.Name)
	useLocator := supplied || catalog.rootID(locatorRoot) != 0
	locatorHasRanges := false
	if useLocator && !supplied {
		locatorHasRanges, err = rootHasColumnPrimaryRowLocatorRanges(snap, catalog.rootStack(locatorRoot))
		if err != nil {
			return nil, nil, false, err
		}
	}
	var physicalLocations map[string]columnVectorGraphTypedColumnPhysicalLocation
	if !useLocator {
		if c == nil {
			return nil, nil, false, errors.New("collections: captured graph rebuild requires row locator")
		}
		if mutationParts != 0 {
			return nil, nil, false, errors.New("collections: column_graph typed rebuild requires latest row locator for mutated physical refs")
		}
		var scannedRowsByGeneration map[uint64]int
		physicalLocations, scannedRowsByGeneration, err = c.columnVectorGraphTypedColumnPhysicalLocations(catalog.meta.Name, cfg, physicalRefs)
		if err != nil {
			return nil, nil, false, err
		}
		for generation, rows := range scannedRowsByGeneration {
			if physicalRowsByGeneration[generation] != rows {
				return nil, nil, false, fmt.Errorf("collections: column_graph rebuild physical row count generation=%d scanned=%d manifest=%d", generation, rows, physicalRowsByGeneration[generation])
			}
		}
	}

	source := &columnVectorGraphTypedColumnVectorSource{field: field, column: adapterColumn, dims: def.Dimensions, manager: mappedresource.NewManager()}
	success := false
	defer func() {
		if !success {
			_ = source.Close()
		}
	}()
	parts := make(map[uint64]*columnVectorGraphTypedColumnVectorPart, len(typedRefs))
	var locator iterator.UnsafeIterator
	if supplied {
		locator = suppliedLocator
	} else if useLocator && !locatorHasRanges {
		locator, err = collectionIteratorAtCatalogRoot(snap, catalog, locatorRoot, nil, nil, false)
		if err != nil {
			return nil, nil, false, err
		}
		if locator != nil {
			defer locator.Close()
		}
	}
	it := primary
	if !supplied {
		it, err = collectionIteratorAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), nil, nil, false)
		if err != nil {
			return nil, nil, false, err
		}
	}
	if it == nil {
		if locator != nil && (locator.Valid() || locator.Error() != nil) {
			return nil, nil, false, errors.New("collections: column_graph rebuild row locator without primary rows")
		}
		success = true
		return nil, source, true, nil
	}
	if !supplied {
		defer func() { _ = it.Close() }()
	}
	if rowCapacity < 0 {
		return nil, nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	capacity := len(physicalLocations)
	if rowCapacity > 0 {
		capacity = rowCapacity
	}
	rows := make([]columnVectorGraphAssetRow, 0, capacity)
	var (
		suppliedFallback bool
		suppliedExact    map[string]DocumentRowRef
		suppliedRanges   []columnPrimaryRowLocatorRange
	)
	drainSuppliedLocator := func() error {
		if suppliedFallback {
			return nil
		}
		suppliedFallback = true
		if locator == nil {
			return nil
		}
		for locator.Valid() {
			k := locator.UnsafeKey()
			v := locator.UnsafeValue()
			if isColumnPrimaryRowLocatorRangeKey(k) && isColumnPrimaryRowLocatorRangeValue(v) {
				r, rerr := decodeColumnPrimaryRowLocatorRangeValue(v)
				if rerr != nil {
					return rerr
				}
				suppliedRanges = append(suppliedRanges, r)
			} else if !isColumnPrimaryRowLocatorTombstoneValue(v) {
				if suppliedExact == nil {
					suppliedExact = make(map[string]DocumentRowRef)
				}
				ref, derr := decodeColumnScoringRowLocatorBorrowedID(k, v)
				if derr != nil {
					return derr
				}
				suppliedExact[string(k)] = ref
			}
			locator.Next()
		}
		return locator.Error()
	}
	lookupSupplied := func(id []byte) (DocumentRowRef, bool) {
		if ref, ok := suppliedExact[string(id)]; ok {
			return ref, true
		}
		for i := range suppliedRanges {
			if ref, ok := suppliedRanges[i].lookup(id); ok {
				return ref, true
			}
		}
		return DocumentRowRef{}, false
	}
	// Locator values are consumed synchronously; only builder IDs are owned.
	// The caller holds the snapshot throughout construction and source mappings
	// remain pinned until the existing construction-matrix staging completes.
	for it.Valid() {
		if it.IsDeleted() {
			it.Next()
			continue
		}
		if rowCapacity > 0 && len(rows) == cap(rows) {
			return nil, nil, false, errors.New("collections: graph source exceeds preaccepted row capacity")
		}
		id := bytes.Clone(it.UnsafeKey())
		location, exists := physicalLocations[string(id)]
		if useLocator {
			var ref DocumentRowRef
			if locatorHasRanges {
				var found bool
				var lookupErr error
				ref, found, _, _, lookupErr = lookupColumnPrimaryRowLocatorAtCatalogRoot(snap, catalog, locatorRoot, id, nil, nil, true)
				if lookupErr != nil {
					return nil, nil, false, lookupErr
				}
				if !found {
					return nil, nil, false, fmt.Errorf("collections: column_graph rebuild primary/locator ID mismatch at %q", id)
				}
			} else if suppliedFallback {
				var found bool
				ref, found = lookupSupplied(id)
				if !found {
					return nil, nil, false, fmt.Errorf("collections: column_graph rebuild primary/locator ID mismatch at %q", id)
				}
			} else {
				if supplied && (locator == nil || !locator.Valid() || !bytes.Equal(locator.UnsafeKey(), id) || isColumnPrimaryRowLocatorRangeValue(locator.UnsafeValue())) {
					if drainErr := drainSuppliedLocator(); drainErr != nil {
						return nil, nil, false, drainErr
					}
					if len(suppliedRanges) == 0 {
						return nil, nil, false, fmt.Errorf("collections: column_graph rebuild primary/locator ID mismatch at %q", id)
					}
					var found bool
					ref, found = lookupSupplied(id)
					if !found {
						return nil, nil, false, fmt.Errorf("collections: column_graph rebuild primary/locator ID mismatch at %q", id)
					}
				} else {
					if locator == nil || !locator.Valid() || !bytes.Equal(locator.UnsafeKey(), id) {
						return nil, nil, false, fmt.Errorf("collections: column_graph rebuild primary/locator ID mismatch at %q", id)
					}
					var decodeErr error
					ref, decodeErr = decodeColumnScoringRowLocatorBorrowedID(id, locator.UnsafeValue())
					if decodeErr != nil {
						return nil, nil, false, decodeErr
					}
					locator.Next()
				}
			}
			exists = true
			location = columnVectorGraphTypedColumnPhysicalLocation{generation: ref.Generation, partID: ref.PartID, rowIndex: ref.RowIndex, appliedCommandLSN: ref.AppliedCommandLSN}
		}
		if !exists {
			return nil, nil, false, fmt.Errorf("collections: column_graph rebuild missing physical row for document id %q", string(id))
		}
		if physicalPartByGeneration[location.generation] != location.partID {
			return nil, nil, false, fmt.Errorf("collections: column_graph rebuild physical row document id %q generation=%d part mismatch", string(id), location.generation)
		}
		part := parts[location.generation]
		if part == nil {
			typedRef, found := typedRefs[location.generation]
			if !found {
				return nil, nil, false, fmt.Errorf("collections: column_graph rebuild missing typed_column_part generation=%d", location.generation)
			}
			var loadErr error
			part, _, loadErr = loadColumnVectorGraphTypedColumnVectorPartAtRoot(rootDir, catalog.meta.Name, cfg, typedRef, physicalRowsByGeneration[location.generation], field, adapterColumn, source.manager, nil)
			if loadErr != nil {
				return nil, nil, false, loadErr
			}
			source.parts = append(source.parts, part)
			parts[location.generation] = part
		}
		if part == nil || location.rowIndex < 0 || location.rowIndex >= part.rows {
			return nil, nil, false, fmt.Errorf("collections: column_graph rebuild typed row document id %q generation=%d row_index=%d unavailable", string(id), location.generation, location.rowIndex)
		}
		start := location.rowIndex * def.Dimensions
		end := start + def.Dimensions
		if start < 0 || end < start || end > len(part.values) {
			return nil, nil, false, fmt.Errorf("collections: column_graph rebuild typed row document id %q vector bounds", string(id))
		}
		vector := part.values[start:end]
		invNorm := float32(1)
		if vectorIndexUsesCosineNormalizedF32V1(def) {
			if normErr := validateCosineNormalizedF32V1Canonical(vector, def.Dimensions); normErr != nil {
				return nil, nil, false, fmt.Errorf("collections: column_graph rebuild document id %q: %w", string(id), normErr)
			}
		} else {
			var normErr error
			invNorm, normErr = columnVectorGraphInvNormForIndex(def, vector)
			if normErr != nil {
				return nil, nil, false, fmt.Errorf("collections: column_graph rebuild document id %q: %w", string(id), normErr)
			}
		}
		baseRowRef := DocumentRowRef{
			Generation:        location.generation,
			PartID:            location.partID,
			RowIndex:          location.rowIndex,
			AppliedCommandLSN: location.appliedCommandLSN,
		}
		if err := validateColumnVectorGraphRowRefForState(len(rows), baseRowRef, manifest.Generation); err != nil {
			return nil, nil, false, err
		}
		rows = append(rows, columnVectorGraphAssetRow{ID: id, Vector: vector, InvNorm: invNorm, BaseRowRef: baseRowRef})
		it.Next()
	}
	if err := it.Error(); err != nil {
		return nil, nil, false, err
	}
	if locator != nil && !suppliedFallback {
		if err := locator.Error(); err != nil {
			return nil, nil, false, err
		}
		if locator.Valid() {
			return nil, nil, false, errors.New("collections: column_graph rebuild extra row locator entries")
		}
	}
	if !useLocator && len(rows) != len(physicalLocations) {
		return nil, nil, false, fmt.Errorf("collections: column_graph rebuild physical rows=%d primary documents=%d", len(physicalLocations), len(rows))
	}
	success = true
	return rows, source, true, nil
}

func (c *Collection) rebuildEmptyColumnGraphVectorIndexWithoutBaseManifestRoot(name string, catalog *collectionCatalog, baseMeta CollectionMeta, def VectorIndexDefinition, cfg ColumnStoreConfig, baseCommitSeq, baseSystemRoot uint64, rootName string, replay *backenddb.CommandWALIntent, started time.Time, timing *ColumnGraphBuildTiming, baseCopy *typedGraphBaseCopy, preparePublication func() (bool, error), registerPostUnlockCleanup func(func() error)) (status VectorIndexStatus, retErr error) {
	capture := baseCopy != nil
	if capture {
		if err := baseCopy.reserveManifest(def, nil); err != nil {
			return VectorIndexStatus{}, err
		}
	}
	intent, err := c.newCollectionRebuildVectorIndexCommandWALIntent(name, replay)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if intent == nil {
		return VectorIndexStatus{}, fmt.Errorf("%w: empty column_graph rebuild for %q requires command WAL to publish the initial physical column manifest root", backenddb.ErrCommandWALRejected, name)
	}

	rootNames := []string{rootName}
	baseRootIDs := map[string]uint64{rootName: 0}
	var updatedMeta CollectionMeta
	var captured *typedGraphBaseAlias
	var prepared columnVectorGraphPreparedPhysicalAsset
	var preparedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
	preparedPublished := false
	defer func() {
		prepared.releaseStableResources()
		if !preparedPublished && len(preparedCleanupTargets) != 0 &&
			!backenddb.CommitPublicationAccepted(retErr) &&
			!errors.Is(retErr, ErrCommitAmbiguous) &&
			!errors.Is(retErr, backenddb.ErrRecoveryRequired) &&
			registerPostUnlockCleanup != nil {
			targets := preparedCleanupTargets
			registerPostUnlockCleanup(func() error {
				return c.deleteUnpublishedRebuildOwnedSegments(targets)
			})
		}
	}()
	buildContextDeltas := func(ctx backenddb.CommandWALPublishContext) ([]backenddb.OrderedRootDeltaPublishInput, error) {
		manifest, records, err := initialColumnVectorGraphBaseManifestForRebuild(baseMeta.Name, cfg, ctx.AppliedCommandLSN)
		if err != nil {
			return nil, err
		}
		prepareStarted := time.Now()
		preparedAsset, deltaRecords, nextIdentity, err := prepareColumnVectorGraphRebuildManifestForPublicationTimed(baseMeta.Name, cfg, baseMeta.VectorIndexes, def, manifest, records, ctx.AppliedCommandLSN, nil, c.db.ColumnAssetRootDir(), c.db.StableResourceIdentityPinRegistry(), timing, nil, capture)
		if timing != nil {
			timing.AssetPreparation = collectionObservedElapsedSince(prepareStarted)
		}
		if err != nil {
			return nil, err
		}
		if timing != nil {
			timing.FileSync = preparedAsset.stableFileSync
			timing.FileSyncCount = preparedAsset.stableContentSyncs
			timing.NamespaceSync = preparedAsset.stableNamespaceSync
			timing.NamespaceSyncCount = preparedAsset.stableNamespaceSyncs
		}
		if len(preparedCleanupTargets) != 0 && registerPostUnlockCleanup != nil {
			replaced := preparedCleanupTargets
			registerPostUnlockCleanup(func() error {
				return c.deleteUnpublishedRebuildOwnedSegments(replaced)
			})
			preparedCleanupTargets = nil
		}
		replaceColumnVectorGraphPreparedPhysicalAsset(&prepared, preparedAsset)
		preparedCleanupTargets = collectUnpublishedRebuildStableResourceTargets(c.db.ColumnAssetRootDir(), prepared.stableResources)
		if prepared.RowCount != 0 {
			return nil, fmt.Errorf("collections: empty column_graph rebuild prepared rows=%d want 0", prepared.RowCount)
		}
		delta := ColumnManifestRootDelta{
			RootName:       rootName,
			BaseRootID:     0,
			StoragePolicy:  cfg.ManifestRoot.StoragePolicy,
			Identity:       nextIdentity,
			IdentityRecord: encodeColumnManifestIdentityRecordArray(nextIdentity),
			Records:        deltaRecords,
		}
		ordered, err := delta.OrderedRootDeltaPublishInput()
		if err != nil {
			return nil, err
		}
		updatedMeta, err = columnGraphRebuildUpdatedMeta(baseMeta, nextIdentity, ctx.AppliedCommandLSN)
		if err != nil {
			return nil, err
		}
		retainedBase := catalog.typedGraphBase
		if capture {
			retainedBase = nil
		}
		if err := c.registerColumnVectorGraphDurablePublication(ctx, &prepared, deltaRecords, nextIdentity.Generation, cfg.AssetManager.Namespace, retainedBase); err != nil {
			return nil, err
		}
		inputs := []backenddb.OrderedRootDeltaPublishInput{ordered}
		if baseCopy != nil {
			copies, err := baseCopy.inputs(delta.IdentityRecord, deltaRecords)
			if err != nil {
				return nil, errors.Join(err, ordered.Iter.Close())
			}
			inputs = append(inputs, copies...)
		}
		return inputs, nil
	}
	buildSystemDelta := func(ctx backenddb.CommandWALPublishContext, rootIDs []uint64) (iterator.UnsafeIterator, error) {
		if updatedMeta.Name == "" {
			return nil, errors.New("collections: empty column_graph rebuild did not prepare updated metadata")
		}
		expectedRoots := 1
		if capture {
			expectedRoots += len(baseCopy.names)
		}
		if len(rootIDs) != expectedRoots || rootIDs[0] == 0 {
			return nil, unexpectedOrderedRootCountError(baseMeta.Name, expectedRoots, len(rootIDs))
		}
		if capture {
			var err error
			captured, err = baseCopy.captured(updatedMeta, rootIDs[1:])
			if err != nil {
				return nil, err
			}
		}
		return c.buildColumnGraphRebuildSystemDeltaIterator(baseMeta, updatedMeta, baseCommitSeq, baseSystemRoot, rootNames, baseRootIDs, rootIDs[:1], captured)
	}
	publicationStarted := time.Now()
	var preflightCommitSeq, preflightSystemRoot uint64
	preflight := func() error {
		if err := c.validateColumnGraphRebuildSource(catalog, baseCommitSeq, baseSystemRoot); err != nil {
			return err
		}
		preflightCommitSeq, preflightSystemRoot = dbCommitSeqAndSystemRoot(c.db)
		return nil
	}
	heldRaw, err := preparePublication()
	if err != nil {
		return VectorIndexStatus{}, err
	}
	runColumnVectorGraphRebuildBeforePublishTestHook()
	publish := c.db.PublishOrderedRootDeltaGroupWithPreflightCommandWALContextRootBuilderAndSystemDeltaBuilder
	if heldRaw {
		publish = c.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextRootBuilderAndSystemDeltaBuilder
	}
	newSystemRoot, rootIDs, err := publish(nil, preflight, intent, buildContextDeltas, buildSystemDelta)
	if timing != nil {
		timing.Publication = collectionObservedElapsedSince(publicationStarted)
	}
	if err != nil {
		return VectorIndexStatus{}, err
	}
	preparedPublished = true
	if capture {
		rootIDs = rootIDs[:1]
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 {
		return VectorIndexStatus{}, unexpectedOrderedRootCountError(baseMeta.Name, 1, len(rootIDs))
	}
	c.setMeta(updatedMeta)
	c.rememberColumnGraphRebuildPublishedCatalog(catalog, updatedMeta, baseCommitSeq, baseSystemRoot, preflightCommitSeq, preflightSystemRoot, newSystemRoot, rootNames, rootIDs, captured)
	status, err = c.columnGraphVectorIndexStatus(def.Name)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if timing != nil {
		timing.Total = collectionObservedElapsedSince(started)
		reconcileColumnGraphBuildTiming(timing)
		status.Duration = timing.Total
		status.ColumnGraphBuild = *timing
	}
	return status, nil
}

func (c *Collection) finishRebuildVectorIndexNoopStatus(name string, status VectorIndexStatus, statusErr error, replay *backenddb.CommandWALIntent, preparePublication func() (bool, error)) (VectorIndexStatus, error) {
	if statusErr != nil {
		return VectorIndexStatus{}, statusErr
	}
	intent, err := c.newCollectionRebuildVectorIndexCommandWALIntent(name, replay)
	if err != nil {
		return VectorIndexStatus{}, err
	}
	if intent != nil {
		heldRaw, err := preparePublication()
		if err != nil {
			return VectorIndexStatus{}, err
		}
		publish := c.db.PublishCommandWALNoop
		if heldRaw {
			publish = c.db.PublishStagedCommandWALNoop
		}
		if err := publish(intent, false); err != nil {
			return VectorIndexStatus{}, err
		}
	}
	return status, nil
}

func (c *Collection) columnVectorGraphRowsFromCatalogSnapshot(snap *backenddb.Snapshot, catalog *collectionCatalog, def VectorIndexDefinition) ([]columnVectorGraphAssetRow, error) {
	runColumnVectorGraphCanonicalRowsTestHook()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	if catalog == nil {
		return nil, errCollectionNotFound
	}
	vectorCfg, err := normalizeColumnStoreConfig(catalog.meta.Name, &ColumnStoreConfig{
		Enabled: true,
		Columns: []ColumnStoreColumn{{
			Name:       columnVectorGraphVectorColumnName,
			Path:       def.Field,
			ValueType:  ColumnStoreValueFloat32Vector,
			VectorDims: def.Dimensions,
		}},
	})
	if err != nil {
		return nil, err
	}
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), nil, nil, false)
	if err != nil {
		return nil, err
	}
	if it == nil {
		return nil, nil
	}
	defer func() { _ = it.Close() }()

	var templateResolver templateV1Resolver
	isTemplateV1Raw := normalizedDocumentFormat(catalog.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 && !columnStoreCanReconstructDocument(catalog.meta)
	if isTemplateV1Raw {
		templateResolver = &templateV1SnapshotResolver{
			snap:   snap,
			rootID: catalog.rootID(collectionTemplateRootName(catalog.meta.Name)),
			byID:   make(map[uint64]*templateV1Template),
			byHash: make(map[[32]byte]*templateV1Template),
		}
	}
	rows := make([]columnVectorGraphAssetRow, 0)
	visit := func(record DocumentRecord) (bool, error) {
		var declared []columnDeclaredRow
		var err error
		if isTemplateV1Raw {
			declared, err = extractColumnDeclaredRowsFromTemplateV1Documents(*vectorCfg, []columnWriteDocument{{
				ID:       record.ID,
				Document: record.Document,
			}}, templateResolver)
		} else {
			declared, err = extractColumnDeclaredRowsFromJSONDocuments(*vectorCfg, []columnWriteDocument{{
				ID:       record.ID,
				Document: record.Document,
			}})
		}
		if err != nil {
			return false, err
		}
		if len(declared) != 1 || len(declared[0].Values) != 1 {
			values := 0
			if len(declared) != 0 {
				values = len(declared[0].Values)
			}
			return false, fmt.Errorf("collections: column_graph rebuild vector extraction returned rows=%d values=%d", len(declared), values)
		}
		value := declared[0].Values[0]
		if !value.Present || value.Null {
			return false, fmt.Errorf("collections: column_graph rebuild missing vector for document id %q", string(record.ID))
		}
		vector := append([]float32(nil), value.Float32Vector...)
		invNorm := float32(1)
		if vectorIndexUsesCosineNormalizedF32V1(def) {
			if err := validateCosineNormalizedF32V1Canonical(vector, def.Dimensions); err != nil {
				return false, fmt.Errorf("collections: column_graph rebuild document id %q: %w", string(record.ID), err)
			}
		} else {
			var err error
			invNorm, err = columnVectorGraphInvNormForIndex(def, vector)
			if err != nil {
				return false, fmt.Errorf("collections: column_graph rebuild document id %q: %w", string(record.ID), err)
			}
		}
		// The scan producers clone iterator keys before calling visit; do
		// not add another per-row ID copy on the rebuild hot path.
		rows = append(rows, columnVectorGraphAssetRow{
			ID:      record.ID,
			Vector:  vector,
			InvNorm: invNorm,
		})
		return true, nil
	}
	if columnStoreCanReconstructDocument(catalog.meta) {
		_, err = c.scanDocumentsFuncWithColumnReconstruction(snap, catalog, it, maxCollectionInt, visit, nil)
		return rows, err
	}
	for it.Valid() {
		if it.IsDeleted() {
			it.Next()
			continue
		}
		record := DocumentRecord{
			ID:       bytes.Clone(it.UnsafeKey()),
			Document: it.ValueCopy(nil),
		}
		next, err := visit(record)
		if err != nil {
			return nil, err
		}
		if !next {
			break
		}
		it.Next()
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	return rows, nil
}

func columnVectorGraphInvNorm(vector []float32) (float32, error) {
	if len(vector) == 0 {
		return 0, errColumnVectorGraphInvNormEmpty
	}
	var sum float64
	for i, v := range vector {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, fmt.Errorf("vector[%d] is not finite: %w", i, errColumnVectorGraphInvNormValueNotFinite)
		}
		sum += f * f
	}
	if sum == 0 || math.IsNaN(sum) || math.IsInf(sum, 0) {
		return 0, errColumnVectorGraphInvNormNormInvalid
	}
	invNorm := 1 / math.Sqrt(sum)
	if invNorm > math.MaxFloat32 || math.IsNaN(invNorm) || math.IsInf(invNorm, 0) {
		return 0, errColumnVectorGraphInvNormOutOfRange
	}
	return float32(invNorm), nil
}

// validateColumnVectorGraphFiniteVector validates that a vector is non-empty
// and contains only finite float32 coordinates, without imposing reciprocal
// norm representability limits.
func validateColumnVectorGraphFiniteVector(vector []float32) error {
	if len(vector) == 0 {
		return errColumnVectorGraphInvNormEmpty
	}
	for i, v := range vector {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("vector[%d] is not finite: %w", i, errColumnVectorGraphInvNormValueNotFinite)
		}
	}
	return nil
}

// columnVectorGraphInvNormForIndex computes 1/||v|| for rebuild/inv_norm state.
// Exact-only L2/InnerProduct indexes (without quantized score planes) preserve
// finite subnormal vectors whose reciprocal norm exceeds math.MaxFloat32 by
// storing invNorm=1, matching pre-quantized behavior.
func columnVectorGraphInvNormForIndex(def VectorIndexDefinition, vector []float32) (float32, error) {
	invNorm, err := columnVectorGraphInvNormForMetric(def.Metric, vector)
	if err != nil && def.Metric != VectorMetricCosine && len(def.QuantizedIndexes) == 0 && errors.Is(err, errColumnVectorGraphInvNormOutOfRange) {
		return 1, nil
	}
	return invNorm, err
}

// columnVectorGraphInvNormForMetric computes 1/||v|| for any supported vector
// metric. Cosine requires a strictly positive finite norm; L2 and InnerProduct
// allow zero vectors and encode them with invNorm == 0.
func columnVectorGraphInvNormForMetric(metric VectorMetric, vector []float32) (float32, error) {
	if metric == VectorMetricCosine {
		return columnVectorGraphInvNorm(vector)
	}
	if len(vector) == 0 {
		return 0, errColumnVectorGraphInvNormEmpty
	}
	var sum float64
	for i, v := range vector {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, fmt.Errorf("vector[%d] is not finite: %w", i, errColumnVectorGraphInvNormValueNotFinite)
		}
		sum += f * f
	}
	if sum == 0 {
		return 0, nil
	}
	if math.IsNaN(sum) || math.IsInf(sum, 0) {
		return 0, errColumnVectorGraphInvNormNormInvalid
	}
	invNorm := 1 / math.Sqrt(sum)
	if invNorm > math.MaxFloat32 || math.IsNaN(invNorm) || math.IsInf(invNorm, 0) {
		return 0, errColumnVectorGraphInvNormOutOfRange
	}
	return float32(invNorm), nil
}

// columnVectorGraphQueryNormDecomposition computes (1/||q||, ||q||, ||q||^2) for
// quantized norm-decomposition scoring. Cosine requires ||q|| > 0; L2 and
// InnerProduct allow zero queries (returning 0, 0, 0, nil).
func columnVectorGraphQueryNormDecomposition(metric VectorMetric, query []float32) (queryInvNorm float32, queryNorm float64, queryNormSq float64, err error) {
	if len(query) == 0 {
		return 0, 0, 0, errColumnVectorGraphInvNormEmpty
	}
	var sum float64
	for i, v := range query {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, 0, 0, fmt.Errorf("vector[%d] is not finite: %w", i, errColumnVectorGraphInvNormValueNotFinite)
		}
		sum += f * f
	}
	if sum == 0 {
		if metric == VectorMetricCosine {
			return 0, 0, 0, errColumnVectorGraphInvNormNormInvalid
		}
		return 0, 0, 0, nil
	}
	if math.IsNaN(sum) || math.IsInf(sum, 0) {
		return 0, 0, 0, errColumnVectorGraphInvNormNormInvalid
	}
	norm := math.Sqrt(sum)
	invNorm := 1 / norm
	if invNorm > math.MaxFloat32 || math.IsNaN(invNorm) || math.IsInf(invNorm, 0) {
		return 0, 0, 0, errColumnVectorGraphInvNormOutOfRange
	}
	return float32(invNorm), norm, sum, nil
}

func buildColumnVectorGraphAdjacency(rows []columnVectorGraphAssetRow, def VectorIndexDefinition) error {
	return buildColumnVectorGraphAdjacencyWithContext(context.Background(), rows, def)

}

func buildColumnVectorGraphAdjacencyWithContext(ctx context.Context, rows []columnVectorGraphAssetRow, def VectorIndexDefinition) error {
	return buildColumnVectorGraphAdjacencyV1WithFixedRowsAndContext(ctx, rows, def, nil, true, nil, true, nil, nil, nil)
}

func buildColumnVectorGraphAdjacencyTimed(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, timing *ColumnGraphBuildTiming) error {
	return buildColumnVectorGraphAdjacencyV1(rows, def, nil, true, nil, true, timing)
}

func buildColumnVectorGraphAdjacencyTimedWithConstructionMatrix(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, matrix *columnVectorGraphConstructionMatrix, timing *ColumnGraphBuildTiming) error {
	return buildColumnVectorGraphAdjacencyTimedWithConstructionMatrixAndDecisionObserver(rows, def, matrix, nil, timing)
}

func buildColumnVectorGraphAdjacencyTimedWithConstructionMatrixAndDecisionObserver(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, matrix *columnVectorGraphConstructionMatrix, observer *vectorIndexConstructionDecisionObserverV1, timing *ColumnGraphBuildTiming) error {
	if matrix == nil {
		return buildColumnVectorGraphAdjacencyV1WithFixedRows(rows, def, nil, true, nil, true, timing, nil, observer)
	}
	return buildColumnVectorGraphAdjacencyV1WithFixedRows(rows, def, nil, true, nil, true, timing, matrix.values, observer)
}

func buildColumnVectorGraphAdjacencyWithConstructionTraceV1(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, trace *vectorIndexConstructionTraceV1) error {
	return buildColumnVectorGraphAdjacencyWithConstructionTraceFinalV1(rows, def, trace, true)
}

// buildColumnVectorGraphAdjacencyWithConstructionTraceFinalV1 lets a
// partition variant defer final survivors until after its own adjacency rewrite.
// Generic graph construction finalizes immediately.
func buildColumnVectorGraphAdjacencyWithConstructionTraceFinalV1(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, trace *vectorIndexConstructionTraceV1, recordFinal bool) error {
	return buildColumnVectorGraphAdjacencyWithConstructionPolicyV1(rows, def, trace, recordFinal, nil)
}

func buildColumnVectorGraphAdjacencyWithConstructionPolicyV1(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, trace *vectorIndexConstructionTraceV1, recordFinal bool, policy *vectorIndexLayer0ConstructionPolicyV1) error {
	return buildColumnVectorGraphAdjacencyV1(rows, def, trace, recordFinal, policy, false, nil)
}

func buildColumnVectorGraphAdjacencyV1(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, trace *vectorIndexConstructionTraceV1, recordFinal bool, policy *vectorIndexLayer0ConstructionPolicyV1, parallelReciprocalLinks bool, timing *ColumnGraphBuildTiming) error {
	return buildColumnVectorGraphAdjacencyV1WithFixedRows(rows, def, trace, recordFinal, policy, parallelReciprocalLinks, timing, nil, nil)
}

func buildColumnVectorGraphAdjacencyV1WithFixedRows(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, trace *vectorIndexConstructionTraceV1, recordFinal bool, policy *vectorIndexLayer0ConstructionPolicyV1, parallelReciprocalLinks bool, timing *ColumnGraphBuildTiming, fixedRows []float32, observer *vectorIndexConstructionDecisionObserverV1) error {
	return buildColumnVectorGraphAdjacencyV1WithFixedRowsAndContext(context.Background(), rows, def, trace, recordFinal, policy, parallelReciprocalLinks, timing, fixedRows, observer)
}

func buildColumnVectorGraphAdjacencyV1WithFixedRowsAndContext(ctx context.Context, rows []columnVectorGraphAssetRow, def VectorIndexDefinition, trace *vectorIndexConstructionTraceV1, recordFinal bool, policy *vectorIndexLayer0ConstructionPolicyV1, parallelReciprocalLinks bool, timing *ColumnGraphBuildTiming, fixedRows []float32, observer *vectorIndexConstructionDecisionObserverV1) error {
	return buildColumnVectorGraphAdjacencyV1WithFixedRowsAndWorkers(ctx, rows, def, trace, recordFinal, policy, parallelReciprocalLinks, timing, fixedRows, observer, 0)
}

func buildColumnVectorGraphAdjacencyWithWorkers(rows []columnVectorGraphAssetRow, def VectorIndexDefinition, workers int) error {
	if workers < 1 || workers > nativeVectorFrozenPrefixBatchWidth {
		return backenddb.ErrNativeSemanticUnsupported
	}
	return buildColumnVectorGraphAdjacencyV1WithFixedRowsAndWorkers(context.Background(), rows, def, nil, true, nil, true, nil, nil, nil, workers)
}

func buildColumnVectorGraphAdjacencyV1WithFixedRowsAndWorkers(ctx context.Context, rows []columnVectorGraphAssetRow, def VectorIndexDefinition, trace *vectorIndexConstructionTraceV1, recordFinal bool, policy *vectorIndexLayer0ConstructionPolicyV1, parallelReciprocalLinks bool, timing *ColumnGraphBuildTiming, fixedRows []float32, observer *vectorIndexConstructionDecisionObserverV1, workers int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if uint64(len(rows)) > maxColumnVectorGraphAdjacencyOrdinal {
		return fmt.Errorf("collections: column vector graph row count=%d exceeds uint32 adjacency encoding", len(rows))
	}
	if policy != nil && (def.Metric != VectorMetricCosine || (policy.initialSelectionFactor != 1 && policy.initialSelectionFactor != 2) || policy.qualityPostfill && policy.robustPruneRefinement) {
		return errors.New("collections: invalid offline layer-0 construction policy")
	}
	if trace != nil {
		trace.sampleIDs = vectorPartitionConstructionSampleIDsV1(rows)
	}
	for i := range rows {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if len(rows[i].Vector) != def.Dimensions {
			return fmt.Errorf("collections: column vector graph row[%d] vector dims=%d want %d", i, len(rows[i].Vector), def.Dimensions)
		}
	}

	adjacencyStarted := time.Now()
	index, err := newColumnGraphHNSWBuilder(columnGraphHNSWBuildOptionsFromDefinition(def))
	if err != nil {
		return err
	}
	defer index.close()
	// Offline construction knows its final node count; avoid growing and
	// copying the node array while the graph and publication buffers coexist.
	index.nodes = make([]vectorIndexNode, 0, len(rows))
	index.nodeInvNorms = make([]float64, 0, len(rows))
	index.constructionTrace = trace
	index.decisionObserver = observer
	index.layer0ConstructionPolicy = policy
	index.parallelReciprocalLinks = parallelReciprocalLinks
	// Bind the preaccepted ceiling throughout planning, commit and fallback.
	index.constructionWorkers = workers
	index.mu.Lock()
	defer index.mu.Unlock()
	if fixedRows != nil {
		if err := index.bindFixedConstructionRowsLocked(fixedRows, len(rows)); err != nil {
			return err
		}
		for i := range rows {
			start := i * def.Dimensions
			if len(rows[i].Vector) != def.Dimensions || &rows[i].Vector[0] != &fixedRows[start] {
				return fmt.Errorf("collections: column graph construction matrix row[%d] is not in insertion order", i)
			}
		}
	}
	if err := insertColumnVectorGraphRowsWithContextLocked(ctx, index, rows); err != nil {
		return err
	}
	if fixedRows != nil {
		runColumnVectorGraphConstructionMatrixBoundTestHook(index)
	}
	if policy != nil && policy.qualityPostfill {
		if err := index.applyQualityPostfillLocked(trace, def.M*2); err != nil {
			return err
		}
	}
	if policy != nil && policy.robustPruneRefinement {
		if err := index.applyRobustPruneRefinementLocked(trace, def.M*2); err != nil {
			return err
		}
	}
	// The final refinement stages have consumed this bounded offline pool.
	// Release it before locality remapping allocates its working buffers.
	index.qualityPostfillCandidates = nil
	if timing != nil {
		timing.AdjacencyBuild = collectionObservedElapsedSince(adjacencyStarted)
	}

	localityStarted := time.Now()
	inputOrdinalByNode := make([]int, len(index.nodes))
	for i := range inputOrdinalByNode {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		inputOrdinalByNode[i] = -1
	}
	for i := range rows {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		nodeID, ok := index.currentNode[string(rows[i].ID)]
		if !ok || nodeID < 0 || nodeID >= len(index.nodes) || index.nodes[nodeID].deleted {
			return fmt.Errorf("collections: column vector graph row[%d] missing native graph node", i)
		}
		inputOrdinalByNode[nodeID] = i
	}
	order, err := columnVectorGraphNativeLocalityOrder(ctx, index)
	if err != nil {
		return err
	}
	if len(order) != len(rows) {
		return fmt.Errorf("collections: column vector graph locality order rows=%d want %d", len(order), len(rows))
	}
	orderedRows := make([]columnVectorGraphAssetRow, len(rows))
	nodeOrdinal := make([]int, len(index.nodes))
	for i := range nodeOrdinal {
		nodeOrdinal[i] = -1
	}
	for ordinal, nodeID := range order {
		if ordinal&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		inputOrdinal := -1
		if nodeID >= 0 && nodeID < len(inputOrdinalByNode) {
			inputOrdinal = inputOrdinalByNode[nodeID]
		}
		if inputOrdinal < 0 {
			return fmt.Errorf("collections: column vector graph locality node=%d missing input row", nodeID)
		}
		orderedRows[ordinal] = rows[inputOrdinal]
		nodeOrdinal[nodeID] = ordinal
	}
	if err := trace.remap(index, nodeOrdinal); err != nil {
		return err
	}
	copy(rows, orderedRows)
	nodeIDByOrdinal := order
	for i := range rows {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		nodeID := nodeIDByOrdinal[i]
		adjacency, err := columnVectorGraphLayeredAdjacencyFromNativeNode(&index.nodes[nodeID], nodeOrdinal)
		if err != nil {
			return err
		}
		rows[i].Adjacency = adjacency
	}
	if err := trace.reconcileNativeAdjacency(rows); err != nil {
		return err
	}
	if recordFinal {
		if err := trace.recordFinalSurvivors(rows); err != nil {
			return err
		}
	}
	if timing != nil {
		timing.LocalityRemap = collectionObservedElapsedSince(localityStarted)
	}
	return nil
}

func insertColumnVectorGraphRowsLocked(index *columnGraphHNSWBuilder, rows []columnVectorGraphAssetRow) error {
	return insertColumnVectorGraphRowsWithContextLocked(context.Background(), index, rows)
}

func insertColumnVectorGraphRowsWithContextLocked(ctx context.Context, index *columnGraphHNSWBuilder, rows []columnVectorGraphAssetRow) error {
	ids := make([][]byte, len(rows))
	vectors := make([][]float32, len(rows))
	for i := range rows {
		ids[i], vectors[i] = rows[i].ID, rows[i].Vector
	}
	if err := index.insertBatch(ctx, ids, vectors); err != nil {
		return fmt.Errorf("collections: build column vector graph: %w", err)
	}
	return nil
}

// remap converts temporary native node IDs to the exact BFS-locality ordinals
// written into the pack. InsertionOrdinal intentionally remains in native
// insertion order: it is causal age, not a persisted graph ordinal. Final
// survivors are deliberately recorded later, after a variant has made every
// native-adjacency mutation (overlay or reciprocity repair).
func (t *vectorIndexConstructionTraceV1) remap(index *columnGraphHNSWBuilder, nodeOrdinal []int) error {
	if t == nil {
		return nil
	}
	remap := func(nodeID int) (int, error) {
		if nodeID < 0 || nodeID >= len(nodeOrdinal) || nodeOrdinal[nodeID] < 0 {
			return 0, fmt.Errorf("collections: construction trace node=%d has no locality ordinal", nodeID)
		}
		return nodeOrdinal[nodeID], nil
	}
	// Only the lowest domain-separated eligible L0 selections survive as
	// samples. We captured one extra ID because the entry has no selection.
	type sampleSelection struct {
		index int
		hash  [32]byte
		id    []byte
	}
	var samples []sampleSelection
	for i := range t.selections {
		s := &t.selections[i]
		if s.Layer == 0 && s.Sampled {
			id := index.nodes[s.Node].documentID
			samples = append(samples, sampleSelection{index: i, id: id, hash: vectorPartitionConstructionSampleHashV1(id)})
		}
	}
	sort.Slice(samples, func(i, j int) bool {
		return vectorPartitionConstructionSampleLessV1(samples[i].hash, samples[i].id, samples[j].hash, samples[j].id)
	})
	for i := vectorPartitionConstructionCandidateSampleLimitV1; i < len(samples); i++ {
		t.selections[samples[i].index].Sampled = false
		t.selections[samples[i].index].CandidateNodes = nil
	}
	t.nativeInsertionOrdinals = make([]int, len(nodeOrdinal))
	for native, bfs := range nodeOrdinal {
		if bfs < 0 || bfs >= len(t.nativeInsertionOrdinals) {
			return fmt.Errorf("collections: construction trace native ordinal")
		}
		t.nativeInsertionOrdinals[bfs] = native
	}
	for i := range t.selections {
		ordinal, err := remap(t.selections[i].Node)
		if err != nil {
			return err
		}
		t.selections[i].Node = ordinal
		for j, candidate := range t.selections[i].CandidateNodes {
			mapped, err := remap(candidate)
			if err != nil {
				return err
			}
			t.selections[i].CandidateNodes[j] = mapped
		}
		// The evidence contract stores sampled candidates in canonical packed
		// ordinal order, independent of the transient HNSW score ordering.
		sort.Ints(t.selections[i].CandidateNodes)
		if t.selections[i].Sampled {
			unique := t.selections[i].CandidateNodes[:0]
			for _, candidate := range t.selections[i].CandidateNodes {
				if len(unique) == 0 || unique[len(unique)-1] != candidate {
					unique = append(unique, candidate)
				}
			}
			t.selections[i].CandidateNodes = unique
			// Candidate-pool evidence is a set for sampled and unsampled
			// selections alike; selectLayerNeighborsLocked recorded that count
			// before this BFS ordinal remap.
			if len(unique) != t.selections[i].Candidates {
				return fmt.Errorf("collections: construction trace sampled candidate count")
			}
		}
	}
	for i := range t.events {
		from, err := remap(t.events[i].From)
		if err != nil {
			return err
		}
		to, err := remap(t.events[i].To)
		if err != nil {
			return err
		}
		t.events[i].From, t.events[i].To = from, to
	}
	remapOrigins := make(map[vectorIndexConstructionEdgeKeyV1]string, len(t.origins))
	for key, origin := range t.origins {
		from, err := remap(key.From)
		if err != nil {
			return err
		}
		to, err := remap(key.To)
		if err != nil {
			return err
		}
		remapOrigins[vectorIndexConstructionEdgeKeyV1{From: from, To: to, Layer: key.Layer}] = origin
	}
	t.origins = remapOrigins
	if len(t.pending) != 0 {
		return fmt.Errorf("collections: construction trace has pending selected edges")
	}
	return nil
}

func (t *vectorIndexConstructionTraceV1) recordFinalSurvivors(rows []columnVectorGraphAssetRow) error {
	if t == nil {
		return nil
	}
	// Compact evidence exports the already-live origin map separately. Do not
	// turn its final adjacency into a full historical event slice.
	if !t.detailed {
		return nil
	}
	for from := range rows {
		layers, err := vectorPartitionConstructionAdjacencyLayersV1(rows[from].Adjacency)
		if err != nil {
			return err
		}
		for layer, neighbors := range layers {
			for _, neighbor := range neighbors {
				key := vectorIndexConstructionEdgeKeyV1{From: from, To: int(neighbor), Layer: layer}
				origin, ok := t.origins[key]
				if !ok {
					return fmt.Errorf("collections: construction trace missing final edge origin from=%d to=%d layer=%d", from, neighbor, layer)
				}
				insertionOrdinal := t.nativeInsertionOrdinals[from]
				if t.nativeInsertionOrdinals[int(neighbor)] > insertionOrdinal {
					insertionOrdinal = t.nativeInsertionOrdinals[int(neighbor)]
				}
				t.events = append(t.events, vectorIndexConstructionEdgeEventV1{From: from, To: int(neighbor), Layer: layer, InsertionOrdinal: insertionOrdinal, Origin: origin, Action: "final_survivor"})
			}
		}
	}
	return nil
}

// reconcileNativeAdjacency makes the traced live edge map agree with the
// serialized native graph before a partition variant mutates layer 0. The
// builder can prune a reciprocal edge while maintaining a node; record that
// loss explicitly rather than allowing a stale in-memory trace to masquerade
// as a variant rewrite. Every packed native edge must already have an origin.
func (t *vectorIndexConstructionTraceV1) reconcileNativeAdjacency(rows []columnVectorGraphAssetRow) error {
	if t == nil {
		return nil
	}
	final := make(map[vectorIndexConstructionEdgeKeyV1]struct{})
	for from := range rows {
		layers, err := vectorPartitionConstructionAdjacencyLayersV1(rows[from].Adjacency)
		if err != nil {
			return err
		}
		for layer, neighbors := range layers {
			for _, to := range neighbors {
				key := vectorIndexConstructionEdgeKeyV1{From: from, To: int(to), Layer: layer}
				if _, ok := t.origins[key]; !ok {
					return fmt.Errorf("collections: construction trace missing native edge origin from=%d to=%d layer=%d", from, to, layer)
				}
				final[key] = struct{}{}
			}
		}
	}
	drops := make([]vectorIndexConstructionEdgeKeyV1, 0)
	for key := range t.origins {
		if _, ok := final[key]; !ok {
			drops = append(drops, key)
		}
	}
	sort.Slice(drops, func(i, j int) bool {
		if drops[i].Layer != drops[j].Layer {
			return drops[i].Layer < drops[j].Layer
		}
		if drops[i].From != drops[j].From {
			return drops[i].From < drops[j].From
		}
		return drops[i].To < drops[j].To
	})
	for _, key := range drops {
		t.record(key.From, key.To, key.Layer, t.origins[key], "reciprocal_prune_drop")
		delete(t.origins, key)
	}
	return nil
}

func vectorPartitionConstructionAdjacencyLayersV1(adjacency []uint32) ([][]uint32, error) {
	maxLayer, err := columnVectorGraphAdjacencyMaxLayer(adjacency)
	if err != nil {
		return nil, err
	}
	if maxLayer < 0 {
		return nil, nil
	}
	layers := make([][]uint32, maxLayer+1)
	for layer := range layers {
		layers[layer], err = columnVectorGraphAdjacencyLayer(adjacency, layer)
		if err != nil {
			return nil, err
		}
	}
	return layers, nil
}

func columnVectorGraphNativeLocalityOrder(ctx context.Context, index *columnGraphHNSWBuilder) ([]int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if index == nil || len(index.nodes) == 0 {
		return nil, nil
	}
	order := make([]int, 0, len(index.nodes))
	visited := make([]bool, len(index.nodes))
	queue := make([]int, 0, len(index.nodes))
	if index.entry >= 0 && index.entry < len(index.nodes) && !index.nodes[index.entry].deleted {
		visited[index.entry] = true
		queue = append(queue, index.entry)
	}
	edges := 0
	for head := 0; head < len(queue); head++ {
		if head&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		nodeID := queue[head]
		order = append(order, nodeID)
		node := &index.nodes[nodeID]
		for layer := len(node.neighbors) - 1; layer >= 0; layer-- {
			for _, neighbor := range node.neighbors[layer] {
				if edges&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				edges++
				neighborID := int(neighbor.nodeID)
				if neighborID < 0 || neighborID >= len(index.nodes) || visited[neighborID] || index.nodes[neighborID].deleted {
					continue
				}
				visited[neighborID] = true
				queue = append(queue, neighborID)
			}
		}
	}
	for nodeID := range index.nodes {
		if nodeID&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if visited[nodeID] || index.nodes[nodeID].deleted {
			continue
		}
		order = append(order, nodeID)
	}
	return order, ctx.Err()
}

func columnVectorGraphLayeredAdjacencyFromNativeNode(node *vectorIndexNode, nodeOrdinal []int) ([]uint32, error) {
	if node == nil {
		return nil, nil
	}
	maxLayer := len(node.neighbors) - 1
	for maxLayer >= 0 && len(node.neighbors[maxLayer]) == 0 {
		maxLayer--
	}
	if maxLayer < 0 {
		return nil, nil
	}
	layers := make([][]uint32, maxLayer+1)
	for layer := 0; layer <= maxLayer; layer++ {
		if len(node.neighbors[layer]) == 0 {
			continue
		}
		layers[layer] = make([]uint32, 0, len(node.neighbors[layer]))
		for _, neighbor := range node.neighbors[layer] {
			neighborID := int(neighbor.nodeID)
			if neighborID < 0 || neighborID >= len(nodeOrdinal) {
				return nil, fmt.Errorf("collections: column vector graph neighbor node=%d out of range", neighborID)
			}
			ordinal := nodeOrdinal[neighborID]
			if ordinal < 0 || uint64(ordinal) > maxColumnVectorGraphAdjacencyOrdinal {
				return nil, fmt.Errorf("collections: column vector graph neighbor ordinal=%d exceeds uint32 adjacency encoding", ordinal)
			}
			layers[layer] = append(layers[layer], uint32(ordinal))
		}
	}
	if maxLayer == 0 {
		return layers[0], nil
	}
	total := 2
	for layer := 0; layer <= maxLayer; layer++ {
		total += 1 + len(layers[layer])
	}
	encoded := make([]uint32, 0, total)
	encoded = append(encoded, columnVectorGraphLayeredAdjacencyMagic, uint32(maxLayer))
	for layer := 0; layer <= maxLayer; layer++ {
		encoded = append(encoded, uint32(len(layers[layer])))
		encoded = append(encoded, layers[layer]...)
	}
	return encoded, nil
}

func topColumnVectorGraphNeighbors(rows []columnVectorGraphAssetRow, row, degree int) ([]columnVectorGraphNeighbor, error) {
	if degree <= columnVectorGraphNeighborInsertionLimit {
		candidates := make([]columnVectorGraphNeighbor, 0, degree)
		for j := range rows {
			if row == j {
				continue
			}
			score := columnVectorGraphCosine(rows[row], rows[j])
			if math.IsNaN(score) {
				return nil, fmt.Errorf("collections: column vector graph cosine row[%d,%d] is NaN", row, j)
			}
			candidates = insertColumnVectorGraphTopNeighbor(candidates, degree, columnVectorGraphNeighbor{ordinal: j, score: score})
		}
		return candidates, nil
	}

	candidates := make(columnVectorGraphNeighborHeap, 0, degree)
	for j := range rows {
		if row == j {
			continue
		}
		score := columnVectorGraphCosine(rows[row], rows[j])
		if math.IsNaN(score) {
			return nil, fmt.Errorf("collections: column vector graph cosine row[%d,%d] is NaN", row, j)
		}
		candidates.pushTop(degree, columnVectorGraphNeighbor{ordinal: j, score: score})
	}
	sort.Slice(candidates, func(i, j int) bool {
		return columnVectorGraphNeighborLess(candidates[i], candidates[j])
	})
	return candidates, nil
}

type columnVectorGraphNeighbor struct {
	ordinal int
	score   float64
}

type columnVectorGraphNeighborHeap []columnVectorGraphNeighbor

func insertColumnVectorGraphTopNeighbor(top []columnVectorGraphNeighbor, limit int, candidate columnVectorGraphNeighbor) []columnVectorGraphNeighbor {
	if limit <= 0 {
		return top
	}
	pos := len(top)
	for pos > 0 && columnVectorGraphNeighborLess(candidate, top[pos-1]) {
		pos--
	}
	if pos >= limit {
		return top
	}
	if len(top) < limit {
		top = append(top, columnVectorGraphNeighbor{})
	}
	copy(top[pos+1:], top[pos:len(top)-1])
	top[pos] = candidate
	return top
}

func (h *columnVectorGraphNeighborHeap) pushTop(limit int, candidate columnVectorGraphNeighbor) {
	if limit <= 0 {
		return
	}
	if len(*h) < limit {
		*h = append(*h, candidate)
		h.siftUp(len(*h) - 1)
		return
	}
	if !columnVectorGraphNeighborLess(candidate, (*h)[0]) {
		return
	}
	(*h)[0] = candidate
	h.siftDown(0)
}

func (h columnVectorGraphNeighborHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		if !columnVectorGraphNeighborWorse(h[idx], h[parent]) {
			return
		}
		h[idx], h[parent] = h[parent], h[idx]
		idx = parent
	}
}

func (h columnVectorGraphNeighborHeap) siftDown(idx int) {
	for {
		left := idx*2 + 1
		if left >= len(h) {
			return
		}
		child := left
		if right := left + 1; right < len(h) && columnVectorGraphNeighborWorse(h[right], h[left]) {
			child = right
		}
		if !columnVectorGraphNeighborWorse(h[child], h[idx]) {
			return
		}
		h[idx], h[child] = h[child], h[idx]
		idx = child
	}
}

func columnVectorGraphNeighborLess(left, right columnVectorGraphNeighbor) bool {
	if left.score == right.score {
		return left.ordinal < right.ordinal
	}
	return left.score > right.score
}

func columnVectorGraphNeighborWorse(left, right columnVectorGraphNeighbor) bool {
	if left.score == right.score {
		return left.ordinal > right.ordinal
	}
	return left.score < right.score
}

func columnVectorGraphCosine(left, right columnVectorGraphAssetRow) float64 {
	var dot float64
	for i, v := range left.Vector {
		dot += float64(v) * float64(right.Vector[i])
	}
	return dot * float64(left.InvNorm) * float64(right.InvNorm)
}

func prepareColumnVectorGraphRebuildManifest(collection string, cfg ColumnStoreConfig, activeVectorIndexes []VectorIndexDefinition, def VectorIndexDefinition, manifest columnManifestSnapshot, records []columnManifestRecord, appliedCommandLSN uint64, rows []columnVectorGraphAssetRow, assetRootDir string) (columnVectorGraphPreparedPhysicalAsset, []columnManifestRecord, ColumnManifestIdentity, error) {
	return prepareColumnVectorGraphRebuildManifestWithAuthority(collection, cfg, activeVectorIndexes, def, manifest, records, appliedCommandLSN, rows, assetRootDir, nil)
}

func prepareColumnVectorGraphRebuildManifestWithStableResources(collection string, cfg ColumnStoreConfig, activeVectorIndexes []VectorIndexDefinition, def VectorIndexDefinition, manifest columnManifestSnapshot, records []columnManifestRecord, appliedCommandLSN uint64, rows []columnVectorGraphAssetRow, assetRootDir string, registry *rootpublication.IdentityPinRegistry) (columnVectorGraphPreparedPhysicalAsset, []columnManifestRecord, ColumnManifestIdentity, error) {
	authority, err := newColumnVectorGraphStableResourceAccumulator(registry)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	prepared, nextRecords, identity, err := prepareColumnVectorGraphRebuildManifestWithAuthority(collection, cfg, activeVectorIndexes, def, manifest, records, appliedCommandLSN, rows, assetRootDir, authority)
	if err != nil {
		authority.abandon()
		prepared.releaseStableResources()
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	return prepared, nextRecords, identity, nil
}

func prepareColumnVectorGraphRebuildManifestForPublication(collection string, cfg ColumnStoreConfig, activeVectorIndexes []VectorIndexDefinition, def VectorIndexDefinition, manifest columnManifestSnapshot, records []columnManifestRecord, appliedCommandLSN uint64, rows []columnVectorGraphAssetRow, assetRootDir string, registry *rootpublication.IdentityPinRegistry) (columnVectorGraphPreparedPhysicalAsset, []columnManifestRecord, ColumnManifestIdentity, error) {
	return prepareColumnVectorGraphRebuildManifestForPublicationTimed(collection, cfg, activeVectorIndexes, def, manifest, records, appliedCommandLSN, rows, assetRootDir, registry, nil, nil, false)
}

func prepareColumnVectorGraphRebuildManifestForPublicationTimed(collection string, cfg ColumnStoreConfig, activeVectorIndexes []VectorIndexDefinition, def VectorIndexDefinition, manifest columnManifestSnapshot, records []columnManifestRecord, appliedCommandLSN uint64, rows []columnVectorGraphAssetRow, assetRootDir string, registry *rootpublication.IdentityPinRegistry, timing *ColumnGraphBuildTiming, admission *typedGraphFoldAssetAdmission, capture bool) (columnVectorGraphPreparedPhysicalAsset, []columnManifestRecord, ColumnManifestIdentity, error) {
	return prepareColumnVectorGraphRebuildManifestForPublicationTimedWithTypedSource(collection, cfg, activeVectorIndexes, def, manifest, records, appliedCommandLSN, rows, assetRootDir, registry, nil, timing, admission, capture)
}

// prepareColumnVectorGraphRebuildManifestForPublicationTimedWithTypedSource
// keeps a rebuild-local typed source alive while rows are consumed, then closes
// it after pack emission and before the pack validation mapping is acquired.
func prepareColumnVectorGraphRebuildManifestForPublicationTimedWithTypedSource(collection string, cfg ColumnStoreConfig, activeVectorIndexes []VectorIndexDefinition, def VectorIndexDefinition, manifest columnManifestSnapshot, records []columnManifestRecord, appliedCommandLSN uint64, rows []columnVectorGraphAssetRow, assetRootDir string, registry *rootpublication.IdentityPinRegistry, typedSource *columnVectorGraphTypedColumnVectorSource, timing *ColumnGraphBuildTiming, admission *typedGraphFoldAssetAdmission, capture bool) (columnVectorGraphPreparedPhysicalAsset, []columnManifestRecord, ColumnManifestIdentity, error) {
	if ordinaryColumnStableAuthorityEnabled() {
		authority, err := newColumnVectorGraphStableResourceAccumulator(registry)
		if err != nil {
			return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
		}
		authority.candidateAdmission = admission
		prepared, nextRecords, identity, err := prepareColumnVectorGraphRebuildManifestWithAuthorityTimed(collection, cfg, activeVectorIndexes, def, manifest, records, appliedCommandLSN, rows, assetRootDir, authority, typedSource, timing, capture)
		if err != nil {
			authority.abandon()
			prepared.releaseStableResources()
			return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
		}
		return prepared, nextRecords, identity, nil
	}
	if admission != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, ErrHybridSearchUnsupported
	}
	return prepareColumnVectorGraphRebuildManifestWithAuthorityTimed(collection, cfg, activeVectorIndexes, def, manifest, records, appliedCommandLSN, rows, assetRootDir, nil, typedSource, timing, capture)
}

func prepareColumnVectorGraphRebuildManifestWithAuthority(collection string, cfg ColumnStoreConfig, activeVectorIndexes []VectorIndexDefinition, def VectorIndexDefinition, manifest columnManifestSnapshot, records []columnManifestRecord, appliedCommandLSN uint64, rows []columnVectorGraphAssetRow, assetRootDir string, authority *columnVectorGraphStableResourceAccumulator) (columnVectorGraphPreparedPhysicalAsset, []columnManifestRecord, ColumnManifestIdentity, error) {
	return prepareColumnVectorGraphRebuildManifestWithAuthorityTimed(collection, cfg, activeVectorIndexes, def, manifest, records, appliedCommandLSN, rows, assetRootDir, authority, nil, nil, false)
}

func prepareColumnVectorGraphRebuildManifestWithAuthorityTimed(collection string, cfg ColumnStoreConfig, activeVectorIndexes []VectorIndexDefinition, def VectorIndexDefinition, manifest columnManifestSnapshot, records []columnManifestRecord, appliedCommandLSN uint64, rows []columnVectorGraphAssetRow, assetRootDir string, authority *columnVectorGraphStableResourceAccumulator, typedSource *columnVectorGraphTypedColumnVectorSource, timing *ColumnGraphBuildTiming, capture bool) (columnVectorGraphPreparedPhysicalAsset, []columnManifestRecord, ColumnManifestIdentity, error) {
	if appliedCommandLSN == 0 {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, errors.New("collections: column_graph rebuild requires non-zero AppliedCommandLSN")
	}
	recordsForLSN, err := columnVectorGraphManifestRecordsWithAppliedCommandLSN(manifest, records, cfg, activeVectorIndexes, appliedCommandLSN)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	manifestForLSN := manifest
	manifestForLSN.AppliedCommandLSN = appliedCommandLSN
	baseChecksum, err := columnVectorGraphBaseManifestChecksum(manifestForLSN, recordsForLSN, cfg)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}

	prepared, graph, state, hasCanonical, err := prepareColumnVectorGraphRebuildAssets(collection, cfg, def, manifest.Generation, baseChecksum, manifest.AppliedCommandLSN, recordsForLSN, rows, assetRootDir, authority, typedSource, timing, capture)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	stageStarted := time.Now()
	raw, err := encodeColumnVectorGraphManifestRecord(graph)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	record := columnManifestRecord{key: columnVectorGraphManifestRecordKey(def.Name), value: raw}
	nextRecords, err := replaceColumnVectorGraphManifestRecord(recordsForLSN, manifest.Generation, record)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	stateRaw, err := encodeColumnVectorIndexStateRecord(state)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	stateRecord := columnManifestRecord{key: columnVectorIndexStateRecordKey(def.Name), value: stateRaw}
	nextRecords, err = replaceColumnVectorGraphManifestRecord(nextRecords, manifest.Generation, stateRecord)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	nextRecords, err = normalizeColumnManifestSegmentOwnership(nextRecords, nil, manifest.Generation, cfg.AssetManager.Namespace)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
	}
	sortColumnManifestRecords(nextRecords)
	identity := ColumnManifestIdentity{
		Generation: manifest.Generation,
		Format:     columnManifestFormatTCS1,
		Version:    columnManifestIdentityVersion,
		Checksum: checksumColumnManifestRecords(ColumnPublishManifestEncodeInput{
			Collection:        manifest.Collection,
			ColumnStore:       cfg,
			Operation:         manifest.Operation,
			AppliedCommandLSN: appliedCommandLSN,
		}, manifest.Generation, nextRecords),
	}
	normalizeColumnManifestIdentityDefaults(&identity)
	if authority != nil {
		producerAssets := state.Assets
		if hasCanonical {
			producerAssets = make([]columnVectorIndexStateAssetSnapshot, 0, len(state.Assets)-1)
			for _, asset := range state.Assets {
				if asset.Role != columnVectorIndexStateAssetRoleNormalizedVectors {
					producerAssets = append(producerAssets, asset)
				}
			}
		}
		resources, err := authority.freeze(producerAssets)
		if err != nil {
			return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
		}
		prepared.stableResources = resources
		prepared.stableSegments = authority.segments
		prepared.stableContentSyncs = authority.contentSyncs
		prepared.stableNamespaceSyncs = authority.namespaceSyncs
		prepared.stableFileSync = authority.fileSync
		prepared.stableNamespaceSync = authority.namespaceSync
		if err := runColumnVectorGraphStableAuthorityTestHook(resources, producerAssets); err != nil {
			prepared.releaseStableResources()
			return columnVectorGraphPreparedPhysicalAsset{}, nil, ColumnManifestIdentity{}, err
		}
	}
	if timing != nil {
		timing.ManifestFinalization = collectionObservedElapsedSince(stageStarted)
	}
	return prepared, nextRecords, identity, nil
}

// prepareColumnVectorGraphRebuildAssets is the original HNSW/TVIS asset emitter.
// Base checksum is supplied by the caller's authenticated manifest format. It
// never changes source identity, creates a header, or publishes a root. Source
// row refs retain sourceAppliedCommandLSN even when the publication header and
// base checksum advance to the rebuild command's assigned LSN.
func prepareColumnVectorGraphRebuildAssets(collection string, cfg ColumnStoreConfig, def VectorIndexDefinition, generation, baseChecksum, sourceAppliedCommandLSN uint64, recordsForLSN []columnManifestRecord, rows []columnVectorGraphAssetRow, assetRootDir string, authority *columnVectorGraphStableResourceAccumulator, typedSource *columnVectorGraphTypedColumnVectorSource, timing *ColumnGraphBuildTiming, capture bool) (columnVectorGraphPreparedPhysicalAsset, columnVectorGraphManifestSnapshot, columnVectorIndexStateSnapshot, bool, error) {
	graphCfg, err := columnVectorGraphPhysicalColumnStoreConfig(collection, cfg, def)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
	}
	if len(rows) > 0 {
		if _, _, typedVectorOwner, ownerErr := columnVectorGraphTypedColumnVectorField(cfg, def.Field, def.Dimensions); ownerErr != nil {
			return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, ownerErr
		} else if !typedVectorOwner {
			return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, fmt.Errorf("collections: column_graph rebuild for %q requires base float32_vector typed-column owner for field %q; rebuild collection metadata before rebuilding the vector index", def.Name, def.Field)
		}
	}
	canonicalVectorAsset, err := columnVectorGraphCanonicalNormalizedVectorStateAsset(def, cfg, columnManifestSnapshot{Generation: generation, AppliedCommandLSN: sourceAppliedCommandLSN}, recordsForLSN, rows)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
	}
	partID := nextColumnVectorGraphPartID(recordsForLSN, graphCfg.AssetManager.Namespace)
	prepared := columnVectorGraphPreparedPhysicalAsset{
		AssetRootDir: assetRootDir,
		Config:       graphCfg,
		RowCount:     len(rows),
	}
	invNormPartID := partID
	stageStarted := time.Now()
	preparedInvNorm := columnVectorGraphPreparedInvNormStateAsset{}
	if !vectorIndexUsesCosineNormalizedF32V1(def) {
		preparedInvNorm, err = prepareColumnVectorGraphInvNormStateAssetWithStableAuthority(assetRootDir, collection, cfg, def, generation, invNormPartID, rows, authority)
	}
	if timing != nil {
		timing.InvNormPreparation = collectionObservedElapsedSince(stageStarted)
	}
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
	}
	graph := columnVectorGraphManifestSnapshot{
		IndexName:              def.Name,
		Field:                  def.Field,
		Metric:                 def.Metric,
		Encoding:               def.Encoding,
		Dimensions:             def.Dimensions,
		M:                      def.M,
		EfConstruction:         def.EfConstruction,
		EfSearch:               def.EfSearch,
		BaseManifestGeneration: generation,
		BaseManifestChecksum:   baseChecksum,
		BaseSchemaHash:         cfg.SchemaHash,
		GraphSchemaHash:        graphCfg.SchemaHash,
		RowCount:               prepared.RowCount,
	}
	statePartID := invNormPartID
	if preparedInvNorm.Present {
		statePartID = nextColumnVectorGraphPartIDAfter(statePartID, preparedInvNorm.Ref.PartID)
	}
	// Captured typed bases use the existing pack's metadata providers. The
	// capture decision comes from collection metadata before asset preparation,
	// independently of serving options or candidate budget admission.
	var stateAdjacencyAssets []columnVectorIndexStatePreparedAdjacencyAsset
	if timing != nil {
		timing.AdjacencyStatePreparation = 0
	}
	if !capture {
		stageStarted = time.Now()
		stateAdjacencyAssets, err = prepareColumnVectorIndexStateAdjacencyAssetsWithStableAuthority(assetRootDir, collection, cfg, def, generation, statePartID, rows, authority)
		if timing != nil {
			timing.AdjacencyStatePreparation = collectionObservedElapsedSince(stageStarted)
		}
		if err != nil {
			return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
		}
	}
	rowRefPartID := statePartID
	if len(stateAdjacencyAssets) > 0 {
		rowRefPartID = nextColumnVectorGraphPartIDAfter(rowRefPartID, stateAdjacencyAssets[len(stateAdjacencyAssets)-1].Ref.PartID)
	}
	stageStarted = time.Now()
	preparedRowRefs, err := prepareColumnVectorGraphRowRefStateAssetsWithStableAuthority(assetRootDir, collection, cfg, def, generation, rowRefPartID, rows, authority, capture)
	if timing != nil {
		timing.RowRefPreparation = collectionObservedElapsedSince(stageStarted)
	}
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
	}
	documentIDPartID := rowRefPartID
	if len(preparedRowRefs) > 0 {
		documentIDPartID = nextColumnVectorGraphPartIDAfter(documentIDPartID, preparedRowRefs[len(preparedRowRefs)-1].Ref.PartID)
	}
	var preparedDocumentIDs columnVectorGraphPreparedDocumentIDStateAsset
	if timing != nil {
		timing.DocumentIDPreparation = 0
	}
	if !capture {
		stageStarted = time.Now()
		preparedDocumentIDs, err = prepareColumnVectorGraphDocumentIDStateAssetWithStableAuthority(assetRootDir, collection, cfg, def, generation, documentIDPartID, rows, authority)
		if timing != nil {
			timing.DocumentIDPreparation = collectionObservedElapsedSince(stageStarted)
		}
		if err != nil {
			return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
		}
	}
	quantizedPartID := documentIDPartID
	if preparedDocumentIDs.Present {
		quantizedPartID = nextColumnVectorGraphPartIDAfter(quantizedPartID, preparedDocumentIDs.Ref.PartID)
	}
	stageStarted = time.Now()
	preparedQuantizedAssets, err := prepareColumnVectorGraphQuantizedAssetsWithStableAuthority(assetRootDir, collection, cfg, def, graph, generation, quantizedPartID, rows, authority)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
	}
	if timing != nil && len(preparedQuantizedAssets) > 0 {
		timing.QuantizedPreparation = collectionObservedElapsedSince(stageStarted)
	}
	searchPackPartID := quantizedPartID
	if len(preparedQuantizedAssets) > 0 {
		searchPackPartID = nextColumnVectorGraphPartIDAfter(searchPackPartID, preparedQuantizedAssets[len(preparedQuantizedAssets)-1].Ref.PartID)
	}
	stageStarted = time.Now()
	var canonicalVectorRef *ColumnAssetRef
	if canonicalVectorAsset != nil {
		canonicalVectorRef = &canonicalVectorAsset.Ref
	}
	preparedSearchPack, err := writeColumnHNSWSearchPackAssetWithStableAuthorityAndCanonicalVectors(assetRootDir, cfg, def, graph, generation, searchPackPartID, rows, authority, canonicalVectorRef)
	if err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
	}
	if typedSource != nil {
		if err := typedSource.Close(); err != nil {
			return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
		}
	}
	if err := validateColumnHNSWSearchPackPreparedAsset(assetRootDir, preparedSearchPack, graph, def); err != nil {
		return columnVectorGraphPreparedPhysicalAsset{}, columnVectorGraphManifestSnapshot{}, columnVectorIndexStateSnapshot{}, false, err
	}
	if timing != nil {
		timing.SearchPackPreparation = collectionObservedElapsedSince(stageStarted)
	}
	stageStarted = time.Now()
	state := columnVectorIndexStateSnapshotFromGraph(graph)
	state.AdjacencyLayerCount = len(stateAdjacencyAssets)
	if capture {
		state.AdjacencyLayerCount = preparedSearchPack.AdjacencyLayerCount
	}
	state.Assets = columnVectorIndexStateAdjacencyAssetsFromPrepared(stateAdjacencyAssets)
	if canonicalVectorAsset != nil {
		state.Assets = append(state.Assets, *canonicalVectorAsset)
	}
	if invNormAsset, ok := columnVectorGraphInvNormStateAssetSnapshot(preparedInvNorm); ok {
		state.Assets = append(state.Assets, invNormAsset)
	}
	state.Assets = append(state.Assets, columnVectorGraphRowRefStateAssetSnapshots(preparedRowRefs)...)
	if documentIDAsset, ok := columnVectorGraphDocumentIDStateAssetSnapshot(preparedDocumentIDs); ok {
		state.Assets = append(state.Assets, documentIDAsset)
	}
	state.Assets = append(state.Assets, columnVectorGraphQuantizedAssetSnapshotsFromPrepared(preparedQuantizedAssets)...)
	if searchPackAsset, ok := columnHNSWSearchPackStateAssetSnapshot(preparedSearchPack); ok {
		state.Assets = append(state.Assets, searchPackAsset)
	}
	return prepared, graph, state, canonicalVectorAsset != nil, nil
}

func columnVectorGraphCanonicalNormalizedVectorStateAsset(def VectorIndexDefinition, cfg ColumnStoreConfig, manifest columnManifestSnapshot, records []columnManifestRecord, rows []columnVectorGraphAssetRow) (*columnVectorIndexStateAssetSnapshot, error) {
	if !vectorIndexUsesCosineNormalizedF32V1(def) {
		return nil, nil
	}
	if len(rows) == 0 {
		return nil, nil
	}
	if cfg.AssetManager == nil || manifest.Generation == 0 {
		return nil, errors.New("collections: canonical normalized vector asset requires physical base identity")
	}
	typedRefs, err := typedColumnPartRefsByGenerationFromManifestRecords(records, cfg.AssetManager.Namespace)
	if err != nil {
		return nil, err
	}
	typed, ok := typedRefs[manifest.Generation]
	if !ok || typed.Rows != len(rows) {
		return nil, fmt.Errorf("collections: canonical normalized vector asset rows=%d unavailable at generation=%d", len(rows), manifest.Generation)
	}
	physicalRefs, _, err := columnManifestAssetRefsFromRecordsForScan(records, manifest.Generation, cfg.AssetManager.Namespace)
	if err != nil {
		return nil, err
	}
	physicalRows, physicalParts, err := columnVectorGraphTypedColumnPhysicalRowsByGenerationFromRefs(physicalRefs)
	if err != nil {
		return nil, err
	}
	rowPart, ok := physicalParts[manifest.Generation]
	if !ok || physicalRows[manifest.Generation] != len(rows) {
		return nil, errors.New("collections: canonical normalized vector asset requires one graph-order physical row part")
	}
	for ordinal := range rows {
		ref := rows[ordinal].BaseRowRef
		if ref.Generation != manifest.Generation || ref.PartID != rowPart || ref.RowIndex != ordinal || ref.AppliedCommandLSN != manifest.AppliedCommandLSN {
			return nil, fmt.Errorf("collections: canonical normalized vector asset row[%d] ref=(generation=%d part=%d row=%d lsn=%d) want=(generation=%d part=%d row=%d lsn=%d)", ordinal, ref.Generation, ref.PartID, ref.RowIndex, ref.AppliedCommandLSN, manifest.Generation, rowPart, ordinal, manifest.AppliedCommandLSN)
		}
		if err := validateCosineNormalizedF32V1Canonical(rows[ordinal].Vector, def.Dimensions); err != nil {
			return nil, fmt.Errorf("collections: canonical normalized vector asset row[%d]: %w", ordinal, err)
		}
	}
	return &columnVectorIndexStateAssetSnapshot{
		Role:             columnVectorIndexStateAssetRoleNormalizedVectors,
		AssetID:          columnVectorIndexStateNormalizedVectorsAssetID,
		LogicalType:      columnVectorIndexStateLogicalTypeFloat32Vector,
		PhysicalEncoding: columnVectorIndexStateEncodingRawFloat32Vector,
		RowCount:         len(rows),
		SourceSchemaHash: cfg.SchemaHash,
		Ref:              typed.Ref,
		AssetBytes:       typed.Ref.Length,
	}, nil
}

func columnVectorGraphManifestRecordsWithAppliedCommandLSN(manifest columnManifestSnapshot, records []columnManifestRecord, cfg ColumnStoreConfig, activeVectorIndexes []VectorIndexDefinition, appliedCommandLSN uint64) ([]columnManifestRecord, error) {
	active, err := activeColumnManifestRecordsForScan(records, manifest.Generation)
	if err != nil {
		return nil, err
	}
	out := make([]columnManifestRecord, 0, len(active))
	activePartCount := uint64(0)
	for _, record := range active {
		if bytes.HasPrefix(record.key, columnManifestPartRecordPrefixBytes) {
			partGeneration, err := columnManifestPartGenerationFromRecordKeyForScan(record.key)
			if err != nil {
				return nil, err
			}
			if partGeneration == manifest.Generation {
				activePartCount++
			}
		}
	}
	header := encodeColumnVectorGraphRebuildHeaderRecord(manifest, cfg, appliedCommandLSN, activePartCount)
	replacedHeader := false
	for _, record := range active {
		if bytes.Equal(record.key, columnManifestHeaderRecordKeyBytes) {
			out = append(out, columnManifestRecord{key: bytes.Clone(record.key), value: header})
			replacedHeader = true
			continue
		}
		if bytes.HasPrefix(record.key, columnManifestVectorGraphRecordPrefixBytes) &&
			!retainColumnManifestVectorGraphRecordForWrite(record.key, true, activeVectorIndexes) {
			continue
		}
		if bytes.HasPrefix(record.key, columnVectorIndexStateRecordPrefixBytes) &&
			!retainColumnVectorIndexStateRecordForWrite(record.key, true, activeVectorIndexes) {
			continue
		}
		out = append(out, columnManifestRecord{key: bytes.Clone(record.key), value: bytes.Clone(record.value)})
	}
	if !replacedHeader {
		return nil, errors.New("collections: column_graph rebuild missing column manifest header")
	}
	sortColumnManifestRecords(out)
	return out, nil
}

func encodeColumnVectorGraphRebuildHeaderRecord(manifest columnManifestSnapshot, cfg ColumnStoreConfig, appliedCommandLSN, activePartCount uint64) []byte {
	var b bytes.Buffer
	writeManifestUint32(&b, columnManifestHeaderMagic)
	writeManifestUint16(&b, columnManifestRecordVersion)
	writeManifestString(&b, manifest.Collection)
	writeManifestString(&b, string(manifest.Operation))
	writeManifestUint64(&b, manifest.Generation)
	writeManifestUint64(&b, appliedCommandLSN)
	writeManifestUint64(&b, cfg.SchemaHash)
	writeManifestUint64(&b, uint64(manifest.RowCount))
	writeManifestUint64(&b, uint64(manifest.CommandBytes))
	writeManifestUint64(&b, uint64(manifest.RowRemainderBytes))
	writeManifestUint64(&b, uint64(manifest.ColumnPayloadBytes))
	writeManifestUint64(&b, activePartCount)
	return b.Bytes()
}

func initialColumnVectorGraphBaseManifestForRebuild(collection string, cfg ColumnStoreConfig, appliedCommandLSN uint64) (columnManifestSnapshot, []columnManifestRecord, error) {
	encoded, err := encodeColumnManifestForWrite(ColumnPublishManifestEncodeInput{
		Collection:        collection,
		ColumnStore:       cfg,
		Operation:         ColumnPublishOperationInsert,
		AppliedCommandLSN: appliedCommandLSN,
		Prepared: ColumnPublishPreparedAssets{
			RowCount: 0,
		},
	})
	if err != nil {
		return columnManifestSnapshot{}, nil, err
	}
	manifest, err := decodeColumnManifestSnapshotForScan(encoded.Records)
	if err != nil {
		return columnManifestSnapshot{}, nil, err
	}
	return manifest, encoded.Records, nil
}

func replaceColumnVectorGraphManifestRecord(records []columnManifestRecord, generation uint64, replacement columnManifestRecord) ([]columnManifestRecord, error) {
	active, err := activeColumnManifestRecordsForScan(records, generation)
	if err != nil {
		return nil, err
	}
	out := make([]columnManifestRecord, 0, len(active)+1)
	replaced := false
	for _, record := range active {
		if bytes.Equal(record.key, replacement.key) {
			out = append(out, columnManifestRecord{key: bytes.Clone(replacement.key), value: bytes.Clone(replacement.value)})
			replaced = true
			continue
		}
		out = append(out, columnManifestRecord{key: bytes.Clone(record.key), value: bytes.Clone(record.value)})
	}
	if !replaced {
		out = append(out, columnManifestRecord{key: bytes.Clone(replacement.key), value: bytes.Clone(replacement.value)})
	}
	sortColumnManifestRecords(out)
	return out, nil
}

func nextColumnVectorGraphPartID(records []columnManifestRecord, namespace string) uint64 {
	next := uint64(1)
	for _, record := range records {
		if bytes.HasPrefix(record.key, columnManifestPartRecordPrefixBytes) {
			_, partID, err := columnManifestPartKeyFromRecordKeyForScan(record.key)
			if err != nil {
				continue
			}
			next = nextColumnVectorGraphPartIDAfter(next, partID)
			continue
		}
		if bytes.HasPrefix(record.key, columnManifestVectorGraphRecordPrefixBytes) {
			graph, err := decodeColumnVectorGraphManifestRecord(record.value)
			if err != nil {
				continue
			}
			if graph.AssetRef.Namespace == namespace {
				next = nextColumnVectorGraphPartIDAfter(next, graph.AssetRef.PartID)
			}
			continue
		}
		if bytes.HasPrefix(record.key, columnVectorIndexStateRecordPrefixBytes) {
			state, err := decodeColumnVectorIndexStateRecord(record.value)
			if err != nil {
				continue
			}
			for _, asset := range state.Assets {
				if asset.Ref.Namespace == namespace {
					next = nextColumnVectorGraphPartIDAfter(next, asset.Ref.PartID)
				}
			}
		}
	}
	return next
}

func nextColumnVectorGraphPartIDAfter(next, observed uint64) uint64 {
	if observed < next || observed == ^uint64(0) {
		return next
	}
	return observed + 1
}

func columnGraphRebuildUpdatedMeta(base CollectionMeta, identity ColumnManifestIdentity, appliedCommandLSN uint64) (CollectionMeta, error) {
	updated := copyCollectionMeta(base)
	if updated.Options.ColumnStore == nil || !updated.Options.ColumnStore.Enabled {
		return CollectionMeta{}, errColumnPublishPlanRequiresEnabledColumnStore
	}
	cfg := updated.Options.ColumnStore.copy()
	active := identity
	recovery := identity
	cfg.ActiveManifest = &active
	cfg.RecoveryAuthoritativeManifest = &recovery
	cfg.RecoveryAuthoritativeAppliedCommandLSN = appliedCommandLSN
	updated.Options.ColumnStore = &cfg
	return normalizeCollectionMeta(updated)
}

type columnGraphRebuildPhysicalRootRewriteError struct {
	err error
}

func (e *columnGraphRebuildPhysicalRootRewriteError) Error() string {
	if e == nil || e.err == nil {
		return ErrConcurrentMutation.Error()
	}
	return e.err.Error()
}

func (e *columnGraphRebuildPhysicalRootRewriteError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func isRetriableColumnGraphRebuildPhysicalRootRewrite(err error) bool {
	if err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) || errors.Is(err, errColumnGraphRebuildCleanupFailed) {
		return false
	}
	var physical *columnGraphRebuildPhysicalRootRewriteError
	return errors.As(err, &physical)
}

func isColumnGraphRebuildPhysicalRootRewriteCandidate(meta CollectionMeta, err error) bool {
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
		return false
	}
	return isConcurrentRootModification(err)
}

// columnGraphRebuildAuthorityRootNames returns all collection authority roots
// that column_graph rebuild depends on or may alias into typedGraphBase.
// Text-index roots are excluded because column_graph rebuild never reads,
// writes, or aliases them, and physical value-log/leaf rewrites can update
// text-v2 root page IDs without any logical document or schema mutation.
func columnGraphRebuildAuthorityRootNames(meta CollectionMeta) []string {
	all := collectionRootNames(meta)
	if len(meta.TextIndexes) == 0 {
		return all
	}
	excluded := make(map[string]struct{}, len(meta.TextIndexes)*7)
	for _, idx := range meta.TextIndexes {
		for _, rootName := range collectionTextRootNamesForDefinition(meta.Name, idx) {
			excluded[rootName] = struct{}{}
		}
	}
	out := make([]string, 0, len(all))
	for _, rootName := range all {
		if _, skip := excluded[rootName]; skip {
			continue
		}
		out = append(out, rootName)
	}
	return out
}

func (c *Collection) rememberColumnGraphRebuildPublishedCatalog(baseCatalog *collectionCatalog, updatedMeta CollectionMeta, baseCommitSeq, baseSystemRoot, preflightCommitSeq, preflightSystemRoot, newSystemRoot uint64, rootNames []string, rootIDs []uint64, captured *typedGraphBaseAlias) {
	if preflightCommitSeq == baseCommitSeq && preflightSystemRoot == baseSystemRoot {
		nextCatalog := cloneCatalogWithRootUpdates(baseCatalog, updatedMeta, rootNames, rootIDs)
		if captured != nil {
			nextCatalog.typedGraphBase = captured
		}
		c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
		c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
		return
	}
	if newSystemRoot == 0 || c == nil || c.db == nil {
		return
	}
	postSnap := c.db.AcquireSnapshot()
	if postSnap == nil {
		return
	}
	defer func() { _ = postSnap.Close() }()
	if snapshotSystemRoot(postSnap) != newSystemRoot {
		return
	}
	freshCatalog, err := loadCollectionCatalog(postSnap, updatedMeta.Name)
	if err != nil || freshCatalog == nil {
		return
	}
	c.rememberCatalog(postSnap, freshCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, freshCatalog)
}

type unpublishedRebuildOwnedSegmentTarget struct {
	assetPath      string
	segmentDir     string
	fileName       string
	parentIdentity rootpublication.StableIdentity
	childIdentity  rootpublication.StableIdentity
	expectedSize   int64
}

// collectUnpublishedRebuildOwnedSegmentTargets snapshots exact parent and child
// physical identities for freshly created O_EXCL segments owned exclusively by
// prepared, before prepared.stableResources is released. Shared or ambiguous
// segments are omitted so cleanup never truncates or unlinks shared storage.
func collectUnpublishedRebuildOwnedSegmentTargets(rootDir string, prepared *ColumnPublishPreparedAssets) []unpublishedRebuildOwnedSegmentTarget {
	if prepared == nil || len(prepared.ownedSegmentFileIDs) == 0 || prepared.stableResources == nil || len(prepared.Assets) == 0 {
		return nil
	}
	return collectUnpublishedRebuildOwnedSegmentTargetsForAssets(rootDir, prepared.Assets, prepared.ownedSegmentFileIDs, prepared.stableResources)
}

// collectUnpublishedRebuildStableResourceTargets snapshots exact parent and
// child physical identities for freshly created O_EXCL segments recorded in
// resources (such as vector-graph rebuild prepared / graphPrepared segments),
// before resources is transferred or released.
func collectUnpublishedRebuildStableResourceTargets(rootDir string, resources *rootpublication.StableResourceSet) []unpublishedRebuildOwnedSegmentTarget {
	if resources == nil {
		return nil
	}
	assets, err := extractStableColumnAssetCleanupAssets(resources)
	if err != nil || len(assets) == 0 {
		return nil
	}
	return collectUnpublishedRebuildOwnedSegmentTargetsForAssets(rootDir, assets, nil, resources)
}

func collectUnpublishedRebuildOwnedSegmentTargetsForAssets(
	rootDir string,
	assets []ColumnPreparedAsset,
	ownedFileIDs map[uint32]struct{},
	resources *rootpublication.StableResourceSet,
) []unpublishedRebuildOwnedSegmentTarget {
	if resources == nil || len(assets) == 0 {
		return nil
	}
	type segmentSpan struct {
		ref       ColumnAssetRef
		minOffset int64
		maxEnd    int64
	}
	type segmentKey struct {
		namespace string
		fileID    uint32
	}
	spans := make(map[segmentKey]*segmentSpan, len(assets))
	for _, asset := range assets {
		ref := asset.Ref
		if ref.Namespace == "" || ref.FileID == 0 || ref.Offset < 0 || ref.Length <= 0 || ref.Offset > math.MaxInt64-ref.Length {
			continue
		}
		if ownedFileIDs != nil {
			if _, owned := ownedFileIDs[ref.FileID]; !owned {
				continue
			}
		}
		key := segmentKey{namespace: ref.Namespace, fileID: ref.FileID}
		span := spans[key]
		if span == nil {
			spans[key] = &segmentSpan{ref: ref, minOffset: ref.Offset, maxEnd: ref.Offset + ref.Length}
			continue
		}
		if ref.Offset < span.minOffset {
			span.minOffset = ref.Offset
		}
		if end := ref.Offset + ref.Length; end > span.maxEnd {
			span.maxEnd = end
		}
	}
	if len(spans) == 0 {
		return nil
	}
	diagnostics, err := resources.AcquirePhysicalDiagnostics()
	if err != nil || diagnostics == nil {
		return nil
	}
	defer diagnostics.Close()
	type identityMatch struct {
		parentIdentity rootpublication.StableIdentity
		childIdentity  rootpublication.StableIdentity
		fileName       string
		conflict       bool
	}
	matched := make(map[segmentKey]*identityMatch, len(spans))
	for _, desc := range diagnostics.Physical() {
		if desc.Generation == 0 || desc.Generation > uint64(^uint32(0)) {
			continue
		}
		key := segmentKey{namespace: desc.LogicalLane(), fileID: uint32(desc.Generation)}
		span := spans[key]
		if span == nil || span.minOffset != 0 || span.maxEnd <= 0 {
			continue
		}
		ns, ok := desc.Namespace()
		wantName := columnAssetSegmentFileName(key.fileID)
		if !ok || ns.Operation != rootpublication.NamespaceCreate || ns.NewName != wantName {
			if existing := matched[key]; existing != nil {
				existing.conflict = true
			} else {
				matched[key] = &identityMatch{conflict: true}
			}
			continue
		}
		childID := desc.Identity()
		existing := matched[key]
		if existing == nil {
			matched[key] = &identityMatch{
				parentIdentity: ns.ParentIdentity,
				childIdentity:  childID,
				fileName:       ns.NewName,
			}
			continue
		}
		if !rootpublication.SamePhysicalIdentity(existing.parentIdentity, ns.ParentIdentity) ||
			!rootpublication.SamePhysicalIdentity(existing.childIdentity, childID) ||
			existing.fileName != ns.NewName {
			existing.conflict = true
		}
	}
	targets := make([]unpublishedRebuildOwnedSegmentTarget, 0, len(matched))
	for key, m := range matched {
		if m == nil || m.conflict {
			continue
		}
		span := spans[key]
		assetPath, err := columnAssetSegmentPath(rootDir, span.ref)
		if err != nil {
			continue
		}
		targets = append(targets, unpublishedRebuildOwnedSegmentTarget{
			assetPath:      assetPath,
			segmentDir:     filepath.Dir(assetPath),
			fileName:       m.fileName,
			parentIdentity: m.parentIdentity,
			childIdentity:  m.childIdentity,
			expectedSize:   span.maxEnd,
		})
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].assetPath < targets[j].assetPath })
	return targets
}

// deleteUnpublishedRebuildOwnedSegments removes unpublished owned segments
// using exact parent/child StableIdentity verification, IdentityPinRegistry
// deletion leases, and parent-handle unlink/sync strictly outside rawPublish.
func (c *Collection) deleteUnpublishedRebuildOwnedSegments(targets []unpublishedRebuildOwnedSegmentTarget) error {
	if c == nil || c.db == nil || len(targets) == 0 {
		return nil
	}
	if !rootpublication.StableRelativeNamespaceSupported() {
		return nil
	}
	registry := c.db.StableResourceIdentityPinRegistry()
	if registry == nil {
		return nil
	}
	var cleanupErrs []error
	for _, target := range targets {
		if err := deleteUnpublishedRebuildOwnedSegment(registry, target); err != nil {
			cleanupErrs = append(cleanupErrs, err)
		}
	}
	if err := errors.Join(cleanupErrs...); err != nil {
		return fmt.Errorf("%w: %w", errColumnGraphRebuildCleanupFailed, err)
	}
	return nil
}

func deleteUnpublishedRebuildOwnedSegment(registry *rootpublication.IdentityPinRegistry, target unpublishedRebuildOwnedSegmentTarget) error {
	lock := columnAssetSegmentWriteLock(target.assetPath)
	lock.Lock()
	defer lock.Unlock()

	parent, err := os.Open(target.segmentDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = parent.Close() }()

	parentIdentity, err := rootpublication.StableIdentityFromFile(parent)
	if err != nil {
		return err
	}
	if !rootpublication.SamePhysicalIdentity(parentIdentity, target.parentIdentity) {
		return nil
	}

	resource, err := rootpublication.OpenStableChildFile(parent, target.fileName, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	resourceClosed := false
	closeResource := func() error {
		if resourceClosed {
			return nil
		}
		resourceClosed = true
		return resource.Close()
	}
	defer func() { _ = closeResource() }()

	childIdentity, err := rootpublication.StableIdentityFromFile(resource)
	if err != nil {
		return err
	}
	if !rootpublication.SamePhysicalIdentity(childIdentity, target.childIdentity) {
		return nil
	}

	deleteNamespace := filepath.ToSlash(filepath.Join(filepath.Clean(target.segmentDir), target.fileName))
	lease, err := registry.BeginDeleteAt(childIdentity, deleteNamespace)
	if err != nil {
		if errors.Is(err, rootpublication.ErrResourceConflict) {
			return nil
		}
		return err
	}
	abort := true
	defer func() {
		if abort {
			lease.Abort()
		}
	}()

	info, err := resource.Stat()
	if err != nil {
		return err
	}
	if info.Size() != target.expectedSize {
		return nil
	}
	if err := rootpublication.ValidateStableChildLink(parent, resource, target.fileName); err != nil {
		return nil
	}
	if err := rootpublication.RemoveStableChildFile(parent, target.fileName); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	clearColumnAssetSegmentDirSyncKnown(target.assetPath)
	forgetErr := registry.ForgetStableNamespaceLink(parent, resource, target.fileName)
	closeErr := closeResource()
	syncErr := parent.Sync()
	abort = false
	lease.Commit()
	return errors.Join(forgetErr, closeErr, syncErr)
}

func (c *Collection) validateColumnGraphRebuildSource(catalog *collectionCatalog, expectedCommitSeq, expectedSystemRoot uint64) error {
	if c.db.Pager() != catalog.pager {
		return fmt.Errorf("%w: concurrent index generation replacement detected", ErrConcurrentMutation)
	}
	// The mutation lock is write-domain scoped: another manager can publish
	// while construction reads its pinned source. Check all column/document/
	// scalar authority roots (excluding text-index roots), tolerating unrelated
	// commits, under the publisher lock before WAL append.
	names := columnGraphRebuildAuthorityRootNames(catalog.meta)
	rootIDs := make(map[string]uint64, len(names))
	for _, name := range names {
		rootIDs[name] = catalog.rootID(name) // Missing optional roots are exactly zero.
	}
	if err := c.validateRootDescriptorSystemDeltaForMeta(catalog.meta, expectedCommitSeq, expectedSystemRoot, names, rootIDs); err != nil {
		if isColumnGraphRebuildPhysicalRootRewriteCandidate(catalog.meta, err) {
			return &columnGraphRebuildPhysicalRootRewriteError{err: err}
		}
		return err
	}
	commit, system := dbCommitSeqAndSystemRoot(c.db)
	if commit == expectedCommitSeq && system == expectedSystemRoot {
		return nil
	}
	current := c.db.AcquireSnapshot()
	if current == nil {
		return backenddb.ErrClosed
	}
	defer current.Close()
	base, err := loadTypedGraphBaseAlias(current, catalog.meta)
	if err != nil {
		return err
	}
	expected := catalog.typedGraphBase
	if (base == nil) != (expected == nil) {
		return ErrConcurrentMutation
	}
	if base != nil {
		if !sameCollectionMeta(base.meta, expected.meta) || len(base.roots) != len(expected.roots) {
			return ErrConcurrentMutation
		}
		for name, root := range expected.roots {
			if base.roots[name] != root {
				err := errConcurrentRootModification(catalog.meta.Name, name)
				if catalog.meta.Options.ColumnStore != nil && catalog.meta.Options.ColumnStore.Enabled {
					return &columnGraphRebuildPhysicalRootRewriteError{err: err}
				}
				return err
			}
		}
	}
	return nil
}

func (c *Collection) buildColumnGraphRebuildSystemDeltaIterator(baseMeta, updatedMeta CollectionMeta, expectedCommitSeq, expectedSystemRoot uint64, rootNames []string, baseRootIDs map[string]uint64, rootIDs []uint64, captured *typedGraphBaseAlias) (iterator.UnsafeIterator, error) {
	if len(rootIDs) != len(rootNames) {
		return nil, unexpectedOrderedRootCountError(baseMeta.Name, len(rootNames), len(rootIDs))
	}
	if err := c.validateRootDescriptorSystemDeltaForMeta(baseMeta, expectedCommitSeq, expectedSystemRoot, rootNames, baseRootIDs); err != nil {
		return nil, err
	}
	encodedMeta, err := encodeNormalizedCollectionMeta(updatedMeta)
	if err != nil {
		return nil, err
	}
	updates := make(map[string][]byte, len(rootNames)+1)
	updates[systemCollectionMetaKey(baseMeta.Name)] = encodedMeta
	for i, rootName := range rootNames {
		if rootIDs[i] == 0 {
			return nil, fmt.Errorf("collections: ordered root publish returned zero root for %q", rootName)
		}
		updates[systemCollectionRootKey(rootName)] = encodeRootID(rootIDs[i])
	}
	if err := addTypedGraphBaseCaptureUpdates(updates, captured); err != nil {
		return nil, err
	}
	return buildSystemDeltaIterator(updates)
}
