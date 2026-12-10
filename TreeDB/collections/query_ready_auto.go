package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"sync"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

var queryReadyAutoCaches sync.Map // map[*Collection]*queryReadyAutoCacheState

type queryReadySharedAsset struct {
	mu       sync.Mutex
	refs     int
	prepared *queryReadyPreparedGeneration
}

func newQueryReadySharedAsset(prepared *queryReadyPreparedGeneration) *queryReadySharedAsset {
	return &queryReadySharedAsset{refs: 1, prepared: prepared}
}

func (a *queryReadySharedAsset) retain() {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.refs++
	a.mu.Unlock()
}

func (a *queryReadySharedAsset) release() error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	if a.refs <= 0 {
		a.mu.Unlock()
		return nil
	}
	a.refs--
	var prepared *queryReadyPreparedGeneration
	if a.refs == 0 {
		prepared = a.prepared
		a.prepared = nil
	}
	a.mu.Unlock()
	if prepared != nil {
		return prepared.Abort()
	}
	return nil
}

type queryReadyAutoPartRange struct {
	ref         ColumnAssetRef
	rows        int
	primaryBase int64
}

type queryReadyAutoCacheState struct {
	mu sync.Mutex

	detached          bool
	valid             bool
	identity          ColumnStoreCacheIdentity
	baseIdentity      ColumnStoreCacheIdentity
	baseGen           uint64
	baseAsset         *queryReadySharedAsset
	baseFile          QueryReadyColumnGenerationFile
	baseDescriptor    typedcolumn.QueryReadyGenerationFile
	baseParts         []queryReadyAutoPartRange
	baseNextPrimaryID int64

	deltas           []*queryReadySharedAsset
	deltaFiles       []QueryReadyColumnGenerationFile
	deltaDescriptors []typedcolumn.QueryReadyGenerationFile
	deltaPartCount   int
	lastDeltaGen     uint64
	nextPrimaryID    int64
	mutationDeltas   bool

	files    QueryReadyColumnGenerationFiles
	stats    QueryReadyColumnPreparationStats
	lifetime *queryReadyColumnPreparedLifetime

	lastRollupChecked         bool
	lastRollupCheckedIdentity ColumnManifestIdentity
}

func queryReadyAutoStateFor(c *Collection) *queryReadyAutoCacheState {
	if existing, ok := queryReadyAutoCaches.Load(c); ok {
		return existing.(*queryReadyAutoCacheState)
	}
	created := &queryReadyAutoCacheState{}
	actual, _ := queryReadyAutoCaches.LoadOrStore(c, created)
	return actual.(*queryReadyAutoCacheState)
}

func queryReadyAutoHasEntryForTest(c *Collection) bool {
	if c == nil {
		return false
	}
	_, ok := queryReadyAutoCaches.Load(c)
	return ok
}

// CloseQueryReadyColumnGenerationCache retires any collection-managed
// query-ready base/delta assets cached by EnsureQueryReadyColumnGeneration.
func (c *Collection) CloseQueryReadyColumnGenerationCache() error {
	return c.closeQueryReadyAutoCache()
}

func (c *Collection) closeQueryReadyAutoCache() error {
	if c == nil {
		return nil
	}
	raw, ok := queryReadyAutoCaches.LoadAndDelete(c)
	if !ok {
		return nil
	}
	state := raw.(*queryReadyAutoCacheState)
	state.mu.Lock()
	oldLifetime := state.lifetime
	oldBase := state.baseAsset
	oldDeltas := state.deltas
	state.detached = true
	state.valid = false
	state.identity = ColumnStoreCacheIdentity{}
	state.baseIdentity = ColumnStoreCacheIdentity{}
	state.baseGen = 0
	state.baseAsset = nil
	state.baseFile = QueryReadyColumnGenerationFile{}
	state.baseDescriptor = typedcolumn.QueryReadyGenerationFile{}
	state.baseParts = nil
	state.baseNextPrimaryID = 0
	state.deltas = nil
	state.deltaFiles = nil
	state.deltaDescriptors = nil
	state.deltaPartCount = 0
	state.lastDeltaGen = 0
	state.nextPrimaryID = 0
	state.mutationDeltas = false
	state.files = QueryReadyColumnGenerationFiles{}
	state.stats = QueryReadyColumnPreparationStats{}
	state.lifetime = nil
	state.lastRollupChecked = false
	state.lastRollupCheckedIdentity = ColumnManifestIdentity{}
	state.mu.Unlock()

	var closeErr error
	if oldLifetime != nil {
		closeErr = errors.Join(closeErr, oldLifetime.retireOwner())
	}
	if oldBase != nil {
		closeErr = errors.Join(closeErr, oldBase.release())
	}
	for _, delta := range oldDeltas {
		closeErr = errors.Join(closeErr, delta.release())
	}
	return closeErr
}

func (c *Collection) maybeAutoConsolidateColumnAggregateMetadata(ctx context.Context) {
	if c == nil || c.db == nil || c.db.CheckStorageMaintenanceReady() != nil {
		return
	}
	meta := c.currentMeta()
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || len(cfg.AggregateMetadata) == 0 || cfg.PhysicalMutationParts != 0 || cfg.ActiveManifest == nil || cfg.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return
	}
	curIdentity := *cfg.ActiveManifest
	state := queryReadyAutoStateFor(c)
	state.mu.Lock()
	alreadyChecked := !state.detached && state.lastRollupChecked && state.lastRollupCheckedIdentity == curIdentity
	state.mu.Unlock()
	if alreadyChecked {
		return
	}
	if _, err := c.ConsolidateColumnAggregateMetadata(ctx); err != nil {
		return
	}
	postMeta := c.currentMeta()
	if postMeta.Options.ColumnStore != nil && postMeta.Options.ColumnStore.ActiveManifest != nil {
		postIdentity := *postMeta.Options.ColumnStore.ActiveManifest
		state = queryReadyAutoStateFor(c)
		state.mu.Lock()
		if !state.detached {
			state.lastRollupChecked = true
			state.lastRollupCheckedIdentity = postIdentity
		}
		state.mu.Unlock()
	}
}

// EnsureQueryReadyColumnGeneration prepares or incrementally updates a
// collection-managed query-ready generation (QRBG base plus optional QRDG
// deltas) for the current recovery-authoritative snapshot. Returned files stay
// valid across concurrent runners; the collection reclaims superseded assets
// automatically and releases all leases on CollectionManager.Close.
func (c *Collection) EnsureQueryReadyColumnGeneration(ctx context.Context, opts QueryReadyColumnPreparationOptions) (QueryReadyColumnGenerationFiles, QueryReadyColumnPreparationStats, error) {
	files, _, stats, _, err := c.ensureQueryReadyColumnGeneration(ctx, opts, false)
	return files, stats, err
}

func (c *Collection) ensurePinnedQueryReadyFiles(ctx context.Context, opts QueryReadyColumnPreparationOptions) (QueryReadyColumnGenerationFiles, ColumnStoreCacheIdentity, QueryReadyColumnPreparationStats, func() error, error) {
	return c.ensureQueryReadyColumnGeneration(ctx, opts, true)
}

func (c *Collection) ensureQueryReadyColumnGeneration(ctx context.Context, opts QueryReadyColumnPreparationOptions, pin bool) (QueryReadyColumnGenerationFiles, ColumnStoreCacheIdentity, QueryReadyColumnPreparationStats, func() error, error) {
	started := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
	}
	if c == nil {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, errCollectionNil
	}
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, fmt.Errorf("%w: query-ready generation file open requires read-only mmap support", ErrColumnQueryPlanUnsupported)
	}
	if err := c.flushBufferedWrites(); err != nil {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
	}
	c.maybeAutoConsolidateColumnAggregateMetadata(ctx)
	autoWorkers := opts.MaxWorkers <= 0
	if opts.MaxInFlightBytes == 0 {
		opts.MaxInFlightBytes = defaultQueryReadyColumnPreparationInFlightBytes
	}
	if autoWorkers {
		opts.MaxWorkers = defaultQueryReadyColumnPreparationWorkerCount(opts.MaxInFlightBytes)
	}
	coordinator, err := newQueryReadyBuildCoordinator(c, queryReadyBuildLimits{MaxWorkers: opts.MaxWorkers, MaxInFlightBytes: opts.MaxInFlightBytes})
	if err != nil {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
	}
	preparationBudget := opts.MaxInFlightBytes / int64(opts.MaxWorkers)

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
	}
	identity, ok := columnStoreCacheIdentity(view.Catalog, view.SystemRoot, view.CommitSeq)
	if !ok {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, fmt.Errorf("%w: query-ready auto preparation has no snapshot identity", ErrColumnQueryPlanUnsupported)
	}
	key, ok := collectionQueryReadyGenerationOpenKey(identity)
	if !ok {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, fmt.Errorf("%w: query-ready auto preparation has incomplete snapshot identity", ErrColumnQueryPlanUnsupported)
	}
	refs := append([]columnManifestAssetRefForScan(nil), view.TypedColumnPartRefs...)
	if len(refs) == 0 {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, fmt.Errorf("%w: query-ready auto preparation requires typed-column parts", ErrColumnQueryPlanUnsupported)
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].Ref.Generation != refs[j].Ref.Generation {
			return refs[i].Ref.Generation < refs[j].Ref.Generation
		}
		return refs[i].Ref.PartID < refs[j].Ref.PartID
	})

	var state *queryReadyAutoCacheState
	for {
		state = queryReadyAutoStateFor(c)
		state.mu.Lock()
		if !state.detached {
			break
		}
		state.mu.Unlock()
	}
	defer state.mu.Unlock()

	pinFilesLocked := func(files QueryReadyColumnGenerationFiles) (func() error, error) {
		if !pin || files.lifetime == nil {
			return nil, nil
		}
		if err := files.lifetime.acquire(); err != nil {
			return nil, err
		}
		return files.lifetime.release, nil
	}

	if state.valid && state.identity == identity {
		files := cloneQueryReadyAutoFiles(state.files)
		releaseFn, pinErr := pinFilesLocked(files)
		if pinErr != nil {
			return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, pinErr
		}
		return files, identity, state.stats, releaseFn, nil
	}

	defaults := typedcolumn.DefaultQueryReadyDeltaBoundPolicy()
	maxDeltaGens := defaults.MaxVisibleGenerations - 1
	if maxDeltaGens < 0 {
		maxDeltaGens = 0
	}

	baseReusable := state.valid && state.baseAsset != nil &&
		state.baseIdentity.Collection == identity.Collection &&
		state.baseIdentity.SchemaHash == identity.SchemaHash &&
		state.baseIdentity.ManifestRootName == identity.ManifestRootName &&
		state.baseGen < identity.ManifestGeneration &&
		queryReadyAutoRefsMatchPrefix(refs, state.baseParts)

	// Path 1: Insert-only incremental post-base InsertBatch delta append.
	if view.MutationParts == 0 && baseReusable && !state.mutationDeltas {
		afterGen := state.lastDeltaGen
		if afterGen == 0 {
			afterGen = state.baseGen
		}
		if afterGen < identity.ManifestGeneration {
			var newRefs []columnManifestAssetRefForScan
			for _, ref := range refs {
				if ref.Ref.Generation > afterGen {
					newRefs = append(newRefs, ref)
				}
			}
			groups := groupQueryReadyAutoRefsByGeneration(newRefs)
			if len(groups) > 0 &&
				groups[len(groups)-1].generation == identity.ManifestGeneration &&
				len(state.deltas)+len(groups) <= maxDeltaGens &&
				state.deltaPartCount+len(newRefs) <= defaults.MaxAccumulatedDeltaParts {
				newAssets, newFiles, newDescs, nextPrimaryID, deltaStats, deltaErr := buildQueryReadyAutoDeltaChain(
					ctx, coordinator, view.ColumnAssetRootDir, key.Identity.SchemaHash, groups, state.nextPrimaryID, nil, preparationBudget,
				)
				if deltaErr == nil {
					allDeltas := append(append([]*queryReadySharedAsset(nil), state.deltas...), newAssets...)
					allDeltaFiles := append(append([]QueryReadyColumnGenerationFile(nil), state.deltaFiles...), newFiles...)
					allDeltaDescs := append(append([]typedcolumn.QueryReadyGenerationFile(nil), state.deltaDescriptors...), newDescs...)
					deltaStats.TotalTime = time.Since(started)
					files, err := c.installQueryReadyAutoSnapshotLocked(
						state, identity, key, state.baseIdentity, state.baseGen, state.baseAsset, state.baseFile, state.baseDescriptor, state.baseParts, state.baseNextPrimaryID,
						allDeltas, allDeltaFiles, allDeltaDescs, state.deltaPartCount+len(newRefs), identity.ManifestGeneration, nextPrimaryID, false, deltaStats,
					)
					if err == nil {
						releaseFn, pinErr := pinFilesLocked(files)
						if pinErr != nil {
							return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, pinErr
						}
						return files, identity, state.stats, releaseFn, nil
					}
					for _, asset := range newAssets {
						_ = asset.release()
					}
				}
			}
		}
	}

	// Path 2: Mutable incremental update/delete over reusable cached base.
	if view.MutationParts > 0 && baseReusable {
		tailRefs := refs[len(state.baseParts):]
		groups := groupQueryReadyAutoRefsByGeneration(tailRefs)
		if len(groups) == 0 || groups[len(groups)-1].generation < identity.ManifestGeneration {
			groups = append(groups, queryReadyAutoGenGroup{generation: identity.ManifestGeneration})
		}
		if len(groups) <= maxDeltaGens && len(tailRefs) <= defaults.MaxAccumulatedDeltaParts {
			tailRanges, nextPrimaryID := assignQueryReadyAutoPartRanges(tailRefs, state.baseNextPrimaryID)
			tombstones, resolveErr := resolveQueryReadyAutoTombstones(view, state.baseParts, tailRanges, identity.ManifestGeneration)
			if resolveErr == nil {
				newAssets, newFiles, newDescs, _, deltaStats, deltaErr := buildQueryReadyAutoDeltaChain(
					ctx, coordinator, view.ColumnAssetRootDir, key.Identity.SchemaHash, groups, state.baseNextPrimaryID, tombstones, preparationBudget,
				)
				if deltaErr == nil {
					deltaStats.TotalTime = time.Since(started)
					files, err := c.installQueryReadyAutoSnapshotLocked(
						state, identity, key, state.baseIdentity, state.baseGen, state.baseAsset, state.baseFile, state.baseDescriptor, state.baseParts, state.baseNextPrimaryID,
						newAssets, newFiles, newDescs, len(tailRefs), identity.ManifestGeneration, nextPrimaryID, true, deltaStats,
					)
					if err == nil {
						releaseFn, pinErr := pinFilesLocked(files)
						if pinErr != nil {
							return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, pinErr
						}
						return files, identity, state.stats, releaseFn, nil
					}
					for _, asset := range newAssets {
						_ = asset.release()
					}
				}
			}
		}
	}

	// Path 3a: Fresh insert-only parallel QRBG base build.
	if view.MutationParts == 0 {
		for _, source := range refs {
			if source.Role != ColumnManifestPartRoleBase || (source.Reason != "" && source.Reason != ColumnPublishOperationInsert) {
				return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, fmt.Errorf("%w: query-ready auto preparation requires insert-only base parts when mutation count is zero", ErrColumnQueryPlanUnsupported)
			}
		}
		prepared, stats, primaryBases, err := c.prepareQueryReadyBaseAssetFromRefsWithAutoRetry(ctx, coordinator, view.ColumnAssetRootDir, key.Identity, refs, opts, preparationBudget, autoWorkers)
		if err != nil {
			return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
		}
		baseAsset := newQueryReadySharedAsset(prepared)
		baseDesc, baseFile, err := queryReadyAutoDescriptorAndFile(prepared, QueryReadyColumnGenerationBase)
		if err != nil {
			_ = baseAsset.release()
			return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
		}
		baseParts, nextPrimaryID := buildQueryReadyAutoPartRangesFromBases(refs, primaryBases)
		applyQueryReadyBuildStats(&stats, prepared.Stats)
		stats.TotalTime = time.Since(started)
		files, err := c.installQueryReadyAutoSnapshotLocked(
			state, identity, key, identity, identity.ManifestGeneration, baseAsset, baseFile, baseDesc, baseParts, nextPrimaryID,
			nil, nil, nil, 0, 0, nextPrimaryID, false, stats,
		)
		if err != nil {
			_ = baseAsset.release()
			return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
		}
		releaseFn, pinErr := pinFilesLocked(files)
		if pinErr != nil {
			return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, pinErr
		}
		return files, identity, state.stats, releaseFn, nil
	}

	// Path 3b: Fresh mutable build (e.g. after DB reopen or delta bound exceeded):
	// 1 QRBG base over parts with Generation < ManifestGeneration + 1 QRDG delta at ManifestGeneration.
	var baseRefs, deltaRefs []columnManifestAssetRefForScan
	for _, ref := range refs {
		if ref.Ref.Generation < identity.ManifestGeneration {
			baseRefs = append(baseRefs, ref)
		} else if ref.Ref.Generation == identity.ManifestGeneration {
			deltaRefs = append(deltaRefs, ref)
		}
	}
	if len(baseRefs) == 0 || len(deltaRefs) > defaults.MaxAccumulatedDeltaParts || maxDeltaGens < 1 {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, fmt.Errorf("%w: mutable collection shape cannot be mapped to bounded QRBG+QRDG", ErrColumnQueryPlanUnsupported)
	}
	baseGen := baseRefs[len(baseRefs)-1].Ref.Generation
	baseIdentity := typedcolumn.QueryReadyBaseIdentity{Generation: baseGen, SchemaHash: key.Identity.SchemaHash}
	preparedBase, stats, primaryBases, err := c.prepareQueryReadyBaseAssetFromRefsWithAutoRetry(ctx, coordinator, view.ColumnAssetRootDir, baseIdentity, baseRefs, opts, preparationBudget, autoWorkers)
	if err != nil {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
	}
	baseAsset := newQueryReadySharedAsset(preparedBase)
	baseDesc, baseFile, err := queryReadyAutoDescriptorAndFile(preparedBase, QueryReadyColumnGenerationBase)
	if err != nil {
		_ = baseAsset.release()
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
	}
	baseParts, baseNextPrimaryID := buildQueryReadyAutoPartRangesFromBases(baseRefs, primaryBases)
	deltaRanges, nextPrimaryID := assignQueryReadyAutoPartRanges(deltaRefs, baseNextPrimaryID)
	tombstones, err := resolveQueryReadyAutoTombstones(view, baseParts, deltaRanges, identity.ManifestGeneration)
	if err != nil {
		_ = baseAsset.release()
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}
	groups := []queryReadyAutoGenGroup{{generation: identity.ManifestGeneration, refs: deltaRefs}}
	deltaAssets, deltaFiles, deltaDescs, _, deltaStats, err := buildQueryReadyAutoDeltaChain(
		ctx, coordinator, view.ColumnAssetRootDir, key.Identity.SchemaHash, groups, baseNextPrimaryID, tombstones, preparationBudget,
	)
	if err != nil {
		_ = baseAsset.release()
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
	}
	applyQueryReadyBuildStats(&stats, preparedBase.Stats)
	stats.SourceParts += deltaStats.SourceParts
	stats.SourceRows += deltaStats.SourceRows
	stats.SourceBytes += deltaStats.SourceBytes
	stats.SourceReadTime += deltaStats.SourceReadTime
	stats.SourceDecodeTime += deltaStats.SourceDecodeTime
	stats.Rows += deltaStats.Rows
	stats.InputBytes += deltaStats.InputBytes
	stats.OutputBytes += deltaStats.OutputBytes
	stats.AssetsProduced += deltaStats.AssetsProduced
	stats.PartsProduced += deltaStats.PartsProduced
	stats.BuildTime += deltaStats.BuildTime
	stats.TotalTime = time.Since(started)
	files, err := c.installQueryReadyAutoSnapshotLocked(
		state, identity, key, identity, baseGen, baseAsset, baseFile, baseDesc, baseParts, baseNextPrimaryID,
		deltaAssets, deltaFiles, deltaDescs, len(deltaRefs), identity.ManifestGeneration, nextPrimaryID, true, stats,
	)
	if err != nil {
		_ = baseAsset.release()
		for _, da := range deltaAssets {
			_ = da.release()
		}
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, err
	}
	releaseFn, pinErr := pinFilesLocked(files)
	if pinErr != nil {
		return QueryReadyColumnGenerationFiles{}, ColumnStoreCacheIdentity{}, QueryReadyColumnPreparationStats{}, nil, pinErr
	}
	return files, identity, state.stats, releaseFn, nil
}

func (c *Collection) installQueryReadyAutoSnapshotLocked(
	state *queryReadyAutoCacheState,
	identity ColumnStoreCacheIdentity,
	key typedcolumn.QueryReadyGenerationOpenKey,
	baseIdentity ColumnStoreCacheIdentity,
	baseGen uint64,
	baseAsset *queryReadySharedAsset,
	baseFile QueryReadyColumnGenerationFile,
	baseDesc typedcolumn.QueryReadyGenerationFile,
	baseParts []queryReadyAutoPartRange,
	baseNextPrimaryID int64,
	deltas []*queryReadySharedAsset,
	deltaFiles []QueryReadyColumnGenerationFile,
	deltaDescs []typedcolumn.QueryReadyGenerationFile,
	deltaPartCount int,
	lastDeltaGen uint64,
	nextPrimaryID int64,
	mutationDeltas bool,
	stats QueryReadyColumnPreparationStats,
) (QueryReadyColumnGenerationFiles, error) {
	selectedFiles := typedcolumn.QueryReadyGenerationOpenFiles{
		Key:                key,
		Base:               baseDesc,
		Deltas:             append([]typedcolumn.QueryReadyGenerationFile(nil), deltaDescs...),
		SnapshotGeneration: key.Identity.Generation,
		Bound:              typedcolumn.DefaultQueryReadyDeltaBoundPolicy(),
	}
	openStarted := time.Now()
	openLease, err := c.openCollectionQueryReadyGenerationForIdentity(identity, selectedFiles)
	stats.GenerationOpenTime = time.Since(openStarted)
	if err != nil {
		return QueryReadyColumnGenerationFiles{}, err
	}
	if err := openLease.Close(); err != nil {
		retireErr := c.retireCollectionQueryReadyGenerationCache(identity, selectedFiles)
		return QueryReadyColumnGenerationFiles{}, errors.Join(err, retireErr)
	}
	openStats := c.collectionQueryReadyGenerationCacheSnapshot().Open
	stats.OpenPartsDecoded = openStats.PartsDecoded
	stats.OpenDictionaryBytesDecoded = openStats.PayloadBytesDecoded
	stats.OpenDomainsConstructed = openStats.DomainsConstructed

	// Retain assets for the snapshot lifetime (separate from the cache state references).
	snapshotAssets := make([]*queryReadySharedAsset, 0, 1+len(deltas))
	baseAsset.retain()
	snapshotAssets = append(snapshotAssets, baseAsset)
	for _, da := range deltas {
		da.retain()
		snapshotAssets = append(snapshotAssets, da)
	}
	newLifetime := &queryReadyColumnPreparedLifetime{
		collection: c,
		identity:   identity,
		files:      selectedFiles,
		refs:       1,
		onFinalRelease: func() error {
			var relErr error
			for _, asset := range snapshotAssets {
				relErr = errors.Join(relErr, asset.release())
			}
			return relErr
		},
	}

	// Retain assets for the cache state itself if they are reused from the old state.
	reusingBase := state.baseAsset == baseAsset
	if reusingBase {
		baseAsset.retain()
	}
	oldDeltaSet := make(map[*queryReadySharedAsset]struct{}, len(state.deltas))
	for _, oldD := range state.deltas {
		oldDeltaSet[oldD] = struct{}{}
	}
	for _, newD := range deltas {
		if _, reused := oldDeltaSet[newD]; reused {
			newD.retain()
		}
	}

	oldLifetime := state.lifetime
	oldBase := state.baseAsset
	oldDeltas := state.deltas

	files := QueryReadyColumnGenerationFiles{
		Base:     baseFile,
		Deltas:   append([]QueryReadyColumnGenerationFile(nil), deltaFiles...),
		lifetime: newLifetime,
	}

	state.valid = true
	state.identity = identity
	state.baseIdentity = baseIdentity
	state.baseGen = baseGen
	state.baseAsset = baseAsset
	state.baseFile = baseFile
	state.baseDescriptor = baseDesc
	state.baseParts = baseParts
	state.baseNextPrimaryID = baseNextPrimaryID
	state.deltas = deltas
	state.deltaFiles = deltaFiles
	state.deltaDescriptors = deltaDescs
	state.deltaPartCount = deltaPartCount
	state.lastDeltaGen = lastDeltaGen
	state.nextPrimaryID = nextPrimaryID
	state.mutationDeltas = mutationDeltas
	state.files = files
	state.stats = stats
	state.lifetime = newLifetime

	// Retire previous snapshot lifetime and state-owned references.
	if oldLifetime != nil {
		_ = oldLifetime.retireOwner()
	}
	if oldBase != nil {
		_ = oldBase.release()
	}
	for _, oldD := range oldDeltas {
		_ = oldD.release()
	}
	return cloneQueryReadyAutoFiles(files), nil
}

func cloneQueryReadyAutoFiles(files QueryReadyColumnGenerationFiles) QueryReadyColumnGenerationFiles {
	out := files
	out.Deltas = append([]QueryReadyColumnGenerationFile(nil), files.Deltas...)
	return out
}

func queryReadyAutoRefsMatchPrefix(refs []columnManifestAssetRefForScan, prefix []queryReadyAutoPartRange) bool {
	if len(prefix) == 0 || len(refs) < len(prefix) {
		return false
	}
	for i, bp := range prefix {
		cur := refs[i]
		if cur.Ref.Generation != bp.ref.Generation ||
			cur.Ref.PartID != bp.ref.PartID ||
			cur.Ref.Offset != bp.ref.Offset ||
			cur.Ref.Length != bp.ref.Length ||
			cur.Rows != bp.rows {
			return false
		}
	}
	return true
}

type queryReadyAutoGenGroup struct {
	generation uint64
	refs       []columnManifestAssetRefForScan
}

func groupQueryReadyAutoRefsByGeneration(refs []columnManifestAssetRefForScan) []queryReadyAutoGenGroup {
	if len(refs) == 0 {
		return nil
	}
	var groups []queryReadyAutoGenGroup
	for _, ref := range refs {
		if len(groups) == 0 || groups[len(groups)-1].generation != ref.Ref.Generation {
			groups = append(groups, queryReadyAutoGenGroup{generation: ref.Ref.Generation, refs: []columnManifestAssetRefForScan{ref}})
		} else {
			groups[len(groups)-1].refs = append(groups[len(groups)-1].refs, ref)
		}
	}
	return groups
}

func assignQueryReadyAutoPartRanges(refs []columnManifestAssetRefForScan, startPrimaryID int64) ([]queryReadyAutoPartRange, int64) {
	ranges := make([]queryReadyAutoPartRange, len(refs))
	running := startPrimaryID
	for i, ref := range refs {
		ranges[i] = queryReadyAutoPartRange{ref: ref.Ref, rows: ref.Rows, primaryBase: running}
		running += int64(ref.Rows)
	}
	return ranges, running
}

func buildQueryReadyAutoPartRangesFromBases(refs []columnManifestAssetRefForScan, primaryBases []int64) ([]queryReadyAutoPartRange, int64) {
	ranges := make([]queryReadyAutoPartRange, len(refs))
	var running int64
	for i, ref := range refs {
		ranges[i] = queryReadyAutoPartRange{ref: ref.Ref, rows: ref.Rows, primaryBase: primaryBases[i]}
		end := primaryBases[i] + int64(ref.Rows)
		if end > running {
			running = end
		}
	}
	return ranges, running
}

func resolveQueryReadyAutoTombstones(
	view columnPhysicalScanSnapshotView,
	baseParts []queryReadyAutoPartRange,
	deltaParts []queryReadyAutoPartRange,
	tombstoneGen uint64,
) ([]typedcolumn.Tombstone, error) {
	if len(view.AssetRefs) == 0 {
		return nil, errors.New("collections: mutable query-ready resolution requires physical row assets")
	}
	readCache, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityVerify)
	if err != nil {
		return nil, err
	}
	defer readCache.close()
	resolver, err := buildTypedColumnLatestRowResolver(view, &readCache, nil)
	if err != nil {
		return nil, err
	}
	var tombstones []typedcolumn.Tombstone
	collect := func(parts []queryReadyAutoPartRange) error {
		for _, pr := range parts {
			part, ok := resolver.partForGeneration(pr.ref.Generation)
			if !ok || part.Rows != pr.rows {
				return fmt.Errorf("collections: cannot map typed-column part generation=%d rows=%d to visibility resolver", pr.ref.Generation, pr.rows)
			}
			for r := 0; r < pr.rows; r++ {
				if !part.rowVisible(r) {
					tombstones = append(tombstones, typedcolumn.Tombstone{
						PrimaryID:    pr.primaryBase + int64(r),
						GenerationID: tombstoneGen,
					})
				}
			}
		}
		return nil
	}
	if err := collect(baseParts); err != nil {
		return nil, err
	}
	if err := collect(deltaParts); err != nil {
		return nil, err
	}
	return tombstones, nil
}

func buildQueryReadyAutoDeltaChain(
	ctx context.Context,
	coordinator *queryReadyBuildCoordinator,
	assetRootDir string,
	schemaHash [32]byte,
	groups []queryReadyAutoGenGroup,
	startPrimaryID int64,
	finalTombstones []typedcolumn.Tombstone,
	preparationBudget int64,
) ([]*queryReadySharedAsset, []QueryReadyColumnGenerationFile, []typedcolumn.QueryReadyGenerationFile, int64, QueryReadyColumnPreparationStats, error) {
	assets := make([]*queryReadySharedAsset, 0, len(groups))
	files := make([]QueryReadyColumnGenerationFile, 0, len(groups))
	descs := make([]typedcolumn.QueryReadyGenerationFile, 0, len(groups))
	var stats QueryReadyColumnPreparationStats
	cleanup := func() {
		for _, a := range assets {
			_ = a.release()
		}
	}
	runningPrimaryID := startPrimaryID
	for groupIdx, group := range groups {
		parts := make([]typedcolumn.QueryReadyBasePartInput, 0, len(group.refs))
		var retainedBytes int64
		for idx, source := range group.refs {
			if source.Ref.Length <= 0 {
				cleanup()
				return nil, nil, nil, 0, stats, fmt.Errorf("collections: query-ready delta source[%d] has invalid length %d", idx, source.Ref.Length)
			}
			if preparationBudget > 0 {
				if source.Ref.Length > preparationBudget || retainedBytes > preparationBudget-source.Ref.Length {
					required := retainedBytes + source.Ref.Length
					if source.Ref.Length > math.MaxInt64-retainedBytes {
						required = math.MaxInt64
					}
					cleanup()
					return nil, nil, nil, 0, stats, &QueryReadyColumnPreparationBoundError{RequiredBytes: required, MaxBytes: preparationBudget}
				}
			}
			readStarted := time.Now()
			raw, err := readColumnPhysicalAssetFromManager(assetRootDir, source.Ref)
			stats.SourceReadTime += time.Since(readStarted)
			if err != nil {
				cleanup()
				return nil, nil, nil, 0, stats, err
			}
			decodeStarted := time.Now()
			image, err := typedcolumn.ParseColumnPartImage(raw)
			stats.SourceDecodeTime += time.Since(decodeStarted)
			if err != nil {
				cleanup()
				return nil, nil, nil, 0, stats, err
			}
			if image.PartID != source.Ref.PartID || image.Rows != source.Rows {
				cleanup()
				return nil, nil, nil, 0, stats, fmt.Errorf("collections: delta source image identity part_id=%d rows=%d want part_id=%d rows=%d", image.PartID, image.Rows, source.Ref.PartID, source.Rows)
			}
			if preparationBudget > 0 {
				partBytes := int64(len(raw))
				if partBytes > preparationBudget-retainedBytes {
					required := retainedBytes + partBytes
					if partBytes > math.MaxInt64-retainedBytes {
						required = math.MaxInt64
					}
					cleanup()
					return nil, nil, nil, 0, stats, &QueryReadyColumnPreparationBoundError{RequiredBytes: required, MaxBytes: preparationBudget}
				}
				retainedBytes += partBytes
			}
			parts = append(parts, typedcolumn.QueryReadyBasePartInput{
				SourceGeneration: group.generation,
				Image:            image,
				PrimaryIDMode:    typedcolumn.QueryReadyPrimaryIDDensePartLocal,
				PrimaryIDBase:    runningPrimaryID,
			})
			runningPrimaryID += int64(source.Rows)
			stats.SourceParts++
			stats.SourceRows += int64(source.Rows)
			stats.SourceBytes += int64(len(raw))
		}
		var tombstones []typedcolumn.Tombstone
		if groupIdx == len(groups)-1 {
			tombstones = finalTombstones
		}
		req := queryReadyBuildRequest{
			Kind:       queryReadyBuildDelta,
			Identity:   typedcolumn.QueryReadyBaseIdentity{Generation: group.generation, SchemaHash: schemaHash},
			Parts:      parts,
			Tombstones: tombstones,
		}
		prepared, err := coordinator.prepare(ctx, req)
		if err != nil {
			cleanup()
			return nil, nil, nil, 0, stats, err
		}
		asset := newQueryReadySharedAsset(prepared)
		desc, file, err := queryReadyAutoDescriptorAndFile(prepared, QueryReadyColumnGenerationDelta)
		if err != nil {
			_ = asset.release()
			cleanup()
			return nil, nil, nil, 0, stats, err
		}
		assets = append(assets, asset)
		files = append(files, file)
		descs = append(descs, desc)
		stats.Rows += prepared.Stats.Rows
		stats.InputBytes += prepared.Stats.InputBytes
		stats.OutputBytes += prepared.Stats.OutputBytes
		stats.AssetsProduced += prepared.Stats.AssetsProduced
		stats.PartsProduced += prepared.Stats.PartsProduced
		stats.BuildTime += prepared.Stats.DeltaBuildTime
	}
	return assets, files, descs, runningPrimaryID, stats, nil
}

func queryReadyAutoDescriptorAndFile(prepared *queryReadyPreparedGeneration, wantKind QueryReadyColumnGenerationKind) (typedcolumn.QueryReadyGenerationFile, QueryReadyColumnGenerationFile, error) {
	descriptor, err := prepared.OpenFileDescriptor()
	if err != nil {
		return typedcolumn.QueryReadyGenerationFile{}, QueryReadyColumnGenerationFile{}, err
	}
	if descriptor.Offset < 0 || descriptor.Length <= 0 || descriptor.Identity.Generation == 0 {
		return typedcolumn.QueryReadyGenerationFile{}, QueryReadyColumnGenerationFile{}, fmt.Errorf("collections: query-ready preparation produced invalid descriptor %+v", descriptor)
	}
	file := QueryReadyColumnGenerationFile{
		Path:       descriptor.Path,
		Offset:     descriptor.Offset,
		Length:     descriptor.Length,
		Generation: descriptor.Identity.Generation,
		Kind:       wantKind,
	}
	return descriptor, file, nil
}

func applyQueryReadyBuildStats(stats *QueryReadyColumnPreparationStats, build queryReadyBuildStats) {
	stats.Rows, stats.InputBytes, stats.OutputBytes = build.Rows, build.InputBytes, build.OutputBytes
	stats.BytesCopied, stats.BytesHashed, stats.BytesChecksummed = build.BytesCopied, build.BytesHashed, build.BytesChecksummed
	stats.ExecutionBytes, stats.ExecutionColumns = build.ExecutionBytes, build.ExecutionColumns
	stats.AssetsProduced, stats.PartsProduced = build.AssetsProduced, build.PartsProduced
	stats.ReservedInFlightBytes, stats.EstimatedPeakInFlightBytes, stats.EncodedBufferPeakBytes = build.ReservedInFlightBytes, build.EstimatedPeakInFlightBytes, build.EncodedBufferPeakBytes
	stats.WorkerLimit, stats.QueueCapacity, stats.QueueWaitTime = build.WorkerLimit, build.QueueCapacity, build.QueueWaitTime
	stats.BuildTime, stats.AssetPreparationTime = build.BaseBuildTime, build.AssetPreparationTime
	stats.ManagerRegistrationTime, stats.PublicationHandoffTime = build.ManagerRegistrationTime, build.HandoffTime
}

// RunColumnAnalyticalQuery executes an analytical physical query across any
// collection state (insert-only, post-base incremental inserts, or mutated via
// Update/Delete) without requiring callers to manage generation files.
func (c *Collection) RunColumnAnalyticalQuery(ctx context.Context, req ColumnPhysicalQueryRequest) (ColumnPhysicalQueryResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnPhysicalQueryResult{}, err
	}
	if c == nil {
		return ColumnPhysicalQueryResult{}, errCollectionNil
	}
	if c.RLSEnabled() {
		p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return ColumnPhysicalQueryResult{}, err
		}
		if !bypass {
			if req.AggregateMetadataName != "" {
				return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: aggregate metadata shortcut is disabled when RLS is enabled", ErrColumnQueryPlanUnsupported)
			}
			if policy.ReadPredicate != nil {
				return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: custom RLS ReadPredicate requires row-level evaluation", ErrColumnQueryPlanUnsupported)
			}
			tenantField := policy.EffectiveTenantField()
			hasTenantEq := false
			for _, pred := range req.Predicates {
				colPath := pred.Column
				if _, col, ok, colErr := c.typedColumnBoolPredicateCatalogColumn(pred.Column); colErr == nil && ok && col.Path != "" {
					colPath = col.Path
				}
				if colPath == tenantField && (pred.Kind == "" || pred.Kind == ColumnPhysicalQueryPredicateEqual) && pred.Value == p.TenantID {
					hasTenantEq = true
					break
				}
			}
			if !hasTenantEq {
				return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: analytical column query missing RLS tenant predicate", ErrColumnQueryPlanUnsupported)
			}
		}
	}
	if err := validateColumnPhysicalQueryRequest(req); err != nil {
		return ColumnPhysicalQueryResult{}, err
	}
	if err := c.flushBufferedWrites(); err != nil {
		return ColumnPhysicalQueryResult{}, err
	}

	meta := c.currentMeta()
	hasMutations := meta.Options.ColumnStore != nil && meta.Options.ColumnStore.PhysicalMutationParts > 0

	// Aggregate metadata fast path is valid only on insert-only state.
	if req.AggregateMetadataName != "" {
		if !hasMutations {
			if res, err := c.runColumnPhysicalQueryUnchecked(req); err == nil {
				return res, nil
			}
		}
		req.AggregateMetadataName = ""
	}

	fullPayloadAvailable := meta.Options.ColumnStore == nil || meta.Options.ColumnStore.RetainedPayload == ColumnRetainedPayloadFull

	// Primary path: auto-prepared query-ready base + bounded delta execution.
	// Pin the snapshot lifetime under state.mu so concurrent cache replacement
	// cannot retire it before RunQueryReadyColumnPhysicalQuery acquires its runner lease.
	for attempt := 0; attempt < 2; attempt++ {
		files, pinnedIdentity, _, releasePin, prepErr := c.ensurePinnedQueryReadyFiles(ctx, QueryReadyColumnPreparationOptions{})
		if prepErr != nil {
			if ctx.Err() != nil {
				return ColumnPhysicalQueryResult{}, ctx.Err()
			}
			break
		}
		var runErr error
		var res ColumnPhysicalQueryResult
		var runner *QueryReadyColumnPhysicalQueryRunner
		runner, runErr = c.prepareQueryReadyColumnPhysicalQueryForIdentity(pinnedIdentity, files, req)
		if runErr == nil {
			var execErr error
			res, execErr = runner.runUnchecked()
			runErr = errors.Join(execErr, runner.Close())
		}
		if releasePin != nil {
			_ = releasePin()
		}
		if runErr == nil {
			return res, nil
		}
		if ctx.Err() != nil {
			return ColumnPhysicalQueryResult{}, ctx.Err()
		}
		if errors.Is(runErr, ErrColumnInt64SumOverflow) {
			return ColumnPhysicalQueryResult{}, runErr
		}
		if errors.Is(runErr, ErrColumnQueryPlanUnsupported) || fullPayloadAvailable {
			break
		}
		// If the pinned lifetime was concurrently retired before runner admission,
		// retry once against the refreshed generation before falling back cleanly.
		if attempt == 0 {
			continue
		}
		break
	}

	// When an enabled column store is present (including EngineHybrid with
	// RetainedPayload=Full and default TypedStorageOwnerRowAsset columns),
	// execute via RunColumnPhysicalQuery before falling back to full-row scan
	// so row-primary sidecars get the same columnar physical execution as
	// column-shredded collections.
	if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
		res, err := c.runColumnPhysicalQueryUnchecked(req)
		if err == nil {
			return res, nil
		}
		if ctx.Err() != nil {
			return ColumnPhysicalQueryResult{}, ctx.Err()
		}
		if errors.Is(err, errColumnPhysicalNoActiveManifest) {
			if fullPayloadAvailable {
				return c.runColumnAnalyticalQueryRowFallback(ctx, req)
			}
			return ColumnPhysicalQueryResult{}, nil
		}
		if !fullPayloadAvailable || !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			return ColumnPhysicalQueryResult{}, err
		}
	}

	// Clean fallback: full-payload collections use parallel borrowed row scan +
	// RowFieldProjector; non-full collections delegate to RunColumnPhysicalQuery.
	if fullPayloadAvailable {
		return c.runColumnAnalyticalQueryRowFallback(ctx, req)
	}
	return c.RunColumnPhysicalQuery(req)
}

func (c *Collection) runColumnAnalyticalQueryRowFallback(ctx context.Context, req ColumnPhysicalQueryRequest) (ColumnPhysicalQueryResult, error) {
	started := time.Now()
	switch req.Kind {
	case ColumnPhysicalQueryGroupCount:
		if req.GroupColumn == "" {
			return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: group_count requires GroupColumn", ErrColumnQueryPlanUnsupported)
		}
	case ColumnPhysicalQueryGroupCountDistinct, ColumnPhysicalQueryGroupCountAndDistinct:
		if req.GroupColumn == "" || req.DistinctColumn == "" {
			return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: %s requires GroupColumn and DistinctColumn", ErrColumnQueryPlanUnsupported, req.Kind)
		}
	case ColumnPhysicalQueryHourCount, ColumnPhysicalQuerySumSecondOfDaySquare:
		if req.ValueColumn == "" {
			return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: %s requires ValueColumn", ErrColumnQueryPlanUnsupported, req.Kind)
		}
	case ColumnPhysicalQueryGroupHourCount, ColumnPhysicalQueryGroupMinInt64, ColumnPhysicalQueryGroupMaxInt64, ColumnPhysicalQueryGroupSumInt64, ColumnPhysicalQueryGroupInt64Span:
		if req.GroupColumn == "" || req.ValueColumn == "" {
			return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: %s requires GroupColumn and ValueColumn", ErrColumnQueryPlanUnsupported, req.Kind)
		}
	default:
		return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: unsupported analytical query kind %q", ErrColumnQueryPlanUnsupported, req.Kind)
	}
	meta := c.currentMeta()
	resolvePath := func(colName string) string {
		if meta.Options.ColumnStore != nil {
			for _, col := range meta.Options.ColumnStore.Columns {
				if col.Name == colName && col.Path != "" {
					return col.Path
				}
			}
		}
		return colName
	}

	pathIndex := make(map[string]int)
	var paths []string
	addPath := func(colName string) int {
		if colName == "" {
			return -1
		}
		p := resolvePath(colName)
		if idx, ok := pathIndex[p]; ok {
			return idx
		}
		idx := len(paths)
		pathIndex[p] = idx
		paths = append(paths, p)
		return idx
	}

	groupIdx := addPath(req.GroupColumn)
	distinctIdx := addPath(req.DistinctColumn)
	valueIdx := addPath(req.ValueColumn)
	type compiledPred struct {
		fieldIdx int
		kind     ColumnPhysicalQueryPredicateKind
		eq       string
		inSet    map[string]struct{}
	}
	preds := make([]compiledPred, len(req.Predicates))
	for i, p := range req.Predicates {
		if p.Column == "" {
			return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: predicate[%d] requires Column", ErrColumnQueryPlanUnsupported, i)
		}
		kind := columnPhysicalQueryPredicateKindOrDefault(p.Kind)
		cp := compiledPred{fieldIdx: addPath(p.Column), kind: kind, eq: p.Value}
		switch kind {
		case ColumnPhysicalQueryPredicateEqual:
			if len(p.Values) != 0 {
				return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: predicate[%d] equal uses Value", ErrColumnQueryPlanUnsupported, i)
			}
		case ColumnPhysicalQueryPredicateInList:
			if p.Value != "" || len(p.Values) == 0 || len(p.Values) > columnPhysicalQueryMaxPredicateValues {
				return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: invalid IN predicate[%d]", ErrColumnQueryPlanUnsupported, i)
			}
			cp.inSet = make(map[string]struct{}, len(p.Values))
			for _, v := range p.Values {
				cp.inSet[v] = struct{}{}
			}
		default:
			return ColumnPhysicalQueryResult{}, fmt.Errorf("%w: unsupported predicate kind %q", ErrColumnQueryPlanUnsupported, p.Kind)
		}
		preds[i] = cp
	}

	var sharedSnap *backenddb.Snapshot
	var sharedCatalog *collectionCatalog
	if c.nativeJSON == nil && c.db != nil {
		if err := c.flushBufferedWrites(); err != nil {
			return ColumnPhysicalQueryResult{}, err
		}
		sharedSnap = c.db.AcquireSnapshot()
		if sharedSnap == nil {
			return ColumnPhysicalQueryResult{}, backenddb.ErrClosed
		}
		defer func() { _ = sharedSnap.Close() }()
		var catErr error
		sharedCatalog, catErr = c.catalogForSnapshot(sharedSnap)
		if catErr != nil {
			return ColumnPhysicalQueryResult{}, catErr
		}
		if sharedCatalog == nil {
			return ColumnPhysicalQueryResult{}, errCollectionNotFound
		}
	}

	var baseProj *RowFieldProjector
	var err error
	if sharedSnap != nil {
		baseProj, err = c.newRowFieldProjectorWithSnapshot(paths, RowFieldProjectorOptions{}, sharedSnap, sharedCatalog)
	} else {
		baseProj, err = c.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
	}
	if err != nil {
		return ColumnPhysicalQueryResult{}, err
	}
	defer func() { _ = baseProj.Close() }()

	type rowFallbackWorkerAcc struct {
		rowsScanned int
		rowsMatched int
		counts      map[string]int
		distincts   map[string]map[string]struct{}
		hourCounts  [24]int
		groupHours  map[columnPhysicalQueryMetadataHourKey]int
		int64Vals   map[string]int64
		spans       map[string]columnPhysicalQuerySpan
		sumSqSecond int64
		sumSqCount  int
	}
	var accMu sync.Mutex
	var workerAccs []*rowFallbackWorkerAcc

	scanWorker := func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		proj, cloneErr := baseProj.Clone()
		if cloneErr != nil {
			return cloneErr
		}
		defer func() { _ = proj.Close() }()

		acc := &rowFallbackWorkerAcc{}
		switch req.Kind {
		case ColumnPhysicalQueryGroupCount:
			acc.counts = make(map[string]int)
		case ColumnPhysicalQueryGroupCountDistinct:
			acc.distincts = make(map[string]map[string]struct{})
		case ColumnPhysicalQueryGroupCountAndDistinct:
			acc.counts = make(map[string]int)
			acc.distincts = make(map[string]map[string]struct{})
		case ColumnPhysicalQueryGroupHourCount:
			acc.groupHours = make(map[columnPhysicalQueryMetadataHourKey]int)
		case ColumnPhysicalQueryGroupMinInt64, ColumnPhysicalQueryGroupMaxInt64, ColumnPhysicalQueryGroupSumInt64:
			acc.int64Vals = make(map[string]int64)
		case ColumnPhysicalQueryGroupInt64Span:
			acc.spans = make(map[string]columnPhysicalQuerySpan)
		}

		out := make([]ProjectedScalar, len(paths))
		for {
			rec, ok, nextErr := next()
			if nextErr != nil {
				return nextErr
			}
			if !ok {
				break
			}
			acc.rowsScanned++
			if _, extErr := proj.Extract(rec.Document, out); extErr != nil {
				return extErr
			}
			matched := true
			for _, pred := range preds {
				val, ok := projectedScalarAsString(out[pred.fieldIdx])
				if !ok {
					matched = false
					break
				}
				if pred.kind == ColumnPhysicalQueryPredicateEqual {
					if val != pred.eq {
						matched = false
						break
					}
				} else {
					if _, exists := pred.inSet[val]; !exists {
						matched = false
						break
					}
				}
			}
			if !matched {
				continue
			}
			acc.rowsMatched++

			var groupKey string
			if groupIdx >= 0 {
				g, ok := projectedScalarAsString(out[groupIdx])
				if !ok {
					continue
				}
				if req.SkipEmptyGroupKey && g == "" {
					continue
				}
				groupKey = g
			}

			switch req.Kind {
			case ColumnPhysicalQueryGroupCount:
				acc.counts[groupKey]++
			case ColumnPhysicalQueryGroupCountDistinct:
				d, ok := projectedScalarAsString(out[distinctIdx])
				if !ok {
					continue
				}
				set := acc.distincts[groupKey]
				if set == nil {
					set = make(map[string]struct{})
					acc.distincts[groupKey] = set
				}
				set[d] = struct{}{}
			case ColumnPhysicalQueryGroupCountAndDistinct:
				acc.counts[groupKey]++
				if d, ok := projectedScalarAsString(out[distinctIdx]); ok {
					set := acc.distincts[groupKey]
					if set == nil {
						set = make(map[string]struct{})
						acc.distincts[groupKey] = set
					}
					set[d] = struct{}{}
				}
			case ColumnPhysicalQueryHourCount:
				v, ok := projectedScalarAsInt64(out[valueIdx])
				if !ok {
					continue
				}
				acc.hourCounts[columnPhysicalQueryUTCHour(v)]++
			case ColumnPhysicalQueryGroupHourCount:
				v, ok := projectedScalarAsInt64(out[valueIdx])
				if !ok {
					continue
				}
				acc.groupHours[columnPhysicalQueryMetadataHourKey{group: groupKey, hour: columnPhysicalQueryUTCHour(v)}]++
			case ColumnPhysicalQueryGroupMinInt64:
				v, ok := projectedScalarAsInt64(out[valueIdx])
				if !ok {
					continue
				}
				if cur, exists := acc.int64Vals[groupKey]; !exists || v < cur {
					acc.int64Vals[groupKey] = v
				}
			case ColumnPhysicalQueryGroupMaxInt64:
				v, ok := projectedScalarAsInt64(out[valueIdx])
				if !ok {
					continue
				}
				if cur, exists := acc.int64Vals[groupKey]; !exists || v > cur {
					acc.int64Vals[groupKey] = v
				}
			case ColumnPhysicalQueryGroupSumInt64:
				v, ok := projectedScalarAsInt64(out[valueIdx])
				if !ok {
					continue
				}
				if cur, exists := acc.int64Vals[groupKey]; !exists {
					acc.int64Vals[groupKey] = v
				} else {
					next, ok := addCheckedInt64(cur, v)
					if !ok {
						return ErrColumnInt64SumOverflow
					}
					acc.int64Vals[groupKey] = next
				}
			case ColumnPhysicalQueryGroupInt64Span:
				v, ok := projectedScalarAsInt64(out[valueIdx])
				if !ok {
					continue
				}
				sp, exists := acc.spans[groupKey]
				if !exists {
					acc.spans[groupKey] = columnPhysicalQuerySpan{min: v, max: v}
				} else {
					if v < sp.min {
						sp.min = v
					}
					if v > sp.max {
						sp.max = v
					}
					acc.spans[groupKey] = sp
				}
			case ColumnPhysicalQuerySumSecondOfDaySquare:
				v, ok := projectedScalarAsInt64(out[valueIdx])
				if !ok {
					continue
				}
				acc.sumSqSecond += typedColumnInt64AggregateSecondOfDaySquareValue(v)
				acc.sumSqCount++
			}
		}

		accMu.Lock()
		workerAccs = append(workerAccs, acc)
		accMu.Unlock()
		return nil
	}
	if sharedSnap != nil {
		workers := runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
		err = c.scanBorrowedDocumentsParallelWithSnapshot(ctx, sharedSnap, sharedCatalog, workers, nil, nil, scanWorker)
	} else {
		for attempt := 0; attempt < 3; attempt++ {
			workerAccs = nil
			err = c.ScanBorrowedDocumentsParallel(ctx, ParallelRowScanOptions{}, scanWorker)
			if !errors.Is(err, errTemplateV1TemplateNotFound) || attempt == 2 {
				break
			}
			refreshed, refErr := c.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
			if refErr != nil {
				err = refErr
				break
			}
			_ = baseProj.Close()
			baseProj = refreshed
		}
	}
	if err != nil {
		return ColumnPhysicalQueryResult{}, err
	}

	var totalScanned, totalMatched int
	for _, a := range workerAccs {
		totalScanned += a.rowsScanned
		totalMatched += a.rowsMatched
	}

	var groups []ColumnPhysicalQueryGroup
	switch req.Kind {
	case ColumnPhysicalQueryGroupCount:
		merged := make(map[string]int)
		for _, a := range workerAccs {
			for k, v := range a.counts {
				merged[k] += v
			}
		}
		groups = make([]ColumnPhysicalQueryGroup, 0, len(merged))
		for k, v := range merged {
			groups = append(groups, ColumnPhysicalQueryGroup{Key: k, Count: v})
		}
		sortColumnPhysicalQueryGroupsByKey(groups)
	case ColumnPhysicalQueryGroupCountDistinct:
		merged := make(map[string]map[string]struct{})
		for _, a := range workerAccs {
			for k, set := range a.distincts {
				dst := merged[k]
				if dst == nil {
					dst = make(map[string]struct{}, len(set))
					merged[k] = dst
				}
				for dv := range set {
					dst[dv] = struct{}{}
				}
			}
		}
		groups = make([]ColumnPhysicalQueryGroup, 0, len(merged))
		for k, set := range merged {
			groups = append(groups, ColumnPhysicalQueryGroup{Key: k, Count: len(set)})
		}
		sortColumnPhysicalQueryGroupsByKey(groups)
	case ColumnPhysicalQueryGroupCountAndDistinct:
		mergedCounts := make(map[string]int)
		mergedDistincts := make(map[string]map[string]struct{})
		for _, a := range workerAccs {
			for k, v := range a.counts {
				mergedCounts[k] += v
			}
			for k, set := range a.distincts {
				dst := mergedDistincts[k]
				if dst == nil {
					dst = make(map[string]struct{}, len(set))
					mergedDistincts[k] = dst
				}
				for dv := range set {
					dst[dv] = struct{}{}
				}
			}
		}
		groups = make([]ColumnPhysicalQueryGroup, 0, len(mergedCounts))
		for k, cVal := range mergedCounts {
			groups = append(groups, ColumnPhysicalQueryGroup{Key: k, Count: cVal, DistinctCount: len(mergedDistincts[k])})
		}
		sortColumnPhysicalQueryGroupsByKey(groups)
	case ColumnPhysicalQueryHourCount:
		var merged [24]int
		for _, a := range workerAccs {
			for h := 0; h < 24; h++ {
				merged[h] += a.hourCounts[h]
			}
		}
		for h := 0; h < 24; h++ {
			if merged[h] > 0 {
				groups = append(groups, ColumnPhysicalQueryGroup{Key: columnPhysicalQueryHourKey(h), Count: merged[h]})
			}
		}
	case ColumnPhysicalQueryGroupHourCount:
		merged := make(map[columnPhysicalQueryMetadataHourKey]int)
		for _, a := range workerAccs {
			for k, v := range a.groupHours {
				merged[k] += v
			}
		}
		groups = make([]ColumnPhysicalQueryGroup, 0, len(merged))
		for k, v := range merged {
			groups = append(groups, ColumnPhysicalQueryGroup{Key: k.group, Hour: k.hour, Count: v})
		}
		sortColumnPhysicalQueryGroupsByKeyHour(groups)
	case ColumnPhysicalQueryGroupMinInt64:
		merged := make(map[string]int64)
		for _, a := range workerAccs {
			for k, v := range a.int64Vals {
				if cur, ok := merged[k]; !ok || v < cur {
					merged[k] = v
				}
			}
		}
		groups = shapeRowFallbackInt64Groups(merged, req)
	case ColumnPhysicalQueryGroupMaxInt64:
		merged := make(map[string]int64)
		for _, a := range workerAccs {
			for k, v := range a.int64Vals {
				if cur, ok := merged[k]; !ok || v > cur {
					merged[k] = v
				}
			}
		}
		groups = shapeRowFallbackInt64Groups(merged, req)
	case ColumnPhysicalQueryGroupSumInt64:
		merged := make(map[string]int64)
		for _, a := range workerAccs {
			for k, v := range a.int64Vals {
				if cur, ok := merged[k]; !ok {
					merged[k] = v
				} else {
					next, ok := addCheckedInt64(cur, v)
					if !ok {
						return ColumnPhysicalQueryResult{}, ErrColumnInt64SumOverflow
					}
					merged[k] = next
				}
			}
		}
		groups = shapeRowFallbackInt64Groups(merged, req)
	case ColumnPhysicalQueryGroupInt64Span:
		mergedSpans := make(map[string]columnPhysicalQuerySpan)
		for _, a := range workerAccs {
			for k, sp := range a.spans {
				if cur, ok := mergedSpans[k]; !ok {
					mergedSpans[k] = sp
				} else {
					if sp.min < cur.min {
						cur.min = sp.min
					}
					if sp.max > cur.max {
						cur.max = sp.max
					}
					mergedSpans[k] = cur
				}
			}
		}
		mergedVals := make(map[string]int64, len(mergedSpans))
		for k, sp := range mergedSpans {
			if uint64(sp.max)-uint64(sp.min) > math.MaxInt64 {
				return ColumnPhysicalQueryResult{}, fmt.Errorf("collections: int64 span overflow for group %q (%d..%d)", k, sp.min, sp.max)
			}
			mergedVals[k] = sp.max - sp.min
		}
		groups = shapeRowFallbackInt64Groups(mergedVals, req)
	case ColumnPhysicalQuerySumSecondOfDaySquare:
		var sum int64
		var count int
		for _, a := range workerAccs {
			sum += a.sumSqSecond
			count += a.sumSqCount
		}
		if count > 0 {
			groups = []ColumnPhysicalQueryGroup{{Key: columnPhysicalQuerySumSecondOfDaySquareKey(req.ValueColumn), Count: count, Int64: sum}}
		}
	}

	diag := ColumnPhysicalQueryDiagnostics{
		StorageSource: ColumnPhysicalQueryStorageSourceRowScan,
		RowsScanned:   totalScanned,
		RowsMatched:   totalMatched,
		ReduceRows:    totalMatched,
		ResultGroups:  len(groups),
		ScanNanos:     time.Since(started).Nanoseconds(),
	}
	return ColumnPhysicalQueryResult{Groups: groups, Diagnostics: diag}, nil
}

func shapeRowFallbackInt64Groups(merged map[string]int64, req ColumnPhysicalQueryRequest) []ColumnPhysicalQueryGroup {
	if req.TopK > 0 {
		out := make([]ColumnPhysicalQueryGroup, 0, min(req.TopK, len(merged)))
		for k, v := range merged {
			insertColumnPhysicalTopKGroup(&out, ColumnPhysicalQueryGroup{Key: k, Int64: v}, req.TopK, req.TopKOrder)
		}
		return out
	}
	groups := make([]ColumnPhysicalQueryGroup, 0, len(merged))
	for k, v := range merged {
		groups = append(groups, ColumnPhysicalQueryGroup{Key: k, Int64: v})
	}
	sortColumnPhysicalQueryGroupsByKey(groups)
	return groups
}

func projectedScalarAsString(sc ProjectedScalar) (string, bool) {
	switch sc.Kind {
	case ProjectedScalarString:
		return string(sc.Bytes), true
	case ProjectedScalarNull, ProjectedScalarMissing:
		return "", true
	default:
		return "", false
	}
}

func projectedScalarAsInt64(sc ProjectedScalar) (int64, bool) {
	switch sc.Kind {
	case ProjectedScalarInt64:
		return sc.Int64, true
	case ProjectedScalarUint64:
		if sc.Uint64 <= math.MaxInt64 {
			return int64(sc.Uint64), true
		}
		return 0, false
	case ProjectedScalarFloat64:
		f := sc.Float64
		if math.IsNaN(f) || math.IsInf(f, 0) || f < -9223372036854775808.0 || f >= 9223372036854775808.0 || math.Trunc(f) != f {
			return 0, false
		}
		return int64(f), true
	default:
		return 0, false
	}
}
