package collections

import (
	"bytes"
	"context"
	"errors"
	"strings"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

// DefaultTypedStorageCompactPartThreshold is the default live typed-storage
// base part count above which CompactStorage compacts fragmented parts.
const DefaultTypedStorageCompactPartThreshold = 16

// CompactStorageOptions controls collection-aware storage compaction.
type CompactStorageOptions = backenddb.CompactStorageOptions

// TypedStorageCompactionStats summarizes typed-storage asset debt and
// maintenance actions performed for one collection during CompactStorage.
type TypedStorageCompactionStats struct {
	Enabled bool `json:"enabled,omitempty"`

	MutationPartsBefore         int   `json:"mutation_parts_before,omitempty"`
	LivePartsBefore             int   `json:"live_parts_before,omitempty"`
	PartCompactionNeeded        bool  `json:"part_compaction_needed,omitempty"`
	RewriteEligibleSegments     int   `json:"rewrite_eligible_segments,omitempty"`
	RewriteReclaimableBytes     int64 `json:"rewrite_reclaimable_bytes,omitempty"`
	GCReclaimableSegmentsBefore int   `json:"gc_reclaimable_segments_before,omitempty"`
	GCReclaimableBytesBefore    int64 `json:"gc_reclaimable_bytes_before,omitempty"`
	ColumnAssetsTotalBytes      int64 `json:"column_assets_total_bytes,omitempty"`
	HasHiddenPinnedDebt         bool  `json:"has_hidden_pinned_debt,omitempty"`

	PartsCompacted           bool  `json:"parts_compacted,omitempty"`
	VectorIndexesRebuilt     int   `json:"vector_indexes_rebuilt,omitempty"`
	RewriteSegmentsRewritten int   `json:"rewrite_segments_rewritten,omitempty"`
	RewriteBytesCopied       int64 `json:"rewrite_bytes_copied,omitempty"`
	DurableFallbackAdvanced  bool  `json:"durable_fallback_advanced,omitempty"`
	GCSegmentsDeleted        int   `json:"gc_segments_deleted,omitempty"`
	GCBytesDeleted           int64 `json:"gc_bytes_deleted,omitempty"`

	MutationPartsAfter             int   `json:"mutation_parts_after,omitempty"`
	LivePartsAfter                 int   `json:"live_parts_after,omitempty"`
	RemainingPartCompactionDebt    bool  `json:"remaining_part_compaction_debt,omitempty"`
	RemainingRewriteSegments       int   `json:"remaining_rewrite_segments,omitempty"`
	RemainingRewriteBytes          int64 `json:"remaining_rewrite_bytes,omitempty"`
	RemainingGCSegments            int   `json:"remaining_gc_segments,omitempty"`
	RemainingGCBytes               int64 `json:"remaining_gc_bytes,omitempty"`
	RemoteImmutableSkippedSegments int   `json:"remote_immutable_skipped_segments,omitempty"`
	RemoteImmutableSkippedBytes    int64 `json:"remote_immutable_skipped_bytes,omitempty"`
}

// HasDebt reports whether this typed-storage collection still has remaining
// part-compaction, mixed-segment rewrite, or segment-reclamation debt.
func (s TypedStorageCompactionStats) HasDebt() bool {
	if !s.Enabled {
		return false
	}
	return s.RemainingPartCompactionDebt ||
		s.RemainingRewriteSegments > 0 ||
		s.RemainingRewriteBytes > 0 ||
		s.RemainingGCSegments > 0 ||
		s.RemainingGCBytes > 0
}

// CompactStorageStats summarizes collection root-overlay compaction,
// typed-storage asset maintenance, and the underlying TreeDB storage
// compaction report.
type CompactStorageStats struct {
	RootOverlays map[string]CollectionRootOverlayCompactionStats `json:"root_overlays,omitempty"`
	TypedStorage map[string]TypedStorageCompactionStats          `json:"typed_storage,omitempty"`
	Storage      backenddb.CompactStorageStats                   `json:"storage"`
}

// HasDebt reports whether collection-aware storage compaction still has
// remaining debt.
func (s CompactStorageStats) HasDebt() bool {
	if !s.Storage.RemainingDebt.Empty() {
		return true
	}
	for _, ts := range s.TypedStorage {
		if ts.HasDebt() {
			return true
		}
	}
	return false
}

// CompactStoragePlan reports collection-aware storage compaction debt without
// folding root overlays or mutating storage.
func (c *Collection) CompactStoragePlan(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	opts.DryRun = true
	return c.CompactStorage(ctx, opts)
}

// CompactStorage folds this collection's root overlays, compacts fragmented
// typed-storage parts and reclaims superseded segments, and then runs the
// recommended full TreeDB storage compaction sequence.
func (c *Collection) CompactStorage(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	var stats CompactStorageStats
	if c == nil {
		return stats, errCollectionNil
	}
	if c.db == nil {
		return stats, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.DryRun {
		tsStats, err := c.planTypedStorageCompaction(ctx)
		if err != nil {
			return stats, err
		}
		if tsStats.Enabled {
			stats.TypedStorage = map[string]TypedStorageCompactionStats{
				c.currentMeta().Name: tsStats,
			}
		}
		storage, err := c.db.CompactStoragePlan(ctx, backenddb.CompactStorageOptions(opts))
		stats.Storage = storage
		return stats, err
	}
	rootResult, err := c.compactRootOverlays(ctx)
	if err != nil {
		return stats, err
	}
	colName := c.currentMeta().Name
	stats.RootOverlays = map[string]CollectionRootOverlayCompactionStats{
		colName: rootResult.stats,
	}
	tsStats, err := c.compactTypedStorage(ctx, opts)
	if err != nil {
		return stats, err
	}
	if tsStats.Enabled {
		stats.TypedStorage = map[string]TypedStorageCompactionStats{
			colName: tsStats,
		}
	}
	needCheckpoint := rootResult.systemRootID != 0 ||
		(!tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0))
	if needCheckpoint {
		if err := c.db.Checkpoint(); err != nil {
			return stats, err
		}
	}
	storage, err := c.db.CompactStorage(ctx, backenddb.CompactStorageOptions(opts))
	if err != nil {
		return stats, err
	}
	stats.Storage = storage
	return stats, nil
}

// CompactStoragePlan reports collection-manager storage compaction debt without
// folding root overlays or mutating storage.
func (m *CollectionManager) CompactStoragePlan(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	opts.DryRun = true
	return m.CompactStorage(ctx, opts)
}

// CompactStorage folds root overlays and compacts typed-storage assets for all
// known collections, and then runs the recommended full TreeDB storage
// compaction sequence.
func (m *CollectionManager) CompactStorage(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	var stats CompactStorageStats
	if m == nil {
		return stats, errCollectionManagerNil
	}
	if m.db == nil {
		return stats, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.DryRun {
		metas, err := m.ListCollections()
		if err != nil {
			return stats, err
		}
		for _, meta := range metas {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
				continue
			}
			collection, err := m.OpenCollection(meta.Name)
			if err != nil {
				return stats, err
			}
			tsStats, err := collection.planTypedStorageCompaction(ctx)
			if err != nil {
				return stats, err
			}
			if tsStats.Enabled {
				if stats.TypedStorage == nil {
					stats.TypedStorage = make(map[string]TypedStorageCompactionStats)
				}
				stats.TypedStorage[meta.Name] = tsStats
			}
		}
		storage, err := m.db.CompactStoragePlan(ctx, backenddb.CompactStorageOptions(opts))
		stats.Storage = storage
		return stats, err
	}
	metas, err := m.ListCollections()
	if err != nil {
		return stats, err
	}
	stats.RootOverlays = make(map[string]CollectionRootOverlayCompactionStats, len(metas))
	rootResults := make([]collectionRootOverlayCompactionResult, 0, len(metas))
	typedStorageMutatedWithoutCheckpoint := false
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		collection, err := m.OpenCollection(meta.Name)
		if err != nil {
			return stats, err
		}
		rootResult, err := collection.compactRootOverlays(ctx)
		if err != nil {
			return stats, err
		}
		stats.RootOverlays[meta.Name] = rootResult.stats
		rootResults = append(rootResults, rootResult)
		if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
			tsStats, err := collection.compactTypedStorage(ctx, opts)
			if err != nil {
				return stats, err
			}
			if tsStats.Enabled {
				if stats.TypedStorage == nil {
					stats.TypedStorage = make(map[string]TypedStorageCompactionStats)
				}
				stats.TypedStorage[meta.Name] = tsStats
				if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
					typedStorageMutatedWithoutCheckpoint = true
				}
			}
		}
	}
	if err := checkpointCollectionCompactStorageFoldedRoots(m.db, rootResults...); err != nil {
		return stats, err
	}
	if typedStorageMutatedWithoutCheckpoint {
		if err := m.db.Checkpoint(); err != nil {
			return stats, err
		}
	}
	storage, err := m.db.CompactStorage(ctx, backenddb.CompactStorageOptions(opts))
	if err != nil {
		return stats, err
	}
	stats.Storage = storage
	return stats, nil
}

type typedStorageManifestSummary struct {
	enabled                bool
	hasActiveManifest      bool
	hasCapturedGraphBase   bool
	staleEmptyCapturedBase bool
	mutationParts          int
	liveParts              int
	liveRows               int
	partCompactionNeeded   bool
}

func (c *Collection) inspectTypedStorageManifestSummary(ctx context.Context) (typedStorageManifestSummary, error) {
	if err := ctx.Err(); err != nil {
		return typedStorageManifestSummary{}, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return typedStorageManifestSummary{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return typedStorageManifestSummary{}, err
	}
	if catalog == nil {
		return typedStorageManifestSummary{}, errCollectionNotFound
	}
	cfg := catalog.meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled {
		return typedStorageManifestSummary{enabled: false}, nil
	}
	if cfg.ActiveManifest == nil || cfg.RecoveryAuthoritativeManifest == nil || cfg.AssetManager == nil {
		return typedStorageManifestSummary{enabled: true, hasActiveManifest: false}, nil
	}
	rootName := collectionColumnManifestRootName(catalog.meta.Name)
	if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
		rootName = cfg.ManifestRoot.Name
	}
	baseRoot := catalog.rootID(rootName)
	if baseRoot == 0 {
		return typedStorageManifestSummary{enabled: true, hasActiveManifest: false}, nil
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, baseRoot)
	if err != nil {
		return typedStorageManifestSummary{}, err
	}
	manifest, err := decodeColumnManifestSnapshotForScan(records)
	if err != nil {
		return typedStorageManifestSummary{}, err
	}

	mutationParts := 0
	if cfg.PhysicalMutationParts > uint64(maxCollectionInt) {
		mutationParts = maxCollectionInt
	} else {
		mutationParts = int(cfg.PhysicalMutationParts)
	}
	livePartGens := make(map[uint64]struct{})
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return typedStorageManifestSummary{}, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			if mutationParts == 0 {
				mutationParts++
			}
			continue
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage {
			livePartGens[part.AssetRef.Generation] = struct{}{}
		}
	}

	liveParts := len(livePartGens)
	partCompactionNeeded := mutationParts > 0
	if !partCompactionNeeded && liveParts > DefaultTypedStorageCompactPartThreshold {
		windows, hasMut, err := planInsertOnlyCompactionMergeWindows(records, 0, false)
		if err != nil {
			return typedStorageManifestSummary{}, err
		}
		partCompactionNeeded = hasMut || len(windows) > 0
	}

	var capturedBaseGen uint64
	if catalog.typedGraphBase != nil {
		if baseCfg := catalog.typedGraphBase.meta.Options.ColumnStore; baseCfg != nil && baseCfg.ActiveManifest != nil {
			capturedBaseGen = baseCfg.ActiveManifest.Generation
		}
	}
	staleEmptyCapturedBase := manifest.RowCount == 0 && capturedBaseGen != 0 && capturedBaseGen != cfg.ActiveManifest.Generation

	return typedStorageManifestSummary{
		enabled:                true,
		hasActiveManifest:      true,
		hasCapturedGraphBase:   catalog.typedGraphBase != nil,
		staleEmptyCapturedBase: staleEmptyCapturedBase,
		mutationParts:          mutationParts,
		liveParts:              liveParts,
		liveRows:               manifest.RowCount,
		partCompactionNeeded:   partCompactionNeeded,
	}, nil
}

func (c *Collection) planTypedStorageCompaction(ctx context.Context) (TypedStorageCompactionStats, error) {
	summary, err := c.inspectTypedStorageManifestSummary(ctx)
	if err != nil || !summary.enabled {
		return TypedStorageCompactionStats{Enabled: summary.enabled}, err
	}
	stats := TypedStorageCompactionStats{
		Enabled:                     true,
		MutationPartsBefore:         summary.mutationParts,
		LivePartsBefore:             summary.liveParts,
		PartCompactionNeeded:        summary.partCompactionNeeded,
		MutationPartsAfter:          summary.mutationParts,
		LivePartsAfter:              summary.liveParts,
		RemainingPartCompactionDebt: summary.partCompactionNeeded,
	}
	if !summary.hasActiveManifest {
		return stats, nil
	}

	gcDry, err := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		return stats, err
	}
	stats.GCReclaimableSegmentsBefore = gcDry.SegmentsEligible
	stats.GCReclaimableBytesBefore = gcDry.BytesEligible
	stats.ColumnAssetsTotalBytes = gcDry.Plan.Segments.BytesTotal
	stats.HasHiddenPinnedDebt = gcDry.Plan.Sources.PinnedRefs > 0 ||
		gcDry.Plan.Sources.MappedResourcePins > 0 ||
		gcDry.Plan.Sources.PreparedRefs > 0 ||
		gcDry.Plan.Sources.PreparedQueryRefs > 0 ||
		gcDry.Plan.MappedResources.ActiveHandles > 0
	stats.RemainingGCSegments = gcDry.SegmentsEligible
	stats.RemainingGCBytes = gcDry.BytesEligible
	stats.RemoteImmutableSkippedSegments = gcDry.RemoteImmutableSkippedSegments
	stats.RemoteImmutableSkippedBytes = gcDry.RemoteImmutableSkippedBytes

	allowEvacuateUnknown := summary.liveRows > 0 && c.nativeJSON == nil && ordinaryColumnStableAuthorityEnabled()
	evacuateUnknown := allowEvacuateUnknown && !gcDry.Plan.Complete && gcDry.Plan.Segments.Unknown > 0
	if (gcDry.Plan.Complete && gcDry.Plan.Segments.Mixed > 0) || evacuateUnknown {
		rwDry, err := c.columnAssetRewriteWithOptions(ctx, columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{DryRun: true},
			evacuateUnknownSegments:   allowEvacuateUnknown,
		})
		if err != nil {
			return stats, err
		}
		stats.RewriteEligibleSegments = rwDry.SegmentsEligible
		stats.RewriteReclaimableBytes = rwDry.BytesReclaimable
		stats.RemainingRewriteSegments = rwDry.SegmentsEligible
		stats.RemainingRewriteBytes = rwDry.BytesReclaimable
	}
	if !stats.RemainingPartCompactionDebt && summary.staleEmptyCapturedBase {
		stats.RemainingPartCompactionDebt = true
	}
	return stats, nil
}

func (c *Collection) builtColumnGraphVectorIndexNames(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, errCollectionNotFound
	}
	cfg := catalog.meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.ActiveManifest == nil {
		return nil, nil
	}
	rootName := collectionColumnManifestRootName(catalog.meta.Name)
	if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
		rootName = cfg.ManifestRoot.Name
	}
	baseRoot := catalog.rootID(rootName)
	if baseRoot == 0 {
		return nil, nil
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, baseRoot)
	if err != nil {
		return nil, err
	}
	var built []string
	for _, def := range catalog.meta.VectorIndexes {
		if def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		if _, ok := findColumnVectorGraphManifestRecord(records, def.Name); ok {
			built = append(built, def.Name)
		}
	}
	return built, nil
}

func (c *Collection) runColumnAssetGCWithStaleRetry(ctx context.Context, opts ColumnAssetGCOptions) (ColumnAssetGCStats, error) {
	const maxAttempts = 3
	var lastStats ColumnAssetGCStats
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return lastStats, err
		}
		lastStats, lastErr = c.ColumnAssetGC(ctx, opts)
		if lastErr == nil {
			return lastStats, nil
		}
		if lastStats.SegmentsDeleted > 0 || (!errors.Is(lastErr, ErrColumnAssetGCPlanStale) && !errors.Is(lastErr, backenddb.ErrRecoverableRootSetStale)) {
			return lastStats, lastErr
		}
	}
	return lastStats, lastErr
}

func (c *Collection) compactTypedStorage(ctx context.Context, opts CompactStorageOptions) (TypedStorageCompactionStats, error) {
	if err := c.flushBufferedWrites(); err != nil {
		return TypedStorageCompactionStats{}, err
	}
	summary, err := c.inspectTypedStorageManifestSummary(ctx)
	if err != nil || !summary.enabled {
		return TypedStorageCompactionStats{Enabled: summary.enabled}, err
	}
	before, err := c.planTypedStorageCompaction(ctx)
	if err != nil {
		return before, err
	}
	if !summary.hasActiveManifest {
		return before, nil
	}

	stats := before
	stats.RemainingPartCompactionDebt = false
	stats.RemainingRewriteSegments = 0
	stats.RemainingRewriteBytes = 0
	stats.RemainingGCSegments = 0
	stats.RemainingGCBytes = 0

	var allSuperseded []ColumnAssetRef
	var loadedVectorIndexes []string

	if stats.PartCompactionNeeded {
		loadedVectorIndexes, err = c.builtColumnGraphVectorIndexNames(ctx)
		if err != nil {
			return stats, err
		}
		compactStats, err := c.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
		})
		if err != nil {
			return stats, err
		}
		stats.PartsCompacted = compactStats.Compacted
		allSuperseded = append(allSuperseded, compactStats.SupersededRefs...)
	}

	// Release stale prepared search handles so superseded graph mmaps cannot
	// pin old segments during mixed-segment rewrite or GC.
	c.closeCollectionAndSiblingVectorIndexPreparedSearchCaches()

	// Evacuate live refs out of mixed or unknown-prefix segments before
	// rebuilding vector indexes so BaseManifestChecksum and base-part
	// FileID/Offset are final when TCMG/TVIS are generated. Using streaming
	// ColumnAssetRewrite keeps memory O(max single asset) instead of
	// materializing all live rows of the collection into RAM.
	gcDry, err := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		DryRun:        true,
		CandidateRefs: allSuperseded,
	})
	if err != nil {
		return stats, err
	}
	allowEvacuateUnknown := summary.liveRows > 0 && c.nativeJSON == nil && ordinaryColumnStableAuthorityEnabled()
	evacuateUnknown := allowEvacuateUnknown && !gcDry.Plan.Complete && gcDry.Plan.Segments.Unknown > 0
	if (gcDry.Plan.Complete && gcDry.Plan.Segments.Mixed > 0) || evacuateUnknown {
		rwDry, err := c.columnAssetRewriteWithOptions(ctx, columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{
				DryRun:        true,
				CandidateRefs: allSuperseded,
			},
			evacuateUnknownSegments: allowEvacuateUnknown,
		})
		if err != nil {
			return stats, err
		}
		if rwDry.SegmentsEligible > 0 {
			if !stats.PartCompactionNeeded {
				loadedVectorIndexes, err = c.builtColumnGraphVectorIndexNames(ctx)
				if err != nil {
					return stats, err
				}
			}
			rwStats, err := c.columnAssetRewriteWithOptions(ctx, columnAssetRewriteOptions{
				ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{
					CandidateRefs: allSuperseded,
				},
				evacuateUnknownSegments: allowEvacuateUnknown,
			})
			if err != nil {
				return stats, err
			}
			stats.RewriteSegmentsRewritten = rwStats.SegmentsRewritten
			stats.RewriteBytesCopied = rwStats.BytesCopied
			allSuperseded = append(allSuperseded, rwStats.SupersededRefs...)
			c.invalidateTypedGraphPublication()
			c.closeCollectionAndSiblingVectorIndexPreparedSearchCaches()
		}
	}

	// Serving continuity & captured-base retirement: if any declared
	// column_graph vector index was built prior to compaction/rewrite (or has
	// admitted typed graph serving, or holds a durable typedGraphBase alias
	// pinning deleted rows' assets), rebuild it against the final compacted and
	// rewritten manifest so CompactStorage never leaves live vector search
	// offline, typed serving inconsistent, or stale captured bases pinned.
	servingPolicy := c.typedGraphServingPolicy()
	if servingPolicy != nil && (stats.PartsCompacted || stats.RewriteSegmentsRewritten > 0) {
		hasServingIdx := false
		for _, idxName := range loadedVectorIndexes {
			if idxName == servingPolicy.index {
				hasServingIdx = true
				break
			}
		}
		if !hasServingIdx {
			loadedVectorIndexes = append(loadedVectorIndexes, servingPolicy.index)
		}
	}
	postSummary, err := c.inspectTypedStorageManifestSummary(ctx)
	if err != nil {
		return stats, err
	}
	// If a durable typedGraphBase alias still pins an older generation for an
	// empty collection (e.g. direct typed-storage compaction followed by
	// CompactStorage, or compaction of a non-admitted typed collection down to
	// zero rows), ensure its declared column_graph index is included so
	// rebuilding replaces the old captured base with an empty 0-row base at the
	// current manifest generation and unpins old .tca segments.
	staleEmptyCapturedBase := postSummary.staleEmptyCapturedBase
	if staleEmptyCapturedBase && len(loadedVectorIndexes) == 0 {
		for _, def := range c.currentMeta().VectorIndexes {
			if def.Strategy == VectorIndexStrategyColumnGraph {
				loadedVectorIndexes = append(loadedVectorIndexes, def.Name)
			}
		}
	}
	if len(loadedVectorIndexes) > 0 && (stats.PartsCompacted || stats.RewriteSegmentsRewritten > 0 || staleEmptyCapturedBase) {
		for _, idxName := range loadedVectorIndexes {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			isAdmittedServing := servingPolicy != nil && idxName == servingPolicy.index
			if postSummary.liveRows == 0 && !isAdmittedServing && !staleEmptyCapturedBase {
				continue
			}
			if !stats.PartsCompacted && !isAdmittedServing && !staleEmptyCapturedBase {
				st, stErr := c.VectorIndexStatus(idxName)
				if stErr == nil && st.Loaded && !st.RebuildNeeded {
					continue
				}
			}
			if isAdmittedServing {
				// Admitted typed serving requires rebuilding the durable graph
				// (including the supported empty 0-row graph when all rows were
				// deleted) and re-admitting the serving publication against the
				// new catalog/typedGraphBase.
				if _, err := c.rebuildVectorIndexWithCommandWALIntent(idxName, nil); err != nil {
					return stats, err
				}
				c.invalidateOnlineVectorStates()
				if err := c.EnsureColumnGraphServing(ctx, servingPolicy.index, servingPolicy.options); err != nil {
					return stats, err
				}
				c.retireTypedGraphCapturedBaseKeepers(servingPolicy.index)
			} else {
				// Rebuilding when liveRows > 0 preserves serving continuity;
				// rebuilding when liveRows == 0 with hasCapturedGraphBase
				// atomically replaces the old durable typedGraphBase alias with
				// an empty 0-row base (zero .tca refs) so ColumnAssetGC can
				// reclaim the deleted rows' column and graph assets.
				if _, err := c.RebuildVectorIndex(idxName); err != nil {
					return stats, err
				}
			}
			stats.VectorIndexesRebuilt++
		}
		if servingPolicy == nil {
			c.closeCollectionAndSiblingVectorIndexPreparedSearchCaches()
		}
	}

	needsGC := stats.PartsCompacted || stats.RewriteSegmentsRewritten > 0 || stats.VectorIndexesRebuilt > 0 || gcDry.SegmentsEligible > 0 || gcDry.Plan.Segments.Unknown > 0
	if needsGC && (rootpublication.StableRelativeNamespaceSupported() || opts.Mode == backenddb.CompactStorageExhaustive) {
		if err := c.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			return stats, err
		}
		stats.DurableFallbackAdvanced = true
		gcOpts := ColumnAssetGCOptions{CandidateRefs: allSuperseded}
		gcDry, err = c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			DryRun:        true,
			CandidateRefs: allSuperseded,
		})
		if err != nil {
			return stats, err
		}
		if !gcDry.Plan.Complete && len(allSuperseded) > 0 &&
			gcDry.Plan.Sources.PinnedRefs == 0 &&
			!c.columnAssetReachabilityOlderSnapshotPinned(gcDry.Plan.PlanCommitSeq) {
			// After durable fallback advances and no older snapshot predates
			// the compacted manifest, unreferenced whole segments (including
			// evacuated shared segments with untracked dead prefixes) are
			// reclaimable without injecting partial CandidateRefs ranges.
			gcOpts = ColumnAssetGCOptions{}
			gcDry, err = c.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
			if err != nil {
				return stats, err
			}
		}
		if gcDry.SegmentsEligible > 0 {
			gcStats, err := c.runColumnAssetGCWithStaleRetry(ctx, gcOpts)
			if err != nil {
				return stats, err
			}
			stats.GCSegmentsDeleted = gcStats.SegmentsDeleted
			stats.GCBytesDeleted = gcStats.BytesDeleted
		}
	}

	after, err := c.planTypedStorageCompaction(ctx)
	if err != nil {
		return stats, err
	}
	stats.MutationPartsAfter = after.MutationPartsBefore
	stats.LivePartsAfter = after.LivePartsBefore
	stats.RemainingPartCompactionDebt = after.PartCompactionNeeded
	stats.RemainingRewriteSegments = after.RewriteEligibleSegments
	stats.RemainingRewriteBytes = after.RewriteReclaimableBytes
	stats.RemainingGCSegments = after.GCReclaimableSegmentsBefore
	stats.RemainingGCBytes = after.GCReclaimableBytesBefore
	stats.RemoteImmutableSkippedSegments = after.RemoteImmutableSkippedSegments
	stats.RemoteImmutableSkippedBytes = after.RemoteImmutableSkippedBytes
	return stats, nil
}

func checkpointCollectionCompactStorageFoldedRoots(db *backenddb.DB, results ...collectionRootOverlayCompactionResult) error {
	if db == nil {
		return errCollectionDBNil
	}
	for _, result := range results {
		if result.systemRootID != 0 {
			// Backend storage compaction protects collection roots by scanning
			// the current system-root descriptors; make the folded descriptors
			// durable before rewrite/pack/GC phases refresh their snapshots.
			return db.Checkpoint()
		}
	}
	return nil
}

func appendCollectionCompactStorageProtectedRootIDs(dst []uint64, src []uint64) []uint64 {
	for _, rootID := range src {
		if rootID == 0 {
			continue
		}
		seen := false
		for _, existing := range dst {
			if existing == rootID {
				seen = true
				break
			}
		}
		if !seen {
			dst = append(dst, rootID)
		}
	}
	return dst
}

// hasDirtyStorageMaintenanceState performs a fast 0-I/O check for buffered
// collection writes or dirty native vector indexes so the outer storage
// maintenance controller knows whether to probe even if core CommitSeq has not
// advanced.
func (m *CollectionManager) hasDirtyStorageMaintenanceState() bool {
	if m == nil || m.isClosing() || m.db == nil {
		return false
	}
	return m.hasPendingCheckpointWrites()
}

// planCollectionStorageMaintenance inspects collection-layer storage debt
// (pending root overlays and typed-storage .tca part/rewrite/GC debt) without
// mutating storage or invoking core backend CompactStoragePlan.
func (m *CollectionManager) planCollectionStorageMaintenance(ctx context.Context) (backenddb.CollectionMaintenancePlan, error) {
	var plan backenddb.CollectionMaintenancePlan
	if m == nil || m.isClosing() || m.db == nil {
		return plan, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return plan, err
	}
	metas, err := m.ListCollections()
	if err != nil {
		if isBenignCollectionAutoMaintainError(err) {
			return plan, nil
		}
		return plan, err
	}
	if len(metas) == 0 {
		return plan, nil
	}
	if m.hasPendingRootOverlays(ctx) {
		plan.HasPendingOverlays = true
		plan.StructuralDebt = true
	}
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return plan, err
		}
		if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
			continue
		}
		collection, err := m.OpenCollection(meta.Name)
		if err != nil {
			if isBenignCollectionAutoMaintainError(err) {
				return plan, nil
			}
			return plan, err
		}
		tsStats, err := collection.planTypedStorageCompaction(ctx)
		if err != nil {
			if isBenignCollectionAutoMaintainError(err) {
				return plan, nil
			}
			return plan, err
		}
		if !tsStats.Enabled {
			continue
		}
		if tsStats.RemainingPartCompactionDebt {
			plan.StructuralDebt = true
		}
		if tsStats.HasHiddenPinnedDebt {
			plan.HasHiddenPinnedDebt = true
		}
		if tsStats.RemainingRewriteBytes > 0 {
			plan.ReclaimableBytes += tsStats.RemainingRewriteBytes
		}
		if tsStats.RemainingGCBytes > 0 {
			plan.ReclaimableBytes += tsStats.RemainingGCBytes
		}
		if tsStats.ColumnAssetsTotalBytes > 0 {
			plan.ColumnAssetsTotalBytes += tsStats.ColumnAssetsTotalBytes
		}
	}
	return plan, nil
}

// runCollectionStorageMaintenance executes collection-layer maintenance only:
// folding root overlays, compacting/rewriting/GCing typed-storage .tca assets,
// and checkpointing changed root descriptors. Core (*treedb.DB).CompactStorage
// is executed exclusively by the outer background storage maintenance worker so
// cached value-log protection and fencing always remain active.
// Returns didWork=true ONLY when real collection-layer maintenance work occurred.
func (m *CollectionManager) runCollectionStorageMaintenance(ctx context.Context) (bool, error) {
	if m == nil || m.isClosing() || m.db == nil {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	metas, err := m.ListCollections()
	if err != nil {
		if isBenignCollectionAutoMaintainError(err) {
			return false, nil
		}
		return false, err
	}
	if len(metas) == 0 {
		return false, nil
	}

	didWork := false
	rootResults := make([]collectionRootOverlayCompactionResult, 0, len(metas))
	typedStorageMutatedWithoutCheckpoint := false
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		collection, err := m.OpenCollection(meta.Name)
		if err != nil {
			if isBenignCollectionAutoMaintainError(err) && !didWork && !typedStorageMutatedWithoutCheckpoint {
				return false, nil
			}
			return false, err
		}
		rootResult, err := collection.compactRootOverlays(ctx)
		if err != nil {
			if isBenignCollectionAutoMaintainError(err) && !didWork && !typedStorageMutatedWithoutCheckpoint {
				return false, nil
			}
			return false, err
		}
		if rootResult.systemRootID != 0 || rootResult.stats.OverlayRoots > 0 {
			didWork = true
		}
		rootResults = append(rootResults, rootResult)
		if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
			tsStats, err := collection.compactTypedStorage(ctx, CompactStorageOptions{Mode: backenddb.CompactStorageDefault})
			tsMutated := tsStats.PartsCompacted ||
				tsStats.VectorIndexesRebuilt > 0 ||
				tsStats.RewriteSegmentsRewritten > 0 ||
				tsStats.GCSegmentsDeleted > 0
			if err != nil {
				if isBenignCollectionAutoMaintainError(err) {
					if tsStats.Enabled && tsMutated {
						didWork = true
						if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
							typedStorageMutatedWithoutCheckpoint = true
						}
					}
					continue
				}
				return false, err
			}
			if tsStats.Enabled {
				if tsMutated {
					didWork = true
				}
				if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
					typedStorageMutatedWithoutCheckpoint = true
				}
			}
		}
	}
	if err := checkpointCollectionCompactStorageFoldedRoots(m.db, rootResults...); err != nil {
		return false, err
	}
	if typedStorageMutatedWithoutCheckpoint {
		if err := m.db.Checkpoint(); err != nil {
			return false, err
		}
	}
	return didWork, nil
}

func hasActionableCollectionMaintenanceDebt(plan CompactStorageStats) bool {
	for _, ts := range plan.TypedStorage {
		if ts.HasDebt() {
			return true
		}
	}
	debt := plan.Storage.RemainingDebt
	if debt.Empty() {
		return false
	}
	if debt.ValueLogRewriteSegments > 0 ||
		debt.ValueLogRewriteBytes > 0 ||
		debt.ValueLogGCSegments > 0 ||
		debt.ValueLogGCBytes > 0 ||
		debt.LeafPackGenerations > 0 ||
		debt.LeafPackBytes > 0 ||
		debt.LeafGCGenerations > 0 ||
		debt.LeafGCBytes > 0 ||
		debt.ZeroByteValueLogFiles > 0 {
		return true
	}
	if debt.IndexVacuumRequired && !compactStoragePhaseUnsupported(plan.Storage.Phases, "index-vacuum") {
		return true
	}
	return false
}

func compactStoragePhaseUnsupported(phases []backenddb.CompactStoragePhaseStats, name string) bool {
	for _, p := range phases {
		if p.Name == name && p.Status == backenddb.CompactStoragePhaseStatusUnsupported {
			return true
		}
	}
	return false
}

func (m *CollectionManager) hasPendingRootOverlays(ctx context.Context) bool {
	if m == nil || m.isClosing() || m.db == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	metas, err := m.ListCollections()
	if err != nil || len(metas) == 0 {
		return false
	}
	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return false
	}
	defer func() { _ = snap.Close() }()
	for _, meta := range metas {
		if ctx != nil && ctx.Err() != nil {
			return false
		}
		col, err := m.OpenCollection(meta.Name)
		if err != nil || col == nil {
			continue
		}
		catalog, err := col.catalogForSnapshot(snap)
		if err != nil || catalog == nil {
			continue
		}
		if len(catalog.overlayRootNames()) > 0 {
			return true
		}
	}
	return false
}

func isBenignCollectionAutoMaintainError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrColumnAssetReachabilityIncomplete) ||
		errors.Is(err, ErrColumnAssetGCPlanStale) ||
		errors.Is(err, ErrConcurrentMutation) ||
		errors.Is(err, errColumnAssetRewritePublishPreflightFailed) ||
		errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "replacement requires two recoverable durable slots") ||
		strings.Contains(msg, "db closed") ||
		strings.Contains(msg, "database is closed") ||
		strings.Contains(msg, "collection manager is closed")
}
