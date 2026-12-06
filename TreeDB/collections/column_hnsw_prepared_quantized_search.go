package collections

import (
	"context"
	"fmt"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

var errColumnHNSWPreparedQuantizedTraversalUnavailable = fmt.Errorf("%w: scalar_u8 hnsw prepared quantized traversal unavailable", ErrVectorIndexSearchUnavailable)

// columnHNSWPreparedScalarU8RawDotTraversalEnabled gates the scalar_u8 raw-dot
// prepared traversal seam. The seam is kept off by default until the remaining
// adapter-overhead follow-ups can make the raw-dot path performance-neutral or
// better across qonly/rerank production rows.
const columnHNSWPreparedScalarU8RawDotTraversalEnabled = false

type columnHNSWPreparedScalarU8ScorePlane struct {
	scorer columnVectorGraphScalarU8QuantizedScorer
	ready  bool
}

func (p *columnHNSWPreparedScalarU8ScorePlane) kind() columnHNSWPreparedTraversalScorePlaneKind {
	return columnHNSWPreparedTraversalScorePlaneKindQuantized
}

func (p *columnHNSWPreparedScalarU8ScorePlane) prepareForHNSWPreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch) error {
	_ = opts
	_ = scratch
	if p == nil || !p.ready || pack == nil {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if len(query) != pack.Header.Dimensions || p.scorer.dims != pack.Header.Dimensions || p.scorer.codeRows.Rows() != pack.Header.Rows {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.validatePrepared()
}

func (p *columnHNSWPreparedScalarU8ScorePlane) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinal(ordinal, scratch, stats)
}

func (p *columnHNSWPreparedScalarU8ScorePlane) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinals(ordinals, dst, scratch, stats)
}

func (p *columnHNSWPreparedScalarU8ScorePlane) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreRowIDsPrevalidated(rowIDs, dst, scratch, stats)
}

func (p *columnHNSWPreparedScalarU8ScorePlane) scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, float64, bool, error) {
	if p == nil || !p.ready {
		return best, bestScore, false, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreGreedyBestRowIDsPrevalidated(rowIDs, best, bestScore, scratch, stats)
}

func (p *columnHNSWPreparedScalarU8ScorePlane) scoreRawDotOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int64, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreRawDotOrdinal(ordinal, scratch, stats)
}

func (p *columnHNSWPreparedScalarU8ScorePlane) scoreRawDotRowIDsPrevalidated(rowIDs []uint32, dst []int64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]int64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreRawDotRowIDsPrevalidated(rowIDs, dst, scratch, stats)
}

func (p *columnHNSWPreparedScalarU8ScorePlane) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if payload, ok := p.scorer.codeRows.PayloadBytes(); ok && len(payload) > 0 && p.scorer.dims > 0 {
		stride := p.scorer.dims
		limit := min(len(rowIDs), 2)
		for i := 0; i < limit; i++ {
			off := int(rowIDs[i]) * stride
			if off >= 0 && off < len(payload) {
				vectorops.PrefetchT0(unsafe.Pointer(&payload[off]))
			}
		}
	}
	return p.scorer.scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs, topK, scratch, stats)
}

func (p *columnHNSWPreparedScalarU8ScorePlane) scoreAndPushRawDotFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreAndPushRawDotFrontierVisitedRowIDsPrevalidated(rowIDs, topK, scratch, stats)
}

func collectionScalarU8PreparedTraversalPackForReader(reader *columnVectorGraphPhysicalRowReader, queryMode columnVectorGraphNativeSearchQueryMode, statsMode columnVectorGraphNativeSearchStatsMode, quantizedIndexName string) (*columnHNSWSearchPackPreparedView, bool) {
	if reader == nil || !queryMode.quantized() || !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return nil, false
	}
	qdef, ok := findQuantizedVectorIndex(reader.def, quantizedIndexName)
	if !ok || qdef.Codec != QuantizedVectorCodecScalarU8 || qdef.Version != 1 {
		return nil, false
	}
	pack := reader.hnswSearchPack
	switch status := pack.fastStatus(reader.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
		return pack, pack != nil
	default:
		return nil, false
	}
}

func (r *columnVectorGraphPhysicalRowReader) SearchCosineScalarU8PreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnVectorGraphNativeSearchOptions, scratch *columnVectorGraphNativeSearchScratch) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	var setupStats columnVectorGraphNativeSearchStats
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return nil, setupStats, err
		}
	}
	if r == nil {
		return nil, setupStats, errNilColumnVectorGraphPhysicalRowReader
	}
	queryMode, err := opts.QueryMode.normalized()
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal query mode: %w", r.def.Name, err)
	}
	switch queryMode {
	case columnVectorGraphNativeSearchQueryModeQuantizedOnly:
		setupStats.SearchRouteQuantizedOnly = 1
	case columnVectorGraphNativeSearchQueryModeQuantizedRerank:
		setupStats.SearchRouteQuantizedRerank = 1
	default:
		return nil, setupStats, fmt.Errorf("%w: column_graph %q query_mode=%s is not quantized", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, queryMode.String())
	}
	r.populateQuantizedAssetSearchStats(opts.QuantizedIndexName, &setupStats)
	if err := r.validateQuantizedNativeSearchOptions(queryMode, opts); err != nil {
		return nil, setupStats, err
	}
	if opts.HasCandidateRows {
		return nil, setupStats, errColumnHNSWSearchPackSearchCandidateRows
	}
	traversalMode, wavefrontWidth, err := columnVectorGraphNativeSearchTraversalOptions(opts)
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal: %w", r.def.Name, err)
	}
	if traversalMode != columnVectorGraphNativeSearchTraversalModeExact || wavefrontWidth != 0 {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q traversal_mode=%s wavefront_width=%d", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, traversalMode.String(), wavefrontWidth)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, opts.QuantizedIndexName)
	if !ok || qdef.Codec != QuantizedVectorCodecScalarU8 || qdef.Version != 1 {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q quantized index %q codec/version=(%q,%d) is not scalar_u8 v1", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, opts.QuantizedIndexName, qdef.Codec, qdef.Version)
	}
	if pack == nil {
		return nil, setupStats, errColumnHNSWPreparedQuantizedTraversalUnavailable
	}
	switch status := pack.fastStatus(r.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return nil, setupStats, columnHNSWSearchPackStatusError(status)
	}
	rowCount := r.RowCount()
	if pack.Header.Rows != rowCount || pack.Header.Dimensions != r.def.Dimensions {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q hnsw_search_pack_v1 shape rows/dims=(%d,%d) want (%d,%d)", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, pack.Header.Rows, pack.Header.Dimensions, rowCount, r.def.Dimensions)
	}
	if len(query) != r.def.Dimensions {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	topK := opts.TopK
	if topK < 0 {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search top_k cannot be negative: %w", r.def.Name, errColumnVectorGraphNativeSearchTopKNegative)
	}
	efSearch := opts.EfSearch
	if efSearch < 0 {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search ef_search cannot be negative: %w", r.def.Name, errColumnVectorGraphNativeSearchEfSearchNegative)
	}
	if topK == 0 || rowCount == 0 {
		return nil, columnVectorGraphNativeSearchStats{}, nil
	}
	setupStats.CandidateRows = uint64(rowCount)
	if scratch == nil {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	queryInvNorm, err := columnVectorGraphInvNormForMetric(r.def.Metric, query)
	if err != nil {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
	}
	if topK > rowCount {
		topK = rowCount
	}
	if efSearch == 0 {
		efSearch = r.def.EfSearch
	}
	if efSearch < topK {
		efSearch = topK
	}
	if efSearch > rowCount {
		efSearch = rowCount
	}
	rerankCandidateLimit := 0
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		rerankCandidateLimit = opts.QuantizedRerankCandidates
		if rerankCandidateLimit == 0 {
			rerankCandidateLimit = efSearch
		}
		if rerankCandidateLimit < topK {
			return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search quantized rerank candidates=%d below normalized top_k=%d: %w", r.def.Name, rerankCandidateLimit, topK, errColumnVectorGraphNativeSearchQuantizedRerankLimit)
		}
		if rerankCandidateLimit > rowCount {
			rerankCandidateLimit = rowCount
		}
	}
	scratch.preparedScalarU8Plane.ready = false
	scorer, err := r.prepareScalarU8QuantizedScorer(queryMode, opts.QuantizedIndexName, query, queryInvNorm, scratch)
	if err != nil {
		recordColumnVectorGraphQuantizedAssetErrorStats(&setupStats, err)
		return nil, setupStats, err
	}
	scratch.preparedScalarU8Plane.scorer = scorer
	scratch.preparedScalarU8Plane.ready = true
	setupStats.QuantizedScorerActive = 1
	if r.preparedSearch != nil && r.preparedSearch.ready() {
		setupStats.PreparedGraphSearchViews = 1
	}
	if opts.HasAllowedOrdinals || len(opts.TombstonedOrdinals) > 0 || len(opts.TombstonedDocIDs) > 0 {
		scratch.tombstonedOrdinals = opts.TombstonedOrdinals
		scratch.tombstonedDocIDs = opts.TombstonedDocIDs
		scratch.allowedOrdinals = opts.AllowedOrdinals
		scratch.hasAllowedOrdinals = opts.HasAllowedOrdinals
		if len(opts.TombstonedDocIDs) > 0 {
			scratch.tombstoneDocIDFn = pack.documentIDForOrdinal
		} else {
			scratch.tombstoneDocIDFn = nil
		}
		defer func() {
			scratch.tombstonedOrdinals = nil
			scratch.tombstonedDocIDs = nil
			scratch.tombstoneDocIDFn = nil
			scratch.allowedOrdinals = nil
			scratch.hasAllowedOrdinals = false
		}()
	}
	packOpts := columnHNSWPreparedTraversalOptions{
		Context:                              opts.Context,
		TopK:                                 opts.TopK,
		EfSearch:                             opts.EfSearch,
		ScoreTileCapacity:                    min(rerankCandidateLimit, efSearch),
		RetainedCandidateLimit:               0,
		ScoreBatchMode:                       opts.ScoreBatchMode,
		StatsMode:                            opts.StatsMode,
		OmitResultMaterialization:            opts.OmitResultMaterialization || queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank,
		SuppressOmittedResultMaterialization: queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank,
	}
	var results []columnVectorGraphNativeSearchResult
	var stats columnVectorGraphNativeSearchStats
	if columnHNSWPreparedScalarU8RawDotTraversalEnabled && scorer.alphaLookup == nil && r.def.Metric == VectorMetricCosine {
		results, stats, err = pack.searchCosinePreparedRawDotTraversal(query, packOpts, scratch, &scratch.preparedScalarU8Plane)
	} else {
		results, stats, err = pack.searchCosinePreparedScorePlane(query, packOpts, scratch, &scratch.preparedScalarU8Plane)
	}
	columnVectorGraphApplyQuantizedPreparedTraversalSetupStats(&stats, setupStats)
	r.populateScalarU8PreparedTraversalSearchStats(&stats)
	if err != nil {
		return nil, stats, err
	}
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		return results, stats, nil
	}

	// The pack traversal retained the quantized candidate set in scratch.top without
	// reading result IDs/row refs. Rerank only the configured shortlist through the
	// prepared pack's exact FP32 row-ID scorer; do not build the generic native
	// search plan or re-enter the row-reader scorer stack on this prepared route.
	scratch.results = scratch.results[:0]
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return nil, stats, err
		}
	}
	if err := pack.exactRerankPreparedTraversalRowIDCandidates(query, topK, rerankCandidateLimit, opts.ScoreBatchMode, scratch, &stats); err != nil {
		return nil, stats, err
	}
	if len(scratch.top) == 0 {
		return scratch.results, stats, nil
	}
	if opts.OmitResultMaterialization {
		for _, candidate := range scratch.top {
			scratch.results = append(scratch.results, columnVectorGraphNativeSearchResult{Ordinal: candidate.ordinal, Score: candidate.score})
		}
		return scratch.results, stats, nil
	}
	if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}

func columnVectorGraphApplyQuantizedPreparedTraversalSetupStats(dst *columnVectorGraphNativeSearchStats, src columnVectorGraphNativeSearchStats) {
	if dst == nil {
		return
	}
	dst.SearchRouteQuantizedOnly = src.SearchRouteQuantizedOnly
	dst.SearchRouteQuantizedRerank = src.SearchRouteQuantizedRerank
	dst.QuantizedScorerActive = src.QuantizedScorerActive
	dst.QuantizedAssetMissing = src.QuantizedAssetMissing
	dst.QuantizedAssetInvalid = src.QuantizedAssetInvalid
	dst.QuantizedAssetStale = src.QuantizedAssetStale
	dst.QuantizedAssetClosed = src.QuantizedAssetClosed
	dst.QuantizedAssetUnavailable = src.QuantizedAssetUnavailable
	dst.QuantizedAssetMmapDirect = src.QuantizedAssetMmapDirect
	dst.QuantizedAssetHeapCopy = src.QuantizedAssetHeapCopy
	dst.QuantizedAssetOpenNanos = src.QuantizedAssetOpenNanos
	dst.QuantizedAssetMappedBytes = src.QuantizedAssetMappedBytes
	dst.QuantizedAssetHeapCopyBytes = src.QuantizedAssetHeapCopyBytes
	dst.QuantizedAssetActiveHandles = src.QuantizedAssetActiveHandles
	if src.CandidateRows != 0 && dst.CandidateRows == 0 {
		dst.CandidateRows = src.CandidateRows
	}
	if src.PreparedGraphSearchViews != 0 {
		dst.PreparedGraphSearchViews = src.PreparedGraphSearchViews
	}
}

func (r *columnVectorGraphPhysicalRowReader) populateScalarU8PreparedTraversalSearchStats(stats *columnVectorGraphNativeSearchStats) {
	if r == nil || stats == nil {
		return
	}
	r.populateTypedColumnVectorSearchStats(stats)
	r.populateInvNormStateSearchStats(stats)
	r.populateRowRefStateSearchStats(stats)
	r.populateDocumentIDStateSearchStats(stats)
	r.populateLayer0AdjacencySourceSearchStats(stats)
}

// scoreAllowedOrdinalsScalarU8 scores a pre-filtered slice of allowed ordinals
// directly against the prepared scalar_u8 code table (4x smaller than FP32)
// using AVX2/NEON raw-dot tiles, then optionally reranks the top shortlist with
// exact FP32 metric distances from the prepared search pack.
func (r *columnVectorGraphPhysicalRowReader) scoreAllowedOrdinalsScalarU8(
	ctx context.Context,
	pack *columnHNSWSearchPackPreparedView,
	query []float32,
	ordinals []uint32,
	opts columnVectorGraphNativeSearchOptions,
	scratch *columnVectorGraphNativeSearchScratch,
) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	var setupStats columnVectorGraphNativeSearchStats
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, setupStats, err
	}
	if r == nil {
		return nil, setupStats, errNilColumnVectorGraphPhysicalRowReader
	}
	if pack == nil {
		return nil, setupStats, errColumnHNSWSearchPackSearchUnavailable
	}
	if scratch == nil {
		return nil, setupStats, errColumnVectorGraphNativeSearchScratchRequired
	}
	queryMode, err := opts.QueryMode.normalized()
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q scalar_u8 exact bitmap query mode: %w", r.def.Name, err)
	}
	switch queryMode {
	case columnVectorGraphNativeSearchQueryModeQuantizedOnly:
		setupStats.SearchRouteQuantizedOnly = 1
	case columnVectorGraphNativeSearchQueryModeQuantizedRerank:
		setupStats.SearchRouteQuantizedRerank = 1
	default:
		return nil, setupStats, fmt.Errorf("%w: column_graph %q query_mode=%s is not quantized", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, queryMode.String())
	}
	r.populateQuantizedAssetSearchStats(opts.QuantizedIndexName, &setupStats)
	if err := r.validateQuantizedNativeSearchOptions(queryMode, opts); err != nil {
		return nil, setupStats, err
	}
	if len(query) != pack.Header.Dimensions {
		return nil, setupStats, fmt.Errorf("collections: hnsw_search_pack_v1 scalar_u8 exact bitmap query dims=%d want %d: %w", len(query), pack.Header.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	topK := opts.TopK
	if topK < 0 {
		return nil, setupStats, errColumnVectorGraphNativeSearchTopKNegative
	}
	rowCount := pack.Header.Rows
	if topK == 0 || len(ordinals) == 0 || rowCount == 0 {
		return nil, setupStats, nil
	}
	if topK > len(ordinals) {
		topK = len(ordinals)
	}
	limit := topK
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		limit = opts.QuantizedRerankCandidates
		if limit == 0 {
			limit = max(opts.EfSearch, topK)
		}
		if limit < topK {
			limit = topK
		}
		if limit > len(ordinals) {
			limit = len(ordinals)
		}
	}
	queryInvNorm, err := columnVectorGraphInvNormForMetric(r.def.Metric, query)
	if err != nil {
		return nil, setupStats, err
	}
	scorer, err := r.prepareScalarU8QuantizedScorer(queryMode, opts.QuantizedIndexName, query, queryInvNorm, scratch)
	if err != nil {
		recordColumnVectorGraphQuantizedAssetErrorStats(&setupStats, err)
		return nil, setupStats, err
	}
	setupStats.QuantizedScorerActive = 1
	if r.preparedSearch != nil && r.preparedSearch.ready() {
		setupStats.PreparedGraphSearchViews = 1
	}

	var stats columnVectorGraphNativeSearchStats
	columnVectorGraphNativeSearchStartWorkAccounting(&stats, opts.StatsMode.normalized())
	tileCap := len(ordinals)
	if tileCap > filteredVectorExactScoreTileSize {
		tileCap = filteredVectorExactScoreTileSize
	}
	if tileCap < 1 {
		tileCap = 1
	}
	if err := scratch.prepareHNSWSearchPack(rowCount, pack.Header.VectorStride, tileCap, topK, limit, 0, 0, 0); err != nil {
		return nil, setupStats, fmt.Errorf("collections: hnsw_search_pack_v1 scalar_u8 exact bitmap scratch prepare: %w", err)
	}
	scratch.prepareRawDotCandidateQueues(rowCount, 0, topK, limit)
	// ordinals is already the pre-filtered live set; clear any residual filter/tombstone hooks.
	scratch.hasAllowedOrdinals = false
	scratch.allowedOrdinals = nil
	scratch.tombstonedOrdinals = nil
	scratch.tombstonedDocIDs = nil
	scratch.tombstoneDocIDFn = nil

	var tileBuf [filteredVectorExactScoreTileSize]uint32
	rowCountU32 := uint32(rowCount)
	useFloatScore := scorer.alphaLookup != nil || r.def.Metric != VectorMetricCosine
	if useFloatScore {
		var scoreBuf [filteredVectorExactScoreTileSize]float64
		for start := 0; start < len(ordinals); start += filteredVectorExactScoreTileSize {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			end := start + filteredVectorExactScoreTileSize
			if end > len(ordinals) {
				end = len(ordinals)
			}
			tile := tileBuf[:0]
			for _, ord := range ordinals[start:end] {
				if ord < rowCountU32 {
					tile = append(tile, ord)
				}
			}
			if len(tile) == 0 {
				continue
			}
			scores, err := scorer.scoreRowIDsPrevalidated(tile, scoreBuf[:len(tile)], scratch, &stats)
			if err != nil {
				return nil, stats, err
			}
			for i, ord := range tile {
				scratch.insertTop(limit, columnVectorGraphSearchCandidate{
					ordinal: int(ord),
					score:   scores[i],
				})
			}
		}
	} else {
		var dotBuf [filteredVectorExactScoreTileSize]int64
		for start := 0; start < len(ordinals); start += filteredVectorExactScoreTileSize {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			end := start + filteredVectorExactScoreTileSize
			if end > len(ordinals) {
				end = len(ordinals)
			}
			tile := tileBuf[:0]
			for _, ord := range ordinals[start:end] {
				if ord < rowCountU32 {
					tile = append(tile, ord)
				}
			}
			if len(tile) == 0 {
				continue
			}
			dots, err := scorer.scoreRawDotRowIDsPrevalidated(tile, dotBuf[:len(tile)], scratch, &stats)
			if err != nil {
				return nil, stats, err
			}
			for i, ord := range tile {
				scratch.insertRawDotTop(limit, columnVectorGraphRawDotSearchCandidate{
					ordinal: int(ord),
					dot:     dots[i],
				})
			}
		}
	}
	stats.Candidates = uint64(len(ordinals))
	stats.CandidateRows = uint64(len(ordinals))
	columnVectorGraphApplyQuantizedPreparedTraversalSetupStats(&stats, setupStats)
	r.populateScalarU8PreparedTraversalSearchStats(&stats)

	if useFloatScore {
		if len(scratch.top) == 0 {
			return nil, stats, nil
		}
		scratch.results = scratch.results[:0]
		if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
			scratch.retainTopBestFirst(topK)
			if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
				return nil, stats, err
			}
			return scratch.results, stats, nil
		}
		scratch.retainTopBestFirst(limit)
	} else {
		if len(scratch.rawDot.top) == 0 {
			return nil, stats, nil
		}
		scratch.results = scratch.results[:0]
		if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
			scratch.promoteRawDotTopToFloat(topK)
			if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
				return nil, stats, err
			}
			return scratch.results, stats, nil
		}
		scratch.promoteRawDotTopOrdinalsOnly(limit)
	}
	if err := pack.exactRerankPreparedTraversalRowIDCandidates(query, topK, limit, opts.ScoreBatchMode, scratch, &stats); err != nil {
		return nil, stats, err
	}
	if len(scratch.top) == 0 {
		return scratch.results, stats, nil
	}
	if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}

type columnHNSWPreparedHalfPrecisionScorePlane struct {
	scorer columnVectorGraphHalfPrecisionQuantizedScorer
	ready  bool
}

func (p *columnHNSWPreparedHalfPrecisionScorePlane) kind() columnHNSWPreparedTraversalScorePlaneKind {
	return columnHNSWPreparedTraversalScorePlaneKindQuantized
}

func (p *columnHNSWPreparedHalfPrecisionScorePlane) prepareForHNSWPreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch) error {
	_ = opts
	_ = scratch
	if p == nil || !p.ready || pack == nil {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if len(query) != pack.Header.Dimensions || p.scorer.dims != pack.Header.Dimensions || p.scorer.codeRows.Rows() != pack.Header.Rows {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.validatePrepared()
}

func (p *columnHNSWPreparedHalfPrecisionScorePlane) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinal(ordinal, scratch, stats)
}

func (p *columnHNSWPreparedHalfPrecisionScorePlane) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinals(ordinals, dst, scratch, stats)
}

func (p *columnHNSWPreparedHalfPrecisionScorePlane) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreRowIDsPrevalidated(rowIDs, dst, scratch, stats)
}

func (p *columnHNSWPreparedHalfPrecisionScorePlane) scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, float64, bool, error) {
	if p == nil || !p.ready {
		return best, bestScore, false, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreGreedyBestRowIDsPrevalidated(rowIDs, best, bestScore, scratch, stats)
}

func (p *columnHNSWPreparedHalfPrecisionScorePlane) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs, topK, scratch, stats)
}

func collectionHalfPrecisionPreparedTraversalPackForReader(reader *columnVectorGraphPhysicalRowReader, queryMode columnVectorGraphNativeSearchQueryMode, statsMode columnVectorGraphNativeSearchStatsMode, quantizedIndexName string) (*columnHNSWSearchPackPreparedView, bool) {
	if reader == nil || !queryMode.quantized() || !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return nil, false
	}
	qdef, ok := findQuantizedVectorIndex(reader.def, quantizedIndexName)
	if !ok || (qdef.Codec != QuantizedVectorCodecFloat16 && qdef.Codec != QuantizedVectorCodecBFloat16) || qdef.Version != 1 {
		return nil, false
	}
	pack := reader.hnswSearchPack
	switch status := pack.fastStatus(reader.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
		return pack, pack != nil
	default:
		return nil, false
	}
}

func collectionQuantizedPreparedTraversalPackForReader(reader *columnVectorGraphPhysicalRowReader, queryMode columnVectorGraphNativeSearchQueryMode, statsMode columnVectorGraphNativeSearchStatsMode, quantizedIndexName string) (*columnHNSWSearchPackPreparedView, bool) {
	if reader == nil || !queryMode.quantized() || !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return nil, false
	}
	if _, ok := findQuantizedVectorIndex(reader.def, quantizedIndexName); !ok {
		return nil, false
	}
	pack := reader.hnswSearchPack
	switch status := pack.fastStatus(reader.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
		return pack, pack != nil
	default:
		return nil, false
	}
}

func (r *columnVectorGraphPhysicalRowReader) SearchCosineHalfPrecisionPreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnVectorGraphNativeSearchOptions, scratch *columnVectorGraphNativeSearchScratch) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	var setupStats columnVectorGraphNativeSearchStats
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return nil, setupStats, err
		}
	}
	if r == nil {
		return nil, setupStats, errNilColumnVectorGraphPhysicalRowReader
	}
	queryMode, err := opts.QueryMode.normalized()
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal query mode: %w", r.def.Name, err)
	}
	switch queryMode {
	case columnVectorGraphNativeSearchQueryModeQuantizedOnly:
		setupStats.SearchRouteQuantizedOnly = 1
	case columnVectorGraphNativeSearchQueryModeQuantizedRerank:
		setupStats.SearchRouteQuantizedRerank = 1
	default:
		return nil, setupStats, fmt.Errorf("%w: column_graph %q query_mode=%s is not quantized", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, queryMode.String())
	}
	r.populateQuantizedAssetSearchStats(opts.QuantizedIndexName, &setupStats)
	if err := r.validateQuantizedNativeSearchOptions(queryMode, opts); err != nil {
		return nil, setupStats, err
	}
	if opts.HasCandidateRows {
		return nil, setupStats, errColumnHNSWSearchPackSearchCandidateRows
	}
	traversalMode, wavefrontWidth, err := columnVectorGraphNativeSearchTraversalOptions(opts)
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal: %w", r.def.Name, err)
	}
	if traversalMode != columnVectorGraphNativeSearchTraversalModeExact || wavefrontWidth != 0 {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q traversal_mode=%s wavefront_width=%d", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, traversalMode.String(), wavefrontWidth)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, opts.QuantizedIndexName)
	if !ok || (qdef.Codec != QuantizedVectorCodecFloat16 && qdef.Codec != QuantizedVectorCodecBFloat16) || qdef.Version != 1 {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q quantized index %q codec/version=(%q,%d) is not float16/bfloat16 v1", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, opts.QuantizedIndexName, qdef.Codec, qdef.Version)
	}
	if pack == nil {
		return nil, setupStats, errColumnHNSWPreparedQuantizedTraversalUnavailable
	}
	switch status := pack.fastStatus(r.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return nil, setupStats, columnHNSWSearchPackStatusError(status)
	}
	rowCount := r.RowCount()
	if pack.Header.Rows != rowCount || pack.Header.Dimensions != r.def.Dimensions {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q hnsw_search_pack_v1 shape rows/dims=(%d,%d) want (%d,%d)", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, pack.Header.Rows, pack.Header.Dimensions, rowCount, r.def.Dimensions)
	}
	if len(query) != r.def.Dimensions {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	topK := opts.TopK
	if topK < 0 {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search top_k cannot be negative: %w", r.def.Name, errColumnVectorGraphNativeSearchTopKNegative)
	}
	efSearch := opts.EfSearch
	if efSearch < 0 {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search ef_search cannot be negative: %w", r.def.Name, errColumnVectorGraphNativeSearchEfSearchNegative)
	}
	if topK == 0 || rowCount == 0 {
		return nil, columnVectorGraphNativeSearchStats{}, nil
	}
	setupStats.CandidateRows = uint64(rowCount)
	if scratch == nil {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	queryInvNorm, err := columnVectorGraphInvNormForMetric(r.def.Metric, query)
	if err != nil {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
	}
	if topK > rowCount {
		topK = rowCount
	}
	if efSearch == 0 {
		efSearch = r.def.EfSearch
	}
	if efSearch < topK {
		efSearch = topK
	}
	if efSearch > rowCount {
		efSearch = rowCount
	}
	rerankCandidateLimit := 0
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		rerankCandidateLimit = opts.QuantizedRerankCandidates
		if rerankCandidateLimit == 0 {
			rerankCandidateLimit = efSearch
		}
		if rerankCandidateLimit < topK {
			return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search quantized rerank candidates=%d below normalized top_k=%d: %w", r.def.Name, rerankCandidateLimit, topK, errColumnVectorGraphNativeSearchQuantizedRerankLimit)
		}
		if rerankCandidateLimit > rowCount {
			rerankCandidateLimit = rowCount
		}
	}
	scratch.preparedHalfPrecisionPlane.ready = false
	scorer, err := r.prepareHalfPrecisionQuantizedScorer(queryMode, opts.QuantizedIndexName, query, queryInvNorm, scratch, qdef.Codec == QuantizedVectorCodecBFloat16)
	if err != nil {
		recordColumnVectorGraphQuantizedAssetErrorStats(&setupStats, err)
		return nil, setupStats, err
	}
	scratch.preparedHalfPrecisionPlane.scorer = scorer
	scratch.preparedHalfPrecisionPlane.ready = true
	setupStats.QuantizedScorerActive = 1
	if r.preparedSearch != nil && r.preparedSearch.ready() {
		setupStats.PreparedGraphSearchViews = 1
	}
	if opts.HasAllowedOrdinals || len(opts.TombstonedOrdinals) > 0 || len(opts.TombstonedDocIDs) > 0 {
		scratch.tombstonedOrdinals = opts.TombstonedOrdinals
		scratch.tombstonedDocIDs = opts.TombstonedDocIDs
		scratch.allowedOrdinals = opts.AllowedOrdinals
		scratch.hasAllowedOrdinals = opts.HasAllowedOrdinals
		if len(opts.TombstonedDocIDs) > 0 {
			scratch.tombstoneDocIDFn = pack.documentIDForOrdinal
		} else {
			scratch.tombstoneDocIDFn = nil
		}
		defer func() {
			scratch.tombstonedOrdinals = nil
			scratch.tombstonedDocIDs = nil
			scratch.tombstoneDocIDFn = nil
			scratch.allowedOrdinals = nil
			scratch.hasAllowedOrdinals = false
		}()
	}
	packOpts := columnHNSWPreparedTraversalOptions{
		Context:                              opts.Context,
		TopK:                                 opts.TopK,
		EfSearch:                             opts.EfSearch,
		ScoreTileCapacity:                    min(rerankCandidateLimit, efSearch),
		RetainedCandidateLimit:               0,
		ScoreBatchMode:                       opts.ScoreBatchMode,
		StatsMode:                            opts.StatsMode,
		OmitResultMaterialization:            opts.OmitResultMaterialization || queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank,
		SuppressOmittedResultMaterialization: queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank,
	}
	results, stats, err := pack.searchCosinePreparedScorePlane(query, packOpts, scratch, &scratch.preparedHalfPrecisionPlane)
	columnVectorGraphApplyQuantizedPreparedTraversalSetupStats(&stats, setupStats)
	r.populateScalarU8PreparedTraversalSearchStats(&stats)
	if err != nil {
		return nil, stats, err
	}
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		return results, stats, nil
	}
	scratch.results = scratch.results[:0]
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return nil, stats, err
		}
	}
	if err := pack.exactRerankPreparedTraversalRowIDCandidates(query, topK, rerankCandidateLimit, opts.ScoreBatchMode, scratch, &stats); err != nil {
		return nil, stats, err
	}
	if len(scratch.top) == 0 {
		return scratch.results, stats, nil
	}
	if opts.OmitResultMaterialization {
		for _, candidate := range scratch.top {
			scratch.results = append(scratch.results, columnVectorGraphNativeSearchResult{Ordinal: candidate.ordinal, Score: candidate.score})
		}
		return scratch.results, stats, nil
	}
	if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}

type columnHNSWPreparedFP8E4M3ScorePlane struct {
	scorer columnVectorGraphFP8E4M3QuantizedScorer
	ready  bool
}

func (p *columnHNSWPreparedFP8E4M3ScorePlane) kind() columnHNSWPreparedTraversalScorePlaneKind {
	return columnHNSWPreparedTraversalScorePlaneKindQuantized
}

func (p *columnHNSWPreparedFP8E4M3ScorePlane) prepareForHNSWPreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch) error {
	_ = opts
	_ = scratch
	if p == nil || !p.ready || pack == nil {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if len(query) != pack.Header.Dimensions || p.scorer.dims != pack.Header.Dimensions || p.scorer.codeRows.Rows() != pack.Header.Rows {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.validatePrepared()
}

func (p *columnHNSWPreparedFP8E4M3ScorePlane) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinal(ordinal, scratch, stats)
}

func (p *columnHNSWPreparedFP8E4M3ScorePlane) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinals(ordinals, dst, scratch, stats)
}

func (p *columnHNSWPreparedFP8E4M3ScorePlane) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreRowIDsPrevalidated(rowIDs, dst, scratch, stats)
}

func (p *columnHNSWPreparedFP8E4M3ScorePlane) scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, float64, bool, error) {
	if p == nil || !p.ready {
		return best, bestScore, false, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreGreedyBestRowIDsPrevalidated(rowIDs, best, bestScore, scratch, stats)
}

func (p *columnHNSWPreparedFP8E4M3ScorePlane) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs, topK, scratch, stats)
}

func collectionFP8E4M3PreparedTraversalPackForReader(reader *columnVectorGraphPhysicalRowReader, queryMode columnVectorGraphNativeSearchQueryMode, statsMode columnVectorGraphNativeSearchStatsMode, quantizedIndexName string) (*columnHNSWSearchPackPreparedView, bool) {
	if reader == nil || !queryMode.quantized() || !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return nil, false
	}
	qdef, ok := findQuantizedVectorIndex(reader.def, quantizedIndexName)
	if !ok || qdef.Codec != QuantizedVectorCodecFP8E4M3 || qdef.Version != 1 {
		return nil, false
	}
	pack := reader.hnswSearchPack
	switch status := pack.fastStatus(reader.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
		return pack, pack != nil
	default:
		return nil, false
	}
}

func (r *columnVectorGraphPhysicalRowReader) SearchCosineFP8E4M3PreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnVectorGraphNativeSearchOptions, scratch *columnVectorGraphNativeSearchScratch) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	var setupStats columnVectorGraphNativeSearchStats
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return nil, setupStats, err
		}
	}
	if r == nil {
		return nil, setupStats, errNilColumnVectorGraphPhysicalRowReader
	}
	queryMode, err := opts.QueryMode.normalized()
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal query mode: %w", r.def.Name, err)
	}
	switch queryMode {
	case columnVectorGraphNativeSearchQueryModeQuantizedOnly:
		setupStats.SearchRouteQuantizedOnly = 1
	case columnVectorGraphNativeSearchQueryModeQuantizedRerank:
		setupStats.SearchRouteQuantizedRerank = 1
	default:
		return nil, setupStats, fmt.Errorf("%w: column_graph %q query_mode=%s is not quantized", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, queryMode.String())
	}
	r.populateQuantizedAssetSearchStats(opts.QuantizedIndexName, &setupStats)
	if err := r.validateQuantizedNativeSearchOptions(queryMode, opts); err != nil {
		return nil, setupStats, err
	}
	if opts.HasCandidateRows {
		return nil, setupStats, errColumnHNSWSearchPackSearchCandidateRows
	}
	traversalMode, wavefrontWidth, err := columnVectorGraphNativeSearchTraversalOptions(opts)
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal: %w", r.def.Name, err)
	}
	if traversalMode != columnVectorGraphNativeSearchTraversalModeExact || wavefrontWidth != 0 {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q traversal_mode=%s wavefront_width=%d", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, traversalMode.String(), wavefrontWidth)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, opts.QuantizedIndexName)
	if !ok || qdef.Codec != QuantizedVectorCodecFP8E4M3 || qdef.Version != 1 {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q quantized index %q codec/version=(%q,%d) is not fp8_e4m3 v1", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, opts.QuantizedIndexName, qdef.Codec, qdef.Version)
	}
	if pack == nil {
		return nil, setupStats, errColumnHNSWPreparedQuantizedTraversalUnavailable
	}
	switch status := pack.fastStatus(r.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return nil, setupStats, columnHNSWSearchPackStatusError(status)
	}
	rowCount := r.RowCount()
	if pack.Header.Rows != rowCount || pack.Header.Dimensions != r.def.Dimensions {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q hnsw_search_pack_v1 shape rows/dims=(%d,%d) want (%d,%d)", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, pack.Header.Rows, pack.Header.Dimensions, rowCount, r.def.Dimensions)
	}
	if len(query) != r.def.Dimensions {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	topK := opts.TopK
	if topK < 0 {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search top_k cannot be negative: %w", r.def.Name, errColumnVectorGraphNativeSearchTopKNegative)
	}
	efSearch := opts.EfSearch
	if efSearch < 0 {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search ef_search cannot be negative: %w", r.def.Name, errColumnVectorGraphNativeSearchEfSearchNegative)
	}
	if topK == 0 || rowCount == 0 {
		return nil, columnVectorGraphNativeSearchStats{}, nil
	}
	setupStats.CandidateRows = uint64(rowCount)
	if scratch == nil {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	queryInvNorm, err := columnVectorGraphInvNormForMetric(r.def.Metric, query)
	if err != nil {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
	}
	if topK > rowCount {
		topK = rowCount
	}
	if efSearch == 0 {
		efSearch = r.def.EfSearch
	}
	if efSearch < topK {
		efSearch = topK
	}
	if efSearch > rowCount {
		efSearch = rowCount
	}
	rerankCandidateLimit := 0
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		rerankCandidateLimit = opts.QuantizedRerankCandidates
		if rerankCandidateLimit == 0 {
			rerankCandidateLimit = efSearch
		}
		if rerankCandidateLimit < topK {
			return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search quantized rerank candidates=%d below normalized top_k=%d: %w", r.def.Name, rerankCandidateLimit, topK, errColumnVectorGraphNativeSearchQuantizedRerankLimit)
		}
		if rerankCandidateLimit > rowCount {
			rerankCandidateLimit = rowCount
		}
	}
	scratch.preparedFP8E4M3Plane.ready = false
	scorer, err := r.prepareFP8E4M3QuantizedScorer(queryMode, opts.QuantizedIndexName, query, queryInvNorm, scratch)
	if err != nil {
		recordColumnVectorGraphQuantizedAssetErrorStats(&setupStats, err)
		return nil, setupStats, err
	}
	scratch.preparedFP8E4M3Plane.scorer = scorer
	scratch.preparedFP8E4M3Plane.ready = true
	setupStats.QuantizedScorerActive = 1
	if r.preparedSearch != nil && r.preparedSearch.ready() {
		setupStats.PreparedGraphSearchViews = 1
	}
	if opts.HasAllowedOrdinals || len(opts.TombstonedOrdinals) > 0 || len(opts.TombstonedDocIDs) > 0 {
		scratch.tombstonedOrdinals = opts.TombstonedOrdinals
		scratch.tombstonedDocIDs = opts.TombstonedDocIDs
		scratch.allowedOrdinals = opts.AllowedOrdinals
		scratch.hasAllowedOrdinals = opts.HasAllowedOrdinals
		if len(opts.TombstonedDocIDs) > 0 {
			scratch.tombstoneDocIDFn = pack.documentIDForOrdinal
		} else {
			scratch.tombstoneDocIDFn = nil
		}
		defer func() {
			scratch.tombstonedOrdinals = nil
			scratch.tombstonedDocIDs = nil
			scratch.tombstoneDocIDFn = nil
			scratch.allowedOrdinals = nil
			scratch.hasAllowedOrdinals = false
		}()
	}
	packOpts := columnHNSWPreparedTraversalOptions{
		Context:                              opts.Context,
		TopK:                                 opts.TopK,
		EfSearch:                             opts.EfSearch,
		ScoreTileCapacity:                    min(rerankCandidateLimit, efSearch),
		RetainedCandidateLimit:               0,
		ScoreBatchMode:                       opts.ScoreBatchMode,
		StatsMode:                            opts.StatsMode,
		OmitResultMaterialization:            opts.OmitResultMaterialization || queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank,
		SuppressOmittedResultMaterialization: queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank,
	}
	results, stats, err := pack.searchCosinePreparedScorePlane(query, packOpts, scratch, &scratch.preparedFP8E4M3Plane)
	columnVectorGraphApplyQuantizedPreparedTraversalSetupStats(&stats, setupStats)
	r.populateScalarU8PreparedTraversalSearchStats(&stats)
	if err != nil {
		return nil, stats, err
	}
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		return results, stats, nil
	}
	scratch.results = scratch.results[:0]
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return nil, stats, err
		}
	}
	if err := pack.exactRerankPreparedTraversalRowIDCandidates(query, topK, rerankCandidateLimit, opts.ScoreBatchMode, scratch, &stats); err != nil {
		return nil, stats, err
	}
	if len(scratch.top) == 0 {
		return scratch.results, stats, nil
	}
	if opts.OmitResultMaterialization {
		for _, candidate := range scratch.top {
			scratch.results = append(scratch.results, columnVectorGraphNativeSearchResult{Ordinal: candidate.ordinal, Score: candidate.score})
		}
		return scratch.results, stats, nil
	}
	if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}

type columnHNSWPreparedSQ4ScorePlane struct {
	scorer columnVectorGraphSQ4QuantizedScorer
	ready  bool
}

func (p *columnHNSWPreparedSQ4ScorePlane) kind() columnHNSWPreparedTraversalScorePlaneKind {
	return columnHNSWPreparedTraversalScorePlaneKindQuantized
}

func (p *columnHNSWPreparedSQ4ScorePlane) prepareForHNSWPreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch) error {
	_ = opts
	_ = scratch
	if p == nil || !p.ready || pack == nil {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if len(query) != pack.Header.Dimensions || p.scorer.dims != pack.Header.Dimensions || p.scorer.codeRows.Rows() != pack.Header.Rows {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.validatePrepared()
}

func (p *columnHNSWPreparedSQ4ScorePlane) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinal(ordinal, scratch, stats)
}

func (p *columnHNSWPreparedSQ4ScorePlane) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinals(ordinals, dst, scratch, stats)
}

func (p *columnHNSWPreparedSQ4ScorePlane) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || !p.ready {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreRowIDsPrevalidated(rowIDs, dst, scratch, stats)
}

func (p *columnHNSWPreparedSQ4ScorePlane) scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, float64, bool, error) {
	if p == nil || !p.ready {
		return best, bestScore, false, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreGreedyBestRowIDsPrevalidated(rowIDs, best, bestScore, scratch, stats)
}

func (p *columnHNSWPreparedSQ4ScorePlane) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if p == nil || !p.ready {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if len(p.scorer.codePayload) > 0 && p.scorer.packedBytes > 0 {
		stride := p.scorer.packedBytes
		limit := min(len(rowIDs), 2)
		for i := 0; i < limit; i++ {
			off := int(rowIDs[i]) * stride
			if off >= 0 && off < len(p.scorer.codePayload) {
				vectorops.PrefetchT0(unsafe.Pointer(&p.scorer.codePayload[off]))
			}
		}
	}
	return p.scorer.scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs, topK, scratch, stats)
}

func collectionSQ4PreparedTraversalPackForReader(reader *columnVectorGraphPhysicalRowReader, queryMode columnVectorGraphNativeSearchQueryMode, statsMode columnVectorGraphNativeSearchStatsMode, quantizedIndexName string) (*columnHNSWSearchPackPreparedView, bool) {
	if reader == nil || !queryMode.quantized() || !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return nil, false
	}
	qdef, ok := findQuantizedVectorIndex(reader.def, quantizedIndexName)
	if !ok || qdef.Codec != QuantizedVectorCodecSQ4 || qdef.Version != 1 {
		return nil, false
	}
	pack := reader.hnswSearchPack
	switch status := pack.fastStatus(reader.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
		return pack, pack != nil
	default:
		return nil, false
	}
}

func (r *columnVectorGraphPhysicalRowReader) SearchCosineSQ4PreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnVectorGraphNativeSearchOptions, scratch *columnVectorGraphNativeSearchScratch) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	var setupStats columnVectorGraphNativeSearchStats
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return nil, setupStats, err
		}
	}
	if r == nil {
		return nil, setupStats, errNilColumnVectorGraphPhysicalRowReader
	}
	queryMode, err := opts.QueryMode.normalized()
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal query mode: %w", r.def.Name, err)
	}
	switch queryMode {
	case columnVectorGraphNativeSearchQueryModeQuantizedOnly:
		setupStats.SearchRouteQuantizedOnly = 1
	case columnVectorGraphNativeSearchQueryModeQuantizedRerank:
		setupStats.SearchRouteQuantizedRerank = 1
	default:
		return nil, setupStats, fmt.Errorf("%w: column_graph %q query_mode=%s is not quantized", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, queryMode.String())
	}
	r.populateQuantizedAssetSearchStats(opts.QuantizedIndexName, &setupStats)
	if err := r.validateQuantizedNativeSearchOptions(queryMode, opts); err != nil {
		return nil, setupStats, err
	}
	if opts.HasCandidateRows {
		return nil, setupStats, errColumnHNSWSearchPackSearchCandidateRows
	}
	traversalMode, wavefrontWidth, err := columnVectorGraphNativeSearchTraversalOptions(opts)
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal: %w", r.def.Name, err)
	}
	if traversalMode != columnVectorGraphNativeSearchTraversalModeExact || wavefrontWidth != 0 {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q traversal_mode=%s wavefront_width=%d", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, traversalMode.String(), wavefrontWidth)
	}
	qdef, ok := findQuantizedVectorIndex(r.def, opts.QuantizedIndexName)
	if !ok || qdef.Codec != QuantizedVectorCodecSQ4 || qdef.Version != 1 {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q quantized index %q codec/version=(%q,%d) is not sq4 v1", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, opts.QuantizedIndexName, qdef.Codec, qdef.Version)
	}
	if pack == nil {
		return nil, setupStats, errColumnHNSWPreparedQuantizedTraversalUnavailable
	}
	switch status := pack.fastStatus(r.hnswSearchPackStatus); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return nil, setupStats, columnHNSWSearchPackStatusError(status)
	}
	rowCount := r.RowCount()
	if pack.Header.Rows != rowCount || pack.Header.Dimensions != r.def.Dimensions {
		return nil, setupStats, fmt.Errorf("%w: column_graph %q hnsw_search_pack_v1 shape rows/dims=(%d,%d) want (%d,%d)", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, pack.Header.Rows, pack.Header.Dimensions, rowCount, r.def.Dimensions)
	}
	if len(query) != r.def.Dimensions {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q hnsw prepared quantized traversal query dims=%d want %d: %w", r.def.Name, len(query), r.def.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	topK := opts.TopK
	if topK < 0 {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search top_k cannot be negative: %w", r.def.Name, errColumnVectorGraphNativeSearchTopKNegative)
	}
	efSearch := opts.EfSearch
	if efSearch < 0 {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search ef_search cannot be negative: %w", r.def.Name, errColumnVectorGraphNativeSearchEfSearchNegative)
	}
	if topK == 0 || rowCount == 0 {
		return nil, columnVectorGraphNativeSearchStats{}, nil
	}
	setupStats.CandidateRows = uint64(rowCount)
	if scratch == nil {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q: %w", r.def.Name, errColumnVectorGraphNativeSearchScratchRequired)
	}
	queryInvNorm, err := columnVectorGraphInvNormForMetric(r.def.Metric, query)
	if err != nil {
		return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
	}
	if topK > rowCount {
		topK = rowCount
	}
	if efSearch == 0 {
		efSearch = r.def.EfSearch
	}
	if efSearch < topK {
		efSearch = topK
	}
	if efSearch > rowCount {
		efSearch = rowCount
	}
	rerankCandidateLimit := 0
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		rerankCandidateLimit = opts.QuantizedRerankCandidates
		if rerankCandidateLimit == 0 {
			rerankCandidateLimit = efSearch
		}
		if rerankCandidateLimit < topK {
			return nil, columnVectorGraphNativeSearchStats{}, fmt.Errorf("collections: column_graph %q native search quantized rerank candidates=%d below normalized top_k=%d: %w", r.def.Name, rerankCandidateLimit, topK, errColumnVectorGraphNativeSearchQuantizedRerankLimit)
		}
		if rerankCandidateLimit > rowCount {
			rerankCandidateLimit = rowCount
		}
	}
	scratch.preparedSQ4Plane.ready = false
	scorer, err := r.prepareSQ4QuantizedScorer(queryMode, opts.QuantizedIndexName, query, queryInvNorm, scratch)
	if err != nil {
		recordColumnVectorGraphQuantizedAssetErrorStats(&setupStats, err)
		return nil, setupStats, err
	}
	scratch.preparedSQ4Plane.scorer = scorer
	scratch.preparedSQ4Plane.ready = true
	setupStats.QuantizedScorerActive = 1
	if r.preparedSearch != nil && r.preparedSearch.ready() {
		setupStats.PreparedGraphSearchViews = 1
	}
	if opts.HasAllowedOrdinals || len(opts.TombstonedOrdinals) > 0 || len(opts.TombstonedDocIDs) > 0 {
		scratch.tombstonedOrdinals = opts.TombstonedOrdinals
		scratch.tombstonedDocIDs = opts.TombstonedDocIDs
		scratch.allowedOrdinals = opts.AllowedOrdinals
		scratch.hasAllowedOrdinals = opts.HasAllowedOrdinals
		if len(opts.TombstonedDocIDs) > 0 {
			scratch.tombstoneDocIDFn = pack.documentIDForOrdinal
		} else {
			scratch.tombstoneDocIDFn = nil
		}
		defer func() {
			scratch.tombstonedOrdinals = nil
			scratch.tombstonedDocIDs = nil
			scratch.tombstoneDocIDFn = nil
			scratch.allowedOrdinals = nil
			scratch.hasAllowedOrdinals = false
		}()
	}
	packOpts := columnHNSWPreparedTraversalOptions{
		Context:                              opts.Context,
		TopK:                                 opts.TopK,
		EfSearch:                             opts.EfSearch,
		ScoreTileCapacity:                    min(rerankCandidateLimit, efSearch),
		RetainedCandidateLimit:               0,
		ScoreBatchMode:                       opts.ScoreBatchMode,
		StatsMode:                            opts.StatsMode,
		OmitResultMaterialization:            opts.OmitResultMaterialization || queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank,
		SuppressOmittedResultMaterialization: queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank,
	}
	results, stats, err := pack.searchCosinePreparedScorePlane(query, packOpts, scratch, &scratch.preparedSQ4Plane)
	columnVectorGraphApplyQuantizedPreparedTraversalSetupStats(&stats, setupStats)
	r.populateScalarU8PreparedTraversalSearchStats(&stats)
	if err != nil {
		return nil, stats, err
	}
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		return results, stats, nil
	}
	scratch.results = scratch.results[:0]
	if opts.Context != nil {
		if err := opts.Context.Err(); err != nil {
			return nil, stats, err
		}
	}
	if err := pack.exactRerankPreparedTraversalRowIDCandidates(query, topK, rerankCandidateLimit, opts.ScoreBatchMode, scratch, &stats); err != nil {
		return nil, stats, err
	}
	if len(scratch.top) == 0 {
		return scratch.results, stats, nil
	}
	if opts.OmitResultMaterialization {
		for _, candidate := range scratch.top {
			scratch.results = append(scratch.results, columnVectorGraphNativeSearchResult{Ordinal: candidate.ordinal, Score: candidate.score})
		}
		return scratch.results, stats, nil
	}
	if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}

// scoreAllowedOrdinalsQuantized scores a pre-filtered slice of allowed ordinals
// directly on the selected quantized score plane (scalar_u8, float16, bfloat16,
// fp8_e4m3, sq4, rabitq_1bit, or brq_1bit) across all 3 metrics (Cosine, InnerProduct, L2)
// without hidden FP32 fallback, then optionally reranks the top shortlist with
// exact FP32 metric distances from the prepared search pack.
func (r *columnVectorGraphPhysicalRowReader) scoreAllowedOrdinalsQuantized(
	ctx context.Context,
	pack *columnHNSWSearchPackPreparedView,
	query []float32,
	ordinals []uint32,
	opts columnVectorGraphNativeSearchOptions,
	scratch *columnVectorGraphNativeSearchScratch,
) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	if r != nil {
		if qdef, ok := findQuantizedVectorIndex(r.def, opts.QuantizedIndexName); ok && qdef.Codec == QuantizedVectorCodecScalarU8 {
			return r.scoreAllowedOrdinalsScalarU8(ctx, pack, query, ordinals, opts, scratch)
		}
	}
	var setupStats columnVectorGraphNativeSearchStats
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, setupStats, err
	}
	if r == nil {
		return nil, setupStats, errNilColumnVectorGraphPhysicalRowReader
	}
	if pack == nil {
		return nil, setupStats, errColumnHNSWSearchPackSearchUnavailable
	}
	if scratch == nil {
		return nil, setupStats, errColumnVectorGraphNativeSearchScratchRequired
	}
	queryMode, err := opts.QueryMode.normalized()
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q quantized exact bitmap query mode: %w", r.def.Name, err)
	}
	switch queryMode {
	case columnVectorGraphNativeSearchQueryModeQuantizedOnly:
		setupStats.SearchRouteQuantizedOnly = 1
	case columnVectorGraphNativeSearchQueryModeQuantizedRerank:
		setupStats.SearchRouteQuantizedRerank = 1
	default:
		return nil, setupStats, fmt.Errorf("%w: column_graph %q query_mode=%s is not quantized", errColumnHNSWPreparedQuantizedTraversalUnavailable, r.def.Name, queryMode.String())
	}
	r.populateQuantizedAssetSearchStats(opts.QuantizedIndexName, &setupStats)
	if err := r.validateQuantizedNativeSearchOptions(queryMode, opts); err != nil {
		return nil, setupStats, err
	}
	if len(query) != pack.Header.Dimensions {
		return nil, setupStats, fmt.Errorf("collections: hnsw_search_pack_v1 quantized exact bitmap query dims=%d want %d: %w", len(query), pack.Header.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	topK := opts.TopK
	if topK < 0 {
		return nil, setupStats, errColumnVectorGraphNativeSearchTopKNegative
	}
	rowCount := pack.Header.Rows
	if topK == 0 || len(ordinals) == 0 || rowCount == 0 {
		return nil, setupStats, nil
	}
	if topK > len(ordinals) {
		topK = len(ordinals)
	}
	limit := topK
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
		limit = opts.QuantizedRerankCandidates
		if limit == 0 {
			limit = max(opts.EfSearch, topK)
		}
		if limit < topK {
			limit = topK
		}
		if limit > len(ordinals) {
			limit = len(ordinals)
		}
	}
	queryInvNorm, err := columnVectorGraphInvNormForMetric(r.def.Metric, query)
	if err != nil {
		return nil, setupStats, fmt.Errorf("collections: column_graph %q query norm: %w: %w", r.def.Name, errColumnVectorGraphNativeSearchQueryNormInvalid, err)
	}
	scorer, err := r.prepareQuantizedScorer(queryMode, opts.QuantizedIndexName, query, queryInvNorm, scratch)
	if err != nil {
		recordColumnVectorGraphQuantizedAssetErrorStats(&setupStats, err)
		return nil, setupStats, err
	}
	setupStats.QuantizedScorerActive = 1
	if r.preparedSearch != nil && r.preparedSearch.ready() {
		setupStats.PreparedGraphSearchViews = 1
	}

	var stats columnVectorGraphNativeSearchStats
	columnVectorGraphNativeSearchStartWorkAccounting(&stats, opts.StatsMode.normalized())
	tileCap := len(ordinals)
	if tileCap > filteredVectorExactScoreTileSize {
		tileCap = filteredVectorExactScoreTileSize
	}
	if tileCap < 1 {
		tileCap = 1
	}
	if err := scratch.prepareHNSWSearchPack(rowCount, pack.Header.VectorStride, tileCap, topK, limit, 0, 0, 0); err != nil {
		return nil, setupStats, fmt.Errorf("collections: hnsw_search_pack_v1 quantized exact bitmap scratch prepare: %w", err)
	}
	scratch.hasAllowedOrdinals = false
	scratch.allowedOrdinals = nil
	scratch.tombstonedOrdinals = nil
	scratch.tombstonedDocIDs = nil
	scratch.tombstoneDocIDFn = nil

	var tileU32Buf [filteredVectorExactScoreTileSize]uint32
	var tileIntBuf [filteredVectorExactScoreTileSize]int
	var scoreBuf [filteredVectorExactScoreTileSize]float64
	rowCountU32 := uint32(rowCount)
	isHalfPrecision := scorer.kind == columnVectorGraphQuantizedScorerKindFloat16 || scorer.kind == columnVectorGraphQuantizedScorerKindBFloat16
	isFP8E4M3 := scorer.kind == columnVectorGraphQuantizedScorerKindFP8E4M3
	isSQ4 := scorer.kind == columnVectorGraphQuantizedScorerKindSQ4
	for start := 0; start < len(ordinals); start += filteredVectorExactScoreTileSize {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		end := start + filteredVectorExactScoreTileSize
		if end > len(ordinals) {
			end = len(ordinals)
		}
		if isHalfPrecision || isFP8E4M3 || isSQ4 {
			tile := tileU32Buf[:0]
			for _, ord := range ordinals[start:end] {
				if ord < rowCountU32 {
					tile = append(tile, ord)
				}
			}
			if len(tile) == 0 {
				continue
			}
			var scores []float64
			var err error
			if isFP8E4M3 {
				scores, err = scorer.fp8E4M3.scoreRowIDsPrevalidated(tile, scoreBuf[:len(tile)], scratch, &stats)
			} else if isSQ4 {
				scores, err = scorer.sq4.scoreRowIDsPrevalidated(tile, scoreBuf[:len(tile)], scratch, &stats)
			} else {
				scores, err = scorer.halfPrecision.scoreRowIDsPrevalidated(tile, scoreBuf[:len(tile)], scratch, &stats)
			}
			if err != nil {
				return nil, stats, err
			}
			for i, ord := range tile {
				scratch.insertTop(limit, columnVectorGraphSearchCandidate{
					ordinal: int(ord),
					score:   scores[i],
				})
			}
		} else {
			tile := tileIntBuf[:0]
			for _, ord := range ordinals[start:end] {
				if ord < rowCountU32 {
					tile = append(tile, int(ord))
				}
			}
			if len(tile) == 0 {
				continue
			}
			scores, err := scorer.scoreOrdinals(tile, scoreBuf[:len(tile)], scratch, &stats)
			if err != nil {
				return nil, stats, err
			}
			for i, ord := range tile {
				scratch.insertTop(limit, columnVectorGraphSearchCandidate{
					ordinal: ord,
					score:   scores[i],
				})
			}
		}
	}
	stats.Candidates = uint64(len(ordinals))
	stats.CandidateRows = uint64(len(ordinals))
	columnVectorGraphApplyQuantizedPreparedTraversalSetupStats(&stats, setupStats)
	r.populateScalarU8PreparedTraversalSearchStats(&stats)

	if len(scratch.top) == 0 {
		return nil, stats, nil
	}
	scratch.results = scratch.results[:0]
	if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly {
		scratch.retainTopBestFirst(topK)
		if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
			return nil, stats, err
		}
		return scratch.results, stats, nil
	}
	scratch.retainTopBestFirst(limit)
	if err := pack.exactRerankPreparedTraversalRowIDCandidates(query, topK, limit, opts.ScoreBatchMode, scratch, &stats); err != nil {
		return nil, stats, err
	}
	if len(scratch.top) == 0 {
		return scratch.results, stats, nil
	}
	if err := pack.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}
