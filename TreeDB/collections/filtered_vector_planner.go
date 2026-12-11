package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
)

type filteredVectorSearchPooledScratch struct {
	searchScratch columnVectorGraphNativeSearchScratch
	ordinals      []uint32
	bitmap        []uint64
}

var filteredVectorSearchScratchPool = sync.Pool{
	New: func() any { return &filteredVectorSearchPooledScratch{} },
}

const (
	filteredVectorExactBitmapMaxDocs        = 4096
	filteredVectorExactBitmapCostMaxDocs    = 32768
	filteredVectorExactBitmapQuantMaxBytes  = 8 << 20  // 8 MiB contiguous quantized SIMD scan budget
	filteredVectorExactBitmapExactMaxBytes  = 16 << 20 // 16 MiB contiguous FP32 SIMD scan budget
	filteredVectorExactBitmapByteCapMaxDocs = 131072
	filteredVectorBitmapGatedHNSWCostRatio  = 8
	filteredVectorBitmapGatedMaxSelect      = 0.35
	filteredVectorBitmapGatedMinSelect      = 0.02
	filteredVectorOversampleFactor          = 1.75
	filteredVectorMaxBoundedEfSearch        = 4096
	filteredVectorExactScoreTileSize        = 256
)

// filteredVectorExactBitmapThresholdForTest overrides the 4096 exact-bitmap
// threshold only inside package tests when non-zero.
var filteredVectorExactBitmapThresholdForTest int

func filteredVectorExactBitmapThreshold() int {
	if filteredVectorExactBitmapThresholdForTest > 0 {
		return filteredVectorExactBitmapThresholdForTest
	}
	return filteredVectorExactBitmapMaxDocs
}

type filteredVectorPlan struct {
	route             FilteredVectorRoute
	effectiveEfSearch int
	oversampleTopK    int
	selectivity       float64
}

// planFilteredVectorRoute selects one of three cost-based execution routes for
// filtered ANN search given M eligible live vectors out of N total live vectors:
//  1. FilteredVectorRouteExactBitmap when M == 0, M <= threshold, N <= threshold,
//     or when s <= 0.35 and scanning M vectors in SIMD ExactBitmap batches costs
//     less than expanding effectiveEfSearch HNSW nodes (M <= min(32768, 8*ef)).
//  2. FilteredVectorRouteBitmapGatedHNSW when M > exact cost crossover and s <= 0.35.
//  3. FilteredVectorRouteOversampledPostFilter when M > threshold and s > 0.35.
func filteredVectorScoreBytesPerVec(def VectorIndexDefinition, queryMode columnVectorGraphNativeSearchQueryMode, quantizedIndexName string) (bytesPerVec int, quantized bool) {
	dims := def.Dimensions
	if dims <= 0 {
		return 0, false
	}
	if !queryMode.quantized() {
		return dims * 4, false
	}
	qdef, ok := findQuantizedVectorIndex(def, quantizedIndexName)
	if !ok && quantizedIndexName == "" && len(def.QuantizedIndexes) == 1 {
		qdef = def.QuantizedIndexes[0]
		ok = true
	}
	if !ok {
		return dims * 4, false
	}
	switch qdef.Codec {
	case QuantizedVectorCodecScalarU8, QuantizedVectorCodecFP8E4M3:
		return dims, true
	case QuantizedVectorCodecFloat16, QuantizedVectorCodecBFloat16:
		return dims * 2, true
	case QuantizedVectorCodecSQ4:
		b := (dims + 1) / 2
		if b < 4 {
			b = 4
		}
		return b, true
	case QuantizedVectorCodecRaBitQ1BitFastScan, "rabitq_1bit", "brq_1bit":
		b := (dims + 7) / 8
		if b < 4 {
			b = 4
		}
		return b, true
	default:
		return dims, true
	}
}

func planFilteredVectorRoute(eligibleCount, totalLiveCount, topK, baseEfSearch int) filteredVectorPlan {
	return planFilteredVectorRouteForScoreBytes(eligibleCount, totalLiveCount, topK, baseEfSearch, 0, false)
}

func planFilteredVectorRouteForScoreBytes(eligibleCount, totalLiveCount, topK, baseEfSearch, scoreBytesPerVec int, quantized bool) filteredVectorPlan {
	if baseEfSearch < topK {
		baseEfSearch = topK
	}
	if eligibleCount <= 0 || totalLiveCount <= 0 {
		return filteredVectorPlan{
			route: FilteredVectorRouteExactBitmap,
		}
	}
	threshold := filteredVectorExactBitmapThreshold()
	s := float64(eligibleCount) / float64(totalLiveCount)
	if s > 1 {
		s = 1
	}
	if eligibleCount <= threshold || totalLiveCount <= threshold {
		return filteredVectorPlan{
			route:       FilteredVectorRouteExactBitmap,
			selectivity: s,
		}
	}
	if s <= filteredVectorBitmapGatedMaxSelect {
		denom := s
		if denom < filteredVectorBitmapGatedMinSelect {
			denom = filteredVectorBitmapGatedMinSelect
		}
		base := baseEfSearch
		if topK > base {
			base = topK
		}
		// In BitmapGatedHNSW, scratch.top retains ONLY allowed ordinals while
		// disallowed neighbors remain on the frontier for graph connectivity.
		// Consequently, holding ef = base allowed candidates in scratch.top
		// already expands ~base/s total graph nodes; scaling ef by 1/s again
		// would inflate total graph work by 1/s^2 (100x at 10% selectivity).
		estimatedExpanded := int(math.Ceil(float64(base) / denom))
		if estimatedExpanded > filteredVectorMaxBoundedEfSearch {
			estimatedExpanded = filteredVectorMaxBoundedEfSearch
		}
		if estimatedExpanded > totalLiveCount {
			estimatedExpanded = totalLiveCount
		}
		if filteredVectorExactBitmapThresholdForTest == 0 {
			exactCostLimit := estimatedExpanded * filteredVectorBitmapGatedHNSWCostRatio
			if exactCostLimit > filteredVectorExactBitmapCostMaxDocs {
				exactCostLimit = filteredVectorExactBitmapCostMaxDocs
			}
			if scoreBytesPerVec > 0 {
				var byteBudgetDocs int
				if quantized {
					byteBudgetDocs = filteredVectorExactBitmapQuantMaxBytes / scoreBytesPerVec
					if byteBudgetDocs > filteredVectorExactBitmapByteCapMaxDocs {
						byteBudgetDocs = filteredVectorExactBitmapByteCapMaxDocs
					}
				} else {
					byteBudgetDocs = filteredVectorExactBitmapExactMaxBytes / scoreBytesPerVec
					if byteBudgetDocs > filteredVectorExactBitmapCostMaxDocs {
						byteBudgetDocs = filteredVectorExactBitmapCostMaxDocs
					}
				}
				if byteBudgetDocs > exactCostLimit {
					exactCostLimit = byteBudgetDocs
				}
			}
			if eligibleCount <= exactCostLimit {
				return filteredVectorPlan{
					route:       FilteredVectorRouteExactBitmap,
					selectivity: s,
				}
			}
		}
		ef := base
		if ef > filteredVectorMaxBoundedEfSearch {
			ef = filteredVectorMaxBoundedEfSearch
		}
		if ef > totalLiveCount {
			ef = totalLiveCount
		}
		return filteredVectorPlan{
			route:             FilteredVectorRouteBitmapGatedHNSW,
			effectiveEfSearch: ef,
			selectivity:       s,
		}
	}
	scaled := int(math.Ceil((float64(topK) / s) * filteredVectorOversampleFactor))
	ef := max(baseEfSearch, scaled)
	if ef > filteredVectorMaxBoundedEfSearch {
		ef = filteredVectorMaxBoundedEfSearch
	}
	if ef > totalLiveCount {
		ef = totalLiveCount
	}
	oversampleTopK := ef
	if oversampleTopK < topK {
		oversampleTopK = topK
	}
	if oversampleTopK > totalLiveCount {
		oversampleTopK = totalLiveCount
	}
	return filteredVectorPlan{
		route:             FilteredVectorRouteOversampledPostFilter,
		effectiveEfSearch: ef,
		oversampleTopK:    oversampleTopK,
		selectivity:       s,
	}
}

func sortedDocIDSetContains(set SortedDocIDSet, id []byte) bool {
	if len(set.IDs) == 0 {
		return false
	}
	idx := sort.Search(len(set.IDs), func(i int) bool {
		return bytes.Compare(set.IDs[i], id) >= 0
	})
	return idx < len(set.IDs) && bytes.Equal(set.IDs[idx], id)
}

func sortedDocIDSetFromHybridScalarIDs(allowSet hybridScalarIDs) SortedDocIDSet {
	if !allowSet.present() || allowSet.len() == 0 {
		return SortedDocIDSet{}
	}
	ids := make([][]byte, 0, allowSet.len())
	allowSet.all(func(key string) bool {
		ids = append(ids, []byte(key))
		return true
	})
	return NewSortedDocIDSet(ids)
}

func buildFilteredOrdinalBitset(rowCount int, ordinals []uint32) []uint64 {
	if rowCount <= 0 || len(ordinals) == 0 {
		return nil
	}
	bits := make([]uint64, (rowCount+63)>>6)
	for _, ord := range ordinals {
		idx := int(ord)
		if idx >= 0 && idx < rowCount {
			bits[idx>>6] |= uint64(1) << (uint(idx) & 63)
		}
	}
	return bits
}

// scoreAllowedOrdinalsExact scores ONLY the provided base ordinals using the
// pack SIMD batch kernels (scoreRowIDs) with zero HNSW graph hops and 100%
// recall across Cosine, L2, and InnerProduct metrics.
func (v *columnHNSWSearchPackPreparedView) scoreAllowedOrdinalsExact(
	ctx context.Context,
	query []float32,
	ordinals []uint32,
	topK int,
	scoreBatchMode columnVectorGraphScoreBatchMode,
	statsMode columnVectorGraphNativeSearchStatsMode,
	scratch *columnVectorGraphNativeSearchScratch,
) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	var stats columnVectorGraphNativeSearchStats
	if v == nil {
		return nil, stats, errColumnHNSWSearchPackSearchUnavailable
	}
	switch status := v.fastStatus(""); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return nil, stats, columnHNSWSearchPackStatusError(status)
	}
	if scratch == nil {
		return nil, stats, errColumnVectorGraphNativeSearchScratchRequired
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	if topK < 0 {
		return nil, stats, errColumnVectorGraphNativeSearchTopKNegative
	}
	if len(query) != v.Header.Dimensions {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 exact bitmap query dims=%d want %d: %w", len(query), v.Header.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	if topK == 0 || len(ordinals) == 0 || v.Header.Rows == 0 {
		return nil, stats, nil
	}
	if topK > len(ordinals) {
		topK = len(ordinals)
	}
	columnVectorGraphNativeSearchStartWorkAccounting(&stats, statsMode.normalized())
	tileCap := len(ordinals)
	if tileCap > filteredVectorExactScoreTileSize {
		tileCap = filteredVectorExactScoreTileSize
	}
	if tileCap < 1 {
		tileCap = 1
	}
	if err := scratch.prepareHNSWSearchPack(v.Header.Rows, v.Header.VectorStride, tileCap, topK, topK, 0, 0, 0); err != nil {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 exact bitmap scratch prepare: %w", err)
	}
	// ordinals is already the pre-filtered live set; clear any residual filter/tombstone hooks.
	scratch.hasAllowedOrdinals = false
	scratch.allowedOrdinals = nil
	scratch.tombstonedOrdinals = nil
	scratch.tombstonedDocIDs = nil
	scratch.tombstoneDocIDFn = nil
	normalizedQuery := scratch.scoreScratch.Float32Values[:v.Header.VectorStride]
	if err := v.prepareNormalizedQuery(ctx, query, false, normalizedQuery); err != nil {
		return nil, stats, err
	}

	var scoreBuf [filteredVectorExactScoreTileSize]float64
	var tileBuf [filteredVectorExactScoreTileSize]uint32
	rowCountU32 := uint32(v.Header.Rows)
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
		scores, err := v.scoreRowIDs(normalizedQuery, tile, scoreBuf[:len(tile)], scoreBatchMode, scratch, &stats)
		if err != nil {
			return nil, stats, err
		}
		for i, ord := range tile {
			score := scores[i]
			if math.IsNaN(score) || math.IsInf(score, 0) {
				continue
			}
			scratch.insertTop(topK, columnVectorGraphSearchCandidate{
				ordinal: int(ord),
				score:   score,
			})
		}
	}
	stats.Candidates = uint64(len(ordinals))
	stats.CandidateRows = uint64(len(ordinals))
	if len(scratch.top) == 0 {
		return nil, stats, nil
	}
	scratch.retainTopBestFirst(topK)
	if err := v.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}

// searchFiltered3Route executes the 3-route cost-based filtered ANN search
// directly against a prepared hnsw_search_pack view.
func (v *columnHNSWSearchPackPreparedView) searchFiltered3Route(
	ctx context.Context,
	query []float32,
	opts columnVectorGraphNativeSearchOptions,
	eligibleOrdinals []uint32,
	allowBitmap []uint64,
	totalLiveCount int,
	scratch *columnVectorGraphNativeSearchScratch,
) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, FilteredVectorRoute, int, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, columnVectorGraphNativeSearchStats{}, FilteredVectorRouteExactBitmap, 0, 0, err
	}
	baseEf := opts.EfSearch
	if baseEf <= 0 {
		baseEf = v.Header.EfSearch
	}
	if baseEf < opts.TopK {
		baseEf = opts.TopK
	}
	M := len(eligibleOrdinals)
	if totalLiveCount <= 0 {
		totalLiveCount = v.Header.Rows
	}
	plan := planFilteredVectorRoute(M, totalLiveCount, opts.TopK, baseEf)
	if M == 0 || opts.TopK == 0 {
		return nil, columnVectorGraphNativeSearchStats{}, FilteredVectorRouteExactBitmap, 0, 0, nil
	}

	switch plan.route {
	case FilteredVectorRouteExactBitmap:
		res, st, err := v.scoreAllowedOrdinalsExact(ctx, query, eligibleOrdinals, opts.TopK, opts.ScoreBatchMode, opts.StatsMode, scratch)
		return res, st, FilteredVectorRouteExactBitmap, 0, 0, err

	case FilteredVectorRouteBitmapGatedHNSW:
		gatedOpts := opts
		gatedOpts.EfSearch = plan.effectiveEfSearch
		gatedOpts.AllowedOrdinals = allowBitmap
		gatedOpts.HasAllowedOrdinals = true
		res, st, err := v.searchCosineWithContext(ctx, query, gatedOpts, scratch)
		if err != nil {
			return nil, st, FilteredVectorRouteBitmapGatedHNSW, plan.effectiveEfSearch, 0, err
		}
		target := min(opts.TopK, M)
		if len(res) < target {
			topUpRes, topUpSt, topUpErr := v.scoreAllowedOrdinalsExact(ctx, query, eligibleOrdinals, opts.TopK, opts.ScoreBatchMode, opts.StatsMode, scratch)
			if topUpErr != nil {
				return nil, st, FilteredVectorRouteBitmapGatedHNSW, plan.effectiveEfSearch, 1, topUpErr
			}
			st.Candidates += topUpSt.Candidates
			st.ScoreBatchCandidates += topUpSt.ScoreBatchCandidates
			return topUpRes, st, FilteredVectorRouteBitmapGatedHNSW, plan.effectiveEfSearch, 1, nil
		}
		return res, st, FilteredVectorRouteBitmapGatedHNSW, plan.effectiveEfSearch, 0, nil

	default: // FilteredVectorRouteOversampledPostFilter
		overOpts := opts
		overOpts.TopK = plan.oversampleTopK
		overOpts.EfSearch = plan.effectiveEfSearch
		overOpts.AllowedOrdinals = nil
		overOpts.HasAllowedOrdinals = false
		rawRes, st, err := v.searchCosineWithContext(ctx, query, overOpts, scratch)
		if err != nil {
			return nil, st, FilteredVectorRouteOversampledPostFilter, plan.effectiveEfSearch, 0, err
		}
		surviving := rawRes[:0]
		for _, item := range rawRes {
			if onlineBitsetContains(allowBitmap, item.Ordinal) {
				surviving = append(surviving, item)
				if len(surviving) >= opts.TopK {
					break
				}
			}
		}
		target := min(opts.TopK, M)
		if len(surviving) >= target {
			return surviving, st, FilteredVectorRouteOversampledPostFilter, plan.effectiveEfSearch, 0, nil
		}
		// Seamless top-up via Route 2 (BitmapGatedHNSW). Because scratch.top
		// retains only allowed ordinals, baseEf already expands ~baseEf/s nodes.
		gatedEf := max(plan.effectiveEfSearch, max(baseEf, opts.TopK))
		if gatedEf > filteredVectorMaxBoundedEfSearch {
			gatedEf = filteredVectorMaxBoundedEfSearch
		}
		if gatedEf > v.Header.Rows {
			gatedEf = v.Header.Rows
		}
		gatedOpts := opts
		gatedOpts.EfSearch = gatedEf
		gatedOpts.AllowedOrdinals = allowBitmap
		gatedOpts.HasAllowedOrdinals = true
		gatedRes, gatedSt, gatedErr := v.searchCosineWithContext(ctx, query, gatedOpts, scratch)
		if gatedErr != nil {
			return nil, st, FilteredVectorRouteOversampledPostFilter, plan.effectiveEfSearch, 1, gatedErr
		}
		st.Candidates += gatedSt.Candidates
		st.Edges += gatedSt.Edges
		st.VisitedEdges += gatedSt.VisitedEdges
		st.ScoreBatchCandidates += gatedSt.ScoreBatchCandidates
		if len(gatedRes) >= target {
			return gatedRes, st, FilteredVectorRouteOversampledPostFilter, plan.effectiveEfSearch, 1, nil
		}
		// Final safety top-up via Route 1 (ExactBitmap) so filtered ANN never starves topK.
		exactRes, exactSt, exactErr := v.scoreAllowedOrdinalsExact(ctx, query, eligibleOrdinals, opts.TopK, opts.ScoreBatchMode, opts.StatsMode, scratch)
		if exactErr != nil {
			return nil, st, FilteredVectorRouteOversampledPostFilter, plan.effectiveEfSearch, 1, exactErr
		}
		st.Candidates += exactSt.Candidates
		st.ScoreBatchCandidates += exactSt.ScoreBatchCandidates
		return exactRes, st, FilteredVectorRouteOversampledPostFilter, plan.effectiveEfSearch, 1, nil
	}
}

func normalizeSortedDocIDSet(allowSet SortedDocIDSet) SortedDocIDSet {
	if len(allowSet.IDs) <= 1 {
		return allowSet
	}
	for i := 1; i < len(allowSet.IDs); i++ {
		if bytes.Compare(allowSet.IDs[i-1], allowSet.IDs[i]) >= 0 {
			return NewSortedDocIDSet(allowSet.IDs)
		}
	}
	return allowSet
}

func (v *columnHNSWSearchPackPreparedView) eligibleOrdinalsForHybridScalarIDs(allowSet hybridScalarIDs, tombstones []uint64) ([]uint32, []uint64) {
	return v.resolveHybridScalarIDs(allowSet, tombstones)
}

// rlsVectorAfterAllowSetTestHook is an optional test-only hook invoked between
// RLS allow-set construction and filtered vector execution so tests can
// deterministically exercise concurrent tenant reassignment.
var rlsVectorAfterAllowSetTestHook func()

func (c *Collection) searchVectorIndexFilteredWithRLS(ctx context.Context, opts VectorIndexSearchOptions, p Principal, policy RLSPolicy, candidateSet *SortedDocIDSet) (VectorIndexSearchResponse, error) {
	const maxRLSAttempts = 3
	for attempt := 0; attempt < maxRLSAttempts; attempt++ {
		beforeTok, tokErr := c.CaptureStateToken()
		if tokErr != nil {
			return VectorIndexSearchResponse{IndexName: opts.IndexName}, tokErr
		}
		rlsAllowSet, buildErr := c.buildRLSAllowedDocIDSet(ctx, p, policy, candidateSet)
		if buildErr != nil {
			return VectorIndexSearchResponse{}, buildErr
		}
		if hook := rlsVectorAfterAllowSetTestHook; hook != nil {
			hook()
		}
		resp, searchErr := c.searchVectorIndexFilteredUnchecked(ctx, opts, rlsAllowSet)
		if searchErr != nil {
			return resp, searchErr
		}
		afterTok, tokErr := c.CaptureStateToken()
		if tokErr != nil {
			return VectorIndexSearchResponse{IndexName: opts.IndexName}, tokErr
		}
		if beforeTok.Available() && afterTok.Available() && beforeTok == afterTok {
			return resp, nil
		}
	}
	return VectorIndexSearchResponse{IndexName: opts.IndexName}, ErrVectorIndexSnapshotMismatch
}

// SearchVectorIndexFiltered executes a 3-route cost-based filtered ANN search
// restricted to allowSet across base column_graph/hnsw_search_pack rows and the
// online delta buffer. It supports Cosine, L2, and InnerProduct metrics across
// json, template-v1, and bson collections.
func (c *Collection) SearchVectorIndexFiltered(ctx context.Context, opts VectorIndexSearchOptions, allowSet SortedDocIDSet) (VectorIndexSearchResponse, error) {
	if c == nil {
		return VectorIndexSearchResponse{}, errCollectionNil
	}
	if ctx == nil {
		ctx = opts.Context
	}
	if c.RLSEnabled() {
		p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return VectorIndexSearchResponse{}, err
		}
		if !bypass {
			return c.searchVectorIndexFilteredWithRLS(ctx, opts, p, policy, &allowSet)
		}
	}
	return c.searchVectorIndexFilteredUnchecked(ctx, opts, allowSet)
}

func (c *Collection) searchVectorIndexFilteredUnchecked(ctx context.Context, opts VectorIndexSearchOptions, allowSet SortedDocIDSet) (VectorIndexSearchResponse, error) {
	return c.searchVectorIndexFilteredUncheckedWithPrepared(ctx, opts, allowSet, nil)
}

func (c *Collection) searchVectorIndexFilteredUncheckedWithPrepared(ctx context.Context, opts VectorIndexSearchOptions, allowSet SortedDocIDSet, preparedFilter *PreparedVectorOrdinalFilter) (VectorIndexSearchResponse, error) {
	if c == nil {
		return VectorIndexSearchResponse{}, errCollectionNil
	}
	if ctx == nil {
		ctx = opts.Context
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return VectorIndexSearchResponse{}, err
	}
	if err := validateVectorIndexSearchRequest(opts.TopK, opts.EfSearch); err != nil {
		return VectorIndexSearchResponse{}, err
	}
	if !opts.IncludeDocuments && documentFetchOptionsHasProjection(opts.DocumentFetchOptions) {
		return VectorIndexSearchResponse{}, errors.New("collections: vector index document projection requires IncludeDocuments")
	}
	if opts.Filter != nil || opts.IndexRangeFilter != nil || opts.DeclaredScalarFilter != nil || opts.FetchMultiplier != 0 || opts.ExactFilterMaxDocs != 0 || opts.DisableExactFallback {
		return VectorIndexSearchResponse{}, fmt.Errorf("%w: vector index %q filtered search does not support Filter, IndexRangeFilter, DeclaredScalarFilter, FetchMultiplier, ExactFilterMaxDocs, or DisableExactFallback alongside AllowedDocIDs", ErrVectorIndexSearchUnavailable, opts.IndexName)
	}
	opts.Context = ctx
	opts.AllowedDocIDs = nil

	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil {
		return VectorIndexSearchResponse{}, err
	}

	// Ordinary native JSON column_graph path (exact mode).
	if c.nativeJSON != nil && c.typedGraphServingPolicy() == nil && !queryMode.quantized() {
		return c.searchNativeVectorFilteredOwned(ctx, opts, normalizeSortedDocIDSet(allowSet))
	}

	statsMode, err := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
	if err != nil {
		return VectorIndexSearchResponse{}, err
	}

	var beforeDocTok CollectionStateToken
	if opts.IncludeDocuments && len(allowSet.IDs) > 0 {
		var tokErr error
		beforeDocTok, tokErr = c.CaptureStateToken()
		if tokErr != nil {
			return VectorIndexSearchResponse{IndexName: opts.IndexName}, tokErr
		}
	}

	onlineSnap, status, onlineErr := c.onlineVectorSnapshot(opts.IndexName)
	if onlineErr != nil {
		return VectorIndexSearchResponse{
			IndexName: opts.IndexName,
			Strategy:  status.Strategy,
			Status:    status,
		}, onlineErr
	}
	if onlineSnap != nil && onlineSnap.overflowed {
		return VectorIndexSearchResponse{
			IndexName: opts.IndexName,
			Strategy:  status.Strategy,
			Status:    status,
		}, ErrVectorIndexSearchUnavailable
	}
	var def VectorIndexDefinition
	var hasBaseGraph bool
	if onlineSnap != nil {
		def = onlineSnap.def
		hasBaseGraph = onlineSnap.baseGraphGeneration != 0 && onlineSnap.baseRowCount > 0
	} else if status.Loaded {
		if columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
			if resp, handled, rErr := c.trySearchVectorIndexRemoteDemandPaged(ctx, opts, &allowSet); handled {
				return resp, rErr
			}
		}
		if queryMode.quantized() || columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
			if prepared, _, acquireStats, pErr := c.acquireCollectionVectorIndexPreparedSearch(opts); pErr == nil {
				resp, fErr := prepared.searchFiltered(ctx, opts, allowSet, preparedFilter)
				acquireStats.apply(&resp.Stats)
				if fErr == nil {
					return resp, nil
				}
				if !errors.Is(fErr, ErrVectorIndexSearchUnavailable) && !errors.Is(fErr, errColumnHNSWSearchPackPreparedViewClosed) {
					return resp, fErr
				}
				c.invalidateCollectionVectorIndexPreparedSearch(collectionVectorIndexPreparedSearchCacheSlotForOptions(opts, queryMode), prepared)
			}
			if queryMode.quantized() {
				searcher, sErr := c.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: opts.IndexName})
				if sErr != nil {
					return VectorIndexSearchResponse{IndexName: opts.IndexName, Strategy: status.Strategy, Status: status}, sErr
				}
				defer func() { _ = searcher.Close() }()
				var filter *VectorIndexOrdinalFilter
				if preparedFilter != nil && searcher.reader != nil && searcher.reader.hnswSearchPack != nil {
					compiled := preparedFilter.resolveForPack(searcher.reader.hnswSearchPack, nil)
					filter = &compiled.filter
				} else {
					var fErr error
					filter, fErr = searcher.CompileOrdinalFilter(allowSet)
					if fErr != nil {
						return VectorIndexSearchResponse{IndexName: opts.IndexName, Strategy: status.Strategy, Status: status}, fErr
					}
				}
				return searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
					Query:                     opts.Query,
					QueryMode:                 opts.QueryMode,
					QuantizedIndexName:        opts.QuantizedIndexName,
					QuantizedRerankCandidates: opts.QuantizedRerankCandidates,
					TopK:                      opts.TopK,
					EfSearch:                  opts.EfSearch,
					IncludeDocuments:          opts.IncludeDocuments,
					DocumentFetchOptions:      opts.DocumentFetchOptions,
					StatsMode:                 opts.StatsMode,
					scoreBatchMode:            opts.scoreBatchMode,
				}, filter)
			}
		}
		defs, _ := c.currentVectorIndexDefinitions()
		foundDef, ok := findVectorIndex(defs, opts.IndexName)
		if !ok {
			return VectorIndexSearchResponse{IndexName: opts.IndexName, Strategy: status.Strategy, Status: status}, ErrIndexNotFound
		}
		def = foundDef
		hasBaseGraph = true
	} else {
		return VectorIndexSearchResponse{
			IndexName: opts.IndexName,
			Strategy:  status.Strategy,
			Status:    status,
		}, ErrVectorIndexSearchUnavailable
	}
	if bufferedNonColumnJSONNeedsReconstruction(c.currentMeta()) && c.typedGraphServingPolicy() == nil && !hasBaseGraph {
		return VectorIndexSearchResponse{
			IndexName: opts.IndexName,
			Strategy:  status.Strategy,
			Status:    status,
		}, ErrVectorIndexSearchUnavailable
	}

	if queryMode.quantized() {
		if _, declared := findQuantizedVectorIndex(def, opts.QuantizedIndexName); !declared {
			return VectorIndexSearchResponse{
				IndexName: opts.IndexName,
				Strategy:  def.Strategy,
				Status:    status,
			}, fmt.Errorf("%w: quantized vector index %q is not declared on %q", ErrVectorIndexSearchUnavailable, opts.QuantizedIndexName, def.Name)
		}
	}

	// Validate query vector and metric even when M == 0 so invalid queries fail closed.
	if len(opts.Query) == 0 {
		return VectorIndexSearchResponse{}, errors.New("collections: vector query cannot be empty")
	}
	if len(opts.Query) != def.Dimensions {
		return VectorIndexSearchResponse{}, fmt.Errorf("collections: vector query dimension=%d want %d", len(opts.Query), def.Dimensions)
	}
	if err := validateFloat32Vector(opts.Query); err != nil {
		return VectorIndexSearchResponse{}, fmt.Errorf("collections: vector query: %w", err)
	}
	if def.Metric == VectorMetricCosine {
		if _, err := columnVectorGraphInvNorm(opts.Query); err != nil {
			return VectorIndexSearchResponse{}, fmt.Errorf("collections: cosine vector query: %w", err)
		}
	}

	baseEf := opts.EfSearch
	if baseEf <= 0 {
		baseEf = def.EfSearch
	}
	if baseEf < opts.TopK {
		baseEf = opts.TopK
	}

	resp := VectorIndexSearchResponse{
		IndexName: def.Name,
		Strategy:  def.Strategy,
		Path:      VectorIndexSearchPathOnlineHybridHNSW,
		Status: VectorIndexStatus{
			Name:     def.Name,
			Strategy: def.Strategy,
			State:    VectorIndexStateColumnGraphLoaded,
			Loaded:   true,
		},
	}
	allowDocFn := func(docID []byte) bool {
		return sortedDocIDSetContains(allowSet, docID)
	}

	// When IncludeDocuments is requested, bind both base-pack scoring and
	// document materialization to the same CollectionReadView snapshot so a
	// concurrent document update cannot pair a newer document with an older score.
	var readView *CollectionReadView
	closeReadView := func() {
		if readView != nil {
			_ = readView.Close()
			readView = nil
		}
	}
	defer closeReadView()

	// Open base hnsw_search_pack (when a base generation exists) and verify its
	// generation matches onlineSnap.baseGraphGeneration before applying tombstones
	// or delta exclusions. Retry briefly if a concurrent compaction/rebuild rotated
	// the base graph between onlineVectorSnapshot and AcquireSnapshot.
	var pack *columnHNSWSearchPackPreparedView
	if hasBaseGraph && len(allowSet.IDs) > 0 {
		for attempt := 0; attempt < 3; attempt++ {
			var snap *backenddb.Snapshot
			var ownsSnap bool
			if opts.IncludeDocuments {
				var rvErr error
				readView, rvErr = c.openCollectionReadViewUnchecked()
				if rvErr != nil {
					return resp, rvErr
				}
				snap = readView.snapshot
			}
			if snap == nil {
				snap = c.db.AcquireSnapshot()
				if snap == nil {
					return resp, backenddb.ErrClosed
				}
				ownsSnap = true
			}
			var openedGen uint64
			var packOK bool
			pack, openedGen, packOK = c.openOnlineBaseHNSWSearchPackAtSnapshot(def, snap)
			if ownsSnap {
				_ = snap.Close()
			}
			if !packOK || pack == nil {
				return resp, ErrVectorIndexSearchUnavailable
			}
			stateAligned := true
			if opts.IncludeDocuments {
				afterDocTok, tokErr := c.CaptureStateToken()
				if tokErr != nil {
					_ = pack.Close()
					return resp, tokErr
				}
				stateAligned = beforeDocTok.Available() && afterDocTok.Available() && beforeDocTok == afterDocTok
			}
			if (onlineSnap == nil || openedGen == onlineSnap.baseGraphGeneration) && stateAligned {
				break
			}
			_ = pack.Close()
			pack = nil
			closeReadView()
			if attempt == 2 {
				return resp, ErrVectorIndexSnapshotMismatch
			}
			if opts.IncludeDocuments {
				var tokErr error
				beforeDocTok, tokErr = c.CaptureStateToken()
				if tokErr != nil {
					return resp, tokErr
				}
			}
			refreshed, refreshedStatus, rErr := c.onlineVectorSnapshot(opts.IndexName)
			if rErr != nil {
				return VectorIndexSearchResponse{
					IndexName: opts.IndexName,
					Strategy:  refreshedStatus.Strategy,
					Status:    refreshedStatus,
				}, rErr
			}
			if refreshed != nil && refreshed.overflowed {
				return VectorIndexSearchResponse{
					IndexName: opts.IndexName,
					Strategy:  refreshedStatus.Strategy,
					Status:    refreshedStatus,
				}, ErrVectorIndexSearchUnavailable
			}
			onlineSnap = refreshed
			status = refreshedStatus
			if onlineSnap != nil {
				def = onlineSnap.def
				hasBaseGraph = onlineSnap.baseGraphGeneration != 0 && onlineSnap.baseRowCount > 0
			} else if status.Loaded {
				hasBaseGraph = true
			} else {
				return VectorIndexSearchResponse{
					IndexName: opts.IndexName,
					Strategy:  status.Strategy,
					Status:    status,
				}, ErrVectorIndexSearchUnavailable
			}
			if !hasBaseGraph {
				break
			}
			if attempt == 2 {
				return resp, ErrVectorIndexSnapshotMismatch
			}
		}
		if pack != nil {
			defer func() { _ = pack.Close() }()
		}
	} else if opts.IncludeDocuments && len(allowSet.IDs) > 0 {
		for attempt := 0; attempt < 3; attempt++ {
			var rvErr error
			readView, rvErr = c.openCollectionReadViewUnchecked()
			if rvErr != nil {
				return resp, rvErr
			}
			afterDocTok, tokErr := c.CaptureStateToken()
			if tokErr != nil {
				return resp, tokErr
			}
			if beforeDocTok.Available() && afterDocTok.Available() && beforeDocTok == afterDocTok {
				break
			}
			closeReadView()
			if attempt == 2 {
				return resp, ErrVectorIndexSnapshotMismatch
			}
			beforeDocTok, tokErr = c.CaptureStateToken()
			if tokErr != nil {
				return resp, tokErr
			}
			refreshed, refreshedStatus, rErr := c.onlineVectorSnapshot(opts.IndexName)
			if rErr != nil {
				return VectorIndexSearchResponse{
					IndexName: opts.IndexName,
					Strategy:  refreshedStatus.Strategy,
					Status:    refreshedStatus,
				}, rErr
			}
			if refreshed != nil && refreshed.overflowed {
				return VectorIndexSearchResponse{
					IndexName: opts.IndexName,
					Strategy:  refreshedStatus.Strategy,
					Status:    refreshedStatus,
				}, ErrVectorIndexSearchUnavailable
			}
			onlineSnap = refreshed
			status = refreshedStatus
			if onlineSnap != nil {
				def = onlineSnap.def
				hasBaseGraph = onlineSnap.baseGraphGeneration != 0 && onlineSnap.baseRowCount > 0
			}
			if hasBaseGraph {
				return resp, ErrVectorIndexSnapshotMismatch
			}
		}
	}

	if onlineSnap == nil {
		resp.Path = VectorIndexSearchPathColumnGraphNativeReader
	} else if !hasBaseGraph {
		resp.Path = VectorIndexSearchPathOnlineDelta
	}

	eligibleDeltaCount := 0
	if onlineSnap != nil && onlineSnap.delta != nil && onlineSnap.delta.liveCount > 0 && len(allowSet.IDs) > 0 {
		if preparedFilter == nil {
			allowSet = normalizeSortedDocIDSet(allowSet)
		}
		for slot := 0; slot < onlineSnap.delta.count; slot++ {
			if onlineSnap.delta.IsSlotDead(slot) {
				continue
			}
			if sortedDocIDSetContains(allowSet, onlineSnap.delta.docIDs[slot]) {
				eligibleDeltaCount++
			}
		}
	}

	// Resolve allowSet to eligible base ordinals in O(|allowSet|) via the pack's
	// lazily-cached pointer-free docID hash index (or reuse a generation-matched
	// PreparedVectorOrdinalFilter snapshot with zero per-query hashing).
	var eligibleBaseOrdinals []uint32
	var allowBitmap []uint64
	excludedDocIDs := onlineSnap.baseExcludedDocIDs()
	totalLive := onlineSnap.TotalLiveCount()
	if pack != nil && len(allowSet.IDs) > 0 {
		if onlineSnap == nil {
			totalLive = pack.Header.Rows
		}
		if preparedFilter != nil {
			compiled := preparedFilter.resolveForPack(pack, onlineSnap)
			eligibleBaseOrdinals = compiled.filter.ordinals
			allowBitmap = compiled.filter.bitmap
		} else {
			eligibleBaseOrdinals, allowBitmap = pack.resolveDocIDsInto(allowSet.IDs, onlineSnap.TombstoneBitset(), excludedDocIDs, nil, nil)
		}
	}

	M := len(eligibleBaseOrdinals) + eligibleDeltaCount
	resp.Stats.FilteredEligibleDocs = uint64(M)
	resp.Stats.FilteredTotalLiveVectors = uint64(totalLive)
	if M == 0 || opts.TopK == 0 {
		resp.Stats.FilteredRoute = FilteredVectorRouteExactBitmap
		return resp, nil
	}

	// Delta-only path when no base graph exists or no eligible base ordinals exist.
	if pack == nil || len(eligibleBaseOrdinals) == 0 {
		deltaResults, err := onlineSnap.ScoreDeltaFiltered(opts.Query, opts.TopK, allowDocFn)
		if err != nil {
			return resp, err
		}
		if opts.IncludeDocuments && len(deltaResults) > 0 {
			if err := c.populateFilteredVectorResultDocuments(ctx, readView, deltaResults, opts.DocumentFetchOptions); err != nil {
				return resp, err
			}
		}
		resp.Results = deltaResults
		resp.Stats.FilteredRoute = FilteredVectorRouteExactBitmap
		resp.Stats.Candidates = uint64(eligibleDeltaCount)
		resp.Stats.ColumnGraphDeltaScored = uint64(eligibleDeltaCount)
		return resp, nil
	}

	plan := planFilteredVectorRoute(M, totalLive, opts.TopK, baseEf)
	var scratch columnVectorGraphNativeSearchScratch
	searchOpts := columnVectorGraphNativeSearchOptions{
		Context:                   ctx,
		TopK:                      opts.TopK,
		EfSearch:                  baseEf,
		ScoreBatchMode:            opts.scoreBatchMode,
		StatsMode:                 statsMode,
		QueryMode:                 queryMode,
		QuantizedIndexName:        opts.QuantizedIndexName,
		QuantizedRerankCandidates: opts.QuantizedRerankCandidates,
		TombstonedOrdinals:        onlineSnap.TombstoneBitset(),
		TombstonedDocIDs:          excludedDocIDs,
	}

	var qView *onlineBaseQuantizedView
	var releaseQView func()
	if queryMode.quantized() {
		if _, metricErr := normalizeVectorMetric(def.Metric); metricErr != nil {
			return resp, fmt.Errorf("%w: column_graph %q quantized filtered search uses unsupported metric %q", ErrVectorIndexSearchUnavailable, def.Name, def.Metric)
		}
		var openStatus VectorIndexStatus
		var openedGen uint64
		var openErr error
		qView, releaseQView, openStatus, openedGen, openErr = c.acquireOnlineBaseQuantizedView(ctx, onlineSnap)
		if openErr != nil {
			if openStatus.Name != "" {
				resp.Status = openStatus
			}
			return resp, openErr
		}
		if qView == nil || openedGen != onlineSnap.baseGraphGeneration {
			if releaseQView != nil {
				releaseQView()
			}
			return resp, ErrVectorIndexSnapshotMismatch
		}
		defer releaseQView()
		if valErr := qView.reader.validateQuantizedNativeSearchOptions(queryMode, searchOpts); valErr != nil {
			resp.Stats = collectionVectorIndexPreparedQuantizedValidationStats(qView.reader, qView.routeStats, opts.QuantizedIndexName, queryMode)
			return resp, valErr
		}
	}
	usedOnlinePreparedQuantizedPack := false
	runGraphSearch := func(so columnVectorGraphNativeSearchOptions) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
		if so.QueryMode.quantized() && qView != nil {
			if so.QueryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
				if so.QuantizedRerankCandidates > 0 && so.QuantizedRerankCandidates < so.TopK {
					so.QuantizedRerankCandidates = so.TopK
				}
			}
			if u8Pack, ok := collectionScalarU8PreparedTraversalPackForReader(qView.reader, so.QueryMode, so.StatsMode, so.QuantizedIndexName); ok {
				usedOnlinePreparedQuantizedPack = true
				return qView.reader.SearchCosineScalarU8PreparedTraversal(u8Pack, opts.Query, so, &scratch)
			} else if hpPack, ok := collectionHalfPrecisionPreparedTraversalPackForReader(qView.reader, so.QueryMode, so.StatsMode, so.QuantizedIndexName); ok {
				usedOnlinePreparedQuantizedPack = true
				return qView.reader.SearchCosineHalfPrecisionPreparedTraversal(hpPack, opts.Query, so, &scratch)
			} else if fp8Pack, ok := collectionFP8E4M3PreparedTraversalPackForReader(qView.reader, so.QueryMode, so.StatsMode, so.QuantizedIndexName); ok {
				usedOnlinePreparedQuantizedPack = true
				return qView.reader.SearchCosineFP8E4M3PreparedTraversal(fp8Pack, opts.Query, so, &scratch)
			} else if sq4Pack, ok := collectionSQ4PreparedTraversalPackForReader(qView.reader, so.QueryMode, so.StatsMode, so.QuantizedIndexName); ok {
				usedOnlinePreparedQuantizedPack = true
				return qView.reader.SearchCosineSQ4PreparedTraversal(sq4Pack, opts.Query, so, &scratch)
			} else if qView.reader.rabitqHNSWSearchPackPreparedRouteEligible(so.QueryMode, so.QuantizedIndexName, so.StatsMode) {
				usedOnlinePreparedQuantizedPack = true
				return qView.reader.searchRabitQCosinePreparedHNSWPack(opts.Query, so, &scratch)
			} else if qView.reader.brqHNSWSearchPackPreparedRouteEligible(so.QueryMode, so.QuantizedIndexName, so.StatsMode) {
				usedOnlinePreparedQuantizedPack = true
				return qView.reader.searchBRQCosinePreparedHNSWPack(opts.Query, so, &scratch)
			}
			return qView.reader.SearchCosine(opts.Query, so, &scratch)
		}
		return pack.searchCosineWithContext(ctx, opts.Query, so, &scratch)
	}

	var rawBase []columnVectorGraphNativeSearchResult
	var searchStats columnVectorGraphNativeSearchStats
	var topUp uint64

	runExactBitmap := func() ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
		if queryMode.quantized() && qView != nil {
			rerankLim := searchOpts.QuantizedRerankCandidates
			if rerankLim == 0 {
				rerankLim = max(searchOpts.EfSearch, opts.TopK)
			}
			if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly || len(eligibleBaseOrdinals) > rerankLim {
				if qPack, ok := collectionQuantizedPreparedTraversalPackForReader(qView.reader, queryMode, statsMode, opts.QuantizedIndexName); ok {
					usedOnlinePreparedQuantizedPack = true
					return qView.reader.scoreAllowedOrdinalsQuantized(ctx, qPack, opts.Query, eligibleBaseOrdinals, searchOpts, &scratch)
				}
				return qView.reader.scoreAllowedOrdinalsQuantized(ctx, pack, opts.Query, eligibleBaseOrdinals, searchOpts, &scratch)
			}
		}
		return pack.scoreAllowedOrdinalsExact(ctx, opts.Query, eligibleBaseOrdinals, opts.TopK, opts.scoreBatchMode, statsMode, &scratch)
	}

	switch plan.route {
	case FilteredVectorRouteExactBitmap:
		rawBase, searchStats, err = runExactBitmap()
		if err != nil {
			return resp, err
		}
	case FilteredVectorRouteBitmapGatedHNSW:
		searchOpts.EfSearch = plan.effectiveEfSearch
		searchOpts.AllowedOrdinals = allowBitmap
		searchOpts.HasAllowedOrdinals = true
		rawBase, searchStats, err = runGraphSearch(searchOpts)
		if err != nil {
			return resp, err
		}
		targetBase := min(opts.TopK, len(eligibleBaseOrdinals))
		if len(rawBase)+eligibleDeltaCount < min(opts.TopK, M) && len(rawBase) < targetBase {
			topUpRes, topUpSt, topUpErr := runExactBitmap()
			if topUpErr != nil {
				return resp, topUpErr
			}
			rawBase = topUpRes
			searchStats.Candidates += topUpSt.Candidates
			searchStats.ScoreBatchCandidates += topUpSt.ScoreBatchCandidates
			topUp = 1
		}
	default: // FilteredVectorRouteOversampledPostFilter
		searchOpts.TopK = plan.oversampleTopK
		searchOpts.EfSearch = plan.effectiveEfSearch
		if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank && searchOpts.QuantizedRerankCandidates > 0 && opts.TopK > 0 {
			scaled := int(math.Ceil(float64(searchOpts.QuantizedRerankCandidates) * float64(plan.oversampleTopK) / float64(opts.TopK)))
			if scaled > pack.Header.Rows {
				scaled = pack.Header.Rows
			}
			if scaled > searchOpts.QuantizedRerankCandidates {
				searchOpts.QuantizedRerankCandidates = scaled
			}
			if searchOpts.EfSearch < searchOpts.QuantizedRerankCandidates {
				searchOpts.EfSearch = searchOpts.QuantizedRerankCandidates
			}
		}
		rawCandidates, st, searchErr := runGraphSearch(searchOpts)
		if searchErr != nil {
			return resp, searchErr
		}
		searchStats = st
		rawBase = rawCandidates[:0]
		for _, item := range rawCandidates {
			if onlineBitsetContains(allowBitmap, item.Ordinal) {
				rawBase = append(rawBase, item)
				if len(rawBase) >= opts.TopK {
					break
				}
			}
		}
		if len(rawBase)+eligibleDeltaCount < min(opts.TopK, M) {
			topUp = 1
			gatedEf := max(plan.effectiveEfSearch, max(baseEf, opts.TopK))
			if gatedEf > filteredVectorMaxBoundedEfSearch {
				gatedEf = filteredVectorMaxBoundedEfSearch
			}
			if gatedEf > pack.Header.Rows {
				gatedEf = pack.Header.Rows
			}
			gatedOpts := searchOpts
			gatedOpts.TopK = opts.TopK
			gatedOpts.EfSearch = gatedEf
			gatedOpts.AllowedOrdinals = allowBitmap
			gatedOpts.HasAllowedOrdinals = true
			gatedRes, gatedSt, gatedErr := runGraphSearch(gatedOpts)
			if gatedErr != nil {
				return resp, gatedErr
			}
			rawBase = gatedRes
			searchStats.Candidates += gatedSt.Candidates
			searchStats.Edges += gatedSt.Edges
			searchStats.VisitedEdges += gatedSt.VisitedEdges
			searchStats.ScoreBatchCandidates += gatedSt.ScoreBatchCandidates
			if len(rawBase)+eligibleDeltaCount < min(opts.TopK, M) {
				exactRes, exactSt, exactErr := runExactBitmap()
				if exactErr != nil {
					return resp, exactErr
				}
				rawBase = exactRes
				searchStats.Candidates += exactSt.Candidates
				searchStats.ScoreBatchCandidates += exactSt.ScoreBatchCandidates
			}
		}
	}

	var baseResults []VectorIndexSearchResult
	if len(rawBase) > 0 {
		baseResults, err = copyVectorIndexSearchResultsToOwned(rawBase)
		if err != nil {
			return resp, err
		}
	}

	var deltaResults []VectorIndexSearchResult
	if eligibleDeltaCount > 0 {
		deltaResults, err = onlineSnap.ScoreDeltaFiltered(opts.Query, opts.TopK, allowDocFn)
		if err != nil {
			return resp, err
		}
	}

	merged := mergeOnlineVectorSearchResults(baseResults, deltaResults, opts.TopK)
	if opts.IncludeDocuments && len(merged) > 0 {
		if err := c.populateFilteredVectorResultDocuments(ctx, readView, merged, opts.DocumentFetchOptions); err != nil {
			return resp, err
		}
	}

	resp.Results = merged
	resp.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
	if queryMode.quantized() && qView != nil {
		if usedOnlinePreparedQuantizedPack {
			qView.routeStats.apply(&resp.Stats)
			resp.Stats.SearchRouteHNSWSearchPack = 1
		} else {
			vectorIndexSearchRouteStatsForQueryMode(qView.routeStats, queryMode).apply(&resp.Stats)
		}
	} else {
		resp.Stats.SearchRouteHNSWSearchPack = 1
	}
	resp.Stats.FilteredRoute = plan.route
	resp.Stats.FilteredEligibleDocs = uint64(M)
	resp.Stats.FilteredTotalLiveVectors = uint64(totalLive)
	resp.Stats.FilteredEffectiveEfSearch = uint64(plan.effectiveEfSearch)
	resp.Stats.FilteredTopUpFallback = topUp
	resp.Stats.ColumnGraphDeltaScored = uint64(eligibleDeltaCount)
	resp.Stats.Candidates += uint64(eligibleDeltaCount)
	return resp, nil
}

func (c *Collection) populateFilteredVectorResultDocuments(ctx context.Context, view *CollectionReadView, results []VectorIndexSearchResult, fetchOpts DocumentFetchOptions) error {
	if len(results) == 0 {
		return nil
	}
	if view == nil {
		var err error
		view, err = c.openCollectionReadViewUnchecked()
		if err != nil {
			return err
		}
		defer func() { _ = view.Close() }()
	}
	if fetchOpts.Context == nil {
		fetchOpts.Context = ctx
	}
	if !documentFetchOptionsHasProjection(fetchOpts) {
		ids := make([][]byte, len(results))
		for i := range results {
			ids[i] = results[i].ID
		}
		fetched, err := view.fetchDocumentsByIDUnchecked(ids, fetchOpts)
		if err != nil {
			return err
		}
		if len(fetched.Results) != len(results) {
			return ErrVectorIndexSnapshotMismatch
		}
		for i := range results {
			if !fetched.Results[i].Found {
				return ErrVectorIndexSnapshotMismatch
			}
			results[i].Document = fetched.Results[i].Document
		}
		return nil
	}
	fetched, err := view.FetchDocumentsForVectorIndexSearchResults(results, fetchOpts)
	if err != nil {
		return err
	}
	if len(fetched.Results) != len(results) {
		return ErrVectorIndexSnapshotMismatch
	}
	for i := range results {
		if !fetched.Results[i].Found {
			return ErrVectorIndexSnapshotMismatch
		}
		results[i].Document = fetched.Results[i].Document
	}
	return nil
}

func (c *Collection) searchNativeVectorFilteredOwned(ctx context.Context, opts VectorIndexSearchOptions, allowSet SortedDocIDSet) (response VectorIndexSearchResponse, resultErr error) {
	include := opts.IncludeDocuments
	fetch := opts.DocumentFetchOptions
	opts.IncludeDocuments = false
	opts.DocumentFetchOptions = DocumentFetchOptions{}
	opts.Context = ctx

	scalarIDs := sortedScalarIDs(&allowSet)

	view, err := c.openCollectionReadViewUnchecked()
	if err != nil {
		return response, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, view.Close())
		if resultErr != nil {
			response.Results = nil
		}
	}()

	var buffer VectorIndexSearchBuffer
	defer buffer.Reset()
	response, err = c.searchNativeColumnGraphAtReadView(opts, &buffer, view, scalarIDs)
	if err != nil {
		return response, err
	}
	owned := make([]VectorIndexSearchResult, len(response.Results))
	for i, r := range response.Results {
		owned[i] = VectorIndexSearchResult{
			ID:      append([]byte(nil), r.ID...),
			Ordinal: r.Ordinal,
			Score:   r.Score,
		}
	}
	response.Results = owned
	if include && len(response.Results) > 0 {
		if fetch.Context == nil {
			fetch.Context = ctx
		}
		docs, err := view.FetchDocumentsForVectorIndexSearchResults(response.Results, fetch)
		if err != nil {
			return response, err
		}
		if len(docs.Results) != len(response.Results) {
			return response, ErrVectorIndexSnapshotMismatch
		}
		for i := range response.Results {
			if !docs.Results[i].Found {
				return response, ErrVectorIndexSnapshotMismatch
			}
			response.Results[i].Document = docs.Results[i].Document
		}
	}
	return response, nil
}

// CollectionStateToken is a comparable snapshot token representing a
// collection's visible mutation state across native JSON logical sequences,
// backend DB commits, and online vector delta overlays.
type CollectionStateToken struct {
	token             hybridSearchStateToken
	onlineDeltaDigest uint64
}

// Available reports whether the captured state token is valid for comparison.
func (t CollectionStateToken) Available() bool {
	return t.token.available
}

// CaptureStateToken returns the collection's current comparable state token so
// multi-step read paths (such as scalar prefiltering followed by filtered ANN
// search) can detect concurrent mutations and retry or fail closed.
func (c *Collection) CaptureStateToken() (CollectionStateToken, error) {
	if c == nil {
		return CollectionStateToken{}, errCollectionNil
	}
	if c.nativeJSON != nil {
		view, err := c.openCollectionReadViewUnchecked()
		if err != nil {
			return CollectionStateToken{}, err
		}
		tok := hybridSearchReadViewStateToken(view)
		if closeErr := view.Close(); closeErr != nil {
			return CollectionStateToken{}, closeErr
		}
		return CollectionStateToken{token: tok}, nil
	}
	if c.db == nil {
		return CollectionStateToken{}, errCollectionDBNil
	}
	if err := c.flushBufferedWrites(); err != nil {
		return CollectionStateToken{}, err
	}
	tok := hybridSearchDBStateToken(c.db)
	if !tok.available {
		return CollectionStateToken{}, backenddb.ErrClosed
	}
	var digest uint64
	if cs := c.getOnlineVectorCollectionState(); cs != nil {
		cs.mu.RLock()
		for name, st := range cs.indexes {
			if st == nil {
				continue
			}
			snap := st.snapshot.Load()
			if snap == nil {
				continue
			}
			// Order-independent mix across index states so map iteration order
			// never perturbs the digest.
			h := uint64(14695981039346656037)
			for i := 0; i < len(name); i++ {
				h ^= uint64(name[i])
				h *= 1099511628211
			}
			mix := func(v uint64) {
				h ^= v
				h *= 1099511628211
			}
			mix(snap.generation)
			mix(snap.baseGraphGeneration)
			mix(uint64(snap.tombstoneCount))
			mix(uint64(len(snap.tombstonedDocIDs)))
			if snap.delta != nil {
				mix(uint64(snap.delta.count))
				mix(uint64(snap.delta.liveCount))
			}
			if snap.overflowed {
				mix(1)
			}
			digest ^= h
		}
		cs.mu.RUnlock()
	}
	return CollectionStateToken{token: tok, onlineDeltaDigest: digest}, nil
}

// VectorIndexOrdinalFilter is an immutable, pre-compiled ordinal allow-set
// bound to a specific prepared hnsw_search_pack row count. Callers may cache
// and reuse it across concurrent VectorIndexSearcher.SearchFiltered calls
// against the same collection version without rescanning docIDs or reopening
// the search pack.
type VectorIndexOrdinalFilter struct {
	rowCount             int
	baseManifestGen      uint64
	baseManifestChecksum uint64
	membershipDigest     [sha256.Size]byte
	ordinals             []uint32
	bitmap               []uint64
}

// EligibleCount returns the number of base-pack ordinals admitted by the filter.
func (f *VectorIndexOrdinalFilter) EligibleCount() int {
	if f == nil {
		return 0
	}
	return len(f.ordinals)
}

// CompileOrdinalFilter compiles allowSet into an immutable ordinal list and
// bitset against s's already-open prepared hnsw_search_pack. Returns
// ErrVectorIndexSearchUnavailable when s does not have a clean steady-state
// prepared pack (e.g. online deltas active or non-pack route).
func (s *VectorIndexSearcher) CompileOrdinalFilter(allowSet SortedDocIDSet) (*VectorIndexOrdinalFilter, error) {
	if s == nil || s.closed || s.reader == nil || s.collection == nil {
		return nil, ErrVectorIndexSearchUnavailable
	}
	if s.onlineSnap != nil {
		return nil, ErrVectorIndexSearchUnavailable
	}
	pack := s.reader.hnswSearchPack
	if pack == nil {
		return nil, ErrVectorIndexSearchUnavailable
	}
	switch pack.fastStatus(s.reader.hnswSearchPackStatus) {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return nil, ErrVectorIndexSearchUnavailable
	}
	return compileOrdinalFilterForPack(pack, allowSet)
}

func compileOrdinalFilterForPack(pack *columnHNSWSearchPackPreparedView, allowSet SortedDocIDSet) (*VectorIndexOrdinalFilter, error) {
	if pack == nil {
		return nil, ErrVectorIndexSearchUnavailable
	}
	rowCount := pack.Header.Rows
	if len(allowSet.IDs) == 0 || rowCount == 0 {
		return &VectorIndexOrdinalFilter{
			rowCount:             rowCount,
			baseManifestGen:      pack.Header.BaseManifestGeneration,
			baseManifestChecksum: pack.Header.BaseManifestChecksum,
			membershipDigest:     pack.Header.MembershipDigest,
		}, nil
	}
	ordinals, bitmap := pack.resolveDocIDsInto(allowSet.IDs, nil, nil, nil, nil)
	return &VectorIndexOrdinalFilter{
		rowCount:             rowCount,
		baseManifestGen:      pack.Header.BaseManifestGeneration,
		baseManifestChecksum: pack.Header.BaseManifestChecksum,
		membershipDigest:     pack.Header.MembershipDigest,
		ordinals:             ordinals,
		bitmap:               bitmap,
	}, nil
}

// SearchFiltered executes cost-based filtered ANN directly against the cached
// prepared search state and shared mapped quantized score planes, avoiding
// per-query searcher opens and asset CRC32 re-certification.
func (p *collectionVectorIndexPreparedSearch) SearchFiltered(ctx context.Context, opts VectorIndexSearchOptions, allowSet SortedDocIDSet) (VectorIndexSearchResponse, error) {
	return p.searchFiltered(ctx, opts, allowSet, nil)
}

func (p *collectionVectorIndexPreparedSearch) searchFiltered(ctx context.Context, opts VectorIndexSearchOptions, allowSet SortedDocIDSet, preparedFilter *PreparedVectorOrdinalFilter) (VectorIndexSearchResponse, error) {
	if p == nil {
		return VectorIndexSearchResponse{}, errors.New("collections: nil collection vector index prepared search")
	}
	resp := p.responseForSearch()
	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil {
		return resp, err
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		resp.Stats = VectorIndexSearchStats{HNSWSearchPackClosed: 1}
		return resp, errColumnHNSWSearchPackPreparedViewClosed
	}
	if !queryMode.quantized() && p.searcher == nil && p.pack != nil {
		return p.searchFilteredExactPackLocked(ctx, opts, allowSet, preparedFilter, resp)
	}
	if p.searcher == nil || p.searcher.closed || p.searcher.snapshot == nil {
		p.mu.RUnlock()
		resp.Stats = VectorIndexSearchStats{HNSWSearchPackClosed: 1}
		return resp, errColumnHNSWSearchPackPreparedViewClosed
	}
	var reader *columnVectorGraphPhysicalRowReader
	readerIndex := -1
	if queryMode.quantized() {
		statsMode, smErr := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
		if smErr == nil && canSharePrimaryQuantizedReaderForFiltered(p.primaryQuantizedReader, queryMode, statsMode, opts.QuantizedIndexName) {
			reader = p.primaryQuantizedReader
		} else {
			var checkoutStats VectorIndexSearchStats
			var checkoutErr error
			reader, readerIndex, checkoutStats, checkoutErr = p.checkoutCollectionVectorIndexPreparedQuantizedReader(opts, queryMode)
			if checkoutErr != nil {
				p.mu.RUnlock()
				resp.Stats = checkoutStats
				return resp, checkoutErr
			}
		}
	} else {
		reader = p.searcher.reader
	}
	defer func() {
		if readerIndex >= 0 {
			p.returnCollectionVectorIndexPreparedQuantizedReader(readerIndex)
		}
		p.mu.RUnlock()
	}()

	if reader == nil || reader.hnswSearchPack == nil {
		return resp, ErrVectorIndexSearchUnavailable
	}
	pack := reader.hnswSearchPack
	switch pack.fastStatus(reader.hnswSearchPackStatus) {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return resp, ErrVectorIndexSearchUnavailable
	}
	pooled := filteredVectorSearchScratchPool.Get().(*filteredVectorSearchPooledScratch)
	defer func() {
		if len(pooled.ordinals) > 0 && len(pooled.bitmap) > 0 {
			if len(pooled.ordinals) <= len(pooled.bitmap)/2 {
				for _, ord := range pooled.ordinals {
					pooled.bitmap[ord>>6] = 0
				}
			} else {
				clear(pooled.bitmap)
			}
		}
		pooled.ordinals = pooled.ordinals[:0]
		filteredVectorSearchScratchPool.Put(pooled)
	}()

	var filterPtr *VectorIndexOrdinalFilter
	var ephemeralFilter VectorIndexOrdinalFilter
	if preparedFilter != nil {
		compiled := preparedFilter.resolveForPack(pack, nil)
		filterPtr = &compiled.filter
	} else {
		ephemeralFilter.rowCount = pack.Header.Rows
		ephemeralFilter.baseManifestGen = pack.Header.BaseManifestGeneration
		ephemeralFilter.baseManifestChecksum = pack.Header.BaseManifestChecksum
		ephemeralFilter.membershipDigest = pack.Header.MembershipDigest
		if len(allowSet.IDs) > 0 && pack.Header.Rows > 0 {
			words := (pack.Header.Rows + 63) >> 6
			if cap(pooled.bitmap) < words {
				pooled.bitmap = make([]uint64, words)
			} else {
				pooled.bitmap = pooled.bitmap[:words]
			}
			pooled.ordinals, pooled.bitmap = pack.resolveDocIDsInto(allowSet.IDs, nil, nil, pooled.ordinals[:0], pooled.bitmap)
			ephemeralFilter.ordinals = pooled.ordinals
			ephemeralFilter.bitmap = pooled.bitmap
		}
		filterPtr = &ephemeralFilter
	}

	var docView *CollectionReadView
	if opts.IncludeDocuments && p.searcher.snapshot != nil && p.searcher.catalog != nil {
		docView = newCollectionReadViewAtSnapshot(p.collection, p.searcher.snapshot, p.searcher.catalog, false, mappedresource.ScopePreparedSearch)
		defer func() { _ = docView.Close() }()
	}

	return executeFilteredVectorSearchWithReader(
		ctx,
		p.collection,
		reader,
		p.searcher.routeStats,
		resp,
		VectorIndexSearcherSearchOptions{
			Query:                     opts.Query,
			QueryMode:                 opts.QueryMode,
			QuantizedIndexName:        opts.QuantizedIndexName,
			QuantizedRerankCandidates: opts.QuantizedRerankCandidates,
			TopK:                      opts.TopK,
			EfSearch:                  opts.EfSearch,
			IncludeDocuments:          opts.IncludeDocuments,
			DocumentFetchOptions:      opts.DocumentFetchOptions,
			StatsMode:                 opts.StatsMode,
			scoreBatchMode:            opts.scoreBatchMode,
		},
		filterPtr,
		&pooled.searchScratch,
		func() (*CollectionReadView, error) {
			if docView == nil {
				return nil, ErrVectorIndexSearchUnavailable
			}
			return docView, nil
		},
	)
}

// searchFilteredExactPackLocked executes exact FP32 filtered ANN directly
// against a cached ExactHNSWPack prepared search entry (p.mu RLock held by
// caller, released before return). It reuses the already-open mmap'd
// hnsw_search_pack (including its zero-heap document_id_hash section) and
// pooled scratch buffers so exact FP32 filtered search matches quantized
// codecs' zero-reopen architecture.
func (p *collectionVectorIndexPreparedSearch) searchFilteredExactPackLocked(
	ctx context.Context,
	opts VectorIndexSearchOptions,
	allowSet SortedDocIDSet,
	preparedFilter *PreparedVectorOrdinalFilter,
	resp VectorIndexSearchResponse,
) (VectorIndexSearchResponse, error) {
	defer p.mu.RUnlock()
	if p.collection == nil || p.collection.db == nil {
		return resp, errors.New("collections: nil collection vector index prepared search")
	}
	pack := p.pack
	if pack == nil {
		return resp, ErrVectorIndexSearchUnavailable
	}
	switch pack.fastStatus(p.packStatus) {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return resp, ErrVectorIndexSearchUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return resp, err
	}
	if err := validateVectorIndexSearchRequest(opts.TopK, opts.EfSearch); err != nil {
		return resp, err
	}
	if !opts.IncludeDocuments && documentFetchOptionsHasProjection(opts.DocumentFetchOptions) {
		return resp, errors.New("collections: vector index document projection requires IncludeDocuments")
	}
	statsMode, err := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
	if err != nil {
		return resp, err
	}
	if !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return resp, ErrVectorIndexSearchUnavailable
	}
	if len(opts.Query) == 0 {
		return resp, errors.New("collections: vector query cannot be empty")
	}
	if len(opts.Query) != pack.Header.Dimensions {
		return resp, fmt.Errorf("collections: vector query dimension=%d want %d", len(opts.Query), pack.Header.Dimensions)
	}
	if err := validateFloat32Vector(opts.Query); err != nil {
		return resp, fmt.Errorf("collections: vector query: %w", err)
	}
	if pack.Header.Metric == VectorMetricCosine {
		if _, err := columnVectorGraphInvNorm(opts.Query); err != nil {
			return resp, fmt.Errorf("collections: cosine vector query: %w", err)
		}
	}

	var docView *CollectionReadView
	if opts.IncludeDocuments && len(allowSet.IDs) > 0 {
		var rvErr error
		docView, rvErr = p.collection.openCollectionReadViewUnchecked()
		if rvErr != nil {
			return resp, rvErr
		}
		defer func() { _ = docView.Close() }()
		if snapshotCommitSeq(docView.snapshot) != p.commitSeq || snapshotSystemRoot(docView.snapshot) != p.systemRoot {
			return resp, ErrVectorIndexSearchUnavailable
		}
	}

	endForegroundRead := p.collection.db.BeginForegroundRead()
	defer endForegroundRead()

	pooled := filteredVectorSearchScratchPool.Get().(*filteredVectorSearchPooledScratch)
	defer func() {
		if len(pooled.ordinals) > 0 && len(pooled.bitmap) > 0 {
			if len(pooled.ordinals) <= len(pooled.bitmap)/2 {
				for _, ord := range pooled.ordinals {
					pooled.bitmap[ord>>6] = 0
				}
			} else {
				clear(pooled.bitmap)
			}
		}
		pooled.ordinals = pooled.ordinals[:0]
		filteredVectorSearchScratchPool.Put(pooled)
	}()

	rowCount := pack.Header.Rows
	var eligibleOrdinals []uint32
	var allowBitmap []uint64
	if preparedFilter != nil {
		compiled := preparedFilter.resolveForPack(pack, nil)
		eligibleOrdinals = compiled.filter.ordinals
		allowBitmap = compiled.filter.bitmap
	} else if len(allowSet.IDs) > 0 && rowCount > 0 {
		words := (rowCount + 63) >> 6
		if cap(pooled.bitmap) < words {
			pooled.bitmap = make([]uint64, words)
		} else {
			pooled.bitmap = pooled.bitmap[:words]
		}
		pooled.ordinals, pooled.bitmap = pack.resolveDocIDsInto(allowSet.IDs, nil, nil, pooled.ordinals[:0], pooled.bitmap)
		eligibleOrdinals = pooled.ordinals
		allowBitmap = pooled.bitmap
	}

	M := len(eligibleOrdinals)
	resp.Stats.FilteredEligibleDocs = uint64(M)
	resp.Stats.FilteredTotalLiveVectors = uint64(rowCount)
	if M == 0 || opts.TopK == 0 || rowCount == 0 {
		p.routeStats.apply(&resp.Stats)
		resp.Stats.SearchRouteHNSWSearchPack = 1
		resp.Stats.FilteredRoute = FilteredVectorRouteExactBitmap
		return resp, nil
	}

	baseEf := opts.EfSearch
	if baseEf <= 0 {
		baseEf = pack.Header.EfSearch
	}
	if baseEf <= 0 {
		baseEf = defaultVectorIndexEfSearch
	}
	if baseEf < opts.TopK {
		baseEf = opts.TopK
	}
	searchOpts := columnVectorGraphNativeSearchOptions{
		Context:        ctx,
		TopK:           opts.TopK,
		EfSearch:       baseEf,
		ScoreBatchMode: opts.scoreBatchMode,
		StatsMode:      statsMode,
		QueryMode:      columnVectorGraphNativeSearchQueryModeExact,
	}
	rawBase, searchStats, route, effEf, topUp, err := pack.searchFiltered3Route(
		ctx,
		opts.Query,
		searchOpts,
		eligibleOrdinals,
		allowBitmap,
		rowCount,
		&pooled.searchScratch,
	)
	if err != nil {
		return resp, err
	}
	var results []VectorIndexSearchResult
	if len(rawBase) > 0 {
		results, err = copyVectorIndexSearchResultsToOwned(rawBase)
		if err != nil {
			return resp, err
		}
	}
	if opts.IncludeDocuments && len(results) > 0 {
		if err := p.collection.populateFilteredVectorResultDocuments(ctx, docView, results, opts.DocumentFetchOptions); err != nil {
			return resp, err
		}
	}
	resp.Results = results
	resp.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
	p.routeStats.apply(&resp.Stats)
	resp.Stats.SearchRouteHNSWSearchPack = 1
	resp.Stats.FilteredRoute = route
	resp.Stats.FilteredEligibleDocs = uint64(M)
	resp.Stats.FilteredTotalLiveVectors = uint64(rowCount)
	resp.Stats.FilteredEffectiveEfSearch = uint64(effEf)
	resp.Stats.FilteredTopUpFallback = topUp
	return resp, nil
}

// SearchFiltered executes cost-based filtered ANN (ExactBitmap, BitmapGatedHNSW,
// or OversampledPostFilter) directly on s's already-open prepared search pack
// and reusable scratch buffers using a pre-compiled VectorIndexOrdinalFilter.
func (s *VectorIndexSearcher) SearchFiltered(ctx context.Context, opts VectorIndexSearcherSearchOptions, filter *VectorIndexOrdinalFilter) (VectorIndexSearchResponse, error) {
	var resp VectorIndexSearchResponse
	if s == nil || s.reader == nil || s.collection == nil {
		return resp, errors.New("collections: nil vector index searcher")
	}
	resp.IndexName = s.indexName
	resp.Strategy = s.strategy
	resp.Path = s.path
	resp.Status = s.status
	if s.closed {
		resp.Stats = VectorIndexSearchStats{HNSWSearchPackClosed: 1}
		return resp, errors.New("collections: vector index searcher is closed")
	}
	if s.onlineSnap != nil {
		return resp, ErrVectorIndexSearchUnavailable
	}
	return executeFilteredVectorSearchWithReader(
		ctx,
		s.collection,
		s.reader,
		s.routeStats,
		resp,
		opts,
		filter,
		&s.scratch,
		func() (*CollectionReadView, error) {
			if s.documentView == nil && s.snapshot != nil && s.catalog != nil {
				s.documentView = newCollectionReadViewAtSnapshot(s.collection, s.snapshot, s.catalog, false, mappedresource.ScopePreparedSearch)
			}
			if s.documentView == nil {
				return nil, ErrVectorIndexSearchUnavailable
			}
			return s.documentView, nil
		},
	)
}

func executeFilteredVectorSearchWithReader(
	ctx context.Context,
	col *Collection,
	reader *columnVectorGraphPhysicalRowReader,
	routeStats vectorIndexSearchRouteStats,
	resp VectorIndexSearchResponse,
	opts VectorIndexSearcherSearchOptions,
	filter *VectorIndexOrdinalFilter,
	scratch *columnVectorGraphNativeSearchScratch,
	getDocView func() (*CollectionReadView, error),
) (VectorIndexSearchResponse, error) {
	if reader == nil || col == nil {
		return resp, errors.New("collections: nil vector index searcher")
	}
	pack := reader.hnswSearchPack
	if pack == nil {
		return resp, ErrVectorIndexSearchUnavailable
	}
	switch pack.fastStatus(reader.hnswSearchPackStatus) {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return resp, ErrVectorIndexSearchUnavailable
	}
	if filter == nil {
		return resp, errors.New("collections: nil vector index ordinal filter")
	}
	if filter.rowCount != pack.Header.Rows ||
		filter.baseManifestGen != pack.Header.BaseManifestGeneration ||
		filter.baseManifestChecksum != pack.Header.BaseManifestChecksum ||
		filter.membershipDigest != pack.Header.MembershipDigest {
		return resp, ErrVectorIndexSnapshotMismatch
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return resp, err
	}
	if err := validateVectorIndexSearchRequest(opts.TopK, opts.EfSearch); err != nil {
		return resp, err
	}
	if !opts.IncludeDocuments && documentFetchOptionsHasProjection(opts.DocumentFetchOptions) {
		return resp, errors.New("collections: vector index document projection requires IncludeDocuments")
	}
	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil {
		return resp, err
	}
	if queryMode.quantized() {
		var qCheckStats columnVectorGraphNativeSearchStats
		reader.populateQuantizedAssetSearchStats(opts.QuantizedIndexName, &qCheckStats)
		qCheckOpts := columnVectorGraphNativeSearchOptions{
			TopK:                      opts.TopK,
			EfSearch:                  opts.EfSearch,
			QueryMode:                 queryMode,
			QuantizedIndexName:        opts.QuantizedIndexName,
			QuantizedRerankCandidates: opts.QuantizedRerankCandidates,
		}
		if err := reader.validateQuantizedNativeSearchOptions(queryMode, qCheckOpts); err != nil {
			resp.Stats = vectorIndexSearchStatsFromInternal(qCheckStats, columnPhysicalRowReaderStats{})
			vectorIndexSearchRouteStatsForQueryMode(routeStats, queryMode).apply(&resp.Stats)
			return resp, err
		}
	}
	statsMode, err := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
	if err != nil {
		return resp, err
	}
	if len(opts.Query) == 0 {
		return resp, errors.New("collections: vector query cannot be empty")
	}
	if len(opts.Query) != pack.Header.Dimensions {
		return resp, fmt.Errorf("collections: vector query dimension=%d want %d", len(opts.Query), pack.Header.Dimensions)
	}
	if err := validateFloat32Vector(opts.Query); err != nil {
		return resp, fmt.Errorf("collections: vector query: %w", err)
	}
	if pack.Header.Metric == VectorMetricCosine {
		if _, err := columnVectorGraphInvNorm(opts.Query); err != nil {
			return resp, fmt.Errorf("collections: cosine vector query: %w", err)
		}
	}

	endForegroundRead := col.db.BeginForegroundRead()
	defer endForegroundRead()

	M := len(filter.ordinals)
	rowCount := pack.Header.Rows
	resp.Stats.FilteredEligibleDocs = uint64(M)
	resp.Stats.FilteredTotalLiveVectors = uint64(rowCount)
	if M == 0 || opts.TopK == 0 || rowCount == 0 {
		resp.Stats.FilteredRoute = FilteredVectorRouteExactBitmap
		return resp, nil
	}

	baseEf := opts.EfSearch
	if baseEf <= 0 {
		baseEf = reader.def.EfSearch
	}
	if baseEf <= 0 {
		baseEf = defaultVectorIndexEfSearch
	}
	if baseEf < opts.TopK {
		baseEf = opts.TopK
	}

	scoreBytesPerVec, isQuantized := filteredVectorScoreBytesPerVec(reader.def, queryMode, opts.QuantizedIndexName)
	plan := planFilteredVectorRouteForScoreBytes(M, rowCount, opts.TopK, baseEf, scoreBytesPerVec, isQuantized)
	if opts.ExactFilterMaxDocs > 0 && M <= opts.ExactFilterMaxDocs {
		plan.route = FilteredVectorRouteExactBitmap
	}

	searchOpts := columnVectorGraphNativeSearchOptions{
		Context:                   ctx,
		TopK:                      opts.TopK,
		EfSearch:                  baseEf,
		ScoreBatchMode:            opts.scoreBatchMode,
		StatsMode:                 statsMode,
		QueryMode:                 queryMode,
		QuantizedIndexName:        opts.QuantizedIndexName,
		QuantizedRerankCandidates: opts.QuantizedRerankCandidates,
	}
	usedPreparedQuantizedPack := false
	runGraphSearch := func(so columnVectorGraphNativeSearchOptions) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
		if so.QueryMode.quantized() {
			if so.QueryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank {
				if so.QuantizedRerankCandidates > 0 && so.QuantizedRerankCandidates < so.TopK {
					so.QuantizedRerankCandidates = so.TopK
				}
			}
			if u8Pack, ok := collectionScalarU8PreparedTraversalPackForReader(reader, so.QueryMode, so.StatsMode, so.QuantizedIndexName); ok {
				usedPreparedQuantizedPack = true
				return reader.SearchCosineScalarU8PreparedTraversal(u8Pack, opts.Query, so, scratch)
			} else if hpPack, ok := collectionHalfPrecisionPreparedTraversalPackForReader(reader, so.QueryMode, so.StatsMode, so.QuantizedIndexName); ok {
				usedPreparedQuantizedPack = true
				return reader.SearchCosineHalfPrecisionPreparedTraversal(hpPack, opts.Query, so, scratch)
			} else if fp8Pack, ok := collectionFP8E4M3PreparedTraversalPackForReader(reader, so.QueryMode, so.StatsMode, so.QuantizedIndexName); ok {
				usedPreparedQuantizedPack = true
				return reader.SearchCosineFP8E4M3PreparedTraversal(fp8Pack, opts.Query, so, scratch)
			} else if sq4Pack, ok := collectionSQ4PreparedTraversalPackForReader(reader, so.QueryMode, so.StatsMode, so.QuantizedIndexName); ok {
				usedPreparedQuantizedPack = true
				return reader.SearchCosineSQ4PreparedTraversal(sq4Pack, opts.Query, so, scratch)
			} else if reader.rabitqHNSWSearchPackPreparedRouteEligible(so.QueryMode, so.QuantizedIndexName, so.StatsMode) {
				usedPreparedQuantizedPack = true
				return reader.searchRabitQCosinePreparedHNSWPack(opts.Query, so, scratch)
			} else if reader.brqHNSWSearchPackPreparedRouteEligible(so.QueryMode, so.QuantizedIndexName, so.StatsMode) {
				usedPreparedQuantizedPack = true
				return reader.searchBRQCosinePreparedHNSWPack(opts.Query, so, scratch)
			}
			return reader.SearchCosine(opts.Query, so, scratch)
		}
		return pack.searchCosineWithContext(ctx, opts.Query, so, scratch)
	}

	var rawBase []columnVectorGraphNativeSearchResult
	var searchStats columnVectorGraphNativeSearchStats
	var topUp uint64

	runExactBitmap := func() ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
		if queryMode.quantized() {
			rerankLim := searchOpts.QuantizedRerankCandidates
			if rerankLim == 0 {
				rerankLim = max(searchOpts.EfSearch, opts.TopK)
			}
			if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedOnly || len(filter.ordinals) > rerankLim {
				if qPack, ok := collectionQuantizedPreparedTraversalPackForReader(reader, queryMode, statsMode, opts.QuantizedIndexName); ok {
					usedPreparedQuantizedPack = true
					return reader.scoreAllowedOrdinalsQuantized(ctx, qPack, opts.Query, filter.ordinals, searchOpts, scratch)
				}
				return reader.scoreAllowedOrdinalsQuantized(ctx, pack, opts.Query, filter.ordinals, searchOpts, scratch)
			}
		}
		return pack.scoreAllowedOrdinalsExact(ctx, opts.Query, filter.ordinals, opts.TopK, opts.scoreBatchMode, statsMode, scratch)
	}

	switch plan.route {
	case FilteredVectorRouteExactBitmap:
		rawBase, searchStats, err = runExactBitmap()
		if err != nil {
			return resp, err
		}
	case FilteredVectorRouteBitmapGatedHNSW:
		searchOpts.EfSearch = plan.effectiveEfSearch
		searchOpts.AllowedOrdinals = filter.bitmap
		searchOpts.HasAllowedOrdinals = true
		rawBase, searchStats, err = runGraphSearch(searchOpts)
		if err != nil {
			return resp, err
		}
		if len(rawBase) < min(opts.TopK, M) {
			topUpRes, topUpSt, topUpErr := runExactBitmap()
			if topUpErr != nil {
				return resp, topUpErr
			}
			rawBase = topUpRes
			searchStats.Candidates += topUpSt.Candidates
			searchStats.ScoreBatchCandidates += topUpSt.ScoreBatchCandidates
			topUp = 1
		}
	default: // FilteredVectorRouteOversampledPostFilter
		searchOpts.TopK = plan.oversampleTopK
		searchOpts.EfSearch = plan.effectiveEfSearch
		if queryMode == columnVectorGraphNativeSearchQueryModeQuantizedRerank && searchOpts.QuantizedRerankCandidates > 0 && opts.TopK > 0 {
			// Scale rerank candidates proportionally to oversample factor so surviving
			// post-filter candidates preserve the caller's requested rerank budget.
			scaled := int(math.Ceil(float64(searchOpts.QuantizedRerankCandidates) * float64(plan.oversampleTopK) / float64(opts.TopK)))
			if scaled > rowCount {
				scaled = rowCount
			}
			if scaled > searchOpts.QuantizedRerankCandidates {
				searchOpts.QuantizedRerankCandidates = scaled
			}
			if searchOpts.EfSearch < searchOpts.QuantizedRerankCandidates {
				searchOpts.EfSearch = searchOpts.QuantizedRerankCandidates
			}
		}
		rawCandidates, st, searchErr := runGraphSearch(searchOpts)
		if searchErr != nil {
			return resp, searchErr
		}
		searchStats = st
		rawBase = rawCandidates[:0]
		for _, item := range rawCandidates {
			if onlineBitsetContains(filter.bitmap, item.Ordinal) {
				rawBase = append(rawBase, item)
				if len(rawBase) >= opts.TopK {
					break
				}
			}
		}
		if len(rawBase) < min(opts.TopK, M) {
			topUp = 1
			gatedEf := max(plan.effectiveEfSearch, max(baseEf, opts.TopK))
			if gatedEf > filteredVectorMaxBoundedEfSearch {
				gatedEf = filteredVectorMaxBoundedEfSearch
			}
			if gatedEf > rowCount {
				gatedEf = rowCount
			}
			gatedOpts := searchOpts
			gatedOpts.TopK = opts.TopK
			gatedOpts.EfSearch = gatedEf
			gatedOpts.AllowedOrdinals = filter.bitmap
			gatedOpts.HasAllowedOrdinals = true
			gatedRes, gatedSt, gatedErr := runGraphSearch(gatedOpts)
			if gatedErr != nil {
				return resp, gatedErr
			}
			rawBase = gatedRes
			searchStats.Candidates += gatedSt.Candidates
			searchStats.Edges += gatedSt.Edges
			searchStats.VisitedEdges += gatedSt.VisitedEdges
			searchStats.ScoreBatchCandidates += gatedSt.ScoreBatchCandidates
			if len(rawBase) < min(opts.TopK, M) {
				exactRes, exactSt, exactErr := runExactBitmap()
				if exactErr != nil {
					return resp, exactErr
				}
				rawBase = exactRes
				searchStats.Candidates += exactSt.Candidates
				searchStats.ScoreBatchCandidates += exactSt.ScoreBatchCandidates
			}
		}
	}

	var results []VectorIndexSearchResult
	if len(rawBase) > 0 {
		results, err = copyVectorIndexSearchResultsToOwned(rawBase)
		if err != nil {
			return resp, err
		}
	}
	if opts.IncludeDocuments && len(results) > 0 {
		docView, err := getDocView()
		if err != nil {
			return resp, err
		}
		if err := col.populateFilteredVectorResultDocuments(ctx, docView, results, opts.DocumentFetchOptions); err != nil {
			return resp, err
		}
	}

	resp.Results = results
	resp.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
	if queryMode.quantized() && !usedPreparedQuantizedPack {
		vectorIndexSearchRouteStatsForQueryMode(routeStats, queryMode).apply(&resp.Stats)
	} else if usedPreparedQuantizedPack {
		routeStats.apply(&resp.Stats)
		if reader.hnswSearchPack != nil {
			vectorIndexSearchRouteStatsForHNSWSearchPackRoute(reader.hnswSearchPack.routeStats(reader.hnswSearchPackStatus, reader.hnswSearchPackOpenNanos)).apply(&resp.Stats)
		} else {
			resp.Stats.SearchRouteHNSWSearchPack = 1
		}
	} else {
		resp.Stats.SearchRouteHNSWSearchPack = 1
	}
	resp.Stats.FilteredRoute = plan.route
	resp.Stats.FilteredEligibleDocs = uint64(M)
	resp.Stats.FilteredTotalLiveVectors = uint64(rowCount)
	resp.Stats.FilteredEffectiveEfSearch = uint64(plan.effectiveEfSearch)
	resp.Stats.FilteredTopUpFallback = topUp
	return resp, nil
}
