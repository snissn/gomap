package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

var (
	errColumnHNSWSearchPackSearchUnavailable     = errors.New("collections: hnsw_search_pack_v1 search unavailable")
	errColumnHNSWSearchPackSearchUnsupportedMode = errors.New("collections: hnsw_search_pack_v1 search supports only exact no-document mode")
	errColumnHNSWSearchPackSearchCandidateRows   = errors.New("collections: hnsw_search_pack_v1 search does not support candidate row filters")
)

func columnHNSWSearchPackStatsModeSupportedForSearch(mode columnVectorGraphNativeSearchStatsMode) bool {
	return mode.normalized() != columnVectorGraphNativeSearchStatsModeBenchmarkDebug
}

// layer0ExpansionDegreeV1 is the largest one-row tile a prepared pack search
// can expand. Auxiliary navigation is a separate V3 channel, so it must be
// included after the native 2M bound rather than silently reusing that bound.
func (v *columnHNSWSearchPackPreparedView) layer0ExpansionDegreeV1() (int, error) {
	if v == nil || v.Header.Rows < 0 || v.Header.M < 0 {
		return 0, errColumnHNSWSearchPackSearchUnavailable
	}
	rows := v.Header.Rows
	degree := v.Header.M
	if degree < 1 {
		degree = 1
	}
	if degree > math.MaxInt/2 {
		degree = rows
	} else {
		degree *= 2
	}
	if degree > rows {
		degree = rows
	}
	if !v.Header.HasAuxiliaryNavigation {
		return degree, nil
	}
	// V3 views are semantically validated by the reader: a row has no more
	// than eight tree children plus one parent or seed anchor. Do not rescan
	// CSR offsets per query; this is the fixed bound for the appended tile.
	maxAuxiliary := vectorPartitionLocalNavigationBranchV1 + 1
	if rows <= 1 {
		maxAuxiliary = 0
	} else if rows-1 < maxAuxiliary {
		maxAuxiliary = rows - 1
	}
	if maxAuxiliary > math.MaxInt-degree {
		return 0, errColumnHNSWSearchPackSearchUnavailable
	}
	degree += maxAuxiliary
	return degree, nil
}

func (v *columnHNSWSearchPackPreparedView) searchCosine(query []float32, opts columnVectorGraphNativeSearchOptions, scratch *columnVectorGraphNativeSearchScratch) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	return v.searchCosineWithContext(context.Background(), query, opts, scratch)
}

func (v *columnHNSWSearchPackPreparedView) prepareNormalizedQuery(ctx context.Context, query []float32, canonical bool, dst []float32) error {
	if v == nil || len(query) != v.Header.Dimensions || len(dst) < v.Header.VectorStride {
		return errColumnVectorGraphNativeSearchQueryDimensionMismatch
	}
	if canonical {
		if !v.Header.ExternalNormalizedVectors {
			return errors.New("collections: canonical normalized query requires topology-only hnsw pack")
		}
		// canonical is a private trust assertion from the selected typed-owner
		// boundary. Revalidating the same O(dimensions) slice in every score
		// plane would defeat the representation's normalize-once contract.
		copy(dst[:v.Header.Dimensions], query)
	} else if v.Header.Metric == VectorMetricCosine {
		queryInvNorm, err := columnVectorGraphInvNorm(query)
		if err != nil {
			return fmt.Errorf("collections: hnsw_search_pack_v1 query norm: %w: %w", errColumnVectorGraphNativeSearchQueryNormInvalid, err)
		}
		for i := 0; i < v.Header.Dimensions; i++ {
			if i&255 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			dst[i] = query[i] * queryInvNorm
		}
	} else {
		if err := validateFloat32Vector(query); err != nil {
			return fmt.Errorf("collections: hnsw_search_pack_v1 query: %w: %w", errColumnVectorGraphNativeSearchQueryNormInvalid, err)
		}
		copy(dst[:v.Header.Dimensions], query)
	}
	if v.Header.VectorStride > v.Header.Dimensions {
		clear(dst[v.Header.Dimensions:v.Header.VectorStride])
	}
	return nil
}

// searchCosineWithContext keeps the existing searchCosine API available to
// callers without a context while making every potentially long traversal
// phase interruptible for deadline-bound router and partition searches.
type columnHNSWSearchPackPageRead struct {
	Layer     int
	Ordinal   int
	Auxiliary bool
}
type columnHNSWSearchPackAttributionTrace struct {
	Termination    string
	LevelOrdinals  []uint32
	ScoreOrdinals  []uint32
	AdjacencyReads []columnHNSWSearchPackPageRead
	EdgeEvents     []columnHNSWSearchPackEdgeAttribution
	SeedEvents     []columnHNSWSearchPackSeedAttribution
	SeedCandidates uint64
	SeedAdmissions uint64
}
type columnHNSWSearchPackSeedAttribution struct {
	Ordinal                         int
	Score                           float64
	TopAdmission, FrontierAdmission bool
	// InitialEntry is the one score used to begin upper-layer greedy descent.
	// It is evidence-only and is not a frontier seed.
	InitialEntry bool
}
type columnHNSWSearchPackEdgeAttribution struct {
	Layer, SourceOrdinal, DestinationOrdinal          int
	Auxiliary                                         bool
	NewlyVisited, Scored                              bool
	Score                                             float64
	TopAdmission, FrontierAdmission, StateImprovement bool
}

func (v *columnHNSWSearchPackPreparedView) searchCosineWithContext(ctx context.Context, query []float32, opts columnVectorGraphNativeSearchOptions, scratch *columnVectorGraphNativeSearchScratch) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	return v.searchCosineWithContextFast(ctx, query, opts, scratch)
}

func (v *columnHNSWSearchPackPreparedView) searchCosineWithContextFast(ctx context.Context, query []float32, opts columnVectorGraphNativeSearchOptions, scratch *columnVectorGraphNativeSearchScratch) (_ []columnVectorGraphNativeSearchResult, stats columnVectorGraphNativeSearchStats, err error) {

	if ctx == context.Background() || ctx == context.TODO() {
		ctx = nil
	} else if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
	}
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
	if len(query) != v.Header.Dimensions {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 query dims=%d want %d: %w", len(query), v.Header.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	queryMode, err := opts.QueryMode.normalized()
	if err != nil {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 query mode: %w", err)
	}
	if queryMode != columnVectorGraphNativeSearchQueryModeExact || opts.QuantizedIndexName != "" || opts.QuantizedRerankCandidates != 0 {
		return nil, stats, errColumnHNSWSearchPackSearchUnsupportedMode
	}
	if opts.SuppressOmittedResultMaterialization && !opts.OmitResultMaterialization {
		return nil, stats, errColumnHNSWSearchPackSearchUnsupportedMode
	}
	if opts.HasCandidateRows {
		if opts.CandidateLimit <= 0 || opts.CandidateRows.Rows() != v.Header.Rows {
			return nil, stats, errColumnHNSWSearchPackSearchCandidateRows
		}
		if opts.CandidateRows.Count() > 0 {
			if _, ok := typedGraphFilterOrdinalAt(opts.CandidateRows, 0); !ok {
				return nil, stats, errColumnHNSWSearchPackSearchCandidateRows
			}
		}
	}
	statsMode := opts.StatsMode.normalized()
	if !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return nil, stats, errColumnHNSWSearchPackSearchUnsupportedMode
	}
	columnVectorGraphNativeSearchStartWorkAccounting(&stats, statsMode)
	rowCount := v.Header.Rows
	topK := opts.TopK
	if topK < 0 {
		return nil, stats, errColumnVectorGraphNativeSearchTopKNegative
	}
	efSearch := opts.EfSearch
	if efSearch < 0 {
		return nil, stats, errColumnVectorGraphNativeSearchEfSearchNegative
	}
	candidateLimit := opts.CandidateLimit
	if candidateLimit < 0 {
		return nil, stats, errors.New("collections: hnsw_search_pack_v1 candidate limit cannot be negative")
	}
	if topK == 0 || rowCount == 0 {
		return nil, stats, nil
	}
	stats.CandidateRows = uint64(rowCount)
	if opts.HasCandidateRows {
		stats.CandidateRows = uint64(opts.CandidateRows.Count())
		if opts.CandidateRows.IsEmpty() {
			return nil, stats, nil
		}
		topK = min(topK, opts.CandidateRows.Count())
	}
	if candidateLimit == 0 || candidateLimit > rowCount {
		candidateLimit = rowCount
	}
	if topK > candidateLimit {
		topK = candidateLimit
	}
	if topK > rowCount {
		topK = rowCount
	}
	if efSearch == 0 {
		efSearch = v.Header.EfSearch
	}
	if efSearch < topK {
		efSearch = topK
	}
	if efSearch > candidateLimit {
		efSearch = candidateLimit
	}
	if opts.HasCandidateRows {
		efSearch = min(efSearch, opts.CandidateRows.Count())
	}
	degree, err := v.layer0ExpansionDegreeV1()
	if err != nil {
		return nil, stats, err
	}
	if err := scratch.prepareHNSWSearchPack(rowCount, v.Header.VectorStride, degree, topK, efSearch, 0, 0, 0); err != nil {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 search scratch prepare: %w", err)
	}
	if opts.HasAllowedOrdinals || len(opts.TombstonedOrdinals) > 0 || len(opts.TombstonedDocIDs) > 0 {
		scratch.tombstonedOrdinals = opts.TombstonedOrdinals
		scratch.tombstonedDocIDs = opts.TombstonedDocIDs
		scratch.allowedOrdinals = opts.AllowedOrdinals
		scratch.hasAllowedOrdinals = opts.HasAllowedOrdinals
		if len(opts.TombstonedDocIDs) > 0 {
			scratch.tombstoneDocIDFn = v.documentIDForOrdinal
		}
		defer func() {
			scratch.tombstonedOrdinals = nil
			scratch.tombstonedDocIDs = nil
			scratch.tombstoneDocIDFn = nil
			scratch.allowedOrdinals = nil
			scratch.hasAllowedOrdinals = false
		}()
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
	}
	normalizedQuery := scratch.scoreScratch.Float32Values[:v.Header.VectorStride]
	if err := v.prepareNormalizedQuery(ctx, query, opts.CanonicalNormalizedQuery, normalizedQuery); err != nil {
		return nil, stats, err
	}
	countLoopEdges := !statsMode.minimal()
	var loopEdgeVisits uint64
	var visitedCandidates uint64
	defer func() {
		stats.Candidates = visitedCandidates
		if countLoopEdges {
			stats.Edges, stats.VisitedEdges = loopEdgeVisits, loopEdgeVisits
		}
	}()
	entryOrdinal := v.Header.EntryOrdinal
	if entryOrdinal < 0 || entryOrdinal >= rowCount {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 entry ordinal=%d outside rows=%d", entryOrdinal, rowCount)
	}
	traversalStart, traversalDistanceBefore := columnVectorGraphNativeSearchStartGraphTraversal(&stats)
	if opts.CandidateLimit == 0 || opts.StrictScoreBudget {
		maxLayer, err := v.maxLayerForOrdinal(entryOrdinal)
		if err != nil {
			return nil, stats, err
		}
		for layer := maxLayer; layer > 0; layer-- {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, stats, err
				}
			}
			entryOrdinal, err = v.greedyNearestAtLayerWithContextFast(ctx, normalizedQuery, entryOrdinal, layer, opts.ScoreBatchMode, scratch, &stats, countLoopEdges, &loopEdgeVisits, opts.CandidateLimit)
			if err != nil {
				return nil, stats, err
			}
		}
	}
	if opts.StrictScoreBudget && opts.CandidateLimit > 0 {
		// Upper layers may score a row repeatedly. Charge every invocation,
		// then preserve the existing distinct layer-0 candidate counter.
		candidateLimit = opts.CandidateLimit - int(stats.PreparedScoreCalls)
		if candidateLimit <= 0 {
			return nil, stats, errTypedGraphSearchBudget
		}
	}
	visitMarks := scratch.visitMarks
	visitEpoch := scratch.visitEpoch
	visitMarks[entryOrdinal] = visitEpoch

	if opts.HasCandidateRows {
		err = v.scoreFilteredSeed(normalizedQuery, entryOrdinal, efSearch, opts, scratch, &stats, &visitedCandidates)
	} else {
		err = v.scoreAndPushFrontierVisitedFast(normalizedQuery, entryOrdinal, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates)
	}
	if err != nil {
		return nil, stats, err
	}
	var layer0Offsets []uint64
	var layer0Neighbors []uint32
	hasDirectLayer0 := false
	if len(v.adjacencyOffsetChunks) > 0 && len(v.adjacencyNeighborChunks) > 0 {
		if len(v.adjacencyOffsetChunks[0].values) == 1 && len(v.adjacencyNeighborChunks[0].values) == 1 {
			layer0Offsets = v.adjacencyOffsetChunks[0].values[0]
			layer0Neighbors = v.adjacencyNeighborChunks[0].values[0]
			hasDirectLayer0 = len(layer0Offsets) >= rowCount+1
		}
	} else if len(v.AdjacencyLayers) > 0 {
		layer0Offsets = v.AdjacencyLayers[0].Offsets
		layer0Neighbors = v.AdjacencyLayers[0].Neighbors
		hasDirectLayer0 = len(layer0Offsets) >= rowCount+1
	}
	var layer0Expansions uint64
	var layer0AdjacencyElems uint64
	flushLayer0AdjacencyStats := func() {
		if layer0Expansions == 0 {
			return
		}
		stats.ExpansionFetches += layer0Expansions
		stats.AdjacencyExpansions += layer0Expansions
		stats.AdjacencyBytesRead += layer0AdjacencyElems * 4
		switch v.status {
		case columnHNSWSearchPackPreparedStatusDirect:
			stats.AdjacencyDirectViews += layer0Expansions
			stats.AdjacencyMmapDirectViews += layer0Expansions
			stats.AdjacencyPreparedCSRDirectViews += layer0Expansions
			stats.AdjacencyPreparedCSRMmapDirectViews += layer0Expansions
		case columnHNSWSearchPackPreparedStatusHeap:
			stats.AdjacencyHeapCopyTypedViews += layer0Expansions
		}
		layer0Expansions = 0
		layer0AdjacencyElems = 0
	}
	nextSeed := 0
	selectedSeed := 0
	rowCount64 := uint64(rowCount)
	rowCountU32 := uint32(rowCount)
	acornEnabled := hasDirectLayer0 &&
		!opts.HasCandidateRows &&
		opts.CandidateLimit == 0 &&
		!v.Header.HasAuxiliaryNavigation &&
		scratch.hasAllowedOrdinals &&
		len(scratch.allowedOrdinals) > 0 &&
		len(scratch.tombstonedOrdinals) == 0 &&
		len(scratch.tombstonedDocIDs) == 0 &&
		rowCount64 <= math.MaxUint32
	if acornEnabled {
		scratch.acornDeferredBridges = scratch.acornDeferredBridges[:0]
	}
	traversalSteps := 0
	for {
		if ctx != nil && traversalSteps&63 == 0 {
			if err := ctx.Err(); err != nil {
				flushLayer0AdjacencyStats()
				return nil, stats, err
			}
		}
		traversalSteps++
		if opts.CandidateLimit > 0 && visitedCandidates >= uint64(candidateLimit) {
			break
		}
		candidate, ok := scratch.popFrontierAccounting(&stats)
		if !ok {
			if acornEnabled && len(scratch.top) < efSearch && len(scratch.acornDeferredBridges) > 0 {
				batch := popAcornDeferredBridgeBatch(scratch)
				if err := v.scoreAndPushFrontierVisitedTileFast(normalizedQuery, batch, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates); err != nil {
					flushLayer0AdjacencyStats()
					return nil, stats, err
				}
				continue
			}
			if columnHNSWSearchPackStopsAtEmptyFrontier(v.Header.Version) {
				break
			}
			if len(scratch.top) >= efSearch {
				break
			}
			var seed int
			var seedOK bool
			if opts.HasCandidateRows {
				for selectedSeed < opts.CandidateRows.Count() {
					if stats.FilteredSeedInspections >= uint64(opts.CandidateLimit) {
						flushLayer0AdjacencyStats()
						stats.Candidates = visitedCandidates
						if countLoopEdges {
							stats.Edges, stats.VisitedEdges = loopEdgeVisits, loopEdgeVisits
						}
						columnVectorGraphNativeSearchFinishGraphTraversal(&stats, traversalStart, traversalDistanceBefore)
						return nil, stats, errTypedGraphSearchBudget
					}
					if ctx != nil && selectedSeed&63 == 0 {
						if err := ctx.Err(); err != nil {
							flushLayer0AdjacencyStats()
							return nil, stats, err
						}
					}
					stats.FilteredSeedInspections++
					seed, seedOK = typedGraphFilterOrdinalAt(opts.CandidateRows, selectedSeed)
					selectedSeed++
					if !seedOK {
						flushLayer0AdjacencyStats()
						return nil, stats, errColumnHNSWSearchPackSearchCandidateRows
					}
					if visitMarks[seed] != visitEpoch {
						break
					}
					seedOK = false
				}
			} else {
				seed, seedOK, err = columnHNSWSearchPackNextCandidateSeedWithContext(ctx, nextSeed, rowCount, visitMarks, visitEpoch)
			}
			if err != nil {
				flushLayer0AdjacencyStats()
				return nil, stats, err
			}
			if !seedOK {
				break
			}
			nextSeed = seed + 1
			visitMarks[seed] = visitEpoch

			if opts.HasCandidateRows {
				err = v.scoreFilteredSeed(normalizedQuery, seed, efSearch, opts, scratch, &stats, &visitedCandidates)
			} else {
				err = v.scoreAndPushFrontierVisitedFast(normalizedQuery, seed, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates)
			}
			if err != nil {
				flushLayer0AdjacencyStats()
				return nil, stats, err
			}
			continue
		}
		if columnVectorGraphLayer0SearchShouldStop(candidate, scratch.top, efSearch) {
			break
		}

		var adjacency []uint32
		if hasDirectLayer0 {
			ord := candidate.ordinal
			if uint(ord) >= uint(rowCount) {
				flushLayer0AdjacencyStats()
				return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=0 unavailable", ord)
			}
			start64, end64 := layer0Offsets[ord], layer0Offsets[ord+1]
			if end64 < start64 || end64 > uint64(len(layer0Neighbors)) || end64 > uint64(math.MaxInt) {
				flushLayer0AdjacencyStats()
				return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=0 bounds invalid", ord)
			}
			adjacency = layer0Neighbors[start64:end64]
			layer0Expansions++
			layer0AdjacencyElems += uint64(len(adjacency))
			if len(scratch.frontier) > 0 {
				nextOrd := scratch.frontier[0].ordinal
				if uint(nextOrd) < uint(rowCount) {
					nextStart := layer0Offsets[nextOrd]
					if nextStart < uint64(len(layer0Neighbors)) {
						vectorops.PrefetchT0(unsafe.Pointer(&layer0Neighbors[nextStart]))
					}
				}
			}
		} else {
			adjacency, err = v.adjacencyLayerForOrdinal(candidate.ordinal, 0, &stats)
			if err != nil {
				return nil, stats, err
			}
		}
		auxiliary := []uint32(nil)
		if v.Header.HasAuxiliaryNavigation {

			start, end := v.AuxiliaryNavigation.Offsets[candidate.ordinal], v.AuxiliaryNavigation.Offsets[candidate.ordinal+1]
			auxiliary = v.AuxiliaryNavigation.Neighbors[start:end]
		}
		if len(adjacency) == 0 && len(auxiliary) == 0 {
			continue
		}
		if len(auxiliary) > math.MaxInt-len(adjacency) {
			flushLayer0AdjacencyStats()
			return nil, stats, errColumnHNSWSearchPackSearchUnavailable
		}

		var tile []uint32
		if acornEnabled {
			if countLoopEdges {
				loopEdgeVisits += uint64(len(adjacency))
			}
			var extraExp, extraElems uint64
			var acornErr error
			tile, extraExp, extraElems, acornErr = expandLayer0Acorn1Tile(
				candidate.ordinal,
				adjacency,
				layer0Offsets,
				layer0Neighbors,
				scratch.allowedOrdinals,
				rowCountU32,
				false,
				nil,
				visitMarks,
				visitEpoch,
				len(scratch.top) < efSearch,
				len(scratch.frontier) == 0,
				scratch,
				countLoopEdges,
				&loopEdgeVisits,
			)
			if acornErr != nil {
				flushLayer0AdjacencyStats()
				return nil, stats, acornErr
			}
			layer0Expansions += extraExp
			layer0AdjacencyElems += extraElems
		} else {
			scratch.scoreTileRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.scoreTileRowIDs, len(adjacency)+len(auxiliary))
			tile = scratch.scoreTileRowIDs[:0]

			// Keep the serving path free of attribution work in this inner loop.
			for i, neighbor := range adjacency {
				if ctx != nil && i&255 == 0 {
					if err := ctx.Err(); err != nil {
						flushLayer0AdjacencyStats()
						return nil, stats, err
					}
				}
				if countLoopEdges {
					loopEdgeVisits++
				}
				if uint64(neighbor) >= rowCount64 {
					flushLayer0AdjacencyStats()
					return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 ordinal=%d adjacency[%d]=%d outside row_count=%d: %w", candidate.ordinal, i, neighbor, rowCount, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
				}
				neighborOrdinal := int(neighbor)
				if visitMarks[neighborOrdinal] == visitEpoch {
					continue
				}
				visitMarks[neighborOrdinal] = visitEpoch
				tile = append(tile, neighbor)
				if opts.CandidateLimit > 0 && uint64(len(tile))+visitedCandidates >= uint64(candidateLimit) {
					break
				}
			}
		}

		if len(tile) != 0 {
			if opts.HasCandidateRows {
				err = v.scoreFilteredTile(normalizedQuery, tile, efSearch, opts, scratch, &stats, &visitedCandidates)
			} else {
				err = v.scoreAndPushFrontierVisitedTileFast(normalizedQuery, tile, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates)
			}
			if err != nil {
				flushLayer0AdjacencyStats()
				return nil, stats, err
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					flushLayer0AdjacencyStats()
					return nil, stats, err
				}
			}
		}
		if opts.CandidateLimit > 0 && visitedCandidates >= uint64(candidateLimit) {
			continue
		}
		if len(auxiliary) == 0 {
			continue
		}
		tile = scratch.scoreTileRowIDs[:0]

		for i, neighbor := range auxiliary {
			if ctx != nil && i&255 == 0 {
				if err := ctx.Err(); err != nil {
					flushLayer0AdjacencyStats()
					return nil, stats, err
				}
			}
			if countLoopEdges {
				stats.AuxiliaryEdges++
			}
			if uint64(neighbor) >= rowCount64 {
				flushLayer0AdjacencyStats()
				return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 ordinal=%d auxiliary[%d]=%d outside row_count=%d: %w", candidate.ordinal, i, neighbor, rowCount, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
			neighborOrdinal := int(neighbor)
			if visitMarks[neighborOrdinal] == visitEpoch {
				continue
			}
			visitMarks[neighborOrdinal] = visitEpoch
			tile = append(tile, neighbor)
			if opts.CandidateLimit > 0 && uint64(len(tile))+visitedCandidates >= uint64(candidateLimit) {
				break
			}
		}

		if len(tile) != 0 {
			beforeCandidates, beforeFrontier := visitedCandidates, len(scratch.frontier)
			if opts.HasCandidateRows {
				err = v.scoreFilteredTile(normalizedQuery, tile, efSearch, opts, scratch, &stats, &visitedCandidates)
			} else {
				err = v.scoreAndPushFrontierVisitedTileFast(normalizedQuery, tile, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates)
			}
			if err != nil {
				flushLayer0AdjacencyStats()
				return nil, stats, err
			}
			if countLoopEdges {
				stats.AuxiliaryCandidates += visitedCandidates - beforeCandidates
				stats.AuxiliaryAdmissions += uint64(len(scratch.frontier) - beforeFrontier)
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					flushLayer0AdjacencyStats()
					return nil, stats, err
				}
			}
		}
	}
	flushLayer0AdjacencyStats()

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
	}
	stats.Candidates = visitedCandidates
	if countLoopEdges {
		stats.Edges = loopEdgeVisits
		stats.VisitedEdges = loopEdgeVisits
	}
	columnVectorGraphNativeSearchFinishGraphTraversal(&stats, traversalStart, traversalDistanceBefore)
	if (opts.StrictScoreBudget || opts.HasCandidateRows) && opts.CandidateLimit > 0 && candidateLimit < rowCount && visitedCandidates >= uint64(candidateLimit) {
		return nil, stats, errTypedGraphSearchBudget
	}
	if opts.HasCandidateRows && len(scratch.top) < min(opts.TopK, opts.CandidateRows.Count()) {
		return nil, stats, errTypedGraphSearchBudget
	}
	if len(scratch.top) == 0 {
		return scratch.results, stats, nil
	}
	if opts.SuppressOmittedResultMaterialization {
		return scratch.results, stats, nil
	}
	scratch.retainTopBestFirst(topK)
	if opts.OmitResultMaterialization {
		for _, candidate := range scratch.top {
			scratch.results = append(scratch.results, columnVectorGraphNativeSearchResult{Ordinal: candidate.ordinal, Score: candidate.score})
		}
		return scratch.results, stats, nil
	}
	if err := v.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}

func (v *columnHNSWSearchPackPreparedView) searchCosineWithContextTrace(ctx context.Context, query []float32, opts columnVectorGraphNativeSearchOptions, scratch *columnVectorGraphNativeSearchScratch, trace *columnHNSWSearchPackAttributionTrace) (_ []columnVectorGraphNativeSearchResult, stats columnVectorGraphNativeSearchStats, err error) {
	if trace == nil {
		return nil, stats, errColumnHNSWSearchPackSearchUnavailable
	}
	*trace = columnHNSWSearchPackAttributionTrace{}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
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
	if len(query) != v.Header.Dimensions {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 query dims=%d want %d: %w", len(query), v.Header.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	queryMode, err := opts.QueryMode.normalized()
	if err != nil {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 query mode: %w", err)
	}
	if queryMode != columnVectorGraphNativeSearchQueryModeExact || opts.QuantizedIndexName != "" || opts.QuantizedRerankCandidates != 0 {
		return nil, stats, errColumnHNSWSearchPackSearchUnsupportedMode
	}
	if opts.SuppressOmittedResultMaterialization && !opts.OmitResultMaterialization {
		return nil, stats, errColumnHNSWSearchPackSearchUnsupportedMode
	}
	if opts.HasCandidateRows {
		return nil, stats, errColumnHNSWSearchPackSearchCandidateRows
	}
	statsMode := opts.StatsMode.normalized()
	if !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return nil, stats, errColumnHNSWSearchPackSearchUnsupportedMode
	}
	columnVectorGraphNativeSearchStartWorkAccounting(&stats, statsMode)
	rowCount := v.Header.Rows
	topK := opts.TopK
	if topK < 0 {
		return nil, stats, errColumnVectorGraphNativeSearchTopKNegative
	}
	efSearch := opts.EfSearch
	if efSearch < 0 {
		return nil, stats, errColumnVectorGraphNativeSearchEfSearchNegative
	}
	candidateLimit := opts.CandidateLimit
	if candidateLimit < 0 {
		return nil, stats, errors.New("collections: hnsw_search_pack_v1 candidate limit cannot be negative")
	}
	if topK == 0 || rowCount == 0 {
		return nil, stats, nil
	}
	stats.CandidateRows = uint64(rowCount)
	if candidateLimit == 0 || candidateLimit > rowCount {
		candidateLimit = rowCount
	}
	if topK > candidateLimit {
		topK = candidateLimit
	}
	if topK > rowCount {
		topK = rowCount
	}
	if efSearch == 0 {
		efSearch = v.Header.EfSearch
	}
	if efSearch < topK {
		efSearch = topK
	}
	if efSearch > candidateLimit {
		efSearch = candidateLimit
	}
	degree, err := v.layer0ExpansionDegreeV1()
	if err != nil {
		return nil, stats, err
	}
	if err := scratch.prepareHNSWSearchPack(rowCount, v.Header.VectorStride, degree, topK, efSearch, 0, 0, 0); err != nil {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 search scratch prepare: %w", err)
	}
	if opts.HasAllowedOrdinals || len(opts.TombstonedOrdinals) > 0 || len(opts.TombstonedDocIDs) > 0 {
		scratch.tombstonedOrdinals = opts.TombstonedOrdinals
		scratch.tombstonedDocIDs = opts.TombstonedDocIDs
		scratch.allowedOrdinals = opts.AllowedOrdinals
		scratch.hasAllowedOrdinals = opts.HasAllowedOrdinals
		if len(opts.TombstonedDocIDs) > 0 {
			scratch.tombstoneDocIDFn = v.documentIDForOrdinal
		}
		defer func() {
			scratch.tombstonedOrdinals = nil
			scratch.tombstonedDocIDs = nil
			scratch.tombstoneDocIDFn = nil
			scratch.allowedOrdinals = nil
			scratch.hasAllowedOrdinals = false
		}()
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	normalizedQuery := scratch.scoreScratch.Float32Values[:v.Header.VectorStride]
	if err := v.prepareNormalizedQuery(ctx, query, opts.CanonicalNormalizedQuery, normalizedQuery); err != nil {
		return nil, stats, err
	}
	countLoopEdges := !statsMode.minimal()
	var loopEdgeVisits uint64
	var visitedCandidates uint64
	defer func() {
		if errors.Is(err, errTypedGraphSearchBudget) {
			trace.Termination = "candidate_limit"
		}
		stats.Candidates = visitedCandidates
		if countLoopEdges {
			stats.Edges, stats.VisitedEdges = loopEdgeVisits, loopEdgeVisits
		}
	}()
	entryOrdinal := v.Header.EntryOrdinal
	if entryOrdinal < 0 || entryOrdinal >= rowCount {
		return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 entry ordinal=%d outside rows=%d", entryOrdinal, rowCount)
	}
	traversalStart, traversalDistanceBefore := columnVectorGraphNativeSearchStartGraphTraversal(&stats)
	if opts.CandidateLimit == 0 || opts.StrictScoreBudget {
		trace.LevelOrdinals = append(trace.LevelOrdinals, uint32(entryOrdinal))
		maxLayer, err := v.maxLayerForOrdinal(entryOrdinal)
		if err != nil {
			return nil, stats, err
		}
		for layer := maxLayer; layer > 0; layer-- {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			entryOrdinal, err = v.greedyNearestAtLayerWithContextTrace(ctx, normalizedQuery, entryOrdinal, layer, layer == maxLayer, opts.ScoreBatchMode, scratch, &stats, countLoopEdges, &loopEdgeVisits, trace, opts.CandidateLimit)
			if err != nil {
				return nil, stats, err
			}
		}
	}
	if opts.StrictScoreBudget && opts.CandidateLimit > 0 {
		// Upper layers may score a row repeatedly. Charge every invocation,
		// then preserve the existing distinct layer-0 candidate counter.
		candidateLimit = opts.CandidateLimit - int(stats.PreparedScoreCalls)
		if candidateLimit <= 0 {
			return nil, stats, errTypedGraphSearchBudget
		}
	}
	visitMarks := scratch.visitMarks
	visitEpoch := scratch.visitEpoch
	visitMarks[entryOrdinal] = visitEpoch
	trace.ScoreOrdinals = append(trace.ScoreOrdinals, uint32(entryOrdinal))
	if err := v.scoreAndPushFrontierVisited(normalizedQuery, entryOrdinal, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates, trace); err != nil {
		return nil, stats, err
	}
	nextSeed := 0
	rowCount64 := uint64(rowCount)
	traversalSteps := 0
	var termination string
	for {
		if traversalSteps&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
		}
		traversalSteps++
		if opts.CandidateLimit > 0 && visitedCandidates >= uint64(candidateLimit) {
			termination = "candidate_limit"
			break
		}
		candidate, ok := scratch.popFrontierAccounting(&stats)
		if !ok {
			if columnHNSWSearchPackStopsAtEmptyFrontier(v.Header.Version) {
				termination = "frontier_empty"
				break
			}
			if len(scratch.top) >= efSearch {
				termination = "frontier_empty_retained_full"
				break
			}
			seed, seedOK, err := columnHNSWSearchPackNextCandidateSeedWithContext(ctx, nextSeed, rowCount, visitMarks, visitEpoch)
			if err != nil {
				return nil, stats, err
			}
			if !seedOK {
				termination = "frontier_empty_no_seed"
				break
			}
			nextSeed = seed + 1
			visitMarks[seed] = visitEpoch
			trace.ScoreOrdinals = append(trace.ScoreOrdinals, uint32(seed))
			if err := v.scoreAndPushFrontierVisited(normalizedQuery, seed, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates, trace); err != nil {
				return nil, stats, err
			}
			continue
		}
		if columnVectorGraphLayer0SearchShouldStop(candidate, scratch.top, efSearch) {
			termination = "distance_bound"
			break
		}
		trace.AdjacencyReads = append(trace.AdjacencyReads, columnHNSWSearchPackPageRead{Layer: 0, Ordinal: candidate.ordinal})
		adjacency, err := v.adjacencyLayerForOrdinal(candidate.ordinal, 0, &stats)
		if err != nil {
			return nil, stats, err
		}
		auxiliary := []uint32(nil)
		if v.Header.HasAuxiliaryNavigation {
			trace.AdjacencyReads = append(trace.AdjacencyReads, columnHNSWSearchPackPageRead{Ordinal: candidate.ordinal, Auxiliary: true})
			start, end := v.AuxiliaryNavigation.Offsets[candidate.ordinal], v.AuxiliaryNavigation.Offsets[candidate.ordinal+1]
			auxiliary = v.AuxiliaryNavigation.Neighbors[start:end]
		}
		if len(adjacency) == 0 && len(auxiliary) == 0 {
			continue
		}
		if len(auxiliary) > math.MaxInt-len(adjacency) {
			return nil, stats, errColumnHNSWSearchPackSearchUnavailable
		}
		scratch.scoreTileRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.scoreTileRowIDs, len(adjacency)+len(auxiliary))
		tile := scratch.scoreTileRowIDs[:0]
		nativeEvents := make([]int, 0, len(adjacency))
		for i, neighbor := range adjacency {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, stats, err
				}
			}
			if countLoopEdges {
				loopEdgeVisits++
			}
			if uint64(neighbor) >= rowCount64 {
				return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 ordinal=%d adjacency[%d]=%d outside row_count=%d: %w", candidate.ordinal, i, neighbor, rowCount, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
			neighborOrdinal := int(neighbor)
			eventIndex := len(trace.EdgeEvents)
			trace.EdgeEvents = append(trace.EdgeEvents, columnHNSWSearchPackEdgeAttribution{Layer: 0, SourceOrdinal: candidate.ordinal, DestinationOrdinal: neighborOrdinal})
			if visitMarks[neighborOrdinal] == visitEpoch {
				continue
			}
			visitMarks[neighborOrdinal] = visitEpoch
			tile = append(tile, neighbor)
			trace.EdgeEvents[eventIndex].NewlyVisited = true
			nativeEvents = append(nativeEvents, eventIndex)
			if opts.CandidateLimit > 0 && uint64(len(tile))+visitedCandidates >= uint64(candidateLimit) {
				break
			}
		}
		if len(tile) != 0 {
			for _, id := range tile {
				trace.ScoreOrdinals = append(trace.ScoreOrdinals, id)
			}
			if err := v.scoreAndPushFrontierVisitedTile(normalizedQuery, tile, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates, trace, nativeEvents); err != nil {
				return nil, stats, err
			}
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
		}
		if opts.CandidateLimit > 0 && visitedCandidates >= uint64(candidateLimit) {
			continue
		}
		tile = scratch.scoreTileRowIDs[:0]
		auxiliaryEvents := make([]int, 0, len(auxiliary))
		for i, neighbor := range auxiliary {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, stats, err
				}
			}
			if countLoopEdges {
				stats.AuxiliaryEdges++
			}
			if uint64(neighbor) >= rowCount64 {
				return nil, stats, fmt.Errorf("collections: hnsw_search_pack_v1 ordinal=%d auxiliary[%d]=%d outside row_count=%d: %w", candidate.ordinal, i, neighbor, rowCount, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
			neighborOrdinal := int(neighbor)
			eventIndex := len(trace.EdgeEvents)
			trace.EdgeEvents = append(trace.EdgeEvents, columnHNSWSearchPackEdgeAttribution{Layer: 0, SourceOrdinal: candidate.ordinal, DestinationOrdinal: neighborOrdinal, Auxiliary: true})
			if visitMarks[neighborOrdinal] == visitEpoch {
				continue
			}
			visitMarks[neighborOrdinal] = visitEpoch
			tile = append(tile, neighbor)
			trace.EdgeEvents[eventIndex].NewlyVisited = true
			auxiliaryEvents = append(auxiliaryEvents, eventIndex)
			if opts.CandidateLimit > 0 && uint64(len(tile))+visitedCandidates >= uint64(candidateLimit) {
				break
			}
		}
		if len(tile) != 0 {
			for _, id := range tile {
				trace.ScoreOrdinals = append(trace.ScoreOrdinals, id)
			}
			beforeCandidates, beforeFrontier := visitedCandidates, len(scratch.frontier)
			if err := v.scoreAndPushFrontierVisitedTile(normalizedQuery, tile, efSearch, opts.ScoreBatchMode, scratch, &stats, &visitedCandidates, trace, auxiliaryEvents); err != nil {
				return nil, stats, err
			}
			if countLoopEdges {
				stats.AuxiliaryCandidates += visitedCandidates - beforeCandidates
				stats.AuxiliaryAdmissions += uint64(len(scratch.frontier) - beforeFrontier)
			}
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
		}
	}
	trace.Termination = termination
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	stats.Candidates = visitedCandidates
	if countLoopEdges {
		stats.Edges = loopEdgeVisits
		stats.VisitedEdges = loopEdgeVisits
	}
	columnVectorGraphNativeSearchFinishGraphTraversal(&stats, traversalStart, traversalDistanceBefore)
	if opts.StrictScoreBudget && opts.CandidateLimit > 0 && candidateLimit < rowCount && visitedCandidates >= uint64(candidateLimit) {
		return nil, stats, errTypedGraphSearchBudget
	}
	if len(scratch.top) == 0 {
		return scratch.results, stats, nil
	}
	if opts.SuppressOmittedResultMaterialization {
		return scratch.results, stats, nil
	}
	scratch.retainTopBestFirst(topK)
	if opts.OmitResultMaterialization {
		for _, candidate := range scratch.top {
			scratch.results = append(scratch.results, columnVectorGraphNativeSearchResult{Ordinal: candidate.ordinal, Score: candidate.score})
		}
		return scratch.results, stats, nil
	}
	if err := v.fetchTopSearchResults(scratch, &stats); err != nil {
		return nil, stats, err
	}
	return scratch.results, stats, nil
}

func columnHNSWSearchPackNextCandidateSeed(start int, rowCount int, visitMarks []uint16, visitEpoch uint16) (int, bool) {
	ordinal, ok, _ := columnHNSWSearchPackNextCandidateSeedWithContext(context.Background(), start, rowCount, visitMarks, visitEpoch)
	return ordinal, ok
}

func columnHNSWSearchPackStopsAtEmptyFrontier(version uint16) bool {
	return version == columnHNSWSearchPackVersionV5 || version == columnHNSWSearchPackVersionV6 || version == columnHNSWSearchPackVersionV7
}

func columnHNSWSearchPackNextCandidateSeedWithContext(ctx context.Context, start int, rowCount int, visitMarks []uint16, visitEpoch uint16) (int, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if start < 0 {
		start = 0
	}
	for ordinal := start; ordinal < rowCount; ordinal++ {
		if (ordinal-start)&255 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
		}
		if len(visitMarks) > ordinal && visitMarks[ordinal] == visitEpoch {
			continue
		}
		return ordinal, true, nil
	}
	return 0, false, nil
}

func (v *columnHNSWSearchPackPreparedView) maxLayerForOrdinal(ordinal int) (int, error) {
	if v == nil || ordinal < 0 || ordinal >= v.Header.Rows {
		return 0, fmt.Errorf("collections: hnsw_search_pack_v1 max-layer ordinal=%d unavailable", ordinal)
	}
	level, ok := v.levelChunks.at(uint64(ordinal))
	if !ok && ordinal < len(v.Levels) {
		level, ok = v.Levels[ordinal], true
	}
	if !ok {
		return 0, fmt.Errorf("collections: hnsw_search_pack_v1 max-layer ordinal=%d unavailable", ordinal)
	}
	return int(level), nil
}

func (v *columnHNSWSearchPackPreparedView) greedyNearestAtLayer(normalizedQuery []float32, entryOrdinal int, layer int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, countLoopEdges bool, loopEdgeVisits *uint64) (int, error) {
	return v.greedyNearestAtLayerWithContext(context.Background(), normalizedQuery, entryOrdinal, layer, scoreBatchMode, scratch, stats, countLoopEdges, loopEdgeVisits)
}

func (v *columnHNSWSearchPackPreparedView) greedyNearestAtLayerWithContext(ctx context.Context, normalizedQuery []float32, entryOrdinal int, layer int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, countLoopEdges bool, loopEdgeVisits *uint64) (int, error) {
	return v.greedyNearestAtLayerWithContextFast(ctx, normalizedQuery, entryOrdinal, layer, scoreBatchMode, scratch, stats, countLoopEdges, loopEdgeVisits, 0)
}

func (v *columnHNSWSearchPackPreparedView) greedyNearestAtLayerWithContextFast(ctx context.Context, normalizedQuery []float32, entryOrdinal int, layer int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, countLoopEdges bool, loopEdgeVisits *uint64, scoreLimit int) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if scoreLimit > 0 && stats.PreparedScoreCalls >= uint64(scoreLimit) {
		return 0, errTypedGraphSearchBudget
	}
	best := entryOrdinal
	bestScore, err := v.scoreOrdinal(normalizedQuery, best, scoreBatchMode, scratch, stats)
	if err != nil {
		return 0, err
	}
	changed := true
	for changed {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		changed = false
		adjacency, err := v.adjacencyLayerForOrdinal(best, layer, stats)
		if err != nil {
			return 0, err
		}
		if len(adjacency) == 0 {
			continue
		}
		truncated := false
		if scoreLimit > 0 {
			remaining := uint64(scoreLimit) - stats.PreparedScoreCalls
			if remaining == 0 {
				return 0, errTypedGraphSearchBudget
			}
			if uint64(len(adjacency)) > remaining {
				adjacency = adjacency[:int(remaining)]
				truncated = true
			}
		}
		for i, neighbor := range adjacency {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			if countLoopEdges && loopEdgeVisits != nil {
				(*loopEdgeVisits)++
			}
			if uint64(neighbor) >= uint64(v.Header.Rows) {
				return 0, fmt.Errorf("collections: hnsw_search_pack_v1 ordinal=%d layer=%d adjacency[%d]=%d outside row_count=%d: %w", best, layer, i, neighbor, v.Header.Rows, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
		}
		scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, len(adjacency))
		scores, err := v.scoreRowIDs(normalizedQuery, adjacency, scratch.scoreTileScores, scoreBatchMode, scratch, stats)
		if err != nil {
			return 0, err
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if truncated {
			return 0, errTypedGraphSearchBudget
		}
		for i, neighborRowID := range adjacency {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			neighborOrdinal := int(neighborRowID)
			score := scores[i]
			if score > bestScore || (score == bestScore && neighborOrdinal < best) {
				best, bestScore, changed = neighborOrdinal, score, true
			}
		}
	}
	return best, nil
}
func (v *columnHNSWSearchPackPreparedView) greedyNearestAtLayerWithContextTrace(ctx context.Context, normalizedQuery []float32, entryOrdinal int, layer int, initialEntry bool, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, countLoopEdges bool, loopEdgeVisits *uint64, trace *columnHNSWSearchPackAttributionTrace, scoreLimit int) (int, error) {
	if trace == nil {
		return 0, errColumnHNSWSearchPackSearchUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if scoreLimit > 0 && stats.PreparedScoreCalls >= uint64(scoreLimit) {
		return 0, errTypedGraphSearchBudget
	}
	best := entryOrdinal
	trace.ScoreOrdinals = append(trace.ScoreOrdinals, uint32(best))
	bestScore, err := v.scoreOrdinal(normalizedQuery, best, scoreBatchMode, scratch, stats)
	if err != nil {
		return 0, err
	}
	if initialEntry {
		trace.SeedEvents = append(trace.SeedEvents, columnHNSWSearchPackSeedAttribution{Ordinal: best, Score: bestScore, InitialEntry: true})
	}
	changed := true
	for changed {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		changed = false
		trace.AdjacencyReads = append(trace.AdjacencyReads, columnHNSWSearchPackPageRead{Layer: layer, Ordinal: best})
		adjacency, err := v.adjacencyLayerForOrdinal(best, layer, stats)
		if err != nil {
			return 0, err
		}
		if len(adjacency) == 0 {
			continue
		}
		truncated := false
		if scoreLimit > 0 {
			remaining := uint64(scoreLimit) - stats.PreparedScoreCalls
			if remaining == 0 {
				return 0, errTypedGraphSearchBudget
			}
			if uint64(len(adjacency)) > remaining {
				adjacency = adjacency[:int(remaining)]
				truncated = true
			}
		}
		for i, neighbor := range adjacency {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			if countLoopEdges && loopEdgeVisits != nil {
				(*loopEdgeVisits)++
			}
			if uint64(neighbor) >= uint64(v.Header.Rows) {
				return 0, fmt.Errorf("collections: hnsw_search_pack_v1 ordinal=%d layer=%d adjacency[%d]=%d outside row_count=%d: %w", best, layer, i, neighbor, v.Header.Rows, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
		}
		scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, len(adjacency))
		scores, err := v.scoreRowIDs(normalizedQuery, adjacency, scratch.scoreTileScores, scoreBatchMode, scratch, stats)
		for _, id := range adjacency[:len(scores)] {
			trace.ScoreOrdinals = append(trace.ScoreOrdinals, id)
		}
		if err != nil {
			return 0, err
		}
		for i, neighborRowID := range adjacency {
			trace.EdgeEvents = append(trace.EdgeEvents, columnHNSWSearchPackEdgeAttribution{Layer: layer, SourceOrdinal: best, DestinationOrdinal: int(neighborRowID), Scored: true, Score: scores[i]})
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if truncated {
			return 0, errTypedGraphSearchBudget
		}
		for i, neighborRowID := range adjacency {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			neighborOrdinal := int(neighborRowID)
			score := scores[i]
			if score > bestScore || (score == bestScore && neighborOrdinal < best) {
				trace.EdgeEvents[len(trace.EdgeEvents)-len(adjacency)+i].StateImprovement = true
				best = neighborOrdinal
				bestScore = score
				changed = true
			}
		}
	}
	return best, nil
}

func (v *columnHNSWSearchPackPreparedView) scoreAndPushFrontierVisited(normalizedQuery []float32, ordinal, topK int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, visitedCandidates *uint64, trace *columnHNSWSearchPackAttributionTrace) error {
	if trace == nil {
		return errColumnHNSWSearchPackSearchUnavailable
	}
	score, err := v.scoreOrdinal(normalizedQuery, ordinal, scoreBatchMode, scratch, stats)
	if err != nil {
		return err
	}
	if visitedCandidates != nil {
		(*visitedCandidates)++
	}
	candidate := columnVectorGraphSearchCandidate{ordinal: ordinal, score: score}
	admitted := scratch.insertTop(topK, candidate)
	if admitted {
		scratch.pushFrontierAccounting(candidate, stats)
	}
	trace.SeedCandidates++
	if admitted {
		trace.SeedAdmissions++
	}
	trace.SeedEvents = append(trace.SeedEvents, columnHNSWSearchPackSeedAttribution{Ordinal: ordinal, Score: score, TopAdmission: admitted, FrontierAdmission: admitted})
	return nil
}

func (v *columnHNSWSearchPackPreparedView) scoreAndPushFrontierVisitedFast(normalizedQuery []float32, ordinal, topK int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, visitedCandidates *uint64) error {
	score, err := v.scoreOrdinal(normalizedQuery, ordinal, scoreBatchMode, scratch, stats)
	if err != nil {
		return err
	}
	if visitedCandidates != nil {
		(*visitedCandidates)++
	}
	candidate := columnVectorGraphSearchCandidate{ordinal: ordinal, score: score}
	if scratch.insertTop(topK, candidate) {
		scratch.pushFrontierAccounting(candidate, stats)
	}
	return nil
}

func (v *columnHNSWSearchPackPreparedView) scoreAndPushFrontierVisitedTile(normalizedQuery []float32, rowIDs []uint32, topK int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, visitedCandidates *uint64, trace *columnHNSWSearchPackAttributionTrace, eventIndices []int) error {
	if trace == nil {
		return errColumnHNSWSearchPackSearchUnavailable
	}
	if len(rowIDs) == 0 {
		return nil
	}
	if v.Header.Metric != VectorMetricL2 && scoreBatchMode != columnVectorGraphScoreBatchModeScalar && len(rowIDs) > 1 && scratch != nil && len(normalizedQuery) >= v.Header.VectorStride && len(v.NormalizedVectors) == v.Header.Rows*v.Header.VectorStride {
		scratch.scoreTileDots = ensureColumnVectorGraphNativeFloat32Scratch(scratch.scoreTileDots, len(rowIDs))
		dots := scratch.scoreTileDots[:len(rowIDs)]
		scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
		status := vectorops.DotFloat32IndexedPrevalidated(dots, v.NormalizedVectors, normalizedQuery[:v.Header.VectorStride], rowIDs, v.Header.VectorStride)
		columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
		if !status.Invalid && status.Rows == len(rowIDs) {
			recordColumnHNSWSearchPackScoreBatchStats(stats, len(rowIDs), status.Optimized, status.Fallback)
			v.recordScoreStats(stats, len(rowIDs))
			if visitedCandidates != nil {
				*visitedCandidates += uint64(len(rowIDs))
			}
			for i, rowID := range rowIDs {
				score := float64(dots[i])
				if v.Header.Metric == VectorMetricInnerProduct && (math.IsNaN(score) || math.IsInf(score, 0)) {
					if vec, ok := v.normalizedVectorForOrdinal(int(rowID)); ok {
						score = columnVectorGraphNativeDotProductFloat64(normalizedQuery[:v.Header.Dimensions], vec)
					}
				}
				candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: score}
				admitted := scratch.insertTop(topK, candidate)
				if admitted {
					scratch.pushFrontierAccounting(candidate, stats)
				}
				if i < len(eventIndices) {
					event := &trace.EdgeEvents[eventIndices[i]]
					event.Scored, event.Score, event.TopAdmission, event.FrontierAdmission, event.StateImprovement = true, candidate.score, admitted, admitted, admitted
				}
			}
			return nil
		}
	}
	scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, len(rowIDs))
	scores, err := v.scoreRowIDs(normalizedQuery, rowIDs, scratch.scoreTileScores, scoreBatchMode, scratch, stats)
	if visitedCandidates != nil {
		*visitedCandidates += uint64(len(scores))
	}
	if err != nil {
		return err
	}
	for i, rowID := range rowIDs {
		candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: scores[i]}
		admitted := scratch.insertTop(topK, candidate)
		if admitted {
			scratch.pushFrontierAccounting(candidate, stats)
		}
		if i < len(eventIndices) {
			event := &trace.EdgeEvents[eventIndices[i]]
			event.Scored, event.Score, event.TopAdmission, event.FrontierAdmission, event.StateImprovement = true, candidate.score, admitted, admitted, admitted
		}
	}
	return nil
}

// scoreAndPushFrontierVisitedTileFast is the normal serving path.  Keep it
// independent of attribution so an opt-in diagnostic cannot add per-candidate
// work to ordinary searches.
func (v *columnHNSWSearchPackPreparedView) scoreAndPushFrontierVisitedTileFast(normalizedQuery []float32, rowIDs []uint32, topK int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, visitedCandidates *uint64) error {
	if len(rowIDs) == 0 {
		return nil
	}
	if v.Header.Metric != VectorMetricL2 && scoreBatchMode != columnVectorGraphScoreBatchModeScalar && len(rowIDs) > 1 && scratch != nil && len(normalizedQuery) >= v.Header.VectorStride && len(v.NormalizedVectors) == v.Header.Rows*v.Header.VectorStride {
		scratch.scoreTileDots = ensureColumnVectorGraphNativeFloat32Scratch(scratch.scoreTileDots, len(rowIDs))
		dots := scratch.scoreTileDots[:len(rowIDs)]
		scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
		status := vectorops.DotFloat32IndexedPrevalidated(dots, v.NormalizedVectors, normalizedQuery[:v.Header.VectorStride], rowIDs, v.Header.VectorStride)
		columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
		if !status.Invalid && status.Rows == len(rowIDs) {
			recordColumnHNSWSearchPackScoreBatchStats(stats, len(rowIDs), status.Optimized, status.Fallback)
			v.recordScoreStats(stats, len(rowIDs))
			if visitedCandidates != nil {
				*visitedCandidates += uint64(len(rowIDs))
			}
			for i, rowID := range rowIDs {
				score := float64(dots[i])
				if v.Header.Metric == VectorMetricInnerProduct && (math.IsNaN(score) || math.IsInf(score, 0)) {
					if vec, ok := v.normalizedVectorForOrdinal(int(rowID)); ok {
						score = columnVectorGraphNativeDotProductFloat64(normalizedQuery[:v.Header.Dimensions], vec)
					}
				}
				candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: score}
				if scratch.insertTop(topK, candidate) {
					scratch.pushFrontierAccounting(candidate, stats)
				}
			}
			return nil
		}
	}
	scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, len(rowIDs))
	scores, err := v.scoreRowIDs(normalizedQuery, rowIDs, scratch.scoreTileScores, scoreBatchMode, scratch, stats)
	if visitedCandidates != nil {
		*visitedCandidates += uint64(len(scores))
	}
	if err != nil {
		return err
	}
	for i, rowID := range rowIDs {
		candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: scores[i]}
		if scratch.insertTop(topK, candidate) {
			scratch.pushFrontierAccounting(candidate, stats)
		}
	}
	return nil
}

func (v *columnHNSWSearchPackPreparedView) scoreOrdinal(normalizedQuery []float32, ordinal int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if v == nil || ordinal < 0 || ordinal >= v.Header.Rows {
		return 0, fmt.Errorf("collections: hnsw_search_pack_v1 vector ordinal=%d unavailable", ordinal)
	}
	if len(normalizedQuery) < v.Header.Dimensions {
		return 0, fmt.Errorf("collections: hnsw_search_pack_v1 vector ordinal=%d shape mismatch", ordinal)
	}
	vector, ok := v.normalizedVectorForOrdinal(ordinal)
	if !ok {
		return 0, fmt.Errorf("collections: hnsw_search_pack_v1 vector ordinal=%d crosses a chunk", ordinal)
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	var score float64
	if v.Header.Metric == VectorMetricL2 {
		score = -columnVectorGraphNativeL2SquaredFloat64(normalizedQuery[:v.Header.Dimensions], vector)
	} else {
		score = float64(vectorDotProductFloat32(normalizedQuery[:v.Header.Dimensions], vector))
		if v.Header.Metric == VectorMetricInnerProduct && (math.IsNaN(score) || math.IsInf(score, 0)) {
			score = columnVectorGraphNativeDotProductFloat64(normalizedQuery[:v.Header.Dimensions], vector)
		}
		if v.Header.ExternalNormalizedVectors {
			score = clampCosineNormalizedF32V1Score(score)
		}
	}
	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	optimized := scoreBatchMode != columnVectorGraphScoreBatchModeScalar && vectorops.DotFloat32OptimizedEligible(v.Header.Dimensions)
	recordColumnHNSWSearchPackScoreBatchStats(stats, 1, optimized, !optimized)
	v.recordScoreStats(stats, 1)
	_ = scratch
	return score, nil
}

func (v *columnHNSWSearchPackPreparedView) normalizedVectorForOrdinal(ordinal int) ([]float32, bool) {
	if v == nil || ordinal < 0 || ordinal >= v.Header.Rows {
		return nil, false
	}
	start := uint64(ordinal * v.Header.VectorStride)
	if vector, ok := v.normalizedVectorChunks.span(start, start+uint64(v.Header.Dimensions)); ok {
		return vector, true
	}
	end := start + uint64(v.Header.Dimensions)
	if end > uint64(len(v.NormalizedVectors)) || end > uint64(math.MaxInt) {
		return nil, false
	}
	return v.NormalizedVectors[int(start):int(end)], true
}

func (v *columnHNSWSearchPackPreparedView) scoreRowIDs(normalizedQuery []float32, rowIDs []uint32, dst []float64, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(rowIDs) {
		dst = make([]float64, len(rowIDs))
	} else {
		dst = dst[:len(rowIDs)]
	}
	if len(rowIDs) == 0 {
		return dst, nil
	}
	// The external-vector format is Q2's canonical score plane. Its exact
	// shortlist must always cross the indexed vectorops seam, including a
	// singleton shortlist, and must never turn an invalid batch into a scalar
	// rescore. The vectorops implementation itself may use its supported scalar
	// fallback; that is still the same single batched score contract.
	if v.Header.ExternalNormalizedVectors {
		if v == nil || scratch == nil || v.Header.VectorStride <= 0 || len(normalizedQuery) < v.Header.VectorStride {
			return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
		}
		scratch.scoreTileDots = ensureColumnVectorGraphNativeFloat32Scratch(scratch.scoreTileDots, len(rowIDs))
		dots := scratch.scoreTileDots[:len(rowIDs)]
		scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
		status := vectorops.DotFloat32IndexedPrevalidated(dots, v.NormalizedVectors, normalizedQuery[:v.Header.VectorStride], rowIDs, v.Header.VectorStride)
		columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
		if status.Invalid || status.Rows != len(rowIDs) {
			return dst[:0], ErrVectorIndexSnapshotMismatch
		}
		for i := range rowIDs {
			dst[i] = clampCosineNormalizedF32V1Score(float64(dots[i]))
		}
		recordColumnHNSWSearchPackScoreBatchStats(stats, len(rowIDs), status.Optimized, status.Fallback)
		v.recordScoreStats(stats, len(rowIDs))
		if stats != nil {
			count := uint64(len(rowIDs))
			stats.PackedExactScoreCalls++
			stats.PackedExactScoreCandidates += count
			stats.PackedExactVectorBytesRead += count * uint64(v.Header.Dimensions) * 4
		}
		return dst, nil
	}
	if v.Header.Metric != VectorMetricL2 && scoreBatchMode != columnVectorGraphScoreBatchModeScalar && len(rowIDs) > 1 && scratch != nil && len(normalizedQuery) >= v.Header.VectorStride && len(v.NormalizedVectors) == v.Header.Rows*v.Header.VectorStride {
		scratch.scoreTileDots = ensureColumnVectorGraphNativeFloat32Scratch(scratch.scoreTileDots, len(rowIDs))
		dots := scratch.scoreTileDots[:len(rowIDs)]
		scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
		status := vectorops.DotFloat32IndexedPrevalidated(dots, v.NormalizedVectors, normalizedQuery[:v.Header.VectorStride], rowIDs, v.Header.VectorStride)
		columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
		if !status.Invalid && status.Rows == len(rowIDs) {
			for i := range rowIDs {
				score := float64(dots[i])
				if v.Header.Metric == VectorMetricInnerProduct && (math.IsNaN(score) || math.IsInf(score, 0)) {
					if vec, ok := v.normalizedVectorForOrdinal(int(rowIDs[i])); ok {
						score = columnVectorGraphNativeDotProductFloat64(normalizedQuery[:v.Header.Dimensions], vec)
					}
				}
				dst[i] = score
				if v.Header.ExternalNormalizedVectors {
					dst[i] = clampCosineNormalizedF32V1Score(dst[i])
				}
			}
			recordColumnHNSWSearchPackScoreBatchStats(stats, len(rowIDs), status.Optimized, status.Fallback)
			v.recordScoreStats(stats, len(rowIDs))
			return dst, nil
		}
	}
	if v.Header.Metric != VectorMetricL2 && scoreBatchMode != columnVectorGraphScoreBatchModeScalar && len(rowIDs) > 1 && scratch != nil && len(normalizedQuery) >= v.Header.VectorStride && len(v.normalizedVectorChunks.values) > 1 {
		if scores, ok := v.scoreSegmentedRowIDs(normalizedQuery, rowIDs, dst, scratch, stats); ok {
			return scores, nil
		}
	}
	scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
	for i, rowID := range rowIDs {
		score, err := v.scoreOrdinal(normalizedQuery, int(rowID), scoreBatchMode, scratch, nil)
		if err != nil {
			columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
			v.recordScoreStats(stats, i)
			return dst[:i], err
		}
		dst[i] = score
	}
	columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
	optimized := len(rowIDs) == 1 && scoreBatchMode != columnVectorGraphScoreBatchModeScalar && vectorops.DotFloat32OptimizedEligible(v.Header.Dimensions)
	recordColumnHNSWSearchPackScoreBatchStats(stats, len(rowIDs), optimized, !optimized)
	v.recordScoreStats(stats, len(rowIDs))
	return dst, nil
}

func (v *columnHNSWSearchPackPreparedView) scoreSegmentedRowIDs(normalizedQuery []float32, rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, bool) {
	if v == nil || scratch == nil || v.Header.VectorStride <= 0 || len(normalizedQuery) < v.Header.VectorStride {
		return dst[:0], false
	}
	chunkForRow := func(row uint32) (int, uint32, bool) {
		start := uint64(row) * uint64(v.Header.VectorStride)
		if row >= uint32(v.Header.Rows) || start >= v.normalizedVectorChunks.length {
			return 0, 0, false
		}
		chunk := sort.Search(len(v.normalizedVectorChunks.values), func(i int) bool { return v.normalizedVectorChunks.starts[i+1] > start })
		if chunk >= len(v.normalizedVectorChunks.values) {
			return 0, 0, false
		}
		local := start - v.normalizedVectorChunks.starts[chunk]
		if local%uint64(v.Header.VectorStride) != 0 || local/uint64(v.Header.VectorStride) > math.MaxUint32 {
			return 0, 0, false
		}
		return chunk, uint32(local / uint64(v.Header.VectorStride)), true
	}
	scratch.segmentedScoreRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.segmentedScoreRowIDs, len(rowIDs))
	scratch.scoreTileDots = ensureColumnVectorGraphNativeFloat32Scratch(scratch.scoreTileDots, len(rowIDs))
	for runStart := 0; runStart < len(rowIDs); {
		chunk, _, ok := chunkForRow(rowIDs[runStart])
		if !ok {
			return dst[:0], false
		}
		runEnd := runStart + 1
		for runEnd < len(rowIDs) {
			next, _, nextOK := chunkForRow(rowIDs[runEnd])
			if !nextOK || next != chunk {
				break
			}
			runEnd++
		}
		localRows := scratch.segmentedScoreRowIDs[:runEnd-runStart]
		for i, row := range rowIDs[runStart:runEnd] {
			_, localRows[i], ok = chunkForRow(row)
			if !ok {
				return dst[:0], false
			}
		}
		dots := scratch.scoreTileDots[:runEnd-runStart]
		scoreStart := columnVectorGraphNativeSearchStartDistanceKernel(stats)
		status := vectorops.DotFloat32IndexedPrevalidated(dots, v.normalizedVectorChunks.values[chunk], normalizedQuery[:v.Header.VectorStride], localRows, v.Header.VectorStride)
		columnVectorGraphNativeSearchFinishDistanceKernel(stats, scoreStart)
		if status.Invalid || status.Rows != len(localRows) {
			return dst[:0], false
		}
		for i, dot := range dots {
			score := float64(dot)
			if v.Header.Metric == VectorMetricInnerProduct && (math.IsNaN(score) || math.IsInf(score, 0)) {
				if vec, ok := v.normalizedVectorForOrdinal(int(rowIDs[runStart+i])); ok {
					score = columnVectorGraphNativeDotProductFloat64(normalizedQuery[:v.Header.Dimensions], vec)
				}
			}
			dst[runStart+i] = score
		}
		recordColumnHNSWSearchPackScoreBatchStats(stats, len(localRows), status.Optimized, status.Fallback)
		runStart = runEnd
	}
	v.recordScoreStats(stats, len(rowIDs))
	return dst, true
}

func recordColumnHNSWSearchPackScoreBatchStats(stats *columnVectorGraphNativeSearchStats, tileSize int, optimized bool, scalarFallback bool) {
	recordColumnVectorGraphScoreBatchStats(stats, tileSize, optimized, scalarFallback)
}

func (v *columnHNSWSearchPackPreparedView) recordScoreStats(stats *columnVectorGraphNativeSearchStats, count int) {
	if stats == nil || v == nil || count <= 0 {
		return
	}
	count64 := uint64(count)
	stats.PreparedScoreCalls += count64
	stats.FP32ScoreCalls += count64
	stats.VisitedNodes += count64
	stats.CandidateFetches += count64
	stats.VectorBytesRead += count64 * uint64(v.Header.Dimensions) * 4
	switch v.status {
	case columnHNSWSearchPackPreparedStatusDirect:
		stats.VectorDirectViews += count64
		stats.VectorMmapDirectViews += count64
		stats.VectorPreparedDirectViews += count64
	case columnHNSWSearchPackPreparedStatusHeap:
		stats.VectorHeapCopyTypedViews += count64
		stats.VectorPreparedDirectViews += count64
	}
}

func (v *columnHNSWSearchPackPreparedView) adjacencyLayerForOrdinal(ordinal int, layer int, stats *columnVectorGraphNativeSearchStats) ([]uint32, error) {
	if v == nil || layer < 0 || ordinal < 0 || ordinal >= v.Header.Rows {
		return nil, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=%d unavailable", ordinal, layer)
	}
	if layer >= len(v.adjacencyOffsetChunks) || layer >= len(v.adjacencyNeighborChunks) {
		if layer >= len(v.AdjacencyLayers) || ordinal+1 >= len(v.AdjacencyLayers[layer].Offsets) {
			return nil, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=%d unavailable", ordinal, layer)
		}
		adjacency := v.AdjacencyLayers[layer]
		start64, end64 := adjacency.Offsets[ordinal], adjacency.Offsets[ordinal+1]
		if end64 < start64 || end64 > uint64(len(adjacency.Neighbors)) || end64 > uint64(math.MaxInt) {
			return nil, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=%d bounds invalid", ordinal, layer)
		}
		neighbors := adjacency.Neighbors[int(start64):int(end64)]
		v.recordAdjacencyStats(stats, len(neighbors))
		return neighbors, nil
	}
	start64, sok := v.adjacencyOffsetChunks[layer].at(uint64(ordinal))
	end64, eok := v.adjacencyOffsetChunks[layer].at(uint64(ordinal + 1))
	if !sok || !eok {
		return nil, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=%d offsets unavailable", ordinal, layer)
	}
	if end64 < start64 || end64 > v.adjacencyNeighborChunks[layer].length || end64 > uint64(math.MaxInt) {
		return nil, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=%d bounds invalid", ordinal, layer)
	}
	neighbors, ok := v.adjacencyNeighborChunks[layer].span(start64, end64)
	if !ok {
		return nil, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=%d crosses a chunk", ordinal, layer)
	}
	v.recordAdjacencyStats(stats, len(neighbors))
	return neighbors, nil
}

func (v *columnHNSWSearchPackPreparedView) recordAdjacencyStats(stats *columnVectorGraphNativeSearchStats, adjacencyLen int) {
	if stats == nil || adjacencyLen < 0 {
		return
	}
	stats.ExpansionFetches++
	stats.AdjacencyExpansions++
	stats.AdjacencyBytesRead += uint64(adjacencyLen) * 4
	switch v.status {
	case columnHNSWSearchPackPreparedStatusDirect:
		stats.AdjacencyDirectViews++
		stats.AdjacencyMmapDirectViews++
		stats.AdjacencyPreparedCSRDirectViews++
		stats.AdjacencyPreparedCSRMmapDirectViews++
	case columnHNSWSearchPackPreparedStatusHeap:
		stats.AdjacencyHeapCopyTypedViews++
	}
}

func (v *columnHNSWSearchPackPreparedView) fetchTopSearchResults(scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) error {
	if v == nil {
		return errColumnHNSWSearchPackSearchUnavailable
	}
	n := len(scratch.top)
	scratch.resultOrder = scratch.resultOrder[:n]
	scratch.resultOrdinals = scratch.resultOrdinals[:n]
	for i := 0; i < n; i++ {
		scratch.resultOrder[i] = i
	}
	sortColumnVectorGraphResultOrderByOrdinal(scratch.resultOrder, scratch.top)
	for fetchPos, topIndex := range scratch.resultOrder {
		scratch.resultOrdinals[fetchPos] = scratch.top[topIndex].ordinal
	}
	scratch.resultRowRefs = scratch.resultRowRefs[:n]
	scratch.resultHasRefs = scratch.resultHasRefs[:n]
	clear(scratch.resultRowRefs)
	clear(scratch.resultHasRefs)
	for resultPos, topIndex := range scratch.resultOrder {
		ordinal := scratch.resultOrdinals[resultPos]
		id, ok := v.documentIDForOrdinal(ordinal)
		if !ok {
			return fmt.Errorf("collections: hnsw_search_pack_v1 result-id unavailable for ordinal=%d", ordinal)
		}
		scratch.resultIDViews[topIndex] = id
		if stats != nil {
			stats.ResultIDTypedBytesState++
		}
		rowRef, ok := v.rowRefForOrdinal(ordinal)
		if !ok {
			return fmt.Errorf("collections: hnsw_search_pack_v1 row-ref unavailable for ordinal=%d", ordinal)
		}
		rowRef.DocumentID = id
		scratch.resultRowRefs[topIndex] = rowRef
		scratch.resultHasRefs[topIndex] = true
		if stats != nil {
			stats.RowRefStateResultRefs++
		}
	}
	if stats != nil {
		stats.ResultFetches += uint64(n)
		stats.ResultIDPreparedBytesViews = 1
		stats.RowRefStatePreparedViews = 1
		if v.status == columnHNSWSearchPackPreparedStatusDirect {
			// The pack contains the four forward coordinates, not the optional
			// inverse permutation stored in the separate row-ref asset family.
			stats.RowRefStateMmapDirectFields = 4
		}
	}
	for i, candidate := range scratch.top {
		scratch.results = append(scratch.results, columnVectorGraphNativeSearchResult{
			Ordinal:   candidate.ordinal,
			ID:        scratch.resultIDViews[i],
			RowRef:    scratch.resultRowRefs[i],
			HasRowRef: scratch.resultHasRefs[i],
			Score:     candidate.score,
		})
	}
	return nil
}

func (v *columnHNSWSearchPackPreparedView) documentIDForOrdinal(ordinal int) ([]byte, bool) {
	if v == nil || ordinal < 0 || ordinal >= v.Header.Rows {
		return nil, false
	}
	start64, sok := v.documentIDOffsetChunks.at(uint64(ordinal))
	end64, eok := v.documentIDOffsetChunks.at(uint64(ordinal + 1))
	if (!sok || !eok) && ordinal+1 < len(v.DocumentIDOffsets) {
		start64, end64, sok, eok = v.DocumentIDOffsets[ordinal], v.DocumentIDOffsets[ordinal+1], true, true
		if end64 < start64 || end64 > uint64(len(v.DocumentIDBytes)) || end64 > uint64(math.MaxInt) {
			return nil, false
		}
		return v.DocumentIDBytes[int(start64):int(end64)], true
	}
	if !sok || !eok || end64 < start64 || end64 > v.documentIDByteChunks.length || end64 > uint64(math.MaxInt) {
		return nil, false
	}
	return v.documentIDByteChunks.span(start64, end64)
}

func (v *columnHNSWSearchPackPreparedView) rowRefForOrdinal(ordinal int) (DocumentRowRef, bool) {
	if v == nil || ordinal < 0 || ordinal >= v.Header.Rows {
		return DocumentRowRef{}, false
	}
	generation, gok := v.rowRefGenerationChunks.at(uint64(ordinal))
	partID, pok := v.rowRefPartIDChunks.at(uint64(ordinal))
	rowIndex, rok := v.rowRefRowIndexChunks.at(uint64(ordinal))
	appliedLSN, aok := v.rowRefAppliedLSNChunks.at(uint64(ordinal))
	if (!gok || !pok || !rok || !aok) && ordinal < len(v.RowRefGenerations) && ordinal < len(v.RowRefPartIDs) && ordinal < len(v.RowRefRowIndexes) && ordinal < len(v.RowRefAppliedLSNs) {
		generation, partID, rowIndex, appliedLSN = v.RowRefGenerations[ordinal], v.RowRefPartIDs[ordinal], v.RowRefRowIndexes[ordinal], v.RowRefAppliedLSNs[ordinal]
		gok, pok, rok, aok = true, true, true, true
	}
	if !gok || !pok || !rok || !aok || generation <= 0 || partID <= 0 || rowIndex < 0 || appliedLSN <= 0 {
		return DocumentRowRef{}, false
	}
	return DocumentRowRef{
		Generation:        uint64(generation),
		PartID:            uint64(partID),
		RowIndex:          int(rowIndex),
		AppliedCommandLSN: uint64(appliedLSN),
	}, true
}
