package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

// columnHNSWPreparedTraversalBitsetMaxRows caps the L1D-resident bitset visited
// fast path at 262,144 rows (32 KiB). Larger graphs fall back to generation-
// stamped uint16 visitMarks to avoid per-query clear() cost.
const columnHNSWPreparedTraversalBitsetMaxRows = 262144

var errColumnHNSWPreparedTraversalScorePlaneUnavailable = errors.New("collections: hnsw prepared traversal score plane unavailable")

type columnHNSWPreparedTraversalScorePlaneKind uint8

const (
	columnHNSWPreparedTraversalScorePlaneKindExactFP32 columnHNSWPreparedTraversalScorePlaneKind = iota + 1
	columnHNSWPreparedTraversalScorePlaneKindQuantized
)

func (k columnHNSWPreparedTraversalScorePlaneKind) String() string {
	switch k {
	case columnHNSWPreparedTraversalScorePlaneKindExactFP32:
		return "exact_fp32"
	case columnHNSWPreparedTraversalScorePlaneKindQuantized:
		return "quantized"
	default:
		return "unknown"
	}
}

type columnHNSWPreparedTraversalOptions struct {
	TopK     int
	EfSearch int
	// ScoreTileCapacity keeps the shared score staging sized for a caller's
	// post-traversal work, such as an exact rerank shortlist.
	ScoreTileCapacity        int
	CanonicalNormalizedQuery bool

	// RetainedCandidateLimit optionally asks traversal to retain more score-plane
	// candidates than the final TopK. Zero uses normalized ef_search. This keeps
	// the seam usable by future quantized_rerank callers without adding rerank
	// semantics to the traversal itself.
	RetainedCandidateLimit int

	ScoreBatchMode columnVectorGraphScoreBatchMode
	StatsMode      columnVectorGraphNativeSearchStatsMode

	// OmitResultMaterialization returns ordinal/score candidates without reading
	// result IDs or row refs from the pack. Future quantized rerank callers can use
	// this to collect an explicit score-plane shortlist before exact reranking.
	OmitResultMaterialization bool
	// SuppressOmittedResultMaterialization keeps the retained candidates in
	// scratch.top for internal rerank callers without also appending ordinal-only
	// results that the caller will immediately discard.
	SuppressOmittedResultMaterialization bool

	// Context and Admission are internal typed-graph controls. The public
	// prepared routes leave both at their zero values, preserving their existing
	// search dispatch and fast paths. Admission restricts result retention only:
	// every scored node remains eligible to expand the immutable graph frontier.
	Context   context.Context
	Admission columnHNSWPreparedTraversalAdmission
}

// columnHNSWPreparedTraversalAdmission is the type-agnostic retained-result
// and selected-seed seam for the shared HNSW traversal. Typed graph code owns
// the concrete selection/mapping implementation; this package only observes
// immutable ordinal admission facts. The interface is entered only for the
// private filtered path, keeping the nil-admission prepared fast path intact.
type columnHNSWPreparedTraversalAdmission interface {
	enabled() bool
	validate(rowCount int) error
	eligibleCount() int
	hasSelectedSeeds() bool
	selectedSeedCount() int
	selectedSeedAt(position int) (ordinal int, ok bool)
	admits(ordinal int) bool
}

func columnHNSWPreparedTraversalAdmit(candidate columnVectorGraphSearchCandidate, topK int, admission columnHNSWPreparedTraversalAdmission, admissionEnabled bool, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) {
	if !admissionEnabled || admission.admits(candidate.ordinal) {
		if scratch.insertTop(topK, candidate) {
			scratch.pushFrontierAccounting(candidate, stats)
		}
	} else {
		if stats != nil {
			stats.FilteredIneligibleScores++
		}
		// Matching typedGraphFilteredAdmit, ineligible nodes remain navigable.
		scratch.pushFrontierAccounting(candidate, stats)
	}
	if admissionEnabled && stats != nil {
		stats.FilteredFrontierPeak = max(stats.FilteredFrontierPeak, uint64(len(scratch.frontier)))
	}
}

// columnHNSWPreparedTraversalScorePlane is the explicit scoring seam for the
// pack-style HNSW traversal. Implementations are per-query/per-scratch objects:
// exact FP32 owns a normalized-query scratch slice, and quantized score planes
// own codec-prepared query state. Immutable pack adjacency/result identity stays
// in columnHNSWSearchPackPreparedView and is not reinterpreted as quantized
// storage.
type columnHNSWPreparedTraversalScorePlane interface {
	kind() columnHNSWPreparedTraversalScorePlaneKind
	prepareForHNSWPreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch) error
	scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error)
	scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error)
}

// columnHNSWPreparedTraversalRowIDScorePlane is the direct row-ID scoring seam
// for prepared-pack traversal. Callers must validate every row ID against the
// pack row count before invoking these methods. That lets scalar_u8 mirror the
// exact FP32 pack route by scoring adjacency []uint32 directly instead of
// staging through []int ordinals and the codec-generic quantized scorer.
type columnHNSWPreparedTraversalRowIDScorePlane interface {
	scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error)
	scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error)
}

// columnHNSWPreparedTraversalRowIDGreedyScorePlane is the scalar_u8 prepared
// traversal fusion seam for upper layers. It scores already-validated adjacency
// row IDs and updates the greedy best directly, preserving the float64 score
// formula and lower-ordinal tie behavior without staging a float64 score slice
// followed by a second generic compare loop. It intentionally fuses the default
// float64 prepared traversal because the raw-dot scalar_u8 traversal remains
// default-off/no-promote until it is separately proven neutral or faster.
type columnHNSWPreparedTraversalRowIDGreedyScorePlane interface {
	scoreGreedyBestRowIDsPrevalidated(rowIDs []uint32, best int, bestScore float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (newBest int, newBestScore float64, changed bool, err error)
}

// columnHNSWPreparedTraversalRawDotScorePlane is the scalar_u8-only ordering
// seam for prepared traversal. It keeps raw centered dot products in the
// frontier/top-k queues and converts to public float64 scores only when leaving
// traversal for result materialization, exact rerank, or a generic score seam.
type columnHNSWPreparedTraversalRawDotScorePlane interface {
	scoreRawDotOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int64, error)
	scoreRawDotRowIDsPrevalidated(rowIDs []uint32, dst []int64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]int64, error)
	scoreAndPushRawDotFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error)
}

type columnHNSWPreparedExactFP32ScorePlane struct {
	pack            *columnHNSWSearchPackPreparedView
	normalizedQuery []float32
	scoreBatchMode  columnVectorGraphScoreBatchMode
}

func (p *columnHNSWPreparedExactFP32ScorePlane) kind() columnHNSWPreparedTraversalScorePlaneKind {
	return columnHNSWPreparedTraversalScorePlaneKindExactFP32
}

func (p *columnHNSWPreparedExactFP32ScorePlane) prepareForHNSWPreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch) error {
	if p == nil || pack == nil || scratch == nil {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if cap(scratch.scoreScratch.Float32Values) < pack.Header.VectorStride {
		scratch.scoreScratch.Float32Values = ensureColumnVectorGraphNativeFloat32Scratch(scratch.scoreScratch.Float32Values, pack.Header.VectorStride)
	}
	// The exact score plane intentionally borrows scoreScratch.Float32Values
	// for the normalized query. Pack scoring methods must treat this slice as
	// read-only while the plane is active and use scoreTile* fields for staging;
	// allocating a per-query copy would violate the zero-allocation seam contract.
	normalizedQuery := scratch.scoreScratch.Float32Values[:pack.Header.VectorStride]
	if err := pack.prepareNormalizedQuery(opts.Context, query, opts.CanonicalNormalizedQuery, normalizedQuery); err != nil {
		return err
	}
	p.pack = pack
	p.normalizedQuery = normalizedQuery
	p.scoreBatchMode = opts.ScoreBatchMode
	return nil
}

func (p *columnHNSWPreparedExactFP32ScorePlane) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if p == nil || p.pack == nil || len(p.normalizedQuery) < p.pack.Header.VectorStride {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.pack.scoreOrdinal(p.normalizedQuery, ordinal, p.scoreBatchMode, scratch, stats)
}

func (p *columnHNSWPreparedExactFP32ScorePlane) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || p.pack == nil || len(p.normalizedQuery) < p.pack.Header.VectorStride {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if scratch == nil {
		return dst[:0], errColumnVectorGraphNativeSearchScratchRequired
	}
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	if len(ordinals) == 0 {
		return dst, nil
	}
	scratch.scoreTileRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.scoreTileRowIDs, len(ordinals))
	rowIDs := scratch.scoreTileRowIDs[:len(ordinals)]
	for i, ordinal := range ordinals {
		if ordinal < 0 || ordinal >= p.pack.Header.Rows || uint64(ordinal) > math.MaxUint32 {
			return dst[:i], fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal exact ordinal=%d outside row_count=%d", ordinal, p.pack.Header.Rows)
		}
		rowIDs[i] = uint32(ordinal)
	}
	return p.scoreRowIDsPrevalidated(rowIDs, dst, scratch, stats)
}

func (p *columnHNSWPreparedExactFP32ScorePlane) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || p.pack == nil || len(p.normalizedQuery) < p.pack.Header.VectorStride {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.pack.scoreRowIDs(p.normalizedQuery, rowIDs, dst, p.scoreBatchMode, scratch, stats)
}

func (p *columnHNSWPreparedExactFP32ScorePlane) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	if p == nil || p.pack == nil || len(p.normalizedQuery) < p.pack.Header.VectorStride {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	var visited uint64
	if err := p.pack.scoreAndPushFrontierVisitedTileFast(p.normalizedQuery, rowIDs, topK, p.scoreBatchMode, scratch, stats, &visited); err != nil {
		return int(visited), err
	}
	return int(visited), nil
}

type columnHNSWPreparedQuantizedScorePlane struct {
	scorer *columnVectorGraphQuantizedScorer
}

func (p *columnHNSWPreparedQuantizedScorePlane) kind() columnHNSWPreparedTraversalScorePlaneKind {
	return columnHNSWPreparedTraversalScorePlaneKindQuantized
}

func (p *columnHNSWPreparedQuantizedScorePlane) prepareForHNSWPreparedTraversal(pack *columnHNSWSearchPackPreparedView, query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch) error {
	_ = pack
	_ = query
	_ = opts
	_ = scratch
	if p == nil || p.scorer == nil || p.scorer.kind == columnVectorGraphQuantizedScorerKindNone {
		return errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return nil
}

func (p *columnHNSWPreparedQuantizedScorePlane) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	if p == nil || p.scorer == nil {
		return 0, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinal(ordinal, scratch, stats)
}

func (p *columnHNSWPreparedQuantizedScorePlane) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if p == nil || p.scorer == nil {
		return dst[:0], errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	return p.scorer.scoreOrdinals(ordinals, dst, scratch, stats)
}

func (v *columnHNSWSearchPackPreparedView) searchCosinePreparedScorePlane(query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch, scorePlane columnHNSWPreparedTraversalScorePlane) ([]columnVectorGraphNativeSearchResult, columnVectorGraphNativeSearchStats, error) {
	ctx := opts.Context
	if ctx == context.Background() || ctx == context.TODO() {
		// Standard non-cancellable contexts can never be cancelled; normalize
		// to nil so the hot loop takes the zero-overhead fast path while
		// preserving ctx.Err() checks for custom context.Context implementations.
		ctx = nil
	} else if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, columnVectorGraphNativeSearchStats{}, err
		}
	}
	if v == nil {
		return nil, columnVectorGraphNativeSearchStats{}, errColumnHNSWSearchPackSearchUnavailable
	}
	switch status := v.fastStatus(""); status {
	case columnHNSWSearchPackPreparedStatusDirect, columnHNSWSearchPackPreparedStatusHeap:
	default:
		return nil, columnVectorGraphNativeSearchStats{}, columnHNSWSearchPackStatusError(status)
	}
	if scratch == nil {
		return nil, columnVectorGraphNativeSearchStats{}, errColumnVectorGraphNativeSearchScratchRequired
	}
	stats := &scratch.preparedTraversalStats
	*stats = columnVectorGraphNativeSearchStats{}
	if scorePlane == nil {
		return nil, *stats, errColumnHNSWPreparedTraversalScorePlaneUnavailable
	}
	if len(query) != v.Header.Dimensions {
		return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal query dims=%d want %d: %w", len(query), v.Header.Dimensions, errColumnVectorGraphNativeSearchQueryDimensionMismatch)
	}
	statsMode := opts.StatsMode.normalized()
	if !columnHNSWSearchPackStatsModeSupportedForSearch(statsMode) {
		return nil, *stats, errColumnHNSWSearchPackSearchUnsupportedMode
	}
	columnVectorGraphNativeSearchStartWorkAccounting(stats, statsMode)
	rowCount := v.Header.Rows
	admission := opts.Admission
	admissionEnabled := admission != nil && admission.enabled()
	if admissionEnabled {
		if err := admission.validate(rowCount); err != nil {
			return nil, *stats, err
		}
	}
	topK := opts.TopK
	if topK < 0 {
		return nil, *stats, errColumnVectorGraphNativeSearchTopKNegative
	}
	efSearch := opts.EfSearch
	if efSearch < 0 {
		return nil, *stats, errColumnVectorGraphNativeSearchEfSearchNegative
	}
	retainedCandidateLimit := opts.RetainedCandidateLimit
	if retainedCandidateLimit < 0 {
		return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal retained candidates=%d cannot be negative", retainedCandidateLimit)
	}
	if topK == 0 || rowCount == 0 {
		return nil, *stats, nil
	}
	candidateRows := rowCount
	if admissionEnabled {
		candidateRows = admission.eligibleCount()
		if candidateRows <= 0 {
			return nil, *stats, nil
		}
	}
	stats.CandidateRows = uint64(candidateRows)
	if topK > candidateRows {
		topK = candidateRows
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
	if efSearch > rowCount {
		efSearch = rowCount
	}
	if efSearch > candidateRows {
		efSearch = candidateRows
	}
	if retainedCandidateLimit == 0 {
		retainedCandidateLimit = efSearch
	}
	if retainedCandidateLimit < topK {
		return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal retained candidates=%d below normalized top_k=%d", retainedCandidateLimit, topK)
	}
	if retainedCandidateLimit > rowCount {
		retainedCandidateLimit = rowCount
	}
	if retainedCandidateLimit > candidateRows {
		retainedCandidateLimit = candidateRows
	}
	if retainedCandidateLimit < topK {
		return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal retained candidates=%d below filtered top_k=%d", retainedCandidateLimit, topK)
	}
	degree := v.Header.M
	if degree < 1 {
		degree = 1
	}
	if degree <= math.MaxInt/2 {
		degree *= 2
	}
	resultScratchK := topK
	if opts.OmitResultMaterialization && !opts.SuppressOmittedResultMaterialization {
		resultScratchK = retainedCandidateLimit
	}
	if err := scratch.prepareHNSWSearchPack(rowCount, v.Header.VectorStride, degree, resultScratchK, retainedCandidateLimit, opts.ScoreTileCapacity, degree, degree); err != nil {
		return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal scratch prepare: %w", err)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, *stats, err
		}
	}
	if err := scorePlane.prepareForHNSWPreparedTraversal(v, query, opts, scratch); err != nil {
		return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal %s score plane: %w", scorePlane.kind(), err)
	}
	rowIDScorePlane, _ := scorePlane.(columnHNSWPreparedTraversalRowIDScorePlane)
	countLoopEdges := !statsMode.minimal()
	var loopEdgeVisits uint64
	var visitedCandidates uint64
	entryOrdinal := v.Header.EntryOrdinal
	if entryOrdinal < 0 || entryOrdinal >= rowCount {
		return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal entry ordinal=%d outside rows=%d", entryOrdinal, rowCount)
	}
	maxLayer, err := v.maxLayerForOrdinal(entryOrdinal)
	if err != nil {
		return nil, *stats, err
	}
	traversalStart, traversalDistanceBefore := columnVectorGraphNativeSearchStartGraphTraversal(stats)
	for layer := maxLayer; layer > 0; layer-- {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, *stats, err
			}
		}
		if ctx == nil {
			entryOrdinal, err = v.greedyNearestAtLayerPreparedScorePlane(scorePlane, rowIDScorePlane, entryOrdinal, layer, scratch, stats, countLoopEdges, &loopEdgeVisits)
		} else {
			entryOrdinal, err = v.greedyNearestAtLayerPreparedScorePlaneWithContext(ctx, scorePlane, rowIDScorePlane, entryOrdinal, layer, scratch, stats, countLoopEdges, &loopEdgeVisits)
		}
		if err != nil {
			return nil, *stats, err
		}
	}
	useVisitBits := rowCount <= columnHNSWPreparedTraversalBitsetMaxRows
	var visitBits []uint64
	var visitMarks []uint16
	var visitEpoch uint16
	if useVisitBits {
		visitBits = scratch.prepareVisitBits(rowCount)
		visitBits[entryOrdinal>>6] |= uint64(1) << (uint(entryOrdinal) & 63)
	} else {
		visitMarks = scratch.visitMarks
		if len(visitMarks) >= rowCount {
			visitMarks = visitMarks[:rowCount:rowCount]
		}
		visitEpoch = scratch.visitEpoch
		visitMarks[entryOrdinal] = visitEpoch
	}
	if err := v.scoreAndPushFrontierVisitedPreparedScorePlane(ctx, scorePlane, entryOrdinal, retainedCandidateLimit, admission, admissionEnabled, scratch, stats, &visitedCandidates); err != nil {
		return nil, *stats, err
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
		if layer0Expansions == 0 || stats == nil {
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
		!admissionEnabled &&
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
				return nil, *stats, err
			}
		}
		traversalSteps++
		candidate, ok := scratch.popFrontierAccounting(stats)
		if !ok {
			if len(scratch.top) >= retainedCandidateLimit {
				break
			}
			if acornEnabled && rowIDScorePlane != nil && len(scratch.acornDeferredBridges) > 0 {
				batch := popAcornDeferredBridgeBatch(scratch)
				scored, err := rowIDScorePlane.scoreAndPushFrontierVisitedRowIDsPrevalidated(batch, retainedCandidateLimit, scratch, stats)
				if err != nil {
					flushLayer0AdjacencyStats()
					return nil, *stats, err
				}
				visitedCandidates += uint64(scored)
				continue
			}
			var seed int
			var seedOK bool
			if admissionEnabled && admission.hasSelectedSeeds() {
				for selectedSeed < admission.selectedSeedCount() {
					if ctx != nil && selectedSeed&63 == 0 {
						if err := ctx.Err(); err != nil {
							flushLayer0AdjacencyStats()
							return nil, *stats, err
						}
					}
					if stats != nil {
						stats.FilteredSeedInspections++
					}
					seed, seedOK = admission.selectedSeedAt(selectedSeed)
					selectedSeed++
					if !seedOK {
						flushLayer0AdjacencyStats()
						return nil, *stats, errColumnHNSWSearchPackSearchCandidateRows
					}
					if useVisitBits {
						if visitBits[seed>>6]&(uint64(1)<<(uint(seed)&63)) == 0 {
							break
						}
					} else if visitMarks[seed] != visitEpoch {
						break
					}
					seedOK = false
				}
			} else if useVisitBits {
				if ctx == nil {
					seed, seedOK = columnHNSWSearchPackNextCandidateSeedBitset(nextSeed, rowCount, visitBits)
				} else {
					var seedErr error
					seed, seedOK, seedErr = columnHNSWSearchPackNextCandidateSeedBitsetWithContext(ctx, nextSeed, rowCount, visitBits)
					if seedErr != nil {
						flushLayer0AdjacencyStats()
						return nil, *stats, seedErr
					}
				}
			} else {
				if ctx == nil {
					seed, seedOK = columnHNSWSearchPackNextCandidateSeed(nextSeed, rowCount, visitMarks, visitEpoch)
				} else {
					var seedErr error
					seed, seedOK, seedErr = columnHNSWSearchPackNextCandidateSeedWithContext(ctx, nextSeed, rowCount, visitMarks, visitEpoch)
					if seedErr != nil {
						flushLayer0AdjacencyStats()
						return nil, *stats, seedErr
					}
				}
			}
			if !seedOK {
				break
			}
			if seed < 0 || seed >= rowCount {
				flushLayer0AdjacencyStats()
				return nil, *stats, errColumnHNSWSearchPackSearchCandidateRows
			}
			nextSeed = seed + 1
			if useVisitBits {
				visitBits[seed>>6] |= uint64(1) << (uint(seed) & 63)
			} else {
				visitMarks[seed] = visitEpoch
			}
			if err := v.scoreAndPushFrontierVisitedPreparedScorePlane(ctx, scorePlane, seed, retainedCandidateLimit, admission, admissionEnabled, scratch, stats, &visitedCandidates); err != nil {
				flushLayer0AdjacencyStats()
				return nil, *stats, err
			}
			continue
		}
		if columnVectorGraphLayer0SearchShouldStop(candidate, scratch.top, retainedCandidateLimit) {
			break
		}
		var adjacency []uint32
		if hasDirectLayer0 {
			ord := candidate.ordinal
			if uint(ord) >= uint(rowCount) {
				flushLayer0AdjacencyStats()
				return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=0 unavailable", ord)
			}
			start64, end64 := layer0Offsets[ord], layer0Offsets[ord+1]
			if end64 < start64 || end64 > uint64(len(layer0Neighbors)) || end64 > uint64(math.MaxInt) {
				flushLayer0AdjacencyStats()
				return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=0 bounds invalid", ord)
			}
			adjacency = layer0Neighbors[start64:end64]
			layer0Expansions++
			layer0AdjacencyElems += uint64(len(adjacency))
			// Prefetch the first cache line of the next frontier candidate's
			// adjacency slice (1 PREFETCHT0 instruction to avoid LFB saturation).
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
			adjacency, err = v.adjacencyLayerForOrdinal(candidate.ordinal, 0, stats)
			if err != nil {
				return nil, *stats, err
			}
		}
		if len(adjacency) == 0 {
			continue
		}
		if countLoopEdges && ctx == nil {
			loopEdgeVisits += uint64(len(adjacency))
		}
		if rowIDScorePlane != nil {
			var tile []uint32
			if acornEnabled {
				var extraExp, extraElems uint64
				var acornErr error
				tile, extraExp, extraElems, acornErr = expandLayer0Acorn1Tile(
					candidate.ordinal,
					adjacency,
					layer0Offsets,
					layer0Neighbors,
					scratch.allowedOrdinals,
					rowCountU32,
					useVisitBits,
					visitBits,
					visitMarks,
					visitEpoch,
					len(scratch.top) < retainedCandidateLimit,
					len(scratch.frontier) == 0,
					scratch,
					countLoopEdges,
					&loopEdgeVisits,
				)
				if acornErr != nil {
					flushLayer0AdjacencyStats()
					return nil, *stats, acornErr
				}
				layer0Expansions += extraExp
				layer0AdjacencyElems += extraElems
			} else {
				scratch.scoreTileRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.scoreTileRowIDs, len(adjacency))
				if ctx == nil && rowCount64 <= math.MaxUint32 {
					tileBuf := scratch.scoreTileRowIDs[:len(adjacency)]
					tileLen := 0
					if useVisitBits {
						for i, neighbor := range adjacency {
							if neighbor >= rowCountU32 {
								flushLayer0AdjacencyStats()
								return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d adjacency[%d]=%d outside row_count=%d: %w", candidate.ordinal, i, neighbor, rowCount, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
							}
							wordIdx := neighbor >> 6
							bit := uint64(1) << (neighbor & 63)
							w := visitBits[wordIdx]
							if w&bit != 0 {
								continue
							}
							visitBits[wordIdx] = w | bit
							tileBuf[tileLen] = neighbor
							tileLen++
						}
					} else {
						for i, neighbor := range adjacency {
							if neighbor >= rowCountU32 {
								flushLayer0AdjacencyStats()
								return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d adjacency[%d]=%d outside row_count=%d: %w", candidate.ordinal, i, neighbor, rowCount, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
							}
							if visitMarks[neighbor] == visitEpoch {
								continue
							}
							visitMarks[neighbor] = visitEpoch
							tileBuf[tileLen] = neighbor
							tileLen++
						}
					}
					tile = tileBuf[:tileLen]
				} else {
					tile = scratch.scoreTileRowIDs[:0]
					for i, neighbor := range adjacency {
						if ctx != nil && i&255 == 0 {
							if err := ctx.Err(); err != nil {
								flushLayer0AdjacencyStats()
								return nil, *stats, err
							}
						}
						if countLoopEdges && ctx != nil {
							loopEdgeVisits++
						}
						if uint64(neighbor) >= rowCount64 {
							flushLayer0AdjacencyStats()
							return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d adjacency[%d]=%d outside row_count=%d: %w", candidate.ordinal, i, neighbor, rowCount, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
						}
						neighborOrdinal := int(neighbor)
						if useVisitBits {
							wordIdx := neighbor >> 6
							bit := uint64(1) << (neighbor & 63)
							w := visitBits[wordIdx]
							if w&bit != 0 {
								continue
							}
							visitBits[wordIdx] = w | bit
						} else {
							if visitMarks[neighborOrdinal] == visitEpoch {
								continue
							}
							visitMarks[neighborOrdinal] = visitEpoch
						}
						tile = append(tile, neighbor)
					}
				}
			}
			if len(tile) != 0 {
				if !admissionEnabled {
					scored, err := rowIDScorePlane.scoreAndPushFrontierVisitedRowIDsPrevalidated(tile, retainedCandidateLimit, scratch, stats)
					if err != nil {
						flushLayer0AdjacencyStats()
						return nil, *stats, err
					}
					visitedCandidates += uint64(scored)
				} else if err := v.scoreAndPushFrontierVisitedRowIDTilePreparedScorePlane(ctx, rowIDScorePlane, tile, retainedCandidateLimit, admission, admissionEnabled, scratch, stats, &visitedCandidates); err != nil {
					flushLayer0AdjacencyStats()
					return nil, *stats, err
				}
			}
			continue
		}
		scratch.scoreTileOrdinals = ensureColumnVectorGraphNativeIntScratch(scratch.scoreTileOrdinals, len(adjacency))
		tile := scratch.scoreTileOrdinals[:0]
		for i, neighbor := range adjacency {
			if ctx != nil && i&255 == 0 {
				if err := ctx.Err(); err != nil {
					flushLayer0AdjacencyStats()
					return nil, *stats, err
				}
			}
			if countLoopEdges && ctx != nil {
				loopEdgeVisits++
			}
			if uint64(neighbor) >= rowCount64 {
				flushLayer0AdjacencyStats()
				return nil, *stats, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d adjacency[%d]=%d outside row_count=%d: %w", candidate.ordinal, i, neighbor, rowCount, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
			neighborOrdinal := int(neighbor)
			if useVisitBits {
				wordIdx := neighbor >> 6
				bit := uint64(1) << (neighbor & 63)
				w := visitBits[wordIdx]
				if w&bit != 0 {
					continue
				}
				visitBits[wordIdx] = w | bit
			} else {
				if visitMarks[neighborOrdinal] == visitEpoch {
					continue
				}
				visitMarks[neighborOrdinal] = visitEpoch
			}
			tile = append(tile, neighborOrdinal)
		}
		if len(tile) != 0 {
			if err := v.scoreAndPushFrontierVisitedTilePreparedScorePlane(ctx, scorePlane, tile, retainedCandidateLimit, admission, admissionEnabled, scratch, stats, &visitedCandidates); err != nil {
				flushLayer0AdjacencyStats()
				return nil, *stats, err
			}
		}
	}
	flushLayer0AdjacencyStats()
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, *stats, err
		}
	}
	if countLoopEdges {
		stats.Edges = loopEdgeVisits
		stats.VisitedEdges = loopEdgeVisits
		stats.Candidates = visitedCandidates
	} else if admissionEnabled {
		// The typed candidate collector must retain a truthful attempted prefix
		// even when its caller requests minimal graph diagnostics.
		stats.Candidates = visitedCandidates
	}
	columnVectorGraphNativeSearchFinishGraphTraversal(stats, traversalStart, traversalDistanceBefore)
	if len(scratch.top) == 0 {
		return scratch.results, *stats, nil
	}
	if opts.OmitResultMaterialization {
		if opts.SuppressOmittedResultMaterialization {
			return scratch.results, *stats, nil
		}
		scratch.retainTopBestFirst(retainedCandidateLimit)
		for _, candidate := range scratch.top {
			scratch.results = append(scratch.results, columnVectorGraphNativeSearchResult{Ordinal: candidate.ordinal, Score: candidate.score})
		}
		return scratch.results, *stats, nil
	}
	scratch.retainTopBestFirst(topK)
	if err := v.fetchTopSearchResults(scratch, stats); err != nil {
		return nil, *stats, err
	}
	return scratch.results, *stats, nil
}

func (v *columnHNSWSearchPackPreparedView) greedyNearestAtLayerPreparedScorePlane(scorePlane columnHNSWPreparedTraversalScorePlane, rowIDScorePlane columnHNSWPreparedTraversalRowIDScorePlane, entryOrdinal int, layer int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, countLoopEdges bool, loopEdgeVisits *uint64) (int, error) {
	return v.greedyNearestAtLayerPreparedScorePlaneWithContext(nil, scorePlane, rowIDScorePlane, entryOrdinal, layer, scratch, stats, countLoopEdges, loopEdgeVisits)
}

func (v *columnHNSWSearchPackPreparedView) greedyNearestAtLayerPreparedScorePlaneWithContext(ctx context.Context, scorePlane columnHNSWPreparedTraversalScorePlane, rowIDScorePlane columnHNSWPreparedTraversalRowIDScorePlane, entryOrdinal int, layer int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, countLoopEdges bool, loopEdgeVisits *uint64) (int, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	greedyScorePlane, _ := rowIDScorePlane.(columnHNSWPreparedTraversalRowIDGreedyScorePlane)
	best := entryOrdinal
	bestScore, err := scorePlane.scoreOrdinal(best, scratch, stats)
	if err != nil {
		return 0, err
	}
	changed := true
	for changed {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		changed = false
		adjacency, err := v.adjacencyLayerForOrdinal(best, layer, stats)
		if err != nil {
			return 0, err
		}
		if len(adjacency) == 0 {
			continue
		}
		if countLoopEdges && loopEdgeVisits != nil && ctx == nil {
			*loopEdgeVisits += uint64(len(adjacency))
		}
		for i, neighbor := range adjacency {
			if ctx != nil && i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			if countLoopEdges && loopEdgeVisits != nil && ctx != nil {
				(*loopEdgeVisits)++
			}
			if uint64(neighbor) >= uint64(v.Header.Rows) {
				return 0, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d layer=%d adjacency[%d]=%d outside row_count=%d: %w", best, layer, i, neighbor, v.Header.Rows, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
		}
		if greedyScorePlane != nil {
			newBest, newBestScore, greedyChanged, err := greedyScorePlane.scoreGreedyBestRowIDsPrevalidated(adjacency, best, bestScore, scratch, stats)
			if err != nil {
				return 0, err
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			if greedyChanged {
				best = newBest
				bestScore = newBestScore
				changed = true
			}
			continue
		}
		if rowIDScorePlane != nil {
			scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, len(adjacency))
			scores, err := rowIDScorePlane.scoreRowIDsPrevalidated(adjacency, scratch.scoreTileScores, scratch, stats)
			if err != nil {
				return 0, err
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			for i, neighbor := range adjacency {
				neighborOrdinal := int(neighbor)
				score := scores[i]
				// Keep exact-pack tie handling stable with the current route.
				if score > bestScore || (score == bestScore && neighborOrdinal < best) {
					best = neighborOrdinal
					bestScore = score
					changed = true
				}
			}
			continue
		}
		scratch.scoreTileOrdinals = ensureColumnVectorGraphNativeIntScratch(scratch.scoreTileOrdinals, len(adjacency))
		tile := scratch.scoreTileOrdinals[:0]
		for _, neighbor := range adjacency {
			tile = append(tile, int(neighbor))
		}
		scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, len(tile))
		scores, err := scorePlane.scoreOrdinals(tile, scratch.scoreTileScores, scratch, stats)
		if err != nil {
			return 0, err
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		for i, neighborOrdinal := range tile {
			score := scores[i]
			// Keep exact-pack tie handling stable with the current route.
			if score > bestScore || (score == bestScore && neighborOrdinal < best) {
				best = neighborOrdinal
				bestScore = score
				changed = true
			}
		}
	}
	return best, nil
}

func (v *columnHNSWSearchPackPreparedView) scoreAndPushFrontierVisitedPreparedScorePlane(ctx context.Context, scorePlane columnHNSWPreparedTraversalScorePlane, ordinal, topK int, admission columnHNSWPreparedTraversalAdmission, admissionEnabled bool, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, visitedCandidates *uint64) error {
	_ = v
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	score, err := scorePlane.scoreOrdinal(ordinal, scratch, stats)
	if err != nil {
		return err
	}
	if visitedCandidates != nil {
		(*visitedCandidates)++
		if admissionEnabled && stats != nil {
			// Errors after a successful scalar invocation still report the actual
			// layer-0 attempted prefix; only successful admission is discarded.
			stats.Candidates = *visitedCandidates
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	columnHNSWPreparedTraversalAdmit(columnVectorGraphSearchCandidate{ordinal: ordinal, score: score}, topK, admission, admissionEnabled, scratch, stats)
	return nil
}

func (v *columnHNSWSearchPackPreparedView) scoreAndPushFrontierVisitedTilePreparedScorePlane(ctx context.Context, scorePlane columnHNSWPreparedTraversalScorePlane, ordinals []int, topK int, admission columnHNSWPreparedTraversalAdmission, admissionEnabled bool, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, visitedCandidates *uint64) error {
	_ = v
	if len(ordinals) == 0 {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, len(ordinals))
	scores, err := scorePlane.scoreOrdinals(ordinals, scratch.scoreTileScores, scratch, stats)
	if err != nil {
		return err
	}
	if visitedCandidates != nil {
		*visitedCandidates += uint64(len(ordinals))
		if admissionEnabled && stats != nil {
			stats.Candidates = *visitedCandidates
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	for i, ordinal := range ordinals {
		columnHNSWPreparedTraversalAdmit(columnVectorGraphSearchCandidate{ordinal: ordinal, score: scores[i]}, topK, admission, admissionEnabled, scratch, stats)
	}
	return nil
}

// scoreAndPushFrontierVisitedRowIDTilePreparedScorePlane is the filtered
// counterpart to the scalar-u8 fused row-ID path. Candidate admission cannot
// be delegated to the base scalar plane because filtered nodes must remain in
// the frontier while being excluded from retained results. Keep the score call
// row-ID/batched, then apply typed admission against the original graph
// ordinals without staging a generic []int tile.
func (v *columnHNSWSearchPackPreparedView) scoreAndPushFrontierVisitedRowIDTilePreparedScorePlane(ctx context.Context, scorePlane columnHNSWPreparedTraversalRowIDScorePlane, rowIDs []uint32, topK int, admission columnHNSWPreparedTraversalAdmission, admissionEnabled bool, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats, visitedCandidates *uint64) error {
	_ = v
	if len(rowIDs) == 0 {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, len(rowIDs))
	scores, err := scorePlane.scoreRowIDsPrevalidated(rowIDs, scratch.scoreTileScores, scratch, stats)
	if err != nil {
		return err
	}
	if visitedCandidates != nil {
		*visitedCandidates += uint64(len(rowIDs))
		if admissionEnabled && stats != nil {
			stats.Candidates = *visitedCandidates
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	for i, rowID := range rowIDs {
		columnHNSWPreparedTraversalAdmit(columnVectorGraphSearchCandidate{ordinal: int(rowID), score: scores[i]}, topK, admission, admissionEnabled, scratch, stats)
	}
	return nil
}

func (v *columnHNSWSearchPackPreparedView) exactRerankPreparedTraversalRowIDCandidates(query []float32, topK int, rerankLimit int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) error {
	return v.exactRerankPreparedTraversalRowIDCandidatesWithQuery(query, false, true, topK, rerankLimit, scoreBatchMode, scratch, stats)
}

func (v *columnHNSWSearchPackPreparedView) exactRerankPreparedTraversalRowIDCandidatesWithQuery(query []float32, canonicalQuery, recordQuantizedRerank bool, topK int, rerankLimit int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) error {
	if v == nil {
		return errColumnHNSWSearchPackSearchUnavailable
	}
	if scratch == nil {
		return errColumnVectorGraphNativeSearchScratchRequired
	}
	if len(scratch.top) == 0 || topK <= 0 || rerankLimit <= 0 {
		scratch.top = scratch.top[:0]
		return nil
	}
	scratch.retainTopBestFirst(rerankLimit)
	if len(scratch.top) < topK {
		topK = len(scratch.top)
	}
	n := len(scratch.top)
	scratch.scoreTileRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.scoreTileRowIDs, n)
	rowIDs := scratch.scoreTileRowIDs[:0]
	for _, candidate := range scratch.top {
		ordinal := candidate.ordinal
		if ordinal < 0 || ordinal >= v.Header.Rows || uint64(ordinal) > math.MaxUint32 {
			return fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal exact rerank ordinal=%d outside row_count=%d", ordinal, v.Header.Rows)
		}
		rowIDs = append(rowIDs, uint32(ordinal))
	}
	var exactPlane columnHNSWPreparedExactFP32ScorePlane
	if err := exactPlane.prepareForHNSWPreparedTraversal(v, query, columnHNSWPreparedTraversalOptions{ScoreBatchMode: scoreBatchMode, CanonicalNormalizedQuery: canonicalQuery}, scratch); err != nil {
		return err
	}
	scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, n)
	exactScores, err := exactPlane.scoreRowIDsPrevalidated(rowIDs, scratch.scoreTileScores, scratch, stats)
	if err != nil {
		return err
	}
	if len(exactScores) != n {
		return fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal exact rerank scored %d candidates want %d", len(exactScores), n)
	}
	if stats != nil {
		n64 := uint64(n)
		if recordQuantizedRerank {
			stats.QuantizedRerankCandidates += n64
			stats.QuantizedRerankExactScoreCalls += n64
		}
		// The pack-native exact scorer reads normalized vectors directly, but this
		// quantized_rerank route still reports the logical exact FP32 vector+norm
		// byte contract exposed by the generic exact rerank path.
		if !v.Header.ExternalNormalizedVectors {
			stats.NormBytesRead += n64 * 4
		}
	}
	scratch.top = scratch.top[:0]
	for i, rowID := range rowIDs {
		candidate := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: exactScores[i]}
		scratch.insertTop(topK, candidate)
	}
	scratch.sortTopBestFirst()
	return nil
}

func (v *columnHNSWSearchPackPreparedView) exactRerankPreparedTraversalCandidates(query []float32, topK int, scoreBatchMode columnVectorGraphScoreBatchMode, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) error {
	if v == nil {
		return errColumnHNSWSearchPackSearchUnavailable
	}
	if scratch == nil {
		return errColumnVectorGraphNativeSearchScratchRequired
	}
	if len(scratch.top) == 0 || topK <= 0 {
		scratch.top = scratch.top[:0]
		return nil
	}
	if len(scratch.top) < topK {
		topK = len(scratch.top)
	}
	scratch.sortTopBestFirst()
	n := len(scratch.top)
	scratch.scoreTileOrdinals = ensureColumnVectorGraphNativeIntScratch(scratch.scoreTileOrdinals, n)
	ordinals := scratch.scoreTileOrdinals[:0]
	for _, candidate := range scratch.top {
		ordinals = append(ordinals, candidate.ordinal)
	}
	var exactPlane columnHNSWPreparedExactFP32ScorePlane
	if err := exactPlane.prepareForHNSWPreparedTraversal(v, query, columnHNSWPreparedTraversalOptions{ScoreBatchMode: scoreBatchMode}, scratch); err != nil {
		return err
	}
	scratch.scoreTileScores = ensureColumnVectorGraphNativeFloat64Scratch(scratch.scoreTileScores, n)
	exactScores, err := exactPlane.scoreOrdinals(ordinals, scratch.scoreTileScores, scratch, stats)
	if err != nil {
		return err
	}
	if len(exactScores) != n {
		return fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal exact rerank scored %d candidates want %d", len(exactScores), n)
	}
	if stats != nil {
		stats.QuantizedRerankCandidates += uint64(n)
		stats.QuantizedRerankExactScoreCalls += uint64(n)
	}
	scratch.top = scratch.top[:0]
	for i, ordinal := range ordinals {
		candidate := columnVectorGraphSearchCandidate{ordinal: ordinal, score: exactScores[i]}
		scratch.insertTop(topK, candidate)
	}
	scratch.sortTopBestFirst()
	return nil
}

func columnHNSWSearchPackNextCandidateSeedBitset(start int, rowCount int, visitBits []uint64) (int, bool) {
	if start < 0 {
		start = 0
	}
	if start >= rowCount {
		return 0, false
	}
	wordIdx := start >> 6
	bitOff := uint(start) & 63
	if wordIdx < len(visitBits) {
		unvisited := (^visitBits[wordIdx]) >> bitOff
		if unvisited != 0 {
			seed := start + bits.TrailingZeros64(unvisited)
			if seed < rowCount {
				return seed, true
			}
			return 0, false
		}
		wordIdx++
	}
	for ; wordIdx < len(visitBits); wordIdx++ {
		unvisited := ^visitBits[wordIdx]
		if unvisited != 0 {
			seed := (wordIdx << 6) + bits.TrailingZeros64(unvisited)
			if seed < rowCount {
				return seed, true
			}
			return 0, false
		}
	}
	return 0, false
}

func columnHNSWSearchPackNextCandidateSeedBitsetWithContext(ctx context.Context, start int, rowCount int, visitBits []uint64) (int, bool, error) {
	if start < 0 {
		start = 0
	}
	if start >= rowCount {
		return 0, false, nil
	}
	wordIdx := start >> 6
	bitOff := uint(start) & 63
	if wordIdx < len(visitBits) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
		}
		unvisited := (^visitBits[wordIdx]) >> bitOff
		if unvisited != 0 {
			seed := start + bits.TrailingZeros64(unvisited)
			if seed < rowCount {
				return seed, true, nil
			}
			return 0, false, nil
		}
		wordIdx++
	}
	for ; wordIdx < len(visitBits); wordIdx++ {
		if ctx != nil && wordIdx&15 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
		}
		unvisited := ^visitBits[wordIdx]
		if unvisited != 0 {
			seed := (wordIdx << 6) + bits.TrailingZeros64(unvisited)
			if seed < rowCount {
				return seed, true, nil
			}
			return 0, false, nil
		}
	}
	return 0, false, nil
}

const acornDeferredBridgeDrainBatch = 64

func popAcornDeferredBridgeBatch(scratch *columnVectorGraphNativeSearchScratch) []uint32 {
	deferred := scratch.acornDeferredBridges
	n := len(deferred)
	if n == 0 {
		return nil
	}
	take := n
	if take > acornDeferredBridgeDrainBatch {
		take = acornDeferredBridgeDrainBatch
	}
	start := n - take
	scratch.scoreTileRowIDs = ensureColumnVectorGraphNativeUint32Scratch(scratch.scoreTileRowIDs, take)
	batch := scratch.scoreTileRowIDs[:take]
	copy(batch, deferred[start:n])
	scratch.acornDeferredBridges = deferred[:start]
	return batch
}

// expandLayer0Acorn1Tile performs predicate-aware 2-hop expansion (ACORN-1
// style) on a direct layer-0 CSR slice during BitmapGatedHNSW traversal:
//   - Unvisited allowed 1-hop neighbors are appended directly to tile.
//   - Unvisited disallowed 1-hop neighbors are NOT scored; instead they are
//     marked visited and their layer-0 adjacency lists are scanned for
//     unvisited allowed 2-hop neighbors (prefetching 2 bridges ahead).
//   - While scratch.top is under-filled (topUnderfilled), skipped disallowed
//     1-hop bridges are preserved in scratch.acornDeferredBridges (or returned
//     immediately when the frontier is already empty and tile is empty) so that
//     if an allowed branch later dead-ends, traversal can recover connectivity
//     through deferred bridges without losing recall.
func expandLayer0Acorn1Tile(
	candidateOrdinal int,
	adjacency []uint32,
	layer0Offsets []uint64,
	layer0Neighbors []uint32,
	allowBits []uint64,
	rowCountU32 uint32,
	useVisitBits bool,
	visitBits []uint64,
	visitMarks []uint16,
	visitEpoch uint16,
	topUnderfilled bool,
	frontierEmpty bool,
	scratch *columnVectorGraphNativeSearchScratch,
	countLoopEdges bool,
	loopEdgeVisits *uint64,
) ([]uint32, uint64, uint64, error) {
	allowWords := uint32(len(allowBits))
	tile := scratch.scoreTileRowIDs[:0]
	var bridgeStack [64]uint32
	bridges := bridgeStack[:0]

	if useVisitBits {
		for i, neighbor := range adjacency {
			if neighbor >= rowCountU32 {
				return nil, 0, 0, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d adjacency[%d]=%d outside row_count=%d: %w", candidateOrdinal, i, neighbor, rowCountU32, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
			wordIdx := neighbor >> 6
			bit := uint64(1) << (neighbor & 63)
			w := visitBits[wordIdx]
			if w&bit != 0 {
				continue
			}
			visitBits[wordIdx] = w | bit
			if wordIdx < allowWords && allowBits[wordIdx]&bit != 0 {
				tile = append(tile, neighbor)
			} else {
				bridges = append(bridges, neighbor)
			}
		}
	} else {
		for i, neighbor := range adjacency {
			if neighbor >= rowCountU32 {
				return nil, 0, 0, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d adjacency[%d]=%d outside row_count=%d: %w", candidateOrdinal, i, neighbor, rowCountU32, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
			}
			if visitMarks[neighbor] == visitEpoch {
				continue
			}
			visitMarks[neighbor] = visitEpoch
			wordIdx := neighbor >> 6
			if wordIdx < allowWords && allowBits[wordIdx]&(uint64(1)<<(neighbor&63)) != 0 {
				tile = append(tile, neighbor)
			} else {
				bridges = append(bridges, neighbor)
			}
		}
	}

	var extraExpansions uint64
	var extraAdjacencyElems uint64
	numNeighbors := uint64(len(layer0Neighbors))
	for bi, bridge := range bridges {
		if bi+2 < len(bridges) {
			nextStart := layer0Offsets[bridges[bi+2]]
			if nextStart < numNeighbors {
				vectorops.PrefetchT0(unsafe.Pointer(&layer0Neighbors[nextStart]))
			}
		}
		bStart, bEnd := layer0Offsets[bridge], layer0Offsets[bridge+1]
		if bEnd < bStart || bEnd > numNeighbors || bEnd > uint64(math.MaxInt) {
			return nil, extraExpansions, extraAdjacencyElems, fmt.Errorf("collections: hnsw_search_pack_v1 adjacency ordinal=%d layer=0 bounds invalid", bridge)
		}
		bAdj := layer0Neighbors[bStart:bEnd]
		extraExpansions++
		extraAdjacencyElems += uint64(len(bAdj))
		if countLoopEdges && loopEdgeVisits != nil {
			*loopEdgeVisits += uint64(len(bAdj))
		}
		if useVisitBits {
			for _, w := range bAdj {
				wordIdx := w >> 6
				bit := uint64(1) << (w & 63)
				if wordIdx >= allowWords || allowBits[wordIdx]&bit == 0 {
					continue
				}
				if w >= rowCountU32 {
					return nil, extraExpansions, extraAdjacencyElems, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d 2-hop neighbor=%d outside row_count=%d: %w", bridge, w, rowCountU32, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
				}
				vw := visitBits[wordIdx]
				if vw&bit != 0 {
					continue
				}
				visitBits[wordIdx] = vw | bit
				tile = append(tile, w)
			}
		} else {
			for _, w := range bAdj {
				wordIdx := w >> 6
				if wordIdx >= allowWords || allowBits[wordIdx]&(uint64(1)<<(w&63)) == 0 {
					continue
				}
				if w >= rowCountU32 {
					return nil, extraExpansions, extraAdjacencyElems, fmt.Errorf("collections: hnsw_search_pack_v1 prepared traversal ordinal=%d 2-hop neighbor=%d outside row_count=%d: %w", bridge, w, rowCountU32, errColumnVectorGraphAdjacencyOrdinalOutOfBounds)
				}
				if visitMarks[w] == visitEpoch {
					continue
				}
				visitMarks[w] = visitEpoch
				tile = append(tile, w)
			}
		}
	}

	if topUnderfilled && len(bridges) > 0 {
		if len(tile) == 0 && frontierEmpty {
			tile = append(tile, bridges...)
		} else {
			scratch.acornDeferredBridges = append(scratch.acornDeferredBridges, bridges...)
		}
	}
	scratch.scoreTileRowIDs = tile
	return tile, extraExpansions, extraAdjacencyElems, nil
}
