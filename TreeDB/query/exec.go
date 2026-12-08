package query

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/collections"
)

var errUnnestEarlyStop = errors.New("query: unnest early stop")

// Execute runs the compiled physical plan against the collection and returns
// materialized rows, execution stats, and the explain plan.
func (cp *CompiledPlan) makeRowMeta(id []byte, score float64, hasScore bool, doc []byte, mat *collections.StoredDocumentJSONMaterializer) RowMeta {
	var fmtKind collections.DocumentFormat
	if cp != nil && cp.col != nil {
		fmtKind = cp.col.StorageLayoutSummary().DocumentFormat
	}
	return RowMeta{
		ID:        id,
		Score:     score,
		HasScore:  hasScore,
		Document:  doc,
		DocFormat: fmtKind,
		Mat:       mat,
	}
}

// OutputColumns returns the compiled output column names in projection order.
func (cp *CompiledPlan) OutputColumns() []string {
	if cp == nil {
		return nil
	}
	return cp.outputCols
}

// Stream executes the compiled physical plan and streams each output row's
// typed Value slice directly into emit. The slice passed to emit (and any
// borrowed Bytes inside its Values) is valid only for the duration of the
// callback. For RoutePrimaryKeyRange and RouteIndexedRowScan direct-emit
// shapes, Stream avoids materializing []Row, value slabs, and byte slabs.
func (cp *CompiledPlan) Stream(ctx context.Context, emit func(vals []Value) error) (ExecutionStats, error) {
	if cp == nil {
		return ExecutionStats{}, fmt.Errorf("%w: compiled plan is nil", ErrUnsupportedPlan)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ExecutionStats{}, err
	}
	if !cp.col.RLSEnabled() && cp.opts.MaxResultBytes <= 0 && !cp.hasGroupBy && cp.plan.Lookup == nil && !cp.plan.Distinct && !cp.needsFullDoc {
		switch cp.explain.Route {
		case RoutePrimaryKeyRange:
			if cp.pkRange != nil && (len(cp.plan.OrderBy) == 0 || cp.pkRange.orderSatisfied) {
				stats := ExecutionStats{Route: RoutePrimaryKeyRange}
				_, err := cp.execPrimaryKeyRangeCore(ctx, &stats, emit)
				return stats, err
			}
		case RouteIndexedRowScan:
			if cp.orderByMatchesPrimaryKeyAsc() {
				stats := ExecutionStats{Route: RouteIndexedRowScan}
				_, err := cp.execIndexedRowScanCore(ctx, &stats, emit)
				return stats, err
			}
		}
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		return ExecutionStats{}, err
	}
	for i := range res.Rows {
		if err := emit(res.Rows[i].Values); err != nil {
			return res.Stats, err
		}
	}
	return res.Stats, nil
}

func (cp *CompiledPlan) Execute(ctx context.Context) (*QueryResult, error) {
	if cp == nil {
		return nil, fmt.Errorf("%w: compiled plan is nil", ErrUnsupportedPlan)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cp.col.RLSEnabled() {
		return cp.executeWithRLS(ctx)
	}
	return cp.executeUnchecked(ctx)
}

func (cp *CompiledPlan) executeUnchecked(ctx context.Context) (*QueryResult, error) {

	stats := ExecutionStats{Route: cp.explain.Route}

	var rows []Row
	var err error
	switch cp.explain.Route {
	case RouteColumnSidecar:
		rows, err = cp.execColumnSidecar(ctx, &stats)
	case RouteColumnarScan:
		rows, err = cp.execColumnarScan(ctx, &stats)
	case RouteCoveringIndex:
		rows, err = cp.execCoveringIndex(ctx, &stats)
	case RoutePrimaryKeyRange:
		rows, err = cp.execPrimaryKeyRange(ctx, &stats)
	case RouteVectorFilteredANN:
		rows, err = cp.execVectorFilteredANN(ctx, &stats)
	case RouteTextBM25F:
		rows, err = cp.execTextBM25F(ctx, &stats)
	case RouteHybridRRF:
		rows, err = cp.execHybridRRF(ctx, &stats)
	case RouteLateMaterializedTopN:
		rows, err = cp.execLateMaterializedTopN(ctx, &stats)
	case RouteIndexedRowScan:
		rows, err = cp.execIndexedRowScan(ctx, &stats)
	default:
		rows, err = cp.execParallelProjectedScan(ctx, &stats)
	}
	if err != nil {
		return nil, err
	}

	if err := cp.enforceMaxResultBytes(rows); err != nil {
		return nil, err
	}

	return &QueryResult{
		Columns: append([]string(nil), cp.outputCols...),
		Rows:    rows,
		Stats:   stats,
		Explain: cp.Explain(),
	}, nil
}

// --- Route 1: Column Sidecar / Typed Storage Analytical Query ---

func (cp *CompiledPlan) execColumnSidecar(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	if !cp.columnNullableGroup && len(cp.columnarFields) > 0 && !cp.col.HasPreparedQueryReadyColumnGeneration() && cp.columnReq.AggregateMetadataName == "" &&
		(cp.columnReq.Kind == collections.ColumnPhysicalQueryGroupCount ||
			cp.columnReq.Kind == collections.ColumnPhysicalQueryGroupCountDistinct ||
			cp.columnReq.Kind == collections.ColumnPhysicalQueryGroupCountAndDistinct) {
		// Avoid triggering an unrequested multi-second on-the-fly QRBG build
		// on ad-hoc high-cardinality GROUP BY queries (e.g. ClickBench Q33);
		// delegate directly to parallel typed_column_part scans (CB-3).
		return cp.execColumnarScan(ctx, stats)
	}
	res, err := cp.col.RunColumnAnalyticalQuery(ctx, *cp.columnReq)
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || errors.Is(err, collections.ErrColumnInt64SumOverflow) {
			stats.Route = RouteParallelProjectedScan
			return cp.execParallelProjectedScan(ctx, stats)
		}
		return nil, err
	}
	stats.RowsExamined = int64(res.Diagnostics.RowsScanned)
	stats.PrimaryDocsRead = int64(res.Diagnostics.FallbackReads)
	stats.FullDocsMaterialized = int64(res.Diagnostics.DocumentMaterializations)
	stats.GroupsCreated = int64(len(res.Groups))
	if res.Diagnostics.MetadataHits > 0 || res.Diagnostics.StorageSource == collections.ColumnPhysicalQueryStorageSourceAggregateMetadata {
		stats.AggregateMetadataUsed = true
	}

	nKeys := len(cp.columnKeyKinds)
	if cp.columnReq.Kind == collections.ColumnPhysicalQuerySumSecondOfDaySquare && nKeys == 0 {
		stats.GroupsCreated = 1
		if len(res.Groups) == 0 {
			return cp.finalizeGroupedTuples(ctx, [][]Value{{NullValue()}}, stats)
		}
		return cp.finalizeGroupedTuples(ctx, [][]Value{{Int64Value(res.Groups[0].Int64)}}, stats)
	}

	tuples := make([][]Value, len(res.Groups))
	for i, g := range res.Groups {
		tup := make([]Value, nKeys+len(cp.columnAggMap))
		for ki, kk := range cp.columnKeyKinds {
			switch kk {
			case 0:
				tup[ki] = StringValue(g.Key)
			case 1:
				tup[ki] = Int64Value(int64(g.Hour))
			}
		}
		for ai, kind := range cp.columnAggMap {
			switch kind {
			case 0:
				tup[nKeys+ai] = Int64Value(int64(g.Count))
			case 1:
				if cp.columnReq.Kind == collections.ColumnPhysicalQueryGroupCountDistinct {
					tup[nKeys+ai] = Int64Value(int64(g.Count))
				} else {
					tup[nKeys+ai] = Int64Value(int64(g.DistinctCount))
				}
			case 2:
				tup[nKeys+ai] = Int64Value(g.Int64)
			case 3:
				tup[nKeys+ai] = Int64Value(0)
			}
		}
		tuples[i] = tup
	}
	return cp.finalizeGroupedTuples(ctx, tuples, stats)
}

// --- Route 2: Covering Index-Only Query (PrimaryDocsRead == 0) ---

func (cp *CompiledPlan) execCoveringIndex(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	// Fast path: unfiltered global COUNT(*) (e.g. SELECT COUNT(*) FROM t)
	// uses exact O(1) liveDocCount with 0 index or value-log reads.
	if cp.canUseFastCountStar() {
		return cp.execFastCountStar(ctx, stats)
	}
	res, err := cp.col.RunCoveringIndexQuery(ctx, *cp.coveringReq)
	if err != nil {
		return nil, err
	}
	stats.PrimaryDocsRead = res.Diagnostics.PrimaryDocsRead // guaranteed 0
	stats.RowsExamined = res.Diagnostics.IndexEntriesScanned
	stats.IndexCandidates = res.Diagnostics.IndexEntriesScanned

	info := cp.coveringPlan
	switch info.kind {
	case collections.CoveringIndexQueryCount:
		stats.GroupsCreated = 1
		tuples := [][]Value{{Int64Value(res.Count)}}
		return cp.finalizeGroupedTuples(ctx, tuples, stats)

	case collections.CoveringIndexQueryMin, collections.CoveringIndexQueryMax:
		stats.GroupsCreated = 1
		val := NullValue()
		if res.HasScalar {
			var ok bool
			val, ok = valueFromCoveringIndexValueForSchema(res.Scalar, info.targetNumericKind)
			if !ok {
				stats.Route = RouteParallelProjectedScan
				return cp.execParallelProjectedScan(ctx, stats)
			}
		}
		tuples := [][]Value{{val}}
		return cp.finalizeGroupedTuples(ctx, tuples, stats)

	case collections.CoveringIndexQueryDistinct:
		maxMem := cp.opts.effectiveMaxMemoryBytes()
		var memUsed int64
		initCap := min(len(res.DistinctValues), 256)
		staged := make([]stagedRow, 0, initCap)
		seen := make(map[uint64][]Value, initCap)
		for _, dv := range res.DistinctValues {
			v, ok := valueFromCoveringIndexValueForSchema(dv, info.targetNumericKind)
			if !ok {
				stats.Route = RouteParallelProjectedScan
				return cp.execParallelProjectedScan(ctx, stats)
			}
			if v.Kind == KindMissing {
				v = NullValue()
			}
			h := HashValue(v)
			dup := false
			for _, prev := range seen[h] {
				if ValuesEqualForGroup(prev, v, cp.opts.NullSemantics) {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			rowBytes := int64(cp.totalRowSlots)*valueElemSize + ValueApproxBytes(v) + 32
			memUsed += rowBytes
			if maxMem > 0 && memUsed > maxMem {
				return nil, ErrMemoryLimitExceeded
			}
			seen[h] = append(seen[h], v)
			tup := make([]Value, cp.totalRowSlots)
			if info.targetSlotIdx >= 0 && info.targetSlotIdx < len(tup) {
				tup[info.targetSlotIdx] = v
			}
			staged = append(staged, stagedRow{tuple: tup})
		}
		if memUsed > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = memUsed
		}
		return cp.finalizeStagedRows(ctx, staged, true, stats)

	case collections.CoveringIndexQueryGroupBy:
		maxMem := cp.opts.effectiveMaxMemoryBytes()
		var memUsed int64
		initCap := min(len(res.Groups), 256)
		tuples := make([][]Value, 0, initCap)
		bucketIdx := make(map[uint64][]int, initCap)
		for _, g := range res.Groups {
			tup := make([]Value, info.keyCount+len(info.aggOps))
			for k := 0; k < info.keyCount && k < len(g.Keys); k++ {
				numKind := coveringNumericUnknown
				if k < len(info.groupNumericKinds) {
					numKind = info.groupNumericKinds[k]
				}
				kv, ok := valueFromCoveringIndexValueForSchema(g.Keys[k], numKind)
				if !ok {
					stats.Route = RouteParallelProjectedScan
					return cp.execParallelProjectedScan(ctx, stats)
				}
				if kv.Kind == KindMissing {
					kv = NullValue()
				}
				tup[k] = kv
			}
			for ai, op := range info.aggOps {
				switch op {
				case AggCountStar:
					tup[info.keyCount+ai] = Int64Value(g.Count)
				case AggMin:
					if g.HasMin {
						v, ok := valueFromCoveringIndexValueForSchema(g.Min, info.aggNumericKind)
						if !ok {
							stats.Route = RouteParallelProjectedScan
							return cp.execParallelProjectedScan(ctx, stats)
						}
						tup[info.keyCount+ai] = v
					} else {
						tup[info.keyCount+ai] = NullValue()
					}
				case AggMax:
					if g.HasMax {
						v, ok := valueFromCoveringIndexValueForSchema(g.Max, info.aggNumericKind)
						if !ok {
							stats.Route = RouteParallelProjectedScan
							return cp.execParallelProjectedScan(ctx, stats)
						}
						tup[info.keyCount+ai] = v
					} else {
						tup[info.keyCount+ai] = NullValue()
					}
				}
			}
			h := HashValueTuple(tup[:info.keyCount])
			mergedInto := -1
			for _, existingIdx := range bucketIdx[h] {
				existing := tuples[existingIdx]
				same := true
				for k := 0; k < info.keyCount; k++ {
					if !ValuesEqualForGroup(existing[k], tup[k], cp.opts.NullSemantics) {
						same = false
						break
					}
				}
				if same {
					mergedInto = existingIdx
					break
				}
			}
			if mergedInto < 0 {
				rowBytes := int64(len(tup))*valueElemSize + 32
				for _, tv := range tup {
					rowBytes += ValueApproxBytes(tv)
				}
				memUsed += rowBytes
				if maxMem > 0 && memUsed > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
				bucketIdx[h] = append(bucketIdx[h], len(tuples))
				tuples = append(tuples, tup)
				continue
			}
			dst := tuples[mergedInto]
			for ai, op := range info.aggOps {
				inc := tup[info.keyCount+ai]
				cur := dst[info.keyCount+ai]
				switch op {
				case AggCountStar:
					dst[info.keyCount+ai] = Int64Value(cur.I64 + inc.I64)
				case AggMin:
					if !inc.IsNullOrMissing() {
						if cur.IsNullOrMissing() {
							dst[info.keyCount+ai] = inc
						} else if cmp, ok := CompareValues(inc, cur, cp.opts.NullSemantics); ok && cmp < 0 {
							dst[info.keyCount+ai] = inc
						}
					}
				case AggMax:
					if !inc.IsNullOrMissing() {
						if cur.IsNullOrMissing() {
							dst[info.keyCount+ai] = inc
						} else if cmp, ok := CompareValues(inc, cur, cp.opts.NullSemantics); ok && cmp > 0 {
							dst[info.keyCount+ai] = inc
						}
					}
				}
			}
		}
		stats.GroupsCreated = int64(len(tuples))
		if memUsed > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = memUsed
		}
		return cp.finalizeGroupedTuples(ctx, tuples, stats)

	default:
		return nil, fmt.Errorf("%w: unsupported covering query kind %q", ErrUnsupportedPlan, info.kind)
	}
}

// --- Route 3a: Vector Filtered ANN ---

func (cp *CompiledPlan) execVectorFilteredANN(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	spec := cp.plan.VectorSearch
	topK := spec.TopK
	if topK <= 0 {
		if cp.plan.Limit > 0 {
			topK = cp.plan.Offset + cp.plan.Limit
		} else {
			topK = 10
		}
	}

	needDocs := len(cp.projectedFields) > 0 || cp.needsFullDoc || cp.scanNeedsRawDoc || cp.plan.Filter != nil || cp.plan.Unnest != nil
	efSearch := spec.EfSearch
	if spec.QueryMode == collections.VectorIndexQueryModeQuantizedRerank && spec.QuantizedRerankCandidates > 0 && efSearch < spec.QuantizedRerankCandidates {
		efSearch = spec.QuantizedRerankCandidates
	}
	vecOpts := collections.VectorIndexSearchOptions{
		Context:                   ctx,
		IndexName:                 cp.vectorIndex,
		Query:                     spec.Query,
		TopK:                      topK,
		EfSearch:                  efSearch,
		IncludeDocuments:          needDocs,
		QueryMode:                 spec.QueryMode,
		QuantizedIndexName:        spec.QuantizedIndexName,
		QuantizedRerankCandidates: spec.QuantizedRerankCandidates,
	}

	var resp collections.VectorIndexSearchResponse
	var err error
	if len(cp.indexPreds) > 0 {
		var (
			filterCache = cp.opts.VectorOrdinalFilterCache
			filterSig   string
			canCache    bool
		)
		if filterCache != nil && !cp.col.RLSEnabled() {
			filterSig, canCache = encodeVectorIndexFilterSignature(cp.indexCombinator, cp.indexPreds)
		}
		if canCache {
			if prepared, cachedAllowCount, hit := filterCache.GetVectorOrdinalFilter(cp.vectorIndex, filterSig); hit && prepared != nil {
				stats.IndexCandidates += cachedAllowCount
				resp, err = cp.col.SearchVectorIndexWithOrdinalFilter(ctx, vecOpts, prepared)
				if err != nil {
					return nil, err
				}
				goto handleVectorResults
			}
		}

		sets := make([]collections.SortedDocIDSet, len(cp.indexPreds))
		for i, pred := range cp.indexPreds {
			s, err := cp.col.EvaluateIndexPredicate(ctx, pred)
			if err != nil {
				return nil, err
			}
			stats.IndexCandidates += int64(s.Len())
			sets[i] = s
		}
		var allowSet collections.SortedDocIDSet
		if cp.indexCombinator == collections.IndexedPredicateOr {
			allowSet = collections.UnionSortedDocIDSets(sets...)
		} else {
			allowSet = collections.IntersectSortedDocIDSets(sets...)
		}
		if canCache {
			if prepared, pErr := cp.col.PrepareVectorOrdinalFilter(cp.vectorIndex, allowSet); pErr == nil && prepared != nil {
				filterCache.PutVectorOrdinalFilter(cp.vectorIndex, filterSig, prepared, int64(allowSet.Len()))
				resp, err = cp.col.SearchVectorIndexWithOrdinalFilter(ctx, vecOpts, prepared)
			} else {
				resp, err = cp.col.SearchVectorIndexFiltered(ctx, vecOpts, allowSet)
			}
		} else {
			resp, err = cp.col.SearchVectorIndexFiltered(ctx, vecOpts, allowSet)
		}
	} else {
		resp, err = cp.col.SearchVectorIndex(vecOpts)
	}
	if err != nil {
		return nil, err
	}

handleVectorResults:
	stats.RowsExamined = int64(len(resp.Results))
	if needDocs {
		stats.PrimaryDocsRead = int64(len(resp.Results))
		stats.FullDocsMaterialized = int64(len(resp.Results))
	}

	hits := make([]searchHitDoc, len(resp.Results))
	for i, r := range resp.Results {
		hits[i] = searchHitDoc{
			id:       r.ID,
			doc:      r.Document,
			score:    r.Score,
			hasScore: true,
		}
	}
	return cp.processSearchHits(ctx, hits, stats)
}

func encodeVectorIndexFilterSignature(combinator collections.IndexedPredicateCombinator, preds []collections.IndexedScalarPredicate) (string, bool) {
	if len(preds) == 0 {
		return "", false
	}
	var b []byte
	b = append(b, "c:"...)
	b = strconv.AppendInt(b, int64(len(combinator)), 10)
	b = append(b, ':')
	b = append(b, combinator...)
	b = append(b, ";n:"...)
	b = strconv.AppendInt(b, int64(len(preds)), 10)
	for _, p := range preds {
		b = append(b, "|i:"...)
		b = strconv.AppendInt(b, int64(len(p.IndexName)), 10)
		b = append(b, ':')
		b = append(b, p.IndexName...)
		b = append(b, ";o:"...)
		b = strconv.AppendInt(b, int64(len(p.Op)), 10)
		b = append(b, ':')
		b = append(b, p.Op...)
		b = append(b, ";p:"...)
		b = strconv.AppendInt(b, int64(len(p.Prefix)), 10)
		for _, pv := range p.Prefix {
			var ok bool
			b, ok = appendFilterSigValue(b, pv)
			if !ok {
				return "", false
			}
		}
		switch p.Op {
		case collections.IndexedPredicateEq:
			b = append(b, ";v:"...)
			var ok bool
			b, ok = appendFilterSigValue(b, p.Value)
			if !ok {
				return "", false
			}
		case collections.IndexedPredicateIn:
			b = append(b, ";vs:"...)
			b = strconv.AppendInt(b, int64(len(p.Values)), 10)
			for _, vv := range p.Values {
				var ok bool
				b, ok = appendFilterSigValue(b, vv)
				if !ok {
					return "", false
				}
			}
		case collections.IndexedPredicateRange:
			b = append(b, ";l:"...)
			var ok bool
			b, ok = appendFilterSigRangeBound(b, p.Lower)
			if !ok {
				return "", false
			}
			b = append(b, ";u:"...)
			b, ok = appendFilterSigRangeBound(b, p.Upper)
			if !ok {
				return "", false
			}
		default:
			return "", false
		}
	}
	return string(b), true
}

func appendFilterSigRangeBound(b []byte, bound collections.IndexRangeBound) ([]byte, bool) {
	if bound.Unbounded {
		return append(b, 'U'), true
	}
	if bound.Inclusive {
		b = append(b, 'I')
	} else {
		b = append(b, 'E')
	}
	return appendFilterSigValue(b, bound.Value)
}

func appendFilterSigValue(b []byte, v any) ([]byte, bool) {
	switch x := v.(type) {
	case nil:
		return append(b, "(N)"...), true
	case bool:
		if x {
			return append(b, "(B1)"...), true
		}
		return append(b, "(B0)"...), true
	case int:
		b = append(b, "(I"...)
		b = strconv.AppendInt(b, int64(x), 10)
		return append(b, ')'), true
	case int64:
		b = append(b, "(I"...)
		b = strconv.AppendInt(b, x, 10)
		return append(b, ')'), true
	case uint64:
		b = append(b, "(U"...)
		b = strconv.AppendUint(b, x, 10)
		return append(b, ')'), true
	case float64:
		b = append(b, "(F"...)
		b = strconv.AppendUint(b, math.Float64bits(x), 16)
		return append(b, ')'), true
	case string:
		b = append(b, "(S"...)
		b = strconv.AppendInt(b, int64(len(x)), 10)
		b = append(b, ':')
		b = append(b, x...)
		return append(b, ')'), true
	case []byte:
		b = append(b, "(Y"...)
		b = strconv.AppendInt(b, int64(len(x)), 10)
		b = append(b, ':')
		b = append(b, x...)
		return append(b, ')'), true
	default:
		return nil, false
	}
}

// --- Route 3b: Text BM25F ---

func (cp *CompiledPlan) execTextBM25F(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	spec := cp.plan.TextSearch
	topK := spec.TopK
	if topK <= 0 {
		if cp.plan.Limit > 0 {
			topK = cp.plan.Offset + cp.plan.Limit
		} else {
			topK = 10
		}
	}
	needDocs := len(cp.projectedFields) > 0 || cp.needsFullDoc || cp.scanNeedsRawDoc || cp.plan.Filter != nil || cp.plan.Unnest != nil
	textOpts := collections.TextSearchOptions{
		IndexName:        cp.textIndex,
		Query:            spec.Query,
		QueryMode:        spec.QueryMode,
		Operator:         spec.Operator,
		Fuzzy:            spec.Fuzzy,
		Phrase:           spec.Phrase,
		TopK:             topK,
		CandidateLimit:   spec.CandidateLimit,
		IncludeDocuments: needDocs,
	}
	var (
		resp collections.TextSearchResponse
		err  error
	)
	if cp.col.RLSEnabled() {
		resp, err = cp.col.SearchTextContext(ctx, textOpts)
	} else {
		resp, err = cp.col.SearchText(textOpts)
	}
	if err != nil {
		return nil, err
	}

	stats.IndexCandidates = int64(resp.Stats.TextCandidatesScored)
	stats.RowsExamined = int64(len(resp.Results))
	stats.PrimaryDocsRead = int64(resp.Stats.DocumentsFetched)
	stats.FullDocsMaterialized = int64(resp.Stats.DocumentsFetched)
	if cp.opts.MaxScanDocs > 0 && int64(len(resp.Results)) > cp.opts.MaxScanDocs {
		return nil, ErrScanLimitExceeded
	}

	hits := make([]searchHitDoc, len(resp.Results))
	for i, r := range resp.Results {
		hits[i] = searchHitDoc{
			id:       r.DocumentID,
			doc:      r.Document,
			score:    r.Score,
			hasScore: true,
		}
	}
	return cp.processSearchHits(ctx, hits, stats)
}

// --- Route 3c: Hybrid RRF ---

func (cp *CompiledPlan) execHybridRRF(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	var textSpec *TextSearchSpec
	var vecSpec *VectorSearchSpec
	var topK int
	var fusion collections.HybridFusionOptions
	if cp.plan.HybridSearch != nil {
		textSpec = cp.plan.HybridSearch.Text
		vecSpec = cp.plan.HybridSearch.Vector
		topK = cp.plan.HybridSearch.TopK
		fusion = cp.plan.HybridSearch.Fusion
	} else {
		textSpec = cp.plan.TextSearch
		vecSpec = cp.plan.VectorSearch
	}
	if topK <= 0 {
		if cp.plan.Limit > 0 {
			topK = cp.plan.Offset + cp.plan.Limit
		} else {
			topK = 10
		}
	}
	needDocs := len(cp.projectedFields) > 0 || cp.needsFullDoc || cp.scanNeedsRawDoc || cp.plan.Filter != nil || cp.plan.Unnest != nil

	opts := collections.HybridSearchOptions{
		Context:          ctx,
		TopK:             topK,
		Fusion:           fusion,
		IncludeDocuments: needDocs,
	}
	if textSpec != nil {
		opts.Text = &collections.HybridTextQuery{
			IndexName:      cp.textIndex,
			Query:          textSpec.Query,
			QueryMode:      textSpec.QueryMode,
			Operator:       textSpec.Operator,
			Fuzzy:          textSpec.Fuzzy,
			Phrase:         textSpec.Phrase,
			CandidateLimit: textSpec.CandidateLimit,
		}
	}
	if vecSpec != nil {
		efSearch := vecSpec.EfSearch
		if vecSpec.QueryMode == collections.VectorIndexQueryModeQuantizedRerank && vecSpec.QuantizedRerankCandidates > 0 && efSearch < vecSpec.QuantizedRerankCandidates {
			efSearch = vecSpec.QuantizedRerankCandidates
		}
		opts.Vector = &collections.HybridVectorQuery{
			IndexName:                 cp.vectorIndex,
			Query:                     vecSpec.Query,
			EfSearch:                  efSearch,
			QueryMode:                 vecSpec.QueryMode,
			QuantizedIndexName:        vecSpec.QuantizedIndexName,
			QuantizedRerankCandidates: vecSpec.QuantizedRerankCandidates,
		}
	}
	resp, err := cp.col.SearchHybrid(opts)
	if err != nil {
		return nil, err
	}

	stats.IndexCandidates = int64(resp.Stats.CandidatesFused)
	stats.RowsExamined = int64(len(resp.Results))
	stats.PrimaryDocsRead = int64(resp.Stats.DocumentsFetched)
	stats.FullDocsMaterialized = int64(resp.Stats.DocumentsFetched)

	hits := make([]searchHitDoc, len(resp.Results))
	for i, r := range resp.Results {
		hits[i] = searchHitDoc{
			id:       r.ID,
			doc:      r.Document,
			score:    r.FusedScore,
			hasScore: true,
		}
	}
	return cp.processSearchHits(ctx, hits, stats)
}

type searchHitDoc struct {
	id       []byte
	doc      []byte
	score    float64
	hasScore bool
}

func (cp *CompiledPlan) processSearchHits(ctx context.Context, hits []searchHitDoc, stats *ExecutionStats) ([]Row, error) {
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	maxScan := cp.opts.MaxScanDocs
	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()
	scratch.EnsureTuple(cp.totalRowSlots)

	var proj *collections.RowFieldProjector
	if len(cp.projectedFields) > 0 {
		var err error
		proj, err = cp.col.NewRowFieldProjector(cp.projectedFields, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer proj.Close()
	}

	var unnestParts []string
	docFmt := cp.col.StorageLayoutSummary().DocumentFormat
	if cp.plan.Unnest != nil {
		unnestParts = splitUnnestPath(cp.plan.Unnest.Path)
	}
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 {
		var err error
		mat, err = cp.col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer mat.Close()
	}

	var savedPreProject []Value
	if cp.plan.Unnest != nil && len(cp.preProject) > 0 {
		savedPreProject = make([]Value, len(cp.preProject))
	}
	staged := make([]stagedRow, 0, len(hits))
	var stagedMem int64
	stats.RowsExamined = 0

	stageHitRow := func(h searchHitDoc, meta RowMeta) error {
		for _, pp := range cp.preProject {
			v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
			if err != nil {
				return err
			}
			scratch.Tuple[pp.slotIdx] = v
		}
		tup := make([]Value, cp.totalRowSlots)
		var rowBytes int64 = int64(len(h.id)) + int64(cp.totalRowSlots)*valueElemSize
		for ti := range tup {
			tup[ti] = CloneValueOwned(scratch.Tuple[ti])
			rowBytes += ValueApproxBytes(tup[ti])
		}
		var docCopy []byte
		if cp.needsFullDoc && len(h.doc) > 0 {
			docCopy = bytes.Clone(h.doc)
			rowBytes += int64(len(docCopy))
		}
		stagedMem += rowBytes
		if maxMem > 0 && stagedMem > maxMem {
			return ErrMemoryLimitExceeded
		}
		staged = append(staged, stagedRow{
			id:       bytes.Clone(h.id),
			tuple:    tup,
			doc:      docCopy,
			score:    h.score,
			hasScore: h.hasScore,
		})
		return nil
	}

	for i, h := range hits {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		stats.RowsExamined++
		if maxScan > 0 && stats.RowsExamined > maxScan {
			return nil, ErrScanLimitExceeded
		}
		clear(scratch.Tuple)
		if proj != nil && len(h.doc) > 0 {
			if _, err := proj.Extract(h.doc, scratch.Projected[:len(cp.projectedFields)]); err != nil {
				return nil, err
			}
			for pi := range cp.projectedFields {
				if scratch.Projected[pi].Kind == collections.ProjectedScalarOther {
					v, err := extractStructuredFieldValue(docFmt, h.doc, cp.projectedFields[pi], mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
					if err != nil {
						return nil, err
					}
					scratch.Tuple[pi] = v
				} else {
					scratch.Tuple[pi] = ValueFromProjectedScalar(scratch.Projected[pi])
					if cp.opts.NullSemantics == NullSemanticsMongo && scratch.Tuple[pi].Kind == KindMissing && cp.projectedFields[pi] == "_id" && len(h.id) > 0 {
						scratch.Tuple[pi] = StringBytesValue(h.id)
					}
				}
			}
		}
		meta := cp.makeRowMeta(h.id, h.score, h.hasScore, h.doc, mat)
		if cp.rlsReadCheck != nil {
			allowed, err := cp.checkRLSRow(h.doc, docFmt, mat)
			if err != nil {
				return nil, err
			}
			if !allowed {
				scratch.RowArena.Reset()
				continue
			}
		}
		if cp.filterExpr != nil {
			ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
			if err != nil {
				return nil, err
			}
			if !ok {
				scratch.RowArena.Reset()
				continue
			}
		}
		if cp.plan.Unnest != nil {
			for k, pp := range cp.preProject {
				savedPreProject[k] = scratch.Tuple[pp.slotIdx]
			}
			err := streamUnnestDocument(docFmt, h.doc, unnestParts, cp.plan.Unnest.PreserveEmpty, cp.opts.NullSemantics == NullSemanticsMongo, mat, scratch, func(elem Value, idx int64) error {
				for k, pp := range cp.preProject {
					scratch.Tuple[pp.slotIdx] = savedPreProject[k]
				}
				scratch.Tuple[cp.unnestAliasIdx] = elem
				if cp.unnestIndexIdx >= 0 {
					if idx < 0 {
						scratch.Tuple[cp.unnestIndexIdx] = NullValue()
					} else {
						scratch.Tuple[cp.unnestIndexIdx] = Int64Value(idx)
					}
				}
				return stageHitRow(h, meta)
			})
			if err != nil {
				return nil, err
			}
		} else {
			if err := stageHitRow(h, meta); err != nil {
				return nil, err
			}
		}
		scratch.RowArena.Reset()
	}
	if stagedMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = stagedMem
	}
	return cp.finishStagedPipeline(ctx, staged, stats)
}

// --- Route 4: Late-Materialized Top-N ---

type queryTopKEntry struct {
	id       []byte
	keys     []Value
	memBytes int64
}

type queryTopKHeap struct {
	orderBy   []compiledOrderBy
	semantics NullSemantics
	limit     int
	maxMem    int64
	sharedMem *atomic.Int64
	entries   []queryTopKEntry
}

func newQueryTopKHeap(orderBy []compiledOrderBy, semantics NullSemantics, limit int, maxMem int64, sharedMem *atomic.Int64) *queryTopKHeap {
	initCap := limit
	if initCap > 1024 {
		initCap = 1024
	}
	return &queryTopKHeap{
		orderBy:   orderBy,
		semantics: semantics,
		limit:     limit,
		maxMem:    maxMem,
		sharedMem: sharedMem,
		entries:   make([]queryTopKEntry, 0, initCap),
	}
}

func topKEntryApproxBytes(id []byte, keys []Value) int64 {
	b := int64(len(id)) + int64(len(keys))*valueElemSize + 32
	for i := range keys {
		b += ValueApproxBytes(keys[i])
	}
	return b
}

func compareQueryTopK(aKeys []Value, aID []byte, bKeys []Value, bID []byte, orderBy []compiledOrderBy, semantics NullSemantics) int {
	for i, ob := range orderBy {
		if c := CompareForSort(aKeys[i], bKeys[i], semantics, ob.desc, ob.nullsLast); c != 0 {
			return c
		}
	}
	return bytes.Compare(aID, bID)
}

func (e *queryTopKEntry) assignFrom(id []byte, keys []Value) {
	if cap(e.id) > len(id)*2 && cap(e.id) > 64 {
		e.id = bytes.Clone(id)
	} else {
		e.id = append(e.id[:0], id...)
	}
	if cap(e.keys) < len(keys) {
		e.keys = make([]Value, len(keys))
	} else {
		e.keys = e.keys[:len(keys)]
	}
	for i := range keys {
		e.keys[i] = CloneValueOwned(keys[i])
	}
}

func (h *queryTopKHeap) consider(id []byte, keys []Value) error {
	if h.limit <= 0 {
		return nil
	}
	if len(h.entries) < h.limit {
		newBytes := topKEntryApproxBytes(id, keys)
		if h.sharedMem != nil {
			used := h.sharedMem.Add(newBytes)
			if h.maxMem > 0 && used > h.maxMem {
				h.sharedMem.Add(-newBytes)
				return ErrMemoryLimitExceeded
			}
		}
		var e queryTopKEntry
		e.assignFrom(id, keys)
		e.memBytes = newBytes
		h.entries = append(h.entries, e)
		h.siftUp(len(h.entries) - 1)
		return nil
	}
	// Zero-alloc reject when candidate is worse than or equal to worst admitted entry.
	if compareQueryTopK(keys, id, h.entries[0].keys, h.entries[0].id, h.orderBy, h.semantics) >= 0 {
		return nil
	}
	newBytes := topKEntryApproxBytes(id, keys)
	oldBytes := h.entries[0].memBytes
	// Charge retained capacity if assignFrom will reuse a larger backing slice.
	if cap(h.entries[0].id) >= len(id) && !(cap(h.entries[0].id) > len(id)*2 && cap(h.entries[0].id) > 64) {
		newBytes += int64(cap(h.entries[0].id) - len(id))
	}
	delta := newBytes - oldBytes
	if h.sharedMem != nil && delta > 0 {
		used := h.sharedMem.Add(delta)
		if h.maxMem > 0 && used > h.maxMem {
			h.sharedMem.Add(-delta)
			return ErrMemoryLimitExceeded
		}
	}
	h.entries[0].assignFrom(id, keys)
	h.entries[0].memBytes = newBytes
	if h.sharedMem != nil && delta < 0 {
		h.sharedMem.Add(delta)
	}
	h.siftDown(0)
	return nil
}

func (h *queryTopKHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		if compareQueryTopK(h.entries[parent].keys, h.entries[parent].id, h.entries[idx].keys, h.entries[idx].id, h.orderBy, h.semantics) >= 0 {
			break
		}
		h.entries[parent], h.entries[idx] = h.entries[idx], h.entries[parent]
		idx = parent
	}
}

func (h *queryTopKHeap) siftDown(idx int) {
	n := len(h.entries)
	for {
		left := 2*idx + 1
		if left >= n {
			break
		}
		best := left
		right := left + 1
		if right < n && compareQueryTopK(h.entries[right].keys, h.entries[right].id, h.entries[left].keys, h.entries[left].id, h.orderBy, h.semantics) > 0 {
			best = right
		}
		if compareQueryTopK(h.entries[idx].keys, h.entries[idx].id, h.entries[best].keys, h.entries[best].id, h.orderBy, h.semantics) >= 0 {
			break
		}
		h.entries[idx], h.entries[best] = h.entries[best], h.entries[idx]
		idx = best
	}
}

func (h *queryTopKHeap) sortedEntries() []queryTopKEntry {
	out := h.entries
	sort.Slice(out, func(i, j int) bool {
		return compareQueryTopK(out[i].keys, out[i].id, out[j].keys, out[j].id, h.orderBy, h.semantics) < 0
	})
	return out
}

func (cp *CompiledPlan) execLateMaterializedTopN(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	topKLimit := cp.plan.Offset + cp.plan.Limit
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	workers := cp.opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers < 1 {
		workers = 1
	}

	var winners []queryTopKEntry

	if len(cp.indexPreds) > 0 {
		// Phase 1a: Indexed candidate scan projecting ONLY Filter + OrderBy fields.
		res, err := cp.col.QueryRowsWithIndexes(ctx, collections.IndexedRowQueryRequest{
			Predicates:    cp.indexPreds,
			Combinator:    cp.indexCombinator,
			ProjectFields: cp.lateMatScanFields,
		})
		if err != nil {
			return nil, err
		}
		stats.IndexCandidates = res.Diagnostics.IndexCandidates
		stats.RowsExamined = res.Diagnostics.RowsFetched
		stats.PrimaryDocsRead = res.Diagnostics.RowsFetched

		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		scratch.EnsureTuple(len(cp.lateMatScanFields))

		var mat *collections.StoredDocumentJSONMaterializer
		defer func() {
			if mat != nil {
				_ = mat.Close()
			}
		}()

		var heapMem atomic.Int64
		heap := newQueryTopKHeap(cp.lateMatOrderBy, cp.opts.NullSemantics, topKLimit, maxMem, &heapMem)
		keyBuf := make([]Value, len(cp.lateMatOrderBy))
		for i, r := range res.Rows {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			clear(scratch.Tuple)
			var docLoaded, docFound bool
			var rowFmt collections.DocumentFormat
			for pi := 0; pi < len(r.Values) && pi < len(cp.lateMatScanFields); pi++ {
				if r.Values[pi].Kind == collections.ProjectedScalarOther {
					if !docLoaded {
						var gErr error
						scratch.DocBuf, rowFmt, docFound, gErr = cp.col.GetIntoWithFormatContext(ctx, r.ID, scratch.DocBuf[:0])
						if gErr != nil {
							return nil, gErr
						}
						stats.PrimaryDocsRead++
						docLoaded = true
					}
					if docFound && len(scratch.DocBuf) > 0 {
						if rowFmt == collections.DocumentFormatTemplateV1 && mat == nil {
							var mErr error
							mat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
							if mErr != nil {
								return nil, mErr
							}
						}
						v, sErr := extractStructuredFieldValue(rowFmt, scratch.DocBuf, cp.lateMatScanFields[pi], mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
						if sErr != nil {
							return nil, sErr
						}
						scratch.Tuple[pi] = v
						continue
					}
				}
				scratch.Tuple[pi] = ValueFromProjectedScalar(r.Values[pi])
			}
			meta := RowMeta{ID: r.ID}
			if cp.indexResidual && cp.lateMatFilter != nil {
				ok, err := cp.lateMatFilter.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			for oi, ob := range cp.lateMatOrderBy {
				v, err := ob.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				keyBuf[oi] = v
			}
			if err := heap.consider(r.ID, keyBuf); err != nil {
				return nil, err
			}
			scratch.RowArena.Reset()
		}
		if used := heapMem.Load(); used > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = used
		}
		winners = heap.sortedEntries()
	} else {
		usedColumnarPhase1 := false
		if len(cp.lateMatColumnarCols) > 0 {
			colWinners, used, err := cp.execLateMaterializedTopNColumnar(ctx, stats, topKLimit, maxMem, workers)
			if err != nil {
				return nil, err
			}
			if used {
				winners = colWinners
				usedColumnarPhase1 = true
			}
		}
		if !usedColumnarPhase1 {
			// Phase 1b: Parallel borrowed scan projecting ONLY Filter + OrderBy fields.
			var baseProj *collections.RowFieldProjector
			if len(cp.lateMatScanFields) > 0 {
				var err error
				baseProj, err = cp.col.NewRowFieldProjector(cp.lateMatScanFields, collections.RowFieldProjectorOptions{})
				if err != nil {
					return nil, err
				}
				defer baseProj.Close()
			}
			docFmt := cp.col.StorageLayoutSummary().DocumentFormat
			var (
				scanCount   atomic.Int64
				heapMem     atomic.Int64
				mu          sync.Mutex
				workerHeaps = make([]*queryTopKHeap, workers)
			)
			err := cp.col.ScanBorrowedDocumentsParallel(ctx, collections.ParallelRowScanOptions{Workers: workers}, func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) error {
				var proj *collections.RowFieldProjector
				if baseProj != nil {
					var pErr error
					proj, pErr = baseProj.Clone()
					if pErr != nil {
						return pErr
					}
					defer proj.Close()
				}
				var mat *collections.StoredDocumentJSONMaterializer
				if docFmt == collections.DocumentFormatTemplateV1 {
					var mErr error
					mat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
					if mErr != nil {
						return mErr
					}
				}
				defer func() {
					if mat != nil {
						_ = mat.Close()
					}
				}()
				scratch := AcquireExecutorScratch(maxMem)
				defer scratch.Release()
				scratch.EnsureTuple(len(cp.lateMatScanFields))

				localHeap := newQueryTopKHeap(cp.lateMatOrderBy, cp.opts.NullSemantics, topKLimit, maxMem, &heapMem)
				keyBuf := make([]Value, len(cp.lateMatOrderBy))
				var localScanned int64

				for {
					if localScanned&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					rec, ok, err := next()
					if err != nil {
						return err
					}
					if !ok {
						break
					}
					localScanned++
					if cp.opts.MaxScanDocs > 0 && scanCount.Add(1) > cp.opts.MaxScanDocs {
						return ErrScanLimitExceeded
					}
					clear(scratch.Tuple)
					if proj != nil {
						if _, err := proj.Extract(rec.Document, scratch.Projected[:len(cp.lateMatScanFields)]); err != nil {
							return err
						}
						for pi := range cp.lateMatScanFields {
							if scratch.Projected[pi].Kind == collections.ProjectedScalarOther {
								if docFmt == collections.DocumentFormatTemplateV1 && mat == nil {
									var mErr error
									mat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
									if mErr != nil {
										return mErr
									}
								}
								v, sErr := extractStructuredFieldValue(docFmt, rec.Document, cp.lateMatScanFields[pi], mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
								if sErr != nil {
									return sErr
								}
								scratch.Tuple[pi] = v
							} else {
								scratch.Tuple[pi] = ValueFromProjectedScalar(scratch.Projected[pi])
								if cp.opts.NullSemantics == NullSemanticsMongo && scratch.Tuple[pi].Kind == KindMissing && cp.lateMatScanFields[pi] == "_id" && len(rec.ID) > 0 {
									scratch.Tuple[pi] = StringBytesValue(rec.ID)
								}
							}
						}
					}
					meta := cp.makeRowMeta(rec.ID, 0, false, rec.Document, mat)
					if cp.lateMatFilter != nil {
						ok, err := cp.lateMatFilter.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
						if err != nil {
							return err
						}
						if !ok {
							scratch.RowArena.Reset()
							continue
						}
					}
					for oi, ob := range cp.lateMatOrderBy {
						v, err := ob.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
						if err != nil {
							return err
						}
						keyBuf[oi] = v
					}
					if err := localHeap.consider(rec.ID, keyBuf); err != nil {
						return err
					}
					scratch.RowArena.Reset()
				}
				if cp.opts.MaxScanDocs <= 0 {
					scanCount.Add(localScanned)
				}
				mu.Lock()
				if workerID >= 0 && workerID < len(workerHeaps) {
					workerHeaps[workerID] = localHeap
				} else {
					workerHeaps = append(workerHeaps, localHeap)
				}
				mu.Unlock()
				return nil
			})
			if err != nil {
				return nil, err
			}
			stats.RowsExamined = scanCount.Load()
			stats.PrimaryDocsRead = stats.RowsExamined

			if used := heapMem.Load(); used > stats.MemoryBytesUsed {
				stats.MemoryBytesUsed = used
			}
			var mergeMem atomic.Int64
			merged := newQueryTopKHeap(cp.lateMatOrderBy, cp.opts.NullSemantics, topKLimit, maxMem, &mergeMem)
			for _, wh := range workerHeaps {
				if wh == nil {
					continue
				}
				for i := range wh.entries {
					if err := merged.consider(wh.entries[i].id, wh.entries[i].keys); err != nil {
						return nil, err
					}
				}
			}
			if used := mergeMem.Load(); used > stats.MemoryBytesUsed {
				stats.MemoryBytesUsed = used
			}
			winners = merged.sortedEntries()
		}
	}

	if cp.plan.Offset >= len(winners) {
		return nil, nil
	}
	winners = winners[cp.plan.Offset:]
	if cp.plan.Limit > 0 && len(winners) > cp.plan.Limit {
		winners = winners[:cp.plan.Limit]
	}
	if len(winners) == 0 {
		return nil, nil
	}

	// Retain only winner doc IDs and release Phase-1 sort keys before Phase-2 materialization.
	winnerIDs := make([][]byte, len(winners))
	var outMem int64
	for i, w := range winners {
		winnerIDs[i] = bytes.Clone(w.id)
		outMem += int64(len(winnerIDs[i])) + 24
	}
	winners = nil
	if maxMem > 0 && outMem > maxMem {
		return nil, ErrMemoryLimitExceeded
	}

	// Phase 2: Materialize ONLY the <= Limit winning documents.
	var outProj *collections.RowFieldProjector
	if len(cp.projectedFields) > 0 {
		var err error
		outProj, err = cp.col.NewRowFieldProjector(cp.projectedFields, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer outProj.Close()
	}
	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()
	scratch.EnsureTuple(cp.totalRowSlots)

	var mat *collections.StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()

	if cp.col.StorageLayoutSummary().DocumentFormat == collections.DocumentFormatTemplateV1 && mat == nil {
		var mErr error
		mat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
		if mErr != nil {
			return nil, mErr
		}
	}
	rows := make([]Row, 0, len(winnerIDs))
	for _, wid := range winnerIDs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var found bool
		var rowFmt collections.DocumentFormat
		var err error
		scratch.DocBuf, rowFmt, found, err = cp.col.GetIntoWithFormatContext(ctx, wid, scratch.DocBuf[:0])
		if err != nil {
			return nil, err
		}
		stats.PrimaryDocsRead++
		if !found {
			continue
		}
		stats.FullDocsMaterialized++
		clear(scratch.Tuple)
		if outProj != nil && len(scratch.DocBuf) > 0 {
			if _, err := outProj.Extract(scratch.DocBuf, scratch.Projected[:len(cp.projectedFields)]); err != nil {
				return nil, err
			}
			for pi := range cp.projectedFields {
				if scratch.Projected[pi].Kind == collections.ProjectedScalarOther {
					if rowFmt == collections.DocumentFormatTemplateV1 && mat == nil {
						mat, err = cp.col.NewStoredDocumentJSONMaterializer()
						if err != nil {
							return nil, err
						}
					}
					v, err := extractStructuredFieldValue(rowFmt, scratch.DocBuf, cp.projectedFields[pi], mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
					if err != nil {
						return nil, err
					}
					scratch.Tuple[pi] = v
				} else {
					scratch.Tuple[pi] = ValueFromProjectedScalar(scratch.Projected[pi])
					if cp.opts.NullSemantics == NullSemanticsMongo && scratch.Tuple[pi].Kind == KindMissing && cp.projectedFields[pi] == "_id" && len(wid) > 0 {
						scratch.Tuple[pi] = StringBytesValue(wid)
					}
				}
			}
		}
		meta := cp.makeRowMeta(wid, 0, false, scratch.DocBuf, mat)
		var outVals []Value
		var rowBytes int64 = int64(len(wid))
		var docCopy []byte
		if cp.needsFullDoc && len(scratch.DocBuf) > 0 {
			docCopy = bytes.Clone(scratch.DocBuf)
			rowBytes += int64(len(docCopy))
		}
		if len(cp.postProject) > 0 {
			outVals = make([]Value, len(cp.postProject))
			rowBytes += int64(len(outVals)) * valueElemSize
			for pi, pp := range cp.postProject {
				v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				outVals[pi] = CloneValueOwned(v)
				rowBytes += ValueApproxBytes(outVals[pi])
			}
		} else {
			outVals = make([]Value, len(cp.projectedFields))
			rowBytes += int64(len(outVals)) * valueElemSize
			for pi := range cp.projectedFields {
				outVals[pi] = CloneValueOwned(scratch.Tuple[pi])
				rowBytes += ValueApproxBytes(outVals[pi])
			}
		}
		outMem += rowBytes
		if maxMem > 0 && outMem > maxMem {
			return nil, ErrMemoryLimitExceeded
		}
		rows = append(rows, Row{
			ID:       bytes.Clone(wid),
			Columns:  cp.outputCols,
			Values:   outVals,
			Document: docCopy,
		})
		scratch.RowArena.Reset()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if outMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = outMem
	}
	return rows, nil
}

// --- Route 5b: Primary Key (_id) Bounded Range Scan ---

func (cp *CompiledPlan) execPrimaryKeyRange(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	return cp.execPrimaryKeyRangeCore(ctx, stats, nil)
}

func (cp *CompiledPlan) execPrimaryKeyRangeCore(ctx context.Context, stats *ExecutionStats, emit func(vals []Value) error) ([]Row, error) {
	spec := cp.pkRange
	if spec == nil {
		return cp.execParallelProjectedScan(ctx, stats)
	}
	if spec.empty {
		if cp.hasGroupBy {
			if len(cp.groupKeys) == 0 {
				maxMem := cp.opts.effectiveMaxMemoryBytes()
				scratch := AcquireExecutorScratch(maxMem)
				defer scratch.Release()
				tbl, err := newArenaGroupTable(0, cp.groupAggs, cp.opts.NullSemantics, &scratch.Bytes, &scratch.Values, maxMem, nil)
				if err != nil {
					return nil, err
				}
				tbl.exactIntSumString = cp.opts.ExactIntSumString
				return cp.finalizeGroupedTuples(ctx, tbl.Finalize(), stats)
			}
			return nil, nil
		}
		return nil, nil
	}

	maxMem := cp.opts.effectiveMaxMemoryBytes()
	maxScan := cp.opts.MaxScanDocs
	docFmt := cp.col.StorageLayoutSummary().DocumentFormat

	var proj *collections.RowFieldProjector
	if len(cp.projectedFields) > 0 {
		var err error
		proj, err = cp.col.NewRowFieldProjector(cp.projectedFields, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer proj.Close()
	}
	var mat *collections.StoredDocumentJSONMaterializer
	ensureMat := func() (*collections.StoredDocumentJSONMaterializer, error) {
		if mat != nil || docFmt != collections.DocumentFormatTemplateV1 {
			return mat, nil
		}
		var err error
		mat, err = cp.col.NewStoredDocumentJSONMaterializer()
		return mat, err
	}
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	if docFmt == collections.DocumentFormatTemplateV1 && (cp.needsFullDoc || cp.scanNeedsRawDoc || cp.rlsReadCheck != nil) {
		if _, err := ensureMat(); err != nil {
			return nil, err
		}
	}

	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()
	scratch.EnsureTuple(cp.totalRowSlots)

	projectRecord := func(rec collections.BorrowedDocumentRecord) error {
		clear(scratch.Tuple)
		if proj == nil {
			return nil
		}
		if _, err := proj.Extract(rec.Document, scratch.Projected[:len(cp.projectedFields)]); err != nil {
			return err
		}
		for pi := range cp.projectedFields {
			ps := &scratch.Projected[pi]
			if ps.Kind == collections.ProjectedScalarOther {
				m, err := ensureMat()
				if err != nil {
					return err
				}
				v, err := extractStructuredFieldValue(docFmt, rec.Document, cp.projectedFields[pi], m, scratch, false)
				if err != nil {
					return err
				}
				scratch.Tuple[pi] = v
			} else {
				valueFromProjectedScalarInto(&scratch.Tuple[pi], ps)
			}
		}
		return nil
	}

	scanOpts := collections.PrimaryKeyRangeScanOptions{
		Start:          spec.start,
		HasStart:       spec.hasStart,
		StartInclusive: spec.startInclusive,
		End:            spec.end,
		HasEnd:         spec.hasEnd,
		EndInclusive:   spec.endInclusive,
		Reverse:        spec.reverse,
	}

	// Fast direct GroupBy path when no Lookup.
	if cp.hasGroupBy && cp.plan.Lookup == nil {
		tbl, err := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, &scratch.Bytes, &scratch.Values, maxMem, nil)
		if err != nil {
			return nil, err
		}
		tbl.exactIntSumString = cp.opts.ExactIntSumString
		if cap(scratch.GroupKeys) < len(cp.groupKeys) {
			scratch.GroupKeys = make([]Value, len(cp.groupKeys))
		} else {
			scratch.GroupKeys = scratch.GroupKeys[:len(cp.groupKeys)]
		}
		var scanned int64
		_, err = cp.col.ScanBorrowedDocumentsRangeFuncContext(ctx, scanOpts, math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
			if scanned&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			scanned++
			if maxScan > 0 && scanned > maxScan {
				return false, ErrScanLimitExceeded
			}
			stats.RowsExamined++
			stats.PrimaryDocsRead++
			if err := projectRecord(rec); err != nil {
				return false, err
			}
			meta := cp.makeRowMeta(rec.ID, 0, false, rec.Document, mat)
			if cp.rlsReadCheck != nil {
				allowed, err := cp.checkRLSRow(rec.Document, docFmt, mat)
				if err != nil {
					return false, err
				}
				if !allowed {
					scratch.RowArena.Reset()
					return true, nil
				}
			}
			if spec.residualFilter && cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return false, err
				}
				if !ok {
					scratch.RowArena.Reset()
					return true, nil
				}
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return false, err
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			if err := tbl.UpdateRow(scratch.Tuple, meta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena); err != nil {
				return false, err
			}
			scratch.RowArena.Reset()
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		stats.GroupsCreated = int64(len(tbl.entries))
		stats.MemoryBytesUsed = tbl.memoryUsed()
		return cp.finalizeGroupedTuples(ctx, tbl.Finalize(), stats)
	}

	// Non-GroupBy (or Lookup) path.
	directOrder := spec.orderSatisfied && !cp.hasGroupBy && cp.plan.Lookup == nil && !cp.plan.Distinct
	canEarlyStop := directOrder && cp.plan.Limit > 0
	offsetRemaining := 0
	limitTarget := 0
	if directOrder {
		offsetRemaining = cp.plan.Offset
		limitTarget = cp.plan.Limit
	}
	initCap := 64
	if canEarlyStop && limitTarget < initCap {
		initCap = limitTarget
	}

	// Direct-emit low-allocation streaming fast path: when output order is
	// already satisfied by the primary B+Tree scan and no Lookup/Distinct/GroupBy
	// post-stage is needed, project directly into slab-backed Rows in one pass
	// without allocating intermediate stagedRow slices or double-cloning values.
	if directOrder {
		numOutCols := len(cp.postProject)
		usePostProject := numOutCols > 0
		if !usePostProject {
			numOutCols = len(cp.outputCols)
		}

		// Pre-resolve direct slot-only projections so common SELECT col1, col2...
		// queries avoid CompiledExpr.Eval dispatch per column per row.
		var stackDirectSlots [16]int
		var directSlots []int
		allDirectSlots := true
		if numOutCols <= len(stackDirectSlots) {
			directSlots = stackDirectSlots[:numOutCols]
		} else {
			directSlots = make([]int, numOutCols)
		}
		if usePostProject {
			for pi, pp := range cp.postProject {
				ce := pp.expr
				if ce != nil && ce.kind == ExprFieldRef && ce.slotIdx >= 0 && len(ce.subPath) == 0 {
					directSlots[pi] = ce.slotIdx
				} else {
					allDirectSlots = false
					break
				}
			}
		} else {
			for ci, colName := range cp.outputCols {
				if idx, ok := cp.slotIndex[colName]; ok && idx < cp.totalRowSlots {
					directSlots[ci] = idx
				} else {
					directSlots[ci] = -1
				}
			}
		}

		if emit != nil {
			hasRLS := cp.rlsReadCheck != nil
			hasResidual := spec.residualFilter && cp.filterExpr != nil
			hasPreProject := len(cp.preProject) > 0
			needMeta := hasRLS || hasResidual || hasPreProject || !allDirectSlots

			// Ultra-fast direct-slot streaming path: no RLS, no residual filter,
			// no pre/post expressions — project directly from RowFieldProjector
			// into reusedVals in a single pass, skipping scratch.Tuple clear/copy,
			// RowMeta construction, and RowArena resets.
			if allDirectSlots && !needMeta && proj != nil && len(cp.projectedFields) > 0 {
				var reusedVals []Value
				if len(scratch.Tuple) >= numOutCols {
					reusedVals = scratch.Tuple[:numOutCols]
				} else {
					reusedVals = make([]Value, numOutCols)
				}
				clear(reusedVals)
				defer clear(reusedVals)

				identitySlots := len(cp.projectedFields) == numOutCols
				if identitySlots {
					for ci := 0; ci < numOutCols; ci++ {
						if directSlots[ci] != ci {
							identitySlots = false
							break
						}
					}
				}
				projected := scratch.Projected[:len(cp.projectedFields)]
				var emitted int
				var scanned int64
				usedArena := false
				_, err := cp.col.ScanBorrowedDocumentsRangeFuncContext(ctx, scanOpts, math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
					if scanned&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return false, err
						}
					}
					scanned++
					if maxScan > 0 && scanned > maxScan {
						return false, ErrScanLimitExceeded
					}
					stats.RowsExamined++
					stats.PrimaryDocsRead++
					if offsetRemaining > 0 {
						offsetRemaining--
						return true, nil
					}
					if _, err := proj.Extract(rec.Document, projected); err != nil {
						return false, err
					}
					if identitySlots {
						for ci := 0; ci < numOutCols; ci++ {
							ps := &projected[ci]
							if ps.Kind == collections.ProjectedScalarOther {
								m, err := ensureMat()
								if err != nil {
									return false, err
								}
								v, err := extractStructuredFieldValue(docFmt, rec.Document, cp.projectedFields[ci], m, scratch, false)
								if err != nil {
									return false, err
								}
								reusedVals[ci] = v
								usedArena = true
							} else {
								valueFromProjectedScalarInto(&reusedVals[ci], ps)
							}
						}
					} else {
						for ci := 0; ci < numOutCols; ci++ {
							slot := directSlots[ci]
							if slot < 0 {
								reusedVals[ci] = Value{}
								continue
							}
							ps := &projected[slot]
							if ps.Kind == collections.ProjectedScalarOther {
								m, err := ensureMat()
								if err != nil {
									return false, err
								}
								v, err := extractStructuredFieldValue(docFmt, rec.Document, cp.projectedFields[slot], m, scratch, false)
								if err != nil {
									return false, err
								}
								reusedVals[ci] = v
								usedArena = true
							} else {
								valueFromProjectedScalarInto(&reusedVals[ci], ps)
							}
						}
					}
					if err := emit(reusedVals); err != nil {
						return false, err
					}
					if usedArena {
						scratch.RowArena.Reset()
						usedArena = false
					}
					emitted++
					if canEarlyStop && emitted >= limitTarget {
						return false, nil
					}
					return true, nil
				})
				return nil, err
			}

			reusedVals := make([]Value, numOutCols)
			var emitted int
			var scanned int64
			_, err := cp.col.ScanBorrowedDocumentsRangeFuncContext(ctx, scanOpts, math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
				if scanned&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return false, err
					}
				}
				scanned++
				if maxScan > 0 && scanned > maxScan {
					return false, ErrScanLimitExceeded
				}
				stats.RowsExamined++
				stats.PrimaryDocsRead++
				if err := projectRecord(rec); err != nil {
					return false, err
				}
				var meta RowMeta
				if needMeta {
					meta = cp.makeRowMeta(rec.ID, 0, false, rec.Document, mat)
				}
				if hasRLS {
					allowed, err := cp.checkRLSRow(rec.Document, docFmt, mat)
					if err != nil {
						return false, err
					}
					if !allowed {
						scratch.RowArena.Reset()
						return true, nil
					}
				}
				if hasResidual {
					ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return false, err
					}
					if !ok {
						scratch.RowArena.Reset()
						return true, nil
					}
				}
				if offsetRemaining > 0 {
					offsetRemaining--
					scratch.RowArena.Reset()
					return true, nil
				}
				for _, pp := range cp.preProject {
					v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return false, err
					}
					scratch.Tuple[pp.slotIdx] = v
				}
				if allDirectSlots {
					for ci := 0; ci < numOutCols; ci++ {
						slot := directSlots[ci]
						if slot >= 0 {
							reusedVals[ci] = scratch.Tuple[slot]
						} else {
							reusedVals[ci] = Value{}
						}
					}
				} else {
					for pi, pp := range cp.postProject {
						v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
						if err != nil {
							return false, err
						}
						reusedVals[pi] = v
					}
				}
				if err := emit(reusedVals); err != nil {
					return false, err
				}
				emitted++
				scratch.RowArena.Reset()
				if canEarlyStop && emitted >= limitTarget {
					return false, nil
				}
				return true, nil
			})
			return nil, err
		}

		const (
			valSlabRows   = 64
			byteSlabChunk = 16 << 10
		)
		slabChunkRows := valSlabRows
		if canEarlyStop && limitTarget > 0 && limitTarget < slabChunkRows {
			slabChunkRows = limitTarget
		}
		var (
			valSlab    []Value
			valSlabPos int
			byteSlab   []byte
		)
		allocValues := func() []Value {
			if numOutCols == 0 {
				return nil
			}
			if valSlabPos+numOutCols > len(valSlab) {
				valSlab = make([]Value, slabChunkRows*numOutCols)
				valSlabPos = 0
			}
			out := valSlab[valSlabPos : valSlabPos+numOutCols : valSlabPos+numOutCols]
			valSlabPos += numOutCols
			return out
		}
		allocBytes := func(src []byte) []byte {
			n := len(src)
			if n == 0 {
				return nil
			}
			if n > cap(byteSlab)-len(byteSlab) {
				sz := byteSlabChunk
				if n > sz {
					sz = n
				}
				byteSlab = make([]byte, 0, sz)
			}
			start := len(byteSlab)
			byteSlab = append(byteSlab, src...)
			return byteSlab[start : start+n : start+n]
		}
		cloneValueIntoSlab := func(v Value) Value {
			switch v.Kind {
			case KindString, KindBytes, KindObjectID:
				if len(v.Bytes) == 0 {
					return Value{Kind: v.Kind, I64: v.I64}
				}
				return Value{Kind: v.Kind, I64: v.I64, Bytes: allocBytes(v.Bytes)}
			case KindArray, KindObject:
				return CloneValueOwned(v)
			default:
				return v
			}
		}

		rows := make([]Row, 0, initCap)
		var outMem int64
		var scanned int64

		_, err := cp.col.ScanBorrowedDocumentsRangeFuncContext(ctx, scanOpts, math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
			if scanned&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			scanned++
			if maxScan > 0 && scanned > maxScan {
				return false, ErrScanLimitExceeded
			}
			stats.RowsExamined++
			stats.PrimaryDocsRead++
			if err := projectRecord(rec); err != nil {
				return false, err
			}
			var meta RowMeta
			needMeta := cp.rlsReadCheck != nil || (spec.residualFilter && cp.filterExpr != nil) || len(cp.preProject) > 0 || !allDirectSlots
			if needMeta {
				meta = cp.makeRowMeta(rec.ID, 0, false, rec.Document, mat)
			}
			if cp.rlsReadCheck != nil {
				allowed, err := cp.checkRLSRow(rec.Document, docFmt, mat)
				if err != nil {
					return false, err
				}
				if !allowed {
					scratch.RowArena.Reset()
					return true, nil
				}
			}
			if spec.residualFilter && cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return false, err
				}
				if !ok {
					scratch.RowArena.Reset()
					return true, nil
				}
			}
			if offsetRemaining > 0 {
				offsetRemaining--
				scratch.RowArena.Reset()
				return true, nil
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return false, err
				}
				scratch.Tuple[pp.slotIdx] = v
			}

			vals := allocValues()
			rowBytes := int64(len(rec.ID)) + int64(numOutCols)*valueElemSize
			if allDirectSlots {
				for ci := 0; ci < numOutCols; ci++ {
					slot := directSlots[ci]
					if slot >= 0 {
						vals[ci] = cloneValueIntoSlab(scratch.Tuple[slot])
						rowBytes += ValueApproxBytes(vals[ci])
					}
				}
			} else {
				for pi, pp := range cp.postProject {
					v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return false, err
					}
					vals[pi] = cloneValueIntoSlab(v)
					rowBytes += ValueApproxBytes(vals[pi])
				}
			}
			var docCopy []byte
			if cp.needsFullDoc && len(rec.Document) > 0 {
				docCopy = allocBytes(rec.Document)
				rowBytes += int64(len(docCopy))
			}
			outMem += rowBytes
			if maxMem > 0 && outMem > maxMem {
				return false, ErrMemoryLimitExceeded
			}
			var rowID []byte
			if !cp.opts.OmitRowID {
				rowID = allocBytes(rec.ID)
			}
			rows = append(rows, Row{
				ID:       rowID,
				Columns:  cp.outputCols,
				Values:   vals,
				Document: docCopy,
			})
			scratch.RowArena.Reset()
			if canEarlyStop && len(rows) >= limitTarget {
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if outMem > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = outMem
		}
		return rows, nil
	}

	staged := make([]stagedRow, 0, initCap)
	var stagedMem int64
	var scanned int64

	_, err := cp.col.ScanBorrowedDocumentsRangeFuncContext(ctx, scanOpts, math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
		if scanned&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		scanned++
		if maxScan > 0 && scanned > maxScan {
			return false, ErrScanLimitExceeded
		}
		stats.RowsExamined++
		stats.PrimaryDocsRead++
		if err := projectRecord(rec); err != nil {
			return false, err
		}
		meta := cp.makeRowMeta(rec.ID, 0, false, rec.Document, mat)
		if cp.rlsReadCheck != nil {
			allowed, err := cp.checkRLSRow(rec.Document, docFmt, mat)
			if err != nil {
				return false, err
			}
			if !allowed {
				scratch.RowArena.Reset()
				return true, nil
			}
		}
		if spec.residualFilter && cp.filterExpr != nil {
			ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
			if err != nil {
				return false, err
			}
			if !ok {
				scratch.RowArena.Reset()
				return true, nil
			}
		}
		if directOrder && offsetRemaining > 0 {
			offsetRemaining--
			scratch.RowArena.Reset()
			return true, nil
		}
		for _, pp := range cp.preProject {
			v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
			if err != nil {
				return false, err
			}
			scratch.Tuple[pp.slotIdx] = v
		}
		tup := make([]Value, cp.totalRowSlots)
		var rowBytes int64 = int64(len(rec.ID)) + int64(cp.totalRowSlots)*valueElemSize
		for ti := range tup {
			tup[ti] = CloneValueOwned(scratch.Tuple[ti])
			rowBytes += ValueApproxBytes(tup[ti])
		}
		var docCopy []byte
		if cp.needsFullDoc && len(rec.Document) > 0 {
			docCopy = bytes.Clone(rec.Document)
			rowBytes += int64(len(docCopy))
		}
		stagedMem += rowBytes
		if maxMem > 0 && stagedMem > maxMem {
			return false, ErrMemoryLimitExceeded
		}
		staged = append(staged, stagedRow{
			id:    bytes.Clone(rec.ID),
			tuple: tup,
			doc:   docCopy,
		})
		scratch.RowArena.Reset()
		if canEarlyStop && len(staged) >= limitTarget {
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if stagedMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = stagedMem
	}
	if directOrder {
		return cp.finalizeStagedRowsSkipOrder(ctx, staged, false, true, stats)
	}
	return cp.finishStagedPipeline(ctx, staged, stats)
}

// --- Route 5: Indexed Row Scan ---

// orderByMatchesPrimaryKeyAsc reports whether cp.orderBy is either empty
// or a single ascending sort on the resolved physical _id (outside
// NullSemanticsMongo) or the collection's declared RowSchema PrimaryKey column
// (when OrderedPrimaryKeyIDs is true and unshadowed by PreProject/PostProject
// aliases). Because QueryRowsWithIndexes returns rows ordered by ascending _id
// bytes, this order is already satisfied with zero in-memory sorting.
func (cp *CompiledPlan) orderByMatchesPrimaryKeyAsc() bool {
	if len(cp.orderBy) == 0 {
		return true
	}
	if len(cp.orderBy) != 1 || cp.hasGroupBy {
		return false
	}
	ob := cp.orderBy[0]
	if ob.desc || ob.expr == nil || ob.expr.kind != ExprFieldRef || len(ob.expr.subPath) != 0 {
		return false
	}
	if ob.expr.slotIdx == specialSlotID {
		return cp.opts.NullSemantics != NullSemanticsMongo
	}
	if ob.expr.slotIdx < 0 || ob.expr.slotIdx >= len(cp.projectedFields) {
		return false
	}
	for _, pp := range cp.preProject {
		if pp.slotIdx == ob.expr.slotIdx {
			return false
		}
	}
	if ob.expr.slotIdx == cp.unnestAliasIdx || ob.expr.slotIdx == cp.unnestIndexIdx || ob.expr.slotIdx == cp.lookupAsIdx {
		return false
	}
	if cp.col == nil {
		return false
	}
	schema := cp.col.Meta().Options.RowSchema
	if schema == nil || !schema.OrderedPrimaryKeyIDs {
		return false
	}
	field := cp.projectedFields[ob.expr.slotIdx]
	for _, col := range schema.Columns {
		if col.PrimaryKey && col.Name == field {
			return true
		}
	}
	return false
}

func (cp *CompiledPlan) execIndexedRowScan(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	return cp.execIndexedRowScanCore(ctx, stats, nil)
}

func (cp *CompiledPlan) execIndexedRowScanCore(ctx context.Context, stats *ExecutionStats, emit func(vals []Value) error) ([]Row, error) {
	orderSatisfiedByID := cp.orderByMatchesPrimaryKeyAsc()
	req := collections.IndexedRowQueryRequest{
		Predicates:    cp.indexPreds,
		Combinator:    cp.indexCombinator,
		ProjectFields: cp.projectedFields,
	}
	if !cp.indexResidual && !cp.hasGroupBy && cp.plan.Lookup == nil && !cp.plan.Distinct && orderSatisfiedByID && cp.plan.Limit > 0 {
		req.Offset = cp.plan.Offset
		req.Limit = cp.plan.Limit
	}
	res, err := cp.col.QueryRowsWithIndexes(ctx, req)
	if err != nil {
		return nil, err
	}
	stats.IndexCandidates = res.Diagnostics.IndexCandidates
	stats.PrimaryDocsRead = res.Diagnostics.RowsFetched
	stats.RowsExamined = res.Diagnostics.RowsFetched

	maxMem := cp.opts.effectiveMaxMemoryBytes()
	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()
	scratch.EnsureTuple(cp.totalRowSlots)

	var mat *collections.StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	populateIndexedRow := func(r collections.IndexedRowResult) error {
		var docLoaded bool
		var docFound bool
		var rowFmt collections.DocumentFormat
		for pi := 0; pi < len(r.Values) && pi < len(cp.projectedFields); pi++ {
			if r.Values[pi].Kind == collections.ProjectedScalarOther {
				if !docLoaded {
					if cp.opts.MaxScanDocs > 0 && stats.PrimaryDocsRead >= cp.opts.MaxScanDocs {
						return ErrScanLimitExceeded
					}
					var gErr error
					scratch.DocBuf, rowFmt, docFound, gErr = cp.col.GetIntoWithFormatContext(ctx, r.ID, scratch.DocBuf[:0])
					if gErr != nil {
						return gErr
					}
					stats.PrimaryDocsRead++
					docLoaded = true
				}
				if docFound && len(scratch.DocBuf) > 0 {
					if rowFmt == collections.DocumentFormatTemplateV1 && mat == nil {
						var mErr error
						mat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
						if mErr != nil {
							return mErr
						}
					}
					v, sErr := extractStructuredFieldValue(rowFmt, scratch.DocBuf, cp.projectedFields[pi], mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
					if sErr != nil {
						return sErr
					}
					scratch.Tuple[pi] = v
					continue
				}
			}
			scratch.Tuple[pi] = ValueFromProjectedScalar(r.Values[pi])
		}
		return nil
	}

	// Fast direct GroupBy path when no Lookup.
	if cp.hasGroupBy && cp.plan.Lookup == nil {
		tbl, err := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, &scratch.Bytes, &scratch.Values, maxMem, nil)
		if err != nil {
			return nil, err
		}
		tbl.exactIntSumString = cp.opts.ExactIntSumString
		if cap(scratch.GroupKeys) < len(cp.groupKeys) {
			scratch.GroupKeys = make([]Value, len(cp.groupKeys))
		} else {
			scratch.GroupKeys = scratch.GroupKeys[:len(cp.groupKeys)]
		}
		for i, r := range res.Rows {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if cp.opts.MaxScanDocs > 0 && int64(i+1) > cp.opts.MaxScanDocs {
				return nil, ErrScanLimitExceeded
			}
			clear(scratch.Tuple)
			if err := populateIndexedRow(r); err != nil {
				return nil, err
			}
			meta := RowMeta{ID: r.ID}
			if cp.indexResidual && cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			if err := tbl.UpdateRow(scratch.Tuple, meta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena); err != nil {
				return nil, err
			}
			scratch.RowArena.Reset()
		}
		stats.GroupsCreated = int64(len(tbl.entries))
		stats.MemoryBytesUsed = tbl.memoryUsed()
		return cp.finalizeGroupedTuples(ctx, tbl.Finalize(), stats)
	}

	// Non-GroupBy (or Lookup) path.
	pushedOffsetLimit := req.Limit > 0
	if cp.plan.Lookup == nil && !cp.plan.Distinct && orderSatisfiedByID {
		numOutCols := len(cp.postProject)
		usePostProject := numOutCols > 0
		if !usePostProject {
			numOutCols = len(cp.outputCols)
		}
		var stackDirectSlots [16]int
		var directSlots []int
		allDirectSlots := true
		if numOutCols <= len(stackDirectSlots) {
			directSlots = stackDirectSlots[:numOutCols]
		} else {
			directSlots = make([]int, numOutCols)
		}
		if usePostProject {
			for pi, pp := range cp.postProject {
				ce := pp.expr
				if ce != nil && ce.kind == ExprFieldRef && ce.slotIdx >= 0 && len(ce.subPath) == 0 {
					directSlots[pi] = ce.slotIdx
				} else {
					allDirectSlots = false
					break
				}
			}
		} else {
			for ci, colName := range cp.outputCols {
				if idx, ok := cp.slotIndex[colName]; ok && idx < cp.totalRowSlots {
					directSlots[ci] = idx
				} else {
					directSlots[ci] = -1
				}
			}
		}
		offsetRemaining := 0
		limitTarget := 0
		if !pushedOffsetLimit {
			offsetRemaining = cp.plan.Offset
			limitTarget = cp.plan.Limit
		}

		if emit != nil {
			reusedVals := make([]Value, numOutCols)
			var emitted int
			for i, r := range res.Rows {
				if i&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				if cp.opts.MaxScanDocs > 0 && int64(i+1) > cp.opts.MaxScanDocs {
					return nil, ErrScanLimitExceeded
				}
				clear(scratch.Tuple)
				if err := populateIndexedRow(r); err != nil {
					return nil, err
				}
				meta := RowMeta{ID: r.ID}
				if cp.indexResidual && cp.filterExpr != nil {
					ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return nil, err
					}
					if !ok {
						scratch.RowArena.Reset()
						continue
					}
				}
				if offsetRemaining > 0 {
					offsetRemaining--
					scratch.RowArena.Reset()
					continue
				}
				for _, pp := range cp.preProject {
					v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return nil, err
					}
					scratch.Tuple[pp.slotIdx] = v
				}
				if allDirectSlots {
					for ci := 0; ci < numOutCols; ci++ {
						slot := directSlots[ci]
						if slot >= 0 {
							reusedVals[ci] = scratch.Tuple[slot]
						} else {
							reusedVals[ci] = Value{}
						}
					}
				} else {
					for pi, pp := range cp.postProject {
						v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
						if err != nil {
							return nil, err
						}
						reusedVals[pi] = v
					}
				}
				if err := emit(reusedVals); err != nil {
					return nil, err
				}
				emitted++
				scratch.RowArena.Reset()
				if limitTarget > 0 && emitted >= limitTarget {
					break
				}
			}
			return nil, nil
		}

		// Direct slab-backed []Row materialization (zero stagedRow, zero double-clone, zero sort).
		// Cap initial slab chunk to 256 rows so large result sets respect MaxMemoryBytes
		// incrementally instead of pre-allocating an unbounded value slab up front.
		initCap := len(res.Rows)
		if limitTarget > 0 && limitTarget < initCap {
			initCap = limitTarget
		}
		if initCap > 256 {
			initCap = 256
		}
		var valSlab []Value
		if numOutCols > 0 && initCap > 0 {
			valSlab = make([]Value, initCap*numOutCols)
		}
		valSlabPos := 0
		rows := make([]Row, 0, initCap)
		var outMem int64
		for i, r := range res.Rows {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if cp.opts.MaxScanDocs > 0 && int64(i+1) > cp.opts.MaxScanDocs {
				return nil, ErrScanLimitExceeded
			}
			clear(scratch.Tuple)
			if err := populateIndexedRow(r); err != nil {
				return nil, err
			}
			meta := RowMeta{ID: r.ID}
			if cp.indexResidual && cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			if offsetRemaining > 0 {
				offsetRemaining--
				scratch.RowArena.Reset()
				continue
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			var vals []Value
			if numOutCols > 0 {
				if valSlabPos+numOutCols > len(valSlab) {
					chunk := min(256, max(16, len(res.Rows)-i))
					valSlab = make([]Value, chunk*numOutCols)
					valSlabPos = 0
				}
				vals = valSlab[valSlabPos : valSlabPos+numOutCols : valSlabPos+numOutCols]
				valSlabPos += numOutCols
			}
			rowBytes := int64(len(r.ID)) + int64(numOutCols)*valueElemSize
			if allDirectSlots {
				for ci := 0; ci < numOutCols; ci++ {
					slot := directSlots[ci]
					if slot >= 0 {
						// r.Values from QueryRowsWithIndexes are already owned,
						// except when ProjectedScalarOther or preProject wrote into scratch.RowArena.
						v := scratch.Tuple[slot]
						if len(cp.preProject) > 0 || v.Kind == KindArray || v.Kind == KindObject || (slot < len(r.Values) && r.Values[slot].Kind == collections.ProjectedScalarOther) {
							v = CloneValueOwned(v)
						}
						vals[ci] = v
						rowBytes += ValueApproxBytes(v)
					}
				}
			} else {
				for pi, pp := range cp.postProject {
					v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return nil, err
					}
					vals[pi] = CloneValueOwned(v)
					rowBytes += ValueApproxBytes(vals[pi])
				}
			}
			outMem += rowBytes
			if maxMem > 0 && outMem > maxMem {
				return nil, ErrMemoryLimitExceeded
			}
			var rowID []byte
			if !cp.opts.OmitRowID {
				rowID = r.ID
			}
			rows = append(rows, Row{
				ID:      rowID,
				Columns: cp.outputCols,
				Values:  vals,
			})
			scratch.RowArena.Reset()
			if limitTarget > 0 && len(rows) >= limitTarget {
				break
			}
		}
		if outMem > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = outMem
		}
		return rows, nil
	}

	staged := make([]stagedRow, 0, len(res.Rows))
	var stagedMem int64
	for i, r := range res.Rows {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if cp.opts.MaxScanDocs > 0 && int64(i+1) > cp.opts.MaxScanDocs {
			return nil, ErrScanLimitExceeded
		}
		clear(scratch.Tuple)
		if err := populateIndexedRow(r); err != nil {
			return nil, err
		}
		meta := RowMeta{ID: r.ID}
		if cp.indexResidual && cp.filterExpr != nil {
			ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
			if err != nil {
				return nil, err
			}
			if !ok {
				scratch.RowArena.Reset()
				continue
			}
		}
		for _, pp := range cp.preProject {
			v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
			if err != nil {
				return nil, err
			}
			scratch.Tuple[pp.slotIdx] = v
		}
		tup := make([]Value, cp.totalRowSlots)
		var rowBytes int64 = int64(len(r.ID)) + int64(cp.totalRowSlots)*valueElemSize
		for ti := range tup {
			tup[ti] = CloneValueOwned(scratch.Tuple[ti])
			rowBytes += ValueApproxBytes(tup[ti])
		}
		stagedMem += rowBytes
		if maxMem > 0 && stagedMem > maxMem {
			return nil, ErrMemoryLimitExceeded
		}
		staged = append(staged, stagedRow{id: bytes.Clone(r.ID), tuple: tup})
		scratch.RowArena.Reset()
	}
	if stagedMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = stagedMem
	}

	if pushedOffsetLimit {
		return cp.finalizeStagedRows(ctx, staged, false, stats)
	}
	return cp.finishStagedPipeline(ctx, staged, stats)
}

// --- Route 6: Parallel Projected Scan ---

func (cp *CompiledPlan) execParallelProjectedScan(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	workers := cp.opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
	}
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	maxScan := cp.opts.MaxScanDocs

	var baseProj *collections.RowFieldProjector
	if len(cp.projectedFields) > 0 {
		var err error
		baseProj, err = cp.col.NewRowFieldProjector(cp.projectedFields, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer baseProj.Close()
	}

	// Fast path: parallel worker-local arenaGroupTable (0 allocs/row in hot loop).
	if cp.hasGroupBy && cp.plan.Lookup == nil && cp.plan.Unnest == nil {
		return cp.execParallelGroupBy(ctx, workers, maxMem, maxScan, baseProj, stats)
	}

	docFmt := cp.col.StorageLayoutSummary().DocumentFormat
	var unnestParts []string
	if cp.plan.Unnest != nil {
		unnestParts = splitUnnestPath(cp.plan.Unnest.Path)
	}

	canEarlyStop := !cp.hasGroupBy && cp.plan.Lookup == nil && !cp.plan.Distinct && len(cp.plan.OrderBy) == 0 && cp.plan.Limit > 0
	earlyStopTarget := int64(cp.plan.Offset + cp.plan.Limit)

	var (
		scanCount  atomic.Int64
		emitCount  atomic.Int64
		totalMem   atomic.Int64
		mu         sync.Mutex
		workerRows = make([][]stagedRow, workers)
	)

	err := cp.col.ScanBorrowedDocumentsParallel(ctx, collections.ParallelRowScanOptions{Workers: workers}, func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) error {
		var proj *collections.RowFieldProjector
		if baseProj != nil {
			var err error
			proj, err = baseProj.Clone()
			if err != nil {
				return err
			}
			defer proj.Close()
		}
		var mat *collections.StoredDocumentJSONMaterializer
		if docFmt == collections.DocumentFormatTemplateV1 {
			var err error
			mat, err = cp.col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return err
			}
			defer mat.Close()
		}
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		scratch.EnsureTuple(cp.totalRowSlots)

		var savedPreProject []Value
		if cp.plan.Unnest != nil && len(cp.preProject) > 0 {
			savedPreProject = make([]Value, len(cp.preProject))
		}
		var local []stagedRow
		var localScanned int64

		appendRow := func(recID, recDoc []byte) error {
			if canEarlyStop && emitCount.Add(1) > earlyStopTarget {
				return errUnnestEarlyStop
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, cp.makeRowMeta(recID, 0, false, recDoc, mat), &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return err
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			tup := make([]Value, cp.totalRowSlots)
			var rowBytes int64 = int64(len(recID)) + int64(cp.totalRowSlots)*valueElemSize
			for ti := range tup {
				tup[ti] = CloneValueOwned(scratch.Tuple[ti])
				rowBytes += ValueApproxBytes(tup[ti])
			}
			var docCopy []byte
			if cp.needsFullDoc && len(recDoc) > 0 {
				docCopy = bytes.Clone(recDoc)
				rowBytes += int64(len(docCopy))
			}
			if maxMem > 0 && totalMem.Add(rowBytes) > maxMem {
				return ErrMemoryLimitExceeded
			}
			local = append(local, stagedRow{
				id:    bytes.Clone(recID),
				tuple: tup,
				doc:   docCopy,
			})
			return nil
		}

		for {
			if localScanned&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if canEarlyStop && emitCount.Load() >= earlyStopTarget {
				break
			}
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			localScanned++
			if maxScan > 0 && scanCount.Add(1) > maxScan {
				return ErrScanLimitExceeded
			}

			clear(scratch.Tuple)
			if proj != nil {
				if _, err := proj.Extract(rec.Document, scratch.Projected[:len(cp.projectedFields)]); err != nil {
					return err
				}
				for pi := range cp.projectedFields {
					if scratch.Projected[pi].Kind == collections.ProjectedScalarOther {
						v, err := extractStructuredFieldValue(docFmt, rec.Document, cp.projectedFields[pi], mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
						if err != nil {
							return err
						}
						scratch.Tuple[pi] = v
					} else {
						scratch.Tuple[pi] = ValueFromProjectedScalar(scratch.Projected[pi])
						if cp.opts.NullSemantics == NullSemanticsMongo && scratch.Tuple[pi].Kind == KindMissing && cp.projectedFields[pi] == "_id" && len(rec.ID) > 0 {
							scratch.Tuple[pi] = StringBytesValue(rec.ID)
						}
					}
				}
			}

			meta := cp.makeRowMeta(rec.ID, 0, false, rec.Document, mat)
			if cp.rlsReadCheck != nil {
				allowed, err := cp.checkRLSRow(rec.Document, docFmt, mat)
				if err != nil {
					return err
				}
				if !allowed {
					scratch.RowArena.Reset()
					continue
				}
			}
			if cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return err
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}

			if cp.plan.Unnest != nil {
				for k, pp := range cp.preProject {
					savedPreProject[k] = scratch.Tuple[pp.slotIdx]
				}
				err = streamUnnestDocument(docFmt, rec.Document, unnestParts, cp.plan.Unnest.PreserveEmpty, cp.opts.NullSemantics == NullSemanticsMongo, mat, scratch, func(elem Value, idx int64) error {
					if canEarlyStop && emitCount.Load() >= earlyStopTarget {
						return errUnnestEarlyStop
					}
					for k, pp := range cp.preProject {
						scratch.Tuple[pp.slotIdx] = savedPreProject[k]
					}
					scratch.Tuple[cp.unnestAliasIdx] = elem
					if cp.unnestIndexIdx >= 0 {
						if idx < 0 {
							scratch.Tuple[cp.unnestIndexIdx] = NullValue()
						} else {
							scratch.Tuple[cp.unnestIndexIdx] = Int64Value(idx)
						}
					}
					return appendRow(rec.ID, rec.Document)
				})
				if err != nil && !errors.Is(err, errUnnestEarlyStop) {
					return err
				}
			} else {
				if err := appendRow(rec.ID, rec.Document); err != nil {
					if errors.Is(err, errUnnestEarlyStop) {
						break
					}
					return err
				}
			}
			scratch.RowArena.Reset()
		}

		if maxScan <= 0 {
			scanCount.Add(localScanned)
		}
		mu.Lock()
		if workerID >= 0 && workerID < len(workerRows) {
			workerRows[workerID] = local
		} else {
			workerRows = append(workerRows, local)
		}
		mu.Unlock()
		return nil
	})
	if err != nil {
		return nil, err
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = stats.RowsExamined
	stats.MemoryBytesUsed = totalMem.Load()

	total := 0
	for _, wr := range workerRows {
		total += len(wr)
	}
	staged := make([]stagedRow, 0, total)
	for _, wr := range workerRows {
		staged = append(staged, wr...)
	}
	return cp.finishStagedPipeline(ctx, staged, stats)
}

func (cp *CompiledPlan) execFastCountStar(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	maxScan := cp.opts.MaxScanDocs
	cntOpts := collections.CountOptions{}
	if maxScan > 0 && maxScan < int64(math.MaxInt) {
		cntOpts.MaxScanDocuments = int(maxScan)
	}
	cntRes, err := cp.col.CountDocuments(ctx, collections.DocumentFilter{}, cntOpts)
	if err != nil {
		if maxScan > 0 && strings.Contains(err.Error(), "exceeded max scan limit") {
			return nil, ErrScanLimitExceeded
		}
		return nil, err
	}
	if maxScan > 0 && cntRes.Count > maxScan {
		return nil, ErrScanLimitExceeded
	}
	stats.RowsExamined = cntRes.Count
	stats.PrimaryDocsRead = 0
	stats.IndexCandidates = 0
	stats.GroupsCreated = 1
	tup := make([]Value, len(cp.groupAggs))
	for i := range tup {
		tup[i] = Int64Value(cntRes.Count)
	}
	return cp.finalizeGroupedTuples(ctx, [][]Value{tup}, stats)
}

func (cp *CompiledPlan) canUseFastCountStar() bool {
	if len(cp.groupKeys) != 0 || cp.filterExpr != nil || len(cp.preProject) != 0 || cp.plan.Unnest != nil || cp.plan.Lookup != nil {
		return false
	}
	if len(cp.groupAggs) == 0 {
		return false
	}
	for i := range cp.groupAggs {
		if cp.groupAggs[i].op != AggCountStar {
			return false
		}
	}
	return true
}

func (cp *CompiledPlan) execParallelGroupBy(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	baseProj *collections.RowFieldProjector,
	stats *ExecutionStats,
) ([]Row, error) {
	// Fast path: unfiltered global COUNT(*) (e.g. SELECT COUNT(*) FROM t)
	// uses exact O(1) liveDocCount / key-only primary ID scan with 0 value-log reads.
	if cp.canUseFastCountStar() {
		return cp.execFastCountStar(ctx, stats)
	}

	docFmt := cp.col.StorageLayoutSummary().DocumentFormat
	var (
		scanCount atomic.Int64
		totalMem  atomic.Int64
		mu        sync.Mutex
		tables    []*arenaGroupTable
		scratches []*ExecutorScratch
	)
	defer func() {
		for _, s := range scratches {
			if s != nil {
				s.Release()
			}
		}
	}()

	err := cp.col.ScanBorrowedDocumentsParallel(ctx, collections.ParallelRowScanOptions{Workers: workers}, func(workerID int, next func() (collections.BorrowedDocumentRecord, bool, error)) error {
		var proj *collections.RowFieldProjector
		if baseProj != nil {
			var err error
			proj, err = baseProj.Clone()
			if err != nil {
				return err
			}
			defer proj.Close()
		}
		scratch := AcquireExecutorScratch(maxMem)
		scratch.EnsureTuple(cp.totalRowSlots)
		if cap(scratch.GroupKeys) < len(cp.groupKeys) {
			scratch.GroupKeys = make([]Value, len(cp.groupKeys))
		} else {
			scratch.GroupKeys = scratch.GroupKeys[:len(cp.groupKeys)]
		}

		tbl, err := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, &scratch.Bytes, &scratch.Values, maxMem, &totalMem)
		if err != nil {
			scratch.Release()
			return err
		}
		tbl.exactIntSumString = cp.opts.ExactIntSumString

		var mat *collections.StoredDocumentJSONMaterializer
		if docFmt == collections.DocumentFormatTemplateV1 {
			var mErr error
			mat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
			if mErr != nil {
				return mErr
			}
		}
		defer func() {
			if mat != nil {
				_ = mat.Close()
			}
		}()
		var localScanned int64
		var scanErr error
		for {
			if localScanned&1023 == 0 {
				if err := ctx.Err(); err != nil {
					scanErr = err
					break
				}
			}
			rec, ok, err := next()
			if err != nil {
				scanErr = err
				break
			}
			if !ok {
				break
			}
			localScanned++
			if maxScan > 0 && scanCount.Add(1) > maxScan {
				scanErr = ErrScanLimitExceeded
				break
			}

			if proj != nil {
				if _, err := proj.Extract(rec.Document, scratch.Projected[:len(cp.projectedFields)]); err != nil {
					scanErr = err
					break
				}
				for pi := range cp.projectedFields {
					if scratch.Projected[pi].Kind == collections.ProjectedScalarOther {
						if mat == nil && docFmt == collections.DocumentFormatTemplateV1 {
							var mErr error
							mat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
							if mErr != nil {
								scanErr = mErr
								break
							}
						}
						v, sErr := extractStructuredFieldValue(docFmt, rec.Document, cp.projectedFields[pi], mat, scratch, cp.opts.NullSemantics == NullSemanticsMongo)
						if sErr != nil {
							scanErr = sErr
							break
						}
						scratch.Tuple[pi] = v
					} else {
						scratch.Tuple[pi] = ValueFromProjectedScalar(scratch.Projected[pi])
						if cp.opts.NullSemantics == NullSemanticsMongo && scratch.Tuple[pi].Kind == KindMissing && cp.projectedFields[pi] == "_id" && len(rec.ID) > 0 {
							scratch.Tuple[pi] = StringBytesValue(rec.ID)
						}
					}
				}
				if scanErr != nil {
					break
				}
			}
			meta := cp.makeRowMeta(rec.ID, 0, false, rec.Document, mat)
			if cp.rlsReadCheck != nil {
				allowed, err := cp.checkRLSRow(rec.Document, docFmt, mat)
				if err != nil {
					scanErr = err
					break
				}
				if !allowed {
					scratch.RowArena.Reset()
					continue
				}
			}
			if cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					scanErr = err
					break
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					scanErr = err
					break
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			if scanErr != nil {
				break
			}
			if err := tbl.UpdateRow(scratch.Tuple, meta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena); err != nil {
				scanErr = err
				break
			}
			scratch.RowArena.Reset()
		}

		if scanErr != nil {
			scratch.Release()
			return scanErr
		}
		if maxScan <= 0 {
			scanCount.Add(localScanned)
		}
		mu.Lock()
		tables = append(tables, tbl)
		scratches = append(scratches, scratch)
		mu.Unlock()
		return nil
	})
	if err != nil {
		return nil, err
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = stats.RowsExamined

	if len(tables) == 0 {
		// Empty collection: still emit 1 row for global aggregates (keyCount == 0).
		emptyScratch := AcquireExecutorScratch(maxMem)
		defer emptyScratch.Release()
		emptyTbl, err := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, &emptyScratch.Bytes, &emptyScratch.Values, maxMem, nil)
		if err != nil {
			return nil, err
		}
		emptyTbl.exactIntSumString = cp.opts.ExactIntSumString
		return cp.finalizeGroupedTuples(ctx, emptyTbl.Finalize(), stats)
	}

	// Pick the largest worker table as the merge target so its entries are not re-inserted.
	bestIdx := 0
	totalEntries := len(tables[0].entries)
	for i := 1; i < len(tables); i++ {
		n := len(tables[i].entries)
		totalEntries += n
		if n > len(tables[bestIdx].entries) {
			bestIdx = i
		}
	}
	merged := tables[bestIdx]
	merged.reserveForMerge(totalEntries - len(merged.entries))
	for i := 0; i < len(tables); i++ {
		if i == bestIdx {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := merged.Merge(tables[i]); err != nil {
			return nil, err
		}
		// Release merged source worker's arenas promptly to reduce live heap.
		tables[i] = nil
		if scratches[i] != nil {
			scratches[i].Release()
			scratches[i] = nil
		}
	}
	stats.GroupsCreated = int64(len(merged.entries))
	if used := totalMem.Load(); used > merged.memoryUsed() {
		stats.MemoryBytesUsed = used
	} else {
		stats.MemoryBytesUsed = merged.memoryUsed()
	}
	return cp.finalizeGroupedTable(ctx, merged, stats)
}

// --- Shared Post-Processing Pipeline ---

func (cp *CompiledPlan) finishStagedPipeline(ctx context.Context, staged []stagedRow, stats *ExecutionStats) ([]Row, error) {
	var postMat *collections.StoredDocumentJSONMaterializer
	if cp.col != nil && cp.col.StorageLayoutSummary().DocumentFormat == collections.DocumentFormatTemplateV1 {
		var mErr error
		postMat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
		if mErr != nil {
			return nil, mErr
		}
		defer postMat.Close()
	}
	if cp.plan.Lookup != nil {
		var err error
		staged, err = cp.applyLookup(ctx, staged, stats)
		if err != nil {
			return nil, err
		}
	}

	if cp.hasGroupBy {
		maxMem := cp.opts.effectiveMaxMemoryBytes()
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		if cap(scratch.GroupKeys) < len(cp.groupKeys) {
			scratch.GroupKeys = make([]Value, len(cp.groupKeys))
		} else {
			scratch.GroupKeys = scratch.GroupKeys[:len(cp.groupKeys)]
		}
		tbl, err := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, &scratch.Bytes, &scratch.Values, maxMem, nil)
		if err != nil {
			return nil, err
		}
		tbl.exactIntSumString = cp.opts.ExactIntSumString
		for i := range staged {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			meta := cp.makeRowMeta(staged[i].id, staged[i].score, staged[i].hasScore, staged[i].doc, postMat)
			if err := tbl.UpdateRow(staged[i].tuple, meta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena); err != nil {
				return nil, err
			}
			scratch.RowArena.Reset()
		}
		stats.GroupsCreated = int64(len(tbl.entries))
		if tbl.memoryUsed() > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = tbl.memoryUsed()
		}
		return cp.finalizeGroupedTuples(ctx, tbl.Finalize(), stats)
	}

	return cp.finalizeStagedRows(ctx, staged, true, stats)
}

type topKGroupEntry struct {
	entryIdx int
	keys     []Value
}

// compareTopKGroup returns < 0 if a should come BEFORE b in the final sorted output
// (breaking ties by smaller entryIdx to preserve sort.SliceStable semantics).
func (cp *CompiledPlan) compareTopKGroup(aKeys []Value, aIdx int, bKeys []Value, bIdx int) int {
	for oi, ob := range cp.orderBy {
		c := CompareForSort(aKeys[oi], bKeys[oi], cp.opts.NullSemantics, ob.desc, ob.nullsLast)
		if c != 0 {
			return c
		}
	}
	if aIdx < bIdx {
		return -1
	}
	if aIdx > bIdx {
		return 1
	}
	return 0
}

// finalizeGroupedTable avoids materializing all group tuples when LIMIT (with
// or without ORDER BY) selects a small subset of a large group table.
func (cp *CompiledPlan) finalizeGroupedTable(ctx context.Context, tbl *arenaGroupTable, stats *ExecutionStats) ([]Row, error) {
	n := len(tbl.entries)
	if n == 0 || cp.plan.Distinct || cp.plan.Limit <= 0 {
		return cp.finalizeGroupedTuples(ctx, tbl.Finalize(), stats)
	}
	offset := cp.plan.Offset
	if offset < 0 {
		offset = 0
	}
	if offset >= n {
		return nil, nil
	}
	keep := n
	if cp.plan.Limit < n-offset {
		keep = offset + cp.plan.Limit
	}

	// Fast path A: no ORDER BY, no HAVING, LIMIT < total groups.
	if len(cp.orderBy) == 0 && cp.havingExpr == nil && keep < n {
		selected := make([][]Value, 0, keep-offset)
		for i := offset; i < keep; i++ {
			selected = append(selected, tbl.materializeEntryOwned(i))
		}
		return cp.emitGroupedRows(ctx, selected, stats)
	}

	// Fast path B: ORDER BY + LIMIT where keep is much smaller than n.
	// Maintain a bounded max-heap of size keep so rejected groups allocate 0 bytes.
	if len(cp.orderBy) > 0 && keep > 0 && keep < n/4 {
		maxMem := cp.opts.effectiveMaxMemoryBytes()
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()

		tupScratch := make([]Value, tbl.keyCount+len(tbl.aggSpecs))
		keyScratch := make([]Value, len(cp.orderBy))
		h := make([]topKGroupEntry, 0, keep)

		// Max-heap: h[0] is the WORST entry currently in the top-K.
		worse := func(i, j int) bool {
			return cp.compareTopKGroup(h[i].keys, h[i].entryIdx, h[j].keys, h[j].entryIdx) > 0
		}
		siftUp := func(i int) {
			for i > 0 {
				p := (i - 1) / 2
				if !worse(i, p) {
					break
				}
				h[i], h[p] = h[p], h[i]
				i = p
			}
		}
		siftDown := func(i int) {
			hn := len(h)
			for {
				l := 2*i + 1
				if l >= hn {
					break
				}
				best := l
				if r := l + 1; r < hn && worse(r, l) {
					best = r
				}
				if !worse(best, i) {
					break
				}
				h[i], h[best] = h[best], h[i]
				i = best
			}
		}

		var heapMem int64
		for i := 0; i < n; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			tbl.fillEntryBorrowed(i, tupScratch)
			if cp.havingExpr != nil {
				ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				scratch.RowArena.Reset()
				if !ok {
					continue
				}
			}
			for oi, ob := range cp.orderBy {
				v, err := ob.expr.Eval(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				keyScratch[oi] = v
			}

			if len(h) < keep {
				owned := make([]Value, len(cp.orderBy))
				entryBytes := int64(len(owned)) * valueElemSize
				for oi := range owned {
					owned[oi] = CloneValueOwned(keyScratch[oi])
					entryBytes += ValueApproxBytes(owned[oi])
				}
				scratch.RowArena.Reset()
				heapMem += entryBytes
				if maxMem > 0 && heapMem > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
				h = append(h, topKGroupEntry{entryIdx: i, keys: owned})
				siftUp(len(h) - 1)
				continue
			}

			// Replace root only if candidate is strictly better than h[0].
			if cp.compareTopKGroup(keyScratch, i, h[0].keys, h[0].entryIdx) < 0 {
				owned := h[0].keys
				var oldBytes, newBytes int64
				for oi := range owned {
					oldBytes += ValueApproxBytes(owned[oi])
					owned[oi] = CloneValueOwned(keyScratch[oi])
					newBytes += ValueApproxBytes(owned[oi])
				}
				scratch.RowArena.Reset()
				heapMem += newBytes - oldBytes
				if maxMem > 0 && heapMem > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
				h[0] = topKGroupEntry{entryIdx: i, keys: owned}
				siftDown(0)
			} else {
				scratch.RowArena.Reset()
			}
		}

		sort.Slice(h, func(i, j int) bool {
			return cp.compareTopKGroup(h[i].keys, h[i].entryIdx, h[j].keys, h[j].entryIdx) < 0
		})
		if cp.plan.Offset >= len(h) {
			return nil, nil
		}
		h = h[cp.plan.Offset:]
		if len(h) > cp.plan.Limit {
			h = h[:cp.plan.Limit]
		}
		selected := make([][]Value, len(h))
		for i, item := range h {
			selected[i] = tbl.materializeEntryOwned(item.entryIdx)
		}
		return cp.emitGroupedRows(ctx, selected, stats)
	}

	return cp.finalizeGroupedTuples(ctx, tbl.Finalize(), stats)
}

func (cp *CompiledPlan) finalizeGroupedTuples(ctx context.Context, tuples [][]Value, stats *ExecutionStats) ([]Row, error) {
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()

	// Apply Having filter.
	filtered := tuples
	if cp.havingExpr != nil {
		filtered = make([][]Value, 0, len(tuples))
		for i, tup := range tuples {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			ok, err := cp.havingExpr.EvalBool(tup, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
			if err != nil {
				return nil, err
			}
			scratch.RowArena.Reset()
			if ok {
				filtered = append(filtered, tup)
			}
		}
	}

	// Apply OrderBy before PostProject (OrderBy expressions are compiled against group tuple).
	if len(cp.orderBy) > 0 && len(filtered) > 1 {
		keys := make([][]Value, len(filtered))
		var sortMem int64
		for i, tup := range filtered {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			k := make([]Value, len(cp.orderBy))
			rowBytes := int64(len(cp.orderBy)) * valueElemSize
			for oi, ob := range cp.orderBy {
				v, err := ob.expr.Eval(tup, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				k[oi] = CloneValueOwned(v)
				rowBytes += ValueApproxBytes(k[oi])
				scratch.RowArena.Reset()
			}
			sortMem += rowBytes
			if maxMem > 0 && sortMem > maxMem {
				return nil, ErrMemoryLimitExceeded
			}
			keys[i] = k
		}
		idxs := make([]int, len(filtered))
		for i := range idxs {
			idxs[i] = i
		}
		sort.SliceStable(idxs, func(i, j int) bool {
			ki, kj := keys[idxs[i]], keys[idxs[j]]
			for oi, ob := range cp.orderBy {
				c := CompareForSort(ki[oi], kj[oi], cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				if c != 0 {
					return c < 0
				}
			}
			return false
		})
		ordered := make([][]Value, len(filtered))
		for i, idx := range idxs {
			ordered[i] = filtered[idx]
		}
		filtered = ordered
	}

	// Apply Offset / Limit before PostProject when Distinct is not set.
	if !cp.plan.Distinct {
		if cp.plan.Offset > 0 {
			if cp.plan.Offset >= len(filtered) {
				return nil, nil
			}
			filtered = filtered[cp.plan.Offset:]
		}
		if cp.plan.Limit > 0 && len(filtered) > cp.plan.Limit {
			filtered = filtered[:cp.plan.Limit]
		}
	}

	return cp.emitGroupedRows(ctx, filtered, stats)
}

func (cp *CompiledPlan) emitGroupedRows(ctx context.Context, filtered [][]Value, stats *ExecutionStats) ([]Row, error) {
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()

	// Apply PostProject (or emit group tuple directly) and optional Distinct.
	rows := make([]Row, 0, len(filtered))
	var distinctSeen map[uint64][][]Value
	var outMem int64
	if cp.plan.Distinct {
		distinctSeen = make(map[uint64][][]Value, min(len(filtered), 256))
	}
	for i, tup := range filtered {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		var vals []Value
		var rowBytes int64
		if len(cp.postProject) > 0 {
			vals = make([]Value, len(cp.postProject))
			rowBytes = int64(len(vals)) * valueElemSize
			for pi, pp := range cp.postProject {
				v, err := pp.expr.Eval(tup, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				vals[pi] = CloneValueOwned(v)
				rowBytes += ValueApproxBytes(vals[pi])
				scratch.RowArena.Reset()
			}
		} else {
			vals = tup
			rowBytes = int64(len(vals)) * valueElemSize
			for vi := range vals {
				rowBytes += ValueApproxBytes(vals[vi])
			}
		}
		if cp.plan.Distinct {
			h := HashValueTuple(vals)
			dup := false
			for _, prev := range distinctSeen[h] {
				if len(prev) == len(vals) {
					same := true
					for vi := range vals {
						if !ValuesEqualForGroup(prev[vi], vals[vi], cp.opts.NullSemantics) {
							same = false
							break
						}
					}
					if same {
						dup = true
						break
					}
				}
			}
			if dup {
				continue
			}
			rowBytes += 32
			distinctSeen[h] = append(distinctSeen[h], vals)
		}
		outMem += rowBytes
		if maxMem > 0 && outMem > maxMem {
			return nil, ErrMemoryLimitExceeded
		}
		rows = append(rows, Row{
			Columns: cp.outputCols,
			Values:  vals,
		})
	}
	if stats != nil && outMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = outMem
	}
	if cp.plan.Distinct {
		if cp.plan.Offset > 0 {
			if cp.plan.Offset >= len(rows) {
				return nil, nil
			}
			rows = rows[cp.plan.Offset:]
		}
		if cp.plan.Limit > 0 && len(rows) > cp.plan.Limit {
			rows = rows[:cp.plan.Limit]
		}
	}
	return rows, nil
}

func (cp *CompiledPlan) finalizeStagedRows(ctx context.Context, staged []stagedRow, applyOffsetLimit bool, stats *ExecutionStats) ([]Row, error) {
	return cp.finalizeStagedRowsSkipOrder(ctx, staged, applyOffsetLimit, false, stats)
}

func (cp *CompiledPlan) finalizeStagedRowsSkipOrder(ctx context.Context, staged []stagedRow, applyOffsetLimit bool, skipOrderBy bool, stats *ExecutionStats) ([]Row, error) {
	var postMat *collections.StoredDocumentJSONMaterializer
	if cp.col != nil && cp.col.StorageLayoutSummary().DocumentFormat == collections.DocumentFormatTemplateV1 {
		var mErr error
		postMat, mErr = cp.col.NewStoredDocumentJSONMaterializer()
		if mErr != nil {
			return nil, mErr
		}
		defer postMat.Close()
	}
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()

	// Apply OrderBy before PostProject / Offset / Limit.
	if !skipOrderBy && len(cp.orderBy) > 0 && len(staged) > 1 {
		keys := make([][]Value, len(staged))
		var sortMem int64
		for i := range staged {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			meta := cp.makeRowMeta(staged[i].id, staged[i].score, staged[i].hasScore, staged[i].doc, postMat)
			k := make([]Value, len(cp.orderBy))
			rowBytes := int64(len(cp.orderBy)) * valueElemSize
			for oi, ob := range cp.orderBy {
				v, err := ob.expr.Eval(staged[i].tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				k[oi] = CloneValueOwned(v)
				rowBytes += ValueApproxBytes(k[oi])
				scratch.RowArena.Reset()
			}
			sortMem += rowBytes
			if maxMem > 0 && sortMem > maxMem {
				return nil, ErrMemoryLimitExceeded
			}
			keys[i] = k
		}
		idxs := make([]int, len(staged))
		for i := range idxs {
			idxs[i] = i
		}
		sort.SliceStable(idxs, func(i, j int) bool {
			ki, kj := keys[idxs[i]], keys[idxs[j]]
			for oi, ob := range cp.orderBy {
				c := CompareForSort(ki[oi], kj[oi], cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				if c != 0 {
					return c < 0
				}
			}
			return bytes.Compare(staged[idxs[i]].id, staged[idxs[j]].id) < 0
		})
		ordered := make([]stagedRow, len(staged))
		for i, idx := range idxs {
			ordered[i] = staged[idx]
		}
		staged = ordered
	}

	// Slice Offset / Limit before PostProject when Distinct is not set so
	// discarded rows do not allocate owned projected values.
	if applyOffsetLimit && !cp.plan.Distinct {
		if cp.plan.Offset > 0 {
			if cp.plan.Offset >= len(staged) {
				return nil, nil
			}
			staged = staged[cp.plan.Offset:]
		}
		if cp.plan.Limit > 0 && len(staged) > cp.plan.Limit {
			staged = staged[:cp.plan.Limit]
		}
		applyOffsetLimit = false
	}

	// Materialize PostProject values and account for cumulative owned output memory.
	rows := make([]Row, 0, len(staged))
	var distinctSeen map[uint64][][]Value
	var outMem int64
	if cp.plan.Distinct {
		distinctSeen = make(map[uint64][][]Value, min(len(staged), 256))
	}

	for i := range staged {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		r := &staged[i]
		meta := cp.makeRowMeta(r.id, r.score, r.hasScore, r.doc, postMat)
		var vals []Value
		var rowBytes int64
		if len(cp.postProject) > 0 {
			vals = make([]Value, len(cp.postProject))
			rowBytes = int64(len(vals)) * valueElemSize
			for pi, pp := range cp.postProject {
				v, err := pp.expr.Eval(r.tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				vals[pi] = CloneValueOwned(v)
				rowBytes += ValueApproxBytes(vals[pi])
				scratch.RowArena.Reset()
			}
		} else {
			vals = make([]Value, len(cp.outputCols))
			rowBytes = int64(len(vals)) * valueElemSize
			for ci, colName := range cp.outputCols {
				if idx, ok := cp.slotIndex[colName]; ok && idx < len(r.tuple) {
					vals[ci] = r.tuple[idx]
					rowBytes += ValueApproxBytes(vals[ci])
				}
			}
		}

		if cp.plan.Distinct {
			h := HashValueTuple(vals)
			dup := false
			for _, prev := range distinctSeen[h] {
				if len(prev) == len(vals) {
					same := true
					for vi := range vals {
						if !ValuesEqualForGroup(prev[vi], vals[vi], cp.opts.NullSemantics) {
							same = false
							break
						}
					}
					if same {
						dup = true
						break
					}
				}
			}
			if dup {
				continue
			}
			rowBytes += 32
			distinctSeen[h] = append(distinctSeen[h], vals)
		}
		outMem += rowBytes
		if maxMem > 0 && outMem > maxMem {
			return nil, ErrMemoryLimitExceeded
		}

		var rowID []byte
		if !cp.opts.OmitRowID {
			rowID = r.id
		}
		rows = append(rows, Row{
			ID:       rowID,
			Columns:  cp.outputCols,
			Values:   vals,
			Document: r.doc,
			Score:    r.score,
		})
	}
	if stats != nil && outMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = outMem
	}

	if applyOffsetLimit {
		if cp.plan.Offset > 0 {
			if cp.plan.Offset >= len(rows) {
				return nil, nil
			}
			rows = rows[cp.plan.Offset:]
		}
		if cp.plan.Limit > 0 && len(rows) > cp.plan.Limit {
			rows = rows[:cp.plan.Limit]
		}
	}
	return rows, nil
}

func (cp *CompiledPlan) enforceMaxResultBytes(rows []Row) error {
	if cp.opts.MaxResultBytes <= 0 {
		return nil
	}
	var total int64
	for i := range rows {
		total += int64(len(rows[i].ID)) + int64(len(rows[i].Document))
		for j := range rows[i].Values {
			total += ValueApproxBytes(rows[i].Values[j])
		}
		if total > cp.opts.MaxResultBytes {
			return ErrResultSizeExceeded
		}
	}
	return nil
}

func valueFromCoveringIndexValueForSchema(cv collections.CoveringIndexValue, kind coveringNumericSchemaKind) (Value, bool) {
	v := ValueFromCoveringIndexValue(cv)
	if v.Kind == KindUint64 {
		switch kind {
		case coveringNumericUint64:
			return v, true
		case coveringNumericFloat64:
			return Float64Value(float64(v.U64)), true
		default:
			return Value{}, false
		}
	}
	return v, true
}
