package query

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/collections"
)

// Execute runs the compiled physical plan against the collection and returns
// materialized rows, execution stats, and the explain plan.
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

	stats := ExecutionStats{Route: cp.explain.Route}

	var rows []Row
	var err error
	switch cp.explain.Route {
	case RouteColumnSidecar:
		rows, err = cp.execColumnSidecar(ctx, &stats)
	case RouteCoveringIndex:
		rows, err = cp.execCoveringIndex(ctx, &stats)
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
	res, err := cp.col.RunColumnAnalyticalQuery(ctx, *cp.columnReq)
	if err != nil {
		return nil, err
	}
	stats.RowsExamined = int64(res.Diagnostics.RowsScanned)
	stats.PrimaryDocsRead = int64(res.Diagnostics.FallbackReads)
	stats.FullDocsMaterialized = int64(res.Diagnostics.DocumentMaterializations)
	stats.GroupsCreated = int64(len(res.Groups))

	tuples := make([][]Value, len(res.Groups))
	for i, g := range res.Groups {
		tup := make([]Value, 1+len(cp.columnAggMap))
		tup[0] = StringValue(g.Key)
		for ai, kind := range cp.columnAggMap {
			switch kind {
			case 0:
				tup[1+ai] = Int64Value(int64(g.Count))
			case 1:
				if cp.columnReq.Kind == collections.ColumnPhysicalQueryGroupCountDistinct {
					tup[1+ai] = Int64Value(int64(g.Count))
				} else {
					tup[1+ai] = Int64Value(int64(g.DistinctCount))
				}
			case 2:
				tup[1+ai] = Int64Value(g.Int64)
			}
		}
		tuples[i] = tup
	}
	return cp.finalizeGroupedTuples(ctx, tuples, stats)
}

// --- Route 2: Covering Index-Only Query (PrimaryDocsRead == 0) ---

func (cp *CompiledPlan) execCoveringIndex(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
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
			val = ValueFromCoveringIndexValue(res.Scalar)
		}
		tuples := [][]Value{{val}}
		return cp.finalizeGroupedTuples(ctx, tuples, stats)

	case collections.CoveringIndexQueryDistinct:
		staged := make([]stagedRow, len(res.DistinctValues))
		for i, dv := range res.DistinctValues {
			tup := make([]Value, cp.totalRowSlots)
			if info.targetSlotIdx >= 0 && info.targetSlotIdx < len(tup) {
				tup[info.targetSlotIdx] = ValueFromCoveringIndexValue(dv)
			}
			staged[i] = stagedRow{tuple: tup}
		}
		return cp.finalizeStagedRows(ctx, staged, true, stats)

	case collections.CoveringIndexQueryGroupBy:
		stats.GroupsCreated = int64(len(res.Groups))
		tuples := make([][]Value, len(res.Groups))
		for i, g := range res.Groups {
			tup := make([]Value, info.keyCount+len(info.aggOps))
			for k := 0; k < info.keyCount && k < len(g.Keys); k++ {
				tup[k] = ValueFromCoveringIndexValue(g.Keys[k])
			}
			for ai, op := range info.aggOps {
				switch op {
				case AggCountStar:
					tup[info.keyCount+ai] = Int64Value(g.Count)
				case AggMin:
					if g.HasMin {
						tup[info.keyCount+ai] = ValueFromCoveringIndexValue(g.Min)
					} else {
						tup[info.keyCount+ai] = NullValue()
					}
				case AggMax:
					if g.HasMax {
						tup[info.keyCount+ai] = ValueFromCoveringIndexValue(g.Max)
					} else {
						tup[info.keyCount+ai] = NullValue()
					}
				}
			}
			tuples[i] = tup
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

	needDocs := len(cp.projectedFields) > 0 || cp.needsFullDoc || cp.plan.Filter != nil || cp.plan.Unnest != nil
	vecOpts := collections.VectorIndexSearchOptions{
		Context:          ctx,
		IndexName:        cp.vectorIndex,
		Query:            spec.Query,
		TopK:             topK,
		EfSearch:         spec.EfSearch,
		IncludeDocuments: needDocs,
	}

	var resp collections.VectorIndexSearchResponse
	var err error
	if len(cp.indexPreds) > 0 {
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
		resp, err = cp.col.SearchVectorIndexFiltered(ctx, vecOpts, allowSet)
	} else {
		resp, err = cp.col.SearchVectorIndex(vecOpts)
	}
	if err != nil {
		return nil, err
	}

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
	needDocs := len(cp.projectedFields) > 0 || cp.needsFullDoc || cp.plan.Filter != nil || cp.plan.Unnest != nil
	resp, err := cp.col.SearchText(collections.TextSearchOptions{
		IndexName:        cp.textIndex,
		Query:            spec.Query,
		QueryMode:        spec.QueryMode,
		Operator:         spec.Operator,
		Fuzzy:            spec.Fuzzy,
		Phrase:           spec.Phrase,
		TopK:             topK,
		CandidateLimit:   spec.CandidateLimit,
		IncludeDocuments: needDocs,
	})
	if err != nil {
		return nil, err
	}

	stats.IndexCandidates = int64(resp.Stats.TextCandidatesScored)
	stats.RowsExamined = int64(len(resp.Results))
	stats.PrimaryDocsRead = int64(resp.Stats.DocumentsFetched)
	stats.FullDocsMaterialized = int64(resp.Stats.DocumentsFetched)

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
	needDocs := len(cp.projectedFields) > 0 || cp.needsFullDoc || cp.plan.Filter != nil || cp.plan.Unnest != nil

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
		opts.Vector = &collections.HybridVectorQuery{
			IndexName: cp.vectorIndex,
			Query:     vecSpec.Query,
			EfSearch:  vecSpec.EfSearch,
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
	if docFmt == collections.DocumentFormatTemplateV1 && (cp.plan.Unnest != nil || len(cp.projectedFields) > 0) {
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
					v, err := extractStructuredFieldValue(docFmt, h.doc, cp.projectedFields[pi], mat, scratch)
					if err != nil {
						return nil, err
					}
					scratch.Tuple[pi] = v
				} else {
					scratch.Tuple[pi] = ValueFromProjectedScalar(scratch.Projected[pi])
				}
			}
		}
		meta := RowMeta{ID: h.id, Score: h.score, HasScore: h.hasScore, Document: h.doc}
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
			err := streamUnnestDocument(docFmt, h.doc, unnestParts, cp.plan.Unnest.PreserveEmpty, mat, scratch, func(elem Value, idx int64) error {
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

func (cp *CompiledPlan) execLateMaterializedTopN(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	res, err := cp.col.QueryLateMaterialized(ctx, *cp.lateMatReq)
	if err != nil {
		return nil, err
	}
	stats.RowsExamined = res.Stats.RowsExamined
	stats.IndexCandidates = res.Stats.IndexCandidates
	stats.FullDocsMaterialized = res.Stats.FullDocsMaterialized
	stats.PrimaryDocsRead = res.Stats.FullDocsMaterialized

	maxMem := cp.opts.effectiveMaxMemoryBytes()
	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()
	scratch.EnsureTuple(cp.totalRowSlots)

	docFmt := cp.col.StorageLayoutSummary().DocumentFormat
	var mat *collections.StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()

	rows := make([]Row, len(res.Rows))
	for i, r := range res.Rows {
		clear(scratch.Tuple)
		for pi := 0; pi < len(r.Values) && pi < len(cp.projectedFields); pi++ {
			if r.Values[pi].Kind == collections.ProjectedScalarOther && len(r.Document) > 0 {
				if docFmt == collections.DocumentFormatTemplateV1 && mat == nil {
					mat, err = cp.col.NewStoredDocumentJSONMaterializer()
					if err != nil {
						return nil, err
					}
				}
				v, err := extractStructuredFieldValue(docFmt, r.Document, cp.projectedFields[pi], mat, scratch)
				if err != nil {
					return nil, err
				}
				scratch.Tuple[pi] = v
			} else {
				scratch.Tuple[pi] = ValueFromProjectedScalar(r.Values[pi])
			}
		}
		meta := RowMeta{ID: r.ID, Document: r.Document}
		var outVals []Value
		if len(cp.postProject) > 0 {
			outVals = make([]Value, len(cp.postProject))
			for pi, pp := range cp.postProject {
				v, err := pp.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				outVals[pi] = CloneValueOwned(v)
			}
		} else {
			outVals = make([]Value, len(cp.projectedFields))
			for pi := range cp.projectedFields {
				outVals[pi] = CloneValueOwned(scratch.Tuple[pi])
			}
		}
		rows[i] = Row{
			ID:       bytes.Clone(r.ID),
			Columns:  cp.outputCols,
			Values:   outVals,
			Document: r.Document,
		}
		scratch.RowArena.Reset()
	}
	return rows, nil
}

// --- Route 5: Indexed Row Scan ---

func (cp *CompiledPlan) execIndexedRowScan(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	req := collections.IndexedRowQueryRequest{
		Predicates:    cp.indexPreds,
		Combinator:    cp.indexCombinator,
		ProjectFields: cp.projectedFields,
	}
	if !cp.indexResidual && !cp.hasGroupBy && cp.plan.Lookup == nil && !cp.plan.Distinct && len(cp.plan.OrderBy) == 0 && cp.plan.Limit > 0 {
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
					var gErr error
					scratch.DocBuf, rowFmt, docFound, gErr = cp.col.GetIntoWithFormat(r.ID, scratch.DocBuf[:0])
					if gErr != nil {
						return gErr
					}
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
					v, sErr := extractStructuredFieldValue(rowFmt, scratch.DocBuf, cp.projectedFields[pi], mat, scratch)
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
		if (cp.plan.Unnest != nil || len(cp.projectedFields) > 0) && docFmt == collections.DocumentFormatTemplateV1 {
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
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, RowMeta{ID: recID, Document: recDoc}, &scratch.RowArena, cp.opts.NullSemantics)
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
			if canEarlyStop {
				emitCount.Add(1)
			}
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
						v, err := extractStructuredFieldValue(docFmt, rec.Document, cp.projectedFields[pi], mat, scratch)
						if err != nil {
							return err
						}
						scratch.Tuple[pi] = v
					} else {
						scratch.Tuple[pi] = ValueFromProjectedScalar(scratch.Projected[pi])
					}
				}
			}

			meta := RowMeta{ID: rec.ID, Document: rec.Document}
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
				err = streamUnnestDocument(docFmt, rec.Document, unnestParts, cp.plan.Unnest.PreserveEmpty, mat, scratch, func(elem Value, idx int64) error {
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
				if err != nil {
					return err
				}
			} else {
				if err := appendRow(rec.ID, rec.Document); err != nil {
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

func (cp *CompiledPlan) execParallelGroupBy(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	baseProj *collections.RowFieldProjector,
	stats *ExecutionStats,
) ([]Row, error) {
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
			s.Release()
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

		var mat *collections.StoredDocumentJSONMaterializer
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
						v, sErr := extractStructuredFieldValue(docFmt, rec.Document, cp.projectedFields[pi], mat, scratch)
						if sErr != nil {
							scanErr = sErr
							break
						}
						scratch.Tuple[pi] = v
					} else {
						scratch.Tuple[pi] = ValueFromProjectedScalar(scratch.Projected[pi])
					}
				}
				if scanErr != nil {
					break
				}
			}
			meta := RowMeta{ID: rec.ID, Document: rec.Document}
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
		return cp.finalizeGroupedTuples(ctx, emptyTbl.Finalize(), stats)
	}

	merged := tables[0]
	for i := 1; i < len(tables); i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := merged.Merge(tables[i]); err != nil {
			return nil, err
		}
	}
	stats.GroupsCreated = int64(len(merged.entries))
	if used := totalMem.Load(); used > merged.memoryUsed() {
		stats.MemoryBytesUsed = used
	} else {
		stats.MemoryBytesUsed = merged.memoryUsed()
	}
	return cp.finalizeGroupedTuples(ctx, merged.Finalize(), stats)
}

// --- Shared Post-Processing Pipeline ---

func (cp *CompiledPlan) finishStagedPipeline(ctx context.Context, staged []stagedRow, stats *ExecutionStats) ([]Row, error) {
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
		for i := range staged {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			meta := RowMeta{ID: staged[i].id, Score: staged[i].score, HasScore: staged[i].hasScore, Document: staged[i].doc}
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
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()

	// Apply OrderBy before PostProject / Offset / Limit.
	if len(cp.orderBy) > 0 && len(staged) > 1 {
		keys := make([][]Value, len(staged))
		var sortMem int64
		for i := range staged {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			meta := RowMeta{ID: staged[i].id, Score: staged[i].score, HasScore: staged[i].hasScore, Document: staged[i].doc}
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
			return false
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
		meta := RowMeta{ID: r.id, Score: r.score, HasScore: r.hasScore, Document: r.doc}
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

		rows = append(rows, Row{
			ID:       r.id,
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
