package query

import (
	"context"
	"errors"
	"math"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/collections"
)

// execColumnarScan executes a compiled query directly over typedcolumn parts
// via Collection.ScanProjectedColumnsParallel (PrimaryDocsRead == 0), falling
// back fail-closed to execParallelProjectedScan if columnar parts are absent
// or unsupported.
func (cp *CompiledPlan) execColumnarScan(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	maxScan := cp.opts.MaxScanDocs

	if cp.hasGroupBy {
		// Preserve O(1) zero-payload COUNT(*) fast path ahead of metadata aggregation.
		if cp.canUseFastCountStar() {
			return cp.execFastCountStar(ctx, stats)
		}
		// Metadata-direct fast path for unfiltered global aggregates
		// (COUNT/SUM/SUM(col +/-/* const)/AVG/MIN/MAX -> GranulesDecoded == 0).
		if rows, ok, err := cp.tryExecColumnarMetadataAggs(ctx, maxScan, stats); ok || err != nil {
			return rows, err
		}
	}

	workers := cp.opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
	}

	if cp.hasGroupBy {
		return cp.execColumnarGroupBy(ctx, workers, maxMem, maxScan, stats)
	}
	return cp.execColumnarRows(ctx, workers, maxMem, maxScan, stats)
}

func (cp *CompiledPlan) tryExecColumnarMetadataAggs(ctx context.Context, maxScan int64, stats *ExecutionStats) ([]Row, bool, error) {
	if len(cp.groupKeys) != 0 || cp.filterExpr != nil || len(cp.preProject) != 0 || len(cp.groupAggs) == 0 {
		return nil, false, nil
	}
	specs := make([]collections.ColumnMetadataAggSpec, len(cp.groupAggs))
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggCountStar}
		case AggCount:
			if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggCount, Column: cp.columnarFields[a.fastSlot]}
		case AggSum:
			if a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			colName := cp.columnarFields[a.fastSlot]
			switch a.fastKind {
			case aggFastField:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSum, Column: colName}
			case aggFastFieldAddInt:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumAddConst, Column: colName, Const: a.fastConst}
			case aggFastFieldSubInt:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumSubConst, Column: colName, Const: a.fastConst}
			case aggFastFieldMulInt:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumMulConst, Column: colName, Const: a.fastConst}
			default:
				return nil, false, nil
			}
		case AggAvg:
			if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggAvg, Column: cp.columnarFields[a.fastSlot]}
		case AggMin:
			if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggMin, Column: cp.columnarFields[a.fastSlot]}
		case AggMax:
			if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggMax, Column: cp.columnarFields[a.fastSlot]}
		default:
			return nil, false, nil
		}
	}

	res, err := cp.col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if maxScan > 0 && res.RowsExamined > maxScan {
		return nil, false, ErrScanLimitExceeded
	}
	stats.RowsExamined = res.RowsExamined
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.GroupsCreated = 1
	tup := make([]Value, len(res.Values))
	for i, v := range res.Values {
		if !v.HasValue {
			tup[i] = NullValue()
		} else if v.IsFloat {
			if cp.opts.ExactIntSumString && i < len(cp.groupAggs) && cp.groupAggs[i].op == AggSum {
				return nil, false, nil
			}
			tup[i] = Float64Value(v.Float64)
		} else {
			tup[i] = Int64Value(v.Int64)
		}
	}
	rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{tup}, stats)
	return rows, true, err
}

func (cp *CompiledPlan) extractColumnarZonePredicates() []collections.ColumnZonePredicate {
	if cp.plan.Filter == nil || cp.opts.NullSemantics != NullSemanticsSQL {
		return nil
	}
	colByPath := make(map[string]string, len(cp.projectedFields))
	for i, p := range cp.projectedFields {
		if i < len(cp.columnarFields) {
			colByPath[p] = cp.columnarFields[i]
		}
	}
	var out []collections.ColumnZonePredicate
	var walk func(e *Expr)
	walk = func(e *Expr) {
		if e == nil {
			return
		}
		if e.Kind == ExprBinary && e.BinOp == OpAnd {
			walk(e.Left)
			walk(e.Right)
			return
		}
		if e.Kind == ExprLike && e.Child != nil && e.Child.Kind == ExprFieldRef {
			if col, ok := colByPath[e.Child.Path]; ok {
				out = append(out, collections.ColumnZonePredicate{
					Column:          col,
					Op:              collections.ColumnZoneOpLike,
					IsString:        true,
					StrVal:          e.Pattern,
					CaseInsensitive: e.CaseInsensitive,
					Negated:         e.Negated,
				})
			}
			return
		}
		if e.Kind == ExprInList && e.Child != nil && e.Child.Kind == ExprFieldRef && len(e.List) > 0 {
			col, ok := colByPath[e.Child.Path]
			if !ok {
				return
			}
			if e.List[0].Kind == KindInt64 {
				set := make([]int64, 0, len(e.List))
				allInt := true
				for _, v := range e.List {
					if v.Kind != KindInt64 {
						allInt = false
						break
					}
					set = append(set, v.I64)
				}
				if allInt {
					out = append(out, collections.ColumnZonePredicate{
						Column:  col,
						Op:      collections.ColumnZoneOpIn,
						IntSet:  set,
						Negated: e.Negated,
					})
				}
			} else if e.List[0].Kind == KindString {
				set := make([]string, 0, len(e.List))
				allStr := true
				for _, v := range e.List {
					if v.Kind != KindString {
						allStr = false
						break
					}
					set = append(set, v.AsString())
				}
				if allStr {
					out = append(out, collections.ColumnZonePredicate{
						Column:   col,
						Op:       collections.ColumnZoneOpIn,
						IsString: true,
						StrSet:   set,
						Negated:  e.Negated,
					})
				}
			}
			return
		}
		if e.Kind == ExprBinary && e.Left != nil && e.Right != nil {
			var fieldPath string
			var lit Value
			var op BinaryOp
			if e.Left.Kind == ExprFieldRef && (e.Right.Kind == ExprLiteral || e.Right.Kind == ExprParamRef) {
				fieldPath = e.Left.Path
				lit = resolveZoneLit(e.Right, cp.opts.Params)
				op = e.BinOp
			} else if e.Right.Kind == ExprFieldRef && (e.Left.Kind == ExprLiteral || e.Left.Kind == ExprParamRef) {
				fieldPath = e.Right.Path
				lit = resolveZoneLit(e.Left, cp.opts.Params)
				op = flipZoneBinOp(e.BinOp)
			} else {
				return
			}
			col, ok := colByPath[fieldPath]
			if !ok {
				return
			}
			var zop collections.ColumnZoneOp
			switch op {
			case OpEq:
				zop = collections.ColumnZoneOpEq
			case OpNeq:
				zop = collections.ColumnZoneOpNeq
			case OpLt:
				zop = collections.ColumnZoneOpLt
			case OpLte:
				zop = collections.ColumnZoneOpLte
			case OpGt:
				zop = collections.ColumnZoneOpGt
			case OpGte:
				zop = collections.ColumnZoneOpGte
			default:
				return
			}
			switch lit.Kind {
			case KindInt64:
				out = append(out, collections.ColumnZonePredicate{
					Column: col,
					Op:     zop,
					IntVal: lit.I64,
				})
			case KindString:
				out = append(out, collections.ColumnZonePredicate{
					Column:   col,
					Op:       zop,
					IsString: true,
					StrVal:   lit.AsString(),
				})
			}
		}
	}
	walk(cp.plan.Filter)
	return out
}

func resolveZoneLit(e *Expr, _ []Value) Value {
	if e.Kind == ExprLiteral {
		return e.Lit
	}
	return NullValue()
}

func flipZoneBinOp(op BinaryOp) BinaryOp {
	switch op {
	case OpLt:
		return OpGt
	case OpLte:
		return OpGte
	case OpGt:
		return OpLt
	case OpGte:
		return OpLte
	default:
		return op
	}
}

func fillTupleFromColumnBatch(dst []Value, cols []collections.ProjectedColumnSlice, rowIdx int) {
	for ci := range cols {
		col := &cols[ci]
		if col.Missing != nil && col.Missing[rowIdx] {
			dst[ci] = MissingValue()
			continue
		}
		if col.Valid != nil && !col.Valid[rowIdx] {
			dst[ci] = NullValue()
			continue
		}
		switch col.Kind {
		case collections.ProjectedColumnInt64:
			dst[ci] = Int64Value(col.Int64s[rowIdx])
		case collections.ProjectedColumnFloat64:
			dst[ci] = Float64Value(col.Float64s[rowIdx])
		case collections.ProjectedColumnBool:
			dst[ci] = BoolValue(col.Bools[rowIdx])
		case collections.ProjectedColumnString:
			if col.DictBytes != nil {
				code := col.DictCodes[rowIdx]
				if code >= 0 && int(code) < len(col.DictBytes) {
					dst[ci] = StringBytesValue(col.DictBytes[code])
				} else {
					dst[ci] = NullValue()
				}
			} else if col.Dict != nil {
				code := col.DictCodes[rowIdx]
				if code >= 0 && int(code) < len(col.Dict) {
					dst[ci] = StringValue(col.Dict[code])
				} else {
					dst[ci] = NullValue()
				}
			} else {
				dst[ci] = StringValue(col.Strings[rowIdx])
			}
		case collections.ProjectedColumnBytes:
			dst[ci] = BytesValue(col.Bytes[rowIdx])
		default:
			dst[ci] = NullValue()
		}
	}
}

func (cp *CompiledPlan) execColumnarGroupBy(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, error) {
	if rows, handled, err := cp.tryExecColumnarGroupByFoldedOrEarlyExit(ctx, workers, maxMem, maxScan, stats); handled || err != nil {
		return rows, err
	}
	if len(cp.groupKeys) == 0 && len(cp.preProject) == 0 && cp.filterExpr == nil && len(cp.groupAggs) == 1 && cp.groupAggs[0].op == AggCountDistinct && cp.groupAggs[0].fastKind == aggFastField && cp.groupAggs[0].fastSlot >= 0 && cp.groupAggs[0].fastSlot < len(cp.columnarFields) {
		rows, used, err := cp.execColumnarGlobalInt64CountDistinct(ctx, cp.groupAggs[0].fastSlot, workers, maxMem, maxScan, stats)
		if err != nil || used {
			return rows, err
		}
	}
	if rows, used, err := cp.tryExecColumnarGlobalStringCountDistinct(ctx, workers, maxMem, maxScan, stats); err != nil || used {
		return rows, err
	}
	if phPlan, ok := cp.compilePairHashCountDistinct(); ok {
		rows, used, err := cp.execColumnarPairHashCountDistinct(ctx, phPlan, workers, maxMem, maxScan, stats)
		if err != nil {
			if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
				stats.Route = RouteParallelProjectedScan
				return cp.execParallelProjectedScan(ctx, stats)
			}
			return nil, err
		}
		if used {
			return rows, nil
		}
	}
	if rows, used, err := cp.tryExecColumnarRadixGroupBy(ctx, workers, maxMem, maxScan, stats); err != nil || used {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			stats.Route = RouteParallelProjectedScan
			return cp.execParallelProjectedScan(ctx, stats)
		}
		return rows, err
	}

	var (
		scanCount        atomic.Int64
		totalMem         atomic.Int64
		workerTbl        = make([]*arenaGroupTable, workers)
		workerScr        = make([]*ExecutorScratch, workers)
		workerSelRows    = make([][]int, workers)
		workerLutScratch = make([][]uint8, workers)
	)
	defer func() {
		for _, s := range workerScr {
			if s != nil {
				s.Release()
			}
		}
	}()

	getWorkerState := func(workerID int) (*arenaGroupTable, *ExecutorScratch, error) {
		if workerID < 0 || workerID >= len(workerTbl) {
			return nil, nil, collections.ErrColumnQueryPlanUnsupported
		}
		if workerTbl[workerID] != nil {
			return workerTbl[workerID], workerScr[workerID], nil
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
			return nil, nil, err
		}
		tbl.exactIntSumString = cp.opts.ExactIntSumString
		// Each worker owns its exclusive slot workerID in [0, workers).
		workerTbl[workerID] = tbl
		workerScr[workerID] = scratch
		return tbl, scratch, nil
	}

	zonePreds := cp.extractColumnarZonePredicates()
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	fastKeySlot, fastAggs, hasFastSingleKey := cp.compileFastSingleKeyGroupBy()
	dictEvalPlan, hasDictEvalPlan := cp.compileColumnarDictEvalPlan()
	emptyMeta := RowMeta{}
	_, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:        workers,
		ZonePredicates: zonePreds,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		tbl, scratch, err := getWorkerState(workerID)
		if err != nil {
			return err
		}
		visCount := int64(batch.Rows)
		if batch.Visible != nil {
			visCount = 0
			for _, v := range batch.Visible {
				if v {
					visCount++
				}
			}
		}
		if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
			return ErrScanLimitExceeded
		}
		if cp.filterExpr == nil && hasFastSingleKey {
			if handled, err := accumulateDictKeyPart(batch, fastKeySlot, fastAggs, false, nil, tbl, scratch); handled {
				return err
			}
			if handled, err := accumulateInt64KeyPart(batch, fastKeySlot, fastAggs, false, nil, tbl, scratch); handled {
				return err
			}
		}
		if cp.filterExpr == nil && hasDictEvalPlan {
			if handled, err := accumulateColumnarDictEvalPart(ctx, batch, dictEvalPlan, false, nil, tbl, scratch); handled {
				return err
			}
		}
		if hasFastFilter {
			// Ultra-fast COUNT(*) with no group keys and no preProject: no row-index staging or tuple materialization.
			if len(cp.groupKeys) == 0 && len(cp.preProject) == 0 && len(cp.groupAggs) == 1 && cp.groupAggs[0].op == AggCountStar {
				if cnt, ok := countColumnarDictFilterMatches(batch, fastFilter, &workerSelRows[workerID], &workerLutScratch[workerID], cp.opts.NullSemantics); ok {
					if cnt > 0 {
						idx, err := tbl.findOrCreateGroupWithHash(0, nil)
						if err != nil {
							return err
						}
						tbl.aggs[idx*len(tbl.aggSpecs)].count += cnt
					}
					return nil
				}
			}
			if matched, ok := evalColumnarDictFilterMask(batch, fastFilter, workerSelRows[workerID][:0], &workerLutScratch[workerID], cp.opts.NullSemantics); ok {
				workerSelRows[workerID] = matched[:0]
				if hasFastSingleKey {
					if handled, err := accumulateDictKeyPart(batch, fastKeySlot, fastAggs, true, matched, tbl, scratch); handled {
						return err
					}
					if handled, err := accumulateInt64KeyPart(batch, fastKeySlot, fastAggs, true, matched, tbl, scratch); handled {
						return err
					}
				}
				if hasDictEvalPlan {
					if handled, err := accumulateColumnarDictEvalPart(ctx, batch, dictEvalPlan, true, matched, tbl, scratch); handled {
						return err
					}
				}
				for _, r := range matched {
					fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
					for _, pp := range cp.preProject {
						v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
						if err != nil {
							return err
						}
						scratch.Tuple[pp.slotIdx] = v
					}
					if err := tbl.UpdateRow(scratch.Tuple, emptyMeta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena); err != nil {
						return err
					}
					scratch.RowArena.Reset()
				}
				return nil
			}
		}
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
			if cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return err
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return err
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			if err := tbl.UpdateRow(scratch.Tuple, emptyMeta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena); err != nil {
				return err
			}
			scratch.RowArena.Reset()
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			stats.Route = RouteParallelProjectedScan
			return cp.execParallelProjectedScan(ctx, stats)
		}
		return nil, err
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0

	var nonEmpty []*arenaGroupTable
	var nonEmptyIdx []int
	for i, t := range workerTbl {
		if t != nil && len(t.entries) > 0 {
			nonEmpty = append(nonEmpty, t)
			nonEmptyIdx = append(nonEmptyIdx, i)
		}
	}

	if len(nonEmpty) == 0 {
		stats.MemoryBytesUsed = totalMem.Load()
		if len(cp.groupKeys) == 0 {
			emptyRow := make([]Value, len(cp.groupAggs))
			for i, a := range cp.groupAggs {
				if a.op == AggCountStar || a.op == AggCount || a.op == AggCountDistinct {
					emptyRow[i] = Int64Value(0)
				} else {
					emptyRow[i] = NullValue()
				}
			}
			stats.GroupsCreated = 1
			return cp.finalizeGroupedTuples(ctx, [][]Value{emptyRow}, stats)
		}
		return nil, nil
	}

	type mergeItem struct {
		tbl    *arenaGroupTable
		scrIdx int
	}
	items := make([]mergeItem, len(nonEmpty))
	for i := range nonEmpty {
		items[i] = mergeItem{tbl: nonEmpty[i], scrIdx: nonEmptyIdx[i]}
	}
	for len(items) > 1 {
		pairCount := len(items) / 2
		nextLen := pairCount + (len(items) % 2)
		nextItems := make([]mergeItem, nextLen)
		var mergeErr error
		var errOnce sync.Once
		var wg sync.WaitGroup
		for p := 0; p < pairCount; p++ {
			a := items[2*p]
			b := items[2*p+1]
			if len(b.tbl.entries) > len(a.tbl.entries) {
				a, b = b, a
			}
			wg.Add(1)
			go func(outIdx int, dst, src mergeItem) {
				defer wg.Done()
				dst.tbl.reserveForMerge(len(src.tbl.entries))
				if err := dst.tbl.Merge(src.tbl); err != nil {
					errOnce.Do(func() { mergeErr = err })
					return
				}
				if err := dst.tbl.commitMemory(); err != nil {
					errOnce.Do(func() { mergeErr = err })
					return
				}
				src.tbl.releaseMemory()
				if workerScr[src.scrIdx] != nil {
					workerScr[src.scrIdx].Release()
					workerScr[src.scrIdx] = nil
				}
				nextItems[outIdx] = dst
			}(p, a, b)
		}
		if len(items)%2 == 1 {
			nextItems[nextLen-1] = items[len(items)-1]
		}
		wg.Wait()
		if mergeErr != nil {
			return nil, mergeErr
		}
		items = nextItems
	}
	merged := items[0].tbl
	stats.GroupsCreated = int64(len(merged.entries))
	stats.MemoryBytesUsed = totalMem.Load()
	return cp.finalizeGroupedTable(ctx, merged, stats)
}

func (cp *CompiledPlan) execColumnarRows(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, error) {
	canEarlyStop := !cp.plan.Distinct && len(cp.plan.OrderBy) == 0 && cp.plan.Limit > 0
	var earlyStopTarget int64
	if canEarlyStop {
		off64 := int64(cp.plan.Offset)
		lim64 := int64(cp.plan.Limit)
		if lim64 > math.MaxInt64-off64 {
			canEarlyStop = false
		} else {
			earlyStopTarget = off64 + lim64
		}
	}

	if canEarlyStop && maxScan > 0 && workers > 1 {
		workers = 1
	}

	var (
		scanCount   atomic.Int64
		emitCount   atomic.Int64
		totalMem    atomic.Int64
		fatalErr    atomic.Pointer[error]
		workerRows  = make([][]stagedRow, workers)
		workerHeaps = make([]*columnarTopKHeap, workers)
	)
	recordFatal := func(e error) error {
		if e != nil && !errors.Is(e, errUnnestEarlyStop) {
			fatalErr.CompareAndSwap(nil, &e)
		}
		return e
	}
	zonePreds := cp.extractColumnarZonePredicates()
	var topKBound *collections.ColumnTopKBound
	topKOrderSlot := -1
	useBoundedTopK := !cp.plan.Distinct && len(cp.orderBy) > 0 && cp.plan.Limit > 0 && cp.havingExpr == nil
	var topKCap int
	if useBoundedTopK {
		off64 := int64(cp.plan.Offset)
		lim64 := int64(cp.plan.Limit)
		if lim64 > math.MaxInt64-off64 || off64+lim64 > int64(math.MaxInt) || off64+lim64 > 100000 {
			useBoundedTopK = false
		} else {
			topKCap = int(off64 + lim64)
			if len(cp.preProject) == 0 && len(cp.orderBy) == 1 {
				if slot := directFieldSlot(cp.orderBy[0].expr); slot >= 0 && slot < len(cp.columnarFields) {
					topKOrderSlot = slot
					topKBound = &collections.ColumnTopKBound{
						Column: cp.columnarFields[slot],
						Desc:   cp.orderBy[0].desc,
					}
				}
			}
		}
	}

	emptyMeta := RowMeta{}
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	includeDocIDs := !cp.opts.OmitRowID || (len(cp.orderBy) > 0 && !cp.opts.SkipOrderByDocIDTieBreak)
	_, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:        workers,
		IncludeDocIDs:  includeDocIDs,
		ZonePredicates: zonePreds,
		TopKBound:      topKBound,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		scratch.EnsureTuple(cp.totalRowSlots)

		var local []stagedRow
		var localHeap *columnarTopKHeap
		if useBoundedTopK {
			if workerID < 0 || workerID >= len(workerHeaps) {
				return recordFatal(collections.ErrColumnQueryPlanUnsupported)
			}
			localHeap = workerHeaps[workerID]
			if localHeap == nil {
				localHeap = &columnarTopKHeap{
					limit:     topKCap,
					orderBy:   cp.orderBy,
					semantics: cp.opts.NullSemantics,
				}
				workerHeaps[workerID] = localHeap
			}
		}
		var localScanned int64
		flushLocal := func() error {
			if maxScan <= 0 {
				scanCount.Add(localScanned)
			}
			if len(local) > 0 {
				if workerID < 0 || workerID >= len(workerRows) {
					return collections.ErrColumnQueryPlanUnsupported
				}
				workerRows[workerID] = append(workerRows[workerID], local...)
			}
			return nil
		}
		stageMatchedRow := func(r int) error {
			if canEarlyStop && emitCount.Add(1) > earlyStopTarget {
				if err := flushLocal(); err != nil {
					return recordFatal(err)
				}
				return errUnnestEarlyStop
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return recordFatal(err)
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			if localHeap != nil {
				// Fast pre-check against shared/local numeric Top-K bound before cloning tuple.
				if topKOrderSlot >= 0 && len(localHeap.entries) >= topKCap {
					cand := scratch.Tuple[topKOrderSlot]
					if cand.Kind == KindInt64 && topKBound != nil {
						if bVal, active := topKBound.Current(); active {
							if (topKBound.Desc && cand.I64 < bVal) || (!topKBound.Desc && cand.I64 > bVal) {
								scratch.RowArena.Reset()
								return nil
							}
						}
					}
				}
				keys := make([]Value, len(cp.orderBy))
				entryBytes := int64(len(cp.orderBy)+cp.totalRowSlots) * valueElemSize
				for oi, ob := range cp.orderBy {
					kv, err := ob.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return recordFatal(err)
					}
					keys[oi] = CloneValueOwned(kv)
					entryBytes += ValueApproxBytes(keys[oi])
				}
				var idCopy []byte
				if r < len(batch.DocIDs) && len(batch.DocIDs[r]) > 0 {
					idCopy = append([]byte(nil), batch.DocIDs[r]...)
					entryBytes += int64(len(idCopy))
				}
				candEntry := columnarTopKEntry{id: idCopy, keys: keys, bytes: entryBytes}
				if len(localHeap.entries) >= localHeap.limit && localHeap.cmp(candEntry, localHeap.entries[0]) >= 0 {
					scratch.RowArena.Reset()
					return nil
				}
				tup := make([]Value, cp.totalRowSlots)
				for ti := range tup {
					tup[ti] = CloneValueOwned(scratch.Tuple[ti])
					entryBytes += ValueApproxBytes(tup[ti])
				}
				candEntry.tuple = tup
				candEntry.bytes = entryBytes
				deltaBytes := entryBytes
				if len(localHeap.entries) >= localHeap.limit {
					deltaBytes -= localHeap.entries[0].bytes
				}
				if totalMem.Add(deltaBytes) > maxMem {
					totalMem.Add(-deltaBytes)
					return recordFatal(ErrMemoryLimitExceeded)
				}
				localHeap.push(candEntry)
				if topKBound != nil && len(localHeap.entries) >= topKCap && len(localHeap.entries[0].keys) > 0 && localHeap.entries[0].keys[0].Kind == KindInt64 {
					topKBound.Update(localHeap.entries[0].keys[0].I64)
				}
				scratch.RowArena.Reset()
				return nil
			}
			tup := make([]Value, cp.totalRowSlots)
			rowBytes := int64(cp.totalRowSlots) * valueElemSize
			for ti := range tup {
				tup[ti] = CloneValueOwned(scratch.Tuple[ti])
				rowBytes += ValueApproxBytes(tup[ti])
			}
			var idCopy []byte
			if r < len(batch.DocIDs) && len(batch.DocIDs[r]) > 0 {
				idCopy = append([]byte(nil), batch.DocIDs[r]...)
				rowBytes += int64(len(idCopy))
			}
			if totalMem.Add(rowBytes) > maxMem {
				return recordFatal(ErrMemoryLimitExceeded)
			}
			local = append(local, stagedRow{id: idCopy, tuple: tup})
			scratch.RowArena.Reset()
			if canEarlyStop && emitCount.Load() >= earlyStopTarget {
				if err := flushLocal(); err != nil {
					return recordFatal(err)
				}
				return errUnnestEarlyStop
			}
			return nil
		}

		if hasFastFilter && (maxScan <= 0 || !canEarlyStop) {
			var selRows []int
			var lutScratch []uint8
			if matched, ok := evalColumnarDictFilterMask(batch, fastFilter, selRows, &lutScratch, cp.opts.NullSemantics); ok {
				visCount := int64(batch.Rows)
				if batch.Visible != nil {
					visCount = 0
					for _, v := range batch.Visible {
						if v {
							visCount++
						}
					}
				}
				if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
					return recordFatal(ErrScanLimitExceeded)
				}
				for i, r := range matched {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return recordFatal(err)
						}
					}
					if canEarlyStop && emitCount.Load() >= earlyStopTarget {
						if err := flushLocal(); err != nil {
							return recordFatal(err)
						}
						return errUnnestEarlyStop
					}
					fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
					if err := stageMatchedRow(r); err != nil {
						return err
					}
				}
				return recordFatal(flushLocal())
			}
		}

		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return recordFatal(err)
				}
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			if canEarlyStop && emitCount.Load() >= earlyStopTarget {
				if err := flushLocal(); err != nil {
					return recordFatal(err)
				}
				return errUnnestEarlyStop
			}
			localScanned++
			if maxScan > 0 && scanCount.Add(1) > maxScan {
				return recordFatal(ErrScanLimitExceeded)
			}
			fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
			if cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return recordFatal(err)
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			if err := stageMatchedRow(r); err != nil {
				return err
			}
		}
		return recordFatal(flushLocal())
	})
	if fe := fatalErr.Load(); fe != nil {
		err = *fe
	}
	if err != nil && !errors.Is(err, errUnnestEarlyStop) {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			stats.Route = RouteParallelProjectedScan
			return cp.execParallelProjectedScan(ctx, stats)
		}
		return nil, err
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.MemoryBytesUsed = totalMem.Load()

	var totalStaged int
	for _, lr := range workerRows {
		totalStaged += len(lr)
	}
	for _, h := range workerHeaps {
		if h != nil {
			totalStaged += len(h.entries)
		}
	}
	staged := make([]stagedRow, 0, totalStaged)
	for _, lr := range workerRows {
		staged = append(staged, lr...)
	}
	for _, h := range workerHeaps {
		if h != nil {
			for _, e := range h.entries {
				staged = append(staged, stagedRow{id: e.id, tuple: e.tuple})
			}
		}
	}
	return cp.finishStagedPipeline(ctx, staged, stats)
}

type columnarTopKEntry struct {
	id    []byte
	keys  []Value
	tuple []Value
	bytes int64
}

type columnarTopKHeap struct {
	limit     int
	orderBy   []compiledOrderBy
	semantics NullSemantics
	entries   []columnarTopKEntry
}

func (h *columnarTopKHeap) cmp(a, b columnarTopKEntry) int {
	return compareQueryTopK(a.keys, a.id, b.keys, b.id, h.orderBy, h.semantics)
}

func (h *columnarTopKHeap) push(e columnarTopKEntry) {
	if h.limit <= 0 {
		return
	}
	if len(h.entries) < h.limit {
		h.entries = append(h.entries, e)
		h.siftUp(len(h.entries) - 1)
		return
	}
	if h.cmp(e, h.entries[0]) >= 0 {
		return
	}
	h.entries[0] = e
	h.siftDown(0)
}

func (h *columnarTopKHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		if h.cmp(h.entries[parent], h.entries[idx]) >= 0 {
			break
		}
		h.entries[parent], h.entries[idx] = h.entries[idx], h.entries[parent]
		idx = parent
	}
}

func (h *columnarTopKHeap) siftDown(idx int) {
	n := len(h.entries)
	for {
		left := 2*idx + 1
		if left >= n {
			break
		}
		best := left
		right := left + 1
		if right < n && h.cmp(h.entries[right], h.entries[left]) > 0 {
			best = right
		}
		if h.cmp(h.entries[idx], h.entries[best]) >= 0 {
			break
		}
		h.entries[idx], h.entries[best] = h.entries[best], h.entries[idx]
		idx = best
	}
}

// execLateMaterializedTopNColumnar executes Phase 1 of RouteLateMaterializedTopN
// (e.g. ClickBench Q23: SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY
// EventTime LIMIT 10) directly over typed_column_part columns (PrimaryDocsRead == 0)
// using compressed-domain / grep-style contiguous dictionary filtering, returning
// only the winning <= topKLimit document IDs for Phase 2 full-document fetch.
func (cp *CompiledPlan) execLateMaterializedTopNColumnar(
	ctx context.Context,
	stats *ExecutionStats,
	topKLimit int,
	maxMem int64,
	workers int,
) ([]queryTopKEntry, bool, error) {
	var (
		scanCount   atomic.Int64
		heapMem     atomic.Int64
		workerHeaps = make([]*queryTopKHeap, workers)
		workerScrat = make([]*ExecutorScratch, workers)
		workerMatch = make([][]int, workers)
		workerLUT   = make([][]uint8, workers)
	)
	defer func() {
		for _, s := range workerScrat {
			if s != nil {
				s.Release()
			}
		}
	}()

	fastPreds := cp.lateMatColumnarFastFilter
	numFields := len(cp.lateMatScanFields)

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.lateMatColumnarCols, collections.ColumnarBatchScanOptions{
		Workers:       workers,
		ReadIntegrity: collections.ColumnAssetReadIntegrityCachedVerify,
		IncludeDocIDs: true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= len(workerHeaps) {
			return errors.New("query: late-mat columnar workerID out of range")
		}
		scratch := workerScrat[workerID]
		if scratch == nil {
			scratch = AcquireExecutorScratch(maxMem)
			scratch.EnsureTuple(numFields)
			workerScrat[workerID] = scratch
		}
		localHeap := workerHeaps[workerID]
		if localHeap == nil {
			localHeap = newQueryTopKHeap(cp.lateMatOrderBy, cp.opts.NullSemantics, topKLimit, maxMem, &heapMem)
			workerHeaps[workerID] = localHeap
		}
		keyBuf := make([]Value, len(cp.lateMatOrderBy))

		if batch.Rows == 0 {
			return nil
		}
		vis := batch.Visible
		var visCount int64
		if vis == nil {
			visCount = int64(batch.Rows)
		} else {
			for r := 0; r < batch.Rows; r++ {
				if vis[r] {
					visCount++
				}
			}
		}
		if cp.opts.MaxScanDocs > 0 && scanCount.Add(visCount) > cp.opts.MaxScanDocs {
			return ErrScanLimitExceeded
		}

		// Fast path: compressed-domain + grep-style contiguous dictionary filter.
		if len(fastPreds) > 0 {
			if matched, ok := evalColumnarDictFilterMask(batch, fastPreds, workerMatch[workerID], &workerLUT[workerID], cp.opts.NullSemantics); ok {
				workerMatch[workerID] = matched
				for _, r := range matched {
					if r < 0 || r >= len(batch.DocIDs) || len(batch.DocIDs[r]) == 0 {
						continue
					}
					fillTupleFromColumnBatch(scratch.Tuple[:numFields], batch.Columns, r)
					meta := RowMeta{ID: batch.DocIDs[r]}
					for oi, ob := range cp.lateMatOrderBy {
						v, eErr := ob.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
						if eErr != nil {
							return eErr
						}
						keyBuf[oi] = v
					}
					if err := localHeap.consider(batch.DocIDs[r], keyBuf); err != nil {
						return err
					}
					scratch.RowArena.Reset()
				}
				return nil
			}
		}

		// General columnar filter fallback (still zero primary document reads).
		for r := 0; r < batch.Rows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if r >= len(batch.DocIDs) || len(batch.DocIDs[r]) == 0 {
				continue
			}
			fillTupleFromColumnBatch(scratch.Tuple[:numFields], batch.Columns, r)
			meta := RowMeta{ID: batch.DocIDs[r]}
			if cp.lateMatFilter != nil {
				ok, fErr := cp.lateMatFilter.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if fErr != nil {
					return fErr
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			for oi, ob := range cp.lateMatOrderBy {
				v, eErr := ob.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if eErr != nil {
					return eErr
				}
				keyBuf[oi] = v
			}
			if err := localHeap.consider(batch.DocIDs[r], keyBuf); err != nil {
				return err
			}
			scratch.RowArena.Reset()
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			return nil, false, nil
		}
		return nil, false, err
	}

	stats.RowsExamined += scanStats.VisibleRows
	if used := heapMem.Load(); used > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = used
	}

	merged := newQueryTopKHeap(cp.lateMatOrderBy, cp.opts.NullSemantics, topKLimit, maxMem, &heapMem)
	for _, lh := range workerHeaps {
		if lh == nil {
			continue
		}
		for _, e := range lh.entries {
			if err := merged.consider(e.id, e.keys); err != nil {
				return nil, false, err
			}
		}
	}
	return merged.sortedEntries(), true, nil
}

func (cp *CompiledPlan) execColumnarGlobalInt64CountDistinct(
	ctx context.Context,
	colSlot int,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	const (
		numShards          = 64
		shardInitBytes     = 128
		distinctEntryBytes = 24
		maxShardFlushBatch = 256
	)
	chunkCap := maxShardFlushBatch
	if maxMem > 0 {
		// Keep worst-case retained staging buffers well within maxMem (at most 1/4 of budget).
		perShardCap := (maxMem / 4) / (int64(max(workers, 1)) * int64(numShards) * 8)
		if perShardCap < 0 {
			perShardCap = 0
		}
		if perShardCap < int64(chunkCap) {
			chunkCap = int(perShardCap)
		}
	}
	var (
		scanCount   atomic.Int64
		distinctMem atomic.Int64
		nonInt64    atomic.Bool
		shardMu     [numShards]sync.Mutex
		shards      [numShards]map[int64]struct{}
	)
	workerBufs := make([][numShards][]int64, workers)
	flushShard := func(s uint64, buf []int64) error {
		if len(buf) == 0 {
			return nil
		}
		shardMu[s].Lock()
		m := shards[s]
		var deltaBytes int64
		if m == nil {
			if distinctMem.Add(shardInitBytes) > maxMem && maxMem > 0 {
				distinctMem.Add(-shardInitBytes)
				shardMu[s].Unlock()
				return ErrMemoryLimitExceeded
			}
			m = make(map[int64]struct{})
			shards[s] = m
		}
		before := len(m)
		for _, v := range buf {
			m[v] = struct{}{}
		}
		deltaBytes = int64(len(m)-before) * distinctEntryBytes
		shardMu[s].Unlock()
		if deltaBytes > 0 {
			if distinctMem.Add(deltaBytes) > maxMem && maxMem > 0 {
				return ErrMemoryLimitExceeded
			}
		}
		return nil
	}
	_, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers: workers,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if nonInt64.Load() {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if colSlot >= len(batch.Columns) || batch.Columns[colSlot].Kind != collections.ProjectedColumnInt64 {
			nonInt64.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		col := batch.Columns[colSlot]
		vals := col.Int64s
		if len(vals) != batch.Rows {
			nonInt64.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		vis := batch.Visible
		visCount := int64(batch.Rows)
		if vis != nil {
			visCount = 0
			for _, v := range vis {
				if v {
					visCount++
				}
			}
		}
		if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
			return ErrScanLimitExceeded
		}
		valid := col.Valid
		missing := col.Missing
		var localBufPtr *[numShards][]int64
		var fallbackBuf [numShards][]int64
		var fallbackAllocBytes int64
		if chunkCap > 0 {
			if workerID >= 0 && workerID < len(workerBufs) {
				localBufPtr = &workerBufs[workerID]
				for s := range localBufPtr {
					localBufPtr[s] = localBufPtr[s][:0]
				}
			} else {
				localBufPtr = &fallbackBuf
				defer func() {
					if fallbackAllocBytes > 0 {
						distinctMem.Add(-fallbackAllocBytes)
					}
				}()
			}
		}
		for r := 0; r < batch.Rows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			if (valid != nil && !valid[r]) || (missing != nil && missing[r]) {
				continue
			}
			v := vals[r]
			h := uint64(v) * 0x9e3779b97f4a7c15
			s := (h >> 58) & (numShards - 1)
			if chunkCap == 0 {
				var single [1]int64
				single[0] = v
				if err := flushShard(s, single[:]); err != nil {
					return err
				}
				continue
			}
			if cap(localBufPtr[s]) == 0 {
				bufBytes := int64(chunkCap) * 8
				if distinctMem.Add(bufBytes) > maxMem && maxMem > 0 {
					distinctMem.Add(-bufBytes)
					return ErrMemoryLimitExceeded
				}
				if localBufPtr == &fallbackBuf {
					fallbackAllocBytes += bufBytes
				}
				localBufPtr[s] = make([]int64, 0, chunkCap)
			}
			localBufPtr[s] = append(localBufPtr[s], v)
			if len(localBufPtr[s]) >= chunkCap {
				if err := flushShard(s, localBufPtr[s]); err != nil {
					return err
				}
				localBufPtr[s] = localBufPtr[s][:0]
			}
		}
		if chunkCap > 0 {
			for s := uint64(0); s < numShards; s++ {
				if err := flushShard(s, localBufPtr[s]); err != nil {
					return err
				}
				localBufPtr[s] = localBufPtr[s][:0]
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || nonInt64.Load() {
			return nil, false, nil
		}
		return nil, true, err
	}
	var total int64
	for i := range shards {
		total += int64(len(shards[i]))
	}
	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.GroupsCreated = 1
	stats.MemoryBytesUsed = distinctMem.Load()
	rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{{Int64Value(total)}}, stats)
	return rows, true, err
}
