package query

import (
	"context"
	"errors"
	"math"
	"runtime"
	"strings"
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

	// Preserve O(1) zero-payload COUNT(*) fast path.
	if cp.hasGroupBy && cp.canUseFastCountStar() {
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
		stats.GroupsCreated = 1
		tup := make([]Value, len(cp.groupAggs))
		for i := range tup {
			tup[i] = Int64Value(cntRes.Count)
		}
		return cp.finalizeGroupedTuples(ctx, [][]Value{tup}, stats)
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
	var (
		scanCount atomic.Int64
		totalMem  atomic.Int64
		workerTbl = make([]*arenaGroupTable, workers)
		workerScr = make([]*ExecutorScratch, workers)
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
		// Each worker owns its exclusive slot workerID in [0, workers).
		workerTbl[workerID] = tbl
		workerScr[workerID] = scratch
		return tbl, scratch, nil
	}

	emptyMeta := RowMeta{}
	_, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers: workers,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		tbl, scratch, err := getWorkerState(workerID)
		if err != nil {
			return err
		}
		var localScanned int64
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			localScanned++
			if maxScan > 0 && scanCount.Add(1) > maxScan {
				return ErrScanLimitExceeded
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
		if maxScan <= 0 {
			scanCount.Add(localScanned)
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

	targetPos := 0
	totalEntries := len(nonEmpty[0].entries)
	for i := 1; i < len(nonEmpty); i++ {
		totalEntries += len(nonEmpty[i].entries)
		if len(nonEmpty[i].entries) > len(nonEmpty[targetPos].entries) {
			targetPos = i
		}
	}
	merged := nonEmpty[targetPos]
	merged.reserveForMerge(totalEntries - len(merged.entries))
	for i, src := range nonEmpty {
		if i == targetPos {
			continue
		}
		if err := merged.Merge(src); err != nil {
			return nil, err
		}
		idx := nonEmptyIdx[i]
		if workerScr[idx] != nil {
			workerScr[idx].Release()
			workerScr[idx] = nil
		}
	}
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
		scanCount  atomic.Int64
		emitCount  atomic.Int64
		totalMem   atomic.Int64
		fatalErr   atomic.Pointer[error]
		workerRows = make([][]stagedRow, workers)
	)
	recordFatal := func(e error) error {
		if e != nil && !errors.Is(e, errUnnestEarlyStop) {
			fatalErr.CompareAndSwap(nil, &e)
		}
		return e
	}
	emptyMeta := RowMeta{}

	_, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:       workers,
		IncludeDocIDs: true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		scratch.EnsureTuple(cp.totalRowSlots)

		var local []stagedRow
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
	staged := make([]stagedRow, 0, totalStaged)
	for _, lr := range workerRows {
		staged = append(staged, lr...)
	}
	return cp.finishStagedPipeline(ctx, staged, stats)
}
