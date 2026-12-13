package query

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/collections"
)

// columnarLateTopNMaxK caps Offset+Limit for 2-phase pure-columnar
// late-materialized Top-N execution so Phase 2 targeted row fetches remain
// strictly bounded and granule-selective.
const columnarLateTopNMaxK = 4096

type columnarLateTopNSpec struct {
	topKCap int

	// Phase 1: minimal filter + ORDER BY columns.
	phase1Cols          []string
	phase1FullSlots     []int
	phase1Filter        *CompiledExpr
	phase1FastFilter    []columnarFastPred
	hasPhase1FastFilter bool
	phase1OrderBy       []compiledOrderBy

	// Direct-field ORDER BY keys already captured in Phase 1 heap entries
	// (value is full-tuple slot index, or -1 if order key is a non-field expr).
	orderKeyToFullSlot []int

	// Phase 2: remaining output columns decoded only for the <= Limit winning rows.
	phase2Cols      []string
	phase2FullSlots []int

	// Optional shared int64 Top-K bound for part-level zone pruning in Phase 1.
	topKBoundCol       string
	topKBoundSlot      int
	topKBoundDesc      bool
	topKBoundNullsLast bool
	topKBoundSafe      bool
}

func (cp *CompiledPlan) tryPlanColumnarLateTopN(meta collections.CollectionMeta) bool {
	plan := cp.plan
	if cp.hasGroupBy || plan.GroupBy != nil || plan.Distinct || plan.Unnest != nil || plan.Lookup != nil || len(plan.PreProject) > 0 || cp.havingExpr != nil {
		return false
	}
	if len(plan.OrderBy) == 0 || plan.Limit <= 0 || plan.Offset < 0 || plan.Offset > math.MaxInt-plan.Limit {
		return false
	}
	topKCap := plan.Offset + plan.Limit
	if topKCap <= 0 || topKCap > columnarLateTopNMaxK {
		return false
	}
	if len(cp.columnarFields) <= 1 || len(cp.columnarFields) != len(cp.projectedFields) {
		return false
	}

	postProjectRawExpr := make(map[string]*Expr, len(plan.PostProject))
	for i, p := range cp.postProject {
		if i < len(plan.PostProject) {
			postProjectRawExpr[p.name] = plan.PostProject[i].Expr
		}
	}

	orderRawExprs := make([]*Expr, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		if ob.Expr != nil {
			orderRawExprs[i] = ob.Expr
			continue
		}
		if ob.Field == "" {
			return false
		}
		if rawExpr, isAlias := postProjectRawExpr[ob.Field]; isAlias {
			if rawExpr == nil {
				return false
			}
			orderRawExprs[i] = rawExpr
		} else {
			orderRawExprs[i] = Field(ob.Field)
		}
	}

	// Collect full-tuple slot indices referenced by Filter and OrderBy.
	phase1SlotSet := make(map[int]struct{}, len(plan.OrderBy)+4)
	var collectRawSlots func(e *Expr) bool
	collectRawSlots = func(e *Expr) bool {
		if e == nil {
			return true
		}
		switch e.Kind {
		case ExprFieldRef:
			if isMetadataField(e.Path) {
				return false
			}
			slot, ok := cp.slotIndex[e.Path]
			if !ok || slot < 0 || slot >= len(cp.columnarFields) {
				return false
			}
			phase1SlotSet[slot] = struct{}{}
			return true
		case ExprBinary:
			return collectRawSlots(e.Left) && collectRawSlots(e.Right)
		case ExprUnary, ExprInList, ExprLike, ExprRegex:
			return collectRawSlots(e.Child)
		case ExprFunc:
			for _, a := range e.Args {
				if !collectRawSlots(a) {
					return false
				}
			}
			return true
		case ExprLiteral, ExprParamRef:
			return true
		default:
			return false
		}
	}
	if !collectRawSlots(plan.Filter) {
		return false
	}
	for _, oe := range orderRawExprs {
		if !collectRawSlots(oe) {
			return false
		}
	}

	// Must have at least 1 Phase-1 column and strictly fewer than the full
	// projected columnar set so late materialization actually elides columns.
	if len(phase1SlotSet) == 0 || len(phase1SlotSet) >= len(cp.columnarFields) {
		return false
	}

	phase1FullSlots := make([]int, 0, len(phase1SlotSet))
	for s := range phase1SlotSet {
		phase1FullSlots = append(phase1FullSlots, s)
	}
	sort.Ints(phase1FullSlots)

	phase1Cols := make([]string, len(phase1FullSlots))
	fullToPhase1 := make(map[int]int, len(phase1FullSlots))
	for i, fullSlot := range phase1FullSlots {
		phase1Cols[i] = cp.columnarFields[fullSlot]
		fullToPhase1[fullSlot] = i
	}

	resolvePhase1Slot := func(path string) int {
		if fullSlot, ok := cp.slotIndex[path]; ok {
			if p1Slot, ok2 := fullToPhase1[fullSlot]; ok2 {
				return p1Slot
			}
		}
		return -100
	}

	var phase1Filter *CompiledExpr
	if plan.Filter != nil {
		var err error
		phase1Filter, err = CompileExpr(plan.Filter, resolvePhase1Slot, cp.opts.Params)
		if err != nil {
			return false
		}
	}

	phase1OrderBy := make([]compiledOrderBy, len(plan.OrderBy))
	orderKeyToFullSlot := make([]int, len(plan.OrderBy))
	capturedInOrderKey := make(map[int]bool, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		ce, err := CompileExpr(orderRawExprs[i], resolvePhase1Slot, cp.opts.Params)
		if err != nil {
			return false
		}
		phase1OrderBy[i] = compiledOrderBy{
			expr:      ce,
			desc:      ob.Desc,
			nullsLast: ob.NullsLast,
		}
		orderKeyToFullSlot[i] = -1
		if p1Slot := directFieldSlot(ce); p1Slot >= 0 && p1Slot < len(phase1FullSlots) {
			fullSlot := phase1FullSlots[p1Slot]
			orderKeyToFullSlot[i] = fullSlot
			capturedInOrderKey[fullSlot] = true
		}
	}

	// Determine which full-tuple slots are needed for final output materialization.
	var neededOutSlots map[int]bool
	if len(cp.postProject) > 0 {
		neededOutSlots = make(map[int]bool, len(cp.columnarFields))
		for _, pp := range cp.postProject {
			collectCompiledExprSlots(pp.expr, neededOutSlots)
		}
	}

	phase2Cols := make([]string, 0, len(cp.columnarFields))
	phase2FullSlots := make([]int, 0, len(cp.columnarFields))
	for fullSlot, colName := range cp.columnarFields {
		if capturedInOrderKey[fullSlot] {
			continue
		}
		if neededOutSlots != nil && !neededOutSlots[fullSlot] {
			continue
		}
		phase2Cols = append(phase2Cols, colName)
		phase2FullSlots = append(phase2FullSlots, fullSlot)
	}

	fastPreds, hasFast := compileColumnarFastFilter(phase1Filter)

	spec := &columnarLateTopNSpec{
		topKCap:             topKCap,
		phase1Cols:          phase1Cols,
		phase1FullSlots:     phase1FullSlots,
		phase1Filter:        phase1Filter,
		phase1FastFilter:    fastPreds,
		hasPhase1FastFilter: hasFast,
		phase1OrderBy:       phase1OrderBy,
		orderKeyToFullSlot:  orderKeyToFullSlot,
		phase2Cols:          phase2Cols,
		phase2FullSlots:     phase2FullSlots,
		topKBoundSlot:       -1,
	}

	// Enable shared int64 Top-K part-level zone pruning and min/max-first part
	// ordering whenever every ORDER BY key is a direct field reference, the
	// primary key is an integer field, and the Phase-1 filter is guaranteed
	// infallible. This guarantees that skipping parts/rows beyond the cutoff
	// can never suppress evaluation errors (e.g. division by zero) from either
	// computed secondary sort expressions or fallible filter expressions.
	allDirectOrderBy := len(phase1OrderBy) >= 1 && isInfallibleTopNExpr(phase1Filter)
	for _, ob := range phase1OrderBy {
		if slot := directFieldSlot(ob.expr); slot < 0 || slot >= len(phase1Cols) {
			allDirectOrderBy = false
			break
		}
	}
	if allDirectOrderBy {
		if p1Slot := directFieldSlot(phase1OrderBy[0].expr); p1Slot >= 0 && p1Slot < len(phase1Cols) {
			isIntZoneCol := false
			if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && layout.Enabled {
				fullSlot := phase1FullSlots[p1Slot]
				fieldPath := cp.projectedFields[fullSlot]
				for _, f := range layout.Fields {
					key := f.Path
					if key == "" {
						key = f.Name
					}
					if key == fieldPath || f.Name == phase1Cols[p1Slot] {
						isIntZoneCol = collections.ColumnarZoneOrderSupportsField(f)
						break
					}
				}
			}
			if isIntZoneCol {
				spec.topKBoundCol = phase1Cols[p1Slot]
				spec.topKBoundSlot = p1Slot
				spec.topKBoundDesc = phase1OrderBy[0].desc
				spec.topKBoundNullsLast = phase1OrderBy[0].nullsLast
				spec.topKBoundSafe = true
			}
		}
	}

	cp.colTopN = spec
	cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf(
		"2-phase columnar late-materialized Top-N (phase1Cols=%d, phase2Cols=%d, topK=%d)",
		len(phase1Cols), len(phase2Cols), topKCap,
	))
	return true
}

func isInfallibleTopNExpr(e *CompiledExpr) bool {
	if e == nil {
		return true
	}
	switch e.kind {
	case ExprFieldRef, ExprLiteral, ExprParamRef:
		return true
	case ExprUnary:
		switch e.unOp {
		case OpNot, OpIsNull, OpIsNotNull, OpExists:
			return isInfallibleTopNExpr(e.child)
		default:
			return false
		}
	case ExprBinary:
		switch e.binOp {
		case OpAnd, OpOr, OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte, OpIsDistinctFrom, OpIsNotDistinctFrom:
			return isInfallibleTopNExpr(e.left) && isInfallibleTopNExpr(e.right)
		default:
			return false
		}
	case ExprInList, ExprLike:
		return isInfallibleTopNExpr(e.child)
	default:
		return false
	}
}

func collectCompiledExprSlots(e *CompiledExpr, out map[int]bool) {
	if e == nil {
		return
	}
	if e.kind == ExprFieldRef && e.slotIdx >= 0 {
		out[e.slotIdx] = true
	}
	collectCompiledExprSlots(e.left, out)
	collectCompiledExprSlots(e.right, out)
	collectCompiledExprSlots(e.child, out)
	for _, a := range e.args {
		collectCompiledExprSlots(a, out)
	}
}

type colLateTopNCoord struct {
	partIdx    int
	generation uint64
	partID     uint64
	rowIdx     int
}

type colLateTopNEntry struct {
	coord colLateTopNCoord
	id    []byte
	keys  []Value
	bytes int64
}

type colLateTopNHeap struct {
	limit        int
	orderBy      []compiledOrderBy
	semantics    NullSemantics
	tieBreakByID bool
	entries      []colLateTopNEntry
}

func (h *colLateTopNHeap) cmp(a, b colLateTopNEntry) int {
	for i, ob := range h.orderBy {
		var av, bv Value
		if i < len(a.keys) {
			av = a.keys[i]
		}
		if i < len(b.keys) {
			bv = b.keys[i]
		}
		if c := CompareForSort(av, bv, h.semantics, ob.desc, ob.nullsLast); c != 0 {
			return c
		}
	}
	if h.tieBreakByID {
		if c := bytes.Compare(a.id, b.id); c != 0 {
			return c
		}
	}
	if a.coord.partIdx != b.coord.partIdx {
		if a.coord.partIdx < b.coord.partIdx {
			return -1
		}
		return 1
	}
	if a.coord.generation != b.coord.generation {
		if a.coord.generation < b.coord.generation {
			return -1
		}
		return 1
	}
	if a.coord.partID != b.coord.partID {
		if a.coord.partID < b.coord.partID {
			return -1
		}
		return 1
	}
	if a.coord.rowIdx < b.coord.rowIdx {
		return -1
	}
	if a.coord.rowIdx > b.coord.rowIdx {
		return 1
	}
	return 0
}

func (h *colLateTopNHeap) push(e colLateTopNEntry) {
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

func (h *colLateTopNHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		if h.cmp(h.entries[parent], h.entries[idx]) >= 0 {
			break
		}
		h.entries[parent], h.entries[idx] = h.entries[idx], h.entries[parent]
		idx = parent
	}
}

func (h *colLateTopNHeap) siftDown(idx int) {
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

func fillSingleValueFromProjectedColumn(col *collections.ProjectedColumnSlice, rowIdx int) Value {
	if col.Missing != nil && col.Missing[rowIdx] {
		return MissingValue()
	}
	if col.Valid != nil && !col.Valid[rowIdx] {
		return NullValue()
	}
	switch col.Kind {
	case collections.ProjectedColumnInt64:
		return Int64Value(col.Int64s[rowIdx])
	case collections.ProjectedColumnFloat64:
		return Float64Value(col.Float64s[rowIdx])
	case collections.ProjectedColumnBool:
		return BoolValue(col.Bools[rowIdx])
	case collections.ProjectedColumnString:
		if col.DictBytes != nil {
			code := col.DictCodes[rowIdx]
			if code >= 0 && int(code) < len(col.DictBytes) {
				return StringBytesValue(col.DictBytes[code])
			}
			return NullValue()
		}
		if len(col.DictOffsets) > 1 {
			code := col.DictCodes[rowIdx]
			if code >= 0 && int(code)+1 < len(col.DictOffsets) {
				return StringBytesValue(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]])
			}
			return NullValue()
		}
		if col.Dict != nil {
			code := col.DictCodes[rowIdx]
			if code >= 0 && int(code) < len(col.Dict) {
				return StringValue(col.Dict[code])
			}
			return NullValue()
		}
		return StringValue(col.Strings[rowIdx])
	case collections.ProjectedColumnBytes:
		return BytesValue(col.Bytes[rowIdx])
	default:
		return NullValue()
	}
}

// execColumnarLateTopN executes a 2-phase pure-columnar late-materialized Top-N:
//   - Phase 1 scans ONLY filter + ORDER BY columns via ScanProjectedColumnsParallel,
//     maintaining bounded per-worker Top-(Offset+Limit) heaps of (orderKeys, partRef, rowIdx).
//   - Phase 2 groups the <= Limit winning (partRef, rowIdx) coordinates by partRef and
//     decodes ONLY the remaining output columns for those specific rows (granule-targeted)
//     via Collection.FetchProjectedColumnRows.
func (cp *CompiledPlan) execColumnarLateTopN(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, error) {
	spec := cp.colTopN
	topKCap := spec.topKCap
	numPhase1 := len(spec.phase1Cols)
	includeDocIDs := !cp.opts.OmitRowID || !cp.opts.SkipOrderByDocIDTieBreak

	var (
		topKBound            *collections.ColumnTopKBound
		orderByZoneCol       string
		orderByZoneDesc      bool
		orderByZoneNullsLast bool
	)
	if spec.topKBoundSafe && spec.topKBoundSlot >= 0 {
		topKBound = &collections.ColumnTopKBound{
			Column: spec.topKBoundCol,
			Desc:   spec.topKBoundDesc,
		}
		orderByZoneCol = spec.topKBoundCol
		orderByZoneDesc = spec.topKBoundDesc
		orderByZoneNullsLast = spec.topKBoundNullsLast
	}

	var (
		scanCount   atomic.Int64
		totalMem    atomic.Int64
		fatalErr    atomic.Pointer[error]
		workerHeaps = make([]*colLateTopNHeap, workers)
		workerScrat = make([]*ExecutorScratch, workers)
		workerKeys  = make([][]Value, workers)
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

	recordFatal := func(e error) error {
		if e != nil {
			fatalErr.CompareAndSwap(nil, &e)
		}
		return e
	}

	emptyMeta := RowMeta{}

	// NOTE: ZonePredicates is intentionally omitted here because
	// ScanProjectedColumnsParallel packs surviving rows contiguously when
	// block-level pruning activates, which shifts batch row indices away from
	// physical part row indices. Part-level TopKBound pruning is safe because it
	// only prunes whole parts without shifting within-part row indices.
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, spec.phase1Cols, collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		ReadIntegrity:                 collections.ColumnAssetReadIntegrityCachedVerify,
		IncludeDocIDs:                 includeDocIDs,
		TopKBound:                     topKBound,
		OrderByZoneColumn:             orderByZoneCol,
		OrderByZoneDesc:               orderByZoneDesc,
		OrderByZoneNullsLast:          orderByZoneNullsLast,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= len(workerHeaps) {
			return recordFatal(collections.ErrColumnQueryPlanUnsupported)
		}
		if batch.Rows == 0 {
			return nil
		}

		scratch := workerScrat[workerID]
		if scratch == nil {
			scratch = AcquireExecutorScratch(maxMem)
			scratch.EnsureTuple(numPhase1)
			workerScrat[workerID] = scratch
		}
		localHeap := workerHeaps[workerID]
		if localHeap == nil {
			localHeap = &colLateTopNHeap{
				limit:        topKCap,
				orderBy:      spec.phase1OrderBy,
				semantics:    cp.opts.NullSemantics,
				tieBreakByID: includeDocIDs,
			}
			workerHeaps[workerID] = localHeap
		}
		keyBuf := workerKeys[workerID]
		if keyBuf == nil {
			keyBuf = make([]Value, len(spec.phase1OrderBy))
			workerKeys[workerID] = keyBuf
		}

		considerRow := func(r int) error {
			// Fast pre-check against shared int64 Top-K bound before evaluating all keys.
			if topKBound != nil && spec.topKBoundSlot >= 0 {
				cand := scratch.Tuple[spec.topKBoundSlot]
				if cand.Kind == KindInt64 {
					if bVal, active := topKBound.Current(); active {
						if (topKBound.Desc && cand.I64 < bVal) || (!topKBound.Desc && cand.I64 > bVal) {
							scratch.RowArena.Reset()
							return nil
						}
					}
				}
			}

			for oi, ob := range spec.phase1OrderBy {
				kv, eErr := ob.expr.Eval(scratch.Tuple[:numPhase1], emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if eErr != nil {
					return recordFatal(eErr)
				}
				keyBuf[oi] = kv
			}

			var idSlice []byte
			if includeDocIDs && r < len(batch.DocIDs) && len(batch.DocIDs[r]) > 0 {
				idSlice = batch.DocIDs[r]
			}
			coord := colLateTopNCoord{
				partIdx:    batch.PartIdx,
				generation: batch.Generation,
				partID:     batch.PartID,
				rowIdx:     r,
			}

			// Zero-allocation rejection check when the heap is already full.
			if len(localHeap.entries) >= localHeap.limit {
				probe := colLateTopNEntry{coord: coord, id: idSlice, keys: keyBuf}
				if localHeap.cmp(probe, localHeap.entries[0]) >= 0 {
					scratch.RowArena.Reset()
					return nil
				}
			}

			keysCopy := make([]Value, len(keyBuf))
			entryBytes := int64(64) + int64(len(keysCopy))*valueElemSize
			for oi := range keyBuf {
				keysCopy[oi] = CloneValueOwned(keyBuf[oi])
				entryBytes += ValueApproxBytes(keysCopy[oi])
			}
			var idCopy []byte
			if len(idSlice) > 0 {
				idCopy = append([]byte(nil), idSlice...)
				entryBytes += int64(len(idCopy))
			}

			deltaBytes := entryBytes
			if len(localHeap.entries) >= localHeap.limit {
				deltaBytes -= localHeap.entries[0].bytes
			}
			if maxMem > 0 && totalMem.Add(deltaBytes) > maxMem {
				totalMem.Add(-deltaBytes)
				return recordFatal(ErrMemoryLimitExceeded)
			}

			localHeap.push(colLateTopNEntry{
				coord: coord,
				id:    idCopy,
				keys:  keysCopy,
				bytes: entryBytes,
			})
			if topKBound != nil && len(localHeap.entries) >= topKCap && len(localHeap.entries[0].keys) > 0 && localHeap.entries[0].keys[0].Kind == KindInt64 {
				topKBound.Update(localHeap.entries[0].keys[0].I64)
			}
			scratch.RowArena.Reset()
			return nil
		}

		// Fast path: compressed-domain / contiguous dictionary filter.
		if spec.hasPhase1FastFilter {
			if matched, ok := evalColumnarDictFilterMask(batch, spec.phase1FastFilter, workerMatch[workerID], &workerLUT[workerID], cp.opts.NullSemantics); ok {
				workerMatch[workerID] = matched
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
					fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
					if err := considerRow(r); err != nil {
						return err
					}
				}
				return nil
			}
		}

		// General Phase-1 columnar scan loop.
		var localScanned int64
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return recordFatal(err)
				}
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			localScanned++
			if maxScan > 0 && scanCount.Add(1) > maxScan {
				return recordFatal(ErrScanLimitExceeded)
			}
			fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
			if spec.phase1Filter != nil {
				ok, fErr := spec.phase1Filter.EvalBool(scratch.Tuple[:numPhase1], emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if fErr != nil {
					return recordFatal(fErr)
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			if err := considerRow(r); err != nil {
				return err
			}
		}
		if maxScan <= 0 {
			scanCount.Add(localScanned)
		}
		return nil
	})
	if fe := fatalErr.Load(); fe != nil {
		err = *fe
	}
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			meta := cp.col.MetaView()
			if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.OmitPrimaryKeyIndex &&
				strings.Contains(err.Error(), "requires active column manifest") {
				stats.PrimaryDocsRead = 0
				stats.FullDocsMaterialized = 0
				return nil, nil
			}
			stats.Route = RouteParallelProjectedScan
			return cp.execParallelProjectedScan(ctx, stats)
		}
		return nil, err
	}

	// Merge per-worker Top-(Offset+Limit) heaps into a global Top-(Offset+Limit) heap.
	merged := &colLateTopNHeap{
		limit:        topKCap,
		orderBy:      spec.phase1OrderBy,
		semantics:    cp.opts.NullSemantics,
		tieBreakByID: includeDocIDs,
	}
	for _, lh := range workerHeaps {
		if lh == nil {
			continue
		}
		for i := range lh.entries {
			merged.push(lh.entries[i])
		}
	}

	winners := merged.entries
	sort.Slice(winners, func(i, j int) bool {
		return merged.cmp(winners[i], winners[j]) < 0
	})

	phase1Mem := totalMem.Load()
	if cp.plan.Offset >= len(winners) {
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		if phase1Mem > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = phase1Mem
		}
		recordColumnarScanStats(stats, scanStats)
		return nil, nil
	}
	winners = winners[cp.plan.Offset:]
	if len(winners) > cp.plan.Limit {
		winners = winners[:cp.plan.Limit]
	}
	if len(winners) == 0 {
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		if phase1Mem > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = phase1Mem
		}
		recordColumnarScanStats(stats, scanStats)
		return nil, nil
	}

	// Copy surviving winners into a compact slice and release the merged heap
	// backing array + per-worker heaps so OFFSET-discarded keys/IDs become
	// immediately GC-eligible before Phase 2 budgeting and fetching.
	surviving := make([]colLateTopNEntry, len(winners))
	copy(surviving, winners)
	clear(merged.entries)
	merged.entries = nil
	winners = surviving
	workerHeaps = nil

	// Phase 2: Group winning (Generation, PartID, rowIdx) coordinates by part
	// and fetch ONLY the remaining output columns for those specific rows.
	type partKey struct {
		generation uint64
		partID     uint64
	}
	type partWinnerRef struct {
		rowIdx    int
		winnerIdx int
	}
	partIndex := make(map[partKey]int, len(winners))
	var partOrder []partKey
	var partGroups [][]partWinnerRef
	for wi, w := range winners {
		pk := partKey{generation: w.coord.generation, partID: w.coord.partID}
		idx, ok := partIndex[pk]
		if !ok {
			idx = len(partOrder)
			partIndex[pk] = idx
			partOrder = append(partOrder, pk)
			partGroups = append(partGroups, nil)
		}
		partGroups[idx] = append(partGroups[idx], partWinnerRef{rowIdx: w.coord.rowIdx, winnerIdx: wi})
	}

	winnerReqIdx := make([]int, len(winners))
	winnerPosInReq := make([]int, len(winners))
	partReqs := make([]collections.ColumnarPartRowRequest, len(partOrder))
	for gi, pk := range partOrder {
		grp := partGroups[gi]
		sort.Slice(grp, func(i, j int) bool {
			return grp[i].rowIdx < grp[j].rowIdx
		})
		rows := make([]int, len(grp))
		for pos, ref := range grp {
			rows[pos] = ref.rowIdx
			winnerReqIdx[ref.winnerIdx] = gi
			winnerPosInReq[ref.winnerIdx] = pos
		}
		partReqs[gi] = collections.ColumnarPartRowRequest{
			Generation: pk.generation,
			PartID:     pk.partID,
			Rows:       rows,
		}
	}

	var winnersMem int64
	for i := range winners {
		winnersMem += winners[i].bytes
	}
	if maxMem > 0 && winnersMem > maxMem {
		return nil, ErrMemoryLimitExceeded
	}

	var fetchedBatches []collections.ColumnarPartRowBatch
	var fetchBytes int64
	if len(spec.phase2Cols) > 0 {
		var fetchMaxMem int64
		if maxMem > 0 {
			fetchMaxMem = maxMem - winnersMem
			if fetchMaxMem <= 0 {
				return nil, ErrMemoryLimitExceeded
			}
		}
		var fetchStats collections.ColumnarRowFetchStats
		var fErr error
		fetchedBatches, fetchStats, fErr = cp.col.FetchProjectedColumnRows(ctx, spec.phase2Cols, partReqs, collections.ColumnarRowFetchOptions{
			ReadIntegrity:  collections.ColumnAssetReadIntegrityCachedVerify,
			MaxMemoryBytes: fetchMaxMem,
		})
		if fErr != nil {
			if errors.Is(fErr, collections.ErrColumnRowFetchMemoryLimitExceeded) {
				return nil, ErrMemoryLimitExceeded
			}
			if errors.Is(fErr, collections.ErrColumnPartNotFound) || errors.Is(fErr, collections.ErrColumnQueryPlanUnsupported) {
				// Concurrent compaction replaced a part between Phase 1 and Phase 2;
				// fall back fail-closed to single-phase execColumnarRows.
				return cp.execColumnarRows(ctx, workers, maxMem, maxScan, stats)
			}
			return nil, fErr
		}
		fetchBytes = fetchStats.BytesAllocated
	}

	outScratch := AcquireExecutorScratch(maxMem)
	defer outScratch.Release()
	outScratch.EnsureTuple(cp.totalRowSlots)

	rows := make([]Row, 0, len(winners))
	outMem := winnersMem + fetchBytes
	if maxMem > 0 && outMem > maxMem {
		return nil, ErrMemoryLimitExceeded
	}
	for wi, w := range winners {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		clear(outScratch.Tuple[:cp.totalRowSlots])

		// Populate direct-field ORDER BY slots already captured in Phase 1.
		for oi, fullSlot := range spec.orderKeyToFullSlot {
			if fullSlot >= 0 && fullSlot < cp.totalRowSlots && oi < len(w.keys) {
				outScratch.Tuple[fullSlot] = w.keys[oi]
			}
		}

		// Populate remaining output columns fetched in Phase 2.
		if len(spec.phase2Cols) > 0 {
			b := &fetchedBatches[winnerReqIdx[wi]]
			pos := winnerPosInReq[wi]
			for p2Idx, fullSlot := range spec.phase2FullSlots {
				outScratch.Tuple[fullSlot] = fillSingleValueFromProjectedColumn(&b.Columns[p2Idx], pos)
			}
		}

		var outVals []Value
		var rowBytes int64
		var rowID []byte
		if !cp.opts.OmitRowID && len(w.id) > 0 {
			rowID = w.id
			rowBytes += int64(len(rowID))
		}
		if len(cp.postProject) > 0 {
			outVals = make([]Value, len(cp.postProject))
			rowBytes += int64(len(outVals)) * valueElemSize
			for pi, pp := range cp.postProject {
				v, pErr := pp.expr.Eval(outScratch.Tuple, emptyMeta, &outScratch.RowArena, cp.opts.NullSemantics)
				if pErr != nil {
					return nil, pErr
				}
				outVals[pi] = CloneValueOwned(v)
				rowBytes += ValueApproxBytes(outVals[pi])
			}
		} else {
			outVals = make([]Value, len(cp.projectedFields))
			rowBytes += int64(len(outVals)) * valueElemSize
			for pi := range cp.projectedFields {
				outVals[pi] = CloneValueOwned(outScratch.Tuple[pi])
				rowBytes += ValueApproxBytes(outVals[pi])
			}
		}
		outMem += rowBytes
		if maxMem > 0 && outMem > maxMem {
			return nil, ErrMemoryLimitExceeded
		}
		rows = append(rows, Row{
			ID:      rowID,
			Columns: cp.outputCols,
			Values:  outVals,
		})
		outScratch.RowArena.Reset()
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	if phase1Mem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = phase1Mem
	}
	if outMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = outMem
	}
	recordColumnarScanStats(stats, scanStats)
	return rows, nil
}
