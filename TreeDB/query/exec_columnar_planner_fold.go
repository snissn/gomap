package query

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/collections"
)

// tryExecColumnarGroupByFoldedOrEarlyExit applies columnar GROUP BY planner
// folding (constant key folding and functional-dependency key folding) and
// unordered aggregate-free GROUP BY ... LIMIT N early-exit.
//
// It returns (rows, true, err) when it handled execution, or (nil, false, nil)
// to continue with normal execColumnarGroupBy execution.
func (cp *CompiledPlan) tryExecColumnarGroupByFoldedOrEarlyExit(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if !cp.hasGroupBy || len(cp.groupKeys) == 0 {
		return nil, false, nil
	}

	if folded, ok := cp.foldColumnarGroupByPlan(); ok {
		rows, err := folded.execColumnarGroupBy(ctx, workers, maxMem, maxScan, stats)
		return rows, true, err
	}

	return cp.tryExecColumnarGroupByLimitEarlyExit(ctx, workers, maxMem, maxScan, stats)
}

// foldColumnarGroupByPlan strips redundant GROUP BY keys that are either:
//  1. Pure deterministic constant expressions (e.g. Q34: GROUP BY 1, URL), or
//  2. Duplicate base keys or pure deterministic functions of kept base
//     ExprFieldRef GROUP BY keys under SQL semantics (e.g. Q35: GROUP BY
//     ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3).
//
// The folded keys are substituted back into HAVING, ORDER BY, and PostProject
// (synthesizing PostProject when absent) so output rows, types, NULL
// propagation, and column names are preserved identically while grouping hashes
// only the minimal base key set.
func (cp *CompiledPlan) foldColumnarGroupByPlan() (*CompiledPlan, bool) {
	numKeys := len(cp.groupKeys)
	if !cp.hasGroupBy || numKeys == 0 {
		return nil, false
	}

	// Bail out if any post-stage expression uses fnMongoElemMatch (its predicate
	// arg uses a private $elem slot-0 namespace).
	if exprContainsMongoElemMatch(cp.havingExpr) {
		return nil, false
	}
	for _, ob := range cp.orderBy {
		if exprContainsMongoElemMatch(ob.expr) {
			return nil, false
		}
	}
	for _, pp := range cp.postProject {
		if exprContainsMongoElemMatch(pp.expr) {
			return nil, false
		}
	}

	// Track which original group-key slots are referenced with a non-empty
	// subPath in post-stage expressions; those slots must remain direct
	// ExprFieldRefs in the reduced group tuple.
	keyNeedsDirectRef := make([]bool, numKeys)
	markSubPathRefs(cp.havingExpr, keyNeedsDirectRef)
	for _, ob := range cp.orderBy {
		markSubPathRefs(ob.expr, keyNeedsDirectRef)
	}
	for _, pp := range cp.postProject {
		markSubPathRefs(pp.expr, keyNeedsDirectRef)
	}

	// Pass 1: identify unique direct base ExprFieldRef keys.
	// - baseRowSlotToOrigKey maps any kept direct row slot -> first original
	//   group key index (used for identity duplicate elimination like GROUP BY a, a).
	// - canonicalBaseRowSlotToOrigKey restricts non-identity functional-dependency
	//   folding (like GROUP BY ClientIP, ClientIP - 1) to direct typed columnar
	//   columns whose physical representation is strictly homogeneous and
	//   canonical under ValuesEqualForGroup (integer, string, bool — excluding
	//   PreProject aliases that may mix Int64/Float64 representations and float
	//   columns where -0.0 and +0.0 group equal but can diverge under formatting).
	canonicalSlots := cp.canonicalTypedColumnarSlots()
	baseRowSlotToOrigKey := make(map[int]int, numKeys)
	canonicalBaseRowSlotToOrigKey := make(map[int]int, numKeys)
	isKept := make([]bool, numKeys)
	constVals := make([]Value, numKeys)
	isConstFolded := make([]bool, numKeys)
	isFuncDepFolded := make([]bool, numKeys)

	for i, gk := range cp.groupKeys {
		ke := gk.expr
		if ke != nil && ke.kind == ExprFieldRef && ke.slotIdx >= 0 && len(ke.subPath) == 0 {
			if _, exists := baseRowSlotToOrigKey[ke.slotIdx]; !exists {
				baseRowSlotToOrigKey[ke.slotIdx] = i
				if canonicalSlots[ke.slotIdx] {
					canonicalBaseRowSlotToOrigKey[ke.slotIdx] = i
				}
				isKept[i] = true
			} else if !keyNeedsDirectRef[i] {
				// Duplicate identical base key (e.g. GROUP BY a, a): identity
				// always preserves ValuesEqualForGroup regardless of representation.
				isFuncDepFolded[i] = true
			} else {
				isKept[i] = true
			}
		}
	}

	// Pass 2: classify remaining keys as constant, functionally dependent, or kept.
	var evalArena ByteArena
	for i, gk := range cp.groupKeys {
		if isKept[i] || isFuncDepFolded[i] {
			continue
		}
		ke := gk.expr
		if ke != nil && !keyNeedsDirectRef[i] && isFoldableConstExpr(ke) {
			evalArena.Reset()
			v, err := ke.Eval(nil, RowMeta{}, &evalArena, cp.opts.NullSemantics)
			if err == nil {
				isConstFolded[i] = true
				constVals[i] = CloneValueOwned(v)
				continue
			}
		}
		if ke != nil && !keyNeedsDirectRef[i] && cp.opts.NullSemantics == NullSemanticsSQL &&
			len(canonicalBaseRowSlotToOrigKey) > 0 && isFoldableFuncDepExpr(ke, canonicalBaseRowSlotToOrigKey) {
			isFuncDepFolded[i] = true
			continue
		}
		isKept[i] = true
	}

	keptCount := 0
	for _, k := range isKept {
		if k {
			keptCount++
		}
	}

	// If ALL group keys were constant (e.g. GROUP BY 1, 2), retain the first
	// constant key as a single literal key so empty-input semantics remain exact
	// (GROUP BY <const> on 0 matching rows MUST emit 0 rows, not 1 global agg row).
	if keptCount == 0 {
		isKept[0] = true
		isConstFolded[0] = false
		keptCount = 1
	}

	if keptCount == numKeys {
		return nil, false
	}

	// Build reduced group key list and slot remapping tables.
	reducedKeys := make([]compiledNamedExpr, 0, keptCount)
	origKeyToReducedPos := make([]int, numKeys)
	for i := range origKeyToReducedPos {
		origKeyToReducedPos[i] = -1
	}
	baseRowSlotToReducedKeyPos := make(map[int]int, len(baseRowSlotToOrigKey))
	for i, gk := range cp.groupKeys {
		if !isKept[i] {
			continue
		}
		pos := len(reducedKeys)
		origKeyToReducedPos[i] = pos
		reducedKeys = append(reducedKeys, compiledNamedExpr{
			name:     gk.name,
			slotIdx:  pos,
			expr:     gk.expr,
			fastSlot: gk.fastSlot,
		})
		if gk.expr != nil && gk.expr.kind == ExprFieldRef && gk.expr.slotIdx >= 0 && len(gk.expr.subPath) == 0 {
			if origIdx, ok := baseRowSlotToOrigKey[gk.expr.slotIdx]; ok && origIdx == i {
				baseRowSlotToReducedKeyPos[gk.expr.slotIdx] = pos
			}
		}
	}

	// Build replacement CompiledExpr for every original group-tuple slot
	// [origKeys..., origAggs...] expressed over the reduced group tuple
	// [reducedKeys..., origAggs...].
	numAggs := len(cp.groupAggs)
	slotRepl := make([]*CompiledExpr, numKeys+numAggs)
	for i := 0; i < numKeys; i++ {
		switch {
		case isKept[i]:
			slotRepl[i] = &CompiledExpr{kind: ExprFieldRef, slotIdx: origKeyToReducedPos[i]}
		case isConstFolded[i]:
			slotRepl[i] = &CompiledExpr{kind: ExprLiteral, lit: constVals[i]}
		case isFuncDepFolded[i]:
			remapped, ok := remapRowFieldRefsToGroupSlots(cp.groupKeys[i].expr, baseRowSlotToReducedKeyPos)
			if !ok {
				return nil, false
			}
			slotRepl[i] = remapped
		default:
			return nil, false
		}
	}
	for a := 0; a < numAggs; a++ {
		slotRepl[numKeys+a] = &CompiledExpr{kind: ExprFieldRef, slotIdx: keptCount + a}
	}

	folded := *cp
	folded.groupKeys = reducedKeys
	folded.groupColumns = make([]string, 0, keptCount+numAggs)
	for _, rk := range reducedKeys {
		folded.groupColumns = append(folded.groupColumns, rk.name)
	}
	for _, ag := range cp.groupAggs {
		folded.groupColumns = append(folded.groupColumns, ag.name)
	}

	if cp.havingExpr != nil {
		re, ok := substituteGroupSlots(cp.havingExpr, slotRepl)
		if !ok {
			return nil, false
		}
		folded.havingExpr = re
	}
	if len(cp.orderBy) > 0 {
		folded.orderBy = make([]compiledOrderBy, len(cp.orderBy))
		for i, ob := range cp.orderBy {
			re, ok := substituteGroupSlots(ob.expr, slotRepl)
			if !ok {
				return nil, false
			}
			folded.orderBy[i] = compiledOrderBy{
				expr:      re,
				desc:      ob.desc,
				nullsLast: ob.nullsLast,
			}
		}
	}
	if len(cp.postProject) > 0 {
		folded.postProject = make([]compiledNamedExpr, len(cp.postProject))
		for i, pp := range cp.postProject {
			re, ok := substituteGroupSlots(pp.expr, slotRepl)
			if !ok {
				return nil, false
			}
			folded.postProject[i] = compiledNamedExpr{
				name:     pp.name,
				slotIdx:  pp.slotIdx,
				expr:     re,
				fastSlot: directFieldSlot(re),
			}
		}
	} else {
		// Original query had no explicit PostProject, so it emitted
		// [origKeys..., origAggs...]. Synthesize PostProject to reconstruct
		// those exact columns and order from the reduced group tuple.
		folded.postProject = make([]compiledNamedExpr, numKeys+numAggs)
		for i := 0; i < numKeys+numAggs; i++ {
			colName := ""
			if i < len(cp.groupColumns) {
				colName = cp.groupColumns[i]
			}
			folded.postProject[i] = compiledNamedExpr{
				name:     colName,
				expr:     slotRepl[i],
				fastSlot: directFieldSlot(slotRepl[i]),
			}
		}
	}
	return &folded, true
}

// canonicalTypedColumnarSlots returns the set of direct projected columnar row
// slots whose declared typed_column_part storage type has a single canonical
// representation per ValuesEqualForGroup equivalence class (integer, string,
// or bool). PreProject slots and floating-point columns are excluded because
// mixed Int64/Float64 representations (e.g. 2^53) or signed zeroes (-0.0 vs
// +0.0) group equal under ValuesEqualForGroup yet can produce distinct results
// under downstream arithmetic or formatting expressions.
func (cp *CompiledPlan) canonicalTypedColumnarSlots() map[int]bool {
	if cp.col == nil || len(cp.projectedFields) == 0 || len(cp.columnarFields) == 0 {
		return nil
	}
	layout, err := collections.ResolveTypedStorageLayout(cp.col.Meta())
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 {
		return nil
	}
	fieldByPath := make(map[string]collections.TypedStorageField, len(layout.Fields))
	for _, f := range layout.Fields {
		key := f.Path
		if key == "" {
			key = f.Name
		}
		if key != "" {
			fieldByPath[key] = f
		}
	}
	n := len(cp.projectedFields)
	if len(cp.columnarFields) < n {
		n = len(cp.columnarFields)
	}
	out := make(map[int]bool, n)
	for slot := 0; slot < n; slot++ {
		f, ok := fieldByPath[cp.projectedFields[slot]]
		if !ok || f.Owner != collections.TypedStorageOwnerColumnPart {
			continue
		}
		switch f.ValueType {
		case collections.ColumnStoreValueInt8,
			collections.ColumnStoreValueInt16,
			collections.ColumnStoreValueInt32,
			collections.ColumnStoreValueInt64,
			collections.ColumnStoreValueUint8,
			collections.ColumnStoreValueUint16,
			collections.ColumnStoreValueUint32,
			collections.ColumnStoreValueUint64,
			collections.ColumnStoreValueString,
			collections.ColumnStoreValueBool:
			out[slot] = true
		}
	}
	return out
}

func exprContainsMongoElemMatch(ce *CompiledExpr) bool {
	if ce == nil {
		return false
	}
	switch ce.kind {
	case ExprBinary:
		return exprContainsMongoElemMatch(ce.left) || exprContainsMongoElemMatch(ce.right)
	case ExprUnary, ExprInList, ExprLike, ExprRegex:
		return exprContainsMongoElemMatch(ce.child)
	case ExprFunc:
		if ce.fn == fnMongoElemMatch {
			return true
		}
		for _, a := range ce.args {
			if exprContainsMongoElemMatch(a) {
				return true
			}
		}
	}
	return false
}

func markSubPathRefs(ce *CompiledExpr, keyNeedsDirectRef []bool) {
	if ce == nil {
		return
	}
	switch ce.kind {
	case ExprFieldRef:
		if ce.slotIdx >= 0 && ce.slotIdx < len(keyNeedsDirectRef) && len(ce.subPath) > 0 {
			keyNeedsDirectRef[ce.slotIdx] = true
		}
	case ExprBinary:
		markSubPathRefs(ce.left, keyNeedsDirectRef)
		markSubPathRefs(ce.right, keyNeedsDirectRef)
	case ExprUnary, ExprInList, ExprLike, ExprRegex:
		markSubPathRefs(ce.child, keyNeedsDirectRef)
	case ExprFunc:
		for _, a := range ce.args {
			markSubPathRefs(a, keyNeedsDirectRef)
		}
	}
}

func isSafeDeterministicFoldFunc(ce *CompiledExpr) bool {
	switch ce.fn {
	case fnLower, fnUpper, fnConcat, fnLength, fnCoalesce, fnNullIf,
		fnAbs, fnCase, fnCond, fnRTrimSpaces, fnToHour:
		return true
	case fnDateTrunc:
		return ce.dateUnit != dateUnitDynamic
	default:
		return false
	}
}

func isSafeFoldBinaryOp(op BinaryOp) bool {
	switch op {
	case OpAdd, OpSub, OpMul, OpDiv, OpMod,
		OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte,
		OpIsDistinctFrom, OpIsNotDistinctFrom,
		OpConcat, OpAnd, OpOr:
		return true
	default:
		return false
	}
}

func isSafeFoldUnaryOp(op UnaryOp) bool {
	switch op {
	case OpNeg, OpNot, OpIsNull, OpIsNotNull:
		return true
	default:
		return false
	}
}

// isFoldableConstExpr reports whether ce is a pure, deterministic,
// field-reference-free expression that can be pre-evaluated once.
func isFoldableConstExpr(ce *CompiledExpr) bool {
	if ce == nil {
		return false
	}
	switch ce.kind {
	case ExprLiteral:
		return true
	case ExprFieldRef:
		return false
	case ExprUnary:
		return isSafeFoldUnaryOp(ce.unOp) && isFoldableConstExpr(ce.child)
	case ExprBinary:
		return !ce.matchArrayElem && !ce.mongoTypeBracket &&
			isSafeFoldBinaryOp(ce.binOp) &&
			isFoldableConstExpr(ce.left) && isFoldableConstExpr(ce.right)
	case ExprInList:
		return !ce.matchArrayElem && isFoldableConstExpr(ce.child)
	case ExprLike:
		return !ce.matchArrayElem && isFoldableConstExpr(ce.child)
	case ExprFunc:
		if ce.customFunc != nil || len(ce.mongoRawSegs) > 0 || !isSafeDeterministicFoldFunc(ce) {
			return false
		}
		for _, a := range ce.args {
			if !isFoldableConstExpr(a) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// isFoldableFuncDepExpr reports whether ce is a pure deterministic SQL
// expression whose ONLY field references are direct base slots present in
// baseRowSlots.
func isFoldableFuncDepExpr(ce *CompiledExpr, baseRowSlots map[int]int) bool {
	if ce == nil {
		return false
	}
	switch ce.kind {
	case ExprLiteral:
		return true
	case ExprFieldRef:
		if ce.slotIdx < 0 || len(ce.subPath) != 0 {
			return false
		}
		_, ok := baseRowSlots[ce.slotIdx]
		return ok
	case ExprUnary:
		return isSafeFoldUnaryOp(ce.unOp) && isFoldableFuncDepExpr(ce.child, baseRowSlots)
	case ExprBinary:
		return !ce.matchArrayElem && !ce.mongoTypeBracket &&
			isSafeFoldBinaryOp(ce.binOp) &&
			isFoldableFuncDepExpr(ce.left, baseRowSlots) &&
			isFoldableFuncDepExpr(ce.right, baseRowSlots)
	case ExprInList:
		return !ce.matchArrayElem && isFoldableFuncDepExpr(ce.child, baseRowSlots)
	case ExprLike:
		return !ce.matchArrayElem && isFoldableFuncDepExpr(ce.child, baseRowSlots)
	case ExprFunc:
		if ce.customFunc != nil || len(ce.mongoRawSegs) > 0 || !isSafeDeterministicFoldFunc(ce) {
			return false
		}
		for _, a := range ce.args {
			if !isFoldableFuncDepExpr(a, baseRowSlots) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// remapRowFieldRefsToGroupSlots clones ce while replacing every direct row-slot
// ExprFieldRef using rowSlotToGroupSlot.
func remapRowFieldRefsToGroupSlots(ce *CompiledExpr, rowSlotToGroupSlot map[int]int) (*CompiledExpr, bool) {
	if ce == nil {
		return nil, true
	}
	cpExpr := *ce
	switch ce.kind {
	case ExprFieldRef:
		if ce.slotIdx < 0 || len(ce.subPath) != 0 {
			return nil, false
		}
		gSlot, ok := rowSlotToGroupSlot[ce.slotIdx]
		if !ok {
			return nil, false
		}
		cpExpr.slotIdx = gSlot
		return &cpExpr, true
	case ExprLiteral:
		return &cpExpr, true
	case ExprUnary, ExprInList, ExprLike, ExprRegex:
		ch, ok := remapRowFieldRefsToGroupSlots(ce.child, rowSlotToGroupSlot)
		if !ok {
			return nil, false
		}
		cpExpr.child = ch
		return &cpExpr, true
	case ExprBinary:
		l, ok := remapRowFieldRefsToGroupSlots(ce.left, rowSlotToGroupSlot)
		if !ok {
			return nil, false
		}
		r, ok := remapRowFieldRefsToGroupSlots(ce.right, rowSlotToGroupSlot)
		if !ok {
			return nil, false
		}
		cpExpr.left = l
		cpExpr.right = r
		return &cpExpr, true
	case ExprFunc:
		if ce.fn == fnMongoElemMatch {
			return nil, false
		}
		if len(ce.args) > 0 {
			cpExpr.args = make([]*CompiledExpr, len(ce.args))
			for i, a := range ce.args {
				ra, ok := remapRowFieldRefsToGroupSlots(a, rowSlotToGroupSlot)
				if !ok {
					return nil, false
				}
				cpExpr.args[i] = ra
			}
		}
		return &cpExpr, true
	default:
		return nil, false
	}
}

// substituteGroupSlots clones ce while replacing group-tuple ExprFieldRef nodes
// using slotRepl.
func substituteGroupSlots(ce *CompiledExpr, slotRepl []*CompiledExpr) (*CompiledExpr, bool) {
	if ce == nil {
		return nil, true
	}
	cpExpr := *ce
	switch ce.kind {
	case ExprFieldRef:
		if ce.slotIdx < 0 || ce.slotIdx >= len(slotRepl) {
			return &cpExpr, true
		}
		repl := slotRepl[ce.slotIdx]
		if len(ce.subPath) > 0 {
			if repl.kind != ExprFieldRef || len(repl.subPath) != 0 {
				return nil, false
			}
			cpExpr.slotIdx = repl.slotIdx
			return &cpExpr, true
		}
		return repl, true
	case ExprLiteral:
		return &cpExpr, true
	case ExprUnary, ExprInList, ExprLike, ExprRegex:
		ch, ok := substituteGroupSlots(ce.child, slotRepl)
		if !ok {
			return nil, false
		}
		cpExpr.child = ch
		return &cpExpr, true
	case ExprBinary:
		l, ok := substituteGroupSlots(ce.left, slotRepl)
		if !ok {
			return nil, false
		}
		r, ok := substituteGroupSlots(ce.right, slotRepl)
		if !ok {
			return nil, false
		}
		cpExpr.left = l
		cpExpr.right = r
		return &cpExpr, true
	case ExprFunc:
		if ce.fn == fnMongoElemMatch {
			return nil, false
		}
		if len(ce.args) > 0 {
			cpExpr.args = make([]*CompiledExpr, len(ce.args))
			for i, a := range ce.args {
				ra, ok := substituteGroupSlots(a, slotRepl)
				if !ok {
					return nil, false
				}
				cpExpr.args[i] = ra
			}
		}
		return &cpExpr, true
	default:
		return &cpExpr, true
	}
}

// canEarlyExitUnorderedGroupBy reports whether cp is an unordered,
// aggregate-free, HAVING-free, non-DISTINCT GROUP BY ... LIMIT N query that
// can stop scanning as soon as Offset + Limit distinct groups are discovered.
// Queries with any aggregate function (such as Q17's COUNT(*)) return false.
func (cp *CompiledPlan) canEarlyExitUnorderedGroupBy() (int64, bool) {
	if !cp.hasGroupBy || len(cp.groupKeys) == 0 || len(cp.groupAggs) != 0 {
		return 0, false
	}
	if cp.plan.Distinct || cp.plan.Limit <= 0 || len(cp.orderBy) != 0 || cp.havingExpr != nil {
		return 0, false
	}
	off := cp.plan.Offset
	if off < 0 {
		off = 0
	}
	off64 := int64(off)
	lim64 := int64(cp.plan.Limit)
	if lim64 > math.MaxInt64-off64 {
		return 0, false
	}
	return off64 + lim64, true
}

func (cp *CompiledPlan) tryExecColumnarGroupByLimitEarlyExit(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	target, ok := cp.canEarlyExitUnorderedGroupBy()
	if !ok {
		return nil, false, nil
	}
	if maxScan > 0 && workers > 1 {
		workers = 1
	}

	var (
		scanCount        atomic.Int64
		totalMem         atomic.Int64
		earlyStopped     atomic.Bool
		winningWorker    atomic.Int32
		fatalErr         atomic.Pointer[error]
		workerTbl        = make([]*arenaGroupTable, workers)
		workerScr        = make([]*ExecutorScratch, workers)
		workerSelRows    = make([][]int, workers)
		workerLutScratch = make([][]uint8, workers)
	)
	winningWorker.Store(-1)
	defer func() {
		for _, s := range workerScr {
			if s != nil {
				s.Release()
			}
		}
	}()

	recordFatal := func(e error) error {
		if e != nil && !errors.Is(e, errUnnestEarlyStop) {
			fatalErr.CompareAndSwap(nil, &e)
		}
		return e
	}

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
		tbl, err := newArenaGroupTable(len(cp.groupKeys), nil, cp.opts.NullSemantics, &scratch.Bytes, &scratch.Values, maxMem, &totalMem)
		if err != nil {
			scratch.Release()
			return nil, nil, err
		}
		workerTbl[workerID] = tbl
		workerScr[workerID] = scratch
		return tbl, scratch, nil
	}

	zonePreds := cp.extractColumnarZonePredicates()
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	singleKeySlot := -1
	if len(cp.groupKeys) == 1 && len(cp.preProject) == 0 {
		singleKeySlot = cp.groupKeys[0].fastSlot
	}
	emptyMeta := RowMeta{}

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		ZonePredicates:                zonePreds,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if earlyStopped.Load() {
			return errUnnestEarlyStop
		}
		tbl, scratch, err := getWorkerState(workerID)
		if err != nil {
			return recordFatal(err)
		}

		// Fast direct single-key insertion helper (avoids fillTupleFromColumnBatch).
		canDirectKey := false
		if singleKeySlot >= 0 && singleKeySlot < len(batch.Columns) {
			kc := &batch.Columns[singleKeySlot]
			if kc.Missing == nil || cp.opts.NullSemantics == NullSemanticsSQL {
				switch kc.Kind {
				case collections.ProjectedColumnInt64:
					canDirectKey = len(kc.Int64s) == batch.Rows
				case collections.ProjectedColumnString:
					if kc.DictBytes != nil || len(kc.DictOffsets) > 1 || kc.Dict != nil {
						canDirectKey = len(kc.DictCodes) == batch.Rows
					} else {
						canDirectKey = len(kc.Strings) == batch.Rows
					}
				}
			}
		}

		insertSingleKey := func(r int) (bool, error) {
			kCol := &batch.Columns[singleKeySlot]
			if columnarRowIsNullOrMissing(kCol, r) {
				scratch.GroupKeys[0] = NullValue()
			} else if kCol.Kind == collections.ProjectedColumnInt64 {
				scratch.GroupKeys[0] = Int64Value(kCol.Int64s[r])
			} else if kCol.DictBytes != nil {
				c := kCol.DictCodes[r]
				if c >= 0 && int(c) < len(kCol.DictBytes) {
					scratch.GroupKeys[0] = StringBytesValue(kCol.DictBytes[c])
				} else {
					scratch.GroupKeys[0] = NullValue()
				}
			} else if len(kCol.DictOffsets) > 1 {
				c := kCol.DictCodes[r]
				if c >= 0 && int(c)+1 < len(kCol.DictOffsets) {
					scratch.GroupKeys[0] = StringBytesValue(kCol.DictArena[kCol.DictOffsets[c]:kCol.DictOffsets[c+1]])
				} else {
					scratch.GroupKeys[0] = NullValue()
				}
			} else if kCol.Dict != nil {
				c := kCol.DictCodes[r]
				if c >= 0 && int(c) < len(kCol.Dict) {
					scratch.GroupKeys[0] = StringValue(kCol.Dict[c])
				} else {
					scratch.GroupKeys[0] = NullValue()
				}
			} else {
				scratch.GroupKeys[0] = StringValue(kCol.Strings[r])
			}
			if _, err := tbl.findOrCreateGroup(scratch.GroupKeys); err != nil {
				return false, err
			}
			if int64(len(tbl.entries)) >= target {
				winningWorker.CompareAndSwap(-1, int32(workerID))
				earlyStopped.Store(true)
				return true, nil
			}
			return false, nil
		}

		insertGeneral := func(r int) (bool, error) {
			fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return false, err
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			if err := tbl.UpdateRow(scratch.Tuple, emptyMeta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena); err != nil {
				return false, err
			}
			scratch.RowArena.Reset()
			if int64(len(tbl.entries)) >= target {
				winningWorker.CompareAndSwap(-1, int32(workerID))
				earlyStopped.Store(true)
				return true, nil
			}
			return false, nil
		}

		// Fast-filter path when maxScan <= 0 (so whole-batch visCount cannot
		// prematurely trip ErrScanLimitExceeded past the early-exit row).
		if hasFastFilter && maxScan <= 0 {
			if matched, ok := evalColumnarFastFilterMask(batch, fastFilter, workerSelRows[workerID][:0], &workerLutScratch[workerID], cp.opts.NullSemantics); ok {
				workerSelRows[workerID] = matched[:0]
				visCount := int64(batch.Rows)
				if batch.Visible != nil {
					visCount = 0
					for _, v := range batch.Visible {
						if v {
							visCount++
						}
					}
				}
				scanCount.Add(visCount)
				for i, r := range matched {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return recordFatal(err)
						}
						if earlyStopped.Load() {
							return errUnnestEarlyStop
						}
					}
					var done bool
					if canDirectKey {
						done, err = insertSingleKey(r)
					} else {
						done, err = insertGeneral(r)
					}
					if err != nil {
						return recordFatal(err)
					}
					if done {
						return errUnnestEarlyStop
					}
				}
				return nil
			}
		}

		var localScanned int64
		flushScanned := func() {
			if maxScan <= 0 && localScanned > 0 {
				scanCount.Add(localScanned)
				localScanned = 0
			}
		}

		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					flushScanned()
					return recordFatal(err)
				}
				if earlyStopped.Load() {
					flushScanned()
					return errUnnestEarlyStop
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			localScanned++
			if maxScan > 0 && scanCount.Add(1) > maxScan {
				return recordFatal(ErrScanLimitExceeded)
			}
			if cp.filterExpr != nil {
				fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
				ok, fErr := cp.filterExpr.EvalBool(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if fErr != nil {
					return recordFatal(fErr)
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
				for _, pp := range cp.preProject {
					v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return recordFatal(err)
					}
					scratch.Tuple[pp.slotIdx] = v
				}
				if err := tbl.UpdateRow(scratch.Tuple, emptyMeta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena); err != nil {
					return recordFatal(err)
				}
				scratch.RowArena.Reset()
				if int64(len(tbl.entries)) >= target {
					winningWorker.CompareAndSwap(-1, int32(workerID))
					earlyStopped.Store(true)
					flushScanned()
					return errUnnestEarlyStop
				}
				continue
			}
			var done bool
			if canDirectKey {
				done, err = insertSingleKey(r)
			} else {
				done, err = insertGeneral(r)
			}
			if err != nil {
				flushScanned()
				return recordFatal(err)
			}
			if done {
				flushScanned()
				return errUnnestEarlyStop
			}
		}
		flushScanned()
		return nil
	})
	if fe := fatalErr.Load(); fe != nil {
		err = *fe
	}
	if err != nil && !errors.Is(err, errUnnestEarlyStop) {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			stats.Route = RouteParallelProjectedScan
			rows, fbErr := cp.execParallelProjectedScan(ctx, stats)
			return rows, true, fbErr
		}
		return nil, true, err
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)

	// If a single worker already collected >= target distinct groups, use it
	// directly without merging sibling partial tables.
	if w := winningWorker.Load(); w >= 0 && int(w) < len(workerTbl) && workerTbl[w] != nil && int64(len(workerTbl[w].entries)) >= target {
		merged := workerTbl[w]
		stats.GroupsCreated = int64(len(merged.entries))
		stats.MemoryBytesUsed = totalMem.Load()
		rows, fErr := cp.finalizeGroupedTable(ctx, merged, stats)
		return rows, true, fErr
	}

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
		return nil, true, nil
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
			return nil, true, mergeErr
		}
		items = nextItems
	}
	merged := items[0].tbl
	stats.GroupsCreated = int64(len(merged.entries))
	stats.MemoryBytesUsed = totalMem.Load()
	rows, fErr := cp.finalizeGroupedTable(ctx, merged, stats)
	return rows, true, fErr
}
