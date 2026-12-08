package sql

import (
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/query"
)

// WindowFrameMode specifies the frame unit: RANGE, ROWS, or GROUPS.
type WindowFrameMode uint8

const (
	FrameModeRange WindowFrameMode = iota
	FrameModeRows
	FrameModeGroups
)

// WindowFrameBoundKind specifies a window frame start or end bound.
type WindowFrameBoundKind uint8

const (
	FrameBoundUnboundedPreceding WindowFrameBoundKind = iota
	FrameBoundOffsetPreceding
	FrameBoundCurrentRow
	FrameBoundOffsetFollowing
	FrameBoundUnboundedFollowing
)

// WindowFrameBound is a single start or end bound in a window frame clause.
type WindowFrameBound struct {
	Kind   WindowFrameBoundKind
	Offset Expr // non-nil only for OffsetPreceding / OffsetFollowing
}

// WindowFrameExclude specifies the frame exclusion mode.
type WindowFrameExclude uint8

const (
	FrameExcludeNoOthers WindowFrameExclude = iota
	FrameExcludeCurrentRow
	FrameExcludeGroup
	FrameExcludeTies
)

// WindowFrame represents {ROWS | RANGE | GROUPS} BETWEEN start AND end [EXCLUDE ...].
type WindowFrame struct {
	Mode    WindowFrameMode
	Start   WindowFrameBound
	End     WindowFrameBound
	Exclude WindowFrameExclude
}

// windowEvalPlan collects all WindowExpr occurrences in a SELECT/ORDER BY
// and maps them to collision-free synthetic column names (__win_0, __win_1, ...).
type windowEvalPlan struct {
	exprs     []*WindowExpr
	names     []string
	usedNames map[string]struct{}
	nextSeq   int
}

func newWindowEvalPlan(existingCols map[string]int) *windowEvalPlan {
	used := make(map[string]struct{}, len(existingCols))
	for name := range existingCols {
		used[name] = struct{}{}
	}
	return &windowEvalPlan{usedNames: used}
}

func (p *windowEvalPlan) reserveIdent(name string) {
	if name == "" {
		return
	}
	if p.usedNames == nil {
		p.usedNames = make(map[string]struct{})
	}
	p.usedNames[name] = struct{}{}
}

// reserveExprIdents records all user-referenced identifiers in e so that
// allocName never generates a synthetic window column name that collides with
// an unresolved user reference (e.g. SELECT __win_0, ROW_NUMBER() OVER ()).
func (p *windowEvalPlan) reserveExprIdents(e Expr) {
	if e == nil {
		return
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) > 0 {
			p.reserveIdent(strings.Join(n.Parts, "."))
			p.reserveIdent(n.Parts[0])
			p.reserveIdent(n.Parts[len(n.Parts)-1])
		}
	case *WindowExpr:
		p.reserveExprIdents(n.Func)
		if n.Over != nil {
			for _, pe := range n.Over.PartitionBy {
				p.reserveExprIdents(pe)
			}
			for _, ob := range n.Over.OrderBy {
				p.reserveExprIdents(ob.Expr)
			}
			if n.Over.Frame != nil {
				p.reserveExprIdents(n.Over.Frame.Start.Offset)
				p.reserveExprIdents(n.Over.Frame.End.Offset)
			}
		}
	case *BinaryExpr:
		p.reserveExprIdents(n.Left)
		p.reserveExprIdents(n.Right)
	case *UnaryExpr:
		p.reserveExprIdents(n.Child)
	case *BetweenExpr:
		p.reserveExprIdents(n.Child)
		p.reserveExprIdents(n.Low)
		p.reserveExprIdents(n.High)
	case *InExpr:
		p.reserveExprIdents(n.Child)
		for _, item := range n.List {
			p.reserveExprIdents(item)
		}
	case *LikeExpr:
		p.reserveExprIdents(n.Child)
		p.reserveExprIdents(n.Pattern)
	case *JSONPathExpr:
		p.reserveExprIdents(n.Target)
		if len(n.Path) > 0 {
			p.reserveIdent(n.Path[0])
		}
	case *FuncExpr:
		for _, a := range n.Args {
			p.reserveExprIdents(a)
		}
	case *CastExpr:
		p.reserveExprIdents(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			p.reserveExprIdents(elem)
		}
	case *SubscriptExpr:
		p.reserveExprIdents(n.Target)
		p.reserveExprIdents(n.Index)
	case *CaseExpr:
		p.reserveExprIdents(n.Operand)
		p.reserveExprIdents(n.Else)
		for _, w := range n.Whens {
			p.reserveExprIdents(w.Cond)
			p.reserveExprIdents(w.Result)
		}
	case *resolvedInSubqueryExpr:
		p.reserveExprIdents(n.Child)
	case *resolvedExistsExpr:
		for _, oe := range n.OuterExprs {
			p.reserveExprIdents(oe)
		}
	}
}

func (p *windowEvalPlan) allocName() string {
	for {
		cand := fmt.Sprintf("__win_%d", p.nextSeq)
		p.nextSeq++
		if p.usedNames != nil {
			if _, taken := p.usedNames[cand]; taken {
				continue
			}
			p.usedNames[cand] = struct{}{}
		}
		return cand
	}
}

func (p *windowEvalPlan) rewriteExpr(e Expr) Expr {
	if e == nil {
		return nil
	}
	switch n := e.(type) {
	case *WindowExpr:
		name := p.allocName()
		p.exprs = append(p.exprs, n)
		p.names = append(p.names, name)
		return &IdentExpr{Parts: []string{name}}
	case *BinaryExpr:
		l := p.rewriteExpr(n.Left)
		r := p.rewriteExpr(n.Right)
		if l == n.Left && r == n.Right {
			return n
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}
	case *UnaryExpr:
		ch := p.rewriteExpr(n.Child)
		if ch == n.Child {
			return n
		}
		return &UnaryExpr{Op: n.Op, Child: ch}
	case *BetweenExpr:
		ch := p.rewriteExpr(n.Child)
		lo := p.rewriteExpr(n.Low)
		hi := p.rewriteExpr(n.High)
		if ch == n.Child && lo == n.Low && hi == n.High {
			return n
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}
	case *InExpr:
		ch := p.rewriteExpr(n.Child)
		changed := ch != n.Child
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			list[i] = p.rewriteExpr(item)
			if list[i] != item {
				changed = true
			}
		}
		if !changed {
			return n
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}
	case *LikeExpr:
		ch := p.rewriteExpr(n.Child)
		pat := p.rewriteExpr(n.Pattern)
		if ch == n.Child && pat == n.Pattern {
			return n
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}
	case *JSONPathExpr:
		t := p.rewriteExpr(n.Target)
		if t == n.Target {
			return n
		}
		return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}
	case *FuncExpr:
		changed := false
		args := make([]Expr, len(n.Args))
		for i, a := range n.Args {
			args[i] = p.rewriteExpr(a)
			if args[i] != a {
				changed = true
			}
		}
		if !changed {
			return n
		}
		cp := *n
		cp.Args = args
		return &cp
	case *CastExpr:
		ch := p.rewriteExpr(n.Expr)
		if ch == n.Expr {
			return n
		}
		return &CastExpr{Expr: ch, TargetType: n.TargetType}
	case *ArrayExpr:
		changed := false
		elems := make([]Expr, len(n.Elements))
		for i, elem := range n.Elements {
			elems[i] = p.rewriteExpr(elem)
			if elems[i] != elem {
				changed = true
			}
		}
		if !changed {
			return n
		}
		return &ArrayExpr{Elements: elems}
	case *SubscriptExpr:
		t := p.rewriteExpr(n.Target)
		idx := p.rewriteExpr(n.Index)
		if t == n.Target && idx == n.Index {
			return n
		}
		return &SubscriptExpr{Target: t, Index: idx}
	case *CaseExpr:
		changed := false
		op := p.rewriteExpr(n.Operand)
		if op != n.Operand {
			changed = true
		}
		el := p.rewriteExpr(n.Else)
		if el != n.Else {
			changed = true
		}
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			c := p.rewriteExpr(w.Cond)
			r := p.rewriteExpr(w.Result)
			if c != w.Cond || r != w.Result {
				changed = true
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		if !changed {
			return n
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}
	case *resolvedInSubqueryExpr:
		ch := p.rewriteExpr(n.Child)
		if ch == n.Child {
			return n
		}
		cp := *n
		cp.Child = ch
		return &cp
	case *resolvedExistsExpr:
		changed := false
		outs := make([]Expr, len(n.OuterExprs))
		for i, oe := range n.OuterExprs {
			outs[i] = p.rewriteExpr(oe)
			if outs[i] != oe {
				changed = true
			}
		}
		if !changed {
			return n
		}
		cp := *n
		cp.OuterExprs = outs
		return &cp
	default:
		return e
	}
}

func reserveMatrixBytes(budget *memBudget, rows int, perRowBytes int64) error {
	if budget == nil || budget.limit <= 0 || rows <= 0 || perRowBytes <= 0 {
		return nil
	}
	r64 := int64(rows)
	if r64 > math.MaxInt64/perRowBytes {
		return budget.addBytes(budget.limit + 1)
	}
	return budget.addBytes(r64 * perRowBytes)
}

// evalWindows evaluates every WindowExpr in plan over tbl and appends the
// resulting synthetic columns to tbl.
func evalWindows(tbl *memTable, plan *windowEvalPlan, params []ParamValue, budget *memBudget) error {
	if len(plan.exprs) == 0 {
		return nil
	}
	numRows := len(tbl.rows)

	// Reserve the cloned row backing storage (including capacity for all window
	// output slots) before allocating newRows so oversized window counts fail
	// closed against the memory budget.
	if numRows > 0 {
		totalSlots := int64(len(tbl.columns)) + int64(len(plan.exprs))
		perRowBytes := int64(24) + totalSlots*int64(unsafe.Sizeof(query.Value{}))
		if err := reserveMatrixBytes(budget, numRows, perRowBytes); err != nil {
			return err
		}
	}

	// Detach tbl.rows, tbl.columns, and tbl.colIndex from any shared CTE backing
	// arrays before appending synthetic window slots.
	newCols := make([]string, len(tbl.columns), len(tbl.columns)+len(plan.exprs))
	copy(newCols, tbl.columns)
	tbl.columns = newCols

	newColIdx := make(map[string]int, len(tbl.colIndex)+len(plan.exprs))
	for k, v := range tbl.colIndex {
		newColIdx[k] = v
	}
	tbl.colIndex = newColIdx

	newRows := make([][]query.Value, numRows)
	for r := 0; r < numRows; r++ {
		orig := tbl.rows[r]
		cloned := make([]query.Value, len(orig), len(orig)+len(plan.exprs))
		copy(cloned, orig)
		newRows[r] = cloned
	}
	tbl.rows = newRows

	for wIdx, we := range plan.exprs {
		colName := plan.names[wIdx]
		outVals, err := evalSingleWindow(tbl, we, params, budget)
		if err != nil {
			return err
		}
		if numRows > 0 {
			// Base 32-byte slot per row was reserved upfront; charge any variable-size payloads.
			var extra int64
			for _, v := range outVals {
				if b := estimateValueBytes(v) - 32; b > 0 {
					extra += b
				}
			}
			if extra > 0 {
				if err := budget.addBytes(extra); err != nil {
					return err
				}
			}
		}
		colIdx := len(tbl.columns)
		tbl.columns = append(tbl.columns, colName)
		tbl.colIndex[colName] = colIdx
		for r := 0; r < numRows; r++ {
			tbl.rows[r] = append(tbl.rows[r], outVals[r])
		}
	}
	return nil
}

func evalSingleWindow(tbl *memTable, we *WindowExpr, params []ParamValue, budget *memBudget) ([]query.Value, error) {
	fn := we.Func
	over := we.Over

	// Validate function name and arity up front (even when input is empty).
	switch fn.Name {
	case "ROW_NUMBER", "RANK", "DENSE_RANK":
		if fn.Star || len(fn.Args) != 0 {
			return nil, fmt.Errorf("%w: %s() takes no arguments", ErrSyntax, fn.Name)
		}
	case "LAG", "LEAD":
		if fn.Star || len(fn.Args) < 1 || len(fn.Args) > 3 {
			return nil, fmt.Errorf("%w: %s requires 1 to 3 arguments", ErrSyntax, fn.Name)
		}
	case "FIRST_VALUE", "LAST_VALUE":
		if fn.Star || len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: %s requires 1 argument", ErrSyntax, fn.Name)
		}
	case "NTH_VALUE":
		if fn.Star || len(fn.Args) != 2 {
			return nil, fmt.Errorf("%w: NTH_VALUE requires 2 arguments", ErrSyntax)
		}
	case "COUNT":
		if !fn.Star && len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: COUNT requires 1 argument or *", ErrSyntax)
		}
		if fn.Distinct {
			return nil, fmt.Errorf("%w: COUNT(DISTINCT ...) is not supported as a window function", ErrUnsupportedSQL)
		}
	case "SUM", "AVG", "MIN", "MAX":
		if fn.Star || len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: %s requires 1 argument", ErrSyntax, fn.Name)
		}
		if fn.Distinct {
			return nil, fmt.Errorf("%w: %s(DISTINCT ...) is not supported as a window function", ErrUnsupportedSQL, fn.Name)
		}
	default:
		return nil, fmt.Errorf("%w: unsupported window function %s()", ErrUnsupportedSQL, fn.Name)
	}

	// Precompile PARTITION BY, ORDER BY, and argument expressions even on empty input.
	partExprs := make([]*compiledMemExpr, len(over.PartitionBy))
	for i, pe := range over.PartitionBy {
		ce, err := compileMemExpr(pe, tbl, params)
		if err != nil {
			return nil, err
		}
		partExprs[i] = ce
	}
	orderExprs := make([]*compiledMemExpr, len(over.OrderBy))
	for i, oe := range over.OrderBy {
		ce, err := compileMemExpr(oe.Expr, tbl, params)
		if err != nil {
			return nil, err
		}
		orderExprs[i] = ce
	}
	argExprs := make([]*compiledMemExpr, len(fn.Args))
	for i, ae := range fn.Args {
		ce, err := compileMemExpr(ae, tbl, params)
		if err != nil {
			return nil, err
		}
		argExprs[i] = ce
	}

	// Validate and precompile explicit window frame bounds (even on empty input).
	frame := over.Frame
	var startOffsetCE, endOffsetCE *compiledMemExpr
	hasRangeOff := false
	if frame != nil {
		if frame.Exclude != FrameExcludeNoOthers {
			return nil, fmt.Errorf("%w: window frame exclusion is not supported", ErrUnsupportedSQL)
		}
		if frame.Mode == FrameModeGroups && len(over.OrderBy) == 0 {
			return nil, fmt.Errorf("%w: GROUPS mode requires an ORDER BY clause", ErrSyntax)
		}
		hasRangeOff = frame.Mode == FrameModeRange &&
			(frame.Start.Kind == FrameBoundOffsetPreceding || frame.Start.Kind == FrameBoundOffsetFollowing ||
				frame.End.Kind == FrameBoundOffsetPreceding || frame.End.Kind == FrameBoundOffsetFollowing)
		if hasRangeOff {
			if len(over.OrderBy) == 0 {
				return nil, fmt.Errorf("%w: RANGE with offset PRECEDING/FOLLOWING requires an ORDER BY clause", ErrSyntax)
			}
			if len(over.OrderBy) > 1 {
				return nil, fmt.Errorf("%w: RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column", ErrSyntax)
			}
		}
		if frame.Start.Offset != nil {
			ce, err := compileMemExpr(frame.Start.Offset, tbl, params)
			if err != nil {
				return nil, err
			}
			startOffsetCE = ce
		}
		if frame.End.Offset != nil {
			ce, err := compileMemExpr(frame.End.Offset, tbl, params)
			if err != nil {
				return nil, err
			}
			endOffsetCE = ce
		}
	}

	numRows := len(tbl.rows)
	if numRows == 0 {
		return nil, nil
	}
	if err := reserveMatrixBytes(budget, numRows, int64(unsafe.Sizeof(query.Value{}))); err != nil {
		return nil, err
	}
	results := make([]query.Value, numRows)

	// Group row indices into partitions.
	var partitions [][]int
	if len(partExprs) == 0 {
		all := make([]int, numRows)
		for i := range all {
			all[i] = i
		}
		partitions = [][]int{all}
	} else {
		type partBucket struct {
			key  []query.Value
			rows []int
		}
		buckets := make(map[uint64][]int) // hash -> indices into partList
		var partList []partBucket
		keyBuf := make([]query.Value, len(partExprs))
		for r := 0; r < numRows; r++ {
			for i, ce := range partExprs {
				v, err := ce.eval(tbl.rows[r])
				if err != nil {
					return nil, err
				}
				keyBuf[i] = v
			}
			h := query.HashValueTuple(keyBuf)
			found := -1
			for _, idx := range buckets[h] {
				if valueTuplesEqual(partList[idx].key, keyBuf) {
					found = idx
					break
				}
			}
			if found >= 0 {
				partList[found].rows = append(partList[found].rows, r)
			} else {
				keyCopy := make([]query.Value, len(keyBuf))
				copy(keyCopy, keyBuf)
				if err := budget.addValues(keyCopy); err != nil {
					return nil, err
				}
				newIdx := len(partList)
				partList = append(partList, partBucket{key: keyCopy, rows: []int{r}})
				buckets[h] = append(buckets[h], newIdx)
			}
		}
		partitions = make([][]int, len(partList))
		for i := range partList {
			partitions[i] = partList[i].rows
		}
	}

	hasOrder := len(orderExprs) > 0
	var orderKeys [][]query.Value
	if hasOrder {
		valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
		perRowKeyBytes := int64(24) + int64(len(orderExprs))*valSlotBytes
		if err := reserveMatrixBytes(budget, numRows, 24+perRowKeyBytes); err != nil {
			return nil, err
		}
		orderKeys = make([][]query.Value, numRows)
		for r := 0; r < numRows; r++ {
			keys := make([]query.Value, len(orderExprs))
			var extraBytes int64
			for i, ce := range orderExprs {
				v, err := ce.eval(tbl.rows[r])
				if err != nil {
					return nil, err
				}
				keys[i] = v
				if b := estimateValueBytes(v) - valSlotBytes; b > 0 {
					extraBytes += b
				}
			}
			if extraBytes > 0 {
				if err := budget.addBytes(extraBytes); err != nil {
					return nil, err
				}
			}
			orderKeys[r] = keys
		}
	}

	// Evaluate primary argument values across rows once if needed.
	var arg0Vals []query.Value
	if len(argExprs) >= 1 {
		if err := reserveMatrixBytes(budget, numRows, int64(unsafe.Sizeof(query.Value{}))); err != nil {
			return nil, err
		}
		arg0Vals = make([]query.Value, numRows)
		for r := 0; r < numRows; r++ {
			v, err := argExprs[0].eval(tbl.rows[r])
			if err != nil {
				return nil, err
			}
			if b := estimateValueBytes(v) - 32; b > 0 {
				if err := budget.addBytes(b); err != nil {
					return nil, err
				}
			}
			arg0Vals[r] = v
		}
	}

	for _, part := range partitions {
		// When RANGE has an offset over string-encoded timestamps, parse once and
		// sort/group/search chronologically so fractional seconds and timezones
		// match the binary search comparator.
		var partTS map[int]time.Time
		if hasOrder && hasRangeOff && len(over.OrderBy) == 1 {
			allTS := true
			hasAnyNonNull := false
			cand := make(map[int]time.Time, len(part))
			for _, rowIdx := range part {
				kv := orderKeys[rowIdx][0]
				if kv.IsNullOrMissing() {
					continue
				}
				hasAnyNonNull = true
				if kv.Kind != query.KindString {
					allTS = false
					break
				}
				t, ok := parseWindowTimestamp(kv.AsString())
				if !ok {
					allTS = false
					break
				}
				cand[rowIdx] = t
			}
			if allTS && hasAnyNonNull {
				partTS = cand
			}
		}

		if hasOrder && len(part) > 1 {
			if partTS != nil {
				ob := over.OrderBy[0]
				nullsLast := ob.NullsLast
				if !ob.HasNullsOrder {
					nullsLast = !ob.Desc
				}
				sort.SliceStable(part, func(i, j int) bool {
					ti, oki := partTS[part[i]]
					tj, okj := partTS[part[j]]
					if !oki && !okj {
						return false
					}
					if !oki {
						return !nullsLast
					}
					if !okj {
						return nullsLast
					}
					c := ti.Compare(tj)
					if ob.Desc {
						c = -c
					}
					return c < 0
				})
			} else {
				sort.SliceStable(part, func(i, j int) bool {
					ki := orderKeys[part[i]]
					kj := orderKeys[part[j]]
					for k, ob := range over.OrderBy {
						nullsLast := ob.NullsLast
						if !ob.HasNullsOrder {
							nullsLast = !ob.Desc
						}
						cmp := query.CompareForSort(ki[k], kj[k], query.NullSemanticsSQL, ob.Desc, nullsLast)
						if cmp != 0 {
							return cmp < 0
						}
					}
					return false
				})
			}
		}

		// Compute peer groups [start, end) within this partition.
		// Without ORDER BY, the entire partition is one peer group (SQL RANGE semantics).
		var peers []windowPeerGroup
		if !hasOrder {
			peers = []windowPeerGroup{{start: 0, end: len(part)}}
		} else {
			start := 0
			for start < len(part) {
				end := start + 1
				for end < len(part) {
					if partTS != nil {
						ts, oks := partTS[part[start]]
						te, oke := partTS[part[end]]
						if oks != oke || (oks && !ts.Equal(te)) {
							break
						}
					} else if !valueTuplesEqual(orderKeys[part[start]], orderKeys[part[end]]) {
						break
					}
					end++
				}
				peers = append(peers, windowPeerGroup{start: start, end: end})
				start = end
			}
		}

		// Map each row position in part to its peer group index when needed.
		var peerOf []int
		nonNullStart, nonNullEnd := 0, len(part)
		if frame != nil || fn.Name == "NTH_VALUE" {
			peerOf = make([]int, len(part))
			for gIdx, pg := range peers {
				for pos := pg.start; pos < pg.end; pos++ {
					peerOf[pos] = gIdx
				}
			}
			if frame != nil && frame.Mode == FrameModeRange && len(over.OrderBy) == 1 {
				for nonNullStart < nonNullEnd && orderKeys[part[nonNullStart]][0].IsNullOrMissing() {
					nonNullStart++
				}
				for nonNullEnd > nonNullStart && orderKeys[part[nonNullEnd-1]][0].IsNullOrMissing() {
					nonNullEnd--
				}
			}
		}

		switch fn.Name {
		case "ROW_NUMBER":
			for pos, rowIdx := range part {
				results[rowIdx] = query.Int64Value(int64(pos + 1))
			}

		case "RANK":
			for _, pg := range peers {
				val := query.Int64Value(int64(pg.start + 1))
				for pos := pg.start; pos < pg.end; pos++ {
					results[part[pos]] = val
				}
			}

		case "DENSE_RANK":
			for gIdx, pg := range peers {
				val := query.Int64Value(int64(gIdx + 1))
				for pos := pg.start; pos < pg.end; pos++ {
					results[part[pos]] = val
				}
			}

		case "LAG", "LEAD":
			isLead := fn.Name == "LEAD"
			for pos, rowIdx := range part {
				offset := 1
				if len(argExprs) >= 2 {
					ov, err := argExprs[1].eval(tbl.rows[rowIdx])
					if err != nil {
						return nil, err
					}
					if ov.Kind != query.KindInt64 || ov.I64 < 0 {
						return nil, fmt.Errorf("%w: %s offset must be a non-negative integer", ErrSyntax, fn.Name)
					}
					offset = int(ov.I64)
				}
				target := pos - offset
				if isLead {
					target = pos + offset
				}
				if target >= 0 && target < len(part) {
					results[rowIdx] = arg0Vals[part[target]]
				} else if len(argExprs) >= 3 {
					dv, err := argExprs[2].eval(tbl.rows[rowIdx])
					if err != nil {
						return nil, err
					}
					results[rowIdx] = dv
				} else {
					results[rowIdx] = query.NullValue()
				}
			}

		case "FIRST_VALUE":
			if frame == nil {
				firstVal := arg0Vals[part[0]]
				for _, rowIdx := range part {
					results[rowIdx] = firstVal
				}
			} else {
				for pos, rowIdx := range part {
					fStart, fEnd, err := evalWindowFrameBounds(frame, pos, part, peers, peerOf, orderKeys, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE, endOffsetCE)
					if err != nil {
						return nil, err
					}
					if fStart < fEnd {
						results[rowIdx] = arg0Vals[part[fStart]]
					} else {
						results[rowIdx] = query.NullValue()
					}
				}
			}

		case "LAST_VALUE":
			if frame == nil {
				for _, pg := range peers {
					lastVal := arg0Vals[part[pg.end-1]]
					for pos := pg.start; pos < pg.end; pos++ {
						results[part[pos]] = lastVal
					}
				}
			} else {
				for pos, rowIdx := range part {
					fStart, fEnd, err := evalWindowFrameBounds(frame, pos, part, peers, peerOf, orderKeys, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE, endOffsetCE)
					if err != nil {
						return nil, err
					}
					if fStart < fEnd {
						results[rowIdx] = arg0Vals[part[fEnd-1]]
					} else {
						results[rowIdx] = query.NullValue()
					}
				}
			}

		case "NTH_VALUE":
			for pos, rowIdx := range part {
				nv, err := argExprs[1].eval(tbl.rows[rowIdx])
				if err != nil {
					return nil, err
				}
				if nv.IsNullOrMissing() {
					results[rowIdx] = query.NullValue()
					continue
				}
				var n int64
				switch nv.Kind {
				case query.KindInt64:
					n = nv.I64
				case query.KindUint64:
					if nv.U64 > math.MaxInt64 {
						n = math.MaxInt64
					} else {
						n = int64(nv.U64)
					}
				default:
					return nil, fmt.Errorf("%w: argument of nth_value must be an integer", ErrSyntax)
				}
				if n <= 0 {
					return nil, fmt.Errorf("%w: argument of nth_value must be greater than zero", ErrSyntax)
				}
				var fStart, fEnd int
				if frame == nil {
					fStart, fEnd = 0, peers[peerOf[pos]].end
				} else {
					fStart, fEnd, err = evalWindowFrameBounds(frame, pos, part, peers, peerOf, orderKeys, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE, endOffsetCE)
					if err != nil {
						return nil, err
					}
				}
				frameLen := int64(fEnd - fStart)
				if fStart < fEnd && n <= frameLen {
					results[rowIdx] = arg0Vals[part[fStart+int(n-1)]]
				} else {
					results[rowIdx] = query.NullValue()
				}
			}

		case "COUNT", "SUM", "AVG", "MIN", "MAX":
			if frame == nil || (frame.Mode != FrameModeRows && frame.Start.Kind == FrameBoundUnboundedPreceding && frame.End.Kind == FrameBoundCurrentRow) {
				var acc windowAggAcc
				acc.op = fn.Name
				acc.star = fn.Star
				for _, pg := range peers {
					for pos := pg.start; pos < pg.end; pos++ {
						rowIdx := part[pos]
						if fn.Star {
							acc.add(query.Int64Value(1))
						} else {
							acc.add(arg0Vals[rowIdx])
						}
					}
					val := acc.result()
					for pos := pg.start; pos < pg.end; pos++ {
						results[part[pos]] = val
					}
				}
			} else if frame.Start.Kind == FrameBoundUnboundedPreceding && frame.End.Kind == FrameBoundUnboundedFollowing {
				var acc windowAggAcc
				acc.op = fn.Name
				acc.star = fn.Star
				for _, rowIdx := range part {
					if fn.Star {
						acc.add(query.Int64Value(1))
					} else {
						acc.add(arg0Vals[rowIdx])
					}
				}
				val := acc.result()
				for _, rowIdx := range part {
					results[rowIdx] = val
				}
			} else if frame.Mode == FrameModeRows && frame.Start.Kind == FrameBoundUnboundedPreceding && frame.End.Kind == FrameBoundCurrentRow {
				var acc windowAggAcc
				acc.op = fn.Name
				acc.star = fn.Star
				for _, rowIdx := range part {
					if fn.Star {
						acc.add(query.Int64Value(1))
					} else {
						acc.add(arg0Vals[rowIdx])
					}
					results[rowIdx] = acc.result()
				}
			} else {
				for pos, rowIdx := range part {
					fStart, fEnd, err := evalWindowFrameBounds(frame, pos, part, peers, peerOf, orderKeys, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE, endOffsetCE)
					if err != nil {
						return nil, err
					}
					var acc windowAggAcc
					acc.op = fn.Name
					acc.star = fn.Star
					for pIdx := fStart; pIdx < fEnd; pIdx++ {
						if fn.Star {
							acc.add(query.Int64Value(1))
						} else {
							acc.add(arg0Vals[part[pIdx]])
						}
					}
					results[rowIdx] = acc.result()
				}
			}
		}
	}

	return results, nil
}

type windowAggAcc struct {
	op       string
	star     bool
	count    int64
	sumInt   int64
	sumBig   *big.Int
	sumFloat float64
	useFloat bool
	hasMin   bool
	minVal   query.Value
	hasMax   bool
	maxVal   query.Value
}

func (a *windowAggAcc) add(v query.Value) {
	if a.star {
		a.count++
		return
	}
	if v.IsNullOrMissing() {
		return
	}
	switch a.op {
	case "COUNT":
		a.count++
	case "SUM", "AVG":
		switch v.Kind {
		case query.KindInt64, query.KindDateTime:
			a.count++
			if a.useFloat {
				a.sumFloat += float64(v.I64)
			} else if a.sumBig != nil {
				a.sumBig.Add(a.sumBig, big.NewInt(v.I64))
			} else if (v.I64 > 0 && a.sumInt > math.MaxInt64-v.I64) || (v.I64 < 0 && a.sumInt < math.MinInt64-v.I64) {
				a.sumBig = big.NewInt(a.sumInt)
				a.sumBig.Add(a.sumBig, big.NewInt(v.I64))
			} else {
				a.sumInt += v.I64
			}
		case query.KindUint64:
			a.count++
			if a.useFloat {
				a.sumFloat += float64(v.U64)
			} else if a.sumBig != nil {
				a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
			} else if v.U64 <= math.MaxInt64 && a.sumInt <= math.MaxInt64-int64(v.U64) {
				a.sumInt += int64(v.U64)
			} else {
				a.sumBig = big.NewInt(a.sumInt)
				a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
			}
		default:
			if f, ok := v.AsFloat64(); ok {
				if math.IsNaN(f) {
					return
				}
				a.count++
				if !a.useFloat {
					a.useFloat = true
					if a.sumBig != nil {
						bf, _ := new(big.Float).SetInt(a.sumBig).Float64()
						a.sumFloat = bf
						a.sumBig = nil
					} else {
						a.sumFloat = float64(a.sumInt)
					}
				}
				a.sumFloat += f
			}
		}
	case "MIN":
		a.count++
		if !a.hasMin {
			a.hasMin = true
			a.minVal = v
		} else if cmp, ok := query.CompareValues(v, a.minVal, query.NullSemanticsSQL); ok && cmp < 0 {
			a.minVal = v
		}
	case "MAX":
		a.count++
		if !a.hasMax {
			a.hasMax = true
			a.maxVal = v
		} else if cmp, ok := query.CompareValues(v, a.maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
			a.maxVal = v
		}
	}
}

func (a *windowAggAcc) result() query.Value {
	switch a.op {
	case "COUNT":
		return query.Int64Value(a.count)
	case "SUM":
		if a.count == 0 {
			return query.NullValue()
		}
		if a.useFloat {
			return query.Float64Value(a.sumFloat)
		}
		if a.sumBig != nil {
			if a.sumBig.IsInt64() {
				return query.Int64Value(a.sumBig.Int64())
			}
			if a.sumBig.IsUint64() {
				return query.Uint64Value(a.sumBig.Uint64())
			}
			f, _ := new(big.Float).SetInt(a.sumBig).Float64()
			return query.Float64Value(f)
		}
		return query.Int64Value(a.sumInt)
	case "AVG":
		if a.count == 0 {
			return query.NullValue()
		}
		if a.useFloat {
			return query.Float64Value(a.sumFloat / float64(a.count))
		}
		if a.sumBig != nil {
			f, _ := new(big.Float).SetInt(a.sumBig).Float64()
			return query.Float64Value(f / float64(a.count))
		}
		return query.Float64Value(float64(a.sumInt) / float64(a.count))
	case "MIN":
		if !a.hasMin {
			return query.NullValue()
		}
		return a.minVal
	case "MAX":
		if !a.hasMax {
			return query.NullValue()
		}
		return a.maxVal
	default:
		return query.NullValue()
	}
}

type windowPeerGroup struct {
	start int
	end   int
}

func evalWindowFrameBounds(
	frame *WindowFrame,
	pos int,
	part []int,
	peers []windowPeerGroup,
	peerOf []int,
	orderKeys [][]query.Value,
	partTS map[int]time.Time,
	over *WindowSpec,
	nonNullStart, nonNullEnd int,
	tbl *memTable,
	startOffsetCE, endOffsetCE *compiledMemExpr,
) (int, int, error) {
	n := len(part)
	var fStart, fEnd int
	var err error
	switch frame.Mode {
	case FrameModeRows:
		if fStart, err = evalRowsFrameBound(frame.Start, false, pos, n, tbl.rows[part[pos]], startOffsetCE); err != nil {
			return 0, 0, err
		}
		if fEnd, err = evalRowsFrameBound(frame.End, true, pos, n, tbl.rows[part[pos]], endOffsetCE); err != nil {
			return 0, 0, err
		}
	case FrameModeGroups:
		g := peerOf[pos]
		if fStart, err = evalGroupsFrameBound(frame.Start, false, g, n, peers, tbl.rows[part[pos]], startOffsetCE); err != nil {
			return 0, 0, err
		}
		if fEnd, err = evalGroupsFrameBound(frame.End, true, g, n, peers, tbl.rows[part[pos]], endOffsetCE); err != nil {
			return 0, 0, err
		}
	case FrameModeRange:
		if fStart, err = evalRangeFrameBound(frame.Start, false, pos, part, peers, peerOf, orderKeys, partTS, over, nonNullStart, nonNullEnd, tbl, startOffsetCE); err != nil {
			return 0, 0, err
		}
		if fEnd, err = evalRangeFrameBound(frame.End, true, pos, part, peers, peerOf, orderKeys, partTS, over, nonNullStart, nonNullEnd, tbl, endOffsetCE); err != nil {
			return 0, 0, err
		}
	default:
		return 0, 0, fmt.Errorf("%w: unsupported window frame mode", ErrUnsupportedSQL)
	}
	if fStart > fEnd {
		return fStart, fStart, nil
	}
	return fStart, fEnd, nil
}

func evalIntFrameOffset(ce *compiledMemExpr, row []query.Value, isEnd bool, modeName string) (int64, error) {
	v, err := ce.eval(row)
	if err != nil {
		return 0, err
	}
	which := "starting"
	if isEnd {
		which = "ending"
	}
	if v.IsNullOrMissing() {
		return 0, fmt.Errorf("%w: frame %s offset must not be null", ErrSyntax, which)
	}
	switch v.Kind {
	case query.KindInt64:
		if v.I64 < 0 {
			return 0, fmt.Errorf("%w: frame %s offset must not be negative", ErrSyntax, which)
		}
		return v.I64, nil
	case query.KindUint64:
		if v.U64 > math.MaxInt64 {
			return math.MaxInt64, nil
		}
		return int64(v.U64), nil
	default:
		return 0, fmt.Errorf("%w: argument of %s must be type bigint", ErrSyntax, modeName)
	}
}

func evalRowsFrameBound(bound WindowFrameBound, isEnd bool, pos, n int, row []query.Value, ce *compiledMemExpr) (int, error) {
	switch bound.Kind {
	case FrameBoundUnboundedPreceding:
		return 0, nil
	case FrameBoundUnboundedFollowing:
		return n, nil
	case FrameBoundCurrentRow:
		if isEnd {
			return pos + 1, nil
		}
		return pos, nil
	case FrameBoundOffsetPreceding:
		k, err := evalIntFrameOffset(ce, row, isEnd, "ROWS")
		if err != nil {
			return 0, err
		}
		if isEnd {
			if k > int64(pos) {
				return 0, nil
			}
			return pos - int(k) + 1, nil
		}
		if k >= int64(pos) {
			return 0, nil
		}
		return pos - int(k), nil
	case FrameBoundOffsetFollowing:
		k, err := evalIntFrameOffset(ce, row, isEnd, "ROWS")
		if err != nil {
			return 0, err
		}
		if isEnd {
			if k >= int64(n-1-pos) {
				return n, nil
			}
			return pos + int(k) + 1, nil
		}
		if k >= int64(n-pos) {
			return n, nil
		}
		return pos + int(k), nil
	default:
		return 0, fmt.Errorf("%w: unsupported window frame bound", ErrUnsupportedSQL)
	}
}

func evalGroupsFrameBound(bound WindowFrameBound, isEnd bool, g, n int, peers []windowPeerGroup, row []query.Value, ce *compiledMemExpr) (int, error) {
	numGroups := len(peers)
	switch bound.Kind {
	case FrameBoundUnboundedPreceding:
		return 0, nil
	case FrameBoundUnboundedFollowing:
		return n, nil
	case FrameBoundCurrentRow:
		if isEnd {
			return peers[g].end, nil
		}
		return peers[g].start, nil
	case FrameBoundOffsetPreceding:
		k, err := evalIntFrameOffset(ce, row, isEnd, "GROUPS")
		if err != nil {
			return 0, err
		}
		if isEnd {
			if k > int64(g) {
				return 0, nil
			}
			return peers[g-int(k)].end, nil
		}
		if k >= int64(g) {
			return 0, nil
		}
		return peers[g-int(k)].start, nil
	case FrameBoundOffsetFollowing:
		k, err := evalIntFrameOffset(ce, row, isEnd, "GROUPS")
		if err != nil {
			return 0, err
		}
		if isEnd {
			if k >= int64(numGroups-1-g) {
				return n, nil
			}
			return peers[g+int(k)].end, nil
		}
		if k >= int64(numGroups-g) {
			return n, nil
		}
		return peers[g+int(k)].start, nil
	default:
		return 0, fmt.Errorf("%w: unsupported window frame bound", ErrUnsupportedSQL)
	}
}

func evalRangeFrameBound(
	bound WindowFrameBound,
	isEnd bool,
	pos int,
	part []int,
	peers []windowPeerGroup,
	peerOf []int,
	orderKeys [][]query.Value,
	partTS map[int]time.Time,
	over *WindowSpec,
	nonNullStart, nonNullEnd int,
	tbl *memTable,
	ce *compiledMemExpr,
) (int, error) {
	switch bound.Kind {
	case FrameBoundUnboundedPreceding:
		return 0, nil
	case FrameBoundUnboundedFollowing:
		return len(part), nil
	case FrameBoundCurrentRow:
		if isEnd {
			return peers[peerOf[pos]].end, nil
		}
		return peers[peerOf[pos]].start, nil
	case FrameBoundOffsetPreceding, FrameBoundOffsetFollowing:
		ov, err := ce.eval(tbl.rows[part[pos]])
		if err != nil {
			return 0, err
		}
		which := "starting"
		if isEnd {
			which = "ending"
		}
		if ov.IsNullOrMissing() {
			return 0, fmt.Errorf("%w: frame %s offset must not be null", ErrSyntax, which)
		}
		var iv windowInterval
		switch ov.Kind {
		case query.KindInt64:
			if ov.I64 < 0 {
				return 0, fmt.Errorf("%w: frame %s offset must not be negative", ErrSyntax, which)
			}
		case query.KindUint64:
			// always non-negative
		case query.KindFloat64:
			if math.IsNaN(ov.F64) {
				return 0, fmt.Errorf("%w: frame %s offset must not be NaN", ErrSyntax, which)
			}
			if ov.F64 < 0 {
				return 0, fmt.Errorf("%w: frame %s offset must not be negative", ErrSyntax, which)
			}
		case query.KindString:
			var neg, ok bool
			iv, neg, ok = parseWindowInterval(ov.AsString())
			if !ok {
				return 0, fmt.Errorf("%w: unsupported RANGE offset %q", ErrUnsupportedSQL, ov.AsString())
			}
			if neg {
				return 0, fmt.Errorf("%w: frame %s offset must not be negative", ErrSyntax, which)
			}
		default:
			return 0, fmt.Errorf("%w: unsupported RANGE offset type %s", ErrUnsupportedSQL, ov.Kind.String())
		}

		curVal := orderKeys[part[pos]][0]
		if curVal.IsNullOrMissing() {
			if isEnd {
				return peers[peerOf[pos]].end, nil
			}
			return peers[peerOf[pos]].start, nil
		}

		desc := over.OrderBy[0].Desc
		isFollowing := bound.Kind == FrameBoundOffsetFollowing
		add := isFollowing != desc

		// Handle RFC3339/SQL timestamp strings with interval offsets using the
		// same chronological ordering that sorted part.
		if partTS != nil && curVal.Kind == query.KindString && ov.Kind == query.KindString {
			targetT := addWindowIntervalToTime(partTS[part[pos]], iv, add)
			span := nonNullEnd - nonNullStart
			idx := sort.Search(span, func(j int) bool {
				c := partTS[part[nonNullStart+j]].Compare(targetT)
				if desc {
					c = -c
				}
				if isEnd {
					return c > 0
				}
				return c >= 0
			})
			return nonNullStart + idx, nil
		}

		// Preserve exact integer precision when combining integer/float RANGE keys
		// and offsets (e.g. int64 > 2^53 with float64 0.0 or fractional offsets).
		if curRat, okCur := numValueToBigRat(curVal); okCur {
			if ovRat, okOv := numValueToBigRat(ov); okOv && (curVal.Kind == query.KindFloat64 || ov.Kind == query.KindFloat64) {
				targetRat := new(big.Rat)
				if add {
					targetRat.Add(curRat, ovRat)
				} else {
					targetRat.Sub(curRat, ovRat)
				}
				span := nonNullEnd - nonNullStart
				idx := sort.Search(span, func(j int) bool {
					kv := orderKeys[part[nonNullStart+j]][0]
					var c int
					if kRat, ok := numValueToBigRat(kv); ok {
						c = kRat.Cmp(targetRat)
					} else if kv.Kind == query.KindFloat64 {
						if math.IsInf(kv.F64, 1) || math.IsNaN(kv.F64) {
							c = 1
						} else if math.IsInf(kv.F64, -1) {
							c = -1
						}
					}
					if desc {
						c = -c
					}
					if isEnd {
						return c > 0
					}
					return c >= 0
				})
				return nonNullStart + idx, nil
			}
		}

		targetVal, infDir, err := addSubRangeOffset(curVal, ov, add, iv)
		if err != nil {
			return 0, err
		}

		cmpInOrder := func(k query.Value) int {
			var c int
			if infDir < 0 {
				c = 1
			} else if infDir > 0 {
				c = -1
			} else {
				cmp, ok := query.CompareValues(k, targetVal, query.NullSemanticsSQL)
				if !ok {
					return 0
				}
				c = cmp
			}
			if desc {
				c = -c
			}
			return c
		}

		span := nonNullEnd - nonNullStart
		idx := sort.Search(span, func(j int) bool {
			c := cmpInOrder(orderKeys[part[nonNullStart+j]][0])
			if isEnd {
				return c > 0
			}
			return c >= 0
		})
		return nonNullStart + idx, nil
	default:
		return 0, fmt.Errorf("%w: unsupported window frame bound", ErrUnsupportedSQL)
	}
}

func numValueToBigRat(v query.Value) (*big.Rat, bool) {
	switch v.Kind {
	case query.KindInt64:
		return new(big.Rat).SetInt64(v.I64), true
	case query.KindUint64:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(v.U64)), true
	case query.KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return nil, false
		}
		return new(big.Rat).SetFloat64(v.F64), true
	default:
		return nil, false
	}
}

func addSubRangeOffset(curVal, ov query.Value, add bool, iv windowInterval) (query.Value, int, error) {
	if curVal.Kind == query.KindDateTime && ov.Kind == query.KindString {
		t := time.UnixMilli(curVal.I64).UTC()
		resT := addWindowIntervalToTime(t, iv, add)
		return query.DateTimeValue(resT.UnixMilli()), 0, nil
	}
	if curVal.Kind == query.KindInt64 && ov.Kind == query.KindInt64 {
		if add {
			if curVal.I64 > math.MaxInt64-ov.I64 {
				return query.Value{}, 1, nil
			}
			return query.Int64Value(curVal.I64 + ov.I64), 0, nil
		}
		if curVal.I64 < math.MinInt64+ov.I64 {
			return query.Value{}, -1, nil
		}
		return query.Int64Value(curVal.I64 - ov.I64), 0, nil
	}
	isNum := func(k query.ValueKind) bool {
		return k == query.KindInt64 || k == query.KindUint64 || k == query.KindFloat64
	}
	if isNum(curVal.Kind) && isNum(ov.Kind) {
		if curVal.Kind == query.KindFloat64 || ov.Kind == query.KindFloat64 {
			cf, _ := curVal.AsFloat64()
			of, _ := ov.AsFloat64()
			f := cf - of
			if add {
				f = cf + of
			}
			if math.IsInf(f, 1) {
				return query.Value{}, 1, nil
			}
			if math.IsInf(f, -1) {
				return query.Value{}, -1, nil
			}
			return query.Float64Value(f), 0, nil
		}
		res := new(big.Int)
		if curVal.Kind == query.KindUint64 {
			res.SetUint64(curVal.U64)
		} else {
			res.SetInt64(curVal.I64)
		}
		off := new(big.Int)
		if ov.Kind == query.KindUint64 {
			off.SetUint64(ov.U64)
		} else {
			off.SetInt64(ov.I64)
		}
		if add {
			res.Add(res, off)
		} else {
			res.Sub(res, off)
		}
		if curVal.Kind == query.KindUint64 {
			if res.IsUint64() {
				return query.Uint64Value(res.Uint64()), 0, nil
			}
			if res.Sign() < 0 {
				return query.Value{}, -1, nil
			}
			return query.Value{}, 1, nil
		}
		if res.IsInt64() {
			return query.Int64Value(res.Int64()), 0, nil
		}
		if res.Sign() > 0 {
			return query.Value{}, 1, nil
		}
		return query.Value{}, -1, nil
	}
	return query.Value{}, 0, fmt.Errorf("%w: RANGE with offset PRECEDING/FOLLOWING is not supported for column type %s and offset type %s", ErrUnsupportedSQL, curVal.Kind.String(), ov.Kind.String())
}

type windowInterval struct {
	years  int
	months int
	days   int64
	micros int64 // normalized to (-86400e6, +86400e6) so time.Duration never overflows
}

const windowMicrosPerDay int64 = 86400 * 1_000_000

// parseWindowInterval parses PostgreSQL-style interval strings (e.g. "1 day",
// "2 hours 30 minutes", "1 microsecond", "01:30:00") into calendar years/months,
// whole days, and sub-day microseconds.
func parseWindowInterval(s string) (iv windowInterval, neg bool, ok bool) {
	fields := strings.Fields(strings.TrimSpace(s))
	if len(fields) == 0 {
		return windowInterval{}, false, false
	}
	addMicros := func(us float64) {
		wholeDays := math.Trunc(us / float64(windowMicrosPerDay))
		iv.days += int64(wholeDays)
		iv.micros += int64(math.Round(us - wholeDays*float64(windowMicrosPerDay)))
		if iv.micros >= windowMicrosPerDay || iv.micros <= -windowMicrosPerDay {
			iv.days += iv.micros / windowMicrosPerDay
			iv.micros %= windowMicrosPerDay
		}
	}
	for i := 0; i < len(fields); {
		tok := fields[i]
		if strings.Contains(tok, ":") {
			sign := float64(1)
			raw := tok
			if strings.HasPrefix(raw, "-") {
				sign = -1
				raw = raw[1:]
			} else if strings.HasPrefix(raw, "+") {
				raw = raw[1:]
			}
			parts := strings.Split(raw, ":")
			if len(parts) < 2 || len(parts) > 3 {
				return windowInterval{}, false, false
			}
			h, err1 := strconv.ParseInt(parts[0], 10, 64)
			m, err2 := strconv.ParseInt(parts[1], 10, 64)
			if err1 != nil || err2 != nil || h < 0 || m < 0 {
				return windowInterval{}, false, false
			}
			var secF float64
			if len(parts) == 3 {
				var err3 error
				secF, err3 = strconv.ParseFloat(parts[2], 64)
				if err3 != nil || secF < 0 || math.IsNaN(secF) || math.IsInf(secF, 0) {
					return windowInterval{}, false, false
				}
			}
			addMicros(sign * (float64(h*3600+m*60) + secF) * 1e6)
			i++
			continue
		}
		num, err := strconv.ParseFloat(tok, 64)
		if err != nil || math.IsNaN(num) || math.IsInf(num, 0) {
			return windowInterval{}, false, false
		}
		if i+1 >= len(fields) {
			// Bare "0" is a valid zero interval.
			if num == 0 {
				i++
				continue
			}
			return windowInterval{}, false, false
		}
		unit := strings.ToLower(strings.TrimRight(fields[i+1], ","))
		switch unit {
		case "y", "yr", "yrs", "year", "years":
			if num != math.Trunc(num) {
				return windowInterval{}, false, false
			}
			iv.years += int(num)
		case "mon", "mons", "month", "months":
			if num != math.Trunc(num) {
				return windowInterval{}, false, false
			}
			iv.months += int(num)
		case "w", "week", "weeks":
			daysF := num * 7
			whole := math.Trunc(daysF)
			iv.days += int64(whole)
			addMicros((daysF - whole) * float64(windowMicrosPerDay))
		case "d", "day", "days":
			whole := math.Trunc(num)
			iv.days += int64(whole)
			addMicros((num - whole) * float64(windowMicrosPerDay))
		case "h", "hr", "hrs", "hour", "hours":
			addMicros(num * 3600 * 1e6)
		case "m", "min", "mins", "minute", "minutes":
			addMicros(num * 60 * 1e6)
		case "s", "sec", "secs", "second", "seconds":
			addMicros(num * 1e6)
		case "ms", "msec", "msecs", "millisecond", "milliseconds":
			addMicros(num * 1e3)
		case "us", "usec", "usecs", "microsecond", "microseconds":
			addMicros(num)
		default:
			return windowInterval{}, false, false
		}
		i += 2
	}
	// Normalize combined calendar months and days+microseconds before testing negativity
	// (e.g. "1 day -1 hour" == "+23 hours" is positive; "-1 day +1 hour" is negative).
	totalMonths := iv.years*12 + iv.months
	iv.years = totalMonths / 12
	iv.months = totalMonths % 12
	if iv.days > 0 && iv.micros < 0 {
		iv.days--
		iv.micros += windowMicrosPerDay
	} else if iv.days < 0 && iv.micros > 0 {
		iv.days++
		iv.micros -= windowMicrosPerDay
	}
	// Match PostgreSQL interval comparison (30 days/month) for combined sign check.
	totalDays := float64(totalMonths)*30 + float64(iv.days) + float64(iv.micros)/float64(windowMicrosPerDay)
	if totalDays < 0 {
		return iv, true, true
	}
	return iv, false, true
}

func addWindowIntervalToTime(t time.Time, iv windowInterval, add bool) time.Time {
	sign := int64(1)
	if !add {
		sign = -1
	}
	out := addClampedMonths(t, int(sign)*iv.years, int(sign)*iv.months)
	if iv.days != 0 {
		remDays := sign * iv.days
		for remDays > math.MaxInt32 {
			out = out.AddDate(0, 0, math.MaxInt32)
			remDays -= math.MaxInt32
		}
		for remDays < math.MinInt32 {
			out = out.AddDate(0, 0, math.MinInt32)
			remDays -= math.MinInt32
		}
		if remDays != 0 {
			out = out.AddDate(0, 0, int(remDays))
		}
	}
	if iv.micros != 0 {
		out = out.Add(time.Duration(sign*iv.micros) * time.Microsecond)
	}
	return out
}

func parseWindowTimestamp(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// addClampedMonths adds years and months using SQL/PostgreSQL calendar clamping
// (e.g. 2026-03-31 - 1 month -> 2026-02-28 instead of Go's 2026-03-03).
func addClampedMonths(t time.Time, years, months int) time.Time {
	totalMonths := t.Year()*12 + int(t.Month()-1) + years*12 + months
	targetYear := totalMonths / 12
	rem := totalMonths % 12
	if rem < 0 {
		rem += 12
		targetYear--
	}
	targetMonth := time.Month(rem + 1)
	maxDay := time.Date(targetYear, targetMonth+1, 0, 0, 0, 0, 0, time.UTC).Day()
	day := t.Day()
	if day > maxDay {
		day = maxDay
	}
	return time.Date(targetYear, targetMonth, day, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location())
}
