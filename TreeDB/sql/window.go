package sql

import (
	"fmt"
	"math"
	"math/big"
	"sort"
	"strings"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/query"
)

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
		if hasOrder && len(part) > 1 {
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

		// Compute peer groups [start, end) within this partition.
		// Without ORDER BY, the entire partition is one peer group (SQL RANGE semantics).
		type peerGroup struct {
			start int
			end   int
		}
		var peers []peerGroup
		if !hasOrder {
			peers = []peerGroup{{start: 0, end: len(part)}}
		} else {
			start := 0
			for start < len(part) {
				end := start + 1
				for end < len(part) && valueTuplesEqual(orderKeys[part[start]], orderKeys[part[end]]) {
					end++
				}
				peers = append(peers, peerGroup{start: start, end: end})
				start = end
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
			firstVal := arg0Vals[part[0]]
			for _, rowIdx := range part {
				results[rowIdx] = firstVal
			}

		case "LAST_VALUE":
			for _, pg := range peers {
				lastVal := arg0Vals[part[pg.end-1]]
				for pos := pg.start; pos < pg.end; pos++ {
					results[part[pos]] = lastVal
				}
			}

		case "COUNT", "SUM", "AVG", "MIN", "MAX":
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
