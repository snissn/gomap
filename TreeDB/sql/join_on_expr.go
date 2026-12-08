package sql

import (
	"unsafe"

	"github.com/snissn/gomap/TreeDB/query"
)

// splitJoinConjuncts flattens a tree of AND nodes into its conjuncts.
func splitJoinConjuncts(e Expr, out []Expr) []Expr {
	if be, ok := e.(*BinaryExpr); ok && be.Op == query.OpAnd {
		out = splitJoinConjuncts(be.Left, out)
		return splitJoinConjuncts(be.Right, out)
	}
	return append(out, e)
}

// execMemJoinOnExpr executes an INNER/LEFT/RIGHT/FULL join whose ON clause is a
// general boolean expression. When one AND-conjunct is a column = column
// equality spanning both inputs it is used as a hash key to prune candidate
// pairs; the full ON expression is always evaluated on each candidate pair, so
// the hash key is only an accelerator and never changes the result. Outer-join
// null extension is decided by whether any candidate pair satisfied ON.
func (ec *extendedExecCtx) execMemJoinOnExpr(
	left, right *memTable,
	j *JoinClause,
	build func([][]query.Value) *memTable,
	isLeftPref, isRightPref func(string) bool,
) (*memTable, error) {
	nLeft, nRight := len(left.columns), len(right.columns)
	schema := build(nil)
	schema.databaseName = DatabaseNameFromContext(ec.ctx)
	schema.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	cond, err := compileMemExpr(j.OnExpr, schema, ec.params)
	if err != nil {
		return nil, err
	}

	// side reports 1 when path belongs only to the left input, 2 when only to
	// the right input, and 0 when unknown or ambiguous.
	side := func(path string) int {
		l, r := isLeftPref(path), isRightPref(path)
		if l != r {
			if l {
				return 1
			}
			return 2
		}
		if l && r {
			return 0
		}
		_, _, inL := left.resolvePath(path)
		_, _, inR := right.resolvePath(path)
		switch {
		case inL && !inR:
			return 1
		case inR && !inL:
			return 2
		}
		return 0
	}
	var leftKeyCE, rightKeyCE *compiledMemExpr
	for _, c := range splitJoinConjuncts(j.OnExpr, nil) {
		be, ok := c.(*BinaryExpr)
		if !ok || be.Op != query.OpEq {
			continue
		}
		li, lok := be.Left.(*IdentExpr)
		ri, rok := be.Right.(*IdentExpr)
		if !lok || !rok {
			continue
		}
		ls, rs := side(li.Path()), side(ri.Path())
		if ls == 2 && rs == 1 {
			li, ri = ri, li
		} else if ls != 1 || rs != 2 {
			continue
		}
		lce, lErr := compileMemExpr(li, left, ec.params)
		rce, rErr := compileMemExpr(ri, right, ec.params)
		if lErr != nil || rErr != nil {
			continue
		}
		leftKeyCE, rightKeyCE = lce, rce
		break
	}

	valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
	if n := int64(len(right.rows)); n > 0 {
		if err := ec.budget.addBytes(n*(valSlotBytes+1+40) + 64); err != nil {
			return nil, err
		}
	}
	matchedRight := make([]bool, len(right.rows))
	var rightKeys []query.Value
	var hashBuckets map[uint64][]int
	var allRight []int
	if leftKeyCE != nil {
		rightKeys = make([]query.Value, len(right.rows))
		hashBuckets = make(map[uint64][]int, len(right.rows))
		for rIdx, rRow := range right.rows {
			kv, err := rightKeyCE.eval(rRow)
			if err != nil {
				return nil, err
			}
			if extra := estimateValueBytes(kv) - valSlotBytes; extra > 0 {
				if err := ec.budget.addBytes(extra); err != nil {
					return nil, err
				}
			}
			rightKeys[rIdx] = kv
			if kv.IsNullOrMissing() {
				continue
			}
			h := query.HashValue(kv)
			hashBuckets[h] = append(hashBuckets[h], rIdx)
		}
	} else {
		allRight = make([]int, len(right.rows))
		for i := range allRight {
			allRight[i] = i
		}
	}

	emitLeftUnmatched := j.Kind == query.JoinLeft || j.IsFull
	emitRightUnmatched := j.IsRight || j.IsFull
	nullValues := func(dst []query.Value) {
		for i := range dst {
			dst[i] = query.NullValue()
		}
	}
	var outRows [][]query.Value
	buf := make([]query.Value, nLeft+nRight)
	for _, lRow := range left.rows {
		if err := ec.ctx.Err(); err != nil {
			return nil, err
		}
		candidates := allRight
		var lk query.Value
		if leftKeyCE != nil {
			lk, err = leftKeyCE.eval(lRow)
			if err != nil {
				return nil, err
			}
			candidates = nil
			if !lk.IsNullOrMissing() {
				candidates = hashBuckets[query.HashValue(lk)]
			}
		}
		matched := false
		for _, rIdx := range candidates {
			if leftKeyCE != nil {
				if cmp, ok := query.CompareValues(lk, rightKeys[rIdx], query.NullSemanticsSQL); !ok || cmp != 0 {
					continue
				}
			}
			copy(buf, lRow)
			copy(buf[nLeft:], right.rows[rIdx])
			ok, err := cond.evalBool(buf)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			matched = true
			matchedRight[rIdx] = true
			if err := ec.budget.addValues(buf); err != nil {
				return nil, err
			}
			outRows = append(outRows, buf)
			buf = make([]query.Value, nLeft+nRight)
		}
		if !matched && emitLeftUnmatched {
			row := make([]query.Value, nLeft+nRight)
			copy(row, lRow)
			nullValues(row[nLeft:])
			if err := ec.budget.addValues(row); err != nil {
				return nil, err
			}
			outRows = append(outRows, row)
		}
	}
	if emitRightUnmatched {
		for rIdx, rRow := range right.rows {
			if matchedRight[rIdx] {
				continue
			}
			row := make([]query.Value, nLeft+nRight)
			nullValues(row[:nLeft])
			copy(row[nLeft:], rRow)
			if err := ec.budget.addValues(row); err != nil {
				return nil, err
			}
			outRows = append(outRows, row)
		}
	}
	return build(outRows), nil
}
