package query

import "fmt"

// rewriteQueryPlanForExecution applies semantics-preserving algebraic rewrites
// to a shallow copy of plan before slot discovery and route selection:
//  1. HAVING-on-key pushdown: top-level AND conjuncts in HAVING that reference
//     only GroupBy keys (and no aggregates or metadata) are pushed into Filter
//     so columnar zone pruning and fast filters execute before grouping.
//  2. OR-to-IN folding: chains of `col = lit1 OR col = lit2 OR ...` on the same
//     field with uniform non-null literal kinds are rewritten to `col IN (...)`
//     to unlock compressed-domain dictionary-LUT and int64-set filtering.
func rewriteQueryPlanForExecution(plan QueryPlan) QueryPlan {
	if plan.GroupBy != nil && plan.Having != nil && len(plan.GroupBy.Keys) > 0 &&
		plan.Unnest == nil && plan.Lookup == nil && len(plan.PreProject) == 0 &&
		plan.VectorSearch == nil && plan.TextSearch == nil && plan.HybridSearch == nil {
		plan = pushdownHavingKeyPredicates(plan)
	}
	if plan.Filter != nil {
		plan.Filter = rewriteOrToIn(plan.Filter)
	}
	return plan
}

// pushdownHavingKeyPredicates splits top-level AND conjuncts of plan.Having and
// moves conjuncts that depend exclusively on GroupBy key aliases (without any
// aggregate reference or metadata field) into plan.Filter.
func pushdownHavingKeyPredicates(plan QueryPlan) QueryPlan {
	gb := plan.GroupBy
	aggNames := make(map[string]struct{}, len(gb.Aggs))
	for i, a := range gb.Aggs {
		name := a.Name
		if name == "" {
			name = fmt.Sprintf("agg_%d", i)
		}
		aggNames[name] = struct{}{}
	}
	keyExprByName := make(map[string]*Expr, len(gb.Keys))
	for _, k := range gb.Keys {
		if k.Name == "" || k.Expr == nil {
			continue
		}
		if _, collides := aggNames[k.Name]; collides {
			continue
		}
		if exprReferencesMetadata(k.Expr) {
			continue
		}
		keyExprByName[k.Name] = k.Expr
	}
	if len(keyExprByName) == 0 {
		return plan
	}

	var conjuncts []*Expr
	var splitAnd func(e *Expr)
	splitAnd = func(e *Expr) {
		if e == nil {
			return
		}
		if e.Kind == ExprBinary && e.BinOp == OpAnd {
			splitAnd(e.Left)
			splitAnd(e.Right)
			return
		}
		conjuncts = append(conjuncts, e)
	}
	splitAnd(plan.Having)

	var pushed []*Expr
	var kept []*Expr
	for _, c := range conjuncts {
		if sub, ok := substituteHavingKeyRefs(c, keyExprByName, aggNames); ok {
			pushed = append(pushed, sub)
		} else {
			kept = append(kept, c)
		}
	}
	if len(pushed) == 0 {
		return plan
	}

	newFilter := plan.Filter
	for _, p := range pushed {
		if newFilter == nil {
			newFilter = p
		} else {
			newFilter = And(newFilter, p)
		}
	}
	plan.Filter = newFilter

	var newHaving *Expr
	for _, k := range kept {
		if newHaving == nil {
			newHaving = k
		} else {
			newHaving = And(newHaving, k)
		}
	}
	plan.Having = newHaving
	return plan
}

// substituteHavingKeyRefs clones e while replacing every ExprFieldRef matching
// a GroupBy key alias with its underlying key expression. Returns (nil, false)
// if e references any aggregate, unknown field, metadata, or non-pushable node,
// or if e references no GroupBy key at all.
func substituteHavingKeyRefs(e *Expr, keyExprs map[string]*Expr, aggNames map[string]struct{}) (*Expr, bool) {
	refsKey := false
	var walk func(n *Expr) (*Expr, bool)
	walk = func(n *Expr) (*Expr, bool) {
		if n == nil {
			return nil, true
		}
		switch n.Kind {
		case ExprLiteral, ExprParamRef:
			return n, true
		case ExprFieldRef:
			if _, isAgg := aggNames[n.Path]; isAgg {
				return nil, false
			}
			ke, ok := keyExprs[n.Path]
			if !ok {
				return nil, false
			}
			refsKey = true
			return ke, true
		case ExprBinary:
			switch n.BinOp {
			case OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte, OpIsDistinctFrom, OpIsNotDistinctFrom, OpAnd, OpOr:
			default:
				// Keep potentially failing arithmetic (+, -, *, /, %) in HAVING
				// so short-circuiting on aggregate conjuncts is preserved.
				return nil, false
			}
			l, lok := walk(n.Left)
			if !lok {
				return nil, false
			}
			r, rok := walk(n.Right)
			if !rok {
				return nil, false
			}
			cp := *n
			cp.Left = l
			cp.Right = r
			return &cp, true
		case ExprUnary:
			if n.UnOp == OpExists {
				// Group keys normalize Missing -> Null, so EXISTS(key) is
				// not equivalent before vs after grouping.
				return nil, false
			}
			c, ok := walk(n.Child)
			if !ok {
				return nil, false
			}
			cp := *n
			cp.Child = c
			return &cp, true
		case ExprInList, ExprLike, ExprRegex:
			c, ok := walk(n.Child)
			if !ok {
				return nil, false
			}
			cp := *n
			cp.Child = c
			return &cp, true
		default:
			return nil, false
		}
	}
	out, ok := walk(e)
	if !ok || !refsKey {
		return nil, false
	}
	return out, true
}

// rewriteOrToIn folds chains of `col = lit1 OR col = lit2 ...` on the same
// non-metadata field with uniform non-null literal kinds into `ExprInList`.
func rewriteOrToIn(e *Expr) *Expr {
	if e == nil {
		return nil
	}
	if e.Kind == ExprBinary && e.BinOp == OpAnd {
		nl := rewriteOrToIn(e.Left)
		nr := rewriteOrToIn(e.Right)
		if nl == e.Left && nr == e.Right {
			return e
		}
		cp := *e
		cp.Left = nl
		cp.Right = nr
		return &cp
	}
	if e.Kind == ExprBinary && e.BinOp == OpOr {
		if folded, ok := tryFoldOrChainToIn(e); ok {
			return folded
		}
	}
	return e
}

func tryFoldOrChainToIn(e *Expr) (*Expr, bool) {
	var fieldPath string
	var litKind ValueKind
	var matchArrayElem bool
	var vals []Value

	var walk func(n *Expr) bool
	walk = func(n *Expr) bool {
		if n == nil {
			return false
		}
		if n.Kind == ExprBinary && n.BinOp == OpOr {
			return walk(n.Left) && walk(n.Right)
		}
		if n.Kind == ExprBinary && n.BinOp == OpEq && n.Left != nil && n.Right != nil {
			var f *Expr
			var lit Value
			if n.Left.Kind == ExprFieldRef && n.Right.Kind == ExprLiteral {
				f = n.Left
				lit = n.Right.Lit
			} else if n.Right.Kind == ExprFieldRef && n.Left.Kind == ExprLiteral && !n.MatchArrayElem {
				f = n.Right
				lit = n.Left.Lit
			} else {
				return false
			}
			if f.Path == "" || isMetadataField(f.Path) || lit.IsNullOrMissing() {
				return false
			}
			if lit.Kind != KindInt64 && lit.Kind != KindString {
				return false
			}
			if fieldPath == "" {
				fieldPath = f.Path
				litKind = lit.Kind
				matchArrayElem = n.MatchArrayElem
			} else if f.Path != fieldPath || lit.Kind != litKind || n.MatchArrayElem != matchArrayElem {
				return false
			}
			vals = append(vals, lit)
			return true
		}
		return false
	}

	if !walk(e) || len(vals) < 2 {
		return nil, false
	}
	return &Expr{
		Kind:           ExprInList,
		Child:          Field(fieldPath),
		List:           vals,
		MatchArrayElem: matchArrayElem,
	}, true
}
