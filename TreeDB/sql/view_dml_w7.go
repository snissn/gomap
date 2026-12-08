package sql

import (
	"context"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

const (
	sqlStateObjectNotInPrerequisiteState = "55000"
	maxUpdatableViewDepth                = 16
)

// nonUpdatableViewError is returned fail-closed when DML targets a view that is
// not automatically updatable (or references an unexposed/ambiguous view column).
// It wraps ErrUnsupportedSQL and reports PostgreSQL SQLSTATE 55000.
type nonUpdatableViewError struct {
	code string
	msg  string
}

func (e *nonUpdatableViewError) Error() string    { return e.msg }
func (e *nonUpdatableViewError) SQLState() string { return e.code }
func (e *nonUpdatableViewError) Unwrap() error    { return ErrUnsupportedSQL }

func viewDMLError(op, viewName, reason string) error {
	verb := fmt.Sprintf("cannot modify view %q", viewName)
	switch op {
	case "INSERT":
		verb = fmt.Sprintf("cannot insert into view %q", viewName)
	case "UPDATE":
		verb = fmt.Sprintf("cannot update view %q", viewName)
	case "DELETE":
		verb = fmt.Sprintf("cannot delete from view %q", viewName)
	}
	if reason != "" {
		verb = verb + ": " + reason
	}
	return &nonUpdatableViewError{code: sqlStateObjectNotInPrerequisiteState, msg: verb}
}

// updatableViewSpec describes a resolved automatically updatable simple view
// (including chains of simple views) mapped onto a single base table.
type updatableViewSpec struct {
	viewName   string
	baseTable  string
	selectAll  bool
	viewCols   []string
	viewToBase map[string]string
	baseWhere  Expr
}

// resolveUpdatableView returns (spec, true, nil) when tableName is an
// automatically updatable view, (nil, false, nil) when it is not a view, or
// a fail-closed SQLSTATE 55000 error wrapping ErrUnsupportedSQL when it is a
// non-updatable view.
func resolveUpdatableView(ctx context.Context, mgr *collections.CollectionManager, tableName, op string) (*updatableViewSpec, bool, error) {
	if mgr == nil || tableName == "" || isReservedInternalCollection(tableName) {
		return nil, false, nil
	}
	viewSQL, isView, err := lookupView(ctx, mgr, tableName)
	if err != nil || !isView {
		return nil, false, err
	}
	spec, err := resolveUpdatableViewSQL(ctx, mgr, tableName, viewSQL, op, map[string]bool{tableName: true}, 0)
	if err != nil {
		return nil, true, err
	}
	return spec, true, nil
}

func resolveUpdatableViewSQL(
	ctx context.Context,
	mgr *collections.CollectionManager,
	viewName, viewSQL, op string,
	seen map[string]bool,
	depth int,
) (*updatableViewSpec, error) {
	if depth >= maxUpdatableViewDepth {
		return nil, viewDMLError(op, viewName, "view nesting depth limit exceeded")
	}
	parsed, err := Parse(viewSQL)
	if err != nil {
		return nil, viewDMLError(op, viewName, "view definition could not be parsed")
	}
	sel, ok := parsed.(*SelectStmt)
	if !ok || sel == nil {
		return nil, viewDMLError(op, viewName, "view query is not a simple SELECT")
	}
	if err := validateUpdatableViewSelect(sel, op, viewName); err != nil {
		return nil, err
	}

	var stepSelectAll bool
	var stepCols []string
	var stepToBase map[string]string
	if len(sel.Select) == 1 && sel.Select[0].Star {
		if sel.Select[0].Expr != nil {
			q, ok := starQualifier(sel.Select[0])
			if !ok || !sourceMatchesStarQualifier(q, sel.From.Alias, sel.From.Name) {
				return nil, viewDMLError(op, viewName, "qualified wildcard does not match base relation")
			}
		}
		stepSelectAll = true
	} else {
		stepCols = make([]string, 0, len(sel.Select))
		stepToBase = make(map[string]string, len(sel.Select))
		for _, item := range sel.Select {
			if item.Star {
				return nil, viewDMLError(op, viewName, "mixed wildcard and column projections are not supported")
			}
			srcCol, ok := extractSimpleViewColumnRef(item.Expr, sel.From)
			if !ok {
				return nil, viewDMLError(op, viewName, "view projection must reference simple base table columns")
			}
			outCol := item.Alias
			if outCol == "" {
				outCol = srcCol
			}
			if _, dup := stepToBase[outCol]; dup {
				return nil, viewDMLError(op, viewName, fmt.Sprintf("duplicate view column %q", outCol))
			}
			stepCols = append(stepCols, outCol)
			stepToBase[outCol] = srcCol
		}
	}

	var stepWhere Expr
	if sel.Where != nil {
		if exprHasAggOrWindow(sel.Where) {
			return nil, viewDMLError(op, viewName, "view WHERE clause cannot contain aggregates or window functions")
		}
		if exprContainsSubquery(sel.Where) {
			return nil, viewDMLError(op, viewName, "views containing subqueries in WHERE are not automatically updatable")
		}
		if stepWhere, err = rewriteViewExpr(sel.Where, viewExprRewriteOpts{stripFrom: &sel.From, op: op, viewName: viewName}); err != nil {
			return nil, err
		}
	}

	fromName := sel.From.Name
	if isVirtualCatalogTable(fromName) || isReservedInternalCollection(fromName) {
		return nil, viewDMLError(op, viewName, "view references a system or reserved relation")
	}
	innerSQL, innerIsView, err := lookupView(ctx, mgr, fromName)
	if err != nil {
		return nil, err
	}
	if !innerIsView {
		return &updatableViewSpec{
			viewName: viewName, baseTable: fromName,
			selectAll: stepSelectAll, viewCols: stepCols, viewToBase: stepToBase, baseWhere: stepWhere,
		}, nil
	}
	if seen[fromName] {
		return nil, viewDMLError(op, viewName, "recursive view cycle")
	}
	seen[fromName] = true
	innerSpec, err := resolveUpdatableViewSQL(ctx, mgr, fromName, innerSQL, op, seen, depth+1)
	if err != nil {
		return nil, viewDMLError(op, viewName, err.Error())
	}

	composed := &updatableViewSpec{viewName: viewName, baseTable: innerSpec.baseTable}
	if stepSelectAll {
		composed.selectAll = innerSpec.selectAll
		composed.viewCols = append([]string(nil), innerSpec.viewCols...)
		if innerSpec.viewToBase != nil {
			composed.viewToBase = make(map[string]string, len(innerSpec.viewToBase))
			for k, v := range innerSpec.viewToBase {
				composed.viewToBase[k] = v
			}
		}
	} else {
		composed.viewCols = stepCols
		composed.viewToBase = make(map[string]string, len(stepCols))
		for _, vc := range stepCols {
			innerCol := stepToBase[vc]
			if innerSpec.selectAll {
				composed.viewToBase[vc] = innerCol
			} else {
				baseCol, ok := innerSpec.viewToBase[innerCol]
				if !ok {
					return nil, viewDMLError(op, viewName, fmt.Sprintf("column %q not exposed by underlying view %q", innerCol, fromName))
				}
				composed.viewToBase[vc] = baseCol
			}
		}
	}

	var rewrittenStepWhere Expr
	if stepWhere != nil {
		if rewrittenStepWhere, err = rewriteViewExpr(stepWhere, viewExprRewriteOpts{mgr: mgr, spec: innerSpec, op: op, viewName: viewName}); err != nil {
			return nil, err
		}
	}
	composed.baseWhere = combinePredicatesAnd(innerSpec.baseWhere, rewrittenStepWhere)
	return composed, nil
}

func validateUpdatableViewSelect(sel *SelectStmt, op, viewName string) error {
	switch {
	case sel.Explain:
		return viewDMLError(op, viewName, "EXPLAIN views are not updatable")
	case sel.Distinct:
		return viewDMLError(op, viewName, "views containing DISTINCT are not automatically updatable")
	case len(sel.With) > 0:
		return viewDMLError(op, viewName, "views containing WITH are not automatically updatable")
	case len(sel.Values) > 0:
		return viewDMLError(op, viewName, "views containing VALUES are not automatically updatable")
	case sel.From.Name == "" || sel.From.Subquery != nil || sel.From.TableFunc != nil || len(sel.From.ColumnAliases) > 0:
		return viewDMLError(op, viewName, "views that do not select from a single table or view are not automatically updatable")
	case sel.Unnest != nil || sel.Join != nil || len(sel.ExtraJoins) > 0:
		return viewDMLError(op, viewName, "views containing joins or UNNEST are not automatically updatable")
	case len(sel.GroupBy) > 0:
		return viewDMLError(op, viewName, "views containing GROUP BY are not automatically updatable")
	case sel.Having != nil:
		return viewDMLError(op, viewName, "views containing HAVING are not automatically updatable")
	case sel.Limit != nil || sel.Offset != nil:
		return viewDMLError(op, viewName, "views containing LIMIT or OFFSET are not automatically updatable")
	case sel.Locking != nil:
		return viewDMLError(op, viewName, "views containing row locking clauses are not automatically updatable")
	case len(sel.Select) == 0:
		return viewDMLError(op, viewName, "view has empty projection list")
	}
	return nil
}

func extractSimpleViewColumnRef(e Expr, from TableRef) (string, bool) {
	id, ok := e.(*IdentExpr)
	if !ok || len(id.Parts) == 0 {
		return "", false
	}
	switch len(id.Parts) {
	case 1:
		return id.Parts[0], true
	case 2:
		return id.Parts[1], sourceMatchesStarQualifier(id.Parts[0], from.Alias, from.Name)
	case 3:
		return id.Parts[2], strings.EqualFold(id.Parts[0], "public") && sourceMatchesStarQualifier(id.Parts[1], from.Alias, from.Name)
	default:
		return "", false
	}
}

func exprHasAggOrWindow(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *WindowExpr:
		return true
	case *FuncExpr:
		if isAggregateFuncName(n.Name) {
			return true
		}
		for _, arg := range n.Args {
			if exprHasAggOrWindow(arg) {
				return true
			}
		}
	case *BinaryExpr:
		return exprHasAggOrWindow(n.Left) || exprHasAggOrWindow(n.Right)
	case *UnaryExpr:
		return exprHasAggOrWindow(n.Child)
	case *InExpr:
		if exprHasAggOrWindow(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprHasAggOrWindow(item) {
				return true
			}
		}
	case *BetweenExpr:
		return exprHasAggOrWindow(n.Child) || exprHasAggOrWindow(n.Low) || exprHasAggOrWindow(n.High)
	case *LikeExpr:
		return exprHasAggOrWindow(n.Child) || exprHasAggOrWindow(n.Pattern)
	case *JSONPathExpr:
		return exprHasAggOrWindow(n.Target)
	case *CastExpr:
		return exprHasAggOrWindow(n.Expr)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprHasAggOrWindow(el) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprHasAggOrWindow(n.Target) || exprHasAggOrWindow(n.Index)
	case *CaseExpr:
		if exprHasAggOrWindow(n.Operand) || exprHasAggOrWindow(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasAggOrWindow(w.Cond) || exprHasAggOrWindow(w.Result) {
				return true
			}
		}
	case *InSubqueryExpr:
		return exprHasAggOrWindow(n.Child)
	}
	return false
}

func combinePredicatesAnd(left, right Expr) Expr {
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}
	return &BinaryExpr{Op: query.OpAnd, Left: left, Right: right}
}

type extraSourceScope struct {
	qual  string
	cols  map[string]bool
	known bool
}

func collectDMLExtraSources(mgr *collections.CollectionManager, from *TableRef, joins []*JoinClause) []extraSourceScope {
	if from == nil {
		return nil
	}
	sources := make([]extraSourceScope, 0, 1+len(joins))
	addRef := func(ref TableRef) {
		qual := ref.Alias
		if qual == "" {
			qual = ref.Name
		}
		cols, known := collectTableRefColumnsSeen(ref, mgr, nil, map[string]bool{})
		sources = append(sources, extraSourceScope{qual: qual, cols: cols, known: known})
	}
	addRef(*from)
	for _, j := range joins {
		if j == nil {
			continue
		}
		addRef(TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases})
	}
	return sources
}

func exprContainsSubquery(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *ExistsExpr, *SubqueryExpr, *InSubqueryExpr:
		return true
	case *BinaryExpr:
		return exprContainsSubquery(n.Left) || exprContainsSubquery(n.Right)
	case *UnaryExpr:
		return exprContainsSubquery(n.Child)
	case *InExpr:
		if exprContainsSubquery(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprContainsSubquery(item) {
				return true
			}
		}
	case *BetweenExpr:
		return exprContainsSubquery(n.Child) || exprContainsSubquery(n.Low) || exprContainsSubquery(n.High)
	case *LikeExpr:
		return exprContainsSubquery(n.Child) || exprContainsSubquery(n.Pattern)
	case *JSONPathExpr:
		return exprContainsSubquery(n.Target)
	case *FuncExpr:
		for _, a := range n.Args {
			if exprContainsSubquery(a) {
				return true
			}
		}
	case *CastExpr:
		return exprContainsSubquery(n.Expr)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprContainsSubquery(el) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprContainsSubquery(n.Target) || exprContainsSubquery(n.Index)
	case *CaseExpr:
		if exprContainsSubquery(n.Operand) || exprContainsSubquery(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprContainsSubquery(w.Cond) || exprContainsSubquery(w.Result) {
				return true
			}
		}
	}
	return false
}

type viewExprRewriteOpts struct {
	mgr             *collections.CollectionManager
	spec            *updatableViewSpec
	stripFrom       *TableRef
	origTable       string
	origAlias       string
	rewrittenAlias  string
	hasExtraSources bool
	extraSources    []extraSourceScope
	allowExcluded   bool
	qualifyBase     string
	inSubquery      bool
	innerAliases    map[string]bool
	innerCols       map[string]bool
	op              string
	viewName        string
}

func (o viewExprRewriteOpts) matchesTargetQualifier(q string) bool {
	if o.origAlias != "" {
		return q == o.origAlias
	}
	return sourceMatchesStarQualifier(q, "", o.origTable)
}

func (o viewExprRewriteOpts) mapColumn(col string) (string, bool) {
	if o.spec == nil || o.spec.selectAll {
		return col, true
	}
	base, ok := o.spec.viewToBase[col]
	return base, ok
}

func rewriteViewExprSlice(exprs []Expr, opts viewExprRewriteOpts) ([]Expr, error) {
	if len(exprs) == 0 {
		return nil, nil
	}
	out := make([]Expr, len(exprs))
	for i, e := range exprs {
		rw, err := rewriteViewExpr(e, opts)
		if err != nil {
			return nil, err
		}
		out[i] = rw
	}
	return out, nil
}

func rewriteViewExpr(e Expr, opts viewExprRewriteOpts) (Expr, error) {
	if e == nil {
		return nil, nil
	}
	switch n := e.(type) {
	case *IdentExpr:
		return rewriteViewIdent(n, opts)
	case *LiteralExpr:
		cp := *n
		return &cp, nil
	case *ParamExpr:
		cp := *n
		return &cp, nil
	case *BinaryExpr:
		l, err := rewriteViewExpr(n.Left, opts)
		if err != nil {
			return nil, err
		}
		r, err := rewriteViewExpr(n.Right, opts)
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, nil
	case *UnaryExpr:
		c, err := rewriteViewExpr(n.Child, opts)
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: n.Op, Child: c}, nil
	case *InExpr:
		c, err := rewriteViewExpr(n.Child, opts)
		if err != nil {
			return nil, err
		}
		list, err := rewriteViewExprSlice(n.List, opts)
		if err != nil {
			return nil, err
		}
		return &InExpr{Child: c, List: list, Negated: n.Negated}, nil
	case *BetweenExpr:
		c, err := rewriteViewExpr(n.Child, opts)
		if err != nil {
			return nil, err
		}
		lo, err := rewriteViewExpr(n.Low, opts)
		if err != nil {
			return nil, err
		}
		hi, err := rewriteViewExpr(n.High, opts)
		if err != nil {
			return nil, err
		}
		return &BetweenExpr{Child: c, Low: lo, High: hi, Negated: n.Negated}, nil
	case *LikeExpr:
		c, err := rewriteViewExpr(n.Child, opts)
		if err != nil {
			return nil, err
		}
		p, err := rewriteViewExpr(n.Pattern, opts)
		if err != nil {
			return nil, err
		}
		return &LikeExpr{Child: c, Pattern: p, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, nil
	case *JSONPathExpr:
		t, err := rewriteViewExpr(n.Target, opts)
		if err != nil {
			return nil, err
		}
		return &JSONPathExpr{Target: t, Path: append([]string(nil), n.Path...), AsText: n.AsText}, nil
	case *FuncExpr:
		args, err := rewriteViewExprSlice(n.Args, opts)
		if err != nil {
			return nil, err
		}
		return &FuncExpr{Name: n.Name, Args: args, Distinct: n.Distinct, Star: n.Star}, nil
	case *CastExpr:
		inner, err := rewriteViewExpr(n.Expr, opts)
		if err != nil {
			return nil, err
		}
		return &CastExpr{Expr: inner, TargetType: n.TargetType}, nil
	case *ArrayExpr:
		elems, err := rewriteViewExprSlice(n.Elements, opts)
		if err != nil {
			return nil, err
		}
		return &ArrayExpr{Elements: elems}, nil
	case *SubscriptExpr:
		t, err := rewriteViewExpr(n.Target, opts)
		if err != nil {
			return nil, err
		}
		idx, err := rewriteViewExpr(n.Index, opts)
		if err != nil {
			return nil, err
		}
		return &SubscriptExpr{Target: t, Index: idx}, nil
	case *CaseExpr:
		opExpr, err := rewriteViewExpr(n.Operand, opts)
		if err != nil {
			return nil, err
		}
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			cond, err := rewriteViewExpr(w.Cond, opts)
			if err != nil {
				return nil, err
			}
			res, err := rewriteViewExpr(w.Result, opts)
			if err != nil {
				return nil, err
			}
			whens[i] = CaseWhen{Cond: cond, Result: res}
		}
		elseExpr, err := rewriteViewExpr(n.Else, opts)
		if err != nil {
			return nil, err
		}
		return &CaseExpr{Operand: opExpr, Whens: whens, Else: elseExpr}, nil
	case *InSubqueryExpr:
		c, err := rewriteViewExpr(n.Child, opts)
		if err != nil {
			return nil, err
		}
		q, err := rewriteCorrelatedSubquerySelect(n.Query, opts)
		if err != nil {
			return nil, err
		}
		return &InSubqueryExpr{Child: c, Query: q, Negated: n.Negated}, nil
	case *SubqueryExpr:
		q, err := rewriteCorrelatedSubquerySelect(n.Query, opts)
		if err != nil {
			return nil, err
		}
		return &SubqueryExpr{Query: q}, nil
	case *ExistsExpr:
		q, err := rewriteCorrelatedSubquerySelect(n.Query, opts)
		if err != nil {
			return nil, err
		}
		return &ExistsExpr{Query: q, Negated: n.Negated}, nil
	case *WindowExpr:
		var fn *FuncExpr
		if n.Func != nil {
			rw, err := rewriteViewExpr(n.Func, opts)
			if err != nil {
				return nil, err
			}
			fn = rw.(*FuncExpr)
		}
		var over *WindowSpec
		if n.Over != nil {
			partBy, err := rewriteViewExprSlice(n.Over.PartitionBy, opts)
			if err != nil {
				return nil, err
			}
			orderBy := make([]OrderByItem, len(n.Over.OrderBy))
			for i, ob := range n.Over.OrderBy {
				rw, err := rewriteViewExpr(ob.Expr, opts)
				if err != nil {
					return nil, err
				}
				orderBy[i] = OrderByItem{Expr: rw, Desc: ob.Desc, NullsLast: ob.NullsLast, HasNullsOrder: ob.HasNullsOrder}
			}
			over = &WindowSpec{PartitionBy: partBy, OrderBy: orderBy, Frame: n.Over.Frame}
		}
		return &WindowExpr{Func: fn, Over: over}, nil
	default:
		return e, nil
	}
}

func rewriteCorrelatedSubquerySelect(sub *SelectStmt, opts viewExprRewriteOpts) (*SelectStmt, error) {
	if sub == nil || opts.spec == nil {
		return sub, nil
	}
	innerAliases, innerCols := collectInnerScope(sub, opts.mgr, nil)
	mergedAliases := make(map[string]bool, len(opts.innerAliases)+len(innerAliases)+len(sub.With))
	for k, v := range opts.innerAliases {
		mergedAliases[k] = v
	}
	for k, v := range innerAliases {
		mergedAliases[k] = v
	}
	for _, cte := range sub.With {
		if cte != nil && cte.Name != "" {
			mergedAliases[cte.Name] = true
		}
	}
	var mergedCols map[string]bool
	if innerCols != nil && (!opts.inSubquery || opts.innerCols != nil) {
		mergedCols = make(map[string]bool, len(opts.innerCols)+len(innerCols))
		for k, v := range opts.innerCols {
			mergedCols[k] = v
		}
		for k, v := range innerCols {
			mergedCols[k] = v
		}
	}

	subOpts := opts
	subOpts.inSubquery = true
	subOpts.innerAliases = mergedAliases
	subOpts.innerCols = mergedCols

	cp := *sub
	var err error
	if cp.Where, err = rewriteViewExpr(sub.Where, subOpts); err != nil {
		return nil, err
	}
	if cp.Having, err = rewriteViewExpr(sub.Having, subOpts); err != nil {
		return nil, err
	}
	if len(sub.Select) > 0 {
		items := make([]SelectItem, len(sub.Select))
		for i, item := range sub.Select {
			if item.Star {
				items[i] = item
				continue
			}
			rw, err := rewriteViewExpr(item.Expr, subOpts)
			if err != nil {
				return nil, err
			}
			items[i] = SelectItem{Expr: rw, Alias: item.Alias}
		}
		cp.Select = items
	}
	if cp.GroupBy, err = rewriteViewExprSlice(sub.GroupBy, subOpts); err != nil {
		return nil, err
	}
	if len(sub.OrderBy) > 0 {
		obs := make([]OrderByItem, len(sub.OrderBy))
		for i, ob := range sub.OrderBy {
			rw, err := rewriteViewExpr(ob.Expr, subOpts)
			if err != nil {
				return nil, err
			}
			obs[i] = OrderByItem{Expr: rw, Desc: ob.Desc, NullsLast: ob.NullsLast, HasNullsOrder: ob.HasNullsOrder}
		}
		cp.OrderBy = obs
	}
	if sub.Join != nil && sub.Join.OnExpr != nil {
		jc := *sub.Join
		if jc.OnExpr, err = rewriteViewExpr(sub.Join.OnExpr, subOpts); err != nil {
			return nil, err
		}
		cp.Join = &jc
	}
	if len(sub.ExtraJoins) > 0 {
		ejs := make([]*JoinClause, len(sub.ExtraJoins))
		for i, j := range sub.ExtraJoins {
			if j == nil || j.OnExpr == nil {
				ejs[i] = j
				continue
			}
			jc := *j
			if jc.OnExpr, err = rewriteViewExpr(j.OnExpr, subOpts); err != nil {
				return nil, err
			}
			ejs[i] = &jc
		}
		cp.ExtraJoins = ejs
	}
	return &cp, nil
}

func resolveExtraSourceColumn(col string, opts viewExprRewriteOpts) (Expr, error) {
	var matched []string
	var unknownQuals []string
	allKnown := true
	for _, src := range opts.extraSources {
		if src.known {
			if src.cols[col] {
				matched = append(matched, src.qual)
			}
		} else {
			allKnown = false
			if src.qual != "" {
				unknownQuals = append(unknownQuals, src.qual)
			}
		}
	}
	if len(matched) == 1 && matched[0] != "" {
		return &IdentExpr{Parts: []string{matched[0], col}}, nil
	}
	if len(matched) > 1 {
		return nil, fmt.Errorf("%w: column reference %q is ambiguous", ErrSyntax, col)
	}
	if len(matched) == 0 && !allKnown && len(unknownQuals) == 1 && len(opts.extraSources) == 1 {
		return &IdentExpr{Parts: []string{unknownQuals[0], col}}, nil
	}
	return nil, viewDMLError(opts.op, opts.viewName, fmt.Sprintf("column %q is not exposed by view", col))
}

func rewriteViewIdent(id *IdentExpr, opts viewExprRewriteOpts) (Expr, error) {
	if len(id.Parts) == 0 {
		return &IdentExpr{}, nil
	}
	if opts.stripFrom != nil {
		if len(id.Parts) == 2 && sourceMatchesStarQualifier(id.Parts[0], opts.stripFrom.Alias, opts.stripFrom.Name) {
			return &IdentExpr{Parts: []string{id.Parts[1]}}, nil
		}
		if len(id.Parts) == 3 && strings.EqualFold(id.Parts[0], "public") && sourceMatchesStarQualifier(id.Parts[1], opts.stripFrom.Alias, opts.stripFrom.Name) {
			return &IdentExpr{Parts: []string{id.Parts[2]}}, nil
		}
		return &IdentExpr{Parts: append([]string(nil), id.Parts...)}, nil
	}
	if opts.qualifyBase != "" {
		if len(id.Parts) == 1 {
			return &IdentExpr{Parts: []string{opts.qualifyBase, id.Parts[0]}}, nil
		}
		return &IdentExpr{Parts: append([]string(nil), id.Parts...)}, nil
	}
	if len(id.Parts) == 1 {
		col := id.Parts[0]
		if opts.inSubquery {
			if opts.innerCols == nil || opts.innerCols[col] {
				return &IdentExpr{Parts: []string{col}}, nil
			}
			if baseCol, ok := opts.mapColumn(col); ok {
				qual := opts.rewrittenAlias
				if qual == "" && opts.spec != nil {
					qual = opts.spec.baseTable
				}
				if qual != "" {
					return &IdentExpr{Parts: []string{qual, baseCol}}, nil
				}
				return &IdentExpr{Parts: []string{baseCol}}, nil
			}
			if opts.hasExtraSources {
				return resolveExtraSourceColumn(col, opts)
			}
			return &IdentExpr{Parts: []string{col}}, nil
		}
		baseCol, ok := opts.mapColumn(col)
		if !ok {
			if opts.hasExtraSources {
				return resolveExtraSourceColumn(col, opts)
			}
			return nil, viewDMLError(opts.op, opts.viewName, fmt.Sprintf("column %q is not exposed by view", col))
		}
		if opts.hasExtraSources && opts.rewrittenAlias != "" {
			return &IdentExpr{Parts: []string{opts.rewrittenAlias, baseCol}}, nil
		}
		return &IdentExpr{Parts: []string{baseCol}}, nil
	}

	qualIdx, colIdx := 0, 1
	if len(id.Parts) == 3 && strings.EqualFold(id.Parts[0], "public") {
		qualIdx, colIdx = 1, 2
	} else if len(id.Parts) != 2 {
		return &IdentExpr{Parts: append([]string(nil), id.Parts...)}, nil
	}
	qual, col := id.Parts[qualIdx], id.Parts[colIdx]

	if opts.inSubquery && opts.innerAliases[qual] {
		return &IdentExpr{Parts: append([]string(nil), id.Parts...)}, nil
	}
	if opts.allowExcluded && strings.EqualFold(qual, "excluded") {
		baseCol, ok := opts.mapColumn(col)
		if !ok {
			return nil, viewDMLError(opts.op, opts.viewName, fmt.Sprintf("column %q is not exposed by view", col))
		}
		return &IdentExpr{Parts: []string{qual, baseCol}}, nil
	}
	if opts.matchesTargetQualifier(qual) {
		baseCol, ok := opts.mapColumn(col)
		if !ok {
			return nil, viewDMLError(opts.op, opts.viewName, fmt.Sprintf("column %q is not exposed by view", col))
		}
		if opts.rewrittenAlias != "" {
			return &IdentExpr{Parts: []string{opts.rewrittenAlias, baseCol}}, nil
		}
		if opts.inSubquery && opts.spec != nil {
			return &IdentExpr{Parts: []string{opts.spec.baseTable, baseCol}}, nil
		}
		return &IdentExpr{Parts: []string{baseCol}}, nil
	}
	return &IdentExpr{Parts: append([]string(nil), id.Parts...)}, nil
}

func expandViewStarReturning(spec *updatableViewSpec, rewrittenAlias string, hasExtraSources bool) []SelectItem {
	items := make([]SelectItem, len(spec.viewCols))
	for i, vc := range spec.viewCols {
		bc := spec.viewToBase[vc]
		parts := []string{bc}
		if rewrittenAlias != "" && hasExtraSources {
			parts = []string{rewrittenAlias, bc}
		}
		items[i] = SelectItem{Expr: &IdentExpr{Parts: parts}, Alias: vc}
	}
	return items
}

func rewriteViewReturning(
	mgr *collections.CollectionManager,
	items []SelectItem,
	spec *updatableViewSpec,
	origTable, origAlias, rewrittenAlias string,
	hasExtraSources bool,
	extraSources []extraSourceScope,
	op string,
) ([]SelectItem, error) {
	if len(items) == 0 {
		return nil, nil
	}
	exprOpts := viewExprRewriteOpts{
		mgr: mgr, spec: spec, origTable: origTable, origAlias: origAlias,
		rewrittenAlias: rewrittenAlias, hasExtraSources: hasExtraSources,
		extraSources: extraSources,
		op:           op, viewName: spec.viewName,
	}
	out := make([]SelectItem, 0, len(items))
	for _, item := range items {
		if item.Star {
			if item.Expr == nil {
				if spec.selectAll {
					out = append(out, SelectItem{Star: true})
				} else {
					out = append(out, expandViewStarReturning(spec, rewrittenAlias, hasExtraSources)...)
				}
				continue
			}
			if q, ok := starQualifier(item); ok && exprOpts.matchesTargetQualifier(q) {
				if !spec.selectAll {
					out = append(out, expandViewStarReturning(spec, rewrittenAlias, hasExtraSources)...)
				} else if rewrittenAlias != "" {
					out = append(out, SelectItem{Star: true, Expr: &IdentExpr{Parts: []string{rewrittenAlias}}})
				} else if hasExtraSources {
					out = append(out, SelectItem{Star: true, Expr: &IdentExpr{Parts: []string{spec.baseTable}}})
				} else {
					out = append(out, SelectItem{Star: true})
				}
				continue
			}
			out = append(out, item)
			continue
		}

		rwExpr, err := rewriteViewExpr(item.Expr, exprOpts)
		if err != nil {
			return nil, err
		}
		alias := item.Alias
		if alias == "" {
			if origID, ok := item.Expr.(*IdentExpr); ok && len(origID.Parts) > 0 {
				if rwID, ok := rwExpr.(*IdentExpr); ok && len(rwID.Parts) > 0 {
					if origCol := origID.Parts[len(origID.Parts)-1]; origCol != rwID.Parts[len(rwID.Parts)-1] {
						alias = origCol
					}
				}
			}
		}
		out = append(out, SelectItem{Expr: rwExpr, Alias: alias})
	}
	return out, nil
}

func rewriteViewWhereCombined(spec *updatableViewSpec, userWhere Expr, exprOpts viewExprRewriteOpts, hasExtra bool, rewrittenAlias, op string) (Expr, error) {
	rwUser, err := rewriteViewExpr(userWhere, exprOpts)
	if err != nil {
		return nil, err
	}
	viewWhere := spec.baseWhere
	if viewWhere != nil && hasExtra && rewrittenAlias != "" {
		viewWhere, err = rewriteViewExpr(viewWhere, viewExprRewriteOpts{qualifyBase: rewrittenAlias, op: op, viewName: spec.viewName})
		if err != nil {
			return nil, err
		}
	}
	return combinePredicatesAnd(viewWhere, rwUser), nil
}

// rewriteInsertForView rewrites INSERT INTO <view> onto the underlying base table.
func rewriteInsertForView(ctx context.Context, mgr *collections.CollectionManager, stmt *InsertStmt) (*InsertStmt, error) {
	if stmt == nil {
		return nil, nil
	}
	spec, isView, err := resolveUpdatableView(ctx, mgr, stmt.Table, "INSERT")
	if err != nil || !isView {
		return stmt, err
	}

	cp := *stmt
	cp.Table = spec.baseTable

	srcCols := stmt.Columns
	if len(srcCols) == 0 && !spec.selectAll {
		srcCols = spec.viewCols
	}
	if len(srcCols) > 0 {
		mapped := make([]string, len(srcCols))
		seenBase := make(map[string]bool, len(srcCols))
		for i, col := range srcCols {
			bc := col
			if !spec.selectAll {
				var ok bool
				bc, ok = spec.viewToBase[col]
				if !ok {
					return nil, viewDMLError("INSERT", spec.viewName, fmt.Sprintf("column %q is not exposed by view", col))
				}
			}
			if seenBase[bc] {
				return nil, viewDMLError("INSERT", spec.viewName, fmt.Sprintf("multiple assignments to base column %q", bc))
			}
			seenBase[bc] = true
			mapped[i] = bc
		}
		cp.Columns = mapped
	}

	if stmt.OnConflict != nil {
		oc := *stmt.OnConflict
		ocOpts := viewExprRewriteOpts{mgr: mgr, spec: spec, origTable: stmt.Table, allowExcluded: true, op: "INSERT", viewName: spec.viewName}
		if len(oc.TargetColumns) > 0 {
			tc := make([]string, len(oc.TargetColumns))
			for i, col := range oc.TargetColumns {
				bc, ok := ocOpts.mapColumn(col)
				if !ok {
					return nil, viewDMLError("INSERT", spec.viewName, fmt.Sprintf("ON CONFLICT column %q is not exposed by view", col))
				}
				tc[i] = bc
			}
			oc.TargetColumns = tc
		}
		if oc.TargetWhere, err = rewriteViewExpr(oc.TargetWhere, ocOpts); err != nil {
			return nil, err
		}
		if len(oc.Assignments) > 0 {
			asgns := make([]Assignment, len(oc.Assignments))
			for i, a := range oc.Assignments {
				bc, ok := ocOpts.mapColumn(a.Column)
				if !ok {
					return nil, viewDMLError("INSERT", spec.viewName, fmt.Sprintf("ON CONFLICT SET column %q is not exposed by view", a.Column))
				}
				val, err := rewriteViewExpr(a.Value, ocOpts)
				if err != nil {
					return nil, err
				}
				asgns[i] = Assignment{Column: bc, Value: val}
			}
			oc.Assignments = asgns
		}
		if oc.Where, err = rewriteViewExpr(oc.Where, ocOpts); err != nil {
			return nil, err
		}
		cp.OnConflict = &oc
	}

	if cp.Returning, err = rewriteViewReturning(mgr, stmt.Returning, spec, stmt.Table, "", "", false, nil, "INSERT"); err != nil {
		return nil, err
	}
	return &cp, nil
}

// rewriteUpdateForView rewrites UPDATE <view> onto the underlying base table.
func rewriteUpdateForView(ctx context.Context, mgr *collections.CollectionManager, stmt *UpdateStmt) (*UpdateStmt, error) {
	if stmt == nil {
		return nil, nil
	}
	spec, isView, err := resolveUpdatableView(ctx, mgr, stmt.Table, "UPDATE")
	if err != nil || !isView {
		return stmt, err
	}

	hasExtra := stmt.From != nil
	rewrittenAlias := stmt.Alias
	if (hasExtra || exprContainsSubquery(stmt.Where)) && rewrittenAlias == "" {
		rewrittenAlias = stmt.Table
	}
	extraSources := collectDMLExtraSources(mgr, stmt.From, stmt.FromJoins)
	exprOpts := viewExprRewriteOpts{
		mgr: mgr, spec: spec, origTable: stmt.Table, origAlias: stmt.Alias,
		rewrittenAlias: rewrittenAlias, hasExtraSources: hasExtra,
		extraSources: extraSources,
		op:           "UPDATE", viewName: spec.viewName,
	}

	cp := *stmt
	cp.Table = spec.baseTable
	cp.Alias = rewrittenAlias

	asgns := make([]Assignment, len(stmt.Assignments))
	seenBase := make(map[string]bool, len(stmt.Assignments))
	for i, a := range stmt.Assignments {
		bc, ok := exprOpts.mapColumn(a.Column)
		if !ok {
			return nil, viewDMLError("UPDATE", spec.viewName, fmt.Sprintf("column %q is not exposed by view", a.Column))
		}
		if seenBase[bc] {
			return nil, viewDMLError("UPDATE", spec.viewName, fmt.Sprintf("multiple assignments to base column %q", bc))
		}
		seenBase[bc] = true
		val, err := rewriteViewExpr(a.Value, exprOpts)
		if err != nil {
			return nil, err
		}
		asgns[i] = Assignment{Column: bc, Value: val}
	}
	cp.Assignments = asgns

	if cp.Where, err = rewriteViewWhereCombined(spec, stmt.Where, exprOpts, hasExtra, rewrittenAlias, "UPDATE"); err != nil {
		return nil, err
	}
	if cp.Returning, err = rewriteViewReturning(mgr, stmt.Returning, spec, stmt.Table, stmt.Alias, rewrittenAlias, hasExtra, extraSources, "UPDATE"); err != nil {
		return nil, err
	}
	return &cp, nil
}

// rewriteDeleteForView rewrites DELETE FROM <view> onto the underlying base table.
func rewriteDeleteForView(ctx context.Context, mgr *collections.CollectionManager, stmt *DeleteStmt) (*DeleteStmt, error) {
	if stmt == nil {
		return nil, nil
	}
	spec, isView, err := resolveUpdatableView(ctx, mgr, stmt.Table, "DELETE")
	if err != nil || !isView {
		return stmt, err
	}

	hasExtra := stmt.Using != nil
	rewrittenAlias := stmt.Alias
	if (hasExtra || exprContainsSubquery(stmt.Where)) && rewrittenAlias == "" {
		rewrittenAlias = stmt.Table
	}
	extraSources := collectDMLExtraSources(mgr, stmt.Using, stmt.UsingJoins)
	exprOpts := viewExprRewriteOpts{
		mgr: mgr, spec: spec, origTable: stmt.Table, origAlias: stmt.Alias,
		rewrittenAlias: rewrittenAlias, hasExtraSources: hasExtra,
		extraSources: extraSources,
		op:           "DELETE", viewName: spec.viewName,
	}

	cp := *stmt
	cp.Table = spec.baseTable
	cp.Alias = rewrittenAlias

	if cp.Where, err = rewriteViewWhereCombined(spec, stmt.Where, exprOpts, hasExtra, rewrittenAlias, "DELETE"); err != nil {
		return nil, err
	}
	if cp.Returning, err = rewriteViewReturning(mgr, stmt.Returning, spec, stmt.Table, stmt.Alias, rewrittenAlias, hasExtra, extraSources, "DELETE"); err != nil {
		return nil, err
	}
	return &cp, nil
}
