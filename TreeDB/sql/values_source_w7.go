package sql

import (
	"fmt"

	"github.com/snissn/gomap/TreeDB/query"
)

type valuesSetOpKind uint8

const (
	valuesSetOpUnion valuesSetOpKind = iota + 1
	valuesSetOpUnionAll
)

type valuesSetOpBranch struct {
	kind valuesSetOpKind
	rhs  *SelectStmt
}

// valuesSetOp holds UNION / UNION ALL branches and trailing query modifiers
// attached to the leftmost SelectStmt of a set operation.
type valuesSetOp struct {
	branches []valuesSetOpBranch
	orderBy  []OrderByItem
	limit    Expr
	offset   Expr
	locking  *SelectLockingClause
}

// isPeekValuesQuery reports whether "(" at the cursor begins a parenthesized
// VALUES (...) query rather than a column list such as "(values)".
func (p *parser) isPeekValuesQuery() bool {
	saved := *p
	defer func() { *p = saved }()
	if p.cur.Kind != TokLParen {
		return false
	}
	p.advance()
	if p.cur.Kind != TokValues {
		return false
	}
	p.advance()
	return p.cur.Kind == TokLParen
}

// parseValuesListOnly parses VALUES (expr, ...), (...) without consuming
// trailing ORDER BY / LIMIT / OFFSET / UNION clauses.
func (p *parser) parseValuesListOnly() (*SelectStmt, error) {
	if _, err := p.expect(TokValues); err != nil {
		return nil, err
	}
	var rows [][]Expr
	for {
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		if p.cur.Kind == TokRParen {
			return nil, fmt.Errorf("%w: VALUES row cannot be empty", ErrSyntax)
		}
		var row []Expr
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			row = append(row, e)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		if len(rows) > 0 && len(row) != len(rows[0]) {
			return nil, fmt.Errorf("%w: VALUES lists must all be the same length (expected %d, got %d)", ErrSyntax, len(rows[0]), len(row))
		}
		rows = append(rows, row)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	return buildValuesSelectStmt(rows, p.maxParamIdx), nil
}

func buildValuesSelectStmt(rows [][]Expr, numParam int) *SelectStmt {
	items := make([]SelectItem, len(rows[0]))
	for i, e := range rows[0] {
		items[i] = SelectItem{Expr: e, Alias: fmt.Sprintf("column%d", i+1)}
	}
	return &SelectStmt{
		Select:      items,
		Values:      rows,
		HasExtended: true,
		NumParam:    numParam,
	}
}

// parseValuesStmt parses VALUES (...), (...) optionally followed by UNION [ALL]
// or trailing ORDER BY / LIMIT / OFFSET / FOR UPDATE clauses.
func (p *parser) parseValuesStmt() (*SelectStmt, error) {
	vals, err := p.parseValuesListOnly()
	if err != nil {
		return nil, err
	}
	if p.isIdentWord("UNION") {
		return p.parseSetOpTail(vals, false)
	}
	orderBy, err := p.parseOrderByClause()
	if err != nil {
		return nil, err
	}
	limit, offset, err := p.parseLimitOffsetClauses()
	if err != nil {
		return nil, err
	}
	locking, err := p.parseLockingClause()
	if err != nil {
		return nil, err
	}
	if len(orderBy) == 0 && limit == nil && offset == nil && locking == nil {
		return vals, nil
	}
	return &SelectStmt{
		Select:      []SelectItem{{Star: true}},
		From:        TableRef{Subquery: vals, Alias: "__values"},
		OrderBy:     orderBy,
		Limit:       limit,
		Offset:      offset,
		Locking:     locking,
		HasExtended: true,
		NumParam:    p.maxParamIdx,
	}, nil
}

// parseQueryWithSetOps parses a SELECT, WITH, TABLE, VALUES, or parenthesized
// query and any chained UNION [ALL|DISTINCT] branches.
func (p *parser) parseQueryWithSetOps() (*SelectStmt, error) {
	var sel *SelectStmt
	var err error
	leftParen := false
	switch {
	case p.cur.Kind == TokLParen:
		leftParen = true
		sel, err = p.parseParenthesizedSelect(0)
	case p.cur.Kind == TokWith:
		return p.parseWithSelect()
	case p.cur.Kind == TokValues:
		return p.parseValuesStmt()
	case p.isIdentWord("TABLE"):
		sel, err = p.parseTableShorthand()
	default:
		sel, err = p.parseSelect()
	}
	if err != nil {
		return nil, err
	}
	return p.parseSetOpTail(sel, leftParen)
}

func (p *parser) parseSetOpBranch() (*SelectStmt, bool, error) {
	switch {
	case p.cur.Kind == TokLParen:
		p.advance()
		inner, err := p.parseQueryWithSetOps()
		if err != nil {
			return nil, true, err
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, true, err
		}
		return inner, true, nil
	case p.cur.Kind == TokValues:
		vals, err := p.parseValuesListOnly()
		return vals, false, err
	case p.cur.Kind == TokSelect:
		sel, err := p.parseSelect()
		return sel, false, err
	case p.cur.Kind == TokWith:
		sel, err := p.parseWithSelect()
		return sel, false, err
	case p.isIdentWord("TABLE"):
		sel, err := p.parseTableShorthand()
		return sel, false, err
	default:
		return nil, false, fmt.Errorf("%w: expected SELECT or VALUES after UNION, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
}

// parseSetOpTail parses zero or more trailing UNION [ALL|DISTINCT] branches
// and any trailing ORDER BY / LIMIT / OFFSET / FOR UPDATE applied to the union.
func (p *parser) parseSetOpTail(left *SelectStmt, leftParenthesized bool) (*SelectStmt, error) {
	if !p.isIdentWord("UNION") {
		return left, nil
	}
	if !leftParenthesized && (len(left.OrderBy) > 0 || left.Limit != nil || left.Offset != nil || left.Locking != nil) {
		return nil, fmt.Errorf("%w: ORDER BY/LIMIT/OFFSET/FOR UPDATE on left side of UNION requires parentheses", ErrSyntax)
	}
	var branches []valuesSetOpBranch
	var orderBy []OrderByItem
	var limit, offset Expr
	var locking *SelectLockingClause
	hoistedTrailing := false

	for p.isIdentWord("UNION") {
		p.advance()
		kind := valuesSetOpUnion
		if p.isIdentWord("ALL") {
			kind = valuesSetOpUnionAll
			p.advance()
		} else if p.cur.Kind == TokDistinct {
			p.advance()
		}
		rhs, rhsParen, err := p.parseSetOpBranch()
		if err != nil {
			return nil, err
		}
		if !rhsParen && (len(rhs.OrderBy) > 0 || rhs.Limit != nil || rhs.Offset != nil || rhs.Locking != nil) {
			if p.isIdentWord("UNION") {
				return nil, fmt.Errorf("%w: ORDER BY/LIMIT/OFFSET/FOR UPDATE before UNION requires parentheses", ErrSyntax)
			}
			orderBy = rhs.OrderBy
			limit = rhs.Limit
			offset = rhs.Offset
			locking = rhs.Locking
			rhsCopy := *rhs
			rhsCopy.OrderBy = nil
			rhsCopy.Limit = nil
			rhsCopy.Offset = nil
			rhsCopy.Locking = nil
			rhs = &rhsCopy
			hoistedTrailing = true
		}
		branches = append(branches, valuesSetOpBranch{kind: kind, rhs: rhs})
	}

	if !hoistedTrailing {
		var err error
		orderBy, err = p.parseOrderByClause()
		if err != nil {
			return nil, err
		}
		limit, offset, err = p.parseLimitOffsetClauses()
		if err != nil {
			return nil, err
		}
		locking, err = p.parseLockingClause()
		if err != nil {
			return nil, err
		}
	}

	var root SelectStmt
	if left.setOp != nil || left.recursive != nil {
		lhsCopy := *left
		liftedWith := lhsCopy.With
		lhsCopy.With = nil
		root = SelectStmt{
			With:        liftedWith,
			Select:      []SelectItem{{Star: true}},
			From:        TableRef{Subquery: &lhsCopy, Alias: "__setop_lhs"},
			HasExtended: true,
		}
	} else {
		root = *left
		root.HasExtended = true
	}
	root.setOp = &valuesSetOp{
		branches: branches,
		orderBy:  orderBy,
		limit:    limit,
		offset:   offset,
		locking:  locking,
	}
	root.NumParam = p.maxParamIdx
	return &root, nil
}

// parseInsertValuesUnion converts an INSERT ... VALUES (...) followed by UNION
// into an INSERT ... SELECT set operation, enforcing uniform row lengths.
func (p *parser) parseInsertValuesUnion(rows [][]Expr) (*SelectStmt, error) {
	if len(rows) == 0 {
		return nil, fmt.Errorf("%w: VALUES requires at least one row", ErrSyntax)
	}
	for _, r := range rows[1:] {
		if len(r) != len(rows[0]) {
			return nil, fmt.Errorf("%w: VALUES lists must all be the same length (expected %d, got %d)", ErrSyntax, len(rows[0]), len(r))
		}
	}
	vals := buildValuesSelectStmt(rows, p.maxParamIdx)
	return p.parseSetOpTail(vals, false)
}

func (ec *extendedExecCtx) evalWithCTEsForValues(ctes []*CTEDef, outer *outerScope) (func(), error) {
	if len(ctes) == 0 {
		return func() {}, nil
	}
	prevCTEs := make(map[string]*memTable, len(ec.ctes))
	for k, v := range ec.ctes {
		prevCTEs[k] = v
	}
	restore := func() { ec.ctes = prevCTEs }
	for _, cte := range ctes {
		mat, err := ec.evalSelect(cte.Query, outer)
		if err != nil {
			restore()
			return nil, err
		}
		if len(cte.Columns) > 0 {
			if len(cte.Columns) != len(mat.columns) {
				restore()
				return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
			}
			renamed := newMemTable(cte.Columns)
			if len(mat.asPGArrayCols) > 0 {
				renamed.asPGArrayCols = append([]bool(nil), mat.asPGArrayCols...)
			}
			renamed.rows = mat.rows
			mat = renamed
		} else {
			mat = normalizeDerivedMemTable(mat, cte.Query)
		}
		ec.ctes[cte.Name] = mat
	}
	return restore, nil
}

// evalValuesSource evaluates a VALUES (...) SelectStmt, materializing any
// attached WITH CTEs first so scalar subqueries in VALUES can reference them.
func (ec *extendedExecCtx) evalValuesSource(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	restore, err := ec.evalWithCTEsForValues(stmt.With, outer)
	if err != nil {
		return nil, err
	}
	defer restore()
	return ec.evalValuesList(stmt, outer)
}

// evalValuesSetOp evaluates a UNION / UNION ALL query left-to-right and applies
// any trailing ORDER BY / LIMIT / OFFSET.
func (ec *extendedExecCtx) evalValuesSetOp(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	plan := stmt.setOp
	restore, err := ec.evalWithCTEsForValues(stmt.With, outer)
	if err != nil {
		return nil, err
	}
	defer restore()

	lhsStmt := *stmt
	lhsStmt.setOp = nil
	lhsStmt.With = nil
	lhsTbl, err := ec.evalSelect(&lhsStmt, outer)
	if err != nil {
		return nil, err
	}
	lhsTbl = normalizeDerivedMemTable(lhsTbl, &lhsStmt)

	res := newMemTable(lhsTbl.columns)
	res.databaseName = lhsTbl.databaseName
	if len(lhsTbl.asPGArrayCols) > 0 {
		res.asPGArrayCols = append([]bool(nil), lhsTbl.asPGArrayCols...)
	}

	rows := make([][]query.Value, 0, len(lhsTbl.rows))
	for _, row := range lhsTbl.rows {
		if err := ec.budget.addValues(row); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}

	for _, br := range plan.branches {
		rhsTbl, err := ec.evalSelect(br.rhs, outer)
		if err != nil {
			return nil, err
		}
		if len(rhsTbl.columns) != len(res.columns) {
			return nil, fmt.Errorf("%w: each UNION query must have the same number of columns (expected %d, got %d)", ErrSyntax, len(res.columns), len(rhsTbl.columns))
		}
		for i, isArr := range rhsTbl.asPGArrayCols {
			if isArr {
				if len(res.asPGArrayCols) < len(res.columns) {
					expanded := make([]bool, len(res.columns))
					copy(expanded, res.asPGArrayCols)
					res.asPGArrayCols = expanded
				}
				res.asPGArrayCols[i] = true
			}
		}
		if br.kind == valuesSetOpUnionAll {
			for _, row := range rhsTbl.rows {
				if err := ec.budget.addValues(row); err != nil {
					return nil, err
				}
				rows = append(rows, row)
			}
			continue
		}
		seen := make(map[uint64][][]query.Value, len(rows)+len(rhsTbl.rows))
		dedup := make([][]query.Value, 0, len(rows)+len(rhsTbl.rows))
		addUnique := func(r []query.Value, charge bool) error {
			h := query.HashValueTuple(r)
			for _, existing := range seen[h] {
				if valueTuplesEqual(existing, r) {
					return nil
				}
			}
			if charge {
				if err := ec.budget.addValues(r); err != nil {
					return err
				}
			}
			seen[h] = append(seen[h], r)
			dedup = append(dedup, r)
			return nil
		}
		for _, r := range rows {
			_ = addUnique(r, false)
		}
		for _, r := range rhsTbl.rows {
			if err := addUnique(r, true); err != nil {
				return nil, err
			}
		}
		rows = dedup
	}
	res.rows = rows

	if len(plan.orderBy) == 0 && plan.limit == nil && plan.offset == nil {
		return res, nil
	}

	const tmpCTEName = "__w7_setop_res"
	prevTmp, hadPrev := ec.ctes[tmpCTEName]
	ec.ctes[tmpCTEName] = res
	defer func() {
		if hadPrev {
			ec.ctes[tmpCTEName] = prevTmp
		} else {
			delete(ec.ctes, tmpCTEName)
		}
	}()
	return ec.evalSelect(&SelectStmt{
		Select:      []SelectItem{{Star: true}},
		From:        TableRef{Name: tmpCTEName},
		OrderBy:     plan.orderBy,
		Limit:       plan.limit,
		Offset:      plan.offset,
		Locking:     plan.locking,
		HasExtended: true,
	}, outer)
}

func expandValuesSetOpFuncs(snap *funcCatalogSnapshot, so *valuesSetOp) (*valuesSetOp, bool, error) {
	if so == nil {
		return nil, false, nil
	}
	changed := false
	cp := *so
	if out, ch, err := mapSliceCOW(so.branches, func(br valuesSetOpBranch) (valuesSetOpBranch, bool, error) {
		rhs, c, err := expandSelectStmtFuncs(snap, br.rhs)
		if err != nil || !c {
			return br, false, err
		}
		br.rhs = rhs
		return br, true, nil
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.branches, changed = out, true
	}
	if out, ch, err := mapSliceCOW(so.orderBy, func(o OrderByItem) (OrderByItem, bool, error) {
		ex, c, err := expandExprFuncs(snap, o.Expr, 0)
		if err != nil || !c {
			return o, false, err
		}
		o.Expr = ex
		return o, true, nil
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.orderBy, changed = out, true
	}
	if l, ch, err := expandExprFuncs(snap, so.limit, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.limit, changed = l, true
	}
	if o, ch, err := expandExprFuncs(snap, so.offset, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.offset, changed = o, true
	}
	if !changed {
		return so, false, nil
	}
	return &cp, true, nil
}
