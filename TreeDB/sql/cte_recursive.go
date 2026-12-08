package sql

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/snissn/gomap/TreeDB/query"
)

// maxRecursiveCTEIterations defensively caps WITH RECURSIVE fixpoint
// iterations. The per-query memory budget normally stops runaway recursion
// first (every iteration that continues produces at least one charged row);
// this cap only guards against pathological budgets.
const maxRecursiveCTEIterations = 1 << 20

// recursiveCTEPlan is attached to the non-recursive (anchor) term of a
// WITH RECURSIVE CTE body "anchor UNION [ALL] term". Static schema analysis
// keeps seeing the anchor (which defines the output columns, as in
// PostgreSQL), while evalSelect detects the plan and runs the fixpoint.
type recursiveCTEPlan struct {
	name     string
	columns  []string
	term     *SelectStmt
	unionAll bool
	selfRef  bool // term references name (otherwise a plain one-shot UNION)
}

// recursiveRefScan counts references to a CTE name inside a SELECT tree.
type recursiveRefScan struct {
	name      string
	direct    int  // references in the root SELECT's own FROM/JOIN list
	nested    int  // references inside subqueries / nested WITH bodies
	outerJoin bool // root SELECT uses LEFT/RIGHT/FULL joins
	seen      map[uintptr]bool
}

func scanRecursiveRefs(sel *SelectStmt, name string) *recursiveRefScan {
	s := &recursiveRefScan{name: name, seen: make(map[uintptr]bool)}
	s.scanSelect(sel, 0)
	return s
}

func (s *recursiveRefScan) total() int { return s.direct + s.nested }

func (s *recursiveRefScan) ref(depth int) {
	if depth == 0 {
		s.direct++
	} else {
		s.nested++
	}
}

func (s *recursiveRefScan) scanSelect(sel *SelectStmt, depth int) {
	if sel == nil {
		return
	}
	ptr := reflect.ValueOf(sel).Pointer()
	if s.seen[ptr] {
		return
	}
	s.seen[ptr] = true
	if sel.From.Subquery == nil && sel.From.TableFunc == nil && strings.EqualFold(sel.From.Name, s.name) {
		s.ref(depth)
	}
	joins := sel.ExtraJoins
	if sel.Join != nil {
		joins = append([]*JoinClause{sel.Join}, joins...)
	}
	for _, j := range joins {
		if j == nil {
			continue
		}
		if depth == 0 && (j.Kind == query.JoinLeft || j.IsRight || j.IsFull) {
			s.outerJoin = true
		}
		if j.Subquery == nil && j.TableFunc == nil && strings.EqualFold(j.Table, s.name) {
			s.ref(depth)
		}
	}
	if sel.recursive != nil {
		s.scanSelect(sel.recursive.term, depth+1)
	}
	s.walk(reflect.ValueOf(sel).Elem(), depth)
}

var selectStmtPtrType = reflect.TypeOf((*SelectStmt)(nil))

// walk visits every exported AST field looking for nested SELECTs
// (expression subqueries, derived tables, nested WITH bodies, ...).
func (s *recursiveRefScan) walk(v reflect.Value, depth int) {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		if v.Type() == selectStmtPtrType {
			s.scanSelect(v.Interface().(*SelectStmt), depth+1)
			return
		}
		if s.seen[v.Pointer()] {
			return
		}
		s.seen[v.Pointer()] = true
		s.walk(v.Elem(), depth)
	case reflect.Interface:
		if !v.IsNil() {
			s.walk(v.Elem(), depth)
		}
	case reflect.Struct:
		t := v.Type()
		for i := 0; i < v.NumField(); i++ {
			if t.Field(i).IsExported() {
				s.walk(v.Field(i), depth)
			}
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return
		}
		for i := 0; i < v.Len(); i++ {
			s.walk(v.Index(i), depth)
		}
	case reflect.Map:
		iter := v.MapRange()
		for iter.Next() {
			s.walk(iter.Value(), depth)
		}
	}
}

// parseRecursiveCTETerm parses one UNION operand of a WITH RECURSIVE body.
func (p *parser) parseRecursiveCTETerm() (*SelectStmt, error) {
	if p.cur.Kind == TokValues {
		return p.parseValuesSource()
	}
	return p.parseSubquerySelect()
}

func (p *parser) atSetOperation() bool {
	return p.isIdentWord("UNION") || p.isIdentWord("INTERSECT") || p.isIdentWord("EXCEPT")
}

// parseRecursiveCTEBody parses the parenthesized body of a CTE declared under
// WITH RECURSIVE: either a plain query, or "anchor UNION [ALL|DISTINCT] term".
func (p *parser) parseRecursiveCTEBody(cte *CTEDef) (*SelectStmt, error) {
	anchor, err := p.parseRecursiveCTETerm()
	if err != nil {
		return nil, err
	}
	if p.isIdentWord("INTERSECT") || p.isIdentWord("EXCEPT") {
		return nil, fmt.Errorf("%w: INTERSECT/EXCEPT in WITH RECURSIVE query %q", ErrUnsupportedSQL, cte.Name)
	}
	if !p.isIdentWord("UNION") {
		if scanRecursiveRefs(anchor, cte.Name).total() > 0 {
			return nil, fmt.Errorf("%w: recursive query %q does not have the form non-recursive-term UNION [ALL] recursive-term", ErrSyntax, cte.Name)
		}
		return anchor, nil
	}
	p.advance()
	unionAll := false
	if p.isIdentWord("ALL") {
		unionAll = true
		p.advance()
	} else if p.cur.Kind == TokDistinct {
		p.advance()
	}
	term, err := p.parseRecursiveCTETerm()
	if err != nil {
		return nil, err
	}
	if p.atSetOperation() {
		return nil, fmt.Errorf("%w: multiple set operations in WITH RECURSIVE query %q", ErrUnsupportedSQL, cte.Name)
	}
	if scanRecursiveRefs(anchor, cte.Name).total() > 0 {
		return nil, fmt.Errorf("%w: recursive reference to query %q must not appear within its non-recursive term", ErrSyntax, cte.Name)
	}
	if anchor.Values == nil && (len(anchor.OrderBy) > 0 || anchor.Limit != nil || anchor.Offset != nil || anchor.Locking != nil) {
		return nil, fmt.Errorf("%w: ORDER BY/LIMIT/OFFSET/FOR UPDATE on the non-recursive term of %q", ErrUnsupportedSQL, cte.Name)
	}
	refs := scanRecursiveRefs(term, cte.Name)
	plan := &recursiveCTEPlan{name: cte.Name, columns: cte.Columns, term: term, unionAll: unionAll, selfRef: refs.total() > 0}
	if !plan.selfRef && (len(term.OrderBy) > 0 || term.Limit != nil || term.Offset != nil || term.Locking != nil) {
		return nil, fmt.Errorf("%w: ORDER BY/LIMIT/OFFSET/FOR UPDATE on UNION in WITH RECURSIVE query %q", ErrUnsupportedSQL, cte.Name)
	}
	if plan.selfRef {
		if err := validateRecursiveTerm(term, refs, cte.Name); err != nil {
			return nil, err
		}
	}
	// Shallow-copy the anchor so the plan never aliases a shared statement.
	a := *anchor
	a.recursive = plan
	return &a, nil
}

func validateRecursiveTerm(term *SelectStmt, refs *recursiveRefScan, name string) error {
	switch {
	case refs.nested > 0:
		return fmt.Errorf("%w: recursive reference to query %q must not appear within a subquery", ErrUnsupportedSQL, name)
	case refs.direct > 1:
		return fmt.Errorf("%w: recursive reference to query %q must not appear more than once", ErrSyntax, name)
	case refs.outerJoin:
		return fmt.Errorf("%w: recursive reference to query %q combined with an outer join", ErrUnsupportedSQL, name)
	case len(term.OrderBy) > 0:
		return fmt.Errorf("%w: ORDER BY in a recursive query is not implemented", ErrUnsupportedSQL)
	case term.Offset != nil:
		return fmt.Errorf("%w: OFFSET in a recursive query is not implemented", ErrUnsupportedSQL)
	case term.Limit != nil:
		return fmt.Errorf("%w: LIMIT in a recursive query is not implemented", ErrUnsupportedSQL)
	case term.Locking != nil:
		return fmt.Errorf("%w: FOR UPDATE/SHARE in a recursive query is not implemented", ErrUnsupportedSQL)
	case len(term.GroupBy) > 0 || term.Having != nil:
		return fmt.Errorf("%w: GROUP BY/HAVING in a recursive query's recursive term", ErrUnsupportedSQL)
	case term.Values != nil:
		return fmt.Errorf("%w: VALUES recursive term in query %q", ErrUnsupportedSQL, name)
	}
	for _, item := range term.Select {
		if item.Expr != nil && containsNonWindowAggregate(item.Expr) {
			return fmt.Errorf("%w: aggregate functions are not allowed in a recursive query's recursive term", ErrUnsupportedSQL)
		}
		if _, isWin := item.Expr.(*WindowExpr); isWin {
			return fmt.Errorf("%w: window functions in a recursive query's recursive term", ErrUnsupportedSQL)
		}
	}
	return nil
}

// evalRecursiveCTE evaluates "anchor UNION [ALL] term" with standard
// working-table semantics: each iteration evaluates term with the CTE name
// bound to the rows produced by the previous iteration, until no new rows
// appear. UNION (without ALL) discards rows already produced.
func (ec *extendedExecCtx) evalRecursiveCTE(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	plan := stmt.recursive
	if len(stmt.With) > 0 {
		prevCTEs := make(map[string]*memTable, len(ec.ctes))
		for k, v := range ec.ctes {
			prevCTEs[k] = v
		}
		defer func() { ec.ctes = prevCTEs }()
		for _, cte := range stmt.With {
			mat, err := ec.evalSelect(cte.Query, outer)
			if err != nil {
				return nil, err
			}
			if len(cte.Columns) > 0 {
				if len(cte.Columns) != len(mat.columns) {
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
	}
	anchorStmt := *stmt
	anchorStmt.recursive = nil
	anchorStmt.With = nil
	anchor, err := ec.evalSelect(&anchorStmt, outer)
	if err != nil {
		return nil, err
	}
	cols := plan.columns
	if len(cols) > 0 {
		if len(cols) != len(anchor.columns) {
			return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, plan.name, len(cols), len(anchor.columns))
		}
	} else {
		cols = normalizeDerivedMemTable(anchor, &anchorStmt).columns
	}

	var seen map[uint64][][]query.Value
	if !plan.unionAll {
		seen = make(map[uint64][][]query.Value)
	}
	accept := func(tbl *memTable) ([][]query.Value, error) {
		if len(tbl.columns) != len(cols) {
			return nil, fmt.Errorf("%w: each UNION query must have the same number of columns", ErrSyntax)
		}
		var out [][]query.Value
		for _, row := range tbl.rows {
			if seen != nil {
				h := query.HashValueTuple(row)
				dup := false
				for _, existing := range seen[h] {
					if valueTuplesEqual(existing, row) {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
				seen[h] = append(seen[h], row)
			}
			if err := ec.budget.addValues(row); err != nil {
				return nil, err
			}
			out = append(out, row)
		}
		return out, nil
	}

	result := newMemTable(cols)
	if len(anchor.asPGArrayCols) > 0 {
		result.asPGArrayCols = append([]bool(nil), anchor.asPGArrayCols...)
	}
	work, err := accept(anchor)
	if err != nil {
		return nil, err
	}
	result.rows = append(result.rows, work...)

	if !plan.selfRef {
		next, err := ec.evalSelect(plan.term, outer)
		if err != nil {
			return nil, err
		}
		rows, err := accept(next)
		if err != nil {
			return nil, err
		}
		result.rows = append(result.rows, rows...)
		for i, isArr := range next.asPGArrayCols {
			if isArr {
				markAsPGArrayCol(&result.asPGArrayCols, i)
			}
		}
		return result, nil
	}

	if ec.ctes == nil {
		ec.ctes = make(map[string]*memTable, 1)
	}
	prev, hadPrev := ec.ctes[plan.name]
	defer func() {
		if hadPrev {
			ec.ctes[plan.name] = prev
		} else {
			delete(ec.ctes, plan.name)
		}
	}()
	for iter := 1; len(work) > 0; iter++ {
		if iter > maxRecursiveCTEIterations {
			return nil, fmt.Errorf("%w: WITH RECURSIVE query %q exceeded %d iterations", query.ErrMemoryLimitExceeded, plan.name, maxRecursiveCTEIterations)
		}
		wt := newMemTable(cols)
		wt.asPGArrayCols = anchor.asPGArrayCols
		wt.rows = work
		ec.ctes[plan.name] = wt
		next, err := ec.evalSelect(plan.term, outer)
		if err != nil {
			return nil, err
		}
		if work, err = accept(next); err != nil {
			return nil, err
		}
		result.rows = append(result.rows, work...)
	}
	return result, nil
}
