package sql

import (
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/query"
)

// evalPGTableFunc evaluates the PostgreSQL table functions unnest(array) and
// pg_input_error_info(str, type). Arguments must be column-free expressions.
func (ec *extendedExecCtx) evalPGTableFunc(tf *TableFunc, alias string, colAliases []string, outer *outerScope) (*memTable, error) {
	emptyTbl := newMemTable(nil)
	emptyTbl.databaseName = DatabaseNameFromContext(ec.ctx)
	emptyTbl.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	name := strings.ToLower(tf.Name)
	args := make([]query.Value, len(tf.Args))
	for i, argExpr := range tf.Args {
		resolved, err := ec.resolveSubqueriesInExpr(argExpr, outer, emptyTbl)
		if err != nil {
			return nil, err
		}
		if exprHasIdent(resolved) {
			return nil, fmt.Errorf("%w: %s arguments cannot reference columns (correlated lateral table functions are not supported)", ErrUnsupportedSQL, name)
		}
		ce, err := compileMemExpr(resolved, emptyTbl, ec.params)
		if err != nil {
			return nil, err
		}
		if args[i], err = ce.eval(nil); err != nil {
			return nil, err
		}
	}

	var cols []string
	var rows [][]query.Value
	switch tf.Name {
	case "UNNEST":
		cols = tableFuncColumnNames(tf, alias, colAliases)
		if len(colAliases) > len(cols) {
			return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(colAliases))
		}
		switch a := args[0]; {
		case a.IsNullOrMissing():
		case a.Kind == query.KindArray:
			var err error
			rows, err = appendUnnestRows(rows, a.Elems, tf.WithOrdinality, ec.budget)
			if err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("%w: unnest requires an array argument, got %s", ErrSyntax, a.Kind)
		}
	case "PG_INPUT_ERROR_INFO":
		cols = tableFuncColumnNames(tf, alias, colAliases)
		if len(colAliases) > len(cols) {
			return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(colAliases))
		}
		row := []query.Value{query.NullValue(), query.NullValue(), query.NullValue(), query.NullValue()}
		if !args[0].IsNullOrMissing() && !args[1].IsNullOrMissing() {
			var strs [2]string
			for i := range strs {
				if k := args[i].Kind; k != query.KindString && k != query.KindBytes {
					return nil, fmt.Errorf("%w: pg_input_error_info argument %d must be text, got %s", ErrSyntax, i+1, k)
				}
				strs[i] = string(args[i].Bytes)
			}
			valid, msg, detail, code, err := query.PgInputErrorInfo(strs[0], strs[1])
			if err != nil {
				return nil, err
			}
			if !valid {
				row[0] = query.StringValue(msg)
				if detail != "" {
					row[1] = query.StringValue(detail)
				}
				row[3] = query.StringValue(code)
			}
		}
		if ec.budget != nil {
			if err := ec.budget.addValues(row); err != nil {
				return nil, err
			}
		}
		rows = [][]query.Value{row}
	case "JSONB_PATH_QUERY", "JSONB_PATH_QUERY_TZ":
		cols = tableFuncColumnNames(tf, alias, colAliases)
		if len(colAliases) > len(cols) {
			return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(colAliases))
		}
		vals, err := query.EvalJSONPathQueryRows(args, nil)
		if err != nil {
			return nil, err
		}
		for _, v := range vals {
			row := []query.Value{v}
			if ec.budget != nil {
				if err := ec.budget.addValues(row); err != nil {
					return nil, err
				}
			}
			rows = append(rows, row)
		}
	default:
		var err error
		cols, rows, err = ec.evalPGTableFuncW6(tf, alias, colAliases, args)
		if err != nil {
			return nil, err
		}
	}
	tbl := newMemTable(cols)
	tbl.databaseName = emptyTbl.databaseName
	tbl.sessionLookup = emptyTbl.sessionLookup
	tbl.rows = rows
	if alias == "" {
		alias = name
	}
	return tbl.cloneWithAlias(alias, ""), nil
}

// lateralLeftScope builds the outerScope visible to a LATERAL item attached
// by join j: the enclosing outer scope plus every FROM source to its left.
func (ec *extendedExecCtx) lateralLeftScope(stmt *SelectStmt, j *JoinClause, outer *outerScope, leftCols []string) *outerScope {
	left := &outerScope{aliases: map[string]bool{}, columns: map[string]bool{}}
	if outer != nil {
		for k := range outer.aliases {
			left.aliases[k] = true
		}
		for k := range outer.columns {
			left.columns[k] = true
		}
	}
	for _, c := range leftCols {
		left.columns[c] = true
	}
	refs := []TableRef{stmt.From}
	for _, prev := range append([]*JoinClause{stmt.Join}, stmt.ExtraJoins...) {
		if prev == nil || prev == j {
			break
		}
		refs = append(refs, TableRef{Name: prev.Table, Subquery: prev.Subquery, TableFunc: prev.TableFunc, Alias: prev.Alias, ColumnAliases: prev.ColumnAliases})
	}
	for _, r := range refs {
		alias := r.Alias
		if alias == "" && r.TableFunc != nil {
			alias = strings.ToLower(r.TableFunc.Name)
		}
		registerScopeSourceAlias(left.aliases, r.Name, alias)
		if cols, ok := collectTableRefColumns(r, ec.mgr, ec.ctes); ok {
			for k := range cols {
				left.columns[k] = true
			}
		}
	}
	return left
}

// lateralCheckJoin fails closed (ErrUnsupportedSQL) when the LATERAL item of
// join j references any source to its left. Only non-correlated LATERAL is
// supported.
func (ec *extendedExecCtx) lateralCheckJoin(stmt *SelectStmt, j *JoinClause, outer *outerScope, leftCols []string) error {
	left := ec.lateralLeftScope(stmt, j, outer, leftCols)
	correlated := false
	switch {
	case j.Subquery != nil:
		sub := j.Subquery
		a, c, err := ec.resolveInnerScope(sub, left, ec.ctes)
		if err != nil {
			return err
		}
		correlated = selectRefsOuter(sub, left, a, c, ec.mgr, ec.ctes) ||
			exprRefsOuter(sub.Limit, left, a, c, ec.mgr, ec.ctes) ||
			exprRefsOuter(sub.Offset, left, a, c, ec.mgr, ec.ctes)
	case j.TableFunc != nil:
		for _, arg := range j.TableFunc.Args {
			if exprRefsOuter(arg, left, map[string]bool{}, map[string]bool{}, ec.mgr, ec.ctes) {
				correlated = true
			}
		}
	}
	if correlated {
		return fmt.Errorf("%w: correlated LATERAL references to FROM items on its left are not supported", ErrUnsupportedSQL)
	}
	return nil
}

// tableFuncColumnNames returns the output column names of a table function.
func tableFuncColumnNames(tf *TableFunc, alias string, colAliases []string) []string {
	switch tf.Name {
	case "JSON_TABLE":
		return jsonTableColumnNames(tf, colAliases)
	case "PG_INPUT_ERROR_INFO":
		cols := []string{"message", "detail", "hint", "sql_error_code"}
		for i, a := range colAliases {
			if i < len(cols) && a != "" {
				cols[i] = a
			}
		}
		return cols
	case "UNNEST":
		cols := []string{tableFuncOutputColName(tf, alias, colAliases)}
		if tf.WithOrdinality {
			cols = append(cols, "ordinality")
			if len(colAliases) > 1 && colAliases[1] != "" {
				cols[1] = colAliases[1]
			}
		}
		return cols
	default:
		if cols, ok := tableFuncW6ColumnNames(tf, alias, colAliases); ok {
			return cols
		}
	}
	return []string{tableFuncOutputColName(tf, alias, colAliases)}
}

// appendUnnestRows flattens nested arrays in row-major order into output rows,
// charging ec.budget incrementally before retaining each row so oversized
// arrays fail fast without pre-allocating the full flattened slice.
func appendUnnestRows(rows [][]query.Value, elems []query.Value, withOrd bool, budget *memBudget) ([][]query.Value, error) {
	for _, e := range elems {
		if e.Kind == query.KindArray {
			var err error
			rows, err = appendUnnestRows(rows, e.Elems, withOrd, budget)
			if err != nil {
				return nil, err
			}
			continue
		}
		var row []query.Value
		if withOrd {
			row = []query.Value{e, query.Int64Value(int64(len(rows) + 1))}
		} else {
			row = []query.Value{e}
		}
		if budget != nil {
			if err := budget.addValues(row); err != nil {
				return nil, err
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}
