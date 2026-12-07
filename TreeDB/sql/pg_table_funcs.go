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
		cols = []string{tableFuncOutputColName(tf, alias, colAliases)}
		if tf.WithOrdinality {
			cols = append(cols, "ordinality")
		}
		if len(colAliases) > len(cols) {
			return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(colAliases))
		}
		if len(colAliases) > 1 {
			cols[1] = colAliases[1]
		}
		switch a := args[0]; {
		case a.IsNullOrMissing():
		case a.Kind == query.KindArray:
			rows = make([][]query.Value, len(a.Elems))
			for i, e := range a.Elems {
				row := []query.Value{e}
				if tf.WithOrdinality {
					row = append(row, query.Int64Value(int64(i+1)))
				}
				rows[i] = row
			}
		default:
			return nil, fmt.Errorf("%w: unnest requires an array argument, got %s", ErrSyntax, a.Kind)
		}
	case "PG_INPUT_ERROR_INFO":
		cols = []string{"message", "detail", "hint", "sql_error_code"}
		if len(colAliases) > len(cols) {
			return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, len(cols), len(colAliases))
		}
		copy(cols, colAliases)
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
		rows = [][]query.Value{row}
	}
	for _, r := range rows {
		if ec.budget != nil {
			if err := ec.budget.addValues(r); err != nil {
				return nil, err
			}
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

// leftAliasesFor lists the FROM aliases/names visible to join j from the
// sources to its left.
func leftAliasesFor(stmt *SelectStmt, primaryAlias string, j *JoinClause) []string {
	out := []string{primaryAlias, stmt.From.Name}
	for _, prev := range append([]*JoinClause{stmt.Join}, stmt.ExtraJoins...) {
		if prev == nil || prev == j {
			break
		}
		out = append(out, prev.Alias, prev.Table)
	}
	return out
}

// lateralCheckUncorrelated fails closed (ErrUnsupportedSQL) when a LATERAL
// subquery references a qualified column of a source to its left. Only
// non-correlated LATERAL derived tables are supported.
func lateralCheckUncorrelated(sub *SelectStmt, left []string) error {
	own := map[string]bool{sub.From.Alias: true, sub.From.Name: true}
	for _, j := range append([]*JoinClause{sub.Join}, sub.ExtraJoins...) {
		if j != nil {
			own[j.Alias], own[j.Table] = true, true
		}
	}
	exprs := []Expr{sub.Where, sub.Having}
	exprs = append(exprs, sub.GroupBy...)
	for _, it := range sub.Select {
		exprs = append(exprs, it.Expr)
	}
	for _, ob := range sub.OrderBy {
		exprs = append(exprs, ob.Expr)
	}
	var c selectCompiler
	for _, l := range left {
		if l == "" || own[l] {
			continue
		}
		for _, e := range exprs {
			if c.exprReferencesAlias(e, l) {
				return fmt.Errorf("%w: correlated LATERAL subquery referencing %q is not supported", ErrUnsupportedSQL, l)
			}
		}
	}
	return nil
}
