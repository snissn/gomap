package sql_test

import (
	"fmt"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestPGKeywords_ExplicitASColLabel(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	boolCases := []struct {
		query   string
		wantCol string
		wantVal bool
	}{
		{`SELECT true AS true`, "true", true},
		{`SELECT false AS false`, "false", false},
		{`SELECT bool 't' AS true`, "true", true},
		{`SELECT bool 'f' AS false`, "false", false},
	}
	for _, tc := range boolCases {
		rows, err := db.Query(tc.query)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		cols, err := rows.Columns()
		if err != nil {
			_ = rows.Close()
			t.Fatalf("%s: Columns error: %v", tc.query, err)
		}
		if len(cols) != 1 || cols[0] != tc.wantCol {
			_ = rows.Close()
			t.Fatalf("%s: columns = %v, want [%q]", tc.query, cols, tc.wantCol)
		}
		if !rows.Next() {
			_ = rows.Close()
			t.Fatalf("%s: expected 1 row", tc.query)
		}
		var got bool
		if err := rows.Scan(&got); err != nil {
			_ = rows.Close()
			t.Fatalf("%s: Scan error: %v", tc.query, err)
		}
		_ = rows.Close()
		if got != tc.wantVal {
			t.Fatalf("%s: got %v, want %v", tc.query, got, tc.wantVal)
		}
	}

	// NULL AS null
	rows, err := db.Query(`SELECT NULL AS null`)
	if err != nil {
		t.Fatalf("SELECT NULL AS null: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		_ = rows.Close()
		t.Fatalf("SELECT NULL AS null Columns: %v", err)
	}
	if len(cols) != 1 || cols[0] != "null" {
		_ = rows.Close()
		t.Fatalf("SELECT NULL AS null columns = %v, want [null]", cols)
	}
	if !rows.Next() {
		_ = rows.Close()
		t.Fatalf("SELECT NULL AS null: expected 1 row")
	}
	var nullVal any
	if err := rows.Scan(&nullVal); err != nil {
		_ = rows.Close()
		t.Fatalf("SELECT NULL AS null Scan: %v", err)
	}
	_ = rows.Close()
	if nullVal != nil {
		t.Fatalf("SELECT NULL AS null: got %v, want nil", nullVal)
	}

	// Comprehensive PostgreSQL ColLabel keywords after explicit AS.
	labels := []string{
		"true", "false", "null", "value", "key", "type", "name", "data",
		"text", "int", "boolean", "date", "time", "timestamp",
		"default", "check", "primary", "order", "group", "select",
		"from", "where", "having", "limit", "offset", "join", "left", "right",
		"inner", "outer", "full", "cross", "on", "and", "or", "not", "is", "in",
		"between", "like", "ilike", "case", "when", "then", "else", "end", "cast",
		"table", "index", "view", "temp", "temporary", "format", "costs",
		"analyze", "explain", "insert", "into", "values", "update", "set",
		"delete", "with", "recursive", "over", "partition", "rows", "range",
		"exists", "create", "replace", "drop", "alter", "add", "column",
		"truncate", "show", "begin", "commit", "rollback", "by", "nulls",
		"first", "last", "asc", "desc", "distinct", "as", "unnest",
	}
	for _, label := range labels {
		q := fmt.Sprintf("SELECT 1 AS %s", label)
		stmt, err := tdbsql.ParseUncached(q)
		if err != nil {
			t.Fatalf("%s: ParseUncached error: %v", q, err)
		}
		sel, ok := stmt.(*tdbsql.SelectStmt)
		if !ok || len(sel.Select) != 1 {
			t.Fatalf("%s: unexpected AST %#v", q, stmt)
		}
		if sel.Select[0].Alias != label {
			t.Fatalf("%s: alias = %q, want %q", q, sel.Select[0].Alias, label)
		}

		r, err := db.Query(q)
		if err != nil {
			t.Fatalf("%s: db.Query error: %v", q, err)
		}
		c, err := r.Columns()
		if err != nil {
			_ = r.Close()
			t.Fatalf("%s: Columns error: %v", q, err)
		}
		if len(c) != 1 || c[0] != label {
			_ = r.Close()
			t.Fatalf("%s: columns = %v, want [%q]", q, c, label)
		}
		if !r.Next() {
			_ = r.Close()
			t.Fatalf("%s: expected 1 row", q)
		}
		var v int64
		if err := r.Scan(&v); err != nil {
			_ = r.Close()
			t.Fatalf("%s: Scan error: %v", q, err)
		}
		_ = r.Close()
		if v != 1 {
			t.Fatalf("%s: got %d, want 1", q, v)
		}
	}
}

func TestPGKeywords_UnreservedColumnsTablesAndAliases(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE t (key text, value int, type text, data text, temp text)`); err != nil {
		t.Fatalf("CREATE TABLE t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (key, value, type, data, temp) VALUES ('k1', 42, 'str', 'payload', 'tmp')`); err != nil {
		t.Fatalf("INSERT INTO t: %v", err)
	}

	var k, typ, data, tmp string
	var val int64
	if err := db.QueryRow(`SELECT key, value, type, data, temp FROM t`).Scan(&k, &val, &typ, &data, &tmp); err != nil {
		t.Fatalf("SELECT from t: %v", err)
	}
	if k != "k1" || val != 42 || typ != "str" || data != "payload" || tmp != "tmp" {
		t.Fatalf("got (%q, %d, %q, %q, %q), want (k1, 42, str, payload, tmp)", k, val, typ, data, tmp)
	}

	// Lexer keyword tokens that are unreserved in PostgreSQL as table & column names.
	if _, err := db.Exec(`CREATE TABLE view (
		first int,
		last int,
		nulls text,
		over int,
		exists bool,
		explain text,
		drop text,
		alter text,
		truncate text,
		begin text,
		commit text,
		rollback text,
		by text
	)`); err != nil {
		t.Fatalf("CREATE TABLE view: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO view (first, last, nulls, over, exists, explain, drop, alter, truncate, begin, commit, rollback, by)
		VALUES (1, 2, 'n', 3, true, 'e', 'd', 'a', 'tr', 'b', 'c', 'r', 'byval')`); err != nil {
		t.Fatalf("INSERT INTO view: %v", err)
	}
	var first, last, over int64
	var exists bool
	var nulls, explain, dropCol, alterCol, truncCol, beginCol, commitCol, rollbackCol, byCol string
	if err := db.QueryRow(`SELECT view.first, view.last, view.nulls, view.over, view.exists,
		view.explain, view.drop, view.alter, view.truncate, view.begin, view.commit, view.rollback, view.by
		FROM view`).Scan(
		&first, &last, &nulls, &over, &exists,
		&explain, &dropCol, &alterCol, &truncCol, &beginCol, &commitCol, &rollbackCol, &byCol,
	); err != nil {
		t.Fatalf("SELECT from view: %v", err)
	}
	if first != 1 || last != 2 || nulls != "n" || over != 3 || !exists ||
		explain != "e" || dropCol != "d" || alterCol != "a" || truncCol != "tr" ||
		beginCol != "b" || commitCol != "c" || rollbackCol != "r" || byCol != "byval" {
		t.Fatalf("unexpected row from view: %v %v %v %v %v %v %v %v %v %v %v %v %v",
			first, last, nulls, over, exists, explain, dropCol, alterCol, truncCol, beginCol, commitCol, rollbackCol, byCol)
	}

	// Bare aliases (without AS) using unreserved keywords in SELECT and FROM.
	bareSelectCases := []string{
		"value", "key", "type", "nulls", "over", "explain", "view", "first", "last", "show", "drop", "by",
	}
	for _, alias := range bareSelectCases {
		q := fmt.Sprintf("SELECT 7 %s", alias)
		stmt, err := tdbsql.ParseUncached(q)
		if err != nil {
			t.Fatalf("%s: ParseUncached error: %v", q, err)
		}
		sel := stmt.(*tdbsql.SelectStmt)
		if sel.Select[0].Alias != alias {
			t.Fatalf("%s: alias = %q, want %q", q, sel.Select[0].Alias, alias)
		}
	}

	// Table bare alias and AS alias with unreserved keywords.
	var v int64
	if err := db.QueryRow(`SELECT explain.value FROM t explain`).Scan(&v); err != nil {
		t.Fatalf("SELECT explain.value FROM t explain: %v", err)
	}
	if v != 42 {
		t.Fatalf("got %d, want 42", v)
	}
	if err := db.QueryRow(`SELECT nulls.value FROM t AS nulls`).Scan(&v); err != nil {
		t.Fatalf("SELECT nulls.value FROM t AS nulls: %v", err)
	}
	if v != 42 {
		t.Fatalf("got %d, want 42", v)
	}
}

func TestPGKeywords_ClauseBoundariesAndAmbiguity(t *testing.T) {
	// OFFSET must remain a clause boundary and never be consumed as a bare alias.
	stmt, err := tdbsql.ParseUncached(`SELECT 1 OFFSET 0`)
	if err != nil {
		t.Fatalf("SELECT 1 OFFSET 0: %v", err)
	}
	sel := stmt.(*tdbsql.SelectStmt)
	if sel.Select[0].Alias != "" {
		t.Fatalf("SELECT 1 OFFSET 0: unexpected alias %q", sel.Select[0].Alias)
	}
	if sel.Offset == nil {
		t.Fatalf("SELECT 1 OFFSET 0: expected Offset clause")
	}

	stmt, err = tdbsql.ParseUncached(`SELECT key FROM t OFFSET 0`)
	if err != nil {
		t.Fatalf("SELECT key FROM t OFFSET 0: %v", err)
	}
	sel = stmt.(*tdbsql.SelectStmt)
	if sel.From.Alias != "" {
		t.Fatalf("SELECT key FROM t OFFSET 0: unexpected FROM alias %q", sel.From.Alias)
	}
	if sel.Offset == nil {
		t.Fatalf("SELECT key FROM t OFFSET 0: expected Offset clause")
	}

	// ORDER BY with DESC NULLS LAST must remain unambiguous.
	if _, err := tdbsql.ParseUncached(`SELECT key FROM t WHERE value > 0 ORDER BY value DESC NULLS LAST LIMIT 5 OFFSET 1`); err != nil {
		t.Fatalf("ORDER BY DESC NULLS LAST: %v", err)
	}

	// Bare UNNEST after FROM must remain a clause boundary (not consumed as a table alias).
	stmt, err = tdbsql.ParseUncached(`SELECT tag FROM docs UNNEST(tags) AS tag`)
	if err != nil {
		t.Fatalf("SELECT tag FROM docs UNNEST(tags) AS tag: %v", err)
	}
	sel = stmt.(*tdbsql.SelectStmt)
	if sel.From.Alias != "" {
		t.Fatalf("SELECT tag FROM docs UNNEST(tags) AS tag: unexpected FROM alias %q", sel.From.Alias)
	}
	if sel.Unnest == nil || sel.Unnest.Path != "tags" || sel.Unnest.Alias != "tag" {
		t.Fatalf("SELECT tag FROM docs UNNEST(tags) AS tag: unexpected Unnest %#v", sel.Unnest)
	}
	// Explicit AS unnest remains valid for aliases.
	if _, err := tdbsql.ParseUncached(`SELECT * FROM docs AS unnest`); err != nil {
		t.Fatalf("SELECT * FROM docs AS unnest: %v", err)
	}

	// Window OVER clause must remain unambiguous.
	if _, err := tdbsql.ParseUncached(`SELECT count(*) OVER (PARTITION BY key ORDER BY value) FROM t`); err != nil {
		t.Fatalf("window OVER: %v", err)
	}

	// Reserved keywords / invalid tokens must still fail where syntax requires it.
	invalidQueries := []string{
		`SELECT 1 AS`,
		`SELECT 1 AS 123`,
		`SELECT * FROM t AS`,
		`SELECT * FROM t AS where`,
		`SELECT * FROM t WHERE`,
		`SELECT left FROM t`,
		`SELECT right FROM t`,
	}
	for _, q := range invalidQueries {
		if _, err := tdbsql.ParseUncached(q); err == nil {
			t.Fatalf("%s: expected syntax error, got nil", q)
		}
	}
}

func TestPGKeywords_KeywordNamedFunctionCalls(t *testing.T) {
	cases := []struct {
		query    string
		wantName string
	}{
		{`SELECT left('abc', 2)`, "LEFT"},
		{`SELECT right('abc', 2)`, "RIGHT"},
		{`SELECT replace('abc', 'a', 'z')`, "REPLACE"},
	}
	for _, tc := range cases {
		stmt, err := tdbsql.ParseUncached(tc.query)
		if err != nil {
			t.Fatalf("%s: ParseUncached error: %v", tc.query, err)
		}
		sel, ok := stmt.(*tdbsql.SelectStmt)
		if !ok || len(sel.Select) != 1 {
			t.Fatalf("%s: unexpected stmt %#v", tc.query, stmt)
		}
		fn, ok := sel.Select[0].Expr.(*tdbsql.FuncExpr)
		if !ok {
			t.Fatalf("%s: expr = %T, want *tdbsql.FuncExpr", tc.query, sel.Select[0].Expr)
		}
		if !strings.EqualFold(fn.Name, tc.wantName) {
			t.Fatalf("%s: func name = %q, want %q", tc.query, fn.Name, tc.wantName)
		}
	}
}
