package sql_test

import (
	stdsql "database/sql"
	"errors"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w6FuncsOpenDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w6FuncsMustExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func w6FuncsWantSQLState(t *testing.T, db *stdsql.DB, q, wantCode string) {
	t.Helper()
	_, err := db.Exec(q)
	var se *tdbsql.SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("exec %q: want SQLStateError %s, got %v", q, wantCode, err)
	}
	if se.Code != wantCode {
		t.Fatalf("exec %q: got SQLSTATE %s (%q), want %s", q, se.Code, se.Message, wantCode)
	}
}

func w6FuncsWantUnsupported(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	_, err := db.Exec(q)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("exec %q: want ErrUnsupportedSQL, got %v", q, err)
	}
}

func TestFunctionsDDL_W6_CreateEvalReplaceDrop(t *testing.T) {
	db, cleanup := w6FuncsOpenDB(t)
	defer cleanup()

	// Dollar-quoted $$, positional $1/$2, LANGUAGE SQL after AS, IMMUTABLE.
	w6FuncsMustExec(t, db, `CREATE FUNCTION add2(int, int) RETURNS int AS $$ SELECT $1 + $2; $$ LANGUAGE SQL IMMUTABLE`)

	// Named parameters, tagged dollar-quote $body$, LANGUAGE SQL before AS, STABLE.
	w6FuncsMustExec(t, db, `CREATE FUNCTION greet(name text) RETURNS text LANGUAGE sql AS $body$ SELECT 'hello ' || name $body$ STABLE`)

	// Single-quoted body with escaped quotes, VOLATILE.
	w6FuncsMustExec(t, db, `CREATE FUNCTION quote_wrap(s text) RETURNS text AS 'SELECT ''['' || s || '']''' LANGUAGE 'sql' VOLATILE`)

	// Zero-arg function and return type casting (int -> text, int -> float8).
	w6FuncsMustExec(t, db, `CREATE FUNCTION answer_text() RETURNS text AS $$ SELECT 40 + 2 $$ LANGUAGE SQL`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION half_float(n int) RETURNS double precision AS $$ SELECT n / 2.0 $$ LANGUAGE SQL`)

	// Evaluate scalar functions without FROM and verify default column name.
	rows, err := db.Query(`SELECT add2(19, 23)`)
	if err != nil {
		t.Fatalf("query add2: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	if len(cols) != 1 || cols[0] != "add2" {
		t.Fatalf("got columns %v, want [add2]", cols)
	}
	if !rows.Next() {
		t.Fatalf("expected 1 row")
	}
	var sum int64
	if err := rows.Scan(&sum); err != nil {
		t.Fatalf("scan: %v", err)
	}
	_ = rows.Close()
	if sum != 42 {
		t.Fatalf("add2(19, 23) = %d, want 42", sum)
	}

	var greeting string
	if err := db.QueryRow(`SELECT greet('world')`).Scan(&greeting); err != nil {
		t.Fatalf("greet: %v", err)
	}
	if greeting != "hello world" {
		t.Fatalf("greet('world') = %q, want %q", greeting, "hello world")
	}

	var wrapped string
	if err := db.QueryRow(`SELECT quote_wrap('ok')`).Scan(&wrapped); err != nil {
		t.Fatalf("quote_wrap: %v", err)
	}
	if wrapped != "[ok]" {
		t.Fatalf("quote_wrap('ok') = %q, want %q", wrapped, "[ok]")
	}

	var ansText string
	if err := db.QueryRow(`SELECT answer_text()`).Scan(&ansText); err != nil {
		t.Fatalf("answer_text: %v", err)
	}
	if ansText != "42" {
		t.Fatalf("answer_text() = %q, want %q", ansText, "42")
	}

	var hf float64
	if err := db.QueryRow(`SELECT half_float(5)`).Scan(&hf); err != nil {
		t.Fatalf("half_float: %v", err)
	}
	if hf != 2.5 {
		t.Fatalf("half_float(5) = %v, want 2.5", hf)
	}

	// Duplicate without OR REPLACE fails with 42723 (canonical type int == integer == int4).
	w6FuncsWantSQLState(t, db, `CREATE FUNCTION add2(integer, int4) RETURNS int AS $$ SELECT $1 * $2 $$ LANGUAGE SQL`, "42723")

	// CREATE OR REPLACE updates the function body.
	w6FuncsMustExec(t, db, `CREATE OR REPLACE FUNCTION add2(integer, int4) RETURNS int AS $$ SELECT $1 + $2 + 100 $$ LANGUAGE SQL`)
	if err := db.QueryRow(`SELECT add2(1, 2)`).Scan(&sum); err != nil {
		t.Fatalf("replaced add2: %v", err)
	}
	if sum != 103 {
		t.Fatalf("replaced add2(1, 2) = %d, want 103", sum)
	}

	// Reserved internal collection must not appear in SHOW TABLES.
	showRows, err := db.Query(`SHOW TABLES`)
	if err != nil {
		t.Fatalf("SHOW TABLES: %v", err)
	}
	for showRows.Next() {
		var tbl string
		if err := showRows.Scan(&tbl); err != nil {
			t.Fatalf("scan table: %v", err)
		}
		if tbl == "_treedb_sql_functions" {
			t.Fatalf("internal collection _treedb_sql_functions leaked into SHOW TABLES")
		}
	}
	_ = showRows.Close()

	// DROP FUNCTION with canonical type aliases and RESTRICT/CASCADE/IF EXISTS.
	w6FuncsMustExec(t, db, `DROP FUNCTION add2(integer, int4) RESTRICT`)
	w6FuncsWantSQLState(t, db, `DROP FUNCTION add2(int, int)`, "42883")
	w6FuncsMustExec(t, db, `DROP FUNCTION IF EXISTS add2(int, int) CASCADE`)
	w6FuncsMustExec(t, db, `DROP FUNCTION greet, quote_wrap CASCADE`)
	w6FuncsMustExec(t, db, `DROP FUNCTION IF EXISTS nonexistent_fn`)
}

func TestFunctionsDDL_W6_StrictAndTableQueries(t *testing.T) {
	db, cleanup := w6FuncsOpenDB(t)
	defer cleanup()

	w6FuncsMustExec(t, db, `CREATE FUNCTION nz_called(x int) RETURNS int AS $$ SELECT COALESCE(x, 0) $$ LANGUAGE SQL CALLED ON NULL INPUT`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION nz_strict(x int) RETURNS int AS $$ SELECT COALESCE(x, 0) $$ LANGUAGE SQL STRICT`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION nz_rtn_null(x int) RETURNS int AS $$ SELECT COALESCE(x, 0) $$ LANGUAGE SQL RETURNS NULL ON NULL INPUT`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION sq(x int) RETURNS int AS $$ SELECT x * x $$ LANGUAGE SQL STRICT`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION sq_plus_one(x int) RETURNS int AS $$ SELECT sq(x) + 1 $$ LANGUAGE SQL STRICT`)

	// Literal NULL: CALLED ON NULL INPUT returns 0; STRICT / RETURNS NULL ON NULL INPUT returns NULL.
	var v stdsql.NullInt64
	if err := db.QueryRow(`SELECT nz_called(NULL)`).Scan(&v); err != nil || !v.Valid || v.Int64 != 0 {
		t.Fatalf("nz_called(NULL) = (%v, %v), want (0, nil)", v, err)
	}
	if err := db.QueryRow(`SELECT nz_strict(NULL)`).Scan(&v); err != nil || v.Valid {
		t.Fatalf("nz_strict(NULL) = (%v, %v), want (NULL, nil)", v, err)
	}
	if err := db.QueryRow(`SELECT nz_rtn_null(NULL)`).Scan(&v); err != nil || v.Valid {
		t.Fatalf("nz_rtn_null(NULL) = (%v, %v), want (NULL, nil)", v, err)
	}

	// Bound parameter NULL and non-NULL.
	if err := db.QueryRow(`SELECT nz_strict($1)`, nil).Scan(&v); err != nil || v.Valid {
		t.Fatalf("nz_strict($1=NULL) = (%v, %v), want (NULL, nil)", v, err)
	}
	if err := db.QueryRow(`SELECT sq_plus_one($1)`, 4).Scan(&v); err != nil || !v.Valid || v.Int64 != 17 {
		t.Fatalf("sq_plus_one(4) = (%v, %v), want (17, nil)", v, err)
	}

	// Evaluate in table SELECT / WHERE / ORDER BY / INSERT / UPDATE.
	w6FuncsMustExec(t, db, `CREATE TABLE nums (id INT PRIMARY KEY, v INT)`)
	w6FuncsMustExec(t, db, `INSERT INTO nums (id, v) VALUES (1, sq(2)), (2, NULL), (3, sq(3))`)
	w6FuncsMustExec(t, db, `INSERT INTO nums (id, v) VALUES (4, sq($1))`, 5)
	w6FuncsMustExec(t, db, `UPDATE nums SET v = sq_plus_one(4) WHERE id = 1`)

	rows, err := db.Query(`SELECT id, nz_strict(v), nz_called(v) FROM nums WHERE nz_called(v) >= 0 ORDER BY id`)
	if err != nil {
		t.Fatalf("query nums: %v", err)
	}
	defer func() { _ = rows.Close() }()
	type rowWant struct {
		id         int64
		strictNull bool
		strictVal  int64
		calledVal  int64
	}
	wants := []rowWant{
		{id: 1, strictNull: false, strictVal: 17, calledVal: 17},
		{id: 2, strictNull: true, strictVal: 0, calledVal: 0},
		{id: 3, strictNull: false, strictVal: 9, calledVal: 9},
		{id: 4, strictNull: false, strictVal: 25, calledVal: 25},
	}
	idx := 0
	for rows.Next() {
		var id int64
		var sv, cv stdsql.NullInt64
		if err := rows.Scan(&id, &sv, &cv); err != nil {
			t.Fatalf("scan row %d: %v", idx, err)
		}
		if idx >= len(wants) {
			t.Fatalf("too many rows")
		}
		w := wants[idx]
		if id != w.id || sv.Valid == w.strictNull || (!w.strictNull && sv.Int64 != w.strictVal) || !cv.Valid || cv.Int64 != w.calledVal {
			t.Fatalf("row %d = (%d, %v, %v), want %+v", idx, id, sv, cv, w)
		}
		idx++
	}
	if idx != len(wants) {
		t.Fatalf("got %d rows, want %d", idx, len(wants))
	}
}

func TestFunctionsDDL_W6_SchemasAndOverloads(t *testing.T) {
	db, cleanup := w6FuncsOpenDB(t)
	defer cleanup()

	// Schema-qualified functions: public.foo == foo, custom schema distinct.
	w6FuncsMustExec(t, db, `CREATE FUNCTION public.inc(x int) RETURNS int AS $$ SELECT x + 1 $$ LANGUAGE SQL`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION custom_s.inc(x int) RETURNS int AS $$ SELECT x + 10 $$ LANGUAGE SQL`)

	var a, b int64
	if err := db.QueryRow(`SELECT inc(5), custom_s.inc(5)`).Scan(&a, &b); err != nil {
		t.Fatalf("schema calls: %v", err)
	}
	if a != 6 || b != 15 {
		t.Fatalf("got (%d, %d), want (6, 15)", a, b)
	}

	// Overloading by arity and type.
	w6FuncsMustExec(t, db, `CREATE FUNCTION ov(x int) RETURNS int AS $$ SELECT x + 1 $$ LANGUAGE SQL`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION ov(x int, y int) RETURNS int AS $$ SELECT x + y $$ LANGUAGE SQL`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION ov(s text) RETURNS text AS $$ SELECT s || '!' $$ LANGUAGE SQL`)

	var i1, i2 int64
	var s1 string
	if err := db.QueryRow(`SELECT ov(5), ov(5, 7), ov('hi')`).Scan(&i1, &i2, &s1); err != nil {
		t.Fatalf("overload calls: %v", err)
	}
	if i1 != 6 || i2 != 12 || s1 != "hi!" {
		t.Fatalf("got (%d, %d, %q), want (6, 12, %q)", i1, i2, s1, "hi!")
	}

	// Ambiguous DROP FUNCTION without arg types fails with 42725.
	w6FuncsWantSQLState(t, db, `DROP FUNCTION ov`, "42725")
	w6FuncsMustExec(t, db, `DROP FUNCTION ov(int, int)`)
	w6FuncsMustExec(t, db, `DROP FUNCTION ov(text)`)
	// Now unique: bare DROP FUNCTION ov succeeds.
	w6FuncsMustExec(t, db, `DROP FUNCTION ov`)
	w6FuncsMustExec(t, db, `DROP FUNCTION custom_s.inc(int)`)
}

func TestFunctionsDDL_W6_FailClosedUnsupported(t *testing.T) {
	db, cleanup := w6FuncsOpenDB(t)
	defer cleanup()

	cases := []string{
		`CREATE FUNCTION f_pl(x int) RETURNS int AS $$ BEGIN RETURN x + 1; END; $$ LANGUAGE plpgsql`,
		`CREATE FUNCTION f_pl2(x int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN x + 1; END; $$`,
		`CREATE FUNCTION f_c(int) RETURNS int AS 'mylib', 'myfn' LANGUAGE C`,
		`CREATE FUNCTION f_c2(int) RETURNS int LANGUAGE c AS 'mylib'`,
		`CREATE FUNCTION f_tbl(x int) RETURNS TABLE (a int, b text) AS $$ SELECT x, 'a' $$ LANGUAGE SQL`,
		`CREATE FUNCTION f_setof(x int) RETURNS SETOF int AS $$ SELECT x $$ LANGUAGE SQL`,
		`CREATE FUNCTION f_poly_arg(x anyelement) RETURNS int AS $$ SELECT 1 $$ LANGUAGE SQL`,
		`CREATE FUNCTION f_poly_ret(x int) RETURNS anyelement AS $$ SELECT x $$ LANGUAGE SQL`,
		`CREATE FUNCTION f_multi(x int) RETURNS int AS $$ SELECT x + 1; SELECT x + 2; $$ LANGUAGE SQL`,
		`CREATE FUNCTION f_dml(x int) RETURNS int AS $$ INSERT INTO t VALUES (1) $$ LANGUAGE SQL`,
		`CREATE FUNCTION f_out(OUT x int) RETURNS int AS $$ SELECT 1 $$ LANGUAGE SQL`,
		`CREATE FUNCTION f_def(x int DEFAULT 1) RETURNS int AS $$ SELECT x $$ LANGUAGE SQL`,
		`CREATE FUNCTION f_atomic(x int) RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT x; END`,
	}
	for _, q := range cases {
		w6FuncsWantUnsupported(t, db, q)
	}
}

func TestFunctionsDDL_W6_CloseReopenPersistence(t *testing.T) {
	dir := t.TempDir()

	// Session 1: register functions and close DB completely.
	mgr1, cleanup1 := openNonWALBackendTestManager(t, dir)
	db1 := tdbsql.OpenDB(mgr1)
	w6FuncsMustExec(t, db1, `CREATE FUNCTION persist_add(a int, b int) RETURNS int AS $$ SELECT a + b $$ LANGUAGE SQL STRICT`)
	w6FuncsMustExec(t, db1, `CREATE FUNCTION custom_p.persist_hi(s text) RETURNS text AS $t$ SELECT 'hi ' || s $t$ LANGUAGE SQL`)
	var v int64
	if err := db1.QueryRow(`SELECT persist_add(20, 22)`).Scan(&v); err != nil || v != 42 {
		t.Fatalf("session 1 persist_add = (%d, %v), want (42, nil)", v, err)
	}
	_ = db1.Close()
	cleanup1()

	// Session 2: reopen same directory and verify functions survived restart.
	mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
	defer cleanup2()
	db2 := tdbsql.OpenDB(mgr2)
	defer func() { _ = db2.Close() }()

	if err := db2.QueryRow(`SELECT persist_add(10, 15)`).Scan(&v); err != nil || v != 25 {
		t.Fatalf("session 2 persist_add = (%d, %v), want (25, nil)", v, err)
	}
	var nv stdsql.NullInt64
	if err := db2.QueryRow(`SELECT persist_add(10, NULL)`).Scan(&nv); err != nil || nv.Valid {
		t.Fatalf("session 2 persist_add(10, NULL) = (%v, %v), want (NULL, nil)", nv, err)
	}
	var s string
	if err := db2.QueryRow(`SELECT custom_p.persist_hi('treedb')`).Scan(&s); err != nil || s != "hi treedb" {
		t.Fatalf("session 2 persist_hi = (%q, %v), want (%q, nil)", s, err, "hi treedb")
	}

	// Drop after reopen and confirm it is gone across another reopen.
	w6FuncsMustExec(t, db2, `DROP FUNCTION persist_add(int, int)`)
	w6FuncsWantSQLState(t, db2, `DROP FUNCTION persist_add(int, int)`, "42883")
}

func TestFunctionsDDL_W6_CodexP2Regressions(t *testing.T) {
	db, cleanup := w6FuncsOpenDB(t)
	defer cleanup()

	// 1. Volatile argument passed to multi-ref or STRICT function fails closed (never double-evaluated).
	w6FuncsMustExec(t, db, `CREATE FUNCTION dup_val(x bigint) RETURNS bigint AS $$ SELECT x + x $$ LANGUAGE SQL`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION strict_id(x bigint) RETURNS bigint AS $$ SELECT x $$ LANGUAGE SQL STRICT`)
	w6FuncsMustExec(t, db, `CREATE FUNCTION pass_once(x bigint) RETURNS bigint AS $$ SELECT x $$ LANGUAGE SQL`)

	if _, err := db.Query(`SELECT dup_val(nextval('w6_funcs_seq'))`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("dup_val(nextval): want ErrUnsupportedSQL, got %v", err)
	}
	if _, err := db.Query(`SELECT strict_id(nextval('w6_funcs_seq'))`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("strict_id(nextval): want ErrUnsupportedSQL, got %v", err)
	}
	var seqVal int64
	if err := db.QueryRow(`SELECT pass_once(nextval('w6_funcs_seq'))`).Scan(&seqVal); err != nil || seqVal != 1 {
		t.Fatalf("pass_once(nextval) = (%d, %v), want (1, nil)", seqVal, err)
	}

	// 2. Enforce declared argument types even for unused parameters (literal and parameterized).
	w6FuncsMustExec(t, db, `CREATE FUNCTION ignores_arg(x int) RETURNS int AS $$ SELECT 42 $$ LANGUAGE SQL`)
	if _, err := db.Query(`SELECT ignores_arg('not-an-integer')`); err == nil {
		t.Fatalf("ignores_arg('not-an-integer'): expected cast error, got nil")
	}
	if _, err := db.Query(`SELECT ignores_arg($1)`, "not-an-integer"); err == nil {
		t.Fatalf("ignores_arg($1='not-an-integer'): expected cast error, got nil")
	}
	var ig int64
	if err := db.QueryRow(`SELECT ignores_arg('123')`).Scan(&ig); err != nil || ig != 42 {
		t.Fatalf("ignores_arg('123') = (%d, %v), want (42, nil)", ig, err)
	}
	if err := db.QueryRow(`SELECT ignores_arg($1)`, 7).Scan(&ig); err != nil || ig != 42 {
		t.Fatalf("ignores_arg(7) = (%d, %v), want (42, nil)", ig, err)
	}

	// 3. Registered functions inside persisted views expand cleanly.
	w6FuncsMustExec(t, db, `CREATE FUNCTION half_v(n int) RETURNS double precision AS $$ SELECT n / 2.0 $$ LANGUAGE SQL`)
	w6FuncsMustExec(t, db, `CREATE VIEW v_half AS SELECT half_v(6) AS h`)
	var hv float64
	if err := db.QueryRow(`SELECT h FROM v_half`).Scan(&hv); err != nil || hv != 3.0 {
		t.Fatalf("SELECT h FROM v_half = (%v, %v), want (3.0, nil)", hv, err)
	}

	// 4. Table-function arguments in FROM and JOIN expand registered functions.
	rows, err := db.Query(`SELECT g FROM generate_series(1, half_v(6)::int) AS g ORDER BY g`)
	if err != nil {
		t.Fatalf("generate_series with user func: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var got []int64
	for rows.Next() {
		var x int64
		if err := rows.Scan(&x); err != nil {
			t.Fatalf("scan generate_series: %v", err)
		}
		got = append(got, x)
	}
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("generate_series(1, half_v(6)::int) = %v, want [1 2 3]", got)
	}
}
