package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7SchemaOpenDB(t *testing.T, dir string) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w7SchemaOpenConn(t *testing.T, db *stdsql.DB) *stdsql.Conn {
	t.Helper()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func w7SchemaMustExec(t *testing.T, conn *stdsql.Conn, q string, args ...any) {
	t.Helper()
	if _, err := conn.ExecContext(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func w7SchemaQueryString(t *testing.T, conn *stdsql.Conn, q string) string {
	t.Helper()
	var got string
	if err := conn.QueryRowContext(context.Background(), q).Scan(&got); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return got
}

func w7SchemaQueryInt(t *testing.T, conn *stdsql.Conn, q string) int64 {
	t.Helper()
	var got int64
	if err := conn.QueryRowContext(context.Background(), q).Scan(&got); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return got
}

func w7SchemaWantSQLState(t *testing.T, err error, wantCode, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with SQLSTATE %s (%q), got nil", wantCode, wantSubstr)
	}
	var se *tdbsql.SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("expected *SQLStateError (%s %q), got %T: %v", wantCode, wantSubstr, err, err)
	}
	if se.SQLState() != wantCode {
		t.Fatalf("SQLSTATE = %q, want %q (msg=%q)", se.SQLState(), wantCode, se.Error())
	}
	if wantSubstr != "" && !strings.Contains(se.Error(), wantSubstr) {
		t.Fatalf("error message = %q, want substring %q", se.Error(), wantSubstr)
	}
}

func TestSchemaDDLW7_CreateDropAndCatalogExposure(t *testing.T) {
	db, cleanup := w7SchemaOpenDB(t, t.TempDir())
	defer cleanup()
	conn := w7SchemaOpenConn(t, db)

	// CREATE SCHEMA basic, IF NOT EXISTS, AUTHORIZATION forms.
	w7SchemaMustExec(t, conn, `CREATE SCHEMA analytics`)
	w7SchemaMustExec(t, conn, `CREATE SCHEMA IF NOT EXISTS analytics`)
	w7SchemaMustExec(t, conn, `CREATE SCHEMA billing AUTHORIZATION alice`)
	w7SchemaMustExec(t, conn, `CREATE SCHEMA AUTHORIZATION bob`)
	w7SchemaMustExec(t, conn, `CREATE SCHEMA IF NOT EXISTS AUTHORIZATION bob`)

	// Duplicate schema errors with SQLSTATE 42P06.
	_, err := conn.ExecContext(context.Background(), `CREATE SCHEMA analytics`)
	w7SchemaWantSQLState(t, err, "42P06", `schema "analytics" already exists`)

	// Duplicate built-in public fails without IF NOT EXISTS, succeeds with IF NOT EXISTS.
	_, err = conn.ExecContext(context.Background(), `CREATE SCHEMA public`)
	w7SchemaWantSQLState(t, err, "42P06", `schema "public" already exists`)
	w7SchemaMustExec(t, conn, `CREATE SCHEMA IF NOT EXISTS public`)

	// Reserved pg_ prefix fails with SQLSTATE 42939.
	_, err = conn.ExecContext(context.Background(), `CREATE SCHEMA pg_custom`)
	w7SchemaWantSQLState(t, err, "42939", `reserved`)

	// Empty registered schemas appear in pg_catalog.pg_namespace and information_schema.schemata.
	if n := w7SchemaQueryInt(t, conn, `SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname IN ('analytics', 'billing', 'bob')`); n != 3 {
		t.Fatalf("pg_namespace count = %d, want 3", n)
	}
	if owner := w7SchemaQueryString(t, conn, `SELECT schema_owner FROM information_schema.schemata WHERE schema_name = 'billing'`); owner != "alice" {
		t.Fatalf("information_schema.schemata billing owner = %q, want alice", owner)
	}
	if owner := w7SchemaQueryString(t, conn, `SELECT schema_owner FROM information_schema.schemata WHERE schema_name = 'bob'`); owner != "bob" {
		t.Fatalf("information_schema.schemata bob owner = %q, want bob", owner)
	}

	// _treedb_sql_schemas must not leak into SHOW TABLES.
	rows, err := conn.QueryContext(context.Background(), `SHOW TABLES`)
	if err != nil {
		t.Fatalf("SHOW TABLES: %v", err)
	}
	for rows.Next() {
		var name, eng, layout, docFmt string
		var hasSidecar bool
		var idxCount int
		if err := rows.Scan(&name, &eng, &layout, &docFmt, &hasSidecar, &idxCount); err != nil {
			t.Fatalf("SHOW TABLES scan: %v", err)
		}
		if name == "_treedb_sql_schemas" {
			t.Fatalf("reserved collection _treedb_sql_schemas leaked into SHOW TABLES")
		}
	}
	_ = rows.Close()

	// DROP SCHEMA missing fails with 3F000; IF EXISTS succeeds.
	_, err = conn.ExecContext(context.Background(), `DROP SCHEMA missing_schema`)
	w7SchemaWantSQLState(t, err, "3F000", `does not exist`)
	w7SchemaMustExec(t, conn, `DROP SCHEMA IF EXISTS missing_schema`)

	// System schemas cannot be dropped.
	_, err = conn.ExecContext(context.Background(), `DROP SCHEMA pg_catalog`)
	w7SchemaWantSQLState(t, err, "42501", `required by the database system`)
	_, err = conn.ExecContext(context.Background(), `DROP SCHEMA information_schema`)
	w7SchemaWantSQLState(t, err, "42501", `required by the database system`)

	// Multi-schema DROP SCHEMA removes schemas from pg_namespace and information_schema.schemata.
	w7SchemaMustExec(t, conn, `DROP SCHEMA billing, bob RESTRICT`)
	if n := w7SchemaQueryInt(t, conn, `SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN ('billing', 'bob')`); n != 0 {
		t.Fatalf("expected billing and bob removed from schemata, got %d", n)
	}
}

func TestSchemaDDLW7_DropRestrictAndCascade(t *testing.T) {
	db, cleanup := w7SchemaOpenDB(t, t.TempDir())
	defer cleanup()
	conn := w7SchemaOpenConn(t, db)

	w7SchemaMustExec(t, conn, `CREATE SCHEMA s1`)
	w7SchemaMustExec(t, conn, `CREATE TYPE s1.mood AS ENUM ('sad', 'happy')`)
	w7SchemaMustExec(t, conn, `CREATE TABLE s1.items (id INT PRIMARY KEY, m s1.mood)`)
	w7SchemaMustExec(t, conn, `INSERT INTO s1.items (id, m) VALUES (1, 'happy')`)
	w7SchemaMustExec(t, conn, `CREATE VIEW s1.items_v AS SELECT id, m FROM s1.items`)
	w7SchemaMustExec(t, conn, `CREATE FUNCTION s1.add_one(x INT) RETURNS INT AS $$ SELECT x + 1 $$ LANGUAGE SQL`)

	// Default RESTRICT fails with 2BP01 when objects exist in s1.
	_, err := conn.ExecContext(context.Background(), `DROP SCHEMA s1`)
	w7SchemaWantSQLState(t, err, "2BP01", `other objects depend on it`)

	_, err = conn.ExecContext(context.Background(), `DROP SCHEMA s1 RESTRICT`)
	w7SchemaWantSQLState(t, err, "2BP01", `other objects depend on it`)

	// CASCADE drops views, tables, types, functions, and schema.
	w7SchemaMustExec(t, conn, `DROP SCHEMA s1 CASCADE`)
	if n := w7SchemaQueryInt(t, conn, `SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname = 's1'`); n != 0 {
		t.Fatalf("s1 still in pg_namespace after CASCADE")
	}
	if _, err := conn.QueryContext(context.Background(), `SELECT * FROM s1.items`); err == nil {
		t.Fatalf("expected s1.items to be dropped by CASCADE")
	}
	if _, err := conn.QueryContext(context.Background(), `SELECT * FROM s1.items_v`); err == nil {
		t.Fatalf("expected s1.items_v to be dropped by CASCADE")
	}
}

func TestSchemaDDLW7_SearchPathResolutionAndSessionIsolation(t *testing.T) {
	db, cleanup := w7SchemaOpenDB(t, t.TempDir())
	defer cleanup()
	conn1 := w7SchemaOpenConn(t, db)
	conn2 := w7SchemaOpenConn(t, db)

	// Default SHOW search_path is public.
	if got := w7SchemaQueryString(t, conn1, `SHOW search_path`); got != "public" {
		t.Fatalf("default SHOW search_path = %q, want public", got)
	}

	w7SchemaMustExec(t, conn1, `CREATE SCHEMA s1`)
	w7SchemaMustExec(t, conn1, `CREATE SCHEMA s2`)

	// Populate objects in s1, s2, and public.
	w7SchemaMustExec(t, conn1, `CREATE TABLE public.shared (id INT PRIMARY KEY, src TEXT)`)
	w7SchemaMustExec(t, conn1, `INSERT INTO public.shared (id, src) VALUES (1, 'public')`)

	w7SchemaMustExec(t, conn1, `CREATE TABLE s2.shared (id INT PRIMARY KEY, src TEXT)`)
	w7SchemaMustExec(t, conn1, `INSERT INTO s2.shared (id, src) VALUES (1, 's2')`)
	w7SchemaMustExec(t, conn1, `CREATE TABLE s2.only_s2 (id INT PRIMARY KEY, v TEXT)`)
	w7SchemaMustExec(t, conn1, `INSERT INTO s2.only_s2 (id, v) VALUES (1, 'from_s2')`)

	w7SchemaMustExec(t, conn1, `CREATE TYPE s1.status AS ENUM ('open', 'closed')`)
	w7SchemaMustExec(t, conn1, `CREATE FUNCTION s1.bump(n INT) RETURNS INT AS $$ SELECT n + 10 $$ LANGUAGE SQL`)
	w7SchemaMustExec(t, conn1, `CREATE FUNCTION s2.bump(n INT) RETURNS INT AS $$ SELECT n + 20 $$ LANGUAGE SQL`)

	// SET search_path TO s1, s2 on conn1; conn2 remains public.
	w7SchemaMustExec(t, conn1, `SET search_path TO s1, s2`)
	if got := w7SchemaQueryString(t, conn1, `SHOW search_path`); got != "s1, s2" {
		t.Fatalf("conn1 SHOW search_path = %q, want 's1, s2'", got)
	}
	if got := w7SchemaQueryString(t, conn2, `SHOW search_path`); got != "public" {
		t.Fatalf("conn2 SHOW search_path = %q, want public (session isolation)", got)
	}
	if got := w7SchemaQueryString(t, conn1, `SELECT current_setting('search_path')`); got != "s1, s2" {
		t.Fatalf("conn1 current_setting('search_path') = %q, want 's1, s2'", got)
	}

	// Unqualified CREATE TABLE creates in first existing schema (s1) and resolves user type status from s1.
	w7SchemaMustExec(t, conn1, `CREATE TABLE tickets (id INT PRIMARY KEY, st status)`)
	w7SchemaMustExec(t, conn1, `INSERT INTO tickets (id, st) VALUES (1, 'open')`)
	if got := w7SchemaQueryString(t, conn1, `SELECT st FROM s1.tickets WHERE id = 1`); got != "open" {
		t.Fatalf("s1.tickets lookup = %q, want open", got)
	}
	// Cast using unqualified type resolves through search_path.
	if got := w7SchemaQueryString(t, conn1, `SELECT 'closed'::status`); got != "closed" {
		t.Fatalf("unqualified cast 'closed'::status = %q, want closed", got)
	}

	// Unqualified SELECT resolves s2.shared before public.shared, and finds s2.only_s2.
	if got := w7SchemaQueryString(t, conn1, `SELECT src FROM shared WHERE id = 1`); got != "s2" {
		t.Fatalf("conn1 SELECT FROM shared = %q, want s2", got)
	}
	if got := w7SchemaQueryString(t, conn2, `SELECT src FROM shared WHERE id = 1`); got != "public" {
		t.Fatalf("conn2 SELECT FROM shared = %q, want public", got)
	}
	if got := w7SchemaQueryString(t, conn1, `SELECT v FROM only_s2 WHERE id = 1`); got != "from_s2" {
		t.Fatalf("conn1 SELECT FROM only_s2 = %q, want from_s2", got)
	}

	// Unqualified view creation and lookup through search_path.
	w7SchemaMustExec(t, conn1, `CREATE VIEW ticket_v AS SELECT id, st FROM s1.tickets`)
	if got := w7SchemaQueryString(t, conn1, `SELECT st FROM ticket_v WHERE id = 1`); got != "open" {
		t.Fatalf("conn1 SELECT FROM ticket_v = %q, want open", got)
	}

	// Unqualified function lookup resolves s1.bump (n+10) ahead of s2.bump (n+20).
	if got := w7SchemaQueryInt(t, conn1, `SELECT bump(5)`); got != 15 {
		t.Fatalf("conn1 SELECT bump(5) = %d, want 15", got)
	}

	// Switching search_path to s2, s1 resolves s2.bump (n+20).
	w7SchemaMustExec(t, conn1, `SET search_path = s2, s1`)
	if got := w7SchemaQueryInt(t, conn1, `SELECT bump(5)`); got != 25 {
		t.Fatalf("conn1 after SET search_path = s2, s1: bump(5) = %d, want 25", got)
	}

	// CTE with same name as a schema table is NOT shadowed by search_path.
	if got := w7SchemaQueryString(t, conn1, `WITH shared AS (SELECT 'cte' AS src) SELECT src FROM shared`); got != "cte" {
		t.Fatalf("CTE shadowing = %q, want cte", got)
	}

	// SET search_path TO DEFAULT resets to public.
	w7SchemaMustExec(t, conn1, `SET search_path TO DEFAULT`)
	if got := w7SchemaQueryString(t, conn1, `SHOW search_path`); got != "public" {
		t.Fatalf("after DEFAULT, SHOW search_path = %q, want public", got)
	}
	if got := w7SchemaQueryString(t, conn1, `SELECT src FROM shared WHERE id = 1`); got != "public" {
		t.Fatalf("after DEFAULT, SELECT FROM shared = %q, want public", got)
	}
}

func TestSchemaDDLW7_CloseReopenPersistence(t *testing.T) {
	dir := t.TempDir()

	// Phase 1: create schemas, populate one, leave one empty, close DB.
	db1, cleanup1 := w7SchemaOpenDB(t, dir)
	conn1 := w7SchemaOpenConn(t, db1)
	w7SchemaMustExec(t, conn1, `CREATE SCHEMA empty_persisted AUTHORIZATION owner1`)
	w7SchemaMustExec(t, conn1, `CREATE SCHEMA populated_persisted`)
	w7SchemaMustExec(t, conn1, `CREATE TABLE populated_persisted.t (id INT PRIMARY KEY, v TEXT)`)
	w7SchemaMustExec(t, conn1, `INSERT INTO populated_persisted.t (id, v) VALUES (1, 'ok')`)
	_ = conn1.Close()
	cleanup1()

	// Phase 2: reopen from same directory and verify persistence.
	db2, cleanup2 := w7SchemaOpenDB(t, dir)
	defer cleanup2()
	conn2 := w7SchemaOpenConn(t, db2)

	if n := w7SchemaQueryInt(t, conn2, `SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname IN ('empty_persisted', 'populated_persisted')`); n != 2 {
		t.Fatalf("after reopen pg_namespace count = %d, want 2", n)
	}
	if owner := w7SchemaQueryString(t, conn2, `SELECT schema_owner FROM information_schema.schemata WHERE schema_name = 'empty_persisted'`); owner != "owner1" {
		t.Fatalf("after reopen empty_persisted owner = %q, want owner1", owner)
	}
	_, err := conn2.ExecContext(context.Background(), `CREATE SCHEMA empty_persisted`)
	w7SchemaWantSQLState(t, err, "42P06", `already exists`)

	w7SchemaMustExec(t, conn2, `SET search_path TO populated_persisted`)
	if got := w7SchemaQueryString(t, conn2, `SELECT v FROM t WHERE id = 1`); got != "ok" {
		t.Fatalf("after reopen search_path SELECT = %q, want ok", got)
	}
	w7SchemaMustExec(t, conn2, `DROP SCHEMA empty_persisted`)
	w7SchemaMustExec(t, conn2, `DROP SCHEMA populated_persisted CASCADE`)
}

func TestSchemaDDLW7_RejectOutsideSearchPath(t *testing.T) {
	db, cleanup := w7SchemaOpenDB(t, t.TempDir())
	defer cleanup()
	conn := w7SchemaOpenConn(t, db)

	w7SchemaMustExec(t, conn, `CREATE SCHEMA s1`)
	w7SchemaMustExec(t, conn, `CREATE TABLE public.pub_only (id INT PRIMARY KEY, v TEXT)`)
	w7SchemaMustExec(t, conn, `INSERT INTO public.pub_only (id, v) VALUES (1, 'keep')`)
	w7SchemaMustExec(t, conn, `CREATE TYPE public.pub_enum AS ENUM ('a', 'b')`)
	w7SchemaMustExec(t, conn, `CREATE FUNCTION public.pub_fn() RETURNS INT AS $$ SELECT 42 $$ LANGUAGE SQL`)

	// Exclude public from search_path.
	w7SchemaMustExec(t, conn, `SET search_path TO s1`)

	// Unqualified SELECT on public-only table fails with 42P01.
	var dummy string
	err := conn.QueryRowContext(context.Background(), `SELECT v FROM pub_only WHERE id = 1`).Scan(&dummy)
	w7SchemaWantSQLState(t, err, "42P01", `does not exist`)

	// DROP TABLE IF EXISTS pub_only must NOT touch public.pub_only.
	w7SchemaMustExec(t, conn, `DROP TABLE IF EXISTS pub_only`)

	// Unqualified user type in public is not visible when public is omitted.
	if err := conn.QueryRowContext(context.Background(), `SELECT 'a'::pub_enum`).Scan(&dummy); err == nil {
		t.Fatalf("expected cast to public.pub_enum to fail when public is not in search_path")
	}

	// Unqualified user function in public is not visible when public is omitted.
	var fnVal int64
	err = conn.QueryRowContext(context.Background(), `SELECT pub_fn()`).Scan(&fnVal)
	w7SchemaWantSQLState(t, err, "42883", `does not exist`)

	// Restore default search_path and confirm public.pub_only is intact.
	w7SchemaMustExec(t, conn, `SET search_path TO DEFAULT`)
	if got := w7SchemaQueryString(t, conn, `SELECT v FROM pub_only WHERE id = 1`); got != "keep" {
		t.Fatalf("public.pub_only = %q, want keep", got)
	}
}

func TestSchemaDDLW7_PersistedViewSearchPath(t *testing.T) {
	dir := t.TempDir()
	db1, cleanup1 := w7SchemaOpenDB(t, dir)
	conn1 := w7SchemaOpenConn(t, db1)

	w7SchemaMustExec(t, conn1, `CREATE SCHEMA s1`)
	w7SchemaMustExec(t, conn1, `CREATE TABLE public.items (id INT PRIMARY KEY, src TEXT)`)
	w7SchemaMustExec(t, conn1, `INSERT INTO public.items (id, src) VALUES (1, 'public')`)
	w7SchemaMustExec(t, conn1, `CREATE TABLE s1.items (id INT PRIMARY KEY, src TEXT)`)
	w7SchemaMustExec(t, conn1, `INSERT INTO s1.items (id, src) VALUES (1, 's1')`)

	// Create view with unqualified reference to items while search_path = s1.
	w7SchemaMustExec(t, conn1, `SET search_path TO s1`)
	w7SchemaMustExec(t, conn1, `CREATE VIEW items_v AS SELECT src FROM items`)

	// Switch back to public: querying s1.items_v must still read s1.items, not public.items.
	w7SchemaMustExec(t, conn1, `SET search_path TO public`)
	if got := w7SchemaQueryString(t, conn1, `SELECT src FROM s1.items_v`); got != "s1" {
		t.Fatalf("s1.items_v under public search_path = %q, want s1", got)
	}
	_ = conn1.Close()
	cleanup1()

	// Reopen DB and verify persisted view search_path survives restart.
	db2, cleanup2 := w7SchemaOpenDB(t, dir)
	defer cleanup2()
	conn2 := w7SchemaOpenConn(t, db2)
	if got := w7SchemaQueryString(t, conn2, `SELECT src FROM s1.items_v`); got != "s1" {
		t.Fatalf("s1.items_v after reopen = %q, want s1", got)
	}
}

func TestSchemaDDLW7_SetLocalSearchPathSemantics(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	conn := w7SchemaOpenConn(t, db)

	w7SchemaMustExec(t, conn, `CREATE SCHEMA s1`)
	w7SchemaMustExec(t, conn, `CREATE SCHEMA s2`)

	// Outside a transaction, SET LOCAL search_path is a no-op.
	w7SchemaMustExec(t, conn, `SET LOCAL search_path TO s1`)
	if got := w7SchemaQueryString(t, conn, `SHOW search_path`); got != "public" {
		t.Fatalf("SET LOCAL outside tx: SHOW search_path = %q, want public", got)
	}

	// Inside a transaction, SET LOCAL applies until COMMIT/ROLLBACK and respects SAVEPOINT.
	w7SchemaMustExec(t, conn, `BEGIN`)
	w7SchemaMustExec(t, conn, `SET LOCAL search_path TO s1`)
	if got := w7SchemaQueryString(t, conn, `SHOW search_path`); got != "s1" {
		t.Fatalf("in tx after SET LOCAL s1: SHOW search_path = %q, want s1", got)
	}
	w7SchemaMustExec(t, conn, `SAVEPOINT sp1`)
	w7SchemaMustExec(t, conn, `SET LOCAL search_path TO s2`)
	if got := w7SchemaQueryString(t, conn, `SHOW search_path`); got != "s2" {
		t.Fatalf("in tx after SAVEPOINT + SET LOCAL s2: SHOW search_path = %q, want s2", got)
	}
	w7SchemaMustExec(t, conn, `ROLLBACK TO SAVEPOINT sp1`)
	if got := w7SchemaQueryString(t, conn, `SHOW search_path`); got != "s1" {
		t.Fatalf("after ROLLBACK TO SAVEPOINT sp1: SHOW search_path = %q, want s1", got)
	}
	w7SchemaMustExec(t, conn, `COMMIT`)
	if got := w7SchemaQueryString(t, conn, `SHOW search_path`); got != "public" {
		t.Fatalf("after COMMIT: SHOW search_path = %q, want public", got)
	}

	// ROLLBACK also restores previous search_path.
	w7SchemaMustExec(t, conn, `SET search_path TO s1`)
	w7SchemaMustExec(t, conn, `BEGIN`)
	w7SchemaMustExec(t, conn, `SET LOCAL search_path TO s2`)
	if got := w7SchemaQueryString(t, conn, `SHOW search_path`); got != "s2" {
		t.Fatalf("in tx2 after SET LOCAL s2: SHOW search_path = %q, want s2", got)
	}
	w7SchemaMustExec(t, conn, `ROLLBACK`)
	if got := w7SchemaQueryString(t, conn, `SHOW search_path`); got != "s1" {
		t.Fatalf("after ROLLBACK: SHOW search_path = %q, want s1", got)
	}
}

func TestSchemaDDLW7_DropSchemaCascadeForeignKeys(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	conn := w7SchemaOpenConn(t, db)

	w7SchemaMustExec(t, conn, `CREATE SCHEMA s_fk`)
	// Alphabetically a_parent < z_child so naive alphabetical drop would fail on FK check.
	w7SchemaMustExec(t, conn, `CREATE TABLE s_fk.a_parent (id INT PRIMARY KEY) ENGINE = row`)
	w7SchemaMustExec(t, conn, `CREATE TABLE s_fk.z_child (id INT PRIMARY KEY, pid INT REFERENCES s_fk.a_parent(id)) ENGINE = row`)
	w7SchemaMustExec(t, conn, `INSERT INTO s_fk.a_parent (id) VALUES (1)`)
	w7SchemaMustExec(t, conn, `INSERT INTO s_fk.z_child (id, pid) VALUES (10, 1)`)

	w7SchemaMustExec(t, conn, `DROP SCHEMA s_fk CASCADE`)
	if n := w7SchemaQueryInt(t, conn, `SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname = 's_fk'`); n != 0 {
		t.Fatalf("s_fk still present in pg_namespace after CASCADE")
	}
}
