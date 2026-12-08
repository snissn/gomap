package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7MatViewOpenDB(t *testing.T, dir string) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w7MatViewMustExec(t *testing.T, db *stdsql.DB, q string, args ...any) stdsql.Result {
	t.Helper()
	res, err := db.Exec(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return res
}

func w7MatViewWantSQLState(t *testing.T, err error, wantCode, wantSubstr string) {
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

func w7MatViewQueryInt(t *testing.T, db *stdsql.DB, q string) int64 {
	t.Helper()
	var got int64
	if err := db.QueryRow(q).Scan(&got); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return got
}

func TestMatViewDDLW7_CreateSelectRefreshDrop(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	w7MatViewMustExec(t, db, `CREATE TABLE sales (id INT PRIMARY KEY, dept TEXT, amt INT)`)
	w7MatViewMustExec(t, db, `INSERT INTO sales (id, dept, amt) VALUES (1, 'eng', 100), (2, 'eng', 200), (3, 'ops', 50)`)

	res := w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW dept_totals (department, total_amt) AS SELECT dept, SUM(amt) FROM sales GROUP BY dept`)
	if n, err := res.RowsAffected(); err != nil || n != 2 {
		t.Fatalf("CREATE MATERIALIZED VIEW RowsAffected = (%d, %v), want (2, nil)", n, err)
	}

	if got := w7MatViewQueryInt(t, db, `SELECT total_amt FROM dept_totals WHERE department = 'eng'`); got != 300 {
		t.Fatalf("initial eng total = %d, want 300", got)
	}

	// Duplicate without IF NOT EXISTS -> 42P07; IF NOT EXISTS -> no-op.
	_, err := db.Exec(`CREATE MATERIALIZED VIEW dept_totals AS SELECT 1`)
	w7MatViewWantSQLState(t, err, "42P07", `relation "dept_totals" already exists`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW IF NOT EXISTS dept_totals AS SELECT 1`)

	// Mutating base table does not change materialized snapshot until REFRESH.
	w7MatViewMustExec(t, db, `INSERT INTO sales (id, dept, amt) VALUES (4, 'eng', 400)`)
	if got := w7MatViewQueryInt(t, db, `SELECT total_amt FROM dept_totals WHERE department = 'eng'`); got != 300 {
		t.Fatalf("stale eng total before refresh = %d, want 300", got)
	}

	// REFRESH updates snapshot and preserves column aliases.
	w7MatViewMustExec(t, db, `REFRESH MATERIALIZED VIEW dept_totals`)
	if got := w7MatViewQueryInt(t, db, `SELECT total_amt FROM dept_totals WHERE department = 'eng'`); got != 700 {
		t.Fatalf("refreshed eng total = %d, want 700", got)
	}

	// REFRESH CONCURRENTLY on populated matview also succeeds.
	w7MatViewMustExec(t, db, `UPDATE sales SET amt = 100 WHERE id = 3`)
	w7MatViewMustExec(t, db, `REFRESH MATERIALIZED VIEW CONCURRENTLY dept_totals`)
	if got := w7MatViewQueryInt(t, db, `SELECT total_amt FROM dept_totals WHERE department = 'ops'`); got != 100 {
		t.Fatalf("concurrently refreshed ops total = %d, want 100", got)
	}

	// Column alias errors: too many aliases (42601) and duplicate aliases (42701).
	_, err = db.Exec(`CREATE MATERIALIZED VIEW bad_mv1 (a, b, c) AS SELECT dept, amt FROM sales`)
	w7MatViewWantSQLState(t, err, "42601", "more column names than columns")
	_, err = db.Exec(`CREATE MATERIALIZED VIEW bad_mv2 (a, a) AS SELECT dept, amt FROM sales`)
	w7MatViewWantSQLState(t, err, "42701", `column "a" specified more than once`)

	// DROP and DROP IF EXISTS.
	w7MatViewMustExec(t, db, `DROP MATERIALIZED VIEW dept_totals`)
	w7MatViewMustExec(t, db, `DROP MATERIALIZED VIEW IF EXISTS dept_totals`)
	_, err = db.Exec(`DROP MATERIALIZED VIEW dept_totals`)
	w7MatViewWantSQLState(t, err, "42P01", `materialized view "dept_totals" does not exist`)
}

func TestMatViewDDLW7_WithNoDataAndPopulateLifecycle(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	w7MatViewMustExec(t, db, `CREATE TABLE items (id INT PRIMARY KEY, v INT)`)
	w7MatViewMustExec(t, db, `INSERT INTO items (id, v) VALUES (1, 10), (2, 20)`)

	res := w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv_empty AS SELECT id, v FROM items WITH NO DATA`)
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		t.Fatalf("WITH NO DATA RowsAffected = (%d, %v), want (0, nil)", n, err)
	}

	// Direct SELECT, subquery SELECT, and view-over-matview SELECT must all fail with 55000.
	var dummy int64
	err := db.QueryRow(`SELECT COUNT(*) FROM mv_empty`).Scan(&dummy)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_empty" has not been populated`)

	err = db.QueryRow(`SELECT COUNT(*) FROM items WHERE id IN (SELECT id FROM mv_empty)`).Scan(&dummy)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_empty" has not been populated`)

	w7MatViewMustExec(t, db, `CREATE VIEW v_over_mv AS SELECT id FROM mv_empty`)
	err = db.QueryRow(`SELECT COUNT(*) FROM v_over_mv`).Scan(&dummy)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_empty" has not been populated`)

	// CONCURRENTLY on unpopulated matview or combined with WITH NO DATA fails closed.
	_, err = db.Exec(`REFRESH MATERIALIZED VIEW CONCURRENTLY mv_empty`)
	w7MatViewWantSQLState(t, err, "0A000", "not populated")
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL, got %v", err)
	}
	_, err = db.Exec(`REFRESH MATERIALIZED VIEW CONCURRENTLY mv_empty WITH NO DATA`)
	w7MatViewWantSQLState(t, err, "0A000", "cannot be used together")

	// Populate via REFRESH WITH DATA -> now SELECT succeeds.
	w7MatViewMustExec(t, db, `REFRESH MATERIALIZED VIEW mv_empty WITH DATA`)
	if got := w7MatViewQueryInt(t, db, `SELECT SUM(v) FROM mv_empty`); got != 30 {
		t.Fatalf("SUM(v) after populate = %d, want 30", got)
	}

	// Unpopulate via REFRESH WITH NO DATA -> SELECT fails with 55000 again.
	w7MatViewMustExec(t, db, `REFRESH MATERIALIZED VIEW mv_empty WITH NO DATA`)
	err = db.QueryRow(`SELECT COUNT(*) FROM mv_empty`).Scan(&dummy)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_empty" has not been populated`)
}

func TestMatViewDDLW7_FailClosedDirectDMLAndWrongObjectType(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	w7MatViewMustExec(t, db, `CREATE TABLE base_t (id INT PRIMARY KEY, name TEXT)`)
	w7MatViewMustExec(t, db, `INSERT INTO base_t (id, name) VALUES (1, 'a')`)
	w7MatViewMustExec(t, db, `CREATE VIEW reg_v AS SELECT id, name FROM base_t`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv_ro AS SELECT id, name FROM base_t`)

	for _, q := range []string{
		`INSERT INTO mv_ro (id, name) VALUES (2, 'b')`,
		`UPDATE mv_ro SET name = 'z' WHERE id = 1`,
		`DELETE FROM mv_ro WHERE id = 1`,
	} {
		_, err := db.Exec(q)
		w7MatViewWantSQLState(t, err, "42809", `cannot change materialized view "mv_ro"`)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: expected errors.Is(err, ErrUnsupportedSQL), got %v", q, err)
		}
	}

	// DML RETURNING via Query also fails closed.
	var id int64
	err := db.QueryRow(`INSERT INTO mv_ro (id, name) VALUES (3, 'c') RETURNING id`).Scan(&id)
	w7MatViewWantSQLState(t, err, "42809", `cannot change materialized view "mv_ro"`)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("INSERT RETURNING: expected ErrUnsupportedSQL, got %v", err)
	}

	// DROP TABLE / TRUNCATE on a matview fail with 42809.
	_, err = db.Exec(`DROP TABLE mv_ro`)
	w7MatViewWantSQLState(t, err, "42809", `"mv_ro" is not a table`)
	_, err = db.Exec(`TRUNCATE TABLE mv_ro`)
	w7MatViewWantSQLState(t, err, "42809", `"mv_ro" is not a table`)

	// REFRESH / DROP MATERIALIZED VIEW on regular table or regular view fail with 42809.
	for _, q := range []string{
		`REFRESH MATERIALIZED VIEW base_t`,
		`DROP MATERIALIZED VIEW base_t`,
		`REFRESH MATERIALIZED VIEW reg_v`,
		`DROP MATERIALIZED VIEW reg_v`,
	} {
		_, err := db.Exec(q)
		w7MatViewWantSQLState(t, err, "42809", "is not a materialized view")
	}
}

func TestMatViewDDLW7_MultiDropAndCascadeRestrict(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	w7MatViewMustExec(t, db, `CREATE TABLE nums (n INT PRIMARY KEY)`)
	w7MatViewMustExec(t, db, `INSERT INTO nums (n) VALUES (1), (2), (3)`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv1 AS SELECT n FROM nums`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv2 AS SELECT n * 2 AS n2 FROM mv1`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv3 AS SELECT n FROM nums`)

	// RESTRICT (explicit and implicit) refuses to drop mv1 while mv2 depends on it.
	_, err := db.Exec(`DROP MATERIALIZED VIEW mv1`)
	w7MatViewWantSQLState(t, err, "2BP01", `cannot drop materialized view "mv1"`)
	_, err = db.Exec(`DROP MATERIALIZED VIEW mv1 RESTRICT`)
	w7MatViewWantSQLState(t, err, "2BP01", `cannot drop materialized view "mv1"`)

	// CASCADE drops mv1 and dependent mv2, leaving mv3 intact.
	w7MatViewMustExec(t, db, `DROP MATERIALIZED VIEW mv1 CASCADE`)
	_, err = db.Exec(`DROP MATERIALIZED VIEW mv2`)
	w7MatViewWantSQLState(t, err, "42P01", `materialized view "mv2" does not exist`)
	if got := w7MatViewQueryInt(t, db, `SELECT COUNT(*) FROM mv3`); got != 3 {
		t.Fatalf("mv3 count = %d, want 3", got)
	}

	// Multi-target DROP with IF EXISTS.
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv4 AS SELECT n FROM nums`)
	w7MatViewMustExec(t, db, `DROP MATERIALIZED VIEW IF EXISTS mv3, missing_mv, mv4`)
	_, err = db.Exec(`DROP MATERIALIZED VIEW mv4`)
	w7MatViewWantSQLState(t, err, "42P01", `materialized view "mv4" does not exist`)
}

func TestMatViewDDLW7_PersistenceAcrossReopen(t *testing.T) {
	dir := t.TempDir()

	db1, cleanup1 := w7MatViewOpenDB(t, dir)
	w7MatViewMustExec(t, db1, `CREATE TABLE metrics (id INT PRIMARY KEY, val INT)`)
	w7MatViewMustExec(t, db1, `INSERT INTO metrics (id, val) VALUES (1, 10), (2, 25)`)
	w7MatViewMustExec(t, db1, `CREATE MATERIALIZED VIEW mv_pop (metric_sum) AS SELECT SUM(val) FROM metrics`)
	w7MatViewMustExec(t, db1, `CREATE MATERIALIZED VIEW mv_unpop AS SELECT id, val FROM metrics WITH NO DATA`)
	if got := w7MatViewQueryInt(t, db1, `SELECT metric_sum FROM mv_pop`); got != 35 {
		t.Fatalf("before reopen mv_pop = %d, want 35", got)
	}
	cleanup1()

	// Reopen DB from same directory and verify catalog + data + guards persisted.
	db2, cleanup2 := w7MatViewOpenDB(t, dir)
	defer cleanup2()

	if got := w7MatViewQueryInt(t, db2, `SELECT metric_sum FROM mv_pop`); got != 35 {
		t.Fatalf("after reopen mv_pop = %d, want 35", got)
	}
	var dummy int64
	err := db2.QueryRow(`SELECT COUNT(*) FROM mv_unpop`).Scan(&dummy)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_unpop" has not been populated`)

	// Direct DML still rejected after reopen.
	_, err = db2.Exec(`DELETE FROM mv_pop`)
	w7MatViewWantSQLState(t, err, "42809", `cannot change materialized view "mv_pop"`)

	// Mutate base table and refresh both materialized views after reopen.
	w7MatViewMustExec(t, db2, `INSERT INTO metrics (id, val) VALUES (3, 15)`)
	w7MatViewMustExec(t, db2, `REFRESH MATERIALIZED VIEW mv_pop`)
	w7MatViewMustExec(t, db2, `REFRESH MATERIALIZED VIEW mv_unpop`)

	if got := w7MatViewQueryInt(t, db2, `SELECT metric_sum FROM mv_pop`); got != 50 {
		t.Fatalf("after reopen+refresh mv_pop = %d, want 50", got)
	}
	if got := w7MatViewQueryInt(t, db2, `SELECT COUNT(*) FROM mv_unpop`); got != 3 {
		t.Fatalf("after reopen+refresh mv_unpop count = %d, want 3", got)
	}
}

func TestMatViewDDLW7_FailedRefreshPreservesExistingSnapshot(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	w7MatViewMustExec(t, db, `CREATE TABLE uniq_src (id INT PRIMARY KEY, code TEXT)`)
	w7MatViewMustExec(t, db, `INSERT INTO uniq_src (id, code) VALUES (1, 'a'), (2, 'b')`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv_uniq AS SELECT code FROM uniq_src`)
	w7MatViewMustExec(t, db, `CREATE UNIQUE INDEX idx_mv_uniq_code ON mv_uniq (code)`)

	if got := w7MatViewQueryInt(t, db, `SELECT COUNT(*) FROM mv_uniq`); got != 2 {
		t.Fatalf("initial mv_uniq count = %d, want 2", got)
	}

	// Introduce a duplicate key in the source table so REFRESH violates the unique index.
	w7MatViewMustExec(t, db, `INSERT INTO uniq_src (id, code) VALUES (3, 'a')`)
	if _, err := db.Exec(`REFRESH MATERIALIZED VIEW mv_uniq`); err == nil {
		t.Fatalf("expected REFRESH MATERIALIZED VIEW to fail on unique index violation, got nil")
	}

	// Original snapshot must remain intact (not cleared/empty).
	if got := w7MatViewQueryInt(t, db, `SELECT COUNT(*) FROM mv_uniq`); got != 2 {
		t.Fatalf("mv_uniq count after failed refresh = %d, want 2", got)
	}

	// Once duplicate is resolved, REFRESH succeeds with the updated snapshot.
	w7MatViewMustExec(t, db, `DELETE FROM uniq_src WHERE id = 3`)
	w7MatViewMustExec(t, db, `INSERT INTO uniq_src (id, code) VALUES (4, 'c')`)
	w7MatViewMustExec(t, db, `REFRESH MATERIALIZED VIEW mv_uniq`)
	if got := w7MatViewQueryInt(t, db, `SELECT COUNT(*) FROM mv_uniq`); got != 3 {
		t.Fatalf("mv_uniq count after successful refresh = %d, want 3", got)
	}
}

func TestMatViewDDLW7_CascadeTransitiveThroughViews(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	w7MatViewMustExec(t, db, `CREATE TABLE base_chain (id INT PRIMARY KEY)`)
	w7MatViewMustExec(t, db, `INSERT INTO base_chain (id) VALUES (1), (2)`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv_root AS SELECT id FROM base_chain`)
	w7MatViewMustExec(t, db, `CREATE VIEW v1_chain AS SELECT id FROM mv_root`)
	w7MatViewMustExec(t, db, `CREATE VIEW v2_chain AS SELECT id FROM v1_chain`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv_leaf AS SELECT id FROM v1_chain`)

	// Default RESTRICT blocks drop while dependent views exist.
	_, err := db.Exec(`DROP MATERIALIZED VIEW mv_root`)
	w7MatViewWantSQLState(t, err, "2BP01", `cannot drop materialized view "mv_root"`)

	// CASCADE drops mv_root, v1_chain, v2_chain, and mv_leaf transitively.
	w7MatViewMustExec(t, db, `DROP MATERIALIZED VIEW mv_root CASCADE`)

	_, err = db.Exec(`DROP MATERIALIZED VIEW mv_leaf`)
	w7MatViewWantSQLState(t, err, "42P01", `materialized view "mv_leaf" does not exist`)
	if _, err := db.Exec(`DROP VIEW v1_chain`); err == nil {
		t.Fatalf("expected v1_chain to be dropped by CASCADE")
	}
	if _, err := db.Exec(`DROP VIEW v2_chain`); err == nil {
		t.Fatalf("expected v2_chain to be dropped by CASCADE")
	}
}

func TestMatViewDDLW7_UnpopulatedInMultiDMLTableFuncAndShadowingCTE(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	w7MatViewMustExec(t, db, `CREATE TABLE dml_src (id INT PRIMARY KEY, v INT)`)
	w7MatViewMustExec(t, db, `CREATE TABLE dml_dst (id INT PRIMARY KEY, v INT)`)
	w7MatViewMustExec(t, db, `INSERT INTO dml_src (id, v) VALUES (1, 10)`)
	w7MatViewMustExec(t, db, `INSERT INTO dml_dst (id, v) VALUES (1, 1)`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv_unpop_dml AS SELECT id, v FROM dml_src WITH NO DATA`)

	// UPDATE ... FROM unpopulated matview -> 55000.
	_, err := db.Exec(`UPDATE dml_dst SET v = m.v FROM mv_unpop_dml AS m WHERE dml_dst.id = m.id`)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_unpop_dml" has not been populated`)

	// DELETE ... USING unpopulated matview -> 55000.
	_, err = db.Exec(`DELETE FROM dml_dst USING mv_unpop_dml WHERE dml_dst.id = mv_unpop_dml.id`)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_unpop_dml" has not been populated`)

	// Table function argument referencing unpopulated matview -> 55000.
	var dummy int64
	err = db.QueryRow(`SELECT COUNT(*) FROM generate_series(1, (SELECT COUNT(*) FROM mv_unpop_dml))`).Scan(&dummy)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_unpop_dml" has not been populated`)

	// Nonrecursive CTE shadowing the matview name still references the underlying unpopulated matview -> 55000.
	err = db.QueryRow(`WITH mv_unpop_dml AS (SELECT id FROM mv_unpop_dml) SELECT COUNT(*) FROM mv_unpop_dml`).Scan(&dummy)
	w7MatViewWantSQLState(t, err, "55000", `materialized view "mv_unpop_dml" has not been populated`)
}

func TestMatViewDDLW7_UserFunctionExpansionOnCreateAndRefresh(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	w7MatViewMustExec(t, db, `CREATE TABLE fn_src (id INT PRIMARY KEY, v INT)`)
	w7MatViewMustExec(t, db, `INSERT INTO fn_src (id, v) VALUES (1, 5), (2, 10)`)
	w7MatViewMustExec(t, db, `CREATE FUNCTION w7_mv_double(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $1 * 2 $$`)
	w7MatViewMustExec(t, db, `CREATE MATERIALIZED VIEW mv_fn AS SELECT id, w7_mv_double(v) AS dv FROM fn_src`)

	if got := w7MatViewQueryInt(t, db, `SELECT SUM(dv) FROM mv_fn`); got != 30 {
		t.Fatalf("initial SUM(dv) = %d, want 30", got)
	}

	w7MatViewMustExec(t, db, `INSERT INTO fn_src (id, v) VALUES (3, 7)`)
	w7MatViewMustExec(t, db, `REFRESH MATERIALIZED VIEW mv_fn`)
	if got := w7MatViewQueryInt(t, db, `SELECT SUM(dv) FROM mv_fn`); got != 44 {
		t.Fatalf("refreshed SUM(dv) = %d, want 44", got)
	}
}

func TestMatViewDDLW7_SearchPathAndDropSchemaCascade(t *testing.T) {
	db, cleanup := w7MatViewOpenDB(t, t.TempDir())
	defer cleanup()

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	mustExec := func(q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	queryInt := func(q string) int64 {
		t.Helper()
		var got int64
		if err := conn.QueryRowContext(ctx, q).Scan(&got); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return got
	}

	mustExec(`CREATE SCHEMA mv_s`)
	mustExec(`SET search_path TO mv_s`)
	mustExec(`CREATE TABLE src (id INT PRIMARY KEY, v INT)`)
	mustExec(`INSERT INTO src (id, v) VALUES (1, 10)`)
	mustExec(`CREATE MATERIALIZED VIEW mv_sp AS SELECT id, v FROM src`)
	if got := queryInt(`SELECT SUM(v) FROM mv_sp`); got != 10 {
		t.Fatalf("initial mv_sp sum = %d, want 10", got)
	}

	// Switch search_path back to public; REFRESH must still resolve mv_s.src via persisted creation-time search_path.
	mustExec(`SET search_path TO public`)
	mustExec(`INSERT INTO mv_s.src (id, v) VALUES (2, 25)`)
	mustExec(`REFRESH MATERIALIZED VIEW mv_s.mv_sp`)
	if got := queryInt(`SELECT SUM(v) FROM mv_s.mv_sp`); got != 35 {
		t.Fatalf("refreshed mv_s.mv_sp sum = %d, want 35", got)
	}

	// DROP SCHEMA CASCADE must drop both backing collection and matview catalog entry.
	mustExec(`DROP SCHEMA mv_s CASCADE`)
	mustExec(`CREATE SCHEMA mv_s`)
	mustExec(`CREATE TABLE mv_s.mv_sp (id INT PRIMARY KEY)`)
	mustExec(`INSERT INTO mv_s.mv_sp (id) VALUES (99)`)
	if got := queryInt(`SELECT id FROM mv_s.mv_sp`); got != 99 {
		t.Fatalf("recreated table mv_s.mv_sp id = %d, want 99", got)
	}
}
