package sql_test

import (
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7TriggersOpenDBAtDir(t *testing.T, dir string) (*stdsql.DB, func()) {
	t.Helper()
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("stdsql.Open: %v", err)
	}
	return db, func() {
		_ = db.Close()
	}
}

func w7TriggersOpenDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	return w7TriggersOpenDBAtDir(t, filepath.Join(t.TempDir(), "db"))
}

func w7TriggersMustExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func w7TriggersQueryInt(t *testing.T, db *stdsql.DB, q string, args ...any) int64 {
	t.Helper()
	var v int64
	if err := db.QueryRow(q, args...).Scan(&v); err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	return v
}

func w7TriggersWantSQLState(t *testing.T, db *stdsql.DB, q, wantCode string) {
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

func w7TriggersWantUnsupported(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	_, err := db.Exec(q)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("exec %q: want ErrUnsupportedSQL, got %v", q, err)
	}
}

func TestTriggersDDL_W7_CreateFireReplaceDrop(t *testing.T) {
	db, cleanup := w7TriggersOpenDB(t)
	defer cleanup()

	w7TriggersMustExec(t, db, `CREATE TABLE items (id INT PRIMARY KEY, name TEXT, val INT)`)
	w7TriggersMustExec(t, db, `CREATE TABLE audit_log (msg TEXT)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION scalar_fn() RETURNS INT AS $$ SELECT 1 $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_ins() RETURNS TRIGGER AS $$ INSERT INTO audit_log (msg) VALUES ('ins'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_ins2() RETURNS TRIGGER AS $$ INSERT INTO audit_log (msg) VALUES ('ins2'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_upd() RETURNS TRIGGER AS $$ INSERT INTO audit_log (msg) VALUES ('upd'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_del() RETURNS TRIGGER AS $$ INSERT INTO audit_log (msg) VALUES ('del'); $$ LANGUAGE SQL`)

	// Calling a RETURNS TRIGGER function directly must fail with 0A000.
	var dummy int64
	err := db.QueryRow(`SELECT log_ins()`).Scan(&dummy)
	var se *tdbsql.SQLStateError
	if !errors.As(err, &se) || se.Code != "0A000" {
		t.Fatalf("SELECT log_ins(): want SQLSTATE 0A000, got %v", err)
	}

	// Validation errors on CREATE TRIGGER.
	w7TriggersWantSQLState(t, db, `CREATE TRIGGER t_bad AFTER INSERT ON missing_tbl EXECUTE FUNCTION log_ins()`, "42P01")
	w7TriggersWantSQLState(t, db, `CREATE TRIGGER t_bad AFTER INSERT ON items EXECUTE FUNCTION missing_fn()`, "42883")
	w7TriggersWantSQLState(t, db, `CREATE TRIGGER t_bad AFTER INSERT ON items EXECUTE FUNCTION scalar_fn()`, "42809")

	// Register triggers.
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_ins AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION log_ins()`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_upd BEFORE UPDATE OF val ON items FOR EACH ROW EXECUTE PROCEDURE log_upd()`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_del AFTER DELETE ON items FOR EACH STATEMENT EXECUTE FUNCTION log_del()`)

	// Duplicate without OR REPLACE fails with 42710.
	w7TriggersWantSQLState(t, db, `CREATE TRIGGER trg_ins AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION log_ins2()`, "42710")

	// _treedb_sql_triggers must not leak into SHOW TABLES.
	rows, err := db.Query(`SHOW TABLES`)
	if err != nil {
		t.Fatalf("SHOW TABLES: %v", err)
	}
	for rows.Next() {
		var tbl string
		var c2, c3, c4, c5, c6 any
		if err := rows.Scan(&tbl, &c2, &c3, &c4, &c5, &c6); err != nil {
			t.Fatalf("scan SHOW TABLES: %v", err)
		}
		if tbl == "_treedb_sql_triggers" {
			t.Fatalf("internal collection _treedb_sql_triggers leaked into SHOW TABLES")
		}
	}
	_ = rows.Close()

	// INSERT 2 rows -> FOR EACH ROW fires twice.
	w7TriggersMustExec(t, db, `INSERT INTO items (id, name, val) VALUES (1, 'a', 10), (2, 'b', 20)`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM audit_log WHERE msg = 'ins'`); got != 2 {
		t.Fatalf("after 2-row insert: got %d ins audit rows, want 2", got)
	}

	// UPDATE non-watched column (name) -> UPDATE OF val trigger does NOT fire.
	w7TriggersMustExec(t, db, `UPDATE items SET name = 'a2' WHERE id = 1`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM audit_log WHERE msg = 'upd'`); got != 0 {
		t.Fatalf("after non-watched column update: got %d upd audit rows, want 0", got)
	}

	// UPDATE watched column (val) matching 2 rows -> fires twice.
	w7TriggersMustExec(t, db, `UPDATE items SET val = 99`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM audit_log WHERE msg = 'upd'`); got != 2 {
		t.Fatalf("after 2-row val update: got %d upd audit rows, want 2", got)
	}

	// UPDATE watched column matching 0 rows -> BEFORE FOR EACH ROW fires 0 times.
	w7TriggersMustExec(t, db, `UPDATE items SET val = 100 WHERE id = 999`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM audit_log WHERE msg = 'upd'`); got != 2 {
		t.Fatalf("after 0-row val update: got %d upd audit rows, want 2", got)
	}

	// DELETE 2 rows -> FOR EACH STATEMENT fires once.
	w7TriggersMustExec(t, db, `DELETE FROM items`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM audit_log WHERE msg = 'del'`); got != 1 {
		t.Fatalf("after 2-row delete: got %d del audit rows, want 1", got)
	}

	// DELETE 0 rows -> FOR EACH STATEMENT still fires once.
	w7TriggersMustExec(t, db, `DELETE FROM items WHERE id = 999`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM audit_log WHERE msg = 'del'`); got != 2 {
		t.Fatalf("after 0-row delete: got %d del audit rows, want 2", got)
	}

	// CREATE OR REPLACE TRIGGER swaps function cleanly.
	w7TriggersMustExec(t, db, `CREATE OR REPLACE TRIGGER trg_ins AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION log_ins2()`)
	w7TriggersMustExec(t, db, `INSERT INTO items (id, name, val) VALUES (3, 'c', 30)`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM audit_log WHERE msg = 'ins2'`); got != 1 {
		t.Fatalf("after OR REPLACE trigger insert: got %d ins2 audit rows, want 1", got)
	}

	// DROP TRIGGER stops firing; missing drops behave per IF EXISTS.
	w7TriggersMustExec(t, db, `DROP TRIGGER trg_ins ON items RESTRICT`)
	w7TriggersMustExec(t, db, `INSERT INTO items (id, name, val) VALUES (4, 'd', 40)`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM audit_log WHERE msg = 'ins2'`); got != 1 {
		t.Fatalf("after DROP TRIGGER insert: got %d ins2 audit rows, want 1", got)
	}
	w7TriggersWantSQLState(t, db, `DROP TRIGGER trg_ins ON items`, "42704")
	w7TriggersMustExec(t, db, `DROP TRIGGER IF EXISTS trg_ins ON items CASCADE`)
	w7TriggersWantSQLState(t, db, `DROP TRIGGER ghost ON missing_tbl`, "42P01")
	w7TriggersMustExec(t, db, `DROP TRIGGER IF EXISTS ghost ON missing_tbl`)
}

func TestTriggersDDL_W7_MultiEventOrderAndReturning(t *testing.T) {
	db, cleanup := w7TriggersOpenDB(t)
	defer cleanup()

	w7TriggersMustExec(t, db, `CREATE TABLE src (id INT PRIMARY KEY, v INT)`)
	w7TriggersMustExec(t, db, `CREATE TABLE event_log (ev TEXT)`)
	w7TriggersMustExec(t, db, `CREATE TABLE order_state (k TEXT PRIMARY KEY, n INT)`)
	w7TriggersMustExec(t, db, `INSERT INTO order_state (k, n) VALUES ('last', 0)`)

	w7TriggersMustExec(t, db, `CREATE FUNCTION bump_multi() RETURNS TRIGGER AS $$
		INSERT INTO event_log (ev) VALUES ('hit');
		SELECT 1;
	$$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION step_a() RETURNS TRIGGER AS $$ UPDATE order_state SET n = 1 WHERE k = 'last'; $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION step_b() RETURNS TRIGGER AS $$ UPDATE order_state SET n = 2 WHERE k = 'last'; $$ LANGUAGE SQL`)

	// Default level (omitting FOR EACH ...) is FOR EACH STATEMENT.
	w7TriggersMustExec(t, db, `CREATE TRIGGER multi_ev AFTER INSERT OR UPDATE OR DELETE ON src EXECUTE FUNCTION bump_multi('arg1', 42)`)
	// Register b before a to verify alphabetical execution order (a_first -> b_second, so b_second runs last and sets n = 2).
	w7TriggersMustExec(t, db, `CREATE TRIGGER b_second AFTER INSERT ON src FOR EACH STATEMENT EXECUTE FUNCTION step_b()`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER a_first AFTER INSERT ON src FOR EACH STATEMENT EXECUTE FUNCTION step_a()`)

	// INSERT ... RETURNING should also fire triggers.
	var retID int64
	if err := db.QueryRow(`INSERT INTO src (id, v) VALUES (1, 10) RETURNING id`).Scan(&retID); err != nil || retID != 1 {
		t.Fatalf("INSERT RETURNING = (%d, %v), want (1, nil)", retID, err)
	}
	w7TriggersMustExec(t, db, `UPDATE src SET v = 20 WHERE id = 1`)
	w7TriggersMustExec(t, db, `DELETE FROM src WHERE id = 1`)

	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM event_log`); got != 3 {
		t.Fatalf("multi_ev count = %d, want 3", got)
	}
	// Alphabetical order: a_first sets 1, then b_second sets 2.
	if got := w7TriggersQueryInt(t, db, `SELECT n FROM order_state WHERE k = 'last'`); got != 2 {
		t.Fatalf("alphabetical order final state = %d, want 2", got)
	}
}

func TestTriggersDDL_W7_TransactionRollback(t *testing.T) {
	db, cleanup := w7TriggersOpenDB(t)
	defer cleanup()

	w7TriggersMustExec(t, db, `CREATE TABLE accounts (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db, `CREATE TABLE log (msg TEXT)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_acct() RETURNS TRIGGER AS $$ INSERT INTO log (msg) VALUES ('acct'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_acct AFTER INSERT ON accounts FOR EACH ROW EXECUTE FUNCTION log_acct()`)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO accounts (id) VALUES (1)`); err != nil {
		t.Fatalf("tx insert: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM log`); got != 0 {
		t.Fatalf("after rollback: got %d log rows, want 0", got)
	}

	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("begin 2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO accounts (id) VALUES (2)`); err != nil {
		t.Fatalf("tx2 insert: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM log`); got != 1 {
		t.Fatalf("after commit: got %d log rows, want 1", got)
	}
}

func TestTriggersDDL_W7_RecursionDepthGuard(t *testing.T) {
	db, cleanup := w7TriggersOpenDB(t)
	defer cleanup()

	w7TriggersMustExec(t, db, `CREATE TABLE loop_tbl (v INT)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION self_loop() RETURNS TRIGGER AS $$ INSERT INTO loop_tbl (v) VALUES (1); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_loop AFTER INSERT ON loop_tbl FOR EACH ROW EXECUTE FUNCTION self_loop()`)

	w7TriggersWantSQLState(t, db, `INSERT INTO loop_tbl (v) VALUES (1)`, "54001")
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM loop_tbl`); got != 0 {
		t.Fatalf("after recursive trigger failure: got %d rows, want 0 (rolled back)", got)
	}
}

func TestTriggersDDL_W7_FailClosedUnsupported(t *testing.T) {
	db, cleanup := w7TriggersOpenDB(t)
	defer cleanup()

	w7TriggersMustExec(t, db, `CREATE TABLE t (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION noop_trg() RETURNS TRIGGER AS $$ SELECT 1; $$ LANGUAGE SQL`)

	cases := []string{
		`CREATE FUNCTION pl_trg() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql`,
		`CREATE FUNCTION c_trg() RETURNS TRIGGER AS 'mylib', 'fn' LANGUAGE C`,
		`CREATE TRIGGER t_io INSTEAD OF INSERT ON t FOR EACH ROW EXECUTE FUNCTION noop_trg()`,
		`CREATE CONSTRAINT TRIGGER t_ct AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION noop_trg()`,
		`CREATE OR REPLACE CONSTRAINT TRIGGER t_ct2 AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION noop_trg()`,
		`CREATE TRIGGER t_ref AFTER INSERT ON t REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION noop_trg()`,
		`CREATE TRIGGER t_when AFTER INSERT ON t FOR EACH ROW WHEN (1 = 1) EXECUTE FUNCTION noop_trg()`,
		`CREATE TRIGGER t_trunc AFTER TRUNCATE ON t FOR EACH STATEMENT EXECUTE FUNCTION noop_trg()`,
	}
	for _, q := range cases {
		w7TriggersWantUnsupported(t, db, q)
	}
}

func TestTriggersDDL_W7_CloseReopenPersistence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")

	// Session 1: create table, trigger function, trigger, and fire once.
	db1, cleanup1 := w7TriggersOpenDBAtDir(t, dir)
	w7TriggersMustExec(t, db1, `CREATE TABLE docs (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db1, `CREATE TABLE docs_audit (tag TEXT)`)
	w7TriggersMustExec(t, db1, `CREATE FUNCTION audit_doc() RETURNS TRIGGER AS $$ INSERT INTO docs_audit (tag) VALUES ('seen'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db1, `CREATE TRIGGER trg_docs AFTER INSERT ON docs FOR EACH ROW EXECUTE FUNCTION audit_doc()`)
	w7TriggersMustExec(t, db1, `INSERT INTO docs (id) VALUES (1)`)
	if got := w7TriggersQueryInt(t, db1, `SELECT COUNT(*) FROM docs_audit`); got != 1 {
		t.Fatalf("session 1 audit count = %d, want 1", got)
	}
	cleanup1()

	// Session 2: reopen same directory and verify trigger still fires.
	db2, cleanup2 := w7TriggersOpenDBAtDir(t, dir)
	defer cleanup2()

	w7TriggersMustExec(t, db2, `INSERT INTO docs (id) VALUES (2)`)
	if got := w7TriggersQueryInt(t, db2, `SELECT COUNT(*) FROM docs_audit`); got != 2 {
		t.Fatalf("session 2 audit count = %d, want 2", got)
	}

	// Dropping the table cleans up its triggers when recreated.
	w7TriggersMustExec(t, db2, `DROP TABLE docs`)
	w7TriggersMustExec(t, db2, `CREATE TABLE docs (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db2, `INSERT INTO docs (id) VALUES (3)`)
	if got := w7TriggersQueryInt(t, db2, `SELECT COUNT(*) FROM docs_audit`); got != 2 {
		t.Fatalf("after drop+recreate table audit count = %d, want 2", got)
	}
}

func TestTriggersDDL_W7_CodexRegressions(t *testing.T) {
	db, cleanup := w7TriggersOpenDB(t)
	defer cleanup()

	// 1 & 6: Single-statement body without trailing ';' AND calling a registered SQL helper function.
	w7TriggersMustExec(t, db, `CREATE FUNCTION w7_tag(s TEXT) RETURNS TEXT AS $$ SELECT 'tag:' || s $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE TABLE helper_src (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db, `CREATE TABLE helper_log (msg TEXT)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_with_helper() RETURNS TRIGGER AS $$ INSERT INTO helper_log (msg) VALUES (w7_tag('ok')) $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_helper AFTER INSERT ON helper_src FOR EACH ROW EXECUTE FUNCTION log_with_helper()`)
	w7TriggersMustExec(t, db, `INSERT INTO helper_src (id) VALUES (1)`)
	var helperMsg string
	if err := db.QueryRow(`SELECT msg FROM helper_log`).Scan(&helperMsg); err != nil || helperMsg != "tag:ok" {
		t.Fatalf("helper trigger msg = (%q, %v), want (%q, nil)", helperMsg, err, "tag:ok")
	}

	// 2: Statement-level savepoint rollback on failing AFTER trigger inside explicit transaction.
	w7TriggersMustExec(t, db, `CREATE TABLE sp_base (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db, `CREATE TABLE sp_before (id INT)`)
	w7TriggersMustExec(t, db, `CREATE TABLE sp_fail (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db, `INSERT INTO sp_fail (id) VALUES (1)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION sp_log_before() RETURNS TRIGGER AS $$ INSERT INTO sp_before (id) VALUES (1); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION sp_fail_after() RETURNS TRIGGER AS $$ INSERT INTO sp_fail (id) VALUES (1); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER sp_trg_b BEFORE INSERT ON sp_base FOR EACH ROW EXECUTE FUNCTION sp_log_before()`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER sp_trg_a AFTER INSERT ON sp_base FOR EACH ROW EXECUTE FUNCTION sp_fail_after()`)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO sp_fail (id) VALUES (2)`); err != nil {
		t.Fatalf("tx setup insert: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO sp_base (id) VALUES (10)`); err == nil {
		t.Fatalf("expected AFTER trigger PK violation error")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit after failed statement: %v", err)
	}
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM sp_base`); got != 0 {
		t.Fatalf("sp_base rows = %d, want 0 (statement rolled back)", got)
	}
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM sp_before`); got != 0 {
		t.Fatalf("sp_before rows = %d, want 0 (BEFORE trigger rolled back)", got)
	}
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM sp_fail`); got != 2 {
		t.Fatalf("sp_fail rows = %d, want 2 (prior tx write preserved)", got)
	}

	// 3: INSERT ... SELECT (including RETURNING) materializes rows before BEFORE INSERT FOR EACH ROW.
	w7TriggersMustExec(t, db, `CREATE TABLE ins_src (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db, `INSERT INTO ins_src (id) VALUES (1), (2), (3)`)
	w7TriggersMustExec(t, db, `CREATE TABLE ins_dst (id INT PRIMARY KEY)`)
	w7TriggersMustExec(t, db, `CREATE TABLE ins_before_log (k TEXT)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_ins_b() RETURNS TRIGGER AS $$ INSERT INTO ins_before_log (k) VALUES ('b'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_ins_b BEFORE INSERT ON ins_dst FOR EACH ROW EXECUTE FUNCTION log_ins_b()`)
	rows, err := db.Query(`INSERT INTO ins_dst (id) SELECT id FROM ins_src RETURNING id`)
	if err != nil {
		t.Fatalf("INSERT SELECT RETURNING: %v", err)
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan returning id: %v", err)
		}
	}
	_ = rows.Close()
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM ins_before_log`); got != 3 {
		t.Fatalf("INSERT SELECT RETURNING before-row fires = %d, want 3", got)
	}

	// 4: UPDATE ... FROM and DELETE ... USING count actual joined target rows for BEFORE FOR EACH ROW.
	w7TriggersMustExec(t, db, `CREATE TABLE join_tgt (id INT PRIMARY KEY, v INT)`)
	w7TriggersMustExec(t, db, `CREATE TABLE join_ref (id INT PRIMARY KEY, nv INT)`)
	w7TriggersMustExec(t, db, `INSERT INTO join_tgt (id, v) VALUES (1, 10), (2, 20), (3, 30)`)
	w7TriggersMustExec(t, db, `INSERT INTO join_ref (id, nv) VALUES (1, 100), (3, 300)`)
	w7TriggersMustExec(t, db, `CREATE TABLE join_log (ev TEXT)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_ju() RETURNS TRIGGER AS $$ INSERT INTO join_log (ev) VALUES ('u'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_jd() RETURNS TRIGGER AS $$ INSERT INTO join_log (ev) VALUES ('d'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_ju BEFORE UPDATE ON join_tgt FOR EACH ROW EXECUTE FUNCTION log_ju()`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_jd BEFORE DELETE ON join_tgt FOR EACH ROW EXECUTE FUNCTION log_jd()`)
	w7TriggersMustExec(t, db, `UPDATE join_tgt SET v = join_ref.nv FROM join_ref WHERE join_tgt.id = join_ref.id`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM join_log WHERE ev = 'u'`); got != 2 {
		t.Fatalf("UPDATE FROM before-row fires = %d, want 2", got)
	}
	w7TriggersMustExec(t, db, `DELETE FROM join_tgt USING join_ref WHERE join_tgt.id = join_ref.id`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM join_log WHERE ev = 'd'`); got != 2 {
		t.Fatalf("DELETE USING before-row fires = %d, want 2", got)
	}

	// 5: INSERT ... ON CONFLICT DO UPDATE dispatches UPDATE triggers (not AFTER INSERT ROW triggers) for updated rows.
	w7TriggersMustExec(t, db, `CREATE TABLE upsert_t (id INT PRIMARY KEY, v INT)`)
	w7TriggersMustExec(t, db, `CREATE TABLE upsert_log (ev TEXT)`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_ui() RETURNS TRIGGER AS $$ INSERT INTO upsert_log (ev) VALUES ('ins'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE FUNCTION log_uu() RETURNS TRIGGER AS $$ INSERT INTO upsert_log (ev) VALUES ('upd'); $$ LANGUAGE SQL`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_ui AFTER INSERT ON upsert_t FOR EACH ROW EXECUTE FUNCTION log_ui()`)
	w7TriggersMustExec(t, db, `CREATE TRIGGER trg_uu AFTER UPDATE ON upsert_t FOR EACH ROW EXECUTE FUNCTION log_uu()`)
	w7TriggersMustExec(t, db, `INSERT INTO upsert_t (id, v) VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v`)
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM upsert_log WHERE ev = 'ins'`); got != 1 {
		t.Fatalf("upsert insert path: ins fires = %d, want 1", got)
	}
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM upsert_log WHERE ev = 'upd'`); got != 0 {
		t.Fatalf("upsert insert path: upd fires = %d, want 0", got)
	}
	var retV int64
	if err := db.QueryRow(`INSERT INTO upsert_t (id, v) VALUES (1, 20) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING v`).Scan(&retV); err != nil || retV != 20 {
		t.Fatalf("upsert update RETURNING = (%d, %v), want (20, nil)", retV, err)
	}
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM upsert_log WHERE ev = 'ins'`); got != 1 {
		t.Fatalf("upsert update path: ins fires = %d, want 1", got)
	}
	if got := w7TriggersQueryInt(t, db, `SELECT COUNT(*) FROM upsert_log WHERE ev = 'upd'`); got != 1 {
		t.Fatalf("upsert update path: upd fires = %d, want 1", got)
	}
}
