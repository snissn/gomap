package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"sync"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7DomainOpenDB(t *testing.T, dir string) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w7DomainMustExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func w7DomainWantSQLState(t *testing.T, err error, wantCode, wantSubstr string) {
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

func w7DomainQueryInt(t *testing.T, db *stdsql.DB, q string) int {
	t.Helper()
	var got int
	if err := db.QueryRow(q).Scan(&got); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return got
}

func w7DomainQueryString(t *testing.T, db *stdsql.DB, q string) string {
	t.Helper()
	var got string
	if err := db.QueryRow(q).Scan(&got); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return got
}

func TestDomainDDLW7_CreateCastAndDMLValidation(t *testing.T) {
	db, cleanup := w7DomainOpenDB(t, t.TempDir())
	defer cleanup()

	// Create domains with/without AS, DEFAULT, NOT NULL, named/unnamed CHECK, schema-qualified.
	w7DomainMustExec(t, db, `CREATE DOMAIN pos_int AS INT NOT NULL CHECK (VALUE > 0)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN nullable_pos INT CHECK (VALUE > 0)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN small_pos AS pos_int CHECK (VALUE < 100)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN myschema.label_dom AS TEXT COLLATE "C" DEFAULT 'anon' NOT NULL CONSTRAINT lbl_nonempty CHECK (length(VALUE) > 0)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN chk_not_null AS INT CHECK (VALUE IS NOT NULL)`)

	// Duplicate domain -> 42710.
	_, err := db.Exec(`CREATE DOMAIN pos_int AS INT`)
	w7DomainWantSQLState(t, err, "42710", `type "pos_int" already exists`)

	// Unknown base type -> 42704.
	_, err = db.Exec(`CREATE DOMAIN bad_dom AS no_such_type`)
	w7DomainWantSQLState(t, err, "42704", `type "no_such_type" does not exist`)

	// Valid casts.
	if got := w7DomainQueryInt(t, db, `SELECT 42::pos_int`); got != 42 {
		t.Fatalf("42::pos_int = %d, want 42", got)
	}
	if got := w7DomainQueryInt(t, db, `SELECT CAST('7' AS small_pos)`); got != 7 {
		t.Fatalf("CAST('7' AS small_pos) = %d, want 7", got)
	}
	if got := w7DomainQueryString(t, db, `SELECT 'ok'::myschema.label_dom`); got != "ok" {
		t.Fatalf("'ok'::myschema.label_dom = %q, want ok", got)
	}

	// NULL into nullable CHECK domain passes (SQL 3VL).
	var nullInt stdsql.NullInt64
	if err := db.QueryRow(`SELECT NULL::nullable_pos`).Scan(&nullInt); err != nil || nullInt.Valid {
		t.Fatalf("NULL::nullable_pos: valid=%v err=%v", nullInt.Valid, err)
	}

	// NULL into NOT NULL domain -> 23502.
	var dummy int
	err = db.QueryRow(`SELECT NULL::pos_int`).Scan(&dummy)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")
	err = db.QueryRow(`SELECT NULL::small_pos`).Scan(&dummy)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")

	// NULL into CHECK (VALUE IS NOT NULL) domain -> 23514.
	err = db.QueryRow(`SELECT NULL::chk_not_null`).Scan(&dummy)
	w7DomainWantSQLState(t, err, "23514", "violates check constraint")

	// Failing CHECK on cast -> 23514.
	err = db.QueryRow(`SELECT 0::pos_int`).Scan(&dummy)
	w7DomainWantSQLState(t, err, "23514", "pos_int_check")
	err = db.QueryRow(`SELECT 150::small_pos`).Scan(&dummy)
	w7DomainWantSQLState(t, err, "23514", "small_pos_check")
	var dummyStr string
	err = db.QueryRow(`SELECT ''::myschema.label_dom`).Scan(&dummyStr)
	w7DomainWantSQLState(t, err, "23514", "lbl_nonempty")

	// Table with domain columns: INSERT, DEFAULT, NOT NULL, CHECK, UPDATE.
	w7DomainMustExec(t, db, `CREATE TABLE accounts (id INT PRIMARY KEY, age pos_int, tag myschema.label_dom, score nullable_pos)`)
	w7DomainMustExec(t, db, `INSERT INTO accounts (id, age) VALUES (1, 25)`)
	if got := w7DomainQueryString(t, db, `SELECT tag FROM accounts WHERE id = 1`); got != "anon" {
		t.Fatalf("omitted domain default tag = %q, want anon", got)
	}
	w7DomainMustExec(t, db, `INSERT INTO accounts (id, age, tag, score) VALUES (2, 30, DEFAULT, NULL)`)
	if got := w7DomainQueryString(t, db, `SELECT tag FROM accounts WHERE id = 2`); got != "anon" {
		t.Fatalf("explicit DEFAULT tag = %q, want anon", got)
	}

	// Omitted NOT NULL domain without default -> 23502.
	_, err = db.Exec(`INSERT INTO accounts (id, tag) VALUES (3, 'x')`)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")

	// Explicit NULL into NOT NULL domain -> 23502.
	_, err = db.Exec(`INSERT INTO accounts (id, age, tag) VALUES (3, NULL, 'x')`)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")

	// Violating CHECK on INSERT -> 23514.
	_, err = db.Exec(`INSERT INTO accounts (id, age, tag) VALUES (3, -5, 'x')`)
	w7DomainWantSQLState(t, err, "23514", "pos_int_check")
	_, err = db.Exec(`INSERT INTO accounts (id, age, tag) VALUES (3, 10, '')`)
	w7DomainWantSQLState(t, err, "23514", "lbl_nonempty")

	// Valid and invalid UPDATE.
	w7DomainMustExec(t, db, `UPDATE accounts SET age = 40, tag = 'vip' WHERE id = 1`)
	if got := w7DomainQueryInt(t, db, `SELECT age FROM accounts WHERE id = 1`); got != 40 {
		t.Fatalf("updated age = %d, want 40", got)
	}
	_, err = db.Exec(`UPDATE accounts SET age = 0 WHERE id = 1`)
	w7DomainWantSQLState(t, err, "23514", "pos_int_check")
	_, err = db.Exec(`UPDATE accounts SET age = NULL WHERE id = 1`)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")

	// Dynamic column cast from raw INT table.
	w7DomainMustExec(t, db, `CREATE TABLE raw_nums (id INT PRIMARY KEY, n INT)`)
	w7DomainMustExec(t, db, `INSERT INTO raw_nums (id, n) VALUES (1, 12), (2, -3)`)
	if got := w7DomainQueryInt(t, db, `SELECT n::pos_int FROM raw_nums WHERE id = 1`); got != 12 {
		t.Fatalf("dynamic cast = %d, want 12", got)
	}
	err = db.QueryRow(`SELECT n::pos_int FROM raw_nums WHERE id = 2`).Scan(&dummy)
	w7DomainWantSQLState(t, err, "23514", "pos_int_check")
}

func TestDomainDDLW7_DropDomainAndDependencies(t *testing.T) {
	db, cleanup := w7DomainOpenDB(t, t.TempDir())
	defer cleanup()

	w7DomainMustExec(t, db, `CREATE TYPE mood_d AS ENUM ('ok', 'great')`)
	w7DomainMustExec(t, db, `CREATE DOMAIN base_dom AS INT CHECK (VALUE > 0)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN child_dom AS base_dom CHECK (VALUE < 50)`)
	w7DomainMustExec(t, db, `CREATE TABLE items (id INT PRIMARY KEY, v child_dom)`)
	w7DomainMustExec(t, db, `INSERT INTO items (id, v) VALUES (1, 10)`)

	// Missing domain -> 42704; IF EXISTS -> ok.
	_, err := db.Exec(`DROP DOMAIN no_such_dom`)
	w7DomainWantSQLState(t, err, "42704", `type "no_such_dom" does not exist`)
	w7DomainMustExec(t, db, `DROP DOMAIN IF EXISTS no_such_dom`)

	// DROP DOMAIN on an enum -> 42809 wrong_object_type.
	_, err = db.Exec(`DROP DOMAIN mood_d`)
	w7DomainWantSQLState(t, err, "42809", "is not a domain")

	// RESTRICT blocked by dependent child domain and table column -> 2BP01.
	_, err = db.Exec(`DROP DOMAIN base_dom RESTRICT`)
	w7DomainWantSQLState(t, err, "2BP01", "cannot drop type base_dom")
	_, err = db.Exec(`DROP DOMAIN child_dom`)
	w7DomainWantSQLState(t, err, "2BP01", "cannot drop type child_dom")

	// CASCADE drops child_dom and table column items.v.
	w7DomainMustExec(t, db, `DROP DOMAIN base_dom CASCADE`)
	var dummy int
	if err := db.QueryRow(`SELECT 5::base_dom`).Scan(&dummy); err == nil {
		t.Fatalf("expected cast to dropped domain base_dom to fail")
	}
	if err := db.QueryRow(`SELECT 5::child_dom`).Scan(&dummy); err == nil {
		t.Fatalf("expected cast to cascade-dropped domain child_dom to fail")
	}
	if _, err := db.Exec(`INSERT INTO items (id, v) VALUES (2, 10)`); err == nil {
		t.Fatalf("expected INSERT into cascade-dropped column items.v to fail")
	}

	// Multi-name DROP DOMAIN.
	w7DomainMustExec(t, db, `CREATE DOMAIN d1 AS INT`)
	w7DomainMustExec(t, db, `CREATE DOMAIN d2 AS TEXT`)
	w7DomainMustExec(t, db, `DROP DOMAIN d1, d2`)
}

func TestDomainDDLW7_AlterTypeAddValue(t *testing.T) {
	db, cleanup := w7DomainOpenDB(t, t.TempDir())
	defer cleanup()

	w7DomainMustExec(t, db, `CREATE TYPE stage AS ENUM ('init', 'done')`)
	w7DomainMustExec(t, db, `CREATE TYPE pair_c AS (a INT, b INT)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN stage_dom AS stage NOT NULL`)
	w7DomainMustExec(t, db, `CREATE TABLE jobs (id INT PRIMARY KEY, st stage)`)
	w7DomainMustExec(t, db, `INSERT INTO jobs (id, st) VALUES (1, 'init')`)

	// 'running' not valid before ALTER TYPE.
	_, err := db.Exec(`INSERT INTO jobs (id, st) VALUES (2, 'running')`)
	w7DomainWantSQLState(t, err, "22P02", `invalid input value for enum stage: "running"`)

	// Add values with append, BEFORE, AFTER, and IF NOT EXISTS.
	w7DomainMustExec(t, db, `ALTER TYPE stage ADD VALUE 'archived'`)
	w7DomainMustExec(t, db, `ALTER TYPE stage ADD VALUE 'running' AFTER 'init'`)
	w7DomainMustExec(t, db, `ALTER TYPE stage ADD VALUE 'queued' BEFORE 'running'`)
	w7DomainMustExec(t, db, `ALTER TYPE stage ADD VALUE IF NOT EXISTS 'running'`)

	// Duplicate without IF NOT EXISTS -> 42710.
	_, err = db.Exec(`ALTER TYPE stage ADD VALUE 'running'`)
	w7DomainWantSQLState(t, err, "42710", `enum label "running" already exists`)

	// Non-existent neighbor -> 22023.
	_, err = db.Exec(`ALTER TYPE stage ADD VALUE 'paused' AFTER 'ghost'`)
	w7DomainWantSQLState(t, err, "22023", `"ghost" is not an existing enum label`)

	// Non-existent type -> 42704.
	_, err = db.Exec(`ALTER TYPE no_such_enum ADD VALUE 'x'`)
	w7DomainWantSQLState(t, err, "42704", `type "no_such_enum" does not exist`)

	// Non-enum target (composite or domain) -> 42809.
	_, err = db.Exec(`ALTER TYPE pair_c ADD VALUE 'x'`)
	w7DomainWantSQLState(t, err, "42809", `type "pair_c" is not an enum`)
	_, err = db.Exec(`ALTER TYPE stage_dom ADD VALUE 'x'`)
	w7DomainWantSQLState(t, err, "42809", `type "stage_dom" is not an enum`)

	// Newly added values work in casts, INSERT, UPDATE, and domain over enum.
	for _, lbl := range []string{"queued", "running", "archived"} {
		if got := w7DomainQueryString(t, db, `SELECT '`+lbl+`'::stage`); got != lbl {
			t.Fatalf("cast %s = %q", lbl, got)
		}
		if got := w7DomainQueryString(t, db, `SELECT '`+lbl+`'::stage_dom`); got != lbl {
			t.Fatalf("domain cast %s = %q", lbl, got)
		}
	}
	w7DomainMustExec(t, db, `INSERT INTO jobs (id, st) VALUES (2, 'running')`)
	w7DomainMustExec(t, db, `UPDATE jobs SET st = 'queued' WHERE id = 1`)
	if got := w7DomainQueryString(t, db, `SELECT st FROM jobs WHERE id = 1`); got != "queued" {
		t.Fatalf("updated st = %q, want queued", got)
	}
}

func TestDomainDDLW7_CollateToleranceAndFailClosed(t *testing.T) {
	db, cleanup := w7DomainOpenDB(t, t.TempDir())
	defer cleanup()

	// Supported collations in CREATE TABLE, ALTER TABLE, CREATE INDEX, CREATE TYPE, CREATE DOMAIN, and expressions.
	w7DomainMustExec(t, db, `CREATE TABLE words (
		id INT PRIMARY KEY,
		a TEXT COLLATE "C" NOT NULL,
		b VARCHAR(32) COLLATE "POSIX",
		c TEXT COLLATE "default",
		d TEXT COLLATE pg_catalog."default"
	)`)
	w7DomainMustExec(t, db, `ALTER TABLE words ADD COLUMN e TEXT COLLATE pg_catalog."C"`)
	w7DomainMustExec(t, db, `CREATE INDEX idx_words_a ON words (a COLLATE "C")`)
	w7DomainMustExec(t, db, `CREATE TYPE labeled_t AS (name TEXT COLLATE "C", val INT)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN c_text AS TEXT COLLATE "POSIX" CHECK (VALUE <> '')`)

	w7DomainMustExec(t, db, `INSERT INTO words (id, a, b, c, d, e) VALUES (1, 'beta', 'B', 'c1', 'd1', 'e1'), (2, 'alpha', 'A', 'c2', 'd2', 'e2')`)

	if got := w7DomainQueryString(t, db, `SELECT 'hello' COLLATE "C"`); got != "hello" {
		t.Fatalf("literal COLLATE C = %q, want hello", got)
	}
	if got := w7DomainQueryString(t, db, `SELECT a COLLATE "POSIX" FROM words WHERE a COLLATE "C" = 'alpha'`); got != "alpha" {
		t.Fatalf("WHERE COLLATE C = %q, want alpha", got)
	}
	if got := w7DomainQueryString(t, db, `SELECT a FROM words ORDER BY a COLLATE "C" ASC LIMIT 1`); got != "alpha" {
		t.Fatalf("ORDER BY COLLATE C = %q, want alpha", got)
	}
	if got := w7DomainQueryString(t, db, `SELECT (a || '!') COLLATE pg_catalog."default" FROM words WHERE id = 2`); got != "alpha!" {
		t.Fatalf("expr COLLATE default = %q, want alpha!", got)
	}

	// Unsupported collations fail closed with ErrUnsupportedSQL.
	unsupported := []string{
		`CREATE TABLE bad_col1 (id INT PRIMARY KEY, a TEXT COLLATE "en_US")`,
		`CREATE TABLE bad_col2 (id INT PRIMARY KEY, a TEXT COLLATE "en_US.utf8")`,
		`CREATE DOMAIN bad_col_dom AS TEXT COLLATE "fr_FR"`,
		`SELECT 'abc' COLLATE "und-x-icu"`,
		`SELECT a FROM words ORDER BY a COLLATE "de_DE"`,
		`CREATE TYPE bad_comp_col AS (x TEXT COLLATE "en_US")`,
		`ALTER TYPE stage RENAME TO stage2`,
		`ALTER TYPE stage OWNER TO alice`,
	}
	for _, q := range unsupported {
		_, err := tdbsql.Parse(q)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: got err=%v, want ErrUnsupportedSQL", q, err)
		}
	}
}

func TestDomainDDLW7_CloseReopenPersistence(t *testing.T) {
	dir := t.TempDir()

	// Phase 1: create enum, ALTER TYPE ADD VALUE, create domains, create table, insert rows, close.
	db1, cleanup1 := w7DomainOpenDB(t, dir)
	w7DomainMustExec(t, db1, `CREATE TYPE ticket_state AS ENUM ('new', 'closed')`)
	w7DomainMustExec(t, db1, `ALTER TYPE ticket_state ADD VALUE 'triaged' AFTER 'new'`)
	w7DomainMustExec(t, db1, `ALTER TYPE ticket_state ADD VALUE 'reopened' BEFORE 'closed'`)
	w7DomainMustExec(t, db1, `CREATE DOMAIN positive_qty AS INT DEFAULT 1 NOT NULL CHECK (VALUE > 0)`)
	w7DomainMustExec(t, db1, `CREATE TABLE tickets (id INT PRIMARY KEY, st ticket_state, qty positive_qty)`)
	w7DomainMustExec(t, db1, `INSERT INTO tickets (id, st) VALUES (1, 'triaged')`)
	w7DomainMustExec(t, db1, `INSERT INTO tickets (id, st, qty) VALUES (2, 'reopened', 5)`)
	cleanup1()

	// Phase 2: reopen from same directory and verify everything persists and enforces.
	db2, cleanup2 := w7DomainOpenDB(t, dir)
	defer cleanup2()

	if got := w7DomainQueryString(t, db2, `SELECT st FROM tickets WHERE id = 1`); got != "triaged" {
		t.Fatalf("reopened row 1 st = %q, want triaged", got)
	}
	if got := w7DomainQueryInt(t, db2, `SELECT qty FROM tickets WHERE id = 1`); got != 1 {
		t.Fatalf("reopened row 1 default qty = %d, want 1", got)
	}
	if got := w7DomainQueryString(t, db2, `SELECT 'reopened'::ticket_state`); got != "reopened" {
		t.Fatalf("reopened cast enum = %q, want reopened", got)
	}

	// Domain enforcement survives reopen on casts, INSERT, UPDATE.
	var dummy int
	err := db2.QueryRow(`SELECT NULL::positive_qty`).Scan(&dummy)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")
	err = db2.QueryRow(`SELECT (-1)::positive_qty`).Scan(&dummy)
	w7DomainWantSQLState(t, err, "23514", "positive_qty_check")

	_, err = db2.Exec(`INSERT INTO tickets (id, st, qty) VALUES (3, 'triaged', 0)`)
	w7DomainWantSQLState(t, err, "23514", "positive_qty_check")
	_, err = db2.Exec(`INSERT INTO tickets (id, st, qty) VALUES (3, 'triaged', NULL)`)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")
	_, err = db2.Exec(`UPDATE tickets SET qty = -2 WHERE id = 2`)
	w7DomainWantSQLState(t, err, "23514", "positive_qty_check")
	_, err = db2.Exec(`UPDATE tickets SET st = 'bogus' WHERE id = 2`)
	w7DomainWantSQLState(t, err, "22P02", `invalid input value for enum ticket_state: "bogus"`)

	// Default still applies on new inserts after reopen.
	w7DomainMustExec(t, db2, `INSERT INTO tickets (id, st) VALUES (3, 'closed')`)
	if got := w7DomainQueryInt(t, db2, `SELECT qty FROM tickets WHERE id = 3`); got != 1 {
		t.Fatalf("reopened insert default qty = %d, want 1", got)
	}
}

func TestDomainDDLW7_DocumentEngineOmittedDomainColumns(t *testing.T) {
	db, cleanup := w7DomainOpenDB(t, t.TempDir())
	defer cleanup()

	w7DomainMustExec(t, db, `CREATE DOMAIN doc_pos AS INT NOT NULL CHECK (VALUE > 0)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN doc_tag AS TEXT DEFAULT 'anon' NOT NULL CHECK (length(VALUE) > 0)`)
	w7DomainMustExec(t, db, `CREATE TABLE doc_items (id INT, qty doc_pos, tag doc_tag) ENGINE = document`)

	// Omitted doc_tag receives domain default 'anon'.
	w7DomainMustExec(t, db, `INSERT INTO doc_items (id, qty) VALUES (1, 10)`)
	if got := w7DomainQueryString(t, db, `SELECT tag FROM doc_items WHERE id = 1`); got != "anon" {
		t.Fatalf("doc_items omitted default tag = %q, want anon", got)
	}

	// Explicit DEFAULT keyword resolves domain default.
	w7DomainMustExec(t, db, `INSERT INTO doc_items (id, qty, tag) VALUES (2, 20, DEFAULT)`)
	if got := w7DomainQueryString(t, db, `SELECT tag FROM doc_items WHERE id = 2`); got != "anon" {
		t.Fatalf("doc_items explicit DEFAULT tag = %q, want anon", got)
	}

	// Omitted NOT NULL domain without default -> 23502.
	_, err := db.Exec(`INSERT INTO doc_items (id, tag) VALUES (3, 'x')`)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")

	// Invalid explicit value -> 23514.
	_, err = db.Exec(`INSERT INTO doc_items (id, qty, tag) VALUES (3, -1, 'x')`)
	w7DomainWantSQLState(t, err, "23514", "doc_pos_check")
}

func TestDomainDDLW7_AlterTableAddColumnPopulatedTable(t *testing.T) {
	db, cleanup := w7DomainOpenDB(t, t.TempDir())
	defer cleanup()

	w7DomainMustExec(t, db, `CREATE DOMAIN req_pos AS INT NOT NULL CHECK (VALUE > 0)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN chk_nn_dom AS INT CHECK (VALUE IS NOT NULL)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN def_qty AS INT DEFAULT 7 NOT NULL CHECK (VALUE > 0)`)

	// Populated row table.
	w7DomainMustExec(t, db, `CREATE TABLE pop_row (id INT PRIMARY KEY, name TEXT)`)
	w7DomainMustExec(t, db, `INSERT INTO pop_row (id, name) VALUES (1, 'a'), (2, 'b')`)

	_, err := db.Exec(`ALTER TABLE pop_row ADD COLUMN bad req_pos`)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")
	_, err = db.Exec(`ALTER TABLE pop_row ADD COLUMN bad2 chk_nn_dom`)
	w7DomainWantSQLState(t, err, "23514", "violates check constraint")

	w7DomainMustExec(t, db, `ALTER TABLE pop_row ADD COLUMN qty def_qty`)
	if got := w7DomainQueryInt(t, db, `SELECT qty FROM pop_row WHERE id = 1`); got != 7 {
		t.Fatalf("pop_row backfilled qty = %d, want 7", got)
	}

	// Populated document table.
	w7DomainMustExec(t, db, `CREATE TABLE pop_doc (id INT, name TEXT) ENGINE = document`)
	w7DomainMustExec(t, db, `INSERT INTO pop_doc (id, name) VALUES (1, 'a')`)
	_, err = db.Exec(`ALTER TABLE pop_doc ADD COLUMN bad req_pos`)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")
	w7DomainMustExec(t, db, `ALTER TABLE pop_doc ADD COLUMN qty def_qty`)
	if got := w7DomainQueryInt(t, db, `SELECT qty FROM pop_doc WHERE id = 1`); got != 7 {
		t.Fatalf("pop_doc backfilled qty = %d, want 7", got)
	}

	// Transactional ALTER TABLE ADD COLUMN on populated row table.
	mgr, nativeCleanup := openNativeSQLTestManager(t)
	defer nativeCleanup()
	ndb := tdbsql.OpenDB(mgr)
	defer func() { _ = ndb.Close() }()

	w7DomainMustExec(t, ndb, `CREATE DOMAIN tx_req_pos AS INT NOT NULL CHECK (VALUE > 0)`)
	w7DomainMustExec(t, ndb, `CREATE DOMAIN tx_def_qty AS INT DEFAULT 9 NOT NULL CHECK (VALUE > 0)`)
	w7DomainMustExec(t, ndb, `CREATE TABLE tx_pop (id INT PRIMARY KEY, name TEXT) ENGINE = row`)
	w7DomainMustExec(t, ndb, `INSERT INTO tx_pop (id, name) VALUES (1, 'a')`)

	tx, err := ndb.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, err = tx.Exec(`ALTER TABLE tx_pop ADD COLUMN bad tx_req_pos`)
	w7DomainWantSQLState(t, err, "23502", "does not allow null values")
	_ = tx.Rollback()

	tx2, err := ndb.Begin()
	if err != nil {
		t.Fatalf("Begin2: %v", err)
	}
	if _, err := tx2.Exec(`ALTER TABLE tx_pop ADD COLUMN qty tx_def_qty`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 ALTER TABLE ADD COLUMN: %v", err)
	}
	var gotQty int
	if err := tx2.QueryRow(`SELECT qty FROM tx_pop WHERE id = 1`).Scan(&gotQty); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 SELECT qty: %v", err)
	}
	if gotQty != 9 {
		_ = tx2.Rollback()
		t.Fatalf("tx2 backfilled qty = %d, want 9", gotQty)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}
}

func TestDomainDDLW7_ConcurrentCheckEvalAndSharedCheckCache(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Table CHECK and domain CHECK share the exact same SQL string "VALUE > 0".
	w7DomainMustExec(t, db, `CREATE TABLE upper_val_tbl (id INT PRIMARY KEY, "VALUE" INT CHECK ("VALUE" > 0)) ENGINE = row`)
	w7DomainMustExec(t, db, `CREATE DOMAIN conc_pos AS INT CHECK (VALUE > 0)`)

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 1; i <= 5; i++ {
				var out int
				if err := db.QueryRow(`SELECT CAST(? AS conc_pos)`, i).Scan(&out); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent domain check failed: %v", err)
	}

	w7DomainMustExec(t, db, `INSERT INTO upper_val_tbl (id, "VALUE") VALUES (1, 5)`)
	if _, err := db.Exec(`INSERT INTO upper_val_tbl (id, "VALUE") VALUES (2, -1)`); err == nil {
		t.Fatalf("expected table CHECK violation on upper_val_tbl")
	}
}

func TestDomainDDLW7_ReviewRegressions(t *testing.T) {
	db, cleanup := w7DomainOpenDB(t, t.TempDir())
	defer cleanup()

	// 1. 64-bit integer precision preserved during document-table ADD COLUMN domain backfill.
	w7DomainMustExec(t, db, `CREATE DOMAIN r_def_qty AS INT DEFAULT 7 NOT NULL CHECK (VALUE > 0)`)
	w7DomainMustExec(t, db, `CREATE TABLE r_doc_i64 (id INT, big BIGINT) ENGINE = document`)
	w7DomainMustExec(t, db, `INSERT INTO r_doc_i64 (id, big) VALUES (1, 9007199254740993)`)
	w7DomainMustExec(t, db, `ALTER TABLE r_doc_i64 ADD COLUMN qty r_def_qty`)
	var gotBig int64
	var gotQty int
	if err := db.QueryRow(`SELECT big, qty FROM r_doc_i64 WHERE id = 1`).Scan(&gotBig, &gotQty); err != nil {
		t.Fatalf("SELECT big, qty: %v", err)
	}
	if gotBig != 9007199254740993 || gotQty != 7 {
		t.Fatalf("got big=%d qty=%d, want 9007199254740993, 7", gotBig, gotQty)
	}

	// 2 & 3. UPDATE SET v = v - 2 (updateOpInc) and coerced UPDATE SET v = '5' on integer domain.
	w7DomainMustExec(t, db, `CREATE DOMAIN r_pos AS INT NOT NULL CHECK (VALUE > 0)`)
	w7DomainMustExec(t, db, `CREATE TABLE r_inc (id INT PRIMARY KEY, v r_pos)`)
	w7DomainMustExec(t, db, `INSERT INTO r_inc (id, v) VALUES (1, 3)`)
	w7DomainMustExec(t, db, `UPDATE r_inc SET v = v - 2 WHERE id = 1`)
	if got := w7DomainQueryInt(t, db, `SELECT v FROM r_inc WHERE id = 1`); got != 1 {
		t.Fatalf("after v - 2: got %d, want 1", got)
	}
	_, err := db.Exec(`UPDATE r_inc SET v = v - 2 WHERE id = 1`)
	w7DomainWantSQLState(t, err, "23514", "r_pos_check")
	if got := w7DomainQueryInt(t, db, `SELECT v FROM r_inc WHERE id = 1`); got != 1 {
		t.Fatalf("after failed v - 2: got %d, want 1", got)
	}
	w7DomainMustExec(t, db, `UPDATE r_inc SET v = '5' WHERE id = 1`)
	if got := w7DomainQueryInt(t, db, `SELECT v FROM r_inc WHERE id = 1`); got != 5 {
		t.Fatalf("after coerced UPDATE '5': got %d, want 5", got)
	}

	// 4. Built-in DATE / JSONB domain base type normalization.
	w7DomainMustExec(t, db, `CREATE DOMAIN r_date AS DATE NOT NULL`)
	if got := w7DomainQueryString(t, db, `SELECT CAST('2025-01-15'::r_date AS TEXT)`); !strings.HasPrefix(got, "2025-01-15") {
		t.Fatalf("r_date cast = %q, want 2025-01-15*", got)
	}

	// 5. search_path resolution for CREATE DOMAIN, ALTER TYPE, DROP DOMAIN (pinned session conn).
	w7DomainMustExec(t, db, `CREATE SCHEMA s_dom`)
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	for _, q := range []string{
		`SET search_path TO s_dom`,
		`CREATE TYPE sp_enum AS ENUM ('a')`,
		`ALTER TYPE sp_enum ADD VALUE 'b'`,
		`CREATE DOMAIN sp_dom AS sp_enum NOT NULL`,
	} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var gotSP string
	if err := conn.QueryRowContext(ctx, `SELECT 'b'::s_dom.sp_dom`).Scan(&gotSP); err != nil || gotSP != "b" {
		t.Fatalf("s_dom.sp_dom cast = %q (err=%v), want b", gotSP, err)
	}
	if _, err := conn.ExecContext(ctx, `DROP DOMAIN sp_dom`); err != nil {
		t.Fatalf("DROP DOMAIN sp_dom: %v", err)
	}

	// 6. Explicit column NOT NULL with domain DEFAULT allows omitting column in INSERT.
	w7DomainMustExec(t, db, `CREATE DOMAIN r_def_tag AS TEXT DEFAULT 'anon' NOT NULL`)
	w7DomainMustExec(t, db, `CREATE TABLE r_nn_def (id INT PRIMARY KEY, tag r_def_tag NOT NULL)`)
	w7DomainMustExec(t, db, `INSERT INTO r_nn_def (id) VALUES (1)`)
	if got := w7DomainQueryString(t, db, `SELECT tag FROM r_nn_def WHERE id = 1`); got != "anon" {
		t.Fatalf("omitted NOT NULL column with domain default = %q, want anon", got)
	}

	// 7. Coerced domain values (REAL, VARCHAR(3), NUMERIC(6,2)) propagated on INSERT & raw _doc INSERT.
	w7DomainMustExec(t, db, `CREATE DOMAIN r_real AS REAL`)
	w7DomainMustExec(t, db, `CREATE DOMAIN r_v3 AS VARCHAR(3)`)
	w7DomainMustExec(t, db, `CREATE DOMAIN r_num62 AS NUMERIC(6, 2)`)
	w7DomainMustExec(t, db, `CREATE TABLE r_coerce (id INT PRIMARY KEY, f r_real, s r_v3, n r_num62)`)
	w7DomainMustExec(t, db, `INSERT INTO r_coerce (id, f, s, n) VALUES (1, 1.123456789, 'abcd', 1.236)`)
	var gotF, gotN float64
	var gotS string
	if err := db.QueryRow(`SELECT f, s, n FROM r_coerce WHERE id = 1`).Scan(&gotF, &gotS, &gotN); err != nil {
		t.Fatalf("SELECT f, s, n: %v", err)
	}
	if gotF != float64(float32(1.123456789)) {
		t.Fatalf("REAL domain INSERT got %.10f, want %.10f", gotF, float64(float32(1.123456789)))
	}
	if gotS != "abc" {
		t.Fatalf("VARCHAR(3) domain INSERT got %q, want %q", gotS, "abc")
	}
	if gotN != 1.24 {
		t.Fatalf("NUMERIC(6,2) domain INSERT got %v, want 1.24", gotN)
	}

	// Raw _doc INSERT preserves 64-bit integer precision and persists coerced domain values.
	w7DomainMustExec(t, db, `CREATE DOMAIN r_big AS BIGINT NOT NULL CHECK (VALUE > 9007199254740992)`)
	w7DomainMustExec(t, db, `CREATE TABLE r_raw_doc (id INT, b r_big, v r_pos) ENGINE = document`)
	w7DomainMustExec(t, db, `INSERT INTO r_raw_doc (_id, _doc) VALUES ('k1', '{"id":1,"b":9007199254740993,"v":"5"}')`)
	var gotRawBig int64
	var gotRawV int
	if err := db.QueryRow(`SELECT b, v FROM r_raw_doc WHERE id = 1`).Scan(&gotRawBig, &gotRawV); err != nil {
		t.Fatalf("SELECT b, v from r_raw_doc: %v", err)
	}
	if gotRawBig != 9007199254740993 || gotRawV != 5 {
		t.Fatalf("r_raw_doc got b=%d v=%d, want 9007199254740993, 5", gotRawBig, gotRawV)
	}

	// 8. ALTER TABLE ALTER COLUMN TYPE <domain> persists coerced value.
	w7DomainMustExec(t, db, `CREATE TABLE r_alter_dom (id INT PRIMARY KEY, n DOUBLE PRECISION)`)
	w7DomainMustExec(t, db, `INSERT INTO r_alter_dom (id, n) VALUES (1, 1.236)`)
	w7DomainMustExec(t, db, `ALTER TABLE r_alter_dom ALTER COLUMN n TYPE r_num62`)
	var gotAltN float64
	if err := db.QueryRow(`SELECT n FROM r_alter_dom WHERE id = 1`).Scan(&gotAltN); err != nil {
		t.Fatalf("SELECT n after ALTER COLUMN TYPE r_num62: %v", err)
	}
	if gotAltN != 1.24 {
		t.Fatalf("after ALTER COLUMN TYPE r_num62 got %v, want 1.24", gotAltN)
	}

	// 9. Raw _doc INSERT with JSONB domain preserves structured objects/arrays (not "map[a:2]").
	w7DomainMustExec(t, db, `CREATE DOMAIN r_jb AS JSONB NOT NULL`)
	w7DomainMustExec(t, db, `CREATE TABLE r_jb_doc (id INT, payload r_jb) ENGINE = document`)
	w7DomainMustExec(t, db, `INSERT INTO r_jb_doc (_id, _doc) VALUES ('j1', '{"id":1,"payload":{"a":2,"b":[1,2]}}')`)
	if got := w7DomainQueryString(t, db, `SELECT payload->>'a' FROM r_jb_doc WHERE id = 1`); got != "2" {
		t.Fatalf("JSONB domain payload->>'a' = %q, want 2", got)
	}
}
