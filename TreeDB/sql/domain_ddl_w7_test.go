package sql_test

import (
	stdsql "database/sql"
	"errors"
	"strings"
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
