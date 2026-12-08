package sql_test

import (
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w6TypesOpenDB(t *testing.T, dir string) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w6TypesMustExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func w6TypesWantSQLState(t *testing.T, err error, wantCode, wantSubstr string) {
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

func w6TypesQueryString(t *testing.T, db *stdsql.DB, q string) string {
	t.Helper()
	var got string
	if err := db.QueryRow(q).Scan(&got); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return got
}

func TestTypesDDLW6_EnumCreateCastAndDMLValidation(t *testing.T) {
	db, cleanup := w6TypesOpenDB(t, t.TempDir())
	defer cleanup()

	w6TypesMustExec(t, db, `CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')`)
	w6TypesMustExec(t, db, `CREATE TYPE empty_enum AS ENUM ()`)
	w6TypesMustExec(t, db, `CREATE TYPE myschema.status AS ENUM ('open', 'closed')`)

	// Duplicate enum labels -> 42710.
	_, err := db.Exec(`CREATE TYPE dup_lbl AS ENUM ('a', 'b', 'a')`)
	w6TypesWantSQLState(t, err, "42710", `enum label "a" used more than once`)

	// Duplicate type name -> 42710.
	_, err = db.Exec(`CREATE TYPE mood AS ENUM ('x')`)
	w6TypesWantSQLState(t, err, "42710", `type "mood" already exists`)

	// Valid casts (:: and CAST, schema-qualified, NULL).
	if got := w6TypesQueryString(t, db, `SELECT 'happy'::mood`); got != "happy" {
		t.Fatalf("got %q, want happy", got)
	}
	if got := w6TypesQueryString(t, db, `SELECT CAST('sad' AS mood)`); got != "sad" {
		t.Fatalf("got %q, want sad", got)
	}
	if got := w6TypesQueryString(t, db, `SELECT 'open'::myschema.status`); got != "open" {
		t.Fatalf("got %q, want open", got)
	}
	var nullMood stdsql.NullString
	if err := db.QueryRow(`SELECT NULL::mood`).Scan(&nullMood); err != nil || nullMood.Valid {
		t.Fatalf("NULL::mood: valid=%v err=%v", nullMood.Valid, err)
	}

	// Invalid cast labels -> 22P02 with PG message (including case sensitivity).
	var dummy string
	err = db.QueryRow(`SELECT 'angry'::mood`).Scan(&dummy)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum mood: "angry"`)
	err = db.QueryRow(`SELECT CAST('Happy' AS mood)`).Scan(&dummy)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum mood: "Happy"`)
	err = db.QueryRow(`SELECT 'pending'::myschema.status`).Scan(&dummy)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum myschema.status: "pending"`)

	// CREATE TABLE with enum columns and INSERT/UPDATE validation.
	w6TypesMustExec(t, db, `CREATE TABLE people (id INT PRIMARY KEY, m mood, st myschema.status)`)
	w6TypesMustExec(t, db, `INSERT INTO people (id, m, st) VALUES (1, 'happy', 'open')`)
	w6TypesMustExec(t, db, `INSERT INTO people (id, m, st) VALUES (2, 'sad'::mood, NULL)`)

	if got := w6TypesQueryString(t, db, `SELECT m FROM people WHERE id = 1`); got != "happy" {
		t.Fatalf("row 1 mood = %q, want happy", got)
	}

	// Invalid INSERT -> 22P02.
	_, err = db.Exec(`INSERT INTO people (id, m, st) VALUES (3, 'furious', 'open')`)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum mood: "furious"`)

	// Valid and invalid UPDATE.
	w6TypesMustExec(t, db, `UPDATE people SET m = 'ok'::mood WHERE id = 1`)
	if got := w6TypesQueryString(t, db, `SELECT m FROM people WHERE id = 1`); got != "ok" {
		t.Fatalf("updated mood = %q, want ok", got)
	}
	_, err = db.Exec(`UPDATE people SET m = 'ecstatic' WHERE id = 1`)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum mood: "ecstatic"`)

	// Dynamic column cast from a TEXT table.
	w6TypesMustExec(t, db, `CREATE TABLE raw_moods (id INT PRIMARY KEY, txt TEXT)`)
	w6TypesMustExec(t, db, `INSERT INTO raw_moods (id, txt) VALUES (1, 'happy')`)
	if got := w6TypesQueryString(t, db, `SELECT txt::mood FROM raw_moods WHERE id = 1`); got != "happy" {
		t.Fatalf("dynamic cast = %q, want happy", got)
	}
	w6TypesMustExec(t, db, `INSERT INTO raw_moods (id, txt) VALUES (2, 'invalid')`)
	err = db.QueryRow(`SELECT txt::mood FROM raw_moods WHERE id = 2`).Scan(&dummy)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum mood: "invalid"`)
}

func TestTypesDDLW6_CompositeAndDropType(t *testing.T) {
	db, cleanup := w6TypesOpenDB(t, t.TempDir())
	defer cleanup()

	w6TypesMustExec(t, db, `CREATE TYPE color AS ENUM ('red', 'blue')`)
	w6TypesMustExec(t, db, `CREATE TYPE item_spec AS (label TEXT, qty INT, c color)`)
	w6TypesMustExec(t, db, `CREATE TYPE empty_comp AS ()`)

	// Duplicate composite attribute -> 42701.
	_, err := db.Exec(`CREATE TYPE bad_dup AS (a INT, a TEXT)`)
	w6TypesWantSQLState(t, err, "42701", `column name "a" specified more than once`)

	// Unknown composite attribute type -> 42704.
	_, err = db.Exec(`CREATE TYPE bad_attr AS (a nonexistent_type)`)
	w6TypesWantSQLState(t, err, "42704", `type "nonexistent_type" does not exist`)

	// Composite as column type and cast target.
	w6TypesMustExec(t, db, `CREATE TABLE inventory (id INT PRIMARY KEY, spec item_spec)`)
	w6TypesMustExec(t, db, `INSERT INTO inventory (id, spec) VALUES (1, '(widget,5,red)'::item_spec)`)
	if got := w6TypesQueryString(t, db, `SELECT spec FROM inventory WHERE id = 1`); got != "(widget,5,red)" {
		t.Fatalf("spec = %q, want (widget,5,red)", got)
	}
	if got := w6TypesQueryString(t, db, `SELECT CAST('(bolt,2,blue)' AS item_spec)`); got != "(bolt,2,blue)" {
		t.Fatalf("cast spec = %q, want (bolt,2,blue)", got)
	}

	// DROP TYPE missing without IF EXISTS -> 42704; with IF EXISTS -> ok.
	_, err = db.Exec(`DROP TYPE no_such_type`)
	w6TypesWantSQLState(t, err, "42704", `type "no_such_type" does not exist`)
	w6TypesMustExec(t, db, `DROP TYPE IF EXISTS no_such_type`)

	// DROP TYPE RESTRICT (default) blocked by dependent composite type and table.
	_, err = db.Exec(`DROP TYPE color RESTRICT`)
	w6TypesWantSQLState(t, err, "2BP01", `cannot drop type color`)
	_, err = db.Exec(`DROP TYPE item_spec`)
	w6TypesWantSQLState(t, err, "2BP01", `cannot drop type item_spec`)

	// DROP TYPE CASCADE succeeds and drops dependent composite type too.
	w6TypesMustExec(t, db, `DROP TYPE color CASCADE`)
	var dummy string
	if err := db.QueryRow(`SELECT 'red'::color`).Scan(&dummy); err == nil {
		t.Fatalf("expected error casting to dropped type color")
	}
	if err := db.QueryRow(`SELECT '(a,1,red)'::item_spec`).Scan(&dummy); err == nil {
		t.Fatalf("expected error casting to cascade-dropped type item_spec")
	}

	// Multi-name DROP TYPE.
	w6TypesMustExec(t, db, `CREATE TYPE t1 AS ENUM ('x')`)
	w6TypesMustExec(t, db, `CREATE TYPE t2 AS (v INT)`)
	w6TypesMustExec(t, db, `DROP TYPE t1, t2, empty_comp`)
}

func TestTypesDDLW6_FailClosedUnsupportedVariants(t *testing.T) {
	cases := []string{
		`CREATE TYPE base_c (INPUT = base_in, OUTPUT = base_out)`,
		`CREATE TYPE shell_only`,
		`CREATE TYPE floatrange AS RANGE (subtype = float8)`,
		`ALTER TYPE mood ADD VALUE 'angry'`,
	}
	for _, q := range cases {
		_, err := tdbsql.Parse(q)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: got err=%v, want ErrUnsupportedSQL", q, err)
		}
	}
}

func TestTypesDDLW6_CloseReopenPersistence(t *testing.T) {
	dir := t.TempDir()

	// Phase 1: create types, create table, insert valid row, then close.
	db1, cleanup1 := w6TypesOpenDB(t, dir)
	w6TypesMustExec(t, db1, `CREATE TYPE priority AS ENUM ('low', 'med', 'high')`)
	w6TypesMustExec(t, db1, `CREATE TYPE coord AS (x DOUBLE PRECISION, y DOUBLE PRECISION)`)
	w6TypesMustExec(t, db1, `CREATE TABLE tasks (id INT PRIMARY KEY, prio priority, loc coord)`)
	w6TypesMustExec(t, db1, `INSERT INTO tasks (id, prio, loc) VALUES (1, 'high', '(1.5,2.5)')`)
	cleanup1()

	// Phase 2: reopen from same directory and verify types & enum enforcement survive.
	db2, cleanup2 := w6TypesOpenDB(t, dir)
	defer cleanup2()

	if got := w6TypesQueryString(t, db2, `SELECT 'med'::priority`); got != "med" {
		t.Fatalf("after reopen cast priority = %q, want med", got)
	}
	if got := w6TypesQueryString(t, db2, `SELECT CAST('(3,4)' AS coord)`); got != "(3,4)" {
		t.Fatalf("after reopen cast coord = %q, want (3,4)", got)
	}
	var dummy string
	err := db2.QueryRow(`SELECT 'urgent'::priority`).Scan(&dummy)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum priority: "urgent"`)

	// Existing table still enforces enum labels on INSERT and UPDATE after reopen.
	_, err = db2.Exec(`INSERT INTO tasks (id, prio, loc) VALUES (2, 'critical', '(0,0)')`)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum priority: "critical"`)
	_, err = db2.Exec(`UPDATE tasks SET prio = 'blocker' WHERE id = 1`)
	w6TypesWantSQLState(t, err, "22P02", `invalid input value for enum priority: "blocker"`)

	// New tables can still use persisted types.
	w6TypesMustExec(t, db2, `CREATE TABLE tasks2 (id INT PRIMARY KEY, p priority)`)
	w6TypesMustExec(t, db2, `INSERT INTO tasks2 (id, p) VALUES (1, 'low')`)

	// Clean up tables and drop persisted types.
	w6TypesMustExec(t, db2, `DROP TABLE tasks`)
	w6TypesMustExec(t, db2, `DROP TABLE tasks2`)
	w6TypesMustExec(t, db2, `DROP TYPE priority, coord`)
}
