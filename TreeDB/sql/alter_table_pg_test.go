package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func alterMustExec(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func alterExecErr(t *testing.T, db *stdsql.DB, q, want string) error {
	t.Helper()
	_, err := db.Exec(q)
	if err == nil {
		t.Fatalf("%s: expected error containing %q", q, want)
	}
	if want != "" && !strings.Contains(err.Error(), want) {
		t.Fatalf("%s: err=%v, want substring %q", q, err, want)
	}
	return err
}

// alterColumns returns the declared column names of table via information_schema.
func alterColumns(t *testing.T, db *stdsql.DB, table string) string {
	t.Helper()
	rows, err := db.Query(`SELECT column_name FROM information_schema.columns WHERE table_name = '` + table + `'`)
	if err != nil {
		t.Fatalf("information_schema.columns(%s): %v", table, err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		names = append(names, n)
	}
	return strings.Join(names, ",")
}

func openAlterNonWALDB(t *testing.T, dir string) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)
	return db, func() { _ = db.Close(); cleanup() }
}

func TestAlterTablePG_Parse(t *testing.T) {
	good := []string{
		`ALTER TABLE t DROP COLUMN c`,
		`ALTER TABLE t DROP c`,
		`ALTER TABLE t DROP COLUMN IF EXISTS c CASCADE`,
		`ALTER TABLE t DROP COLUMN c RESTRICT`,
		`ALTER TABLE t ALTER COLUMN c SET DEFAULT 5`,
		`ALTER TABLE t ALTER c DROP DEFAULT`,
		`ALTER TABLE t ALTER COLUMN c SET NOT NULL`,
		`ALTER TABLE t ALTER COLUMN c DROP NOT NULL`,
		`ALTER TABLE t ALTER COLUMN c TYPE BIGINT`,
		`ALTER TABLE t ALTER COLUMN c SET DATA TYPE TEXT USING c::text`,
		`ALTER TABLE t DROP COLUMN a, ALTER COLUMN b SET NOT NULL, DROP IF EXISTS z`,
	}
	for _, q := range good {
		if _, err := tdbsql.ParseUncached(q); err != nil {
			t.Fatalf("ParseUncached(%q): %v", q, err)
		}
	}
	st, err := tdbsql.ParseUncached(`ALTER TABLE t DROP COLUMN IF EXISTS a CASCADE, ALTER COLUMN b SET DATA TYPE INT USING b + 1`)
	if err != nil {
		t.Fatal(err)
	}
	as, ok := st.(*tdbsql.AlterTableStmt)
	if !ok || len(as.Actions) != 2 {
		t.Fatalf("got %#v", st)
	}
	if a := as.Actions[0]; a.Kind != tdbsql.AlterActionDropColumn || !a.IfExists || !a.Cascade || a.Column != "a" {
		t.Fatalf("action0 %#v", a)
	}
	if a := as.Actions[1]; a.Kind != tdbsql.AlterActionSetType || a.Using == nil || a.Column != "b" {
		t.Fatalf("action1 %#v", a)
	}
	for _, q := range []string{
		`ALTER TABLE t ADD COLUMN x INT, DROP COLUMN y`,
		`ALTER TABLE t ALTER COLUMN c SET STATISTICS 5`,
		`ALTER TABLE t ALTER COLUMN c SET TYPE BIGINT`,
		`ALTER TABLE t ALTER COLUMN c DROP IDENTITY`,
		`ALTER TABLE t RENAME TO u`,
	} {
		if _, err := tdbsql.ParseUncached(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("ParseUncached(%q) err=%v, want ErrUnsupportedSQL", q, err)
		}
	}
	for _, q := range []string{
		`ALTER TABLE t DROP COLUMN`,
		`ALTER TABLE t ALTER COLUMN c SET`,
		`ALTER TABLE t DROP COLUMN IF c`,
		`ALTER TABLE t ALTER COLUMN c SET DATA BIGINT`,
	} {
		if _, err := tdbsql.ParseUncached(q); !errors.Is(err, tdbsql.ErrSyntax) && !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("ParseUncached(%q) err=%v, want syntax error", q, err)
		}
	}
}

func TestAlterTablePG_DropColumnAndReopen(t *testing.T) {
	dir := t.TempDir()
	db, cleanup := openAlterNonWALDB(t, dir)
	alterMustExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT, score INT, note TEXT) ENGINE = row`)
	alterMustExec(t, db, `INSERT INTO t (id, name, score, note) VALUES (1, 'a', 10, 'x'), (2, 'b', 20, 'y')`)
	alterMustExec(t, db, `CREATE INDEX t_note ON t (note)`)

	alterExecErr(t, db, `ALTER TABLE t DROP COLUMN nope`, "does not exist")
	alterMustExec(t, db, `ALTER TABLE t DROP COLUMN IF EXISTS nope`)
	alterExecErr(t, db, `ALTER TABLE t DROP COLUMN id`, "primary key")
	alterExecErr(t, db, `ALTER TABLE missing_tbl DROP COLUMN x`, "")
	alterExecErr(t, db, `ALTER TABLE t DROP COLUMN note`, "index")
	alterExecErr(t, db, `ALTER TABLE t DROP COLUMN name, DROP COLUMN id`, "primary key")

	alterMustExec(t, db, `ALTER TABLE t DROP COLUMN note CASCADE`)
	alterMustExec(t, db, `ALTER TABLE t DROP COLUMN IF EXISTS score RESTRICT`)
	if cols := alterColumns(t, db, "t"); cols != "id,name" {
		t.Fatalf("columns after drop = %q", cols)
	}
	alterMustExec(t, db, `INSERT INTO t VALUES (3, 'c')`)
	cleanup()

	db, cleanup = openAlterNonWALDB(t, dir)
	defer cleanup()
	var n int
	var name string
	if err := db.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("count after reopen = %d, %v", n, err)
	}
	if err := db.QueryRow(`SELECT name FROM t WHERE id = 2`).Scan(&name); err != nil || name != "b" {
		t.Fatalf("name = %q, %v", name, err)
	}
	if cols := alterColumns(t, db, "t"); cols != "id,name" {
		t.Fatalf("columns after reopen = %q", cols)
	}
	alterExecErr(t, db, `ALTER TABLE t DROP COLUMN name, DROP COLUMN name`, "")
}

func TestAlterTablePG_NotNull(t *testing.T) {
	dir := t.TempDir()
	db, _, cleanup := openPersistentTestDB(t, dir)
	alterMustExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, a INT, b TEXT) ENGINE = row`)
	alterMustExec(t, db, `INSERT INTO t (id, a, b) VALUES (1, 5, 'x'), (2, NULL, 'y')`)

	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN a SET NOT NULL`, "null values")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN zzz SET NOT NULL`, "does not exist")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN id DROP NOT NULL`, "primary key")
	alterMustExec(t, db, `DELETE FROM t WHERE id = 2`)
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN a SET NOT NULL`)
	if _, err := db.Exec(`INSERT INTO t (id, a, b) VALUES (3, NULL, 'z')`); err == nil {
		t.Fatalf("expected NOT NULL violation after SET NOT NULL")
	}
	cleanup()

	db, _, cleanup = openPersistentTestDB(t, dir)
	if _, err := db.Exec(`INSERT INTO t (id, a, b) VALUES (3, NULL, 'z')`); err == nil {
		t.Fatalf("NOT NULL must persist across reopen")
	}
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN a DROP NOT NULL`)
	alterMustExec(t, db, `INSERT INTO t (id, a, b) VALUES (3, NULL, 'z')`)
	cleanup()

	db, _, cleanup = openPersistentTestDB(t, dir)
	defer cleanup()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM t WHERE a IS NULL`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("null rows after reopen = %d, %v", n, err)
	}
}

func TestAlterTablePG_Defaults(t *testing.T) {
	db, _, cleanup := openPersistentTestDB(t, t.TempDir())
	defer cleanup()
	alterMustExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, a INT) ENGINE = row`)
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN a DROP DEFAULT`)
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN nope DROP DEFAULT`, "does not exist")
	err := alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN a SET DEFAULT 7`, "DEFAULT")
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("SET DEFAULT err=%v, want ErrUnsupportedSQL", err)
	}
}

func TestAlterTablePG_SetType(t *testing.T) {
	dir := t.TempDir()
	db, _, cleanup := openPersistentTestDB(t, dir)
	alterMustExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, n INT, f DOUBLE PRECISION, s TEXT) ENGINE = row`)
	alterMustExec(t, db, `INSERT INTO t (id, n, f, s) VALUES (1, 7, 2.6, '42'), (2, NULL, 3.4, '17')`)

	// implicit casts
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN n TYPE TEXT`)
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN f SET DATA TYPE BIGINT`)
	var n stdsql.NullString
	var f int64
	if err := db.QueryRow(`SELECT n, f FROM t WHERE id = 1`).Scan(&n, &f); err != nil || n.String != "7" || f != 3 {
		t.Fatalf("after implicit cast n=%v f=%d err=%v", n, f, err)
	}
	if err := db.QueryRow(`SELECT n FROM t WHERE id = 2`).Scan(&n); err != nil || n.Valid {
		t.Fatalf("NULL must stay NULL, got %v err=%v", n, err)
	}

	// text -> int requires USING
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN s TYPE BIGINT`, "USING")
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN s TYPE BIGINT USING s::bigint + 1`)
	var s int64
	if err := db.QueryRow(`SELECT s FROM t WHERE id = 1`).Scan(&s); err != nil || s != 43 {
		t.Fatalf("USING result s=%d err=%v", s, err)
	}
	// USING result that cannot be stored fails and leaves table intact.
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN s TYPE BOOLEAN USING s + 1`, "")
	// PK type change and double change rejected.
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN id TYPE TEXT`, "primary key")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN f TYPE TEXT, ALTER COLUMN f TYPE BIGINT`, "more than once")
	// multi-action: type change + drop + not null atomically
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN s TYPE TEXT USING s::text || '!', DROP COLUMN f, ALTER COLUMN s SET NOT NULL`)
	cleanup()

	db, _, cleanup = openPersistentTestDB(t, dir)
	defer cleanup()
	var str string
	if err := db.QueryRow(`SELECT s FROM t WHERE id = 1`).Scan(&str); err != nil || str != "43!" {
		t.Fatalf("after reopen s=%q err=%v", str, err)
	}
	if cols := alterColumns(t, db, "t"); cols != "id,n,s" {
		t.Fatalf("columns after reopen = %q", cols)
	}
}

func TestAlterTablePG_Guards(t *testing.T) {
	db, _, cleanup := openPersistentTestDB(t, t.TempDir())
	defer cleanup()
	alterMustExec(t, db, `CREATE TABLE d ENGINE = document`)
	err := alterExecErr(t, db, `ALTER TABLE d DROP COLUMN x`, "")
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("document table err=%v, want ErrUnsupportedSQL", err)
	}
	alterMustExec(t, db, `CREATE TABLE one (id BIGINT PRIMARY KEY, a TEXT) ENGINE = row`)
	alterMustExec(t, db, `ALTER TABLE one ALTER COLUMN a TYPE BIGINT USING 1`)
}

func TestAlterTablePG_UsingStrictAndGuards(t *testing.T) {
	db, _, cleanup := openPersistentTestDB(t, t.TempDir())
	defer cleanup()
	alterMustExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, n SERIAL, j JSON, b BYTEA, s TEXT, f DOUBLE PRECISION) ENGINE = row`)
	alterMustExec(t, db, `INSERT INTO t (id, j, s, f) VALUES (1, '{"a":1}', '{"k":2}', 2.5)`)
	if _, err := db.Exec(`INSERT INTO t (id, b, s, f) VALUES ($1, $2, $3, $4)`, 2, []byte("zz"), "nope", 1.5); err != nil {
		t.Fatalf("insert bytes row: %v", err)
	}

	// JSON/BYTEA -> TEXT must not silently wipe or copy raw data.
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN j TYPE TEXT`, "USING")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN b TYPE TEXT`, "USING")
	// USING results are kind-checked rather than coerced.
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN f TYPE BIGINT USING f * 1e30`, "cannot be converted")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN f TYPE TEXT USING f`, "cannot be converted")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN s TYPE JSON USING s`, "not valid JSON")
	alterMustExec(t, db, `UPDATE t SET s = '[1]' WHERE id = 2`)
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN s TYPE JSON USING s`)

	// Unknown columns in USING must error instead of silently producing NULL.
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN f TYPE BIGINT USING bogus`, "does not exist")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN f TYPE BIGINT USING t.bogus + 1`, "does not exist")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN f TYPE TEXT USING f.k::text`, "non-JSON")
	alterMustExec(t, db, `ALTER TABLE t ALTER COLUMN f TYPE BIGINT USING t.f::bigint`)

	// Guards.
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN n TYPE TEXT`, "SERIAL")
	alterMustExec(t, db, `CREATE TABLE empty_t (id BIGINT PRIMARY KEY, j JSON, s TEXT, b BYTEA, n INT) ENGINE = row`)
	for _, q := range []string{
		`ALTER TABLE empty_t ALTER COLUMN j TYPE TEXT`,
		`ALTER TABLE empty_t ALTER COLUMN b TYPE TEXT`,
		`ALTER TABLE empty_t ALTER COLUMN s TYPE BIGINT`,
		`ALTER TABLE empty_t ALTER COLUMN n TYPE BOOLEAN`,
	} {
		alterExecErr(t, db, q, "USING")
	}
	alterMustExec(t, db, `ALTER TABLE empty_t ALTER COLUMN n TYPE TEXT`)
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN f TYPE BIGINT USING max(f)`, "scalar expressions")
	alterExecErr(t, db, `ALTER TABLE t ALTER COLUMN f TYPE BIGINT USING (SELECT 1)`, "")
	if _, err := tdbsql.ParseUncached(`ALTER TABLE t ALTER COLUMN f TYPE TEXT USING f::text || $1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("USING with parameter err=%v, want ErrUnsupportedSQL", err)
	}

	roTx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := roTx.Exec(`ALTER TABLE t DROP COLUMN f`); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		t.Fatalf("ALTER in read-only tx err=%v, want ErrReadOnlyTransaction", err)
	}
	_ = roTx.Rollback()
}

func TestAlterTablePG_DottedIndexDependency(t *testing.T) {
	db, cleanup := openAlterNonWALDB(t, t.TempDir())
	defer cleanup()
	alterMustExec(t, db, `CREATE TABLE ix (id BIGINT PRIMARY KEY, j JSON, x INT) ENGINE = row`)
	if _, err := db.Exec(`CREATE INDEX idx_jk ON ix (j.k)`); err != nil {
		t.Skipf("dotted JSON index unsupported on row tables: %v", err)
	}
	alterExecErr(t, db, `ALTER TABLE ix DROP COLUMN j`, "index")
	alterExecErr(t, db, `ALTER TABLE ix ALTER COLUMN j TYPE TEXT USING j::text`, "indexed")
	alterMustExec(t, db, `ALTER TABLE ix DROP COLUMN j CASCADE`)
}
