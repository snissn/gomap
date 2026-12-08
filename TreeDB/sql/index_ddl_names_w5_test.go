package sql_test

import (
	stdsql "database/sql"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w5IndexNames(t *testing.T, mgr *collections.CollectionManager, table string) []string {
	t.Helper()
	col, err := mgr.OpenCollection(table)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", table, err)
	}
	var names []string
	for _, idx := range col.Meta().Indexes {
		names = append(names, idx.Name)
	}
	slices.Sort(names)
	return names
}

func w5Exec(t *testing.T, db interface {
	Exec(string, ...any) (stdsql.Result, error)
}, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func TestIndexDDLNamesW5_Parse(t *testing.T) {
	stmt, err := tdbsql.ParseUncached(`CREATE UNIQUE INDEX ON t (a, b)`)
	if err != nil {
		t.Fatalf("parse unnamed CREATE UNIQUE INDEX: %v", err)
	}
	ci, ok := stmt.(*tdbsql.CreateIndexStmt)
	if !ok || ci.Name != "" || ci.Table != "t" || !ci.Unique || len(ci.Columns) != 2 {
		t.Fatalf("unexpected AST %#v", stmt)
	}
	if _, err := tdbsql.ParseUncached(`CREATE INDEX IF NOT EXISTS ON t (a)`); !errors.Is(err, tdbsql.ErrSyntax) {
		t.Fatalf("unnamed IF NOT EXISTS err=%v, want ErrSyntax", err)
	}
	stmt, err = tdbsql.ParseUncached(`DROP INDEX IF EXISTS a, public.b, c CASCADE`)
	if err != nil {
		t.Fatalf("parse multi DROP INDEX: %v", err)
	}
	di, ok := stmt.(*tdbsql.DropIndexStmt)
	if !ok || di.Name != "a" || di.Table != "" || !di.IfExists || !di.Cascade || !slices.Equal(di.ExtraNames, []string{"b", "c"}) {
		t.Fatalf("unexpected AST %#v", stmt)
	}
	if _, err := tdbsql.ParseUncached(`DROP INDEX x RESTRICT`); err != nil {
		t.Fatalf("DROP INDEX RESTRICT: %v", err)
	}
	for _, q := range []string{
		`DROP INDEX CONCURRENTLY a, b`,
		`DROP INDEX CONCURRENTLY a CASCADE`,
		`DROP INDEX CONCURRENTLY a ON t`,
	} {
		if _, err := tdbsql.ParseUncached(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: err=%v, want ErrUnsupportedSQL", q, err)
		}
	}
}

// Index catalog mutations are rejected under command_wal_v2 (openTestManager),
// so autocommit tests use the non-WAL backend fixture and the transactional
// test uses the native SQL fixture, matching ddl_test.go / txn_ddl_test.go.

func TestIndexDDLNamesW5_DefaultNamesAndDrop(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w5Exec(t, db, `CREATE TABLE t (a INT, b TEXT)`)
	w5Exec(t, db, `CREATE INDEX ON t (a)`)
	// Re-executing the same (cached) statement picks the next free name.
	w5Exec(t, db, `CREATE INDEX ON t (a)`)
	// PostgreSQL uses _idx for CREATE UNIQUE INDEX (only constraints get _key).
	w5Exec(t, db, `CREATE UNIQUE INDEX ON t (a, b)`)
	w5Exec(t, db, `CREATE INDEX CONCURRENTLY ON t (b DESC)`)
	if got, want := w5IndexNames(t, mgr, "t"), []string{"t_a_b_idx", "t_a_idx", "t_a_idx1", "t_b_idx"}; !slices.Equal(got, want) {
		t.Fatalf("index names = %v, want %v", got, want)
	}

	w5Exec(t, db, `DROP INDEX t_a_idx`)
	w5Exec(t, db, `DROP INDEX IF EXISTS no_such_idx`)
	_, err := db.Exec(`DROP INDEX no_such_idx`)
	if !errors.Is(err, collections.ErrIndexNotFound) || !strings.Contains(err.Error(), `index "no_such_idx" does not exist`) {
		t.Fatalf("DROP missing index err=%v", err)
	}
	// A missing name fails the whole statement before anything is dropped.
	if _, err := db.Exec(`DROP INDEX t_a_idx1, no_such_idx`); !errors.Is(err, collections.ErrIndexNotFound) {
		t.Fatalf("DROP list with missing name err=%v", err)
	}
	if got, want := w5IndexNames(t, mgr, "t"), []string{"t_a_b_idx", "t_a_idx1", "t_b_idx"}; !slices.Equal(got, want) {
		t.Fatalf("after failed multi-drop index names = %v, want %v", got, want)
	}
	w5Exec(t, db, `DROP INDEX IF EXISTS t_a_idx1, no_such_idx, public.t_a_b_idx CASCADE`)
	w5Exec(t, db, `DROP INDEX CONCURRENTLY t_b_idx`)
	if got := w5IndexNames(t, mgr, "t"); len(got) != 0 {
		t.Fatalf("after drops index names = %v, want none", got)
	}
	// Freed names are reused.
	w5Exec(t, db, `CREATE INDEX ON t (a)`)
	if got, want := w5IndexNames(t, mgr, "t"), []string{"t_a_idx"}; !slices.Equal(got, want) {
		t.Fatalf("index names = %v, want %v", got, want)
	}
}

func TestIndexDDLNamesW5_LongNameTruncation(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	long := strings.Repeat("x", 60)
	w5Exec(t, db, `CREATE TABLE `+long+` (a INT)`)
	w5Exec(t, db, `CREATE INDEX ON `+long+` (a)`)
	w5Exec(t, db, `CREATE INDEX ON `+long+` (a)`)
	want := []string{strings.Repeat("x", 57) + "_a_idx", strings.Repeat("x", 56) + "_a_idx1"}
	slices.Sort(want)
	if got := w5IndexNames(t, mgr, long); !slices.Equal(got, want) {
		t.Fatalf("index names = %v, want %v", got, want)
	}
}

func TestIndexDDLNamesW5_Ambiguous(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w5Exec(t, db, `CREATE TABLE t1 (a INT)`)
	w5Exec(t, db, `CREATE TABLE t2 (a INT)`)
	w5Exec(t, db, `CREATE INDEX dup_idx ON t1 (a)`)
	w5Exec(t, db, `CREATE INDEX dup_idx ON t2 (a)`)
	if _, err := db.Exec(`DROP INDEX dup_idx`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ambiguous DROP INDEX err=%v, want ErrUnsupportedSQL", err)
	}
	if got := w5IndexNames(t, mgr, "t1"); !slices.Equal(got, []string{"dup_idx"}) {
		t.Fatalf("t1 indexes = %v", got)
	}
	w5Exec(t, db, `DROP INDEX dup_idx ON t1`)
	w5Exec(t, db, `DROP INDEX dup_idx`)
	if got := w5IndexNames(t, mgr, "t2"); len(got) != 0 {
		t.Fatalf("t2 indexes = %v, want none", got)
	}
}

func TestIndexDDLNamesW5_InTransaction(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	w5Exec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, a INT, b TEXT) ENGINE = row`)
	w5Exec(t, db, `CREATE INDEX ON t (a)`)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	w5Exec(t, tx, `CREATE INDEX ON t (b)`)
	w5Exec(t, tx, `CREATE INDEX ON t (b)`)
	w5Exec(t, tx, `DROP INDEX t_a_idx, t_b_idx`)
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got, want := w5IndexNames(t, mgr, "t"), []string{"t_b_idx1"}; !slices.Equal(got, want) {
		t.Fatalf("index names = %v, want %v", got, want)
	}

	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	if _, err := tx2.Exec(`CREATE INDEX CONCURRENTLY ON t (a)`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("CREATE INDEX CONCURRENTLY in tx err=%v, want ErrUnsupportedSQL", err)
	}
	if _, err := tx2.Exec(`DROP INDEX CONCURRENTLY t_b_idx1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("DROP INDEX CONCURRENTLY in tx err=%v, want ErrUnsupportedSQL", err)
	}
}
