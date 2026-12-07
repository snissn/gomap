package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openSeqDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, func() { _ = db.Close(); cleanup() }
}

func seqInt(t *testing.T, c *stdsql.Conn, q string) int64 {
	t.Helper()
	var n int64
	if err := c.QueryRowContext(context.Background(), q).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func seqErr(t *testing.T, c *stdsql.Conn, q, want string) {
	t.Helper()
	var n int64
	err := c.QueryRowContext(context.Background(), q).Scan(&n)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("%s: err = %v, want containing %q", q, err, want)
	}
}

func TestPGSeq_RandomAndEncoding(t *testing.T) {
	db, done := openSeqDB(t)
	defer done()
	seen := map[float64]bool{}
	for i := 0; i < 50; i++ {
		var f float64
		if err := db.QueryRow(`SELECT random()`).Scan(&f); err != nil {
			t.Fatal(err)
		}
		if f < 0 || f >= 1 {
			t.Fatalf("random() = %v out of [0,1)", f)
		}
		seen[f] = true
	}
	if len(seen) < 2 {
		t.Fatalf("random() returned constant value")
	}
	var enc string
	if err := db.QueryRow(`SELECT getdatabaseencoding()`).Scan(&enc); err != nil || enc != "UTF8" {
		t.Fatalf("getdatabaseencoding() = %q, %v", enc, err)
	}
	if _, err := db.Exec(`CREATE TABLE rt (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO rt VALUES (1),(2),(3)`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`SELECT random() FROM rt`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	vals := map[float64]bool{}
	for rows.Next() {
		var f float64
		if err := rows.Scan(&f); err != nil {
			t.Fatal(err)
		}
		vals[f] = true
	}
	if len(vals) < 2 {
		t.Fatalf("random() per-row values not distinct: %v", vals)
	}
}

func TestPGSeq_NextvalCurrvalLastvalSetval(t *testing.T) {
	db, done := openSeqDB(t)
	defer done()
	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c1.Close() }()

	seqErr(t, c1, `SELECT lastval()`, "lastval is not yet defined")
	seqErr(t, c1, `SELECT currval('s1')`, "not yet defined")

	for want := int64(1); want <= 3; want++ {
		if got := seqInt(t, c1, `SELECT nextval('s1')`); got != want {
			t.Fatalf("nextval = %d, want %d", got, want)
		}
	}
	if got := seqInt(t, c1, `SELECT currval('s1')`); got != 3 {
		t.Fatalf("currval = %d", got)
	}
	if got := seqInt(t, c1, `SELECT lastval()`); got != 3 {
		t.Fatalf("lastval = %d", got)
	}
	// Name normalization.
	if got := seqInt(t, c1, `SELECT nextval('public.S1')`); got != 4 {
		t.Fatalf("normalized nextval = %d", got)
	}
	// lastval follows the most recent nextval across sequences.
	if got := seqInt(t, c1, `SELECT nextval('s2')`); got != 1 {
		t.Fatalf("s2 nextval = %d", got)
	}
	if got := seqInt(t, c1, `SELECT lastval()`); got != 1 {
		t.Fatalf("lastval after s2 = %d", got)
	}
	if got := seqInt(t, c1, `SELECT currval('s1')`); got != 4 {
		t.Fatalf("currval s1 = %d", got)
	}

	// setval defaults to is_called=true.
	if got := seqInt(t, c1, `SELECT setval('s1', 10)`); got != 10 {
		t.Fatalf("setval = %d", got)
	}
	if got := seqInt(t, c1, `SELECT currval('s1')`); got != 10 {
		t.Fatalf("currval after setval = %d", got)
	}
	if got := seqInt(t, c1, `SELECT nextval('s1')`); got != 11 {
		t.Fatalf("nextval after setval = %d", got)
	}
	// is_called=false: next nextval returns the value itself.
	if got := seqInt(t, c1, `SELECT setval('s1', 20, false)`); got != 20 {
		t.Fatalf("setval false = %d", got)
	}
	if got := seqInt(t, c1, `SELECT currval('s1')`); got != 11 {
		t.Fatalf("currval changed by setval(false): %d, want 11", got)
	}
	if got := seqInt(t, c1, `SELECT lastval()`); got != 11 {
		t.Fatalf("lastval changed by setval(false): %d, want 11", got)
	}
	seqInt(t, c1, `SELECT setval('fresh', 5, false)`)
	seqErr(t, c1, `SELECT currval('fresh')`, "not yet defined")
	if got := seqInt(t, c1, `SELECT nextval('s1')`); got != 20 {
		t.Fatalf("nextval after setval(false) = %d", got)
	}
	// setval(..., false) does not touch session currval.
	if got := seqInt(t, c1, `SELECT currval('s1')`); got != 20 {
		t.Fatalf("currval after setval(false) = %d, want 20 (last nextval)", got)
	}
	if got := seqInt(t, c1, `SELECT setval('s1', 30, true)`); got != 30 {
		t.Fatalf("setval true = %d", got)
	}
	if got := seqInt(t, c1, `SELECT nextval('s1')`); got != 31 {
		t.Fatalf("nextval after setval(true) = %d", got)
	}

	// Per-session: a second connection shares the persisted counter but not currval/lastval.
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c2.Close() }()
	seqErr(t, c2, `SELECT currval('s1')`, "not yet defined")
	seqErr(t, c2, `SELECT lastval()`, "not yet defined")
	if got := seqInt(t, c2, `SELECT nextval('s1')`); got != 32 {
		t.Fatalf("c2 nextval = %d", got)
	}
	if got := seqInt(t, c1, `SELECT currval('s1')`); got != 31 {
		t.Fatalf("c1 currval changed by c2: %d", got)
	}
}

func TestPGSeq_NullAndArity(t *testing.T) {
	db, done := openSeqDB(t)
	defer done()
	var ns stdsql.NullInt64
	if err := db.QueryRow(`SELECT nextval(NULL)`).Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("nextval(NULL) = %v, %v", ns, err)
	}
	if err := db.QueryRow(`SELECT setval('x', NULL)`).Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("setval(x, NULL) = %v, %v", ns, err)
	}
	for _, q := range []string{`SELECT nextval()`, `SELECT setval('x')`, `SELECT random(1)`, `SELECT lastval(1)`} {
		if err := db.QueryRow(q).Scan(&ns); err == nil {
			t.Fatalf("%s: expected arity error", q)
		}
	}
}

func TestPGSeq_PersistsAcrossReopen(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	var n int64
	for i := 0; i < 3; i++ {
		if err := db.QueryRow(`SELECT nextval('persist')`).Scan(&n); err != nil {
			t.Fatal(err)
		}
	}
	_ = db.Close()
	db2 := tdbsql.OpenDB(mgr)
	defer func() { _ = db2.Close() }()
	if err := db2.QueryRow(`SELECT nextval('persist')`).Scan(&n); err != nil || n != 4 {
		t.Fatalf("nextval after reopen = %d, %v", n, err)
	}
}

func TestPGSeq_HiddenFromTablesAndPerRow(t *testing.T) {
	db, done := openSeqDB(t)
	defer done()
	if _, err := db.Exec(`CREATE TABLE seqrows (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO seqrows VALUES (1),(2),(3)`); err != nil {
		t.Fatal(err)
	}
	conn, _ := db.Conn(context.Background())
	defer func() { _ = conn.Close() }()
	rows, err := conn.QueryContext(context.Background(), `SELECT nextval('perrow') FROM seqrows ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	want := int64(1)
	for rows.Next() {
		var n int64
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != want {
			t.Fatalf("per-row nextval = %d, want %d", n, want)
		}
		want++
	}
	if want != 4 {
		t.Fatalf("rows = %d", want-1)
	}
	trows, err := db.Query(`SHOW TABLES`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = trows.Close() }()
	for trows.Next() {
		var name string
		_ = trows.Scan(&name)
		if strings.Contains(name, "pgseq") || name == "_treedb_sql_sequences" {
			t.Fatalf("reserved table leaked: %q", name)
		}
	}
}

func TestPGSeq_PooledConnReuseResetsSession(t *testing.T) {
	db, done := openSeqDB(t)
	defer done()
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seqInt(t, c1, `SELECT nextval('pool')`)
	_ = c1.Close() // returns the driver conn to the pool
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c2.Close() }()
	seqErr(t, c2, `SELECT currval('pool')`, "not yet defined")
	seqErr(t, c2, `SELECT lastval()`, "not yet defined")
}

func TestPGSeq_EdgeCases(t *testing.T) {
	db, done := openSeqDB(t)
	defer done()
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	// MaxInt64 overflow.
	seqInt(t, c, `SELECT setval('big', 9223372036854775807)`)
	seqErr(t, c, `SELECT nextval('big')`, "maximum value")
	// MinInt64 with is_called=false is rejected rather than wrapping.
	seqErr(t, c, `SELECT setval('mn', -9223372036854775807 - 1, false)`, "out of bounds")
	// Negative values with is_called=false behave normally.
	seqInt(t, c, `SELECT setval('neg', -5, false)`)
	if got := seqInt(t, c, `SELECT nextval('neg')`); got != -5 {
		t.Fatalf("nextval = %d", got)
	}
	// Name validation.
	seqErr(t, c, `SELECT nextval(42)`, "must be text")
	seqErr(t, c, `SELECT nextval('')`, "invalid sequence name")
	seqErr(t, c, `SELECT nextval('   ')`, "invalid sequence name")
	seqErr(t, c, `SELECT nextval('public.')`, "invalid sequence name")
	seqErr(t, c, `SELECT nextval('other.s')`, "invalid sequence name")
	seqErr(t, c, `SELECT nextval('a.b.c')`, "invalid sequence name")
	seqErr(t, c, `SELECT nextval('"unterminated')`, "invalid sequence name")
	var nn int64
	if err := c.QueryRowContext(context.Background(), `SELECT nextval($1)`, "s1\x00x").Scan(&nn); err == nil || !strings.Contains(err.Error(), "invalid sequence name") {
		t.Fatalf("NUL name: err = %v", err)
	}
	// Quoted identifiers preserve case; unquoted fold.
	if got := seqInt(t, c, `SELECT nextval('public."MixedCase"')`); got != 1 {
		t.Fatalf("quoted nextval = %d", got)
	}
	if got := seqInt(t, c, `SELECT currval('"MixedCase"')`); got != 1 {
		t.Fatalf("quoted currval = %d", got)
	}
	seqErr(t, c, `SELECT currval('mixedcase')`, "not yet defined")
	// NULL propagation.
	var ns stdsql.NullInt64
	for _, q := range []string{`SELECT currval(NULL)`, `SELECT setval(NULL, 1)`, `SELECT setval('x', 1, NULL)`} {
		if err := c.QueryRowContext(context.Background(), q).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("%s = %v, %v", q, ns, err)
		}
	}
}

func TestPGSeq_UpdateReturningRejectedAndCatalogHidden(t *testing.T) {
	db, done := openSeqDB(t)
	defer done()
	if _, err := db.Exec(`CREATE TABLE ur (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ur VALUES (1, 1), (2, 2)`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`UPDATE ur SET v = v + 1 RETURNING nextval('ur_seq')`)
	if err == nil {
		_ = rows.Close()
		t.Fatalf("expected UPDATE ... RETURNING nextval to fail closed")
	}
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("err = %v, want ErrUnsupportedSQL", err)
	}
	seqInt2 := db.QueryRow(`SELECT nextval('ur_seq')`)
	var n int64
	if err := seqInt2.Scan(&n); err != nil || n != 1 {
		t.Fatalf("sequence advanced by rejected statement: %d, %v", n, err)
	}
	crows, err := db.Query(`SELECT relname FROM pg_catalog.pg_class`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = crows.Close() }()
	for crows.Next() {
		var name string
		_ = crows.Scan(&name)
		if name == "_treedb_sql_sequences" {
			t.Fatalf("reserved sequences collection leaked into pg_class")
		}
	}
}
