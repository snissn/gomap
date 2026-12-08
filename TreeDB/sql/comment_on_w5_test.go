package sql_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w5CommentDB(t *testing.T) (*collections.CollectionManager, func(q string) error, func()) {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	db := tdbsql.OpenDB(mgr)
	exec := func(q string) error {
		_, err := db.Exec(q)
		return err
	}
	return mgr, exec, func() {
		_ = db.Close()
		cleanup()
	}
}

func w5MustExec(t *testing.T, exec func(string) error, q string) {
	t.Helper()
	if err := exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func w5WantComment(t *testing.T, mgr *collections.CollectionManager, kind, table, name, want string, wantOK bool) {
	t.Helper()
	got, ok, err := tdbsql.LookupCommentForTest(mgr, kind, table, name)
	if err != nil {
		t.Fatalf("lookup %s %s.%s: %v", kind, table, name, err)
	}
	if ok != wantOK || got != want {
		t.Fatalf("comment %s %s.%s = (%q,%v), want (%q,%v)", kind, table, name, got, ok, want, wantOK)
	}
}

func TestCommentOnW5_StoreAndClear(t *testing.T) {
	mgr, exec, done := w5CommentDB(t)
	defer done()

	w5MustExec(t, exec, `CREATE TABLE ct (id BIGINT PRIMARY KEY, label TEXT)`)
	w5MustExec(t, exec, `CREATE VIEW cv AS SELECT id FROM ct`)

	w5MustExec(t, exec, `COMMENT ON TABLE ct IS 'the table'`)
	w5WantComment(t, mgr, "TABLE", "ct", "", "the table", true)
	w5MustExec(t, exec, `COMMENT ON TABLE public.ct IS 'it''s replaced';`)
	w5WantComment(t, mgr, "TABLE", "ct", "", "it's replaced", true)

	w5MustExec(t, exec, `COMMENT ON COLUMN ct.label IS E'line\none'`)
	w5WantComment(t, mgr, "COLUMN", "ct", "label", "line\none", true)
	w5MustExec(t, exec, `COMMENT ON COLUMN public.ct.id IS 'pk'`)
	w5WantComment(t, mgr, "COLUMN", "ct", "id", "pk", true)

	w5MustExec(t, exec, `COMMENT ON VIEW cv IS 'a view'`)
	w5WantComment(t, mgr, "VIEW", "cv", "", "a view", true)
	w5MustExec(t, exec, `COMMENT ON COLUMN cv.id IS 'view col'`)
	w5WantComment(t, mgr, "COLUMN", "cv", "id", "view col", true)

	// IS NULL and IS '' both drop the comment; dropping a missing comment is fine.
	w5MustExec(t, exec, `COMMENT ON TABLE ct IS NULL`)
	w5WantComment(t, mgr, "TABLE", "ct", "", "", false)
	w5MustExec(t, exec, `COMMENT ON COLUMN ct.label IS ''`)
	w5WantComment(t, mgr, "COLUMN", "ct", "label", "", false)
	w5MustExec(t, exec, `COMMENT ON TABLE ct IS NULL`)
	w5WantComment(t, mgr, "COLUMN", "ct", "id", "pk", true)
}

func TestCommentOnW5_Index(t *testing.T) {
	mgr, exec, done := w5CommentDB(t)
	defer done()

	w5MustExec(t, exec, `CREATE TABLE ci (id BIGINT PRIMARY KEY, sku TEXT)`)
	w5MustExec(t, exec, `CREATE INDEX ci_sku ON ci (sku)`)
	w5MustExec(t, exec, `COMMENT ON INDEX ci_sku IS 'sku lookup'`)
	w5WantComment(t, mgr, "INDEX", "", "ci_sku", "sku lookup", true)

	err := exec(`COMMENT ON INDEX nope_idx IS 'x'`)
	if err == nil || err.Error() != `relation "nope_idx" does not exist` {
		t.Fatalf("missing index: got %v", err)
	}
}

func TestCommentOnW5_ValidationErrors(t *testing.T) {
	_, exec, done := w5CommentDB(t)
	defer done()

	w5MustExec(t, exec, `CREATE TABLE ce (id BIGINT PRIMARY KEY, a TEXT)`)
	w5MustExec(t, exec, `CREATE VIEW cev AS SELECT id FROM ce`)

	cases := []struct {
		q, want string
		notFnd  bool
	}{
		{`COMMENT ON TABLE missing IS 'x'`, `relation "missing" does not exist`, true},
		{`COMMENT ON VIEW missing IS 'x'`, `relation "missing" does not exist`, true},
		{`COMMENT ON COLUMN missing.a IS 'x'`, `relation "missing" does not exist`, true},
		{`COMMENT ON CONSTRAINT c1 ON missing IS 'x'`, `relation "missing" does not exist`, true},
		{`COMMENT ON COLUMN ce.nope IS 'x'`, `column "nope" of relation "ce" does not exist`, false},
		{`COMMENT ON TABLE cev IS 'x'`, `"cev" is not a table`, false},
		{`COMMENT ON VIEW ce IS 'x'`, `"ce" is not a view`, false},
		{`COMMENT ON SCHEMA nosuch IS 'x'`, `schema "nosuch" does not exist`, false},
	}
	for _, tc := range cases {
		err := exec(tc.q)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: got %v, want %q", tc.q, err, tc.want)
		}
		if got := errors.Is(err, collections.ErrCollectionNotFound); got != tc.notFnd {
			t.Fatalf("%s: errors.Is(ErrCollectionNotFound)=%v want %v", tc.q, got, tc.notFnd)
		}
	}
}

func TestCommentOnW5_NoOpKinds(t *testing.T) {
	_, exec, done := w5CommentDB(t)
	defer done()

	w5MustExec(t, exec, `CREATE TABLE cn (id BIGINT PRIMARY KEY)`)
	for _, q := range []string{
		`COMMENT ON SCHEMA public IS 'default schema'`,
		`COMMENT ON SEQUENCE cn_id_seq IS 'seq'`,
		`COMMENT ON CONSTRAINT cn_pkey ON cn IS 'pk'`,
		`COMMENT ON CONSTRAINT cn_pkey ON public.cn IS NULL`,
	} {
		w5MustExec(t, exec, q)
	}
}

func TestCommentOnW5_FailClosedAndSyntax(t *testing.T) {
	_, exec, done := w5CommentDB(t)
	defer done()

	w5MustExec(t, exec, `CREATE TABLE cf (id BIGINT PRIMARY KEY)`)
	for _, q := range []string{
		`COMMENT ON FUNCTION f(integer) IS 'x'`,
		`COMMENT ON TYPE mytype IS 'x'`,
		`COMMENT ON MATERIALIZED VIEW mv IS 'x'`,
		`COMMENT ON DATABASE postgres IS 'x'`,
		`COMMENT ON CONSTRAINT c ON DOMAIN d IS 'x'`,
	} {
		if err := exec(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: got %v, want ErrUnsupportedSQL", q, err)
		}
	}
	for _, q := range []string{
		`COMMENT cf IS 'x'`,
		`COMMENT ON TABLE cf 'x'`,
		`COMMENT ON TABLE cf IS 42`,
		`COMMENT ON COLUMN cf IS 'x'`,
		`COMMENT ON`,
	} {
		if err := exec(q); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("%s: got %v, want ErrSyntax", q, err)
		}
	}
}
