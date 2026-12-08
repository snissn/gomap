package sql_test

import (
	stdsql "database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

// qsResult returns the column names and stringified row values of q.
func qsResult(t *testing.T, db *stdsql.DB, q string) ([]string, [][]string) {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("%s: columns: %v", q, err)
	}
	var out [][]string
	for rows.Next() {
		vals := make([]stdsql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("%s: scan: %v", q, err)
		}
		row := make([]string, len(cols))
		for i, v := range vals {
			if v.Valid {
				row[i] = v.String
			} else {
				row[i] = "<NULL>"
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: rows: %v", q, err)
	}
	return cols, out
}

func qsSetup(t *testing.T) *stdsql.DB {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })
	for _, stmt := range []string{
		`CREATE TABLE qs_a (id BIGINT PRIMARY KEY, b TEXT)`,
		`CREATE TABLE qs_c (id BIGINT PRIMARY KEY, c TEXT, d BIGINT)`,
		`INSERT INTO qs_a (id, b) VALUES (1, 'x'), (2, 'y')`,
		`INSERT INTO qs_c (id, c, d) VALUES (1, 'p', 10), (2, 'q', 20)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return db
}

func TestQualifiedStarW5_Expansion(t *testing.T) {
	db := qsSetup(t)

	// Reference full-row shapes (bare * over a single source).
	aCols, aRows := qsResult(t, db, `SELECT * FROM (SELECT * FROM qs_a) s ORDER BY id`)
	cCols, cRows := qsResult(t, db, `SELECT * FROM (SELECT * FROM qs_c) s ORDER BY id`)
	if len(aCols) < 2 || aCols[len(aCols)-2] != "id" || aCols[len(aCols)-1] != "b" {
		t.Fatalf("unexpected qs_a reference columns %v", aCols)
	}
	if len(aRows) != 2 || len(cRows) != 2 {
		t.Fatalf("unexpected reference rows a=%v c=%v", aRows, cRows)
	}

	concat := func(parts ...[]string) []string {
		var out []string
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}

	cases := []struct {
		q        string
		wantCols []string
		wantRows [][]string
	}{
		{`SELECT t1.* FROM qs_a t1 ORDER BY id`, aCols, aRows},
		{`SELECT qs_a.* FROM qs_a ORDER BY id`, aCols, aRows},
		{`SELECT public.qs_a.* FROM qs_a ORDER BY id`, aCols, aRows},
		{`SELECT qs_a.* FROM public.qs_a ORDER BY id`, aCols, aRows},
		{
			`SELECT t1.*, t2.c FROM qs_a t1 JOIN qs_c t2 ON t1.id = t2.id ORDER BY t1.id`,
			concat(aCols, []string{"t2.c"}),
			[][]string{concat(aRows[0], []string{"p"}), concat(aRows[1], []string{"q"})},
		},
		{
			`SELECT t2.*, t1.b FROM qs_a t1 JOIN qs_c t2 ON t1.id = t2.id ORDER BY t1.id`,
			concat(cCols, []string{"t1.b"}),
			[][]string{concat(cRows[0], []string{"x"}), concat(cRows[1], []string{"y"})},
		},
		{
			`SELECT t1.*, t2.* FROM qs_a t1, qs_c t2 WHERE t1.id = t2.id ORDER BY t1.id`,
			concat(aCols, cCols),
			[][]string{concat(aRows[0], cRows[0]), concat(aRows[1], cRows[1])},
		},
		{
			`SELECT d.* FROM (SELECT id, b AS bb FROM qs_a) d ORDER BY id`,
			[]string{"id", "bb"},
			[][]string{{"1", "x"}, {"2", "y"}},
		},
		{
			`WITH w AS (SELECT id, c FROM qs_c) SELECT w.*, 7 AS k FROM w ORDER BY id`,
			[]string{"id", "c", "k"},
			[][]string{{"1", "p", "7"}, {"2", "q", "7"}},
		},
		{
			`SELECT s.* FROM (SELECT t1.id, t2.d FROM qs_a t1 JOIN qs_c t2 ON t1.id = t2.id) s ORDER BY id DESC`,
			[]string{"id", "d"},
			[][]string{{"2", "20"}, {"1", "10"}},
		},
		{
			`SELECT * FROM (SELECT t2.* FROM qs_a t1 JOIN qs_c t2 ON t1.id = t2.id) s ORDER BY id`,
			cCols,
			cRows,
		},
		{
			`SELECT g.* FROM generate_series(1, 2) g(n)`,
			[]string{"n"},
			[][]string{{"1"}, {"2"}},
		},
	}
	for _, tc := range cases {
		cols, rows := qsResult(t, db, tc.q)
		if !reflect.DeepEqual(cols, tc.wantCols) {
			t.Fatalf("%s: columns %v, want %v", tc.q, cols, tc.wantCols)
		}
		if !reflect.DeepEqual(rows, tc.wantRows) {
			t.Fatalf("%s: rows %v, want %v", tc.q, rows, tc.wantRows)
		}
	}
}

func TestQualifiedStarW5_Errors(t *testing.T) {
	db := qsSetup(t)

	missing := []struct{ q, name string }{
		{`SELECT x.* FROM qs_a t1`, "x"},
		{`SELECT t3.*, t1.b FROM qs_a t1 JOIN qs_c t2 ON t1.id = t2.id`, "t3"},
		{`SELECT x.*`, "x"},
	}
	for _, tc := range missing {
		_, err := db.Query(tc.q)
		want := `missing FROM-clause entry for table "` + tc.name + `"`
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: err %v, want %q", tc.q, err, want)
		}
	}

	if _, err := db.Query(`SELECT qs_a.* FROM qs_a t1`); err == nil || !strings.Contains(err.Error(), `invalid reference to FROM-clause entry for table "qs_a"`) {
		t.Fatalf("aliased table name qualifier: err %v", err)
	}

	unsupported := []string{
		`SELECT t1.* AS z FROM qs_a t1`,
		`SELECT count(t1.*) FROM qs_a t1`,
		`SELECT db.public.qs_a.* FROM qs_a`,
	}
	for _, q := range unsupported {
		_, err := db.Query(q)
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: err %v, want ErrUnsupportedSQL", q, err)
		}
	}

	// Outer-query qualified star inside a scalar subquery must not execute.
	if _, err := db.Query(`SELECT (SELECT o.* FROM qs_c WHERE qs_c.id = 1) FROM qs_a o`); err == nil {
		t.Fatalf("outer qualified star in scalar subquery: expected error")
	}

	// Qualified star stays rejected outside the SELECT list.
	if _, err := db.Query(`SELECT id FROM qs_a t1 WHERE t1.* IS NOT NULL`); err == nil {
		t.Fatalf("qualified star in WHERE: expected error")
	}
}

func TestQualifiedStarW5_CTAS(t *testing.T) {
	db := qsSetup(t)
	if _, err := db.Exec(`CREATE TABLE qs_ctas AS SELECT t2.*, t1.b FROM qs_a t1 JOIN qs_c t2 ON t1.id = t2.id`); err != nil {
		t.Fatalf("CTAS with qualified star: %v", err)
	}
	cCols, _ := qsResult(t, db, `SELECT * FROM (SELECT * FROM qs_c) s`)
	cols, rows := qsResult(t, db, `SELECT * FROM (SELECT * FROM qs_ctas) s ORDER BY id`)
	want := append(append([]string(nil), cCols...), "b")
	if !reflect.DeepEqual(cols, want) {
		t.Fatalf("CTAS columns %v, want %v", cols, want)
	}
	if len(rows) != 2 || rows[0][len(rows[0])-1] != "x" || rows[1][len(rows[1])-1] != "y" {
		t.Fatalf("CTAS rows %v", rows)
	}
}
