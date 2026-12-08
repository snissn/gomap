package sql_test

import (
	"errors"
	"reflect"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

// TestJoinOnExprW5 covers parenthesized and general boolean JOIN ... ON
// conditions (#6844).
func TestJoinOnExprW5(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	for _, stmt := range []string{
		`CREATE TABLE ja (id INT PRIMARY KEY, x INT, y INT)`,
		`CREATE TABLE jb (id INT PRIMARY KEY, x INT, y INT)`,
		`INSERT INTO ja (id, x, y) VALUES (1, 1, 10)`,
		`INSERT INTO ja (id, x, y) VALUES (2, 2, 20)`,
		`INSERT INTO ja (id, x, y) VALUES (3, 3, 30)`,
		`INSERT INTO jb (id, x, y) VALUES (1, 1, 10)`,
		`INSERT INTO jb (id, x, y) VALUES (2, 2, 99)`,
		`INSERT INTO jb (id, x, y) VALUES (3, 4, 40)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	cases := []struct {
		q    string
		want []string
	}{
		// Parenthesized equality conjunction (the issue repro).
		{`SELECT ja.id, jb.id FROM ja JOIN jb ON (ja.x = jb.x AND ja.y = jb.y) ORDER BY ja.id`,
			[]string{"1", "1"}},
		// Parenthesized single equality keeps the equi-join fast path.
		{`SELECT ja.id, jb.id FROM ja JOIN jb ON (ja.x = jb.x) ORDER BY ja.id`,
			[]string{"1", "1", "2", "2"}},
		// Operands written right-then-left.
		{`SELECT a.id, b.id FROM ja a INNER JOIN jb b ON b.x = a.x AND b.y = a.y ORDER BY a.id`,
			[]string{"1", "1"}},
		// LEFT JOIN: a failing non-equi filter null-extends instead of dropping rows.
		{`SELECT a.id, b.id FROM ja a LEFT JOIN jb b ON a.x = b.x AND b.y > 15 ORDER BY a.id`,
			[]string{"1", "<NULL>", "2", "2", "3", "<NULL>"}},
		// LEFT JOIN: a condition on the preserved side only filters matches.
		{`SELECT a.id, b.id FROM ja a LEFT JOIN jb b ON a.x = b.x AND a.id = 2 ORDER BY a.id`,
			[]string{"1", "<NULL>", "2", "2", "3", "<NULL>"}},
		// RIGHT JOIN with a conjunction.
		{`SELECT a.id, b.id FROM ja a RIGHT JOIN jb b ON (a.x = b.x AND a.y = b.y) ORDER BY b.id`,
			[]string{"1", "1", "<NULL>", "2", "<NULL>", "3"}},
		// Pure non-equality join (nested loop).
		{`SELECT a.id, b.id FROM ja a JOIN jb b ON a.y < b.y ORDER BY a.id, b.id`,
			[]string{"1", "2", "1", "3", "2", "2", "2", "3", "3", "2", "3", "3"}},
		// OR across conditions.
		{`SELECT a.id, b.id FROM ja a JOIN jb b ON a.id = b.id OR (a.id = 1 AND b.id = 3) ORDER BY a.id, b.id`,
			[]string{"1", "1", "1", "3", "2", "2", "3", "3"}},
		// NOT.
		{`SELECT a.id, b.id FROM ja a JOIN jb b ON a.x = b.x AND NOT (a.y = b.y) ORDER BY a.id`,
			[]string{"2", "2"}},
		// ON true / ON false.
		{`SELECT count(*) FROM ja JOIN jb ON true`, []string{"9"}},
		{`SELECT count(*) FROM ja JOIN jb ON false`, []string{"0"}},
		{`SELECT count(*), count(ja.id), count(jb.id) FROM ja FULL JOIN jb ON false`, []string{"6", "3", "3"}},
		// FULL JOIN with a non-equi residual.
		{`SELECT count(*) FROM ja a FULL OUTER JOIN jb b ON a.x = b.x AND a.y <> b.y`, []string{"5"}},
		// Chained joins with general ON conditions.
		{`SELECT a.id, c.id FROM ja a JOIN jb b ON (a.id = b.id) JOIN jb c ON (c.y > b.y AND c.id <> a.id) ORDER BY a.id, c.id`,
			[]string{"1", "2", "1", "3", "3", "2"}},
		// Literal comparison in ON plus WHERE.
		{`SELECT a.id, b.id FROM ja a JOIN jb b ON a.id = b.id AND b.y >= 40 WHERE a.id > 1 ORDER BY a.id`,
			[]string{"2", "2", "3", "3"}},
	}
	for _, tc := range cases {
		got := w4Strings(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.q, got, tc.want)
		}
	}

	for _, bad := range []string{
		`SELECT * FROM ja JOIN jb ON ja.id IN (SELECT id FROM jb)`,
		`SELECT * FROM ja JOIN jb ON EXISTS (SELECT 1 FROM jb)`,
		`SELECT * FROM ja JOIN jb ON count(*) > 0`,
	} {
		rows, err := db.Query(bad)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("%s: expected ErrUnsupportedSQL, got nil", bad)
		}
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: expected ErrUnsupportedSQL, got %v", bad, err)
		}
	}

	// Outer references from a correlated subquery inside JOIN ON fail closed.
	rows, err := db.Query(`SELECT a.id FROM ja a WHERE EXISTS (SELECT 1 FROM jb b JOIN jb c ON c.id = b.id AND c.y = a.y)`)
	if err == nil {
		_ = rows.Close()
		t.Fatalf("correlated JOIN ON: expected error, got nil")
	}
}

func TestJoinOnExprW5_ParseShape(t *testing.T) {
	stmt, err := tdbsql.Parse(`SELECT * FROM ja JOIN jb ON (ja.x = jb.x)`)
	if err != nil {
		t.Fatal(err)
	}
	sel := stmt.(*tdbsql.SelectStmt)
	if sel.Join.LeftField != "ja.x" || sel.Join.RightField != "jb.x" || sel.Join.OnExpr != nil {
		t.Fatalf("parenthesized equality should use equi fields, got %+v", sel.Join)
	}
	if sel.HasExtended {
		t.Fatalf("simple equi-join should stay on the native path")
	}

	stmt, err = tdbsql.Parse(`SELECT * FROM ja JOIN jb ON ja.x = jb.x AND ja.y < jb.y`)
	if err != nil {
		t.Fatal(err)
	}
	sel = stmt.(*tdbsql.SelectStmt)
	if sel.Join.OnExpr == nil || sel.Join.LeftField != "" || !sel.HasExtended {
		t.Fatalf("general ON should carry OnExpr and route extended, got %+v", sel.Join)
	}
}
