package sql_test

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestWithRecursiveW5_Fixpoint(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	for _, stmt := range []string{
		`CREATE TABLE w5edges (id BIGINT PRIMARY KEY, src INT, dst INT) ENGINE = row`,
		`INSERT INTO w5edges VALUES (1, 1, 2), (2, 2, 3), (3, 3, 4), (4, 4, 2), (5, 7, 8)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	cases := []struct {
		q    string
		want []string
	}{
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) SELECT n FROM t`,
			[]string{"1", "2", "3", "4", "5"}},
		{`WITH RECURSIVE t(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT n FROM t`,
			[]string{"1", "2", "3"}},
		// Column names from the non-recursive term when no alias list is given.
		{`WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT n FROM t`,
			[]string{"1", "2", "3"}},
		// UNION (dedup) terminates on a cyclic graph: 1->2->3->4->2.
		{`WITH RECURSIVE r(node) AS (SELECT 1 UNION SELECT e.dst FROM w5edges e JOIN r ON e.src = r.node) SELECT node FROM r ORDER BY node`,
			[]string{"1", "2", "3", "4"}},
		// UNION also removes duplicates produced inside the non-recursive term.
		{`WITH RECURSIVE r(x) AS (VALUES (1), (1) UNION SELECT x FROM r) SELECT count(*) FROM r`,
			[]string{"1"}},
		// Multiple CTEs, only one recursive, referencing an earlier plain CTE.
		{`WITH RECURSIVE lim AS (SELECT 4 AS m), t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t, lim WHERE n < lim.m) SELECT n FROM t ORDER BY n DESC`,
			[]string{"4", "3", "2", "1"}},
		// UNION ALL body without a self-reference is evaluated once.
		{`WITH RECURSIVE u(a) AS (SELECT 1 UNION ALL SELECT 2) SELECT a FROM u`,
			[]string{"1", "2"}},
		// Plain CTE under WITH RECURSIVE.
		{`WITH RECURSIVE p AS (SELECT 5 AS v) SELECT v FROM p`,
			[]string{"5"}},
		// Multi-column working table.
		{`WITH RECURSIVE fib(i, a, b) AS (SELECT 1, 0, 1 UNION ALL SELECT i + 1, b, a + b FROM fib WHERE i < 7) SELECT a FROM fib`,
			[]string{"0", "1", "1", "2", "3", "5", "8"}},
	}
	for _, tc := range cases {
		got := w4Strings(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.q, got, tc.want)
		}
	}
}

func TestWithRecursiveW5_MemoryBudget(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(1<<20))
	defer func() { _ = db.Close() }()

	rows, err := db.Query(`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) SELECT count(*) FROM t`)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		_ = rows.Close()
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) && (err == nil || !strings.Contains(err.Error(), "memory limit")) {
		t.Fatalf("unbounded recursion: got %v, want memory limit error", err)
	}
}

func TestWithRecursiveW5_FailClosed(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q   string
		sub string
	}{
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SEARCH DEPTH FIRST BY n SET ord SELECT * FROM t`, "SEARCH/CYCLE"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) CYCLE n SET is_cycle USING path SELECT * FROM t`, "SEARCH/CYCLE"},
		{`WITH RECURSIVE t(n) AS (SELECT n FROM t UNION ALL SELECT 1) SELECT * FROM t`, "non-recursive term"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT a.n + 1 FROM t a, t b WHERE a.n < 3) SELECT * FROM t`, "more than once"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n IN (SELECT n FROM t)) SELECT * FROM t`, "within a subquery"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT x.n FROM (SELECT n + 1 AS n FROM t) x WHERE x.n < 3) SELECT * FROM t`, "within a subquery"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT max(n) + 1 FROM t) SELECT * FROM t`, "aggregate functions"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3 ORDER BY 1) SELECT * FROM t`, "ORDER BY in a recursive query"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t LIMIT 3) SELECT * FROM t`, "LIMIT in a recursive query"},
		{`WITH RECURSIVE t(n) AS (SELECT n FROM t) SELECT * FROM t`, "does not have the form"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 INTERSECT SELECT n FROM t) SELECT * FROM t`, "INTERSECT/EXCEPT"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT 2 UNION ALL SELECT n + 1 FROM t) SELECT * FROM t`, "multiple set operations"},
		{`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n, n FROM t WHERE n < 3) SELECT * FROM t`, "same number of columns"},
	}
	for _, tc := range cases {
		rows, err := db.Query(tc.q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), tc.sub) {
			t.Fatalf("%s: got %v, want error containing %q", tc.q, err, tc.sub)
		}
	}
	if _, err := db.Query(`WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n FROM t) SEARCH BREADTH FIRST BY n SET o SELECT * FROM t`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("SEARCH: got %v, want ErrUnsupportedSQL", err)
	}
}
