package sql_test

import (
	stdsql "database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func joinSubqSetup(t *testing.T) (*stdsql.DB, func() *stdsql.DB) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })
	for _, stmt := range []string{
		`CREATE TABLE js_a (id BIGINT PRIMARY KEY, name TEXT)`,
		`CREATE TABLE js_b (id BIGINT PRIMARY KEY, val BIGINT, tag TEXT)`,
		`INSERT INTO js_a (id, name) VALUES (1, 'a1'), (2, 'a2'), (3, 'a3')`,
		`INSERT INTO js_b (id, val, tag) VALUES (1, 10, 'x'), (2, 20, 'y'), (4, 40, 'z')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	openTight := func() *stdsql.DB {
		tight := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(64))
		t.Cleanup(func() { _ = tight.Close() })
		return tight
	}
	return db, openTight
}

func joinSubqQuery(t *testing.T, db *stdsql.DB, q string, args ...any) ([]string, [][]string) {
	t.Helper()
	rows, err := db.Query(q, args...)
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

func TestJoinSubqueryW6_JoinKindsAndValues(t *testing.T) {
	db, _ := joinSubqSetup(t)

	cases := []struct {
		name     string
		q        string
		args     []any
		wantCols []string
		wantRows [][]string
	}{
		{
			name:     "inner_select",
			q:        `SELECT a.id, a.name, s.val FROM js_a AS a INNER JOIN (SELECT id, val FROM js_b WHERE val >= 10) AS s ON a.id = s.id ORDER BY a.id`,
			wantCols: []string{"a.id", "a.name", "s.val"},
			wantRows: [][]string{{"1", "a1", "10"}, {"2", "a2", "20"}},
		},
		{
			name:     "bare_join_bare_alias_reversed_on",
			q:        `SELECT a.id, s.val FROM js_a a JOIN (SELECT id, val FROM js_b) s ON s.id = a.id ORDER BY a.id`,
			wantCols: []string{"a.id", "s.val"},
			wantRows: [][]string{{"1", "10"}, {"2", "20"}},
		},
		{
			name:     "left_outer_select",
			q:        `SELECT a.id, s.val FROM js_a a LEFT OUTER JOIN (SELECT id, val FROM js_b) AS s ON a.id = s.id ORDER BY a.id`,
			wantCols: []string{"a.id", "s.val"},
			wantRows: [][]string{{"1", "10"}, {"2", "20"}, {"3", "<NULL>"}},
		},
		{
			name:     "left_empty_subquery",
			q:        `SELECT a.id, s.val FROM js_a a LEFT JOIN (SELECT id, val FROM js_b WHERE id = 999) AS s ON a.id = s.id ORDER BY a.id`,
			wantCols: []string{"a.id", "s.val"},
			wantRows: [][]string{{"1", "<NULL>"}, {"2", "<NULL>"}, {"3", "<NULL>"}},
		},
		{
			name:     "right_select",
			q:        `SELECT a.name, s.id, s.val FROM js_a a RIGHT JOIN (SELECT id, val FROM js_b) AS s ON a.id = s.id ORDER BY s.id`,
			wantCols: []string{"a.name", "s.id", "s.val"},
			wantRows: [][]string{{"a1", "1", "10"}, {"a2", "2", "20"}, {"<NULL>", "4", "40"}},
		},
		{
			name:     "full_outer_select",
			q:        `SELECT a.id, s.id, s.val FROM js_a a FULL OUTER JOIN (SELECT id, val FROM js_b) AS s ON a.id = s.id ORDER BY COALESCE(a.id, s.id)`,
			wantCols: []string{"a.id", "s.id", "s.val"},
			wantRows: [][]string{
				{"1", "1", "10"},
				{"2", "2", "20"},
				{"3", "<NULL>", "<NULL>"},
				{"<NULL>", "4", "40"},
			},
		},
		{
			name:     "cross_select",
			q:        `SELECT a.id, s.k FROM js_a a CROSS JOIN (SELECT 100 AS k) AS s WHERE a.id <= 2 ORDER BY a.id`,
			wantCols: []string{"a.id", "s.k"},
			wantRows: [][]string{{"1", "100"}, {"2", "100"}},
		},
		{
			name:     "inner_values_with_col_aliases",
			q:        `SELECT a.id, v.label FROM js_a a JOIN (VALUES (1, 'one'), (4, 'four')) AS v(id, label) ON a.id = v.id ORDER BY a.id`,
			wantCols: []string{"a.id", "v.label"},
			wantRows: [][]string{{"1", "one"}},
		},
		{
			name:     "left_values_bare_alias",
			q:        `SELECT a.id, v.label FROM js_a a LEFT JOIN (VALUES (1, 'one'), (4, 'four')) v(id, label) ON a.id = v.id ORDER BY a.id`,
			wantCols: []string{"a.id", "v.label"},
			wantRows: [][]string{{"1", "one"}, {"2", "<NULL>"}, {"3", "<NULL>"}},
		},
		{
			name:     "full_values_null_key",
			q:        `SELECT a.id, v.id, v.label FROM js_a a FULL JOIN (VALUES (1, 'one'), (NULL, 'nil')) AS v(id, label) ON a.id = v.id ORDER BY a.id NULLS LAST, v.label`,
			wantCols: []string{"a.id", "v.id", "v.label"},
			wantRows: [][]string{
				{"1", "1", "one"},
				{"2", "<NULL>", "<NULL>"},
				{"3", "<NULL>", "<NULL>"},
				{"<NULL>", "<NULL>", "nil"},
			},
		},
		{
			name:     "values_partial_col_aliases",
			q:        `SELECT a.id, v.k, v.column2 FROM js_a a JOIN (VALUES (2, 'two')) AS v(k) ON a.id = v.k`,
			wantCols: []string{"a.id", "v.k", "v.column2"},
			wantRows: [][]string{{"2", "2", "two"}},
		},
		{
			name:     "select_col_aliases",
			q:        `SELECT a.id, s.k, s.v FROM js_a a JOIN (SELECT id, val FROM js_b) AS s(k, v) ON a.id = s.k ORDER BY a.id`,
			wantCols: []string{"a.id", "s.k", "s.v"},
			wantRows: [][]string{{"1", "1", "10"}, {"2", "2", "20"}},
		},
		{
			name:     "qualified_star_subquery",
			q:        `SELECT s.* FROM js_a a JOIN (SELECT id, val FROM js_b) AS s ON a.id = s.id ORDER BY s.id`,
			wantCols: []string{"id", "val"},
			wantRows: [][]string{{"1", "10"}, {"2", "20"}},
		},
		{
			name:     "qualified_star_values",
			q:        `SELECT a.id, s.* FROM js_a a JOIN (VALUES (1, 'p'), (2, 'q')) AS s(k, lbl) ON a.id = s.k ORDER BY a.id`,
			wantCols: []string{"a.id", "k", "lbl"},
			wantRows: [][]string{{"1", "1", "p"}, {"2", "2", "q"}},
		},
		{
			name:     "subquery_to_subquery_star",
			q:        `SELECT * FROM (SELECT id FROM js_a WHERE id <= 2) AS l JOIN (SELECT id, val FROM js_b) AS r ON l.id = r.id ORDER BY l.id`,
			wantCols: []string{"id", "id", "val"},
			wantRows: [][]string{{"1", "1", "10"}, {"2", "2", "20"}},
		},
		{
			name:     "chained_subquery_joins",
			q:        `SELECT a.id, s1.val, s2.lbl FROM js_a a JOIN (SELECT id, val FROM js_b) AS s1 ON a.id = s1.id LEFT JOIN (VALUES (1, 'hit')) AS s2(id, lbl) ON s1.id = s2.id ORDER BY a.id`,
			wantCols: []string{"a.id", "s1.val", "s2.lbl"},
			wantRows: [][]string{{"1", "10", "hit"}, {"2", "20", "<NULL>"}},
		},
		{
			name:     "nested_subquery_join",
			q:        `SELECT a.id, outer_s.lbl FROM js_a a JOIN (SELECT b.id, inner_s.lbl FROM js_b b JOIN (VALUES (2, 'nested')) AS inner_s(id, lbl) ON b.id = inner_s.id) AS outer_s ON a.id = outer_s.id`,
			wantCols: []string{"a.id", "outer_s.lbl"},
			wantRows: [][]string{{"2", "nested"}},
		},
		{
			name:     "general_on_expr",
			q:        `SELECT a.id, s.val FROM js_a a LEFT JOIN (SELECT id, val FROM js_b) AS s ON a.id = s.id AND s.val > 15 ORDER BY a.id`,
			wantCols: []string{"a.id", "s.val"},
			wantRows: [][]string{{"1", "<NULL>"}, {"2", "20"}, {"3", "<NULL>"}},
		},
		{
			name:     "cte_and_aggregate_subquery",
			q:        `WITH base AS (SELECT id, val FROM js_b) SELECT a.id, s.total FROM js_a a JOIN (SELECT id, SUM(val) AS total FROM base GROUP BY id) AS s ON a.id = s.id ORDER BY a.id`,
			wantCols: []string{"a.id", "s.total"},
			wantRows: [][]string{{"1", "10"}, {"2", "20"}},
		},
		{
			name:     "parameterized_join_subquery",
			q:        `SELECT a.id, s.val FROM js_a a JOIN (SELECT id, val FROM js_b WHERE val >= $1) AS s ON a.id = s.id WHERE a.id <= $2 ORDER BY a.id`,
			args:     []any{15, 3},
			wantCols: []string{"a.id", "s.val"},
			wantRows: [][]string{{"2", "20"}},
		},
		{
			name:     "non_correlated_lateral_join_subquery",
			q:        `SELECT a.id, s.val FROM js_a a JOIN LATERAL (SELECT id, val FROM js_b) AS s ON a.id = s.id ORDER BY a.id`,
			wantCols: []string{"a.id", "s.val"},
			wantRows: [][]string{{"1", "10"}, {"2", "20"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cols, rows := joinSubqQuery(t, db, tc.q, tc.args...)
			if !reflect.DeepEqual(cols, tc.wantCols) {
				t.Fatalf("cols = %v, want %v", cols, tc.wantCols)
			}
			if !reflect.DeepEqual(rows, tc.wantRows) {
				t.Fatalf("rows = %v, want %v", rows, tc.wantRows)
			}
		})
	}
}

func TestJoinSubqueryW6_FailClosedAndMemBudget(t *testing.T) {
	db, openTight := joinSubqSetup(t)

	errCases := []struct {
		name     string
		q        string
		wantErr  error
		wantText string
	}{
		{
			name:     "missing_alias_select",
			q:        `SELECT * FROM js_a a JOIN (SELECT id FROM js_b) ON a.id = 1`,
			wantErr:  tdbsql.ErrSyntax,
			wantText: "subquery in FROM must have an alias",
		},
		{
			name:     "missing_alias_values",
			q:        `SELECT * FROM js_a a JOIN (VALUES (1)) ON a.id = 1`,
			wantErr:  tdbsql.ErrSyntax,
			wantText: "subquery in FROM must have an alias",
		},
		{
			name:    "too_many_col_aliases",
			q:       `SELECT * FROM js_a a JOIN (SELECT id FROM js_b) AS s(k, extra) ON a.id = s.k`,
			wantErr: tdbsql.ErrSyntax,
		},
		{
			name:    "correlated_lateral_select",
			q:       `SELECT a.id, s.x FROM js_a a JOIN LATERAL (SELECT a.id AS x FROM js_b) AS s ON a.id = s.x`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "correlated_lateral_where",
			q:       `SELECT a.id, s.val FROM js_a a JOIN LATERAL (SELECT id, val FROM js_b WHERE js_b.id = a.id) AS s ON a.id = s.id`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "correlated_lateral_values",
			q:       `SELECT a.id, s.k FROM js_a a JOIN LATERAL (VALUES (a.id)) AS s(k) ON a.id = s.k`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
		{
			name:    "rhs_parenthesized_join_group",
			q:       `SELECT * FROM js_a a JOIN (js_b b1 JOIN js_b b2 ON b1.id = b2.id) ON a.id = b1.id`,
			wantErr: tdbsql.ErrUnsupportedSQL,
		},
	}

	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := db.Query(tc.q)
			if err == nil {
				_ = rows.Close()
				t.Fatalf("expected error (%v) for %s, got nil", tc.wantErr, tc.q)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
			if tc.wantText != "" && !strings.Contains(err.Error(), tc.wantText) {
				t.Fatalf("err = %q, want substring %q", err.Error(), tc.wantText)
			}
		})
	}

	t.Run("mem_budget_enforced", func(t *testing.T) {
		tightDB := openTight()
		rows, err := tightDB.Query(`SELECT a.id, s.val FROM js_a a JOIN (SELECT id, val FROM js_b) AS s ON a.id = s.id`)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("expected query.ErrMemoryLimitExceeded under tight MaxMemoryBytes, got nil")
		}
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("err = %v, want query.ErrMemoryLimitExceeded", err)
		}
	})
}
