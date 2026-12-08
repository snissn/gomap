package sql_test

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7LateralOpenDB(t *testing.T, opts ...tdbsql.Option) *stdsql.DB {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr, opts...)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func w7LateralExec(t *testing.T, db *stdsql.DB, stmts ...string) {
	t.Helper()
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func w7LateralQuery(t *testing.T, db *stdsql.DB, q string, args ...any) ([]string, [][]string) {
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
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("%s: scan: %v", q, err)
		}
		row := make([]string, len(cols))
		for i, v := range raw {
			switch x := v.(type) {
			case nil:
				row[i] = "NULL"
			case []byte:
				row[i] = string(x)
			default:
				row[i] = fmt.Sprint(x)
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: rows.Err: %v", q, err)
	}
	return cols, out
}

func w7LateralAssertRows(t *testing.T, db *stdsql.DB, q string, want [][]string, args ...any) {
	t.Helper()
	_, got := w7LateralQuery(t, db, q, args...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s:\ngot  %v\nwant %v", q, got, want)
	}
}

func TestW7Lateral_Subqueries(t *testing.T) {
	db := w7LateralOpenDB(t)
	w7LateralExec(t, db,
		`CREATE TABLE lat_users (id BIGINT PRIMARY KEY, name TEXT, lim BIGINT)`,
		`INSERT INTO lat_users VALUES (1, 'alice', 2), (2, 'bob', 1), (3, 'carol', 2)`,
		`CREATE TABLE lat_orders (id BIGINT PRIMARY KEY, user_id BIGINT, amount BIGINT)`,
		`INSERT INTO lat_orders VALUES (10, 1, 100), (11, 1, 250), (12, 1, 50), (20, 2, 75)`,
	)

	// Comma-join correlated LATERAL projection (qualified and unqualified outer refs).
	w7LateralAssertRows(t, db,
		`SELECT u.id, s.k FROM lat_users u, LATERAL (SELECT u.lim * 10 AS k) s ORDER BY u.id`,
		[][]string{{"1", "20"}, {"2", "10"}, {"3", "20"}},
	)
	w7LateralAssertRows(t, db,
		`SELECT u.id, s.k FROM lat_users u, LATERAL (SELECT name AS k) s ORDER BY u.id`,
		[][]string{{"1", "alice"}, {"2", "bob"}, {"3", "carol"}},
	)

	// Default column name preserved when projecting an unaliased outer column.
	cols, rows := w7LateralQuery(t, db,
		`SELECT u.id, s.name FROM lat_users u, LATERAL (SELECT u.name) s ORDER BY u.id`,
	)
	if !reflect.DeepEqual(cols, []string{"u.id", "s.name"}) {
		t.Fatalf("cols = %v, want [u.id s.name]", cols)
	}
	if !reflect.DeepEqual(rows, [][]string{{"1", "alice"}, {"2", "bob"}, {"3", "carol"}}) {
		t.Fatalf("rows = %v", rows)
	}

	// CROSS JOIN LATERAL top-N per group with correlated LIMIT.
	w7LateralAssertRows(t, db,
		`SELECT u.id, o.id, o.amount
		 FROM lat_users u
		 CROSS JOIN LATERAL (
			SELECT id, amount FROM lat_orders WHERE user_id = u.id ORDER BY amount DESC LIMIT u.lim
		 ) o
		 ORDER BY u.id, o.amount DESC`,
		[][]string{
			{"1", "11", "250"},
			{"1", "10", "100"},
			{"2", "20", "75"},
		},
	)

	// LEFT JOIN LATERAL ... ON true preserves null-padding when subquery yields 0 rows (user 3).
	w7LateralAssertRows(t, db,
		`SELECT u.id, o.id, o.amount
		 FROM lat_users u
		 LEFT JOIN LATERAL (
			SELECT id, amount FROM lat_orders WHERE user_id = u.id ORDER BY amount DESC LIMIT 1
		 ) o ON true
		 ORDER BY u.id`,
		[][]string{
			{"1", "11", "250"},
			{"2", "20", "75"},
			{"3", "NULL", "NULL"},
		},
	)

	// LEFT JOIN LATERAL with non-trivial ON condition null-pads rows whose right matches fail ON.
	w7LateralAssertRows(t, db,
		`SELECT u.id, o.amount
		 FROM lat_users u
		 LEFT JOIN LATERAL (
			SELECT amount FROM lat_orders WHERE user_id = u.id
		 ) o ON o.amount >= 100
		 ORDER BY u.id, o.amount`,
		[][]string{
			{"1", "100"},
			{"1", "250"},
			{"2", "NULL"},
			{"3", "NULL"},
		},
	)

	// INNER JOIN LATERAL ... ON with equality and parameters.
	w7LateralAssertRows(t, db,
		`SELECT u.id, o.amount
		 FROM lat_users u
		 INNER JOIN LATERAL (
			SELECT user_id, amount FROM lat_orders WHERE user_id = u.id AND amount >= $1
		 ) o ON u.id = o.user_id
		 ORDER BY u.id, o.amount`,
		[][]string{
			{"1", "100"},
			{"1", "250"},
		},
		100,
	)

	// Correlated LATERAL (VALUES (...)) with column aliases.
	w7LateralAssertRows(t, db,
		`SELECT u.id, v.label, v.doubled
		 FROM lat_users u
		 JOIN LATERAL (VALUES (u.name, u.lim * 2)) AS v(label, doubled) ON v.doubled > 2
		 ORDER BY u.id`,
		[][]string{
			{"1", "alice", "4"},
			{"3", "carol", "4"},
		},
	)

	// Nested scalar subquery inside correlated LATERAL.
	w7LateralAssertRows(t, db,
		`SELECT u.id, s.k FROM lat_users u, LATERAL (SELECT (SELECT u.lim) AS k) s ORDER BY u.id`,
		[][]string{{"1", "2"}, {"2", "1"}, {"3", "2"}},
	)

	// Inner column shadowing: unqualified `id` inside LATERAL refers to lat_orders.id, not lat_users.id.
	w7LateralAssertRows(t, db,
		`SELECT u.id, o.id FROM lat_users u CROSS JOIN LATERAL (SELECT id FROM lat_orders WHERE user_id = u.id) o ORDER BY u.id, o.id`,
		[][]string{{"1", "10"}, {"1", "11"}, {"1", "12"}, {"2", "20"}},
	)

	// Empty outer input preserves output columns and returns 0 rows.
	emptyCols, emptyRows := w7LateralQuery(t, db,
		`SELECT u.id, s.k FROM (SELECT id, lim FROM lat_users WHERE id < 0) u LEFT JOIN LATERAL (SELECT u.lim AS k) s ON true`,
	)
	if !reflect.DeepEqual(emptyCols, []string{"u.id", "s.k"}) {
		t.Fatalf("emptyCols = %v, want [u.id s.k]", emptyCols)
	}
	if len(emptyRows) != 0 {
		t.Fatalf("emptyRows = %v, want empty", emptyRows)
	}

	// Qualified star with correlated LATERAL.
	w7LateralAssertRows(t, db,
		`SELECT s.* FROM lat_users u CROSS JOIN LATERAL (SELECT u.id AS uid, u.lim AS ulim) s WHERE u.id <= 2 ORDER BY s.uid`,
		[][]string{{"1", "2"}, {"2", "1"}},
	)
}

func TestW7Lateral_TableFunctions(t *testing.T) {
	db := w7LateralOpenDB(t)
	w7LateralExec(t, db,
		`CREATE TABLE lat_src (id BIGINT PRIMARY KEY, n BIGINT, csv TEXT, arr INT[], jarr JSONB, jobj JSONB)`,
		`INSERT INTO lat_src VALUES
			(1, 2, 'a,b', ARRAY[10, 20], '[{"name":"x","qty":3},{"name":"y","qty":4}]', '{"k1":1,"k2":"two"}'),
			(2, 0, NULL, ARRAY[]::INT[], '[]', '{}'),
			(3, NULL, 'solo', NULL, NULL, NULL)`,
	)

	// Correlated unnest + WITH ORDINALITY + LEFT JOIN LATERAL null-padding.
	w7LateralAssertRows(t, db,
		`SELECT t.id, u.x, u.ord
		 FROM lat_src t
		 CROSS JOIN LATERAL unnest(t.arr) WITH ORDINALITY AS u(x, ord)
		 ORDER BY t.id, u.ord`,
		[][]string{{"1", "10", "1"}, {"1", "20", "2"}},
	)
	w7LateralAssertRows(t, db,
		`SELECT t.id, u.x
		 FROM lat_src t
		 LEFT JOIN LATERAL unnest(t.arr) AS u(x) ON true
		 ORDER BY t.id, u.x`,
		[][]string{{"1", "10"}, {"1", "20"}, {"2", "NULL"}, {"3", "NULL"}},
	)
	// Schema-qualified pg_catalog.unnest and scalar subquery arg.
	w7LateralAssertRows(t, db,
		`SELECT t.id, u.x FROM lat_src t, LATERAL pg_catalog.unnest(ARRAY[t.id * 10]) AS u(x) ORDER BY t.id`,
		[][]string{{"1", "10"}, {"2", "20"}, {"3", "30"}},
	)
	w7LateralAssertRows(t, db,
		`SELECT t.id, u.x FROM lat_src t, LATERAL unnest((SELECT ARRAY[t.id])) AS u(x) ORDER BY t.id`,
		[][]string{{"1", "1"}, {"2", "2"}, {"3", "3"}},
	)

	// Correlated generate_series (CROSS JOIN and LEFT JOIN null-padding on n=0 and n=NULL).
	w7LateralAssertRows(t, db,
		`SELECT t.id, g.i FROM lat_src t CROSS JOIN LATERAL generate_series(1, t.n) AS g(i) ORDER BY t.id, g.i`,
		[][]string{{"1", "1"}, {"1", "2"}},
	)
	w7LateralAssertRows(t, db,
		`SELECT t.id, g.i FROM lat_src t LEFT JOIN LATERAL generate_series(1, t.n) AS g(i) ON true ORDER BY t.id, g.i`,
		[][]string{{"1", "1"}, {"1", "2"}, {"2", "NULL"}, {"3", "NULL"}},
	)

	// Correlated jsonb_array_elements / jsonb_array_elements_text / WITH ORDINALITY.
	w7LateralAssertRows(t, db,
		`SELECT t.id, e.value, e.ordinality
		 FROM lat_src t
		 CROSS JOIN LATERAL jsonb_array_elements(t.jarr) WITH ORDINALITY AS e
		 ORDER BY t.id, e.ordinality`,
		[][]string{
			{"1", `{"name":"x","qty":3}`, "1"},
			{"1", `{"name":"y","qty":4}`, "2"},
		},
	)
	w7LateralAssertRows(t, db,
		`SELECT t.id, e.val
		 FROM lat_src t
		 LEFT JOIN LATERAL jsonb_array_elements_text(t.jarr) AS e(val) ON true
		 ORDER BY t.id, e.val`,
		[][]string{
			{"1", `{"name":"x","qty":3}`},
			{"1", `{"name":"y","qty":4}`},
			{"2", "NULL"},
			{"3", "NULL"},
		},
	)

	// Correlated jsonb_each / jsonb_each_text / json_each_text + LEFT JOIN null-padding.
	w7LateralAssertRows(t, db,
		`SELECT t.id, kv.key, kv.value
		 FROM lat_src t
		 CROSS JOIN LATERAL jsonb_each(t.jobj) AS kv
		 ORDER BY t.id, kv.key`,
		[][]string{
			{"1", "k1", "1"},
			{"1", "k2", `"two"`},
		},
	)
	w7LateralAssertRows(t, db,
		`SELECT t.id, kv.k, kv.v
		 FROM lat_src t
		 LEFT JOIN LATERAL jsonb_each_text(t.jobj) AS kv(k, v) ON true
		 ORDER BY t.id, kv.k`,
		[][]string{
			{"1", "k1", "1"},
			{"1", "k2", "two"},
			{"2", "NULL", "NULL"},
			{"3", "NULL", "NULL"},
		},
	)

	// Chained LATERAL: jsonb_array_elements -> jsonb_each_text.
	w7LateralAssertRows(t, db,
		`SELECT t.id, kv.k, kv.v
		 FROM lat_src t
		 CROSS JOIN LATERAL jsonb_array_elements(t.jarr) AS e(elem)
		 CROSS JOIN LATERAL jsonb_each_text(e.elem) AS kv(k, v)
		 ORDER BY t.id, kv.k, kv.v`,
		[][]string{
			{"1", "name", "x"},
			{"1", "name", "y"},
			{"1", "qty", "3"},
			{"1", "qty", "4"},
		},
	)

	// Correlated string_to_table & regexp_split_to_table + LEFT JOIN null-padding.
	w7LateralAssertRows(t, db,
		`SELECT t.id, s.tok
		 FROM lat_src t
		 LEFT JOIN LATERAL string_to_table(t.csv, ',') AS s(tok) ON true
		 ORDER BY t.id, s.tok`,
		[][]string{
			{"1", "a"},
			{"1", "b"},
			{"2", "NULL"},
			{"3", "solo"},
		},
	)
	w7LateralAssertRows(t, db,
		`SELECT t.id, s.tok
		 FROM lat_src t
		 CROSS JOIN LATERAL regexp_split_to_table(t.csv, ',') AS s(tok)
		 ORDER BY t.id, s.tok`,
		[][]string{
			{"1", "a"},
			{"1", "b"},
			{"3", "solo"},
		},
	)

	// Correlated jsonb_to_record & jsonb_to_recordset.
	w7LateralAssertRows(t, db,
		`SELECT t.id, r.k1, r.k2
		 FROM lat_src t
		 CROSS JOIN LATERAL jsonb_to_record(t.jobj) AS r(k1 int, k2 text)
		 WHERE t.id = 1`,
		[][]string{{"1", "1", "two"}},
	)
	w7LateralAssertRows(t, db,
		`SELECT t.id, r.name, r.qty
		 FROM lat_src t
		 CROSS JOIN LATERAL jsonb_to_recordset(t.jarr) AS r(name text, qty int)
		 ORDER BY t.id, r.name`,
		[][]string{{"1", "x", "3"}, {"1", "y", "4"}},
	)

	// Correlated JSON_TABLE (CROSS JOIN and LEFT JOIN null-padding).
	w7LateralAssertRows(t, db,
		`SELECT t.id, jt.ord, jt.name, jt.qty
		 FROM lat_src t
		 CROSS JOIN LATERAL JSON_TABLE(
			t.jarr, '$[*]'
			COLUMNS (
				ord FOR ORDINALITY,
				name text PATH '$.name',
				qty int PATH '$.qty'
			)
		 ) AS jt
		 ORDER BY t.id, jt.ord`,
		[][]string{
			{"1", "1", "x", "3"},
			{"1", "2", "y", "4"},
		},
	)
	w7LateralAssertRows(t, db,
		`SELECT t.id, jt.name, jt.qty
		 FROM lat_src t
		 LEFT JOIN LATERAL JSON_TABLE(
			t.jarr, '$[*]'
			COLUMNS (
				name text PATH '$.name',
				qty int PATH '$.qty'
			)
		 ) AS jt ON true
		 ORDER BY t.id, jt.name`,
		[][]string{
			{"1", "x", "3"},
			{"1", "y", "4"},
			{"2", "NULL", "NULL"},
			{"3", "NULL", "NULL"},
		},
	)
}

func TestW7Lateral_FailClosedAndBudget(t *testing.T) {
	db := w7LateralOpenDB(t)
	w7LateralExec(t, db,
		`CREATE TABLE lat_fc (id BIGINT PRIMARY KEY, v BIGINT, doc JSONB)`,
		`INSERT INTO lat_fc VALUES (1, 10, '{"a":1}'), (2, 20, '[1,2]')`,
	)

	// RIGHT / FULL JOIN LATERAL with correlated outer references fail closed.
	for _, q := range []string{
		`SELECT * FROM lat_fc a RIGHT JOIN LATERAL (SELECT a.v AS k) s ON true`,
		`SELECT * FROM lat_fc a FULL JOIN LATERAL (SELECT a.v AS k) s ON true`,
		`SELECT * FROM lat_fc a CROSS JOIN generate_series(1, a.v) AS g(x)`,
	} {
		rows, err := db.Query(q)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("%s: expected ErrUnsupportedSQL, got nil", q)
		}
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: err = %v, want ErrUnsupportedSQL", q, err)
		}
	}

	// jsonb_array_elements on non-array and jsonb_each on non-object return SQLSTATE 22023.
	for _, q := range []string{
		`SELECT * FROM jsonb_array_elements('{"a":1}')`,
		`SELECT * FROM jsonb_each('[1,2]')`,
	} {
		rows, err := db.Query(q)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("%s: expected error, got nil", q)
		}
		var stateErr *tdbsql.SQLStateError
		if !errors.As(err, &stateErr) || stateErr.Code != "22023" {
			t.Fatalf("%s: err = %v, want SQLStateError 22023", q, err)
		}
	}

	// Memory budget enforced during correlated LATERAL expansion.
	tightDB := w7LateralOpenDB(t, tdbsql.WithMaxMemoryBytes(512))
	w7LateralExec(t, tightDB,
		`CREATE TABLE lat_big (id BIGINT PRIMARY KEY, n BIGINT)`,
		`INSERT INTO lat_big VALUES (1, 500), (2, 500)`,
	)
	rows, err := tightDB.Query(`SELECT a.id, g.i FROM lat_big a CROSS JOIN LATERAL generate_series(1, a.n) AS g(i)`)
	if err == nil {
		_ = rows.Close()
		t.Fatalf("expected ErrMemoryLimitExceeded, got nil")
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("err = %v, want ErrMemoryLimitExceeded", err)
	}
}

func TestW7Lateral_CodexRegressions(t *testing.T) {
	db := w7LateralOpenDB(t)
	w7LateralExec(t, db,
		`CREATE TABLE lat_ra (id BIGINT PRIMARY KEY)`,
		`INSERT INTO lat_ra VALUES (1), (2)`,
		`CREATE TABLE lat_rb (id BIGINT PRIMARY KEY)`,
		`INSERT INTO lat_rb VALUES (10), (11)`,
		`CREATE TABLE lat_rc (id BIGINT PRIMARY KEY)`,
		`INSERT INTO lat_rc VALUES (1)`,
		`CREATE TABLE lat_rd (ref_id BIGINT PRIMARY KEY)`,
		`INSERT INTO lat_rd VALUES (10)`,
	)

	// 1. Intervening lexical scope shadowing in nested subqueries:
	// (a) EXISTS references inner b.id (10), not outer a.id (1, 2).
	w7LateralAssertRows(t, db,
		`SELECT a.id, s.k FROM lat_ra a CROSS JOIN LATERAL (SELECT b.id AS k FROM lat_rb b WHERE a.id > 0 AND EXISTS (SELECT 1 FROM lat_rd d WHERE d.ref_id = id)) s ORDER BY a.id, s.k`,
		[][]string{{"1", "10"}, {"2", "10"}},
	)
	// (b) Nested scalar subquery referencing shadowed b.id fails closed instead of silently substituting outer a.id.
	if rows, err := db.Query(`SELECT a.id, s.k FROM lat_ra a CROSS JOIN LATERAL (SELECT (SELECT id) AS k FROM lat_rb b WHERE a.id > 0) s`); err == nil {
		_ = rows.Close()
		t.Fatalf("expected ErrUnsupportedSQL for nested scalar subquery referencing shadowed b.id, got nil")
	} else if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("nested shadowed scalar subquery err = %v, want ErrUnsupportedSQL", err)
	}

	// 2. Compact equality JOIN predicate inside LATERAL.
	w7LateralAssertRows(t, db,
		`SELECT a.id, s.k FROM lat_ra a CROSS JOIN LATERAL (SELECT b.id AS k FROM lat_rb b JOIN lat_rc c ON c.id = a.id) s ORDER BY a.id, s.k`,
		[][]string{{"1", "10"}, {"1", "11"}},
	)

	// 3. Substituted integer constants in GROUP BY / ORDER BY are not treated as positional ordinals.
	w7LateralAssertRows(t, db,
		`SELECT a.id, s.k FROM lat_ra a CROSS JOIN LATERAL (SELECT count(*) AS k FROM lat_rb GROUP BY a.id) s ORDER BY a.id`,
		[][]string{{"1", "2"}, {"2", "2"}},
	)
	w7LateralAssertRows(t, db,
		`SELECT a.id, s.k FROM lat_ra a CROSS JOIN LATERAL (SELECT b.id AS k FROM lat_rb b ORDER BY a.id, b.id) s ORDER BY a.id, s.k`,
		[][]string{{"1", "10"}, {"1", "11"}, {"2", "10"}, {"2", "11"}},
	)

	// 4. Correlated recursive CTE term inside LATERAL.
	w7LateralAssertRows(t, db,
		`SELECT a.id, s.k FROM lat_ra a CROSS JOIN LATERAL (WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM r WHERE k < a.id) SELECT k FROM r) s ORDER BY a.id, s.k`,
		[][]string{{"1", "1"}, {"2", "1"}, {"2", "2"}},
	)

	// 5. Correlated window frame bound inside LATERAL.
	w7LateralAssertRows(t, db,
		`SELECT a.id, s.k FROM lat_ra a CROSS JOIN LATERAL (SELECT SUM(b.id) OVER (ORDER BY b.id ROWS BETWEEN a.id PRECEDING AND CURRENT ROW) AS k FROM lat_rb b) s ORDER BY a.id, s.k`,
		[][]string{{"1", "10"}, {"1", "21"}, {"2", "10"}, {"2", "21"}},
	)

	// 6. Empty left input with row-dependent LIMIT a.id returns 0 rows without error.
	cols, rows := w7LateralQuery(t, db,
		`SELECT a.id, s.k FROM (SELECT id FROM lat_ra WHERE id < 0) a CROSS JOIN LATERAL (SELECT 1 AS k LIMIT a.id) s`,
	)
	if !reflect.DeepEqual(cols, []string{"a.id", "s.k"}) {
		t.Fatalf("empty left LIMIT a.id cols = %v, want [a.id s.k]", cols)
	}
	if len(rows) != 0 {
		t.Fatalf("empty left LIMIT a.id rows = %v, want empty", rows)
	}
}
