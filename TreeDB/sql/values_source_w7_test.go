package sql_test

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7ValuesOpenDB(t *testing.T) *stdsql.DB {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })
	for _, s := range []string{
		`CREATE TABLE src (id INT PRIMARY KEY, name TEXT) ENGINE = row`,
		`CREATE TABLE dst (id INT PRIMARY KEY, name TEXT) ENGINE = row`,
		`INSERT INTO src VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("setup %s: %v", s, err)
		}
	}
	return db
}

func w7ValuesQuery(t *testing.T, db *stdsql.DB, q string, args ...any) ([]string, []string) {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns %q: %v", q, err)
	}
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan %q: %v", q, err)
		}
		parts := make([]string, len(cols))
		for i, v := range vals {
			switch x := v.(type) {
			case nil:
				parts[i] = "NULL"
			case []byte:
				parts[i] = string(x)
			default:
				parts[i] = fmt.Sprint(x)
			}
		}
		out = append(out, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err %q: %v", q, err)
	}
	return cols, out
}

func w7ValuesAssertResult(t *testing.T, db *stdsql.DB, q string, wantCols []string, wantRows []string, args ...any) {
	t.Helper()
	cols, got := w7ValuesQuery(t, db, q, args...)
	if wantCols != nil && strings.Join(cols, ",") != strings.Join(wantCols, ",") {
		t.Fatalf("query %q: cols = %v, want %v", q, cols, wantCols)
	}
	if strings.Join(got, ";") != strings.Join(wantRows, ";") {
		t.Fatalf("query %q: rows = %v, want %v", q, got, wantRows)
	}
}

func TestW7ValuesStandalone(t *testing.T) {
	db := w7ValuesOpenDB(t)

	w7ValuesAssertResult(t, db,
		`VALUES (1, 'a'), (2, 'b')`,
		[]string{"column1", "column2"},
		[]string{"1|a", "2|b"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES (1, 'a'), (2, 'b'), (3, 'c') ORDER BY column1 DESC LIMIT 1`,
		[]string{"column1", "column2"},
		[]string{"3|c"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES (3, 'c'), (1, 'a'), (2, 'b') ORDER BY 1 ASC LIMIT 2 OFFSET 1`,
		[]string{"column1", "column2"},
		[]string{"2|b", "3|c"},
	)
	w7ValuesAssertResult(t, db,
		`(VALUES (1, 'a'), (2, 'b')) ORDER BY column1 DESC LIMIT 1`,
		[]string{"column1", "column2"},
		[]string{"2|b"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES (1 + 2, UPPER('hi'), NULL), (10 * 2, 'ok', true)`,
		[]string{"column1", "column2", "column3"},
		[]string{"3|HI|NULL", "20|ok|true"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES ($1, $2), ($3, $4) ORDER BY column1 DESC`,
		[]string{"column1", "column2"},
		[]string{"20|two", "10|one"},
		10, "one", 20, "two",
	)
	w7ValuesAssertResult(t, db,
		`WITH c(x) AS (VALUES (42)) VALUES ((SELECT x FROM c), 'ok')`,
		[]string{"column1", "column2"},
		[]string{"42|ok"},
	)

	rows, err := db.Query(`EXPLAIN VALUES (1, 'a'), (2, 'b')`)
	if err != nil {
		t.Fatalf("EXPLAIN VALUES: %v", err)
	}
	_ = rows.Close()
}

func TestW7ValuesDerivedAndJoin(t *testing.T) {
	db := w7ValuesOpenDB(t)

	w7ValuesAssertResult(t, db,
		`SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(a, b) ORDER BY a`,
		[]string{"a", "b"},
		[]string{"1|a", "2|b"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT t.a, t.b FROM (VALUES (1, 'a'), (2, 'b')) AS t(a, b) WHERE t.a > 1`,
		nil,
		[]string{"2|b"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT src.id, src.name, v.label FROM src JOIN (VALUES (1, 'one'), (3, 'three')) AS v(k, label) ON src.id = v.k ORDER BY src.id`,
		nil,
		[]string{"1|alpha|one", "3|gamma|three"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT src.id, v.label FROM src LEFT JOIN (VALUES (2, 'two')) AS v(k, label) ON src.id = v.k ORDER BY src.id`,
		nil,
		[]string{"1|NULL", "2|two", "3|NULL"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT src.id, v.k, v.label FROM src RIGHT JOIN (VALUES (2, 'two'), (9, 'nine')) AS v(k, label) ON src.id = v.k ORDER BY v.k`,
		nil,
		[]string{"2|2|two", "NULL|9|nine"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT src.id, v.k FROM src FULL OUTER JOIN (VALUES (2), (9)) AS v(k) ON src.id = v.k ORDER BY COALESCE(src.id, v.k)`,
		nil,
		[]string{"1|NULL", "2|2", "3|NULL", "NULL|9"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT src.id, v.tag FROM src CROSS JOIN (VALUES ('p'), ('q')) AS v(tag) WHERE src.id = 1 ORDER BY v.tag`,
		nil,
		[]string{"1|p", "1|q"},
	)
}

func TestW7ValuesCTE(t *testing.T) {
	db := w7ValuesOpenDB(t)

	w7ValuesAssertResult(t, db,
		`WITH t(a, b) AS (VALUES (1, 'x'), (2, 'y')) SELECT * FROM t ORDER BY a`,
		[]string{"a", "b"},
		[]string{"1|x", "2|y"},
	)
	w7ValuesAssertResult(t, db,
		`WITH t AS (VALUES (1, 'x'), (2, 'y')) SELECT column1, column2 FROM t ORDER BY column1 DESC`,
		[]string{"column1", "column2"},
		[]string{"2|y", "1|x"},
	)
	w7ValuesAssertResult(t, db,
		`WITH a(k, v) AS (VALUES (1, 10), (2, 20)), b(k, v2) AS (SELECT k, v * 2 FROM a) SELECT k, v2 FROM b ORDER BY k`,
		[]string{"k", "v2"},
		[]string{"1|20", "2|40"},
	)
	w7ValuesAssertResult(t, db,
		`WITH v(k, label) AS (VALUES (1, 'first'), (3, 'third')) SELECT src.id, src.name, v.label FROM src JOIN v ON src.id = v.k ORDER BY src.id`,
		nil,
		[]string{"1|alpha|first", "3|gamma|third"},
	)
	w7ValuesAssertResult(t, db,
		`WITH t(a, b) AS (VALUES (1, 'x'), (3, 'z'), (2, 'y') ORDER BY column1 DESC LIMIT 2) SELECT a, b FROM t`,
		[]string{"a", "b"},
		[]string{"3|z", "2|y"},
	)
	w7ValuesAssertResult(t, db,
		`WITH t(a, b) AS (VALUES (1, 'x') UNION ALL VALUES (2, 'y')) SELECT a, b FROM t ORDER BY a`,
		[]string{"a", "b"},
		[]string{"1|x", "2|y"},
	)
}

func TestW7ValuesInsertAndUnion(t *testing.T) {
	db := w7ValuesOpenDB(t)

	if _, err := db.Exec(`INSERT INTO dst SELECT a, b FROM (VALUES (10, 'ten'), (20, 'twenty')) AS t(a, b)`); err != nil {
		t.Fatalf("INSERT SELECT FROM VALUES: %v", err)
	}
	w7ValuesAssertResult(t, db,
		`INSERT INTO dst (id, name) SELECT a, b FROM (VALUES (30, 'thirty')) AS t(a, b) RETURNING id, name`,
		[]string{"id", "name"},
		[]string{"30|thirty"},
	)
	if _, err := db.Exec(`INSERT INTO dst WITH t(a, b) AS (VALUES (40, 'forty'), (50, 'fifty')) SELECT a, b FROM t`); err != nil {
		t.Fatalf("INSERT WITH VALUES: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dst SELECT 60, 'sixty' UNION ALL VALUES (70, 'seventy')`); err != nil {
		t.Fatalf("INSERT SELECT UNION ALL VALUES: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dst VALUES (80, 'eighty') UNION ALL VALUES (90, 'ninety')`); err != nil {
		t.Fatalf("INSERT VALUES UNION ALL VALUES: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dst (VALUES (100, 'hundred') UNION ALL VALUES (110, 'one-ten'))`); err != nil {
		t.Fatalf("INSERT (VALUES UNION ALL VALUES): %v", err)
	}
	w7ValuesAssertResult(t, db,
		`SELECT id, name FROM dst ORDER BY id`,
		[]string{"id", "name"},
		[]string{
			"10|ten",
			"20|twenty",
			"30|thirty",
			"40|forty",
			"50|fifty",
			"60|sixty",
			"70|seventy",
			"80|eighty",
			"90|ninety",
			"100|hundred",
			"110|one-ten",
		},
	)

	// Standalone and derived UNION / UNION ALL / UNION DISTINCT with VALUES.
	w7ValuesAssertResult(t, db,
		`VALUES (1, 'a') UNION ALL VALUES (1, 'a'), (2, 'b')`,
		[]string{"column1", "column2"},
		[]string{"1|a", "1|a", "2|b"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES (1, 'a'), (2, 'b') UNION VALUES (2, 'b'), (3, 'c') ORDER BY column1`,
		[]string{"column1", "column2"},
		[]string{"1|a", "2|b", "3|c"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES (1, 'a') UNION DISTINCT VALUES (1, 'a'), (2, 'b') ORDER BY column1`,
		[]string{"column1", "column2"},
		[]string{"1|a", "2|b"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT 1 AS k, 'a' AS v UNION ALL VALUES (2, 'b') ORDER BY k DESC LIMIT 1`,
		[]string{"k", "v"},
		[]string{"2|b"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES (0, 'zero') UNION SELECT id, name FROM src ORDER BY column1`,
		[]string{"column1", "column2"},
		[]string{"0|zero", "1|alpha", "2|beta", "3|gamma"},
	)
	// Left-associative chained UNION / UNION ALL.
	w7ValuesAssertResult(t, db,
		`VALUES (1) UNION ALL VALUES (1) UNION VALUES (2) ORDER BY column1`,
		[]string{"column1"},
		[]string{"1", "2"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES (1) UNION VALUES (1) UNION ALL VALUES (1)`,
		[]string{"column1"},
		[]string{"1", "1"},
	)
	w7ValuesAssertResult(t, db,
		`(VALUES (3), (1), (2) ORDER BY 1 LIMIT 2) UNION ALL (VALUES (10)) ORDER BY 1`,
		[]string{"column1"},
		[]string{"1", "2", "10"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT * FROM (VALUES (1, 'a') UNION ALL VALUES (2, 'b')) AS u(k, v) ORDER BY k`,
		[]string{"k", "v"},
		[]string{"1|a", "2|b"},
	)
	// Subquery expressions with VALUES.
	w7ValuesAssertResult(t, db,
		`SELECT id FROM src WHERE id IN (VALUES (1), (3)) ORDER BY id`,
		[]string{"id"},
		[]string{"1", "3"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT EXISTS (VALUES (1))`,
		nil,
		[]string{"true"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT (VALUES (42))`,
		nil,
		[]string{"42"},
	)
}

func TestW7ValuesColumnNamedValuesRegression(t *testing.T) {
	db := w7ValuesOpenDB(t)
	if _, err := db.Exec(`CREATE TABLE has_values_col (id INT PRIMARY KEY, "values" INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO has_values_col (id, "values") VALUES (1, 7)`); err != nil {
		t.Fatalf("INSERT quoted values col: %v", err)
	}
	w7ValuesAssertResult(t, db, `SELECT id, "values" FROM has_values_col`, []string{"id", "values"}, []string{"1|7"})
}

func TestW7ValuesErrors(t *testing.T) {
	db := w7ValuesOpenDB(t)
	cases := []struct {
		name string
		sql  string
		want string
	}{
		{"standalone ragged", `VALUES (1, 2), (3)`, "same length"},
		{"standalone ragged grow", `VALUES (1), (2, 3)`, "same length"},
		{"from ragged", `SELECT * FROM (VALUES (1, 2), (3)) AS t(a, b)`, "same length"},
		{"cte ragged", `WITH t(a, b) AS (VALUES (1, 2), (3)) SELECT * FROM t`, "same length"},
		{"empty row", `VALUES ()`, ""},
		{"union col mismatch", `VALUES (1, 2) UNION ALL VALUES (3)`, "same number of columns"},
		{"select union values mismatch", `SELECT 1, 2 UNION VALUES (3)`, "same number of columns"},
		{"too many aliases", `SELECT * FROM (VALUES (1, 2)) AS t(a, b, c)`, "columns"},
		{"cte col count mismatch", `WITH t(a, b, c) AS (VALUES (1, 2)) SELECT * FROM t`, "columns"},
		{"unparenthesized order before union", `VALUES (1) ORDER BY 1 UNION ALL VALUES (2)`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := db.Query(tc.sql)
			if err == nil {
				_ = rows.Close()
				t.Fatalf("expected error for %q", tc.sql)
			}
			if !errors.Is(err, tdbsql.ErrSyntax) {
				t.Fatalf("error for %q = %v, want ErrSyntax (SQLSTATE 42601)", tc.sql, err)
			}
			if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error for %q = %v, want substring %q", tc.sql, err, tc.want)
			}
		})
	}
}

func TestW7ValuesRegisteredFunctionsAndBodyRejection(t *testing.T) {
	db := w7ValuesOpenDB(t)

	if _, err := db.Exec(`CREATE FUNCTION w7_inc(n INT) RETURNS INT AS $$ SELECT n + 1 $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION w7_inc: %v", err)
	}
	w7ValuesAssertResult(t, db,
		`SELECT w7_inc(1) UNION ALL SELECT w7_inc(2) ORDER BY 1`,
		nil,
		[]string{"2", "3"},
	)
	w7ValuesAssertResult(t, db,
		`VALUES (w7_inc(10)) UNION ALL VALUES (w7_inc(20)) ORDER BY w7_inc(column1) DESC LIMIT 1`,
		[]string{"column1"},
		[]string{"21"},
	)

	_, err := db.Exec(`CREATE FUNCTION w7_union_body() RETURNS INT AS $$ SELECT 1 UNION ALL SELECT 2 ORDER BY 1 DESC LIMIT 1 $$ LANGUAGE SQL`)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("CREATE FUNCTION with UNION body: got %v, want ErrUnsupportedSQL", err)
	}
}

func TestW7ValuesExistsUnionAndLiftedWith(t *testing.T) {
	db := w7ValuesOpenDB(t)

	// EXISTS over UNION with OFFSET must not truncate LHS before applying OFFSET.
	w7ValuesAssertResult(t, db,
		`SELECT EXISTS (VALUES (1), (2) UNION ALL VALUES (3) OFFSET 2)`,
		nil,
		[]string{"true"},
	)
	w7ValuesAssertResult(t, db,
		`SELECT EXISTS (VALUES (1), (2) UNION ALL VALUES (3) OFFSET 3)`,
		nil,
		[]string{"false"},
	)

	// Correlated EXISTS with UNION must fail closed rather than rewriting only LHS.
	for _, q := range []string{
		`SELECT id FROM src WHERE EXISTS (SELECT 1 FROM dst WHERE dst.id = src.id UNION ALL SELECT 1)`,
		`SELECT id FROM src WHERE EXISTS (SELECT 1 UNION ALL SELECT 1 FROM dst WHERE dst.id = src.id)`,
	} {
		rows, err := db.Query(q)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("expected ErrUnsupportedSQL for %q", q)
		}
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("query %q: got %v, want ErrUnsupportedSQL", q, err)
		}
	}

	// Outer WITH CTE must remain visible to RHS when LHS is a parenthesized setOp.
	w7ValuesAssertResult(t, db,
		`WITH c AS (VALUES (9)) (VALUES (1) UNION ALL VALUES (2)) UNION ALL SELECT * FROM c ORDER BY column1`,
		[]string{"column1"},
		[]string{"1", "2", "9"},
	)
}
