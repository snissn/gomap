package sql_test

import (
	stdsql "database/sql"
	"fmt"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func fromParensDB(t *testing.T) *stdsql.DB {
	t.Helper()
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })
	for _, s := range []string{
		`CREATE TABLE a (id INT PRIMARY KEY, name TEXT) ENGINE = row`,
		`CREATE TABLE b (id INT PRIMARY KEY, a_id INT, tag TEXT) ENGINE = row`,
		`CREATE TABLE c (id INT PRIMARY KEY, b_id INT, note TEXT) ENGINE = row`,
		`INSERT INTO a VALUES (1, 'a1'), (2, 'a2'), (3, 'a3')`,
		`INSERT INTO b VALUES (10, 1, 'b1'), (20, 2, 'b2'), (30, 9, 'b9')`,
		`INSERT INTO c VALUES (100, 10, 'c1'), (200, 20, 'c2')`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	return db
}

// fromParensRows runs q and renders each row as "v1|v2|..." with NULL for nil.
func fromParensRows(t *testing.T, db *stdsql.DB, q string) ([]string, []string) {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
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
		t.Fatal(err)
	}
	return cols, out
}

func TestFromParensAndValues(t *testing.T) {
	db := fromParensDB(t)
	cases := []struct {
		name string
		sql  string
		cols []string // nil = skip column check
		want []string
	}{
		{"values aliased", `SELECT * FROM (VALUES (1, 'x'), (2, 'y')) AS v(c1, c2) ORDER BY c1`,
			[]string{"c1", "c2"}, []string{"1|x", "2|y"}},
		{"values default names", `SELECT column1, column2 FROM (VALUES (1, 'x'), (2, 'y')) ORDER BY column1`,
			nil, []string{"1|x", "2|y"}},
		{"values star default names", `SELECT * FROM (VALUES (1, 'x')) AS v`,
			[]string{"column1", "column2"}, []string{"1|x"}},
		{"values partial alias", `SELECT * FROM (VALUES (1, 2)) AS v(p)`,
			[]string{"p", "column2"}, []string{"1|2"}},
		{"values nulls", `SELECT c1, c2 FROM (VALUES (1, NULL), (NULL, 'z')) AS v(c1, c2) ORDER BY c1 NULLS LAST`,
			nil, []string{"1|NULL", "NULL|z"}},
		{"values where", `SELECT c1 FROM (VALUES (1), (2), (3)) AS v(c1) WHERE c1 > 1 ORDER BY c1`,
			nil, []string{"2", "3"}},
		{"values expressions", `SELECT c1 FROM (VALUES (1 + 2), (10 * 2)) AS v(c1) ORDER BY c1`,
			nil, []string{"3", "20"}},
		{"values inner order limit", `SELECT * FROM (VALUES (3), (1), (2) ORDER BY 1 LIMIT 2) AS v(n)`,
			nil, []string{"1", "2"}},
		{"values cross join", `SELECT a.id, v.n FROM a, (VALUES ('p'), ('q')) AS v(n) WHERE a.id = 1 ORDER BY v.n`,
			nil, []string{"1|p", "1|q"}},
		{"paren two-table join", `SELECT a.name, b.tag FROM (a JOIN b ON a.id = b.a_id) ORDER BY a.id`,
			nil, []string{"a1|b1", "a2|b2"}},
		{"paren join with alias inside", `SELECT x.name, y.tag FROM (a AS x JOIN b AS y ON x.id = y.a_id) ORDER BY x.id`,
			nil, []string{"a1|b1", "a2|b2"}},
		{"nested parens", `SELECT a.name, b.tag FROM ((a JOIN b ON a.id = b.a_id)) ORDER BY a.id`,
			nil, []string{"a1|b1", "a2|b2"}},
		{"paren join then join", `SELECT a.name, b.tag, c.note FROM (a JOIN b ON a.id = b.a_id) JOIN c ON b.id = c.b_id ORDER BY a.id`,
			nil, []string{"a1|b1|c1", "a2|b2|c2"}},
		{"nested paren then join", `SELECT a.name, c.note FROM ((a JOIN b ON a.id = b.a_id)) JOIN c ON b.id = c.b_id ORDER BY a.id`,
			nil, []string{"a1|c1", "a2|c2"}},
		{"paren left join preserves outer rows", `SELECT a.id, b.tag FROM (a LEFT JOIN b ON a.id = b.a_id) ORDER BY a.id`,
			nil, []string{"1|b1", "2|b2", "3|NULL"}},
		{"paren left join then inner join", `SELECT a.id, c.note FROM (a LEFT JOIN b ON a.id = b.a_id) LEFT JOIN c ON b.id = c.b_id ORDER BY a.id`,
			nil, []string{"1|c1", "2|c2", "3|NULL"}},
		{"paren group with where", `SELECT a.name FROM (a JOIN b ON a.id = b.a_id) WHERE b.tag = 'b2'`,
			nil, []string{"a2"}},
		{"paren single table", `SELECT id FROM (a) ORDER BY id LIMIT 1`,
			nil, []string{"1"}},
		{"double-paren values", `SELECT * FROM ((VALUES (1, 'x'))) AS v(c1, c2)`,
			[]string{"c1", "c2"}, []string{"1|x"}},
		{"later values rows correlate", `SELECT a.id, (SELECT max(n) FROM (VALUES (0), (a.id * 10)) AS v(n)) FROM a ORDER BY a.id`,
			nil, []string{"1|10", "2|20", "3|30"}},
		{"paren cross join inside", `SELECT count(*) FROM (a CROSS JOIN b)`,
			nil, []string{"9"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cols, got := fromParensRows(t, db, tc.sql)
			if tc.cols != nil && strings.Join(cols, ",") != strings.Join(tc.cols, ",") {
				t.Fatalf("columns = %v, want %v", cols, tc.cols)
			}
			if strings.Join(got, ";") != strings.Join(tc.want, ";") {
				t.Fatalf("rows = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestFromParensAndValuesErrors(t *testing.T) {
	db := fromParensDB(t)
	cases := []struct {
		name, sql, want string
	}{
		{"ragged values", `SELECT * FROM (VALUES (1, 2), (3)) AS v`, "same length"},
		{"too many aliases", `SELECT * FROM (VALUES (1, 2)) AS v(a, b, c)`, "columns"},
		{"values column ref", `SELECT * FROM (VALUES (id)) AS v`, ""},
		{"comma then ON join", `SELECT * FROM a, b RIGHT JOIN c ON b.id = c.b_id`, "comma"},
		{"unclosed group", `SELECT * FROM (a JOIN b ON a.id = b.a_id`, ""},
		{"join group alias unsupported", `SELECT * FROM (a JOIN b ON a.id = b.a_id) AS g`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := db.Query(tc.sql)
			if err == nil {
				_ = rows.Close()
				t.Fatalf("expected error for %q", tc.sql)
			}
			if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want substring %q", err, tc.want)
			}
		})
	}
}
