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

func pgTableFuncsW6Strings(t *testing.T, db *stdsql.DB, q string, args ...any) []string {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]stdsql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("%s: scan: %v", q, err)
		}
		for _, v := range vals {
			if v.Valid {
				out = append(out, v.String)
			} else {
				out = append(out, "<NULL>")
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: rows: %v", q, err)
	}
	return out
}

func pgTableFuncsW6AssertSQLState(t *testing.T, db *stdsql.DB, q string, wantCode, wantSubstr string) {
	t.Helper()
	rows, err := db.Query(q)
	if err == nil {
		_ = rows.Close()
		t.Fatalf("%s: expected SQLStateError %s, got nil", q, wantCode)
	}
	var se *tdbsql.SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("%s: expected *SQLStateError (%s), got %T: %v", q, wantCode, err, err)
	}
	if se.Code != wantCode {
		t.Fatalf("%s: SQLSTATE = %q, want %q (msg=%q)", q, se.Code, wantCode, se.Message)
	}
	if wantSubstr != "" && !strings.Contains(se.Message, wantSubstr) {
		t.Fatalf("%s: message = %q, want substring %q", q, se.Message, wantSubstr)
	}
}

func pgTableFuncsW6AssertUnsupported(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	rows, err := db.Query(q)
	if err == nil {
		_ = rows.Close()
		t.Fatalf("%s: expected ErrUnsupportedSQL, got nil", q)
	}
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("%s: err = %v, want ErrUnsupportedSQL", q, err)
	}
}

func TestPGTableFuncsW6_StringToTable(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want []string
	}{
		{`SELECT * FROM string_to_table('a,b,c', ',')`, []string{"a", "b", "c"}},
		{`SELECT string_to_table FROM string_to_table('x--y--z', '--')`, []string{"x", "y", "z"}},
		{`SELECT v FROM string_to_table('a,,b', ',') AS t(v)`, []string{"a", "", "b"}},
		{`SELECT v FROM string_to_table('a,,b', ',', '') AS t(v)`, []string{"a", "<NULL>", "b"}},
		{`SELECT v FROM string_to_table('a,NULL,b', ',', 'NULL') AS t(v)`, []string{"a", "<NULL>", "b"}},
		{`SELECT * FROM string_to_table('a,b', ',', NULL)`, []string{"a", "b"}},
		{`SELECT * FROM string_to_table('abc', NULL)`, []string{"a", "b", "c"}},
		{`SELECT * FROM string_to_table('abc', NULL, 'b')`, []string{"a", "<NULL>", "c"}},
		{`SELECT * FROM string_to_table('abc', '')`, []string{"abc"}},
		{`SELECT * FROM string_to_table('abc', '', 'abc')`, []string{"<NULL>"}},
		{`SELECT * FROM string_to_table('', ',')`, nil},
		{`SELECT * FROM string_to_table('', NULL)`, nil},
		{`SELECT * FROM string_to_table(NULL, ',')`, nil},
		{`SELECT * FROM string_to_table(',', ',')`, []string{"", ""}},
		{`SELECT * FROM string_to_table('a,b', ',') WITH ORDINALITY AS t(val, ord)`, []string{"a", "1", "b", "2"}},
		{`SELECT ordinality FROM string_to_table('x,y', ',') WITH ORDINALITY`, []string{"1", "2"}},
		{`SELECT * FROM pg_catalog.string_to_table('p:q', ':')`, []string{"p", "q"}},
		{`SELECT a.x, b.y FROM string_to_table('1,2', ',') AS a(x) CROSS JOIN string_to_table('a,b', ',') AS b(y) ORDER BY a.x, b.y`, []string{"1", "a", "1", "b", "2", "a", "2", "b"}},
	}
	for _, tc := range cases {
		got := pgTableFuncsW6Strings(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.q, got, tc.want)
		}
	}

	got := pgTableFuncsW6Strings(t, db, `SELECT * FROM string_to_table($1, $2, $3)`, "a|skip|b", "|", "skip")
	if want := []string{"a", "<NULL>", "b"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("params: got %v, want %v", got, want)
	}

	// Error cases.
	if _, err := db.Query(`SELECT * FROM string_to_table('a')`); err == nil {
		t.Fatalf("string_to_table 1 arg: expected error")
	}
	if _, err := db.Query(`SELECT * FROM string_to_table('a', ',', '', 'extra')`); err == nil {
		t.Fatalf("string_to_table 4 args: expected error")
	}
	if _, err := db.Query(`SELECT * FROM string_to_table(123, ',')`); err == nil {
		t.Fatalf("string_to_table non-text: expected error")
	}
	if _, err := db.Query(`SELECT * FROM string_to_table('a,b', ',') AS t(x, y)`); err == nil {
		t.Fatalf("string_to_table too many col aliases: expected error")
	}
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM string_to_table('a,b', ',') AS t(x text)`, "42601", "only allowed for functions returning")
}

func TestPGTableFuncsW6_RegexpSplitToTable(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want []string
	}{
		{`SELECT * FROM regexp_split_to_table('hello   world	foo', '\s+')`, []string{"hello", "world", "foo"}},
		{`SELECT * FROM regexp_split_to_table('a,b;c', '[,;]')`, []string{"a", "b", "c"}},
		{`SELECT * FROM regexp_split_to_table('aXbxc', 'x', 'i')`, []string{"a", "b", "c"}},
		{`SELECT * FROM regexp_split_to_table('aXbxc', 'x', 'c')`, []string{"aXb", "c"}},
		{`SELECT * FROM regexp_split_to_table('a.b.c', '.', 'q')`, []string{"a", "b", "c"}},
		{`SELECT * FROM regexp_split_to_table(',a,', ',')`, []string{"", "a", ""}},
		{`SELECT * FROM regexp_split_to_table('abc', 'z')`, []string{"abc"}},
		{`SELECT * FROM regexp_split_to_table('', ',')`, []string{""}},
		{`SELECT * FROM regexp_split_to_table('', '')`, []string{""}},
		{`SELECT * FROM regexp_split_to_table('abc', '')`, []string{"a", "b", "c"}},
		{`SELECT * FROM regexp_split_to_table('a1b', '\d*')`, []string{"a", "b"}},
		{`SELECT * FROM regexp_split_to_table('abc', '^')`, []string{"abc"}},
		{`SELECT * FROM regexp_split_to_table('abX', 'a|ab')`, []string{"", "X"}},
		{`SELECT * FROM regexp_split_to_table('aaX', 'a+?')`, []string{"", "", "X"}},
		{`SELECT * FROM regexp_split_to_table(NULL, ',')`, nil},
		{`SELECT * FROM regexp_split_to_table('a,b', NULL)`, nil},
		{`SELECT * FROM regexp_split_to_table('a,b', ',', NULL)`, nil},
		{`SELECT * FROM regexp_split_to_table('foo-bar', '-') WITH ORDINALITY AS t(part, n)`, []string{"foo", "1", "bar", "2"}},
		{`SELECT * FROM pg_catalog.regexp_split_to_table('1:2', ':')`, []string{"1", "2"}},
	}
	for _, tc := range cases {
		got := pgTableFuncsW6Strings(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.q, got, tc.want)
		}
	}

	// Multiline anchor split with 'n' flag, and negated class excluding '\n' under 'n'/'p'.
	got := pgTableFuncsW6Strings(t, db, `SELECT * FROM regexp_split_to_table($1, '^', 'n')`, "line1\nline2")
	if want := []string{"line1\n", "line2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("multiline ^: got %v, want %v", got, want)
	}
	got = pgTableFuncsW6Strings(t, db, `SELECT * FROM regexp_split_to_table($1, '[^a]+', 'n')`, "a\na")
	if want := []string{"a\na"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("newline-sensitive negated class: got %v, want %v", got, want)
	}
	got = pgTableFuncsW6Strings(t, db, `SELECT * FROM regexp_split_to_table($1, '[^-x]+', 'n')`, "-x-y-x")
	if want := []string{"-x-", "-x"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("newline-sensitive negated leading hyphen: got %v, want %v", got, want)
	}

	// Error cases.
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM regexp_split_to_table('a,b', ',', 'g')`, "22023", "global option")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM regexp_split_to_table('a,b', ',', 'z')`, "22023", "invalid regular expression option")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM regexp_split_to_table('a,b', '[invalid')`, "2201B", "invalid regular expression")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM regexp_split_to_table('a,b', ',') AS t(x text)`, "42601", "only allowed for functions returning")
	pgTableFuncsW6AssertUnsupported(t, db, `SELECT * FROM regexp_split_to_table('a,b', ',', 'x')`)
	pgTableFuncsW6AssertUnsupported(t, db, `SELECT * FROM regexp_split_to_table('abX', 'a+?|ab')`)
}

func TestPGTableFuncsW6_JSONToRecord(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want []string
	}{
		{
			`SELECT * FROM json_to_record('{"a":1,"b":"foo","c":true,"d":3.5}') AS x(a int, b text, c boolean, d double precision)`,
			[]string{"1", "foo", "true", "3.5"},
		},
		{
			`SELECT * FROM jsonb_to_record('{"a":42,"b":"bar","extra":99}'::jsonb) AS x(a bigint, b varchar(10), missing int)`,
			[]string{"42", "bar", "<NULL>"},
		},
		{
			`SELECT x.a, x.b FROM jsonb_to_record('{"a":null,"b":"ok"}') x(a int, b text)`,
			[]string{"<NULL>", "ok"},
		},
		{
			`SELECT a, b FROM json_to_record('{"a":7,"b":"hi"}') AS (a int, b text)`,
			[]string{"7", "hi"},
		},
		{
			`SELECT * FROM jsonb_to_record('{"a":1,"B":2}') AS x(a int, "B" int)`,
			[]string{"1", "2"},
		},
		{
			`SELECT * FROM json_to_record('{"A":42}') AS x(A int)`,
			[]string{"<NULL>"},
		},
		{
			`SELECT * FROM json_to_record('{"a":42}') AS x(A int)`,
			[]string{"42"},
		},
		{
			`SELECT * FROM jsonb_to_record('{"meta":{"k":1},"tag":"hi"}') AS x(meta jsonb, tag jsonb)`,
			[]string{`{"k":1}`, `"hi"`},
		},
		{
			`SELECT * FROM jsonb_to_record('{"nums":[1,2,3]}') AS x(nums int[])`,
			[]string{"[1,2,3]"},
		},
		{
			`SELECT * FROM json_to_record('{"a":[[1,2],[3,4]]}') AS x(a int[])`,
			[]string{"[[1,2],[3,4]]"},
		},
		{
			`SELECT * FROM json_to_record('{"d":"2024-05-01","u":"550e8400-e29b-41d4-a716-446655440000","t":"12:34:56"}') AS x(d date, u uuid, t time)`,
			[]string{"2024-05-01", "550e8400-e29b-41d4-a716-446655440000", "12:34:56"},
		},
		{
			`SELECT * FROM json_to_record(NULL) AS x(a int, b text)`,
			[]string{"<NULL>", "<NULL>"},
		},
		{
			`SELECT * FROM jsonb_to_record(NULL) AS x(a int, b text)`,
			[]string{"<NULL>", "<NULL>"},
		},
		{
			`SELECT * FROM pg_catalog.jsonb_to_record('{"k":9}') AS x(k int)`,
			[]string{"9"},
		},
		{
			`SELECT * FROM json_to_record('{"a":5}') WITH ORDINALITY AS x(a int)`,
			[]string{"5", "1"},
		},
	}
	for _, tc := range cases {
		got := pgTableFuncsW6Strings(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.q, got, tc.want)
		}
	}

	// Missing column definition list -> 42601.
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"a":1}')`, "42601", "column definition list is required")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_record('{"a":1}') AS x`, "42601", "column definition list is required")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_record('{"a":1}') AS x(a)`, "42601", "column definition list is required")

	// Duplicate column name -> 42701.
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"a":1}') AS x(a int, a text)`, "42701", "specified more than once")

	// Non-object JSON -> 22023.
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('[1,2]') AS x(a int)`, "22023", "cannot call json_to_record on a non-object")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_record('123') AS x(a int)`, "22023", "cannot call jsonb_to_record on a non-object")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_record('null') AS x(a int)`, "22023", "cannot call jsonb_to_record on a non-object")

	// Invalid JSON -> 22P02.
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{bad') AS x(a int)`, "22P02", "invalid input syntax for type json")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_record('{bad') AS x(a int)`, "22P02", "invalid input syntax for type jsonb")

	// Field conversion errors -> 22P02 / 22003 / 22001 / 22007.
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"a":"not_an_int"}') AS x(a int)`, "22P02", "invalid input syntax")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"a":true}') AS x(a int)`, "22P02", "invalid input syntax")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"a":99999999999}') AS x(a int)`, "22003", "out of range")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"s":"abcdef"}') AS x(s varchar(3))`, "22001", "value too long for type character varying(3)")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"s":"abcd"}') AS x(s char(3))`, "22001", "value too long for type character(3)")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"a":"not-a-date"}') AS x(a date)`, "22007", "invalid input syntax for type date")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"b":"not-a-uuid"}') AS x(b uuid)`, "22P02", "invalid input syntax for type uuid")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"t":"not-a-time"}') AS x(t time)`, "22007", "invalid input syntax for type time")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"a":[[1],[2,3]]}') AS x(a int[])`, "22P02", "matching dimensions")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_record('{"a":[1,[2,3]]}') AS x(a int[])`, "22P02", "matching dimensions")

	// Unsupported column type -> fail closed ErrUnsupportedSQL.
	pgTableFuncsW6AssertUnsupported(t, db, `SELECT * FROM json_to_record('{"a":1}') AS x(a custom_unknown_type)`)

	// View catalog metadata preserves declared ColumnDefs types.
	if _, err := db.Exec(`CREATE VIEW w6_json_rec_view AS SELECT * FROM json_to_record('{"a":1,"b":true,"c":"hi"}') AS x(a int, b boolean, c text)`); err != nil {
		t.Fatalf("create view: %v", err)
	}
	got := pgTableFuncsW6Strings(t, db, `SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'w6_json_rec_view' ORDER BY ordinal_position`)
	if want := []string{"a", "integer", "b", "boolean", "c", "text"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("view catalog types: got %v, want %v", got, want)
	}
}

func TestPGTableFuncsW6_JSONToRecordSet(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want []string
	}{
		{
			`SELECT * FROM jsonb_to_recordset('[{"a":1,"b":"foo"},{"a":2,"b":"bar"}]') AS x(a int, b text) ORDER BY x.a`,
			[]string{"1", "foo", "2", "bar"},
		},
		{
			`SELECT * FROM json_to_recordset('[{"a":10},{"a":20,"b":"z"}]') AS x(a int, b text) ORDER BY x.a`,
			[]string{"10", "<NULL>", "20", "z"},
		},
		{
			`SELECT * FROM jsonb_to_recordset('[{"a":1},{"a":3}]') WITH ORDINALITY AS x(a int) ORDER BY ordinality`,
			[]string{"1", "1", "3", "2"},
		},
		{
			`SELECT * FROM jsonb_to_recordset('[]') AS x(a int, b text)`,
			nil,
		},
		{
			`SELECT * FROM jsonb_to_recordset(NULL) AS x(a int, b text)`,
			nil,
		},
		{
			`SELECT * FROM json_to_recordset(NULL) AS x(a int, b text)`,
			nil,
		},
		{
			`SELECT x.b FROM jsonb_to_recordset('[{"a":1,"b":"one"},{"a":2,"b":"two"}]') AS x(a int, b text) WHERE x.a = 2`,
			[]string{"two"},
		},
		{
			`SELECT g.g, x.b FROM generate_series(1, 2) AS g JOIN jsonb_to_recordset('[{"id":1,"b":"one"},{"id":2,"b":"two"}]') AS x(id int, b text) ON g.g = x.id ORDER BY g.g`,
			[]string{"1", "one", "2", "two"},
		},
	}
	for _, tc := range cases {
		got := pgTableFuncsW6Strings(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.q, got, tc.want)
		}
	}

	// Error cases.
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_recordset('[{"a":1}]')`, "42601", "column definition list is required")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_recordset('{"a":1}') AS x(a int)`, "22023", "cannot call jsonb_to_recordset on a non-array")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_recordset('123') AS x(a int)`, "22023", "cannot call json_to_recordset on a non-array")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_recordset('[1]') AS x(a int)`, "22023", "cannot call jsonb_to_recordset on a non-object")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_recordset('[null]') AS x(a int)`, "22023", "cannot call jsonb_to_recordset on a non-object")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM json_to_recordset('[{"a":1},null]') AS x(a int)`, "22023", "cannot call json_to_recordset on a non-object")
	pgTableFuncsW6AssertSQLState(t, db, `SELECT * FROM jsonb_to_recordset('[{"a":1}') AS x(a int)`, "22P02", "invalid input syntax for type jsonb")
}

func TestPGTableFuncsW6_CorrelatedAndMemBudget(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	for _, q := range []string{
		`CREATE TABLE w6_tf_src (id BIGINT PRIMARY KEY, s TEXT, doc TEXT)`,
		`INSERT INTO w6_tf_src VALUES (1, 'a,b', '{"k":1}')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// Non-correlated LATERAL works.
	got := pgTableFuncsW6Strings(t, db, `SELECT t.id, u.v FROM w6_tf_src t CROSS JOIN LATERAL string_to_table('x,y', ',') AS u(v) ORDER BY u.v`)
	if want := []string{"1", "x", "1", "y"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("non-correlated lateral string_to_table: got %v, want %v", got, want)
	}
	got = pgTableFuncsW6Strings(t, db, `SELECT t.id, j.k FROM w6_tf_src t CROSS JOIN LATERAL jsonb_to_record('{"k":7}') AS j(k int)`)
	if want := []string{"1", "7"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("non-correlated lateral jsonb_to_record: got %v, want %v", got, want)
	}

	// Correlated arguments fail closed with ErrUnsupportedSQL.
	for _, q := range []string{
		`SELECT * FROM w6_tf_src t, LATERAL string_to_table(t.s, ',') AS u(v)`,
		`SELECT * FROM w6_tf_src t, string_to_table((SELECT t.s), ',') AS u(v)`,
		`SELECT * FROM w6_tf_src t, LATERAL regexp_split_to_table(t.s, ',') AS u(v)`,
		`SELECT * FROM w6_tf_src t, LATERAL json_to_record(t.doc) AS j(k int)`,
		`SELECT * FROM w6_tf_src t, LATERAL jsonb_to_record(t.doc) AS j(k int)`,
		`SELECT * FROM w6_tf_src t, LATERAL jsonb_to_recordset(t.doc) AS j(k int)`,
	} {
		pgTableFuncsW6AssertUnsupported(t, db, q)
	}

	// Incremental memBudget enforcement.
	tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(512))
	defer func() { _ = tightDB.Close() }()

	bigCSV := strings.Repeat("abcdef,", 200)
	bigLines := strings.Repeat("abcdef\n", 200)
	bigJSON := "[" + strings.Repeat(`{"a":1,"b":"abcdef"},`, 100) + `{"a":2,"b":"end"}]`
	for _, tc := range []struct {
		name string
		q    string
		arg  string
	}{
		{"string_to_table", `SELECT * FROM string_to_table($1, ',')`, bigCSV},
		{"regexp_split_to_table", `SELECT * FROM regexp_split_to_table($1, ',')`, bigCSV},
		{"regexp_split_to_table_multiline", `SELECT * FROM regexp_split_to_table($1, '^', 'n')`, bigLines},
		{"jsonb_to_recordset", `SELECT * FROM jsonb_to_recordset($1) AS x(a int, b text)`, bigJSON},
	} {
		rows, err := tightDB.Query(tc.q, tc.arg)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("%s: expected ErrMemoryLimitExceeded, got nil", tc.name)
		}
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("%s: err = %v, want ErrMemoryLimitExceeded", tc.name, err)
		}
	}
}
