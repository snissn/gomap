package sql_test

import (
	stdsql "database/sql"
	"errors"
	"reflect"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w4Strings(t *testing.T, db *stdsql.DB, q string, args ...any) []string {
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

func TestPGTableFuncsW4_Unnest(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want []string
	}{
		{`SELECT * FROM unnest(ARRAY[1,2,3])`, []string{"1", "2", "3"}},
		{`SELECT x FROM unnest(ARRAY[10,20]) AS t(x)`, []string{"10", "20"}},
		{`SELECT t.x FROM unnest(ARRAY[10,20]) t(x) WHERE t.x > 10`, []string{"20"}},
		{`SELECT unnest FROM unnest(ARRAY['a','b'])`, []string{"a", "b"}},
		{`SELECT * FROM unnest(ARRAY[7,8]) WITH ORDINALITY AS t(v, n)`, []string{"7", "1", "8", "2"}},
		{`SELECT ordinality FROM unnest(ARRAY[7,8]) WITH ORDINALITY`, []string{"1", "2"}},
		{`SELECT * FROM unnest(ARRAY[1,2]) AS a CROSS JOIN unnest(ARRAY[3]) AS b`, []string{"1", "3", "2", "3"}},
		{`SELECT a.a, b.b FROM unnest(ARRAY[1,2]) a, unnest(ARRAY[3]) b`, []string{"1", "3", "2", "3"}},
		{`SELECT * FROM unnest(NULL)`, nil},
		{`SELECT * FROM unnest(ARRAY[[1,2],[3,4]]) WITH ORDINALITY`, []string{"1", "1", "2", "2", "3", "3", "4", "4"}},
		{`SELECT * FROM pg_catalog.unnest(ARRAY[5])`, []string{"5"}},
	}
	for _, tc := range cases {
		got := w4Strings(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.q, got, tc.want)
		}
	}

	if _, err := db.Query(`SELECT * FROM unnest(5)`); err == nil {
		t.Fatalf("unnest(5): expected error")
	}
	if _, err := db.Query(`SELECT * FROM unnest(ARRAY[1], ARRAY[2])`); err == nil {
		t.Fatalf("multi-arg unnest: expected fail-closed error")
	}
	if _, err := db.Query(`SELECT * FROM unnest(ARRAY[1,2]) AS t(a, b, c)`); err == nil {
		t.Fatalf("too many column aliases: expected error")
	}
}

func TestPGTableFuncsW4_PgInputErrorInfo(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		val, typ string
		want     []string
	}{
		{"42", "int4", []string{"<NULL>", "<NULL>", "<NULL>", "<NULL>"}},
		{"abc", "int4", []string{`invalid input syntax for type integer: "abc"`, "<NULL>", "<NULL>", "22P02"}},
		{"99999999999", "int4", []string{`value "99999999999" is out of range for type integer`, "<NULL>", "<NULL>", "22003"}},
		{"0x80000000", "int4", []string{`value "0x80000000" is out of range for type integer`, "<NULL>", "<NULL>", "22003"}},
		{"1_000_000_000_000", "int4", []string{`value "1_000_000_000_000" is out of range for type integer`, "<NULL>", "<NULL>", "22003"}},
		{"40000", "smallint", []string{`value "40000" is out of range for type smallint`, "<NULL>", "<NULL>", "22003"}},
		{"1e999", "float8", []string{`"1e999" is out of range for type double precision`, "<NULL>", "<NULL>", "22003"}},
		{"1e-999", "float8", []string{`"1e-999" is out of range for type double precision`, "<NULL>", "<NULL>", "22003"}},
		{"x", "float8", []string{`invalid input syntax for type double precision: "x"`, "<NULL>", "<NULL>", "22P02"}},
		{"maybe", "boolean", []string{`invalid input syntax for type boolean: "maybe"`, "<NULL>", "<NULL>", "22P02"}},
		{"1234", "numeric(3,1)", []string{"numeric field overflow", "A field with precision 3, scale 1 must round to an absolute value less than 10^2.", "<NULL>", "22003"}},
		{"1e131072", "numeric", []string{"value overflows numeric format", "<NULL>", "<NULL>", "22003"}},
		{"abcdef", "varchar(3)", []string{"value too long for type character varying(3)", "<NULL>", "<NULL>", "22001"}},
		{"nope", "date", []string{`invalid input syntax for type date: "nope"`, "<NULL>", "<NULL>", "22007"}},
		{"zzz", "uuid", []string{`invalid input syntax for type uuid: "zzz"`, "<NULL>", "<NULL>", "22P02"}},
		{"{", "jsonb", []string{"invalid input syntax for type jsonb", "<NULL>", "<NULL>", "22P02"}},
	}
	for _, tc := range cases {
		got := w4Strings(t, db, `SELECT * FROM pg_input_error_info($1, $2)`, tc.val, tc.typ)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("pg_input_error_info(%q, %q) = %v, want %v", tc.val, tc.typ, got, tc.want)
		}
	}

	got := w4Strings(t, db, `SELECT message, sql_error_code FROM pg_input_error_info('x', 'int4')`)
	if want := []string{`invalid input syntax for type integer: "x"`, "22P02"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("projection: got %v want %v", got, want)
	}
	got = w4Strings(t, db, `SELECT c FROM pg_input_error_info('x', 'int4') AS e(m, d, h, c)`)
	if want := []string{"22P02"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("column aliases: got %v want %v", got, want)
	}
	got = w4Strings(t, db, `SELECT * FROM pg_input_error_info('x', NULL)`)
	if want := []string{"<NULL>", "<NULL>", "<NULL>", "<NULL>"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NULL type: got %v want %v", got, want)
	}
	// NULL input: strict function yields one all-NULL row.
	got = w4Strings(t, db, `SELECT * FROM pg_input_error_info(NULL, 'int4')`)
	if want := []string{"<NULL>", "<NULL>", "<NULL>", "<NULL>"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NULL input: got %v want %v", got, want)
	}
	// Unknown type raises.
	if _, err := db.Query(`SELECT * FROM pg_input_error_info('1', 'no_such_type')`); err == nil {
		t.Fatalf("unknown type: expected error")
	}
	// Joined as a table function.
	got = w4Strings(t, db, `SELECT g.g, e.sql_error_code FROM generate_series(1, 2) g, pg_input_error_info('x', 'int4') e`)
	if want := []string{"1", "22P02", "2", "22P02"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("join: got %v want %v", got, want)
	}
}

func TestPGTableFuncsW4_Lateral(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	for _, q := range []string{
		`CREATE TABLE w4t (id BIGINT PRIMARY KEY, v BIGINT)`,
		`INSERT INTO w4t VALUES (1, 10), (2, 20)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// Non-correlated LATERAL derived table / table function.
	got := w4Strings(t, db, `SELECT a.id, a.v, s.k FROM w4t a, LATERAL (SELECT 5 AS k) s ORDER BY a.id`)
	if want := []string{"1", "10", "5", "2", "20", "5"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("lateral subquery: got %v want %v", got, want)
	}
	got = w4Strings(t, db, `SELECT a.id, u.x FROM w4t a CROSS JOIN LATERAL unnest(ARRAY[1,2]) AS u(x) ORDER BY a.id, u.x`)
	if want := []string{"1", "1", "1", "2", "2", "1", "2", "2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("lateral unnest: got %v want %v", got, want)
	}
	got = w4Strings(t, db, `SELECT * FROM LATERAL (SELECT 3 AS z) s`)
	if want := []string{"3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("leading lateral: got %v want %v", got, want)
	}

	got = w4Strings(t, db, `SELECT u.x FROM w4t a, LATERAL pg_catalog.unnest(ARRAY[1]) AS u(x) ORDER BY a.id`)
	if want := []string{"1", "1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("lateral schema-qualified: got %v want %v", got, want)
	}
	got = w4Strings(t, db, `SELECT g.x FROM LATERAL "generate_series"(1, 2) AS g(x)`)
	if want := []string{"1", "2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("lateral quoted func: got %v want %v", got, want)
	}
	got = w4Strings(t, db, `SELECT g.x FROM LATERAL pg_catalog.generate_series(1, 2) AS g(x)`)
	if want := []string{"1", "2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("lateral schema-qualified generate_series: got %v want %v", got, want)
	}

	// Legacy UNNEST(<unreserved-keyword column>) still routes to the legacy unnest clause.
	if _, err := db.Exec(`CREATE TABLE w4_legacy (id BIGINT PRIMARY KEY, rows JSONB)`); err != nil {
		t.Fatalf("create legacy table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO w4_legacy VALUES (1, '[10, 20]')`); err != nil {
		t.Fatalf("insert legacy table: %v", err)
	}
	got = w4Strings(t, db, `SELECT elem FROM w4_legacy CROSS JOIN UNNEST(rows) AS elem ORDER BY elem`)
	if want := []string{"10", "20"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("legacy unnest unreserved keyword col: got %v want %v", got, want)
	}

	// Correlated references fail closed.
	for _, q := range []string{
		`SELECT * FROM w4t a, LATERAL (SELECT a.v AS k) s`,
		`SELECT * FROM w4t a CROSS JOIN LATERAL (SELECT 1 AS k WHERE a.id = 1) s`,
		`SELECT * FROM w4t a, LATERAL unnest(ARRAY[a.v]) AS u(x)`,
		`SELECT * FROM w4t a, LATERAL unnest((SELECT ARRAY[a.v])) AS u(x)`,
		`SELECT * FROM w4t a, unnest((SELECT ARRAY[a.v])) AS u(x)`,
		`SELECT * FROM w4t a, LATERAL pg_catalog.unnest(ARRAY[a.v]) AS u(x)`,
		`SELECT * FROM w4t a, LATERAL (SELECT v AS k) s`,
		`SELECT * FROM w4t a, LATERAL (SELECT (SELECT a.v) AS k) s`,
		`SELECT * FROM w4t a, LATERAL (SELECT 1 AS k LIMIT a.id) s`,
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
}
