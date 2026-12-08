package sql_test

import (
	stdsql "database/sql"
	"errors"
	"reflect"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7JSONBOpsOpenDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w7JSONBOpsExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func w7JSONBOpsQueryBool(t *testing.T, db *stdsql.DB, q string, args ...any) stdsql.NullBool {
	t.Helper()
	var nb stdsql.NullBool
	if err := db.QueryRow(q, args...).Scan(&nb); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return nb
}

func w7JSONBOpsQueryString(t *testing.T, db *stdsql.DB, q string, args ...any) stdsql.NullString {
	t.Helper()
	var ns stdsql.NullString
	if err := db.QueryRow(q, args...).Scan(&ns); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return ns
}

func w7JSONBOpsQueryInt64(t *testing.T, db *stdsql.DB, q string, args ...any) int64 {
	t.Helper()
	var v int64
	if err := db.QueryRow(q, args...).Scan(&v); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return v
}

func w7JSONBOpsQueryIDs(t *testing.T, db *stdsql.DB, q string, args ...any) []int64 {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("%s: scan: %v", q, err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: rows: %v", q, err)
	}
	return out
}

func TestJSONBOpsW7_ContainsAndContainedBy(t *testing.T) {
	db, cleanup := w7JSONBOpsOpenDB(t)
	defer cleanup()

	cases := []struct {
		q         string
		wantValid bool
		wantBool  bool
	}{
		// Objects (recursive)
		{`SELECT '{"a":1,"b":{"c":2,"d":3}}'::jsonb @> '{"b":{"c":2}}'::jsonb`, true, true},
		{`SELECT '{"a":1,"b":{"c":2}}'::jsonb @> '{"b":{"c":3}}'::jsonb`, true, false},
		{`SELECT '{"a":1}'::jsonb @> '{}'::jsonb`, true, true},
		{`SELECT '{}'::jsonb @> '{"a":1}'::jsonb`, true, false},
		{`SELECT '{"a":null}'::jsonb @> '{"a":null}'::jsonb`, true, true},
		{`SELECT '{"a":null}'::jsonb @> '{"a":1}'::jsonb`, true, false},

		// Arrays (order-insensitive, duplicates allowed, recursive)
		{`SELECT '[1,2,3]'::jsonb @> '[3,1]'::jsonb`, true, true},
		{`SELECT '[1,2,3]'::jsonb @> '[1,2,2]'::jsonb`, true, true},
		{`SELECT '[1,2,3]'::jsonb @> '[1,4]'::jsonb`, true, false},
		{`SELECT '[1,[2,3]]'::jsonb @> '[[2]]'::jsonb`, true, true},
		{`SELECT '[{"a":1,"b":2},{"c":3}]'::jsonb @> '[{"a":1}]'::jsonb`, true, true},
		{`SELECT '[1,2]'::jsonb @> '[]'::jsonb`, true, true},

		// PG17 top-level array contains raw scalar (non-reciprocal, top-level only)
		{`SELECT '["foo","bar"]'::jsonb @> '"bar"'::jsonb`, true, true},
		{`SELECT '"bar"'::jsonb @> '["bar"]'::jsonb`, true, false},
		{`SELECT '[1,2]'::jsonb @> '1'::jsonb`, true, true},
		{`SELECT '[null]'::jsonb @> 'null'::jsonb`, true, true},
		{`SELECT '[[1,2]]'::jsonb @> '1'::jsonb`, true, false},
		{`SELECT '{"a":[1,2]}'::jsonb @> '{"a":1}'::jsonb`, true, false},
		{`SELECT '{"a":[1,2]}'::jsonb @> '{"a":[1]}'::jsonb`, true, true},
		{`SELECT '[{"a":1}]'::jsonb @> '{"a":1}'::jsonb`, true, false},

		// Scalars & exact PG numeric equality
		{`SELECT '1.0'::jsonb @> '1'::jsonb`, true, true},
		{`SELECT '100'::jsonb @> '1e2'::jsonb`, true, true},
		{`SELECT '-0.0'::jsonb @> '0'::jsonb`, true, true},
		{`SELECT '1.2345678901234567890123456789'::jsonb @> '1.2345678901234567890123456788'::jsonb`, true, false},
		{`SELECT 'null'::jsonb @> 'null'::jsonb`, true, true},
		{`SELECT 'true'::jsonb @> 'true'::jsonb`, true, true},
		{`SELECT 'true'::jsonb @> 'false'::jsonb`, true, false},

		// Contained-by (<@)
		{`SELECT '{"b":2}'::jsonb <@ '{"a":1,"b":2}'::jsonb`, true, true},
		{`SELECT '{"a":1,"b":2}'::jsonb <@ '{"b":2}'::jsonb`, true, false},
		{`SELECT '"bar"'::jsonb <@ '["foo","bar"]'::jsonb`, true, true},
		{`SELECT '["bar"]'::jsonb <@ '"bar"'::jsonb`, true, false},

		// Untyped string literal coerced when paired with jsonb
		{`SELECT '{"a":1,"b":2}'::jsonb @> '{"b":2}'`, true, true},
		{`SELECT '{"b":2}' <@ '{"a":1,"b":2}'::jsonb`, true, true},

		// SQL NULL propagation
		{`SELECT NULL::jsonb @> '{"a":1}'::jsonb`, false, false},
		{`SELECT '{"a":1}'::jsonb @> NULL::jsonb`, false, false},
		{`SELECT '{"a":1}'::jsonb <@ NULL`, false, false},
	}
	for _, tc := range cases {
		got := w7JSONBOpsQueryBool(t, db, tc.q)
		if got.Valid != tc.wantValid || (tc.wantValid && got.Bool != tc.wantBool) {
			t.Fatalf("%s = %+v, want (valid=%v, bool=%v)", tc.q, got, tc.wantValid, tc.wantBool)
		}
	}
}

func TestJSONBOpsW7_ExistsOperators(t *testing.T) {
	db, cleanup := w7JSONBOpsOpenDB(t)
	defer cleanup()

	cases := []struct {
		q         string
		wantValid bool
		wantBool  bool
	}{
		// ?
		{`SELECT '{"a":1,"b":null,"c":{"d":2}}'::jsonb ? 'a'`, true, true},
		{`SELECT '{"a":1,"b":null,"c":{"d":2}}'::jsonb ? 'b'`, true, true},
		{`SELECT '{"a":1,"b":null,"c":{"d":2}}'::jsonb ? 'd'`, true, false},
		{`SELECT '["a","b",1]'::jsonb ? 'b'`, true, true},
		{`SELECT '["a","b",1]'::jsonb ? '1'`, true, false},
		{`SELECT '"foo"'::jsonb ? 'foo'`, true, true},
		{`SELECT '"foo"'::jsonb ? 'bar'`, true, false},
		{`SELECT '123'::jsonb ? '123'`, true, false},

		// ?|
		{`SELECT '{"a":1,"b":2}'::jsonb ?| ARRAY['b','c']`, true, true},
		{`SELECT '{"a":1,"b":2}'::jsonb ?| ARRAY['x','y']`, true, false},
		{`SELECT '{"a":1,"b":2}'::jsonb ?| '{b,c}'::text[]`, true, true},
		{`SELECT '{"a":1,"b":2}'::jsonb ?| '{x,y}'`, true, false},
		{`SELECT '["a","b"]'::jsonb ?| ARRAY['b','z']`, true, true},
		{`SELECT '{"a":1}'::jsonb ?| ARRAY[]::text[]`, true, false},
		{`SELECT '{"a":1}'::jsonb ?| '{}'`, true, false},
		{`SELECT '{"a":1}'::jsonb ?| ARRAY['a', NULL]`, true, true},
		{`SELECT '{"a":1}'::jsonb ?| ARRAY['z', NULL]`, true, false},
		{`SELECT '{"a":1}'::jsonb ?| '{a,NULL}'`, true, true},

		// ?&
		{`SELECT '{"a":1,"b":2}'::jsonb ?& ARRAY['a','b']`, true, true},
		{`SELECT '{"a":1,"b":2}'::jsonb ?& ARRAY['a','c']`, true, false},
		{`SELECT '{"a":1,"b":2}'::jsonb ?& '{a,b}'::text[]`, true, true},
		{`SELECT '["a","b"]'::jsonb ?& ARRAY['a','b']`, true, true},
		{`SELECT '["a","b"]'::jsonb ?& ARRAY['a','c']`, true, false},
		{`SELECT '{"a":1}'::jsonb ?& ARRAY[]::text[]`, true, true},
		{`SELECT '123'::jsonb ?& '{}'`, true, true},
		{`SELECT '{"a":1}'::jsonb ?& ARRAY['a', NULL]`, true, true},
		{`SELECT '{"a":1}'::jsonb ?& '{a,NULL}'`, true, true},
		{`SELECT '{"a":1}'::jsonb ?& ARRAY['b', NULL]`, true, false},
		{`SELECT '{"a":1}'::jsonb ?& ARRAY[NULL]::text[]`, true, true},

		// SQL NULL propagation
		{`SELECT '{"a":1}'::jsonb ? NULL`, false, false},
		{`SELECT NULL::jsonb ? 'a'`, false, false},
		{`SELECT '{"a":1}'::jsonb ?| NULL`, false, false},
		{`SELECT '{"a":1}'::jsonb ?& NULL`, false, false},
	}
	for _, tc := range cases {
		got := w7JSONBOpsQueryBool(t, db, tc.q)
		if got.Valid != tc.wantValid || (tc.wantValid && got.Bool != tc.wantBool) {
			t.Fatalf("%s = %+v, want (valid=%v, bool=%v)", tc.q, got, tc.wantValid, tc.wantBool)
		}
	}
}

func TestJSONBOpsW7_ParamPlaceholdersWithQ(t *testing.T) {
	db, cleanup := w7JSONBOpsOpenDB(t)
	defer cleanup()

	// ? operator combined with $1/$2 numbered parameters (must not trigger mixed-placeholder error).
	if got := w7JSONBOpsQueryBool(t, db, `SELECT '{"a":1}'::jsonb ? $1`, "a"); !got.Valid || !got.Bool {
		t.Fatalf("? with $1 (hit) = %+v, want true", got)
	}
	if got := w7JSONBOpsQueryBool(t, db, `SELECT '{"a":1}'::jsonb ? $1`, "z"); !got.Valid || got.Bool {
		t.Fatalf("? with $1 (miss) = %+v, want false", got)
	}
	if got := w7JSONBOpsQueryBool(t, db, `SELECT $1::jsonb ? $2`, `{"k":1}`, "k"); !got.Valid || !got.Bool {
		t.Fatalf("$1::jsonb ? $2 = %+v, want true", got)
	}

	// ? operator combined with ? positional parameters.
	if got := w7JSONBOpsQueryBool(t, db, `SELECT '{"a":1}'::jsonb ? ?`, "a"); !got.Valid || !got.Bool {
		t.Fatalf("? with ? placeholder (hit) = %+v, want true", got)
	}
	if got := w7JSONBOpsQueryBool(t, db, `SELECT ?::jsonb ? ?`, `{"k":1}`, "k"); !got.Valid || !got.Bool {
		t.Fatalf("?::jsonb ? ? = %+v, want true", got)
	}

	// Plain ? and $N placeholders still work normally.
	if got := w7JSONBOpsQueryInt64(t, db, `SELECT ? + ?`, 10, 32); got != 42 {
		t.Fatalf("? + ? = %d, want 42", got)
	}
	if got := w7JSONBOpsQueryInt64(t, db, `SELECT $1 + $2`, 10, 32); got != 42 {
		t.Fatalf("$1 + $2 = %d, want 42", got)
	}
}

func TestJSONBOpsW7_DeletePathAndConcat(t *testing.T) {
	db, cleanup := w7JSONBOpsOpenDB(t)
	defer cleanup()

	strCases := []struct {
		q         string
		wantValid bool
		wantStr   string
	}{
		// #- delete path
		{`SELECT '{"a":1,"b":2}'::jsonb #- '{a}'`, true, `{"b":2}`},
		{`SELECT '{"a":1,"b":2}'::jsonb #- ARRAY['b']`, true, `{"a":1}`},
		{`SELECT '["a",{"b":1,"c":2}]'::jsonb #- '{1,b}'`, true, `["a",{"c":2}]`},
		{`SELECT '{"a":[1,2,3]}'::jsonb #- '{a,1}'`, true, `{"a":[1,3]}`},
		{`SELECT '{"a":[1,2,3]}'::jsonb #- '{a,-1}'`, true, `{"a":[1,2]}`},
		{`SELECT '{"a":1}'::jsonb #- '{missing}'`, true, `{"a":1}`},
		{`SELECT '[1,2]'::jsonb #- '{99}'`, true, `[1,2]`},
		{`SELECT '[1,2]'::jsonb #- '{-99}'`, true, `[1,2]`},
		{`SELECT '{"a":1}'::jsonb #- '{}'`, true, `{"a":1}`},
		{`SELECT '123'::jsonb #- '{a}'`, true, `123`},
		{`SELECT '{"a":1}'::jsonb #- NULL`, false, ``},

		// || JSONB concatenation
		{`SELECT '{"a":1,"b":{"x":1}}'::jsonb || '{"b":{"y":2},"c":3}'::jsonb`, true, `{"a":1,"b":{"y":2},"c":3}`},
		{`SELECT '[1,2]'::jsonb || '[3,4]'::jsonb`, true, `[1,2,3,4]`},
		{`SELECT '[1,2]'::jsonb || '3'::jsonb`, true, `[1,2,3]`},
		{`SELECT '1'::jsonb || '[2,3]'::jsonb`, true, `[1,2,3]`},
		{`SELECT '1'::jsonb || '2'::jsonb`, true, `[1,2]`},
		{`SELECT '{"a":1}'::jsonb || '[2]'::jsonb`, true, `[{"a":1},2]`},
		{`SELECT '{"a":1}'::jsonb || 'null'::jsonb`, true, `[{"a":1},null]`},
		{`SELECT '{"a":1}'::jsonb || '{"b":2}'::jsonb || '{"c":3}'::jsonb`, true, `{"a":1,"b":2,"c":3}`},
		{`SELECT '{"a":1}'::jsonb || NULL::jsonb`, false, ``},

		// Text || must remain string concatenation
		{`SELECT 'hello' || ' world'`, true, `hello world`},
		{`SELECT '{"a":1}' || '{"b":2}'`, true, `{"a":1}{"b":2}`},
	}
	for _, tc := range strCases {
		got := w7JSONBOpsQueryString(t, db, tc.q)
		if got.Valid != tc.wantValid || (tc.wantValid && got.String != tc.wantStr) {
			t.Fatalf("%s = (%v, %q), want (%v, %q)", tc.q, got.Valid, got.String, tc.wantValid, tc.wantStr)
		}
	}

	// NULL element inside #- path array and non-integer array indices must return an error (PG17).
	for _, bad := range []string{
		`SELECT '{"a":1}'::jsonb #- ARRAY['a', NULL]`,
		`SELECT '[1,2]'::jsonb #- '{foo}'`,
		`SELECT '{"a":[1,2]}'::jsonb #- '{a,bar}'`,
	} {
		var s stdsql.NullString
		if err := db.QueryRow(bad).Scan(&s); err == nil {
			t.Fatalf("expected error for %s, got %q", bad, s.String)
		}
	}

	// Derived tables and CTEs must preserve JSONB column types for || concatenation.
	if got := w7JSONBOpsQueryString(t, db, `SELECT j || '{"b":2}' FROM (SELECT '{"a":1}'::jsonb AS j) s`); !got.Valid || got.String != `{"a":1,"b":2}` {
		t.Fatalf("derived table j || jsonb = (%v, %q), want {\"a\":1,\"b\":2}", got.Valid, got.String)
	}
	if got := w7JSONBOpsQueryString(t, db, `WITH c AS (SELECT '{"a":1}'::jsonb AS j) SELECT j || '{"b":2}' FROM c`); !got.Valid || got.String != `{"a":1,"b":2}` {
		t.Fatalf("CTE j || jsonb = (%v, %q), want {\"a\":1,\"b\":2}", got.Valid, got.String)
	}
}

func TestJSONBOpsW7_TableQueriesAndFailClosed(t *testing.T) {
	db, cleanup := w7JSONBOpsOpenDB(t)
	defer cleanup()

	w7JSONBOpsExec(t, db, `CREATE TABLE w7_jsonb_items (id INT, name TEXT, tags TEXT[], doc JSONB)`)
	w7JSONBOpsExec(t, db, `INSERT INTO w7_jsonb_items (id, name, tags, doc) VALUES (1, 'alpha', ARRAY['go','db'], '{"role":"admin","meta":{"ok":true,"n":1},"tags":["x","y"]}')`)
	w7JSONBOpsExec(t, db, `INSERT INTO w7_jsonb_items (id, name, tags, doc) VALUES (2, 'beta', ARRAY['sql'], '{"role":"user","meta":{"ok":false,"n":2},"secret":"s"}')`)
	w7JSONBOpsExec(t, db, `INSERT INTO w7_jsonb_items (id, name, tags, doc) VALUES (3, 'gamma', ARRAY['db'], '{"role":"admin","tags":["y","z"]}')`)

	if got := w7JSONBOpsQueryIDs(t, db, `SELECT id FROM w7_jsonb_items WHERE doc @> '{"role":"admin"}' ORDER BY id`); !reflect.DeepEqual(got, []int64{1, 3}) {
		t.Fatalf("WHERE doc @> = %v, want [1 3]", got)
	}
	if got := w7JSONBOpsQueryIDs(t, db, `SELECT id FROM w7_jsonb_items WHERE '{"meta":{"ok":true}}'::jsonb <@ doc ORDER BY id`); !reflect.DeepEqual(got, []int64{1}) {
		t.Fatalf("WHERE <@ doc = %v, want [1]", got)
	}
	if got := w7JSONBOpsQueryIDs(t, db, `SELECT id FROM w7_jsonb_items WHERE doc ? 'secret' ORDER BY id`); !reflect.DeepEqual(got, []int64{2}) {
		t.Fatalf("WHERE doc ? 'secret' = %v, want [2]", got)
	}
	if got := w7JSONBOpsQueryIDs(t, db, `SELECT id FROM w7_jsonb_items WHERE doc ?| ARRAY['secret','tags'] ORDER BY id`); !reflect.DeepEqual(got, []int64{1, 2, 3}) {
		t.Fatalf("WHERE doc ?| = %v, want [1 2 3]", got)
	}
	if got := w7JSONBOpsQueryIDs(t, db, `SELECT id FROM w7_jsonb_items WHERE doc ?& ARRAY['role','meta'] ORDER BY id`); !reflect.DeepEqual(got, []int64{1, 2}) {
		t.Fatalf("WHERE doc ?& = %v, want [1 2]", got)
	}
	if got := w7JSONBOpsQueryIDs(t, db, `SELECT id FROM w7_jsonb_items WHERE doc -> 'meta' @> '{"ok":true}'::jsonb ORDER BY id`); !reflect.DeepEqual(got, []int64{1}) {
		t.Fatalf("WHERE doc -> 'meta' @> = %v, want [1]", got)
	}

	// Table JSONB #- and ||, plus text || on ->> and TEXT column.
	if got := w7JSONBOpsQueryString(t, db, `SELECT doc #- '{secret}' FROM w7_jsonb_items WHERE id = 2`); !got.Valid || got.String != `{"meta":{"n":2,"ok":false},"role":"user"}` && got.String != `{"role":"user","meta":{"ok":false,"n":2}}` {
		// Verify via @> and NOT ? so key order does not matter.
		if !w7JSONBOpsQueryBool(t, db, `SELECT (doc #- '{secret}') @> '{"role":"user"}'::jsonb AND NOT ((doc #- '{secret}') ? 'secret') FROM w7_jsonb_items WHERE id = 2`).Bool {
			t.Fatalf("doc #- '{secret}' unexpected value: %q", got.String)
		}
	}
	if got := w7JSONBOpsQueryBool(t, db, `SELECT (doc || '{"v":2}'::jsonb) @> '{"role":"admin","v":2}'::jsonb FROM w7_jsonb_items WHERE id = 1`); !got.Valid || !got.Bool {
		t.Fatalf("doc || jsonb = %+v, want true", got)
	}
	if got := w7JSONBOpsQueryBool(t, db, `WITH c AS (SELECT doc FROM w7_jsonb_items WHERE id = 1) SELECT (doc || '{"v":2}') @> '{"role":"admin","v":2}'::jsonb FROM c`); !got.Valid || !got.Bool {
		t.Fatalf("CTE table doc || jsonb = %+v, want true", got)
	}
	if got := w7JSONBOpsQueryString(t, db, `SELECT (doc ->> 'role') || '!' FROM w7_jsonb_items WHERE id = 1`); !got.Valid || got.String != "admin!" {
		t.Fatalf("(doc ->> 'role') || '!' = (%v, %q), want \"admin!\"", got.Valid, got.String)
	}
	if got := w7JSONBOpsQueryString(t, db, `SELECT name || '!' FROM w7_jsonb_items WHERE id = 1`); !got.Valid || got.String != "alpha!" {
		t.Fatalf("name || '!' = (%v, %q), want \"alpha!\"", got.Valid, got.String)
	}

	// Fail closed (ErrUnsupportedSQL) on non-JSONB @> / <@.
	unsupported := []string{
		`SELECT ARRAY[1, 2] @> ARRAY[1]`,
		`SELECT '{1,2}'::int[] @> '{1}'::int[]`,
		`SELECT int4range(1, 10) @> 5`,
		`SELECT '(0,0),(2,2)'::box @> '(1,1)'::point`,
		`SELECT '192.168.1.0/24'::cidr @> '192.168.1.5'::inet`,
		`SELECT 'abc'::text @> 'a'::text`,
		`SELECT 1 @> 2`,
		`SELECT '[1,10)' @> '5'`,
		`SELECT tags @> ARRAY['go'] FROM w7_jsonb_items`,
		`SELECT name @> 'a' FROM w7_jsonb_items`,
		`SELECT id <@ 1 FROM w7_jsonb_items`,
	}
	for _, q := range unsupported {
		var b stdsql.NullBool
		err := db.QueryRow(q).Scan(&b)
		if err == nil {
			t.Fatalf("expected ErrUnsupportedSQL for %s, got %+v", q, b)
		}
		if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for %s, got %v", q, err)
		}
	}
}
