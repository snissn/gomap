package sql_test

import (
	stdsql "database/sql"
	"errors"
	"reflect"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func jsonpathW6OpenDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func jsonpathW6QueryStrings(t *testing.T, db *stdsql.DB, q string, args ...any) []string {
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

func jsonpathW6QueryBool(t *testing.T, db *stdsql.DB, q string, args ...any) stdsql.NullBool {
	t.Helper()
	var nb stdsql.NullBool
	if err := db.QueryRow(q, args...).Scan(&nb); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return nb
}

func jsonpathW6QueryString(t *testing.T, db *stdsql.DB, q string, args ...any) stdsql.NullString {
	t.Helper()
	var ns stdsql.NullString
	if err := db.QueryRow(q, args...).Scan(&ns); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return ns
}

func TestJSONPathW6_TypeCastAndColumn(t *testing.T) {
	db, cleanup := jsonpathW6OpenDB(t)
	defer cleanup()

	validCases := []struct {
		q    string
		want string
	}{
		{`SELECT '$.a.b[0]'::jsonpath`, `$.a.b[0]`},
		{`SELECT CAST('strict $.items[*] ? (@.price > 10)' AS jsonpath)`, `strict $.items[*] ? (@.price > 10)`},
		{`SELECT jsonpath 'lax $.a.*'`, `lax $.a.*`},
		{`SELECT '  $.a  '::jsonpath`, `$.a`},
		{`SELECT '$.a ? (@.x == 1 && !(@.y != "ok"))'::jsonpath`, `$.a ? (@.x == 1 && !(@.y != "ok"))`},
		{`SELECT '$[0, 2 to last]'::jsonpath`, `$[0, 2 to last]`},
		{`SELECT '$."quoted key"'::jsonpath`, `$."quoted key"`},
		{`SELECT '/* comment */ $.a'::jsonpath`, `/* comment */ $.a`},
	}
	for _, tc := range validCases {
		got := jsonpathW6QueryString(t, db, tc.q)
		if !got.Valid || got.String != tc.want {
			t.Fatalf("%s = (%v, %q), want %q", tc.q, got.Valid, got.String, tc.want)
		}
	}

	if got := jsonpathW6QueryString(t, db, `SELECT NULL::jsonpath`); got.Valid {
		t.Fatalf("NULL::jsonpath = %q, want NULL", got.String)
	}

	// Invalid jsonpath syntax must fail.
	invalidPaths := []string{
		``,
		`strict`,
		`lax`,
		`$.`,
		`$[`,
		`$[abc]`,
		`@`,
		`$.a = 1`,
		`$.a ? (@.b)`,
		`$.a."unterminated`,
		`$.a /* unterminated`,
	}
	for _, bad := range invalidPaths {
		var s stdsql.NullString
		if err := db.QueryRow(`SELECT $1::jsonpath`, bad).Scan(&s); err == nil {
			t.Fatalf("expected error for invalid jsonpath %q, got %q", bad, s.String)
		}
		if got := jsonpathW6QueryBool(t, db, `SELECT pg_input_is_valid($1, 'jsonpath')`, bad); !got.Valid || got.Bool {
			t.Fatalf("pg_input_is_valid(%q, 'jsonpath') = %+v, want false", bad, got)
		}
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT pg_input_is_valid('$.a[*]', 'jsonpath')`); !got.Valid || !got.Bool {
		t.Fatalf("pg_input_is_valid('$.a[*]', 'jsonpath') = %+v, want true", got)
	}

	// JSONPATH column type in CREATE TABLE + dynamic runtime evaluation.
	if _, err := db.Exec(`CREATE TABLE jp_w6_docs (id INT PRIMARY KEY, doc JSONB, pat JSONPATH)`); err != nil {
		t.Fatalf("CREATE TABLE jp_w6_docs: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO jp_w6_docs (id, doc, pat) VALUES (1, '{"a":{"b":42}}', '$.a.b'), (2, '{"a":{"b":5}}', '$.a ? (@.b > 10)')`); err != nil {
		t.Fatalf("INSERT jp_w6_docs: %v", err)
	}
	got := jsonpathW6QueryStrings(t, db, `SELECT id, jsonb_path_exists(doc, pat) FROM jp_w6_docs ORDER BY id`)
	want := []string{"1", "true", "2", "false"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("table-backed jsonb_path_exists = %v, want %v", got, want)
	}
}

func TestJSONPathW6_FailClosedUnsupported(t *testing.T) {
	db, cleanup := jsonpathW6OpenDB(t)
	defer cleanup()

	unsupported := []string{
		`$.a ? (@ like_regex "foo")`,
		`$.a ? (@ starts with "foo")`,
		`$.a ? ((@.x > 1) is unknown)`,
		`$ ? (exists (@.a))`,
		`$.a.datetime()`,
		`$.a.size()`,
		`$.a.type()`,
		`$.**.a`,
		`$.a + 1`,
		`$[$.i]`,
	}
	for _, pat := range unsupported {
		var s stdsql.NullString
		err := db.QueryRow(`SELECT $1::jsonpath`, pat).Scan(&s)
		if !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("cast %q::jsonpath err = %v, want ErrUnsupportedPlan", pat, err)
		}
		var b stdsql.NullBool
		err = db.QueryRow(`SELECT jsonb_path_exists('{"a":1}', $1, '{}', true)`, pat).Scan(&b)
		if !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("jsonb_path_exists(..., %q, silent=true) err = %v, want ErrUnsupportedPlan", pat, err)
		}
	}
}

func TestJSONPathW6_ExistsAndMatch(t *testing.T) {
	db, cleanup := jsonpathW6OpenDB(t)
	defer cleanup()

	doc := `{"a":1,"b":[10,20,30],"items":[{"k":"x","v":2},{"k":"y","v":8},{"k":"z","v":5}],"flag":true,"nil":null}`

	existsCases := []struct {
		q    string
		want bool
	}{
		{`SELECT jsonb_path_exists($1, '$.a')`, true},
		{`SELECT jsonb_path_exists($1, '$.missing')`, false},
		{`SELECT jsonb_path_exists($1, '$.b[1]')`, true},
		{`SELECT jsonb_path_exists($1, '$.b[99]')`, false},
		{`SELECT jsonb_path_exists($1, '$.items[*] ? (@.v > 5 && @.k == "y")')`, true},
		{`SELECT jsonb_path_exists($1, '$.items[*] ? (@.v > 5 && @.k == "x")')`, false},
		{`SELECT jsonb_path_exists($1, '$.items[*] ? (@.v == 2 || @.v == 99)')`, true},
		{`SELECT jsonb_path_exists($1, '$.items[*] ? (!(@.v >= 5))')`, true},
		{`SELECT jsonb_path_exists($1, '$.nil ? (@ == null)')`, true},
		{`SELECT jsonb_path_exists($1, '$.a ? (@ != null)')`, true},
		{`SELECT jsonb_path_exists($1, '$.a > 5')`, true}, // predicate produces JSON false -> 1 item exists
		{`SELECT jsonb_path_exists_tz($1, '$.items ? (@.v >= $min)', '{"min":8}')`, true},
	}
	for _, tc := range existsCases {
		got := jsonpathW6QueryBool(t, db, tc.q, doc)
		if !got.Valid || got.Bool != tc.want {
			t.Fatalf("%s = %+v, want %v", tc.q, got, tc.want)
		}
	}

	// jsonb_path_match & _tz
	matchCases := []struct {
		q         string
		wantValid bool
		wantBool  bool
	}{
		{`SELECT jsonb_path_match($1, '$.a == 1')`, true, true},
		{`SELECT jsonb_path_match($1, '$.a > 5')`, true, false},
		{`SELECT jsonb_path_match($1, '$.a == "1"')`, false, false}, // mismatched scalar types -> UNKNOWN -> NULL
		{`SELECT jsonb_path_match($1, '$.flag')`, true, true},
		{`SELECT jsonb_path_match($1, '$.missing')`, false, false}, // lax empty -> NULL
		{`SELECT jsonb_path_match_tz($1, '$.b[*] > $lim', '{"lim":25}')`, true, true},
		{`SELECT jsonb_path_match($1, '$.a', '{}', true)`, false, false}, // non-bool suppressed by silent=true
	}
	for _, tc := range matchCases {
		got := jsonpathW6QueryBool(t, db, tc.q, doc)
		if got.Valid != tc.wantValid || (tc.wantValid && got.Bool != tc.wantBool) {
			t.Fatalf("%s = %+v, want (valid=%v, bool=%v)", tc.q, got, tc.wantValid, tc.wantBool)
		}
	}

	// Non-boolean result in jsonb_path_match with silent=false must error.
	var nb stdsql.NullBool
	if err := db.QueryRow(`SELECT jsonb_path_match($1, '$.a')`, doc).Scan(&nb); err == nil {
		t.Fatalf("expected error for non-boolean jsonb_path_match, got %+v", nb)
	}
}

func TestJSONPathW6_StrictLaxAndSilent(t *testing.T) {
	db, cleanup := jsonpathW6OpenDB(t)
	defer cleanup()

	// Strict mode errors on missing key, non-object, non-array, out-of-bounds.
	strictErrors := []string{
		`SELECT jsonb_path_exists('{"a":1}', 'strict $.missing')`,
		`SELECT jsonb_path_exists('[1,2]', 'strict $.a')`,
		`SELECT jsonb_path_exists('{"a":1}', 'strict $[0]')`,
		`SELECT jsonb_path_exists('[1,2]', 'strict $[5]')`,
		`SELECT jsonb_path_exists('{"a":1}', '$missing_var', '{}')`,
	}
	for _, q := range strictErrors {
		var nb stdsql.NullBool
		if err := db.QueryRow(q).Scan(&nb); err == nil {
			t.Fatalf("%s: expected strict error, got %+v", q, nb)
		}
	}

	// With silent=true, structural errors and missing variables return NULL.
	silentNulls := []string{
		`SELECT jsonb_path_exists('{"a":1}', 'strict $.missing', '{}', true)`,
		`SELECT jsonb_path_exists('[1,2]', 'strict $[5]', '{}', true)`,
		`SELECT jsonb_path_exists('{"a":1}', '$missing_var', '{}', true)`,
	}
	for _, q := range silentNulls {
		if got := jsonpathW6QueryBool(t, db, q); got.Valid {
			t.Fatalf("%s = %+v, want NULL", q, got)
		}
	}

	// Lax mode auto-wraps non-arrays for [0] / [*] and auto-unwraps one level per step.
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array('{"a":1}', '$[0].a')`); !got.Valid || got.String != `[1]` {
		t.Fatalf("lax auto-wrap = %+v, want [1]", got)
	}
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array('[{"a":1},{"a":2}]', '$.a')`); !got.Valid || got.String != `[1,2]` {
		t.Fatalf("lax auto-unwrap = %+v, want [1,2]", got)
	}
	// Regression: lax unwrap is one level per step (not recursive flattening).
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array('[[1]]', '$ ? (@ == 1)')`); !got.Valid || got.String != `[[1]]` {
		t.Fatalf("lax 1-level unwrap [[1]] = %+v, want [[1]]", got)
	}
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array('[[[1]]]', '$ ? (@ == 1)')`); !got.Valid || got.String != `[]` {
		t.Fatalf("lax 1-level unwrap [[[1]]] = %+v, want []", got)
	}
}

func TestJSONPathW6_QueryFirstArrayAndTableFunc(t *testing.T) {
	db, cleanup := jsonpathW6OpenDB(t)
	defer cleanup()

	doc := `{"arr":[10,20,30,40],"obj":{"x":1,"y":2},"items":[{"n":"a","p":5},{"n":"b","p":15},{"n":"c","p":25}]}`

	// jsonb_path_query_first & _tz
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_first($1, '$.arr[1 to last]')`, doc); !got.Valid || got.String != `20` {
		t.Fatalf("query_first = %+v, want 20", got)
	}
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_first_tz($1, '$.items[*] ? (@.p > $min).n', '{"min":10}')`, doc); !got.Valid || got.String != `"b"` {
		t.Fatalf("query_first_tz = %+v, want \"b\"", got)
	}
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_first($1, '$.nope')`, doc); got.Valid {
		t.Fatalf("query_first missing = %+v, want NULL", got)
	}

	// jsonb_path_query_array & _tz
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array($1, '$.arr[0, 2, last]')`, doc); !got.Valid || got.String != `[10,30,40]` {
		t.Fatalf("query_array = %+v, want [10,30,40]", got)
	}
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array_tz($1, '$.obj.*')`, doc); !got.Valid || got.String != `[1,2]` {
		t.Fatalf("query_array_tz wildcard = %+v, want [1,2]", got)
	}
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array($1, '$.nope')`, doc); !got.Valid || got.String != `[]` {
		t.Fatalf("query_array empty = %+v, want []", got)
	}

	// jsonb_path_query scalar + table function (FROM) & _tz
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query($1, '$.arr[last - 1]')`, doc); !got.Valid || got.String != `30` {
		t.Fatalf("scalar jsonb_path_query single = %+v, want 30", got)
	}
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query($1, '$.nope')`, doc); got.Valid {
		t.Fatalf("scalar jsonb_path_query empty = %+v, want NULL", got)
	}

	gotRows := jsonpathW6QueryStrings(t, db, `SELECT val FROM jsonb_path_query('{"items":[{"n":"a","p":5},{"n":"b","p":15},{"n":"c","p":25}]}', '$.items[*] ? (@.p > 10).n') AS t(val)`)
	wantRows := []string{`"b"`, `"c"`}
	if !reflect.DeepEqual(gotRows, wantRows) {
		t.Fatalf("FROM jsonb_path_query = %v, want %v", gotRows, wantRows)
	}

	gotRowsTZ := jsonpathW6QueryStrings(t, db, `SELECT * FROM jsonb_path_query_tz('[1,2,3]', '$[*] ? (@ <> $skip)', '{"skip":2}')`)
	wantRowsTZ := []string{`1`, `3`}
	if !reflect.DeepEqual(gotRowsTZ, wantRowsTZ) {
		t.Fatalf("FROM jsonb_path_query_tz = %v, want %v", gotRowsTZ, wantRowsTZ)
	}

	// Numeric exact equality (1 == 1.0, large integer precision, >100-digit exact decimal comparison).
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('{"n":1.0}', '$.n == 1')`); !got.Valid || !got.Bool {
		t.Fatalf("numeric 1.0 == 1 = %+v, want true", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('{"n":18446744073709551617}', '$.n == 18446744073709551616')`); !got.Valid || got.Bool {
		t.Fatalf("big int precision = %+v, want false", got)
	}
	tenPow100 := "1" + "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
	tenPow100Plus1 := "1" + "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001"
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match($1, $2)`, `{"n":`+tenPow100Plus1+`}`, `$.n == `+tenPow100); !got.Valid || got.Bool {
		t.Fatalf("10^100+1 == 10^100 = %+v, want false", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match($1, $2)`, `{"n":`+tenPow100Plus1+`}`, `$.n > `+tenPow100); !got.Valid || !got.Bool {
		t.Fatalf("10^100+1 > 10^100 = %+v, want true", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match($1, '$.n == 1e100')`, `{"n":`+tenPow100+`}`); !got.Valid || !got.Bool {
		t.Fatalf("10^100 == 1e100 = %+v, want true", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('{"n":-0.0}', '$.n == 0')`); !got.Valid || !got.Bool {
		t.Fatalf("-0.0 == 0 = %+v, want true", got)
	}
	// Regression: leading-zero / signed numeric literals normalize to valid JSON numbers on output.
	for _, tc := range []struct {
		pat, want string
	}{
		{`01`, `[1]`},
		{`-01`, `[-1]`},
		{`00.5`, `[0.5]`},
		{`+05`, `[5]`},
		{`-00.25e2`, `[-0.25e2]`},
	} {
		if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array('{}', $1)`, tc.pat); !got.Valid || got.String != tc.want {
			t.Fatalf("jsonb_path_query_array('{}', %q) = %+v, want %s", tc.pat, got, tc.want)
		}
	}

	// Regression: strict sequence comparison UNKNOWN precedence, boolean ordering,
	// null ordering, singleton JSON null in jsonb_path_match, and silent query_array.
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('[1,"x"]', 'strict $[*] == 1')`); got.Valid {
		t.Fatalf("strict $[*] == 1 on [1,\"x\"] = %+v, want NULL", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('[1,"x"]', 'lax $[*] == 1')`); !got.Valid || !got.Bool {
		t.Fatalf("lax $[*] == 1 on [1,\"x\"] = %+v, want true", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('{}', 'true > false')`); !got.Valid || !got.Bool {
		t.Fatalf("true > false = %+v, want true", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('{}', 'false < true')`); !got.Valid || !got.Bool {
		t.Fatalf("false < true = %+v, want true", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('{}', 'null <= null')`); !got.Valid || !got.Bool {
		t.Fatalf("null <= null = %+v, want true", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('{}', '!(null < 1)')`); !got.Valid || !got.Bool {
		t.Fatalf("!(null < 1) = %+v, want true", got)
	}
	if got := jsonpathW6QueryBool(t, db, `SELECT jsonb_path_match('{"flag":null}', '$.flag')`); got.Valid {
		t.Fatalf("jsonb_path_match singleton JSON null = %+v, want NULL", got)
	}
	if got := jsonpathW6QueryString(t, db, `SELECT jsonb_path_query_array('{}', 'strict $.missing', '{}', true)`); !got.Valid || got.String != `[]` {
		t.Fatalf("jsonb_path_query_array strict silent = %+v, want []", got)
	}
}
