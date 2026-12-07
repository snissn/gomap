package sql_test

import (
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestPGWave3_GenerateSeries(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	queryInt64Slice := func(q string, args ...any) ([]string, []int64) {
		t.Helper()
		rows, err := db.Query(q, args...)
		if err != nil {
			t.Fatalf("%s: query err: %v", q, err)
		}
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			t.Fatalf("%s: columns err: %v", q, err)
		}
		var out []int64
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("%s: scan err: %v", q, err)
			}
			out = append(out, v)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s: rows err: %v", q, err)
		}
		return cols, out
	}

	// Basic alias + column alias
	cols, got := queryInt64Slice(`SELECT * FROM generate_series(1, 5) AS g(x)`)
	if !reflect.DeepEqual(cols, []string{"x"}) {
		t.Fatalf("cols = %v, want [x]", cols)
	}
	if !reflect.DeepEqual(got, []int64{1, 2, 3, 4, 5}) {
		t.Fatalf("got = %v, want [1 2 3 4 5]", got)
	}

	// Qualified column reference
	_, got = queryInt64Slice(`SELECT g.x FROM generate_series(1, 5) AS g(x) WHERE g.x > 2`)
	if !reflect.DeepEqual(got, []int64{3, 4, 5}) {
		t.Fatalf("qualified got = %v, want [3 4 5]", got)
	}

	// Default column name without alias
	cols, got = queryInt64Slice(`SELECT * FROM generate_series(1, 3)`)
	if !reflect.DeepEqual(cols, []string{"generate_series"}) {
		t.Fatalf("default cols = %v, want [generate_series]", cols)
	}
	if !reflect.DeepEqual(got, []int64{1, 2, 3}) {
		t.Fatalf("default got = %v, want [1 2 3]", got)
	}

	// Table alias without explicit column alias list
	cols, got = queryInt64Slice(`SELECT x FROM generate_series(2, 6, 2) AS x`)
	if !reflect.DeepEqual(cols, []string{"x"}) || !reflect.DeepEqual(got, []int64{2, 4, 6}) {
		t.Fatalf("table-alias-only cols=%v got=%v", cols, got)
	}

	// Negative step
	_, got = queryInt64Slice(`SELECT * FROM generate_series(5, 1, -2) AS g(x)`)
	if !reflect.DeepEqual(got, []int64{5, 3, 1}) {
		t.Fatalf("neg step got = %v, want [5 3 1]", got)
	}

	// Direction mismatch -> empty
	_, got = queryInt64Slice(`SELECT * FROM generate_series(5, 1) AS g(x)`)
	if len(got) != 0 {
		t.Fatalf("start>stop default step got = %v, want empty", got)
	}
	_, got = queryInt64Slice(`SELECT * FROM generate_series(1, 5, -1) AS g(x)`)
	if len(got) != 0 {
		t.Fatalf("start<stop neg step got = %v, want empty", got)
	}

	// NULL argument -> empty
	_, got = queryInt64Slice(`SELECT * FROM generate_series(1, NULL) AS g(x)`)
	if len(got) != 0 {
		t.Fatalf("NULL arg got = %v, want empty", got)
	}

	// Parameterized arguments
	_, got = queryInt64Slice(`SELECT * FROM generate_series($1, $2, $3) AS g(x)`, 10, 20, 5)
	if !reflect.DeepEqual(got, []int64{10, 15, 20}) {
		t.Fatalf("param got = %v, want [10 15 20]", got)
	}

	// int64 boundary values without overflow
	_, got = queryInt64Slice(`SELECT * FROM generate_series(9223372036854775806, 9223372036854775807, 1) AS g(x)`)
	if !reflect.DeepEqual(got, []int64{math.MaxInt64 - 1, math.MaxInt64}) {
		t.Fatalf("MaxInt64 boundary got = %v", got)
	}
	_, got = queryInt64Slice(`SELECT * FROM generate_series(-9223372036854775808, -9223372036854775807, 1) AS g(x)`)
	if !reflect.DeepEqual(got, []int64{math.MinInt64, math.MinInt64 + 1}) {
		t.Fatalf("MinInt64 boundary got = %v", got)
	}
	_, got = queryInt64Slice(`SELECT * FROM generate_series(9223372036854775807, 9223372036854775807, 5) AS g(x)`)
	if !reflect.DeepEqual(got, []int64{math.MaxInt64}) {
		t.Fatalf("MaxInt64 step overflow guard got = %v", got)
	}

	// step == 0 rejected
	if _, err := db.Query(`SELECT * FROM generate_series(1, 5, 0) AS g(x)`); err == nil {
		t.Fatalf("expected error for step == 0")
	}

	// Strict memory budget enforcement BEFORE allocating (no OOM)
	_, err := db.Query(`SELECT * FROM generate_series(1, 1000000000000) AS g(x)`)
	if err == nil || !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for huge series, got %v", err)
	}
	_, err = db.Query(`SELECT * FROM generate_series(-9223372036854775808, 9223372036854775807, 1) AS g(x)`)
	if err == nil || !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for full int64 span, got %v", err)
	}

	// CROSS JOIN generate_series
	rows, err := db.Query(`SELECT a.x, b.y FROM generate_series(1, 2) AS a(x) CROSS JOIN generate_series(10, 20, 10) AS b(y) ORDER BY a.x, b.y`)
	if err != nil {
		t.Fatalf("CROSS JOIN err: %v", err)
	}
	var pairs [][2]int64
	for rows.Next() {
		var x, y int64
		if err := rows.Scan(&x, &y); err != nil {
			t.Fatalf("CROSS JOIN scan err: %v", err)
		}
		pairs = append(pairs, [2]int64{x, y})
	}
	_ = rows.Close()
	wantPairs := [][2]int64{{1, 10}, {1, 20}, {2, 10}, {2, 20}}
	if !reflect.DeepEqual(pairs, wantPairs) {
		t.Fatalf("CROSS JOIN pairs = %v, want %v", pairs, wantPairs)
	}

	// INSERT INTO t SELECT * FROM generate_series(1, 10)
	if _, err := db.Exec(`CREATE TABLE gs_nums (n BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE err: %v", err)
	}
	res, err := db.Exec(`INSERT INTO gs_nums SELECT * FROM generate_series(1, 10)`)
	if err != nil {
		t.Fatalf("INSERT INTO SELECT generate_series err: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 10 {
		t.Fatalf("RowsAffected = %d, want 10", aff)
	}
	var sum int64
	if err := db.QueryRow(`SELECT SUM(n) FROM gs_nums`).Scan(&sum); err != nil {
		t.Fatalf("SUM(n) err: %v", err)
	}
	if sum != 55 {
		t.Fatalf("SUM(n) = %d, want 55", sum)
	}
}

func TestPGWave3_PgInputIsValid(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		val  string
		typ  string
		want bool
	}{
		{"42", "int2", true},
		{"32768", "int2", false},
		{"-32768", "smallint", true},
		{"2147483647", "int4", true},
		{"2147483648", "int4", false},
		{"notanint", "int4", false},
		{"9223372036854775807", "int8", true},
		{"9223372036854775808", "int8", false},
		{"3.14", "float4", true},
		{"1e50", "float4", false},
		{"NaN", "float8", true},
		{"Infinity", "float8", true},
		{"1_000", "float8", false},
		{"true", "bool", true},
		{"yes", "boolean", true},
		{"off", "bool", true},
		{"maybe", "bool", false},
		{"123.45", "numeric", true},
		{"123.45", "numeric(5,2)", true},
		{"1234.5", "numeric(5,2)", false},
		{"abc", "numeric", false},
		{`{"a":1,"b":[true,null]}`, "json", true},
		{`{"a":1`, "jsonb", false},
		{"hello", "text", true},
		{"abc", "varchar(3)", true},
		{"abcd", "varchar(3)", false},
		{"2024-02-29", "date", true},
		{"2023-02-29", "date", false},
		{"2024-06-15 12:30:45", "timestamp", true},
		{"2024-06-15T12:30:45Z", "timestamptz", true},
		{"not-a-ts", "timestamp", false},
		{"550e8400-e29b-41d4-a716-446655440000", "uuid", true},
		{"{550e8400-e29b-41d4-a716-446655440000}", "uuid", true},
		{"550e8400e29b41d4a716446655440000", "uuid", true},
		{"550e8400-e29b-41d4-a716-44665544000g", "uuid", false},
	}
	for _, tc := range cases {
		var got bool
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, $2)`, tc.val, tc.typ).Scan(&got); err != nil {
			t.Fatalf("pg_input_is_valid(%q, %q): unexpected err: %v", tc.val, tc.typ, err)
		}
		if got != tc.want {
			t.Fatalf("pg_input_is_valid(%q, %q) = %v, want %v", tc.val, tc.typ, got, tc.want)
		}
	}

	// NULL propagation
	var ns stdsql.NullBool
	if err := db.QueryRow(`SELECT pg_input_is_valid(NULL, 'int4')`).Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("NULL input: got (%v, %v), want NULL", ns, err)
	}

	// Unknown type errors
	var dummy any
	if err := db.QueryRow(`SELECT pg_input_is_valid('1', 'nonexistent_type')`).Scan(&dummy); err == nil {
		t.Fatalf("expected error for unknown type name, got %v", dummy)
	}
}

func TestPGWave3_Format(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		sql  string
		want string
	}{
		{`SELECT format('Hello %s!', 'World')`, "Hello World!"},
		{`SELECT format('100%% %s', 'ok')`, "100% ok"},
		{`SELECT format('SELECT %I FROM %I WHERE x = %L', 'my_col', 'My Table', 'O''Reilly')`, `SELECT my_col FROM "My Table" WHERE x = 'O''Reilly'`},
		{`SELECT format('%I %I', 'select', 'a"b')`, `"select" "a""b"`},
		{`SELECT format('%s|%L', NULL, NULL)`, "|NULL"},
		{`SELECT format('%2$s-%1$s-%1$L', 'a', 'b')`, "b-a-'a'"},
		{`SELECT format('|%5s|%-5s|', 'hi', 'hi')`, "|   hi|hi   |"},
	}
	for _, tc := range cases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.sql, got, tc.want)
		}
	}

	// NULL format string -> NULL
	var ns stdsql.NullString
	if err := db.QueryRow(`SELECT format(NULL, 'a')`).Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("format(NULL): got (%v, %v), want NULL", ns, err)
	}

	// NULL for %I -> error
	var s any
	if err := db.QueryRow(`SELECT format('%I', NULL)`).Scan(&s); err == nil {
		t.Fatalf("expected error for format('%%I', NULL), got %v", s)
	}

	// Width exceeding maxScalarStringBytes -> error
	if err := db.QueryRow(`SELECT format('%20000000s', 'a')`).Scan(&s); err == nil {
		t.Fatalf("expected error for oversized format width, got %v", s)
	}
}

func TestPGWave3_WidthBucket(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		sql  string
		want int64
	}{
		{`SELECT width_bucket(5.35, 0.024, 10.06, 5)`, 3},
		{`SELECT width_bucket(-1, 0, 10, 5)`, 0},
		{`SELECT width_bucket(0, 0, 10, 5)`, 1},
		{`SELECT width_bucket(10, 0, 10, 5)`, 6},
		{`SELECT width_bucket(15, 0, 10, 5)`, 6},
		// Descending bounds
		{`SELECT width_bucket(11, 10, 0, 5)`, 0},
		{`SELECT width_bucket(9, 10, 0, 5)`, 1},
		{`SELECT width_bucket(0, 10, 0, 5)`, 6},
		// Exact int64 above 2^53 (no float64 rounding loss)
		{`SELECT width_bucket(36028797018963969, 36028797018963968, 36028797018963972, 4)`, 2},
		{`SELECT width_bucket(36028797018963971, 36028797018963968, 36028797018963972, 4)`, 4},
		// Huge float64 span where b2 - b1 overflows float64
		{`SELECT width_bucket(0.0, -1e308, 1e308, 4)`, 3},
	}
	for _, tc := range cases {
		var got int64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.sql, got, tc.want)
		}
	}

	// Errors
	for _, bad := range []string{
		`SELECT width_bucket(5, 0, 10, 0)`,
		`SELECT width_bucket(5, 0, 10, -2)`,
		`SELECT width_bucket(5, 10, 10, 5)`,
	} {
		var dummy int64
		if err := db.QueryRow(bad).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected error", bad)
		}
	}

	// NULL propagation
	var ni stdsql.NullInt64
	if err := db.QueryRow(`SELECT width_bucket(NULL, 0, 10, 5)`).Scan(&ni); err != nil || ni.Valid {
		t.Fatalf("NULL width_bucket: got (%v, %v), want NULL", ni, err)
	}
}

func TestPGWave3_ToCharToDateToTimestampToNumber(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	strCases := []struct {
		sql  string
		want string
	}{
		{`SELECT to_char('2024-03-05 14:07:09', 'YYYY-MM-DD HH24:MI:SS')`, "2024-03-05 14:07:09"},
		{`SELECT to_char('2024-03-05 14:07:09', 'FMMonth FMDD, YYYY HH12:MI PM')`, "March 5, 2024 02:07 PM"},
		{`SELECT to_char('2024-03-05 14:07:09', 'YYYY "year" MM')`, "2024 year 03"},
		{`SELECT to_char(12345.67, 'FM99,999.99')`, "12,345.67"},
		{`SELECT to_char(42, 'FM00009')`, "00042"},
		{`SELECT to_char(-1234.5, 'FM9,999.00')`, "-1,234.50"},
		{`SELECT to_char(9007199254740993, 'FM99999999999999999')`, "9007199254740993"},
		{`SELECT to_date('05 Dec 2024', 'DD Mon YYYY')`, "2024-12-05"},
		{`SELECT to_date('2024/02/29', 'YYYY/MM/DD')`, "2024-02-29"},
		{`SELECT to_timestamp(0)`, "1970-01-01 00:00:00"},
		{`SELECT to_timestamp(1700000000)`, "2023-11-14 22:13:20"},
		{`SELECT to_timestamp(1700000000.25)`, "2023-11-14 22:13:20.25"},
		{`SELECT to_timestamp('2024-07-04 08:30:15', 'YYYY-MM-DD HH24:MI:SS')`, "2024-07-04 08:30:15"},
		{`SELECT to_timestamp('2024-07-04 02:30:15 PM', 'YYYY-MM-DD HH12:MI:SS PM')`, "2024-07-04 14:30:15"},
	}
	for _, tc := range strCases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.sql, got, tc.want)
		}
	}

	// Invalid calendar date in to_date -> error
	var s any
	if err := db.QueryRow(`SELECT to_date('2024-02-30', 'YYYY-MM-DD')`).Scan(&s); err == nil {
		t.Fatalf("expected error for invalid date 2024-02-30, got %v", s)
	}

	// to_number
	numCases := []struct {
		sql  string
		want float64
	}{
		{`SELECT to_number('12,345.67', '99,999.99')`, 12345.67},
		{`SELECT to_number('$1,234.50', '$9,999.99')`, 1234.50},
		{`SELECT to_number('-42.5', '99.9')`, -42.5},
	}
	for _, tc := range numCases {
		var got float64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if !(math.Abs(got-tc.want) <= 1e-9) {
			t.Fatalf("%s: got %v, want %v", tc.sql, got, tc.want)
		}
	}
}

func TestPGWave3_RegexpMatchesAndInstr(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// regexp_matches
	var got string
	if err := db.QueryRow(`SELECT regexp_matches('foobarbequebaz', '(bar)(beque)')`).Scan(&got); err != nil {
		t.Fatalf("regexp_matches groups err: %v", err)
	}
	if got != `["bar","beque"]` {
		t.Fatalf("regexp_matches groups = %q, want [\"bar\",\"beque\"]", got)
	}

	if err := db.QueryRow(`SELECT regexp_matches('Hello 123', 'hello', 'i')`).Scan(&got); err != nil {
		t.Fatalf("regexp_matches flag i err: %v", err)
	}
	if got != `["Hello"]` {
		t.Fatalf("regexp_matches flag i = %q, want [\"Hello\"]", got)
	}

	if err := db.QueryRow(`SELECT regexp_matches('a1 b2 c3', '([a-z])(\d)', 'g')`).Scan(&got); err != nil {
		t.Fatalf("regexp_matches global err: %v", err)
	}
	if got != `[["a","1"],["b","2"],["c","3"]]` {
		t.Fatalf("regexp_matches global = %q", got)
	}

	// No match -> NULL
	var ns stdsql.NullString
	if err := db.QueryRow(`SELECT regexp_matches('abcdef', 'xyz')`).Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("regexp_matches no match: got (%v, %v), want NULL", ns, err)
	}

	// regexp_instr
	validInstr := []struct {
		sql  string
		want int64
	}{
		{`SELECT regexp_instr('ABCDEF', 'c(.)(..)', 1, 1, 0, 'i')`, 3},
		{`SELECT regexp_instr('ABCDEF', 'c(.)(..)', 1, 1, 1, 'i')`, 7},
		{`SELECT regexp_instr('ab12cd34ef56', '\d+', 1, 2)`, 7},
		{`SELECT regexp_instr('ab12cd34ef56', '\d+', 1, 2, 1)`, 9},
		{`SELECT regexp_instr('ab12cd34ef56', '\d+', 5, 1)`, 7},
		{`SELECT regexp_instr('ab12cd34ef56', 'xyz')`, 0},
		// Multi-byte UTF-8 rune indexing (é is 2 bytes, 1 rune)
		{`SELECT regexp_instr('café123', '\d+')`, 5},
		{`SELECT regexp_instr('café123', '\d+', 1, 1, 1)`, 8},
	}
	for _, tc := range validInstr {
		var pos int64
		if err := db.QueryRow(tc.sql).Scan(&pos); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if pos != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.sql, pos, tc.want)
		}
	}

	// Invalid regexp_instr options
	for _, bad := range []string{
		`SELECT regexp_instr('abc', 'a', 0)`,
		`SELECT regexp_instr('abc', 'a', 1, 0)`,
		`SELECT regexp_instr('abc', 'a', 1, 1, 2)`,
		`SELECT regexp_instr('abc', 'a', 1, 1, 0, 'g')`,
	} {
		var dummy int64
		if err := db.QueryRow(bad).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected error", bad)
		}
	}
}

func TestPGWave3_JsonbSetAndInsert(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	assertJSONEq := func(sqlStr, wantJSON string) {
		t.Helper()
		var gotStr string
		if err := db.QueryRow(sqlStr).Scan(&gotStr); err != nil {
			t.Fatalf("%s: err: %v", sqlStr, err)
		}
		var gotAny, wantAny any
		if err := json.Unmarshal([]byte(gotStr), &gotAny); err != nil {
			t.Fatalf("%s: invalid got JSON %q: %v", sqlStr, gotStr, err)
		}
		if err := json.Unmarshal([]byte(wantJSON), &wantAny); err != nil {
			t.Fatalf("%s: invalid want JSON %q: %v", sqlStr, wantJSON, err)
		}
		if !reflect.DeepEqual(gotAny, wantAny) {
			t.Fatalf("%s:\n got: %s\nwant: %s", sqlStr, gotStr, wantJSON)
		}
	}

	// jsonb_set
	assertJSONEq(`SELECT jsonb_set('{"a":1,"b":2}', '{a}', '99')`, `{"a":99,"b":2}`)
	assertJSONEq(`SELECT jsonb_set('{"a":1}', '{b}', '"hi"')`, `{"a":1,"b":"hi"}`)
	assertJSONEq(`SELECT jsonb_set('{"a":1}', '{b}', '"hi"', false)`, `{"a":1}`)
	assertJSONEq(`SELECT jsonb_set('{"a":{"x":1}}', '{a,x}', '42')`, `{"a":{"x":42}}`)
	assertJSONEq(`SELECT jsonb_set('{"a":1}', '{missing,x}', '42')`, `{"a":1}`)
	assertJSONEq(`SELECT jsonb_set('[1,2,3]', '{1}', '20')`, `[1,20,3]`)
	assertJSONEq(`SELECT jsonb_set('[1,2,3]', '{-1}', '30')`, `[1,2,30]`)
	assertJSONEq(`SELECT jsonb_set('[1,2,3]', '{10}', '99')`, `[1,2,3,99]`)
	assertJSONEq(`SELECT jsonb_set('[1,2,3]', '{-10}', '0')`, `[0,1,2,3]`)
	assertJSONEq(`SELECT jsonb_set('[1,2,3]', '{10}', '99', false)`, `[1,2,3]`)

	// jsonb_insert
	assertJSONEq(`SELECT jsonb_insert('{"a":1}', '{b}', '2')`, `{"a":1,"b":2}`)
	// Attempting to insert an already-existing object key raises an error per PG setPathObject (#4824694038).
	var existingKeyOut string
	if err := db.QueryRow(`SELECT jsonb_insert('{"a":1}', '{a}', '2')`).Scan(&existingKeyOut); err == nil {
		t.Fatalf("expected error for jsonb_insert on existing object key, got %q", existingKeyOut)
	}
	if err := db.QueryRow(`SELECT jsonb_insert('{"a":{"x":1}}', '{a,x}', '2')`).Scan(&existingKeyOut); err == nil {
		t.Fatalf("expected error for nested jsonb_insert on existing object key, got %q", existingKeyOut)
	}
	// Array insert before/after
	assertJSONEq(`SELECT jsonb_insert('[1,2,3]', '{1}', '9')`, `[1,9,2,3]`)
	assertJSONEq(`SELECT jsonb_insert('[1,2,3]', '{1}', '9', true)`, `[1,2,9,3]`)
	assertJSONEq(`SELECT jsonb_insert('[1,2,3]', '{-1}', '9')`, `[1,2,9,3]`)
	assertJSONEq(`SELECT jsonb_insert('[1,2,3]', '{-1}', '9', true)`, `[1,2,3,9]`)

	// NULL propagation
	var ns stdsql.NullString
	if err := db.QueryRow(`SELECT jsonb_set('{"a":1}', '{a}', NULL)`).Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("jsonb_set NULL: got (%v, %v), want NULL", ns, err)
	}
	// JSON 'null' literal sets key to null
	assertJSONEq(`SELECT jsonb_set('{"a":1}', '{a}', 'null')`, `{"a":null}`)

	// Invalid JSON input -> error
	var s string
	if err := db.QueryRow(`SELECT jsonb_set('{bad', '{a}', '1')`).Scan(&s); err == nil {
		t.Fatalf("expected error for invalid JSON target")
	}
}

func TestPGWave3_CodexRound1Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. format(): advance sequential cursor after explicit value and width positions (#4820322623).
	fmtCases := []struct {
		sql  string
		want string
	}{
		{`SELECT format('%2$s %s', 'a', 'b', 'c')`, "b c"},
		{`SELECT format('%2$*1$s %s', 4, 'hi', 'next')`, "  hi next"},
		{`SELECT format('%*2$s %s', 'x', 4, 'hi', 'tail')`, "  hi tail"},
	}
	for _, tc := range fmtCases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.sql, got, tc.want)
		}
	}

	// 2. regexp_matches & regexp_instr: preserve full input context for anchors & word boundaries (#4820322625).
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches('abc', '^.', 'g')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches ^. err: %v", err)
	}
	if mGot != `[["a"]]` {
		t.Fatalf("regexp_matches('abc', '^.', 'g') = %q, want [[\"a\"]]", mGot)
	}

	instrAnchorCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT regexp_instr('abc', '^.', 1, 2)`, 0},
		{`SELECT regexp_instr('abc', '^.', 2, 1)`, 0},
		{`SELECT regexp_instr('foobar', '\ybar', 4, 1)`, 0},
		{`SELECT regexp_instr('foo bar', '\ybar', 4, 1)`, 5},
		{`SELECT regexp_instr('foo bar', '\bbar', 4, 1)`, 0},
	}
	for _, tc := range instrAnchorCases {
		var got int64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.sql, got, tc.want)
		}
	}

	// 3. regexp_matches: report an error instead of silently truncating >100,000 global matches (#4820322626).
	var mOver any
	if err := db.QueryRow(`SELECT regexp_matches(repeat('a', 100001), 'a', 'g')`).Scan(&mOver); err == nil {
		t.Fatalf("expected error when regexp_matches exceeds max match count, got %v", mOver)
	}

	// 4. jsonb_set & jsonb_insert: reject malformed trailing data after JSON value (#4820322632).
	for _, bad := range []string{
		`SELECT jsonb_set('{} garbage', '{a}', '1')`,
		`SELECT jsonb_set('{"a":1}', '{a}', '1 garbage')`,
		`SELECT jsonb_insert('{} garbage', '{a}', '1')`,
		`SELECT jsonb_insert('{"a":1}', '{b}', '2 trailing')`,
	} {
		var out any
		if err := db.QueryRow(bad).Scan(&out); err == nil {
			t.Fatalf("%s: expected error for trailing malformed JSON suffix, got %v", bad, out)
		}
	}
}

func TestPGWave3_CodexRound2Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. PostgreSQL regex newline modes: default allows '.' to match '\n', 'p' prevents it without enabling multiline anchors (#4820399176).
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches($1, 'a.b')`, "a\nb").Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches default dotAll err: %v", err)
	}
	if mGot != `["a\nb"]` {
		t.Fatalf("regexp_matches('a\\nb', 'a.b') = %q, want [\"a\\nb\"]", mGot)
	}
	var ns stdsql.NullString
	if err := db.QueryRow(`SELECT regexp_matches($1, 'a.b', 'p')`, "a\nb").Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("regexp_matches('a\\nb', 'a.b', 'p') = (%v, %v), want NULL", ns, err)
	}
	if err := db.QueryRow(`SELECT regexp_matches($1, '^b', 'p')`, "a\nb").Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("regexp_matches('a\\nb', '^b', 'p') = (%v, %v), want NULL", ns, err)
	}
	if err := db.QueryRow(`SELECT regexp_matches($1, '^b', 'n')`, "a\nb").Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('a\\nb', '^b', 'n') err: %v", err)
	}
	if mGot != `["b"]` {
		t.Fatalf("regexp_matches('a\\nb', '^b', 'n') = %q, want [\"b\"]", mGot)
	}
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr($1, 'a.b')`, "a\nb").Scan(&pos); err != nil || pos != 1 {
		t.Fatalf("regexp_instr('a\\nb', 'a.b') = (%d, %v), want 1", pos, err)
	}
	if err := db.QueryRow(`SELECT regexp_instr($1, 'a.b', 1, 1, 0, 'p')`, "a\nb").Scan(&pos); err != nil || pos != 0 {
		t.Fatalf("regexp_instr('a\\nb', 'a.b', 'p') = (%d, %v), want 0", pos, err)
	}

	// 2. to_number: consume numeric template alongside input including quoted literals (#4820399182).
	numCases := []struct {
		sql  string
		want float64
	}{
		{`SELECT to_number('12x34', '99"x"99')`, 1234},
		{`SELECT to_number('12foo34.5', '99"foo"99.9')`, 1234.5},
		{`SELECT to_number('12.5', '999.99')`, 12.5},
		{`SELECT to_number('<123.45>', '999.99PR')`, -123.45},
		{`SELECT to_number('123-', '999MI')`, -123},
	}
	for _, tc := range numCases {
		var got float64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if !(math.Abs(got-tc.want) <= 1e-9) {
			t.Fatalf("%s: got %v, want %v", tc.sql, got, tc.want)
		}
	}

	// 3. pg_input_is_valid numeric(p,s): check precision after half-away-from-zero scale rounding (#4820399189).
	validNumCases := []struct {
		val  string
		typ  string
		want bool
	}{
		{"999.99", "numeric(4,1)", false},
		{"999.95", "numeric(4,1)", false},
		{"-999.95", "numeric(4,1)", false},
		{"999.94", "numeric(4,1)", true},
		{"999.89", "numeric(4,1)", true},
		{"0.995", "numeric(2,2)", false},
		{"0.994", "numeric(2,2)", true},
		{"9.9995e2", "numeric(4,1)", false},
		{"9.9994e2", "numeric(4,1)", true},
	}
	for _, tc := range validNumCases {
		var got bool
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, $2)`, tc.val, tc.typ).Scan(&got); err != nil {
			t.Fatalf("pg_input_is_valid(%q, %q): err: %v", tc.val, tc.typ, err)
		}
		if got != tc.want {
			t.Fatalf("pg_input_is_valid(%q, %q) = %v, want %v", tc.val, tc.typ, got, tc.want)
		}
	}
}

func TestPGWave3_CodexRound3Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Preserve unrenamed columns in partial column-alias derived-table scope (#4820508187).
	rows, err := db.Query(`SELECT b, (SELECT b FROM (SELECT 1 AS a, 2 AS b) AS t(c)) AS inner_b FROM generate_series(4, 5) AS g(b) ORDER BY b`)
	if err != nil {
		t.Fatalf("partial alias derived table subquery err: %v", err)
	}
	var pairs [][2]int64
	for rows.Next() {
		var b, ib int64
		if err := rows.Scan(&b, &ib); err != nil {
			t.Fatalf("scan err: %v", err)
		}
		pairs = append(pairs, [2]int64{b, ib})
	}
	_ = rows.Close()
	wantPairs := [][2]int64{{4, 2}, {5, 2}}
	if !reflect.DeepEqual(pairs, wantPairs) {
		t.Fatalf("partial alias derived table pairs = %v, want %v", pairs, wantPairs)
	}

	// 2. PostgreSQL longest-match selection for regex alternatives (#4820508195).
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches('ab', 'a|ab')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('ab', 'a|ab') err: %v", err)
	}
	if mGot != `["ab"]` {
		t.Fatalf("regexp_matches('ab', 'a|ab') = %q, want [\"ab\"]", mGot)
	}
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr('ab', 'a|ab', 1, 1, 1)`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr('ab', 'a|ab', 1, 1, 1) err: %v", err)
	}
	if pos != 3 {
		t.Fatalf("regexp_instr('ab', 'a|ab', 1, 1, 1) = %d, want 3", pos)
	}

	// 3. Quoted literal text in numeric to_char masks (#4820508202).
	var fmtOut string
	if err := db.QueryRow(`SELECT to_char(123, 'FM999"USD"')`).Scan(&fmtOut); err != nil {
		t.Fatalf("to_char quoted numeric literal err: %v", err)
	}
	if fmtOut != "123USD" {
		t.Fatalf("to_char(123, 'FM999\"USD\"') = %q, want \"123USD\"", fmtOut)
	}

	// 4. Quoted literals in to_date / to_timestamp skip input chars without equality check (#4820508209).
	var dtOut string
	if err := db.QueryRow(`SELECT to_date('2024x02x03', 'YYYY"-"MM"-"DD')`).Scan(&dtOut); err != nil {
		t.Fatalf("to_date quoted literal skip err: %v", err)
	}
	if dtOut != "2024-02-03" {
		t.Fatalf("to_date('2024x02x03', 'YYYY\"-\"MM\"-\"DD') = %q, want \"2024-02-03\"", dtOut)
	}
	if err := db.QueryRow(`SELECT to_timestamp('2024x02x03 10:20:30', 'YYYY"-"MM"-"DD HH24:MI:SS')`).Scan(&dtOut); err != nil {
		t.Fatalf("to_timestamp quoted literal skip err: %v", err)
	}
	if dtOut != "2024-02-03 10:20:30" {
		t.Fatalf("to_timestamp quoted literal skip = %q, want \"2024-02-03 10:20:30\"", dtOut)
	}
}

func TestPGWave3_CodexRound4Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Preserve non-greedy regex match selection while keeping longest-match for alternatives (#4820560754).
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches('abc', '.+?')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('abc', '.+?') err: %v", err)
	}
	if mGot != `["a"]` {
		t.Fatalf("regexp_matches('abc', '.+?') = %q, want [\"a\"]", mGot)
	}
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr('abc', '.+?', 1, 1, 1)`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr('abc', '.+?', 1, 1, 1) err: %v", err)
	}
	if pos != 2 {
		t.Fatalf("regexp_instr('abc', '.+?', 1, 1, 1) = %d, want 2", pos)
	}
	// Alternatives remain greedy (longest-match).
	if err := db.QueryRow(`SELECT regexp_matches('ab', 'a|ab')`).Scan(&mGot); err != nil || mGot != `["ab"]` {
		t.Fatalf("regexp_matches('ab', 'a|ab') = (%q, %v), want [\"ab\"]", mGot, err)
	}

	// 2. Consume alternate date/time separators outside FX mode (#4820560762).
	var dtOut string
	if err := db.QueryRow(`SELECT to_date('2024/02/03', 'YYYY-MM-DD')`).Scan(&dtOut); err != nil {
		t.Fatalf("to_date alternate separator err: %v", err)
	}
	if dtOut != "2024-02-03" {
		t.Fatalf("to_date('2024/02/03', 'YYYY-MM-DD') = %q, want \"2024-02-03\"", dtOut)
	}
	if err := db.QueryRow(`SELECT to_timestamp('2024/02/03 10-20-30', 'YYYY-MM-DD HH24:MI:SS')`).Scan(&dtOut); err != nil {
		t.Fatalf("to_timestamp alternate separator err: %v", err)
	}
	if dtOut != "2024-02-03 10:20:30" {
		t.Fatalf("to_timestamp alternate separator = %q, want \"2024-02-03 10:20:30\"", dtOut)
	}

	// 3. Accumulate MS and US fractional timestamp fields additively (#4820560770).
	if err := db.QueryRow(`SELECT to_timestamp('2024-02-03 15:12:02.020.001230', 'YYYY-MM-DD HH24:MI:SS.MS.US')`).Scan(&dtOut); err != nil {
		t.Fatalf("to_timestamp MS+US err: %v", err)
	}
	if dtOut != "2024-02-03 15:12:02.02123" {
		t.Fatalf("to_timestamp MS+US = %q, want \"2024-02-03 15:12:02.02123\"", dtOut)
	}
}

func TestPGWave3_CodexRound5Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P1: Bound capture-slot allocations before collecting global regex matches (#4820665645).
	manyGroups := strings.Repeat("()", 200) + "a"
	longInput := strings.Repeat("a", 5000)
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches($1, $2, 'g')`, longInput, manyGroups).Scan(&mGot); err == nil {
		t.Fatalf("expected memory budget error for many-group global regexp_matches")
	}
	// Also verify ByteArena cap enforcement directly.
	arena := query.NewByteArena(1024)
	ce, err := query.CompileExpr(
		query.Call("REGEXP_MATCHES", query.Lit(query.StringValue(strings.Repeat("a", 100))), query.Lit(query.StringValue(strings.Repeat("()", 100)+"a")), query.Lit(query.StringValue("g"))),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr err: %v", err)
	}
	if _, err := ce.Eval(nil, query.RowMeta{}, arena, query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded under 1KB ByteArena, got %v", err)
	}

	// 2. Apply TZH/TZM timestamp-template offsets instead of discarding them (#4820665648).
	var dtOut string
	if err := db.QueryRow(`SELECT to_timestamp('2024-01-01 12:00 +05:30', 'YYYY-MM-DD HH24:MI TZH:TZM')`).Scan(&dtOut); err != nil {
		t.Fatalf("to_timestamp TZH:TZM err: %v", err)
	}
	if dtOut != "2024-01-01 06:30:00" {
		t.Fatalf("to_timestamp TZH:TZM = %q, want \"2024-01-01 06:30:00\"", dtOut)
	}
	if err := db.QueryRow(`SELECT to_timestamp('2024-01-01 12:00 -04:00', 'YYYY-MM-DD HH24:MI TZH:TZM')`).Scan(&dtOut); err != nil {
		t.Fatalf("to_timestamp negative TZH:TZM err: %v", err)
	}
	if dtOut != "2024-01-01 16:00:00" {
		t.Fatalf("to_timestamp negative TZH:TZM = %q, want \"2024-01-01 16:00:00\"", dtOut)
	}

	// 3. Resolve uncorrelated scalar subqueries in table-function arguments (#4820665653).
	rows, err := db.Query(`SELECT * FROM generate_series(1, (SELECT 3))`)
	if err != nil {
		t.Fatalf("generate_series with scalar subquery arg err: %v", err)
	}
	var vals []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan err: %v", err)
		}
		vals = append(vals, v)
	}
	_ = rows.Close()
	if !reflect.DeepEqual(vals, []int64{1, 2, 3}) {
		t.Fatalf("generate_series(1, (SELECT 3)) = %v, want [1 2 3]", vals)
	}

	// 4. Register implicit table-function aliases in inner scopes (#4820665657).
	var innerVal int64
	if err := db.QueryRow(`SELECT (SELECT generate_series.generate_series FROM generate_series(1, 1)) FROM generate_series(2, 2)`).Scan(&innerVal); err != nil {
		t.Fatalf("implicit generate_series alias in inner scope err: %v", err)
	}
	if innerVal != 1 {
		t.Fatalf("implicit generate_series alias innerVal = %d, want 1", innerVal)
	}
}

func TestPGWave3_CodexRound6Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. regexp_instr with start > 1 must not let earlier matches consume eligible matches (#4820747205).
	instrCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT regexp_instr('abc', '^abc|bc', 2)`, 2},
		{`SELECT regexp_instr('abc', '^abc|bc', 1)`, 1},
		{`SELECT regexp_instr('abc', '^.', 2)`, 0},
		{`SELECT regexp_instr('foobar', '\ybar', 4, 1)`, 0},
		{`SELECT regexp_instr('foo bar', '\ybar', 4, 1)`, 5},
	}
	for _, tc := range instrCases {
		var got int64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.sql, got, tc.want)
		}
	}

	// 2. FX mode enforces exact separator/whitespace matching in to_timestamp and to_date (#4820747213).
	var dtAny any
	if err := db.QueryRow(`SELECT to_timestamp('2000    JUN', 'FXYYYY MON')`).Scan(&dtAny); err == nil {
		t.Fatalf("expected error for extra whitespace under FX mode, got %v", dtAny)
	}
	if err := db.QueryRow(`SELECT to_date('2024//02/03', 'FXYYYY-MM-DD')`).Scan(&dtAny); err == nil {
		t.Fatalf("expected error for extra separator under FX mode, got %v", dtAny)
	}
	var dtOut string
	if err := db.QueryRow(`SELECT to_timestamp('2000 JUN', 'FXYYYY MON')`).Scan(&dtOut); err != nil || dtOut != "2000-06-01 00:00:00" {
		t.Fatalf("to_timestamp('2000 JUN', 'FXYYYY MON') = (%q, %v), want 2000-06-01 00:00:00", dtOut, err)
	}
	if err := db.QueryRow(`SELECT to_date('2024-02-03', 'FXYYYY-MM-DD')`).Scan(&dtOut); err != nil || dtOut != "2024-02-03" {
		t.Fatalf("to_date('2024-02-03', 'FXYYYY-MM-DD') = (%q, %v), want 2024-02-03", dtOut, err)
	}
}

func TestPGWave3_CodexRound7Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P1: Bound JSON container allocations against ByteArena budget (#4820851264, #4827639363).
	// Raw JSON is ~203 bytes (< 1 KiB), so failure specifically exercises decoded jsonbNode budgeting.
	arrJSON := "[" + strings.Repeat("0,", 100) + "0]"
	arena := query.NewByteArena(1024)
	ce, err := query.CompileExpr(
		query.Call("JSONB_SET",
			query.Lit(query.StringValue(arrJSON)),
			query.Lit(query.StringValue("{0}")),
			query.Lit(query.StringValue("1")),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr err: %v", err)
	}
	if _, err := ce.Eval(nil, query.RowMeta{}, arena, query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for 101-element JSON array under 1KB ByteArena, got %v", err)
	}
	// Also test pre-parsed KindArray modification copy against 1KB ByteArena:
	// 8 null elements decode within 1 KiB (empty path "{}" succeeds), while "{0}" exceeds 1 KiB on mutation copy.
	elems := make([]query.Value, 8)
	for i := range elems {
		elems[i] = query.NullValue()
	}
	ce2OK, err := query.CompileExpr(
		query.Call("JSONB_SET",
			query.Lit(query.ArrayValue(elems)),
			query.Lit(query.StringValue("{}")),
			query.Lit(query.Int64Value(99)),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr KindArray ok err: %v", err)
	}
	if _, err := ce2OK.Eval(nil, query.RowMeta{}, query.NewByteArena(1024), query.NullSemanticsSQL); err != nil {
		t.Fatalf("expected 8-element KindArray decode with empty path to fit in 1KB ByteArena, got %v", err)
	}
	ce2, err := query.CompileExpr(
		query.Call("JSONB_SET",
			query.Lit(query.ArrayValue(elems)),
			query.Lit(query.StringValue("{0}")),
			query.Lit(query.Int64Value(99)),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr KindArray err: %v", err)
	}
	if _, err := ce2.Eval(nil, query.RowMeta{}, query.NewByteArena(1024), query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for KindArray mutation copy under 1KB ByteArena, got %v", err)
	}

	// 2. P2: Preserve line context when retrying after a rejected boundary match (#4820851275).
	instrCases := []struct {
		sql  string
		arg  string
		want int64
	}{
		{`SELECT regexp_instr($1, '^.', 2, 1, 0, 'n')`, "abc", 0},
		{`SELECT regexp_instr($1, '^.', 2, 1, 0, 'n')`, "ab\nc", 4},
		{`SELECT regexp_instr($1, '^.', 2, 2, 0, 'n')`, "a\nb\nc", 5},
		{`SELECT regexp_instr($1, '^.', 3, 1, 0, 'n')`, "a\nb", 3},
	}
	for _, tc := range instrCases {
		var got int64
		if err := db.QueryRow(tc.sql, tc.arg).Scan(&got); err != nil {
			t.Fatalf("%s (%q): err: %v", tc.sql, tc.arg, err)
		}
		if got != tc.want {
			t.Fatalf("%s (%q): got %d, want %d", tc.sql, tc.arg, got, tc.want)
		}
	}
}

func TestPGWave3_CodexRound8Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P1: Two-pass streaming format() uses O(1) scratch memory even for many empty placeholders (#4820952015).
	arena := query.NewByteArena(1024)
	manyPlaceholders := strings.Repeat("%1$s", 2000)
	ce, err := query.CompileExpr(
		query.Call("FORMAT", query.Lit(query.StringValue(manyPlaceholders)), query.Lit(query.StringValue(""))),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr format err: %v", err)
	}
	v, err := ce.Eval(nil, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if err != nil || v.Kind != query.KindString || v.AsString() != "" {
		t.Fatalf("format many empty placeholders = (%s, %q, %v), want (string, \"\", nil)", v.Kind, v.AsString(), err)
	}

	// 2. P2: Deduplicate JSON object keys (last-key-wins) before jsonb_set/jsonb_insert (#4820952027).
	var jsonOut string
	if err := db.QueryRow(`SELECT jsonb_set('{"a":1,"a":2}', '{a}', '3')`).Scan(&jsonOut); err != nil {
		t.Fatalf("jsonb_set duplicate keys err: %v", err)
	}
	if jsonOut != `{"a":3}` {
		t.Fatalf("jsonb_set('{\"a\":1,\"a\":2}', '{a}', '3') = %q, want {\"a\":3}", jsonOut)
	}

	// 3. P2: Sentinel probe must not consume valid unanchored alternatives (#4820952040).
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr('xaa', 'a+|^b', 2, 1, 0, 'n')`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr('xaa', 'a+|^b', 2, 1, 0, 'n') err: %v", err)
	}
	if pos != 2 {
		t.Fatalf("regexp_instr('xaa', 'a+|^b', 2, 1, 0, 'n') = %d, want 2", pos)
	}

	// 4. P2: Preserve empty regex matches adjacent to nonempty matches (#4820952045).
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches('a', 'a*', 'g')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('a', 'a*', 'g') err: %v", err)
	}
	if mGot != `[["a"],[""]]` {
		t.Fatalf("regexp_matches('a', 'a*', 'g') = %q, want [[\"a\"],[\"\"]]", mGot)
	}
	if err := db.QueryRow(`SELECT regexp_instr('a', 'a*', 1, 2)`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr('a', 'a*', 1, 2) err: %v", err)
	}
	if pos != 2 {
		t.Fatalf("regexp_instr('a', 'a*', 1, 2) = %d, want 2", pos)
	}
}

func TestPGWave3_CodexRound9Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// P1: Zero-copy boundary probe in pgFindAllRegexpMatches avoids O(N^2) allocations (#4821034829).
	// Verify both correctness and linear behavior on 10,000 'a' chars with '\y|a'.
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr($1, '\y|a', 1, 5000)`, strings.Repeat("a", 10000)).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr 10k '\\y|a' err: %v", err)
	}
	// Under PostgreSQL longest-match semantics on '\y|a', 'a' (len 1) beats '\y' (len 0) at pos 1..10000.
	if pos != 5000 {
		t.Fatalf("regexp_instr 10k '\\y|a' occ 5000 = %d, want 5000", pos)
	}
	// Verify multi-byte UTF-8 preceding rune works with in-place s[pos-prevSz:] slice.
	if err := db.QueryRow(`SELECT regexp_instr('éaa', 'a+|^b', 2, 1, 0, 'n')`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr utf8 prevRune err: %v", err)
	}
	if pos != 2 {
		t.Fatalf("regexp_instr('éaa', 'a+|^b', 2, 1, 0, 'n') = %d, want 2", pos)
	}
}

func TestPGWave3_CodexRound10Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Bound JSON path allocations before copying elements (#4821507608).
	bigPath := "{" + strings.Repeat("a", 5000) + "}"
	cePath, err := query.CompileExpr(
		query.Call("JSONB_SET",
			query.Lit(query.StringValue("{}")),
			query.Lit(query.StringValue(bigPath)),
			query.Lit(query.StringValue("1")),
			query.Lit(query.BoolValue(false)),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr jsonb_set path err: %v", err)
	}
	if _, err := cePath.Eval(nil, query.RowMeta{}, query.NewByteArena(1024), query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for oversized JSONB path under 1KB ByteArena, got %v", err)
	}

	// 2. Bound numeric-format scratch allocations against the arena (#4821507616).
	bigMask := "FM" + strings.Repeat("9", 5000)
	ceFmt, err := query.CompileExpr(
		query.Call("TO_CHAR", query.Lit(query.Int64Value(1)), query.Lit(query.StringValue(bigMask))),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr to_char mask err: %v", err)
	}
	if _, err := ceFmt.Eval(nil, query.RowMeta{}, query.NewByteArena(1024), query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for oversized to_char numeric mask under 1KB ByteArena, got %v", err)
	}

	// 3. Trim optional fractional zeros before emitting literal suffixes (#4821507626).
	fmtCases := []struct {
		sql  string
		want string
	}{
		{`SELECT to_char(1.2, 'FM9.99"0"')`, "1.20"},
		{`SELECT to_char(1.2, 'FM9.99"USD"')`, "1.2USD"},
		{`SELECT to_char(1.2, 'FM9.00"0"')`, "1.200"},
	}
	for _, tc := range fmtCases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.sql, got, tc.want)
		}
	}

	// 4. Check unconstrained numeric limits (131,072 integer digits) before returning success (#4821507636).
	var valid bool
	if err := db.QueryRow(`SELECT pg_input_is_valid('1e131072', 'numeric')`).Scan(&valid); err != nil || valid {
		t.Fatalf("pg_input_is_valid('1e131072', 'numeric') = (%v, %v), want false", valid, err)
	}
	if err := db.QueryRow(`SELECT pg_input_is_valid('1e131071', 'numeric')`).Scan(&valid); err != nil || !valid {
		t.Fatalf("pg_input_is_valid('1e131071', 'numeric') = (%v, %v), want true", valid, err)
	}
}

func TestPGWave3_CodexRound11Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P1: Single-pass O(N) boundary search avoids quadratic rescanning (#4822146538).
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr($1, '^a*$', 2, 1, 0, 'n')`, strings.Repeat("a", 20000)).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr 20k '^a*$' err: %v", err)
	}
	if pos != 0 {
		t.Fatalf("regexp_instr 20k '^a*$' = %d, want 0", pos)
	}

	// 2. P2: FX separators consume exactly one char without requiring identical chars (#4822146546).
	var dtOut string
	if err := db.QueryRow(`SELECT to_date('2024/02/03', 'FXYYYY-MM-DD')`).Scan(&dtOut); err != nil || dtOut != "2024-02-03" {
		t.Fatalf("to_date('2024/02/03', 'FXYYYY-MM-DD') = (%q, %v), want 2024-02-03", dtOut, err)
	}
	if err := db.QueryRow(`SELECT to_timestamp('2024/02/03 10-20-30', 'FXYYYY-MM-DD HH24:MI:SS')`).Scan(&dtOut); err != nil || dtOut != "2024-02-03 10:20:30" {
		t.Fatalf("to_timestamp FX alt sep = (%q, %v), want 2024-02-03 10:20:30", dtOut, err)
	}

	// 3. P2: Allow PostgreSQL numeric scales outside 0..precision (-1000..1000) (#4822146551).
	scaleCases := []struct {
		val  string
		typ  string
		want bool
	}{
		{"0.00123", "numeric(3,5)", true},
		{"0.009995", "numeric(3,5)", false},
		{"0.01", "numeric(3,5)", false},
		{"12000", "numeric(2,-3)", true},
		{"99499", "numeric(2,-3)", true},
		{"99500", "numeric(2,-3)", false},
	}
	for _, tc := range scaleCases {
		var got bool
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, $2)`, tc.val, tc.typ).Scan(&got); err != nil {
			t.Fatalf("pg_input_is_valid(%q, %q): err: %v", tc.val, tc.typ, err)
		}
		if got != tc.want {
			t.Fatalf("pg_input_is_valid(%q, %q) = %v, want %v", tc.val, tc.typ, got, tc.want)
		}
	}
}

func TestPGWave3_CodexRound12Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Shortest whole-match selection for mixed quantifiers (#4822578019).
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches('abbb', 'a+?b+')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('abbb', 'a+?b+') err: %v", err)
	}
	if mGot != `["ab"]` {
		t.Fatalf("regexp_matches('abbb', 'a+?b+') = %q, want [\"ab\"]", mGot)
	}
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr('abbb', 'a+?b+', 1, 1, 1)`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr('abbb', 'a+?b+', 1, 1, 1) err: %v", err)
	}
	if pos != 3 {
		t.Fatalf("regexp_instr('abbb', 'a+?b+', 1, 1, 1) = %d, want 3", pos)
	}

	// 2. Exclude newlines from negated bracket classes in newline-sensitive modes ('n'/'m'/'p') (#4822578030).
	if err := db.QueryRow(`SELECT regexp_instr($1, 'a[^x]b', 1, 1, 0, 'n')`, "a\nb").Scan(&pos); err != nil || pos != 0 {
		t.Fatalf("regexp_instr('a\\nb', 'a[^x]b', 'n') = (%d, %v), want 0", pos, err)
	}
	if err := db.QueryRow(`SELECT regexp_instr($1, 'a[^x]b', 1, 1, 0, 'p')`, "a\nb").Scan(&pos); err != nil || pos != 0 {
		t.Fatalf("regexp_instr('a\\nb', 'a[^x]b', 'p') = (%d, %v), want 0", pos, err)
	}
	if err := db.QueryRow(`SELECT regexp_instr($1, 'a[^x]b')`, "a\nb").Scan(&pos); err != nil || pos != 1 {
		t.Fatalf("regexp_instr('a\\nb', 'a[^x]b') default = (%d, %v), want 1", pos, err)
	}
	if err := db.QueryRow(`SELECT regexp_instr($1, 'a[^x]b', 1, 1, 0, 'n')`, "ayb").Scan(&pos); err != nil || pos != 1 {
		t.Fatalf("regexp_instr('ayb', 'a[^x]b', 'n') = (%d, %v), want 1", pos, err)
	}

	// 3. Allow NaN in precision-constrained numeric types while still rejecting Infinity (#4822578041).
	var valid bool
	if err := db.QueryRow(`SELECT pg_input_is_valid('NaN', 'numeric(10,2)')`).Scan(&valid); err != nil || !valid {
		t.Fatalf("pg_input_is_valid('NaN', 'numeric(10,2)') = (%v, %v), want true", valid, err)
	}
	if err := db.QueryRow(`SELECT pg_input_is_valid('Infinity', 'numeric(10,2)')`).Scan(&valid); err != nil || valid {
		t.Fatalf("pg_input_is_valid('Infinity', 'numeric(10,2)') = (%v, %v), want false", valid, err)
	}
}

func TestPGWave3_CodexRound13Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Preserve exact JSON numbers (above uint64 / high-precision decimal / huge exponent)
	// during jsonb_set and jsonb_insert path modifications (#4822749156).
	jsonCases := []struct {
		sql  string
		want string
	}{
		{
			`SELECT jsonb_set('{"id":18446744073709551617}', '{x}', '1')`,
			`{"id":18446744073709551617,"x":1}`,
		},
		{
			`SELECT jsonb_insert('{"id":18446744073709551617,"dec":0.100000000000000000000001,"big":1e500}', '{x}', '99999999999999999999999999999')`,
			`{"id":18446744073709551617,"dec":0.100000000000000000000001,"big":1e500,"x":99999999999999999999999999999}`,
		},
		{
			`SELECT jsonb_set('[18446744073709551617,2]', '{1}', '18446744073709551619')`,
			`[18446744073709551617,18446744073709551619]`,
		},
	}
	for _, tc := range jsonCases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}

	// 2. Apply PostgreSQL POSIX match selection to captured subexpressions (#4822749166).
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches('ab', '(a|ab)(b?)')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('ab', '(a|ab)(b?)') err: %v", err)
	}
	if mGot != `["ab",""]` {
		t.Fatalf("regexp_matches('ab', '(a|ab)(b?)') = %q, want [\"ab\",\"\"]", mGot)
	}
	if err := db.QueryRow(`SELECT regexp_matches('ab', '(a|ab)(b?)', 'g')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('ab', '(a|ab)(b?)', 'g') err: %v", err)
	}
	if mGot != `[["ab",""]]` {
		t.Fatalf("regexp_matches('ab', '(a|ab)(b?)', 'g') = %q, want [[\"ab\",\"\"]]", mGot)
	}
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr('ab', '(a|ab)(b?)', 1, 1, 1, '', 1)`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr('ab', '(a|ab)(b?)', 1, 1, 1, '', 1) err: %v", err)
	}
	if pos != 3 {
		t.Fatalf("regexp_instr('ab', '(a|ab)(b?)', 1, 1, 1, '', 1) = %d, want 3", pos)
	}
	// Non-greedy first capture followed by greedy second capture with forced whole match.
	if err := db.QueryRow(`SELECT regexp_matches('aaab', '(a+?)(a+)b')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('aaab', '(a+?)(a+)b') err: %v", err)
	}
	if mGot != `["a","aa"]` {
		t.Fatalf("regexp_matches('aaab', '(a+?)(a+)b') = %q, want [\"a\",\"aa\"]", mGot)
	}
}

func TestPGWave3_CodexRound14Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Bound timestamp-format scratch allocations against the arena (#4822917593).
	emptyQuotedFmt := strings.Repeat(`""`, 100_000)
	ceEmpty, err := query.CompileExpr(
		query.Call("TO_CHAR", query.Lit(query.StringValue("2025-01-02 03:04:05")), query.Lit(query.StringValue(emptyQuotedFmt))),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr to_char empty quoted err: %v", err)
	}
	v, err := ceEmpty.Eval(nil, query.RowMeta{}, query.NewByteArena(1024), query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("to_char empty quoted literals err: %v", err)
	}
	if v.Kind != query.KindString || v.AsString() != "" {
		t.Fatalf("to_char empty quoted literals = (%s, %q), want (string, \"\")", v.Kind, v.AsString())
	}
	// Oversized timestamp output must fail with ErrMemoryLimitExceeded before arena copy under a small ByteArena.
	bigTsFmt := strings.Repeat("YYYY", 500)
	ceBig, err := query.CompileExpr(
		query.Call("TO_CHAR", query.Lit(query.StringValue("2025-01-02 03:04:05")), query.Lit(query.StringValue(bigTsFmt))),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr to_char big timestamp fmt err: %v", err)
	}
	bigArena := query.NewByteArena(1024)
	if _, err := ceBig.Eval(nil, query.RowMeta{}, bigArena, query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for oversized to_char timestamp output under 1KB ByteArena, got %v", err)
	}
	if bigArena.UsedBytes() != 0 {
		t.Fatalf("expected scratch preflight to reject before allocating into arena, used=%d", bigArena.UsedBytes())
	}

	// 2. Reject to_number input when template consumes no digits (#4822917597).
	for _, badSQL := range []string{
		`SELECT to_number('abc', '999')`,
		`SELECT to_number('', '999')`,
		`SELECT to_number('   ', '999.99')`,
	} {
		var f any
		if err := db.QueryRow(badSQL).Scan(&f); err == nil {
			t.Fatalf("%s: expected error when no digits consumed, got %v", badSQL, f)
		}
	}
}

func TestPGWave3_CodexRound15Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Preserve native string values inside native KindObject/KindArray containers
	// during jsonb_set and jsonb_insert (#4823025299).
	cases := []struct {
		sql  string
		want string
	}{
		{
			`SELECT jsonb_set(JSON_EXTRACT('{"label":"123"}', '$'), '{x}', '1')`,
			`{"label":"123","x":1}`,
		},
		{
			`SELECT jsonb_set(JSON_EXTRACT('{"label":"hello"}', '$'), '{x}', '1')`,
			`{"label":"hello","x":1}`,
		},
		{
			`SELECT jsonb_insert(JSON_EXTRACT('["123","hello"]', '$'), '{1}', '"mid"')`,
			`["123","mid","hello"]`,
		},
		{
			`SELECT jsonb_set('{"a":1}', '{nested}', JSON_EXTRACT('{"code":"007","name":"bond"}', '$'))`,
			`{"a":1,"nested":{"code":"007","name":"bond"}}`,
		},
	}
	for _, tc := range cases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

func TestPGWave3_CodexRound16Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Shortest whole-match selection across alternatives for non-greedy patterns (#4823156269).
	var mGot string
	if err := db.QueryRow(`SELECT regexp_matches('abb', 'a+?(bb|b)')`).Scan(&mGot); err != nil {
		t.Fatalf("regexp_matches('abb', 'a+?(bb|b)') err: %v", err)
	}
	if mGot != `["b"]` {
		t.Fatalf("regexp_matches('abb', 'a+?(bb|b)') = %q, want [\"b\"]", mGot)
	}
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr('abb', 'a+?(bb|b)', 1, 1, 1)`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr('abb', 'a+?(bb|b)', 1, 1, 1) err: %v", err)
	}
	if pos != 3 {
		t.Fatalf("regexp_instr('abb', 'a+?(bb|b)', 1, 1, 1) = %d, want 3", pos)
	}
	if err := db.QueryRow(`SELECT regexp_instr('abb', 'a+?(?:bb|b)', 1, 1, 1)`).Scan(&pos); err != nil {
		t.Fatalf("regexp_instr('abb', 'a+?(?:bb|b)', 1, 1, 1) err: %v", err)
	}
	if pos != 3 {
		t.Fatalf("regexp_instr('abb', 'a+?(?:bb|b)', 1, 1, 1) = %d, want 3", pos)
	}

	// 2. Validate PostgreSQL's 16,383 fractional-digit limit for unconstrained numeric (#4823156275).
	numCases := []struct {
		val  string
		want bool
	}{
		{"1e-16383", true},
		{"1e-16384", false},
		{"1.0e-16383", false},
		{"0.1e-16382", true},
		{"0e-16384", false},
		{"1e-9223372036854775808", false},
	}
	for _, tc := range numCases {
		var valid bool
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, 'numeric')`, tc.val).Scan(&valid); err != nil {
			t.Fatalf("pg_input_is_valid(%q, 'numeric') err: %v", tc.val, err)
		}
		if valid != tc.want {
			t.Fatalf("pg_input_is_valid(%q, 'numeric') = %v, want %v", tc.val, valid, tc.want)
		}
	}
}

func TestPGWave3_CodexRound17Regressions(t *testing.T) {
	// 1. Exact mixed signed/unsigned integer arithmetic in width_bucket (#4823294497).
	ceMixed, err := query.CompileExpr(
		query.Call("WIDTH_BUCKET",
			query.Lit(query.Uint64Value(9007199254740993)),
			query.Lit(query.Int64Value(9007199254740992)),
			query.Lit(query.Int64Value(9007199254740994)),
			query.Lit(query.Int64Value(2)),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr width_bucket mixed int err: %v", err)
	}
	v, err := ceMixed.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("width_bucket mixed int eval err: %v", err)
	}
	if v.Kind != query.KindInt64 || v.I64 != 2 {
		t.Fatalf("width_bucket(uint64(9007199254740993), 9007199254740992, 9007199254740994, 2) = (%s, %d), want 2", v.Kind, v.I64)
	}

	// Also verify mixed negative int64 bound with >MaxInt64 uint64 upper bound.
	ceWide, err := query.CompileExpr(
		query.Call("WIDTH_BUCKET",
			query.Lit(query.Uint64Value(1<<63)),
			query.Lit(query.Int64Value(-10)),
			query.Lit(query.Uint64Value(math.MaxUint64)),
			query.Lit(query.Int64Value(2)),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr width_bucket wide mixed err: %v", err)
	}
	v, err = ceWide.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("width_bucket wide mixed eval err: %v", err)
	}
	if v.Kind != query.KindInt64 || v.I64 != 2 {
		t.Fatalf("width_bucket wide mixed = (%s, %d), want 2", v.Kind, v.I64)
	}

	// 2. Reject NaN operand in width_bucket (#4823294521).
	ceNaN, err := query.CompileExpr(
		query.Call("WIDTH_BUCKET",
			query.Lit(query.Float64Value(math.NaN())),
			query.Lit(query.Int64Value(0)),
			query.Lit(query.Int64Value(10)),
			query.Lit(query.Int64Value(5)),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr width_bucket NaN err: %v", err)
	}
	if got, err := ceNaN.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL); err == nil {
		t.Fatalf("width_bucket(NaN, 0, 10, 5): expected error, got (%s, %v)", got.Kind, got.I64)
	}
}

func TestPGWave3_CodexRound18Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Bound POSIX refinement scratch memory against the query ByteArena (#4823412985).
	ceRefine, err := query.CompileExpr(
		query.Call("REGEXP_INSTR",
			query.Lit(query.StringValue("b")),
			query.Lit(query.StringValue("(a{400}|b)()()()()()()()")),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr regexp_instr POSIX scratch err: %v", err)
	}
	if _, err := ceRefine.Eval(nil, query.RowMeta{}, query.NewByteArena(4096), query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for oversized POSIX refinement scratch under 4KB ByteArena, got %v", err)
	}

	// 2. Skip unquoted ordinary template text regardless of input character equality (#4823412992).
	var dt string
	if err := db.QueryRow(`SELECT to_date('2000y6m1d', 'yyyytMMtDDt')`).Scan(&dt); err != nil {
		t.Fatalf("to_date('2000y6m1d', 'yyyytMMtDDt') err: %v", err)
	}
	if dt != "2000-06-01" {
		t.Fatalf("to_date('2000y6m1d', 'yyyytMMtDDt') = %q, want 2000-06-01", dt)
	}
	if err := db.QueryRow(`SELECT to_char(to_timestamp('2000y6m1d 08h09m10s', 'yyyytMMtDDt HH24tMItSSt'), 'YYYY-MM-DD HH24:MI:SS')`).Scan(&dt); err != nil {
		t.Fatalf("to_timestamp ordinary template text err: %v", err)
	}
	if dt != "2000-06-01 08:09:10" {
		t.Fatalf("to_timestamp ordinary template text = %q, want 2000-06-01 08:09:10", dt)
	}
}

func TestPGWave3_CodexRound19Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Validate JSONB-specific constraints separately from JSON syntax (#4823555526).
	jsonbCases := []struct {
		val  string
		typ  string
		want bool
	}{
		{`"\u0000"`, "json", true},
		{`"\u0000"`, "jsonb", false},
		{`"\ud800"`, "json", true},
		{`"\ud800"`, "jsonb", false},
		{`"\udc00"`, "jsonb", false},
		{`"\ud83d\ude00"`, "jsonb", true}, // valid surrogate pair (😀)
		{`1e131072`, "json", true},
		{`1e131072`, "jsonb", false},
		{`1e131071`, "jsonb", true},
		{`1e-16384`, "jsonb", false},
		{`{"n":1e131072}`, "jsonb", false},
		{`{"ok":"hello"}`, "jsonb", true},
	}
	for _, tc := range jsonbCases {
		var valid bool
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, $2)`, tc.val, tc.typ).Scan(&valid); err != nil {
			t.Fatalf("pg_input_is_valid(%q, %q) err: %v", tc.val, tc.typ, err)
		}
		if valid != tc.want {
			t.Fatalf("pg_input_is_valid(%q, %q) = %v, want %v", tc.val, tc.typ, valid, tc.want)
		}
	}

	// 2. Decode backslash escapes in unquoted JSON path elements (#4823555539).
	var out string
	if err := db.QueryRow(`SELECT jsonb_set($1, $2, '2')`, `{"a,b":1}`, `{a\,b}`).Scan(&out); err != nil {
		t.Fatalf("jsonb_set escaped comma path err: %v", err)
	}
	if out != `{"a,b":2}` {
		t.Fatalf("jsonb_set escaped comma path = %q, want {\"a,b\":2}", out)
	}
	if err := db.QueryRow(`SELECT jsonb_insert($1, $2, '9')`, `{"a":1}`, `{x\,y}`).Scan(&out); err != nil {
		t.Fatalf("jsonb_insert escaped comma path err: %v", err)
	}
	if out != `{"a":1,"x,y":9}` {
		t.Fatalf("jsonb_insert escaped comma path = %q, want {\"a\":1,\"x,y\":9}", out)
	}
	if err := db.QueryRow(`SELECT jsonb_set($1, $2, '3')`, `{"NULL":1}`, `{\NULL}`).Scan(&out); err != nil {
		t.Fatalf("jsonb_set escaped NULL path err: %v", err)
	}
	if out != `{"NULL":3}` {
		t.Fatalf("jsonb_set escaped NULL path = %q, want {\"NULL\":3}", out)
	}
}

func TestPGWave3_CodexRound20Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P1: Transactional INSERT ... SELECT FROM generate_series(...) with a
	// subquery arg must execute against the transaction's RYOW snapshot rather
	// than reading live committed state outside the txn (#4823697781, #6795).
	for _, name := range []string{"r20_src", "r20_dest"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO r20_src (_id, v) VALUES ('s1', 1)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("stage insert r20_src: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO r20_dest (_id, id) SELECT 'd1', 7 FROM generate_series(1, (SELECT count(*) FROM r20_src))`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("transactional INSERT ... SELECT FROM generate_series with subquery arg: %v", err)
	}
	var destInTx int64
	if err := tx.QueryRow(`SELECT count(*) FROM r20_dest`).Scan(&destInTx); err != nil || destInTx != 1 {
		_ = tx.Rollback()
		t.Fatalf("r20_dest count in tx = (%d, %v), want (1, nil)", destInTx, err)
	}
	_ = tx.Rollback()
	var destAfterRollback int64
	if err := db.QueryRow(`SELECT count(*) FROM r20_dest`).Scan(&destAfterRollback); err != nil || destAfterRollback != 0 {
		t.Fatalf("r20_dest count after rollback = (%d, %v), want (0, nil)", destAfterRollback, err)
	}

	// 2. P2: Quote PG17 non-unreserved keywords (TYPE_FUNC_NAME_KEYWORD & COL_NAME_KEYWORD) in format('%I', ...) (#4823697790).
	for _, tc := range []struct {
		ident string
		want  string
	}{
		{"join", `"join"`},
		{"left", `"left"`},
		{"like", `"like"`},
		{"between", `"between"`},
		{"integer", `"integer"`},
		{"values", `"values"`},
		{"normal_col", `normal_col`},
	} {
		var got string
		if err := db.QueryRow(`SELECT format('%I', $1)`, tc.ident).Scan(&got); err != nil {
			t.Fatalf("format('%%I', %q) err: %v", tc.ident, err)
		}
		if got != tc.want {
			t.Fatalf("format('%%I', %q) = %q, want %q", tc.ident, got, tc.want)
		}
	}
}

func TestPGWave3_CodexRound21Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Clamp in-range int32 jsonb_insert array indexes before applying insert_after,
	// and reject out-of-int32-range indexes per PostgreSQL setPathArray (#4823934954, #4825100016).
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT jsonb_insert('[1,2,3]', '{2147483647}', '9', true)`, `[1,2,3,9]`},
		{`SELECT jsonb_insert('[1,2,3]', '{2147483647}', '9', false)`, `[1,2,3,9]`},
		{`SELECT jsonb_insert('[1,2,3]', '{-2147483647}', '9', true)`, `[9,1,2,3]`},
		{`SELECT jsonb_insert('[1,2,3]', '{-2147483648}', '9', false)`, `[9,1,2,3]`},
	} {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, badSQL := range []string{
		`SELECT jsonb_insert('[1,2,3]', '{9223372036854775807}', '9', true)`,
		`SELECT jsonb_insert('[1,2,3]', '{-9223372036854775808}', '9', false)`,
	} {
		var got any
		if err := db.QueryRow(badSQL).Scan(&got); err == nil {
			t.Fatalf("%s: expected ERANGE error for out-of-int32 index, got %v", badSQL, got)
		}
	}
}

func TestPGWave3_CodexRound22Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Anchor implicit sign and leading 'S' next to first emitted digit (#4824089590).
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT to_char(-12, '9999')`, "  -12"},
		{`SELECT to_char(-12, 'S9999')`, "  -12"},
		{`SELECT to_char(12, 'S9999')`, "  +12"},
		{`SELECT to_char(12, '9999')`, "   12"},
		{`SELECT to_char(-12, 'FM9999')`, "-12"},
		{`SELECT to_char(-12, '0999')`, "-0012"},
		{`SELECT to_char(-12, 'MI9999')`, "-  12"},
		{`SELECT to_char(-12, '9999MI')`, "  12-"},
		{`SELECT to_char(-12, '9999S')`, "  12-"},
	} {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}

	// 2. Return an error for noninteger JSON array path elements (#4824089606).
	for _, badSQL := range []string{
		`SELECT jsonb_set('[1,2]', '{x}', '3')`,
		`SELECT jsonb_insert('[1,2]', '{x}', '3')`,
		`SELECT jsonb_set('{"a":[1,2]}', '{a,foo}', '3')`,
	} {
		var s string
		if err := db.QueryRow(badSQL).Scan(&s); err == nil {
			t.Fatalf("%s: expected error for noninteger array path element, got %q", badSQL, s)
		}
	}
}

func TestPGWave3_CodexRound23Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Reject correlated scalar/EXISTS subqueries referencing outer columns inside TableFunc.Args (#4824248244).
	for _, badSQL := range []string{
		`SELECT a.x, (SELECT count(*) FROM generate_series(1, a.x)) FROM generate_series(1, 3) AS a(x)`,
		`SELECT a.x FROM generate_series(1, 3) AS a(x) WHERE EXISTS (SELECT 1 FROM generate_series(1, a.x))`,
		`SELECT a.x FROM generate_series(1, 3) AS a(x) WHERE a.x IN (SELECT g FROM generate_series(1, a.x) AS g)`,
	} {
		rows, err := db.Query(badSQL)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("%s: expected error for correlated table-function subquery, got nil", badSQL)
		}
	}

	// 2. Validate JSONB Unicode/numeric constraints before decoding jsonb_set/jsonb_insert arguments (#4824248256).
	for _, badSQL := range []string{
		`SELECT jsonb_set('{"s":"\ud800"}', '{x}', '1')`,
		`SELECT jsonb_set('{"s":"ok"}', '{x}', '"\ud800"')`,
		`SELECT jsonb_insert('{"s":"\u0000"}', '{x}', '1')`,
		`SELECT jsonb_insert('{"s":"ok"}', '{x}', '"\udc00"')`,
		`SELECT jsonb_set('{"n":1e131072}', '{x}', '1')`,
	} {
		var s string
		if err := db.QueryRow(badSQL).Scan(&s); err == nil {
			t.Fatalf("%s: expected error for invalid jsonb input, got %q", badSQL, s)
		}
	}
}

func TestPGWave3_CodexRound24Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Reject same-query / lateral column references in table-function arguments (#4824367026).
	for _, badSQL := range []string{
		`SELECT a.x, b.y FROM generate_series(1, 3) AS a(x) CROSS JOIN generate_series(1, a.x) AS b(y)`,
		`SELECT a.x, b.y FROM generate_series(1, 3) AS a(x) JOIN generate_series(1, a.x + 1) AS b(y) ON true`,
		`SELECT * FROM generate_series(1, nonexistent_col)`,
	} {
		rows, err := db.Query(badSQL)
		if err == nil {
			_ = rows.Close()
			t.Fatalf("%s: expected error for column reference in generate_series args, got nil", badSQL)
		}
	}
}

func TestPGWave3_CodexRound26Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Parse YYY (and Y/YY/YYYY) year tokens in longest-prefix order (#4824888290).
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT to_date('024-02-03', 'YYY-MM-DD')`, "2024-02-03"},
		{`SELECT to_date('999-02-03', 'YYY-MM-DD')`, "1999-02-03"},
		{`SELECT to_date('24-02-03', 'YY-MM-DD')`, "2024-02-03"},
		{`SELECT to_date('95-02-03', 'YY-MM-DD')`, "1995-02-03"},
		{`SELECT to_date('5-02-03', 'Y-MM-DD')`, "2005-02-03"},
		{`SELECT to_timestamp('024-02-03 04:05:06', 'YYY-MM-DD HH24:MI:SS')`, "2024-02-03 04:05:06"},
	} {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}

	// 2. Round epoch timestamps to microseconds (with carry) before formatting (#4824888305).
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT to_timestamp(0.9999999)`, "1970-01-01 00:00:01"},
		{`SELECT to_timestamp(-0.9999999)`, "1969-12-31 23:59:59"},
		{`SELECT to_timestamp(-0.0000009)`, "1969-12-31 23:59:59.999999"},
		{`SELECT to_timestamp(1.2345678)`, "1970-01-01 00:00:01.234568"},
	} {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

func TestPGWave3_CodexRound27Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4825104043: view catalog metadata includes TableFunc output columns.
	if _, err := db.Exec(`CREATE VIEW v_gs AS SELECT * FROM generate_series(1, 3) AS g(x)`); err != nil {
		t.Fatalf("create view v_gs: %v", err)
	}
	var colName, dataType string
	if err := db.QueryRow(`SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'v_gs'`).Scan(&colName, &dataType); err != nil {
		t.Fatalf("information_schema.columns for v_gs: %v", err)
	}
	if colName != "x" || dataType != "bigint" {
		t.Fatalf("v_gs catalog column = (%q, %q), want (\"x\", \"bigint\")", colName, dataType)
	}

	// 2. Codex P2 #4825104062: reject whitespace inside bytea hex digit pairs.
	var valid bool
	if err := db.QueryRow(`SELECT pg_input_is_valid('\xA B', 'bytea')`).Scan(&valid); err != nil || valid {
		t.Fatalf("pg_input_is_valid('\\xA B', 'bytea') = (%v, %v), want (false, nil)", valid, err)
	}
	if err := db.QueryRow(`SELECT pg_input_is_valid('\xAB CD', 'bytea')`).Scan(&valid); err != nil || !valid {
		t.Fatalf("pg_input_is_valid('\\xAB CD', 'bytea') = (%v, %v), want (true, nil)", valid, err)
	}

	// 3. CodeRabbit #4825099824: PG17 integer input syntax (0x/0o/0b and '_' separators).
	for _, tc := range []struct {
		val  string
		typ  string
		want bool
	}{
		{"0x1_ff", "int4", true},
		{"0o7_7", "int2", true},
		{"0b1010_0101", "int4", true},
		{"1_000_000", "int8", true},
		{"0x8000", "int2", false},
		{"-0x8000", "int2", true},
		{"1__0", "int4", false},
		{"_10", "int4", false},
		{"10_", "int4", false},
	} {
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, $2)`, tc.val, tc.typ).Scan(&valid); err != nil || valid != tc.want {
			t.Fatalf("pg_input_is_valid(%q, %q) = (%v, %v), want (%v, nil)", tc.val, tc.typ, valid, err, tc.want)
		}
	}

	// 4. CodeRabbit #4825099837: preserve backslashes in format('%L', ...) using E'...' escaping.
	var lit string
	if err := db.QueryRow(`SELECT format('%L', $1)`, `a\b'c`).Scan(&lit); err != nil {
		t.Fatalf("format('%%L', backslash) err: %v", err)
	}
	if lit != `E'a\\b''c'` {
		t.Fatalf("format('%%L', backslash) = %q, want %q", lit, `E'a\\b''c'`)
	}
	// CodeRabbit #4827211668: verify TreeDB SQL parser round-trips E'...' escape literals.
	var roundTrip string
	if err := db.QueryRow("SELECT " + lit).Scan(&roundTrip); err != nil {
		t.Fatalf("SELECT %s round-trip err: %v", lit, err)
	}
	if roundTrip != `a\b'c` {
		t.Fatalf("SELECT %s = %q, want %q", lit, roundTrip, `a\b'c`)
	}

	// 5. CodeRabbit #4825099849: preserve exact integers > 2^53 in to_number.
	var i64 int64
	if err := db.QueryRow(`SELECT to_number('9007199254740993', '9999999999999999')`).Scan(&i64); err != nil {
		t.Fatalf("to_number exact int64 err: %v", err)
	}
	if i64 != 9007199254740993 {
		t.Fatalf("to_number('9007199254740993') = %d, want 9007199254740993", i64)
	}

	// 6. CodeRabbit #4825099908 & #4825099925: reject scalar JSONB roots and combined depth > 128.
	for _, badSQL := range []string{
		`SELECT jsonb_set('1', '{a}', '2')`,
		`SELECT jsonb_set('1', '{}', '2')`,
		`SELECT jsonb_insert('"hi"', '{a}', '2')`,
	} {
		var out any
		if err := db.QueryRow(badSQL).Scan(&out); err == nil {
			t.Fatalf("%s: expected error for scalar root target, got %v", badSQL, out)
		}
	}
	deep70 := strings.Repeat(`{"a":`, 70) + `1` + strings.Repeat(`}`, 70)
	// CodeRabbit #4827211690: shallower-path control confirms operands parse cleanly on their own.
	var shallowOut string
	if err := db.QueryRow(`SELECT jsonb_set($1, '{a}', $2)`, deep70, deep70).Scan(&shallowOut); err != nil {
		t.Fatalf("expected shallower-path jsonb_set to succeed (combined depth 71 <= 128), got err: %v", err)
	}
	var deepOut any
	if err := db.QueryRow(`SELECT jsonb_set($1, $2, $3)`, deep70, "{"+strings.Repeat("a,", 69)+"a}", deep70).Scan(&deepOut); err == nil {
		t.Fatalf("expected depth-exceeded error for combined jsonb depth > 128, got %v", deepOut)
	}

	// 7. CodeRabbit #4825099990: PG17 \b (backspace) and \y (word boundary).
	var pos int64
	if err := db.QueryRow(`SELECT regexp_instr($1, '\bbar')`, "foo\bbar").Scan(&pos); err != nil || pos != 4 {
		t.Fatalf("regexp_instr backspace = (%d, %v), want (4, nil)", pos, err)
	}

	// 8. CodeRabbit #4825100027: validate all generate_series args before NULL shortcut.
	if rows, err := db.Query(`SELECT * FROM generate_series(NULL, nonexistent_col)`); err == nil {
		_ = rows.Close()
		t.Fatalf("expected error for generate_series(NULL, nonexistent_col)")
	}

	// 9. CodeRabbit #4825100038: remove replaced column names from star-schema discovery for partial column aliases.
	var corrOut int64
	if err := db.QueryRow(`SELECT x FROM generate_series(20, 20) o(x) WHERE EXISTS (SELECT 1 FROM (SELECT * FROM (SELECT 10 AS x, 20 AS z) s) d(a) WHERE x = z)`).Scan(&corrOut); err != nil {
		t.Fatalf("partial column-alias star-schema correlation err: %v", err)
	}
	if corrOut != 20 {
		t.Fatalf("partial column-alias star-schema correlation = %d, want 20", corrOut)
	}
}

func TestPGWave3_CodexRound28Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Codex P2 #4825293492: enforce PostgreSQL's timestamp range [4714-11-24 BC, 294276-12-31 23:59:59.999999]
	// across int64, uint64, and float64 epoch conversions.
	const (
		pgMinUnix = int64(-210866803200)
		pgEndUnix = int64(9224318016000)
	)

	// SQL-level checks (int64 + float64).
	validSQL := []struct {
		query string
		want  string
	}{
		{`SELECT to_timestamp(9224318015999)`, "294276-12-31 23:59:59"},
		{`SELECT to_timestamp(-210866803200)`, "-4713-11-24 00:00:00"},
		{`SELECT to_timestamp(-0.5)`, "1969-12-31 23:59:59.5"},
	}
	for _, tc := range validSQL {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}

	invalidSQL := []string{
		`SELECT to_timestamp(10000000000000)`,
		`SELECT to_timestamp(9224318016000)`,
		`SELECT to_timestamp(-210866803201)`,
		`SELECT to_timestamp(10000000000000.0)`,
		`SELECT to_timestamp(9224318016000.0)`,
		`SELECT to_timestamp(-210866803200.5)`,
		`SELECT to_timestamp(-210866803201.0)`,
	}
	for _, q := range invalidSQL {
		var out any
		if err := db.QueryRow(q).Scan(&out); err == nil {
			t.Fatalf("%s: expected out-of-range error, got %v", q, out)
		}
	}

	// Direct compiled-expression checks covering KindInt64, KindUint64, and KindFloat64.
	arena := query.NewByteArena(0)
	meta := query.RowMeta{}

	validVals := []struct {
		name string
		val  query.Value
		want string
	}{
		{"int64_max", query.Int64Value(pgEndUnix - 1), "294276-12-31 23:59:59"},
		{"int64_min", query.Int64Value(pgMinUnix), "-4713-11-24 00:00:00"},
		{"uint64_max", query.Uint64Value(uint64(pgEndUnix - 1)), "294276-12-31 23:59:59"},
		{"float64_max", query.Float64Value(float64(pgEndUnix - 1)), "294276-12-31 23:59:59"},
		{"float64_min", query.Float64Value(float64(pgMinUnix)), "-4713-11-24 00:00:00"},
		{"float64_neg_frac", query.Float64Value(-0.5), "1969-12-31 23:59:59.5"},
	}
	for _, tc := range validVals {
		ce, err := query.CompileExpr(query.Call("TO_TIMESTAMP", query.Lit(tc.val)), nil, nil)
		if err != nil {
			t.Fatalf("%s: CompileExpr: %v", tc.name, err)
		}
		arena.Reset()
		got, err := ce.Eval(nil, meta, arena, query.NullSemanticsSQL)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if got.Kind != query.KindString || got.AsStringUnsafe() != tc.want {
			t.Fatalf("%s = (%v, %q), want %q", tc.name, got.Kind, got.AsStringUnsafe(), tc.want)
		}
	}

	invalidVals := []struct {
		name string
		val  query.Value
	}{
		{"int64_above_end", query.Int64Value(pgEndUnix)},
		{"int64_1e13", query.Int64Value(10000000000000)},
		{"int64_below_min", query.Int64Value(pgMinUnix - 1)},
		{"uint64_end", query.Uint64Value(uint64(pgEndUnix))},
		{"uint64_1e13", query.Uint64Value(10000000000000)},
		{"uint64_max_u64", query.Uint64Value(math.MaxUint64)},
		{"float64_end", query.Float64Value(float64(pgEndUnix))},
		{"float64_1e13", query.Float64Value(1e13)},
		{"float64_below_min_half", query.Float64Value(float64(pgMinUnix) - 0.5)},
		{"float64_below_min", query.Float64Value(float64(pgMinUnix - 1))},
		{"float64_neg_1e13", query.Float64Value(-1e13)},
	}
	for _, tc := range invalidVals {
		ce, err := query.CompileExpr(query.Call("TO_TIMESTAMP", query.Lit(tc.val)), nil, nil)
		if err != nil {
			t.Fatalf("%s: CompileExpr: %v", tc.name, err)
		}
		arena.Reset()
		if got, err := ce.Eval(nil, meta, arena, query.NullSemanticsSQL); err == nil {
			t.Fatalf("%s: expected out-of-range error, got (%v, %q)", tc.name, got.Kind, got.AsStringUnsafe())
		}
	}
}

func TestPGWave3_CodexRound30Regressions(t *testing.T) {
	// Codex P2 #4825565190: clamp floating-point width_bucket ratio before int64 conversion
	// so large count (e.g. math.MaxInt64) does not overflow int64 to MinInt64 and clamp to 1.
	arena := query.NewByteArena(0)
	meta := query.RowMeta{}

	cases := []struct {
		name     string
		op, b1   float64
		b2       float64
		count    int64
		wantBuck int64
	}{
		{"asc_max_int64_near_upper", 1.0, -1e20, 2.0, math.MaxInt64, math.MaxInt64},
		{"desc_max_int64_near_lower", -1.0, 1e20, -2.0, math.MaxInt64, math.MaxInt64},
		{"asc_max_int64_midpoint", 0.0, -1e20, 1e20, math.MaxInt64, (math.MaxInt64 / 2) + 1},
		{"desc_max_int64_midpoint", 0.0, 1e20, -1e20, math.MaxInt64, (math.MaxInt64 / 2) + 1},
		{"asc_max_int64_near_lower", -1e20 + 1.0, -1e20, 2.0, math.MaxInt64, 1},
		{"desc_max_int64_near_upper", 1e20 - 1.0, 1e20, -2.0, math.MaxInt64, 1},
	}
	for _, tc := range cases {
		ce, err := query.CompileExpr(
			query.Call("WIDTH_BUCKET",
				query.Lit(query.Float64Value(tc.op)),
				query.Lit(query.Float64Value(tc.b1)),
				query.Lit(query.Float64Value(tc.b2)),
				query.Lit(query.Int64Value(tc.count)),
			),
			nil,
			nil,
		)
		if err != nil {
			t.Fatalf("%s: CompileExpr: %v", tc.name, err)
		}
		arena.Reset()
		got, err := ce.Eval(nil, meta, arena, query.NullSemanticsSQL)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if got.Kind != query.KindInt64 || got.I64 != tc.wantBuck {
			t.Fatalf("%s = (%v, %d), want %d", tc.name, got.Kind, got.I64, tc.wantBuck)
		}
	}
}

func TestPGWave3_CodexRound31Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4825712682: full PostgreSQL short-year adjustment for YYY in to_date and to_timestamp.
	yyyCases := []struct {
		query string
		want  string
	}{
		{`SELECT to_date('069-02-03', 'YYY-MM-DD')`, "2069-02-03"},
		{`SELECT to_date('070-02-03', 'YYY-MM-DD')`, "1970-02-03"},
		{`SELECT to_date('095-02-03', 'YYY-MM-DD')`, "1995-02-03"},
		{`SELECT to_date('100-02-03', 'YYY-MM-DD')`, "2100-02-03"},
		{`SELECT to_date('200-02-03', 'YYY-MM-DD')`, "2200-02-03"},
		{`SELECT to_date('519-02-03', 'YYY-MM-DD')`, "2519-02-03"},
		{`SELECT to_date('520-02-03', 'YYY-MM-DD')`, "1520-02-03"},
		{`SELECT to_date('700-02-03', 'YYY-MM-DD')`, "1700-02-03"},
		{`SELECT to_timestamp('095-02-03 04:05:06', 'YYY-MM-DD HH24:MI:SS')`, "1995-02-03 04:05:06"},
		{`SELECT to_timestamp('200-02-03 04:05:06', 'YYY-MM-DD HH24:MI:SS')`, "2200-02-03 04:05:06"},
		{`SELECT to_timestamp('700-02-03 04:05:06', 'YYY-MM-DD HH24:MI:SS')`, "1700-02-03 04:05:06"},
	}
	for _, tc := range yyyCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}

	// 2. Codex P2 #4825712700: consume >4 digits for YYYY when followed by a non-digit separator
	// or end of template, while keeping 4-digit boundary for adjacent numeric fields (YYYYMMDD).
	yyyyCases := []struct {
		query string
		want  string
	}{
		{`SELECT to_date('12345-02-03', 'YYYY-MM-DD')`, "12345-02-03"},
		{`SELECT to_date('20240203', 'YYYYMMDD')`, "2024-02-03"},
		{`SELECT to_timestamp('12345-02-03 04:05:06', 'YYYY-MM-DD HH24:MI:SS')`, "12345-02-03 04:05:06"},
		{`SELECT to_timestamp('20240203040506', 'YYYYMMDDHH24MISS')`, "2024-02-03 04:05:06"},
	}
	for _, tc := range yyyyCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}

	// Out-of-range years must fail closed.
	for _, bad := range []string{
		`SELECT to_timestamp('300000-01-01', 'YYYY-MM-DD')`,
		`SELECT to_date('6000000-01-01', 'YYYY-MM-DD')`,
	} {
		var out any
		if err := db.QueryRow(bad).Scan(&out); err == nil {
			t.Fatalf("%s: expected out-of-range error, got %v", bad, out)
		}
	}
}

func TestPGWave3_CodexRound32Regressions(t *testing.T) {
	// Codex P2 #4825881210: charge actual bytes scanned by RE2 instead of untouched suffixes.
	arena := query.NewByteArena(32 << 20)
	meta := query.RowMeta{}

	// 1. Linear global match: repeat('a', 12000) with 'a', 'g' must succeed with 12,000 matches.
	ceLin, err := query.CompileExpr(
		query.Call("REGEXP_MATCHES",
			query.Lit(query.StringValue(strings.Repeat("a", 12000))),
			query.Lit(query.StringValue("a")),
			query.Lit(query.StringValue("g")),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr linear regexp_matches: %v", err)
	}
	gotLin, err := ceLin.Eval(nil, meta, arena, query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("linear regexp_matches(repeat('a', 12000), 'a', 'g') unexpected error: %v", err)
	}
	if gotLin.Kind != query.KindArray || len(gotLin.Elems) != 12000 {
		t.Fatalf("linear regexp_matches = (%v, len=%d), want KindArray len=12000", gotLin.Kind, len(gotLin.Elems))
	}

	// 2. Pathological suffix-scanning global match: 'a.*z|a' over 20,000 'a's scans O(N^2) bytes
	// and must still trip the 64 MiB scan work budget.
	arena.Reset()
	cePath, err := query.CompileExpr(
		query.Call("REGEXP_MATCHES",
			query.Lit(query.StringValue(strings.Repeat("a", 20000))),
			query.Lit(query.StringValue("a.*z|a")),
			query.Lit(query.StringValue("g")),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr pathological regexp_matches: %v", err)
	}
	if _, err := cePath.Eval(nil, meta, arena, query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("pathological regexp_matches: expected ErrMemoryLimitExceeded, got %v", err)
	}

	// 3. Anchor preservation (^ and \y) across global matches with FindReaderSubmatchIndex.
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	var anchorOut string
	if err := db.QueryRow(`SELECT regexp_matches('foo bar foo', '\yfoo\y', 'g')`).Scan(&anchorOut); err != nil {
		t.Fatalf("word-boundary global regexp_matches err: %v", err)
	}
	if anchorOut != `[["foo"],["foo"]]` {
		t.Fatalf("word-boundary global regexp_matches = %q, want %q", anchorOut, `[["foo"],["foo"]]`)
	}
	var startAnchorOut string
	if err := db.QueryRow(`SELECT regexp_matches('aaa', '^a', 'g')`).Scan(&startAnchorOut); err != nil {
		t.Fatalf("start-anchor global regexp_matches err: %v", err)
	}
	if startAnchorOut != `[["a"]]` {
		t.Fatalf("start-anchor global regexp_matches = %q, want %q", startAnchorOut, `[["a"]]`)
	}
}

func TestPGWave3_CodexRound33Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4826017906: enforce PostgreSQL's ±15:59:59 numeric timezone offset limits.
	tzCases := []struct {
		input string
		typ   string
		want  bool
	}{
		{"2024-01-01 00:00:00+15:59:59", "timestamptz", true},
		{"2024-01-01 00:00:00-15:59:59", "timestamptz", true},
		{"2024-01-01 00:00:00+15:59", "timestamptz", true},
		{"2024-01-01 00:00:00-15:59", "timestamp", true},
		{"2024-01-01 00:00:00+16:00:00", "timestamptz", false},
		{"2024-01-01 00:00:00-16:00:00", "timestamptz", false},
		{"2024-01-01 00:00:00+16:00", "timestamptz", false},
		{"2024-01-01 00:00:00+24:00", "timestamptz", false},
		{"2024-01-01 00:00:00-24:00", "timestamp", false},
		{"2024-01-01 00:00:00+16", "timestamptz", false},
	}
	for _, tc := range tzCases {
		var got bool
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, $2)`, tc.input, tc.typ).Scan(&got); err != nil {
			t.Fatalf("pg_input_is_valid(%q, %q) err: %v", tc.input, tc.typ, err)
		}
		if got != tc.want {
			t.Fatalf("pg_input_is_valid(%q, %q) = %v, want %v", tc.input, tc.typ, got, tc.want)
		}
	}

	// 2. Codex P2 #4826017920: accept PostgreSQL's special date/timestamp keywords
	// (and reject 'allballs', which is time-only).
	specials := []string{"epoch", "EPOCH", "infinity", "-infinity", "+infinity", "now", "today", "tomorrow", "yesterday", "  Today  "}
	for _, s := range specials {
		for _, typ := range []string{"date", "timestamp", "timestamptz"} {
			var got bool
			if err := db.QueryRow(`SELECT pg_input_is_valid($1, $2)`, s, typ).Scan(&got); err != nil {
				t.Fatalf("pg_input_is_valid(%q, %q) err: %v", s, typ, err)
			}
			if !got {
				t.Fatalf("pg_input_is_valid(%q, %q) = false, want true", s, typ)
			}
		}
	}
	for _, typ := range []string{"date", "timestamp", "timestamptz"} {
		var got bool
		if err := db.QueryRow(`SELECT pg_input_is_valid('allballs', $1)`, typ).Scan(&got); err != nil {
			t.Fatalf("pg_input_is_valid('allballs', %q) err: %v", typ, err)
		}
		if got {
			t.Fatalf("pg_input_is_valid('allballs', %q) = true, want false", typ)
		}
	}
}

func TestPGWave3_CodexRound34Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4826168195: accept PostgreSQL's alternative UUID hyphen placements
	// (after any group of 4 hex digits) while rejecting malformed hyphens.
	uuidCases := []struct {
		input string
		want  bool
	}{
		{"a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11", true},
		{"{a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11}", true},
		{"a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11", true},
		{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", true},
		{"a0eebc999c0b4ef8bb6d6bb9bd380a11", true},
		{"a0ee--bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11", false},
		{"a0e-ebc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11", false},
		{"-a0eebc999c0b4ef8bb6d6bb9bd380a11", false},
		{"a0eebc999c0b4ef8bb6d6bb9bd380a11-", false},
	}
	for _, tc := range uuidCases {
		var got bool
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, 'uuid')`, tc.input).Scan(&got); err != nil {
			t.Fatalf("pg_input_is_valid(%q, 'uuid') err: %v", tc.input, err)
		}
		if got != tc.want {
			t.Fatalf("pg_input_is_valid(%q, 'uuid') = %v, want %v", tc.input, got, tc.want)
		}
	}

	// 2. Codex P2 #4826168215: skip whitespace before/after quoted JSONB path elements.
	jsonCases := []struct {
		query string
		want  string
	}{
		{`SELECT jsonb_set('{"a":1}', '{"a" }', '2')`, `{"a":2}`},
		{`SELECT jsonb_set('{"a":{"b":1}}', '{ "a" , "b" }', '3')`, `{"a":{"b":3}}`},
		{`SELECT jsonb_insert('{"a":[1,2]}', '{ "a" , "1" }', '9')`, `{"a":[1,9,2]}`},
	}
	for _, tc := range jsonCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}
	var badOut any
	if err := db.QueryRow(`SELECT jsonb_set('{"a":1}', '{"a", }', '2')`).Scan(&badOut); err == nil {
		t.Fatalf("expected error for trailing comma in quoted path array, got %v", badOut)
	}
}

func TestPGWave3_CodexRound35Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4826372500: whitespace-only JSONB path '{ }' is an empty path (leaves doc unchanged),
	// whereas explicitly quoted '{""}' targets the empty-string key "".
	var got string
	if err := db.QueryRow(`SELECT jsonb_set('{"a":1}', '{ }', '2')`).Scan(&got); err != nil {
		t.Fatalf("jsonb_set whitespace-only path err: %v", err)
	}
	if got != `{"a":1}` {
		t.Fatalf("jsonb_set('{ }') = %q, want %q", got, `{"a":1}`)
	}
	if err := db.QueryRow(`SELECT jsonb_set('{"a":1}', '{""}', '2')`).Scan(&got); err != nil {
		t.Fatalf("jsonb_set quoted empty-key path err: %v", err)
	}
	if got != `{"a":1,"":2}` {
		t.Fatalf("jsonb_set('{\"\"}') = %q, want %q", got, `{"a":1,"":2}`)
	}
	if err := db.QueryRow(`SELECT jsonb_insert('{"a":1}', '{   }', '2')`).Scan(&got); err != nil {
		t.Fatalf("jsonb_insert whitespace-only path err: %v", err)
	}
	if got != `{"a":1}` {
		t.Fatalf("jsonb_insert('{   }') = %q, want %q", got, `{"a":1}`)
	}

	// 2. Codex P2 #4826372507: validate primary & joined TableFunc in aggregate EXISTS shortcut.
	rows, err := db.Query(`SELECT a.x FROM generate_series(1, 3) a(x) WHERE EXISTS (SELECT count(*) FROM generate_series(1, 3) b(y) CROSS JOIN generate_series(1, 1) c(z) WHERE b.y = a.x) ORDER BY a.x`)
	if err != nil {
		t.Fatalf("correlated aggregate EXISTS with joined generate_series err: %v", err)
	}
	var xs []int64
	for rows.Next() {
		var x int64
		if err := rows.Scan(&x); err != nil {
			_ = rows.Close()
			t.Fatalf("scan x: %v", err)
		}
		xs = append(xs, x)
	}
	_ = rows.Close()
	if len(xs) != 3 || xs[0] != 1 || xs[1] != 2 || xs[2] != 3 {
		t.Fatalf("correlated aggregate EXISTS rows = %v, want [1 2 3]", xs)
	}

	// Invalid zero-step generate_series in primary FROM or JOIN inside aggregate EXISTS must error.
	for _, bad := range []string{
		`SELECT a.x FROM generate_series(1, 3) a(x) WHERE EXISTS (SELECT count(*) FROM generate_series(1, 3, 0) b(y) WHERE b.y = a.x)`,
		`SELECT a.x FROM generate_series(1, 3) a(x) WHERE EXISTS (SELECT count(*) FROM generate_series(1, 3) b(y) CROSS JOIN generate_series(1, 3, 0) c(z) WHERE b.y = a.x)`,
	} {
		if r, err := db.Query(bad); err == nil {
			_ = r.Close()
			t.Fatalf("%s: expected error for zero-step generate_series", bad)
		}
	}
}

func TestPGWave3_CodexRound36Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4826491513: suppress insignificant integer zero when integer mask has no '0' slot
	// and a decimal point is present, while keeping '0' for integer-only masks and mandatory '0' masks.
	toCharCases := []struct {
		query string
		want  string
	}{
		{`SELECT to_char(-0.1, 'FM9.99')`, "-.1"},
		{`SELECT to_char(-0.1, '99.99')`, "  -.10"},
		{`SELECT to_char(0.1, 'FM9.99')`, ".1"},
		{`SELECT to_char(0.1, '99.99')`, "   .10"},
		{`SELECT to_char(-0.1, 'FM0.99')`, "-0.1"},
		{`SELECT to_char(0, '99')`, "  0"},
		{`SELECT to_char(0, 'FM99')`, "0"},
		{`SELECT to_char(0, 'FM9.00')`, ".00"},
	}
	for _, tc := range toCharCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}

	// 2. Codex P2 #4826491520: reject year 0000 in pg_input_is_valid for date/timestamp/timestamptz.
	for _, tc := range []struct {
		input string
		typ   string
		want  bool
	}{
		{"0000-02-03", "date", false},
		{"0000-02-03 12:00:00", "timestamp", false},
		{"0000-02-03 12:00:00+00:00", "timestamptz", false},
		{"0001-02-03", "date", true},
		{"0001-02-03 12:00:00", "timestamp", true},
	} {
		var got bool
		if err := db.QueryRow(`SELECT pg_input_is_valid($1, $2)`, tc.input, tc.typ).Scan(&got); err != nil {
			t.Fatalf("pg_input_is_valid(%q, %q) err: %v", tc.input, tc.typ, err)
		}
		if got != tc.want {
			t.Fatalf("pg_input_is_valid(%q, %q) = %v, want %v", tc.input, tc.typ, got, tc.want)
		}
	}
}

func TestPGWave3_CodexRound37Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4826666567: ISO week-date tokens (IYYY, IW, ID) in to_date and 2-arg to_timestamp,
	// plus explicit rejection of unsupported date/time template patterns.
	isoCases := []struct {
		query string
		want  string
	}{
		{`SELECT to_date('2006-42-4', 'IYYY-IW-ID')`, "2006-10-19"},
		{`SELECT to_date('2020-01-1', 'IYYY-IW-ID')`, "2019-12-30"},
		{`SELECT to_date('2020-53-7', 'IYYY-IW-ID')`, "2021-01-03"},
		{`SELECT to_timestamp('2006-42-4 09:30:00', 'IYYY-IW-ID HH24:MI:SS')`, "2006-10-19 09:30:00"},
	}
	for _, tc := range isoCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}
	for _, bad := range []string{
		`SELECT to_date('2006-53-1', 'IYYY-IW-ID')`,
		`SELECT to_date('2006-42-8', 'IYYY-IW-ID')`,
		`SELECT to_date('06-42-4', 'IY-IW-ID')`,
		`SELECT to_date('2006-42-4', 'YYYY-IW-ID')`,
		`SELECT to_date('2006-01', 'YYYY-Q')`,
	} {
		var out any
		if err := db.QueryRow(bad).Scan(&out); err == nil {
			t.Fatalf("%s: expected error, got %v", bad, out)
		}
	}

	// 2. Codex P2 #4826666596: V scaling in to_number + explicit errors on unsupported numeric tokens.
	numCases := []struct {
		query string
		want  float64
	}{
		{`SELECT to_number('1234', '99V99')`, 12.34},
		{`SELECT to_number('-1234', 'S99V99')`, -12.34},
		{`SELECT to_number('5', '99V99')`, 0.05},
		{`SELECT to_number('12', '99V99')`, 0.12},
	}
	for _, tc := range numCases {
		var got float64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if !(math.Abs(got-tc.want) <= 1e-9) {
			t.Fatalf("%s = %v, want %v", tc.query, got, tc.want)
		}
	}
	for _, bad := range []string{
		`SELECT to_number('12.34', '99V9.9')`,
		`SELECT to_number('1234', '9V9V9')`,
		`SELECT to_number('1.2E3', '9.9EEEE')`,
		`SELECT to_number('XIV', 'RN')`,
		`SELECT to_char(12.34, '99V99')`,
	} {
		var out any
		if err := db.QueryRow(bad).Scan(&out); err == nil {
			t.Fatalf("%s: expected error, got %v", bad, out)
		}
	}
}

func TestPGWave3_CodexRound38Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Codex P2 #4826818563: ISO week-date tokens in to_char(timestamp, fmt),
	// quoted literal preservation, and explicit errors on unsupported tokens.
	cases := []struct {
		query string
		want  string
	}{
		{`SELECT to_char('2006-10-19 00:00:00', 'IYYY-IW-ID')`, "2006-42-4"},
		{`SELECT to_char('2005-01-01 00:00:00', 'IYYY-IW-ID')`, "2004-53-6"},
		{`SELECT to_char('2019-12-30 00:00:00', 'IYYY-IW-ID')`, "2020-01-1"},
		{`SELECT to_char('2006-10-19 00:00:00', 'IYY-IY-I')`, "006-06-6"},
		{`SELECT to_char('2006-10-19 00:00:00', '"IYYY" YYYY')`, "IYYY 2006"},
	}
	for _, tc := range cases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}
	for _, bad := range []string{
		`SELECT to_char('2006-10-19 00:00:00', 'IYYY-IDDD')`,
		`SELECT to_char('2006-10-19 00:00:00', 'YYYY-Q')`,
		`SELECT to_char('2006-10-19 00:00:00', 'SSSS')`,
		`SELECT to_char('2006-10-19 00:00:00', 'YYYY BC')`,
	} {
		var out any
		if err := db.QueryRow(bad).Scan(&out); err == nil {
			t.Fatalf("%s: expected error for unsupported format token, got %v", bad, out)
		}
	}
}

func TestPGWave3_CodexRound39Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4827003365: recognize PL and SG before single-character tokens in to_char.
	numCases := []struct {
		query string
		want  string
	}{
		{`SELECT to_char(12, 'FM999PL')`, "12+"},
		{`SELECT to_char(-12, 'FM999PL')`, "-12"},
		{`SELECT to_char(-12, '999PL')`, " -12 "},
		{`SELECT to_char(12, '999PL')`, " 12+"},
		{`SELECT to_char(-12, 'FM999SG')`, "12-"},
		{`SELECT to_char(12, 'FM999SG')`, "12+"},
		{`SELECT to_char(12, 'SG999')`, "+ 12"},
	}
	for _, tc := range numCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}

	// 2. Codex P2 #4827003380: template spaces match non-whitespace separators outside FX mode.
	dtCases := []struct {
		query string
		want  string
	}{
		{`SELECT to_timestamp('2000/JUN', 'YYYY MON')`, "2000-06-01 00:00:00"},
		{`SELECT to_date('2000/JUN', 'YYYY MON')`, "2000-06-01"},
		{`SELECT to_timestamp('2000   JUN', 'YYYY MON')`, "2000-06-01 00:00:00"},
		{`SELECT to_date('2024-03-05', 'YYYY MM DD')`, "2024-03-05"},
	}
	for _, tc := range dtCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}
}

func TestPGWave3_CodexRound40Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex P2 #4827308858: FF1-FF6 fractional seconds in to_char and to_timestamp.
	ffCases := []struct {
		query string
		want  string
	}{
		{`SELECT to_char('2024-01-02 03:04:05.123456', 'HH24:MI:SS.FF3')`, "03:04:05.123"},
		{`SELECT to_char('2024-01-02 03:04:05.123456', 'HH24:MI:SS.FF6')`, "03:04:05.123456"},
		{`SELECT to_char('2024-01-02 03:04:05.123456', 'HH24:MI:SS."FF3"')`, "03:04:05.FF3"},
		{`SELECT to_timestamp('2024-01-02 03:04:05.123', 'YYYY-MM-DD HH24:MI:SS.FF3')`, "2024-01-02 03:04:05.123"},
	}
	for _, tc := range ffCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: err: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
		}
	}

	// 2. CodeRabbit #4827211510: reject timezone offset seconds >= 60.
	var valid bool
	if err := db.QueryRow(`SELECT pg_input_is_valid('2024-01-01T00:00:00+01:00:60', 'timestamptz')`).Scan(&valid); err != nil || valid {
		t.Fatalf("pg_input_is_valid(+01:00:60) = (%v, %v), want (false, nil)", valid, err)
	}
	if err := db.QueryRow(`SELECT pg_input_is_valid('2024-01-01T00:00:00+01:00:59', 'timestamptz')`).Scan(&valid); err != nil || !valid {
		t.Fatalf("pg_input_is_valid(+01:00:59) = (%v, %v), want (true, nil)", valid, err)
	}

	// 3. CodeRabbit #4827211527: exact width_bucket precision for count > 2^53.
	var wb int64
	if err := db.QueryRow(`SELECT width_bucket(0.5, 0.0, 1.0, 9007199254740995)`).Scan(&wb); err != nil || wb != 4503599627370498 {
		t.Fatalf("width_bucket(0.5, 0, 1, 9007199254740995) = (%d, %v), want (4503599627370498, nil)", wb, err)
	}

	// 4. CodeRabbit #4827211552: to_char(0, 'FM9.99') -> '0.' while to_char(-0.1, 'FM9.99') -> '-.1'.
	var zeroFmt string
	if err := db.QueryRow(`SELECT to_char(0, 'FM9.99')`).Scan(&zeroFmt); err != nil || zeroFmt != "0." {
		t.Fatalf("to_char(0, 'FM9.99') = (%q, %v), want ('0.', nil)", zeroFmt, err)
	}

	// 5. CodeRabbit #4827211569: reject mixed ISO/Gregorian MM/DD with IYYY.
	var badAny any
	if err := db.QueryRow(`SELECT to_date('2024-12-31', 'IYYY-MM-DD')`).Scan(&badAny); err == nil {
		t.Fatalf("expected error for mixed IYYY-MM-DD, got %v", badAny)
	}

	// 6. CodeRabbit #4827211596 & #4827211615: exact integer preservation after V scaling + no int64 wrap on +1.
	var exactV int64
	if err := db.QueryRow(`SELECT to_number('900719925474099300', '9999999999999999V99')`).Scan(&exactV); err != nil || exactV != 9007199254740993 {
		t.Fatalf("to_number V-scaled exact int64 = (%d, %v), want (9007199254740993, nil)", exactV, err)
	}
	var overSum uint64
	if err := db.QueryRow(`SELECT to_number('9223372036854775807', '9999999999999999999') + 1`).Scan(&overSum); err != nil || overSum != 9223372036854775808 {
		t.Fatalf("MaxInt64 + 1 = (%d, %v), want (9223372036854775808, nil)", overSum, err)
	}
	if err := db.QueryRow(`SELECT -9223372036854775807 - 2`).Scan(&badAny); err == nil {
		t.Fatalf("expected overflow error for MinInt64 - 1, got %v", badAny)
	}

	// 7. CodeRabbit #4827211635: reject empty unquoted path element after comma.
	if err := db.QueryRow(`SELECT jsonb_set('{"a":{"":1}}', '{a, }', '2')`).Scan(&badAny); err == nil {
		t.Fatalf("expected error for '{a, }', got %v", badAny)
	}

	// 8. CodeRabbit #4827211703: deterministic ordered CTE column discovery for positional alias d(a).
	for iter := 0; iter < 10; iter++ {
		var x int64
		if err := db.QueryRow(`SELECT x FROM generate_series(20, 20) o(x) WHERE EXISTS (WITH c AS (SELECT 10 AS x, 20 AS z) SELECT 1 FROM (SELECT * FROM c) d(a) WHERE x = z)`).Scan(&x); err != nil || x != 20 {
			t.Fatalf("iter %d: ordered CTE alias correlation = (%d, %v), want (20, nil)", iter, x, err)
		}
	}
}

func TestPGWave3_CodexRound41Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex #4827632754: reject timezone offset minutes >= 60 in ±HH:MM form.
	var valid bool
	if err := db.QueryRow(`SELECT pg_input_is_valid('2024-01-01T00:00:00+01:60', 'timestamptz')`).Scan(&valid); err != nil || valid {
		t.Fatalf("pg_input_is_valid(+01:60) = (%v, %v), want (false, nil)", valid, err)
	}
	if err := db.QueryRow(`SELECT pg_input_is_valid('2024-01-01T00:00:00+01:59', 'timestamptz')`).Scan(&valid); err != nil || !valid {
		t.Fatalf("pg_input_is_valid(+01:59) = (%v, %v), want (true, nil)", valid, err)
	}

	// 2. Codex #4827632765: week-of-month pattern W in to_char and to_date.
	var s string
	if err := db.QueryRow(`SELECT to_char(to_timestamp('2024-01-08 00:00:00', 'YYYY-MM-DD HH24:MI:SS'), 'W')`).Scan(&s); err != nil || s != "2" {
		t.Fatalf("to_char(2024-01-08, 'W') = (%q, %v), want ('2', nil)", s, err)
	}
	if err := db.QueryRow(`SELECT to_date('2024-01-2', 'YYYY-MM-W')`).Scan(&s); err != nil || s != "2024-01-08" {
		t.Fatalf("to_date('2024-01-2', 'YYYY-MM-W') = (%q, %v), want ('2024-01-08', nil)", s, err)
	}

	// 3. CodeRabbit #4827639190: reject multiple type modifiers on varchar/char.
	var badAny any
	if err := db.QueryRow(`SELECT pg_input_is_valid('a', 'varchar(1,2)')`).Scan(&badAny); err == nil {
		t.Fatalf("expected error for varchar(1,2), got %v", badAny)
	}
	if err := db.QueryRow(`SELECT pg_input_is_valid('a', 'char(1,2)')`).Scan(&badAny); err == nil {
		t.Fatalf("expected error for char(1,2), got %v", badAny)
	}

	// 4. CodeRabbit #4827639238: format('%*s', ...) rejects floats and accepts integer strings.
	if err := db.QueryRow(`SELECT format('%*s', 4.5, 'a')`).Scan(&badAny); err == nil {
		t.Fatalf("expected error for format('%%*s', 4.5, 'a'), got %v", badAny)
	}
	if err := db.QueryRow(`SELECT format('%*s', '4', 'a')`).Scan(&s); err != nil || s != "   a" {
		t.Fatalf("format('%%*s', '4', 'a') = (%q, %v), want ('   a', nil)", s, err)
	}

	// 5. CodeRabbit #4827639249: to_char supports extended >4-digit years produced by to_timestamp.
	if err := db.QueryRow(`SELECT to_char(to_timestamp(9224318015999), 'YYYY-MM-DD')`).Scan(&s); err != nil || s != "294276-12-31" {
		t.Fatalf("to_char(to_timestamp(9224318015999), 'YYYY-MM-DD') = (%q, %v), want ('294276-12-31', nil)", s, err)
	}

	// 6. CodeRabbit #4827639281: exact {N} quantifier inherits atom greediness, while {N,N} stays greedy.
	if err := db.QueryRow(`SELECT regexp_matches('aabbb', 'a{2}b+?')`).Scan(&s); err != nil || s != `["aab"]` {
		t.Fatalf("regexp_matches('aabbb', 'a{2}b+?') = (%q, %v), want ('[\"aab\"]', nil)", s, err)
	}
	if err := db.QueryRow(`SELECT regexp_matches('aabbb', 'a{2,2}b+?')`).Scan(&s); err != nil || s != `["aabbb"]` {
		t.Fatalf("regexp_matches('aabbb', 'a{2,2}b+?') = (%q, %v), want ('[\"aabbb\"]', nil)", s, err)
	}

	// 7. CodeRabbit #4827639290: fail closed on over-budget POSIX submatch refinement.
	if err := db.QueryRow(`SELECT regexp_matches('ab' || repeat('x', 520), '(a|ab)(b?)x{255}x{255}x{10}')`).Scan(&badAny); err == nil {
		t.Fatalf("expected error for over-budget POSIX refinement, got %v", badAny)
	}

	// 8. CodeRabbit #4827639303: regexp_matches accounts for scratch + per-match overhead in arena budget.
	ceRegex, err := query.CompileExpr(
		query.Call("REGEXP_MATCHES",
			query.Lit(query.StringValue(strings.Repeat("x", 900))),
			query.Lit(query.StringValue("x+")),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr regexp_matches err: %v", err)
	}
	if _, err := ceRegex.Eval(nil, query.RowMeta{}, query.NewByteArena(1024), query.NullSemanticsSQL); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded for 900B match + overhead under 1KB ByteArena, got %v", err)
	}

	// 9. CodeRabbit #4827639313: native JSONB objects/arrays reject NUL bytes and invalid UTF-8.
	ceNul, err := query.CompileExpr(
		query.Call("JSONB_SET",
			query.Lit(query.ObjectValue([]query.Value{query.StringValue("k\x00"), query.Int64Value(1)})),
			query.Lit(query.StringValue("{a}")),
			query.Lit(query.Int64Value(2)),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr jsonb NUL key err: %v", err)
	}
	if _, err := ceNul.Eval(nil, query.RowMeta{}, query.NewByteArena(64*1024), query.NullSemanticsSQL); err == nil {
		t.Fatalf("expected error for NUL byte in native JSONB object key")
	}
	ceUTF8, err := query.CompileExpr(
		query.Call("JSONB_SET",
			query.Lit(query.ArrayValue([]query.Value{query.StringValue("\xff")})),
			query.Lit(query.StringValue("{0}")),
			query.Lit(query.Int64Value(2)),
		),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr jsonb invalid UTF-8 err: %v", err)
	}
	if _, err := ceUTF8.Eval(nil, query.RowMeta{}, query.NewByteArena(64*1024), query.NullSemanticsSQL); err == nil {
		t.Fatalf("expected error for invalid UTF-8 in native JSONB string value")
	}

	// 10. CodeRabbit #4827639343: unquoted PG array elements trim trailing newline/tab/CR.
	if err := db.QueryRow("SELECT jsonb_set('{\"a\":1}', '{a\n}', '2')").Scan(&s); err != nil || s != `{"a":2}` {
		t.Fatalf("jsonb_set with trailing newline in path = (%q, %v), want ('{\"a\":2}', nil)", s, err)
	}

	// 11. CodeRabbit #4827639382: reject non-literal column reference inside ARRAY[...] subscript in generate_series.
	if err := db.QueryRow(`SELECT * FROM generate_series(1, (ARRAY[missing_col])[1])`).Scan(&badAny); err == nil {
		t.Fatalf("expected error for non-literal ARRAY[missing_col][1] in generate_series, got %v", badAny)
	}

	// 12. CodeRabbit #4827639408: explicit _id column in row table does not duplicate _id in positional alias.
	if _, err := db.Exec(`CREATE TABLE r41_explicit_id (_id TEXT, a INT)`); err != nil {
		t.Fatalf("CREATE TABLE r41_explicit_id err: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r41_explicit_id (_id, a) VALUES ('k1', 10)`); err != nil {
		t.Fatalf("INSERT r41_explicit_id err: %v", err)
	}
	var gotA int64
	if err := db.QueryRow(`SELECT a FROM generate_series(20, 20) o(a) WHERE EXISTS (SELECT 1 FROM (SELECT * FROM r41_explicit_id) d(k, b) WHERE a = 20)`).Scan(&gotA); err != nil || gotA != 20 {
		t.Fatalf("explicit _id table alias correlation = (%d, %v), want (20, nil)", gotA, err)
	}
}

func TestPGWave3_CodexRound42Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Codex #4827997772: ordinal suffixes TH / th in to_char and to_date/to_timestamp.
	ordinalCases := []struct {
		ts   string
		fmt  string
		want string
	}{
		{"2024-01-01 00:00:00", "DDTH", "01ST"},
		{"2024-01-02 00:00:00", "DDTH", "02ND"},
		{"2024-01-03 00:00:00", "DDTH", "03RD"},
		{"2024-01-04 00:00:00", "DDTH", "04TH"},
		{"2024-01-11 00:00:00", "DDTH", "11TH"},
		{"2024-01-12 00:00:00", "DDTH", "12TH"},
		{"2024-01-13 00:00:00", "DDTH", "13TH"},
		{"2024-01-21 00:00:00", "DDTH", "21ST"},
		{"2024-01-22 00:00:00", "DDTH", "22ND"},
		{"2024-01-23 00:00:00", "DDTH", "23RD"},
		{"2024-01-01 00:00:00", "FMDDth Mon YYYY", "1st Jan 2024"},
		{"2024-01-02 00:00:00", "FMDDth Mon YYYY", "2nd Jan 2024"},
		{"2024-01-03 00:00:00", "FMDDth Mon YYYY", "3rd Jan 2024"},
		{"2024-01-11 00:00:00", "FMDDth Mon YYYY", "11th Jan 2024"},
		{"2024-01-02 00:00:00", `DD"TH"`, "02TH"},
		{"2024-01-02 00:00:00", `DD"th"`, "02th"},
		{"2024-01-02 00:00:00", "THE DDth", "THE 02nd"},
		{"2024-01-02 00:00:00", "DD TH", "02 TH"},
	}
	for _, tc := range ordinalCases {
		var got string
		if err := db.QueryRow(`SELECT to_char(to_timestamp($1, 'YYYY-MM-DD HH24:MI:SS'), $2)`, tc.ts, tc.fmt).Scan(&got); err != nil || got != tc.want {
			t.Fatalf("to_char(%q, %q) = (%q, %v), want (%q, nil)", tc.ts, tc.fmt, got, err, tc.want)
		}
	}

	// to_date / to_timestamp with TH / th ordinal suffixes.
	var parsed string
	if err := db.QueryRow(`SELECT to_date('2nd Jan 2024', 'DDth Mon YYYY')`).Scan(&parsed); err != nil || parsed != "2024-01-02" {
		t.Fatalf("to_date('2nd Jan 2024', 'DDth Mon YYYY') = (%q, %v), want ('2024-01-02', nil)", parsed, err)
	}
	if err := db.QueryRow(`SELECT to_timestamp('2024-01-02ND 12:30:00', 'YYYY-MM-DDTH HH24:MI:SS')`).Scan(&parsed); err != nil || parsed != "2024-01-02 12:30:00" {
		t.Fatalf("to_timestamp with DDTH = (%q, %v), want ('2024-01-02 12:30:00', nil)", parsed, err)
	}
	if err := db.QueryRow(`SELECT to_timestamp('2024-01-02 12:30:00', 'YYYY-MM-DDTH HH24:MI:SS')`).Scan(&parsed); err != nil || parsed != "2024-01-02 12:30:00" {
		t.Fatalf("to_timestamp with optional DDTH = (%q, %v), want ('2024-01-02 12:30:00', nil)", parsed, err)
	}
	var badAny any
	if err := db.QueryRow(`SELECT to_date('2024-01-02', 'FXYYYY-MM-DDTH')`).Scan(&badAny); err == nil {
		t.Fatalf("expected error for missing ordinal suffix under FX, got %v", badAny)
	}
}

func TestPGWave3_CodexRound43Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Codex #4828172374: numeric and standard escapes in E'...' string literals.
	validCases := []struct {
		sql  string
		want string
	}{
		{`SELECT E'\x41'`, "A"},
		{`SELECT E'\x41B'`, "AB"},
		{`SELECT E'\x9'`, "\t"},
		{`SELECT E'\xC3\xA9'`, "é"},
		{`SELECT E'\101'`, "A"},
		{`SELECT E'\101B'`, "AB"},
		{`SELECT E'\11'`, "\t"},
		{`SELECT E'\u0041'`, "A"},
		{`SELECT E'\u00e9'`, "é"},
		{`SELECT E'\uD83D\uDE00'`, "😀"},
		{`SELECT E'\U00000041'`, "A"},
		{`SELECT E'\U0001F600'`, "😀"},
		{`SELECT E'\b\f\n\r\t\\'''`, "\b\f\n\r\t\\'"},
		{`SELECT text E'\x41'`, "A"},
	}
	for _, tc := range validCases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil || got != tc.want {
			t.Fatalf("%s = (%q, %v), want (%q, nil)", tc.sql, got, err, tc.want)
		}
	}

	invalidCases := []string{
		`SELECT E'\x'`,
		`SELECT E'\xZ'`,
		`SELECT E'\x00'`,
		`SELECT E'\x0'`,
		`SELECT E'\xFF'`,
		`SELECT E'\0'`,
		`SELECT E'\000'`,
		`SELECT E'\400'`,
		`SELECT E'\u12'`,
		`SELECT E'\u0000'`,
		`SELECT E'\uD83D'`,
		`SELECT E'\uDE00'`,
		`SELECT E'\U00110000'`,
		`SELECT E'\U00000000'`,
		`SELECT E'\U0000D800'`,
		`SELECT text E'\x00'`,
	}
	for _, q := range invalidCases {
		var badAny any
		if err := db.QueryRow(q).Scan(&badAny); err == nil {
			t.Fatalf("expected error for %s, got %v", q, badAny)
		}
	}

	// Codex #4828359755: WW must be matched before single-char W in both to_date and to_char.
	var badWW any
	if err := db.QueryRow(`SELECT to_date('2024-12', 'YYYY-WW')`).Scan(&badWW); err == nil {
		t.Fatalf("expected unsupported WW error for to_date('2024-12', 'YYYY-WW'), got %v", badWW)
	}
	if err := db.QueryRow(`SELECT to_char(to_timestamp('2024-03-18 00:00:00', 'YYYY-MM-DD HH24:MI:SS'), 'YYYY-WW')`).Scan(&badWW); err == nil {
		t.Fatalf("expected unsupported WW error for to_char(..., 'YYYY-WW'), got %v", badWW)
	}

	// Codex #4828602671: CTAS WITH NO DATA over generate_series (primary, joined, default/alias, subquery alias).
	if _, err := db.Exec(`CREATE TABLE gs_empty AS SELECT * FROM generate_series(1, 3) g(x) WITH NO DATA`); err != nil {
		t.Fatalf("CTAS WITH NO DATA generate_series err: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM gs_empty`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("gs_empty initial count = (%d, %v), want (0, nil)", cnt, err)
	}
	if _, err := db.Exec(`INSERT INTO gs_empty (x) SELECT x FROM generate_series(1, 3) g(x)`); err != nil {
		t.Fatalf("INSERT into gs_empty err: %v", err)
	}
	var sumX int64
	if err := db.QueryRow(`SELECT SUM(x) FROM gs_empty`).Scan(&sumX); err != nil || sumX != 6 {
		t.Fatalf("gs_empty SUM(x) = (%d, %v), want (6, nil)", sumX, err)
	}

	if _, err := db.Exec(`CREATE TABLE gs_join_empty AS SELECT * FROM generate_series(1, 2) a(x) CROSS JOIN generate_series(10, 11) b(y) WITH NO DATA`); err != nil {
		t.Fatalf("CTAS WITH NO DATA joined generate_series err: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO gs_join_empty (x, y) SELECT x, y FROM generate_series(1, 2) a(x) CROSS JOIN generate_series(10, 11) b(y)`); err != nil {
		t.Fatalf("INSERT into gs_join_empty err: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM gs_join_empty`).Scan(&cnt); err != nil || cnt != 4 {
		t.Fatalf("gs_join_empty count = (%d, %v), want (4, nil)", cnt, err)
	}

	if _, err := db.Exec(`CREATE TABLE gs_default_empty AS SELECT * FROM generate_series(1, 2) WITH NO DATA`); err != nil {
		t.Fatalf("CTAS WITH NO DATA default name err: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO gs_default_empty (generate_series) VALUES (7)`); err != nil {
		t.Fatalf("INSERT into gs_default_empty err: %v", err)
	}

	if _, err := db.Exec(`CREATE TABLE gs_sub_empty AS SELECT * FROM (SELECT * FROM generate_series(1, 2)) AS d(v) WITH NO DATA`); err != nil {
		t.Fatalf("CTAS WITH NO DATA subquery column alias err: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO gs_sub_empty (v) VALUES (9)`); err != nil {
		t.Fatalf("INSERT into gs_sub_empty err: %v", err)
	}

	if _, err := db.Exec(`CREATE TABLE gs_bad_empty AS SELECT * FROM generate_series(1) g(x) WITH NO DATA`); err == nil {
		t.Fatalf("expected error for generate_series(1) in CTAS WITH NO DATA")
	}
}
