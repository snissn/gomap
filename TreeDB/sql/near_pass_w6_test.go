package sql_test

import (
	stdsql "database/sql"
	"reflect"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func nearPassOpenDB(t *testing.T) *stdsql.DB {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func nearPassQueryRows(t *testing.T, db *stdsql.DB, q string) [][]string {
	t.Helper()
	rows, err := db.Query(q)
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
	return out
}

func nearPassExpectErr(t *testing.T, db *stdsql.DB, q, wantSubstr string) {
	t.Helper()
	var sink any
	err := db.QueryRow(q).Scan(&sink)
	if err == nil {
		t.Fatalf("%s: expected error containing %q, got nil (val=%v)", q, wantSubstr, sink)
	}
	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("%s: error = %q, want substring %q", q, err.Error(), wantSubstr)
	}
}

func TestNearPass_BooleanParsingAndPredicates(t *testing.T) {
	db := nearPassOpenDB(t)

	// PG17 boolean string input prefixes (including 'of', 'tr', 'ye', 'fa', etc.).
	validBools := []struct {
		sql  string
		want bool
	}{
		{`SELECT bool 't'`, true},
		{`SELECT bool 'tr'`, true},
		{`SELECT bool 'tru'`, true},
		{`SELECT bool 'true'`, true},
		{`SELECT bool 'y'`, true},
		{`SELECT bool 'ye'`, true},
		{`SELECT bool 'yes'`, true},
		{`SELECT bool 'on'`, true},
		{`SELECT bool '1'`, true},
		{`SELECT bool '   f           '`, false},
		{`SELECT bool 'fa'`, false},
		{`SELECT bool 'fal'`, false},
		{`SELECT bool 'fals'`, false},
		{`SELECT bool 'false'`, false},
		{`SELECT bool 'n'`, false},
		{`SELECT bool 'no'`, false},
		{`SELECT bool 'of'`, false},
		{`SELECT bool 'off'`, false},
		{`SELECT bool '0'`, false},
		{`SELECT 'TrUe'::text::boolean`, true},
		{`SELECT '  OF '::text::boolean`, false},
		{`SELECT 'true' IS TRUE`, true},
		{`SELECT 'false' IS FALSE`, true},
		{`SELECT 'of' IS FALSE`, true},
		{`SELECT 'true' IS NOT FALSE`, true},
		{`SELECT NULL IS UNKNOWN`, true},
		{`SELECT 'true' IS NOT UNKNOWN`, true},
	}
	for _, tc := range validBools {
		var got bool
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %v, want %v", tc.sql, got, tc.want)
		}
	}

	for _, bad := range []string{"test", "foo", "yeah", "nay", "o", "on_", "off_", "11", "000", ""} {
		nearPassExpectErr(t, db, `SELECT bool '`+bad+`'`, `invalid input syntax for type boolean: "`+bad+`"`)
	}
	nearPassExpectErr(t, db, `SELECT 'notabool' IS TRUE`, `invalid input syntax for type boolean: "notabool"`)
	nearPassExpectErr(t, db, `SELECT 'notabool' IS UNKNOWN`, `invalid input syntax for type boolean: "notabool"`)
	nearPassExpectErr(t, db, `SELECT 1 IS TRUE`, `argument must be type boolean`)
	nearPassExpectErr(t, db, `SELECT ARRAY[1] IS UNKNOWN`, `argument must be type boolean`)

	// IS [NOT] TRUE / FALSE / UNKNOWN against a table with true, false, NULL.
	if _, err := db.Exec(`CREATE TABLE np_bool3 (id BIGINT PRIMARY KEY, d TEXT, b BOOL)`); err != nil {
		t.Fatalf("CREATE TABLE np_bool3: %v", err)
	}
	for _, ins := range []string{
		`INSERT INTO np_bool3 (id, d, b) VALUES (1, 'true', true)`,
		`INSERT INTO np_bool3 (id, d, b) VALUES (2, 'false', false)`,
		`INSERT INTO np_bool3 (id, d, b) VALUES (3, 'null', NULL)`,
	} {
		if _, err := db.Exec(ins); err != nil {
			t.Fatalf("%s: %v", ins, err)
		}
	}
	got := nearPassQueryRows(t, db, `
		SELECT d,
			b IS TRUE,
			b IS NOT TRUE,
			b IS FALSE,
			b IS NOT FALSE,
			b IS UNKNOWN,
			b IS NOT UNKNOWN
		FROM np_bool3 ORDER BY id`)
	want := [][]string{
		{"true", "true", "false", "false", "true", "false", "true"},
		{"false", "false", "true", "true", "false", "false", "true"},
		{"null", "false", "true", "false", "true", "true", "false"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("IS TRUE/FALSE/UNKNOWN table =\n%v\nwant:\n%v", got, want)
	}

	// booleq / boolne / boollt / boolgt / boolle / boolge.
	cmpCases := []struct {
		sql  string
		want bool
	}{
		{`SELECT booleq(bool 'true', bool 'true')`, true},
		{`SELECT booleq(bool 'false', bool 'true')`, false},
		{`SELECT boolne(bool 'false', bool 'true')`, true},
		{`SELECT boolne(bool 'false', bool 'false')`, false},
		{`SELECT boollt(bool 'false', bool 'true')`, true},
		{`SELECT boolgt(bool 'true', bool 'false')`, true},
		{`SELECT boolle(bool 'true', bool 'true')`, true},
		{`SELECT boolge(bool 'false', bool 'true')`, false},
		{`SELECT booleq('true', 'true')`, true},
		{`SELECT boollt('false', true)`, true},
	}
	for _, tc := range cmpCases {
		var gotB bool
		if err := db.QueryRow(tc.sql).Scan(&gotB); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if gotB != tc.want {
			t.Fatalf("%s = %v, want %v", tc.sql, gotB, tc.want)
		}
	}
	var nullBool stdsql.NullBool
	if err := db.QueryRow(`SELECT booleq(true, NULL)`).Scan(&nullBool); err != nil || nullBool.Valid {
		t.Fatalf("booleq(true, NULL) = (%v, %v), want NULL", nullBool, err)
	}
	nearPassExpectErr(t, db, `SELECT booleq(1, 1)`, `argument must be type boolean`)
	nearPassExpectErr(t, db, `SELECT booleq('notabool', true)`, `invalid input syntax for type boolean: "notabool"`)
}

func TestNearPass_IntLiteralsAndRounding(t *testing.T) {
	db := nearPassOpenDB(t)

	// Non-decimal literals and underscore digit separators across int2/int4/int8.
	intCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT int2 '0b100101'`, 37},
		{`SELECT int2 '0o273'`, 187},
		{`SELECT int2 '0x42F'`, 1071},
		{`SELECT int2 '0b111111111111111'`, 32767},
		{`SELECT int2 '-0b1000000000000000'`, -32768},
		{`SELECT int2 '0o77777'`, 32767},
		{`SELECT int2 '-0o100000'`, -32768},
		{`SELECT int2 '0x7FFF'`, 32767},
		{`SELECT int2 '-0x8000'`, -32768},
		{`SELECT int2 '1_000'`, 1000},
		{`SELECT int2 '1_2_3'`, 123},
		{`SELECT int2 '0xE_FF'`, 3839},
		{`SELECT int2 '0o2_73'`, 187},
		{`SELECT int2 '0b_10_0101'`, 37},
		{`SELECT int4 '0x7FFFFFFF'`, 2147483647},
		{`SELECT int4 '-0x80000000'`, -2147483648},
		{`SELECT int4 '1_000_000'`, 1000000},
		{`SELECT int8 '0x7FFFFFFFFFFFFFFF'`, 9223372036854775807},
		{`SELECT int8 '-0x8000000000000000'`, -9223372036854775808},
		{`SELECT int8 '0x1EEE_FFFF'`, 0x1EEEFFFF},
	}
	for _, tc := range intCases {
		var got int64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %d, want %d", tc.sql, got, tc.want)
		}
	}

	// Exact PG17 syntax vs overflow error messages.
	errCases := []struct {
		sql  string
		want string
	}{
		{`SELECT int2 '0b'`, `invalid input syntax for type smallint: "0b"`},
		{`SELECT int2 '_100'`, `invalid input syntax for type smallint: "_100"`},
		{`SELECT int2 '100_'`, `invalid input syntax for type smallint: "100_"`},
		{`SELECT int2 '10__000'`, `invalid input syntax for type smallint: "10__000"`},
		{`SELECT int2 '0b1000000000000000'`, `value "0b1000000000000000" is out of range for type smallint`},
		{`SELECT int2 '-0x8001'`, `value "-0x8001" is out of range for type smallint`},
		{`SELECT int4 '0x80000000'`, `value "0x80000000" is out of range for type integer`},
		{`SELECT int4 '-0x80000001'`, `value "-0x80000001" is out of range for type integer`},
		{`SELECT int8 '0x8000000000000000'`, `value "0x8000000000000000" is out of range for type bigint`},
		{`SELECT int8 '3908203590239580293850293850329485'`, `value "3908203590239580293850293850329485" is out of range for type bigint`},
		{`SELECT 100000::int2`, `smallint out of range`},
	}
	for _, tc := range errCases {
		nearPassExpectErr(t, db, tc.sql, tc.want)
	}

	// Float-to-int IEEE-754 round-half-to-even (PG17 rint behavior).
	roundCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT (-2.5::float8)::int2`, -2},
		{`SELECT (-1.5::float8)::int2`, -2},
		{`SELECT (-0.5::float8)::int2`, 0},
		{`SELECT (0.0::float8)::int2`, 0},
		{`SELECT (0.5::float8)::int2`, 0},
		{`SELECT (1.5::float8)::int2`, 2},
		{`SELECT (2.5::float8)::int2`, 2},
		{`SELECT (-1.5::float8)::int4`, -2},
		{`SELECT (1.5::float8)::int8`, 2},
	}
	for _, tc := range roundCases {
		var got int64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %d, want %d", tc.sql, got, tc.want)
		}
	}

	// pg_input_is_valid / pg_input_error_info for int2vector.
	var valid bool
	if err := db.QueryRow(`SELECT pg_input_is_valid(' 1 3  5 ', 'int2vector')`).Scan(&valid); err != nil || !valid {
		t.Fatalf("pg_input_is_valid(' 1 3  5 ', 'int2vector') = (%v, %v), want true", valid, err)
	}
	for _, badVec := range []string{"0x10", "1_000"} {
		if err := db.QueryRow(`SELECT pg_input_is_valid('` + badVec + `', 'int2vector')`).Scan(&valid); err != nil || valid {
			t.Fatalf("pg_input_is_valid(%q, 'int2vector') = (%v, %v), want false", badVec, valid, err)
		}
	}
	errInfoHex := nearPassQueryRows(t, db, `SELECT message, detail, hint, sql_error_code FROM pg_input_error_info('0x10', 'int2vector')`)
	wantErrHex := [][]string{{`invalid input syntax for type smallint: "0x10"`, "<NULL>", "<NULL>", "22P02"}}
	if !reflect.DeepEqual(errInfoHex, wantErrHex) {
		t.Fatalf("pg_input_error_info('0x10', 'int2vector') = %v, want %v", errInfoHex, wantErrHex)
	}
	errInfo1 := nearPassQueryRows(t, db, `SELECT message, detail, hint, sql_error_code FROM pg_input_error_info('1 asdf', 'int2vector')`)
	wantErr1 := [][]string{{`invalid input syntax for type smallint: "asdf"`, "<NULL>", "<NULL>", "22P02"}}
	if !reflect.DeepEqual(errInfo1, wantErr1) {
		t.Fatalf("pg_input_error_info('1 asdf', 'int2vector') = %v, want %v", errInfo1, wantErr1)
	}
	errInfo2 := nearPassQueryRows(t, db, `SELECT message, detail, hint, sql_error_code FROM pg_input_error_info('50000', 'int2vector')`)
	wantErr2 := [][]string{{`value "50000" is out of range for type smallint`, "<NULL>", "<NULL>", "22003"}}
	if !reflect.DeepEqual(errInfo2, wantErr2) {
		t.Fatalf("pg_input_error_info('50000', 'int2vector') = %v, want %v", errInfo2, wantErr2)
	}
	errInfo3 := nearPassQueryRows(t, db, `SELECT message, detail, hint, sql_error_code FROM pg_input_error_info('1 asdf 2 ', 'int2vector')`)
	wantErr3 := [][]string{{`invalid input syntax for type smallint: "asdf 2 "`, "<NULL>", "<NULL>", "22P02"}}
	if !reflect.DeepEqual(errInfo3, wantErr3) {
		t.Fatalf("pg_input_error_info('1 asdf 2 ', 'int2vector') = %v, want %v", errInfo3, wantErr3)
	}
	errInfo4 := nearPassQueryRows(t, db, `SELECT message, detail, hint, sql_error_code FROM pg_input_error_info('50000x', 'int2vector')`)
	wantErr4 := [][]string{{`value "50000x" is out of range for type smallint`, "<NULL>", "<NULL>", "22003"}}
	if !reflect.DeepEqual(errInfo4, wantErr4) {
		t.Fatalf("pg_input_error_info('50000x', 'int2vector') = %v, want %v", errInfo4, wantErr4)
	}
}

func TestNearPass_GCDLCMAndQuoteFuncs(t *testing.T) {
	db := nearPassOpenDB(t)

	mathCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT gcd(0, 0)`, 0},
		{`SELECT gcd(0, 6410818)`, 6410818},
		{`SELECT gcd(61866666, 6410818)`, 1466},
		{`SELECT gcd(-61866666, 6410818)`, 1466},
		{`SELECT gcd((-9223372036854775808)::int8, 1::int8)`, 1},
		{`SELECT gcd((-9223372036854775808)::int8, 9223372036854775807::int8)`, 1},
		{`SELECT gcd((-9223372036854775808)::int8, 4611686018427387904::int8)`, 4611686018427387904},
		{`SELECT lcm(0, 0)`, 0},
		{`SELECT lcm(0, 42)`, 0},
		{`SELECT lcm(42, 42)`, 42},
		{`SELECT lcm(330, 462)`, 2310},
		{`SELECT lcm(-330, 462)`, 2310},
		{`SELECT lcm((-9223372036854775808)::int8, 0::int8)`, 0},
	}
	for _, tc := range mathCases {
		var got int64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %d, want %d", tc.sql, got, tc.want)
		}
	}

	nearPassExpectErr(t, db, `SELECT gcd((-9223372036854775808)::int8, 0::int8)`, `bigint out of range`)
	nearPassExpectErr(t, db, `SELECT gcd((-9223372036854775808)::int8, (-9223372036854775808)::int8)`, `bigint out of range`)
	nearPassExpectErr(t, db, `SELECT lcm((-9223372036854775808)::int8, 1::int8)`, `bigint out of range`)
	nearPassExpectErr(t, db, `SELECT lcm(9223372036854775807::int8, 9223372036854775806::int8)`, `bigint out of range`)

	var nullInt stdsql.NullInt64
	if err := db.QueryRow(`SELECT gcd(10, NULL)`).Scan(&nullInt); err != nil || nullInt.Valid {
		t.Fatalf("gcd(10, NULL) = (%v, %v), want NULL", nullInt, err)
	}
	if err := db.QueryRow(`SELECT lcm(NULL, 10)`).Scan(&nullInt); err != nil || nullInt.Valid {
		t.Fatalf("lcm(NULL, 10) = (%v, %v), want NULL", nullInt, err)
	}

	// quote_literal / quote_nullable / quote_ident.
	quoteCases := []struct {
		sql  string
		want string
	}{
		{`SELECT quote_literal('')`, `''`},
		{`SELECT quote_literal('abc''')`, `'abc'''`},
		{`SELECT quote_literal(e'\\')`, `E'\\'`},
		{`SELECT quote_literal('\x00'::bytea)`, `E'\\x00'`},
		{`SELECT quote_nullable('\xde00'::bytea)`, `E'\\xde00'`},
		{`SELECT quote_literal('{"a":1}'::jsonb)`, `'{"a":1}'`},
		{`SELECT quote_literal(JSON_EXTRACT('[{"a":1}]', '$'))`, `'[{"a":1}]'`},
		{`SELECT quote_nullable(JSON_EXTRACT('[{"a":2}]', '$'))`, `'[{"a":2}]'`},
		{`SELECT quote_nullable(NULL)`, `NULL`},
		{`SELECT quote_nullable('hi')`, `'hi'`},
		{`SELECT quote_ident('mytab')`, `mytab`},
		{`SELECT quote_ident('MyTab')`, `"MyTab"`},
		{`SELECT quote_ident('select')`, `"select"`},
		{`SELECT quote_ident('a"b')`, `"a""b"`},
	}
	for _, tc := range quoteCases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	var nullStr stdsql.NullString
	if err := db.QueryRow(`SELECT quote_literal(NULL)`).Scan(&nullStr); err != nil || nullStr.Valid {
		t.Fatalf("quote_literal(NULL) = (%v, %v), want NULL", nullStr, err)
	}
	if err := db.QueryRow(`SELECT quote_ident(NULL)`).Scan(&nullStr); err != nil || nullStr.Valid {
		t.Fatalf("quote_ident(NULL) = (%v, %v), want NULL", nullStr, err)
	}
	nearPassExpectErr(t, db, `SELECT quote_ident(42)`, `function quote_ident`)
}
