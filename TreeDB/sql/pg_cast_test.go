package sql_test

import (
	stdsql "database/sql"
	"math"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestPGCast_LexerDoubleColon(t *testing.T) {
	lex := tdbsql.NewLexer("'1'::int4::text")
	var kinds []tdbsql.TokenKind
	for {
		tok := lex.Next()
		if tok.Kind == tdbsql.TokEOF {
			break
		}
		kinds = append(kinds, tok.Kind)
	}
	want := []tdbsql.TokenKind{
		tdbsql.TokString,
		tdbsql.TokDoubleColon,
		tdbsql.TokIdent,
		tdbsql.TokDoubleColon,
		tdbsql.TokIdent,
	}
	if len(kinds) != len(want) {
		t.Fatalf("token count = %d, want %d (%v)", len(kinds), len(want), kinds)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("token[%d] = %v, want %v", i, kinds[i], want[i])
		}
	}

	// Single colon must remain a syntax error.
	badLex := tdbsql.NewLexer("1:int4")
	_ = badLex.Next() // 1
	errTok := badLex.Next()
	if errTok.Kind != tdbsql.TokError {
		t.Fatalf("single colon token kind = %v, want TokError", errTok.Kind)
	}
	if !strings.Contains(errTok.Raw, "unexpected character ':'") {
		t.Fatalf("single colon error = %q, want unexpected character ':'", errTok.Raw)
	}
}

func TestPGCast_PostfixAndChained(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	intCases := []struct {
		query string
		want  int64
	}{
		{`SELECT '123'::int4`, 123},
		{`SELECT '42'::int8`, 42},
		{`SELECT '7'::int2`, 7},
		{`SELECT '99'::integer`, 99},
		{`SELECT '100'::bigint`, 100},
		{`SELECT '5'::smallint`, 5},
		{`SELECT '123'::pg_catalog.int4`, 123},
		{`SELECT -5::int4`, -5},
		{`SELECT (-5)::int4`, -5},
		{`SELECT (CONCAT('1', '2'))::int4`, 12},
		{`SELECT CAST('42' AS int4)`, 42},
	}
	for _, tc := range intCases {
		var got int64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.query, got, tc.want)
		}
	}

	floatCases := []struct {
		query string
		want  float64
	}{
		{`SELECT '1.5'::float4`, 1.5},
		{`SELECT '2.5'::float8`, 2.5},
		{`SELECT '3.25'::real`, 3.25},
		{`SELECT '4.5'::double precision`, 4.5},
		{`SELECT '3.14'::numeric`, 3.14},
		{`SELECT '3.14'::numeric(10, 2)`, 3.14},
		{`SELECT '6.5'::decimal(8, 2)`, 6.5},
		{`SELECT CAST('4.5' AS double precision)`, 4.5},
		{`SELECT CAST('3.14' AS numeric(10, 2))`, 3.14},
	}
	for _, tc := range floatCases {
		var got float64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.query, got, tc.want)
		}
	}

	textCases := []struct {
		query string
		want  string
	}{
		{`SELECT true::text`, "true"},
		{`SELECT false::text`, "false"},
		{`SELECT 123::text`, "123"},
		{`SELECT (-5)::text`, "-5"},
		{`SELECT (1 + 2)::text`, "3"},
		{`SELECT '1'::int4::text`, "1"},
		{`SELECT '42'::int4::float8::text`, "42"},
		{`SELECT '1'::int4::bool::text`, "true"},
		{`SELECT int4 '42'::text`, "42"},
		{`SELECT 'hello'::varchar(10)`, "hello"},
		{`SELECT 'abcd'::char(4)`, "abcd"},
		{`SELECT 'hi'::character varying(20)`, "hi"},
		{`SELECT '2024-01-01 00:00:00+00'::timestamp with time zone`, "2024-01-01 00:00:00+00"},
		{`SELECT '2024-01-01 00:00:00'::timestamp without time zone`, "2024-01-01 00:00:00"},
		{`SELECT '2024-01-01 00:00:00+00'::timestamp(6) with time zone`, "2024-01-01 00:00:00+00"},
		{`SELECT CAST('hi' AS varchar(10))`, "hi"},
		{`SELECT CAST('hi' AS character varying(20))`, "hi"},
	}
	for _, tc := range textCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}

	// NULL cast to any valid type remains NULL.
	for _, q := range []string{
		`SELECT NULL::int4`,
		`SELECT NULL::float8`,
		`SELECT NULL::text`,
		`SELECT NULL::bool`,
	} {
		var got stdsql.NullString
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", q, err)
		}
		if got.Valid {
			t.Fatalf("%s: got valid %q, want NULL", q, got.String)
		}
	}
}

func TestPGCast_TypedStringLiterals(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	intCases := []struct {
		query string
		want  int64
	}{
		{`SELECT int2 '1'`, 1},
		{`SELECT int4 '42'`, 42},
		{`SELECT int8 '99'`, 99},
		{`SELECT integer '5'`, 5},
		{`SELECT bigint '10'`, 10},
		{`SELECT smallint '2'`, 2},
		{`SELECT int4 '40' + int4 '2'`, 42},
	}
	for _, tc := range intCases {
		var got int64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.query, got, tc.want)
		}
	}

	floatCases := []struct {
		query string
		want  float64
	}{
		{`SELECT float4 '1.5'`, 1.5},
		{`SELECT float8 '2.5'`, 2.5},
		{`SELECT real '1.0'`, 1.0},
		{`SELECT double precision '3.5'`, 3.5},
		{`SELECT numeric '3.14'`, 3.14},
		{`SELECT numeric(10, 2) '3.14'`, 3.14},
	}
	for _, tc := range floatCases {
		var got float64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.query, got, tc.want)
		}
	}

	textCases := []struct {
		query string
		want  string
	}{
		{`SELECT text 'hi'`, "hi"},
		{`SELECT varchar 'hi'`, "hi"},
		{`SELECT varchar(10) 'hi'`, "hi"},
		{`SELECT char 'a'`, "a"},
		{`SELECT char(4) 'abcd'`, "abcd"},
		{`SELECT character varying 'hello'`, "hello"},
		{`SELECT timestamp with time zone '2024-01-01 00:00:00+00'`, "2024-01-01 00:00:00+00"},
	}
	for _, tc := range textCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}
}

func TestPGCast_PostgresBoolParsing(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	trueInputs := []string{"t", "T", "true", "TRUE", " True ", "y", "Y", "yes", "YES", "on", "ON", "1", " 1 "}
	for _, s := range trueInputs {
		for _, q := range []string{
			"SELECT '" + s + "'::bool",
			"SELECT '" + s + "'::boolean",
			"SELECT bool '" + s + "'",
			"SELECT boolean '" + s + "'",
			"SELECT CAST('" + s + "' AS bool)",
		} {
			var got bool
			if err := db.QueryRow(q).Scan(&got); err != nil {
				t.Fatalf("%s: unexpected error: %v", q, err)
			}
			if !got {
				t.Fatalf("%s: got false, want true", q)
			}
		}
	}

	falseInputs := []string{"f", "F", "false", "FALSE", " False ", "n", "N", "no", "NO", "off", "OFF", "0", " 0 "}
	for _, s := range falseInputs {
		for _, q := range []string{
			"SELECT '" + s + "'::bool",
			"SELECT '" + s + "'::boolean",
			"SELECT bool '" + s + "'",
			"SELECT boolean '" + s + "'",
			"SELECT CAST('" + s + "' AS boolean)",
		} {
			var got bool
			if err := db.QueryRow(q).Scan(&got); err != nil {
				t.Fatalf("%s: unexpected error: %v", q, err)
			}
			if got {
				t.Fatalf("%s: got true, want false", q)
			}
		}
	}
}

func TestPGCast_InvalidCasts(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	badQueries := []string{
		`SELECT bool 'test'`,
		`SELECT boolean 'maybe'`,
		`SELECT 'test'::bool`,
		`SELECT CAST('test' AS boolean)`,
		`SELECT 'abc'::int4`,
		`SELECT int4 'abc'`,
		`SELECT 'abc'::float8`,
		`SELECT float8 'notanumber'`,
		`SELECT 1:int4`,
		`SELECT '1'::nonexistent_pg_type`,
	}
	for _, q := range badQueries {
		var dummy any
		err := db.QueryRow(q).Scan(&dummy)
		if err == nil {
			t.Fatalf("%s: expected error, got nil (val=%v)", q, dummy)
		}
	}
}

func TestPGCast_FromBackedQueriesAndPredicates(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE pg_cast_t (
		_id TEXT PRIMARY KEY,
		num INT,
		num_str TEXT,
		flt_str TEXT,
		flag_str TEXT,
		text TEXT,
		bool TEXT
	)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	rowsToInsert := []struct {
		id, numStr, fltStr, flagStr, textCol, boolCol string
		num                                           int
	}{
		{"1", "10", "1.5", "y", "alpha", "first", 10},
		{"2", "42", "2.5", "on", "beta", "second", 42},
		{"3", "99", "3.5", "off", "gamma", "third", 99},
	}
	for _, r := range rowsToInsert {
		if _, err := db.Exec(
			`INSERT INTO pg_cast_t (_id, num, num_str, flt_str, flag_str, text, bool) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			r.id, r.num, r.numStr, r.fltStr, r.flagStr, r.textCol, r.boolCol,
		); err != nil {
			t.Fatalf("INSERT %s: %v", r.id, err)
		}
	}

	// Projection with :: casts and type-keyword column names (text, bool).
	rows, err := db.Query(`SELECT text, bool, num_str::int4, flt_str::float8, flag_str::bool, num::text FROM pg_cast_t ORDER BY _id`)
	if err != nil {
		t.Fatalf("SELECT projection: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type projRow struct {
		textCol, boolCol, numText string
		numInt                    int64
		flt                       float64
		flag                      bool
	}
	var got []projRow
	for rows.Next() {
		var r projRow
		if err := rows.Scan(&r.textCol, &r.boolCol, &r.numInt, &r.flt, &r.flag, &r.numText); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	want := []projRow{
		{"alpha", "first", "10", 10, 1.5, true},
		{"beta", "second", "42", 42, 2.5, true},
		{"gamma", "third", "99", 99, 3.5, false},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}

	// Aliases using type keywords must not be broken by typed literal parsing.
	aliasRows, err := db.Query(`SELECT num_str AS bool, num_str text FROM pg_cast_t WHERE _id = '1'`)
	if err != nil {
		t.Fatalf("SELECT alias: %v", err)
	}
	cols, err := aliasRows.Columns()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	if len(cols) != 2 || cols[0] != "bool" || cols[1] != "text" {
		t.Fatalf("alias columns = %v, want [bool text]", cols)
	}
	var a1, a2 string
	if !aliasRows.Next() {
		t.Fatalf("expected 1 row from alias query")
	}
	if err := aliasRows.Scan(&a1, &a2); err != nil {
		t.Fatalf("scan alias: %v", err)
	}
	_ = aliasRows.Close()
	if a1 != "10" || a2 != "10" {
		t.Fatalf("alias values = (%q, %q), want (\"10\", \"10\")", a1, a2)
	}

	// WHERE predicates with :: casts and typed literals.
	whereCases := []struct {
		query string
		want  []string
	}{
		{`SELECT _id FROM pg_cast_t WHERE num_str::int4 = 42`, []string{"2"}},
		{`SELECT _id FROM pg_cast_t WHERE num_str::int4 = int4 '42'`, []string{"2"}},
		{`SELECT _id FROM pg_cast_t WHERE flag_str::bool = bool 't' ORDER BY _id`, []string{"1", "2"}},
		{`SELECT _id FROM pg_cast_t WHERE flag_str::bool = false`, []string{"3"}},
		{`SELECT _id FROM pg_cast_t WHERE num::text = '10'`, []string{"1"}},
		{`SELECT _id FROM pg_cast_t WHERE num_str::int4 IN ('10'::int4, '99'::int4) ORDER BY _id`, []string{"1", "3"}},
	}
	for _, tc := range whereCases {
		r, err := db.Query(tc.query)
		if err != nil {
			t.Fatalf("%s: query error: %v", tc.query, err)
		}
		var ids []string
		for r.Next() {
			var id string
			if err := r.Scan(&id); err != nil {
				t.Fatalf("%s: scan error: %v", tc.query, err)
			}
			ids = append(ids, id)
		}
		if err := r.Err(); err != nil {
			t.Fatalf("%s: rows.Err: %v", tc.query, err)
		}
		_ = r.Close()
		if strings.Join(ids, ",") != strings.Join(tc.want, ",") {
			t.Fatalf("%s: got %v, want %v", tc.query, ids, tc.want)
		}
	}

	// Dynamic invalid boolean cast on a table row must return an error.
	if _, err := db.Exec(`CREATE TABLE pg_cast_bad (_id TEXT PRIMARY KEY, flag_str TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_bad: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_bad (_id, flag_str) VALUES ('1', 'test')`); err != nil {
		t.Fatalf("INSERT pg_cast_bad: %v", err)
	}
	var badBool bool
	if err := db.QueryRow(`SELECT flag_str::bool FROM pg_cast_bad WHERE _id = '1'`).Scan(&badBool); err == nil {
		t.Fatalf("expected error for dynamic flag_str::bool on 'test', got nil (val=%v)", badBool)
	}
}

func TestPGCast_TypeModifierEnforcement(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// FROM-less varchar/char length enforcement.
	strCases := []struct {
		query string
		want  string
	}{
		{`SELECT 'abcdef'::varchar(3)`, "abc"},
		{`SELECT 'abcdef'::character varying(3)`, "abc"},
		{`SELECT CAST('abcdef' AS varchar(3))`, "abc"},
		{`SELECT varchar(3) 'abcdef'`, "abc"},
		{`SELECT 'ab'::varchar(5)`, "ab"},
		{`SELECT 'ab'::char(4)`, "ab  "},
		{`SELECT 'abcdef'::char(4)`, "abcd"},
		{`SELECT 'ab'::character(4)`, "ab  "},
		{`SELECT 'ab'::bpchar(4)`, "ab  "},
		{`SELECT char(4) 'ab'`, "ab  "},
		{`SELECT 'αβγδ'::varchar(2)`, "αβ"},
		{`SELECT 'αβ'::char(4)`, "αβ  "},
	}
	for _, tc := range strCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}

	// FROM-less numeric/decimal precision & scale rounding.
	numCases := []struct {
		query string
		want  float64
	}{
		{`SELECT '1.239'::numeric(4,2)`, 1.24},
		{`SELECT '1.235'::numeric(4,2)`, 1.24},
		{`SELECT '-1.235'::numeric(4,2)`, -1.24},
		{`SELECT '99.994'::numeric(4,2)`, 99.99},
		{`SELECT '42.6'::numeric(3)`, 43},
		{`SELECT '1.239'::decimal(4,2)`, 1.24},
		{`SELECT numeric(4,2) '1.239'`, 1.24},
		{`SELECT CAST('1.239' AS numeric(4, 2))`, 1.24},
	}
	for _, tc := range numCases {
		var got float64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.query, got, tc.want)
		}
	}

	// Overflow & invalid modifier errors.
	errQueries := []string{
		`SELECT '100.00'::numeric(4,2)`,
		`SELECT '99.996'::numeric(4,2)`,
		`SELECT '1000'::numeric(3)`,
		`SELECT '999.5'::numeric(3)`,
		`SELECT 'a'::varchar(0)`,
		`SELECT 'a'::char(0)`,
		`SELECT '1'::numeric(2,3)`,
		`SELECT '1'::numeric(0,0)`,
	}
	for _, q := range errQueries {
		var dummy any
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected error, got nil (val=%v)", q, dummy)
		}
	}

	// FROM-backed dynamic runtime enforcement (TreeDB/query EvalCastValue path).
	if _, err := db.Exec(`CREATE TABLE pg_cast_mod_t (_id TEXT PRIMARY KEY, s TEXT, n TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_mod_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_mod_t (_id, s, n) VALUES ('1', 'abcdef', '1.239')`); err != nil {
		t.Fatalf("INSERT 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_mod_t (_id, s, n) VALUES ('2', 'ab', '99.994')`); err != nil {
		t.Fatalf("INSERT 2: %v", err)
	}

	rows, err := db.Query(`SELECT s::varchar(3), s::char(4), n::numeric(4,2) FROM pg_cast_mod_t ORDER BY _id`)
	if err != nil {
		t.Fatalf("SELECT pg_cast_mod_t: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type modRow struct {
		vc, ch string
		num    float64
	}
	var gotRows []modRow
	for rows.Next() {
		var r modRow
		if err := rows.Scan(&r.vc, &r.ch, &r.num); err != nil {
			t.Fatalf("scan: %v", err)
		}
		gotRows = append(gotRows, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	wantRows := []modRow{
		{"abc", "abcd", 1.24},
		{"ab", "ab  ", 99.99},
	}
	if len(gotRows) != len(wantRows) {
		t.Fatalf("got %d rows, want %d", len(gotRows), len(wantRows))
	}
	for i := range wantRows {
		if gotRows[i] != wantRows[i] {
			t.Fatalf("row[%d] = %+v, want %+v", i, gotRows[i], wantRows[i])
		}
	}

	// WHERE predicate with length modifier.
	var matchID string
	if err := db.QueryRow(`SELECT _id FROM pg_cast_mod_t WHERE s::varchar(3) = 'abc'`).Scan(&matchID); err != nil {
		t.Fatalf("WHERE s::varchar(3): %v", err)
	}
	if matchID != "1" {
		t.Fatalf("WHERE s::varchar(3) got %q, want \"1\"", matchID)
	}

	// Dynamic numeric overflow on a table row must fail.
	if _, err := db.Exec(`INSERT INTO pg_cast_mod_t (_id, s, n) VALUES ('3', 'zz', '100.00')`); err != nil {
		t.Fatalf("INSERT 3: %v", err)
	}
	var overflowVal float64
	if err := db.QueryRow(`SELECT n::numeric(4,2) FROM pg_cast_mod_t WHERE _id = '3'`).Scan(&overflowVal); err == nil {
		t.Fatalf("expected numeric overflow error for row '3', got nil (val=%v)", overflowVal)
	}
}

func TestPGCast_BoundedCharTypmodAndInMemStaticCast(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Oversized CHAR/VARCHAR typmods must return a clean error without panicking
	// or allocating unbounded memory (PostgreSQL max typmod = 10485760).
	oversizedQueries := []string{
		`SELECT 'α'::char(9223372036854775807)`,
		`SELECT 'a'::char(10485761)`,
		`SELECT 'a'::character(10485761)`,
		`SELECT 'a'::bpchar(10485761)`,
		`SELECT 'a'::varchar(10485761)`,
		`SELECT 'a'::varchar(9223372036854775807)`,
		`SELECT 'a'::character varying(10485761)`,
	}
	for _, q := range oversizedQueries {
		var dummy any
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected error for oversized typmod, got nil (val=%v)", q, dummy)
		}
	}

	// Static cast evaluation in the in-memory / extended executor path (evalStaticParamExpr).
	var inTrue bool
	if err := db.QueryRow(`SELECT 1 IN ('1'::int4)`).Scan(&inTrue); err != nil {
		t.Fatalf("SELECT 1 IN ('1'::int4): %v", err)
	}
	if !inTrue {
		t.Fatalf("SELECT 1 IN ('1'::int4): got false, want true")
	}

	var inFalse bool
	if err := db.QueryRow(`SELECT 2 IN ('1'::int4, int4 '3')`).Scan(&inFalse); err != nil {
		t.Fatalf("SELECT 2 IN ('1'::int4, int4 '3'): %v", err)
	}
	if inFalse {
		t.Fatalf("SELECT 2 IN ('1'::int4, int4 '3'): got true, want false")
	}

	var cteVal int64
	if err := db.QueryRow(`WITH t AS (SELECT 1 AS x) SELECT x FROM t WHERE x IN (int4 '1')`).Scan(&cteVal); err != nil {
		t.Fatalf("CTE WHERE x IN (int4 '1'): %v", err)
	}
	if cteVal != 1 {
		t.Fatalf("CTE WHERE x IN (int4 '1'): got %d, want 1", cteVal)
	}

	if err := db.QueryRow(`WITH t AS (SELECT 1 AS x) SELECT x FROM t WHERE x IN ('1'::int4, '2'::int4)`).Scan(&cteVal); err != nil {
		t.Fatalf("CTE WHERE x IN ('1'::int4, '2'::int4): %v", err)
	}
	if cteVal != 1 {
		t.Fatalf("CTE WHERE x IN ('1'::int4, '2'::int4): got %d, want 1", cteVal)
	}
}

func TestPGCast_UnmodifiedCharDefaultLenAndNumericInfOverflow(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Unmodified CHAR / CHARACTER defaults to length 1; unmodified BPCHAR stays unbounded.
	charCases := []struct {
		query string
		want  string
	}{
		{`SELECT 'abc'::char`, "a"},
		{`SELECT ''::character`, " "},
		{`SELECT ''::char`, " "},
		{`SELECT 'abc'::character`, "a"},
		{`SELECT CAST('abc' AS char)`, "a"},
		{`SELECT char 'abc'`, "a"},
		{`SELECT 'abc'::bpchar`, "abc"},
		{`SELECT ''::bpchar`, ""},
	}
	for _, tc := range charCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}

	// NUMERIC(P,S) values that overflow float64 to ±Inf must return an error.
	infQueries := []string{
		`SELECT '1e400'::numeric(500,0)`,
		`SELECT '-1e400'::numeric(500,0)`,
		`SELECT numeric(500,0) '1e400'`,
		`SELECT CAST('-1e400' AS numeric(500,0))`,
	}
	for _, q := range infQueries {
		var dummy float64
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected overflow error, got nil (val=%v)", q, dummy)
		}
	}

	// Dynamic FROM-backed coverage for unmodified CHAR/CHARACTER/BPCHAR and ±Inf overflow.
	if _, err := db.Exec(`CREATE TABLE pg_cast_r3 (_id TEXT PRIMARY KEY, s TEXT, n TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_r3: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_r3 (_id, s, n) VALUES ('1', 'abc', '1e400')`); err != nil {
		t.Fatalf("INSERT 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_r3 (_id, s, n) VALUES ('2', '', '-1e400')`); err != nil {
		t.Fatalf("INSERT 2: %v", err)
	}

	rows, err := db.Query(`SELECT s::char, s::character, s::bpchar FROM pg_cast_r3 ORDER BY _id`)
	if err != nil {
		t.Fatalf("SELECT pg_cast_r3: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type r3Row struct {
		c, ch, bp string
	}
	var got []r3Row
	for rows.Next() {
		var r r3Row
		if err := rows.Scan(&r.c, &r.ch, &r.bp); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	want := []r3Row{
		{"a", "a", "abc"},
		{" ", " ", ""},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}

	for _, id := range []string{"1", "2"} {
		var dummy float64
		if err := db.QueryRow(`SELECT n::numeric(500,0) FROM pg_cast_r3 WHERE _id = ?`, id).Scan(&dummy); err == nil {
			t.Fatalf("dynamic numeric(500,0) for row %s: expected overflow error, got nil (val=%v)", id, dummy)
		}
	}
}

func TestPGCast_UnaryInListAndStrictDecimalNumeric(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Unary expressions wrapping casts in IN lists (FROM-less / in-memory path).
	var gotBool bool
	if err := db.QueryRow(`SELECT 1 IN (-1::int4, 1::int4)`).Scan(&gotBool); err != nil {
		t.Fatalf("SELECT 1 IN (-1::int4, 1::int4): %v", err)
	}
	if !gotBool {
		t.Fatalf("SELECT 1 IN (-1::int4, 1::int4): got false, want true")
	}

	if err := db.QueryRow(`SELECT -1 IN (-1::int4, 2::int4)`).Scan(&gotBool); err != nil {
		t.Fatalf("SELECT -1 IN (-1::int4, 2::int4): %v", err)
	}
	if !gotBool {
		t.Fatalf("SELECT -1 IN (-1::int4, 2::int4): got false, want true")
	}

	if err := db.QueryRow(`SELECT true IN (NOT false::bool)`).Scan(&gotBool); err != nil {
		t.Fatalf("SELECT true IN (NOT false::bool): %v", err)
	}
	if !gotBool {
		t.Fatalf("SELECT true IN (NOT false::bool): got false, want true")
	}

	// FROM-backed WHERE n IN (-1::int4, 1::int4).
	if _, err := db.Exec(`CREATE TABLE pg_cast_r4 (_id TEXT PRIMARY KEY, n INT)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_r4: %v", err)
	}
	for _, r := range []struct {
		id string
		n  int
	}{{"1", -1}, {"2", 0}, {"3", 1}} {
		if _, err := db.Exec(`INSERT INTO pg_cast_r4 (_id, n) VALUES (?, ?)`, r.id, r.n); err != nil {
			t.Fatalf("INSERT %s: %v", r.id, err)
		}
	}
	rows, err := db.Query(`SELECT _id FROM pg_cast_r4 WHERE n IN (-1::int4, 1::int4) ORDER BY _id`)
	if err != nil {
		t.Fatalf("WHERE n IN (-1::int4, 1::int4): %v", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	_ = rows.Close()
	if strings.Join(ids, ",") != "1,3" {
		t.Fatalf("WHERE n IN (-1::int4, 1::int4): got %v, want [1 3]", ids)
	}

	// Strict decimal numeric syntax: reject fractions and hex prefixes.
	badNumerics := []string{
		`SELECT '1/2'::numeric(3,2)`,
		`SELECT '0x10'::numeric(3,0)`,
		`SELECT '0b101'::numeric(3,0)`,
		`SELECT '0o77'::numeric(3,0)`,
		`SELECT '.'::numeric(3,2)`,
		`SELECT '1e'::numeric(3,0)`,
		`SELECT '1_000'::numeric(5,0)`,
	}
	for _, q := range badNumerics {
		var dummy float64
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected invalid numeric syntax error, got nil (val=%v)", q, dummy)
		}
	}

	// Valid decimal numeric literals still succeed.
	goodNumerics := []struct {
		query string
		want  float64
	}{
		{`SELECT '-1.25'::numeric(5,2)`, -1.25},
		{`SELECT '+1.25'::numeric(5,2)`, 1.25},
		{`SELECT '.5'::numeric(3,2)`, 0.5},
		{`SELECT '5.'::numeric(3,1)`, 5.0},
		{`SELECT '1e2'::numeric(5,0)`, 100},
		{`SELECT '1.5E-1'::numeric(4,2)`, 0.15},
	}
	for _, tc := range goodNumerics {
		var got float64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.query, got, tc.want)
		}
	}
}

func TestPGCast_NumericUnderflowToZero(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Nonzero rounded rational values that underflow float64 to 0 must error.
	underflowQueries := []string{
		`SELECT '1e-400'::numeric(500,500)`,
		`SELECT '-1e-400'::numeric(500,500)`,
		`SELECT numeric(500,500) '1e-400'`,
		`SELECT CAST('-1e-400' AS numeric(500,500))`,
	}
	for _, q := range underflowQueries {
		var dummy float64
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected underflow error, got nil (val=%v)", q, dummy)
		}
	}

	// Exact zero and values that legitimately round to exact 0 at scale S succeed with 0.
	zeroQueries := []string{
		`SELECT '0'::numeric(500,500)`,
		`SELECT '-0'::numeric(500,500)`,
		`SELECT '0.0001'::numeric(4,2)`,
		`SELECT '-0.0001'::numeric(4,2)`,
	}
	for _, q := range zeroQueries {
		var got float64
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", q, err)
		}
		if got != 0 {
			t.Fatalf("%s: got %v, want 0", q, got)
		}
	}
}

func TestPGCast_PrecedenceOverJSONExtractAndMinInt64(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Postfix :: binds more tightly than JSON extraction (->>, ->), matching PostgreSQL.
	jsonCases := []struct {
		query string
		want  string
	}{
		{`SELECT '{"ab":"123","a":"999"}'::json ->> 'ab'::varchar(1)`, "999"},
		{`SELECT '{"ab":"123","a":"999"}'::json ->> 'ab'::varchar(1)::text`, "999"},
		{`SELECT '{"ab":"123","a":"999"}'::json ->> varchar(1) 'ab'`, "999"},
		{`SELECT '{"1":"ok"}'::json ->> 1::text`, "ok"},
	}
	for _, tc := range jsonCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}

	// Parenthesizing the JSON extraction still allows casting the extracted value.
	intCases := []struct {
		query string
		want  int64
	}{
		{`SELECT ('{"k":"42"}'::json ->> 'k')::int4`, 42},
		{`SELECT ('{"ab":"123","a":"999"}'::json ->> 'ab'::varchar(1))::int4`, 999},
	}
	for _, tc := range intCases {
		var got int64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.query, got, tc.want)
		}
	}

	// Non-string or invalid key casts after ->> must error rather than silently casting the extracted value.
	badJSONQueries := []string{
		`SELECT '{"1":"ok"}'::json ->> '1'::int4`,
		`SELECT '{"ab":"123"}'::json ->> 'ab'::int4`,
		`SELECT '{"a":"1"}'::json ->> NULL::text`,
	}
	for _, q := range badJSONQueries {
		var dummy any
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected error, got nil (val=%v)", q, dummy)
		}
	}

	// FROM-backed JSON extraction with parenthesized cast and key cast.
	if _, err := db.Exec(`CREATE TABLE pg_cast_json_t (_id TEXT PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_json_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_json_t (_id, payload) VALUES ('1', '{"k":"42","ab":"123","a":"999"}')`); err != nil {
		t.Fatalf("INSERT pg_cast_json_t: %v", err)
	}
	var kVal int64
	var aVal string
	if err := db.QueryRow(`SELECT (payload->>'k')::int4, payload->>'ab'::varchar(1) FROM pg_cast_json_t WHERE _id = '1'`).Scan(&kVal, &aVal); err != nil {
		t.Fatalf("FROM-backed JSON cast query: %v", err)
	}
	if kVal != 42 || aVal != "999" {
		t.Fatalf("FROM-backed JSON cast = (%d, %q), want (42, %q)", kVal, aVal, "999")
	}

	// Postfix casts on the minimum signed int64 literal (-9223372036854775808).
	var gotMinF64, wantMinF64 float64
	if err := db.QueryRow(`SELECT -9223372036854775808::float8`).Scan(&gotMinF64); err != nil {
		t.Fatalf("SELECT -9223372036854775808::float8: %v", err)
	}
	if err := db.QueryRow(`SELECT (-9223372036854775808)::float8`).Scan(&wantMinF64); err != nil {
		t.Fatalf("SELECT (-9223372036854775808)::float8: %v", err)
	}
	if gotMinF64 != wantMinF64 || gotMinF64 != float64(math.MinInt64) {
		t.Fatalf("-9223372036854775808::float8 = %v, want %v", gotMinF64, wantMinF64)
	}

	var gotMinI64 int64
	if err := db.QueryRow(`SELECT -9223372036854775808::int8`).Scan(&gotMinI64); err != nil {
		t.Fatalf("SELECT -9223372036854775808::int8: %v", err)
	}
	if gotMinI64 != math.MinInt64 {
		t.Fatalf("-9223372036854775808::int8 = %d, want %d", gotMinI64, int64(math.MinInt64))
	}

	var gotMinText string
	if err := db.QueryRow(`SELECT -9223372036854775808::text`).Scan(&gotMinText); err != nil {
		t.Fatalf("SELECT -9223372036854775808::text: %v", err)
	}
	if gotMinText != "-9223372036854775808" {
		t.Fatalf("-9223372036854775808::text = %q, want %q", gotMinText, "-9223372036854775808")
	}

	var gotChained, wantChained string
	if err := db.QueryRow(`SELECT -9223372036854775808::float8::text`).Scan(&gotChained); err != nil {
		t.Fatalf("SELECT -9223372036854775808::float8::text: %v", err)
	}
	if err := db.QueryRow(`SELECT (-9223372036854775808)::float8::text`).Scan(&wantChained); err != nil {
		t.Fatalf("SELECT (-9223372036854775808)::float8::text: %v", err)
	}
	if gotChained != wantChained {
		t.Fatalf("-9223372036854775808::float8::text = %q, want %q", gotChained, wantChained)
	}
}

func TestPGCast_DMLInsertAndUpdate(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE pg_cast_dml (_id TEXT PRIMARY KEY, n INT, s TEXT, b BOOL)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_dml: %v", err)
	}

	if _, err := db.Exec(`INSERT INTO pg_cast_dml (_id, n, s, b) VALUES ('1', int4 '42', varchar(3) 'abcdef', bool 'y')`); err != nil {
		t.Fatalf("INSERT typed literals: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_dml (_id, n, s, b) VALUES ('2', '43'::int4, 'hello'::varchar(4), 'off'::bool)`); err != nil {
		t.Fatalf("INSERT postfix casts: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_dml (_id, n, s, b) VALUES ('3', -5::int4, 123::text, NOT false)`); err != nil {
		t.Fatalf("INSERT unary + cast: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_dml (_id, n, s, b) VALUES ('4', ?::int4, ?::varchar(2), ?::bool)`, "77", "xyz", "t"); err != nil {
		t.Fatalf("INSERT parameterized casts: %v", err)
	}

	type row struct {
		id string
		n  int64
		s  string
		b  bool
	}
	queryRows := func() []row {
		t.Helper()
		rows, err := db.Query(`SELECT _id, n, s, b FROM pg_cast_dml ORDER BY _id`)
		if err != nil {
			t.Fatalf("SELECT pg_cast_dml: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var out []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.id, &r.n, &r.s, &r.b); err != nil {
				t.Fatalf("Scan pg_cast_dml: %v", err)
			}
			out = append(out, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		return out
	}

	wantInsert := []row{
		{"1", 42, "abc", true},
		{"2", 43, "hell", false},
		{"3", -5, "123", true},
		{"4", 77, "xy", true},
	}
	gotInsert := queryRows()
	if len(gotInsert) != len(wantInsert) {
		t.Fatalf("after INSERT got %d rows, want %d", len(gotInsert), len(wantInsert))
	}
	for i := range wantInsert {
		if gotInsert[i] != wantInsert[i] {
			t.Fatalf("after INSERT row[%d] = %+v, want %+v", i, gotInsert[i], wantInsert[i])
		}
	}

	if _, err := db.Exec(`UPDATE pg_cast_dml SET n = '99'::int4, s = varchar(2) 'updated' WHERE _id = '1'`); err != nil {
		t.Fatalf("UPDATE with casts: %v", err)
	}
	if _, err := db.Exec(`UPDATE pg_cast_dml SET n = -10::int4 WHERE _id = '2'`); err != nil {
		t.Fatalf("UPDATE with unary cast: %v", err)
	}

	wantUpdate := []row{
		{"1", 99, "up", true},
		{"2", -10, "hell", false},
		{"3", -5, "123", true},
		{"4", 77, "xy", true},
	}
	gotUpdate := queryRows()
	for i := range wantUpdate {
		if gotUpdate[i] != wantUpdate[i] {
			t.Fatalf("after UPDATE row[%d] = %+v, want %+v", i, gotUpdate[i], wantUpdate[i])
		}
	}

	// Invalid casts in DML must return errors.
	badDML := []string{
		`INSERT INTO pg_cast_dml (_id, n) VALUES ('bad1', 'abc'::int4)`,
		`INSERT INTO pg_cast_dml (_id, b) VALUES ('bad2', bool 'maybe')`,
		`UPDATE pg_cast_dml SET n = 'notanint'::int4 WHERE _id = '1'`,
	}
	for _, q := range badDML {
		if _, err := db.Exec(q); err == nil {
			t.Fatalf("%s: expected error, got nil", q)
		}
	}
}

func TestPGCast_CharSemantics(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Fixed-CHAR comparisons ignore trailing pad spaces (PostgreSQL bpchar semantics).
	boolCases := []struct {
		query string
		want  bool
	}{
		{`SELECT 'a'::char(2) = 'a'::char(3)`, true},
		{`SELECT 'a'::char(2) = 'b'::char(3)`, false},
		{`SELECT 'a'::char(2) != 'a'::char(3)`, false},
		{`SELECT 'a'::char(2) < 'b'::char(3)`, true},
		{`SELECT 'ab'::character(4) = 'ab'::bpchar(6)`, true},
		{`SELECT 'a'::char(2) BETWEEN 'a'::char(3) AND 'b'::char(4)`, true},
	}
	for _, tc := range boolCases {
		var got bool
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.query, got, tc.want)
		}
	}

	// Converting CHAR to TEXT/VARCHAR strips trailing pad spaces, while direct CHAR stays padded.
	strCases := []struct {
		query string
		want  string
	}{
		{`SELECT ('a'::char(2))::text`, "a"},
		{`SELECT ('ab'::char(4))::varchar(5)`, "ab"},
		{`SELECT ('abcd'::char(4))::varchar(2)`, "ab"},
		{`SELECT 'ab'::char(4)`, "ab  "},
	}
	for _, tc := range strCases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}

	// Dynamic FROM-backed CHAR comparisons and CHAR->TEXT/VARCHAR conversions.
	if _, err := db.Exec(`CREATE TABLE pg_cast_char_t (_id TEXT PRIMARY KEY, s TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_char_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_char_t (_id, s) VALUES ('1', 'a'), ('2', 'ab')`); err != nil {
		t.Fatalf("INSERT pg_cast_char_t: %v", err)
	}

	var eqSame, eqDiff bool
	var asText, asVarchar, rawChar string
	if err := db.QueryRow(`SELECT s::char(2) = s::char(3), s::char(2) = 'b'::char(3), (s::char(4))::text, (s::char(4))::varchar(5), s::char(4) FROM pg_cast_char_t WHERE _id = '2'`).Scan(&eqSame, &eqDiff, &asText, &asVarchar, &rawChar); err != nil {
		t.Fatalf("FROM-backed CHAR query: %v", err)
	}
	if !eqSame || eqDiff || asText != "ab" || asVarchar != "ab" || rawChar != "ab  " {
		t.Fatalf("FROM-backed CHAR = (%v, %v, %q, %q, %q), want (true, false, %q, %q, %q)", eqSame, eqDiff, asText, asVarchar, rawChar, "ab", "ab", "ab  ")
	}

	// DML INSERT of CHAR->TEXT strips trailing pad spaces.
	if _, err := db.Exec(`INSERT INTO pg_cast_char_t (_id, s) VALUES ('3', ('a'::char(2))::text)`); err != nil {
		t.Fatalf("INSERT CHAR->TEXT: %v", err)
	}
	var dmlS string
	if err := db.QueryRow(`SELECT s FROM pg_cast_char_t WHERE _id = '3'`).Scan(&dmlS); err != nil {
		t.Fatalf("SELECT DML CHAR->TEXT: %v", err)
	}
	if dmlS != "a" {
		t.Fatalf("DML CHAR->TEXT = %q, want %q", dmlS, "a")
	}
}

func TestPGCast_IntegerWidthBounds(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	okCases := []struct {
		query string
		want  int64
	}{
		{`SELECT '32767'::int2`, 32767},
		{`SELECT '-32768'::smallint`, -32768},
		{`SELECT int2 '32767'`, 32767},
		{`SELECT '2147483647'::int4`, 2147483647},
		{`SELECT '-2147483648'::integer`, -2147483648},
		{`SELECT int4 '2147483647'`, 2147483647},
		{`SELECT '2147483648'::int8`, 2147483648},
		{`SELECT '-2147483649'::bigint`, -2147483649},
	}
	for _, tc := range okCases {
		var got int64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.query, got, tc.want)
		}
	}

	overflowCases := []string{
		`SELECT '32768'::int2`,
		`SELECT '-32769'::int2`,
		`SELECT 32768::smallint`,
		`SELECT int2 '32768'`,
		`SELECT '2147483648'::int4`,
		`SELECT '-2147483649'::int4`,
		`SELECT 2147483648::integer`,
		`SELECT int4 '2147483648'`,
	}
	for _, q := range overflowCases {
		var dummy int64
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected overflow error, got nil (val=%d)", q, dummy)
		}
	}

	// Dynamic FROM-backed range enforcement + DML INSERT range enforcement.
	if _, err := db.Exec(`CREATE TABLE pg_cast_intw (_id TEXT PRIMARY KEY, n INT)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_intw: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_intw (_id, n) VALUES ('1', '32767'::int2)`); err != nil {
		t.Fatalf("INSERT valid int2: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_intw (_id, n) VALUES ('2', '2147483647'::int4)`); err != nil {
		t.Fatalf("INSERT valid int4: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_intw (_id, n) VALUES ('3', '2147483648'::int8)`); err != nil {
		t.Fatalf("INSERT valid int8: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_intw (_id, n) VALUES ('bad2', '32768'::int2)`); err == nil {
		t.Fatalf("INSERT 32768::int2: expected overflow error, got nil")
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_intw (_id, n) VALUES ('bad4', '2147483648'::int4)`); err == nil {
		t.Fatalf("INSERT 2147483648::int4: expected overflow error, got nil")
	}

	var gotI2, gotI4 int64
	if err := db.QueryRow(`SELECT n::int2 FROM pg_cast_intw WHERE _id = '1'`).Scan(&gotI2); err != nil || gotI2 != 32767 {
		t.Fatalf("dynamic n::int2 = (%d, %v), want (32767, nil)", gotI2, err)
	}
	if err := db.QueryRow(`SELECT n::int4 FROM pg_cast_intw WHERE _id = '2'`).Scan(&gotI4); err != nil || gotI4 != 2147483647 {
		t.Fatalf("dynamic n::int4 = (%d, %v), want (2147483647, nil)", gotI4, err)
	}
	var dummy int64
	if err := db.QueryRow(`SELECT n::int2 FROM pg_cast_intw WHERE _id = '2'`).Scan(&dummy); err == nil {
		t.Fatalf("dynamic 2147483647::int2: expected overflow error, got nil")
	}
	if err := db.QueryRow(`SELECT n::int4 FROM pg_cast_intw WHERE _id = '3'`).Scan(&dummy); err == nil {
		t.Fatalf("dynamic 2147483648::int4: expected overflow error, got nil")
	}
}

func TestPGCast_Float4PrecisionAndRange(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	okCases := []struct {
		query string
		want  float64
	}{
		{`SELECT '16777217'::float4`, 16777216},
		{`SELECT '16777217'::real`, 16777216},
		{`SELECT '16777217'::float(24)`, 16777216},
		{`SELECT 16777217::float4`, 16777216},
		{`SELECT float4 '16777217'`, 16777216},
		{`SELECT '16777217'::float(25)`, 16777217},
		{`SELECT '16777217'::float8`, 16777217},
		{`SELECT '0'::float4`, 0},
		{`SELECT '-0.0'::float4`, 0},
	}
	for _, tc := range okCases {
		var got float64
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.query, got, tc.want)
		}
	}

	errCases := []string{
		`SELECT '1e100'::float4`,
		`SELECT '-1e100'::real`,
		`SELECT '1e100'::float(24)`,
		`SELECT (1e100)::float4`,
		`SELECT '1e-50'::float4`,
		`SELECT '-1e-50'::real`,
		`SELECT (1e-50)::float4`,
		`SELECT '1.5'::float(0)`,
		`SELECT '1.5'::float(54)`,
	}
	for _, q := range errCases {
		var dummy float64
		if err := db.QueryRow(q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected range/precision error, got nil (val=%v)", q, dummy)
		}
	}

	// Dynamic FROM-backed and DML INSERT enforcement for FLOAT4.
	if _, err := db.Exec(`CREATE TABLE pg_cast_f4 (_id TEXT PRIMARY KEY, x DOUBLE, s TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE pg_cast_f4: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_f4 (_id, x, s) VALUES ('1', '16777217'::float4, '16777217')`); err != nil {
		t.Fatalf("INSERT float4: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_f4 (_id, x, s) VALUES ('2', 1e100, '1e100')`); err != nil {
		t.Fatalf("INSERT 1e100: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pg_cast_f4 (_id, x, s) VALUES ('bad', '1e100'::float4, 'x')`); err == nil {
		t.Fatalf("INSERT 1e100::float4: expected overflow error, got nil")
	}

	var storedX, dynS float64
	if err := db.QueryRow(`SELECT x, s::float4 FROM pg_cast_f4 WHERE _id = '1'`).Scan(&storedX, &dynS); err != nil {
		t.Fatalf("SELECT pg_cast_f4 row 1: %v", err)
	}
	if storedX != 16777216 || dynS != 16777216 {
		t.Fatalf("row 1 = (%v, %v), want (16777216, 16777216)", storedX, dynS)
	}
	var dummy float64
	if err := db.QueryRow(`SELECT x::float4 FROM pg_cast_f4 WHERE _id = '2'`).Scan(&dummy); err == nil {
		t.Fatalf("dynamic 1e100::float4: expected overflow error, got nil")
	}
	if err := db.QueryRow(`SELECT s::float4 FROM pg_cast_f4 WHERE _id = '2'`).Scan(&dummy); err == nil {
		t.Fatalf("dynamic string 1e100::float4: expected overflow error, got nil")
	}
}

func TestPGCast_QueryEvalCastValueUnmodifiedNumeric(t *testing.T) {
	v1, err := query.EvalCastValue(query.StringValue("16777217"), "NUMERIC", nil)
	if err != nil {
		t.Fatalf("EvalCastValue(16777217, NUMERIC): %v", err)
	}
	if v1.Kind != query.KindFloat64 || v1.F64 != 16777217 {
		t.Fatalf("EvalCastValue(16777217, NUMERIC) = (%v, %v), want (KindFloat64, 16777217)", v1.Kind, v1.F64)
	}

	v2, err := query.EvalCastValue(query.StringValue("1e100"), "DECIMAL", nil)
	if err != nil {
		t.Fatalf("EvalCastValue(1e100, DECIMAL): %v", err)
	}
	if v2.Kind != query.KindFloat64 || v2.F64 != 1e100 {
		t.Fatalf("EvalCastValue(1e100, DECIMAL) = (%v, %v), want (KindFloat64, 1e100)", v2.Kind, v2.F64)
	}

	if _, err := query.EvalCastValue(query.StringValue("1"), "NUMERIC(1000000,0)", nil); err == nil {
		t.Fatalf("EvalCastValue(1, NUMERIC(1000000,0)): expected precision bound error, got nil")
	}
	if _, err := query.EvalCastValue(query.StringValue("1"), "NUMERIC(1001,0)", nil); err == nil {
		t.Fatalf("EvalCastValue(1, NUMERIC(1001,0)): expected precision bound error, got nil")
	}
}
