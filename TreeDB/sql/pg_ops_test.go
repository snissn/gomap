package sql_test

import (
	stdsql "database/sql"
	"math"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestPGOps_BitwiseInt64AndUint64(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	intCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT 6 & 3`, 2},
		{`SELECT 6 | 3`, 7},
		{`SELECT 6 # 3`, 5},
		{`SELECT ~0`, -1},
		{`SELECT ~5`, -6},
		{`SELECT ~~5`, 5},
		{`SELECT ~(-1)`, 0},
		{`SELECT 1 << 0`, 1},
		{`SELECT 1 << 4`, 16},
		{`SELECT 1 << 62`, int64(1) << 62},
		{`SELECT 1 << 63`, math.MinInt64},
		{`SELECT 16 >> 2`, 4},
		{`SELECT -8 >> 2`, -2},
		{`SELECT -1 >> 63`, -1},
		// Exact 64-bit precision above 2^53 (float64 would lose low bits).
		{`SELECT 9007199254740993 & 1`, 1},
		{`SELECT 9007199254740993 | 2`, 9007199254740995},
		{`SELECT 9007199254740993 # 1`, 9007199254740992},
		{`SELECT 9223372036854775807 & 9223372036854775806`, 9223372036854775806},
		{`SELECT ~9223372036854775807`, math.MinInt64},
	}
	for _, tc := range intCases {
		var got int64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.sql, got, tc.want)
		}
	}

	// Direct query.CompileExpr tests for exact KindUint64 and mixed int64/uint64 bitwise ops.
	u64High := uint64(1)<<63 | uint64(5) // 9223372036854775813
	u64Max := uint64(math.MaxUint64)
	exprCases := []struct {
		name string
		expr *query.Expr
		want query.Value
	}{
		{
			name: "uint64_and",
			expr: query.Bin(query.OpBitAnd, query.Lit(query.Uint64Value(u64High)), query.Lit(query.Uint64Value(7))),
			want: query.Uint64Value(5),
		},
		{
			name: "uint64_or",
			expr: query.Bin(query.OpBitOr, query.Lit(query.Uint64Value(u64High)), query.Lit(query.Uint64Value(2))),
			want: query.Uint64Value(u64High | 2),
		},
		{
			name: "uint64_xor",
			expr: query.Bin(query.OpBitXor, query.Lit(query.Uint64Value(u64Max)), query.Lit(query.Uint64Value(1))),
			want: query.Uint64Value(u64Max ^ 1),
		},
		{
			name: "uint64_not",
			expr: &query.Expr{Kind: query.ExprUnary, UnOp: query.OpBitNot, Child: query.Lit(query.Uint64Value(0))},
			want: query.Uint64Value(u64Max),
		},
		{
			name: "uint64_shl",
			expr: query.Bin(query.OpBitShiftLeft, query.Lit(query.Uint64Value(1)), query.Lit(query.Int64Value(63))),
			want: query.Uint64Value(uint64(1) << 63),
		},
		{
			name: "uint64_shr",
			expr: query.Bin(query.OpBitShiftRight, query.Lit(query.Uint64Value(u64Max)), query.Lit(query.Uint64Value(1))),
			want: query.Uint64Value(u64Max >> 1),
		},
		{
			name: "mixed_uint64_int64_or",
			expr: query.Bin(query.OpBitOr, query.Lit(query.Uint64Value(uint64(1)<<63)), query.Lit(query.Int64Value(3))),
			want: query.Uint64Value((uint64(1) << 63) | 3),
		},
		{
			name: "mixed_int64_uint64_and",
			expr: query.Bin(query.OpBitAnd, query.Lit(query.Int64Value(7)), query.Lit(query.Uint64Value(u64High))),
			want: query.Uint64Value(5),
		},
	}
	for _, tc := range exprCases {
		ce, err := query.CompileExpr(tc.expr, func(string) int { return -1 }, nil)
		if err != nil {
			t.Fatalf("%s: CompileExpr err: %v", tc.name, err)
		}
		got, err := ce.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
		if err != nil {
			t.Fatalf("%s: Eval err: %v", tc.name, err)
		}
		if got.Kind != tc.want.Kind || got.U64 != tc.want.U64 || got.I64 != tc.want.I64 {
			t.Fatalf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}

	// Shift out-of-range and non-integer bitwise errors must fail cleanly without panic.
	errCases := []string{
		`SELECT 1 << -1`,
		`SELECT 1 >> -1`,
		`SELECT 1 << 64`,
		`SELECT 1 >> 64`,
		`SELECT 1.5 & 2`,
		`SELECT ~1.5`,
		`SELECT 'abc' | 1`,
	}
	for _, q := range errCases {
		var v any
		if err := db.QueryRow(q).Scan(&v); err == nil {
			t.Fatalf("%s: expected error, got %v", q, v)
		}
	}
}

func TestPGOps_PowerAndPrecedence(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	floatCases := []struct {
		sql  string
		want float64
	}{
		{`SELECT 2 ^ 10`, 1024},
		{`SELECT 9 ^ 0.5`, 3},
		{`SELECT 2 * 3 ^ 2`, 18},     // ^ higher than *
		{`SELECT 2 ^ 3 ^ 2`, 64},     // ^ left-associative in PG
		{`SELECT 2 ^ -3`, 0.125},     // unary minus on RHS of ^
		{`SELECT -2 ^ 2`, 4},         // PG unary minus binds tighter than ^
		{`SELECT 10 / 2 ^ 2`, 2.5},   // ^ higher than /
		{`SELECT 1 + 2 * 3 ^ 2`, 19}, // full arithmetic hierarchy
	}
	for _, tc := range floatCases {
		var got float64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.sql, err)
		}
		if math.IsNaN(got) || math.Abs(got-tc.want) > 1e-9 {
			t.Fatalf("%s: got %v, want %v", tc.sql, got, tc.want)
		}
	}

	// Precedence of bitwise, additive, concat, and comparisons.
	intCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT 1 + 2 | 4`, 7},  // + higher than |
		{`SELECT 1 << 2 + 1`, 8}, // + higher than <<
		{`SELECT 1 + 2 & 3`, 3},  // + higher than &
		{`SELECT 1 & ~2`, 1},     // unary ~ higher than &
		{`SELECT ~1 & 3`, 2},     // unary ~ higher than &
		{`SELECT 1 | 2 & 3`, 3},  // PG left-associative bitwise ops
		{`SELECT 1 | 2 & 0`, 0},  // PG same-precedence left-to-right: (1|2)&0 = 0
		{`SELECT 1 + ~0`, 0},     // prefix ~ on RHS of +
		{`SELECT ~1 + 2`, -4},    // PG prefix ~ below +: ~(1 + 2) = -4
		{`SELECT ~1 * 2`, -3},    // PG prefix ~ below *: ~(1 * 2) = -3
		{`SELECT ~'1'::int`, -2}, // :: higher than unary ~
	}
	for _, tc := range intCases {
		var got int64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.sql, got, tc.want)
		}
	}

	boolCases := []struct {
		sql  string
		want bool
	}{
		{`SELECT 5 & 1 = 1`, true},
		{`SELECT 1 << 3 = 8`, true},
		{`SELECT 1 << 3 > 7`, true},
		{`SELECT 1 << 3 <= 8`, true},
		{`SELECT 1 << 3 <> 7`, true},
		{`SELECT 'a' || 'b' = 'ab'`, true},
		{`SELECT 'a' || 'b' ~ '^ab$'`, true},
		{`SELECT 'abc' ~ '^a' = true`, true},
		{`SELECT NOT 'abc' ~ '^z'`, true},
	}
	for _, tc := range boolCases {
		var got bool
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.sql, got, tc.want)
		}
	}

	// Power error cases.
	for _, q := range []string{`SELECT 0 ^ -1`, `SELECT (-2) ^ 0.5`} {
		var v any
		if err := db.QueryRow(q).Scan(&v); err == nil {
			t.Fatalf("%s: expected error, got %v", q, v)
		}
	}
}

func TestPGOps_ConcatVsBitwiseOrAndJSON(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	var s string
	if err := db.QueryRow(`SELECT 'hello' || ' ' || 'world'`).Scan(&s); err != nil {
		t.Fatalf("concat err: %v", err)
	}
	if s != "hello world" {
		t.Fatalf("got %q, want %q", s, "hello world")
	}

	// PG places regex (~) and concat (||) in the same left-associative tier:
	// 'a' ~ 'a' || 'b' parses as ('a' ~ 'a') || 'b' -> "trueb".
	if err := db.QueryRow(`SELECT 'a' ~ 'a' || 'b'`).Scan(&s); err != nil {
		t.Fatalf("regex+concat precedence err: %v", err)
	}
	if s != "trueb" {
		t.Fatalf("SELECT 'a' ~ 'a' || 'b': got %q, want %q", s, "trueb")
	}

	// Fixed-length CHAR loses trailing pad spaces in ||, while TEXT preserves trailing spaces.
	if err := db.QueryRow(`SELECT 'x'::char(3) || 'y'`).Scan(&s); err != nil {
		t.Fatalf("char concat err: %v", err)
	}
	if s != "xy" {
		t.Fatalf("SELECT 'x'::char(3) || 'y': got %q, want %q", s, "xy")
	}
	if err := db.QueryRow(`SELECT 'x  '::text || 'y'`).Scan(&s); err != nil {
		t.Fatalf("text concat err: %v", err)
	}
	if s != "x  y" {
		t.Fatalf("SELECT 'x  '::text || 'y': got %q, want %q", s, "x  y")
	}

	var bitOr int64
	if err := db.QueryRow(`SELECT 4 | 2 | 1`).Scan(&bitOr); err != nil {
		t.Fatalf("bitwise or err: %v", err)
	}
	if bitOr != 7 {
		t.Fatalf("got %d, want 7", bitOr)
	}

	// Ensure -> / ->> JSON operators and < / <= / <> / > / >= remain intact.
	if _, err := db.Exec(`CREATE TABLE jdocs (id INT, payload JSONB)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO jdocs (id, payload) VALUES (1, '{"a":{"b":"ok"}}')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var gotJSON string
	if err := db.QueryRow(`SELECT payload->'a'->>'b' FROM jdocs WHERE id >= 1 AND id <= 1 AND id <> 2`).Scan(&gotJSON); err != nil {
		t.Fatalf("json query err: %v", err)
	}
	if gotJSON != "ok" {
		t.Fatalf("got %q, want %q", gotJSON, "ok")
	}
}

func TestPGOps_POSIXRegex(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	boolCases := []struct {
		sql  string
		want bool
	}{
		{`SELECT 'foobar' ~ '^foo'`, true},
		{`SELECT 'foobar' ~ '^FOO'`, false},
		{`SELECT 'foobar' ~* '^FOO'`, true},
		{`SELECT 'foobar' !~ '^FOO'`, true},
		{`SELECT 'foobar' !~ '^foo'`, false},
		{`SELECT 'foobar' !~* '^FOO'`, false},
		{`SELECT 'foobar' !~* '^BAZ'`, true},
		{`SELECT 'abc123' ~ '[0-9]+' AND 'ABC' ~* 'abc'`, true},
		// PG default non-newline-sensitive mode: '.' matches '\n'.
		{"SELECT 'a\nb' ~ 'a.b'", true},
		{"SELECT 'A\nB' ~* 'a.b'", true},
		{"SELECT 'a\nb' !~ 'a.b'", false},
		{"SELECT 'A\nB' !~* 'a.b'", false},
	}
	for _, tc := range boolCases {
		var got bool
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.sql, got, tc.want)
		}
	}

	// Table-backed regex filtering and dynamic column pattern.
	if _, err := db.Exec(`CREATE TABLE words (id INT, word TEXT, pat TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO words (id, word, pat) VALUES (1, 'Alpha', '^alp'), (2, 'beta', '^bet'), (3, 'Gamma', '^gam')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM words WHERE word ~* pat`).Scan(&cnt); err != nil {
		t.Fatalf("dynamic regex query err: %v", err)
	}
	if cnt != 3 {
		t.Fatalf("got %d, want 3", cnt)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM words WHERE word ~ pat`).Scan(&cnt); err != nil {
		t.Fatalf("case-sensitive dynamic regex query err: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("got %d, want 1", cnt)
	}

	// Invalid regex pattern and oversized pattern (> 4096 bytes) must error cleanly.
	var v any
	if err := db.QueryRow(`SELECT 'abc' ~ '['`).Scan(&v); err == nil {
		t.Fatalf("expected invalid regex error, got %v", v)
	}
	longPat := strings.Repeat("a", 5000)
	if err := db.QueryRow(`SELECT 'aaa' ~ $1`, longPat).Scan(&v); err == nil {
		t.Fatalf("expected oversized regex pattern error, got %v", v)
	}
}

func TestPGOps_NullPropagation(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	nullCases := []string{
		`SELECT NULL & 1`,
		`SELECT 1 & NULL`,
		`SELECT NULL | 1`,
		`SELECT 1 | NULL`,
		`SELECT NULL # 1`,
		`SELECT 1 # NULL`,
		`SELECT ~NULL`,
		`SELECT NULL << 1`,
		`SELECT 1 << NULL`,
		`SELECT NULL >> 1`,
		`SELECT 1 >> NULL`,
		`SELECT NULL ^ 2`,
		`SELECT 2 ^ NULL`,
		`SELECT 'a' || NULL`,
		`SELECT NULL || 'a'`,
		`SELECT NULL ~ 'a'`,
		`SELECT 'a' ~ NULL`,
		`SELECT NULL ~ '['`,
		`SELECT 'a' ~* NULL`,
		`SELECT 'a' !~ NULL`,
		`SELECT 'a' !~* NULL`,
	}
	for _, q := range nullCases {
		var got stdsql.NullString
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", q, err)
		}
		if got.Valid {
			t.Fatalf("%s: expected NULL, got %q", q, got.String)
		}
	}
}

func TestPGOps_ParenthesizedSelect(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	var got int64
	if err := db.QueryRow(`(SELECT 1)`).Scan(&got); err != nil {
		t.Fatalf("(SELECT 1): %v", err)
	}
	if got != 1 {
		t.Fatalf("(SELECT 1): got %d, want 1", got)
	}

	if err := db.QueryRow(`((SELECT 42))`).Scan(&got); err != nil {
		t.Fatalf("((SELECT 42)): %v", err)
	}
	if got != 42 {
		t.Fatalf("((SELECT 42)): got %d, want 42", got)
	}

	if err := db.QueryRow(`(SELECT 1) ORDER BY 1 LIMIT 1`).Scan(&got); err != nil {
		t.Fatalf("(SELECT 1) ORDER BY 1 LIMIT 1: %v", err)
	}
	if got != 1 {
		t.Fatalf("(SELECT 1) ORDER BY 1 LIMIT 1: got %d, want 1", got)
	}

	if err := db.QueryRow(`WITH c AS (SELECT 10 AS v) (SELECT v FROM c)`).Scan(&got); err != nil {
		t.Fatalf("WITH ... (SELECT ...): %v", err)
	}
	if got != 10 {
		t.Fatalf("WITH ... (SELECT ...): got %d, want 10", got)
	}

	// Nested WITH inside parenthesized SELECT must preserve both outer and inner CTE scopes.
	if err := db.QueryRow(`WITH a AS (SELECT 1 AS x) (WITH b AS (SELECT 2 AS y) SELECT y FROM b)`).Scan(&got); err != nil {
		t.Fatalf("nested WITH ... (WITH ... SELECT ...): %v", err)
	}
	if got != 2 {
		t.Fatalf("nested WITH: got %d, want 2", got)
	}

	if err := db.QueryRow(`SELECT n FROM ((SELECT 7 AS n)) AS sub`).Scan(&got); err != nil {
		t.Fatalf("FROM ((SELECT ...)): %v", err)
	}
	if got != 7 {
		t.Fatalf("FROM ((SELECT ...)): got %d, want 7", got)
	}

	// Table-backed parenthesized SELECT with outer ORDER BY / LIMIT / OFFSET.
	if _, err := db.Exec(`CREATE TABLE pnums (a INT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pnums (a) VALUES (3), (1), (4), (2)`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	rows, err := db.Query(`(SELECT a FROM pnums) ORDER BY a DESC LIMIT 2 OFFSET 1`)
	if err != nil {
		t.Fatalf("paren table query: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var vals []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		vals = append(vals, v)
	}
	if len(vals) != 2 || vals[0] != 3 || vals[1] != 2 {
		t.Fatalf("got %v, want [3 2]", vals)
	}

	// Inner LIMIT followed by outer ORDER BY DESC LIMIT 2: inner takes [1, 2, 3], outer returns [3, 2].
	rows2, err := db.Query(`(SELECT a FROM pnums ORDER BY a ASC LIMIT 3) ORDER BY a DESC LIMIT 2`)
	if err != nil {
		t.Fatalf("nested limit paren query: %v", err)
	}
	defer func() { _ = rows2.Close() }()
	var vals2 []int64
	for rows2.Next() {
		var v int64
		if err := rows2.Scan(&v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		vals2 = append(vals2, v)
	}
	if len(vals2) != 2 || vals2[0] != 3 || vals2[1] != 2 {
		t.Fatalf("got %v, want [3 2]", vals2)
	}

	// EXPLAIN (SELECT ...) must parse and execute without misinterpreting (SELECT ...) as EXPLAIN options.
	expRows, err := db.Query(`EXPLAIN (SELECT a FROM pnums)`)
	if err != nil {
		t.Fatalf("EXPLAIN (SELECT ...): %v", err)
	}
	defer func() { _ = expRows.Close() }()
	if !expRows.Next() {
		t.Fatalf("expected at least one EXPLAIN row")
	}
	if err := expRows.Err(); err != nil {
		t.Fatalf("EXPLAIN rows err: %v", err)
	}

	// Outer ORDER BY introducing a window function or scalar subquery must recompute HasExtended.
	winRows, err := db.Query(`(SELECT a FROM pnums) ORDER BY ROW_NUMBER() OVER (ORDER BY a DESC)`)
	if err != nil {
		t.Fatalf("paren SELECT with outer window ORDER BY: %v", err)
	}
	defer func() { _ = winRows.Close() }()
	var winVals []int64
	for winRows.Next() {
		var v int64
		if err := winRows.Scan(&v); err != nil {
			t.Fatalf("scan window row: %v", err)
		}
		winVals = append(winVals, v)
	}
	if len(winVals) != 4 || winVals[0] != 4 || winVals[1] != 3 || winVals[2] != 2 || winVals[3] != 1 {
		t.Fatalf("outer window ORDER BY got %v, want [4 3 2 1]", winVals)
	}

	subRows, err := db.Query(`(SELECT a FROM pnums) ORDER BY (SELECT 1), a ASC`)
	if err != nil {
		t.Fatalf("paren SELECT with outer scalar subquery ORDER BY: %v", err)
	}
	defer func() { _ = subRows.Close() }()
	var subVals []int64
	for subRows.Next() {
		var v int64
		if err := subRows.Scan(&v); err != nil {
			t.Fatalf("scan subquery row: %v", err)
		}
		subVals = append(subVals, v)
	}
	if len(subVals) != 4 || subVals[0] != 1 || subVals[3] != 4 {
		t.Fatalf("outer scalar subquery ORDER BY got %v, want [1 2 3 4]", subVals)
	}
}
