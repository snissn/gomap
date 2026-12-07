package sql_test

import (
	"context"
	stdsql "database/sql"
	"math"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestPGScalarFuncs_StaticMath(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	floatCases := []struct {
		sql  string
		want float64
		tol  float64
	}{
		{`SELECT abs(-42.5)`, 42.5, 1e-9},
		{`SELECT ceil(1.2)`, 2, 1e-9},
		{`SELECT ceiling(-1.2)`, -1, 1e-9},
		{`SELECT floor(1.8)`, 1, 1e-9},
		{`SELECT floor(-1.2)`, -2, 1e-9},
		{`SELECT round(2.5)`, 3, 1e-9},
		{`SELECT round(3.14159, 2)`, 3.14, 1e-9},
		{`SELECT round(1234.5, -2)`, 1200, 1e-9},
		{`SELECT trunc(3.9)`, 3, 1e-9},
		{`SELECT trunc(-3.9)`, -3, 1e-9},
		{`SELECT trunc(3.14159, 2)`, 3.14, 1e-9},
		{`SELECT trunc(1234.5, -2)`, 1200, 1e-9},
		{`SELECT mod(10.5, 3)`, 1.5, 1e-9},
		{`SELECT power(2, 10)`, 1024, 1e-9},
		{`SELECT pow(9, 0.5)`, 3, 1e-9},
		{`SELECT sqrt(16)`, 4, 1e-9},
		{`SELECT sign(-8.4)`, -1, 1e-9},
		{`SELECT sign(0.0)`, 0, 1e-9},
		{`SELECT sign(8.4)`, 1, 1e-9},
		{`SELECT ln(exp(1))`, 1, 1e-9},
		{`SELECT log(1000)`, 3, 1e-9},
		{`SELECT log(2, 8)`, 3, 1e-9},
		{`SELECT exp(0)`, 1, 1e-9},
		{`SELECT pi()`, math.Pi, 1e-12},
		{`SELECT degrees(pi())`, 180, 1e-9},
		{`SELECT radians(180)`, math.Pi, 1e-9},
		{`SELECT sin(0)`, 0, 1e-9},
		{`SELECT cos(0)`, 1, 1e-9},
		{`SELECT tan(0)`, 0, 1e-9},
	}
	for _, tc := range floatCases {
		var got float64
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.sql, err)
		}
		if math.Abs(got-tc.want) > tc.tol {
			t.Fatalf("%s: got %v, want %v (tol %v)", tc.sql, got, tc.want, tc.tol)
		}
	}

	intCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT abs(-42)`, 42},
		{`SELECT ceil(7)`, 7},
		{`SELECT floor(7)`, 7},
		{`SELECT mod(10, 3)`, 1},
		{`SELECT mod(-10, 3)`, -1},
		{`SELECT div(10, 3)`, 3},
		{`SELECT div(-10, 3)`, -3},
		{`SELECT div(9.9, 2)`, 4},
		{`SELECT sign(-5)`, -1},
		{`SELECT sign(0)`, 0},
		{`SELECT sign(5)`, 1},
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

	// NULL propagation for math functions.
	nullCases := []string{
		`SELECT abs(NULL)`,
		`SELECT ceil(NULL)`,
		`SELECT ceiling(NULL)`,
		`SELECT floor(NULL)`,
		`SELECT round(NULL)`,
		`SELECT round(1.23, NULL)`,
		`SELECT trunc(NULL)`,
		`SELECT trunc(1.23, NULL)`,
		`SELECT mod(10, NULL)`,
		`SELECT mod(NULL, 3)`,
		`SELECT div(10, NULL)`,
		`SELECT power(2, NULL)`,
		`SELECT sqrt(NULL)`,
		`SELECT sign(NULL)`,
		`SELECT ln(NULL)`,
		`SELECT log(NULL)`,
		`SELECT log(2, NULL)`,
		`SELECT log(NULL, 8)`,
		`SELECT exp(NULL)`,
		`SELECT degrees(NULL)`,
		`SELECT radians(NULL)`,
		`SELECT sin(NULL)`,
		`SELECT cos(NULL)`,
		`SELECT tan(NULL)`,
	}
	for _, q := range nullCases {
		var got stdsql.NullFloat64
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", q, err)
		}
		if got.Valid {
			t.Fatalf("%s: got %v, want NULL", q, got.Float64)
		}
	}
}

func TestPGScalarFuncs_StaticString(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	strCases := []struct {
		sql  string
		want string
	}{
		{`SELECT concat('a', NULL, 'b', 3)`, "ab3"},
		{`SELECT concat(NULL, NULL)`, ""},
		{`SELECT concat_ws(',', 'a', NULL, 'b', 'c')`, "a,b,c"},
		{`SELECT concat_ws('-', 'only')`, "only"},
		{`SELECT lpad('hi', 5, 'xy')`, "xyxhi"},
		{`SELECT lpad('hi', 5)`, "   hi"},
		{`SELECT lpad('hello', 3, 'x')`, "hel"},
		{`SELECT lpad('hi', 5, '')`, "hi"},
		{`SELECT lpad('hi', 0, 'x')`, ""},
		{`SELECT rpad('hi', 5, 'xy')`, "hixyx"},
		{`SELECT rpad('hi', 5)`, "hi   "},
		{`SELECT rpad('hello', 3, 'x')`, "hel"},
		{`SELECT repeat('ab', 3)`, "ababab"},
		{`SELECT repeat('ab', 0)`, ""},
		{`SELECT repeat('ab', -2)`, ""},
		{`SELECT reverse('hello')`, "olleh"},
		{`SELECT reverse('héllo')`, "olléh"},
		{`SELECT split_part('a,b,c', ',', 2)`, "b"},
		{`SELECT split_part('a,b,c', ',', -1)`, "c"},
		{`SELECT split_part('a,b,c', ',', 5)`, ""},
		{`SELECT split_part('abc', '', 1)`, "abc"},
		{`SELECT initcap('hi THOMAS, 123abc')`, "Hi Thomas, 123abc"},
		{`SELECT btrim('  hello  ')`, "hello"},
		{`SELECT btrim('xyxtrimyyx', 'xyz')`, "trim"},
		{`SELECT ltrim('  hello  ')`, "hello  "},
		{`SELECT ltrim('zzzytest', 'xyz')`, "test"},
		{`SELECT rtrim('  hello  ')`, "  hello"},
		{`SELECT rtrim('testxxzx', 'xyz')`, "test"},
		{`SELECT chr(65)`, "A"},
		{`SELECT chr(937)`, "Ω"},
		{`SELECT md5('abc')`, "900150983cd24fb0d6963f7d28e17f72"},
		{`SELECT md5('')`, "d41d8cd98f00b204e9800998ecf8427e"},
	}
	for _, tc := range strCases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.sql, got, tc.want)
		}
	}

	intCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT strpos('high', 'ig')`, 2},
		{`SELECT strpos('high', 'z')`, 0},
		{`SELECT strpos('héllo', 'l')`, 3},
		{`SELECT strpos('abc', '')`, 1},
		{`SELECT ascii('A')`, 65},
		{`SELECT ascii('Ω')`, 937},
		{`SELECT ascii('')`, 0},
		{`SELECT octet_length('héllo')`, 6},
		{`SELECT char_length('héllo')`, 5},
		{`SELECT character_length('héllo')`, 5},
		{`SELECT bit_length('abc')`, 24},
		{`SELECT bit_length('héllo')`, 48},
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

	// NULL propagation for string functions.
	nullCases := []string{
		`SELECT concat_ws(NULL, 'a', 'b')`,
		`SELECT lpad(NULL, 5, 'x')`,
		`SELECT lpad('hi', NULL, 'x')`,
		`SELECT lpad('hi', 5, NULL)`,
		`SELECT rpad('hi', 5, NULL)`,
		`SELECT repeat(NULL, 3)`,
		`SELECT repeat('a', NULL)`,
		`SELECT reverse(NULL)`,
		`SELECT strpos(NULL, 'a')`,
		`SELECT strpos('a', NULL)`,
		`SELECT split_part(NULL, ',', 1)`,
		`SELECT split_part('a,b', ',', NULL)`,
		`SELECT initcap(NULL)`,
		`SELECT btrim(NULL)`,
		`SELECT ltrim('abc', NULL)`,
		`SELECT rtrim(NULL, 'a')`,
		`SELECT ascii(NULL)`,
		`SELECT chr(NULL)`,
		`SELECT md5(NULL)`,
		`SELECT octet_length(NULL)`,
		`SELECT char_length(NULL)`,
		`SELECT character_length(NULL)`,
		`SELECT bit_length(NULL)`,
	}
	for _, q := range nullCases {
		var got stdsql.NullString
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", q, err)
		}
		if got.Valid {
			t.Fatalf("%s: got %q, want NULL", q, got.String)
		}
	}
}

func TestPGScalarFuncs_QueryExprLeftRightReplace(t *testing.T) {
	arena := query.NewByteArena(1 << 20)
	resolve := func(string) int { return -1 }

	cases := []struct {
		name string
		expr *query.Expr
		want query.Value
	}{
		{"left_pos", query.Call("left", query.Lit(query.StringValue("abcde")), query.Lit(query.Int64Value(2))), query.StringValue("ab")},
		{"left_neg", query.Call("LEFT", query.Lit(query.StringValue("abcde")), query.Lit(query.Int64Value(-2))), query.StringValue("abc")},
		{"left_neg_over", query.Call("left", query.Lit(query.StringValue("abc")), query.Lit(query.Int64Value(-10))), query.StringValue("")},
		{"left_utf8", query.Call("left", query.Lit(query.StringValue("héllo")), query.Lit(query.Int64Value(2))), query.StringValue("hé")},
		{"left_null", query.Call("left", query.Lit(query.NullValue()), query.Lit(query.Int64Value(2))), query.NullValue()},
		{"right_pos", query.Call("right", query.Lit(query.StringValue("abcde")), query.Lit(query.Int64Value(2))), query.StringValue("de")},
		{"right_neg", query.Call("RIGHT", query.Lit(query.StringValue("abcde")), query.Lit(query.Int64Value(-2))), query.StringValue("cde")},
		{"right_neg_over", query.Call("right", query.Lit(query.StringValue("abc")), query.Lit(query.Int64Value(-10))), query.StringValue("")},
		{"right_utf8", query.Call("right", query.Lit(query.StringValue("héllo")), query.Lit(query.Int64Value(4))), query.StringValue("éllo")},
		{"right_null", query.Call("right", query.Lit(query.StringValue("abc")), query.Lit(query.NullValue())), query.NullValue()},
		{"replace_basic", query.Call("replace", query.Lit(query.StringValue("abcdefabcdef")), query.Lit(query.StringValue("cd")), query.Lit(query.StringValue("XX"))), query.StringValue("abXXefabXXef")},
		{"replace_empty_from", query.Call("REPLACE", query.Lit(query.StringValue("abc")), query.Lit(query.StringValue("")), query.Lit(query.StringValue("X"))), query.StringValue("abc")},
		{"replace_null", query.Call("replace", query.Lit(query.StringValue("abc")), query.Lit(query.NullValue()), query.Lit(query.StringValue("X"))), query.NullValue()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ce, err := query.CompileExpr(tc.expr, resolve, nil)
			if err != nil {
				t.Fatalf("compile %s: %v", tc.name, err)
			}
			got, err := ce.Eval(nil, query.RowMeta{}, arena, query.NullSemanticsSQL)
			if err != nil {
				t.Fatalf("eval %s: %v", tc.name, err)
			}
			if !query.ValuesEqualForGroup(got, tc.want, query.NullSemanticsSQL) {
				t.Fatalf("%s: got %+v, want %+v", tc.name, got, tc.want)
			}
		})
	}
}

func TestPGScalarFuncs_NullComparisonAndSessionInfo(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// NULLIF, GREATEST, LEAST
	var n1 stdsql.NullInt64
	if err := db.QueryRow(`SELECT nullif(5, 5)`).Scan(&n1); err != nil || n1.Valid {
		t.Fatalf("nullif(5, 5): got (%+v, %v), want NULL", n1, err)
	}
	if err := db.QueryRow(`SELECT nullif(5, 6)`).Scan(&n1); err != nil || !n1.Valid || n1.Int64 != 5 {
		t.Fatalf("nullif(5, 6): got (%+v, %v), want 5", n1, err)
	}
	if err := db.QueryRow(`SELECT nullif(5, NULL)`).Scan(&n1); err != nil || !n1.Valid || n1.Int64 != 5 {
		t.Fatalf("nullif(5, NULL): got (%+v, %v), want 5", n1, err)
	}
	if err := db.QueryRow(`SELECT nullif(NULL, 5)`).Scan(&n1); err != nil || n1.Valid {
		t.Fatalf("nullif(NULL, 5): got (%+v, %v), want NULL", n1, err)
	}

	if err := db.QueryRow(`SELECT greatest(1, NULL, 9, 3)`).Scan(&n1); err != nil || !n1.Valid || n1.Int64 != 9 {
		t.Fatalf("greatest(1, NULL, 9, 3): got (%+v, %v), want 9", n1, err)
	}
	if err := db.QueryRow(`SELECT least(1, NULL, 9, -3)`).Scan(&n1); err != nil || !n1.Valid || n1.Int64 != -3 {
		t.Fatalf("least(1, NULL, 9, -3): got (%+v, %v), want -3", n1, err)
	}
	if err := db.QueryRow(`SELECT greatest(NULL, NULL)`).Scan(&n1); err != nil || n1.Valid {
		t.Fatalf("greatest(NULL, NULL): got (%+v, %v), want NULL", n1, err)
	}
	if err := db.QueryRow(`SELECT least(NULL, NULL)`).Scan(&n1); err != nil || n1.Valid {
		t.Fatalf("least(NULL, NULL): got (%+v, %v), want NULL", n1, err)
	}

	// Session & type info
	sessionCases := []struct {
		sql  string
		want string
	}{
		{`SELECT version()`, "PostgreSQL 17.0 (TreeDB)"},
		{`SELECT current_database()`, "postgres"},
		{`SELECT current_schema()`, "public"},
		{`SELECT current_user()`, "postgres"},
		{`SELECT session_user()`, "postgres"},
		{`SELECT pg_typeof(42)`, "bigint"},
		{`SELECT pg_typeof(3.14)`, "double precision"},
		{`SELECT pg_typeof(true)`, "boolean"},
		{`SELECT pg_typeof('hello')`, "text"},
		{`SELECT pg_typeof(NULL)`, "unknown"},
	}
	for _, tc := range sessionCases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.sql, got, tc.want)
		}
	}
}

func TestPGScalarFuncs_FromTableDynamic(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE scalar_t (id INT PRIMARY KEY, x DOUBLE, label TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO scalar_t (id, x, label) VALUES (1, -2.7, '  hello world  '), (2, 16.0, 'foo,bar,baz'), (3, NULL, NULL)`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	rows, err := db.Query(`
		SELECT
			id,
			abs(x),
			ceil(x),
			floor(x),
			trunc(x),
			initcap(btrim(label)),
			concat_ws(':', id, label),
			greatest(x, 0),
			pg_typeof(label),
			current_schema()
		FROM scalar_t
		ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type row struct {
		id     int64
		absX   stdsql.NullFloat64
		ceilX  stdsql.NullFloat64
		floorX stdsql.NullFloat64
		truncX stdsql.NullFloat64
		clean  stdsql.NullString
		joined string
		gr     stdsql.NullFloat64
		typ    string
		schema string
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.absX, &r.ceilX, &r.floorX, &r.truncX, &r.clean, &r.joined, &r.gr, &r.typ, &r.schema); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d rows, want 3", len(got))
	}

	// Row 1: x=-2.7, label='  hello world  '
	if !got[0].absX.Valid || math.Abs(got[0].absX.Float64-2.7) > 1e-9 ||
		got[0].ceilX.Float64 != -2 || got[0].floorX.Float64 != -3 || got[0].truncX.Float64 != -2 ||
		!got[0].clean.Valid || got[0].clean.String != "Hello World" ||
		got[0].joined != "1:  hello world  " ||
		got[0].gr.Float64 != 0 || got[0].typ != "text" || got[0].schema != "public" {
		t.Fatalf("row 1 mismatch: %+v", got[0])
	}

	// Row 2: x=16.0, label='foo,bar,baz'
	if !got[1].absX.Valid || got[1].absX.Float64 != 16 ||
		got[1].clean.String != "Foo,Bar,Baz" ||
		got[1].gr.Float64 != 16 || got[1].typ != "text" {
		t.Fatalf("row 2 mismatch: %+v", got[1])
	}

	// Row 3: x=NULL, label=NULL
	if got[2].absX.Valid || got[2].ceilX.Valid || got[2].clean.Valid ||
		got[2].joined != "3" || !got[2].gr.Valid || got[2].gr.Float64 != 0 ||
		got[2].typ != "unknown" {
		t.Fatalf("row 3 mismatch: %+v", got[2])
	}

	// WHERE predicate using scalar functions
	var matchedID int64
	if err := db.QueryRow(`SELECT id FROM scalar_t WHERE split_part(label, ',', 2) = 'bar' AND sqrt(x) = 4`).Scan(&matchedID); err != nil {
		t.Fatalf("WHERE query: %v", err)
	}
	if matchedID != 2 {
		t.Fatalf("WHERE matched id=%d, want 2", matchedID)
	}
}

func TestPGScalarFuncs_EdgeAndErrorCases(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	errCases := []string{
		`SELECT mod(10, 0)`,
		`SELECT mod(10.5, 0)`,
		`SELECT div(10, 0)`,
		`SELECT div(10.5, 0)`,
		`SELECT sqrt(-1)`,
		`SELECT ln(0)`,
		`SELECT ln(-5)`,
		`SELECT log(0)`,
		`SELECT log(-10)`,
		`SELECT log(1, 10)`,
		`SELECT log(0, 10)`,
		`SELECT log(-2, 8)`,
		`SELECT power(0, -1)`,
		`SELECT power(-2, 0.5)`,
		`SELECT split_part('a,b', ',', 0)`,
		`SELECT chr(0)`,
		`SELECT chr(-1)`,
		`SELECT chr(99999999)`,
		`SELECT repeat('a', 20000000)`,
		`SELECT lpad('a', 20000000, 'x')`,
		`SELECT rpad('a', 20000000, 'x')`,
		`SELECT lpad('a', 5000000, '😀')`,
		`SELECT rpad('a', 5000000, '😀')`,
	}
	for _, q := range errCases {
		var sink any
		err := db.QueryRow(q).Scan(&sink)
		if err == nil {
			t.Fatalf("%s: expected error, got nil (val=%v)", q, sink)
		}
	}
}

func TestPGScalarFuncs_CodexRound1Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P2 4819316116: Preserve exact integer precision for uint64 / mixed MOD.
	var modRes int64
	if err := db.QueryRow(`SELECT mod(18446744073709551615, 2)`).Scan(&modRes); err != nil {
		t.Fatalf("mod(uint64_max, 2): %v", err)
	}
	if modRes != 1 {
		t.Fatalf("mod(18446744073709551615, 2): got %d, want 1", modRes)
	}
	if err := db.QueryRow(`SELECT mod(18446744073709551615, 10)`).Scan(&modRes); err != nil {
		t.Fatalf("mod(uint64_max, 10): %v", err)
	}
	if modRes != 5 {
		t.Fatalf("mod(18446744073709551615, 10): got %d, want 5", modRes)
	}

	// 2. P2 4819316117: Zero-slice-alloc split_part on delimiter-dense inputs + overlapping delims.
	dense := "head" + strings.Repeat(",", 200000) + "tail"
	var part string
	if err := db.QueryRow(`SELECT split_part(?, ',', 1)`, dense).Scan(&part); err != nil || part != "head" {
		t.Fatalf("split_part(dense, 1): got (%q, %v), want head", part, err)
	}
	if err := db.QueryRow(`SELECT split_part(?, ',', -1)`, dense).Scan(&part); err != nil || part != "tail" {
		t.Fatalf("split_part(dense, -1): got (%q, %v), want tail", part, err)
	}
	if err := db.QueryRow(`SELECT split_part('aaa', 'aa', -1)`).Scan(&part); err != nil || part != "a" {
		t.Fatalf("split_part(aaa, aa, -1): got (%q, %v), want a", part, err)
	}
	if err := db.QueryRow(`SELECT split_part('aaa', 'aa', -2)`).Scan(&part); err != nil || part != "" {
		t.Fatalf("split_part(aaa, aa, -2): got (%q, %v), want empty", part, err)
	}

	// 3. P2 4819316119: Connection-aware current_database() via WithDatabaseName.
	ctx := tdbsql.WithDatabaseName(context.Background(), "customdb")
	var gotDB string
	var one int64
	if err := db.QueryRowContext(ctx, `SELECT current_database(), 1`).Scan(&gotDB, &one); err != nil {
		t.Fatalf("current_database() static: %v", err)
	}
	if gotDB != "customdb" || one != 1 {
		t.Fatalf("current_database() static: got (%q, %d), want (customdb, 1)", gotDB, one)
	}
	if _, err := db.Exec(`CREATE TABLE db_probe (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create db_probe: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO db_probe (id) VALUES (1)`); err != nil {
		t.Fatalf("insert db_probe: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT current_database() FROM db_probe`).Scan(&gotDB); err != nil {
		t.Fatalf("current_database() dynamic: %v", err)
	}
	if gotDB != "customdb" {
		t.Fatalf("current_database() dynamic: got %q, want customdb", gotDB)
	}
}

func TestPGScalarFuncs_CodexRound2DivUnsignedExact(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// P2 4819394372: Exact integer division for uint64 and mixed int64/uint64 operands.
	var got int64
	if err := db.QueryRow(`SELECT div(18446744073709551615, 3)`).Scan(&got); err != nil {
		t.Fatalf("div(uint64_max, 3): %v", err)
	}
	if got != 6148914691236517205 {
		t.Fatalf("div(18446744073709551615, 3): got %d, want 6148914691236517205", got)
	}
	if err := db.QueryRow(`SELECT div(18446744073709551615, -3)`).Scan(&got); err != nil {
		t.Fatalf("div(uint64_max, -3): %v", err)
	}
	if got != -6148914691236517205 {
		t.Fatalf("div(18446744073709551615, -3): got %d, want -6148914691236517205", got)
	}
	var gotU uint64
	if err := db.QueryRow(`SELECT div(18446744073709551615, 1)`).Scan(&gotU); err != nil {
		t.Fatalf("div(uint64_max, 1): %v", err)
	}
	if gotU != 18446744073709551615 {
		t.Fatalf("div(18446744073709551615, 1): got %d, want 18446744073709551615", gotU)
	}
	var sink any
	if err := db.QueryRow(`SELECT div(18446744073709551615, 0)`).Scan(&sink); err == nil {
		t.Fatalf("div(uint64_max, 0): expected division by zero error, got nil")
	}
	if err := db.QueryRow(`SELECT div(18446744073709551615, -1)`).Scan(&sink); err == nil {
		t.Fatalf("div(uint64_max, -1): expected out-of-range error, got nil")
	}
}

func TestPGScalarFuncs_CodexRound3SQLParsingAndSessionExprs(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// P2 4819459383: SQL-level left(), right(), replace() end-to-end.
	var l, r, rep string
	if err := db.QueryRow(`SELECT left('hello', 2), right('hello', 2), replace('abc', 'b', 'x')`).Scan(&l, &r, &rep); err != nil {
		t.Fatalf("static left/right/replace: %v", err)
	}
	if l != "he" || r != "lo" || rep != "axc" {
		t.Fatalf("static left/right/replace: got (%q, %q, %q), want (he, lo, axc)", l, r, rep)
	}

	// P2 4819459387: Bare CURRENT_USER and SESSION_USER without parentheses.
	var cu, su string
	if err := db.QueryRow(`SELECT current_user, session_user`).Scan(&cu, &su); err != nil {
		t.Fatalf("static bare current_user/session_user: %v", err)
	}
	if cu != "postgres" || su != "postgres" {
		t.Fatalf("static bare current_user/session_user: got (%q, %q), want (postgres, postgres)", cu, su)
	}

	// Dynamic FROM-backed table test for left/right/replace + bare current_user/session_user.
	if _, err := db.Exec(`CREATE TABLE r3_t (id INT PRIMARY KEY, s TEXT)`); err != nil {
		t.Fatalf("create r3_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r3_t (id, s) VALUES (1, 'abcdef')`); err != nil {
		t.Fatalf("insert r3_t: %v", err)
	}
	if err := db.QueryRow(`SELECT left(s, 3), right(s, 3), replace(s, 'cd', 'XY'), CURRENT_USER, SESSION_USER FROM r3_t WHERE id = 1`).Scan(&l, &r, &rep, &cu, &su); err != nil {
		t.Fatalf("dynamic left/right/replace/session_user: %v", err)
	}
	if l != "abc" || r != "def" || rep != "abXYef" || cu != "postgres" || su != "postgres" {
		t.Fatalf("dynamic mismatch: got (%q, %q, %q, %q, %q)", l, r, rep, cu, su)
	}
}

func TestPGScalarFuncs_CodexRound4Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P2 4819545487: DML UPDATE/DELETE predicates preserve session database from ctx.
	if _, err := db.Exec(`CREATE TABLE dml_db_t (id INT PRIMARY KEY, s TEXT)`); err != nil {
		t.Fatalf("create dml_db_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dml_db_t (id, s) VALUES (1, 'one')`); err != nil {
		t.Fatalf("insert dml_db_t: %v", err)
	}
	ctx := tdbsql.WithDatabaseName(context.Background(), "customdb")
	res, err := db.ExecContext(ctx, `UPDATE dml_db_t SET s = 'two' WHERE current_database() = 'customdb'`)
	if err != nil {
		t.Fatalf("UPDATE with current_database(): %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE with current_database() affected %d rows, want 1", n)
	}
	res, err = db.ExecContext(ctx, `DELETE FROM dml_db_t WHERE current_database() = 'postgres'`)
	if err != nil {
		t.Fatalf("DELETE mismatching current_database(): %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("DELETE mismatching current_database() affected %d rows, want 0", n)
	}
	var gotS string
	if err := db.QueryRowContext(ctx, `SELECT s FROM dml_db_t WHERE id = 1`).Scan(&gotS); err != nil || gotS != "two" {
		t.Fatalf("after UPDATE/DELETE: got (%q, %v), want two", gotS, err)
	}

	// 2. P2 4819545491: Zero-rune-slice-alloc LEFT and RIGHT on large inputs & UTF-8.
	large := "hé" + strings.Repeat("a", 500000) + "Ω!"
	var sub string
	if err := db.QueryRow(`SELECT left(?, 0)`, large).Scan(&sub); err != nil || sub != "" {
		t.Fatalf("left(large, 0): got (%q, %v), want empty", sub, err)
	}
	if err := db.QueryRow(`SELECT left(?, 2)`, large).Scan(&sub); err != nil || sub != "hé" {
		t.Fatalf("left(large, 2): got (%q, %v), want hé", sub, err)
	}
	if err := db.QueryRow(`SELECT right(?, 2)`, large).Scan(&sub); err != nil || sub != "Ω!" {
		t.Fatalf("right(large, 2): got (%q, %v), want Ω!", sub, err)
	}
	if err := db.QueryRow(`SELECT left('héllo', -2)`).Scan(&sub); err != nil || sub != "hél" {
		t.Fatalf("left(héllo, -2): got (%q, %v), want hél", sub, err)
	}
	if err := db.QueryRow(`SELECT right('héllo', -2)`).Scan(&sub); err != nil || sub != "llo" {
		t.Fatalf("right(héllo, -2): got (%q, %v), want llo", sub, err)
	}

	// 3. P2 4819545495: Bare CURRENT_SCHEMA without parentheses.
	var cs1, cs2, cu, su string
	if err := db.QueryRow(`SELECT current_schema, current_schema(), current_user, session_user`).Scan(&cs1, &cs2, &cu, &su); err != nil {
		t.Fatalf("bare current_schema: %v", err)
	}
	if cs1 != "public" || cs2 != "public" || cu != "postgres" || su != "postgres" {
		t.Fatalf("bare current_schema: got (%q, %q, %q, %q), want (public, public, postgres, postgres)", cs1, cs2, cu, su)
	}
}

func TestPGScalarFuncs_CodexRound5SessionDBPropagation(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "r5_db_t",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create r5_db_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r5_db_t (_id, id, s) VALUES ('k1', 1, 'one')`); err != nil {
		t.Fatalf("insert r5_db_t: %v", err)
	}

	ctx := tdbsql.WithDatabaseName(context.Background(), "customdb")

	// 1. P2 4819612211: Lifted custom expression with IN subquery preserves session database.
	var joined string
	if err := db.QueryRowContext(ctx, `SELECT concat(current_database(), 1 IN (SELECT id FROM r5_db_t))`).Scan(&joined); err != nil {
		t.Fatalf("lifted concat(current_database(), IN subquery): %v", err)
	}
	if joined != "customdbtrue" {
		t.Fatalf("lifted concat(current_database(), IN subquery): got %q, want customdbtrue", joined)
	}

	// 2. P2 4819612207: Transactional SELECT and DML preserve session database.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var txDB string
	if err := tx.QueryRowContext(ctx, `SELECT current_database() FROM r5_db_t WHERE id = 1`).Scan(&txDB); err != nil {
		t.Fatalf("tx SELECT current_database(): %v", err)
	}
	if txDB != "customdb" {
		t.Fatalf("tx SELECT current_database(): got %q, want customdb", txDB)
	}

	res, err := tx.ExecContext(ctx, `DELETE FROM r5_db_t WHERE current_database() = 'postgres'`)
	if err != nil {
		t.Fatalf("tx DELETE mismatching current_database(): %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("tx DELETE mismatching current_database() affected %d rows, want 0", n)
	}

	res, err = tx.ExecContext(ctx, `UPDATE r5_db_t SET s = 'two' WHERE current_database() = 'customdb'`)
	if err != nil {
		t.Fatalf("tx UPDATE matching current_database(): %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("tx UPDATE matching current_database() affected %d rows, want 1", n)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx Commit: %v", err)
	}
}

func TestPGScalarFuncs_CodexRound6PadAndReverseNoRuneSlice(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// P2 4819666954: LPAD/RPAD truncation on large input and large fill string without []rune allocs.
	large := "hé" + strings.Repeat("a", 500000) + "Ω!"
	largeFill := "Ωé" + strings.Repeat("z", 500000)
	var got string
	if err := db.QueryRow(`SELECT lpad(?, 1, 'x')`, large).Scan(&got); err != nil || got != "h" {
		t.Fatalf("lpad(large, 1): got (%q, %v), want h", got, err)
	}
	if err := db.QueryRow(`SELECT rpad(?, 2, 'x')`, large).Scan(&got); err != nil || got != "hé" {
		t.Fatalf("rpad(large, 2): got (%q, %v), want hé", got, err)
	}
	if err := db.QueryRow(`SELECT lpad('hi', 4, ?)`, largeFill).Scan(&got); err != nil || got != "Ωéhi" {
		t.Fatalf("lpad(hi, 4, largeFill): got (%q, %v), want Ωéhi", got, err)
	}
	if err := db.QueryRow(`SELECT rpad('hi', 4, ?)`, largeFill).Scan(&got); err != nil || got != "hiΩé" {
		t.Fatalf("rpad(hi, 4, largeFill): got (%q, %v), want hiΩé", got, err)
	}
	if err := db.QueryRow(`SELECT reverse('héΩ!')`).Scan(&got); err != nil || got != "!Ωéh" {
		t.Fatalf("reverse(héΩ!): got (%q, %v), want !Ωéh", got, err)
	}
}

func TestPGScalarFuncs_CodexRound7MathPrecisionAndOverflow(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P2 4819738832: Preserve exact integer precision in trunc() and round().
	var gotI int64
	if err := db.QueryRow(`SELECT trunc(9007199254740993)`).Scan(&gotI); err != nil || gotI != 9007199254740993 {
		t.Fatalf("trunc(9007199254740993): got (%d, %v), want 9007199254740993", gotI, err)
	}
	if err := db.QueryRow(`SELECT trunc(9007199254740993, -1)`).Scan(&gotI); err != nil || gotI != 9007199254740990 {
		t.Fatalf("trunc(9007199254740993, -1): got (%d, %v), want 9007199254740990", gotI, err)
	}
	if err := db.QueryRow(`SELECT round(9007199254740993)`).Scan(&gotI); err != nil || gotI != 9007199254740993 {
		t.Fatalf("round(9007199254740993): got (%d, %v), want 9007199254740993", gotI, err)
	}
	if err := db.QueryRow(`SELECT round(9007199254740995, -1)`).Scan(&gotI); err != nil || gotI != 9007199254741000 {
		t.Fatalf("round(9007199254740995, -1): got (%d, %v), want 9007199254741000", gotI, err)
	}
	var gotU uint64
	if err := db.QueryRow(`SELECT trunc(18446744073709551615)`).Scan(&gotU); err != nil || gotU != 18446744073709551615 {
		t.Fatalf("trunc(uint64_max): got (%d, %v), want 18446744073709551615", gotU, err)
	}

	// 2. P2 4819738836: Avoid intermediate overflow in radians() and degrees().
	var gotF float64
	if err := db.QueryRow(`SELECT radians(1e308)`).Scan(&gotF); err != nil {
		t.Fatalf("radians(1e308): %v", err)
	}
	if math.IsInf(gotF, 0) || math.IsNaN(gotF) || math.Abs(gotF-1e308*(math.Pi/180.0)) > 1e295 {
		t.Fatalf("radians(1e308): got %v, want finite ~1.7453292519943295e306", gotF)
	}
	if err := db.QueryRow(`SELECT degrees(1e306)`).Scan(&gotF); err != nil {
		t.Fatalf("degrees(1e306): %v", err)
	}
	if math.IsInf(gotF, 0) || math.IsNaN(gotF) || math.Abs(gotF-1e306*(180.0/math.Pi)) > 1e296 {
		t.Fatalf("degrees(1e306): got %v, want finite ~5.729577951308232e307", gotF)
	}
}

func TestPGScalarFuncs_CodexRound8InitcapBoundAndSubnormalRounding(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. P2 4819824585: Subnormal float64 round() and trunc() with digits > 308.
	var gotF float64
	if err := db.QueryRow(`SELECT round(1.234e-309, 310)`).Scan(&gotF); err != nil {
		t.Fatalf("round(1.234e-309, 310): %v", err)
	}
	if math.Abs(gotF-1.2e-309) > 1e-320 {
		t.Fatalf("round(1.234e-309, 310): got %g, want 1.2e-309", gotF)
	}
	if err := db.QueryRow(`SELECT trunc(1.234e-309, 310)`).Scan(&gotF); err != nil {
		t.Fatalf("trunc(1.234e-309, 310): %v", err)
	}
	if math.Abs(gotF-1.2e-309) > 1e-320 {
		t.Fatalf("trunc(1.234e-309, 310): got %g, want 1.2e-309", gotF)
	}

	// 2. P2 4819824580: INITCAP rejects oversized inputs before allocating and enforces arena budget.
	oversized := strings.Repeat("a", (10<<20)+16)
	arena := query.NewByteArena(1 << 20)
	resolve := func(string) int { return -1 }
	ce, err := query.CompileExpr(query.Call("initcap", query.Lit(query.StringValue(oversized))), resolve, nil)
	if err != nil {
		t.Fatalf("compile initcap: %v", err)
	}
	if _, err := ce.Eval(nil, query.RowMeta{}, arena, query.NullSemanticsSQL); err == nil {
		t.Fatalf("expected error for oversized initcap, got nil")
	}
	if arena.AllocatedBytes() != 0 {
		t.Fatalf("oversized initcap allocated %d arena bytes, want 0", arena.AllocatedBytes())
	}

	// Arena cap enforcement for 2 MiB input inside 1 MiB arena.
	medium := strings.Repeat("a", 2<<20)
	ceMed, err := query.CompileExpr(query.Call("initcap", query.Lit(query.StringValue(medium))), resolve, nil)
	if err != nil {
		t.Fatalf("compile medium initcap: %v", err)
	}
	if _, err := ceMed.Eval(nil, query.RowMeta{}, arena, query.NullSemanticsSQL); err == nil {
		t.Fatalf("expected arena budget error for 2 MiB initcap in 1 MiB arena, got nil")
	}
}

func TestPGScalarFuncs_CodexRound9OverflowScaleTruncRound(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// P2 4819898956: digits == -309 must return 0 rather than NaN from 0 * +Inf.
	for _, q := range []string{
		`SELECT trunc(1.0, -309)`,
		`SELECT round(1.0, -309)`,
		`SELECT trunc(1e308, -309)`,
		`SELECT round(1e308, -309)`,
	} {
		var got float64
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if math.IsNaN(got) || got != 0 {
			t.Fatalf("%s: got %v, want 0", q, got)
		}
	}
}

func TestPGScalarFuncs_CodexRound10ZeroCopyStringInput(t *testing.T) {
	// P2 4819983865: ASCII and STRPOS must inspect large inputs without copying the entire string.
	large := "A" + strings.Repeat("b", 4<<20) + "needle"
	arena := query.NewByteArena(1 << 20)
	resolve := func(string) int { return -1 }

	ceAscii, err := query.CompileExpr(query.Call("ascii", query.Lit(query.StringValue(large))), resolve, nil)
	if err != nil {
		t.Fatalf("compile ascii: %v", err)
	}
	gotA, err := ceAscii.Eval(nil, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if err != nil || gotA.Kind != query.KindInt64 || gotA.I64 != 65 {
		t.Fatalf("ascii(large): got (%+v, %v), want 65", gotA, err)
	}
	if arena.AllocatedBytes() != 0 {
		t.Fatalf("ascii(large) allocated %d arena bytes, want 0", arena.AllocatedBytes())
	}

	cePos, err := query.CompileExpr(query.Call("strpos", query.Lit(query.StringValue(large)), query.Lit(query.StringValue("needle"))), resolve, nil)
	if err != nil {
		t.Fatalf("compile strpos: %v", err)
	}
	gotP, err := cePos.Eval(nil, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if err != nil || gotP.Kind != query.KindInt64 || gotP.I64 != int64((4<<20)+2) {
		t.Fatalf("strpos(large, needle): got (%+v, %v), want %d", gotP, err, (4<<20)+2)
	}
	if arena.AllocatedBytes() != 0 {
		t.Fatalf("strpos(large, needle) allocated %d arena bytes, want 0", arena.AllocatedBytes())
	}
}
