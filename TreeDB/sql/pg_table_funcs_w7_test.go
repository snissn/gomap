package sql_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7TableCastsOpenDB(t *testing.T) (*sql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w7TableCastsQueryRowsCtx(t *testing.T, ctx context.Context, db *sql.DB, q string) [][]string {
	t.Helper()
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("%s columns: %v", q, err)
	}
	var out [][]string
	for rows.Next() {
		ptrs := make([]any, len(cols))
		vals := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("%s scan: %v", q, err)
		}
		row := make([]string, len(cols))
		for i, v := range vals {
			if v == nil {
				row[i] = "<NULL>"
			} else if b, ok := v.([]byte); ok {
				row[i] = string(b)
			} else {
				row[i] = fmt.Sprint(v)
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s rows err: %v", q, err)
	}
	return out
}

func w7TableCastsQueryRows(t *testing.T, db *sql.DB, q string) [][]string {
	t.Helper()
	return w7TableCastsQueryRowsCtx(t, context.Background(), db, q)
}

func w7TableCastsAssertSQLState(t *testing.T, db *sql.DB, q, wantCode string) {
	t.Helper()
	var got any
	err := db.QueryRowContext(context.Background(), q).Scan(&got)
	if err == nil {
		t.Fatalf("%s: expected error with SQLSTATE %s, got %v", q, wantCode, got)
	}
	var stater interface{ SQLState() string }
	if !errors.As(err, &stater) {
		t.Fatalf("%s: expected error implementing SQLState(), got %T (%v)", q, err, err)
	}
	if stater.SQLState() != wantCode {
		t.Fatalf("%s: SQLSTATE = %q, want %q (err=%v)", q, stater.SQLState(), wantCode, err)
	}
}

func TestPGW7GenerateSeriesTimestampAndNumeric(t *testing.T) {
	db, cleanup := w7TableCastsOpenDB(t)
	defer cleanup()

	cases := []struct {
		q    string
		want [][]string
	}{
		{
			`SELECT * FROM generate_series('2024-01-01'::timestamp, '2024-01-03'::timestamp, '1 day'::interval)`,
			[][]string{{"2024-01-01 00:00:00"}, {"2024-01-02 00:00:00"}, {"2024-01-03 00:00:00"}},
		},
		{
			`SELECT * FROM generate_series('2024-01-01 00:00:00'::timestamp, '2024-01-01 03:00:00'::timestamp, '1 hour')`,
			[][]string{{"2024-01-01 00:00:00"}, {"2024-01-01 01:00:00"}, {"2024-01-01 02:00:00"}, {"2024-01-01 03:00:00"}},
		},
		{
			`SELECT * FROM generate_series('2024-01-03'::timestamp, '2024-01-01'::timestamp, '-1 day'::interval)`,
			[][]string{{"2024-01-03 00:00:00"}, {"2024-01-02 00:00:00"}, {"2024-01-01 00:00:00"}},
		},
		{
			`SELECT * FROM generate_series('2024-01-31'::timestamp, '2024-04-30'::timestamp, '1 month'::interval)`,
			[][]string{{"2024-01-31 00:00:00"}, {"2024-02-29 00:00:00"}, {"2024-03-29 00:00:00"}, {"2024-04-29 00:00:00"}},
		},
		{
			`SELECT * FROM generate_series('2024-01-01 00:00:00+00'::timestamptz, '2024-01-01 02:00:00+00'::timestamptz, '1 hour'::interval)`,
			[][]string{{"2024-01-01 00:00:00+00"}, {"2024-01-01 01:00:00+00"}, {"2024-01-01 02:00:00+00"}},
		},
		{
			`SELECT * FROM generate_series('2024-01-01 00:00:00+00'::timestamptz, '2024-01-02 00:00:00+00'::timestamptz, 'P1D'::interval, '+02:00')`,
			[][]string{{"2024-01-01 02:00:00+02"}, {"2024-01-02 02:00:00+02"}},
		},
		{
			`SELECT * FROM generate_series('2024-03-09 02:30:00-05'::timestamptz, '2024-03-11 04:00:00-04'::timestamptz, '1 day'::interval, 'America/New_York')`,
			[][]string{{"2024-03-09 02:30:00-05"}, {"2024-03-10 03:30:00-04"}, {"2024-03-11 03:30:00-04"}},
		},
		{
			`SELECT * FROM generate_series('2024-03-01 12:00:00-05'::timestamptz, '2024-03-31 12:00:00-04'::timestamptz, '0.5 months'::interval, 'America/New_York')`,
			[][]string{{"2024-03-01 12:00:00-05"}, {"2024-03-16 12:00:00-04"}, {"2024-03-31 12:00:00-04"}},
		},
		{
			`SELECT * FROM generate_series('2024-01-05'::timestamp, '2024-01-01'::timestamp, '1 day'::interval)`,
			nil,
		},
		{
			`SELECT * FROM generate_series(1.0, 3.0, 0.5)`,
			[][]string{{"1"}, {"1.5"}, {"2"}, {"2.5"}, {"3"}},
		},
		{
			`SELECT * FROM generate_series(0.0, 0.3, 0.1)`,
			[][]string{{"0"}, {"0.1"}, {"0.2"}, {"0.3"}},
		},
		{
			`SELECT * FROM generate_series(5, 1, -1.5)`,
			[][]string{{"5"}, {"3.5"}, {"2"}},
		},
		{
			`SELECT * FROM generate_series(1.5, 4.5)`,
			[][]string{{"1.5"}, {"2.5"}, {"3.5"}, {"4.5"}},
		},
		{
			`SELECT * FROM generate_series(1.0, 2.0, 0.5) WITH ORDINALITY AS g(v, ord)`,
			[][]string{{"1", "1"}, {"1.5", "2"}, {"2", "3"}},
		},
		{
			`SELECT * FROM generate_series('2024-01-01'::timestamp, NULL::timestamp, '1 day'::interval)`,
			nil,
		},
	}
	for _, tc := range cases {
		got := w7TableCastsQueryRows(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s:\ngot  %v\nwant %v", tc.q, got, tc.want)
		}
	}

	// 3-arg timestamptz generate_series must honor session TimeZone across DST.
	nyCtx := tdbsql.WithSessionParamLookup(context.Background(), func(name string) (string, bool) {
		if strings.EqualFold(name, "timezone") {
			return "America/New_York", true
		}
		return "", false
	})
	gotSessionTZ := w7TableCastsQueryRowsCtx(t, nyCtx, db, `SELECT * FROM generate_series('2024-03-09 12:00:00-05'::timestamptz, '2024-03-11 12:00:00-04'::timestamptz, '1 day'::interval)`)
	wantSessionTZ := [][]string{{"2024-03-09 12:00:00-05"}, {"2024-03-10 12:00:00-04"}, {"2024-03-11 12:00:00-04"}}
	if !reflect.DeepEqual(gotSessionTZ, wantSessionTZ) {
		t.Fatalf("session TimeZone generate_series:\ngot  %v\nwant %v", gotSessionTZ, wantSessionTZ)
	}

	// Zero-step and NaN/Inf errors (SQLSTATE 22023).
	w7TableCastsAssertSQLState(t, db, `SELECT * FROM generate_series(1, 5, 0)`, "22023")
	w7TableCastsAssertSQLState(t, db, `SELECT * FROM generate_series(1.0, 5.0, 0.0)`, "22023")
	w7TableCastsAssertSQLState(t, db, `SELECT * FROM generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp, '0 seconds'::interval)`, "22023")
	w7TableCastsAssertSQLState(t, db, `SELECT * FROM generate_series('NaN'::float8, 5.0, 1.0)`, "22023")
	w7TableCastsAssertSQLState(t, db, `SELECT * FROM generate_series(1.0, 'Infinity'::float8, 1.0)`, "22023")

	// Missing step interval for timestamp.
	if _, err := db.Query(`SELECT * FROM generate_series('2024-01-01'::timestamp, '2024-01-02'::timestamp)`); err == nil {
		t.Fatalf("timestamp generate_series without step: expected error")
	}

	// Huge-series DoS guards must fail fast with ErrMemoryLimitExceeded.
	for _, q := range []string{
		`SELECT * FROM generate_series(1.0, 1000000000000.0, 0.001)`,
		`SELECT * FROM generate_series('2000-01-01'::timestamp, '2100-01-01'::timestamp, '1 second'::interval)`,
	} {
		_, err := db.Query(q)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("%s: got err=%v, want ErrMemoryLimitExceeded", q, err)
		}
	}
}

func TestPGW7UnnestMultiArgAndMultiDim(t *testing.T) {
	db, cleanup := w7TableCastsOpenDB(t)
	defer cleanup()

	cases := []struct {
		q    string
		want [][]string
	}{
		{
			`SELECT * FROM unnest(ARRAY[1,2,3], ARRAY['a','b'])`,
			[][]string{{"1", "a"}, {"2", "b"}, {"3", "<NULL>"}},
		},
		{
			`SELECT a, b, c, ord FROM unnest(ARRAY[1,2], ARRAY['x','y','z'], ARRAY[true]) WITH ORDINALITY AS t(a, b, c, ord)`,
			[][]string{{"1", "x", "true", "1"}, {"2", "y", "<NULL>", "2"}, {"<NULL>", "z", "<NULL>", "3"}},
		},
		{
			`SELECT * FROM unnest(ARRAY[1,2], NULL::text[]) AS t(a, b)`,
			[][]string{{"1", "<NULL>"}, {"2", "<NULL>"}},
		},
		{
			`SELECT * FROM unnest(NULL::int[], NULL::text[])`,
			nil,
		},
		{
			`SELECT * FROM unnest('{}'::int[], ARRAY[10,20]) AS t(a, b)`,
			[][]string{{"<NULL>", "10"}, {"<NULL>", "20"}},
		},
		{
			`SELECT a, b FROM unnest(ARRAY[[1,2],[3,4]], ARRAY['x','y','z']) AS t(a, b)`,
			[][]string{{"1", "x"}, {"2", "y"}, {"3", "z"}, {"4", "<NULL>"}},
		},
		{
			`SELECT * FROM unnest(ARRAY[[[1,2],[3,4]],[[5,6],[7,8]]])`,
			[][]string{{"1"}, {"2"}, {"3"}, {"4"}, {"5"}, {"6"}, {"7"}, {"8"}},
		},
		{
			`SELECT * FROM unnest('{{10,20},{30,40}}'::int[])`,
			[][]string{{"10"}, {"20"}, {"30"}, {"40"}},
		},
	}
	for _, tc := range cases {
		got := w7TableCastsQueryRows(t, db, tc.q)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s:\ngot  %v\nwant %v", tc.q, got, tc.want)
		}
	}

	// 3-arg timestamptz generate_series must honor session TimeZone across DST.
	nyCtx := tdbsql.WithSessionParamLookup(context.Background(), func(name string) (string, bool) {
		if strings.EqualFold(name, "timezone") {
			return "America/New_York", true
		}
		return "", false
	})
	gotSessionTZ := w7TableCastsQueryRowsCtx(t, nyCtx, db, `SELECT * FROM generate_series('2024-03-09 12:00:00-05'::timestamptz, '2024-03-11 12:00:00-04'::timestamptz, '1 day'::interval)`)
	wantSessionTZ := [][]string{{"2024-03-09 12:00:00-05"}, {"2024-03-10 12:00:00-04"}, {"2024-03-11 12:00:00-04"}}
	if !reflect.DeepEqual(gotSessionTZ, wantSessionTZ) {
		t.Fatalf("session TimeZone generate_series:\ngot  %v\nwant %v", gotSessionTZ, wantSessionTZ)
	}

	// Non-array arg in second position and too many column aliases must error.
	if _, err := db.Query(`SELECT * FROM unnest(ARRAY[1], 42)`); err == nil {
		t.Fatalf("unnest(ARRAY[1], 42): expected error")
	}
	if _, err := db.Query(`SELECT * FROM unnest(ARRAY[1], ARRAY[2]) AS t(a, b, c)`); err == nil {
		t.Fatalf("unnest(ARRAY[1], ARRAY[2]) AS t(a, b, c): expected error")
	}
}

func TestPGW7CastTargetsAndSQLStates(t *testing.T) {
	db, cleanup := w7TableCastsOpenDB(t)
	defer cleanup()
	ctx := context.Background()

	valid := []struct{ expr, want string }{
		// macaddr / macaddr8 canonical lowercase colon format
		{`'08:00:2B:01:02:03'::macaddr`, "08:00:2b:01:02:03"},
		{`'08-00-2b-01-02-03'::macaddr`, "08:00:2b:01:02:03"},
		{`'08002b:010203'::macaddr`, "08:00:2b:01:02:03"},
		{`'08002b-010203'::macaddr`, "08:00:2b:01:02:03"},
		{`'0800.2b01.0203'::macaddr`, "08:00:2b:01:02:03"},
		{`'0800-2b01-0203'::macaddr`, "08:00:2b:01:02:03"},
		{`'08002b010203'::macaddr`, "08:00:2b:01:02:03"},
		{`macaddr 'AA:BB:CC:DD:EE:FF'`, "aa:bb:cc:dd:ee:ff"},
		{`'08:00:2b:01:02:03'::macaddr8`, "08:00:2b:ff:fe:01:02:03"},
		{`'08:00:2b:01:02:03:04:05'::macaddr8`, "08:00:2b:01:02:03:04:05"},
		// bit / varbit / bit varying
		{`'1'::bit`, "1"},
		{`'1010'::bit(4)`, "1010"},
		{`bit(4) '0110'`, "0110"},
		{`'b1010'::bit(4)`, "1010"},
		{`'x1a'::bit(8)`, "00011010"},
		{`5::bit(4)`, "0101"},
		{`(-1)::bit(4)`, "1111"},
		{`'101'::varbit`, "101"},
		{`'101'::varbit(5)`, "101"},
		{`'101'::bit varying(5)`, "101"},
		{`'10'::bit(4)`, "1000"},
		{`'10101'::bit(4)`, "1010"},
		{`'10101'::varbit(4)`, "1010"},
		{`CAST(CAST('10101' AS VARBIT) AS VARBIT(4))`, "1010"},
		{`''::varbit`, ""},
		{`'xF'::varbit`, "1111"},
		// inet / cidr (including abbreviated IPv4 CIDR)
		{`'10/8'::cidr`, "10.0.0.0/8"},
		{`'192.168/16'::cidr`, "192.168.0.0/16"},
		{`'192.168.1.5/32'::inet`, "192.168.1.5"},
		// regclass / regtype (including multi-word & array regtype)
		{`'double precision'::regtype`, "double precision"},
		{`'integer[]'::regtype`, "integer[]"},
		{`'pg_class'::regclass`, "pg_class"},
		// money
		{`'$1,234.56'::money`, "$1,234.56"},
	}
	for _, tc := range valid {
		var got string
		if err := db.QueryRowContext(ctx, "SELECT CAST("+tc.expr+" AS TEXT)").Scan(&got); err != nil {
			t.Errorf("%s: %v", tc.expr, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}

	// SQLSTATE 22P02 on invalid input syntax across all W7 cast types.
	invalid22P02 := []string{
		`'not-an-ip'::inet`,
		`'10.1.2.3/16'::cidr`,
		`'08:00:2b:01:02'::macaddr`,
		`'08:00:2b:01:02:zz'::macaddr`,
		`'1:2:3:4:5:6'::macaddr`,
		`'08:00:2b:01:02:03:04'::macaddr8`,
		`'102'::bit(3)`,
		`'abc'::varbit`,
		`'xzz'::bit(8)`,
		`''::regclass`,
		`'foo bar'::regclass`,
		`'foo bar'::regtype`,
		`'not-money'::money`,
	}
	for _, expr := range invalid22P02 {
		w7TableCastsAssertSQLState(t, db, "SELECT "+expr, "22P02")
	}

	// Specific PG17 SQLSTATEs for money overflow and strict bit/varbit input checks.
	w7TableCastsAssertSQLState(t, db, `SELECT '92233720368547758.08'::money`, "22003")

	// pg_input_is_valid & pg_input_error_info for W7 types.
	infoRows := w7TableCastsQueryRows(t, db, `SELECT pg_input_is_valid('08:00:2b:01:02:03', 'macaddr'), pg_input_is_valid('bad', 'macaddr'), pg_input_is_valid('1010', 'bit(4)'), pg_input_is_valid('10', 'bit(4)'), pg_input_is_valid('10101', 'varbit(4)')`)
	wantInfo := [][]string{{"true", "false", "true", "false", "false"}}
	if !reflect.DeepEqual(infoRows, wantInfo) {
		t.Fatalf("pg_input_is_valid W7: got %v, want %v", infoRows, wantInfo)
	}
	errInfo := w7TableCastsQueryRows(t, db, `SELECT sql_error_code FROM pg_input_error_info('bad', 'macaddr')`)
	if !reflect.DeepEqual(errInfo, [][]string{{"22P02"}}) {
		t.Fatalf("pg_input_error_info macaddr: got %v, want [[22P02]]", errInfo)
	}
	bitErrInfo := w7TableCastsQueryRows(t, db, `SELECT sql_error_code FROM pg_input_error_info('10', 'bit(4)')`)
	if !reflect.DeepEqual(bitErrInfo, [][]string{{"22026"}}) {
		t.Fatalf("pg_input_error_info bit(4): got %v, want [[22026]]", bitErrInfo)
	}
	varbitErrInfo := w7TableCastsQueryRows(t, db, `SELECT sql_error_code FROM pg_input_error_info('10101', 'varbit(4)')`)
	if !reflect.DeepEqual(varbitErrInfo, [][]string{{"22001"}}) {
		t.Fatalf("pg_input_error_info varbit(4): got %v, want [[22001]]", varbitErrInfo)
	}
}

func TestPGW7DDLColumnTypes(t *testing.T) {
	db, cleanup := w7TableCastsOpenDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w7_types_tbl (
		id BIGINT PRIMARY KEY,
		ip INET,
		net CIDR,
		mac MACADDR,
		mac8 MACADDR8,
		flags BIT(8),
		vbits VARBIT(16),
		bv BIT VARYING(16),
		rc REGCLASS,
		rt REGTYPE,
		cash MONEY,
		macs MACADDR[]
	)`); err != nil {
		t.Fatalf("CREATE TABLE w7_types_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w7_types_tbl VALUES (
		1,
		'192.168.1.1'::inet,
		'10/8'::cidr,
		'08:00:2B:01:02:03'::macaddr,
		'08:00:2b:01:02:03'::macaddr8,
		'10101010'::bit(8),
		'101'::varbit(16),
		'1100'::bit varying(16),
		'pg_class'::regclass,
		'integer[]'::regtype,
		'$12.50'::money,
		ARRAY['08:00:2b:01:02:03'::macaddr]
	)`); err != nil {
		t.Fatalf("INSERT w7_types_tbl: %v", err)
	}
	got := w7TableCastsQueryRows(t, db, `SELECT ip, net, mac, mac8, flags, vbits, bv, rc, rt, cash FROM w7_types_tbl WHERE id = 1`)
	want := [][]string{{
		"192.168.1.1",
		"10.0.0.0/8",
		"08:00:2b:01:02:03",
		"08:00:2b:ff:fe:01:02:03",
		"10101010",
		"101",
		"1100",
		"pg_class",
		"integer[]",
		"$12.50",
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SELECT w7_types_tbl:\ngot  %v\nwant %v", got, want)
	}

	// CTAS WITH NO DATA must infer TIMESTAMP / DOUBLE PRECISION for generate_series.
	if _, err := db.ExecContext(ctx, `CREATE TABLE w7_ctas_ts AS SELECT * FROM generate_series('2024-01-01'::timestamp, '2024-01-03'::timestamp, '1 day'::interval) WITH NO DATA`); err != nil {
		t.Fatalf("CTAS timestamp generate_series WITH NO DATA: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w7_ctas_ts VALUES ('2024-01-01 00:00:00')`); err != nil {
		t.Fatalf("INSERT into w7_ctas_ts: %v", err)
	}
	if got := w7TableCastsQueryRows(t, db, `SELECT generate_series FROM w7_ctas_ts`); !reflect.DeepEqual(got, [][]string{{"2024-01-01 00:00:00"}}) {
		t.Fatalf("SELECT w7_ctas_ts = %v, want [[2024-01-01 00:00:00]]", got)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE w7_ctas_num AS SELECT * FROM generate_series(1.0, 3.0, 0.5) WITH NO DATA`); err != nil {
		t.Fatalf("CTAS numeric generate_series WITH NO DATA: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w7_ctas_num VALUES (1.5)`); err != nil {
		t.Fatalf("INSERT into w7_ctas_num: %v", err)
	}
	if got := w7TableCastsQueryRows(t, db, `SELECT generate_series FROM w7_ctas_num`); !reflect.DeepEqual(got, [][]string{{"1.5"}}) {
		t.Fatalf("SELECT w7_ctas_num = %v, want [[1.5]]", got)
	}
}
