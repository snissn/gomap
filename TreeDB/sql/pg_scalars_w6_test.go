package sql_test

import (
	"database/sql"
	"fmt"
	"strconv"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func pgScalarsW6QueryOne(t *testing.T, db *sql.DB, q string) (string, bool) {
	t.Helper()
	var raw any
	if err := db.QueryRow(q).Scan(&raw); err != nil {
		t.Fatalf("%s: unexpected error: %v", q, err)
	}
	if raw == nil {
		return "", true
	}
	if f, ok := raw.(float64); ok {
		return strconv.FormatFloat(f, 'f', -1, 64), false
	}
	return fmt.Sprint(raw), false
}

func pgScalarsW6ExpectVal(t *testing.T, db *sql.DB, q, want string) {
	t.Helper()
	got, isNull := pgScalarsW6QueryOne(t, db, q)
	if isNull {
		t.Fatalf("%s: got NULL, want %q", q, want)
	}
	if got != want {
		t.Fatalf("%s: got %q, want %q", q, got, want)
	}
}

func pgScalarsW6ExpectNull(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	got, isNull := pgScalarsW6QueryOne(t, db, q)
	if !isNull {
		t.Fatalf("%s: got %q, want NULL", q, got)
	}
}

func pgScalarsW6ExpectErr(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	var raw any
	err := db.QueryRow(q).Scan(&raw)
	if err == nil {
		t.Fatalf("%s: expected error, got %v", q, raw)
	}
}

func TestPgScalarsW6_DateBin(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT date_bin('15 minutes', '2020-02-11 15:44:17', '2001-01-01')`, "2020-02-11 15:30:00"},
		{`SELECT date_bin('15 minutes', '2020-02-11 15:44:17', '2020-02-11 15:45:00')`, "2020-02-11 15:30:00"},
		{`SELECT date_bin('15 minutes', '2020-02-11 15:45:00', '2020-02-11 15:45:00')`, "2020-02-11 15:45:00"},
		{`SELECT date_bin('500 milliseconds', '2020-02-11 15:44:17.623456', '2020-02-11 15:44:17')`, "2020-02-11 15:44:17.5"},
		{`SELECT date_bin('PT1H', '2020-02-11 15:44:17', '2020-02-11 00:00:00')`, "2020-02-11 15:00:00"},
		{`SELECT date_bin('1 day 2 hours', '2020-02-13 05:00:00', '2020-02-11 00:00:00')`, "2020-02-13 04:00:00"},
		{`SELECT date_bin('00:30:00', '2020-02-11 15:44:17', '2020-02-11 00:00:00')`, "2020-02-11 15:30:00"},
		{`SELECT date_bin('0 months 15 minutes', '2020-02-11 15:44:17', '2001-01-01')`, "2020-02-11 15:30:00"},
		// Exact >2^53 microsecond stride (no float64 rounding).
		{`SELECT date_bin('9007199254740993 microseconds', '2255-06-05 23:47:34.740993', '1970-01-01 00:00:00')`, "2255-06-05 23:47:34.740993"},
		// Extended year beyond int64 UnixMicro range (year 294276).
		{`SELECT date_bin('15 minutes', '294276-12-31 23:44:17', '294276-12-31 00:00:00')`, "294276-12-31 23:30:00"},
		// Fractional months normalize to 30-day increments (0.5 months -> 15 days).
		{`SELECT date_bin('0.5 months', '2020-02-11 15:44:17', '2020-02-01')`, "2020-02-01 00:00:00"},
		{`SELECT date_bin('0.5 months', '2020-02-20 15:44:17', '2020-02-01')`, "2020-02-16 00:00:00"},
		{`SELECT date_bin('P0.5M', '2020-02-20 15:44:17', '2020-02-01')`, "2020-02-16 00:00:00"},
	}
	for _, tc := range cases {
		pgScalarsW6ExpectVal(t, db, tc.q, tc.want)
	}

	for _, q := range []string{
		`SELECT date_bin(NULL, '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('15 minutes', NULL, '2001-01-01')`,
		`SELECT date_bin('15 minutes', '2020-02-11 15:44:17', NULL)`,
	} {
		pgScalarsW6ExpectNull(t, db, q)
	}

	for _, q := range []string{
		`SELECT date_bin('1 month', '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('1 year', '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('0.05 years', '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('P0.05Y', '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('P1M', '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('0 seconds', '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('-5 minutes', '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('5 minutes ago', '2020-02-11 15:44:17', '2001-01-01')`,
		`SELECT date_bin('15 minutes', '2020-02-11 15:44:17')`,
	} {
		pgScalarsW6ExpectErr(t, db, q)
	}
}

func TestPgScalarsW6_PgSizeBytes(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT pg_size_bytes('1024')`, "1024"},
		{`SELECT pg_size_bytes('1024 bytes')`, "1024"},
		{`SELECT pg_size_bytes('1024 B')`, "1024"},
		{`SELECT pg_size_bytes('1 kB')`, "1024"},
		{`SELECT pg_size_bytes('1 KB')`, "1024"},
		{`SELECT pg_size_bytes('1.5 kB')`, "1536"},
		{`SELECT pg_size_bytes('1 MB')`, "1048576"},
		{`SELECT pg_size_bytes('2 GB')`, "2147483648"},
		{`SELECT pg_size_bytes('1 TB')`, "1099511627776"},
		{`SELECT pg_size_bytes('1 PB')`, "1125899906842624"},
		{`SELECT pg_size_bytes('-1.5 kB')`, "-1536"},
		{`SELECT pg_size_bytes('  +2.5 MB  ')`, "2621440"},
		{`SELECT pg_size_bytes('1.5 bytes')`, "2"},
		{`SELECT pg_size_bytes('-1.5 bytes')`, "-2"},
		{`SELECT pg_size_bytes('9223372036854775807')`, "9223372036854775807"},
		{`SELECT pg_size_bytes('-9223372036854775808')`, "-9223372036854775808"},
		{`SELECT pg_size_bytes('1e3')`, "1000"},
		{`SELECT pg_size_bytes('1e3 kB')`, "1024000"},
		{`SELECT pg_size_bytes('1.5E2 MB')`, "157286400"},
		{`SELECT pg_size_bytes('1e-1 kB')`, "102"},
		{`SELECT pg_size_bytes('0e999999')`, "0"},
	}
	for _, tc := range cases {
		pgScalarsW6ExpectVal(t, db, tc.q, tc.want)
	}

	pgScalarsW6ExpectNull(t, db, `SELECT pg_size_bytes(NULL)`)

	for _, q := range []string{
		`SELECT pg_size_bytes('')`,
		`SELECT pg_size_bytes('abc')`,
		`SELECT pg_size_bytes('1 EB')`,
		`SELECT pg_size_bytes('1 KiB')`,
		`SELECT pg_size_bytes('1e')`,
		`SELECT pg_size_bytes('1e999999')`,
		`SELECT pg_size_bytes('9223372036854775808')`,
		`SELECT pg_size_bytes('1 kB', '2 kB')`,
	} {
		pgScalarsW6ExpectErr(t, db, q)
	}
}

func TestPgScalarsW6_ArrayFill(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT array_fill(7, ARRAY[3])`, `[7,7,7]`},
		{`SELECT array_fill('x', ARRAY[2, 3])`, `[["x","x","x"],["x","x","x"]]`},
		{`SELECT array_fill(NULL, ARRAY[2])`, `[null,null]`},
		{`SELECT array_fill(1, ARRAY[2], ARRAY[1])`, `[1,1]`},
		{`SELECT array_fill(1, ARRAY[2, 0])`, `[]`},
		{`SELECT array_fill(5, '{2,2}')`, `[[5,5],[5,5]]`},
	}
	for _, tc := range cases {
		pgScalarsW6ExpectVal(t, db, tc.q, tc.want)
	}

	for _, q := range []string{
		`SELECT array_fill(1, NULL)`,
		`SELECT array_fill(1, ARRAY[2], NULL)`,
		`SELECT array_fill(1, ARRAY[-1])`,
		`SELECT array_fill(1, ARRAY[NULL])`,
		`SELECT array_fill(1, ARRAY[2, 3], ARRAY[1])`,
		`SELECT array_fill(1, ARRAY[2], ARRAY[2])`,
		`SELECT array_fill(1, ARRAY[1000, 1000])`,
		`SELECT array_fill(1, ARRAY[50000, 1, 1])`,
		`SELECT array_fill(array_fill(1, ARRAY[10]), ARRAY[10])`,
		`SELECT array_fill(1)`,
	} {
		pgScalarsW6ExpectErr(t, db, q)
	}
}

func TestPgScalarsW6_RegexpSubstr(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT regexp_substr('foobarbaz', 'b..')`, "bar"},
		{`SELECT regexp_substr('foobarbaz', 'b..', 5)`, "baz"},
		{`SELECT regexp_substr('foobarbaz', 'b..', 1, 2)`, "baz"},
		{`SELECT regexp_substr('foobarbaz', 'b(..)', 1, 2, '', 1)`, "az"},
		{`SELECT regexp_substr('FOOBARBAZ', 'b..', 1, 1, 'i')`, "BAR"},
		{`SELECT regexp_substr('a1b2c3', '[0-9]', 1, 3)`, "3"},
	}
	for _, tc := range cases {
		pgScalarsW6ExpectVal(t, db, tc.q, tc.want)
	}

	for _, q := range []string{
		`SELECT regexp_substr('foobar', 'xyz')`,
		`SELECT regexp_substr('ab', 'a(x)?b', 1, 1, '', 1)`,
		`SELECT regexp_substr('ab', 'ab', 1, 1, '', 2)`,
		`SELECT regexp_substr('ab', 'a', 10)`,
		`SELECT regexp_substr(NULL, 'a')`,
		`SELECT regexp_substr('ab', NULL)`,
		`SELECT regexp_substr('ab', 'a', NULL)`,
	} {
		pgScalarsW6ExpectNull(t, db, q)
	}

	for _, q := range []string{
		`SELECT regexp_substr('abc', 'a', 1, 1, 'g')`,
		`SELECT regexp_substr('abc', 'a', 0)`,
		`SELECT regexp_substr('abc', 'a', 1, 0)`,
		`SELECT regexp_substr('abc', 'a', 1, 1, '', -1)`,
		`SELECT regexp_substr('abc', '[unclosed')`,
		`SELECT regexp_substr('abc')`,
	} {
		pgScalarsW6ExpectErr(t, db, q)
	}
}

func TestPgScalarsW6_ExtractFields(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT EXTRACT(julian FROM '2000-01-01')`, "2451545"},
		{`SELECT EXTRACT(julian FROM '2000-01-01 12:00:00')`, "2451545.5"},
		{`SELECT EXTRACT(millennium FROM '2000-01-01')`, "2"},
		{`SELECT EXTRACT(millennium FROM '2001-01-01')`, "3"},
		{`SELECT EXTRACT(century FROM '2000-01-01')`, "20"},
		{`SELECT EXTRACT(century FROM '2001-01-01')`, "21"},
		{`SELECT EXTRACT(decade FROM '2024-06-15')`, "202"},
		{`SELECT EXTRACT(decade FROM '0000-06-15')`, "0"},
		{`SELECT EXTRACT(decade FROM '-0001-06-15')`, "-1"},
		{`SELECT EXTRACT(decade FROM '-0010-06-15')`, "-1"},
		{`SELECT EXTRACT(decade FROM '-0011-06-15')`, "-2"},
		{`SELECT EXTRACT(isoyear FROM '2006-01-01')`, "2005"},
		{`SELECT EXTRACT(isoyear FROM '2006-01-02')`, "2006"},
		{`SELECT EXTRACT(isodow FROM '2024-01-07')`, "7"},
		{`SELECT EXTRACT(isodow FROM '2024-01-08')`, "1"},
		{`SELECT EXTRACT(doy FROM '2024-03-01')`, "61"},
		{`SELECT EXTRACT(quarter FROM '2024-01-15')`, "1"},
		{`SELECT EXTRACT(quarter FROM '2024-05-15')`, "2"},
		{`SELECT EXTRACT(quarter FROM '2024-08-15')`, "3"},
		{`SELECT EXTRACT(quarter FROM '2024-11-15')`, "4"},
		{`SELECT EXTRACT(timezone FROM '2020-01-01 12:00:00+02:30')`, "9000"},
		{`SELECT EXTRACT(timezone_hour FROM '2020-01-01 12:00:00+02:30')`, "2"},
		{`SELECT EXTRACT(timezone_minute FROM '2020-01-01 12:00:00+02:30')`, "30"},
		{`SELECT EXTRACT(timezone FROM '2020-01-01 12:00:00-05:30')`, "-19800"},
		{`SELECT EXTRACT(timezone_hour FROM '2020-01-01 12:00:00-05:30')`, "-5"},
		{`SELECT EXTRACT(timezone_minute FROM '2020-01-01 12:00:00-05:30')`, "-30"},
		{`SELECT EXTRACT(timezone_hour FROM '2020-01-01 12:00:00-05')`, "-5"},
		{`SELECT EXTRACT(timezone FROM '2020-01-01 12:00:00')`, "0"},
	}
	for _, tc := range cases {
		pgScalarsW6ExpectVal(t, db, tc.q, tc.want)
	}

	pgScalarsW6ExpectErr(t, db, `SELECT EXTRACT(bogus_unit FROM '2020-01-01')`)
}

func TestPgScalarsW6_DateTruncUnits(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT DATE_TRUNC('millennium', '2001-02-16 20:38:40')`, "2001-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('millennium', '2000-02-16 20:38:40')`, "1001-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('century', '2001-02-16 20:38:40')`, "2001-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('century', '2000-02-16 20:38:40')`, "1901-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('decade', '2024-06-15 12:34:56')`, "2020-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('decade', '-0001-06-15')`, "-0010-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('decade', '-0010-06-15')`, "-0010-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('decade', '-0011-06-15')`, "-0020-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('quarter', '2024-08-15 12:34:56')`, "2024-07-01 00:00:00"},
		{`SELECT DATE_TRUNC('quarter', '2024-02-15 12:34:56')`, "2024-01-01 00:00:00"},
		{`SELECT DATE_TRUNC('milliseconds', '2024-08-15 12:34:56.789456')`, "2024-08-15 12:34:56.789"},
		{`SELECT DATE_TRUNC('milliseconds', '2024-08-15 12:34:56.000456')`, "2024-08-15 12:34:56"},
		{`SELECT DATE_TRUNC('microseconds', '2024-08-15 12:34:56.789456999')`, "2024-08-15 12:34:56.789456"},
		{`SELECT DATE_TRUNC('microseconds', '2024-08-15 12:34:56')`, "2024-08-15 12:34:56"},
	}
	for _, tc := range cases {
		pgScalarsW6ExpectVal(t, db, tc.q, tc.want)
	}

	pgScalarsW6ExpectErr(t, db, `SELECT DATE_TRUNC('bogus_unit', '2024-08-15 12:34:56')`)
}
