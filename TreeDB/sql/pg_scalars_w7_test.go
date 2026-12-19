package sql_test

import (
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"testing"
	_ "time/tzdata" // Exercise named zones and DST even on hosts without an IANA database.

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7ScalarsOpenDB(t *testing.T) (*sql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w7ScalarsQueryOne(t *testing.T, db *sql.DB, q string) (string, bool) {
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

func w7ScalarsExpectVal(t *testing.T, db *sql.DB, q, want string) {
	t.Helper()
	got, isNull := w7ScalarsQueryOne(t, db, q)
	if isNull {
		t.Fatalf("%s: got NULL, want %q", q, want)
	}
	if got != want {
		t.Fatalf("%s: got %q, want %q", q, got, want)
	}
}

func w7ScalarsExpectNull(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	got, isNull := w7ScalarsQueryOne(t, db, q)
	if !isNull {
		t.Fatalf("%s: got %q, want NULL", q, got)
	}
}

func w7ScalarsExpectErr(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	var raw any
	err := db.QueryRow(q).Scan(&raw)
	if err == nil {
		t.Fatalf("%s: expected error, got %v", q, raw)
	}
}

func w7ScalarsExec(t *testing.T, db *sql.DB, stmt string) {
	t.Helper()
	if _, err := db.Exec(stmt); err != nil {
		t.Fatalf("%s: unexpected error: %v", stmt, err)
	}
}

func TestPgScalarsW7_MakeDateAndTime(t *testing.T) {
	db, cleanup := w7ScalarsOpenDB(t)
	defer cleanup()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT make_date(2024, 2, 29)`, "2024-02-29"},
		{`SELECT make_date(2013, 7, 15)`, "2013-07-15"},
		{`SELECT make_date(-44, 3, 15)`, "0044-03-15 BC"},
		{`SELECT make_date(-1, 2, 29)`, "0001-02-29 BC"},
		{`SELECT make_time(8, 15, 23)`, "08:15:23"},
		{`SELECT make_time(8, 15, 23.5)`, "08:15:23.5"},
		{`SELECT make_time(24, 0, 0)`, "24:00:00"},
		{`SELECT make_timestamp(2013, 7, 15, 8, 15, 23.5)`, "2013-07-15 08:15:23.5"},
		{`SELECT make_timestamp(2024, 2, 28, 24, 0, 0)`, "2024-02-29 00:00:00"},
		{`SELECT make_timestamp(2023, 12, 31, 24, 0, 0)`, "2024-01-01 00:00:00"},
		{`SELECT make_timestamptz(2024, 1, 15, 12, 30, 0)`, "2024-01-15 12:30:00"},
		{`SELECT make_timestamptz(2024, 1, 15, 12, 30, 0, 'UTC')`, "2024-01-15 12:30:00"},
		{`SELECT make_timestamptz(2024, 1, 15, 12, 30, 0, '+05:30')`, "2024-01-15 07:00:00"},
		{`SELECT make_timestamptz(2024, 1, 15, 12, 30, 0, '-04:00')`, "2024-01-15 16:30:00"},
		{`SELECT make_timestamptz(2024, 1, 15, 12, 30, 0, 'EST')`, "2024-01-15 17:30:00"},
		{`SELECT make_timestamptz(2024, 7, 15, 12, 30, 0, 'America/New_York')`, "2024-07-15 16:30:00"},
	}
	for _, tc := range cases {
		w7ScalarsExpectVal(t, db, tc.q, tc.want)
	}

	for _, q := range []string{
		`SELECT make_date(NULL, 1, 1)`,
		`SELECT make_time(8, NULL, 0)`,
		`SELECT make_timestamp(2024, 1, 1, 0, 0, NULL)`,
		`SELECT make_timestamptz(2024, 1, 1, 0, 0, 0, NULL)`,
	} {
		w7ScalarsExpectNull(t, db, q)
	}

	for _, q := range []string{
		`SELECT make_date(0, 1, 1)`,
		`SELECT make_date(2023, 2, 29)`,
		`SELECT make_date(2024, 13, 1)`,
		`SELECT make_time(24, 0, 1)`,
		`SELECT make_time(25, 0, 0)`,
		`SELECT make_time(0, 60, 0)`,
		`SELECT make_time(0, 0, 60)`,
		`SELECT make_timestamp(2023, 2, 29, 0, 0, 0)`,
		`SELECT make_timestamptz(2024, 1, 1, 0, 0, 0, 'Not/A_Zone')`,
	} {
		w7ScalarsExpectErr(t, db, q)
	}
}

func TestPgScalarsW7_MakeInterval(t *testing.T) {
	db, cleanup := w7ScalarsOpenDB(t)
	defer cleanup()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT make_interval()`, "00:00:00"},
		{`SELECT make_interval(1, 2, 0, 3, 4, 5, 6)`, "1 year 2 mons 3 days 04:05:06"},
		{`SELECT make_interval(0, 14)`, "1 year 2 mons"},
		{`SELECT make_interval(0, 0, 2, 3)`, "17 days"},
		{`SELECT make_interval(days => 10)`, "10 days"},
		{`SELECT make_interval(hours => 2, mins => 30)`, "02:30:00"},
		{`SELECT make_interval(1, days => 5, secs => 1.5)`, "1 year 5 days 00:00:01.5"},
		{`SELECT make_interval(days => -1, hours => -2)`, "-1 day -02:00:00"},
	}
	for _, tc := range cases {
		w7ScalarsExpectVal(t, db, tc.q, tc.want)
	}

	w7ScalarsExpectNull(t, db, `SELECT make_interval(days => NULL)`)
	w7ScalarsExpectErr(t, db, `SELECT make_interval(bogus => 1)`)
	w7ScalarsExpectErr(t, db, `SELECT make_interval(days => 1, days => 2)`)
	// Overflow checks on secs, hours, years, weeks.
	w7ScalarsExpectErr(t, db, `SELECT make_interval(secs => 10000000000000)`)
	w7ScalarsExpectErr(t, db, `SELECT make_interval(secs => -10000000000000)`)
	w7ScalarsExpectErr(t, db, `SELECT make_interval(hours => 3000000000)`)
	w7ScalarsExpectErr(t, db, `SELECT make_interval(years => 1000000000000000000)`)
}

func TestPgScalarsW7_RegexpCountAndUUID(t *testing.T) {
	db, cleanup := w7ScalarsOpenDB(t)
	defer cleanup()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT regexp_count('123456789012', '\d\d\d', 2)`, "3"},
		{`SELECT regexp_count('ABCABCAXYaxy', 'A.')`, "3"},
		{`SELECT regexp_count('ABCABCAXYaxy', 'A.', 1, 'i')`, "4"},
		{`SELECT regexp_count('hello', 'z')`, "0"},
		{`SELECT regexp_count('abc', 'a', 10)`, "0"},
		{`SELECT regexp_instr('ABCDEF', 'c(.)(..)', 1, 1, 0, 'i')`, "3"},
		{`SELECT regexp_instr('ABCDEF', 'c(.)(..)', 1, 1, 0, 'i', 2)`, "5"},
	}
	for _, tc := range cases {
		w7ScalarsExpectVal(t, db, tc.q, tc.want)
	}

	w7ScalarsExpectNull(t, db, `SELECT regexp_count(NULL, 'a')`)
	w7ScalarsExpectNull(t, db, `SELECT regexp_count('abc', NULL)`)
	w7ScalarsExpectErr(t, db, `SELECT regexp_count('abc', 'a', 0)`)
	w7ScalarsExpectErr(t, db, `SELECT regexp_count('abc', 'a', 1, 'g')`)

	uuidRe := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	u1, isNull := w7ScalarsQueryOne(t, db, `SELECT gen_random_uuid()`)
	if isNull || !uuidRe.MatchString(u1) {
		t.Fatalf("gen_random_uuid() = %q (null=%v), want valid UUIDv4", u1, isNull)
	}
	w7ScalarsExpectErr(t, db, `SELECT gen_random_uuid(1)`)

	w7ScalarsExec(t, db, `CREATE TABLE w7_uuids (id INT PRIMARY KEY)`)
	w7ScalarsExec(t, db, `INSERT INTO w7_uuids VALUES (1), (2), (3), (4), (5)`)
	w7ScalarsExpectVal(t, db, `SELECT COUNT(DISTINCT gen_random_uuid()) FROM w7_uuids`, "5")
}

func TestPgScalarsW7_FormatTypeAndToCharPolish(t *testing.T) {
	db, cleanup := w7ScalarsOpenDB(t)
	defer cleanup()

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT format_type(23, -1)`, "integer"},
		{`SELECT format_type(1043, 24)`, "character varying(20)"},
		{`SELECT format_type(1114, 3)`, "timestamp(3) without time zone"},
		{`SELECT format_type(1184, 6)`, "timestamp(6) with time zone"},
		{`SELECT format_type(1083, 2)`, "time(2) without time zone"},
		{`SELECT format_type(1186, 4)`, "interval(4)"},
		{`SELECT format_type(1560, 8)`, "bit(8)"},
		{`SELECT format_type(1562, 16)`, "bit varying(16)"},
		{`SELECT format_type(869, -1)`, "inet"},
		{`SELECT format_type(3614, -1)`, "tsvector"},
		{`SELECT format_type(2205, -1)`, "regclass"},
		{`SELECT format_type(3904, -1)`, "int4range"},
		{`SELECT pg_typeof(42)`, "bigint"},
		{`SELECT pg_typeof('hi')`, "text"},
		// to_char polish tokens
		{`SELECT to_char('2024-07-15 13:05:09', 'YYYY-Q CC WW SSSS')`, "2024-3 21 29 47109"},
		{`SELECT to_char('2024-07-15 00:00:00', 'FMRM')`, "VII"},
		{`SELECT to_char('2024-07-15 00:00:00', 'FMrm')`, "vii"},
		{`SELECT to_char('2024-07-15 00:00:00', 'YYYY A.D.')`, "2024 A.D."},
		{`SELECT to_char('2024-01-01 00:00:00', 'J')`, "2460311"},
		{`SELECT to_char('2024-01-15 12:00:00', 'TZH:TZM')`, "+00:00"},
		// to_date / to_timestamp polish tokens
		{`SELECT to_date('2024-VII-15', 'YYYY-RM-DD')`, "2024-07-15"},
		{`SELECT to_date('Monday, 2024-07-15', 'Day, YYYY-MM-DD')`, "2024-07-15"},
		{`SELECT to_date('Mon 2024-07-15', 'Dy YYYY-MM-DD')`, "2024-07-15"},
		{`SELECT to_date('2460311', 'J')`, "2024-01-01"},
		{`SELECT to_timestamp('2024-07-15 47109', 'YYYY-MM-DD SSSS')`, "2024-07-15 13:05:09"},
	}
	for _, tc := range cases {
		w7ScalarsExpectVal(t, db, tc.q, tc.want)
	}
	w7ScalarsExpectNull(t, db, `SELECT format_type(NULL, -1)`)
}

func TestPgScalarsW7_OrderedAggregates(t *testing.T) {
	db, cleanup := w7ScalarsOpenDB(t)
	defer cleanup()

	w7ScalarsExec(t, db, `CREATE TABLE w7_items (id INT PRIMARY KEY, grp TEXT, name TEXT, score INT)`)
	w7ScalarsExec(t, db, `INSERT INTO w7_items VALUES
		(1, 'a', 'charlie', 30),
		(2, 'a', 'alice', 10),
		(3, 'a', 'bob', 20),
		(4, 'a', 'alice', 40),
		(5, 'b', 'zoe', 100),
		(6, 'b', NULL, 50)`)

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT array_agg(name ORDER BY score ASC) FROM w7_items WHERE grp = 'a'`, `["alice","bob","charlie","alice"]`},
		{`SELECT array_agg(name ORDER BY score DESC) FROM w7_items WHERE grp = 'a'`, `["alice","charlie","bob","alice"]`},
		{`SELECT array_agg(DISTINCT name ORDER BY name ASC) FROM w7_items WHERE grp = 'a'`, `["alice","bob","charlie"]`},
		{`SELECT array_agg(name ORDER BY score ASC) FROM w7_items WHERE grp = 'b'`, `[null,"zoe"]`},
		{`SELECT string_agg(name, ',' ORDER BY score ASC) FROM w7_items WHERE grp = 'a'`, `alice,bob,charlie,alice`},
		{`SELECT string_agg(name, '-' ORDER BY score DESC) FROM w7_items WHERE grp = 'a'`, `alice-charlie-bob-alice`},
		{`SELECT string_agg(DISTINCT name, '|' ORDER BY name DESC) FROM w7_items WHERE grp = 'a'`, `charlie|bob|alice`},
		{`SELECT string_agg(name, ',' ORDER BY score ASC) FROM w7_items WHERE grp = 'b'`, `zoe`},
		{`SELECT jsonb_agg(score ORDER BY id DESC) FROM w7_items WHERE grp = 'a'`, `[40,20,10,30]`},
		{`SELECT json_agg(name ORDER BY score ASC) FROM w7_items WHERE grp = 'b'`, `[null,"zoe"]`},
		// JSON-valued expressions are decoded instead of double-encoded, while plain text stays quoted.
		{`SELECT jsonb_agg('[1,2]'::json) FROM w7_items WHERE id = 1`, `[[1,2]]`},
		{`SELECT jsonb_agg(jsonb_set('{"a":1}'::jsonb, '{a}', '2')) FROM w7_items WHERE id = 1`, `[{"a":2}]`},
		{`SELECT jsonb_agg('[1,2]') FROM w7_items WHERE id = 1`, `["[1,2]"]`},
	}
	for _, tc := range cases {
		w7ScalarsExpectVal(t, db, tc.q, tc.want)
	}

	// STRING_AGG(DISTINCT val, delim) includes delimiter in distinctness comparison.
	w7ScalarsExec(t, db, `CREATE TABLE w7_sagg_distinct (id INT PRIMARY KEY, v TEXT, d TEXT)`)
	w7ScalarsExec(t, db, `INSERT INTO w7_sagg_distinct VALUES (1, 'a', ','), (2, 'a', ';'), (3, 'a', ',')`)
	w7ScalarsExpectVal(t, db, `SELECT string_agg(DISTINCT v, d ORDER BY d ASC) FROM w7_sagg_distinct`, `a;a`)

	// Empty input -> NULL for all ordered aggregates.
	w7ScalarsExpectNull(t, db, `SELECT array_agg(name ORDER BY id) FROM w7_items WHERE grp = 'none'`)
	w7ScalarsExpectNull(t, db, `SELECT string_agg(name, ',' ORDER BY id) FROM w7_items WHERE grp = 'none'`)
	w7ScalarsExpectNull(t, db, `SELECT jsonb_agg(name ORDER BY id) FROM w7_items WHERE grp = 'none'`)

	// GROUP BY with ordered aggregates.
	rows, err := db.Query(`SELECT grp, string_agg(name, ',' ORDER BY score ASC), array_agg(score ORDER BY score DESC) FROM w7_items GROUP BY grp ORDER BY grp ASC`)
	if err != nil {
		t.Fatalf("GROUP BY ordered agg err: %v", err)
	}
	defer func() { _ = rows.Close() }()
	type grpRow struct{ grp, names, scores string }
	var got []grpRow
	for rows.Next() {
		var r grpRow
		if err := rows.Scan(&r.grp, &r.names, &r.scores); err != nil {
			t.Fatalf("scan err: %v", err)
		}
		got = append(got, r)
	}
	want := []grpRow{
		{"a", "alice,bob,charlie,alice", "[40,30,20,10]"},
		{"b", "zoe", "[100,50]"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestPgScalarsW7_PercentileWithinGroup(t *testing.T) {
	db, cleanup := w7ScalarsOpenDB(t)
	defer cleanup()

	w7ScalarsExec(t, db, `CREATE TABLE w7_scores (id INT PRIMARY KEY, grp TEXT, val INT, label TEXT)`)
	w7ScalarsExec(t, db, `INSERT INTO w7_scores VALUES
		(1, 'even', 40, 'd'),
		(2, 'even', 10, 'a'),
		(3, 'even', 30, 'c'),
		(4, 'even', 20, 'b'),
		(5, 'even', NULL, NULL),
		(6, 'odd', 50, 'y'),
		(7, 'odd', 10, 'x'),
		(8, 'odd', 30, 'z')`)

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`, "25"},
		{`SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`, "17.5"},
		{`SELECT percentile_cont(0.0) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`, "10"},
		{`SELECT percentile_cont(1.0) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`, "40"},
		{`SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY val DESC) FROM w7_scores WHERE grp = 'even'`, "32.5"},
		{`SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'odd'`, "30"},
		{`SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`, "20"},
		{`SELECT percentile_disc(0.75) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`, "30"},
		{`SELECT percentile_disc(0.0) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`, "10"},
		{`SELECT percentile_disc(1.0) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`, "40"},
		{`SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY label) FROM w7_scores WHERE grp = 'even'`, "b"},
		{`SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY val DESC) FROM w7_scores WHERE grp = 'even'`, "30"},
	}
	for _, tc := range cases {
		w7ScalarsExpectVal(t, db, tc.q, tc.want)
	}

	w7ScalarsExpectNull(t, db, `SELECT percentile_cont(NULL) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`)
	w7ScalarsExpectNull(t, db, `SELECT percentile_disc(NULL) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`)
	w7ScalarsExpectNull(t, db, `SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'missing'`)
	w7ScalarsExpectNull(t, db, `SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'missing'`)
	w7ScalarsExpectErr(t, db, `SELECT percentile_cont(-0.1) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`)
	w7ScalarsExpectErr(t, db, `SELECT percentile_cont(1.1) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`)
	w7ScalarsExpectErr(t, db, `SELECT percentile_disc(1.5) WITHIN GROUP (ORDER BY val) FROM w7_scores WHERE grp = 'even'`)
}
