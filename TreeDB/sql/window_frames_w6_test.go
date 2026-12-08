package sql_test

import (
	stdsql "database/sql"
	"errors"
	"testing"
	"time"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func winFrameExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func TestWindowFramesW6_RowsAggregatesAndValueFuncs(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	winFrameExec(t, db, `CREATE TABLE wf_rows (id INT PRIMARY KEY, grp TEXT, val INT, off INT)`)
	for _, q := range []string{
		`INSERT INTO wf_rows (id, grp, val, off) VALUES (1, 'a', 10, 0)`,
		`INSERT INTO wf_rows (id, grp, val, off) VALUES (2, 'a', 20, 1)`,
		`INSERT INTO wf_rows (id, grp, val, off) VALUES (3, 'a', 20, 2)`,
		`INSERT INTO wf_rows (id, grp, val, off) VALUES (4, 'a', 30, 1)`,
		`INSERT INTO wf_rows (id, grp, val, off) VALUES (5, 'b', 100, 1)`,
		`INSERT INTO wf_rows (id, grp, val, off) VALUES (6, 'b', 200, 1)`,
	} {
		winFrameExec(t, db, q)
	}

	rows, err := db.Query(`
		SELECT
			id,
			SUM(val) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_sum,
			SUM(val) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO OTHERS) AS slide_sum,
			LAST_VALUE(val) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS part_last,
			FIRST_VALUE(val) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS next_first,
			COUNT(*) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS next_cnt,
			NTH_VALUE(val, 2) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS nth2,
			SUM(val) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS off PRECEDING) AS dyn_sum,
			SUM(val) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS BETWEEN 2 PRECEDING AND 3 PRECEDING) AS empty_sum,
			COUNT(*) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS BETWEEN 2 PRECEDING AND 3 PRECEDING) AS empty_cnt
		FROM wf_rows
		WHERE grp = 'a'
		ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query rows frames: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type rowRes struct {
		id       int64
		runSum   int64
		slideSum int64
		partLast int64
		nextF    stdsql.NullInt64
		nextCnt  int64
		nth2     stdsql.NullInt64
		dynSum   int64
		emptySum stdsql.NullInt64
		emptyCnt int64
	}
	var got []rowRes
	for rows.Next() {
		var r rowRes
		if err := rows.Scan(&r.id, &r.runSum, &r.slideSum, &r.partLast, &r.nextF, &r.nextCnt, &r.nth2, &r.dynSum, &r.emptySum, &r.emptyCnt); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}

	want := []rowRes{
		{1, 10, 30, 30, stdsql.NullInt64{Int64: 20, Valid: true}, 2, stdsql.NullInt64{}, 10, stdsql.NullInt64{}, 0},
		{2, 30, 50, 30, stdsql.NullInt64{Int64: 20, Valid: true}, 2, stdsql.NullInt64{Int64: 20, Valid: true}, 30, stdsql.NullInt64{}, 0},
		{3, 50, 70, 30, stdsql.NullInt64{Int64: 30, Valid: true}, 1, stdsql.NullInt64{Int64: 20, Valid: true}, 50, stdsql.NullInt64{}, 0},
		{4, 80, 50, 30, stdsql.NullInt64{}, 0, stdsql.NullInt64{Int64: 20, Valid: true}, 50, stdsql.NullInt64{}, 0},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}

	// Verify NTH_VALUE with NULL n returns NULL, and short-form ROWS CURRENT ROW works.
	var nthNull stdsql.NullInt64
	var curVal int64
	if err := db.QueryRow(`
		SELECT
			NTH_VALUE(val, NULL) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),
			SUM(val) OVER (ORDER BY id ROWS CURRENT ROW)
		FROM wf_rows WHERE id = 5
	`).Scan(&nthNull, &curVal); err != nil {
		t.Fatalf("short form query: %v", err)
	}
	if nthNull.Valid || curVal != 100 {
		t.Fatalf("got nthNull=%+v curVal=%d, want NULL and 100", nthNull, curVal)
	}

	// Scalar subquery inside frame offset expression.
	subRows, err := db.Query(`
		SELECT id, SUM(val) OVER (PARTITION BY grp ORDER BY val ASC, id ASC ROWS (SELECT 1) PRECEDING)
		FROM wf_rows WHERE grp = 'a' ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("subquery frame offset: %v", err)
	}
	defer func() { _ = subRows.Close() }()
	wantSub := []int64{10, 30, 40, 50}
	var gotSub []int64
	for subRows.Next() {
		var id, s int64
		if err := subRows.Scan(&id, &s); err != nil {
			t.Fatalf("scan sub: %v", err)
		}
		gotSub = append(gotSub, s)
	}
	if len(gotSub) != len(wantSub) {
		t.Fatalf("subquery offset rows: got %v, want %v", gotSub, wantSub)
	}
	for i := range wantSub {
		if gotSub[i] != wantSub[i] {
			t.Fatalf("subquery offset row %d: got %d, want %d", i, gotSub[i], wantSub[i])
		}
	}
}

func TestWindowFramesW6_RangePeerGroupsAndOffsets(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	winFrameExec(t, db, `CREATE TABLE wf_range (id INT PRIMARY KEY, k INT NULL)`)
	for _, q := range []string{
		`INSERT INTO wf_range (id, k) VALUES (1, 10)`,
		`INSERT INTO wf_range (id, k) VALUES (2, 15)`,
		`INSERT INTO wf_range (id, k) VALUES (3, 20)`,
		`INSERT INTO wf_range (id, k) VALUES (4, 35)`,
		`INSERT INTO wf_range (id, k) VALUES (5, NULL)`,
		`INSERT INTO wf_range (id, k) VALUES (6, NULL)`,
	} {
		winFrameExec(t, db, q)
	}

	// ASC NULLS LAST with RANGE offset.
	rows, err := db.Query(`
		SELECT
			id,
			SUM(k) OVER (ORDER BY k ASC NULLS LAST RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) AS asc_sum,
			COUNT(*) OVER (ORDER BY k ASC NULLS LAST RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) AS asc_cnt,
			SUM(k) OVER (ORDER BY k DESC NULLS FIRST RANGE BETWEEN 10 PRECEDING AND 5 FOLLOWING) AS desc_sum,
			COUNT(*) OVER (ORDER BY k DESC NULLS FIRST RANGE BETWEEN 10 PRECEDING AND 5 FOLLOWING) AS desc_cnt
		FROM wf_range
		ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query range offsets: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type rangeRes struct {
		id      int64
		ascSum  stdsql.NullInt64
		ascCnt  int64
		descSum stdsql.NullInt64
		descCnt int64
	}
	var got []rangeRes
	for rows.Next() {
		var r rangeRes
		if err := rows.Scan(&r.id, &r.ascSum, &r.ascCnt, &r.descSum, &r.descCnt); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	want := []rangeRes{
		{1, stdsql.NullInt64{Int64: 25, Valid: true}, 2, stdsql.NullInt64{Int64: 45, Valid: true}, 3},
		{2, stdsql.NullInt64{Int64: 45, Valid: true}, 3, stdsql.NullInt64{Int64: 45, Valid: true}, 3},
		{3, stdsql.NullInt64{Int64: 35, Valid: true}, 2, stdsql.NullInt64{Int64: 35, Valid: true}, 2},
		{4, stdsql.NullInt64{Int64: 35, Valid: true}, 1, stdsql.NullInt64{Int64: 35, Valid: true}, 1},
		{5, stdsql.NullInt64{}, 2, stdsql.NullInt64{}, 2},
		{6, stdsql.NullInt64{}, 2, stdsql.NullInt64{}, 2},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}

	// RANGE with TIMESTAMP + INTERVAL offset.
	winFrameExec(t, db, `CREATE TABLE wf_ts (id INT PRIMARY KEY, ts TIMESTAMP, v INT)`)
	base := time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
	winFrameExec(t, db, `INSERT INTO wf_ts (id, ts, v) VALUES (1, ?, 10)`, base)
	winFrameExec(t, db, `INSERT INTO wf_ts (id, ts, v) VALUES (2, ?, 20)`, base.Add(24*time.Hour))
	winFrameExec(t, db, `INSERT INTO wf_ts (id, ts, v) VALUES (3, ?, 30)`, base.Add(72*time.Hour))

	tsRows, err := db.Query(`
		SELECT id, SUM(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '1 day' PRECEDING AND INTERVAL '1 day' FOLLOWING)
		FROM wf_ts ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query timestamp range interval: %v", err)
	}
	defer func() { _ = tsRows.Close() }()
	wantTS := []int64{30, 30, 30}
	var gotTS []int64
	for tsRows.Next() {
		var id, s int64
		if err := tsRows.Scan(&id, &s); err != nil {
			t.Fatalf("scan ts: %v", err)
		}
		gotTS = append(gotTS, s)
	}
	if len(gotTS) != len(wantTS) {
		t.Fatalf("ts rows: got %v, want %v", gotTS, wantTS)
	}
	for i := range wantTS {
		if gotTS[i] != wantTS[i] {
			t.Fatalf("ts row %d: got %d, want %d", i, gotTS[i], wantTS[i])
		}
	}

	// Fractional-second timestamps must sort and search chronologically ('.' < 'Z' lexicographically).
	winFrameExec(t, db, `CREATE TABLE wf_ts_frac (id INT PRIMARY KEY, ts TIMESTAMP, v INT)`)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	winFrameExec(t, db, `INSERT INTO wf_ts_frac (id, ts, v) VALUES (1, ?, 10)`, t0)
	winFrameExec(t, db, `INSERT INTO wf_ts_frac (id, ts, v) VALUES (2, ?, 20)`, t0.Add(500*time.Millisecond))
	winFrameExec(t, db, `INSERT INTO wf_ts_frac (id, ts, v) VALUES (3, ?, 30)`, t0.Add(1000*time.Millisecond))

	fracRows, err := db.Query(`
		SELECT id, SUM(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '600 milliseconds' PRECEDING AND INTERVAL '600 milliseconds' FOLLOWING)
		FROM wf_ts_frac ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query fractional ts range: %v", err)
	}
	defer func() { _ = fracRows.Close() }()
	wantFrac := []int64{30, 60, 50}
	var gotFrac []int64
	for fracRows.Next() {
		var id, s int64
		if err := fracRows.Scan(&id, &s); err != nil {
			t.Fatalf("scan frac: %v", err)
		}
		gotFrac = append(gotFrac, s)
	}
	if len(gotFrac) != len(wantFrac) {
		t.Fatalf("frac rows: got %v, want %v", gotFrac, wantFrac)
	}
	for i := range wantFrac {
		if gotFrac[i] != wantFrac[i] {
			t.Fatalf("frac row %d: got %d, want %d", i, gotFrac[i], wantFrac[i])
		}
	}

	// Calendar month-end clamping: 2026-03-31 - 1 month == 2026-02-28 (not 2026-03-03).
	winFrameExec(t, db, `CREATE TABLE wf_ts_month (id INT PRIMARY KEY, ts TIMESTAMP, v INT)`)
	winFrameExec(t, db, `INSERT INTO wf_ts_month (id, ts, v) VALUES (1, ?, 10)`, time.Date(2026, 2, 28, 0, 0, 0, 0, time.UTC))
	winFrameExec(t, db, `INSERT INTO wf_ts_month (id, ts, v) VALUES (2, ?, 20)`, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	winFrameExec(t, db, `INSERT INTO wf_ts_month (id, ts, v) VALUES (3, ?, 30)`, time.Date(2026, 3, 31, 0, 0, 0, 0, time.UTC))

	monthRows, err := db.Query(`
		SELECT id, SUM(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '1 month' PRECEDING AND CURRENT ROW)
		FROM wf_ts_month ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query month clamping range: %v", err)
	}
	defer func() { _ = monthRows.Close() }()
	wantMonth := []int64{10, 30, 60}
	var gotMonth []int64
	for monthRows.Next() {
		var id, s int64
		if err := monthRows.Scan(&id, &s); err != nil {
			t.Fatalf("scan month: %v", err)
		}
		gotMonth = append(gotMonth, s)
	}
	if len(gotMonth) != len(wantMonth) {
		t.Fatalf("month rows: got %v, want %v", gotMonth, wantMonth)
	}
	for i := range wantMonth {
		if gotMonth[i] != wantMonth[i] {
			t.Fatalf("month row %d: got %d, want %d", i, gotMonth[i], wantMonth[i])
		}
	}

	// Microsecond precision in interval offsets.
	winFrameExec(t, db, `CREATE TABLE wf_ts_us (id INT PRIMARY KEY, ts TIMESTAMP, v INT)`)
	winFrameExec(t, db, `INSERT INTO wf_ts_us (id, ts, v) VALUES (1, ?, 10)`, t0)
	winFrameExec(t, db, `INSERT INTO wf_ts_us (id, ts, v) VALUES (2, ?, 20)`, t0.Add(1*time.Microsecond))
	winFrameExec(t, db, `INSERT INTO wf_ts_us (id, ts, v) VALUES (3, ?, 30)`, t0.Add(3*time.Microsecond))

	usRows, err := db.Query(`
		SELECT id, SUM(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '1 microsecond' PRECEDING AND CURRENT ROW)
		FROM wf_ts_us ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query microsecond range: %v", err)
	}
	defer func() { _ = usRows.Close() }()
	wantUS := []int64{10, 30, 30}
	var gotUS []int64
	for usRows.Next() {
		var id, s int64
		if err := usRows.Scan(&id, &s); err != nil {
			t.Fatalf("scan us: %v", err)
		}
		gotUS = append(gotUS, s)
	}
	if len(gotUS) != len(wantUS) {
		t.Fatalf("us rows: got %v, want %v", gotUS, wantUS)
	}
	for i := range wantUS {
		if gotUS[i] != wantUS[i] {
			t.Fatalf("us row %d: got %d, want %d", i, gotUS[i], wantUS[i])
		}
	}

	// Large day offset (> 292 years) must not overflow time.Duration.
	winFrameExec(t, db, `CREATE TABLE wf_ts_bigdays (id INT PRIMARY KEY, ts TIMESTAMP, v INT)`)
	winFrameExec(t, db, `INSERT INTO wf_ts_bigdays (id, ts, v) VALUES (1, ?, 10)`, time.Date(1700, 1, 1, 0, 0, 0, 0, time.UTC))
	winFrameExec(t, db, `INSERT INTO wf_ts_bigdays (id, ts, v) VALUES (2, ?, 20)`, time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC))
	winFrameExec(t, db, `INSERT INTO wf_ts_bigdays (id, ts, v) VALUES (3, ?, 30)`, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	bigRows, err := db.Query(`
		SELECT id, SUM(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '110000 days' PRECEDING AND CURRENT ROW)
		FROM wf_ts_bigdays ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query big days range: %v", err)
	}
	defer func() { _ = bigRows.Close() }()
	wantBig := []int64{10, 30, 50}
	var gotBig []int64
	for bigRows.Next() {
		var id, s int64
		if err := bigRows.Scan(&id, &s); err != nil {
			t.Fatalf("scan bigdays: %v", err)
		}
		gotBig = append(gotBig, s)
	}
	if len(gotBig) != len(wantBig) {
		t.Fatalf("bigdays rows: got %v, want %v", gotBig, wantBig)
	}
	for i := range wantBig {
		if gotBig[i] != wantBig[i] {
			t.Fatalf("bigdays row %d: got %d, want %d", i, gotBig[i], wantBig[i])
		}
	}

	// Mixed-sign positive interval ("1 day -1 hour" == +23 hours).
	winFrameExec(t, db, `CREATE TABLE wf_ts_mixed (id INT PRIMARY KEY, ts TIMESTAMP, v INT)`)
	winFrameExec(t, db, `INSERT INTO wf_ts_mixed (id, ts, v) VALUES (1, ?, 10)`, base)
	winFrameExec(t, db, `INSERT INTO wf_ts_mixed (id, ts, v) VALUES (2, ?, 20)`, base.Add(23*time.Hour))
	winFrameExec(t, db, `INSERT INTO wf_ts_mixed (id, ts, v) VALUES (3, ?, 30)`, base.Add(24*time.Hour))

	mixRows, err := db.Query(`
		SELECT id, SUM(v) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL '1 day -1 hour' PRECEDING AND CURRENT ROW)
		FROM wf_ts_mixed ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query mixed-sign interval range: %v", err)
	}
	defer func() { _ = mixRows.Close() }()
	wantMix := []int64{10, 30, 50}
	var gotMix []int64
	for mixRows.Next() {
		var id, s int64
		if err := mixRows.Scan(&id, &s); err != nil {
			t.Fatalf("scan mixed: %v", err)
		}
		gotMix = append(gotMix, s)
	}
	if len(gotMix) != len(wantMix) {
		t.Fatalf("mixed rows: got %v, want %v", gotMix, wantMix)
	}
	for i := range wantMix {
		if gotMix[i] != wantMix[i] {
			t.Fatalf("mixed row %d: got %d, want %d", i, gotMix[i], wantMix[i])
		}
	}

	// Exact int64 precision (> 2^53) with float64 RANGE offset (0.0 and fractional).
	winFrameExec(t, db, `CREATE TABLE wf_big_int (id INT PRIMARY KEY, k BIGINT)`)
	winFrameExec(t, db, `INSERT INTO wf_big_int (id, k) VALUES (1, 9007199254740993), (2, 9007199254740994), (3, 9007199254740995)`)

	bigIntRows, err := db.Query(`
		SELECT
			id,
			COUNT(*) OVER (ORDER BY k ASC RANGE BETWEEN 0.0 PRECEDING AND 0.0 FOLLOWING) AS eq_cnt,
			COUNT(*) OVER (ORDER BY k ASC RANGE BETWEEN 0.0 PRECEDING AND 1.5 FOLLOWING) AS frac_cnt
		FROM wf_big_int
		ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query big int float range: %v", err)
	}
	defer func() { _ = bigIntRows.Close() }()
	type bigIntRes struct {
		id, eqCnt, fracCnt int64
	}
	wantBigInt := []bigIntRes{{1, 1, 2}, {2, 1, 2}, {3, 1, 1}}
	var gotBigInt []bigIntRes
	for bigIntRows.Next() {
		var r bigIntRes
		if err := bigIntRows.Scan(&r.id, &r.eqCnt, &r.fracCnt); err != nil {
			t.Fatalf("scan big int: %v", err)
		}
		gotBigInt = append(gotBigInt, r)
	}
	if len(gotBigInt) != len(wantBigInt) {
		t.Fatalf("big int rows: got %+v, want %+v", gotBigInt, wantBigInt)
	}
	for i := range wantBigInt {
		if gotBigInt[i] != wantBigInt[i] {
			t.Fatalf("big int row %d: got %+v, want %+v", i, gotBigInt[i], wantBigInt[i])
		}
	}

	// Mixed int64 + larger float64 keys: int64 overflow boundary (MaxInt64 + 1) must stay finite.
	ovfRows, err := db.Query(`
		SELECT
			id,
			COUNT(*) OVER (
				ORDER BY CASE id WHEN 1 THEN 9223372036854775806 WHEN 2 THEN 9223372036854775807 ELSE 9223372036854777856.0 END ASC
				RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING
			)
		FROM wf_big_int
		ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query mixed int64/float64 overflow range: %v", err)
	}
	defer func() { _ = ovfRows.Close() }()
	wantOvf := []int64{2, 2, 1}
	var gotOvf []int64
	for ovfRows.Next() {
		var id, c int64
		if err := ovfRows.Scan(&id, &c); err != nil {
			t.Fatalf("scan ovf: %v", err)
		}
		gotOvf = append(gotOvf, c)
	}
	if len(gotOvf) != len(wantOvf) {
		t.Fatalf("ovf rows: got %v, want %v", gotOvf, wantOvf)
	}
	for i := range wantOvf {
		if gotOvf[i] != wantOvf[i] {
			t.Fatalf("ovf row %d: got %d, want %d", i, gotOvf[i], wantOvf[i])
		}
	}

	// Infinite float64 keys (±Infinity) stay in their own 0 PRECEDING..0 FOLLOWING frame.
	infRows, err := db.Query(`
		SELECT
			id,
			COUNT(*) OVER (
				ORDER BY CASE id WHEN 1 THEN CAST('-Infinity' AS DOUBLE PRECISION) WHEN 2 THEN 10.0 ELSE CAST('Infinity' AS DOUBLE PRECISION) END ASC
				RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING
			)
		FROM wf_big_int
		ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query infinite float64 range: %v", err)
	}
	defer func() { _ = infRows.Close() }()
	wantInf := []int64{1, 1, 1}
	var gotInf []int64
	for infRows.Next() {
		var id, c int64
		if err := infRows.Scan(&id, &c); err != nil {
			t.Fatalf("scan inf: %v", err)
		}
		gotInf = append(gotInf, c)
	}
	if len(gotInf) != len(wantInf) {
		t.Fatalf("inf rows: got %v, want %v", gotInf, wantInf)
	}
	for i := range wantInf {
		if gotInf[i] != wantInf[i] {
			t.Fatalf("inf row %d: got %d, want %d", i, gotInf[i], wantInf[i])
		}
	}

	// NaN keys sort below finite numbers in query.CompareValues; finite RANGE search must match.
	nanRows, err := db.Query(`
		SELECT
			id,
			COUNT(*) OVER (
				ORDER BY CASE id WHEN 1 THEN CAST('NaN' AS DOUBLE PRECISION) WHEN 2 THEN 1.0 ELSE 2.0 END ASC
				RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING
			)
		FROM wf_big_int
		ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query NaN float64 range: %v", err)
	}
	defer func() { _ = nanRows.Close() }()
	wantNaN := []int64{1, 1, 1}
	var gotNaN []int64
	for nanRows.Next() {
		var id, c int64
		if err := nanRows.Scan(&id, &c); err != nil {
			t.Fatalf("scan nan: %v", err)
		}
		gotNaN = append(gotNaN, c)
	}
	if len(gotNaN) != len(wantNaN) {
		t.Fatalf("nan rows: got %v, want %v", gotNaN, wantNaN)
	}
	for i := range wantNaN {
		if gotNaN[i] != wantNaN[i] {
			t.Fatalf("nan row %d: got %d, want %d", i, gotNaN[i], wantNaN[i])
		}
	}
}

func TestWindowFramesW6_GroupsMode(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	winFrameExec(t, db, `CREATE TABLE wf_groups (id INT PRIMARY KEY, val INT)`)
	for _, q := range []string{
		`INSERT INTO wf_groups (id, val) VALUES (1, 10)`,
		`INSERT INTO wf_groups (id, val) VALUES (2, 20)`,
		`INSERT INTO wf_groups (id, val) VALUES (3, 20)`,
		`INSERT INTO wf_groups (id, val) VALUES (4, 30)`,
	} {
		winFrameExec(t, db, q)
	}

	rows, err := db.Query(`
		SELECT
			id,
			SUM(val) OVER (ORDER BY val ASC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS g_slide,
			SUM(val) OVER (ORDER BY val ASC GROUPS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS g_prev,
			SUM(val) OVER (ORDER BY val ASC GROUPS CURRENT ROW) AS g_cur
		FROM wf_groups
		ORDER BY id ASC
	`)
	if err != nil {
		t.Fatalf("query groups frames: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type gRes struct {
		id     int64
		gSlide int64
		gPrev  stdsql.NullInt64
		gCur   int64
	}
	var got []gRes
	for rows.Next() {
		var r gRes
		if err := rows.Scan(&r.id, &r.gSlide, &r.gPrev, &r.gCur); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	want := []gRes{
		{1, 50, stdsql.NullInt64{}, 10},
		{2, 80, stdsql.NullInt64{Int64: 10, Valid: true}, 40},
		{3, 80, stdsql.NullInt64{Int64: 10, Valid: true}, 40},
		{4, 70, stdsql.NullInt64{Int64: 50, Valid: true}, 30},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestWindowFramesW6_GroupByAndEmptyTable(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	winFrameExec(t, db, `CREATE TABLE wf_gb (id INT PRIMARY KEY, grp INT, v INT)`)
	// Empty table first.
	rows, err := db.Query(`SELECT grp, SUM(v) OVER (ORDER BY grp ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf_gb`)
	if err != nil {
		t.Fatalf("empty table window frame: %v", err)
	}
	if rows.Next() {
		t.Fatalf("expected 0 rows on empty table")
	}
	_ = rows.Close()

	// GROUP BY + window frame preserves Frame through aggregate rewrite.
	winFrameExec(t, db, `INSERT INTO wf_gb (id, grp, v) VALUES (1, 1, 10), (2, 1, 5), (3, 2, 20), (4, 3, 30)`)
	gbRows, err := db.Query(`
		SELECT grp, SUM(SUM(v)) OVER (ORDER BY grp ASC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
		FROM wf_gb
		GROUP BY grp
		ORDER BY grp ASC
	`)
	if err != nil {
		t.Fatalf("group by + window frame: %v", err)
	}
	defer func() { _ = gbRows.Close() }()
	want := []int64{15, 35, 50}
	var got []int64
	for gbRows.Next() {
		var grp, s int64
		if err := gbRows.Scan(&grp, &s); err != nil {
			t.Fatalf("scan gb: %v", err)
		}
		got = append(got, s)
	}
	if len(got) != len(want) {
		t.Fatalf("gb rows: got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("gb row %d: got %d, want %d", i, got[i], want[i])
		}
	}
}

func TestWindowFramesW6_FailClosedAndErrors(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	winFrameExec(t, db, `CREATE TABLE wf_err (id INT PRIMARY KEY, k INT, s TEXT)`)
	winFrameExec(t, db, `INSERT INTO wf_err (id, k, s) VALUES (1, 10, 'a'), (2, 20, 'b')`)

	unsupported := []string{
		`SELECT SUM(k) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY s RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS (ROW_NUMBER() OVER ()) PRECEDING) FROM wf_err`,
	}
	for _, q := range unsupported {
		if _, err := db.Query(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("query %q: err=%v, want ErrUnsupportedSQL", q, err)
		}
	}

	syntaxErrs := []string{
		`SELECT SUM(k) OVER (ORDER BY id ROWS UNBOUNDED FOLLOWING) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS 1 FOLLOWING) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM wf_err`,
		`SELECT SUM(k) OVER (GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf_err`,
		`SELECT SUM(k) OVER (RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id, k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS -1 PRECEDING) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS NULL PRECEDING) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY id ROWS 'abc' PRECEDING) FROM wf_err`,
		`SELECT SUM(k) OVER (ORDER BY k RANGE -5 PRECEDING) FROM wf_err`,
		`SELECT NTH_VALUE(k, 0) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM wf_err`,
		`SELECT NTH_VALUE(k, -1) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM wf_err`,
	}
	for _, q := range syntaxErrs {
		if _, err := db.Query(q); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("query %q: err=%v, want ErrSyntax", q, err)
		}
	}
}
