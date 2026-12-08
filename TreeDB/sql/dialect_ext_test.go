package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openPersistentTestDB(t *testing.T, dir string) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := tdbsql.OpenDB(mgr)
	return db, mgr, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = cleanup()
	}
}

func TestSQLDialect_LiteralSelect(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	var one int64
	if err := db.QueryRow(`SELECT 1`).Scan(&one); err != nil || one != 1 {
		t.Fatalf("SELECT 1: got (%d, %v), want (1, nil)", one, err)
	}

	var sum int64
	if err := db.QueryRow(`SELECT 1 + 2 AS s`).Scan(&sum); err != nil || sum != 3 {
		t.Fatalf("SELECT 1 + 2 AS s: got (%d, %v), want (3, nil)", sum, err)
	}

	var low string
	if err := db.QueryRow(`SELECT LOWER('ABC')`).Scan(&low); err != nil || low != "abc" {
		t.Fatalf("SELECT LOWER('ABC'): got (%q, %v), want (\"abc\", nil)", low, err)
	}

	var ver string
	if err := db.QueryRow(`SELECT version()`).Scan(&ver); err != nil || ver == "" {
		t.Fatalf("SELECT version(): got (%q, %v), want non-empty string", ver, err)
	}

	var psum int64
	if err := db.QueryRow(`SELECT ? + ? AS total`, int64(10), int64(32)).Scan(&psum); err != nil || psum != 42 {
		t.Fatalf("SELECT ? + ?: got (%d, %v), want (42, nil)", psum, err)
	}

	rows, err := db.Query(`SELECT 1 WHERE 1 = 0`)
	if err != nil {
		t.Fatalf("SELECT 1 WHERE 1=0: %v", err)
	}
	if rows.Next() {
		t.Fatalf("expected 0 rows for SELECT 1 WHERE 1=0")
	}
	_ = rows.Close()

	if _, err := db.Query(`SELECT *`); err == nil {
		t.Fatalf("expected error for SELECT * without FROM")
	}
}

func TestSQLDialect_CTE(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE sales (id INT PRIMARY KEY, dept TEXT, amount INT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for _, q := range []string{
		`INSERT INTO sales (id, dept, amount) VALUES (1, 'eng', 100)`,
		`INSERT INTO sales (id, dept, amount) VALUES (2, 'eng', 250)`,
		`INSERT INTO sales (id, dept, amount) VALUES (3, 'ops', 50)`,
		`INSERT INTO sales (id, dept, amount) VALUES (4, 'ops', 150)`,
		`INSERT INTO sales (id, dept, amount) VALUES (5, 'hr', 80)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	// Chained CTEs with column alias list on the second CTE.
	rows, err := db.Query(`
		WITH dept_totals AS (
			SELECT dept, SUM(amount) AS total FROM sales GROUP BY dept
		),
		high_depts (d, tot) AS (
			SELECT dept, total FROM dept_totals WHERE total >= 150
		)
		SELECT d, tot FROM high_depts ORDER BY tot DESC
	`)
	if err != nil {
		t.Fatalf("chained CTE query: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type rowRes struct {
		dept string
		tot  int64
	}
	var got []rowRes
	for rows.Next() {
		var r rowRes
		if err := rows.Scan(&r.dept, &r.tot); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	want := []rowRes{{"eng", 350}, {"ops", 200}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("chained CTE got %+v, want %+v", got, want)
	}

	// WITH RECURSIVE SEARCH/CYCLE must fail closed with ErrUnsupportedSQL.
	if _, err := db.Query(`WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x FROM r) SEARCH DEPTH FIRST BY x SET o SELECT * FROM r`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("WITH RECURSIVE err=%v, want ErrUnsupportedSQL", err)
	}

	// Memory bound enforcement on CTE materialization.
	tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(64))
	defer func() { _ = tightDB.Close() }()
	if _, err := tightDB.Query(`WITH big AS (SELECT id, dept, amount FROM sales) SELECT id FROM big`); err == nil {
		t.Fatalf("expected memory limit error on tight MaxMemoryBytes")
	}
}

func TestSQLDialect_Subqueries(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE users (id INT PRIMARY KEY, name TEXT, tier INT)`); err != nil {
		t.Fatalf("create users: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NULL, amount INT)`); err != nil {
		t.Fatalf("create orders: %v", err)
	}
	for _, q := range []string{
		`INSERT INTO users (id, name, tier) VALUES (1, 'alice', 10)`,
		`INSERT INTO users (id, name, tier) VALUES (2, 'bob', 20)`,
		`INSERT INTO users (id, name, tier) VALUES (3, 'carol', 30)`,
		`INSERT INTO orders (id, user_id, amount) VALUES (10, 1, 50)`,
		`INSERT INTO orders (id, user_id, amount) VALUES (11, 1, 120)`,
		`INSERT INTO orders (id, user_id, amount) VALUES (12, 2, 15)`,
		`INSERT INTO orders (id, user_id, amount) VALUES (13, NULL, 99)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	// 1. Derived table in FROM.
	rows, err := db.Query(`
		SELECT sub.user_id, sub.cnt
		FROM (SELECT user_id, COUNT(*) AS cnt FROM orders WHERE user_id IS NOT NULL GROUP BY user_id) AS sub
		ORDER BY sub.cnt DESC
	`)
	if err != nil {
		t.Fatalf("derived table: %v", err)
	}
	var uids []int64
	var cnts []int64
	for rows.Next() {
		var u, c int64
		if err := rows.Scan(&u, &c); err != nil {
			t.Fatalf("scan: %v", err)
		}
		uids = append(uids, u)
		cnts = append(cnts, c)
	}
	_ = rows.Close()
	if len(uids) != 2 || uids[0] != 1 || cnts[0] != 2 || uids[1] != 2 || cnts[1] != 1 {
		t.Fatalf("derived table got uids=%v cnts=%v", uids, cnts)
	}

	// 2. IN subquery.
	rows, err = db.Query(`SELECT name FROM users WHERE id IN (SELECT user_id FROM orders WHERE user_id IS NOT NULL) ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("IN subquery: %v", err)
	}
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("scan: %v", err)
		}
		names = append(names, n)
	}
	_ = rows.Close()
	if len(names) != 2 || names[0] != "alice" || names[1] != "bob" {
		t.Fatalf("IN subquery got %v, want [alice bob]", names)
	}

	// 3. NOT IN subquery with SQL 3-valued NULL semantics:
	// orders.user_id contains NULL, so `id NOT IN (SELECT user_id FROM orders)` MUST return 0 rows!
	rows, err = db.Query(`SELECT name FROM users WHERE id NOT IN (SELECT user_id FROM orders)`)
	if err != nil {
		t.Fatalf("NOT IN with NULL: %v", err)
	}
	if rows.Next() {
		t.Fatalf("expected 0 rows for NOT IN when subquery contains NULL")
	}
	_ = rows.Close()

	// NOT IN without NULL returns carol.
	var onlyCarol string
	if err := db.QueryRow(`SELECT name FROM users WHERE id NOT IN (SELECT user_id FROM orders WHERE user_id IS NOT NULL)`).Scan(&onlyCarol); err != nil || onlyCarol != "carol" {
		t.Fatalf("NOT IN without NULL: got (%q, %v), want (carol, nil)", onlyCarol, err)
	}

	// 4. Uncorrelated EXISTS / NOT EXISTS.
	var cExists int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM users WHERE EXISTS (SELECT 1 FROM orders WHERE amount > 100)`).Scan(&cExists); err != nil || cExists != 3 {
		t.Fatalf("uncorrelated EXISTS: got (%d, %v), want 3", cExists, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM users WHERE NOT EXISTS (SELECT 1 FROM orders WHERE amount > 1000)`).Scan(&cExists); err != nil || cExists != 3 {
		t.Fatalf("uncorrelated NOT EXISTS: got (%d, %v), want 3", cExists, err)
	}

	// 5. Correlated equality EXISTS and NOT EXISTS.
	rows, err = db.Query(`
		SELECT u.name FROM users u
		WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id AND o.amount >= 50)
		ORDER BY u.id ASC
	`)
	if err != nil {
		t.Fatalf("correlated EXISTS: %v", err)
	}
	names = nil
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("scan: %v", err)
		}
		names = append(names, n)
	}
	_ = rows.Close()
	if len(names) != 1 || names[0] != "alice" {
		t.Fatalf("correlated EXISTS got %v, want [alice]", names)
	}

	rows, err = db.Query(`
		SELECT u.name FROM users u
		WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)
		ORDER BY u.id ASC
	`)
	if err != nil {
		t.Fatalf("correlated NOT EXISTS: %v", err)
	}
	names = nil
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("scan: %v", err)
		}
		names = append(names, n)
	}
	_ = rows.Close()
	if len(names) != 1 || names[0] != "carol" {
		t.Fatalf("correlated NOT EXISTS got %v, want [carol]", names)
	}

	// 6. Uncorrelated scalar subquery: 1 row, 0 rows -> NULL, >1 rows -> error.
	var maxAmt int64
	if err := db.QueryRow(`SELECT (SELECT MAX(amount) FROM orders)`).Scan(&maxAmt); err != nil || maxAmt != 120 {
		t.Fatalf("scalar subquery 1 row: got (%d, %v), want 120", maxAmt, err)
	}
	var nullAmt stdsql.NullInt64
	if err := db.QueryRow(`SELECT (SELECT amount FROM orders WHERE amount > 9999)`).Scan(&nullAmt); err != nil || nullAmt.Valid {
		t.Fatalf("scalar subquery 0 rows: got (%+v, %v), want NULL", nullAmt, err)
	}
	if _, err := db.Query(`SELECT (SELECT amount FROM orders)`); err == nil {
		t.Fatalf("expected error for scalar subquery returning >1 rows")
	}

	// Scalar subquery in WHERE.
	var topUser string
	if err := db.QueryRow(`SELECT name FROM users WHERE id = (SELECT user_id FROM orders WHERE amount = 120)`).Scan(&topUser); err != nil || topUser != "alice" {
		t.Fatalf("scalar subquery in WHERE: got (%q, %v), want alice", topUser, err)
	}

	// 7. Fail-closed boundaries: correlated scalar, correlated IN, non-equality correlated EXISTS.
	failClosed := []string{
		`SELECT u.name, (SELECT COUNT(*) FROM orders o WHERE o.user_id = u.id) FROM users u`,
		`SELECT u.name FROM users u WHERE u.tier IN (SELECT o.amount FROM orders o WHERE o.user_id = u.id)`,
		`SELECT u.name FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.amount > u.tier)`,
	}
	for _, q := range failClosed {
		if _, err := db.Query(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("query %q: err=%v, want ErrUnsupportedSQL", q, err)
		}
	}
}

func TestSQLDialect_WindowFunctions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE emp_win (id INT PRIMARY KEY, dept TEXT, name TEXT, salary INT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for _, q := range []string{
		`INSERT INTO emp_win (id, dept, name, salary) VALUES (1, 'eng', 'a', 100)`,
		`INSERT INTO emp_win (id, dept, name, salary) VALUES (2, 'eng', 'b', 200)`,
		`INSERT INTO emp_win (id, dept, name, salary) VALUES (3, 'eng', 'c', 200)`,
		`INSERT INTO emp_win (id, dept, name, salary) VALUES (4, 'eng', 'd', 300)`,
		`INSERT INTO emp_win (id, dept, name, salary) VALUES (5, 'ops', 'e', 150)`,
		`INSERT INTO emp_win (id, dept, name, salary) VALUES (6, 'ops', 'f', 250)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	// Ranking + navigation + RANGE peer-group running sum & LAST_VALUE.
	rows, err := db.Query(`
		SELECT
			name,
			ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary ASC, name ASC) AS rn,
			RANK() OVER (PARTITION BY dept ORDER BY salary ASC) AS rnk,
			DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary ASC) AS drnk,
			LAG(salary, 1, 0) OVER (PARTITION BY dept ORDER BY salary ASC, name ASC) AS prev_sal,
			LEAD(salary, 1, -1) OVER (PARTITION BY dept ORDER BY salary ASC, name ASC) AS next_sal,
			FIRST_VALUE(name) OVER (PARTITION BY dept ORDER BY salary ASC, name ASC) AS first_n,
			LAST_VALUE(salary) OVER (PARTITION BY dept ORDER BY salary ASC) AS last_peer_sal,
			SUM(salary) OVER (PARTITION BY dept ORDER BY salary ASC) AS run_sum,
			COUNT(*) OVER (PARTITION BY dept) AS dept_cnt,
			AVG(salary) OVER (PARTITION BY dept) AS dept_avg,
			MIN(salary) OVER (PARTITION BY dept) AS dept_min,
			MAX(salary) OVER (PARTITION BY dept) AS dept_max
		FROM emp_win
		WHERE dept = 'eng'
		ORDER BY name ASC
	`)
	if err != nil {
		t.Fatalf("window query: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type winRow struct {
		name                         string
		rn, rnk, drnk                int64
		prevSal, nextSal             int64
		firstN                       string
		lastPeerSal, runSum, deptCnt int64
		deptAvg                      float64
		deptMin, deptMax             int64
	}
	var got []winRow
	for rows.Next() {
		var r winRow
		if err := rows.Scan(
			&r.name, &r.rn, &r.rnk, &r.drnk,
			&r.prevSal, &r.nextSal, &r.firstN,
			&r.lastPeerSal, &r.runSum, &r.deptCnt, &r.deptAvg, &r.deptMin, &r.deptMax,
		); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	// For dept='eng': salaries 100 (a), 200 (b), 200 (c), 300 (d).
	// Under SQL RANGE peer-group semantics for ORDER BY salary ASC:
	// - a (100): rn=1, rnk=1, drnk=1, run_sum=100
	// - b (200): rn=2, rnk=2, drnk=2, run_sum=500 (100+200+200 because b & c are peers!)
	// - c (200): rn=3, rnk=2, drnk=2, run_sum=500
	// - d (300): rn=4, rnk=4, drnk=3, run_sum=800
	want := []winRow{
		{"a", 1, 1, 1, 0, 200, "a", 100, 100, 4, 200, 100, 300},
		{"b", 2, 2, 2, 100, 200, "a", 200, 500, 4, 200, 100, 300},
		{"c", 3, 2, 2, 200, 300, "a", 200, 500, 4, 200, 100, 300},
		{"d", 4, 4, 3, 200, -1, "a", 300, 800, 4, 200, 100, 300},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}

	// Fail-closed: unsupported frame exclusions and window in WHERE.
	for _, q := range []string{
		`SELECT SUM(salary) OVER (ORDER BY salary ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM emp_win`,
		`SELECT SUM(salary) OVER (ORDER BY salary RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM emp_win`,
		`SELECT name FROM emp_win WHERE ROW_NUMBER() OVER (ORDER BY salary) = 1`,
	} {
		if _, err := db.Query(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("query %q: err=%v, want ErrUnsupportedSQL", q, err)
		}
	}
}

func TestSQLDialect_RightAndFullJoins(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE lj (id INT PRIMARY KEY, k INT NULL, lval TEXT)`); err != nil {
		t.Fatalf("create lj: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE rj (id INT PRIMARY KEY, k INT NULL, rval TEXT)`); err != nil {
		t.Fatalf("create rj: %v", err)
	}
	for _, q := range []string{
		`INSERT INTO lj (id, k, lval) VALUES (1, 10, 'L1')`,
		`INSERT INTO lj (id, k, lval) VALUES (2, 20, 'L2')`,
		`INSERT INTO lj (id, k, lval) VALUES (3, NULL, 'LN')`,
		`INSERT INTO rj (id, k, rval) VALUES (1, 20, 'R2')`,
		`INSERT INTO rj (id, k, rval) VALUES (2, 30, 'R3')`,
		`INSERT INTO rj (id, k, rval) VALUES (3, NULL, 'RN')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	// RIGHT OUTER JOIN
	rows, err := db.Query(`SELECT l.lval, r.rval FROM lj l RIGHT OUTER JOIN rj r ON l.k = r.k ORDER BY r.id ASC`)
	if err != nil {
		t.Fatalf("RIGHT OUTER JOIN: %v", err)
	}
	var rightGot [][2]string
	for rows.Next() {
		var lv, rv stdsql.NullString
		if err := rows.Scan(&lv, &rv); err != nil {
			t.Fatalf("scan: %v", err)
		}
		ls, rs := "NULL", "NULL"
		if lv.Valid {
			ls = lv.String
		}
		if rv.Valid {
			rs = rv.String
		}
		rightGot = append(rightGot, [2]string{ls, rs})
	}
	_ = rows.Close()
	wantRight := [][2]string{{"L2", "R2"}, {"NULL", "R3"}, {"NULL", "RN"}}
	if len(rightGot) != len(wantRight) {
		t.Fatalf("RIGHT JOIN got %v, want %v", rightGot, wantRight)
	}
	for i := range wantRight {
		if rightGot[i] != wantRight[i] {
			t.Fatalf("RIGHT JOIN row %d: got %v, want %v", i, rightGot[i], wantRight[i])
		}
	}

	// FULL OUTER JOIN
	rows, err = db.Query(`SELECT l.lval, r.rval FROM lj l FULL OUTER JOIN rj r ON l.k = r.k`)
	if err != nil {
		t.Fatalf("FULL OUTER JOIN: %v", err)
	}
	gotSet := make(map[[2]string]int)
	for rows.Next() {
		var lv, rv stdsql.NullString
		if err := rows.Scan(&lv, &rv); err != nil {
			t.Fatalf("scan: %v", err)
		}
		ls, rs := "NULL", "NULL"
		if lv.Valid {
			ls = lv.String
		}
		if rv.Valid {
			rs = rv.String
		}
		gotSet[[2]string{ls, rs}]++
	}
	_ = rows.Close()
	wantFull := [][2]string{
		{"L1", "NULL"},
		{"L2", "R2"},
		{"LN", "NULL"},
		{"NULL", "R3"},
		{"NULL", "RN"},
	}
	if len(gotSet) != len(wantFull) {
		t.Fatalf("FULL JOIN got %v, want %v", gotSet, wantFull)
	}
	for _, p := range wantFull {
		if gotSet[p] != 1 {
			t.Fatalf("FULL JOIN missing %v in %v", p, gotSet)
		}
	}
}

func TestSQLDDL_Extended(t *testing.T) {
	dir := t.TempDir()
	mgr, closeMgr := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)
	closeDB := func() {
		_ = db.Close()
		closeMgr()
	}

	// 1. DROP INDEX [IF EXISTS] idx ON tbl (B-Tree, Text, Vector) + fail-closed without ON tbl.
	if _, err := db.Exec(`CREATE TABLE items (id INT PRIMARY KEY, name TEXT, body TEXT, emb VECTOR)`); err != nil {
		t.Fatalf("create items: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_name ON items (name)`); err != nil {
		t.Fatalf("create btree index: %v", err)
	}
	if _, err := db.Exec(`CREATE TEXT INDEX idx_body ON items (body)`); err != nil {
		t.Fatalf("create text index: %v", err)
	}
	if _, err := db.Exec(`CREATE VECTOR INDEX idx_emb ON items (emb) WITH (dimensions = 2, metric = 'cosine')`); err != nil {
		t.Fatalf("create vector index: %v", err)
	}
	if _, err := db.Exec(`DROP INDEX idx_name ON items`); err != nil {
		t.Fatalf("DROP INDEX btree: %v", err)
	}
	if _, err := db.Exec(`DROP INDEX idx_body ON items`); err != nil {
		t.Fatalf("DROP INDEX text: %v", err)
	}
	if _, err := db.Exec(`DROP INDEX idx_emb ON items`); err != nil {
		t.Fatalf("DROP INDEX vector: %v", err)
	}
	if _, err := db.Exec(`DROP INDEX idx_name ON items`); err == nil {
		t.Fatalf("expected error dropping missing index without IF EXISTS")
	}
	if _, err := db.Exec(`DROP INDEX IF EXISTS idx_name ON items`); err != nil {
		t.Fatalf("DROP INDEX IF EXISTS missing: %v", err)
	}
	if _, err := db.Exec(`DROP INDEX idx_name`); !errors.Is(err, collections.ErrIndexNotFound) {
		t.Fatalf("DROP INDEX without ON tbl (missing) err=%v, want ErrIndexNotFound", err)
	}

	// 2. TRUNCATE TABLE (preserves schema + indexes, survives reopen).
	if _, err := db.Exec(`CREATE INDEX idx_name2 ON items (name)`); err != nil {
		t.Fatalf("recreate index: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (id, name, body) VALUES (1, 'one', 'hello'), (2, 'two', 'world')`); err != nil {
		t.Fatalf("insert items: %v", err)
	}
	if _, err := db.Exec(`TRUNCATE TABLE items`); err != nil {
		t.Fatalf("TRUNCATE TABLE: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("count after TRUNCATE: got (%d, %v), want 0", cnt, err)
	}

	// 3. ALTER TABLE ADD COLUMN on EngineRow (persisted across reopen) + fail-closed checks.
	if _, err := db.Exec(`INSERT INTO items (id, name, body) VALUES (10, 'ten', 'txt')`); err != nil {
		t.Fatalf("insert after truncate: %v", err)
	}
	// NOT NULL on non-empty table must fail.
	if _, err := db.Exec(`ALTER TABLE items ADD COLUMN required_col INT NOT NULL`); err == nil {
		t.Fatalf("expected error adding NOT NULL column to non-empty table")
	}
	// Duplicate column must fail.
	if _, err := db.Exec(`ALTER TABLE items ADD COLUMN name TEXT`); err == nil {
		t.Fatalf("expected error adding duplicate column")
	}
	// Nullable column succeeds on non-empty table.
	if _, err := db.Exec(`ALTER TABLE items ADD COLUMN score INT NULL`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN nullable: %v", err)
	}
	// RENAME fails closed with ErrUnsupportedSQL.
	if _, err := db.Exec(`ALTER TABLE items RENAME TO items2`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ALTER TABLE RENAME err=%v, want ErrUnsupportedSQL", err)
	}
	// Schemaless EngineDocument ALTER TABLE ADD COLUMN succeeds as no-op validation.
	if _, err := db.Exec(`CREATE TABLE doc_tbl ENGINE = document`); err != nil {
		t.Fatalf("create doc_tbl: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE doc_tbl ADD COLUMN extra TEXT`); err != nil {
		t.Fatalf("ALTER TABLE on EngineDocument: %v", err)
	}

	// 4. CREATE [OR REPLACE] VIEW & DROP VIEW + _treedb_sql_views hidden from SHOW TABLES + collisions + cycles.
	if _, err := db.Exec(`CREATE VIEW v_items AS SELECT id, name, score FROM items`); err != nil {
		t.Fatalf("CREATE VIEW: %v", err)
	}
	if _, err := db.Exec(`CREATE VIEW items AS SELECT id FROM items`); err == nil {
		t.Fatalf("expected error on view colliding with existing table")
	}
	if _, err := db.Exec(`CREATE VIEW v_items AS SELECT id FROM items`); err == nil {
		t.Fatalf("expected error on duplicate view without OR REPLACE")
	}
	if _, err := db.Exec(`CREATE OR REPLACE VIEW v_items AS SELECT id, name, score FROM items WHERE id >= 10`); err != nil {
		t.Fatalf("CREATE OR REPLACE VIEW: %v", err)
	}
	// Cyclic views: v_cyc1 -> v_cyc2 -> v_cyc1.
	if _, err := db.Exec(`CREATE VIEW v_cyc1 AS SELECT * FROM v_cyc2`); err != nil {
		t.Fatalf("create v_cyc1: %v", err)
	}
	if _, err := db.Exec(`CREATE VIEW v_cyc2 AS SELECT * FROM v_cyc1`); err != nil {
		t.Fatalf("create v_cyc2: %v", err)
	}
	if _, err := db.Query(`SELECT * FROM v_cyc1`); err == nil || !strings.Contains(strings.ToLower(err.Error()), "cycl") {
		t.Fatalf("expected cyclic view error, got %v", err)
	}

	// SHOW TABLES must hide _treedb_sql_views.
	rows, err := db.Query(`SHOW TABLES`)
	if err != nil {
		t.Fatalf("SHOW TABLES: %v", err)
	}
	for rows.Next() {
		var name, eng, layout, docFmt string
		var hasCol bool
		var idxCnt int64
		if err := rows.Scan(&name, &eng, &layout, &docFmt, &hasCol, &idxCnt); err != nil {
			t.Fatalf("scan SHOW TABLES: %v", err)
		}
		if name == "_treedb_sql_views" {
			t.Fatalf("SHOW TABLES must hide reserved _treedb_sql_views collection")
		}
	}
	_ = rows.Close()

	// Checkpoint & Reopen to verify durability of TRUNCATE, ALTER TABLE ADD COLUMN, and VIEWs.
	if err := mgr.CheckpointStorage(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	closeDB()

	mgr2, closeMgr2 := openNonWALBackendTestManager(t, dir)
	db2 := tdbsql.OpenDB(mgr2)
	defer func() {
		_ = db2.Close()
		closeMgr2()
	}()

	// Verify ALTER TABLE ADD COLUMN survived reopen: existing row has score=NULL, new row accepts score=99.
	if _, err := db2.Exec(`INSERT INTO items (id, name, body, score) VALUES (20, 'twenty', 'b2', 99)`); err != nil {
		t.Fatalf("insert with new column after reopen: %v", err)
	}
	rows, err = db2.Query(`SELECT id, name, score FROM v_items ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("query view after reopen: %v", err)
	}
	type itemRow struct {
		id    int64
		name  string
		score stdsql.NullInt64
	}
	var gotItems []itemRow
	for rows.Next() {
		var r itemRow
		if err := rows.Scan(&r.id, &r.name, &r.score); err != nil {
			t.Fatalf("scan view: %v", err)
		}
		gotItems = append(gotItems, r)
	}
	_ = rows.Close()
	if len(gotItems) != 2 || gotItems[0].id != 10 || gotItems[0].score.Valid || gotItems[1].id != 20 || !gotItems[1].score.Valid || gotItems[1].score.Int64 != 99 {
		t.Fatalf("view after reopen got %+v", gotItems)
	}

	if _, err := db2.Exec(`DROP VIEW v_items`); err != nil {
		t.Fatalf("DROP VIEW: %v", err)
	}
	if _, err := db2.Exec(`DROP VIEW v_items`); err == nil {
		t.Fatalf("expected error dropping missing view without IF EXISTS")
	}
	if _, err := db2.Exec(`DROP VIEW IF EXISTS v_items`); err != nil {
		t.Fatalf("DROP VIEW IF EXISTS: %v", err)
	}
}

func TestSQLDialect_MultiStatement(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Multi-statement batch with DDL, txn control, string literal containing ';', and comments.
	res, err := db.Exec(`
		CREATE TABLE ms ENGINE = document WITH (document_format = 'json');
		-- comment with ; semicolon
		/* block comment ; */
		BEGIN;
		INSERT INTO ms (_id, note) VALUES ('1', 'a;b');
		INSERT INTO ms (_id, note) VALUES ('2', 'c;d');
		COMMIT;
	`)
	if err != nil {
		t.Fatalf("multi-statement Exec: %v", err)
	}
	if res == nil {
		t.Fatalf("expected non-nil driver.Result")
	}

	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM ms;`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("count after multi-stmt: got (%d, %v), want 2", cnt, err)
	}

	// Stop on first error: third statement must not execute.
	if _, err := db.Exec(`INSERT INTO ms (_id, note) VALUES ('3', 'ok'); INVALID SYNTAX HERE; INSERT INTO ms (_id, note) VALUES ('4', 'nope');`); err == nil {
		t.Fatalf("expected error on invalid middle statement")
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM ms`).Scan(&cnt); err != nil || cnt != 3 {
		t.Fatalf("expected 3 rows (stopped on error), got %d (err=%v)", cnt, err)
	}

	// QueryContext rejects multi-statement with ErrUnsupportedSQL.
	if _, err := db.Query(`SELECT _id FROM ms; SELECT note FROM ms`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("QueryContext multi-stmt err=%v, want ErrUnsupportedSQL", err)
	}
}

func TestSQLDialect_FastPathPreservation(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	var sidecarOpts collections.CollectionOptions
	raw := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "dept", "path": "dept", "value_type": "string", "dictionary": true},
				{"name": "salary", "path": "salary", "value_type": "int64"}
			]
		}
	}`
	if err := json.Unmarshal([]byte(raw), &sidecarOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "fp_sidecar",
		Options: sidecarOpts,
		Indexes: []collections.IndexDefinition{
			{
				Name:      "idx_salary",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "salary", Direction: 1},
				},
			},
		},
	}); err != nil {
		t.Fatalf("create fp_sidecar: %v", err)
	}
	col, err := mgr.OpenCollection("fp_sidecar")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("1"), []byte("2")},
		[][]byte{[]byte(`{"dept":"eng","salary":100}`), []byte(`{"dept":"ops","salary":200}`)},
	); err != nil {
		t.Fatalf("insert: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. RouteColumnSidecar
	var engine, route, idxs, preds, notes string
	if err := db.QueryRow(`EXPLAIN SELECT dept, COUNT(*) FROM fp_sidecar GROUP BY dept`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN sidecar: %v", err)
	}
	if route != string(query.RouteColumnSidecar) {
		t.Fatalf("expected RouteColumnSidecar, got %q", route)
	}

	// 2. RouteLateMaterializedTopN
	if err := db.QueryRow(`EXPLAIN SELECT _id, dept, salary FROM fp_sidecar ORDER BY salary DESC LIMIT 1`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN topn: %v", err)
	}
	if route != string(query.RouteLateMaterializedTopN) {
		t.Fatalf("expected RouteLateMaterializedTopN, got %q", route)
	}

	// 3. RouteCoveringIndex (on a non-sidecar collection with BSONOrderedV2 B-Tree index)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "fp_cov",
		Indexes: []collections.IndexDefinition{
			{
				Name:      "idx_salary",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "salary", Direction: 1},
				},
			},
		},
	}); err != nil {
		t.Fatalf("create fp_cov: %v", err)
	}
	if err := db.QueryRowContext(context.Background(), `EXPLAIN SELECT salary, COUNT(*) FROM fp_cov GROUP BY salary`).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("EXPLAIN covering: %v", err)
	}
	if route != string(query.RouteCoveringIndex) {
		t.Fatalf("expected RouteCoveringIndex, got %q", route)
	}
}

func seedDialectBench10k(b *testing.B, mgr *collections.CollectionManager, name string) {
	b.Helper()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema: &collections.RowSchema{
				Columns: []collections.RowColumnDef{
					{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
					{Name: "dept", Type: collections.RowColString},
					{Name: "salary", Type: collections.RowColInt64},
				},
			},
		},
	}); err != nil {
		b.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		b.Fatalf("OpenCollection(%s): %v", name, err)
	}
	depts := []string{"eng", "sales", "ops", "hr", "fin", "ml", "infra", "sec"}
	const total = 10_000
	const batchSize = 1000
	for start := 0; start < total; start += batchSize {
		n := batchSize
		if start+n > total {
			n = total - start
		}
		ids := make([][]byte, n)
		rows := make([][]collections.RowValue, n)
		for i := 0; i < n; i++ {
			idx := start + i
			ids[i] = []byte(fmt.Sprintf("%d", idx+1))
			rows[i] = []collections.RowValue{
				collections.RowInt64(int64(idx + 1)),
				collections.RowString(depts[idx%len(depts)]),
				collections.RowInt64(int64(50 + (idx*37)%10000)),
			}
		}
		if _, err := col.InsertRowBatch(ids, rows); err != nil {
			b.Fatalf("InsertRowBatch: %v", err)
		}
	}
	if err := col.Flush(); err != nil {
		b.Fatalf("Flush: %v", err)
	}
}

func BenchmarkSQLDialect_CTE_10k(b *testing.B) {
	mgr, cleanup := openBenchManager(b)
	defer cleanup()
	seedDialectBench10k(b, mgr, "cte_emps")

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	const q = `
		WITH dept_totals AS (
			SELECT dept, COUNT(*) AS cnt, SUM(salary) AS total FROM cte_emps GROUP BY dept
		)
		SELECT dept, cnt, total FROM dept_totals WHERE total > 0 ORDER BY total DESC
	`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(q)
		if err != nil {
			b.Fatalf("query: %v", err)
		}
		var n int
		for rows.Next() {
			var dept string
			var cnt, tot int64
			if err := rows.Scan(&dept, &cnt, &tot); err != nil {
				b.Fatalf("scan: %v", err)
			}
			n++
		}
		_ = rows.Close()
		if n != 8 {
			b.Fatalf("expected 8 rows, got %d", n)
		}
	}
}

func BenchmarkSQLDialect_WindowRowNumber_10k(b *testing.B) {
	mgr, cleanup := openBenchManager(b)
	defer cleanup()
	seedDialectBench10k(b, mgr, "win_emps")

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	const q = `
		SELECT dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn
		FROM win_emps
		LIMIT 100
	`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(q)
		if err != nil {
			b.Fatalf("query: %v", err)
		}
		var n int
		for rows.Next() {
			var dept string
			var sal, rn int64
			if err := rows.Scan(&dept, &sal, &rn); err != nil {
				b.Fatalf("scan: %v", err)
			}
			n++
		}
		_ = rows.Close()
		if n != 100 {
			b.Fatalf("expected 100 rows, got %d", n)
		}
	}
}

func TestSQLDialect_TxFailClosed(t *testing.T) {
	mgr, closeMgr := openNonWALBackendTestManager(t, t.TempDir())
	defer closeMgr()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE items WITH (document_format = 'json')`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_score ON items (score)`); err != nil {
		t.Fatalf("create index: %v", err)
	}
	if _, err := db.Exec(`CREATE VIEW v_items AS SELECT _id, name FROM items`); err != nil {
		t.Fatalf("create view: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (_id, name, score) VALUES ('i1', 'a', 10)`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	rejectedExecs := []struct {
		name string
		sql  string
	}{
		{"multi_stmt", `INSERT INTO items (_id, name, score) VALUES ('i2', 'b', 20); INSERT INTO items (_id, name, score) VALUES ('i3', 'c', 30)`},
		{"truncate", `TRUNCATE TABLE items`},
		{"create_view", `CREATE VIEW v2 AS SELECT _id FROM items`},
		{"drop_view", `DROP VIEW v_items`},
	}
	for _, tc := range rejectedExecs {
		if _, err := tx.Exec(tc.sql); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			t.Fatalf("%s inside tx: got err=%v, want ErrTransactionsUnsupported", tc.name, err)
		}
	}

	// Transactional DDL (DROP INDEX, ALTER TABLE ADD COLUMN) is supported inside
	// transactions and reverts cleanly via SAVEPOINT / ROLLBACK TO SAVEPOINT.
	if _, err := tx.Exec(`SAVEPOINT sp_ddl_check`); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	if _, err := tx.Exec(`DROP INDEX idx_score ON items`); err != nil {
		t.Fatalf("drop_index inside tx: %v", err)
	}
	if _, err := tx.Exec(`ALTER TABLE items ADD COLUMN extra TEXT NULL`); err != nil {
		t.Fatalf("alter_add_column inside tx: %v", err)
	}
	if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT sp_ddl_check`); err != nil {
		t.Fatalf("rollback to savepoint: %v", err)
	}
	if _, err := tx.Exec(`RELEASE SAVEPOINT sp_ddl_check`); err != nil {
		t.Fatalf("release savepoint: %v", err)
	}

	// Pure literal SELECT (zero table reads) is safe and supported inside a transaction.
	var litVal int64
	if err := tx.QueryRow(`SELECT 1 + 2`).Scan(&litVal); err != nil || litVal != 3 {
		t.Fatalf("literal SELECT inside tx: got (%d, %v), want (3, nil)", litVal, err)
	}

	// Extended SELECTs (scalar subqueries, CTEs, window functions, views) execute
	// cleanly against the active transaction's RYOW snapshot view.
	extendedQueries := []struct {
		name string
		sql  string
	}{
		{"scalar_subquery_select", `SELECT (SELECT score FROM items LIMIT 1)`},
		{"cte", `WITH c AS (SELECT _id, score FROM items) SELECT _id FROM c`},
		{"window", `SELECT _id, ROW_NUMBER() OVER (ORDER BY score) FROM items`},
		{"view", `SELECT _id, name FROM v_items`},
	}
	for _, tc := range extendedQueries {
		rows, err := tx.Query(tc.sql)
		if err != nil {
			t.Fatalf("%s inside tx: unexpected err=%v", tc.name, err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("%s inside tx close: %v", tc.name, err)
		}
		if n != 1 {
			t.Fatalf("%s inside tx: got %d rows, want 1", tc.name, n)
		}
	}

	// Verify the transaction remains healthy and commits normal DML cleanly.
	if _, err := tx.Exec(`INSERT INTO items (_id, name, score) VALUES ('i2', 'b', 20)`); err != nil {
		t.Fatalf("insert in tx after rejected statements: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cnt); err != nil {
		t.Fatalf("count after commit: %v", err)
	}
	if cnt != 2 {
		t.Fatalf("expected 2 rows after commit, got %d", cnt)
	}
}

func TestSQLDialect_CodexPR6429_AlterTableAtomicSwapAndPersistence(t *testing.T) {
	dir := t.TempDir()
	mgr, closeMgr := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)
	closeDB := func() {
		_ = db.Close()
		closeMgr()
	}

	if _, err := db.Exec(`CREATE TABLE orders (id INT PRIMARY KEY, customer TEXT)`); err != nil {
		t.Fatalf("create orders: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_orders_customer ON orders (customer)`); err != nil {
		t.Fatalf("create index: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO orders (id, customer) VALUES (1, 'alice'), (2, 'bob')`); err != nil {
		t.Fatalf("insert orders: %v", err)
	}

	// Non-empty RowSchema table with secondary index: ALTER TABLE ADD COLUMN uses atomic RenameCollection swap.
	if _, err := db.Exec(`ALTER TABLE orders ADD COLUMN total INT NULL`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN: %v", err)
	}

	// Verify no temporary staging collections were left behind.
	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	for _, m := range metas {
		if strings.HasPrefix(m.Name, "__treedb_sql_alter_") {
			t.Fatalf("leftover staging collection %q after ALTER TABLE", m.Name)
		}
	}

	// Verify existing rows, secondary index, and inserts using the new column.
	var gotID int64
	var gotTotal stdsql.NullInt64
	if err := db.QueryRow(`SELECT id, total FROM orders WHERE customer = 'alice'`).Scan(&gotID, &gotTotal); err != nil {
		t.Fatalf("query by secondary index after alter: %v", err)
	}
	if gotID != 1 || gotTotal.Valid {
		t.Fatalf("alice row after alter: got (%d, %+v), want (1, NULL)", gotID, gotTotal)
	}
	if _, err := db.Exec(`INSERT INTO orders (id, customer, total) VALUES (3, 'carol', 420)`); err != nil {
		t.Fatalf("insert with new column: %v", err)
	}

	// Fail closed on table with vector index without destroying existing rows.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "vec_orders",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema: &collections.RowSchema{
				Columns: []collections.RowColumnDef{
					{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
					{Name: "emb", Type: collections.RowColFloat32Vector, Nullable: true},
				},
			},
		},
		VectorIndexes: []collections.VectorIndexDefinition{
			{
				Name:       "vidx_emb",
				Field:      "emb",
				Dimensions: 2,
				Metric:     collections.VectorMetricL2,
			},
		},
	}); err != nil {
		t.Fatalf("create vec_orders: %v", err)
	}
	vcol, err := mgr.OpenCollection("vec_orders")
	if err != nil {
		t.Fatalf("open vec_orders: %v", err)
	}
	if _, err := vcol.InsertRowBatch(
		[][]byte{[]byte("1")},
		[][]collections.RowValue{{collections.RowInt64(1), collections.RowFloat32Vector([]float32{1, 2})}},
	); err != nil {
		t.Fatalf("insert vec_orders: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE vec_orders ADD COLUMN note TEXT NULL`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ALTER TABLE on vector-indexed table err=%v, want ErrUnsupportedSQL", err)
	}
	var vecCnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM vec_orders`).Scan(&vecCnt); err != nil || vecCnt != 1 {
		t.Fatalf("vec_orders must remain intact after rejected ALTER TABLE: count=%d err=%v", vecCnt, err)
	}

	// Checkpoint & reopen to verify durability of ALTER TABLE ADD COLUMN on non-empty table.
	if err := mgr.CheckpointStorage(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	closeDB()

	mgr2, closeMgr2 := openNonWALBackendTestManager(t, dir)
	db2 := tdbsql.OpenDB(mgr2)
	defer func() {
		_ = db2.Close()
		closeMgr2()
	}()

	reopenedCol, err := mgr2.OpenCollection("orders")
	if err != nil {
		t.Fatalf("open orders after reopen: %v", err)
	}
	foundCustomerIdx := false
	for _, idx := range reopenedCol.Meta().Indexes {
		if idx.Name == "idx_orders_customer" && idx.Field == "customer" {
			foundCustomerIdx = true
			break
		}
	}
	if !foundCustomerIdx {
		t.Fatalf("reopened orders collection missing secondary index idx_orders_customer on customer: %+v", reopenedCol.Meta().Indexes)
	}

	rows, err := db2.Query(`SELECT id, customer, total FROM orders ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("query orders after reopen: %v", err)
	}
	defer func() { _ = rows.Close() }()
	type row struct {
		id       int64
		customer string
		total    stdsql.NullInt64
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.customer, &r.total); err != nil {
			t.Fatalf("scan orders: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 3 ||
		got[0].id != 1 || got[0].customer != "alice" || got[0].total.Valid ||
		got[1].id != 2 || got[1].customer != "bob" || got[1].total.Valid ||
		got[2].id != 3 || got[2].customer != "carol" || !got[2].total.Valid || got[2].total.Int64 != 420 {
		t.Fatalf("orders after reopen got %+v", got)
	}
}

func TestSQLDialect_CodexPR6429_JSONInt64Precision(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	const bigInt int64 = 9007199254740993 // 2^53 + 1, loses precision if decoded as float64

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE json_bigints ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("create json_bigints: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE tpl_bigints ENGINE = document WITH (document_format = 'template_v1')`); err != nil {
		t.Fatalf("create tpl_bigints: %v", err)
	}
	for _, tbl := range []string{"json_bigints", "tpl_bigints"} {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO %s (_id, v) VALUES ('1', %d)`, tbl, bigInt)); err != nil {
			t.Fatalf("insert %s: %v", tbl, err)
		}
	}

	for _, tbl := range []string{"json_bigints", "tpl_bigints"} {
		var gotV, gotRN int64
		if err := db.QueryRow(fmt.Sprintf(`SELECT v, ROW_NUMBER() OVER () AS rn FROM %s`, tbl)).Scan(&gotV, &gotRN); err != nil {
			t.Fatalf("query %s: %v", tbl, err)
		}
		if gotV != bigInt || gotRN != 1 {
			t.Fatalf("%s: got (v=%d, rn=%d), want (v=%d, rn=1)", tbl, gotV, gotRN, bigInt)
		}
	}
}

func TestSQLDialect_CodexPR6429_NestedDocumentPaths(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "docs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("create docs: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("open docs: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1")},
		[][]byte{[]byte(`{"nested":{"x":7}}`)},
	); err != nil {
		t.Fatalf("insert docs: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	var x, rn int64
	if err := db.QueryRow(`SELECT nested.x, ROW_NUMBER() OVER () FROM docs`).Scan(&x, &rn); err != nil {
		t.Fatalf("query nested.x: %v", err)
	}
	if x != 7 || rn != 1 {
		t.Fatalf("nested.x: got (%d, %d), want (7, 1)", x, rn)
	}

	var plusOne int64
	if err := db.QueryRow(`SELECT d.nested.x + 1 FROM docs d WHERE d.nested.x = 7`).Scan(&plusOne); err != nil {
		t.Fatalf("query aliased nested expression: %v", err)
	}
	if plusOne != 8 {
		t.Fatalf("d.nested.x + 1: got %d, want 8", plusOne)
	}
}

func TestSQLDialect_CodexPR6429_StarExcludesSyntheticWindowCols(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE t (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (id, name) VALUES (1, 'a'), (2, 'b')`); err != nil {
		t.Fatalf("insert t: %v", err)
	}

	rows, err := db.Query(`SELECT *, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM t ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("query SELECT *, ROW_NUMBER(): %v", err)
	}
	defer func() { _ = rows.Close() }()

	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns(): %v", err)
	}
	wantCols := []string{"_id", "id", "name", "rn"}
	if len(cols) != len(wantCols) {
		t.Fatalf("Columns() = %v (len %d), want %v (len %d)", cols, len(cols), wantCols, len(wantCols))
	}
	for i := range wantCols {
		if cols[i] != wantCols[i] {
			t.Fatalf("col[%d] = %q, want %q (all=%v)", i, cols[i], wantCols[i], cols)
		}
	}

	var count int
	for rows.Next() {
		var docID, name string
		var id, rn int64
		if err := rows.Scan(&docID, &id, &name, &rn); err != nil {
			t.Fatalf("scan: %v", err)
		}
		count++
		if id != int64(count) || rn != int64(count) {
			t.Fatalf("row %d: got (id=%d, rn=%d), want (%d, %d)", count, id, rn, count, count)
		}
	}
	if count != 2 {
		t.Fatalf("expected 2 rows, got %d", count)
	}
}

func TestSQLDialect_CodexPR6429_CorrelatedExistsAliasScope(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE t (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (id) VALUES (1), (2)`); err != nil {
		t.Fatalf("insert t: %v", err)
	}

	rows, err := db.Query(`SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t x WHERE x.id = t.id - 1) ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("correlated self-EXISTS with alias: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var got []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, id)
	}
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("correlated self-EXISTS got %v, want [2]", got)
	}
}

func TestSQLDialect_CodexPR6429_CorrelatedExistsScalarAggregate(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE t (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create t: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE u (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create u: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (id) VALUES (1), (2)`); err != nil {
		t.Fatalf("insert t: %v", err)
	}

	// Scalar aggregate COUNT(*) without GROUP BY produces 1 row even when u is empty,
	// so EXISTS must be true for every row of t.
	rows, err := db.Query(`SELECT id FROM t WHERE EXISTS (SELECT COUNT(*) FROM u WHERE u.id = t.id) ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("correlated EXISTS scalar aggregate: %v", err)
	}
	var got []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, id)
	}
	_ = rows.Close()
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("correlated EXISTS scalar aggregate got %v, want [1 2]", got)
	}

	// NOT EXISTS with scalar aggregate must return 0 rows.
	rows2, err := db.Query(`SELECT id FROM t WHERE NOT EXISTS (SELECT COUNT(*) FROM u WHERE u.id = t.id)`)
	if err != nil {
		t.Fatalf("correlated NOT EXISTS scalar aggregate: %v", err)
	}
	if rows2.Next() {
		t.Fatalf("expected 0 rows for NOT EXISTS (SELECT COUNT(*) ...)")
	}
	_ = rows2.Close()
}

func TestSQLDialect_CodexPR6429_MaterializationMemoryBudget(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "big_docs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("create big_docs: %v", err)
	}
	col, err := mgr.OpenCollection("big_docs")
	if err != nil {
		t.Fatalf("open big_docs: %v", err)
	}
	payload := strings.Repeat("x", 4096)
	ids := make([][]byte, 16)
	docs := make([][]byte, 16)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%d", i))
		docs[i] = []byte(fmt.Sprintf(`{"payload":%q}`, payload))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("insert big_docs: %v", err)
	}

	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(512))
	defer func() { _ = db.Close() }()

	if _, err := db.Query(`SELECT _id, ROW_NUMBER() OVER () FROM big_docs`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected query.ErrMemoryLimitExceeded under tiny MaxMemoryBytes, got %v", err)
	}
}

func TestSQLDialect_Round2_CodexAndCodeRabbitFixes(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Seed base table t(id, x, label)
	if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT, label TEXT)`); err != nil {
		t.Fatalf("create t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (id, x, label) VALUES (1, 10, 'alpha'), (2, 20, 'beta')`); err != nil {
		t.Fatalf("insert t: %v", err)
	}

	// 1. Codex 4815813684: Preserve projected column names before rewriting expressions.
	t.Run("preserve_grouped_col_names", func(t *testing.T) {
		rows, err := db.Query(`WITH v AS (SELECT id FROM t), g AS (SELECT id FROM v GROUP BY id) SELECT id FROM g ORDER BY id`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var got []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, id)
		}
		if len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Fatalf("got %v, want [1 2]", got)
		}
	})

	// 2. Codex 4815813689 + CR 4815783150: Apply UNNEST before evaluating extended expressions.
	t.Run("extended_unnest_with_window", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "unnest_docs",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("create unnest_docs: %v", err)
		}
		col, err := mgr.OpenCollection("unnest_docs")
		if err != nil {
			t.Fatalf("open unnest_docs: %v", err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("d1")}, [][]byte{[]byte(`{"tags":["go","sql"]}`)}); err != nil {
			t.Fatalf("insert unnest_docs: %v", err)
		}

		rows, err := db.Query(`SELECT tag, ROW_NUMBER() OVER (ORDER BY tag) AS rn FROM unnest_docs CROSS JOIN UNNEST(tags) AS tag ORDER BY rn`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var tags []string
		var rns []int64
		for rows.Next() {
			var tag string
			var rn int64
			if err := rows.Scan(&tag, &rn); err != nil {
				t.Fatalf("scan: %v", err)
			}
			tags = append(tags, tag)
			rns = append(rns, rn)
		}
		if len(tags) != 2 || tags[0] != "go" || tags[1] != "sql" || rns[0] != 1 || rns[1] != 2 {
			t.Fatalf("got tags=%v rns=%v, want [go sql] [1 2]", tags, rns)
		}
	})

	// 3. Codex 4815813692 + CR 4815783192: Rewrite predicates (BETWEEN/IN/LIKE) in grouped expressions.
	t.Run("grouped_predicate_rewriting", func(t *testing.T) {
		rows, err := db.Query(`WITH v AS (SELECT x FROM t) SELECT x, x BETWEEN 1 AND 15 FROM v GROUP BY x HAVING x BETWEEN 1 AND 100 ORDER BY x`)
		if err != nil {
			t.Fatalf("between query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var xs []int64
		var flags []bool
		for rows.Next() {
			var x int64
			var b bool
			if err := rows.Scan(&x, &b); err != nil {
				t.Fatalf("scan: %v", err)
			}
			xs = append(xs, x)
			flags = append(flags, b)
		}
		if len(xs) != 2 || xs[0] != 10 || xs[1] != 20 || !flags[0] || flags[1] {
			t.Fatalf("between got xs=%v flags=%v, want [10 20] [true false]", xs, flags)
		}

		rows2, err := db.Query(`WITH v AS (SELECT x FROM t) SELECT x FROM v GROUP BY x HAVING SUM(x) BETWEEN 15 AND 100`)
		if err != nil {
			t.Fatalf("having sum between: %v", err)
		}
		defer func() { _ = rows2.Close() }()
		var xs2 []int64
		for rows2.Next() {
			var x int64
			if err := rows2.Scan(&x); err != nil {
				t.Fatalf("scan: %v", err)
			}
			xs2 = append(xs2, x)
		}
		if len(xs2) != 1 || xs2[0] != 20 {
			t.Fatalf("having sum between got %v, want [20]", xs2)
		}

		rows3, err := db.Query(`WITH v AS (SELECT x, label FROM t) SELECT label FROM v GROUP BY label HAVING label LIKE 'al%' AND label IN ('alpha', 'gamma')`)
		if err != nil {
			t.Fatalf("having like/in: %v", err)
		}
		defer func() { _ = rows3.Close() }()
		var labels []string
		for rows3.Next() {
			var l string
			if err := rows3.Scan(&l); err != nil {
				t.Fatalf("scan: %v", err)
			}
			labels = append(labels, l)
		}
		if len(labels) != 1 || labels[0] != "alpha" {
			t.Fatalf("having like/in got %v, want [alpha]", labels)
		}
	})

	// 4. Codex 4815813695 + CR 4815783159: Isolate persisted view definitions from caller CTE scope.
	t.Run("view_isolated_from_caller_cte", func(t *testing.T) {
		if _, err := db.Exec(`CREATE VIEW v_t AS SELECT id FROM t`); err != nil {
			t.Fatalf("create view: %v", err)
		}
		rows, err := db.Query(`WITH t AS (SELECT 999 AS id) SELECT id FROM v_t ORDER BY id`)
		if err != nil {
			t.Fatalf("query view with shadowing CTE: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var got []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, id)
		}
		if len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Fatalf("got %v, want [1 2] (not shadowed by caller CTE)", got)
		}
		// CREATE OR REPLACE VIEW replaces definition atomically (CR 4815783142).
		if _, err := db.Exec(`CREATE OR REPLACE VIEW v_t AS SELECT x FROM t`); err != nil {
			t.Fatalf("replace view: %v", err)
		}
		var xVal int64
		if err := db.QueryRow(`SELECT x FROM v_t ORDER BY x LIMIT 1`).Scan(&xVal); err != nil {
			t.Fatalf("query replaced view: %v", err)
		}
		if xVal != 10 {
			t.Fatalf("replaced view got %d, want 10", xVal)
		}
	})

	// 5. CR 4815783125: ALTER TABLE ADD COLUMN on typed column table fails closed.
	t.Run("alter_typed_column_table_rejected", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE col_t (n BIGINT) ENGINE = column`); err != nil {
			t.Fatalf("create col_t: %v", err)
		}
		if _, err := db.Exec(`ALTER TABLE col_t ADD COLUMN x TEXT`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for ALTER TABLE on ENGINE=column, got %v", err)
		}
	})

	// 6. CR 4815783147: Multi-statement batch validates surplus args BEFORE mutating.
	t.Run("batch_surplus_args_preflight", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE del_a (id BIGINT PRIMARY KEY)`); err != nil {
			t.Fatalf("create del_a: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO del_a (id) VALUES (1)`); err != nil {
			t.Fatalf("insert del_a: %v", err)
		}
		if _, err := db.Exec(`DELETE FROM del_a; DELETE FROM del_a`, 42); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Fatalf("expected ErrSyntax for surplus batch arg, got %v", err)
		}
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM del_a`).Scan(&cnt); err != nil {
			t.Fatalf("count del_a: %v", err)
		}
		if cnt != 1 {
			t.Fatalf("surplus batch arg mutated del_a: count=%d, want 1", cnt)
		}
	})

	// 7. CR 4815783162: Honor WithMaxScanDocs for schemaless extended queries.
	t.Run("schemaless_max_scan_docs", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "scan_docs",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("create scan_docs: %v", err)
		}
		col, err := mgr.OpenCollection("scan_docs")
		if err != nil {
			t.Fatalf("open scan_docs: %v", err)
		}
		if _, err := col.InsertBatch(
			[][]byte{[]byte("s1"), []byte("s2")},
			[][]byte{[]byte(`{"v":1}`), []byte(`{"v":2}`)},
		); err != nil {
			t.Fatalf("insert scan_docs: %v", err)
		}
		limitedDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxScanDocs(1))
		defer func() { _ = limitedDB.Close() }()
		if _, err := limitedDB.Query(`SELECT ROW_NUMBER() OVER () FROM scan_docs`); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded with WithMaxScanDocs(1), got %v", err)
		}
	})

	// 8. CR 4815783170: Reject same-side JOIN ON operands.
	t.Run("reject_same_side_join_on", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE jl (k BIGINT PRIMARY KEY, other BIGINT)`); err != nil {
			t.Fatalf("create jl: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE jr (other BIGINT PRIMARY KEY)`); err != nil {
			t.Fatalf("create jr: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO jl (k, other) VALUES (1, 0)`); err != nil {
			t.Fatalf("insert jl: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO jr (other) VALUES (1)`); err != nil {
			t.Fatalf("insert jr: %v", err)
		}
		if _, err := db.Query(`SELECT jl.k FROM jl FULL JOIN jr ON jl.k = jl.other`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for same-side JOIN ON, got %v", err)
		}
	})

	// 9. CR 4815783175: Subquery with no FROM has known empty local scope.
	t.Run("correlated_subquery_no_from", func(t *testing.T) {
		if _, err := db.Query(`SELECT (SELECT x) FROM (SELECT 7 AS x) o`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for correlated scalar subquery with no FROM, got %v", err)
		}
	})

	// 10. CR 4815783187: Positional GROUP BY in extended path + reject window position.
	t.Run("extended_group_by_position", func(t *testing.T) {
		var x, cnt int64
		if err := db.QueryRow(`WITH c AS (SELECT 7 AS x) SELECT x, COUNT(*) FROM c GROUP BY 1`).Scan(&x, &cnt); err != nil {
			t.Fatalf("group by 1: %v", err)
		}
		if x != 7 || cnt != 1 {
			t.Fatalf("group by 1 got (%d, %d), want (7, 1)", x, cnt)
		}
		if _, err := db.Query(`WITH c AS (SELECT 7 AS x) SELECT ROW_NUMBER() OVER () AS rn FROM c GROUP BY 1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for GROUP BY position referencing window, got %v", err)
		}
	})

	// 11. CR 4815783197: Boolean literal canonical keys in GROUP BY.
	t.Run("group_by_bool_literal_key", func(t *testing.T) {
		var b bool
		var cnt int64
		if err := db.QueryRow(`SELECT FALSE, COUNT(*) FROM (SELECT 1) d GROUP BY TRUE`).Scan(&b, &cnt); err != nil {
			t.Fatalf("group by bool: %v", err)
		}
		if b || cnt != 1 {
			t.Fatalf("got (%v, %d), want (false, 1)", b, cnt)
		}
	})

	// 12. CR 4815783206: Collision-free synthetic window column names.
	t.Run("window_synthetic_col_collision", func(t *testing.T) {
		var w0, rn int64
		if err := db.QueryRow(`SELECT __win_0, ROW_NUMBER() OVER () AS rn FROM (SELECT 7 AS __win_0) d`).Scan(&w0, &rn); err != nil {
			t.Fatalf("window col collision: %v", err)
		}
		if w0 != 7 || rn != 1 {
			t.Fatalf("got (%d, %d), want (7, 1)", w0, rn)
		}
	})

	// 13. CR 4815783208: Window writes do not corrupt shared CTE rows.
	t.Run("window_does_not_mutate_shared_cte", func(t *testing.T) {
		var s int64
		if err := db.QueryRow(`WITH c AS (SELECT 1 AS x), a AS (SELECT ROW_NUMBER() OVER () FROM c) SELECT SUM(x + 10) OVER () FROM c`).Scan(&s); err != nil {
			t.Fatalf("shared cte window: %v", err)
		}
		if s != 11 {
			t.Fatalf("got %d, want 11", s)
		}
	})

	// 14. CR 4815783210: AVG/SUM window ignores nonnumeric values; COUNT still counts non-NULL.
	t.Run("window_avg_nonnumeric_returns_null", func(t *testing.T) {
		var avgVal any
		var cntVal int64
		if err := db.QueryRow(`SELECT AVG('x') OVER (), COUNT('x') OVER ()`).Scan(&avgVal, &cntVal); err != nil {
			t.Fatalf("window avg nonnumeric: %v", err)
		}
		if avgVal != nil {
			t.Fatalf("AVG('x') OVER () got %v, want nil", avgVal)
		}
		if cntVal != 1 {
			t.Fatalf("COUNT('x') OVER () got %d, want 1", cntVal)
		}
	})
}

func TestRound3CodexFixes(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE r3_t (id BIGINT PRIMARY KEY, name TEXT, x BIGINT)`); err != nil {
		t.Fatalf("create r3_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r3_t (id, name, x) VALUES (1, 'alice', 10), (2, 'bob', 20)`); err != nil {
		t.Fatalf("insert r3_t: %v", err)
	}

	// 1. Codex 4815876921: Unresolved fields evaluate to NULL (not empty string via _id slot -1).
	t.Run("unresolved_field_returns_null", func(t *testing.T) {
		rows, err := db.Query(`SELECT missing, ROW_NUMBER() OVER (ORDER BY id) FROM r3_t ORDER BY id`)
		if err != nil {
			t.Fatalf("query missing with window: %v", err)
		}
		defer func() { _ = rows.Close() }()
		count := 0
		for rows.Next() {
			var missing any
			var rn int64
			if err := rows.Scan(&missing, &rn); err != nil {
				t.Fatalf("scan: %v", err)
			}
			count++
			if missing != nil {
				t.Fatalf("row %d: missing = %#v (%T), want nil", count, missing, missing)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		if count != 2 {
			t.Fatalf("got %d rows, want 2", count)
		}

		var matched int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM r3_t WHERE missing IS NULL) sub`).Scan(&matched); err != nil {
			t.Fatalf("where missing is null: %v", err)
		}
		if matched != 2 {
			t.Fatalf("WHERE missing IS NULL with window matched %d rows, want 2", matched)
		}

		var subID any
		var subRN int64
		if err := db.QueryRow(`SELECT _id, ROW_NUMBER() OVER () FROM (SELECT id FROM r3_t WHERE id = 1) sub`).Scan(&subID, &subRN); err != nil {
			t.Fatalf("missing _id in derived table: %v", err)
		}
		if subID != nil {
			t.Fatalf("derived table without _id returned %#v, want nil", subID)
		}
	})

	// 2. Codex 4815876924: Canonicalize grouped expressions structurally (CAST, CASE, JSON path).
	t.Run("group_by_structural_canonical_key", func(t *testing.T) {
		rows, err := db.Query(`WITH v AS (SELECT id FROM r3_t) SELECT CAST(id AS TEXT), COUNT(*) FROM v GROUP BY CAST(id AS TEXT) ORDER BY 1`)
		if err != nil {
			t.Fatalf("group by cast: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var got []string
		for rows.Next() {
			var s string
			var c int64
			if err := rows.Scan(&s, &c); err != nil {
				t.Fatalf("scan cast: %v", err)
			}
			got = append(got, s)
			if c != 1 {
				t.Fatalf("group %q count = %d, want 1", s, c)
			}
		}
		if len(got) != 2 || got[0] != "1" || got[1] != "2" {
			t.Fatalf("GROUP BY CAST got %v, want [1 2]", got)
		}

		rows2, err := db.Query(`WITH v AS (SELECT id FROM r3_t) SELECT CASE WHEN id = 1 THEN 'one' ELSE 'other' END, COUNT(*) FROM v GROUP BY CASE WHEN id = 1 THEN 'one' ELSE 'other' END ORDER BY 1`)
		if err != nil {
			t.Fatalf("group by case: %v", err)
		}
		defer func() { _ = rows2.Close() }()
		var got2 []string
		for rows2.Next() {
			var s string
			var c int64
			if err := rows2.Scan(&s, &c); err != nil {
				t.Fatalf("scan case: %v", err)
			}
			got2 = append(got2, s)
			if c != 1 {
				t.Fatalf("case group %q count = %d, want 1", s, c)
			}
		}
		if len(got2) != 2 || got2[0] != "one" || got2[1] != "other" {
			t.Fatalf("GROUP BY CASE got %v, want [one other]", got2)
		}
	})

	// 3. Codex 4815876928: Resolve GROUP BY aliases before compiling grouping keys.
	t.Run("group_by_alias_resolution", func(t *testing.T) {
		rows, err := db.Query(`WITH v AS (SELECT x FROM r3_t) SELECT x AS y, COUNT(*) FROM v GROUP BY y ORDER BY y`)
		if err != nil {
			t.Fatalf("group by alias: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var xs []int64
		for rows.Next() {
			var y, c int64
			if err := rows.Scan(&y, &c); err != nil {
				t.Fatalf("scan alias: %v", err)
			}
			xs = append(xs, y)
			if c != 1 {
				t.Fatalf("alias group %d count = %d, want 1", y, c)
			}
		}
		if len(xs) != 2 || xs[0] != 10 || xs[1] != 20 {
			t.Fatalf("GROUP BY alias got %v, want [10 20]", xs)
		}

		// Input column takes precedence over SELECT alias of the same name.
		if _, err := db.Exec(`CREATE TABLE r3_prec (id BIGINT PRIMARY KEY, x BIGINT, y BIGINT)`); err != nil {
			t.Fatalf("create r3_prec: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO r3_prec (id, x, y) VALUES (1, 10, 100), (2, 20, 100)`); err != nil {
			t.Fatalf("insert r3_prec: %v", err)
		}
		var cnt int64
		if err := db.QueryRow(`WITH v AS (SELECT x, y FROM r3_prec) SELECT COUNT(*) FROM v GROUP BY y`).Scan(&cnt); err != nil {
			t.Fatalf("group by input y: %v", err)
		}
		if cnt != 2 {
			t.Fatalf("input y count = %d, want 2", cnt)
		}
		var groupRows int
		pRows, err := db.Query(`WITH v AS (SELECT x, y FROM r3_prec) SELECT x AS y, COUNT(*) FROM v GROUP BY y`)
		if err != nil {
			t.Fatalf("group by shadowed y: %v", err)
		}
		defer func() { _ = pRows.Close() }()
		for pRows.Next() {
			groupRows++
		}
		if groupRows != 1 {
			t.Fatalf("shadowed GROUP BY y produced %d groups, want 1 (input column precedence)", groupRows)
		}

		// Reject GROUP BY alias referencing aggregate.
		if _, err := db.Query(`WITH v AS (SELECT x FROM r3_t) SELECT COUNT(*) AS c FROM v GROUP BY c`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for GROUP BY aggregate alias, got %v", err)
		}
	})

	// 4. Codex 4815876931: Retain virtual _doc payload during materialization without exposing in SELECT *.
	t.Run("retain_virtual_doc_payload", func(t *testing.T) {
		// 4a. Schema-backed row table: _doc and JSON_EXTRACT(_doc, ...) work with window functions.
		rows, err := db.Query(`SELECT _doc, JSON_EXTRACT(_doc, '$.name'), ROW_NUMBER() OVER (ORDER BY id) FROM r3_t ORDER BY id`)
		if err != nil {
			t.Fatalf("select _doc with window on row table: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var names []string
		for rows.Next() {
			var doc any
			var name string
			var rn int64
			if err := rows.Scan(&doc, &name, &rn); err != nil {
				t.Fatalf("scan row _doc: %v", err)
			}
			if doc == nil {
				t.Fatalf("row %d: _doc is nil, want JSON document", rn)
			}
			docStr := fmt.Sprintf("%s", doc)
			if !strings.Contains(docStr, name) {
				t.Fatalf("row %d: _doc %q does not contain name %q", rn, docStr, name)
			}
			names = append(names, name)
		}
		if len(names) != 2 || names[0] != "alice" || names[1] != "bob" {
			t.Fatalf("extracted names = %v, want [alice bob]", names)
		}

		// SELECT * must NOT expose hidden _doc column.
		starRows, err := db.Query(`SELECT *, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM r3_t ORDER BY id`)
		if err != nil {
			t.Fatalf("select * with window: %v", err)
		}
		defer func() { _ = starRows.Close() }()
		starCols, err := starRows.Columns()
		if err != nil {
			t.Fatalf("star columns: %v", err)
		}
		for _, c := range starCols {
			if c == "_doc" {
				t.Fatalf("SELECT * exposed hidden _doc column: %v", starCols)
			}
		}

		// 4b. Schemaless collection: _doc and JSON_EXTRACT(_doc, ...) work with window functions, * omits _doc.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "r3_sdoc",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("create r3_sdoc: %v", err)
		}
		col, err := mgr.OpenCollection("r3_sdoc")
		if err != nil {
			t.Fatalf("open r3_sdoc: %v", err)
		}
		if _, err := col.InsertBatch(
			[][]byte{[]byte("d1"), []byte("d2")},
			[][]byte{[]byte(`{"tag":"alpha","v":1}`), []byte(`{"tag":"beta","v":2}`)},
		); err != nil {
			t.Fatalf("insert r3_sdoc: %v", err)
		}
		sRows, err := db.Query(`SELECT _doc, JSON_EXTRACT(_doc, '$.tag'), ROW_NUMBER() OVER (ORDER BY _id) FROM r3_sdoc ORDER BY _id`)
		if err != nil {
			t.Fatalf("select _doc schemaless: %v", err)
		}
		defer func() { _ = sRows.Close() }()
		var tags []string
		for sRows.Next() {
			var doc any
			var tag string
			var rn int64
			if err := sRows.Scan(&doc, &tag, &rn); err != nil {
				t.Fatalf("scan schemaless _doc: %v", err)
			}
			if doc == nil {
				t.Fatalf("schemaless row %d: _doc is nil", rn)
			}
			tags = append(tags, tag)
		}
		if len(tags) != 2 || tags[0] != "alpha" || tags[1] != "beta" {
			t.Fatalf("schemaless tags = %v, want [alpha beta]", tags)
		}

		sStarRows, err := db.Query(`SELECT *, ROW_NUMBER() OVER (ORDER BY _id) AS rn FROM r3_sdoc ORDER BY _id`)
		if err != nil {
			t.Fatalf("select * schemaless: %v", err)
		}
		defer func() { _ = sStarRows.Close() }()
		sStarCols, err := sStarRows.Columns()
		if err != nil {
			t.Fatalf("schemaless star columns: %v", err)
		}
		for _, c := range sStarCols {
			if c == "_doc" {
				t.Fatalf("schemaless SELECT * exposed hidden _doc column: %v", sStarCols)
			}
		}
	})
}

func TestRound4CodexFixes(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE r4_t (id BIGINT PRIMARY KEY, grp TEXT, x BIGINT)`); err != nil {
		t.Fatalf("create r4_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r4_t (id, grp, x) VALUES (1, 'a', 10), (2, 'b', 20)`); err != nil {
		t.Fatalf("insert r4_t: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE r4_other (id BIGINT PRIMARY KEY, n BIGINT)`); err != nil {
		t.Fatalf("create r4_other: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r4_other (id, n) VALUES (1, 1)`); err != nil {
		t.Fatalf("insert r4_other: %v", err)
	}

	// 1. Codex 4815991991: Resolve SELECT aliases before rewriting HAVING.
	t.Run("having_select_alias_resolution", func(t *testing.T) {
		var c int64
		if err := db.QueryRow(`WITH v AS (SELECT id FROM r4_t) SELECT COUNT(*) AS c FROM v HAVING c > 1`).Scan(&c); err != nil {
			t.Fatalf("HAVING aggregate alias: %v", err)
		}
		if c != 2 {
			t.Fatalf("HAVING aggregate alias got %d, want 2", c)
		}

		rows, err := db.Query(`WITH v AS (SELECT grp, x FROM r4_t) SELECT grp, SUM(x) AS total FROM v GROUP BY grp HAVING total >= 20 ORDER BY grp`)
		if err != nil {
			t.Fatalf("HAVING grouped aggregate alias: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var grps []string
		var totals []int64
		for rows.Next() {
			var g string
			var tot int64
			if err := rows.Scan(&g, &tot); err != nil {
				t.Fatalf("scan grouped alias: %v", err)
			}
			grps = append(grps, g)
			totals = append(totals, tot)
		}
		if len(grps) != 1 || grps[0] != "b" || totals[0] != 20 {
			t.Fatalf("HAVING grouped alias got (%v, %v), want ([b], [20])", grps, totals)
		}

		var xp, cnt int64
		if err := db.QueryRow(`WITH v AS (SELECT x FROM r4_t) SELECT x + 1 AS xp, COUNT(*) AS c FROM v GROUP BY x HAVING xp > 15 AND c >= 1`).Scan(&xp, &cnt); err != nil {
			t.Fatalf("HAVING expr + agg alias: %v", err)
		}
		if xp != 21 || cnt != 1 {
			t.Fatalf("HAVING expr + agg alias got (%d, %d), want (21, 1)", xp, cnt)
		}
	})

	// 2. Codex 4815991995: Rewrite correlation keys inside resolved grouped predicates.
	t.Run("grouped_resolved_predicates", func(t *testing.T) {
		// Correlated EXISTS in SELECT list of grouped query (both match).
		rows, err := db.Query(`SELECT id, EXISTS (SELECT 1 FROM r4_t u WHERE u.id = r4_t.id) FROM r4_t GROUP BY id ORDER BY id`)
		if err != nil {
			t.Fatalf("grouped correlated EXISTS: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var ids []int64
		var flags []bool
		for rows.Next() {
			var id int64
			var ok bool
			if err := rows.Scan(&id, &ok); err != nil {
				t.Fatalf("scan grouped EXISTS: %v", err)
			}
			ids = append(ids, id)
			flags = append(flags, ok)
		}
		if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 || !flags[0] || !flags[1] {
			t.Fatalf("grouped EXISTS got ids=%v flags=%v, want [1 2] [true true]", ids, flags)
		}

		// Correlated EXISTS with selective matches (1 matches, 2 does not).
		rows2, err := db.Query(`SELECT id, EXISTS (SELECT 1 FROM r4_other u WHERE u.id = r4_t.id) FROM r4_t GROUP BY id ORDER BY id`)
		if err != nil {
			t.Fatalf("grouped selective EXISTS: %v", err)
		}
		defer func() { _ = rows2.Close() }()
		var flags2 []bool
		for rows2.Next() {
			var id int64
			var ok bool
			if err := rows2.Scan(&id, &ok); err != nil {
				t.Fatalf("scan selective EXISTS: %v", err)
			}
			flags2 = append(flags2, ok)
		}
		if len(flags2) != 2 || !flags2[0] || flags2[1] {
			t.Fatalf("grouped selective EXISTS got %v, want [true false]", flags2)
		}

		// Correlated EXISTS inside HAVING of grouped query.
		var hID int64
		if err := db.QueryRow(`SELECT id FROM r4_t GROUP BY id HAVING EXISTS (SELECT 1 FROM r4_other u WHERE u.id = r4_t.id)`).Scan(&hID); err != nil {
			t.Fatalf("grouped HAVING EXISTS: %v", err)
		}
		if hID != 1 {
			t.Fatalf("grouped HAVING EXISTS got %d, want 1", hID)
		}

		// IN (SELECT ...) in SELECT list and HAVING of grouped query.
		rows3, err := db.Query(`SELECT id, id IN (SELECT id FROM r4_other) FROM r4_t GROUP BY id ORDER BY id`)
		if err != nil {
			t.Fatalf("grouped IN subquery: %v", err)
		}
		defer func() { _ = rows3.Close() }()
		var inFlags []bool
		for rows3.Next() {
			var id int64
			var ok bool
			if err := rows3.Scan(&id, &ok); err != nil {
				t.Fatalf("scan grouped IN: %v", err)
			}
			inFlags = append(inFlags, ok)
		}
		if len(inFlags) != 2 || !inFlags[0] || inFlags[1] {
			t.Fatalf("grouped IN subquery got %v, want [true false]", inFlags)
		}
	})

	// 3. Codex 4815991999: Preserve document-root aliases in JSON-path lowering.
	t.Run("json_path_document_root_aliases", func(t *testing.T) {
		rows, err := db.Query(`SELECT r4_t->'x', ROW_NUMBER() OVER (ORDER BY id) FROM r4_t ORDER BY id`)
		if err != nil {
			t.Fatalf("table-name JSON path with window: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var xs []int64
		for rows.Next() {
			var x, rn int64
			if err := rows.Scan(&x, &rn); err != nil {
				t.Fatalf("scan table-name JSON path: %v", err)
			}
			xs = append(xs, x)
		}
		if len(xs) != 2 || xs[0] != 10 || xs[1] != 20 {
			t.Fatalf("r4_t->'x' with window got %v, want [10 20]", xs)
		}

		// Aliased table and ->> text extraction.
		rows2, err := db.Query(`SELECT a->'x', a->>'x', ROW_NUMBER() OVER (ORDER BY a.id) FROM r4_t a ORDER BY a.id`)
		if err != nil {
			t.Fatalf("aliased JSON path with window: %v", err)
		}
		defer func() { _ = rows2.Close() }()
		var texts []string
		for rows2.Next() {
			var x, rn int64
			var txt string
			if err := rows2.Scan(&x, &txt, &rn); err != nil {
				t.Fatalf("scan aliased JSON path: %v", err)
			}
			texts = append(texts, txt)
		}
		if len(texts) != 2 || texts[0] != "10" || texts[1] != "20" {
			t.Fatalf("a->>'x' with window got %v, want [10 20]", texts)
		}

		// doc / _doc document-root aliases.
		rows3, err := db.Query(`SELECT doc->'x', _doc->'x', ROW_NUMBER() OVER (ORDER BY id) FROM r4_t ORDER BY id`)
		if err != nil {
			t.Fatalf("doc/_doc JSON path with window: %v", err)
		}
		defer func() { _ = rows3.Close() }()
		var docXs []int64
		for rows3.Next() {
			var dx, udx, rn int64
			if err := rows3.Scan(&dx, &udx, &rn); err != nil {
				t.Fatalf("scan doc/_doc JSON path: %v", err)
			}
			if dx != udx {
				t.Fatalf("doc->'x' (%d) != _doc->'x' (%d)", dx, udx)
			}
			docXs = append(docXs, dx)
		}
		if len(docXs) != 2 || docXs[0] != 10 || docXs[1] != 20 {
			t.Fatalf("doc->'x' with window got %v, want [10 20]", docXs)
		}

		// Schemaless collection nested path via table alias.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "r4_sdoc",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("create r4_sdoc: %v", err)
		}
		col, err := mgr.OpenCollection("r4_sdoc")
		if err != nil {
			t.Fatalf("open r4_sdoc: %v", err)
		}
		if _, err := col.InsertBatch(
			[][]byte{[]byte("d1"), []byte("d2")},
			[][]byte{[]byte(`{"meta":{"k":"v1"}}`), []byte(`{"meta":{"k":"v2"}}`)},
		); err != nil {
			t.Fatalf("insert r4_sdoc: %v", err)
		}
		rows4, err := db.Query(`SELECT s->'meta'->>'k', ROW_NUMBER() OVER (ORDER BY _id) FROM r4_sdoc s ORDER BY _id`)
		if err != nil {
			t.Fatalf("schemaless alias nested JSON path: %v", err)
		}
		defer func() { _ = rows4.Close() }()
		var ks []string
		for rows4.Next() {
			var k string
			var rn int64
			if err := rows4.Scan(&k, &rn); err != nil {
				t.Fatalf("scan schemaless alias path: %v", err)
			}
			ks = append(ks, k)
		}
		if len(ks) != 2 || ks[0] != "v1" || ks[1] != "v2" {
			t.Fatalf("s->'meta'->>'k' got %v, want [v1 v2]", ks)
		}
	})

	// 4. Codex 4815992002: Expose qualified projections under their derived column names.
	t.Run("derived_table_qualified_projection_names", func(t *testing.T) {
		// Derived table.
		rows, err := db.Query(`SELECT d.id FROM (SELECT r4_t.id FROM r4_t) d ORDER BY d.id`)
		if err != nil {
			t.Fatalf("derived table qualified projection: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan derived d.id: %v", err)
			}
			ids = append(ids, id)
		}
		if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
			t.Fatalf("derived d.id got %v, want [1 2]", ids)
		}

		// Derived table SELECT * exposes normalized column name "id".
		starRows, err := db.Query(`SELECT * FROM (SELECT r4_t.id FROM r4_t) d ORDER BY id`)
		if err != nil {
			t.Fatalf("derived table star: %v", err)
		}
		defer func() { _ = starRows.Close() }()
		cols, err := starRows.Columns()
		if err != nil {
			t.Fatalf("derived star Columns(): %v", err)
		}
		if len(cols) != 1 || cols[0] != "id" {
			t.Fatalf("derived star columns = %v, want [id]", cols)
		}

		// CTE with qualified projection.
		cteRows, err := db.Query(`WITH c AS (SELECT r4_t.id FROM r4_t) SELECT c.id FROM c ORDER BY c.id`)
		if err != nil {
			t.Fatalf("CTE qualified projection: %v", err)
		}
		defer func() { _ = cteRows.Close() }()
		var cteIDs []int64
		for cteRows.Next() {
			var id int64
			if err := cteRows.Scan(&id); err != nil {
				t.Fatalf("scan CTE c.id: %v", err)
			}
			cteIDs = append(cteIDs, id)
		}
		if len(cteIDs) != 2 || cteIDs[0] != 1 || cteIDs[1] != 2 {
			t.Fatalf("CTE c.id got %v, want [1 2]", cteIDs)
		}

		// View with qualified projection.
		if _, err := db.Exec(`CREATE VIEW r4_v AS SELECT r4_t.id FROM r4_t`); err != nil {
			t.Fatalf("create view r4_v: %v", err)
		}
		vRows, err := db.Query(`SELECT r4_v.id FROM r4_v ORDER BY r4_v.id`)
		if err != nil {
			t.Fatalf("view qualified projection: %v", err)
		}
		defer func() { _ = vRows.Close() }()
		var vIDs []int64
		for vRows.Next() {
			var id int64
			if err := vRows.Scan(&id); err != nil {
				t.Fatalf("scan view r4_v.id: %v", err)
			}
			vIDs = append(vIDs, id)
		}
		if len(vIDs) != 2 || vIDs[0] != 1 || vIDs[1] != 2 {
			t.Fatalf("view r4_v.id got %v, want [1 2]", vIDs)
		}
	})
}

func TestRound5CodexFixes(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex 4816100643: Recursively preserve BSON objects and arrays during materialization.
	t.Run("bson_preserve_nested_objects_and_arrays", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "r5_bson_docs",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("create r5_bson_docs: %v", err)
		}
		rawBSON, err := bson.Marshal(bson.D{
			{Key: "nested", Value: bson.D{{Key: "x", Value: int64(7)}}},
			{Key: "tags", Value: bson.A{"go", "sql"}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO r5_bson_docs (_id, doc) VALUES (?, ?)`, "d1", rawBSON); err != nil {
			t.Fatalf("insert r5_bson_docs: %v", err)
		}

		var x, rn int64
		if err := db.QueryRow(`SELECT nested.x, ROW_NUMBER() OVER () FROM r5_bson_docs`).Scan(&x, &rn); err != nil {
			t.Fatalf("query nested.x with window: %v", err)
		}
		if x != 7 || rn != 1 {
			t.Fatalf("nested.x with window got (%d, %d), want (7, 1)", x, rn)
		}

		rows, err := db.Query(`SELECT t, ROW_NUMBER() OVER (ORDER BY t) FROM r5_bson_docs, UNNEST(tags) AS t ORDER BY t`)
		if err != nil {
			t.Fatalf("query UNNEST(tags) with window: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var tags []string
		var rns []int64
		for rows.Next() {
			var tag string
			var rowNum int64
			if err := rows.Scan(&tag, &rowNum); err != nil {
				t.Fatalf("scan UNNEST(tags): %v", err)
			}
			tags = append(tags, tag)
			rns = append(rns, rowNum)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		if len(tags) != 2 || tags[0] != "go" || tags[1] != "sql" || rns[0] != 1 || rns[1] != 2 {
			t.Fatalf("UNNEST(tags) with window got tags=%v rns=%v, want [go sql] [1 2]", tags, rns)
		}
	})

	// 2. Codex 4816100645: Preserve integer sums across intermediate overflow.
	t.Run("sum_preserve_integer_across_intermediate_overflow", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE r5_big (id BIGINT PRIMARY KEY, n BIGINT)`); err != nil {
			t.Fatalf("create r5_big: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO r5_big (id, n) VALUES (1, 9223372036854775807), (2, 1), (3, -9223372036854775807)`); err != nil {
			t.Fatalf("insert r5_big: %v", err)
		}

		var cteSum int64
		if err := db.QueryRow(`WITH v AS (SELECT n FROM r5_big) SELECT SUM(n) FROM v`).Scan(&cteSum); err != nil {
			t.Fatalf("CTE SUM(n): %v", err)
		}
		if cteSum != 1 {
			t.Fatalf("CTE SUM(n) got %d, want 1", cteSum)
		}

		rows, err := db.Query(`SELECT SUM(n) OVER () FROM r5_big`)
		if err != nil {
			t.Fatalf("window SUM(n) OVER (): %v", err)
		}
		defer func() { _ = rows.Close() }()
		count := 0
		for rows.Next() {
			var winSum int64
			if err := rows.Scan(&winSum); err != nil {
				t.Fatalf("scan window SUM(n): %v", err)
			}
			count++
			if winSum != 1 {
				t.Fatalf("row %d: window SUM(n) OVER () got %d, want 1", count, winSum)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("window rows err: %v", err)
		}
		if count != 3 {
			t.Fatalf("window SUM(n) OVER () returned %d rows, want 3", count)
		}
	})

	// 3. Codex 4816100649: Resolve aggregate SELECT aliases inside ORDER BY expressions.
	t.Run("grouped_order_by_aggregate_alias_expr", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE r5_grp (id BIGINT PRIMARY KEY, x BIGINT)`); err != nil {
			t.Fatalf("create r5_grp: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO r5_grp (id, x) VALUES (1, 10), (2, 20)`); err != nil {
			t.Fatalf("insert r5_grp: %v", err)
		}

		rows, err := db.Query(`WITH v AS (SELECT id, x FROM r5_grp) SELECT id, SUM(x) AS s FROM v GROUP BY id ORDER BY s + 1 DESC`)
		if err != nil {
			t.Fatalf("grouped ORDER BY s + 1 DESC: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var ids []int64
		var sums []int64
		for rows.Next() {
			var id, s int64
			if err := rows.Scan(&id, &s); err != nil {
				t.Fatalf("scan grouped ORDER BY: %v", err)
			}
			ids = append(ids, id)
			sums = append(sums, s)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("grouped rows err: %v", err)
		}
		if len(ids) != 2 || ids[0] != 2 || ids[1] != 1 || sums[0] != 20 || sums[1] != 10 {
			t.Fatalf("grouped ORDER BY s + 1 DESC got ids=%v sums=%v, want [2 1] [20 10]", ids, sums)
		}
	})
}

func TestSQLDialect_Round6Regressions(t *testing.T) {
	t.Run("RLSProtectedSchemalessWindow", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "rls_docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("rls_docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), []byte(`{"tenant_id":"tenant-a","val":10}`)); err != nil {
			t.Fatalf("Insert d1: %v", err)
		}
		if _, err := col.Insert([]byte("d2"), []byte(`{"tenant_id":"tenant-b","val":20}`)); err != nil {
			t.Fatalf("Insert d2: %v", err)
		}
		col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

		// Without principal, extended query must still fail closed.
		if _, err := db.QueryContext(context.Background(), `SELECT _id, ROW_NUMBER() OVER () FROM rls_docs`); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
			t.Fatalf("QueryContext(no principal) err=%v, want ErrRLSMissingPrincipal", err)
		}

		// With authorized principal, extended window query must succeed and return only tenant-a rows.
		ctxA := collections.WithPrincipal(context.Background(), collections.Principal{
			TenantID:  "tenant-a",
			SubjectID: "u1",
		})
		rows, err := db.QueryContext(ctxA, `SELECT _id, ROW_NUMBER() OVER () FROM rls_docs`)
		if err != nil {
			t.Fatalf("QueryContext(tenant-a): %v", err)
		}
		defer func() { _ = rows.Close() }()
		var ids []string
		var rns []int64
		for rows.Next() {
			var id string
			var rn int64
			if err := rows.Scan(&id, &rn); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			ids = append(ids, id)
			rns = append(rns, rn)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		if len(ids) != 1 || ids[0] != "d1" || rns[0] != 1 {
			t.Fatalf("RLS window query got ids=%v rns=%v, want [d1] [1]", ids, rns)
		}
	})

	t.Run("NestedDocumentPathJoinKey", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "nested_docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("nested_docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		for _, rec := range []struct {
			id  string
			doc string
		}{
			{"d1", `{"nested":{"x":10}}`},
			{"d2", `{"nested":{"x":10}}`},
			{"d3", `{"nested":{"x":20}}`},
			{"d4", `{"other":1}`},
		} {
			if _, err := col.Insert([]byte(rec.id), []byte(rec.doc)); err != nil {
				t.Fatalf("Insert %s: %v", rec.id, err)
			}
		}

		rows, err := db.Query(`SELECT a._id, b._id, ROW_NUMBER() OVER (ORDER BY a._id, b._id) FROM nested_docs a JOIN nested_docs b ON a.nested.x = b.nested.x ORDER BY a._id, b._id`)
		if err != nil {
			t.Fatalf("nested path join query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var got []string
		for rows.Next() {
			var aID, bID string
			var rn int64
			if err := rows.Scan(&aID, &bID, &rn); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			got = append(got, fmt.Sprintf("%s:%s:%d", aID, bID, rn))
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		want := []string{"d1:d1:1", "d1:d2:2", "d2:d1:3", "d2:d2:4", "d3:d3:5"}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("nested path join got %v, want %v", got, want)
		}
	})

	t.Run("ScalarAggregateInsideWindowArg", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`CREATE TABLE t_win_agg (id INT PRIMARY KEY, grp TEXT, val INT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO t_win_agg (id, grp, val) VALUES (1, 'a', 10), (2, 'b', 20)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		var total int64
		if err := db.QueryRow(`SELECT SUM(COUNT(*)) OVER () FROM t_win_agg`).Scan(&total); err != nil {
			t.Fatalf("SELECT SUM(COUNT(*)) OVER (): %v", err)
		}
		if total != 2 {
			t.Fatalf("SUM(COUNT(*)) OVER () got %d, want 2", total)
		}

		rows, err := db.Query(`SELECT grp, SUM(COUNT(*)) OVER () FROM t_win_agg GROUP BY grp ORDER BY grp`)
		if err != nil {
			t.Fatalf("grouped SUM(COUNT(*)) OVER (): %v", err)
		}
		defer func() { _ = rows.Close() }()
		var got []string
		for rows.Next() {
			var grp string
			var s int64
			if err := rows.Scan(&grp, &s); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			got = append(got, fmt.Sprintf("%s:%d", grp, s))
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		if strings.Join(got, ",") != "a:2,b:2" {
			t.Fatalf("grouped SUM(COUNT(*)) OVER () got %v, want [a:2 b:2]", got)
		}
	})
}

func TestSQLDialect_Round7Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE t_corr_derived (id BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_corr_derived (id) VALUES (1), (2)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var gotID int64
	if err := db.QueryRow(`SELECT id FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS x) d WHERE x = id)`).Scan(&gotID); err != nil {
		t.Fatalf("correlated EXISTS over derived table: %v", err)
	}
	if gotID != 1 {
		t.Fatalf("got id=%d, want 1", gotID)
	}

	if _, err := db.Query(`SELECT (SELECT x FROM (SELECT 1 AS x) d WHERE x = id) FROM t_corr_derived`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("correlated scalar subquery over derived table: expected ErrUnsupportedSQL, got %v", err)
	}

	// Round 8: correlated scalar subquery referencing outer inside derived FROM source must fail closed.
	if _, err := db.Query(`SELECT id, (SELECT x FROM (SELECT t_corr_derived.id AS x) d) FROM t_corr_derived`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("correlated scalar subquery with outer ref in derived FROM: expected ErrUnsupportedSQL, got %v", err)
	}

	// Round 8: CASE expression mixing inner & outer scopes inside EXISTS must not be misclassified as outer-only.
	if _, err := db.Exec(`CREATE TABLE u_corr_case (id BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE u_corr_case: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO u_corr_case (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT u_corr_case: %v", err)
	}
	if _, err := db.Query(`SELECT id FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM u_corr_case u WHERE CASE WHEN u.id = t_corr_derived.id THEN TRUE ELSE FALSE END = TRUE)`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("mixed-scope CASE in correlated EXISTS: expected ErrUnsupportedSQL, got %v", err)
	}

	// Round 9: nested subquery re-declaring outermost table name must shadow outer alias cleanly.
	rows, err := db.Query(`SELECT id FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM t_corr_derived u WHERE EXISTS (SELECT 1 FROM t_corr_derived WHERE t_corr_derived.id = 1)) ORDER BY id`)
	if err != nil {
		t.Fatalf("nested EXISTS shadowing outer table: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var gotIDs []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		gotIDs = append(gotIDs, v)
	}
	if len(gotIDs) != 2 || gotIDs[0] != 1 || gotIDs[1] != 2 {
		t.Fatalf("nested EXISTS got %v, want [1 2]", gotIDs)
	}

	// Round 9: scalar subquery inside window ORDER BY / PARTITION BY.
	var firstID, firstRN int64
	if err := db.QueryRow(`SELECT id, ROW_NUMBER() OVER (PARTITION BY (SELECT 1) ORDER BY (SELECT 1)) FROM t_corr_derived ORDER BY id LIMIT 1`).Scan(&firstID, &firstRN); err != nil {
		t.Fatalf("scalar subquery in window spec: %v", err)
	}
	if firstID != 1 || firstRN != 1 {
		t.Fatalf("window scalar subquery got (%d, %d), want (1, 1)", firstID, firstRN)
	}

	// Round 11: self-join aliasing only right-hand table with window function.
	sjRows, err := db.Query(`SELECT t_corr_derived.id, b.id, ROW_NUMBER() OVER (ORDER BY t_corr_derived.id) FROM t_corr_derived JOIN t_corr_derived b ON t_corr_derived.id = b.id`)
	if err != nil {
		t.Fatalf("self-join with window: %v", err)
	}
	defer func() { _ = sjRows.Close() }()
	sjCount := 0
	for sjRows.Next() {
		var a, b, rn int64
		if err := sjRows.Scan(&a, &b, &rn); err != nil {
			t.Fatalf("self-join Scan: %v", err)
		}
		sjCount++
	}
	if sjCount != 2 {
		t.Fatalf("self-join with window got %d rows, want 2", sjCount)
	}

	// Round 11: outer reference inside subquery JOIN ON must fail closed.
	if _, err := db.Query(`SELECT id FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM u_corr_case a JOIN u_corr_case b ON b.id = t_corr_derived.id)`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("correlated EXISTS in JOIN ON: expected ErrUnsupportedSQL, got %v", err)
	}

	// Round 12: INSERT into a persisted view with WithDefaultFormat enabled must fail closed
	// and must not auto-create a physical collection shadowing the view.
	dbAuto := tdbsql.OpenDB(mgr, tdbsql.WithDefaultFormat(collections.DocumentFormatJSON))
	defer func() { _ = dbAuto.Close() }()
	if _, err := dbAuto.Exec(`CREATE VIEW v_insert_guard AS SELECT id FROM t_corr_derived`); err != nil {
		t.Fatalf("CREATE VIEW v_insert_guard: %v", err)
	}
	if _, err := dbAuto.Exec(`INSERT INTO v_insert_guard (_id, doc) VALUES ('k1', '{"id":99}')`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("INSERT INTO view with WithDefaultFormat: expected ErrUnsupportedSQL, got %v", err)
	}
	if _, err := mgr.OpenCollection("v_insert_guard"); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("expected no physical collection shadowing view, got err=%v", err)
	}
	var viewCount int64
	if err := dbAuto.QueryRow(`SELECT COUNT(*) FROM v_insert_guard`).Scan(&viewCount); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM v_insert_guard: %v", err)
	}
	if viewCount != 2 {
		t.Fatalf("SELECT COUNT(*) FROM v_insert_guard got %d, want 2", viewCount)
	}

	// Round 13: persisted view columns in correlation scope detection (Codex 4816513234).
	if _, err := db.Exec(`CREATE VIEW v_corr_const AS SELECT 1 AS y`); err != nil {
		t.Fatalf("CREATE VIEW v_corr_const: %v", err)
	}
	var viewCorrID int64
	if err := db.QueryRow(`SELECT id FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM v_corr_const WHERE y = id)`).Scan(&viewCorrID); err != nil {
		t.Fatalf("correlated EXISTS over persisted view: %v", err)
	}
	if viewCorrID != 1 {
		t.Fatalf("correlated EXISTS over persisted view got %d, want 1", viewCorrID)
	}
	if _, err := db.Query(`SELECT (SELECT y FROM v_corr_const WHERE y = id) FROM t_corr_derived`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("correlated scalar subquery over persisted view: expected ErrUnsupportedSQL, got %v", err)
	}

	// Round 13: nested subquery correlation scope retains schema metadata (Codex 4816513237).
	if _, err := db.Exec(`CREATE TABLE u_nested_y (y BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE u_nested_y: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO u_nested_y (y) VALUES (1)`); err != nil {
		t.Fatalf("INSERT u_nested_y: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE v_nested_z (z BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE v_nested_z: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO v_nested_z (z) VALUES (1)`); err != nil {
		t.Fatalf("INSERT v_nested_z: %v", err)
	}
	if _, err := db.Query(`SELECT id FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM u_nested_y WHERE EXISTS (SELECT 1 FROM v_nested_z WHERE z = id))`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("nested unqualified outer correlation: expected ErrUnsupportedSQL, got %v", err)
	}

	// Round 14: outer reference inside subquery UNNEST path must fail closed (Codex 4816557341).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r14_unnest_docs"}); err != nil {
		t.Fatalf("CreateCollection r14_unnest_docs: %v", err)
	}
	uCol, err := mgr.OpenCollection("r14_unnest_docs")
	if err != nil {
		t.Fatalf("OpenCollection r14_unnest_docs: %v", err)
	}
	if _, err := uCol.Insert([]byte("d1"), []byte(`{"id":1,"tags":[1,2]}`)); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if _, err := db.Query(`SELECT id, (SELECT COUNT(*) FROM (SELECT 1 AS x) u CROSS JOIN UNNEST(d.tags) AS tag) FROM r14_unnest_docs d ORDER BY id`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("correlated scalar subquery via UNNEST path: expected ErrUnsupportedSQL, got %v", err)
	}

	// Round 14: compound GROUP BY key with differing column qualification (Codex 4816557350).
	gRows, err := db.Query(`WITH v AS (SELECT id FROM t_corr_derived) SELECT CAST(v.id AS TEXT), COUNT(*) FROM v GROUP BY CAST(id AS TEXT) ORDER BY CAST(v.id AS TEXT)`)
	if err != nil {
		t.Fatalf("qualified compound GROUP BY: %v", err)
	}
	defer func() { _ = gRows.Close() }()
	var gOut []string
	for gRows.Next() {
		var txt string
		var cnt int64
		if err := gRows.Scan(&txt, &cnt); err != nil {
			t.Fatalf("scan qualified compound GROUP BY: %v", err)
		}
		gOut = append(gOut, fmt.Sprintf("%s:%d", txt, cnt))
	}
	if strings.Join(gOut, ",") != "1:1,2:1" {
		t.Fatalf("qualified compound GROUP BY got %v, want [1:1 2:1]", gOut)
	}

	// Round 15: unrecognized nested path root must not fall back to top-level column (Codex 4816588212).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r15_missing_root"}); err != nil {
		t.Fatalf("CreateCollection r15_missing_root: %v", err)
	}
	mCol, err := mgr.OpenCollection("r15_missing_root")
	if err != nil {
		t.Fatalf("OpenCollection r15_missing_root: %v", err)
	}
	if _, err := mCol.Insert([]byte("m1"), []byte(`{"x":10}`)); err != nil {
		t.Fatalf("Insert m1: %v", err)
	}
	var missingVal any
	var missingRN int64
	if err := db.QueryRow(`SELECT missing.x, ROW_NUMBER() OVER () FROM r15_missing_root`).Scan(&missingVal, &missingRN); err != nil {
		t.Fatalf("SELECT missing.x with window: %v", err)
	}
	if missingVal != nil || missingRN != 1 {
		t.Fatalf("SELECT missing.x with window got (%#v, %d), want (<nil>, 1)", missingVal, missingRN)
	}

	// Round 15: derived output naming matches execution defaultExprName (Codex 4816588217).
	var col1Got int64
	if err := db.QueryRow(`WITH o AS (SELECT id AS col1 FROM t_corr_derived) SELECT col1 FROM o WHERE EXISTS (SELECT 1 FROM (SELECT 1) d WHERE col1 = 1)`).Scan(&col1Got); err != nil {
		t.Fatalf("derived output name col1 correlation: %v", err)
	}
	if col1Got != 1 {
		t.Fatalf("derived output name col1 got %d, want 1", col1Got)
	}

	// Round 16: UNNEST alias shadows outer column name in correlation scope (Codex 4816628443).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r16_unnest_shadow"}); err != nil {
		t.Fatalf("CreateCollection r16_unnest_shadow: %v", err)
	}
	sCol, err := mgr.OpenCollection("r16_unnest_shadow")
	if err != nil {
		t.Fatalf("OpenCollection r16_unnest_shadow: %v", err)
	}
	if _, err := sCol.Insert([]byte("s1"), []byte(`{"tags":[2]}`)); err != nil {
		t.Fatalf("Insert s1: %v", err)
	}
	uRows, err := db.Query(`SELECT id FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM (SELECT tags FROM r16_unnest_shadow) d CROSS JOIN UNNEST(d.tags) AS id WHERE id = 1)`)
	if err != nil {
		t.Fatalf("UNNEST alias shadowing outer column: %v", err)
	}
	defer func() { _ = uRows.Close() }()
	if uRows.Next() {
		t.Fatalf("UNNEST alias shadowing outer column: expected 0 rows, got at least 1")
	}

	// Round 16: unqualified outer JSON document path detected as correlated (Codex 4816628449).
	if _, err := db.Exec(`CREATE TABLE r16_json_outer (id BIGINT PRIMARY KEY, obj JSON)`); err != nil {
		t.Fatalf("CREATE TABLE r16_json_outer: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r16_json_outer (id, obj) VALUES (1, '{"x":42}')`); err != nil {
		t.Fatalf("INSERT r16_json_outer: %v", err)
	}
	if _, err := db.Query(`SELECT id, (SELECT obj.x) FROM r16_json_outer`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("unqualified outer JSON path in scalar subquery: expected ErrUnsupportedSQL, got %v", err)
	}

	// Round 17: aggregates and windows inside resolved IN subquery predicates (Codex 4816661558, 4816661563).
	var aggIn bool
	if err := db.QueryRow(`SELECT COUNT(*) IN (SELECT 2) FROM t_corr_derived`).Scan(&aggIn); err != nil {
		t.Fatalf("SELECT COUNT(*) IN (SELECT 2): %v", err)
	}
	if !aggIn {
		t.Fatalf("SELECT COUNT(*) IN (SELECT 2) got %v, want true", aggIn)
	}

	wInRows, err := db.Query(`SELECT ROW_NUMBER() OVER (ORDER BY id) IN (SELECT 1) FROM t_corr_derived ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT ROW_NUMBER() OVER (...) IN (SELECT 1): %v", err)
	}
	defer func() { _ = wInRows.Close() }()
	var wInGot []bool
	for wInRows.Next() {
		var b bool
		if err := wInRows.Scan(&b); err != nil {
			t.Fatalf("scan window IN: %v", err)
		}
		wInGot = append(wInGot, b)
	}
	if len(wInGot) != 2 || !wInGot[0] || wInGot[1] {
		t.Fatalf("SELECT ROW_NUMBER() OVER (...) IN (SELECT 1) got %v, want [true false]", wInGot)
	}

	// Round 18: resolved IN subquery predicates wrapped in scalar functions / CAST (Codex 4816704176).
	var coalGot bool
	if err := db.QueryRow(`SELECT COALESCE(1 IN (SELECT 1), FALSE)`).Scan(&coalGot); err != nil {
		t.Fatalf("SELECT COALESCE(1 IN (SELECT 1), FALSE): %v", err)
	}
	if !coalGot {
		t.Fatalf("COALESCE(1 IN (SELECT 1), FALSE) got %v, want true", coalGot)
	}
	var castGot string
	if err := db.QueryRow(`SELECT CAST(1 IN (SELECT 1) AS TEXT)`).Scan(&castGot); err != nil {
		t.Fatalf("SELECT CAST(1 IN (SELECT 1) AS TEXT): %v", err)
	}
	if castGot != "true" {
		t.Fatalf("CAST(1 IN (SELECT 1) AS TEXT) got %q, want \"true\"", castGot)
	}

	// Round 19: distinct IN subqueries in aggregate args must not collide in aggCanon (Codex 4816743449).
	var s1, s2 int64
	if err := db.QueryRow(`SELECT SUM(CASE WHEN id IN (SELECT 1) THEN 1 ELSE 0 END), SUM(CASE WHEN id IN (SELECT 99) THEN 1 ELSE 0 END) FROM t_corr_derived`).Scan(&s1, &s2); err != nil {
		t.Fatalf("distinct IN subqueries in SUM(CASE): %v", err)
	}
	if s1 != 1 || s2 != 0 {
		t.Fatalf("distinct IN subqueries in SUM(CASE) got (%d, %d), want (1, 0)", s1, s2)
	}

	// Round 19: lifted custom predicate name must not collide with input column __custom_sub_0 (Codex 4816743451).
	var customColGot int64
	if err := db.QueryRow(`SELECT COALESCE(NULL, __custom_sub_0, 1 IN (SELECT 1)) FROM (SELECT 42 AS __custom_sub_0) d`).Scan(&customColGot); err != nil {
		t.Fatalf("collision-free lifted custom predicate name: %v", err)
	}
	if customColGot != 42 {
		t.Fatalf("collision-free lifted custom predicate got %d, want 42", customColGot)
	}

	// Round 20: equivalent IN subqueries in SELECT and GROUP BY match structurally (Codex 4816773650).
	gInRows, err := db.Query(`SELECT id IN (SELECT 1), COUNT(*) FROM t_corr_derived GROUP BY id IN (SELECT 1) ORDER BY id IN (SELECT 1) DESC`)
	if err != nil {
		t.Fatalf("GROUP BY id IN (SELECT 1): %v", err)
	}
	defer func() { _ = gInRows.Close() }()
	var gInGot []string
	for gInRows.Next() {
		var b bool
		var cnt int64
		if err := gInRows.Scan(&b, &cnt); err != nil {
			t.Fatalf("scan GROUP BY IN: %v", err)
		}
		gInGot = append(gInGot, fmt.Sprintf("%v:%d", b, cnt))
	}
	if strings.Join(gInGot, ",") != "true:1,false:1" {
		t.Fatalf("GROUP BY id IN (SELECT 1) got %v, want [true:1 false:1]", gInGot)
	}

	// Round 20: derived table SELECT * over UNNEST exposes UNNEST alias to correlation scope (Codex 4816773654).
	if _, err := db.Exec(`CREATE TABLE r20_unnest_star (id BIGINT PRIMARY KEY, obj JSON)`); err != nil {
		t.Fatalf("CREATE TABLE r20_unnest_star: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r20_unnest_star (id, obj) VALUES (1, '[]'), (2, '[1,2]')`); err != nil {
		t.Fatalf("INSERT r20_unnest_star: %v", err)
	}
	usRows, err := db.Query(`SELECT id FROM r20_unnest_star WHERE EXISTS (SELECT 1 FROM (SELECT * FROM (SELECT obj AS tags FROM r20_unnest_star WHERE id = 2) d CROSS JOIN UNNEST(d.tags) AS id) q WHERE id = 1) ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT * over UNNEST correlation scope: %v", err)
	}
	defer func() { _ = usRows.Close() }()
	var usIDs []int64
	for usRows.Next() {
		var id int64
		if err := usRows.Scan(&id); err != nil {
			t.Fatalf("scan r20_unnest_star: %v", err)
		}
		usIDs = append(usIDs, id)
	}
	if len(usIDs) != 2 || usIDs[0] != 1 || usIDs[1] != 2 {
		t.Fatalf("SELECT * over UNNEST got %v, want [1 2]", usIDs)
	}

	// Round 21: unsigned 64-bit values distinguished in resolved predicate canonical keys (Codex 4816808221).
	var uSum1, uSum2 int64
	if err := db.QueryRow(`SELECT SUM(CASE WHEN 9223372036854775808 IN (SELECT 9223372036854775808) THEN 1 ELSE 0 END), SUM(CASE WHEN 9223372036854775808 IN (SELECT 9223372036854775809) THEN 1 ELSE 0 END) FROM t_corr_derived`).Scan(&uSum1, &uSum2); err != nil {
		t.Fatalf("unsigned IN subquery aggregate dedup: %v", err)
	}
	if uSum1 != 2 || uSum2 != 0 {
		t.Fatalf("unsigned IN subquery aggregate dedup got (%d, %d), want (2, 0)", uSum1, uSum2)
	}

	// Round 21: local CTE inside derived table SELECT * feeds correlation scope (Codex 4816808224).
	var localCTEID int64
	if err := db.QueryRow(`SELECT id FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM (WITH c AS (SELECT 1 AS y) SELECT * FROM c) d WHERE y = id)`).Scan(&localCTEID); err != nil {
		t.Fatalf("local CTE derived SELECT * correlation: %v", err)
	}
	if localCTEID != 1 {
		t.Fatalf("local CTE derived SELECT * correlation got %d, want 1", localCTEID)
	}

	// Round 22: persisted view schema inference isolated from shadowing caller CTE (Codex 4816848364).
	if _, err := db.Exec(`CREATE VIEW v_r22_iso AS SELECT *, ROW_NUMBER() OVER () AS n FROM t_corr_derived`); err != nil {
		t.Fatalf("CREATE VIEW v_r22_iso: %v", err)
	}
	var isoY int64
	if err := db.QueryRow(`WITH t_corr_derived AS (SELECT 1 AS y) SELECT y FROM t_corr_derived WHERE EXISTS (SELECT 1 FROM v_r22_iso WHERE id = y)`).Scan(&isoY); err != nil {
		t.Fatalf("persisted view isolated from caller CTE: %v", err)
	}
	if isoY != 1 {
		t.Fatalf("persisted view isolated from caller CTE got %d, want 1", isoY)
	}

	// Round 22: correlated scalar aggregate EXISTS with local CTE (Codex 4816848368).
	aggRows, err := db.Query(`SELECT id FROM t_corr_derived WHERE EXISTS (WITH c AS (SELECT 1 AS y) SELECT COUNT(*) FROM c WHERE y = t_corr_derived.id) ORDER BY id`)
	if err != nil {
		t.Fatalf("correlated aggregate EXISTS with local CTE: %v", err)
	}
	defer func() { _ = aggRows.Close() }()
	var aggIDs []int64
	for aggRows.Next() {
		var id int64
		if err := aggRows.Scan(&id); err != nil {
			t.Fatalf("scan correlated aggregate EXISTS: %v", err)
		}
		aggIDs = append(aggIDs, id)
	}
	if len(aggIDs) != 2 || aggIDs[0] != 1 || aggIDs[1] != 2 {
		t.Fatalf("correlated aggregate EXISTS with local CTE got %v, want [1 2]", aggIDs)
	}

	// Round 23: post-JOIN UNNEST referencing right-hand table column (Codex 4816892671).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r23_u_tags"}); err != nil {
		t.Fatalf("CreateCollection r23_u_tags: %v", err)
	}
	uTagCol, err := mgr.OpenCollection("r23_u_tags")
	if err != nil {
		t.Fatalf("OpenCollection r23_u_tags: %v", err)
	}
	if _, err := uTagCol.Insert([]byte("u1"), []byte(`{"id":1,"tags":["alpha","beta"]}`)); err != nil {
		t.Fatalf("Insert u1: %v", err)
	}
	juRows, err := db.Query(`SELECT tag, ROW_NUMBER() OVER (ORDER BY tag) FROM t_corr_derived t JOIN r23_u_tags u ON t.id = u.id CROSS JOIN UNNEST(u.tags) AS tag ORDER BY tag`)
	if err != nil {
		t.Fatalf("post-JOIN UNNEST: %v", err)
	}
	defer func() { _ = juRows.Close() }()
	var juGot []string
	for juRows.Next() {
		var tag string
		var rn int64
		if err := juRows.Scan(&tag, &rn); err != nil {
			t.Fatalf("scan post-JOIN UNNEST: %v", err)
		}
		juGot = append(juGot, fmt.Sprintf("%s:%d", tag, rn))
	}
	if strings.Join(juGot, ",") != "alpha:1,beta:2" {
		t.Fatalf("post-JOIN UNNEST got %v, want [alpha:1 beta:2]", juGot)
	}

	// Round 24: ENGINE = column typed storage columns included in correlation detection (Codex 4816940109).
	if _, err := db.Exec(`CREATE TABLE r24_col_tbl (id INT, x INT) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE r24_col_tbl: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO r24_col_tbl (_id, id, x) VALUES ('k1', 1, 10)`); err != nil {
		t.Fatalf("INSERT r24_col_tbl: %v", err)
	}
	var colY int64
	if err := db.QueryRow(`SELECT y FROM (SELECT 1 AS y) o WHERE EXISTS (SELECT 1 FROM r24_col_tbl WHERE id = y)`).Scan(&colY); err != nil {
		t.Fatalf("correlated EXISTS over ENGINE=column table: %v", err)
	}
	if colY != 1 {
		t.Fatalf("correlated EXISTS over ENGINE=column table got %d, want 1", colY)
	}
}

func TestSQLDialect_CodeRabbitPR6429_Round2(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// #1: canonicalQueryValueKey preserves object key order so aggregates with
	// different object-order IN sets do not collide.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cr2_objs"}); err != nil {
		t.Fatalf("create cr2_objs: %v", err)
	}
	objCol, err := mgr.OpenCollection("cr2_objs")
	if err != nil {
		t.Fatalf("open cr2_objs: %v", err)
	}
	if _, err := objCol.Insert([]byte("o1"), []byte(`{"id":1,"obj":{"a":1,"b":2}}`)); err != nil {
		t.Fatalf("insert o1: %v", err)
	}
	if _, err := objCol.Insert([]byte("o2"), []byte(`{"id":2,"obj":{"b":2,"a":1}}`)); err != nil {
		t.Fatalf("insert o2: %v", err)
	}
	var sumAB, sumBA int64
	if err := db.QueryRow(`
		SELECT
			SUM(CASE WHEN obj IN (SELECT obj FROM cr2_objs WHERE id = 1) THEN 1 ELSE 0 END),
			SUM(CASE WHEN obj IN (SELECT obj FROM cr2_objs WHERE id = 2) THEN 1 ELSE 0 END)
		FROM cr2_objs WHERE id = 1
	`).Scan(&sumAB, &sumBA); err != nil {
		t.Fatalf("object-order aggregate IN: %v", err)
	}
	if sumAB != 1 || sumBA != 0 {
		t.Fatalf("object-order aggregate IN got (%d, %d), want (1, 0)", sumAB, sumBA)
	}

	// #2: Canceled context does not execute DROP TABLE / point UPDATE / point DELETE.
	if _, err := db.Exec(`CREATE TABLE cr2_ctx (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("create cr2_ctx: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO cr2_ctx (id, v) VALUES (1, 10)`); err != nil {
		t.Fatalf("insert cr2_ctx: %v", err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.ExecContext(canceledCtx, `DROP TABLE cr2_ctx`); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled DROP TABLE err=%v, want context.Canceled", err)
	}
	if _, err := db.ExecContext(canceledCtx, `UPDATE cr2_ctx SET v = 99 WHERE _id = '1'`); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled point UPDATE err=%v, want context.Canceled", err)
	}
	if _, err := db.ExecContext(canceledCtx, `DELETE FROM cr2_ctx WHERE _id = '1'`); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled point DELETE err=%v, want context.Canceled", err)
	}
	var ctxV int64
	if err := db.QueryRow(`SELECT v FROM cr2_ctx WHERE id = 1`).Scan(&ctxV); err != nil || ctxV != 10 {
		t.Fatalf("cr2_ctx mutated despite canceled context: v=%d err=%v", ctxV, err)
	}

	// #3: ALTER TABLE ADD COLUMN works on a 128-byte table name.
	longTable := "t_" + strings.Repeat("a", 126)
	if len(longTable) != 128 {
		t.Fatalf("expected 128-byte table name, got %d", len(longTable))
	}
	if _, err := db.Exec(fmt.Sprintf(`CREATE TABLE %s (id INT PRIMARY KEY)`, longTable)); err != nil {
		t.Fatalf("create 128-byte table: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note TEXT NULL`, longTable)); err != nil {
		t.Fatalf("ALTER TABLE on 128-byte table: %v", err)
	}

	// #5: Failed multi-statement ExecContext batch rolls back a transaction opened by the batch.
	if _, err := db.Exec(`CREATE TABLE cr2_batch_tx (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create cr2_batch_tx: %v", err)
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(context.Background(), `BEGIN; INSERT INTO cr2_batch_tx (id) VALUES (1); SELECT FROM; COMMIT`); err == nil {
		t.Fatalf("expected parse error from failed multi-statement batch")
	}
	var cntAfterFail int64
	if err := conn.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM cr2_batch_tx`).Scan(&cntAfterFail); err != nil {
		t.Fatalf("query after failed batch: %v", err)
	}
	if cntAfterFail != 0 {
		t.Fatalf("failed batch left staged row visible: count=%d, want 0", cntAfterFail)
	}
	if _, err := conn.ExecContext(context.Background(), `COMMIT`); err == nil {
		t.Fatalf("expected COMMIT after rolled-back batch to fail with no active tx")
	}

	// #6: Excessive numbered placeholder in multi-statement batch returns error instead of panicking.
	if _, err := db.Exec(`INSERT INTO cr2_batch_tx (id) VALUES (?); INSERT INTO cr2_batch_tx (id) VALUES ($9223372036854775807); SELECT FROM`, 10); err == nil {
		t.Fatalf("expected error for excessive numbered placeholder in batch")
	}

	// #7: Post-JOIN UNNEST without window function routes to extended executor and succeeds.
	if _, err := db.Exec(`CREATE TABLE cr2_t (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create cr2_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO cr2_t (id) VALUES (1)`); err != nil {
		t.Fatalf("insert cr2_t: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cr2_u"}); err != nil {
		t.Fatalf("create cr2_u: %v", err)
	}
	uCol, err := mgr.OpenCollection("cr2_u")
	if err != nil {
		t.Fatalf("open cr2_u: %v", err)
	}
	if _, err := uCol.Insert([]byte("u1"), []byte(`{"id":1,"tags":["go","sql"]}`)); err != nil {
		t.Fatalf("insert cr2_u: %v", err)
	}
	pjRows, err := db.Query(`SELECT tag FROM cr2_t t JOIN cr2_u u ON t.id = u.id CROSS JOIN UNNEST(u.tags) AS tag ORDER BY tag`)
	if err != nil {
		t.Fatalf("post-JOIN UNNEST without window: %v", err)
	}
	defer func() { _ = pjRows.Close() }()
	var pjTags []string
	for pjRows.Next() {
		var tag string
		if err := pjRows.Scan(&tag); err != nil {
			t.Fatalf("scan post-JOIN UNNEST: %v", err)
		}
		pjTags = append(pjTags, tag)
	}
	if strings.Join(pjTags, ",") != "go,sql" {
		t.Fatalf("post-JOIN UNNEST tags got %v, want [go sql]", pjTags)
	}

	// #8: MaxResultBytes is enforced per materialized result, separate from MaxMemoryBytes.
	resDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxResultBytes(140))
	defer func() { _ = resDB.Close() }()
	var cteX int64
	if err := resDB.QueryRow(`WITH c AS (SELECT 1 AS x) SELECT x FROM c`).Scan(&cteX); err != nil {
		t.Fatalf("CTE with MaxResultBytes=140 failed: %v", err)
	}
	if cteX != 1 {
		t.Fatalf("CTE with MaxResultBytes=140 got %d, want 1", cteX)
	}
	if _, err := resDB.Query(`WITH c AS (SELECT '01234567890123456789012345678901234567890123456789012345678901234567890123456789' AS s) SELECT s FROM c`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("oversized CTE result err=%v, want ErrMemoryLimitExceeded", err)
	}

	// #9: Qualified lookup stays on named join source (does not leak left-side column).
	var rx stdsql.NullInt64
	if err := db.QueryRow(`WITH l AS (SELECT 1 AS id, 7 AS x), r AS (SELECT 1 AS id) SELECT r.x FROM l FULL JOIN r ON l.id = r.id`).Scan(&rx); err != nil {
		t.Fatalf("FULL JOIN missing qualified column: %v", err)
	}
	if rx.Valid {
		t.Fatalf("r.x should be NULL when r lacks x, got %d", rx.Int64)
	}
	var robjX int64
	if err := db.QueryRow(`WITH l AS (SELECT 1 AS id, 7 AS x) SELECT r.obj.a FROM l FULL JOIN cr2_objs r ON l.id = r.id WHERE l.id = 1`).Scan(&robjX); err != nil {
		t.Fatalf("FULL JOIN nested r.obj.a: %v", err)
	}
	if robjX != 1 {
		t.Fatalf("r.obj.a got %d, want 1", robjX)
	}

	// #10: Derived SELECT * over a RowSchema table preserves schema columns.
	var derivedID int64
	if err := db.QueryRow(`SELECT id FROM (SELECT * FROM cr2_t) d`).Scan(&derivedID); err != nil {
		t.Fatalf("derived SELECT * over RowSchema table: %v", err)
	}
	if derivedID != 1 {
		t.Fatalf("derived SELECT * id got %d, want 1", derivedID)
	}

	// #11: UNNEST output alias is excluded when checking UNNEST input for outer correlation.
	if _, err := db.Query(`SELECT (SELECT COUNT(*) FROM (SELECT 1 AS x) i CROSS JOIN UNNEST(o.tags) AS o) FROM cr2_u o`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("UNNEST referencing outer alias shadowed by UNNEST output err=%v, want ErrUnsupportedSQL", err)
	}

	// #12: Local CTEs shadow inherited CTEs sequentially during correlation analysis.
	var shadowedCTEVal int64
	if err := db.QueryRow(`WITH a AS (SELECT 9 AS y), o AS (SELECT 7 AS x) SELECT (WITH a AS (SELECT 1 AS x), b AS (SELECT x FROM a) SELECT x FROM b) FROM o`).Scan(&shadowedCTEVal); err != nil {
		t.Fatalf("shadowed local CTE in scalar subquery: %v", err)
	}
	if shadowedCTEVal != 1 {
		t.Fatalf("shadowed local CTE got %d, want 1", shadowedCTEVal)
	}
	if _, err := db.Query(`WITH a AS (SELECT 9 AS y), o AS (SELECT 7 AS x) SELECT (WITH a AS (SELECT 1 AS x), b AS (SELECT o.x FROM a) SELECT x FROM b) FROM o`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("outer ref o.x inside local CTE err=%v, want ErrUnsupportedSQL", err)
	}

	// #13: Scalar subquery inside JSON operator target resolves cleanly.
	var jsonNull stdsql.NullString
	if err := db.QueryRow(`SELECT (SELECT NULL)->>'x'`).Scan(&jsonNull); err != nil {
		t.Fatalf("scalar subquery in JSON target: %v", err)
	}
	if jsonNull.Valid {
		t.Fatalf("expected NULL for (SELECT NULL)->>'x', got %q", jsonNull.String)
	}

	// #14: Correlated inequality in aggregate EXISTS is rejected; supported equality succeeds.
	if _, err := db.Query(`SELECT EXISTS (SELECT COUNT(*) FROM (SELECT 1 AS x) i WHERE i.x < o.id) FROM (SELECT 7 AS id) o`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("correlated inequality in aggregate EXISTS err=%v, want ErrUnsupportedSQL", err)
	}
	var aggEqExists bool
	if err := db.QueryRow(`SELECT EXISTS (SELECT COUNT(*) FROM (SELECT 1 AS x) i WHERE i.x = o.id) FROM (SELECT 7 AS id) o`).Scan(&aggEqExists); err != nil {
		t.Fatalf("correlated equality in aggregate EXISTS: %v", err)
	}
	if !aggEqExists {
		t.Fatalf("correlated equality in aggregate EXISTS got false, want true")
	}

	// #15: Resolved scalar subquery in GROUP BY is a grouping key, not a SELECT-list position.
	var gbScalarCnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT 1) d GROUP BY (SELECT 99)`).Scan(&gbScalarCnt); err != nil {
		t.Fatalf("GROUP BY (SELECT 99): %v", err)
	}
	if gbScalarCnt != 1 {
		t.Fatalf("GROUP BY (SELECT 99) got %d, want 1", gbScalarCnt)
	}
	var gbPosVal, gbPosCnt int64
	if err := db.QueryRow(`SELECT id, COUNT(*) FROM cr2_t GROUP BY 1`).Scan(&gbPosVal, &gbPosCnt); err != nil {
		t.Fatalf("GROUP BY 1: %v", err)
	}
	if gbPosVal != 1 || gbPosCnt != 1 {
		t.Fatalf("GROUP BY 1 got (%d, %d), want (1, 1)", gbPosVal, gbPosCnt)
	}

	// #16: Synthetic window names do not bind unresolved user references.
	var winMissing stdsql.NullInt64
	var winRN int64
	if err := db.QueryRow(`SELECT __win_0, ROW_NUMBER() OVER () FROM (SELECT 7 AS x) d`).Scan(&winMissing, &winRN); err != nil {
		t.Fatalf("unresolved __win_0 with window: %v", err)
	}
	if winMissing.Valid || winRN != 1 {
		t.Fatalf("SELECT __win_0, ROW_NUMBER() OVER () got (%+v, %d), want (NULL, 1)", winMissing, winRN)
	}

	// #18: Invalid window arity is rejected even on empty input; valid window on empty input returns 0 rows.
	if _, err := db.Query(`SELECT ROW_NUMBER(1) OVER () FROM (SELECT 1 AS x WHERE FALSE) d`); !errors.Is(err, tdbsql.ErrSyntax) {
		t.Fatalf("ROW_NUMBER(1) on empty input err=%v, want ErrSyntax", err)
	}
	emptyWinRows, err := db.Query(`SELECT ROW_NUMBER() OVER () FROM (SELECT 1 AS x WHERE FALSE) d`)
	if err != nil {
		t.Fatalf("valid ROW_NUMBER() on empty input: %v", err)
	}
	defer func() { _ = emptyWinRows.Close() }()
	if emptyWinRows.Next() {
		t.Fatalf("expected 0 rows for valid window on empty input")
	}

	// #17 & #19: Window row cloning and ORDER BY key matrix are bounded by MaxMemoryBytes.
	if _, err := db.Exec(`CREATE TABLE cr2_win_mem (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create cr2_win_mem: %v", err)
	}
	var valParts []string
	for i := 1; i <= 1000; i++ {
		valParts = append(valParts, fmt.Sprintf("(%d)", i))
	}
	if _, err := db.Exec(`INSERT INTO cr2_win_mem (id) VALUES ` + strings.Join(valParts, ",")); err != nil {
		t.Fatalf("insert 1000 rows: %v", err)
	}
	memDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(1<<20))
	defer func() { _ = memDB.Close() }()
	// Single-term window over 1000 rows fits within 1 MiB.
	var okCnt int64
	if err := memDB.QueryRow(`SELECT COUNT(*) FROM (SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn FROM cr2_win_mem) q`).Scan(&okCnt); err != nil {
		t.Fatalf("single-term window within 1 MiB failed: %v", err)
	}
	if okCnt != 1000 {
		t.Fatalf("single-term window count got %d, want 1000", okCnt)
	}
	// 128 window expressions over 1000 rows exceeds 1 MiB during upfront row-clone reservation.
	winExprs := make([]string, 128)
	for i := range winExprs {
		winExprs[i] = fmt.Sprintf("ROW_NUMBER() OVER () AS w%d", i)
	}
	if _, err := memDB.Query(`SELECT ` + strings.Join(winExprs, ", ") + ` FROM cr2_win_mem`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("128 windows over 1000 rows err=%v, want ErrMemoryLimitExceeded", err)
	}
	// 128 ORDER BY terms in a single window over 1000 rows exceeds 1 MiB during key-matrix reservation.
	ordTerms := make([]string, 128)
	for i := range ordTerms {
		ordTerms[i] = "id"
	}
	if _, err := memDB.Query(`SELECT ROW_NUMBER() OVER (ORDER BY ` + strings.Join(ordTerms, ", ") + `) FROM cr2_win_mem`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("128 window ORDER BY terms over 1000 rows err=%v, want ErrMemoryLimitExceeded", err)
	}
}

func TestSQLDialect_CodexFinalRegressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Codex 4816983916: Unqualified _doc in a correlated subquery against a
	// physical collection is classified as inner (local), not outer.
	t.Run("virtual_doc_column_local_in_subquery", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cfr_outer (id INT PRIMARY KEY, v INT)`); err != nil {
			t.Fatalf("create cfr_outer: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE cfr_inner (id INT PRIMARY KEY, k INT)`); err != nil {
			t.Fatalf("create cfr_inner: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cfr_outer (id, v) VALUES (1, 10), (2, 20)`); err != nil {
			t.Fatalf("insert cfr_outer: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cfr_inner (id, k) VALUES (100, 10)`); err != nil {
			t.Fatalf("insert cfr_inner: %v", err)
		}

		// Selecting unqualified _doc inside EXISTS against a physical table must
		// NOT be misclassified as referencing the outer table's _doc.
		rows, err := db.Query(`SELECT o.id FROM cfr_outer o WHERE EXISTS (SELECT _doc FROM cfr_inner i WHERE i.k = o.v)`)
		if err != nil {
			t.Fatalf("EXISTS selecting unqualified _doc: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan: %v", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		if len(ids) != 1 || ids[0] != 1 {
			t.Fatalf("EXISTS selecting _doc got ids=%v, want [1]", ids)
		}
	})

	// 2. Codex 4817062848: ALTER TABLE ADD COLUMN _id must enforce TEXT type and
	// reject combining _id with a separate PRIMARY KEY column.
	t.Run("alter_table_add_column_id_validation", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cfr_alt (x INT)`); err != nil {
			t.Fatalf("create cfr_alt: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cfr_alt (_id, x) VALUES ('a', 10)`); err != nil {
			t.Fatalf("insert cfr_alt: %v", err)
		}
		if _, err := db.Exec(`ALTER TABLE cfr_alt ADD COLUMN _id INT`); err == nil {
			t.Fatalf("expected error for ALTER TABLE ADD COLUMN _id INT")
		}
		// Adding _id TEXT succeeds and preserves string _id for existing and new rows.
		if _, err := db.Exec(`ALTER TABLE cfr_alt ADD COLUMN _id TEXT`); err != nil {
			t.Fatalf("ALTER TABLE ADD COLUMN _id TEXT: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cfr_alt (_id, x) VALUES ('b', 20)`); err != nil {
			t.Fatalf("insert after ADD COLUMN _id TEXT: %v", err)
		}
		rows, err := db.Query(`SELECT _id, x FROM cfr_alt ORDER BY _id`)
		if err != nil {
			t.Fatalf("select cfr_alt: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type rec struct {
			id string
			x  int64
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.id, &r.x); err != nil {
				t.Fatalf("scan cfr_alt: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		if len(got) != 2 || got[0] != (rec{"a", 10}) || got[1] != (rec{"b", 20}) {
			t.Fatalf("cfr_alt rows got %+v, want [{a 10} {b 20}]", got)
		}

		// Adding _id TEXT to a table that already has a separate PRIMARY KEY column must fail.
		if _, err := db.Exec(`CREATE TABLE cfr_alt_pk (id INT PRIMARY KEY, x INT)`); err != nil {
			t.Fatalf("create cfr_alt_pk: %v", err)
		}
		if _, err := db.Exec(`ALTER TABLE cfr_alt_pk ADD COLUMN _id TEXT`); err == nil {
			t.Fatalf("expected error for ALTER TABLE ADD COLUMN _id TEXT on table with separate PRIMARY KEY")
		}
	})

	// 3. Codex 4817062854: Unqualified outer JSON path in correlated EXISTS equality.
	t.Run("exists_unqualified_outer_json_path", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cfr_json (id INT PRIMARY KEY, obj JSON)`); err != nil {
			t.Fatalf("create cfr_json: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cfr_json (id, obj) VALUES (1, '{"x":1}'), (2, '{"x":2}')`); err != nil {
			t.Fatalf("insert cfr_json: %v", err)
		}

		for _, q := range []string{
			`SELECT id FROM cfr_json WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS y) u WHERE u.y = obj.x)`,
			`SELECT id FROM cfr_json WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS y) u WHERE obj.x = u.y)`,
			`SELECT id FROM cfr_json t WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS y) u WHERE u.y = t.obj.x)`,
		} {
			rows, err := db.Query(q)
			if err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			var ids []int64
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					_ = rows.Close()
					t.Fatalf("scan %q: %v", q, err)
				}
				ids = append(ids, id)
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				t.Fatalf("rows err %q: %v", q, err)
			}
			_ = rows.Close()
			if len(ids) != 1 || ids[0] != 1 {
				t.Fatalf("query %q got ids=%v, want [1]", q, ids)
			}
		}
	})

	// 4. Codex 4817112225: Local SELECT aliases in ORDER BY / GROUP BY / HAVING
	// must not be misclassified as outer references when sharing an outer column name.
	t.Run("local_select_aliases_not_outer_correlated", func(t *testing.T) {
		for _, q := range []string{
			`WITH v AS (SELECT 1 AS id) SELECT id FROM v WHERE EXISTS (SELECT 1 AS id ORDER BY id)`,
			`WITH v AS (SELECT 1 AS id) SELECT id FROM v WHERE EXISTS (SELECT 1 AS id GROUP BY id HAVING id = 1 ORDER BY id + 1)`,
			`WITH v AS (SELECT 1 AS id) SELECT id FROM v WHERE id IN (SELECT 1 AS id GROUP BY id HAVING id > 0 ORDER BY id)`,
		} {
			var got int64
			if err := db.QueryRow(q).Scan(&got); err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			if got != 1 {
				t.Fatalf("query %q got %d, want 1", q, got)
			}
		}
	})

	// 5. Codex 4817169236: Materialized schemaless inner columns classify
	// unqualified outer correlations accurately (EXISTS returns matching outer
	// row; correlated scalar subquery rejects with ErrUnsupportedSQL).
	t.Run("schemaless_inner_correlation_classification", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE cfr_sl_outer (id INT PRIMARY KEY)`); err != nil {
			t.Fatalf("create cfr_sl_outer: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cfr_sl_outer (id) VALUES (1), (2)`); err != nil {
			t.Fatalf("insert cfr_sl_outer: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cfr_sl_u"}); err != nil {
			t.Fatalf("create cfr_sl_u: %v", err)
		}
		uCol, err := mgr.OpenCollection("cfr_sl_u")
		if err != nil {
			t.Fatalf("open cfr_sl_u: %v", err)
		}
		if _, err := uCol.Insert([]byte("u1"), []byte(`{"y":1}`)); err != nil {
			t.Fatalf("insert cfr_sl_u: %v", err)
		}

		// Unqualified correlated EXISTS against schemaless inner collection returns ID 1.
		var gotUnqual int64
		if err := db.QueryRow(`SELECT id FROM cfr_sl_outer WHERE EXISTS (SELECT 1 FROM cfr_sl_u WHERE y = id)`).Scan(&gotUnqual); err != nil {
			t.Fatalf("unqualified schemaless EXISTS: %v", err)
		}
		if gotUnqual != 1 {
			t.Fatalf("unqualified schemaless EXISTS got %d, want 1", gotUnqual)
		}

		// Correlated scalar subquery against schemaless inner collection rejects with ErrUnsupportedSQL.
		if _, err := db.Query(`SELECT id, (SELECT y FROM cfr_sl_u WHERE y = id) FROM cfr_sl_outer`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("correlated schemaless scalar subquery err=%v, want ErrUnsupportedSQL", err)
		}

		// Qualified predicate also returns ID 1.
		var got int64
		if err := db.QueryRow(`SELECT id FROM cfr_sl_outer t WHERE EXISTS (SELECT 1 FROM cfr_sl_u u WHERE u.y = t.id)`).Scan(&got); err != nil {
			t.Fatalf("qualified schemaless EXISTS: %v", err)
		}
		if got != 1 {
			t.Fatalf("qualified schemaless EXISTS got %d, want 1", got)
		}

		// Uncorrelated predicate without outer-column collision still succeeds.
		rows, err := db.Query(`SELECT id FROM cfr_sl_outer WHERE EXISTS (SELECT 1 FROM cfr_sl_u WHERE y = 1) ORDER BY id`)
		if err != nil {
			t.Fatalf("uncorrelated schemaless EXISTS: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan: %v", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows err: %v", err)
		}
		if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
			t.Fatalf("uncorrelated schemaless EXISTS got %v, want [1 2]", ids)
		}
	})

	// 6. CodeRabbit round 3 regressions (all 9 findings).
	t.Run("coderabbit_round3_regressions", func(t *testing.T) {
		// 4817241105: Reject _treedb_sql_views as DROP TABLE / DML target.
		if _, err := db.Exec(`CREATE TABLE cr3_base (id INT PRIMARY KEY)`); err != nil {
			t.Fatalf("create cr3_base: %v", err)
		}
		if _, err := db.Exec(`CREATE VIEW cr3_v AS SELECT id FROM cr3_base`); err != nil {
			t.Fatalf("create cr3_v: %v", err)
		}
		for _, badSQL := range []string{
			`DROP TABLE _treedb_sql_views`,
			`INSERT INTO _treedb_sql_views (_id) VALUES ('bad')`,
			`UPDATE _treedb_sql_views SET name = 'bad'`,
			`DELETE FROM _treedb_sql_views`,
		} {
			if _, err := db.Exec(badSQL); err == nil {
				t.Fatalf("expected error for %q", badSQL)
			}
		}

		// 4817241111 + 4817507965: Grouped ORDER BY ordinal stays positional on the extended executor.
		if _, err := db.Exec(`CREATE TABLE cr3_ord (x INT, y INT)`); err != nil {
			t.Fatalf("create cr3_ord: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cr3_ord (_id, x, y) VALUES ('r1', 30, 1), ('r2', 10, 1), ('r3', 20, 1)`); err != nil {
			t.Fatalf("insert cr3_ord: %v", err)
		}
		rows, err := db.Query(`WITH c AS (SELECT x, y FROM cr3_ord) SELECT x, 1 AS c, COUNT(*) FROM c GROUP BY x, 2 ORDER BY 1`)
		if err != nil {
			t.Fatalf("grouped ORDER BY 1: %v", err)
		}
		var xs []int64
		for rows.Next() {
			var x, c, cnt int64
			if err := rows.Scan(&x, &c, &cnt); err != nil {
				_ = rows.Close()
				t.Fatalf("scan grouped ORDER BY 1: %v", err)
			}
			xs = append(xs, x)
		}
		_ = rows.Close()
		if len(xs) != 3 || xs[0] != 10 || xs[1] != 20 || xs[2] != 30 {
			t.Fatalf("grouped ORDER BY 1 got %v, want [10 20 30]", xs)
		}

		// 4817241114: Local CTE in scalar subquery over schemaless collection is not resolved as physical collection.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cr3_docs"}); err != nil {
			t.Fatalf("create cr3_docs: %v", err)
		}
		dCol, err := mgr.OpenCollection("cr3_docs")
		if err != nil {
			t.Fatalf("open cr3_docs: %v", err)
		}
		if _, err := dCol.Insert([]byte("d1"), []byte(`{"x":42,"tags":[1,2]}`)); err != nil {
			t.Fatalf("insert cr3_docs: %v", err)
		}
		var scalarOne, scalarX int64
		if err := db.QueryRow(`SELECT (WITH c AS (SELECT * FROM cr3_docs) SELECT 1 FROM c) FROM (SELECT 7 AS x) o`).Scan(&scalarOne); err != nil {
			t.Fatalf("local CTE scalar subquery (SELECT 1): %v", err)
		}
		if scalarOne != 1 {
			t.Fatalf("local CTE scalar subquery (SELECT 1) got %d, want 1", scalarOne)
		}
		if err := db.QueryRow(`SELECT (WITH c AS (SELECT * FROM cr3_docs) SELECT _doc->'x' FROM c) FROM (SELECT 7 AS x) o`).Scan(&scalarX); err != nil {
			t.Fatalf("local CTE scalar subquery (_doc->'x'): %v", err)
		}
		if scalarX != 42 {
			t.Fatalf("local CTE scalar subquery (_doc->'x') got %d, want 42", scalarX)
		}

		// 4817241124: EXISTS with UNNEST over schemaless inner column colliding with outer column.
		var exUnnest bool
		if err := db.QueryRow(`SELECT EXISTS (SELECT 1 FROM cr3_docs CROSS JOIN UNNEST(tags) AS tag) FROM (SELECT 7 AS tags) o`).Scan(&exUnnest); err != nil {
			t.Fatalf("EXISTS with schemaless UNNEST: %v", err)
		}
		if !exUnnest {
			t.Fatalf("EXISTS with schemaless UNNEST got false, want true")
		}

		// 4817241131: JSON key matching __win_0 does not return synthetic window column value.
		var jsonWin stdsql.NullInt64
		var winRN int64
		if err := db.QueryRow(`SELECT _doc->'__win_0', ROW_NUMBER() OVER () FROM (SELECT 7 AS x) d`).Scan(&jsonWin, &winRN); err != nil {
			t.Fatalf("JSON key __win_0 with window: %v", err)
		}
		if jsonWin.Valid || winRN != 1 {
			t.Fatalf("SELECT _doc->'__win_0', ROW_NUMBER() OVER () got (%+v, %d), want (NULL, 1)", jsonWin, winRN)
		}

		// 4817241136: Window sort-key reservation accounts for full query.Value width (80B).
		if _, err := db.Exec(`CREATE TABLE cr3_win_mem (id INT PRIMARY KEY)`); err != nil {
			t.Fatalf("create cr3_win_mem: %v", err)
		}
		var valParts []string
		for i := 1; i <= 1000; i++ {
			valParts = append(valParts, fmt.Sprintf("(%d)", i))
		}
		if _, err := db.Exec(`INSERT INTO cr3_win_mem (id) VALUES ` + strings.Join(valParts, ",")); err != nil {
			t.Fatalf("insert cr3_win_mem: %v", err)
		}
		memDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(1<<20))
		defer func() { _ = memDB.Close() }()
		ordTerms20 := make([]string, 20)
		for i := range ordTerms20 {
			ordTerms20[i] = "id"
		}
		if _, err := memDB.Query(`SELECT ROW_NUMBER() OVER (ORDER BY ` + strings.Join(ordTerms20, ", ") + `) FROM cr3_win_mem`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("20 window ORDER BY terms over 1000 rows err=%v, want ErrMemoryLimitExceeded", err)
		}

		// Codex 4817302140: Ordinary extended ORDER BY reserves full query.Value width.
		if _, err := memDB.Query(`WITH c AS (SELECT id FROM cr3_win_mem) SELECT id FROM c ORDER BY ` + strings.Join(ordTerms20, ", ")); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("20 ordinary ORDER BY terms over 1000 rows err=%v, want ErrMemoryLimitExceeded", err)
		}

		// Codex 4817302137: Outer document alias in JSON-arrow expressions (t->'id').
		if _, err := db.Query(`SELECT id, (SELECT t->'id') FROM cfr_sl_outer t`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("correlated scalar JSON-arrow t->'id' err=%v, want ErrUnsupportedSQL", err)
		}
		var arrowID int64
		if err := db.QueryRow(`SELECT id FROM cfr_sl_outer t WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS y) u WHERE u.y = t->'id')`).Scan(&arrowID); err != nil {
			t.Fatalf("correlated EXISTS JSON-arrow t->'id': %v", err)
		}
		if arrowID != 1 {
			t.Fatalf("correlated EXISTS JSON-arrow t->'id' got %d, want 1", arrowID)
		}

		// Codex 4817338082: Expand SELECT * against input schema before GROUP BY rewriting.
		starRows, err := db.Query(`SELECT *, COUNT(*) FROM (SELECT 1 AS id) d GROUP BY id`)
		if err != nil {
			t.Fatalf("SELECT *, COUNT(*) GROUP BY: %v", err)
		}
		starCols, err := starRows.Columns()
		if err != nil {
			_ = starRows.Close()
			t.Fatalf("columns: %v", err)
		}
		if len(starCols) != 2 || starCols[0] != "id" || starCols[1] != "count(*)" {
			_ = starRows.Close()
			t.Fatalf("SELECT *, COUNT(*) columns got %v, want [id count(*)]", starCols)
		}
		if !starRows.Next() {
			_ = starRows.Close()
			t.Fatalf("expected 1 row for SELECT *, COUNT(*) GROUP BY")
		}
		var sid, scnt int64
		if err := starRows.Scan(&sid, &scnt); err != nil {
			_ = starRows.Close()
			t.Fatalf("scan: %v", err)
		}
		_ = starRows.Close()
		if sid != 1 || scnt != 1 {
			t.Fatalf("SELECT *, COUNT(*) got (%d, %d), want (1, 1)", sid, scnt)
		}
		var nestedID int64
		if err := db.QueryRow(`SELECT q.id FROM (SELECT * FROM (SELECT 1 AS id) d GROUP BY id) q`).Scan(&nestedID); err != nil {
			t.Fatalf("nested SELECT * GROUP BY: %v", err)
		}
		if nestedID != 1 {
			t.Fatalf("nested SELECT * GROUP BY got %d, want 1", nestedID)
		}

		// Codex 4817371398 + CodeRabbit 4817507993: Grouped JOIN SELECT * preserves right-hand slots and original column labels.
		jRows, err := db.Query(`WITH l AS (SELECT 1 AS id, 10 AS x), r AS (SELECT 1 AS id, 20 AS x) SELECT *, COUNT(*) FROM l JOIN r ON l.id = r.id GROUP BY l.id, l.x, r.id, r.x`)
		if err != nil {
			t.Fatalf("grouped JOIN SELECT *: %v", err)
		}
		jCols, err := jRows.Columns()
		if err != nil {
			_ = jRows.Close()
			t.Fatalf("grouped JOIN SELECT * columns: %v", err)
		}
		if len(jCols) != 5 || jCols[0] != "id" || jCols[1] != "x" || jCols[2] != "id" || jCols[3] != "x" || jCols[4] != "count(*)" {
			_ = jRows.Close()
			t.Fatalf("grouped JOIN SELECT * columns got %v, want [id x id x count(*)]", jCols)
		}
		if !jRows.Next() {
			_ = jRows.Close()
			t.Fatalf("expected 1 row for grouped JOIN SELECT *")
		}
		var lID, lX, rID, rX, jCnt int64
		if err := jRows.Scan(&lID, &lX, &rID, &rX, &jCnt); err != nil {
			_ = jRows.Close()
			t.Fatalf("scan grouped JOIN SELECT *: %v", err)
		}
		_ = jRows.Close()
		if lID != 1 || lX != 10 || rID != 1 || rX != 20 || jCnt != 1 {
			t.Fatalf("grouped JOIN SELECT * got (%d,%d,%d,%d,%d), want (1,10,1,20,1)", lID, lX, rID, rX, jCnt)
		}

		// Codex 4817422610 + CodeRabbit 4817507969: Window cloned row backing storage reserves full query.Value width (80B).
		memDB2M := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(2<<20))
		defer func() { _ = memDB2M.Close() }()
		winExprs30 := make([]string, 30)
		for i := range winExprs30 {
			winExprs30[i] = fmt.Sprintf("ROW_NUMBER() OVER () AS w%d", i)
		}
		if _, err := memDB2M.Query(`SELECT ` + strings.Join(winExprs30, ", ") + ` FROM cr3_win_mem`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("30 windows over 1000 rows under 2MiB err=%v, want ErrMemoryLimitExceeded", err)
		}

		// Codex 4817543894: Wide CTE projections reserve full query.Value width (80B).
		proj30 := make([]string, 30)
		for i := range proj30 {
			proj30[i] = fmt.Sprintf("id AS c%d", i)
		}
		if _, err := memDB.Query(`WITH c AS (SELECT id FROM cr3_win_mem) SELECT ` + strings.Join(proj30, ", ") + ` FROM c`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("30-column CTE projection over 1000 rows under 1MiB err=%v, want ErrMemoryLimitExceeded", err)
		}

		// CodeRabbit 4817507996: Outer alias does not hide local JSON column t.
		var nullJSON stdsql.NullString
		if err := db.QueryRow(`SELECT (SELECT t->'x' FROM (SELECT NULL AS t) i) FROM (SELECT 7 AS id) t`).Scan(&nullJSON); err != nil {
			t.Fatalf("local JSON column t shadowed by outer alias: %v", err)
		}
		if nullJSON.Valid {
			t.Fatalf("expected NULL for local NULL->'x', got %q", nullJSON.String)
		}

		// Codex 4817422608: Concurrent transactional INSERT + COMMIT is serialized with ALTER TABLE ADD COLUMN.
		txOpts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
		txOpts.MemtableMode = "cow_btree"
		txOpts.FlushThreshold = 1 << 30
		txOpts.BackgroundCheckpointInterval = -1
		txOpts.BackgroundCheckpointIdleDuration = -1
		txOwner, err := treedb.Open(txOpts)
		if err != nil {
			t.Fatalf("treedb.Open(cow_btree): %v", err)
		}
		defer func() { _ = txOwner.Close() }()
		txBackend, err := txOwner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		txMgr := collections.NewCollectionManager(txBackend)
		defer func() { _ = txMgr.Close() }()
		txDB := tdbsql.OpenDB(txMgr)
		defer func() { _ = txDB.Close() }()
		if _, err := txDB.Exec(`CREATE TABLE cfr_tx_alter (id INT PRIMARY KEY, v INT)`); err != nil {
			t.Fatalf("create cfr_tx_alter: %v", err)
		}
		if _, err := txDB.Exec(`INSERT INTO cfr_tx_alter (id, v) VALUES (1, 10)`); err != nil {
			t.Fatalf("seed cfr_tx_alter: %v", err)
		}
		tx, err := txDB.Begin()
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if _, err := tx.Exec(`INSERT INTO cfr_tx_alter (id, v) VALUES (2, 20)`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("tx insert: %v", err)
		}
		alterStarted := make(chan struct{})
		alterDone := make(chan error, 1)
		go func() {
			close(alterStarted)
			_, err := txDB.Exec(`ALTER TABLE cfr_tx_alter ADD COLUMN extra TEXT`)
			alterDone <- err
		}()
		<-alterStarted
		// Give ALTER a moment to block on the table write lock held by tx.
		select {
		case err := <-alterDone:
			_ = tx.Rollback()
			t.Fatalf("ALTER TABLE completed before active writing transaction committed (err=%v)", err)
		case <-time.After(30 * time.Millisecond):
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("tx commit: %v", err)
		}
		if err := <-alterDone; err != nil {
			t.Fatalf("ALTER TABLE after tx commit: %v", err)
		}
		var cnt int64
		if err := txDB.QueryRow(`SELECT COUNT(*) FROM cfr_tx_alter`).Scan(&cnt); err != nil {
			t.Fatalf("count cfr_tx_alter: %v", err)
		}
		if cnt != 2 {
			t.Fatalf("cfr_tx_alter count after concurrent tx commit + ALTER got %d, want 2", cnt)
		}

		// Codex 4817474642: Deterministic column ordering for schemaless extended queries.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cfr_det_raw"}); err != nil {
			t.Fatalf("create cfr_det_raw: %v", err)
		}
		detCol, err := mgr.OpenCollection("cfr_det_raw")
		if err != nil {
			t.Fatalf("open cfr_det_raw: %v", err)
		}
		if _, err := detCol.Insert([]byte("d1"), []byte(`{"x":1,"y":10}`)); err != nil {
			t.Fatalf("insert cfr_det_raw: %v", err)
		}
		for iter := 0; iter < 20; iter++ {
			var gx, gy int64
			if err := db.QueryRow(`WITH c(id, x, y, n) AS (SELECT *, ROW_NUMBER() OVER () FROM cfr_det_raw) SELECT x, y FROM c`).Scan(&gx, &gy); err != nil {
				t.Fatalf("iter %d deterministic schemaless CTE: %v", iter, err)
			}
			if gx != 1 || gy != 10 {
				t.Fatalf("iter %d deterministic schemaless CTE got (%d, %d), want (1, 10)", iter, gx, gy)
			}
		}

		// Codex 4817474646: Dotted/empty JSON-arrow keys rejected consistently in extended executor.
		if _, err := db.Query(`SELECT obj->'a.b', ROW_NUMBER() OVER () FROM cfr_json`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("dotted JSON-arrow key in extended query err=%v, want ErrUnsupportedSQL", err)
		}
		if _, err := db.Query(`SELECT obj->'', ROW_NUMBER() OVER () FROM cfr_json`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("empty JSON-arrow key in extended query err=%v, want ErrUnsupportedSQL", err)
		}

		// Codex 4817599719: ALTER TABLE ADD COLUMN on RLS-enabled table requires AllowBypass and preserves all tenants' rows.
		if _, err := db.Exec(`CREATE TABLE cfr_rls_alt (id INT PRIMARY KEY, tenant_id TEXT)`); err != nil {
			t.Fatalf("create cfr_rls_alt: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cfr_rls_alt (id, tenant_id) VALUES (1, 't-a'), (2, 't-b')`); err != nil {
			t.Fatalf("insert cfr_rls_alt: %v", err)
		}
		rlsCol, err := mgr.OpenCollection("cfr_rls_alt")
		if err != nil {
			t.Fatalf("open cfr_rls_alt: %v", err)
		}
		rlsCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
		if _, err := db.ExecContext(context.Background(), `ALTER TABLE cfr_rls_alt ADD COLUMN note TEXT`); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
			t.Fatalf("ALTER RLS table without principal err=%v, want ErrRLSMissingPrincipal", err)
		}
		tenantCtx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t-a", SubjectID: "u1"})
		if _, err := db.ExecContext(tenantCtx, `ALTER TABLE cfr_rls_alt ADD COLUMN note TEXT`); !errors.Is(err, collections.ErrRLSDenied) {
			t.Fatalf("ALTER RLS table with non-bypass principal err=%v, want ErrRLSDenied", err)
		}
		adminCtx := collections.WithPrincipal(context.Background(), collections.Principal{SubjectID: "admin", AllowBypass: true})
		if _, err := db.ExecContext(adminCtx, `ALTER TABLE cfr_rls_alt ADD COLUMN note TEXT`); err != nil {
			t.Fatalf("ALTER RLS table with AllowBypass principal: %v", err)
		}
		var allCnt int64
		if err := db.QueryRowContext(adminCtx, `SELECT COUNT(*) FROM cfr_rls_alt`).Scan(&allCnt); err != nil {
			t.Fatalf("count cfr_rls_alt as admin: %v", err)
		}
		if allCnt != 2 {
			t.Fatalf("cfr_rls_alt admin count after ALTER got %d, want 2", allCnt)
		}
		var tenantACnt int64
		if err := db.QueryRowContext(tenantCtx, `SELECT COUNT(*) FROM cfr_rls_alt`).Scan(&tenantACnt); err != nil {
			t.Fatalf("count cfr_rls_alt as tenant-a: %v", err)
		}
		if tenantACnt != 1 {
			t.Fatalf("cfr_rls_alt tenant-a count after ALTER got %d, want 1", tenantACnt)
		}

		// Codex 4817640227: TRUNCATE TABLE on RLS-enabled table requires AllowBypass and succeeds for admin.
		if _, err := db.ExecContext(context.Background(), `TRUNCATE TABLE cfr_rls_alt`); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
			t.Fatalf("TRUNCATE RLS table without principal err=%v, want ErrRLSMissingPrincipal", err)
		}
		if _, err := db.ExecContext(tenantCtx, `TRUNCATE TABLE cfr_rls_alt`); !errors.Is(err, collections.ErrRLSDenied) {
			t.Fatalf("TRUNCATE RLS table with non-bypass principal err=%v, want ErrRLSDenied", err)
		}
		if _, err := db.ExecContext(adminCtx, `TRUNCATE TABLE cfr_rls_alt`); err != nil {
			t.Fatalf("TRUNCATE RLS table with AllowBypass principal: %v", err)
		}
		var afterTruncCnt int64
		if err := db.QueryRowContext(adminCtx, `SELECT COUNT(*) FROM cfr_rls_alt`).Scan(&afterTruncCnt); err != nil {
			t.Fatalf("count cfr_rls_alt after TRUNCATE: %v", err)
		}
		if afterTruncCnt != 0 {
			t.Fatalf("cfr_rls_alt count after TRUNCATE got %d, want 0", afterTruncCnt)
		}

		// Codex 4817640218: DISTINCT aggregate sets are charged against MaxMemoryBytes.
		distExprs := make([]string, 30)
		for i := range distExprs {
			distExprs[i] = fmt.Sprintf("COUNT(DISTINCT id + %d)", i)
		}
		if _, err := memDB.Query(`WITH c AS (SELECT id FROM cr3_win_mem) SELECT ` + strings.Join(distExprs, ", ") + ` FROM c`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("30 COUNT(DISTINCT) over 1000 rows under 1MiB err=%v, want ErrMemoryLimitExceeded", err)
		}

		// Codex 4817743900: Bare SELECT alias takes precedence over grouping key in grouped ORDER BY.
		aliasOrdRows, err := db.Query(`SELECT -id AS id, COUNT(*) FROM (SELECT id FROM cfr_sl_outer) d GROUP BY id ORDER BY id`)
		if err != nil {
			t.Fatalf("grouped ORDER BY SELECT alias: %v", err)
		}
		var negIDs []int64
		for aliasOrdRows.Next() {
			var nid, cnt int64
			if err := aliasOrdRows.Scan(&nid, &cnt); err != nil {
				_ = aliasOrdRows.Close()
				t.Fatalf("scan grouped ORDER BY alias: %v", err)
			}
			negIDs = append(negIDs, nid)
		}
		_ = aliasOrdRows.Close()
		if len(negIDs) != 2 || negIDs[0] != -2 || negIDs[1] != -1 {
			t.Fatalf("grouped ORDER BY SELECT alias got %v, want [-2 -1]", negIDs)
		}

		// Codex 4817743902: Per-group aggregate accumulator state is charged against MaxMemoryBytes.
		memDB6M := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(6<<20))
		defer func() { _ = memDB6M.Close() }()
		sumExprs := make([]string, 30)
		for i := range sumExprs {
			sumExprs[i] = fmt.Sprintf("SUM(id + %d)", i)
		}
		if _, err := memDB6M.Query(`WITH c AS (SELECT id FROM cr3_win_mem) SELECT id, ` + strings.Join(sumExprs, ", ") + ` FROM c GROUP BY id`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("30 SUM aggregates over 1000 groups under 6MiB err=%v, want ErrMemoryLimitExceeded", err)
		}

		// Codex 4817810397: Synthetic __grp_0 / __win_0 ORDER BY references are not captured by SELECT aliases.
		synRows, err := db.Query(`WITH d AS (SELECT id FROM cfr_sl_outer) SELECT -id AS __grp_0, COUNT(*) FROM d GROUP BY id ORDER BY id`)
		if err != nil {
			t.Fatalf("synthetic __grp_0 alias ORDER BY: %v", err)
		}
		var synVals []int64
		for synRows.Next() {
			var v, cnt int64
			if err := synRows.Scan(&v, &cnt); err != nil {
				_ = synRows.Close()
				t.Fatalf("scan synthetic __grp_0: %v", err)
			}
			synVals = append(synVals, v)
		}
		_ = synRows.Close()
		if len(synVals) != 2 || synVals[0] != -1 || synVals[1] != -2 {
			t.Fatalf("synthetic __grp_0 alias ORDER BY got %v, want [-1 -2]", synVals)
		}

		// Codex 4817871015: Hash-join build storage is charged against MaxMemoryBytes.
		memDB170K := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(170_000))
		defer func() { _ = memDB170K.Close() }()
		if _, err := memDB170K.Query(`WITH l AS (SELECT 1 AS id WHERE 1 = 0), r AS (SELECT id FROM cr3_win_mem) SELECT r.id FROM l INNER JOIN r ON l.id = r.id`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("hash join build over 1000 rows under 170KB err=%v, want ErrMemoryLimitExceeded", err)
		}

		// Codex 4817933343: JSON_EXTRACT(t, '$.id') preserves document-root semantics in extended queries.
		jeRows, err := db.Query(`SELECT JSON_EXTRACT(t, '$.id'), ROW_NUMBER() OVER (ORDER BY id) FROM cfr_sl_outer t ORDER BY id`)
		if err != nil {
			t.Fatalf("JSON_EXTRACT(t, '$.id') with window: %v", err)
		}
		var jeIDs []int64
		for jeRows.Next() {
			var jid, rn int64
			if err := jeRows.Scan(&jid, &rn); err != nil {
				_ = jeRows.Close()
				t.Fatalf("scan JSON_EXTRACT(t, '$.id'): %v", err)
			}
			jeIDs = append(jeIDs, jid)
		}
		_ = jeRows.Close()
		if len(jeIDs) != 2 || jeIDs[0] != 1 || jeIDs[1] != 2 {
			t.Fatalf("JSON_EXTRACT(t, '$.id') with window got %v, want [1 2]", jeIDs)
		}

		// Codex 4817983565: Outer document alias in JSON_EXTRACT(t, '$.id') correlation.
		if _, err := db.Query(`SELECT id, (SELECT JSON_EXTRACT(t, '$.id')) FROM cfr_sl_outer t`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("correlated scalar JSON_EXTRACT(t, '$.id') err=%v, want ErrUnsupportedSQL", err)
		}
		var jeExID int64
		if err := db.QueryRow(`SELECT id FROM cfr_sl_outer t WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS y) u WHERE u.y = JSON_EXTRACT(t, '$.id'))`).Scan(&jeExID); err != nil {
			t.Fatalf("correlated EXISTS JSON_EXTRACT(t, '$.id'): %v", err)
		}
		if jeExID != 1 {
			t.Fatalf("correlated EXISTS JSON_EXTRACT(t, '$.id') got %d, want 1", jeExID)
		}

		// Codex 4818040623: Creating and altering a table named __treedb_sql_tx_ddl_barrier__ does not self-deadlock.
		ctxTO, cancelTO := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelTO()
		if _, err := db.ExecContext(ctxTO, `CREATE TABLE __treedb_sql_tx_ddl_barrier__ (id INT PRIMARY KEY)`); err != nil {
			t.Fatalf("create barrier-named table: %v", err)
		}
		if _, err := db.ExecContext(ctxTO, `ALTER TABLE __treedb_sql_tx_ddl_barrier__ ADD COLUMN note TEXT`); err != nil {
			t.Fatalf("alter barrier-named table: %v", err)
		}

		// Codex 4818040619: ENGINE = column SELECT * materializes declared columns consistently with schema inference.
		if _, err := db.Exec(`CREATE TABLE cfr_col_star (k INT) ENGINE = column`); err != nil {
			t.Fatalf("create cfr_col_star: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cfr_col_star (_id, k) VALUES ('c1', 1), ('c2', 2)`); err != nil {
			t.Fatalf("insert cfr_col_star: %v", err)
		}
		colStarRows, err := db.Query(`SELECT id FROM cfr_sl_outer WHERE EXISTS (SELECT 1 FROM (SELECT * FROM cfr_col_star) d WHERE d.k = id) ORDER BY id`)
		if err != nil {
			t.Fatalf("ENGINE=column derived SELECT * correlated EXISTS: %v", err)
		}
		var colStarIDs []int64
		for colStarRows.Next() {
			var cid int64
			if err := colStarRows.Scan(&cid); err != nil {
				_ = colStarRows.Close()
				t.Fatalf("scan cfr_col_star: %v", err)
			}
			colStarIDs = append(colStarIDs, cid)
		}
		_ = colStarRows.Close()
		if len(colStarIDs) != 2 || colStarIDs[0] != 1 || colStarIDs[1] != 2 {
			t.Fatalf("ENGINE=column derived SELECT * correlated EXISTS got %v, want [1 2]", colStarIDs)
		}

		// Codex 4818097746: Numeric truthiness in WHERE/HAVING matches native EvalBool.
		truthRows, err := db.Query(`SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM cfr_sl_outer WHERE id ORDER BY id`)
		if err != nil {
			t.Fatalf("numeric truthiness WHERE id with window: %v", err)
		}
		var truthIDs []int64
		for truthRows.Next() {
			var tid, rn int64
			if err := truthRows.Scan(&tid, &rn); err != nil {
				_ = truthRows.Close()
				t.Fatalf("scan numeric truthiness: %v", err)
			}
			truthIDs = append(truthIDs, tid)
		}
		_ = truthRows.Close()
		if len(truthIDs) != 2 || truthIDs[0] != 1 || truthIDs[1] != 2 {
			t.Fatalf("numeric truthiness WHERE id with window got %v, want [1 2]", truthIDs)
		}

		// Codex 4818140391: IN-subquery lookup storage is charged against MaxMemoryBytes.
		inExprs := make([]string, 8)
		for i := range inExprs {
			inExprs[i] = fmt.Sprintf("id IN (SELECT id FROM c) AS m%d", i)
		}
		if _, err := memDB.Query(`WITH c AS (SELECT id FROM cr3_win_mem) SELECT ` + strings.Join(inExprs, ", ") + ` FROM c WHERE 1 = 0`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("8 repeated IN subqueries over 1000 rows under 1MiB err=%v, want ErrMemoryLimitExceeded", err)
		}

		// Codex 4818236454: Exported CompileSelect rejects extended ASTs fail-closed.
		extParsed, err := tdbsql.Parse(`WITH cfr_sl_outer AS (SELECT 999 AS id) SELECT id FROM cfr_sl_outer`)
		if err != nil {
			t.Fatalf("parse extended CTE: %v", err)
		}
		outerCol, err := mgr.OpenCollection("cfr_sl_outer")
		if err != nil {
			t.Fatalf("open cfr_sl_outer: %v", err)
		}
		if _, err := tdbsql.CompileSelect(outerCol, mgr, extParsed.(*tdbsql.SelectStmt), nil, query.QueryOptions{}); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("CompileSelect on extended CTE err=%v, want ErrUnsupportedSQL", err)
		}

		// Codex 4818277791: Unqualified JOIN ON operands resolve against both source schemas regardless of order.
		var jx, jy int64
		if err := db.QueryRow(`WITH l AS (SELECT 1 AS x), r AS (SELECT 1 AS y) SELECT x, y FROM l JOIN r ON y = x`).Scan(&jx, &jy); err != nil {
			t.Fatalf("unqualified reversed JOIN ON y = x: %v", err)
		}
		if jx != 1 || jy != 1 {
			t.Fatalf("unqualified reversed JOIN ON y = x got (%d, %d), want (1, 1)", jx, jy)
		}
	})
}
