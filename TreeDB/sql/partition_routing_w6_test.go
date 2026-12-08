package sql_test

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w6PartRouteOpenDB(t *testing.T) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNativeSQLTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return mgr, db, func() {
		_ = db.Close()
		cleanup()
	}
}

func w6PartRouteExec(t *testing.T, db *stdsql.DB, q string, args ...any) int64 {
	t.Helper()
	res, err := db.Exec(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	n, _ := res.RowsAffected()
	return n
}

func w6PartRouteCount(t *testing.T, db *stdsql.DB, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func w6PartRouteWantSQLState(t *testing.T, err error, wantCode, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error (SQLSTATE %s, %q), got nil", wantCode, wantSubstr)
	}
	var sse *tdbsql.SQLStateError
	if wantCode != "" {
		if !errors.As(err, &sse) {
			t.Fatalf("expected SQLStateError %s, got %T: %v", wantCode, err, err)
		}
		if sse.SQLState() != wantCode {
			t.Fatalf("SQLSTATE = %q, want %q (err=%v)", sse.SQLState(), wantCode, err)
		}
	}
	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("error %q does not contain %q", err.Error(), wantSubstr)
	}
}

func TestW6PartRouteRangeInsertSelectUpdateDelete(t *testing.T) {
	_, db, cleanup := w6PartRouteOpenDB(t)
	defer cleanup()

	w6PartRouteExec(t, db, `CREATE TABLE sales (id BIGINT PRIMARY KEY, region TEXT, amount BIGINT) PARTITION BY RANGE (id)`)
	w6PartRouteExec(t, db, `CREATE TABLE sales_p0 PARTITION OF sales FOR VALUES FROM (0) TO (100)`)
	w6PartRouteExec(t, db, `CREATE TABLE sales_p1 PARTITION OF sales FOR VALUES FROM (100) TO (200)`)
	w6PartRouteExec(t, db, `CREATE TABLE sales_p2 PARTITION OF sales FOR VALUES FROM (200) TO (300)`)

	// Multi-row INSERT routes each row to its matching child partition.
	n := w6PartRouteExec(t, db, `INSERT INTO sales (id, region, amount) VALUES (0, 'us', 10), (99, 'us', 20), (100, 'eu', 30), (199, 'eu', 40), (200, 'ap', 50), (299, 'ap', 60)`)
	if n != 6 {
		t.Fatalf("INSERT rows affected = %d, want 6", n)
	}

	// Verify exact child distribution.
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sales_p0`); got != 2 {
		t.Fatalf("sales_p0 count = %d, want 2", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sales_p1`); got != 2 {
		t.Fatalf("sales_p1 count = %d, want 2", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sales_p2`); got != 2 {
		t.Fatalf("sales_p2 count = %d, want 2", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sales`); got != 6 {
		t.Fatalf("sales total count = %d, want 6", got)
	}

	// Out-of-bounds INSERT fails with SQLSTATE 23514 and exact PG message; multi-row is atomic.
	_, err := db.Exec(`INSERT INTO sales (id, region, amount) VALUES (50, 'us', 5), (300, 'ap', 70)`)
	w6PartRouteWantSQLState(t, err, "23514", `no partition of relation "sales" found for row`)
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sales_p0`); got != 2 {
		t.Fatalf("failed multi-row INSERT leaked row into sales_p0: count = %d, want 2", got)
	}
	_, err = db.Exec(`INSERT INTO sales (id, region, amount) VALUES (-1, 'us', 1)`)
	w6PartRouteWantSQLState(t, err, "23514", `no partition of relation "sales" found for row`)

	// SELECT with WHERE, ORDER BY, pruning, aggregation, and JOIN.
	var sumAmt int64
	if err := db.QueryRow(`SELECT SUM(amount) FROM sales WHERE id >= 100 AND id < 250`).Scan(&sumAmt); err != nil {
		t.Fatalf("SELECT SUM: %v", err)
	}
	if sumAmt != 120 { // 30 + 40 + 50
		t.Fatalf("SUM(amount) = %d, want 120", sumAmt)
	}
	var gotRegion string
	if err := db.QueryRow(`SELECT region FROM sales WHERE id = 199`).Scan(&gotRegion); err != nil {
		t.Fatalf("SELECT point: %v", err)
	}
	if gotRegion != "eu" {
		t.Fatalf("region = %q, want eu", gotRegion)
	}

	// INSERT INTO dst SELECT ... FROM parent.
	w6PartRouteExec(t, db, `CREATE TABLE sales_copy (id BIGINT, amount BIGINT)`)
	if copied := w6PartRouteExec(t, db, `INSERT INTO sales_copy (id, amount) SELECT id, amount FROM sales WHERE id BETWEEN 99 AND 200`); copied != 4 {
		t.Fatalf("INSERT SELECT copied = %d, want 4", copied)
	}

	// UPDATE non-partition key across multiple partitions.
	if upd := w6PartRouteExec(t, db, `UPDATE sales SET amount = amount + 100 WHERE id >= 99 AND id <= 200`); upd != 4 {
		t.Fatalf("UPDATE affected = %d, want 4", upd)
	}
	var newAmt int64
	if err := db.QueryRow(`SELECT amount FROM sales_p1 WHERE id = 100`).Scan(&newAmt); err != nil {
		t.Fatalf("check updated child row: %v", err)
	}
	if newAmt != 130 {
		t.Fatalf("sales_p1 amount = %d, want 130", newAmt)
	}

	// UPDATE partition key within the SAME partition succeeds.
	if upd := w6PartRouteExec(t, db, `UPDATE sales SET id = 15 WHERE id = 0`); upd != 1 {
		t.Fatalf("same-partition key UPDATE affected = %d, want 1", upd)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sales_p0 WHERE id = 15`); got != 1 {
		t.Fatalf("expected updated id=15 in sales_p0, got %d", got)
	}

	// UPDATE that would move a row across partitions fails closed with ErrUnsupportedSQL.
	_, err = db.Exec(`UPDATE sales SET id = 250 WHERE id = 15`)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("cross-partition UPDATE err = %v, want ErrUnsupportedSQL", err)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sales_p0 WHERE id = 15`); got != 1 {
		t.Fatalf("cross-partition UPDATE mutated source row")
	}

	// UPDATE that moves a row outside all partition bounds fails with 23514.
	_, err = db.Exec(`UPDATE sales SET id = 999 WHERE id = 15`)
	w6PartRouteWantSQLState(t, err, "23514", `no partition of relation "sales" found for row`)

	// DELETE across partitions + RETURNING.
	rows, err := db.Query(`DELETE FROM sales WHERE id >= 199 RETURNING id`)
	if err != nil {
		t.Fatalf("DELETE RETURNING: %v", err)
	}
	var deletedIDs []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan deleted id: %v", err)
		}
		deletedIDs = append(deletedIDs, id)
	}
	_ = rows.Close()
	if len(deletedIDs) != 3 { // 199, 200, 299
		t.Fatalf("DELETE RETURNING count = %d (%v), want 3", len(deletedIDs), deletedIDs)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sales`); got != 3 {
		t.Fatalf("remaining sales count = %d, want 3", got)
	}
}

func TestW6PartRouteListAndDefault(t *testing.T) {
	_, db, cleanup := w6PartRouteOpenDB(t)
	defer cleanup()

	w6PartRouteExec(t, db, `CREATE TABLE events (id BIGINT, region TEXT, payload TEXT) PARTITION BY LIST (region)`)
	w6PartRouteExec(t, db, `CREATE TABLE events_na PARTITION OF events FOR VALUES IN ('us', 'ca')`)
	w6PartRouteExec(t, db, `CREATE TABLE events_eu PARTITION OF events FOR VALUES IN ('eu', 'uk')`)
	w6PartRouteExec(t, db, `CREATE TABLE events_null PARTITION OF events FOR VALUES IN (NULL)`)
	w6PartRouteExec(t, db, `CREATE TABLE events_def PARTITION OF events DEFAULT`)

	w6PartRouteExec(t, db, `INSERT INTO events VALUES (1, 'us', 'a'), (2, 'uk', 'b'), (3, NULL, 'c'), (4, 'jp', 'd')`)

	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM events_na`); got != 1 {
		t.Fatalf("events_na = %d, want 1", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM events_eu`); got != 1 {
		t.Fatalf("events_eu = %d, want 1", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM events_null`); got != 1 {
		t.Fatalf("events_null = %d, want 1", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM events_def`); got != 1 {
		t.Fatalf("events_def = %d, want 1", got)
	}

	// SELECT pruning with =, IN, IS NULL.
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM events WHERE region = 'uk'`); got != 1 {
		t.Fatalf("WHERE region = 'uk': %d, want 1", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM events WHERE region IN ('us', 'jp')`); got != 2 {
		t.Fatalf("WHERE region IN ('us', 'jp'): %d, want 2", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM events WHERE region IS NULL`); got != 1 {
		t.Fatalf("WHERE region IS NULL: %d, want 1", got)
	}

	// UPDATE staying within events_na ('us' -> 'ca') succeeds.
	if upd := w6PartRouteExec(t, db, `UPDATE events SET region = 'ca' WHERE id = 1`); upd != 1 {
		t.Fatalf("same-partition LIST UPDATE = %d, want 1", upd)
	}
	// UPDATE moving from events_na ('ca') to events_eu ('eu') fails closed.
	if _, err := db.Exec(`UPDATE events SET region = 'eu' WHERE id = 1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("cross-partition LIST UPDATE err = %v, want ErrUnsupportedSQL", err)
	}
	// DELETE from DEFAULT partition.
	if del := w6PartRouteExec(t, db, `DELETE FROM events WHERE region = 'jp'`); del != 1 {
		t.Fatalf("DELETE from default = %d, want 1", del)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM events_def`); got != 0 {
		t.Fatalf("events_def after DELETE = %d, want 0", got)
	}
}

func TestW6PartRouteRangeMultiColAndDefaultNull(t *testing.T) {
	_, db, cleanup := w6PartRouteOpenDB(t)
	defer cleanup()

	w6PartRouteExec(t, db, `CREATE TABLE ledger (yr BIGINT, mo BIGINT, val BIGINT) PARTITION BY RANGE (yr, mo)`)
	w6PartRouteExec(t, db, `CREATE TABLE ledger_early PARTITION OF ledger FOR VALUES FROM (MINVALUE, MINVALUE) TO (2025, 1)`)
	w6PartRouteExec(t, db, `CREATE TABLE ledger_2025_h1 PARTITION OF ledger FOR VALUES FROM (2025, 1) TO (2025, 7)`)
	w6PartRouteExec(t, db, `CREATE TABLE ledger_def PARTITION OF ledger DEFAULT`)

	w6PartRouteExec(t, db, `INSERT INTO ledger VALUES (2024, 12, 1), (2025, 1, 2), (2025, 6, 3), (2025, 7, 4), (NULL, 1, 5)`)

	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM ledger_early`); got != 1 {
		t.Fatalf("ledger_early = %d, want 1", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM ledger_2025_h1`); got != 2 {
		t.Fatalf("ledger_2025_h1 = %d, want 2", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM ledger_def`); got != 2 { // (2025,7) and (NULL,1)
		t.Fatalf("ledger_def = %d, want 2", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM ledger WHERE yr = 2025 AND mo = 6`); got != 1 {
		t.Fatalf("exact multi-col SELECT = %d, want 1", got)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM ledger WHERE yr IS NULL`); got != 1 {
		t.Fatalf("NULL key SELECT = %d, want 1", got)
	}
}

func TestW6PartRouteHash(t *testing.T) {
	_, db, cleanup := w6PartRouteOpenDB(t)
	defer cleanup()

	w6PartRouteExec(t, db, `CREATE TABLE items (id BIGINT, label TEXT) PARTITION BY HASH (id)`)
	w6PartRouteExec(t, db, `CREATE TABLE items_h0 PARTITION OF items FOR VALUES WITH (MODULUS 3, REMAINDER 0)`)
	w6PartRouteExec(t, db, `CREATE TABLE items_h1 PARTITION OF items FOR VALUES WITH (MODULUS 3, REMAINDER 1)`)
	w6PartRouteExec(t, db, `CREATE TABLE items_h2 PARTITION OF items FOR VALUES WITH (MODULUS 3, REMAINDER 2)`)

	for i := 1; i <= 30; i++ {
		w6PartRouteExec(t, db, fmt.Sprintf(`INSERT INTO items VALUES (%d, 'item-%d')`, i, i))
	}
	c0 := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM items_h0`)
	c1 := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM items_h1`)
	c2 := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM items_h2`)
	if c0+c1+c2 != 30 {
		t.Fatalf("hash child counts %d+%d+%d != 30", c0, c1, c2)
	}
	if c0 == 0 || c1 == 0 || c2 == 0 {
		t.Fatalf("expected non-empty hash distribution across 3 partitions, got %d/%d/%d", c0, c1, c2)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM items`); got != 30 {
		t.Fatalf("parent COUNT(*) = %d, want 30", got)
	}
	var lbl string
	if err := db.QueryRow(`SELECT label FROM items WHERE id = 17`).Scan(&lbl); err != nil {
		t.Fatalf("hash point SELECT: %v", err)
	}
	if lbl != "item-17" {
		t.Fatalf("label = %q, want item-17", lbl)
	}
	if upd := w6PartRouteExec(t, db, `UPDATE items SET label = 'updated-17' WHERE id = 17`); upd != 1 {
		t.Fatalf("hash UPDATE = %d, want 1", upd)
	}
	if del := w6PartRouteExec(t, db, `DELETE FROM items WHERE id IN (1, 2, 3)`); del != 3 {
		t.Fatalf("hash DELETE = %d, want 3", del)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM items`); got != 27 {
		t.Fatalf("remaining count = %d, want 27", got)
	}
}

func TestW6PartRouteSubPartitioningFailClosed(t *testing.T) {
	_, db, cleanup := w6PartRouteOpenDB(t)
	defer cleanup()

	w6PartRouteExec(t, db, `CREATE TABLE root_p (a BIGINT, b TEXT) PARTITION BY RANGE (a)`)
	w6PartRouteExec(t, db, `CREATE TABLE mid_p PARTITION OF root_p FOR VALUES FROM (0) TO (100) PARTITION BY LIST (b)`)
	w6PartRouteExec(t, db, `CREATE TABLE leaf_p PARTITION OF mid_p FOR VALUES IN ('x')`)

	for _, q := range []string{
		`INSERT INTO root_p VALUES (10, 'x')`,
		`UPDATE root_p SET b = 'x'`,
		`DELETE FROM root_p WHERE a = 10`,
	} {
		if _, err := db.Exec(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("%s: err = %v, want ErrUnsupportedSQL", q, err)
		}
	}
	if _, err := db.Query(`SELECT * FROM root_p`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("SELECT root_p: err = %v, want ErrUnsupportedSQL", err)
	}
}

func TestW6PartRouteTransactionsConstraintsAndEdgeCases(t *testing.T) {
	_, db, cleanup := w6PartRouteOpenDB(t)
	defer cleanup()

	// Empty partitioned parent with 0 children.
	w6PartRouteExec(t, db, `CREATE TABLE empty_p (k BIGINT, v TEXT) PARTITION BY RANGE (k)`)
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM empty_p`); got != 0 {
		t.Fatalf("empty_p count = %d, want 0", got)
	}
	if upd := w6PartRouteExec(t, db, `UPDATE empty_p SET v = 'x'`); upd != 0 {
		t.Fatalf("UPDATE empty_p = %d, want 0", upd)
	}
	if del := w6PartRouteExec(t, db, `DELETE FROM empty_p`); del != 0 {
		t.Fatalf("DELETE empty_p = %d, want 0", del)
	}
	_, err := db.Exec(`INSERT INTO empty_p VALUES (1, 'a')`)
	w6PartRouteWantSQLState(t, err, "23514", `no partition of relation "empty_p" found for row`)

	// Partitioned parent with CHECK constraint + transactions.
	w6PartRouteExec(t, db, `CREATE TABLE acct (id BIGINT PRIMARY KEY, bal BIGINT CHECK (bal >= 0)) PARTITION BY RANGE (id)`)
	w6PartRouteExec(t, db, `CREATE TABLE acct_lo PARTITION OF acct FOR VALUES FROM (0) TO (100)`)
	w6PartRouteExec(t, db, `CREATE TABLE acct_hi PARTITION OF acct FOR VALUES FROM (100) TO (200)`)

	// ON CONFLICT fails closed.
	if _, err := db.Exec(`INSERT INTO acct VALUES (1, 10) ON CONFLICT (id) DO NOTHING`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ON CONFLICT err = %v, want ErrUnsupportedSQL", err)
	}

	// CHECK violation is enforced on routed insert.
	if _, err := db.Exec(`INSERT INTO acct VALUES (1, -5)`); !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("CHECK violation err = %v, want ErrCheckViolation", err)
	}

	// Explicit transaction: INSERT RETURNING + RYOW SELECT + ROLLBACK.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	var retID, retBal int64
	if err := tx.QueryRow(`INSERT INTO acct VALUES (5, 50) RETURNING id, bal`).Scan(&retID, &retBal); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT RETURNING: %v", err)
	}
	if retID != 5 || retBal != 50 {
		_ = tx.Rollback()
		t.Fatalf("RETURNING got (%d,%d), want (5,50)", retID, retBal)
	}
	var txCnt int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM acct`).Scan(&txCnt); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx SELECT: %v", err)
	}
	if txCnt != 1 {
		_ = tx.Rollback()
		t.Fatalf("tx RYOW count = %d, want 1", txCnt)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM acct`); got != 0 {
		t.Fatalf("post-rollback count = %d, want 0", got)
	}

	// Committed transaction.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin 2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO acct VALUES (10, 100), (150, 200)`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 INSERT: %v", err)
	}
	if _, err := tx2.Exec(`UPDATE acct SET bal = bal + 25 WHERE id = 150`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 UPDATE: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := w6PartRouteCount(t, db, `SELECT SUM(bal) FROM acct`); got != 325 {
		t.Fatalf("committed SUM(bal) = %d, want 325", got)
	}
}

func TestW6PartRouteTxSavepointAndPreserveID(t *testing.T) {
	_, db, cleanup := w6PartRouteOpenDB(t)
	defer cleanup()

	// 1. Multi-child routed INSERT in a transaction rolls back earlier child writes
	// when a later child fails (statement-level internal savepoint).
	w6PartRouteExec(t, db, `CREATE TABLE sp_acct (id BIGINT PRIMARY KEY, bal BIGINT CHECK (bal >= 0)) PARTITION BY RANGE (id)`)
	w6PartRouteExec(t, db, `CREATE TABLE sp_acct_lo PARTITION OF sp_acct FOR VALUES FROM (0) TO (100)`)
	w6PartRouteExec(t, db, `CREATE TABLE sp_acct_hi PARTITION OF sp_acct FOR VALUES FROM (100) TO (200)`)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	// First row targets sp_acct_lo (valid); second row targets sp_acct_hi (fails CHECK).
	if _, err := tx.Exec(`INSERT INTO sp_acct VALUES (10, 50), (150, -1)`); !errors.Is(err, tdbsql.ErrCheckViolation) {
		_ = tx.Rollback()
		t.Fatalf("multi-child tx INSERT err = %v, want ErrCheckViolation", err)
	}
	// Earlier child write into sp_acct_lo must have been rolled back by internal savepoint.
	var stagedLo int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM sp_acct_lo`).Scan(&stagedLo); err != nil {
		_ = tx.Rollback()
		t.Fatalf("query sp_acct_lo in tx: %v", err)
	}
	if stagedLo != 0 {
		_ = tx.Rollback()
		t.Fatalf("sp_acct_lo staged count = %d, want 0 after failed multi-child INSERT", stagedLo)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM sp_acct`); got != 0 {
		t.Fatalf("sp_acct count after commit = %d, want 0", got)
	}

	// 2. Partitioned table with no declared PK or _id preserves prepared _id in tx.
	w6PartRouteExec(t, db, `CREATE TABLE logs (k BIGINT, msg TEXT) PARTITION BY RANGE (k)`)
	w6PartRouteExec(t, db, `CREATE TABLE logs_lo PARTITION OF logs FOR VALUES FROM (0) TO (100)`)

	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin 2: %v", err)
	}
	var retExplicitID string
	if err := tx2.QueryRow(`INSERT INTO logs (_id, k, msg) VALUES ('custom-id-1', 10, 'explicit') RETURNING _id`).Scan(&retExplicitID); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx explicit _id INSERT RETURNING: %v", err)
	}
	if retExplicitID != "custom-id-1" {
		_ = tx2.Rollback()
		t.Fatalf("explicit RETURNING _id = %q, want custom-id-1", retExplicitID)
	}
	var retAutoID string
	if err := tx2.QueryRow(`INSERT INTO logs (k, msg) VALUES (20, 'auto') RETURNING _id`).Scan(&retAutoID); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx auto _id INSERT RETURNING: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit 2: %v", err)
	}

	var storedExplicitID, storedAutoID string
	if err := db.QueryRow(`SELECT _id FROM logs_lo WHERE k = 10`).Scan(&storedExplicitID); err != nil {
		t.Fatalf("select explicit _id: %v", err)
	}
	if storedExplicitID != "custom-id-1" {
		t.Fatalf("stored explicit _id = %q, want custom-id-1", storedExplicitID)
	}
	if err := db.QueryRow(`SELECT _id FROM logs_lo WHERE k = 20`).Scan(&storedAutoID); err != nil {
		t.Fatalf("select auto _id: %v", err)
	}
	if storedAutoID != retAutoID {
		t.Fatalf("stored auto _id = %q != RETURNING _id %q", storedAutoID, retAutoID)
	}
}

func TestW6PartRouteReviewRegressions(t *testing.T) {
	_, db, cleanup := w6PartRouteOpenDB(t)
	defer cleanup()

	// 1. Raw JSON scalars preserved when routing INSERT inside a transaction
	// (NOT NULL ensures JSON 'null' is stored as JSON null rather than SQL NULL).
	w6PartRouteExec(t, db, `CREATE TABLE jpart (k BIGINT, doc JSONB NOT NULL) PARTITION BY RANGE (k)`)
	w6PartRouteExec(t, db, `CREATE TABLE jpart_lo PARTITION OF jpart FOR VALUES FROM (0) TO (100)`)
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO jpart VALUES (1, '"hello"'), (2, '"123"'), (3, 'null')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx JSON scalar INSERT: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM jpart_lo`); got != 3 {
		t.Fatalf("jpart_lo count = %d, want 3", got)
	}
	var jv1, childJV1, jv2 any
	if err := db.QueryRow(`SELECT doc FROM jpart WHERE k = 1`).Scan(&jv1); err != nil {
		t.Fatalf("k=1 scan: %v", err)
	}
	if s, ok := jv1.(string); !ok || s != "hello" {
		t.Fatalf("k=1 doc = %T(%v), want string(hello)", jv1, jv1)
	}
	if err := db.QueryRow(`SELECT doc FROM jpart_lo WHERE k = 1`).Scan(&childJV1); err != nil || childJV1 != jv1 {
		t.Fatalf("jpart_lo k=1 doc = %T(%v) (err=%v), want %T(%v)", childJV1, childJV1, err, jv1, jv1)
	}
	if err := db.QueryRow(`SELECT doc FROM jpart WHERE k = 2`).Scan(&jv2); err != nil {
		t.Fatalf("k=2 scan: %v", err)
	}
	if s, ok := jv2.(string); !ok || s != "123" {
		t.Fatalf("k=2 doc = %T(%v), want string(123) (not numeric)", jv2, jv2)
	}

	// 2. Avoid lossy int64 -> float64 coercion in partition pruning.
	w6PartRouteExec(t, db, `CREATE TABLE fpart (x DOUBLE PRECISION, tag TEXT) PARTITION BY RANGE (x)`)
	w6PartRouteExec(t, db, `CREATE TABLE fpart_hi PARTITION OF fpart FOR VALUES FROM (9007199254740992) TO (MAXVALUE)`)
	w6PartRouteExec(t, db, `INSERT INTO fpart VALUES (9007199254740992, 'edge')`)
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM fpart WHERE x < 9007199254740993`); got != 1 {
		t.Fatalf("float64 pruning COUNT = %d, want 1", got)
	}

	// 3. Foreign keys referencing a partitioned parent's PK resolve routed child rows.
	w6PartRouteExec(t, db, `CREATE TABLE fk_parent (id BIGINT PRIMARY KEY, name TEXT) PARTITION BY RANGE (id)`)
	w6PartRouteExec(t, db, `CREATE TABLE fk_parent_lo PARTITION OF fk_parent FOR VALUES FROM (0) TO (100)`)
	w6PartRouteExec(t, db, `CREATE TABLE fk_parent_hi PARTITION OF fk_parent FOR VALUES FROM (100) TO (200)`)
	w6PartRouteExec(t, db, `INSERT INTO fk_parent VALUES (10, 'ten'), (150, 'onefifty')`)
	w6PartRouteExec(t, db, `CREATE TABLE fk_child (cid BIGINT PRIMARY KEY, pid BIGINT REFERENCES fk_parent(id))`)
	w6PartRouteExec(t, db, `INSERT INTO fk_child VALUES (1, 10), (2, 150)`)
	if _, err := db.Exec(`INSERT INTO fk_child VALUES (3, 99)`); !errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		t.Fatalf("missing FK ref err = %v, want ErrForeignKeyViolation", err)
	}

	// 4. Autocommit multi-child INSERT is atomic across children.
	if _, err := db.Exec(`INSERT INTO fk_parent VALUES (20, 'fresh'), (150, 'dup')`); err == nil {
		t.Fatalf("expected duplicate PK error on second child, got nil")
	}
	if got := w6PartRouteCount(t, db, `SELECT COUNT(*) FROM fk_parent_lo WHERE id = 20`); got != 0 {
		t.Fatalf("autocommit multi-child INSERT leaked id=20 into fk_parent_lo: count=%d", got)
	}

	// 5. SELECT ... FOR UPDATE on partitioned parent fails closed.
	txLock, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin lock tx: %v", err)
	}
	if _, err := txLock.Query(`SELECT id FROM fk_parent WHERE id = 10 FOR UPDATE`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		_ = txLock.Rollback()
		t.Fatalf("SELECT FOR UPDATE on partitioned parent err = %v, want ErrUnsupportedSQL", err)
	}
	_ = txLock.Rollback()

	// 6. Self-referencing UPDATE ... FROM and DELETE ... USING fail closed.
	if _, err := db.Exec(`UPDATE fk_parent AS t SET name = s.name FROM fk_parent AS s WHERE t.id = s.id`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("self-referencing UPDATE FROM err = %v, want ErrUnsupportedSQL", err)
	}
	if _, err := db.Exec(`DELETE FROM fk_parent AS t USING fk_parent AS s WHERE t.id = s.id`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("self-referencing DELETE USING err = %v, want ErrUnsupportedSQL", err)
	}

	// 7. RETURNING * column metadata is stable when pruning selects 0 children.
	r, err := db.Query(`DELETE FROM jpart WHERE k = 999 RETURNING *`)
	if err != nil {
		t.Fatalf("pruned DELETE RETURNING *: %v", err)
	}
	cols, err := r.Columns()
	_ = r.Close()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	if len(cols) != 2 || cols[0] != "k" || cols[1] != "doc" {
		t.Fatalf("pruned RETURNING * cols = %v, want [k doc]", cols)
	}
}
