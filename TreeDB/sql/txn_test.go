package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func createTestAccountsTable(t *testing.T, db *stdsql.DB) {
	t.Helper()
	if _, err := db.Exec(`CREATE TABLE accounts WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE accounts: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('a1', 'alice', 100), ('a2', 'bob', 200)`); err != nil {
		t.Fatalf("seed accounts: %v", err)
	}
}

func TestSQLTxn_BeginCommitAndRollback(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	createTestAccountsTable(t, db)

	// 1. Begin -> INSERT + UPDATE -> Commit.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("db.Begin(): %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('a3', 'carol', 300)`); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}
	if _, err := tx.Exec(`UPDATE accounts SET balance = balance - 25 WHERE _id = 'a1'`); err != nil {
		t.Fatalf("tx UPDATE a1: %v", err)
	}
	if _, err := tx.Exec(`UPDATE accounts SET balance = balance + 25 WHERE _id = 'a2'`); err != nil {
		t.Fatalf("tx UPDATE a2: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit(): %v", err)
	}

	var b1, b2, b3 int64
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a1'`).Scan(&b1); err != nil || b1 != 75 {
		t.Fatalf("a1 balance after commit: got (%d, %v), want (75, nil)", b1, err)
	}
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a2'`).Scan(&b2); err != nil || b2 != 225 {
		t.Fatalf("a2 balance after commit: got (%d, %v), want (225, nil)", b2, err)
	}
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a3'`).Scan(&b3); err != nil || b3 != 300 {
		t.Fatalf("a3 balance after commit: got (%d, %v), want (300, nil)", b3, err)
	}

	// 2. Begin -> INSERT + UPDATE + DELETE -> Rollback.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("db.Begin() #2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('a4', 'dave', 400)`); err != nil {
		t.Fatalf("tx2 INSERT: %v", err)
	}
	if _, err := tx2.Exec(`UPDATE accounts SET balance = 9999 WHERE _id = 'a1'`); err != nil {
		t.Fatalf("tx2 UPDATE: %v", err)
	}
	if _, err := tx2.Exec(`DELETE FROM accounts WHERE _id = 'a2'`); err != nil {
		t.Fatalf("tx2 DELETE: %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("tx2.Rollback(): %v", err)
	}

	// Verify state unchanged after rollback.
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a1'`).Scan(&b1); err != nil || b1 != 75 {
		t.Fatalf("a1 balance after rollback: got (%d, %v), want (75, nil)", b1, err)
	}
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a2'`).Scan(&b2); err != nil || b2 != 225 {
		t.Fatalf("a2 balance after rollback: got (%d, %v), want (225, nil)", b2, err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM accounts`).Scan(&cnt); err != nil || cnt != 3 {
		t.Fatalf("account count after rollback: got (%d, %v), want (3, nil)", cnt, err)
	}
}

func TestSQLTxn_RYOW_PointAndScan(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	createTestAccountsTable(t, db)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Stage INSERT, UPDATE, and DELETE.
	if _, err := tx.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('a3', 'carol', 300), ('a4', 'alice', 50)`); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}
	if _, err := tx.Exec(`UPDATE accounts SET balance = balance + 40 WHERE owner = 'alice'`); err != nil {
		t.Fatalf("tx UPDATE WHERE owner='alice': %v", err)
	}
	if _, err := tx.Exec(`DELETE FROM accounts WHERE _id = 'a2'`); err != nil {
		t.Fatalf("tx DELETE a2: %v", err)
	}

	// Point lookup RYOW (_id = ? fast path).
	var b1, b3, b4 int64
	if err := tx.QueryRow(`SELECT balance FROM accounts WHERE _id = ?`, "a1").Scan(&b1); err != nil || b1 != 140 {
		t.Fatalf("RYOW point a1: got (%d, %v), want (140, nil)", b1, err)
	}
	if err := tx.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a3'`).Scan(&b3); err != nil || b3 != 300 {
		t.Fatalf("RYOW point a3: got (%d, %v), want (300, nil)", b3, err)
	}
	if err := tx.QueryRow(`SELECT balance FROM accounts WHERE _id = ?`, "a4").Scan(&b4); err != nil || b4 != 90 {
		t.Fatalf("RYOW point a4: got (%d, %v), want (90, nil)", b4, err)
	}
	var deleted int64
	if err := tx.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a2'`).Scan(&deleted); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("RYOW point deleted a2: expected ErrNoRows, got (%d, %v)", deleted, err)
	}

	// Scan with WHERE + ORDER BY + LIMIT.
	rows, err := tx.Query(`SELECT _id, balance FROM accounts WHERE balance >= 90 ORDER BY balance DESC LIMIT 2`)
	if err != nil {
		t.Fatalf("RYOW scan: %v", err)
	}
	var gotIDs []string
	var gotBals []int64
	for rows.Next() {
		var id string
		var bal int64
		if err := rows.Scan(&id, &bal); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		gotIDs = append(gotIDs, id)
		gotBals = append(gotBals, bal)
	}
	_ = rows.Close()
	if len(gotIDs) != 2 || gotIDs[0] != "a3" || gotBals[0] != 300 || gotIDs[1] != "a1" || gotBals[1] != 140 {
		t.Fatalf("RYOW scan order/limit: got ids=%v bals=%v, want [a3 a1] [300 140]", gotIDs, gotBals)
	}

	// Scan with GROUP BY + aggregates.
	gRows, err := tx.Query(`SELECT owner, COUNT(*) AS cnt, SUM(balance) AS total FROM accounts GROUP BY owner ORDER BY total DESC`)
	if err != nil {
		t.Fatalf("RYOW group by: %v", err)
	}
	type grp struct {
		owner string
		cnt   int64
		total int64
	}
	var grps []grp
	for gRows.Next() {
		var g grp
		if err := gRows.Scan(&g.owner, &g.cnt, &g.total); err != nil {
			t.Fatalf("scan grp: %v", err)
		}
		grps = append(grps, g)
	}
	_ = gRows.Close()
	if len(grps) != 2 || grps[0] != (grp{"carol", 1, 300}) || grps[1] != (grp{"alice", 2, 230}) {
		t.Fatalf("RYOW group by: got %+v, want [{carol 1 300} {alice 2 230}]", grps)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestSQLTxn_SnapshotIsolationTwoConns(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(4)
	createTestAccountsTable(t, db)

	ctx := context.Background()
	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()

	// tx1 stages a write (not yet committed).
	if _, err := tx1.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('a3', 'carol', 300)`); err != nil {
		t.Fatalf("tx1 INSERT: %v", err)
	}

	// Concurrent connection (tx2) must NOT see tx1's uncommitted row.
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	var cnt2 int64
	if err := tx2.QueryRow(`SELECT COUNT(*) FROM accounts`).Scan(&cnt2); err != nil || cnt2 != 2 {
		t.Fatalf("tx2 should see 2 rows before tx1 commits, got (%d, %v)", cnt2, err)
	}

	// tx2 inserts 'a4' and updates 'a2', then commits.
	if _, err := tx2.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('a4', 'dave', 400)`); err != nil {
		t.Fatalf("tx2 INSERT: %v", err)
	}
	if _, err := tx2.Exec(`UPDATE accounts SET balance = 250 WHERE _id = 'a2'`); err != nil {
		t.Fatalf("tx2 UPDATE: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}

	// tx1 MUST still see its original snapshot (a2=200, no a4) + its own staged a3.
	var a2InTx1 int64
	if err := tx1.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a2'`).Scan(&a2InTx1); err != nil || a2InTx1 != 200 {
		t.Fatalf("tx1 snapshot isolation a2: got (%d, %v), want (200, nil)", a2InTx1, err)
	}
	var a4InTx1 int64
	if err := tx1.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a4'`).Scan(&a4InTx1); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("tx1 snapshot isolation a4: expected ErrNoRows, got (%d, %v)", a4InTx1, err)
	}

	// tx1 commits non-conflicting a3; both a3 and a4 must be visible afterward.
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	var totalCnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM accounts`).Scan(&totalCnt); err != nil || totalCnt != 4 {
		t.Fatalf("final count: got (%d, %v), want (4, nil)", totalCnt, err)
	}
}

func TestSQLTxn_WriteWriteConflictAndRecovery(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(4)
	createTestAccountsTable(t, db)

	ctx := context.Background()
	conn1, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn1: %v", err)
	}
	defer func() { _ = conn1.Close() }()
	conn2, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn2: %v", err)
	}
	defer func() { _ = conn2.Close() }()

	tx1, err := conn1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	tx2, err := conn2.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()

	if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = 111 WHERE _id = 'a1'`); err != nil {
		t.Fatalf("tx1 UPDATE: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = 222 WHERE _id = 'a1'`); err != nil {
		t.Fatalf("tx2 UPDATE: %v", err)
	}

	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	if err := tx2.Commit(); !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("tx2 Commit: expected collections.ErrTxnConflict, got %v", err)
	}

	// Verify conn2 is cleanly recovered and not wedged after conflict.
	var bal int64
	if err := conn2.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE _id = 'a1'`).Scan(&bal); err != nil || bal != 111 {
		t.Fatalf("conn2 read after conflict: got (%d, %v), want (111, nil)", bal, err)
	}
	tx3, err := conn2.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("conn2 new BeginTx after conflict: %v", err)
	}
	defer func() { _ = tx3.Rollback() }()
	if _, err := tx3.ExecContext(ctx, `UPDATE accounts SET balance = 333 WHERE _id = 'a1'`); err != nil {
		t.Fatalf("tx3 UPDATE: %v", err)
	}
	if err := tx3.Commit(); err != nil {
		t.Fatalf("tx3 Commit: %v", err)
	}
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a1'`).Scan(&bal); err != nil || bal != 333 {
		t.Fatalf("a1 after recovery commit: got (%d, %v), want (333, nil)", bal, err)
	}
}

func TestSQLTxn_SQLControlStatementsAndMixingGuard(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	createTestAccountsTable(t, db)

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// COMMIT / ROLLBACK with no active txn must error.
	if _, err := conn.ExecContext(ctx, `COMMIT`); err == nil {
		t.Fatalf("expected error for COMMIT with no active txn")
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK`); err == nil {
		t.Fatalf("expected error for ROLLBACK with no active txn")
	}

	// SQL BEGIN with comments/whitespace/semicolon -> INSERT -> COMMIT.
	if _, err := conn.ExecContext(ctx, "/* start */ -- comment\n  begin transaction ; "); err != nil {
		t.Fatalf("SQL BEGIN TRANSACTION: %v", err)
	}
	// Nested BEGIN must fail closed.
	if _, err := conn.ExecContext(ctx, `BEGIN`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("nested BEGIN: expected ErrTransactionsUnsupported, got %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO accounts (_id, owner, balance) VALUES ('s1', 'sql1', 50)`); err != nil {
		t.Fatalf("SQL txn INSERT: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT WORK;`); err != nil {
		t.Fatalf("SQL COMMIT WORK: %v", err)
	}

	var bal int64
	if err := conn.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE _id = 's1'`).Scan(&bal); err != nil || bal != 50 {
		t.Fatalf("s1 after SQL COMMIT: got (%d, %v), want (50, nil)", bal, err)
	}

	// SQL BEGIN -> INSERT -> ROLLBACK.
	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("SQL BEGIN #2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO accounts (_id, owner, balance) VALUES ('s2', 'sql2', 60)`); err != nil {
		t.Fatalf("SQL txn INSERT s2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK TRANSACTION`); err != nil {
		t.Fatalf("SQL ROLLBACK TRANSACTION: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE _id = 's2'`).Scan(&bal); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("s2 after SQL ROLLBACK: expected ErrNoRows, got (%d, %v)", bal, err)
	}

	// Mixing guard: driver-managed tx must reject SQL BEGIN/COMMIT/ROLLBACK.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("conn.BeginTx: %v", err)
	}
	for _, q := range []string{"BEGIN", "COMMIT", "ROLLBACK"} {
		if _, err := tx.ExecContext(ctx, q); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			t.Fatalf("mixing guard %q in driver tx: expected ErrTransactionsUnsupported, got %v", q, err)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("tx.Rollback: %v", err)
	}
}

func TestSQLTxn_ReadOnlySnapshotAndIsolationLevels(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(4)
	createTestAccountsTable(t, db)

	ctx := context.Background()

	// Unsupported isolation level fails closed.
	if _, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadUncommitted}); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("LevelReadUncommitted: expected ErrTransactionsUnsupported, got %v", err)
	}

	// Read-only transaction pins a snapshot and rejects writes & DDL.
	roTx, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true, Isolation: stdsql.LevelSnapshot})
	if err != nil {
		t.Fatalf("BeginTx ReadOnly Snapshot: %v", err)
	}

	// Concurrent writer updates a1 and commits.
	if _, err := db.Exec(`UPDATE accounts SET balance = 777 WHERE _id = 'a1'`); err != nil {
		t.Fatalf("concurrent UPDATE: %v", err)
	}

	// Read-only tx MUST still see a1=100 from its pinned snapshot.
	var bal int64
	if err := roTx.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a1'`).Scan(&bal); err != nil || bal != 100 {
		t.Fatalf("read-only snapshot a1: got (%d, %v), want (100, nil)", bal, err)
	}
	if _, err := roTx.Exec(`UPDATE accounts SET balance = 0 WHERE _id = 'a1'`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("read-only UPDATE: expected ErrTransactionsUnsupported, got %v", err)
	}
	if _, err := roTx.Exec(`CREATE TABLE should_fail`); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("read-only DDL: expected ErrTransactionsUnsupported, got %v", err)
	}
	if err := roTx.Commit(); err != nil {
		t.Fatalf("read-only Commit: %v", err)
	}

	// LevelSerializable is rejected fail-closed because scan phantom/range
	// locking is not implemented; only snapshot isolation is honored.
	if _, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSerializable}); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
		t.Fatalf("BeginTx Serializable: expected ErrTransactionsUnsupported, got %v", err)
	}
}

func TestSQLTxn_ResetSessionAndCloseAbort(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	createTestAccountsTable(t, db)

	ctx := context.Background()

	// Borrow conn, open SQL BEGIN, insert uncommitted row, return conn to pool.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("SQL BEGIN: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO accounts (_id, owner, balance) VALUES ('leak1', 'ghost', 1)`); err != nil {
		t.Fatalf("SQL INSERT: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close (return to pool): %v", err)
	}

	// Next query reuses the pooled connection; ResetSession must have aborted the uncommitted txn.
	var bal int64
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'leak1'`).Scan(&bal); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("leak1 after ResetSession: expected ErrNoRows, got (%d, %v)", bal, err)
	}
	// A fresh BEGIN on the reused connection must succeed (no stale activeTx).
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin after ResetSession: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// Close() on a direct driver connection with uncommitted SQL BEGIN must abort cleanly.
	db.SetMaxIdleConns(0) // force physical Close() on conn.Close()
	conn2, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn #2: %v", err)
	}
	if _, err := conn2.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("SQL BEGIN #2: %v", err)
	}
	if _, err := conn2.ExecContext(ctx, `INSERT INTO accounts (_id, owner, balance) VALUES ('leak2', 'ghost2', 2)`); err != nil {
		t.Fatalf("SQL INSERT #2: %v", err)
	}
	if err := conn2.Close(); err != nil {
		t.Fatalf("conn2.Close: %v", err)
	}
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'leak2'`).Scan(&bal); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("leak2 after physical Close: expected ErrNoRows, got (%d, %v)", bal, err)
	}
}

func TestSQLTxn_FailClosedGuardsAndNonPoisoningErrors(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	createTestAccountsTable(t, db)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 1. Updating _id fails closed with ErrUnsupportedSQL.
	if _, err := tx.Exec(`UPDATE accounts SET _id = 'a99' WHERE _id = 'a1'`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("UPDATE _id in txn: expected ErrUnsupportedSQL, got %v", err)
	}

	// 2. DDL inside transaction fails closed with ErrTransactionsUnsupported.
	for _, ddl := range []string{
		`CREATE TABLE t_in_tx`,
		`DROP TABLE accounts`,
		`CREATE INDEX idx_bal ON accounts (balance)`,
	} {
		if _, err := tx.Exec(ddl); !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
			t.Fatalf("DDL %q in txn: expected ErrTransactionsUnsupported, got %v", ddl, err)
		}
	}

	// 3. Duplicate _id insert fails, but does NOT poison the transaction.
	if _, err := tx.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('a1', 'dup', 999)`); !errors.Is(err, collections.ErrDocumentExists) {
		t.Fatalf("duplicate INSERT in txn: expected ErrDocumentExists, got %v", err)
	}

	// Subsequent valid statement + Commit must still succeed.
	if _, err := tx.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('a5', 'eve', 500)`); err != nil {
		t.Fatalf("valid INSERT after failed statement: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit after non-poisoning errors: %v", err)
	}

	var bal int64
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a5'`).Scan(&bal); err != nil || bal != 500 {
		t.Fatalf("a5 after commit: got (%d, %v), want (500, nil)", bal, err)
	}
}

func TestSQLTxn_ReopenDurability(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "txn-reopen-db")

	db1, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open #1: %v", err)
	}
	createTestAccountsTable(t, db1)

	txCommit, err := db1.Begin()
	if err != nil {
		t.Fatalf("txCommit Begin: %v", err)
	}
	if _, err := txCommit.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('c1', 'committed', 1234)`); err != nil {
		t.Fatalf("txCommit INSERT: %v", err)
	}
	if _, err := txCommit.Exec(`UPDATE accounts SET balance = 555 WHERE _id = 'a1'`); err != nil {
		t.Fatalf("txCommit UPDATE: %v", err)
	}
	if err := txCommit.Commit(); err != nil {
		t.Fatalf("txCommit Commit: %v", err)
	}

	txAbort, err := db1.Begin()
	if err != nil {
		t.Fatalf("txAbort Begin: %v", err)
	}
	if _, err := txAbort.Exec(`INSERT INTO accounts (_id, owner, balance) VALUES ('r1', 'rolledback', 9999)`); err != nil {
		t.Fatalf("txAbort INSERT: %v", err)
	}
	if err := txAbort.Rollback(); err != nil {
		t.Fatalf("txAbort Rollback: %v", err)
	}

	if err := db1.Close(); err != nil {
		t.Fatalf("db1.Close: %v", err)
	}

	// Reopen fresh DB from disk and verify durability.
	db2, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open #2: %v", err)
	}
	defer func() { _ = db2.Close() }()

	var bal int64
	if err := db2.QueryRow(`SELECT balance FROM accounts WHERE _id = 'c1'`).Scan(&bal); err != nil || bal != 1234 {
		t.Fatalf("reopen c1: got (%d, %v), want (1234, nil)", bal, err)
	}
	if err := db2.QueryRow(`SELECT balance FROM accounts WHERE _id = 'a1'`).Scan(&bal); err != nil || bal != 555 {
		t.Fatalf("reopen a1: got (%d, %v), want (555, nil)", bal, err)
	}
	if err := db2.QueryRow(`SELECT balance FROM accounts WHERE _id = 'r1'`).Scan(&bal); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("reopen r1: expected ErrNoRows, got (%d, %v)", bal, err)
	}
}

func TestSQLTxn_Formats(t *testing.T) {
	for _, format := range []collections.DocumentFormat{
		collections.DocumentFormatJSON,
		collections.DocumentFormatBSON,
	} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "docs",
				Options: collections.CollectionOptions{DocumentFormat: format},
			}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", format, err)
			}
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("Begin: %v", err)
			}
			if _, err := tx.Exec(`INSERT INTO docs (_id, name, score) VALUES ('d1', 'alpha', 10), ('d2', 'beta', 20)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}
			if _, err := tx.Exec(`UPDATE docs SET score = score + 5 WHERE _id = 'd1'`); err != nil {
				t.Fatalf("UPDATE: %v", err)
			}
			var score int64
			if err := tx.QueryRow(`SELECT score FROM docs WHERE _id = 'd1'`).Scan(&score); err != nil || score != 15 {
				t.Fatalf("RYOW SELECT d1: got (%d, %v), want (15, nil)", score, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			if err := db.QueryRow(`SELECT score FROM docs WHERE _id = 'd1'`).Scan(&score); err != nil || score != 15 {
				t.Fatalf("post-commit SELECT d1: got (%d, %v), want (15, nil)", score, err)
			}
			var sum int64
			if err := db.QueryRow(`SELECT SUM(score) FROM docs`).Scan(&sum); err != nil || sum != 35 {
				t.Fatalf("post-commit SUM: got (%d, %v), want (35, nil)", sum, err)
			}
			_ = fmt.Sprintf("format=%s ok", format)
		})
	}
}

func TestSQLTxn_MultiRowInsertFailureAtomicRollback(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "items",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (_id, x) VALUES ('old', 1)`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO items (_id, x) VALUES ('new', 2), ('old', 3)`); err == nil {
		t.Fatalf("expected error on duplicate existing key 'old'")
	}
	// Duplicate within the same statement must also stage nothing.
	if _, err := tx.Exec(`INSERT INTO items (_id, x) VALUES ('dup1', 4), ('dup1', 5)`); err == nil {
		t.Fatalf("expected error on duplicate key within same INSERT")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cnt); err != nil {
		t.Fatalf("COUNT: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("expected only original row ('old') to exist, got count=%d", cnt)
	}
}

func TestSQLTxn_ExactSumAfterIntermediateOverflow(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "nums",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO nums (_id, x) VALUES ('1', 9223372036854775807), ('2', 1), ('3', -9223372036854775807)`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var sum int64
	if err := tx.QueryRow(`SELECT SUM(x) FROM nums`).Scan(&sum); err != nil {
		t.Fatalf("SELECT SUM(x): %v", err)
	}
	if sum != 1 {
		t.Fatalf("SELECT SUM(x) = %d, want 1", sum)
	}
}

func TestSQLTxn_CountDistinctMemoryBudgetEnforced(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(1024))
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bigvals",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := 0; i < 8; i++ {
		val := fmt.Sprintf("v%d-%s", i, strings.Repeat("x", 2048))
		if _, err := db.Exec(`INSERT INTO bigvals (_id, s) VALUES (?, ?)`, fmt.Sprintf("k%d", i), val); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var cnt int64
	if err := tx.QueryRow(`SELECT COUNT(DISTINCT s) FROM bigvals`).Scan(&cnt); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("COUNT(DISTINCT s) expected ErrMemoryLimitExceeded, got count=%d err=%v", cnt, err)
	}
	// Group-by on large string keys must also charge retained key bytes against maxMem.
	var grp string
	if err := tx.QueryRow(`SELECT s, COUNT(*) FROM bigvals GROUP BY s`).Scan(&grp, &cnt); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("GROUP BY large string expected ErrMemoryLimitExceeded, got (%q, %d) err=%v", grp, cnt, err)
	}
}

func TestSQLTxn_UnorderedLimitStopsEarly(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxScanDocs(1))
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "docs",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs (_id, x) VALUES ('d1', 1), ('d2', 2)`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var id string
	if err := tx.QueryRow(`SELECT _id FROM docs LIMIT 1`).Scan(&id); err != nil {
		t.Fatalf("SELECT _id LIMIT 1 with MaxScanDocs(1): %v", err)
	}
	if id != "d1" && id != "d2" {
		t.Fatalf("unexpected id %q", id)
	}
}

func TestSQLTxn_PointLookupMemoryBudgetEnforced(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(1024))
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bigpt",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO bigpt (_id, x) VALUES ('a', ?)`, strings.Repeat("z", 8192)); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var x string
	if err := tx.QueryRow(`SELECT x FROM bigpt WHERE _id = 'a'`).Scan(&x); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("point lookup expected ErrMemoryLimitExceeded, got len=%d err=%v", len(x), err)
	}
}

func TestSQLTxn_StructuredFieldsMaterialized(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "nested",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO nested (_id, _doc) VALUES ('n1', '{"obj":{"a":1},"arr":[1,2]}')`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var objStr, arrStr string
	if err := tx.QueryRow(`SELECT obj, arr FROM nested WHERE _id = 'n1'`).Scan(&objStr, &arrStr); err != nil {
		t.Fatalf("SELECT obj, arr: %v", err)
	}
	if objStr == "" || arrStr == "" {
		t.Fatalf("expected non-empty structured fields, got obj=%q arr=%q", objStr, arrStr)
	}
	var cObj, cArr int64
	if err := tx.QueryRow(`SELECT COUNT(obj), COUNT(arr) FROM nested`).Scan(&cObj, &cArr); err != nil {
		t.Fatalf("COUNT(obj), COUNT(arr): %v", err)
	}
	if cObj != 1 || cArr != 1 {
		t.Fatalf("expected COUNT(obj)=1, COUNT(arr)=1, got (%d, %d)", cObj, cArr)
	}
}

func TestSQLTxn_MaxResultBytesEnforcedOnPointAndGroupedPaths(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxResultBytes(1))
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "items",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (_id, x) VALUES ('old', 1)`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var id string
	if err := tx.QueryRow(`SELECT _id FROM items WHERE _id = 'old'`).Scan(&id); !errors.Is(err, query.ErrResultSizeExceeded) {
		t.Fatalf("point lookup expected ErrResultSizeExceeded, got %v", err)
	}
	var cnt int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cnt); !errors.Is(err, query.ErrResultSizeExceeded) {
		t.Fatalf("grouped COUNT(*) expected ErrResultSizeExceeded, got %v", err)
	}
}

func TestSQLTxn_TemplateV1UpdatePreservesNativeBinaryFields(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "tpl_bin",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatTemplateV1,
		},
	}); err != nil {
		t.Fatalf("create template-v1 collection: %v", err)
	}
	col, err := mgr.OpenCollection("tpl_bin")
	if err != nil {
		t.Fatalf("open template-v1 collection: %v", err)
	}
	wantPayload := []byte{0x00, 0x01, 0x02}
	var enc collections.TemplateV1Encoder
	docBytes, err := enc.EncodeDocument(
		[]string{"payload", "tag"},
		[]any{wantPayload, "x"},
	)
	if err != nil {
		t.Fatalf("EncodeDocument: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("a")}, [][]byte{docBytes}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`UPDATE tpl_bin SET tag = 'y' WHERE _id = 'a'`); err != nil {
		t.Fatalf("tx UPDATE: %v", err)
	}
	var gotBefore any
	if err := tx.QueryRow(`SELECT payload FROM tpl_bin WHERE _id = 'a'`).Scan(&gotBefore); err != nil {
		t.Fatalf("tx SELECT before Commit: %v", err)
	}
	gotBytesBefore, ok := gotBefore.([]byte)
	if !ok || !bytes.Equal(gotBytesBefore, wantPayload) {
		t.Fatalf("before Commit payload: got %T (%v), want []byte(%x)", gotBefore, gotBefore, wantPayload)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var gotAfter any
	var gotTag string
	if err := db.QueryRow(`SELECT payload, tag FROM tpl_bin WHERE _id = 'a'`).Scan(&gotAfter, &gotTag); err != nil {
		t.Fatalf("SELECT after Commit: %v", err)
	}
	gotBytesAfter, ok := gotAfter.([]byte)
	if !ok || !bytes.Equal(gotBytesAfter, wantPayload) {
		t.Fatalf("after Commit payload: got %T (%v), want []byte(%x)", gotAfter, gotAfter, wantPayload)
	}
	if gotTag != "y" {
		t.Fatalf("after Commit tag: got %q, want %q", gotTag, "y")
	}
}

func TestSQLTxn_BSONDecimal128PreservesExactInt64(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "bson_dec",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}); err != nil {
		t.Fatalf("create bson collection: %v", err)
	}
	col, err := mgr.OpenCollection("bson_dec")
	if err != nil {
		t.Fatalf("open bson collection: %v", err)
	}
	dec, err := bson.ParseDecimal128("123")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	raw, err := bson.Marshal(bson.D{{Key: "x", Value: dec}})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("r1")}, [][]byte{raw}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var gotX int64
	if err := tx.QueryRow(`SELECT x FROM bson_dec WHERE _id = 'r1'`).Scan(&gotX); err != nil {
		t.Fatalf("tx SELECT x: %v", err)
	}
	if gotX != 123 {
		t.Fatalf("tx SELECT x: got %d, want 123", gotX)
	}
	var gotSum int64
	if err := tx.QueryRow(`SELECT SUM(x) FROM bson_dec`).Scan(&gotSum); err != nil {
		t.Fatalf("tx SELECT SUM(x): %v", err)
	}
	if gotSum != 123 {
		t.Fatalf("tx SELECT SUM(x): got %d, want 123", gotSum)
	}

	frac, err := bson.ParseDecimal128("1.5")
	if err != nil {
		t.Fatalf("ParseDecimal128(1.5): %v", err)
	}
	rawFrac, err := bson.Marshal(bson.D{{Key: "x", Value: frac}})
	if err != nil {
		t.Fatalf("bson.Marshal(1.5): %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("r2")}, [][]byte{rawFrac}); err != nil {
		t.Fatalf("InsertBatch(r2): %v", err)
	}
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx2: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	var gotAny any
	if err := tx2.QueryRow(`SELECT x FROM bson_dec WHERE _id = 'r2'`).Scan(&gotAny); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("tx2 SELECT fractional Decimal128: expected ErrUnsupportedPlan, got %v (val=%v)", err, gotAny)
	}

	rawDT, err := bson.Marshal(bson.D{{Key: "dt", Value: bson.DateTime(1000)}})
	if err != nil {
		t.Fatalf("bson.Marshal(dt): %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("r3")}, [][]byte{rawDT}); err != nil {
		t.Fatalf("InsertBatch(r3): %v", err)
	}
	tx3, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx3: %v", err)
	}
	defer func() { _ = tx3.Rollback() }()
	var gotDT int64
	if err := tx3.QueryRow(`SELECT dt FROM bson_dec WHERE _id = 'r3'`).Scan(&gotDT); err != nil {
		t.Fatalf("tx3 SELECT dt: %v", err)
	}
	if gotDT != 1000 {
		t.Fatalf("tx3 SELECT dt: got %d, want 1000", gotDT)
	}

	oid := bson.NewObjectID()
	rawOID, err := bson.Marshal(bson.D{{Key: "obj", Value: bson.D{{Key: "id", Value: oid}}}})
	if err != nil {
		t.Fatalf("bson.Marshal(oid): %v", err)
	}
	rawHex, err := bson.Marshal(bson.D{{Key: "obj", Value: bson.D{{Key: "id", Value: oid.Hex()}}}})
	if err != nil {
		t.Fatalf("bson.Marshal(hex): %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("r4"), []byte("r5")}, [][]byte{rawOID, rawHex}); err != nil {
		t.Fatalf("InsertBatch(r4,r5): %v", err)
	}
	tx4, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx4: %v", err)
	}
	defer func() { _ = tx4.Rollback() }()
	var distinctOID int64
	if err := tx4.QueryRow(`SELECT COUNT(DISTINCT JSON_EXTRACT(obj, '$.id')) FROM bson_dec`).Scan(&distinctOID); err != nil {
		t.Fatalf("tx4 COUNT(DISTINCT): %v", err)
	}
	if distinctOID != 2 {
		t.Fatalf("tx4 COUNT(DISTINCT ObjectID vs hex string): got %d, want 2", distinctOID)
	}

	rawUndef, err := bson.Marshal(bson.D{{Key: "u", Value: bson.Undefined{}}})
	if err != nil {
		t.Fatalf("bson.Marshal(undefined): %v", err)
	}
	rawRegex, err := bson.Marshal(bson.D{{Key: "re", Value: bson.Regex{Pattern: "abc"}}})
	if err != nil {
		t.Fatalf("bson.Marshal(regex): %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("r6"), []byte("r7")}, [][]byte{rawUndef, rawRegex}); err != nil {
		t.Fatalf("InsertBatch(r6,r7): %v", err)
	}
	tx5, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx5: %v", err)
	}
	defer func() { _ = tx5.Rollback() }()
	var gotUndef any
	if err := tx5.QueryRow(`SELECT u FROM bson_dec WHERE _id = 'r6'`).Scan(&gotUndef); err != nil {
		t.Fatalf("tx5 SELECT undefined: %v", err)
	}
	if gotUndef != nil {
		t.Fatalf("tx5 SELECT undefined: got %T (%v), want nil", gotUndef, gotUndef)
	}
	var gotRe any
	if err := tx5.QueryRow(`SELECT re FROM bson_dec WHERE _id = 'r7'`).Scan(&gotRe); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("tx5 SELECT regex: expected ErrUnsupportedPlan, got %v", err)
	}
}

func TestSQLTxn_PreservesJSONObjectFieldOrder(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "ordered_objs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("ordered_objs")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]byte{[]byte(`{"obj":{"z":1,"a":2}}`), []byte(`{"obj":{"a":2,"z":1}}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	var autoDistinct int64
	if err := db.QueryRow(`SELECT COUNT(DISTINCT obj) FROM ordered_objs`).Scan(&autoDistinct); err != nil {
		t.Fatalf("autocommit COUNT(DISTINCT obj): %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	var txDistinct int64
	if err := tx.QueryRow(`SELECT COUNT(DISTINCT obj) FROM ordered_objs`).Scan(&txDistinct); err != nil {
		t.Fatalf("tx COUNT(DISTINCT obj): %v", err)
	}
	if txDistinct != autoDistinct || txDistinct != 2 {
		t.Fatalf("COUNT(DISTINCT obj): tx=%d, autocommit=%d, want 2", txDistinct, autoDistinct)
	}
}

func TestSQLTxn_EngineRowTemplateV1_CommitRollbackRYOWAndConflict(t *testing.T) {
	dir := t.TempDir()
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE row_tx (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, note TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE ENGINE = row: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_row_tx_bucket ON row_tx (bucket)`); err != nil {
		t.Fatalf("CREATE INDEX on DSN-opened ENGINE = row table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO row_tx (id, bucket, note) VALUES (1, 10, 'seed1'), (2, 20, 'seed2')`); err != nil {
		t.Fatalf("seed INSERT: %v", err)
	}

	// 1. BEGIN -> INSERT + RYOW SELECT + UPDATE + DELETE -> COMMIT.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin #1: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO row_tx (id, bucket, note) VALUES (3, 30, 'staged3')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT: %v", err)
	}
	var gotNote string
	if err := tx.QueryRow(`SELECT note FROM row_tx WHERE id = 3`).Scan(&gotNote); err != nil || gotNote != "staged3" {
		_ = tx.Rollback()
		t.Fatalf("RYOW SELECT id=3: got (%q, %v), want ('staged3', nil)", gotNote, err)
	}
	if _, err := tx.Exec(`UPDATE row_tx SET note = 'updated1', bucket = 11 WHERE id = 1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE: %v", err)
	}
	if _, err := tx.Exec(`DELETE FROM row_tx WHERE id = 2`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx DELETE: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit(): %v", err)
	}

	var b1 int64
	if err := db.QueryRow(`SELECT bucket, note FROM row_tx WHERE id = 1`).Scan(&b1, &gotNote); err != nil || b1 != 11 || gotNote != "updated1" {
		t.Fatalf("id=1 after commit: got (%d, %q, %v), want (11, 'updated1', nil)", b1, gotNote, err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM row_tx`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("COUNT(*) after commit: got (%d, %v), want (2, nil)", cnt, err)
	}

	// 2. BEGIN -> INSERT + UPDATE + DELETE -> ROLLBACK leaves state unchanged.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin #2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO row_tx (id, bucket, note) VALUES (4, 40, 'rolled_back')`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 INSERT: %v", err)
	}
	if _, err := tx2.Exec(`UPDATE row_tx SET note = 'dirty' WHERE id = 1`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 UPDATE: %v", err)
	}
	if _, err := tx2.Exec(`DELETE FROM row_tx WHERE id = 3`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 DELETE: %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("tx2.Rollback(): %v", err)
	}
	if err := db.QueryRow(`SELECT note FROM row_tx WHERE id = 1`).Scan(&gotNote); err != nil || gotNote != "updated1" {
		t.Fatalf("id=1 after rollback: got (%q, %v), want ('updated1', nil)", gotNote, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM row_tx`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("COUNT(*) after rollback: got (%d, %v), want (2, nil)", cnt, err)
	}

	// 3. Concurrent write-write conflict on the same row fails closed with ErrTxnConflict.
	txA, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txA: %v", err)
	}
	txB, err := db.Begin()
	if err != nil {
		_ = txA.Rollback()
		t.Fatalf("Begin txB: %v", err)
	}
	if _, err := txA.Exec(`UPDATE row_tx SET note = 'fromA' WHERE id = 1`); err != nil {
		_ = txA.Rollback()
		_ = txB.Rollback()
		t.Fatalf("txA UPDATE: %v", err)
	}
	if _, err := txB.Exec(`UPDATE row_tx SET note = 'fromB' WHERE id = 1`); err != nil {
		_ = txA.Rollback()
		_ = txB.Rollback()
		t.Fatalf("txB UPDATE: %v", err)
	}
	if err := txA.Commit(); err != nil {
		_ = txB.Rollback()
		t.Fatalf("txA.Commit(): %v", err)
	}
	if err := txB.Commit(); !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("txB.Commit() err = %v, want collections.ErrTxnConflict", err)
	}
	if err := db.QueryRow(`SELECT note FROM row_tx WHERE id = 1`).Scan(&gotNote); err != nil || gotNote != "fromA" {
		t.Fatalf("id=1 after conflict: got (%q, %v), want ('fromA', nil)", gotNote, err)
	}
}
