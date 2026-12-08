package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openConstraintsTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("stdsql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestSQL_CheckConstraints_3VL_Atomicity_Update_OnConflict_Savepoint(t *testing.T) {
	db := openConstraintsTestDB(t)
	ctx := context.Background()

	_, err := db.ExecContext(ctx, `
		CREATE TABLE products (
			id BIGINT PRIMARY KEY,
			price BIGINT CHECK (price > 0),
			discount BIGINT NULL,
			CONSTRAINT chk_discount CHECK (discount >= 0 AND discount <= price)
		)
	`)
	if err != nil {
		t.Fatalf("CREATE TABLE products: %v", err)
	}

	// Valid row with NULL discount -> SQL 3VL: NULL satisfies CHECK!
	if _, err := db.ExecContext(ctx, `INSERT INTO products (id, price, discount) VALUES (1, 100, NULL)`); err != nil {
		t.Fatalf("INSERT with NULL discount should pass 3VL CHECK: %v", err)
	}

	// Valid row with explicit discount.
	if _, err := db.ExecContext(ctx, `INSERT INTO products (id, price, discount) VALUES (2, 100, 20)`); err != nil {
		t.Fatalf("INSERT valid row: %v", err)
	}

	// Column CHECK violation (price <= 0).
	_, err = db.ExecContext(ctx, `INSERT INTO products (id, price, discount) VALUES (3, 0, NULL)`)
	if !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("expected ErrCheckViolation for price=0, got: %v", err)
	}

	// Table CHECK violation (discount > price).
	_, err = db.ExecContext(ctx, `INSERT INTO products (id, price, discount) VALUES (3, 50, 60)`)
	if !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("expected ErrCheckViolation for discount>price, got: %v", err)
	}

	// Multi-row INSERT atomicity: row 1 valid, row 2 violates CHECK -> neither inserted!
	_, err = db.ExecContext(ctx, `INSERT INTO products (id, price, discount) VALUES (10, 50, 10), (11, -5, 0)`)
	if !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("expected ErrCheckViolation on multi-row INSERT, got: %v", err)
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM products WHERE id IN (10, 11)`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("expected 0 rows after failed multi-row INSERT, got %d", cnt)
	}

	// UPDATE violating CHECK must fail atomically.
	_, err = db.ExecContext(ctx, `UPDATE products SET price = -10 WHERE id = 2`)
	if !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("expected ErrCheckViolation on UPDATE, got: %v", err)
	}
	var price int64
	if err := db.QueryRowContext(ctx, `SELECT price FROM products WHERE id = 2`).Scan(&price); err != nil {
		t.Fatalf("SELECT price: %v", err)
	}
	if price != 100 {
		t.Fatalf("expected price=100 after failed UPDATE, got %d", price)
	}

	// UPDATE setting discount to NULL should pass (3VL).
	if _, err := db.ExecContext(ctx, `UPDATE products SET discount = NULL WHERE id = 2`); err != nil {
		t.Fatalf("UPDATE discount = NULL should pass CHECK: %v", err)
	}

	// INSERT ... ON CONFLICT DO UPDATE violating CHECK.
	_, err = db.ExecContext(ctx, `
		INSERT INTO products (id, price, discount) VALUES (2, 100, 10)
		ON CONFLICT (id) DO UPDATE SET discount = 200
	`)
	if !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("expected ErrCheckViolation on ON CONFLICT DO UPDATE, got: %v", err)
	}

	// Explicit transaction + SAVEPOINT + ROLLBACK TO SAVEPOINT.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO products (id, price, discount) VALUES (20, 50, 5)`); err != nil {
		t.Fatalf("INSERT 20: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO products (id, price, discount) VALUES (21, 50, 5)`); err != nil {
		t.Fatalf("INSERT 21: %v", err)
	}
	_, err = conn.ExecContext(ctx, `INSERT INTO products (id, price, discount) VALUES (22, 50, 5), (23, -1, 0)`)
	if !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("expected ErrCheckViolation in tx, got: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM products WHERE id IN (20, 21, 22, 23)`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT after tx: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("expected only id=20 committed, got count=%d", cnt)
	}
}

func TestSQL_ForeignKeys_Restrict_Cascade_SetNull_Deferrable(t *testing.T) {
	db := openConstraintsTestDB(t)
	ctx := context.Background()

	// Create 3-level hierarchy: orgs -> teams (CASCADE) -> members (CASCADE), plus audit_logs (RESTRICT) and tasks (SET NULL).
	if _, err := db.ExecContext(ctx, `CREATE TABLE orgs (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE orgs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE teams (
			id BIGINT PRIMARY KEY,
			org_id BIGINT NULL REFERENCES orgs(id) ON DELETE CASCADE
		)
	`); err != nil {
		t.Fatalf("CREATE teams: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE members (
			id BIGINT PRIMARY KEY,
			team_id BIGINT NOT NULL,
			FOREIGN KEY (team_id) REFERENCES teams(id) ON DELETE CASCADE
		)
	`); err != nil {
		t.Fatalf("CREATE members: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE audit_logs (
			id BIGINT PRIMARY KEY,
			org_id BIGINT NOT NULL REFERENCES orgs(id) ON DELETE RESTRICT
		)
	`); err != nil {
		t.Fatalf("CREATE audit_logs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE tasks (
			id BIGINT PRIMARY KEY,
			org_id BIGINT NULL REFERENCES orgs(id) ON DELETE SET NULL
		)
	`); err != nil {
		t.Fatalf("CREATE tasks: %v", err)
	}

	// Missing parent on INSERT -> ErrForeignKeyViolation.
	if _, err := db.ExecContext(ctx, `INSERT INTO teams (id, org_id) VALUES (10, 999)`); !errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		t.Fatalf("expected ErrForeignKeyViolation for missing parent, got: %v", err)
	}
	// NULL FK column passes (MATCH SIMPLE).
	if _, err := db.ExecContext(ctx, `INSERT INTO teams (id, org_id) VALUES (10, NULL)`); err != nil {
		t.Fatalf("INSERT with NULL FK should pass: %v", err)
	}

	// Populate hierarchy.
	if _, err := db.ExecContext(ctx, `INSERT INTO orgs (id, name) VALUES (1, 'acme'), (2, 'globex')`); err != nil {
		t.Fatalf("INSERT orgs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO teams (id, org_id) VALUES (100, 1), (200, 2)`); err != nil {
		t.Fatalf("INSERT teams: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO members (id, team_id) VALUES (1000, 100), (1001, 100), (2000, 200)`); err != nil {
		t.Fatalf("INSERT members: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO audit_logs (id, org_id) VALUES (1, 1)`); err != nil {
		t.Fatalf("INSERT audit_logs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tasks (id, org_id) VALUES (1, 2)`); err != nil {
		t.Fatalf("INSERT tasks: %v", err)
	}

	// UPDATE child to missing parent -> ErrForeignKeyViolation.
	if _, err := db.ExecContext(ctx, `UPDATE teams SET org_id = 999 WHERE id = 100`); !errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		t.Fatalf("expected ErrForeignKeyViolation on UPDATE, got: %v", err)
	}

	// DELETE org 1 blocked by audit_logs ON DELETE RESTRICT -> must fail atomically (teams/members NOT deleted!).
	if _, err := db.ExecContext(ctx, `DELETE FROM orgs WHERE id = 1`); !errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		t.Fatalf("expected ErrForeignKeyViolation on RESTRICT delete, got: %v", err)
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM members WHERE team_id = 100`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("expected members intact after failed RESTRICT delete, got cnt=%d err=%v", cnt, err)
	}

	// DELETE org 2 -> 2-level CASCADE deletes team 200 and member 2000, AND SET NULL sets tasks(1).org_id = NULL!
	if _, err := db.ExecContext(ctx, `DELETE FROM orgs WHERE id = 2`); err != nil {
		t.Fatalf("DELETE org 2: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM teams WHERE id = 200`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("expected team 200 cascaded, got cnt=%d err=%v", cnt, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM members WHERE id = 2000`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("expected member 2000 2-level cascaded, got cnt=%d err=%v", cnt, err)
	}
	var taskOrg stdsql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT org_id FROM tasks WHERE id = 1`).Scan(&taskOrg); err != nil || taskOrg.Valid {
		t.Fatalf("expected tasks(1).org_id = NULL after ON DELETE SET NULL, got %+v err=%v", taskOrg, err)
	}

	// Explicit BEGIN + SAVEPOINT + CASCADE + ROLLBACK TO SAVEPOINT restores cascaded rows!
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SAVEPOINT sp_del`); err != nil {
		t.Fatalf("SAVEPOINT: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `DELETE FROM audit_logs WHERE id = 1`); err != nil {
		t.Fatalf("DELETE audit_logs: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `DELETE FROM orgs WHERE id = 1`); err != nil {
		t.Fatalf("DELETE org 1 in tx: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM members WHERE team_id = 100`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("expected RYOW 0 members after cascade in tx, got cnt=%d err=%v", cnt, err)
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_del`); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM members WHERE team_id = 100`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("expected 2 members restored after ROLLBACK TO SAVEPOINT, got cnt=%d err=%v", cnt, err)
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK`); err != nil {
		t.Fatalf("ROLLBACK: %v", err)
	}
}

func TestSQL_ForeignKeys_DeferrableAndSetConstraints(t *testing.T) {
	db := openConstraintsTestDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE nodes (id BIGINT PRIMARY KEY, parent_id BIGINT NULL, CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES nodes(id) DEFERRABLE INITIALLY DEFERRED)`); err != nil {
		t.Fatalf("CREATE self-referencing nodes: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE strict_child (id BIGINT PRIMARY KEY, node_id BIGINT NOT NULL, CONSTRAINT fk_strict FOREIGN KEY (node_id) REFERENCES nodes(id) NOT DEFERRABLE)`); err != nil {
		t.Fatalf("CREATE strict_child: %v", err)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()

	// 1) Temporary FK violation inside BEGIN resolves before COMMIT -> succeeds!
	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("BEGIN 1: %v", err)
	}
	// Insert child before parent (self-referencing cycle / out-of-order insert).
	if _, err := conn.ExecContext(ctx, `INSERT INTO nodes (id, parent_id) VALUES (2, 1)`); err != nil {
		t.Fatalf("deferred INSERT child before parent should succeed: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO nodes (id, parent_id) VALUES (1, 2)`); err != nil {
		t.Fatalf("deferred INSERT parent forming cycle should succeed: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		t.Fatalf("COMMIT with resolved deferred FK should succeed: %v", err)
	}

	// 2) Unresolved deferred FK fails at COMMIT with ErrForeignKeyViolation!
	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("BEGIN 2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO nodes (id, parent_id) VALUES (3, 999)`); err != nil {
		t.Fatalf("deferred INSERT unresolved parent should be accepted until COMMIT: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); !errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		t.Fatalf("expected ErrForeignKeyViolation on COMMIT, got: %v", err)
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes WHERE id = 3`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("expected row 3 aborted after failed COMMIT, got cnt=%d err=%v", cnt, err)
	}

	// 3) SET CONSTRAINTS fk_parent IMMEDIATE checks immediately; SET CONSTRAINTS fk_strict DEFERRED rejected!
	if _, err := conn.ExecContext(ctx, `BEGIN`); err != nil {
		t.Fatalf("BEGIN 3: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SET CONSTRAINTS fk_strict DEFERRED`); err == nil {
		t.Fatalf("expected error on SET CONSTRAINTS DEFERRED for NOT DEFERRABLE constraint")
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO nodes (id, parent_id) VALUES (4, 888)`); err != nil {
		t.Fatalf("deferred INSERT 4: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SET CONSTRAINTS fk_parent IMMEDIATE`); !errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		t.Fatalf("expected ErrForeignKeyViolation on SET CONSTRAINTS IMMEDIATE, got: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ROLLBACK`); err != nil {
		t.Fatalf("ROLLBACK 3: %v", err)
	}
}

func TestSQL_AlterTable_AddDropConstraint_And_OnUpdateCascade(t *testing.T) {
	db := openConstraintsTestDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, code TEXT NOT NULL, balance BIGINT NOT NULL)`); err != nil {
		t.Fatalf("CREATE accounts: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, code, balance) VALUES (1, 'A1', 100)`); err != nil {
		t.Fatalf("INSERT accounts: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE accounts ADD CONSTRAINT chk_bal CHECK (balance >= 0)`); err != nil {
		t.Fatalf("ALTER TABLE ADD CHECK: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = -1 WHERE id = 1`); !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("expected ErrCheckViolation after ALTER TABLE ADD CHECK, got: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ledger (id BIGINT PRIMARY KEY, acct_code TEXT NULL REFERENCES accounts(code) ON UPDATE CASCADE)`); err != nil {
		t.Fatalf("CREATE ledger: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ledger (id, acct_code) VALUES (1, 'A1')`); err != nil {
		t.Fatalf("INSERT ledger: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE accounts SET code = 'A2' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE accounts code with ON UPDATE CASCADE: %v", err)
	}
	var gotCode string
	if err := db.QueryRowContext(ctx, `SELECT acct_code FROM ledger WHERE id = 1`).Scan(&gotCode); err != nil || gotCode != "A2" {
		t.Fatalf("expected ledger.acct_code='A2' after ON UPDATE CASCADE, got %q err=%v", gotCode, err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE accounts DROP CONSTRAINT chk_bal`); err != nil {
		t.Fatalf("ALTER TABLE DROP CONSTRAINT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = -5 WHERE id = 1`); err != nil {
		t.Fatalf("expected UPDATE to succeed after DROP CONSTRAINT, got: %v", err)
	}
}
