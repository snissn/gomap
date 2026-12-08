package pgwire

import (
	"strings"
	"testing"
)

// TestPGWire_ORMMigrationAndAppE2E exercises the exact wire-protocol queries
// emitted by real-world PostgreSQL ORMs and migration tools (SQLAlchemy 2.x +
// Alembic + psycopg3, Drizzle ORM + node-postgres, and GORM + pgx/v5) against
// treedb-pgwire's native semantic ENGINE=row backend.
func TestPGWire_ORMMigrationAndAppE2E(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})

	c1 := dialPG(t, "tcp", env.addr, false)
	defer c1.close()
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()

	// 1. SQLAlchemy 2.x / psycopg3 initial connection handshake & introspection.
	t.Run("orm_handshake_and_introspection", func(t *testing.T) {
		rVer := mustExecOK(t, c1, `SELECT pg_catalog.version()`, 'I')
		if len(rVer.rows) != 1 || !strings.Contains(string(rVer.rows[0][0]), "PostgreSQL") {
			t.Fatalf("pg_catalog.version() = %q, want PostgreSQL banner", rVer.rows)
		}

		rIso := mustExecOK(t, c1, `SHOW TRANSACTION ISOLATION LEVEL`, 'I')
		if len(rIso.rows) != 1 || string(rIso.rows[0][0]) == "" {
			t.Fatalf("SHOW TRANSACTION ISOLATION LEVEL = %q, want non-empty isolation", rIso.rows)
		}

		rTZ := mustExecOK(t, c1, `SHOW TIME ZONE`, 'I')
		if len(rTZ.rows) != 1 || string(rTZ.rows[0][0]) == "" {
			t.Fatalf("SHOW TIME ZONE = %q, want non-empty timezone", rTZ.rows)
		}

		// psycopg3 TypeInfo.fetch probes optional extensions via to_regtype().
		rHstore := mustExecOK(t, c1, `SELECT pg_catalog.to_regtype('hstore')`, 'I')
		if len(rHstore.rows) != 1 || rHstore.rows[0][0] != nil {
			t.Fatalf("to_regtype('hstore') = %v, want NULL", rHstore.rows)
		}
		rInt8 := mustExecOK(t, c1, `SELECT to_regtype('bigint')`, 'I')
		if len(rInt8.rows) != 1 || string(rInt8.rows[0][0]) != "20" {
			t.Fatalf("to_regtype('bigint') = %q, want 20", rInt8.rows)
		}

		// Quantified array comparisons (= ANY(ARRAY[...]) and != ALL(ARRAY[...])) with SQL 3VL.
		mustScalarEq(t, c1, `SELECT 'r' = ANY (ARRAY['r'::VARCHAR, 'p'::VARCHAR, 'v'::VARCHAR])`, "t")
		mustScalarEq(t, c1, `SELECT 'x' = ANY (ARRAY['r'::VARCHAR, 'p'::VARCHAR])`, "f")
		mustScalarEq(t, c1, `SELECT 'x' = ANY (ARRAY['r', NULL])`, "<NULL>")
		mustScalarEq(t, c1, `SELECT 5 != ALL (ARRAY[1, 2, 3])`, "t")
		mustScalarEq(t, c1, `SELECT 2 != ALL (ARRAY[1, 2, 3])`, "f")

		// SQLAlchemy / Alembic has_table() introspection query.
		rHas := mustExecOK(t, c1, `
			SELECT pg_catalog.pg_class.relname
			FROM pg_catalog.pg_class
			JOIN pg_catalog.pg_namespace ON pg_catalog.pg_namespace.oid = pg_catalog.pg_class.relnamespace
			WHERE pg_catalog.pg_class.relname IN ('alembic_version'::VARCHAR)
			  AND pg_catalog.pg_class.relkind = ANY (ARRAY['r'::VARCHAR, 'p'::VARCHAR, 'f'::VARCHAR, 'v'::VARCHAR, 'm'::VARCHAR])
			  AND pg_catalog.pg_table_is_visible(pg_catalog.pg_class.oid)
			  AND pg_catalog.pg_namespace.nspname != 'pg_catalog'::VARCHAR
		`, 'I')
		if len(rHas.rows) != 0 {
			t.Fatalf("has_table('alembic_version') before migration = %q, want 0 rows", rHas.rows)
		}
	})

	// 2. Alembic transactional DDL lifecycle (upgrade -> PK version update -> downgrade -> upgrade).
	t.Run("alembic_transactional_ddl_and_pk_version_update", func(t *testing.T) {
		mustExecOK(t, c1, `BEGIN`, 'T')
		mustExecOK(t, c1, `CREATE TABLE alembic_version (version_num TEXT NOT NULL PRIMARY KEY)`, 'T')
		mustExecOK(t, c1, `
			CREATE TABLE accounts (
				id BIGINT NOT NULL PRIMARY KEY,
				email TEXT NOT NULL,
				balance BIGINT NOT NULL,
				CONSTRAINT ck_accounts_balance CHECK (balance >= 0)
			)
		`, 'T')
		mustExecOK(t, c1, `CREATE UNIQUE INDEX ix_accounts_email ON accounts (email)`, 'T')
		mustExecOK(t, c1, `
			CREATE TABLE orders (
				id BIGINT NOT NULL PRIMARY KEY,
				account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
				amount BIGINT NOT NULL CHECK (amount > 0),
				status TEXT NOT NULL
			)
		`, 'T')
		mustExecOK(t, c1, `
			CREATE TABLE audit_logs (
				id BIGINT NOT NULL PRIMARY KEY,
				account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE RESTRICT,
				note TEXT NOT NULL
			)
		`, 'T')
		mustExecOK(t, c1, `INSERT INTO alembic_version (version_num) VALUES ('001_init')`, 'T')
		mustExecOK(t, c1, `COMMIT`, 'I')

		// Migration 002: ALTER TABLE ADD COLUMN + UPDATE PRIMARY KEY column version_num + RETURNING.
		mustExecOK(t, c1, `BEGIN`, 'T')
		mustExecOK(t, c1, `ALTER TABLE accounts ADD COLUMN tier TEXT`, 'T')
		rUpd := mustExecOK(t, c1, `UPDATE alembic_version SET version_num = '002_add_tier' WHERE alembic_version.version_num = '001_init' RETURNING version_num`, 'T')
		mustRowsEq(t, "alembic_version PK update RETURNING", rUpd.rows, [][]string{{"002_add_tier"}})
		mustExecOK(t, c1, `COMMIT`, 'I')
		mustScalarEq(t, c1, `SELECT version_num FROM alembic_version`, "002_add_tier")

		// Duplicate PK update fails atomically with 23505.
		mustExecOK(t, c1, `INSERT INTO alembic_version (version_num) VALUES ('other_branch')`, 'I')
		mustExecErrCode(t, c1, `UPDATE alembic_version SET version_num = 'other_branch' WHERE version_num = '002_add_tier'`, SQLStateUniqueViolation, 'I')
		mustScalarEq(t, c1, `SELECT COUNT(*) FROM alembic_version WHERE version_num = '002_add_tier'`, "1")
		mustExecOK(t, c1, `DELETE FROM alembic_version WHERE version_num = 'other_branch'`, 'I')

		// Downgrade 002 -> 001 and re-upgrade 001 -> 002 transactionally.
		mustExecOK(t, c1, `BEGIN`, 'T')
		mustExecOK(t, c1, `ALTER TABLE accounts DROP COLUMN tier`, 'T')
		mustExecOK(t, c1, `UPDATE alembic_version SET version_num = '001_init' WHERE version_num = '002_add_tier'`, 'T')
		mustExecOK(t, c1, `COMMIT`, 'I')

		mustExecOK(t, c1, `BEGIN`, 'T')
		mustExecOK(t, c1, `ALTER TABLE accounts ADD COLUMN tier TEXT`, 'T')
		mustExecOK(t, c1, `UPDATE alembic_version SET version_num = '002_add_tier' WHERE version_num = '001_init'`, 'T')
		mustExecOK(t, c1, `COMMIT`, 'I')
		mustScalarEq(t, c1, `SELECT version_num FROM alembic_version`, "002_add_tier")
	})

	// 3. Real-world ORM app workflow: SAVEPOINT + CHECK (23514) + ON CONFLICT RETURNING +
	//    SELECT ... LIMIT $1::INTEGER FOR UPDATE / SKIP LOCKED + FK RESTRICT / CASCADE.
	t.Run("orm_savepoint_upsert_for_update_and_fk_cascade", func(t *testing.T) {
		// SAVEPOINT + CHECK (23514) recovery (SQLAlchemy Session.begin_nested / GORM SavePoint / Drizzle tx.transaction).
		mustExecOK(t, c1, `BEGIN`, 'T')
		mustExecOK(t, c1, `INSERT INTO accounts (id, email, balance, tier) VALUES (1, 'alice@example.com', 100, 'pro')`, 'T')
		mustExecOK(t, c1, `SAVEPOINT sa_savepoint_1`, 'T')
		mustExecErrCode(t, c1, `INSERT INTO accounts (id, email, balance, tier) VALUES (2, 'bad@example.com', -50, 'free')`, SQLStateCheckViolation, 'E')
		mustExecOK(t, c1, `ROLLBACK TO SAVEPOINT sa_savepoint_1`, 'T')
		mustExecOK(t, c1, `RELEASE SAVEPOINT sa_savepoint_1`, 'T')
		mustExecOK(t, c1, `INSERT INTO accounts (id, email, balance, tier) VALUES (2, 'bob@example.com', 250, 'pro')`, 'T')
		mustExecOK(t, c1, `COMMIT`, 'I')

		// INSERT ... ON CONFLICT (email) DO UPDATE ... RETURNING.
		rUp := mustExecOK(t, c1, `
			INSERT INTO accounts (id, email, balance, tier)
			VALUES (99, 'alice@example.com', 40, 'enterprise')
			ON CONFLICT (email) DO UPDATE
			SET balance = accounts.balance + EXCLUDED.balance, tier = EXCLUDED.tier
			RETURNING id, balance, tier
		`, 'I')
		mustRowsEq(t, "ON CONFLICT RETURNING", rUp.rows, [][]string{{"1", "140", "enterprise"}})

		// Seed orders & audit log; verify missing-parent FK (23503) and ON DELETE RESTRICT (23503).
		mustExecOK(t, c1, `INSERT INTO orders (id, account_id, amount, status) VALUES (10, 1, 50, 'pending'), (11, 1, 75, 'pending'), (12, 2, 30, 'pending')`, 'I')
		mustExecOK(t, c1, `INSERT INTO audit_logs (id, account_id, note) VALUES (100, 1, 'created')`, 'I')
		mustExecErrCode(t, c1, `INSERT INTO orders (id, account_id, amount, status) VALUES (99, 999, 10, 'bad')`, SQLStateForeignKeyViolation, 'I')
		mustExecErrCode(t, c1, `DELETE FROM accounts WHERE id = 1`, SQLStateForeignKeyViolation, 'I')

		// Multi-session SELECT ... LIMIT 1::INTEGER FOR UPDATE / SKIP LOCKED.
		mustExecOK(t, c1, `BEGIN`, 'T')
		r1 := mustExecOK(t, c1, `SELECT id, amount FROM orders WHERE status = 'pending'::VARCHAR ORDER BY id LIMIT 1::INTEGER FOR UPDATE`, 'T')
		mustRowsEq(t, "c1 FOR UPDATE claim", r1.rows, [][]string{{"10", "50"}})

		mustExecOK(t, c2, `BEGIN`, 'T')
		r2 := mustExecOK(t, c2, `SELECT id, amount FROM orders WHERE status = 'pending'::VARCHAR ORDER BY id LIMIT 1::INTEGER FOR UPDATE SKIP LOCKED`, 'T')
		mustRowsEq(t, "c2 SKIP LOCKED claim", r2.rows, [][]string{{"11", "75"}})

		mustExecOK(t, c1, `COMMIT`, 'I')
		mustExecOK(t, c2, `COMMIT`, 'I')

		// Zero-config GORM SELECT * expansion on RowSchema tables:
		// Simple Query & Extended Query (Parse -> Describe -> Bind -> Execute) must return
		// declared columns [id account_id amount status] with exact PG OIDs, not (_id, _doc).
		wantCols := []string{"id", "account_id", "amount", "status"}
		wantOIDs := []uint32{OIDInt8, OIDInt8, OIDInt8, OIDText}
		mustExecOK(t, c1, `BEGIN`, 'T')
		rStarSimple := mustExecOK(t, c1, `SELECT * FROM orders ORDER BY id LIMIT 1 FOR UPDATE`, 'T')
		if len(rStarSimple.cols) != len(wantCols) {
			t.Fatalf("simple SELECT * cols = %v, want %v", rStarSimple.cols, wantCols)
		}
		for i, wc := range wantCols {
			if rStarSimple.cols[i].Name != wc {
				t.Fatalf("simple SELECT * col[%d] = %q, want %q", i, rStarSimple.cols[i].Name, wc)
			}
			if rStarSimple.cols[i].OID != wantOIDs[i] {
				t.Fatalf("simple SELECT * oid[%d] = %d, want %d", i, rStarSimple.cols[i].OID, wantOIDs[i])
			}
		}
		mustRowsEq(t, "simple SELECT * FOR UPDATE", rStarSimple.rows, [][]string{{"10", "1", "50", "pending"}})

		// Extended Query: Parse -> Describe('S') -> Bind -> Execute -> Sync.
		c1.writeParse("gorm_select_star", `SELECT * FROM orders ORDER BY id LIMIT 1 FOR UPDATE`, nil)
		c1.writeDescribe('S', "gorm_select_star")
		c1.writeBind("gorm_portal", "gorm_select_star", nil, nil, nil)
		c1.writeExecute("gorm_portal", 0)
		c1.writeSync()
		rStarExt := c1.readUntilReady(t)
		if rStarExt.err != nil {
			t.Fatalf("extended SELECT * FOR UPDATE error: %v", rStarExt.err)
		}
		if len(rStarExt.cols) != len(wantCols) {
			t.Fatalf("extended SELECT * cols = %v, want %v", rStarExt.cols, wantCols)
		}
		for i, wc := range wantCols {
			if rStarExt.cols[i].Name != wc {
				t.Fatalf("extended SELECT * col[%d] = %q, want %q", i, rStarExt.cols[i].Name, wc)
			}
			if rStarExt.cols[i].OID != wantOIDs[i] {
				t.Fatalf("extended SELECT * oid[%d] = %d, want %d", i, rStarExt.cols[i].OID, wantOIDs[i])
			}
		}
		mustRowsEq(t, "extended SELECT * FOR UPDATE", rStarExt.rows, [][]string{{"10", "1", "50", "pending"}})
		mustExecOK(t, c1, `COMMIT`, 'I')

		// Schemaless document collection (RowSchema == nil) must still project (_id, _doc).
		mustExecOK(t, c1, `CREATE TABLE schemaless_doc ENGINE = document`, 'I')
		mustExecOK(t, c1, `INSERT INTO schemaless_doc (_id, _doc) VALUES ('d1', '{"k":"v"}')`, 'I')
		rDocStar := mustExecOK(t, c1, `SELECT * FROM schemaless_doc`, 'I')
		if len(rDocStar.cols) != 2 || rDocStar.cols[0].Name != "_id" || rDocStar.cols[1].Name != "_doc" {
			t.Fatalf("schemaless SELECT * cols = %v, want [_id _doc]", rDocStar.cols)
		}

		// Delete audit log -> DELETE account cascades to orders 10 & 11 atomically.
		mustExecOK(t, c1, `BEGIN`, 'T')
		mustExecOK(t, c1, `DELETE FROM audit_logs WHERE account_id = 1`, 'T')
		mustExecOK(t, c1, `DELETE FROM accounts WHERE id = 1`, 'T')
		mustExecOK(t, c1, `COMMIT`, 'I')

		rRem := mustExecOK(t, c1, `SELECT id FROM orders ORDER BY id`, 'I')
		mustRowsEq(t, "remaining orders after ON DELETE CASCADE", rRem.rows, [][]string{{"12"}})
	})
}
