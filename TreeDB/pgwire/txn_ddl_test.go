package pgwire

import "testing"

func TestPGWire_TransactionalDDL(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c1 := dialPG(t, "tcp", env.addr, false)
	defer c1.close()
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()

	// 1) BEGIN; CREATE TABLE ...; INSERT ...; SELECT ...; ROLLBACK; -> no table left.
	if res := c1.simpleQuery(`BEGIN`); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", res.err, res.state)
	}
	if res := c1.simpleQuery(`CREATE TABLE pg_mig (id bigint PRIMARY KEY, name text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE in tx: %v", res.err)
	}
	if res := c1.simpleQuery(`INSERT INTO pg_mig (id, name) VALUES (1, 'alice')`); res.err != nil {
		t.Fatalf("INSERT in tx: %v", res.err)
	}
	if sel := c1.simpleQuery(`SELECT id, name FROM pg_mig`); sel.err != nil || len(sel.rows) != 1 || string(sel.rows[0][1]) != "alice" {
		t.Fatalf("RYOW SELECT in tx: rows=%q err=%v", sel.rows, sel.err)
	}
	// Session 2 must not see uncommitted table.
	if sel2 := c2.simpleQuery(`SELECT * FROM pg_mig`); sel2.err == nil {
		t.Fatalf("expected c2 to fail on uncommitted table pg_mig, got rows=%q", sel2.rows)
	}
	if res := c1.simpleQuery(`ROLLBACK`); res.err != nil || res.state != 'I' {
		t.Fatalf("ROLLBACK: err=%v state=%q", res.err, res.state)
	}
	if sel := c1.simpleQuery(`SELECT * FROM pg_mig`); sel.err == nil {
		t.Fatalf("expected pg_mig to be absent after ROLLBACK, got rows=%q", sel.rows)
	}

	// 2) BEGIN; CREATE TABLE ...; INSERT ...; CREATE INDEX ...; COMMIT; -> visible on c2.
	if res := c1.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN 2: %v", res.err)
	}
	if res := c1.simpleQuery(`CREATE TABLE pg_mig (id bigint PRIMARY KEY, name text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE 2: %v", res.err)
	}
	if res := c1.simpleQuery(`INSERT INTO pg_mig (id, name) VALUES (1, 'alice')`); res.err != nil {
		t.Fatalf("INSERT 2: %v", res.err)
	}
	if res := c1.simpleQuery(`CREATE INDEX idx_pg_mig_name ON pg_mig (name)`); res.err != nil {
		t.Fatalf("CREATE INDEX in tx: %v", res.err)
	}
	if res := c1.simpleQuery(`COMMIT`); res.err != nil || res.state != 'I' {
		t.Fatalf("COMMIT 2: err=%v state=%q", res.err, res.state)
	}
	if sel2 := c2.simpleQuery(`SELECT id, name FROM pg_mig WHERE name = 'alice'`); sel2.err != nil || len(sel2.rows) != 1 || string(sel2.rows[0][0]) != "1" {
		t.Fatalf("c2 SELECT after COMMIT: rows=%q err=%v", sel2.rows, sel2.err)
	}

	// 3) ALTER TABLE ADD COLUMN + ROLLBACK vs COMMIT.
	if res := c1.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN 3: %v", res.err)
	}
	if res := c1.simpleQuery(`ALTER TABLE pg_mig ADD COLUMN note text NULL`); res.err != nil {
		t.Fatalf("ALTER TABLE in tx: %v", res.err)
	}
	if res := c1.simpleQuery(`INSERT INTO pg_mig (id, name, note) VALUES (2, 'bob', 'hi')`); res.err != nil {
		t.Fatalf("INSERT after ALTER in tx: %v", res.err)
	}
	if res := c1.simpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatalf("ROLLBACK 3: %v", res.err)
	}
	if sel2 := c2.simpleQuery(`SELECT COUNT(*) FROM pg_mig`); sel2.err != nil || len(sel2.rows) != 1 || string(sel2.rows[0][0]) != "1" {
		t.Fatalf("count after ALTER ROLLBACK: rows=%q err=%v", sel2.rows, sel2.err)
	}

	if res := c1.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN 4: %v", res.err)
	}
	if res := c1.simpleQuery(`ALTER TABLE pg_mig ADD COLUMN note text NULL`); res.err != nil {
		t.Fatalf("ALTER TABLE 4: %v", res.err)
	}
	if res := c1.simpleQuery(`INSERT INTO pg_mig (id, name, note) VALUES (2, 'bob', 'hi')`); res.err != nil {
		t.Fatalf("INSERT 4: %v", res.err)
	}
	if res := c1.simpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("COMMIT 4: %v", res.err)
	}
	if sel2 := c2.simpleQuery(`SELECT note FROM pg_mig WHERE id = 2`); sel2.err != nil || len(sel2.rows) != 1 || string(sel2.rows[0][0]) != "hi" {
		t.Fatalf("SELECT note after ALTER COMMIT: rows=%q err=%v", sel2.rows, sel2.err)
	}

	// 4) SAVEPOINT + ROLLBACK TO SAVEPOINT with DDL.
	if res := c1.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN 5: %v", res.err)
	}
	if res := c1.simpleQuery(`CREATE TABLE sp_keep (id bigint PRIMARY KEY)`); res.err != nil {
		t.Fatalf("CREATE sp_keep: %v", res.err)
	}
	if res := c1.simpleQuery(`SAVEPOINT sp1`); res.err != nil {
		t.Fatalf("SAVEPOINT sp1: %v", res.err)
	}
	if res := c1.simpleQuery(`CREATE TABLE sp_drop (id bigint PRIMARY KEY)`); res.err != nil {
		t.Fatalf("CREATE sp_drop: %v", res.err)
	}
	if res := c1.simpleQuery(`DROP TABLE pg_mig`); res.err != nil {
		t.Fatalf("DROP pg_mig: %v", res.err)
	}
	if res := c1.simpleQuery(`ROLLBACK TO SAVEPOINT sp1`); res.err != nil {
		t.Fatalf("ROLLBACK TO sp1: %v", res.err)
	}
	if res := c1.simpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("COMMIT 5: %v", res.err)
	}
	if sel2 := c2.simpleQuery(`SELECT COUNT(*) FROM sp_keep`); sel2.err != nil {
		t.Fatalf("sp_keep should exist: %v", sel2.err)
	}
	if sel2 := c2.simpleQuery(`SELECT * FROM sp_drop`); sel2.err == nil {
		t.Fatalf("sp_drop should NOT exist after ROLLBACK TO SAVEPOINT")
	}
	if sel2 := c2.simpleQuery(`SELECT COUNT(*) FROM pg_mig`); sel2.err != nil || string(sel2.rows[0][0]) != "2" {
		t.Fatalf("pg_mig should still have 2 rows after savepoint rollback: rows=%q err=%v", sel2.rows, sel2.err)
	}

	// 5) DROP INDEX + DROP TABLE with ROLLBACK and COMMIT.
	if res := c1.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN 6: %v", res.err)
	}
	if res := c1.simpleQuery(`DROP INDEX idx_pg_mig_name ON pg_mig`); res.err != nil {
		t.Fatalf("DROP INDEX: %v", res.err)
	}
	if res := c1.simpleQuery(`DROP TABLE pg_mig`); res.err != nil {
		t.Fatalf("DROP TABLE: %v", res.err)
	}
	if res := c1.simpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatalf("ROLLBACK 6: %v", res.err)
	}
	if sel2 := c2.simpleQuery(`SELECT COUNT(*) FROM pg_mig`); sel2.err != nil || string(sel2.rows[0][0]) != "2" {
		t.Fatalf("pg_mig should survive ROLLBACK of DROP: rows=%q err=%v", sel2.rows, sel2.err)
	}

	// 6) BEGIN READ ONLY rejects DDL with SQLSTATE 25006.
	if res := c1.simpleQuery(`BEGIN READ ONLY`); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN READ ONLY: err=%v state=%q", res.err, res.state)
	}
	if res := c1.simpleQuery(`CREATE TABLE ro_blocked (id bigint PRIMARY KEY)`); res.err == nil || res.err.Code != SQLStateReadOnlySQLTransaction || res.state != 'E' {
		t.Fatalf("CREATE TABLE in READ ONLY tx: got err=%v state=%q, want 25006 + 'E'", res.err, res.state)
	}
	if res := c1.simpleQuery(`ROLLBACK`); res.err != nil || res.state != 'I' {
		t.Fatalf("ROLLBACK RO: err=%v state=%q", res.err, res.state)
	}
}
