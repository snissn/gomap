package pgwire

import "testing"

func TestPGWire_CheckAndForeignKeySQLStates(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// Create parent & child tables with CHECK + FOREIGN KEY (CASCADE + RESTRICT + DEFERRABLE).
	if res := c.simpleQuery(`CREATE TABLE pg_parents (id bigint PRIMARY KEY, val bigint CHECK (val > 0))`); res.err != nil {
		t.Fatalf("CREATE pg_parents: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE pg_children (id bigint PRIMARY KEY, parent_id bigint NULL REFERENCES pg_parents(id) ON DELETE CASCADE)`); res.err != nil {
		t.Fatalf("CREATE pg_children: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE pg_deferred (id bigint PRIMARY KEY, parent_id bigint NOT NULL, CONSTRAINT fk_pg_def FOREIGN KEY (parent_id) REFERENCES pg_parents(id) DEFERRABLE INITIALLY DEFERRED)`); res.err != nil {
		t.Fatalf("CREATE pg_deferred: %v", res.err)
	}

	// 1) CHECK violation -> exact SQLSTATE 23514.
	if res := c.simpleQuery(`INSERT INTO pg_parents (id, val) VALUES (1, 0)`); res.err == nil || res.err.Code != SQLStateCheckViolation {
		t.Fatalf("CHECK violation on INSERT: got err=%v, want SQLSTATE %s", res.err, SQLStateCheckViolation)
	}
	if res := c.simpleQuery(`INSERT INTO pg_parents (id, val) VALUES (1, 10)`); res.err != nil {
		t.Fatalf("valid INSERT pg_parents: %v", res.err)
	}
	if res := c.simpleQuery(`UPDATE pg_parents SET val = -5 WHERE id = 1`); res.err == nil || res.err.Code != SQLStateCheckViolation {
		t.Fatalf("CHECK violation on UPDATE: got err=%v, want SQLSTATE %s", res.err, SQLStateCheckViolation)
	}

	// 2) FOREIGN KEY violation -> exact SQLSTATE 23503.
	if res := c.simpleQuery(`INSERT INTO pg_children (id, parent_id) VALUES (10, 999)`); res.err == nil || res.err.Code != SQLStateForeignKeyViolation {
		t.Fatalf("FK violation on INSERT: got err=%v, want SQLSTATE %s", res.err, SQLStateForeignKeyViolation)
	}
	if res := c.simpleQuery(`INSERT INTO pg_children (id, parent_id) VALUES (10, 1)`); res.err != nil {
		t.Fatalf("valid INSERT pg_children: %v", res.err)
	}

	// 3) ON DELETE CASCADE works over PGWire.
	if res := c.simpleQuery(`DELETE FROM pg_parents WHERE id = 1`); res.err != nil {
		t.Fatalf("DELETE pg_parents CASCADE: %v", res.err)
	}
	if sel := c.simpleQuery(`SELECT COUNT(*) FROM pg_children`); sel.err != nil || len(sel.rows) != 1 || string(sel.rows[0][0]) != "0" {
		t.Fatalf("expected 0 children after CASCADE, got rows=%q err=%v", sel.rows, sel.err)
	}

	// 4) DEFERRABLE INITIALLY DEFERRED + SET CONSTRAINTS over PGWire -> COMMIT fails with SQLSTATE 23503 if unresolved!
	if res := c.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO pg_deferred (id, parent_id) VALUES (1, 777)`); res.err != nil {
		t.Fatalf("deferred INSERT should pass until COMMIT: %v", res.err)
	}
	if res := c.simpleQuery(`COMMIT`); res.err == nil || res.err.Code != SQLStateForeignKeyViolation {
		t.Fatalf("expected SQLSTATE %s on COMMIT with unresolved deferred FK, got err=%v", SQLStateForeignKeyViolation, res.err)
	}

	// 5) DEFERRABLE INITIALLY DEFERRED resolved before COMMIT -> succeeds!
	if res := c.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN 2: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO pg_deferred (id, parent_id) VALUES (1, 777)`); res.err != nil {
		t.Fatalf("deferred INSERT 2: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO pg_parents (id, val) VALUES (777, 42)`); res.err != nil {
		t.Fatalf("INSERT parent 777: %v", res.err)
	}
	if res := c.simpleQuery(`SET CONSTRAINTS fk_pg_def IMMEDIATE`); res.err != nil {
		t.Fatalf("SET CONSTRAINTS IMMEDIATE after parent inserted: %v", res.err)
	}
	if res := c.simpleQuery(`COMMIT`); res.err != nil {
		t.Fatalf("COMMIT 2: %v", res.err)
	}
}
