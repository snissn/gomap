package pgwire

import (
	"fmt"
	"sync"
	"testing"
)

func TestPGWire_OnConflictIsolationAndConcurrency(t *testing.T) {
	t.Run("explicit_tx_upsert_conflict_json", func(t *testing.T) {
		runIsolationSpec(t, isolationSpec{
			name: "on_conflict_tx_race_json",
			setup: []string{
				`CREATE TABLE t WITH (document_format = 'json')`,
				`INSERT INTO t (_id, id, v) VALUES ('1', '1', 10)`,
			},
			sessions: []string{"s1", "s2"},
			steps: map[string]isolationStep{
				"s1_begin":  {name: "s1_begin", session: "s1", sql: `BEGIN`},
				"s2_begin":  {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s1_upsert": {name: "s1_upsert", session: "s1", sql: `INSERT INTO t (_id, id, v) VALUES ('1', '1', 5) ON CONFLICT (_id) DO UPDATE SET v = t.v + EXCLUDED.v`},
				"s2_upsert": {name: "s2_upsert", session: "s2", sql: `INSERT INTO t (_id, id, v) VALUES ('1', '1', 7) ON CONFLICT (_id) DO UPDATE SET v = t.v + EXCLUDED.v`},
				"s1_commit": {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s2_abort":  {name: "s2_abort", session: "s2", sql: `COMMIT`, wantConflict: true},
			},
			permutations: [][]string{
				{"s1_begin", "s2_begin", "s1_upsert", "s2_upsert", "s1_commit", "s2_abort"},
			},
			verifySQL:  `SELECT v FROM t WHERE _id = '1'`,
			wantVerify: "15",
		})
	})

	t.Run("explicit_tx_upsert_conflict_row", func(t *testing.T) {
		runIsolationSpec(t, isolationSpec{
			name:      "on_conflict_tx_race_row",
			useNative: true,
			setup: []string{
				`CREATE TABLE t (id TEXT PRIMARY KEY, v INT) ENGINE = row`,
				`INSERT INTO t (id, v) VALUES ('1', 10)`,
			},
			sessions: []string{"s1", "s2"},
			steps: map[string]isolationStep{
				"s1_begin":  {name: "s1_begin", session: "s1", sql: `BEGIN`},
				"s2_begin":  {name: "s2_begin", session: "s2", sql: `BEGIN`},
				"s1_upsert": {name: "s1_upsert", session: "s1", sql: `INSERT INTO t (id, v) VALUES ('1', 5) ON CONFLICT (id) DO UPDATE SET v = t.v + EXCLUDED.v`},
				"s2_upsert": {name: "s2_upsert", session: "s2", sql: `INSERT INTO t (id, v) VALUES ('1', 7) ON CONFLICT (id) DO UPDATE SET v = t.v + EXCLUDED.v`},
				"s1_commit": {name: "s1_commit", session: "s1", sql: `COMMIT`},
				"s2_abort":  {name: "s2_abort", session: "s2", sql: `COMMIT`, wantConflict: true},
			},
			permutations: [][]string{
				{"s1_begin", "s2_begin", "s1_upsert", "s2_upsert", "s1_commit", "s2_abort"},
			},
			verifySQL:  `SELECT v FROM t WHERE id = '1'`,
			wantVerify: "15",
		})
	})

	t.Run("sqlstate_42P10_and_21000", func(t *testing.T) {
		env := startNativeTestServer(t, Config{})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		if res := c.simpleQuery(`CREATE TABLE t (id TEXT PRIMARY KEY, v INT) ENGINE = row`); res.err != nil {
			t.Fatalf("CREATE TABLE: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO t (id, v) VALUES ('1', 10) ON CONFLICT (v) DO NOTHING`); res.err == nil || res.err.Code != SQLStateInvalidColumnReference {
			t.Fatalf("invalid target: err=%v, want SQLSTATE %s", res.err, SQLStateInvalidColumnReference)
		}
		if res := c.simpleQuery(`INSERT INTO t (id, v) VALUES ('1', 10), ('1', 20) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v`); res.err == nil || res.err.Code != SQLStateCardinalityViolation {
			t.Fatalf("second update: err=%v, want SQLSTATE %s", res.err, SQLStateCardinalityViolation)
		}

		// Partial unique index inference and ON CONSTRAINT over PGWire.
		if res := c.simpleQuery(`CREATE TABLE u (id TEXT PRIMARY KEY, email TEXT, active BOOLEAN, v INT) ENGINE = row`); res.err != nil {
			t.Fatalf("CREATE TABLE u: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE UNIQUE INDEX idx_u_active_email ON u (email) WHERE active = true`); res.err != nil {
			t.Fatalf("CREATE UNIQUE INDEX partial: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO u (id, email, active, v) VALUES ('1', 'a@x.com', true, 10)`); res.err != nil {
			t.Fatalf("seed u: %v", res.err)
		}
		// Non-matching predicate and missing predicate must return 42P10.
		if res := c.simpleQuery(`INSERT INTO u (id, email, active, v) VALUES ('2', 'a@x.com', true, 20) ON CONFLICT (email) WHERE active = false DO NOTHING`); res.err == nil || res.err.Code != SQLStateInvalidColumnReference {
			t.Fatalf("non-matching partial predicate: err=%v, want SQLSTATE %s", res.err, SQLStateInvalidColumnReference)
		}
		if res := c.simpleQuery(`INSERT INTO u (id, email, active, v) VALUES ('2', 'a@x.com', true, 20) ON CONFLICT (email) DO NOTHING`); res.err == nil || res.err.Code != SQLStateInvalidColumnReference {
			t.Fatalf("missing partial predicate: err=%v, want SQLSTATE %s", res.err, SQLStateInvalidColumnReference)
		}
		if res := c.simpleQuery(`INSERT INTO u (id, email, active, v) VALUES ('2', 'a@x.com', true, 20) ON CONFLICT ON CONSTRAINT missing_constraint DO NOTHING`); res.err == nil || res.err.Code != SQLStateInvalidColumnReference {
			t.Fatalf("unknown constraint: err=%v, want SQLSTATE %s", res.err, SQLStateInvalidColumnReference)
		}
		// Matching partial predicate and ON CONSTRAINT succeed.
		if res := c.simpleQuery(`INSERT INTO u (id, email, active, v) VALUES ('2', 'a@x.com', true, 25) ON CONFLICT (email) WHERE active = true DO UPDATE SET v = EXCLUDED.v RETURNING id, v`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "25" {
			t.Fatalf("matching partial predicate RETURNING: rows=%q err=%v", res.rows, res.err)
		}
		if res := c.simpleQuery(`INSERT INTO u (id, email, active, v) VALUES ('3', 'a@x.com', true, 30) ON CONFLICT ON CONSTRAINT idx_u_active_email DO UPDATE SET v = EXCLUDED.v RETURNING id, v`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "30" {
			t.Fatalf("ON CONSTRAINT partial index RETURNING: rows=%q err=%v", res.rows, res.err)
		}
		if res := c.simpleQuery(`INSERT INTO u (id, email, active, v) VALUES ('1', 'b@x.com', false, 99) ON CONFLICT ON CONSTRAINT u_pkey DO NOTHING`); res.err != nil {
			t.Fatalf("ON CONSTRAINT u_pkey DO NOTHING: %v", res.err)
		}
	})

	t.Run("concurrent_autocommit_pgwire_row", func(t *testing.T) {
		env := startNativeTestServer(t, Config{})
		setup := dialPG(t, "tcp", env.addr, false)
		if res := setup.simpleQuery(`CREATE TABLE t (id TEXT PRIMARY KEY, v INT) ENGINE = row`); res.err != nil {
			setup.close()
			t.Fatalf("CREATE TABLE: %v", res.err)
		}
		setup.close()

		const clients = 4
		const iters = 10
		errCh := make(chan error, clients)
		var wg sync.WaitGroup
		for i := 0; i < clients; i++ {
			wg.Add(1)
			go func(cid int) {
				defer wg.Done()
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()
				for j := 0; j < iters; j++ {
					res := c.simpleQuery(`INSERT INTO t (id, v) VALUES ('k', 1) ON CONFLICT (id) DO UPDATE SET v = t.v + EXCLUDED.v`)
					if res.err != nil {
						errCh <- fmt.Errorf("client %d iter %d: %v", cid, j, res.err)
						return
					}
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		verify := dialPG(t, "tcp", env.addr, false)
		defer verify.close()
		res := verify.simpleQuery(`SELECT v FROM t WHERE id = 'k'`)
		if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != fmt.Sprintf("%d", clients*iters) {
			t.Fatalf("verify: rows=%q err=%v, want %d", res.rows, res.err, clients*iters)
		}
	})
}
