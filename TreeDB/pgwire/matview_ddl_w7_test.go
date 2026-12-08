package pgwire

import "testing"

func TestPGWire_MaterializedViewDDLW7(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	mustTag := func(q, want string) {
		t.Helper()
		if res := c.simpleQuery(q); res.err != nil || res.tag != want {
			t.Fatalf("%s: tag=%q err=%v, want tag %q", q, res.tag, res.err, want)
		}
	}

	mustTag(`CREATE TABLE mv_src (id INT PRIMARY KEY, v INT)`, "CREATE TABLE")
	mustTag(`INSERT INTO mv_src (id, v) VALUES (1, 10), (2, 20)`, "INSERT 0 2")

	// CREATE MATERIALIZED VIEW WITH DATA returns SELECT N.
	mustTag(`CREATE MATERIALIZED VIEW mv_pg AS SELECT id, v FROM mv_src`, "SELECT 2")
	// CREATE MATERIALIZED VIEW WITH NO DATA returns SELECT 0.
	mustTag(`CREATE MATERIALIZED VIEW mv_pg_empty AS SELECT id, v FROM mv_src WITH NO DATA`, "SELECT 0")

	// Unpopulated matview SELECT fails with SQLSTATE 55000.
	if res := c.simpleQuery(`SELECT * FROM mv_pg_empty`); res.err == nil || res.err.Code != "55000" {
		t.Fatalf("unpopulated SELECT: got err=%v, want SQLSTATE 55000", res.err)
	}

	// Direct DML on matview fails with SQLSTATE 42809.
	if res := c.simpleQuery(`INSERT INTO mv_pg (id, v) VALUES (3, 30)`); res.err == nil || res.err.Code != "42809" {
		t.Fatalf("direct INSERT on matview: got err=%v, want SQLSTATE 42809", res.err)
	}

	// REFRESH MATERIALIZED VIEW returns REFRESH MATERIALIZED VIEW tag.
	mustTag(`REFRESH MATERIALIZED VIEW mv_pg_empty`, "REFRESH MATERIALIZED VIEW")
	res := c.simpleQuery(`SELECT COUNT(*) FROM mv_pg_empty`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "2" {
		t.Fatalf("SELECT COUNT(*) after refresh: %+v", res)
	}

	// DROP MATERIALIZED VIEW returns DROP MATERIALIZED VIEW tag.
	mustTag(`DROP MATERIALIZED VIEW mv_pg, mv_pg_empty`, "DROP MATERIALIZED VIEW")
}
