package pgwire

import "testing"

// SQL-level PREPARE / EXECUTE / DEALLOCATE over the simple query protocol:
// EXECUTE is classified like its inner statement (rows + command tag), and
// DEALLOCATE reaches the TreeDB/sql session registry.
func TestPGWire_SQLPrepareExecuteW5(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	mustTag := func(q, want string) {
		t.Helper()
		if res := c.simpleQuery(q); res.err != nil || res.tag != want {
			t.Fatalf("%s: tag=%q err=%v, want tag %q", q, res.tag, res.err, want)
		}
	}
	mustTag(`CREATE TABLE pw (id INT PRIMARY KEY, name TEXT)`, "CREATE TABLE")
	mustTag(`PREPARE ins(int, text) AS INSERT INTO pw VALUES ($1, $2)`, "PREPARE")
	mustTag(`EXECUTE ins(1, 'a')`, "INSERT 0 1")
	mustTag(`EXECUTE ins(2, 'b')`, "INSERT 0 1")
	mustTag(`PREPARE sel(int) AS SELECT name FROM pw WHERE id = $1`, "PREPARE")

	res := c.simpleQuery(`EXECUTE sel(2)`)
	if res.err != nil || res.tag != "SELECT 1" || len(res.rows) != 1 || string(res.rows[0][0]) != "b" {
		t.Fatalf("EXECUTE sel(2): %+v", res)
	}
	if res := c.simpleQuery(`PREPARE sel AS SELECT 1`); res.err == nil {
		t.Fatalf("duplicate PREPARE: expected error")
	}
	mustTag(`DEALLOCATE sel`, "DEALLOCATE")
	if res := c.simpleQuery(`EXECUTE sel(2)`); res.err == nil || res.err.Message != `prepared statement "sel" does not exist` {
		t.Fatalf("EXECUTE after DEALLOCATE: %+v", res)
	}
	if res := c.simpleQuery(`DEALLOCATE sel`); res.err == nil {
		t.Fatalf("DEALLOCATE unknown: expected error")
	}
	mustTag(`DEALLOCATE ALL`, "DEALLOCATE ALL")
	if res := c.simpleQuery(`EXECUTE ins(3, 'c')`); res.err == nil {
		t.Fatalf("EXECUTE after DEALLOCATE ALL: expected error")
	}
}
