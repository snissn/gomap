package pgwire

import "testing"

func TestPGWire_CreateDropSchemaAndSearchPathW7(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	mustTag := func(q, want string) {
		t.Helper()
		if res := c.simpleQuery(q); res.err != nil || res.tag != want {
			t.Fatalf("%s: tag=%q err=%v, want tag %q", q, res.tag, res.err, want)
		}
	}

	mustTag(`CREATE SCHEMA app`, "CREATE SCHEMA")
	mustTag(`CREATE SCHEMA IF NOT EXISTS app`, "CREATE SCHEMA")
	mustTag(`SET search_path TO app, public`, "SET")

	res := c.simpleQuery(`SHOW search_path`)
	if res.err != nil || res.tag != "SHOW" || len(res.rows) != 1 || string(res.rows[0][0]) != "app, public" {
		t.Fatalf("SHOW search_path: %+v", res)
	}

	mustTag(`CREATE TABLE items (id INT PRIMARY KEY, name TEXT)`, "CREATE TABLE")
	if res := c.simpleQuery(`INSERT INTO items (id, name) VALUES (1, 'widget')`); res.err != nil {
		t.Fatalf("INSERT items: %v", res.err)
	}
	res = c.simpleQuery(`SELECT name FROM app.items WHERE id = 1`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "widget" {
		t.Fatalf("SELECT app.items: %+v", res)
	}

	mustTag(`DROP SCHEMA app CASCADE`, "DROP SCHEMA")
	mustTag(`DROP SCHEMA IF EXISTS app`, "DROP SCHEMA")
}
