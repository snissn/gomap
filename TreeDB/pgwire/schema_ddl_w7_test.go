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

	// Extended-protocol SET search_path and SHOW search_path must forward to SQL.
	mustTag(`CREATE SCHEMA ext_app`, "CREATE SCHEMA")
	mustTag(`CREATE TABLE ext_app.widgets (id INT PRIMARY KEY, label TEXT)`, "CREATE TABLE")
	if res := c.simpleQuery(`INSERT INTO ext_app.widgets (id, label) VALUES (1, 'bolt')`); res.err != nil {
		t.Fatalf("INSERT ext_app.widgets: %v", res.err)
	}

	c.writeParse("w7_set_sp", `SET search_path TO ext_app`, nil)
	c.writeBind("", "w7_set_sp", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()
	if r := c.readUntilReady(t); r.err != nil || r.tag != "SET" {
		t.Fatalf("extended SET search_path: tag=%q err=%v", r.tag, r.err)
	}

	c.writeParse("w7_show_sp", `SHOW search_path`, nil)
	c.writeDescribe('S', "w7_show_sp")
	c.writeBind("", "w7_show_sp", nil, nil, []int16{FormatText})
	c.writeExecute("", 0)
	c.writeSync()
	if r := c.readUntilReady(t); r.err != nil || r.tag != "SHOW" || len(r.rows) != 1 || string(r.rows[0][0]) != "ext_app" {
		t.Fatalf("extended SHOW search_path: %+v", r)
	}

	c.writeParse("w7_sel_sp", `SELECT label FROM widgets WHERE id = 1`, nil)
	c.writeBind("", "w7_sel_sp", nil, nil, []int16{FormatText})
	c.writeExecute("", 0)
	c.writeSync()
	if r := c.readUntilReady(t); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "bolt" {
		t.Fatalf("extended SELECT under search_path: %+v", r)
	}

	mustTag(`DROP SCHEMA ext_app CASCADE`, "DROP SCHEMA")
}
