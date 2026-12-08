package pgwire

import "testing"

func TestPGWire_CreateDropTypeW6(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	mustTag := func(q, want string) {
		t.Helper()
		if res := c.simpleQuery(q); res.err != nil || res.tag != want {
			t.Fatalf("%s: tag=%q err=%v, want tag %q", q, res.tag, res.err, want)
		}
	}

	mustTag(`CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')`, "CREATE TYPE")
	mustTag(`CREATE TYPE pair AS (a INT, b TEXT)`, "CREATE TYPE")

	res := c.simpleQuery(`SELECT 'happy'::mood`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "happy" {
		t.Fatalf("SELECT 'happy'::mood: %+v", res)
	}

	if res := c.simpleQuery(`SELECT 'nope'::mood`); res.err == nil || res.err.Code != SQLStateInvalidTextRepr {
		t.Fatalf("invalid enum cast: got err=%v, want SQLSTATE %s", res.err, SQLStateInvalidTextRepr)
	}

	mustTag(`DROP TYPE mood, pair`, "DROP TYPE")
	if res := c.simpleQuery(`DROP TYPE mood`); res.err == nil || res.err.Code != SQLStateUndefinedObject {
		t.Fatalf("DROP TYPE missing: got err=%v, want SQLSTATE %s", res.err, SQLStateUndefinedObject)
	}
	mustTag(`DROP TYPE IF EXISTS mood`, "DROP TYPE")
}
