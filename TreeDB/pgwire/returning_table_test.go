package pgwire

import (
	"testing"
)

func TestPGWireDDLTypesReturningAndTableShorthand(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})

	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// 1. CREATE TABLE with PG DDL column types
	r := c.simpleQuery(`
		CREATE TABLE pg_orders (
			id SERIAL PRIMARY KEY,
			code NAME,
			amount NUMERIC(10, 2),
			created_on DATE,
			updated_at TIMESTAMPTZ,
			ref_oid OID
		)
	`)
	if r.err != nil {
		t.Fatalf("CREATE TABLE pg_orders error: %v", r.err)
	}

	// 2. Simple Query: INSERT ... RETURNING
	r = c.simpleQuery(`INSERT INTO pg_orders (code, amount, created_on, updated_at, ref_oid) VALUES ('ord1', 49.99, '2026-12-07', '2026-12-07T01:02:03Z', 1001) RETURNING id, code, amount`)
	if r.err != nil {
		t.Fatalf("INSERT RETURNING error: %v", r.err)
	}
	if r.tag != "INSERT 0 1" {
		t.Fatalf("INSERT RETURNING tag = %q, want INSERT 0 1", r.tag)
	}
	if len(r.rows) != 1 || len(r.rows[0]) != 3 || string(r.rows[0][0]) != "1" || string(r.rows[0][1]) != "ord1" {
		t.Fatalf("INSERT RETURNING rows = %q", r.rows)
	}

	// 3. Simple Query: UPDATE ... RETURNING
	r = c.simpleQuery(`UPDATE pg_orders SET amount = 59.5 WHERE id = 1 RETURNING id, amount`)
	if r.err != nil {
		t.Fatalf("UPDATE RETURNING error: %v", r.err)
	}
	if r.tag != "UPDATE 1" {
		t.Fatalf("UPDATE RETURNING tag = %q, want UPDATE 1", r.tag)
	}
	if len(r.rows) != 1 || string(r.rows[0][0]) != "1" || string(r.rows[0][1]) != "59.5" {
		t.Fatalf("UPDATE RETURNING rows = %q", r.rows)
	}

	// 4. Simple Query: TABLE <name> shorthand
	r = c.simpleQuery(`TABLE pg_orders`)
	if r.err != nil {
		t.Fatalf("TABLE pg_orders error: %v", r.err)
	}
	if r.tag != "SELECT 1" {
		t.Fatalf("TABLE pg_orders tag = %q, want SELECT 1", r.tag)
	}
	if len(r.rows) != 1 {
		t.Fatalf("TABLE pg_orders rows = %q, want 1 row", r.rows)
	}

	// 5. Simple Query: DELETE ... RETURNING
	r = c.simpleQuery(`DELETE FROM pg_orders WHERE id = 1 RETURNING id, code`)
	if r.err != nil {
		t.Fatalf("DELETE RETURNING error: %v", r.err)
	}
	if r.tag != "DELETE 1" {
		t.Fatalf("DELETE RETURNING tag = %q, want DELETE 1", r.tag)
	}
	if len(r.rows) != 1 || string(r.rows[0][0]) != "1" || string(r.rows[0][1]) != "ord1" {
		t.Fatalf("DELETE RETURNING rows = %q", r.rows)
	}

	// 6. Extended Query Protocol: Parse -> Bind -> Describe -> Execute on INSERT ... RETURNING
	c.writeParse("ins_ret", "INSERT INTO pg_orders (code, amount, created_on, updated_at, ref_oid) VALUES ($1, $2, $3, $4, $5) RETURNING id, code", nil)
	c.writeBind("p1", "ins_ret", nil, [][]byte{[]byte("ord2"), []byte("10.25"), []byte("2026-12-08"), []byte("2026-12-08T00:00:00Z"), []byte("2002")}, nil)
	c.writeDescribe('P', "p1")
	c.writeExecute("p1", 0)
	c.writeSync()

	var gotRowDesc, gotDataRow bool
	var gotTag string
	for {
		mt, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg extended INSERT RETURNING: %v", err)
		}
		switch mt {
		case 'T':
			gotRowDesc = true
		case 'D':
			gotDataRow = true
		case 'C':
			gotTag = string(body[:len(body)-1])
		case 'E':
			t.Fatalf("extended INSERT RETURNING error: %v", parseErrorPayload(body))
		case 'Z':
			goto doneExt
		}
	}
doneExt:
	if !gotRowDesc || !gotDataRow || gotTag != "INSERT 0 1" {
		t.Fatalf("extended INSERT RETURNING gotRowDesc=%v gotDataRow=%v tag=%q", gotRowDesc, gotDataRow, gotTag)
	}
}

func TestPGWireDocumentReturningStarExtendedProtocol(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document"})

	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	r := c.simpleQuery(`CREATE TABLE docs ENGINE = document`)
	if r.err != nil {
		t.Fatalf("CREATE TABLE docs error: %v", r.err)
	}

	// Extended query protocol Parse -> Bind -> Describe -> Execute on schemaless document INSERT ... RETURNING *
	c.writeParse("doc_ins_star", "INSERT INTO docs (_id, v, w) VALUES ($1, $2, $3) RETURNING *", nil)
	c.writeBind("p_doc", "doc_ins_star", nil, [][]byte{[]byte("one"), []byte("3"), []byte("4")}, nil)
	c.writeDescribe('P', "p_doc")
	c.writeExecute("p_doc", 0)
	c.writeSync()

	var descCols int
	var rowCols int
	var gotTag string
	for {
		mt, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg extended doc RETURNING *: %v", err)
		}
		switch mt {
		case 'T':
			if len(body) >= 2 {
				descCols = int(body[0])<<8 | int(body[1])
			}
		case 'D':
			if len(body) >= 2 {
				rowCols = int(body[0])<<8 | int(body[1])
			}
		case 'C':
			gotTag = string(body[:len(body)-1])
		case 'E':
			t.Fatalf("extended doc RETURNING * error: %v", parseErrorPayload(body))
		case 'Z':
			goto doneDoc
		}
	}
doneDoc:
	if descCols != 2 || rowCols != 2 || gotTag != "INSERT 0 1" {
		t.Fatalf("extended doc RETURNING * descCols=%d rowCols=%d tag=%q, want 2/2/'INSERT 0 1'", descCols, rowCols, gotTag)
	}
}
