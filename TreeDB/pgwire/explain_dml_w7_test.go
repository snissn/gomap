package pgwire

import (
	"encoding/binary"
	"strings"
	"testing"
)

func TestPGWire_ExplainDMLExtendedProtocolDescribe(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	res := c.simpleQuery(`CREATE TABLE items (id INT PRIMARY KEY, v TEXT)`)
	if res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	res = c.simpleQuery(`INSERT INTO items (id, v) VALUES (1, 'one')`)
	if res.err != nil {
		t.Fatalf("INSERT: %v", res.err)
	}

	// Extended protocol Parse + Describe on parameterized EXPLAIN UPDATE.
	c.writeParse("exp_upd", "EXPLAIN (COSTS OFF) UPDATE items SET v = $1 WHERE id = $2", nil)
	c.writeDescribe('S', "exp_upd")
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("expected ParameterDescription, got %q err=%v", typ, err)
	}
	if len(payload) < 10 || binary.BigEndian.Uint16(payload[:2]) != 2 {
		t.Fatalf("expected 2 parameters in ParameterDescription, got %x", payload)
	}
	p1OID := binary.BigEndian.Uint32(payload[2:6])
	p2OID := binary.BigEndian.Uint32(payload[6:10])
	if p1OID != OIDText || (p2OID != OIDInt4 && p2OID != OIDInt8) {
		t.Fatalf("unexpected param OIDs: (%d, %d), want (OIDText=%d, OIDInt4/8)", p1OID, p2OID, OIDText)
	}

	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q err=%v", typ, err)
	}
	cols := parseRowDescription(payload)
	if len(cols) != 1 || cols[0].Name != "QUERY PLAN" || cols[0].OID != OIDText {
		t.Fatalf("Describe('S') cols = %+v, want [{Name:QUERY PLAN OID:%d}]", cols, OIDText)
	}
	expectReady(t, c, 'I')

	// Bind + Execute with text params and verify ModifyTable plan returned without mutating.
	c.writeBind("", "exp_upd", nil, [][]byte{[]byte("mutated"), []byte("1")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respBindComplete)
	var lines []string
	for {
		typ, payload, err = c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		if typ == respDataRow {
			row := parseDataRow(payload)
			if len(row) != 1 {
				t.Fatalf("DataRow len = %d, want 1", len(row))
			}
			lines = append(lines, string(row[0]))
			continue
		}
		if typ == respCommandComplete {
			tag := strings.TrimSuffix(string(payload), "\x00")
			if tag != "EXPLAIN" {
				t.Fatalf("CommandComplete tag = %q, want EXPLAIN", tag)
			}
			break
		}
		t.Fatalf("unexpected message %q", typ)
	}
	expectReady(t, c, 'I')

	planText := strings.Join(lines, "\n")
	if !strings.Contains(planText, "ModifyTable (Update) on items") {
		t.Fatalf("unexpected EXPLAIN UPDATE plan:\n%s", planText)
	}

	// Verify row was not mutated.
	check := c.simpleQuery(`SELECT v FROM items WHERE id = 1`)
	if check.err != nil || len(check.rows) != 1 || string(check.rows[0][0]) != "one" {
		t.Fatalf("EXPLAIN UPDATE mutated row: rows=%v err=%v", check.rows, check.err)
	}
}
