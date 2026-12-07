package pgwire

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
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

func TestPGWireTypedColumnReturningStarExtendedProtocol(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open command-wal backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	srv := New(mgr, Config{DefaultEngine: "column"})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("srv.Listen: %v", err)
	}
	t.Cleanup(func() {
		_ = srv.Close()
		_ = mgr.Close()
		_ = d.Close()
	})
	go func() { _ = srv.Serve(ln) }()

	c := dialPG(t, "tcp", ln.Addr().String(), false)
	defer c.close()

	r := c.simpleQuery(`CREATE TABLE typed_col (v BIGINT, w TEXT, z BIGINT) ENGINE = column`)
	if r.err != nil {
		t.Fatalf("CREATE TABLE typed_col error: %v", r.err)
	}

	// Extended query protocol Parse -> Bind -> Describe -> Execute on ENGINE = column INSERT ... RETURNING *
	c.writeParse("col_ins_star", "INSERT INTO typed_col (_id, v, w, z) VALUES ($1, $2, $3, $4) RETURNING *", []uint32{OIDText, OIDInt8, OIDText, OIDInt8})
	c.writeBind("p_col", "col_ins_star", nil, [][]byte{[]byte("one"), []byte("3"), []byte("four"), []byte("5")}, nil)
	c.writeDescribe('P', "p_col")
	c.writeExecute("p_col", 0)
	c.writeSync()

	var descCols int
	var rowCols int
	var gotTag string
	for {
		mt, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg extended column RETURNING *: %v", err)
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
			t.Fatalf("extended column RETURNING * error: %v", parseErrorPayload(body))
		case 'Z':
			goto doneCol
		}
	}
doneCol:
	if descCols != 3 || rowCols != 3 || gotTag != "INSERT 0 1" {
		t.Fatalf("extended column RETURNING * descCols=%d rowCols=%d tag=%q, want 3/3/'INSERT 0 1'", descCols, rowCols, gotTag)
	}
}

func TestPGWireReturningParamOIDAndBinaryFormat(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})

	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	r := c.simpleQuery(`CREATE TABLE ret_param_t (v TEXT)`)
	if r.err != nil {
		t.Fatalf("CREATE TABLE ret_param_t error: %v", r.err)
	}

	// Extended query protocol: INSERT ... RETURNING $1 with explicit OIDBool and FormatBinary result.
	c.writeParse("ins_param_bool", "INSERT INTO ret_param_t (v) VALUES ('z') RETURNING $1", []uint32{OIDBool})
	c.writeBind("p_bool", "ins_param_bool", []int16{FormatText}, [][]byte{[]byte("true")}, []int16{FormatBinary})
	c.writeDescribe('P', "p_bool")
	c.writeExecute("p_bool", 0)
	c.writeSync()

	var advertisedOID uint32
	var cellBytes []byte
	var gotTag string
	for {
		mt, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg extended RETURNING $1: %v", err)
		}
		switch mt {
		case 'T':
			// Parse RowDescription: int16 numCols, then cstring name, int32 tableOID, int16 attrNum, int32 typeOID
			if len(body) > 2 {
				off := 2
				for off < len(body) && body[off] != 0 {
					off++
				}
				off++    // NUL
				off += 6 // tableOID (4) + attrNum (2)
				if off+4 <= len(body) {
					advertisedOID = uint32(body[off])<<24 | uint32(body[off+1])<<16 | uint32(body[off+2])<<8 | uint32(body[off+3])
				}
			}
		case 'D':
			// Parse DataRow: int16 numCols (2), int32 len (4), payload
			if len(body) >= 6 {
				cellLen := int(int32(uint32(body[2])<<24 | uint32(body[3])<<16 | uint32(body[4])<<8 | uint32(body[5])))
				if cellLen >= 0 && 6+cellLen <= len(body) {
					cellBytes = append([]byte(nil), body[6:6+cellLen]...)
				}
			}
		case 'C':
			gotTag = string(body[:len(body)-1])
		case 'E':
			t.Fatalf("extended RETURNING $1 error: %v", parseErrorPayload(body))
		case 'Z':
			goto doneParam
		}
	}
doneParam:
	if advertisedOID != OIDBool {
		t.Fatalf("advertised OID = %d, want OIDBool (%d)", advertisedOID, OIDBool)
	}
	if len(cellBytes) != 1 || cellBytes[0] != 1 {
		t.Fatalf("binary bool cell = %x, want 01", cellBytes)
	}
	if gotTag != "INSERT 0 1" {
		t.Fatalf("tag = %q, want INSERT 0 1", gotTag)
	}
}

func TestPGWireReturningInferredParamOID(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})

	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	r := c.simpleQuery(`CREATE TABLE rinf (id INT PRIMARY KEY, v BOOL)`)
	if r.err != nil {
		t.Fatalf("CREATE TABLE rinf error: %v", r.err)
	}

	// Extended query protocol: Parse omits parameter OIDs; RETURNING v = $1 must infer OIDBool for $1.
	c.writeParse("ins_infer_bool", "INSERT INTO rinf (id, v) VALUES (1, true) RETURNING v = $1", nil)
	c.writeBind("p_inf", "ins_infer_bool", nil, [][]byte{[]byte("true")}, nil)
	c.writeDescribe('P', "p_inf")
	c.writeExecute("p_inf", 0)
	c.writeSync()

	var cell string
	var gotTag string
	for {
		mt, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg extended RETURNING v = $1: %v", err)
		}
		switch mt {
		case 'D':
			if len(body) >= 6 {
				cellLen := int(int32(uint32(body[2])<<24 | uint32(body[3])<<16 | uint32(body[4])<<8 | uint32(body[5])))
				if cellLen >= 0 && 6+cellLen <= len(body) {
					cell = string(body[6 : 6+cellLen])
				}
			}
		case 'C':
			gotTag = string(body[:len(body)-1])
		case 'E':
			t.Fatalf("extended RETURNING v = $1 error: %v", parseErrorPayload(body))
		case 'Z':
			goto doneInf
		}
	}
doneInf:
	if cell != "t" || gotTag != "INSERT 0 1" {
		t.Fatalf("extended RETURNING v = $1 got cell=%q tag=%q, want 't'/'INSERT 0 1'", cell, gotTag)
	}
}
