package pgwire

import (
	"testing"
)

func TestPGWire_ArrayColumnsOIDsAndCopyFailClosedW6(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		`CREATE TABLE arr_wire (id INT PRIMARY KEY, i4 INT[], txt TEXT[], bin BYTEA[], f8 FLOAT8[], b BOOL[])`,
		`INSERT INTO arr_wire (id, i4, txt, bin, f8, b) VALUES (1, '{1,2}', '{"a","b c"}', ARRAY['\xdeadbeef'::bytea], '{1.5,2.5}', '{t,f}')`,
	} {
		res := c.simpleQuery(q)
		if res.err != nil {
			t.Fatalf("%s: %+v", q, res.err)
		}
	}

	res := c.simpleQuery(`SELECT i4, txt, bin, f8, b FROM arr_wire WHERE id = 1`)
	if res.err != nil {
		t.Fatalf("SELECT arr_wire: %+v", res.err)
	}
	wantOIDs := []uint32{OIDInt4Array, OIDTextArray, OIDByteaArray, OIDFloat8Array, OIDBoolArray}
	if len(res.cols) != len(wantOIDs) {
		t.Fatalf("cols len = %d, want %d", len(res.cols), len(wantOIDs))
	}
	for i, want := range wantOIDs {
		if res.cols[i].OID != want {
			t.Fatalf("col[%d] (%s) OID = %d, want %d", i, res.cols[i].Name, res.cols[i].OID, want)
		}
	}
	if len(res.rows) != 1 || len(res.rows[0]) != 5 {
		t.Fatalf("unexpected rows: %+v", res.rows)
	}
	wantVals := []string{`{1,2}`, `{a,"b c"}`, `{"\\xdeadbeef"}`, `{1.5,2.5}`, `{true,false}`}
	for i, want := range wantVals {
		if got := string(res.rows[0][i]); got != want {
			t.Fatalf("row[0][%d] = %q, want %q", i, got, want)
		}
	}

	// COPY TEXT targeting an array column must fail closed (never accept raw JSON ["bad"] into INT[]).
	_, pgErr, _ := runCopyInFrames(t, c, `COPY arr_wire (id, i4) FROM STDIN`, [][]byte{
		[]byte("2\t[\"bad\"]\n"),
	})
	if pgErr == nil {
		t.Fatalf("expected COPY TEXT error on array column i4, got nil")
	}
	if pgErr.Code != SQLStateFeatureNotSupported {
		t.Fatalf("COPY TEXT array error SQLSTATE = %q (msg=%q), want %q", pgErr.Code, pgErr.Message, SQLStateFeatureNotSupported)
	}
}
