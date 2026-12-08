package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"
)

func buildParsePayload(stmtName, sqlStr string, oids []uint32) []byte {
	var b []byte
	b = append(b, stmtName...)
	b = append(b, 0)
	b = append(b, sqlStr...)
	b = append(b, 0)
	b = binary.BigEndian.AppendUint16(b, uint16(len(oids)))
	for _, oid := range oids {
		b = binary.BigEndian.AppendUint32(b, oid)
	}
	return b
}

func buildBindPayload(portalName, stmtName string, paramFmts []int16, params [][]byte, resFmts []int16) []byte {
	var b []byte
	b = append(b, portalName...)
	b = append(b, 0)
	b = append(b, stmtName...)
	b = append(b, 0)
	b = binary.BigEndian.AppendUint16(b, uint16(len(paramFmts)))
	for _, f := range paramFmts {
		b = binary.BigEndian.AppendUint16(b, uint16(f))
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			b = binary.BigEndian.AppendUint32(b, 0xffffffff)
			continue
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(p)))
		b = append(b, p...)
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(resFmts)))
	for _, f := range resFmts {
		b = binary.BigEndian.AppendUint16(b, uint16(f))
	}
	return b
}

func buildExecutePayload(portalName string, maxRows int32) []byte {
	var b []byte
	b = append(b, portalName...)
	b = append(b, 0)
	b = binary.BigEndian.AppendUint32(b, uint32(maxRows))
	return b
}

func (c *pgClient) execExtended(tb testing.TB, stmtName string, paramFmts []int16, params [][]byte, resFmts []int16, maxRows int32) queryResult {
	tb.Helper()
	if err := c.writeMsg(msgBind, buildBindPayload("", stmtName, paramFmts, params, resFmts)); err != nil {
		tb.Fatalf("write Bind: %v", err)
	}
	if err := c.writeMsg(msgExecute, buildExecutePayload("", maxRows)); err != nil {
		tb.Fatalf("write Execute: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		tb.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		tb.Fatalf("flush: %v", err)
	}
	var res queryResult
	for {
		t, payload, err := c.readMsg()
		if err != nil {
			tb.Fatalf("readMsg: %v", err)
		}
		switch t {
		case respBindComplete, respPortalSuspended:
		case respRowDescription:
			res.cols = parseRowDescription(payload)
		case respDataRow:
			res.rows = append(res.rows, parseDataRow(payload))
		case respCommandComplete:
			tag, _, _ := readCString(payload, 0)
			res.tag = tag
		case respError:
			res.err = parseErrorPayload(payload)
		case respReadyForQuery:
			res.state = payload[0]
			return res
		}
	}
}

func (c *pgClient) parseStmt(tb testing.TB, stmtName, sqlStr string, oids []uint32) {
	tb.Helper()
	if err := c.writeMsg(msgParse, buildParsePayload(stmtName, sqlStr, oids)); err != nil {
		tb.Fatalf("write Parse: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		tb.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		tb.Fatalf("flush: %v", err)
	}
	for {
		t, payload, err := c.readMsg()
		if err != nil {
			tb.Fatalf("readMsg: %v", err)
		}
		switch t {
		case respParseComplete:
		case respError:
			tb.Fatalf("Parse(%q) failed: %v", sqlStr, parseErrorPayload(payload))
		case respReadyForQuery:
			return
		}
	}
}

func TestPGWireUnnamedPortalReuseSafety(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	res := c.simpleQuery(`CREATE TABLE t_reuse (id BIGINT PRIMARY KEY, tag TEXT, active BOOLEAN, score DOUBLE PRECISION, raw BYTEA) ENGINE=row`)
	if res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	for i := 1; i <= 10; i++ {
		q := fmt.Sprintf(`INSERT INTO t_reuse (id, tag, active, score, raw) VALUES (%d, 'tag-%d', %v, %f, '\x%02x%02x')`,
			i, i, i%2 == 0, float64(i)*1.5, i, i+1)
		if r := c.simpleQuery(q); r.err != nil {
			t.Fatalf("INSERT %d: %v", i, r.err)
		}
	}

	// Prepare statements with different param counts, types, and projection shapes (explicit + SELECT * + DML).
	c.parseStmt(t, "s3", `SELECT id, tag, active FROM t_reuse WHERE id >= $1 AND tag = $2 AND active = $3`, []uint32{OIDInt8, OIDText, OIDBool})
	c.parseStmt(t, "s1", `SELECT id, tag FROM t_reuse WHERE id = $1`, []uint32{OIDInt8})
	c.parseStmt(t, "sstar", `SELECT * FROM t_reuse WHERE id = $1`, []uint32{OIDInt8})
	c.parseStmt(t, "s0", `SELECT id FROM t_reuse WHERE id <= 3 ORDER BY id`, nil)
	c.parseStmt(t, "upd", `UPDATE t_reuse SET tag = $1 WHERE id = $2`, []uint32{OIDText, OIDInt8})

	// 1. 3 params (text format).
	r := c.execExtended(t, "s3", nil, [][]byte{[]byte("1"), []byte("tag-4"), []byte("true")}, nil, 0)
	if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "4" || string(r.rows[0][1]) != "tag-4" {
		t.Fatalf("s3 text failed: err=%v rows=%v", r.err, r.rows)
	}

	// 2. Shrink to 1 param (binary int8) reusing the same unnamed portal.
	var binID [8]byte
	binary.BigEndian.PutUint64(binID[:], 7)
	r = c.execExtended(t, "s1", []int16{FormatBinary}, [][]byte{binID[:]}, []int16{FormatBinary, FormatText}, 0)
	if r.err != nil || len(r.rows) != 1 {
		t.Fatalf("s1 binary failed: err=%v rows=%v", r.err, r.rows)
	}
	if gotID := int64(binary.BigEndian.Uint64(r.rows[0][0])); gotID != 7 {
		t.Fatalf("s1 binary id=%d, want 7", gotID)
	}
	if string(r.rows[0][1]) != "tag-7" {
		t.Fatalf("s1 text tag=%q, want tag-7", r.rows[0][1])
	}

	// 3. SELECT * (expands declared RowSchema columns: id, tag, active, score, raw).
	r = c.execExtended(t, "sstar", nil, [][]byte{[]byte("2")}, nil, 0)
	if r.err != nil || len(r.rows) != 1 || len(r.rows[0]) != 5 || string(r.rows[0][0]) != "2" || string(r.rows[0][1]) != "tag-2" {
		t.Fatalf("sstar failed: err=%v rows=%v", r.err, r.rows)
	}

	// 4. 0 params on unnamed portal.
	r = c.execExtended(t, "s0", nil, nil, nil, 0)
	if r.err != nil || len(r.rows) != 3 {
		t.Fatalf("s0 failed: err=%v rows=%d", r.err, len(r.rows))
	}

	// 5. Alternate with non-streamable DML on the same unnamed portal.
	r = c.execExtended(t, "upd", nil, [][]byte{[]byte("updated-7"), []byte("7")}, nil, 0)
	if r.err != nil || r.tag != "UPDATE 1" {
		t.Fatalf("upd failed: err=%v tag=%q", r.err, r.tag)
	}

	// 6. Back to streamable SELECT with binary param verifying update is visible.
	r = c.execExtended(t, "s1", []int16{FormatBinary}, [][]byte{binID[:]}, nil, 0)
	if r.err != nil || len(r.rows) != 1 || string(r.rows[0][1]) != "updated-7" {
		t.Fatalf("s1 post-update failed: err=%v rows=%v", r.err, r.rows)
	}

	// 7. Stream-eligible prepared statement inside explicit BEGIN transaction (tests p.materializeArgs fallback).
	if r := c.simpleQuery(`CREATE TABLE t_tx WITH (document_format = 'json')`); r.err != nil {
		t.Fatalf("CREATE TABLE t_tx: %v", r.err)
	}
	if r := c.simpleQuery(`INSERT INTO t_tx (id, tag) VALUES (6, 'tx-6')`); r.err != nil {
		t.Fatalf("INSERT t_tx: %v", r.err)
	}
	c.parseStmt(t, "stx", `SELECT id, tag FROM t_tx WHERE id = $1 AND tag = $2`, []uint32{OIDInt8, OIDText})
	if r := c.simpleQuery(`BEGIN`); r.err != nil {
		t.Fatalf("BEGIN: %v", r.err)
	}
	r = c.execExtended(t, "stx", nil, [][]byte{[]byte("6"), []byte("tx-6")}, nil, 0)
	if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "6" || string(r.rows[0][1]) != "tx-6" {
		t.Fatalf("stx inside tx failed: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`COMMIT`); r.err != nil {
		t.Fatalf("COMMIT: %v", r.err)
	}

	// 8. Stream-eligible prepared statement with maxRows > 0 (PortalSuspended + resume fallback).
	if err := c.writeMsg(msgBind, buildBindPayload("p_page", "s0", nil, nil, nil)); err != nil {
		t.Fatalf("write Bind p_page: %v", err)
	}
	if err := c.writeMsg(msgExecute, buildExecutePayload("p_page", 2)); err != nil {
		t.Fatalf("write Execute p_page #1: %v", err)
	}
	if err := c.writeMsg(msgExecute, buildExecutePayload("p_page", 2)); err != nil {
		t.Fatalf("write Execute p_page #2: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	var pagedRows [][][]byte
	sawSuspended := false
	for {
		msgType, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg paged: %v", err)
		}
		switch msgType {
		case respBindComplete:
		case respPortalSuspended:
			sawSuspended = true
		case respDataRow:
			pagedRows = append(pagedRows, parseDataRow(payload))
		case respCommandComplete:
		case respError:
			t.Fatalf("paged Execute error: %v", parseErrorPayload(payload))
		case respReadyForQuery:
			goto donePaged
		}
	}
donePaged:
	if !sawSuspended || len(pagedRows) != 3 {
		t.Fatalf("paged Execute: sawSuspended=%v rows=%d want true, 3", sawSuspended, len(pagedRows))
	}

	// 9. DDL schema-change safety: DROP + CREATE TABLE changing a column's type
	// from TEXT to BIGINT must invalidate the cached simple-projection plan.
	if r := c.simpleQuery(`DROP TABLE t_reuse`); r.err != nil {
		t.Fatalf("DROP TABLE: %v", r.err)
	}
	if r := c.simpleQuery(`CREATE TABLE t_reuse (id BIGINT PRIMARY KEY, tag BIGINT) ENGINE=row`); r.err != nil {
		t.Fatalf("re-CREATE TABLE: %v", r.err)
	}
	if r := c.simpleQuery(`INSERT INTO t_reuse (id, tag) VALUES (7, 999)`); r.err != nil {
		t.Fatalf("re-INSERT: %v", r.err)
	}
	r = c.execExtended(t, "s1", []int16{FormatBinary}, [][]byte{binID[:]}, nil, 0)
	if r.err == nil || !strings.Contains(r.err.Message, "cached plan must not change result type") {
		t.Fatalf("expected cached plan result type error after DDL type change, got err=%v", r.err)
	}
}

func TestParseIntAndBoolBytesEdgeCases(t *testing.T) {
	intCases := []struct {
		in      string
		bitSize int
		want    int64
		wantOK  bool
	}{
		{"0", 64, 0, true},
		{"-0", 64, 0, true},
		{"+42", 64, 42, true},
		{"  -123  ", 64, -123, true},
		{strconv.FormatInt(math.MaxInt64, 10), 64, math.MaxInt64, true},
		{strconv.FormatInt(math.MinInt64, 10), 64, math.MinInt64, true},
		{"9223372036854775808", 64, 0, false},
		{"-9223372036854775809", 64, 0, false},
		{strconv.FormatInt(math.MaxInt32, 10), 32, math.MaxInt32, true},
		{strconv.FormatInt(math.MinInt32, 10), 32, math.MinInt32, true},
		{"2147483648", 32, 0, false},
		{strconv.FormatInt(math.MaxInt16, 10), 16, math.MaxInt16, true},
		{strconv.FormatInt(math.MinInt16, 10), 16, math.MinInt16, true},
		{"32768", 16, 0, false},
		{"-32769", 16, 0, false},
		{"", 64, 0, false},
		{"-", 64, 0, false},
		{"12a", 64, 0, false},
	}
	for _, tc := range intCases {
		got, ok := parseIntBytes([]byte(tc.in), tc.bitSize)
		if ok != tc.wantOK || (ok && got != tc.want) {
			t.Fatalf("parseIntBytes(%q, %d) = (%d, %v), want (%d, %v)", tc.in, tc.bitSize, got, ok, tc.want, tc.wantOK)
		}
	}

	boolCases := []struct {
		in     string
		want   bool
		wantOK bool
	}{
		{"t", true, true},
		{"TRUE", true, true},
		{" yes ", true, true},
		{"on", true, true},
		{"1", true, true},
		{"f", false, true},
		{"False", false, true},
		{" NO ", false, true},
		{"off", false, true},
		{"0", false, true},
		{"maybe", false, false},
		{"", false, false},
	}
	for _, tc := range boolCases {
		got, ok := parsePGBoolBytes([]byte(tc.in))
		if ok != tc.wantOK || (ok && got != tc.want) {
			t.Fatalf("parsePGBoolBytes(%q) = (%v, %v), want (%v, %v)", tc.in, got, ok, tc.want, tc.wantOK)
		}
	}

	// Verify decodeParamValue preserves empty non-nil bytea and NULL cleanly.
	var arena []byte
	pv, arena, err := decodeParamValue([]byte{}, false, OIDBytea, FormatBinary, arena)
	if err != nil {
		t.Fatalf("decodeParamValue empty binary bytea: %v", err)
	}
	if pv.Val.Bytes == nil || len(pv.Val.Bytes) != 0 {
		t.Fatalf("expected non-nil empty bytea, got %#v", pv.Val.Bytes)
	}
	pv, arena, err = decodeParamValue([]byte(`\xdeadbeef`), false, OIDBytea, FormatText, arena)
	if err != nil {
		t.Fatalf("decodeParamValue hex bytea: %v", err)
	}
	if !bytes.Equal(pv.Val.Bytes, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("unexpected bytea %x", pv.Val.Bytes)
	}
}

func BenchmarkPGWirePointFastPath(b *testing.B) {
	env := startTestServer(b, Config{})
	c := dialPG(b, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE bench_pt (id BIGINT PRIMARY KEY, k BIGINT, val TEXT) ENGINE=row`); r.err != nil {
		b.Fatalf("CREATE TABLE: %v", r.err)
	}
	const nRows = 1024
	for i := 1; i <= nRows; i++ {
		q := fmt.Sprintf(`INSERT INTO bench_pt (id, k, val) VALUES (%d, %d, 'val-%06d')`, i, i*3, i)
		if r := c.simpleQuery(q); r.err != nil {
			b.Fatalf("INSERT %d: %v", i, r.err)
		}
	}

	c.parseStmt(b, "pt", `SELECT id, k, val FROM bench_pt WHERE id = $1`, []uint32{OIDInt8})

	var binID [8]byte
	paramFmts := []int16{FormatBinary}
	params := [][]byte{binID[:]}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := uint64(1 + i%nRows)
		binary.BigEndian.PutUint64(binID[:], id)
		res := c.execExtended(b, "pt", paramFmts, params, nil, 0)
		if res.err != nil || len(res.rows) != 1 {
			b.Fatalf("point query failed: err=%v rows=%d", res.err, len(res.rows))
		}
	}
}

func BenchmarkPGWireRange8FastPath(b *testing.B) {
	env := startTestServer(b, Config{})
	c := dialPG(b, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE bench_r8 (id BIGINT PRIMARY KEY, k BIGINT, val TEXT) ENGINE=row`); r.err != nil {
		b.Fatalf("CREATE TABLE: %v", r.err)
	}
	const nRows = 1024
	for i := 1; i <= nRows; i++ {
		q := fmt.Sprintf(`INSERT INTO bench_r8 (id, k, val) VALUES (%d, %d, 'val-%06d')`, i, i*3, i)
		if r := c.simpleQuery(q); r.err != nil {
			b.Fatalf("INSERT %d: %v", i, r.err)
		}
	}

	c.parseStmt(b, "r8", `SELECT id, k, val FROM bench_r8 WHERE id >= $1 AND id <= $2 ORDER BY id LIMIT 8`, []uint32{OIDInt8, OIDInt8})

	var startBuf, endBuf [8]byte
	paramFmts := []int16{FormatBinary, FormatBinary}
	params := [][]byte{startBuf[:], endBuf[:]}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := uint64(1 + (i*7)%(nRows-8))
		binary.BigEndian.PutUint64(startBuf[:], start)
		binary.BigEndian.PutUint64(endBuf[:], start+7)
		res := c.execExtended(b, "r8", paramFmts, params, nil, 0)
		if res.err != nil || len(res.rows) != 8 {
			b.Fatalf("range8 query failed: err=%v rows=%d", res.err, len(res.rows))
		}
	}
}

func BenchmarkPGWireRange128FastPath(b *testing.B) {
	env := startTestServer(b, Config{})
	c := dialPG(b, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE bench_r128 (id BIGINT PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL) ENGINE=row`); r.err != nil {
		b.Fatalf("CREATE TABLE: %v", r.err)
	}
	payloadHex := strings.Repeat("ab", 56) // 112-byte payload (~128 B row)
	const nRows = 2048
	for i := 1; i <= nRows; i++ {
		q := fmt.Sprintf(`INSERT INTO bench_r128 (id, bucket, payload) VALUES (%d, %d, '\x%s')`, i, i%64, payloadHex)
		if r := c.simpleQuery(q); r.err != nil {
			b.Fatalf("INSERT %d: %v", i, r.err)
		}
	}

	c.parseStmt(b, "r128", `SELECT id, bucket, payload FROM bench_r128 WHERE id >= $1 AND id < $2 ORDER BY id`, []uint32{OIDInt8, OIDInt8})

	var startBuf, endBuf [8]byte
	paramFmts := []int16{FormatBinary, FormatBinary}
	params := [][]byte{startBuf[:], endBuf[:]}
	resFmts := []int16{FormatBinary, FormatBinary, FormatBinary}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := uint64(1 + (i*17)%(nRows-128))
		binary.BigEndian.PutUint64(startBuf[:], start)
		binary.BigEndian.PutUint64(endBuf[:], start+128)
		res := c.execExtended(b, "r128", paramFmts, params, resFmts, 0)
		if res.err != nil || len(res.rows) != 128 {
			b.Fatalf("range128 query failed: err=%v rows=%d", res.err, len(res.rows))
		}
	}
}
