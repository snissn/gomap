package pgwire

import (
	"bytes"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestPGWire_DecodeParamTextIntWidthBounds(t *testing.T) {
	// OIDInt2 boundaries
	if v, err := decodeParamText([]byte("32767"), OIDInt2); err != nil || v != int64(32767) {
		t.Fatalf("OIDInt2 32767: got (%v, %v), want (int64(32767), nil)", v, err)
	}
	if v, err := decodeParamText([]byte("-32768"), OIDInt2); err != nil || v != int64(-32768) {
		t.Fatalf("OIDInt2 -32768: got (%v, %v), want (int64(-32768), nil)", v, err)
	}
	if _, err := decodeParamText([]byte("32768"), OIDInt2); err == nil {
		t.Fatalf("OIDInt2 32768: expected overflow error, got nil")
	}

	// OIDInt4 boundaries
	if v, err := decodeParamText([]byte("2147483647"), OIDInt4); err != nil || v != int64(2147483647) {
		t.Fatalf("OIDInt4 2147483647: got (%v, %v), want (int64(2147483647), nil)", v, err)
	}
	if _, err := decodeParamText([]byte("2147483648"), OIDInt4); err == nil {
		t.Fatalf("OIDInt4 2147483648: expected overflow error, got nil")
	}

	// Wire-level Bind rejection for OIDInt2 with "32768" and acceptance for "32767".
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE int_width_t (id bigint NOT NULL PRIMARY KEY)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	c.writeParse("s_int2", "INSERT INTO int_width_t (id) VALUES ($1)", []uint32{OIDInt2})
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectReady(t, c, 'I')

	// Out of range for int2 -> 22P02
	c.writeBind("", "s_int2", []int16{FormatText}, [][]byte{[]byte("32768")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse for int2 overflow, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("expected 22P02 for int2 overflow, got %+v", pgErr)
	}
	expectReady(t, c, 'I')

	// In range boundary 32767 -> succeeds
	c.writeBind("", "s_int2", []int16{FormatText}, [][]byte{[]byte("32767")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectReady(t, c, 'I')
}

func TestPGWire_CopyNoMidStreamVisibilityAndAtomicLimit(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c1 := dialPG(t, "tcp", env.addr, false)
	defer c1.close()
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()

	if res := c1.simpleQuery(`CREATE TABLE cp_atomic (id bigint NOT NULL PRIMARY KEY, name text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// Stream 4,100 rows without CopyDone yet; another session must see 0 rows.
	_ = c1.writeMsg(msgQuery, append([]byte("COPY cp_atomic FROM STDIN (FORMAT text)"), 0))
	_ = c1.w.Flush()
	expectMsg(t, c1, respCopyInResponse)

	var buf bytes.Buffer
	for i := 0; i < 4100; i++ {
		fmt.Fprintf(&buf, "%d\trow_%d\n", i, i)
	}
	_ = c1.writeMsg(msgCopyData, buf.Bytes())
	_ = c1.w.Flush()

	// Concurrent observer must not see any uncommitted rows.
	res := c2.simpleQuery("SELECT COUNT(*) FROM cp_atomic")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected 0 visible rows before CopyDone, got %+v", res)
	}

	// Abort with CopyFail -> still 0 rows.
	_ = c1.writeMsg(msgCopyFail, append([]byte("abort mid-stream"), 0))
	_ = c1.w.Flush()
	typ, payload, err := c1.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on CopyFail, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateQueryCanceled {
		t.Fatalf("expected 57014 on CopyFail, got %+v", pgErr)
	}
	expectReady(t, c1, 'I')

	res = c2.simpleQuery("SELECT COUNT(*) FROM cp_atomic")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected 0 rows after CopyFail, got %+v", res)
	}

	// Enforce copyMaxAtomicRows fail-closed before publishing any rows.
	origLimit := copyMaxAtomicRows
	copyMaxAtomicRows = 5
	defer func() { copyMaxAtomicRows = origLimit }()

	_ = c1.writeMsg(msgQuery, append([]byte("COPY cp_atomic FROM STDIN (FORMAT text)"), 0))
	_ = c1.w.Flush()
	expectMsg(t, c1, respCopyInResponse)

	buf.Reset()
	for i := 0; i < 6; i++ {
		fmt.Fprintf(&buf, "%d\tover_%d\n", i, i)
	}
	_ = c1.writeMsg(msgCopyData, buf.Bytes())
	_ = c1.writeMsg(msgCopyDone, nil)
	_ = c1.w.Flush()

	typ, payload, err = c1.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on limit exceeded, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateProgramLimitExceeded {
		t.Fatalf("expected 54000 on limit exceeded, got %+v", pgErr)
	}
	expectReady(t, c1, 'I')

	res = c2.simpleQuery("SELECT COUNT(*) FROM cp_atomic")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected 0 rows after limit failure, got %+v", res)
	}
}

func TestPGWire_CopyReportsErrorBeforeCopyDone(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp_err_imm (id bigint NOT NULL PRIMARY KEY, name text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// Extended COPY: send invalid row and flush WITHOUT sending CopyDone.
	// Server must send ErrorResponse immediately instead of deadlocking in drainToEnd.
	c.writeParse("s_copy", "COPY cp_err_imm FROM STDIN (FORMAT text)", nil)
	c.writeBind("", "s_copy", nil, nil, nil)
	c.writeExecute("", 0)
	_ = c.writeMsg(msgFlush, nil)
	_ = c.w.Flush()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respCopyInResponse)

	_ = c.writeMsg(msgCopyData, []byte("not_an_int\tbad\n"))
	_ = c.w.Flush()

	_ = c.nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	typ, payload, err := c.readMsg()
	_ = c.nc.SetReadDeadline(time.Time{})
	if err != nil || typ != respError {
		t.Fatalf("expected immediate ErrorResponse before CopyDone, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("expected 22P02, got %+v", pgErr)
	}

	// Now send Sync to recover extended cycle.
	c.writeSync()
	expectReady(t, c, 'I')

	// Connection remains healthy.
	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_err_imm"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected healthy conn and 0 rows, got %+v", res)
	}

	// Simple COPY with pipelined trailing CopyData + CopyDone after bad row.
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_err_imm FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)

	_ = c.writeMsg(msgCopyData, []byte("bad_int\trow1\n"))
	_ = c.writeMsg(msgCopyData, []byte("2\trow2\n"))
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	typ, _, err = c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on simple bad COPY, got typ=%q err=%v", typ, err)
	}
	expectReady(t, c, 'I')

	// Trailing pipelined CopyData + CopyDone must be discarded cleanly.
	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_err_imm"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected healthy conn after pipelined simple COPY error, got %+v", res)
	}
}

func TestPGWire_CopyBinaryRequiresTrailerAndCopyDone(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp_bin_strict (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// 1. Binary packet missing the -1 trailer, followed by CopyDone -> must fail.
	fullPkt := buildCopyBinaryPacket(1, 1, 8, 16)
	noTrailer := fullPkt[:len(fullPkt)-2] // strip trailing int16(-1)
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_bin_strict FROM STDIN (FORMAT binary)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	_ = c.writeMsg(msgCopyData, noTrailer)
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse for missing binary trailer, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateProtocolViolation {
		t.Fatalf("expected 08P01 for missing binary trailer, got %+v", pgErr)
	}
	expectReady(t, c, 'I')

	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_bin_strict"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected 0 rows after missing trailer, got %+v", res)
	}

	// 2. Valid binary trailer followed by transport EOF (CloseWrite) WITHOUT CopyDone -> must abort.
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()
	_ = c2.writeMsg(msgQuery, append([]byte("COPY cp_bin_strict FROM STDIN (FORMAT binary)"), 0))
	_ = c2.w.Flush()
	expectMsg(t, c2, respCopyInResponse)
	_ = c2.writeMsg(msgCopyData, fullPkt)
	_ = c2.w.Flush()
	if tc, ok := c2.nc.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
	} else {
		c2.close()
	}
	// Read server's error/close so server finishes processing the aborted COPY.
	_, _, _ = c2.readMsg()

	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_bin_strict"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected 0 rows after EOF without CopyDone, got %+v", res)
	}
}

func TestPGWire_CopyTextRecordSizeBoundAcrossFrames(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row", MaxFrameBytes: 256})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp_bound (id bigint NOT NULL PRIMARY KEY, val text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// Multi-frame record within limit succeeds.
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_bound FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	_ = c.writeMsg(msgCopyData, []byte("1\thello_"))
	_ = c.writeMsg(msgCopyData, []byte("world\n\\.\n"))
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()
	expectCommandComplete(t, c, "COPY 1")
	expectReady(t, c, 'I')

	// Multi-frame record exceeding MaxFrameBytes (256) fails closed with 54000.
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_bound FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	chunk := strings.Repeat("a", 100)
	_ = c.writeMsg(msgCopyData, []byte("2\t"+chunk))
	_ = c.writeMsg(msgCopyData, []byte(chunk))
	_ = c.writeMsg(msgCopyData, []byte(chunk+"\n"))
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse for oversized text COPY record, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateProgramLimitExceeded {
		t.Fatalf("expected 54000, got %+v", pgErr)
	}
	expectReady(t, c, 'I')
}

func TestPGWire_MapErrorCommitAmbiguous(t *testing.T) {
	pgErr := MapError(&collections.CommitAmbiguousError{Operation: "insert", Err: fmt.Errorf("vector maintenance failed")})
	if pgErr == nil || pgErr.Code != SQLStateInternalError || !strings.Contains(strings.ToLower(pgErr.Message), "ambiguous") {
		t.Fatalf("expected explicit ambiguous commit error, got %+v", pgErr)
	}
}

func TestPGWire_SingleListenerContract(t *testing.T) {
	srv := New(nil, Config{})
	defer srv.Close()

	ln1, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("first Listen: %v", err)
	}
	if ln2, err := srv.Listen("tcp", "127.0.0.1:0"); err == nil {
		_ = ln2.Close()
		t.Fatalf("expected second Listen to fail")
	}

	otherLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer otherLn.Close()
	if err := srv.Serve(otherLn); err == nil {
		t.Fatalf("expected Serve with different listener to fail")
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln1)
	}()
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve returned error after Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Serve did not unblock after Close")
	}
}

func TestPGWire_SkipUntilSyncDiscardsSimpleQuery(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE skip_q (id bigint NOT NULL PRIMARY KEY)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// Send failing Parse, then a simple Query INSERT BEFORE Sync, then Sync.
	c.writeParse("bad", "SELECT FROM ???", nil)
	_ = c.writeMsg(msgQuery, append([]byte("INSERT INTO skip_q (id) VALUES (1)"), 0))
	c.writeSync()

	typ, _, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse from bad Parse, got typ=%q err=%v", typ, err)
	}
	// The simple Query must have been discarded; next message must be ReadyForQuery from Sync.
	expectReady(t, c, 'I')

	res := c.simpleQuery("SELECT COUNT(*) FROM skip_q")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected discarded Query to leave 0 rows, got %+v", res)
	}
}

func TestPGWire_PortalLifecycleAndExhaustedPortal(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if _, err := env.mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "portal_t",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if res := c.simpleQuery(`INSERT INTO portal_t (_id, id) VALUES ('1', 1)`); res.err != nil {
		t.Fatalf("INSERT 1: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO portal_t (_id, id) VALUES ('2', 2)`); res.err != nil {
		t.Fatalf("INSERT 2: %v", res.err)
	}

	// Prepare statements.
	c.writeParse("s_one", "SELECT id FROM portal_t WHERE id = 1", nil)
	c.writeParse("s_all", "SELECT id FROM portal_t ORDER BY id", nil)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respParseComplete)
	expectReady(t, c, 'I')

	// 1. Exhausted named portal must NOT restart on second Execute before Sync.
	c.writeBind("p_one", "s_one", nil, nil, nil)
	c.writeExecute("p_one", 0)
	c.writeExecute("p_one", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respDataRow)
	expectCommandComplete(t, c, "SELECT 1")
	expectCommandComplete(t, c, "SELECT 0")
	expectReady(t, c, 'I')

	// 2. Outside BEGIN, Sync closes suspended portals (prepared statements remain).
	c.writeBind("p_impl", "s_all", nil, nil, nil)
	c.writeExecute("p_impl", 1)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respDataRow)
	expectMsg(t, c, respPortalSuspended)
	expectReady(t, c, 'I')

	// Executing p_impl after Sync outside BEGIN must fail with 42704.
	c.writeExecute("p_impl", 0)
	c.writeSync()
	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse for closed portal after Sync, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateUndefinedObject {
		t.Fatalf("expected 42704 for closed portal, got %+v", pgErr)
	}
	expectReady(t, c, 'I')

	// 3. Inside BEGIN READ ONLY, suspended portal IS preserved across Sync, and closed on COMMIT.
	if res := c.simpleQuery("BEGIN READ ONLY"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN READ ONLY: %+v", res)
	}
	c.writeBind("p_tx", "s_all", nil, nil, nil)
	c.writeExecute("p_tx", 1)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respDataRow)
	expectMsg(t, c, respPortalSuspended)
	expectReady(t, c, 'T')

	// Resume p_tx after Sync inside BEGIN -> succeeds and fetches row 2.
	c.writeExecute("p_tx", 0)
	c.writeSync()
	expectMsg(t, c, respDataRow)
	expectCommandComplete(t, c, "SELECT 2")
	expectReady(t, c, 'T')

	// COMMIT closes p_tx; prepared statement s_one still exists.
	if res := c.simpleQuery("COMMIT"); res.err != nil || res.state != 'I' {
		t.Fatalf("COMMIT: %+v", res)
	}
	c.writeExecute("p_tx", 0)
	c.writeSync()
	typ, payload, err = c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse for portal after COMMIT, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateUndefinedObject {
		t.Fatalf("expected 42704 for portal after COMMIT, got %+v", pgErr)
	}
	expectReady(t, c, 'I')

	// Prepared statement s_one survived both implicit Sync and explicit COMMIT.
	c.writeBind("", "s_one", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respDataRow)
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
}

func TestPGWire_ExtendedImplicitTxRollbackOnUnsupportedMsgAndCopy(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if _, err := env.mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "ext_atomic",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// 1. Staged extended INSERT followed by unsupported frontend message before Sync -> rolls back.
	c.writeParse("ins", `INSERT INTO ext_atomic (_id, v) VALUES ($1, $2)`, []uint32{OIDText, OIDInt8})
	c.writeBind("", "ins", []int16{FormatText}, [][]byte{[]byte("k1"), []byte("10")}, nil)
	c.writeExecute("", 0)
	// Send unsupported message type 'Z' before Sync.
	_ = c.writeMsg('Z', nil)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse for unsupported msg, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateProtocolViolation {
		t.Fatalf("expected 08P01, got %+v", pgErr)
	}
	// ReadyForQuery arrives only once at Sync (not prematurely before Sync).
	expectReady(t, c, 'I')

	if res := c.simpleQuery("SELECT COUNT(*) FROM ext_atomic"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected staged INSERT rolled back after unsupported msg, got %+v", res)
	}

	// 2. Pipelined extended INSERT + unsupported COPY FORMAT csv before Sync -> rolls back INSERT.
	c.writeBind("", "ins", []int16{FormatText}, [][]byte{[]byte("k2"), []byte("20")}, nil)
	c.writeExecute("", 0)
	c.writeParse("bad_copy", "COPY ext_atomic (_id, v) FROM STDIN (FORMAT csv)", nil)
	c.writeBind("", "bad_copy", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse for pipelined COPY, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateFeatureNotSupported {
		t.Fatalf("expected 0A000, got %+v", pgErr)
	}
	expectReady(t, c, 'I')

	if res := c.simpleQuery("SELECT COUNT(*) FROM ext_atomic"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected staged INSERT rolled back after pipelined COPY error, got %+v", res)
	}
}

func TestPGWire_RewriteDefaultEngineTrailingLineComment(t *testing.T) {
	ch := &connHandler{srv: &Server{cfg: Config{DefaultEngine: "column"}}}
	got := ch.rewriteCreateTableDefaultEngine("CREATE TABLE t (id BIGINT PRIMARY KEY) -- trailing comment")
	if !strings.Contains(got, "-- trailing comment\n ENGINE = column ") {
		t.Fatalf("expected newline before injected ENGINE clause, got %q", got)
	}
	stmt, err := tdbsql.Parse(got)
	if err != nil {
		t.Fatalf("rewritten CREATE TABLE failed to parse: %v (sql=%q)", err, got)
	}
	ct, ok := stmt.(*tdbsql.CreateTableStmt)
	if !ok || !strings.EqualFold(ct.Engine, "column") {
		t.Fatalf("expected CreateTableStmt with Engine=column, got %T (%+v)", stmt, stmt)
	}
}

func TestPGWire_PreparedStatementSchemaDriftRejected(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery("CREATE TABLE r_drift (id BIGINT PRIMARY KEY, n BIGINT)"); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery("INSERT INTO r_drift (id, n) VALUES (1, 42)"); res.err != nil {
		t.Fatalf("INSERT: %v", res.err)
	}

	// Prepare SELECT n FROM r_drift while n is BIGINT.
	c.writeParse("s_drift", "SELECT n FROM r_drift", nil)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectReady(t, c, 'I')

	// Drop and recreate r_drift with n TEXT.
	if res := c.simpleQuery("DROP TABLE r_drift"); res.err != nil {
		t.Fatalf("DROP TABLE: %v", res.err)
	}
	if res := c.simpleQuery("CREATE TABLE r_drift (id BIGINT PRIMARY KEY, n TEXT)"); res.err != nil {
		t.Fatalf("recreate TABLE: %v", res.err)
	}
	if res := c.simpleQuery("INSERT INTO r_drift (id, n) VALUES (1, 'hello')"); res.err != nil {
		t.Fatalf("INSERT text: %v", res.err)
	}

	// Execute the cached statement in binary format: must fail with 0A000 instead of
	// emitting raw text bytes under the stale BIGINT OID.
	c.writeBind("", "s_drift", nil, nil, []int16{FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on schema drift, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateFeatureNotSupported {
		t.Fatalf("expected SQLSTATE 0A000, got %+v", pgErr)
	}
	expectReady(t, c, 'I')
}

func TestPGWire_ComputedPredicateParamOIDAndDMLPortalCompletion(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery("CREATE TABLE probe_r2 (id BIGINT PRIMARY KEY, n BIGINT)"); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery("INSERT INTO probe_r2 (id, n) VALUES (1, 42)"); res.err != nil {
		t.Fatalf("INSERT: %v", res.err)
	}

	// 1. Codex 4816566270: computed numeric predicate `n + 1 = $1` with omitted Parse OIDs.
	c.writeParse("s_arith", "SELECT id FROM probe_r2 WHERE n + 1 = $1", nil)
	c.writeBind("", "s_arith", []int16{FormatText}, [][]byte{[]byte("43")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow for n+1=$1 with text '43', got typ=%q err=%v", typ, err)
	}
	if cols := parseDataRow(payload); len(cols) != 1 || string(cols[0]) != "1" {
		t.Fatalf("expected row [1], got %q", cols)
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')

	// 2. Codex 4816566274: executing the same bound UPDATE portal twice must not repeat the write.
	c.writeParse("s_upd", "UPDATE probe_r2 SET n = n + 1 WHERE id = 1", nil)
	c.writeBind("p_upd", "s_upd", nil, nil, nil)
	c.writeExecute("p_upd", 0)
	c.writeExecute("p_upd", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "UPDATE 1")
	expectCommandComplete(t, c, "UPDATE 0")
	expectReady(t, c, 'I')

	res := c.simpleQuery("SELECT n FROM probe_r2 WHERE id = 1")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "43" {
		t.Fatalf("expected n=43 (single update), got %+v", res)
	}

	// 3. Codex 4816603277: SELECT projection arithmetic `SELECT n + $1 FROM probe_r2` with omitted Parse OIDs.
	c.writeParse("s_proj_arith", "SELECT n + $1 FROM probe_r2 WHERE id = 1", nil)
	c.writeBind("", "s_proj_arith", []int16{FormatText}, [][]byte{[]byte("41")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow for SELECT n + $1, got typ=%q err=%v", typ, err)
	}
	if cols := parseDataRow(payload); len(cols) != 1 || string(cols[0]) != "84" {
		t.Fatalf("expected row [84], got %q", cols)
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
}

func TestPGWire_PipelinedInsertThenBeginPromotesImplicitTx(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if _, err := env.mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "pipe_begin_docs",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Pipeline INSERT + BEGIN before the same Sync.
	c.writeParse("s_ins", "INSERT INTO pipe_begin_docs (_id, doc) VALUES ($1, $2)", nil)
	c.writeBind("", "s_ins", []int16{FormatText, FormatText}, [][]byte{[]byte("k1"), []byte(`{"v":1}`)}, nil)
	c.writeExecute("", 0)
	c.writeParse("s_beg", "BEGIN", nil)
	c.writeBind("", "s_beg", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "BEGIN")
	expectReady(t, c, 'T')

	// ROLLBACK must undo the preceding pipelined INSERT as well.
	if res := c.simpleQuery("ROLLBACK"); res.err != nil {
		t.Fatalf("ROLLBACK: %v", res.err)
	}
	res := c.simpleQuery("SELECT COUNT(*) FROM pipe_begin_docs")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected COUNT(*)=0 after ROLLBACK of promoted implicit tx, got %+v", res)
	}
}
