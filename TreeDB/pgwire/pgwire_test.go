package pgwire

import (
	"bufio"
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m,
		goleak.IgnoreTopFunction("database/sql.(*DB).connectionOpener"),
		goleak.IgnoreTopFunction("database/sql.(*DB).connectionCleaner"),
	)
}

// --- Test Harness & Minimal Pure-Go PG Wire v3 Client ---

type testEnv struct {
	srv     *Server
	mgr     *collections.CollectionManager
	cleanup func() error
	addr    string
}

func startTestServer(tb testing.TB, cfg Config) *testEnv {
	tb.Helper()
	dir := tb.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileFast, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	srv := New(mgr, cfg)
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = mgr.Close()
		_ = cleanup()
		tb.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	tb.Cleanup(func() {
		_ = srv.Close()
		<-done
		_ = mgr.Close()
		_ = cleanup()
	})
	return &testEnv{
		srv:     srv,
		mgr:     mgr,
		cleanup: cleanup,
		addr:    ln.Addr().String(),
	}
}

type pgClient struct {
	nc     net.Conn
	r      *bufio.Reader
	w      *bufio.Writer
	pid    int32
	secret int32
	params map[string]string
	state  byte
}

func dialPG(tb testing.TB, network, addr string, trySSL bool) *pgClient {
	tb.Helper()
	nc, err := net.Dial(network, addr)
	if err != nil {
		tb.Fatalf("dial %s %s: %v", network, addr, err)
	}
	c := &pgClient{
		nc:     nc,
		r:      bufio.NewReaderSize(nc, 32*1024),
		w:      bufio.NewWriterSize(nc, 32*1024),
		params: make(map[string]string),
	}
	if trySSL {
		var sslPkt [8]byte
		binary.BigEndian.PutUint32(sslPkt[0:4], 8)
		binary.BigEndian.PutUint32(sslPkt[4:8], SSLRequestCode)
		if _, err := c.w.Write(sslPkt[:]); err != nil {
			tb.Fatalf("write SSLRequest: %v", err)
		}
		if err := c.w.Flush(); err != nil {
			tb.Fatalf("flush SSLRequest: %v", err)
		}
		b, err := c.r.ReadByte()
		if err != nil {
			tb.Fatalf("read SSL reply: %v", err)
		}
		if b != 'N' {
			tb.Fatalf("expected SSL reply 'N', got %q", b)
		}
	}

	// Send StartupMessage v3.0
	var body bytes.Buffer
	binary.Write(&body, binary.BigEndian, ProtocolVersion30)
	body.WriteString("user\x00tester\x00database\x00treedb\x00application_name\x00pgwire_test\x00\x00")
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(4+body.Len()))
	if _, err := c.w.Write(lenBuf[:]); err != nil {
		tb.Fatalf("write startup len: %v", err)
	}
	if _, err := c.w.Write(body.Bytes()); err != nil {
		tb.Fatalf("write startup body: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		tb.Fatalf("flush startup: %v", err)
	}

	for {
		t, payload, err := c.readMsg()
		if err != nil {
			tb.Fatalf("startup read: %v", err)
		}
		switch t {
		case respAuth:
			code := binary.BigEndian.Uint32(payload[:4])
			if code != 0 {
				tb.Fatalf("expected AuthOK (0), got %d", code)
			}
		case respParamStatus:
			k, off, _ := readCString(payload, 0)
			v, _, _ := readCString(payload, off)
			c.params[k] = v
		case respBackendKeyData:
			c.pid = int32(binary.BigEndian.Uint32(payload[0:4]))
			c.secret = int32(binary.BigEndian.Uint32(payload[4:8]))
		case respReadyForQuery:
			c.state = payload[0]
			return c
		case respError:
			tb.Fatalf("startup error: %v", parseErrorPayload(payload))
		}
	}
}

func (c *pgClient) close() {
	_ = c.writeMsg(msgTerminate, nil)
	_ = c.w.Flush()
	_ = c.nc.Close()
}

func (c *pgClient) writeMsg(msgType byte, body []byte) error {
	var hdr [5]byte
	hdr[0] = msgType
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(body)))
	if _, err := c.w.Write(hdr[:]); err != nil {
		return err
	}
	if len(body) > 0 {
		if _, err := c.w.Write(body); err != nil {
			return err
		}
	}
	return nil
}

func (c *pgClient) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	var payload []byte
	if n > 0 {
		payload = make([]byte, n)
		if _, err := io.ReadFull(c.r, payload); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], payload, nil
}

type queryResult struct {
	cols  []colDesc
	rows  [][][]byte // nil cell means SQL NULL
	tag   string
	empty bool
	err   *PGError
	state byte
}

func parseErrorPayload(payload []byte) *PGError {
	pe := &PGError{}
	for off := 0; off < len(payload); {
		k := payload[off]
		off++
		if k == 0 {
			break
		}
		v, next, _ := readCString(payload, off)
		off = next
		switch k {
		case 'C':
			pe.Code = v
		case 'M':
			pe.Message = v
		}
	}
	return pe
}

func parseRowDescription(payload []byte) []colDesc {
	n := int(binary.BigEndian.Uint16(payload[:2]))
	off := 2
	cols := make([]colDesc, n)
	for i := 0; i < n; i++ {
		name, next, _ := readCString(payload, off)
		off = next
		// tableOID(4) + attNum(2) + typeOID(4) + typeSize(2) + typeMod(4) + format(2) = 18
		oid := binary.BigEndian.Uint32(payload[off+6 : off+10])
		fmtCode := int16(binary.BigEndian.Uint16(payload[off+16 : off+18]))
		off += 18
		cols[i] = colDesc{Name: name, OID: oid, Format: fmtCode}
	}
	return cols
}

func parseDataRow(payload []byte) [][]byte {
	n := int(binary.BigEndian.Uint16(payload[:2]))
	off := 2
	row := make([][]byte, n)
	for i := 0; i < n; i++ {
		l := int(int32(binary.BigEndian.Uint32(payload[off : off+4])))
		off += 4
		if l == -1 {
			row[i] = nil
			continue
		}
		row[i] = append([]byte(nil), payload[off:off+l]...)
		off += l
	}
	return row
}

func (c *pgClient) simpleQuery(sqlStr string) queryResult {
	body := append([]byte(sqlStr), 0)
	_ = c.writeMsg(msgQuery, body)
	_ = c.w.Flush()

	var res queryResult
	for {
		t, payload, err := c.readMsg()
		if err != nil {
			res.err = &PGError{Code: "08006", Message: err.Error()}
			return res
		}
		switch t {
		case respRowDescription:
			res.cols = parseRowDescription(payload)
		case respDataRow:
			res.rows = append(res.rows, parseDataRow(payload))
		case respCommandComplete:
			res.tag, _, _ = readCString(payload, 0)
		case respEmptyQuery:
			res.empty = true
		case respError:
			res.err = parseErrorPayload(payload)
		case respReadyForQuery:
			res.state = payload[0]
			c.state = res.state
			return res
		}
	}
}

func (c *pgClient) writeParse(name, query string, oids []uint32) {
	var b bytes.Buffer
	b.WriteString(name)
	b.WriteByte(0)
	b.WriteString(query)
	b.WriteByte(0)
	binary.Write(&b, binary.BigEndian, uint16(len(oids)))
	for _, oid := range oids {
		binary.Write(&b, binary.BigEndian, oid)
	}
	_ = c.writeMsg(msgParse, b.Bytes())
}

func (c *pgClient) writeBind(portal, stmt string, paramFmts []int16, params [][]byte, resFmts []int16) {
	var b bytes.Buffer
	b.WriteString(portal)
	b.WriteByte(0)
	b.WriteString(stmt)
	b.WriteByte(0)
	binary.Write(&b, binary.BigEndian, uint16(len(paramFmts)))
	for _, f := range paramFmts {
		binary.Write(&b, binary.BigEndian, uint16(f))
	}
	binary.Write(&b, binary.BigEndian, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			binary.Write(&b, binary.BigEndian, int32(-1))
		} else {
			binary.Write(&b, binary.BigEndian, int32(len(p)))
			b.Write(p)
		}
	}
	binary.Write(&b, binary.BigEndian, uint16(len(resFmts)))
	for _, f := range resFmts {
		binary.Write(&b, binary.BigEndian, uint16(f))
	}
	_ = c.writeMsg(msgBind, b.Bytes())
}

func (c *pgClient) writeDescribe(target byte, name string) {
	b := make([]byte, 0, len(name)+2)
	b = append(b, target)
	b = append(b, name...)
	b = append(b, 0)
	_ = c.writeMsg(msgDescribe, b)
}

func (c *pgClient) writeExecute(portal string, maxRows int32) {
	b := make([]byte, 0, len(portal)+5)
	b = append(b, portal...)
	b = append(b, 0)
	b = binary.BigEndian.AppendUint32(b, uint32(maxRows))
	_ = c.writeMsg(msgExecute, b)
}

func (c *pgClient) writeClose(target byte, name string) {
	b := make([]byte, 0, len(name)+2)
	b = append(b, target)
	b = append(b, name...)
	b = append(b, 0)
	_ = c.writeMsg(msgClose, b)
}

func (c *pgClient) writeSync() {
	_ = c.writeMsg(msgSync, nil)
	_ = c.w.Flush()
}

func packInt64(v int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b
}

// --- 1. Codec & SQLSTATE Unit Tests ---

func TestPGWire_CodecRoundTrip(t *testing.T) {
	cases := []struct {
		name   string
		val    any
		oid    uint32
		format int16
	}{
		{"int8_bin", int64(-42), OIDInt8, FormatBinary},
		{"int8_txt", int64(9876543210), OIDInt8, FormatText},
		{"int4_bin", int64(12345), OIDInt4, FormatBinary},
		{"float8_bin", float64(3.14159), OIDFloat8, FormatBinary},
		{"float8_txt", float64(-2.5), OIDFloat8, FormatText},
		{"bool_bin_t", true, OIDBool, FormatBinary},
		{"bool_bin_f", false, OIDBool, FormatBinary},
		{"bool_txt_t", true, OIDBool, FormatText},
		{"bool_txt_f", false, OIDBool, FormatText},
		{"text_bin", "hello world", OIDText, FormatBinary},
		{"text_txt", "hello world", OIDText, FormatText},
		{"bytea_bin", []byte{0x00, 0x01, 0xff, 'a'}, OIDBytea, FormatBinary},
		{"bytea_txt", []byte{0x00, 0x01, 0xff, 'a'}, OIDBytea, FormatText},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := appendEncodedValue(nil, tc.val, tc.oid, tc.format)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			got, err := decodeParam(enc, false, tc.oid, tc.format)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			switch want := tc.val.(type) {
			case []byte:
				gb, ok := got.([]byte)
				if !ok || !bytes.Equal(gb, want) {
					t.Fatalf("got %x, want %x", gb, want)
				}
			case float64:
				gf, ok := got.(float64)
				if !ok || math.Abs(gf-want) > 1e-9 {
					t.Fatalf("got %v, want %v", gf, want)
				}
			default:
				if got != want {
					t.Fatalf("got %#v, want %#v", got, want)
				}
			}
		})
	}
}

func TestPGWire_MapErrorSQLState(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{tdbsql.ErrSyntax, SQLStateSyntaxError},
		{tdbsql.ErrUnsupportedSQL, SQLStateFeatureNotSupported},
		{tdbsql.ErrReadOnlyTransaction, SQLStateReadOnlySQLTransaction},
		{tdbsql.ErrTransactionsUnsupported, SQLStateFeatureNotSupported},
		{collections.ErrCollectionNotFound, SQLStateUndefinedTable},
		{collections.ErrDocumentExists, SQLStateUniqueViolation},
		{collections.ErrDuplicateDocumentID, SQLStateUniqueViolation},
		{collections.ErrUniqueIndexConflict, SQLStateUniqueViolation},
		{errors.New("treedb: txn conflict on key"), SQLStateSerializationFailure},
		{ErrInFailedTxn, SQLStateInFailedTxn},
		{context.Canceled, SQLStateQueryCanceled},
	}
	for _, tc := range tests {
		got := MapError(tc.err)
		if got.Code != tc.want {
			t.Errorf("MapError(%v) = %s, want %s", tc.err, got.Code, tc.want)
		}
	}
}

func TestPGWire_MaxFrameGuard(t *testing.T) {
	env := startTestServer(t, Config{MaxFrameBytes: 1024})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// Send a Query message header claiming 2048 bytes (> 1024 limit).
	var hdr [5]byte
	hdr[0] = msgQuery
	binary.BigEndian.PutUint32(hdr[1:5], 2048)
	if _, err := c.w.Write(hdr[:]); err != nil {
		t.Fatalf("write oversized header: %v", err)
	}
	_ = c.w.Flush()

	typ, payload, err := c.readMsg()
	if err != nil {
		t.Fatalf("read error response: %v", err)
	}
	if typ != respError {
		t.Fatalf("expected ErrorResponse, got %q", typ)
	}
	pgErr := parseErrorPayload(payload)
	if pgErr.Code != SQLStateProtocolViolation {
		t.Fatalf("expected SQLSTATE %s, got %s (%s)", SQLStateProtocolViolation, pgErr.Code, pgErr.Message)
	}
}

// --- 2. Simple Query, -default-engine, Session Compat, Unix Socket ---

func TestPGWire_SimpleLifecycleAndDefaultEngine(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, true) // tests SSLRequest -> 'N' -> Startup
	defer c.close()

	if c.params["server_version"] != "17.0 (TreeDB)" {
		t.Fatalf("unexpected server_version: %q", c.params["server_version"])
	}
	if c.state != 'I' {
		t.Fatalf("expected initial ReadyForQuery 'I', got %q", c.state)
	}

	// Standard PG CREATE TABLE without ENGINE = ... should auto-inject ENGINE = row.
	res := c.simpleQuery(`CREATE TABLE items (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)`)
	if res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res.tag != "CREATE TABLE" {
		t.Fatalf("tag = %q, want CREATE TABLE", res.tag)
	}

	// Verify collection really uses EngineRow + RowSchema.
	col, err := env.mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if col.Meta().Options.RowSchema == nil {
		t.Fatalf("expected RowSchema to be set by -default-engine row")
	}

	res = c.simpleQuery(`CREATE INDEX items_bucket_id ON items (bucket, id)`)
	if res.err != nil || res.tag != "CREATE INDEX" {
		t.Fatalf("CREATE INDEX: tag=%q err=%v", res.tag, res.err)
	}

	res = c.simpleQuery(`INSERT INTO items (id, bucket, payload) VALUES (1, 10, 'YWJj'), (2, 20, 'ZGVm')`)
	if res.err != nil || res.tag != "INSERT 0 2" {
		t.Fatalf("INSERT: tag=%q err=%v", res.tag, res.err)
	}

	res = c.simpleQuery(`SELECT id, bucket, payload FROM items ORDER BY id`)
	if res.err != nil || res.tag != "SELECT 2" {
		t.Fatalf("SELECT: tag=%q err=%v", res.tag, res.err)
	}
	if len(res.cols) != 3 || res.cols[0].OID != OIDInt8 || res.cols[1].OID != OIDInt8 || res.cols[2].OID != OIDBytea {
		t.Fatalf("unexpected RowDescription: %+v", res.cols)
	}
	if len(res.rows) != 2 || string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "10" {
		t.Fatalf("unexpected rows: %+v", res.rows)
	}

	res = c.simpleQuery(`UPDATE items SET bucket = 99 WHERE id = 1`)
	if res.err != nil || res.tag != "UPDATE 1" {
		t.Fatalf("UPDATE: tag=%q err=%v", res.tag, res.err)
	}

	res = c.simpleQuery(`EXPLAIN SELECT id, bucket FROM items WHERE id = 1`)
	if res.err != nil || res.tag != "EXPLAIN" || len(res.rows) != 1 {
		t.Fatalf("EXPLAIN: tag=%q rows=%d err=%v", res.tag, len(res.rows), res.err)
	}

	res = c.simpleQuery(`SHOW TABLES`)
	if res.err != nil || res.tag != "SHOW" || len(res.rows) != 1 {
		t.Fatalf("SHOW TABLES: tag=%q rows=%d err=%v", res.tag, len(res.rows), res.err)
	}

	res = c.simpleQuery(`DELETE FROM items WHERE id = 2`)
	if res.err != nil || res.tag != "DELETE 1" {
		t.Fatalf("DELETE: tag=%q err=%v", res.tag, res.err)
	}

	res = c.simpleQuery(`DROP TABLE items`)
	if res.err != nil || res.tag != "DROP TABLE" {
		t.Fatalf("DROP TABLE: tag=%q err=%v", res.tag, res.err)
	}
}

func TestPGWire_SessionCompat(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery("   ;  "); res.err != nil || !res.empty {
		t.Fatalf("empty query: empty=%v err=%v", res.empty, res.err)
	}
	if res := c.simpleQuery("SET application_name = 'my_app'"); res.err != nil || res.tag != "SET" {
		t.Fatalf("SET: tag=%q err=%v", res.tag, res.err)
	}
	if res := c.simpleQuery("SHOW server_version"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "17.0 (TreeDB)" {
		t.Fatalf("SHOW server_version: %+v", res)
	}
	if res := c.simpleQuery("SHOW transaction_isolation"); res.err != nil || len(res.rows) != 1 {
		t.Fatalf("SHOW transaction_isolation: %+v", res)
	}
	if res := c.simpleQuery("SELECT pg_backend_pid()"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != fmt.Sprint(c.pid) {
		t.Fatalf("SELECT pg_backend_pid(): %+v", res)
	}
	if res := c.simpleQuery("RESET ALL"); res.err != nil || res.tag != "RESET" {
		t.Fatalf("RESET: %+v", res)
	}
	if res := c.simpleQuery("DISCARD ALL"); res.err != nil || res.tag != "DISCARD ALL" {
		t.Fatalf("DISCARD: %+v", res)
	}
	if res := c.simpleQuery("DEALLOCATE ALL"); res.err != nil || res.tag != "DEALLOCATE ALL" {
		t.Fatalf("DEALLOCATE: %+v", res)
	}
}

func shortUnixSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "pgw-*")
	if err != nil {
		t.Fatalf("MkdirTemp unix socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestPGWire_UnixSocketAndStaleCleanup(t *testing.T) {
	tmpDir := t.TempDir()
	sockPath := filepath.Join(shortUnixSocketDir(t), "pg.sock")

	// Safety check: refuse to remove a regular file at sockPath.
	regFile := filepath.Join(tmpDir, "not-a-socket")
	if err := os.WriteFile(regFile, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	srvCheck := New(nil, Config{})
	if _, err := srvCheck.Listen("unix", regFile); err == nil {
		t.Fatalf("expected Listen to refuse removing non-socket file")
	}
	_ = srvCheck.Close()

	// Create a real stale Unix socket file by listening and closing raw listener without removing.
	staleLn, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("create stale socket: %v", err)
	}
	// Close fd via File() trick or just create a new server that cleans it up.
	if ul, ok := staleLn.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	_ = staleLn.Close()

	// Now start Server on the stale socket path.
	opts := treedb.OptionsFor(treedb.ProfileFast, filepath.Join(tmpDir, "db"))
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	mgr := collections.NewCollectionManager(backend)
	defer mgr.Close()

	srv := New(mgr, Config{})
	ln, err := srv.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("Listen unix with stale socket: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()

	c := dialPG(t, "unix", sockPath, false)
	res := c.simpleQuery("SELECT 1")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		t.Fatalf("unix SELECT 1: %+v", res)
	}
	c.close()

	_ = srv.Close()
	<-done

	if _, err := os.Lstat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("expected unix socket file to be removed on Close, stat err=%v", err)
	}
}

// --- 3. Extended Query Protocol (Binary Params/Results, Describe, Error-Until-Sync) ---

func TestPGWire_ExtendedBinaryPointAndRange(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	res := c.simpleQuery(`CREATE TABLE bench (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)`)
	if res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	res = c.simpleQuery(`CREATE INDEX bench_bucket_id ON bench (bucket, id)`)
	if res.err != nil {
		t.Fatalf("CREATE INDEX: %v", res.err)
	}

	// Seed 20 rows via COPY BINARY (exact pg_support.py packet format).
	seedCopyBinary(t, c, "bench", 0, 20, 4, 64)

	// 1. Prepare point lookup matching pg_support.py: PQprepare("q_pt", ..., OID 20)
	c.writeParse("q_pt", "SELECT id, bucket, payload FROM bench WHERE id = $1", []uint32{OIDInt8})
	c.writeDescribe('S', "q_pt")
	c.writeSync()

	// Expect ParseComplete, ParameterDescription(1x OIDInt8), RowDescription(3 cols), ReadyForQuery('I')
	expectMsg(t, c, respParseComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("expected ParameterDescription, got %q err=%v", typ, err)
	}
	if binary.BigEndian.Uint16(payload[:2]) != 1 || binary.BigEndian.Uint32(payload[2:6]) != OIDInt8 {
		t.Fatalf("unexpected ParameterDescription: %x", payload)
	}
	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q err=%v", typ, err)
	}
	descCols := parseRowDescription(payload)
	if len(descCols) != 3 || descCols[0].OID != OIDInt8 || descCols[1].OID != OIDInt8 || descCols[2].OID != OIDBytea {
		t.Fatalf("unexpected Describe('S') cols: %+v", descCols)
	}
	expectReady(t, c, 'I')

	// Execute with binary int8 param & binary result format (1), just like libpq PQexecPrepared.
	c.writeBind("", "q_pt", []int16{FormatBinary}, [][]byte{packInt64(7)}, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected portal RowDescription, got %q err=%v", typ, err)
	}
	pCols := parseRowDescription(payload)
	for i, col := range pCols {
		if col.Format != FormatBinary {
			t.Fatalf("col %d format = %d, want binary (1)", i, col.Format)
		}
	}
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow, got %q err=%v", typ, err)
	}
	row := parseDataRow(payload)
	if gotID := int64(binary.BigEndian.Uint64(row[0])); gotID != 7 {
		t.Fatalf("got id=%d, want 7", gotID)
	}
	if gotBucket := int64(binary.BigEndian.Uint64(row[1])); gotBucket != 7%4 {
		t.Fatalf("got bucket=%d, want %d", gotBucket, 7%4)
	}
	wantPayload := makeTestPayload(7, 64)
	if !bytes.Equal(row[2], wantPayload) {
		t.Fatalf("payload mismatch: got len %d, want len %d", len(row[2]), len(wantPayload))
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')

	// 2. Range8 binary scan with maxRows portal suspension test.
	c.writeParse("q_rng", "SELECT id, bucket, payload FROM bench WHERE id >= $1 AND id < $2 ORDER BY id", []uint32{OIDInt8, OIDInt8})
	c.writeBind("p_rng", "q_rng", []int16{FormatBinary}, [][]byte{packInt64(4), packInt64(12)}, []int16{FormatBinary})
	c.writeExecute("p_rng", 3) // fetch first 3 rows -> PortalSuspended
	c.writeExecute("p_rng", 0) // fetch remaining 5 rows -> CommandComplete("SELECT 8")
	c.writeClose('P', "p_rng")
	c.writeClose('S', "q_rng")
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	for i := 0; i < 3; i++ {
		typ, payload, err := c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("row %d: got %q err=%v", i, typ, err)
		}
		r := parseDataRow(payload)
		if gotID := int64(binary.BigEndian.Uint64(r[0])); gotID != int64(4+i) {
			t.Fatalf("row %d id=%d, want %d", i, gotID, 4+i)
		}
	}
	expectMsg(t, c, respPortalSuspended)
	for i := 3; i < 8; i++ {
		typ, payload, err := c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("row %d: got %q err=%v", i, typ, err)
		}
		r := parseDataRow(payload)
		if gotID := int64(binary.BigEndian.Uint64(r[0])); gotID != int64(4+i) {
			t.Fatalf("row %d id=%d, want %d", i, gotID, 4+i)
		}
	}
	expectCommandComplete(t, c, "SELECT 8")
	expectMsg(t, c, respCloseComplete)
	expectMsg(t, c, respCloseComplete)
	expectReady(t, c, 'I')
}

func TestPGWire_ExtendedErrorUntilSync(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// Pipeline a bad Parse followed by Bind + Execute + Sync.
	// Server MUST emit one ErrorResponse, ignore Bind & Execute, and emit ReadyForQuery on Sync.
	c.writeParse("bad", "SELEC BROKEN SYNTAX", nil)
	c.writeBind("", "bad", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()

	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse, got %q err=%v", typ, err)
	}
	pgErr := parseErrorPayload(payload)
	if pgErr.Code != SQLStateSyntaxError {
		t.Fatalf("expected SQLSTATE %s, got %s", SQLStateSyntaxError, pgErr.Code)
	}
	// Next message MUST be ReadyForQuery('I') — Bind and Execute must have been skipped!
	expectReady(t, c, 'I')

	// Connection remains cleanly reusable after Sync.
	if res := c.simpleQuery("SELECT 1"); res.err != nil || len(res.rows) != 1 {
		t.Fatalf("connection not reusable after error-until-Sync: %+v", res)
	}
}

// --- 4. Transaction State Machine ('I'/'T'/'E', 25P02, 40001) & CancelRequest ---

func TestPGWire_TxnReadOnlyStateMachine(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE t WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO t (_id, v) VALUES ('1', 10)`); res.err != nil {
		t.Fatalf("INSERT: %v", res.err)
	}

	// BEGIN READ ONLY -> 'T'
	res := c.simpleQuery("BEGIN READ ONLY")
	if res.err != nil || res.tag != "BEGIN" || res.state != 'T' {
		t.Fatalf("BEGIN READ ONLY: err=%v res=%+v", res.err, res)
	}

	// Valid read in 'T' stays in 'T'
	res = c.simpleQuery("SELECT v FROM t WHERE _id = '1'")
	if res.err != nil || res.state != 'T' || len(res.rows) != 1 {
		t.Fatalf("SELECT in T: err=%v res=%+v", res.err, res)
	}

	// Write in READ ONLY txn fails -> transitions to 'E'
	res = c.simpleQuery("INSERT INTO t (_id, v) VALUES ('2', 20)")
	if res.err == nil || res.state != 'E' {
		t.Fatalf("expected error + 'E' state, got err=%v res=%+v", res.err, res)
	}

	// Subsequent statement in 'E' must be rejected with 25P02 and stay in 'E'
	res = c.simpleQuery("SELECT v FROM t WHERE _id = '1'")
	if res.err == nil || res.err.Code != SQLStateInFailedTxn || res.state != 'E' {
		t.Fatalf("expected 25P02 + 'E', got err=%v res=%+v", res.err, res)
	}

	// Per PG spec, COMMIT while in 'E' rolls back and returns tag "ROLLBACK" + state 'I'
	res = c.simpleQuery("COMMIT")
	if res.err != nil || res.tag != "ROLLBACK" || res.state != 'I' {
		t.Fatalf("COMMIT in 'E': expected tag=ROLLBACK state='I', got err=%v res=%+v", res.err, res)
	}
}

func TestPGWire_LiveMVCCTransactions(t *testing.T) {
	env := startTestServer(t, Config{})
	c1 := dialPG(t, "tcp", env.addr, false)
	defer c1.close()
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()

	// Use a JSON-format table so MVCC transactions work on both legacy and nativeJSON managers.
	if res := c1.simpleQuery(`CREATE TABLE accounts WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c1.simpleQuery(`INSERT INTO accounts (_id, owner, balance) VALUES ('a1', 'alice', 100), ('a2', 'bob', 200)`); res.err != nil {
		t.Fatalf("seed INSERT: %v", res.err)
	}

	// 1. BEGIN -> 'T', RYOW inside BEGIN, snapshot isolation for c2, COMMIT -> 'I'.
	if res := c1.simpleQuery("BEGIN"); res.err != nil || res.tag != "BEGIN" || res.state != 'T' {
		t.Fatalf("BEGIN: %+v", res)
	}
	if res := c1.simpleQuery(`INSERT INTO accounts (_id, owner, balance) VALUES ('a3', 'carol', 300)`); res.err != nil || res.state != 'T' {
		t.Fatalf("tx INSERT: %+v", res)
	}
	if res := c1.simpleQuery(`UPDATE accounts SET balance = balance - 25 WHERE _id = 'a1'`); res.err != nil || res.state != 'T' {
		t.Fatalf("tx UPDATE: %+v", res)
	}
	// RYOW: c1 sees its own uncommitted insert and update.
	res := c1.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a1'`)
	if res.err != nil || res.state != 'T' || len(res.rows) != 1 || string(res.rows[0][0]) != "75" {
		t.Fatalf("RYOW a1: %+v", res)
	}
	res = c1.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a3'`)
	if res.err != nil || res.state != 'T' || len(res.rows) != 1 || string(res.rows[0][0]) != "300" {
		t.Fatalf("RYOW a3: %+v", res)
	}
	// Snapshot isolation: c2 must not see c1's uncommitted writes.
	res = c2.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a1'`)
	if res.err != nil || res.state != 'I' || len(res.rows) != 1 || string(res.rows[0][0]) != "100" {
		t.Fatalf("c2 before commit a1: %+v", res)
	}
	res = c2.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a3'`)
	if res.err != nil || res.state != 'I' || len(res.rows) != 0 {
		t.Fatalf("c2 before commit a3: %+v", res)
	}
	// COMMIT -> 'I', and c2 now sees committed writes.
	if res := c1.simpleQuery("COMMIT"); res.err != nil || res.tag != "COMMIT" || res.state != 'I' {
		t.Fatalf("COMMIT: %+v", res)
	}
	res = c2.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a1'`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "75" {
		t.Fatalf("c2 after commit a1: %+v", res)
	}
	res = c2.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a3'`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "300" {
		t.Fatalf("c2 after commit a3: %+v", res)
	}

	// 2. BEGIN -> write -> ROLLBACK -> 'I', writes discarded.
	if res := c1.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN 2: %+v", res)
	}
	if res := c1.simpleQuery(`UPDATE accounts SET balance = 9999 WHERE _id = 'a1'`); res.err != nil || res.state != 'T' {
		t.Fatalf("tx2 UPDATE: %+v", res)
	}
	if res := c1.simpleQuery(`INSERT INTO accounts (_id, owner, balance) VALUES ('a4', 'dave', 400)`); res.err != nil || res.state != 'T' {
		t.Fatalf("tx2 INSERT: %+v", res)
	}
	if res := c1.simpleQuery("ROLLBACK"); res.err != nil || res.tag != "ROLLBACK" || res.state != 'I' {
		t.Fatalf("ROLLBACK: %+v", res)
	}
	res = c1.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a1'`)
	if res.err != nil || res.state != 'I' || len(res.rows) != 1 || string(res.rows[0][0]) != "75" {
		t.Fatalf("a1 after ROLLBACK: %+v", res)
	}
	res = c1.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a4'`)
	if res.err != nil || res.state != 'I' || len(res.rows) != 0 {
		t.Fatalf("a4 after ROLLBACK: %+v", res)
	}

	// 3. Error inside active txn -> 'E', subsequent non-ROLLBACK fails with 25P02 until ROLLBACK resets to 'I'.
	if res := c1.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN 3: %+v", res)
	}
	if res := c1.simpleQuery(`UPDATE accounts SET balance = 500 WHERE _id = 'a2'`); res.err != nil || res.state != 'T' {
		t.Fatalf("tx3 UPDATE: %+v", res)
	}
	// Trigger an error (syntax error / nonexistent table).
	if res := c1.simpleQuery(`SELECT * FROM nonexistent_table`); res.err == nil || res.state != 'E' {
		t.Fatalf("expected error + 'E' state, got %+v", res)
	}
	// Subsequent queries must fail with 25P02 and remain in 'E'.
	if res := c1.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a2'`); res.err == nil || res.err.Code != SQLStateInFailedTxn || res.state != 'E' {
		t.Fatalf("expected 25P02 + 'E' on SELECT, got %+v", res)
	}
	if res := c1.simpleQuery(`BEGIN`); res.err == nil || res.err.Code != SQLStateInFailedTxn || res.state != 'E' {
		t.Fatalf("expected 25P02 + 'E' on BEGIN, got %+v", res)
	}
	// ROLLBACK resets to 'I' and discards prior staged update.
	if res := c1.simpleQuery("ROLLBACK"); res.err != nil || res.tag != "ROLLBACK" || res.state != 'I' {
		t.Fatalf("ROLLBACK after 'E': %+v", res)
	}
	res = c1.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a2'`)
	if res.err != nil || res.state != 'I' || len(res.rows) != 1 || string(res.rows[0][0]) != "200" {
		t.Fatalf("a2 after failed-txn ROLLBACK: %+v", res)
	}

	// 4. Live optimistic write-write conflict -> collections.ErrTxnConflict mapped to SQLSTATE 40001.
	if res := c1.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("c1 BEGIN conflict: %+v", res)
	}
	if res := c2.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("c2 BEGIN conflict: %+v", res)
	}
	if res := c1.simpleQuery(`UPDATE accounts SET balance = 111 WHERE _id = 'a1'`); res.err != nil || res.state != 'T' {
		t.Fatalf("c1 UPDATE conflict: %+v", res)
	}
	if res := c2.simpleQuery(`UPDATE accounts SET balance = 222 WHERE _id = 'a1'`); res.err != nil || res.state != 'T' {
		t.Fatalf("c2 UPDATE conflict: %+v", res)
	}
	if res := c1.simpleQuery("COMMIT"); res.err != nil || res.tag != "COMMIT" || res.state != 'I' {
		t.Fatalf("c1 COMMIT conflict: %+v", res)
	}
	res = c2.simpleQuery("COMMIT")
	if res.err == nil || res.err.Code != SQLStateSerializationFailure || res.state != 'I' {
		t.Fatalf("c2 COMMIT conflict: expected SQLSTATE 40001 + 'I', got %+v", res)
	}
	// Verify c2 is cleanly recovered and sees c1's committed value.
	res = c2.simpleQuery(`SELECT balance FROM accounts WHERE _id = 'a1'`)
	if res.err != nil || res.state != 'I' || len(res.rows) != 1 || string(res.rows[0][0]) != "111" {
		t.Fatalf("c2 after conflict recovery: %+v", res)
	}
}

// Minimal mock driver to test read-write 'T'/'E'/40001 conflict and CancelRequest
// before S1 merges live MVCC read-write transactions into TreeDB/sql.
type mockTxnDriver struct {
	commitErr   error
	blockQuery  chan struct{}
	queryActive chan struct{}
}

func (d *mockTxnDriver) Open(name string) (driver.Conn, error) {
	return &mockTxnConn{drv: d}, nil
}

type mockTxnConn struct {
	drv *mockTxnDriver
}

func (c *mockTxnConn) Prepare(query string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *mockTxnConn) Close() error                              { return nil }
func (c *mockTxnConn) Begin() (driver.Tx, error)                 { return &mockTxnTx{drv: c.drv}, nil }
func (c *mockTxnConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return &mockTxnTx{drv: c.drv}, nil
}
func (c *mockTxnConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(strings.ToLower(query), "fail_me") {
		return nil, errors.New("mock exec failure")
	}
	return driver.RowsAffected(1), nil
}
func (c *mockTxnConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(strings.ToLower(query), "block_me") {
		if c.drv.queryActive != nil {
			close(c.drv.queryActive)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.drv.blockQuery:
			return &mockRows{}, nil
		}
	}
	return &mockRows{}, nil
}

type mockTxnTx struct {
	drv *mockTxnDriver
}

func (t *mockTxnTx) Commit() error   { return t.drv.commitErr }
func (t *mockTxnTx) Rollback() error { return nil }

type mockRows struct{}

func (r *mockRows) Columns() []string              { return []string{"ok"} }
func (r *mockRows) Close() error                   { return nil }
func (r *mockRows) Next(dest []driver.Value) error { return io.EOF }

type mockConnector struct {
	drv *mockTxnDriver
}

func (m *mockConnector) Connect(ctx context.Context) (driver.Conn, error) { return m.drv.Open("") }
func (m *mockConnector) Driver() driver.Driver                            { return m.drv }

func TestPGWire_TxnConflict40001AndCancelRequest(t *testing.T) {
	drv := &mockTxnDriver{
		commitErr:   errors.New("treedb/sql: txn conflict (ErrTxnConflict)"),
		blockQuery:  make(chan struct{}),
		queryActive: make(chan struct{}),
	}
	mockDB := stdsql.OpenDB(&mockConnector{drv: drv})
	defer mockDB.Close()

	srv := New(nil, Config{DB: mockDB})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	defer func() {
		_ = srv.Close()
		<-done
	}()

	addr := ln.Addr().String()
	c := dialPG(t, "tcp", addr, false)
	defer c.close()

	// 1. BEGIN -> 'T' -> COMMIT conflict -> 40001 + 'I'
	if res := c.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN: %+v", res)
	}
	res := c.simpleQuery("COMMIT")
	if res.err == nil || res.err.Code != SQLStateSerializationFailure || res.state != 'I' {
		t.Fatalf("expected 40001 + 'I', got %+v", res)
	}

	// 2. BEGIN -> error -> 'E' -> 25P02 -> ROLLBACK -> 'I'
	if res := c.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN 2: %+v", res)
	}
	if res := c.simpleQuery("INSERT INTO fail_me VALUES (1)"); res.err == nil || res.state != 'E' {
		t.Fatalf("expected error + 'E', got %+v", res)
	}
	if res := c.simpleQuery("SELECT ok FROM any_t"); res.err == nil || res.err.Code != SQLStateInFailedTxn || res.state != 'E' {
		t.Fatalf("expected 25P02 + 'E', got %+v", res)
	}
	if res := c.simpleQuery("ROLLBACK"); res.err != nil || res.tag != "ROLLBACK" || res.state != 'I' {
		t.Fatalf("ROLLBACK: %+v", res)
	}

	// 3. CancelRequest cancels in-flight query with SQLSTATE 57014.
	resCh := make(chan queryResult, 1)
	go func() {
		resCh <- c.simpleQuery("SELECT ok FROM block_me")
	}()

	select {
	case <-drv.queryActive:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for blocking query to start")
	}

	cancelConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial cancel: %v", err)
	}
	var cancelPkt [16]byte
	binary.BigEndian.PutUint32(cancelPkt[0:4], 16)
	binary.BigEndian.PutUint32(cancelPkt[4:8], CancelRequestCode)
	binary.BigEndian.PutUint32(cancelPkt[8:12], uint32(c.pid))
	binary.BigEndian.PutUint32(cancelPkt[12:16], uint32(c.secret))
	if _, err := cancelConn.Write(cancelPkt[:]); err != nil {
		t.Fatalf("write cancel: %v", err)
	}
	_ = cancelConn.Close()

	select {
	case got := <-resCh:
		if got.err == nil || got.err.Code != SQLStateQueryCanceled {
			t.Fatalf("expected 57014 query_canceled, got %+v", got)
		}
	case <-time.After(3 * time.Second):
		close(drv.blockQuery)
		t.Fatalf("timed out waiting for canceled query response")
	}
}

// --- 5. Bulk COPY ... FROM STDIN (BINARY, TEXT, CopyFail, Fail-Closed) ---

func makeTestPayload(id int64, size int) []byte {
	b := make([]byte, size)
	binary.BigEndian.PutUint64(b[:8], uint64(id))
	for i := 8; i < size; i++ {
		b[i] = 'a'
	}
	return b
}

func buildCopyBinaryPacket(startID, count, buckets int64, payloadSize int) []byte {
	var buf bytes.Buffer
	buf.Write(pgCopyBinarySignature)
	buf.Write(make([]byte, 8)) // flags=0, extLen=0
	for k := startID; k < startID+count; k++ {
		p := makeTestPayload(k, payloadSize)
		binary.Write(&buf, binary.BigEndian, int16(3))
		binary.Write(&buf, binary.BigEndian, int32(8))
		binary.Write(&buf, binary.BigEndian, k)
		binary.Write(&buf, binary.BigEndian, int32(8))
		binary.Write(&buf, binary.BigEndian, k%buckets)
		binary.Write(&buf, binary.BigEndian, int32(len(p)))
		buf.Write(p)
	}
	binary.Write(&buf, binary.BigEndian, int16(-1)) // trailer
	return buf.Bytes()
}

func seedCopyBinary(tb testing.TB, c *pgClient, table string, startID, count, buckets int64, payloadSize int) {
	tb.Helper()
	pkt := buildCopyBinaryPacket(startID, count, buckets, payloadSize)
	sqlStr := fmt.Sprintf("COPY %s FROM STDIN (FORMAT binary)", table)
	_ = c.writeMsg(msgQuery, append([]byte(sqlStr), 0))
	_ = c.w.Flush()

	typ, _, err := c.readMsg()
	if err != nil || typ != respCopyInResponse {
		tb.Fatalf("expected CopyInResponse, got %q err=%v", typ, err)
	}

	// Send in 2 chunks to exercise multi-frame CopyData assembly.
	split := len(pkt) / 2
	_ = c.writeMsg(msgCopyData, pkt[:split])
	_ = c.writeMsg(msgCopyData, pkt[split:])
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	expectCommandComplete(tb, c, fmt.Sprintf("COPY %d", count))
	expectReady(tb, c, 'I')
}

func TestPGWire_CopyBinaryAndCopyFail(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// 1. Successful COPY BINARY of 2500 rows (spans >1 internal 2000-row chunk).
	seedCopyBinary(t, c, "cp", 0, 2500, 128, 32)

	res := c.simpleQuery("SELECT COUNT(*) FROM cp")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "2500" {
		t.Fatalf("COUNT after COPY BINARY: %+v", res)
	}

	// 2. CopyFail mid-stream leaves ZERO partial rows for <= 4000-row batch.
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp FROM STDIN (FORMAT binary)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)

	partial := buildCopyBinaryPacket(5000, 50, 128, 32)
	// Send rows without trailer, then send CopyFail.
	_ = c.writeMsg(msgCopyData, partial[:len(partial)-2])
	_ = c.writeMsg(msgCopyFail, append([]byte("client abort"), 0))
	_ = c.w.Flush()

	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on CopyFail, got %q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateQueryCanceled {
		t.Fatalf("expected 57014 on CopyFail, got %s", pgErr.Code)
	}
	expectReady(t, c, 'I')

	res = c.simpleQuery("SELECT COUNT(*) FROM cp")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "2500" {
		t.Fatalf("CopyFail leaked partial rows: %+v", res)
	}

	// 3. Fail-closed on FORMAT csv and COPY TO STDOUT.
	if res := c.simpleQuery("COPY cp FROM STDIN (FORMAT csv)"); res.err == nil || res.err.Code != SQLStateFeatureNotSupported {
		t.Fatalf("expected 0A000 on CSV, got %+v", res)
	}
	if res := c.simpleQuery("COPY cp TO STDOUT"); res.err == nil || res.err.Code != SQLStateFeatureNotSupported {
		t.Fatalf("expected 0A000 on COPY TO STDOUT, got %+v", res)
	}
}

func TestPGWire_CopyText(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cpt (id bigint NOT NULL PRIMARY KEY, name text NULL, data bytea NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	_ = c.writeMsg(msgQuery, append([]byte("COPY cpt FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)

	textData := "1\talice\\t1\t\\\\x68656c6c6f\n2\t\\N\t\\N\n\\.\n"
	_ = c.writeMsg(msgCopyData, []byte(textData))
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	expectCommandComplete(t, c, "COPY 2")
	expectReady(t, c, 'I')

	res := c.simpleQuery("SELECT id, name, data FROM cpt ORDER BY id")
	if res.err != nil || len(res.rows) != 2 {
		t.Fatalf("SELECT after COPY TEXT: %+v", res)
	}
	if string(res.rows[0][1]) != "alice\t1" || string(res.rows[0][2]) != `\x68656c6c6f` {
		t.Fatalf("row 0 mismatch: %q %q", res.rows[0][1], res.rows[0][2])
	}
	if res.rows[1][1] != nil || res.rows[1][2] != nil {
		t.Fatalf("row 1 expected NULLs, got %v %v", res.rows[1][1], res.rows[1][2])
	}
}

func TestPGWire_CopyLarge4500Rows(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	const wantRows = 4500

	// 1. Binary COPY of 4,500 rows (> copyAtomicBufferLimit of 4,000).
	if res := c.simpleQuery(`CREATE TABLE cp_bin_large (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE cp_bin_large: %v", res.err)
	}
	seedCopyBinary(t, c, "cp_bin_large", 0, wantRows, 128, 16)

	res := c.simpleQuery("SELECT COUNT(*) FROM cp_bin_large")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "4500" {
		t.Fatalf("COUNT after 4500-row COPY BINARY: %+v", res)
	}
	for _, checkID := range []int64{0, 1999, 2000, 3999, 4499} {
		r := c.simpleQuery(fmt.Sprintf("SELECT id FROM cp_bin_large WHERE id = %d", checkID))
		if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != fmt.Sprintf("%d", checkID) {
			t.Fatalf("binary boundary row %d missing: %+v", checkID, r)
		}
	}

	// 2. Text COPY of 4,500 rows into row-schema table.
	if res := c.simpleQuery(`CREATE TABLE cp_txt_large (id bigint NOT NULL PRIMARY KEY, name text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE cp_txt_large: %v", res.err)
	}
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_txt_large FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)

	var textBuf bytes.Buffer
	for i := 0; i < wantRows; i++ {
		fmt.Fprintf(&textBuf, "%d\trow_%d\n", i, i)
	}
	textBuf.WriteString("\\.\n")
	_ = c.writeMsg(msgCopyData, textBuf.Bytes())
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	expectCommandComplete(t, c, "COPY 4500")
	expectReady(t, c, 'I')

	res = c.simpleQuery("SELECT COUNT(*) FROM cp_txt_large")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "4500" {
		t.Fatalf("COUNT after 4500-row COPY TEXT: %+v", res)
	}
	for _, checkID := range []int64{0, 1999, 2000, 3999, 4499} {
		r := c.simpleQuery(fmt.Sprintf("SELECT name FROM cp_txt_large WHERE id = %d", checkID))
		if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != fmt.Sprintf("row_%d", checkID) {
			t.Fatalf("text boundary row %d missing: %+v", checkID, r)
		}
	}

	// 3. Document COPY of 4,500 rows into document table.
	if _, err := env.mgr.CreateCollection(&collections.CollectionMeta{Name: "cp_doc_large"}); err != nil {
		t.Fatalf("CreateCollection cp_doc_large: %v", err)
	}
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_doc_large (_id, name) FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)

	var docBuf bytes.Buffer
	for i := 0; i < wantRows; i++ {
		fmt.Fprintf(&docBuf, "k%04d\tdoc_%d\n", i, i)
	}
	docBuf.WriteString("\\.\n")
	_ = c.writeMsg(msgCopyData, docBuf.Bytes())
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	expectCommandComplete(t, c, "COPY 4500")
	expectReady(t, c, 'I')

	res = c.simpleQuery("SELECT COUNT(*) FROM cp_doc_large")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "4500" {
		t.Fatalf("COUNT after 4500-row COPY DOCUMENT: %+v", res)
	}
}

func TestPGWire_CopyRejectedInTransaction(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp_tx (id bigint NOT NULL PRIMARY KEY, name text NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE cp_tx: %v", res.err)
	}

	// Read-only transaction: BEGIN READ ONLY -> COPY fails closed with 25006 and transitions to 'E'.
	if res := c.simpleQuery("BEGIN READ ONLY"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN READ ONLY: %+v", res)
	}
	res := c.simpleQuery("COPY cp_tx FROM STDIN (FORMAT text)")
	if res.err == nil || res.err.Code != SQLStateReadOnlySQLTransaction || res.state != 'E' {
		t.Fatalf("expected 25006 + 'E' on COPY in BEGIN READ ONLY, got %+v", res)
	}
	// Subsequent statement in failed tx must get 25P02.
	res = c.simpleQuery("SELECT COUNT(*) FROM cp_tx")
	if res.err == nil || res.err.Code != SQLStateInFailedTxn || res.state != 'E' {
		t.Fatalf("expected 25P02 + 'E' after failed COPY in tx, got %+v", res)
	}
	// ROLLBACK recovers cleanly to 'I'.
	if res := c.simpleQuery("ROLLBACK"); res.err != nil || res.tag != "ROLLBACK" || res.state != 'I' {
		t.Fatalf("ROLLBACK after failed COPY: %+v", res)
	}
	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_tx"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected 0 rows after ROLLBACK, got %+v", res)
	}

	// Read-only binary COPY also fails closed with 25006 and transitions to 'E'.
	if res := c.simpleQuery("BEGIN READ ONLY"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN READ ONLY: %+v", res)
	}
	res = c.simpleQuery("COPY cp_tx FROM STDIN (FORMAT binary)")
	if res.err == nil || res.err.Code != SQLStateReadOnlySQLTransaction || res.state != 'E' {
		t.Fatalf("expected 25006 + 'E' on COPY BINARY in BEGIN READ ONLY, got %+v", res)
	}
	if res := c.simpleQuery("ROLLBACK"); res.err != nil || res.tag != "ROLLBACK" || res.state != 'I' {
		t.Fatalf("ROLLBACK after failed READ ONLY COPY: %+v", res)
	}
	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_tx"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("expected 0 rows after READ ONLY ROLLBACK, got %+v", res)
	}
}

func TestPGWire_ExtendedErrorFlushBeforeSync(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// Send invalid Parse followed by Flush ('H') WITHOUT Sync ('S').
	c.writeParse("bad_stmt", "SELECT FROM ???", nil)
	_ = c.writeMsg(msgFlush, nil)
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Parse+Flush: %v", err)
	}

	// Client must receive ErrorResponse without hanging before sending Sync.
	_ = c.nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	typ, payload, err := c.readMsg()
	_ = c.nc.SetReadDeadline(time.Time{})
	if err != nil {
		t.Fatalf("read ErrorResponse after Parse+Flush (hung?): %v", err)
	}
	if typ != respError {
		t.Fatalf("expected ErrorResponse, got %q", typ)
	}
	pgErr := parseErrorPayload(payload)
	if pgErr.Code != SQLStateSyntaxError {
		t.Fatalf("expected 42601 syntax error, got %v", pgErr)
	}

	// Send an ignored Describe + Flush while in skipUntilSync, then Sync.
	c.writeDescribe('S', "bad_stmt")
	_ = c.writeMsg(msgFlush, nil)
	c.writeSync()

	_ = c.nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	expectReady(t, c, 'I')
	_ = c.nc.SetReadDeadline(time.Time{})

	// Verify connection remains healthy after Sync.
	res := c.simpleQuery("SELECT 1")
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		t.Fatalf("follow-up SELECT 1 failed: %+v", res)
	}
}

// --- 6. Concurrency (-race) ---

func TestPGWire_ConcurrentClients(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	setup := dialPG(t, "tcp", env.addr, false)
	if res := setup.simpleQuery(`CREATE TABLE conc (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)`); res.err != nil {
		t.Fatal(res.err)
	}
	seedCopyBinary(t, setup, "conc", 0, 200, 16, 64)
	setup.close()

	const numClients = 8
	const iters = 30
	var wg sync.WaitGroup
	errCh := make(chan error, numClients)

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			c.writeParse("pt", "SELECT id, bucket, payload FROM conc WHERE id = $1", []uint32{OIDInt8})
			c.writeSync()
			if typ, _, err := c.readMsg(); err != nil || typ != respParseComplete {
				errCh <- fmt.Errorf("w%d parse: %q %v", worker, typ, err)
				return
			}
			if typ, _, err := c.readMsg(); err != nil || typ != respReadyForQuery {
				errCh <- fmt.Errorf("w%d ready: %q %v", worker, typ, err)
				return
			}

			for j := 0; j < iters; j++ {
				id := int64((worker*iters + j) % 200)
				c.writeBind("", "pt", []int16{FormatBinary}, [][]byte{packInt64(id)}, []int16{FormatBinary})
				c.writeExecute("", 0)
				c.writeSync()

				if typ, _, err := c.readMsg(); err != nil || typ != respBindComplete {
					errCh <- fmt.Errorf("w%d bind: %q %v", worker, typ, err)
					return
				}
				typ, payload, err := c.readMsg()
				if err != nil || typ != respDataRow {
					errCh <- fmt.Errorf("w%d datarow: %q %v", worker, typ, err)
					return
				}
				r := parseDataRow(payload)
				if got := int64(binary.BigEndian.Uint64(r[0])); got != id {
					errCh <- fmt.Errorf("w%d got id=%d want %d", worker, got, id)
					return
				}
				if typ, _, err := c.readMsg(); err != nil || typ != respCommandComplete {
					errCh <- fmt.Errorf("w%d complete: %q %v", worker, typ, err)
					return
				}
				if typ, _, err := c.readMsg(); err != nil || typ != respReadyForQuery {
					errCh <- fmt.Errorf("w%d rfq: %q %v", worker, typ, err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestPGWire_CopyMultiChunkAtomicRollback(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE copy_atomic_row (id bigint NOT NULL PRIMARY KEY, val text NOT NULL)`); res.err != nil {
		t.Fatalf("create row table: %v", res.err)
	}
	// Seed one pre-existing row that must survive failed COPY rollbacks.
	if res := c.simpleQuery(`INSERT INTO copy_atomic_row (id, val) VALUES (999999, 'keep')`); res.err != nil {
		t.Fatalf("seed row: %v", res.err)
	}

	const totalRows = 4500 // exceeds copyAtomicBufferLimit (4000) so chunk 1 flushes mid-stream

	// 1) Row-schema COPY TEXT: 4,500 valid rows followed by CopyFail must leave only the pre-existing row.
	var textBuf bytes.Buffer
	for i := 0; i < totalRows; i++ {
		fmt.Fprintf(&textBuf, "%d\trow_%d\n", i, i)
	}
	_ = c.writeMsg(msgQuery, append([]byte("COPY copy_atomic_row (id, val) FROM STDIN"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	_ = c.writeMsg(msgCopyData, textBuf.Bytes())
	_ = c.writeMsg(msgCopyFail, append([]byte("client abort after flush"), 0))
	_ = c.w.Flush()
	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on CopyFail, got %q %v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateQueryCanceled {
		t.Fatalf("expected SQLSTATE 57014 on CopyFail, got %v", pgErr)
	}
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`SELECT COUNT(*) FROM copy_atomic_row`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		t.Fatalf("after CopyFail expected 1 pre-existing row, got %+v", res)
	}

	// 2) Row-schema COPY TEXT: 4,500 valid rows + bad row at the end must roll back earlier flushed chunks.
	var badBuf bytes.Buffer
	badBuf.Write(textBuf.Bytes())
	badBuf.WriteString("not_an_int\tbad\n")
	_ = c.writeMsg(msgQuery, append([]byte("COPY copy_atomic_row (id, val) FROM STDIN"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	_ = c.writeMsg(msgCopyData, badBuf.Bytes())
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()
	typ, payload, err = c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on bad COPY row, got %q %v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("expected SQLSTATE 22P02 on bad COPY row, got %v", pgErr)
	}
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`SELECT COUNT(*) FROM copy_atomic_row`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		t.Fatalf("after parse error expected 1 pre-existing row, got %+v", res)
	}

	// 3) Retrying the same 4,500 rows with CopyDone must succeed cleanly with zero duplicates.
	_ = c.writeMsg(msgQuery, append([]byte("COPY copy_atomic_row (id, val) FROM STDIN"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	_ = c.writeMsg(msgCopyData, textBuf.Bytes())
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()
	expectCommandComplete(t, c, fmt.Sprintf("COPY %d", totalRows))
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`SELECT COUNT(*) FROM copy_atomic_row`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != fmt.Sprintf("%d", totalRows+1) {
		t.Fatalf("after retry COPY expected %d rows, got %+v", totalRows+1, res)
	}

	// 4) Document COPY TEXT: 4,500 valid rows followed by CopyFail must leave 0 rows.
	if res := c.simpleQuery(`CREATE TABLE copy_atomic_doc ENGINE = document`); res.err != nil {
		t.Fatalf("create doc table: %v", res.err)
	}
	_ = c.writeMsg(msgQuery, append([]byte("COPY copy_atomic_doc (_id, val) FROM STDIN"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	_ = c.writeMsg(msgCopyData, textBuf.Bytes())
	_ = c.writeMsg(msgCopyFail, append([]byte("abort doc copy"), 0))
	_ = c.w.Flush()
	typ, payload, err = c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on doc CopyFail, got %q %v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateQueryCanceled {
		t.Fatalf("expected SQLSTATE 57014 on doc CopyFail, got %v", pgErr)
	}
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`SELECT COUNT(*) FROM copy_atomic_doc`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("after doc CopyFail expected 0 rows, got %+v", res)
	}
}

func TestPGWire_ExtendedBinaryExpressionOIDConsistency(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE probe (id bigint NOT NULL PRIMARY KEY, n bigint NOT NULL, f double precision NOT NULL, s text NOT NULL)`); res.err != nil {
		t.Fatalf("create probe: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO probe (id, n, f, s) VALUES (1, 10, 2.5, 'hi')`); res.err != nil {
		t.Fatalf("insert probe: %v", res.err)
	}

	// 1) Typed expressions: OIDs inferred accurately and binary encoding matches each OID.
	q := `SELECT id + 1, id > 0, id / 2, n + f, -n, CASE WHEN id = 1 THEN id ELSE s END FROM probe`
	c.writeParse("expr_bin", q, nil)
	c.writeBind("", "expr_bin", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q %v", typ, err)
	}
	cols := parseRowDescription(payload)
	wantOIDs := []uint32{OIDText, OIDBool, OIDFloat8, OIDFloat8, OIDText, OIDText}
	if len(cols) != len(wantOIDs) {
		t.Fatalf("RowDescription cols=%d, want %d", len(cols), len(wantOIDs))
	}
	for i, want := range wantOIDs {
		if cols[i].OID != want || cols[i].Format != FormatBinary {
			t.Fatalf("col[%d] = (OID=%d, fmt=%d), want (OID=%d, fmt=%d)", i, cols[i].OID, cols[i].Format, want, FormatBinary)
		}
	}

	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow, got %q %v", typ, err)
	}
	row := parseDataRow(payload)
	if len(row) != len(wantOIDs) {
		t.Fatalf("DataRow cols=%d, want %d", len(row), len(wantOIDs))
	}
	if string(row[0]) != "2" {
		t.Fatalf("col 0 (id+1 -> OIDText) binary = %x (%q), want UTF-8 %q", row[0], string(row[0]), "2")
	}
	if len(row[1]) != 1 || row[1][0] != 1 {
		t.Fatalf("col 1 (id>0) binary = %x, want bool(true)", row[1])
	}
	if len(row[2]) != 8 || math.Float64frombits(binary.BigEndian.Uint64(row[2])) != 0.5 {
		t.Fatalf("col 2 (id/2) binary = %x, want float64(0.5)", row[2])
	}
	if len(row[3]) != 8 || math.Float64frombits(binary.BigEndian.Uint64(row[3])) != 12.5 {
		t.Fatalf("col 3 (n+f) binary = %x, want float64(12.5)", row[3])
	}
	if string(row[4]) != "-10" {
		t.Fatalf("col 4 (-n -> OIDText) binary = %x (%q), want UTF-8 %q", row[4], string(row[4]), "-10")
	}
	// Fallback OIDText column returning int64(1) must encode as UTF-8 text "1", not 8 binary bytes.
	if string(row[5]) != "1" {
		t.Fatalf("col 5 (mixed CASE -> OIDText) binary = %x (%q), want UTF-8 %q", row[5], string(row[5]), "1")
	}

	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
}

func TestPGWire_RejectMultiStatementTxnControl(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// Extended protocol Parse must reject multi-statement queries, including
	// transaction control batches (per PostgreSQL protocol).
	for _, q := range []string{
		"BEGIN; SELECT 1",
		"COMMIT; SELECT 1",
		"ROLLBACK; SELECT 1",
		"SELECT 1; SELECT 1",
	} {
		c.writeParse("bad_multi", q, nil)
		c.writeSync()
		typ, payload, err := c.readMsg()
		if err != nil || typ != respError {
			t.Fatalf("query %q: expected ErrorResponse on extended multi-stmt Parse, got %q %v", q, typ, err)
		}
		if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateFeatureNotSupported {
			t.Fatalf("query %q: expected SQLSTATE 0A000 on extended multi-stmt Parse, got %v", q, pgErr)
		}
		expectReady(t, c, 'I')
	}
}

func TestPGWire_CopyExtendedIgnoresSync(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp_ext_sync (id bigint NOT NULL PRIMARY KEY, val text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// 1. Extended query client queues Parse + Bind + Execute + Sync before waiting for CopyInResponse.
	c.writeParse("copy_sync", "COPY cp_ext_sync FROM STDIN (FORMAT text)", nil)
	c.writeBind("", "copy_sync", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respCopyInResponse)

	_ = c.writeMsg(msgCopyData, []byte("1\thello\n\\.\n"))
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	expectCommandComplete(t, c, "COPY 1")

	c.writeSync()
	expectReady(t, c, 'I')

	res := c.simpleQuery(`SELECT id, val FROM cp_ext_sync ORDER BY id`)
	if res.err != nil || len(res.rows) != 1 {
		t.Fatalf("SELECT after extended COPY: %+v", res)
	}
	if string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "hello" {
		t.Fatalf("row mismatch: got (%q, %q), want (1, hello)", res.rows[0][0], res.rows[0][1])
	}

	// 2. After a COPY parse error, ErrorResponse is sent immediately before CopyDone;
	// the first Sync ends skipUntilSync, trailing pipelined COPY frames are discarded,
	// and the second Sync returns ReadyForQuery cleanly.
	c.writeParse("copy_sync_err", "COPY cp_ext_sync FROM STDIN (FORMAT text)", nil)
	c.writeBind("", "copy_sync_err", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respCopyInResponse)

	_ = c.writeMsg(msgCopyData, []byte("not_an_int\tbad\n"))
	_ = c.writeMsg(msgSync, nil)
	_ = c.writeMsg(msgCopyData, []byte("2\tignored\n"))
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.writeMsg(msgSync, nil)
	_ = c.w.Flush()

	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("expected ErrorResponse on malformed COPY data, got %q %v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("expected SQLSTATE %s on malformed COPY data, got %v", SQLStateInvalidTextRepr, pgErr)
	}
	expectReady(t, c, 'I')
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`SELECT COUNT(*) FROM cp_ext_sync`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		t.Fatalf("expected connection healthy with 1 row after failed COPY, got %+v", res)
	}
}

func TestPGWire_CopyBSONDocument(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp_bson ENGINE = document WITH (document_format = 'bson')`); res.err != nil {
		t.Fatalf("CREATE TABLE cp_bson: %v", res.err)
	}

	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_bson (_id, name, note) FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)

	_ = c.writeMsg(msgCopyData, []byte("k1\talice\thello\nk2\tbob\t\\N\n\\.\n"))
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	expectCommandComplete(t, c, "COPY 2")
	expectReady(t, c, 'I')

	res := c.simpleQuery(`SELECT _id, name, note FROM cp_bson ORDER BY _id`)
	if res.err != nil || len(res.rows) != 2 {
		t.Fatalf("SELECT after BSON COPY: %+v", res)
	}
	if string(res.rows[0][0]) != "k1" || string(res.rows[0][1]) != "alice" || string(res.rows[0][2]) != "hello" {
		t.Fatalf("row 0 mismatch: %q %q %q", res.rows[0][0], res.rows[0][1], res.rows[0][2])
	}
	if string(res.rows[1][0]) != "k2" || string(res.rows[1][1]) != "bob" || res.rows[1][2] != nil {
		t.Fatalf("row 1 mismatch: %q %q %v", res.rows[1][0], res.rows[1][1], res.rows[1][2])
	}
}

func TestPGWire_CopyTextOctalAndHexEscapes(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp_esc (id bigint NOT NULL PRIMARY KEY, val text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE cp_esc: %v", res.err)
	}

	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_esc FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)

	textData := "" +
		"1\t\\141\n" +
		"2\t\\x61\n" +
		"3\t\\x48\\145\\x6c\\154\\x6f\n" +
		"4\t\\1412_\\x612_\\xz_\\78_\\xAg\n" +
		"\\.\n"
	_ = c.writeMsg(msgCopyData, []byte(textData))
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	expectCommandComplete(t, c, "COPY 4")
	expectReady(t, c, 'I')

	res := c.simpleQuery(`SELECT id, val FROM cp_esc ORDER BY id`)
	if res.err != nil || len(res.rows) != 4 {
		t.Fatalf("SELECT after escaped COPY TEXT: %+v", res)
	}
	wants := []string{"a", "a", "Hello", "a2_a2_xz_\x078_\ng"}
	for i, want := range wants {
		if got := string(res.rows[i][1]); got != want {
			t.Fatalf("row %d mismatch: got %q, want %q", i, got, want)
		}
	}
}

func TestPGWire_SelectStarMatchesSQLProjection(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// Three-column row-schema table beginning with two bigint columns.
	if res := c.simpleQuery(`CREATE TABLE star_tbl (id bigint NOT NULL PRIMARY KEY, n bigint NOT NULL, label text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE star_tbl: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO star_tbl (id, n, label) VALUES (1, 42, 'alpha')`); res.err != nil {
		t.Fatalf("INSERT star_tbl: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE star_doc ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE star_doc: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO star_doc (_id, id, label) VALUES ('d1', 1, 'doc_alpha')`); res.err != nil {
		t.Fatalf("INSERT star_doc: %v", res.err)
	}

	// 1) Simple query SELECT * on a 3-column row-schema table must expand to declared columns
	// (id bigint, n bigint, label text), matching TreeDB/sql's actual projection.
	res := c.simpleQuery(`SELECT * FROM star_tbl`)
	if res.err != nil {
		t.Fatalf("simple SELECT * failed: %v", res.err)
	}
	if len(res.cols) != 3 {
		t.Fatalf("simple SELECT * cols=%d, want 3 (%+v)", len(res.cols), res.cols)
	}
	if res.cols[0].Name != "id" || res.cols[0].OID != OIDInt8 ||
		res.cols[1].Name != "n" || res.cols[1].OID != OIDInt8 ||
		res.cols[2].Name != "label" || res.cols[2].OID != OIDText {
		t.Fatalf("simple SELECT * RowDescription = %+v, want (id:OIDInt8, n:OIDInt8, label:OIDText)", res.cols)
	}
	if len(res.rows) != 1 || string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "42" || string(res.rows[0][2]) != "alpha" {
		t.Fatalf("simple SELECT * rows = %+v, want [1 42 alpha]", res.rows)
	}

	// 2) Extended protocol (binary format): row-schema SELECT * expands to declared columns,
	// while schemaless document SELECT * and joined SELECT * still agree with TreeDB/sql's projection.
	cases := []struct {
		name     string
		query    string
		wantCols []colDesc
		wantCol  int
		wantSub  string
	}{
		{
			name:  "row_star",
			query: `SELECT * FROM star_tbl`,
			wantCols: []colDesc{
				{Name: "id", OID: OIDInt8, Format: FormatBinary},
				{Name: "n", OID: OIDInt8, Format: FormatBinary},
				{Name: "label", OID: OIDText, Format: FormatBinary},
			},
			wantCol: 2,
			wantSub: "alpha",
		},
		{
			name:  "doc_star",
			query: `SELECT * FROM star_doc`,
			wantCols: []colDesc{
				{Name: "_id", OID: OIDText, Format: FormatBinary},
				{Name: "_doc", OID: OIDJSON, Format: FormatBinary},
			},
			wantCol: 1,
			wantSub: `"doc_alpha"`,
		},
		{
			name:  "join_star",
			query: `SELECT * FROM star_tbl a JOIN star_tbl b ON a.id = b.id`,
			wantCols: []colDesc{
				{Name: "id", OID: OIDInt8, Format: FormatBinary},
				{Name: "n", OID: OIDInt8, Format: FormatBinary},
				{Name: "label", OID: OIDText, Format: FormatBinary},
			},
			wantCol: 2,
			wantSub: "alpha",
		},
	}
	for _, tc := range cases {
		c.writeParse(tc.name, tc.query, nil)
		c.writeBind("", tc.name, nil, nil, []int16{FormatBinary})
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)

		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("%s: expected RowDescription, got %q %v", tc.name, typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != len(tc.wantCols) {
			t.Fatalf("%s: RowDescription = %+v, want %+v", tc.name, cols, tc.wantCols)
		}
		for i, want := range tc.wantCols {
			if cols[i].Name != want.Name || cols[i].OID != want.OID || cols[i].Format != want.Format {
				t.Fatalf("%s: RowDescription[%d] = %+v, want %+v", tc.name, i, cols[i], want)
			}
		}

		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("%s: expected DataRow, got %q %v", tc.name, typ, err)
		}
		row := parseDataRow(payload)
		if len(row) != len(tc.wantCols) || !strings.Contains(string(row[tc.wantCol]), tc.wantSub) {
			t.Fatalf("%s: DataRow = %q, want col[%d] containing %s", tc.name, row, tc.wantCol, tc.wantSub)
		}

		expectCommandComplete(t, c, "SELECT 1")
		expectReady(t, c, 'I')
	}
}

func TestPGWire_JoinQualifiedColumnOIDs(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE join_a (id bigint NOT NULL PRIMARY KEY, n bigint NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE join_a: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE join_b (id bigint NOT NULL PRIMARY KEY, n text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE join_b: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE join_doc ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE join_doc: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO join_a (id, n) VALUES (1, 99)`); res.err != nil {
		t.Fatalf("INSERT join_a: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO join_b (id, n) VALUES (1, 'hello')`); res.err != nil {
		t.Fatalf("INSERT join_b: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO join_doc (_id, id, n) VALUES ('d1', 1, 'docval')`); res.err != nil {
		t.Fatalf("INSERT join_doc: %v", res.err)
	}

	cases := []struct {
		name     string
		query    string
		wantText string
	}{
		{
			name:     "table_qualified",
			query:    `SELECT join_a.n, join_b.n FROM join_a JOIN join_b ON join_a.id = join_b.id`,
			wantText: "hello",
		},
		{
			name:     "alias_qualified",
			query:    `SELECT x.n, y.n FROM join_a AS x JOIN join_b AS y ON x.id = y.id`,
			wantText: "hello",
		},
		{
			name:     "schemaless_join_fallback",
			query:    `SELECT a.n, d.n FROM join_a AS a JOIN join_doc AS d ON a.id = d.id`,
			wantText: "docval",
		},
	}

	for _, tc := range cases {
		c.writeParse(tc.name, tc.query, nil)
		c.writeBind("", tc.name, nil, nil, []int16{FormatBinary})
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)

		typ, payload, err := c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("%s: expected RowDescription, got %q %v", tc.name, typ, err)
		}
		cols := parseRowDescription(payload)
		if len(cols) != 2 {
			t.Fatalf("%s: RowDescription cols=%d, want 2", tc.name, len(cols))
		}
		if cols[0].OID != OIDInt8 || cols[0].Format != FormatBinary {
			t.Fatalf("%s: col[0] = (OID=%d, fmt=%d), want (OID=%d, fmt=%d)", tc.name, cols[0].OID, cols[0].Format, OIDInt8, FormatBinary)
		}
		if cols[1].OID != OIDText || cols[1].Format != FormatBinary {
			t.Fatalf("%s: col[1] = (OID=%d, fmt=%d), want (OID=%d, fmt=%d)", tc.name, cols[1].OID, cols[1].Format, OIDText, FormatBinary)
		}

		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("%s: expected DataRow, got %q %v", tc.name, typ, err)
		}
		row := parseDataRow(payload)
		if len(row) != 2 {
			t.Fatalf("%s: DataRow cols=%d, want 2", tc.name, len(row))
		}
		if len(row[0]) != 8 || int64(binary.BigEndian.Uint64(row[0])) != 99 {
			t.Fatalf("%s: col[0] binary = %x, want int64(99)", tc.name, row[0])
		}
		if string(row[1]) != tc.wantText {
			t.Fatalf("%s: col[1] = %q (%x), want %q", tc.name, string(row[1]), row[1], tc.wantText)
		}

		expectCommandComplete(t, c, "SELECT 1")
		expectReady(t, c, 'I')
	}
}

func TestPGWire_PipelinedImplicitTxnRollback(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// 1) Document table (JSON format for MVCC): pipeline two INSERTs before a single Sync
	// where the 2nd fails with duplicate _id (23505). The 1st row must be rolled back.
	if res := c.simpleQuery(`CREATE TABLE pipe_doc ENGINE = document WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE pipe_doc: %v", res.err)
	}
	c.writeParse("ins_doc", `INSERT INTO pipe_doc (_id, val) VALUES ($1, $2)`, nil)
	c.writeBind("", "ins_doc", nil, [][]byte{[]byte("d1"), []byte("first")}, nil)
	c.writeExecute("", 0)
	c.writeBind("", "ins_doc", nil, [][]byte{[]byte("d1"), []byte("dup")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectMsg(t, c, respBindComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("doc pipeline: expected ErrorResponse on 2nd INSERT, got %q %v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateUniqueViolation {
		t.Fatalf("doc pipeline: expected SQLSTATE %s, got %v", SQLStateUniqueViolation, pgErr)
	}
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`SELECT COUNT(*) FROM pipe_doc`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("doc pipeline: expected 0 rows after rollback, got %+v", res)
	}

	// 2) Separate Parse+Bind+Execute INSERTs before Sync on a JSON document table
	// where the 2nd collides on _id. The 1st row must be rolled back.
	if res := c.simpleQuery(`CREATE TABLE pipe_doc2 ENGINE = document WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE pipe_doc2: %v", res.err)
	}
	c.writeParse("ins_doc_1", `INSERT INTO pipe_doc2 (_id, val) VALUES ($1, $2)`, nil)
	c.writeBind("", "ins_doc_1", nil, [][]byte{[]byte("k10"), []byte("a")}, nil)
	c.writeExecute("", 0)
	c.writeParse("ins_doc_2", `INSERT INTO pipe_doc2 (_id, val) VALUES ($1, $2)`, nil)
	c.writeBind("", "ins_doc_2", nil, [][]byte{[]byte("k10"), []byte("b")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("doc2 pipeline: expected ErrorResponse on 2nd INSERT, got %q %v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); pgErr.Code != SQLStateUniqueViolation {
		t.Fatalf("doc2 pipeline: expected SQLSTATE %s, got %v", SQLStateUniqueViolation, pgErr)
	}
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`SELECT COUNT(*) FROM pipe_doc2`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("doc2 pipeline: expected 0 rows after rollback, got %+v", res)
	}

	// 3) Successful pipeline: INSERT + SELECT + INSERT before Sync sees uncommitted
	// row and commits both at Sync.
	c.writeParse("sel_doc2", `SELECT val FROM pipe_doc2 WHERE _id = $1`, nil)
	c.writeBind("", "ins_doc_1", nil, [][]byte{[]byte("k1"), []byte("one")}, nil)
	c.writeExecute("", 0)
	c.writeBind("", "sel_doc2", nil, [][]byte{[]byte("k1")}, nil)
	c.writeExecute("", 0)
	c.writeBind("", "ins_doc_1", nil, [][]byte{[]byte("k2"), []byte("two")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("pipeline read-your-writes: expected DataRow, got %q %v", typ, err)
	}
	if row := parseDataRow(payload); len(row) != 1 || string(row[0]) != "one" {
		t.Fatalf("pipeline read-your-writes: got %q, want one", row)
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`SELECT COUNT(*) FROM pipe_doc2`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "2" {
		t.Fatalf("pipeline commit: expected 2 rows after Sync, got %+v", res)
	}

	// 4) Single-statement extended INSERT on a template-v1 row-schema table still succeeds
	// via fallback when legacy multi-doc txns reject template-v1.
	if res := c.simpleQuery(`CREATE TABLE pipe_row (id bigint NOT NULL PRIMARY KEY, val text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE pipe_row: %v", res.err)
	}
	c.writeParse("ins_row", `INSERT INTO pipe_row (id, val) VALUES ($1, $2)`, nil)
	c.writeBind("", "ins_row", nil, [][]byte{[]byte("1"), []byte("ok")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectReady(t, c, 'I')
	if res := c.simpleQuery(`SELECT val FROM pipe_row WHERE id = 1`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "ok" {
		t.Fatalf("template-v1 fallback INSERT: got %+v", res)
	}
}

func TestPGWire_BeginIsolationLevelAndReadOnlyWhitespace(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE txn_opts ENGINE = document WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE txn_opts: %v", res.err)
	}

	// 1) Unsupported isolation levels and modes must fail closed with 0A000 and remain idle.
	rejected := []string{
		"BEGIN ISOLATION LEVEL READ UNCOMMITTED",
		"BEGIN DEFERRABLE",
		"BEGIN NOT DEFERRABLE",
		"BEGIN BOGUS_MODE",
	}
	for _, stmt := range rejected {
		res := c.simpleQuery(stmt)
		if res.err == nil {
			t.Fatalf("%q: expected error, got nil (txState=%q)", stmt, c.state)
		}
		if res.err.Code != SQLStateFeatureNotSupported {
			t.Fatalf("%q: expected SQLSTATE %s, got %v", stmt, SQLStateFeatureNotSupported, res.err)
		}
		if c.state != 'I' {
			t.Fatalf("%q: expected idle state 'I', got %q", stmt, c.state)
		}
	}

	// 2) REPEATABLE READ maps to snapshot isolation and succeeds.
	if res := c.simpleQuery("BEGIN ISOLATION LEVEL REPEATABLE READ"); res.err != nil || c.state != 'T' {
		t.Fatalf("BEGIN REPEATABLE READ failed: err=%v state=%q", res.err, c.state)
	}
	if res := c.simpleQuery(`INSERT INTO txn_opts (_id, val) VALUES ('1', 'ok')`); res.err != nil {
		t.Fatalf("INSERT in REPEATABLE READ: %v", res.err)
	}
	if res := c.simpleQuery("COMMIT"); res.err != nil || c.state != 'I' {
		t.Fatalf("COMMIT failed: err=%v state=%q", res.err, c.state)
	}

	// 3) READ ONLY separated by newline, tabs, multiple spaces, or comments must enforce read-only.
	readOnlyStmts := []string{
		"BEGIN READ\nONLY",
		"BEGIN\tREAD\t\tONLY",
		"BEGIN /* comment */ READ /* mid */ ONLY",
		"START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ\nONLY",
	}
	for _, stmt := range readOnlyStmts {
		if res := c.simpleQuery(stmt); res.err != nil || c.state != 'T' {
			t.Fatalf("%q: expected BEGIN success in 'T', got err=%v state=%q", stmt, res.err, c.state)
		}
		res := c.simpleQuery(`INSERT INTO txn_opts (_id, val) VALUES ('2', 'should_fail')`)
		if res.err == nil {
			t.Fatalf("%q: expected INSERT to fail in read-only transaction, got nil", stmt)
		}
		if res.err.Code != SQLStateReadOnlySQLTransaction {
			t.Fatalf("%q: expected SQLSTATE %s on write in read-only tx, got %v", stmt, SQLStateReadOnlySQLTransaction, res.err)
		}
		if c.state != 'E' {
			t.Fatalf("%q: expected failed tx state 'E', got %q", stmt, c.state)
		}
		if rb := c.simpleQuery("ROLLBACK"); rb.err != nil || c.state != 'I' {
			t.Fatalf("%q: ROLLBACK failed: err=%v state=%q", stmt, rb.err, c.state)
		}
	}

	if res := c.simpleQuery(`SELECT COUNT(*) FROM txn_opts`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		t.Fatalf("expected 1 row in txn_opts, got %+v", res)
	}
}

func TestPGWire_SchemalessAggregateBinaryOIDs(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE agg_doc ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE agg_doc: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO agg_doc (_id, n, label) VALUES ('d1', 1.5, 'hello')`); res.err != nil {
		t.Fatalf("INSERT agg_doc d1: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO agg_doc (_id, n, label) VALUES ('d2', 2.5, 'world')`); res.err != nil {
		t.Fatalf("INSERT agg_doc d2: %v", res.err)
	}

	// Binary extended query on schemaless document aggregates must advertise OIDText (25),
	// not OIDInt8 (20), and transmit UTF-8 text bytes ("4", "hello") matching OIDText.
	c.writeParse("agg_doc_q", `SELECT SUM(n), MIN(label) FROM agg_doc`, nil)
	c.writeBind("", "agg_doc_q", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("agg_doc: expected RowDescription, got %q %v", typ, err)
	}
	cols := parseRowDescription(payload)
	if len(cols) != 2 {
		t.Fatalf("agg_doc: RowDescription cols=%d, want 2", len(cols))
	}
	if cols[0].OID != OIDText || cols[0].Format != FormatBinary {
		t.Fatalf("agg_doc: SUM(n) col = (OID=%d, fmt=%d), want (OID=%d, fmt=%d)", cols[0].OID, cols[0].Format, OIDText, FormatBinary)
	}
	if cols[1].OID != OIDText || cols[1].Format != FormatBinary {
		t.Fatalf("agg_doc: MIN(label) col = (OID=%d, fmt=%d), want (OID=%d, fmt=%d)", cols[1].OID, cols[1].Format, OIDText, FormatBinary)
	}

	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("agg_doc: expected DataRow, got %q %v", typ, err)
	}
	row := parseDataRow(payload)
	if len(row) != 2 {
		t.Fatalf("agg_doc: DataRow cols=%d, want 2", len(row))
	}
	if string(row[0]) != "4" {
		t.Fatalf("agg_doc: SUM(n) = %q (%x), want %q", string(row[0]), row[0], "4")
	}
	if string(row[1]) != "hello" {
		t.Fatalf("agg_doc: MIN(label) = %q (%x), want %q", string(row[1]), row[1], "hello")
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')

	// Typed RowSchema table: MIN(n) preserves concrete OIDInt8 (20), while integer
	// SUM(n) advertises OIDText (25) because integer sums can exceed signed int64.
	if res := c.simpleQuery(`CREATE TABLE agg_row (id bigint NOT NULL PRIMARY KEY, n bigint NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE agg_row: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO agg_row (id, n) VALUES (1, 10), (2, 20)`); res.err != nil {
		t.Fatalf("INSERT agg_row: %v", res.err)
	}
	c.writeParse("agg_row_q", `SELECT SUM(n), MIN(n) FROM agg_row`, nil)
	c.writeBind("", "agg_row_q", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("agg_row: expected RowDescription, got %q %v", typ, err)
	}
	cols = parseRowDescription(payload)
	if len(cols) != 2 || cols[0].OID != OIDText || cols[1].OID != OIDInt8 {
		t.Fatalf("agg_row: RowDescription = %+v, want (OIDText=%d, OIDInt8=%d)", cols, OIDText, OIDInt8)
	}
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("agg_row: expected DataRow, got %q %v", typ, err)
	}
	row = parseDataRow(payload)
	if len(row) != 2 || string(row[0]) != "30" ||
		len(row[1]) != 8 || int64(binary.BigEndian.Uint64(row[1])) != 10 {
		t.Fatalf("agg_row: binary values = (%q/%x, %x), want (\"30\", 10)", string(row[0]), row[0], row[1])
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
}

func TestPGWire_RejectUnsupportedSetTransactionModes(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE set_txn_test ENGINE = document WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE set_txn_test: %v", res.err)
	}

	// 1) Inside an active transaction, unsupported SET TRANSACTION isolation levels must be rejected with 0A000
	// and transition the transaction into failed ('E') state until ROLLBACK restores 'I'.
	if res := c.simpleQuery("BEGIN"); res.err != nil || c.state != 'T' {
		t.Fatalf("BEGIN failed: err=%v state=%q", res.err, c.state)
	}
	res := c.simpleQuery("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED")
	if res.err == nil || res.err.Code != SQLStateFeatureNotSupported {
		t.Fatalf("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED: expected SQLSTATE %s, got %v", SQLStateFeatureNotSupported, res.err)
	}
	if c.state != 'E' {
		t.Fatalf("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED: expected failed tx state 'E', got %q", c.state)
	}
	if ins := c.simpleQuery(`INSERT INTO set_txn_test (_id, val) VALUES ('1', 'blocked')`); ins.err == nil || ins.err.Code != SQLStateInFailedTxn {
		t.Fatalf("INSERT after failed SET TRANSACTION: expected SQLSTATE %s, got %v", SQLStateInFailedTxn, ins.err)
	}
	if rb := c.simpleQuery("ROLLBACK"); rb.err != nil || c.state != 'I' {
		t.Fatalf("ROLLBACK failed: err=%v state=%q", rb.err, c.state)
	}

	// 2) SET TRANSACTION outside an active transaction returns 25P01 and remains idle.
	for _, stmt := range []string{
		"SET TRANSACTION READ ONLY",
		"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
	} {
		r := c.simpleQuery(stmt)
		if r.err == nil || r.err.Code != SQLStateNoActiveSQLTransaction {
			t.Fatalf("%q outside txn: expected SQLSTATE %s, got %v", stmt, SQLStateNoActiveSQLTransaction, r.err)
		}
		if c.state != 'I' {
			t.Fatalf("%q outside txn: expected idle state 'I', got %q", stmt, c.state)
		}
	}

	// 3) Unsupported transaction-mode SET statements outside an active transaction must fail closed with 0A000 and remain idle.
	rejected := []string{
		"SET TRANSACTION DEFERRABLE",
		"SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
		"SET default_transaction_isolation = 'serializable'",
		"SET default_transaction_isolation='serializable'",
		"SET default_transaction_read_only = on",
		"SET default_transaction_deferrable = on",
		"SET transaction_isolation = 'serializable'",
		"SET transaction_read_only = on",
		"SET transaction_deferrable = on",
		"SET LOCAL transaction_read_only = on",
		"SET SESSION default_transaction_isolation TO 'serializable'",
	}
	for _, stmt := range rejected {
		r := c.simpleQuery(stmt)
		if r.err == nil || r.err.Code != SQLStateFeatureNotSupported {
			t.Fatalf("%q: expected SQLSTATE %s, got %v", stmt, SQLStateFeatureNotSupported, r.err)
		}
		if c.state != 'I' {
			t.Fatalf("%q: expected idle state 'I', got %q", stmt, c.state)
		}
	}

	// 3) Standard client handshake SET commands must continue to succeed.
	allowed := []string{
		"SET client_encoding = 'UTF8'",
		"SET application_name = 'pgwire-test'",
		"SET extra_float_digits = 3",
		"SET DateStyle = 'ISO, MDY'",
		"SET TimeZone = 'UTC'",
		"SET search_path = public",
		"SET statement_timeout = 0",
	}
	for _, stmt := range allowed {
		if r := c.simpleQuery(stmt); r.err != nil || c.state != 'I' {
			t.Fatalf("%q: expected success in 'I', got err=%v state=%q", stmt, r.err, c.state)
		}
	}
}

func TestPGWire_SchemalessCaseBinaryOIDFallback(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE probe ENGINE = document`); res.err != nil {
		t.Fatalf("CREATE TABLE probe: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO probe (_id, n, label) VALUES ('p1', 2, 'hello')`); res.err != nil {
		t.Fatalf("INSERT probe: %v", res.err)
	}

	// CASE with a known int branch and an unknown schemaless column branch must fall back
	// to OIDText (25) rather than advertising OIDInt8 (20) for raw string bytes.
	c.writeParse("case_unknown", `SELECT CASE WHEN n = 1 THEN 0 ELSE label END FROM probe`, nil)
	c.writeBind("", "case_unknown", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("case_unknown: expected RowDescription, got %q %v", typ, err)
	}
	cols := parseRowDescription(payload)
	if len(cols) != 1 || cols[0].OID != OIDText || cols[0].Format != FormatBinary {
		t.Fatalf("case_unknown: RowDescription = %+v, want single OIDText(%d) FormatBinary", cols, OIDText)
	}

	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("case_unknown: expected DataRow, got %q %v", typ, err)
	}
	row := parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != "hello" {
		t.Fatalf("case_unknown: DataRow = %q (%x), want %q", row, row, "hello")
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')

	// Explicit NULL literal branch must still be ignored so known arms retain OIDInt8 (20).
	c.writeParse("case_null", `SELECT CASE WHEN n = 2 THEN 42 ELSE NULL END FROM probe`, nil)
	c.writeBind("", "case_null", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("case_null: expected RowDescription, got %q %v", typ, err)
	}
	cols = parseRowDescription(payload)
	if len(cols) != 1 || cols[0].OID != OIDInt8 || cols[0].Format != FormatBinary {
		t.Fatalf("case_null: RowDescription = %+v, want single OIDInt8(%d) FormatBinary", cols, OIDInt8)
	}

	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("case_null: expected DataRow, got %q %v", typ, err)
	}
	row = parseDataRow(payload)
	if len(row) != 1 || len(row[0]) != 8 || int64(binary.BigEndian.Uint64(row[0])) != 42 {
		t.Fatalf("case_null: DataRow = %x, want big-endian int64 42", row)
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
}

func TestPGWire_Uint64ColumnUsesOIDTextAndPreservesFullRange(t *testing.T) {
	if got := rowColTypeToOID(collections.RowColUint64); got != OIDText {
		t.Fatalf("rowColTypeToOID(RowColUint64) = %d, want OIDText (%d)", got, OIDText)
	}
	if got := rowColTypeToParamOID(collections.RowColUint64); got != OIDInt8 {
		t.Fatalf("rowColTypeToParamOID(RowColUint64) = %d, want OIDInt8 (%d)", got, OIDInt8)
	}

	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE u64_vals (id bigint NOT NULL PRIMARY KEY, u uint64 NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO u64_vals (id, u) VALUES (1, 18446744073709551615), (2, 42)`); res.err != nil {
		t.Fatalf("INSERT: %v", res.err)
	}

	// Extended query requesting binary format for the uint64 column must advertise
	// OIDText (25) and transmit exact ASCII decimal digits for both >MaxInt64 and <=MaxInt64.
	c.writeParse("q_u64", `SELECT u FROM u64_vals ORDER BY id`, nil)
	c.writeBind("", "q_u64", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q %v", typ, err)
	}
	cols := parseRowDescription(payload)
	if len(cols) != 1 || cols[0].OID != OIDText || cols[0].Format != FormatBinary {
		t.Fatalf("RowDescription = %+v, want single OIDText(%d) FormatBinary", cols, OIDText)
	}

	want := []string{"18446744073709551615", "42"}
	for i, w := range want {
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("row %d: expected DataRow, got %q %v", i, typ, err)
		}
		row := parseDataRow(payload)
		if len(row) != 1 || string(row[0]) != w {
			t.Fatalf("row %d: DataRow = %q (%x), want %q", i, row, row, w)
		}
	}
	expectCommandComplete(t, c, "SELECT 2")
	expectReady(t, c, 'I')

	// Simple text query must also return the exact uint64 values with OIDText.
	res := c.simpleQuery(`SELECT u FROM u64_vals ORDER BY id`)
	if res.err != nil {
		t.Fatalf("simple SELECT u64: %v", res.err)
	}
	if len(res.cols) != 1 || res.cols[0].OID != OIDText {
		t.Fatalf("simple cols = %+v, want OIDText(%d)", res.cols, OIDText)
	}
	if len(res.rows) != 2 || string(res.rows[0][0]) != "18446744073709551615" || string(res.rows[1][0]) != "42" {
		t.Fatalf("simple rows = %q, want [18446744073709551615, 42]", res.rows)
	}

	// Extended query with omitted Parse param OID filtering on a uint64 column
	// must infer OIDInt8 for $1 so text parameter "42" decodes numerically and matches.
	c.writeParse("q_u64_param", `SELECT id FROM u64_vals WHERE u = $1`, nil)
	c.writeDescribe('S', "q_u64_param")
	c.writeBind("", "q_u64_param", []int16{FormatText}, [][]byte{[]byte("42")}, []int16{FormatText})
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("expected ParameterDescription, got %q %v", typ, err)
	}
	if len(payload) != 6 || binary.BigEndian.Uint16(payload[:2]) != 1 || binary.BigEndian.Uint32(payload[2:6]) != OIDInt8 {
		t.Fatalf("ParameterDescription = %x, want 1x OIDInt8(%d)", payload, OIDInt8)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respBindComplete)

	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected matching DataRow for u = $1 ('42'), got %q %v", typ, err)
	}
	matchRow := parseDataRow(payload)
	if len(matchRow) != 1 || string(matchRow[0]) != "2" {
		t.Fatalf("u = $1 ('42') row = %q, want [\"2\"]", matchRow)
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
}

func TestPGWire_ChainedTxnTerminationAndOptions(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE chain_t WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// BEGIN -> INSERT -> COMMIT AND CHAIN commits row 1 and immediately starts a new tx ('T').
	if res := c.simpleQuery(`BEGIN`); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`INSERT INTO chain_t (_id, v) VALUES ('1', 'committed1')`); res.err != nil || res.state != 'T' {
		t.Fatalf("INSERT 1: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`COMMIT AND CHAIN`); res.err != nil || res.state != 'T' || res.tag != "COMMIT" {
		t.Fatalf("COMMIT AND CHAIN: err=%v state=%q tag=%q, want COMMIT and 'T'", res.err, res.state, res.tag)
	}
	// Insert row 2 in the chained tx, then ROLLBACK WORK AND CHAIN to discard it and keep 'T'.
	if res := c.simpleQuery(`INSERT INTO chain_t (_id, v) VALUES ('2', 'rolledback2')`); res.err != nil || res.state != 'T' {
		t.Fatalf("INSERT 2: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`ROLLBACK WORK AND CHAIN`); res.err != nil || res.state != 'T' || res.tag != "ROLLBACK" {
		t.Fatalf("ROLLBACK WORK AND CHAIN: err=%v state=%q tag=%q, want ROLLBACK and 'T'", res.err, res.state, res.tag)
	}
	// Insert row 3 in the third chained tx, then COMMIT TRANSACTION AND NO CHAIN to finish in 'I'.
	if res := c.simpleQuery(`INSERT INTO chain_t (_id, v) VALUES ('3', 'committed3')`); res.err != nil || res.state != 'T' {
		t.Fatalf("INSERT 3: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`COMMIT TRANSACTION AND NO CHAIN`); res.err != nil || res.state != 'I' || res.tag != "COMMIT" {
		t.Fatalf("COMMIT TRANSACTION AND NO CHAIN: err=%v state=%q tag=%q", res.err, res.state, res.tag)
	}
	check := c.simpleQuery(`SELECT _id FROM chain_t ORDER BY _id`)
	if check.err != nil || len(check.rows) != 2 || string(check.rows[0][0]) != "1" || string(check.rows[1][0]) != "3" {
		t.Fatalf("after chained txns: rows = %q err = %v, want [1, 3]", check.rows, check.err)
	}

	// COMMIT AND CHAIN / ROLLBACK AND CHAIN outside a transaction return 25P01 cleanly.
	for _, stmt := range []string{`COMMIT AND CHAIN`, `ROLLBACK AND CHAIN`} {
		r := c.simpleQuery(stmt)
		if r.err == nil || r.err.Code != SQLStateNoActiveSQLTransaction || r.state != 'I' {
			t.Fatalf("%s outside txn: err=%v state=%q, want 25P01 and 'I'", stmt, r.err, r.state)
		}
	}
	// Unknown trailing tokens on COMMIT/ROLLBACK outside a transaction still fail with 0A000 cleanly.
	for _, stmt := range []string{`COMMIT PREPARED 'x'`, `COMMIT AND CHAIN EXTRA`} {
		r := c.simpleQuery(stmt)
		if r.err == nil || r.err.Code != SQLStateFeatureNotSupported || r.state != 'I' {
			t.Fatalf("%s outside txn: err=%v state=%q, want 0A000 and 'I'", stmt, r.err, r.state)
		}
	}
	// Savepoint statements outside an active transaction return SQLSTATE 25P01 cleanly.
	for _, stmt := range []string{`SAVEPOINT sp1`, `ROLLBACK TRANSACTION TO SAVEPOINT sp1`, `RELEASE SAVEPOINT sp1`} {
		r := c.simpleQuery(stmt)
		if r.err == nil || r.err.Code != SQLStateNoActiveSQLTransaction || r.state != 'I' {
			t.Fatalf("%s outside txn: err=%v state=%q, want 25P01 and 'I'", stmt, r.err, r.state)
		}
	}
}

func TestPGWire_ParseParamIndexLimit(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE probe (id bigint NOT NULL PRIMARY KEY)`); res.err != nil {
		t.Fatalf("CREATE TABLE probe: %v", res.err)
	}

	for _, tc := range []struct {
		name  string
		query string
	}{
		{name: "huge_param_index", query: `SELECT $1000000000000000000 FROM probe`},
		{name: "uint16_overflow_param_index", query: `SELECT $65536 FROM probe`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c.writeParse(tc.name, tc.query, nil)
			c.writeDescribe('S', tc.name)
			c.writeSync()

			typ, payload, err := c.readMsg()
			if err != nil {
				t.Fatalf("readMsg: %v", err)
			}
			if typ != respError {
				t.Fatalf("expected ErrorResponse for %q, got %q", tc.query, typ)
			}
			pgErr := parseErrorPayload(payload)
			if pgErr.Code != SQLStateProgramLimitExceeded {
				t.Fatalf("ErrorResponse code = %q (%s), want %q", pgErr.Code, pgErr.Message, SQLStateProgramLimitExceeded)
			}
			expectReady(t, c, 'I')
		})
	}

	// Verify connection remains healthy after rejecting oversized parameter indexes.
	if res := c.simpleQuery(`SELECT 1`); res.err != nil {
		t.Fatalf("follow-up query failed: %v", res.err)
	}
}

func TestPGWire_SumIntOverflowBinary(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE big_ints (id bigint NOT NULL PRIMARY KEY, n bigint NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE big_ints: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO big_ints (id, n) VALUES (1, 9223372036854775807), (2, 9223372036854775807)`); res.err != nil {
		t.Fatalf("INSERT big_ints: %v", res.err)
	}

	c.writeParse("sum_big", `SELECT SUM(n) FROM big_ints`, nil)
	c.writeBind("", "sum_big", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q %v", typ, err)
	}
	cols := parseRowDescription(payload)
	if len(cols) != 1 || cols[0].OID != OIDText || cols[0].Format != FormatBinary {
		t.Fatalf("RowDescription = %+v, want 1 col (OIDText=%d, FormatBinary=%d)", cols, OIDText, FormatBinary)
	}

	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow, got %q %v", typ, err)
	}
	row := parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != "18446744073709551614" {
		t.Fatalf("SUM(n) = %q (%x), want %q", string(row[0]), row[0], "18446744073709551614")
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
}

func TestPGWire_CopyCancelStalledProducer(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE copy_cancel (id bigint NOT NULL PRIMARY KEY, v text)`); res.err != nil {
		t.Fatalf("CREATE TABLE copy_cancel: %v", res.err)
	}

	// Start COPY FROM STDIN and pause after CopyInResponse without sending CopyData/CopyDone.
	if err := c.writeMsg(msgQuery, append([]byte("COPY copy_cancel FROM STDIN"), 0)); err != nil {
		t.Fatalf("write COPY query: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush COPY query: %v", err)
	}
	expectMsg(t, c, respCopyInResponse)

	// Send CancelRequest on a second connection.
	cancelConn, err := net.Dial("tcp", env.addr)
	if err != nil {
		t.Fatalf("dial cancel: %v", err)
	}
	var cancelPkt [16]byte
	binary.BigEndian.PutUint32(cancelPkt[0:4], 16)
	binary.BigEndian.PutUint32(cancelPkt[4:8], CancelRequestCode)
	binary.BigEndian.PutUint32(cancelPkt[8:12], uint32(c.pid))
	binary.BigEndian.PutUint32(cancelPkt[12:16], uint32(c.secret))
	if _, err := cancelConn.Write(cancelPkt[:]); err != nil {
		_ = cancelConn.Close()
		t.Fatalf("write cancel: %v", err)
	}
	_ = cancelConn.Close()

	// The stalled COPY must promptly return ErrorResponse(57014) + ReadyForQuery('I') without hanging.
	_ = c.nc.SetReadDeadline(time.Now().Add(3 * time.Second))
	defer func() { _ = c.nc.SetReadDeadline(time.Time{}) }()

	typ, payload, err := c.readMsg()
	if err != nil {
		t.Fatalf("readMsg after cancel: %v", err)
	}
	if typ != respError {
		t.Fatalf("expected ErrorResponse after cancel, got %q", typ)
	}
	pgErr := parseErrorPayload(payload)
	if pgErr.Code != SQLStateQueryCanceled {
		t.Fatalf("ErrorResponse code = %q (%s), want %q", pgErr.Code, pgErr.Message, SQLStateQueryCanceled)
	}
	expectReady(t, c, 'I')

	// Verify the connection's read deadline was cleared and subsequent queries succeed.
	check := c.simpleQuery(`SELECT count(*) FROM copy_cancel`)
	if check.err != nil || len(check.rows) != 1 || string(check.rows[0][0]) != "0" {
		t.Fatalf("post-cancel query: rows=%q err=%v, want count 0", check.rows, check.err)
	}
}

func TestPGWire_AbsMinInt64Binary(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE abs_ints (id bigint NOT NULL PRIMARY KEY, n bigint NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE abs_ints: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO abs_ints (id, n) VALUES (1, -9223372036854775808), (2, -42)`); res.err != nil {
		t.Fatalf("INSERT abs_ints: %v", res.err)
	}

	c.writeParse("abs_big", `SELECT ABS(n) FROM abs_ints ORDER BY id`, nil)
	c.writeBind("", "abs_big", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q %v", typ, err)
	}
	cols := parseRowDescription(payload)
	if len(cols) != 1 || cols[0].OID != OIDText || cols[0].Format != FormatBinary {
		t.Fatalf("RowDescription = %+v, want 1 col (OIDText=%d, FormatBinary=%d)", cols, OIDText, FormatBinary)
	}

	wantRows := []string{"9223372036854775808", "42"}
	for i, want := range wantRows {
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("row %d: expected DataRow, got %q %v", i, typ, err)
		}
		row := parseDataRow(payload)
		if len(row) != 1 || string(row[0]) != want {
			t.Fatalf("row %d: ABS(n) = %q (%x), want %q", i, string(row[0]), row[0], want)
		}
	}
	expectCommandComplete(t, c, "SELECT 2")
	expectReady(t, c, 'I')
}

func TestPGWire_UnaryNegAndIntArithPromotionBinary(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE arith_ints (id bigint NOT NULL PRIMARY KEY, n bigint NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE arith_ints: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO arith_ints (id, n) VALUES (1, -9223372036854775808), (2, 5)`); res.err != nil {
		t.Fatalf("INSERT arith_ints: %v", res.err)
	}

	// Unary negation of MinInt64 promotes to uint64(9223372036854775808);
	// RowDescription must advertise OIDText (25) and transmit exact decimal text in binary format.
	c.writeParse("neg_min", `SELECT -n FROM arith_ints ORDER BY id`, nil)
	c.writeBind("", "neg_min", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q %v", typ, err)
	}
	cols := parseRowDescription(payload)
	if len(cols) != 1 || cols[0].OID != OIDText || cols[0].Format != FormatBinary {
		t.Fatalf("RowDescription = %+v, want 1 col (OIDText=%d, FormatBinary=%d)", cols, OIDText, FormatBinary)
	}

	wantNeg := []string{"9223372036854775808", "-5"}
	for i, want := range wantNeg {
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("row %d: expected DataRow, got %q %v", i, typ, err)
		}
		row := parseDataRow(payload)
		if len(row) != 1 || string(row[0]) != want {
			t.Fatalf("row %d: -n = %q (%x), want %q", i, string(row[0]), row[0], want)
		}
	}
	expectCommandComplete(t, c, "SELECT 2")
	expectReady(t, c, 'I')

	// Binary +, -, * on integer operands advertise OIDText (25) so overflow promotions
	// match their advertised wire type cleanly in binary format.
	c.writeParse("int_arith", `SELECT n + 1, n - 1, n * 2 FROM arith_ints WHERE id = 2`, nil)
	c.writeBind("", "int_arith", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)

	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q %v", typ, err)
	}
	cols = parseRowDescription(payload)
	if len(cols) != 3 {
		t.Fatalf("RowDescription cols=%d, want 3", len(cols))
	}
	for i, col := range cols {
		if col.OID != OIDText || col.Format != FormatBinary {
			t.Fatalf("col[%d] = (OID=%d, fmt=%d), want (OIDText=%d, FormatBinary=%d)", i, col.OID, col.Format, OIDText, FormatBinary)
		}
	}

	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow, got %q %v", typ, err)
	}
	row := parseDataRow(payload)
	wantArith := []string{"6", "4", "10"}
	if len(row) != len(wantArith) {
		t.Fatalf("DataRow cols=%d, want %d", len(row), len(wantArith))
	}
	for i, want := range wantArith {
		if string(row[i]) != want {
			t.Fatalf("arith col[%d] = %q (%x), want %q", i, string(row[i]), row[i], want)
		}
	}
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
}

func TestPGWire_UnixSocketActiveListenerNotUnlinked(t *testing.T) {
	tmpDir := t.TempDir()
	sockPath := filepath.Join(shortUnixSocketDir(t), "active.sock")

	opts := treedb.OptionsFor(treedb.ProfileFast, filepath.Join(tmpDir, "db"))
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	mgr := collections.NewCollectionManager(backend)
	defer mgr.Close()

	srv1 := New(mgr, Config{})
	ln1, err := srv1.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("srv1.Listen unix: %v", err)
	}
	done1 := make(chan error, 1)
	go func() { done1 <- srv1.Serve(ln1) }()
	defer func() {
		_ = srv1.Close()
		<-done1
	}()

	// Verify server 1 accepts connections.
	c1 := dialPG(t, "unix", sockPath, false)
	if res := c1.simpleQuery("SELECT 1"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		c1.close()
		t.Fatalf("srv1 initial SELECT 1: %+v", res)
	}
	c1.close()

	// Attempting to start a second server on the same active socket path must fail
	// without unlinking server 1's socket.
	srv2 := New(mgr, Config{})
	defer srv2.Close()
	if ln2, err := srv2.Listen("unix", sockPath); err == nil {
		_ = ln2.Close()
		t.Fatalf("expected srv2.Listen on active unix socket %q to fail", sockPath)
	}

	// Verify server 1's socket is still intact and accepts new connections cleanly.
	c2 := dialPG(t, "unix", sockPath, false)
	defer c2.close()
	if res := c2.simpleQuery("SELECT 1"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		t.Fatalf("srv1 post-conflict SELECT 1: %+v", res)
	}
}

// --- 7. Benchmarks ---

func setupBenchTable(b *testing.B, rows int64) (*testEnv, *pgClient) {
	b.Helper()
	env := startTestServer(b, Config{DefaultEngine: "row"})
	c := dialPG(b, "tcp", env.addr, false)
	b.Cleanup(c.close)

	if res := c.simpleQuery(`CREATE TABLE bench (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)`); res.err != nil {
		b.Fatal(res.err)
	}
	if rows > 0 {
		seedCopyBinary(b, c, "bench", 0, rows, 128, 128)
	}
	return env, c
}

func BenchmarkPGWire_PointLookupSimple(b *testing.B) {
	const numRows = 1000
	_, c := setupBenchTable(b, numRows)

	queries := make([]string, numRows)
	for i := 0; i < numRows; i++ {
		queries[i] = fmt.Sprintf("SELECT id, bucket, payload FROM bench WHERE id = %d", i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := c.simpleQuery(queries[i%numRows])
		if res.err != nil || len(res.rows) != 1 {
			b.Fatalf("simple lookup failed: %+v", res)
		}
	}
}

func BenchmarkPGWire_PointLookupExtendedBinary(b *testing.B) {
	const numRows = 1000
	_, c := setupBenchTable(b, numRows)

	c.writeParse("q", "SELECT id, bucket, payload FROM bench WHERE id = $1", []uint32{OIDInt8})
	c.writeSync()
	expectMsg(b, c, respParseComplete)
	expectReady(b, c, 'I')

	params := make([][][]byte, numRows)
	for i := 0; i < numRows; i++ {
		params[i] = [][]byte{packInt64(int64(i))}
	}
	fmts := []int16{FormatBinary}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.writeBind("", "q", fmts, params[i%numRows], fmts)
		c.writeExecute("", 0)
		c.writeSync()
		expectMsg(b, c, respBindComplete)
		expectMsg(b, c, respDataRow)
		expectMsg(b, c, respCommandComplete)
		expectReady(b, c, 'I')
	}
}

func BenchmarkPGWire_Range8ExtendedBinary(b *testing.B) {
	const numRows = 1000
	_, c := setupBenchTable(b, numRows)

	c.writeParse("r8", "SELECT id, bucket, payload FROM bench WHERE id >= $1 AND id < $2 ORDER BY id", []uint32{OIDInt8, OIDInt8})
	c.writeSync()
	expectMsg(b, c, respParseComplete)
	expectReady(b, c, 'I')

	const span = numRows - 16
	params := make([][][]byte, span)
	for i := 0; i < span; i++ {
		params[i] = [][]byte{packInt64(int64(i)), packInt64(int64(i + 8))}
	}
	fmts := []int16{FormatBinary}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.writeBind("", "r8", fmts, params[i%span], fmts)
		c.writeExecute("", 0)
		c.writeSync()
		expectMsg(b, c, respBindComplete)
		for r := 0; r < 8; r++ {
			expectMsg(b, c, respDataRow)
		}
		expectMsg(b, c, respCommandComplete)
		expectReady(b, c, 'I')
	}
}

func BenchmarkPGWire_CopyBinary(b *testing.B) {
	_, c := setupBenchTable(b, 0)
	const batchRows = 500
	baseID := int64(0)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		pkt := buildCopyBinaryPacket(baseID, batchRows, 128, 128)
		baseID += batchRows
		b.StartTimer()

		_ = c.writeMsg(msgQuery, append([]byte("COPY bench FROM STDIN (FORMAT binary)"), 0))
		_ = c.w.Flush()
		expectMsg(b, c, respCopyInResponse)
		_ = c.writeMsg(msgCopyData, pkt)
		_ = c.writeMsg(msgCopyDone, nil)
		_ = c.w.Flush()
		expectMsg(b, c, respCommandComplete)
		expectReady(b, c, 'I')
	}
}

// --- Wire assertion helpers ---

func expectMsg(tb testing.TB, c *pgClient, want byte) {
	tb.Helper()
	typ, payload, err := c.readMsg()
	if err != nil {
		tb.Fatalf("readMsg want %q: %v", want, err)
	}
	if typ != want {
		if typ == respError {
			tb.Fatalf("got ErrorResponse %v, want %q", parseErrorPayload(payload), want)
		}
		tb.Fatalf("got msg %q, want %q", typ, want)
	}
}

func expectCommandComplete(tb testing.TB, c *pgClient, wantTag string) {
	tb.Helper()
	typ, payload, err := c.readMsg()
	if err != nil {
		tb.Fatalf("readMsg want CommandComplete: %v", err)
	}
	if typ != respCommandComplete {
		if typ == respError {
			tb.Fatalf("got ErrorResponse %v, want CommandComplete(%q)", parseErrorPayload(payload), wantTag)
		}
		tb.Fatalf("got msg %q, want CommandComplete(%q)", typ, wantTag)
	}
	tag, _, _ := readCString(payload, 0)
	if tag != wantTag {
		tb.Fatalf("CommandComplete tag = %q, want %q", tag, wantTag)
	}
}

func expectReady(tb testing.TB, c *pgClient, wantState byte) {
	tb.Helper()
	typ, payload, err := c.readMsg()
	if err != nil {
		tb.Fatalf("readMsg want ReadyForQuery: %v", err)
	}
	if typ != respReadyForQuery {
		tb.Fatalf("got msg %q, want ReadyForQuery", typ)
	}
	if len(payload) != 1 || payload[0] != wantState {
		tb.Fatalf("ReadyForQuery state = %q, want %q", payload, wantState)
	}
	c.state = payload[0]
}

func TestPGWire_ExtendedPositionalInsertInfersParamOIDs(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	res := c.simpleQuery(`CREATE TABLE t (n INT, flag BOOL)`)
	if res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// Case 1: explicit zero param OIDs in Parse, followed by Describe + Bind + Execute with text params.
	c.writeParse("ins_pos_zero", "INSERT INTO t VALUES ($1, $2)", []uint32{0, 0})
	c.writeDescribe('S', "ins_pos_zero")
	c.writeBind("", "ins_pos_zero", []int16{FormatText, FormatText}, [][]byte{[]byte("42"), []byte("true")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("expected ParameterDescription, got %q err=%v", typ, err)
	}
	if gotN := binary.BigEndian.Uint16(payload[:2]); gotN != 2 {
		t.Fatalf("ParameterDescription count = %d, want 2", gotN)
	}
	if got0 := binary.BigEndian.Uint32(payload[2:6]); got0 != OIDInt8 {
		t.Fatalf("param 1 OID = %d, want %d (OIDInt8)", got0, OIDInt8)
	}
	if got1 := binary.BigEndian.Uint32(payload[6:10]); got1 != OIDBool {
		t.Fatalf("param 2 OID = %d, want %d (OIDBool)", got1, OIDBool)
	}
	expectMsg(t, c, respNoData)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectReady(t, c, 'I')

	// Case 2: omitted param OIDs (empty slice) in Parse with negative int and false bool.
	c.writeParse("ins_pos_omit", "INSERT INTO t VALUES ($1, $2)", nil)
	c.writeBind("", "ins_pos_omit", nil, [][]byte{[]byte("-7"), []byte("false")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "INSERT 0 1")
	expectReady(t, c, 'I')

	// Verify both rows were decoded and persisted with their typed values.
	sel := c.simpleQuery(`SELECT n, flag FROM t ORDER BY n`)
	if sel.err != nil {
		t.Fatalf("SELECT: %v", sel.err)
	}
	if len(sel.rows) != 2 {
		t.Fatalf("row count = %d, want 2 (rows=%v)", len(sel.rows), sel.rows)
	}
	if string(sel.rows[0][0]) != "-7" || string(sel.rows[0][1]) != "f" {
		t.Fatalf(`row[0] = [%q %q], want ["-7" "f"]`, sel.rows[0][0], sel.rows[0][1])
	}
	if string(sel.rows[1][0]) != "42" || string(sel.rows[1][1]) != "t" {
		t.Fatalf(`row[1] = [%q %q], want ["42" "t"]`, sel.rows[1][0], sel.rows[1][1])
	}
}

func TestPGWire_NextMsgIsSyncAndAutocommitFastPath(t *testing.T) {
	// Unit test wireConn.nextMsgIsSync() on buffered Sync vs non-Sync frames.
	var raw bytes.Buffer
	raw.Write([]byte{'S', 0, 0, 0, 4})
	wc := newWireConn(&raw, 0)
	// Before reading, bufio.Reader has 0 buffered bytes, so nextMsgIsSync must not block.
	if wc.nextMsgIsSync() {
		t.Fatalf("expected nextMsgIsSync() == false when buffer is empty")
	}
	// Prepend a 1-byte dummy frame + Sync so reading the first frame populates bufio.Reader.
	raw.Reset()
	raw.Write([]byte{'H', 0, 0, 0, 4}) // Flush
	raw.Write([]byte{'S', 0, 0, 0, 4}) // Sync
	wc = newWireConn(&raw, 0)
	typ, _, err := wc.readMessage()
	if err != nil || typ != 'H' {
		t.Fatalf("readMessage Flush: typ=%q err=%v", typ, err)
	}
	if !wc.nextMsgIsSync() {
		t.Fatalf("expected nextMsgIsSync() == true when Sync is buffered")
	}

	// Non-Sync buffered message (e.g. second Bind in a pipeline) must return false.
	raw.Reset()
	raw.Write([]byte{'H', 0, 0, 0, 4})
	raw.Write([]byte{'B', 0, 0, 0, 6, 0, 0})
	wc = newWireConn(&raw, 0)
	typ, _, err = wc.readMessage()
	if err != nil || typ != 'H' {
		t.Fatalf("readMessage Flush: typ=%q err=%v", typ, err)
	}
	if wc.nextMsgIsSync() {
		t.Fatalf("expected nextMsgIsSync() == false when Bind is buffered")
	}

	// End-to-end: single-statement extended-protocol UPDATE (Bind+Execute+Sync)
	// on an ENGINE = row table executes directly without implicit MVCC txn wrapping
	// and updates the row cleanly.
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE ac_u (id bigint NOT NULL PRIMARY KEY, val text NOT NULL) ENGINE = row`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO ac_u (id, val) VALUES (1, 'before'), (2, 'keep')`); res.err != nil {
		t.Fatalf("INSERT: %v", res.err)
	}

	c.writeParse("upd_ac", "UPDATE ac_u SET val = $1 WHERE id = $2", []uint32{OIDText, OIDInt8})
	c.writeBind("", "upd_ac", []int16{FormatText, FormatText}, [][]byte{[]byte("after"), []byte("1")}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectCommandComplete(t, c, "UPDATE 1")
	expectReady(t, c, 'I')

	sel := c.simpleQuery(`SELECT id, val FROM ac_u ORDER BY id`)
	if sel.err != nil || len(sel.rows) != 2 {
		t.Fatalf("SELECT after UPDATE: %+v", sel)
	}
	if string(sel.rows[0][1]) != "after" || string(sel.rows[1][1]) != "keep" {
		t.Fatalf("rows after UPDATE = %q, %q; want after, keep", sel.rows[0][1], sel.rows[1][1])
	}

	// Regression: multi-batch (>512 rows) extended-protocol UPDATE followed
	// immediately by buffered Sync MUST retain implicit MVCC transaction
	// wrapping so an error on row 513 rolls back all 512 earlier rows.
	if res := c.simpleQuery(`CREATE TABLE big_u WITH (document_format = 'json')`); res.err != nil {
		t.Fatalf("CREATE TABLE big_u: %v", res.err)
	}
	var vals strings.Builder
	vals.WriteString("INSERT INTO big_u (_id, x) VALUES ")
	for i := 0; i < 513; i++ {
		if i > 0 {
			vals.WriteByte(',')
		}
		v := int64(1)
		if i == 512 {
			v = math.MaxInt64
		}
		fmt.Fprintf(&vals, "('r%04d', %d)", i, v)
	}
	if res := c.simpleQuery(vals.String()); res.err != nil {
		t.Fatalf("seed 513 rows: %v", res.err)
	}

	c.writeParse("upd_all", "UPDATE big_u SET x = x + 1", nil)
	c.writeBind("", "upd_all", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	// Overflow on row 513 must return ErrorResponse ('E') followed by ReadyForQuery 'I'.
	typ, _, err = c.readMsg()
	if err != nil || typ != 'E' {
		t.Fatalf("expected ErrorResponse on int64 overflow, got %q err=%v", typ, err)
	}
	expectReady(t, c, 'I')

	// Verify row 0 (in the first 512-row chunk) was rolled back and remains 1.
	chk := c.simpleQuery(`SELECT x FROM big_u WHERE _id = 'r0000'`)
	if chk.err != nil || len(chk.rows) != 1 || string(chk.rows[0][0]) != "1" {
		t.Fatalf("r0000 after rolled-back 513-row UPDATE = %+v, want x=1", chk)
	}

	// Regression: a RowSchema collection created via the Go API with PrimaryKey: true
	// but OrderedPrimaryKeyIDs: false does NOT guarantee PK uniqueness across doc IDs,
	// so whereMatchesSinglePK must return false for WHERE id = $1 and retain implicit
	// MVCC transaction wrapping.
	if _, err := env.mgr.CreateCollection(&collections.CollectionMeta{
		Name: "np_pk",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema: &collections.RowSchema{
				OrderedPrimaryKeyIDs: false,
				Columns: []collections.RowColumnDef{
					{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
					{Name: "x", Type: collections.RowColInt64},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection np_pk: %v", err)
	}
	h := &connHandler{srv: env.srv}
	astOrdered, err := tdbsql.Parse(`UPDATE ac_u SET val = $1 WHERE id = $2`)
	if err != nil {
		t.Fatalf("parse ordered UPDATE: %v", err)
	}
	if !h.isSingleRowAtomicDML(astOrdered) {
		t.Fatalf("expected isSingleRowAtomicDML == true for OrderedPrimaryKeyIDs table ac_u")
	}
	astUnordered, err := tdbsql.Parse(`UPDATE np_pk SET x = x + 1 WHERE id = 42`)
	if err != nil {
		t.Fatalf("parse unordered UPDATE: %v", err)
	}
	if h.isSingleRowAtomicDML(astUnordered) {
		t.Fatalf("expected isSingleRowAtomicDML == false when OrderedPrimaryKeyIDs == false")
	}
	// Conjunctive conditional point updates (WHERE id = $1 AND val = $2) and
	// PK-mutating updates must retain implicit MVCC transaction wrapping.
	astConj, err := tdbsql.Parse(`UPDATE ac_u SET val = $1 WHERE id = $2 AND val = $3`)
	if err != nil {
		t.Fatalf("parse conjunctive UPDATE: %v", err)
	}
	if h.isSingleRowAtomicDML(astConj) {
		t.Fatalf("expected isSingleRowAtomicDML == false for conjunctive WHERE predicate")
	}
	astMutPK, err := tdbsql.Parse(`UPDATE ac_u SET id = $1 WHERE id = $2`)
	if err != nil {
		t.Fatalf("parse PK-mutating UPDATE: %v", err)
	}
	if h.isSingleRowAtomicDML(astMutPK) {
		t.Fatalf("expected isSingleRowAtomicDML == false for PK-mutating UPDATE")
	}
	astReadDep, err := tdbsql.Parse(`UPDATE ac_u SET val = val + 1 WHERE id = $1`)
	if err != nil {
		t.Fatalf("parse read-dependent UPDATE: %v", err)
	}
	if h.isSingleRowAtomicDML(astReadDep) {
		t.Fatalf("expected isSingleRowAtomicDML == false for read-dependent UPDATE assignment")
	}
}

func TestPGWire_DirectStreamSelectTextBinaryAndSchemaChange(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE ds_t (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL) ENGINE = row`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO ds_t (id, bucket, payload) VALUES (1, 10, 'YWI='), (2, 10, 'Y2Q='), (3, 20, 'ZWY=')`); res.err != nil {
		t.Fatalf("INSERT: %v", res.err)
	}

	// Text format extended-protocol point & range SELECT via StreamSelect fast path.
	c.writeParse("sel_rng", "SELECT id, bucket, payload FROM ds_t WHERE id >= $1 AND id < $2 ORDER BY id", []uint32{OIDInt8, OIDInt8})
	c.writeDescribe('S', "sel_rng")
	c.writeBind("", "sel_rng", []int16{FormatText, FormatText}, [][]byte{[]byte("1"), []byte("3")}, []int16{FormatText, FormatText, FormatText})
	c.writeExecute("", 0)
	c.writeSync()

	readRow := func() [][]byte {
		t.Helper()
		typ, payload, err := c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected DataRow, got %q err=%v", typ, err)
		}
		return parseDataRow(payload)
	}
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respParamDescription)
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respBindComplete)
	r1 := readRow()
	r2 := readRow()
	expectCommandComplete(t, c, "SELECT 2")
	expectReady(t, c, 'I')
	if string(r1[0]) != "1" || string(r1[1]) != "10" || string(r1[2]) != `\x6162` {
		t.Fatalf("text row 1 = %q, want [1 10 \\x6162]", r1)
	}
	if string(r2[0]) != "2" || string(r2[1]) != "10" || string(r2[2]) != `\x6364` {
		t.Fatalf("text row 2 = %q, want [2 10 \\x6364]", r2)
	}

	// Binary format extended-protocol SELECT via StreamSelect fast path.
	c.writeBind("", "sel_rng", []int16{FormatText, FormatText}, [][]byte{[]byte("2"), []byte("4")}, []int16{FormatBinary, FormatBinary, FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respBindComplete)
	b1 := readRow()
	b2 := readRow()
	expectCommandComplete(t, c, "SELECT 2")
	expectReady(t, c, 'I')
	if len(b1[0]) != 8 || binary.BigEndian.Uint64(b1[0]) != 2 || string(b1[2]) != "cd" {
		t.Fatalf("binary row 1 = (%x, %q), want (2, cd)", b1[0], b1[2])
	}
	if len(b2[0]) != 8 || binary.BigEndian.Uint64(b2[0]) != 3 || string(b2[2]) != "ef" {
		t.Fatalf("binary row 2 = (%x, %q), want (3, ef)", b2[0], b2[2])
	}

	// Schema change after Parse must fall back and report cached-plan type mismatch
	// for both unaliased and aliased columns (including binary result format).
	c.writeParse("sel_alias", "SELECT bucket AS b FROM ds_t WHERE id = 1", nil)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectReady(t, c, 'I')

	if res := c.simpleQuery(`DROP TABLE ds_t`); res.err != nil {
		t.Fatalf("DROP TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE ds_t (id bigint NOT NULL PRIMARY KEY, bucket text NOT NULL, payload bytea NOT NULL) ENGINE = row`); res.err != nil {
		t.Fatalf("re-CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO ds_t (id, bucket, payload) VALUES (1, 'hello', 'eHg=')`); res.err != nil {
		t.Fatalf("re-INSERT: %v", res.err)
	}
	c.writeBind("", "sel_rng", []int16{FormatText, FormatText}, [][]byte{[]byte("1"), []byte("3")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, _, err := c.readMsg()
	if err != nil || typ != 'E' {
		t.Fatalf("expected ErrorResponse after schema change, got %q err=%v", typ, err)
	}
	expectReady(t, c, 'I')

	c.writeBind("", "sel_alias", nil, nil, []int16{FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, _, err = c.readMsg()
	if err != nil || typ != 'E' {
		t.Fatalf("expected ErrorResponse after aliased column schema change, got %q err=%v", typ, err)
	}
	expectReady(t, c, 'I')
}

func TestPGWire_PGCatalogAndInformationSchemaIntrospection(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE accounts (id BIGINT NOT NULL PRIMARY KEY, owner TEXT NOT NULL, balance BIGINT) ENGINE = row`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// psql \dt / ORM table discovery over pgwire.
	res := c.simpleQuery(`SELECT c.relname, c.relkind FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY c.relname`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "accounts" || string(res.rows[0][1]) != "r" {
		t.Fatalf("pg_class discovery over pgwire = %+v", res)
	}

	// pgx / psycopg type OID discovery over extended protocol.
	c.writeParse("q_type", "SELECT oid, typname FROM pg_catalog.pg_type WHERE typname = $1", []uint32{OIDText})
	c.writeBind("", "q_type", []int16{FormatText}, [][]byte{[]byte("int8")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow, got %q err=%v", typ, err)
	}
	tr := parseDataRow(payload)
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
	if string(tr[0]) != "20" || string(tr[1]) != "int8" {
		t.Fatalf("pg_type int8 over pgwire = %q, want [20 int8]", tr)
	}

	// information_schema.columns over pgwire.
	colsRes := c.simpleQuery(`SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_name = 'accounts' ORDER BY ordinal_position`)
	if colsRes.err != nil || len(colsRes.rows) != 3 {
		t.Fatalf("information_schema.columns over pgwire = %+v", colsRes)
	}
	if string(colsRes.rows[0][0]) != "id" || string(colsRes.rows[0][1]) != "bigint" || string(colsRes.rows[0][2]) != "NO" {
		t.Fatalf("col[0] = %q, want [id bigint NO]", colsRes.rows[0])
	}
	if string(colsRes.rows[2][0]) != "balance" || string(colsRes.rows[2][2]) != "YES" {
		t.Fatalf("col[2] = %q, want [balance bigint YES]", colsRes.rows[2])
	}

	// Prepared SELECT * FROM pg_catalog.pg_type via Parse/Bind/Execute must
	// describe all 10 catalog columns and match live execution signature.
	c.writeParse("q_type_star", "SELECT * FROM pg_catalog.pg_type WHERE typname = $1", []uint32{OIDText})
	c.writeDescribe('S', "q_type_star")
	c.writeBind("", "q_type_star", []int16{FormatText}, [][]byte{[]byte("int8")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respParamDescription)
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow for SELECT * FROM pg_type, got %q err=%v", typ, err)
	}
	starRow := parseDataRow(payload)
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')
	if len(starRow) != 10 || string(starRow[0]) != "20" || string(starRow[1]) != "int8" {
		t.Fatalf("SELECT * FROM pg_type row = %q (len=%d), want 10 cols starting with [20 int8]", starRow, len(starRow))
	}
}

func TestPGWire_TableFuncExtendedProtocolDescribe(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// 1. Primary FROM generate_series with column alias: SELECT * FROM generate_series(1, 3) AS g(x).
	c.writeParse("gs_star", "SELECT * FROM generate_series(1, 3) AS g(x)", nil)
	c.writeDescribe('S', "gs_star")
	c.writeBind("", "gs_star", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respParamDescription)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("gs_star: expected RowDescription, got %q err=%v", typ, err)
	}
	cols := parseRowDescription(payload)
	if len(cols) != 1 || cols[0].Name != "x" || cols[0].OID != OIDInt8 {
		t.Fatalf("gs_star RowDescription = %+v, want [{Name:x OID:%d}]", cols, OIDInt8)
	}
	expectMsg(t, c, respBindComplete)
	var got []string
	for i := 0; i < 3; i++ {
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("gs_star row %d: expected DataRow, got %q err=%v", i, typ, err)
		}
		row := parseDataRow(payload)
		if len(row) != 1 {
			t.Fatalf("gs_star row %d len=%d, want 1", i, len(row))
		}
		got = append(got, string(row[0]))
	}
	expectCommandComplete(t, c, "SELECT 3")
	expectReady(t, c, 'I')
	if strings.Join(got, ",") != "1,2,3" {
		t.Fatalf("gs_star rows = %v, want [1 2 3]", got)
	}

	// 2. Joined TableFunc sources (SELECT * and explicit projection).
	for _, tc := range []struct {
		stmtName string
		query    string
	}{
		{"gs_join_star", "SELECT * FROM generate_series(1, 2) AS a(x) CROSS JOIN generate_series(10, 11) AS b(y) ORDER BY x, y"},
		{"gs_join_proj", "SELECT x, y FROM generate_series(1, 2) AS a(x) CROSS JOIN generate_series(10, 11) AS b(y) ORDER BY x, y"},
	} {
		c.writeParse(tc.stmtName, tc.query, nil)
		c.writeDescribe('S', tc.stmtName)
		c.writeBind("", tc.stmtName, nil, nil, nil)
		c.writeExecute("", 0)
		c.writeSync()
		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respParamDescription)
		typ, payload, err = c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("%s: expected RowDescription, got %q err=%v", tc.stmtName, typ, err)
		}
		cols = parseRowDescription(payload)
		if len(cols) != 2 || cols[0].Name != "x" || cols[0].OID != OIDInt8 || cols[1].Name != "y" || cols[1].OID != OIDInt8 {
			t.Fatalf("%s RowDescription = %+v, want [x:int8, y:int8]", tc.stmtName, cols)
		}
		expectMsg(t, c, respBindComplete)
		for i := 0; i < 4; i++ {
			typ, _, err = c.readMsg()
			if err != nil || typ != respDataRow {
				t.Fatalf("%s row %d: expected DataRow, got %q err=%v", tc.stmtName, i, typ, err)
			}
		}
		expectCommandComplete(t, c, "SELECT 4")
		expectReady(t, c, 'I')
	}

	// 3. Parameterized generate_series($1, $2) over extended protocol.
	c.writeParse("gs_params", "SELECT * FROM generate_series($1, $2) AS g(x)", nil)
	c.writeDescribe('S', "gs_params")
	c.writeBind("", "gs_params", []int16{FormatText, FormatText}, [][]byte{[]byte("5"), []byte("6")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("gs_params: expected ParameterDescription, got %q err=%v", typ, err)
	}
	if len(payload) != 2+2*4 || binary.BigEndian.Uint16(payload[:2]) != 2 ||
		binary.BigEndian.Uint32(payload[2:6]) != OIDInt8 || binary.BigEndian.Uint32(payload[6:10]) != OIDInt8 {
		t.Fatalf("gs_params ParameterDescription unexpected: %x", payload)
	}
	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("gs_params: expected RowDescription, got %q err=%v", typ, err)
	}
	cols = parseRowDescription(payload)
	if len(cols) != 1 || cols[0].Name != "x" || cols[0].OID != OIDInt8 {
		t.Fatalf("gs_params RowDescription = %+v, want [x:int8]", cols)
	}
	expectMsg(t, c, respBindComplete)
	var pGot []string
	for i := 0; i < 2; i++ {
		typ, payload, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("gs_params row %d: expected DataRow, got %q err=%v", i, typ, err)
		}
		pGot = append(pGot, string(parseDataRow(payload)[0]))
	}
	expectCommandComplete(t, c, "SELECT 2")
	expectReady(t, c, 'I')
	if strings.Join(pGot, ",") != "5,6" {
		t.Fatalf("gs_params rows = %v, want [5 6]", pGot)
	}

	// 4. Derived-table column alias over generate_series (both SELECT * and explicit SELECT y).
	for _, tc := range []struct {
		stmtName string
		query    string
	}{
		{"gs_sub", "SELECT * FROM (SELECT * FROM generate_series(1, 2) AS g(x)) AS sub(y)"},
		{"gs_sub_proj", "SELECT y FROM (SELECT * FROM generate_series(1, 2) AS g(x)) AS sub(y)"},
	} {
		c.writeParse(tc.stmtName, tc.query, nil)
		c.writeDescribe('S', tc.stmtName)
		c.writeBind("", tc.stmtName, nil, nil, nil)
		c.writeExecute("", 0)
		c.writeSync()
		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respParamDescription)
		typ, payload, err = c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("%s: expected RowDescription, got %q err=%v", tc.stmtName, typ, err)
		}
		cols = parseRowDescription(payload)
		if len(cols) != 1 || cols[0].Name != "y" || cols[0].OID != OIDInt8 {
			t.Fatalf("%s RowDescription = %+v, want [y:int8]", tc.stmtName, cols)
		}
		expectMsg(t, c, respBindComplete)
		for i := 0; i < 2; i++ {
			typ, _, err = c.readMsg()
			if err != nil || typ != respDataRow {
				t.Fatalf("%s row %d: expected DataRow, got %q err=%v", tc.stmtName, i, typ, err)
			}
		}
		expectCommandComplete(t, c, "SELECT 2")
		expectReady(t, c, 'I')
	}

	// 5. Unary-negated parameter inside generate_series(3, 1, -$1).
	c.writeParse("gs_neg_param", "SELECT * FROM generate_series(3, 1, -$1) AS g(x)", nil)
	c.writeDescribe('S', "gs_neg_param")
	c.writeBind("", "gs_neg_param", []int16{FormatText}, [][]byte{[]byte("1")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("gs_neg_param: expected ParameterDescription, got %q err=%v", typ, err)
	}
	if len(payload) != 2+4 || binary.BigEndian.Uint16(payload[:2]) != 1 || binary.BigEndian.Uint32(payload[2:6]) != OIDInt8 {
		t.Fatalf("gs_neg_param ParameterDescription unexpected: %x", payload)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respBindComplete)
	for i := 0; i < 3; i++ {
		typ, _, err = c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("gs_neg_param row %d: expected DataRow, got %q err=%v", i, typ, err)
		}
	}
	expectCommandComplete(t, c, "SELECT 3")
	expectReady(t, c, 'I')

	// 6. Round 41: default qualifier on unaliased generate_series, alias-vs-column lookup, and qualified star AST describe.
	for _, tc := range []struct {
		stmtName string
		query    string
		wantCol  string
		wantRows int
	}{
		{"gs_unaliased_qual", "SELECT generate_series.generate_series FROM generate_series(1, 2) CROSS JOIN generate_series(3, 4) AS b(y)", "generate_series", 4},
		{"gs_alias_col_shadow", "SELECT b FROM generate_series(1, 2) AS a(b) CROSS JOIN generate_series(10, 11) AS b(y)", "b", 4},
	} {
		c.writeParse(tc.stmtName, tc.query, nil)
		c.writeDescribe('S', tc.stmtName)
		c.writeBind("", tc.stmtName, nil, nil, nil)
		c.writeExecute("", 0)
		c.writeSync()
		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respParamDescription)
		typ, payload, err = c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("%s: expected RowDescription, got %q err=%v", tc.stmtName, typ, err)
		}
		cols = parseRowDescription(payload)
		if len(cols) != 1 || cols[0].Name != tc.wantCol || cols[0].OID != OIDInt8 {
			t.Fatalf("%s RowDescription = %+v, want [{Name:%s OID:%d}]", tc.stmtName, cols, tc.wantCol, OIDInt8)
		}
		expectMsg(t, c, respBindComplete)
		for i := 0; i < tc.wantRows; i++ {
			typ, _, err = c.readMsg()
			if err != nil || typ != respDataRow {
				t.Fatalf("%s row %d: expected DataRow, got %q err=%v", tc.stmtName, i, typ, err)
			}
		}
		expectCommandComplete(t, c, fmt.Sprintf("SELECT %d", tc.wantRows))
		expectReady(t, c, 'I')
	}

	// Verify qualified star AST (SELECT a.*) only expands the matching table-func source.
	qualStarStmt := &tdbsql.SelectStmt{
		Select: []tdbsql.SelectItem{{Star: true, Expr: &tdbsql.IdentExpr{Parts: []string{"a"}}}},
		From: tdbsql.TableRef{
			TableFunc:     &tdbsql.TableFunc{Name: "generate_series"},
			Alias:         "a",
			ColumnAliases: []string{"x"},
		},
		Join: &tdbsql.JoinClause{
			TableFunc:     &tdbsql.TableFunc{Name: "generate_series"},
			Alias:         "b",
			ColumnAliases: []string{"y"},
		},
	}
	ch := &connHandler{srv: env.srv}
	qualCols := ch.describeSelectASTWithContext(qualStarStmt, nil, false, nil, nil)
	if len(qualCols) != 1 || qualCols[0].Name != "x" || qualCols[0].OID != OIDInt8 {
		t.Fatalf("qualified star describe = %+v, want [{Name:x OID:%d}]", qualCols, OIDInt8)
	}
}

func TestPGWire_CommitRollbackAndChainSemantics(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE chain_sem (id bigint NOT NULL PRIMARY KEY, val text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`SET application_name = 'base_app'`); res.err != nil {
		t.Fatalf("SET application_name: %v", res.err)
	}

	// 1) COMMIT AND CHAIN in failed ('E') state emits ROLLBACK tag, discards aborted work,
	// resets SET LOCAL, and immediately opens a fresh active transaction ('T').
	if res := c.simpleQuery(`BEGIN`); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`SET LOCAL application_name = 'aborted_app'`); res.err != nil {
		t.Fatalf("SET LOCAL: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO chain_sem (id, val) VALUES (1, 'discarded')`); res.err != nil {
		t.Fatalf("INSERT 1: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT * FROM missing_table_for_chain_test`); res.err == nil || res.state != 'E' {
		t.Fatalf("expected error + state 'E', got err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`COMMIT AND CHAIN`); res.err != nil || res.state != 'T' || res.tag != "ROLLBACK" {
		t.Fatalf("COMMIT AND CHAIN in 'E': err=%v state=%q tag=%q, want ROLLBACK and 'T'", res.err, res.state, res.tag)
	}
	if show := c.simpleQuery(`SHOW application_name`); show.err != nil || len(show.rows) != 1 || string(show.rows[0][0]) != "base_app" {
		t.Fatalf("SHOW application_name after COMMIT AND CHAIN: got %+v, want base_app", show)
	}
	if res := c.simpleQuery(`INSERT INTO chain_sem (id, val) VALUES (2, 'kept')`); res.err != nil || res.state != 'T' {
		t.Fatalf("INSERT 2 in chained tx: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`COMMIT`); res.err != nil || res.state != 'I' {
		t.Fatalf("COMMIT: err=%v state=%q", res.err, res.state)
	}
	chk := c.simpleQuery(`SELECT id, val FROM chain_sem ORDER BY id`)
	if chk.err != nil || len(chk.rows) != 1 || string(chk.rows[0][0]) != "2" || string(chk.rows[0][1]) != "kept" {
		t.Fatalf("after COMMIT AND CHAIN recovery: rows=%q err=%v, want [(2, kept)]", chk.rows, chk.err)
	}

	// 2) COMMIT AND CHAIN and ROLLBACK AND CHAIN preserve READ ONLY transaction characteristics.
	if res := c.simpleQuery(`BEGIN READ ONLY`); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN READ ONLY: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`COMMIT WORK AND CHAIN`); res.err != nil || res.state != 'T' || res.tag != "COMMIT" {
		t.Fatalf("COMMIT WORK AND CHAIN: err=%v state=%q tag=%q", res.err, res.state, res.tag)
	}
	if ins := c.simpleQuery(`INSERT INTO chain_sem (id, val) VALUES (3, 'ro_blocked')`); ins.err == nil || ins.err.Code != SQLStateReadOnlySQLTransaction || ins.state != 'E' {
		t.Fatalf("INSERT in chained READ ONLY tx: expected 25006 + 'E', got err=%v state=%q", ins.err, ins.state)
	}
	if res := c.simpleQuery(`ROLLBACK TRANSACTION AND CHAIN`); res.err != nil || res.state != 'T' || res.tag != "ROLLBACK" {
		t.Fatalf("ROLLBACK TRANSACTION AND CHAIN: err=%v state=%q tag=%q", res.err, res.state, res.tag)
	}
	if ins := c.simpleQuery(`INSERT INTO chain_sem (id, val) VALUES (4, 'ro_blocked2')`); ins.err == nil || ins.err.Code != SQLStateReadOnlySQLTransaction || ins.state != 'E' {
		t.Fatalf("INSERT after ROLLBACK AND CHAIN in READ ONLY tx: expected 25006 + 'E', got err=%v state=%q", ins.err, ins.state)
	}
	if res := c.simpleQuery(`ROLLBACK`); res.err != nil || res.state != 'I' {
		t.Fatalf("ROLLBACK: err=%v state=%q", res.err, res.state)
	}
}

func TestPGWire_SetLocalSavepointAware(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	expectShow := func(param, want string) {
		t.Helper()
		res := c.simpleQuery("SHOW " + param)
		if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != want {
			t.Fatalf("SHOW %s = %+v, want %q", param, res, want)
		}
	}

	if res := c.simpleQuery(`SET application_name = 'orig'`); res.err != nil {
		t.Fatalf("SET application_name: %v", res.err)
	}
	expectShow("application_name", "orig")

	// 1) Outside a transaction, SET LOCAL is a no-op and does not persist.
	if res := c.simpleQuery(`SET LOCAL application_name = 'ignored_outside'`); res.err != nil || res.state != 'I' || res.tag != "SET" {
		t.Fatalf("SET LOCAL outside tx: err=%v state=%q tag=%q", res.err, res.state, res.tag)
	}
	expectShow("application_name", "orig")
	if res := c.simpleQuery(`SET LOCAL custom_ephemeral = 'ignored'`); res.err != nil || res.state != 'I' {
		t.Fatalf("SET LOCAL custom outside tx: err=%v state=%q", res.err, res.state)
	}
	if show := c.simpleQuery(`SHOW custom_ephemeral`); show.err == nil || show.err.Code != SQLStateUndefinedObject {
		t.Fatalf("SHOW custom_ephemeral outside tx: expected 42704, got %+v", show)
	}

	// 2) Inside a transaction, SET LOCAL is visible during the tx and restored on COMMIT,
	// and rolled back to savepoint state on ROLLBACK TO SAVEPOINT.
	if res := c.simpleQuery(`BEGIN`); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`SET LOCAL application_name = 'tx_val'`); res.err != nil {
		t.Fatalf("SET LOCAL tx_val: %v", res.err)
	}
	if res := c.simpleQuery(`SET LOCAL custom_ephemeral = 'tx_only'`); res.err != nil {
		t.Fatalf("SET LOCAL custom_ephemeral: %v", res.err)
	}
	expectShow("application_name", "tx_val")
	expectShow("custom_ephemeral", "tx_only")

	if res := c.simpleQuery(`SAVEPOINT sp1`); res.err != nil {
		t.Fatalf("SAVEPOINT sp1: %v", res.err)
	}
	if res := c.simpleQuery(`SET LOCAL application_name = 'sp1_val'`); res.err != nil {
		t.Fatalf("SET LOCAL sp1_val: %v", res.err)
	}
	if res := c.simpleQuery(`SAVEPOINT sp2`); res.err != nil {
		t.Fatalf("SAVEPOINT sp2: %v", res.err)
	}
	if res := c.simpleQuery(`SET LOCAL application_name = 'sp2_val'`); res.err != nil {
		t.Fatalf("SET LOCAL sp2_val: %v", res.err)
	}
	if res := c.simpleQuery(`SET LOCAL sp2_only = 'gone_after_rb'`); res.err != nil {
		t.Fatalf("SET LOCAL sp2_only: %v", res.err)
	}
	expectShow("application_name", "sp2_val")
	expectShow("sp2_only", "gone_after_rb")

	// ROLLBACK TO SAVEPOINT sp1 restores values to state at sp1 creation ('tx_val') and removes sp2_only.
	if res := c.simpleQuery(`ROLLBACK TO SAVEPOINT sp1`); res.err != nil || res.state != 'T' {
		t.Fatalf("ROLLBACK TO sp1: err=%v state=%q", res.err, res.state)
	}
	expectShow("application_name", "tx_val")
	expectShow("custom_ephemeral", "tx_only")
	if show := c.simpleQuery(`SHOW sp2_only`); show.err == nil || show.err.Code != SQLStateUndefinedObject {
		t.Fatalf("SHOW sp2_only after ROLLBACK TO sp1: expected 42704, got %+v", show)
	}
	// Recover from the failed ('E') state caused by SHOW sp2_only (42704) back to sp1.
	if res := c.simpleQuery(`ROLLBACK TO SAVEPOINT sp1`); res.err != nil || res.state != 'T' {
		t.Fatalf("ROLLBACK TO sp1 after SHOW error: err=%v state=%q", res.err, res.state)
	}

	// RELEASE SAVEPOINT promotes inner SET LOCAL to outer savepoint depth.
	if res := c.simpleQuery(`SAVEPOINT sp_inner`); res.err != nil {
		t.Fatalf("SAVEPOINT sp_inner: %v", res.err)
	}
	if res := c.simpleQuery(`SET LOCAL application_name = 'released_val'`); res.err != nil {
		t.Fatalf("SET LOCAL released_val: %v", res.err)
	}
	if res := c.simpleQuery(`RELEASE SAVEPOINT sp_inner`); res.err != nil {
		t.Fatalf("RELEASE SAVEPOINT sp_inner: %v", res.err)
	}
	expectShow("application_name", "released_val")
	// Rolling back to sp1 still undoes released_val because sp_inner was inside sp1.
	if res := c.simpleQuery(`ROLLBACK TO SAVEPOINT sp1`); res.err != nil {
		t.Fatalf("ROLLBACK TO sp1 (2): %v", res.err)
	}
	expectShow("application_name", "tx_val")

	// COMMIT restores pre-tx values and removes newly-introduced local params.
	if res := c.simpleQuery(`COMMIT`); res.err != nil || res.state != 'I' {
		t.Fatalf("COMMIT: err=%v state=%q", res.err, res.state)
	}
	expectShow("application_name", "orig")
	if show := c.simpleQuery(`SHOW custom_ephemeral`); show.err == nil || show.err.Code != SQLStateUndefinedObject {
		t.Fatalf("SHOW custom_ephemeral after COMMIT: expected 42704, got %+v", show)
	}

	// 3) ROLLBACK also restores pre-tx values (including mixed-case built-in GUC TimeZone).
	expectShow("TimeZone", "UTC")
	if res := c.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN 2: %v", res.err)
	}
	if res := c.simpleQuery(`SET LOCAL TimeZone = 'America/New_York'`); res.err != nil {
		t.Fatalf("SET LOCAL TimeZone: %v", res.err)
	}
	expectShow("TimeZone", "America/New_York")
	if res := c.simpleQuery(`ROLLBACK`); res.err != nil || res.state != 'I' {
		t.Fatalf("ROLLBACK 2: err=%v state=%q", res.err, res.state)
	}
	expectShow("TimeZone", "UTC")
}

func TestPGWire_SetTransaction(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE set_tx_t (id bigint NOT NULL PRIMARY KEY, val text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}

	// 1) Outside a transaction -> 25P01.
	if res := c.simpleQuery(`SET TRANSACTION READ ONLY`); res.err == nil || res.err.Code != SQLStateNoActiveSQLTransaction || res.state != 'I' {
		t.Fatalf("SET TRANSACTION outside tx: err=%v state=%q, want 25P01 and 'I'", res.err, res.state)
	}
	// Empty SET TRANSACTION -> 42601.
	if res := c.simpleQuery(`SET TRANSACTION`); res.err == nil || res.err.Code != SQLStateSyntaxError || res.state != 'I' {
		t.Fatalf("SET TRANSACTION empty: err=%v state=%q, want 42601 and 'I'", res.err, res.state)
	}

	// 2) Inside a transaction before any query: SET TRANSACTION READ ONLY succeeds and blocks writes.
	if res := c.simpleQuery(`BEGIN`); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`SET LOCAL application_name = 'tx_ro'`); res.err != nil {
		t.Fatalf("SET LOCAL before SET TRANSACTION: %v", res.err)
	}
	if res := c.simpleQuery(`SET TRANSACTION READ ONLY`); res.err != nil || res.state != 'T' || res.tag != "SET" {
		t.Fatalf("SET TRANSACTION READ ONLY: err=%v state=%q tag=%q", res.err, res.state, res.tag)
	}
	if show := c.simpleQuery(`SHOW application_name`); show.err != nil || len(show.rows) != 1 || string(show.rows[0][0]) != "tx_ro" {
		t.Fatalf("SET LOCAL should survive SET TRANSACTION reopen: got %+v", show)
	}
	if ins := c.simpleQuery(`INSERT INTO set_tx_t (id, val) VALUES (1, 'blocked')`); ins.err == nil || ins.err.Code != SQLStateReadOnlySQLTransaction || ins.state != 'E' {
		t.Fatalf("INSERT in SET TRANSACTION READ ONLY: expected 25006 + 'E', got err=%v state=%q", ins.err, ins.state)
	}
	// SET TRANSACTION in 'E' state returns 25P02.
	if res := c.simpleQuery(`SET TRANSACTION READ WRITE`); res.err == nil || res.err.Code != SQLStateInFailedTxn || res.state != 'E' {
		t.Fatalf("SET TRANSACTION in 'E': expected 25P02 + 'E', got err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`ROLLBACK`); res.err != nil || res.state != 'I' {
		t.Fatalf("ROLLBACK: err=%v state=%q", res.err, res.state)
	}

	// 3) Option merging: BEGIN READ ONLY + SET TRANSACTION ISOLATION LEVEL REPEATABLE READ preserves READ ONLY.
	if res := c.simpleQuery(`BEGIN READ ONLY`); res.err != nil {
		t.Fatalf("BEGIN READ ONLY: %v", res.err)
	}
	if res := c.simpleQuery(`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`); res.err != nil || res.state != 'T' || res.tag != "SET" {
		t.Fatalf("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ: err=%v state=%q tag=%q", res.err, res.state, res.tag)
	}
	if ins := c.simpleQuery(`INSERT INTO set_tx_t (id, val) VALUES (2, 'still_ro')`); ins.err == nil || ins.err.Code != SQLStateReadOnlySQLTransaction {
		t.Fatalf("expected READ ONLY preserved after SET TRANSACTION ISOLATION LEVEL, got %+v", ins)
	}
	if res := c.simpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatalf("ROLLBACK: %v", res.err)
	}

	// 4) BEGIN READ ONLY + SET TRANSACTION READ WRITE allows writes.
	if res := c.simpleQuery(`BEGIN READ ONLY`); res.err != nil {
		t.Fatalf("BEGIN READ ONLY: %v", res.err)
	}
	if res := c.simpleQuery(`SET TRANSACTION READ WRITE`); res.err != nil || res.tag != "SET" {
		t.Fatalf("SET TRANSACTION READ WRITE: err=%v tag=%q", res.err, res.tag)
	}
	if ins := c.simpleQuery(`INSERT INTO set_tx_t (id, val) VALUES (3, 'writable')`); ins.err != nil {
		t.Fatalf("INSERT after SET TRANSACTION READ WRITE: %v", ins.err)
	}
	// 5) Calling SET TRANSACTION after a query/DML has executed returns 25001 and aborts the tx.
	if res := c.simpleQuery(`SET TRANSACTION READ ONLY`); res.err == nil || res.err.Code != SQLStateActiveSQLTransaction || res.state != 'E' {
		t.Fatalf("SET TRANSACTION after DML: expected 25001 + 'E', got err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`ROLLBACK`); res.err != nil || res.state != 'I' {
		t.Fatalf("ROLLBACK: err=%v state=%q", res.err, res.state)
	}

	// Also verify SELECT 1 counts as an executed query before SET TRANSACTION.
	if res := c.simpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT 1`); res.err != nil {
		t.Fatalf("SELECT 1: %v", res.err)
	}
	if res := c.simpleQuery(`SET TRANSACTION READ ONLY`); res.err == nil || res.err.Code != SQLStateActiveSQLTransaction || res.state != 'E' {
		t.Fatalf("SET TRANSACTION after SELECT 1: expected 25001 + 'E', got err=%v state=%q", res.err, res.state)
	}
	if res := c.simpleQuery(`ROLLBACK`); res.err != nil || res.state != 'I' {
		t.Fatalf("ROLLBACK: err=%v state=%q", res.err, res.state)
	}
}

func TestPGWire_MultiStmt_InTxSavepointsAndChain(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE ms_sp (id bigint NOT NULL PRIMARY KEY, val text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE: %v", res.err)
	}
	if res := c.simpleQuery(`SET application_name = 'outer_app'`); res.err != nil {
		t.Fatalf("SET application_name: %v", res.err)
	}

	// 1) Full BEGIN; INSERT; SAVEPOINT; INSERT; ROLLBACK TO; COMMIT; in a single Simple Query message.
	res := c.simpleQueryBatch(`
		BEGIN;
		INSERT INTO ms_sp (id, val) VALUES (1, 'keep');
		SAVEPOINT s;
		INSERT INTO ms_sp (id, val) VALUES (2, 'discard');
		ROLLBACK TO s;
		COMMIT;
	`)
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'I' {
		t.Fatalf("BEGIN..SAVEPOINT..ROLLBACK TO..COMMIT batch failed: %+v", res)
	}
	wantTags := []string{"BEGIN", "INSERT 0 1", "SAVEPOINT", "INSERT 0 1", "ROLLBACK", "COMMIT"}
	if len(res.stmts) != len(wantTags) {
		t.Fatalf("got %d stmts, want %d: %+v", len(res.stmts), len(wantTags), res.stmts)
	}
	for i, wt := range wantTags {
		if res.stmts[i].tag != wt {
			t.Fatalf("stmt[%d].tag = %q, want %q", i, res.stmts[i].tag, wt)
		}
	}
	chk := c.simpleQuery(`SELECT id, val FROM ms_sp ORDER BY id`)
	if chk.err != nil || len(chk.rows) != 1 || string(chk.rows[0][0]) != "1" || string(chk.rows[0][1]) != "keep" {
		t.Fatalf("expected only row (1, keep), got %+v", chk)
	}

	// 2) Multi-statement Simple Query inside an already-open transaction with SET LOCAL + SAVEPOINT + COMMIT AND CHAIN.
	if r := c.simpleQuery(`BEGIN`); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", r.err, r.state)
	}
	res = c.simpleQueryBatch(`
		SET LOCAL application_name = 'tx_app';
		INSERT INTO ms_sp (id, val) VALUES (10, 'in_tx');
		SAVEPOINT sp1;
		SET LOCAL application_name = 'sp_app';
		SHOW application_name;
		INSERT INTO ms_sp (id, val) VALUES (11, 'rolled_back');
		ROLLBACK TO SAVEPOINT sp1;
		SHOW application_name;
		COMMIT AND CHAIN;
		SHOW application_name;
		INSERT INTO ms_sp (id, val) VALUES (12, 'chained');
		COMMIT;
	`)
	if res.err != nil || res.afterErrMsg != 0 || res.state != 'I' {
		t.Fatalf("in-tx multi-stmt batch failed: %+v", res)
	}
	if len(res.stmts) != 12 {
		t.Fatalf("expected 12 stmt results, got %d: %+v", len(res.stmts), res.stmts)
	}
	if string(res.stmts[4].rows[0][0]) != "sp_app" {
		t.Fatalf("SHOW inside sp1 = %q, want sp_app", res.stmts[4].rows[0][0])
	}
	if string(res.stmts[7].rows[0][0]) != "tx_app" {
		t.Fatalf("SHOW after ROLLBACK TO sp1 = %q, want tx_app", res.stmts[7].rows[0][0])
	}
	if string(res.stmts[9].rows[0][0]) != "outer_app" {
		t.Fatalf("SHOW after COMMIT AND CHAIN = %q, want outer_app", res.stmts[9].rows[0][0])
	}
	chk = c.simpleQuery(`SELECT id FROM ms_sp ORDER BY id`)
	if chk.err != nil || len(chk.rows) != 3 || string(chk.rows[0][0]) != "1" || string(chk.rows[1][0]) != "10" || string(chk.rows[2][0]) != "12" {
		t.Fatalf("expected rows [1, 10, 12], got %+v", chk)
	}
}
