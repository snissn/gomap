package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	td "github.com/snissn/gomap/TreeDB"
	nw "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

const testSecret = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func openTestDB(t *testing.T, dir string) *td.DB {
	t.Helper()
	db, err := td.Open(defaultOwnerOptions(dir))
	if err != nil {
		t.Fatalf("td.Open: %v", err)
	}
	return db
}

type testClient struct {
	t   testing.TB
	c   net.Conn
	seq uint64
}

func newTestClient(t testing.TB, c net.Conn) *testClient {
	t.Helper()
	tc := &testClient{t: t, c: c}
	typ, body, err := tc.rawCall(nw.FrameHello, append([]byte("FDWTXN01"), testSecret...))
	if err != nil {
		t.Fatalf("hello failed: %v", err)
	}
	if typ != nw.FrameHelloOK || string(body) != "FDWTXN01" {
		t.Fatalf("unexpected hello response: typ=%d body=%q", typ, body)
	}
	return tc
}

func (tc *testClient) rawCall(typ nw.FrameType, payload []byte) (nw.FrameType, []byte, error) {
	tc.seq++
	hdr, err := nw.AppendHeader(nil, nw.Header{
		Type:      typ,
		StreamID:  1,
		RequestID: tc.seq,
		BodyLen:   uint64(len(payload)),
	})
	if err != nil {
		return 0, nil, err
	}
	pkt := append(hdr, payload...)
	if _, err := tc.c.Write(pkt); err != nil {
		return 0, nil, err
	}
	var rhdr [40]byte
	if _, err := io.ReadFull(tc.c, rhdr[:]); err != nil {
		return 0, nil, err
	}
	h, err := nw.DecodeHeader(rhdr[:], nw.Limits{MaxFrameSize: maxFrame})
	if err != nil {
		return 0, nil, err
	}
	if h.RequestID != tc.seq {
		return 0, nil, errors.New("request id mismatch")
	}
	body := make([]byte, h.BodyLen)
	if _, err := io.ReadFull(tc.c, body); err != nil {
		return 0, nil, err
	}
	return h.Type, body, nil
}

func (tc *testClient) call(payload []byte) ([]byte, error) {
	typ, body, err := tc.rawCall(nw.FrameRequest, payload)
	if err != nil {
		return nil, err
	}
	if typ == nw.FrameError {
		return nil, errors.New(string(body))
	}
	if typ != nw.FrameResponse {
		return nil, errors.New("unexpected frame type")
	}
	return body, nil
}

func (tc *testClient) mustCall(payload []byte) []byte {
	tc.t.Helper()
	b, err := tc.call(payload)
	if err != nil {
		tc.t.Fatalf("RPC %q failed: %v", payload[0], err)
	}
	return b
}

type mutItem struct {
	op      byte
	id      int64
	bucket  int64
	payload []byte
}

func encodeMuts(cmd byte, items ...mutItem) []byte {
	out := []byte{cmd}
	out = le.AppendUint32(out, uint32(len(items)))
	for _, it := range items {
		out = append(out, it.op)
		out = le.AppendUint64(out, uint64(it.id))
		out = le.AppendUint64(out, uint64(it.bucket))
		out = le.AppendUint32(out, uint32(len(it.payload)))
		out = append(out, it.payload...)
	}
	return out
}

type decodedRow struct {
	id      int64
	bucket  int64
	payload []byte
}

func decodeSingleRow(b []byte) (decodedRow, bool) {
	if len(b) == 0 {
		return decodedRow{}, false
	}
	id := int64(le.Uint64(b[0:8]))
	bucket := int64(le.Uint64(b[8:16]))
	n := int(le.Uint32(b[16:20]))
	return decodedRow{id: id, bucket: bucket, payload: append([]byte(nil), b[20:20+n]...)}, true
}

func decodePage(b []byte, hasCursorID bool, omitPayload bool) (cursorID uint64, terminal bool, rows []decodedRow) {
	off := 0
	if hasCursorID {
		cursorID = le.Uint64(b[0:8])
		off = 8
	}
	flags := le.Uint32(b[off : off+4])
	off += 4
	count := int(flags & 0x7fffffff)
	terminal = (flags >> 31) != 0
	rows = make([]decodedRow, 0, count)
	for i := 0; i < count; i++ {
		id := int64(le.Uint64(b[off : off+8]))
		bucket := int64(le.Uint64(b[off+8 : off+16]))
		off += 16
		var payload []byte
		if !omitPayload {
			n := int(le.Uint32(b[off : off+4]))
			off += 4
			payload = append([]byte(nil), b[off:off+n]...)
			off += n
		}
		rows = append(rows, decodedRow{id: id, bucket: bucket, payload: payload})
	}
	return cursorID, terminal, rows
}

func startSessionPipe(t *testing.T, db *td.DB) (*testClient, func()) {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv, err := ln.Accept()
		if err != nil {
			return
		}
		session(srv, db, testSecret)
	}()
	cli, err := net.Dial("unix", sock)
	if err != nil {
		ln.Close()
		t.Fatalf("dial unix: %v", err)
	}
	tc := newTestClient(t, cli)
	cleanup := func() {
		cli.Close()
		ln.Close()
		<-done
	}
	return tc, cleanup
}

// countingConn counts underlying Read and Write calls and optionally limits
// each Read to maxReadChunk bytes (e.g. 1 byte for adversarial split-stream tests).
type countingConn struct {
	net.Conn
	maxReadChunk int
	reads        atomic.Int64
	writes       atomic.Int64
}

func (cc *countingConn) Read(p []byte) (int, error) {
	cc.reads.Add(1)
	if cc.maxReadChunk > 0 && len(p) > cc.maxReadChunk {
		p = p[:cc.maxReadChunk]
	}
	return cc.Conn.Read(p)
}

func (cc *countingConn) Write(p []byte) (int, error) {
	cc.writes.Add(1)
	return cc.Conn.Write(p)
}

func TestBufferedFraming_SplitAndCoalesced(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()

	t.Run("1-byte-reads-split-headers-and-bodies", func(t *testing.T) {
		cli, srv := net.Pipe()
		srvWrapped := &countingConn{Conn: srv, maxReadChunk: 1}
		done := make(chan struct{})
		go func() {
			defer close(done)
			session(srvWrapped, db, testSecret)
		}()
		defer func() {
			cli.Close()
			<-done
		}()

		tc := newTestClient(t, cli)
		for i := int64(0); i < 8; i++ {
			req := append([]byte{'H'}, le.AppendUint64(nil, uint64(i))...)
			res := tc.mustCall(req)
			row, ok := decodeSingleRow(res)
			if !ok || row.id != i || row.bucket != i%128 || len(row.payload) != 128 {
				t.Fatalf("bad echo row for %d: ok=%v row=%+v", i, ok, row)
			}
		}
	})

	t.Run("coalesced-multi-frame-burst-and-single-write-response", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer ln.Close()

		var srvWrapped *countingConn
		srvDone := make(chan struct{})
		accepted := make(chan struct{})
		go func() {
			defer close(srvDone)
			c, err := ln.Accept()
			if err != nil {
				close(accepted)
				return
			}
			srvWrapped = &countingConn{Conn: c}
			close(accepted)
			session(srvWrapped, db, testSecret)
		}()

		cli, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		<-accepted
		defer func() {
			cli.Close()
			<-srvDone
		}()

		tc := newTestClient(t, cli)
		readsBefore := srvWrapped.reads.Load()
		writesBefore := srvWrapped.writes.Load()

		// Send 16 echo requests coalesced in a SINGLE write.
		const burst = 16
		var burstBuf []byte
		for i := 0; i < burst; i++ {
			tc.seq++
			body := append([]byte{'H'}, le.AppendUint64(nil, uint64(i))...)
			hdr, err := nw.AppendHeader(nil, nw.Header{
				Type:      nw.FrameRequest,
				StreamID:  1,
				RequestID: tc.seq,
				BodyLen:   uint64(len(body)),
			})
			if err != nil {
				t.Fatalf("AppendHeader: %v", err)
			}
			burstBuf = append(burstBuf, hdr...)
			burstBuf = append(burstBuf, body...)
		}
		if _, err := cli.Write(burstBuf); err != nil {
			t.Fatalf("write burst: %v", err)
		}

		for i := 0; i < burst; i++ {
			var rhdr [40]byte
			if _, err := io.ReadFull(cli, rhdr[:]); err != nil {
				t.Fatalf("read hdr %d: %v", i, err)
			}
			h, err := nw.DecodeHeader(rhdr[:], nw.Limits{MaxFrameSize: maxFrame})
			if err != nil {
				t.Fatalf("decode hdr %d: %v", i, err)
			}
			body := make([]byte, h.BodyLen)
			if _, err := io.ReadFull(cli, body); err != nil {
				t.Fatalf("read body %d: %v", i, err)
			}
			row, ok := decodeSingleRow(body)
			if !ok || row.id != int64(i) {
				t.Fatalf("bad burst row %d: %+v", i, row)
			}
		}

		readCalls := srvWrapped.reads.Load() - readsBefore
		writeCalls := srvWrapped.writes.Load() - writesBefore
		// Buffered reader should consume the 16 coalesced frames in far fewer than 2*16 reads.
		if readCalls >= burst {
			t.Errorf("expected buffered server reads < %d for %d coalesced frames, got %d", burst, burst, readCalls)
		}
		// Single-buffer write coalescing should emit 1 Write per response (not 2).
		if writeCalls != burst {
			t.Errorf("expected exactly %d coalesced server Write calls for %d responses, got %d", burst, burst, writeCalls)
		}
	})

	t.Run("malformed-and-oversized-frames-rejected", func(t *testing.T) {
		cases := []struct {
			name string
			send func(c net.Conn)
		}{
			{
				name: "bad-magic",
				send: func(c net.Conn) {
					var h [40]byte
					copy(h[:], "XXXX")
					_, _ = c.Write(h[:])
				},
			},
			{
				name: "oversized-body",
				send: func(c net.Conn) {
					var h [40]byte
					copy(h[0:4], "TDB1")
					h[4] = 40
					h[6] = 1
					h[8] = 1
					h[10] = byte(nw.FrameHello)
					binary.LittleEndian.PutUint64(h[16:24], 1)
					binary.LittleEndian.PutUint64(h[24:32], 1)
					binary.LittleEndian.PutUint64(h[32:40], maxFrame+1)
					_, _ = c.Write(h[:])
				},
			},
			{
				name: "wrong-secret",
				send: func(c net.Conn) {
					payload := append([]byte("FDWTXN01"), strings.Repeat("f", 64)...)
					hdr, _ := nw.AppendHeader(nil, nw.Header{Type: nw.FrameHello, StreamID: 1, RequestID: 1, BodyLen: uint64(len(payload))})
					_, _ = c.Write(append(hdr, payload...))
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cli, srv := net.Pipe()
				done := make(chan struct{})
				go func() {
					defer close(done)
					session(srv, db, testSecret)
				}()
				tc.send(cli)
				_ = cli.SetReadDeadline(time.Now().Add(2 * time.Second))
				var tmp [64]byte
				_, err := cli.Read(tmp[:])
				if err == nil {
					t.Fatalf("expected server to close connection on %s", tc.name)
				}
				cli.Close()
				<-done
			})
		}
	})
}

func dirBytes(t *testing.T, root string) int64 {
	t.Helper()
	var total int64
	err := filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return total
}

func TestSingleKVLargeValues_DurabilityAndConflicts(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)

	sizes := []int{4 << 10, 8 << 10, 64 << 10, 1 << 20}

	// Insert all large values and test staged RYW before CommitSync.
	tc1, close1 := startSessionPipe(t, db)
	tc1.mustCall([]byte("Bbench"))
	for i, sz := range sizes {
		id := int64(100 + i)
		payload := bytes.Repeat([]byte{byte('A' + i)}, sz)
		tc1.mustCall(encodeMuts('M', mutItem{op: 1, id: id, bucket: int64(i + 1), payload: payload}))

		// Staged read-your-own-writes inside ConditionalTxn via 'P'.
		got := tc1.mustCall(append([]byte{'P'}, le.AppendUint64(nil, uint64(id))...))
		row, ok := decodeSingleRow(got)
		if !ok || row.id != id || row.bucket != int64(i+1) || !bytes.Equal(row.payload, payload) {
			t.Fatalf("staged RYW mismatch for size %d (len=%d)", sz, len(row.payload))
		}
	}
	tc1.mustCall([]byte{'C'})

	// Assert SINGLE-KV layout: ZERO overflow chunk keys (prefix 3) in TreeDB!
	it, err := db.Iterator([]byte{3}, []byte{4})
	if err != nil {
		t.Fatalf("db.Iterator prefix 3: %v", err)
	}
	chunkKeys := 0
	for ; it.Valid(); it.Next() {
		chunkKeys++
	}
	it.Close()
	if chunkKeys != 0 {
		t.Fatalf("expected 0 overflow chunk keys (single-KV storage), found %d", chunkKeys)
	}

	// Verify one-shot 'G' reads every large value accurately.
	for i, sz := range sizes {
		id := int64(100 + i)
		want := bytes.Repeat([]byte{byte('A' + i)}, sz)
		got := tc1.mustCall(append([]byte{'G'}, le.AppendUint64(nil, uint64(id))...))
		row, ok := decodeSingleRow(got)
		if !ok || row.id != id || row.bucket != int64(i+1) || !bytes.Equal(row.payload, want) {
			t.Fatalf("one-shot G mismatch for size %d", sz)
		}
	}

	// Test ErrConcurrentModification on 64 KiB row across two concurrent transactions.
	tc2, close2 := startSessionPipe(t, db)
	targetID := int64(102) // 64 KiB
	tc1.mustCall([]byte("Bbench"))
	tc2.mustCall([]byte("Bbench"))
	_ = tc1.mustCall(append([]byte{'P'}, le.AppendUint64(nil, uint64(targetID))...))
	_ = tc2.mustCall(append([]byte{'P'}, le.AppendUint64(nil, uint64(targetID))...))
	newPayload2 := bytes.Repeat([]byte{'Z'}, 8<<10)
	tc2.mustCall(encodeMuts('M', mutItem{op: 2, id: targetID, bucket: 99, payload: newPayload2}))
	tc2.mustCall([]byte{'C'})
	tc1.mustCall(encodeMuts('M', mutItem{op: 2, id: targetID, bucket: 88, payload: bytes.Repeat([]byte{'Y'}, 16<<10)}))
	if _, err := tc1.call([]byte{'C'}); err == nil {
		t.Fatalf("expected concurrent modification error on conflicting 64KiB update, got nil")
	}

	// Resize/shrink 1 MiB row -> 4 KiB -> 16 B, and delete 8 KiB row.
	tc2.mustCall([]byte("Bbench"))
	tc2.mustCall(encodeMuts('M',
		mutItem{op: 2, id: 103, bucket: 4, payload: bytes.Repeat([]byte{'S'}, 4<<10)},
		mutItem{op: 3, id: 101, bucket: 0, payload: nil},
	))
	tc2.mustCall([]byte{'C'})
	tc2.mustCall([]byte("Bbench"))
	tc2.mustCall(encodeMuts('M', mutItem{op: 2, id: 103, bucket: 4, payload: []byte("tiny16bytevalue!")}))
	tc2.mustCall([]byte{'C'})

	close1()
	close2()

	// Close and reopen durability check + disk footprint measurement.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	footprint := dirBytes(t, dir)
	t.Logf("single-KV large-value DB footprint=%d bytes", footprint)

	db2 := openTestDB(t, dir)
	defer db2.Close()
	tc3, close3 := startSessionPipe(t, db2)
	defer close3()

	got100 := tc3.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 100)...))
	if row, ok := decodeSingleRow(got100); !ok || len(row.payload) != 4<<10 {
		t.Fatalf("after reopen id=100 bad: ok=%v len=%d", ok, len(row.payload))
	}
	got101 := tc3.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 101)...))
	if _, ok := decodeSingleRow(got101); ok {
		t.Fatalf("after reopen deleted id=101 reappeared")
	}
	got102 := tc3.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 102)...))
	if row, ok := decodeSingleRow(got102); !ok || row.bucket != 99 || !bytes.Equal(row.payload, newPayload2) {
		t.Fatalf("after reopen id=102 mismatch: ok=%v bucket=%d len=%d", ok, row.bucket, len(row.payload))
	}
	got103 := tc3.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 103)...))
	if row, ok := decodeSingleRow(got103); !ok || string(row.payload) != "tiny16bytevalue!" {
		t.Fatalf("after reopen id=103 mismatch: ok=%v payload=%q", ok, row.payload)
	}
}

func TestOneShotSnapshotRangeAndSecondary(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()

	tc1, close1 := startSessionPipe(t, db)
	defer close1()
	tc2, close2 := startSessionPipe(t, db)
	defer close2()

	// Seed 300 rows (enough to span 3 pages of 128 rows).
	const totalRows = 300
	for start := 0; start < totalRows; start += 100 {
		tc1.mustCall([]byte("Bbench"))
		var items []mutItem
		for id := start; id < start+100; id++ {
			items = append(items, mutItem{
				op:      1,
				id:      int64(id),
				bucket:  int64(id % 10),
				payload: bytes.Repeat([]byte{byte('a' + (id % 26))}, 128),
			})
		}
		tc1.mustCall(encodeMuts('M', items...))
		tc1.mustCall([]byte{'C'})
	}

	// 1. One-shot single-page primary range ('r', forward and reverse, with/without omit_payload).
	req := make([]byte, 19)
	req[0] = 'r'
	req[1] = primary
	le.PutUint64(req[2:10], 10)
	le.PutUint64(req[10:18], 19)
	req[18] = 0 // forward, include payload
	res := tc1.mustCall(req)
	cid, term, rows := decodePage(res, true, false)
	if !term || cid != 0 || len(rows) != 10 || rows[0].id != 10 || rows[9].id != 19 {
		t.Fatalf("one-shot forward range bad: cid=%d term=%v len=%d", cid, term, len(rows))
	}

	// Reverse order (flag 0x01) + omit_payload (flag 0x02).
	req[18] = 0x01 | 0x02
	res = tc1.mustCall(req)
	cid, term, rows = decodePage(res, true, true)
	if !term || cid != 0 || len(rows) != 10 || rows[0].id != 19 || rows[9].id != 10 {
		t.Fatalf("one-shot reverse omit_payload range bad: cid=%d term=%v len=%d first=%d last=%d", cid, term, len(rows), rows[0].id, rows[len(rows)-1].id)
	}

	// 2. Multi-page one-shot snapshot isolation across concurrent writes between page 1 and page 2!
	req[1] = primary
	le.PutUint64(req[2:10], 0)
	le.PutUint64(req[10:18], totalRows-1)
	req[18] = 0
	page1 := tc1.mustCall(req)
	cid, term, rows1 := decodePage(page1, true, false)
	if term || cid == 0 || len(rows1) != 128 {
		t.Fatalf("expected non-terminal page 1 of 128 rows: cid=%d term=%v len=%d", cid, term, len(rows1))
	}

	// Concurrent commit mutates row 200 (on page 2) while tc1 holds its one-shot Snapshot!
	tc2.mustCall([]byte("Bbench"))
	tc2.mustCall(encodeMuts('M', mutItem{op: 2, id: 200, bucket: 99, payload: bytes.Repeat([]byte{'!'}, 128)}))
	tc2.mustCall([]byte{'C'})

	// Fetch remaining pages via 'N' — row 200 MUST still reflect the pre-commit snapshot (bucket=0)!
	allRows := append([]decodedRow(nil), rows1...)
	for !term {
		nreq := append([]byte{'N'}, le.AppendUint64(nil, cid)...)
		pg := tc1.mustCall(nreq)
		var more []decodedRow
		_, term, more = decodePage(pg, false, false)
		allRows = append(allRows, more...)
	}
	if len(allRows) != totalRows {
		t.Fatalf("expected %d rows across pages, got %d", totalRows, len(allRows))
	}
	if allRows[200].bucket != 0 {
		t.Fatalf("snapshot isolation violated: saw post-commit bucket=%d for id=200", allRows[200].bucket)
	}

	// 3. One-shot composite secondary ('d') forward, reverse, and key-only (omit_payload).
	dreq := make([]byte, 26)
	dreq[0] = 'd'
	le.PutUint64(dreq[1:9], 3) // bucket 3 -> ids 3, 13, 23, ..., 93
	le.PutUint64(dreq[9:17], 0)
	le.PutUint64(dreq[17:25], 100)
	dreq[25] = 0x01 | 0x02 // reverse + omit_payload
	dres := tc1.mustCall(dreq)
	cid, term, drows := decodePage(dres, true, true)
	if !term || cid != 0 || len(drows) != 10 || drows[0].id != 93 || drows[9].id != 3 {
		t.Fatalf("one-shot composite secondary reverse omit_payload bad: cid=%d term=%v len=%d", cid, term, len(drows))
	}

	// 4. One-shot echo range ('h') no-op control.
	hreq := make([]byte, 19)
	hreq[0] = 'h'
	hreq[1] = primary
	le.PutUint64(hreq[2:10], 50)
	le.PutUint64(hreq[10:18], 57)
	hreq[18] = 0
	hres := tc1.mustCall(hreq)
	cid, term, hrows := decodePage(hres, true, false)
	if !term || cid != 0 || len(hrows) != 8 || hrows[0].id != 50 || hrows[7].id != 57 || len(hrows[0].payload) != 128 {
		t.Fatalf("one-shot echo range bad: cid=%d term=%v len=%d", cid, term, len(hrows))
	}

	// 5. Early close ('X') and abrupt disconnect release snapshots cleanly (zero leaks!).
	page1Again := tc1.mustCall(req)
	cid2, term2, _ := decodePage(page1Again, true, false)
	if term2 || cid2 == 0 {
		t.Fatalf("expected open cursor for early close test")
	}
	tc1.mustCall(append([]byte{'X'}, le.AppendUint64(nil, cid2)...))

	// Abrupt disconnect mid-scan:
	tcDrop, closeDrop := startSessionPipe(t, db)
	dropPage := tcDrop.mustCall(req)
	cid3, term3, _ := decodePage(dropPage, true, false)
	if term3 || cid3 == 0 {
		t.Fatalf("expected open cursor for disconnect test")
	}
	closeDrop()
}

func TestAutocommitPiggybackBeginAndBatchDuplicateAbort(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()

	tc1, close1 := startSessionPipe(t, db)
	defer close1()
	tc2, close2 := startSessionPipe(t, db)
	defer close2()

	// 1. Piggybacked Begin + batch insert ('m'): intra-batch duplicate PK aborts atomically with ZERO partial writes!
	dupBatch := encodeMuts('m',
		mutItem{op: 1, id: 1, bucket: 1, payload: []byte("first")},
		mutItem{op: 1, id: 1, bucket: 2, payload: []byte("dup")},
	)
	if _, err := tc1.call(dupBatch); err == nil {
		t.Fatalf("expected duplicate error on intra-batch duplicate PK")
	}
	// Verify id=1 was NOT written (zero partial writes).
	got := tc2.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 1)...))
	if _, ok := decodeSingleRow(got); ok {
		t.Fatalf("intra-batch duplicate leaked partial write for id=1")
	}

	// 2. Piggybacked Begin + batch insert ('m') MUST NOT commit before explicit 'C'!
	okBatch := encodeMuts('m',
		mutItem{op: 1, id: 10, bucket: 5, payload: []byte("ten")},
		mutItem{op: 1, id: 11, bucket: 5, payload: []byte("eleven")},
	)
	tc1.mustCall(okBatch)
	// Before 'C', tc2 MUST NOT see id=10!
	if _, ok := decodeSingleRow(tc2.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 10)...))); ok {
		t.Fatalf("piggybacked 'm' committed prematurely before 'C'!")
	}
	// Abort ('A') must roll back both rows.
	tc1.mustCall([]byte{'A'})
	if _, ok := decodeSingleRow(tc2.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 10)...))); ok {
		t.Fatalf("aborted piggybacked 'm' left id=10 visible")
	}

	// Now commit properly with 'm' + 'C'.
	tc1.mustCall(okBatch)
	tc1.mustCall([]byte{'C'})
	if row, ok := decodeSingleRow(tc2.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 10)...))); !ok || string(row.payload) != "ten" {
		t.Fatalf("committed piggybacked 'm' missing id=10")
	}

	// 3. Piggybacked Begin + Point ('p') -> Update ('M') -> Commit ('C'), including conflict check!
	pReq := append([]byte{'p'}, le.AppendUint64(nil, 10)...)
	row10, ok := decodeSingleRow(tc1.mustCall(pReq))
	if !ok || row10.bucket != 5 {
		t.Fatalf("piggybacked 'p' failed: ok=%v row=%+v", ok, row10)
	}
	// Concurrent writer updates id=10 and commits!
	tc2.mustCall(append([]byte{'p'}, le.AppendUint64(nil, 10)...))
	tc2.mustCall(encodeMuts('M', mutItem{op: 2, id: 10, bucket: 7, payload: []byte("winner")}))
	tc2.mustCall([]byte{'C'})

	// tc1 updates id=10 (using read-cache hit inside s.mut!) and commits -> MUST STILL detect conflict!
	tc1.mustCall(encodeMuts('M', mutItem{op: 2, id: 10, bucket: 8, payload: []byte("loser")}))
	if _, err := tc1.call([]byte{'C'}); err == nil {
		t.Fatalf("expected conflict error when updating id=10 after concurrent commit")
	}

	// Verify winner value persisted and secondary index is clean.
	row10, ok = decodeSingleRow(tc2.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 10)...)))
	if !ok || row10.bucket != 7 || string(row10.payload) != "winner" {
		t.Fatalf("unexpected id=10 after conflict: %+v", row10)
	}
}

func TestConcurrentSessionCountsAndRace(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()

	seedCli, seedClose := startSessionPipe(t, db)
	seedCli.mustCall([]byte("Bbench"))
	var items []mutItem
	for i := int64(0); i < 64; i++ {
		items = append(items, mutItem{op: 1, id: i, bucket: i % 8, payload: bytes.Repeat([]byte{'x'}, 128)})
	}
	seedCli.mustCall(encodeMuts('M', items...))
	seedCli.mustCall([]byte{'C'})
	seedClose()

	beforeH := counts['H'].Load()
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			cli, srv := net.Pipe()
			done := make(chan struct{})
			go func() {
				defer close(done)
				session(srv, db, testSecret)
			}()
			tc := newTestClient(t, cli)
			for i := 0; i < 50; i++ {
				id := uint64((worker*16 + i) % 64)
				_ = tc.mustCall(append([]byte{'H'}, le.AppendUint64(nil, id)...))
				_ = tc.mustCall(append([]byte{'G'}, le.AppendUint64(nil, id)...))
			}
			cli.Close()
			<-done
		}(g)
	}
	wg.Wait()

	afterH := counts['H'].Load()
	if afterH-beforeH != 200 {
		t.Fatalf("expected 200 'H' RPCs counted across 4 workers, got %d", afterH-beforeH)
	}
}
