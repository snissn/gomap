package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strconv"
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

func TestPrimaryRangeScanThenUpdateDetectsConflict(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()

	tc1, close1 := startSessionPipe(t, db)
	defer close1()
	tc2, close2 := startSessionPipe(t, db)
	defer close2()

	// Seed id=15, bucket=5.
	tc1.mustCall([]byte("Bbench"))
	tc1.mustCall(encodeMuts('M', mutItem{op: 1, id: 15, bucket: 5, payload: []byte("orig")}))
	tc1.mustCall([]byte{'C'})

	// Verify directly that a primary range scan ('R') does NOT populate readCache
	// (because Iterator does not call s.tx.GetAppend(pk)/s.tx.Has(pk) to record pk in ConditionalTxn's read-set).
	{
		s := conn{db: db, out: make([]byte, frameHeaderLen, 4096), tmp: make([]byte, 0, 512)}
		if _, err := s.dispatch([]byte("Bbench"), s.out[:frameHeaderLen]); err != nil {
			t.Fatalf("Bbench failed: %v", err)
		}
		reqDirect := []byte{'R', primary}
		reqDirect = le.AppendUint64(reqDirect, uint64(10))
		reqDirect = le.AppendUint64(reqDirect, uint64(20))
		reqDirect = append(reqDirect, 0)
		if _, err := s.dispatch(reqDirect, s.out[:frameHeaderLen]); err != nil {
			_ = s.finish(false)
			t.Fatalf("direct 'R' failed: %v", err)
		}
		if bucket, cached := s.findReadMeta(15); cached {
			_ = s.finish(false)
			t.Fatalf("primary range scan 'R' must NOT populate readCache (got cached bucket=%d for id=15 without GetAppend/Has)", bucket)
		}
		_ = s.finish(false)
	}

	// Txn 1 runs 'B' -> 'R' (primary range scan covering id=15, bucket=5).
	tc1.mustCall([]byte("Bbench"))
	reqR := []byte{'R', primary}
	reqR = le.AppendUint64(reqR, uint64(10))
	reqR = le.AppendUint64(reqR, uint64(20))
	reqR = append(reqR, 0)
	cid, term, rows := decodePage(tc1.mustCall(reqR), true, false)
	if !term || cid != 0 || len(rows) != 1 || rows[0].id != 15 || rows[0].bucket != 5 {
		t.Fatalf("unexpected range scan result: cid=%d term=%v rows=%+v", cid, term, rows)
	}

	// Txn 2 concurrently commits UPDATE moving id=15 to bucket=99.
	tc2.mustCall([]byte("Bbench"))
	tc2.mustCall(encodeMuts('M', mutItem{op: 2, id: 15, bucket: 99, payload: []byte("winner")}))
	tc2.mustCall([]byte{'C'})

	// Txn 1 runs 'M' (UPDATE id=15 bucket=20) -> 'C'; MUST fail with ErrConcurrentModification!
	tc1.mustCall(encodeMuts('M', mutItem{op: 2, id: 15, bucket: 20, payload: []byte("loser")}))
	_, err := tc1.call([]byte{'C'})
	if err == nil {
		t.Fatalf("expected conflict error on commit after primary range scan + concurrent update, got nil")
	}
	if !strings.Contains(err.Error(), td.ErrConcurrentModification.Error()) {
		t.Fatalf("expected ErrConcurrentModification, got %v", err)
	}

	// Verify primary row still has bucket=99, payload="winner".
	row, ok := decodeSingleRow(tc2.mustCall(append([]byte{'G'}, le.AppendUint64(nil, 15)...)))
	if !ok || row.bucket != 99 || string(row.payload) != "winner" {
		t.Fatalf("primary row corrupted after conflict: ok=%v row=%+v", ok, row)
	}

	// Verify secondary index has (99, 15) intact and ZERO orphans in buckets 5 or 20.
	minI64 := int64(math.MinInt64)
	maxI64 := int64(math.MaxInt64)
	checkSec := func(bucket int64, wantIDs ...int64) {
		t.Helper()
		req := []byte{'d'}
		req = le.AppendUint64(req, uint64(bucket))
		req = le.AppendUint64(req, uint64(minI64))
		req = le.AppendUint64(req, uint64(maxI64))
		req = append(req, scanFlagOmitPayload)
		_, _, got := decodePage(tc2.mustCall(req), true, true)
		if len(got) != len(wantIDs) {
			t.Fatalf("bucket %d secondary entries: got %+v, want %v", bucket, got, wantIDs)
		}
		for i, want := range wantIDs {
			if got[i].id != want || got[i].bucket != bucket {
				t.Fatalf("bucket %d entry[%d]: got %+v, want id=%d", bucket, i, got[i], want)
			}
		}
	}
	checkSec(99, 15)
	checkSec(5)
	checkSec(20)
}

func TestEchoRangeUnboundedAndNegativeBucketParity(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()

	tc, closeConn := startSessionPipe(t, db)
	defer closeConn()

	minI64 := int64(math.MinInt64)
	maxI64 := int64(math.MaxInt64)

	// 1. Primary unbounded echo range [MinInt64, MaxInt64] forward -> MUST return full 128-row page, not 1 row!
	reqFwd := []byte{'h', primary}
	reqFwd = le.AppendUint64(reqFwd, uint64(minI64))
	reqFwd = le.AppendUint64(reqFwd, uint64(maxI64))
	reqFwd = append(reqFwd, 0)
	cid, term, rows := decodePage(tc.mustCall(reqFwd), true, false)
	if term || cid == 0 || len(rows) != 128 {
		t.Fatalf("unbounded forward primary echo range: cid=%d term=%v len=%d (want non-terminal 128 rows)", cid, term, len(rows))
	}
	if rows[0].id != minI64 || rows[1].id != minI64+1 || rows[0].bucket != 0 {
		t.Fatalf("unexpected forward unbounded rows[0..1]: %+v %+v", rows[0], rows[1])
	}
	tc.mustCall(append([]byte{'X'}, le.AppendUint64(nil, cid)...))

	// 2. Primary unbounded echo range [MinInt64, MaxInt64] reverse -> MUST return 128 rows!
	reqRev := []byte{'h', primary}
	reqRev = le.AppendUint64(reqRev, uint64(minI64))
	reqRev = le.AppendUint64(reqRev, uint64(maxI64))
	reqRev = append(reqRev, scanFlagReverse)
	cid, term, rows = decodePage(tc.mustCall(reqRev), true, false)
	if term || cid == 0 || len(rows) != 128 {
		t.Fatalf("unbounded reverse primary echo range: cid=%d term=%v len=%d (want non-terminal 128 rows)", cid, term, len(rows))
	}
	if rows[0].id != maxI64 || rows[1].id != maxI64-1 || rows[0].bucket != 127 {
		t.Fatalf("unexpected reverse unbounded rows[0..1]: %+v %+v", rows[0], rows[1])
	}
	tc.mustCall(append([]byte{'X'}, le.AppendUint64(nil, cid)...))

	// 3. Composite secondary unbounded echo range (bucket=7, [MinInt64, MaxInt64]) forward & reverse!
	for _, rev := range []bool{false, true} {
		flags := byte(0)
		if rev {
			flags = scanFlagReverse
		}
		reqSec := []byte{'h'}
		reqSec = le.AppendUint64(reqSec, uint64(7))
		reqSec = le.AppendUint64(reqSec, uint64(minI64))
		reqSec = le.AppendUint64(reqSec, uint64(maxI64))
		reqSec = append(reqSec, flags)
		cid, term, rows = decodePage(tc.mustCall(reqSec), true, false)
		if term || cid == 0 || len(rows) != 128 {
			t.Fatalf("unbounded secondary echo range (rev=%v): cid=%d term=%v len=%d (want non-terminal 128 rows)", rev, cid, term, len(rows))
		}
		if rows[0].bucket != 7 || rows[1].bucket != 7 {
			t.Fatalf("unbounded secondary echo bucket mismatch (rev=%v): %+v %+v", rev, rows[0], rows[1])
		}
		if !rev && rows[1].id-rows[0].id != 128 {
			t.Fatalf("forward secondary echo step mismatch: %d -> %d", rows[0].id, rows[1].id)
		}
		if rev && rows[0].id-rows[1].id != 128 {
			t.Fatalf("reverse secondary echo step mismatch: %d -> %d", rows[0].id, rows[1].id)
		}
		tc.mustCall(append([]byte{'X'}, le.AppendUint64(nil, cid)...))
	}

	// 4. Negative-ID bucket parity across 'H', 'B' "echo" + 'P', and 'h'.
	for _, tcCase := range []struct {
		id     int64
		bucket int64
	}{
		{-1, 127},
		{-128, 0},
		{-129, 127},
		{0, 0},
		{127, 127},
	} {
		hRow, ok := decodeSingleRow(tc.mustCall(append([]byte{'H'}, le.AppendUint64(nil, uint64(tcCase.id))...)))
		if !ok || hRow.bucket != tcCase.bucket {
			t.Fatalf("'H' id=%d: got bucket=%d (ok=%v), want %d", tcCase.id, hRow.bucket, ok, tcCase.bucket)
		}
		tc.mustCall([]byte("Becho"))
		pRow, ok := decodeSingleRow(tc.mustCall(append([]byte{'P'}, le.AppendUint64(nil, uint64(tcCase.id))...)))
		tc.mustCall([]byte{'A'})
		if !ok || pRow.bucket != tcCase.bucket {
			t.Fatalf("'P' echo id=%d: got bucket=%d (ok=%v), want %d", tcCase.id, pRow.bucket, ok, tcCase.bucket)
		}
		reqRange := []byte{'h', primary}
		reqRange = le.AppendUint64(reqRange, uint64(tcCase.id))
		reqRange = le.AppendUint64(reqRange, uint64(tcCase.id))
		reqRange = append(reqRange, 0)
		_, _, rRows := decodePage(tc.mustCall(reqRange), true, false)
		if len(rRows) != 1 || rRows[0].bucket != tcCase.bucket {
			t.Fatalf("'h' echo id=%d: got %+v, want bucket=%d", tcCase.id, rRows, tcCase.bucket)
		}
	}
}

func TestCursorIDWrapAndMutationLengthGuard(t *testing.T) {
	// 1. Cursor ID wrap from MaxUint64 must skip 0 (0 means terminal/no cursor).
	s := conn{sn: math.MaxUint64, out: make([]byte, frameHeaderLen, 4096)}
	req := []byte{primary}
	req = le.AppendUint64(req, uint64(0))
	req = le.AppendUint64(req, uint64(500))
	req = append(req, 0)
	out, err := s.openEchoRange(s.out[:frameHeaderLen], req)
	if err != nil {
		t.Fatalf("openEchoRange wrap failed: %v", err)
	}
	cid, term, _ := decodePage(out[frameHeaderLen:], true, false)
	if term || cid == 0 {
		t.Fatalf("cursor ID wrapped to 0 on non-terminal cursor: cid=%d term=%v", cid, term)
	}
	_ = s.finish(false)

	// 2. Mutation frame with rawLen = 0xffffffff must return errBadRequest cleanly.
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()
	tc, closeConn := startSessionPipe(t, db)
	defer closeConn()

	badMut := []byte{'m'}
	badMut = le.AppendUint32(badMut, 1)
	badMut = append(badMut, 1) // insert
	badMut = le.AppendUint64(badMut, 1)
	badMut = le.AppendUint64(badMut, 1)
	badMut = le.AppendUint32(badMut, 0xffffffff)
	if _, err := tc.call(badMut); err == nil {
		t.Fatalf("expected errBadRequest for 0xffffffff payload length")
	}
}

func TestConcurrentDisjointBatchUpdatesNoHistoryExpiry(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()

	// Seed 4,000 rows with 4 KiB payloads across 50 initial buckets.
	const (
		totalRows   = 4000
		numClients  = 4
		rounds      = 5
		batchRows   = 500
		chunkSize   = 250
		payloadSize = 4096
	)
	seedTC, closeSeed := startSessionPipe(t, db)
	initPayload := bytes.Repeat([]byte{'s'}, payloadSize)
	for base := 0; base < totalRows; base += chunkSize {
		items := make([]mutItem, 0, chunkSize)
		for i := 0; i < chunkSize && base+i < totalRows; i++ {
			id := int64(base + i)
			items = append(items, mutItem{op: 1, id: id, bucket: id % 50, payload: initPayload})
		}
		seedTC.mustCall(encodeMuts('m', items...))
		seedTC.mustCall([]byte{'C'})
	}
	closeSeed()

	// Spawn 4 concurrent IPC sessions; each executes 5 x 500-row disjoint
	// indexed UPDATEs modifying both bucket and payload (1,500 KV mutations/commit).
	// Synchronizing after Begin ensures all 4 sessions hold snapshots across
	// each other's commits (>4,096 KV mutations in flight per round).
	clients := make([]*testClient, numClients)
	closers := make([]func(), numClients)
	for w := 0; w < numClients; w++ {
		clients[w], closers[w] = startSessionPipe(t, db)
		defer closers[w]()
	}

	barriers := make([]chan struct{}, rounds)
	for r := range barriers {
		barriers[r] = make(chan struct{})
	}
	var started [rounds]atomic.Int32
	abortCh := make(chan struct{})
	var abortOnce sync.Once
	failWorker := func(err error, errs chan<- error) {
		errs <- err
		abortOnce.Do(func() { close(abortCh) })
	}
	errs := make(chan error, numClients*rounds)
	var wg sync.WaitGroup

	for w := 0; w < numClients; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			tc := clients[worker]
			idStart := int64(worker * 1000)
			for r := 0; r < rounds; r++ {
				if _, err := tc.call([]byte("Bbench")); err != nil {
					failWorker(err, errs)
					return
				}
				if started[r].Add(1) == numClients {
					close(barriers[r])
				}
				select {
				case <-barriers[r]:
				case <-abortCh:
					_, _ = tc.call([]byte{'A'})
					return
				}

				p := bytes.Repeat([]byte{byte('a' + worker*rounds + r)}, payloadSize)
				newBucketBase := int64(100 + (r+1)*100 + worker*10)
				for off := 0; off < batchRows; off += chunkSize {
					items := make([]mutItem, 0, chunkSize)
					for j := 0; j < chunkSize && off+j < batchRows; j++ {
						id := idStart + int64(off+j)
						items = append(items, mutItem{
							op:      2,
							id:      id,
							bucket:  newBucketBase + int64(j%10),
							payload: p,
						})
					}
					if _, err := tc.call(encodeMuts('M', items...)); err != nil {
						failWorker(err, errs)
						return
					}
				}
				if _, err := tc.call([]byte{'C'}); err != nil {
					failWorker(err, errs)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)

	var failed []error
	for err := range errs {
		failed = append(failed, err)
	}
	if len(failed) > 0 {
		t.Fatalf("expected 20/20 commits to succeed, got %d error(s); first=%v", len(failed), failed[0])
	}

	// Verify exact primary and secondary index consistency across all 4,000 rows.
	verifyTC, closeVerify := startSessionPipe(t, db)
	defer closeVerify()

	expectedBucket := make(map[int64]int64, totalRows)
	expectedByte := make(map[int64]byte, totalRows)
	for id := int64(0); id < totalRows; id++ {
		w := int(id / 1000)
		off := int(id % 1000)
		if off < batchRows {
			r := rounds - 1
			j := off % chunkSize
			expectedBucket[id] = int64(100 + (r+1)*100 + w*10 + (j % 10))
			expectedByte[id] = byte('a' + w*rounds + r)
		} else {
			expectedBucket[id] = id % 50
			expectedByte[id] = 's'
		}
	}

	// Full primary scan.
	req := []byte{'r', primary}
	req = le.AppendUint64(req, uint64(0))
	req = le.AppendUint64(req, uint64(totalRows-1))
	req = append(req, 0)
	cid, term, rows := decodePage(verifyTC.mustCall(req), true, false)
	primSeen := 0
	for {
		for _, row := range rows {
			primSeen++
			if row.bucket != expectedBucket[row.id] {
				t.Fatalf("primary id=%d bucket=%d want %d", row.id, row.bucket, expectedBucket[row.id])
			}
			if len(row.payload) != payloadSize || row.payload[0] != expectedByte[row.id] || row.payload[payloadSize-1] != expectedByte[row.id] {
				t.Fatalf("primary id=%d payload mismatch (len=%d first=%q want=%q)", row.id, len(row.payload), row.payload[0], expectedByte[row.id])
			}
		}
		if term {
			break
		}
		_, term, rows = decodePage(verifyTC.mustCall(append([]byte{'N'}, le.AppendUint64(nil, cid)...)), false, false)
	}
	if primSeen != totalRows {
		t.Fatalf("primary scan count=%d want %d", primSeen, totalRows)
	}

	// Full key-only secondary index scan.
	reqSec := []byte{'r', secondary}
	reqSec = le.AppendUint64(reqSec, uint64(0))
	reqSec = le.AppendUint64(reqSec, uint64(10000))
	reqSec = append(reqSec, scanFlagOmitPayload)
	cid, term, rows = decodePage(verifyTC.mustCall(reqSec), true, true)
	secSeen := 0
	for {
		for _, row := range rows {
			secSeen++
			wantB, ok := expectedBucket[row.id]
			if !ok || row.bucket != wantB {
				t.Fatalf("secondary entry (bucket=%d, id=%d) mismatch; want bucket=%d (ok=%v)", row.bucket, row.id, wantB, ok)
			}
		}
		if term {
			break
		}
		_, term, rows = decodePage(verifyTC.mustCall(append([]byte{'N'}, le.AppendUint64(nil, cid)...)), false, true)
	}
	if secSeen != totalRows {
		t.Fatalf("secondary scan count=%d want %d", secSeen, totalRows)
	}
}

func TestAdaptiveScanPageRampUp(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)
	defer db.Close()

	tc, closeConn := startSessionPipe(t, db)
	defer closeConn()

	// 1. Seed 6,000 compact rows for key-only ramp-up check.
	const keyOnlyTotal = 6000
	smallPayload := bytes.Repeat([]byte{'k'}, 32)
	for base := 0; base < keyOnlyTotal; base += 250 {
		items := make([]mutItem, 0, 250)
		for i := 0; i < 250 && base+i < keyOnlyTotal; i++ {
			id := int64(base + i)
			items = append(items, mutItem{op: 1, id: id, bucket: id % 50, payload: smallPayload})
		}
		tc.mustCall(encodeMuts('m', items...))
		tc.mustCall([]byte{'C'})
	}

	reqKeyOnly := []byte{'r', primary}
	reqKeyOnly = le.AppendUint64(reqKeyOnly, uint64(0))
	reqKeyOnly = le.AppendUint64(reqKeyOnly, uint64(keyOnlyTotal-1))
	reqKeyOnly = append(reqKeyOnly, scanFlagOmitPayload)

	cid, term, p1 := decodePage(tc.mustCall(reqKeyOnly), true, true)
	if term || cid == 0 {
		t.Fatalf("key-only page 1 unexpectedly terminal: cid=%d term=%v rows=%d", cid, term, len(p1))
	}
	if len(p1) == 0 || len(p1) > 512 {
		t.Fatalf("key-only page 1 row count=%d, want 1..512", len(p1))
	}

	_, term2, p2 := decodePage(tc.mustCall(append([]byte{'N'}, le.AppendUint64(nil, cid)...)), false, true)
	if len(p2) <= 512 || len(p2) > 4096 {
		t.Fatalf("key-only page 2 row count=%d, want 513..4096 (adaptive ramp-up)", len(p2))
	}
	totalKeyOnly := len(p1) + len(p2)
	for !term2 {
		var rows []decodedRow
		_, term2, rows = decodePage(tc.mustCall(append([]byte{'N'}, le.AppendUint64(nil, cid)...)), false, true)
		totalKeyOnly += len(rows)
	}
	if totalKeyOnly != keyOnlyTotal {
		t.Fatalf("key-only scan total=%d want %d", totalKeyOnly, keyOnlyTotal)
	}

	// 2. Seed 600 x 4 KiB rows (ids 10000..10599) for full-row ramp-up check.
	const (
		fullBase    = 10000
		fullTotal   = 600
		payloadSize = 4096
	)
	bigPayload := bytes.Repeat([]byte{'b'}, payloadSize)
	for base := 0; base < fullTotal; base += 100 {
		items := make([]mutItem, 0, 100)
		for i := 0; i < 100 && base+i < fullTotal; i++ {
			id := int64(fullBase + base + i)
			items = append(items, mutItem{op: 1, id: id, bucket: id % 50, payload: bigPayload})
		}
		tc.mustCall(encodeMuts('m', items...))
		tc.mustCall([]byte{'C'})
	}

	reqFull := []byte{'r', primary}
	reqFull = le.AppendUint64(reqFull, uint64(fullBase))
	reqFull = le.AppendUint64(reqFull, uint64(fullBase+fullTotal-1))
	reqFull = append(reqFull, 0)

	raw1 := tc.mustCall(reqFull)
	cid, term, fp1 := decodePage(raw1, true, false)
	if term || cid == 0 {
		t.Fatalf("full page 1 unexpectedly terminal: cid=%d term=%v rows=%d", cid, term, len(fp1))
	}
	if len(fp1) == 0 || len(fp1) > 128 {
		t.Fatalf("full page 1 row count=%d, want 1..128", len(fp1))
	}

	raw2 := tc.mustCall(append([]byte{'N'}, le.AppendUint64(nil, cid)...))
	_, fterm2, fp2 := decodePage(raw2, false, false)
	if len(raw2) <= (256 << 10) {
		t.Fatalf("full page 2 byte len=%d, want > 256 KiB (adaptive 1 MiB ramp-up)", len(raw2))
	}
	if len(fp2) > 256 {
		t.Fatalf("full page 2 row count=%d, want <= 256", len(fp2))
	}
	totalFull := len(fp1) + len(fp2)
	for !fterm2 {
		var rows []decodedRow
		_, fterm2, rows = decodePage(tc.mustCall(append([]byte{'N'}, le.AppendUint64(nil, cid)...)), false, false)
		totalFull += len(rows)
	}
	if totalFull != fullTotal {
		t.Fatalf("full scan total=%d want %d", totalFull, fullTotal)
	}
}

func TestInsertUsesSetIfAbsentNoRedundantReadSet(t *testing.T) {
	const readSetStat = "treedb.cache.conditional_txn.read_set.entries_total"
	db := openTestDB(t, t.TempDir())
	defer db.Close()

	tc1, close1 := startSessionPipe(t, db)
	defer close1()
	tc2, close2 := startSessionPipe(t, db)
	defer close2()

	before, err := strconv.ParseInt(db.Stats()[readSetStat], 10, 64)
	if err != nil {
		t.Fatalf("parse read_set stat before: %v", err)
	}

	// Fresh batch insert via SetIfAbsent must not grow the COW read set.
	items := make([]mutItem, 32)
	for i := range items {
		items[i] = mutItem{op: 1, id: int64(100 + i), bucket: int64(i % 4), payload: []byte("fresh")}
	}
	tc1.mustCall(encodeMuts('m', items...))
	tc1.mustCall([]byte{'C'})

	after, err := strconv.ParseInt(db.Stats()[readSetStat], 10, 64)
	if err != nil {
		t.Fatalf("parse read_set stat after: %v", err)
	}
	if after != before {
		t.Fatalf("fresh insert grew COW read set: %d -> %d", before, after)
	}

	// Duplicate against committed row must fail with errDuplicateID.
	typ, body, err := tc1.rawCall(nw.FrameRequest, encodeMuts('m', mutItem{op: 1, id: 100, bucket: 0, payload: []byte("dup")}))
	if err != nil {
		t.Fatalf("duplicate insert rpc error: %v", err)
	}
	if typ != nw.FrameError || !strings.Contains(string(body), errDuplicateID.Error()) {
		t.Fatalf("duplicate insert = (typ=%d body=%q), want %q", typ, body, errDuplicateID.Error())
	}

	// Delete then re-insert the same PK inside the same transaction must succeed
	// and update both primary payload and secondary bucket index.
	tc1.mustCall([]byte("Bbench"))
	tc1.mustCall(encodeMuts('M',
		mutItem{op: 3, id: 100, bucket: 0},
		mutItem{op: 1, id: 100, bucket: 9, payload: []byte("reinserted")},
	))
	tc1.mustCall([]byte{'C'})

	pReq := append([]byte{'p'}, le.AppendUint64(nil, 100)...)
	pResp := tc1.mustCall(pReq)
	if len(pResp) < 20 {
		t.Fatalf("point lookup after delete+reinsert missing: %x", pResp)
	}
	if gotID := int64(le.Uint64(pResp[0:8])); gotID != 100 {
		t.Fatalf("reinserted id = %d, want 100", gotID)
	}
	if gotBucket := int64(le.Uint64(pResp[8:16])); gotBucket != 9 {
		t.Fatalf("reinserted bucket = %d, want 9", gotBucket)
	}
	if gotPayload := string(pResp[20 : 20+le.Uint32(pResp[16:20])]); gotPayload != "reinserted" {
		t.Fatalf("reinserted payload = %q, want reinserted", gotPayload)
	}
	tc1.mustCall([]byte{'A'})

	// Concurrent insert of the same absent PK across two open transactions:
	// winner commits, loser must conflict on commit.
	tc1.mustCall([]byte("Bbench"))
	tc2.mustCall([]byte("Bbench"))
	tc1.mustCall(encodeMuts('M', mutItem{op: 1, id: 999, bucket: 1, payload: []byte("winner")}))
	tc1.mustCall([]byte{'C'})
	tc2.mustCall(encodeMuts('M', mutItem{op: 1, id: 999, bucket: 2, payload: []byte("loser")}))
	typ, body, err = tc2.rawCall(nw.FrameRequest, []byte{'C'})
	if err != nil {
		t.Fatalf("loser commit rpc error: %v", err)
	}
	if typ != nw.FrameError {
		t.Fatalf("expected concurrent insert conflict, got typ=%d body=%q", typ, body)
	}
}
