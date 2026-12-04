package main

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	td "github.com/snissn/gomap/TreeDB"
	nw "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

type benchClient struct {
	b       testing.TB
	c       net.Conn
	br      *bufio.Reader
	seq     uint64
	reqBuf  []byte
	respBuf []byte
	hdr     [40]byte
	fastV2  bool
}

func startBenchOwner(b *testing.B, db *td.DB) (string, func()) {
	b.Helper()
	sockPath := filepath.Join(b.TempDir(), "ipc.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		b.Fatalf("listen unix: %v", err)
	}
	var wg sync.WaitGroup
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(conn net.Conn) {
				defer wg.Done()
				session(conn, db, testSecret)
			}(c)
		}
	}()
	return sockPath, func() {
		ln.Close()
		wg.Wait()
	}
}

func dialBenchClient(b testing.TB, sockPath string) *benchClient {
	b.Helper()
	c, err := net.Dial("unix", sockPath)
	if err != nil {
		b.Fatalf("dial unix: %v", err)
	}
	bc := &benchClient{
		b:       b,
		c:       c,
		br:      bufio.NewReaderSize(c, 64<<10),
		reqBuf:  make([]byte, 0, 64<<10),
		respBuf: make([]byte, 0, 64<<10),
	}
	typ, body, err := bc.callRaw(nw.FrameHello, append([]byte("FDWTXN01"), testSecret...))
	if err != nil || typ != nw.FrameHelloOK || string(body) != "FDWTXN01" {
		c.Close()
		b.Fatalf("hello failed: typ=%d err=%v", typ, err)
	}
	// Probe whether server supports v2 one-shot range/echo ('h').
	var probe [19]byte
	probe[0] = 'h'
	probe[1] = primary
	le.PutUint64(probe[2:10], 0)
	le.PutUint64(probe[10:18], 0)
	typ, _, err = bc.callRaw(nw.FrameRequest, probe[:])
	if err == nil && typ == nw.FrameResponse {
		bc.fastV2 = true
	}
	return bc
}

func (bc *benchClient) close() {
	_ = bc.c.Close()
}

func (bc *benchClient) callRaw(typ nw.FrameType, payload []byte) (nw.FrameType, []byte, error) {
	bc.seq++
	bc.reqBuf, _ = nw.AppendHeader(bc.reqBuf[:0], nw.Header{
		Type:      typ,
		StreamID:  1,
		RequestID: bc.seq,
		BodyLen:   uint64(len(payload)),
	})
	bc.reqBuf = append(bc.reqBuf, payload...)
	if _, err := bc.c.Write(bc.reqBuf); err != nil {
		return 0, nil, err
	}
	if _, err := io.ReadFull(bc.br, bc.hdr[:]); err != nil {
		return 0, nil, err
	}
	h, err := nw.DecodeHeader(bc.hdr[:], nw.Limits{MaxFrameSize: maxFrame})
	if err != nil {
		return 0, nil, err
	}
	n := int(h.BodyLen)
	if cap(bc.respBuf) < n {
		bc.respBuf = make([]byte, n)
	}
	bc.respBuf = bc.respBuf[:n]
	if _, err := io.ReadFull(bc.br, bc.respBuf); err != nil {
		return 0, nil, err
	}
	return h.Type, bc.respBuf, nil
}

func (bc *benchClient) mustCall(payload []byte) []byte {
	typ, body, err := bc.callRaw(nw.FrameRequest, payload)
	if err != nil || typ != nw.FrameResponse {
		bc.b.Fatalf("RPC %q failed: typ=%d body=%q err=%v", payload[0], typ, body, err)
	}
	return body
}

func openBenchDB(b *testing.B) *td.DB {
	b.Helper()
	db, err := td.Open(defaultOwnerOptions(b.TempDir()))
	if err != nil {
		b.Fatalf("td.Open: %v", err)
	}
	b.Cleanup(func() { _ = db.Close() })
	return db
}

func seedBenchRows(b *testing.B, bc *benchClient, count, payloadSize int) {
	b.Helper()
	payload := bytes.Repeat([]byte{'a'}, payloadSize)
	batchSize := 128
	if payloadSize >= 4096 {
		batchSize = 32
	}
	for start := 0; start < count; start += batchSize {
		end := min(count, start+batchSize)
		bc.mustCall([]byte("Bbench"))
		req := []byte{'M'}
		req = le.AppendUint32(req, uint32(end-start))
		for id := start; id < end; id++ {
			req = append(req, 1)
			req = le.AppendUint64(req, uint64(id))
			req = le.AppendUint64(req, uint64(id%128))
			req = le.AppendUint32(req, uint32(payloadSize))
			req = append(req, payload...)
		}
		bc.mustCall(req)
		bc.mustCall([]byte{'C'})
	}
}

func BenchmarkOwner_EchoNoop(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()
	bc := dialBenchClient(b, sock)
	defer bc.close()

	var req [9]byte
	req[0] = 'H'
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		le.PutUint64(req[1:9], uint64(i))
		body := bc.mustCall(req[:])
		if len(body) != 148 {
			b.Fatalf("bad echo len %d", len(body))
		}
	}
	b.StopTimer()
}

func BenchmarkOwner_Point128(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()
	bc := dialBenchClient(b, sock)
	defer bc.close()

	const rows = 8192
	seedBenchRows(b, bc, rows, 128)

	var req [9]byte
	req[0] = 'G'
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		le.PutUint64(req[1:9], uint64((i*7919)%rows))
		body := bc.mustCall(req[:])
		if len(body) != 148 {
			b.Fatalf("bad point128 len %d", len(body))
		}
	}
	b.StopTimer()
}

func BenchmarkOwner_Point4K(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()
	bc := dialBenchClient(b, sock)
	defer bc.close()

	const rows = 2048
	seedBenchRows(b, bc, rows, 4096)

	var req [9]byte
	req[0] = 'G'
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		le.PutUint64(req[1:9], uint64((i*7919)%rows))
		body := bc.mustCall(req[:])
		if len(body) != 20+4096 {
			b.Fatalf("bad point4k len %d", len(body))
		}
	}
	b.StopTimer()
}

func BenchmarkOwner_Range128(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()
	bc := dialBenchClient(b, sock)
	defer bc.close()

	const rows = 8192
	seedBenchRows(b, bc, rows, 128)

	beginReq := []byte("Bbench")
	abortReq := []byte{'A'}
	var rReqV1 [18]byte
	rReqV1[0] = 'R'
	rReqV1[1] = primary
	var rReqV2 [19]byte
	rReqV2[0] = 'r'
	rReqV2[1] = primary

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lo := uint64((i * 131) % (rows - 128))
		hi := lo + 127
		if bc.fastV2 {
			le.PutUint64(rReqV2[2:10], lo)
			le.PutUint64(rReqV2[10:18], hi)
			rReqV2[18] = 0
			body := bc.mustCall(rReqV2[:])
			if (le.Uint32(body[8:12]) & 0x7fffffff) != 128 {
				b.Fatalf("unexpected row count")
			}
		} else {
			bc.mustCall(beginReq)
			le.PutUint64(rReqV1[2:10], lo)
			le.PutUint64(rReqV1[10:18], hi)
			body := bc.mustCall(rReqV1[:])
			if (le.Uint32(body[8:12]) & 0x7fffffff) != 128 {
				b.Fatalf("unexpected row count")
			}
			bc.mustCall(abortReq)
		}
	}
	b.StopTimer()
}

func BenchmarkOwner_Secondary(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()
	bc := dialBenchClient(b, sock)
	defer bc.close()

	const rows = 8192
	seedBenchRows(b, bc, rows, 128)

	beginReq := []byte("Bbench")
	abortReq := []byte{'A'}
	var dReqV1 [25]byte
	dReqV1[0] = 'D'
	var dReqV2 [26]byte
	dReqV2[0] = 'd'

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lo := uint64((i * 131) % (rows - 256))
		bucket := lo % 128
		hi := lo + 255
		if bc.fastV2 {
			le.PutUint64(dReqV2[1:9], bucket)
			le.PutUint64(dReqV2[9:17], lo)
			le.PutUint64(dReqV2[17:25], hi)
			dReqV2[25] = 0
			body := bc.mustCall(dReqV2[:])
			if (le.Uint32(body[8:12]) & 0x7fffffff) != 2 {
				b.Fatalf("unexpected secondary row count")
			}
		} else {
			bc.mustCall(beginReq)
			le.PutUint64(dReqV1[1:9], bucket)
			le.PutUint64(dReqV1[9:17], lo)
			le.PutUint64(dReqV1[17:25], hi)
			body := bc.mustCall(dReqV1[:])
			if (le.Uint32(body[8:12]) & 0x7fffffff) != 2 {
				b.Fatalf("unexpected secondary row count")
			}
			bc.mustCall(abortReq)
		}
	}
	b.StopTimer()
}

func BenchmarkOwner_SecondaryKeyOnly(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()
	bc := dialBenchClient(b, sock)
	defer bc.close()

	const rows = 8192
	seedBenchRows(b, bc, rows, 128)

	beginReq := []byte("Bbench")
	abortReq := []byte{'A'}
	var dReqV1 [25]byte
	dReqV1[0] = 'D'
	var dReqV2 [26]byte
	dReqV2[0] = 'd'

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lo := uint64((i * 131) % (rows - 256))
		bucket := lo % 128
		hi := lo + 255
		if bc.fastV2 {
			le.PutUint64(dReqV2[1:9], bucket)
			le.PutUint64(dReqV2[9:17], lo)
			le.PutUint64(dReqV2[17:25], hi)
			dReqV2[25] = 0x02 // omit_payload
			body := bc.mustCall(dReqV2[:])
			if (le.Uint32(body[8:12]) & 0x7fffffff) != 2 {
				b.Fatalf("unexpected secondary key-only row count")
			}
		} else {
			bc.mustCall(beginReq)
			le.PutUint64(dReqV1[1:9], bucket)
			le.PutUint64(dReqV1[9:17], lo)
			le.PutUint64(dReqV1[17:25], hi)
			body := bc.mustCall(dReqV1[:])
			if (le.Uint32(body[8:12]) & 0x7fffffff) != 2 {
				b.Fatalf("unexpected secondary row count")
			}
			bc.mustCall(abortReq)
		}
	}
	b.StopTimer()
}

func BenchmarkOwner_BatchInsert128(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()
	bc := dialBenchClient(b, sock)
	defer bc.close()

	payload := bytes.Repeat([]byte{'b'}, 128)
	beginReq := []byte("Bbench")
	commitReq := []byte{'C'}
	req := make([]byte, 5+128*(21+128))
	var nextID int64

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if bc.fastV2 {
			req[0] = 'm'
		} else {
			bc.mustCall(beginReq)
			req[0] = 'M'
		}
		le.PutUint32(req[1:5], 128)
		off := 5
		for j := 0; j < 128; j++ {
			id := nextID
			nextID++
			req[off] = 1
			le.PutUint64(req[off+1:off+9], uint64(id))
			le.PutUint64(req[off+9:off+17], uint64(id%128))
			le.PutUint32(req[off+17:off+21], 128)
			copy(req[off+21:off+21+128], payload)
			off += 21 + 128
		}
		bc.mustCall(req[:off])
		bc.mustCall(commitReq)
	}
	b.StopTimer()
}

func BenchmarkOwner_Update128(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()
	bc := dialBenchClient(b, sock)
	defer bc.close()

	const rows = 4096
	seedBenchRows(b, bc, rows, 128)

	payload := bytes.Repeat([]byte{'u'}, 128)
	beginReq := []byte("Bbench")
	commitReq := []byte{'C'}
	var pReq [9]byte
	var mReq [5 + 21 + 128]byte
	mReq[0] = 'M'
	le.PutUint32(mReq[1:5], 1)
	mReq[5] = 2
	le.PutUint32(mReq[22:26], 128)
	copy(mReq[26:], payload)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := uint64((i * 7919) % rows)
		if bc.fastV2 {
			pReq[0] = 'p'
		} else {
			bc.mustCall(beginReq)
			pReq[0] = 'P'
		}
		le.PutUint64(pReq[1:9], id)
		bc.mustCall(pReq[:])
		le.PutUint64(mReq[6:14], id)
		le.PutUint64(mReq[14:22], id%128)
		bc.mustCall(mReq[:])
		bc.mustCall(commitReq)
	}
	b.StopTimer()
}

func BenchmarkOwner_MixedReadWrite(b *testing.B) {
	db := openBenchDB(b)
	sock, stop := startBenchOwner(b, db)
	defer stop()

	const rows = 4096
	seeder := dialBenchClient(b, sock)
	seedBenchRows(b, seeder, rows, 128)
	seeder.close()

	var stopWriters atomic.Bool
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		wc := dialBenchClient(b, sock)
		defer wc.close()
		payload := bytes.Repeat([]byte{'w'}, 128)
		beginReq := []byte("Bbench")
		commitReq := []byte{'C'}
		var mReq [5 + 21 + 128]byte
		mReq[0] = 'M'
		le.PutUint32(mReq[1:5], 1)
		mReq[5] = 2
		le.PutUint32(mReq[22:26], 128)
		copy(mReq[26:], payload)
		for k := 0; !stopWriters.Load(); k++ {
			id := uint64((k * 101) % rows)
			if wc.fastV2 {
				mReq[0] = 'm'
			} else {
				_, _, _ = wc.callRaw(nw.FrameRequest, beginReq)
				mReq[0] = 'M'
			}
			le.PutUint64(mReq[6:14], id)
			le.PutUint64(mReq[14:22], id%128)
			_, _, _ = wc.callRaw(nw.FrameRequest, mReq[:])
			_, _, _ = wc.callRaw(nw.FrameRequest, commitReq)
		}
	}()
	defer func() {
		stopWriters.Store(true)
		writerWG.Wait()
	}()

	rc := dialBenchClient(b, sock)
	defer rc.close()
	beginReq := []byte("Bbench")
	abortReq := []byte{'A'}
	var rReqV1 [18]byte
	rReqV1[0] = 'R'
	rReqV1[1] = primary
	var rReqV2 [19]byte
	rReqV2[0] = 'r'
	rReqV2[1] = primary

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lo := uint64((i * 97) % (rows - 128))
		hi := lo + 127
		if rc.fastV2 {
			le.PutUint64(rReqV2[2:10], lo)
			le.PutUint64(rReqV2[10:18], hi)
			rReqV2[18] = 0
			body := rc.mustCall(rReqV2[:])
			if (le.Uint32(body[8:12]) & 0x7fffffff) != 128 {
				b.Fatalf("unexpected mixed range row count")
			}
		} else {
			rc.mustCall(beginReq)
			le.PutUint64(rReqV1[2:10], lo)
			le.PutUint64(rReqV1[10:18], hi)
			body := rc.mustCall(rReqV1[:])
			if (le.Uint32(body[8:12]) & 0x7fffffff) != 128 {
				b.Fatalf("unexpected mixed range row count")
			}
			rc.mustCall(abortReq)
		}
	}
	b.StopTimer()
}

func BenchmarkConditionalInsert128(b *testing.B) {
	const readSetStat = "treedb.cache.conditional_txn.read_set.entries_total"
	payload := bytes.Repeat([]byte{'b'}, 128)
	for _, walOff := range []bool{true, false} {
		walName := "WALDurable"
		if walOff {
			walName = "NoWAL"
		}
		for _, mode := range []string{"HasAndSet", "SetIfAbsent"} {
			b.Run(walName+"/"+mode, func(b *testing.B) {
				opts := defaultOwnerOptions(b.TempDir())
				if walOff {
					opts.Durability = td.DurabilityWALOffRelaxed
				}
				db, err := td.Open(opts)
				if err != nil {
					b.Fatalf("td.Open: %v", err)
				}
				b.Cleanup(func() { _ = db.Close() })

				s := &conn{db: db, tmp: make([]byte, 0, 512)}
				var nextID int64
				useSetIfAbsent := mode == "SetIfAbsent"
				readSetBefore, _ := strconv.ParseInt(db.Stats()[readSetStat], 10, 64)

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := s.beginBenchTxn(); err != nil {
						b.Fatal(err)
					}
					for j := 0; j < 128; j++ {
						id := nextID
						nextID++
						bucket := id % 128
						if useSetIfAbsent {
							if err := s.mut(1, id, bucket, payload); err != nil {
								b.Fatal(err)
							}
						} else {
							pk := s.primaryKeySlice(id)
							exists, err := s.tx.Has(pk)
							if err != nil {
								b.Fatal(err)
							}
							if exists {
								b.Fatal(errDuplicateID)
							}
							encoded, err := encodeRow(s.tmp[:0], bucket, payload)
							if err != nil {
								b.Fatal(err)
							}
							s.tmp = encoded
							if err := s.tx.Set(pk, encoded); err != nil {
								b.Fatal(err)
							}
							if err := s.tx.Set(s.secondaryKeySlice(bucket, id), secondaryValue); err != nil {
								b.Fatal(err)
							}
							s.putReadMeta(id, bucket)
						}
					}
					if err := s.tx.Commit(); err != nil {
						b.Fatal(err)
					}
					s.tx = nil
					s.active = false
					s.readCacheLen = 0
				}
				b.StopTimer()
				readSetAfter, _ := strconv.ParseInt(db.Stats()[readSetStat], 10, 64)
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
				b.ReportMetric(float64(b.N*128)/b.Elapsed().Seconds(), "rows/s")
				b.ReportMetric(float64(readSetAfter-readSetBefore)/float64(b.N), "read_set/op")
			})
		}
	}
}

func BenchmarkAgg500k(b *testing.B) {
	const rows = 500000
	db := openBenchDB(b)
	// Seed 500k rows directly via ConditionalTxn batches so setup is fast.
	payload := bytes.Repeat([]byte{'a'}, 128)
	s := &conn{db: db, out: make([]byte, frameHeaderLen, 16384), tmp: make([]byte, 0, 512)}
	for start := 0; start < rows; start += 2000 {
		end := min(rows, start+2000)
		if err := s.beginBenchTxn(); err != nil {
			b.Fatalf("beginBenchTxn: %v", err)
		}
		for id := start; id < end; id++ {
			if err := s.mut(1, int64(id), int64(id%128), payload); err != nil {
				b.Fatalf("mut: %v", err)
			}
		}
		if err := s.finish(true); err != nil {
			b.Fatalf("commit: %v", err)
		}
	}
	// Checkpoint so B+tree leaves reflect realistic durable state.
	if err := db.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}

	groupedReq := make([]byte, 0, 21+2*5)
	groupedReq = append(groupedReq, 'q', secondary, 1, 0)
	groupedReq = le.AppendUint64(groupedReq, ^uint64(0)>>1+1) // math.MinInt64
	groupedReq = le.AppendUint64(groupedReq, ^uint64(0)>>1)   // math.MaxInt64
	groupedReq = append(groupedReq, 5,
		aggOpGroupKey, aggColBucket,
		aggOpCount, aggColNone,
		aggOpSum, aggColID,
		aggOpMin, aggColID,
		aggOpMax, aggColID,
	)

	ungroupedReq := make([]byte, 0, 21+2*5)
	ungroupedReq = append(ungroupedReq, 'q', secondary, 0, 0)
	ungroupedReq = le.AppendUint64(ungroupedReq, ^uint64(0)>>1+1)
	ungroupedReq = le.AppendUint64(ungroupedReq, ^uint64(0)>>1)
	ungroupedReq = append(ungroupedReq, 5,
		aggOpCount, aggColNone,
		aggOpSum, aggColID,
		aggOpSum, aggColBucket,
		aggOpMin, aggColID,
		aggOpMax, aggColBucket,
	)

	b.Run("GroupedSecondary_1c", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, err := s.dispatch(groupedReq, s.out[:frameHeaderLen])
			if err != nil {
				b.Fatal(err)
			}
			body := resp[frameHeaderLen:]
			if le.Uint64(body[0:8]) != 0 || le.Uint64(body[8:16]) != rows || le.Uint32(body[16:20]) != 128 {
				b.Fatalf("unexpected cid=%d rows=%d groups=%d", le.Uint64(body[0:8]), le.Uint64(body[8:16]), le.Uint32(body[16:20]))
			}
			s.out = resp[:frameHeaderLen]
		}
		b.StopTimer()
		b.ReportMetric(float64(b.N*rows)/b.Elapsed().Seconds(), "rows/s")
		b.ReportMetric(b.Elapsed().Seconds()*1000/float64(b.N), "ms/op")
	})

	b.Run("UngroupedSecondary_1c", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, err := s.dispatch(ungroupedReq, s.out[:frameHeaderLen])
			if err != nil {
				b.Fatal(err)
			}
			body := resp[frameHeaderLen:]
			if le.Uint64(body[0:8]) != 0 || le.Uint64(body[8:16]) != rows || le.Uint32(body[16:20]) != 1 {
				b.Fatalf("unexpected cid=%d rows=%d groups=%d", le.Uint64(body[0:8]), le.Uint64(body[8:16]), le.Uint32(body[16:20]))
			}
			s.out = resp[:frameHeaderLen]
		}
		b.StopTimer()
		b.ReportMetric(float64(b.N*rows)/b.Elapsed().Seconds(), "rows/s")
		b.ReportMetric(b.Elapsed().Seconds()*1000/float64(b.N), "ms/op")
	})

	b.Run("GroupedSecondary_4c", func(b *testing.B) {
		b.ReportAllocs()
		b.SetParallelism(4)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			ls := &conn{db: db, out: make([]byte, frameHeaderLen, 16384), tmp: make([]byte, 0, 512)}
			for pb.Next() {
				resp, err := ls.dispatch(groupedReq, ls.out[:frameHeaderLen])
				if err != nil {
					b.Fatal(err)
				}
				body := resp[frameHeaderLen:]
				if le.Uint64(body[0:8]) != 0 || le.Uint64(body[8:16]) != rows || le.Uint32(body[16:20]) != 128 {
					b.Fatalf("unexpected cid=%d rows=%d groups=%d", le.Uint64(body[0:8]), le.Uint64(body[8:16]), le.Uint32(body[16:20]))
				}
				ls.out = resp[:frameHeaderLen]
			}
		})
		b.StopTimer()
		b.ReportMetric(float64(b.N*rows)/b.Elapsed().Seconds(), "rows/s")
	})
}
