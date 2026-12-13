package nativewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type countingWriter struct {
	buf    bytes.Buffer
	writes int
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes++
	return w.buf.Write(p)
}

type shortStepWriter struct {
	buf     bytes.Buffer
	maxStep int
	writes  int
}

func (w *shortStepWriter) Write(p []byte) (int, error) {
	w.writes++
	if len(p) == 0 {
		return 0, nil
	}
	n := len(p)
	if w.maxStep > 0 && n > w.maxStep {
		n = w.maxStep
	}
	return w.buf.Write(p[:n])
}

type zeroProgressWriter struct{}

func (zeroProgressWriter) Write(p []byte) (int, error) {
	return 0, nil
}

type deadlineErrConn struct {
	net.Conn
	deadlineErr error
	writeErr    error
	writes      int
}

func (c *deadlineErrConn) SetWriteDeadline(t time.Time) error {
	if c.deadlineErr != nil {
		return c.deadlineErr
	}
	return nil
}

func (c *deadlineErrConn) Write(p []byte) (int, error) {
	c.writes++
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return len(p), nil
}

func TestWriteSimpleFrameBufferedFramingParityAndBufferCap(t *testing.T) {
	t.Parallel()

	srv := NewServer(ServerOptions{})
	t.Cleanup(func() { _ = srv.Close() })

	state := &connState{}
	sizes := []int{0, 1, 28, 256, 4096, maxBufferedWriteFrameBody, maxBufferedWriteFrameBody + 1, 128 << 10}

	for i, sz := range sizes {
		payload := bytes.Repeat([]byte{byte('a' + (i % 26))}, sz)
		dst := append(state.responseScratch(), payload...)

		var out countingWriter
		hdr := iwire.Header{
			Type:      iwire.FrameResponse,
			StreamID:  uint64(i + 1),
			RequestID: uint64(100 + i),
		}
		if err := srv.writeSimpleFrameBuffered(&out, state, hdr, dst); err != nil {
			t.Fatalf("size=%d writeSimpleFrameBuffered: %v", sz, err)
		}

		// Single-write coalescing for all buffered-range responses.
		if sz <= maxBufferedWriteFrameBody && out.writes != 1 {
			t.Fatalf("size=%d writes=%d want 1 (coalesced header+body)", sz, out.writes)
		}

		gotHdr, gotBody, err := readFrame(&out.buf, srv.limits)
		if err != nil {
			t.Fatalf("size=%d readFrame: %v", sz, err)
		}
		if gotHdr.Type != hdr.Type || gotHdr.StreamID != hdr.StreamID || gotHdr.RequestID != hdr.RequestID {
			t.Fatalf("size=%d header mismatch: got=%+v want=%+v", sz, gotHdr, hdr)
		}
		if !bytes.Equal(gotBody, payload) {
			t.Fatalf("size=%d body mismatch: gotLen=%d wantLen=%d", sz, len(gotBody), len(payload))
		}
		if out.buf.Len() != 0 {
			t.Fatalf("size=%d trailing unread bytes: %d", sz, out.buf.Len())
		}

		// Bounded buffer growth: never retain giant buffers permanently.
		maxRetain := maxRetainedGetManyPayloadBytes + int(iwire.FrameHeaderLenV1)
		if cap(state.responseBody) > maxRetain {
			t.Fatalf("size=%d cap(state.responseBody)=%d exceeds cap %d", sz, cap(state.responseBody), maxRetain)
		}
		if cap(state.writeBody) > maxRetain {
			t.Fatalf("size=%d cap(state.writeBody)=%d exceeds cap %d", sz, cap(state.writeBody), maxRetain)
		}
	}
}

func TestWriteSimpleFrameBufferedShortWriteAndDeadline(t *testing.T) {
	t.Parallel()

	srv := NewServer(ServerOptions{})
	t.Cleanup(func() { _ = srv.Close() })
	state := &connState{}

	// Short writes must assemble the exact wire frame.
	payload := bytes.Repeat([]byte("xyz"), 500)
	dst := append(state.responseScratch(), payload...)
	shortW := &shortStepWriter{maxStep: 7}
	hdr := iwire.Header{Type: iwire.FrameResponse, StreamID: 3, RequestID: 77}
	if err := srv.writeSimpleFrameBuffered(shortW, state, hdr, dst); err != nil {
		t.Fatalf("short write failed: %v", err)
	}
	if shortW.writes < 2 {
		t.Fatalf("expected multiple short writes, got %d", shortW.writes)
	}
	gotHdr, gotBody, err := readFrame(&shortW.buf, srv.limits)
	if err != nil {
		t.Fatalf("readFrame after short writes: %v", err)
	}
	if gotHdr.RequestID != hdr.RequestID || !bytes.Equal(gotBody, payload) {
		t.Fatalf("short write frame mismatch: hdr=%+v len=%d", gotHdr, len(gotBody))
	}

	// Zero-progress writer must return io.ErrShortWrite.
	if err := srv.writeSimpleFrameBuffered(zeroProgressWriter{}, state, hdr, []byte("hello")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("zero progress err=%v want io.ErrShortWrite", err)
	}

	// Expired deadline / write deadline error must propagate.
	timeoutSrv := NewServer(ServerOptions{ConnectionIdleTimeout: 50 * time.Millisecond})
	t.Cleanup(func() { _ = timeoutSrv.Close() })

	wantDeadlineErr := errors.New("synthetic set deadline failure")
	dc := &deadlineErrConn{deadlineErr: wantDeadlineErr}
	if err := timeoutSrv.writeSimpleFrameBuffered(dc, state, hdr, []byte("hello")); !errors.Is(err, wantDeadlineErr) {
		t.Fatalf("deadline err=%v want %v", err, wantDeadlineErr)
	}
	if dc.writes != 0 {
		t.Fatalf("expected 0 writes when SetWriteDeadline fails, got %d", dc.writes)
	}

	dc2 := &deadlineErrConn{writeErr: context.DeadlineExceeded}
	if err := timeoutSrv.writeSimpleFrameBuffered(dc2, state, hdr, []byte("hello")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("write deadline err=%v want %v", err, context.DeadlineExceeded)
	}
}

func TestWriteSimpleFrameErrorAndHelloCoalesced(t *testing.T) {
	t.Parallel()

	srv := NewServer(ServerOptions{})
	t.Cleanup(func() { _ = srv.Close() })

	var errOut countingWriter
	hdr := iwire.Header{Type: iwire.FrameRequest, StreamID: 1, RequestID: 9}
	if err := srv.writeError(&errOut, hdr, protocolError(iwire.ErrInvalidCommand, "bad cmd")); err != nil {
		t.Fatalf("writeError: %v", err)
	}
	if errOut.writes != 1 {
		t.Fatalf("writeError writes=%d want 1", errOut.writes)
	}
	gotHdr, _, err := readFrame(&errOut.buf, srv.limits)
	if err != nil {
		t.Fatalf("readFrame error: %v", err)
	}
	if gotHdr.Type != iwire.FrameError || gotHdr.RequestID != 9 {
		t.Fatalf("unexpected error header: %+v", gotHdr)
	}

	var helloOut countingWriter
	state := &connState{id: 42}
	if err := srv.writeHelloOK(&helloOut, iwire.Header{Type: iwire.FrameHello, StreamID: 1, RequestID: 1}, state); err != nil {
		t.Fatalf("writeHelloOK: %v", err)
	}
	if helloOut.writes != 1 {
		t.Fatalf("writeHelloOK writes=%d want 1", helloOut.writes)
	}
	gotHello, _, err := readFrame(&helloOut.buf, srv.limits)
	if err != nil {
		t.Fatalf("readFrame hello_ok: %v", err)
	}
	if gotHello.Type != iwire.FrameHelloOK {
		t.Fatalf("unexpected hello header: %+v", gotHello)
	}
}

func openW4MutateTCPServer(tb testing.TB, profile treedb.Profile, defaultAck iwire.AckPolicy, docCount int) (*Server, *collections.Collection, [][]byte, string, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(profile, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	const colName = "app.w4_mutate"
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: colName,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}); err != nil {
		_ = owner.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, docCount)
	docs := make([][]byte, docCount)
	for i := 0; i < docCount; i++ {
		id := fmt.Sprintf("doc-%06d", i)
		ids[i] = []byte(id)
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "counter", Value: int64(0)},
			{Key: "tag", Value: "init-000000"},
			{Key: "score", Value: int64(0)},
		})
		if err != nil {
			_ = owner.Close()
			tb.Fatalf("bson.Marshal: %v", err)
		}
		docs[i] = raw
	}
	if _, err := col.InsertBatchValidatedBSON(ids, docs); err != nil {
		_ = owner.Close()
		tb.Fatalf("InsertBatchValidatedBSON: %v", err)
	}

	srv := NewServer(ServerOptions{
		Backend:          backend,
		Collections:      mgr,
		DefaultAckPolicy: defaultAck,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = owner.Close()
		tb.Fatalf("net.Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(ctx, ln)
	}()

	cleanup := func() {
		cancel()
		_ = ln.Close()
		_ = srv.Close()
		<-serveDone
		_ = owner.Close()
	}
	return srv, col, ids, ln.Addr().String(), cleanup
}

func dialW4TCPClient(tb testing.TB, addr string) (*Client, CollectionHandle) {
	tb.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		tb.Fatalf("net.Dial: %v", err)
	}
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)
	}
	c := NewClient(conn)
	ctx := context.Background()
	if err := c.Hello(ctx); err != nil {
		_ = c.Close()
		tb.Fatalf("Hello: %v", err)
	}
	handle, err := c.OpenCollection(ctx, "app.w4_mutate")
	if err != nil {
		_ = c.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return c, handle
}

func TestMutateCombinerW4ConcurrencyAndAckModes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		profile treedb.Profile
		ack     iwire.AckPolicy
		workers []int
		ops     int
	}{
		{
			name:    "relaxed_visible",
			profile: treedb.ProfileCommandWALRelaxed,
			ack:     iwire.AckVisible,
			workers: []int{1, 2, 4, 16, 32},
			ops:     12,
		},
		{
			name:    "fast_visible",
			profile: treedb.ProfileNoWALFast,
			ack:     iwire.AckVisible,
			workers: []int{1, 2, 4, 16},
			ops:     12,
		},
		{
			name:    "relaxed_flushed",
			profile: treedb.ProfileCommandWALRelaxed,
			ack:     iwire.AckFlushed,
			workers: []int{1, 4},
			ops:     4,
		},
		{
			name:    "relaxed_synced",
			profile: treedb.ProfileCommandWALRelaxed,
			ack:     iwire.AckSynced,
			workers: []int{1, 4},
			ops:     3,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, wCount := range tc.workers {
				wCount := wCount
				t.Run(fmt.Sprintf("w%d", wCount), func(t *testing.T) {
					t.Parallel()
					const docsPerWorker = 2
					srv, col, ids, addr, cleanup := openW4MutateTCPServer(t, tc.profile, tc.ack, wCount*docsPerWorker)
					defer cleanup()

					clients := make([]*Client, wCount)
					handles := make([]CollectionHandle, wCount)
					for w := 0; w < wCount; w++ {
						clients[w], handles[w] = dialW4TCPClient(t, addr)
						defer clients[w].Close()
					}

					ctx := context.Background()
					done := make(chan error, 1)
					go func() {
						var wg sync.WaitGroup
						errCh := make(chan error, wCount)
						for w := 0; w < wCount; w++ {
							w := w
							wg.Add(1)
							go func() {
								defer wg.Done()
								base := w * docsPerWorker
								for op := 1; op <= tc.ops; op++ {
									docIdx := base + (op % docsPerWorker)
									res, err := clients[w].MutateDocument(ctx, CollectionHandleRef(handles[w]), ids[docIdx], collections.DocumentMutation{
										Ops: []collections.FieldMutation{
											{Op: collections.FieldOpSet, Path: "score", Value: collections.FieldInt64(int64(op))},
											{Op: collections.FieldOpSet, Path: "tag", Value: collections.FieldString(fmt.Sprintf("w%02d-op%03d", w, op))},
											{Op: collections.FieldOpInc, Path: "counter", Value: collections.FieldInt64(1)},
										},
									}, collections.MutateOptions{})
									if err != nil {
										errCh <- fmt.Errorf("w=%d op=%d: %w", w, op, err)
										return
									}
									if res.MatchedCount != 1 || res.ModifiedCount != 1 {
										errCh <- fmt.Errorf("w=%d op=%d unexpected res=%+v", w, op, res)
										return
									}
								}
							}()
						}
						wg.Wait()
						close(errCh)
						for err := range errCh {
							done <- err
							return
						}
						done <- nil
					}()

					select {
					case err := <-done:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(30 * time.Second):
						t.Fatalf("timeout/deadlock in %s/w%d", tc.name, wCount)
					}

					// Solo writer in non-durable visible mode must stay direct (zero combiner handoff).
					if wCount == 1 && tc.ack == iwire.AckVisible {
						snap := srv.counters.snapshot()
						if snap["mutate_combiner.batches_total"] != 0 || snap["mutate_combiner.single_requests_total"] != 0 {
							t.Fatalf("w=1 nonDurableVisible unexpectedly entered combiner: batches=%d single=%d",
								snap["mutate_combiner.batches_total"], snap["mutate_combiner.single_requests_total"])
						}
					}

					var totalCounter int64
					for i := 0; i < wCount*docsPerWorker; i++ {
						raw, err := col.Get(ids[i])
						if err != nil {
							t.Fatalf("col.Get(%d): %v", i, err)
						}
						var doc struct {
							Counter int64 `bson:"counter"`
						}
						if err := bson.Unmarshal(raw, &doc); err != nil {
							t.Fatalf("bson.Unmarshal(%d): %v", i, err)
						}
						totalCounter += doc.Counter
					}
					wantTotal := int64(wCount * tc.ops)
					if totalCounter != wantTotal {
						t.Fatalf("total counter=%d want %d", totalCounter, wantTotal)
					}
				})
			}
		})
	}
}

func BenchmarkNativewireMutateDocumentTCPConcurrency(b *testing.B) {
	for _, workers := range []int{1, 2, 4, 8, 16, 32} {
		workers := workers
		b.Run(fmt.Sprintf("w%d", workers), func(b *testing.B) {
			const docsPerWorker = 16
			_, _, ids, addr, cleanup := openW4MutateTCPServer(b, treedb.ProfileCommandWALRelaxed, iwire.AckVisible, workers*docsPerWorker)
			defer cleanup()

			clients := make([]*Client, workers)
			handles := make([]CollectionHandle, workers)
			for w := 0; w < workers; w++ {
				clients[w], handles[w] = dialW4TCPClient(b, addr)
				defer clients[w].Close()
			}

			var remaining atomic.Int64
			remaining.Store(int64(b.N))
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				w := w
				wg.Add(1)
				go func() {
					defer wg.Done()
					c := clients[w]
					h := CollectionHandleRef(handles[w])
					base := w * docsPerWorker
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpSet, Path: "score", Value: collections.FieldInt64(0)},
							{Op: collections.FieldOpSet, Path: "tag", Value: collections.FieldString("bench-000001")},
						},
					}
					var local int64
					for {
						if remaining.Add(-1) < 0 {
							return
						}
						local++
						idx := base + int(local%docsPerWorker)
						mut.Ops[0].Value = collections.FieldInt64(local)
						res, err := c.MutateDocument(ctx, h, ids[idx], mut, collections.MutateOptions{})
						if err != nil {
							errCh <- err
							return
						}
						if res.MatchedCount != 1 {
							errCh <- fmt.Errorf("matched=%d want 1", res.MatchedCount)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()
			close(errCh)
			for err := range errCh {
				b.Fatal(err)
			}
			if sec := b.Elapsed().Seconds(); sec > 0 {
				b.ReportMetric(float64(b.N)/sec, "ops/s")
			}
		})
	}
}

func BenchmarkNativewireServerReplyWrite(b *testing.B) {
	srv := NewServer(ServerOptions{})
	defer srv.Close()

	for _, sz := range []int{32, 4096, 65536} {
		sz := sz
		b.Run(fmt.Sprintf("bytes_%d", sz), func(b *testing.B) {
			payload := bytes.Repeat([]byte("a"), sz)
			state := &connState{}
			hdr := iwire.Header{Type: iwire.FrameResponse, StreamID: 1, RequestID: 1}
			var sink countingWriter

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink.buf.Reset()
				dst := append(state.responseScratch(), payload...)
				if err := srv.writeSimpleFrameBuffered(&sink, state, hdr, dst); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if b.N > 0 {
				b.ReportMetric(float64(sink.writes)/float64(b.N), "writes/op")
			}
		})
	}
}
