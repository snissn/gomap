package mongogateway

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func buildBenchOPMsgBody(tb testing.TB, doc bson.D) (wire.Header, []byte) {
	tb.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		tb.Fatalf("bson.Marshal: %v", err)
	}
	body, err := wire.AppendMsgBody(nil, 0, wire.Document(raw))
	if err != nil {
		tb.Fatalf("AppendMsgBody: %v", err)
	}
	h := wire.Header{
		MessageLength: int32(wire.HeaderLen + len(body)),
		RequestID:     1,
		ResponseTo:    0,
		OpCode:        wire.OpMsg,
	}
	return h, body
}

func BenchmarkServerPingOPMsg(b *testing.B) {
	h, body := buildBenchOPMsgBody(b, bson.D{{Key: "ping", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	ctx := context.Background()

	runBench := func(b *testing.B, parallel bool, withOpenCursor bool) {
		srv := NewServer()
		defer srv.Close()
		if withOpenCursor {
			srv.cursorMu.Lock()
			srv.addCursorLocked(1, &serverCursor{
				ns:       "bench.items",
				owner:    1,
				lastUsed: time.Now(),
			})
			srv.cursorMu.Unlock()
		}
		// Warm up diagnostics snapshot and cursor reap timestamp.
		var warmRespID int32
		dst := make([]byte, 0, 256)
		var err error
		dst, _, err = srv.handleMessageIntoWithID(ctx, dst[:0], h, body, 1, &warmRespID)
		if err != nil {
			b.Fatalf("warm ping: %v", err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		if !parallel {
			var nextRespID int32
			for i := 0; i < b.N; i++ {
				dst, _, err = srv.handleMessageIntoWithID(ctx, dst[:0], h, body, 1, &nextRespID)
				if err != nil {
					b.Fatalf("ping: %v", err)
				}
			}
			return
		}
		var ownerSeq atomic.Int64
		b.SetParallelism(32)
		b.RunParallel(func(pb *testing.PB) {
			owner := ownerSeq.Add(1)
			var nextRespID int32
			localDst := make([]byte, 0, 256)
			for pb.Next() {
				var err error
				localDst, _, err = srv.handleMessageIntoWithID(ctx, localDst[:0], h, body, owner, &nextRespID)
				if err != nil {
					b.Errorf("ping: %v", err)
					return
				}
			}
		})
	}

	b.Run("c=1", func(b *testing.B) {
		runBench(b, false, false)
	})
	b.Run("c=32", func(b *testing.B) {
		runBench(b, true, false)
	})
	b.Run("c=32_with_open_cursor", func(b *testing.B) {
		runBench(b, true, true)
	})
}

func BenchmarkServerFindByIDOPMsg(b *testing.B) {
	db, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("backenddb.Open: %v", err)
	}
	defer db.Close()

	srv := NewServer()
	srv.Collections = collections.NewCollectionManager(db)
	srv.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}
	defer srv.Close()

	const docCount = 64
	payload := strings.Repeat("x", 512)
	docs := make(bson.A, docCount)
	headers := make([]wire.Header, docCount)
	bodies := make([][]byte, docCount)
	for i := 0; i < docCount; i++ {
		id := fmt.Sprintf("doc-%04d", i)
		docs[i] = bson.D{
			{Key: "_id", Value: id},
			{Key: "seq", Value: int32(i)},
			{Key: "payload", Value: payload},
		}
		headers[i], bodies[i] = buildBenchOPMsgBody(b, bson.D{
			{Key: "find", Value: "items"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
			{Key: "$db", Value: "bench"},
		})
	}
	insertRaw, err := bson.Marshal(bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "bench"},
	})
	if err != nil {
		b.Fatalf("bson.Marshal insert: %v", err)
	}
	if _, err := srv.commandResponse(context.Background(), "insert", wire.Document(insertRaw), nil, 1); err != nil {
		b.Fatalf("insert: %v", err)
	}

	ctx := context.Background()
	var warmRespID int32
	dst := make([]byte, 0, 4096)
	dst, _, err = srv.handleMessageIntoWithID(ctx, dst[:0], headers[0], bodies[0], 1, &warmRespID)
	if err != nil {
		b.Fatalf("warm find: %v", err)
	}

	b.Run("c=1", func(b *testing.B) {
		var nextRespID int32
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx := i % docCount
			dst, _, err = srv.handleMessageIntoWithID(ctx, dst[:0], headers[idx], bodies[idx], 1, &nextRespID)
			if err != nil {
				b.Fatalf("find: %v", err)
			}
		}
	})
	b.Run("c=32", func(b *testing.B) {
		var ownerSeq atomic.Int64
		b.SetParallelism(32)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			owner := ownerSeq.Add(1)
			var nextRespID int32
			localDst := make([]byte, 0, 4096)
			i := int(owner)
			for pb.Next() {
				idx := i % docCount
				i++
				var err error
				localDst, _, err = srv.handleMessageIntoWithID(ctx, localDst[:0], headers[idx], bodies[idx], owner, &nextRespID)
				if err != nil {
					b.Errorf("find: %v", err)
					return
				}
			}
		})
	})
}

func TestPingFastPathParityAndZeroAllocs(t *testing.T) {
	srv := NewServer()
	defer srv.Close()

	h, body := buildBenchOPMsgBody(t, bson.D{{Key: "ping", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	ctx := context.Background()
	dst := make([]byte, 0, 256)
	var nextRespID int32

	// Warm up diagnostics snapshot.
	resp, _, err := srv.handleMessageIntoWithID(ctx, dst[:0], h, body, 1, &nextRespID)
	if err != nil {
		t.Fatalf("warm ping: %v", err)
	}
	header, err := wire.ParseHeader(resp)
	if err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}
	if header.OpCode != wire.OpMsg || int(header.MessageLength) != len(resp) {
		t.Fatalf("unexpected header: %+v len=%d", header, len(resp))
	}
	msg, err := wire.ParseMsg(resp[wire.HeaderLen:])
	if err != nil {
		t.Fatalf("ParseMsg: %v", err)
	}
	okVal, valid := bson.Raw(msg.Body).Lookup("ok").DoubleOK()
	if !valid || okVal != 1.0 {
		t.Fatalf("unexpected ping response body: %v", msg.Body)
	}

	// Verify MoreToCome suppresses response.
	mtcBody, err := wire.AppendMsgBody(nil, wire.MsgFlagMoreToCome, wire.Document(body[5:]))
	if err != nil {
		t.Fatalf("AppendMsgBody MoreToCome: %v", err)
	}
	mtcResp, _, err := srv.handleMessageIntoWithID(ctx, dst[:0], h, mtcBody, 1, &nextRespID)
	if err != nil {
		t.Fatalf("MoreToCome ping: %v", err)
	}
	if mtcResp != nil {
		t.Fatalf("expected nil response for MoreToCome ping, got %d bytes", len(mtcResp))
	}

	// Verify steady-state OP_MSG ping is 0 allocs/op.
	allocs := testing.AllocsPerRun(100, func() {
		var err error
		dst, _, err = srv.handleMessageIntoWithID(ctx, dst[:0], h, body, 1, &nextRespID)
		if err != nil {
			t.Fatalf("ping: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("steady-state OP_MSG ping allocs = %.1f, want 0", allocs)
	}
}
