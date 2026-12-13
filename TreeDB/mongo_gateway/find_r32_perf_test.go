package mongogateway

import (
	"context"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openStandaloneBenchServer(tb testing.TB, docCount int) (*Server, []string) {
	tb.Helper()
	treeOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	treeOpts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	treeOpts.FreshSystemPagerLeaves = true
	treeOpts.FreshRelaxedStandaloneWALStream = true
	owner, err := treedb.Open(treeOpts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	manager := collections.NewCollectionManager(backend)
	if _, _, err := manager.ListCollectionsBounded(1); err != nil {
		_ = manager.Close()
		_ = owner.Close()
		tb.Fatalf("ListCollectionsBounded: %v", err)
	}
	srv := NewServer()
	srv.ConfigureNativeSemanticBackend(manager, backend)
	srv.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}
	tb.Cleanup(func() {
		_ = srv.Close()
		_ = manager.Close()
		_ = owner.Close()
	})

	payload := strings.Repeat("p", 384)
	ids := make([]string, docCount)
	const batchSize = 2500
	ctx := context.Background()
	for start := 0; start < docCount; start += batchSize {
		end := start + batchSize
		if end > docCount {
			end = docCount
		}
		docs := make(bson.A, 0, end-start)
		for i := start; i < end; i++ {
			id := fmt.Sprintf("user-%012d", i)
			ids[i] = id
			docs = append(docs, bson.D{
				{Key: "_id", Value: id},
				{Key: "name", Value: fmt.Sprintf("User %d", i)},
				{Key: "age", Value: int32(18 + (i % 65))},
				{Key: "payload", Value: payload},
			})
		}
		raw, err := bson.Marshal(bson.D{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "bench"},
		})
		if err != nil {
			tb.Fatalf("bson.Marshal insert: %v", err)
		}
		resp, err := srv.commandResponse(ctx, "insert", wire.Document(raw), nil, 1)
		if err != nil {
			tb.Fatalf("insert batch [%d:%d]: %v", start, end, err)
		}
		if !commandResponseOK(resp) {
			tb.Fatalf("insert batch [%d:%d] failed: %v", start, end, bson.Raw(resp))
		}
	}
	if err := owner.Checkpoint(); err != nil {
		tb.Fatalf("Checkpoint: %v", err)
	}
	return srv, ids
}

func BenchmarkConcurrentIDFindOneR32(b *testing.B) {
	const docCount = 100_000
	const queryPoolSize = 4096
	srv, ids := openStandaloneBenchServer(b, docCount)

	headers := make([]wire.Header, queryPoolSize)
	bodies := make([][]byte, queryPoolSize)
	projHeaders := make([]wire.Header, queryPoolSize)
	projBodies := make([][]byte, queryPoolSize)
	missHeaders := make([]wire.Header, 64)
	missBodies := make([][]byte, 64)

	for i := 0; i < queryPoolSize; i++ {
		id := ids[(i*2654435761)%docCount]
		headers[i], bodies[i] = buildBenchOPMsgBody(b, bson.D{
			{Key: "find", Value: "items"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
			{Key: "limit", Value: int64(1)},
			{Key: "singleBatch", Value: true},
			{Key: "$db", Value: "bench"},
		})
		projHeaders[i], projBodies[i] = buildBenchOPMsgBody(b, bson.D{
			{Key: "find", Value: "items"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
			{Key: "projection", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "name", Value: int32(1)}, {Key: "age", Value: int32(1)}}},
			{Key: "limit", Value: int64(1)},
			{Key: "singleBatch", Value: true},
			{Key: "$db", Value: "bench"},
		})
	}
	for i := 0; i < len(missHeaders); i++ {
		missHeaders[i], missBodies[i] = buildBenchOPMsgBody(b, bson.D{
			{Key: "find", Value: "items"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: fmt.Sprintf("missing-%012d", i)}}},
			{Key: "limit", Value: int64(1)},
			{Key: "singleBatch", Value: true},
			{Key: "$db", Value: "bench"},
		})
	}

	ctx := context.Background()
	var warmRespID int32
	warmDst := make([]byte, 0, 4096)
	if _, _, err := srv.handleMessageIntoWithID(ctx, warmDst[:0], headers[0], bodies[0], 1, &warmRespID); err != nil {
		b.Fatalf("warm find: %v", err)
	}
	if _, _, err := srv.handleMessageIntoWithID(ctx, warmDst[:0], projHeaders[0], projBodies[0], 1, &warmRespID); err != nil {
		b.Fatalf("warm projected find: %v", err)
	}

	b.Run("r=1", func(b *testing.B) {
		var nextRespID int32
		dst := make([]byte, 0, 4096)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx := i & (queryPoolSize - 1)
			var err error
			dst, _, err = srv.handleMessageIntoWithID(ctx, dst[:0], headers[idx], bodies[idx], 1, &nextRespID)
			if err != nil {
				b.Fatalf("find: %v", err)
			}
		}
	})

	b.Run("r=32", func(b *testing.B) {
		var ownerSeq atomic.Int64
		b.SetParallelism(32)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			owner := ownerSeq.Add(1)
			var nextRespID int32
			localDst := make([]byte, 0, 4096)
			i := int(owner * 97)
			for pb.Next() {
				idx := i & (queryPoolSize - 1)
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

	b.Run("r=32_projected", func(b *testing.B) {
		var ownerSeq atomic.Int64
		b.SetParallelism(32)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			owner := ownerSeq.Add(1)
			var nextRespID int32
			localDst := make([]byte, 0, 4096)
			i := int(owner * 97)
			for pb.Next() {
				idx := i & (queryPoolSize - 1)
				i++
				var err error
				localDst, _, err = srv.handleMessageIntoWithID(ctx, localDst[:0], projHeaders[idx], projBodies[idx], owner, &nextRespID)
				if err != nil {
					b.Errorf("projected find: %v", err)
					return
				}
			}
		})
	})

	b.Run("r=32_miss", func(b *testing.B) {
		var ownerSeq atomic.Int64
		b.SetParallelism(32)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			owner := ownerSeq.Add(1)
			var nextRespID int32
			localDst := make([]byte, 0, 1024)
			i := int(owner)
			for pb.Next() {
				idx := i & (len(missHeaders) - 1)
				i++
				var err error
				localDst, _, err = srv.handleMessageIntoWithID(ctx, localDst[:0], missHeaders[idx], missBodies[idx], owner, &nextRespID)
				if err != nil {
					b.Errorf("miss find: %v", err)
					return
				}
			}
		})
	})
}

func decodeOPMsgFirstBatch(t *testing.T, resp []byte) (bson.Raw, []bson.Raw) {
	t.Helper()
	h, err := wire.ParseHeader(resp)
	if err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}
	if h.OpCode != wire.OpMsg || int(h.MessageLength) != len(resp) {
		t.Fatalf("unexpected header: %+v len=%d", h, len(resp))
	}
	msg, err := wire.ParseMsg(resp[wire.HeaderLen:])
	if err != nil {
		t.Fatalf("ParseMsg: %v", err)
	}
	body := bson.Raw(msg.Body)
	okVal, valid := body.Lookup("ok").DoubleOK()
	if !valid || okVal != 1.0 {
		t.Fatalf("expected ok=1, got %v", body)
	}
	arr, ok := body.Lookup("cursor", "firstBatch").ArrayOK()
	if !ok {
		t.Fatalf("missing cursor.firstBatch in %v", body)
	}
	vals, err := arr.Values()
	if err != nil {
		t.Fatalf("firstBatch.Values: %v", err)
	}
	docs := make([]bson.Raw, 0, len(vals))
	for _, v := range vals {
		d, ok := v.DocumentOK()
		if !ok {
			t.Fatalf("expected document in firstBatch, got %v", v.Type)
		}
		docs = append(docs, d)
	}
	return body, docs
}

func TestConcurrentIDFindOneR32ParityAndRace(t *testing.T) {
	const docCount = 200
	srv, ids := openStandaloneBenchServer(t, docCount)
	ctx := context.Background()

	// 1. Hit with limit:1 + singleBatch:true
	hHit, bHit := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[42]}}},
		{Key: "limit", Value: int64(1)},
		{Key: "singleBatch", Value: true},
		{Key: "$db", Value: "bench"},
	})
	var respID int32
	resp, _, err := srv.handleMessageIntoWithID(ctx, nil, hHit, bHit, 1, &respID)
	if err != nil {
		t.Fatalf("hit find: %v", err)
	}
	_, docs := decodeOPMsgFirstBatch(t, resp)
	if len(docs) != 1 || docs[0].Lookup("_id").StringValue() != ids[42] {
		t.Fatalf("unexpected hit docs: %v", docs)
	}

	// 2. Miss
	hMiss, bMiss := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "does-not-exist"}}},
		{Key: "limit", Value: int64(1)},
		{Key: "singleBatch", Value: true},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hMiss, bMiss, 1, &respID)
	if err != nil {
		t.Fatalf("miss find: %v", err)
	}
	_, docs = decodeOPMsgFirstBatch(t, resp)
	if len(docs) != 0 {
		t.Fatalf("expected 0 docs for miss, got %d", len(docs))
	}

	// 3. Missing collection
	hNoCol, bNoCol := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "no_such_collection"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[0]}}},
		{Key: "limit", Value: int64(1)},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hNoCol, bNoCol, 1, &respID)
	if err != nil {
		t.Fatalf("missing collection find: %v", err)
	}
	_, docs = decodeOPMsgFirstBatch(t, resp)
	if len(docs) != 0 {
		t.Fatalf("expected 0 docs for missing collection, got %d", len(docs))
	}

	// 4. Projection (include + _id: 0)
	hProj, bProj := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[7]}}},
		{Key: "projection", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "name", Value: int32(1)}}},
		{Key: "limit", Value: int64(1)},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hProj, bProj, 1, &respID)
	if err != nil {
		t.Fatalf("projected find: %v", err)
	}
	_, docs = decodeOPMsgFirstBatch(t, resp)
	if len(docs) != 1 {
		t.Fatalf("expected 1 projected doc, got %d", len(docs))
	}
	if _, err := docs[0].LookupErr("_id"); err == nil {
		t.Fatalf("expected _id excluded in projection, got %v", docs[0])
	}
	if docs[0].Lookup("name").StringValue() != "User 7" {
		t.Fatalf("unexpected projected name: %v", docs[0])
	}

	// 5. Unsupported readConcern returns error response (ok=0)
	hRC, bRC := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[0]}}},
		{Key: "readConcern", Value: bson.D{{Key: "level", Value: "linearizable"}}},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hRC, bRC, 1, &respID)
	if err != nil {
		t.Fatalf("readConcern find transport err: %v", err)
	}
	msg, err := wire.ParseMsg(resp[wire.HeaderLen:])
	if err != nil {
		t.Fatalf("ParseMsg readConcern: %v", err)
	}
	if commandResponseOK(msg.Body) {
		t.Fatalf("expected ok=0 for unsupported readConcern, got %v", bson.Raw(msg.Body))
	}

	// 6. 32 concurrent readers + 1 concurrent writer under -race
	var wg sync.WaitGroup
	errCh := make(chan error, 33)
	for r := 0; r < 32; r++ {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			var localRespID int32
			dst := make([]byte, 0, 4096)
			for i := 0; i < 100; i++ {
				idx := (readerID*13 + i) % docCount
				id := ids[idx]
				h, b := buildBenchOPMsgBody(t, bson.D{
					{Key: "find", Value: "items"},
					{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
					{Key: "limit", Value: int64(1)},
					{Key: "singleBatch", Value: true},
					{Key: "$db", Value: "bench"},
				})
				var err error
				dst, _, err = srv.handleMessageIntoWithID(ctx, dst[:0], h, b, int64(readerID+1), &localRespID)
				if err != nil {
					errCh <- fmt.Errorf("reader %d iter %d: %w", readerID, i, err)
					return
				}
				parsed, err := wire.ParseMsg(dst[wire.HeaderLen:])
				if err != nil {
					errCh <- fmt.Errorf("reader %d parse: %w", readerID, err)
					return
				}
				if !commandResponseOK(parsed.Body) {
					errCh <- fmt.Errorf("reader %d ok=0: %v", readerID, bson.Raw(parsed.Body))
					return
				}
			}
		}(r)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			id := fmt.Sprintf("concurrent-insert-%04d", i)
			raw, err := bson.Marshal(bson.D{
				{Key: "insert", Value: "items"},
				{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: id}, {Key: "name", Value: "New"}, {Key: "age", Value: int32(30)}}}},
				{Key: "$db", Value: "bench"},
			})
			if err != nil {
				errCh <- err
				return
			}
			resp, err := srv.commandResponse(ctx, "insert", wire.Document(raw), nil, 99)
			if err != nil || !commandResponseOK(resp) {
				errCh <- fmt.Errorf("concurrent insert %d: err=%v resp=%v", i, err, bson.Raw(resp))
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestFastPrimaryIDFindProjectionParityAndZeroAllocs(t *testing.T) {
	const docCount = 32
	srv, ids := openStandaloneBenchServer(t, docCount)
	ctx := context.Background()
	var respID int32

	// Exclude projection ({payload: 0})
	hExcl, bExcl := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[3]}}},
		{Key: "projection", Value: bson.D{{Key: "payload", Value: int32(0)}}},
		{Key: "limit", Value: int64(1)},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err := srv.handleMessageIntoWithID(ctx, nil, hExcl, bExcl, 1, &respID)
	if err != nil {
		t.Fatalf("exclude projection find: %v", err)
	}
	_, docs := decodeOPMsgFirstBatch(t, resp)
	if len(docs) != 1 {
		t.Fatalf("expected 1 doc, got %d", len(docs))
	}
	if _, err := docs[0].LookupErr("payload"); err == nil {
		t.Fatalf("expected payload excluded, got %v", docs[0])
	}
	if docs[0].Lookup("_id").StringValue() != ids[3] || docs[0].Lookup("name").StringValue() != "User 3" {
		t.Fatalf("unexpected exclude projection doc: %v", docs[0])
	}

	// _id: 1 only projection
	hIDOnly, bIDOnly := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[4]}}},
		{Key: "projection", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hIDOnly, bIDOnly, 1, &respID)
	if err != nil {
		t.Fatalf("_id:1 projection find: %v", err)
	}
	_, docs = decodeOPMsgFirstBatch(t, resp)
	if len(docs) != 1 || docs[0].Lookup("_id").StringValue() != ids[4] {
		t.Fatalf("unexpected _id:1 doc: %v", docs)
	}
	if _, err := docs[0].LookupErr("name"); err == nil {
		t.Fatalf("expected name excluded in _id:1 projection, got %v", docs[0])
	}

	// _id: 0 only projection
	hNoID, bNoID := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[5]}}},
		{Key: "projection", Value: bson.D{{Key: "_id", Value: int32(0)}}},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hNoID, bNoID, 1, &respID)
	if err != nil {
		t.Fatalf("_id:0 projection find: %v", err)
	}
	_, docs = decodeOPMsgFirstBatch(t, resp)
	if len(docs) != 1 || docs[0].Lookup("name").StringValue() != "User 5" {
		t.Fatalf("unexpected _id:0 doc: %v", docs)
	}
	if _, err := docs[0].LookupErr("_id"); err == nil {
		t.Fatalf("expected _id excluded in _id:0 projection, got %v", docs[0])
	}

	// Empty projection {} returns full document
	hEmptyProj, bEmptyProj := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[6]}}},
		{Key: "projection", Value: bson.D{}},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hEmptyProj, bEmptyProj, 1, &respID)
	if err != nil {
		t.Fatalf("empty projection find: %v", err)
	}
	_, docs = decodeOPMsgFirstBatch(t, resp)
	if len(docs) != 1 || docs[0].Lookup("_id").StringValue() != ids[6] || docs[0].Lookup("name").StringValue() != "User 6" {
		t.Fatalf("unexpected empty projection doc: %v", docs)
	}

	// Invalid mixed include/exclude projection must return ok=0 error
	hMixed, bMixed := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[6]}}},
		{Key: "projection", Value: bson.D{{Key: "name", Value: int32(1)}, {Key: "age", Value: int32(0)}}},
		{Key: "$db", Value: "bench"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hMixed, bMixed, 1, &respID)
	if err != nil {
		t.Fatalf("mixed projection transport err: %v", err)
	}
	parsedMixed, err := wire.ParseMsg(resp[wire.HeaderLen:])
	if err != nil {
		t.Fatalf("ParseMsg mixed: %v", err)
	}
	if commandResponseOK(parsedMixed.Body) {
		t.Fatalf("expected ok=0 for mixed projection, got %v", bson.Raw(parsedMixed.Body))
	}

	// Database name containing '.' must fall back cleanly and return empty cursor for bench.bad.items
	hDotDB, bDotDB := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[0]}}},
		{Key: "$db", Value: "bench.bad"},
	})
	resp, _, err = srv.handleMessageIntoWithID(ctx, nil, hDotDB, bDotDB, 1, &respID)
	if err != nil {
		t.Fatalf("dot db transport err: %v", err)
	}
	dotBody, dotDocs := decodeOPMsgFirstBatch(t, resp)
	if len(dotDocs) != 0 || dotBody.Lookup("cursor", "ns").StringValue() != "bench.bad.items" {
		t.Fatalf("unexpected dot db response: %v", dotBody)
	}

	// Steady-state zero-alloc checks (hit, miss, flat-projected hit)
	hHit, bHit := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[1]}}},
		{Key: "limit", Value: int64(1)},
		{Key: "singleBatch", Value: true},
		{Key: "$db", Value: "bench"},
	})
	hMiss, bMiss := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "missing-id"}}},
		{Key: "limit", Value: int64(1)},
		{Key: "singleBatch", Value: true},
		{Key: "$db", Value: "bench"},
	})
	hProj, bProj := buildBenchOPMsgBody(t, bson.D{
		{Key: "find", Value: "items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: ids[2]}}},
		{Key: "projection", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "name", Value: int32(1)}}},
		{Key: "limit", Value: int64(1)},
		{Key: "singleBatch", Value: true},
		{Key: "$db", Value: "bench"},
	})
	dst := make([]byte, 0, 4096)
	for _, tc := range []struct {
		name string
		h    wire.Header
		b    []byte
	}{
		{name: "hit", h: hHit, b: bHit},
		{name: "miss", h: hMiss, b: bMiss},
		{name: "projected", h: hProj, b: bProj},
	} {
		// Warm caches & pools.
		for i := 0; i < 4; i++ {
			dst, _, err = srv.handleMessageIntoWithID(ctx, dst[:0], tc.h, tc.b, 1, &respID)
			if err != nil {
				t.Fatalf("warm %s: %v", tc.name, err)
			}
		}
		allocs := testing.AllocsPerRun(50, func() {
			var runErr error
			dst, _, runErr = srv.handleMessageIntoWithID(ctx, dst[:0], tc.h, tc.b, 1, &respID)
			if runErr != nil {
				t.Fatalf("%s: %v", tc.name, runErr)
			}
		})
		if !isRaceBuild() && allocs != 0 {
			t.Fatalf("steady-state %s allocs/op = %.1f, want 0", tc.name, allocs)
		}
	}
}

func isRaceBuild() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}
