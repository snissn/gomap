package mongogateway

import (
	"context"
	"math"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCoveringEstimatedDocumentCount(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Empty collection returns 0.
	emptyResp := serveCommand(t, server, 1, bson.D{
		{Key: "count", Value: "est_items"},
		{Key: "$db", Value: "estdb"},
	})
	assertOK(t, emptyResp)
	if n, ok := emptyResp.Lookup("n").AsInt64OK(); !ok || n != 0 {
		t.Fatalf("empty count got n=%d ok=%v want 0", n, ok)
	}

	const total = 50
	docs := make(bson.A, total)
	for i := 0; i < total; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "v", Value: int32(i % 5)},
		}
	}
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "est_items"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "estdb"},
	}))

	// Empty-filter count returns exact live doc count, even when MaxFindScanDocuments < total.
	server.MaxFindScanDocuments = 5
	cases := []struct {
		name  string
		cmd   bson.D
		wantN int64
	}{
		{
			name:  "unbounded",
			cmd:   bson.D{{Key: "count", Value: "est_items"}, {Key: "$db", Value: "estdb"}},
			wantN: 50,
		},
		{
			name:  "empty_query_doc",
			cmd:   bson.D{{Key: "count", Value: "est_items"}, {Key: "query", Value: bson.D{}}, {Key: "$db", Value: "estdb"}},
			wantN: 50,
		},
		{
			name:  "skip_10",
			cmd:   bson.D{{Key: "count", Value: "est_items"}, {Key: "skip", Value: int32(10)}, {Key: "$db", Value: "estdb"}},
			wantN: 40,
		},
		{
			name:  "skip_past_end",
			cmd:   bson.D{{Key: "count", Value: "est_items"}, {Key: "skip", Value: int32(100)}, {Key: "$db", Value: "estdb"}},
			wantN: 0,
		},
		{
			name:  "limit_7",
			cmd:   bson.D{{Key: "count", Value: "est_items"}, {Key: "limit", Value: int32(7)}, {Key: "$db", Value: "estdb"}},
			wantN: 7,
		},
		{
			name:  "skip_45_limit_10",
			cmd:   bson.D{{Key: "count", Value: "est_items"}, {Key: "skip", Value: int32(45)}, {Key: "limit", Value: int32(10)}, {Key: "$db", Value: "estdb"}},
			wantN: 5,
		},
	}
	for i, tc := range cases {
		resp := serveCommand(t, server, int32(10+i), tc.cmd)
		assertOK(t, resp)
		if n, ok := resp.Lookup("n").AsInt64OK(); !ok || n != tc.wantN {
			t.Fatalf("%s: got n=%d ok=%v want %d", tc.name, n, ok, tc.wantN)
		}
	}

	// Delete 3 documents and verify O(1) count reflects the mutation.
	assertOK(t, serveCommand(t, server, 30, bson.D{
		{Key: "delete", Value: "est_items"},
		{Key: "deletes", Value: bson.A{
			bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: int32(0)}}}, {Key: "limit", Value: int32(1)}},
			bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: int32(1)}}}, {Key: "limit", Value: int32(1)}},
			bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: int32(2)}}}, {Key: "limit", Value: int32(1)}},
		}},
		{Key: "$db", Value: "estdb"},
	}))
	afterDelete := serveCommand(t, server, 31, bson.D{
		{Key: "count", Value: "est_items"},
		{Key: "$db", Value: "estdb"},
	})
	assertOK(t, afterDelete)
	if n, ok := afterDelete.Lookup("n").AsInt64OK(); !ok || n != 47 {
		t.Fatalf("after delete count got n=%d ok=%v want 47", n, ok)
	}

	// Empty-filter aggregate $count also uses the O(1) path.
	aggCount := serveCommand(t, server, 32, bson.D{
		{Key: "aggregate", Value: "est_items"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$count", Value: "total"}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "estdb"},
	})
	assertOK(t, aggCount)
	batch := cursorFirstBatch(t, aggCount)
	if len(batch) != 1 {
		t.Fatalf("aggregate $count batch len=%d want 1", len(batch))
	}
	if n, ok := batch[0].Lookup("total").AsInt64OK(); !ok || n != 47 {
		t.Fatalf("aggregate $count got %d ok=%v want 47", n, ok)
	}
}

func TestCoveringDistinctNumericSubtypesAndDeduplication(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	dec1, err := bson.ParseDecimal128("12.34")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	dec2, err := bson.ParseDecimal128("99.95")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "nums"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "i32", Value: int32(25)}, {Key: "i64", Value: int64(100)}, {Key: "dbl", Value: float64(1.5)}, {Key: "dec", Value: dec1}, {Key: "mix", Value: int32(25)}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "i32", Value: int32(30)}, {Key: "i64", Value: int64(200)}, {Key: "dbl", Value: float64(2.5)}, {Key: "dec", Value: dec2}, {Key: "mix", Value: int64(25)}},
			bson.D{{Key: "_id", Value: int32(3)}, {Key: "i32", Value: int32(35)}, {Key: "i64", Value: int64(300)}, {Key: "dbl", Value: float64(3.5)}, {Key: "dec", Value: dec1}, {Key: "mix", Value: float64(25.0)}},
			bson.D{{Key: "_id", Value: int32(4)}, {Key: "i32", Value: int32(40)}, {Key: "i64", Value: int64(400)}, {Key: "dbl", Value: float64(4.5)}, {Key: "dec", Value: dec2}, {Key: "mix", Value: int32(30)}},
		}},
		{Key: "$db", Value: "numdb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "nums"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "i32", Value: int32(1)}}}, {Key: "name", Value: "i32_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "i64", Value: int32(1)}}}, {Key: "name", Value: "i64_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "dbl", Value: int32(1)}}}, {Key: "name", Value: "dbl_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "dec", Value: int32(1)}}}, {Key: "name", Value: "dec_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "mix", Value: int32(1)}}}, {Key: "name", Value: "mix_1"}},
		}},
		{Key: "$db", Value: "numdb"},
	}))

	col, err := server.openCollectionCached("numdb.nums")
	if err != nil {
		t.Fatalf("openCollectionCached: %v", err)
	}

	// Verify tryCoveringDistinct directly handles each numeric type and preserves exact BSON subtype.
	typeChecks := []struct {
		field    string
		query    bson.D
		wantLen  int
		wantType bson.Type
	}{
		{
			field:    "i32",
			query:    bson.D{{Key: "i32", Value: bson.D{{Key: "$gte", Value: int32(25)}, {Key: "$lte", Value: int32(35)}}}},
			wantLen:  3,
			wantType: bson.TypeInt32,
		},
		{
			field:    "i64",
			query:    bson.D{{Key: "i64", Value: bson.D{{Key: "$gte", Value: int64(100)}, {Key: "$lte", Value: int64(300)}}}},
			wantLen:  3,
			wantType: bson.TypeInt64,
		},
		{
			field:    "dbl",
			query:    bson.D{{Key: "dbl", Value: bson.D{{Key: "$gte", Value: float64(1.0)}, {Key: "$lte", Value: float64(3.5)}}}},
			wantLen:  3,
			wantType: bson.TypeDouble,
		},
		{
			field:    "dec",
			query:    bson.D{},
			wantLen:  2,
			wantType: bson.TypeDecimal128,
		},
	}
	for i, tc := range typeChecks {
		preds, orB, norB, err := parseFindFilter(mustDocument(t, tc.query))
		if err != nil {
			t.Fatalf("%s parseFindFilter: %v", tc.field, err)
		}
		vals, handled, err := tryCoveringDistinct(context.Background(), col, tc.field, preds, orB, norB, 1000, 1<<20)
		if err != nil || !handled {
			t.Fatalf("%s tryCoveringDistinct handled=%v err=%v want handled=true", tc.field, handled, err)
		}
		if len(vals) != tc.wantLen {
			t.Fatalf("%s len=%d want %d", tc.field, len(vals), tc.wantLen)
		}
		resp := serveCommand(t, server, int32(10+i), bson.D{
			{Key: "distinct", Value: "nums"},
			{Key: "key", Value: tc.field},
			{Key: "query", Value: tc.query},
			{Key: "$db", Value: "numdb"},
		})
		assertOK(t, resp)
		arr, ok := resp.Lookup("values").ArrayOK()
		if !ok {
			t.Fatalf("%s missing values array", tc.field)
		}
		elems, err := arr.Values()
		if err != nil {
			t.Fatalf("%s values: %v", tc.field, err)
		}
		if len(elems) != tc.wantLen {
			t.Fatalf("%s command len=%d want %d", tc.field, len(elems), tc.wantLen)
		}
		for j, el := range elems {
			if el.Type != tc.wantType {
				t.Fatalf("%s[%d] type=%s want %s", tc.field, j, el.Type, tc.wantType)
			}
		}
	}

	// Mixed numeric deduplication: int32(25), int64(25), float64(25.0) collapse to 1 value (+ 30 = 2 total).
	mixVals, handled, err := tryCoveringDistinct(context.Background(), col, "mix", nil, nil, nil, 1000, 1<<20)
	if err != nil || !handled {
		t.Fatalf("mix tryCoveringDistinct handled=%v err=%v want handled=true", handled, err)
	}
	if len(mixVals) != 2 {
		t.Fatalf("mix distinct len=%d want 2 (values=%v)", len(mixVals), mixVals)
	}

	// maxOutputBytes budget enforcement on numeric covering distinct.
	if _, _, err := tryCoveringDistinct(context.Background(), col, "i32", nil, nil, nil, 1000, findBatchOverheadBytes+1); err == nil {
		t.Fatalf("expected maxOutputBytes error for numeric covering distinct")
	}
}

func TestCoveringDistinctNumericFallbacks(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// 1. NaN double falls back cleanly without error.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "nans"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: math.NaN()}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "v", Value: float64(1.5)}},
		}},
		{Key: "$db", Value: "fbdb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "nans"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "v", Value: int32(1)}}}, {Key: "name", Value: "v_1"}},
		}},
		{Key: "$db", Value: "fbdb"},
	}))
	nanCol, err := server.openCollectionCached("fbdb.nans")
	if err != nil {
		t.Fatalf("openCollectionCached nans: %v", err)
	}
	if _, handled, err := tryCoveringDistinct(context.Background(), nanCol, "v", nil, nil, nil, 1000, 1<<20); err != nil || handled {
		t.Fatalf("NaN tryCoveringDistinct handled=%v err=%v want handled=false, err=nil", handled, err)
	}
	nanResp := serveCommand(t, server, 3, bson.D{
		{Key: "distinct", Value: "nans"},
		{Key: "key", Value: "v"},
		{Key: "$db", Value: "fbdb"},
	})
	assertOK(t, nanResp)
	nanArr, _ := nanResp.Lookup("values").ArrayOK()
	nanVals, _ := nanArr.Values()
	if len(nanVals) != 2 {
		t.Fatalf("NaN distinct len=%d want 2", len(nanVals))
	}

	// 2. >256 distinct numeric values falls back cleanly and still returns all 270 values.
	wideDocs := make(bson.A, 270)
	for i := 0; i < 270; i++ {
		wideDocs[i] = bson.D{{Key: "_id", Value: int32(i)}, {Key: "n", Value: int32(i)}}
	}
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "insert", Value: "wide_num"},
		{Key: "documents", Value: wideDocs},
		{Key: "$db", Value: "fbdb"},
	}))
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "createIndexes", Value: "wide_num"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "n", Value: int32(1)}}}, {Key: "name", Value: "n_1"}},
		}},
		{Key: "$db", Value: "fbdb"},
	}))
	wideCol, err := server.openCollectionCached("fbdb.wide_num")
	if err != nil {
		t.Fatalf("openCollectionCached wide_num: %v", err)
	}
	if _, handled, err := tryCoveringDistinct(context.Background(), wideCol, "n", nil, nil, nil, 1000, 1<<20); err != nil || handled {
		t.Fatalf(">256 numeric tryCoveringDistinct handled=%v err=%v want handled=false, err=nil", handled, err)
	}
	wideResp := serveCommand(t, server, 6, bson.D{
		{Key: "distinct", Value: "wide_num"},
		{Key: "key", Value: "n"},
		{Key: "$db", Value: "fbdb"},
	})
	assertOK(t, wideResp)
	wideArr, _ := wideResp.Lookup("values").ArrayOK()
	wideVals, _ := wideArr.Values()
	if len(wideVals) != 270 {
		t.Fatalf(">256 numeric distinct len=%d want 270", len(wideVals))
	}

	// 3. JSON-backed collection with legacy numeric index works identically via materializer path.
	if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
		Name:    "fbdb.json_nums",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: collections.IndexValueInt64},
		},
	}); err != nil {
		t.Fatalf("CreateCollection json_nums: %v", err)
	}
	assertOK(t, serveCommand(t, server, 7, bson.D{
		{Key: "insert", Value: "json_nums"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "age", Value: int32(25)}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "age", Value: int32(25)}},
			bson.D{{Key: "_id", Value: int32(3)}, {Key: "age", Value: int32(30)}},
		}},
		{Key: "$db", Value: "fbdb"},
	}))
	jsonCol, err := server.openCollectionCached("fbdb.json_nums")
	if err != nil {
		t.Fatalf("openCollectionCached json_nums: %v", err)
	}
	jsonPreds, jsonOr, jsonNor, err := parseFindFilter(mustDocument(t, bson.D{
		{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(20)}, {Key: "$lte", Value: int32(35)}}},
	}))
	if err != nil {
		t.Fatalf("parseFindFilter json_nums: %v", err)
	}
	jsonVals, handled, err := tryCoveringDistinct(context.Background(), jsonCol, "age", jsonPreds, jsonOr, jsonNor, 1000, 1<<20)
	if err != nil || !handled || len(jsonVals) != 2 {
		t.Fatalf("json_nums tryCoveringDistinct handled=%v len=%d err=%v want handled=true len=2", handled, len(jsonVals), err)
	}
}

func BenchmarkCoveringEstimatedCount(b *testing.B) {
	server := newMongoCompatibilityMatrixServer(b)
	const fixtureDocs = 2000
	docs := make(bson.A, fixtureDocs)
	for i := 0; i < fixtureDocs; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int32(18 + (i % 60))},
		}
	}
	assertOK(b, serveCommand(b, server, 1, bson.D{
		{Key: "insert", Value: "est_bench"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	rawCmd := mustDocument(b, bson.D{{Key: "count", Value: "est_bench"}, {Key: "$db", Value: "app"}})
	msgBytes, err := wire.AppendMsgMessage(nil, 1, 0, 0, rawCmd)
	if err != nil {
		b.Fatalf("AppendMsgMessage: %v", err)
	}
	hdr, err := wire.ParseHeader(msgBytes[:wire.HeaderLen])
	if err != nil {
		b.Fatalf("ParseHeader: %v", err)
	}
	body := msgBytes[wire.HeaderLen:]
	dst := make([]byte, 0, 4096)

	// Warm the lazy live-doc counter once (mirrors steady-state serving).
	if _, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkTier1ReplySink = resp
	}
}

func BenchmarkCoveringDistinctIndexedNumericRange(b *testing.B) {
	server := newMongoCompatibilityMatrixServer(b)
	const fixtureDocs = 2000
	docs := make(bson.A, fixtureDocs)
	for i := 0; i < fixtureDocs; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int32(18 + (i % 60))},
			{Key: "name", Value: "user_payload_padding_for_realistic_doc_size"},
		}
	}
	assertOK(b, serveCommand(b, server, 1, bson.D{
		{Key: "insert", Value: "dist_bench"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))
	assertOK(b, serveCommand(b, server, 2, bson.D{
		{Key: "createIndexes", Value: "dist_bench"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	rawCmd := mustDocument(b, bson.D{
		{Key: "distinct", Value: "dist_bench"},
		{Key: "key", Value: "age"},
		{Key: "query", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int32(25)}, {Key: "$lte", Value: int32(35)}}}}},
		{Key: "$db", Value: "app"},
	})
	msgBytes, err := wire.AppendMsgMessage(nil, 1, 0, 0, rawCmd)
	if err != nil {
		b.Fatalf("AppendMsgMessage: %v", err)
	}
	hdr, err := wire.ParseHeader(msgBytes[:wire.HeaderLen])
	if err != nil {
		b.Fatalf("ParseHeader: %v", err)
	}
	body := msgBytes[wire.HeaderLen:]
	dst := make([]byte, 0, 4096)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkTier1ReplySink = resp
	}
}
