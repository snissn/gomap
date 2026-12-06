package mongogateway

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoGatewayOnlineVectorTextAndExtendedSecondaryIndexDDL(t *testing.T) {
	formats := []struct {
		name   string
		format collections.DocumentFormat
	}{
		{"bson", collections.DocumentFormatBSON},
		{"json", collections.DocumentFormatJSON},
	}

	for _, fc := range formats {
		t.Run(fc.name, func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() { _ = db.Close() }()

			s := NewServer()
			s.Collections = collections.NewCollectionManager(db)
			defer func() { _ = s.Collections.Close() }()
			s.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: fc.format}

			for i, metric := range []string{"cosine", "l2", "inner_product"} {
				vecIdx := bson.D{
					{Key: "key", Value: bson.D{{Key: "emb_" + metric, Value: "vector"}}},
					{Key: "name", Value: "vec_" + metric},
					{Key: "treedbIndexType", Value: "vector"},
					{Key: "treedbVector", Value: bson.D{
						{Key: "dimensions", Value: int32(4)},
						{Key: "metric", Value: metric},
						{Key: "m", Value: int32(8)},
						{Key: "efConstruction", Value: int32(32)},
						{Key: "efSearch", Value: int32(16)},
					}},
				}
				resp := serveCommand(t, s, int32(100+i), bson.D{
					{Key: "createIndexes", Value: "docs"},
					{Key: "indexes", Value: bson.A{vecIdx}},
					{Key: "$db", Value: "app"},
				})
				assertOK(t, resp)
			}

			textIdx1 := bson.D{
				{Key: "key", Value: bson.D{{Key: "title", Value: "text"}, {Key: "body", Value: "text"}}},
				{Key: "name", Value: "txt_main"},
				{Key: "weights", Value: bson.D{{Key: "title", Value: float64(3.0)}, {Key: "body", Value: float64(1.0)}}},
				{Key: "storePositions", Value: true},
			}
			resp := serveCommand(t, s, 200, bson.D{
				{Key: "createIndexes", Value: "docs"},
				{Key: "indexes", Value: bson.A{textIdx1}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, resp)

			sparseIdx := bson.D{
				{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}},
				{Key: "name", Value: "email_sparse"},
				{Key: "sparse", Value: true},
			}
			partialIdx := bson.D{
				{Key: "key", Value: bson.D{{Key: "score", Value: int32(1)}}},
				{Key: "name", Value: "score_partial"},
				{Key: "partialFilterExpression", Value: bson.D{
					{Key: "active", Value: true},
					{Key: "score", Value: bson.D{{Key: "$gte", Value: int32(10)}}},
					{Key: "tier", Value: bson.D{{Key: "$in", Value: bson.A{"gold", "silver"}}}},
					{Key: "tag", Value: bson.D{{Key: "$exists", Value: true}}},
				}},
			}
			ttlIdx := bson.D{
				{Key: "key", Value: bson.D{{Key: "createdAt", Value: int32(1)}}},
				{Key: "name", Value: "ttl_created"},
				{Key: "expireAfterSeconds", Value: int32(300)},
			}
			if fc.format == collections.DocumentFormatJSON {
				sparseIdx = append(sparseIdx, bson.E{Key: "treedbValueType", Value: "string"})
				partialIdx = append(partialIdx, bson.E{Key: "treedbValueType", Value: "int64"})
				ttlIdx = append(ttlIdx, bson.E{Key: "treedbValueType", Value: "int64"})
			}
			resp = serveCommand(t, s, 300, bson.D{
				{Key: "createIndexes", Value: "docs"},
				{Key: "indexes", Value: bson.A{sparseIdx, partialIdx, ttlIdx}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, resp)

			listed := cursorFirstBatch(t, serveCommand(t, s, 400, bson.D{
				{Key: "listIndexes", Value: "docs"},
				{Key: "$db", Value: "app"},
			}))
			if len(listed) != 8 {
				t.Fatalf("listIndexes len=%d want 8", len(listed))
			}

			byName := make(map[string]bson.Raw, len(listed))
			for _, raw := range listed {
				byName[raw.Lookup("name").StringValue()] = raw
			}
			if !byName["email_sparse"].Lookup("sparse").Boolean() {
				t.Fatalf("expected sparse=true on email_sparse")
			}
			if byName["score_partial"].Lookup("partialFilterExpression").IsZero() {
				t.Fatalf("expected partialFilterExpression on score_partial")
			}
			if got := byName["ttl_created"].Lookup("expireAfterSeconds").Int64(); got != 300 {
				t.Fatalf("expected expireAfterSeconds=300, got %d", got)
			}
			if byName["txt_main"].Lookup("treedbIndexType").StringValue() != "text" {
				t.Fatalf("expected treedbIndexType=text on txt_main")
			}
			if byName["vec_l2"].Lookup("treedbIndexType").StringValue() != "vector" {
				t.Fatalf("expected treedbIndexType=vector on vec_l2")
			}

			assertOK(t, serveCommand(t, s, 500, bson.D{
				{Key: "dropIndexes", Value: "docs"},
				{Key: "index", Value: "txt_main"},
				{Key: "$db", Value: "app"},
			}))
			assertOK(t, serveCommand(t, s, 501, bson.D{
				{Key: "dropIndexes", Value: "docs"},
				{Key: "index", Value: "vec_l2"},
				{Key: "$db", Value: "app"},
			}))
			listedAfterDrop := cursorFirstBatch(t, serveCommand(t, s, 502, bson.D{
				{Key: "listIndexes", Value: "docs"},
				{Key: "$db", Value: "app"},
			}))
			if len(listedAfterDrop) != 6 {
				t.Fatalf("listIndexes after dropping 2 indexes len=%d want 6", len(listedAfterDrop))
			}

			assertOK(t, serveCommand(t, s, 503, bson.D{
				{Key: "dropIndexes", Value: "docs"},
				{Key: "index", Value: "*"},
				{Key: "$db", Value: "app"},
			}))
			listedAfterAll := cursorFirstBatch(t, serveCommand(t, s, 504, bson.D{
				{Key: "listIndexes", Value: "docs"},
				{Key: "$db", Value: "app"},
			}))
			if len(listedAfterAll) != 1 {
				t.Fatalf("listIndexes after wildcard drop len=%d want 1 (_id_)", len(listedAfterAll))
			}
		})
	}
}

func TestMongoCreateIndexesIdempotentIntegralFloatPartialFilter(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	s := NewServer()
	s.Collections = collections.NewCollectionManager(db)
	defer func() { _ = s.Collections.Close() }()
	cmd := bson.D{
		{Key: "createIndexes", Value: "scores"},
		{Key: "indexes", Value: bson.A{
			bson.D{
				{Key: "name", Value: "score_partial_idx"},
				{Key: "key", Value: bson.D{{Key: "score", Value: int32(1)}}},
				{Key: "treedbValueType", Value: "int64"},
				{Key: "partialFilterExpression", Value: bson.D{
					{Key: "score", Value: bson.D{{Key: "$gte", Value: float64(10.0)}}},
				}},
			},
		}},
		{Key: "$db", Value: "app"},
	}
	assertOK(t, serveCommand(t, s, 599, bson.D{
		{Key: "create", Value: "scores"},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, s, 600, cmd))
	// Repeating the identical createIndexes request with integral BSON double
	// must be idempotent even though stored metadata canonicalizes 10.0 -> int64(10).
	assertOK(t, serveCommand(t, s, 601, cmd))
}

func TestMongoListIndexesGroupsSameFieldPartialFilterOperators(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	s := NewServer()
	s.Collections = collections.NewCollectionManager(db)
	defer func() { _ = s.Collections.Close() }()

	assertOK(t, serveCommand(t, s, 700, bson.D{
		{Key: "create", Value: "ranged_scores"},
		{Key: "$db", Value: "app"},
	}))
	assertOK(t, serveCommand(t, s, 701, bson.D{
		{Key: "createIndexes", Value: "ranged_scores"},
		{Key: "indexes", Value: bson.A{
			bson.D{
				{Key: "name", Value: "score_band_idx"},
				{Key: "key", Value: bson.D{{Key: "score", Value: int32(1)}}},
				{Key: "treedbValueType", Value: "int64"},
				{Key: "partialFilterExpression", Value: bson.D{
					{Key: "score", Value: bson.D{
						{Key: "$gte", Value: int32(10)},
						{Key: "$lt", Value: int32(20)},
					}},
				}},
			},
		}},
		{Key: "$db", Value: "app"},
	}))

	listed := cursorFirstBatch(t, serveCommand(t, s, 702, bson.D{
		{Key: "listIndexes", Value: "ranged_scores"},
		{Key: "$db", Value: "app"},
	}))
	var found bson.Raw
	for _, raw := range listed {
		if raw.Lookup("name").StringValue() == "score_band_idx" {
			found = raw
			break
		}
	}
	if len(found) == 0 {
		t.Fatalf("score_band_idx not found in listIndexes: %+v", listed)
	}
	pfDoc, ok := found.Lookup("partialFilterExpression").DocumentOK()
	if !ok {
		t.Fatalf("missing partialFilterExpression in listIndexes entry: %v", found)
	}
	elems, err := pfDoc.Elements()
	if err != nil {
		t.Fatalf("partialFilterExpression.Elements: %v", err)
	}
	if len(elems) != 1 || elems[0].Key() != "score" {
		t.Fatalf("expected exactly one top-level score key, got %d keys (%v)", len(elems), pfDoc)
	}
	opsDoc, ok := elems[0].Value().DocumentOK()
	if !ok {
		t.Fatalf("expected score value to be a BSON document, got %v", elems[0].Value())
	}
	gteVal, gteOK := opsDoc.Lookup("$gte").Int64OK()
	ltVal, ltOK := opsDoc.Lookup("$lt").Int64OK()
	if !gteOK || gteVal != 10 || !ltOK || ltVal != 20 {
		t.Fatalf("expected grouped {$gte: 10, $lt: 20}, got %v", opsDoc)
	}
}

func TestMongoGatewayVectorQuantizationAndMetricParityDDL(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	s := NewServer()
	s.Collections = collections.NewCollectionManager(db)
	defer func() { _ = s.Collections.Close() }()
	s.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}

	cases := []struct {
		name       string
		field      string
		metric     string
		wantMetric string
		quantKey   string
		quantVal   any
		wantCodecs []string
	}{
		{
			name:       "vec_cos_arr",
			field:      "emb_cos",
			metric:     "cosine",
			wantMetric: "cosine",
			quantKey:   "quantization",
			quantVal:   bson.A{"sq8", "fp16", "bf16", "rabitq"},
			wantCodecs: []string{"scalar_u8", "float16", "bfloat16", "rabitq_1bit"},
		},
		{
			name:       "vec_l2_csv",
			field:      "emb_l2",
			metric:     "l2",
			wantMetric: "l2",
			quantKey:   "quantized",
			quantVal:   "float16, bfloat16",
			wantCodecs: []string{"float16", "bfloat16"},
		},
		{
			name:       "vec_dot_fp16",
			field:      "emb_dot",
			metric:     "dot",
			wantMetric: "inner_product",
			quantKey:   "quantization",
			quantVal:   "fp16",
			wantCodecs: []string{"float16"},
		},
	}

	for i, tc := range cases {
		resp := serveCommand(t, s, int32(10+i), bson.D{
			{Key: "createIndexes", Value: "vecs"},
			{Key: "indexes", Value: bson.A{bson.D{
				{Key: "key", Value: bson.D{{Key: tc.field, Value: "vector"}}},
				{Key: "name", Value: tc.name},
				{Key: "treedbIndexType", Value: "vector"},
				{Key: "treedbVector", Value: bson.D{
					{Key: "dimensions", Value: int32(4)},
					{Key: "metric", Value: tc.metric},
					{Key: tc.quantKey, Value: tc.quantVal},
				}},
			}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, resp)
	}

	badResp := serveCommand(t, s, 99, bson.D{
		{Key: "createIndexes", Value: "vecs"},
		{Key: "indexes", Value: bson.A{bson.D{
			{Key: "key", Value: bson.D{{Key: "emb_bad", Value: "vector"}}},
			{Key: "name", Value: "vec_bad"},
			{Key: "treedbIndexType", Value: "vector"},
			{Key: "treedbVector", Value: bson.D{
				{Key: "dimensions", Value: int32(4)},
				{Key: "metric", Value: "cosine"},
				{Key: "quantization", Value: "bogus"},
			}},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, badResp, "BadValue")

	listed := cursorFirstBatch(t, serveCommand(t, s, 100, bson.D{
		{Key: "listIndexes", Value: "vecs"},
		{Key: "$db", Value: "app"},
	}))
	byName := make(map[string]bson.Raw, len(listed))
	for _, raw := range listed {
		byName[raw.Lookup("name").StringValue()] = raw
	}
	for _, tc := range cases {
		raw, ok := byName[tc.name]
		if !ok {
			t.Fatalf("missing index %q in listIndexes", tc.name)
		}
		vecDoc, ok := raw.Lookup("treedbVector").DocumentOK()
		if !ok {
			t.Fatalf("index %q missing treedbVector", tc.name)
		}
		if gotMetric := vecDoc.Lookup("metric").StringValue(); gotMetric != tc.wantMetric {
			t.Fatalf("index %q metric=%q want %q", tc.name, gotMetric, tc.wantMetric)
		}
		qArr, ok := vecDoc.Lookup("quantization").ArrayOK()
		if !ok {
			t.Fatalf("index %q missing quantization array in listIndexes", tc.name)
		}
		vals, err := qArr.Values()
		if err != nil {
			t.Fatalf("index %q quantization values: %v", tc.name, err)
		}
		if len(vals) != len(tc.wantCodecs) {
			t.Fatalf("index %q quantization len=%d want %d", tc.name, len(vals), len(tc.wantCodecs))
		}
		for i, wantCodec := range tc.wantCodecs {
			if got := vals[i].StringValue(); got != wantCodec {
				t.Fatalf("index %q quantization[%d]=%q want %q", tc.name, i, got, wantCodec)
			}
		}
	}
}
