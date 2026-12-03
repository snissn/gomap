package mongogateway

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openBenchCollectionManager(b *testing.B, profile treedb.Profile) (*collections.CollectionManager, func()) {
	b.Helper()
	opts := treedb.OptionsFor(profile, b.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = cleanup()
	}
}

func BenchmarkMongoGatewayAggregations(b *testing.B) {
	const numDocs = 100_000
	cats := []string{"eng", "sales", "ops", "hr", "fin", "mkt", "sec", "data"}

	// 1. $group via Column Sidecars (100k docs)
	b.Run("GroupBy_ColumnSidecar_100k", func(b *testing.B) {
		mgr, cleanup := openBenchCollectionManager(b, treedb.ProfileDurable)
		defer cleanup()

		var colOpts collections.CollectionOptions
		rawOpts := `{
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "dept", "path": "dept", "value_type": "string", "dictionary": true},
					{"name": "salary", "path": "salary", "value_type": "int64"}
				]
			}
		}`
		if err := json.Unmarshal([]byte(rawOpts), &colOpts); err != nil {
			b.Fatalf("unmarshal opts: %v", err)
		}
		gwName, _ := gatewayCollectionName("bench", "emps_sidecar")
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: gwName, Options: colOpts}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(gwName)
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		const batch = 2000
		ids := make([][]byte, batch)
		docs := make([][]byte, batch)
		for base := 0; base < numDocs; base += batch {
			for i := 0; i < batch; i++ {
				id := base + i
				ids[i] = []byte(fmt.Sprintf("e-%06d", id))
				docs[i] = []byte(fmt.Sprintf(`{"_id":"e-%06d","dept":%q,"salary":%d,"pad":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}`, id, cats[id%len(cats)], 100+(id%500)))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
		}
		if err := col.Flush(); err != nil {
			b.Fatalf("Flush: %v", err)
		}

		srv := &Server{Collections: mgr, MaxFindScanDocuments: maxInt}
		stage, _ := marshalDocument(bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$dept"},
			{Key: "cnt", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
		}}})
		compiled, err := srv.compileMongoAggregatePipeline("bench", "emps_sidecar", gwName, []wire.Document{stage}, 0)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}

		ctx := context.Background()
		_, exp, stats, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compiled)
		if err != nil {
			b.Fatalf("warmup: %v", err)
		}
		if exp.Route != query.RouteColumnSidecar {
			b.Fatalf("expected RouteColumnSidecar, got %s", exp.Route)
		}
		b.ReportMetric(float64(stats.GroupsCreated), "groups/op")
		b.ReportMetric(float64(stats.FullDocsMaterialized), "full_docs/op")

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, _, _, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compiled)
			if err != nil || len(out) != len(cats) {
				b.Fatalf("exec: len=%d err=%v", len(out), err)
			}
		}
	})

	// 2. $group via Covering Index (100k docs)
	b.Run("GroupBy_CoveringIndex_100k", func(b *testing.B) {
		mgr, cleanup := openBenchCollectionManager(b, treedb.ProfileFast)
		defer cleanup()

		gwName, _ := gatewayCollectionName("bench", "emps_cov")
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    gwName,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(gwName)
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.CreateIndex(collections.IndexDefinition{
			Name:      "idx_dept",
			Field:     "dept",
			ValueType: collections.IndexValueBSONOrderedV2,
		}); err != nil {
			b.Fatalf("CreateIndex: %v", err)
		}
		const batch = 2000
		ids := make([][]byte, batch)
		docs := make([][]byte, batch)
		for base := 0; base < numDocs; base += batch {
			for i := 0; i < batch; i++ {
				id := base + i
				ids[i] = []byte(fmt.Sprintf("e-%06d", id))
				docs[i] = []byte(fmt.Sprintf(`{"_id":"e-%06d","dept":%q,"salary":%d,"pad":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}`, id, cats[id%len(cats)], 100+(id%500)))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
		}

		srv := &Server{Collections: mgr, MaxFindScanDocuments: maxInt}
		stage, _ := marshalDocument(bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$dept"},
			{Key: "cnt", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
		}}})
		compiled, err := srv.compileMongoAggregatePipeline("bench", "emps_cov", gwName, []wire.Document{stage}, 0)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}

		ctx := context.Background()
		_, exp, stats, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compiled)
		if err != nil {
			b.Fatalf("warmup: %v", err)
		}
		if exp.Route != query.RouteCoveringIndex {
			b.Fatalf("expected RouteCoveringIndex, got %s", exp.Route)
		}
		b.ReportMetric(float64(stats.GroupsCreated), "groups/op")
		b.ReportMetric(float64(stats.FullDocsMaterialized), "full_docs/op")

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, _, _, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compiled)
			if err != nil || len(out) != len(cats) {
				b.Fatalf("exec: len=%d err=%v", len(out), err)
			}
		}
	})

	// 3. $group via Parallel RowFieldProjector (100k BSON docs) vs Naive Full BSON Materialization
	b.Run("GroupBy_ParallelProjector_vs_NaiveBSON_100k", func(b *testing.B) {
		mgr, cleanup := openBenchCollectionManager(b, treedb.ProfileFast)
		defer cleanup()

		gwName, _ := gatewayCollectionName("bench", "emps_bson")
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    gwName,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(gwName)
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		const batch = 2000
		ids := make([][]byte, batch)
		docs := make([][]byte, batch)
		for base := 0; base < numDocs; base += batch {
			for i := 0; i < batch; i++ {
				id := base + i
				raw, err := marshalDocument(bson.D{
					{Key: "_id", Value: fmt.Sprintf("e-%06d", id)},
					{Key: "dept", Value: cats[id%len(cats)]},
					{Key: "salary", Value: int64(100 + (id % 500))},
					{Key: "pad", Value: "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},
				})
				if err != nil {
					b.Fatalf("marshalDocument: %v", err)
				}
				k, err := encodePrimaryKey(bson.Raw(raw).Lookup("_id"))
				if err != nil {
					b.Fatalf("encodePrimaryKey: %v", err)
				}
				ids[i] = k
				docs[i] = raw
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
		}

		srv := &Server{Collections: mgr, MaxFindScanDocuments: maxInt}
		stage, _ := marshalDocument(bson.D{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$dept"},
			{Key: "cnt", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}},
		}}})
		compiled, err := srv.compileMongoAggregatePipeline("bench", "emps_bson", gwName, []wire.Document{stage}, 0)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		ctx := context.Background()

		b.Run("ParallelProjectedScan", func(b *testing.B) {
			_, exp, stats, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compiled)
			if err != nil {
				b.Fatalf("warmup: %v", err)
			}
			if exp.Route != query.RouteParallelProjectedScan {
				b.Fatalf("expected RouteParallelProjectedScan, got %s", exp.Route)
			}
			b.ReportMetric(float64(stats.GroupsCreated), "groups/op")
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, _, _, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compiled)
				if err != nil || len(out) != len(cats) {
					b.Fatalf("exec: len=%d err=%v", len(out), err)
				}
			}
		})

		b.Run("NaiveFullBSONMaterialization", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				groups := make(map[string]int64, len(cats))
				_, err := col.ScanDocumentsFunc(numDocs+1, func(rec collections.DocumentRecord) (bool, error) {
					var m bson.M
					if err := bson.Unmarshal(rec.Document, &m); err != nil {
						return false, err
					}
					d, _ := m["dept"].(string)
					s, _ := m["salary"].(int64)
					groups[d] += s
					return true, nil
				})
				if err != nil || len(groups) != len(cats) {
					b.Fatalf("naive scan: len=%d err=%v", len(groups), err)
				}
			}
		})

		// 4. $match + $sort + $limit Late Materialization (100k docs)
		b.Run("MatchSortLimit_LateMaterializedTopN_100k", func(b *testing.B) {
			s1, _ := marshalDocument(bson.D{{Key: "$match", Value: bson.D{{Key: "dept", Value: "eng"}}}})
			s2, _ := marshalDocument(bson.D{{Key: "$sort", Value: bson.D{{Key: "salary", Value: int32(-1)}}}})
			s3, _ := marshalDocument(bson.D{{Key: "$limit", Value: int32(10)}})
			compTopN, err := srv.compileMongoAggregatePipeline("bench", "emps_bson", gwName, []wire.Document{s1, s2, s3}, 0)
			if err != nil {
				b.Fatalf("compile topN: %v", err)
			}
			_, exp, stats, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compTopN)
			if err != nil {
				b.Fatalf("warmup topN: %v", err)
			}
			if exp.Route != query.RouteLateMaterializedTopN {
				b.Fatalf("expected RouteLateMaterializedTopN, got %s", exp.Route)
			}
			b.ReportMetric(float64(stats.FullDocsMaterialized), "full_docs/op")
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, _, _, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compTopN)
				if err != nil || len(out) != 10 {
					b.Fatalf("exec topN: len=%d err=%v", len(out), err)
				}
			}
		})
	})

	// 5. Indexed $lookup
	b.Run("IndexedLookup", func(b *testing.B) {
		mgr, cleanup := openBenchCollectionManager(b, treedb.ProfileFast)
		defer cleanup()

		gwOrders, _ := gatewayCollectionName("bench", "orders")
		gwCust, _ := gatewayCollectionName("bench", "customers")
		_, _ = mgr.CreateCollection(&collections.CollectionMeta{Name: gwOrders, Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}})
		_, _ = mgr.CreateCollection(&collections.CollectionMeta{Name: gwCust, Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}})
		ordersCol, _ := mgr.OpenCollection(gwOrders)
		custCol, _ := mgr.OpenCollection(gwCust)
		_, _ = custCol.CreateIndex(collections.IndexDefinition{Name: "idx_cid", Field: "cid", ValueType: collections.IndexValueString})

		for i := 0; i < 1000; i++ {
			id := fmt.Sprintf("c%04d", i)
			_, _ = custCol.Insert([]byte(id), []byte(fmt.Sprintf(`{"_id":%q,"cid":%q,"name":"User %d"}`, id, id, i)))
		}
		for i := 0; i < 500; i++ {
			id := fmt.Sprintf("o%04d", i)
			cid := fmt.Sprintf("c%04d", i%1000)
			_, _ = ordersCol.Insert([]byte(id), []byte(fmt.Sprintf(`{"_id":%q,"cid":%q,"amt":%d}`, id, cid, i*10)))
		}

		srv := &Server{Collections: mgr, MaxFindScanDocuments: maxInt}
		stage, _ := marshalDocument(bson.D{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: "customers"},
			{Key: "localField", Value: "cid"},
			{Key: "foreignField", Value: "cid"},
			{Key: "as", Value: "cust"},
		}}})
		compiled, err := srv.compileMongoAggregatePipeline("bench", "orders", gwOrders, []wire.Document{stage}, 0)
		if err != nil {
			b.Fatalf("compile lookup: %v", err)
		}
		ctx := context.Background()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, _, _, err := srv.executeCompiledMongoAggregate(ctx, ordersCol, "bench", compiled)
			if err != nil || len(out) != 500 {
				b.Fatalf("lookup: len=%d err=%v", len(out), err)
			}
		}
	})

	// 6. $vectorSearch
	b.Run("VectorSearch", func(b *testing.B) {
		mgr, cleanup := openBenchCollectionManager(b, treedb.ProfileFast)
		defer cleanup()

		gwName, _ := gatewayCollectionName("bench", "vecs")
		_, _ = mgr.CreateCollection(&collections.CollectionMeta{Name: gwName, Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}})
		col, _ := mgr.OpenCollection(gwName)
		_, _ = col.CreateVectorIndex(collections.VectorIndexDefinition{
			Name:       "vec_emb",
			Field:      "emb",
			Metric:     collections.VectorMetricCosine,
			Dimensions: 4,
		})
		for i := 0; i < 2000; i++ {
			id := fmt.Sprintf("v%05d", i)
			x := float32(i%100) / 100.0
			y := 1.0 - x
			_, _ = col.Insert([]byte(id), []byte(fmt.Sprintf(`{"_id":%q,"emb":[%.4f,%.4f,0.1,0.2]}`, id, x, y)))
		}

		srv := &Server{Collections: mgr, MaxFindScanDocuments: maxInt}
		s1, _ := marshalDocument(bson.D{{Key: "$vectorSearch", Value: bson.D{
			{Key: "index", Value: "vec_emb"},
			{Key: "path", Value: "emb"},
			{Key: "queryVector", Value: bson.A{0.9, 0.1, 0.1, 0.2}},
			{Key: "numCandidates", Value: int32(64)},
			{Key: "limit", Value: int32(10)},
		}}})
		s2, _ := marshalDocument(bson.D{{Key: "$project", Value: bson.D{
			{Key: "_id", Value: int32(1)},
			{Key: "score", Value: bson.D{{Key: "$meta", Value: "vectorSearchScore"}}},
		}}})
		compiled, err := srv.compileMongoAggregatePipeline("bench", "vecs", gwName, []wire.Document{s1, s2}, 0)
		if err != nil {
			b.Fatalf("compile vectorSearch: %v", err)
		}
		ctx := context.Background()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, _, _, err := srv.executeCompiledMongoAggregate(ctx, col, "bench", compiled)
			if err != nil || len(out) != 10 {
				b.Fatalf("vectorSearch: len=%d err=%v", len(out), err)
			}
		}
	})

	// 7. $[] Positional Update (raw bsoncore COW)
	b.Run("PositionalUpdate_AllElements", func(b *testing.B) {
		orig, err := marshalDocument(bson.D{
			{Key: "_id", Value: "doc1"},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(1)}},
				bson.D{{Key: "sku", Value: "b"}, {Key: "qty", Value: int32(2)}},
				bson.D{{Key: "sku", Value: "c"}, {Key: "qty", Value: int32(3)}},
				bson.D{{Key: "sku", Value: "d"}, {Key: "qty", Value: int32(4)}},
			}},
		})
		if err != nil {
			b.Fatalf("marshalDocument: %v", err)
		}
		updDoc, err := marshalDocument(bson.D{
			{Key: "$inc", Value: bson.D{{Key: "items.$[].qty", Value: int32(1)}}},
		})
		if err != nil {
			b.Fatalf("marshalDocument update: %v", err)
		}
		mutation, err := parseMongoMutation(updDoc)
		if err != nil {
			b.Fatalf("parseMongoMutation: %v", err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, changed, err := applyMongoMutationWithContext(orig, mutation, false, findPlan{}, nil)
			if err != nil || !changed || len(out) == 0 {
				b.Fatalf("applyMongoMutationWithContext: changed=%v err=%v", changed, err)
			}
		}
	})
}
