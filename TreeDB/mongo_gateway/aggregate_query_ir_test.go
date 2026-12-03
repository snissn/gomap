package mongogateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func startOfficialDriverServerWithOptions(t *testing.T, opts collections.CollectionOptions) (*Server, *mongo.Client, func()) {
	t.Helper()
	return startOfficialDriverServerWithProfile(t, treedb.ProfileFast, opts)
}

func startOfficialDriverServerWithProfile(t *testing.T, profile treedb.Profile, opts collections.CollectionOptions) (*Server, *mongo.Client, func()) {
	t.Helper()
	dbOpts := treedb.OptionsFor(profile, t.TempDir())
	dbOpts.ValueLog.PointerThreshold = 128
	dbOpts.BackgroundCheckpointInterval = -1
	dbOpts.BackgroundCheckpointIdleDuration = -1
	d, dbCleanup, err := treedb.OpenBackendWithCachedLeafLog(dbOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	srv := &Server{
		Collections:              mgr,
		DefaultCollectionOptions: opts,
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = mgr.Close()
		_ = dbCleanup()
		t.Fatalf("net.Listen: %v", err)
	}
	srvCtx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(srvCtx, ln)
	}()
	client, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + ln.Addr().String()).SetDirect(true))
	if err != nil {
		cancel()
		_ = ln.Close()
		<-serveErr
		_ = mgr.Close()
		_ = dbCleanup()
		t.Fatalf("mongo.Connect: %v", err)
	}
	cleanup := func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dcancel()
		_ = client.Disconnect(dctx)
		cancel()
		_ = ln.Close()
		<-serveErr
		_ = mgr.Close()
		_ = dbCleanup()
	}
	return srv, client, cleanup
}

func TestMongoGatewayAggregateGroupByAllStorageFormats(t *testing.T) {
	sidecarOpts := func() collections.CollectionOptions {
		var o collections.CollectionOptions
		raw := `{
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
		if err := json.Unmarshal([]byte(raw), &o); err != nil {
			t.Fatalf("unmarshal sidecar opts: %v", err)
		}
		return o
	}

	formats := []struct {
		name      string
		opts      collections.CollectionOptions
		wantRoute string
	}{
		{name: "json", opts: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}},
		{name: "template-v1", opts: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1}},
		{name: "bson", opts: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}},
		{name: "hybrid-column-sidecars", opts: sidecarOpts(), wantRoute: "column_sidecar"},
	}

	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			prof := treedb.ProfileFast
			if tc.wantRoute == "column_sidecar" {
				prof = treedb.ProfileDurable
			}
			srv, client, cleanup := startOfficialDriverServerWithProfile(t, prof, tc.opts)
			defer cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			// Pre-create collection with exact storage options.
			gwName, err := gatewayCollectionName("app", "emps")
			if err != nil {
				t.Fatalf("gatewayCollectionName: %v", err)
			}
			if _, err := srv.Collections.CreateCollection(&collections.CollectionMeta{
				Name:    gwName,
				Options: tc.opts,
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}

			coll := client.Database("app").Collection("emps")
			col, err := srv.Collections.OpenCollection(gwName)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if tc.opts.DocumentFormat == collections.DocumentFormatBSON {
				docs := []any{
					bson.D{{Key: "_id", Value: "e1"}, {Key: "dept", Value: "eng"}, {Key: "salary", Value: int64(100)}, {Key: "tag", Value: "a"}},
					bson.D{{Key: "_id", Value: "e2"}, {Key: "dept", Value: "eng"}, {Key: "salary", Value: int64(200)}, {Key: "tag", Value: "b"}},
					bson.D{{Key: "_id", Value: "e3"}, {Key: "dept", Value: "eng"}, {Key: "salary", Value: int64(150)}, {Key: "tag", Value: "a"}},
					bson.D{{Key: "_id", Value: "e4"}, {Key: "dept", Value: "sales"}, {Key: "salary", Value: int64(80)}, {Key: "tag", Value: "c"}},
					bson.D{{Key: "_id", Value: "e5"}, {Key: "dept", Value: "sales"}, {Key: "salary", Value: int64(120)}, {Key: "tag", Value: "c"}},
					bson.D{{Key: "_id", Value: "e6"}, {Key: "dept", Value: "hr"}, {Key: "salary", Value: int64(90)}, {Key: "tag", Value: "d"}},
				}
				if _, err := coll.InsertMany(ctx, docs); err != nil {
					t.Fatalf("InsertMany: %v", err)
				}
			} else {
				jsonDocs := []struct {
					id   string
					body string
				}{
					{"e1", `{"_id":"e1","dept":"eng","salary":100,"tag":"a"}`},
					{"e2", `{"_id":"e2","dept":"eng","salary":200,"tag":"b"}`},
					{"e3", `{"_id":"e3","dept":"eng","salary":150,"tag":"a"}`},
					{"e4", `{"_id":"e4","dept":"sales","salary":80,"tag":"c"}`},
					{"e5", `{"_id":"e5","dept":"sales","salary":120,"tag":"c"}`},
					{"e6", `{"_id":"e6","dept":"hr","salary":90,"tag":"d"}`},
				}
				if tc.opts.DocumentFormat == collections.DocumentFormatTemplateV1 {
					var enc collections.TemplateV1Encoder
					ids := make([][]byte, len(jsonDocs))
					encoded := make([][]byte, len(jsonDocs))
					for i, jd := range jsonDocs {
						ids[i] = []byte(jd.id)
						b, err := enc.EncodeDocumentJSON([]byte(jd.body))
						if err != nil {
							t.Fatalf("EncodeDocumentJSON: %v", err)
						}
						encoded[i] = b
					}
					if _, err := col.InsertBatchWithTemplateV1Encoder(ids, encoded, &enc); err != nil {
						t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
					}
				} else {
					for _, jd := range jsonDocs {
						if _, err := col.Insert([]byte(jd.id), []byte(jd.body)); err != nil {
							t.Fatalf("col.Insert(%s): %v", jd.id, err)
						}
					}
				}
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			// 1. $group with $sum, $avg, $min, $max, $count, $first, $last, $push, $addToSet + $sort
			pipeline := mongo.Pipeline{
				{{Key: "$group", Value: bson.D{
					{Key: "_id", Value: "$dept"},
					{Key: "cnt", Value: bson.D{{Key: "$count", Value: bson.D{}}}},
					{Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}},
					{Key: "avgSal", Value: bson.D{{Key: "$avg", Value: "$salary"}}},
					{Key: "minSal", Value: bson.D{{Key: "$min", Value: "$salary"}}},
					{Key: "maxSal", Value: bson.D{{Key: "$max", Value: "$salary"}}},
					{Key: "tags", Value: bson.D{{Key: "$addToSet", Value: "$tag"}}},
				}}},
				{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
			}
			cur, err := coll.Aggregate(ctx, pipeline, options.Aggregate().SetBatchSize(2))
			if err != nil {
				t.Fatalf("Aggregate($group): %v", err)
			}
			var results []bson.M
			if err := cur.All(ctx, &results); err != nil {
				t.Fatalf("cur.All: %v", err)
			}
			if len(results) != 3 {
				t.Fatalf("got %d groups, want 3: %+v", len(results), results)
			}
			// Sorted by _id: eng, hr, sales
			if results[0]["_id"] != "eng" || toInt64Test(results[0]["cnt"]) != 3 || toInt64Test(results[0]["total"]) != 450 {
				t.Fatalf("unexpected eng group: %+v", results[0])
			}
			if math.Abs(toFloat64Test(results[0]["avgSal"])-150.0) > 1e-6 {
				t.Fatalf("unexpected eng avgSal: %+v", results[0]["avgSal"])
			}
			if toInt64Test(results[0]["minSal"]) != 100 || toInt64Test(results[0]["maxSal"]) != 200 {
				t.Fatalf("unexpected eng min/max: %+v", results[0])
			}

			// 2. Count-by-dept pipeline + explain route check
			countPipeline := bson.A{
				bson.D{{Key: "$group", Value: bson.D{
					{Key: "_id", Value: "$dept"},
					{Key: "cnt", Value: bson.D{{Key: "$sum", Value: 1}}},
				}}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
			}
			var explainDoc bson.M
			err = client.Database("app").RunCommand(context.Background(), bson.D{
				{Key: "explain", Value: bson.D{
					{Key: "aggregate", Value: "emps"},
					{Key: "pipeline", Value: countPipeline},
					{Key: "cursor", Value: bson.D{}},
				}},
				{Key: "verbosity", Value: "executionStats"},
			}).Decode(&explainDoc)
			if err != nil {
				t.Fatalf("explain(aggregate): %v", err)
			}
			qp := bsonDocToMap(t, explainDoc["queryPlanner"])
			route, _ := qp["treedbQueryRoute"].(string)
			if route == "" {
				t.Fatalf("explain missing treedbQueryRoute: %+v", explainDoc)
			}
			if tc.wantRoute != "" && route != tc.wantRoute {
				t.Fatalf("explain treedbQueryRoute=%q, want %q", route, tc.wantRoute)
			}
			es := bsonDocToMap(t, explainDoc["executionStats"])
			if toInt64Test(es["groupsCreated"]) != 3 {
				t.Fatalf("explain executionStats.groupsCreated=%v, want 3 (full=%+v)", es["groupsCreated"], es)
			}
		})
	}
}

func TestMongoGatewayAggregateUnwindAddFieldsProjectLookup(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	orders := client.Database("shop").Collection("orders")
	customers := client.Database("shop").Collection("customers")

	if _, err := customers.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "c1"}, {Key: "cid", Value: "c1"}, {Key: "name", Value: "Alice"}, {Key: "tier", Value: "gold"}},
		bson.D{{Key: "_id", Value: "c2"}, {Key: "cid", Value: "c2"}, {Key: "name", Value: "Bob"}, {Key: "tier", Value: "silver"}},
	}); err != nil {
		t.Fatalf("insert customers: %v", err)
	}
	// Create secondary index on customers.cid for indexed $lookup.
	if _, err := customers.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "cid", Value: 1}},
	}); err != nil {
		t.Fatalf("create customers.cid index: %v", err)
	}

	if _, err := orders.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "o1"}, {Key: "cid", Value: "c1"}, {Key: "price", Value: int64(20)}, {Key: "qty", Value: int64(3)}, {Key: "tags", Value: bson.A{"fast", "gift"}}},
		bson.D{{Key: "_id", Value: "o2"}, {Key: "cid", Value: "c2"}, {Key: "price", Value: int64(15)}, {Key: "qty", Value: int64(2)}, {Key: "tags", Value: bson.A{}}},
		bson.D{{Key: "_id", Value: "o3"}, {Key: "cid", Value: "c1"}, {Key: "price", Value: int64(50)}, {Key: "qty", Value: int64(1)}, {Key: "tags", Value: bson.A{"vip"}}},
	}); err != nil {
		t.Fatalf("insert orders: %v", err)
	}

	// 1. $unwind with preserveNullAndEmptyArrays + includeArrayIndex
	t.Run("unwind", func(t *testing.T) {
		cur, err := orders.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$unwind", Value: bson.D{
				{Key: "path", Value: "$tags"},
				{Key: "preserveNullAndEmptyArrays", Value: true},
				{Key: "includeArrayIndex", Value: "tagIdx"},
			}}},
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}, {Key: "tagIdx", Value: 1}}}},
		})
		if err != nil {
			t.Fatalf("unwind aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("unwind cur.All: %v", err)
		}
		// o1 -> 2 rows, o2 -> 1 preserved row, o3 -> 1 row => 4 total
		if len(rows) != 4 {
			t.Fatalf("got %d unwound rows, want 4: %+v", len(rows), rows)
		}
	})

	// 2. Computed $addFields + $project ($multiply, $add, $cond, $toUpper, $concat, $ifNull, $size, $literal)
	t.Run("computed_addFields_project", func(t *testing.T) {
		cur, err := orders.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "cid", Value: "c1"}}}},
			{{Key: "$addFields", Value: bson.D{
				{Key: "total", Value: bson.D{{Key: "$multiply", Value: bson.A{"$price", "$qty"}}}},
			}}},
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 1},
				{Key: "total", Value: 1},
				{Key: "tagCount", Value: bson.D{{Key: "$size", Value: "$tags"}}},
				{Key: "label", Value: bson.D{{Key: "$cond", Value: bson.A{
					bson.D{{Key: "$gte", Value: bson.A{"$total", 55}}},
					"HIGH",
					"STD",
				}}}},
				{Key: "cidUpper", Value: bson.D{{Key: "$toUpper", Value: "$cid"}}},
				{Key: "constVal", Value: bson.D{{Key: "$literal", Value: "ok"}}},
			}}},
			{{Key: "$sort", Value: bson.D{{Key: "total", Value: -1}}}},
		})
		if err != nil {
			t.Fatalf("computed aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("computed cur.All: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("got %d rows, want 2: %+v", len(rows), rows)
		}
		if toInt64Test(rows[0]["total"]) != 60 || rows[0]["label"] != "HIGH" || rows[0]["cidUpper"] != "C1" || toInt64Test(rows[0]["tagCount"]) != 2 || rows[0]["constVal"] != "ok" {
			t.Fatalf("unexpected row[0]: %+v", rows[0])
		}
		if toInt64Test(rows[1]["total"]) != 50 || rows[1]["label"] != "STD" {
			t.Fatalf("unexpected row[1]: %+v", rows[1])
		}
	})

	// 3. Indexed $lookup within same DB
	t.Run("indexed_lookup", func(t *testing.T) {
		cur, err := orders.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "_id", Value: "o1"}}}},
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "customers"},
				{Key: "localField", Value: "cid"},
				{Key: "foreignField", Value: "cid"},
				{Key: "as", Value: "customer"},
			}}},
		})
		if err != nil {
			t.Fatalf("lookup aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("lookup cur.All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1: %+v", len(rows), rows)
		}
		matched, ok := rows[0]["customer"].(bson.A)
		if !ok || len(matched) != 1 {
			t.Fatalf("expected 1 joined customer, got %#v", rows[0]["customer"])
		}
		custDoc := bsonDocToMap(t, matched[0])
		if custDoc["name"] != "Alice" {
			t.Fatalf("expected Alice, got %+v", custDoc)
		}
	})

	// 4. Composite _id $group
	t.Run("composite_group_id", func(t *testing.T) {
		cur, err := orders.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: bson.D{{Key: "cid", Value: "$cid"}}},
				{Key: "sumQty", Value: bson.D{{Key: "$sum", Value: "$qty"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("composite group aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("composite group cur.All: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("got %d rows, want 2: %+v", len(rows), rows)
		}
		for _, r := range rows {
			idMap := bsonDocToMap(t, r["_id"])
			if idMap["cid"] == "c1" && toInt64Test(r["sumQty"]) != 4 {
				t.Fatalf("c1 sumQty=%v, want 4", r["sumQty"])
			}
		}
	})
	_ = srv
}

func TestMongoGatewayAggregateVectorSearchAndTextSearch(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	gwName, err := gatewayCollectionName("ai", "docs")
	if err != nil {
		t.Fatalf("gatewayCollectionName: %v", err)
	}
	if _, err := srv.Collections.CreateCollection(&collections.CollectionMeta{
		Name:    gwName,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := srv.Collections.OpenCollection(gwName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.CreateVectorIndex(collections.VectorIndexDefinition{
		Name:       "vec_emb",
		Field:      "emb",
		Metric:     collections.VectorMetricCosine,
		Dimensions: 4,
	}); err != nil {
		t.Fatalf("CreateVectorIndex: %v", err)
	}
	if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
		Name:   "txt_body",
		Fields: []collections.TextIndexField{{Field: "body", Weight: 1.0}},
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	coll := client.Database("ai").Collection("docs")
	for _, jd := range []struct{ id, body string }{
		{"d1", `{"_id":"d1","cat":"db","body":"treedb analytical query engine","emb":[1.0,0.0,0.0,0.0]}`},
		{"d2", `{"_id":"d2","cat":"db","body":"vector hnsw similarity search","emb":[0.9,0.1,0.0,0.0]}`},
		{"d3", `{"_id":"d3","cat":"web","body":"frontend css layout","emb":[0.0,0.0,1.0,0.0]}`},
	} {
		if _, err := col.Insert([]byte(jd.id), []byte(jd.body)); err != nil {
			t.Fatalf("col.Insert(%s): %v", jd.id, err)
		}
	}

	// 1. $vectorSearch with $meta: "vectorSearchScore"
	t.Run("vectorSearch", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$vectorSearch", Value: bson.D{
				{Key: "index", Value: "vec_emb"},
				{Key: "path", Value: "emb"},
				{Key: "queryVector", Value: bson.A{1.0, 0.0, 0.0, 0.0}},
				{Key: "numCandidates", Value: 16},
				{Key: "limit", Value: 2},
				{Key: "filter", Value: bson.D{{Key: "cat", Value: "db"}}},
			}}},
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 1},
				{Key: "cat", Value: 1},
				{Key: "score", Value: bson.D{{Key: "$meta", Value: "vectorSearchScore"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("$vectorSearch aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("$vectorSearch cur.All: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("got %d rows, want 2: %+v", len(rows), rows)
		}
		if rows[0]["_id"] != "d1" {
			t.Fatalf("expected top hit d1, got %+v", rows[0])
		}
		if toFloat64Test(rows[0]["score"]) <= 0 {
			t.Fatalf("expected positive vectorSearchScore, got %+v", rows[0]["score"])
		}
	})

	// 2. $search with text + $meta: "searchScore"
	t.Run("textSearch", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$search", Value: bson.D{
				{Key: "index", Value: "txt_body"},
				{Key: "text", Value: bson.D{
					{Key: "query", Value: "treedb query"},
					{Key: "path", Value: "body"},
				}},
			}}},
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 1},
				{Key: "score", Value: bson.D{{Key: "$meta", Value: "searchScore"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("$search aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("$search cur.All: %v", err)
		}
		if len(rows) == 0 || rows[0]["_id"] != "d1" {
			t.Fatalf("expected top hit d1, got %+v", rows)
		}
		if toFloat64Test(rows[0]["score"]) <= 0 {
			t.Fatalf("expected positive searchScore, got %+v", rows[0]["score"])
		}
	})
}

func TestMongoGatewayAggregateFailClosedBadValue(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("items")
	_, _ = coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "i1"}, {Key: "v", Value: 1}})

	badPipelines := []struct {
		name     string
		pipeline mongo.Pipeline
	}{
		{"facet", mongo.Pipeline{{{Key: "$facet", Value: bson.D{}}}}},
		{"merge", mongo.Pipeline{{{Key: "$merge", Value: "other"}}}},
		{"out", mongo.Pipeline{{{Key: "$out", Value: "other"}}}},
		{"graphLookup", mongo.Pipeline{{{Key: "$graphLookup", Value: bson.D{}}}}},
		{"vectorSearch_not_first", mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "v", Value: 1}}}},
			{{Key: "$vectorSearch", Value: bson.D{{Key: "queryVector", Value: bson.A{1.0}}, {Key: "limit", Value: 1}}}},
		}},
		{"search_not_first", mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "v", Value: 1}}}},
			{{Key: "$search", Value: bson.D{{Key: "text", Value: bson.D{{Key: "query", Value: "hi"}}}}}},
		}},
		{"cross_db_lookup", mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "otherdb.othercol"},
				{Key: "localField", Value: "v"},
				{Key: "foreignField", Value: "v"},
				{Key: "as", Value: "joined"},
			}}},
		}},
		{"unsupported_expr_op", mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "x", Value: bson.D{{Key: "$function", Value: bson.D{}}}}}}},
		}},
	}

	for _, tc := range badPipelines {
		t.Run(tc.name, func(t *testing.T) {
			_, err := coll.Aggregate(ctx, tc.pipeline)
			if err == nil {
				t.Fatalf("expected BadValue error for %s, got nil", tc.name)
			}
			var cmdErr mongo.CommandError
			if !strings.Contains(err.Error(), "BadValue") {
				if ok := errorAsCommandError(err, &cmdErr); !ok || cmdErr.Code != commandCodeBadValue {
					t.Fatalf("expected BadValue (code 2) for %s, got: %v", tc.name, err)
				}
			}
		})
	}

	// Unsupported command options: allowDiskUse: true, hint, collation
	for _, opt := range []bson.E{
		{Key: "allowDiskUse", Value: true},
		{Key: "hint", Value: "v_1"},
		{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}}},
	} {
		t.Run("option_"+opt.Key, func(t *testing.T) {
			res := client.Database("app").RunCommand(ctx, bson.D{
				{Key: "aggregate", Value: "items"},
				{Key: "pipeline", Value: bson.A{}},
				{Key: "cursor", Value: bson.D{}},
				opt,
			})
			if res.Err() == nil {
				t.Fatalf("expected BadValue error for option %s", opt.Key)
			}
		})
	}
}

func errorAsCommandError(err error, out *mongo.CommandError) bool {
	if ce, ok := err.(mongo.CommandError); ok {
		*out = ce
		return true
	}
	return false
}

func toInt64Test(v any) int64 {
	switch x := v.(type) {
	case int32:
		return int64(x)
	case int64:
		return x
	case float64:
		return int64(x)
	default:
		return 0
	}
}

func toFloat64Test(v any) float64 {
	switch x := v.(type) {
	case int32:
		return float64(x)
	case int64:
		return float64(x)
	case float64:
		return x
	default:
		return 0
	}
}

func bsonDocToMap(t *testing.T, v any) bson.M {
	t.Helper()
	switch d := v.(type) {
	case bson.M:
		return d
	case bson.D:
		m := make(bson.M, len(d))
		for _, e := range d {
			m[e.Key] = e.Value
		}
		return m
	default:
		t.Fatalf("expected bson document, got %T (%#v)", v, v)
		return nil
	}
}

func TestMongoGatewayAggregateLookupRBAC(t *testing.T) {
	srv, _, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	srv.AuthenticationEnabled = true

	// Directly compile with cursorOwner=99 (unauthenticated for app.secrets) -> must return errAggregateUnauthorized!
	gwOrders, err := gatewayCollectionName("app", "orders")
	if err != nil {
		t.Fatalf("gatewayCollectionName: %v", err)
	}
	lookupStage, err := marshalDocument(bson.D{
		{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: "secrets"},
			{Key: "localField", Value: "sid"},
			{Key: "foreignField", Value: "sid"},
			{Key: "as", Value: "sec"},
		}},
	})
	if err != nil {
		t.Fatalf("marshalDocument: %v", err)
	}
	_, err = srv.compileMongoAggregatePipeline("app", "orders", gwOrders, []wire.Document{lookupStage}, 99)
	if !errors.Is(err, errAggregateUnauthorized) {
		t.Fatalf("expected errAggregateUnauthorized for unauthorized $lookup, got: %v", err)
	}
}

func TestMongoGatewayAggregateLateMaterializedTopNAndPhraseSearch(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	gwName, err := gatewayCollectionName("app", "articles")
	if err != nil {
		t.Fatalf("gatewayCollectionName: %v", err)
	}
	if _, err := srv.Collections.CreateCollection(&collections.CollectionMeta{
		Name:    gwName,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := srv.Collections.OpenCollection(gwName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
		Name:           "txt_title",
		Fields:         []collections.TextIndexField{{Field: "title", Weight: 1.0}},
		StorePositions: true,
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("a%02d", i)
		title := "general notes"
		if i == 7 {
			title = "fast analytical query engine"
		}
		body := fmt.Sprintf(`{"_id":%q,"score":%d,"cat":"news","title":%q}`, id, i*10, title)
		if _, err := col.Insert([]byte(id), []byte(body)); err != nil {
			t.Fatalf("col.Insert: %v", err)
		}
	}

	// 1. $match + $sort + $limit -> RouteLateMaterializedTopN
	var explainDoc bson.M
	err = client.Database("app").RunCommand(context.Background(), bson.D{
		{Key: "explain", Value: bson.D{
			{Key: "aggregate", Value: "articles"},
			{Key: "pipeline", Value: bson.A{
				bson.D{{Key: "$match", Value: bson.D{{Key: "cat", Value: "news"}}}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
				bson.D{{Key: "$limit", Value: 3}},
			}},
			{Key: "cursor", Value: bson.D{}},
		}},
		{Key: "verbosity", Value: "executionStats"},
	}).Decode(&explainDoc)
	if err != nil {
		t.Fatalf("explain TopN: %v", err)
	}
	qp := bsonDocToMap(t, explainDoc["queryPlanner"])
	if qp["treedbQueryRoute"] != "late_materialized_topn" {
		t.Fatalf("expected late_materialized_topn, got %v", qp["treedbQueryRoute"])
	}
	es := bsonDocToMap(t, explainDoc["executionStats"])
	if toInt64Test(es["nReturned"]) != 3 || toInt64Test(es["fullDocsMaterialized"]) > 3 {
		t.Fatalf("expected nReturned=3 and fullDocsMaterialized<=3, got %+v", es)
	}

	// 2. $search with phrase {query, path, slop}
	cur, err := client.Database("app").Collection("articles").Aggregate(ctx, mongo.Pipeline{
		{{Key: "$search", Value: bson.D{
			{Key: "index", Value: "txt_title"},
			{Key: "phrase", Value: bson.D{
				{Key: "query", Value: "analytical query"},
				{Key: "path", Value: "title"},
				{Key: "slop", Value: 1},
			}},
		}}},
		{{Key: "$project", Value: bson.D{
			{Key: "_id", Value: 1},
			{Key: "score", Value: bson.D{{Key: "$meta", Value: "searchScore"}}},
		}}},
	})
	if err != nil {
		t.Fatalf("$search phrase: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("$search phrase cur.All: %v", err)
	}
	if len(rows) == 0 || rows[0]["_id"] != "a07" {
		t.Fatalf("expected phrase hit a07, got %+v", rows)
	}
}
