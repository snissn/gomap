package mongogateway

import (
	"bytes"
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
	"github.com/snissn/gomap/TreeDB/query"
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

	if _, err := col.CreateIndex(collections.IndexDefinition{
		Name:      "idx_cat",
		Field:     "cat",
		ValueType: collections.IndexValueString,
	}); err != nil {
		t.Fatalf("CreateIndex(cat): %v", err)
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
	srv := &Server{AuthenticationEnabled: true}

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

func TestMongoGatewayAggregateQueryIR_P02_MonotonicStageOrder(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("p02")
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "a", Value: int32(1)}, {Key: "tags", Value: bson.A{"x"}}}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}
	gwName, err := gatewayCollectionName("app", "p02")
	if err != nil {
		t.Fatalf("gatewayCollectionName: %v", err)
	}

	disallowed := []struct {
		name     string
		pipeline []bson.D
		liveCmd  bool
	}{
		{"match_after_unwind", []bson.D{{{Key: "$unwind", Value: "$tags"}}, {{Key: "$match", Value: bson.D{{Key: "a", Value: 1}}}}}, true},
		{"match_after_lookup", []bson.D{{{Key: "$lookup", Value: bson.D{{Key: "from", Value: "p02"}, {Key: "localField", Value: "a"}, {Key: "foreignField", Value: "a"}, {Key: "as", Value: "joined"}}}}, {{Key: "$match", Value: bson.D{{Key: "a", Value: 1}}}}}, true},
		{"match_after_addFields", []bson.D{{{Key: "$addFields", Value: bson.D{{Key: "b", Value: 2}}}}, {{Key: "$match", Value: bson.D{{Key: "b", Value: 2}}}}}, true},
		{"match_after_set", []bson.D{{{Key: "$set", Value: bson.D{{Key: "b", Value: 2}}}}, {{Key: "$match", Value: bson.D{{Key: "b", Value: 2}}}}}, true},
		{"match_after_project", []bson.D{{{Key: "$project", Value: bson.D{{Key: "b", Value: "$a"}}}}, {{Key: "$match", Value: bson.D{{Key: "b", Value: 1}}}}}, true},
		{"match_after_skip", []bson.D{{{Key: "$skip", Value: 1}}, {{Key: "$match", Value: bson.D{{Key: "a", Value: 1}}}}}, false},
		{"match_after_limit", []bson.D{{{Key: "$limit", Value: 1}}, {{Key: "$match", Value: bson.D{{Key: "a", Value: 1}}}}}, false},
		{"match_after_sort", []bson.D{{{Key: "$sort", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$match", Value: bson.D{{Key: "a", Value: 1}}}}}, false},
		{"sort_before_group", []bson.D{{{Key: "$sort", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$group", Value: bson.D{{Key: "_id", Value: "$a"}}}}}, true},
		{"skip_before_group", []bson.D{{{Key: "$skip", Value: 1}}, {{Key: "$group", Value: bson.D{{Key: "_id", Value: "$a"}}}}}, true},
		{"limit_before_group", []bson.D{{{Key: "$limit", Value: 1}}, {{Key: "$group", Value: bson.D{{Key: "_id", Value: "$a"}}}}}, true},
		{"sort_before_count", []bson.D{{{Key: "$sort", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$count", Value: "n"}}}, false},
		{"skip_before_count", []bson.D{{{Key: "$skip", Value: 1}}, {{Key: "$count", Value: "n"}}}, false},
		{"limit_before_count", []bson.D{{{Key: "$limit", Value: 1}}, {{Key: "$count", Value: "n"}}}, false},
		{"sort_before_unwind", []bson.D{{{Key: "$sort", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$unwind", Value: "$tags"}}}, true},
		{"skip_before_unwind", []bson.D{{{Key: "$skip", Value: 1}}, {{Key: "$unwind", Value: "$tags"}}}, true},
		{"limit_before_unwind", []bson.D{{{Key: "$limit", Value: 1}}, {{Key: "$unwind", Value: "$tags"}}}, true},
		{"sort_before_lookup", []bson.D{{{Key: "$sort", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$lookup", Value: bson.D{{Key: "from", Value: "p02"}, {Key: "localField", Value: "a"}, {Key: "foreignField", Value: "a"}, {Key: "as", Value: "j"}}}}}, true},
		{"skip_after_limit", []bson.D{{{Key: "$limit", Value: 5}}, {{Key: "$skip", Value: 2}}}, false},
		{"sort_after_limit_skip_live", []bson.D{{{Key: "$sort", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$limit", Value: 5}}, {{Key: "$skip", Value: 2}}}, true},
		{"dup_sort", []bson.D{{{Key: "$sort", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$sort", Value: bson.D{{Key: "a", Value: -1}}}}}, false},
		{"dup_skip", []bson.D{{{Key: "$skip", Value: 1}}, {{Key: "$skip", Value: 2}}}, false},
		{"dup_limit", []bson.D{{{Key: "$limit", Value: 5}}, {{Key: "$limit", Value: 2}}}, false},
		{"dup_project", []bson.D{{{Key: "$project", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$project", Value: bson.D{{Key: "a", Value: 1}}}}}, false},
		{"dup_group", []bson.D{{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$a"}}}}, {{Key: "$group", Value: bson.D{{Key: "_id", Value: nullVal()}}}}}, true},
		{"dup_count", []bson.D{{{Key: "$count", Value: "n1"}}, {{Key: "$count", Value: "n2"}}}, false},
		{"project_before_group", []bson.D{{{Key: "$project", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$group", Value: bson.D{{Key: "_id", Value: "$a"}}}}}, true},
		{"addFields_after_group", []bson.D{{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$a"}}}}, {{Key: "$addFields", Value: bson.D{{Key: "x", Value: 1}}}}}, true},
		{"set_after_group", []bson.D{{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$a"}}}}, {{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}}}}, true},
		{"addFields_after_project", []bson.D{{{Key: "$project", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$addFields", Value: bson.D{{Key: "x", Value: 1}}}}}, true},
		{"set_after_project", []bson.D{{{Key: "$project", Value: bson.D{{Key: "a", Value: 1}}}}, {{Key: "$set", Value: bson.D{{Key: "x", Value: 1}}}}}, true},
	}

	for _, tc := range disallowed {
		t.Run(tc.name, func(t *testing.T) {
			rawPipe := make([]wire.Document, len(tc.pipeline))
			for i, st := range tc.pipeline {
				b, err := marshalDocument(st)
				if err != nil {
					t.Fatalf("marshalDocument: %v", err)
				}
				rawPipe[i] = b
			}
			if _, err := srv.compileMongoAggregatePipeline("app", "p02", gwName, rawPipe, 0); err == nil {
				t.Fatalf("compileMongoAggregatePipeline(%s): expected error, got nil", tc.name)
			}
			if tc.liveCmd {
				_, err := coll.Aggregate(ctx, mongo.Pipeline(tc.pipeline))
				if err == nil {
					t.Fatalf("Aggregate(%s): expected BadValue error, got nil", tc.name)
				}
				var ce mongo.CommandError
				if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
					t.Fatalf("Aggregate(%s): expected BadValue (code %d), got %v", tc.name, commandCodeBadValue, err)
				}
			}
		})
	}
}

func nullVal() any { return nil }

func TestMongoGatewayAggregateQueryIR_P11_PostGroupProjectID(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("emp_p11")
	_, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "e1"}, {Key: "dept", Value: "eng"}, {Key: "loc", Value: "sf"}, {Key: "salary", Value: int32(100)}},
		bson.D{{Key: "_id", Value: "e2"}, {Key: "dept", Value: "eng"}, {Key: "loc", Value: "sf"}, {Key: "salary", Value: int32(200)}},
		bson.D{{Key: "_id", Value: "e3"}, {Key: "dept", Value: "ops"}, {Key: "loc", Value: "ny"}, {Key: "salary", Value: int32(150)}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. groupIDSingle: default _id inclusion
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$dept"}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "total", Value: int32(1)}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("groupIDSingle default _id: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(rows) != 2 || rows[0]["_id"] != "eng" || toInt64Test(rows[0]["total"]) != 300 || rows[1]["_id"] != "ops" || toInt64Test(rows[1]["total"]) != 150 {
		t.Fatalf("groupIDSingle default _id rows=%+v", rows)
	}

	// 2. groupIDSingle: explicit {_id: 0, total: 1}
	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$dept"}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "total", Value: int32(1)}}}},
		{{Key: "$sort", Value: bson.D{{Key: "total", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("groupIDSingle exclude _id: %v", err)
	}
	rows = nil
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(rows) != 2 || toInt64Test(rows[0]["total"]) != 150 || toInt64Test(rows[1]["total"]) != 300 {
		t.Fatalf("groupIDSingle exclude _id rows=%+v", rows)
	}
	for _, r := range rows {
		if _, hasID := r["_id"]; hasID {
			t.Fatalf("expected _id excluded, got %+v", r)
		}
	}

	// 3. groupIDNull: default _id inclusion & {_id: 0, total: 1}
	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "total", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("groupIDNull default _id: %v", err)
	}
	rows = nil
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(rows) != 1 || toInt64Test(rows[0]["total"]) != 450 {
		t.Fatalf("groupIDNull default _id rows=%+v", rows)
	}
	if idVal, hasID := rows[0]["_id"]; !hasID || idVal != nil {
		t.Fatalf("groupIDNull expected _id: nil, got hasID=%v val=%v", hasID, idVal)
	}

	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "total", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("groupIDNull exclude _id: %v", err)
	}
	rows = nil
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(rows) != 1 || toInt64Test(rows[0]["total"]) != 450 {
		t.Fatalf("groupIDNull exclude _id rows=%+v", rows)
	}
	if _, hasID := rows[0]["_id"]; hasID {
		t.Fatalf("groupIDNull expected _id excluded, got %+v", rows[0])
	}

	// 4. groupIDComposite: default _id inclusion & {_id: 0, total: 1}
	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: bson.D{{Key: "dept", Value: "$dept"}, {Key: "loc", Value: "$loc"}}},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}},
		}}},
		{{Key: "$project", Value: bson.D{{Key: "total", Value: int32(1)}}}},
		{{Key: "$sort", Value: bson.D{{Key: "total", Value: int32(-1)}}}},
	})
	if err != nil {
		t.Fatalf("groupIDComposite default _id: %v", err)
	}
	rows = nil
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(rows) != 2 || toInt64Test(rows[0]["total"]) != 300 {
		t.Fatalf("groupIDComposite default _id rows=%+v", rows)
	}
	idMap := bsonDocToMap(t, rows[0]["_id"])
	if idMap["dept"] != "eng" || idMap["loc"] != "sf" {
		t.Fatalf("groupIDComposite expected _id={dept:eng, loc:sf}, got %+v", idMap)
	}

	// 5. groupIDComposite referencing $_id inside a computed expression -> BadValue
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: bson.D{{Key: "dept", Value: "$dept"}}},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}},
		}}},
		{{Key: "$project", Value: bson.D{{Key: "alias", Value: "$_id"}}}},
	})
	if err == nil {
		t.Fatalf("expected BadValue when post-group $project references $_id on composite group")
	}
	var ce mongo.CommandError
	if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
		t.Fatalf("expected BadValue (code %d), got %v", commandCodeBadValue, err)
	}
}

func TestMongoGatewayAggregateQueryIR_P12_UnsupportedBSONTypes(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("p12")
	_, _ = coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "v", Value: int32(1)}})

	d128, _ := bson.ParseDecimal128("12.34")
	unsupported := []struct {
		name string
		val  any
	}{
		{"Decimal128", d128},
		{"Timestamp", bson.Timestamp{T: 1, I: 2}},
		{"MinKey", bson.MinKey{}},
		{"MaxKey", bson.MaxKey{}},
		{"JavaScript", bson.JavaScript("function(){}")},
	}
	for _, tc := range unsupported {
		t.Run(tc.name, func(t *testing.T) {
			_, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$project", Value: bson.D{{Key: "x", Value: bson.D{{Key: "$literal", Value: tc.val}}}}}},
			})
			if err == nil {
				t.Fatalf("expected BadValue for unsupported BSON type %s", tc.name)
			}
			var ce mongo.CommandError
			if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
				t.Fatalf("expected BadValue (code %d) for %s, got %v", commandCodeBadValue, tc.name, err)
			}
		})
	}
}

func TestMongoGatewayAggregateQueryIR_P13_IDRangeRejected(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("p13")
	_, _ = coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "a"}, {Key: "x", Value: int32(1)}})

	for _, op := range []string{"$gt", "$gte", "$lt", "$lte"} {
		t.Run(op, func(t *testing.T) {
			_, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$match", Value: bson.D{{Key: "_id", Value: bson.D{{Key: op, Value: "a"}}}}}},
				{{Key: "$addFields", Value: bson.D{{Key: "y", Value: int32(1)}}}},
			})
			if err == nil {
				t.Fatalf("expected BadValue for _id range %s in QueryIR", op)
			}
			var ce mongo.CommandError
			if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
				t.Fatalf("expected BadValue (code %d) for _id %s, got %v", commandCodeBadValue, op, err)
			}
		})
	}
}

func TestMongoGatewayAggregateQueryIR_P14_DottedOutputFieldsRejected(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("p14")
	_, _ = coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "x", Value: int32(1)}})

	cases := []struct {
		name     string
		pipeline mongo.Pipeline
	}{
		{"project_dotted_excl", mongo.Pipeline{{{Key: "$addFields", Value: bson.D{{Key: "y", Value: 1}}}}, {{Key: "$project", Value: bson.D{{Key: "user.password", Value: 0}}}}}},
		{"project_dotted_incl", mongo.Pipeline{{{Key: "$addFields", Value: bson.D{{Key: "y", Value: 1}}}}, {{Key: "$project", Value: bson.D{{Key: "user.name", Value: 1}}}}}},
		{"project_dotted_expr", mongo.Pipeline{{{Key: "$project", Value: bson.D{{Key: "a.b", Value: bson.D{{Key: "$add", Value: bson.A{"$x", 1}}}}}}}}},
		{"addFields_dotted", mongo.Pipeline{{{Key: "$addFields", Value: bson.D{{Key: "a.b", Value: 1}}}}}},
		{"set_dotted", mongo.Pipeline{{{Key: "$set", Value: bson.D{{Key: "a.b", Value: 1}}}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := coll.Aggregate(ctx, tc.pipeline)
			if err == nil {
				t.Fatalf("expected BadValue for %s", tc.name)
			}
			var ce mongo.CommandError
			if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
				t.Fatalf("expected BadValue (code %d) for %s, got %v", commandCodeBadValue, tc.name, err)
			}
		})
	}
}

func TestMongoGatewayAggregateQueryIR_P16_VectorAndTextSearchValidation(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	gwName, err := gatewayCollectionName("app", "p16_docs")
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
		Name:       "vec_idx",
		Field:      "embedding",
		Dimensions: 2,
		Metric:     collections.VectorMetricCosine,
	}); err != nil {
		t.Fatalf("CreateVectorIndex: %v", err)
	}
	if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
		Name:   "txt_idx",
		Fields: []collections.TextIndexField{{Field: "title", Weight: 1.0}},
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	coll := client.Database("app").Collection("p16_docs")
	_, err = coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "d1"},
		{Key: "title", Value: "hello world"},
		{Key: "cat", Value: "db"},
		{Key: "embedding", Value: bson.A{1.0, 0.0}},
	})
	if err != nil {
		t.Fatalf("InsertOne: %v", err)
	}

	// 1. $vectorSearch exact: true -> BadValue
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$vectorSearch", Value: bson.D{
			{Key: "index", Value: "vec_idx"},
			{Key: "path", Value: "embedding"},
			{Key: "queryVector", Value: bson.A{1.0, 0.0}},
			{Key: "limit", Value: int32(2)},
			{Key: "exact", Value: true},
		}}},
	})
	var ce mongo.CommandError
	if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
		t.Fatalf("expected BadValue for $vectorSearch exact:true, got %v", err)
	}

	// 2. $vectorSearch mismatched path -> BadValue
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$vectorSearch", Value: bson.D{
			{Key: "index", Value: "vec_idx"},
			{Key: "path", Value: "wrong_field"},
			{Key: "queryVector", Value: bson.A{1.0, 0.0}},
			{Key: "limit", Value: int32(2)},
		}}},
	})
	if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
		t.Fatalf("expected BadValue for $vectorSearch mismatched path, got %v", err)
	}

	// 3. $search compound.must duplicate text -> BadValue
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$search", Value: bson.D{
			{Key: "index", Value: "txt_idx"},
			{Key: "compound", Value: bson.D{
				{Key: "must", Value: bson.A{
					bson.D{{Key: "text", Value: bson.D{{Key: "query", Value: "hello"}}}},
					bson.D{{Key: "text", Value: bson.D{{Key: "query", Value: "world"}}}},
				}},
			}},
		}}},
	})
	if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
		t.Fatalf("expected BadValue for duplicate text in compound.must, got %v", err)
	}

	// 4. $search compound.must duplicate phrase -> BadValue
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$search", Value: bson.D{
			{Key: "index", Value: "txt_idx"},
			{Key: "compound", Value: bson.D{
				{Key: "must", Value: bson.A{
					bson.D{{Key: "phrase", Value: bson.D{{Key: "query", Value: "hello"}}}},
					bson.D{{Key: "phrase", Value: bson.D{{Key: "query", Value: "world"}}}},
				}},
			}},
		}}},
	})
	if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
		t.Fatalf("expected BadValue for duplicate phrase in compound.must, got %v", err)
	}

	// 5. $search compound.must mixed operator + filter subdoc -> BadValue
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$search", Value: bson.D{
			{Key: "index", Value: "txt_idx"},
			{Key: "compound", Value: bson.D{
				{Key: "must", Value: bson.A{
					bson.D{
						{Key: "text", Value: bson.D{{Key: "query", Value: "hello"}}},
						{Key: "cat", Value: "db"},
					},
				}},
			}},
		}}},
	})
	if !errors.As(err, &ce) || ce.Code != commandCodeBadValue {
		t.Fatalf("expected BadValue for mixed operator+filter in compound.must, got %v", err)
	}
}

func TestMongoGatewayAggregateQueryIR_P21_GlobalGroupEmptyAndSidecar(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithProfile(t, treedb.ProfileDurable, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	gwName, err := gatewayCollectionName("app", "p21_metrics")
	if err != nil {
		t.Fatalf("gatewayCollectionName: %v", err)
	}
	var sidecarOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"column_store": {
			"enabled": true,
			"retained_payload": "full",
			"retained_payload_encoding": "json",
			"columns": [
				{"name": "dept", "path": "dept", "value_type": "string"},
				{"name": "val", "path": "val", "value_type": "int64"}
			]
		}
	}`), &sidecarOpts); err != nil {
		t.Fatalf("json.Unmarshal sidecarOpts: %v", err)
	}
	if _, err := srv.Collections.CreateCollection(&collections.CollectionMeta{
		Name:    gwName,
		Options: sidecarOpts,
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	col, err := srv.Collections.OpenCollection(gwName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for _, jd := range []struct{ id, body string }{
		{"m1", `{"_id":"m1","dept":"eng","val":10}`},
		{"m2", `{"_id":"m2","dept":"eng","val":20}`},
		{"m3", `{"_id":"m3","dept":"ops","val":30}`},
	} {
		if _, err := col.Insert([]byte(jd.id), []byte(jd.body)); err != nil {
			t.Fatalf("col.Insert %s: %v", jd.id, err)
		}
	}
	coll := client.Database("app").Collection("p21_metrics")

	// 1. $match filters out all rows -> global $group returns 0 docs.
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "dept", Value: "nonexistent"}}}},
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
	})
	if err != nil {
		t.Fatalf("empty global $group: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("expected 0 docs for empty global $group, got %+v", rows)
	}

	// 2. Global $group over collection with column sidecar -> returns 1 doc with exact count.
	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
	})
	if err != nil {
		t.Fatalf("non-empty global $group: %v", err)
	}
	rows = nil
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(rows) != 1 || toInt64Test(rows[0]["n"]) != 3 {
		t.Fatalf("expected 1 doc with n=3, got %+v", rows)
	}
}

func TestMongoGatewayAggregateQueryIR_P23_TemplateV1SizeProjection(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("p23_tmpl")
	_, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "t1"}, {Key: "tags", Value: bson.A{"a", "b", "c"}}},
		bson.D{{Key: "_id", Value: "t2"}, {Key: "tags", Value: bson.A{"x"}}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$project", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$size", Value: "$tags"}}}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate $size on TemplateV1: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(rows) != 2 || toInt64Test(rows[0]["n"]) != 3 || toInt64Test(rows[1]["n"]) != 1 {
		t.Fatalf("TemplateV1 $size rows=%+v want n=(3,1)", rows)
	}
}

func TestMongoGatewayAggregateQueryIR_P26_ErrorMessagesNoShellExpansion(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("p26")
	_, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$unwind", Value: "tags"}},
	})
	if err == nil || !strings.Contains(err.Error(), "must start with '$'") {
		t.Fatalf("expected error containing \"must start with '$'\", got: %v", err)
	}
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$unwind", Value: bson.D{{Key: "path", Value: "tags"}}}},
	})
	if err == nil || !strings.Contains(err.Error(), "must start with '$'") {
		t.Fatalf("expected error containing \"must start with '$'\", got: %v", err)
	}
}

func TestMongoGatewayAggregateQueryIR_PostGroupMatchOnID(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("pg_match_id")
	_, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "1"}, {Key: "dept", Value: "a"}, {Key: "tier", Value: "t1"}, {Key: "salary", Value: int32(100)}},
		bson.D{{Key: "_id", Value: "2"}, {Key: "dept", Value: "b"}, {Key: "tier", Value: "t1"}, {Key: "salary", Value: int32(200)}},
		bson.D{{Key: "_id", Value: "3"}, {Key: "dept", Value: "eng"}, {Key: "tier", Value: "t2"}, {Key: "salary", Value: int32(300)}},
		bson.D{{Key: "_id", Value: "4"}, {Key: "dept", Value: "eng"}, {Key: "tier", Value: "t2"}, {Key: "salary", Value: int32(400)}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. Post-group $match with equality on single-field _id.
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$dept"}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$match", Value: bson.D{{Key: "_id", Value: "eng"}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate post-group $match _id eq: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All eq: %v", err)
	}
	if len(rows) != 1 || rows[0]["_id"] != "eng" || toInt64Test(rows[0]["total"]) != 700 {
		t.Fatalf("post-group $match _id eq rows=%+v want [{_id:eng total:700}]", rows)
	}

	// 2. Post-group $match with range predicate ($gte) on single-field _id.
	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$dept"}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$match", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$gte", Value: "b"}}}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate post-group $match _id $gte: %v", err)
	}
	rows = nil
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("cur.All $gte: %v", err)
	}
	if len(rows) != 2 ||
		rows[0]["_id"] != "b" || toInt64Test(rows[0]["total"]) != 200 ||
		rows[1]["_id"] != "eng" || toInt64Test(rows[1]["total"]) != 700 {
		t.Fatalf("post-group $match _id $gte rows=%+v want [{_id:b total:200} {_id:eng total:700}]", rows)
	}

	// 3. Reject post-group $match on _id when _id: null.
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$match", Value: bson.D{{Key: "_id", Value: nil}}}},
	})
	if err == nil || !strings.Contains(err.Error(), "Mongo gateway post-group $match on _id requires a single-field group _id") {
		t.Fatalf("expected post-group $match on null _id to fail, got: %v", err)
	}

	// 4. Reject post-group $match on _id when composite _id.
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: bson.D{{Key: "dept", Value: "$dept"}, {Key: "tier", Value: "$tier"}}},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}},
		}}},
		{{Key: "$match", Value: bson.D{{Key: "_id.dept", Value: "eng"}}}},
	})
	if err == nil || !strings.Contains(err.Error(), "Mongo gateway post-group $match on _id requires a single-field group _id") {
		t.Fatalf("expected post-group $match on composite _id to fail, got: %v", err)
	}
}

func TestMongoGatewayAggregateQueryIR_PostGroupProjectNonSingleID(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("pg_proj_nonsingle")
	_, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "1"}, {Key: "dept", Value: "eng"}, {Key: "tier", Value: "t1"}, {Key: "salary", Value: int32(100)}},
		bson.D{{Key: "_id", Value: "2"}, {Key: "dept", Value: "eng"}, {Key: "tier", Value: "t1"}, {Key: "salary", Value: int32(250)}},
		bson.D{{Key: "_id", Value: "3"}, {Key: "dept", Value: "ops"}, {Key: "tier", Value: "t2"}, {Key: "salary", Value: int32(150)}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// Case A: Computed _id on groupIDNull ({_id: "$total"}) -> single _id key, no duplicate _id.
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: "$total"}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate Case A: %v", err)
	}
	var rawRows []bson.Raw
	if err := cur.All(ctx, &rawRows); err != nil {
		t.Fatalf("cur.All Case A: %v", err)
	}
	if len(rawRows) != 1 {
		t.Fatalf("Case A expected 1 row, got %d", len(rawRows))
	}
	elems, err := rawRows[0].Elements()
	if err != nil {
		t.Fatalf("Case A Elements: %v", err)
	}
	if len(elems) != 1 || elems[0].Key() != "_id" {
		t.Fatalf("Case A expected single _id element without duplicate, got %v", rawRows[0])
	}
	var docA bson.M
	if err := bson.Unmarshal(rawRows[0], &docA); err != nil {
		t.Fatalf("Case A Unmarshal: %v", err)
	}
	if toInt64Test(docA["_id"]) != 500 {
		t.Fatalf("Case A expected _id=500, got %+v", docA)
	}

	// Case B1: Plain {_id: 1} on groupIDNull -> emits ONLY _id: null, no leaked accumulators.
	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate Case B1: %v", err)
	}
	rawRows = nil
	if err := cur.All(ctx, &rawRows); err != nil {
		t.Fatalf("cur.All Case B1: %v", err)
	}
	if len(rawRows) != 1 {
		t.Fatalf("Case B1 expected 1 row, got %d", len(rawRows))
	}
	elems, err = rawRows[0].Elements()
	if err != nil {
		t.Fatalf("Case B1 Elements: %v", err)
	}
	if len(elems) != 1 || elems[0].Key() != "_id" || elems[0].Value().Type != bson.TypeNull {
		t.Fatalf("Case B1 expected ONLY _id: null, got %v", rawRows[0])
	}

	// Case B2: Plain {_id: 1} on groupIDComposite -> emits ONLY _id: {dept, tier}, no leaked accumulators.
	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: bson.D{{Key: "dept", Value: "$dept"}, {Key: "tier", Value: "$tier"}}},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}},
		}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate Case B2: %v", err)
	}
	rawRows = nil
	if err := cur.All(ctx, &rawRows); err != nil {
		t.Fatalf("cur.All Case B2: %v", err)
	}
	if len(rawRows) != 2 {
		t.Fatalf("Case B2 expected 2 rows, got %d", len(rawRows))
	}
	seen := map[string]bool{}
	for _, rr := range rawRows {
		es, err := rr.Elements()
		if err != nil {
			t.Fatalf("Case B2 Elements: %v", err)
		}
		if len(es) != 1 || es[0].Key() != "_id" {
			t.Fatalf("Case B2 expected ONLY _id element, got %v", rr)
		}
		var m bson.M
		if err := bson.Unmarshal(rr, &m); err != nil {
			t.Fatalf("Case B2 Unmarshal: %v", err)
		}
		idDoc := bsonDocToMap(t, m["_id"])
		seen[fmt.Sprintf("%v/%v", idDoc["dept"], idDoc["tier"])] = true
	}
	if !seen["eng/t1"] || !seen["ops/t2"] {
		t.Fatalf("Case B2 unexpected composite _id set: %+v", seen)
	}
}

func TestMongoGatewayAggregateQueryIR_RejectProjectAfterCount(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("reject_proj_count")
	_, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "a", Value: int32(1)}})
	if err != nil {
		t.Fatalf("InsertOne: %v", err)
	}

	// Live Query IR path: computed $project after $count returns BadValue.
	_, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$count", Value: "total"}},
		{{Key: "$project", Value: bson.D{{Key: "t", Value: "$total"}}}},
	})
	if err == nil || !strings.Contains(err.Error(), "Mongo gateway aggregate $project after $count is not supported") {
		t.Fatalf("expected computed $project after $count to fail, got: %v", err)
	}

	// Direct compiler path: plain inclusion $project after $count also fails closed.
	gwName, err := gatewayCollectionName("app", "reject_proj_count")
	if err != nil {
		t.Fatalf("gatewayCollectionName: %v", err)
	}
	s1, err := marshalDocument(bson.D{{Key: "$count", Value: "total"}})
	if err != nil {
		t.Fatalf("marshalDocument s1: %v", err)
	}
	s2, err := marshalDocument(bson.D{{Key: "$project", Value: bson.D{{Key: "total", Value: int32(1)}}}})
	if err != nil {
		t.Fatalf("marshalDocument s2: %v", err)
	}
	_, err = srv.compileMongoAggregatePipeline("app", "reject_proj_count", gwName, []wire.Document{s1, s2}, 0)
	if err == nil || !strings.Contains(err.Error(), "Mongo gateway aggregate $project after $count is not supported") {
		t.Fatalf("expected compileMongoAggregatePipeline $project after $count to fail, got: %v", err)
	}
}

func TestMongoGatewayAggregateQueryIR_PostGroupExclusionNonSingleID(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("app").Collection("emp_excl")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "e1"}, {Key: "dept", Value: "eng"}, {Key: "salary", Value: int32(200)}},
		bson.D{{Key: "_id", Value: "e2"}, {Key: "dept", Value: "eng"}, {Key: "salary", Value: int32(300)}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// Case 1: {$project: {n: 0}} after {$group: {_id: null, total: {$sum: "$salary"}, n: {$sum: 1}}}
	cur1, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: nil},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}},
			{Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
		}}},
		{{Key: "$project", Value: bson.D{{Key: "n", Value: int32(0)}}}},
	})
	if err != nil {
		t.Fatalf("Case 1 Aggregate: %v", err)
	}
	var rows1 []bson.Raw
	if err := cur1.All(ctx, &rows1); err != nil {
		t.Fatalf("Case 1 All: %v", err)
	}
	if len(rows1) != 1 {
		t.Fatalf("Case 1 len=%d, want 1", len(rows1))
	}
	if rows1[0].Lookup("total").IsZero() {
		t.Fatalf("Case 1 missing total in %v", rows1[0])
	}
	if !rows1[0].Lookup("n").IsZero() {
		t.Fatalf("Case 1 leaked excluded field n in %v", rows1[0])
	}

	// Case 2: {$project: {_id: 0}} after {$group: {_id: null, total: {$sum: "$salary"}}}
	cur2, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: nil},
			{Key: "total", Value: bson.D{{Key: "$sum", Value: "$salary"}}},
		}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}}}},
	})
	if err != nil {
		t.Fatalf("Case 2 Aggregate: %v", err)
	}
	var rows2 []bson.Raw
	if err := cur2.All(ctx, &rows2); err != nil {
		t.Fatalf("Case 2 All: %v", err)
	}
	if len(rows2) != 1 {
		t.Fatalf("Case 2 len=%d, want 1", len(rows2))
	}
	if rows2[0].Lookup("total").IsZero() {
		t.Fatalf("Case 2 missing total in %v", rows2[0])
	}
	if !rows2[0].Lookup("_id").IsZero() {
		t.Fatalf("Case 2 leaked excluded _id in %v", rows2[0])
	}
}

func TestMongoGatewayAggregateReviewFixesRound1(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r1agg").Collection("docs")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "doc1"}, {Key: "x", Value: int32(1)}, {Key: "score", Value: int32(1)}, {Key: "a", Value: bson.A{int32(1), int32(2)}}},
		bson.D{{Key: "_id", Value: "doc2"}, {Key: "x", Value: int32(2)}, {Key: "score", Value: int32(2)}, {Key: "a", Value: bson.A{int32(3)}}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. Single $set stage evaluates fields simultaneously against the same input row.
	t.Run("SetStageSimultaneousEval", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "_id", Value: "doc1"}}}},
			{{Key: "$set", Value: bson.D{{Key: "x", Value: int32(10)}, {Key: "y", Value: "$x"}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || toInt64Test(rows[0]["x"]) != 10 || toInt64Test(rows[0]["y"]) != 1 {
			t.Fatalf("got %+v, want x=10 y=1", rows)
		}
	})

	// 2. Reject $unwind after $set.
	t.Run("RejectUnwindAfterSet", func(t *testing.T) {
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "a", Value: bson.A{int32(9), int32(8)}}}}},
			{{Key: "$unwind", Value: "$a"}},
		}); err == nil {
			t.Fatalf("expected error for $unwind after $set")
		}
	})

	// 3. Preserve explicitly computed string and null _id projections.
	t.Run("PreserveComputedIDProjection", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "_id", Value: "doc1"}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$literal", Value: "replacement"}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["_id"] != "replacement" {
			t.Fatalf("got %+v, want _id=replacement", rows)
		}
	})

	// 4. Reject $sort after $project on a computed field.
	t.Run("RejectSortOnComputedProjectField", func(t *testing.T) {
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "score", Value: bson.D{{Key: "$multiply", Value: bson.A{"$score", int32(-1)}}}}}}},
			{{Key: "$sort", Value: bson.D{{Key: "score", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for $sort on computed $project field")
		}
	})

	// 5. Preserve [$sort, $limit, $count] legacy pipeline.
	t.Run("SortLimitCountLegacy", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$sort", Value: bson.D{{Key: "score", Value: int32(-1)}}}},
			{{Key: "$limit", Value: int32(1)}},
			{{Key: "$count", Value: "n"}},
		})
		if err != nil {
			t.Fatalf("Aggregate [$sort,$limit,$count]: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || toInt64Test(rows[0]["n"]) != 1 {
			t.Fatalf("got %+v, want n=1", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound2(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r2agg").Collection("docs")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "orig1"}, {Key: "scalar", Value: int32(7)}, {Key: "a", Value: bson.D{{Key: "b", Value: bson.A{int32(1), int32(2)}}}}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	t.Run("RejectDottedUnwind", func(t *testing.T) {
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$unwind", Value: "$a.b"}},
		}); err == nil {
			t.Fatalf("expected error for dotted $unwind path")
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$unwind", Value: bson.D{{Key: "path", Value: "$a.b"}}}},
		}); err == nil {
			t.Fatalf("expected error for dotted $unwind document path")
		}
	})

	t.Run("UnwindPreservesScalar", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$unwind", Value: "$scalar"}},
		})
		if err != nil {
			t.Fatalf("Aggregate $unwind scalar: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || toInt64Test(rows[0]["scalar"]) != 7 {
			t.Fatalf("got %+v, want 1 row with scalar=7", rows)
		}
	})

	t.Run("SetIDThenProjectID", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "_id", Value: "replacement"}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate $set _id + $project _id: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["_id"] != "replacement" {
			t.Fatalf("got %+v, want _id=replacement", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound3(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r3agg").Collection("docs")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "original"}, {Key: "x", Value: int32(1)}, {Key: "a", Value: bson.A{int32(1), int32(2)}}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	t.Run("DecodeStoredIDInExpressions", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "copy", Value: "$_id"}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate project copy: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["copy"] != "original" {
			t.Fatalf("got %+v, want copy=\"original\"", rows)
		}

		cur2, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$_id"}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate group _id: %v", err)
		}
		var rows2 []bson.M
		if err := cur2.All(ctx, &rows2); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows2) != 1 || rows2[0]["_id"] != "original" || toInt64Test(rows2[0]["n"]) != 1 {
			t.Fatalf("got %+v, want _id=\"original\", n=1", rows2)
		}
	})

	t.Run("ArrayElementMatchInQueryIR", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "a", Value: int32(2)}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate array match: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || toInt64Test(rows[0]["z"]) != 1 {
			t.Fatalf("got %+v, want 1 row with z=1", rows)
		}
	})

	t.Run("MatchAllBranchInOrAndNor", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{bson.D{}, bson.D{{Key: "x", Value: int32(99)}}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate $or empty branch: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("$or with {}: got %d rows, want 1", len(rows))
		}

		cur2, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "$nor", Value: bson.A{bson.D{}, bson.D{{Key: "x", Value: int32(99)}}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate $nor empty branch: %v", err)
		}
		var rows2 []bson.M
		if err := cur2.All(ctx, &rows2); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows2) != 0 {
			t.Fatalf("$nor with {}: got %d rows, want 0", len(rows2))
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound4(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	db := client.Database("r4agg")
	docs := db.Collection("docs")
	items := db.Collection("items")

	if _, err := docs.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "a"}, {Key: "keys", Value: bson.A{int32(1), int32(2)}}},
	}); err != nil {
		t.Fatalf("InsertMany docs: %v", err)
	}
	if _, err := items.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "i1"}, {Key: "key", Value: int32(2)}, {Key: "label", Value: "two"}},
	}); err != nil {
		t.Fatalf("InsertMany items: %v", err)
	}

	t.Run("AggEqDoesNotUseArrayElementMatch", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "eq", Value: bson.D{{Key: "$eq", Value: bson.A{"$keys", int32(2)}}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate $eq: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["eq"] != false {
			t.Fatalf("got %+v, want eq=false", rows)
		}
	})

	t.Run("LookupLocalID", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "docs"},
				{Key: "localField", Value: "_id"},
				{Key: "foreignField", Value: "_id"},
				{Key: "as", Value: "self"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate self-lookup: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		selfArr, _ := rows[0]["self"].(bson.A)
		if len(rows) != 1 || len(selfArr) != 1 {
			t.Fatalf("got %+v, want 1 self-joined doc", rows)
		}
	})

	t.Run("LookupArrayLocalField", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "items"},
				{Key: "localField", Value: "keys"},
				{Key: "foreignField", Value: "key"},
				{Key: "as", Value: "matched"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate array lookup: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		mArr, _ := rows[0]["matched"].(bson.A)
		if len(rows) != 1 || len(mArr) != 1 {
			t.Fatalf("got %+v, want 1 matched item", rows)
		}
	})

	t.Run("RejectDottedLookupAs", func(t *testing.T) {
		if _, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "items"},
				{Key: "localField", Value: "keys"},
				{Key: "foreignField", Value: "key"},
				{Key: "as", Value: "nested.joined"},
			}}},
		}); err == nil {
			t.Fatalf("expected error for dotted $lookup.as")
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound5(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	db := client.Database("r5agg")
	docs := db.Collection("docs")
	items := db.Collection("items")

	ts := bson.DateTime(1700000000000)
	if _, err := docs.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "a"}, {Key: "d", Value: ts}, {Key: "keys", Value: bson.A{int32(2), int32(2)}}},
	}); err != nil {
		t.Fatalf("InsertMany docs: %v", err)
	}
	if _, err := items.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "i1"}, {Key: "key", Value: int32(2)}},
	}); err != nil {
		t.Fatalf("InsertMany items: %v", err)
	}

	t.Run("DeduplicateRepeatedLocalArrayLookup", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "items"},
				{Key: "localField", Value: "keys"},
				{Key: "foreignField", Value: "key"},
				{Key: "as", Value: "matched"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate lookup: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		mArr, _ := rows[0]["matched"].(bson.A)
		if len(rows) != 1 || len(mArr) != 1 {
			t.Fatalf("got %d matches, want 1: %+v", len(mArr), rows)
		}
	})

	t.Run("PreserveBSONDateTime", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "d", Value: int32(1)}, {Key: "copy", Value: "$d"}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate DateTime: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		d1, ok1 := rows[0]["d"].(bson.DateTime)
		d2, ok2 := rows[0]["copy"].(bson.DateTime)
		if !ok1 || !ok2 || d1 != ts || d2 != ts {
			t.Fatalf("got d=%T(%v) copy=%T(%v), want bson.DateTime(%v)", rows[0]["d"], rows[0]["d"], rows[0]["copy"], rows[0]["copy"], ts)
		}
	})

	t.Run("MissingForeignCollectionEmptyLookup", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "does_not_exist"},
				{Key: "localField", Value: "_id"},
				{Key: "foreignField", Value: "ref"},
				{Key: "as", Value: "joined"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate missing foreign lookup: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		jArr, ok := rows[0]["joined"].(bson.A)
		if len(rows) != 1 || !ok || len(jArr) != 0 {
			t.Fatalf("got %+v, want 1 row with empty joined array", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound6(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	db := client.Database("r6agg")
	docs := db.Collection("docs")
	foreign := db.Collection("foreign")

	oid := bson.NewObjectID()
	if _, err := docs.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: oid}, {Key: "k", Value: int32(2)}, {Key: "a", Value: bson.A{}}},
	}); err != nil {
		t.Fatalf("InsertMany docs: %v", err)
	}
	if _, err := foreign.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "f1"}, {Key: "keys", Value: bson.A{int32(1), int32(2)}}},
	}); err != nil {
		t.Fatalf("InsertMany foreign: %v", err)
	}

	// 1. Preserve ObjectID through aggregation $project.
	t.Run("PreserveObjectID", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "copy", Value: "$_id"}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate ObjectID: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		gotOID, ok := rows[0]["copy"].(bson.ObjectID)
		if len(rows) != 1 || !ok || gotOID != oid {
			t.Fatalf("got copy=%T(%v), want bson.ObjectID(%v)", rows[0]["copy"], rows[0]["copy"], oid)
		}
	})

	// 2. Match lookup keys against foreign array elements.
	t.Run("LookupForeignArrayField", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "foreign"},
				{Key: "localField", Value: "k"},
				{Key: "foreignField", Value: "keys"},
				{Key: "as", Value: "matched"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate foreign array lookup: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		mArr, _ := rows[0]["matched"].(bson.A)
		if len(rows) != 1 || len(mArr) != 1 {
			t.Fatalf("got %+v, want 1 matched foreign doc", rows)
		}
	})

	// 3. Preserve missing-field semantics for empty array on $unwind preserveNullAndEmptyArrays: true.
	t.Run("UnwindEmptyArrayOmitsField", func(t *testing.T) {
		cur, err := docs.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$unwind", Value: bson.D{{Key: "path", Value: "$a"}, {Key: "preserveNullAndEmptyArrays", Value: true}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate unwind empty: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		if _, exists := rows[0]["a"]; exists {
			t.Fatalf("expected field 'a' to be omitted for empty array unwind, got %+v", rows[0])
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound7(t *testing.T) {
	// 1. Canonical Extended JSON scalars in JSON and TemplateV1 collections + foreign _id self-lookup.
	for _, tc := range []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"json", collections.DocumentFormatJSON},
		{"template_v1", collections.DocumentFormatTemplateV1},
	} {
		t.Run("ExtJSONAndLookupID_"+tc.name, func(t *testing.T) {
			_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: tc.fmt})
			defer cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			coll := client.Database("r7ext").Collection("nums")
			if _, err := coll.InsertMany(ctx, []any{
				bson.D{{Key: "_id", Value: "n1"}, {Key: "x", Value: int32(1)}},
				bson.D{{Key: "_id", Value: "n2"}, {Key: "x", Value: int32(2)}},
			}); err != nil {
				t.Fatalf("InsertMany: %v", err)
			}

			cur, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$x"}}}}}},
			})
			if err != nil {
				t.Fatalf("Aggregate $sum (%s): %v", tc.name, err)
			}
			var rows []bson.M
			if err := cur.All(ctx, &rows); err != nil {
				t.Fatalf("All: %v", err)
			}
			if len(rows) != 1 || toInt64Test(rows[0]["total"]) != 3 {
				t.Fatalf("%s $sum got %+v, want total=3", tc.name, rows)
			}

			// Self-lookup on _id in non-BSON formats
			cur2, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$match", Value: bson.D{{Key: "_id", Value: "n1"}}}},
				{{Key: "$lookup", Value: bson.D{
					{Key: "from", Value: "nums"},
					{Key: "localField", Value: "_id"},
					{Key: "foreignField", Value: "_id"},
					{Key: "as", Value: "self"},
				}}},
			})
			if err != nil {
				t.Fatalf("Aggregate self-lookup (%s): %v", tc.name, err)
			}
			var rows2 []bson.M
			if err := cur2.All(ctx, &rows2); err != nil {
				t.Fatalf("All: %v", err)
			}
			selfArr, _ := rows2[0]["self"].(bson.A)
			if len(rows2) != 1 || len(selfArr) != 1 {
				t.Fatalf("%s self-lookup got %+v, want 1 match", tc.name, rows2)
			}
		})
	}

	// 2. Reject $project overwriting a preceding $sort key, and enforce Mongo type bracketing on $match ranges.
	t.Run("SortOverwriteRejectAndRangeTypeBracketing", func(t *testing.T) {
		_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		coll := client.Database("r7bson").Collection("docs")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "x", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "x", Value: int32(2)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}

		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$sort", Value: bson.D{{Key: "x", Value: int32(1)}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "x", Value: bson.D{{Key: "$multiply", Value: bson.A{"$x", int32(-1)}}}}}}},
		}); err == nil {
			t.Fatalf("expected error when $project overwrites preceding $sort key")
		}

		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "x", Value: bson.D{{Key: "$lt", Value: "z"}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate range type bracketing: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 0 {
			t.Fatalf("numeric x < \"z\" matched %d docs, want 0", len(rows))
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound8(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r8agg").Collection("docs")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "d1"}, {Key: "x", Value: int32(3)}, {Key: "s", Value: "hi"}, {Key: "arr", Value: bson.A{"foo", "bar"}}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	t.Run("ArrayExpressionEval", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "result", Value: bson.A{"$x", bson.D{{Key: "$add", Value: bson.A{"$x", int32(1)}}}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate array expr: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		res, _ := rows[0]["result"].(bson.A)
		if len(res) != 2 || toInt64Test(res[0]) != 3 || toInt64Test(res[1]) != 4 {
			t.Fatalf("got %+v, want [3 4]", rows)
		}
	})

	t.Run("RegexArrayElementMatch", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "arr", Value: bson.D{{Key: "$regex", Value: "^fo"}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate regex array: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || toInt64Test(rows[0]["z"]) != 1 {
			t.Fatalf("got %+v, want 1 row with z=1", rows)
		}
	})

	t.Run("ConcatNullPropagation", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "result", Value: bson.D{{Key: "$concat", Value: bson.A{"$s", "$missing"}}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate $concat: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["result"] != nil {
			t.Fatalf("got %+v, want result=nil", rows)
		}
	})

	t.Run("MongoTruthinessInCond", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "c1", Value: bson.D{{Key: "$cond", Value: bson.A{"$s", "yes", "no"}}}},
				{Key: "c2", Value: bson.D{{Key: "$cond", Value: bson.A{bson.A{}, "yes", "no"}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate $cond: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["c1"] != "yes" || rows[0]["c2"] != "yes" {
			t.Fatalf("got %+v, want c1=yes c2=yes", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound9(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r9agg").Collection("docs")
	ts := bson.DateTime(1000)
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: bson.NewObjectID()}, {Key: "d", Value: ts}, {Key: "x", Value: int32(2)}, {Key: "y", Value: int32(1)}},
		bson.D{{Key: "_id", Value: bson.NewObjectID()}, {Key: "d", Value: bson.DateTime(2000)}, {Key: "x", Value: int32(1)}, {Key: "y", Value: int32(2)}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. DateTime is distinct from Int64 in Mongo $eq and $match range bracketing.
	t.Run("DateTimeDistinctFromInt64InMongo", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "x", Value: int32(2)}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "eq", Value: bson.D{{Key: "$eq", Value: bson.A{"$d", int64(1000)}}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate DateTime $eq: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["eq"] != false {
			t.Fatalf("got %+v, want eq=false", rows)
		}

		cur2, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "d", Value: bson.D{{Key: "$lt", Value: int64(999999)}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate DateTime range vs int64: %v", err)
		}
		var rows2 []bson.M
		if err := cur2.All(ctx, &rows2); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows2) != 0 {
			t.Fatalf("DateTime < int64 matched %d docs, want 0", len(rows2))
		}
	})

	// 2. Reject $sort on a field removed by preceding $project.
	t.Run("RejectSortOnRemovedProjectField", func(t *testing.T) {
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "y", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for $sort on field removed by preceding $project")
		}
	})

	// 3. Distinct ObjectID and DateTime hashes are non-degenerate.
	t.Run("HashValueObjectIDAndDateTime", func(t *testing.T) {
		h1 := query.HashValue(query.ObjectIDValue(bson.NewObjectID()))
		h2 := query.HashValue(query.ObjectIDValue(bson.NewObjectID()))
		if h1 == 0 && h2 == 0 {
			t.Fatalf("ObjectID hashes should be non-zero")
		}
		if h1 == h2 {
			t.Fatalf("distinct ObjectIDs collided: %d", h1)
		}
		d1 := query.HashValue(query.DateTimeValue(1000))
		d2 := query.HashValue(query.DateTimeValue(2000))
		if d1 == d2 {
			t.Fatalf("distinct DateTimes collided: %d", d1)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound10(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r10agg").Collection("docs")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "d1"}, {Key: "x", Value: int32(1)}},
		bson.D{{Key: "_id", Value: "d2"}, {Key: "x", Value: int32(2)}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	t.Run("ArrayGroupIDExpr", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: bson.A{"$x"}}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate array group _id: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("got %d groups, want 2: %+v", len(rows), rows)
		}
	})

	t.Run("SingleOperandBoolCoercion", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "_id", Value: "d1"}}}},
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "a", Value: bson.D{{Key: "$and", Value: bson.A{"$x"}}}},
				{Key: "o", Value: bson.D{{Key: "$or", Value: bson.A{"$x"}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate single-op bool: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["a"] != true || rows[0]["o"] != true {
			t.Fatalf("got %+v, want a=true o=true", rows)
		}
	})

	t.Run("Int64OverflowPromotesToFloat64", func(t *testing.T) {
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "_id", Value: "d1"}}}},
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "v", Value: bson.D{{Key: "$add", Value: bson.A{int64(9223372036854775807), int64(1)}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate overflow add: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		f, ok := rows[0]["v"].(float64)
		if len(rows) != 1 || !ok || f <= 0 {
			t.Fatalf("got v=%T(%v), want positive float64", rows[0]["v"], rows[0]["v"])
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound11(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Dotted $match path traversing array of embedded documents must match
	//    on the IR path (e.g., followed by $set).
	t.Run("DottedMatchArrayTraversal", func(t *testing.T) {
		coll := client.Database("r11agg").Collection("items")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "items", Value: bson.A{
				bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(2)}},
				bson.D{{Key: "sku", Value: "b"}, {Key: "qty", Value: int32(5)}},
			}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "items", Value: bson.A{
				bson.D{{Key: "sku", Value: "c"}, {Key: "qty", Value: int32(1)}},
			}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "items.sku", Value: "a"}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate dotted array match: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["_id"] != "d1" || rows[0]["z"] != int64(1) {
			t.Fatalf("got %+v, want [d1 with z=1]", rows)
		}
	})

	// 2. $sum over overflowing int64 values must promote to float64 instead of wrapping negative.
	t.Run("OverflowingSumPromotesToFloat64", func(t *testing.T) {
		coll := client.Database("r11agg").Collection("sums")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "s1"}, {Key: "x", Value: int64(math.MaxInt64)}},
			bson.D{{Key: "_id", Value: "s2"}, {Key: "x", Value: int64(1)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: nil},
				{Key: "s", Value: bson.D{{Key: "$sum", Value: "$x"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate overflowing $sum: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		f, ok := rows[0]["s"].(float64)
		if !ok || f <= 0 {
			t.Fatalf("got s=%T(%v), want positive float64", rows[0]["s"], rows[0]["s"])
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound12(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Aggregation field reference traversing array of embedded documents ($items.sku).
	t.Run("ProjectDottedArrayFieldRef", func(t *testing.T) {
		coll := client.Database("r12agg").Collection("items")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "items", Value: bson.A{
				bson.D{{Key: "sku", Value: "a"}},
				bson.D{{Key: "sku", Value: "b"}},
			}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "copy", Value: "$items.sku"}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		arr, ok := rows[0]["copy"].(bson.A)
		if !ok || len(arr) != 2 || arr[0] != "a" || arr[1] != "b" {
			t.Fatalf("got copy=%T(%v), want [a b]", rows[0]["copy"], rows[0]["copy"])
		}
	})

	// 2. Same-stage $set dotted reference reads input snapshot, not replacement object.
	t.Run("SameStageSetDottedSnapshot", func(t *testing.T) {
		coll := client.Database("r12agg").Collection("snap")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "s1"}, {Key: "a", Value: bson.D{{Key: "x", Value: int32(1)}}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{
				{Key: "a", Value: bson.D{{Key: "$literal", Value: bson.D{{Key: "x", Value: int32(2)}}}}},
				{Key: "b", Value: "$a.x"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["b"] != int64(1) {
			t.Fatalf("got %+v, want b=1", rows)
		}
	})

	// 3. Composite group _id member colliding with accumulator name must not be overwritten.
	t.Run("CompositeGroupKeyNoAccumulatorCollision", func(t *testing.T) {
		coll := client.Database("r12agg").Collection("grp")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "g1"}, {Key: "s", Value: nil}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: bson.D{{Key: "n", Value: "$s"}}},
				{Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
			}}},
			{{Key: "$project", Value: bson.D{{Key: "n", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		idDoc, ok := rows[0]["_id"].(bson.D)
		if !ok || len(idDoc) != 1 || idDoc[0].Key != "n" || idDoc[0].Value != nil || rows[0]["n"] != int64(1) {
			t.Fatalf("got %+v, want _id:{n:nil} n:1", rows[0])
		}
	})

	// 4. $toLower and $toUpper convert null to empty string "".
	t.Run("ToLowerToUpperNullToEmptyString", func(t *testing.T) {
		coll := client.Database("r12agg").Collection("case")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "c1"}, {Key: "s", Value: nil}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "lower", Value: bson.D{{Key: "$toLower", Value: "$s"}}},
				{Key: "upper", Value: bson.D{{Key: "$toUpper", Value: "$s"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["lower"] != "" || rows[0]["upper"] != "" {
			t.Fatalf("got %+v, want empty strings", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound13(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. $divide and $mod by zero must return an error, not null.
	t.Run("RejectZeroDivisors", func(t *testing.T) {
		coll := client.Database("r13agg").Collection("arith")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "a1"}, {Key: "x", Value: int32(1)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		for _, op := range []string{"$divide", "$mod"} {
			cur, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$project", Value: bson.D{
					{Key: "v", Value: bson.D{{Key: op, Value: bson.A{"$x", int32(0)}}}},
				}}},
			})
			if err == nil {
				var rows []bson.M
				err = cur.All(ctx, &rows)
			}
			if err == nil {
				t.Fatalf("expected error for %s by zero, got nil", op)
			}
		}
	})

	// 2. $first and $last over missing fields must return null (present key), not omit key.
	t.Run("FirstLastMissingReturnsNull", func(t *testing.T) {
		coll := client.Database("r13agg").Collection("fl")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "f1"}, {Key: "present", Value: int32(1)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: nil},
				{Key: "fv", Value: bson.D{{Key: "$first", Value: "$missing"}}},
				{Key: "lv", Value: bson.D{{Key: "$last", Value: "$missing"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		if v, ok := rows[0]["fv"]; !ok || v != nil {
			t.Fatalf("expected fv: null, got ok=%v v=%v in %+v", ok, v, rows[0])
		}
		if v, ok := rows[0]["lv"]; !ok || v != nil {
			t.Fatalf("expected lv: null, got ok=%v v=%v in %+v", ok, v, rows[0])
		}
	})

	// 3. Descending $sort puts null/missing keys last (after non-null values).
	t.Run("DescendingSortNullsLast", func(t *testing.T) {
		coll := client.Database("r13agg").Collection("sortnull")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "n1"}, {Key: "k", Value: nil}},
			bson.D{{Key: "_id", Value: "b1"}, {Key: "k", Value: "b"}},
			bson.D{{Key: "_id", Value: "a1"}, {Key: "k", Value: "a"}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "k", Value: int32(-1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 3 || rows[0]["_id"] != "b1" || rows[1]["_id"] != "a1" || rows[2]["_id"] != "n1" {
			t.Fatalf("got order [%v, %v, %v], want [b1, a1, n1]", rows[0]["_id"], rows[1]["_id"], rows[2]["_id"])
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound14(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Array-valued Mongo sort keys sort by min (asc) and max (desc).
	t.Run("ArraySortKeyExtrema", func(t *testing.T) {
		coll := client.Database("r14agg").Collection("arrsort")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "k", Value: bson.A{int32(1), int32(100)}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "k", Value: bson.A{int32(2), int32(0)}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "k", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate asc: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All asc: %v", err)
		}
		if len(rows) != 2 || rows[0]["_id"] != "d2" || rows[1]["_id"] != "d1" {
			t.Fatalf("asc got [%v, %v], want [d2, d1]", rows[0]["_id"], rows[1]["_id"])
		}

		cur, err = coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "k", Value: int32(-1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate desc: %v", err)
		}
		rows = nil
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All desc: %v", err)
		}
		if len(rows) != 2 || rows[0]["_id"] != "d1" || rows[1]["_id"] != "d2" {
			t.Fatalf("desc got [%v, %v], want [d1, d2]", rows[0]["_id"], rows[1]["_id"])
		}
	})

	// 2. Preserve BSON binary subtype (e.g. subtype 4 UUID) through aggregation.
	t.Run("PreserveBinarySubtype", func(t *testing.T) {
		coll := client.Database("r14agg").Collection("bin")
		uuidData := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "u1"}, {Key: "uuid", Value: bson.Binary{Subtype: 4, Data: uuidData}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "copy", Value: "$uuid"}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		bin, ok := rows[0]["copy"].(bson.Binary)
		if !ok || bin.Subtype != 4 || !bytes.Equal(bin.Data, uuidData) {
			t.Fatalf("got copy=%T(%+v), want Binary{Subtype:4}", rows[0]["copy"], rows[0]["copy"])
		}
	})

	// 3. Positional mutation must validate final document nesting depth (>100 rejected).
	t.Run("PositionalMutationValidatesFinalNesting", func(t *testing.T) {
		coll := client.Database("r14agg").Collection("nest")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "n1"}, {Key: "a", Value: bson.A{int32(1)}}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		deep := any(int32(1))
		for i := 0; i < 99; i++ {
			deep = bson.D{{Key: "d", Value: deep}}
		}
		_, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: "n1"}}, bson.D{
			{Key: "$set", Value: bson.D{{Key: "a.$[]", Value: deep}}},
		})
		if err == nil {
			t.Fatalf("expected nesting depth error for 99-deep value inserted under a.$[], got nil")
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound15(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. String group _id "$items.sku" traverses arrays of embedded documents.
	t.Run("GroupByDottedArrayPath", func(t *testing.T) {
		coll := client.Database("r15agg").Collection("grp")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: "a"}}}}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: "b"}}}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: "$items.sku"},
				{Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("got %d groups, want 2: %+v", len(rows), rows)
		}
	})

	// 2. Aggregation path traversal preserves nested array leaves ($items.tags -> [["red","blue"]]).
	t.Run("PreserveNestedArrayLeaves", func(t *testing.T) {
		coll := client.Database("r15agg").Collection("nested")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "items", Value: bson.A{
				bson.D{{Key: "tags", Value: bson.A{"red", "blue"}}},
			}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "copy", Value: "$items.tags"}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		outer, ok := rows[0]["copy"].(bson.A)
		if !ok || len(outer) != 1 {
			t.Fatalf("got copy=%T(%+v), want [[red blue]]", rows[0]["copy"], rows[0]["copy"])
		}
		inner, ok := outer[0].(bson.A)
		if !ok || len(inner) != 2 || inner[0] != "red" || inner[1] != "blue" {
			t.Fatalf("got inner=%T(%+v), want [red blue]", outer[0], outer[0])
		}
	})

	// 3. Binary values with identical bytes but different subtypes do not collapse in $group.
	t.Run("BinarySubtypeDistinguishedInGroup", func(t *testing.T) {
		coll := client.Database("r15agg").Collection("binsub")
		payload := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "b0"}, {Key: "b", Value: bson.Binary{Subtype: 0, Data: payload}}},
			bson.D{{Key: "_id", Value: "b4"}, {Key: "b", Value: bson.Binary{Subtype: 4, Data: payload}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: "$b"},
				{Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("got %d groups, want 2 (subtypes 0 and 4 distinct): %+v", len(rows), rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound16(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Preserve ObjectID and DateTime scalar types in $match operands.
	t.Run("MatchObjectIDAndDateTimeOperands", func(t *testing.T) {
		coll := client.Database("r16agg").Collection("scalars")
		oid := bson.NewObjectID()
		dt := bson.DateTime(1000)
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "s1"}, {Key: "oid", Value: oid}, {Key: "d", Value: dt}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "oid", Value: oid}, {Key: "d", Value: dt}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["_id"] != "s1" {
			t.Fatalf("got %+v, want [s1]", rows)
		}
	})

	// 2. Dotted $lookup localField/foreignField is explicitly rejected rather than returning silent empty joins.
	t.Run("RejectDottedLookupFields", func(t *testing.T) {
		coll := client.Database("r16agg").Collection("selflu")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "a"}, {Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: "a"}}}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "selflu"},
				{Key: "localField", Value: "items.sku"},
				{Key: "foreignField", Value: "_id"},
				{Key: "as", Value: "joined"},
			}}},
		}); err == nil {
			t.Fatalf("expected error for dotted $lookup localField, got nil")
		}
	})

	// 3. Post-group $project overwriting preceding $sort key is explicitly rejected.
	t.Run("RejectPostGroupProjectOverwritingSortKey", func(t *testing.T) {
		coll := client.Database("r16agg").Collection("pgsort")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "g", Value: "a"}, {Key: "x", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "g", Value: "b"}, {Key: "x", Value: int32(2)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$g"}, {Key: "s", Value: bson.D{{Key: "$sum", Value: "$x"}}}}}},
			{{Key: "$sort", Value: bson.D{{Key: "s", Value: int32(1)}}}},
			{{Key: "$project", Value: bson.D{{Key: "s", Value: bson.D{{Key: "$multiply", Value: bson.A{"$s", int32(-1)}}}}}}},
		}); err == nil {
			t.Fatalf("expected error for post-group $project overwriting preceding $sort key, got nil")
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound17(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Date arithmetic in $add and $subtract.
	t.Run("DateArithmeticAddSubtract", func(t *testing.T) {
		coll := client.Database("r17agg").Collection("dates")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "d1", Value: bson.DateTime(1000)}, {Key: "d2", Value: bson.DateTime(250)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "plus", Value: bson.D{{Key: "$add", Value: bson.A{"$d1", int32(10)}}}},
				{Key: "minus", Value: bson.D{{Key: "$subtract", Value: bson.A{"$d1", int32(10)}}}},
				{Key: "diff", Value: bson.D{{Key: "$subtract", Value: bson.A{"$d1", "$d2"}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["plus"] != bson.DateTime(1010) || rows[0]["minus"] != bson.DateTime(990) || rows[0]["diff"] != int64(750) {
			t.Fatalf("got %+v, want plus=DateTime(1010) minus=DateTime(990) diff=750", rows)
		}
	})

	// 2. $not uses Mongo truthiness (non-empty string, array, object are truthy -> $not is false).
	t.Run("NotUsesMongoTruthiness", func(t *testing.T) {
		coll := client.Database("r17agg").Collection("truthy")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "t1"}, {Key: "s", Value: "hi"}, {Key: "arr", Value: bson.A{}}, {Key: "obj", Value: bson.D{}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "ns", Value: bson.D{{Key: "$not", Value: bson.A{"$s"}}}},
				{Key: "na", Value: bson.D{{Key: "$not", Value: bson.A{"$arr"}}}},
				{Key: "no", Value: bson.D{{Key: "$not", Value: bson.A{"$obj"}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["ns"] != false || rows[0]["na"] != false || rows[0]["no"] != false {
			t.Fatalf("got %+v, want ns=false na=false no=false", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound18(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Dotted $sort key traversing arrays is explicitly rejected instead of sorting as missing.
	t.Run("RejectDottedSortKey", func(t *testing.T) {
		coll := client.Database("r18agg").Collection("dotsort")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: "b"}}}}, {Key: "rank", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: "a"}}}}, {Key: "rank", Value: int32(2)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "items.sku", Value: int32(1)}, {Key: "rank", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for dotted $sort key items.sku, got nil")
		}
	})

	// 2. $sort on a field removed by a preceding post-group $project is explicitly rejected.
	t.Run("RejectSortOnRemovedPostGroupProjectField", func(t *testing.T) {
		coll := client.Database("r18agg").Collection("pgrm")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "x", Value: int32(2)}, {Key: "y", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "x", Value: int32(1)}, {Key: "y", Value: int32(2)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: "$x"},
				{Key: "s", Value: bson.D{{Key: "$sum", Value: "$x"}}},
				{Key: "y", Value: bson.D{{Key: "$sum", Value: "$y"}}},
			}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "y", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "s", Value: int32(1)}, {Key: "y", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for $sort on field removed by post-group $project, got nil")
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound19(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. $sort: {_id: 1} after post-group $project computing a new _id sorts by the projected _id.
	t.Run("SortComputedPostGroupID", func(t *testing.T) {
		coll := client.Database("r19agg").Collection("cid")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "x", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "x", Value: int32(2)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$x"}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$multiply", Value: bson.A{"$_id", int32(-1)}}}}}}},
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 2 || rows[0]["_id"] != int64(-2) || rows[1]["_id"] != int64(-1) {
			t.Fatalf("got %+v, want [-2, -1]", rows)
		}
	})

	// 2. Inclusive range predicates ($gte/$lte null) match explicit null (and not missing or numbers).
	t.Run("InclusiveRangeMatchesExplicitNull", func(t *testing.T) {
		coll := client.Database("r19agg").Collection("nullrng")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "n1"}, {Key: "x", Value: nil}},
			bson.D{{Key: "_id", Value: "m1"}, {Key: "other", Value: int32(1)}},
			bson.D{{Key: "_id", Value: "v1"}, {Key: "x", Value: int32(5)}},
			bson.D{{Key: "_id", Value: "a1"}, {Key: "x", Value: bson.A{nil, int32(5)}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "x", Value: bson.D{{Key: "$gte", Value: nil}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 2 || rows[0]["_id"] != "a1" || rows[1]["_id"] != "n1" {
			t.Fatalf("got %+v, want [a1, n1]", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound20(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. $lookup over foreign BSON doc with unsupported Decimal128/Timestamp fails explicitly instead of silently coercing to null.
	t.Run("RejectUnsupportedForeignBSONTypeInLookup", func(t *testing.T) {
		orders := client.Database("r20agg").Collection("orders")
		items := client.Database("r20agg").Collection("items")
		if _, err := orders.InsertOne(ctx, bson.D{{Key: "_id", Value: "o1"}, {Key: "sku", Value: "s1"}}); err != nil {
			t.Fatalf("InsertOne order: %v", err)
		}
		dec, err := bson.ParseDecimal128("12.34")
		if err != nil {
			t.Fatalf("ParseDecimal128: %v", err)
		}
		if _, err := items.InsertOne(ctx, bson.D{{Key: "_id", Value: "i1"}, {Key: "sku", Value: "s1"}, {Key: "price", Value: dec}}); err != nil {
			t.Fatalf("InsertOne item: %v", err)
		}
		cur, err := orders.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "items"},
				{Key: "localField", Value: "sku"},
				{Key: "foreignField", Value: "sku"},
				{Key: "as", Value: "joined"},
			}}},
		})
		if err == nil {
			var rows []bson.M
			err = cur.All(ctx, &rows)
		}
		if err == nil {
			t.Fatalf("expected error for unsupported Decimal128 in $lookup foreign doc, got nil")
		}
	})

	// 2. Dotted $unwind includeArrayIndex is explicitly rejected.
	t.Run("RejectDottedIncludeArrayIndex", func(t *testing.T) {
		coll := client.Database("r20agg").Collection("unw")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "tags", Value: bson.A{"a", "b"}}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$unwind", Value: bson.D{
				{Key: "path", Value: "$tags"},
				{Key: "includeArrayIndex", Value: "meta.index"},
			}}},
		}); err == nil {
			t.Fatalf("expected error for dotted includeArrayIndex, got nil")
		}
	})

	// 3. $size rejects non-array (scalar, null, missing) operands under Mongo semantics.
	t.Run("RejectNonArraySizeOperand", func(t *testing.T) {
		coll := client.Database("r20agg").Collection("sz")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "k", Value: int32(1)}, {Key: "n", Value: nil}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		for _, field := range []string{"$k", "$n", "$missing"} {
			cur, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$project", Value: bson.D{{Key: "sz", Value: bson.D{{Key: "$size", Value: field}}}}}},
			})
			if err == nil {
				var rows []bson.M
				err = cur.All(ctx, &rows)
			}
			if err == nil {
				t.Fatalf("expected error for $size on non-array %s, got nil", field)
			}
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound21(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Query-predicate $match {$size: 1} returns false (non-matching) for non-arrays without erroring.
	t.Run("MatchSizeNonArrayDoesNotError", func(t *testing.T) {
		coll := client.Database("r21agg").Collection("msz")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "a", Value: bson.A{"x"}}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "a", Value: int32(42)}},
			bson.D{{Key: "_id", Value: "3"}, {Key: "other", Value: int32(1)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "a", Value: bson.D{{Key: "$size", Value: int32(1)}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["_id"] != "1" {
			t.Fatalf("got %+v, want [1]", rows)
		}
	})

	// 2. ObjectIDs rank before booleans in Mongo BSON sort order.
	t.Run("ObjectIDRanksBeforeBoolean", func(t *testing.T) {
		coll := client.Database("r21agg").Collection("oidbool")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "b1"}, {Key: "v", Value: false}},
			bson.D{{Key: "_id", Value: "o1"}, {Key: "v", Value: bson.NewObjectID()}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "v", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 2 || rows[0]["_id"] != "o1" || rows[1]["_id"] != "b1" {
			t.Fatalf("got [%v, %v], want [o1, b1]", rows[0]["_id"], rows[1]["_id"])
		}
	})

	// 3. Non-'i' $regex options (e.g. 'm') are explicitly rejected on the IR path.
	t.Run("RejectNonIRegexOptions", func(t *testing.T) {
		coll := client.Database("r21agg").Collection("rxopt")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "s", Value: "a\nb"}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "s", Value: bson.D{{Key: "$regex", Value: "^b"}, {Key: "$options", Value: "m"}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for unsupported $regex option 'm', got nil")
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound23(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Traversing an array in aggregation projection with zero matching leaves returns [] (not missing).
	t.Run("PreserveEmptyArrayOnZeroLeafMatch", func(t *testing.T) {
		coll := client.Database("r23agg").Collection("emptyarr")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "1"},
			{Key: "items", Value: bson.A{bson.D{{Key: "tags", Value: bson.A{"a"}}}}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "copy", Value: "$items.sku"},
				{Key: "sz", Value: bson.D{{Key: "$size", Value: "$items.sku"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		arr, ok := rows[0]["copy"].(bson.A)
		if !ok || len(arr) != 0 {
			t.Fatalf("got copy=%T(%+v), want empty bson.A", rows[0]["copy"], rows[0]["copy"])
		}
		if rows[0]["sz"] != int64(0) {
			t.Fatalf("got sz=%T(%v), want 0", rows[0]["sz"], rows[0]["sz"])
		}
	})

	// 2. Dotted $match $size predicate is explicitly rejected instead of flattening leaf arrays.
	t.Run("RejectDottedMatchSize", func(t *testing.T) {
		coll := client.Database("r23agg").Collection("dotsz")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "1"},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "tags", Value: bson.A{"a"}}},
				bson.D{{Key: "tags", Value: bson.A{"b"}}},
			}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "items.tags", Value: bson.D{{Key: "$size", Value: int32(2)}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for dotted $match $size predicate, got nil")
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound24(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Nonzero numeric $project flag (e.g. 2) is treated as inclusion, not a constant.
	t.Run("NonzeroNumericProjectFlagIsInclusion", func(t *testing.T) {
		coll := client.Database("r24agg").Collection("proj2")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "x", Value: int32(7)}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "x", Value: int32(2)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["x"] != int32(7) {
			t.Fatalf("got %+v, want [{x: 7}]", rows)
		}
	})

	// 2. Dotted $match with array operand is rejected instead of matching concatenated leaves.
	t.Run("RejectArrayOperandOnDottedMatch", func(t *testing.T) {
		coll := client.Database("r24agg").Collection("dotarr")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "1"},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "tags", Value: bson.A{"a"}}},
				bson.D{{Key: "tags", Value: bson.A{"b"}}},
			}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "items.tags", Value: bson.A{"a", "b"}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for array operand on dotted $match path, got nil")
		}
	})

	// 3. Exact integer $sum across overflow + cancellation (MaxInt64 + 1 - MaxInt64 == 1).
	t.Run("ExactIntegerSumAcrossOverflow", func(t *testing.T) {
		coll := client.Database("r24agg").Collection("bigsum")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "x", Value: int64(math.MaxInt64)}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "x", Value: int64(1)}},
			bson.D{{Key: "_id", Value: "3"}, {Key: "x", Value: int64(-math.MaxInt64)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "s", Value: bson.D{{Key: "$sum", Value: "$x"}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["s"] != int64(1) {
			t.Fatalf("got %+v, want s=int64(1)", rows)
		}
	})

	// 4. Empty array sorts before null and missing in Mongo ascending sort.
	t.Run("EmptyArraySortsBeforeNull", func(t *testing.T) {
		coll := client.Database("r24agg").Collection("earrsort")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "n1"}, {Key: "k", Value: nil}},
			bson.D{{Key: "_id", Value: "e1"}, {Key: "k", Value: bson.A{}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: "k", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 2 || rows[0]["_id"] != "e1" || rows[1]["_id"] != "n1" {
			t.Fatalf("got [%v, %v], want [e1, n1]", rows[0]["_id"], rows[1]["_id"])
		}
	})

	// 5. Nested array element $eq and DateTime offset rounding + dotted BSON DateTime match.
	t.Run("NestedArrayEqAndDateRoundingAndDottedDate", func(t *testing.T) {
		coll := client.Database("r24agg").Collection("combo")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "c1"},
			{Key: "a", Value: bson.A{bson.A{int32(1), int32(2)}, int32(3)}},
			{Key: "sub", Value: bson.D{{Key: "d", Value: bson.DateTime(1000)}}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{
				{Key: "a", Value: bson.D{{Key: "$eq", Value: bson.A{int32(1), int32(2)}}}},
				{Key: "sub.d", Value: bson.DateTime(1000)},
			}}},
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "dplus", Value: bson.D{{Key: "$add", Value: bson.A{"$sub.d", float64(1.6)}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["dplus"] != bson.DateTime(1002) {
			t.Fatalf("got %+v, want [{dplus: DateTime(1002)}]", rows)
		}
	})

	// 6. Filtered findAndModify applies positional $ update.
	t.Run("FilteredFindAndModifyPositionalUpdate", func(t *testing.T) {
		coll := client.Database("r24agg").Collection("fampos")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "f1"}, {Key: "tags", Value: bson.A{"a", "b"}}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		var out bson.M
		err := coll.FindOneAndUpdate(ctx, bson.D{{Key: "tags", Value: "b"}}, bson.D{
			{Key: "$set", Value: bson.D{{Key: "tags.$", Value: "c"}}},
		}).Decode(&out)
		if err != nil {
			t.Fatalf("FindOneAndUpdate: %v", err)
		}
		var after bson.M
		if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: "f1"}}).Decode(&after); err != nil {
			t.Fatalf("FindOne: %v", err)
		}
		tags, ok := after["tags"].(bson.A)
		if !ok || len(tags) != 2 || tags[0] != "a" || tags[1] != "c" {
			t.Fatalf("got tags=%+v, want [a c]", after["tags"])
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound25(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Post-group dotted $match traverses arrays of embedded documents produced by $push.
	t.Run("PostGroupDottedArrayMatch", func(t *testing.T) {
		coll := client.Database("r25agg").Collection("pgarr")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "1"},
			{Key: "obj", Value: bson.D{{Key: "x", Value: int32(7)}}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: nil},
				{Key: "v", Value: bson.D{{Key: "$push", Value: "$obj"}}},
			}}},
			{{Key: "$match", Value: bson.D{{Key: "v.x", Value: int32(7)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1: %+v", len(rows), rows)
		}
	})

	// 2. User document fields named _score and _doc resolve to stored values, not query-engine metadata.
	t.Run("UserFieldsNamedScoreAndDoc", func(t *testing.T) {
		coll := client.Database("r25agg").Collection("meta")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "1"},
			{Key: "_score", Value: int32(9)},
			{Key: "_doc", Value: "payload"},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "_score", Value: int32(9)}, {Key: "_doc", Value: "payload"}}}},
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "scoreCopy", Value: "$_score"},
				{Key: "docCopy", Value: "$_doc"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["scoreCopy"] != int64(9) || rows[0]["docCopy"] != "payload" {
			t.Fatalf("got %+v, want [{scoreCopy: 9, docCopy: payload}]", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound26(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Dotted $exists: true matches when array traversal reaches an existing empty leaf array.
	t.Run("DottedExistsMatchesEmptyLeafArray", func(t *testing.T) {
		coll := client.Database("r26agg").Collection("exists")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "items", Value: bson.A{bson.D{{Key: "tags", Value: bson.A{}}}}}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "items", Value: bson.A{bson.D{{Key: "other", Value: int32(1)}}}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "items.tags", Value: bson.D{{Key: "$exists", Value: true}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["_id"] != "1" {
			t.Fatalf("got %+v, want [1]", rows)
		}
	})

	// 2. Non-null non-numeric arithmetic operands (e.g. array, string, bool) return an error under Mongo semantics.
	t.Run("RejectNonNumericArithmeticOperands", func(t *testing.T) {
		coll := client.Database("r26agg").Collection("arith")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "k", Value: bson.A{"a", "b"}}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "v", Value: bson.D{{Key: "$add", Value: bson.A{"$k", int32(1)}}}}}}},
		})
		if err == nil {
			var rows []bson.M
			err = cur.All(ctx, &rows)
		}
		if err == nil {
			t.Fatalf("expected error for $add with array operand, got nil")
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound27(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Dotted $match on raw BSON documents whose byte lengths are 91 (0x5b '[') and 123 (0x7b '{').
	coll := client.Database("r27agg").Collection("lenbson")
	var docs []any
	for padLen := 1; padLen <= 120; padLen++ {
		d := bson.D{
			{Key: "_id", Value: fmt.Sprintf("p%03d", padLen)},
			{Key: "a", Value: bson.D{{Key: "x", Value: int32(7)}}},
			{Key: "pad", Value: strings.Repeat("p", padLen)},
		}
		raw, err := bson.Marshal(d)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if len(raw) == 91 || len(raw) == 123 {
			docs = append(docs, d)
		}
	}
	if len(docs) < 2 {
		t.Fatalf("expected both 91-byte and 123-byte BSON test docs, got %d", len(docs))
	}
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "a.x", Value: int32(7)}}}},
		{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(rows) != len(docs) {
		t.Fatalf("got %d rows, want %d (both 91-byte and 123-byte BSON docs)", len(rows), len(docs))
	}
}

func TestMongoGatewayAggregateReviewFixesRound28(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Pre-group $sort on reserved internal metadata names (_score, _doc) is explicitly rejected.
	coll := client.Database("r28agg").Collection("sortmeta")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "1"}, {Key: "_score", Value: int32(2)}},
		bson.D{{Key: "_id", Value: "2"}, {Key: "_score", Value: int32(1)}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}
	for _, field := range []string{"_score", "_doc"} {
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$sort", Value: bson.D{{Key: field, Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for $sort on reserved field %q, got nil", field)
		}
	}
}

func TestMongoGatewayAggregateReviewFixesRound29(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Dotted $in/$nin with array-valued members is explicitly rejected.
	t.Run("RejectArrayMemberInDottedInNin", func(t *testing.T) {
		coll := client.Database("r29agg").Collection("dotin")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "1"},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "tags", Value: bson.A{"a"}}},
				bson.D{{Key: "tags", Value: bson.A{"b"}}},
			}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		for _, op := range []string{"$in", "$nin"} {
			if _, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$match", Value: bson.D{{Key: "items.tags", Value: bson.D{{Key: op, Value: bson.A{bson.A{"a", "b"}}}}}}}},
				{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			}); err == nil {
				t.Fatalf("expected error for array member in %s on dotted path, got nil", op)
			}
		}
	})

	// 2. Inclusion $project on _score and _doc reads stored document fields, not internal metadata.
	t.Run("InclusionProjectStoredScoreAndDoc", func(t *testing.T) {
		coll := client.Database("r29agg").Collection("incmeta")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "1"},
			{Key: "_score", Value: int32(9)},
			{Key: "_doc", Value: "payload"},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: int32(0)}, {Key: "_score", Value: int32(1)}, {Key: "_doc", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["_score"] != int64(9) || rows[0]["_doc"] != "payload" {
			t.Fatalf("got %+v, want [{_score: 9, _doc: payload}]", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound30(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Composite group _id preserves missing vs explicit null as separate groups and omits missing keys.
	t.Run("CompositeGroupIDPreservesMissingVsNull", func(t *testing.T) {
		coll := client.Database("r30agg").Collection("comp")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "1"}, {Key: "a", Value: nil}},
			bson.D{{Key: "_id", Value: "2"}, {Key: "other", Value: int32(1)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: bson.D{{Key: "a", Value: "$a"}, {Key: "b", Value: int32(1)}}},
				{Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("got %d groups, want 2 (missing vs null distinct): %+v", len(rows), rows)
		}
	})

	// 2. Single-operand $add and $multiply validate non-numeric operands and normalize missing to null.
	t.Run("SingleOperandAddMultiplyValidation", func(t *testing.T) {
		coll := client.Database("r30agg").Collection("sarith")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "1"}, {Key: "s", Value: "hi"}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		for _, op := range []string{"$add", "$multiply"} {
			cur, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$project", Value: bson.D{{Key: "v", Value: bson.D{{Key: op, Value: bson.A{"$s"}}}}}}},
			})
			if err == nil {
				var rows []bson.M
				err = cur.All(ctx, &rows)
			}
			if err == nil {
				t.Fatalf("expected error for single-operand %s with string operand, got nil", op)
			}
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: int32(0)},
				{Key: "v", Value: bson.D{{Key: "$add", Value: bson.A{"$missing"}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate missing: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		if v, ok := rows[0]["v"]; !ok || v != nil {
			t.Fatalf("expected v: null for single-operand $add on missing, got ok=%v v=%v", ok, v)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound31(t *testing.T) {
	for _, tc := range []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"json", collections.DocumentFormatJSON},
		{"template_v1", collections.DocumentFormatTemplateV1},
	} {
		t.Run("LookupDecodesExtJSON_"+tc.name, func(t *testing.T) {
			_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: tc.fmt})
			defer cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			coll := client.Database("r31agg").Collection("docs")
			if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "a"}, {Key: "x", Value: int32(12)}}); err != nil {
				t.Fatalf("InsertOne: %v", err)
			}
			cur, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$lookup", Value: bson.D{
					{Key: "from", Value: "docs"},
					{Key: "localField", Value: "_id"},
					{Key: "foreignField", Value: "_id"},
					{Key: "as", Value: "joined"},
				}}},
			})
			if err != nil {
				t.Fatalf("Aggregate: %v", err)
			}
			var rows []bson.M
			if err := cur.All(ctx, &rows); err != nil {
				t.Fatalf("All: %v", err)
			}
			if len(rows) != 1 {
				t.Fatalf("got %d rows, want 1", len(rows))
			}
			joined, ok := rows[0]["joined"].(bson.A)
			if !ok || len(joined) != 1 {
				t.Fatalf("got joined=%T(%+v), want 1 doc", rows[0]["joined"], rows[0]["joined"])
			}
			jdoc, ok := joined[0].(bson.D)
			if !ok {
				t.Fatalf("got joined[0]=%T(%+v), want bson.D", joined[0], joined[0])
			}
			foundX := false
			for _, e := range jdoc {
				if e.Key == "x" {
					foundX = true
					if e.Value != int64(12) && e.Value != int32(12) {
						t.Fatalf("got joined[0].x=%T(%+v), want numeric 12", e.Value, e.Value)
					}
				}
			}
			if !foundX {
				t.Fatalf("joined[0] missing x: %+v", jdoc)
			}
		})
	}
}

func TestMongoGatewayAggregateReviewFixesRound32(t *testing.T) {
	for _, tc := range []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"json", collections.DocumentFormatJSON},
		{"template_v1", collections.DocumentFormatTemplateV1},
	} {
		t.Run("UnwindDecodesExtJSON_"+tc.name, func(t *testing.T) {
			_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: tc.fmt})
			defer cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			coll := client.Database("r32agg").Collection("unwind_docs")
			if _, err := coll.InsertMany(ctx, []any{
				bson.D{{Key: "_id", Value: "a"}, {Key: "tags", Value: bson.A{int64(12)}}},
				bson.D{{Key: "_id", Value: "b"}, {Key: "tags", Value: int64(34)}},
			}); err != nil {
				t.Fatalf("InsertMany: %v", err)
			}
			cur, err := coll.Aggregate(ctx, mongo.Pipeline{
				{{Key: "$unwind", Value: "$tags"}},
				{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
			})
			if err != nil {
				t.Fatalf("Aggregate: %v", err)
			}
			var rows []bson.M
			if err := cur.All(ctx, &rows); err != nil {
				t.Fatalf("All: %v", err)
			}
			if len(rows) != 2 {
				t.Fatalf("got %d rows, want 2: %+v", len(rows), rows)
			}
			if rows[0]["tags"] != int64(12) && rows[0]["tags"] != int32(12) {
				t.Fatalf("row[0].tags=%T(%+v), want numeric 12", rows[0]["tags"], rows[0]["tags"])
			}
			if rows[1]["tags"] != int64(34) && rows[1]["tags"] != int32(34) {
				t.Fatalf("row[1].tags=%T(%+v), want numeric 34", rows[1]["tags"], rows[1]["tags"])
			}
		})
	}

	t.Run("RewrittenMetadataFieldsFromSet", func(t *testing.T) {
		_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		coll := client.Database("r32agg").Collection("meta_docs")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "m1"},
			{Key: "_score", Value: int32(9)},
			{Key: "_doc", Value: int32(11)},
			{Key: "keep", Value: "ok"},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}

		// 1. $set _score -> $project references updated $_score, inclusion _score: 1, and untouched $_doc
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "_score", Value: int32(20)}}}},
			{{Key: "$project", Value: bson.D{
				{Key: "copy", Value: "$_score"},
				{Key: "_score", Value: 1},
				{Key: "origDoc", Value: "$_doc"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate set _score: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All set _score: %v", err)
		}
		if len(rows) != 1 || rows[0]["copy"] != int64(20) || rows[0]["_score"] != int64(20) || rows[0]["origDoc"] != int64(11) {
			t.Fatalf("unexpected set _score result: %+v", rows)
		}

		// 2. $set _doc -> $project references updated $_doc, inclusion _doc: 1, and untouched $_score
		cur, err = coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "_doc", Value: int32(30)}}}},
			{{Key: "$project", Value: bson.D{
				{Key: "copy", Value: "$_doc"},
				{Key: "_doc", Value: 1},
				{Key: "origScore", Value: "$_score"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate set _doc: %v", err)
		}
		rows = nil
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All set _doc: %v", err)
		}
		if len(rows) != 1 || rows[0]["copy"] != int64(30) || rows[0]["_doc"] != int64(30) || rows[0]["origScore"] != int64(9) {
			t.Fatalf("unexpected set _doc result: %+v", rows)
		}

		// 3. $set both _doc and _score in full-document overlay mode
		cur, err = coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "_doc", Value: int32(40)}, {Key: "_score", Value: int32(50)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate full-doc set: %v", err)
		}
		rows = nil
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All full-doc set: %v", err)
		}
		if len(rows) != 1 || rows[0]["_doc"] != int64(40) || rows[0]["_score"] != int64(50) || rows[0]["keep"] != "ok" {
			t.Fatalf("unexpected full-doc set result: %+v", rows)
		}

		// 4. $set _score -> $group sums updated $_score
		cur, err = coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "_score", Value: int32(20)}}}},
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$_score"}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate set->group: %v", err)
		}
		rows = nil
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All set->group: %v", err)
		}
		if len(rows) != 1 || rows[0]["total"] != int64(20) {
			t.Fatalf("unexpected set->group result: %+v", rows)
		}

		// 5. $group outputs _score -> $project copies group output $_score
		cur, err = coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "_score", Value: bson.D{{Key: "$sum", Value: "$_doc"}}}}}},
			{{Key: "$project", Value: bson.D{{Key: "copy", Value: "$_score"}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate group->project _score: %v", err)
		}
		rows = nil
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All group->project _score: %v", err)
		}
		if len(rows) != 1 || rows[0]["copy"] != int64(11) {
			t.Fatalf("unexpected group->project _score result: %+v", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound33(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("CaseConversionCoercion", func(t *testing.T) {
		coll := client.Database("r33agg").Collection("case_docs")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "num"}, {Key: "v", Value: int32(12)}},
			bson.D{{Key: "_id", Value: "bool"}, {Key: "v", Value: true}},
			bson.D{{Key: "_id", Value: "null"}, {Key: "v", Value: nil}},
			bson.D{{Key: "_id", Value: "str"}, {Key: "v", Value: "AbC"}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
			{{Key: "$project", Value: bson.D{
				{Key: "lo", Value: bson.D{{Key: "$toLower", Value: "$v"}}},
				{Key: "hi", Value: bson.D{{Key: "$toUpper", Value: "$v"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 4 {
			t.Fatalf("got %d rows, want 4: %+v", len(rows), rows)
		}
		want := map[string][2]string{
			"bool": {"true", "TRUE"},
			"null": {"", ""},
			"num":  {"12", "12"},
			"str":  {"abc", "ABC"},
		}
		for _, r := range rows {
			id := r["_id"].(string)
			w := want[id]
			if r["lo"] != w[0] || r["hi"] != w[1] {
				t.Fatalf("id=%s got lo=%v hi=%v, want %v", id, r["lo"], r["hi"], w)
			}
		}

		// Unsupported operand (array) fails closed instead of returning "".
		arrColl := client.Database("r33agg").Collection("case_arr")
		if _, err := arrColl.InsertOne(ctx, bson.D{{Key: "_id", Value: "a1"}, {Key: "v", Value: bson.A{1, 2}}}); err != nil {
			t.Fatalf("InsertOne arr: %v", err)
		}
		if _, err := arrColl.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{{Key: "lo", Value: bson.D{{Key: "$toLower", Value: "$v"}}}}}},
		}); err == nil {
			t.Fatalf("expected error for $toLower on array operand, got nil")
		}
	})

	t.Run("LookupEmptyLocalArrayMatchesNull", func(t *testing.T) {
		localColl := client.Database("r33agg").Collection("lookup_local")
		foreignColl := client.Database("r33agg").Collection("lookup_foreign")
		if _, err := localColl.InsertOne(ctx, bson.D{{Key: "_id", Value: "l1"}, {Key: "key", Value: bson.A{}}}); err != nil {
			t.Fatalf("InsertOne local: %v", err)
		}
		if _, err := foreignColl.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "f_null"}, {Key: "key", Value: nil}},
			bson.D{{Key: "_id", Value: "f_miss"}},
			bson.D{{Key: "_id", Value: "f_other"}, {Key: "key", Value: "x"}},
		}); err != nil {
			t.Fatalf("InsertMany foreign: %v", err)
		}
		cur, err := localColl.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "lookup_foreign"},
				{Key: "localField", Value: "key"},
				{Key: "foreignField", Value: "key"},
				{Key: "as", Value: "joined"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate lookup: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All lookup: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		joined, ok := rows[0]["joined"].(bson.A)
		if !ok || len(joined) != 2 {
			t.Fatalf("got joined=%T(%+v), want 2 matching foreign docs (null + missing)", rows[0]["joined"], rows[0]["joined"])
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound34(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("LookupUsesOverriddenMetadataLocalField", func(t *testing.T) {
		localColl := client.Database("r34agg").Collection("lu_local")
		foreignColl := client.Database("r34agg").Collection("lu_foreign")
		if _, err := localColl.InsertOne(ctx, bson.D{{Key: "_id", Value: "l1"}, {Key: "_score", Value: int32(9)}}); err != nil {
			t.Fatalf("InsertOne local: %v", err)
		}
		if _, err := foreignColl.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "f9"}, {Key: "key", Value: int32(9)}},
			bson.D{{Key: "_id", Value: "f2"}, {Key: "key", Value: int32(2)}},
		}); err != nil {
			t.Fatalf("InsertMany foreign: %v", err)
		}
		cur, err := localColl.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "_score", Value: int32(2)}}}},
			{{Key: "$lookup", Value: bson.D{
				{Key: "from", Value: "lu_foreign"},
				{Key: "localField", Value: "_score"},
				{Key: "foreignField", Value: "key"},
				{Key: "as", Value: "joined"},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		joined, ok := rows[0]["joined"].(bson.A)
		if !ok || len(joined) != 1 {
			t.Fatalf("got joined=%T(%+v), want 1 doc", rows[0]["joined"], rows[0]["joined"])
		}
		jdoc := joined[0].(bson.D)
		var fid any
		for _, e := range jdoc {
			if e.Key == "_id" {
				fid = e.Value
			}
		}
		if fid != "f2" {
			t.Fatalf("joined wrong foreign doc: got _id=%v, want f2", fid)
		}
	})

	t.Run("NestedArrayPathPreservesIntermediateBoundaries", func(t *testing.T) {
		coll := client.Database("r34agg").Collection("nested_arr")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "n1"},
			{Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "c", Value: int32(1)}}, bson.D{{Key: "c", Value: int32(2)}}}}},
				bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "c", Value: int32(3)}}}}},
			}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 0},
				{Key: "copy", Value: "$a.b.c"},
				{Key: "sz", Value: bson.D{{Key: "$size", Value: "$a.b.c"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		if rows[0]["sz"] != int64(2) && rows[0]["sz"] != int32(2) {
			t.Fatalf("got sz=%T(%v), want 2", rows[0]["sz"], rows[0]["sz"])
		}
		outer, ok := rows[0]["copy"].(bson.A)
		if !ok || len(outer) != 2 {
			t.Fatalf("got copy=%T(%+v), want [[1, 2], [3]]", rows[0]["copy"], rows[0]["copy"])
		}
		inner0, ok0 := outer[0].(bson.A)
		inner1, ok1 := outer[1].(bson.A)
		if !ok0 || !ok1 || len(inner0) != 2 || len(inner1) != 1 {
			t.Fatalf("got copy=%+v, want [[1, 2], [3]]", outer)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound35(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("DirectlyNestedArraysSkippedInAggPath", func(t *testing.T) {
		coll := client.Database("r35agg").Collection("nested_direct")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "d1"},
			{Key: "a", Value: bson.A{bson.A{bson.D{{Key: "b", Value: int32(1)}}}}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 0},
				{Key: "copy", Value: "$a.b"},
				{Key: "n", Value: bson.D{{Key: "$size", Value: "$a.b"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		if rows[0]["n"] != int64(0) && rows[0]["n"] != int32(0) {
			t.Fatalf("got n=%T(%v), want 0", rows[0]["n"], rows[0]["n"])
		}
		if arr, ok := rows[0]["copy"].(bson.A); !ok || len(arr) != 0 {
			t.Fatalf("got copy=%T(%+v), want []", rows[0]["copy"], rows[0]["copy"])
		}
	})

	t.Run("AggComparisonDistinguishesMissingFromNull", func(t *testing.T) {
		coll := client.Database("r35agg").Collection("missing_cmp")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "c1"}, {Key: "n", Value: nil}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 0},
				{Key: "eqMissNull", Value: bson.D{{Key: "$eq", Value: bson.A{"$missing", nil}}}},
				{Key: "neMissNull", Value: bson.D{{Key: "$ne", Value: bson.A{"$missing", nil}}}},
				{Key: "ltMissNull", Value: bson.D{{Key: "$lt", Value: bson.A{"$missing", nil}}}},
				{Key: "eqMissMiss", Value: bson.D{{Key: "$eq", Value: bson.A{"$missing", "$alsoMissing"}}}},
				{Key: "eqNullNull", Value: bson.D{{Key: "$eq", Value: bson.A{"$n", nil}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		r := rows[0]
		if r["eqMissNull"] != false || r["neMissNull"] != true || r["ltMissNull"] != true || r["eqMissMiss"] != true || r["eqNullNull"] != true {
			t.Fatalf("unexpected comparison results: %+v", r)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound36(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r36agg").Collection("obj_cmp")
	if _, err := coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "o1"},
		{Key: "left", Value: bson.D{{Key: "z", Value: int32(1)}}},
		{Key: "right", Value: bson.D{{Key: "a", Value: "x"}}},
	}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$project", Value: bson.D{
			{Key: "_id", Value: 0},
			{Key: "lt", Value: bson.D{{Key: "$lt", Value: bson.A{"$left", "$right"}}}},
		}}},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(rows) != 1 || rows[0]["lt"] != true {
		t.Fatalf("expected {z:1} < {a:\"x\"} to be true, got %+v", rows)
	}
}

func TestMongoGatewayAggregateReviewFixesRound37(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r37agg").Collection("bin_path")
	if _, err := coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "b1"},
		{Key: "b", Value: bson.Binary{Subtype: 0, Data: []byte(`{"x":7}`)}},
	}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$project", Value: bson.D{
			{Key: "_id", Value: 0},
			{Key: "copy", Value: "$b.x"},
		}}},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(rows))
	}
	if _, exists := rows[0]["copy"]; exists {
		t.Fatalf("expected binary field path $b.x to be omitted, got %+v", rows[0])
	}
}

func TestMongoGatewayAggregateReviewFixesRound38(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r38agg").Collection("nan_docs")
	if _, err := coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "n1"},
		{Key: "x", Value: math.NaN()},
	}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}

	// 1. NaN is truthy in $cond / $not
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$project", Value: bson.D{
			{Key: "_id", Value: 0},
			{Key: "truth", Value: bson.D{{Key: "$cond", Value: bson.A{"$x", "yes", "no"}}}},
			{Key: "neg", Value: bson.D{{Key: "$not", Value: bson.A{"$x"}}}},
		}}},
	})
	if err != nil {
		t.Fatalf("Aggregate cond/not: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All cond/not: %v", err)
	}
	if len(rows) != 1 || rows[0]["truth"] != "yes" || rows[0]["neg"] != false {
		t.Fatalf("expected truth=yes, neg=false for NaN, got %+v", rows)
	}

	// 2. NaN propagates through $sum and $avg
	cur, err = coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: nil},
			{Key: "sum", Value: bson.D{{Key: "$sum", Value: "$x"}}},
			{Key: "avg", Value: bson.D{{Key: "$avg", Value: "$x"}}},
		}}},
	})
	if err != nil {
		t.Fatalf("Aggregate sum/avg: %v", err)
	}
	rows = nil
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All sum/avg: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(rows))
	}
	sf, sok := rows[0]["sum"].(float64)
	af, aok := rows[0]["avg"].(float64)
	if !sok || !math.IsNaN(sf) || !aok || !math.IsNaN(af) {
		t.Fatalf("expected NaN for sum and avg, got %+v", rows[0])
	}
}

func TestMongoGatewayAggregateReviewFixesRound39(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("DirectBSONRegexRejectsUnsupportedOptions", func(t *testing.T) {
		coll := client.Database("r39agg").Collection("re_docs")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "r1"}, {Key: "s", Value: "a\nb"}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "s", Value: bson.Regex{Pattern: "^b", Options: "m"}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for direct BSON regex option 'm', got nil")
		}
	})

	t.Run("UnaryOperatorsUnwrapSingleElementArgList", func(t *testing.T) {
		coll := client.Database("r39agg").Collection("unary_docs")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "u1"},
			{Key: "a", Value: bson.A{int32(1), int32(2), int32(3)}},
			{Key: "s", Value: "AbC"},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 0},
				{Key: "n", Value: bson.D{{Key: "$size", Value: bson.A{"$a"}}}},
				{Key: "lo", Value: bson.D{{Key: "$toLower", Value: bson.A{"$s"}}}},
				{Key: "hi", Value: bson.D{{Key: "$toUpper", Value: bson.A{"$s"}}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || (rows[0]["n"] != int64(3) && rows[0]["n"] != int32(3)) || rows[0]["lo"] != "abc" || rows[0]["hi"] != "ABC" {
			t.Fatalf("unexpected unary arg-list result: %+v", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound43(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r43agg").Collection("bin_regex")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "bin"}, {Key: "b", Value: bson.Binary{Subtype: 0, Data: []byte("abc")}}},
		bson.D{{Key: "_id", Value: "str"}, {Key: "b", Value: "abc"}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "b", Value: bson.D{{Key: "$regex", Value: "abc"}}}}}},
		{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(rows) != 1 || rows[0]["_id"] != "str" {
		t.Fatalf("expected only string doc to match $regex, got %+v", rows)
	}
}

func TestMongoGatewayAggregateReviewFixesRound44(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("DottedMatchPreservesMissingCandidateInArray", func(t *testing.T) {
		coll := client.Database("r44agg").Collection("missing_arr")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "m1"},
			{Key: "a", Value: bson.A{bson.D{{Key: "b", Value: int32(1)}}, bson.D{}}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "a.b", Value: nil}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate eq null: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All eq null: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("expected {a:[{b:1},{}]} to match a.b:null, got %+v", rows)
		}

		cur, err = coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "a.b", Value: bson.D{{Key: "$ne", Value: nil}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate ne null: %v", err)
		}
		rows = nil
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All ne null: %v", err)
		}
		if len(rows) != 0 {
			t.Fatalf("expected {a:[{b:1},{}]} NOT to match a.b:{$ne:null}, got %+v", rows)
		}
	})

	t.Run("DottedMatchSkipsDirectlyNestedArrays", func(t *testing.T) {
		coll := client.Database("r44agg").Collection("nested_match")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "n1"},
			{Key: "a", Value: bson.A{bson.A{bson.D{{Key: "b", Value: int32(1)}}}}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "a.b", Value: int32(1)}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 0 {
			t.Fatalf("expected {a:[[{b:1}]]} NOT to match a.b:1, got %+v", rows)
		}
	})

	t.Run("UserFieldNamedTreedbDocPreservedInProject", func(t *testing.T) {
		coll := client.Database("r44agg").Collection("user_doc_col")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "u1"},
			{Key: "__treedb_doc", Value: int32(7)},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: 0}, {Key: "__treedb_doc", Value: 1}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || (rows[0]["__treedb_doc"] != int64(7) && rows[0]["__treedb_doc"] != int32(7)) {
			t.Fatalf("expected __treedb_doc=7, got %+v", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound45(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	localColl := client.Database("r45agg").Collection("lu_local")
	foreignColl := client.Database("r45agg").Collection("lu_foreign")
	if _, err := localColl.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "l1"},
		{Key: "k", Value: bson.A{bson.A{int32(1), int32(2)}}},
	}); err != nil {
		t.Fatalf("InsertOne local: %v", err)
	}
	if _, err := foreignColl.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "f1"},
		{Key: "k", Value: bson.A{int32(1), int32(2)}},
	}); err != nil {
		t.Fatalf("InsertOne foreign: %v", err)
	}
	cur, err := localColl.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: "lu_foreign"},
			{Key: "localField", Value: "k"},
			{Key: "foreignField", Value: "k"},
			{Key: "as", Value: "joined"},
		}}},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(rows))
	}
	joined, ok := rows[0]["joined"].(bson.A)
	if !ok || len(joined) != 1 {
		t.Fatalf("expected whole-array lookup match for local [[1,2]] vs foreign [1,2], got joined=%+v", rows[0]["joined"])
	}
}

func TestMongoGatewayAggregateReviewFixesRound46(t *testing.T) {
	srv, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("SearchRejectsStrictSubsetOfMultiFieldTextIndex", func(t *testing.T) {
		coll := client.Database("r46agg").Collection("multi_txt")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "d1"},
			{Key: "title", Value: "other"},
			{Key: "body", Value: "needle"},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		gwName, _ := gatewayCollectionName("r46agg", "multi_txt")
		col, err := srv.Collections.OpenCollection(gwName)
		if err != nil {
			t.Fatalf("openCollection: %v", err)
		}
		if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
			Name: "txt_tb",
			Fields: []collections.TextIndexField{
				{Field: "title", Weight: 1},
				{Field: "body", Weight: 1},
			},
		}); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$search", Value: bson.D{
				{Key: "index", Value: "txt_tb"},
				{Key: "text", Value: bson.D{{Key: "query", Value: "needle"}, {Key: "path", Value: "title"}}},
			}}},
		}); err == nil {
			t.Fatalf("expected error when $search path is a strict subset of multi-field text index")
		}
	})

	t.Run("SearchPreservesAllMatchesForUnboundedAndCount", func(t *testing.T) {
		coll := client.Database("r46agg").Collection("many_txt")
		docs := make([]any, 15)
		for i := 0; i < 15; i++ {
			docs[i] = bson.D{
				{Key: "_id", Value: fmt.Sprintf("d%02d", i)},
				{Key: "body", Value: "treedb needle match"},
			}
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		gwName, _ := gatewayCollectionName("r46agg", "many_txt")
		col, err := srv.Collections.OpenCollection(gwName)
		if err != nil {
			t.Fatalf("openCollection: %v", err)
		}
		if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
			Name:   "txt_body",
			Fields: []collections.TextIndexField{{Field: "body", Weight: 1}},
		}); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}

		// 1. Unbounded $search returns all 15 matches (not silently truncated to 10).
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$search", Value: bson.D{
				{Key: "index", Value: "txt_body"},
				{Key: "text", Value: bson.D{{Key: "query", Value: "needle"}, {Key: "path", Value: "body"}}},
			}}},
		})
		if err != nil {
			t.Fatalf("Aggregate search: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All search: %v", err)
		}
		if len(rows) != 15 {
			t.Fatalf("unbounded $search got %d rows, want 15", len(rows))
		}

		// 2. $search -> $count returns 15.
		cur, err = coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$search", Value: bson.D{
				{Key: "index", Value: "txt_body"},
				{Key: "text", Value: bson.D{{Key: "query", Value: "needle"}, {Key: "path", Value: "body"}}},
			}}},
			{{Key: "$count", Value: "n"}},
		})
		if err != nil {
			t.Fatalf("Aggregate search+count: %v", err)
		}
		rows = nil
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All search+count: %v", err)
		}
		if len(rows) != 1 || (rows[0]["n"] != int64(15) && rows[0]["n"] != int32(15)) {
			t.Fatalf("expected {n: 15}, got %+v", rows)
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound47(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("GroupOutputNamedTreedbGidUserPreserved", func(t *testing.T) {
		coll := client.Database("r47agg").Collection("gid_user")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "a"}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: nil},
				{Key: "__treedb_gid_user", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
			}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: 0}, {Key: "__treedb_gid_user", Value: 1}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || (rows[0]["__treedb_gid_user"] != int64(1) && rows[0]["__treedb_gid_user"] != int32(1)) {
			t.Fatalf("expected {__treedb_gid_user: 1}, got %+v", rows)
		}
	})

	t.Run("UnwindIndexOverwritingIDPreservesNullForScalar", func(t *testing.T) {
		coll := client.Database("r47agg").Collection("unwind_id")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "one"}, {Key: "scalar", Value: int32(12)}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$unwind", Value: bson.D{{Key: "path", Value: "$scalar"}, {Key: "includeArrayIndex", Value: "_id"}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(rows))
		}
		if v, exists := rows[0]["_id"]; !exists || v != nil {
			t.Fatalf("expected {_id: null}, got %+v", rows[0])
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound48(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("NumericArrayIndexDoesNotInventMissingCandidate", func(t *testing.T) {
		coll := client.Database("r48agg").Collection("num_idx")
		if _, err := coll.InsertOne(ctx, bson.D{
			{Key: "_id", Value: "a1"},
			{Key: "a", Value: bson.A{bson.D{{Key: "b", Value: int32(1)}}}},
		}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "a.0.b", Value: nil}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 0 {
			t.Fatalf("expected {a:[{b:1}]} NOT to match a.0.b:null, got %+v", rows)
		}
	})

	t.Run("LimitBeforeSortStaysOnLegacyRoute", func(t *testing.T) {
		coll := client.Database("r48agg").Collection("lim_sort")
		if _, err := coll.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "a"}, {Key: "rank", Value: int32(2)}},
			bson.D{{Key: "_id", Value: "b"}, {Key: "rank", Value: int32(1)}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$limit", Value: 1}},
			{{Key: "$sort", Value: bson.D{{Key: "rank", Value: 1}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate $limit->$sort: %v", err)
		}
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("expected 1 row for $limit->$sort, got %+v", rows)
		}
	})

	t.Run("RejectLiteralNotAndInternalGroupAccumulator", func(t *testing.T) {
		coll := client.Database("r48agg").Collection("rej_docs")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "r1"}, {Key: "rank", Value: int32(1)}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.D{{Key: "rank", Value: bson.D{{Key: "$not", Value: int32(120)}}}}}},
			{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
		}); err == nil {
			t.Fatalf("expected error for literal $not operand")
		}
		if _, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: "$rank"},
				{Key: "__treedb_group_id", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
			}}},
		}); err == nil {
			t.Fatalf("expected error for accumulator named __treedb_group_id")
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound50(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r50agg").Collection("type_sort_lim")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "a"}, {Key: "d", Value: bson.DateTime(2000)}},
		bson.D{{Key: "_id", Value: "b"}, {Key: "d", Value: bson.DateTime(1000)}},
		bson.D{{Key: "_id", Value: "c"}, {Key: "d", Value: "not-a-date"}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "d", Value: bson.D{{Key: "$type", Value: "date"}}}}}},
		{{Key: "$sort", Value: bson.D{{Key: "d", Value: 1}}}},
		{{Key: "$limit", Value: 1}},
	})
	if err != nil {
		t.Fatalf("Aggregate $type+$sort+$limit: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(rows) != 1 || rows[0]["_id"] != "b" {
		t.Fatalf("expected _id=b, got %+v", rows)
	}
}

func TestMongoGatewayAggregateReviewFixesRound51(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r51agg").Collection("scalar_mid")
	if _, err := coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: "s1"},
		{Key: "a", Value: bson.A{
			bson.D{{Key: "b", Value: int32(12)}},
			bson.D{{Key: "b", Value: bson.D{{Key: "c", Value: int32(1)}}}},
		}},
	}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "a.b.c", Value: nil}}}},
		{{Key: "$set", Value: bson.D{{Key: "z", Value: int32(1)}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(rows) != 1 || rows[0]["_id"] != "s1" {
		t.Fatalf("expected scalar intermediate {a:[{b:12},{b:{c:1}}]} to match a.b.c:null, got %+v", rows)
	}
}

func TestMongoGatewayAggregateReviewFixesRound52(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	coll := client.Database("r52agg").Collection("ovf_expr")
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "a"}, {Key: "x", Value: int64(math.MaxInt64)}}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}
	cur, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: nil},
			{Key: "s", Value: bson.D{{Key: "$sum", Value: bson.D{{Key: "$add", Value: bson.A{"$x", int32(1)}}}}}},
			{Key: "a", Value: bson.D{{Key: "$avg", Value: bson.D{{Key: "$add", Value: bson.A{"$x", int32(1)}}}}}},
		}}},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var rows []bson.M
	if err := cur.All(ctx, &rows); err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(rows))
	}
	sf, sok := rows[0]["s"].(float64)
	af, aok := rows[0]["a"].(float64)
	if !sok || sf <= 0 || !aok || af <= 0 {
		t.Fatalf("expected positive float64 promotion for overflowing $add in $sum/$avg, got %+v", rows[0])
	}
}

func TestMongoGatewayAggregateReviewFixesRound53(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("ScalarElemMatchDecimal128Mod", func(t *testing.T) {
		coll := client.Database("r53agg").Collection("dec_em")
		dec10, err := bson.ParseDecimal128("10")
		if err != nil {
			t.Fatalf("ParseDecimal128(10): %v", err)
		}
		dec11, err := bson.ParseDecimal128("11")
		if err != nil {
			t.Fatalf("ParseDecimal128(11): %v", err)
		}
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{dec10}}}); err != nil {
			t.Fatalf("InsertOne d1: %v", err)
		}
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{dec11}}}); err != nil {
			t.Fatalf("InsertOne d2: %v", err)
		}

		filter := bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}}}
		findCur, err := coll.Find(ctx, filter)
		if err != nil {
			t.Fatalf("Find: %v", err)
		}
		var findRows []bson.M
		if err := findCur.All(ctx, &findRows); err != nil {
			t.Fatalf("Find.All: %v", err)
		}
		if len(findRows) != 1 || findRows[0]["_id"] != "d1" {
			t.Fatalf("Find got %+v, want [_id=d1]", findRows)
		}

		aggCur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: filter}},
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
			{{Key: "$limit", Value: int32(5)}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var aggRows []bson.M
		if err := aggCur.All(ctx, &aggRows); err != nil {
			t.Fatalf("Aggregate.All: %v", err)
		}
		if len(aggRows) != 1 || aggRows[0]["_id"] != "d1" {
			t.Fatalf("Aggregate got %+v, want [_id=d1]", aggRows)
		}

		notFilter := bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}}}}}
		notCur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: notFilter}},
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
			{{Key: "$limit", Value: int32(5)}},
		})
		if err != nil {
			t.Fatalf("Aggregate $not $mod: %v", err)
		}
		var notRows []bson.M
		if err := notCur.All(ctx, &notRows); err != nil {
			t.Fatalf("Aggregate $not $mod All: %v", err)
		}
		if len(notRows) != 1 || notRows[0]["_id"] != "d2" {
			t.Fatalf("Aggregate $not $mod got %+v, want [_id=d2]", notRows)
		}
	})

	t.Run("RejectSignedArrayIndexInTypeAndMod", func(t *testing.T) {
		coll := client.Database("r53agg").Collection("signed_idx")
		if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{int32(10)}}}); err != nil {
			t.Fatalf("InsertOne: %v", err)
		}

		cases := []struct {
			name   string
			filter bson.D
			want   int
		}{
			{name: "type_plus0", filter: bson.D{{Key: "a.+0", Value: bson.D{{Key: "$type", Value: "int"}}}}, want: 0},
			{name: "type_minus0", filter: bson.D{{Key: "a.-0", Value: bson.D{{Key: "$type", Value: "int"}}}}, want: 0},
			{name: "mod_minus0", filter: bson.D{{Key: "a.-0", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}, want: 0},
			{name: "mod_plus0", filter: bson.D{{Key: "a.+0", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}, want: 0},
			{name: "type_0", filter: bson.D{{Key: "a.0", Value: bson.D{{Key: "$type", Value: "int"}}}}, want: 1},
			{name: "mod_0", filter: bson.D{{Key: "a.0", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}, want: 1},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				findCur, err := coll.Find(ctx, tc.filter)
				if err != nil {
					t.Fatalf("Find: %v", err)
				}
				var findRows []bson.M
				if err := findCur.All(ctx, &findRows); err != nil {
					t.Fatalf("Find.All: %v", err)
				}
				if len(findRows) != tc.want {
					t.Fatalf("Find got %d rows, want %d", len(findRows), tc.want)
				}

				aggCur, err := coll.Aggregate(ctx, mongo.Pipeline{
					{{Key: "$match", Value: tc.filter}},
					{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
					{{Key: "$limit", Value: int32(5)}},
				})
				if err != nil {
					t.Fatalf("Aggregate: %v", err)
				}
				var aggRows []bson.M
				if err := aggCur.All(ctx, &aggRows); err != nil {
					t.Fatalf("Aggregate.All: %v", err)
				}
				if len(aggRows) != tc.want {
					t.Fatalf("Aggregate got %d rows (%+v), want %d", len(aggRows), aggRows, tc.want)
				}
			})
		}
	})
}

func TestMongoGatewayAggregateReviewFixesRound54(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	assertFindAggParity := func(t *testing.T, coll *mongo.Collection, filter bson.D, wantIDs []string) {
		t.Helper()
		findCur, err := coll.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: int32(1)}}))
		if err != nil {
			t.Fatalf("Find: %v", err)
		}
		var findRows []bson.M
		if err := findCur.All(ctx, &findRows); err != nil {
			t.Fatalf("Find.All: %v", err)
		}
		gotFind := make([]string, len(findRows))
		for i, r := range findRows {
			gotFind[i] = r["_id"].(string)
		}
		if len(gotFind) != len(wantIDs) {
			t.Fatalf("Find got %v, want %v", gotFind, wantIDs)
		}
		for i := range wantIDs {
			if gotFind[i] != wantIDs[i] {
				t.Fatalf("Find got %v, want %v", gotFind, wantIDs)
			}
		}

		aggCur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: filter}},
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
			{{Key: "$limit", Value: int32(5)}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var aggRows []bson.M
		if err := aggCur.All(ctx, &aggRows); err != nil {
			t.Fatalf("Aggregate.All: %v", err)
		}
		gotAgg := make([]string, len(aggRows))
		for i, r := range aggRows {
			gotAgg[i] = r["_id"].(string)
		}
		if len(gotAgg) != len(wantIDs) {
			t.Fatalf("Aggregate got %v, want %v", gotAgg, wantIDs)
		}
		for i := range wantIDs {
			if gotAgg[i] != wantIDs[i] {
				t.Fatalf("Aggregate got %v, want %v", gotAgg, wantIDs)
			}
		}
	}

	t.Run("DocElemMatchDecimal128ModAndType", func(t *testing.T) {
		coll := client.Database("r54agg").Collection("doc_em_dec")
		dec10, err := bson.ParseDecimal128("10")
		if err != nil {
			t.Fatalf("ParseDecimal128(10): %v", err)
		}
		dec11, err := bson.ParseDecimal128("11")
		if err != nil {
			t.Fatalf("ParseDecimal128(11): %v", err)
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{bson.D{{Key: "n", Value: dec10}, {Key: "k", Value: int32(1)}}}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{bson.D{{Key: "n", Value: dec11}, {Key: "k", Value: int32(2)}}}}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: bson.A{bson.D{{Key: "x", Value: bson.D{{Key: "n", Value: dec10}}}}}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}

		t.Run("mod", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}}}}}, []string{"d1"})
		})
		t.Run("type_decimal", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$type", Value: "decimal"}}}}}}}}, []string{"d1", "d2"})
		})
		t.Run("type_string_no_error", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$type", Value: "string"}}}}}}}}, nil)
		})
		t.Run("mod_and_eq", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}, {Key: "k", Value: int32(1)}}}}}}, []string{"d1"})
		})
		t.Run("dotted_mod", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "x.n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}}}}}, []string{"d3"})
		})
		t.Run("dotted_type_decimal", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "x.n", Value: bson.D{{Key: "$type", Value: "decimal"}}}}}}}}, []string{"d3"})
		})
	})

	t.Run("PlainAllWithDecimal128Sibling", func(t *testing.T) {
		coll := client.Database("r54agg").Collection("all_dec")
		dec10, err := bson.ParseDecimal128("10")
		if err != nil {
			t.Fatalf("ParseDecimal128(10): %v", err)
		}
		dec20, err := bson.ParseDecimal128("20")
		if err != nil {
			t.Fatalf("ParseDecimal128(20): %v", err)
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{dec10, "x"}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{dec10, "y"}}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: bson.A{dec20, "x", "z"}}},
			bson.D{{Key: "_id", Value: "d4"}, {Key: "nested", Value: bson.D{{Key: "a", Value: bson.A{dec10, "x"}}}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}

		t.Run("all_string_match", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{"x"}}}}}, []string{"d1", "d3"})
		})
		t.Run("all_string_nomatch", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{"w"}}}}}, nil)
		})
		t.Run("all_numeric_and_string", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{int32(10), "x"}}}}}, []string{"d1"})
		})
		t.Run("all_multi_string", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{"x", "z"}}}}}, []string{"d3"})
		})
		t.Run("all_dotted", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "nested.a", Value: bson.D{{Key: "$all", Value: bson.A{"x"}}}}}, []string{"d4"})
		})
		t.Run("all_decimal_target_fallback", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{dec10}}}}}, []string{"d1", "d2"})
		})
	})

	t.Run("RegexAllWithDecimal128Sibling", func(t *testing.T) {
		coll := client.Database("r54agg").Collection("all_regex_dec")
		dec10, err := bson.ParseDecimal128("10")
		if err != nil {
			t.Fatalf("ParseDecimal128(10): %v", err)
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{dec10, "abc"}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{dec10, "def"}}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: "abc"}},
			bson.D{{Key: "_id", Value: "d4"}, {Key: "a", Value: bson.A{dec10, bson.D{{Key: "x", Value: "abc"}}}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}

		t.Run("all_regex_and_plain", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^a"}, "abc"}}}}}, []string{"d1", "d3"})
		})
		t.Run("all_regex_only_match", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^a"}}}}}}, []string{"d1", "d3"})
		})
		t.Run("all_regex_only_nomatch", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^z"}}}}}}, nil)
		})
		t.Run("all_regex_ci_and_numeric", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^A", Options: "i"}, int32(10)}}}}}, []string{"d1"})
		})
		t.Run("all_elemmatch_scalar", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: "abc"}}}}}}}}}, []string{"d1"})
		})
		t.Run("all_elemmatch_doc", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "x", Value: "abc"}}}}}}}}}, []string{"d4"})
		})
	})

	t.Run("DocElemMatchPositionalAndFanOutMerge", func(t *testing.T) {
		coll := client.Database("r55agg").Collection("em_pos_fanout")
		dec10, err := bson.ParseDecimal128("10")
		if err != nil {
			t.Fatalf("ParseDecimal128(10): %v", err)
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(2)}, {Key: "skip", Value: dec10}}}}},
			}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: bson.A{
					bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(9)}},
					bson.D{{Key: "x", Value: int32(8)}, {Key: "y", Value: int32(2)}},
				}}},
			}}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(9)}}}}},
			}}},
			bson.D{{Key: "_id", Value: "d4"}, {Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: bson.A{
					bson.D{{Key: "c", Value: bson.A{bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(2)}}}}},
				}}},
			}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("same_elem_pos_and_fanout", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.0.x", Value: int32(1)}, {Key: "b.y", Value: int32(2)}}}}}}, []string{"d1", "d2"})
		})
		t.Run("nested_pos_and_fanout", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.0.c.0.x", Value: int32(1)}, {Key: "b.c.y", Value: int32(2)}}}}}}, []string{"d4"})
		})
	})

	t.Run("ScalarElemMatchDecimal128Comparisons", func(t *testing.T) {
		coll := client.Database("r55agg").Collection("dec_em_cmp")
		mustDec := func(s string) bson.Decimal128 {
			d, err := bson.ParseDecimal128(s)
			if err != nil {
				t.Fatalf("ParseDecimal128(%q): %v", s, err)
			}
			return d
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d10"}, {Key: "a", Value: bson.A{mustDec("10")}}},
			bson.D{{Key: "_id", Value: "dneg0"}, {Key: "a", Value: bson.A{mustDec("-0")}}},
			bson.D{{Key: "_id", Value: "dpinf"}, {Key: "a", Value: bson.A{mustDec("Infinity")}}},
			bson.D{{Key: "_id", Value: "dninf"}, {Key: "a", Value: bson.A{mustDec("-Infinity")}}},
			bson.D{{Key: "_id", Value: "dnan"}, {Key: "a", Value: bson.A{mustDec("NaN")}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}

		t.Run("gt_5", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: int32(5)}}}}}}, []string{"d10", "dpinf"})
		})
		t.Run("lt_5", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$lt", Value: int32(5)}}}}}}, []string{"dneg0", "dninf"})
		})
		t.Run("gte_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gte", Value: int32(10)}}}}}}, []string{"d10", "dpinf"})
		})
		t.Run("lte_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$lte", Value: int32(10)}}}}}}, []string{"d10", "dneg0", "dninf"})
		})
		t.Run("eq_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: int32(10)}}}}}}, []string{"d10"})
		})
		t.Run("ne_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$ne", Value: int32(10)}}}}}}, []string{"dnan", "dneg0", "dninf", "dpinf"})
		})
		t.Run("in_10_20", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$in", Value: bson.A{int32(10), int32(20)}}}}}}}, []string{"d10"})
		})
		t.Run("nin_10_20", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$nin", Value: bson.A{int32(10), int32(20)}}}}}}}, []string{"dnan", "dneg0", "dninf", "dpinf"})
		})
		t.Run("not_gt_20", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$gt", Value: int32(20)}}}}}}}}, []string{"d10", "dnan", "dneg0", "dninf"})
		})
		t.Run("eq_0_matches_neg0", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: int32(0)}}}}}}, []string{"dneg0"})
		})
		t.Run("eq_pinf", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: math.Inf(1)}}}}}}, []string{"dpinf"})
		})
		t.Run("eq_ninf", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: math.Inf(-1)}}}}}}, []string{"dninf"})
		})
		t.Run("eq_nan_parity", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: math.NaN()}}}}}}, nil)
		})
	})

	t.Run("AllStoredBSONRegexParity", func(t *testing.T) {
		coll := client.Database("r55agg").Collection("all_stored_regex")
		docs := []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: "i"}}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: "m"}}}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: ""}}}},
			bson.D{{Key: "_id", Value: "d4"}, {Key: "a", Value: bson.A{"Alpha"}}},
			bson.D{{Key: "_id", Value: "d5"}, {Key: "a", Value: bson.Regex{Pattern: "^a", Options: "i"}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("all_regex_ci_matches_stored_regex_and_string", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^a", Options: "i"}}}}}}, []string{"d1", "d4", "d5"})
		})
		t.Run("all_regex_no_opts_excludes_ci_and_m", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^a", Options: ""}}}}}}, []string{"d3"})
		})
	})

	t.Run("AllNaNInequalityParity", func(t *testing.T) {
		coll := client.Database("r55agg").Collection("all_nan_inequality")
		mustDec := func(str string) bson.Decimal128 {
			d, err := bson.ParseDecimal128(str)
			if err != nil {
				t.Fatalf("ParseDecimal128(%q): %v", str, err)
			}
			return d
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{math.NaN()}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{mustDec("NaN")}}},
			bson.D{{Key: "_id", Value: "d3"}, {Key: "a", Value: bson.A{bson.A{math.NaN()}}}},
			bson.D{{Key: "_id", Value: "d4"}, {Key: "a", Value: bson.A{1.5}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("all_float_nan_returns_empty", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{math.NaN()}}}}}, nil)
		})
		t.Run("all_decimal128_nan_returns_empty", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{mustDec("NaN")}}}}}, nil)
		})
		t.Run("all_nested_nan_returns_empty", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{bson.A{math.NaN()}}}}}}, nil)
		})
		t.Run("all_finite_still_matches", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{1.5}}}}}, []string{"d4"})
		})
	})

	t.Run("ScalarElemMatchCompositeDecimal128Parity", func(t *testing.T) {
		coll := client.Database("r55agg").Collection("scalar_em_composite_dec")
		mustDec := func(str string) bson.Decimal128 {
			d, err := bson.ParseDecimal128(str)
			if err != nil {
				t.Fatalf("ParseDecimal128(%q): %v", str, err)
			}
			return d
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d_arr"}, {Key: "a", Value: bson.A{bson.A{mustDec("10")}}}},
			bson.D{{Key: "_id", Value: "d_doc"}, {Key: "a", Value: bson.A{bson.D{{Key: "k", Value: mustDec("10")}}}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("arr_eq_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: bson.A{int32(10)}}}}}}}, []string{"d_arr"})
		})
		t.Run("arr_ne_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$ne", Value: bson.A{int32(10)}}}}}}}, []string{"d_doc"})
		})
		t.Run("arr_in_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$in", Value: bson.A{bson.A{int32(10)}}}}}}}}, []string{"d_arr"})
		})
		t.Run("arr_nin_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$nin", Value: bson.A{bson.A{int32(10)}}}}}}}}, []string{"d_doc"})
		})
		t.Run("arr_gt_5", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: bson.A{int32(5)}}}}}}}, []string{"d_arr"})
		})
		t.Run("arr_lt_5", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$lt", Value: bson.A{int32(5)}}}}}}}, nil)
		})
		t.Run("doc_eq_k10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: bson.D{{Key: "k", Value: int32(10)}}}}}}}}, []string{"d_doc"})
		})
		t.Run("doc_ne_k10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$ne", Value: bson.D{{Key: "k", Value: int32(10)}}}}}}}}, []string{"d_arr"})
		})
		t.Run("doc_in_k10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$in", Value: bson.A{bson.D{{Key: "k", Value: int32(10)}}}}}}}}}, []string{"d_doc"})
		})
		t.Run("doc_gt_k5", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: bson.D{{Key: "k", Value: int32(5)}}}}}}}}, []string{"d_doc"})
		})
		t.Run("doc_lt_k5", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$lt", Value: bson.D{{Key: "k", Value: int32(5)}}}}}}}}, nil)
		})
	})

	t.Run("ScalarElemMatchStoredBSONRegexParity", func(t *testing.T) {
		coll := client.Database("r55agg").Collection("scalar_em_stored_regex")
		docs := []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{bson.Regex{Pattern: "^a", Options: "i"}}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("regex_i_matches", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$regex", Value: "^a"}, {Key: "$options", Value: "i"}}}}}}, []string{"d1"})
		})
		t.Run("regex_m_no_match", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$regex", Value: "^a"}, {Key: "$options", Value: "m"}}}}}}, nil)
		})
		t.Run("regex_no_opts_no_match", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$regex", Value: "^a"}}}}}}, nil)
		})
	})

	t.Run("DocElemMatchDecimal128Parity", func(t *testing.T) {
		coll := client.Database("r55agg").Collection("doc_em_dec128")
		mustDec := func(str string) bson.Decimal128 {
			d, err := bson.ParseDecimal128(str)
			if err != nil {
				t.Fatalf("ParseDecimal128(%q): %v", str, err)
			}
			return d
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: bson.A{bson.D{{Key: "n", Value: mustDec("10")}}}}},
			bson.D{{Key: "_id", Value: "d2"}, {Key: "a", Value: bson.A{bson.D{{Key: "n", Value: mustDec("10")}, {Key: "tag", Value: "ok"}}}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("gt_5", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$gt", Value: int32(5)}}}}}}}}, []string{"d1", "d2"})
		})
		t.Run("lt_5", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$lt", Value: int32(5)}}}}}}}}, nil)
		})
		t.Run("eq_10_implicit", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: int32(10)}}}}}}, []string{"d1", "d2"})
		})
		t.Run("eq_10_explicit_agg", func(t *testing.T) {
			cur, err := coll.Aggregate(ctx, mongo.Pipeline{
				bson.D{{Key: "$match", Value: bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$eq", Value: int32(10)}}}}}}}}}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
				bson.D{{Key: "$limit", Value: 10}},
			})
			if err != nil {
				t.Fatalf("Aggregate: %v", err)
			}
			var res []bson.M
			if err := cur.All(ctx, &res); err != nil {
				t.Fatalf("Aggregate cursor: %v", err)
			}
			var got []string
			for _, d := range res {
				got = append(got, fmt.Sprint(d["_id"]))
			}
			if len(got) != 2 || got[0] != "d1" || got[1] != "d2" {
				t.Fatalf("Aggregate got %v, want [d1 d2]", got)
			}
		})
		t.Run("ne_10", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$ne", Value: int32(10)}}}}}}}}, nil)
		})
		t.Run("in_10_20", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$in", Value: bson.A{int32(10), int32(20)}}}}}}}}}, []string{"d1", "d2"})
		})
		t.Run("gt_5_and_tag_ok", func(t *testing.T) {
			assertFindAggParity(t, coll, bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$gt", Value: int32(5)}}}, {Key: "tag", Value: "ok"}}}}}}, []string{"d2"})
		})
	})
}

func TestMongoGatewayAggregateReviewFixesRound55(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON})
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	assertAggIDs := func(t *testing.T, coll *mongo.Collection, filter bson.D, wantIDs []string) {
		t.Helper()
		aggCur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: filter}},
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: int32(1)}}}},
			{{Key: "$limit", Value: int32(20)}},
		})
		if err != nil {
			t.Fatalf("Aggregate: %v", err)
		}
		var aggRows []bson.M
		if err := aggCur.All(ctx, &aggRows); err != nil {
			t.Fatalf("Aggregate.All: %v", err)
		}
		gotAgg := make([]string, len(aggRows))
		for i, r := range aggRows {
			gotAgg[i] = r["_id"].(string)
		}
		if len(gotAgg) != len(wantIDs) {
			t.Fatalf("Aggregate got %v, want %v", gotAgg, wantIDs)
		}
		for i := range wantIDs {
			if gotAgg[i] != wantIDs[i] {
				t.Fatalf("Aggregate got %v, want %v", gotAgg, wantIDs)
			}
		}
	}

	assertFindAggParity := func(t *testing.T, coll *mongo.Collection, filter bson.D, wantIDs []string) {
		t.Helper()
		findCur, err := coll.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: int32(1)}}))
		if err != nil {
			t.Fatalf("Find: %v", err)
		}
		var findRows []bson.M
		if err := findCur.All(ctx, &findRows); err != nil {
			t.Fatalf("Find.All: %v", err)
		}
		gotFind := make([]string, len(findRows))
		for i, r := range findRows {
			gotFind[i] = r["_id"].(string)
		}
		if len(gotFind) != len(wantIDs) {
			t.Fatalf("Find got %v, want %v", gotFind, wantIDs)
		}
		for i := range wantIDs {
			if gotFind[i] != wantIDs[i] {
				t.Fatalf("Find got %v, want %v", gotFind, wantIDs)
			}
		}
		assertAggIDs(t, coll, filter, wantIDs)
	}

	t.Run("DocElemMatchEmptyArrayTraversal", func(t *testing.T) {
		coll := client.Database("r55agg_p2").Collection("empty_arr_trav")
		mustDec := func(str string) bson.Decimal128 {
			d, err := bson.ParseDecimal128(str)
			if err != nil {
				t.Fatalf("ParseDecimal128(%q): %v", str, err)
			}
			return d
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "d_empty"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{}}}}}},
			bson.D{{Key: "_id", Value: "d_empty_dec"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{}}, {Key: "d", Value: mustDec("1")}}}}},
			bson.D{{Key: "_id", Value: "d_missing"}, {Key: "a", Value: bson.A{bson.D{{Key: "c", Value: int32(1)}}}}},
			bson.D{{Key: "_id", Value: "d_missing_dec"}, {Key: "a", Value: bson.A{bson.D{{Key: "c", Value: int32(1)}, {Key: "d", Value: mustDec("1")}}}}},
			bson.D{{Key: "_id", Value: "d_missing_sub"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "y", Value: int32(1)}}}}}}}},
			bson.D{{Key: "_id", Value: "d_scalar"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{int32(1)}}}}}},
			bson.D{{Key: "_id", Value: "d_leaf_empty"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "x", Value: bson.A{}}}}}}}}},
			bson.D{{Key: "_id", Value: "d_null"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "x", Value: nil}}}}}}}},
			bson.D{{Key: "_id", Value: "d_val"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "x", Value: int32(1)}}}}}}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("eq_null_parity", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: nil}}}}}},
				[]string{"d_missing", "d_missing_dec", "d_missing_sub", "d_null"},
			)
		})
		t.Run("in_null_parity", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: bson.D{{Key: "$in", Value: bson.A{nil}}}}}}}}},
				[]string{"d_missing", "d_missing_dec", "d_missing_sub", "d_null"},
			)
		})
		t.Run("nin_null_parity", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}}}}},
				[]string{"d_empty", "d_empty_dec", "d_leaf_empty", "d_scalar", "d_val"},
			)
		})
		t.Run("ne_null_agg", func(t *testing.T) {
			assertAggIDs(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: bson.D{{Key: "$ne", Value: nil}}}}}}}},
				[]string{"d_empty", "d_empty_dec", "d_leaf_empty", "d_scalar", "d_val"},
			)
		})
		t.Run("exists_true_agg", func(t *testing.T) {
			assertAggIDs(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: bson.D{{Key: "$exists", Value: true}}}}}}}},
				[]string{"d_leaf_empty", "d_null", "d_val"},
			)
		})
		t.Run("exists_false_agg", func(t *testing.T) {
			assertAggIDs(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: bson.D{{Key: "$exists", Value: false}}}}}}}},
				[]string{"d_empty", "d_empty_dec", "d_missing", "d_missing_dec", "d_missing_sub", "d_scalar"},
			)
		})
		// Also verify Find parity on a collection without array-valued b (only missing b) for $ne:null and $exists.
		collMissingOnly := client.Database("r55agg_p2").Collection("missing_only")
		if _, err := collMissingOnly.InsertMany(ctx, []any{
			bson.D{{Key: "_id", Value: "m1"}, {Key: "a", Value: bson.A{bson.D{{Key: "c", Value: int32(1)}}}}},
			bson.D{{Key: "_id", Value: "m2"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.D{{Key: "x", Value: int32(1)}}}}}}},
		}); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("missing_only_ne_null_parity", func(t *testing.T) {
			assertFindAggParity(t, collMissingOnly,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: bson.D{{Key: "$ne", Value: nil}}}}}}}},
				[]string{"m2"},
			)
		})
		t.Run("missing_only_exists_true_parity", func(t *testing.T) {
			assertFindAggParity(t, collMissingOnly,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: bson.D{{Key: "$exists", Value: true}}}}}}}},
				[]string{"m2"},
			)
		})
		t.Run("missing_only_exists_false_parity", func(t *testing.T) {
			assertFindAggParity(t, collMissingOnly,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.x", Value: bson.D{{Key: "$exists", Value: false}}}}}}}},
				[]string{"m1"},
			)
		})
	})

	t.Run("ElemMatchSizeDecimal128Parity", func(t *testing.T) {
		coll := client.Database("r55agg_p2").Collection("em_size_dec128")
		mustDec := func(str string) bson.Decimal128 {
			d, err := bson.ParseDecimal128(str)
			if err != nil {
				t.Fatalf("ParseDecimal128(%q): %v", str, err)
			}
			return d
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "scalar_arr1"}, {Key: "a", Value: bson.A{bson.A{mustDec("10")}}}},
			bson.D{{Key: "_id", Value: "scalar_nonarr"}, {Key: "a", Value: bson.A{mustDec("10")}}},
			bson.D{{Key: "_id", Value: "doc_arr1"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{mustDec("10")}}}}}},
			bson.D{{Key: "_id", Value: "doc_nonarr"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: mustDec("10")}}}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("scalar_size_1", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$size", Value: int32(1)}}}}}},
				[]string{"scalar_arr1"},
			)
		})
		t.Run("scalar_size_2", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$size", Value: int32(2)}}}}}},
				nil,
			)
		})
		t.Run("doc_size_1", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b", Value: bson.D{{Key: "$size", Value: int32(1)}}}}}}}},
				[]string{"doc_arr1"},
			)
		})
		t.Run("doc_size_2", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b", Value: bson.D{{Key: "$size", Value: int32(2)}}}}}}}},
				nil,
			)
		})
	})

	t.Run("ScalarElemMatchExistsDecimal128Parity", func(t *testing.T) {
		coll := client.Database("r55agg_p2").Collection("scalar_em_exists_dec128")
		mustDec := func(str string) bson.Decimal128 {
			d, err := bson.ParseDecimal128(str)
			if err != nil {
				t.Fatalf("ParseDecimal128(%q): %v", str, err)
			}
			return d
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "dec"}, {Key: "a", Value: bson.A{mustDec("10")}}},
			bson.D{{Key: "_id", Value: "empty"}, {Key: "a", Value: bson.A{}}},
			bson.D{{Key: "_id", Value: "null_elem"}, {Key: "a", Value: bson.A{nil}}},
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			t.Fatalf("InsertMany: %v", err)
		}
		t.Run("exists_true", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$exists", Value: true}}}}}},
				[]string{"dec", "null_elem"},
			)
		})
		t.Run("exists_false", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$exists", Value: false}}}}}},
				nil,
			)
		})
		t.Run("eq_null", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$eq", Value: nil}}}}}},
				[]string{"null_elem"},
			)
		})
		t.Run("ne_null", func(t *testing.T) {
			assertFindAggParity(t, coll,
				bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$ne", Value: nil}}}}}},
				[]string{"dec"},
			)
		})
	})
}
