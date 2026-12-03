package query_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func BenchmarkQueryEngineRoutes(b *testing.B) {
	const numDocs = 100_000
	ctx := context.Background()

	// Build shared 100k-doc dataset once across sub-benchmarks.
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}()

	// 1. Main 100k collection with secondary indexes + column sidecars.
	var colOpts collections.CollectionOptions
	rawOpts := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "durable-only",
			"columns": [
				{"name": "region", "path": "region", "value_type": "string", "dictionary": true},
				{"name": "score", "path": "score", "value_type": "int64"}
			]
		}
	}`
	if err := json.Unmarshal([]byte(rawOpts), &colOpts); err != nil {
		b.Fatalf("unmarshal colOpts: %v", err)
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "events",
		Options: colOpts,
		Indexes: []collections.IndexDefinition{
			{
				Name:      "idx_region_score",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "region", Direction: 1},
					{Field: "score", Direction: 1},
				},
			},
			{
				Name:      "idx_uid",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "uid", Direction: 1},
				},
			},
		},
	}); err != nil {
		b.Fatalf("create events: %v", err)
	}

	// 2. Second collection for Lookup benchmark (500 orders joining into 100k indexed events).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "orders",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		b.Fatalf("create orders: %v", err)
	}

	eventsCol, err := mgr.OpenCollection("events")
	if err != nil {
		b.Fatalf("open events: %v", err)
	}
	ordersCol, err := mgr.OpenCollection("orders")
	if err != nil {
		b.Fatalf("open orders: %v", err)
	}

	// 3. Dedicated indexed row collection (without column sidecars) so RouteCoveringIndex
	// is chosen cleanly over RouteColumnSidecar for covering-index benchmarks.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "events_idx_only",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{
			{
				Name:      "idx_region_score",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "region", Direction: 1},
					{Field: "score", Direction: 1},
				},
			},
		},
	}); err != nil {
		b.Fatalf("create events_idx_only: %v", err)
	}
	idxOnlyCol, err := mgr.OpenCollection("events_idx_only")
	if err != nil {
		b.Fatalf("open events_idx_only: %v", err)
	}

	regions := []string{"us-east", "us-west", "eu-west", "eu-central", "ap-south", "ap-east", "sa-east", "ca-central"}
	pad := strings.Repeat("p", 160)
	const batchSize = 2000
	ids := make([][]byte, 0, batchSize)
	docs := make([][]byte, 0, batchSize)
	for i := 0; i < numDocs; i++ {
		reg := regions[i%len(regions)]
		score := int64((i*7919)%100000 + 1)
		ids = append(ids, []byte(fmt.Sprintf("ev-%06d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"uid":"u-%06d","region":%q,"score":%d,"pad":%q}`, i, reg, score, pad)))
		if len(ids) == batchSize {
			if _, err := eventsCol.InsertBatch(ids, docs); err != nil {
				b.Fatalf("insert events batch: %v", err)
			}
			if _, err := idxOnlyCol.InsertBatch(ids, docs); err != nil {
				b.Fatalf("insert idxOnly batch: %v", err)
			}
			ids = ids[:0]
			docs = docs[:0]
		}
	}
	if err := eventsCol.Flush(); err != nil {
		b.Fatalf("flush events: %v", err)
	}
	if err := idxOnlyCol.Flush(); err != nil {
		b.Fatalf("flush idxOnly: %v", err)
	}

	orderIDs := make([][]byte, 500)
	orderDocs := make([][]byte, 500)
	for i := 0; i < 500; i++ {
		orderIDs[i] = []byte(fmt.Sprintf("ord-%04d", i))
		orderDocs[i] = []byte(fmt.Sprintf(`{"uid":"u-%06d","amount":%d}`, i*197, (i+1)*10))
	}
	if _, err := ordersCol.InsertBatch(orderIDs, orderDocs); err != nil {
		b.Fatalf("insert orders: %v", err)
	}
	if err := ordersCol.Flush(); err != nil {
		b.Fatalf("flush orders: %v", err)
	}

	b.Run("RouteColumnSidecar", func(b *testing.B) {
		cp, err := query.Compile(eventsCol, mgr, query.QueryPlan{
			CollectionName: "events",
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "region", Expr: query.Field("region")}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
			OrderBy: []query.OrderBySpec{{Field: "region"}},
		}, query.QueryOptions{})
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteColumnSidecar {
			b.Fatalf("expected RouteColumnSidecar, got %s", cp.Explain().Route)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var lastStats query.ExecutionStats
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("exec: %v", err)
			}
			if len(res.Rows) != len(regions) {
				b.Fatalf("got %d groups, want %d", len(res.Rows), len(regions))
			}
			lastStats = res.Stats
		}
		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
		b.ReportMetric(float64(lastStats.PrimaryDocsRead), "primary_docs_read")
		b.ReportMetric(float64(lastStats.RowsExamined), "rows_examined")
	})

	b.Run("RouteCoveringIndex", func(b *testing.B) {
		cp, err := query.Compile(idxOnlyCol, mgr, query.QueryPlan{
			CollectionName: "events_idx_only",
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "region", Expr: query.Field("region")}},
				Aggs: []query.AggSpec{
					{Name: "cnt", Op: query.AggCountStar},
					{Name: "min_s", Op: query.AggMin, Expr: query.Field("score")},
					{Name: "max_s", Op: query.AggMax, Expr: query.Field("score")},
				},
			},
		}, query.QueryOptions{})
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteCoveringIndex {
			b.Fatalf("expected RouteCoveringIndex, got %s", cp.Explain().Route)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var lastStats query.ExecutionStats
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("exec: %v", err)
			}
			if res.Stats.PrimaryDocsRead != 0 {
				b.Fatalf("expected PrimaryDocsRead == 0, got %d", res.Stats.PrimaryDocsRead)
			}
			lastStats = res.Stats
		}
		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
		b.ReportMetric(float64(lastStats.PrimaryDocsRead), "primary_docs_read")
		b.ReportMetric(float64(lastStats.RowsExamined), "rows_examined")
	})

	b.Run("RouteLateMaterializedTopN", func(b *testing.B) {
		cp, err := query.Compile(idxOnlyCol, mgr, query.QueryPlan{
			CollectionName: "events_idx_only",
			Filter:         query.Eq(query.Field("region"), query.Lit(query.StringValue("us-east"))),
			OrderBy:        []query.OrderBySpec{{Field: "score", Desc: true}},
			Limit:          20,
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}, {Name: "score", Expr: query.Field("score")}},
		}, query.QueryOptions{})
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteLateMaterializedTopN {
			b.Fatalf("expected RouteLateMaterializedTopN, got %s", cp.Explain().Route)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var lastStats query.ExecutionStats
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("exec: %v", err)
			}
			if len(res.Rows) != 20 {
				b.Fatalf("expected 20 rows, got %d", len(res.Rows))
			}
			if res.Stats.FullDocsMaterialized != 20 {
				b.Fatalf("expected FullDocsMaterialized == 20, got %d", res.Stats.FullDocsMaterialized)
			}
			lastStats = res.Stats
		}
		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
		b.ReportMetric(float64(lastStats.FullDocsMaterialized), "full_docs_mat")
		b.ReportMetric(float64(lastStats.RowsExamined), "rows_examined")
	})

	b.Run("RouteParallelProjectedScan_GroupBy", func(b *testing.B) {
		cp, err := query.Compile(idxOnlyCol, mgr, query.QueryPlan{
			CollectionName: "events_idx_only",
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "region", Expr: query.Field("region")}},
				Aggs: []query.AggSpec{
					{Name: "cnt", Op: query.AggCountStar},
					{Name: "sum_s", Op: query.AggSum, Expr: query.Field("score")},
					{Name: "avg_s", Op: query.AggAvg, Expr: query.Field("score")},
					{Name: "min_s", Op: query.AggMin, Expr: query.Field("score")},
					{Name: "max_s", Op: query.AggMax, Expr: query.Field("score")},
				},
			},
			OrderBy: []query.OrderBySpec{{Field: "region"}},
		}, query.QueryOptions{})
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteParallelProjectedScan {
			b.Fatalf("expected RouteParallelProjectedScan, got %s", cp.Explain().Route)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var lastStats query.ExecutionStats
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("exec: %v", err)
			}
			if len(res.Rows) != len(regions) {
				b.Fatalf("got %d groups, want %d", len(res.Rows), len(regions))
			}
			lastStats = res.Stats
		}
		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
		b.ReportMetric(float64(lastStats.GroupsCreated), "groups")
		b.ReportMetric(float64(lastStats.RowsExamined), "rows_examined")
	})

	b.Run("Lookup_IndexedInBatch", func(b *testing.B) {
		cp, err := query.Compile(ordersCol, mgr, query.QueryPlan{
			CollectionName: "orders",
			Lookup: &query.LookupSpec{
				ForeignCollection: "events",
				LocalField:        "uid",
				ForeignField:      "uid",
				As:                "ev",
				JoinKind:          query.JoinInner,
				ForeignFields:     []string{"region", "score"},
			},
		}, query.QueryOptions{})
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var lastStats query.ExecutionStats
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("exec: %v", err)
			}
			if len(res.Rows) != 500 {
				b.Fatalf("expected 500 joined rows, got %d", len(res.Rows))
			}
			lastStats = res.Stats
		}
		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/sec")
		b.ReportMetric(float64(lastStats.IndexCandidates), "idx_candidates")
		b.ReportMetric(float64(lastStats.PrimaryDocsRead), "primary_docs_read")
	})
}
