package query_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openClickBenchColumnarTestFixtures(tb testing.TB, rowCount int) (*collections.CollectionManager, *collections.Collection, *collections.Collection, *collections.Collection, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "hits_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create hits_row: %v", err)
	}

	var sidecarOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "AdvEngineID", "path": "AdvEngineID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "owner": "typed_column_part"}
			]
		}
	}`), &sidecarOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal sidecarOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "hits_sidecar",
		Options: sidecarOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create hits_sidecar: %v", err)
	}

	var shreddedOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "AdvEngineID", "path": "AdvEngineID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "owner": "typed_column_part"}
			]
		}
	}`), &shreddedOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal shreddedOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "hits_shredded",
		Options: shreddedOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create hits_shredded: %v", err)
	}

	rowCol, err := mgr.OpenCollection("hits_row")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open hits_row: %v", err)
	}
	sidecarCol, err := mgr.OpenCollection("hits_sidecar")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open hits_sidecar: %v", err)
	}
	shreddedCol, err := mgr.OpenCollection("hits_shredded")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open hits_shredded: %v", err)
	}

	phrases := []string{"", "google maps", "treedb", "google search", "rayforce", "clickhouse", "golang"}
	titles := []string{"Home", "Search Results", "News", "Docs", "Blog"}
	const batchSize = 512
	for base := 0; base < rowCount; base += batchSize {
		end := base + batchSize
		if end > rowCount {
			end = rowCount
		}
		ids := make([][]byte, 0, end-base)
		docs := make([][]byte, 0, end-base)
		for i := base; i < end; i++ {
			counterID := int64(10 + (i % 60))
			if i%10 == 0 {
				counterID = 62
			}
			adv := int64(0)
			if i%7 == 0 {
				adv = int64(1 + (i % 5))
			}
			docMap := map[string]any{
				"CounterID":       counterID,
				"AdvEngineID":     adv,
				"ResolutionWidth": int64(1024 + (i%5)*256),
				"EventTime":       int64(1700000000 + i*3),
				"SearchPhrase":    phrases[i%len(phrases)],
				"Title":           titles[i%len(titles)],
			}
			raw, err := json.Marshal(docMap)
			if err != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				tb.Fatalf("marshal doc: %v", err)
			}
			ids = append(ids, []byte(fmt.Sprintf("hit-%08d", i)))
			docs = append(docs, raw)
		}
		for _, col := range []*collections.Collection{rowCol, sidecarCol, shreddedCol} {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				tb.Fatalf("InsertBatch(%s): %v", col.Name(), err)
			}
		}
	}
	for _, col := range []*collections.Collection{rowCol, sidecarCol, shreddedCol} {
		if err := col.Flush(); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("Flush(%s): %v", col.Name(), err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("Checkpoint: %v", err)
	}

	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
	return mgr, rowCol, sidecarCol, shreddedCol, cleanup
}

func binExpr(op query.BinaryOp, left, right *query.Expr) *query.Expr {
	return &query.Expr{Kind: query.ExprBinary, BinOp: op, Left: left, Right: right}
}

func likeExpr(left *query.Expr, pat string) *query.Expr {
	return &query.Expr{Kind: query.ExprLike, Child: left, Pattern: pat}
}

func TestClickBenchColumnarScanRouteAndParity(t *testing.T) {
	ctx := context.Background()
	mgr, rowCol, sidecarCol, shreddedCol, cleanup := openClickBenchColumnarTestFixtures(t, 2000)
	defer cleanup()

	queries := []struct {
		name string
		plan query.QueryPlan
	}{
		{
			name: "Q00_count_star",
			plan: query.QueryPlan{
				GroupBy: &query.GroupBySpec{
					Aggs: []query.AggSpec{{Name: "c", Op: query.AggCountStar}},
				},
			},
		},
		{
			name: "Q01_filtered_count",
			plan: query.QueryPlan{
				Filter: binExpr(query.OpNeq, query.Field("AdvEngineID"), query.Lit(query.Int64Value(0))),
				GroupBy: &query.GroupBySpec{
					Aggs: []query.AggSpec{{Name: "c", Op: query.AggCountStar}},
				},
			},
		},
		{
			name: "Q02_sum_count_avg",
			plan: query.QueryPlan{
				GroupBy: &query.GroupBySpec{
					Aggs: []query.AggSpec{
						{Name: "s", Op: query.AggSum, Expr: query.Field("AdvEngineID")},
						{Name: "c", Op: query.AggCountStar},
						{Name: "a", Op: query.AggAvg, Expr: query.Field("ResolutionWidth")},
					},
				},
			},
		},
		{
			name: "Q22_like_groupby_topk",
			plan: query.QueryPlan{
				Filter: binExpr(query.OpAnd,
					binExpr(query.OpEq, query.Field("CounterID"), query.Lit(query.Int64Value(62))),
					likeExpr(query.Field("SearchPhrase"), "%google%"),
				),
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{
						{Name: "CounterID", Expr: query.Field("CounterID")},
						{Name: "SearchPhrase", Expr: query.Field("SearchPhrase")},
					},
					Aggs: []query.AggSpec{{Name: "c", Op: query.AggCountStar}},
				},
				OrderBy: []query.OrderBySpec{
					{Field: "c", Desc: true},
					{Field: "SearchPhrase", Desc: false},
				},
				Limit: 5,
			},
		},
		{
			name: "Q24_filter_orderby_limit",
			plan: query.QueryPlan{
				Filter: binExpr(query.OpEq, query.Field("CounterID"), query.Lit(query.Int64Value(62))),
				PostProject: []query.NamedExpr{
					{Name: "EventTime", Expr: query.Field("EventTime")},
					{Name: "Title", Expr: query.Field("Title")},
				},
				OrderBy: []query.OrderBySpec{{Field: "EventTime", Desc: false}},
				Limit:   3,
			},
		},
		{
			name: "unordered_limit_early_stop",
			plan: query.QueryPlan{
				PostProject: []query.NamedExpr{
					{Name: "CounterID", Expr: query.Field("CounterID")},
				},
				Limit: 5,
			},
		},
	}

	opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			rowPlan, err := query.Compile(rowCol, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rowPlan.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			for _, col := range []*collections.Collection{sidecarCol, shreddedCol} {
				colPlan, err := query.Compile(col, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("compile %s: %v", col.Name(), err)
				}
				if colPlan.Explain().Route != query.RouteColumnarScan {
					t.Fatalf("%s: route=%s want %s (notes=%v)", col.Name(), colPlan.Explain().Route, query.RouteColumnarScan, colPlan.Explain().Notes)
				}
				got, err := colPlan.Execute(ctx)
				if err != nil {
					t.Fatalf("exec %s: %v", col.Name(), err)
				}
				if got.Stats.Route != query.RouteColumnarScan {
					t.Fatalf("%s: stats.Route=%s want %s", col.Name(), got.Stats.Route, query.RouteColumnarScan)
				}
				if got.Stats.PrimaryDocsRead != 0 {
					t.Fatalf("%s: PrimaryDocsRead=%d want 0", col.Name(), got.Stats.PrimaryDocsRead)
				}
				if len(got.Rows) != len(want.Rows) {
					t.Fatalf("%s: rows=%d want %d", col.Name(), len(got.Rows), len(want.Rows))
				}
				if tc.name == "unordered_limit_early_stop" {
					for ri := range got.Rows {
						if len(got.Rows[ri].ID) == 0 {
							t.Fatalf("%s row %d: expected non-empty Row.ID on unordered limit", col.Name(), ri)
						}
					}
					continue
				}
				for ri := range want.Rows {
					if string(got.Rows[ri].ID) != string(want.Rows[ri].ID) {
						t.Fatalf("%s row %d: ID=%q want %q", col.Name(), ri, got.Rows[ri].ID, want.Rows[ri].ID)
					}
					if len(got.Rows[ri].Values) != len(want.Rows[ri].Values) {
						t.Fatalf("%s row %d: cols=%d want %d", col.Name(), ri, len(got.Rows[ri].Values), len(want.Rows[ri].Values))
					}
					for ci := range want.Rows[ri].Values {
						if !query.ValuesEqualForGroup(got.Rows[ri].Values[ci], want.Rows[ri].Values[ci], query.NullSemanticsSQL) {
							t.Fatalf("%s row %d col %d: got %+v want %+v", col.Name(), ri, ci, got.Rows[ri].Values[ci], want.Rows[ri].Values[ci])
						}
					}
				}
			}
		})
	}

	// Verify empty typed-storage collection (no active manifest yet) falls back cleanly.
	t.Run("empty_collection_fallback", func(t *testing.T) {
		var emptyOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}`), &emptyOpts); err != nil {
			t.Fatalf("unmarshal emptyOpts: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "hits_empty_cb0",
			Options: emptyOpts,
		}); err != nil {
			t.Fatalf("CreateCollection(hits_empty_cb0): %v", err)
		}
		emptyCol, err := mgr.OpenCollection("hits_empty_cb0")
		if err != nil {
			t.Fatalf("Collection(hits_empty_cb0): %v", err)
		}
		p := query.QueryPlan{
			PostProject: []query.NamedExpr{{Name: "CounterID", Expr: query.Field("CounterID")}},
			Limit:       5,
		}
		cp, err := query.Compile(emptyCol, mgr, p, opts)
		if err != nil {
			t.Fatalf("compile empty: %v", err)
		}
		got, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec empty: %v", err)
		}
		if len(got.Rows) != 0 {
			t.Fatalf("empty rows=%d want 0", len(got.Rows))
		}
	})

	// Verify single-worker LIMIT 3 with MaxScanDocs 3 stops immediately after staging 3 rows.
	t.Run("limit_exact_max_scan_docs", func(t *testing.T) {
		p := query.QueryPlan{
			PostProject: []query.NamedExpr{
				{Name: "Title", Expr: query.Field("Title")},
			},
			Limit: 3,
		}
		scanOpts := query.QueryOptions{
			NullSemantics: query.NullSemanticsSQL,
			Workers:       1,
			MaxScanDocs:   3,
		}
		for _, col := range []*collections.Collection{sidecarCol, shreddedCol} {
			colPlan, err := query.Compile(col, mgr, p, scanOpts)
			if err != nil {
				t.Fatalf("compile %s: %v", col.Name(), err)
			}
			got, err := colPlan.Execute(ctx)
			if err != nil {
				t.Fatalf("exec %s: %v", col.Name(), err)
			}
			if got.Stats.Route != query.RouteColumnarScan {
				t.Fatalf("%s: route=%s want %s", col.Name(), got.Stats.Route, query.RouteColumnarScan)
			}
			if len(got.Rows) != 3 {
				t.Fatalf("%s: rows=%d want 3", col.Name(), len(got.Rows))
			}
			for ri := range got.Rows {
				if len(got.Rows[ri].ID) == 0 {
					t.Fatalf("%s row %d: expected non-empty Row.ID", col.Name(), ri)
				}
			}
		}
	})

	// Verify SQL driver routes transparently and matches row results.
	t.Run("sql_driver_parity", func(t *testing.T) {
		sqlDB := tdbsql.OpenDB(mgr)
		defer func() { _ = sqlDB.Close() }()
		var rowSum, rowCnt int64
		var rowAvg float64
		if err := sqlDB.QueryRowContext(ctx, `SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits_row`).Scan(&rowSum, &rowCnt, &rowAvg); err != nil {
			t.Fatalf("sql hits_row: %v", err)
		}
		for _, tbl := range []string{"hits_sidecar", "hits_shredded"} {
			var gotSum, gotCnt int64
			var gotAvg float64
			if err := sqlDB.QueryRowContext(ctx, fmt.Sprintf(`SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM %s`, tbl)).Scan(&gotSum, &gotCnt, &gotAvg); err != nil {
				t.Fatalf("sql %s: %v", tbl, err)
			}
			if gotSum != rowSum || gotCnt != rowCnt || gotAvg != rowAvg {
				t.Fatalf("sql %s: got (%d,%d,%v) want (%d,%d,%v)", tbl, gotSum, gotCnt, gotAvg, rowSum, rowCnt, rowAvg)
			}
		}
	})
	// Verify mutable update + delete parity on RouteColumnarScan.
	t.Run("mutable_update_delete_parity", func(t *testing.T) {
		updDoc := []byte(`{"CounterID":62,"AdvEngineID":99,"ResolutionWidth":2048,"EventTime":1700000001,"SearchPhrase":"google updated","Title":"Updated"}`)
		for _, col := range []*collections.Collection{rowCol, sidecarCol, shreddedCol} {
			if _, _, err := col.Update([]byte("hit-00000000"), func([]byte) ([]byte, bool, error) { return updDoc, true, nil }); err != nil {
				t.Fatalf("Update(%s): %v", col.Name(), err)
			}
			if err := col.Delete([]byte("hit-00000010")); err != nil {
				t.Fatalf("Delete(%s): %v", col.Name(), err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush(%s): %v", col.Name(), err)
			}
		}

		q2Plan := queries[2].plan // SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth)
		rowPlan, err := query.Compile(rowCol, mgr, q2Plan, opts)
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		want, err := rowPlan.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}
		for _, col := range []*collections.Collection{sidecarCol, shreddedCol} {
			colPlan, err := query.Compile(col, mgr, q2Plan, opts)
			if err != nil {
				t.Fatalf("compile %s: %v", col.Name(), err)
			}
			got, err := colPlan.Execute(ctx)
			if err != nil {
				t.Fatalf("exec %s: %v", col.Name(), err)
			}
			if got.Stats.Route != query.RouteColumnarScan {
				t.Fatalf("%s mutable: stats.Route=%s want %s", col.Name(), got.Stats.Route, query.RouteColumnarScan)
			}
			if got.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("%s mutable: PrimaryDocsRead=%d want 0", col.Name(), got.Stats.PrimaryDocsRead)
			}
			if len(got.Rows) != len(want.Rows) {
				t.Fatalf("%s mutable: rows=%d want %d", col.Name(), len(got.Rows), len(want.Rows))
			}
			for ci := range want.Rows[0].Values {
				if !query.ValuesEqualForGroup(got.Rows[0].Values[ci], want.Rows[0].Values[ci], query.NullSemanticsSQL) {
					t.Fatalf("%s mutable col %d: got %+v want %+v", col.Name(), ci, got.Rows[0].Values[ci], want.Rows[0].Values[ci])
				}
			}
		}
	})
}

func BenchmarkClickBenchColumnarVsRowScan(b *testing.B) {
	ctx := context.Background()
	mgr, rowCol, sidecarCol, shreddedCol, cleanup := openClickBenchColumnarTestFixtures(b, 20000)
	defer cleanup()

	q2Plan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "s", Op: query.AggSum, Expr: query.Field("AdvEngineID")},
				{Name: "c", Op: query.AggCountStar},
				{Name: "a", Op: query.AggAvg, Expr: query.Field("ResolutionWidth")},
			},
		},
	}
	q22Plan := query.QueryPlan{
		Filter: binExpr(query.OpAnd,
			binExpr(query.OpEq, query.Field("CounterID"), query.Lit(query.Int64Value(62))),
			likeExpr(query.Field("SearchPhrase"), "%google%"),
		),
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{
				{Name: "CounterID", Expr: query.Field("CounterID")},
				{Name: "SearchPhrase", Expr: query.Field("SearchPhrase")},
			},
			Aggs: []query.AggSpec{{Name: "c", Op: query.AggCountStar}},
		},
		OrderBy: []query.OrderBySpec{{Field: "c", Desc: true}},
		Limit:   5,
	}

	opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}
	for _, qcase := range []struct {
		name string
		plan query.QueryPlan
	}{
		{"Q02_SumCountAvg", q2Plan},
		{"Q22_LikeGroupBy", q22Plan},
	} {
		for _, col := range []*collections.Collection{rowCol, sidecarCol, shreddedCol} {
			b.Run(qcase.name+"/"+col.Name(), func(b *testing.B) {
				cp, err := query.Compile(col, mgr, qcase.plan, opts)
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := cp.Execute(ctx)
					if err != nil {
						b.Fatal(err)
					}
					if len(res.Rows) == 0 {
						b.Fatal("empty rows")
					}
				}
			})
		}
	}
}
