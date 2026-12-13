package query

import (
	"context"
	"fmt"
	"math"
	"testing"
)

func TestColumnarRadixGroupBy_DictPreAggMultiPartAndEdgeCases(t *testing.T) {
	// Build a multi-part dataset (>6500 rows across multiple InsertBatch calls)
	// with skewed keys, high-cardinality keys, NULLs, empty strings, extreme
	// int64 values (128-bit sum overflow), and float64 values.
	const totalRows = 6500
	rows := make([]map[string]any, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		var url any
		switch {
		case i%29 == 0:
			url = nil
		case i%31 == 0:
			url = ""
		case i%3 == 0:
			// Hot skewed keys present across every part.
			url = fmt.Sprintf("https://hot.example/%d", i%17)
		default:
			// Higher-cardinality keys spanning parts.
			url = fmt.Sprintf("https://longtail.example/p/%d", i%911)
		}

		var phrase any
		switch {
		case i%23 == 0:
			phrase = nil
		case i%19 == 0:
			phrase = ""
		default:
			phrase = fmt.Sprintf("q-%d", i%131)
		}

		var plainTag any
		if i%27 == 0 {
			plainTag = nil
		} else {
			plainTag = fmt.Sprintf("plain-%d", i%97)
		}

		var bigVal any = int64(math.MaxInt64/100) * int64((i%5)-2)
		if i%13 == 0 {
			bigVal = nil
		}
		var score any = float64((i%21)-10) * 1.25
		if i%17 == 0 {
			score = nil
		}
		var resW any = int64(640 + (i%8)*160)
		if i%11 == 0 {
			resW = nil
		}
		var isRef any = int64(i % 2)
		if i%37 == 0 {
			isRef = nil
		}

		rows = append(rows, map[string]any{
			"WatchID":         int64(100000 + (i % 701)),
			"UserID":          int64(2000 + (i % 193)),
			"ClientIP":        int64(500 + (i % 61)),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       isRef,
			"ResolutionWidth": resW,
			"BigVal":          bigVal,
			"Score":           score,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/60)%24, i%60, i%59),
			"SearchPhrase":    phrase,
			"URL":             url,
			"PlainTag":        plainTag,
		})
	}

	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	cases := []struct {
		name    string
		plan    QueryPlan
		opts    QueryOptions
		ordered bool
		empty   bool
	}{
		{
			name: "dict_str_all_aggs_sql_topk_desc",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggCount, Expr: Field("ResolutionWidth"), Name: "cnt_rw"},
						{Op: AggSum, Expr: Field("BigVal"), Name: "sum_big"},
						{Op: AggAvg, Expr: Field("ResolutionWidth"), Name: "avg_rw"},
						{Op: AggMin, Expr: Field("ResolutionWidth"), Name: "min_rw"},
						{Op: AggMax, Expr: Field("ResolutionWidth"), Name: "max_rw"},
						{Op: AggSum, Expr: Field("Score"), Name: "sum_sc"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
						{Op: AggMin, Expr: Field("Score"), Name: "min_sc"},
						{Op: AggMax, Expr: Field("Score"), Name: "max_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("URL"), NullsLast: true},
				},
				Limit: 20,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, ExactIntSumString: true},
			ordered: true,
		},
		{
			name: "dict_str_all_aggs_mongo_topk_asc_avg",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
						{Op: AggMin, Expr: Field("Score"), Name: "min_sc"},
						{Op: AggMax, Expr: Field("Score"), Name: "max_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("avg_sc"), Desc: false, NullsLast: true},
					{Expr: Field("URL"), NullsLast: true},
				},
				Limit: 15,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsMongo, Workers: 4},
			ordered: true,
		},
		{
			name: "dict_str_selective_filter_count_star_sparse_gen",
			plan: QueryPlan{
				Filter: Bin(OpEq, Field("SearchEngineID"), Lit(Int64Value(3))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("URL"), NullsLast: true},
				},
				Limit: 10,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "dict_str_selective_filter_multi_agg",
			plan: QueryPlan{
				Filter: Bin(OpEq, Field("SearchEngineID"), Lit(Int64Value(2))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggMin, Expr: Field("Score"), Name: "min_sc"},
						{Op: AggMax, Expr: Field("Score"), Name: "max_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("sum_rw"), Desc: true, NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 15,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "dict_str_zero_aggs_distinct",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
				},
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: false,
		},
		{
			name: "plain_nondict_str_multi_agg_fallback",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "PlainTag", Expr: Field("PlainTag")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("sum_rw"), Desc: true, NullsLast: true},
					{Expr: Field("PlainTag"), NullsLast: true},
				},
				Limit: 15,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "dict_str_multi_agg_tight_memory_spill",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggMin, Expr: Field("ResolutionWidth"), Name: "min_rw"},
						{Op: AggMax, Expr: Field("ResolutionWidth"), Name: "max_rw"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("URL"), NullsLast: true},
				},
				Limit: 10,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 64 * 1024},
			ordered: true,
		},
		{
			name: "dict_str_multi_agg_many_workers_tight_budget_fallback",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("URL"), NullsLast: true},
				},
				Limit: 10,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 64 * 1024},
			ordered: true,
		},
		{
			name: "int64_str_dense_count_star",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("UserID"), NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 15,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_extract_str_count_star",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("UserID"), NullsLast: true},
					{Expr: Field("m"), NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 15,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "filter_matches_zero_rows_dict_str_multi_agg",
			plan: QueryPlan{
				Filter: Bin(OpEq, Field("SearchEngineID"), Lit(Int64Value(999999))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
					},
				},
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: false,
		},
		{
			name: "empty_collection_dict_str_multi_agg",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
					},
				},
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: false,
			empty:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			targetCol := fx.colCol
			if tc.empty {
				targetCol = fx.empty
			}
			got, _, tel := runPlanWithRadixToggle(t, targetCol, fx.mgr, tc.plan, tc.opts, false)
			if !tc.empty && tel.partitions == 0 {
				t.Fatalf("%s: expected radix path to execute, got telemetry=%+v", tc.name, tel)
			}
			// Compare against non-radix baseline (with unlimited memory so baseline never OOMs on tight-budget tests).
			wantOpts := tc.opts
			wantOpts.MaxMemoryBytes = 0
			want, _, _ := runPlanWithRadixToggle(t, targetCol, fx.mgr, tc.plan, wantOpts, true)
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)
		})
	}
}

func makeRadixBenchFixture(b *testing.B, nRows int) cb4TestFixture {
	b.Helper()
	rows := make([]map[string]any, 0, nRows)
	for i := 0; i < nRows; i++ {
		rows = append(rows, map[string]any{
			"WatchID":         int64(1000000 + (i % 12000)),
			"UserID":          int64(5000 + (i % 4096)),
			"ClientIP":        int64(1000 + (i % 1024)),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"BigVal":          int64(i * 3),
			"Score":           float64(i%100) * 0.5,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    fmt.Sprintf("search-phrase-%05d", i%3000),
			"URL":             fmt.Sprintf("https://example.org/item/%05d/page", i%2500),
			"PlainTag":        fmt.Sprintf("tag-%04d", i%500),
		})
	}
	return openCB4TestFixture(b, rows)
}

func BenchmarkRadixGroupBy_SingleDictString_MultiAgg(b *testing.B) {
	fx := makeRadixBenchFixture(b, 40000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{
				{Op: AggCountStar, Name: "cnt"},
				{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
				{Op: AggAvg, Expr: Field("ResolutionWidth"), Name: "avg_rw"},
				{Op: AggMin, Expr: Field("IsRefresh"), Name: "min_ref"},
				{Op: AggMax, Expr: Field("Score"), Name: "max_sc"},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("URL"), NullsLast: true},
		},
		Limit: 10,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("rows=%d want=10", len(res.Rows))
		}
	}
}

func BenchmarkRadixGroupBy_Int64Pair_MultiAgg(b *testing.B) {
	fx := makeRadixBenchFixture(b, 40000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Op: AggCountStar, Name: "cnt"},
				{Op: AggSum, Expr: Field("IsRefresh"), Name: "sum_ref"},
				{Op: AggAvg, Expr: Field("ResolutionWidth"), Name: "avg_rw"},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("WatchID"), NullsLast: true},
		},
		Limit: 10,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("rows=%d want=10", len(res.Rows))
		}
	}
}

func BenchmarkRadixGroupBy_Int64Int64String_Extract(b *testing.B) {
	fx := makeRadixBenchFixture(b, 40000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{
				{Op: AggCountStar, Name: "cnt"},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("UserID"), NullsLast: true},
		},
		Limit: 10,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("rows=%d want=10", len(res.Rows))
		}
	}
}
