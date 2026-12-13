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

func TestRadixPartTable_PreSizeZeroGrows(t *testing.T) {
	const nKeys = 20000
	shapes := []struct {
		name  string
		shape radixKeyShape
	}{
		{"Int64", radixShapeInt64},
		{"Int64Pair", radixShapeInt64Pair},
		{"String", radixShapeString},
		{"Int64String", radixShapeInt64String},
		{"Int64Int64String", radixShapeInt64Int64String},
	}

	for _, tc := range shapes {
		t.Run(tc.name, func(t *testing.T) {
			plan := &radixGroupByPlan{
				shape:         tc.shape,
				countStarOnly: true,
				hasStrKey:     tc.shape == radixShapeString || tc.shape == radixShapeInt64String || tc.shape == radixShapeInt64Int64String,
			}
			tbl, err := newRadixPartTable(plan, 0, nKeys, 0, NullSemanticsSQL, false)
			if err != nil {
				t.Fatalf("newRadixPartTable: %v", err)
			}
			// Insert nKeys distinct keys twice to exercise both insert and hit paths.
			for pass := 0; pass < 2; pass++ {
				for i := 0; i < nKeys; i++ {
					var (
						idx int
						err error
					)
					switch tc.shape {
					case radixShapeInt64:
						isNull := uint8(0)
						k := int64(i)
						if i == 0 {
							isNull = 1
							k = 0
						}
						idx, err = tbl.findOrInsertI64(k, isNull)
					case radixShapeInt64Pair:
						nm := uint8(0)
						k0, k1 := int64(i), int64(i*7+3)
						if i == 0 {
							nm = 3
							k0, k1 = 0, 0
						}
						idx, err = tbl.findOrInsertPair(k0, k1, nm)
					case radixShapeString:
						if i == 0 {
							idx, err = tbl.findOrInsertStr(nil, 1)
						} else if i == 1 {
							idx, err = tbl.findOrInsertStr(nil, 0)
						} else {
							idx, err = tbl.findOrInsertStr([]byte(fmt.Sprintf("k-%06d", i)), 0)
						}
					case radixShapeInt64String:
						if i == 0 {
							idx, err = tbl.findOrInsertI64Str(0, nil, 3)
						} else {
							idx, err = tbl.findOrInsertI64Str(int64(i), []byte(fmt.Sprintf("s-%06d", i)), 0)
						}
					case radixShapeInt64Int64String:
						if i == 0 {
							idx, err = tbl.findOrInsertI64I64Str(0, 0, nil, 7)
						} else {
							idx, err = tbl.findOrInsertI64I64Str(int64(i), int64(i%97), []byte(fmt.Sprintf("p-%06d", i)), 0)
						}
					}
					if err != nil {
						t.Fatalf("pass %d i=%d: %v", pass, i, err)
					}
					if idx != i {
						t.Fatalf("pass %d i=%d: idx=%d want=%d", pass, i, idx, i)
					}
					tbl.counts[idx]++
				}
			}
			if tbl.growCount != 0 {
				t.Fatalf("expected 0 growBuckets on pre-sized partition, got %d", tbl.growCount)
			}
			if tbl.count != nKeys {
				t.Fatalf("count=%d want=%d", tbl.count, nKeys)
			}
			for i := 0; i < nKeys; i++ {
				if tbl.counts[i] != 2 {
					t.Fatalf("counts[%d]=%d want=2", i, tbl.counts[i])
				}
			}
		})
	}
}

func TestRadixPartTable_EpochReuseAndWraparound(t *testing.T) {
	// Reuse one radixPartTable across 300 sequential partitions (>255 to force
	// uint8 epoch wraparound) with varying sizes (large -> tiny -> large) and
	// overlapping keys across partitions to prove zero cross-partition contamination.
	const totalParts = 300
	shapes := []struct {
		name  string
		shape radixKeyShape
	}{
		{"Int64", radixShapeInt64},
		{"Int64Pair", radixShapeInt64Pair},
		{"String", radixShapeString},
		{"Int64String", radixShapeInt64String},
		{"Int64Int64String", radixShapeInt64Int64String},
	}

	for _, tc := range shapes {
		t.Run(tc.name, func(t *testing.T) {
			plan := &radixGroupByPlan{
				shape:         tc.shape,
				countStarOnly: true,
				hasStrKey:     tc.shape == radixShapeString || tc.shape == radixShapeInt64String || tc.shape == radixShapeInt64Int64String,
			}
			tbl, err := newRadixPartTable(plan, 0, 512, 0, NullSemanticsSQL, false)
			if err != nil {
				t.Fatalf("newRadixPartTable: %v", err)
			}

			for p := 0; p < totalParts; p++ {
				// Alternate between large, tiny, and medium partitions to stress
				// slicing slotMeta down and back up across epoch wraparound.
				var partKeys int
				switch p % 5 {
				case 0:
					partKeys = 1200
				case 1:
					partKeys = 3
				case 2:
					partKeys = 0
				case 3:
					partKeys = 250
				default:
					partKeys = 37
				}
				tbl.resetForNextPartition(uint64(p%3), int64(partKeys), 0)
				if tbl.count != 0 {
					t.Fatalf("part %d: count after reset=%d want=0", p, tbl.count)
				}
				// Insert both partition-unique keys and shared overlapping keys (0..9)
				// so any stale epoch slot would immediately corrupt counts or indices.
				reps := (p % 3) + 1
				for r := 0; r < reps; r++ {
					for i := 0; i < partKeys; i++ {
						keyID := i
						if i >= 10 {
							keyID = p*10000 + i
						}
						var (
							idx int
							err error
						)
						switch tc.shape {
						case radixShapeInt64:
							isNull := uint8(0)
							k := int64(keyID)
							if i == 0 {
								isNull = 1
								k = 0
							}
							idx, err = tbl.findOrInsertI64(k, isNull)
						case radixShapeInt64Pair:
							nm := uint8(0)
							k0, k1 := int64(keyID), int64(keyID*13+p%7)
							if i == 0 {
								nm = 3
								k0, k1 = 0, 0
							}
							idx, err = tbl.findOrInsertPair(k0, k1, nm)
						case radixShapeString:
							if i == 0 {
								idx, err = tbl.findOrInsertStr(nil, 1)
							} else if i == 1 {
								idx, err = tbl.findOrInsertStr(nil, 0)
							} else {
								idx, err = tbl.findOrInsertStr([]byte(fmt.Sprintf("s-%d", keyID)), 0)
							}
						case radixShapeInt64String:
							if i == 0 {
								idx, err = tbl.findOrInsertI64Str(0, nil, 3)
							} else {
								idx, err = tbl.findOrInsertI64Str(int64(keyID), []byte(fmt.Sprintf("v-%d", keyID)), 0)
							}
						case radixShapeInt64Int64String:
							if i == 0 {
								idx, err = tbl.findOrInsertI64I64Str(0, 0, nil, 7)
							} else {
								idx, err = tbl.findOrInsertI64I64Str(int64(keyID), int64(keyID%29), []byte(fmt.Sprintf("t-%d", keyID)), 0)
							}
						}
						if err != nil {
							t.Fatalf("part %d rep %d i=%d: %v", p, r, i, err)
						}
						if idx != i {
							t.Fatalf("part %d rep %d i=%d: idx=%d want=%d (possible cross-partition contamination)", p, r, i, idx, i)
						}
						tbl.counts[idx]++
					}
				}
				if tbl.count != partKeys {
					t.Fatalf("part %d: count=%d want=%d", p, tbl.count, partKeys)
				}
				for i := 0; i < partKeys; i++ {
					if tbl.counts[i] != int64(reps) {
						t.Fatalf("part %d: counts[%d]=%d want=%d", p, i, tbl.counts[i], reps)
					}
				}
			}
		})
	}
}

func TestColumnarRadixGroupBy_HighCardMultiPartReuseParity(t *testing.T) {
	// Include a >8 KiB string key to exercise reserveBuf's oversized-tuple path,
	// alongside dense int64/int64-pair 1-agg fast paths, NULLs, empty strings,
	// skewed keys, high-cardinality keys, and tight-memory recursive spill reuse.
	const totalRows = 8000
	longStr := string(make([]byte, 9000))
	rows := make([]map[string]any, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		var plainTag any
		switch {
		case i == 42 || i == 4042:
			plainTag = longStr
		case i%31 == 0:
			plainTag = nil
		case i%37 == 0:
			plainTag = ""
		default:
			plainTag = fmt.Sprintf("hc-tag-%05d", i%2700)
		}
		rows = append(rows, map[string]any{
			"WatchID":         int64(i % 3500),
			"UserID":          int64(i % 1700),
			"ClientIP":        int64(i % 509),
			"SearchEngineID":  int64(i % 5),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(640 + (i%9)*120),
			"BigVal":          int64(i * 7),
			"Score":           float64(i%101) * 0.25,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    fmt.Sprintf("phrase-%05d", i%2300),
			"URL":             fmt.Sprintf("https://example.org/u/%05d", i%2100),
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
	}{
		{
			name: "int64_dense_1agg_int64",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "WatchID", Expr: Field("WatchID")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("sum_rw"), Desc: true},
					{Expr: Field("WatchID")},
				},
				Limit: 25,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_dense_1agg_float64",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("avg_sc"), Desc: true},
					{Expr: Field("UserID")},
				},
				Limit: 25,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_pair_dense_1agg_int64",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("WatchID")},
					{Expr: Field("ClientIP")},
				},
				Limit: 25,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_pair_dense_1agg_float64",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggMax, Expr: Field("Score"), Name: "max_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("max_sc"), Desc: true},
					{Expr: Field("UserID")},
					{Expr: Field("ClientIP")},
				},
				Limit: 25,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "nondict_str_oversized_tuple_and_full_materialize",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "PlainTag", Expr: Field("PlainTag")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
					},
				},
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: false,
		},
		{
			name: "int64_pair_tight_budget_recursive_subpart_reuse",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("IsRefresh"), Name: "sum_ref"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("WatchID")},
					{Expr: Field("ClientIP")},
				},
				Limit: 15,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 64 * 1024},
			ordered: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, tc.opts, false)
			if tel.partitions == 0 {
				t.Fatalf("%s: expected radix path to execute, got telemetry=%+v", tc.name, tel)
			}
			wantOpts := tc.opts
			wantOpts.MaxMemoryBytes = 0
			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, wantOpts, true)
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)
		})
	}
}

func BenchmarkRadixPartTable_ReusePartitions(b *testing.B) {
	const (
		numParts    = 128
		rowsPerPart = 4096
	)
	b.Run("Int64Pair", func(b *testing.B) {
		plan := &radixGroupByPlan{shape: radixShapeInt64Pair, countStarOnly: true}
		tbl, err := newRadixPartTable(plan, 0, rowsPerPart, 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			for p := 0; p < numParts; p++ {
				tbl.resetForNextPartition(0, rowsPerPart, 0)
				base := int64(p) << 20
				for i := 0; i < rowsPerPart; i++ {
					k0 := base + int64(i%3072)
					k1 := int64((i * 17) % 1024)
					idx, err := tbl.findOrInsertPair(k0, k1, 0)
					if err != nil {
						b.Fatal(err)
					}
					tbl.counts[idx]++
				}
			}
		}
	})

	b.Run("Int64Int64String", func(b *testing.B) {
		plan := &radixGroupByPlan{shape: radixShapeInt64Int64String, countStarOnly: true, hasStrKey: true}
		tbl, err := newRadixPartTable(plan, 0, rowsPerPart, 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatal(err)
		}
		strs := make([][]byte, 2048)
		for i := range strs {
			strs[i] = []byte(fmt.Sprintf("search-phrase-key-%05d", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			for p := 0; p < numParts; p++ {
				tbl.resetForNextPartition(0, rowsPerPart, 0)
				base := int64(p) << 20
				for i := 0; i < rowsPerPart; i++ {
					idx, err := tbl.findOrInsertI64I64Str(base+int64(i%2048), int64(i%60), strs[i%len(strs)], 0)
					if err != nil {
						b.Fatal(err)
					}
					tbl.counts[idx]++
				}
			}
		}
	})

	b.Run("SingleString", func(b *testing.B) {
		plan := &radixGroupByPlan{shape: radixShapeString, countStarOnly: true, hasStrKey: true}
		tbl, err := newRadixPartTable(plan, 0, rowsPerPart, 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatal(err)
		}
		strs := make([][]byte, 3072)
		for i := range strs {
			strs[i] = []byte(fmt.Sprintf("https://example.org/path/segment/%06d/index.html", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			for p := 0; p < numParts; p++ {
				tbl.resetForNextPartition(0, rowsPerPart, 0)
				for i := 0; i < rowsPerPart; i++ {
					idx, err := tbl.findOrInsertStr(strs[i%len(strs)], 0)
					if err != nil {
						b.Fatal(err)
					}
					tbl.counts[idx]++
				}
			}
		}
	})
}

func BenchmarkRadixPartTable_HighCardPartition(b *testing.B) {
	const (
		numParts    = 4
		rowsPerPart = 250000
	)
	b.Run("Int64Pair", func(b *testing.B) {
		plan := &radixGroupByPlan{shape: radixShapeInt64Pair, countStarOnly: true}
		tbl, err := newRadixPartTable(plan, 0, rowsPerPart, 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			for p := 0; p < numParts; p++ {
				tbl.resetForNextPartition(0, rowsPerPart, 0)
				base := int64(p) << 24
				for i := 0; i < rowsPerPart; i++ {
					k0 := base + int64(i%200000)
					k1 := int64((i * 31) % 65536)
					idx, err := tbl.findOrInsertPair(k0, k1, 0)
					if err != nil {
						b.Fatal(err)
					}
					tbl.counts[idx]++
				}
			}
		}
	})

	b.Run("Int64Int64String", func(b *testing.B) {
		plan := &radixGroupByPlan{shape: radixShapeInt64Int64String, countStarOnly: true, hasStrKey: true}
		tbl, err := newRadixPartTable(plan, 0, rowsPerPart, 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatal(err)
		}
		strs := make([][]byte, 16384)
		for i := range strs {
			strs[i] = []byte(fmt.Sprintf("search-phrase-hc-%06d", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			for p := 0; p < numParts; p++ {
				tbl.resetForNextPartition(0, rowsPerPart, 0)
				base := int64(p) << 24
				for i := 0; i < rowsPerPart; i++ {
					idx, err := tbl.findOrInsertI64I64Str(base+int64(i%200000), int64(i%60), strs[i%len(strs)], 0)
					if err != nil {
						b.Fatal(err)
					}
					tbl.counts[idx]++
				}
			}
		}
	})

	b.Run("SingleString", func(b *testing.B) {
		plan := &radixGroupByPlan{shape: radixShapeString, countStarOnly: true, hasStrKey: true}
		tbl, err := newRadixPartTable(plan, 0, rowsPerPart, 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatal(err)
		}
		strs := make([][]byte, 200000)
		for i := range strs {
			strs[i] = []byte(fmt.Sprintf("https://example.org/hc/path/%07d", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			for p := 0; p < numParts; p++ {
				tbl.resetForNextPartition(0, rowsPerPart, 0)
				for i := 0; i < rowsPerPart; i++ {
					idx, err := tbl.findOrInsertStr(strs[i%len(strs)], 0)
					if err != nil {
						b.Fatal(err)
					}
					tbl.counts[idx]++
				}
			}
		}
	})
}

func TestColumnarRadixGroupBy_FilteredSameColDictPushdown(t *testing.T) {
	const totalRows = 6000
	rows := make([]map[string]any, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		var phrase any
		switch {
		case i%17 == 0:
			phrase = nil
		case i%5 == 0:
			phrase = ""
		case i%3 == 0:
			phrase = fmt.Sprintf("hot-%d", i%19)
		default:
			phrase = fmt.Sprintf("q-%d", i%211)
		}
		var score any = float64((i%25)-12) * 0.75
		if i%13 == 0 {
			score = nil
		}
		var rw any = int64(640 + (i%7)*160)
		if i%11 == 0 {
			rw = nil
		}
		rows = append(rows, map[string]any{
			"WatchID":         int64(i),
			"UserID":          int64(i % 100),
			"ClientIP":        int64(i % 50),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": rw,
			"BigVal":          int64(i * 5),
			"Score":           score,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    phrase,
			"URL":             fmt.Sprintf("https://example.org/%d", i%150),
			"PlainTag":        fmt.Sprintf("p-%d", i%40),
		})
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	cases := []struct {
		name    string
		plan    QueryPlan
		opts    QueryOptions
		ordered bool
	}{
		{
			name: "neq_empty_count_star_sql",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 15,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "neq_empty_count_star_mongo",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 15,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsMongo, Workers: 4},
			ordered: true,
		},
		{
			name: "compound_same_col_multi_agg",
			plan: QueryPlan{
				Filter: And(
					Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
					Like(Field("SearchPhrase"), "q-%"),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggCount, Expr: Field("ResolutionWidth"), Name: "cnt_rw"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
						{Op: AggMin, Expr: Field("Score"), Name: "min_sc"},
						{Op: AggMax, Expr: Field("Score"), Name: "max_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("sum_rw"), Desc: true, NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 20,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "same_col_zero_agg_distinct",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
				},
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: false,
		},
		{
			name: "same_col_impossible_filter",
			plan: QueryPlan{
				Filter: Bin(OpEq, Field("SearchPhrase"), Lit(StringValue("definitely-not-present"))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
				},
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, tc.opts, false)
			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, tc.opts, true)
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)
		})
	}
}

func TestColumnarRadixGroupBy_AdaptiveTwoLevelPreAgg(t *testing.T) {
	// 12,000 rows spanning multiple parts:
	// - ClientIP: low cardinality (64 groups -> stays resident in local pre-agg across all parts)
	// - UserID: skewed (70% hit 50 hot keys, 30% hit 2000 tail keys -> local pre-agg wins)
	// - WatchID: high cardinality (12,000 unique keys -> triggers adaptive early bypass)
	// - SearchPhrase: dict-encoded with NULLs and empty strings
	const totalRows = 12000
	rows := make([]map[string]any, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		var userID any
		switch {
		case i%41 == 0:
			userID = nil
		case i%10 < 7:
			userID = int64(i % 50)
		default:
			userID = int64(1000 + (i % 2000))
		}
		var clientIP any = int64(i % 64)
		if i%37 == 0 {
			clientIP = nil
		}
		var phrase any
		switch {
		case i%29 == 0:
			phrase = nil
		case i%10 < 6:
			phrase = fmt.Sprintf("hot-p-%d", i%32)
		default:
			phrase = fmt.Sprintf("tail-p-%d", i%1500)
		}
		var rw any = int64(640 + (i%9)*120)
		if i%19 == 0 {
			rw = nil
		}
		var score any = float64((i%31)-15) * 0.5
		if i%23 == 0 {
			score = nil
		}
		rows = append(rows, map[string]any{
			"WatchID":         int64(i),
			"UserID":          userID,
			"ClientIP":        clientIP,
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": rw,
			"BigVal":          int64(i * 3),
			"Score":           score,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    phrase,
			"URL":             fmt.Sprintf("https://example.org/k/%d", i%400),
			"PlainTag":        fmt.Sprintf("pt-%d", i%80),
		})
	}

	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	cases := []struct {
		name    string
		plan    QueryPlan
		opts    QueryOptions
		ordered bool
	}{
		{
			name: "int64_low_card_all_aggs_sql",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggCount, Expr: Field("ResolutionWidth"), Name: "cnt_rw"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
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
					{Expr: Field("ClientIP"), NullsLast: true},
				},
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_high_card_adaptive_bypass",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "WatchID", Expr: Field("WatchID")}},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("IsRefresh"), Name: "sum_ref"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("WatchID")},
				},
				Limit: 30,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_filtered_zero_agg_distinct",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchEngineID"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
				},
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: false,
		},
		{
			name: "pair_skewed_multi_agg",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("IsRefresh"), Name: "sum_ref"},
						{Op: AggAvg, Expr: Field("ResolutionWidth"), Name: "avg_rw"},
						{Op: AggMin, Expr: Field("Score"), Name: "min_sc"},
						{Op: AggMax, Expr: Field("Score"), Name: "max_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("UserID"), NullsLast: true},
					{Expr: Field("ClientIP"), NullsLast: true},
				},
				Limit: 25,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "pair_high_card_bypass_with_tight_mem_repartition",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("IsRefresh"), Name: "sum_ref"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("WatchID")},
					{Expr: Field("ClientIP"), NullsLast: true},
				},
				Limit: 20,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 96 * 1024},
			ordered: true,
		},
		{
			name: "int64_dict_str_skewed_count_star",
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
				Limit: 25,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_dict_str_filtered_multi_agg",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchEngineID"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "ClientIP", Expr: Field("ClientIP")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("ResolutionWidth"), Name: "sum_rw"},
						{Op: AggAvg, Expr: Field("Score"), Name: "avg_sc"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("ClientIP"), NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 20,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_dict_str_high_card_bypass",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("WatchID")},
				},
				Limit: 20,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
		{
			name: "int64_extract_dict_str_skewed_multi_agg",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{
						{Op: AggCountStar, Name: "cnt"},
						{Op: AggSum, Expr: Field("IsRefresh"), Name: "sum_ref"},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("UserID"), NullsLast: true},
					{Expr: Field("m"), NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 20,
			},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4},
			ordered: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, tc.opts, false)
			if tel.partitions == 0 {
				t.Fatalf("%s: expected radix path to execute, got telemetry=%+v", tc.name, tel)
			}
			wantOpts := tc.opts
			wantOpts.MaxMemoryBytes = 0
			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, wantOpts, true)
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)
		})
	}
}

func TestRadixSpillStore_PooledChunksReuseAndIntegrity(t *testing.T) {
	// Run multiple rounds of append + read + release + close (both in-memory
	// and disk-spilled) to verify 64 KiB pooled chunk reuse has zero corruption.
	for round := 0; round < 6; round++ {
		var maxMem int64
		if round%2 == 1 {
			maxMem = 256 * 1024
		}
		store := newRadixSpillStore(8, maxMem, "")
		payload := make([]byte, 4096)
		for i := range payload {
			payload[i] = byte((round*31 + i) & 0xFF)
		}
		for p := 0; p < 8; p++ {
			for k := 0; k < 20; k++ {
				if err := store.AppendChunk(p, payload, 1); err != nil {
					store.Close()
					t.Fatalf("round %d part %d chunk %d: %v", round, p, k, err)
				}
			}
		}
		if err := store.SealForRead(); err != nil {
			store.Close()
			t.Fatalf("round %d SealForRead: %v", round, err)
		}
		var scratch []byte
		for p := 0; p < 8; p++ {
			total := 0
			err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
				for off := 0; off < len(ch); off += len(payload) {
					for i := 0; i < len(payload); i++ {
						if ch[off+i] != payload[i] {
							return fmt.Errorf("byte mismatch at off=%d i=%d", off, i)
						}
					}
					total += len(payload)
				}
				return nil
			})
			if err != nil {
				store.Close()
				t.Fatalf("round %d part %d verify: %v", round, p, err)
			}
			if total != 20*len(payload) {
				store.Close()
				t.Fatalf("round %d part %d total=%d want=%d", round, p, total, 20*len(payload))
			}
			store.ReleasePartition(p)
		}
		store.Close()
	}
}

func BenchmarkRadixGroupBy_FilteredDictString_CountStar(b *testing.B) {
	fx := makeRadixBenchFixture(b, 40000)
	defer fx.close()

	plan := QueryPlan{
		Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("SearchPhrase"), NullsLast: true},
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

func BenchmarkRadixGroupBy_SkewedInt64Pair_MultiAgg(b *testing.B) {
	const nRows = 40000
	rows := make([]map[string]any, 0, nRows)
	for i := 0; i < nRows; i++ {
		var u, ip int64
		if i%10 < 8 {
			u = int64(i % 64)
			ip = int64(i % 16)
		} else {
			u = int64(1000 + (i % 1500))
			ip = int64(100 + (i % 64))
		}
		rows = append(rows, map[string]any{
			"WatchID":         int64(i),
			"UserID":          u,
			"ClientIP":        ip,
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"BigVal":          int64(i * 3),
			"Score":           float64(i%100) * 0.5,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    fmt.Sprintf("sp-%04d", i%500),
			"URL":             fmt.Sprintf("https://example.org/%04d", i%500),
			"PlainTag":        fmt.Sprintf("pt-%04d", i%500),
		})
	}
	fx := openCB4TestFixture(b, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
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
			{Expr: Field("UserID")},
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

func BenchmarkRadixGroupBy_Int64DictString_CountStar(b *testing.B) {
	fx := makeRadixBenchFixture(b, 40000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "ClientIP", Expr: Field("ClientIP")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Op: AggCountStar, Name: "cnt"}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("ClientIP")},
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
