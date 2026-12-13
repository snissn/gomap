package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

// TestColumnarDictCountDistinctPushdownAndDedupParity exercises all same-column
// dictionary filter pushdown modes (single exclusion, single inclusion, all-match,
// zero-match part prune, general LUT, multi-predicate AND-conjunction), cross-column
// filters, unfiltered scans, sibling aggregates, NULL keys/values, and multi-worker
// parallel execution, asserting exact parity against the row-scan engine.
func TestColumnarDictCountDistinctPushdownAndDedupParity(t *testing.T) {
	ctx := context.Background()
	for _, withNulls := range []bool{false, true} {
		name := "no_nulls"
		if withNulls {
			name = "with_nulls"
		}
		t.Run(name, func(t *testing.T) {
			fx := openCB2TestFixtures(t, 1500, withNulls)
			defer fx.close()

			cases := []struct {
				name string
				plan QueryPlan
			}{
				{
					name: "dict_neq_empty_count_distinct",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "dict_neq_nonexistent_all_match",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue("does_not_exist_anywhere"))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "dict_eq_const_single_incl",
					plan: QueryPlan{
						Filter: Eq(Field("SearchPhrase"), Lit(StringValue("alpha"))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "dict_eq_nonexistent_zero_hits_prune",
					plan: QueryPlan{
						Filter: Eq(Field("SearchPhrase"), Lit(StringValue("no_such_phrase_xyz"))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "dict_in_list_lut_mode",
					plan: QueryPlan{
						Filter: In(Field("SearchPhrase"),
							StringValue("alpha"),
							StringValue("beta"),
							StringValue("clickbench"),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "dict_like_and_neq_multi_pred_same_col",
					plan: QueryPlan{
						Filter: And(
							Neq(Field("SearchPhrase"), Lit(StringValue(""))),
							Like(Field("SearchPhrase"), "%e%"),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "dict_unfiltered_count_distinct",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "dict_neq_empty_with_sibling_aggs",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
								{Name: "sum_w", Op: AggSum, Expr: Field("ResolutionWidth")},
								{Name: "min_t", Op: AggMin, Expr: Field("Title")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "dict_eq_const_with_sibling_aggs",
					plan: QueryPlan{
						Filter: Eq(Field("SearchPhrase"), Lit(StringValue("google search"))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
								{Name: "max_w", Op: AggMax, Expr: Field("ResolutionWidth")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "dict_cross_col_filter_count_distinct",
					plan: QueryPlan{
						Filter: And(
							Neq(Field("SearchPhrase"), Lit(StringValue(""))),
							Gt(Field("RegionID"), Lit(Int64Value(100))),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
					},
				},
				{
					name: "int64_unfiltered_count_distinct",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "RegionID", NullsLast: true}},
					},
				},
				{
					name: "int64_filtered_count_distinct",
					plan: QueryPlan{
						Filter: Gte(Field("AdvEngineID"), Lit(Int64Value(2))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "RegionID", NullsLast: true}},
					},
				},
				{
					name: "int64_with_sibling_aggs_and_count_distinct",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "sum_adv", Op: AggSum, Expr: Field("AdvEngineID")},
								{Name: "avg_w", Op: AggAvg, Expr: Field("ResolutionWidth")},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "RegionID", NullsLast: true}},
					},
				},
			}

			for _, workers := range []int{1, 4} {
				opts := QueryOptions{
					Workers:       workers,
					NullSemantics: NullSemanticsSQL,
				}
				for _, tc := range cases {
					t.Run(fmt.Sprintf("%s_w%d", tc.name, workers), func(t *testing.T) {
						rowCP, err := Compile(fx.rowCol, fx.mgr, tc.plan, opts)
						if err != nil {
							t.Fatalf("compile row: %v", err)
						}
						want, err := rowCP.Execute(ctx)
						if err != nil {
							t.Fatalf("exec row: %v", err)
						}
						colCP, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
						if err != nil {
							t.Fatalf("compile col: %v", err)
						}
						got, err := colCP.Execute(ctx)
						if err != nil {
							t.Fatalf("exec col: %v", err)
						}
						if len(got.Rows) != len(want.Rows) {
							t.Fatalf("row count mismatch: got %d want %d", len(got.Rows), len(want.Rows))
						}
						for i := range want.Rows {
							if len(got.Rows[i].Values) != len(want.Rows[i].Values) {
								t.Fatalf("row %d col count mismatch: got %d want %d", i, len(got.Rows[i].Values), len(want.Rows[i].Values))
							}
							for j := range want.Rows[i].Values {
								if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
									t.Fatalf("row %d col %d mismatch: got %v want %v", i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
								}
							}
						}
					})
				}
			}
		})
	}
}

// TestColumnarDictCountDistinctHighCardinalityAndLimits tests multi-part
// high-cardinality dictionary GROUP BY + COUNT(DISTINCT) (with >600 distinct
// strings, ~80% empty strings, and repeated (phrase, user) pairs), as well as
// MaxScanRows and MaxMemoryBytes enforcement.
func TestColumnarDictCountDistinctHighCardinalityAndLimits(t *testing.T) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = cleanupDB() }()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "hc_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create hc_row: %v", err)
	}
	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "hc_col",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("create hc_col: %v", err)
	}
	rowCol, err := mgr.OpenCollection("hc_row")
	if err != nil {
		t.Fatalf("open hc_row: %v", err)
	}
	colCol, err := mgr.OpenCollection("hc_col")
	if err != nil {
		t.Fatalf("open hc_col: %v", err)
	}

	// Insert 3 separate batches to create multiple typed_column_part segments
	// with overlapping high-cardinality SearchPhrase keys and repeated UserIDs.
	const totalRows = 12000
	const batchSize = 4000
	for start := 0; start < totalRows; start += batchSize {
		ids := make([][]byte, 0, batchSize)
		docs := make([][]byte, 0, batchSize)
		for i := start; i < start+batchSize; i++ {
			phrase := ""
			if i%5 == 0 {
				phrase = fmt.Sprintf("query_term_%04d", (i/5)%600)
			}
			// Repeat (phrase, user) pairs both adjacently and across parts.
			userID := int64((i/2)%300 + 1000)
			regionID := int64(i % 50)
			ids = append(ids, []byte(fmt.Sprintf("hc_%08d", i)))
			doc := fmt.Sprintf(`{"RegionID":%d,"UserID":%d,"SearchPhrase":%q}`, regionID, userID, phrase)
			docs = append(docs, []byte(doc))
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("row InsertBatch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("col InsertBatch: %v", err)
		}
	}

	plan := QueryPlan{
		Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "u", Desc: true},
			{Field: "SearchPhrase"},
		},
		Limit: 25,
	}

	qOpts := QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL}
	rowCP, err := Compile(rowCol, mgr, plan, qOpts)
	if err != nil {
		t.Fatalf("compile row: %v", err)
	}
	want, err := rowCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec row: %v", err)
	}
	colCP, err := Compile(colCol, mgr, plan, qOpts)
	if err != nil {
		t.Fatalf("compile col: %v", err)
	}
	got, err := colCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec col: %v", err)
	}
	if len(got.Rows) != len(want.Rows) || len(got.Rows) != 25 {
		t.Fatalf("row count mismatch: got %d want %d", len(got.Rows), len(want.Rows))
	}
	for i := range want.Rows {
		for j := range want.Rows[i].Values {
			if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
				t.Fatalf("row %d col %d mismatch: got %v want %v", i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
			}
		}
	}

	// Verify zero-hit same-column dict filter returns 0 rows cleanly.
	zeroMatchPlan := QueryPlan{
		Filter: Like(Field("SearchPhrase"), "%zzz_never_matches_anything%"),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
	}
	zeroCP, err := Compile(colCol, mgr, zeroMatchPlan, QueryOptions{
		Workers:       1,
		NullSemantics: NullSemanticsSQL,
	})
	if err != nil {
		t.Fatalf("compile zeroMatchPlan: %v", err)
	}
	zeroRes, err := zeroCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec zeroMatchPlan: %v", err)
	}
	if len(zeroRes.Rows) != 0 {
		t.Fatalf("zeroMatchPlan: got %d rows want 0", len(zeroRes.Rows))
	}

	// Verify MaxScanDocs is enforced on the same-column dict pushdown path.
	scanCP, err := Compile(colCol, mgr, plan, QueryOptions{
		Workers:       1,
		NullSemantics: NullSemanticsSQL,
		MaxScanDocs:   100,
	})
	if err != nil {
		t.Fatalf("compile scanCP: %v", err)
	}
	_, err = scanCP.Execute(ctx)
	if !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("MaxScanDocs=100: got %v want ErrScanLimitExceeded", err)
	}

	// Verify tight MaxMemoryBytes returns ErrMemoryLimitExceeded cleanly.
	memCP, err := Compile(colCol, mgr, plan, QueryOptions{
		Workers:        1,
		MaxMemoryBytes: 512,
	})
	if err != nil {
		t.Fatalf("compile memCP: %v", err)
	}
	_, err = memCP.Execute(ctx)
	if !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("MaxMemoryBytes=512: got %v want ErrMemoryLimitExceeded", err)
	}
}

func openDistinctBenchCollection(b *testing.B, totalRows int) (*collections.Collection, *collections.CollectionManager, func()) {
	b.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "AdvEngineID", "path": "AdvEngineID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_distinct",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_distinct")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("open collection: %v", err)
	}

	const batchSize = 50000
	for start := 0; start < totalRows; start += batchSize {
		end := start + batchSize
		if end > totalRows {
			end = totalRows
		}
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			phrase := ""
			// ~15% non-empty phrases across 4000 distinct terms with repeated pairs.
			if i%7 == 0 {
				phrase = fmt.Sprintf("search_phrase_%04d", (i/7)%4000)
			}
			userID := int64((i/3)%25000 + 100000)
			regionID := int64(i % 256)
			advID := int64(i % 16)
			ids = append(ids, []byte(fmt.Sprintf("bd_%08d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"RegionID":%d,"AdvEngineID":%d,"UserID":%d,"SearchPhrase":%q}`, regionID, advID, userID, phrase)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			b.Fatalf("InsertBatch: %v", err)
		}
	}
	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func BenchmarkGroupByDictCountDistinct_NeqEmpty(b *testing.B) {
	col, mgr, cleanup := openDistinctBenchCollection(b, 200000)
	defer cleanup()
	plan := QueryPlan{
		Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	// Warm up page cache / columnar part readers before timing.
	if _, err := cp.Execute(ctx); err != nil {
		b.Fatalf("warmup Execute: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows want 10", len(res.Rows))
		}
	}
}

func BenchmarkGroupByIntCountDistinct_Dense(b *testing.B) {
	col, mgr, cleanup := openDistinctBenchCollection(b, 200000)
	defer cleanup()
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	// Warm up page cache / columnar part readers before timing.
	if _, err := cp.Execute(ctx); err != nil {
		b.Fatalf("warmup Execute: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows want 10", len(res.Rows))
		}
	}
}

func BenchmarkGroupByIntCountDistinct_WithSibAggs(b *testing.B) {
	col, mgr, cleanup := openDistinctBenchCollection(b, 200000)
	defer cleanup()
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "sum_adv", Op: AggSum, Expr: Field("AdvEngineID")},
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	// Warm up page cache / columnar part readers before timing.
	if _, err := cp.Execute(ctx); err != nil {
		b.Fatalf("warmup Execute: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows want 10", len(res.Rows))
		}
	}
}
