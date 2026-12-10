package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

type cb2Fixtures struct {
	mgr    *collections.CollectionManager
	rowCol *collections.Collection
	colCol *collections.Collection
	empty  *collections.Collection
	close  func()
}

func openCB2TestFixtures(tb testing.TB, rowCount int, withNulls bool) cb2Fixtures {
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
		Name:    "cb2_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create cb2_row: %v", err)
	}

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "AdvEngineID", "path": "AdvEngineID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "MobilePhone", "path": "MobilePhone", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "Score", "path": "Score", "value_type": "double", "nullable": true, "owner": "typed_column_part"},
				{"name": "MobilePhoneModel", "path": "MobilePhoneModel", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "cb2_col",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create cb2_col: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "cb2_empty",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create cb2_empty: %v", err)
	}

	rowCol, err := mgr.OpenCollection("cb2_row")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open cb2_row: %v", err)
	}
	colCol, err := mgr.OpenCollection("cb2_col")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open cb2_col: %v", err)
	}
	emptyCol, err := mgr.OpenCollection("cb2_empty")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open cb2_empty: %v", err)
	}

	phrases := []string{"", "", "alpha", "beta", "gamma", "google search", "treedb engine", "clickbench"}
	models := []string{"", "iPhone", "Pixel", "Galaxy", "OnePlus"}
	urls := []string{
		"https://example.com/a",
		"https://example.com/b",
		"https://news.ycombinator.com/item?id=1",
		"https://mail.google.com/inbox",
		"https://docs.treedb.dev/guide",
		"https://blog.example.org/post",
	}
	titles := []string{
		"Home Page",
		"Google News Digest",
		"Google Cloud Notes",
		"TreeDB Docs",
		"Engineering Blog",
	}

	// Insert in multiple batches so multiple typed_column_parts exist and
	// parallel cross-part merging is exercised.
	const batchSize = 256
	for start := 0; start < rowCount; start += batchSize {
		end := start + batchSize
		if end > rowCount {
			end = rowCount
		}
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			doc := map[string]any{
				"RegionID":         int64((i % 19) * 10),
				"UserID":           int64(1000 + (i*37)%113),
				"AdvEngineID":      int64(i % 7),
				"ResolutionWidth":  int64(800 + (i%5)*200),
				"MobilePhone":      int64(i % 4),
				"ClientIP":         int64(100000 + (i % 31)),
				"Score":            float64(i%11)*0.5 - 1.25,
				"MobilePhoneModel": models[i%len(models)],
				"SearchPhrase":     phrases[i%len(phrases)],
				"URL":              urls[i%len(urls)],
				"Title":            titles[i%len(titles)],
			}
			if withNulls {
				// Inject structured NULLs across keys, distinct values, and sibling aggs.
				if i%23 == 0 {
					doc["RegionID"] = nil
				}
				if i%29 == 0 {
					doc["UserID"] = nil
				}
				// Make RegionID=180 have ALL NULL UserIDs so COUNT(DISTINCT)=0 is tested.
				if i%19 == 18 {
					doc["RegionID"] = int64(180)
					doc["UserID"] = nil
				}
				// Make SearchPhrase="all_null_users" have ALL NULL UserIDs.
				if i%97 == 1 {
					doc["SearchPhrase"] = "all_null_users"
					doc["UserID"] = nil
				}
				if i%31 == 0 {
					doc["SearchPhrase"] = nil
				}
				if i%37 == 0 {
					doc["ClientIP"] = nil
				}
				if i%41 == 0 {
					doc["ResolutionWidth"] = nil
					doc["AdvEngineID"] = nil
					doc["Score"] = nil
				}
				if i%43 == 0 {
					doc["URL"] = nil
					doc["Title"] = nil
				}
				if i%47 == 0 {
					doc["MobilePhoneModel"] = nil
				}
			}
			raw, err := json.Marshal(doc)
			if err != nil {
				tb.Fatalf("marshal doc %d: %v", i, err)
			}
			ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
			docs = append(docs, raw)
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("insert row batch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("insert col batch: %v", err)
		}
	}

	return cb2Fixtures{
		mgr:    mgr,
		rowCol: rowCol,
		colCol: colCol,
		empty:  emptyCol,
		close: func() {
			_ = mgr.Close()
			_ = cleanupDB()
		},
	}
}

func assertRowsExactParity(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got %d want %d", label, len(got), len(want))
	}
	for ri := range want {
		if len(got[ri].Columns) != len(want[ri].Columns) {
			t.Fatalf("%s row %d: cols got %v want %v", label, ri, got[ri].Columns, want[ri].Columns)
		}
		for ci := range want[ri].Columns {
			if got[ri].Columns[ci] != want[ri].Columns[ci] {
				t.Fatalf("%s row %d col %d name: got %q want %q", label, ri, ci, got[ri].Columns[ci], want[ri].Columns[ci])
			}
		}
		if len(got[ri].Values) != len(want[ri].Values) {
			t.Fatalf("%s row %d: values len got %d want %d", label, ri, len(got[ri].Values), len(want[ri].Values))
		}
		for ci := range want[ri].Values {
			gv := got[ri].Values[ci]
			wv := want[ri].Values[ci]
			if gv.Kind != wv.Kind {
				t.Fatalf("%s row %d col %d kind mismatch: got %s (%+v) want %s (%+v)", label, ri, ci, gv.Kind, gv, wv.Kind, wv)
			}
			if gv.Kind == KindFloat64 {
				if math.IsNaN(gv.F64) && math.IsNaN(wv.F64) {
					continue
				}
				if math.Abs(gv.F64-wv.F64) > 1e-9*math.Max(1, math.Abs(wv.F64)) {
					t.Fatalf("%s row %d col %d float mismatch: got %.15g want %.15g", label, ri, ci, gv.F64, wv.F64)
				}
				continue
			}
			if !ValuesEqualForGroup(gv, wv, NullSemanticsSQL) {
				t.Fatalf("%s row %d col %d value mismatch: got %+v want %+v", label, ri, ci, gv, wv)
			}
		}
	}
}

func TestColumnarMultiAggCountDistinct_ParityAndShapes(t *testing.T) {
	ctx := context.Background()
	for _, withNulls := range []bool{false, true} {
		modeName := "dense"
		if withNulls {
			modeName = "nullable"
		}
		t.Run(modeName, func(t *testing.T) {
			fx := openCB2TestFixtures(t, 1536, withNulls)
			defer fx.close()

			cases := []struct {
				name string
				plan QueryPlan
			}{
				{
					name: "Q8_int64_key_count_distinct",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "u", Desc: true},
							{Field: "RegionID", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q9_int64_key_multi_agg_sum_count_avg_min_max_distinct",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
							Aggs: []AggSpec{
								{Name: "sum_adv", Op: AggSum, Expr: Field("AdvEngineID")},
								{Name: "c", Op: AggCountStar},
								{Name: "cnt_w", Op: AggCount, Expr: Field("ResolutionWidth")},
								{Name: "avg_w", Op: AggAvg, Expr: Field("ResolutionWidth")},
								{Name: "min_w", Op: AggMin, Expr: Field("ResolutionWidth")},
								{Name: "max_w", Op: AggMax, Expr: Field("ResolutionWidth")},
								{Name: "sum_score", Op: AggSum, Expr: Field("Score")},
								{Name: "avg_score", Op: AggAvg, Expr: Field("Score")},
								{Name: "min_score", Op: AggMin, Expr: Field("Score")},
								{Name: "max_score", Op: AggMax, Expr: Field("Score")},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "RegionID", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q10_dict_string_key_filtered_count_distinct",
					plan: QueryPlan{
						Filter: Neq(Field("MobilePhoneModel"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "u", Desc: true},
							{Field: "MobilePhoneModel", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q11_multi_key_int64_dict_string_count_distinct",
					plan: QueryPlan{
						Filter: Neq(Field("MobilePhoneModel"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "MobilePhone", Expr: Field("MobilePhone")},
								{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")},
							},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
								{Name: "c", Op: AggCountStar},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "u", Desc: true},
							{Field: "MobilePhone", Desc: false},
							{Field: "MobilePhoneModel", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q13_dict_string_key_search_phrase_count_distinct",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "u", Desc: true},
							{Field: "SearchPhrase", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q13_unfiltered_empty_string_vs_null_distinct",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "SearchPhrase", Desc: false, NullsLast: true},
						},
					},
				},
				{
					name: "Q22_dict_string_key_like_and_string_minmax_count_distinct",
					plan: QueryPlan{
						Filter: And(
							Like(Field("Title"), "%Google%"),
							And(
								&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
								Neq(Field("SearchPhrase"), Lit(StringValue(""))),
							),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "min_url", Op: AggMin, Expr: Field("URL")},
								{Name: "max_url", Op: AggMax, Expr: Field("URL")},
								{Name: "min_title", Op: AggMin, Expr: Field("Title")},
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "SearchPhrase", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "having_offset_limit_int64_distinct",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "sum_adv", Op: AggSum, Expr: Field("AdvEngineID")},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						Having: Gt(Field("c"), Lit(Int64Value(10))),
						OrderBy: []OrderBySpec{
							{Field: "u", Desc: true},
							{Field: "RegionID", Desc: false, NullsLast: true},
						},
						Offset: 2,
						Limit:  5,
					},
				},
				{
					name: "having_offset_limit_string_distinct",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						Having: Gte(Field("u"), Lit(Int64Value(1))),
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "SearchPhrase", Desc: false, NullsLast: true},
						},
						Offset: 1,
						Limit:  4,
					},
				},
				{
					name: "empty_filter_match_distinct",
					plan: QueryPlan{
						Filter: Eq(Field("RegionID"), Lit(Int64Value(-999999))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
					},
				},
			}

			for _, workers := range []int{1, 4} {
				opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: workers}
				for _, tc := range cases {
					t.Run(fmt.Sprintf("%s_w%d", tc.name, workers), func(t *testing.T) {
						rowPlan, err := Compile(fx.rowCol, fx.mgr, tc.plan, opts)
						if err != nil {
							t.Fatalf("compile row: %v", err)
						}
						want, err := rowPlan.Execute(ctx)
						if err != nil {
							t.Fatalf("exec row: %v", err)
						}

						colPlan, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
						if err != nil {
							t.Fatalf("compile col: %v", err)
						}
						if _, ok := colPlan.compilePairHashCountDistinct(); !ok {
							t.Fatalf("expected compilePairHashCountDistinct=true for %s", tc.name)
						}
						got, err := colPlan.Execute(ctx)
						if err != nil {
							t.Fatalf("exec col: %v", err)
						}
						if got.Stats.Route != RouteColumnarScan {
							t.Fatalf("route=%s want %s", got.Stats.Route, RouteColumnarScan)
						}
						if got.Stats.PrimaryDocsRead != 0 {
							t.Fatalf("PrimaryDocsRead=%d want 0", got.Stats.PrimaryDocsRead)
						}
						assertRowsExactParity(t, tc.name, got.Rows, want.Rows)
					})
				}
			}

			// Verify empty collection returns 0 rows on both Mode A and Mode B.
			for _, tc := range cases[:3] {
				emptyPlan, err := Compile(fx.empty, fx.mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
				if err != nil {
					t.Fatalf("compile empty %s: %v", tc.name, err)
				}
				res, err := emptyPlan.Execute(ctx)
				if err != nil {
					t.Fatalf("exec empty %s: %v", tc.name, err)
				}
				if len(res.Rows) != 0 {
					t.Fatalf("empty %s: got %d rows want 0", tc.name, len(res.Rows))
				}
			}
		})
	}
}

func TestColumnarMultiAggCountDistinct_Limits(t *testing.T) {
	ctx := context.Background()
	fx := openCB2TestFixtures(t, 1024, false)
	defer fx.close()

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "modeA_int64_Q9",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "RegionID", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "sum_adv", Op: AggSum, Expr: Field("AdvEngineID")},
						{Name: "c", Op: AggCountStar},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
			},
		},
		{
			name: "modeB_string_Q13",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name+"_MaxMemoryBytes", func(t *testing.T) {
			cp, err := Compile(fx.colCol, fx.mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        2,
				MaxMemoryBytes: 512,
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			_, err = cp.Execute(ctx)
			if !errors.Is(err, ErrMemoryLimitExceeded) {
				t.Fatalf("got err=%v want ErrMemoryLimitExceeded", err)
			}
		})
		t.Run(tc.name+"_MaxScanDocs", func(t *testing.T) {
			cp, err := Compile(fx.colCol, fx.mgr, tc.plan, QueryOptions{
				NullSemantics: NullSemanticsSQL,
				Workers:       2,
				MaxScanDocs:   100,
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			_, err = cp.Execute(ctx)
			if !errors.Is(err, ErrScanLimitExceeded) {
				t.Fatalf("got err=%v want ErrScanLimitExceeded", err)
			}
		})
	}
}

func TestColumnarGroupByPlannerFolding_Q34_Q35_AndEdgeCases(t *testing.T) {
	ctx := context.Background()
	fx := openCB2TestFixtures(t, 1024, true)
	defer fx.close()

	cases := []struct {
		name           string
		plan           QueryPlan
		wantFolded     bool
		wantKeptKeys   int
		wantSingleFast bool
	}{
		{
			name: "Q34_constant_literal_and_URL",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "__grp_0", Expr: Lit(Int64Value(1))},
						{Name: "__grp_1", Expr: Field("URL")},
					},
					Aggs: []AggSpec{
						{Name: "__agg_0", Op: AggCountStar},
					},
				},
				PostProject: []NamedExpr{
					{Name: "one", Expr: Field("__grp_0")},
					{Name: "URL", Expr: Field("__grp_1")},
					{Name: "c", Expr: Field("__agg_0")},
				},
				OrderBy: []OrderBySpec{
					{Field: "__agg_0", Desc: true},
					{Field: "__grp_1", Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			wantFolded:     true,
			wantKeptKeys:   1,
			wantSingleFast: true,
		},
		{
			name: "Q34_multiple_constants_no_postproject",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c1", Expr: Lit(Int64Value(1))},
						{Name: "c2", Expr: Lit(StringValue("const_tag"))},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "cnt", Desc: true},
					{Field: "URL", Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			wantFolded:     true,
			wantKeptKeys:   1,
			wantSingleFast: true,
		},
		{
			name: "all_constant_keys_nonempty",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k1", Expr: Lit(Int64Value(1))},
						{Name: "k2", Expr: Lit(StringValue("hello"))},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
					},
				},
			},
			wantFolded:     true,
			wantKeptKeys:   1,
			wantSingleFast: false,
		},
		{
			name: "all_constant_keys_zero_match_filter",
			plan: QueryPlan{
				Filter: Eq(Field("RegionID"), Lit(Int64Value(-99999))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k1", Expr: Lit(Int64Value(1))},
						{Name: "k2", Expr: Lit(StringValue("hello"))},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
					},
				},
			},
			wantFolded:     true,
			wantKeptKeys:   1,
			wantSingleFast: false,
		},
		{
			name: "Q35_functional_dependency_ClientIP_subtractions",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "__grp_0", Expr: Field("ClientIP")},
						{Name: "__grp_1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
						{Name: "__grp_2", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(2)))},
						{Name: "__grp_3", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(3)))},
					},
					Aggs: []AggSpec{
						{Name: "__agg_0", Op: AggCountStar},
					},
				},
				PostProject: []NamedExpr{
					{Name: "ClientIP", Expr: Field("__grp_0")},
					{Name: "ip_m1", Expr: Field("__grp_1")},
					{Name: "ip_m2", Expr: Field("__grp_2")},
					{Name: "ip_m3", Expr: Field("__grp_3")},
					{Name: "c", Expr: Field("__agg_0")},
				},
				OrderBy: []OrderBySpec{
					{Field: "__agg_0", Desc: true},
					{Field: "__grp_0", Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			wantFolded:     true,
			wantKeptKeys:   1,
			wantSingleFast: true,
		},
		{
			name: "Q35_FD_with_HAVING_and_ORDER_BY_on_folded_keys_and_no_PostProject",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "ip", Expr: Field("ClientIP")},
						{Name: "ip_m1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
						{Name: "ip_p5", Expr: Bin(OpAdd, Field("ClientIP"), Lit(Int64Value(5)))},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
					},
				},
				Having: Gt(Field("ip_m1"), Lit(Int64Value(100005))),
				OrderBy: []OrderBySpec{
					{Field: "ip_p5", Desc: true, NullsLast: true},
				},
				Limit: 10,
			},
			wantFolded:     true,
			wantKeptKeys:   1,
			wantSingleFast: true,
		},
		{
			name: "duplicate_base_key_and_count_distinct_composition",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k_const", Expr: Lit(Int64Value(42))},
						{Name: "r1", Expr: Field("RegionID")},
						{Name: "r2", Expr: Field("RegionID")},
					},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "u", Desc: true},
					{Field: "r1", Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			wantFolded:     true,
			wantKeptKeys:   1,
			wantSingleFast: false, // has AggCountDistinct -> hits pairHashCountDistinct!
		},
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rowPlan, err := Compile(fx.rowCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rowPlan.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			colPlan, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			folded, ok := colPlan.foldColumnarGroupByPlan()
			if ok != tc.wantFolded {
				t.Fatalf("foldColumnarGroupByPlan() ok=%v want %v", ok, tc.wantFolded)
			}
			if tc.wantFolded {
				if len(folded.groupKeys) != tc.wantKeptKeys {
					t.Fatalf("folded groupKeys=%d want %d", len(folded.groupKeys), tc.wantKeptKeys)
				}
				if tc.wantSingleFast {
					if _, _, fastOK := folded.compileFastSingleKeyGroupBy(); !fastOK {
						t.Fatalf("expected folded plan to hit compileFastSingleKeyGroupBy")
					}
				}
			}

			got, err := colPlan.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			if got.Stats.Route != RouteColumnarScan {
				t.Fatalf("route=%s want %s", got.Stats.Route, RouteColumnarScan)
			}
			if got.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("PrimaryDocsRead=%d want 0", got.Stats.PrimaryDocsRead)
			}
			assertRowsExactParity(t, tc.name, got.Rows, want.Rows)
		})
	}

	// Verify all-constant GROUP BY on empty table emits 0 rows (never 1).
	allConstPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Lit(Int64Value(1))},
				{Name: "k2", Expr: Lit(Int64Value(2))},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	ep, err := Compile(fx.empty, fx.mgr, allConstPlan, opts)
	if err != nil {
		t.Fatalf("compile empty all-const: %v", err)
	}
	res, err := ep.Execute(ctx)
	if err != nil {
		t.Fatalf("exec empty all-const: %v", err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("empty all-const GROUP BY emitted %d rows, want 0", len(res.Rows))
	}

	// Regression test: PreProject alias emitting mixed Int64(2^53) and
	// Float64(2^53) with GROUP BY a, a + 1 MUST NOT fold a + 1, because
	// Int64(2^53)+1 == 2^53+1 whereas Float64(2^53)+1 == 2^53 (2 groups).
	t.Run("mixed_preproject_int64_float64_not_folded", func(t *testing.T) {
		mixedPlan := QueryPlan{
			Filter: In(Field("RegionID"), Int64Value(0), Int64Value(10)),
			PreProject: []NamedExpr{
				{
					Name: "a",
					Expr: Call("CASE",
						Eq(Field("RegionID"), Lit(Int64Value(0))),
						Lit(Int64Value(9007199254740992)),
						Lit(Float64Value(9007199254740992.0)),
					),
				},
			},
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "k0", Expr: Field("a")},
					{Name: "k1", Expr: Bin(OpAdd, Field("a"), Lit(Int64Value(1)))},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
				},
			},
			OrderBy: []OrderBySpec{
				{Field: "k1", Desc: false},
			},
		}
		rowPlan, err := Compile(fx.rowCol, fx.mgr, mixedPlan, opts)
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		want, err := rowPlan.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}
		if len(want.Rows) != 2 {
			t.Fatalf("expected 2 groups from row scan, got %d", len(want.Rows))
		}

		colPlan, err := Compile(fx.colCol, fx.mgr, mixedPlan, opts)
		if err != nil {
			t.Fatalf("compile col: %v", err)
		}
		if _, folded := colPlan.foldColumnarGroupByPlan(); folded {
			t.Fatalf("PreProject mixed-representation alias must NOT fold dependent expression a + 1")
		}
		got, err := colPlan.Execute(ctx)
		if err != nil {
			t.Fatalf("exec col: %v", err)
		}
		assertRowsExactParity(t, "mixed_preproject_int64_float64", got.Rows, want.Rows)
	})

	// Regression test: float64/double column must NOT fold dependent formatting
	// expressions (since -0.0 and +0.0 group equal but format differently).
	t.Run("double_column_dependent_expr_not_folded", func(t *testing.T) {
		dblPlan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "s", Expr: Field("Score")},
					{Name: "s_str", Expr: Bin(OpConcat, Field("Score"), Lit(StringValue("x")))},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{{Field: "s", Desc: false, NullsLast: true}, {Field: "s_str", Desc: false, NullsLast: true}},
		}
		colPlan, err := Compile(fx.colCol, fx.mgr, dblPlan, opts)
		if err != nil {
			t.Fatalf("compile col: %v", err)
		}
		if _, folded := colPlan.foldColumnarGroupByPlan(); folded {
			t.Fatalf("double column must NOT fold dependent expression Score || 'x'")
		}
	})
}

func TestColumnarGroupByUnorderedLimitEarlyExit_AndQ17Safety(t *testing.T) {
	ctx := context.Background()
	fx := openCB2TestFixtures(t, 2048, true)
	defer fx.close()

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	// 1. Pure aggregate-free unordered GROUP BY ... LIMIT N MUST early-exit.
	earlyExitCases := []struct {
		name  string
		plan  QueryPlan
		limit int
	}{
		{
			name: "single_int64_key_limit5",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
				},
				Limit: 5,
			},
			limit: 5,
		},
		{
			name: "single_dict_string_key_offset2_limit3",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
				},
				Offset: 2,
				Limit:  3,
			},
			limit: 3,
		},
		{
			name: "multi_key_filtered_limit4",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "RegionID", Expr: Field("RegionID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
				},
				Limit: 4,
			},
			limit: 4,
		},
		{
			name: "folded_const_plus_early_exit_limit4",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "one", Expr: Lit(Int64Value(1))},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
				},
				Limit: 4,
			},
			limit: 4,
		},
	}

	for _, tc := range earlyExitCases {
		t.Run(tc.name, func(t *testing.T) {
			// Compute full set of valid groups from rowCol without Limit/Offset.
			fullPlan := tc.plan
			fullPlan.Limit = 0
			fullPlan.Offset = 0
			rp, err := Compile(fx.rowCol, fx.mgr, fullPlan, opts)
			if err != nil {
				t.Fatalf("compile full: %v", err)
			}
			fullRes, err := rp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec full: %v", err)
			}
			validSet := make(map[string]struct{}, len(fullRes.Rows))
			rowKey := func(r Row) string {
				var s string
				for i, v := range r.Values {
					if i > 0 {
						s += "|"
					}
					s += fmt.Sprintf("%d:%v", v.Kind, v)
				}
				return s
			}
			for _, r := range fullRes.Rows {
				validSet[rowKey(r)] = struct{}{}
			}

			cp, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			checkPlan := cp
			if folded, ok := cp.foldColumnarGroupByPlan(); ok {
				checkPlan = folded
			}
			if _, ok := checkPlan.canEarlyExitUnorderedGroupBy(); !ok {
				t.Fatalf("expected canEarlyExitUnorderedGroupBy=true")
			}

			got, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			if got.Stats.Route != RouteColumnarScan {
				t.Fatalf("route=%s want %s", got.Stats.Route, RouteColumnarScan)
			}
			if len(got.Rows) != tc.limit {
				t.Fatalf("got %d rows want %d", len(got.Rows), tc.limit)
			}
			if got.Stats.RowsExamined >= 2048 {
				t.Fatalf("expected early exit before scanning all 2048 rows, got RowsExamined=%d", got.Stats.RowsExamined)
			}
			seen := make(map[string]struct{}, len(got.Rows))
			for _, r := range got.Rows {
				k := rowKey(r)
				if _, ok := validSet[k]; !ok {
					t.Fatalf("returned group %q not in full valid group set", k)
				}
				if _, dup := seen[k]; dup {
					t.Fatalf("duplicate group %q returned", k)
				}
				seen[k] = struct{}{}
			}
		})
	}

	// 2. MaxScanDocs with early-exit: sufficient budget succeeds, tiny budget fails.
	t.Run("early_exit_MaxScanDocs", func(t *testing.T) {
		p := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
			},
			Limit: 3,
		}
		cpOK, err := Compile(fx.colCol, fx.mgr, p, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   50,
		})
		if err != nil {
			t.Fatalf("compile ok: %v", err)
		}
		res, err := cpOK.Execute(ctx)
		if err != nil {
			t.Fatalf("expected success within MaxScanDocs=50, got err=%v", err)
		}
		if len(res.Rows) != 3 {
			t.Fatalf("got %d rows want 3", len(res.Rows))
		}

		cpFail, err := Compile(fx.colCol, fx.mgr, p, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   1,
		})
		if err != nil {
			t.Fatalf("compile fail: %v", err)
		}
		_, err = cpFail.Execute(ctx)
		if !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("got err=%v want ErrScanLimitExceeded", err)
		}
	})

	// 3. Q17 MUST NOT early-exit because it has COUNT(*)! Every returned group
	// must have the exact full-table count across all 2048 rows.
	t.Run("Q17_no_early_exit_exact_counts", func(t *testing.T) {
		q17Plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
				},
			},
			Limit: 10,
		}

		cp, err := Compile(fx.colCol, fx.mgr, q17Plan, opts)
		if err != nil {
			t.Fatalf("compile q17: %v", err)
		}
		if _, ok := cp.canEarlyExitUnorderedGroupBy(); ok {
			t.Fatalf("Q17 has COUNT(*) and MUST NOT allow unordered early-exit")
		}
		got, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec q17: %v", err)
		}
		if got.Stats.RowsExamined != 2048 {
			t.Fatalf("Q17 must examine all 2048 rows for exact COUNT(*), got %d", got.Stats.RowsExamined)
		}

		// Compare every returned group's count against the full un-limited row scan.
		fullQ17 := q17Plan
		fullQ17.Limit = 0
		rp, err := Compile(fx.rowCol, fx.mgr, fullQ17, opts)
		if err != nil {
			t.Fatalf("compile full q17: %v", err)
		}
		fullRes, err := rp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec full q17: %v", err)
		}
		wantCounts := make(map[string]int64, len(fullRes.Rows))
		keyOf := func(vals []Value) string {
			return fmt.Sprintf("%d:%d|%d:%s", vals[0].Kind, vals[0].I64, vals[1].Kind, string(vals[1].Bytes))
		}
		for _, r := range fullRes.Rows {
			wantCounts[keyOf(r.Values)] = r.Values[2].I64
		}
		if len(got.Rows) != 10 {
			t.Fatalf("Q17 returned %d rows, want 10", len(got.Rows))
		}
		for i, r := range got.Rows {
			k := keyOf(r.Values)
			wc, ok := wantCounts[k]
			if !ok {
				t.Fatalf("Q17 row %d key %q not found in full counts", i, k)
			}
			if r.Values[2].I64 != wc {
				t.Fatalf("Q17 row %d key %q count=%d want exact full-table count=%d", i, k, r.Values[2].I64, wc)
			}
		}
	})

	// 4. Guards: ORDER BY, HAVING, and DISTINCT must NOT trigger early-exit.
	t.Run("early_exit_guards", func(t *testing.T) {
		nonEarly := []QueryPlan{
			{
				GroupBy: &GroupBySpec{Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}}},
				OrderBy: []OrderBySpec{{Field: "URL"}},
				Limit:   5,
			},
			{
				GroupBy: &GroupBySpec{Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}}},
				Having:  Gt(Call("LENGTH", Field("URL")), Lit(Int64Value(5))),
				Limit:   5,
			},
			{
				GroupBy:  &GroupBySpec{Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}}},
				Distinct: true,
				Limit:    5,
			},
		}
		for idx, p := range nonEarly {
			cp, err := Compile(fx.colCol, fx.mgr, p, opts)
			if err != nil {
				t.Fatalf("compile guard %d: %v", idx, err)
			}
			if _, ok := cp.canEarlyExitUnorderedGroupBy(); ok {
				t.Fatalf("guard case %d must NOT enable early-exit", idx)
			}
		}
	})
}

func TestColumnarMultiAggCountDistinct_Int64SumOverflowAndFloatFallback(t *testing.T) {
	ctx := context.Background()
	optsDB := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	optsDB.BackgroundCheckpointInterval = -1
	optsDB.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer cleanupDB()
	mgr := collections.NewCollectionManager(d)
	defer mgr.Close()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "ov_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create ov_row: %v", err)
	}
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "k", "path": "k", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "u", "path": "u", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "bigv", "path": "bigv", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "fv", "path": "fv", "value_type": "double", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "ov_col",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("create ov_col: %v", err)
	}
	rowCol, _ := mgr.OpenCollection("ov_row")
	colCol, _ := mgr.OpenCollection("ov_col")

	// Two batches so parallel merge is exercised with int64 SUM overflow to uint64
	// and huge float64 triggering safe fallback.
	batches := []struct {
		ids  [][]byte
		docs [][]byte
	}{
		{
			ids: [][]byte{[]byte("1"), []byte("2")},
			docs: [][]byte{
				[]byte(fmt.Sprintf(`{"k":1,"u":10,"bigv":%d,"fv":%s}`, math.MaxInt64-5, strconv.FormatFloat(math.MaxFloat64*0.75, 'g', -1, 64))),
				[]byte(`{"k":1,"u":20,"bigv":100,"fv":1.5}`),
			},
		},
		{
			ids: [][]byte{[]byte("3"), []byte("4")},
			docs: [][]byte{
				[]byte(`{"k":1,"u":20,"bigv":50,"fv":2.5}`),
				[]byte(`{"k":2,"u":30,"bigv":-5,"fv":3.0}`),
			},
		},
	}
	for _, b := range batches {
		if _, err := rowCol.InsertBatch(b.ids, b.docs); err != nil {
			t.Fatalf("insert row: %v", err)
		}
		if _, err := colCol.InsertBatch(b.ids, b.docs); err != nil {
			t.Fatalf("insert col: %v", err)
		}
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	for _, tc := range []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "int64_sum_overflow_to_uint64",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
					Aggs: []AggSpec{
						{Name: "s", Op: AggSum, Expr: Field("bigv")},
						{Name: "u", Op: AggCountDistinct, Expr: Field("u")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k"}},
			},
		},
		{
			name: "float64_huge_sum_safe_fallback",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
					Aggs: []AggSpec{
						{Name: "fs", Op: AggSum, Expr: Field("fv")},
						{Name: "u", Op: AggCountDistinct, Expr: Field("u")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k"}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp, err := Compile(rowCol, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}
			cp, err := Compile(colCol, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			got, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			assertRowsExactParity(t, tc.name, got.Rows, want.Rows)
		})
	}
}
