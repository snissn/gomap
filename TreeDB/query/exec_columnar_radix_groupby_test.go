package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

type cb4TestFixture struct {
	mgr    *collections.CollectionManager
	rowCol *collections.Collection
	colCol *collections.Collection
	empty  *collections.Collection
	close  func()
}

func openCB4TestFixture(tb testing.TB, rows []map[string]any) cb4TestFixture {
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
		Name:    "cb4_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create cb4_row: %v", err)
	}

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "WatchID", "path": "WatchID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchEngineID", "path": "SearchEngineID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "BigVal", "path": "BigVal", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "Score", "path": "Score", "value_type": "double", "nullable": true, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "PlainTag", "path": "PlainTag", "value_type": "string", "dictionary": false, "nullable": true, "owner": "typed_column_part"}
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
		Name:    "cb4_col",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create cb4_col: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "cb4_empty",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create cb4_empty: %v", err)
	}

	rowCol, err := mgr.OpenCollection("cb4_row")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open cb4_row: %v", err)
	}
	colCol, err := mgr.OpenCollection("cb4_col")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open cb4_col: %v", err)
	}
	emptyCol, err := mgr.OpenCollection("cb4_empty")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open cb4_empty: %v", err)
	}

	const batchSize = 2048
	for start := 0; start < len(rows); start += batchSize {
		end := min(start+batchSize, len(rows))
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			raw, err := json.Marshal(rows[i])
			if err != nil {
				tb.Fatalf("marshal row %d: %v", i, err)
			}
			ids = append(ids, []byte(fmt.Sprintf("r-%07d", i)))
			docs = append(docs, raw)
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("insert row batch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("insert col batch: %v", err)
		}
	}

	return cb4TestFixture{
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

func canonicalRowsKey(r Row) string {
	b, _ := json.Marshal(r.Values)
	return string(b)
}

func assertRowsExactMatch(t *testing.T, label string, got, want []Row, ordered bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got=%d want=%d", label, len(got), len(want))
	}
	if !ordered {
		gs := make([]string, len(got))
		ws := make([]string, len(want))
		for i := range got {
			gs[i] = canonicalRowsKey(got[i])
			ws[i] = canonicalRowsKey(want[i])
		}
		sort.Strings(gs)
		sort.Strings(ws)
		for i := range gs {
			if gs[i] != ws[i] {
				t.Fatalf("%s: unordered mismatch at %d:\ngot:  %s\nwant: %s", label, i, gs[i], ws[i])
			}
		}
		return
	}
	for i := range got {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s: row %d len got=%d want=%d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for c := range got[i].Values {
			gv := got[i].Values[c]
			wv := want[i].Values[c]
			if gv.Kind != wv.Kind {
				t.Fatalf("%s: row %d col %d kind got=%v (%v) want=%v (%v)", label, i, c, gv.Kind, gv, wv.Kind, wv)
			}
			switch gv.Kind {
			case KindNull, KindMissing:
			case KindInt64:
				if gv.I64 != wv.I64 {
					t.Fatalf("%s: row %d col %d int64 got=%d want=%d", label, i, c, gv.I64, wv.I64)
				}
			case KindUint64:
				if gv.U64 != wv.U64 {
					t.Fatalf("%s: row %d col %d uint64 got=%d want=%d", label, i, c, gv.U64, wv.U64)
				}
			case KindFloat64:
				if math.IsNaN(gv.F64) && math.IsNaN(wv.F64) {
					continue
				}
				if math.Abs(gv.F64-wv.F64) > 1e-9*math.Max(1, math.Abs(wv.F64)) {
					t.Fatalf("%s: row %d col %d float64 got=%g want=%g", label, i, c, gv.F64, wv.F64)
				}
			case KindString:
				if gv.AsString() != wv.AsString() {
					t.Fatalf("%s: row %d col %d string got=%q want=%q", label, i, c, gv.AsString(), wv.AsString())
				}
			default:
				if canonicalRowsKey(got[i]) != canonicalRowsKey(want[i]) {
					t.Fatalf("%s: row %d col %d mismatch got=%v want=%v", label, i, c, gv, wv)
				}
			}
		}
	}
}

func runPlanWithRadixToggle(
	t *testing.T,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	plan QueryPlan,
	opts QueryOptions,
	disableRadix bool,
) ([]Row, ExecutionStats, radixExecTelemetry) {
	t.Helper()
	var tel radixExecTelemetry
	radixTestHooks.Store(&radixSpillTestHooks{
		forceDisable: disableRadix,
		onComplete: func(s radixExecTelemetry) {
			tel = s
		},
	})
	defer radixTestHooks.Store(nil)

	cp, err := Compile(col, mgr, plan, opts)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute (disableRadix=%v): %v", disableRadix, err)
	}
	return res.Rows, res.Stats, tel
}

func TestColumnarRadixGroupBy_AllShapesAndClickBenchParity(t *testing.T) {
	rows := make([]map[string]any, 0, 1500)
	for i := 0; i < 1500; i++ {
		rec := map[string]any{
			"WatchID":         int64(10000 + (i % 413)),
			"UserID":          int64(1000 + (i % 73)),
			"ClientIP":        int64(500 + (i % 29)),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i % 2),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"BigVal":          int64(i * 10),
			"Score":           float64(i%11)*1.5 - 3.25,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/60)%24, i%60, i%59),
			"SearchPhrase":    fmt.Sprintf("phrase-%d", i%37),
			"URL":             fmt.Sprintf("https://example.com/p/%d", i%89),
			"PlainTag":        fmt.Sprintf("tag-%d", i%41),
		}
		if i%5 == 0 {
			rec["SearchPhrase"] = ""
		}
		// Inject NULLs across every key and agg column to exercise exact SQL NULL semantics.
		if i%19 == 0 {
			rec["UserID"] = nil
		}
		if i%23 == 0 {
			rec["ClientIP"] = nil
		}
		if i%29 == 0 {
			rec["SearchPhrase"] = nil
		}
		if i%31 == 0 {
			rec["URL"] = nil
		}
		if i%37 == 0 {
			rec["PlainTag"] = nil
		}
		if i%41 == 0 {
			rec["EventTime"] = nil
		}
		if i%17 == 0 {
			rec["IsRefresh"] = nil
			rec["ResolutionWidth"] = nil
			rec["Score"] = nil
		}
		if i%43 == 0 {
			rec["EventTime"] = "not-a-timestamp"
		}
		// Ensure some rows have zero keys explicitly (0 != NULL, "" != NULL).
		if i%53 == 0 {
			rec["UserID"] = int64(0)
			rec["ClientIP"] = int64(0)
			rec["SearchPhrase"] = ""
		}
		rows = append(rows, rec)
	}

	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	baseOpts := QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
	}

	cases := []struct {
		name    string
		plan    QueryPlan
		ordered bool
	}{
		{
			name: "Q15_SingleInt64_CountStar_Top10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			ordered: true,
		},
		{
			name: "Q35_FoldedSingleInt64_ClientIP_Exprs",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c0", Expr: Field("ClientIP")},
						{Name: "c1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
						{Name: "c2", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(2)))},
						{Name: "c3", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(3)))},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("c0"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			ordered: true,
		},
		{
			name: "Q30_PairInt64_Filtered_CountSumAvgMinMaxCountCol",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
						{Name: "mn", Op: AggMin, Expr: Field("ResolutionWidth")},
						{Name: "mx", Op: AggMax, Expr: Field("ResolutionWidth")},
						{Name: "cnt_col", Op: AggCount, Expr: Field("IsRefresh")},
						{Name: "fsum", Op: AggSum, Expr: Field("Score")},
						{Name: "favg", Op: AggAvg, Expr: Field("Score")},
						{Name: "fmin", Op: AggMin, Expr: Field("Score")},
						{Name: "fmax", Op: AggMax, Expr: Field("Score")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("SearchEngineID"), Desc: false, NullsLast: true},
					{Expr: Field("ClientIP"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
			ordered: true,
		},
		{
			name: "Q32_PairInt64_Unfiltered_Top10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false, NullsLast: true},
					{Expr: Field("ClientIP"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			ordered: true,
		},
		{
			name: "Q12_SingleDictString_Filtered_Top10",
			plan: QueryPlan{
				Filter: Bin(OpAnd,
					Bin(OpGte, Field("SearchEngineID"), Lit(Int64Value(0))),
					Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("SearchPhrase"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			ordered: true,
		},
		{
			name: "Q33_SingleDictString_Unfiltered_OffsetLimit",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Offset: 5,
				Limit:  10,
			},
			ordered: true,
		},
		{
			name: "Q34_FoldedConstAndString_Top10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "one", Expr: Lit(Int64Value(1))},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			ordered: true,
		},
		{
			name: "SinglePlainNonDictString_WithSumAvg",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "PlainTag", Expr: Field("PlainTag")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("ResolutionWidth")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				Having: Bin(OpGt, Field("c"), Lit(Int64Value(10))),
				OrderBy: []OrderBySpec{
					{Expr: Field("PlainTag"), Desc: false, NullsLast: false},
				},
			},
			ordered: true,
		},
		{
			name: "Q14_Q16_Int64String_FilteredAndUnfiltered",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("SearchEngineID"), Desc: false, NullsLast: true},
					{Expr: Field("SearchPhrase"), Desc: false, NullsLast: true},
				},
				Limit: 12,
			},
			ordered: true,
		},
		{
			name: "Permuted_StringInt64_OrderPreservation",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
						{Name: "UserID", Expr: Field("UserID")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("SearchPhrase"), Desc: false, NullsLast: true},
					{Expr: Field("UserID"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
			ordered: true,
		},
		{
			name: "Q18_UserID_ExtractMinute_SearchPhrase_DirectExpr",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false, NullsLast: true},
					{Expr: Field("m"), Desc: false, NullsLast: true},
					{Expr: Field("SearchPhrase"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
			ordered: true,
		},
		{
			name: "Q18_UserID_ExtractMinute_SearchPhrase_ViaPreProject",
			plan: QueryPlan{
				PreProject: []NamedExpr{
					{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				},
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Field("m")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false, NullsLast: true},
					{Expr: Field("m"), Desc: false, NullsLast: true},
					{Expr: Field("SearchPhrase"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
			ordered: true,
		},
		{
			name: "GeneralFilter_WithHavingAndNoLimit",
			plan: QueryPlan{
				Filter: Bin(OpOr,
					Bin(OpEq, Field("SearchEngineID"), Lit(Int64Value(1))),
					Bin(OpEq, Field("SearchEngineID"), Lit(Int64Value(3))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("ResolutionWidth")},
					},
				},
				Having: Bin(OpGte, Field("c"), Lit(Int64Value(2))),
			},
			ordered: false,
		},
		{
			name: "GroupBy_WithDistinctAndPostProject",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				PostProject: []NamedExpr{{Name: "c", Expr: Field("c")}},
				Distinct:    true,
				OrderBy:     []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Limit:       8,
			},
			ordered: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, gotStats, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, baseOpts, false)
			want, wantStats, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, baseOpts, true)
			if !tel.usedRadix {
				t.Fatalf("%s: expected radix path to activate", tc.name)
			}
			if gotStats.RowsExamined != wantStats.RowsExamined {
				t.Fatalf("%s: RowsExamined got=%d want=%d", tc.name, gotStats.RowsExamined, wantStats.RowsExamined)
			}
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)

			// Verify empty collection emits 0 rows for GROUP BY.
			emptyRows, _, _ := runPlanWithRadixToggle(t, fx.empty, fx.mgr, tc.plan, baseOpts, false)
			if len(emptyRows) != 0 {
				t.Fatalf("%s empty: got %d rows, want 0", tc.name, len(emptyRows))
			}

			// Verify 0-match filter on non-empty columnar collection activates radix and emits 0 rows.
			zeroPlan := tc.plan
			zeroPlan.Filter = Bin(OpEq, Field("WatchID"), Lit(Int64Value(-999999)))
			zeroRows, _, zeroTel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, zeroPlan, baseOpts, false)
			if !zeroTel.usedRadix {
				t.Fatalf("%s zero-match: expected radix path to activate", tc.name)
			}
			if len(zeroRows) != 0 {
				t.Fatalf("%s zero-match: got %d rows, want 0", tc.name, len(zeroRows))
			}
		})
	}
}

func TestColumnarRadixGroupBy_Q17UnorderedLimitEarlyStop(t *testing.T) {
	rows := make([]map[string]any, 4000)
	for i := range rows {
		rows[i] = map[string]any{
			"UserID":       int64(i % 1500),
			"SearchPhrase": fmt.Sprintf("q17-phrase-%d", i%1500),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	// Ground truth full counts per (UserID, SearchPhrase).
	fullPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	fullRows, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, true)
	truth := make(map[string]int64, len(fullRows))
	for _, r := range fullRows {
		k := fmt.Sprintf("%d|%s", r.Values[0].I64, r.Values[1].AsString())
		truth[k] = r.Values[2].I64
	}

	// Q17 shape: GROUP BY UserID, SearchPhrase LIMIT 10 (no ORDER BY).
	q17Plan := QueryPlan{
		GroupBy: fullPlan.GroupBy,
		Limit:   10,
	}
	got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, q17Plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, false)
	if !tel.usedRadix {
		t.Fatalf("expected radix path")
	}
	if !tel.earlyStopped {
		t.Fatalf("expected Phase 2 unordered-LIMIT early-stop to trigger")
	}
	if len(got) != 10 {
		t.Fatalf("Q17 len=%d want 10", len(got))
	}
	seen := make(map[string]bool, len(got))
	for i, r := range got {
		k := fmt.Sprintf("%d|%s", r.Values[0].I64, r.Values[1].AsString())
		if seen[k] {
			t.Fatalf("Q17 duplicate group %s at row %d", k, i)
		}
		seen[k] = true
		wantCnt, ok := truth[k]
		if !ok {
			t.Fatalf("Q17 unexpected group %s", k)
		}
		if r.Values[2].I64 != wantCnt {
			t.Fatalf("Q17 group %s exact COUNT(*) got=%d want=%d", k, r.Values[2].I64, wantCnt)
		}
	}

	// Q17 with HAVING + OFFSET + LIMIT: must keep pulling partitions until post-HAVING target is met.
	q17Having := QueryPlan{
		GroupBy: fullPlan.GroupBy,
		Having:  Bin(OpGte, Field("c"), Lit(Int64Value(3))),
		Offset:  3,
		Limit:   5,
	}
	gotH, _, telH := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, q17Having, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, false)
	if !telH.usedRadix || len(gotH) != 5 {
		t.Fatalf("Q17 HAVING+OFFSET+LIMIT: used=%v len=%d want 5", telH.usedRadix, len(gotH))
	}
	for _, r := range gotH {
		k := fmt.Sprintf("%d|%s", r.Values[0].I64, r.Values[1].AsString())
		if r.Values[2].I64 != truth[k] || r.Values[2].I64 < 3 {
			t.Fatalf("Q17 HAVING row %s got=%d want=%d (>=3)", k, r.Values[2].I64, truth[k])
		}
	}
}

func TestColumnarRadixGroupBy_SumInt64OverflowParity(t *testing.T) {
	rows := []map[string]any{
		{"UserID": int64(1), "BigVal": int64(math.MaxInt64 - 10)},
		{"UserID": int64(1), "BigVal": int64(100)},
		{"UserID": int64(2), "BigVal": int64(math.MaxInt64 - 5)},
		{"UserID": int64(2), "BigVal": int64(math.MaxInt64 - 5)},
		{"UserID": int64(2), "BigVal": int64(math.MaxInt64 - 5)},
		{"UserID": int64(3), "BigVal": int64(math.MinInt64 + 10)},
		{"UserID": int64(3), "BigVal": int64(-100)},
		{"UserID": int64(4), "BigVal": nil},
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
			Aggs: []AggSpec{
				{Name: "s", Op: AggSum, Expr: Field("BigVal")},
				{Name: "a", Op: AggAvg, Expr: Field("BigVal")},
				{Name: "c", Op: AggCount, Expr: Field("BigVal")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("UserID")}},
	}
	for _, exactStr := range []bool{false, true} {
		opts := QueryOptions{
			NullSemantics:     NullSemanticsSQL,
			Workers:           2,
			ExactIntSumString: exactStr,
		}
		got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, opts, false)
		want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, opts, true)
		if !tel.usedRadix {
			t.Fatalf("exactStr=%v: expected radix path", exactStr)
		}
		assertRowsExactMatch(t, fmt.Sprintf("overflow_exactStr_%v", exactStr), got, want, true)
	}
}

func TestColumnarRadixGroupBy_ForcedDiskSpillAndZeroTempLeaks(t *testing.T) {
	// 50,000 rows with 50,000 unique (WatchID, ClientIP) keys + high-card URLs & Q18 keys.
	const numRows = 50000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		// Create a small deterministic set of heavier keys so Top-10 has a unique deterministic ordering.
		watchID := int64(100000 + i)
		clientIP := int64(200000 + (i % 997))
		url := fmt.Sprintf("https://spill-test.example.org/item/%06d/path", i)
		phrase := fmt.Sprintf("spill-phrase-%05d", i)
		userID := int64(500000 + i)
		if i < 200 {
			hot := i % 15
			watchID = int64(hot + 1)
			clientIP = int64(hot + 10)
			url = fmt.Sprintf("https://spill-test.example.org/hot/%02d", hot)
			phrase = fmt.Sprintf("hot-phrase-%02d", hot)
			userID = int64(hot + 1)
		}
		rows[i] = map[string]any{
			"WatchID":         watchID,
			"ClientIP":        clientIP,
			"UserID":          userID,
			"IsRefresh":       int64(i % 3),
			"ResolutionWidth": int64(1024 + (i%4)*256),
			"EventTime":       fmt.Sprintf("2013-07-15 12:%02d:00", i%60),
			"SearchPhrase":    phrase,
			"URL":             url,
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q32_PairInt64_50kUnique",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
					{Expr: Field("ClientIP"), Desc: false},
				},
				Limit: 10,
			},
		},
		{
			name: "Q33_String_50kUnique",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false},
				},
				Limit: 10,
			},
		},
		{
			name: "Q18_IntIntStr_50kUnique",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false},
					{Expr: Field("m"), Desc: false},
					{Expr: Field("SearchPhrase"), Desc: false},
				},
				Limit: 10,
			},
		},
	}

	budgets := []int64{256 * 1024, 1024 * 1024}

	for _, tc := range plans {
		// Unbounded generic baseline.
		want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 512 * 1024 * 1024,
		}, true)

		for _, budget := range budgets {
			t.Run(fmt.Sprintf("%s_Budget_%dKiB", tc.name, budget/1024), func(t *testing.T) {
				var (
					dirMu     sync.Mutex
					spillDirs []string
					tel       radixExecTelemetry
				)
				radixTestHooks.Store(&radixSpillTestHooks{
					onSpillDir: func(dir string) {
						dirMu.Lock()
						spillDirs = append(spillDirs, dir)
						dirMu.Unlock()
					},
					onComplete: func(s radixExecTelemetry) {
						tel = s
					},
				})
				defer radixTestHooks.Store(nil)

				cp, err := Compile(fx.colCol, fx.mgr, tc.plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        4,
					MaxMemoryBytes: budget,
				})
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				res, err := cp.Execute(context.Background())
				if err != nil {
					t.Fatalf("Execute under %d KiB budget: %v", budget/1024, err)
				}
				if !tel.usedRadix {
					t.Fatalf("expected radix path to execute")
				}
				if tel.spillCount <= 0 || tel.spilledParts <= 0 || tel.spilledBytes <= 0 {
					t.Fatalf("expected disk spill under %d KiB budget, got telemetry=%+v", budget/1024, tel)
				}
				assertRowsExactMatch(t, tc.name, res.Rows, want, true)

				// Verify ZERO spill directories or files remain on disk.
				if len(spillDirs) == 0 {
					t.Fatalf("expected at least one spillDir recorded")
				}
				for _, d := range spillDirs {
					if _, err := os.Stat(d); !os.IsNotExist(err) {
						t.Fatalf("spill dir leaked on disk: %s (stat err=%v)", d, err)
					}
				}
			})
		}
	}
}

func TestColumnarRadixGroupBy_CancellationLimitsAndSpillCleanup(t *testing.T) {
	const numRows = 12000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(i + 1),
			"ClientIP":        int64(i % 97),
			"IsRefresh":       int64(1),
			"ResolutionWidth": int64(1280),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}

	// 1. Pre-canceled context must fail cleanly with context.Canceled and leave 0 spill dirs.
	t.Run("CanceledContext", func(t *testing.T) {
		var dirMu sync.Mutex
		var spillDirs []string
		radixTestHooks.Store(&radixSpillTestHooks{
			onSpillDir: func(dir string) {
				dirMu.Lock()
				spillDirs = append(spillDirs, dir)
				dirMu.Unlock()
			},
		})
		defer radixTestHooks.Store(nil)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 256 * 1024,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("got err=%v want context.Canceled", err)
		}
		for _, d := range spillDirs {
			if _, err := os.Stat(d); !os.IsNotExist(err) {
				t.Fatalf("leaked spill dir after cancel: %s", d)
			}
		}
	})

	// 2. Mid-flight cancel on first spillDir creation must clean up spillDir.
	t.Run("MidFlightCancelDuringSpill", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var dirMu sync.Mutex
		var spillDirs []string
		radixTestHooks.Store(&radixSpillTestHooks{
			onSpillDir: func(dir string) {
				dirMu.Lock()
				spillDirs = append(spillDirs, dir)
				dirMu.Unlock()
				cancel()
			},
		})
		defer radixTestHooks.Store(nil)

		cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 64 * 1024,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		_, err = cp.Execute(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on mid-spill cancel, got %v", err)
		}
		for _, d := range spillDirs {
			if _, err := os.Stat(d); !os.IsNotExist(err) {
				t.Fatalf("leaked spill dir after mid-spill cancel: %s", d)
			}
		}
	})

	// 3. MaxScanDocs enforcement.
	t.Run("MaxScanDocs", func(t *testing.T) {
		cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   100,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("got err=%v want ErrScanLimitExceeded", err)
		}
	})

	// 4. Impossibly tight MaxMemoryBytes (2 KiB) must fail closed with ErrMemoryLimitExceeded
	// and leak zero spill files.
	t.Run("ImpossibleMemoryBudgetFailClosed", func(t *testing.T) {
		var dirMu sync.Mutex
		var spillDirs []string
		radixTestHooks.Store(&radixSpillTestHooks{
			onSpillDir: func(dir string) {
				dirMu.Lock()
				spillDirs = append(spillDirs, dir)
				dirMu.Unlock()
			},
		})
		defer radixTestHooks.Store(nil)

		cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 2048,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(context.Background()); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("got err=%v want ErrMemoryLimitExceeded", err)
		}
		for _, d := range spillDirs {
			if _, err := os.Stat(d); !os.IsNotExist(err) {
				t.Fatalf("leaked spill dir after ErrMemoryLimitExceeded: %s", d)
			}
		}
	})
}

func TestColumnarRadixGroupBy_DensePairKeyWithCountOnlyInputs(t *testing.T) {
	// Regression for Codex P1: unfiltered, non-null pair-key batch with
	// COUNT(col) (both int64 and string count-only columns) alongside two
	// value-bearing aggregates (SUM, AVG) must select value-bearing inputs by
	// needVal/valPos rather than indexing aggInputs[0..1].
	rows := make([]map[string]any, 400)
	for i := range rows {
		rows[i] = map[string]any{
			"WatchID":         int64(1 + (i % 10)),
			"ClientIP":        int64(100 + (i % 5)),
			"UserID":          int64(9000 + i),
			"URL":             fmt.Sprintf("https://dense.example.org/%d", i%17),
			"IsRefresh":       int64(i % 2),
			"ResolutionWidth": int64(800 + (i%4)*200),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Name: "cnt_user", Op: AggCount, Expr: Field("UserID")},
				{Name: "cnt_url", Op: AggCount, Expr: Field("URL")},
				{Name: "sum_refresh", Op: AggSum, Expr: Field("IsRefresh")},
				{Name: "avg_width", Op: AggAvg, Expr: Field("ResolutionWidth")},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("WatchID")},
			{Expr: Field("ClientIP")},
		},
	}
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, opts, false)
	want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, opts, true)
	if !tel.usedRadix {
		t.Fatalf("expected radix path to activate")
	}
	assertRowsExactMatch(t, "dense_pair_with_count_only_inputs", got, want, true)
}

func TestColumnarRadixSpillStore_WriterBufferBudgetAccounting(t *testing.T) {
	// Regression for Codex P2: spill-writer buffers must be sized within
	// maxMemBytes and charged to liveMemBytes until SealForRead releases them.
	const maxMem = int64(256 * 1024)
	numParts, _ := chooseRadixPartitionLayout(4, maxMem)
	store := newRadixSpillStore(numParts, maxMem, "")
	defer store.Close()

	if int64(numParts)*int64(store.spillWriterBufBytes) > maxMem/4 {
		t.Fatalf("total writer buffers %d exceed maxMem/4 (%d)", int64(numParts)*int64(store.spillWriterBufBytes), maxMem/4)
	}

	payload := make([]byte, 2048)
	for round := 0; round < 60; round++ {
		for p := 0; p < numParts; p++ {
			if err := store.AppendChunk(p, payload, 32); err != nil {
				t.Fatalf("AppendChunk(%d): %v", p, err)
			}
			if live := store.LiveMemBytes(); live > maxMem/2 {
				t.Fatalf("round %d part %d: LiveMemBytes=%d exceeded spillTrigger (%d)", round, p, live, maxMem/2)
			}
		}
	}
	if store.spilledParts.Load() != int64(numParts) {
		t.Fatalf("expected all %d partitions spilled, got %d", numParts, store.spilledParts.Load())
	}
	wantWriterMem := int64(numParts) * int64(store.spillWriterBufBytes)
	if gotLive := store.LiveMemBytes(); gotLive != wantWriterMem {
		t.Fatalf("LiveMemBytes before SealForRead = %d, want exact active writer buffers %d", gotLive, wantWriterMem)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	if gotLive := store.LiveMemBytes(); gotLive != 0 {
		t.Fatalf("LiveMemBytes after SealForRead = %d, want 0", gotLive)
	}
	dir := store.SpillDir()
	store.Close()
	if dir != "" {
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("spill dir leaked after Close: %s (err=%v)", dir, err)
		}
	}
}

func BenchmarkColumnarRadixGroupBy_Q32_And_Q18(b *testing.B) {
	const numRows = 200000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(1000000 + i),
			"ClientIP":        int64(167772160 + (i % 4096)),
			"UserID":          int64(5000000 + (i % 50000)),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(1280 + (i%4)*160),
			"EventTime":       fmt.Sprintf("2013-07-15 12:%02d:05", i%60),
			"SearchPhrase":    fmt.Sprintf("bench-phrase-%d", i%256),
		}
	}
	fx := openCB4TestFixture(b, rows)
	defer fx.close()

	q32 := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	q18 := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}

	opts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 512 * 1024 * 1024,
	}

	for _, tc := range []struct {
		name string
		plan QueryPlan
	}{
		{"Q32_200kUnique", q32},
		{"Q18_200kRows", q18},
	} {
		for _, mode := range []struct {
			label        string
			disableRadix bool
		}{
			{"Radix", false},
			{"GenericFallback", true},
		} {
			b.Run(tc.name+"/"+mode.label, func(b *testing.B) {
				radixTestHooks.Store(&radixSpillTestHooks{forceDisable: mode.disableRadix})
				defer radixTestHooks.Store(nil)
				cp, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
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
						b.Fatalf("len=%d want 10", len(res.Rows))
					}
				}
			})
		}
	}
}
