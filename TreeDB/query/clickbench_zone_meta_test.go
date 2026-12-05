package query_test

import (
	"context"
	"fmt"
	treedb "github.com/snissn/gomap/TreeDB"
	"reflect"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestClickBenchCB1MetadataAggsZonePruningAndTopK(t *testing.T) {
	ctx := context.Background()
	mgr, rowCol, sidecarCol, shreddedCol, cleanup := openClickBenchColumnarTestFixtures(t, 4096)
	defer cleanup()

	opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}

	// 1. Metadata-direct unfiltered aggregates: COUNT, SUM, SUM(col +/-/* const), AVG, MIN, MAX.
	metaPlans := []struct {
		name string
		plan query.QueryPlan
	}{
		{
			name: "Q02_Q06_sum_avg_min_max",
			plan: query.QueryPlan{
				GroupBy: &query.GroupBySpec{
					Aggs: []query.AggSpec{
						{Name: "cnt_star", Op: query.AggCountStar},
						{Name: "cnt_adv", Op: query.AggCount, Expr: query.Field("AdvEngineID")},
						{Name: "sum_adv", Op: query.AggSum, Expr: query.Field("AdvEngineID")},
						{Name: "avg_w", Op: query.AggAvg, Expr: query.Field("ResolutionWidth")},
						{Name: "min_t", Op: query.AggMin, Expr: query.Field("EventTime")},
						{Name: "max_t", Op: query.AggMax, Expr: query.Field("EventTime")},
					},
				},
			},
		},
		{
			name: "Q29_affine_sums",
			plan: query.QueryPlan{
				GroupBy: &query.GroupBySpec{
					Aggs: []query.AggSpec{
						{Name: "s0", Op: query.AggSum, Expr: query.Field("ResolutionWidth")},
						{Name: "s_add", Op: query.AggSum, Expr: binExpr(query.OpAdd, query.Field("ResolutionWidth"), query.Lit(query.Int64Value(7)))},
						{Name: "s_sub", Op: query.AggSum, Expr: binExpr(query.OpSub, query.Field("ResolutionWidth"), query.Lit(query.Int64Value(3)))},
						{Name: "s_mul", Op: query.AggSum, Expr: binExpr(query.OpMul, query.Field("ResolutionWidth"), query.Lit(query.Int64Value(2)))},
					},
				},
			},
		},
	}

	for _, tc := range metaPlans {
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
				got, err := colPlan.Execute(ctx)
				if err != nil {
					t.Fatalf("exec %s: %v", col.Name(), err)
				}
				if got.Stats.Route != query.RouteColumnarScan || got.Stats.PrimaryDocsRead != 0 {
					t.Fatalf("%s: route=%s PrimaryDocsRead=%d", col.Name(), got.Stats.Route, got.Stats.PrimaryDocsRead)
				}
				if len(got.Rows) != 1 || len(got.Rows[0].Values) != len(want.Rows[0].Values) {
					t.Fatalf("%s: unexpected shape got=%d want=%d", col.Name(), len(got.Rows), len(want.Rows))
				}
				for ci := range want.Rows[0].Values {
					if !query.ValuesEqualForGroup(got.Rows[0].Values[ci], want.Rows[0].Values[ci], query.NullSemanticsSQL) {
						t.Fatalf("%s col %d: got %+v want %+v", col.Name(), ci, got.Rows[0].Values[ci], want.Rows[0].Values[ci])
					}
				}
			}
		})
	}

	// 2. Conjunctive zone pruning: verify parts are actually pruned before decoding.
	t.Run("conjunctive_zone_pruning", func(t *testing.T) {
		// EventTime is monotonically increasing across the 8 x 512-row parts:
		// filtering EventTime >= 1700010000 should prune early parts completely.
		stats, err := shreddedCol.ScanProjectedColumnsParallel(ctx, []string{"EventTime", "CounterID"}, collections.ColumnarBatchScanOptions{
			Workers: 1,
			ZonePredicates: []collections.ColumnZonePredicate{
				{Column: "EventTime", Op: collections.ColumnZoneOpGte, IntVal: 1700010000},
			},
		}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel range prune: %v", err)
		}
		if stats.PartsPruned == 0 || stats.GranulesPruned == 0 {
			t.Fatalf("expected PartsPruned>0 and GranulesPruned>0, got %+v", stats)
		}

		// Dictionary LIKE pruning: nonexistent pattern prunes ALL parts.
		dictStats, err := shreddedCol.ScanProjectedColumnsParallel(ctx, []string{"SearchPhrase"}, collections.ColumnarBatchScanOptions{
			Workers: 1,
			ZonePredicates: []collections.ColumnZonePredicate{
				{Column: "SearchPhrase", Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "%does_not_exist%"},
			},
		}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel dict LIKE prune: %v", err)
		}
		if dictStats.PartsScanned != 0 || dictStats.PartsPruned == 0 {
			t.Fatalf("expected all parts pruned on unmatched dict LIKE, got %+v", dictStats)
		}
	})

	// 3. Dynamic Top-K bound tightening: ASC and DESC EventTime LIMIT 3.
	t.Run("dynamic_topk_asc_desc", func(t *testing.T) {
		for _, desc := range []bool{false, true} {
			plan := query.QueryPlan{
				PostProject: []query.NamedExpr{
					{Name: "EventTime", Expr: query.Field("EventTime")},
					{Name: "CounterID", Expr: query.Field("CounterID")},
				},
				OrderBy: []query.OrderBySpec{{Field: "EventTime", Desc: desc}},
				Limit:   3,
			}
			rowPlan, err := query.Compile(rowCol, mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile row desc=%v: %v", desc, err)
			}
			want, err := rowPlan.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row desc=%v: %v", desc, err)
			}
			colPlan, err := query.Compile(shreddedCol, mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile shredded desc=%v: %v", desc, err)
			}
			got, err := colPlan.Execute(ctx)
			if err != nil {
				t.Fatalf("exec shredded desc=%v: %v", desc, err)
			}
			if len(got.Rows) != len(want.Rows) {
				t.Fatalf("desc=%v: rows=%d want %d", desc, len(got.Rows), len(want.Rows))
			}
			for ri := range want.Rows {
				for ci := range want.Rows[ri].Values {
					if !query.ValuesEqualForGroup(got.Rows[ri].Values[ci], want.Rows[ri].Values[ci], query.NullSemanticsSQL) {
						t.Fatalf("desc=%v row %d col %d: got %+v want %+v", desc, ri, ci, got.Rows[ri].Values[ci], want.Rows[ri].Values[ci])
					}
				}
			}
		}
	})
}

func TestColumnarFilteredGroupBySortedGranulePruningAndNulls(t *testing.T) {
	ctx := context.Background()
	kinds := []string{"click", "view", "buy", "cart", "share"}
	const totalRows = 25000 // > 3 granules (8192 rows/granule) so sorted kind spans multiple granules

	for _, nullable := range []bool{false, true} {
		name := "non_nullable"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			optsDB := treedb.Options{Dir: t.TempDir()}
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
			if err != nil {
				t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
			}
			defer func() {
				_ = d.Close()
				cleanup()
			}()
			mgr := collections.NewCollectionManager(d)

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "rows_" + name}); err != nil {
				t.Fatalf("CreateCollection row: %v", err)
			}
			rowCol, err := mgr.OpenCollection("rows_" + name)
			if err != nil {
				t.Fatalf("OpenCollection row: %v", err)
			}
			colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
				Columns: []collections.ColumnStoreColumn{
					{Name: "bucket", Path: "bucket", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64, Nullable: nullable},
					{Name: "kind", Path: "kind", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: nullable},
					{Name: "amount", Path: "amount", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64, Nullable: nullable},
				},
				SortKey: func() []collections.ColumnSortKey {
					if nullable {
						return nil
					}
					return []collections.ColumnSortKey{{Column: "kind", Direction: collections.ColumnSortAscending}}
				}(),
			})
			if err != nil {
				t.Fatalf("NewColumnCollectionOptions: %v", err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "col_" + name, Options: colOpts}); err != nil {
				t.Fatalf("CreateCollection col: %v", err)
			}
			colCol, err := mgr.OpenCollection("col_" + name)
			if err != nil {
				t.Fatalf("OpenCollection col: %v", err)
			}

			ids := make([][]byte, totalRows)
			docs := make([][]byte, totalRows)
			for i := 0; i < totalRows; i++ {
				ids[i] = []byte(fmt.Sprintf("%08d", i))
				k := kinds[i%len(kinds)]
				b := i % 25
				a := (i * 37) % 1000
				if nullable && i%97 == 0 {
					docs[i] = []byte(fmt.Sprintf(`{"bucket":%d,"kind":null,"amount":%d}`, b, a))
				} else if nullable && i%89 == 0 {
					docs[i] = []byte(fmt.Sprintf(`{"bucket":null,"kind":%q,"amount":%d}`, k, a))
				} else if nullable && i%83 == 0 {
					docs[i] = []byte(fmt.Sprintf(`{"bucket":%d,"kind":%q,"amount":null}`, b, k))
				} else {
					docs[i] = []byte(fmt.Sprintf(`{"bucket":%d,"kind":%q,"amount":%d}`, b, k, a))
				}
			}
			if _, err := rowCol.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch row: %v", err)
			}
			if _, err := colCol.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch col: %v", err)
			}

			plan := query.QueryPlan{
				Filter: &query.Expr{
					Kind:  query.ExprBinary,
					BinOp: query.OpEq,
					Left:  query.Field("kind"),
					Right: query.Lit(query.StringValue("click")),
				},
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "bucket", Expr: query.Field("bucket")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "cnt_amt", Op: query.AggCount, Expr: query.Field("amount")},
						{Name: "sum_amt", Op: query.AggSum, Expr: query.Field("amount")},
						{Name: "min_amt", Op: query.AggMin, Expr: query.Field("amount")},
						{Name: "max_amt", Op: query.AggMax, Expr: query.Field("amount")},
					},
				},
				OrderBy: []query.OrderBySpec{{Field: "bucket"}},
			}
			opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}

			wantCP, err := query.Compile(rowCol, nil, plan, opts)
			if err != nil {
				t.Fatalf("Compile row: %v", err)
			}
			wantRes, err := wantCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute row: %v", err)
			}

			gotCP, err := query.Compile(colCol, nil, plan, opts)
			if err != nil {
				t.Fatalf("Compile col: %v", err)
			}
			if gotCP.Explain().Route != query.RouteColumnarScan {
				t.Fatalf("route=%s want %s", gotCP.Explain().Route, query.RouteColumnarScan)
			}
			gotRes, err := gotCP.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute col: %v", err)
			}
			if gotRes.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("PrimaryDocsRead=%d want 0", gotRes.Stats.PrimaryDocsRead)
			}
			if !reflect.DeepEqual(gotRes.Rows, wantRes.Rows) {
				t.Fatalf("row parity mismatch:\ngot  len=%d first=%+v\nwant len=%d first=%+v", len(gotRes.Rows), gotRes.Rows[:min(3, len(gotRes.Rows))], len(wantRes.Rows), wantRes.Rows[:min(3, len(wantRes.Rows))])
			}

			// Verify granule-level zone pruning skips non-matching granules on sorted non-nullable parts.
			if !nullable {
				scanStats, err := colCol.ScanProjectedColumnsParallel(ctx, []string{"bucket", "kind"}, collections.ColumnarBatchScanOptions{
					Workers: 2,
					ZonePredicates: []collections.ColumnZonePredicate{
						{Column: "kind", Op: collections.ColumnZoneOpEq, IsString: true, StrVal: "click"},
					},
				}, func(_ int, _ *collections.ProjectedColumnBatch) error { return nil })
				if err != nil {
					t.Fatalf("ScanProjectedColumnsParallel: %v", err)
				}
				if scanStats.GranulesPruned == 0 {
					t.Fatalf("expected GranulesPruned > 0 on sorted kind column, got %+v", scanStats)
				}
				t.Logf("sorted kind=click scanStats: %+v", scanStats)
			}
		})
	}
}
