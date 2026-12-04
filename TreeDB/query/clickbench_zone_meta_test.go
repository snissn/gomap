package query_test

import (
	"context"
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
