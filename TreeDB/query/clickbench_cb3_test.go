package query_test

import (
	"context"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestClickBenchCB3GroupByCountDistinctAndRewrites(t *testing.T) {
	ctx := context.Background()
	mgr, rowCol, sidecarCol, shreddedCol, cleanup := openClickBenchColumnarTestFixtures(t, 4096)
	defer cleanup()

	cases := []struct {
		name string
		plan query.QueryPlan
	}{
		{
			name: "int64_tag_groupby_unfiltered",
			plan: query.QueryPlan{
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "AdvEngineID", Expr: query.Field("AdvEngineID")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "sum_w", Op: query.AggSum, Expr: query.Field("ResolutionWidth")},
						{Name: "avg_w", Op: query.AggAvg, Expr: query.Field("ResolutionWidth")},
						{Name: "min_t", Op: query.AggMin, Expr: query.Field("EventTime")},
						{Name: "max_t", Op: query.AggMax, Expr: query.Field("EventTime")},
					},
				},
				OrderBy: []query.OrderBySpec{{Field: "AdvEngineID", Desc: false}},
			},
		},
		{
			name: "dict_direct_index_groupby_with_like",
			plan: query.QueryPlan{
				Filter: query.Like(query.Field("SearchPhrase"), "%google%"),
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "SearchPhrase", Expr: query.Field("SearchPhrase")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "sum_w", Op: query.AggSum, Expr: query.Field("ResolutionWidth")},
					},
				},
				OrderBy: []query.OrderBySpec{{Field: "SearchPhrase", Desc: false}},
			},
		},
		{
			name: "pair_hash_count_distinct_groupby_with_count_star",
			plan: query.QueryPlan{
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "AdvEngineID", Expr: query.Field("AdvEngineID")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "uniq_counter", Op: query.AggCountDistinct, Expr: query.Field("CounterID")},
					},
				},
				OrderBy: []query.OrderBySpec{{Field: "AdvEngineID", Desc: false}},
			},
		},
		{
			name: "pair_hash_count_distinct_filtered",
			plan: query.QueryPlan{
				Filter: query.Gte(query.Field("ResolutionWidth"), query.Lit(query.Int64Value(1280))),
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "CounterID", Expr: query.Field("CounterID")}},
					Aggs: []query.AggSpec{
						{Name: "uniq_time", Op: query.AggCountDistinct, Expr: query.Field("EventTime")},
					},
				},
				OrderBy: []query.OrderBySpec{{Field: "CounterID", Desc: false}},
				Limit:   20,
			},
		},
		{
			name: "empty_filter_match_groupby_and_count_distinct",
			plan: query.QueryPlan{
				Filter: query.Eq(query.Field("ResolutionWidth"), query.Lit(query.Int64Value(1100))),
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "AdvEngineID", Expr: query.Field("AdvEngineID")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "uniq_counter", Op: query.AggCountDistinct, Expr: query.Field("CounterID")},
					},
				},
			},
		},
		{
			name: "or_to_in_rewrite_and_having_key_pushdown",
			plan: query.QueryPlan{
				Filter: query.Or(
					query.Eq(query.Field("AdvEngineID"), query.Lit(query.Int64Value(0))),
					query.Or(
						query.Eq(query.Field("AdvEngineID"), query.Lit(query.Int64Value(1))),
						query.Eq(query.Field("AdvEngineID"), query.Lit(query.Int64Value(2))),
					),
				),
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "ae", Expr: query.Field("AdvEngineID")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
					},
				},
				Having: query.And(
					query.Neq(query.Field("ae"), query.Lit(query.Int64Value(0))),
					query.Gt(query.Field("cnt"), query.Lit(query.Int64Value(1))),
				),
				OrderBy: []query.OrderBySpec{{Field: "ae", Desc: false}},
			},
		},
	}

	opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}
	for _, tc := range cases {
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
				if got.Stats.Route != query.RouteColumnarScan {
					t.Fatalf("%s: route=%s want %s", col.Name(), got.Stats.Route, query.RouteColumnarScan)
				}
				if got.Stats.PrimaryDocsRead != 0 {
					t.Fatalf("%s: PrimaryDocsRead=%d want 0", col.Name(), got.Stats.PrimaryDocsRead)
				}
				if len(got.Rows) != len(want.Rows) {
					t.Fatalf("%s: rows=%d want %d", col.Name(), len(got.Rows), len(want.Rows))
				}
				for ri := range want.Rows {
					for ci := range want.Rows[ri].Values {
						if !query.ValuesEqualForGroup(got.Rows[ri].Values[ci], want.Rows[ri].Values[ci], query.NullSemanticsSQL) {
							t.Fatalf("%s row %d col %d: got %+v want %+v", col.Name(), ri, ci, got.Rows[ri].Values[ci], want.Rows[ri].Values[ci])
						}
					}
				}
			}
		})
	}
}
