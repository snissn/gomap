package query_test

import (
	"context"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestClickBenchCB2DictLUTLikeAndFastFilter(t *testing.T) {
	ctx := context.Background()
	mgr, rowCol, sidecarCol, shreddedCol, cleanup := openClickBenchColumnarTestFixtures(t, 2000)
	defer cleanup()

	cases := []struct {
		name string
		plan query.QueryPlan
	}{
		{
			name: "dict_like_contains_count",
			plan: query.QueryPlan{
				Filter: query.Like(query.Field("SearchPhrase"), "%google%"),
				GroupBy: &query.GroupBySpec{
					Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
				},
			},
		},
		{
			name: "dict_not_like_and_int_in_groupby",
			plan: query.QueryPlan{
				Filter: query.And(
					&query.Expr{Kind: query.ExprLike, Child: query.Field("SearchPhrase"), Pattern: "%google%", Negated: true},
					query.In(query.Field("CounterID"), query.Int64Value(62), query.Int64Value(100), query.Int64Value(200)),
				),
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "CounterID", Expr: query.Field("CounterID")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "sum_res", Op: query.AggSum, Expr: query.Field("ResolutionWidth")},
					},
				},
				OrderBy: []query.OrderBySpec{{Field: "CounterID", Desc: false}},
			},
		},
		{
			name: "dict_in_and_range_rows_topk",
			plan: query.QueryPlan{
				Filter: query.And(
					query.In(query.Field("SearchPhrase"), query.StringValue("google cloud"), query.StringValue("treedb fast")),
					query.Gte(query.Field("ResolutionWidth"), query.Lit(query.Int64Value(1280))),
				),
				PostProject: []query.NamedExpr{
					{Name: "EventTime", Expr: query.Field("EventTime")},
					{Name: "SearchPhrase", Expr: query.Field("SearchPhrase")},
				},
				OrderBy: []query.OrderBySpec{{Field: "EventTime", Desc: true}},
				Limit:   10,
			},
		},
		{
			name: "dict_eq_and_int_neq_groupby",
			plan: query.QueryPlan{
				Filter: query.And(
					query.Eq(query.Field("SearchPhrase"), query.Lit(query.StringValue("google cloud"))),
					query.Neq(query.Field("AdvEngineID"), query.Lit(query.Int64Value(0))),
				),
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "AdvEngineID", Expr: query.Field("AdvEngineID")}},
					Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
				},
				OrderBy: []query.OrderBySpec{{Field: "AdvEngineID", Desc: false}},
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
