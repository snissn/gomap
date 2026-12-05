package query_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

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
