package query_test

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func openAggSumTestManager(t *testing.T) *collections.CollectionManager {
	t.Helper()
	opts := treedb.Options{
		Dir:                              t.TempDir(),
		Durability:                       treedb.DurabilityWALOffRelaxed,
		DisableBackgroundPrune:           true,
		BackgroundCheckpointInterval:     -1,
		BackgroundCheckpointIdleDuration: -1,
		ValueLog:                         treedb.ValueLogOptions{PointerThreshold: 256},
	}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanup()
	})
	return mgr
}

func TestQueryAggSumColumnarLoweringParity(t *testing.T) {
	ctx := context.Background()

	type engineCase struct {
		name  string
		owner collections.TypedStorageFieldOwner
		kind  string // "row", "hybrid", "column"
	}
	cases := []engineCase{
		{name: "row_scan_baseline", kind: "row"},
		{name: "hybrid_default_owner", kind: "hybrid", owner: ""},
		{name: "hybrid_qrbg_owner", kind: "hybrid", owner: collections.TypedStorageOwnerColumnPart},
		{name: "column_default_owner", kind: "column", owner: ""},
		{name: "column_qrbg_owner", kind: "column", owner: collections.TypedStorageOwnerColumnPart},
	}

	makeCollection := func(t *testing.T, mgr *collections.CollectionManager, ec engineCase, name string, nullableAmount bool) *collections.Collection {
		t.Helper()
		cols := []collections.ColumnStoreColumn{
			{Name: "kind", Path: "kind", ValueType: collections.ColumnStoreValueString, Owner: ec.owner, Dictionary: true},
			{Name: "region", Path: "region", ValueType: collections.ColumnStoreValueString, Owner: ec.owner, Dictionary: true},
			{Name: "amount", Path: "amount", ValueType: collections.ColumnStoreValueInt64, Owner: ec.owner, Nullable: nullableAmount},
		}
		var opts collections.CollectionOptions
		var err error
		switch ec.kind {
		case "row":
			opts, err = collections.CollectionOptionsForEngine(collections.EngineRow, collections.EnginePresetConfig{
				DocumentFormat: collections.DocumentFormatTemplateV1,
				RowSchema: &collections.RowSchema{
					Columns: []collections.RowColumnDef{
						{Name: "kind", Type: collections.RowColString, Nullable: false},
						{Name: "region", Type: collections.RowColString, Nullable: false},
						{Name: "amount", Type: collections.RowColInt64, Nullable: nullableAmount},
					},
				},
			})
		case "hybrid":
			opts, err = collections.NewHybridCollectionOptions(collections.EnginePresetConfig{
				DocumentFormat: collections.DocumentFormatTemplateV1,
				RowSchema: &collections.RowSchema{
					Columns: []collections.RowColumnDef{
						{Name: "kind", Type: collections.RowColString, Nullable: false},
						{Name: "region", Type: collections.RowColString, Nullable: false},
						{Name: "amount", Type: collections.RowColInt64, Nullable: nullableAmount},
					},
				},
				Columns: cols,
			})
		case "column":
			opts, err = collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
				DocumentFormat:  collections.DocumentFormatJSON,
				RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
				Columns:         cols,
			})
		}
		if err != nil {
			t.Fatalf("options(%s): %v", ec.name, err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: opts}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection(%s): %v", name, err)
		}
		return col
	}

	insertData := func(t *testing.T, col *collections.Collection, ec engineCase, ids [][]byte, kinds, regions []string, amounts []*int64) {
		t.Helper()
		if ec.kind == "column" {
			docs := make([][]byte, len(ids))
			for i := range ids {
				if amounts[i] == nil {
					docs[i] = []byte(fmt.Sprintf(`{"kind":%q,"region":%q,"amount":null}`, kinds[i], regions[i]))
				} else {
					docs[i] = []byte(fmt.Sprintf(`{"kind":%q,"region":%q,"amount":%d}`, kinds[i], regions[i], *amounts[i]))
				}
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			return
		}
		rows := make([][]collections.RowValue, len(ids))
		for i := range ids {
			amtVal := collections.RowNull()
			if amounts[i] != nil {
				amtVal = collections.RowInt64(*amounts[i])
			}
			rows[i] = []collections.RowValue{
				collections.RowString(kinds[i]),
				collections.RowString(regions[i]),
				amtVal,
			}
		}
		if _, err := col.InsertRowBatch(ids, rows); err != nil {
			t.Fatalf("InsertRowBatch: %v", err)
		}
	}

	i64 := func(v int64) *int64 { return &v }

	sumPlan := query.QueryPlan{
		CollectionName: "events",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "kind", Expr: query.Field("kind")}},
			Aggs: []query.AggSpec{{Name: "total", Op: query.AggSum, Expr: query.Field("amount")}},
		},
		OrderBy: []query.OrderBySpec{{Field: "kind"}},
	}
	topKPlan := query.QueryPlan{
		CollectionName: "events",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "kind", Expr: query.Field("kind")}},
			Aggs: []query.AggSpec{{Name: "total", Op: query.AggSum, Expr: query.Field("amount")}},
		},
		OrderBy: []query.OrderBySpec{{Field: "total", Desc: true}},
		Limit:   2,
	}
	predPlan := query.QueryPlan{
		CollectionName: "events",
		Filter:         query.Eq(query.Field("region"), query.Lit(query.StringValue("us"))),
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "kind", Expr: query.Field("kind")}},
			Aggs: []query.AggSpec{{Name: "total", Op: query.AggSum, Expr: query.Field("amount")}},
		},
		OrderBy: []query.OrderBySpec{{Field: "kind"}},
	}

	var wantEmpty, wantNormal, wantTopK, wantPred, wantPostMut, wantOverflow []query.Row
	var wantNullable []query.Row

	for _, ec := range cases {
		t.Run(ec.name, func(t *testing.T) {
			mgr := openAggSumTestManager(t)
			col := makeCollection(t, mgr, ec, "events", false)

			// 1. Empty table parity + route check.
			cp, err := query.Compile(col, mgr, sumPlan, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile sumPlan: %v", err)
			}
			if ec.kind != "row" && cp.Explain().Route != query.RouteColumnSidecar {
				t.Fatalf("expected RouteColumnSidecar, got %s", cp.Explain().Route)
			}
			resEmpty, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec empty: %v", err)
			}
			if wantEmpty == nil {
				wantEmpty = resEmpty.Rows
			} else if !reflect.DeepEqual(resEmpty.Rows, wantEmpty) {
				t.Fatalf("empty rows=%v want %v", resEmpty.Rows, wantEmpty)
			}

			// 2. Normal positive + negative + zero values.
			insertData(t, col, ec,
				[][]byte{[]byte("r1"), []byte("r2"), []byte("r3"), []byte("r4"), []byte("r5"), []byte("r6")},
				[]string{"click", "click", "view", "view", "refund", "zero"},
				[]string{"us", "eu", "us", "us", "eu", "us"},
				[]*int64{i64(100), i64(-40), i64(250), i64(50), i64(-99), i64(0)},
			)
			resNorm, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec normal: %v", err)
			}
			if wantNormal == nil {
				wantNormal = resNorm.Rows
			} else if !reflect.DeepEqual(resNorm.Rows, wantNormal) {
				t.Fatalf("normal rows=%v want %v", resNorm.Rows, wantNormal)
			}

			// 3. TopK pushdown parity.
			cpTopK, err := query.Compile(col, mgr, topKPlan, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile topKPlan: %v", err)
			}
			if ec.kind != "row" && cpTopK.Explain().Route != query.RouteColumnSidecar {
				t.Fatalf("topK expected RouteColumnSidecar, got %s", cpTopK.Explain().Route)
			}
			resTopK, err := cpTopK.Execute(ctx)
			if err != nil {
				t.Fatalf("exec topK: %v", err)
			}
			if wantTopK == nil {
				wantTopK = resTopK.Rows
			} else if !reflect.DeepEqual(resTopK.Rows, wantTopK) {
				t.Fatalf("topK rows=%v want %v", resTopK.Rows, wantTopK)
			}

			// 4. Predicate pushdown parity.
			cpPred, err := query.Compile(col, mgr, predPlan, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile predPlan: %v", err)
			}
			if ec.kind != "row" && cpPred.Explain().Route != query.RouteColumnSidecar {
				t.Fatalf("pred expected RouteColumnSidecar, got %s", cpPred.Explain().Route)
			}
			resPred, err := cpPred.Execute(ctx)
			if err != nil {
				t.Fatalf("exec pred: %v", err)
			}
			if wantPred == nil {
				wantPred = resPred.Rows
			} else if !reflect.DeepEqual(resPred.Rows, wantPred) {
				t.Fatalf("pred rows=%v want %v", resPred.Rows, wantPred)
			}

			// 5. Post-mutation (Update/PatchRow + Delete) parity.
			if ec.kind == "column" {
				if _, _, err := col.Update([]byte("r1"), func(_ []byte) ([]byte, bool, error) {
					return []byte(`{"kind":"click","region":"us","amount":500}`), true, nil
				}); err != nil {
					t.Fatalf("Update r1: %v", err)
				}
			} else {
				if _, _, err := col.PatchRow([]byte("r1"), []collections.RowFieldPatch{{Column: "amount", Value: collections.RowInt64(500)}}); err != nil {
					t.Fatalf("PatchRow r1: %v", err)
				}
			}
			if err := col.Delete([]byte("r4")); err != nil {
				t.Fatalf("Delete r4: %v", err)
			}
			resPostMut, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec post-mut: %v", err)
			}
			if wantPostMut == nil {
				wantPostMut = resPostMut.Rows
			} else if !reflect.DeepEqual(resPostMut.Rows, wantPostMut) {
				t.Fatalf("post-mut rows=%v want %v", resPostMut.Rows, wantPostMut)
			}

			// 6. int64 overflow boundary: columnar returns ErrColumnInt64SumOverflow and
			// execColumnSidecar falls back to RouteParallelProjectedScan with exact parity!
			insertData(t, col, ec,
				[][]byte{[]byte("ov1"), []byte("ov2")},
				[]string{"huge", "huge"},
				[]string{"us", "us"},
				[]*int64{i64(math.MaxInt64), i64(10)},
			)
			resOv, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec overflow: %v", err)
			}
			if ec.kind != "row" && resOv.Stats.Route != query.RouteParallelProjectedScan {
				t.Fatalf("overflow expected fallback to RouteParallelProjectedScan, got %s", resOv.Stats.Route)
			}
			if wantOverflow == nil {
				wantOverflow = resOv.Rows
			} else if !reflect.DeepEqual(resOv.Rows, wantOverflow) {
				t.Fatalf("overflow rows=%v want %v", resOv.Rows, wantOverflow)
			}

			// 7. Nullable amount column: must decline RouteColumnSidecar and match scan parity on NULLs.
			nullCol := makeCollection(t, mgr, ec, "events_null", true)
			insertData(t, nullCol, ec,
				[][]byte{[]byte("n1"), []byte("n2"), []byte("n3")},
				[]string{"a", "a", "b"},
				[]string{"us", "us", "us"},
				[]*int64{i64(10), nil, nil},
			)
			nullPlan := sumPlan
			nullPlan.CollectionName = "events_null"
			cpNull, err := query.Compile(nullCol, mgr, nullPlan, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile nullPlan: %v", err)
			}
			if cpNull.Explain().Route == query.RouteColumnSidecar {
				t.Fatalf("nullable amount must not use RouteColumnSidecar")
			}
			resNull, err := cpNull.Execute(ctx)
			if err != nil {
				t.Fatalf("exec nullPlan: %v", err)
			}
			if wantNullable == nil {
				wantNullable = resNull.Rows
			} else if !reflect.DeepEqual(resNull.Rows, wantNullable) {
				t.Fatalf("nullable rows=%v want %v", resNull.Rows, wantNullable)
			}
		})
	}
}
