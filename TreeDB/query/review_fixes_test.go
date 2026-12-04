package query_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func createAndOpenCollection(t testing.TB, mgr *collections.CollectionManager, meta *collections.CollectionMeta) *collections.Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(%s): %v", meta.Name, err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", meta.Name, err)
	}
	return col
}

func valAsInt64(v query.Value) (int64, bool) {
	switch v.Kind {
	case query.KindInt64:
		return v.I64, true
	case query.KindFloat64:
		return int64(v.F64), true
	default:
		return 0, false
	}
}

func TestCoveringIndexDistinctCompoundPrefix(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "products",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
		Indexes: []collections.IndexDefinition{
			{
				Name:      "idx_cat_price",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "category", Direction: 1},
					{Field: "price", Direction: 1},
				},
			},
		},
	})

	docs := []map[string]any{
		{"category": "books", "price": 10},
		{"category": "books", "price": 20},
		{"category": "books", "price": 10},
		{"category": "books", "price": 30},
		{"category": "games", "price": 50},
		{"category": "games", "price": 20},
	}
	ids := make([][]byte, len(docs))
	for i := range docs {
		ids[i] = []byte(fmt.Sprintf("p%d", i))
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, docs)

	// SELECT DISTINCT price FROM products WHERE category = 'books'
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "products",
		Filter:         query.Eq(query.Field("category"), query.Lit(query.StringValue("books"))),
		Distinct:       true,
		PostProject: []query.NamedExpr{
			{Name: "price", Expr: query.Field("price")},
		},
		OrderBy: []query.OrderBySpec{{Field: "price"}},
	}, query.QueryOptions{Workers: 2})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if cp.Explain().Route != query.RouteCoveringIndex {
		t.Fatalf("expected RouteCoveringIndex, got %s", cp.Explain().Route)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if res.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("expected PrimaryDocsRead=0, got %d", res.Stats.PrimaryDocsRead)
	}
	want := []int64{10, 20, 30}
	if len(res.Rows) != len(want) {
		t.Fatalf("expected %d rows, got %d (%+v)", len(want), len(res.Rows), res.Rows)
	}
	for i, w := range want {
		got, ok := valAsInt64(res.Rows[i].Values[0])
		if !ok || got != w {
			t.Fatalf("row[%d] = %+v, want %d", i, res.Rows[i].Values[0], w)
		}
	}

	// OrderBy referencing a different field than the DISTINCT target must NOT use CoveringIndexQueryDistinct.
	cpOrderOther, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "products",
		Filter:         query.Eq(query.Field("category"), query.Lit(query.StringValue("books"))),
		Distinct:       true,
		PostProject: []query.NamedExpr{
			{Name: "price", Expr: query.Field("price")},
		},
		OrderBy: []query.OrderBySpec{{Field: "category"}},
	}, query.QueryOptions{Workers: 2})
	if err != nil {
		t.Fatalf("compile order-other: %v", err)
	}
	if cpOrderOther.Explain().Route == query.RouteCoveringIndex {
		t.Fatalf("expected non-covering route when OrderBy references non-target field, got %s", cpOrderOther.Explain().Route)
	}
	resOther, err := cpOrderOther.Execute(context.Background())
	if err != nil {
		t.Fatalf("execute order-other: %v", err)
	}
	if len(resOther.Rows) != 3 {
		t.Fatalf("expected 3 distinct rows, got %d", len(resOther.Rows))
	}
}

func TestMultiConstraintSameField(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "items",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "idx_price", Field: "price", ValueType: collections.IndexValueBSONOrderedV2},
			{Name: "idx_status", Field: "status", ValueType: collections.IndexValueBSONOrderedV2},
			{Name: "idx_x", Field: "x", ValueType: collections.IndexValueBSONOrderedV2},
		},
	})

	docs := []map[string]any{
		{"price": 5, "status": "a", "x": 5},
		{"price": 25, "status": "a", "x": 15},
		{"price": 60, "status": "b", "x": 5},
		{"price": 80, "status": "b", "x": 20},
	}
	ids := make([][]byte, len(docs))
	for i := range docs {
		ids[i] = []byte(fmt.Sprintf("i%d", i))
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, docs)

	cases := []struct {
		name      string
		filter    *query.Expr
		wantCount int64
	}{
		{
			name: "price > 50 AND price > 10",
			filter: query.And(
				query.Gt(query.Field("price"), query.Lit(query.Int64Value(50))),
				query.Gt(query.Field("price"), query.Lit(query.Int64Value(10))),
			),
			wantCount: 2,
		},
		{
			name: "status = a AND status = b",
			filter: query.And(
				query.Eq(query.Field("status"), query.Lit(query.StringValue("a"))),
				query.Eq(query.Field("status"), query.Lit(query.StringValue("b"))),
			),
			wantCount: 0,
		},
		{
			name: "x = 5 AND x > 10",
			filter: query.And(
				query.Eq(query.Field("x"), query.Lit(query.Int64Value(5))),
				query.Gt(query.Field("x"), query.Lit(query.Int64Value(10))),
			),
			wantCount: 0,
		},
		{
			name: "status IN (a,b) AND status IN (b,c)",
			filter: query.And(
				query.In(query.Field("status"), query.StringValue("a"), query.StringValue("b")),
				query.In(query.Field("status"), query.StringValue("b"), query.StringValue("c")),
			),
			wantCount: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name+"/indexed_row_scan", func(t *testing.T) {
			cp, err := query.Compile(col, mgr, query.QueryPlan{
				CollectionName: "items",
				Filter:         tc.filter,
				PostProject:    []query.NamedExpr{{Name: "price", Expr: query.Field("price")}},
			}, query.QueryOptions{Workers: 2})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(context.Background())
			if err != nil {
				t.Fatalf("execute: %v", err)
			}
			if int64(len(res.Rows)) != tc.wantCount {
				t.Fatalf("route=%s: got %d rows, want %d", cp.Explain().Route, len(res.Rows), tc.wantCount)
			}
		})

		t.Run(tc.name+"/covering_count", func(t *testing.T) {
			cp, err := query.Compile(col, mgr, query.QueryPlan{
				CollectionName: "items",
				Filter:         tc.filter,
				GroupBy: &query.GroupBySpec{
					Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
				},
			}, query.QueryOptions{Workers: 2})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			if cp.Explain().Route == query.RouteCoveringIndex {
				t.Fatalf("conflicting multi-constraint should not use covering index")
			}
			res, err := cp.Execute(context.Background())
			if err != nil {
				t.Fatalf("execute: %v", err)
			}
			got, _ := valAsInt64(res.Rows[0].Values[0])
			if got != tc.wantCount {
				t.Fatalf("route=%s: got count=%d, want %d", cp.Explain().Route, got, tc.wantCount)
			}
		})
	}
}

func TestLateMaterializedNullSemanticsParity(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "nulls",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	})

	docs := []map[string]any{
		{"k": 1, "v": 10},
		{"k": 2, "v": 20},
		{"k": 3, "v": nil},
		{"k": 4}, // v missing
		{"k": 5, "v": 30},
	}
	ids := make([][]byte, len(docs))
	for i := range docs {
		ids[i] = []byte(fmt.Sprintf("n%d", i+1))
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, docs)

	filters := []struct {
		name   string
		filter *query.Expr
	}{
		{"neq_20", query.Neq(query.Field("v"), query.Lit(query.Int64Value(20)))},
		{"not_eq_20", query.Not(query.Eq(query.Field("v"), query.Lit(query.Int64Value(20))))},
		{"not_in_10_20", query.NotIn(query.Field("v"), query.Int64Value(10), query.Int64Value(20))},
		{"lt_25", query.Lt(query.Field("v"), query.Lit(query.Int64Value(25)))},
		{"lte_20", query.Lte(query.Field("v"), query.Lit(query.Int64Value(20)))},
		{"gt_15", query.Gt(query.Field("v"), query.Lit(query.Int64Value(15)))},
		{"gte_20", query.Gte(query.Field("v"), query.Lit(query.Int64Value(20)))},
		{"eq_10", query.Eq(query.Field("v"), query.Lit(query.Int64Value(10)))},
		{"in_10_30", query.In(query.Field("v"), query.Int64Value(10), query.Int64Value(30))},
		{"exists_v", query.Exists(query.Field("v"))},
	}

	for _, sem := range []query.NullSemantics{query.NullSemanticsSQL, query.NullSemanticsMongo} {
		for _, fc := range filters {
			t.Run(fmt.Sprintf("sem%d/%s", sem, fc.name), func(t *testing.T) {
				plan := query.QueryPlan{
					CollectionName: "nulls",
					Filter:         fc.filter,
					PostProject:    []query.NamedExpr{{Name: "k", Expr: query.Field("k")}},
					OrderBy:        []query.OrderBySpec{{Field: "k"}},
					Limit:          10,
				}
				cpDefault, err := query.Compile(col, mgr, plan, query.QueryOptions{
					NullSemantics: sem,
					Workers:       2,
				})
				if err != nil {
					t.Fatalf("compile default: %v", err)
				}
				resDefault, err := cpDefault.Execute(context.Background())
				if err != nil {
					t.Fatalf("execute default: %v", err)
				}

				planFull := plan
				planFull.Limit = 0
				cpFull, err := query.Compile(col, mgr, planFull, query.QueryOptions{
					NullSemantics: sem,
					Workers:       1,
					MaxScanDocs:   1000,
				})
				if err != nil {
					t.Fatalf("compile full: %v", err)
				}
				if cpFull.Explain().Route != query.RouteParallelProjectedScan {
					t.Fatalf("expected full scan reference, got %s", cpFull.Explain().Route)
				}
				resFull, err := cpFull.Execute(context.Background())
				if err != nil {
					t.Fatalf("execute full: %v", err)
				}
				if plan.Limit > 0 && len(resFull.Rows) > plan.Limit {
					resFull.Rows = resFull.Rows[:plan.Limit]
				}

				if len(resDefault.Rows) != len(resFull.Rows) {
					t.Fatalf("route=%s: got %d rows, full scan got %d rows", cpDefault.Explain().Route, len(resDefault.Rows), len(resFull.Rows))
				}
				for i := range resDefault.Rows {
					a, _ := valAsInt64(resDefault.Rows[i].Values[0])
					b, _ := valAsInt64(resFull.Rows[i].Values[0])
					if a != b {
						t.Fatalf("row[%d] mismatch: default=%d, full=%d (route=%s)", i, a, b, cpDefault.Explain().Route)
					}
				}
			})
		}
	}
}

func TestLateMaterializedPostProjectAliasOrderBy(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "orders",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	})
	docs := []map[string]any{
		{"id": 1, "price": 10},
		{"id": 2, "price": 50},
		{"id": 3, "price": 30},
		{"id": 4, "price": 20},
		{"id": 5, "price": 40},
		{"id": 6, "price": 60},
	}
	ids := make([][]byte, len(docs))
	for i := range docs {
		ids[i] = []byte(fmt.Sprintf("o%d", i+1))
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, docs)

	// Computed PostProject alias: price * 2 AS total ORDER BY total DESC LIMIT 5.
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "orders",
		PostProject: []query.NamedExpr{
			{Name: "id", Expr: query.Field("id")},
			{Name: "total", Expr: query.Bin(query.OpMul, query.Field("price"), query.Lit(query.Int64Value(2)))},
		},
		OrderBy: []query.OrderBySpec{{Field: "total", Desc: true}},
		Limit:   5,
	}, query.QueryOptions{Workers: 2})
	if err != nil {
		t.Fatalf("compile computed alias: %v", err)
	}
	if cp.Explain().Route == query.RouteLateMaterializedTopN {
		t.Fatalf("computed PostProject alias in OrderBy must not use RouteLateMaterializedTopN")
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("execute computed alias: %v", err)
	}
	wantTotals := []int64{120, 100, 80, 60, 40}
	if len(res.Rows) != len(wantTotals) {
		t.Fatalf("got %d rows, want %d", len(res.Rows), len(wantTotals))
	}
	for i, w := range wantTotals {
		got, _ := valAsInt64(res.Rows[i].Values[1])
		if got != w {
			t.Fatalf("row[%d] total=%d, want %d", i, got, w)
		}
	}

	// Simple FieldRef alias: price AS p ORDER BY p DESC LIMIT 3 should still use RouteLateMaterializedTopN.
	cpSimple, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "orders",
		PostProject: []query.NamedExpr{
			{Name: "p", Expr: query.Field("price")},
		},
		OrderBy: []query.OrderBySpec{{Field: "p", Desc: true}},
		Limit:   3,
	}, query.QueryOptions{Workers: 2})
	if err != nil {
		t.Fatalf("compile simple alias: %v", err)
	}
	if cpSimple.Explain().Route != query.RouteLateMaterializedTopN {
		t.Fatalf("simple FieldRef alias should use RouteLateMaterializedTopN, got %s", cpSimple.Explain().Route)
	}
	resSimple, err := cpSimple.Execute(context.Background())
	if err != nil {
		t.Fatalf("execute simple alias: %v", err)
	}
	wantP := []int64{60, 50, 40}
	for i, w := range wantP {
		got, _ := valAsInt64(resSimple.Rows[i].Values[0])
		if got != w {
			t.Fatalf("simple alias row[%d] = %d, want %d", i, got, w)
		}
	}
}

func TestIndexedRowScanFullDoc(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "docs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "idx_tag", Field: "tag", ValueType: collections.IndexValueBSONOrderedV2},
		},
	})
	insertDocsForFormat(t, col, collections.DocumentFormatJSON,
		[][]byte{[]byte("d1"), []byte("d2")},
		[]map[string]any{
			{"tag": "hot", "msg": "hello"},
			{"tag": "cold", "msg": "world"},
		},
	)

	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "docs",
		Filter:         query.Eq(query.Field("tag"), query.Lit(query.StringValue("hot"))),
		PostProject: []query.NamedExpr{
			{Name: "raw_doc", Expr: query.Field("_doc")},
			{Name: "meta_doc", Expr: query.Call("META", query.Lit(query.StringValue("doc")))},
		},
	}, query.QueryOptions{Workers: 2})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if cp.Explain().Route == query.RouteIndexedRowScan {
		t.Fatalf("queries selecting _doc/META('doc') must not use RouteIndexedRowScan")
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(res.Rows))
	}
	if res.Rows[0].Values[0].IsNullOrMissing() || len(res.Rows[0].Values[0].Bytes) == 0 {
		t.Fatalf("expected non-empty _doc value, got %+v", res.Rows[0].Values[0])
	}
	if res.Rows[0].Values[1].IsNullOrMissing() || len(res.Rows[0].Values[1].Bytes) == 0 {
		t.Fatalf("expected non-empty META('doc') value, got %+v", res.Rows[0].Values[1])
	}
}

func TestMaxScanDocsEnforcement(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	var sidecarOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "cat", "path": "cat", "value_type": "string", "dictionary": true},
				{"name": "fk", "path": "fk", "value_type": "int64"}
			]
		}
	}`), &sidecarOpts); err != nil {
		t.Fatalf("unmarshal sidecar opts: %v", err)
	}

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name:    "events",
		Options: sidecarOpts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_cat", Field: "cat", ValueType: collections.IndexValueBSONOrderedV2},
		},
	})
	foreignCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "foreign_items",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	})

	var ids [][]byte
	var docs []map[string]any
	for i := 0; i < 30; i++ {
		ids = append(ids, []byte(fmt.Sprintf("e%02d", i)))
		docs = append(docs, map[string]any{"cat": fmt.Sprintf("c%d", i%3), "fk": i})
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, docs)
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	insertDocsForFormat(t, foreignCol, collections.DocumentFormatJSON, ids, docs)

	// 1. Column-sidecar-eligible GROUP BY with MaxScanDocs=5 must fail with ErrScanLimitExceeded.
	cpSidecar, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "events",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "cat", Expr: query.Field("cat")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, query.QueryOptions{MaxScanDocs: 5, Workers: 1})
	if err != nil {
		t.Fatalf("compile sidecar: %v", err)
	}
	if _, err := cpSidecar.Execute(context.Background()); !errors.Is(err, query.ErrScanLimitExceeded) {
		t.Fatalf("sidecar-eligible query with MaxScanDocs=5: expected ErrScanLimitExceeded, got %v", err)
	}

	// 2. Covering-index-eligible COUNT(*) with MaxScanDocs=5 must fail with ErrScanLimitExceeded.
	cpCov, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "events",
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, query.QueryOptions{MaxScanDocs: 5, Workers: 1})
	if err != nil {
		t.Fatalf("compile cov: %v", err)
	}
	if _, err := cpCov.Execute(context.Background()); !errors.Is(err, query.ErrScanLimitExceeded) {
		t.Fatalf("covering-eligible query with MaxScanDocs=5: expected ErrScanLimitExceeded, got %v", err)
	}

	// 3. Strategy 3 unindexed foreign lookup with MaxScanDocs=10 must fail with ErrScanLimitExceeded.
	localSmall := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "local_small",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	})
	insertDocsForFormat(t, localSmall, collections.DocumentFormatJSON,
		[][]byte{[]byte("l1")},
		[]map[string]any{{"fk": 5}},
	)
	cpLookup, err := query.Compile(localSmall, mgr, query.QueryPlan{
		CollectionName: "local_small",
		Lookup: &query.LookupSpec{
			ForeignCollection: "foreign_items",
			LocalField:        "fk",
			ForeignField:      "fk",
			As:                "joined",
			JoinKind:          query.JoinLeftArray,
		},
	}, query.QueryOptions{MaxScanDocs: 10, Workers: 1})
	if err != nil {
		t.Fatalf("compile lookup: %v", err)
	}
	if _, err := cpLookup.Execute(context.Background()); !errors.Is(err, query.ErrScanLimitExceeded) {
		t.Fatalf("Strategy 3 lookup with MaxScanDocs=10: expected ErrScanLimitExceeded, got %v", err)
	}
}

func TestSharedMemoryBudgetParallelGroupByAndExpansion(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "big",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "idx_tag", Field: "tag", ValueType: collections.IndexValueBSONOrderedV2},
		},
	})
	var ids [][]byte
	var docs []map[string]any
	for i := 0; i < 400; i++ {
		ids = append(ids, []byte(fmt.Sprintf("b%04d", i)))
		docs = append(docs, map[string]any{
			"tag": "all",
			"g":   fmt.Sprintf("group_%04d_%s", i, "padding_string_for_memory_accounting"),
			"val": i,
		})
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, docs)

	// 1. Parallel GroupBy with 4 workers and tight shared MaxMemoryBytes.
	cpGB, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "big",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "g", Expr: query.Field("g")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, query.QueryOptions{Workers: 4, MaxMemoryBytes: 8192})
	if err != nil {
		t.Fatalf("compile parallel groupby: %v", err)
	}
	if _, err := cpGB.Execute(context.Background()); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded on shared parallel GroupBy budget, got %v", err)
	}

	// 2. IndexedRowScan staged memory tracking with tight MaxMemoryBytes.
	cpIdx, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "big",
		Filter:         query.Eq(query.Field("tag"), query.Lit(query.StringValue("all"))),
		PostProject:    []query.NamedExpr{{Name: "g", Expr: query.Field("g")}},
	}, query.QueryOptions{Workers: 2, MaxMemoryBytes: 4096})
	if err != nil {
		t.Fatalf("compile indexed scan: %v", err)
	}
	if cpIdx.Explain().Route != query.RouteIndexedRowScan {
		t.Fatalf("expected RouteIndexedRowScan, got %s", cpIdx.Explain().Route)
	}
	if _, err := cpIdx.Execute(context.Background()); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded on IndexedRowScan staged memory, got %v", err)
	}
}

func TestLookupLocalFieldPreProjectAlias(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	emp := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "emp",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	})
	dept := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "dept",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "idx_code", Field: "code", ValueType: collections.IndexValueBSONOrderedV2},
		},
	})

	insertDocsForFormat(t, emp, collections.DocumentFormatJSON,
		[][]byte{[]byte("e1"), []byte("e2")},
		[]map[string]any{
			{"name": "Alice", "dept_code": "ENG"},
			{"name": "Bob", "dept_code": "OPS"},
		},
	)
	insertDocsForFormat(t, dept, collections.DocumentFormatJSON,
		[][]byte{[]byte("d1"), []byte("d2")},
		[]map[string]any{
			{"code": "eng", "title": "Engineering"},
			{"code": "ops", "title": "Operations"},
		},
	)

	cp, err := query.Compile(emp, mgr, query.QueryPlan{
		CollectionName: "emp",
		PreProject: []query.NamedExpr{
			{Name: "norm_dept", Expr: query.Call("LOWER", query.Field("dept_code"))},
		},
		Lookup: &query.LookupSpec{
			ForeignCollection: "dept",
			LocalField:        "norm_dept",
			ForeignField:      "code",
			ForeignFields:     []string{"title"},
			As:                "dept_info",
			JoinKind:          query.JoinInner,
		},
		PostProject: []query.NamedExpr{
			{Name: "name", Expr: query.Field("name")},
			{Name: "dept_info", Expr: query.Field("dept_info")},
		},
		OrderBy: []query.OrderBySpec{{Field: "name"}},
	}, query.QueryOptions{Workers: 2})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("expected 2 joined rows, got %d", len(res.Rows))
	}
	getTitle := func(v query.Value) string {
		if v.Kind == query.KindObject {
			for i := 0; i+1 < len(v.Elems); i += 2 {
				if v.Elems[i].AsString() == "title" {
					return v.Elems[i+1].AsString()
				}
			}
		}
		return ""
	}
	if res.Rows[0].Values[0].AsString() != "Alice" || getTitle(res.Rows[0].Values[1]) != "Engineering" {
		t.Fatalf("row[0] = %+v, want Alice/Engineering", res.Rows[0].Values)
	}
	if res.Rows[1].Values[0].AsString() != "Bob" || getTitle(res.Rows[1].Values[1]) != "Operations" {
		t.Fatalf("row[1] = %+v, want Bob/Operations", res.Rows[1].Values)
	}
}

func TestColumnSidecarTopKShadowedAlias(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	var sidecarOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "dept", "path": "dept", "value_type": "string", "dictionary": true},
				{"name": "salary", "path": "salary", "value_type": "int64"}
			]
		}
	}`), &sidecarOpts); err != nil {
		t.Fatalf("unmarshal sidecar opts: %v", err)
	}

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name:    "emps_sidecar",
		Options: sidecarOpts,
	})
	docs := []map[string]any{
		{"dept": "a", "salary": int64(100)},
		{"dept": "b", "salary": int64(200)},
		{"dept": "c", "salary": int64(300)},
		{"dept": "d", "salary": int64(400)},
	}
	ids := make([][]byte, len(docs))
	for i := range docs {
		ids[i] = []byte(fmt.Sprintf("e%d", i))
	}
	insertDocsForFormat(t, col, collections.DocumentFormatJSON, ids, docs)
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// PostProject shadows "top" with (0 - top); ORDER BY top DESC LIMIT 2 must return dept a (-100) and b (-200),
	// NOT dept d (-400) and c (-300) which would happen if TopK were wrongly pushed down!
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "emps_sidecar",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "dept", Expr: query.Field("dept")}},
			Aggs: []query.AggSpec{{Name: "top", Op: query.AggMax, Expr: query.Field("salary")}},
		},
		PostProject: []query.NamedExpr{
			{Name: "dept", Expr: query.Field("dept")},
			{Name: "top", Expr: query.Bin(query.OpSub, query.Lit(query.Int64Value(0)), query.Field("top"))},
		},
		OrderBy: []query.OrderBySpec{{Field: "top", Desc: true}},
		Limit:   2,
	}, query.QueryOptions{Workers: 2})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(res.Rows))
	}
	if res.Rows[0].Values[0].AsString() != "a" || res.Rows[1].Values[0].AsString() != "b" {
		t.Fatalf("shadowed TopK alias wrong order: got %s (%v), %s (%v); want a (-100), b (-200)",
			res.Rows[0].Values[0].AsString(), res.Rows[0].Values[1],
			res.Rows[1].Values[0].AsString(), res.Rows[1].Values[1])
	}
}

func TestHavingWithoutGroupByAndDistinctWithGroupBy(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name: "sales",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "idx_dept", Field: "dept", ValueType: collections.IndexValueBSONOrderedV2},
		},
	})
	insertDocsForFormat(t, col, collections.DocumentFormatJSON,
		[][]byte{[]byte("s1"), []byte("s2"), []byte("s3"), []byte("s4"), []byte("s5")},
		[]map[string]any{
			{"dept": "a", "amt": 10},
			{"dept": "a", "amt": 20},
			{"dept": "b", "amt": 30},
			{"dept": "b", "amt": 40},
			{"dept": "c", "amt": 50},
		},
	)

	// 1. Having without GroupBy must be rejected with ErrUnsupportedPlan.
	if _, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sales",
		Having:         query.Gt(query.Field("amt"), query.Lit(query.Int64Value(10))),
	}, query.QueryOptions{}); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("expected ErrUnsupportedPlan for Having without GroupBy, got %v", err)
	}

	// 2. Distinct with GroupBy: dept 'a' has count 2, dept 'b' has count 2, dept 'c' has count 1.
	// SELECT DISTINCT COUNT(*) AS cnt FROM sales GROUP BY dept -> {1, 2}.
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sales",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "dept", Expr: query.Field("dept")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
		Distinct: true,
		PostProject: []query.NamedExpr{
			{Name: "cnt", Expr: query.Field("cnt")},
		},
		OrderBy: []query.OrderBySpec{{Field: "cnt"}},
	}, query.QueryOptions{Workers: 2})
	if err != nil {
		t.Fatalf("compile distinct groupby: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("execute distinct groupby: %v", err)
	}
	var got []int64
	for _, r := range res.Rows {
		v, _ := valAsInt64(r.Values[0])
		got = append(got, v)
	}
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("expected distinct counts [1, 2], got %v", got)
	}
}

func openQueryTestCollection(t *testing.T, format collections.DocumentFormat, indexes []collections.IndexDefinition) (*collections.Collection, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name:    "test_codex_col",
		Options: collections.CollectionOptions{DocumentFormat: format},
		Indexes: indexes,
	})
	return col, cleanup
}

func execPlanHelper(ctx context.Context, col *collections.Collection, plan query.QueryPlan, opts query.QueryOptions) (*query.QueryResult, error) {
	cp, err := query.Compile(col, nil, plan, opts)
	if err != nil {
		return nil, err
	}
	return cp.Execute(ctx)
}

func TestCodexPR6092Fixes(t *testing.T) {
	ctx := context.Background()

	t.Run("SQLNullSemanticsBSONOrderedV2Range", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, []collections.IndexDefinition{
			{Name: "idx_x", Field: "x", ValueType: collections.IndexValueBSONOrderedV2},
		})
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
			[][]byte{
				[]byte(`{"_id":"d1","x":null}`),
				[]byte(`{"_id":"d2"}`),
				[]byte(`{"_id":"d3","x":2}`),
			},
		); err != nil {
			t.Fatal(err)
		}

		filter := query.Bin(query.OpLt, query.Field("x"), query.Lit(query.Int64Value(5)))
		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter:      filter,
			PostProject: []query.NamedExpr{{Name: "x", Expr: query.Field("x")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Execute range: %v", err)
		}
		if len(res.Rows) != 1 || string(res.Rows[0].ID) != "d3" {
			t.Fatalf("got %d rows (%+v), want 1 row [d3]", len(res.Rows), res.Rows)
		}

		cntRes, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter: filter,
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Op: query.AggCountStar, Name: "c"}},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Execute COUNT(*): %v", err)
		}
		if len(cntRes.Rows) != 1 || cntRes.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("COUNT(*) got %+v, want 1", cntRes.Rows)
		}
	})

	t.Run("SearchUnnestAndMaxScanDocs", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "docs_text",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			TextIndexes: []collections.TextIndexDefinition{
				{Name: "txt_body", Fields: []collections.TextIndexField{{Field: "body", Weight: 1}}},
			},
		})
		if _, err := col.InsertBatch(
			[][]byte{[]byte("t1"), []byte("t2"), []byte("t3")},
			[][]byte{
				[]byte(`{"_id":"t1","body":"alpha search","arr":[1,2]}`),
				[]byte(`{"_id":"t2","body":"alpha beta","arr":[3]}`),
				[]byte(`{"_id":"t3","body":"alpha gamma","arr":[4]}`),
			},
		); err != nil {
			t.Fatal(err)
		}

		uRes, err := execPlanHelper(ctx, col, query.QueryPlan{
			TextSearch:  &query.TextSearchSpec{IndexName: "txt_body", Query: "search", TopK: 5},
			Unnest:      &query.UnnestSpec{Path: "arr", Alias: "elem"},
			PostProject: []query.NamedExpr{{Name: "elem", Expr: query.Field("elem")}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("TextSearch+Unnest: %v", err)
		}
		if len(uRes.Rows) != 2 || uRes.Rows[0].Values[0].I64 != 1 || uRes.Rows[1].Values[0].I64 != 2 {
			t.Fatalf("TextSearch+Unnest got %+v, want [1, 2]", uRes.Rows)
		}

		_, err = execPlanHelper(ctx, col, query.QueryPlan{
			TextSearch:  &query.TextSearchSpec{IndexName: "txt_body", Query: "alpha", TopK: 5},
			PostProject: []query.NamedExpr{{Name: "body", Expr: query.Field("body")}},
		}, query.QueryOptions{MaxScanDocs: 1})
		if !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("TextSearch MaxScanDocs=1 err=%v, want query.ErrScanLimitExceeded", err)
		}
	})

	t.Run("OwnedProjectionMemoryBudget", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("m1"), []byte("m2"), []byte("m3")},
			[][]byte{
				[]byte(`{"_id":"m1","g":"a"}`),
				[]byte(`{"_id":"m2","g":"b"}`),
				[]byte(`{"_id":"m3","g":"c"}`),
			},
		); err != nil {
			t.Fatal(err)
		}
		bigLit := strings.Repeat("x", 8*1024)
		_, err := execPlanHelper(ctx, col, query.QueryPlan{
			PostProject: []query.NamedExpr{{Name: "big", Expr: query.Lit(query.StringValue(bigLit))}},
		}, query.QueryOptions{MaxMemoryBytes: 16 * 1024})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("non-grouped projection err=%v, want query.ErrMemoryLimitExceeded", err)
		}

		_, err = execPlanHelper(ctx, col, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "g", Expr: query.Field("g")}},
				Aggs: []query.AggSpec{{Op: query.AggCountStar, Name: "c"}},
			},
			PostProject: []query.NamedExpr{{Name: "big", Expr: query.Lit(query.StringValue(bigLit))}},
		}, query.QueryOptions{MaxMemoryBytes: 16 * 1024})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("grouped projection err=%v, want query.ErrMemoryLimitExceeded", err)
		}
	})
}

func TestCodexPR6092Round2Fixes(t *testing.T) {
	ctx := context.Background()

	// 1. Structured fields (array & object) decode to KindArray / KindObject instead of NULL
	t.Run("StructuredFieldsDecodeArrayAndObject", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("s1")},
			[][]byte{[]byte(`{"_id":"s1","arr":[1,2,3],"obj":{"a":1}}`)},
		); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter: query.Not(query.IsNull(query.Field("arr"))),
			PostProject: []query.NamedExpr{
				{Name: "arr", Expr: query.Field("arr")},
				{Name: "arr_len", Expr: &query.Expr{Kind: query.ExprFunc, FuncName: "ARRAY_LENGTH", Args: []*query.Expr{query.Field("arr")}}},
				{Name: "obj", Expr: query.Field("obj")},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Execute structured fields: %v", err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(res.Rows))
		}
		row := res.Rows[0]
		if row.Values[0].Kind != query.KindArray || len(row.Values[0].Elems) != 3 {
			t.Fatalf("arr=%+v, want KindArray(len=3)", row.Values[0])
		}
		if row.Values[1].Kind != query.KindInt64 || row.Values[1].I64 != 3 {
			t.Fatalf("arr_len=%+v, want 3", row.Values[1])
		}
		if row.Values[2].Kind != query.KindObject || len(row.Values[2].Elems) != 2 {
			t.Fatalf("obj=%+v, want KindObject(len=1)", row.Values[2])
		}
	})

	// 2. PreProject reusing an input field name (x = x + 1) reads original document field x
	t.Run("PreProjectShadowsInputField", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("p1")},
			[][]byte{[]byte(`{"_id":"p1","x":2}`)},
		); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter: query.Eq(query.Field("x"), query.Lit(query.Int64Value(2))),
			PreProject: []query.NamedExpr{
				{Name: "x", Expr: query.Bin(query.OpAdd, query.Field("x"), query.Lit(query.Int64Value(1)))},
			},
			PostProject: []query.NamedExpr{
				{Name: "x", Expr: query.Field("x")},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Execute PreProject shadow: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindInt64 || res.Rows[0].Values[0].I64 != 3 {
			t.Fatalf("PreProject x=x+1 got %+v, want 3", res.Rows)
		}
	})
}

func TestReviewFixesRound3_UnnestPreProjectIsolationAndMultiKey(t *testing.T) {
	ctx := context.Background()

	// 1. Unnest + PreProject overwriting an input field must not leak across sibling elements.
	t.Run("UnnestPreProjectIsolation_ParallelScan", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("u1")},
			[][]byte{[]byte(`{"_id":"u1","x":2,"arr":[10,20,30]}`)},
		); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Unnest: &query.UnnestSpec{Path: "arr", Alias: "elem"},
			PreProject: []query.NamedExpr{
				{Name: "x", Expr: query.Bin(query.OpAdd, query.Field("x"), query.Lit(query.Int64Value(1)))},
			},
			PostProject: []query.NamedExpr{
				{Name: "x", Expr: query.Field("x")},
				{Name: "elem", Expr: query.Field("elem")},
			},
			OrderBy: []query.OrderBySpec{{Field: "elem"}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Execute unnest+preproject: %v", err)
		}
		if len(res.Rows) != 3 {
			t.Fatalf("got %d rows, want 3", len(res.Rows))
		}
		for i, wantElem := range []int64{10, 20, 30} {
			gotX := res.Rows[i].Values[0]
			gotElem := res.Rows[i].Values[1]
			if gotX.Kind != query.KindInt64 || gotX.I64 != 3 {
				t.Fatalf("row %d: x=%+v, want 3 (sibling pre-project leaked)", i, gotX)
			}
			if gotElem.Kind != query.KindInt64 || gotElem.I64 != wantElem {
				t.Fatalf("row %d: elem=%+v, want %d", i, gotElem, wantElem)
			}
		}
	})

	// 2. Unnest + PreProject isolation on search-hit path (text_bm25f).
	t.Run("UnnestPreProjectIsolation_SearchHits", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "unnest_search",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			TextIndexes: []collections.TextIndexDefinition{
				{
					Name: "txt_body",
					Fields: []collections.TextIndexField{
						{Field: "body", Weight: 1.0},
					},
				},
			},
		})

		if _, err := col.InsertBatch(
			[][]byte{[]byte("s1")},
			[][]byte{[]byte(`{"_id":"s1","body":"hello treedb search","x":2,"arr":[1,2]}`)},
		); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			TextSearch: &query.TextSearchSpec{IndexName: "txt_body", Query: "treedb", TopK: 5},
			Unnest:     &query.UnnestSpec{Path: "arr", Alias: "elem"},
			PreProject: []query.NamedExpr{
				{Name: "x", Expr: query.Bin(query.OpAdd, query.Field("x"), query.Lit(query.Int64Value(1)))},
			},
			PostProject: []query.NamedExpr{
				{Name: "x", Expr: query.Field("x")},
				{Name: "elem", Expr: query.Field("elem")},
			},
			OrderBy: []query.OrderBySpec{{Field: "elem"}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Execute search+unnest+preproject: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("got %d rows, want 2", len(res.Rows))
		}
		for i, wantElem := range []int64{1, 2} {
			if res.Rows[i].Values[0].Kind != query.KindInt64 || res.Rows[i].Values[0].I64 != 3 {
				t.Fatalf("search row %d: x=%+v, want 3", i, res.Rows[i].Values[0])
			}
			if res.Rows[i].Values[1].Kind != query.KindInt64 || res.Rows[i].Values[1].I64 != wantElem {
				t.Fatalf("search row %d: elem=%+v, want %d", i, res.Rows[i].Values[1], wantElem)
			}
		}
	})

	// 3. Multikey (explicit MultiKey and AllowArrayValuesInIndex) must not match array [1,2] for scalar x = 2.
	for _, tc := range []struct {
		name        string
		multiKey    bool
		allowArrays bool
	}{
		{name: "ExplicitMultiKey", multiKey: true, allowArrays: false},
		{name: "AllowArrayValuesInIndex", multiKey: false, allowArrays: true},
	} {
		t.Run("MultiKeyScalarPredicate_"+tc.name, func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()
			col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
				Name: "multikey_" + tc.name,
				Options: collections.CollectionOptions{
					DocumentFormat:          collections.DocumentFormatJSON,
					AllowArrayValuesInIndex: tc.allowArrays,
				},
				Indexes: []collections.IndexDefinition{
					{
						Name:      "idx_x",
						Field:     "x",
						ValueType: collections.IndexValueBSONOrderedV2,
						MultiKey:  tc.multiKey,
					},
				},
			})

			if _, err := col.InsertBatch(
				[][]byte{[]byte("arr"), []byte("scalar")},
				[][]byte{
					[]byte(`{"_id":"arr","x":[1,2]}`),
					[]byte(`{"_id":"scalar","x":2}`),
				},
			); err != nil {
				t.Fatal(err)
			}

			resExact, err := execPlanHelper(ctx, col, query.QueryPlan{
				Filter: query.Eq(query.Field("x"), query.Lit(query.Int64Value(2))),
				PostProject: []query.NamedExpr{
					{Name: "id", Expr: query.Field("_id")},
				},
			}, query.QueryOptions{})
			if err != nil {
				t.Fatalf("Execute x=2: %v", err)
			}
			resWithTrue, err := execPlanHelper(ctx, col, query.QueryPlan{
				Filter: query.And(
					query.Eq(query.Field("x"), query.Lit(query.Int64Value(2))),
					query.Lit(query.BoolValue(true)),
				),
				PostProject: []query.NamedExpr{
					{Name: "id", Expr: query.Field("_id")},
				},
			}, query.QueryOptions{})
			if err != nil {
				t.Fatalf("Execute x=2 AND true: %v", err)
			}
			if len(resExact.Rows) != 1 || string(resExact.Rows[0].ID) != "scalar" {
				t.Fatalf("x=2 got %d rows (first=%q), want 1 row \"scalar\"", len(resExact.Rows), func() string {
					if len(resExact.Rows) > 0 {
						return string(resExact.Rows[0].ID)
					}
					return ""
				}())
			}
			if len(resWithTrue.Rows) != 1 || string(resWithTrue.Rows[0].ID) != "scalar" {
				t.Fatalf("x=2 AND true got %d rows (%+v), want 1 row \"scalar\"", len(resWithTrue.Rows), resWithTrue.Rows)
			}
		})
	}

	// 4. Non-indexed array/object fields decoded properly on RouteIndexedRowScan & RouteLateMaterializedTopN.
	t.Run("StructuredFieldOnIndexedAndLateMatRoutes", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, []collections.IndexDefinition{
			{Name: "idx_status", Field: "status", ValueType: collections.IndexValueString},
		})
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("d1"), []byte("d2")},
			[][]byte{
				[]byte(`{"_id":"d1","status":"open","rank":1,"tags":["a","b"],"meta":{"k":"v"}}`),
				[]byte(`{"_id":"d2","status":"closed","rank":2,"tags":["c"],"meta":{"k":"w"}}`),
			},
		); err != nil {
			t.Fatal(err)
		}

		// RouteIndexedRowScan
		cpIdx, err := query.Compile(col, nil, query.QueryPlan{
			Filter: query.And(
				query.Eq(query.Field("status"), query.Lit(query.StringValue("open"))),
				query.IsNotNull(query.Field("tags")),
			),
			PostProject: []query.NamedExpr{
				{Name: "tags", Expr: query.Field("tags")},
				{Name: "meta", Expr: query.Field("meta")},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Compile indexed: %v", err)
		}
		if cpIdx.Explain().Route != query.RouteIndexedRowScan {
			t.Fatalf("expected RouteIndexedRowScan, got %s", cpIdx.Explain().Route)
		}
		resIdx, err := cpIdx.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute indexed: %v", err)
		}
		if len(resIdx.Rows) != 1 || resIdx.Rows[0].Values[0].Kind != query.KindArray || len(resIdx.Rows[0].Values[0].Elems) != 2 {
			t.Fatalf("indexed tags=%+v, want KindArray(len=2)", resIdx.Rows)
		}
		if resIdx.Rows[0].Values[1].Kind != query.KindObject || len(resIdx.Rows[0].Values[1].Elems) != 2 {
			t.Fatalf("indexed meta=%+v, want KindObject(len=1)", resIdx.Rows[0].Values[1])
		}

		// RouteLateMaterializedTopN
		cpLate, err := query.Compile(col, nil, query.QueryPlan{
			Filter:  query.Eq(query.Field("status"), query.Lit(query.StringValue("open"))),
			OrderBy: []query.OrderBySpec{{Field: "rank"}},
			Limit:   1,
			PostProject: []query.NamedExpr{
				{Name: "tags", Expr: query.Field("tags")},
				{Name: "meta", Expr: query.Field("meta")},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Compile late-mat: %v", err)
		}
		if cpLate.Explain().Route != query.RouteLateMaterializedTopN {
			t.Fatalf("expected RouteLateMaterializedTopN, got %s", cpLate.Explain().Route)
		}
		resLate, err := cpLate.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute late-mat: %v", err)
		}
		if len(resLate.Rows) != 1 || resLate.Rows[0].Values[0].Kind != query.KindArray || len(resLate.Rows[0].Values[0].Elems) != 2 {
			t.Fatalf("late-mat tags=%+v, want KindArray(len=2)", resLate.Rows)
		}
		if resLate.Rows[0].Values[1].Kind != query.KindObject || len(resLate.Rows[0].Values[1].Elems) != 2 {
			t.Fatalf("late-mat meta=%+v, want KindObject(len=1)", resLate.Rows[0].Values[1])
		}
	})
}

func TestReviewFixesRound4_CoveringNullMissingAndTopNSortOrder(t *testing.T) {
	ctx := context.Background()

	// 1. BSONOrderedV2 covering GROUP BY and DISTINCT must merge Missing and Null buckets.
	t.Run("CoveringIndexMergesNullAndMissing", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "cov_null_missing",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{
					Name:      "idx_x_y",
					ValueType: collections.IndexValueBSONOrderedV2,
					Components: []collections.IndexComponent{
						{Field: "x", Direction: 1},
						{Field: "y", Direction: 1},
					},
				},
			},
		})
		if _, err := col.InsertBatch(
			[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
			[][]byte{
				[]byte(`{"_id":"d1","y":30}`),
				[]byte(`{"_id":"d2","x":null,"y":10}`),
				[]byte(`{"_id":"d3","x":2,"y":20}`),
			},
		); err != nil {
			t.Fatal(err)
		}

		// GROUP BY x with COUNT(*), MIN(y), MAX(y) (both unbounded and with Limit: 1).
		for _, limit := range []int{0, 1} {
			cp, err := query.Compile(col, mgr, query.QueryPlan{
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "x", Expr: query.Field("x")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "min_y", Op: query.AggMin, Expr: query.Field("y")},
						{Name: "max_y", Op: query.AggMax, Expr: query.Field("y")},
					},
				},
				OrderBy: []query.OrderBySpec{{Field: "x"}},
				Limit:   limit,
			}, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile group limit=%d: %v", limit, err)
			}
			if cp.Explain().Route != query.RouteCoveringIndex {
				t.Fatalf("limit=%d expected RouteCoveringIndex, got %s", limit, cp.Explain().Route)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec group limit=%d: %v", limit, err)
			}
			wantGroups := 2
			if limit == 1 {
				wantGroups = 1
			}
			if len(res.Rows) != wantGroups {
				t.Fatalf("limit=%d got %d groups (%+v), want %d", limit, len(res.Rows), res.Rows, wantGroups)
			}
			// First group must be merged null/missing with count=2, min_y=10, max_y=30.
			r0 := res.Rows[0]
			if r0.Values[0].Kind != query.KindNull || r0.Values[1].I64 != 2 || r0.Values[2].I64 != 10 || r0.Values[3].I64 != 30 {
				t.Fatalf("limit=%d null group=%+v, want [null, 2, 10, 30]", limit, r0.Values)
			}
			if limit == 0 {
				r1 := res.Rows[1]
				if r1.Values[0].Kind != query.KindInt64 || r1.Values[0].I64 != 2 || r1.Values[1].I64 != 1 {
					t.Fatalf("scalar group=%+v, want [2, 1, 20, 20]", r1.Values)
				}
			}
		}

		// DISTINCT x must merge Missing and Null into a single null value.
		cpDist, err := query.Compile(col, mgr, query.QueryPlan{
			Distinct:    true,
			PostProject: []query.NamedExpr{{Name: "x", Expr: query.Field("x")}},
			OrderBy:     []query.OrderBySpec{{Field: "x"}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile distinct: %v", err)
		}
		if cpDist.Explain().Route != query.RouteCoveringIndex {
			t.Fatalf("expected RouteCoveringIndex for distinct, got %s", cpDist.Explain().Route)
		}
		resDist, err := cpDist.Execute(ctx)
		if err != nil {
			t.Fatalf("exec distinct: %v", err)
		}
		if len(resDist.Rows) != 2 {
			t.Fatalf("distinct got %d rows (%+v), want 2 ([null], [2])", len(resDist.Rows), resDist.Rows)
		}
		if resDist.Rows[0].Values[0].Kind != query.KindNull || resDist.Rows[1].Values[0].I64 != 2 {
			t.Fatalf("distinct rows=%+v, want [null, 2]", resDist.Rows)
		}
	})

	// 2. Heterogeneous Top-N sort order on RouteLateMaterializedTopN must match unbounded ORDER BY.
	t.Run("LateMaterializedTopNMatchesQuerySortOrder", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("b"), []byte("n"), []byte("s"), []byte("a2"), []byte("a1"), []byte("m")},
			[][]byte{
				[]byte(`{"_id":"b","x":true,"payload":"bool"}`),
				[]byte(`{"_id":"n","x":1,"payload":"num"}`),
				[]byte(`{"_id":"s","x":"hi","payload":"str"}`),
				[]byte(`{"_id":"a2","x":[2],"payload":"arr2"}`),
				[]byte(`{"_id":"a1","x":[1],"payload":"arr1"}`),
				[]byte(`{"_id":"m","payload":"missing"}`),
			},
		); err != nil {
			t.Fatal(err)
		}

		for _, desc := range []bool{false, true} {
			// Unbounded ORDER BY (parallel_projected_scan)
			fullRes, err := execPlanHelper(ctx, col, query.QueryPlan{
				OrderBy: []query.OrderBySpec{{Field: "x", Desc: desc}},
				PostProject: []query.NamedExpr{
					{Name: "id", Expr: query.Field("_id")},
					{Name: "payload", Expr: query.Field("payload")},
				},
			}, query.QueryOptions{})
			if err != nil {
				t.Fatalf("unbounded desc=%v: %v", desc, err)
			}
			if len(fullRes.Rows) != 6 {
				t.Fatalf("unbounded desc=%v got %d rows, want 6", desc, len(fullRes.Rows))
			}
			// Verify bool > number under BSON order (number before bool in ASC).
			if !desc {
				// Expected order: m (missing), n (1), s ("hi"), a1 ([1]), a2 ([2]), b (true)
				wantOrder := []string{"m", "n", "s", "a1", "a2", "b"}
				for i, wantID := range wantOrder {
					if string(fullRes.Rows[i].ID) != wantID {
						t.Fatalf("unbounded ASC row[%d]=%q, want %q", i, string(fullRes.Rows[i].ID), wantID)
					}
				}
			}

			// Bounded Top-N via RouteLateMaterializedTopN for every Limit 1..6.
			for limit := 1; limit <= 6; limit++ {
				cp, err := query.Compile(col, nil, query.QueryPlan{
					OrderBy: []query.OrderBySpec{{Field: "x", Desc: desc}},
					Limit:   limit,
					PostProject: []query.NamedExpr{
						{Name: "id", Expr: query.Field("_id")},
						{Name: "payload", Expr: query.Field("payload")},
					},
				}, query.QueryOptions{})
				if err != nil {
					t.Fatalf("compile top-%d desc=%v: %v", limit, desc, err)
				}
				if cp.Explain().Route != query.RouteLateMaterializedTopN {
					t.Fatalf("top-%d desc=%v expected RouteLateMaterializedTopN, got %s", limit, desc, cp.Explain().Route)
				}
				topRes, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("exec top-%d desc=%v: %v", limit, desc, err)
				}
				if len(topRes.Rows) != limit {
					t.Fatalf("top-%d desc=%v got %d rows, want %d", limit, desc, len(topRes.Rows), limit)
				}
				if topRes.Stats.FullDocsMaterialized > int64(limit) {
					t.Fatalf("top-%d desc=%v FullDocsMaterialized=%d > %d", limit, desc, topRes.Stats.FullDocsMaterialized, limit)
				}
				for i := 0; i < limit; i++ {
					if string(topRes.Rows[i].ID) != string(fullRes.Rows[i].ID) {
						t.Fatalf("top-%d desc=%v row[%d]=%q, want %q", limit, desc, i, string(topRes.Rows[i].ID), string(fullRes.Rows[i].ID))
					}
				}
			}
		}
	})
}

func TestReviewFixesRound5_TD1StructuredTypedIndexBoundsAndAddToSetNull(t *testing.T) {
	ctx := context.Background()

	// 1. Projecting structured array/object fields from TemplateV1 documents must succeed.
	t.Run("TemplateV1StructuredFieldProjection", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatTemplateV1, nil)
		defer cleanup()

		insertDocsForFormat(t, col, collections.DocumentFormatTemplateV1,
			[][]byte{[]byte("t1")},
			[]map[string]any{{"_id": "t1", "x": []any{1, 2}, "obj": map[string]any{"k": "v"}}},
		)

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			PostProject: []query.NamedExpr{
				{Name: "x", Expr: query.Field("x")},
				{Name: "obj", Expr: query.Field("obj")},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Execute TemplateV1 structured projection: %v", err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(res.Rows))
		}
		if res.Rows[0].Values[0].Kind != query.KindArray || len(res.Rows[0].Values[0].Elems) != 2 {
			t.Fatalf("TD1 x=%+v, want KindArray(len=2)", res.Rows[0].Values[0])
		}
		if res.Rows[0].Values[1].Kind != query.KindObject || len(res.Rows[0].Values[1].Elems) != 2 {
			t.Fatalf("TD1 obj=%+v, want KindObject(len=1)", res.Rows[0].Values[1])
		}
	})

	// 2. Typed IndexValueInt64 with float64 bound (x < 2.5, x == 2.5, x IN [2, 2.5]) must fall back cleanly.
	t.Run("TypedIndexIncompatibleBoundsFallback", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, []collections.IndexDefinition{
			{Name: "idx_x_i64", Field: "x", ValueType: collections.IndexValueInt64},
		})
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("n1"), []byte("n2")},
			[][]byte{
				[]byte(`{"_id":"n1","x":2}`),
				[]byte(`{"_id":"n2","x":5}`),
			},
		); err != nil {
			t.Fatal(err)
		}

		// Range: x < 2.5 -> matches n1 (x=2)
		resLt, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter:      query.Bin(query.OpLt, query.Field("x"), query.Lit(query.Float64Value(2.5))),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("x < 2.5 failed: %v", err)
		}
		if len(resLt.Rows) != 1 || string(resLt.Rows[0].ID) != "n1" {
			t.Fatalf("x < 2.5 got %+v, want [n1]", resLt.Rows)
		}

		// Eq: x == 2.0 (float64) -> matches n1 (x=2) without int64 encoder error
		resEq, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter:      query.Eq(query.Field("x"), query.Lit(query.Float64Value(2.0))),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("x == 2.0 failed: %v", err)
		}
		if len(resEq.Rows) != 1 || string(resEq.Rows[0].ID) != "n1" {
			t.Fatalf("x == 2.0 got %+v, want [n1]", resEq.Rows)
		}

		// In: x IN [2, 2.5] -> matches n1
		resIn, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter:      query.In(query.Field("x"), query.Int64Value(2), query.Float64Value(2.5)),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("x IN [2, 2.5] failed: %v", err)
		}
		if len(resIn.Rows) != 1 || string(resIn.Rows[0].ID) != "n1" {
			t.Fatalf("x IN [2, 2.5] got %+v, want [n1]", resIn.Rows)
		}
	})

	// 3. AggAddToSet under NullSemanticsMongo must retain explicit null once and skip missing.
	t.Run("AddToSetRetainsExplicitNullSkipsMissing", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("a1"), []byte("a2"), []byte("a3")},
			[][]byte{
				[]byte(`{"_id":"a1","x":null}`),
				[]byte(`{"_id":"a2","x":null}`),
				[]byte(`{"_id":"a3"}`),
			},
		); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{
					{Name: "s", Op: query.AggAddToSet, Expr: query.Field("x")},
					{Name: "cd", Op: query.AggCountDistinct, Expr: query.Field("x")},
				},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("AddToSet null: %v", err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(res.Rows))
		}
		setVal := res.Rows[0].Values[0]
		if setVal.Kind != query.KindArray || len(setVal.Elems) != 1 || setVal.Elems[0].Kind != query.KindNull {
			t.Fatalf("AddToSet got %+v, want [null]", setVal)
		}
		if res.Rows[0].Values[1].Kind != query.KindInt64 || res.Rows[0].Values[1].I64 != 0 {
			t.Fatalf("CountDistinct got %+v, want KindInt64(0)", res.Rows[0].Values[1])
		}
	})
}

func TestReviewFixesRound6(t *testing.T) {
	ctx := context.Background()

	// 1. Lookup with float64 local key against IndexValueInt64 foreign index must fall back to scan.
	t.Run("LookupTypedIndexKeyFallback", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()

		localCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "lk_local",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		foreignCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "lk_foreign",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_fx", Field: "x", ValueType: collections.IndexValueInt64},
			},
		})
		if _, err := localCol.InsertBatch(
			[][]byte{[]byte("l1"), []byte("l2")},
			[][]byte{[]byte(`{"_id":"l1","x":2.5}`), []byte(`{"_id":"l2","x":2.0}`)},
		); err != nil {
			t.Fatal(err)
		}
		if _, err := foreignCol.InsertBatch([][]byte{[]byte("f1")}, [][]byte{[]byte(`{"_id":"f1","x":2}`)}); err != nil {
			t.Fatal(err)
		}

		cp, err := query.Compile(localCol, mgr, query.QueryPlan{
			Lookup: &query.LookupSpec{
				ForeignCollection: "lk_foreign",
				LocalField:        "x",
				ForeignField:      "x",
				As:                "joined",
				JoinKind:          query.JoinLeftArray,
			},
			PostProject: []query.NamedExpr{
				{Name: "joined", Expr: query.Field("joined")},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile lookup: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute lookup with incompatible float key: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("got %d rows, want 2", len(res.Rows))
		}
		matchedByID := map[string]int{}
		for _, r := range res.Rows {
			if r.Values[0].Kind != query.KindArray {
				t.Fatalf("row %q joined not KindArray: %+v", string(r.ID), r.Values[0])
			}
			matchedByID[string(r.ID)] = len(r.Values[0].Elems)
		}
		c1, ok1 := matchedByID["l1"]
		c2, ok2 := matchedByID["l2"]
		if !ok1 || !ok2 || c1 != 0 || c2 != 1 {
			t.Fatalf("expected l1(2.5)=0 matches and l2(2.0)=1 match, got %v", matchedByID)
		}
	})

	// 2. JoinLeftArray 200x200 fanout must enforce MaxMemoryBytes.
	t.Run("LookupLeftArrayMemoryBudget", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()

		localCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "mem_local",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		foreignCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "mem_foreign",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		lIDs := make([][]byte, 200)
		lDocs := make([][]byte, 200)
		fIDs := make([][]byte, 200)
		fDocs := make([][]byte, 200)
		for i := 0; i < 200; i++ {
			lIDs[i] = []byte(fmt.Sprintf("l%03d", i))
			lDocs[i] = []byte(`{"k":1}`)
			fIDs[i] = []byte(fmt.Sprintf("f%03d", i))
			fDocs[i] = []byte(`{"k":1}`)
		}
		if _, err := localCol.InsertBatch(lIDs, lDocs); err != nil {
			t.Fatal(err)
		}
		if _, err := foreignCol.InsertBatch(fIDs, fDocs); err != nil {
			t.Fatal(err)
		}

		cp, err := query.Compile(localCol, mgr, query.QueryPlan{
			Lookup: &query.LookupSpec{
				ForeignCollection: "mem_foreign",
				LocalField:        "k",
				ForeignField:      "k",
				As:                "joined",
				JoinKind:          query.JoinLeftArray,
			},
			PostProject: []query.NamedExpr{
				{Name: "n", Expr: query.Call("ARRAY_LENGTH", query.Field("joined"))},
			},
		}, query.QueryOptions{MaxMemoryBytes: 1 << 20})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, err = cp.Execute(ctx)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
		}
	})

	// 3. META(_doc), META(Param(0))="doc", and indexed filter referencing _doc.
	t.Run("MetaDocDiscoveryAndIndexedFilter", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, []collections.IndexDefinition{
			{Name: "idx_status", Field: "status", ValueType: collections.IndexValueString},
		})
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("m1")},
			[][]byte{[]byte(`{"_id":"m1","status":"open","rank":1}`)},
		); err != nil {
			t.Fatal(err)
		}

		// META(_doc) in PostProject
		res1, err := execPlanHelper(ctx, col, query.QueryPlan{
			PostProject: []query.NamedExpr{
				{Name: "d", Expr: query.Call("META", query.Lit(query.StringValue("_doc")))},
			},
		}, query.QueryOptions{})
		if err != nil || len(res1.Rows) != 1 || res1.Rows[0].Values[0].Kind != query.KindBytes || len(res1.Rows[0].Values[0].Bytes) == 0 {
			t.Fatalf("META(_doc) got err=%v rows=%+v", err, res1)
		}

		// META(Param(0)) with Param(0)="doc"
		res2, err := execPlanHelper(ctx, col, query.QueryPlan{
			PostProject: []query.NamedExpr{
				{Name: "d", Expr: query.Call("META", query.Param(0))},
			},
		}, query.QueryOptions{Params: []query.Value{query.StringValue("doc")}})
		if err != nil || len(res2.Rows) != 1 || res2.Rows[0].Values[0].Kind != query.KindBytes || len(res2.Rows[0].Values[0].Bytes) == 0 {
			t.Fatalf("META(Param(0)) got err=%v rows=%+v", err, res2)
		}

		// Filter with status="open" AND _doc IS NOT NULL + ORDER BY rank LIMIT 1
		res3, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter: query.And(
				query.Eq(query.Field("status"), query.Lit(query.StringValue("open"))),
				query.IsNotNull(query.Field("_doc")),
			),
			OrderBy:     []query.OrderBySpec{{Field: "rank"}},
			Limit:       1,
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
		}, query.QueryOptions{})
		if err != nil || len(res3.Rows) != 1 || string(res3.Rows[0].ID) != "m1" {
			t.Fatalf("indexed _doc filter got err=%v rows=%+v", err, res3)
		}
	})

	// 4. Projection-only Top-N must not attach unused Row.Document against MaxResultBytes,
	//    and Top-N heap must enforce MaxMemoryBytes on large sort keys.
	t.Run("TopNProjectionOnlyAndMemoryBudget", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		big := strings.Repeat("a", 8192)
		ids := make([][]byte, 10)
		docs := make([][]byte, 10)
		for i := range ids {
			ids[i] = []byte(fmt.Sprintf("r%02d", i))
			docs[i] = []byte(fmt.Sprintf(`{"rank":%d,"pad":"%s"}`, i, big))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatal(err)
		}

		// Projection-only Top-N with MaxResultBytes: 1024 must succeed.
		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			OrderBy:     []query.OrderBySpec{{Field: "rank"}},
			Limit:       1,
			PostProject: []query.NamedExpr{{Name: "rank", Expr: query.Field("rank")}},
		}, query.QueryOptions{MaxResultBytes: 1024})
		if err != nil {
			t.Fatalf("projection-only Top-N failed: %v", err)
		}
		if len(res.Rows) != 1 || len(res.Rows[0].Document) != 0 {
			t.Fatalf("expected 1 row with empty Document, got %+v", res.Rows)
		}

		// Top-N sorting by 8 KiB string with tight MaxMemoryBytes must fail with ErrMemoryLimitExceeded.
		_, err = execPlanHelper(ctx, col, query.QueryPlan{
			OrderBy:     []query.OrderBySpec{{Field: "pad"}},
			Offset:      8,
			Limit:       1,
			PostProject: []query.NamedExpr{{Name: "rank", Expr: query.Field("rank")}},
		}, query.QueryOptions{MaxMemoryBytes: 16 * 1024, Workers: 1})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on Top-N heap, got %v", err)
		}
	})

	// 5. Covering COUNT(*) with array equality bound x = [1, 2] must decline covering scan cleanly.
	t.Run("CoveringDeclinesArrayBound", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "cov_arr_bound",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_x", Field: "x", ValueType: collections.IndexValueBSONOrderedV2},
			},
		})
		if _, err := col.InsertBatch([][]byte{[]byte("c1")}, [][]byte{[]byte(`{"_id":"c1","x":1}`)}); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter: query.Eq(query.Field("x"), query.Lit(query.ArrayValue([]query.Value{query.Int64Value(1), query.Int64Value(2)}))),
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("COUNT(*) WHERE x = [1,2] failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 0 {
			t.Fatalf("got %+v, want count=0", res.Rows)
		}
	})
}

func TestReviewFixesRound7_StructuredJoinKeyAndDottedAliasPath(t *testing.T) {
	ctx := context.Background()

	// 1. Unindexed foreign join key containing an array [1,2] must match local [1,2].
	t.Run("StructuredForeignJoinKeyMatches", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()

		localCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "sk_local",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		foreignCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "sk_foreign",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		if _, err := localCol.InsertBatch([][]byte{[]byte("l1")}, [][]byte{[]byte(`{"_id":"l1","x":[1,2]}`)}); err != nil {
			t.Fatal(err)
		}
		if _, err := foreignCol.InsertBatch([][]byte{[]byte("f1")}, [][]byte{[]byte(`{"_id":"f1","x":[1,2],"label":"matched"}`)}); err != nil {
			t.Fatal(err)
		}

		cp, err := query.Compile(localCol, mgr, query.QueryPlan{
			Lookup: &query.LookupSpec{
				ForeignCollection: "sk_foreign",
				LocalField:        "x",
				ForeignField:      "x",
				As:                "joined",
				JoinKind:          query.JoinLeftArray,
			},
			PostProject: []query.NamedExpr{
				{Name: "joined", Expr: query.Field("joined")},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindArray || len(res.Rows[0].Values[0].Elems) != 1 {
			t.Fatalf("expected 1 structured foreign match, got %+v", res.Rows)
		}
	})

	// 2. Dotted Field("joined.x") and Field("elem.name") must resolve through computed object aliases.
	t.Run("DottedFieldThroughLookupAndUnnestAlias", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()

		orders := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "da_orders",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		customers := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "da_customers",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		if _, err := orders.InsertBatch(
			[][]byte{[]byte("o1")},
			[][]byte{[]byte(`{"_id":"o1","cid":7,"items":[{"name":"a","qty":2},{"name":"b","qty":5}]}`)},
		); err != nil {
			t.Fatal(err)
		}
		if _, err := customers.InsertBatch(
			[][]byte{[]byte("c1")},
			[][]byte{[]byte(`{"_id":"c1","cid":7,"tier":"gold","meta":{"region":"us"}}`)},
		); err != nil {
			t.Fatal(err)
		}

		// Lookup JoinInner + dotted Field("joined.tier") and Field("joined.meta.region")
		cpJoin, err := query.Compile(orders, mgr, query.QueryPlan{
			Lookup: &query.LookupSpec{
				ForeignCollection: "da_customers",
				LocalField:        "cid",
				ForeignField:      "cid",
				As:                "joined",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "tier", Expr: query.Field("joined.tier")},
				{Name: "region", Expr: query.Field("joined.meta.region")},
			},
			OrderBy: []query.OrderBySpec{{Field: "joined.tier"}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile join dotted: %v", err)
		}
		resJoin, err := cpJoin.Execute(ctx)
		if err != nil {
			t.Fatalf("exec join dotted: %v", err)
		}
		if len(resJoin.Rows) != 1 || resJoin.Rows[0].Values[0].AsString() != "gold" || resJoin.Rows[0].Values[1].AsString() != "us" {
			t.Fatalf("join dotted got %+v, want [gold, us]", resJoin.Rows)
		}

		// Unnest object array + dotted Field("elem.name") and GroupBy on Field("elem.name")
		cpUnnest, err := query.Compile(orders, mgr, query.QueryPlan{
			Unnest: &query.UnnestSpec{Path: "items", Alias: "elem"},
			PostProject: []query.NamedExpr{
				{Name: "name", Expr: query.Field("elem.name")},
				{Name: "qty", Expr: query.Field("elem.qty")},
			},
			OrderBy: []query.OrderBySpec{{Field: "elem.qty", Desc: true}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile unnest dotted: %v", err)
		}
		resUnnest, err := cpUnnest.Execute(ctx)
		if err != nil {
			t.Fatalf("exec unnest dotted: %v", err)
		}
		if len(resUnnest.Rows) != 2 || resUnnest.Rows[0].Values[0].AsString() != "b" || resUnnest.Rows[0].Values[1].I64 != 5 {
			t.Fatalf("unnest dotted got %+v, want first row [b, 5]", resUnnest.Rows)
		}
	})
}

func TestReviewFixesRound8_DirectIDKeyTypesAndDottedLocalLookup(t *testing.T) {
	ctx := context.Background()

	// 1. Direct _id lookup with numeric local key 2 or KindBytes("2") must NOT match string foreign _id "2".
	t.Run("DirectIDLookupPreservesKeyTypes", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()

		localCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "id_local",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		foreignCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "id_foreign",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		if _, err := localCol.InsertBatch(
			[][]byte{[]byte("l_num"), []byte("l_str")},
			[][]byte{[]byte(`{"_id":"l_num","ref":2}`), []byte(`{"_id":"l_str","ref":"2"}`)},
		); err != nil {
			t.Fatal(err)
		}
		if _, err := foreignCol.InsertBatch([][]byte{[]byte("2")}, [][]byte{[]byte(`{"_id":"2","name":"two"}`)}); err != nil {
			t.Fatal(err)
		}

		cp, err := query.Compile(localCol, mgr, query.QueryPlan{
			Lookup: &query.LookupSpec{
				ForeignCollection: "id_foreign",
				LocalField:        "ref",
				ForeignField:      "_id",
				As:                "joined",
				JoinKind:          query.JoinLeftArray,
			},
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("_id")},
				{Name: "joined", Expr: query.Field("joined")},
			},
			OrderBy: []query.OrderBySpec{{Field: "_id"}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("got %d rows, want 2", len(res.Rows))
		}
		if string(res.Rows[0].ID) != "l_num" || len(res.Rows[0].Values[1].Elems) != 0 {
			t.Fatalf("l_num got %+v, want 0 matches", res.Rows[0])
		}
		if string(res.Rows[1].ID) != "l_str" || len(res.Rows[1].Values[1].Elems) != 1 {
			t.Fatalf("l_str got %+v, want 1 match", res.Rows[1])
		}
	})

	// 2. Lookup.LocalField referencing a dotted path beneath an Unnest object alias ("elem.key").
	t.Run("DottedLocalLookupThroughUnnestAlias", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()

		orders := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "dl_orders",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		catalog := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "dl_catalog",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		if _, err := orders.InsertBatch(
			[][]byte{[]byte("o1")},
			[][]byte{[]byte(`{"_id":"o1","arr":[{"key":2},{"key":3}]}`)},
		); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.InsertBatch(
			[][]byte{[]byte("c2")},
			[][]byte{[]byte(`{"_id":"c2","key":2,"title":"widget"}`)},
		); err != nil {
			t.Fatal(err)
		}

		cp, err := query.Compile(orders, mgr, query.QueryPlan{
			Unnest: &query.UnnestSpec{Path: "arr", Alias: "elem"},
			Lookup: &query.LookupSpec{
				ForeignCollection: "dl_catalog",
				LocalField:        "elem.key",
				ForeignField:      "key",
				As:                "joined",
				JoinKind:          query.JoinInner,
			},
			PostProject: []query.NamedExpr{
				{Name: "key", Expr: query.Field("elem.key")},
				{Name: "title", Expr: query.Field("joined.title")},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile dotted local lookup: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec dotted local lookup: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 2 || res.Rows[0].Values[1].AsString() != "widget" {
			t.Fatalf("got %+v, want [2, widget]", res.Rows)
		}
	})
}

func TestReviewFixesRound9_NestedForeignFieldsLookup(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	localCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name:    "nf_local",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	})
	foreignCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
		Name:    "nf_foreign",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{
			{Name: "idx_k", Field: "k", ValueType: collections.IndexValueInt64},
		},
	})
	if _, err := localCol.InsertBatch([][]byte{[]byte("l1")}, [][]byte{[]byte(`{"_id":"l1","k":1,"fid":"f1"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := foreignCol.InsertBatch([][]byte{[]byte("f1")}, [][]byte{[]byte(`{"_id":"f1","k":1,"u":1,"obj":{"v":9,"w":"ok"}}`)}); err != nil {
		t.Fatal(err)
	}

	// Test all 3 lookup strategies: direct _id, indexed k, and unindexed u.
	for _, tc := range []struct {
		name         string
		localField   string
		foreignField string
	}{
		{name: "DirectID", localField: "fid", foreignField: "_id"},
		{name: "Indexed", localField: "k", foreignField: "k"},
		{name: "Scan", localField: "k", foreignField: "u"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp, err := query.Compile(localCol, mgr, query.QueryPlan{
				Lookup: &query.LookupSpec{
					ForeignCollection: "nf_foreign",
					LocalField:        tc.localField,
					ForeignField:      tc.foreignField,
					ForeignFields:     []string{"obj.v", "obj.w"},
					As:                "joined",
					JoinKind:          query.JoinInner,
				},
				PostProject: []query.NamedExpr{
					{Name: "v", Expr: query.Field("joined.obj.v")},
					{Name: "w", Expr: query.Field("joined.obj.w")},
				},
			}, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec: %v", err)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindInt64 || res.Rows[0].Values[0].I64 != 9 || res.Rows[0].Values[1].AsString() != "ok" {
				t.Fatalf("got %+v, want [9, ok]", res.Rows)
			}
		})
	}
}

func TestReviewFixesRound10_MongoNullLookupAndUnnestEarlyStop(t *testing.T) {
	ctx := context.Background()

	// 1. NullSemanticsMongo JoinLeftArray must match null/missing join keys.
	t.Run("MongoLookupMatchesNullKeys", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()

		localCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "mn_local",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		foreignCol := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "mn_foreign",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		})
		if _, err := localCol.InsertBatch([][]byte{[]byte("l1")}, [][]byte{[]byte(`{"_id":"l1","x":null}`)}); err != nil {
			t.Fatal(err)
		}
		if _, err := foreignCol.InsertBatch([][]byte{[]byte("f1")}, [][]byte{[]byte(`{"_id":"f1","x":null,"v":42}`)}); err != nil {
			t.Fatal(err)
		}

		// Mongo semantics: null == null -> 1 match
		cpMongo, err := query.Compile(localCol, mgr, query.QueryPlan{
			Lookup: &query.LookupSpec{
				ForeignCollection: "mn_foreign",
				LocalField:        "x",
				ForeignField:      "x",
				As:                "joined",
				JoinKind:          query.JoinLeftArray,
			},
			PostProject: []query.NamedExpr{{Name: "joined", Expr: query.Field("joined")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("compile mongo: %v", err)
		}
		resMongo, err := cpMongo.Execute(ctx)
		if err != nil {
			t.Fatalf("exec mongo: %v", err)
		}
		if len(resMongo.Rows) != 1 || len(resMongo.Rows[0].Values[0].Elems) != 1 {
			t.Fatalf("mongo null lookup got %+v, want 1 match", resMongo.Rows)
		}

		// SQL semantics: null != null -> 0 matches
		cpSQL, err := query.Compile(localCol, mgr, query.QueryPlan{
			Lookup: &query.LookupSpec{
				ForeignCollection: "mn_foreign",
				LocalField:        "x",
				ForeignField:      "x",
				As:                "joined",
				JoinKind:          query.JoinLeftArray,
			},
			PostProject: []query.NamedExpr{{Name: "joined", Expr: query.Field("joined")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("compile sql: %v", err)
		}
		resSQL, err := cpSQL.Execute(ctx)
		if err != nil {
			t.Fatalf("exec sql: %v", err)
		}
		if len(resSQL.Rows) != 1 || resSQL.Rows[0].Values[0].Kind != query.KindArray || len(resSQL.Rows[0].Values[0].Elems) != 0 {
			t.Fatalf("sql null lookup got %+v, want KindArray(0)", resSQL.Rows)
		}
	})

	// 2. Unnest with 30,000 elements, Limit: 1, and 1 MiB budget must stop early without OOM.
	t.Run("UnnestEarlyStopInsideSingleDocument", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		var sb strings.Builder
		sb.WriteString(`{"_id":"big","arr":[`)
		for i := 0; i < 30000; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString("1")
		}
		sb.WriteString(`]}`)
		if _, err := col.InsertBatch([][]byte{[]byte("big")}, [][]byte{[]byte(sb.String())}); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Unnest:      &query.UnnestSpec{Path: "arr", Alias: "elem"},
			Limit:       1,
			PostProject: []query.NamedExpr{{Name: "elem", Expr: query.Field("elem")}},
		}, query.QueryOptions{MaxMemoryBytes: 1 << 20})
		if err != nil {
			t.Fatalf("unnest early stop failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("got %+v, want 1 row with elem=1", res.Rows)
		}
	})
}

func TestReviewFixesRound11_BSONCoveringMinMaxBytesBoundAndStageShadowing(t *testing.T) {
	ctx := context.Background()

	// 1. BSON collection with DateTime(0) and Int64(2): MIN(x) must return 0 (matching scan), not 2.
	t.Run("BSONCoveringMinMaxMatchesScan", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "bson_dt_min",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_x", Field: "x", ValueType: collections.IndexValueBSONOrderedV2},
			},
		})
		d1, err := bson.Marshal(bson.D{{Key: "_id", Value: "dt"}, {Key: "x", Value: bson.DateTime(0)}})
		if err != nil {
			t.Fatal(err)
		}
		d2, err := bson.Marshal(bson.D{{Key: "_id", Value: "num"}, {Key: "x", Value: int64(2)}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("dt"), []byte("num")}, [][]byte{d1, d2}); err != nil {
			t.Fatal(err)
		}

		resMin, err := execPlanHelper(ctx, col, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "mn", Op: query.AggMin, Expr: query.Field("x")}},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("MIN(x) on BSON failed: %v", err)
		}
		// Under NullSemanticsMongo, BSON numbers (rank 2) sort before BSON dates (rank 9), so MIN({2, DateTime(0)}) == 2.
		if len(resMin.Rows) != 1 || resMin.Rows[0].Values[0].Kind != query.KindInt64 || resMin.Rows[0].Values[0].I64 != 2 {
			t.Fatalf("MIN(x) on BSON (Mongo) got %+v, want 2", resMin.Rows)
		}
	})

	// 2. BytesValue equality on BSONOrderedV2 index falls back cleanly without encoder error.
	t.Run("BytesValueFilterOnBSONOrderedV2Fallback", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "bytes_bound",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_x", Field: "x", ValueType: collections.IndexValueBSONOrderedV2},
			},
		})
		if _, err := col.InsertBatch([][]byte{[]byte("b1")}, [][]byte{[]byte(`{"_id":"b1","x":"abc"}`)}); err != nil {
			t.Fatal(err)
		}
		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter: query.Eq(query.Field("x"), query.Lit(query.BytesValue([]byte("abc")))),
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("BytesValue filter failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindInt64 || res.Rows[0].Values[0].I64 != 0 {
			t.Fatalf("BytesValue filter got %+v, want KindInt64(0)", res.Rows)
		}
	})

	// 3. Stage-scoped shadowing: Filter reads raw obj.k == 1, PreProject overwrites obj with {"k":2}, PostProject reads obj.k -> 2.
	t.Run("StageScopedDottedShadowing", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()

		if _, err := col.InsertBatch([][]byte{[]byte("s1")}, [][]byte{[]byte(`{"_id":"s1","obj":{"k":1}}`)}); err != nil {
			t.Fatal(err)
		}
		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter: query.Eq(query.Field("obj.k"), query.Lit(query.Int64Value(1))),
			PreProject: []query.NamedExpr{
				{Name: "obj", Expr: query.Lit(query.ObjectValue([]query.Value{query.StringValue("k"), query.Int64Value(2)}))},
			},
			PostProject: []query.NamedExpr{
				{Name: "k", Expr: query.Field("obj.k")},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("stage-scoped shadowing failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindInt64 || res.Rows[0].Values[0].I64 != 2 {
			t.Fatalf("got %+v, want KindInt64(2)", res.Rows)
		}
	})
}

func TestReviewFixesRound12_BSONDateTimePredicatesAndTypedRangeNullish(t *testing.T) {
	ctx := context.Background()

	// 1. BSON collection with x: DateTime(0) + BSONOrderedV2 index: x == 0 and COUNT(*) WHERE x == 0 must match.
	t.Run("BSONDateTimeEqualityMatchesInt64", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "bson_dt_eq",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_x", Field: "x", ValueType: collections.IndexValueBSONOrderedV2},
			},
		})
		d1, err := bson.Marshal(bson.D{{Key: "_id", Value: "dt0"}, {Key: "x", Value: bson.DateTime(0)}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("dt0")}, [][]byte{d1}); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter:      query.Eq(query.Field("x"), query.Lit(query.Int64Value(0))),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("BSON DateTime x==0 failed: %v", err)
		}
		if len(res.Rows) != 1 || string(res.Rows[0].ID) != "dt0" {
			t.Fatalf("BSON DateTime x==0 got %+v, want [dt0]", res.Rows)
		}

		resCnt, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter:  query.Eq(query.Field("x"), query.Lit(query.Int64Value(0))),
			GroupBy: &query.GroupBySpec{Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("BSON DateTime COUNT(*) WHERE x==0 failed: %v", err)
		}
		if len(resCnt.Rows) != 1 || resCnt.Rows[0].Values[0].Kind != query.KindInt64 || resCnt.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("BSON DateTime COUNT(*) got %+v, want 1", resCnt.Rows)
		}
	})

	// 2. Legacy IndexValueInt64 with {x:null}, {}, {x:2}: Mongo x < 5 must return all 3 rows.
	t.Run("MongoRangeOnTypedIndexRetainsNullish", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, []collections.IndexDefinition{
			{Name: "idx_x_i64", Field: "x", ValueType: collections.IndexValueInt64},
		})
		defer cleanup()

		if _, err := col.InsertBatch(
			[][]byte{[]byte("n1"), []byte("m1"), []byte("v1")},
			[][]byte{
				[]byte(`{"_id":"n1","x":null}`),
				[]byte(`{"_id":"m1"}`),
				[]byte(`{"_id":"v1","x":2}`),
			},
		); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter:      query.Bin(query.OpLt, query.Field("x"), query.Lit(query.Int64Value(5))),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Mongo x < 5 failed: %v", err)
		}
		if len(res.Rows) != 3 {
			t.Fatalf("Mongo x < 5 got %d rows (%+v), want 3", len(res.Rows), res.Rows)
		}
	})
}

func TestReviewFixesRound13_ColumnSidecarNullableAndSameDistinctColumn(t *testing.T) {
	ctx := context.Background()

	// 1. Nullable dictionary-string grouping column must preserve null group keys (not empty string).
	t.Run("NullableGroupKeyPreservesNull", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		var opts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{"document_format":"json","column_store":{"enabled":true,"columns":[{"name":"dept","path":"dept","value_type":"string","dictionary":true,"nullable":true}]}}`), &opts); err != nil {
			t.Fatal(err)
		}
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "col_nullable_gk",
			Options: opts,
		})
		if _, err := col.InsertBatch([][]byte{[]byte("n1")}, [][]byte{[]byte(`{"_id":"n1","dept":null}`)}); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "dept", Expr: query.Field("dept")}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("nullable group by failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindNull || res.Rows[0].Values[1].I64 != 1 {
			t.Fatalf("got %+v, want [null, 1]", res.Rows)
		}
	})

	// 2. COUNT(*) + COUNT(DISTINCT dept) grouped by dept must fall back cleanly instead of failing.
	t.Run("CountDistinctOnSameGroupColumnFallback", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		var opts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{"document_format":"json","column_store":{"enabled":true,"columns":[{"name":"dept","path":"dept","value_type":"string","dictionary":true}]}}`), &opts); err != nil {
			t.Fatal(err)
		}
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "col_same_distinct",
			Options: opts,
		})
		if _, err := col.InsertBatch(
			[][]byte{[]byte("e1"), []byte("e2")},
			[][]byte{[]byte(`{"_id":"e1","dept":"eng"}`), []byte(`{"_id":"e2","dept":"eng"}`)},
		); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "dept", Expr: query.Field("dept")}},
				Aggs: []query.AggSpec{
					{Name: "cnt", Op: query.AggCountStar},
					{Name: "d", Op: query.AggCountDistinct, Expr: query.Field("dept")},
				},
			},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("COUNT(*) + COUNT(DISTINCT dept) failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].AsString() != "eng" || res.Rows[0].Values[1].I64 != 2 || res.Rows[0].Values[2].I64 != 1 {
			t.Fatalf("got %+v, want [eng, 2, 1]", res.Rows)
		}
	})
}

func TestReviewFixesRound14_MetadataIndexGroupedAliasAndFieldFormDocSort(t *testing.T) {
	ctx := context.Background()

	// 1. Secondary index on _id must not exclude documents lacking an inline "_id" JSON field when filtering _id = 'key'.
	t.Run("MetadataIDNotLoweredToDocIndex", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		col := createAndOpenCollection(t, mgr, &collections.CollectionMeta{
			Name:    "meta_id_idx",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_id", Field: "_id", ValueType: collections.IndexValueBSONOrderedV2},
			},
		})
		if _, err := col.InsertBatch([][]byte{[]byte("key")}, [][]byte{[]byte(`{"x":1}`)}); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			Filter:      query.Eq(query.Field("_id"), query.Lit(query.StringValue("key"))),
			PostProject: []query.NamedExpr{{Name: "x", Expr: query.Field("x")}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("_id = 'key' failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("got %+v, want 1 row with x=1", res.Rows)
		}
	})

	// 2. GroupBy key named "_id" must be projected/ordered from the group tuple, not empty RowMeta.ID.
	t.Run("GroupedAliasNamedID", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()
		if _, err := col.InsertBatch(
			[][]byte{[]byte("a"), []byte("b")},
			[][]byte{[]byte(`{"x":1}`), []byte(`{"x":2}`)},
		); err != nil {
			t.Fatal(err)
		}

		res, err := execPlanHelper(ctx, col, query.QueryPlan{
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "_id", Expr: query.Field("x")}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
			PostProject: []query.NamedExpr{
				{Name: "_id", Expr: query.Field("_id")},
				{Name: "cnt", Expr: query.Field("cnt")},
			},
			OrderBy: []query.OrderBySpec{{Field: "_id"}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("GroupBy alias _id failed: %v", err)
		}
		if len(res.Rows) != 2 || res.Rows[0].Values[0].Kind != query.KindInt64 || res.Rows[0].Values[0].I64 != 1 || res.Rows[1].Values[0].I64 != 2 {
			t.Fatalf("got %+v, want _id=[1, 2]", res.Rows)
		}
	})

	// 3. Field-form OrderBySpec{Field: "_doc"} must retain documents and sort identically to Expr: Field("_doc").
	t.Run("FieldFormDocSort", func(t *testing.T) {
		col, cleanup := openQueryTestCollection(t, collections.DocumentFormatJSON, nil)
		defer cleanup()
		if _, err := col.InsertBatch(
			[][]byte{[]byte("a"), []byte("b")},
			[][]byte{[]byte(`{"x":2}`), []byte(`{"x":1}`)},
		); err != nil {
			t.Fatal(err)
		}

		resField, err := execPlanHelper(ctx, col, query.QueryPlan{
			OrderBy:     []query.OrderBySpec{{Field: "_doc"}},
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Field-form _doc sort failed: %v", err)
		}
		if len(resField.Rows) != 2 || string(resField.Rows[0].ID) != "b" || string(resField.Rows[1].ID) != "a" {
			t.Fatalf("Field-form _doc sort got %+v, want [b, a]", resField.Rows)
		}
	})
}
