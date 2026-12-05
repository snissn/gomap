package query_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestEngineRowQuerySelectAndGroupBy(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: collections.RowColInt64},
			{Name: "payload", Type: collections.RowColBytes},
		},
	}
	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "qrows",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_bucket", Field: "bucket", ValueType: collections.IndexValueInt64},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("qrows")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	p0 := []byte{0x00, 0x01, 0xff, 0xfe}
	p1 := []byte{0xaa, 0xbb, 0xcc}
	p2 := []byte{0x10, 0x20, 0x30, 0x40, 0x50}

	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("r1"), []byte("r2"), []byte("r3")},
		[][]collections.RowValue{
			{{Int64: 100}, {Int64: 1}, {Bytes: p0}},
			{{Int64: 200}, {Int64: 2}, {Bytes: p1}},
			{{Int64: 300}, {Int64: 2}, {Bytes: p2}},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	ctx := context.Background()

	// SELECT id, bucket, payload WHERE bucket >= 2 ORDER BY id ASC
	plan := query.QueryPlan{
		CollectionName: "qrows",
		Filter:         query.Gte(query.Field("bucket"), query.Lit(query.Int64Value(2))),
		PostProject: []query.NamedExpr{
			{Name: "id", Expr: query.Field("id")},
			{Name: "bucket", Expr: query.Field("bucket")},
			{Name: "payload", Expr: query.Field("payload")},
		},
		OrderBy: []query.OrderBySpec{{Field: "id", Desc: false}},
	}
	cp, err := query.Compile(col, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile SELECT: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute SELECT: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("SELECT rows=%d, want 2", len(res.Rows))
	}
	if res.Rows[0].Values[0].Kind != query.KindInt64 || res.Rows[0].Values[0].I64 != 200 ||
		res.Rows[0].Values[1].Kind != query.KindInt64 || res.Rows[0].Values[1].I64 != 2 ||
		res.Rows[0].Values[2].Kind != query.KindBytes || !bytes.Equal(res.Rows[0].Values[2].Bytes, p1) {
		t.Fatalf("row 0 mismatch: %+v", res.Rows[0].Values)
	}
	if res.Rows[1].Values[0].Kind != query.KindInt64 || res.Rows[1].Values[0].I64 != 300 ||
		res.Rows[1].Values[2].Kind != query.KindBytes || !bytes.Equal(res.Rows[1].Values[2].Bytes, p2) {
		t.Fatalf("row 1 mismatch: %+v", res.Rows[1].Values)
	}

	// GROUP BY bucket -> COUNT(*), SUM(id)
	gbPlan := query.QueryPlan{
		CollectionName: "qrows",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "bucket", Expr: query.Field("bucket")}},
			Aggs: []query.AggSpec{
				{Name: "cnt", Op: query.AggCountStar},
				{Name: "sum_id", Op: query.AggSum, Expr: query.Field("id")},
			},
		},
		OrderBy: []query.OrderBySpec{{Field: "bucket", Desc: false}},
	}
	cpGB, err := query.Compile(col, mgr, gbPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile GROUP BY: %v", err)
	}
	resGB, err := cpGB.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute GROUP BY: %v", err)
	}
	if len(resGB.Rows) != 2 {
		t.Fatalf("GROUP BY rows=%d, want 2", len(resGB.Rows))
	}
	// bucket=1 -> cnt=1, sum=100; bucket=2 -> cnt=2, sum=500
	if resGB.Rows[0].Values[0].I64 != 1 || resGB.Rows[0].Values[1].I64 != 1 || resGB.Rows[0].Values[2].I64 != 100 {
		t.Fatalf("GROUP BY row 0 mismatch: %+v", resGB.Rows[0].Values)
	}
	if resGB.Rows[1].Values[0].I64 != 2 || resGB.Rows[1].Values[1].I64 != 2 || resGB.Rows[1].Values[2].I64 != 500 {
		t.Fatalf("GROUP BY row 1 mismatch: %+v", resGB.Rows[1].Values)
	}
}

func TestEngineRowBytesCoveringDistinctMatchesScan(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "bin", Type: collections.RowColBytes, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "row_bytes_cov",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_bin", Field: "bin", ValueType: collections.IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("row_bytes_cov")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]collections.RowValue{
			{collections.RowBytes([]byte("abc"))},
			{collections.RowBytes([]byte("abc"))},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "row_bytes_cov",
		Distinct:       true,
		PostProject: []query.NamedExpr{
			{Name: "bin", Expr: query.Field("bin")},
		},
	}, query.QueryOptions{Workers: 1})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if cp.Explain().Route != query.RouteCoveringIndex {
		t.Fatalf("expected RouteCoveringIndex for RowColBytes DISTINCT with native binary tag, got %s", cp.Explain().Route)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindBytes || string(res.Rows[0].Values[0].Bytes) != "abc" {
		t.Fatalf("DISTINCT bin = %+v, want single KindBytes(\"abc\")", res.Rows)
	}

	// COUNT(*) over RowColBytes index remains eligible for covering index.
	cpCount, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "row_bytes_cov",
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, query.QueryOptions{Workers: 1})
	if err != nil {
		t.Fatalf("Compile count: %v", err)
	}
	if cpCount.Explain().Route != query.RouteCoveringIndex {
		t.Fatalf("expected RouteCoveringIndex for COUNT(*), got %s", cpCount.Explain().Route)
	}
	resCount, err := cpCount.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute count: %v", err)
	}
	if len(resCount.Rows) != 1 || resCount.Rows[0].Values[0].I64 != 2 {
		t.Fatalf("COUNT(*) = %+v, want 2", resCount.Rows)
	}
}

func TestEngineRowBytesIndexPredicatesDoNotMatchStrings(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "status", Type: collections.RowColString, Nullable: false},
			{Name: "bin", Type: collections.RowColBytes, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "row_bytes_pred",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_bin", Field: "bin", ValueType: collections.IndexValueBSONOrderedV2},
			{
				Name:      "idx_status_bin",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "status", Direction: collections.IndexDirectionAscending},
					{Field: "bin", Direction: collections.IndexDirectionAscending},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("row_bytes_pred")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("r1")},
		[][]collections.RowValue{
			{collections.RowString("ok"), collections.RowBytes([]byte("abc"))},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	// 1. String equality against base64("abc")="YWJj" must NOT match RowColBytes.
	for _, tc := range []struct {
		name   string
		filter *query.Expr
	}{
		{name: "eq_string", filter: query.Eq(query.Field("bin"), query.Lit(query.StringValue("YWJj")))},
		{name: "in_string", filter: query.In(query.Field("bin"), query.StringValue("YWJj"))},
		{name: "range_string", filter: query.And(
			query.Gte(query.Field("bin"), query.Lit(query.StringValue("YWJa"))),
			query.Lte(query.Field("bin"), query.Lit(query.StringValue("YWJk"))),
		)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp, err := query.Compile(col, mgr, query.QueryPlan{
				CollectionName: "row_bytes_pred",
				Filter:         tc.filter,
				PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
			}, query.QueryOptions{Workers: 1})
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			// Binary tag 0x50 is distinct from String tag 0x30; indexed or scan must return 0 rows.
			res, err := cp.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 0 {
				t.Fatalf("expected 0 rows for string predicate against RowColBytes, got %d", len(res.Rows))
			}
		})
	}

	// 2. Filtered COUNT(*) with string equality on RowColBytes must decline covering index and return 0.
	cpCnt, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "row_bytes_pred",
		Filter:         query.Eq(query.Field("bin"), query.Lit(query.StringValue("YWJj"))),
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, query.QueryOptions{Workers: 1})
	if err != nil {
		t.Fatalf("Compile filtered count: %v", err)
	}
	// Binary tag 0x50 does not match String tag 0x30 even via covering index.
	resCnt, err := cpCnt.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute filtered count: %v", err)
	}
	if len(resCnt.Rows) != 1 || resCnt.Rows[0].Values[0].I64 != 0 {
		t.Fatalf("filtered COUNT(*) = %+v, want 0", resCnt.Rows)
	}

	// 3. Compound index (status, bin): status="ok" still uses indexed_row_scan while bin="YWJj" stays residual.
	cpCompound, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "row_bytes_pred",
		Filter: query.And(
			query.Eq(query.Field("status"), query.Lit(query.StringValue("ok"))),
			query.Eq(query.Field("bin"), query.Lit(query.StringValue("YWJj"))),
		),
		PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
	}, query.QueryOptions{Workers: 1})
	if err != nil {
		t.Fatalf("Compile compound: %v", err)
	}
	if cpCompound.Explain().Route != query.RouteIndexedRowScan {
		t.Fatalf("expected RouteIndexedRowScan for leading status predicate, got %+v", cpCompound.Explain())
	}
	resCompound, err := cpCompound.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute compound: %v", err)
	}
	if len(resCompound.Rows) != 0 {
		t.Fatalf("expected 0 rows for compound status+bin(string), got %d", len(resCompound.Rows))
	}

	// 4. Bytes literal equality still matches the row.
	cpBytes, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "row_bytes_pred",
		Filter:         query.Eq(query.Field("bin"), query.Lit(query.BytesValue([]byte("abc")))),
		PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
	}, query.QueryOptions{Workers: 1})
	if err != nil {
		t.Fatalf("Compile bytes: %v", err)
	}
	resBytes, err := cpBytes.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute bytes: %v", err)
	}
	if len(resBytes.Rows) != 1 || resBytes.Rows[0].Values[0].AsString() != "r1" {
		t.Fatalf("bytes filter rows = %+v, want [r1]", resBytes.Rows)
	}

	// 5. Lookup join with local string "YWJj" against foreign indexed RowColBytes must NOT match.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "local_keys"}); err != nil {
		t.Fatalf("CreateCollection local_keys: %v", err)
	}
	localCol, err := mgr.OpenCollection("local_keys")
	if err != nil {
		t.Fatalf("OpenCollection local_keys: %v", err)
	}
	if _, err := localCol.InsertBatch([][]byte{[]byte("l1")}, [][]byte{[]byte(`{"k":"YWJj"}`)}); err != nil {
		t.Fatalf("InsertBatch local_keys: %v", err)
	}
	cpJoin, err := query.Compile(localCol, mgr, query.QueryPlan{
		CollectionName: "local_keys",
		Lookup: &query.LookupSpec{
			ForeignCollection: "row_bytes_pred",
			LocalField:        "k",
			ForeignField:      "bin",
			As:                "matches",
		},
		PostProject: []query.NamedExpr{
			{Name: "matches", Expr: query.Field("matches")},
		},
	}, query.QueryOptions{Workers: 1})
	if err != nil {
		t.Fatalf("Compile lookup: %v", err)
	}
	resJoin, err := cpJoin.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute lookup: %v", err)
	}
	if len(resJoin.Rows) != 1 || len(resJoin.Rows[0].Values[0].Elems) != 0 {
		t.Fatalf("lookup join string vs RowColBytes = %+v, want empty matches", resJoin.Rows)
	}
}

func TestEngineRowUint64ProjectedFloatPredicateParity(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "status", Type: collections.RowColString, Nullable: false},
			{Name: "u", Type: collections.RowColUint64, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "row_u64_unindexed",
		Options: opts,
	}); err != nil {
		t.Fatalf("CreateCollection unindexed: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "row_u64_indexed",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_u", Field: "u", ValueType: collections.IndexValueBSONOrderedV2},
			{
				Name:      "idx_status_u",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "status", Direction: collections.IndexDirectionAscending},
					{Field: "u", Direction: collections.IndexDirectionAscending},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection indexed: %v", err)
	}

	uCol, err := mgr.OpenCollection("row_u64_unindexed")
	if err != nil {
		t.Fatalf("OpenCollection unindexed: %v", err)
	}
	iCol, err := mgr.OpenCollection("row_u64_indexed")
	if err != nil {
		t.Fatalf("OpenCollection indexed: %v", err)
	}

	ids := [][]byte{[]byte("r1"), []byte("r2")}
	rows := [][]collections.RowValue{
		{collections.RowString("ok"), collections.RowUint64(9223372036854775809)},
		{collections.RowString("ok"), collections.RowUint64(42)},
	}
	if _, err := uCol.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch unindexed: %v", err)
	}
	if _, err := iCol.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch indexed: %v", err)
	}

	rounded := float64(uint64(9223372036854775809)) // 9223372036854775808.0
	for _, tc := range []struct {
		name    string
		filter  *query.Expr
		wantIDs []string
	}{
		{
			name:    "eq_rounded_float64",
			filter:  query.Eq(query.Field("u"), query.Lit(query.Float64Value(rounded))),
			wantIDs: nil,
		},
		{
			name:    "eq_exact_uint64",
			filter:  query.Eq(query.Field("u"), query.Lit(query.Uint64Value(9223372036854775809))),
			wantIDs: []string{"r1"},
		},
		{
			name:    "in_rounded_float64",
			filter:  query.In(query.Field("u"), query.Float64Value(rounded)),
			wantIDs: nil,
		},
		{
			name:    "lte_rounded_float64",
			filter:  query.Lte(query.Field("u"), query.Lit(query.Float64Value(rounded))),
			wantIDs: []string{"r2"},
		},
		{
			name: "compound_status_and_rounded_float64",
			filter: query.And(
				query.Eq(query.Field("status"), query.Lit(query.StringValue("ok"))),
				query.Eq(query.Field("u"), query.Lit(query.Float64Value(rounded))),
			),
			wantIDs: nil,
		},
		{
			name:    "exact_int64_fast_path",
			filter:  query.Eq(query.Field("u"), query.Lit(query.Int64Value(42))),
			wantIDs: []string{"r2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := query.QueryPlan{
				Filter:      tc.filter,
				PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
				OrderBy:     []query.OrderBySpec{{Field: "id"}},
			}
			planU := plan
			planU.CollectionName = "row_u64_unindexed"
			cpU, err := query.Compile(uCol, mgr, planU, query.QueryOptions{Workers: 1})
			if err != nil {
				t.Fatalf("Compile unindexed: %v", err)
			}
			resU, err := cpU.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute unindexed: %v", err)
			}

			planI := plan
			planI.CollectionName = "row_u64_indexed"
			cpI, err := query.Compile(iCol, mgr, planI, query.QueryOptions{Workers: 1})
			if err != nil {
				t.Fatalf("Compile indexed: %v", err)
			}
			resI, err := cpI.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute indexed: %v", err)
			}
			if (tc.name == "exact_int64_fast_path" || tc.name == "eq_exact_uint64") && cpI.Explain().Route != query.RouteIndexedRowScan {
				t.Fatalf("expected RouteIndexedRowScan for %s, got %+v", tc.name, cpI.Explain())
			}
			if tc.name == "compound_status_and_rounded_float64" && cpI.Explain().Route != query.RouteIndexedRowScan {
				t.Fatalf("expected RouteIndexedRowScan for leading status predicate, got %+v", cpI.Explain())
			}
			if len(resU.Rows) != len(tc.wantIDs) || len(resI.Rows) != len(tc.wantIDs) {
				t.Fatalf("row count mismatch: unindexed=%d indexed=%d want=%d", len(resU.Rows), len(resI.Rows), len(tc.wantIDs))
			}
			for i, want := range tc.wantIDs {
				if resU.Rows[i].Values[0].AsString() != want || resI.Rows[i].Values[0].AsString() != want {
					t.Fatalf("row %d mismatch: unindexed=%q indexed=%q want=%q", i, resU.Rows[i].Values[0].AsString(), resI.Rows[i].Values[0].AsString(), want)
				}
			}
		})
	}

	// Filtered COUNT(*) with rounded float64 must NOT match uint64(2^63+1) (=0).
	cpCnt, err := query.Compile(iCol, mgr, query.QueryPlan{
		CollectionName: "row_u64_indexed",
		Filter:         query.Eq(query.Field("u"), query.Lit(query.Float64Value(rounded))),
		GroupBy:        &query.GroupBySpec{Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}}},
	}, query.QueryOptions{Workers: 1})
	if err != nil {
		t.Fatalf("Compile count: %v", err)
	}
	resCnt, err := cpCnt.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute count: %v", err)
	}
	if len(resCnt.Rows) != 1 || resCnt.Rows[0].Values[0].I64 != 0 {
		t.Fatalf("filtered COUNT(*) = %+v, want 0", resCnt.Rows)
	}

	// Lookup join with rounded float64 local key (2^63) must NOT match foreign uint64(2^63+1).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "local_f64_keys"}); err != nil {
		t.Fatalf("CreateCollection local_f64_keys: %v", err)
	}
	localCol, err := mgr.OpenCollection("local_f64_keys")
	if err != nil {
		t.Fatalf("OpenCollection local_f64_keys: %v", err)
	}
	if _, err := localCol.InsertBatch([][]byte{[]byte("l1")}, [][]byte{[]byte(`{"k":9223372036854775808.0}`)}); err != nil {
		t.Fatalf("InsertBatch local_f64_keys: %v", err)
	}
	cpJoin, err := query.Compile(localCol, mgr, query.QueryPlan{
		CollectionName: "local_f64_keys",
		Lookup: &query.LookupSpec{
			ForeignCollection: "row_u64_indexed",
			LocalField:        "k",
			ForeignField:      "u",
			As:                "matches",
		},
		PostProject: []query.NamedExpr{{Name: "matches", Expr: query.Field("matches")}},
	}, query.QueryOptions{Workers: 1})
	if err != nil {
		t.Fatalf("Compile join: %v", err)
	}
	resJoin, err := cpJoin.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute join: %v", err)
	}
	if len(resJoin.Rows) != 1 || len(resJoin.Rows[0].Values[0].Elems) != 0 {
		t.Fatalf("lookup join rounded float64 vs uint64 = %+v, want 0 matches", resJoin.Rows)
	}
}

func TestEngineRowLegacyStringAndDoubleIndexRetainTypeAwareResidual(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "bin", Type: collections.RowColBytes, Nullable: false},
			{Name: "big", Type: collections.RowColInt64, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "row_legacy_idx",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_bin_str", Field: "bin", ValueType: collections.IndexValueString},
			{Name: "idx_big_dbl", Field: "big", ValueType: collections.IndexValueDouble},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("row_legacy_idx")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("r1")},
		[][]collections.RowValue{
			{collections.RowBytes([]byte("abc")), collections.RowInt64((1 << 53) + 1)},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	// 1. String equality against IndexValueString on RowColBytes must return 0 rows
	// (residual rejects KindBytes("abc") == KindString("abc")), including with LIMIT.
	for _, filter := range []*query.Expr{
		query.Eq(query.Field("bin"), query.Lit(query.StringValue("abc"))),
		query.In(query.Field("bin"), query.StringValue("abc")),
	} {
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "row_legacy_idx",
			Filter:         filter,
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
			Limit:          1,
		}, query.QueryOptions{Workers: 1})
		if err != nil {
			t.Fatalf("Compile bin: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute bin: %v", err)
		}
		if len(res.Rows) != 0 {
			t.Fatalf("expected 0 rows for StringValue(abc) against RowColBytes IndexValueString, got %d", len(res.Rows))
		}
	}

	// 2. Float64/Int64 equality at 2^53 against IndexValueDouble storing int64(2^53+1)
	// must return 0 rows (residual rejects 9007199254740993 == 9007199254740992).
	for _, lit := range []query.Value{
		query.Float64Value(float64(int64(1 << 53))),
		query.Int64Value(1 << 53),
	} {
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "row_legacy_idx",
			Filter:         query.Eq(query.Field("big"), query.Lit(lit)),
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}},
		}, query.QueryOptions{Workers: 1})
		if err != nil {
			t.Fatalf("Compile big: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute big: %v", err)
		}
		if len(res.Rows) != 0 {
			t.Fatalf("expected 0 rows for %v against int64(2^53+1) in IndexValueDouble, got %d", lit, len(res.Rows))
		}
	}
}
