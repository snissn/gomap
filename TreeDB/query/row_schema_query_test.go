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
	if cp.Explain().Route == query.RouteCoveringIndex {
		t.Fatalf("expected non-covering route for RowColBytes DISTINCT, got %s", cp.Explain().Route)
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
