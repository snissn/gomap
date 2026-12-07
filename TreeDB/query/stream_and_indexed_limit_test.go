package query_test

import (
	"context"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestQueryStreamAndIndexedOrderByPKLimitEarlyStop(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	schema := &collections.RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: collections.RowColInt64},
			{Name: "payload", Type: collections.RowColBytes},
		},
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "items",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema:      schema,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.CreateIndex(collections.IndexDefinition{
		Name:      "idx_bucket",
		Field:     "bucket",
		ValueType: collections.IndexValueBSONOrderedV2,
	}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}

	// Insert 400 rows across 2 buckets (200 rows in bucket 0, 200 in bucket 1).
	ids := make([][]byte, 400)
	rows := make([][]collections.RowValue, 400)
	for i := 0; i < 400; i++ {
		idBytes, err := collections.EncodeRowPrimaryKeyID(schema.Columns[0], collections.RowInt64(int64(i)))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID: %v", err)
		}
		ids[i] = idBytes
		rows[i] = []collections.RowValue{
			collections.RowInt64(int64(i)),
			collections.RowInt64(int64(i % 2)),
			collections.RowBytes([]byte("payload-bytes")),
		}
	}
	if _, err := col.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	ctx := context.Background()
	proj := []query.NamedExpr{
		{Name: "id", Expr: query.Field("id")},
		{Name: "bucket", Expr: query.Field("bucket")},
		{Name: "payload", Expr: query.Field("payload")},
	}

	// 1. Secondary index query with ORDER BY id ASC LIMIT 16 must early-stop at 16 primary docs
	// and match Execute() vs Stream() identically.
	secPlan := query.QueryPlan{
		PostProject: proj,
		Filter:      query.Eq(query.Field("bucket"), query.Lit(query.Int64Value(0))),
		OrderBy:     []query.OrderBySpec{{Expr: query.Field("id"), Desc: false}},
		Limit:       16,
	}
	cpSec, err := query.Compile(col, mgr, secPlan, query.QueryOptions{OmitRowID: true})
	if err != nil {
		t.Fatalf("Compile secondary: %v", err)
	}
	if cpSec.Explain().Route != query.RouteIndexedRowScan {
		t.Fatalf("secondary route = %s, want %s", cpSec.Explain().Route, query.RouteIndexedRowScan)
	}
	execRes, err := cpSec.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute secondary: %v", err)
	}
	if len(execRes.Rows) != 16 {
		t.Fatalf("Execute secondary rows = %d, want 16", len(execRes.Rows))
	}
	if execRes.Stats.PrimaryDocsRead != 16 {
		t.Fatalf("PrimaryDocsRead = %d, want 16 (early-stop on ORDER BY id ASC LIMIT 16)", execRes.Stats.PrimaryDocsRead)
	}
	for i, r := range execRes.Rows {
		wantID := int64(i * 2)
		if r.Values[0].I64 != wantID || r.Values[1].I64 != 0 || string(r.Values[2].Bytes) != "payload-bytes" {
			t.Fatalf("exec row[%d] = %+v, want id=%d", i, r.Values, wantID)
		}
	}

	var streamedIDs []int64
	streamStats, err := cpSec.Stream(ctx, func(vals []query.Value) error {
		streamedIDs = append(streamedIDs, vals[0].I64)
		return nil
	})
	if err != nil {
		t.Fatalf("Stream secondary: %v", err)
	}
	if streamStats.PrimaryDocsRead != 16 || len(streamedIDs) != 16 {
		t.Fatalf("Stream secondary stats=%+v len=%d, want 16", streamStats, len(streamedIDs))
	}
	for i, id := range streamedIDs {
		if id != int64(i*2) {
			t.Fatalf("streamedIDs[%d] = %d, want %d", i, id, i*2)
		}
	}

	// 2. ORDER BY id DESC LIMIT 5 must NOT early-stop in ascending order; must return 398, 396, 394, 392, 390.
	secDescPlan := secPlan
	secDescPlan.OrderBy = []query.OrderBySpec{{Expr: query.Field("id"), Desc: true}}
	secDescPlan.Limit = 5
	cpDesc, err := query.Compile(col, mgr, secDescPlan, query.QueryOptions{})
	if err != nil {
		t.Fatalf("Compile secondary DESC: %v", err)
	}
	descRes, err := cpDesc.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute secondary DESC: %v", err)
	}
	if len(descRes.Rows) != 5 || descRes.Rows[0].Values[0].I64 != 398 || descRes.Rows[4].Values[0].I64 != 390 {
		t.Fatalf("DESC rows = %+v, want [398..390]", descRes.Rows)
	}

	// 3. RoutePrimaryKeyRange Stream() vs Execute() parity across 128 rows.
	lo, _ := collections.EncodeRowPrimaryKeyID(schema.Columns[0], collections.RowInt64(100))
	hi, _ := collections.EncodeRowPrimaryKeyID(schema.Columns[0], collections.RowInt64(228))
	pkPlan := query.QueryPlan{
		PostProject: proj,
		Filter: query.And(
			query.Gte(query.Field("_id"), query.Lit(query.StringValue(string(lo)))),
			query.Lt(query.Field("_id"), query.Lit(query.StringValue(string(hi)))),
		),
		OrderBy: []query.OrderBySpec{{Expr: query.Field("_id"), Desc: false}},
	}
	cpPK, err := query.Compile(col, mgr, pkPlan, query.QueryOptions{OmitRowID: true})
	if err != nil {
		t.Fatalf("Compile pk range: %v", err)
	}
	if cpPK.Explain().Route != query.RoutePrimaryKeyRange {
		t.Fatalf("pk range route = %s, want %s", cpPK.Explain().Route, query.RoutePrimaryKeyRange)
	}
	pkExec, err := cpPK.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute pk range: %v", err)
	}
	if len(pkExec.Rows) != 128 {
		t.Fatalf("pk range rows = %d, want 128", len(pkExec.Rows))
	}
	var pkStreamed int
	if _, err := cpPK.Stream(ctx, func(vals []query.Value) error {
		wantID := int64(100 + pkStreamed)
		if vals[0].I64 != wantID || vals[1].I64 != wantID%2 || string(vals[2].Bytes) != "payload-bytes" {
			t.Fatalf("pk stream row %d = %+v, want id=%d", pkStreamed, vals, wantID)
		}
		pkStreamed++
		return nil
	}); err != nil {
		t.Fatalf("Stream pk range: %v", err)
	}
	if pkStreamed != 128 {
		t.Fatalf("pkStreamed = %d, want 128", pkStreamed)
	}

	// 4. Shadowed PostProject alias (-id AS _id) and PreProject alias (-id AS id)
	// must NOT treat ORDER BY as satisfied by physical _id ascending order.
	negID := query.Neg(query.Field("id"))
	shadowPostPlan := query.QueryPlan{
		PostProject: []query.NamedExpr{
			{Name: "_id", Expr: negID},
			{Name: "id", Expr: query.Field("id")},
		},
		Filter:  query.Eq(query.Field("bucket"), query.Lit(query.Int64Value(0))),
		OrderBy: []query.OrderBySpec{{Field: "_id", Desc: false}},
		Limit:   3,
	}
	cpShadowPost, err := query.Compile(col, mgr, shadowPostPlan, query.QueryOptions{})
	if err != nil {
		t.Fatalf("Compile shadowed PostProject: %v", err)
	}
	resShadowPost, err := cpShadowPost.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute shadowed PostProject: %v", err)
	}
	if len(resShadowPost.Rows) != 3 || resShadowPost.Rows[0].Values[0].I64 != -398 || resShadowPost.Rows[1].Values[0].I64 != -396 || resShadowPost.Rows[2].Values[0].I64 != -394 {
		t.Fatalf("shadowed PostProject rows = %+v, want [-398, -396, -394]", resShadowPost.Rows)
	}

	shadowPrePlan := query.QueryPlan{
		PreProject: []query.NamedExpr{
			{Name: "id", Expr: negID},
		},
		PostProject: []query.NamedExpr{
			{Name: "id", Expr: query.Field("id")},
		},
		Filter:  query.Eq(query.Field("bucket"), query.Lit(query.Int64Value(0))),
		OrderBy: []query.OrderBySpec{{Expr: query.Field("id"), Desc: false}},
		Limit:   3,
	}
	cpShadowPre, err := query.Compile(col, mgr, shadowPrePlan, query.QueryOptions{})
	if err != nil {
		t.Fatalf("Compile shadowed PreProject: %v", err)
	}
	resShadowPre, err := cpShadowPre.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute shadowed PreProject: %v", err)
	}
	if len(resShadowPre.Rows) != 3 || resShadowPre.Rows[0].Values[0].I64 != -398 || resShadowPre.Rows[1].Values[0].I64 != -396 || resShadowPre.Rows[2].Values[0].I64 != -394 {
		t.Fatalf("shadowed PreProject rows = %+v, want [-398, -396, -394]", resShadowPre.Rows)
	}

	// 5. Under NullSemanticsMongo, document field _id may differ from physical ID
	// order and must NOT trigger physical _id early-stop.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "mongo_items",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection mongo_items: %v", err)
	}
	mongoCol, err := mgr.OpenCollection("mongo_items")
	if err != nil {
		t.Fatalf("OpenCollection mongo_items: %v", err)
	}
	if _, err := mongoCol.CreateIndex(collections.IndexDefinition{
		Name:      "idx_bucket",
		Field:     "bucket",
		ValueType: collections.IndexValueBSONOrderedV2,
	}); err != nil {
		t.Fatalf("CreateIndex mongo_items: %v", err)
	}
	if _, err := mongoCol.InsertBatch(
		[][]byte{[]byte("a"), []byte("b")},
		[][]byte{[]byte(`{"_id":2,"bucket":0}`), []byte(`{"_id":1,"bucket":0}`)},
	); err != nil {
		t.Fatalf("InsertBatch mongo_items: %v", err)
	}
	mongoPlan := query.QueryPlan{
		PostProject: []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		Filter:      query.Eq(query.Field("bucket"), query.Lit(query.Int64Value(0))),
		OrderBy:     []query.OrderBySpec{{Field: "_id", Desc: false}},
		Limit:       1,
	}
	cpMongo, err := query.Compile(mongoCol, mgr, mongoPlan, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
	if err != nil {
		t.Fatalf("Compile mongo_items: %v", err)
	}
	resMongo, err := cpMongo.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute mongo_items: %v", err)
	}
	if len(resMongo.Rows) != 1 || resMongo.Rows[0].Values[0].I64 != 1 {
		t.Fatalf("mongo_items ORDER BY _id ASC LIMIT 1 = %+v, want [_id=1]", resMongo.Rows)
	}
}
