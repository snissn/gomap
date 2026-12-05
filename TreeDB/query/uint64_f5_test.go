package query_test

import (
	"context"
	"math"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestUint64ComparisonsAndHashExact(t *testing.T) {
	u1 := query.Uint64Value(uint64(math.MaxInt64) + 1) // 2^63
	u2 := query.Uint64Value(uint64(math.MaxInt64) + 2) // 2^63 + 1
	u3 := query.Uint64Value(uint64(math.MaxInt64) + 3) // 2^63 + 2
	uMax := query.Uint64Value(math.MaxUint64)
	f2p63 := query.Float64Value(float64(uint64(1) << 63))
	f2p64 := query.Float64Value(float64(math.MaxUint64)) // rounds to 2^64

	// 2^63+1 != 2^63+2 and 2^63+1 < 2^63+2
	if cmp, ok := query.CompareValues(u2, u3, query.NullSemanticsSQL); !ok || cmp != -1 {
		t.Fatalf("CompareValues(2^63+1, 2^63+2) = (%d, %v), want (-1, true)", cmp, ok)
	}
	// uint64(2^63+1) > float64(2^63)
	if cmp, ok := query.CompareValues(u2, f2p63, query.NullSemanticsSQL); !ok || cmp != 1 {
		t.Fatalf("CompareValues(uint64(2^63+1), float64(2^63)) = (%d, %v), want (1, true)", cmp, ok)
	}
	if cmp, ok := query.CompareValues(f2p63, u2, query.NullSemanticsSQL); !ok || cmp != -1 {
		t.Fatalf("CompareValues(float64(2^63), uint64(2^63+1)) = (%d, %v), want (-1, true)", cmp, ok)
	}
	// uint64(2^63) == float64(2^63) and identical hash
	if cmp, ok := query.CompareValues(u1, f2p63, query.NullSemanticsSQL); !ok || cmp != 0 {
		t.Fatalf("CompareValues(uint64(2^63), float64(2^63)) = (%d, %v), want (0, true)", cmp, ok)
	}
	if query.HashValue(u1) != query.HashValue(f2p63) {
		t.Fatalf("HashValue(uint64(2^63)) != HashValue(float64(2^63))")
	}
	// uint64(MaxUint64) < float64(2^64)
	if cmp, ok := query.CompareValues(uMax, f2p64, query.NullSemanticsSQL); !ok || cmp != -1 {
		t.Fatalf("CompareValues(MaxUint64, float64(2^64)) = (%d, %v), want (-1, true)", cmp, ok)
	}
	// int64(-1) < uint64(5)
	if cmp, ok := query.CompareValues(query.Int64Value(-1), query.Uint64Value(5), query.NullSemanticsSQL); !ok || cmp != -1 {
		t.Fatalf("CompareValues(int64(-1), uint64(5)) = (%d, %v), want (-1, true)", cmp, ok)
	}
	if cmp, ok := query.CompareValues(query.Uint64Value(5), query.Int64Value(-1), query.NullSemanticsSQL); !ok || cmp != 1 {
		t.Fatalf("CompareValues(uint64(5), int64(-1)) = (%d, %v), want (1, true)", cmp, ok)
	}
	// int64(5) == uint64(5) and identical hash
	if cmp, ok := query.CompareValues(query.Int64Value(5), query.Uint64Value(5), query.NullSemanticsSQL); !ok || cmp != 0 {
		t.Fatalf("CompareValues(int64(5), uint64(5)) = (%d, %v), want (0, true)", cmp, ok)
	}
	if query.HashValue(query.Int64Value(5)) != query.HashValue(query.Uint64Value(5)) {
		t.Fatalf("HashValue(int64(5)) != HashValue(uint64(5))")
	}
	// int64(MaxInt64) < uint64(MaxInt64+1)
	if cmp, ok := query.CompareValues(query.Int64Value(math.MaxInt64), u1, query.NullSemanticsSQL); !ok || cmp != -1 {
		t.Fatalf("CompareValues(MaxInt64, 2^63) = (%d, %v), want (-1, true)", cmp, ok)
	}
}

func TestUint64RowSchemaFilterGroupByAndIndexPushdown(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "u", Type: collections.RowColUint64, Nullable: false},
			{Name: "grp", Type: collections.RowColString, Nullable: false},
		},
	}
	opts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "u64_unindexed",
		Options: opts,
	}); err != nil {
		t.Fatalf("CreateCollection unindexed: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "u64_indexed",
		Options: opts,
		Indexes: []collections.IndexDefinition{
			{Name: "idx_u", Field: "u", ValueType: collections.IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection indexed: %v", err)
	}

	uCol, err := mgr.OpenCollection("u64_unindexed")
	if err != nil {
		t.Fatalf("OpenCollection unindexed: %v", err)
	}
	iCol, err := mgr.OpenCollection("u64_indexed")
	if err != nil {
		t.Fatalf("OpenCollection indexed: %v", err)
	}

	vSmall := uint64(5)
	v2p63Plus1 := (uint64(1) << 63) + 1
	v2p63Plus2 := (uint64(1) << 63) + 2
	vMax := uint64(math.MaxUint64)

	ids := [][]byte{[]byte("r1"), []byte("r2"), []byte("r3"), []byte("r4")}
	rows := [][]collections.RowValue{
		{collections.RowUint64(vSmall), collections.RowString("a")},
		{collections.RowUint64(v2p63Plus1), collections.RowString("a")},
		{collections.RowUint64(v2p63Plus2), collections.RowString("a")},
		{collections.RowUint64(vMax), collections.RowString("b")},
	}
	if _, err := uCol.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch unindexed: %v", err)
	}
	if _, err := iCol.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch indexed: %v", err)
	}

	execPlan := func(col *collections.Collection, colName string, p query.QueryPlan) *query.QueryResult {
		t.Helper()
		p.CollectionName = colName
		cp, err := query.Compile(col, mgr, p, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile(%s): %v", colName, err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute(%s): %v", colName, err)
		}
		return res
	}

	// 1. Exact equality on 2^63+1 must NOT match 2^63+2 and must push down to BSONOrderedV2 index.
	eqPlan := query.QueryPlan{
		Filter:      query.Eq(query.Field("u"), query.Lit(query.Uint64Value(v2p63Plus1))),
		PostProject: []query.NamedExpr{{Name: "u", Expr: query.Field("u")}},
	}
	uRes := execPlan(uCol, "u64_unindexed", eqPlan)
	iRes := execPlan(iCol, "u64_indexed", eqPlan)
	if len(uRes.Rows) != 1 || uRes.Rows[0].Values[0].Kind != query.KindUint64 || uRes.Rows[0].Values[0].U64 != v2p63Plus1 {
		t.Fatalf("unindexed eq got %+v, want [Uint64(%d)]", uRes.Rows, v2p63Plus1)
	}
	if len(iRes.Rows) != 1 || iRes.Rows[0].Values[0].Kind != query.KindUint64 || iRes.Rows[0].Values[0].U64 != v2p63Plus1 {
		t.Fatalf("indexed eq got %+v, want [Uint64(%d)]", iRes.Rows, v2p63Plus1)
	}
	if iRes.Stats.Route != query.RouteIndexedRowScan && iRes.Stats.Route != query.RouteCoveringIndex {
		t.Fatalf("expected BSONOrderedV2 index pushdown for KindUint64 eq, got route %s", iRes.Stats.Route)
	}

	// 2. uint64(2^63+1) > float64(2^63): matches 3 rows (2^63+1, 2^63+2, MaxUint64).
	gtFloatPlan := query.QueryPlan{
		Filter: query.Gt(query.Field("u"), query.Lit(query.Float64Value(float64(uint64(1)<<63)))),
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}
	uGt := execPlan(uCol, "u64_unindexed", gtFloatPlan)
	iGt := execPlan(iCol, "u64_indexed", gtFloatPlan)
	if uGt.Rows[0].Values[0].I64 != 3 || iGt.Rows[0].Values[0].I64 != 3 {
		t.Fatalf("gt float64(2^63) count: unindexed=%v indexed=%v want=3", uGt.Rows[0].Values[0], iGt.Rows[0].Values[0])
	}

	// 3. MIN/MAX/SUM on uint64 > MaxInt64.
	minMaxPlan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "mn", Op: query.AggMin, Expr: query.Field("u")},
				{Name: "mx", Op: query.AggMax, Expr: query.Field("u")},
			},
		},
	}
	uMM := execPlan(uCol, "u64_unindexed", minMaxPlan)
	iMM := execPlan(iCol, "u64_indexed", minMaxPlan)
	for _, tc := range []struct {
		name string
		res  *query.QueryResult
	}{{"unindexed", uMM}, {"indexed", iMM}} {
		mn := tc.res.Rows[0].Values[0]
		mx := tc.res.Rows[0].Values[1]
		if mn.Kind != query.KindInt64 || mn.I64 != 5 {
			t.Fatalf("%s MIN = %+v, want Int64(5)", tc.name, mn)
		}
		if mx.Kind != query.KindUint64 || mx.U64 != vMax {
			t.Fatalf("%s MAX = %+v, want Uint64(%d)", tc.name, mx, vMax)
		}
	}

	// Exact SUM of 5 + (2^63+1) = 2^63+6 (fits in uint64, overflows int64).
	sumPlan := query.QueryPlan{
		Filter: query.Lte(query.Field("u"), query.Lit(query.Uint64Value(v2p63Plus1))),
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{{Name: "s", Op: query.AggSum, Expr: query.Field("u")}},
		},
	}
	uSum := execPlan(uCol, "u64_unindexed", sumPlan)
	iSum := execPlan(iCol, "u64_indexed", sumPlan)
	wantSum := vSmall + v2p63Plus1
	for _, tc := range []struct {
		name string
		res  *query.QueryResult
	}{{"unindexed", uSum}, {"indexed", iSum}} {
		got := tc.res.Rows[0].Values[0]
		if got.Kind != query.KindUint64 || got.U64 != wantSum {
			t.Fatalf("%s SUM = %+v, want Uint64(%d)", tc.name, got, wantSum)
		}
	}

	// 4. GROUP BY on u must keep 2^63+1 and 2^63+2 as distinct groups.
	gbPlan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "u", Expr: query.Field("u")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}
	uGB := execPlan(uCol, "u64_unindexed", gbPlan)
	if len(uGB.Rows) != 4 {
		t.Fatalf("GROUP BY u rows=%d, want 4 (2^63+1 and 2^63+2 must not collide)", len(uGB.Rows))
	}

	// 5. GROUP BY canonicalization of int64(5) vs uint64(5) in schemaless TD1D collection.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "u64_gb_canon",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection u64_gb_canon: %v", err)
	}
	cCol, err := mgr.OpenCollection("u64_gb_canon")
	if err != nil {
		t.Fatalf("OpenCollection u64_gb_canon: %v", err)
	}
	d1, err := collections.EncodeTemplateV1Document([]string{"k"}, []any{int64(5)})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document int64: %v", err)
	}
	d2, err := collections.EncodeTemplateV1Document([]string{"k"}, []any{uint64(5)})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document uint64: %v", err)
	}
	if _, err := cCol.Insert([]byte("k1"), d1); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	if _, err := cCol.Insert([]byte("k2"), d2); err != nil {
		t.Fatalf("Insert k2: %v", err)
	}
	canonGB := execPlan(cCol, "u64_gb_canon", query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "k", Expr: query.Field("k")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	})
	if len(canonGB.Rows) != 1 || canonGB.Rows[0].Values[1].I64 != 2 {
		t.Fatalf("GROUP BY int64(5) vs uint64(5) got %+v, want 1 group with count=2", canonGB.Rows)
	}
}

func TestCoveringDistinctSchemalessTemplateV1Uint64Fallback(t *testing.T) {
	ctx := context.Background()
	rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rawDB.Close()
	mgr := collections.NewCollectionManager(rawDB)
	defer mgr.Close()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "schemaless_u64_cov_f5",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		Indexes: []collections.IndexDefinition{
			{Name: "idx_v", Field: "v", ValueType: collections.IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("schemaless_u64_cov_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const u1 uint64 = 9223372036854775809
	const u2 uint64 = 9223372036854775810
	d1, err := collections.EncodeTemplateV1Document([]string{"v"}, []any{int64(1)})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document d1: %v", err)
	}
	d2, err := collections.EncodeTemplateV1Document([]string{"v"}, []any{int64(2)})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document d2: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), d1); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if _, err := col.Insert([]byte("d2"), d2); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}
	if _, _, _, err := col.UpdateTemplateV1Patch([]byte("d1"), []collections.TemplateV1FieldPatch{collections.PatchSetUint64("v", u1)}); err != nil {
		t.Fatalf("PatchTemplateV1 d1: %v", err)
	}
	if _, _, _, err := col.UpdateTemplateV1Patch([]byte("d2"), []collections.TemplateV1FieldPatch{collections.PatchSetUint64("v", u2)}); err != nil {
		t.Fatalf("PatchTemplateV1 d2: %v", err)
	}

	compiled, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "schemaless_u64_cov_f5",
		Distinct:       true,
		PostProject:    []query.NamedExpr{{Name: "v", Expr: query.Field("v")}},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile DISTINCT: %v", err)
	}
	res, err := compiled.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute DISTINCT: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("got %d distinct rows, want 2: %+v", len(res.Rows), res.Rows)
	}
	got := map[uint64]bool{}
	for _, r := range res.Rows {
		if r.Values[0].Kind != query.KindUint64 {
			t.Fatalf("got kind %v, want KindUint64", r.Values[0].Kind)
		}
		got[r.Values[0].U64] = true
	}
	if !got[u1] || !got[u2] {
		t.Fatalf("got distinct uint64s %v, want {%d, %d}", got, u1, u2)
	}
}

func TestExprUint64MinInt64NegAndAbs(t *testing.T) {
	const half uint64 = uint64(1) << 63
	negTwice := query.Neg(query.Neg(query.Lit(query.Uint64Value(half))))
	ceNeg, err := query.CompileExpr(negTwice, nil, nil)
	if err != nil {
		t.Fatalf("CompileExpr(-(-2^63)): %v", err)
	}
	gotNeg, err := ceNeg.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("Eval(-(-2^63)): %v", err)
	}
	if gotNeg.Kind != query.KindUint64 || gotNeg.U64 != half {
		t.Fatalf("-(-2^63) = %+v, want Uint64Value(%d)", gotNeg, half)
	}

	absNeg := query.Call("ABS", query.Neg(query.Lit(query.Uint64Value(half))))
	ceAbs, err := query.CompileExpr(absNeg, nil, nil)
	if err != nil {
		t.Fatalf("CompileExpr(ABS(-2^63)): %v", err)
	}
	gotAbs, err := ceAbs.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("Eval(ABS(-2^63)): %v", err)
	}
	if gotAbs.Kind != query.KindUint64 || gotAbs.U64 != half {
		t.Fatalf("ABS(-2^63) = %+v, want Uint64Value(%d)", gotAbs, half)
	}
}

func TestValueFromAnyAndMongoTypeUint64(t *testing.T) {
	ctx := context.Background()
	rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rawDB.Close()
	mgr := collections.NewCollectionManager(rawDB)
	defer mgr.Close()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "json_u64_any_mongo_f5",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("json_u64_any_mongo_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), []byte(`{"n":9223372036854775809}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	const want uint64 = 9223372036854775809
	vAny := query.ValueFromAny(want)
	if vAny.Kind != query.KindUint64 || vAny.U64 != want {
		t.Fatalf("ValueFromAny(%d) = %+v, want KindUint64", want, vAny)
	}

	cpEq, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "json_u64_any_mongo_f5",
		Filter:         query.Eq(query.Field("n"), query.Lit(vAny)),
		PostProject:    []query.NamedExpr{{Name: "n", Expr: query.Field("n")}},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile eq: %v", err)
	}
	resEq, err := cpEq.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute eq: %v", err)
	}
	if len(resEq.Rows) != 1 || resEq.Rows[0].Values[0].Kind != query.KindUint64 || resEq.Rows[0].Values[0].U64 != want {
		t.Fatalf("ValueFromAny eq got %+v, want 1 row with %d", resEq.Rows, want)
	}

	cpType, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "json_u64_any_mongo_f5",
		Filter:         query.Call("MONGO_TYPE", query.Field("n"), query.Lit(query.StringValue("number"))),
		PostProject:    []query.NamedExpr{{Name: "n", Expr: query.Field("n")}},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
	if err != nil {
		t.Fatalf("Compile MONGO_TYPE: %v", err)
	}
	resType, err := cpType.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute MONGO_TYPE: %v", err)
	}
	if len(resType.Rows) != 1 {
		t.Fatalf("MONGO_TYPE(n, number) got %d rows, want 1", len(resType.Rows))
	}
}

func TestEvalBinaryUint64ExactArithmetic(t *testing.T) {
	const u uint64 = 9223372036854775809 // math.MaxInt64 + 2 (not exact in float64)
	mkBin := func(op query.BinaryOp, l, r *query.Expr) *query.Expr {
		return &query.Expr{Kind: query.ExprBinary, BinOp: op, Left: l, Right: r}
	}
	cases := []struct {
		name     string
		op       query.BinaryOp
		lv, rv   query.Value
		wantKind query.ValueKind
		wantU64  uint64
		wantI64  int64
	}{
		{"u_plus_0", query.OpAdd, query.Uint64Value(u), query.Int64Value(0), query.KindUint64, u, 0},
		{"0_plus_u", query.OpAdd, query.Int64Value(0), query.Uint64Value(u), query.KindUint64, u, 0},
		{"u_plus_1", query.OpAdd, query.Uint64Value(u), query.Int64Value(1), query.KindUint64, u + 1, 0},
		{"u_plus_neg10", query.OpAdd, query.Uint64Value(u), query.Int64Value(-10), query.KindInt64, 0, int64(u - 10)},
		{"neg5_plus_u3", query.OpAdd, query.Int64Value(-5), query.Uint64Value(3), query.KindInt64, 0, -2},
		{"u_minus_0", query.OpSub, query.Uint64Value(u), query.Int64Value(0), query.KindUint64, u, 0},
		{"u_minus_1", query.OpSub, query.Uint64Value(u), query.Int64Value(1), query.KindUint64, u - 1, 0},
		{"u10_minus_u20", query.OpSub, query.Uint64Value(10), query.Uint64Value(20), query.KindInt64, 0, -10},
		{"u0_minus_minint64mag", query.OpSub, query.Uint64Value(0), query.Uint64Value(uint64(1) << 63), query.KindInt64, 0, math.MinInt64},
		{"u_mul_1", query.OpMul, query.Uint64Value(u), query.Int64Value(1), query.KindUint64, u, 0},
		{"u_mul_0", query.OpMul, query.Uint64Value(u), query.Int64Value(0), query.KindInt64, 0, 0},
		{"minint64mag_mul_neg1", query.OpMul, query.Uint64Value(uint64(1) << 63), query.Int64Value(-1), query.KindInt64, 0, math.MinInt64},
		{"u_mod_2", query.OpMod, query.Uint64Value(u), query.Int64Value(2), query.KindInt64, 0, 1},
		{"neg7_mod_u3", query.OpMod, query.Int64Value(-7), query.Uint64Value(3), query.KindInt64, 0, -1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expr := mkBin(tc.op, query.Lit(tc.lv), query.Lit(tc.rv))
			ce, err := query.CompileExpr(expr, nil, nil)
			if err != nil {
				t.Fatalf("CompileExpr: %v", err)
			}
			got, err := ce.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
			if err != nil {
				t.Fatalf("Eval: %v", err)
			}
			if got.Kind != tc.wantKind {
				t.Fatalf("got kind %v (%v), want %v", got.Kind, got, tc.wantKind)
			}
			if tc.wantKind == query.KindUint64 && got.U64 != tc.wantU64 {
				t.Fatalf("got %d, want %d", got.U64, tc.wantU64)
			}
			if tc.wantKind == query.KindInt64 && got.I64 != tc.wantI64 {
				t.Fatalf("got %d, want %d", got.I64, tc.wantI64)
			}
		})
	}

	// Regression: (9223372036854775809 + 0) = 9223372036854775809 must be true.
	eqExpr := mkBin(query.OpEq, mkBin(query.OpAdd, query.Lit(query.Uint64Value(u)), query.Lit(query.Int64Value(0))), query.Lit(query.Uint64Value(u)))
	ce, err := query.CompileExpr(eqExpr, nil, nil)
	if err != nil {
		t.Fatalf("CompileExpr eq: %v", err)
	}
	for _, sem := range []query.NullSemantics{query.NullSemanticsSQL, query.NullSemanticsMongo} {
		got, err := ce.Eval(nil, query.RowMeta{}, nil, sem)
		if err != nil {
			t.Fatalf("Eval sem=%v: %v", sem, err)
		}
		if got.Kind != query.KindBool || !got.Bool {
			t.Fatalf("sem=%v: got %v, want true", sem, got)
		}
	}

	// Overflow beyond MaxUint64 falls back to float64 cleanly.
	ovExpr := mkBin(query.OpAdd, query.Lit(query.Uint64Value(math.MaxUint64)), query.Lit(query.Int64Value(1)))
	ovCE, err := query.CompileExpr(ovExpr, nil, nil)
	if err != nil {
		t.Fatalf("CompileExpr overflow: %v", err)
	}
	ovGot, err := ovCE.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("Eval overflow: %v", err)
	}
	if ovGot.Kind != query.KindFloat64 {
		t.Fatalf("overflow got kind %v, want KindFloat64", ovGot.Kind)
	}

	// Division/modulo by zero preserves SQL NULL vs Mongo error semantics.
	for _, op := range []query.BinaryOp{query.OpDiv, query.OpMod} {
		zCE, err := query.CompileExpr(mkBin(op, query.Lit(query.Uint64Value(u)), query.Lit(query.Int64Value(0))), nil, nil)
		if err != nil {
			t.Fatalf("CompileExpr zero %v: %v", op, err)
		}
		sqlGot, err := zCE.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
		if err != nil || sqlGot.Kind != query.KindNull {
			t.Fatalf("SQL %v by 0: got (%v, %v), want (NULL, nil)", op, sqlGot, err)
		}
		if _, err := zCE.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsMongo); err == nil {
			t.Fatalf("Mongo %v by 0: expected error, got nil", op)
		} else {
			wantMsg := "can't $divide by zero"
			if op == query.OpMod {
				wantMsg = "can't $mod by zero"
			}
			if err.Error() != wantMsg {
				t.Fatalf("Mongo %v by 0: got error %q, want %q", op, err.Error(), wantMsg)
			}
		}
	}
}

func TestUint64ArithmeticInTimestampFunctions(t *testing.T) {
	const u uint64 = 9223372036854775808 // 1 << 63
	sub := &query.Expr{
		Kind:  query.ExprBinary,
		BinOp: query.OpSub,
		Left:  query.Lit(query.Uint64Value(u)),
		Right: query.Lit(query.Uint64Value(u)),
	}
	extractYear := &query.Expr{
		Kind:     query.ExprFunc,
		FuncName: "EXTRACT",
		Args:     []*query.Expr{query.Lit(query.StringValue("year")), sub},
	}
	ce, err := query.CompileExpr(extractYear, nil, nil)
	if err != nil {
		t.Fatalf("CompileExpr EXTRACT: %v", err)
	}
	got, err := ce.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("Eval EXTRACT: %v", err)
	}
	if got.Kind != query.KindInt64 || got.I64 != 1970 {
		t.Fatalf("EXTRACT(YEAR FROM u - u) = %v, want 1970", got)
	}

	dateTrunc := &query.Expr{
		Kind:     query.ExprFunc,
		FuncName: "DATE_TRUNC",
		Args:     []*query.Expr{query.Lit(query.StringValue("year")), sub},
	}
	dtCE, err := query.CompileExpr(dateTrunc, nil, nil)
	if err != nil {
		t.Fatalf("CompileExpr DATE_TRUNC: %v", err)
	}
	dtGot, err := dtCE.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL)
	if err != nil {
		t.Fatalf("Eval DATE_TRUNC: %v", err)
	}
	if dtGot.Kind != query.KindString || dtGot.AsString() != "1970-01-01 00:00:00" {
		t.Fatalf("DATE_TRUNC('year', u - u) = %v, want 1970-01-01 00:00:00", dtGot)
	}
}

func TestUint64OperandsInMongoMod(t *testing.T) {
	const u uint64 = 9223372036854775808
	sub := &query.Expr{
		Kind:  query.ExprBinary,
		BinOp: query.OpSub,
		Left:  query.Lit(query.Uint64Value(u)),
		Right: query.Lit(query.Uint64Value(u)),
	}
	for _, tc := range []struct {
		name string
		args []*query.Expr
	}{
		{"sub_remainder", []*query.Expr{query.Lit(query.Int64Value(4)), query.Lit(query.Int64Value(2)), sub}},
		{"direct_uint64_div_rem", []*query.Expr{query.Lit(query.Int64Value(4)), query.Lit(query.Uint64Value(2)), query.Lit(query.Uint64Value(0))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr := &query.Expr{Kind: query.ExprFunc, FuncName: "MONGO_MOD", Args: tc.args}
			ce, err := query.CompileExpr(expr, nil, nil)
			if err != nil {
				t.Fatalf("CompileExpr: %v", err)
			}
			got, err := ce.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsMongo)
			if err != nil {
				t.Fatalf("Eval: %v", err)
			}
			if got.Kind != query.KindBool || !got.Bool {
				t.Fatalf("got %v, want true", got)
			}
		})
	}
}
