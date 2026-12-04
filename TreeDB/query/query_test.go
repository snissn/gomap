package query_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openTestManager(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = cleanup()
	}
}

func encodeDocForFormat(t testing.TB, format collections.DocumentFormat, m map[string]any) []byte {
	t.Helper()
	if format == collections.DocumentFormatBSON {
		b, err := bson.Marshal(m)
		if err != nil {
			t.Fatalf("bson marshal: %v", err)
		}
		return b
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("json marshal: %v", err)
	}
	return b
}

func insertDocsForFormat(t testing.TB, col *collections.Collection, format collections.DocumentFormat, ids [][]byte, maps []map[string]any) {
	t.Helper()
	raw := make([][]byte, len(maps))
	for i, m := range maps {
		raw[i] = encodeDocForFormat(t, format, m)
	}
	if format == collections.DocumentFormatTemplateV1 {
		var enc collections.TemplateV1Encoder
		encoded := make([][]byte, len(raw))
		for i := range raw {
			b, err := enc.EncodeDocumentJSON(raw[i])
			if err != nil {
				t.Fatalf("EncodeDocumentJSON %d: %v", i, err)
			}
			encoded[i] = b
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, encoded, &enc); err != nil {
			t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
		}
		return
	}
	for i := range ids {
		if _, err := col.Insert(ids[i], raw[i]); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
}

// --- 1. Zero-Alloc & Arena Tests ---

func TestArenaZeroAllocAndLimits(t *testing.T) {
	a := query.NewByteArena(128 << 10)
	defer a.Release()

	// Warm initial 64 KiB chunk.
	if _, err := a.Alloc(64); err != nil {
		t.Fatalf("warm alloc: %v", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		a.Reset()
		for i := 0; i < 64; i++ {
			b, err := a.Alloc(128)
			if err != nil || len(b) != 128 {
				t.Fatalf("alloc failed: %v", err)
			}
		}
	})
	if allocs > 0 {
		t.Fatalf("expected 0 allocs/run in ByteArena.Alloc after warm, got %.1f", allocs)
	}

	// Enforce hard memory cap fail-closed.
	capped := query.NewByteArena(1024)
	defer capped.Release()
	if _, err := capped.Alloc(512); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if _, err := capped.Alloc(1024); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
	}

	// Oversized chunk (> 1 MiB) must be dropped on Reset/Release without error.
	big := query.NewByteArena(0)
	if _, err := big.Alloc(2 << 20); err != nil {
		t.Fatalf("oversized alloc: %v", err)
	}
	big.Reset()
	if big.AllocatedBytes() != 0 {
		t.Fatalf("expected oversized chunk dropped on Reset, got %d bytes", big.AllocatedBytes())
	}
	big.Release()
}

func TestZeroAllocHashAndScalarEval(t *testing.T) {
	// HashValue must allocate 0 bytes.
	sv := query.StringValue("electronics")
	iv := query.Int64Value(42)
	fv := query.Float64Value(42.0)
	if query.HashValue(iv) != query.HashValue(fv) {
		t.Fatalf("expected Int64(42) and Float64(42.0) to hash identically")
	}
	allocs := testing.AllocsPerRun(200, func() {
		_ = query.HashValue(sv)
		_ = query.HashValue(iv)
		_ = query.HashValue(fv)
	})
	if allocs > 0 {
		t.Fatalf("expected 0 allocs in HashValue, got %.1f", allocs)
	}

	// Scalar CompiledExpr.Eval must allocate 0 bytes per row.
	expr := query.And(
		query.Gte(query.Field("price"), query.Param(0)),
		query.Eq(query.Call("LOWER", query.Field("cat")), query.Lit(query.StringValue("books"))),
	)
	slots := map[string]int{"price": 0, "cat": 1}
	ce, err := query.CompileExpr(expr, func(p string) int { return slots[p] }, []query.Value{query.Int64Value(10)})
	if err != nil {
		t.Fatalf("compile expr: %v", err)
	}
	tuple := []query.Value{query.Int64Value(25), query.StringValue("BOOKS")}
	arena := query.NewByteArena(64 << 10)
	defer arena.Release()
	// Warm arena.
	ok, err := ce.EvalBool(tuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if err != nil || !ok {
		t.Fatalf("warmup eval failed: ok=%v err=%v", ok, err)
	}
	allocs = testing.AllocsPerRun(200, func() {
		arena.Reset()
		res, err := ce.EvalBool(tuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
		if err != nil || !res {
			t.Fatalf("eval failed: ok=%v err=%v", res, err)
		}
	})
	if allocs > 0 {
		t.Fatalf("expected 0 allocs/row on scalar CompiledExpr.EvalBool, got %.1f", allocs)
	}
}

// --- 2. Dual Null Semantics & Expression Functions ---

func TestNullSemanticsSQLvsMongo(t *testing.T) {
	arena := query.NewByteArena(64 << 10)
	defer arena.Release()

	slots := map[string]int{"a": 0, "b": 1}
	resolve := func(p string) int { return slots[p] }

	// NULL == NULL: SQL -> Unknown (false in EvalBool), Mongo -> true.
	eqNull, err := query.CompileExpr(query.Eq(query.Field("a"), query.Lit(query.NullValue())), resolve, nil)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	nullTuple := []query.Value{query.NullValue(), query.MissingValue()}
	sqlVal, _ := eqNull.Eval(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if sqlVal.Kind != query.KindNull {
		t.Fatalf("SQL NULL == NULL: got %v, want Null/Unknown", sqlVal.Kind)
	}
	sqlBool, _ := eqNull.EvalBool(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if sqlBool {
		t.Fatalf("SQL EvalBool(NULL == NULL) must be false")
	}
	mongoBool, _ := eqNull.EvalBool(nullTuple, query.RowMeta{}, arena, query.NullSemanticsMongo)
	if !mongoBool {
		t.Fatalf("Mongo EvalBool(NULL == NULL) must be true")
	}

	// Missing == Null in Mongo.
	eqMissing, _ := query.CompileExpr(query.Eq(query.Field("b"), query.Lit(query.NullValue())), resolve, nil)
	if ok, _ := eqMissing.EvalBool(nullTuple, query.RowMeta{}, arena, query.NullSemanticsMongo); !ok {
		t.Fatalf("Mongo Missing == Null must be true")
	}

	// SQL 3-valued logic: TRUE OR Unknown -> TRUE; FALSE AND Unknown -> FALSE; NOT Unknown -> Unknown.
	orExpr, _ := query.CompileExpr(query.Or(query.Lit(query.BoolValue(true)), query.Eq(query.Field("a"), query.Lit(query.Int64Value(1)))), resolve, nil)
	if ok, _ := orExpr.EvalBool(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL); !ok {
		t.Fatalf("SQL TRUE OR Unknown must be true")
	}
	andExpr, _ := query.CompileExpr(query.And(query.Lit(query.BoolValue(false)), query.Eq(query.Field("a"), query.Lit(query.Int64Value(1)))), resolve, nil)
	v, _ := andExpr.Eval(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if v.Kind != query.KindBool || v.Bool {
		t.Fatalf("SQL FALSE AND Unknown must be Bool(false), got %+v", v)
	}
	notExpr, _ := query.CompileExpr(query.Not(query.Eq(query.Field("a"), query.Lit(query.Int64Value(1)))), resolve, nil)
	v, _ = notExpr.Eval(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if v.Kind != query.KindNull {
		t.Fatalf("SQL NOT Unknown must be Null/Unknown, got %+v", v)
	}

	// IS NULL / IS NOT NULL / EXISTS.
	isNull, _ := query.CompileExpr(query.IsNull(query.Field("a")), resolve, nil)
	if ok, _ := isNull.EvalBool(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL); !ok {
		t.Fatalf("IS NULL must be true")
	}
	existsA, _ := query.CompileExpr(query.Exists(query.Field("a")), resolve, nil)
	existsB, _ := query.CompileExpr(query.Exists(query.Field("b")), resolve, nil)
	if ok, _ := existsA.EvalBool(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL); !ok {
		t.Fatalf("EXISTS on Null field must be true")
	}
	if ok, _ := existsB.EvalBool(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL); ok {
		t.Fatalf("EXISTS on Missing field must be false")
	}

	// Arithmetic with NULL -> NULL.
	addExpr, _ := query.CompileExpr(query.Bin(query.OpAdd, query.Field("a"), query.Lit(query.Int64Value(5))), resolve, nil)
	v, _ = addExpr.Eval(nullTuple, query.RowMeta{}, arena, query.NullSemanticsSQL)
	if v.Kind != query.KindNull {
		t.Fatalf("NULL + 5 must be Null, got %+v", v)
	}

	// BSON cross-type ordering in Mongo: Null < Number < String < Bool.
	c1, ok1 := query.CompareValues(query.NullValue(), query.Int64Value(1), query.NullSemanticsMongo)
	c2, ok2 := query.CompareValues(query.Int64Value(100), query.StringValue("a"), query.NullSemanticsMongo)
	c3, ok3 := query.CompareValues(query.StringValue("z"), query.BoolValue(false), query.NullSemanticsMongo)
	if !ok1 || c1 >= 0 || !ok2 || c2 >= 0 || !ok3 || c3 >= 0 {
		t.Fatalf("unexpected BSON ordering: (%d,%v) (%d,%v) (%d,%v)", c1, ok1, c2, ok2, c3, ok3)
	}
}

func TestExpressionFunctions(t *testing.T) {
	arena := query.NewByteArena(64 << 10)
	defer arena.Release()

	slots := map[string]int{"s": 0, "n": 1, "arr": 2, "js": 3}
	resolve := func(p string) int { return slots[p] }
	tuple := []query.Value{
		query.StringValue("Hello_World"),
		query.Float64Value(-12.345),
		query.ArrayValue([]query.Value{query.Int64Value(1), query.Int64Value(2), query.Int64Value(3)}),
		query.StringValue(`{"user":{"name":"Ada","age":36}}`),
	}
	meta := query.RowMeta{ID: []byte("doc-99"), Score: 4.5, HasScore: true}

	cases := []struct {
		name string
		expr *query.Expr
		want query.Value
	}{
		{"LOWER", query.Call("LOWER", query.Field("s")), query.StringValue("hello_world")},
		{"UPPER", query.Call("UPPER", query.Field("s")), query.StringValue("HELLO_WORLD")},
		{"CONCAT", query.Call("CONCAT", query.Lit(query.StringValue("id:")), query.Call("META", query.Lit(query.StringValue("id")))), query.StringValue("id:doc-99")},
		{"LENGTH", query.Call("LENGTH", query.Field("s")), query.Int64Value(11)},
		{"COALESCE", query.Call("COALESCE", query.Lit(query.NullValue()), query.Lit(query.StringValue("fallback"))), query.StringValue("fallback")},
		{"NULLIF_eq", query.Call("NULLIF", query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(5))), query.NullValue()},
		{"NULLIF_neq", query.Call("NULLIF", query.Lit(query.Int64Value(5)), query.Lit(query.Int64Value(6))), query.Int64Value(5)},
		{"ABS", query.Call("ABS", query.Field("n")), query.Float64Value(12.345)},
		{"ROUND", query.Call("ROUND", query.Field("n"), query.Lit(query.Int64Value(2))), query.Float64Value(-12.35)},
		{"CAST_INT", query.Call("CAST", query.Lit(query.StringValue("123")), query.Lit(query.StringValue("INT64"))), query.Int64Value(123)},
		{"ARRAY_LENGTH", query.Call("ARRAY_LENGTH", query.Field("arr")), query.Int64Value(3)},
		{"COND", query.Call("COND", query.Lt(query.Field("n"), query.Lit(query.Int64Value(0))), query.Lit(query.StringValue("neg")), query.Lit(query.StringValue("pos"))), query.StringValue("neg")},
		{"CASE", query.Call("CASE", query.Gt(query.Field("n"), query.Lit(query.Int64Value(0))), query.Lit(query.Int64Value(1)), query.Lit(query.Int64Value(-1))), query.Int64Value(-1)},
		{"JSON_EXTRACT", query.Call("JSON_EXTRACT", query.Field("js"), query.Lit(query.StringValue("$.user.name"))), query.StringValue("Ada")},
		{"META_score", query.Call("META", query.Lit(query.StringValue("score"))), query.Float64Value(4.5)},
		{"LIKE", query.Like(query.Field("s"), "Hello%d"), query.BoolValue(true)},
		{"ILIKE", query.ILike(query.Field("s"), "hello_world"), query.BoolValue(true)},
		{"REGEX", query.Regex(query.Field("s"), "^hello_[a-z]+$", true), query.BoolValue(true)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ce, err := query.CompileExpr(tc.expr, resolve, nil)
			if err != nil {
				t.Fatalf("compile %s: %v", tc.name, err)
			}
			got, err := ce.Eval(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				t.Fatalf("eval %s: %v", tc.name, err)
			}
			if !query.ValuesEqualForGroup(got, tc.want, query.NullSemanticsSQL) {
				t.Fatalf("%s: got %+v, want %+v", tc.name, got, tc.want)
			}
		})
	}
}

// --- 3. Cross-Format Parity (json, template-v1, bson, row-with-column-sidecars, column_shredded) ---

func TestCrossFormatParity(t *testing.T) {
	ctx := context.Background()

	type formatCase struct {
		name   string
		format collections.DocumentFormat
		opts   func() collections.CollectionOptions
	}

	// Build typed-storage options for sidecars and column-shredded without using legacy naming.
	sidecarOpts := func() collections.CollectionOptions {
		var o collections.CollectionOptions
		raw := `{
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "dept", "path": "dept", "value_type": "string", "dictionary": true},
					{"name": "salary", "path": "salary", "value_type": "int64"}
				]
			}
		}`
		if err := json.Unmarshal([]byte(raw), &o); err != nil {
			t.Fatalf("unmarshal sidecar opts: %v", err)
		}
		return o
	}

	shreddedOpts := func() collections.CollectionOptions {
		var o collections.CollectionOptions
		raw := `{
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "dept", "path": "dept", "value_type": "string", "dictionary": true},
					{"name": "salary", "path": "salary", "value_type": "int64"}
				]
			}
		}`
		if err := json.Unmarshal([]byte(raw), &o); err != nil {
			t.Fatalf("unmarshal shredded opts: %v", err)
		}
		return o
	}

	cases := []formatCase{
		{"json", collections.DocumentFormatJSON, func() collections.CollectionOptions {
			return collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}
		}},
		{"template-v1", collections.DocumentFormatTemplateV1, func() collections.CollectionOptions {
			return collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1}
		}},
		{"bson", collections.DocumentFormatBSON, func() collections.CollectionOptions {
			return collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}
		}},
		{"row-with-column-sidecars", collections.DocumentFormatJSON, sidecarOpts},
		{"column_shredded", collections.DocumentFormatJSON, shreddedOpts},
	}

	docs := []map[string]any{
		{"dept": "eng", "salary": int64(100), "bonus": int64(10)},
		{"dept": "eng", "salary": int64(200), "bonus": int64(20)},
		{"dept": "eng", "salary": int64(150), "bonus": nil},
		{"dept": "sales", "salary": int64(80), "bonus": int64(5)},
		{"dept": "sales", "salary": int64(120), "bonus": int64(15)},
		{"dept": "hr", "salary": int64(90)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()

			meta := &collections.CollectionMeta{
				Name:    "emps",
				Options: tc.opts(),
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection(%s): %v", tc.name, err)
			}
			col, err := mgr.OpenCollection("emps")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			ids := make([][]byte, len(docs))
			for i := range docs {
				ids[i] = []byte(fmt.Sprintf("e-%02d", i))
			}
			insertDocsForFormat(t, col, tc.format, ids, docs)
			if err := col.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}

			// Query 1: GROUP BY dept with COUNT(*), SUM(salary), AVG(salary), MIN(salary), MAX(salary)
			plan := query.QueryPlan{
				CollectionName: "emps",
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "dept", Expr: query.Field("dept")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "sum_sal", Op: query.AggSum, Expr: query.Field("salary")},
						{Name: "avg_sal", Op: query.AggAvg, Expr: query.Field("salary")},
						{Name: "min_sal", Op: query.AggMin, Expr: query.Field("salary")},
						{Name: "max_sal", Op: query.AggMax, Expr: query.Field("salary")},
					},
				},
				OrderBy: []query.OrderBySpec{{Field: "dept"}},
			}
			cp, err := query.Compile(col, mgr, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("execute: %v", err)
			}
			if len(res.Rows) != 3 {
				t.Fatalf("got %d rows, want 3", len(res.Rows))
			}
			// eng: cnt=3, sum=450, avg=150, min=100, max=200
			if res.Rows[0].Values[0].AsString() != "eng" ||
				res.Rows[0].Values[1].I64 != 3 ||
				res.Rows[0].Values[2].I64 != 450 ||
				math.Abs(res.Rows[0].Values[3].F64-150.0) > 1e-9 ||
				res.Rows[0].Values[4].I64 != 100 ||
				res.Rows[0].Values[5].I64 != 200 {
				t.Fatalf("unexpected eng row: %+v", res.Rows[0].Values)
			}

			// Query 2: RouteColumnSidecar check on typed-storage configs for GROUP BY dept COUNT(*).
			countPlan := query.QueryPlan{
				CollectionName: "emps",
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "dept", Expr: query.Field("dept")}},
					Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
				},
				OrderBy: []query.OrderBySpec{{Field: "dept"}},
			}
			cp2, err := query.Compile(col, mgr, countPlan, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile countPlan: %v", err)
			}
			if tc.name == "row-with-column-sidecars" || tc.name == "column_shredded" {
				if cp2.Explain().Route != query.RouteColumnSidecar {
					t.Fatalf("%s: expected RouteColumnSidecar, got %s", tc.name, cp2.Explain().Route)
				}
			}
			res2, err := cp2.Execute(ctx)
			if err != nil {
				t.Fatalf("execute countPlan: %v", err)
			}
			if len(res2.Rows) != 3 || res2.Rows[0].Values[1].I64 != 3 || res2.Rows[1].Values[1].I64 != 1 || res2.Rows[2].Values[1].I64 != 2 {
				t.Fatalf("%s countPlan mismatch: %+v", tc.name, res2.Rows)
			}
		})
	}
}

// --- 4. All 8 Physical Routes Verification ---

func TestAllEightPhysicalRoutes(t *testing.T) {
	ctx := context.Background()
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	// Create main collection with secondary indexes, text index, and vector index.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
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
			{
				Name:      "idx_price",
				ValueType: collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{
					{Field: "price", Direction: 1},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("products")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Create text and vector indexes.
	if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
		Name:   "txt_desc",
		Fields: []collections.TextIndexField{{Field: "desc", Weight: 1.0}},
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if _, err := col.CreateVectorIndex(collections.VectorIndexDefinition{
		Name:       "vec_emb",
		Field:      "emb",
		Metric:     collections.VectorMetricCosine,
		Dimensions: 4,
	}); err != nil {
		t.Fatalf("CreateVectorIndex: %v", err)
	}

	cats := []string{"books", "electronics", "toys", "home"}
	for i := 0; i < 80; i++ {
		cat := cats[i%len(cats)]
		price := int64((i + 1) * 10)
		desc := fmt.Sprintf("item %d in %s category", i, cat)
		if i%5 == 0 {
			desc += " wireless quantum gadget"
		}
		emb := []float32{float32(i%4 + 1), 1.0, 0.5, 0.25}
		if i == 0 || i == 20 {
			emb = []float32{1.0, 0.0, 0.0, 0.0}
		}
		doc := map[string]any{
			"category": cat,
			"price":    price,
			"desc":     desc,
			"emb":      emb,
		}
		if _, err := col.Insert([]byte(fmt.Sprintf("p-%03d", i)), encodeDocForFormat(t, collections.DocumentFormatJSON, doc)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Route 2: RouteCoveringIndex (COUNT, MIN, MAX, DISTINCT, GROUP BY — PrimaryDocsRead == 0).
	t.Run("RouteCoveringIndex", func(t *testing.T) {
		plans := []query.QueryPlan{
			{
				CollectionName: "products",
				Filter:         query.Eq(query.Field("category"), query.Lit(query.StringValue("books"))),
				GroupBy:        &query.GroupBySpec{Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}}},
			},
			{
				CollectionName: "products",
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "category", Expr: query.Field("category")}},
					Aggs: []query.AggSpec{
						{Name: "cnt", Op: query.AggCountStar},
						{Name: "min_p", Op: query.AggMin, Expr: query.Field("price")},
						{Name: "max_p", Op: query.AggMax, Expr: query.Field("price")},
					},
				},
			},
			{
				CollectionName: "products",
				Distinct:       true,
				PostProject:    []query.NamedExpr{{Name: "category", Expr: query.Field("category")}},
			},
		}
		for pi, p := range plans {
			cp, err := query.Compile(col, mgr, p, query.QueryOptions{})
			if err != nil {
				t.Fatalf("plan[%d] compile: %v", pi, err)
			}
			if cp.Explain().Route != query.RouteCoveringIndex {
				t.Fatalf("plan[%d] expected RouteCoveringIndex, got %s", pi, cp.Explain().Route)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("plan[%d] execute: %v", pi, err)
			}
			if res.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("plan[%d] expected PrimaryDocsRead==0, got %d", pi, res.Stats.PrimaryDocsRead)
			}
			if len(res.Rows) == 0 {
				t.Fatalf("plan[%d] returned 0 rows", pi)
			}
		}
	})

	// Route 3a: RouteVectorFilteredANN.
	t.Run("RouteVectorFilteredANN", func(t *testing.T) {
		p := query.QueryPlan{
			CollectionName: "products",
			VectorSearch: &query.VectorSearchSpec{
				IndexName: "vec_emb",
				Query:     []float32{1.0, 0.0, 0.0, 0.0},
				TopK:      5,
			},
			Filter:      query.Eq(query.Field("category"), query.Lit(query.StringValue("books"))),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}, {Name: "cat", Expr: query.Field("category")}, {Name: "score", Expr: query.Field("_score")}},
		}
		cp, err := query.Compile(col, mgr, p, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteVectorFilteredANN {
			t.Fatalf("expected RouteVectorFilteredANN, got %s", cp.Explain().Route)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) == 0 || len(res.Rows) > 5 {
			t.Fatalf("unexpected row count %d", len(res.Rows))
		}
		for _, r := range res.Rows {
			if r.Values[1].AsString() != "books" {
				t.Fatalf("expected filtered category=books, got %q", r.Values[1].AsString())
			}
		}
	})

	// Route 3b: RouteTextBM25F.
	t.Run("RouteTextBM25F", func(t *testing.T) {
		p := query.QueryPlan{
			CollectionName: "products",
			TextSearch: &query.TextSearchSpec{
				IndexName: "txt_desc",
				Query:     "quantum gadget",
				TopK:      5,
			},
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}, {Name: "score", Expr: query.Field("_score")}},
		}
		cp, err := query.Compile(col, mgr, p, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteTextBM25F {
			t.Fatalf("expected RouteTextBM25F, got %s", cp.Explain().Route)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) == 0 {
			t.Fatalf("expected non-empty text search results")
		}
	})

	// Route 3c: RouteHybridRRF.
	t.Run("RouteHybridRRF", func(t *testing.T) {
		p := query.QueryPlan{
			CollectionName: "products",
			TextSearch: &query.TextSearchSpec{
				IndexName: "txt_desc",
				Query:     "quantum gadget",
			},
			VectorSearch: &query.VectorSearchSpec{
				IndexName: "vec_emb",
				Query:     []float32{1.0, 0.0, 0.0, 0.0},
			},
			Limit:       5,
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}, {Name: "score", Expr: query.Field("_score")}},
		}
		cp, err := query.Compile(col, mgr, p, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteHybridRRF {
			t.Fatalf("expected RouteHybridRRF, got %s", cp.Explain().Route)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) == 0 || len(res.Rows) > 5 {
			t.Fatalf("unexpected hybrid row count %d", len(res.Rows))
		}
	})

	// Route 6: RouteLateMaterializedTopN (FullDocsMaterialized <= Limit).
	t.Run("RouteLateMaterializedTopN", func(t *testing.T) {
		p := query.QueryPlan{
			CollectionName: "products",
			Filter:         query.Eq(query.Field("category"), query.Lit(query.StringValue("books"))),
			OrderBy:        []query.OrderBySpec{{Field: "price", Desc: true}},
			Limit:          5,
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}, {Name: "price", Expr: query.Field("price")}},
		}
		cp, err := query.Compile(col, mgr, p, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteLateMaterializedTopN {
			t.Fatalf("expected RouteLateMaterializedTopN, got %s", cp.Explain().Route)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) != 5 {
			t.Fatalf("expected 5 rows, got %d", len(res.Rows))
		}
		if res.Stats.FullDocsMaterialized > 5 {
			t.Fatalf("expected FullDocsMaterialized <= 5, got %d", res.Stats.FullDocsMaterialized)
		}
		for i := 1; i < len(res.Rows); i++ {
			if res.Rows[i-1].Values[1].I64 < res.Rows[i].Values[1].I64 {
				t.Fatalf("results not sorted desc: %+v", res.Rows)
			}
		}
	})

	// Route 7: RouteIndexedRowScan.
	t.Run("RouteIndexedRowScan", func(t *testing.T) {
		p := query.QueryPlan{
			CollectionName: "products",
			Filter: query.And(
				query.Eq(query.Field("category"), query.Lit(query.StringValue("electronics"))),
				query.Gte(query.Field("price"), query.Lit(query.Int64Value(500))),
			),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("_id")}, {Name: "price", Expr: query.Field("price")}},
		}
		cp, err := query.Compile(col, mgr, p, query.QueryOptions{})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteIndexedRowScan {
			t.Fatalf("expected RouteIndexedRowScan, got %s", cp.Explain().Route)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) == 0 {
			t.Fatalf("expected matching rows")
		}
		for _, r := range res.Rows {
			if r.Values[1].I64 < 500 {
				t.Fatalf("row violated price >= 500: %d", r.Values[1].I64)
			}
		}
	})

	// Route 8: RouteParallelProjectedScan (with PreProject + GroupBy + Having).
	t.Run("RouteParallelProjectedScan", func(t *testing.T) {
		p := query.QueryPlan{
			CollectionName: "products",
			PreProject: []query.NamedExpr{
				{Name: "doubled", Expr: query.Bin(query.OpMul, query.Field("price"), query.Lit(query.Int64Value(2)))},
			},
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "category", Expr: query.Field("category")}},
				Aggs: []query.AggSpec{
					{Name: "cnt", Op: query.AggCountStar},
					{Name: "sum_d", Op: query.AggSum, Expr: query.Field("doubled")},
					{Name: "distinct_p", Op: query.AggCountDistinct, Expr: query.Field("price")},
				},
			},
			Having:  query.Gte(query.Field("cnt"), query.Lit(query.Int64Value(10))),
			OrderBy: []query.OrderBySpec{{Field: "category"}},
		}
		cp, err := query.Compile(col, mgr, p, query.QueryOptions{Workers: 4})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if cp.Explain().Route != query.RouteParallelProjectedScan {
			t.Fatalf("expected RouteParallelProjectedScan, got %s", cp.Explain().Route)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) != 4 {
			t.Fatalf("expected 4 category groups, got %d", len(res.Rows))
		}
		for _, r := range res.Rows {
			if r.Values[1].I64 != 20 || r.Values[3].I64 != 20 {
				t.Fatalf("unexpected group counts: %+v", r.Values)
			}
		}
	})
}

// --- 5. Unnest Across Formats ---

func TestUnnestAcrossFormats(t *testing.T) {
	ctx := context.Background()
	formats := []collections.DocumentFormat{
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatBSON,
	}
	docs := []map[string]any{
		{"user": "alice", "tags": []any{"go", "db", "ai"}},
		{"user": "bob", "tags": []any{"go"}},
		{"user": "carol", "tags": []any{}},
	}

	for _, f := range formats {
		t.Run(string(f), func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "posts",
				Options: collections.CollectionOptions{DocumentFormat: f},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("posts")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			ids := make([][]byte, len(docs))
			for i := range docs {
				ids[i] = []byte(fmt.Sprintf("u-%d", i))
			}
			insertDocsForFormat(t, col, f, ids, docs)
			if err := col.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}

			// PreserveEmpty = false + GroupBy tag.
			p := query.QueryPlan{
				CollectionName: "posts",
				Unnest:         &query.UnnestSpec{Path: "tags", Alias: "tag", IndexAlias: "tag_idx", PreserveEmpty: false},
				GroupBy: &query.GroupBySpec{
					Keys: []query.NamedExpr{{Name: "tag", Expr: query.Field("tag")}},
					Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
				},
				OrderBy: []query.OrderBySpec{{Field: "tag"}},
			}
			cp, err := query.Compile(col, mgr, p, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("execute: %v", err)
			}
			if len(res.Rows) != 3 {
				t.Fatalf("got %d tag groups, want 3", len(res.Rows))
			}
			// ai=1, db=1, go=2
			if res.Rows[0].Values[0].AsString() != "ai" || res.Rows[2].Values[0].AsString() != "go" || res.Rows[2].Values[1].I64 != 2 {
				t.Fatalf("unexpected unnest group results: %+v", res.Rows)
			}

			// PreserveEmpty = true must include carol with null tag.
			p2 := query.QueryPlan{
				CollectionName: "posts",
				Unnest:         &query.UnnestSpec{Path: "tags", Alias: "tag", IndexAlias: "tag_idx", PreserveEmpty: true},
				PostProject: []query.NamedExpr{
					{Name: "user", Expr: query.Field("user")},
					{Name: "tag", Expr: query.Field("tag")},
					{Name: "tag_idx", Expr: query.Field("tag_idx")},
				},
			}
			cp2, err := query.Compile(col, mgr, p2, query.QueryOptions{})
			if err != nil {
				t.Fatalf("compile p2: %v", err)
			}
			res2, err := cp2.Execute(ctx)
			if err != nil {
				t.Fatalf("execute p2: %v", err)
			}
			if len(res2.Rows) != 5 { // 3 + 1 + 1 (carol)
				t.Fatalf("expected 5 rows with PreserveEmpty=true, got %d", len(res2.Rows))
			}
		})
	}
}

// --- 6. Lookup Strategies & JoinKinds ---

func TestLookupStrategiesAndJoinKinds(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "orders"}); err != nil {
		t.Fatalf("create orders: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "users",
		Indexes: []collections.IndexDefinition{
			{Name: "idx_code", ValueType: collections.IndexValueBSONOrderedV2, Components: []collections.IndexComponent{{Field: "code", Direction: 1}}},
		},
	}); err != nil {
		t.Fatalf("create users: %v", err)
	}

	ordersCol, _ := mgr.OpenCollection("orders")
	usersCol, _ := mgr.OpenCollection("users")

	_, _ = usersCol.Insert([]byte("u1"), []byte(`{"code":"C1","region":"us","name":"Alice"}`))
	_, _ = usersCol.Insert([]byte("u2"), []byte(`{"code":"C2","region":"eu","name":"Bob"}`))
	_ = usersCol.Flush()

	_, _ = ordersCol.Insert([]byte("o1"), []byte(`{"uid":"u1","ucode":"C1","ureg":"us","amt":100}`))
	_, _ = ordersCol.Insert([]byte("o2"), []byte(`{"uid":"u2","ucode":"C2","ureg":"eu","amt":200}`))
	_, _ = ordersCol.Insert([]byte("o3"), []byte(`{"uid":"u3","ucode":"C3","ureg":"ap","amt":300}`))
	_ = ordersCol.Flush()

	// Strategy 1: _id point lookup + JoinLeftArray.
	p1 := query.QueryPlan{
		CollectionName: "orders",
		Lookup: &query.LookupSpec{
			ForeignCollection: "users",
			LocalField:        "uid",
			ForeignField:      "_id",
			As:                "user_docs",
			JoinKind:          query.JoinLeftArray,
			ForeignFields:     []string{"name"},
		},
		OrderBy: []query.OrderBySpec{{Field: "amt"}},
	}
	cp1, err := query.Compile(ordersCol, mgr, p1, query.QueryOptions{})
	if err != nil {
		t.Fatalf("compile p1: %v", err)
	}
	r1, err := cp1.Execute(ctx)
	if err != nil {
		t.Fatalf("exec p1: %v", err)
	}
	if len(r1.Rows) != 3 {
		t.Fatalf("JoinLeftArray expected 3 rows, got %d", len(r1.Rows))
	}
	// o3 has no matching user -> empty array.
	if len(r1.Rows[2].Values[len(r1.Rows[2].Values)-1].Elems) != 0 {
		t.Fatalf("expected empty lookup array for unmatched o3")
	}

	// Strategy 2: Indexed ForeignField ("code") + JoinInner.
	p2 := query.QueryPlan{
		CollectionName: "orders",
		Lookup: &query.LookupSpec{
			ForeignCollection: "users",
			LocalField:        "ucode",
			ForeignField:      "code",
			As:                "u",
			JoinKind:          query.JoinInner,
			ForeignFields:     []string{"name"},
		},
		OrderBy: []query.OrderBySpec{{Field: "amt"}},
	}
	cp2, err := query.Compile(ordersCol, mgr, p2, query.QueryOptions{})
	if err != nil {
		t.Fatalf("compile p2: %v", err)
	}
	r2, err := cp2.Execute(ctx)
	if err != nil {
		t.Fatalf("exec p2: %v", err)
	}
	if len(r2.Rows) != 2 {
		t.Fatalf("JoinInner expected 2 matched rows, got %d", len(r2.Rows))
	}

	// Strategy 3: Unindexed ForeignField ("region") hash fallback + JoinLeft.
	p3 := query.QueryPlan{
		CollectionName: "orders",
		Lookup: &query.LookupSpec{
			ForeignCollection: "users",
			LocalField:        "ureg",
			ForeignField:      "region",
			As:                "u",
			JoinKind:          query.JoinLeft,
			ForeignFields:     []string{"name"},
		},
		OrderBy: []query.OrderBySpec{{Field: "amt"}},
	}
	cp3, err := query.Compile(ordersCol, mgr, p3, query.QueryOptions{})
	if err != nil {
		t.Fatalf("compile p3: %v", err)
	}
	r3, err := cp3.Execute(ctx)
	if err != nil {
		t.Fatalf("exec p3: %v", err)
	}
	if len(r3.Rows) != 3 {
		t.Fatalf("JoinLeft expected 3 rows, got %d", len(r3.Rows))
	}
	if r3.Rows[2].Values[len(r3.Rows[2].Values)-1].Kind != query.KindNull {
		t.Fatalf("expected Null for unmatched JoinLeft row, got %v", r3.Rows[2].Values[len(r3.Rows[2].Values)-1].Kind)
	}
}

// --- 7. Fail-Closed Limits & Context Cancellation ---

func TestFailClosedLimitsAndCancellation(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, _ := mgr.OpenCollection("items")
	for i := 0; i < 200; i++ {
		_, _ = col.Insert([]byte(fmt.Sprintf("k-%04d", i)), []byte(fmt.Sprintf(`{"g":"group-%04d","pad":"%s"}`, i, strings.Repeat("x", 64))))
	}
	_ = col.Flush()

	// ErrScanLimitExceeded.
	cpScan, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "items",
		PostProject:    []query.NamedExpr{{Name: "g", Expr: query.Field("g")}},
	}, query.QueryOptions{MaxScanDocs: 50, Workers: 1})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, err := cpScan.Execute(context.Background()); !errors.Is(err, query.ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
	}

	// ErrMemoryLimitExceeded in GroupBy.
	cpMem, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "items",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "g", Expr: query.Field("g")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, query.QueryOptions{MaxMemoryBytes: 2048, Workers: 1})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, err := cpMem.Execute(context.Background()); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
	}

	// ErrResultSizeExceeded.
	cpRes, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "items",
		PostProject:    []query.NamedExpr{{Name: "pad", Expr: query.Field("pad")}},
	}, query.QueryOptions{MaxResultBytes: 512, Workers: 1})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, err := cpRes.Execute(context.Background()); !errors.Is(err, query.ErrResultSizeExceeded) {
		t.Fatalf("expected ErrResultSizeExceeded, got %v", err)
	}

	// ErrUnsupportedPlan on invalid plan.
	if _, err := query.Compile(col, nil, query.QueryPlan{
		CollectionName: "items",
		Lookup:         &query.LookupSpec{ForeignCollection: "other", LocalField: "a", ForeignField: "b", As: "x"},
	}, query.QueryOptions{}); !errors.Is(err, query.ErrUnsupportedPlan) {
		t.Fatalf("expected ErrUnsupportedPlan for Lookup without resolver, got %v", err)
	}

	// Canceled context.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	cpOK, _ := query.Compile(col, mgr, query.QueryPlan{CollectionName: "items"}, query.QueryOptions{})
	if _, err := cpOK.Execute(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestReviewFixesRound15(t *testing.T) {
	ctx := context.Background()

	t.Run("MetadataAliasInactiveUntilProducingStage", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "r15_meta"}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("r15_meta")
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if _, err := col.Insert([]byte("a"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("insert a: %v", err)
		}
		if _, err := col.Insert([]byte("b"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("insert b: %v", err)
		}
		_ = col.Flush()

		// PreProject naming output "_id" while reading metadata Field("_id"),
		// plus a preceding Filter on Field("_id").
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "r15_meta",
			Filter:         query.Eq(query.Field("_id"), query.Lit(query.StringValue("a"))),
			PreProject: []query.NamedExpr{
				{Name: "_id", Expr: query.Field("_id")},
				{Name: "copied", Expr: query.Field("_id")},
			},
			PostProject: []query.NamedExpr{
				{Name: "id_out", Expr: query.Field("_id")},
				{Name: "copied_out", Expr: query.Field("copied")},
			},
		}, query.QueryOptions{Workers: 1})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("expected 1 row, got %d", len(res.Rows))
		}
		if res.Rows[0].Values[0].Kind != query.KindString || res.Rows[0].Values[0].AsString() != "a" {
			t.Fatalf("expected id_out='a', got %+v", res.Rows[0].Values[0])
		}
		if res.Rows[0].Values[1].Kind != query.KindString || res.Rows[0].Values[1].AsString() != "a" {
			t.Fatalf("expected copied_out='a', got %+v", res.Rows[0].Values[1])
		}

		// Without filter: both 'a' and 'b' read real record IDs in PreProject[0],
		// and PreProject[1] sees the overridden "_id" alias.
		cp2, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "r15_meta",
			PreProject: []query.NamedExpr{
				{Name: "_id", Expr: query.Call("CONCAT", query.Lit(query.StringValue("id:")), query.Field("_id"))},
				{Name: "after", Expr: query.Field("_id")},
			},
			PostProject: []query.NamedExpr{
				{Name: "after", Expr: query.Field("after")},
			},
			OrderBy: []query.OrderBySpec{{Field: "after"}},
		}, query.QueryOptions{Workers: 1})
		if err != nil {
			t.Fatalf("compile plan2: %v", err)
		}
		res2, err := cp2.Execute(ctx)
		if err != nil {
			t.Fatalf("execute plan2: %v", err)
		}
		if len(res2.Rows) != 2 || res2.Rows[0].Values[0].AsString() != "id:a" || res2.Rows[1].Values[0].AsString() != "id:b" {
			t.Fatalf("unexpected rows: %+v", res2.Rows)
		}
	})

	t.Run("CoveringIndexDeclinesMetadataKeys", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "r15_cov",
			Indexes: []collections.IndexDefinition{
				{Name: "idx_id", Field: "_id", ValueType: collections.IndexValueBSONOrderedV2},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("r15_cov")
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if _, err := col.Insert([]byte("a"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("insert a: %v", err)
		}
		if _, err := col.Insert([]byte("b"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("insert b: %v", err)
		}
		_ = col.Flush()

		// GROUP BY _id must NOT use the covering index on document field "_id".
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "r15_cov",
			GroupBy: &query.GroupBySpec{
				Keys: []query.NamedExpr{{Name: "k", Expr: query.Field("_id")}},
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
			OrderBy: []query.OrderBySpec{{Field: "k"}},
		}, query.QueryOptions{Workers: 1})
		if err != nil {
			t.Fatalf("compile group by _id: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute group by _id: %v", err)
		}
		if res.Explain.Route == query.RouteCoveringIndex {
			t.Fatalf("expected non-covering route for GROUP BY _id, got %s", res.Explain.Route)
		}
		if len(res.Rows) != 2 ||
			res.Rows[0].Values[0].AsString() != "a" || res.Rows[0].Values[1].I64 != 1 ||
			res.Rows[1].Values[0].AsString() != "b" || res.Rows[1].Values[1].I64 != 1 {
			t.Fatalf("unexpected group rows: %+v", res.Rows)
		}

		// MIN(_id) must also decline covering index.
		cpMin, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "r15_cov",
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "m", Op: query.AggMin, Expr: query.Field("_id")}},
			},
		}, query.QueryOptions{Workers: 1})
		if err != nil {
			t.Fatalf("compile min(_id): %v", err)
		}
		resMin, err := cpMin.Execute(ctx)
		if err != nil {
			t.Fatalf("execute min(_id): %v", err)
		}
		if resMin.Explain.Route == query.RouteCoveringIndex {
			t.Fatalf("expected non-covering route for MIN(_id), got %s", resMin.Explain.Route)
		}
		if len(resMin.Rows) != 1 || resMin.Rows[0].Values[0].AsString() != "a" {
			t.Fatalf("unexpected min(_id) rows: %+v", resMin.Rows)
		}
	})

	t.Run("DoubleIndexDeclinesNonExactInt64Literal", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "r15_dbl",
			Indexes: []collections.IndexDefinition{
				{Name: "idx_x", Field: "x", ValueType: collections.IndexValueDouble},
			},
		}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("r15_dbl")
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), []byte(`{"x":2}`)); err != nil {
			t.Fatalf("insert d1: %v", err)
		}
		_ = col.Flush()

		// 2^53 + 1 cannot round-trip through float64; index lowering must decline
		// and fall back to scan evaluation instead of failing in index encoder.
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "r15_dbl",
			Filter:         query.Eq(query.Field("x"), query.Lit(query.Int64Value(9007199254740993))),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("_id")},
			},
		}, query.QueryOptions{Workers: 1})
		if err != nil {
			t.Fatalf("compile non-exact int64: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute double-index non-exact int64: %v", err)
		}
		if res.Explain.Route == query.RouteIndexedRowScan {
			t.Fatalf("expected non-indexed fallback for non-exact int64 literal, got %s", res.Explain.Route)
		}
		if len(res.Rows) != 0 {
			t.Fatalf("expected 0 rows, got %d", len(res.Rows))
		}

		// Exact int64 literal (2) still uses indexed_row_scan.
		cpExact, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: "r15_dbl",
			Filter:         query.Eq(query.Field("x"), query.Lit(query.Int64Value(2))),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("_id")},
			},
		}, query.QueryOptions{Workers: 1})
		if err != nil {
			t.Fatalf("compile exact int64: %v", err)
		}
		resExact, err := cpExact.Execute(ctx)
		if err != nil {
			t.Fatalf("execute double-index exact int64: %v", err)
		}
		if resExact.Explain.Route != query.RouteIndexedRowScan {
			t.Fatalf("expected indexed_row_scan for exact int64 literal, got %s", resExact.Explain.Route)
		}
		if len(resExact.Rows) != 1 || resExact.Rows[0].Values[0].AsString() != "d1" {
			t.Fatalf("unexpected exact rows: %+v", resExact.Rows)
		}
	})
}

func TestSQLProjectionPreservesLiteralExtJSONObject(t *testing.T) {
	ctx := context.Background()
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sql_extjson_docs",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("sql_extjson_docs")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), []byte(`{"obj":{"$numberLong":"42"}}`)); err != nil {
		t.Fatalf("put: %v", err)
	}
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sql_extjson_docs",
		PostProject:    []query.NamedExpr{{Name: "obj", Expr: query.Field("obj")}},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(res.Rows))
	}
	got := res.Rows[0].Values[0]
	if got.Kind != query.KindObject || len(got.Elems) != 2 || got.Elems[0].AsStringUnsafe() != "$numberLong" || got.Elems[1].AsStringUnsafe() != "42" {
		t.Fatalf("expected literal KindObject {\"$numberLong\":\"42\"}, got %+v", got)
	}
}

func TestCompareValuesSQLBytesAndMongoObjectOrder(t *testing.T) {
	// SQL semantics preserves lexicographic byte ordering: {255} > {0, 0}.
	if c, ok := query.CompareValues(query.BytesValue([]byte{255}), query.BytesValue([]byte{0, 0}), query.NullSemanticsSQL); !ok || c <= 0 {
		t.Fatalf("SQL BytesValue({255}) vs BytesValue({0,0}) got (%d, %v), want (>0, true)", c, ok)
	}
	// Mongo semantics uses BSON length-first binary ordering: {255} < {0, 0}.
	if c, ok := query.CompareValues(query.BytesValue([]byte{255}), query.BytesValue([]byte{0, 0}), query.NullSemanticsMongo); !ok || c >= 0 {
		t.Fatalf("Mongo BytesValue({255}) vs BytesValue({0,0}) got (%d, %v), want (<0, true)", c, ok)
	}
	// Mongo object comparison compares value-type rank before field names: {z: 1} < {a: "x"}.
	o1 := query.ObjectValue([]query.Value{query.StringValue("z"), query.Int64Value(1)})
	o2 := query.ObjectValue([]query.Value{query.StringValue("a"), query.StringValue("x")})
	if c, ok := query.CompareValues(o1, o2, query.NullSemanticsMongo); !ok || c >= 0 {
		t.Fatalf("Mongo {z:1} vs {a:\"x\"} got (%d, %v), want (<0, true)", c, ok)
	}
}

func TestCompareForSortPreservesSQLBytesOrder(t *testing.T) {
	if c := query.CompareForSort(query.BytesValue([]byte{255}), query.BytesValue([]byte{0, 0}), query.NullSemanticsSQL, false, false); c <= 0 {
		t.Fatalf("SQL CompareForSort({255}, {0,0}) got %d, want >0", c)
	}
	if c := query.CompareForSort(query.BytesValue([]byte{255}), query.BytesValue([]byte{0, 0}), query.NullSemanticsMongo, false, false); c >= 0 {
		t.Fatalf("Mongo CompareForSort({255}, {0,0}) got %d, want <0", c)
	}
}

func TestSQLMinMaxPreservesLexicographicBytesOrder(t *testing.T) {
	ctx := context.Background()
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sql_bin_minmax",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("sql_bin_minmax")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	b1, _ := bson.Marshal(bson.D{{Key: "_id", Value: "a"}, {Key: "b", Value: bson.Binary{Subtype: 0, Data: []byte{255}}}})
	b2, _ := bson.Marshal(bson.D{{Key: "_id", Value: "b"}, {Key: "b", Value: bson.Binary{Subtype: 0, Data: []byte{0, 0}}}})
	if _, err := col.Insert([]byte("a"), b1); err != nil {
		t.Fatalf("insert a: %v", err)
	}
	if _, err := col.Insert([]byte("b"), b2); err != nil {
		t.Fatalf("insert b: %v", err)
	}
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sql_bin_minmax",
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "mn", Op: query.AggMin, Expr: query.Field("b")},
				{Name: "mx", Op: query.AggMax, Expr: query.Field("b")},
			},
		},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(res.Rows))
	}
	mn := res.Rows[0].Values[0].Bytes
	mx := res.Rows[0].Values[1].Bytes
	if !bytes.Equal(mn, []byte{0, 0}) || !bytes.Equal(mx, []byte{255}) {
		t.Fatalf("SQL MIN/MAX bytes got min=%v max=%v, want min=[0 0] max=[255]", mn, mx)
	}
}

func TestCompareValuesSQLNestedNullTransitivityAndByteArrays(t *testing.T) {
	oNull := query.ObjectValue([]query.Value{query.StringValue("x"), query.NullValue()})
	o1 := query.ObjectValue([]query.Value{query.StringValue("x"), query.Int64Value(1)})
	if c, ok := query.CompareValues(oNull, o1, query.NullSemanticsSQL); !ok || c >= 0 {
		t.Fatalf("SQL {x:null} vs {x:1} got (%d, %v), want (<0, true)", c, ok)
	}
	aNull := query.ArrayValue([]query.Value{query.NullValue()})
	a1 := query.ArrayValue([]query.Value{query.Int64Value(1)})
	if c, ok := query.CompareValues(aNull, a1, query.NullSemanticsSQL); !ok || c >= 0 {
		t.Fatalf("SQL [null] vs [1] got (%d, %v), want (<0, true)", c, ok)
	}
	ab1 := query.ArrayValue([]query.Value{query.BytesValue([]byte{255})})
	ab2 := query.ArrayValue([]query.Value{query.BytesValue([]byte{0, 0})})
	if c, ok := query.CompareValues(ab1, ab2, query.NullSemanticsSQL); !ok || c <= 0 {
		t.Fatalf("SQL [{255}] vs [{0,0}] got (%d, %v), want (>0, true)", c, ok)
	}
}

func TestSQLGroupByBinaryIgnoresSubtype(t *testing.T) {
	ctx := context.Background()
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sql_bin_grp",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("sql_bin_grp")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	b1, _ := bson.Marshal(bson.D{{Key: "_id", Value: "a"}, {Key: "x", Value: bson.Binary{Subtype: 0, Data: []byte{1, 2}}}})
	b2, _ := bson.Marshal(bson.D{{Key: "_id", Value: "b"}, {Key: "x", Value: bson.Binary{Subtype: 128, Data: []byte{1, 2}}}})
	if _, err := col.Insert([]byte("a"), b1); err != nil {
		t.Fatalf("insert a: %v", err)
	}
	if _, err := col.Insert([]byte("b"), b2); err != nil {
		t.Fatalf("insert b: %v", err)
	}
	// Under SQL semantics, identical binary payloads with different subtypes group together.
	cpSQL, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sql_bin_grp",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "x", Expr: query.Field("x")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile SQL: %v", err)
	}
	resSQL, err := cpSQL.Execute(ctx)
	if err != nil {
		t.Fatalf("execute SQL: %v", err)
	}
	if len(resSQL.Rows) != 1 || resSQL.Rows[0].Values[1].I64 != 2 {
		t.Fatalf("SQL GROUP BY binary got %d rows (%+v), want 1 group with cnt=2", len(resSQL.Rows), resSQL.Rows)
	}
	// Under Mongo semantics, different subtypes still remain distinct groups.
	cpMongo, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sql_bin_grp",
		GroupBy: &query.GroupBySpec{
			Keys: []query.NamedExpr{{Name: "x", Expr: query.Field("x")}},
			Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
		},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
	if err != nil {
		t.Fatalf("compile Mongo: %v", err)
	}
	resMongo, err := cpMongo.Execute(ctx)
	if err != nil {
		t.Fatalf("execute Mongo: %v", err)
	}
	if len(resMongo.Rows) != 2 {
		t.Fatalf("Mongo GROUP BY binary got %d rows, want 2 distinct subtype groups", len(resMongo.Rows))
	}
}

func TestSQLArithmeticAndSumOnBSONDateTime(t *testing.T) {
	ctx := context.Background()
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sql_dt_num",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("sql_dt_num")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	raw, _ := bson.Marshal(bson.D{{Key: "_id", Value: "a"}, {Key: "x", Value: bson.DateTime(1000)}})
	if _, err := col.Insert([]byte("a"), raw); err != nil {
		t.Fatalf("insert: %v", err)
	}
	// x + 1 -> 1001
	cpAdd, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sql_dt_num",
		PostProject:    []query.NamedExpr{{Name: "p", Expr: &query.Expr{Kind: query.ExprBinary, BinOp: query.OpAdd, Left: query.Field("x"), Right: query.Lit(query.Int64Value(1))}}},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile add: %v", err)
	}
	resAdd, err := cpAdd.Execute(ctx)
	if err != nil || len(resAdd.Rows) != 1 || resAdd.Rows[0].Values[0].I64 != 1001 {
		t.Fatalf("SQL DateTime + 1 got err=%v rows=%+v, want 1001", err, resAdd.Rows)
	}
	// SUM(x) -> 1000, AVG(x) -> 1000
	cpAgg, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sql_dt_num",
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "s", Op: query.AggSum, Expr: query.Field("x")},
				{Name: "a", Op: query.AggAvg, Expr: query.Field("x")},
			},
		},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile agg: %v", err)
	}
	resAgg, err := cpAgg.Execute(ctx)
	if err != nil || len(resAgg.Rows) != 1 || resAgg.Rows[0].Values[0].I64 != 1000 || resAgg.Rows[0].Values[1].F64 != 1000 {
		t.Fatalf("SQL SUM/AVG DateTime got err=%v rows=%+v, want 1000/1000", err, resAgg.Rows)
	}
}

func TestSQLExtractEpochOnBSONDateTime(t *testing.T) {
	ctx := context.Background()
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sql_dt_extract",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("sql_dt_extract")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	raw, _ := bson.Marshal(bson.D{{Key: "_id", Value: "a"}, {Key: "x", Value: bson.DateTime(1000)}})
	if _, err := col.Insert([]byte("a"), raw); err != nil {
		t.Fatalf("insert: %v", err)
	}
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: "sql_dt_extract",
		PostProject: []query.NamedExpr{
			{Name: "ep", Expr: query.Call("EXTRACT", query.Lit(query.StringValue("epoch")), query.Field("x"))},
		},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil || len(res.Rows) != 1 || res.Rows[0].Values[0].Kind != query.KindInt64 || res.Rows[0].Values[0].I64 != 1000 {
		t.Fatalf("SQL EXTRACT('epoch', DateTime(1000)) got err=%v rows=%+v, want 1000", err, res.Rows)
	}
}
