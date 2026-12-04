package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"unsafe"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func openInternalTestCollection(t testing.TB, format collections.DocumentFormat) (*collections.Collection, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileFast, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "items",
		Options: collections.CollectionOptions{DocumentFormat: format},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("open collection: %v", err)
	}
	return col, func() {
		_ = mgr.Close()
		_ = cleanup()
	}
}

func TestAggStateCompactLayout(t *testing.T) {
	if got := unsafe.Sizeof(aggState{}); got > 24 {
		t.Fatalf("aggState size = %d bytes, want <= 24 bytes", got)
	}
}

func TestFastCountStarZeroPayloadRead(t *testing.T) {
	col, cleanup := openInternalTestCollection(t, collections.DocumentFormatJSON)
	defer cleanup()

	ctx := context.Background()
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "c1", Op: AggCountStar},
				{Name: "c2", Op: AggCountStar},
			},
		},
	}

	// Empty collection must return 1 row with count 0 and 0 primary doc reads.
	cp, err := Compile(col, nil, plan, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile empty: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("exec empty: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 0 || res.Rows[0].Values[1].I64 != 0 {
		t.Fatalf("empty count = %+v, want [0, 0]", res.Rows)
	}
	if res.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("empty PrimaryDocsRead = %d, want 0", res.Stats.PrimaryDocsRead)
	}

	// Insert 50 docs.
	ids := make([][]byte, 50)
	docs := make([][]byte, 50)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"v":%d}`, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	res, err = cp.Execute(ctx)
	if err != nil {
		t.Fatalf("exec 50: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 50 || res.Rows[0].Values[1].I64 != 50 {
		t.Fatalf("count 50 = %+v, want [50, 50]", res.Rows)
	}
	if res.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("50 PrimaryDocsRead = %d, want 0", res.Stats.PrimaryDocsRead)
	}

	// Delete 7 docs and verify exactness.
	for i := 0; i < 7; i++ {
		if err := col.Delete(ids[i]); err != nil {
			t.Fatalf("delete %d: %v", i, err)
		}
	}
	res, err = cp.Execute(ctx)
	if err != nil {
		t.Fatalf("exec 43: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 43 {
		t.Fatalf("count 43 = %+v, want [43]", res.Rows)
	}

	// MaxScanDocs must still enforce ErrScanLimitExceeded.
	cpLimited, err := Compile(col, nil, plan, QueryOptions{NullSemantics: NullSemanticsSQL, MaxScanDocs: 10})
	if err != nil {
		t.Fatalf("compile limited: %v", err)
	}
	if _, err := cpLimited.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
	}

	// Huge MaxScanDocs (math.MaxInt64) must not overflow CountDocuments limit+1.
	cpHugeLimit, err := Compile(col, nil, plan, QueryOptions{NullSemantics: NullSemanticsSQL, MaxScanDocs: math.MaxInt64})
	if err != nil {
		t.Fatalf("compile huge limit: %v", err)
	}
	res, err = cpHugeLimit.Execute(ctx)
	if err != nil {
		t.Fatalf("exec huge limit: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 43 {
		t.Fatalf("huge limit count = %+v, want [43]", res.Rows)
	}
}

func TestGroupByFastAggArithAndTopK(t *testing.T) {
	col, cleanup := openInternalTestCollection(t, collections.DocumentFormatJSON)
	defer cleanup()

	// Insert 200 distinct groups + mixed int/float/null rows.
	var ids, docs [][]byte
	for g := 0; g < 100; g++ {
		reps := (g % 5) + 1
		for r := 0; r < reps; r++ {
			id := fmt.Sprintf("g%03d-r%d", g, r)
			doc := fmt.Sprintf(`{"g":%d,"x":%d,"s":"val-%03d"}`, g, g*10+r, g)
			ids = append(ids, []byte(id))
			docs = append(docs, []byte(doc))
		}
	}
	// Also add a group with float and null x to verify fallback from int64 fast path.
	ids = append(ids, []byte("g999-a"), []byte("g999-b"), []byte("g999-c"))
	docs = append(docs,
		[]byte(`{"g":999,"x":10,"s":"float-mix"}`),
		[]byte(`{"g":999,"x":2.5,"s":"float-mix"}`),
		[]byte(`{"g":999,"x":null,"s":"float-mix"}`),
	)
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	ctx := context.Background()

	// 1. Test SUM(x+5), SUM(x-1), SUM(2*x), AVG(x+1), MIN(s), MAX(s), COUNT(DISTINCT x)
	//    with ORDER BY + LIMIT + OFFSET (triggers Top-K heap path since keep*4 < 101).
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "g", Expr: Field("g")}},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_add", Op: AggSum, Expr: Bin(OpAdd, Field("x"), Lit(Int64Value(5)))},
				{Name: "sum_sub", Op: AggSum, Expr: Bin(OpSub, Field("x"), Lit(Int64Value(1)))},
				{Name: "sum_mul", Op: AggSum, Expr: Bin(OpMul, Lit(Int64Value(2)), Field("x"))},
				{Name: "avg_add", Op: AggAvg, Expr: Bin(OpAdd, Field("x"), Lit(Int64Value(1)))},
				{Name: "min_s", Op: AggMin, Expr: Field("s")},
				{Name: "dist_x", Op: AggCountDistinct, Expr: Field("x")},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("g"), Desc: false},
		},
		Offset: 2,
		Limit:  5,
	}

	cpPar, err := Compile(col, nil, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		t.Fatalf("compile parallel: %v", err)
	}
	resPar, err := cpPar.Execute(ctx)
	if err != nil {
		t.Fatalf("exec parallel: %v", err)
	}
	cpSeq, err := Compile(col, nil, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
	if err != nil {
		t.Fatalf("compile seq: %v", err)
	}
	resSeq, err := cpSeq.Execute(ctx)
	if err != nil {
		t.Fatalf("exec seq: %v", err)
	}
	if len(resPar.Rows) != 5 || len(resSeq.Rows) != 5 {
		t.Fatalf("got %d / %d rows, want 5", len(resPar.Rows), len(resSeq.Rows))
	}
	for i := range resPar.Rows {
		for j := range resPar.Rows[i].Values {
			if !ValuesEqualForGroup(resPar.Rows[i].Values[j], resSeq.Rows[i].Values[j], NullSemanticsSQL) {
				t.Fatalf("row %d col %d mismatch: par=%+v seq=%+v", i, j, resPar.Rows[i].Values[j], resSeq.Rows[i].Values[j])
			}
		}
	}
	// Groups with reps==5 are g = 4, 9, 14, 19, 24, 29, 34, ...
	// Offset=2 -> g = 14, 19, 24, 29, 34.
	wantG := []int64{14, 19, 24, 29, 34}
	for i, wg := range wantG {
		if resPar.Rows[i].Values[0].I64 != wg || resPar.Rows[i].Values[1].I64 != 5 {
			t.Fatalf("row %d: got g=%d cnt=%d, want g=%d cnt=5", i, resPar.Rows[i].Values[0].I64, resPar.Rows[i].Values[1].I64, wg)
		}
		// x values for g: 10*g + {0,1,2,3,4} -> sum(x) = 50*g + 10; sum(x+5) = 50*g + 35
		if got := resPar.Rows[i].Values[2].I64; got != 50*wg+35 {
			t.Fatalf("row %d sum(x+5) = %d, want %d", i, got, 50*wg+35)
		}
	}

	// 2. Verify float + null fallback group (g == 999).
	planFloat := QueryPlan{
		Filter: Bin(OpEq, Field("g"), Lit(Int64Value(999))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "sum_add", Op: AggSum, Expr: Bin(OpAdd, Field("x"), Lit(Int64Value(5)))},
				{Name: "avg_add", Op: AggAvg, Expr: Bin(OpAdd, Field("x"), Lit(Int64Value(1)))},
			},
		},
	}
	cpF, err := Compile(col, nil, planFloat, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile float: %v", err)
	}
	resF, err := cpF.Execute(ctx)
	if err != nil {
		t.Fatalf("exec float: %v", err)
	}
	// (10+5) + (2.5+5) = 22.5; avg((10+1), (2.5+1)) = (11 + 3.5)/2 = 7.25
	if got := resF.Rows[0].Values[0].F64; math.Abs(got-22.5) > 1e-9 {
		t.Fatalf("float sum_add = %v, want 22.5", got)
	}
	if got := resF.Rows[0].Values[1].F64; math.Abs(got-7.25) > 1e-9 {
		t.Fatalf("float avg_add = %v, want 7.25", got)
	}
}

func TestLikeFastPathParity(t *testing.T) {
	patterns := []struct {
		pat      string
		foldCase bool
		wantKind likeFastKind
	}{
		{"", false, likeFastExact},
		{"%", false, likeFastMatchAll},
		{"%%%", false, likeFastMatchAll},
		{"google", false, likeFastExact},
		{"google%", false, likeFastPrefix},
		{"%google", false, likeFastSuffix},
		{"%google%", false, likeFastContains},
		{"%%google%%", false, likeFastContains},
		{"%goo_le%", false, likeFastGeneral},
		{"%goo%le%", false, likeFastGeneral},
		{"%google%", true, likeFastGeneral},
	}
	inputs := []string{"", "google", "Google", "https://www.google.com/search", "google.com", "mygoogle", "gooxle"}
	arena := NewByteArena(4096)
	defer arena.Release()

	for _, tc := range patterns {
		gotKind, _ := classifyLikePattern([]byte(tc.pat), tc.foldCase)
		if gotKind != tc.wantKind {
			t.Fatalf("classifyLikePattern(%q, %v) = %v, want %v", tc.pat, tc.foldCase, gotKind, tc.wantKind)
		}
		ce, err := CompileExpr(&Expr{
			Kind:            ExprLike,
			Child:           Field("s"),
			Pattern:         tc.pat,
			CaseInsensitive: tc.foldCase,
		}, func(string) int { return 0 }, nil)
		if err != nil {
			t.Fatalf("compile %q: %v", tc.pat, err)
		}
		for _, in := range inputs {
			got, err := ce.Eval([]Value{StringValue(in)}, RowMeta{}, arena, NullSemanticsSQL)
			if err != nil {
				t.Fatalf("eval %q on %q: %v", tc.pat, in, err)
			}
			want := matchSQLLike([]byte(in), []byte(tc.pat), tc.foldCase)
			if got.Kind != KindBool || got.Bool != want {
				t.Fatalf("LIKE(%q, %q, fold=%v) = %v, want %v", in, tc.pat, tc.foldCase, got.Bool, want)
			}
		}
	}
}

func TestGroupByTopKHugeLimitNoOverflow(t *testing.T) {
	col, cleanup := openInternalTestCollection(t, collections.DocumentFormatJSON)
	defer cleanup()

	if _, err := col.InsertBatch([][]byte{[]byte("doc-1")}, [][]byte{[]byte(`{"g":1,"x":42}`)}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		offset int
		limit  int
		want   int
	}{
		{name: "limit_mul4_overflow", offset: 0, limit: 4611686018427387904, want: 1},
		{name: "limit_max_int", offset: 0, limit: math.MaxInt, want: 1},
		{name: "offset_plus_limit_overflow", offset: 1, limit: math.MaxInt, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "g", Expr: Field("g")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("cnt"), Desc: true}},
				Offset:  tc.offset,
				Limit:   tc.limit,
			}
			cp, err := Compile(col, nil, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec: %v", err)
			}
			if len(res.Rows) != tc.want {
				t.Fatalf("got %d rows, want %d", len(res.Rows), tc.want)
			}
		})
	}
}
