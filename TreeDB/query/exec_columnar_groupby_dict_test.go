package query

import (
	"context"
	"fmt"
	treedb "github.com/snissn/gomap/TreeDB"
	"math"
	"math/big"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func newTestArenaGroupTable(t *testing.T, op AggOp) *arenaGroupTable {
	t.Helper()
	specs := []compiledAggSpec{{op: op}}
	tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
	if err != nil {
		t.Fatalf("newArenaGroupTable: %v", err)
	}
	return tbl
}

func TestAccumulateDictKeyPart_SingleAggInt64AndOverflow(t *testing.T) {
	dict := [][]byte{[]byte("alpha"), []byte("beta"), []byte("gamma")}
	codes := []int64{0, 1, 0, 2, 1, 0}
	vals := []int64{math.MaxInt64 - 1, -10, 5, 42, 30, 100}

	makeBatch := func() *collections.ProjectedColumnBatch {
		return &collections.ProjectedColumnBatch{
			Rows: len(codes),
			Columns: []collections.ProjectedColumnSlice{
				{
					Kind:      collections.ProjectedColumnString,
					DictBytes: dict,
					DictCodes: codes,
				},
				{
					Kind:   collections.ProjectedColumnInt64,
					Int64s: vals,
				},
			},
		}
	}

	run := func(op AggOp, colSlot int, filtered bool, matched []int) map[string]Value {
		t.Helper()
		tbl := newTestArenaGroupTable(t, op)
		scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		aggs := []fastIntAggSpec{{op: op, colSlot: colSlot}}
		handled, err := accumulateDictKeyPart(makeBatch(), 0, aggs, filtered, matched, tbl, scratch)
		if err != nil {
			t.Fatalf("accumulateDictKeyPart(op=%v, filtered=%v): %v", op, filtered, err)
		}
		if !handled {
			t.Fatalf("expected handled=true for op=%v", op)
		}
		out := make(map[string]Value, len(tbl.entries))
		for i := range tbl.entries {
			k := string(tbl.entries[i].keys[0].Bytes)
			out[k] = tbl.finalizeAgg(&tbl.aggs[i])
		}
		return out
	}

	got := run(AggCountStar, -1, false, nil)
	if got["alpha"].I64 != 3 || got["beta"].I64 != 2 || got["gamma"].I64 != 1 {
		t.Fatalf("COUNT(*) unfiltered got %+v", got)
	}

	got = run(AggCountStar, -1, true, []int{0, 3, 5})
	if got["alpha"].I64 != 2 || got["gamma"].I64 != 1 || len(got) != 2 {
		t.Fatalf("COUNT(*) filtered got %+v", got)
	}

	got = run(AggSum, 1, false, nil)
	wantAlpha := new(big.Int).Add(big.NewInt(math.MaxInt64-1), big.NewInt(105))
	if got["alpha"].Kind != KindUint64 || got["alpha"].U64 != wantAlpha.Uint64() {
		t.Fatalf("alpha sum overflow got %+v want uint64(%d)", got["alpha"], wantAlpha.Uint64())
	}
	if got["beta"].I64 != 20 || got["gamma"].I64 != 42 {
		t.Fatalf("SUM unfiltered beta/gamma got %+v", got)
	}

	got = run(AggMin, 1, false, nil)
	if got["alpha"].I64 != 5 || got["beta"].I64 != -10 || got["gamma"].I64 != 42 {
		t.Fatalf("MIN unfiltered got %+v", got)
	}
	got = run(AggMax, 1, true, []int{1, 2, 4})
	if got["alpha"].I64 != 5 || got["beta"].I64 != 30 || len(got) != 2 {
		t.Fatalf("MAX filtered got %+v", got)
	}
}

func TestAccumulateDictKeyPart_Float64Parity(t *testing.T) {
	dict := [][]byte{[]byte("a"), []byte("b")}
	codes := []int64{0, 1, 0, 1, 0}
	vals := []float64{1.5, math.NaN(), -2.5, 4.0, 10.0}

	makeBatch := func() *collections.ProjectedColumnBatch {
		return &collections.ProjectedColumnBatch{
			Rows: len(codes),
			Columns: []collections.ProjectedColumnSlice{
				{
					Kind:      collections.ProjectedColumnString,
					DictBytes: dict,
					DictCodes: codes,
				},
				{
					Kind:     collections.ProjectedColumnFloat64,
					Float64s: vals,
				},
			},
		}
	}

	for _, op := range []AggOp{AggCount, AggSum, AggAvg, AggMin, AggMax} {
		for _, filtered := range []bool{false, true} {
			var matched []int
			if filtered {
				matched = []int{0, 1, 3, 4}
			}
			tblFast := newTestArenaGroupTable(t, op)
			scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			aggs := []fastIntAggSpec{{op: op, colSlot: 1}}
			handled, err := accumulateDictKeyPart(makeBatch(), 0, aggs, filtered, matched, tblFast, scratch)
			if err != nil {
				t.Fatalf("float fast path op=%v filtered=%v: %v", op, filtered, err)
			}
			if !handled {
				t.Fatalf("expected handled=true for float64 op=%v", op)
			}

			tblRef := newTestArenaGroupTable(t, op)
			rows := []int{0, 1, 2, 3, 4}
			if filtered {
				rows = matched
			}
			for _, r := range rows {
				scratch.GroupKeys[0] = StringBytesValue(dict[codes[r]])
				idx, err := tblRef.findOrCreateGroup(scratch.GroupKeys)
				if err != nil {
					t.Fatalf("ref findOrCreateGroup: %v", err)
				}
				if err := tblRef.updateAggState(&tblRef.aggs[idx], Float64Value(vals[r])); err != nil {
					t.Fatalf("ref updateAggState: %v", err)
				}
			}

			if len(tblFast.entries) != len(tblRef.entries) {
				t.Fatalf("op=%v filtered=%v group count mismatch fast=%d ref=%d", op, filtered, len(tblFast.entries), len(tblRef.entries))
			}
			refMap := make(map[string]Value)
			for i := range tblRef.entries {
				k := string(tblRef.entries[i].keys[0].Bytes)
				refMap[k] = tblRef.finalizeAgg(&tblRef.aggs[i])
			}
			for i := range tblFast.entries {
				k := string(tblFast.entries[i].keys[0].Bytes)
				fv := tblFast.finalizeAgg(&tblFast.aggs[i])
				rv := refMap[k]
				if fv.Kind != rv.Kind {
					t.Fatalf("op=%v filtered=%v key=%q kind mismatch fast=%v ref=%v", op, filtered, k, fv, rv)
				}
				switch fv.Kind {
				case KindInt64:
					if fv.I64 != rv.I64 {
						t.Fatalf("op=%v filtered=%v key=%q fast=%d ref=%d", op, filtered, k, fv.I64, rv.I64)
					}
				case KindFloat64:
					if (math.IsNaN(fv.F64) != math.IsNaN(rv.F64)) || (!math.IsNaN(fv.F64) && math.Abs(fv.F64-rv.F64) > 1e-12) {
						t.Fatalf("op=%v filtered=%v key=%q fast=%v ref=%v", op, filtered, k, fv.F64, rv.F64)
					}
				}
			}
		}
	}
}

func TestAccumulateDictKeyPart_Float64AllNaNGroupAndMemGuard(t *testing.T) {
	dict := [][]byte{[]byte("only_nan"), []byte("normal")}
	codes := []int64{0, 1, 0}
	vals := []float64{math.NaN(), 5.5, math.NaN()}
	batch := &collections.ProjectedColumnBatch{
		Rows: len(codes),
		Columns: []collections.ProjectedColumnSlice{
			{Kind: collections.ProjectedColumnString, DictBytes: dict, DictCodes: codes},
			{Kind: collections.ProjectedColumnFloat64, Float64s: vals},
		},
	}
	for _, op := range []AggOp{AggSum, AggAvg} {
		tbl := newTestArenaGroupTable(t, op)
		scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		handled, err := accumulateDictKeyPart(batch, 0, []fastIntAggSpec{{op: op, colSlot: 1}}, false, nil, tbl, scratch)
		if err != nil || !handled {
			t.Fatalf("op=%v handled=%v err=%v", op, handled, err)
		}
		if len(tbl.entries) != 2 {
			t.Fatalf("op=%v expected 2 groups (preserving all-NaN group), got %d", op, len(tbl.entries))
		}
		got := make(map[string]Value, 2)
		for i := range tbl.entries {
			k := string(tbl.entries[i].keys[0].Bytes)
			got[k] = tbl.finalizeAgg(&tbl.aggs[i])
		}
		if got["only_nan"].Kind != KindNull {
			t.Fatalf("op=%v only_nan group got %+v want KindNull", op, got["only_nan"])
		}
		if got["normal"].F64 != 5.5 {
			t.Fatalf("op=%v normal group got %+v want 5.5", op, got["normal"])
		}
	}

	// Workspace memory guard: tiny maxMemBytes must decline float64 dict-key array
	tblTiny := newTestArenaGroupTable(t, AggSum)
	tblTiny.maxMemBytes = 64
	scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
	handled, err := accumulateDictKeyPart(batch, 0, []fastIntAggSpec{{op: AggSum, colSlot: 1}}, false, nil, tblTiny, scratch)
	if err != nil {
		t.Fatalf("tiny budget err: %v", err)
	}
	if handled {
		t.Fatalf("expected handled=false when float64 workspace exceeds maxMemBytes/2")
	}
}

func TestAccumulateDictKeyPart_Float64SubtotalOverflowFallsBack(t *testing.T) {
	dict := [][]byte{[]byte("g1")}
	makeBatch := func(vals ...float64) *collections.ProjectedColumnBatch {
		codes := make([]int64, len(vals))
		return &collections.ProjectedColumnBatch{
			Rows: len(vals),
			Columns: []collections.ProjectedColumnSlice{
				{Kind: collections.ProjectedColumnString, DictBytes: dict, DictCodes: codes},
				{Kind: collections.ProjectedColumnFloat64, Float64s: vals},
			},
		}
	}

	// Case 1: [MaxFloat64] then [MaxFloat64, -MaxFloat64] (zero subtotal, but serial prefix overflows to +Inf).
	for _, op := range []AggOp{AggSum, AggAvg} {
		tbl := newTestArenaGroupTable(t, op)
		scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		aggs := []fastIntAggSpec{{op: op, colSlot: 1}}

		b1 := makeBatch(math.MaxFloat64)
		handled, err := accumulateDictKeyPart(b1, 0, aggs, false, nil, tbl, scratch)
		if err != nil || handled {
			t.Fatalf("op=%v [MaxFloat64] expected handled=false err=nil, got handled=%v err=%v", op, handled, err)
		}
		// Apply batch 1 via row-based reducer.
		scratch.GroupKeys[0] = StringBytesValue(dict[0])
		idx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			t.Fatalf("findOrCreateGroup: %v", err)
		}
		if err := tbl.updateAggState(&tbl.aggs[idx], Float64Value(math.MaxFloat64)); err != nil {
			t.Fatalf("updateAggState b1: %v", err)
		}

		// Batch 2 has zero subtotal but must decline so row-based fallback preserves +Inf prefix overflow.
		b2 := makeBatch(math.MaxFloat64, -math.MaxFloat64)
		handled, err = accumulateDictKeyPart(b2, 0, aggs, false, nil, tbl, scratch)
		if err != nil || handled {
			t.Fatalf("op=%v cancelling prefix batch expected handled=false err=nil, got handled=%v err=%v", op, handled, err)
		}
		if tbl.aggs[0].sumFloat() != math.MaxFloat64 || tbl.aggs[0].count != 1 {
			t.Fatalf("op=%v tbl mutated on fallback: sum=%v count=%d", op, tbl.aggs[0].sumFloat(), tbl.aggs[0].count)
		}
		for _, v := range b2.Columns[1].Float64s {
			if err := tbl.updateAggState(&tbl.aggs[0], Float64Value(v)); err != nil {
				t.Fatalf("updateAggState b2: %v", err)
			}
		}
		got := tbl.finalizeAgg(&tbl.aggs[0])
		if got.Kind != KindFloat64 || !math.IsInf(got.F64, 1) {
			t.Fatalf("op=%v finalized fallback got %+v want +Inf", op, got)
		}
	}

	// Case 2: Cross-batch existing-state bound: batch 1 [0.4*MaxFloat64] succeeds on fast path;
	// batch 2 [0.2*MaxFloat64, -0.2*MaxFloat64] has absSum=0.4*MaxFloat64 (<= MaxFloat64/2) and subtotal=0,
	// but |existing| + absSum = 0.8*MaxFloat64 > MaxFloat64/2, so fast path must decline without mutating tbl.
	for _, op := range []AggOp{AggSum, AggAvg} {
		tbl := newTestArenaGroupTable(t, op)
		scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		aggs := []fastIntAggSpec{{op: op, colSlot: 1}}

		b1 := makeBatch(0.4 * math.MaxFloat64)
		handled, err := accumulateDictKeyPart(b1, 0, aggs, false, nil, tbl, scratch)
		if err != nil || !handled {
			t.Fatalf("op=%v [0.4*Max] expected handled=true err=nil, got handled=%v err=%v", op, handled, err)
		}
		b2 := makeBatch(0.2*math.MaxFloat64, -0.2*math.MaxFloat64)
		handled, err = accumulateDictKeyPart(b2, 0, aggs, false, nil, tbl, scratch)
		if err != nil || handled {
			t.Fatalf("op=%v cross-batch bound expected handled=false err=nil, got handled=%v err=%v", op, handled, err)
		}
		if tbl.aggs[0].sumFloat() != 0.4*math.MaxFloat64 || tbl.aggs[0].count != 1 {
			t.Fatalf("op=%v tbl mutated on cross-batch fallback: sum=%v count=%d", op, tbl.aggs[0].sumFloat(), tbl.aggs[0].count)
		}
	}

	// Case 3: Multi-agg path (COUNT(*) + SUM(v)) cross-batch existing-state bound.
	specs := []compiledAggSpec{{op: AggCountStar}, {op: AggSum}}
	tblMulti, err := newArenaGroupTable(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
	if err != nil {
		t.Fatalf("newArenaGroupTable multi: %v", err)
	}
	scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
	multiAggs := []fastIntAggSpec{{op: AggCountStar, colSlot: -1}, {op: AggSum, colSlot: 1}}
	handled, err := accumulateDictKeyPart(makeBatch(0.4*math.MaxFloat64), 0, multiAggs, false, nil, tblMulti, scratch)
	if err != nil || !handled {
		t.Fatalf("multi batch 1 expected handled=true err=nil, got handled=%v err=%v", handled, err)
	}
	handled, err = accumulateDictKeyPart(makeBatch(0.2*math.MaxFloat64, -0.2*math.MaxFloat64), 0, multiAggs, false, nil, tblMulti, scratch)
	if err != nil || handled {
		t.Fatalf("multi batch 2 expected handled=false err=nil, got handled=%v err=%v", handled, err)
	}
	if tblMulti.aggs[0].count != 1 || tblMulti.aggs[1].sumFloat() != 0.4*math.MaxFloat64 || tblMulti.aggs[1].count != 1 {
		t.Fatalf("multi tbl mutated on fallback: count=%d sum=%v sumCount=%d", tblMulti.aggs[0].count, tblMulti.aggs[1].sumFloat(), tblMulti.aggs[1].count)
	}
}

func TestColumnarProjectedFloat64AndFloat32MultiAggParity(t *testing.T) {
	ctx := context.Background()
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

	cols := []collections.ColumnStoreColumn{
		{Name: "grp", Path: "grp", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "f64", Path: "f64", ValueType: collections.ColumnStoreValueDouble, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "f32", Path: "f32", ValueType: collections.ColumnStoreValueFloat32, Owner: collections.TypedStorageOwnerColumnPart},
	}
	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:  collections.DocumentFormatJSON,
		RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
		Columns:         cols,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "flt_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("flt_col")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const n = 2000
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	wantSum64 := make(map[string]float64)
	wantMin64 := make(map[string]float64)
	wantMax64 := make(map[string]float64)
	wantSum32 := make(map[string]float64)
	wantCnt := make(map[string]int64)
	for i := 0; i < n; i++ {
		g := fmt.Sprintf("g%d", i%17)
		v64 := float64(i%100-50) * 1.25
		v32 := float32(float64(i%40-20) * 0.5)
		ids[i] = []byte(fmt.Sprintf("%06d", i))
		docs[i] = []byte(fmt.Sprintf(`{"grp":%q,"f64":%.6f,"f32":%.6f}`, g, v64, v32))
		if wantCnt[g] == 0 {
			wantMin64[g] = v64
			wantMax64[g] = v64
		} else {
			if v64 < wantMin64[g] {
				wantMin64[g] = v64
			}
			if v64 > wantMax64[g] {
				wantMax64[g] = v64
			}
		}
		wantSum64[g] += v64
		wantSum32[g] += float64(v32)
		wantCnt[g]++
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	plan := QueryPlan{
		CollectionName: "flt_col",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "s64", Op: AggSum, Expr: Field("f64")},
				{Name: "mn64", Op: AggMin, Expr: Field("f64")},
				{Name: "mx64", Op: AggMax, Expr: Field("f64")},
				{Name: "s32", Op: AggSum, Expr: Field("f32")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	cp, err := Compile(col, nil, plan, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Stats.Route != RouteColumnarScan {
		t.Fatalf("expected RouteColumnarScan, got %s", res.Stats.Route)
	}
	if len(res.Rows) != len(wantCnt) {
		t.Fatalf("rows=%d want %d", len(res.Rows), len(wantCnt))
	}
	for _, row := range res.Rows {
		g := row.Values[0].AsString()
		if got := row.Values[1].I64; got != wantCnt[g] {
			t.Fatalf("%s cnt=%d want %d", g, got, wantCnt[g])
		}
		if got, _ := row.Values[2].AsFloat64(); math.Abs(got-wantSum64[g]) > 1e-6 {
			t.Fatalf("%s sum64=%v want %v", g, got, wantSum64[g])
		}
		if got, _ := row.Values[3].AsFloat64(); got != wantMin64[g] {
			t.Fatalf("%s min64=%v want %v", g, got, wantMin64[g])
		}
		if got, _ := row.Values[4].AsFloat64(); got != wantMax64[g] {
			t.Fatalf("%s max64=%v want %v", g, got, wantMax64[g])
		}
		if got, _ := row.Values[5].AsFloat64(); math.Abs(got-wantSum32[g]) > 1e-4 {
			t.Fatalf("%s sum32=%v want %v", g, got, wantSum32[g])
		}
	}
}

func TestColumnarNullableAndFilteredFloat64Float32MultiAggParity(t *testing.T) {
	ctx := context.Background()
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

	cols := []collections.ColumnStoreColumn{
		{Name: "grp", Path: "grp", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart, Dictionary: true, Nullable: true},
		{Name: "f64", Path: "f64", ValueType: collections.ColumnStoreValueDouble, Owner: collections.TypedStorageOwnerColumnPart, Nullable: true},
		{Name: "f32", Path: "f32", ValueType: collections.ColumnStoreValueFloat32, Owner: collections.TypedStorageOwnerColumnPart, Nullable: true},
		{Name: "i64", Path: "i64", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart, Nullable: true},
		{Name: "flag", Path: "flag", ValueType: collections.ColumnStoreValueBool, Owner: collections.TypedStorageOwnerColumnPart, Nullable: true},
	}
	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:  collections.DocumentFormatJSON,
		RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
		Columns:         cols,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "flt_nullable", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("flt_nullable")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const n = 2000
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	wantUnfilteredSum64 := make(map[string]float64)
	wantFilteredSum64 := make(map[string]float64)
	wantFilteredCnt64 := make(map[string]int64)
	wantFilteredSum32 := make(map[string]float64)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%06d", i))
		g := fmt.Sprintf("g%02d", i%10)
		flag := (i % 3) != 0
		f64Null := (i % 17) == 0
		f32Null := (i % 19) == 0
		v64 := float64(i%100)*0.5 + 1.25
		v32 := float32(i%50)*0.25 + 0.5
		if f64Null && f32Null {
			docs[i] = []byte(fmt.Sprintf(`{"grp":%q,"f64":null,"f32":null,"i64":%d,"flag":%t}`, g, i, flag))
		} else if f64Null {
			docs[i] = []byte(fmt.Sprintf(`{"grp":%q,"f64":null,"f32":%.4f,"i64":%d,"flag":%t}`, g, v32, i, flag))
		} else if f32Null {
			docs[i] = []byte(fmt.Sprintf(`{"grp":%q,"f64":%.4f,"f32":null,"i64":%d,"flag":%t}`, g, v64, i, flag))
		} else {
			docs[i] = []byte(fmt.Sprintf(`{"grp":%q,"f64":%.4f,"f32":%.4f,"i64":%d,"flag":%t}`, g, v64, v32, i, flag))
		}
		if !f64Null {
			wantUnfilteredSum64[g] += v64
		}
		if i >= 500 && flag {
			if !f64Null {
				wantFilteredSum64[g] += v64
				wantFilteredCnt64[g]++
			}
			if !f32Null {
				wantFilteredSum32[g] += float64(v32)
			}
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// 1. Unfiltered GROUP BY on nullable columns.
	planUnfiltered := QueryPlan{
		CollectionName: "flt_nullable",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{
				{Name: "sum64", Op: AggSum, Expr: Field("f64")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	cpUnf, err := Compile(col, nil, planUnfiltered, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile unfiltered: %v", err)
	}
	resUnf, err := cpUnf.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute unfiltered: %v", err)
	}
	if resUnf.Stats.Route != RouteColumnarScan {
		t.Fatalf("unfiltered route=%s want %s", resUnf.Stats.Route, RouteColumnarScan)
	}
	if len(resUnf.Rows) != len(wantUnfilteredSum64) {
		t.Fatalf("unfiltered group count=%d want %d", len(resUnf.Rows), len(wantUnfilteredSum64))
	}
	for _, r := range resUnf.Rows {
		g := r.Values[0].AsString()
		got, _ := r.Values[1].AsFloat64()
		if math.Abs(got-wantUnfilteredSum64[g]) > 1e-6 {
			t.Fatalf("unfiltered grp=%s sum64=%v want %v", g, got, wantUnfilteredSum64[g])
		}
	}

	// 2. Filtered GROUP BY (i64 >= 500 AND flag = true) on nullable float64/float32/dict.
	planFiltered := QueryPlan{
		CollectionName: "flt_nullable",
		Filter: And(
			Gte(Field("i64"), Lit(Int64Value(500))),
			Eq(Field("flag"), Lit(BoolValue(true))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{
				{Name: "sum64", Op: AggSum, Expr: Field("f64")},
				{Name: "cnt64", Op: AggCount, Expr: Field("f64")},
				{Name: "sum32", Op: AggSum, Expr: Field("f32")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	cpFlt, err := Compile(col, nil, planFiltered, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile filtered: %v", err)
	}
	resFlt, err := cpFlt.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute filtered: %v", err)
	}
	if resFlt.Stats.Route != RouteColumnarScan {
		t.Fatalf("filtered route=%s want %s", resFlt.Stats.Route, RouteColumnarScan)
	}
	if len(resFlt.Rows) != len(wantFilteredSum64) {
		t.Fatalf("filtered group count=%d want %d", len(resFlt.Rows), len(wantFilteredSum64))
	}
	for _, r := range resFlt.Rows {
		g := r.Values[0].AsString()
		got64, _ := r.Values[1].AsFloat64()
		if math.Abs(got64-wantFilteredSum64[g]) > 1e-6 {
			t.Fatalf("filtered grp=%s sum64=%v want %v", g, got64, wantFilteredSum64[g])
		}
		if r.Values[2].I64 != wantFilteredCnt64[g] {
			t.Fatalf("filtered grp=%s cnt64=%d want %d", g, r.Values[2].I64, wantFilteredCnt64[g])
		}
		got32, _ := r.Values[3].AsFloat64()
		if math.Abs(got32-wantFilteredSum32[g]) > 1e-3 {
			t.Fatalf("filtered grp=%s sum32=%v want %v", g, got32, wantFilteredSum32[g])
		}
	}
}
