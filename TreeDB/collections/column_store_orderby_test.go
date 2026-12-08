package collections

import (
	"math"
	"slices"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func TestOrderBy_MultiKeyPermutationAndNullsLast(t *testing.T) {
	// 6 rows with multi-key (tenant ASC, score DESC, tag ASC) and NULLs.
	keys := []OrderByColumnData{
		{
			Name:  "tenant",
			Kind:  OrderByKindInt64,
			Nulls: []bool{false, true, false, false, false, true},
			Int64: []int64{2, 0, 1, 1, 1, 0},
		},
		{
			Name:    "score",
			Kind:    OrderByKindFloat64,
			Desc:    true,
			Nulls:   []bool{false, false, false, true, false, false},
			Float64: []float64{10.5, 5.0, 20.0, 0.0, 20.0, 99.0},
		},
		{
			Name:   "tag",
			Kind:   OrderByKindString,
			String: []string{"z", "b", "beta", "alpha", "alpha", "a"},
		},
	}

	perm, err := ComputeOrderByPermutation(6, keys)
	if err != nil {
		t.Fatalf("ComputeOrderByPermutation: %v", err)
	}
	// Expected order:
	// tenant=1: row 4 (score=20, tag="alpha"), row 2 (score=20, tag="beta"), row 3 (score=NULL -> NULLs last)
	// tenant=2: row 0 (score=10.5, tag="z")
	// tenant=NULL (NULLs last): row 5 (score=99, DESC -> first), row 1 (score=5)
	want := []int{4, 2, 3, 0, 5, 1}
	if !slices.Equal(perm, want) {
		t.Fatalf("perm = %v, want %v", perm, want)
	}

	// Verify ApplyOrderByPermutationToColumnData.
	tenantCopy := keys[0]
	if err := ApplyOrderByPermutationToColumnData(&tenantCopy, perm); err != nil {
		t.Fatalf("ApplyOrderByPermutationToColumnData: %v", err)
	}
	wantNulls := []bool{false, false, false, false, true, true}
	if !slices.Equal(tenantCopy.Nulls, wantNulls) {
		t.Fatalf("permuted nulls = %v, want %v", tenantCopy.Nulls, wantNulls)
	}
}

func TestOrderBy_EmptyKeysPreservesIdentity(t *testing.T) {
	perm, err := ComputeOrderByPermutation(5, nil)
	if err != nil {
		t.Fatalf("ComputeOrderByPermutation(empty): %v", err)
	}
	want := []int{0, 1, 2, 3, 4}
	if !slices.Equal(perm, want) {
		t.Fatalf("empty keys perm = %v, want identity %v", perm, want)
	}
}

func TestOrderBy_AllTypesUint64BoolFloatNaNAndDeterministicTieBreak(t *testing.T) {
	// Test uint64, bool, float64 (-0.0, +0.0, NaN), and deterministic tie-breaking.
	keys := []OrderByColumnData{
		{
			Name:   "u",
			Kind:   OrderByKindUint64,
			Uint64: []uint64{1 << 63, 1, 1, 1},
		},
		{
			Name: "b",
			Kind: OrderByKindBool,
			Bool: []bool{false, true, false, false},
		},
		{
			Name:    "f",
			Kind:    OrderByKindFloat64,
			Float64: []float64{1.0, 2.0, math.NaN(), math.Copysign(0, -1)},
		},
	}
	perm, err := ComputeOrderByPermutation(4, keys)
	if err != nil {
		t.Fatalf("ComputeOrderByPermutation: %v", err)
	}
	// row 3: u=1, b=false, f=-0.0
	// row 2: u=1, b=false, f=NaN (NaN sorts after finite values)
	// row 1: u=1, b=true,  f=2.0
	// row 0: u=1<<63
	want := []int{3, 2, 1, 0}
	if !slices.Equal(perm, want) {
		t.Fatalf("perm = %v, want %v", perm, want)
	}

	// Deterministic tie-break: all equal keys keep original index order.
	tieKeys := []OrderByColumnData{
		{Name: "x", Kind: OrderByKindInt64, Int64: []int64{7, 7, 7, 7}},
	}
	tiePerm, err := ComputeOrderByPermutation(4, tieKeys)
	if err != nil {
		t.Fatalf("tie perm: %v", err)
	}
	if !slices.Equal(tiePerm, []int{0, 1, 2, 3}) {
		t.Fatalf("tie perm = %v, want [0 1 2 3]", tiePerm)
	}
}

func TestOrderBy_MergeOrderedRowStreams(t *testing.T) {
	// 3 pre-sorted streams on (k1 int64 ASC, k2 string ASC) with NULLs last.
	s0 := []OrderByColumnData{
		{Name: "k1", Kind: OrderByKindInt64, Int64: []int64{1, 5, 0}, Nulls: []bool{false, false, true}},
		{Name: "k2", Kind: OrderByKindString, String: []string{"b", "a", "z"}},
	}
	s1 := []OrderByColumnData{
		{Name: "k1", Kind: OrderByKindInt64, Int64: []int64{1, 3}},
		{Name: "k2", Kind: OrderByKindString, String: []string{"a", "m"}},
	}
	s2 := []OrderByColumnData{
		{Name: "k1", Kind: OrderByKindInt64, Int64: []int64{1, 5}},
		{Name: "k2", Kind: OrderByKindString, String: []string{"b", "a"}},
	}

	merged, err := MergeOrderedRowStreams([][]OrderByColumnData{s0, s1, s2}, []int{3, 2, 2})
	if err != nil {
		t.Fatalf("MergeOrderedRowStreams: %v", err)
	}
	want := []OrderByMergeSource{
		{StreamIndex: 1, RowIndex: 0}, // (1, "a")
		{StreamIndex: 0, RowIndex: 0}, // (1, "b") - stream 0 before stream 2
		{StreamIndex: 2, RowIndex: 0}, // (1, "b")
		{StreamIndex: 1, RowIndex: 1}, // (3, "m")
		{StreamIndex: 0, RowIndex: 1}, // (5, "a") - stream 0 before stream 2
		{StreamIndex: 2, RowIndex: 1}, // (5, "a")
		{StreamIndex: 0, RowIndex: 2}, // (NULL, "z") - NULLs last
	}
	if !slices.Equal(merged, want) {
		t.Fatalf("merged = %+v, want %+v", merged, want)
	}
}

func TestOrderBy_RowSchemaValidationAndRowBatchExtraction(t *testing.T) {
	validSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "tenant", Type: RowColInt64},
			{Name: "name", Type: RowColString, Nullable: true},
			{Name: "payload", Type: RowColJSON, Nullable: true},
		},
		ColumnStoreOrderBy: []string{"tenant", "name"},
	}
	if err := ValidateRowSchema(validSchema); err != nil {
		t.Fatalf("ValidateRowSchema(valid): %v", err)
	}
	cloned := copyRowSchema(validSchema)
	if !rowSchemaEqual(validSchema, cloned) {
		t.Fatal("copyRowSchema did not preserve ColumnStoreOrderBy equality")
	}

	// Unknown column rejected.
	badUnknown := copyRowSchema(validSchema)
	badUnknown.ColumnStoreOrderBy = []string{"nonexistent"}
	if err := ValidateRowSchema(badUnknown); err == nil {
		t.Fatal("expected error for unknown ColumnStoreOrderBy column")
	}

	// Duplicate column rejected.
	badDup := copyRowSchema(validSchema)
	badDup.ColumnStoreOrderBy = []string{"tenant", "tenant"}
	if err := ValidateRowSchema(badDup); err == nil {
		t.Fatal("expected error for duplicate ColumnStoreOrderBy column")
	}

	// Non-orderable JSON column rejected.
	badJSON := copyRowSchema(validSchema)
	badJSON.ColumnStoreOrderBy = []string{"payload"}
	if err := ValidateRowSchema(badJSON); err == nil {
		t.Fatal("expected error for JSON ColumnStoreOrderBy column")
	}

	// Extract OrderByColumnData from row batch and sort.
	rows := [][]RowValue{
		{RowInt64(2), RowString("b"), RowNull()},
		{RowInt64(1), RowNull(), RowNull()},
		{RowInt64(1), RowString("a"), RowNull()},
	}
	cols, err := OrderByColumnDataFromRowBatch(validSchema, validSchema.ColumnStoreOrderBy, rows)
	if err != nil {
		t.Fatalf("OrderByColumnDataFromRowBatch: %v", err)
	}
	perm, err := ComputeOrderByPermutation(len(rows), cols)
	if err != nil {
		t.Fatalf("ComputeOrderByPermutation: %v", err)
	}
	if !slices.Equal(perm, []int{2, 1, 0}) {
		t.Fatalf("row batch perm = %v, want [2 1 0]", perm)
	}
}

func TestOrderBy_TypedColumnAdapterZoneMapWiring(t *testing.T) {
	opts := typedcolumn.Options{
		SchemaVersion: 1,
		SchemaMode:    typedcolumn.ColumnSchemaFixed,
		Columns: []typedcolumn.ColumnDefinition{
			{Name: "id", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingDeltaVarint},
			{Name: "ts", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64},
		},
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           typedcolumn.SortKey{Columns: []typedcolumn.SortKeyColumn{{Column: "ts", Direction: typedcolumn.SortKeyAsc}}},
		PartPolicy:        typedcolumn.ColumnPartPolicy{RowsPerGranule: 10},
	}
	ids := make([]int64, 40)
	ts := make([]int64, 40)
	for i := 0; i < 40; i++ {
		ids[i] = int64(i + 1)
		ts[i] = int64(1000 + i*10) // 1000..1390 across 4 sorted granules
	}
	part, err := typedcolumn.BuildColumnPart(7, opts, typedcolumn.Batch{
		Rows: 40,
		Columns: map[string][]int64{
			"id": ids,
			"ts": ts,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	adapterPart := &typedColumnAdapterPart{
		Part: part,
		Columns: []typedColumnAdapterColumn{
			{
				Field:      TypedStorageField{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64},
				Definition: opts.Columns[1],
			},
		},
	}

	// Part-level prune via wired EvalTypedColumnAdapterPartZoneMap: ts > 2000 -> false!
	if EvalTypedColumnAdapterPartZoneMap(adapterPart, []ColumnZonePredicate{
		{Column: "ts", Op: ColumnZoneOpGt, IntVal: 2000},
	}) {
		t.Fatal("expected part with ts in [1000,1390] to be pruned for ts > 2000")
	}

	// Granule-level prune with ORDER BY ["ts"] prefix binary search: ts >= 1200 AND ts <= 1250 -> only granule 2!
	mask, stats, active := PruneTypedColumnAdapterBlocksByZoneMap(adapterPart, []ColumnZonePredicate{
		{Column: "ts", Op: ColumnZoneOpGte, IntVal: 1200},
		{Column: "ts", Op: ColumnZoneOpLte, IntVal: 1250},
	}, []string{"ts"})
	if !active {
		t.Fatal("expected active block mask")
	}
	if !stats.UsedOrderByPrefixBinarySearch {
		t.Fatal("expected UsedOrderByPrefixBinarySearch=true on sorted ts granules")
	}
	wantMask := []bool{false, false, true, false}
	if !slices.Equal(mask, wantMask) {
		t.Fatalf("mask = %v, want %v (stats=%+v)", mask, wantMask, stats)
	}
}
