package typedcolumn

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

func TestZoneMapPrune_AllOperatorsAndTypes(t *testing.T) {
	t.Run("int64", func(t *testing.T) {
		part := PartZoneMap{
			PartID:   1,
			RowCount: 100,
			Columns: map[string]ColumnZoneMap{
				"x": {
					Column:    "x",
					Kind:      ZoneMapKindInt64,
					RowCount:  100,
					NullCount: 0,
					HasMinMax: true,
					Min:       ZoneMapInt64(10),
					Max:       ZoneMapInt64(20),
				},
				"const_col": {
					Column:    "const_col",
					Kind:      ZoneMapKindInt64,
					RowCount:  100,
					NullCount: 0,
					HasMinMax: true,
					Min:       ZoneMapInt64(42),
					Max:       ZoneMapInt64(42),
				},
				"all_null": {
					Column:    "all_null",
					Kind:      ZoneMapKindInt64,
					RowCount:  100,
					NullCount: 100,
					HasMinMax: false,
				},
				"some_null": {
					Column:    "some_null",
					Kind:      ZoneMapKindInt64,
					RowCount:  100,
					NullCount: 10,
					HasMinMax: true,
					Min:       ZoneMapInt64(5),
					Max:       ZoneMapInt64(5),
				},
			},
		}

		cases := []struct {
			name string
			pred *ZoneMapPredicate
			want bool
		}{
			{"eq_in_range", ZMEq("x", ZoneMapInt64(15)), true},
			{"eq_below", ZMEq("x", ZoneMapInt64(9)), false},
			{"eq_above", ZMEq("x", ZoneMapInt64(21)), false},
			{"neq_range", ZMNeq("x", ZoneMapInt64(15)), true},
			{"neq_const_same", ZMNeq("const_col", ZoneMapInt64(42)), false},
			{"neq_const_diff", ZMNeq("const_col", ZoneMapInt64(43)), true},
			{"neq_some_null_const", ZMNeq("some_null", ZoneMapInt64(5)), false},
			{"lt_boundary_prune", ZMLt("x", ZoneMapInt64(10)), false},
			{"lt_boundary_keep", ZMLt("x", ZoneMapInt64(11)), true},
			{"lte_boundary_keep", ZMLte("x", ZoneMapInt64(10)), true},
			{"lte_boundary_prune", ZMLte("x", ZoneMapInt64(9)), false},
			{"gt_boundary_prune", ZMGt("x", ZoneMapInt64(20)), false},
			{"gt_boundary_keep", ZMGt("x", ZoneMapInt64(19)), true},
			{"gte_boundary_keep", ZMGte("x", ZoneMapInt64(20)), true},
			{"gte_boundary_prune", ZMGte("x", ZoneMapInt64(21)), false},
			{"between_overlap", ZMBetween("x", ZoneMapInt64(18), ZoneMapInt64(30)), true},
			{"between_below", ZMBetween("x", ZoneMapInt64(1), ZoneMapInt64(9)), false},
			{"between_above", ZMBetween("x", ZoneMapInt64(21), ZoneMapInt64(30)), false},
			{"between_inverted", ZMBetween("x", ZoneMapInt64(20), ZoneMapInt64(10)), false},
			{"in_hit", ZMIn("x", ZoneMapInt64(1), ZoneMapInt64(15), ZoneMapInt64(99)), true},
			{"in_miss", ZMIn("x", ZoneMapInt64(1), ZoneMapInt64(9), ZoneMapInt64(21)), false},
			{"in_empty", ZMIn("x"), false},
			{"not_in_const_hit", ZMNot(ZMIn("const_col", ZoneMapInt64(41), ZoneMapInt64(42))), false},
			{"not_in_const_miss", ZMNot(ZMIn("const_col", ZoneMapInt64(41), ZoneMapInt64(43))), true},
			{"is_null_no_nulls", ZMIsNull("x"), false},
			{"is_not_null_no_nulls", ZMIsNotNull("x"), true},
			{"is_null_all_null", ZMIsNull("all_null"), true},
			{"is_not_null_all_null", ZMIsNotNull("all_null"), false},
			{"eq_all_null", ZMEq("all_null", ZoneMapInt64(1)), false},
			{"neq_all_null", ZMNeq("all_null", ZoneMapInt64(1)), false},
			{"not_eq_all_null", ZMNot(ZMEq("all_null", ZoneMapInt64(1))), false},
			{"is_null_some_null", ZMIsNull("some_null"), true},
			{"is_not_null_some_null", ZMIsNotNull("some_null"), true},
		}
		for _, tc := range cases {
			if got := EvalPartZoneMap(part, tc.pred); got != tc.want {
				t.Errorf("%s: EvalPartZoneMap = %v, want %v", tc.name, got, tc.want)
			}
		}
	})

	t.Run("uint64_float64_bool_timestamp", func(t *testing.T) {
		part := PartZoneMap{
			PartID:   2,
			RowCount: 50,
			Columns: map[string]ColumnZoneMap{
				"u": {
					Column: "u", Kind: ZoneMapKindUint64, RowCount: 50, NullCount: 0, HasMinMax: true,
					Min: ZoneMapUint64(1 << 62), Max: ZoneMapUint64(1 << 63),
				},
				"f": {
					Column: "f", Kind: ZoneMapKindFloat64, RowCount: 50, NullCount: 0, HasMinMax: true,
					Min: ZoneMapFloat64(-1.5), Max: ZoneMapFloat64(2.5),
				},
				"f_nan": {
					Column: "f_nan", Kind: ZoneMapKindFloat64, RowCount: 50, NullCount: 0, HasMinMax: true,
					Min: ZoneMapFloat64(1.0), Max: ZoneMapFloat64(1.0), HasNaN: true,
				},
				"b": {
					Column: "b", Kind: ZoneMapKindBool, RowCount: 50, NullCount: 0, HasMinMax: true,
					Min: ZoneMapBool(false), Max: ZoneMapBool(false),
				},
				"ts": {
					Column: "ts", Kind: ZoneMapKindTimestamp, RowCount: 50, NullCount: 0, HasMinMax: true,
					Min: ZoneMapTimestamp(1700000000), Max: ZoneMapTimestamp(1700010000),
				},
			},
		}

		if EvalPartZoneMap(part, ZMLt("u", ZoneMapUint64(1<<62))) {
			t.Fatal("expected uint64 < min to prune")
		}
		if !EvalPartZoneMap(part, ZMGte("u", ZoneMapUint64(1<<63))) {
			t.Fatal("expected uint64 >= max to keep")
		}
		if EvalPartZoneMap(part, ZMGt("f", ZoneMapFloat64(2.5))) {
			t.Fatal("expected float64 > max to prune")
		}
		if !EvalPartZoneMap(part, ZMEq("f", ZoneMapFloat64(math.Copysign(0, -1)))) {
			t.Fatal("expected float64 -0.0 inside [-1.5, 2.5] to keep")
		}
		// NaN guard: must NOT prune when HasNaN is true or predicate is NaN.
		if !EvalPartZoneMap(part, ZMNeq("f_nan", ZoneMapFloat64(1.0))) {
			t.Fatal("expected HasNaN zone to stay conservative")
		}
		if !EvalPartZoneMap(part, ZMEq("f", ZoneMapFloat64(math.NaN()))) {
			t.Fatal("expected NaN predicate to stay conservative")
		}
		if EvalPartZoneMap(part, ZMEq("b", ZoneMapBool(true))) {
			t.Fatal("expected bool=true on all-false zone to prune")
		}
		if !EvalPartZoneMap(part, ZMEq("b", ZoneMapBool(false))) {
			t.Fatal("expected bool=false on all-false zone to keep")
		}
		if EvalPartZoneMap(part, ZMBetween("ts", ZoneMapTimestamp(1700020000), ZoneMapTimestamp(1700030000))) {
			t.Fatal("expected timestamp BETWEEN after max to prune")
		}
		if !EvalPartZoneMap(part, ZMBetween("ts", ZoneMapTimestamp(1700005000), ZoneMapTimestamp(1700020000))) {
			t.Fatal("expected overlapping timestamp BETWEEN to keep")
		}
	})

	t.Run("string_prefix_like_and_dictionary", func(t *testing.T) {
		part := PartZoneMap{
			PartID:   3,
			RowCount: 40,
			Columns: map[string]ColumnZoneMap{
				"s": {
					Column: "s", Kind: ZoneMapKindString, RowCount: 40, NullCount: 0, HasMinMax: true,
					Min: ZoneMapString("apple"), Max: ZoneMapString("apricot"),
				},
				"dict_s": {
					Column: "dict_s", Kind: ZoneMapKindString, RowCount: 40, NullCount: 0, HasMinMax: true,
					Min: ZoneMapString("alpha"), Max: ZoneMapString("zeta"),
					Dictionary: []string{"alpha", "beta", "zeta"},
				},
			},
		}

		if !EvalPartZoneMap(part, ZMLikePrefix("s", "ap%")) {
			t.Fatal("expected LIKE 'ap%' to match [apple, apricot]")
		}
		if EvalPartZoneMap(part, ZMLikePrefix("s", "ba%")) {
			t.Fatal("expected LIKE 'ba%' to prune [apple, apricot]")
		}
		if EvalPartZoneMap(part, ZMLikePrefix("s", "aa%")) {
			t.Fatal("expected LIKE 'aa%' to prune [apple, apricot]")
		}
		if EvalPartZoneMap(part, ZMNot(ZMLikePrefix("s", "ap%"))) {
			t.Fatal("expected NOT LIKE 'ap%' to prune when Min and Max both start with 'ap'")
		}
		if !EvalPartZoneMap(part, ZMNot(ZMLikePrefix("s", "app%"))) {
			t.Fatal("expected NOT LIKE 'app%' to keep since Max='apricot' does not start with 'app'")
		}
		if EvalPartZoneMap(part, ZMLikePrefix("dict_s", "gam%")) {
			t.Fatal("expected dictionary pruning to prune 'gam%' even though alpha <= gam <= zeta")
		}
		if !EvalPartZoneMap(part, ZMLikePrefix("dict_s", "%et%")) {
			t.Fatalf("expected dictionary pruning to keep %q matching beta/zeta", "%et%")
		}
		if EvalPartZoneMap(part, ZMEq("dict_s", ZoneMapString("delta"))) {
			t.Fatal("expected dictionary pruning to prune missing 'delta'")
		}
	})
}

func TestZoneMapPrune_BooleanTreesAndDeMorgan(t *testing.T) {
	part := PartZoneMap{
		PartID:   10,
		RowCount: 100,
		Columns: map[string]ColumnZoneMap{
			"a": {Column: "a", Kind: ZoneMapKindInt64, RowCount: 100, NullCount: 0, HasMinMax: true, Min: ZoneMapInt64(10), Max: ZoneMapInt64(20)},
			"b": {Column: "b", Kind: ZoneMapKindInt64, RowCount: 100, NullCount: 0, HasMinMax: true, Min: ZoneMapInt64(100), Max: ZoneMapInt64(200)},
		},
	}

	// AND prunes if ANY child proves empty.
	if EvalPartZoneMap(part, ZMAnd(ZMEq("a", ZoneMapInt64(15)), ZMEq("b", ZoneMapInt64(999)))) {
		t.Fatal("expected AND to prune when second child is empty")
	}
	// OR prunes only if ALL children prove empty.
	if !EvalPartZoneMap(part, ZMOr(ZMEq("a", ZoneMapInt64(15)), ZMEq("b", ZoneMapInt64(999)))) {
		t.Fatal("expected OR to keep when first child may match")
	}
	if EvalPartZoneMap(part, ZMOr(ZMEq("a", ZoneMapInt64(99)), ZMEq("b", ZoneMapInt64(999)))) {
		t.Fatal("expected OR to prune when all children are empty")
	}
	// NOT(A OR B) => NOT(A) AND NOT(B):
	// A: a >= 10 (covers all rows -> NOT(A) is a < 10 -> empty!)
	// B: b = 150 (NOT(B) is b != 150 -> non-empty)
	// So NOT(A OR B) must PRUNE!
	if EvalPartZoneMap(part, ZMNot(ZMOr(ZMGte("a", ZoneMapInt64(10)), ZMEq("b", ZoneMapInt64(150))))) {
		t.Fatal("expected De Morgan NOT(a>=10 OR b=150) -> (a<10 AND b!=150) to prune")
	}
	// NOT(A AND B) => NOT(A) OR NOT(B):
	// A: a BETWEEN 10 AND 20 -> NOT(A) is a < 10 OR a > 20 (empty!)
	// B: b BETWEEN 100 AND 200 -> NOT(B) is b < 100 OR b > 200 (empty!)
	// So NOT(A AND B) must PRUNE!
	if EvalPartZoneMap(part, ZMNot(ZMAnd(
		ZMBetween("a", ZoneMapInt64(10), ZoneMapInt64(20)),
		ZMBetween("b", ZoneMapInt64(100), ZoneMapInt64(200)),
	))) {
		t.Fatal("expected De Morgan NOT(a BETWEEN 10..20 AND b BETWEEN 100..200) to prune")
	}
}

func TestZoneMapPrune_OrderByPrefixBinarySearch(t *testing.T) {
	// 100 sorted parts on (tenant, ts), each with 10 granules.
	const numParts = 100
	const granulesPerPart = 10
	parts := make([]PartZoneMap, numParts)
	for p := 0; p < numParts; p++ {
		tenant := int64(p / 10) // 10 parts per tenant (0..9)
		baseTS := int64((p % 10) * 1000)
		granules := make([]GranuleZoneMap, granulesPerPart)
		for g := 0; g < granulesPerPart; g++ {
			gMinTS := baseTS + int64(g*100)
			gMaxTS := gMinTS + 99
			granules[g] = GranuleZoneMap{
				GranuleIndex: g,
				FirstRow:     g * 100,
				RowCount:     100,
				Columns: map[string]ColumnZoneMap{
					"tenant": {Column: "tenant", Kind: ZoneMapKindInt64, RowCount: 100, NullCount: 0, HasMinMax: true, Min: ZoneMapInt64(tenant), Max: ZoneMapInt64(tenant)},
					"ts":     {Column: "ts", Kind: ZoneMapKindTimestamp, RowCount: 100, NullCount: 0, HasMinMax: true, Min: ZoneMapTimestamp(gMinTS), Max: ZoneMapTimestamp(gMaxTS)},
				},
			}
		}
		parts[p] = PartZoneMap{
			PartID:   uint64(p + 1),
			RowCount: granulesPerPart * 100,
			Columns: map[string]ColumnZoneMap{
				"tenant": {Column: "tenant", Kind: ZoneMapKindInt64, RowCount: granulesPerPart * 100, NullCount: 0, HasMinMax: true, Min: ZoneMapInt64(tenant), Max: ZoneMapInt64(tenant)},
				"ts":     {Column: "ts", Kind: ZoneMapKindTimestamp, RowCount: granulesPerPart * 100, NullCount: 0, HasMinMax: true, Min: ZoneMapTimestamp(baseTS), Max: ZoneMapTimestamp(baseTS + 999)},
			},
			Granules: granules,
		}
	}

	// Leading-key equality + secondary-key BETWEEN: tenant = 3 AND ts BETWEEN 2250 AND 2450
	// Only part 32 (tenant=3, ts 2000..2999) and its granules 2, 3, 4 (2200..2499) should survive!
	pred := ZMAnd(
		ZMEq("tenant", ZoneMapInt64(3)),
		ZMBetween("ts", ZoneMapTimestamp(2250), ZoneMapTimestamp(2450)),
	)
	kept, stats := PrunePartsByZoneMaps(parts, pred, []string{"tenant", "ts"})
	if !stats.UsedOrderByPrefixBinarySearch {
		t.Fatal("expected UsedOrderByPrefixBinarySearch=true")
	}
	if len(kept) != 1 || kept[0] != 32 {
		t.Fatalf("kept parts = %v, want [32]", kept)
	}
	if stats.TotalParts != 100 || stats.PrunedParts != 99 || stats.KeptParts != 1 {
		t.Fatalf("unexpected part stats: %+v", stats)
	}
	if stats.TotalGranules != 1000 || stats.KeptGranules != 3 || stats.PrunedGranules != 997 {
		t.Fatalf("unexpected granule stats: %+v", stats)
	}

	// Out-of-range query: tenant = 99 -> 0 parts, 0 granules.
	keptEmpty, statsEmpty := PrunePartsByZoneMaps(parts, ZMEq("tenant", ZoneMapInt64(99)), []string{"tenant", "ts"})
	if !statsEmpty.UsedOrderByPrefixBinarySearch || len(keptEmpty) != 0 || statsEmpty.PrunedParts != 100 || statsEmpty.PrunedGranules != 1000 {
		t.Fatalf("unexpected empty stats: kept=%v stats=%+v", keptEmpty, statsEmpty)
	}

	// Unsorted parts must fall back safely (UsedOrderByPrefixBinarySearch=false, zero false negatives).
	unsorted := append([]PartZoneMap(nil), parts...)
	unsorted[0], unsorted[99] = unsorted[99], unsorted[0]
	keptUnsorted, statsUnsorted := PrunePartsByZoneMaps(unsorted, ZMEq("tenant", ZoneMapInt64(0)), []string{"tenant", "ts"})
	if len(keptUnsorted) != 10 {
		t.Fatalf("unsorted kept parts = %d, want 10", len(keptUnsorted))
	}
	if statsUnsorted.PrunedParts != 90 {
		t.Fatalf("unsorted pruned parts = %d, want 90", statsUnsorted.PrunedParts)
	}
}

func TestZoneMapPrune_BuildPartZoneMapFromColumnPart(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "score", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id", Direction: SortKeyAsc}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 10},
	}
	ids := make([]int64, 30)
	scores := make([]int64, 30)
	for i := 0; i < 30; i++ {
		ids[i] = int64(i + 1)
		scores[i] = int64((i / 10) * 100) // granule 0: 0, granule 1: 100, granule 2: 200
	}
	part, err := BuildColumnPart(1, opts, Batch{
		Rows: 30,
		Columns: map[string][]int64{
			"id":    ids,
			"score": scores,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	zm := BuildPartZoneMapFromColumnPart(part)
	if zm.RowCount != 30 || len(zm.Granules) != 3 {
		t.Fatalf("unexpected zone map shape: rows=%d granules=%d", zm.RowCount, len(zm.Granules))
	}
	keptGranules, stats := PruneGranulesByZoneMaps(zm.Granules, ZMEq("score", ZoneMapInt64(100)), []string{"id"})
	if len(keptGranules) != 1 || keptGranules[0] != 1 {
		t.Fatalf("keptGranules = %v, want [1] (stats=%+v)", keptGranules, stats)
	}
	keptByID, statsByID := PruneGranulesByZoneMaps(zm.Granules, ZMBetween("id", ZoneMapInt64(21), ZoneMapInt64(25)), []string{"id"})
	if !statsByID.UsedOrderByPrefixBinarySearch || len(keptByID) != 1 || keptByID[0] != 2 {
		t.Fatalf("keptByID = %v stats=%+v, want [2] with binary search", keptByID, statsByID)
	}
}

func TestZoneMapPrune_StatsDisabledFloatBitCarrierNotPruned(t *testing.T) {
	// DOUBLE/FLOAT32 columns carried as IEEE-754 bit patterns inside physical
	// int64 columns set StatsDisabled=true. Their raw bit-pattern granule min/max
	// must NOT be interpreted as logical int64 bounds (e.g. 1.0 == 0x3ff0000000000000).
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "x", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id", Direction: SortKeyAsc}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 4},
	}
	oneBits := int64(math.Float64bits(1.0))
	part, err := BuildColumnPart(11, opts, Batch{
		Rows: 8,
		Columns: map[string][]int64{
			"id": {1, 2, 3, 4, 5, 6, 7, 8},
			"x":  {oneBits, oneBits, oneBits, oneBits, oneBits, oneBits, oneBits, oneBits},
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	zm := BuildPartZoneMapFromColumnPart(part)
	if _, exists := zm.Columns["x"]; exists {
		t.Fatalf("expected StatsDisabled column x to be omitted from part zone map, got %+v", zm.Columns["x"])
	}
	if !EvalPartZoneMap(zm, ZMEq("x", ZoneMapInt64(1))) {
		t.Fatal("StatsDisabled float bit-carrier part was falsely pruned by integer equality x = 1")
	}
	keptGranules, stats := PruneGranulesByZoneMaps(zm.Granules, ZMEq("x", ZoneMapInt64(1)), []string{"id"})
	if len(keptGranules) != 2 || stats.PrunedGranules != 0 {
		t.Fatalf("StatsDisabled float bit-carrier granules falsely pruned: kept=%v stats=%+v", keptGranules, stats)
	}
}

type orderbyDiffRow struct {
	i64Null bool
	i64     int64
	strNull bool
	str     string
	f64Null bool
	f64     float64
	bNull   bool
	b       bool
}

func orderbyEvalRow3VL(r orderbyDiffRow, p *ZoneMapPredicate) int8 {
	// Returns +1 (TRUE), -1 (FALSE), 0 (UNKNOWN/NULL).
	switch p.Op {
	case ZoneMapOpTrue:
		return 1
	case ZoneMapOpFalse:
		return -1
	case ZoneMapOpNot:
		return -orderbyEvalRow3VL(r, p.Children[0])
	case ZoneMapOpAnd:
		res := int8(1)
		for _, c := range p.Children {
			v := orderbyEvalRow3VL(r, c)
			if v == -1 {
				return -1
			}
			if v == 0 {
				res = 0
			}
		}
		return res
	case ZoneMapOpOr:
		res := int8(-1)
		for _, c := range p.Children {
			v := orderbyEvalRow3VL(r, c)
			if v == 1 {
				return 1
			}
			if v == 0 {
				res = 0
			}
		}
		return res
	case ZoneMapOpIsNull:
		switch p.Column {
		case "i":
			if r.i64Null {
				return 1
			}
			return -1
		case "s":
			if r.strNull {
				return 1
			}
			return -1
		case "f":
			if r.f64Null {
				return 1
			}
			return -1
		case "b":
			if r.bNull {
				return 1
			}
			return -1
		}
	case ZoneMapOpIsNotNull:
		return -orderbyEvalRow3VL(r, ZMIsNull(p.Column))
	}

	var val ZoneMapValue
	switch p.Column {
	case "i":
		if r.i64Null {
			return 0
		}
		val = ZoneMapInt64(r.i64)
	case "s":
		if r.strNull {
			return 0
		}
		val = ZoneMapString(r.str)
	case "f":
		if r.f64Null {
			return 0
		}
		val = ZoneMapFloat64(r.f64)
	case "b":
		if r.bNull {
			return 0
		}
		val = ZoneMapBool(r.b)
	default:
		return 0
	}

	switch p.Op {
	case ZoneMapOpEq:
		c, ok := compareZoneMapValues(val, p.Value)
		if !ok {
			return 0
		}
		if c == 0 {
			return 1
		}
		return -1
	case ZoneMapOpNeq:
		c, ok := compareZoneMapValues(val, p.Value)
		if !ok {
			return 0
		}
		if c != 0 {
			return 1
		}
		return -1
	case ZoneMapOpLt:
		c, ok := compareZoneMapValues(val, p.Value)
		if !ok {
			return 0
		}
		if c < 0 {
			return 1
		}
		return -1
	case ZoneMapOpLte:
		c, ok := compareZoneMapValues(val, p.Value)
		if !ok {
			return 0
		}
		if c <= 0 {
			return 1
		}
		return -1
	case ZoneMapOpGt:
		c, ok := compareZoneMapValues(val, p.Value)
		if !ok {
			return 0
		}
		if c > 0 {
			return 1
		}
		return -1
	case ZoneMapOpGte:
		c, ok := compareZoneMapValues(val, p.Value)
		if !ok {
			return 0
		}
		if c >= 0 {
			return 1
		}
		return -1
	case ZoneMapOpBetween:
		c1, ok1 := compareZoneMapValues(val, p.Low)
		c2, ok2 := compareZoneMapValues(val, p.High)
		if !ok1 || !ok2 {
			return 0
		}
		if c1 >= 0 && c2 <= 0 {
			return 1
		}
		return -1
	case ZoneMapOpIn:
		for _, cand := range p.Values {
			if c, ok := compareZoneMapValues(val, cand); ok && c == 0 {
				return 1
			}
		}
		return -1
	case ZoneMapOpLikePrefix:
		if matchZoneMapLike(val.String, p.Pattern) {
			return 1
		}
		return -1
	}
	return 0
}

func orderbyBuildZoneCols(rows []orderbyDiffRow) map[string]ColumnZoneMap {
	iZM := ColumnZoneMap{Column: "i", Kind: ZoneMapKindInt64, RowCount: len(rows)}
	sZM := ColumnZoneMap{Column: "s", Kind: ZoneMapKindString, RowCount: len(rows)}
	fZM := ColumnZoneMap{Column: "f", Kind: ZoneMapKindFloat64, RowCount: len(rows)}
	bZM := ColumnZoneMap{Column: "b", Kind: ZoneMapKindBool, RowCount: len(rows)}
	dictSet := make(map[string]struct{})
	for _, r := range rows {
		if r.i64Null {
			iZM.NullCount++
		} else if !iZM.HasMinMax {
			iZM.HasMinMax = true
			iZM.Min, iZM.Max = ZoneMapInt64(r.i64), ZoneMapInt64(r.i64)
		} else {
			if r.i64 < iZM.Min.Int64 {
				iZM.Min = ZoneMapInt64(r.i64)
			}
			if r.i64 > iZM.Max.Int64 {
				iZM.Max = ZoneMapInt64(r.i64)
			}
		}
		if r.strNull {
			sZM.NullCount++
		} else {
			dictSet[r.str] = struct{}{}
			if !sZM.HasMinMax {
				sZM.HasMinMax = true
				sZM.Min, sZM.Max = ZoneMapString(r.str), ZoneMapString(r.str)
			} else {
				if r.str < sZM.Min.String {
					sZM.Min = ZoneMapString(r.str)
				}
				if r.str > sZM.Max.String {
					sZM.Max = ZoneMapString(r.str)
				}
			}
		}
		if r.f64Null {
			fZM.NullCount++
		} else if !fZM.HasMinMax {
			fZM.HasMinMax = true
			fZM.Min, fZM.Max = ZoneMapFloat64(r.f64), ZoneMapFloat64(r.f64)
		} else {
			if r.f64 < fZM.Min.Float64 {
				fZM.Min = ZoneMapFloat64(r.f64)
			}
			if r.f64 > fZM.Max.Float64 {
				fZM.Max = ZoneMapFloat64(r.f64)
			}
		}
		if r.bNull {
			bZM.NullCount++
		} else if !bZM.HasMinMax {
			bZM.HasMinMax = true
			bZM.Min, bZM.Max = ZoneMapBool(r.b), ZoneMapBool(r.b)
		} else {
			if !r.b && bZM.Min.Bool {
				bZM.Min = ZoneMapBool(false)
			}
			if r.b && !bZM.Max.Bool {
				bZM.Max = ZoneMapBool(true)
			}
		}
	}
	if len(dictSet) > 0 && len(dictSet) <= 8 {
		for s := range dictSet {
			sZM.Dictionary = append(sZM.Dictionary, s)
		}
		sort.Strings(sZM.Dictionary)
	}
	return map[string]ColumnZoneMap{"i": iZM, "s": sZM, "f": fZM, "b": bZM}
}

func orderbyRandomPred(rng *rand.Rand, depth int) *ZoneMapPredicate {
	if depth > 0 && rng.Intn(3) == 0 {
		switch rng.Intn(3) {
		case 0:
			return ZMAnd(orderbyRandomPred(rng, depth-1), orderbyRandomPred(rng, depth-1))
		case 1:
			return ZMOr(orderbyRandomPred(rng, depth-1), orderbyRandomPred(rng, depth-1))
		case 2:
			return ZMNot(orderbyRandomPred(rng, depth-1))
		}
	}
	words := []string{"alpha", "apple", "apricot", "banana", "berry", "cherry", "delta", "zebra"}
	switch rng.Intn(4) {
	case 0: // int64
		v := ZoneMapInt64(int64(rng.Intn(40) - 5))
		switch rng.Intn(10) {
		case 0:
			return ZMEq("i", v)
		case 1:
			return ZMNeq("i", v)
		case 2:
			return ZMLt("i", v)
		case 3:
			return ZMLte("i", v)
		case 4:
			return ZMGt("i", v)
		case 5:
			return ZMGte("i", v)
		case 6:
			lo := int64(rng.Intn(30))
			hi := lo + int64(rng.Intn(15)-3)
			return ZMBetween("i", ZoneMapInt64(lo), ZoneMapInt64(hi))
		case 7:
			return ZMIn("i", ZoneMapInt64(int64(rng.Intn(35))), ZoneMapInt64(int64(rng.Intn(35))))
		case 8:
			return ZMIsNull("i")
		default:
			return ZMIsNotNull("i")
		}
	case 1: // string
		w := words[rng.Intn(len(words))]
		switch rng.Intn(6) {
		case 0:
			return ZMEq("s", ZoneMapString(w))
		case 1:
			return ZMNeq("s", ZoneMapString(w))
		case 2:
			return ZMLikePrefix("s", w[:2]+"%")
		case 3:
			return ZMIn("s", ZoneMapString(w), ZoneMapString(words[rng.Intn(len(words))]))
		case 4:
			return ZMIsNull("s")
		default:
			return ZMIsNotNull("s")
		}
	case 2: // float64
		v := ZoneMapFloat64(float64(rng.Intn(20)) * 0.5)
		switch rng.Intn(5) {
		case 0:
			return ZMLt("f", v)
		case 1:
			return ZMGte("f", v)
		case 2:
			return ZMBetween("f", v, ZoneMapFloat64(v.Float64+2.0))
		case 3:
			return ZMIsNull("f")
		default:
			return ZMIsNotNull("f")
		}
	default: // bool
		switch rng.Intn(4) {
		case 0:
			return ZMEq("b", ZoneMapBool(rng.Intn(2) == 0))
		case 1:
			return ZMNeq("b", ZoneMapBool(rng.Intn(2) == 0))
		case 2:
			return ZMIsNull("b")
		default:
			return ZMIsNotNull("b")
		}
	}
}

func TestZoneMapPrune_DifferentialZeroFalseNegatives(t *testing.T) {
	rng := rand.New(rand.NewSource(6956))
	words := []string{"alpha", "apple", "apricot", "banana", "berry", "cherry", "delta", "zebra"}

	const totalRows = 600
	rows := make([]orderbyDiffRow, totalRows)
	for i := range rows {
		rows[i] = orderbyDiffRow{
			i64Null: rng.Intn(8) == 0,
			i64:     int64(rng.Intn(30)),
			strNull: rng.Intn(8) == 0,
			str:     words[rng.Intn(len(words))],
			f64Null: rng.Intn(8) == 0,
			f64:     float64(rng.Intn(20)) * 0.5,
			bNull:   rng.Intn(8) == 0,
			b:       rng.Intn(2) == 0,
		}
	}

	// Sort by (i, s) with NULLs last so ORDER BY prefix binary search activates!
	sort.SliceStable(rows, func(a, b int) bool {
		if rows[a].i64Null != rows[b].i64Null {
			return !rows[a].i64Null
		}
		if !rows[a].i64Null && rows[a].i64 != rows[b].i64 {
			return rows[a].i64 < rows[b].i64
		}
		if rows[a].strNull != rows[b].strNull {
			return !rows[a].strNull
		}
		if !rows[a].strNull && rows[a].str != rows[b].str {
			return rows[a].str < rows[b].str
		}
		return false
	})

	// Partition into 12 parts of 50 rows, each with 5 granules of 10 rows.
	const numParts = 12
	const partRows = 50
	const granRows = 10
	parts := make([]PartZoneMap, numParts)
	for p := 0; p < numParts; p++ {
		pSlice := rows[p*partRows : (p+1)*partRows]
		granules := make([]GranuleZoneMap, partRows/granRows)
		for g := range granules {
			gSlice := pSlice[g*granRows : (g+1)*granRows]
			granules[g] = GranuleZoneMap{
				GranuleIndex: g,
				FirstRow:     g * granRows,
				RowCount:     len(gSlice),
				Columns:      orderbyBuildZoneCols(gSlice),
			}
		}
		parts[p] = PartZoneMap{
			PartID:   uint64(p + 1),
			RowCount: len(pSlice),
			Columns:  orderbyBuildZoneCols(pSlice),
			Granules: granules,
		}
	}

	totalPrunedParts := 0
	binarySearchCount := 0
	for iter := 0; iter < 500; iter++ {
		pred := orderbyRandomPred(rng, 2)
		keptParts, stats := PrunePartsByZoneMaps(parts, pred, []string{"i", "s"})
		totalPrunedParts += stats.PrunedParts
		if stats.UsedOrderByPrefixBinarySearch {
			binarySearchCount++
		}

		// Collect full-scan matching row indices.
		var fullMatches []int
		for idx, r := range rows {
			if orderbyEvalRow3VL(r, pred) == 1 {
				fullMatches = append(fullMatches, idx)
			}
		}

		// Collect pruned-scan matching row indices.
		var prunedMatches []int
		for _, pIdx := range keptParts {
			keptGrans, _ := PruneGranulesByZoneMaps(parts[pIdx].Granules, pred, []string{"i", "s"})
			for _, gIdx := range keptGrans {
				start := pIdx*partRows + gIdx*granRows
				end := start + granRows
				for idx := start; idx < end; idx++ {
					if orderbyEvalRow3VL(rows[idx], pred) == 1 {
						prunedMatches = append(prunedMatches, idx)
					}
				}
			}
		}

		if fmt.Sprint(prunedMatches) != fmt.Sprint(fullMatches) {
			t.Fatalf("iter %d: FALSE NEGATIVE / MISMATCH! pruned=%v full=%v pred=%+v", iter, prunedMatches, fullMatches, pred)
		}
	}
	if totalPrunedParts == 0 {
		t.Fatal("expected differential suite to prune parts across 500 random predicates")
	}
	if binarySearchCount == 0 {
		t.Fatal("expected differential suite to trigger ORDER BY prefix binary search")
	}
	_ = strings.Builder{}
}
