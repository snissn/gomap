package collections

import (
	"container/heap"
	"fmt"
	"math"
	"slices"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

// OrderByColumnKind identifies the logical comparison type for multi-key
// part-level sorting and merge-sort order preservation.
type OrderByColumnKind uint8

const (
	OrderByKindInt64 OrderByColumnKind = iota + 1
	OrderByKindUint64
	OrderByKindFloat64
	OrderByKindString
	OrderByKindBool
)

// OrderByColumnData holds one sort-key column's typed values and optional NULL
// bitmap for part-level multi-key row permutation.
type OrderByColumnData struct {
	Name    string
	Kind    OrderByColumnKind
	Desc    bool
	Nulls   []bool // optional; nil means no NULLs; NULLs always sort LAST
	Int64   []int64
	Uint64  []uint64
	Float64 []float64
	String  []string
	Bool    []bool
}

// OrderByMergeSource identifies one row emitted by MergeOrderedRowStreams.
type OrderByMergeSource struct {
	StreamIndex int
	RowIndex    int
}

// CollectionOrderByColumns returns the effective persisted ColumnStoreOrderBy
// columns for meta (checking ColumnStore, ColumnSidecars, then RowSchema).
func CollectionOrderByColumns(meta CollectionMeta) []string {
	if meta.Options.ColumnStore != nil && len(meta.Options.ColumnStore.ColumnStoreOrderBy) > 0 {
		return slices.Clone(meta.Options.ColumnStore.ColumnStoreOrderBy)
	}
	if meta.Options.ColumnSidecars != nil && len(meta.Options.ColumnSidecars.ColumnStoreOrderBy) > 0 {
		return slices.Clone(meta.Options.ColumnSidecars.ColumnStoreOrderBy)
	}
	if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.ColumnStoreOrderBy) > 0 {
		return slices.Clone(meta.Options.RowSchema.ColumnStoreOrderBy)
	}
	return nil
}

func validateOrderByColumnsForRowSchema(schema *RowSchema, seen map[string]struct{}) error {
	if schema == nil || len(schema.ColumnStoreOrderBy) == 0 {
		return nil
	}
	colByName := make(map[string]RowColumnDef, len(schema.Columns))
	for _, c := range schema.Columns {
		colByName[c.Name] = c
	}
	dup := make(map[string]struct{}, len(schema.ColumnStoreOrderBy))
	for _, name := range schema.ColumnStoreOrderBy {
		if name == "" {
			return fmt.Errorf("collections: row_schema column_store_order_by contains empty column name")
		}
		if _, ok := seen[name]; !ok {
			return fmt.Errorf("collections: row_schema column_store_order_by references unknown column %q", name)
		}
		if _, exists := dup[name]; exists {
			return fmt.Errorf("collections: row_schema column_store_order_by duplicate column %q", name)
		}
		dup[name] = struct{}{}
		col := colByName[name]
		switch col.Type {
		case RowColInt64, RowColUint64, RowColFloat64, RowColString, RowColBool:
		default:
			return fmt.Errorf("collections: row_schema column_store_order_by column %q of type %s is not orderable", name, col.Type)
		}
	}
	return nil
}

func validateOrderByColumnData(rowCount int, col OrderByColumnData) error {
	if col.Nulls != nil && len(col.Nulls) != rowCount {
		return fmt.Errorf("collections: order_by column %q nulls length %d != row count %d", col.Name, len(col.Nulls), rowCount)
	}
	switch col.Kind {
	case OrderByKindInt64:
		if len(col.Int64) != rowCount {
			return fmt.Errorf("collections: order_by int64 column %q length %d != row count %d", col.Name, len(col.Int64), rowCount)
		}
	case OrderByKindUint64:
		if len(col.Uint64) != rowCount {
			return fmt.Errorf("collections: order_by uint64 column %q length %d != row count %d", col.Name, len(col.Uint64), rowCount)
		}
	case OrderByKindFloat64:
		if len(col.Float64) != rowCount {
			return fmt.Errorf("collections: order_by float64 column %q length %d != row count %d", col.Name, len(col.Float64), rowCount)
		}
	case OrderByKindString:
		if len(col.String) != rowCount {
			return fmt.Errorf("collections: order_by string column %q length %d != row count %d", col.Name, len(col.String), rowCount)
		}
	case OrderByKindBool:
		if len(col.Bool) != rowCount {
			return fmt.Errorf("collections: order_by bool column %q length %d != row count %d", col.Name, len(col.Bool), rowCount)
		}
	default:
		return fmt.Errorf("collections: order_by column %q has unsupported kind %d", col.Name, col.Kind)
	}
	return nil
}

func compareOrderByCells(colA OrderByColumnData, rowA int, colB OrderByColumnData, rowB int) int {
	nullA := colA.Nulls != nil && colA.Nulls[rowA]
	nullB := colB.Nulls != nil && colB.Nulls[rowB]
	if nullA || nullB {
		// NULLs always sort LAST regardless of ASC/DESC.
		if nullA && nullB {
			return 0
		}
		if nullA {
			return 1
		}
		return -1
	}

	var cmp int
	switch colA.Kind {
	case OrderByKindInt64:
		a, b := colA.Int64[rowA], colB.Int64[rowB]
		if a < b {
			cmp = -1
		} else if a > b {
			cmp = 1
		}
	case OrderByKindUint64:
		a, b := colA.Uint64[rowA], colB.Uint64[rowB]
		if a < b {
			cmp = -1
		} else if a > b {
			cmp = 1
		}
	case OrderByKindFloat64:
		a, b := colA.Float64[rowA], colB.Float64[rowB]
		nanA, nanB := math.IsNaN(a), math.IsNaN(b)
		if nanA || nanB {
			// NaN sorts after finite/+Inf values (before NULLs), deterministically.
			if nanA && nanB {
				cmp = 0
			} else if nanA {
				cmp = 1
			} else {
				cmp = -1
			}
		} else {
			if a == 0 {
				a = 0
			}
			if b == 0 {
				b = 0
			}
			if a < b {
				cmp = -1
			} else if a > b {
				cmp = 1
			}
		}
	case OrderByKindString:
		a, b := colA.String[rowA], colB.String[rowB]
		if a < b {
			cmp = -1
		} else if a > b {
			cmp = 1
		}
	case OrderByKindBool:
		a, b := colA.Bool[rowA], colB.Bool[rowB]
		if a != b {
			if !a {
				cmp = -1
			} else {
				cmp = 1
			}
		}
	}
	if colA.Desc {
		cmp = -cmp
	}
	return cmp
}

func compareOrderByRows(keys []OrderByColumnData, a, b int) int {
	for i := range keys {
		if cmp := compareOrderByCells(keys[i], a, keys[i], b); cmp != 0 {
			return cmp
		}
	}
	// Deterministic tie-break on original row index.
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// ComputeOrderByPermutation returns a row index permutation perm of length
// rowCount sorting rows according to keys (NULLs last, deterministic tie-break
// on original row index). When keys is empty, it returns the identity
// permutation so default clustering behavior (#6215) is preserved.
func ComputeOrderByPermutation(rowCount int, keys []OrderByColumnData) ([]int, error) {
	if rowCount < 0 {
		return nil, fmt.Errorf("collections: negative row count %d", rowCount)
	}
	for _, k := range keys {
		if err := validateOrderByColumnData(rowCount, k); err != nil {
			return nil, err
		}
	}
	perm := make([]int, rowCount)
	for i := range perm {
		perm[i] = i
	}
	if rowCount <= 1 || len(keys) == 0 {
		return perm, nil
	}
	// Fast path: check if already sorted in O(N).
	alreadySorted := true
	for i := 1; i < rowCount; i++ {
		if compareOrderByRows(keys, i-1, i) > 0 {
			alreadySorted = false
			break
		}
	}
	if alreadySorted {
		return perm, nil
	}
	slices.SortFunc(perm, func(a, b int) int {
		return compareOrderByRows(keys, a, b)
	})
	return perm, nil
}

// ApplyOrderByPermutation reorders values according to perm, returning a newly
// allocated slice of length len(perm).
func ApplyOrderByPermutation[T any](values []T, perm []int) []T {
	if len(values) == 0 || len(perm) == 0 {
		return nil
	}
	out := make([]T, len(perm))
	for i, src := range perm {
		out[i] = values[src]
	}
	return out
}

// ApplyOrderByPermutationToColumnData applies perm to col's typed value slice
// and optional Nulls bitmap in place (replacing slices with permuted copies).
func ApplyOrderByPermutationToColumnData(col *OrderByColumnData, perm []int) error {
	if col == nil {
		return fmt.Errorf("collections: nil OrderByColumnData")
	}
	if err := validateOrderByColumnData(len(perm), *col); err != nil {
		return err
	}
	if col.Nulls != nil {
		col.Nulls = ApplyOrderByPermutation(col.Nulls, perm)
	}
	switch col.Kind {
	case OrderByKindInt64:
		col.Int64 = ApplyOrderByPermutation(col.Int64, perm)
	case OrderByKindUint64:
		col.Uint64 = ApplyOrderByPermutation(col.Uint64, perm)
	case OrderByKindFloat64:
		col.Float64 = ApplyOrderByPermutation(col.Float64, perm)
	case OrderByKindString:
		col.String = ApplyOrderByPermutation(col.String, perm)
	case OrderByKindBool:
		col.Bool = ApplyOrderByPermutation(col.Bool, perm)
	}
	return nil
}

// OrderByColumnDataFromRowBatch extracts OrderByColumnData slices for orderBy
// columns from a strict RowSchema batch of rows.
func OrderByColumnDataFromRowBatch(schema *RowSchema, orderBy []string, rows [][]RowValue) ([]OrderByColumnData, error) {
	if schema == nil || len(orderBy) == 0 {
		return nil, nil
	}
	colIdx := make(map[string]int, len(schema.Columns))
	for i, c := range schema.Columns {
		colIdx[c.Name] = i
	}
	rowCount := len(rows)
	out := make([]OrderByColumnData, len(orderBy))
	for k, name := range orderBy {
		idx, ok := colIdx[name]
		if !ok {
			return nil, fmt.Errorf("collections: order_by references unknown column %q", name)
		}
		def := schema.Columns[idx]
		col := OrderByColumnData{Name: name}
		var nulls []bool
		hasNull := false
		switch def.Type {
		case RowColInt64:
			col.Kind = OrderByKindInt64
			col.Int64 = make([]int64, rowCount)
		case RowColUint64:
			col.Kind = OrderByKindUint64
			col.Uint64 = make([]uint64, rowCount)
		case RowColFloat64:
			col.Kind = OrderByKindFloat64
			col.Float64 = make([]float64, rowCount)
		case RowColString:
			col.Kind = OrderByKindString
			col.String = make([]string, rowCount)
		case RowColBool:
			col.Kind = OrderByKindBool
			col.Bool = make([]bool, rowCount)
		default:
			return nil, fmt.Errorf("collections: order_by column %q of type %s is not orderable", name, def.Type)
		}
		for r, row := range rows {
			if idx >= len(row) || row[idx].IsNull {
				if nulls == nil {
					nulls = make([]bool, rowCount)
				}
				nulls[r] = true
				hasNull = true
				continue
			}
			v := row[idx]
			switch col.Kind {
			case OrderByKindInt64:
				col.Int64[r] = v.Int64
			case OrderByKindUint64:
				col.Uint64[r] = v.Uint64
			case OrderByKindFloat64:
				col.Float64[r] = v.Float64
			case OrderByKindString:
				col.String[r] = v.String
			case OrderByKindBool:
				col.Bool[r] = v.Bool
			}
		}
		if hasNull {
			col.Nulls = nulls
		}
		out[k] = col
	}
	return out, nil
}

type orderByMergeItem struct {
	streamIdx int
	rowIdx    int
}

type orderByMergeHeap struct {
	streams [][]OrderByColumnData
	items   []orderByMergeItem
}

func (h orderByMergeHeap) Len() int { return len(h.items) }
func (h orderByMergeHeap) Less(i, j int) bool {
	a, b := h.items[i], h.items[j]
	sa, sb := h.streams[a.streamIdx], h.streams[b.streamIdx]
	for k := range sa {
		if cmp := compareOrderByCells(sa[k], a.rowIdx, sb[k], b.rowIdx); cmp != 0 {
			return cmp < 0
		}
	}
	if a.streamIdx != b.streamIdx {
		return a.streamIdx < b.streamIdx
	}
	return a.rowIdx < b.rowIdx
}
func (h orderByMergeHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *orderByMergeHeap) Push(x any)   { h.items = append(h.items, x.(orderByMergeItem)) }
func (h *orderByMergeHeap) Pop() any {
	n := len(h.items)
	item := h.items[n-1]
	h.items = h.items[:n-1]
	return item
}

// MergeOrderedRowStreams performs a K-way merge across already-sorted part
// streams, preserving multi-key sort order (NULLs last, deterministic tie-break
// on stream index then row index).
func MergeOrderedRowStreams(streams [][]OrderByColumnData, rowCounts []int) ([]OrderByMergeSource, error) {
	if len(streams) != len(rowCounts) {
		return nil, fmt.Errorf("collections: merge streams length %d != rowCounts length %d", len(streams), len(rowCounts))
	}
	totalRows := 0
	var keyCount int
	hasKeyCount := false
	for s, cols := range streams {
		rc := rowCounts[s]
		if rc < 0 {
			return nil, fmt.Errorf("collections: merge stream %d has negative row count %d", s, rc)
		}
		if !hasKeyCount {
			keyCount = len(cols)
			hasKeyCount = true
		} else if len(cols) != keyCount {
			return nil, fmt.Errorf("collections: merge stream %d has %d keys, want %d", s, len(cols), keyCount)
		}
		for k, col := range cols {
			if err := validateOrderByColumnData(rc, col); err != nil {
				return nil, err
			}
			if s > 0 && col.Kind != streams[0][k].Kind {
				return nil, fmt.Errorf("collections: merge stream %d key %d kind mismatch", s, k)
			}
		}
		totalRows += rc
	}
	if totalRows == 0 {
		return nil, nil
	}
	out := make([]OrderByMergeSource, 0, totalRows)
	if keyCount == 0 {
		for s, rc := range rowCounts {
			for r := 0; r < rc; r++ {
				out = append(out, OrderByMergeSource{StreamIndex: s, RowIndex: r})
			}
		}
		return out, nil
	}

	h := &orderByMergeHeap{
		streams: streams,
		items:   make([]orderByMergeItem, 0, len(streams)),
	}
	for s, rc := range rowCounts {
		if rc > 0 {
			h.items = append(h.items, orderByMergeItem{streamIdx: s, rowIdx: 0})
		}
	}
	heap.Init(h)
	for h.Len() > 0 {
		top := heap.Pop(h).(orderByMergeItem)
		out = append(out, OrderByMergeSource{StreamIndex: top.streamIdx, RowIndex: top.rowIdx})
		nextRow := top.rowIdx + 1
		if nextRow < rowCounts[top.streamIdx] {
			heap.Push(h, orderByMergeItem{streamIdx: top.streamIdx, rowIdx: nextRow})
		}
	}
	return out, nil
}

// ZoneMapPredicateFromColumnZonePredicates converts a slice of conjunctive
// ColumnZonePredicates into a typedcolumn.ZoneMapPredicate AST.
func ZoneMapPredicateFromColumnZonePredicates(preds []ColumnZonePredicate) *typedcolumn.ZoneMapPredicate {
	if len(preds) == 0 {
		return nil
	}
	children := make([]*typedcolumn.ZoneMapPredicate, 0, len(preds))
	for _, pred := range preds {
		var leaf *typedcolumn.ZoneMapPredicate
		if pred.IsString {
			switch pred.Op {
			case ColumnZoneOpEq:
				leaf = typedcolumn.ZMEq(pred.Column, typedcolumn.ZoneMapString(pred.StrVal))
			case ColumnZoneOpNeq:
				leaf = typedcolumn.ZMNeq(pred.Column, typedcolumn.ZoneMapString(pred.StrVal))
			case ColumnZoneOpLt:
				leaf = typedcolumn.ZMLt(pred.Column, typedcolumn.ZoneMapString(pred.StrVal))
			case ColumnZoneOpLte:
				leaf = typedcolumn.ZMLte(pred.Column, typedcolumn.ZoneMapString(pred.StrVal))
			case ColumnZoneOpGt:
				leaf = typedcolumn.ZMGt(pred.Column, typedcolumn.ZoneMapString(pred.StrVal))
			case ColumnZoneOpGte:
				leaf = typedcolumn.ZMGte(pred.Column, typedcolumn.ZoneMapString(pred.StrVal))
			case ColumnZoneOpIn:
				vals := make([]typedcolumn.ZoneMapValue, len(pred.StrSet))
				for i, s := range pred.StrSet {
					vals[i] = typedcolumn.ZoneMapString(s)
				}
				leaf = typedcolumn.ZMIn(pred.Column, vals...)
			case ColumnZoneOpLike:
				if !pred.CaseInsensitive {
					leaf = typedcolumn.ZMLikePrefix(pred.Column, pred.StrVal)
				}
			}
		} else {
			switch pred.Op {
			case ColumnZoneOpEq:
				leaf = typedcolumn.ZMEq(pred.Column, typedcolumn.ZoneMapInt64(pred.IntVal))
			case ColumnZoneOpNeq:
				leaf = typedcolumn.ZMNeq(pred.Column, typedcolumn.ZoneMapInt64(pred.IntVal))
			case ColumnZoneOpLt:
				leaf = typedcolumn.ZMLt(pred.Column, typedcolumn.ZoneMapInt64(pred.IntVal))
			case ColumnZoneOpLte:
				leaf = typedcolumn.ZMLte(pred.Column, typedcolumn.ZoneMapInt64(pred.IntVal))
			case ColumnZoneOpGt:
				leaf = typedcolumn.ZMGt(pred.Column, typedcolumn.ZoneMapInt64(pred.IntVal))
			case ColumnZoneOpGte:
				leaf = typedcolumn.ZMGte(pred.Column, typedcolumn.ZoneMapInt64(pred.IntVal))
			case ColumnZoneOpIn:
				vals := make([]typedcolumn.ZoneMapValue, len(pred.IntSet))
				for i, v := range pred.IntSet {
					vals[i] = typedcolumn.ZoneMapInt64(v)
				}
				leaf = typedcolumn.ZMIn(pred.Column, vals...)
			}
		}
		if leaf == nil {
			continue
		}
		if pred.Negated {
			leaf = typedcolumn.ZMNot(leaf)
		}
		children = append(children, leaf)
	}
	if len(children) == 0 {
		return nil
	}
	if len(children) == 1 {
		return children[0]
	}
	return typedcolumn.ZMAnd(children...)
}

// PartZoneMapFromTypedColumnAdapterPart extracts a typedcolumn.PartZoneMap
// (including string dictionary vocabularies and integer/bool min-max & null
// counts) from an active typedColumnAdapterPart.
func PartZoneMapFromTypedColumnAdapterPart(part *typedColumnAdapterPart) typedcolumn.PartZoneMap {
	if part == nil || part.Part == nil {
		return typedcolumn.PartZoneMap{}
	}
	zm := typedcolumn.BuildPartZoneMapFromColumnPart(part.Part)
	if zm.Columns == nil {
		zm.Columns = make(map[string]typedcolumn.ColumnZoneMap, len(part.Columns))
	}
	for _, col := range part.Columns {
		if col.Field.Dictionary && len(col.Dictionary) > 0 {
			dict := make([]string, 0, len(col.Dictionary))
			minS, maxS := "", ""
			for s := range col.Dictionary {
				if len(dict) == 0 {
					minS, maxS = s, s
				} else {
					if s < minS {
						minS = s
					}
					if s > maxS {
						maxS = s
					}
				}
				dict = append(dict, s)
			}
			nullCount := 0
			if col.Field.Nullable {
				nullCount = -1 // unknown exact null count unless tracked
			}
			colZM := typedcolumn.ColumnZoneMap{
				Column:     col.Field.Name,
				Kind:       typedcolumn.ZoneMapKindString,
				RowCount:   zm.RowCount,
				NullCount:  nullCount,
				HasMinMax:  len(dict) > 0,
				Min:        typedcolumn.ZoneMapString(minS),
				Max:        typedcolumn.ZoneMapString(maxS),
				Dictionary: dict,
			}
			zm.Columns[col.Field.Name] = colZM
			if col.Field.Path != "" && col.Field.Path != col.Field.Name {
				cp := colZM
				cp.Column = col.Field.Path
				zm.Columns[col.Field.Path] = cp
			}
		}
	}
	return zm
}

// EvalTypedColumnAdapterPartZoneMap evaluates preds against part using the
// general typedcolumn zone-map pruning engine. Nullable NEQ/Negated predicates
// are skipped conservatively to preserve document-query $ne-matches-null semantics.
func EvalTypedColumnAdapterPartZoneMap(part *typedColumnAdapterPart, preds []ColumnZonePredicate) bool {
	if part == nil || part.Part == nil || len(preds) == 0 {
		return true
	}
	safe := make([]ColumnZonePredicate, 0, len(preds))
	for _, pred := range preds {
		if pred.Op == ColumnZoneOpNeq || pred.Negated {
			if col, ok := part.columnByName(pred.Column); ok && col.Field.Nullable {
				continue
			}
		}
		safe = append(safe, pred)
	}
	zmPred := ZoneMapPredicateFromColumnZonePredicates(safe)
	if zmPred == nil {
		return true
	}
	return typedcolumn.EvalPartZoneMap(PartZoneMapFromTypedColumnAdapterPart(part), zmPred)
}

// PruneTypedColumnAdapterBlocksByZoneMap computes a per-block keep mask and
// ZoneMapPruneStats using typedcolumn.PruneGranulesByZoneMaps (activating
// O(log G) ORDER BY prefix binary search when orderBy is provided and blocks
// are sorted).
func PruneTypedColumnAdapterBlocksByZoneMap(
	part *typedColumnAdapterPart,
	preds []ColumnZonePredicate,
	orderBy []string,
) (keepBlock []bool, stats typedcolumn.ZoneMapPruneStats, active bool) {
	if part == nil || part.Part == nil || len(preds) == 0 {
		return nil, stats, false
	}
	zmPred := ZoneMapPredicateFromColumnZonePredicates(preds)
	if zmPred == nil {
		return nil, stats, false
	}
	partZM := PartZoneMapFromTypedColumnAdapterPart(part)
	if len(partZM.Granules) == 0 {
		return nil, stats, false
	}
	keptIdx, gStats := typedcolumn.PruneGranulesByZoneMaps(partZM.Granules, zmPred, orderBy)
	keepBlock = make([]bool, len(partZM.Granules))
	for _, idx := range keptIdx {
		keepBlock[idx] = true
	}
	return keepBlock, gStats, true
}
