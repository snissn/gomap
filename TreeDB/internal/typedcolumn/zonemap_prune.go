package typedcolumn

import (
	"math"
	"sort"
	"strings"
)

// ZoneMapValueKind identifies the logical comparison domain of a ColumnZoneMap
// and ZoneMapValue.
type ZoneMapValueKind uint8

const (
	ZoneMapKindUnknown ZoneMapValueKind = iota
	ZoneMapKindInt64
	ZoneMapKindUint64
	ZoneMapKindFloat64
	ZoneMapKindString
	ZoneMapKindBool
	ZoneMapKindTimestamp
)

// ZoneMapValue is a typed scalar value used in zone-map min/max bounds and
// predicate literals.
type ZoneMapValue struct {
	Kind      ZoneMapValueKind
	Int64     int64
	Uint64    uint64
	Float64   float64
	String    string
	Bool      bool
	Timestamp int64
}

func ZoneMapInt64(v int64) ZoneMapValue   { return ZoneMapValue{Kind: ZoneMapKindInt64, Int64: v} }
func ZoneMapUint64(v uint64) ZoneMapValue { return ZoneMapValue{Kind: ZoneMapKindUint64, Uint64: v} }
func ZoneMapFloat64(v float64) ZoneMapValue {
	return ZoneMapValue{Kind: ZoneMapKindFloat64, Float64: v}
}
func ZoneMapString(v string) ZoneMapValue { return ZoneMapValue{Kind: ZoneMapKindString, String: v} }
func ZoneMapBool(v bool) ZoneMapValue     { return ZoneMapValue{Kind: ZoneMapKindBool, Bool: v} }
func ZoneMapTimestamp(v int64) ZoneMapValue {
	return ZoneMapValue{Kind: ZoneMapKindTimestamp, Timestamp: v}
}

// ColumnZoneMap captures min/max, null-count, and optional dictionary metadata
// for one column within a part or granule.
type ColumnZoneMap struct {
	Column     string
	Kind       ZoneMapValueKind
	RowCount   int
	NullCount  int // < 0 means null count is unknown
	HasMinMax  bool
	Min        ZoneMapValue
	Max        ZoneMapValue
	Dictionary []string // optional exact distinct non-null string vocabulary
	HasNaN     bool     // true if float64 NaN may exist in this zone
}

// GranuleZoneMap holds per-column zone-map metadata for one granule (block).
type GranuleZoneMap struct {
	GranuleIndex int
	FirstRow     int
	RowCount     int
	Columns      map[string]ColumnZoneMap
}

// PartZoneMap holds per-column zone-map metadata for a part and optionally its
// constituent granules.
type PartZoneMap struct {
	PartID   uint64
	RowCount int
	Columns  map[string]ColumnZoneMap
	Granules []GranuleZoneMap
}

// ZoneMapOp identifies a predicate node kind in the ZoneMapPredicate AST.
type ZoneMapOp uint8

const (
	ZoneMapOpAnd ZoneMapOp = iota + 1
	ZoneMapOpOr
	ZoneMapOpNot
	ZoneMapOpEq
	ZoneMapOpNeq
	ZoneMapOpLt
	ZoneMapOpLte
	ZoneMapOpGt
	ZoneMapOpGte
	ZoneMapOpBetween
	ZoneMapOpIn
	ZoneMapOpNotIn
	ZoneMapOpIsNull
	ZoneMapOpIsNotNull
	ZoneMapOpLikePrefix
	ZoneMapOpNotLikePrefix
	ZoneMapOpTrue
	ZoneMapOpFalse
)

// ZoneMapPredicate is a general boolean/comparison AST evaluated against part
// and granule zone maps.
type ZoneMapPredicate struct {
	Op       ZoneMapOp
	Column   string
	Value    ZoneMapValue
	Low      ZoneMapValue
	High     ZoneMapValue
	Values   []ZoneMapValue
	Pattern  string
	Children []*ZoneMapPredicate
}

func ZMAnd(children ...*ZoneMapPredicate) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpAnd, Children: children}
}

func ZMOr(children ...*ZoneMapPredicate) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpOr, Children: children}
}

func ZMNot(child *ZoneMapPredicate) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpNot, Children: []*ZoneMapPredicate{child}}
}

func ZMEq(col string, v ZoneMapValue) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpEq, Column: col, Value: v}
}

func ZMNeq(col string, v ZoneMapValue) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpNeq, Column: col, Value: v}
}

func ZMLt(col string, v ZoneMapValue) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpLt, Column: col, Value: v}
}

func ZMLte(col string, v ZoneMapValue) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpLte, Column: col, Value: v}
}

func ZMGt(col string, v ZoneMapValue) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpGt, Column: col, Value: v}
}

func ZMGte(col string, v ZoneMapValue) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpGte, Column: col, Value: v}
}

func ZMBetween(col string, low, high ZoneMapValue) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpBetween, Column: col, Low: low, High: high}
}

func ZMIn(col string, values ...ZoneMapValue) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpIn, Column: col, Values: values}
}

func ZMIsNull(col string) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpIsNull, Column: col}
}

func ZMIsNotNull(col string) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpIsNotNull, Column: col}
}

func ZMLikePrefix(col string, pattern string) *ZoneMapPredicate {
	return &ZoneMapPredicate{Op: ZoneMapOpLikePrefix, Column: col, Pattern: pattern}
}

func ZMTrue() *ZoneMapPredicate  { return &ZoneMapPredicate{Op: ZoneMapOpTrue} }
func ZMFalse() *ZoneMapPredicate { return &ZoneMapPredicate{Op: ZoneMapOpFalse} }

// ZoneMapPruneStats reports exact part/granule pruning effectiveness for
// EXPLAIN ANALYZE and diagnostics.
type ZoneMapPruneStats struct {
	TotalParts                    int
	PrunedParts                   int
	KeptParts                     int
	TotalGranules                 int
	PrunedGranules                int
	KeptGranules                  int
	UsedOrderByPrefixBinarySearch bool
}

// EvalPartZoneMap returns true if the part MAY contain at least one row
// matching pred, or false if the part is mathematically proven empty for pred.
func EvalPartZoneMap(part PartZoneMap, pred *ZoneMapPredicate) bool {
	if part.RowCount <= 0 {
		return false
	}
	if pred == nil {
		return true
	}
	norm := normalizeZoneMapPredicate(pred)
	return evalColumnMapPredicate(part.RowCount, part.Columns, norm)
}

// EvalGranuleZoneMap returns true if the granule MAY contain at least one row
// matching pred, or false if the granule is mathematically proven empty.
func EvalGranuleZoneMap(granule GranuleZoneMap, pred *ZoneMapPredicate) bool {
	if granule.RowCount <= 0 {
		return false
	}
	if pred == nil {
		return true
	}
	norm := normalizeZoneMapPredicate(pred)
	return evalColumnMapPredicate(granule.RowCount, granule.Columns, norm)
}

// EvalColumnZoneMap evaluates a single-column predicate directly against one
// ColumnZoneMap.
func EvalColumnZoneMap(zm ColumnZoneMap, pred *ZoneMapPredicate) bool {
	if zm.RowCount <= 0 {
		return false
	}
	if pred == nil {
		return true
	}
	norm := normalizeZoneMapPredicate(pred)
	return evalColumnMapPredicate(zm.RowCount, map[string]ColumnZoneMap{zm.Column: zm}, norm)
}

// PrunePartsByZoneMaps returns the sorted indices of surviving parts and exact
// pruning statistics. When orderBy is non-empty and parts are monotonically
// ordered by orderBy[0], it first performs O(log P) binary-search skipping on
// leading-key bounds before evaluating secondary predicates.
func PrunePartsByZoneMaps(parts []PartZoneMap, pred *ZoneMapPredicate, orderBy []string) ([]int, ZoneMapPruneStats) {
	stats := ZoneMapPruneStats{TotalParts: len(parts)}
	for i := range parts {
		stats.TotalGranules += len(parts[i].Granules)
	}
	if len(parts) == 0 {
		return nil, stats
	}
	if pred == nil {
		kept := make([]int, 0, len(parts))
		for i := range parts {
			if parts[i].RowCount > 0 {
				kept = append(kept, i)
				stats.KeptGranules += len(parts[i].Granules)
			} else {
				stats.PrunedGranules += len(parts[i].Granules)
			}
		}
		stats.KeptParts = len(kept)
		stats.PrunedParts = stats.TotalParts - stats.KeptParts
		return kept, stats
	}

	norm := normalizeZoneMapPredicate(pred)
	lo, hi := 0, len(parts)
	if len(orderBy) > 0 {
		if newLo, newHi, used := narrowRangeByOrderBy(len(parts), func(i int, col string) (ColumnZoneMap, bool) {
			if parts[i].Columns == nil {
				return ColumnZoneMap{}, false
			}
			zm, ok := parts[i].Columns[col]
			return zm, ok
		}, norm, orderBy); used {
			lo, hi = newLo, newHi
			stats.UsedOrderByPrefixBinarySearch = true
		}
	}

	// Count granules in parts skipped by binary search.
	for i := 0; i < lo; i++ {
		stats.PrunedGranules += len(parts[i].Granules)
	}
	for i := hi; i < len(parts); i++ {
		stats.PrunedGranules += len(parts[i].Granules)
	}

	kept := make([]int, 0, hi-lo)
	for i := lo; i < hi; i++ {
		if parts[i].RowCount <= 0 || !evalColumnMapPredicate(parts[i].RowCount, parts[i].Columns, norm) {
			stats.PrunedGranules += len(parts[i].Granules)
			continue
		}
		kept = append(kept, i)
		if len(parts[i].Granules) > 0 {
			gKept, gStats := PruneGranulesByZoneMaps(parts[i].Granules, norm, orderBy)
			stats.KeptGranules += len(gKept)
			stats.PrunedGranules += gStats.PrunedGranules
			if gStats.UsedOrderByPrefixBinarySearch {
				stats.UsedOrderByPrefixBinarySearch = true
			}
		}
	}
	stats.KeptParts = len(kept)
	stats.PrunedParts = stats.TotalParts - stats.KeptParts
	return kept, stats
}

// PruneGranulesByZoneMaps returns the sorted indices of surviving granules and
// exact pruning statistics. When orderBy is non-empty and granules are
// monotonically ordered by orderBy[0], it performs O(log G) prefix binary
// search before evaluating remaining predicates.
func PruneGranulesByZoneMaps(granules []GranuleZoneMap, pred *ZoneMapPredicate, orderBy []string) ([]int, ZoneMapPruneStats) {
	stats := ZoneMapPruneStats{TotalGranules: len(granules)}
	if len(granules) == 0 {
		return nil, stats
	}
	if pred == nil {
		kept := make([]int, 0, len(granules))
		for i := range granules {
			if granules[i].RowCount > 0 {
				kept = append(kept, i)
			}
		}
		stats.KeptGranules = len(kept)
		stats.PrunedGranules = stats.TotalGranules - stats.KeptGranules
		return kept, stats
	}

	norm := normalizeZoneMapPredicate(pred)
	lo, hi := 0, len(granules)
	if len(orderBy) > 0 {
		if newLo, newHi, used := narrowRangeByOrderBy(len(granules), func(i int, col string) (ColumnZoneMap, bool) {
			if granules[i].Columns == nil {
				return ColumnZoneMap{}, false
			}
			zm, ok := granules[i].Columns[col]
			return zm, ok
		}, norm, orderBy); used {
			lo, hi = newLo, newHi
			stats.UsedOrderByPrefixBinarySearch = true
		}
	}

	kept := make([]int, 0, hi-lo)
	for i := lo; i < hi; i++ {
		if granules[i].RowCount <= 0 {
			continue
		}
		if evalColumnMapPredicate(granules[i].RowCount, granules[i].Columns, norm) {
			kept = append(kept, i)
		}
	}
	stats.KeptGranules = len(kept)
	stats.PrunedGranules = stats.TotalGranules - stats.KeptGranules
	return kept, stats
}

// BuildPartZoneMapFromColumnPart extracts part-level and granule-level zone
// maps from a typedcolumn ColumnPart using its ColumnStats and EncodedGranule
// Min/Max + NullCount metadata.
func BuildPartZoneMapFromColumnPart(part *ColumnPart) PartZoneMap {
	if part == nil {
		return PartZoneMap{}
	}
	out := PartZoneMap{
		PartID:   part.Descriptor.PartID,
		RowCount: part.Descriptor.RowCount,
		Columns:  make(map[string]ColumnZoneMap, len(part.Columns)),
	}
	numGranules := len(part.Descriptor.Granules)
	if numGranules > 0 {
		out.Granules = make([]GranuleZoneMap, numGranules)
		for i, gd := range part.Descriptor.Granules {
			out.Granules[i] = GranuleZoneMap{
				GranuleIndex: gd.Ordinal,
				FirstRow:     gd.FirstRow,
				RowCount:     gd.RowCount,
				Columns:      make(map[string]ColumnZoneMap, len(part.Columns)),
			}
		}
	}
	for name, col := range part.Columns {
		if col.Definition.StatsDisabled {
			continue
		}
		kind := zoneMapKindForColumnType(col.Definition.Type)
		if kind == ZoneMapKindUnknown {
			continue
		}
		if st, ok := part.ColumnStats.Int64Column(name); ok && kind == ZoneMapKindInt64 {
			out.Columns[name] = ColumnZoneMap{
				Column:    name,
				Kind:      kind,
				RowCount:  st.Count,
				NullCount: st.NullCount,
				HasMinMax: st.HasMinMax,
				Min:       ZoneMapInt64(st.Min),
				Max:       ZoneMapInt64(st.Max),
			}
		} else if len(col.Blocks) > 0 {
			allNonNullHave := true
			hasAnyMinMax := false
			var minV, maxV int64
			nullCount := 0
			totalRows := 0
			for _, blk := range col.Blocks {
				g := blk.Granule
				totalRows += g.Rows
				nullCount += g.NullCount
				if !g.HasMinMax {
					if g.NullCount < g.Rows {
						allNonNullHave = false
					}
					continue
				}
				if !hasAnyMinMax {
					minV = g.Min
					maxV = g.Max
					hasAnyMinMax = true
				} else {
					if g.Min < minV {
						minV = g.Min
					}
					if g.Max > maxV {
						maxV = g.Max
					}
				}
			}
			out.Columns[name] = ColumnZoneMap{
				Column:    name,
				Kind:      kind,
				RowCount:  totalRows,
				NullCount: nullCount,
				HasMinMax: allNonNullHave && hasAnyMinMax,
				Min:       zoneMapValueFromEncodedInt64(kind, minV),
				Max:       zoneMapValueFromEncodedInt64(kind, maxV),
			}
		}
		if len(col.Blocks) == numGranules {
			for bi, blk := range col.Blocks {
				g := blk.Granule
				out.Granules[bi].Columns[name] = ColumnZoneMap{
					Column:    name,
					Kind:      kind,
					RowCount:  g.Rows,
					NullCount: g.NullCount,
					HasMinMax: g.HasMinMax,
					Min:       zoneMapValueFromEncodedInt64(kind, g.Min),
					Max:       zoneMapValueFromEncodedInt64(kind, g.Max),
				}
			}
		}
	}
	return out
}

func zoneMapKindForColumnType(ct ColumnType) ZoneMapValueKind {
	switch ct {
	case ColumnTypeInt8, ColumnTypeInt16, ColumnTypeInt32, ColumnTypeInt64:
		return ZoneMapKindInt64
	case ColumnTypeUint8, ColumnTypeUint16, ColumnTypeUint32:
		return ZoneMapKindInt64
	case ColumnTypeBool:
		return ZoneMapKindBool
	default:
		return ZoneMapKindUnknown
	}
}

func zoneMapValueFromEncodedInt64(kind ZoneMapValueKind, v int64) ZoneMapValue {
	if kind == ZoneMapKindBool {
		return ZoneMapBool(v != 0)
	}
	return ZoneMapInt64(v)
}

// normalizeZoneMapPredicate pushes NOT down to leaves using Kleene 3-valued
// De Morgan laws, which are exact for SQL WHERE semantics.
func normalizeZoneMapPredicate(p *ZoneMapPredicate) *ZoneMapPredicate {
	if p == nil {
		return ZMTrue()
	}
	switch p.Op {
	case ZoneMapOpNot:
		if len(p.Children) == 0 || p.Children[0] == nil {
			return ZMTrue()
		}
		return negateZoneMapPredicate(p.Children[0])
	case ZoneMapOpAnd:
		children := make([]*ZoneMapPredicate, 0, len(p.Children))
		for _, c := range p.Children {
			nc := normalizeZoneMapPredicate(c)
			if nc.Op == ZoneMapOpFalse {
				return ZMFalse()
			}
			if nc.Op == ZoneMapOpTrue {
				continue
			}
			children = append(children, nc)
		}
		if len(children) == 0 {
			return ZMTrue()
		}
		if len(children) == 1 {
			return children[0]
		}
		return &ZoneMapPredicate{Op: ZoneMapOpAnd, Children: children}
	case ZoneMapOpOr:
		children := make([]*ZoneMapPredicate, 0, len(p.Children))
		for _, c := range p.Children {
			nc := normalizeZoneMapPredicate(c)
			if nc.Op == ZoneMapOpTrue {
				return ZMTrue()
			}
			if nc.Op == ZoneMapOpFalse {
				continue
			}
			children = append(children, nc)
		}
		if len(children) == 0 {
			return ZMFalse()
		}
		if len(children) == 1 {
			return children[0]
		}
		return &ZoneMapPredicate{Op: ZoneMapOpOr, Children: children}
	default:
		return p
	}
}

func negateZoneMapPredicate(p *ZoneMapPredicate) *ZoneMapPredicate {
	if p == nil {
		return ZMFalse()
	}
	switch p.Op {
	case ZoneMapOpTrue:
		return ZMFalse()
	case ZoneMapOpFalse:
		return ZMTrue()
	case ZoneMapOpNot:
		if len(p.Children) == 0 || p.Children[0] == nil {
			return ZMFalse()
		}
		return normalizeZoneMapPredicate(p.Children[0])
	case ZoneMapOpAnd:
		children := make([]*ZoneMapPredicate, len(p.Children))
		for i, c := range p.Children {
			children[i] = negateZoneMapPredicate(c)
		}
		return normalizeZoneMapPredicate(&ZoneMapPredicate{Op: ZoneMapOpOr, Children: children})
	case ZoneMapOpOr:
		children := make([]*ZoneMapPredicate, len(p.Children))
		for i, c := range p.Children {
			children[i] = negateZoneMapPredicate(c)
		}
		return normalizeZoneMapPredicate(&ZoneMapPredicate{Op: ZoneMapOpAnd, Children: children})
	case ZoneMapOpEq:
		return &ZoneMapPredicate{Op: ZoneMapOpNeq, Column: p.Column, Value: p.Value}
	case ZoneMapOpNeq:
		return &ZoneMapPredicate{Op: ZoneMapOpEq, Column: p.Column, Value: p.Value}
	case ZoneMapOpLt:
		return &ZoneMapPredicate{Op: ZoneMapOpGte, Column: p.Column, Value: p.Value}
	case ZoneMapOpLte:
		return &ZoneMapPredicate{Op: ZoneMapOpGt, Column: p.Column, Value: p.Value}
	case ZoneMapOpGt:
		return &ZoneMapPredicate{Op: ZoneMapOpLte, Column: p.Column, Value: p.Value}
	case ZoneMapOpGte:
		return &ZoneMapPredicate{Op: ZoneMapOpLt, Column: p.Column, Value: p.Value}
	case ZoneMapOpBetween:
		if cmp, ok := compareZoneMapValues(p.Low, p.High); ok && cmp > 0 {
			// BETWEEN lo AND hi with lo > hi is always FALSE for non-nulls,
			// so NOT BETWEEN is TRUE for any non-null value.
			return ZMIsNotNull(p.Column)
		}
		return ZMOr(ZMLt(p.Column, p.Low), ZMGt(p.Column, p.High))
	case ZoneMapOpIn:
		if len(p.Values) == 0 {
			return ZMTrue()
		}
		return &ZoneMapPredicate{Op: ZoneMapOpNotIn, Column: p.Column, Values: p.Values}
	case ZoneMapOpNotIn:
		return &ZoneMapPredicate{Op: ZoneMapOpIn, Column: p.Column, Values: p.Values}
	case ZoneMapOpIsNull:
		return ZMIsNotNull(p.Column)
	case ZoneMapOpIsNotNull:
		return ZMIsNull(p.Column)
	case ZoneMapOpLikePrefix:
		return &ZoneMapPredicate{Op: ZoneMapOpNotLikePrefix, Column: p.Column, Pattern: p.Pattern}
	case ZoneMapOpNotLikePrefix:
		return &ZoneMapPredicate{Op: ZoneMapOpLikePrefix, Column: p.Column, Pattern: p.Pattern}
	default:
		return ZMTrue()
	}
}

func evalColumnMapPredicate(rowCount int, cols map[string]ColumnZoneMap, p *ZoneMapPredicate) bool {
	if rowCount <= 0 {
		return false
	}
	if p == nil {
		return true
	}
	switch p.Op {
	case ZoneMapOpTrue:
		return true
	case ZoneMapOpFalse:
		return false
	case ZoneMapOpAnd:
		for _, c := range p.Children {
			if !evalColumnMapPredicate(rowCount, cols, c) {
				return false
			}
		}
		return true
	case ZoneMapOpOr:
		if len(p.Children) == 0 {
			return false
		}
		for _, c := range p.Children {
			if evalColumnMapPredicate(rowCount, cols, c) {
				return true
			}
		}
		return false
	case ZoneMapOpNot:
		return evalColumnMapPredicate(rowCount, cols, normalizeZoneMapPredicate(p))
	default:
		zm, ok := cols[p.Column]
		if !ok {
			// Unknown column metadata: conservative (never false negative).
			// Exception: constant-empty IN () or inverted BETWEEN lo > hi.
			if p.Op == ZoneMapOpIn && len(p.Values) == 0 {
				return false
			}
			if p.Op == ZoneMapOpBetween {
				if cmp, ok := compareZoneMapValues(p.Low, p.High); ok && cmp > 0 {
					return false
				}
			}
			return true
		}
		if zm.RowCount <= 0 {
			return false
		}
		return evalLeafZoneMap(zm, p)
	}
}

func evalLeafZoneMap(zm ColumnZoneMap, p *ZoneMapPredicate) bool {
	allNull := zm.NullCount >= 0 && zm.NullCount >= zm.RowCount
	noNull := zm.NullCount == 0

	switch p.Op {
	case ZoneMapOpIsNull:
		if noNull {
			return false
		}
		return true
	case ZoneMapOpIsNotNull:
		if allNull {
			return false
		}
		return true
	}

	// All comparison predicates evaluate to UNKNOWN (never TRUE) on NULL rows.
	if allNull {
		return false
	}

	// Float64 NaN guard: if either zone or predicate involves NaN, stay conservative.
	if zm.Kind == ZoneMapKindFloat64 && zm.HasNaN {
		return true
	}

	switch p.Op {
	case ZoneMapOpEq:
		if len(zm.Dictionary) > 0 && zm.Kind == ZoneMapKindString && p.Value.Kind == ZoneMapKindString {
			for _, s := range zm.Dictionary {
				if s == p.Value.String {
					return true
				}
			}
			return false
		}
		if !zm.HasMinMax {
			return true
		}
		cMin, okMin := compareZoneMapValues(p.Value, zm.Min)
		cMax, okMax := compareZoneMapValues(p.Value, zm.Max)
		if !okMin || !okMax {
			return true
		}
		return cMin >= 0 && cMax <= 0

	case ZoneMapOpNeq:
		if len(zm.Dictionary) > 0 && zm.Kind == ZoneMapKindString && p.Value.Kind == ZoneMapKindString {
			for _, s := range zm.Dictionary {
				if s != p.Value.String {
					return true
				}
			}
			return false
		}
		if !zm.HasMinMax {
			return true
		}
		cMin, okMin := compareZoneMapValues(zm.Min, p.Value)
		cMax, okMax := compareZoneMapValues(zm.Max, p.Value)
		if !okMin || !okMax {
			return true
		}
		// Only provably empty if every non-null value in the zone equals p.Value.
		return !(cMin == 0 && cMax == 0)

	case ZoneMapOpLt:
		if !zm.HasMinMax {
			return true
		}
		cMin, ok := compareZoneMapValues(zm.Min, p.Value)
		if !ok {
			return true
		}
		return cMin < 0

	case ZoneMapOpLte:
		if !zm.HasMinMax {
			return true
		}
		cMin, ok := compareZoneMapValues(zm.Min, p.Value)
		if !ok {
			return true
		}
		return cMin <= 0

	case ZoneMapOpGt:
		if !zm.HasMinMax {
			return true
		}
		cMax, ok := compareZoneMapValues(zm.Max, p.Value)
		if !ok {
			return true
		}
		return cMax > 0

	case ZoneMapOpGte:
		if !zm.HasMinMax {
			return true
		}
		cMax, ok := compareZoneMapValues(zm.Max, p.Value)
		if !ok {
			return true
		}
		return cMax >= 0

	case ZoneMapOpBetween:
		if cmp, ok := compareZoneMapValues(p.Low, p.High); ok && cmp > 0 {
			return false
		}
		if len(zm.Dictionary) > 0 && zm.Kind == ZoneMapKindString &&
			p.Low.Kind == ZoneMapKindString && p.High.Kind == ZoneMapKindString {
			for _, s := range zm.Dictionary {
				if s >= p.Low.String && s <= p.High.String {
					return true
				}
			}
			return false
		}
		if !zm.HasMinMax {
			return true
		}
		cMaxLow, ok1 := compareZoneMapValues(zm.Max, p.Low)
		cMinHigh, ok2 := compareZoneMapValues(zm.Min, p.High)
		if !ok1 || !ok2 {
			return true
		}
		return cMaxLow >= 0 && cMinHigh <= 0

	case ZoneMapOpIn:
		if len(p.Values) == 0 {
			return false
		}
		if len(zm.Dictionary) > 0 && zm.Kind == ZoneMapKindString {
			dictSet := make(map[string]struct{}, len(zm.Dictionary))
			for _, s := range zm.Dictionary {
				dictSet[s] = struct{}{}
			}
			for _, v := range p.Values {
				if v.Kind != ZoneMapKindString {
					return true
				}
				if _, ok := dictSet[v.String]; ok {
					return true
				}
			}
			return false
		}
		if !zm.HasMinMax {
			return true
		}
		for _, v := range p.Values {
			cMin, okMin := compareZoneMapValues(v, zm.Min)
			cMax, okMax := compareZoneMapValues(v, zm.Max)
			if !okMin || !okMax {
				return true
			}
			if cMin >= 0 && cMax <= 0 {
				return true
			}
		}
		return false

	case ZoneMapOpNotIn:
		if len(p.Values) == 0 {
			return true
		}
		if len(zm.Dictionary) > 0 && zm.Kind == ZoneMapKindString {
			valSet := make(map[string]struct{}, len(p.Values))
			for _, v := range p.Values {
				if v.Kind != ZoneMapKindString {
					return true
				}
				valSet[v.String] = struct{}{}
			}
			for _, s := range zm.Dictionary {
				if _, excluded := valSet[s]; !excluded {
					return true
				}
			}
			return false
		}
		if !zm.HasMinMax {
			return true
		}
		// Only provably empty if the zone has a single distinct non-null value
		// (Min == Max) and that value is in p.Values.
		cMM, ok := compareZoneMapValues(zm.Min, zm.Max)
		if !ok || cMM != 0 {
			return true
		}
		for _, v := range p.Values {
			c, ok := compareZoneMapValues(zm.Min, v)
			if !ok {
				return true
			}
			if c == 0 {
				return false
			}
		}
		return true

	case ZoneMapOpLikePrefix:
		if zm.Kind != ZoneMapKindString {
			return true
		}
		if len(zm.Dictionary) > 0 {
			for _, s := range zm.Dictionary {
				if matchZoneMapLike(s, p.Pattern) {
					return true
				}
			}
			return false
		}
		if !zm.HasMinMax || zm.Min.Kind != ZoneMapKindString || zm.Max.Kind != ZoneMapKindString {
			return true
		}
		prefix, exact, _ := extractLikeLiteralPrefix(p.Pattern)
		if exact {
			return prefix >= zm.Min.String && prefix <= zm.Max.String
		}
		if prefix == "" {
			return true
		}
		if zm.Max.String < prefix {
			return false
		}
		if upper, ok := nextStringPrefixBound(prefix); ok && zm.Min.String >= upper {
			return false
		}
		return true

	case ZoneMapOpNotLikePrefix:
		if zm.Kind != ZoneMapKindString {
			return true
		}
		if len(zm.Dictionary) > 0 {
			for _, s := range zm.Dictionary {
				if !matchZoneMapLike(s, p.Pattern) {
					return true
				}
			}
			return false
		}
		prefix, exact, purePrefix := extractLikeLiteralPrefix(p.Pattern)
		if purePrefix && prefix == "" {
			// Pattern is "%" (or "%%..."): matches every non-null string, so NOT LIKE is empty.
			return false
		}
		if !zm.HasMinMax || zm.Min.Kind != ZoneMapKindString || zm.Max.Kind != ZoneMapKindString {
			return true
		}
		if exact {
			return !(zm.Min.String == prefix && zm.Max.String == prefix)
		}
		if purePrefix && prefix != "" {
			// If Min and Max both start with prefix, every string in [Min, Max]
			// also starts with prefix and therefore matches prefix+"%".
			if strings.HasPrefix(zm.Min.String, prefix) && strings.HasPrefix(zm.Max.String, prefix) {
				return false
			}
		}
		return true

	default:
		return true
	}
}

// compareZoneMapValues returns (-1, 0, +1) and true if a and b are comparable.
// Returns (0, false) if kinds mismatch or either float64 is NaN.
func compareZoneMapValues(a, b ZoneMapValue) (int, bool) {
	if a.Kind != b.Kind || a.Kind == ZoneMapKindUnknown {
		return 0, false
	}
	switch a.Kind {
	case ZoneMapKindInt64:
		if a.Int64 < b.Int64 {
			return -1, true
		}
		if a.Int64 > b.Int64 {
			return 1, true
		}
		return 0, true
	case ZoneMapKindUint64:
		if a.Uint64 < b.Uint64 {
			return -1, true
		}
		if a.Uint64 > b.Uint64 {
			return 1, true
		}
		return 0, true
	case ZoneMapKindFloat64:
		if math.IsNaN(a.Float64) || math.IsNaN(b.Float64) {
			return 0, false
		}
		fa, fb := a.Float64, b.Float64
		if fa == 0 {
			fa = 0
		}
		if fb == 0 {
			fb = 0
		}
		if fa < fb {
			return -1, true
		}
		if fa > fb {
			return 1, true
		}
		return 0, true
	case ZoneMapKindString:
		if a.String < b.String {
			return -1, true
		}
		if a.String > b.String {
			return 1, true
		}
		return 0, true
	case ZoneMapKindBool:
		if a.Bool == b.Bool {
			return 0, true
		}
		if !a.Bool && b.Bool {
			return -1, true
		}
		return 1, true
	case ZoneMapKindTimestamp:
		if a.Timestamp < b.Timestamp {
			return -1, true
		}
		if a.Timestamp > b.Timestamp {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
}

// extractLikeLiteralPrefix returns:
// - prefix: the literal prefix before the first '%' or '_'
// - exact: true iff pattern contains neither '%' nor '_'
// - purePrefix: true iff everything after prefix consists solely of '%' characters
func extractLikeLiteralPrefix(pattern string) (prefix string, exact bool, purePrefix bool) {
	idx := strings.IndexAny(pattern, "%_")
	if idx < 0 {
		return pattern, true, false
	}
	prefix = pattern[:idx]
	rest := pattern[idx:]
	pure := true
	for i := 0; i < len(rest); i++ {
		if rest[i] != '%' {
			pure = false
			break
		}
	}
	return prefix, false, pure
}

// nextStringPrefixBound computes the smallest byte string strictly greater than
// all strings having prefix. Returns ("", false) if prefix is empty or all 0xff.
func nextStringPrefixBound(prefix string) (string, bool) {
	if len(prefix) == 0 {
		return "", false
	}
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1]), true
		}
	}
	return "", false
}

func matchZoneMapLike(s, pat string) bool {
	if pat == "%" {
		return true
	}
	if !strings.Contains(pat, "_") {
		if !strings.Contains(pat, "%") {
			return s == pat
		}
		if strings.HasSuffix(pat, "%") && !strings.Contains(pat[:len(pat)-1], "%") {
			return strings.HasPrefix(s, pat[:len(pat)-1])
		}
		if strings.HasPrefix(pat, "%") && !strings.Contains(pat[1:], "%") {
			return strings.HasSuffix(s, pat[1:])
		}
	}
	return matchZoneMapLikeRunes([]rune(s), []rune(pat))
}

func matchZoneMapLikeRunes(s, p []rune) bool {
	si, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(p) && p[pi] == '%' {
			starIdx = pi
			matchIdx = si
			pi++
			continue
		}
		if pi < len(p) && (p[pi] == '_' || p[pi] == s[si]) {
			si++
			pi++
			continue
		}
		if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
			continue
		}
		return false
	}
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}

type columnKeyBounds struct {
	hasLow   bool
	low      ZoneMapValue
	lowIncl  bool
	hasHigh  bool
	high     ZoneMapValue
	highIncl bool
	isEq     bool
	eqVal    ZoneMapValue
	empty    bool
}

func (b *columnKeyBounds) applyLower(v ZoneMapValue, incl bool) {
	if b.empty {
		return
	}
	if !b.hasLow {
		b.hasLow = true
		b.low = v
		b.lowIncl = incl
	} else {
		cmp, ok := compareZoneMapValues(v, b.low)
		if !ok {
			return
		}
		if cmp > 0 || (cmp == 0 && !incl) {
			b.low = v
			b.lowIncl = incl
		}
	}
	b.checkEmpty()
}

func (b *columnKeyBounds) applyUpper(v ZoneMapValue, incl bool) {
	if b.empty {
		return
	}
	if !b.hasHigh {
		b.hasHigh = true
		b.high = v
		b.highIncl = incl
	} else {
		cmp, ok := compareZoneMapValues(v, b.high)
		if !ok {
			return
		}
		if cmp < 0 || (cmp == 0 && !incl) {
			b.high = v
			b.highIncl = incl
		}
	}
	b.checkEmpty()
}

func (b *columnKeyBounds) checkEmpty() {
	if !b.hasLow || !b.hasHigh {
		return
	}
	cmp, ok := compareZoneMapValues(b.low, b.high)
	if !ok {
		return
	}
	if cmp > 0 || (cmp == 0 && (!b.lowIncl || !b.highIncl)) {
		b.empty = true
		return
	}
	if cmp == 0 && b.lowIncl && b.highIncl {
		b.isEq = true
		b.eqVal = b.low
	}
}

func extractColumnBounds(p *ZoneMapPredicate, col string, out *columnKeyBounds) {
	if p == nil || out.empty {
		return
	}
	switch p.Op {
	case ZoneMapOpAnd:
		for _, c := range p.Children {
			extractColumnBounds(c, col, out)
		}
	case ZoneMapOpEq:
		if p.Column == col {
			out.applyLower(p.Value, true)
			out.applyUpper(p.Value, true)
		}
	case ZoneMapOpGt:
		if p.Column == col {
			out.applyLower(p.Value, false)
		}
	case ZoneMapOpGte:
		if p.Column == col {
			out.applyLower(p.Value, true)
		}
	case ZoneMapOpLt:
		if p.Column == col {
			out.applyUpper(p.Value, false)
		}
	case ZoneMapOpLte:
		if p.Column == col {
			out.applyUpper(p.Value, true)
		}
	case ZoneMapOpBetween:
		if p.Column == col {
			out.applyLower(p.Low, true)
			out.applyUpper(p.High, true)
		}
	case ZoneMapOpLikePrefix:
		if p.Column == col {
			prefix, exact, _ := extractLikeLiteralPrefix(p.Pattern)
			if exact {
				v := ZoneMapString(prefix)
				out.applyLower(v, true)
				out.applyUpper(v, true)
			} else if prefix != "" {
				out.applyLower(ZoneMapString(prefix), true)
				if upper, ok := nextStringPrefixBound(prefix); ok {
					out.applyUpper(ZoneMapString(upper), false)
				}
			}
		}
	}
}

// narrowRangeByOrderBy checks if the n zones are monotonically sorted on
// orderBy[0] (NULLs last) and, when a leading-key range/equality/BETWEEN/prefix
// bound exists in pred, binary-searches [0, n) in O(log n) to skip out-of-range
// zones. When leading key has equality and orderBy[1] also has bounds, it
// further narrows pure-equality interior zones on orderBy[1].
func narrowRangeByOrderBy(
	n int,
	getCol func(i int, col string) (ColumnZoneMap, bool),
	pred *ZoneMapPredicate,
	orderBy []string,
) (lo int, hi int, used bool) {
	if n == 0 || len(orderBy) == 0 || pred == nil {
		return 0, n, false
	}
	leadCol := orderBy[0]
	var bounds columnKeyBounds
	extractColumnBounds(pred, leadCol, &bounds)
	if !bounds.empty && !bounds.hasLow && !bounds.hasHigh {
		return 0, n, false
	}
	if bounds.empty {
		return 0, 0, true
	}

	// Verify monotonicity of non-null zones on leadCol (trailing all-NULL zones allowed).
	nonNullEnd, ok := verifyMonotonicOrderByColumn(n, func(i int) (ColumnZoneMap, bool) {
		return getCol(i, leadCol)
	})
	if !ok {
		return 0, n, false
	}
	if nonNullEnd == 0 {
		// All zones are all-NULL on leadCol; a non-null bound cannot match any zone.
		return 0, 0, true
	}

	lo, hi = 0, nonNullEnd
	if bounds.hasLow {
		lo = sort.Search(nonNullEnd, func(i int) bool {
			zm, _ := getCol(i, leadCol)
			cmp, ok := compareZoneMapValues(zm.Max, bounds.low)
			if !ok {
				return true
			}
			if bounds.lowIncl {
				return cmp >= 0
			}
			return cmp > 0
		})
	}
	if bounds.hasHigh && lo < hi {
		hi = lo + sort.Search(hi-lo, func(offset int) bool {
			zm, _ := getCol(lo+offset, leadCol)
			cmp, ok := compareZoneMapValues(zm.Min, bounds.high)
			if !ok {
				return false
			}
			if bounds.highIncl {
				return cmp > 0
			}
			return cmp >= 0
		})
	}

	// Secondary key narrowing when leading key is fixed by equality (col0 = v0)
	// and orderBy[1] has bounds.
	if bounds.isEq && len(orderBy) > 1 && hi-lo > 1 {
		secCol := orderBy[1]
		var secBounds columnKeyBounds
		extractColumnBounds(pred, secCol, &secBounds)
		if secBounds.empty {
			return 0, 0, true
		}
		if secBounds.hasLow || secBounds.hasHigh {
			// Find contiguous pure sub-range [pureLo, pureHi) where col0.Min == col0.Max == eqVal.
			pureLo := lo
			for pureLo < hi {
				zm, _ := getCol(pureLo, leadCol)
				c1, ok1 := compareZoneMapValues(zm.Min, bounds.eqVal)
				c2, ok2 := compareZoneMapValues(zm.Max, bounds.eqVal)
				if ok1 && ok2 && c1 == 0 && c2 == 0 {
					break
				}
				pureLo++
			}
			pureHi := hi
			for pureHi > pureLo {
				zm, _ := getCol(pureHi-1, leadCol)
				c1, ok1 := compareZoneMapValues(zm.Min, bounds.eqVal)
				c2, ok2 := compareZoneMapValues(zm.Max, bounds.eqVal)
				if ok1 && ok2 && c1 == 0 && c2 == 0 {
					break
				}
				pureHi--
			}
			if pureHi-pureLo > 1 {
				subLen := pureHi - pureLo
				if secNonNullEnd, secOK := verifyMonotonicOrderByColumn(subLen, func(k int) (ColumnZoneMap, bool) {
					return getCol(pureLo+k, secCol)
				}); secOK && secNonNullEnd > 0 {
					secLo := 0
					if secBounds.hasLow {
						secLo = sort.Search(secNonNullEnd, func(k int) bool {
							zm, _ := getCol(pureLo+k, secCol)
							cmp, ok := compareZoneMapValues(zm.Max, secBounds.low)
							if !ok {
								return true
							}
							if secBounds.lowIncl {
								return cmp >= 0
							}
							return cmp > 0
						})
					}
					secHi := secNonNullEnd
					if secBounds.hasHigh && secLo < secHi {
						secHi = secLo + sort.Search(secHi-secLo, func(offset int) bool {
							zm, _ := getCol(pureLo+secLo+offset, secCol)
							cmp, ok := compareZoneMapValues(zm.Min, secBounds.high)
							if !ok {
								return false
							}
							if secBounds.highIncl {
								return cmp > 0
							}
							return cmp >= 0
						})
					}
					// If no boundary zones exist outside [pureLo, pureHi), we can
					// directly tighten [lo, hi).
					if pureLo == lo {
						lo = pureLo + secLo
					}
					if pureHi == hi {
						hi = pureLo + secHi
					}
				}
			}
		}
	}

	return lo, hi, true
}

// verifyMonotonicOrderByColumn checks that zones [0, nonNullEnd) have valid
// HasMinMax with non-decreasing Min and Max (no NaN), and zones [nonNullEnd, n)
// are all-NULL. Returns (nonNullEnd, true) if safe for binary search.
func verifyMonotonicOrderByColumn(n int, get func(i int) (ColumnZoneMap, bool)) (int, bool) {
	seenAllNullTail := false
	nonNullEnd := n
	var prevMin, prevMax ZoneMapValue
	hasPrev := false
	for i := 0; i < n; i++ {
		zm, ok := get(i)
		if !ok || zm.RowCount <= 0 {
			return 0, false
		}
		if zm.Kind == ZoneMapKindFloat64 && zm.HasNaN {
			return 0, false
		}
		isAllNull := zm.NullCount >= 0 && zm.NullCount >= zm.RowCount
		if isAllNull {
			if !seenAllNullTail {
				seenAllNullTail = true
				nonNullEnd = i
			}
			continue
		}
		if seenAllNullTail || !zm.HasMinMax {
			return 0, false
		}
		if hasPrev {
			cMin, ok1 := compareZoneMapValues(prevMin, zm.Min)
			cMax, ok2 := compareZoneMapValues(prevMax, zm.Max)
			if !ok1 || !ok2 || cMin > 0 || cMax > 0 {
				return 0, false
			}
		}
		prevMin, prevMax = zm.Min, zm.Max
		hasPrev = true
	}
	return nonNullEnd, true
}
