package collections

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"strings"
	"sync"
	"sync/atomic"
)

// ColumnMetadataAggOp identifies an aggregate answerable directly from
// typedcolumn part metadata (ColumnStats) without decoding column payloads.
type ColumnMetadataAggOp uint8

const (
	ColumnMetadataAggCountStar ColumnMetadataAggOp = iota + 1
	ColumnMetadataAggCount
	ColumnMetadataAggSum
	ColumnMetadataAggSumAddConst
	ColumnMetadataAggSumSubConst
	ColumnMetadataAggSumMulConst
	ColumnMetadataAggAvg
	ColumnMetadataAggMin
	ColumnMetadataAggMax
)

// ColumnMetadataAggSpec describes one metadata-direct aggregate request.
type ColumnMetadataAggSpec struct {
	Op     ColumnMetadataAggOp
	Column string
	Const  int64
}

// ColumnMetadataAggValue holds the computed result of one ColumnMetadataAggSpec.
type ColumnMetadataAggValue struct {
	HasValue bool
	IsFloat  bool
	Int64    int64
	Float64  float64
}

// ColumnMetadataAggResult holds the metadata-direct aggregate outputs and counters.
type ColumnMetadataAggResult struct {
	Values       []ColumnMetadataAggValue
	RowsExamined int64
	PartsScanned int64
}

// ColumnZoneOp identifies a zone-prunable predicate operator.
type ColumnZoneOp uint8

const (
	ColumnZoneOpEq ColumnZoneOp = iota + 1
	ColumnZoneOpNeq
	ColumnZoneOpLt
	ColumnZoneOpLte
	ColumnZoneOpGt
	ColumnZoneOpGte
	ColumnZoneOpIn
	ColumnZoneOpLike
)

// ColumnZonePredicate describes a conjunctive single-column predicate used to
// prune entire typedcolumn parts before decoding any column payloads.
type ColumnZonePredicate struct {
	Column          string
	Op              ColumnZoneOp
	IsString        bool
	IntVal          int64
	IntSet          []int64
	StrVal          string
	StrSet          []string
	CaseInsensitive bool
	Negated         bool
}

// ColumnTopKBound is a thread-safe dynamic threshold shared across workers
// during columnar Top-K scans to skip parts whose [Min, Max] cannot enter the Top-K.
type ColumnTopKBound struct {
	Column string
	Desc   bool
	mu     sync.Mutex
	active atomic.Bool
	bound  atomic.Int64
}

// Update monotonically tightens the shared threshold once a worker's bounded
// heap is full. Update is serialized under mu so concurrent initializations
// never clobber a tighter bound, while Current remains lock-free.
func (b *ColumnTopKBound) Update(val int64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.active.Load() {
		b.bound.Store(val)
		b.active.Store(true)
		return
	}
	cur := b.bound.Load()
	if b.Desc {
		// DESC Top-K keeps largest values; worst in heap is smallest -> tighten upward.
		if val <= cur {
			return
		}
	} else {
		// ASC Top-K keeps smallest values; worst in heap is largest -> tighten downward.
		if val >= cur {
			return
		}
	}
	b.bound.Store(val)
}

// Current returns the current active bound if any worker has filled its heap.
func (b *ColumnTopKBound) Current() (int64, bool) {
	if b == nil || !b.active.Load() {
		return 0, false
	}
	return b.bound.Load(), true
}

func addSignedInt128(lo uint64, hi int64, v int64) (uint64, int64) {
	vLo := uint64(v)
	var vHi int64
	if v < 0 {
		vHi = -1
	}
	sumLo, carry := bits.Add64(lo, vLo, 0)
	return sumLo, hi + vHi + int64(carry)
}

func signedInt128ToInt64Exact(lo uint64, hi int64) (int64, bool) {
	v := int64(lo)
	if v >= 0 && hi == 0 {
		return v, true
	}
	if v < 0 && hi == -1 {
		return v, true
	}
	return 0, false
}

func signedInt128ToFloat64(lo uint64, hi int64) float64 {
	const two64 = 18446744073709551616.0
	if hi >= 0 {
		return float64(hi)*two64 + float64(lo)
	}
	// Two's complement negate (hi, lo) so negative values near zero never suffer
	// floating-point cancellation (e.g. hi=-1, lo=MaxUint64 -> -1.0).
	magLo := ^lo + 1
	magHi := uint64(^hi)
	if magLo == 0 {
		magHi++
	}
	return -(float64(magHi)*two64 + float64(magLo))
}

func addInt64Overflows(a, b int64) bool {
	return (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b)
}

func subInt64Overflows(a, b int64) bool {
	return (b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b)
}

func mulInt64Overflows(a, b int64) bool {
	if a == 0 || b == 0 {
		return false
	}
	if (a == math.MinInt64 && b == -1) || (b == math.MinInt64 && a == -1) {
		return true
	}
	prod := a * b
	return prod/b != a
}

// QueryColumnMetadataAggregates answers unfiltered global aggregates directly
// from typedcolumn part ColumnStats metadata with zero column payload decoding
// (GranulesDecoded == 0, PrimaryDocsRead == 0). Returns ErrColumnQueryPlanUnsupported
// fail-closed whenever the collection has mutations, lacks typedcolumn parts,
// or any part lacks valid stats for a requested column.
func (c *Collection) QueryColumnMetadataAggregates(
	ctx context.Context,
	specs []ColumnMetadataAggSpec,
) (ColumnMetadataAggResult, error) {
	if c == nil {
		return ColumnMetadataAggResult{}, errCollectionNil
	}
	if len(specs) == 0 {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: empty metadata aggregate specs", ErrColumnQueryPlanUnsupported)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnMetadataAggResult{}, err
	}

	if err := c.flushBufferedWrites(); err != nil {
		return ColumnMetadataAggResult{}, err
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
		}
		return ColumnMetadataAggResult{}, err
	}
	if !view.ColumnStoreEnabled {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: typed storage not enabled", ErrColumnQueryPlanUnsupported)
	}
	if view.MutationParts != 0 {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: metadata aggregates require insert-only manifest", ErrColumnQueryPlanUnsupported)
	}
	if len(view.AssetRefs) == 0 {
		out := make([]ColumnMetadataAggValue, len(specs))
		for i, sp := range specs {
			if sp.Op == ColumnMetadataAggCountStar || sp.Op == ColumnMetadataAggCount {
				out[i] = ColumnMetadataAggValue{HasValue: true, Int64: 0}
			}
		}
		return ColumnMetadataAggResult{Values: out}, nil
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnQueryPlanUnsupported)
	}

	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	fieldByName := make(map[string]TypedStorageField, len(fields)*2)
	for _, f := range fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	resolvedCols := make([]string, len(specs))
	for i, sp := range specs {
		if sp.Op == ColumnMetadataAggCountStar {
			continue
		}
		f, ok := fieldByName[sp.Column]
		if !ok || f.ValueType != ColumnStoreValueInt64 {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: column %q unsupported for int64 metadata aggregate", ErrColumnQueryPlanUnsupported, sp.Column)
		}
		name := f.Name
		if name == "" {
			name = f.Path
		}
		resolvedCols[i] = name
	}

	refsByGeneration, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}
	if err := validateTypedColumnMultipartAssetPairing(refsByGeneration, view.AssetRefs); err != nil {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}

	rc, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityVerify)
	if err != nil {
		return ColumnMetadataAggResult{}, err
	}
	rc.returnViews = true
	defer func() { _ = rc.close() }()

	type aggAcc struct {
		count  int64
		sumLo  uint64
		sumHi  int64
		hasMin bool
		minVal int64
		hasMax bool
		maxVal int64
	}
	accs := make([]aggAcc, len(specs))

	var totalRows int64
	var partsScanned int64
	var rawScratch []byte
	for _, physical := range view.AssetRefs {
		if physical.Reason == ColumnPublishOperationDelete {
			continue
		}
		if err := ctx.Err(); err != nil {
			return ColumnMetadataAggResult{}, err
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing typed_column_part for generation %d", ErrColumnQueryPlanUnsupported, physical.Ref.Generation)
		}
		raw, err := rc.read(typedRef.Ref, rawScratch)
		if err != nil {
			return ColumnMetadataAggResult{}, err
		}
		rawScratch = raw

		partStats, rowCount, hasStats, err := typedColumnAdapterParseStatsOnly(raw)
		if err != nil {
			return ColumnMetadataAggResult{}, err
		}
		totalRows += int64(rowCount)
		partsScanned++

		for i, sp := range specs {
			if sp.Op == ColumnMetadataAggCountStar {
				accs[i].count += int64(rowCount)
				continue
			}
			if !hasStats {
				return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing column stats section", ErrColumnQueryPlanUnsupported)
			}
			st, ok := partStats.Int64Column(resolvedCols[i])
			if !ok {
				return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing int64 column stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
			}
			switch sp.Op {
			case ColumnMetadataAggCount:
				accs[i].count += int64(st.ValueCount)
			case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
				if !st.SumValid {
					return ColumnMetadataAggResult{}, fmt.Errorf("%w: part int64 sum overflow for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
				}
				if st.ValueCount > 0 && (sp.Op == ColumnMetadataAggSumAddConst || sp.Op == ColumnMetadataAggSumSubConst || sp.Op == ColumnMetadataAggSumMulConst) {
					if !st.HasMinMax {
						return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing min/max stats for affine sum on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					var overflows bool
					switch sp.Op {
					case ColumnMetadataAggSumAddConst:
						overflows = addInt64Overflows(st.Min, sp.Const) || addInt64Overflows(st.Max, sp.Const)
					case ColumnMetadataAggSumSubConst:
						overflows = subInt64Overflows(st.Min, sp.Const) || subInt64Overflows(st.Max, sp.Const)
					case ColumnMetadataAggSumMulConst:
						overflows = mulInt64Overflows(st.Min, sp.Const) || mulInt64Overflows(st.Max, sp.Const)
					}
					if overflows {
						return ColumnMetadataAggResult{}, fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
				}
				accs[i].count += int64(st.ValueCount)
				accs[i].sumLo, accs[i].sumHi = addSignedInt128(accs[i].sumLo, accs[i].sumHi, st.Sum)
			case ColumnMetadataAggMin:
				if st.ValueCount > 0 {
					if !st.HasMinMax {
						return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing min/max stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					if !accs[i].hasMin || st.Min < accs[i].minVal {
						accs[i].minVal = st.Min
						accs[i].hasMin = true
					}
				}
			case ColumnMetadataAggMax:
				if st.ValueCount > 0 {
					if !st.HasMinMax {
						return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing min/max stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					if !accs[i].hasMax || st.Max > accs[i].maxVal {
						accs[i].maxVal = st.Max
						accs[i].hasMax = true
					}
				}
			}
		}
	}

	out := make([]ColumnMetadataAggValue, len(specs))
	for i, sp := range specs {
		a := accs[i]
		switch sp.Op {
		case ColumnMetadataAggCountStar, ColumnMetadataAggCount:
			out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.count}
		case ColumnMetadataAggSum:
			if a.count == 0 {
				continue
			}
			if exact, ok := signedInt128ToInt64Exact(a.sumLo, a.sumHi); ok {
				out[i] = ColumnMetadataAggValue{HasValue: true, Int64: exact}
			} else {
				out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: signedInt128ToFloat64(a.sumLo, a.sumHi)}
			}
		case ColumnMetadataAggSumAddConst:
			if a.count == 0 {
				continue
			}
			// SUM(col + c) = SUM(col) + count*c
			base := signedInt128ToFloat64(a.sumLo, a.sumHi)
			if exact, ok := signedInt128ToInt64Exact(a.sumLo, a.sumHi); ok {
				hi, lo := bits.Mul64(uint64(absInt64(a.count)), uint64(absInt64(sp.Const)))
				if hi == 0 && lo <= math.MaxInt64 {
					delta := int64(lo)
					if (a.count < 0) != (sp.Const < 0) {
						delta = -delta
					}
					if (delta >= 0 && exact <= math.MaxInt64-delta) || (delta < 0 && exact >= math.MinInt64-delta) {
						out[i] = ColumnMetadataAggValue{HasValue: true, Int64: exact + delta}
						continue
					}
				}
			}
			out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: base + float64(a.count)*float64(sp.Const)}
		case ColumnMetadataAggSumSubConst:
			if a.count == 0 {
				continue
			}
			base := signedInt128ToFloat64(a.sumLo, a.sumHi)
			if exact, ok := signedInt128ToInt64Exact(a.sumLo, a.sumHi); ok {
				hi, lo := bits.Mul64(uint64(absInt64(a.count)), uint64(absInt64(sp.Const)))
				if hi == 0 && lo <= math.MaxInt64 {
					delta := int64(lo)
					if (a.count < 0) != (sp.Const < 0) {
						delta = -delta
					}
					if (delta >= 0 && exact >= math.MinInt64+delta) || (delta < 0 && exact <= math.MaxInt64+delta) {
						out[i] = ColumnMetadataAggValue{HasValue: true, Int64: exact - delta}
						continue
					}
				}
			}
			out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: base - float64(a.count)*float64(sp.Const)}
		case ColumnMetadataAggSumMulConst:
			if a.count == 0 {
				continue
			}
			base := signedInt128ToFloat64(a.sumLo, a.sumHi)
			if exact, ok := signedInt128ToInt64Exact(a.sumLo, a.sumHi); ok {
				hi, lo := bits.Mul64(uint64(absInt64(exact)), uint64(absInt64(sp.Const)))
				if hi == 0 && lo <= math.MaxInt64 {
					prod := int64(lo)
					if (exact < 0) != (sp.Const < 0) {
						prod = -prod
					}
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: prod}
					continue
				}
			}
			out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: base * float64(sp.Const)}
		case ColumnMetadataAggAvg:
			if a.count == 0 {
				continue
			}
			out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: signedInt128ToFloat64(a.sumLo, a.sumHi) / float64(a.count)}
		case ColumnMetadataAggMin:
			if a.hasMin {
				out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.minVal}
			}
		case ColumnMetadataAggMax:
			if a.hasMax {
				out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.maxVal}
			}
		}
	}

	return ColumnMetadataAggResult{
		Values:       out,
		RowsExamined: totalRows,
		PartsScanned: partsScanned,
	}, nil
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// matchSimpleLike evaluates SQL LIKE patterns (% and _) for dictionary-level
// zone pruning using UTF-8 rune matching with no backslash escaping, matching
// query.matchSQLLike semantics.
func matchSimpleLike(s, pat string, caseInsensitive bool) bool {
	if caseInsensitive {
		s = strings.ToLower(s)
		pat = strings.ToLower(pat)
	}
	if pat == "%" {
		return true
	}
	if !strings.Contains(pat, "_") {
		if !strings.Contains(pat, "%") {
			return s == pat
		}
		if strings.HasPrefix(pat, "%") && strings.HasSuffix(pat, "%") && len(pat) >= 2 && !strings.Contains(pat[1:len(pat)-1], "%") {
			return strings.Contains(s, pat[1:len(pat)-1])
		}
		if strings.HasSuffix(pat, "%") && !strings.Contains(pat[:len(pat)-1], "%") {
			return strings.HasPrefix(s, pat[:len(pat)-1])
		}
		if strings.HasPrefix(pat, "%") && !strings.Contains(pat[1:], "%") {
			return strings.HasSuffix(s, pat[1:])
		}
	}
	// General UTF-8 rune wildcard match for dictionary entries (no backslash escaping).
	return matchWildcardRunes([]rune(s), []rune(pat))
}

func matchWildcardRunes(s, p []rune) bool {
	si, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(p) && (p[pi] == '_' || p[pi] == s[si]) {
			si++
			pi++
			continue
		}
		if pi < len(p) && p[pi] == '%' {
			starIdx = pi
			matchIdx = si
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
