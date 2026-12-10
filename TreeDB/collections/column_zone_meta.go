package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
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
	IsString bool
	Int64    int64
	Float64  float64
	String   string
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

func signedInt128ToBigInt(lo uint64, hi int64) *big.Int {
	b := big.NewInt(hi)
	b.Lsh(b, 64)
	var loBig big.Int
	loBig.SetUint64(lo)
	return b.Add(b, &loBig)
}

func bigIntToMetadataAggValue(total *big.Int) ColumnMetadataAggValue {
	if total.IsInt64() {
		return ColumnMetadataAggValue{HasValue: true, Int64: total.Int64()}
	}
	f, _ := new(big.Float).SetInt(total).Float64()
	return ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: f}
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

func bigIntAddSignedInt128(acc *big.Int, lo uint64, hi int64) {
	if acc == nil {
		return
	}
	acc.Add(acc, signedInt128ToBigInt(lo, hi))
}

func columnMetadataAggSupportsIntStats(vt ColumnStoreValueType) bool {
	switch vt {
	case ColumnStoreValueInt64,
		ColumnStoreValueInt32,
		ColumnStoreValueInt16,
		ColumnStoreValueInt8,
		ColumnStoreValueUint32,
		ColumnStoreValueUint16,
		ColumnStoreValueUint8:
		return true
	default:
		return false
	}
}

// ColumnStoreActivePartCount returns the number of active non-delete physical
// parts in the collection's current column manifest without decoding any .tca
// asset payloads. Returns (0, nil) when column storage is not enabled or empty,
// and propagates snapshot errors fail-closed.
func (c *Collection) ColumnStoreActivePartCount(ctx context.Context) (int, error) {
	if c == nil {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if errors.Is(err, errColumnPhysicalNoActiveManifest) {
			return 0, nil
		}
		return 0, err
	}
	if !view.ColumnStoreEnabled {
		return 0, nil
	}
	count := 0
	for _, ref := range view.AssetRefs {
		if ref.Reason != ColumnPublishOperationDelete {
			count++
		}
	}
	return count, nil
}

// QueryColumnMetadataAggregates answers unfiltered global aggregates directly
// from typedcolumn part ColumnStats and string dictionary metadata with zero
// column payload decoding (GranulesDecoded == 0, PrimaryDocsRead == 0). Returns
// ErrColumnQueryPlanUnsupported fail-closed whenever the collection has
// mutations, lacks typedcolumn parts, or any part lacks valid stats for a
// requested column.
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
	for _, sp := range specs {
		switch sp.Op {
		case ColumnMetadataAggCountStar,
			ColumnMetadataAggCount,
			ColumnMetadataAggSum,
			ColumnMetadataAggSumAddConst,
			ColumnMetadataAggSumSubConst,
			ColumnMetadataAggSumMulConst,
			ColumnMetadataAggAvg,
			ColumnMetadataAggMin,
			ColumnMetadataAggMax:
		default:
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: unsupported metadata aggregate op %d", ErrColumnQueryPlanUnsupported, sp.Op)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnMetadataAggResult{}, err
	}
	if c.RLSEnabled() {
		_, _, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return ColumnMetadataAggResult{}, err
		}
		if !bypass {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: metadata-direct global aggregates are disabled when RLS is enabled", ErrColumnQueryPlanUnsupported)
		}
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
	resolvedIsString := make([]bool, len(specs))
	resolvedNullable := make([]bool, len(specs))
	needIntStats := false
	var stringCols []string
	stringColsSeen := make(map[string]struct{})
	for i, sp := range specs {
		if sp.Op == ColumnMetadataAggCountStar {
			continue
		}
		f, ok := fieldByName[sp.Column]
		if !ok {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, sp.Column)
		}
		name := f.Name
		if name == "" {
			name = f.Path
		}
		resolvedCols[i] = name
		resolvedNullable[i] = f.Nullable
		if columnMetadataAggSupportsIntStats(f.ValueType) {
			needIntStats = true
			continue
		}
		if f.ValueType == ColumnStoreValueString && f.Dictionary &&
			(sp.Op == ColumnMetadataAggMin || sp.Op == ColumnMetadataAggMax) {
			resolvedIsString[i] = true
			if _, seen := stringColsSeen[name]; !seen {
				stringColsSeen[name] = struct{}{}
				stringCols = append(stringCols, name)
			}
			continue
		}
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: column %q (type=%s) unsupported for metadata aggregate op %d", ErrColumnQueryPlanUnsupported, sp.Column, f.ValueType, sp.Op)
	}

	refsByGeneration, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}
	if err := validateTypedColumnMultipartAssetPairing(refsByGeneration, view.AssetRefs); err != nil {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}

	rc, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		return ColumnMetadataAggResult{}, err
	}
	rc.returnViews = true
	defer func() { _ = rc.close() }()

	type aggAcc struct {
		count  int64
		sumBig *big.Int
		hasMin bool
		minVal int64
		minStr string
		hasMax bool
		maxVal int64
		maxStr string
	}
	accs := make([]aggAcc, len(specs))
	for i, sp := range specs {
		switch sp.Op {
		case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
			accs[i].sumBig = new(big.Int)
		}
	}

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

		metaSummary, err := typedColumnAdapterParseMetadataSummary(raw, needIntStats, stringCols)
		if err != nil {
			return ColumnMetadataAggResult{}, err
		}
		rowCount := metaSummary.Rows

		totalRows += int64(rowCount)
		partsScanned++

		for i, sp := range specs {
			if sp.Op == ColumnMetadataAggCountStar {
				accs[i].count += int64(rowCount)
				continue
			}
			if resolvedIsString[i] {
				if rowCount == 0 {
					continue
				}
				vals := metaSummary.StringDicts[resolvedCols[i]]
				if len(vals) == 0 {
					if !resolvedNullable[i] {
						return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing string dictionary values for non-null column %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					continue
				}
				if sp.Op == ColumnMetadataAggMin {
					for _, s := range vals {
						if !accs[i].hasMin || s < accs[i].minStr {
							accs[i].minStr = s
							accs[i].hasMin = true
						}
					}
				} else {
					for _, s := range vals {
						if !accs[i].hasMax || s > accs[i].maxStr {
							accs[i].maxStr = s
							accs[i].hasMax = true
						}
					}
				}
				continue
			}
			if !metaSummary.HasIntStats {
				return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing column stats section", ErrColumnQueryPlanUnsupported)
			}
			st, ok := metaSummary.IntStats[resolvedCols[i]]
			if !ok {
				return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing int64 column stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
			}
			switch sp.Op {
			case ColumnMetadataAggCount:
				accs[i].count += int64(st.ValueCount)
			case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
				if !st.SumValid && !st.HasSum128 {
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
				if st.SumValid {
					accs[i].sumBig.Add(accs[i].sumBig, big.NewInt(st.Sum))
				} else {
					bigIntAddSignedInt128(accs[i].sumBig, st.Sum128Lo, st.Sum128Hi)
				}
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
			out[i] = bigIntToMetadataAggValue(a.sumBig)
		case ColumnMetadataAggSumAddConst:
			if a.count == 0 {
				continue
			}
			// SUM(col + c) = SUM(col) + count*c using exact wide integer arithmetic.
			total := new(big.Int).Set(a.sumBig)
			delta := new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const))
			total.Add(total, delta)
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggSumSubConst:
			if a.count == 0 {
				continue
			}
			total := new(big.Int).Set(a.sumBig)
			delta := new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const))
			total.Sub(total, delta)
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggSumMulConst:
			if a.count == 0 {
				continue
			}
			total := new(big.Int).Set(a.sumBig)
			total.Mul(total, big.NewInt(sp.Const))
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggAvg:
			if a.count == 0 {
				continue
			}
			avg, _ := new(big.Rat).SetFrac(a.sumBig, big.NewInt(a.count)).Float64()
			out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: avg}
		case ColumnMetadataAggMin:
			if a.hasMin {
				if resolvedIsString[i] {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.minStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.minVal}
				}
			}
		case ColumnMetadataAggMax:
			if a.hasMax {
				if resolvedIsString[i] {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.maxStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.maxVal}
				}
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
