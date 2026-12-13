package collections

import (
	"bufio"
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/minio/minlz"
	"github.com/pierrec/lz4/v4"
	"github.com/snissn/compress/s2"
	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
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
	specStringIdx := make([]int, len(specs))
	for i := range specStringIdx {
		specStringIdx[i] = -1
	}
	needIntStats := false
	var stringCols []string
	stringColsIdx := make(map[string]int)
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
			idx, seen := stringColsIdx[name]
			if !seen {
				idx = len(stringCols)
				stringColsIdx[name] = idx
				stringCols = append(stringCols, name)
			}
			specStringIdx[i] = idx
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

	type metaPartTask struct {
		typedRef columnManifestAssetRefForScan
	}
	tasks := make([]metaPartTask, 0, len(view.AssetRefs))
	for _, physical := range view.AssetRefs {
		if physical.Reason == ColumnPublishOperationDelete {
			continue
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing typed_column_part for generation %d", ErrColumnQueryPlanUnsupported, physical.Ref.Generation)
		}
		tasks = append(tasks, metaPartTask{typedRef: typedRef})
	}
	if len(tasks) == 0 {
		out := make([]ColumnMetadataAggValue, len(specs))
		for i, sp := range specs {
			if sp.Op == ColumnMetadataAggCountStar || sp.Op == ColumnMetadataAggCount {
				out[i] = ColumnMetadataAggValue{HasValue: true, Int64: 0}
			}
		}
		return ColumnMetadataAggResult{Values: out}, nil
	}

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
	makeAccs := func() []aggAcc {
		a := make([]aggAcc, len(specs))
		for i, sp := range specs {
			switch sp.Op {
			case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
				a[i].sumBig = new(big.Int)
			}
		}
		return a
	}

	workers := 1
	if len(tasks) > 1 && (len(stringCols) > 0 || len(tasks) >= 8) {
		workers = runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
		if workers > len(tasks) {
			workers = len(tasks)
		}
	}

	type workerResult struct {
		accs         []aggAcc
		totalRows    int64
		partsScanned int64
	}
	results := make([]workerResult, workers)
	cacheable := len(stringCols) > 0 && view.ColumnAssetRootDir != ""

	var (
		nextTask   atomic.Int64
		firstErr   error
		errOnce    sync.Once
		cancelFlag atomic.Bool
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}

	runWorker := func(workerID int) {
		rc, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			setErr(err)
			return
		}
		rc.returnViews = true
		defer func() { _ = rc.close() }()

		var ws columnMetaWorkerScratch
		defer ws.close()

		localAccs := makeAccs()
		var localRows int64
		var localParts int64
		var rawScratch []byte
		partStrVals := make([]columnMetaStringMinMax, len(stringCols))
		var missedCols []string
		var missedIdx map[string]int
		var missedVals []columnMetaStringMinMax
		if len(stringCols) > 0 {
			missedCols = make([]string, 0, len(stringCols))
			missedIdx = make(map[string]int, len(stringCols))
			missedVals = make([]columnMetaStringMinMax, len(stringCols))
		}

		for {
			if cancelFlag.Load() || ctx.Err() != nil {
				if ctx.Err() != nil {
					setErr(ctx.Err())
				}
				return
			}
			taskIdx := int(nextTask.Add(1) - 1)
			if taskIdx >= len(tasks) {
				break
			}
			ref := tasks[taskIdx].typedRef.Ref
			partCacheable := cacheable && ref.Checksum != 0 && ref.Length > 0
			headerKey, hasHeaderKey := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref)

			var (
				rowCount      int
				metaSummary   typedColumnAdapterMetadataPartSummary
				haveRowCount  bool
				haveIntMeta   bool
				allStringHits bool
				cachedRows    int
			)
			lookupStringMinMax := func() {
				missedCols = missedCols[:0]
				if partCacheable {
					allStringHits = true
					baseKey := columnMetaStringMinMaxCacheKey{
						rootDir:    view.ColumnAssetRootDir,
						namespace:  ref.Namespace,
						fileID:     ref.FileID,
						offset:     ref.Offset,
						length:     ref.Length,
						checksum:   ref.Checksum,
						partID:     ref.PartID,
						generation: ref.Generation,
					}
					for si, colName := range stringCols {
						baseKey.column = colName
						if cv, ok := globalColumnMetaStringMinMaxCache.get(baseKey); ok {
							partStrVals[si] = columnMetaStringMinMax{
								found:    cv.found,
								hasValue: cv.hasValue,
								minStr:   cv.minStr,
								maxStr:   cv.maxStr,
							}
							cachedRows = cv.rows
						} else {
							allStringHits = false
							missedCols = append(missedCols, colName)
						}
					}
				} else {
					allStringHits = false
					missedCols = append(missedCols, stringCols...)
				}
			}

			// When the segment is already verified in the persistent mmap pool,
			// consult cross-query metadata caches before reading or re-parsing
			// raw part bytes.
			verifiedInPool, verifyErr := rc.isVerifiedInPersistentPool(ref)
			if verifyErr != nil {
				setErr(verifyErr)
				return
			}
			if verifiedInPool {
				if len(stringCols) > 0 {
					lookupStringMinMax()
					if allStringHits {
						rowCount = cachedRows
						haveRowCount = true
					}
				}
				if hasHeaderKey {
					if cached, ok := globalColumnPartHeaderCache.get(headerKey); ok {
						if needIntStats {
							if cached.statsParsed {
								metaSummary = typedColumnAdapterMetadataPartSummary{
									Rows:        cached.imageHeader.Rows,
									HasIntStats: cached.hasIntStats,
									IntStats:    cached.intMeta,
								}
								rowCount = cached.imageHeader.Rows
								haveIntMeta = true
								haveRowCount = true
							}
						} else if !haveRowCount {
							rowCount = cached.imageHeader.Rows
							haveRowCount = true
						}
					}
				}
			}

			needRaw := (needIntStats && !haveIntMeta) ||
				(len(stringCols) > 0 && !allStringHits) ||
				!haveRowCount

			if needRaw {
				raw, err := rc.read(ref, rawScratch)
				if err != nil {
					setErr(err)
					return
				}
				rawScratch = raw

				if len(stringCols) > 0 && !verifiedInPool {
					lookupStringMinMax()
				}

				if needIntStats && !haveIntMeta {
					metaSummary, _, err = lookupOrParseColumnPartMetadataSummaryCached(view.ColumnAssetRootDir, ref, raw, true)
					if err != nil {
						setErr(err)
						return
					}
					rowCount = metaSummary.Rows
					haveIntMeta = true
					haveRowCount = true
				}

				if len(stringCols) > 0 {
					if allStringHits {
						if !haveRowCount {
							rowCount = cachedRows
							haveRowCount = true
						}
					} else {
						image, _, err := lookupOrParseColumnPartImageCached(view.ColumnAssetRootDir, ref, raw)
						if err != nil {
							setErr(err)
							return
						}
						if !haveRowCount {
							rowCount = image.Rows
							haveRowCount = true
						}
						if rowCount > 0 {
							clear(missedIdx)
							for mi, colName := range missedCols {
								missedIdx[colName] = mi
							}
							subOut := missedVals[:len(missedCols)]
							if err := extractColumnPartStringDictMinMax(image, raw, missedIdx, subOut, &ws); err != nil {
								setErr(fmt.Errorf("%w: string dictionary metadata decode: %v", ErrColumnQueryPlanUnsupported, err))
								return
							}
							for mi, colName := range missedCols {
								si := stringColsIdx[colName]
								partStrVals[si] = subOut[mi]
								if partCacheable {
									globalColumnMetaStringMinMaxCache.put(columnMetaStringMinMaxCacheKey{
										rootDir:    view.ColumnAssetRootDir,
										namespace:  ref.Namespace,
										fileID:     ref.FileID,
										offset:     ref.Offset,
										length:     ref.Length,
										checksum:   ref.Checksum,
										partID:     ref.PartID,
										generation: ref.Generation,
										column:     colName,
									}, columnMetaStringMinMaxCacheVal{
										rows:     rowCount,
										found:    subOut[mi].found,
										hasValue: subOut[mi].hasValue,
										minStr:   subOut[mi].minStr,
										maxStr:   subOut[mi].maxStr,
									})
								}
							}
						} else {
							for _, colName := range missedCols {
								si := stringColsIdx[colName]
								partStrVals[si] = columnMetaStringMinMax{}
								if partCacheable {
									globalColumnMetaStringMinMaxCache.put(columnMetaStringMinMaxCacheKey{
										rootDir:    view.ColumnAssetRootDir,
										namespace:  ref.Namespace,
										fileID:     ref.FileID,
										offset:     ref.Offset,
										length:     ref.Length,
										checksum:   ref.Checksum,
										partID:     ref.PartID,
										generation: ref.Generation,
										column:     colName,
									}, columnMetaStringMinMaxCacheVal{rows: 0})
								}
							}
						}
					}
				} else if !haveRowCount {
					image, _, err := lookupOrParseColumnPartImageCached(view.ColumnAssetRootDir, ref, raw)
					if err != nil {
						setErr(err)
						return
					}
					rowCount = image.Rows
					haveRowCount = true
				}
			}

			localRows += int64(rowCount)
			localParts++

			for i, sp := range specs {
				if sp.Op == ColumnMetadataAggCountStar {
					localAccs[i].count += int64(rowCount)
					continue
				}
				if resolvedIsString[i] {
					if rowCount == 0 {
						continue
					}
					sv := partStrVals[specStringIdx[i]]
					if !sv.hasValue {
						if !resolvedNullable[i] {
							setErr(fmt.Errorf("%w: missing string dictionary values for non-null column %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
						continue
					}
					if sp.Op == ColumnMetadataAggMin {
						if !localAccs[i].hasMin || sv.minStr < localAccs[i].minStr {
							localAccs[i].minStr = sv.minStr
							localAccs[i].hasMin = true
						}
					} else {
						if !localAccs[i].hasMax || sv.maxStr > localAccs[i].maxStr {
							localAccs[i].maxStr = sv.maxStr
							localAccs[i].hasMax = true
						}
					}
					continue
				}
				if !metaSummary.HasIntStats {
					setErr(fmt.Errorf("%w: missing column stats section", ErrColumnQueryPlanUnsupported))
					return
				}
				st, ok := metaSummary.IntStats[resolvedCols[i]]
				if !ok {
					setErr(fmt.Errorf("%w: missing int64 column stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
					return
				}
				switch sp.Op {
				case ColumnMetadataAggCount:
					localAccs[i].count += int64(st.ValueCount)
				case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
					if !st.SumValid && !st.HasSum128 {
						setErr(fmt.Errorf("%w: part int64 sum overflow for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
						return
					}
					if st.ValueCount > 0 && (sp.Op == ColumnMetadataAggSumAddConst || sp.Op == ColumnMetadataAggSumSubConst || sp.Op == ColumnMetadataAggSumMulConst) {
						if !st.HasMinMax {
							setErr(fmt.Errorf("%w: missing min/max stats for affine sum on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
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
							setErr(fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
					}
					localAccs[i].count += int64(st.ValueCount)
					if st.SumValid {
						localAccs[i].sumBig.Add(localAccs[i].sumBig, big.NewInt(st.Sum))
					} else {
						bigIntAddSignedInt128(localAccs[i].sumBig, st.Sum128Lo, st.Sum128Hi)
					}
				case ColumnMetadataAggMin:
					if st.ValueCount > 0 {
						if !st.HasMinMax {
							setErr(fmt.Errorf("%w: missing min/max stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
						if !localAccs[i].hasMin || st.Min < localAccs[i].minVal {
							localAccs[i].minVal = st.Min
							localAccs[i].hasMin = true
						}
					}
				case ColumnMetadataAggMax:
					if st.ValueCount > 0 {
						if !st.HasMinMax {
							setErr(fmt.Errorf("%w: missing min/max stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
						if !localAccs[i].hasMax || st.Max > localAccs[i].maxVal {
							localAccs[i].maxVal = st.Max
							localAccs[i].hasMax = true
						}
					}
				}
			}
		}

		results[workerID] = workerResult{
			accs:         localAccs,
			totalRows:    localRows,
			partsScanned: localParts,
		}
	}

	if workers == 1 {
		runWorker(0)
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				runWorker(id)
			}(w)
		}
		wg.Wait()
	}
	if firstErr != nil {
		return ColumnMetadataAggResult{}, firstErr
	}

	accs := makeAccs()
	var totalRows int64
	var partsScanned int64
	for w := 0; w < workers; w++ {
		wr := results[w]
		totalRows += wr.totalRows
		partsScanned += wr.partsScanned
		if len(wr.accs) == 0 {
			continue
		}
		for i, sp := range specs {
			la := wr.accs[i]
			accs[i].count += la.count
			if accs[i].sumBig != nil && la.sumBig != nil {
				accs[i].sumBig.Add(accs[i].sumBig, la.sumBig)
			}
			if sp.Op == ColumnMetadataAggMin && la.hasMin {
				if resolvedIsString[i] {
					if !accs[i].hasMin || la.minStr < accs[i].minStr {
						accs[i].minStr = la.minStr
						accs[i].hasMin = true
					}
				} else {
					if !accs[i].hasMin || la.minVal < accs[i].minVal {
						accs[i].minVal = la.minVal
						accs[i].hasMin = true
					}
				}
			} else if sp.Op == ColumnMetadataAggMax && la.hasMax {
				if resolvedIsString[i] {
					if !accs[i].hasMax || la.maxStr > accs[i].maxStr {
						accs[i].maxStr = la.maxStr
						accs[i].hasMax = true
					}
				} else {
					if !accs[i].hasMax || la.maxVal > accs[i].maxVal {
						accs[i].maxVal = la.maxVal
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

const (
	columnMetaDictDenseMagic           uint32 = 0x54434944 // "DICT", little-endian
	columnMetaDictDenseVersion         uint16 = 1
	columnMetaDictIndexedVersion       uint16 = 2
	columnMetaDictIndexedFlagDense     uint16 = 1 << 0
	columnMetaDictIndexedMinEntryBytes        = 36
	columnMetaMaxDictSectionRawBytes          = 256 << 20
	columnMetaMaxDictStringBytes              = 1 << 20
	columnMetaDictStreamBufBytes              = 64 << 10
	columnMetaDictScratchMaxKeepBytes         = 16 << 20
	columnMetaStringCacheMaxEntries           = 4096
	columnMetaStringCacheMaxValBytes          = 4096
)

type columnMetaStringMinMax struct {
	found    bool
	hasValue bool
	minStr   string
	maxStr   string
}

type columnMetaStringMinMaxCacheKey struct {
	rootDir    string
	namespace  string
	fileID     uint32
	offset     int64
	length     int64
	checksum   uint32
	partID     uint64
	generation uint64
	column     string
}

type columnMetaStringMinMaxCacheVal struct {
	rows     int
	found    bool
	hasValue bool
	minStr   string
	maxStr   string
}

type columnMetaStringMinMaxCache struct {
	mu      sync.RWMutex
	entries map[columnMetaStringMinMaxCacheKey]columnMetaStringMinMaxCacheVal
	ring    []columnMetaStringMinMaxCacheKey
	ringPos int
}

var globalColumnMetaStringMinMaxCache columnMetaStringMinMaxCache

func (c *columnMetaStringMinMaxCache) get(key columnMetaStringMinMaxCacheKey) (columnMetaStringMinMaxCacheVal, bool) {
	c.mu.RLock()
	v, ok := c.entries[key]
	c.mu.RUnlock()
	return v, ok
}

func (c *columnMetaStringMinMaxCache) put(key columnMetaStringMinMaxCacheKey, val columnMetaStringMinMaxCacheVal) {
	if len(val.minStr)+len(val.maxStr) > columnMetaStringCacheMaxValBytes {
		return
	}
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[columnMetaStringMinMaxCacheKey]columnMetaStringMinMaxCacheVal, 256)
	}
	if _, exists := c.entries[key]; exists {
		c.entries[key] = val
		c.mu.Unlock()
		return
	}
	if len(c.ring) < columnMetaStringCacheMaxEntries {
		c.ring = append(c.ring, key)
	} else {
		evict := c.ring[c.ringPos]
		delete(c.entries, evict)
		c.ring[c.ringPos] = key
		c.ringPos++
		if c.ringPos >= len(c.ring) {
			c.ringPos = 0
		}
	}
	c.entries[key] = val
	c.mu.Unlock()
}

func (c *columnMetaStringMinMaxCache) reset() {
	c.mu.Lock()
	c.entries = nil
	c.ring = nil
	c.ringPos = 0
	c.mu.Unlock()
}

type columnMetaZSTDStreamState struct {
	dec *zstd.Decoder
	br  *bufio.Reader
}

var columnMetaZSTDStreamPool = sync.Pool{}

func getColumnMetaZSTDStreamState() (*columnMetaZSTDStreamState, error) {
	if v := columnMetaZSTDStreamPool.Get(); v != nil {
		return v.(*columnMetaZSTDStreamState), nil
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(columnMetaMaxDictSectionRawBytes),
	)
	if err != nil {
		return nil, err
	}
	return &columnMetaZSTDStreamState{
		dec: dec,
		br:  bufio.NewReaderSize(nil, columnMetaDictStreamBufBytes),
	}, nil
}

func putColumnMetaZSTDStreamState(st *columnMetaZSTDStreamState) {
	if st == nil {
		return
	}
	_ = st.dec.Reset(nil)
	st.br.Reset(nil)
	columnMetaZSTDStreamPool.Put(st)
}

type columnMetaWorkerScratch struct {
	zstdState   *columnMetaZSTDStreamState
	bytesR      bytes.Reader
	dictScratch []byte
	nameBuf     []byte
	strBuf      []byte
	minBuf      []byte
	maxBuf      []byte
}

func (ws *columnMetaWorkerScratch) close() {
	if ws == nil {
		return
	}
	if ws.zstdState != nil {
		putColumnMetaZSTDStreamState(ws.zstdState)
		ws.zstdState = nil
	}
	ws.dictScratch = nil
	ws.nameBuf = nil
	ws.strBuf = nil
	ws.minBuf = nil
	ws.maxBuf = nil
}

// extractColumnPartStringDictMinMax reads ONLY the requested columns' dictionary
// vocabularies from a typed_column_part image and computes exact byte-order
// MIN/MAX without decoding column descriptors, full dictionary slices, or
// trailing compressed dictionary columns.
func extractColumnPartStringDictMinMax(
	image typedcolumn.ColumnPartImage,
	raw []byte,
	wantIdx map[string]int,
	out []columnMetaStringMinMax,
	ws *columnMetaWorkerScratch,
) error {
	for i := range out {
		out[i] = columnMetaStringMinMax{}
	}
	if len(wantIdx) == 0 {
		return nil
	}
	if image.Rows < 0 || image.ManifestBytes <= 0 || image.ManifestBytes > len(raw) {
		return fmt.Errorf("invalid column part image header rows=%d manifest_bytes=%d raw_len=%d", image.Rows, image.ManifestBytes, len(raw))
	}
	var sec typedcolumn.ColumnPartImageSection
	dictSecCount := 0
	for _, s := range image.Sections {
		if s.Kind == typedcolumn.ColumnPartImageSectionDictionaries {
			sec = s
			dictSecCount++
		}
	}
	if dictSecCount == 0 {
		return nil
	}
	if dictSecCount != 1 {
		return fmt.Errorf("image has %d dictionary sections, want 1", dictSecCount)
	}
	if sec.Offset < 0 || sec.Length < 0 || sec.Offset > len(raw) || sec.Length > len(raw)-sec.Offset {
		return fmt.Errorf("dictionary section out of bounds offset=%d length=%d raw_len=%d", sec.Offset, sec.Length, len(raw))
	}
	if sec.Encoding != 0 && sec.Encoding != typedcolumn.EncodingDictionaryDense {
		return fmt.Errorf("dictionaries encoding=%s is unsupported", sec.Encoding)
	}
	rawBytes := sec.RawBytes
	if rawBytes == 0 && sec.Compression == typedcolumn.CompressionNone {
		rawBytes = sec.Length
	}
	if rawBytes <= 0 || rawBytes > columnMetaMaxDictSectionRawBytes {
		return fmt.Errorf("dictionaries raw bytes=%d invalid or exceeds max=%d", rawBytes, columnMetaMaxDictSectionRawBytes)
	}
	payload := raw[sec.Offset : sec.Offset+sec.Length]

	switch sec.Compression {
	case typedcolumn.CompressionNone:
		if len(payload) != rawBytes {
			return fmt.Errorf("dictionaries section bytes=%d want raw bytes=%d", len(payload), rawBytes)
		}
		return scanColumnMetaDictBytes(payload, sec.Encoding, wantIdx, out, ws)
	case typedcolumn.CompressionZSTD:
		return scanColumnMetaDictZSTDStream(payload, rawBytes, sec.Encoding, wantIdx, out, ws)
	case typedcolumn.CompressionMinLZ:
		isMLZ, decodedLen, err := minlz.IsMinLZ(payload)
		if err != nil {
			return fmt.Errorf("dictionaries minlz decoded length: %w", err)
		}
		if !isMLZ {
			return fmt.Errorf("dictionaries minlz payload is not valid minlz")
		}
		if decodedLen != rawBytes {
			return fmt.Errorf("dictionaries minlz decoded length=%d want=%d", decodedLen, rawBytes)
		}
		dst := ws.allocDictScratch(rawBytes)
		decoded, err := minlz.Decode(dst, payload)
		if err != nil {
			ws.trimDictScratch()
			return fmt.Errorf("dictionaries minlz decode: %w", err)
		}
		if len(decoded) != rawBytes {
			ws.trimDictScratch()
			return fmt.Errorf("dictionaries minlz decoded length=%d want=%d", len(decoded), rawBytes)
		}
		err = scanColumnMetaDictBytes(decoded, sec.Encoding, wantIdx, out, nil)
		ws.trimDictScratch()
		return err
	case typedcolumn.CompressionSnappy:
		decodedLen, err := s2.DecodedLen(payload)
		if err != nil {
			return fmt.Errorf("dictionaries snappy decoded length: %w", err)
		}
		if decodedLen != rawBytes {
			return fmt.Errorf("dictionaries snappy decoded length=%d want=%d", decodedLen, rawBytes)
		}
		dst := ws.allocDictScratch(rawBytes)
		decoded, err := s2.Decode(dst, payload)
		if err != nil {
			ws.trimDictScratch()
			return fmt.Errorf("dictionaries snappy decode: %w", err)
		}
		if len(decoded) != rawBytes {
			ws.trimDictScratch()
			return fmt.Errorf("dictionaries snappy decoded length=%d want=%d", len(decoded), rawBytes)
		}
		err = scanColumnMetaDictBytes(decoded, sec.Encoding, wantIdx, out, nil)
		ws.trimDictScratch()
		return err
	case typedcolumn.CompressionLZ4:
		dst := ws.allocDictScratch(rawBytes)
		n, err := lz4.UncompressBlock(payload, dst)
		if err != nil {
			ws.trimDictScratch()
			return fmt.Errorf("dictionaries lz4 decode: %w", err)
		}
		if n != rawBytes {
			ws.trimDictScratch()
			return fmt.Errorf("dictionaries lz4 decoded length=%d want=%d", n, rawBytes)
		}
		err = scanColumnMetaDictBytes(dst[:n], sec.Encoding, wantIdx, out, nil)
		ws.trimDictScratch()
		return err
	default:
		return fmt.Errorf("dictionaries compression=%s is unsupported", sec.Compression)
	}
}

func (ws *columnMetaWorkerScratch) allocDictScratch(n int) []byte {
	if cap(ws.dictScratch) < n {
		ws.dictScratch = make([]byte, n)
	} else {
		ws.dictScratch = ws.dictScratch[:n]
	}
	return ws.dictScratch
}

func (ws *columnMetaWorkerScratch) trimDictScratch() {
	if cap(ws.dictScratch) > columnMetaDictScratchMaxKeepBytes {
		ws.dictScratch = nil
	}
}

func scanColumnMetaDictBytes(
	data []byte,
	encoding typedcolumn.Encoding,
	wantIdx map[string]int,
	out []columnMetaStringMinMax,
	ws *columnMetaWorkerScratch,
) error {
	off := 0
	isDense := encoding == typedcolumn.EncodingDictionaryDense
	if isDense {
		if len(data) < 12 {
			return fmt.Errorf("truncated dense dictionary header")
		}
		magic := binary.LittleEndian.Uint32(data[0:4])
		if magic != columnMetaDictDenseMagic {
			return fmt.Errorf("invalid dense dictionary magic 0x%x", magic)
		}
		version := binary.LittleEndian.Uint16(data[4:6])
		reserved := binary.LittleEndian.Uint16(data[6:8])
		if reserved != 0 {
			return fmt.Errorf("dense dictionary reserved=%d want 0", reserved)
		}
		if version == columnMetaDictIndexedVersion {
			return scanColumnMetaDictIndexedV2(data, wantIdx, out, ws)
		}
		if version != columnMetaDictDenseVersion {
			return fmt.Errorf("unsupported dense dictionary version %d", version)
		}
		off = 8
	}
	if len(data)-off < 4 {
		return fmt.Errorf("truncated dictionary count")
	}
	count := binary.LittleEndian.Uint32(data[off : off+4])
	off += 4
	if uint64(count)*8 > uint64(len(data)-off) {
		return fmt.Errorf("dictionary count=%d exceeds remaining bytes=%d", count, len(data)-off)
	}

	remaining := len(wantIdx)
	entryMinBytes := uint64(12)
	if isDense {
		entryMinBytes = 4
	}
	for idx := uint32(0); idx < count && remaining > 0; idx++ {
		if len(data)-off < 4 {
			return fmt.Errorf("truncated dictionary column name length")
		}
		nameLen := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if uint64(nameLen) > columnMetaMaxDictStringBytes || uint64(nameLen) > uint64(len(data)-off) {
			return fmt.Errorf("invalid dictionary column name length=%d", nameLen)
		}
		nameBytes := data[off : off+int(nameLen)]
		off += int(nameLen)

		if len(data)-off < 4 {
			return fmt.Errorf("truncated dictionary entry count")
		}
		entryCount := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if uint64(entryCount)*entryMinBytes > uint64(len(data)-off) {
			return fmt.Errorf("dictionary entry count=%d exceeds remaining bytes=%d", entryCount, len(data)-off)
		}

		colIdx, wanted := wantIdx[string(nameBytes)]
		if !wanted {
			if isDense {
				for j := uint32(0); j < entryCount; j++ {
					if len(data)-off < 4 {
						return fmt.Errorf("truncated dense dictionary string length")
					}
					sLen := binary.LittleEndian.Uint32(data[off : off+4])
					off += 4
					if uint64(sLen) > uint64(len(data)-off) {
						return fmt.Errorf("truncated dense dictionary string payload")
					}
					off += int(sLen)
				}
			} else {
				for j := uint32(0); j < entryCount; j++ {
					if len(data)-off < 12 {
						return fmt.Errorf("truncated raw dictionary entry")
					}
					off += 8 // int64 code
					sLen := binary.LittleEndian.Uint32(data[off : off+4])
					off += 4
					if uint64(sLen) > uint64(len(data)-off) {
						return fmt.Errorf("truncated raw dictionary string payload")
					}
					off += int(sLen)
				}
			}
			continue
		}

		if out[colIdx].found {
			return fmt.Errorf("duplicate dictionary column %q", string(nameBytes))
		}
		out[colIdx].found = true
		remaining--

		var hasVal bool
		var minB, maxB []byte
		if isDense {
			for j := uint32(0); j < entryCount; j++ {
				if len(data)-off < 4 {
					return fmt.Errorf("truncated dense dictionary string length")
				}
				sLen := binary.LittleEndian.Uint32(data[off : off+4])
				off += 4
				if uint64(sLen) > uint64(len(data)-off) {
					return fmt.Errorf("truncated dense dictionary string payload")
				}
				s := data[off : off+int(sLen)]
				off += int(sLen)
				if !hasVal {
					minB, maxB, hasVal = s, s, true
				} else if bytes.Compare(s, minB) < 0 {
					minB = s
				} else if bytes.Compare(s, maxB) > 0 {
					maxB = s
				}
			}
		} else {
			for j := uint32(0); j < entryCount; j++ {
				if len(data)-off < 12 {
					return fmt.Errorf("truncated raw dictionary entry")
				}
				code := int64(binary.LittleEndian.Uint64(data[off : off+8]))
				if code < 0 {
					return fmt.Errorf("negative dictionary code %d", code)
				}
				off += 8
				sLen := binary.LittleEndian.Uint32(data[off : off+4])
				off += 4
				if uint64(sLen) > uint64(len(data)-off) {
					return fmt.Errorf("truncated raw dictionary string payload")
				}
				s := data[off : off+int(sLen)]
				off += int(sLen)
				if !hasVal {
					minB, maxB, hasVal = s, s, true
				} else if bytes.Compare(s, minB) < 0 {
					minB = s
				} else if bytes.Compare(s, maxB) > 0 {
					maxB = s
				}
			}
		}
		if hasVal {
			out[colIdx].hasValue = true
			out[colIdx].minStr = string(minB)
			out[colIdx].maxStr = string(maxB)
		}
	}

	if remaining > 0 && off != len(data) {
		return fmt.Errorf("trailing %d bytes in dictionary section", len(data)-off)
	}
	return nil
}

type columnMetaDictIndexedEntry struct {
	name          string
	entryCount    uint32
	flags         uint16
	codec         typedcolumn.Compression
	offset        int
	compressedLen int
	rawLen        int
}

func scanColumnMetaDictIndexedV2(
	data []byte,
	wantIdx map[string]int,
	out []columnMetaStringMinMax,
	ws *columnMetaWorkerScratch,
) error {
	if len(data) < 12 {
		return fmt.Errorf("truncated indexed dictionary header")
	}
	count := binary.LittleEndian.Uint32(data[8:12])
	off := 12
	if uint64(count)*columnMetaDictIndexedMinEntryBytes > uint64(len(data)-off) {
		return fmt.Errorf("indexed dictionary count=%d exceeds remaining bytes=%d", count, len(data)-off)
	}
	entries := make([]columnMetaDictIndexedEntry, 0, int(count))
	seenNames := make(map[string]struct{}, int(count))
	for idx := uint32(0); idx < count; idx++ {
		if len(data)-off < 4 {
			return fmt.Errorf("truncated indexed dictionary column name length")
		}
		nameLen := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if uint64(nameLen) > columnMetaMaxDictStringBytes || uint64(nameLen) > uint64(len(data)-off) {
			return fmt.Errorf("invalid indexed dictionary column name length=%d", nameLen)
		}
		name := string(data[off : off+int(nameLen)])
		off += int(nameLen)
		if _, exists := seenNames[name]; exists {
			return fmt.Errorf("duplicate indexed dictionary column %q", name)
		}
		seenNames[name] = struct{}{}
		if len(data)-off < 32 {
			return fmt.Errorf("truncated indexed dictionary table entry for %q", name)
		}
		entryCount := binary.LittleEndian.Uint32(data[off : off+4])
		flags := binary.LittleEndian.Uint16(data[off+4 : off+6])
		codecU16 := binary.LittleEndian.Uint16(data[off+6 : off+8])
		blockOffU64 := binary.LittleEndian.Uint64(data[off+8 : off+16])
		compLenU64 := binary.LittleEndian.Uint64(data[off+16 : off+24])
		rawLenU64 := binary.LittleEndian.Uint64(data[off+24 : off+32])
		off += 32

		if flags&^columnMetaDictIndexedFlagDense != 0 {
			return fmt.Errorf("indexed dictionary %q unsupported flags=0x%x", name, flags)
		}
		if codecU16 > math.MaxUint8 {
			return fmt.Errorf("indexed dictionary %q unsupported compression code=%d", name, codecU16)
		}
		codec := typedcolumn.Compression(codecU16)
		switch codec {
		case typedcolumn.CompressionNone,
			typedcolumn.CompressionSnappy,
			typedcolumn.CompressionLZ4,
			typedcolumn.CompressionZSTD,
			typedcolumn.CompressionMinLZ:
		default:
			return fmt.Errorf("indexed dictionary %q unsupported compression=%s", name, codec)
		}
		if blockOffU64 > uint64(math.MaxInt) || compLenU64 > uint64(math.MaxInt) || rawLenU64 > uint64(math.MaxInt) {
			return fmt.Errorf("indexed dictionary %q lengths exceed host int", name)
		}
		blockOff := int(blockOffU64)
		compLen := int(compLenU64)
		rawLen := int(rawLenU64)
		if codec == typedcolumn.CompressionNone {
			if compLen != rawLen {
				return fmt.Errorf("indexed dictionary %q uncompressed len=%d raw=%d mismatch", name, compLen, rawLen)
			}
		} else {
			if compLen == 0 || rawLen == 0 {
				return fmt.Errorf("indexed dictionary %q compressed/raw len=(%d,%d) invalid", name, compLen, rawLen)
			}
			if rawLen > columnMetaMaxDictSectionRawBytes {
				return fmt.Errorf("indexed dictionary %q raw bytes=%d exceeds max=%d", name, rawLen, columnMetaMaxDictSectionRawBytes)
			}
		}
		entryMinBytes := uint64(12)
		if flags&columnMetaDictIndexedFlagDense != 0 {
			entryMinBytes = 4
		}
		if uint64(entryCount)*entryMinBytes > uint64(rawLen) {
			return fmt.Errorf("indexed dictionary %q entry count=%d exceeds raw bytes=%d", name, entryCount, rawLen)
		}
		entries = append(entries, columnMetaDictIndexedEntry{
			name:          name,
			entryCount:    entryCount,
			flags:         flags,
			codec:         codec,
			offset:        blockOff,
			compressedLen: compLen,
			rawLen:        rawLen,
		})
	}
	expectedOff := off
	for _, entry := range entries {
		if entry.offset != expectedOff {
			return fmt.Errorf("indexed dictionary %q offset=%d want %d", entry.name, entry.offset, expectedOff)
		}
		if entry.compressedLen > len(data)-expectedOff {
			return fmt.Errorf("indexed dictionary %q offset=%d len=%d exceeds section bytes=%d", entry.name, entry.offset, entry.compressedLen, len(data))
		}
		expectedOff += entry.compressedLen
	}
	if expectedOff != len(data) {
		return fmt.Errorf("trailing %d bytes in indexed dictionary section", len(data)-expectedOff)
	}

	var localWS columnMetaWorkerScratch
	if ws == nil {
		ws = &localWS
		defer localWS.close()
	}

	for _, entry := range entries {
		colIdx, wanted := wantIdx[entry.name]
		if !wanted {
			continue
		}
		out[colIdx].found = true
		if entry.rawLen == 0 {
			if entry.codec != typedcolumn.CompressionNone || entry.compressedLen != 0 || entry.entryCount != 0 {
				return fmt.Errorf("indexed dictionary %q empty block invalid codec=%s comp=%d entries=%d", entry.name, entry.codec, entry.compressedLen, entry.entryCount)
			}
			continue
		}
		payload := data[entry.offset : entry.offset+entry.compressedLen]
		blockBytes, err := decompressColumnMetaDictV2Block(entry.name, payload, entry.codec, entry.rawLen, ws)
		if err != nil {
			ws.trimDictScratch()
			return err
		}
		isDense := entry.flags&columnMetaDictIndexedFlagDense != 0
		blockOff := 0
		var hasVal bool
		var minB, maxB []byte
		if isDense {
			for j := uint32(0); j < entry.entryCount; j++ {
				if len(blockBytes)-blockOff < 4 {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed dense dictionary %q string length", entry.name)
				}
				sLen := binary.LittleEndian.Uint32(blockBytes[blockOff : blockOff+4])
				blockOff += 4
				if uint64(sLen) > uint64(len(blockBytes)-blockOff) {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed dense dictionary %q string payload", entry.name)
				}
				s := blockBytes[blockOff : blockOff+int(sLen)]
				blockOff += int(sLen)
				if !hasVal {
					minB, maxB, hasVal = s, s, true
				} else if bytes.Compare(s, minB) < 0 {
					minB = s
				} else if bytes.Compare(s, maxB) > 0 {
					maxB = s
				}
			}
		} else {
			for j := uint32(0); j < entry.entryCount; j++ {
				if len(blockBytes)-blockOff < 12 {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed sparse dictionary %q entry", entry.name)
				}
				code := int64(binary.LittleEndian.Uint64(blockBytes[blockOff : blockOff+8]))
				if code < 0 {
					ws.trimDictScratch()
					return fmt.Errorf("negative dictionary code %d in %q", code, entry.name)
				}
				blockOff += 8
				sLen := binary.LittleEndian.Uint32(blockBytes[blockOff : blockOff+4])
				blockOff += 4
				if uint64(sLen) > uint64(len(blockBytes)-blockOff) {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed sparse dictionary %q string payload", entry.name)
				}
				s := blockBytes[blockOff : blockOff+int(sLen)]
				blockOff += int(sLen)
				if !hasVal {
					minB, maxB, hasVal = s, s, true
				} else if bytes.Compare(s, minB) < 0 {
					minB = s
				} else if bytes.Compare(s, maxB) > 0 {
					maxB = s
				}
			}
		}
		if blockOff != len(blockBytes) {
			ws.trimDictScratch()
			return fmt.Errorf("trailing %d bytes in indexed dictionary block %q", len(blockBytes)-blockOff, entry.name)
		}
		if hasVal {
			out[colIdx].hasValue = true
			out[colIdx].minStr = string(minB)
			out[colIdx].maxStr = string(maxB)
		}
		ws.trimDictScratch()
	}
	return nil
}

func decompressColumnMetaDictV2Block(
	name string,
	payload []byte,
	codec typedcolumn.Compression,
	rawLen int,
	ws *columnMetaWorkerScratch,
) ([]byte, error) {
	switch codec {
	case typedcolumn.CompressionNone:
		if len(payload) != rawLen {
			return nil, fmt.Errorf("indexed dictionary %q bytes=%d want raw bytes=%d", name, len(payload), rawLen)
		}
		return payload, nil
	case typedcolumn.CompressionZSTD:
		if ws.zstdState == nil {
			st, err := getColumnMetaZSTDStreamState()
			if err != nil {
				return nil, fmt.Errorf("indexed dictionary %q zstd reader: %w", name, err)
			}
			ws.zstdState = st
		}
		dst := ws.allocDictScratch(rawLen + zstdDecodeFastSlack)
		decoded, err := ws.zstdState.dec.DecodeAll(payload, dst[:0])
		if err != nil {
			return nil, fmt.Errorf("indexed dictionary %q zstd decode: %w", name, err)
		}
		if len(decoded) != rawLen {
			return nil, fmt.Errorf("indexed dictionary %q zstd decoded length=%d want=%d", name, len(decoded), rawLen)
		}
		return decoded, nil
	case typedcolumn.CompressionMinLZ:
		isMLZ, decodedLen, err := minlz.IsMinLZ(payload)
		if err != nil {
			return nil, fmt.Errorf("indexed dictionary %q minlz decoded length: %w", name, err)
		}
		if !isMLZ {
			return nil, fmt.Errorf("indexed dictionary %q minlz payload is not valid minlz", name)
		}
		if decodedLen != rawLen {
			return nil, fmt.Errorf("indexed dictionary %q minlz decoded length=%d want=%d", name, decodedLen, rawLen)
		}
		dst := ws.allocDictScratch(rawLen)
		decoded, err := minlz.Decode(dst, payload)
		if err != nil {
			return nil, fmt.Errorf("indexed dictionary %q minlz decode: %w", name, err)
		}
		if len(decoded) != rawLen {
			return nil, fmt.Errorf("indexed dictionary %q minlz decoded length=%d want=%d", name, len(decoded), rawLen)
		}
		return decoded, nil
	case typedcolumn.CompressionSnappy:
		decodedLen, err := s2.DecodedLen(payload)
		if err != nil {
			return nil, fmt.Errorf("indexed dictionary %q snappy decoded length: %w", name, err)
		}
		if decodedLen != rawLen {
			return nil, fmt.Errorf("indexed dictionary %q snappy decoded length=%d want=%d", name, decodedLen, rawLen)
		}
		dst := ws.allocDictScratch(rawLen)
		decoded, err := s2.Decode(dst, payload)
		if err != nil {
			return nil, fmt.Errorf("indexed dictionary %q snappy decode: %w", name, err)
		}
		if len(decoded) != rawLen {
			return nil, fmt.Errorf("indexed dictionary %q snappy decoded length=%d want=%d", name, len(decoded), rawLen)
		}
		return decoded, nil
	case typedcolumn.CompressionLZ4:
		dst := ws.allocDictScratch(rawLen)
		n, err := lz4.UncompressBlock(payload, dst)
		if err != nil {
			return nil, fmt.Errorf("indexed dictionary %q lz4 decode: %w", name, err)
		}
		if n != rawLen {
			return nil, fmt.Errorf("indexed dictionary %q lz4 decoded length=%d want=%d", name, n, rawLen)
		}
		return dst[:n], nil
	default:
		return nil, fmt.Errorf("indexed dictionary %q compression=%s is unsupported", name, codec)
	}
}

type columnMetaDictStreamCursor struct {
	br  *bufio.Reader
	rem int
	hdr [12]byte
}

func (c *columnMetaDictStreamCursor) readFull(dst []byte) error {
	if len(dst) > c.rem {
		return fmt.Errorf("dictionary stream truncated: need %d bytes, rem %d", len(dst), c.rem)
	}
	if _, err := io.ReadFull(c.br, dst); err != nil {
		return err
	}
	c.rem -= len(dst)
	return nil
}

func (c *columnMetaDictStreamCursor) readU32() (uint32, error) {
	if err := c.readFull(c.hdr[:4]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(c.hdr[:4]), nil
}

func (c *columnMetaDictStreamCursor) readI64U32() (int64, uint32, error) {
	if err := c.readFull(c.hdr[:12]); err != nil {
		return 0, 0, err
	}
	code := int64(binary.LittleEndian.Uint64(c.hdr[:8]))
	sLen := binary.LittleEndian.Uint32(c.hdr[8:12])
	return code, sLen, nil
}

func (c *columnMetaDictStreamCursor) discard(n int) error {
	if n < 0 || n > c.rem {
		return fmt.Errorf("dictionary stream discard %d exceeds rem %d", n, c.rem)
	}
	if n == 0 {
		return nil
	}
	skipped, err := c.br.Discard(n)
	c.rem -= skipped
	if err != nil {
		return err
	}
	if skipped != n {
		return fmt.Errorf("dictionary stream short discard %d want %d", skipped, n)
	}
	return nil
}

func (c *columnMetaDictStreamCursor) readBuf(buf *[]byte, n int) ([]byte, error) {
	if n < 0 || n > c.rem {
		return nil, fmt.Errorf("dictionary stream string length %d exceeds rem %d", n, c.rem)
	}
	if n == 0 {
		return nil, nil
	}
	if cap(*buf) < n {
		*buf = make([]byte, n)
	} else {
		*buf = (*buf)[:n]
	}
	if err := c.readFull(*buf); err != nil {
		return nil, err
	}
	return *buf, nil
}

func scanColumnMetaDictZSTDStream(
	payload []byte,
	rawBytes int,
	encoding typedcolumn.Encoding,
	wantIdx map[string]int,
	out []columnMetaStringMinMax,
	ws *columnMetaWorkerScratch,
) error {
	if ws.zstdState == nil {
		st, err := getColumnMetaZSTDStreamState()
		if err != nil {
			return fmt.Errorf("dictionaries zstd reader: %w", err)
		}
		ws.zstdState = st
	}
	zstdDec := ws.zstdState.dec
	br := ws.zstdState.br
	ws.bytesR.Reset(payload)
	if err := zstdDec.Reset(&ws.bytesR); err != nil {
		return fmt.Errorf("dictionaries zstd reset: %w", err)
	}
	defer func() {
		_ = zstdDec.Reset(nil)
		br.Reset(nil)
	}()

	lr := io.LimitReader(zstdDec, int64(rawBytes))
	br.Reset(lr)

	cur := columnMetaDictStreamCursor{br: br, rem: rawBytes}
	isDense := encoding == typedcolumn.EncodingDictionaryDense
	if isDense {
		if err := cur.readFull(cur.hdr[:8]); err != nil {
			return fmt.Errorf("truncated dense dictionary header: %w", err)
		}
		magic := binary.LittleEndian.Uint32(cur.hdr[0:4])
		if magic != columnMetaDictDenseMagic {
			return fmt.Errorf("invalid dense dictionary magic 0x%x", magic)
		}
		version := binary.LittleEndian.Uint16(cur.hdr[4:6])
		if version != columnMetaDictDenseVersion {
			return fmt.Errorf("unsupported dense dictionary version %d", version)
		}
		reserved := binary.LittleEndian.Uint16(cur.hdr[6:8])
		if reserved != 0 {
			return fmt.Errorf("dense dictionary reserved=%d want 0", reserved)
		}
	}
	count, err := cur.readU32()
	if err != nil {
		return fmt.Errorf("truncated dictionary count: %w", err)
	}
	if uint64(count)*8 > uint64(cur.rem) {
		return fmt.Errorf("dictionary count=%d exceeds remaining bytes=%d", count, cur.rem)
	}

	remaining := len(wantIdx)
	entryMinBytes := uint64(12)
	if isDense {
		entryMinBytes = 4
	}
	peekMax := br.Size() / 2

	for idx := uint32(0); idx < count && remaining > 0; idx++ {
		nameLen, err := cur.readU32()
		if err != nil {
			return fmt.Errorf("truncated dictionary column name length: %w", err)
		}
		if uint64(nameLen) > columnMetaMaxDictStringBytes || uint64(nameLen) > uint64(cur.rem) {
			return fmt.Errorf("invalid dictionary column name length=%d", nameLen)
		}
		nameBytes, err := cur.readBuf(&ws.nameBuf, int(nameLen))
		if err != nil {
			return fmt.Errorf("truncated dictionary column name: %w", err)
		}
		entryCount, err := cur.readU32()
		if err != nil {
			return fmt.Errorf("truncated dictionary entry count: %w", err)
		}
		if uint64(entryCount)*entryMinBytes > uint64(cur.rem) {
			return fmt.Errorf("dictionary entry count=%d exceeds remaining bytes=%d", entryCount, cur.rem)
		}

		colIdx, wanted := wantIdx[string(nameBytes)]
		if !wanted {
			if isDense {
				for j := uint32(0); j < entryCount; j++ {
					sLen, err := cur.readU32()
					if err != nil {
						return fmt.Errorf("truncated dense dictionary string length: %w", err)
					}
					if uint64(sLen) > uint64(cur.rem) {
						return fmt.Errorf("truncated dense dictionary string payload length=%d rem=%d", sLen, cur.rem)
					}
					if err := cur.discard(int(sLen)); err != nil {
						return fmt.Errorf("truncated dense dictionary string payload: %w", err)
					}
				}
			} else {
				for j := uint32(0); j < entryCount; j++ {
					_, sLen, err := cur.readI64U32()
					if err != nil {
						return fmt.Errorf("truncated raw dictionary entry: %w", err)
					}
					if uint64(sLen) > uint64(cur.rem) {
						return fmt.Errorf("truncated raw dictionary string payload length=%d rem=%d", sLen, cur.rem)
					}
					if err := cur.discard(int(sLen)); err != nil {
						return fmt.Errorf("truncated raw dictionary string payload: %w", err)
					}
				}
			}
			continue
		}

		if out[colIdx].found {
			return fmt.Errorf("duplicate dictionary column %q", string(nameBytes))
		}
		out[colIdx].found = true
		remaining--

		var hasVal bool
		ws.minBuf = ws.minBuf[:0]
		ws.maxBuf = ws.maxBuf[:0]

		for j := uint32(0); j < entryCount; j++ {
			var sLen uint32
			if isDense {
				sLen, err = cur.readU32()
				if err != nil {
					return fmt.Errorf("truncated dense dictionary string length: %w", err)
				}
			} else {
				var code int64
				code, sLen, err = cur.readI64U32()
				if err != nil {
					return fmt.Errorf("truncated raw dictionary entry: %w", err)
				}
				if code < 0 {
					return fmt.Errorf("negative dictionary code %d", code)
				}
			}
			n := int(sLen)
			if uint64(sLen) > uint64(cur.rem) {
				return fmt.Errorf("truncated dictionary string payload length=%d rem=%d", sLen, cur.rem)
			}
			if n == 0 {
				if !hasVal {
					ws.minBuf = ws.minBuf[:0]
					ws.maxBuf = ws.maxBuf[:0]
					hasVal = true
				} else if len(ws.minBuf) > 0 {
					ws.minBuf = ws.minBuf[:0]
				}
				continue
			}
			if n <= peekMax {
				s, err := cur.br.Peek(n)
				if err != nil {
					return fmt.Errorf("truncated dictionary string payload: %w", err)
				}
				if !hasVal {
					ws.minBuf = append(ws.minBuf[:0], s...)
					ws.maxBuf = append(ws.maxBuf[:0], s...)
					hasVal = true
				} else if bytes.Compare(s, ws.minBuf) < 0 {
					ws.minBuf = append(ws.minBuf[:0], s...)
				} else if bytes.Compare(s, ws.maxBuf) > 0 {
					ws.maxBuf = append(ws.maxBuf[:0], s...)
				}
				if err := cur.discard(n); err != nil {
					return err
				}
				continue
			}
			s, err := cur.readBuf(&ws.strBuf, n)
			if err != nil {
				return fmt.Errorf("truncated dictionary string payload: %w", err)
			}
			if !hasVal {
				ws.minBuf = append(ws.minBuf[:0], s...)
				ws.maxBuf = append(ws.maxBuf[:0], s...)
				hasVal = true
			} else if bytes.Compare(s, ws.minBuf) < 0 {
				ws.minBuf = append(ws.minBuf[:0], s...)
			} else if bytes.Compare(s, ws.maxBuf) > 0 {
				ws.maxBuf = append(ws.maxBuf[:0], s...)
			}
		}
		if hasVal {
			out[colIdx].hasValue = true
			out[colIdx].minStr = string(ws.minBuf)
			out[colIdx].maxStr = string(ws.maxBuf)
		}
	}

	if remaining > 0 {
		if cur.rem != 0 {
			return fmt.Errorf("trailing %d bytes in zstd dictionary section", cur.rem)
		}
		var extra [1]byte
		n, err := zstdDec.Read(extra[:])
		if n > 0 {
			return fmt.Errorf("zstd dictionary decoded length exceeds raw bytes=%d", rawBytes)
		}
		if err != nil && err != io.EOF {
			return fmt.Errorf("zstd dictionary frame verification: %w", err)
		}
	}
	return nil
}

// =============================================================================
// Bounded cross-query cache of parsed part headers & ColumnPartStats (I2)
// =============================================================================

type columnPartHeaderCacheKey struct {
	rootDir          string
	namespace        string
	fileID           uint32
	offset           int64
	length           int64
	verifiedChecksum uint32
}

type columnPartHeaderCacheSnapshot struct {
	imageHeader typedcolumn.ColumnPartImage
	statsParsed bool
	hasIntStats bool
	partStats   typedcolumn.ColumnPartStats
	intMeta     map[string]typedColumnAdapterInt64MetaStat
}

type columnPartHeaderCacheEntry struct {
	key         columnPartHeaderCacheKey
	hasHeader   bool
	imageHeader typedcolumn.ColumnPartImage
	statsParsed bool
	hasIntStats bool
	partStats   typedcolumn.ColumnPartStats
	intMeta     map[string]typedColumnAdapterInt64MetaStat
	baseZoneMap *typedcolumn.PartZoneMap
	lruElem     *list.Element
}

type columnPartHeaderCacheStats struct {
	Hits          uint64
	Misses        uint64
	Evictions     uint64
	Invalidations uint64
	ActiveEntries int
}

type columnPartHeaderCache struct {
	mu            sync.Mutex
	maxEntries    int
	entries       map[columnPartHeaderCacheKey]*columnPartHeaderCacheEntry
	lru           *list.List
	hits          uint64
	misses        uint64
	evictions     uint64
	invalidations uint64
}

var globalColumnPartHeaderCache = newColumnPartHeaderCache(defaultColumnPartHeaderCacheEntries)

func newColumnPartHeaderCache(maxEntries int) *columnPartHeaderCache {
	if maxEntries <= 0 {
		maxEntries = defaultColumnPartHeaderCacheEntries
	}
	return &columnPartHeaderCache{
		maxEntries: maxEntries,
		entries:    make(map[columnPartHeaderCacheKey]*columnPartHeaderCacheEntry, 128),
		lru:        list.New(),
	}
}

func columnPartHeaderCacheKeyForRef(rootDir string, ref ColumnAssetRef) (columnPartHeaderCacheKey, bool) {
	if rootDir == "" || ref.Namespace == "" || ref.FileID == 0 || ref.Length <= 0 || ref.Offset < 0 || ref.Checksum == 0 {
		return columnPartHeaderCacheKey{}, false
	}
	return columnPartHeaderCacheKey{
		rootDir:          filepath.Clean(rootDir),
		namespace:        ref.Namespace,
		fileID:           ref.FileID,
		offset:           ref.Offset,
		length:           ref.Length,
		verifiedChecksum: ref.Checksum,
	}, true
}

func (c *columnPartHeaderCache) get(key columnPartHeaderCacheKey) (columnPartHeaderCacheSnapshot, bool) {
	if c == nil {
		return columnPartHeaderCacheSnapshot{}, false
	}
	c.mu.Lock()
	entry := c.entries[key]
	if entry == nil || !entry.hasHeader {
		c.misses++
		c.mu.Unlock()
		return columnPartHeaderCacheSnapshot{}, false
	}
	c.hits++
	if entry.lruElem != nil {
		c.lru.MoveToFront(entry.lruElem)
	}
	snap := columnPartHeaderCacheSnapshot{
		imageHeader: entry.imageHeader,
		statsParsed: entry.statsParsed,
		hasIntStats: entry.hasIntStats,
		partStats:   entry.partStats,
		intMeta:     entry.intMeta,
	}
	c.mu.Unlock()
	return snap, true
}

func (c *columnPartHeaderCache) putHeader(key columnPartHeaderCacheKey, imageHeader typedcolumn.ColumnPartImage) {
	if c == nil {
		return
	}
	// Never retain a slice pointing into mmap or scratch buffers.
	imageHeader.Bytes = nil
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.entries[key]; existing != nil {
		existing.hasHeader = true
		existing.imageHeader = imageHeader
		if existing.lruElem != nil {
			c.lru.MoveToFront(existing.lruElem)
		}
		return
	}
	entry := &columnPartHeaderCacheEntry{
		key:         key,
		hasHeader:   true,
		imageHeader: imageHeader,
	}
	entry.lruElem = c.lru.PushFront(entry)
	c.entries[key] = entry
	c.evictLocked()
}

func (c *columnPartHeaderCache) putHeaderAndStats(
	key columnPartHeaderCacheKey,
	imageHeader typedcolumn.ColumnPartImage,
	hasIntStats bool,
	partStats typedcolumn.ColumnPartStats,
	intMeta map[string]typedColumnAdapterInt64MetaStat,
) {
	if c == nil {
		return
	}
	imageHeader.Bytes = nil
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.entries[key]; existing != nil {
		existing.hasHeader = true
		existing.imageHeader = imageHeader
		existing.statsParsed = true
		existing.hasIntStats = hasIntStats
		existing.partStats = partStats
		existing.intMeta = intMeta
		if existing.lruElem != nil {
			c.lru.MoveToFront(existing.lruElem)
		}
		return
	}
	entry := &columnPartHeaderCacheEntry{
		key:         key,
		hasHeader:   true,
		imageHeader: imageHeader,
		statsParsed: true,
		hasIntStats: hasIntStats,
		partStats:   partStats,
		intMeta:     intMeta,
	}
	entry.lruElem = c.lru.PushFront(entry)
	c.entries[key] = entry
	c.evictLocked()
}

func (c *columnPartHeaderCache) getBaseZoneMap(key columnPartHeaderCacheKey) (*typedcolumn.PartZoneMap, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	entry := c.entries[key]
	if entry == nil || entry.baseZoneMap == nil {
		c.misses++
		c.mu.Unlock()
		return nil, false
	}
	c.hits++
	if entry.lruElem != nil {
		c.lru.MoveToFront(entry.lruElem)
	}
	zm := entry.baseZoneMap
	c.mu.Unlock()
	return zm, true
}

func (c *columnPartHeaderCache) putBaseZoneMap(key columnPartHeaderCacheKey, zm *typedcolumn.PartZoneMap) {
	if c == nil || zm == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.entries[key]; existing != nil {
		existing.baseZoneMap = zm
		if existing.lruElem != nil {
			c.lru.MoveToFront(existing.lruElem)
		}
		return
	}
	entry := &columnPartHeaderCacheEntry{
		key:         key,
		baseZoneMap: zm,
	}
	entry.lruElem = c.lru.PushFront(entry)
	c.entries[key] = entry
	c.evictLocked()
}

func (c *columnPartHeaderCache) evictLocked() {
	for c.maxEntries > 0 && len(c.entries) > c.maxEntries {
		back := c.lru.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*columnPartHeaderCacheEntry)
		c.lru.Remove(back)
		victim.lruElem = nil
		delete(c.entries, victim.key)
		c.evictions++
	}
}

func (c *columnPartHeaderCache) invalidateSegment(rootDir, namespace string, fileID uint32) {
	if c == nil {
		return
	}
	cleanRoot := filepath.Clean(rootDir)
	c.mu.Lock()
	for k, entry := range c.entries {
		if k.rootDir == cleanRoot && k.namespace == namespace && k.fileID == fileID {
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, k)
			c.invalidations++
		}
	}
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) invalidateNamespace(rootDir, namespace string) {
	if c == nil {
		return
	}
	cleanRoot := filepath.Clean(rootDir)
	c.mu.Lock()
	for k, entry := range c.entries {
		if k.rootDir == cleanRoot && k.namespace == namespace {
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, k)
			c.invalidations++
		}
	}
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) invalidateRoot(rootDir string) {
	if c == nil {
		return
	}
	cleanRoot := filepath.Clean(rootDir)
	c.mu.Lock()
	for k, entry := range c.entries {
		if k.rootDir == cleanRoot {
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, k)
			c.invalidations++
		}
	}
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries)
	c.lru.Init()
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) stats() columnPartHeaderCacheStats {
	if c == nil {
		return columnPartHeaderCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return columnPartHeaderCacheStats{
		Hits:          c.hits,
		Misses:        c.misses,
		Evictions:     c.evictions,
		Invalidations: c.invalidations,
		ActiveEntries: len(c.entries),
	}
}

func lookupOrParseColumnPartImageCached(rootDir string, ref ColumnAssetRef, raw []byte) (typedcolumn.ColumnPartImage, bool, error) {
	return lookupOrParseColumnPartImageInCache(globalColumnPartHeaderCache, rootDir, ref, raw)
}

func lookupOrParseColumnPartImageInCache(cache *columnPartHeaderCache, rootDir string, ref ColumnAssetRef, raw []byte) (typedcolumn.ColumnPartImage, bool, error) {
	key, cacheable := columnPartHeaderCacheKeyForRef(rootDir, ref)
	if cacheable && cache != nil {
		if snap, ok := cache.get(key); ok {
			img := snap.imageHeader
			img.Bytes = raw
			return img, true, nil
		}
	}
	img, err := typedcolumn.ParseColumnPartImage(raw)
	if err != nil {
		return typedcolumn.ColumnPartImage{}, false, err
	}
	if cacheable && cache != nil {
		cache.putHeader(key, img)
	}
	return img, false, nil
}

func lookupOrParseColumnPartMetadataSummaryCached(rootDir string, ref ColumnAssetRef, raw []byte, needIntStats bool) (typedColumnAdapterMetadataPartSummary, bool, error) {
	return lookupOrParseColumnPartMetadataSummaryInCache(globalColumnPartHeaderCache, rootDir, ref, raw, needIntStats)
}

func lookupOrParseColumnPartMetadataSummaryInCache(cache *columnPartHeaderCache, rootDir string, ref ColumnAssetRef, raw []byte, needIntStats bool) (typedColumnAdapterMetadataPartSummary, bool, error) {
	key, cacheable := columnPartHeaderCacheKeyForRef(rootDir, ref)
	var cachedHeader *typedcolumn.ColumnPartImage
	if cacheable && cache != nil {
		if snap, ok := cache.get(key); ok {
			if !needIntStats || snap.statsParsed {
				return typedColumnAdapterMetadataPartSummary{
					Rows:        snap.imageHeader.Rows,
					HasIntStats: snap.hasIntStats,
					IntStats:    snap.intMeta,
				}, true, nil
			}
			hdr := snap.imageHeader
			hdr.Bytes = raw
			cachedHeader = &hdr
		}
	}
	var image typedcolumn.ColumnPartImage
	if cachedHeader != nil {
		image = *cachedHeader
	} else {
		var err error
		image, err = typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			return typedColumnAdapterMetadataPartSummary{}, false, err
		}
	}
	out := typedColumnAdapterMetadataPartSummary{Rows: image.Rows}
	if !needIntStats {
		if cacheable && cache != nil {
			cache.putHeader(key, image)
		}
		return out, false, nil
	}
	section, ok, err := image.ColumnStatsSection()
	if err != nil {
		return out, false, err
	}
	var partStats typedcolumn.ColumnPartStats
	if ok {
		end := section.Offset + section.Length
		if section.Offset < 0 || section.Length < 0 || end > len(raw) {
			return out, false, fmt.Errorf("collections: column stats section out of bounds")
		}
		partStats, err = typedcolumn.DecodeColumnPartStatsSection(raw[section.Offset:end])
		if err != nil {
			return out, false, err
		}
		out.HasIntStats = true
		if len(partStats.Int64) > 0 {
			out.IntStats = make(map[string]typedColumnAdapterInt64MetaStat, len(partStats.Int64))
			for name, st := range partStats.Int64 {
				if err := typedcolumn.ValidateInt64ColumnStatsBlockTotals(st); err != nil {
					return out, false, err
				}
				out.IntStats[name] = typedColumnAdapterInt64MetaStat{
					ValueCount: st.ValueCount,
					SumValid:   st.SumValid,
					Sum:        st.Sum,
					HasSum128:  st.HasSum128,
					Sum128Lo:   st.Sum128Lo,
					Sum128Hi:   st.Sum128Hi,
					HasMinMax:  st.HasMinMax,
					Min:        st.Min,
					Max:        st.Max,
				}
			}
		}
	}
	if cacheable && cache != nil {
		cache.putHeaderAndStats(key, image, out.HasIntStats, partStats, out.IntStats)
	}
	return out, false, nil
}
