package collections

import (
	"bufio"
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/s2"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/storagemaintenance"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

const (
	globalSortMaxSpillBuckets                 = 256
	globalSortMaxSamplesTotal                 = 262144
	globalSortSpillBufBytes                   = 64 << 10
	globalSortMaxWorkers                      = 12
	globalSortMergeMaxBucketWorkers           = 12
	defaultGlobalSortMergeMemoryBudgetBytes   = 512 << 20
	globalSortMergeAutoPerWorkerTargetBytes   = 256 << 20
	globalSortScatterAutoPerWorkerTargetBytes = 256 << 20
	globalSortMergeMinPerWorkerBudgetBytes    = 64 << 20
	globalSortExternalRunChunkRows            = 2048
	globalSortMergeMaxFanIn                   = 64
)

// globalSortMergeMaxFanInOverride allows tests to force multi-pass external
// merge fan-in without creating >64 spill files.
var globalSortMergeMaxFanInOverride int

// globalSortScatterWorkersOverride allows tests to force a specific Phase 1
// scatter worker count (still capped by the source part count).
var globalSortScatterWorkersOverride int

// globalSortMergeBucketWorkersOverride allows tests to force a specific
// Phase 3 bucket worker count (still capped by the non-empty bucket count).
var globalSortMergeBucketWorkersOverride int

var (
	globalSortMergeBucketEmitTestHookMu sync.Mutex
	globalSortMergeBucketEmitTestHook   func(bucketIdx int) error
)

func setGlobalSortMergeBucketEmitTestHook(hook func(bucketIdx int) error) func() {
	globalSortMergeBucketEmitTestHookMu.Lock()
	prev := globalSortMergeBucketEmitTestHook
	globalSortMergeBucketEmitTestHook = hook
	globalSortMergeBucketEmitTestHookMu.Unlock()
	return func() {
		globalSortMergeBucketEmitTestHookMu.Lock()
		globalSortMergeBucketEmitTestHook = prev
		globalSortMergeBucketEmitTestHookMu.Unlock()
	}
}

func runGlobalSortMergeBucketEmitTestHook(bucketIdx int) error {
	globalSortMergeBucketEmitTestHookMu.Lock()
	hook := globalSortMergeBucketEmitTestHook
	globalSortMergeBucketEmitTestHookMu.Unlock()
	if hook == nil {
		return nil
	}
	return hook(bucketIdx)
}

func resolveGlobalSortScatterWorkers(explicitMemBudget int64, numParts int) int {
	var autoTotalBudget int64
	if explicitMemBudget <= 0 {
		autoTotalBudget = resolveInsertOnlyMergeWindowMemoryBudgetBytes(0)
	}
	return resolveGlobalSortScatterWorkersWithInputs(
		explicitMemBudget,
		numParts,
		runtime.GOMAXPROCS(0),
		globalSortScatterWorkersOverride,
		autoTotalBudget,
	)
}

func resolveGlobalSortScatterWorkersWithInputs(
	explicitMemBudget int64,
	numParts int,
	maxProcs int,
	workersOverride int,
	autoTotalBudget int64,
) int {
	if numParts <= 0 {
		return 1
	}
	if maxProcs < 1 {
		maxProcs = 1
	}
	workers := maxProcs
	if workers > globalSortMaxWorkers {
		workers = globalSortMaxWorkers
	}
	if workersOverride > 0 {
		workers = workersOverride
	}
	if workers > numParts {
		workers = numParts
	}
	if workers < 1 {
		workers = 1
	}

	if workersOverride > 0 {
		return workers
	}
	if explicitMemBudget > 0 {
		maxByMem := int(explicitMemBudget / globalSortMergeMinPerWorkerBudgetBytes)
		if maxByMem < 1 {
			maxByMem = 1
		}
		if maxByMem < workers {
			workers = maxByMem
		}
		return workers
	}

	totalBudget := autoTotalBudget
	if totalBudget <= 0 {
		totalBudget = defaultGlobalSortMergeMemoryBudgetBytes
	}
	maxByMem := int(totalBudget / globalSortScatterAutoPerWorkerTargetBytes)
	if maxByMem < 1 {
		maxByMem = 1
	}
	if maxByMem < workers {
		workers = maxByMem
	}
	return workers
}

func resolveGlobalSortMergeBucketWorkersAndBudget(explicitMemBudget int64, nonEmptyBuckets int) (int, int64) {
	var autoTotalBudget int64
	if explicitMemBudget <= 0 {
		autoTotalBudget = resolveInsertOnlyMergeWindowMemoryBudgetBytes(0)
	}
	return resolveGlobalSortMergeBucketWorkersAndBudgetWithInputs(
		explicitMemBudget,
		nonEmptyBuckets,
		runtime.GOMAXPROCS(0),
		globalSortMergeBucketWorkersOverride,
		autoTotalBudget,
	)
}

func resolveGlobalSortMergeBucketWorkersAndBudgetWithInputs(
	explicitMemBudget int64,
	nonEmptyBuckets int,
	maxProcs int,
	workersOverride int,
	autoTotalBudget int64,
) (int, int64) {
	if nonEmptyBuckets <= 0 {
		return 1, defaultGlobalSortMergeMemoryBudgetBytes
	}
	if maxProcs < 1 {
		maxProcs = 1
	}
	workers := maxProcs
	if workers > globalSortMergeMaxBucketWorkers {
		workers = globalSortMergeMaxBucketWorkers
	}
	if workersOverride > 0 {
		workers = workersOverride
	}
	if workers > nonEmptyBuckets {
		workers = nonEmptyBuckets
	}
	if workers < 1 {
		workers = 1
	}

	if explicitMemBudget > 0 {
		if workersOverride <= 0 {
			maxByMem := int(explicitMemBudget / globalSortMergeMinPerWorkerBudgetBytes)
			if maxByMem < 1 {
				maxByMem = 1
			}
			if maxByMem < workers {
				workers = maxByMem
			}
		}
		perWorkerBudget := explicitMemBudget / int64(workers)
		if perWorkerBudget < 1 {
			perWorkerBudget = 1
		}
		return workers, perWorkerBudget
	}

	totalBudget := autoTotalBudget
	if totalBudget <= 0 {
		totalBudget = defaultGlobalSortMergeMemoryBudgetBytes
	}
	if workersOverride <= 0 {
		maxByMem := int(totalBudget / globalSortMergeAutoPerWorkerTargetBytes)
		if maxByMem < 1 {
			maxByMem = 1
		}
		if maxByMem < workers {
			workers = maxByMem
		}
	}
	perWorkerBudget := totalBudget / int64(workers)
	if perWorkerBudget > defaultGlobalSortMergeMemoryBudgetBytes {
		perWorkerBudget = defaultGlobalSortMergeMemoryBudgetBytes
	}
	if perWorkerBudget < 1 {
		perWorkerBudget = 1
	}
	return workers, perWorkerBudget
}

// globalSortMergeIntermediatePasses counts intermediate merge passes executed
// by mergeExternalRunBatchToRunFile (observed in unit tests).
var globalSortMergeIntermediatePasses atomic.Int64

type globalSortKeyAtom struct {
	isString bool
	isUint64 bool
	i64      int64
	u64      uint64
	str      string
}

func compareGlobalSortKey(a, b []globalSortKeyAtom, dirs []ColumnSortDirection) int {
	for i := range dirs {
		var cmp int
		if a[i].isString {
			if a[i].str < b[i].str {
				cmp = -1
			} else if a[i].str > b[i].str {
				cmp = 1
			}
		} else if a[i].isUint64 {
			if a[i].u64 < b[i].u64 {
				cmp = -1
			} else if a[i].u64 > b[i].u64 {
				cmp = 1
			}
		} else {
			if a[i].i64 < b[i].i64 {
				cmp = -1
			} else if a[i].i64 > b[i].i64 {
				cmp = 1
			}
		}
		if cmp != 0 {
			if dirs[i] == ColumnSortDescending {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func findGlobalSortBucket(splitters [][]globalSortKeyAtom, dirs []ColumnSortDirection, key []globalSortKeyAtom) int {
	lo, hi := 0, len(splitters)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareGlobalSortKey(key, splitters[mid], dirs) < 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

func globalSortAtomFromProjectedSlice(col *ProjectedColumnSlice, rowIdx int) (globalSortKeyAtom, error) {
	switch col.Kind {
	case ProjectedColumnInt64:
		return globalSortKeyAtom{i64: col.Int64s[rowIdx]}, nil
	case ProjectedColumnBool:
		var v int64
		if col.Bools[rowIdx] {
			v = 1
		}
		return globalSortKeyAtom{i64: v}, nil
	case ProjectedColumnString:
		if col.DictBytes != nil {
			code := col.DictCodes[rowIdx]
			if code >= 0 && int(code) < len(col.DictBytes) {
				return globalSortKeyAtom{isString: true, str: string(col.DictBytes[code])}, nil
			}
			return globalSortKeyAtom{isString: true}, nil
		}
		if col.Dict != nil {
			code := col.DictCodes[rowIdx]
			if code >= 0 && int(code) < len(col.Dict) {
				return globalSortKeyAtom{isString: true, str: col.Dict[code]}, nil
			}
			return globalSortKeyAtom{isString: true}, nil
		}
		return globalSortKeyAtom{isString: true, str: col.Strings[rowIdx]}, nil
	default:
		return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge unsupported projected sort-key kind %d", col.Kind)
	}
}

func globalSortAtomFromCompactCol(part *typedColumnCompactPart, colIdx, partRow int) (globalSortKeyAtom, error) {
	col := &part.columns[colIdx]
	switch col.kind {
	case typedColumnCompactKindDenseScalar:
		switch col.scalarType {
		case typedColumnCompactScalarInt64, typedColumnCompactScalarBool:
			return globalSortKeyAtom{i64: col.int64Vals[partRow]}, nil
		case typedColumnCompactScalarString:
			code := col.int64Vals[partRow]
			if code >= 0 && int(code) < len(col.dictByCode) {
				return globalSortKeyAtom{isString: true, str: col.dictByCode[code]}, nil
			}
			if s, ok := col.revDict[code]; ok {
				return globalSortKeyAtom{isString: true, str: s}, nil
			}
			return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge missing string dictionary code %d for column %q", code, col.colName)
		}
	case typedColumnCompactKindFallback:
		if partRow >= 0 && partRow < len(col.fallbackVals) {
			return globalSortAtomFromDeclaredValue(col.fallbackVals[partRow])
		}
	}
	var dv columnDeclaredValue
	if err := part.writeValueAt(colIdx, partRow, &dv); err != nil {
		return globalSortKeyAtom{}, err
	}
	return globalSortAtomFromDeclaredValue(dv)
}

func globalSortAtomFromDeclaredValue(v columnDeclaredValue) (globalSortKeyAtom, error) {
	switch v.Type {
	case ColumnStoreValueInt64:
		return globalSortKeyAtom{i64: v.Int64}, nil
	case ColumnStoreValueInt32:
		return globalSortKeyAtom{i64: int64(v.Int32)}, nil
	case ColumnStoreValueInt16:
		return globalSortKeyAtom{i64: int64(v.Int16)}, nil
	case ColumnStoreValueInt8:
		return globalSortKeyAtom{i64: int64(v.Int8)}, nil
	case ColumnStoreValueUint64:
		return globalSortKeyAtom{isUint64: true, u64: v.Uint64}, nil
	case ColumnStoreValueUint32:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint32)}, nil
	case ColumnStoreValueUint16:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint16)}, nil
	case ColumnStoreValueUint8:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint8)}, nil
	case ColumnStoreValueBool:
		var b int64
		if v.Bool {
			b = 1
		}
		return globalSortKeyAtom{i64: b}, nil
	case ColumnStoreValueString:
		return globalSortKeyAtom{isString: true, str: v.String}, nil
	default:
		return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge unsupported sort-key value type %q", v.Type)
	}
}

// compactBucketColumn holds one column of a partitioned bucket in compact
// pointer-free or dictionary-coded typed slices (typically ~10-30x smaller
// than []columnDeclaredValue slabs for wide tables).
type compactBucketColumn struct {
	spec      ColumnStoreColumn
	flags     []uint8 // nil if all rows are present & non-null; else 0=missing, 1=null, 2=present
	i64       []int64
	u64       []uint64
	f64       []float64
	f32       []float32
	bools     []bool
	dict      []string
	dictBytes int64 // cumulative len(s)+16 across dict entries for O(1) size accounting
	dictMap   map[string]uint32
	codes     []uint32
	fallback  []columnDeclaredValue
}

func (col *compactBucketColumn) fixedRowBytes() int64 {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
		ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8,
		ColumnStoreValueDouble:
		return 8
	case ColumnStoreValueFloat32, ColumnStoreValueString:
		return 4
	case ColumnStoreValueBool:
		return 1
	default:
		return 256
	}
}

const (
	compactFlagMissing uint8 = 0
	compactFlagNull    uint8 = 1
	compactFlagPresent uint8 = 2
)

func (col *compactBucketColumn) ensureFlags(n int) {
	if col.flags != nil {
		return
	}
	col.flags = make([]uint8, n)
	for i := range col.flags {
		col.flags[i] = compactFlagPresent
	}
}

func (col *compactBucketColumn) isCompactScalar() bool {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
		ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8,
		ColumnStoreValueDouble, ColumnStoreValueFloat32, ColumnStoreValueBool, ColumnStoreValueString:
		return true
	default:
		return false
	}
}

func (col *compactBucketColumn) valueAt(rowIdx int) columnDeclaredValue {
	if !col.isCompactScalar() {
		return col.fallback[rowIdx]
	}
	if col.flags != nil {
		switch col.flags[rowIdx] {
		case compactFlagMissing:
			return columnDeclaredValue{Type: col.spec.ValueType, Present: false, Null: true}
		case compactFlagNull:
			return columnDeclaredValue{Type: col.spec.ValueType, Present: true, Null: true}
		}
	}
	out := columnDeclaredValue{Type: col.spec.ValueType, Present: true}
	switch col.spec.ValueType {
	case ColumnStoreValueInt64:
		out.Int64 = col.i64[rowIdx]
	case ColumnStoreValueInt32:
		out.Int32 = int32(col.i64[rowIdx])
	case ColumnStoreValueInt16:
		out.Int16 = int16(col.i64[rowIdx])
	case ColumnStoreValueInt8:
		out.Int8 = int8(col.i64[rowIdx])
	case ColumnStoreValueUint64:
		out.Uint64 = col.u64[rowIdx]
	case ColumnStoreValueUint32:
		out.Uint32 = uint32(col.u64[rowIdx])
	case ColumnStoreValueUint16:
		out.Uint16 = uint16(col.u64[rowIdx])
	case ColumnStoreValueUint8:
		out.Uint8 = uint8(col.u64[rowIdx])
	case ColumnStoreValueDouble:
		out.Double = col.f64[rowIdx]
	case ColumnStoreValueFloat32:
		out.Float32 = col.f32[rowIdx]
	case ColumnStoreValueBool:
		out.Bool = col.bools[rowIdx]
	case ColumnStoreValueString:
		out.String = col.dict[col.codes[rowIdx]]
	}
	return out
}

func (col *compactBucketColumn) sortAtomAt(rowIdx int) (globalSortKeyAtom, error) {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8:
		return globalSortKeyAtom{i64: col.i64[rowIdx]}, nil
	case ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
		return globalSortKeyAtom{isUint64: true, u64: col.u64[rowIdx]}, nil
	case ColumnStoreValueBool:
		var b int64
		if col.bools[rowIdx] {
			b = 1
		}
		return globalSortKeyAtom{i64: b}, nil
	case ColumnStoreValueString:
		return globalSortKeyAtom{isString: true, str: col.dict[col.codes[rowIdx]]}, nil
	default:
		return globalSortAtomFromDeclaredValue(col.valueAt(rowIdx))
	}
}

type compactSortBucket struct {
	rows        int
	approxBytes int64
	idArena     []byte
	idOffsets   []int
	cols        []compactBucketColumn
	colByPath   map[string]int
	colByName   map[string]int
}

func newCompactSortBucket(specs []ColumnStoreColumn, rowHint int) *compactSortBucket {
	b := &compactSortBucket{
		idOffsets: make([]int, 1, rowHint+1),
		cols:      make([]compactBucketColumn, len(specs)),
		colByPath: make(map[string]int, len(specs)),
		colByName: make(map[string]int, len(specs)),
	}
	for i, sp := range specs {
		b.cols[i].spec = sp
		if sp.Path != "" {
			b.colByPath[sp.Path] = i
		}
		if sp.Name != "" {
			b.colByName[sp.Name] = i
		}
		if rowHint > 0 {
			switch sp.ValueType {
			case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8:
				b.cols[i].i64 = make([]int64, 0, rowHint)
			case ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
				b.cols[i].u64 = make([]uint64, 0, rowHint)
			case ColumnStoreValueDouble:
				b.cols[i].f64 = make([]float64, 0, rowHint)
			case ColumnStoreValueFloat32:
				b.cols[i].f32 = make([]float32, 0, rowHint)
			case ColumnStoreValueBool:
				b.cols[i].bools = make([]bool, 0, rowHint)
			case ColumnStoreValueString:
				b.cols[i].codes = make([]uint32, 0, rowHint)
				b.cols[i].dictMap = make(map[string]uint32)
			default:
				b.cols[i].fallback = make([]columnDeclaredValue, 0, rowHint)
			}
		} else if sp.ValueType == ColumnStoreValueString {
			b.cols[i].dictMap = make(map[string]uint32)
		}
	}
	return b
}

func (b *compactSortBucket) sealDictionaries() {
	for i := range b.cols {
		b.cols[i].dictMap = nil
	}
	b.recomputeEstimatedBytes()
}

func (b *compactSortBucket) idAt(rowIdx int) []byte {
	start := b.idOffsets[rowIdx]
	end := b.idOffsets[rowIdx+1]
	return b.idArena[start:end:end]
}

// compactBucketRowView projects a compactSortBucket (or a sorted sub-range
// order[start:end]) as both a columnDeclaredRowSource (for row-owned assets)
// and a typedColumnAdapterIndexedRowSource (for typed_column_part building)
// with zero []columnDeclaredRow slab allocations.
type compactBucketRowView struct {
	bucket      *compactSortBucket
	order       []int // nil => identity 0..bucket.rows-1
	rowAssetIdx []int // indices into bucket.cols for TypedStorageOwnerRowAsset columns
	rowValBuf   []columnDeclaredValue
}

func (v *compactBucketRowView) Len() int {
	if v.order != nil {
		return len(v.order)
	}
	return v.bucket.rows
}

func (v *compactBucketRowView) rawRow(i int) int {
	if v.order != nil {
		return v.order[i]
	}
	return i
}

// Row implements columnDeclaredRowSource for row-asset preparation.
func (v *compactBucketRowView) Row(i int) (columnDeclaredRow, error) {
	r := v.rawRow(i)
	id := v.bucket.idAt(r)
	if len(v.rowAssetIdx) == 0 {
		return columnDeclaredRow{ID: id}, nil
	}
	if len(v.rowValBuf) != len(v.rowAssetIdx) {
		v.rowValBuf = make([]columnDeclaredValue, len(v.rowAssetIdx))
	}
	for dstIdx, colIdx := range v.rowAssetIdx {
		v.rowValBuf[dstIdx] = v.bucket.cols[colIdx].valueAt(r)
	}
	return columnDeclaredRow{ID: id, Values: v.rowValBuf}, nil
}

// PrimaryID implements typedColumnAdapterRowSource.
func (v *compactBucketRowView) PrimaryID(i int) int64 {
	return int64(i)
}

// ValueIndex implements typedColumnAdapterIndexedRowSource.
func (v *compactBucketRowView) ValueIndex(column typedColumnAdapterColumn) (int, error) {
	if column.Field.Path != "" {
		if idx, ok := v.bucket.colByPath[column.Field.Path]; ok {
			return idx, nil
		}
	}
	if column.Field.Name != "" {
		if idx, ok := v.bucket.colByName[column.Field.Name]; ok {
			return idx, nil
		}
	}
	return -1, fmt.Errorf("collections: global sort-merge missing bucket column %q (path=%q)", column.Field.Name, column.Field.Path)
}

// ValueAt implements typedColumnAdapterIndexedRowSource (read-only, race-free).
func (v *compactBucketRowView) ValueAt(i, valueIdx int) (columnDeclaredValue, bool, error) {
	if valueIdx < 0 || valueIdx >= len(v.bucket.cols) {
		return columnDeclaredValue{}, false, fmt.Errorf("collections: global sort-merge invalid column index %d", valueIdx)
	}
	return v.bucket.cols[valueIdx].valueAt(v.rawRow(i)), true, nil
}

// Value implements typedColumnAdapterRowSource.
func (v *compactBucketRowView) Value(i int, column typedColumnAdapterColumn) (columnDeclaredValue, bool, error) {
	idx, err := v.ValueIndex(column)
	if err != nil {
		return columnDeclaredValue{}, false, err
	}
	return v.ValueAt(i, idx)
}

func (v *compactBucketRowView) materializeDeclaredRows() ([]columnDeclaredRow, [][]columnDeclaredValue) {
	n := v.Len()
	numCols := len(v.bucket.cols)
	rows := make([]columnDeclaredRow, n)
	if n == 0 {
		return rows, nil
	}
	var slabs [][]columnDeclaredValue
	if numCols > 0 {
		const slabRows = 4096
		for start := 0; start < n; start += slabRows {
			end := start + slabRows
			if end > n {
				end = n
			}
			slab := acquireColumnDeclaredValueSlabLoose((end - start) * numCols)
			slabs = append(slabs, slab)
			for i := start; i < end; i++ {
				r := v.rawRow(i)
				off := (i - start) * numCols
				vals := slab[off : off+numCols : off+numCols]
				for c := 0; c < numCols; c++ {
					vals[c] = v.bucket.cols[c].valueAt(r)
				}
				rows[i] = columnDeclaredRow{
					ID:     bytes.Clone(v.bucket.idAt(r)),
					Values: vals,
				}
			}
		}
	} else {
		for i := 0; i < n; i++ {
			rows[i] = columnDeclaredRow{ID: bytes.Clone(v.bucket.idAt(v.rawRow(i)))}
		}
	}
	return rows, slabs
}

// --- Spill chunk binary codec ---

func appendUvarint(dst []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(dst, tmp[:n]...)
}

func encodeDeclaredValueBinary(dst []byte, v columnDeclaredValue) []byte {
	var flag uint8 = compactFlagPresent
	if !v.Present {
		flag = compactFlagMissing
	} else if v.Null {
		flag = compactFlagNull
	}
	dst = append(dst, flag)
	if flag != compactFlagPresent {
		return dst
	}
	switch v.Type {
	case ColumnStoreValueInt64:
		dst = binary.LittleEndian.AppendUint64(dst, uint64(v.Int64))
	case ColumnStoreValueInt32:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(v.Int32))
	case ColumnStoreValueInt16:
		dst = binary.LittleEndian.AppendUint16(dst, uint16(v.Int16))
	case ColumnStoreValueInt8:
		dst = append(dst, byte(v.Int8))
	case ColumnStoreValueUint64:
		dst = binary.LittleEndian.AppendUint64(dst, v.Uint64)
	case ColumnStoreValueUint32:
		dst = binary.LittleEndian.AppendUint32(dst, v.Uint32)
	case ColumnStoreValueUint16:
		dst = binary.LittleEndian.AppendUint16(dst, v.Uint16)
	case ColumnStoreValueUint8:
		dst = append(dst, v.Uint8)
	case ColumnStoreValueDouble:
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.Double))
	case ColumnStoreValueFloat32:
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(v.Float32))
	case ColumnStoreValueFloat16:
		dst = binary.LittleEndian.AppendUint16(dst, v.Float16)
	case ColumnStoreValueBFloat16:
		dst = binary.LittleEndian.AppendUint16(dst, v.BFloat16)
	case ColumnStoreValueBool:
		if v.Bool {
			dst = append(dst, 1)
		} else {
			dst = append(dst, 0)
		}
	case ColumnStoreValueString:
		dst = appendUvarint(dst, uint64(len(v.String)))
		dst = append(dst, v.String...)
	case ColumnStoreValueBytes:
		dst = appendUvarint(dst, uint64(len(v.Bytes)))
		dst = append(dst, v.Bytes...)
	case ColumnStoreValueFloat32Vector:
		dst = appendUvarint(dst, uint64(len(v.Float32Vector)))
		for _, f := range v.Float32Vector {
			dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(f))
		}
	case ColumnStoreValueUint32List:
		dst = appendUvarint(dst, uint64(len(v.Uint32List)))
		for _, u := range v.Uint32List {
			dst = binary.LittleEndian.AppendUint32(dst, u)
		}
	case ColumnStoreValueAdjacencyList:
		dst = appendUvarint(dst, uint64(len(v.AdjacencyList)))
		for _, u := range v.AdjacencyList {
			dst = binary.LittleEndian.AppendUint32(dst, u)
		}
	default:
		// DenseNumericVector / packed vector types.
		dst = appendUvarint(dst, uint64(len(v.DenseNumericVector)))
		dst = append(dst, v.DenseNumericVector...)
		dst = appendUvarint(dst, uint64(len(v.Bytes)))
		dst = append(dst, v.Bytes...)
		dst = appendUvarint(dst, uint64(v.ElementsPerRow))
		dst = appendUvarint(dst, uint64(v.BitsPerElement))
		dst = appendUvarint(dst, uint64(v.BytesPerRow))
	}
	return dst
}

type spillChunkReader struct {
	data []byte
	pos  int
}

func (r *spillChunkReader) readByte() (byte, error) {
	if r.pos >= len(r.data) {
		return 0, io.ErrUnexpectedEOF
	}
	b := r.data[r.pos]
	r.pos++
	return b, nil
}

func (r *spillChunkReader) readBytes(n int) ([]byte, error) {
	if n < 0 || r.pos+n > len(r.data) {
		return nil, io.ErrUnexpectedEOF
	}
	out := r.data[r.pos : r.pos+n]
	r.pos += n
	return out, nil
}

func (r *spillChunkReader) readUvarint() (uint64, error) {
	v, n := binary.Uvarint(r.data[r.pos:])
	if n <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	r.pos += n
	return v, nil
}

func (r *spillChunkReader) readUint32() (uint32, error) {
	b, err := r.readBytes(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (r *spillChunkReader) readUint64() (uint64, error) {
	b, err := r.readBytes(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

func (r *spillChunkReader) readUint16() (uint16, error) {
	b, err := r.readBytes(2)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(b), nil
}

func decodeDeclaredValueBinary(r *spillChunkReader, vt ColumnStoreValueType) (columnDeclaredValue, error) {
	flag, err := r.readByte()
	if err != nil {
		return columnDeclaredValue{}, err
	}
	switch flag {
	case compactFlagMissing:
		return columnDeclaredValue{Type: vt, Present: false, Null: true}, nil
	case compactFlagNull:
		return columnDeclaredValue{Type: vt, Present: true, Null: true}, nil
	case compactFlagPresent:
	default:
		return columnDeclaredValue{}, fmt.Errorf("collections: corrupt spill value flag %d", flag)
	}
	out := columnDeclaredValue{Type: vt, Present: true}
	switch vt {
	case ColumnStoreValueInt64:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Int64 = int64(u)
	case ColumnStoreValueInt32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Int32 = int32(u)
	case ColumnStoreValueInt16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Int16 = int16(u)
	case ColumnStoreValueInt8:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Int8 = int8(b)
	case ColumnStoreValueUint64:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Uint64 = u
	case ColumnStoreValueUint32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Uint32 = u
	case ColumnStoreValueUint16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Uint16 = u
	case ColumnStoreValueUint8:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Uint8 = b
	case ColumnStoreValueDouble:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Double = math.Float64frombits(u)
	case ColumnStoreValueFloat32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Float32 = math.Float32frombits(u)
	case ColumnStoreValueFloat16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Float16 = u
	case ColumnStoreValueBFloat16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.BFloat16 = u
	case ColumnStoreValueBool:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Bool = b != 0
	case ColumnStoreValueString:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		b, err := r.readBytes(int(n))
		if err != nil {
			return out, err
		}
		out.String = string(b)
	case ColumnStoreValueBytes:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		b, err := r.readBytes(int(n))
		if err != nil {
			return out, err
		}
		out.Bytes = bytes.Clone(b)
	case ColumnStoreValueFloat32Vector:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		vec := make([]float32, int(n))
		for i := range vec {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			vec[i] = math.Float32frombits(u)
		}
		out.Float32Vector = vec
	case ColumnStoreValueUint32List:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		list := make([]uint32, int(n))
		for i := range list {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			list[i] = u
		}
		out.Uint32List = list
	case ColumnStoreValueAdjacencyList:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		list := make([]uint32, int(n))
		for i := range list {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			list[i] = u
		}
		out.AdjacencyList = list
	default:
		dn, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		db, err := r.readBytes(int(dn))
		if err != nil {
			return out, err
		}
		if len(db) > 0 {
			out.DenseNumericVector = bytes.Clone(db)
		}
		bn, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bb, err := r.readBytes(int(bn))
		if err != nil {
			return out, err
		}
		if len(bb) > 0 {
			out.Bytes = bytes.Clone(bb)
		}
		ep, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bp, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bpr, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		out.ElementsPerRow = int(ep)
		out.BitsPerElement = int(bp)
		out.BytesPerRow = int(bpr)
	}
	return out, nil
}

type spillRowRef struct {
	physRow int
	partRow int
}

type globalSortSpillEncodeScratch struct {
	flags        []uint8
	codes        []uint32
	localDict    []string
	localDictMap map[string]uint32
	codeRemap    []uint32
	codeRemapGen []uint32
	remapEpoch   uint32
}

func (s *globalSortSpillEncodeScratch) prepareBuffers(n int) ([]uint8, []uint32) {
	if cap(s.flags) < n {
		s.flags = make([]uint8, n)
	} else {
		s.flags = s.flags[:n]
	}
	if cap(s.codes) < n {
		s.codes = make([]uint32, n)
	} else {
		s.codes = s.codes[:n]
	}
	return s.flags, s.codes
}

func (s *globalSortSpillEncodeScratch) nextRemapEpoch(dictLen int) uint32 {
	if cap(s.codeRemap) < dictLen {
		s.codeRemap = make([]uint32, dictLen)
		s.codeRemapGen = make([]uint32, dictLen)
		s.remapEpoch = 1
		return 1
	}
	s.codeRemap = s.codeRemap[:dictLen]
	s.codeRemapGen = s.codeRemapGen[:dictLen]
	s.remapEpoch++
	if s.remapEpoch == 0 {
		clear(s.codeRemapGen)
		s.remapEpoch = 1
	}
	return s.remapEpoch
}

func (s *globalSortSpillEncodeScratch) resetLocalDictMap() {
	s.localDict = s.localDict[:0]
	if s.localDictMap == nil {
		s.localDictMap = make(map[string]uint32)
	} else {
		clear(s.localDictMap)
	}
}

type globalSortSpillDecodeScratch struct {
	remap []uint32
}

func (s *globalSortSpillDecodeScratch) ensureRemap(n int) []uint32 {
	if cap(s.remap) < n {
		s.remap = make([]uint32, n)
	} else {
		s.remap = s.remap[:n]
	}
	return s.remap
}

// encodeGlobalSortSpillChunk encodes a subset of rows from one L0 part in a
// compact columnar format (with local dictionary deduplication for strings)
// ready for s2 compression.
func encodeGlobalSortSpillChunk(
	dst []byte,
	cols []ColumnStoreColumn,
	colRoutes []insertOnlyColumnRoute,
	rowIDs [][]byte,
	rowAssetVals [][]columnDeclaredValue,
	compactPart *typedColumnCompactPart,
	refs []spillRowRef,
	scratch *globalSortSpillEncodeScratch,
) ([]byte, error) {
	if scratch == nil {
		scratch = &globalSortSpillEncodeScratch{}
	}
	dst = dst[:0]
	n := len(refs)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(n))
	for _, ref := range refs {
		id := rowIDs[ref.physRow]
		dst = appendUvarint(dst, uint64(len(id)))
		dst = append(dst, id...)
	}

	var dv columnDeclaredValue

	for colIdx, colSpec := range cols {
		route := colRoutes[colIdx]
		if colSpec.ValueType == ColumnStoreValueString {
			flags, codes := scratch.prepareBuffers(n)
			allPresent := true
			fastMapped := false

			if route.isTyped {
				tc := &compactPart.columns[route.srcIdx]
				if tc.scalarType == typedColumnCompactScalarString && len(tc.dictByCode) > 0 {
					switch tc.kind {
					case typedColumnCompactKindDenseScalar:
						fastMapped = true
						dictLen := len(tc.dictByCode)
						epoch := scratch.nextRemapEpoch(dictLen)
						localDict := scratch.localDict[:0]
						codeRemap := scratch.codeRemap
						codeRemapGen := scratch.codeRemapGen
						srcVals := tc.int64Vals
						srcDict := tc.dictByCode
						for i, ref := range refs {
							srcCode := srcVals[ref.partRow]
							if uint64(srcCode) >= uint64(dictLen) {
								return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", ref.partRow, tc.colName, srcCode)
							}
							if codeRemapGen[srcCode] != epoch {
								codeRemapGen[srcCode] = epoch
								localCode := uint32(len(localDict))
								codeRemap[srcCode] = localCode
								localDict = append(localDict, srcDict[srcCode])
								codes[i] = localCode
							} else {
								codes[i] = codeRemap[srcCode]
							}
						}
						scratch.localDict = localDict
					case typedColumnCompactKindNullableScalar:
						fastMapped = true
						dictLen := len(tc.dictByCode)
						epoch := scratch.nextRemapEpoch(dictLen)
						localDict := scratch.localDict[:0]
						codeRemap := scratch.codeRemap
						codeRemapGen := scratch.codeRemapGen
						srcVals := tc.int64Vals
						srcNulls := tc.nulls
						srcDefaults := tc.defaults
						srcDict := tc.dictByCode
						for i, ref := range refs {
							pr := ref.partRow
							if srcNulls[pr] {
								flags[i] = compactFlagNull
								allPresent = false
								continue
							}
							if srcDefaults[pr] {
								flags[i] = compactFlagMissing
								allPresent = false
								continue
							}
							flags[i] = compactFlagPresent
							srcCode := srcVals[pr]
							if uint64(srcCode) >= uint64(dictLen) {
								return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", pr, tc.colName, srcCode)
							}
							if codeRemapGen[srcCode] != epoch {
								codeRemapGen[srcCode] = epoch
								localCode := uint32(len(localDict))
								codeRemap[srcCode] = localCode
								localDict = append(localDict, srcDict[srcCode])
								codes[i] = localCode
							} else {
								codes[i] = codeRemap[srcCode]
							}
						}
						scratch.localDict = localDict
					}
				}
			}

			if !fastMapped {
				scratch.resetLocalDictMap()
				localDict := scratch.localDict
				localDictMap := scratch.localDictMap
				for i, ref := range refs {
					if route.isTyped {
						if err := compactPart.writeValueAt(route.srcIdx, ref.partRow, &dv); err != nil {
							return nil, err
						}
					} else {
						dv = rowAssetVals[ref.physRow][route.srcIdx]
					}
					if !dv.Present {
						flags[i] = compactFlagMissing
						allPresent = false
						continue
					}
					if dv.Null {
						flags[i] = compactFlagNull
						allPresent = false
						continue
					}
					flags[i] = compactFlagPresent
					code, ok := localDictMap[dv.String]
					if !ok {
						code = uint32(len(localDict))
						localDict = append(localDict, dv.String)
						localDictMap[dv.String] = code
					}
					codes[i] = code
				}
				scratch.localDict = localDict
			}

			if allPresent {
				dst = append(dst, 0) // no flags array
			} else {
				dst = append(dst, 1)
				dst = append(dst, flags...)
			}
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(scratch.localDict)))
			for _, s := range scratch.localDict {
				dst = appendUvarint(dst, uint64(len(s)))
				dst = append(dst, s...)
			}
			for i := 0; i < n; i++ {
				if allPresent || flags[i] == compactFlagPresent {
					dst = appendUvarint(dst, uint64(codes[i]))
				}
			}
			continue
		}

		// Fast paths for dense & nullable typed scalar columns (zero writeValueAt boxing).
		if route.isTyped {
			tc := &compactPart.columns[route.srcIdx]
			if tc.kind == typedColumnCompactKindDenseScalar {
				switch colSpec.ValueType {
				case ColumnStoreValueInt64, ColumnStoreValueDouble:
					dst = append(dst, 0) // all present
					srcVals := tc.int64Vals
					for _, ref := range refs {
						dst = binary.LittleEndian.AppendUint64(dst, uint64(srcVals[ref.partRow]))
					}
					continue
				case ColumnStoreValueFloat32:
					dst = append(dst, 0) // all present
					srcVals := tc.int64Vals
					for _, ref := range refs {
						raw := srcVals[ref.partRow]
						if uint64(raw) > uint64(^uint32(0)) {
							return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", ref.partRow, tc.colName, raw)
						}
						dst = binary.LittleEndian.AppendUint32(dst, uint32(raw))
					}
					continue
				case ColumnStoreValueBool:
					dst = append(dst, 0) // all present
					srcVals := tc.int64Vals
					for _, ref := range refs {
						raw := srcVals[ref.partRow]
						if uint64(raw) > 1 {
							return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", ref.partRow, tc.colName, raw)
						}
						dst = append(dst, byte(raw))
					}
					continue
				}
			} else if tc.kind == typedColumnCompactKindNullableScalar {
				switch colSpec.ValueType {
				case ColumnStoreValueInt64, ColumnStoreValueDouble, ColumnStoreValueFloat32, ColumnStoreValueBool:
					flags, _ := scratch.prepareBuffers(n)
					allPresent := true
					srcNulls := tc.nulls
					srcDefaults := tc.defaults
					for i, ref := range refs {
						pr := ref.partRow
						if srcNulls[pr] {
							flags[i] = compactFlagNull
							allPresent = false
						} else if srcDefaults[pr] {
							flags[i] = compactFlagMissing
							allPresent = false
						} else {
							flags[i] = compactFlagPresent
						}
					}
					if allPresent {
						dst = append(dst, 0)
					} else {
						dst = append(dst, 1)
						dst = append(dst, flags...)
					}
					srcVals := tc.int64Vals
					switch colSpec.ValueType {
					case ColumnStoreValueInt64, ColumnStoreValueDouble:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint64(dst, uint64(srcVals[ref.partRow]))
							}
						}
					case ColumnStoreValueFloat32:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								raw := srcVals[ref.partRow]
								if uint64(raw) > uint64(^uint32(0)) {
									return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", ref.partRow, tc.colName, raw)
								}
								dst = binary.LittleEndian.AppendUint32(dst, uint32(raw))
							}
						}
					case ColumnStoreValueBool:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								raw := srcVals[ref.partRow]
								if uint64(raw) > 1 {
									return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", ref.partRow, tc.colName, raw)
								}
								dst = append(dst, byte(raw))
							}
						}
					}
					continue
				}
			} else if tc.kind == typedColumnCompactKindFallback && len(tc.fallbackVals) > 0 {
				// Fast path for non-nullable primitive scalar fallback columns (int32/16/8, uint64/32/16/8, native float64/32).
				switch colSpec.ValueType {
				case ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
					ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8,
					ColumnStoreValueDouble, ColumnStoreValueFloat32:
					flags, _ := scratch.prepareBuffers(n)
					allPresent := true
					fb := tc.fallbackVals
					for i, ref := range refs {
						v := &fb[ref.partRow]
						if !v.Present {
							flags[i] = compactFlagMissing
							allPresent = false
						} else if v.Null {
							flags[i] = compactFlagNull
							allPresent = false
						} else {
							flags[i] = compactFlagPresent
						}
					}
					if allPresent {
						dst = append(dst, 0)
					} else {
						dst = append(dst, 1)
						dst = append(dst, flags...)
					}
					switch colSpec.ValueType {
					case ColumnStoreValueInt32:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint32(dst, uint32(fb[ref.partRow].Int32))
							}
						}
					case ColumnStoreValueInt16:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint16(dst, uint16(fb[ref.partRow].Int16))
							}
						}
					case ColumnStoreValueInt8:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = append(dst, byte(fb[ref.partRow].Int8))
							}
						}
					case ColumnStoreValueUint64:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint64(dst, fb[ref.partRow].Uint64)
							}
						}
					case ColumnStoreValueUint32:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint32(dst, fb[ref.partRow].Uint32)
							}
						}
					case ColumnStoreValueUint16:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint16(dst, fb[ref.partRow].Uint16)
							}
						}
					case ColumnStoreValueUint8:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = append(dst, fb[ref.partRow].Uint8)
							}
						}
					case ColumnStoreValueDouble:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(fb[ref.partRow].Double))
							}
						}
					case ColumnStoreValueFloat32:
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(fb[ref.partRow].Float32))
							}
						}
					}
					continue
				}
			}
		}

		// General columnar path for remaining scalar & fallback types.
		dst = append(dst, 2) // per-row tagged value encoding
		for _, ref := range refs {
			if route.isTyped {
				if err := compactPart.writeValueAt(route.srcIdx, ref.partRow, &dv); err != nil {
					return nil, err
				}
			} else {
				dv = rowAssetVals[ref.physRow][route.srcIdx]
			}
			dst = encodeDeclaredValueBinary(dst, dv)
		}
	}
	return dst, nil
}

func decodeGlobalSortSpillChunkIntoBucket(chunk []byte, bucket *compactSortBucket, scratch *globalSortSpillDecodeScratch) error {
	if scratch == nil {
		scratch = &globalSortSpillDecodeScratch{}
	}
	r := spillChunkReader{data: chunk}
	n32, err := r.readUint32()
	if err != nil {
		return err
	}
	n := int(n32)
	if n == 0 {
		return nil
	}
	baseRows := bucket.rows
	bucket.idOffsets = slices.Grow(bucket.idOffsets, n)
	for i := 0; i < n; i++ {
		idLen, err := r.readUvarint()
		if err != nil {
			return err
		}
		idBytes, err := r.readBytes(int(idLen))
		if err != nil {
			return err
		}
		bucket.idArena = append(bucket.idArena, idBytes...)
		bucket.idOffsets = append(bucket.idOffsets, len(bucket.idArena))
	}

	for colIdx := range bucket.cols {
		col := &bucket.cols[colIdx]
		vt := col.spec.ValueType
		mode, err := r.readByte()
		if err != nil {
			return err
		}
		if vt == ColumnStoreValueString {
			var flags []byte
			if mode == 1 {
				flags, err = r.readBytes(n)
				if err != nil {
					return err
				}
				col.ensureFlags(baseRows)
				col.flags = append(col.flags, flags...)
			} else if mode != 0 {
				return fmt.Errorf("collections: corrupt string spill mode %d", mode)
			} else if col.flags != nil {
				col.flags = slices.Grow(col.flags, n)
				for i := 0; i < n; i++ {
					col.flags = append(col.flags, compactFlagPresent)
				}
			}
			dictLen32, err := r.readUint32()
			if err != nil {
				return err
			}
			dictLen := int(dictLen32)
			remap := scratch.ensureRemap(dictLen)
			for j := 0; j < dictLen; j++ {
				sLen, err := r.readUvarint()
				if err != nil {
					return err
				}
				sBytes, err := r.readBytes(int(sLen))
				if err != nil {
					return err
				}
				if code, ok := col.dictMap[string(sBytes)]; ok {
					remap[j] = code
				} else {
					owned := string(sBytes)
					code = uint32(len(col.dict))
					col.dict = append(col.dict, owned)
					col.dictBytes += int64(len(owned)) + 16
					col.dictMap[owned] = code
					remap[j] = code
				}
			}
			col.codes = slices.Grow(col.codes, n)
			for i := 0; i < n; i++ {
				if mode == 1 && flags[i] != compactFlagPresent {
					col.codes = append(col.codes, 0)
					continue
				}
				localCode, err := r.readUvarint()
				if err != nil {
					return err
				}
				if int(localCode) >= len(remap) {
					return fmt.Errorf("collections: corrupt spill string code %d >= %d", localCode, len(remap))
				}
				col.codes = append(col.codes, remap[localCode])
			}
			continue
		}

		if mode == 0 || mode == 1 {
			var flags []byte
			if mode == 1 {
				flags, err = r.readBytes(n)
				if err != nil {
					return err
				}
				col.ensureFlags(baseRows)
				col.flags = append(col.flags, flags...)
			} else if col.flags != nil {
				col.flags = slices.Grow(col.flags, n)
				for i := 0; i < n; i++ {
					col.flags = append(col.flags, compactFlagPresent)
				}
			}
			switch vt {
			case ColumnStoreValueInt64:
				col.i64 = slices.Grow(col.i64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.i64 = append(col.i64, 0)
						continue
					}
					u, err := r.readUint64()
					if err != nil {
						return err
					}
					col.i64 = append(col.i64, int64(u))
				}
			case ColumnStoreValueInt32:
				col.i64 = slices.Grow(col.i64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.i64 = append(col.i64, 0)
						continue
					}
					u, err := r.readUint32()
					if err != nil {
						return err
					}
					col.i64 = append(col.i64, int64(int32(u)))
				}
			case ColumnStoreValueInt16:
				col.i64 = slices.Grow(col.i64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.i64 = append(col.i64, 0)
						continue
					}
					u, err := r.readUint16()
					if err != nil {
						return err
					}
					col.i64 = append(col.i64, int64(int16(u)))
				}
			case ColumnStoreValueInt8:
				col.i64 = slices.Grow(col.i64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.i64 = append(col.i64, 0)
						continue
					}
					b, err := r.readByte()
					if err != nil {
						return err
					}
					col.i64 = append(col.i64, int64(int8(b)))
				}
			case ColumnStoreValueUint64:
				col.u64 = slices.Grow(col.u64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.u64 = append(col.u64, 0)
						continue
					}
					u, err := r.readUint64()
					if err != nil {
						return err
					}
					col.u64 = append(col.u64, u)
				}
			case ColumnStoreValueUint32:
				col.u64 = slices.Grow(col.u64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.u64 = append(col.u64, 0)
						continue
					}
					u, err := r.readUint32()
					if err != nil {
						return err
					}
					col.u64 = append(col.u64, uint64(u))
				}
			case ColumnStoreValueUint16:
				col.u64 = slices.Grow(col.u64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.u64 = append(col.u64, 0)
						continue
					}
					u, err := r.readUint16()
					if err != nil {
						return err
					}
					col.u64 = append(col.u64, uint64(u))
				}
			case ColumnStoreValueUint8:
				col.u64 = slices.Grow(col.u64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.u64 = append(col.u64, 0)
						continue
					}
					b, err := r.readByte()
					if err != nil {
						return err
					}
					col.u64 = append(col.u64, uint64(b))
				}
			case ColumnStoreValueDouble:
				col.f64 = slices.Grow(col.f64, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.f64 = append(col.f64, 0)
						continue
					}
					u, err := r.readUint64()
					if err != nil {
						return err
					}
					col.f64 = append(col.f64, math.Float64frombits(u))
				}
			case ColumnStoreValueFloat32:
				col.f32 = slices.Grow(col.f32, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.f32 = append(col.f32, 0)
						continue
					}
					u, err := r.readUint32()
					if err != nil {
						return err
					}
					col.f32 = append(col.f32, math.Float32frombits(u))
				}
			case ColumnStoreValueBool:
				col.bools = slices.Grow(col.bools, n)
				for i := 0; i < n; i++ {
					if mode == 1 && flags[i] != compactFlagPresent {
						col.bools = append(col.bools, false)
						continue
					}
					b, err := r.readByte()
					if err != nil {
						return err
					}
					col.bools = append(col.bools, b != 0)
				}
			default:
				return fmt.Errorf("collections: unsupported dense spill mode %d for type %q", mode, vt)
			}
			continue
		}
		if mode != 2 {
			return fmt.Errorf("collections: corrupt spill column mode %d", mode)
		}
		for i := 0; i < n; i++ {
			dv, err := decodeDeclaredValueBinary(&r, vt)
			if err != nil {
				return err
			}
			if !col.isCompactScalar() {
				col.fallback = append(col.fallback, dv)
				continue
			}
			if !dv.Present || dv.Null {
				col.ensureFlags(baseRows + i)
				if !dv.Present {
					col.flags = append(col.flags, compactFlagMissing)
				} else {
					col.flags = append(col.flags, compactFlagNull)
				}
				switch vt {
				case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8:
					col.i64 = append(col.i64, 0)
				case ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
					col.u64 = append(col.u64, 0)
				case ColumnStoreValueDouble:
					col.f64 = append(col.f64, 0)
				case ColumnStoreValueFloat32:
					col.f32 = append(col.f32, 0)
				case ColumnStoreValueBool:
					col.bools = append(col.bools, false)
				}
				continue
			}
			if col.flags != nil {
				col.flags = append(col.flags, compactFlagPresent)
			}
			switch vt {
			case ColumnStoreValueInt64:
				col.i64 = append(col.i64, dv.Int64)
			case ColumnStoreValueInt32:
				col.i64 = append(col.i64, int64(dv.Int32))
			case ColumnStoreValueInt16:
				col.i64 = append(col.i64, int64(dv.Int16))
			case ColumnStoreValueInt8:
				col.i64 = append(col.i64, int64(dv.Int8))
			case ColumnStoreValueUint64:
				col.u64 = append(col.u64, dv.Uint64)
			case ColumnStoreValueUint32:
				col.u64 = append(col.u64, uint64(dv.Uint32))
			case ColumnStoreValueUint16:
				col.u64 = append(col.u64, uint64(dv.Uint16))
			case ColumnStoreValueUint8:
				col.u64 = append(col.u64, uint64(dv.Uint8))
			case ColumnStoreValueDouble:
				col.f64 = append(col.f64, dv.Double)
			case ColumnStoreValueFloat32:
				col.f32 = append(col.f32, dv.Float32)
			case ColumnStoreValueBool:
				col.bools = append(col.bools, dv.Bool)
			}
		}
	}
	bucket.rows += n
	bucket.recomputeEstimatedBytes()
	return nil
}

type globalSortSpillBucketWriter struct {
	mu   sync.Mutex
	path string
	file *os.File
	bw   *bufio.Writer
	rows int
}

func (w *globalSortSpillBucketWriter) appendCompressed(comp []byte, rowCount int) error {
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(comp)))
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.bw.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.bw.Write(comp); err != nil {
		return err
	}
	w.rows += rowCount
	return nil
}

func (w *globalSortSpillBucketWriter) close() error {
	if w.file == nil {
		return nil
	}
	var err error
	if w.bw != nil {
		err = w.bw.Flush()
	}
	if cerr := w.file.Close(); cerr != nil && err == nil {
		err = cerr
	}
	w.file = nil
	w.bw = nil
	return err
}

func (b *compactSortBucket) recomputeEstimatedBytes() int64 {
	if b == nil {
		return 0
	}
	total := int64(len(b.idArena)) + int64(len(b.idOffsets))*8
	for i := range b.cols {
		c := &b.cols[i]
		total += int64(len(c.flags))
		total += int64(len(c.i64)) * 8
		total += int64(len(c.u64)) * 8
		total += int64(len(c.f64)) * 8
		total += int64(len(c.f32)) * 4
		total += int64(len(c.bools))
		total += int64(len(c.codes)) * 4
		total += c.dictBytes
		if c.dictMap != nil {
			total += int64(len(c.dictMap)) * 48
		}
		total += int64(len(c.fallback)) * 256
	}
	b.approxBytes = total
	return total
}

func (b *compactSortBucket) estimatedBytes() int64 {
	if b == nil {
		return 0
	}
	return b.approxBytes
}

func (b *compactSortBucket) appendRowFrom(src *compactSortBucket, rowIdx int) {
	id := src.idAt(rowIdx)
	if len(b.idOffsets) == 1 && b.approxBytes == 0 {
		b.approxBytes = 8 // initial idOffsets[0]
	}
	b.idArena = append(b.idArena, id...)
	b.idOffsets = append(b.idOffsets, len(b.idArena))
	b.approxBytes += int64(len(id)) + 8
	baseRows := b.rows
	for ci := range b.cols {
		dstCol := &b.cols[ci]
		srcCol := &src.cols[ci]
		vt := dstCol.spec.ValueType
		if !dstCol.isCompactScalar() {
			dstCol.fallback = append(dstCol.fallback, srcCol.fallback[rowIdx])
			b.approxBytes += 256
			continue
		}
		if srcCol.flags != nil && srcCol.flags[rowIdx] != compactFlagPresent {
			if dstCol.flags == nil {
				dstCol.ensureFlags(baseRows)
				b.approxBytes += int64(baseRows)
			}
			dstCol.flags = append(dstCol.flags, srcCol.flags[rowIdx])
			b.approxBytes++
			b.approxBytes += dstCol.fixedRowBytes()
			switch vt {
			case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8:
				dstCol.i64 = append(dstCol.i64, 0)
			case ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
				dstCol.u64 = append(dstCol.u64, 0)
			case ColumnStoreValueDouble:
				dstCol.f64 = append(dstCol.f64, 0)
			case ColumnStoreValueFloat32:
				dstCol.f32 = append(dstCol.f32, 0)
			case ColumnStoreValueBool:
				dstCol.bools = append(dstCol.bools, false)
			case ColumnStoreValueString:
				dstCol.codes = append(dstCol.codes, 0)
			}
			continue
		}
		if dstCol.flags != nil {
			dstCol.flags = append(dstCol.flags, compactFlagPresent)
			b.approxBytes++
		}
		b.approxBytes += dstCol.fixedRowBytes()
		switch vt {
		case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8:
			dstCol.i64 = append(dstCol.i64, srcCol.i64[rowIdx])
		case ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
			dstCol.u64 = append(dstCol.u64, srcCol.u64[rowIdx])
		case ColumnStoreValueDouble:
			dstCol.f64 = append(dstCol.f64, srcCol.f64[rowIdx])
		case ColumnStoreValueFloat32:
			dstCol.f32 = append(dstCol.f32, srcCol.f32[rowIdx])
		case ColumnStoreValueBool:
			dstCol.bools = append(dstCol.bools, srcCol.bools[rowIdx])
		case ColumnStoreValueString:
			s := srcCol.dict[srcCol.codes[rowIdx]]
			if dstCol.dictMap == nil {
				dstCol.dictMap = make(map[string]uint32)
			}
			code, ok := dstCol.dictMap[s]
			if !ok {
				code = uint32(len(dstCol.dict))
				dstCol.dict = append(dstCol.dict, s)
				entryBytes := int64(len(s)) + 16
				dstCol.dictBytes += entryBytes
				dstCol.dictMap[s] = code
				b.approxBytes += entryBytes + 48
			}
			dstCol.codes = append(dstCol.codes, code)
		}
	}
	b.rows++
}

func sortCompactBucketOrder(
	bucket *compactSortBucket,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
) ([]int, error) {
	n := bucket.rows
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	if n <= 1 {
		return order, nil
	}

	type sortColPlan struct {
		col      *compactBucketColumn
		vt       ColumnStoreValueType
		desc     bool
		dictRank []int32
	}
	plans := make([]sortColPlan, len(sortColIdxInAll))
	allCompact := true
	for si, cIdx := range sortColIdxInAll {
		col := &bucket.cols[cIdx]
		vt := col.spec.ValueType
		plan := sortColPlan{
			col:  col,
			vt:   vt,
			desc: sortDirs[si] == ColumnSortDescending,
		}
		switch vt {
		case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
			ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8,
			ColumnStoreValueBool:
		case ColumnStoreValueString:
			if len(col.dict) > 0 {
				dictOrder := make([]uint32, len(col.dict))
				for i := range dictOrder {
					dictOrder[i] = uint32(i)
				}
				dict := col.dict
				slices.SortFunc(dictOrder, func(a, b uint32) int {
					if dict[a] < dict[b] {
						return -1
					}
					if dict[a] > dict[b] {
						return 1
					}
					return 0
				})
				rank := make([]int32, len(col.dict))
				var curRank int32
				for pos, code := range dictOrder {
					if pos > 0 && dict[code] != dict[dictOrder[pos-1]] {
						curRank++
					}
					rank[code] = curRank
				}
				plan.dictRank = rank
			}
		default:
			allCompact = false
		}
		plans[si] = plan
	}

	if allCompact {
		slices.SortFunc(order, func(a, b int) int {
			for i := range plans {
				p := &plans[i]
				var cmp int
				switch p.vt {
				case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8:
					va, vb := p.col.i64[a], p.col.i64[b]
					if va < vb {
						cmp = -1
					} else if va > vb {
						cmp = 1
					}
				case ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
					va, vb := p.col.u64[a], p.col.u64[b]
					if va < vb {
						cmp = -1
					} else if va > vb {
						cmp = 1
					}
				case ColumnStoreValueBool:
					va, vb := p.col.bools[a], p.col.bools[b]
					if va != vb {
						if !va {
							cmp = -1
						} else {
							cmp = 1
						}
					}
				case ColumnStoreValueString:
					if len(p.dictRank) > 0 {
						ca, cb := p.col.codes[a], p.col.codes[b]
						if ca != cb {
							ra, rb := p.dictRank[ca], p.dictRank[cb]
							if ra < rb {
								cmp = -1
							} else if ra > rb {
								cmp = 1
							}
						}
					}
				}
				if cmp != 0 {
					if p.desc {
						return -cmp
					}
					return cmp
				}
			}
			return bytes.Compare(bucket.idAt(a), bucket.idAt(b))
		})
		return order, nil
	}

	// Fallback for non-compact sort key column types: single flat backing slab.
	numKeys := len(sortColIdxInAll)
	keySlab := make([]globalSortKeyAtom, n*numKeys)
	for i := 0; i < n; i++ {
		off := i * numKeys
		for si, cIdx := range sortColIdxInAll {
			atom, err := bucket.cols[cIdx].sortAtomAt(i)
			if err != nil {
				return nil, err
			}
			keySlab[off+si] = atom
		}
	}
	slices.SortFunc(order, func(a, b int) int {
		ka := keySlab[a*numKeys : (a+1)*numKeys]
		kb := keySlab[b*numKeys : (b+1)*numKeys]
		if cmp := compareGlobalSortKey(ka, kb, sortDirs); cmp != 0 {
			return cmp
		}
		return bytes.Compare(bucket.idAt(a), bucket.idAt(b))
	})
	return order, nil
}

func encodeCompactBucketSpillChunk(dst []byte, bucket *compactSortBucket, order []int, scratch *globalSortSpillEncodeScratch) []byte {
	if scratch == nil {
		scratch = &globalSortSpillEncodeScratch{}
	}
	dst = dst[:0]
	n := len(order)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(n))
	for _, r := range order {
		id := bucket.idAt(r)
		dst = appendUvarint(dst, uint64(len(id)))
		dst = append(dst, id...)
	}

	for ci := range bucket.cols {
		col := &bucket.cols[ci]
		vt := col.spec.ValueType
		if vt == ColumnStoreValueString {
			flags, codes := scratch.prepareBuffers(n)
			allPresent := true
			dictLen := len(col.dict)
			epoch := scratch.nextRemapEpoch(dictLen)
			localDict := scratch.localDict[:0]
			codeRemap := scratch.codeRemap
			codeRemapGen := scratch.codeRemapGen
			srcCodes := col.codes
			srcDict := col.dict
			if col.flags == nil {
				for i, r := range order {
					srcCode := srcCodes[r]
					if codeRemapGen[srcCode] != epoch {
						codeRemapGen[srcCode] = epoch
						localCode := uint32(len(localDict))
						codeRemap[srcCode] = localCode
						localDict = append(localDict, srcDict[srcCode])
						codes[i] = localCode
					} else {
						codes[i] = codeRemap[srcCode]
					}
				}
			} else {
				srcFlags := col.flags
				for i, r := range order {
					f := srcFlags[r]
					if f != compactFlagPresent {
						flags[i] = f
						allPresent = false
						continue
					}
					flags[i] = compactFlagPresent
					srcCode := srcCodes[r]
					if codeRemapGen[srcCode] != epoch {
						codeRemapGen[srcCode] = epoch
						localCode := uint32(len(localDict))
						codeRemap[srcCode] = localCode
						localDict = append(localDict, srcDict[srcCode])
						codes[i] = localCode
					} else {
						codes[i] = codeRemap[srcCode]
					}
				}
			}
			scratch.localDict = localDict
			if allPresent {
				dst = append(dst, 0)
			} else {
				dst = append(dst, 1)
				dst = append(dst, flags...)
			}
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localDict)))
			for _, s := range localDict {
				dst = appendUvarint(dst, uint64(len(s)))
				dst = append(dst, s...)
			}
			for i := 0; i < n; i++ {
				if allPresent || flags[i] == compactFlagPresent {
					dst = appendUvarint(dst, uint64(codes[i]))
				}
			}
			continue
		}
		if col.isCompactScalar() {
			allPresent := col.flags == nil
			var flags []uint8
			if !allPresent {
				flags, _ = scratch.prepareBuffers(n)
				allPresent = true
				srcFlags := col.flags
				for i, r := range order {
					f := srcFlags[r]
					flags[i] = f
					if f != compactFlagPresent {
						allPresent = false
					}
				}
			}
			if allPresent {
				dst = append(dst, 0)
			} else {
				dst = append(dst, 1)
				dst = append(dst, flags...)
			}
			switch vt {
			case ColumnStoreValueInt64:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = binary.LittleEndian.AppendUint64(dst, uint64(col.i64[r]))
					}
				}
			case ColumnStoreValueInt32:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = binary.LittleEndian.AppendUint32(dst, uint32(col.i64[r]))
					}
				}
			case ColumnStoreValueInt16:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = binary.LittleEndian.AppendUint16(dst, uint16(col.i64[r]))
					}
				}
			case ColumnStoreValueInt8:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = append(dst, byte(col.i64[r]))
					}
				}
			case ColumnStoreValueUint64:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = binary.LittleEndian.AppendUint64(dst, col.u64[r])
					}
				}
			case ColumnStoreValueUint32:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = binary.LittleEndian.AppendUint32(dst, uint32(col.u64[r]))
					}
				}
			case ColumnStoreValueUint16:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = binary.LittleEndian.AppendUint16(dst, uint16(col.u64[r]))
					}
				}
			case ColumnStoreValueUint8:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = append(dst, byte(col.u64[r]))
					}
				}
			case ColumnStoreValueDouble:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(col.f64[r]))
					}
				}
			case ColumnStoreValueFloat32:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(col.f32[r]))
					}
				}
			case ColumnStoreValueBool:
				for i, r := range order {
					if allPresent || flags[i] == compactFlagPresent {
						if col.bools[r] {
							dst = append(dst, 1)
						} else {
							dst = append(dst, 0)
						}
					}
				}
			}
			continue
		}
		dst = append(dst, 2)
		for _, r := range order {
			dst = encodeDeclaredValueBinary(dst, col.valueAt(r))
		}
	}
	return dst
}

func writeSortedExternalRunFile(
	path string,
	bucket *compactSortBucket,
	order []int,
	chunkRows int,
) error {
	if chunkRows <= 0 {
		chunkRows = globalSortExternalRunChunkRows
	}
	fh, err := os.Create(path)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(fh, globalSortSpillBufBytes)
	var rawBuf []byte
	var compBuf []byte
	var hdr [4]byte
	var encodeScratch globalSortSpillEncodeScratch
	for start := 0; start < len(order); start += chunkRows {
		end := start + chunkRows
		if end > len(order) {
			end = len(order)
		}
		rawBuf = encodeCompactBucketSpillChunk(rawBuf, bucket, order[start:end], &encodeScratch)
		maxComp := s2.MaxEncodedLen(len(rawBuf))
		if cap(compBuf) < maxComp {
			compBuf = make([]byte, maxComp)
		}
		comp := s2.Encode(compBuf[:maxComp], rawBuf)
		binary.LittleEndian.PutUint32(hdr[:], uint32(len(comp)))
		if _, err := bw.Write(hdr[:]); err != nil {
			_ = fh.Close()
			return err
		}
		if _, err := bw.Write(comp); err != nil {
			_ = fh.Close()
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		_ = fh.Close()
		return err
	}
	return fh.Close()
}

type globalSortSpillStream struct {
	file    *os.File
	br      *bufio.Reader
	hdr     [4]byte
	compBuf []byte
	rawBuf  []byte
}

func openGlobalSortSpillStream(path string) (*globalSortSpillStream, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &globalSortSpillStream{
		file: f,
		br:   bufio.NewReaderSize(f, globalSortSpillBufBytes),
	}, nil
}

func (s *globalSortSpillStream) nextChunk() ([]byte, bool, error) {
	_, err := io.ReadFull(s.br, s.hdr[:])
	if errors.Is(err, io.EOF) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	compLen := int(binary.LittleEndian.Uint32(s.hdr[:]))
	if cap(s.compBuf) < compLen {
		s.compBuf = make([]byte, compLen)
	} else {
		s.compBuf = s.compBuf[:compLen]
	}
	if _, err := io.ReadFull(s.br, s.compBuf); err != nil {
		return nil, false, err
	}
	decoded, err := s2.Decode(s.rawBuf, s.compBuf)
	if err != nil {
		return nil, false, fmt.Errorf("collections: global sort-merge decompress spill chunk: %w", err)
	}
	s.rawBuf = decoded[:0]
	return decoded, true, nil
}

func (s *globalSortSpillStream) close() error {
	if s == nil || s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

type externalRunCursor struct {
	path          string
	stream        *globalSortSpillStream
	cols          []ColumnStoreColumn
	chunk         *compactSortBucket
	pos           int
	curKey        []globalSortKeyAtom
	decodeScratch globalSortSpillDecodeScratch
}

func (rc *externalRunCursor) advance(sortColIdxInAll []int) (bool, error) {
	rc.pos++
	for rc.chunk == nil || rc.pos >= rc.chunk.rows {
		raw, ok, err := rc.stream.nextChunk()
		if err != nil {
			return false, err
		}
		if !ok {
			_ = rc.stream.close()
			_ = os.Remove(rc.path)
			rc.chunk = nil
			return false, nil
		}
		b := newCompactSortBucket(rc.cols, 0)
		if err := decodeGlobalSortSpillChunkIntoBucket(raw, b, &rc.decodeScratch); err != nil {
			return false, err
		}
		b.sealDictionaries()
		rc.chunk = b
		rc.pos = 0
	}
	if len(rc.curKey) != len(sortColIdxInAll) {
		rc.curKey = make([]globalSortKeyAtom, len(sortColIdxInAll))
	}
	for si, cIdx := range sortColIdxInAll {
		atom, err := rc.chunk.cols[cIdx].sortAtomAt(rc.pos)
		if err != nil {
			return false, err
		}
		rc.curKey[si] = atom
	}
	return true, nil
}

func (rc *externalRunCursor) closeAndRemove() {
	if rc == nil {
		return
	}
	if rc.stream != nil {
		_ = rc.stream.close()
	}
	if rc.path != "" {
		_ = os.Remove(rc.path)
	}
}

type externalRunMergeHeap struct {
	cursors  []*externalRunCursor
	sortDirs []ColumnSortDirection
}

func (h *externalRunMergeHeap) Len() int { return len(h.cursors) }
func (h *externalRunMergeHeap) Less(i, j int) bool {
	cmp := compareGlobalSortKey(h.cursors[i].curKey, h.cursors[j].curKey, h.sortDirs)
	if cmp != 0 {
		return cmp < 0
	}
	return bytes.Compare(h.cursors[i].chunk.idAt(h.cursors[i].pos), h.cursors[j].chunk.idAt(h.cursors[j].pos)) < 0
}
func (h *externalRunMergeHeap) Swap(i, j int) {
	h.cursors[i], h.cursors[j] = h.cursors[j], h.cursors[i]
}
func (h *externalRunMergeHeap) Push(x any) { h.cursors = append(h.cursors, x.(*externalRunCursor)) }
func (h *externalRunMergeHeap) Pop() any {
	old := h.cursors
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	h.cursors = old[:n-1]
	return item
}

func mergeExternalRunBatchToRunFile(
	ctx context.Context,
	batchPaths []string,
	outPath string,
	cols []ColumnStoreColumn,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	chunkRows int,
	memBudget int64,
) error {
	globalSortMergeIntermediatePasses.Add(1)
	if chunkRows <= 0 {
		chunkRows = globalSortExternalRunChunkRows
	}
	cursors := make([]*externalRunCursor, 0, len(batchPaths))
	defer func() {
		for _, rc := range cursors {
			rc.closeAndRemove()
		}
	}()
	h := &externalRunMergeHeap{sortDirs: sortDirs}
	for _, rp := range batchPaths {
		rs, err := openGlobalSortSpillStream(rp)
		if err != nil {
			return err
		}
		rc := &externalRunCursor{
			path:   rp,
			stream: rs,
			cols:   cols,
			pos:    -1,
		}
		cursors = append(cursors, rc)
		hasRow, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		if hasRow {
			heap.Push(h, rc)
		}
	}

	fh, err := os.Create(outPath)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = fh.Close()
			_ = os.Remove(outPath)
		}
	}()
	bw := bufio.NewWriterSize(fh, globalSortSpillBufBytes)
	var rawBuf []byte
	var compBuf []byte
	var hdr [4]byte
	var orderBuf []int
	var encodeScratch globalSortSpillEncodeScratch

	chunkBucket := newCompactSortBucket(cols, 0)
	flushChunk := func() error {
		if chunkBucket.rows == 0 {
			return nil
		}
		if cap(orderBuf) < chunkBucket.rows {
			orderBuf = make([]int, chunkBucket.rows)
		} else {
			orderBuf = orderBuf[:chunkBucket.rows]
		}
		for i := range orderBuf {
			orderBuf[i] = i
		}
		rawBuf = encodeCompactBucketSpillChunk(rawBuf, chunkBucket, orderBuf, &encodeScratch)
		maxComp := s2.MaxEncodedLen(len(rawBuf))
		if cap(compBuf) < maxComp {
			compBuf = make([]byte, maxComp)
		}
		comp := s2.Encode(compBuf[:maxComp], rawBuf)
		binary.LittleEndian.PutUint32(hdr[:], uint32(len(comp)))
		if _, err := bw.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := bw.Write(comp); err != nil {
			return err
		}
		chunkBucket = newCompactSortBucket(cols, 0)
		return nil
	}

	for h.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		rc := heap.Pop(h).(*externalRunCursor)
		chunkBucket.appendRowFrom(rc.chunk, rc.pos)
		hasMore, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		if hasMore {
			heap.Push(h, rc)
		}
		if chunkBucket.rows >= chunkRows || (chunkBucket.rows > 0 && memBudget > 0 && chunkBucket.estimatedBytes() >= memBudget) {
			if err := flushChunk(); err != nil {
				return err
			}
		}
	}
	if err := flushChunk(); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	if err := fh.Close(); err != nil {
		return err
	}
	closed = true
	return nil
}

func processSpillBucketBounded(
	ctx context.Context,
	bucketPath string,
	spillDir string,
	bucketIdx int,
	cols []ColumnStoreColumn,
	rowAssetIdx []int,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	targetRows int,
	splitThreshold int,
	memBudget int64,
	emitPart func(*compactBucketRowView) error,
) error {
	stream, err := openGlobalSortSpillStream(bucketPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = stream.close()
		_ = os.Remove(bucketPath)
	}()

	var runPaths []string
	var cleanupRuns []string
	defer func() {
		for _, p := range cleanupRuns {
			_ = os.Remove(p)
		}
	}()

	runChunkRows := targetRows / 4
	if runChunkRows < 64 {
		runChunkRows = 64
	}
	if runChunkRows > globalSortExternalRunChunkRows {
		runChunkRows = globalSortExternalRunChunkRows
	}

	curBucket := newCompactSortBucket(cols, 0)
	flushRun := func() error {
		if curBucket.rows == 0 {
			return nil
		}
		curBucket.sealDictionaries()
		order, err := sortCompactBucketOrder(curBucket, sortColIdxInAll, sortDirs)
		if err != nil {
			return err
		}
		runPath := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d_run_%04d.spill", bucketIdx, len(runPaths)))
		if err := writeSortedExternalRunFile(runPath, curBucket, order, runChunkRows); err != nil {
			return err
		}
		runPaths = append(runPaths, runPath)
		cleanupRuns = append(cleanupRuns, runPath)
		curBucket = newCompactSortBucket(cols, 0)
		return nil
	}

	var decodeScratch globalSortSpillDecodeScratch
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, ok, err := stream.nextChunk()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if err := decodeGlobalSortSpillChunkIntoBucket(raw, curBucket, &decodeScratch); err != nil {
			return err
		}
		if curBucket.estimatedBytes() >= memBudget {
			if err := flushRun(); err != nil {
				return err
			}
		}
	}
	_ = stream.close()
	_ = os.Remove(bucketPath)

	// Fast path: entire bucket stayed within memBudget in memory (zero external runs).
	if len(runPaths) == 0 {
		if curBucket.rows == 0 {
			return nil
		}
		curBucket.sealDictionaries()
		if curBucket.rows > splitThreshold {
			order, err := sortCompactBucketOrder(curBucket, sortColIdxInAll, sortDirs)
			if err != nil {
				return err
			}
			for start := 0; start < len(order); start += targetRows {
				if err := ctx.Err(); err != nil {
					return err
				}
				end := start + targetRows
				if end > len(order) {
					end = len(order)
				}
				if err := emitPart(&compactBucketRowView{
					bucket:      curBucket,
					order:       order[start:end],
					rowAssetIdx: rowAssetIdx,
				}); err != nil {
					return err
				}
			}
			return nil
		}
		return emitPart(&compactBucketRowView{
			bucket:      curBucket,
			rowAssetIdx: rowAssetIdx,
		})
	}

	// Spill any trailing rows as the final sorted run before K-way merge.
	if curBucket.rows > 0 {
		if err := flushRun(); err != nil {
			return err
		}
	}
	curBucket = nil

	// Cap simultaneously open run files using multi-pass intermediate merges so
	// heavily skewed collections stay well under ordinary file-descriptor limits.
	maxFanIn := globalSortMergeMaxFanIn
	if globalSortMergeMaxFanInOverride >= 2 {
		maxFanIn = globalSortMergeMaxFanInOverride
	}
	for mergePass := 1; len(runPaths) > maxFanIn; mergePass++ {
		nextRuns := make([]string, 0, (len(runPaths)+maxFanIn-1)/maxFanIn)
		for start := 0; start < len(runPaths); start += maxFanIn {
			end := start + maxFanIn
			if end > len(runPaths) {
				end = len(runPaths)
			}
			batch := runPaths[start:end]
			if len(batch) == 1 {
				nextRuns = append(nextRuns, batch[0])
				continue
			}
			mergedPath := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d_pass_%02d_run_%04d.spill", bucketIdx, mergePass, len(nextRuns)))
			cleanupRuns = append(cleanupRuns, mergedPath)
			if err := mergeExternalRunBatchToRunFile(ctx, batch, mergedPath, cols, sortColIdxInAll, sortDirs, runChunkRows, memBudget); err != nil {
				return err
			}
			nextRuns = append(nextRuns, mergedPath)
		}
		runPaths = nextRuns
	}

	// Final bounded K-way min-heap merge (len(runPaths) <= maxFanIn) into L1 parts.
	cursors := make([]*externalRunCursor, 0, len(runPaths))
	defer func() {
		for _, rc := range cursors {
			rc.closeAndRemove()
		}
	}()
	h := &externalRunMergeHeap{sortDirs: sortDirs}
	for _, rp := range runPaths {
		rs, err := openGlobalSortSpillStream(rp)
		if err != nil {
			return err
		}
		rc := &externalRunCursor{
			path:   rp,
			stream: rs,
			cols:   cols,
			pos:    -1,
		}
		cursors = append(cursors, rc)
		hasRow, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		if hasRow {
			heap.Push(h, rc)
		}
	}

	outBucket := newCompactSortBucket(cols, 0)
	emitOut := func() error {
		if outBucket.rows == 0 {
			return nil
		}
		outBucket.sealDictionaries()
		err := emitPart(&compactBucketRowView{
			bucket:      outBucket,
			rowAssetIdx: rowAssetIdx,
		})
		outBucket = newCompactSortBucket(cols, 0)
		return err
	}

	for h.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		rc := heap.Pop(h).(*externalRunCursor)
		outBucket.appendRowFrom(rc.chunk, rc.pos)
		hasMore, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		if hasMore {
			heap.Push(h, rc)
		}
		if outBucket.rows >= targetRows || (outBucket.rows > 0 && outBucket.estimatedBytes() >= memBudget) {
			if err := emitOut(); err != nil {
				return err
			}
		}
	}
	return emitOut()
}

func prepareTypedColumnPartBatchFromCompactBucketView(
	cfg ColumnStoreConfig,
	partID uint64,
	view *compactBucketRowView,
	allowCompactionZSTD bool,
	colFillMaxWorkers int,
) (*typedColumnAdapterPreparedBatch, error) {
	if !columnStoreHasTypedColumnPartOwners(cfg) {
		return nil, nil
	}
	fields := columnStoreTypedColumnPartFields(cfg)
	if len(fields) == 0 {
		return nil, nil
	}
	sortKey, err := typedColumnPartPublicationSortKey(cfg, fields)
	if err != nil {
		return nil, err
	}
	adapterOpts, err := typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTD(cfg, partID, fields, sortKey, allowCompactionZSTD)
	if err != nil {
		return nil, err
	}
	adapterOpts.DictionaryModes = typedColumnPublicationDictionaryModes(fields)
	if adapterOpts.PartID == 0 {
		adapterOpts.PartID = 1
	}

	var metrics typedColumnAdapterBuildMetrics
	columns, err := typedColumnAdapterColumnsForFieldsWithOptions(adapterOpts.Fields, adapterOpts)
	if err != nil {
		return nil, err
	}
	valueIndexes := make([]int, len(columns))
	for i, column := range columns {
		idx, err := view.ValueIndex(column)
		if err != nil {
			return nil, err
		}
		valueIndexes[i] = idx
	}

	rowCount := view.Len()
	batchAllocStart := time.Now()
	int64Cols := 1 // primaryIDs
	nullableBoolCols := 0
	for _, column := range columns {
		switch column.Definition.Type {
		case typedcolumn.ColumnTypeFloat32,
			typedcolumn.ColumnTypeFloat64,
			typedcolumn.ColumnTypeFloat32Vector,
			typedcolumn.ColumnTypeUint8Vector, typedcolumn.ColumnTypeInt8Vector,
			typedcolumn.ColumnTypeUint16Vector, typedcolumn.ColumnTypeInt16Vector,
			typedcolumn.ColumnTypeUint32Vector, typedcolumn.ColumnTypeInt32Vector,
			typedcolumn.ColumnTypeUint64Vector, typedcolumn.ColumnTypeInt64Vector,
			typedcolumn.ColumnTypeFloat16Vector, typedcolumn.ColumnTypeBFloat16Vector,
			typedcolumn.ColumnTypeFloat64Vector,
			typedcolumn.ColumnTypeFixedBytes,
			typedcolumn.ColumnTypePackedBitVector, typedcolumn.ColumnTypePackedUint2Vector, typedcolumn.ColumnTypePackedUint4Vector,
			typedcolumn.ColumnTypeUint32List,
			typedcolumn.ColumnTypeBytes,
			typedcolumn.ColumnTypeInt8,
			typedcolumn.ColumnTypeUint8,
			typedcolumn.ColumnTypeInt16,
			typedcolumn.ColumnTypeUint16,
			typedcolumn.ColumnTypeInt32,
			typedcolumn.ColumnTypeUint32,
			typedcolumn.ColumnTypeUint64,
			typedcolumn.ColumnTypeFloat16,
			typedcolumn.ColumnTypeBFloat16,
			typedcolumn.ColumnTypeAdjacencyList:
		default:
			int64Cols++
			if column.Field.Nullable {
				nullableBoolCols += 2
			}
		}
	}
	int64Slab, int64Holder := acquireTypedColumnBatchInt64Slab(int64Cols * rowCount)
	boolSlab, boolHolder := acquireTypedColumnBatchBoolSlab(nullableBoolCols * rowCount)
	slabsOwned := false
	defer func() {
		if !slabsOwned {
			releaseTypedColumnBatchInt64Slab(int64Holder)
			releaseTypedColumnBatchBoolSlab(boolHolder)
		}
	}()
	nullableCount := nullableBoolCols / 2
	batch := typedcolumn.Batch{
		Rows:     rowCount,
		Columns:  make(map[string][]int64, int64Cols),
		Nulls:    make(map[string][]bool, nullableCount),
		Defaults: make(map[string][]bool, nullableCount),
	}
	int64Off := 0
	boolOff := 0
	nextInt64Slice := func() []int64 {
		if rowCount == 0 {
			return []int64{}
		}
		s := int64Slab[int64Off : int64Off+rowCount : int64Off+rowCount]
		int64Off += rowCount
		return s
	}
	nextBoolSlice := func() []bool {
		if rowCount == 0 {
			return []bool{}
		}
		s := boolSlab[boolOff : boolOff+rowCount : boolOff+rowCount]
		boolOff += rowCount
		return s
	}
	primaryIDs := nextInt64Slice()
	batch.Columns[typedColumnAdapterPrimaryIDColumn] = primaryIDs
	for i := 0; i < rowCount; i++ {
		primaryIDs[i] = int64(i)
	}

	for _, column := range columns {
		switch column.Definition.Type {
		case typedcolumn.ColumnTypeFloat32:
			if batch.Float32Columns == nil {
				batch.Float32Columns = make(map[string][]float32)
			}
			batch.Float32Columns[column.Definition.Name] = make([]float32, rowCount)
		case typedcolumn.ColumnTypeFloat64:
			if batch.Float64Columns == nil {
				batch.Float64Columns = make(map[string][]float64)
			}
			batch.Float64Columns[column.Definition.Name] = make([]float64, rowCount)
		case typedcolumn.ColumnTypeFloat32Vector:
			if batch.Float32Vectors == nil {
				batch.Float32Vectors = make(map[string][]float32)
			}
			elements, err := typedColumnAdapterDenseElements(rowCount, column.Definition.FixedWidthElements)
			if err != nil {
				return nil, err
			}
			batch.Float32Vectors[column.Definition.Name] = make([]float32, elements)
		case typedcolumn.ColumnTypeUint8Vector, typedcolumn.ColumnTypeInt8Vector,
			typedcolumn.ColumnTypeUint16Vector, typedcolumn.ColumnTypeInt16Vector,
			typedcolumn.ColumnTypeUint32Vector, typedcolumn.ColumnTypeInt32Vector,
			typedcolumn.ColumnTypeUint64Vector, typedcolumn.ColumnTypeInt64Vector,
			typedcolumn.ColumnTypeFloat16Vector, typedcolumn.ColumnTypeBFloat16Vector,
			typedcolumn.ColumnTypeFloat64Vector:
			_, _, width, ok := typedColumnDenseNumericVectorMapping(column.Field.ValueType)
			if !ok {
				return nil, fmt.Errorf("%w: unsupported dense numeric vector value_type=%s", errTypedColumnAdapterUnsupportedType, column.Field.ValueType)
			}
			nBytes, err := typedColumnAdapterDenseBytes(rowCount, column.Definition.FixedWidthElements, width)
			if err != nil {
				return nil, err
			}
			if batch.DenseFixedWidthVectors == nil {
				batch.DenseFixedWidthVectors = make(map[string]typedcolumn.RawDenseFixedWidth)
			}
			batch.DenseFixedWidthVectors[column.Definition.Name] = typedcolumn.RawDenseFixedWidth{Rows: rowCount, ElementsPerRow: column.Definition.FixedWidthElements, ElementWidthBytes: width, Values: make([]byte, nBytes)}
		case typedcolumn.ColumnTypeFixedBytes:
			nBytes, err := typedColumnAdapterDenseBytes(rowCount, column.Definition.FixedWidthElements, 1)
			if err != nil {
				return nil, err
			}
			if batch.FixedBytesColumns == nil {
				batch.FixedBytesColumns = make(map[string]typedcolumn.FixedBytesRows)
			}
			batch.FixedBytesColumns[column.Definition.Name] = typedcolumn.FixedBytesRows{Rows: rowCount, BytesPerRow: column.Definition.FixedWidthElements, Values: make([]byte, nBytes)}
		case typedcolumn.ColumnTypePackedBitVector, typedcolumn.ColumnTypePackedUint2Vector, typedcolumn.ColumnTypePackedUint4Vector:
			bitsPerElement, ok := typedcolumn.PackedUintVectorBits(column.Definition.Type)
			if !ok {
				return nil, fmt.Errorf("%w: unsupported packed uint column type %s", errTypedColumnAdapterUnsupportedType, column.Definition.Type)
			}
			rowBytes, err := typedcolumn.PackedUintRowBytes(column.Definition.FixedWidthElements, bitsPerElement)
			if err != nil {
				return nil, err
			}
			nBytes, err := typedColumnAdapterDenseBytes(rowCount, rowBytes, 1)
			if err != nil {
				return nil, err
			}
			if batch.PackedUintColumns == nil {
				batch.PackedUintColumns = make(map[string]typedcolumn.PackedUintRows)
			}
			batch.PackedUintColumns[column.Definition.Name] = typedcolumn.PackedUintRows{Rows: rowCount, ElementsPerRow: column.Definition.FixedWidthElements, BitsPerElement: bitsPerElement, BytesPerRow: rowBytes, Values: make([]byte, nBytes)}
		case typedcolumn.ColumnTypeUint32List:
			if batch.Uint32OffsetsLists == nil {
				batch.Uint32OffsetsLists = make(map[string]typedcolumn.RawUint32OffsetsList)
			}
			batch.Uint32OffsetsLists[column.Definition.Name] = typedcolumn.Uint32List{Rows: rowCount, Offsets: make([]uint64, rowCount+1)}
		case typedcolumn.ColumnTypeBytes:
			if batch.BytesColumns == nil {
				batch.BytesColumns = make(map[string]typedcolumn.RawBytesOffsets)
			}
			batch.BytesColumns[column.Definition.Name] = typedcolumn.BytesColumn{Rows: rowCount, Offsets: make([]uint64, rowCount+1)}
		case typedcolumn.ColumnTypeInt8,
			typedcolumn.ColumnTypeUint8,
			typedcolumn.ColumnTypeInt16,
			typedcolumn.ColumnTypeUint16,
			typedcolumn.ColumnTypeInt32,
			typedcolumn.ColumnTypeUint32,
			typedcolumn.ColumnTypeUint64,
			typedcolumn.ColumnTypeFloat16,
			typedcolumn.ColumnTypeBFloat16:
			if !typedColumnAdapterInitPrimitiveScalarBatchColumn(&batch, column, rowCount) {
				return nil, fmt.Errorf("%w: unsupported primitive scalar column type %s", errTypedColumnAdapterUnsupportedType, column.Definition.Type)
			}
		case typedcolumn.ColumnTypeAdjacencyList:
			if column.Definition.Encoding == typedcolumn.EncodingRawUint32OffsetsList {
				if batch.Uint32OffsetsLists == nil {
					batch.Uint32OffsetsLists = make(map[string]typedcolumn.RawUint32OffsetsList)
				}
				batch.Uint32OffsetsLists[column.Definition.Name] = typedcolumn.RawUint32OffsetsList{Rows: rowCount, Offsets: make([]uint64, rowCount+1)}
			} else {
				if batch.Uint32Vectors == nil {
					batch.Uint32Vectors = make(map[string][]uint32)
				}
				elements, err := typedColumnAdapterDenseElements(rowCount, column.Definition.FixedWidthElements)
				if err != nil {
					return nil, err
				}
				batch.Uint32Vectors[column.Definition.Name] = make([]uint32, elements)
			}
		default:
			batch.Columns[column.Definition.Name] = nextInt64Slice()
			if column.Field.Nullable {
				batch.Nulls[column.Definition.Name] = nextBoolSlice()
				batch.Defaults[column.Definition.Name] = nextBoolSlice()
			}
		}
	}
	metrics.BatchAllocation += time.Since(batchAllocStart)

	batchFillStart := time.Now()
	order := view.order
	bucket := view.bucket

	type columnBatchWriteBack struct {
		colName  string
		dense    *typedcolumn.RawDenseFixedWidth
		fixed    *typedcolumn.FixedBytesRows
		packed   *typedcolumn.PackedUintRows
		u32List  *typedcolumn.RawUint32OffsetsList
		bytesCol *typedcolumn.RawBytesOffsets
	}

	fillOneColumn := func(columnIdx int) (columnBatchWriteBack, error) {
		var wb columnBatchWriteBack
		column := columns[columnIdx]
		col := &bucket.cols[valueIndexes[columnIdx]]
		colName := column.Definition.Name
		wb.colName = colName
		srcFlags := col.flags

		switch column.Definition.Type {
		case typedcolumn.ColumnTypeFloat32:
			dst := batch.Float32Columns[colName]
			if col.spec.ValueType == ColumnStoreValueFloat32 && srcFlags == nil && column.Definition.Encoding == typedcolumn.EncodingRawFloat32 {
				src := col.f32
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				encoded, err := encodeTypedColumnAdapterNativeFloat32Value(column, col.valueAt(r))
				if err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
				dst[i] = encoded
			}
		case typedcolumn.ColumnTypeFloat64:
			dst := batch.Float64Columns[colName]
			if col.spec.ValueType == ColumnStoreValueDouble && srcFlags == nil && column.Definition.Encoding == typedcolumn.EncodingRawFloat64 {
				src := col.f64
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				encoded, err := encodeTypedColumnAdapterNativeFloat64Value(column, col.valueAt(r))
				if err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
				dst[i] = encoded
			}
		case typedcolumn.ColumnTypeInt8:
			if col.spec.ValueType == ColumnStoreValueInt8 && srcFlags == nil {
				dst := batch.Int8Columns[colName]
				src := col.i64
				if order == nil {
					for i := 0; i < rowCount; i++ {
						dst[i] = int8(src[i])
					}
				} else {
					for i, r := range order {
						dst[i] = int8(src[r])
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(&batch, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeInt16:
			if col.spec.ValueType == ColumnStoreValueInt16 && srcFlags == nil {
				dst := batch.Int16Columns[colName]
				src := col.i64
				if order == nil {
					for i := 0; i < rowCount; i++ {
						dst[i] = int16(src[i])
					}
				} else {
					for i, r := range order {
						dst[i] = int16(src[r])
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(&batch, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeInt32:
			if col.spec.ValueType == ColumnStoreValueInt32 && srcFlags == nil {
				dst := batch.Int32Columns[colName]
				src := col.i64
				if order == nil {
					for i := 0; i < rowCount; i++ {
						dst[i] = int32(src[i])
					}
				} else {
					for i, r := range order {
						dst[i] = int32(src[r])
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(&batch, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeUint8:
			if col.spec.ValueType == ColumnStoreValueUint8 && srcFlags == nil {
				dst := batch.Uint8Columns[colName]
				src := col.u64
				if order == nil {
					for i := 0; i < rowCount; i++ {
						dst[i] = uint8(src[i])
					}
				} else {
					for i, r := range order {
						dst[i] = uint8(src[r])
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(&batch, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeUint16:
			if col.spec.ValueType == ColumnStoreValueUint16 && srcFlags == nil {
				dst := batch.Uint16Columns[colName]
				src := col.u64
				if order == nil {
					for i := 0; i < rowCount; i++ {
						dst[i] = uint16(src[i])
					}
				} else {
					for i, r := range order {
						dst[i] = uint16(src[r])
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(&batch, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeUint32:
			if col.spec.ValueType == ColumnStoreValueUint32 && srcFlags == nil {
				dst := batch.Uint32Columns[colName]
				src := col.u64
				if order == nil {
					for i := 0; i < rowCount; i++ {
						dst[i] = uint32(src[i])
					}
				} else {
					for i, r := range order {
						dst[i] = uint32(src[r])
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(&batch, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeUint64:
			if col.spec.ValueType == ColumnStoreValueUint64 && srcFlags == nil {
				dst := batch.Uint64Columns[colName]
				src := col.u64
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return wb, nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(&batch, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeFloat16, typedcolumn.ColumnTypeBFloat16:
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(&batch, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeFloat32Vector:
			dst := batch.Float32Vectors[colName]
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterFloat32VectorValue(dst, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case typedcolumn.ColumnTypeUint8Vector, typedcolumn.ColumnTypeInt8Vector,
			typedcolumn.ColumnTypeUint16Vector, typedcolumn.ColumnTypeInt16Vector,
			typedcolumn.ColumnTypeUint32Vector, typedcolumn.ColumnTypeInt32Vector,
			typedcolumn.ColumnTypeUint64Vector, typedcolumn.ColumnTypeInt64Vector,
			typedcolumn.ColumnTypeFloat16Vector, typedcolumn.ColumnTypeBFloat16Vector,
			typedcolumn.ColumnTypeFloat64Vector:
			dense := batch.DenseFixedWidthVectors[colName]
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterDenseNumericVectorValue(dense, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
			wb.dense = &dense
		case typedcolumn.ColumnTypeFixedBytes:
			fixed := batch.FixedBytesColumns[colName]
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterFixedBytesValue(fixed, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
			wb.fixed = &fixed
		case typedcolumn.ColumnTypePackedBitVector, typedcolumn.ColumnTypePackedUint2Vector, typedcolumn.ColumnTypePackedUint4Vector:
			packed := batch.PackedUintColumns[colName]
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				if err := encodeTypedColumnAdapterPackedUintVectorValue(packed, i, column, col.valueAt(r)); err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
			wb.packed = &packed
		case typedcolumn.ColumnTypeUint32List:
			list := batch.Uint32OffsetsLists[colName]
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				updated, err := encodeTypedColumnAdapterUint32ListValue(list, i, column, col.valueAt(r))
				if err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
				list = updated
			}
			wb.u32List = &list
		case typedcolumn.ColumnTypeBytes:
			bytesColumn := batch.BytesColumns[colName]
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = order[i]
				}
				updated, err := encodeTypedColumnAdapterBytesValue(bytesColumn, i, column, col.valueAt(r))
				if err != nil {
					return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
				bytesColumn = updated
			}
			wb.bytesCol = &bytesColumn
		case typedcolumn.ColumnTypeAdjacencyList:
			if column.Definition.Encoding == typedcolumn.EncodingRawUint32OffsetsList {
				list := batch.Uint32OffsetsLists[colName]
				for i := 0; i < rowCount; i++ {
					r := i
					if order != nil {
						r = order[i]
					}
					updated, err := encodeTypedColumnAdapterAdjacencyOffsetsListValue(list, i, column, col.valueAt(r))
					if err != nil {
						return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
					}
					list = updated
				}
				wb.u32List = &list
			} else {
				dst := batch.Uint32Vectors[colName]
				for i := 0; i < rowCount; i++ {
					r := i
					if order != nil {
						r = order[i]
					}
					if err := encodeTypedColumnAdapterAdjacencyListValue(dst, i, column, col.valueAt(r)); err != nil {
						return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
					}
				}
			}
		default:
			dst := batch.Columns[colName]
			if typedColumnAdapterFusedStringDictionaryColumn(column) && col.spec.ValueType == ColumnStoreValueString {
				srcCodes := col.codes
				srcDict := col.dict
				if !column.Field.Nullable && srcFlags != nil {
					for i := 0; i < rowCount; i++ {
						r := i
						if order != nil {
							r = order[i]
						}
						if srcFlags[r] != compactFlagPresent {
							return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, validateTypedColumnAdapterDeclaredValue(column, col.valueAt(r)))
						}
					}
				}
				used := make([]bool, len(srcDict))
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							used[srcCodes[i]] = true
						}
					} else {
						for _, r := range order {
							used[srcCodes[r]] = true
						}
					}
				} else if order == nil {
					for i := 0; i < rowCount; i++ {
						if srcFlags[i] == compactFlagPresent {
							used[srcCodes[i]] = true
						}
					}
				} else {
					for _, r := range order {
						if srcFlags[r] == compactFlagPresent {
							used[srcCodes[r]] = true
						}
					}
				}
				usedCodes := make([]uint32, 0, len(srcDict))
				for code, ok := range used {
					if ok {
						usedCodes = append(usedCodes, uint32(code))
					}
				}
				slices.SortFunc(usedCodes, func(a, b uint32) int {
					if srcDict[a] < srcDict[b] {
						return -1
					}
					if srcDict[a] > srcDict[b] {
						return 1
					}
					return 0
				})
				sortedValues := make([]string, len(usedCodes))
				dict := make(map[string]int64, len(usedCodes))
				bucketToFinal := make([]int64, len(srcDict))
				for finalCode, bucketCode := range usedCodes {
					s := srcDict[bucketCode]
					sortedValues[finalCode] = s
					dict[s] = int64(finalCode)
					bucketToFinal[bucketCode] = int64(finalCode)
				}
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = bucketToFinal[srcCodes[i]]
							}
						} else {
							for i, r := range order {
								dst[i] = bucketToFinal[srcCodes[r]]
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = bucketToFinal[srcCodes[i]]
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = bucketToFinal[srcCodes[r]]
							}
						}
					}
				} else {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = bucketToFinal[srcCodes[i]]
						}
					} else {
						for i, r := range order {
							dst[i] = bucketToFinal[srcCodes[r]]
						}
					}
				}
				columns[columnIdx].Dictionary = dict
				mode := typedColumnAdapterBuildDictionaryModeForColumn(adapterOpts, colName)
				if mode.Reverse {
					reverse := make(map[int64]string, len(sortedValues))
					for code, val := range sortedValues {
						reverse[int64(code)] = val
					}
					columns[columnIdx].ReverseDictionary = reverse
				}
				if mode.ValuesByCode {
					columns[columnIdx].DictionaryValuesByCode = sortedValues
				}
				columns[columnIdx].Definition.Cardinality = uint32(len(dict))
				return wb, nil
			}

			if col.spec.ValueType == ColumnStoreValueInt64 && column.Field.ValueType == ColumnStoreValueInt64 {
				src := col.i64
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							copy(dst, src[:rowCount])
						} else {
							for i, r := range order {
								dst[i] = src[r]
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = src[i]
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = src[r]
							}
						}
					}
					return wb, nil
				}
				if srcFlags == nil {
					if order == nil {
						copy(dst, src[:rowCount])
					} else {
						for i, r := range order {
							dst[i] = src[r]
						}
					}
					return wb, nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueBool && column.Field.ValueType == ColumnStoreValueBool {
				src := col.bools
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								if src[i] {
									dst[i] = 1
								}
							}
						} else {
							for i, r := range order {
								if src[r] {
									dst[i] = 1
								}
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								if src[i] {
									dst[i] = 1
								}
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								if src[r] {
									dst[i] = 1
								}
							}
						}
					}
					return wb, nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							if src[i] {
								dst[i] = 1
							}
						}
					} else {
						for i, r := range order {
							if src[r] {
								dst[i] = 1
							}
						}
					}
					return wb, nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueDouble && column.Field.ValueType == ColumnStoreValueDouble {
				src := col.f64
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = int64(math.Float64bits(src[i]))
							}
						} else {
							for i, r := range order {
								dst[i] = int64(math.Float64bits(src[r]))
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = int64(math.Float64bits(src[i]))
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = int64(math.Float64bits(src[r]))
							}
						}
					}
					return wb, nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = int64(math.Float64bits(src[i]))
						}
					} else {
						for i, r := range order {
							dst[i] = int64(math.Float64bits(src[r]))
						}
					}
					return wb, nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueFloat32 && column.Field.ValueType == ColumnStoreValueFloat32 {
				src := col.f32
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = int64(math.Float32bits(src[i]))
							}
						} else {
							for i, r := range order {
								dst[i] = int64(math.Float32bits(src[r]))
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = int64(math.Float32bits(src[i]))
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = int64(math.Float32bits(src[r]))
							}
						}
					}
					return wb, nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = int64(math.Float32bits(src[i]))
						}
					} else {
						for i, r := range order {
							dst[i] = int64(math.Float32bits(src[r]))
						}
					}
					return wb, nil
				}
			}

			// Fallback for any remaining scalar column types or non-nullable null error paths.
			if column.Field.Nullable {
				nulls := batch.Nulls[colName]
				defaults := batch.Defaults[colName]
				for i := 0; i < rowCount; i++ {
					r := i
					if order != nil {
						r = order[i]
					}
					encoded, isNull, isDefault, err := encodeTypedColumnAdapterScalarValue(column, col.valueAt(r))
					if err != nil {
						return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
					}
					dst[i] = encoded
					nulls[i] = isNull
					defaults[i] = isDefault
				}
			} else {
				for i := 0; i < rowCount; i++ {
					r := i
					if order != nil {
						r = order[i]
					}
					encoded, err := encodeTypedColumnAdapterValue(column, col.valueAt(r))
					if err != nil {
						return wb, fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
					}
					dst[i] = encoded
				}
			}
		}
		return wb, nil
	}

	applyWriteBack := func(wb columnBatchWriteBack) {
		if wb.dense != nil {
			batch.DenseFixedWidthVectors[wb.colName] = *wb.dense
		}
		if wb.fixed != nil {
			batch.FixedBytesColumns[wb.colName] = *wb.fixed
		}
		if wb.packed != nil {
			batch.PackedUintColumns[wb.colName] = *wb.packed
		}
		if wb.u32List != nil {
			batch.Uint32OffsetsLists[wb.colName] = *wb.u32List
		}
		if wb.bytesCol != nil {
			batch.BytesColumns[wb.colName] = *wb.bytesCol
		}
	}

	fillWorkers := colFillMaxWorkers
	if fillWorkers <= 0 {
		fillWorkers = runtime.GOMAXPROCS(0)
	}
	if fillWorkers > len(columns) {
		fillWorkers = len(columns)
	}
	if len(columns) > 1 && rowCount >= 1024 && fillWorkers > 1 {
		writeBacks := make([]columnBatchWriteBack, len(columns))
		errs := make([]error, len(columns))
		var nextCol atomic.Int64
		var wg sync.WaitGroup
		wg.Add(fillWorkers)
		for w := 0; w < fillWorkers; w++ {
			go func() {
				defer wg.Done()
				for {
					colIdx := int(nextCol.Add(1) - 1)
					if colIdx >= len(columns) {
						return
					}
					writeBacks[colIdx], errs[colIdx] = fillOneColumn(colIdx)
				}
			}()
		}
		wg.Wait()
		for i := range columns {
			if errs[i] != nil {
				return nil, errs[i]
			}
			applyWriteBack(writeBacks[i])
		}
	} else {
		for columnIdx := range columns {
			wb, err := fillOneColumn(columnIdx)
			if err != nil {
				return nil, err
			}
			applyWriteBack(wb)
		}
	}
	metrics.BatchFill += time.Since(batchFillStart)

	// PartID belongs to the later ordered publication, not to this token.
	adapterOpts.PartID = 0
	slabsOwned = true
	return &typedColumnAdapterPreparedBatch{
		Options:           adapterOpts,
		Columns:           columns,
		Batch:             batch,
		Metrics:           metrics,
		pooledInt64Holder: int64Holder,
		pooledBoolHolder:  boolHolder,
	}, nil
}

func (c *Collection) prepareColumnStoreCompactionAssetsFromCompactBucket(
	state columnStoreCompactionState,
	cfg ColumnStoreConfig,
	allowCompactionZSTD bool,
	aggregateMetadataMaxWorkers int,
	view *compactBucketRowView,
) (ColumnPublishPreparedAssets, error) {
	n := view.Len()
	prepared := ColumnPublishPreparedAssets{RowCount: n}
	if n == 0 {
		return prepared, nil
	}
	if len(cfg.AggregateMetadata) > 0 || len(view.rowAssetIdx) > 0 {
		rows, slabs := view.materializeDeclaredRows()
		defer releaseColumnDeclaredValueSlabs(slabs)
		return c.prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state, cfg, allowCompactionZSTD, aggregateMetadataMaxWorkers, rows)
	}
	var preparedTypedBatch *typedColumnAdapterPreparedBatch
	if columnStoreHasTypedColumnPartOwners(cfg) {
		var err error
		preparedTypedBatch, err = prepareTypedColumnPartBatchFromCompactBucketView(
			cfg,
			typedColumnPartAssetPartID,
			view,
			allowCompactionZSTD,
			aggregateMetadataMaxWorkers,
		)
		if err != nil {
			return ColumnPublishPreparedAssets{}, err
		}
		if preparedTypedBatch != nil {
			defer preparedTypedBatch.release()
		}
	}
	generation := uint64(1)
	if cfg.ActiveManifest != nil {
		generation = cfg.ActiveManifest.Generation + 1
	}
	input := columnWritePublishInput{
		allowCompactionZSTD: allowCompactionZSTD,
		meta:                state.meta,
		operation:           ColumnPublishOperationInsert,
		rows:                n,
		preparedTypedBatch:  preparedTypedBatch,
	}
	hookInput := ColumnPublishAssetPrepareInput{
		Collection:        state.meta.Name,
		ColumnStore:       cfg,
		Operation:         ColumnPublishOperationInsert,
		AppliedCommandLSN: cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:   cfg.ActiveManifest,
	}
	return (columnPhysicalAssetBuildContext{
		rootDir:      c.db.ColumnAssetRootDir(),
		registry:     c.db.StableResourceIdentityPinRegistry(),
		singleOutput: ordinaryColumnStableAuthorityEnabled(),
	}).prepareRows(prepared, input, hookInput, nil, view, view, generation, columnPhysicalRowAssetPartID+input.partIDOffset, typedColumnPartAssetPartID)
}

func (c *Collection) columnStoreCompactGlobalSortMerge(
	ctx context.Context,
	state columnStoreCompactionState,
	opts ColumnStoreCompactOptions,
	initialStats ColumnStoreCompactStats,
	closeStatePtr *func(),
) (ColumnStoreCompactStats, bool, error) {
	stats := initialStats
	if !columnStoreHasTypedColumnPartOwners(state.cfg) {
		return stats, false, nil
	}
	// Decline unencrypted disk-spill global sort-merge when column-asset
	// encryption at rest is enabled so plaintext rows are never spilled to disk.
	if columnAssetCipherForRoot(c.db.ColumnAssetRootDir()) != nil {
		return stats, false, nil
	}
	typedFields := columnStoreTypedColumnPartFields(state.cfg)
	if len(typedFields) == 0 {
		return stats, false, nil
	}
	sortKey, err := typedColumnPartPublicationSortKey(state.cfg, typedFields)
	if err != nil || len(sortKey) == 0 {
		return stats, false, err
	}

	// Collect all active insert-only generations and verify no mutations exist.
	genRows := make(map[uint64]int)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return stats, false, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			return stats, false, nil
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			genRows[part.AssetRef.Generation] += part.Rows
		}
	}
	gens := make([]uint64, 0, len(genRows))
	totalRows := 0
	for gen, rows := range genRows {
		gens = append(gens, gen)
		totalRows += rows
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })
	stats.PartsBefore = len(gens)
	stats.PartsAfter = len(gens)

	if len(gens) == 0 || totalRows == 0 {
		return stats, true, nil
	}
	isAutoTarget := opts.TypedColumnCompression == ColumnStoreTypedColumnCompressionAuto
	forceRecompress := (opts.TypedColumnCompression != "" && opts.TypedColumnCompression != state.cfg.TypedColumnCompression) || isAutoTarget
	if len(gens) == 1 && forceRecompress && isAutoTarget {
		prepCfg := state.cfg.copy()
		applyCompactionTypedColumnCompressionOverride(&prepCfg, opts.TypedColumnCompression)
		wantAutoProfile, err := resolveCompactionAutoCodecProfile(prepCfg)
		if err != nil {
			return stats, true, err
		}
		need, err := c.typedColumnPartNeedsAutoRecompress(state, opts.ReadIntegrity, gens[0], wantAutoProfile)
		if err != nil {
			return stats, true, err
		}
		forceRecompress = need
	}
	if len(gens) == 1 && !forceRecompress {
		return stats, true, nil
	}

	targetRows := opts.TargetMergedPartRows
	if targetRows <= 0 {
		targetRows = DefaultTargetMergedPartRows
	}
	numBuckets := (totalRows + targetRows - 1) / targetRows
	if numBuckets < 1 {
		numBuckets = 1
	}
	if numBuckets > globalSortMaxSpillBuckets {
		numBuckets = globalSortMaxSpillBuckets
	}

	view, err := c.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(
		state.snap,
		state.catalog,
		state.meta.Name,
		state.baseRoot,
		state.cfg,
		true,
		columnManifestScanNoSidecars(),
	)
	if err != nil {
		return stats, true, err
	}
	typedRefsByGen, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return stats, true, err
	}
	if err := validateTypedColumnMultipartAssetPairing(typedRefsByGen, view.AssetRefs); err != nil {
		return stats, true, err
	}

	colRoutes, expectedRowCols, expectedTypedCols, err := state.buildInsertOnlyColumnRoutes()
	if err != nil {
		return stats, true, err
	}
	if expectedTypedCols == 0 {
		return stats, false, nil
	}

	// Build sort-key column lookups (in typedFields and in state.cfg.Columns).
	sortDirs := make([]ColumnSortDirection, len(sortKey))
	sortNames := make([]string, len(sortKey))
	sortColIdxInAll := make([]int, len(sortKey))
	sortColIdxInTyped := make([]int, len(sortKey))
	sortFields := make([]TypedStorageField, len(sortKey))
	colIdxByName := make(map[string]int, len(state.cfg.Columns))
	for i, col := range state.cfg.Columns {
		colIdxByName[col.Name] = i
	}
	typedIdxByName := make(map[string]int, len(typedFields))
	for i, f := range typedFields {
		typedIdxByName[f.Name] = i
	}
	for i, sk := range sortKey {
		sortDirs[i] = sk.effectiveDirection()
		sortNames[i] = sk.Column
		allIdx, ok := colIdxByName[sk.Column]
		if !ok {
			return stats, false, nil
		}
		tIdx, ok := typedIdxByName[sk.Column]
		if !ok {
			return stats, false, nil
		}
		sortColIdxInAll[i] = allIdx
		sortColIdxInTyped[i] = tIdx
		sortFields[i] = typedFields[tIdx]
	}

	rowAssetIdx := make([]int, 0, expectedRowCols)
	for i, route := range colRoutes {
		if !route.isTyped {
			rowAssetIdx = append(rowAssetIdx, i)
		}
	}

	// --- Phase 1: Lightweight quantile sampling over SortKey columns only ---
	var splitters [][]globalSortKeyAtom
	if numBuckets > 1 {
		splitters, err = c.sampleGlobalSortSplitters(
			ctx, state, view, typedRefsByGen, typedFields, sortNames, sortFields, sortDirs, numBuckets, opts.ReadIntegrity, opts.GlobalSortMergeMemoryBudgetBytes,
		)
		if err != nil {
			return stats, true, err
		}
	}
	bucketCount := len(splitters) + 1

	// --- Phase 2: Parallel single-pass partition-and-spill ---
	spillParent := os.TempDir()
	if rootDir := c.db.ColumnAssetRootDir(); rootDir != "" {
		if parent := filepath.Dir(rootDir); parent != "" {
			if info, statErr := os.Stat(parent); statErr == nil && info.IsDir() {
				spillParent = parent
			}
		}
	}
	spillDir, err := os.MkdirTemp(spillParent, ".treedb-compact-spill-*")
	if err != nil {
		return stats, true, fmt.Errorf("collections: global sort-merge create spill dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(spillDir) }()

	writers := make([]*globalSortSpillBucketWriter, bucketCount)
	closeAllWriters := func() {
		for _, w := range writers {
			if w != nil {
				_ = w.close()
			}
		}
	}
	defer closeAllWriters()
	for b := 0; b < bucketCount; b++ {
		p := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d.spill", b))
		fh, err := os.Create(p)
		if err != nil {
			return stats, true, fmt.Errorf("collections: global sort-merge create spill file: %w", err)
		}
		writers[b] = &globalSortSpillBucketWriter{
			path: p,
			file: fh,
			bw:   bufio.NewWriterSize(fh, globalSortSpillBufBytes),
		}
	}

	physBytesRead, err := c.partitionInsertOnlyPartsToSpill(
		ctx,
		state,
		view,
		typedRefsByGen,
		colRoutes,
		expectedRowCols,
		typedFields,
		sortColIdxInTyped,
		sortDirs,
		splitters,
		writers,
		opts.ReadIntegrity,
		opts.GlobalSortMergeMemoryBudgetBytes,
	)
	if err != nil {
		return stats, true, err
	}
	for _, w := range writers {
		if err := w.close(); err != nil {
			return stats, true, fmt.Errorf("collections: global sort-merge flush spill file: %w", err)
		}
	}

	// --- Phase 3: Parallel bounded bucket sort-and-emit + atomic publish ---
	type wavePreparedItem struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		rows                int
		locator             columnPrimaryRowLocatorWaveWindow
	}
	type bucketPartResult struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		rows                int
		targetGen           uint64
		locator             columnPrimaryRowLocatorWaveWindow
		rangeCandidate      bool
		rangeValue          columnPrimaryRowLocatorRange
		firstKey            []byte
		lastKey             []byte
	}
	bucketResults := make([][]bucketPartResult, bucketCount)
	var waveItems []wavePreparedItem
	var waveLocators []columnPrimaryRowLocatorWaveWindow
	var mergedStableResources *rootpublication.StableResourceSet

	releaseWaveStable := func() {
		if mergedStableResources != nil {
			mergedStableResources.Release()
			mergedStableResources = nil
		}
		for i := range waveItems {
			if waveItems[i].prepared.stableResources != nil {
				waveItems[i].prepared.stableResources.Release()
				waveItems[i].prepared.stableResources = nil
			}
		}
		for b := range bucketResults {
			for i := range bucketResults[b] {
				if bucketResults[b][i].prepared.stableResources != nil {
					bucketResults[b][i].prepared.stableResources.Release()
					bucketResults[b][i].prepared.stableResources = nil
				}
			}
		}
	}
	cleanupWave := func(baseErr error) error {
		releaseWaveStable()
		var cleanupErrs []error
		if baseErr != nil {
			cleanupErrs = append(cleanupErrs, baseErr)
		}
		var legacyAssets []ColumnPreparedAsset
		var ownedTargets []unpublishedRebuildOwnedSegmentTarget
		for i := range waveItems {
			if !waveItems[i].prepared.stableResourcesRequired {
				if len(waveItems[i].prepared.Assets) > 0 {
					legacyAssets = append(legacyAssets, waveItems[i].prepared.Assets...)
				}
			} else if len(waveItems[i].ownedCleanupTargets) > 0 {
				ownedTargets = append(ownedTargets, waveItems[i].ownedCleanupTargets...)
			}
		}
		for b := range bucketResults {
			for i := range bucketResults[b] {
				if !bucketResults[b][i].prepared.stableResourcesRequired {
					if len(bucketResults[b][i].prepared.Assets) > 0 {
						legacyAssets = append(legacyAssets, bucketResults[b][i].prepared.Assets...)
					}
				} else if len(bucketResults[b][i].ownedCleanupTargets) > 0 {
					ownedTargets = append(ownedTargets, bucketResults[b][i].ownedCleanupTargets...)
				}
			}
		}
		if len(legacyAssets) > 0 {
			if cerr := cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), legacyAssets); cerr != nil {
				cleanupErrs = append(cleanupErrs, cerr)
			}
		}
		if len(ownedTargets) > 0 {
			if cerr := c.deleteUnpublishedCompactionOwnedSegments(ownedTargets); cerr != nil {
				cleanupErrs = append(cleanupErrs, cerr)
			}
		}
		return errors.Join(cleanupErrs...)
	}

	allGenSet := make(map[uint64]struct{}, len(gens))
	for _, g := range gens {
		allGenSet[g] = struct{}{}
	}
	omitPK := columnStoreOmitPrimaryKeyIndex(state.meta)
	allowRange := columnMetaAllowsRangeLocators(state.meta)
	locatorRootName := collectionColumnRowLocatorRootName(state.meta.Name)
	locatorRoots := state.catalog.rootStack(locatorRootName)

	splitThreshold := (targetRows * 3) / 2
	if splitThreshold < targetRows+1 {
		splitThreshold = targetRows + 1
	}

	nonEmptyBuckets := make([]int, 0, bucketCount)
	for b := 0; b < bucketCount; b++ {
		if writers[b].rows == 0 {
			_ = os.Remove(writers[b].path)
			continue
		}
		nonEmptyBuckets = append(nonEmptyBuckets, b)
	}
	if len(nonEmptyBuckets) == 0 {
		return stats, true, nil
	}

	bucketWorkers, perWorkerBudget := resolveGlobalSortMergeBucketWorkersAndBudget(opts.GlobalSortMergeMemoryBudgetBytes, len(nonEmptyBuckets))
	aggMaxWorkers := 0
	if bucketWorkers > 1 {
		aggMaxWorkers = runtime.GOMAXPROCS(0) / bucketWorkers
		if aggMaxWorkers < 1 {
			aggMaxWorkers = 1
		}
		// Schedule largest buckets first (LPT) so skewed buckets do not create
		// a single-core tail straggler; final assembly still flattens 0..bucketCount-1.
		sort.Slice(nonEmptyBuckets, func(i, j int) bool {
			bi, bj := nonEmptyBuckets[i], nonEmptyBuckets[j]
			if writers[bi].rows != writers[bj].rows {
				return writers[bi].rows > writers[bj].rows
			}
			return bi < bj
		})
	}

	var nextTargetGen atomic.Uint64
	nextTargetGen.Store(state.manifest.Generation)
	var locatorCheckMu sync.Mutex

	emitPartForBucket := func(workCtx context.Context, bucketIdx int) func(*compactBucketRowView) error {
		return func(rowView *compactBucketRowView) error {
			if err := workCtx.Err(); err != nil {
				return err
			}
			partRows := rowView.Len()
			if partRows == 0 {
				return nil
			}
			targetGen := nextTargetGen.Add(1)
			prepCfg := state.cfg.copy()
			prevIdentity := ColumnManifestIdentity{Generation: targetGen - 1}
			prepCfg.ActiveManifest = &prevIdentity
			allowCompactionZSTD := applyCompactionTypedColumnCompressionOverride(&prepCfg, opts.TypedColumnCompression)
			prepared, err := c.prepareColumnStoreCompactionAssetsFromCompactBucket(state, prepCfg, allowCompactionZSTD, aggMaxWorkers, rowView)
			if err != nil {
				return err
			}
			ownedTargets := collectUnpublishedRebuildOwnedSegmentTargets(c.db.ColumnAssetRootDir(), &prepared)
			// Attach prepared assets immediately so unified post-wave cleanup
			// releases stableResources and unlinks unpublished owned segments on
			// any downstream validation, locator, hook, or sibling-worker error.
			resIdx := len(bucketResults[bucketIdx])
			bucketResults[bucketIdx] = append(bucketResults[bucketIdx], bucketPartResult{
				prepared:            prepared,
				ownedCleanupTargets: ownedTargets,
				rows:                partRows,
				targetGen:           targetGen,
			})
			if prepared.stableResourcesRequired || prepared.stableResources != nil {
				if err := validateStableColumnResourcesMatchPrepared(prepared.Assets, prepared.stableResources); err != nil {
					return err
				}
			}

			if !omitPK {
				locatorDocs := make([]columnWriteDocument, partRows)
				for i := 0; i < partRows; i++ {
					locatorDocs[i].ID = bytes.Clone(rowView.bucket.idAt(rowView.rawRow(i)))
				}
				locWin := columnPrimaryRowLocatorWaveWindow{
					generation:        targetGen,
					appliedCommandLSN: state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
				}
				rangeCandidate := false
				var rangeVal columnPrimaryRowLocatorRange
				var firstKey, lastKey []byte
				if allowRange {
					winPlan := ColumnPublishPlan{
						Operation:             ColumnPublishOperationInsert,
						AppliedCommandLSN:     state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
						UpdatedActiveManifest: ColumnManifestIdentity{Generation: targetGen},
						Rows:                  partRows,
					}
					if r, fk, lk, ok := detectColumnPrimaryRowLocatorRange(winPlan, locatorDocs); ok {
						locatorCheckMu.Lock()
						canEmit, checkErr := columnPrimaryRowLocatorRangeCanEmit(state.snap, locatorRoots, fk, lk, allGenSet)
						locatorCheckMu.Unlock()
						if checkErr != nil {
							return checkErr
						}
						if canEmit {
							rangeCandidate = true
							rangeVal = r
							firstKey = bytes.Clone(fk)
							lastKey = bytes.Clone(lk)
							locatorDocs = nil
						}
					}
				}
				if !rangeCandidate {
					locWin.documents = locatorDocs
				}
				res := &bucketResults[bucketIdx][resIdx]
				res.locator = locWin
				res.rangeCandidate = rangeCandidate
				res.rangeValue = rangeVal
				res.firstKey = firstKey
				res.lastKey = lastKey
			}
			if err := runGlobalSortMergeBucketEmitTestHook(bucketIdx); err != nil {
				return err
			}
			return nil
		}
	}

	workCtx, cancelWork := context.WithCancel(ctx)
	var firstErrMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
		cancelWork()
	}

	if bucketWorkers == 1 {
		for _, b := range nonEmptyBuckets {
			if err := workCtx.Err(); err != nil {
				recordErr(err)
				break
			}
			w := writers[b]
			if err := processSpillBucketBounded(
				workCtx,
				w.path,
				spillDir,
				b,
				state.cfg.Columns,
				rowAssetIdx,
				sortColIdxInAll,
				sortDirs,
				targetRows,
				splitThreshold,
				perWorkerBudget,
				emitPartForBucket(workCtx, b),
			); err != nil {
				recordErr(err)
				break
			}
		}
	} else {
		var nextDispatch atomic.Int64
		var wg sync.WaitGroup
		wg.Add(bucketWorkers)
		for w := 0; w < bucketWorkers; w++ {
			go func() {
				defer wg.Done()
				for {
					if workCtx.Err() != nil {
						return
					}
					idx := int(nextDispatch.Add(1) - 1)
					if idx >= len(nonEmptyBuckets) {
						return
					}
					b := nonEmptyBuckets[idx]
					bw := writers[b]
					if err := processSpillBucketBounded(
						workCtx,
						bw.path,
						spillDir,
						b,
						state.cfg.Columns,
						rowAssetIdx,
						sortColIdxInAll,
						sortDirs,
						targetRows,
						splitThreshold,
						perWorkerBudget,
						emitPartForBucket(workCtx, b),
					); err != nil {
						recordErr(err)
						return
					}
				}
			}()
		}
		wg.Wait()
	}
	cancelWork()

	if firstErr != nil {
		return stats, true, cleanupWave(firstErr)
	}
	if err := ctx.Err(); err != nil {
		return stats, true, cleanupWave(err)
	}

	totalEmittedParts := 0
	for b := 0; b < bucketCount; b++ {
		totalEmittedParts += len(bucketResults[b])
	}
	if totalEmittedParts == 0 {
		return stats, true, nil
	}

	waveItems = make([]wavePreparedItem, 0, totalEmittedParts)
	if !omitPK {
		waveLocators = make([]columnPrimaryRowLocatorWaveWindow, 0, totalEmittedParts)
	}
	var maxTargetGen uint64
	for b := 0; b < bucketCount; b++ {
		for i := range bucketResults[b] {
			res := &bucketResults[b][i]
			if res.targetGen > maxTargetGen {
				maxTargetGen = res.targetGen
			}
			locWin := res.locator
			if !omitPK && res.rangeCandidate {
				if !columnPrimaryRowLocatorRangeOverlapsAny(res.firstKey, res.lastKey, waveLocators) {
					locWin.hasRange = true
					locWin.rangeValue = res.rangeValue
					locWin.firstKey = res.firstKey
					locWin.lastKey = res.lastKey
				} else {
					locWin.documents = expandColumnPrimaryRowLocatorRangeDocuments(res.rangeValue)
				}
			}
			// Transfer ownership of prepared assets & stableResources into
			// waveItems so cleanupWave never double-releases or duplicates.
			prepared := res.prepared
			ownedTargets := res.ownedCleanupTargets
			res.prepared = ColumnPublishPreparedAssets{}
			res.ownedCleanupTargets = nil
			waveItems = append(waveItems, wavePreparedItem{
				prepared:            prepared,
				ownedCleanupTargets: ownedTargets,
				rows:                res.rows,
				locator:             locWin,
			})
			if !omitPK {
				waveLocators = append(waveLocators, locWin)
			}
		}
	}
	bucketResults = nil
	writers = nil

	combinedPrepared := ColumnPublishPreparedAssets{}
	for i := range waveItems {
		combinedPrepared.RowCount += waveItems[i].prepared.RowCount
		combinedPrepared.Assets = append(combinedPrepared.Assets, waveItems[i].prepared.Assets...)
		if waveItems[i].prepared.stableResourcesRequired {
			combinedPrepared.stableResourcesRequired = true
		}
		if len(waveItems[i].prepared.ownedSegmentFileIDs) > 0 {
			if combinedPrepared.ownedSegmentFileIDs == nil {
				combinedPrepared.ownedSegmentFileIDs = make(map[uint32]struct{}, len(waveItems[i].prepared.ownedSegmentFileIDs))
			}
			for fid := range waveItems[i].prepared.ownedSegmentFileIDs {
				combinedPrepared.ownedSegmentFileIDs[fid] = struct{}{}
			}
		}
	}
	if err := runColumnStoreCompactionAfterPrepareHook(combinedPrepared); err != nil {
		return stats, true, cleanupWave(err)
	}

	var stableBuilder *rootpublication.StableResourceSetBuilder
	for i := range waveItems {
		res := waveItems[i].prepared.stableResources
		if res == nil {
			continue
		}
		if stableBuilder == nil {
			stableBuilder = rootpublication.NewStableResourceSetBuilder()
		}
		waveItems[i].prepared.stableResources = nil
		if err := stableBuilder.Merge(res); err != nil {
			res.Release()
			stableBuilder.Abandon()
			return stats, true, cleanupWave(err)
		}
	}
	if stableBuilder != nil {
		frozen, err := stableBuilder.Freeze()
		if err != nil {
			stableBuilder.Abandon()
			return stats, true, cleanupWave(err)
		}
		mergedStableResources = frozen
	}

	retainedRecords, supersededRefs, err := filterManifestRecordsExcludingGenerations(state.records, allGenSet, state.manifest.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	finalGen := maxTargetGen
	if finalGen == 0 {
		finalGen = state.manifest.Generation + uint64(len(waveItems))
	}
	manifest, err := encodeColumnManifestAtGeneration(ColumnPublishManifestEncodeInput{
		Collection:             state.meta.Name,
		ColumnStore:            state.cfg,
		Operation:              ColumnPublishOperationInsert,
		AppliedCommandLSN:      state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:        state.cfg.ActiveManifest,
		CurrentManifestRecords: retainedRecords,
		Prepared:               combinedPrepared,
	}, finalGen)
	if err != nil {
		return stats, true, cleanupWave(fmt.Errorf("collections: global sort-merge manifest encode failed: %w", err))
	}
	updatedMeta, err := columnStoreCompactionUpdatedMeta(state.meta, manifest.Identity)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	policy, err := columnStoreCompactionManifestRootStoragePolicy(state)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	identityRecord := encodeColumnManifestIdentityRecordArray(manifest.Identity)
	deltaIter := columnStoreCompactionManifestDeltaIterator(identityRecord, state.records, manifest.Records)
	durableRequirements, err := stableColumnManifestDurableRequirements(manifest.Records, manifest.Identity.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		_ = deltaIter.Close()
		return stats, true, cleanupWave(fmt.Errorf("collections: global sort-merge durable requirements: %w", err))
	}
	durableRequirements, _, err = c.unionTypedGraphBaseRequirements(durableRequirements, state.catalog.typedGraphBase)
	if err != nil {
		_ = deltaIter.Close()
		return stats, true, cleanupWave(err)
	}

	rootNames := []string{state.rootName}
	baseRootIDs := map[string]uint64{state.rootName: state.baseRoot}
	var locatorBaseRoot uint64
	var locatorPolicy backenddb.OrderedRootStoragePolicy
	var locatorIter iterator.UnsafeIterator
	var locatorTable memtable.Table
	if !omitPK {
		locatorBaseRoot = state.catalog.rootID(locatorRootName)
		locatorPolicy, err = collectionRootStoragePolicyForDB(c.db, state.meta, locatorRootName)
		if err != nil {
			_ = deltaIter.Close()
			return stats, true, cleanupWave(err)
		}
		locatorTable, err = buildColumnPrimaryRowLocatorTableForCompactionWave(waveLocators, columnPrimaryRowLocatorBuildOptions{
			snap:                  state.snap,
			roots:                 locatorRoots,
			allowRange:            allowRange,
			supersededGenerations: allGenSet,
		})
		if err != nil {
			_ = deltaIter.Close()
			return stats, true, cleanupWave(err)
		}
		locatorIter = locatorTable.NewIterator(nil, nil)
		rootNames = append(rootNames, locatorRootName)
		baseRootIDs[locatorRootName] = locatorBaseRoot
	}
	preflight := c.columnStoreCompactionRootDescriptorPreflight(state, rootNames, baseRootIDs)
	if err := ctx.Err(); err != nil {
		_ = deltaIter.Close()
		if locatorIter != nil {
			_ = locatorIter.Close()
		}
		return stats, true, cleanupWave(err)
	}
	publishResources := mergedStableResources
	mergedStableResources = nil
	orderedInputs := []backenddb.StorageMaintenanceRootDeltaPublishInput{{
		BaseRoot:                    state.baseRoot,
		Iter:                        deltaIter,
		StoragePolicy:               policy,
		DurableResources:            publishResources,
		DurableResourceRequirements: durableRequirements,
	}}
	if locatorIter != nil {
		orderedInputs = append(orderedInputs, backenddb.StorageMaintenanceRootDeltaPublishInput{
			BaseRoot:      locatorBaseRoot,
			Iter:          locatorIter,
			StoragePolicy: locatorPolicy,
		})
	}
	newSystemRoot, rootIDs, err := runTypedStorageCompactionPublish(
		func() {
			if publishResources != nil {
				publishResources.Release()
				publishResources = nil
			}
			_ = deltaIter.Close()
			if locatorIter != nil {
				_ = locatorIter.Close()
			}
		},
		func() (uint64, []uint64, error) {
			return c.db.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
				storagemaintenance.ColumnAssetRewritePlan(),
				orderedInputs,
				preflight,
				func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
					return c.buildColumnAssetRewriteSystemDeltaIteratorForMeta(state.meta, updatedMeta, state.baseCommitSeq, state.baseSystemRoot, rootNames, baseRootIDs, rootIDs)
				},
			)
		},
	)
	if closeStatePtr != nil && *closeStatePtr != nil {
		(*closeStatePtr)()
		*closeStatePtr = nil
	}
	if err != nil {
		if columnAssetRewritePublishFailedBeforeApply(err) {
			return stats, true, cleanupWave(err)
		}
		return stats, true, err
	}
	if len(rootIDs) != len(rootNames) || rootIDs[0] == 0 {
		return stats, true, unexpectedOrderedRootCountError(state.meta.Name, len(rootNames), len(rootIDs))
	}

	stats.PhysicalBytesRead = physBytesRead
	stats.RowsScanned = totalRows
	stats.RowsCompacted = combinedPrepared.RowCount
	stats.Compacted = true
	stats.Commits = 1
	stats.NewGeneration = manifest.Identity.Generation
	stats.ManifestRoot = rootIDs[0]
	stats.SystemRoot = newSystemRoot
	stats.ManifestRecordsAfter = len(manifest.Records)
	stats.PartsAfter = len(waveItems)
	stats.MutationPartsAfter = 0
	stats.AssetsPublished = len(combinedPrepared.Assets)
	stats.AggregateMetadataPublished = columnStoreCompactionAggregateMetadataAssets(combinedPrepared.Assets)
	stats.PublishedRefs = columnStoreCompactionPreparedRefs(combinedPrepared.Assets)
	stats.SupersededRefs = supersededRefs
	nextCatalog := cloneCatalogWithRootUpdates(state.catalog, updatedMeta, rootNames, rootIDs)
	c.setMeta(updatedMeta)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
	c.invalidateTypedGraphPublication()
	return stats, true, nil
}

func (c *Collection) sampleGlobalSortSplitters(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	allTypedFields []TypedStorageField,
	sortNames []string,
	sortFields []TypedStorageField,
	sortDirs []ColumnSortDirection,
	numBuckets int,
	readIntegrity ColumnAssetReadIntegrity,
	explicitMemBudget int64,
) ([][]globalSortKeyAtom, error) {
	if numBuckets <= 1 || len(view.AssetRefs) == 0 {
		return nil, nil
	}
	numParts := len(view.AssetRefs)
	samplesPerPart := (numBuckets*32 + numParts - 1) / numParts
	if samplesPerPart < 16 {
		samplesPerPart = 16
	}
	maxPerPart := globalSortMaxSamplesTotal / numParts
	if maxPerPart < 4 {
		maxPerPart = 4
	}
	if samplesPerPart > maxPerPart {
		samplesPerPart = maxPerPart
	}
	if samplesPerPart > 2048 {
		samplesPerPart = 2048
	}

	dictModes := make(map[string]typedColumnAdapterDictionaryMode, len(sortFields))
	for i, f := range sortFields {
		if f.ValueType == ColumnStoreValueString {
			dictModes[sortNames[i]] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
		}
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:          allTypedFields,
		SchemaVersion:   uint32(state.cfg.SchemaHash),
		DictionaryModes: dictModes,
	}

	workers := resolveGlobalSortScatterWorkers(explicitMemBudget, numParts)

	perWorkerSamples := make([][][]globalSortKeyAtom, workers)
	var nextIdx atomic.Int64
	var errMu sync.Mutex
	var firstErr error
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	setErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			rc.operationLocal = c.nativeOperationLocalReads
			rc.returnViews = true
			defer func() { _ = rc.close() }()

			var rawScratch []byte
			scanDst := make(map[string][]int64, len(sortNames))
			var scanColNames []string
			batch := ProjectedColumnBatch{
				Columns: make([]ProjectedColumnSlice, len(sortNames)),
			}
			var localSamples [][]globalSortKeyAtom

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= numParts {
					break
				}
				physical := view.AssetRefs[idx]
				if physical.Reason == ColumnPublishOperationDelete {
					continue
				}
				typedRef, ok := typedRefsByGen[physical.Ref.Generation]
				if !ok {
					setErr(fmt.Errorf("collections: global sort-merge missing typed_column_part for generation=%d", physical.Ref.Generation))
					return
				}
				raw, err := rc.read(typedRef.Ref, rawScratch)
				if err != nil {
					setErr(err)
					return
				}
				rawScratch = raw

				part, rowCount, _, err := typedColumnAdapterParseProjectedPartWithLocators(adapterOpts, raw, false)
				if err != nil {
					setErr(err)
					return
				}
				if rowCount == 0 {
					continue
				}
				batch.Rows = rowCount
				if _, _, err := typedColumnAdapterDecodeProjectedBatchWithMask(part, sortNames, sortFields, scanDst, &scanColNames, nil, &batch); err != nil {
					setErr(err)
					return
				}
				take := samplesPerPart
				if take > rowCount {
					take = rowCount
				}
				numSortCols := len(sortNames)
				atomSlab := make([]globalSortKeyAtom, take*numSortCols)
				for s := 0; s < take; s++ {
					var r int
					if take == 1 {
						r = 0
					} else {
						r = (s * (rowCount - 1)) / (take - 1)
					}
					off := s * numSortCols
					tup := atomSlab[off : off+numSortCols : off+numSortCols]
					for ci := range sortNames {
						atom, aErr := globalSortAtomFromProjectedSlice(&batch.Columns[ci], r)
						if aErr != nil {
							setErr(aErr)
							return
						}
						tup[ci] = atom
					}
					localSamples = append(localSamples, tup)
				}
			}
			perWorkerSamples[workerID] = localSamples
		}(w)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	totalSamples := 0
	for _, ls := range perWorkerSamples {
		totalSamples += len(ls)
	}
	if totalSamples < numBuckets {
		return nil, nil
	}
	samples := make([][]globalSortKeyAtom, 0, totalSamples)
	for _, ls := range perWorkerSamples {
		samples = append(samples, ls...)
	}
	sort.Slice(samples, func(i, j int) bool {
		return compareGlobalSortKey(samples[i], samples[j], sortDirs) < 0
	})

	splitters := make([][]globalSortKeyAtom, 0, numBuckets-1)
	for b := 1; b < numBuckets; b++ {
		idx := (b * len(samples)) / numBuckets
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		cand := samples[idx]
		if len(splitters) == 0 || compareGlobalSortKey(splitters[len(splitters)-1], cand, sortDirs) < 0 {
			splitters = append(splitters, cand)
		}
	}
	return splitters, nil
}

func (c *Collection) partitionInsertOnlyPartsToSpill(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	colRoutes []insertOnlyColumnRoute,
	expectedRowCols int,
	typedFields []TypedStorageField,
	sortColIdxInTyped []int,
	sortDirs []ColumnSortDirection,
	splitters [][]globalSortKeyAtom,
	writers []*globalSortSpillBucketWriter,
	readIntegrity ColumnAssetReadIntegrity,
	explicitMemBudget int64,
) (int64, error) {
	numParts := len(view.AssetRefs)
	bucketCount := len(writers)
	typedDictModes := typedColumnValuesByCodeDictionaryModes(typedFields)

	workers := resolveGlobalSortScatterWorkers(explicitMemBudget, numParts)

	var nextIdx atomic.Int64
	var totalBytes atomic.Int64
	var errMu sync.Mutex
	var firstErr error
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	setErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			readCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = readCache.close() }()

			typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			typedReadCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = typedReadCache.close() }()

			typedCache := typedColumnPartReconstructionCache{
				ReadCache:  &typedReadCache,
				Refs:       typedRefsByGen,
				RefsLoaded: true,
			}

			var rawScratch []byte
			var compactPart typedColumnCompactPart
			defer compactPart.resetRefs()
			perBucketRefs := make([][]spillRowRef, bucketCount)
			keyBuf := make([]globalSortKeyAtom, len(sortColIdxInTyped))
			var chunkRaw []byte
			var chunkComp []byte
			var encodeScratch globalSortSpillEncodeScratch
			var rowIDsBuf [][]byte
			var idArenaBuf []byte

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= numParts {
					return
				}
				assetRef := view.AssetRefs[idx]
				if assetRef.Reason == ColumnPublishOperationDelete {
					continue
				}
				ref := assetRef.Ref

				var rowIDs [][]byte
				var rowAssetVals [][]columnDeclaredValue
				var physBytes int64
				var rowCount int

				// Fast path for encoded-ID physical assets with zero inline row columns.
				usedFastIDs := false
				if expectedRowCols == 0 && view.Config.Enabled && view.Config.ActiveManifest != nil {
					raw, err := readCache.read(ref, rawScratch)
					if err != nil {
						setErr(fmt.Errorf("collections: global sort-merge read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
						return
					}
					rawScratch = raw
					physBytes = int64(len(raw))
					meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, assetRef.Reason)
					if err != nil {
						setErr(fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
						return
					}
					if ok {
						if meta.RowCount > 0 && meta.Operation == ColumnPublishOperationDelete {
							setErr(errors.New("collections: unexpected delete row during global sort-merge"))
							return
						}
						rowCount = meta.RowCount
						if rowCount > 0 {
							if cap(rowIDsBuf) < rowCount {
								rowIDsBuf = make([][]byte, rowCount)
							} else {
								rowIDsBuf = rowIDsBuf[:rowCount]
							}
							rowIDs = rowIDsBuf
							if meta.IsDenseIDRange {
								need := rowCount * 8
								if cap(idArenaBuf) < need {
									idArenaBuf = make([]byte, need)
								} else {
									idArenaBuf = idArenaBuf[:need]
								}
								idArena := idArenaBuf
								baseID := meta.BaseID
								for i := 0; i < rowCount; i++ {
									off := i * 8
									binary.BigEndian.PutUint64(idArena[off:off+8], baseID+uint64(i))
									rowIDs[i] = idArena[off : off+8 : off+8]
								}
							} else if meta.IsFixedIDBlocksZSTD {
								idWidth := meta.IDWidth
								idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(workCtx, raw, meta.FixedIDBlocks)
								if err != nil {
									if workCtx.Err() != nil {
										return
									}
									setErr(fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
									return
								}
								for i := 0; i < rowCount; i++ {
									off := i * idWidth
									rowIDs[i] = idArena[off : off+idWidth : off+idWidth]
								}
							} else {
								idWidth := meta.IDWidth
								need := rowCount * idWidth
								if cap(idArenaBuf) < need {
									idArenaBuf = make([]byte, need)
								} else {
									idArenaBuf = idArenaBuf[:need]
								}
								idArena := idArenaBuf
								copy(idArena, meta.FixedIDBytes)
								for i := 0; i < rowCount; i++ {
									off := i * idWidth
									rowIDs[i] = idArena[off : off+idWidth : off+idWidth]
								}
							}
						}
						usedFastIDs = true
					}
				}
				if !usedFastIDs {
					subView := view
					subView.AssetRefs = view.AssetRefs[idx : idx+1]
					var genTyped []columnManifestAssetRefForScan
					if tref, ok := typedRefsByGen[ref.Generation]; ok {
						genTyped = []columnManifestAssetRefForScan{tref}
					}
					subView.TypedColumnPartRefs = genTyped
					var idArena []byte
					diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
						ReadIntegrity: readIntegrity,
						ReadCache:     &readCache,
						ShouldCancel:  func() bool { return workCtx.Err() != nil },
						Visitor: func(row columnPhysicalScanRowView) error {
							if row.Operation == ColumnPublishOperationDelete {
								return errors.New("collections: unexpected delete row during global sort-merge")
							}
							if len(row.Values) != expectedRowCols {
								return fmt.Errorf("collections: global sort-merge row values=%d want %d", len(row.Values), expectedRowCols)
							}
							start := len(idArena)
							idArena = append(idArena, row.ID...)
							rowIDs = append(rowIDs, idArena[start:len(idArena):len(idArena)])
							if expectedRowCols > 0 {
								cloned := make([]columnDeclaredValue, expectedRowCols)
								for ci := range cloned {
									cloneColumnDeclaredValueInto(&cloned[ci], row.Values[ci])
								}
								rowAssetVals = append(rowAssetVals, cloned)
							}
							return nil
						},
					})
					if err != nil {
						setErr(err)
						return
					}
					physBytes = diag.PhysicalBytesScanned
					rowCount = len(rowIDs)
				}
				totalBytes.Add(physBytes)
				if rowCount == 0 {
					continue
				}

				if err := c.loadInsertOnlyTypedCompactPart(state, ref.Generation, typedFields, typedDictModes, &typedCache, &compactPart); err != nil {
					setErr(err)
					return
				}
				if rowCount > compactPart.rows {
					compactPart.resetRefs()
					setErr(fmt.Errorf("collections: global sort-merge row_count=%d > typed_column_part rows=%d", rowCount, compactPart.rows))
					return
				}

				for b := range perBucketRefs {
					perBucketRefs[b] = perBucketRefs[b][:0]
				}
				if len(splitters) == 0 {
					if !compactPart.hasRowByPrimaryID {
						refs0 := slices.Grow(perBucketRefs[0], rowCount)
						for physRow := 0; physRow < rowCount; physRow++ {
							refs0 = append(refs0, spillRowRef{physRow: physRow, partRow: physRow})
						}
						perBucketRefs[0] = refs0
					} else {
						refs0 := slices.Grow(perBucketRefs[0], rowCount)
						for physRow := 0; physRow < rowCount; physRow++ {
							partRow, err := compactPart.resolveRow(physRow)
							if err != nil {
								compactPart.resetRefs()
								setErr(err)
								return
							}
							refs0 = append(refs0, spillRowRef{physRow: physRow, partRow: partRow})
						}
						perBucketRefs[0] = refs0
					}
				} else {
					identityRows := !compactPart.hasRowByPrimaryID
					for physRow := 0; physRow < rowCount; physRow++ {
						partRow := physRow
						if !identityRows {
							var err error
							partRow, err = compactPart.resolveRow(physRow)
							if err != nil {
								compactPart.resetRefs()
								setErr(err)
								return
							}
						}
						for si, tIdx := range sortColIdxInTyped {
							atom, aErr := globalSortAtomFromCompactCol(&compactPart, tIdx, partRow)
							if aErr != nil {
								compactPart.resetRefs()
								setErr(aErr)
								return
							}
							keyBuf[si] = atom
						}
						b := findGlobalSortBucket(splitters, sortDirs, keyBuf)
						perBucketRefs[b] = append(perBucketRefs[b], spillRowRef{physRow: physRow, partRow: partRow})
					}
				}

				for b, refs := range perBucketRefs {
					if len(refs) == 0 {
						continue
					}
					chunkRaw, err = encodeGlobalSortSpillChunk(chunkRaw, state.cfg.Columns, colRoutes, rowIDs, rowAssetVals, &compactPart, refs, &encodeScratch)
					if err != nil {
						compactPart.resetRefs()
						setErr(err)
						return
					}
					maxComp := s2.MaxEncodedLen(len(chunkRaw))
					if cap(chunkComp) < maxComp {
						chunkComp = make([]byte, maxComp)
					}
					comp := s2.Encode(chunkComp[:maxComp], chunkRaw)
					if err := writers[b].appendCompressed(comp, len(refs)); err != nil {
						compactPart.resetRefs()
						setErr(err)
						return
					}
				}
				compactPart.resetRefs()
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return totalBytes.Load(), firstErr
	}
	return totalBytes.Load(), ctx.Err()
}
