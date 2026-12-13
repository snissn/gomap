package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/zeebo/xxh3"
)

var (
	errRadixFallback          = errors.New("query: radix groupby fallback")
	errRadixPartitionTooLarge = errors.New("query: radix partition exceeds memory budget")
)

type radixKeyShape uint8

const (
	radixShapeInt64 radixKeyShape = iota + 1
	radixShapeInt64Pair
	radixShapeString
	radixShapeInt64String
	radixShapeInt64Int64String
)

type radixIntKeySource struct {
	colSlot      int
	isExtract    bool
	extractField extractFieldKind
	isStrExtract bool // true if source column is string (e.g. ClickBench EventTime)
}

type radixAggInput struct {
	colSlot int
	isFloat bool
	needVal bool // false when column is only referenced by COUNT(col)
	valPos  int  // index in packed 8-byte value slots (-1 when !needVal)
}

type radixAggSpec struct {
	op        AggOp
	colSlot   int
	inputIdx  int    // index into plan.aggInputs (-1 for AggCountStar)
	valPos    int    // direct index into packed 8-byte value slots (-1 when not needed)
	nullBit   uint64 // precomputed 1 << (aggNullBase + inputIdx)
	isFloat   bool
	wireBytes int // bytes in dictPreAggStrAggs wire encoding (8, 16, or 24)
}

type radixGroupByPlan struct {
	shape               radixKeyShape
	numIntKeys          int
	hasStrKey           bool
	intKeys             [2]radixIntKeySource
	strKeySlot          int
	origKeyRole         []uint8 // 0=int0, 1=int1, 2=str; length == len(cp.groupKeys)
	aggs                []radixAggSpec
	aggInputs           []radixAggInput
	countStarOnly       bool
	dictPreAggStr       bool   // single string key + COUNT(*)-only: per-part O(dictLen) pre-agg
	dictPreAggStrAggs   bool   // single string key + general aggs: per-part O(dictLen) pre-agg
	dictPreAggStrNoAgg  bool   // single string key + 0 aggs: per-part O(dictLen) dedup
	supportsLocalPreAgg bool   // Int64 / Int64Pair / Int64String / Int64Int64String adaptive local pre-agg
	preAggBit           uint64 // bit in byte 0 of nullMask marking a pre-aggregated tuple
	preAggFixedBytes    int    // fixed header bytes of a pre-aggregated tuple (before variable string)
	aggWireBytes        int    // total wire bytes for agg states when pre-aggregating general aggs
	nullMaskBytes       int    // 1, 4, or 8 bytes
	aggNullBase         uint   // first bit index in nullMask for aggInputs
	valInputCount       int
	fixedBytes          int // bytes before variable string payload (includes strLen4 if hasStrKey)
}

func isRadixIntColumnType(vt collections.ColumnStoreValueType) bool {
	switch vt {
	case collections.ColumnStoreValueInt8,
		collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueInt32,
		collections.ColumnStoreValueInt64,
		collections.ColumnStoreValueUint8,
		collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint32,
		collections.ColumnStoreValueUint64:
		return true
	default:
		return false
	}
}

func isRadixFloatColumnType(vt collections.ColumnStoreValueType) bool {
	return vt == collections.ColumnStoreValueDouble || vt == collections.ColumnStoreValueFloat32
}

// isRadixIntOnlyExtractField reports whether field always yields KindInt64 (or NULL)
// under CompiledExpr.evalExtract (excluding Julian/Milliseconds/Epoch which can yield Float64).
func isRadixIntOnlyExtractField(f extractFieldKind) bool {
	switch f {
	case extractFieldYear,
		extractFieldMonth,
		extractFieldDay,
		extractFieldHour,
		extractFieldMinute,
		extractFieldSecond,
		extractFieldDOW,
		extractFieldDOY,
		extractFieldMillennium,
		extractFieldCentury,
		extractFieldDecade,
		extractFieldISOYear,
		extractFieldISODOW,
		extractFieldQuarter,
		extractFieldWeek,
		extractFieldMicroseconds,
		extractFieldTimezone,
		extractFieldTimezoneHour,
		extractFieldTimezoneMinute:
		return true
	default:
		return false
	}
}

func (cp *CompiledPlan) compileRadixGroupByPlan() (*radixGroupByPlan, bool) {
	if hooks := radixTestHooks.Load(); hooks != nil && hooks.forceDisable {
		return nil, false
	}
	if !cp.hasGroupBy || cp.col == nil || len(cp.columnarFields) == 0 {
		return nil, false
	}
	numKeys := len(cp.groupKeys)
	if numKeys < 1 || numKeys > 3 {
		return nil, false
	}

	layout, err := collections.ResolveTypedStorageLayout(cp.col.Meta())
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 {
		return nil, false
	}
	fieldByPath := make(map[string]collections.TypedStorageField, len(layout.Fields))
	for _, f := range layout.Fields {
		key := f.Path
		if key == "" {
			key = f.Name
		}
		if key != "" {
			fieldByPath[key] = f
		}
	}
	nCols := len(cp.columnarFields)
	colTypes := make([]collections.ColumnStoreValueType, nCols)
	colValid := make([]bool, nCols)
	for slot := 0; slot < nCols; slot++ {
		f, ok := fieldByPath[cp.columnarFields[slot]]
		if ok && f.Owner == collections.TypedStorageOwnerColumnPart {
			colTypes[slot] = f.ValueType
			colValid[slot] = true
		}
	}

	// Validate optional PreProject entries: only allow safe direct field-refs or
	// supported EXTRACT expressions so we never bypass side-effecting/erroring
	// PreProject expressions.
	var preProjBySlot map[int]*CompiledExpr
	if len(cp.preProject) > 0 {
		preProjBySlot = make(map[int]*CompiledExpr, len(cp.preProject))
		for _, pp := range cp.preProject {
			if pp.expr == nil {
				return nil, false
			}
			if pp.expr.kind == ExprFieldRef && pp.expr.slotIdx >= 0 && pp.expr.slotIdx < nCols && len(pp.expr.subPath) == 0 && colValid[pp.expr.slotIdx] {
				preProjBySlot[pp.slotIdx] = pp.expr
				continue
			}
			if _, ok := matchRadixExtractIntExpr(pp.expr, nCols, colValid, colTypes); ok {
				preProjBySlot[pp.slotIdx] = pp.expr
				continue
			}
			return nil, false
		}
	}

	plan := &radixGroupByPlan{
		strKeySlot:  -1,
		origKeyRole: make([]uint8, numKeys),
	}

	for i, gk := range cp.groupKeys {
		ke := gk.expr
		if ke == nil {
			return nil, false
		}
		if ke.kind == ExprFieldRef && len(ke.subPath) == 0 && preProjBySlot != nil {
			if ppExpr, ok := preProjBySlot[ke.slotIdx]; ok {
				ke = ppExpr
			}
		}
		if ke.kind == ExprFieldRef && ke.slotIdx >= 0 && ke.slotIdx < nCols && len(ke.subPath) == 0 && colValid[ke.slotIdx] {
			vt := colTypes[ke.slotIdx]
			if isRadixIntColumnType(vt) {
				if plan.numIntKeys >= 2 {
					return nil, false
				}
				idx := plan.numIntKeys
				plan.intKeys[idx] = radixIntKeySource{colSlot: ke.slotIdx}
				plan.origKeyRole[i] = uint8(idx)
				plan.numIntKeys++
				continue
			}
			if vt == collections.ColumnStoreValueString {
				if plan.hasStrKey {
					return nil, false
				}
				plan.hasStrKey = true
				plan.strKeySlot = ke.slotIdx
				plan.origKeyRole[i] = 2
				continue
			}
			return nil, false
		}
		if ext, ok := matchRadixExtractIntExpr(ke, nCols, colValid, colTypes); ok {
			if plan.numIntKeys >= 2 {
				return nil, false
			}
			idx := plan.numIntKeys
			plan.intKeys[idx] = ext
			plan.origKeyRole[i] = uint8(idx)
			plan.numIntKeys++
			continue
		}
		return nil, false
	}

	switch {
	case plan.numIntKeys == 1 && !plan.hasStrKey:
		plan.shape = radixShapeInt64
	case plan.numIntKeys == 2 && !plan.hasStrKey:
		plan.shape = radixShapeInt64Pair
	case plan.numIntKeys == 0 && plan.hasStrKey:
		plan.shape = radixShapeString
	case plan.numIntKeys == 1 && plan.hasStrKey:
		plan.shape = radixShapeInt64String
	case plan.numIntKeys == 2 && plan.hasStrKey:
		plan.shape = radixShapeInt64Int64String
	default:
		return nil, false
	}

	// Classify aggregates and deduplicate aggregate input columns.
	plan.aggs = make([]radixAggSpec, len(cp.groupAggs))
	inputBySlot := make(map[int]int, len(cp.groupAggs))
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			plan.aggs[i] = radixAggSpec{op: AggCountStar, colSlot: -1, inputIdx: -1}
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			ae := a.expr
			if ae == nil {
				return nil, false
			}
			if ae.kind == ExprFieldRef && len(ae.subPath) == 0 && preProjBySlot != nil {
				if ppExpr, ok := preProjBySlot[ae.slotIdx]; ok {
					ae = ppExpr
				}
			}
			if ae.kind != ExprFieldRef || ae.slotIdx < 0 || ae.slotIdx >= nCols || len(ae.subPath) != 0 || !colValid[ae.slotIdx] {
				return nil, false
			}
			slot := ae.slotIdx
			vt := colTypes[slot]
			var isFloat bool
			needVal := a.op != AggCount
			if needVal {
				if isRadixIntColumnType(vt) {
					isFloat = false
				} else if isRadixFloatColumnType(vt) {
					isFloat = true
				} else {
					return nil, false
				}
			} else {
				isFloat = isRadixFloatColumnType(vt)
			}
			inpIdx, exists := inputBySlot[slot]
			if !exists {
				inpIdx = len(plan.aggInputs)
				inputBySlot[slot] = inpIdx
				plan.aggInputs = append(plan.aggInputs, radixAggInput{
					colSlot: slot,
					isFloat: isFloat,
					needVal: needVal,
					valPos:  -1,
				})
			} else if needVal {
				plan.aggInputs[inpIdx].needVal = true
				plan.aggInputs[inpIdx].isFloat = isFloat
			}
			plan.aggs[i] = radixAggSpec{
				op:       a.op,
				colSlot:  slot,
				inputIdx: inpIdx,
				isFloat:  isFloat,
			}
		default:
			return nil, false
		}
	}

	for i := range plan.aggInputs {
		if plan.aggInputs[i].needVal {
			plan.aggInputs[i].valPos = plan.valInputCount
			plan.valInputCount++
		}
	}

	plan.countStarOnly = len(plan.aggs) == 1 && plan.aggs[0].op == AggCountStar
	plan.dictPreAggStr = plan.shape == radixShapeString && plan.countStarOnly
	plan.dictPreAggStrAggs = plan.shape == radixShapeString && !plan.countStarOnly && len(plan.aggs) > 0
	plan.dictPreAggStrNoAgg = plan.shape == radixShapeString && len(plan.aggs) == 0
	plan.supportsLocalPreAgg = plan.shape == radixShapeInt64 ||
		plan.shape == radixShapeInt64Pair ||
		plan.shape == radixShapeInt64String ||
		plan.shape == radixShapeInt64Int64String

	keyNullBits := plan.numIntKeys
	if plan.hasStrKey {
		keyNullBits++
	}
	if plan.supportsLocalPreAgg {
		plan.preAggBit = uint64(1) << uint(keyNullBits)
		plan.aggNullBase = uint(keyNullBits + 1)
	} else {
		plan.aggNullBase = uint(keyNullBits)
	}
	totalNullBits := int(plan.aggNullBase) + len(plan.aggInputs)
	switch {
	case totalNullBits <= 8:
		plan.nullMaskBytes = 1
	case totalNullBits <= 32:
		plan.nullMaskBytes = 4
	case totalNullBits <= 64:
		plan.nullMaskBytes = 8
	default:
		return nil, false
	}

	// Populate per-agg precomputed valPos, nullBit, and wireBytes.
	for i := range plan.aggs {
		spec := &plan.aggs[i]
		spec.valPos = -1
		if spec.inputIdx >= 0 {
			spec.valPos = plan.aggInputs[spec.inputIdx].valPos
			spec.nullBit = uint64(1) << (plan.aggNullBase + uint(spec.inputIdx))
		}
		switch spec.op {
		case AggCountStar, AggCount:
			spec.wireBytes = 8
		case AggSum, AggAvg:
			if spec.isFloat {
				spec.wireBytes = 16
			} else {
				spec.wireBytes = 24
			}
		case AggMin, AggMax:
			spec.wireBytes = 16
		}
		plan.aggWireBytes += spec.wireBytes
	}

	var fixed int
	switch {
	case plan.dictPreAggStr:
		fixed = plan.nullMaskBytes + 8 + 4 // mask + int64 count + uint32 strLen
	case plan.dictPreAggStrAggs:
		fixed = 1 + plan.aggWireBytes + 4 // 1B key isNull + agg states + uint32 strLen
	case plan.dictPreAggStrNoAgg:
		fixed = 1 + 4 // 1B key isNull + uint32 strLen
	default:
		fixed = plan.nullMaskBytes + plan.numIntKeys*8 + plan.valInputCount*8
		if plan.hasStrKey {
			fixed += 4 // uint32 string length prefix
		}
	}
	plan.fixedBytes = fixed
	if plan.supportsLocalPreAgg {
		preFixed := plan.nullMaskBytes + plan.numIntKeys*8
		if plan.countStarOnly {
			preFixed += 8 // int64 count
		} else if len(plan.aggs) > 0 {
			preFixed += plan.aggWireBytes
		}
		if plan.hasStrKey {
			preFixed += 4 // uint32 string length prefix
		}
		plan.preAggFixedBytes = preFixed
	}
	return plan, true
}

func matchRadixExtractIntExpr(
	ce *CompiledExpr,
	nCols int,
	colValid []bool,
	colTypes []collections.ColumnStoreValueType,
) (radixIntKeySource, bool) {
	if ce == nil || ce.kind != ExprFunc || ce.fn != fnExtract || len(ce.args) != 2 {
		return radixIntKeySource{}, false
	}
	if !isRadixIntOnlyExtractField(ce.extractField) {
		return radixIntKeySource{}, false
	}
	arg := ce.args[1]
	if arg == nil || arg.kind != ExprFieldRef || arg.slotIdx < 0 || arg.slotIdx >= nCols || len(arg.subPath) != 0 || !colValid[arg.slotIdx] {
		return radixIntKeySource{}, false
	}
	vt := colTypes[arg.slotIdx]
	if vt == collections.ColumnStoreValueString {
		return radixIntKeySource{
			colSlot:      arg.slotIdx,
			isExtract:    true,
			extractField: ce.extractField,
			isStrExtract: true,
		}, true
	}
	if isRadixIntColumnType(vt) {
		return radixIntKeySource{
			colSlot:      arg.slotIdx,
			isExtract:    true,
			extractField: ce.extractField,
			isStrExtract: false,
		}, true
	}
	return radixIntKeySource{}, false
}

// evalRadixExtractBytes mirrors CompiledExpr.evalExtract for string/bytes
// inputs on integer-only extract fields.
func evalRadixExtractBytes(field extractFieldKind, b []byte) (int64, bool) {
	if y, mo, d, h, mi, s, _, ok := parseASCIIDateTimePrefix(b); ok {
		switch field {
		case extractFieldYear:
			return int64(y), false
		case extractFieldMonth:
			return int64(mo), false
		case extractFieldDay:
			return int64(d), false
		case extractFieldHour:
			return int64(h), false
		case extractFieldMinute:
			return int64(mi), false
		case extractFieldSecond:
			return int64(s), false
		default:
			if len(b) == 19 {
				v := extractFromTime(field, time.Date(y, time.Month(mo), d, h, mi, s, 0, time.UTC))
				if v.Kind == KindInt64 {
					return v.I64, false
				}
				return 0, true
			}
		}
	} else if y, mo, d, ok := parseASCIIDate(b); ok {
		switch field {
		case extractFieldYear:
			return int64(y), false
		case extractFieldMonth:
			return int64(mo), false
		case extractFieldDay:
			return int64(d), false
		case extractFieldHour, extractFieldMinute, extractFieldSecond:
			return 0, false
		default:
			v := extractFromTime(field, time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC))
			if v.Kind == KindInt64 {
				return v.I64, false
			}
			return 0, true
		}
	}
	t, ok := parseTimestampValueW6(StringBytesValue(b))
	if !ok {
		return 0, true
	}
	v := extractFromTime(field, t)
	if v.Kind == KindInt64 {
		return v.I64, false
	}
	return 0, true
}

func evalRadixExtractInt64(field extractFieldKind, sec int64) (int64, bool) {
	v := extractFromTime(field, time.Unix(sec, 0).UTC())
	if v.Kind == KindInt64 {
		return v.I64, false
	}
	return 0, true
}

// ---------------------------------------------------------------------------
// Hashing helpers (top bits select partition; low bits select hash-table slot)
// ---------------------------------------------------------------------------

func radixHashInt64(k int64, isNull bool, seed uint64) uint64 {
	if isNull {
		return fmix64(0x9e3779b97f4a7c15 ^ seed)
	}
	return fmix64(uint64(k) ^ seed)
}

func radixHashInt64Pair(k0, k1 int64, keyNullMask uint8, seed uint64) uint64 {
	h := pairHash(k0, k1)
	if keyNullMask != 0 {
		h ^= fmix64(uint64(keyNullMask) * 0x517cc1b727220a95)
	}
	if seed != 0 {
		h = fmix64(h ^ seed)
	}
	return h
}

func radixHashString(s []byte, isNull bool, seed uint64) uint64 {
	if isNull {
		return fmix64(0xbf58476d1ce4e5b9 ^ seed)
	}
	if seed == 0 {
		return xxh3.Hash(s)
	}
	return xxh3.HashSeed(s, seed)
}

func radixHashInt64String(k0 int64, s []byte, keyNullMask uint8, seed uint64) uint64 {
	sSeed := fmix64(uint64(k0)^seed) ^ uint64(keyNullMask)*0x9e3779b97f4a7c15
	if keyNullMask&2 != 0 {
		return fmix64(sSeed ^ 0xbf58476d1ce4e5b9)
	}
	return xxh3.HashSeed(s, sSeed)
}

func radixHashInt64Int64String(k0, k1 int64, s []byte, keyNullMask uint8, seed uint64) uint64 {
	base := pairHash(k0, k1) ^ uint64(keyNullMask)*0x9e3779b97f4a7c15
	if seed != 0 {
		base = fmix64(base ^ seed)
	}
	if keyNullMask&4 != 0 {
		return fmix64(base ^ 0xbf58476d1ce4e5b9)
	}
	return xxh3.HashSeed(s, base)
}

func radixNextSeed(seed uint64, depth int) uint64 {
	return fmix64(seed ^ (uint64(depth+1) * 0x9e3779b97f4a7c15))
}

// ---------------------------------------------------------------------------
// Packed binary tuple encode/decode helpers
// ---------------------------------------------------------------------------

func writeNullMask(dst []byte, mask uint64, maskBytes int) {
	switch maskBytes {
	case 1:
		dst[0] = byte(mask)
	case 4:
		binary.LittleEndian.PutUint32(dst, uint32(mask))
	default:
		binary.LittleEndian.PutUint64(dst, mask)
	}
}

func readNullMask(b []byte, maskBytes int) uint64 {
	switch maskBytes {
	case 1:
		return uint64(b[0])
	case 4:
		return uint64(binary.LittleEndian.Uint32(b))
	default:
		return binary.LittleEndian.Uint64(b)
	}
}

// ---------------------------------------------------------------------------
// Phase 1 worker staging state & buffer pool
// ---------------------------------------------------------------------------

const (
	radixMaxPooledStagingSlabBytes = 8 << 20  // 8 MiB max staging slab returned to pool
	radixMaxPooledPartTableBytes   = 32 << 20 // 32 MiB max part table returned to pool
)

type radixPhase1Staging struct {
	slab    []byte
	bufs    [][]byte
	counts  []int64
	slotCap int
}

var radixPhase1StagingPool sync.Pool

func acquireRadixPhase1Staging(numParts, slotCap int) *radixPhase1Staging {
	if slotCap < 256 {
		slotCap = 256
	}
	total := numParts * slotCap
	if v := radixPhase1StagingPool.Get(); v != nil {
		st := v.(*radixPhase1Staging)
		if cap(st.slab) >= total && cap(st.bufs) >= numParts && cap(st.counts) >= numParts {
			st.slab = st.slab[:total]
			st.bufs = st.bufs[:numParts]
			st.counts = st.counts[:numParts]
			clear(st.counts)
			st.slotCap = slotCap
			for p := 0; p < numParts; p++ {
				off := p * slotCap
				st.bufs[p] = st.slab[off : off : off+slotCap]
			}
			return st
		}
		if cap(st.slab) <= radixMaxPooledStagingSlabBytes {
			radixPhase1StagingPool.Put(st)
		}
	}
	st := &radixPhase1Staging{
		slab:    make([]byte, total),
		bufs:    make([][]byte, numParts),
		counts:  make([]int64, numParts),
		slotCap: slotCap,
	}
	for p := 0; p < numParts; p++ {
		off := p * slotCap
		st.bufs[p] = st.slab[off : off : off+slotCap]
	}
	return st
}

type radixPhase1Worker struct {
	staging     *radixPhase1Staging
	bufs        [][]byte
	counts      []int64
	selRows     []int
	lutScratch  []uint8
	dictCounts  []int64
	dictGen     []uint32
	dictCurGen  uint32
	dictActive  []uint32
	dictAggs    []radixAggState
	extractVals [2][]int64
	extractNull [2][]uint8
	localPreAgg *radixLocalPreAgg
	scratch     *ExecutorScratch
}

func (w *radixPhase1Worker) nextDictGen(dictLen int) uint32 {
	if cap(w.dictGen) < dictLen {
		w.dictGen = make([]uint32, dictLen)
		w.dictCurGen = 1
		return 1
	}
	if len(w.dictGen) < dictLen {
		oldLen := len(w.dictGen)
		w.dictGen = w.dictGen[:dictLen]
		clear(w.dictGen[oldLen:dictLen])
	}
	w.dictCurGen++
	if w.dictCurGen == 0 {
		clear(w.dictGen)
		w.dictCurGen = 1
	}
	return w.dictCurGen
}

func (w *radixPhase1Worker) flushPart(partIdx int, store *radixSpillStore) error {
	if len(w.bufs[partIdx]) == 0 {
		return nil
	}
	err := store.AppendChunk(partIdx, w.bufs[partIdx], w.counts[partIdx])
	if w.staging != nil && cap(w.bufs[partIdx]) > w.staging.slotCap {
		off := partIdx * w.staging.slotCap
		w.bufs[partIdx] = w.staging.slab[off : off : off+w.staging.slotCap]
	} else {
		w.bufs[partIdx] = w.bufs[partIdx][:0]
	}
	w.counts[partIdx] = 0
	return err
}

// reserveBuf returns a slice extended by need bytes for partition partIdx and
// the write offset n. If appending need bytes would overflow the pre-allocated
// slab slot, it flushes the existing buffered tuples first to avoid heap
// allocation and memmove of the full staging buffer.
func (w *radixPhase1Worker) reserveBuf(partIdx, need int, store *radixSpillStore) ([]byte, int, error) {
	b := w.bufs[partIdx]
	n := len(b)
	if n+need <= cap(b) {
		return b[:n+need], n, nil
	}
	if n > 0 {
		if err := w.flushPart(partIdx, store); err != nil {
			return nil, 0, err
		}
		b = w.bufs[partIdx]
		if need <= cap(b) {
			return b[:need], 0, nil
		}
	}
	return make([]byte, need), 0, nil
}

func (w *radixPhase1Worker) flushAll(store *radixSpillStore) error {
	for p := range w.bufs {
		if err := w.flushPart(p, store); err != nil {
			return err
		}
	}
	return nil
}

func (w *radixPhase1Worker) release() {
	if w.localPreAgg != nil {
		releaseRadixLocalPreAgg(w.localPreAgg)
		w.localPreAgg = nil
	}
	if w.scratch != nil {
		w.scratch.Release()
		w.scratch = nil
	}
	if w.staging != nil {
		if cap(w.staging.slab) <= radixMaxPooledStagingSlabBytes {
			for i := range w.staging.bufs {
				w.staging.bufs[i] = nil
			}
			radixPhase1StagingPool.Put(w.staging)
		}
		w.staging = nil
	}
	w.bufs = nil
	w.counts = nil
}

// ---------------------------------------------------------------------------
// Phase 1 adaptive L2-resident per-worker local pre-aggregator
// ---------------------------------------------------------------------------

const (
	radixLocalPreAggBuckets     = 8192
	radixLocalPreAggMaxEntries  = 4096 // 50% load -> 32 KiB directory (L1-resident)
	radixLocalPreAggMinBuckets  = 512
	radixLocalPreAggEarlyCheck  = 512
	radixLocalPreAggBypassInit  = 65536
	radixLocalPreAggBypassMax   = 1 << 20
	radixLocalPreAggPartSkipMax = 16
	radixMaxPooledLocalPreAgg   = 4 << 20 // 4 MiB max local pre-agg returned to pool
)

type radixLocalEntryI64Dict struct {
	k0       int64
	code     uint32
	nullMask uint8
}

type radixLocalEntryI64I64Dict struct {
	k0       int64
	k1       int64
	code     uint32
	nullMask uint8
}

type radixLocalPreAgg struct {
	plan       *radixGroupByPlan
	sem        NullSemantics
	buckets    int
	maxEntries int
	earlyCheck int
	mask       uint64

	slotMeta []uint16 // packed (gen<<8) | h2
	slots    []uint16 // entry index (< maxEntries <= 4096)
	gen      uint8
	count    int

	entI64        []radixEntryI64
	entPair       []radixEntryI64Pair
	entI64Dict    []radixLocalEntryI64Dict
	entI64I64Dict []radixLocalEntryI64I64Dict
	counts        []int64
	aggs          []radixAggState

	// Adaptive hit-rate bypass state
	windowRows   int
	earlyChecked bool
	bypassLeft   int
	bypassStep   int
	partSkipLeft int
	partSkipStep int
	disabled     bool
}

var radixLocalPreAggPool sync.Pool

func (p *radixGroupByPlan) localPreAggBytes(buckets, maxEntries int) int64 {
	n := int64(buckets) * 4 // slotMeta (2B) + slots (2B)
	switch p.shape {
	case radixShapeInt64:
		n += int64(maxEntries) * radixEntryI64Bytes
	case radixShapeInt64Pair:
		n += int64(maxEntries) * radixEntryPairBytes
	case radixShapeInt64String:
		n += int64(maxEntries) * 16
	case radixShapeInt64Int64String:
		n += int64(maxEntries) * 24
	}
	if p.countStarOnly {
		n += int64(maxEntries) * 8
	} else if len(p.aggs) > 0 {
		n += int64(maxEntries) * int64(len(p.aggs)) * radixAggStateBytes
	}
	return n
}

func chooseRadixLocalPreAggSize(plan *radixGroupByPlan, budget int64) (buckets, maxEntries int, ok bool) {
	buckets = radixLocalPreAggBuckets
	maxEntries = radixLocalPreAggMaxEntries
	if budget >= 0 {
		for buckets > radixLocalPreAggMinBuckets && plan.localPreAggBytes(buckets, maxEntries) > budget {
			buckets >>= 1
			maxEntries >>= 1
		}
		if plan.localPreAggBytes(buckets, maxEntries) > budget {
			return 0, 0, false
		}
	}
	return buckets, maxEntries, true
}

func acquireRadixLocalPreAgg(plan *radixGroupByPlan, sem NullSemantics, budget int64) *radixLocalPreAgg {
	buckets, maxEntries, ok := chooseRadixLocalPreAggSize(plan, budget)
	if !ok {
		return &radixLocalPreAgg{plan: plan, sem: sem, disabled: true}
	}
	var lp *radixLocalPreAgg
	if v := radixLocalPreAggPool.Get(); v != nil {
		lp = v.(*radixLocalPreAgg)
	} else {
		lp = &radixLocalPreAgg{}
	}
	lp.plan = plan
	lp.sem = sem
	lp.buckets = buckets
	lp.maxEntries = maxEntries
	lp.earlyCheck = min(radixLocalPreAggEarlyCheck, maxEntries/2)
	lp.mask = uint64(buckets - 1)
	lp.count = 0
	lp.windowRows = 0
	lp.earlyChecked = false
	lp.bypassLeft = 0
	lp.bypassStep = radixLocalPreAggBypassInit
	lp.partSkipLeft = 0
	lp.partSkipStep = 0
	lp.disabled = false

	if cap(lp.slotMeta) < buckets || cap(lp.slots) < buckets {
		lp.slotMeta = make([]uint16, buckets)
		lp.slots = make([]uint16, buckets)
		lp.gen = 1
	} else {
		lp.advanceEpoch(buckets)
	}

	switch plan.shape {
	case radixShapeInt64:
		if cap(lp.entI64) < maxEntries {
			lp.entI64 = make([]radixEntryI64, maxEntries)
		} else {
			lp.entI64 = lp.entI64[:maxEntries]
		}
	case radixShapeInt64Pair:
		if cap(lp.entPair) < maxEntries {
			lp.entPair = make([]radixEntryI64Pair, maxEntries)
		} else {
			lp.entPair = lp.entPair[:maxEntries]
		}
	case radixShapeInt64String:
		if cap(lp.entI64Dict) < maxEntries {
			lp.entI64Dict = make([]radixLocalEntryI64Dict, maxEntries)
		} else {
			lp.entI64Dict = lp.entI64Dict[:maxEntries]
		}
	case radixShapeInt64Int64String:
		if cap(lp.entI64I64Dict) < maxEntries {
			lp.entI64I64Dict = make([]radixLocalEntryI64I64Dict, maxEntries)
		} else {
			lp.entI64I64Dict = lp.entI64I64Dict[:maxEntries]
		}
	}

	if plan.countStarOnly {
		if cap(lp.counts) < maxEntries {
			lp.counts = make([]int64, maxEntries)
		} else {
			lp.counts = lp.counts[:maxEntries]
		}
	} else if len(plan.aggs) > 0 {
		need := maxEntries * len(plan.aggs)
		if cap(lp.aggs) < need {
			lp.aggs = make([]radixAggState, need)
		} else {
			lp.aggs = lp.aggs[:need]
		}
	}
	return lp
}

func releaseRadixLocalPreAgg(lp *radixLocalPreAgg) {
	if lp == nil {
		return
	}
	if lp.disabled && cap(lp.slotMeta) == 0 {
		return
	}
	totalCap := int64(cap(lp.slotMeta))*2 +
		int64(cap(lp.slots))*2 +
		int64(cap(lp.counts))*8 +
		int64(cap(lp.aggs))*radixAggStateBytes +
		int64(cap(lp.entI64))*radixEntryI64Bytes +
		int64(cap(lp.entPair))*radixEntryPairBytes +
		int64(cap(lp.entI64Dict))*16 +
		int64(cap(lp.entI64I64Dict))*24
	if totalCap > radixMaxPooledLocalPreAgg {
		return
	}
	lp.plan = nil
	lp.count = 0
	lp.windowRows = 0
	radixLocalPreAggPool.Put(lp)
}

func (lp *radixLocalPreAgg) advanceEpoch(wantBuckets int) {
	lp.gen++
	if lp.gen == 0 {
		clear(lp.slotMeta[:cap(lp.slotMeta)])
		lp.gen = 1
	}
	lp.slotMeta = lp.slotMeta[:wantBuckets]
	lp.slots = lp.slots[:wantBuckets]
}

func (lp *radixLocalPreAgg) resetWindow() {
	lp.advanceEpoch(lp.buckets)
	lp.count = 0
	lp.windowRows = 0
	lp.earlyChecked = false
}

func (lp *radixLocalPreAgg) findOrInsertI64(k int64, isNull uint8) (idx int, isNew bool) {
	h := radixHashInt64(k, isNull != 0, 0)
	curGenHi := uint16(lp.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := lp.slotMeta
	slots := lp.slots
	mask := lp.mask
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			i := int(slots[slot])
			e := &lp.entI64[i]
			if e.key == k && e.isNull == isNull {
				return i, false
			}
		}
		slot = (slot + 1) & mask
	}
	idx = lp.count
	lp.count++
	lp.entI64[idx] = radixEntryI64{key: k, isNull: isNull}
	meta[slot] = wantMeta
	slots[slot] = uint16(idx)
	return idx, true
}

func (lp *radixLocalPreAgg) findOrInsertPair(k0, k1 int64, nullMask uint8) (idx int, isNew bool) {
	h := radixHashInt64Pair(k0, k1, nullMask, 0)
	curGenHi := uint16(lp.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := lp.slotMeta
	slots := lp.slots
	mask := lp.mask
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			i := int(slots[slot])
			e := &lp.entPair[i]
			if e.k0 == k0 && e.k1 == k1 && e.nullMask == nullMask {
				return i, false
			}
		}
		slot = (slot + 1) & mask
	}
	idx = lp.count
	lp.count++
	lp.entPair[idx] = radixEntryI64Pair{k0: k0, k1: k1, nullMask: nullMask}
	meta[slot] = wantMeta
	slots[slot] = uint16(idx)
	return idx, true
}

func (lp *radixLocalPreAgg) findOrInsertI64Dict(k0 int64, code uint32, nullMask uint8) (idx int, isNew bool) {
	h := pairHash(k0, int64(code))
	if nullMask != 0 {
		h ^= fmix64(uint64(nullMask) * 0x517cc1b727220a95)
	}
	curGenHi := uint16(lp.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := lp.slotMeta
	slots := lp.slots
	mask := lp.mask
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			i := int(slots[slot])
			e := &lp.entI64Dict[i]
			if e.k0 == k0 && e.code == code && e.nullMask == nullMask {
				return i, false
			}
		}
		slot = (slot + 1) & mask
	}
	idx = lp.count
	lp.count++
	lp.entI64Dict[idx] = radixLocalEntryI64Dict{k0: k0, code: code, nullMask: nullMask}
	meta[slot] = wantMeta
	slots[slot] = uint16(idx)
	return idx, true
}

func (lp *radixLocalPreAgg) findOrInsertI64I64Dict(k0, k1 int64, code uint32, nullMask uint8) (idx int, isNew bool) {
	h := pairHash(int64(pairHash(k0, k1)), int64(code))
	if nullMask != 0 {
		h ^= fmix64(uint64(nullMask) * 0x517cc1b727220a95)
	}
	curGenHi := uint16(lp.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := lp.slotMeta
	slots := lp.slots
	mask := lp.mask
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			i := int(slots[slot])
			e := &lp.entI64I64Dict[i]
			if e.k0 == k0 && e.k1 == k1 && e.code == code && e.nullMask == nullMask {
				return i, false
			}
		}
		slot = (slot + 1) & mask
	}
	idx = lp.count
	lp.count++
	lp.entI64I64Dict[idx] = radixLocalEntryI64I64Dict{k0: k0, k1: k1, code: code, nullMask: nullMask}
	meta[slot] = wantMeta
	slots[slot] = uint16(idx)
	return idx, true
}

// flushCrossPart emits all buffered Int64 / Int64Pair pre-aggregated tuples
// into w.bufs and resets the local pre-agg epoch.
func (w *radixPhase1Worker) flushLocalPreAggCrossPart(
	ctx context.Context,
	store *radixSpillStore,
	shift uint,
	bufLimit int,
) error {
	lp := w.localPreAgg
	if lp == nil || lp.count == 0 {
		return nil
	}
	plan := lp.plan
	maskBytes := plan.nullMaskBytes
	preFlag := byte(plan.preAggBit)
	numAggs := len(plan.aggs)
	need := plan.preAggFixedBytes
	if numAggs == 0 {
		preFlag = 0
		need = plan.fixedBytes
	}

	switch plan.shape {
	case radixShapeInt64:
		for i := 0; i < lp.count; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			e := &lp.entI64[i]
			h := radixHashInt64(e.key, e.isNull != 0, 0)
			partIdx := int(h >> shift)
			b, n, err := w.reserveBuf(partIdx, need, store)
			if err != nil {
				return err
			}
			writeNullMask(b[n:], uint64(e.isNull|preFlag), maskBytes)
			off := n + maskBytes
			binary.LittleEndian.PutUint64(b[off:], uint64(e.key))
			off += 8
			if plan.countStarOnly {
				binary.LittleEndian.PutUint64(b[off:], uint64(lp.counts[i]))
			} else if numAggs > 0 {
				base := i * numAggs
				writePreAggStates(b[off:], plan.aggs, lp.aggs[base:base+numAggs])
			}
			w.bufs[partIdx] = b
			w.counts[partIdx]++
			if len(b) >= bufLimit {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
		}

	case radixShapeInt64Pair:
		for i := 0; i < lp.count; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			e := &lp.entPair[i]
			h := radixHashInt64Pair(e.k0, e.k1, e.nullMask, 0)
			partIdx := int(h >> shift)
			b, n, err := w.reserveBuf(partIdx, need, store)
			if err != nil {
				return err
			}
			writeNullMask(b[n:], uint64(e.nullMask|preFlag), maskBytes)
			off := n + maskBytes
			binary.LittleEndian.PutUint64(b[off:], uint64(e.k0))
			binary.LittleEndian.PutUint64(b[off+8:], uint64(e.k1))
			off += 16
			if plan.countStarOnly {
				binary.LittleEndian.PutUint64(b[off:], uint64(lp.counts[i]))
			} else if numAggs > 0 {
				base := i * numAggs
				writePreAggStates(b[off:], plan.aggs, lp.aggs[base:base+numAggs])
			}
			w.bufs[partIdx] = b
			w.counts[partIdx]++
			if len(b) >= bufLimit {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
		}
	}
	lp.resetWindow()
	return nil
}

// flushLocalPreAggDictPart emits all buffered (Int64, DictCode) or
// (Int64, Int64, DictCode) pre-aggregated tuples for the current batch's
// string dictionary into w.bufs and resets the local pre-agg epoch.
func (w *radixPhase1Worker) flushLocalPreAggDictPart(
	ctx context.Context,
	sc *collections.ProjectedColumnSlice,
	store *radixSpillStore,
	shift uint,
	bufLimit int,
) error {
	lp := w.localPreAgg
	if lp == nil || lp.count == 0 {
		return nil
	}
	plan := lp.plan
	maskBytes := plan.nullMaskBytes
	preFlag := byte(plan.preAggBit)
	numAggs := len(plan.aggs)
	hdrNeed := plan.preAggFixedBytes
	if numAggs == 0 {
		preFlag = 0
		hdrNeed = plan.fixedBytes
	}

	switch plan.shape {
	case radixShapeInt64String:
		for i := 0; i < lp.count; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			e := &lp.entI64Dict[i]
			var sb []byte
			var ss string
			var useStr bool
			var strLen int
			var h uint64
			if e.nullMask&2 != 0 {
				h = radixHashInt64String(e.k0, nil, e.nullMask, 0)
			} else {
				sb, ss, useStr = radixDictEntry(sc, e.code)
				if useStr {
					strLen = len(ss)
					sSeed := fmix64(uint64(e.k0)) ^ uint64(e.nullMask)*0x9e3779b97f4a7c15
					h = xxh3.HashStringSeed(ss, sSeed)
				} else {
					strLen = len(sb)
					h = radixHashInt64String(e.k0, sb, e.nullMask, 0)
				}
			}
			partIdx := int(h >> shift)
			b, n, err := w.reserveBuf(partIdx, hdrNeed+strLen, store)
			if err != nil {
				return err
			}
			writeNullMask(b[n:], uint64(e.nullMask|preFlag), maskBytes)
			off := n + maskBytes
			binary.LittleEndian.PutUint64(b[off:], uint64(e.k0))
			off += 8
			if plan.countStarOnly {
				binary.LittleEndian.PutUint64(b[off:], uint64(lp.counts[i]))
				off += 8
			} else if numAggs > 0 {
				base := i * numAggs
				off += writePreAggStates(b[off:], plan.aggs, lp.aggs[base:base+numAggs])
			}
			binary.LittleEndian.PutUint32(b[off:], uint32(strLen))
			off += 4
			if strLen > 0 {
				if useStr {
					copy(b[off:], ss)
				} else {
					copy(b[off:], sb)
				}
			}
			w.bufs[partIdx] = b
			w.counts[partIdx]++
			if len(b) >= bufLimit {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
		}

	case radixShapeInt64Int64String:
		for i := 0; i < lp.count; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			e := &lp.entI64I64Dict[i]
			var sb []byte
			var ss string
			var useStr bool
			var strLen int
			var h uint64
			if e.nullMask&4 != 0 {
				h = radixHashInt64Int64String(e.k0, e.k1, nil, e.nullMask, 0)
			} else {
				sb, ss, useStr = radixDictEntry(sc, e.code)
				if useStr {
					strLen = len(ss)
					base := pairHash(e.k0, e.k1) ^ uint64(e.nullMask)*0x9e3779b97f4a7c15
					h = xxh3.HashStringSeed(ss, base)
				} else {
					strLen = len(sb)
					h = radixHashInt64Int64String(e.k0, e.k1, sb, e.nullMask, 0)
				}
			}
			partIdx := int(h >> shift)
			b, n, err := w.reserveBuf(partIdx, hdrNeed+strLen, store)
			if err != nil {
				return err
			}
			writeNullMask(b[n:], uint64(e.nullMask|preFlag), maskBytes)
			off := n + maskBytes
			binary.LittleEndian.PutUint64(b[off:], uint64(e.k0))
			binary.LittleEndian.PutUint64(b[off+8:], uint64(e.k1))
			off += 16
			if plan.countStarOnly {
				binary.LittleEndian.PutUint64(b[off:], uint64(lp.counts[i]))
				off += 8
			} else if numAggs > 0 {
				base := i * numAggs
				off += writePreAggStates(b[off:], plan.aggs, lp.aggs[base:base+numAggs])
			}
			binary.LittleEndian.PutUint32(b[off:], uint32(strLen))
			off += 4
			if strLen > 0 {
				if useStr {
					copy(b[off:], ss)
				} else {
					copy(b[off:], sb)
				}
			}
			w.bufs[partIdx] = b
			w.counts[partIdx]++
			if len(b) >= bufLimit {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
		}
	}
	lp.resetWindow()
	return nil
}

// ---------------------------------------------------------------------------
// Phase 2 compact zero-pointer typed open-addressed hash table
// ---------------------------------------------------------------------------

type radixEntryI64 struct {
	key    int64
	isNull uint8
}

type radixEntryI64Pair struct {
	k0       int64
	k1       int64
	nullMask uint8
}

type radixEntryStr struct {
	off    uint64
	length uint32
	isNull uint8
}

type radixEntryI64Str struct {
	k0       int64
	off      uint64
	length   uint32
	nullMask uint8
}

type radixEntryI64I64Str struct {
	k0       int64
	k1       int64
	off      uint64
	length   uint32
	nullMask uint8
}

// radixAggState is a 24-byte pointer-free accumulator supporting exact 128-bit
// int64 sums, float64 sums/avgs, counts, and int64/float64 min/max.
type radixAggState struct {
	count int64
	i64   int64 // int64 sumLo, or int64 min/max, or math.Float64bits(f64)
	hi    int64 // int64 sumHi (for exact 128-bit int64 SUM/AVG)
}

const (
	radixBucketBytes       = 6 // 2 bytes slotMeta (epoch<<8 | h2) + 4 bytes slots (entryIdx)
	radixAggStateBytes     = 24
	radixEntryI64Bytes     = 16
	radixEntryPairBytes    = 24
	radixEntryStrBytes     = 16
	radixEntryI64StrBytes  = 24
	radixEntryPairStrBytes = 32
	radixMaxInitBuckets    = 1 << 22 // 4M buckets (24 MiB) max uncapped pre-size
)

func radixH2(h uint64) uint8 {
	// Bits 40..47 are disjoint from both the top partition-selection bits
	// (up to top 10 bits for <= 1024 partitions) and the low bucket-index bits
	// (up to bottom 32 bits), preserving all 8 bits of H2 entropy per partition.
	return uint8(h >> 40)
}

type radixPartTable struct {
	plan          *radixGroupByPlan
	seed          uint64
	semantics     NullSemantics
	exactSumStr   bool
	budgetBytes   int64
	slotMeta      []uint16 // packed (epoch<<8) | h2; 32 slots per 64B cache line
	slots         []uint32 // entry index into ent* / counts / aggs
	gen           uint8    // active epoch in [1, 255]; 0 triggers full-cap clear
	count         int
	growCount     int64
	entI64        []radixEntryI64
	entPair       []radixEntryI64Pair
	entStr        []radixEntryStr
	entI64Str     []radixEntryI64Str
	entI64I64Str  []radixEntryI64I64Str
	strArena      []byte
	counts        []int64
	aggs          []radixAggState
	valBufScratch []uint64
}

func (p *radixGroupByPlan) entryBytesEstimate() int64 {
	var kb int64
	switch p.shape {
	case radixShapeInt64:
		kb = radixEntryI64Bytes
	case radixShapeInt64Pair:
		kb = radixEntryPairBytes
	case radixShapeString:
		kb = radixEntryStrBytes + 24
	case radixShapeInt64String:
		kb = radixEntryI64StrBytes + 16
	case radixShapeInt64Int64String:
		kb = radixEntryPairStrBytes + 16
	}
	var ab int64
	if p.countStarOnly {
		ab = 8
	} else {
		ab = int64(len(p.aggs)) * radixAggStateBytes
	}
	// Include ~2x bucket array overhead (16 bytes per entry).
	return kb + ab + 16
}

func (p *radixGroupByPlan) entryStructBytes() int64 {
	switch p.shape {
	case radixShapeInt64:
		return radixEntryI64Bytes
	case radixShapeInt64Pair:
		return radixEntryPairBytes
	case radixShapeString:
		return radixEntryStrBytes
	case radixShapeInt64String:
		return radixEntryI64StrBytes
	default:
		return radixEntryPairStrBytes
	}
}

var radixPartTablePool sync.Pool

func computeRadixInitBuckets(estRows, budgetBytes int64) int {
	initBuckets := 64
	if estRows > 32 {
		// At 60% load factor ((count+1)*10 <= buckets*6), need > estRows*10/6
		// buckets so growBuckets runs 0 times even at 100% distinctness.
		target := (estRows*10+5)/6 + 1
		if target > radixMaxInitBuckets {
			target = radixMaxInitBuckets
		}
		p2 := 64
		for int64(p2) < target && p2 < radixMaxInitBuckets {
			p2 <<= 1
		}
		initBuckets = p2
	}
	if budgetBytes > 0 {
		maxBuckets := int(budgetBytes / (radixBucketBytes * 4))
		if maxBuckets < 16 {
			maxBuckets = 16
		}
		for initBuckets > maxBuckets && initBuckets > 16 {
			initBuckets >>= 1
		}
	}
	return initBuckets
}

func newRadixPartTable(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
) (*radixPartTable, error) {
	initBuckets := computeRadixInitBuckets(estRows, budgetBytes)

	t := &radixPartTable{
		plan:        plan,
		seed:        seed,
		semantics:   semantics,
		exactSumStr: exactSumStr,
		budgetBytes: budgetBytes,
		slotMeta:    make([]uint16, initBuckets),
		slots:       make([]uint32, initBuckets),
		gen:         1,
	}
	if plan.valInputCount > 0 {
		t.valBufScratch = make([]uint64, plan.valInputCount)
	}
	// Pre-size entry/agg/arena slices from estRows (bounded by budget) to avoid
	// repeated growslice memmoves on the first partition a worker processes.
	initEnt := min(initBuckets/2, 32768)
	if estRows > 0 && int64(initEnt) > estRows {
		initEnt = int(estRows)
	}
	if initEnt >= 64 && (budgetBytes <= 0 || int64(initBuckets)*radixBucketBytes+int64(initEnt)*plan.entryBytesEstimate() <= budgetBytes) {
		switch plan.shape {
		case radixShapeInt64:
			t.entI64 = make([]radixEntryI64, 0, initEnt)
		case radixShapeInt64Pair:
			t.entPair = make([]radixEntryI64Pair, 0, initEnt)
		case radixShapeString:
			t.entStr = make([]radixEntryStr, 0, initEnt)
		case radixShapeInt64String:
			t.entI64Str = make([]radixEntryI64Str, 0, initEnt)
		case radixShapeInt64Int64String:
			t.entI64I64Str = make([]radixEntryI64I64Str, 0, initEnt)
		}
		if plan.hasStrKey {
			arenaCap := min(initEnt*16, 512<<10)
			if budgetBytes <= 0 || t.memBytes()+int64(arenaCap) <= budgetBytes {
				t.strArena = make([]byte, 0, arenaCap)
			}
		}
		if plan.countStarOnly {
			t.counts = make([]int64, 0, initEnt)
		} else if len(plan.aggs) > 0 {
			t.aggs = make([]radixAggState, 0, initEnt*len(plan.aggs))
		}
	}
	if budgetBytes > 0 && t.memBytes() > budgetBytes {
		return nil, errRadixPartitionTooLarge
	}
	return t, nil
}

func acquireRadixPartTable(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
) (*radixPartTable, error) {
	if v := radixPartTablePool.Get(); v != nil {
		t := v.(*radixPartTable)
		t.plan = plan
		t.seed = seed
		t.semantics = semantics
		t.exactSumStr = exactSumStr
		t.budgetBytes = budgetBytes
		if budgetBytes > 0 {
			// Drop slices from other shapes so memory accounting is exact under tight budgets.
			if plan.shape != radixShapeInt64 {
				t.entI64 = nil
			}
			if plan.shape != radixShapeInt64Pair {
				t.entPair = nil
			}
			if plan.shape != radixShapeString {
				t.entStr = nil
			}
			if plan.shape != radixShapeInt64String {
				t.entI64Str = nil
			}
			if plan.shape != radixShapeInt64Int64String {
				t.entI64I64Str = nil
			}
			if !plan.hasStrKey {
				t.strArena = nil
			}
			if plan.countStarOnly {
				t.aggs = nil
			} else {
				t.counts = nil
			}
		}
		if budgetBytes <= 0 || t.memBytes() <= budgetBytes {
			t.resetForNextPartition(seed, estRows, budgetBytes)
			if plan.valInputCount > len(t.valBufScratch) {
				t.valBufScratch = make([]uint64, plan.valInputCount)
			}
			if budgetBytes <= 0 || t.memBytes() <= budgetBytes {
				return t, nil
			}
		}
		releaseRadixPartTable(t)
	}
	return newRadixPartTable(plan, seed, estRows, budgetBytes, semantics, exactSumStr)
}

func releaseRadixPartTable(t *radixPartTable) {
	if t == nil {
		return
	}
	totalCap := int64(cap(t.slotMeta))*2 +
		int64(cap(t.slots))*4 +
		int64(cap(t.counts))*8 +
		int64(cap(t.aggs))*radixAggStateBytes +
		int64(cap(t.strArena)) +
		int64(cap(t.entI64))*radixEntryI64Bytes +
		int64(cap(t.entPair))*radixEntryPairBytes +
		int64(cap(t.entStr))*radixEntryStrBytes +
		int64(cap(t.entI64Str))*radixEntryI64StrBytes +
		int64(cap(t.entI64I64Str))*radixEntryPairStrBytes
	if totalCap > radixMaxPooledPartTableBytes {
		return
	}
	t.plan = nil
	t.count = 0
	t.entI64 = t.entI64[:0]
	t.entPair = t.entPair[:0]
	t.entStr = t.entStr[:0]
	t.entI64Str = t.entI64Str[:0]
	t.entI64I64Str = t.entI64I64Str[:0]
	t.strArena = t.strArena[:0]
	t.counts = t.counts[:0]
	t.aggs = t.aggs[:0]
	radixPartTablePool.Put(t)
}

func (t *radixPartTable) advanceEpoch(wantBuckets int) {
	t.gen++
	if t.gen == 0 {
		// Wraparound (once every 255 partitions): clear the full backing array
		// so resizing up to any length <= cap(t.slotMeta) never observes stale epochs.
		clear(t.slotMeta[:cap(t.slotMeta)])
		t.gen = 1
	}
	t.slotMeta = t.slotMeta[:wantBuckets]
	t.slots = t.slots[:wantBuckets]
}

func (t *radixPartTable) resetForNextPartition(seed uint64, estRows, budgetBytes int64) {
	t.seed = seed
	t.budgetBytes = budgetBytes
	wantBuckets := computeRadixInitBuckets(estRows, budgetBytes)
	bucketCap := min(cap(t.slotMeta), cap(t.slots))
	if wantBuckets <= bucketCap {
		t.advanceEpoch(wantBuckets)
	} else {
		if budgetBytes > 0 {
			curBucketMem := int64(cap(t.slotMeta))*2 + int64(cap(t.slots))*4
			avail := budgetBytes - (t.memBytes() - curBucketMem)
			maxB := int(avail / radixBucketBytes)
			for wantBuckets > maxB && wantBuckets > 16 {
				wantBuckets >>= 1
			}
		}
		if wantBuckets <= bucketCap {
			t.advanceEpoch(wantBuckets)
		} else {
			t.slotMeta = make([]uint16, wantBuckets)
			t.slots = make([]uint32, wantBuckets)
			t.gen = 1
		}
	}
	t.count = 0
	t.entI64 = t.entI64[:0]
	t.entPair = t.entPair[:0]
	t.entStr = t.entStr[:0]
	t.entI64Str = t.entI64Str[:0]
	t.entI64I64Str = t.entI64I64Str[:0]
	t.strArena = t.strArena[:0]
	t.counts = t.counts[:0]
	t.aggs = t.aggs[:0]
}

func (t *radixPartTable) memBytes() int64 {
	n := int64(cap(t.slotMeta))*2 +
		int64(cap(t.slots))*4 +
		int64(cap(t.counts))*8 +
		int64(cap(t.aggs))*radixAggStateBytes +
		int64(cap(t.strArena))
	switch t.plan.shape {
	case radixShapeInt64:
		n += int64(cap(t.entI64)) * radixEntryI64Bytes
	case radixShapeInt64Pair:
		n += int64(cap(t.entPair)) * radixEntryPairBytes
	case radixShapeString:
		n += int64(cap(t.entStr)) * radixEntryStrBytes
	case radixShapeInt64String:
		n += int64(cap(t.entI64Str)) * radixEntryI64StrBytes
	case radixShapeInt64Int64String:
		n += int64(cap(t.entI64I64Str)) * radixEntryPairStrBytes
	}
	return n
}

func (t *radixPartTable) checkBudget(extra int64) error {
	if t.budgetBytes > 0 && t.memBytes()+extra > t.budgetBytes {
		return errRadixPartitionTooLarge
	}
	return nil
}

func (t *radixPartTable) growBuckets() error {
	newCap := len(t.slotMeta) * 2
	if newCap < 16 {
		newCap = 16
	}
	// Check total memory including the doubled bucket table.
	if t.budgetBytes > 0 {
		curBucketMem := int64(cap(t.slotMeta))*2 + int64(cap(t.slots))*4
		projected := t.memBytes() - curBucketMem + int64(newCap)*radixBucketBytes
		if projected > t.budgetBytes {
			return errRadixPartitionTooLarge
		}
	}
	t.growCount++
	newMeta := make([]uint16, newCap)
	newSlots := make([]uint32, newCap)
	const curGenHi uint16 = 1 << 8
	mask := uint64(newCap - 1)
	switch t.plan.shape {
	case radixShapeInt64:
		for i := range t.entI64 {
			e := &t.entI64[i]
			h := radixHashInt64(e.key, e.isNull != 0, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	case radixShapeInt64Pair:
		for i := range t.entPair {
			e := &t.entPair[i]
			h := radixHashInt64Pair(e.k0, e.k1, e.nullMask, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	case radixShapeString:
		for i := range t.entStr {
			e := &t.entStr[i]
			var s []byte
			if e.isNull == 0 {
				s = t.strArena[e.off : e.off+uint64(e.length)]
			}
			h := radixHashString(s, e.isNull != 0, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	case radixShapeInt64String:
		for i := range t.entI64Str {
			e := &t.entI64Str[i]
			var s []byte
			if e.nullMask&2 == 0 {
				s = t.strArena[e.off : e.off+uint64(e.length)]
			}
			h := radixHashInt64String(e.k0, s, e.nullMask, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	case radixShapeInt64Int64String:
		for i := range t.entI64I64Str {
			e := &t.entI64I64Str[i]
			var s []byte
			if e.nullMask&4 == 0 {
				s = t.strArena[e.off : e.off+uint64(e.length)]
			}
			h := radixHashInt64Int64String(e.k0, e.k1, s, e.nullMask, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	}
	t.slotMeta = newMeta
	t.slots = newSlots
	t.gen = 1
	return nil
}

func (t *radixPartTable) ensureEntryBudget(strAdd int) error {
	if t.budgetBytes <= 0 {
		return nil
	}
	var extra int64
	if strAdd > 0 && len(t.strArena)+strAdd > cap(t.strArena) {
		newCap := cap(t.strArena) * 2
		if newCap < len(t.strArena)+strAdd {
			newCap = len(t.strArena) + strAdd
		}
		if newCap < 4096 {
			newCap = 4096
		}
		extra += int64(newCap - cap(t.strArena))
	}
	if t.plan.countStarOnly {
		if len(t.counts)+1 > cap(t.counts) {
			newCap := max(cap(t.counts)*2, 64)
			extra += int64(newCap-cap(t.counts)) * 8
		}
	} else if len(t.plan.aggs) > 0 {
		need := len(t.aggs) + len(t.plan.aggs)
		if need > cap(t.aggs) {
			newCap := max(cap(t.aggs)*2, 64*len(t.plan.aggs))
			if newCap < need {
				newCap = need
			}
			extra += int64(newCap-cap(t.aggs)) * radixAggStateBytes
		}
	}
	var entLen, entCap int
	switch t.plan.shape {
	case radixShapeInt64:
		entLen, entCap = len(t.entI64), cap(t.entI64)
	case radixShapeInt64Pair:
		entLen, entCap = len(t.entPair), cap(t.entPair)
	case radixShapeString:
		entLen, entCap = len(t.entStr), cap(t.entStr)
	case radixShapeInt64String:
		entLen, entCap = len(t.entI64Str), cap(t.entI64Str)
	case radixShapeInt64Int64String:
		entLen, entCap = len(t.entI64I64Str), cap(t.entI64I64Str)
	}
	if entLen+1 > entCap {
		newCap := max(entCap*2, 64)
		extra += int64(newCap-entCap) * t.plan.entryStructBytes()
	}
	if extra > 0 {
		return t.checkBudget(extra)
	}
	return nil
}

func (t *radixPartTable) appendNewAggSlotsNoClear() {
	if t.plan.countStarOnly {
		t.counts = append(t.counts, 0)
		return
	}
	nAggs := len(t.plan.aggs)
	if nAggs == 0 {
		return
	}
	oldLen := len(t.aggs)
	newLen := oldLen + nAggs
	if newLen <= cap(t.aggs) {
		t.aggs = t.aggs[:newLen]
		return
	}
	newCap := cap(t.aggs) * 2
	if newCap < 64*nAggs {
		newCap = 64 * nAggs
	}
	if newCap < newLen {
		newCap = newLen
	}
	na := make([]radixAggState, newLen, newCap)
	copy(na, t.aggs)
	t.aggs = na
}

func (t *radixPartTable) appendNewAggSlots() {
	if t.plan.countStarOnly {
		t.counts = append(t.counts, 0)
		return
	}
	nAggs := len(t.plan.aggs)
	if nAggs == 0 {
		return
	}
	oldLen := len(t.aggs)
	newLen := oldLen + nAggs
	if newLen <= cap(t.aggs) {
		t.aggs = t.aggs[:newLen]
		clear(t.aggs[oldLen:newLen])
		return
	}
	newCap := cap(t.aggs) * 2
	if newCap < 64*nAggs {
		newCap = 64 * nAggs
	}
	if newCap < newLen {
		newCap = newLen
	}
	na := make([]radixAggState, newLen, newCap)
	copy(na, t.aggs)
	t.aggs = na
}

func (t *radixPartTable) findOrInsertI64(k int64, isNull uint8) (int, error) {
	h := radixHashInt64(k, isNull != 0, t.seed)
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entI64[idx]
			if e.key == k && e.isNull == isNull {
				return int(idx), nil
			}
		}
		slot = (slot + 1) & mask
	}
	if (t.count+1)*10 > len(meta)*6 {
		if err := t.growBuckets(); err != nil {
			return -1, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	if err := t.ensureEntryBudget(0); err != nil {
		return -1, err
	}
	idx := t.count
	t.count++
	t.entI64 = append(t.entI64, radixEntryI64{key: k, isNull: isNull})
	t.appendNewAggSlots()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, nil
}

func (t *radixPartTable) findOrInsertPair(k0, k1 int64, nullMask uint8) (int, error) {
	idx, isNew, err := t.findOrInsertPairEx(k0, k1, nullMask)
	if err != nil {
		return -1, err
	}
	if isNew && !t.plan.countStarOnly && len(t.plan.aggs) > 0 {
		base := idx * len(t.plan.aggs)
		clear(t.aggs[base : base+len(t.plan.aggs)])
	}
	return idx, nil
}

// findOrInsertPairEx inserts or locates (k0, k1, nullMask) and reports whether
// the entry is newly created. When isNew is true and !countStarOnly, the caller
// must initialize all aggregate slots for idx (via initAggs or copy).
func (t *radixPartTable) findOrInsertPairEx(k0, k1 int64, nullMask uint8) (int, bool, error) {
	h := radixHashInt64Pair(k0, k1, nullMask, t.seed)
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entPair[idx]
			if e.k0 == k0 && e.k1 == k1 && e.nullMask == nullMask {
				return int(idx), false, nil
			}
		}
		slot = (slot + 1) & mask
	}
	if (t.count+1)*10 > len(meta)*6 {
		if err := t.growBuckets(); err != nil {
			return -1, false, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	if err := t.ensureEntryBudget(0); err != nil {
		return -1, false, err
	}
	idx := t.count
	t.count++
	t.entPair = append(t.entPair, radixEntryI64Pair{k0: k0, k1: k1, nullMask: nullMask})
	t.appendNewAggSlotsNoClear()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, true, nil
}

func (t *radixPartTable) findOrInsertStr(s []byte, isNull uint8) (int, error) {
	h := radixHashString(s, isNull != 0, t.seed)
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entStr[idx]
			if e.isNull == isNull && (isNull != 0 || (int(e.length) == len(s) && bytes.Equal(t.strArena[e.off:e.off+uint64(e.length)], s))) {
				return int(idx), nil
			}
		}
		slot = (slot + 1) & mask
	}
	if (t.count+1)*10 > len(meta)*6 {
		if err := t.growBuckets(); err != nil {
			return -1, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	strAdd := 0
	if isNull == 0 {
		strAdd = len(s)
	}
	if err := t.ensureEntryBudget(strAdd); err != nil {
		return -1, err
	}
	idx := t.count
	t.count++
	var off uint64
	var length uint32
	if isNull == 0 {
		off = uint64(len(t.strArena))
		length = uint32(len(s))
		t.strArena = append(t.strArena, s...)
	}
	t.entStr = append(t.entStr, radixEntryStr{off: off, length: length, isNull: isNull})
	t.appendNewAggSlots()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, nil
}

func (t *radixPartTable) findOrInsertI64Str(k0 int64, s []byte, nullMask uint8) (int, error) {
	h := radixHashInt64String(k0, s, nullMask, t.seed)
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entI64Str[idx]
			if e.k0 == k0 && e.nullMask == nullMask && (nullMask&2 != 0 || (int(e.length) == len(s) && bytes.Equal(t.strArena[e.off:e.off+uint64(e.length)], s))) {
				return int(idx), nil
			}
		}
		slot = (slot + 1) & mask
	}
	if (t.count+1)*10 > len(meta)*6 {
		if err := t.growBuckets(); err != nil {
			return -1, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	strAdd := 0
	if nullMask&2 == 0 {
		strAdd = len(s)
	}
	if err := t.ensureEntryBudget(strAdd); err != nil {
		return -1, err
	}
	idx := t.count
	t.count++
	var off uint64
	var length uint32
	if nullMask&2 == 0 {
		off = uint64(len(t.strArena))
		length = uint32(len(s))
		t.strArena = append(t.strArena, s...)
	}
	t.entI64Str = append(t.entI64Str, radixEntryI64Str{k0: k0, off: off, length: length, nullMask: nullMask})
	t.appendNewAggSlots()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, nil
}

func (t *radixPartTable) findOrInsertI64I64Str(k0, k1 int64, s []byte, nullMask uint8) (int, error) {
	h := radixHashInt64Int64String(k0, k1, s, nullMask, t.seed)
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entI64I64Str[idx]
			if e.k0 == k0 && e.k1 == k1 && e.nullMask == nullMask && (nullMask&4 != 0 || (int(e.length) == len(s) && bytes.Equal(t.strArena[e.off:e.off+uint64(e.length)], s))) {
				return int(idx), nil
			}
		}
		slot = (slot + 1) & mask
	}
	if (t.count+1)*10 > len(meta)*6 {
		if err := t.growBuckets(); err != nil {
			return -1, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	strAdd := 0
	if nullMask&4 == 0 {
		strAdd = len(s)
	}
	if err := t.ensureEntryBudget(strAdd); err != nil {
		return -1, err
	}
	idx := t.count
	t.count++
	var off uint64
	var length uint32
	if nullMask&4 == 0 {
		off = uint64(len(t.strArena))
		length = uint32(len(s))
		t.strArena = append(t.strArena, s...)
	}
	t.entI64I64Str = append(t.entI64I64Str, radixEntryI64I64Str{k0: k0, k1: k1, off: off, length: length, nullMask: nullMask})
	t.appendNewAggSlots()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, nil
}

// initAggs initializes every aggregate slot for a brand-new group entryIdx
// without requiring the caller to pre-zero t.aggs[base:base+numAggs].
func (t *radixPartTable) initAggs(entryIdx int, nullMask uint64, vals []uint64) {
	numAggs := len(t.plan.aggs)
	if numAggs == 0 {
		return
	}
	base := entryIdx * numAggs
	aggs := t.aggs[base : base+numAggs]
	sem := t.semantics

	for ai, spec := range t.plan.aggs {
		if spec.op == AggCountStar {
			aggs[ai] = radixAggState{count: 1}
			continue
		}
		if nullMask&spec.nullBit != 0 {
			aggs[ai] = radixAggState{}
			continue
		}
		if spec.op == AggCount {
			aggs[ai] = radixAggState{count: 1}
			continue
		}
		raw := vals[spec.valPos]
		if !spec.isFloat {
			v := int64(raw)
			switch spec.op {
			case AggSum, AggAvg:
				var hi int64
				if v < 0 {
					hi = -1
				}
				aggs[ai] = radixAggState{count: 1, i64: v, hi: hi}
			case AggMin, AggMax:
				aggs[ai] = radixAggState{count: 1, i64: v}
			default:
				aggs[ai] = radixAggState{}
			}
		} else {
			f := math.Float64frombits(raw)
			switch spec.op {
			case AggSum, AggAvg:
				if sem == NullSemanticsMongo || !math.IsNaN(f) {
					aggs[ai] = radixAggState{count: 1, i64: int64(raw)}
				} else {
					aggs[ai] = radixAggState{}
				}
			case AggMin, AggMax:
				aggs[ai] = radixAggState{count: 1, i64: int64(raw)}
			default:
				aggs[ai] = radixAggState{}
			}
		}
	}
}

func (t *radixPartTable) updateAggs(entryIdx int, nullMask uint64, vals []uint64) {
	numAggs := len(t.plan.aggs)
	if numAggs == 0 {
		return
	}
	base := entryIdx * numAggs
	aggs := t.aggs[base : base+numAggs]
	sem := t.semantics

	for ai, spec := range t.plan.aggs {
		st := &aggs[ai]
		if spec.op == AggCountStar {
			st.count++
			continue
		}
		if nullMask&spec.nullBit != 0 {
			continue
		}
		if spec.op == AggCount {
			st.count++
			continue
		}
		raw := vals[spec.valPos]
		if !spec.isFloat {
			v := int64(raw)
			switch spec.op {
			case AggSum, AggAvg:
				prev := uint64(st.i64)
				next := prev + raw
				st.i64 = int64(next)
				if next < prev {
					st.hi++
				}
				if v < 0 {
					st.hi--
				}
				st.count++
			case AggMin:
				if st.count == 0 || v < st.i64 {
					st.i64 = v
				}
				st.count++
			case AggMax:
				if st.count == 0 || v > st.i64 {
					st.i64 = v
				}
				st.count++
			}
		} else {
			f := math.Float64frombits(raw)
			switch spec.op {
			case AggSum, AggAvg:
				if sem == NullSemanticsMongo || !math.IsNaN(f) {
					cur := math.Float64frombits(uint64(st.i64))
					if st.count == 0 {
						cur = 0
					}
					st.i64 = int64(math.Float64bits(cur + f))
					st.count++
				}
			case AggMin:
				if st.count == 0 {
					st.i64 = int64(raw)
				} else {
					cur := math.Float64frombits(uint64(st.i64))
					if f == f && cur == cur {
						if f < cur {
							st.i64 = int64(raw)
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp < 0 {
						st.i64 = int64(raw)
					}
				}
				st.count++
			case AggMax:
				if st.count == 0 {
					st.i64 = int64(raw)
				} else {
					cur := math.Float64frombits(uint64(st.i64))
					if f == f && cur == cur {
						if f > cur {
							st.i64 = int64(raw)
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp > 0 {
						st.i64 = int64(raw)
					}
				}
				st.count++
			}
		}
	}
}

func (t *radixPartTable) mergeAggStates(entryIdx int, src []radixAggState) {
	numAggs := len(t.plan.aggs)
	if numAggs == 0 {
		return
	}
	base := entryIdx * numAggs
	dsts := t.aggs[base : base+numAggs]
	sem := t.semantics
	for ai, spec := range t.plan.aggs {
		s := src[ai]
		if s.count == 0 {
			continue
		}
		d := &dsts[ai]
		switch spec.op {
		case AggCountStar, AggCount:
			d.count += s.count
		case AggSum, AggAvg:
			if !spec.isFloat {
				lo, carry := bits.Add64(uint64(d.i64), uint64(s.i64), 0)
				d.i64 = int64(lo)
				d.hi += s.hi + int64(carry)
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
					d.count = s.count
				} else {
					cur := math.Float64frombits(uint64(d.i64))
					add := math.Float64frombits(uint64(s.i64))
					d.i64 = int64(math.Float64bits(cur + add))
					d.count += s.count
				}
			}
		case AggMin:
			if !spec.isFloat {
				if d.count == 0 || s.i64 < d.i64 {
					d.i64 = s.i64
				}
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
				} else {
					f := math.Float64frombits(uint64(s.i64))
					cur := math.Float64frombits(uint64(d.i64))
					if f == f && cur == cur {
						if f < cur {
							d.i64 = s.i64
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp < 0 {
						d.i64 = s.i64
					}
				}
				d.count += s.count
			}
		case AggMax:
			if !spec.isFloat {
				if d.count == 0 || s.i64 > d.i64 {
					d.i64 = s.i64
				}
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
				} else {
					f := math.Float64frombits(uint64(s.i64))
					cur := math.Float64frombits(uint64(d.i64))
					if f == f && cur == cur {
						if f > cur {
							d.i64 = s.i64
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp > 0 {
						d.i64 = s.i64
					}
				}
				d.count += s.count
			}
		}
	}
}

func writePreAggStates(dst []byte, aggs []radixAggSpec, states []radixAggState) int {
	off := 0
	for ai, spec := range aggs {
		st := states[ai]
		binary.LittleEndian.PutUint64(dst[off:], uint64(st.count))
		off += 8
		if spec.wireBytes >= 16 {
			binary.LittleEndian.PutUint64(dst[off:], uint64(st.i64))
			off += 8
		}
		if spec.wireBytes == 24 {
			binary.LittleEndian.PutUint64(dst[off:], uint64(st.hi))
			off += 8
		}
	}
	return off
}

func readPreAggStates(src []byte, aggs []radixAggSpec, dst []radixAggState) int {
	off := 0
	for ai, spec := range aggs {
		cnt := int64(binary.LittleEndian.Uint64(src[off:]))
		off += 8
		var i64Val, hiVal int64
		if spec.wireBytes >= 16 {
			i64Val = int64(binary.LittleEndian.Uint64(src[off:]))
			off += 8
		}
		if spec.wireBytes == 24 {
			hiVal = int64(binary.LittleEndian.Uint64(src[off:]))
			off += 8
		}
		dst[ai] = radixAggState{count: cnt, i64: i64Val, hi: hiVal}
	}
	return off
}

func (t *radixPartTable) consumeChunk(ctx context.Context, chunk []byte) error {
	p := t.plan
	maskBytes := p.nullMaskBytes
	pos := 0
	n := len(chunk)
	rowIter := 0

	var valStack [8]uint64
	var valBuf []uint64
	if p.valInputCount <= len(valStack) {
		valBuf = valStack[:p.valInputCount]
	} else {
		valBuf = t.valBufScratch[:p.valInputCount]
	}

	var stateStack [8]radixAggState
	var states []radixAggState
	if !p.countStarOnly && len(p.aggs) > 0 && (p.dictPreAggStrAggs || p.supportsLocalPreAgg) {
		if len(p.aggs) <= len(stateStack) {
			states = stateStack[:len(p.aggs)]
		} else {
			states = make([]radixAggState, len(p.aggs))
		}
	}

	preFlag := byte(p.preAggBit)
	preFixed := p.preAggFixedBytes

	switch p.shape {
	case radixShapeInt64:
		if p.countStarOnly {
			fixed := p.fixedBytes
			for pos < n {
				if rowIter&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rowIter++
				if preFlag != 0 && chunk[pos]&preFlag != 0 {
					_ = chunk[pos+preFixed-1]
					isNull := chunk[pos] & 1
					k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
					rowCnt := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
					pos += preFixed
					idx, err := t.findOrInsertI64(k0, isNull)
					if err != nil {
						return err
					}
					t.counts[idx] += rowCnt
					continue
				}
				_ = chunk[pos+fixed-1]
				isNull := chunk[pos] & 1
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				pos += fixed
				idx, err := t.findOrInsertI64(k0, isNull)
				if err != nil {
					return err
				}
				t.counts[idx]++
			}
			return nil
		}
		valStart := maskBytes + 8
		fixed := p.fixedBytes
		for pos < n {
			if rowIter&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			if preFlag != 0 && chunk[pos]&preFlag != 0 {
				_ = chunk[pos+preFixed-1]
				isNull := chunk[pos] & 1
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				readPreAggStates(chunk[pos+valStart:], p.aggs, states)
				pos += preFixed
				idx, err := t.findOrInsertI64(k0, isNull)
				if err != nil {
					return err
				}
				t.mergeAggStates(idx, states)
				continue
			}
			_ = chunk[pos+fixed-1]
			var mask uint64
			if maskBytes == 1 {
				mask = uint64(chunk[pos])
			} else {
				mask = readNullMask(chunk[pos:], maskBytes)
			}
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
			for vi := 0; vi < p.valInputCount; vi++ {
				valBuf[vi] = binary.LittleEndian.Uint64(chunk[pos+valStart+vi*8:])
			}
			pos += fixed
			idx, err := t.findOrInsertI64(k0, uint8(mask&1))
			if err != nil {
				return err
			}
			t.updateAggs(idx, mask, valBuf)
		}
		return nil

	case radixShapeInt64Pair:
		if p.countStarOnly {
			fixed := p.fixedBytes
			for pos < n {
				if rowIter&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rowIter++
				if preFlag != 0 && chunk[pos]&preFlag != 0 {
					_ = chunk[pos+preFixed-1]
					keyMask := chunk[pos] & 3
					k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
					k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
					rowCnt := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+16:]))
					pos += preFixed
					idx, err := t.findOrInsertPair(k0, k1, keyMask)
					if err != nil {
						return err
					}
					t.counts[idx] += rowCnt
					continue
				}
				_ = chunk[pos+fixed-1]
				keyMask := chunk[pos] & 3
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
				pos += fixed
				idx, err := t.findOrInsertPair(k0, k1, keyMask)
				if err != nil {
					return err
				}
				t.counts[idx]++
			}
			return nil
		}
		valStart := maskBytes + 16
		fixed := p.fixedBytes
		for pos < n {
			if rowIter&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			if preFlag != 0 && chunk[pos]&preFlag != 0 {
				_ = chunk[pos+preFixed-1]
				keyMask := chunk[pos] & 3
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
				readPreAggStates(chunk[pos+valStart:], p.aggs, states)
				pos += preFixed
				idx, isNew, err := t.findOrInsertPairEx(k0, k1, keyMask)
				if err != nil {
					return err
				}
				if isNew {
					base := idx * len(p.aggs)
					copy(t.aggs[base:base+len(p.aggs)], states)
				} else {
					t.mergeAggStates(idx, states)
				}
				continue
			}
			_ = chunk[pos+fixed-1]
			var mask uint64
			if maskBytes == 1 {
				mask = uint64(chunk[pos])
			} else {
				mask = readNullMask(chunk[pos:], maskBytes)
			}
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
			k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
			for vi := 0; vi < p.valInputCount; vi++ {
				valBuf[vi] = binary.LittleEndian.Uint64(chunk[pos+valStart+vi*8:])
			}
			pos += fixed
			idx, isNew, err := t.findOrInsertPairEx(k0, k1, uint8(mask&3))
			if err != nil {
				return err
			}
			if isNew {
				t.initAggs(idx, mask, valBuf)
			} else {
				t.updateAggs(idx, mask, valBuf)
			}
		}
		return nil

	case radixShapeString:
		if p.dictPreAggStr {
			lenOff := maskBytes + 8
			fixed := p.fixedBytes
			for pos < n {
				if rowIter&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rowIter++
				_ = chunk[pos+fixed-1]
				isNull := chunk[pos] & 1
				rowCnt := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
				sStart := pos + fixed
				sEnd := sStart + strLen
				pos = sEnd
				idx, err := t.findOrInsertStr(chunk[sStart:sEnd], isNull)
				if err != nil {
					return err
				}
				t.counts[idx] += rowCnt
			}
			return nil
		}
		if p.dictPreAggStrAggs {
			numAggs := len(p.aggs)
			var stateStack [8]radixAggState
			var states []radixAggState
			if numAggs <= len(stateStack) {
				states = stateStack[:numAggs]
			} else {
				states = make([]radixAggState, numAggs)
			}
			fixed := p.fixedBytes
			lenOff := fixed - 4
			for pos < n {
				if rowIter&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rowIter++
				_ = chunk[pos+fixed-1]
				isNull := chunk[pos] & 1
				off := pos + 1
				for ai, spec := range p.aggs {
					cnt := int64(binary.LittleEndian.Uint64(chunk[off:]))
					off += 8
					var i64Val, hiVal int64
					if spec.wireBytes >= 16 {
						i64Val = int64(binary.LittleEndian.Uint64(chunk[off:]))
						off += 8
					}
					if spec.wireBytes == 24 {
						hiVal = int64(binary.LittleEndian.Uint64(chunk[off:]))
						off += 8
					}
					states[ai] = radixAggState{count: cnt, i64: i64Val, hi: hiVal}
				}
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
				sStart := pos + fixed
				sEnd := sStart + strLen
				pos = sEnd
				idx, err := t.findOrInsertStr(chunk[sStart:sEnd], isNull)
				if err != nil {
					return err
				}
				t.mergeAggStates(idx, states)
			}
			return nil
		}
		if p.dictPreAggStrNoAgg {
			fixed := p.fixedBytes
			for pos < n {
				if rowIter&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rowIter++
				_ = chunk[pos+fixed-1]
				isNull := chunk[pos] & 1
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+1:]))
				sStart := pos + fixed
				sEnd := sStart + strLen
				pos = sEnd
				if _, err := t.findOrInsertStr(chunk[sStart:sEnd], isNull); err != nil {
					return err
				}
			}
			return nil
		}
		lenOff := maskBytes + p.valInputCount*8
		fixed := p.fixedBytes
		for pos < n {
			if rowIter&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			_ = chunk[pos+fixed-1]
			var mask uint64
			if maskBytes == 1 {
				mask = uint64(chunk[pos])
			} else {
				mask = readNullMask(chunk[pos:], maskBytes)
			}
			for vi := 0; vi < p.valInputCount; vi++ {
				valBuf[vi] = binary.LittleEndian.Uint64(chunk[pos+maskBytes+vi*8:])
			}
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
			sStart := pos + fixed
			sEnd := sStart + strLen
			pos = sEnd
			idx, err := t.findOrInsertStr(chunk[sStart:sEnd], uint8(mask&1))
			if err != nil {
				return err
			}
			t.updateAggs(idx, mask, valBuf)
		}
		return nil

	case radixShapeInt64String:
		if p.countStarOnly {
			lenOff := maskBytes + 8
			preLenOff := preFixed - 4
			fixed := p.fixedBytes
			for pos < n {
				if rowIter&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rowIter++
				if preFlag != 0 && chunk[pos]&preFlag != 0 {
					_ = chunk[pos+preFixed-1]
					keyMask := chunk[pos] & 3
					k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
					rowCnt := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
					strLen := int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
					sStart := pos + preFixed
					sEnd := sStart + strLen
					pos = sEnd
					idx, err := t.findOrInsertI64Str(k0, chunk[sStart:sEnd], keyMask)
					if err != nil {
						return err
					}
					t.counts[idx] += rowCnt
					continue
				}
				_ = chunk[pos+fixed-1]
				keyMask := chunk[pos] & 3
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
				sStart := pos + fixed
				sEnd := sStart + strLen
				pos = sEnd
				idx, err := t.findOrInsertI64Str(k0, chunk[sStart:sEnd], keyMask)
				if err != nil {
					return err
				}
				t.counts[idx]++
			}
			return nil
		}
		valStart := maskBytes + 8
		lenOff := valStart + p.valInputCount*8
		preLenOff := preFixed - 4
		fixed := p.fixedBytes
		for pos < n {
			if rowIter&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			if preFlag != 0 && chunk[pos]&preFlag != 0 {
				_ = chunk[pos+preFixed-1]
				keyMask := chunk[pos] & 3
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				readPreAggStates(chunk[pos+valStart:], p.aggs, states)
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
				sStart := pos + preFixed
				sEnd := sStart + strLen
				pos = sEnd
				idx, err := t.findOrInsertI64Str(k0, chunk[sStart:sEnd], keyMask)
				if err != nil {
					return err
				}
				t.mergeAggStates(idx, states)
				continue
			}
			_ = chunk[pos+fixed-1]
			var mask uint64
			if maskBytes == 1 {
				mask = uint64(chunk[pos])
			} else {
				mask = readNullMask(chunk[pos:], maskBytes)
			}
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
			for vi := 0; vi < p.valInputCount; vi++ {
				valBuf[vi] = binary.LittleEndian.Uint64(chunk[pos+valStart+vi*8:])
			}
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
			sStart := pos + fixed
			sEnd := sStart + strLen
			pos = sEnd
			idx, err := t.findOrInsertI64Str(k0, chunk[sStart:sEnd], uint8(mask&3))
			if err != nil {
				return err
			}
			t.updateAggs(idx, mask, valBuf)
		}
		return nil

	case radixShapeInt64Int64String:
		if p.countStarOnly {
			lenOff := maskBytes + 16
			preLenOff := preFixed - 4
			fixed := p.fixedBytes
			for pos < n {
				if rowIter&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rowIter++
				if preFlag != 0 && chunk[pos]&preFlag != 0 {
					_ = chunk[pos+preFixed-1]
					keyMask := chunk[pos] & 7
					k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
					k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
					rowCnt := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+16:]))
					strLen := int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
					sStart := pos + preFixed
					sEnd := sStart + strLen
					pos = sEnd
					idx, err := t.findOrInsertI64I64Str(k0, k1, chunk[sStart:sEnd], keyMask)
					if err != nil {
						return err
					}
					t.counts[idx] += rowCnt
					continue
				}
				_ = chunk[pos+fixed-1]
				keyMask := chunk[pos] & 7
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
				sStart := pos + fixed
				sEnd := sStart + strLen
				pos = sEnd
				idx, err := t.findOrInsertI64I64Str(k0, k1, chunk[sStart:sEnd], keyMask)
				if err != nil {
					return err
				}
				t.counts[idx]++
			}
			return nil
		}
		valStart := maskBytes + 16
		lenOff := valStart + p.valInputCount*8
		preLenOff := preFixed - 4
		fixed := p.fixedBytes
		for pos < n {
			if rowIter&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			if preFlag != 0 && chunk[pos]&preFlag != 0 {
				_ = chunk[pos+preFixed-1]
				keyMask := chunk[pos] & 7
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
				k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
				readPreAggStates(chunk[pos+valStart:], p.aggs, states)
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
				sStart := pos + preFixed
				sEnd := sStart + strLen
				pos = sEnd
				idx, err := t.findOrInsertI64I64Str(k0, k1, chunk[sStart:sEnd], keyMask)
				if err != nil {
					return err
				}
				t.mergeAggStates(idx, states)
				continue
			}
			_ = chunk[pos+fixed-1]
			var mask uint64
			if maskBytes == 1 {
				mask = uint64(chunk[pos])
			} else {
				mask = readNullMask(chunk[pos:], maskBytes)
			}
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
			k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
			for vi := 0; vi < p.valInputCount; vi++ {
				valBuf[vi] = binary.LittleEndian.Uint64(chunk[pos+valStart+vi*8:])
			}
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
			sStart := pos + fixed
			sEnd := sStart + strLen
			pos = sEnd
			idx, err := t.findOrInsertI64I64Str(k0, k1, chunk[sStart:sEnd], uint8(mask&7))
			if err != nil {
				return err
			}
			t.updateAggs(idx, mask, valBuf)
		}
		return nil
	}
	return nil
}

func (t *radixPartTable) finalizeAggValue(entryIdx, ai int) Value {
	if t.plan.countStarOnly {
		return Int64Value(t.counts[entryIdx])
	}
	spec := t.plan.aggs[ai]
	st := &t.aggs[entryIdx*len(t.plan.aggs)+ai]
	switch spec.op {
	case AggCountStar, AggCount:
		return Int64Value(st.count)
	case AggSum:
		if st.count == 0 {
			if t.semantics == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)))
		}
		if (st.hi == 0 && st.i64 >= 0) || (st.hi == -1 && st.i64 < 0) {
			return Int64Value(st.i64)
		}
		sb := int128ToBigInt(uint64(st.i64), st.hi)
		if sb.IsInt64() {
			return Int64Value(sb.Int64())
		}
		if t.semantics != NullSemanticsMongo && sb.IsUint64() {
			return Uint64Value(sb.Uint64())
		}
		if t.exactSumStr {
			return StringValue(sb.String())
		}
		f, _ := new(big.Float).SetInt(sb).Float64()
		return Float64Value(f)
	case AggAvg:
		if st.count == 0 {
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)) / float64(st.count))
		}
		var sumF float64
		if (st.hi == 0 && st.i64 >= 0) || (st.hi == -1 && st.i64 < 0) {
			sumF = float64(st.i64)
		} else {
			sumF, _ = new(big.Float).SetInt(int128ToBigInt(uint64(st.i64), st.hi)).Float64()
		}
		return Float64Value(sumF / float64(st.count))
	case AggMin, AggMax:
		if st.count == 0 {
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)))
		}
		return Int64Value(st.i64)
	default:
		return NullValue()
	}
}

func (t *radixPartTable) fillTuple(entryIdx int, dst []Value, cloneStrings bool) {
	p := t.plan
	var k0Val, k1Val, strVal Value
	switch p.shape {
	case radixShapeInt64:
		e := &t.entI64[entryIdx]
		if e.isNull != 0 {
			k0Val = NullValue()
		} else {
			k0Val = Int64Value(e.key)
		}
	case radixShapeInt64Pair:
		e := &t.entPair[entryIdx]
		if e.nullMask&1 != 0 {
			k0Val = NullValue()
		} else {
			k0Val = Int64Value(e.k0)
		}
		if e.nullMask&2 != 0 {
			k1Val = NullValue()
		} else {
			k1Val = Int64Value(e.k1)
		}
	case radixShapeString:
		e := &t.entStr[entryIdx]
		if e.isNull != 0 {
			strVal = NullValue()
		} else {
			b := t.strArena[e.off : e.off+uint64(e.length)]
			if cloneStrings {
				strVal = StringValue(string(b))
			} else {
				strVal = StringBytesValue(b)
			}
		}
	case radixShapeInt64String:
		e := &t.entI64Str[entryIdx]
		if e.nullMask&1 != 0 {
			k0Val = NullValue()
		} else {
			k0Val = Int64Value(e.k0)
		}
		if e.nullMask&2 != 0 {
			strVal = NullValue()
		} else {
			b := t.strArena[e.off : e.off+uint64(e.length)]
			if cloneStrings {
				strVal = StringValue(string(b))
			} else {
				strVal = StringBytesValue(b)
			}
		}
	case radixShapeInt64Int64String:
		e := &t.entI64I64Str[entryIdx]
		if e.nullMask&1 != 0 {
			k0Val = NullValue()
		} else {
			k0Val = Int64Value(e.k0)
		}
		if e.nullMask&2 != 0 {
			k1Val = NullValue()
		} else {
			k1Val = Int64Value(e.k1)
		}
		if e.nullMask&4 != 0 {
			strVal = NullValue()
		} else {
			b := t.strArena[e.off : e.off+uint64(e.length)]
			if cloneStrings {
				strVal = StringValue(string(b))
			} else {
				strVal = StringBytesValue(b)
			}
		}
	}

	numKeys := len(p.origKeyRole)
	for i, role := range p.origKeyRole {
		switch role {
		case 0:
			dst[i] = k0Val
		case 1:
			dst[i] = k1Val
		default:
			dst[i] = strVal
		}
	}
	for ai := range p.aggs {
		dst[numKeys+ai] = t.finalizeAggValue(entryIdx, ai)
	}
}

func (t *radixPartTable) materializeEntryOwned(entryIdx int) []Value {
	row := make([]Value, len(t.plan.origKeyRole)+len(t.plan.aggs))
	t.fillTuple(entryIdx, row, true)
	return row
}

// readSlotValue reads a single group-tuple slot (group key or finalized aggregate)
// without materializing the rest of the tuple. String keys are returned uncloned
// (backed by t.strArena) matching fillTuple(..., false).
func (t *radixPartTable) readSlotValue(entryIdx, slot int) Value {
	p := t.plan
	numKeys := len(p.origKeyRole)
	if slot >= numKeys {
		return t.finalizeAggValue(entryIdx, slot-numKeys)
	}
	role := p.origKeyRole[slot]
	switch p.shape {
	case radixShapeInt64:
		e := &t.entI64[entryIdx]
		if e.isNull != 0 {
			return NullValue()
		}
		return Int64Value(e.key)
	case radixShapeInt64Pair:
		e := &t.entPair[entryIdx]
		if role == 0 {
			if e.nullMask&1 != 0 {
				return NullValue()
			}
			return Int64Value(e.k0)
		}
		if e.nullMask&2 != 0 {
			return NullValue()
		}
		return Int64Value(e.k1)
	case radixShapeString:
		e := &t.entStr[entryIdx]
		if e.isNull != 0 {
			return NullValue()
		}
		return StringBytesValue(t.strArena[e.off : e.off+uint64(e.length)])
	case radixShapeInt64String:
		e := &t.entI64Str[entryIdx]
		if role == 0 {
			if e.nullMask&1 != 0 {
				return NullValue()
			}
			return Int64Value(e.k0)
		}
		if e.nullMask&2 != 0 {
			return NullValue()
		}
		return StringBytesValue(t.strArena[e.off : e.off+uint64(e.length)])
	case radixShapeInt64Int64String:
		e := &t.entI64I64Str[entryIdx]
		switch role {
		case 0:
			if e.nullMask&1 != 0 {
				return NullValue()
			}
			return Int64Value(e.k0)
		case 1:
			if e.nullMask&2 != 0 {
				return NullValue()
			}
			return Int64Value(e.k1)
		default:
			if e.nullMask&4 != 0 {
				return NullValue()
			}
			return StringBytesValue(t.strArena[e.off : e.off+uint64(e.length)])
		}
	}
	return NullValue()
}

// ---------------------------------------------------------------------------
// Recursive re-partitioning of a chunk into sub-partitions
// ---------------------------------------------------------------------------

func repartitionRadixChunk(
	ctx context.Context,
	plan *radixGroupByPlan,
	chunk []byte,
	nextSeed uint64,
	shift uint,
	subBufs [][]byte,
	subCounts []int64,
	subBufLimit int,
	subStore *radixSpillStore,
) error {
	maskBytes := plan.nullMaskBytes
	pos := 0
	n := len(chunk)
	rowIter := 0

	var lenOff, preLenOff int
	if plan.hasStrKey {
		lenOff = plan.fixedBytes - 4
		preLenOff = plan.preAggFixedBytes - 4
	}
	preFlag := byte(plan.preAggBit)

	for pos < n {
		if rowIter&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rowIter++
		start := pos
		isPre := preFlag != 0 && chunk[pos]&preFlag != 0
		hdrBytes := plan.fixedBytes
		strLenOff := lenOff
		if isPre {
			hdrBytes = plan.preAggFixedBytes
			strLenOff = preLenOff
		}
		var h uint64
		switch plan.shape {
		case radixShapeInt64:
			isNull := (chunk[pos] & 1) != 0
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
			pos += hdrBytes
			h = radixHashInt64(k0, isNull, nextSeed)
		case radixShapeInt64Pair:
			keyMask := chunk[pos] & 3
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
			k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
			pos += hdrBytes
			h = radixHashInt64Pair(k0, k1, keyMask, nextSeed)
		case radixShapeString:
			isNull := (chunk[pos] & 1) != 0
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+strLenOff:]))
			sStart := pos + hdrBytes
			sEnd := sStart + strLen
			pos = sEnd
			h = radixHashString(chunk[sStart:sEnd], isNull, nextSeed)
		case radixShapeInt64String:
			keyMask := chunk[pos] & 3
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+strLenOff:]))
			sStart := pos + hdrBytes
			sEnd := sStart + strLen
			pos = sEnd
			h = radixHashInt64String(k0, chunk[sStart:sEnd], keyMask, nextSeed)
		case radixShapeInt64Int64String:
			keyMask := chunk[pos] & 7
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes:]))
			k1 := int64(binary.LittleEndian.Uint64(chunk[pos+maskBytes+8:]))
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+strLenOff:]))
			sStart := pos + hdrBytes
			sEnd := sStart + strLen
			pos = sEnd
			h = radixHashInt64Int64String(k0, k1, chunk[sStart:sEnd], keyMask, nextSeed)
		}
		sp := int(h >> shift)
		subBufs[sp] = append(subBufs[sp], chunk[start:pos]...)
		subCounts[sp]++
		if len(subBufs[sp]) >= subBufLimit {
			if err := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); err != nil {
				return err
			}
			subBufs[sp] = subBufs[sp][:0]
			subCounts[sp] = 0
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Phase 2 output collector (Unordered LIMIT / Bounded Top-K / Full Materialize)
// ---------------------------------------------------------------------------

type radixOutputMode uint8

const (
	radixOutAll radixOutputMode = iota
	radixOutUnorderedLimit
	radixOutTopK
)

type radixTopKItem struct {
	orderKeys []Value
	row       []Value
	partSeq   int64 // deterministic tie-break across partitions
	entryIdx  int
	memBytes  int64
}

type radixPartChunkRows struct {
	partSeq int64
	rows    [][]Value
}

type radixGlobalTopKBound struct {
	key0    Value
	partSeq int64
}

type radixPhase2Collector struct {
	cp          *CompiledPlan
	mode        radixOutputMode
	keep        int
	maxMem      int64
	foundGroups atomic.Int64
	totalGroups atomic.Int64
	activeHTMem atomic.Int64
	peakMem     atomic.Int64
	recSplits   atomic.Int64
	earlyStop   atomic.Bool
	globalBound atomic.Pointer[radixGlobalTopKBound]

	mu           sync.Mutex
	topKHeap     []radixTopKItem
	topKMem      int64
	partRows     []radixPartChunkRows
	collectedMem int64
}

func (c *radixPhase2Collector) observePeakMem(liveChunks int64) {
	cur := liveChunks + c.activeHTMem.Load()
	for {
		prev := c.peakMem.Load()
		if cur <= prev {
			return
		}
		if c.peakMem.CompareAndSwap(prev, cur) {
			return
		}
	}
}

func (c *radixPhase2Collector) compareTopK(aKeys []Value, aPart int64, aEntry int, bKeys []Value, bPart int64, bEntry int) int {
	for oi, ob := range c.cp.orderBy {
		cmp := CompareForSort(aKeys[oi], bKeys[oi], c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
		if cmp != 0 {
			return cmp
		}
	}
	if aPart < bPart {
		return -1
	}
	if aPart > bPart {
		return 1
	}
	if aEntry < bEntry {
		return -1
	}
	if aEntry > bEntry {
		return 1
	}
	return 0
}

func (c *radixPhase2Collector) pushGlobalTopKLocked(item radixTopKItem) error {
	h := c.topKHeap
	worse := func(i, j int) bool {
		return c.compareTopK(h[i].orderKeys, h[i].partSeq, h[i].entryIdx, h[j].orderKeys, h[j].partSeq, h[j].entryIdx) > 0
	}
	if len(h) < c.keep {
		c.topKMem += item.memBytes
		if c.maxMem > 0 && c.topKMem > c.maxMem {
			return ErrMemoryLimitExceeded
		}
		h = append(h, item)
		i := len(h) - 1
		for i > 0 {
			p := (i - 1) / 2
			if !worse(i, p) {
				break
			}
			h[i], h[p] = h[p], h[i]
			i = p
		}
		c.topKHeap = h
		if len(h) == c.keep && len(h[0].orderKeys) > 0 {
			c.globalBound.Store(&radixGlobalTopKBound{
				key0:    h[0].orderKeys[0],
				partSeq: h[0].partSeq,
			})
		}
		return nil
	}
	if c.compareTopK(item.orderKeys, item.partSeq, item.entryIdx, h[0].orderKeys, h[0].partSeq, h[0].entryIdx) < 0 {
		c.topKMem += item.memBytes - h[0].memBytes
		if c.maxMem > 0 && c.topKMem > c.maxMem {
			return ErrMemoryLimitExceeded
		}
		h[0] = item
		hn := len(h)
		i := 0
		for {
			l := 2*i + 1
			if l >= hn {
				break
			}
			best := l
			if r := l + 1; r < hn && worse(r, l) {
				best = r
			}
			if !worse(best, i) {
				break
			}
			h[i], h[best] = h[best], h[i]
			i = best
		}
		c.topKHeap = h
		if len(h[0].orderKeys) > 0 {
			c.globalBound.Store(&radixGlobalTopKBound{
				key0:    h[0].orderKeys[0],
				partSeq: h[0].partSeq,
			})
		}
	}
	return nil
}

// isInfallibleRadixExpr reports whether e is guaranteed not to return an
// evaluation error, allowing Top-K threshold pruning to skip entries before
// evaluating HAVING and secondary ORDER BY expressions.
func isInfallibleRadixExpr(e *CompiledExpr) bool {
	if e == nil {
		return true
	}
	switch e.kind {
	case ExprFieldRef:
		return e.slotIdx >= 0 && len(e.subPath) == 0
	case ExprLiteral:
		return true
	case ExprUnary:
		switch e.unOp {
		case OpNot, OpIsNull, OpIsNotNull:
			return isInfallibleRadixExpr(e.child)
		default:
			return false
		}
	case ExprBinary:
		switch e.binOp {
		case OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte,
			OpIsDistinctFrom, OpIsNotDistinctFrom,
			OpAnd, OpOr:
			return isInfallibleRadixExpr(e.left) && isInfallibleRadixExpr(e.right)
		default:
			return false
		}
	default:
		return false
	}
}

func tupleOwnedBytes(row []Value) int64 {
	b := int64(len(row)) * valueElemSize
	for i := range row {
		b += ValueApproxBytes(row[i])
	}
	return b
}

func (c *radixPhase2Collector) harvestTable(
	ctx context.Context,
	tbl *radixPartTable,
	partSeq int64,
	scratch *ExecutorScratch,
) error {
	n := tbl.count
	if n == 0 {
		return nil
	}
	c.totalGroups.Add(int64(n))
	cp := c.cp
	numCols := len(tbl.plan.origKeyRole) + len(tbl.plan.aggs)
	tupScratch := make([]Value, numCols)
	emptyMeta := RowMeta{}

	switch c.mode {
	case radixOutUnorderedLimit:
		var local [][]Value
		var localMem int64
		keep64 := int64(c.keep)
		for i := 0; i < n; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if c.foundGroups.Load() >= keep64 {
				c.earlyStop.Store(true)
				break
			}
			if cp.havingExpr != nil {
				tbl.fillTuple(i, tupScratch, false)
				ok, err := cp.havingExpr.EvalBool(tupScratch, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				scratch.RowArena.Reset()
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
			}
			row := tbl.materializeEntryOwned(i)
			localMem += tupleOwnedBytes(row)
			local = append(local, row)
			if c.foundGroups.Add(1) >= keep64 {
				c.earlyStop.Store(true)
				break
			}
		}
		if len(local) > 0 {
			c.mu.Lock()
			c.collectedMem += localMem
			if c.maxMem > 0 && c.collectedMem > c.maxMem {
				c.mu.Unlock()
				return ErrMemoryLimitExceeded
			}
			c.partRows = append(c.partRows, radixPartChunkRows{partSeq: partSeq, rows: local})
			c.mu.Unlock()
		}
		return nil

	case radixOutTopK:
		keep := c.keep
		if keep <= 0 {
			return nil
		}
		localCap := keep
		if n < localCap {
			localCap = n
		}
		keyScratch := make([]Value, len(cp.orderBy))
		type localTopK struct {
			entryIdx  int
			orderKeys []Value
			keyBytes  int64
		}
		lh := make([]localTopK, 0, localCap)
		worse := func(i, j int) bool {
			return c.compareTopK(lh[i].orderKeys, partSeq, lh[i].entryIdx, lh[j].orderKeys, partSeq, lh[j].entryIdx) > 0
		}

		// Classify direct-slot Top-K threshold pruning on orderBy[0] (both
		// aggregates and group keys) and direct multi-column orderBy slot reads.
		const (
			pruneNone uint8 = iota
			pruneAggCountStarOnly
			pruneAggCount
			pruneAggSumInt
			pruneAggSumFloat
			pruneAggAvgInt
			pruneAggAvgFloat
			pruneAggMinMaxInt
			pruneAggMinMaxFloat
			pruneKeyInt0
			pruneKeyInt1
			pruneKeyStr
		)
		var (
			pruneKind      uint8
			fastPruneAgg   int
			ob0Desc        bool
			ob0NullsLast   bool
			singleOrderBy  = len(cp.orderBy) == 1
			allDirectOrder = len(cp.orderBy) > 0
		)
		numAggs := len(tbl.plan.aggs)
		numKeys := len(tbl.plan.origKeyRole)
		allOrderInfallible := len(cp.orderBy) > 0
		for oi := range cp.orderBy {
			oe := cp.orderBy[oi].expr
			if !isInfallibleRadixExpr(oe) {
				allOrderInfallible = false
			}
			if oe == nil || oe.kind != ExprFieldRef || len(oe.subPath) != 0 || oe.slotIdx < 0 || oe.slotIdx >= numCols {
				allDirectOrder = false
			}
		}
		if allOrderInfallible && isInfallibleRadixExpr(cp.havingExpr) {
			ob0 := cp.orderBy[0]
			ob0Desc = ob0.desc
			ob0NullsLast = ob0.nullsLast
			if ob0.expr != nil && ob0.expr.kind == ExprFieldRef && len(ob0.expr.subPath) == 0 {
				slot := ob0.expr.slotIdx
				if slot >= numKeys && slot < numKeys+numAggs {
					fastPruneAgg = slot - numKeys
					if tbl.plan.countStarOnly {
						pruneKind = pruneAggCountStarOnly
					} else {
						spec := tbl.plan.aggs[fastPruneAgg]
						switch spec.op {
						case AggCountStar, AggCount:
							pruneKind = pruneAggCount
						case AggSum:
							if spec.isFloat {
								pruneKind = pruneAggSumFloat
							} else {
								pruneKind = pruneAggSumInt
							}
						case AggAvg:
							if spec.isFloat {
								pruneKind = pruneAggAvgFloat
							} else {
								pruneKind = pruneAggAvgInt
							}
						case AggMin, AggMax:
							if spec.isFloat {
								pruneKind = pruneAggMinMaxFloat
							} else {
								pruneKind = pruneAggMinMaxInt
							}
						}
					}
				} else if slot >= 0 && slot < numKeys {
					switch tbl.plan.origKeyRole[slot] {
					case 0:
						pruneKind = pruneKeyInt0
					case 1:
						pruneKind = pruneKeyInt1
					default:
						pruneKind = pruneKeyStr
					}
				}
			}
		}

		// Scalar-hoisted effective Top-K threshold combining the local heap root
		// (when full) and the monotonic cross-partition global Top-K bound.
		var (
			threshActive  bool
			threshKind    ValueKind
			threshI64     int64
			threshF64     float64
			threshStr     string
			threshPruneEq bool
			sem           = cp.opts.NullSemantics
		)
		setThresh := func(k Value, pruneEq bool) {
			threshActive = true
			threshKind = k.Kind
			threshI64 = k.I64
			threshF64 = k.F64
			if k.Kind == KindString {
				threshStr = k.AsString()
			} else {
				threshStr = ""
			}
			threshPruneEq = pruneEq
		}
		refreshThresh := func(gb *radixGlobalTopKBound) {
			hasLocal := len(lh) == keep
			hasGlobal := gb != nil
			switch {
			case hasLocal && hasGlobal:
				cmp := CompareForSort(lh[0].orderKeys[0], gb.key0, sem, ob0Desc, ob0NullsLast)
				if cmp < 0 {
					setThresh(lh[0].orderKeys[0], singleOrderBy)
				} else if cmp > 0 {
					setThresh(gb.key0, singleOrderBy && partSeq > gb.partSeq)
				} else {
					setThresh(lh[0].orderKeys[0], singleOrderBy)
				}
			case hasLocal:
				setThresh(lh[0].orderKeys[0], singleOrderBy)
			case hasGlobal:
				setThresh(gb.key0, singleOrderBy && partSeq > gb.partSeq)
			default:
				threshActive = false
			}
		}
		if pruneKind != pruneNone {
			refreshThresh(c.globalBound.Load())
		}

		pruneInt64 := func(v int64, isNull bool) bool {
			if isNull {
				if threshKind == KindNull {
					return threshPruneEq
				}
				return ob0NullsLast
			}
			if threshKind == KindNull {
				return !ob0NullsLast
			}
			if threshKind == KindInt64 {
				if ob0Desc {
					return v < threshI64 || (threshPruneEq && v == threshI64)
				}
				return v > threshI64 || (threshPruneEq && v == threshI64)
			}
			return false
		}
		pruneFloat64 := func(f float64, isNull bool) bool {
			if isNull {
				if threshKind == KindNull {
					return threshPruneEq
				}
				return ob0NullsLast
			}
			if threshKind == KindNull {
				return !ob0NullsLast
			}
			if threshKind == KindFloat64 && f == f && threshF64 == threshF64 {
				if ob0Desc {
					return f < threshF64 || (threshPruneEq && f == threshF64)
				}
				return f > threshF64 || (threshPruneEq && f == threshF64)
			}
			return false
		}
		pruneStr := func(sb []byte, isNull bool) bool {
			if isNull {
				if threshKind == KindNull {
					return threshPruneEq
				}
				return ob0NullsLast
			}
			if threshKind == KindNull {
				return !ob0NullsLast
			}
			if threshKind == KindString {
				if ob0Desc {
					return string(sb) < threshStr || (threshPruneEq && string(sb) == threshStr)
				}
				return string(sb) > threshStr || (threshPruneEq && string(sb) == threshStr)
			}
			return false
		}

		var lhMem int64
		counts := tbl.counts
		aggs := tbl.aggs
		isMongo := tbl.semantics == NullSemanticsMongo
		for i := 0; i < n; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
				if i&4095 == 0 && i > 0 && pruneKind != pruneNone {
					refreshThresh(c.globalBound.Load())
				}
			}
			if threshActive {
				switch pruneKind {
				case pruneAggCountStarOnly:
					if threshKind == KindInt64 {
						v := counts[i]
						if ob0Desc {
							if v < threshI64 || (threshPruneEq && v == threshI64) {
								continue
							}
						} else if v > threshI64 || (threshPruneEq && v == threshI64) {
							continue
						}
					}
				case pruneAggCount:
					if threshKind == KindInt64 {
						v := aggs[i*numAggs+fastPruneAgg].count
						if ob0Desc {
							if v < threshI64 || (threshPruneEq && v == threshI64) {
								continue
							}
						} else if v > threshI64 || (threshPruneEq && v == threshI64) {
							continue
						}
					}
				case pruneAggSumInt:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if isMongo {
							if pruneInt64(0, false) {
								continue
							}
						} else if pruneInt64(0, true) {
							continue
						}
					} else if (st.hi == 0 && st.i64 >= 0) || (st.hi == -1 && st.i64 < 0) {
						if pruneInt64(st.i64, false) {
							continue
						}
					}
				case pruneAggSumFloat:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if isMongo {
							if pruneInt64(0, false) {
								continue
							}
						} else if pruneFloat64(0, true) {
							continue
						}
					} else if pruneFloat64(math.Float64frombits(uint64(st.i64)), false) {
						continue
					}
				case pruneAggAvgInt:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if pruneFloat64(0, true) {
							continue
						}
					} else if (st.hi == 0 && st.i64 >= 0) || (st.hi == -1 && st.i64 < 0) {
						if pruneFloat64(float64(st.i64)/float64(st.count), false) {
							continue
						}
					}
				case pruneAggAvgFloat:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if pruneFloat64(0, true) {
							continue
						}
					} else if pruneFloat64(math.Float64frombits(uint64(st.i64))/float64(st.count), false) {
						continue
					}
				case pruneAggMinMaxInt:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if pruneInt64(0, true) {
							continue
						}
					} else if pruneInt64(st.i64, false) {
						continue
					}
				case pruneAggMinMaxFloat:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if pruneFloat64(0, true) {
							continue
						}
					} else if pruneFloat64(math.Float64frombits(uint64(st.i64)), false) {
						continue
					}
				case pruneKeyInt0:
					switch tbl.plan.shape {
					case radixShapeInt64:
						e := &tbl.entI64[i]
						if pruneInt64(e.key, e.isNull != 0) {
							continue
						}
					case radixShapeInt64Pair:
						e := &tbl.entPair[i]
						if pruneInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					case radixShapeInt64String:
						e := &tbl.entI64Str[i]
						if pruneInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					case radixShapeInt64Int64String:
						e := &tbl.entI64I64Str[i]
						if pruneInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					}
				case pruneKeyInt1:
					switch tbl.plan.shape {
					case radixShapeInt64Pair:
						e := &tbl.entPair[i]
						if pruneInt64(e.k1, e.nullMask&2 != 0) {
							continue
						}
					case radixShapeInt64Int64String:
						e := &tbl.entI64I64Str[i]
						if pruneInt64(e.k1, e.nullMask&2 != 0) {
							continue
						}
					}
				case pruneKeyStr:
					switch tbl.plan.shape {
					case radixShapeString:
						e := &tbl.entStr[i]
						var sb []byte
						if e.isNull == 0 {
							sb = tbl.strArena[e.off : e.off+uint64(e.length)]
						}
						if pruneStr(sb, e.isNull != 0) {
							continue
						}
					case radixShapeInt64String:
						e := &tbl.entI64Str[i]
						var sb []byte
						if e.nullMask&2 == 0 {
							sb = tbl.strArena[e.off : e.off+uint64(e.length)]
						}
						if pruneStr(sb, e.nullMask&2 != 0) {
							continue
						}
					case radixShapeInt64Int64String:
						e := &tbl.entI64I64Str[i]
						var sb []byte
						if e.nullMask&4 == 0 {
							sb = tbl.strArena[e.off : e.off+uint64(e.length)]
						}
						if pruneStr(sb, e.nullMask&4 != 0) {
							continue
						}
					}
				}
			}

			if cp.havingExpr != nil {
				tbl.fillTuple(i, tupScratch, false)
				ok, err := cp.havingExpr.EvalBool(tupScratch, emptyMeta, &scratch.RowArena, sem)
				scratch.RowArena.Reset()
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				for oi, ob := range cp.orderBy {
					v, err := ob.expr.Eval(tupScratch, emptyMeta, &scratch.RowArena, sem)
					if err != nil {
						scratch.RowArena.Reset()
						return err
					}
					keyScratch[oi] = v
				}
			} else if allDirectOrder {
				for oi, ob := range cp.orderBy {
					keyScratch[oi] = tbl.readSlotValue(i, ob.expr.slotIdx)
				}
			} else {
				tbl.fillTuple(i, tupScratch, false)
				for oi, ob := range cp.orderBy {
					v, err := ob.expr.Eval(tupScratch, emptyMeta, &scratch.RowArena, sem)
					if err != nil {
						scratch.RowArena.Reset()
						return err
					}
					keyScratch[oi] = v
				}
			}
			if len(lh) < keep {
				owned := make([]Value, len(cp.orderBy))
				kb := int64(len(owned)) * valueElemSize
				for oi := range owned {
					owned[oi] = CloneValueOwned(keyScratch[oi])
					kb += ValueApproxBytes(owned[oi])
				}
				if !allDirectOrder || cp.havingExpr != nil {
					scratch.RowArena.Reset()
				}
				lhMem += kb
				if c.maxMem > 0 && lhMem > c.maxMem {
					return ErrMemoryLimitExceeded
				}
				lh = append(lh, localTopK{entryIdx: i, orderKeys: owned, keyBytes: kb})
				idx := len(lh) - 1
				for idx > 0 {
					p := (idx - 1) / 2
					if !worse(idx, p) {
						break
					}
					lh[idx], lh[p] = lh[p], lh[idx]
					idx = p
				}
				if len(lh) == keep && pruneKind != pruneNone {
					refreshThresh(c.globalBound.Load())
				}
				continue
			}
			if c.compareTopK(keyScratch, partSeq, i, lh[0].orderKeys, partSeq, lh[0].entryIdx) < 0 {
				owned := lh[0].orderKeys
				var newKB int64 = int64(len(owned)) * valueElemSize
				for oi := range owned {
					owned[oi] = CloneValueOwned(keyScratch[oi])
					newKB += ValueApproxBytes(owned[oi])
				}
				if !allDirectOrder || cp.havingExpr != nil {
					scratch.RowArena.Reset()
				}
				lhMem += newKB - lh[0].keyBytes
				if c.maxMem > 0 && lhMem > c.maxMem {
					return ErrMemoryLimitExceeded
				}
				lh[0] = localTopK{entryIdx: i, orderKeys: owned, keyBytes: newKB}
				hn := len(lh)
				idx := 0
				for {
					l := 2*idx + 1
					if l >= hn {
						break
					}
					best := l
					if r := l + 1; r < hn && worse(r, l) {
						best = r
					}
					if !worse(best, idx) {
						break
					}
					lh[idx], lh[best] = lh[best], lh[idx]
					idx = best
				}
				if pruneKind != pruneNone {
					refreshThresh(c.globalBound.Load())
				}
			} else if !allDirectOrder || cp.havingExpr != nil {
				scratch.RowArena.Reset()
			}
		}
		if len(lh) == 0 {
			return nil
		}
		// Final check against the latest global bound before materializing owned
		// tuples so entries already beaten by other partitions skip allocation.
		gbFinal := c.globalBound.Load()
		winners := make([]radixTopKItem, 0, len(lh))
		for _, item := range lh {
			if gbFinal != nil && len(item.orderKeys) > 0 {
				cmp := CompareForSort(item.orderKeys[0], gbFinal.key0, sem, cp.orderBy[0].desc, cp.orderBy[0].nullsLast)
				if cmp > 0 || (cmp == 0 && singleOrderBy && partSeq > gbFinal.partSeq) {
					continue
				}
			}
			row := tbl.materializeEntryOwned(item.entryIdx)
			winners = append(winners, radixTopKItem{
				orderKeys: item.orderKeys,
				row:       row,
				partSeq:   partSeq,
				entryIdx:  item.entryIdx,
				memBytes:  item.keyBytes + tupleOwnedBytes(row),
			})
		}
		if len(winners) == 0 {
			return nil
		}
		c.mu.Lock()
		for _, w := range winners {
			if err := c.pushGlobalTopKLocked(w); err != nil {
				c.mu.Unlock()
				return err
			}
		}
		c.mu.Unlock()
		return nil

	default: // radixOutAll
		local := make([][]Value, 0, min(n, 1024))
		var localMem int64
		var valSlab []Value
		slabPos := 0
		for i := 0; i < n; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if cp.havingExpr != nil {
				tbl.fillTuple(i, tupScratch, false)
				ok, err := cp.havingExpr.EvalBool(tupScratch, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				scratch.RowArena.Reset()
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
			}
			if slabPos+numCols > len(valSlab) {
				rem := n - i
				if rem > 256 {
					rem = 256
				}
				valSlab = make([]Value, rem*numCols)
				slabPos = 0
			}
			row := valSlab[slabPos : slabPos+numCols : slabPos+numCols]
			slabPos += numCols
			tbl.fillTuple(i, row, true)
			localMem += tupleOwnedBytes(row)
			if c.maxMem > 0 && localMem > c.maxMem {
				return ErrMemoryLimitExceeded
			}
			local = append(local, row)
		}
		if len(local) > 0 {
			c.mu.Lock()
			c.collectedMem += localMem
			if c.maxMem > 0 && c.collectedMem > c.maxMem {
				c.mu.Unlock()
				return ErrMemoryLimitExceeded
			}
			c.partRows = append(c.partRows, radixPartChunkRows{partSeq: partSeq, rows: local})
			c.mu.Unlock()
		}
		return nil
	}
}

// ---------------------------------------------------------------------------
// Phase 1 batch ingestion helpers
// ---------------------------------------------------------------------------

func batchMatchesRadixPlan(batch *collections.ProjectedColumnBatch, plan *radixGroupByPlan) bool {
	n := batch.Rows
	for i := 0; i < plan.numIntKeys; i++ {
		src := plan.intKeys[i]
		if src.colSlot < 0 || src.colSlot >= len(batch.Columns) {
			return false
		}
		c := &batch.Columns[src.colSlot]
		if src.isExtract {
			if src.isStrExtract {
				if !stringColReady(c, n) {
					return false
				}
			} else if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != n {
				return false
			}
		} else {
			if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != n {
				return false
			}
		}
	}
	if plan.hasStrKey {
		if plan.strKeySlot < 0 || plan.strKeySlot >= len(batch.Columns) {
			return false
		}
		if !stringColReady(&batch.Columns[plan.strKeySlot], n) {
			return false
		}
	}
	for _, inp := range plan.aggInputs {
		if inp.colSlot < 0 || inp.colSlot >= len(batch.Columns) {
			return false
		}
		c := &batch.Columns[inp.colSlot]
		if inp.needVal {
			if inp.isFloat {
				if c.Kind != collections.ProjectedColumnFloat64 || len(c.Float64s) != n {
					return false
				}
			} else {
				if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != n {
					return false
				}
			}
		}
	}
	return true
}

func radixDictLen(c *collections.ProjectedColumnSlice) int {
	if c.DictBytes != nil {
		return len(c.DictBytes)
	}
	if len(c.DictOffsets) > 1 {
		return len(c.DictOffsets) - 1
	}
	if c.Dict != nil {
		return len(c.Dict)
	}
	return 0
}

func radixDictEntry(c *collections.ProjectedColumnSlice, code uint32) (sb []byte, ss string, useStr bool) {
	if c.DictBytes != nil {
		return c.DictBytes[code], "", false
	}
	if len(c.DictOffsets) > 1 {
		return c.DictArena[c.DictOffsets[code]:c.DictOffsets[code+1]], "", false
	}
	return nil, c.Dict[code], true
}

func stringColReady(c *collections.ProjectedColumnSlice, n int) bool {
	if c.Kind != collections.ProjectedColumnString {
		return false
	}
	if c.DictBytes != nil || len(c.DictOffsets) > 1 || c.Dict != nil {
		return len(c.DictCodes) == n
	}
	return len(c.Strings) == n
}

type radixHoistedIntKey struct {
	int64s       []int64
	valid        []bool
	missing      []bool
	dictCodes    []int64
	lutVals      []int64
	lutNulls     []uint8
	strings      []string
	extractField extractFieldKind
	hasNull      bool
	isExtract    bool
	hasLUT       bool
	isStrExtract bool
}

func hoistRadixIntKey(
	c *collections.ProjectedColumnSlice,
	src radixIntKeySource,
	hasLUT bool,
	lutVals []int64,
	lutNulls []uint8,
) radixHoistedIntKey {
	return radixHoistedIntKey{
		int64s:       c.Int64s,
		valid:        c.Valid,
		missing:      c.Missing,
		dictCodes:    c.DictCodes,
		lutVals:      lutVals,
		lutNulls:     lutNulls,
		strings:      c.Strings,
		extractField: src.extractField,
		hasNull:      c.Valid != nil || c.Missing != nil,
		isExtract:    src.isExtract,
		hasLUT:       hasLUT,
		isStrExtract: src.isStrExtract,
	}
}

func (k *radixHoistedIntKey) read(r int) (int64, bool) {
	if k.hasNull && ((k.missing != nil && k.missing[r]) || (k.valid != nil && !k.valid[r])) {
		return 0, true
	}
	if !k.isExtract {
		return k.int64s[r], false
	}
	if k.hasLUT {
		code := k.dictCodes[r]
		if uint32(code) >= uint32(len(k.lutVals)) || k.lutNulls[code] != 0 {
			return 0, true
		}
		return k.lutVals[code], false
	}
	if k.isStrExtract {
		return evalRadixExtractBytes(k.extractField, []byte(k.strings[r]))
	}
	return evalRadixExtractInt64(k.extractField, k.int64s[r])
}

type radixHoistedStrKey struct {
	dictBytes   [][]byte
	dictArena   []byte
	dictOffsets []uint32
	dict        []string
	dictCodes   []int64
	strings     []string
	valid       []bool
	missing     []bool
	hasNull     bool
	kind        uint8 // 0 = DictBytes, 1 = FlatDict (DictArena+DictOffsets), 2 = Dict, 3 = Strings
}

func hoistRadixStrKey(c *collections.ProjectedColumnSlice) radixHoistedStrKey {
	var kind uint8
	if c.DictBytes != nil {
		kind = 0
	} else if len(c.DictOffsets) > 1 {
		kind = 1
	} else if c.Dict != nil {
		kind = 2
	} else {
		kind = 3
	}
	return radixHoistedStrKey{
		dictBytes:   c.DictBytes,
		dictArena:   c.DictArena,
		dictOffsets: c.DictOffsets,
		dict:        c.Dict,
		dictCodes:   c.DictCodes,
		strings:     c.Strings,
		valid:       c.Valid,
		missing:     c.Missing,
		hasNull:     c.Valid != nil || c.Missing != nil,
		kind:        kind,
	}
}

func (s *radixHoistedStrKey) read(r int) (strBytes []byte, strVal string, useStr bool, isNull bool) {
	if s.hasNull && ((s.missing != nil && s.missing[r]) || (s.valid != nil && !s.valid[r])) {
		return nil, "", false, true
	}
	switch s.kind {
	case 0:
		code := s.dictCodes[r]
		if uint32(code) >= uint32(len(s.dictBytes)) {
			return nil, "", false, true
		}
		return s.dictBytes[code], "", false, false
	case 1:
		code := s.dictCodes[r]
		if uint32(code) >= uint32(len(s.dictOffsets)-1) {
			return nil, "", false, true
		}
		return s.dictArena[s.dictOffsets[code]:s.dictOffsets[code+1]], "", false, false
	case 2:
		code := s.dictCodes[r]
		if uint32(code) >= uint32(len(s.dict)) {
			return nil, "", false, true
		}
		return nil, s.dict[code], true, false
	default:
		return nil, s.strings[r], true, false
	}
}

type radixHoistedAggInput struct {
	int64s   []int64
	float64s []float64
	valid    []bool
	missing  []bool
	hasNull  bool
	isFloat  bool
	needVal  bool
	nullBit  uint64
}

func hoistRadixAggInputs(batch *collections.ProjectedColumnBatch, plan *radixGroupByPlan, dst []radixHoistedAggInput) bool {
	anyNull := false
	for j, inp := range plan.aggInputs {
		ac := &batch.Columns[inp.colSlot]
		hasNull := ac.Valid != nil || ac.Missing != nil
		if hasNull {
			anyNull = true
		}
		dst[j] = radixHoistedAggInput{
			int64s:   ac.Int64s,
			float64s: ac.Float64s,
			valid:    ac.Valid,
			missing:  ac.Missing,
			hasNull:  hasNull,
			isFloat:  inp.isFloat,
			needVal:  inp.needVal,
			nullBit:  uint64(1) << (plan.aggNullBase + uint(j)),
		}
	}
	return anyNull
}

func accumulateRowIntoAggStates(
	dst []radixAggState,
	aggs []radixAggSpec,
	hAggs []radixHoistedAggInput,
	r int,
	sem NullSemantics,
) {
	for ai, spec := range aggs {
		st := &dst[ai]
		if spec.op == AggCountStar {
			st.count++
			continue
		}
		hi := &hAggs[spec.inputIdx]
		if hi.hasNull && ((hi.missing != nil && hi.missing[r]) || (hi.valid != nil && !hi.valid[r])) {
			continue
		}
		if spec.op == AggCount {
			st.count++
			continue
		}
		if !spec.isFloat {
			v := hi.int64s[r]
			switch spec.op {
			case AggSum, AggAvg:
				prev := uint64(st.i64)
				next := prev + uint64(v)
				st.i64 = int64(next)
				if next < prev {
					st.hi++
				}
				if v < 0 {
					st.hi--
				}
				st.count++
			case AggMin:
				if st.count == 0 || v < st.i64 {
					st.i64 = v
				}
				st.count++
			case AggMax:
				if st.count == 0 || v > st.i64 {
					st.i64 = v
				}
				st.count++
			}
		} else {
			f := hi.float64s[r]
			raw := math.Float64bits(f)
			switch spec.op {
			case AggSum, AggAvg:
				if sem == NullSemanticsMongo || !math.IsNaN(f) {
					cur := math.Float64frombits(uint64(st.i64))
					if st.count == 0 {
						cur = 0
					}
					st.i64 = int64(math.Float64bits(cur + f))
					st.count++
				}
			case AggMin:
				if st.count == 0 {
					st.i64 = int64(raw)
				} else {
					cur := math.Float64frombits(uint64(st.i64))
					if f == f && cur == cur {
						if f < cur {
							st.i64 = int64(raw)
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp < 0 {
						st.i64 = int64(raw)
					}
				}
				st.count++
			case AggMax:
				if st.count == 0 {
					st.i64 = int64(raw)
				} else {
					cur := math.Float64frombits(uint64(st.i64))
					if f == f && cur == cur {
						if f > cur {
							st.i64 = int64(raw)
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp > 0 {
						st.i64 = int64(raw)
					}
				}
				st.count++
			}
		}
	}
}

func writePreAggStrStates(dst []byte, isNull byte, aggs []radixAggSpec, states []radixAggState, sb []byte, ss string, useStr bool) {
	dst[0] = isNull
	off := 1
	for ai, spec := range aggs {
		st := states[ai]
		binary.LittleEndian.PutUint64(dst[off:], uint64(st.count))
		off += 8
		if spec.wireBytes >= 16 {
			binary.LittleEndian.PutUint64(dst[off:], uint64(st.i64))
			off += 8
		}
		if spec.wireBytes == 24 {
			binary.LittleEndian.PutUint64(dst[off:], uint64(st.hi))
			off += 8
		}
	}
	if isNull != 0 {
		binary.LittleEndian.PutUint32(dst[off:], 0)
	} else if useStr {
		binary.LittleEndian.PutUint32(dst[off:], uint32(len(ss)))
		copy(dst[off+4:], ss)
	} else {
		binary.LittleEndian.PutUint32(dst[off:], uint32(len(sb)))
		copy(dst[off+4:], sb)
	}
}

// prepareExtractLUT precomputes extract(field FROM dict[code]) once per part
// when an extract key's source column is dictionary-encoded (Q18 EventTime!).
func prepareExtractLUT(c *collections.ProjectedColumnSlice, field extractFieldKind, vals *[]int64, nulls *[]uint8) bool {
	if c.Kind != collections.ProjectedColumnString {
		return false
	}
	dictLen := radixDictLen(c)
	if dictLen == 0 {
		return false
	}
	if cap(*vals) < dictLen {
		*vals = make([]int64, dictLen)
		*nulls = make([]uint8, dictLen)
	} else {
		*vals = (*vals)[:dictLen]
		*nulls = (*nulls)[:dictLen]
	}
	vs := *vals
	ns := *nulls
	if c.DictBytes != nil {
		for ci, b := range c.DictBytes {
			v, isNull := evalRadixExtractBytes(field, b)
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	} else if len(c.DictOffsets) > 1 {
		arena := c.DictArena
		offs := c.DictOffsets
		for ci := 0; ci < dictLen; ci++ {
			v, isNull := evalRadixExtractBytes(field, arena[offs[ci]:offs[ci+1]])
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	} else {
		for ci, s := range c.Dict {
			v, isNull := evalRadixExtractBytes(field, []byte(s))
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	}
	return true
}

func (cp *CompiledPlan) tryLocalPreAggBatch(
	ctx context.Context,
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	bufLimit int,
	perWorkerPreAggBudget int64,
	hasExtLUT [2]bool,
	filtered bool,
	matched []int,
) (done bool, startRow int, remMatched []int, err error) {
	if !plan.supportsLocalPreAgg {
		return false, 0, matched, nil
	}
	var sc *collections.ProjectedColumnSlice
	var strCodes []int64
	var scValid, scMissing []bool
	var strNullable bool
	var uDict uint32
	isDictShape := plan.shape == radixShapeInt64String || plan.shape == radixShapeInt64Int64String
	if isDictShape {
		sc = &batch.Columns[plan.strKeySlot]
		dLen := radixDictLen(sc)
		if dLen <= 0 {
			return false, 0, matched, nil
		}
		strCodes = sc.DictCodes
		scValid = sc.Valid
		scMissing = sc.Missing
		strNullable = scValid != nil || scMissing != nil
		uDict = uint32(dLen)
	}

	if w.localPreAgg == nil {
		w.localPreAgg = acquireRadixLocalPreAgg(plan, cp.opts.NullSemantics, perWorkerPreAggBudget)
	}
	lp := w.localPreAgg
	if lp.disabled {
		return false, 0, matched, nil
	}

	if isDictShape {
		if lp.partSkipLeft > 0 {
			lp.partSkipLeft--
			return false, 0, matched, nil
		}
	} else {
		rowCount := batch.Rows
		if filtered {
			rowCount = len(matched)
		}
		if lp.bypassLeft > 0 {
			if lp.bypassLeft >= rowCount {
				lp.bypassLeft -= rowCount
				return false, 0, matched, nil
			}
			lp.bypassLeft = 0
		}
	}

	var hk0, hk1 radixHoistedIntKey
	if plan.numIntKeys >= 1 {
		hk0 = hoistRadixIntKey(&batch.Columns[plan.intKeys[0].colSlot], plan.intKeys[0], hasExtLUT[0], w.extractVals[0], w.extractNull[0])
	}
	if plan.numIntKeys == 2 {
		hk1 = hoistRadixIntKey(&batch.Columns[plan.intKeys[1].colSlot], plan.intKeys[1], hasExtLUT[1], w.extractVals[1], w.extractNull[1])
	}

	numAggs := len(plan.aggs)
	var hAggStack [8]radixHoistedAggInput
	var hAggs []radixHoistedAggInput
	if !plan.countStarOnly && numAggs > 0 {
		if len(plan.aggInputs) <= len(hAggStack) {
			hAggs = hAggStack[:len(plan.aggInputs)]
		} else {
			hAggs = make([]radixHoistedAggInput, len(plan.aggInputs))
		}
		hoistRadixAggInputs(batch, plan, hAggs)
	}

	sem := cp.opts.NullSemantics
	aggs := plan.aggs
	countStarOnly := plan.countStarOnly

	flushLP := func() error {
		if isDictShape {
			return w.flushLocalPreAggDictPart(ctx, sc, store, shift, bufLimit)
		}
		return w.flushLocalPreAggCrossPart(ctx, store, shift, bufLimit)
	}

	triggerBypass := func() {
		if isDictShape {
			if lp.partSkipStep == 0 {
				lp.partSkipStep = 1
			} else {
				lp.partSkipStep = min(lp.partSkipStep*2, radixLocalPreAggPartSkipMax)
			}
			lp.partSkipLeft = lp.partSkipStep
		} else {
			lp.bypassLeft = lp.bypassStep
			lp.bypassStep = min(lp.bypassStep*2, radixLocalPreAggBypassMax)
		}
	}

	ingestRow := func(r int) (bypassNow bool, err error) {
		var idx int
		var isNew bool
		switch plan.shape {
		case radixShapeInt64:
			k0, isNull := hk0.read(r)
			var nm uint8
			if isNull {
				nm = 1
				k0 = 0
			}
			idx, isNew = lp.findOrInsertI64(k0, nm)
		case radixShapeInt64Pair:
			k0, n0 := hk0.read(r)
			k1, n1 := hk1.read(r)
			var nm uint8
			if n0 {
				nm |= 1
				k0 = 0
			}
			if n1 {
				nm |= 2
				k1 = 0
			}
			idx, isNew = lp.findOrInsertPair(k0, k1, nm)
		case radixShapeInt64String:
			k0, n0 := hk0.read(r)
			var nm uint8
			if n0 {
				nm |= 1
				k0 = 0
			}
			var code uint32
			if strNullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
				nm |= 2
			} else if uc := uint32(strCodes[r]); uc < uDict {
				code = uc
			} else {
				nm |= 2
			}
			idx, isNew = lp.findOrInsertI64Dict(k0, code, nm)
		case radixShapeInt64Int64String:
			k0, n0 := hk0.read(r)
			k1, n1 := hk1.read(r)
			var nm uint8
			if n0 {
				nm |= 1
				k0 = 0
			}
			if n1 {
				nm |= 2
				k1 = 0
			}
			var code uint32
			if strNullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
				nm |= 4
			} else if uc := uint32(strCodes[r]); uc < uDict {
				code = uc
			} else {
				nm |= 4
			}
			idx, isNew = lp.findOrInsertI64I64Dict(k0, k1, code, nm)
		}

		if countStarOnly {
			if isNew {
				lp.counts[idx] = 1
			} else {
				lp.counts[idx]++
			}
		} else if numAggs > 0 {
			base := idx * numAggs
			dst := lp.aggs[base : base+numAggs]
			if isNew {
				clear(dst)
			}
			accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
		}

		lp.windowRows++
		if !isNew {
			return false, nil
		}

		if !lp.earlyChecked && lp.count == lp.earlyCheck {
			lp.earlyChecked = true
			if lp.windowRows*4 < lp.count*5 {
				if err := flushLP(); err != nil {
					return false, err
				}
				triggerBypass()
				return true, nil
			}
		}
		if lp.count == lp.maxEntries {
			lowHitRate := lp.windowRows*3 < lp.maxEntries*4
			if err := flushLP(); err != nil {
				return false, err
			}
			if lowHitRate {
				triggerBypass()
				return true, nil
			}
			if isDictShape {
				lp.partSkipStep = 0
			} else {
				lp.bypassStep = radixLocalPreAggBypassInit
			}
		}
		return false, nil
	}

	if filtered {
		for i, r := range matched {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			bypass, err := ingestRow(r)
			if err != nil {
				return false, 0, nil, err
			}
			if bypass {
				return false, 0, matched[i+1:], nil
			}
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			bypass, err := ingestRow(r)
			if err != nil {
				return false, 0, nil, err
			}
			if bypass {
				return false, r + 1, nil, nil
			}
		}
	}

	if isDictShape {
		if err := w.flushLocalPreAggDictPart(ctx, sc, store, shift, bufLimit); err != nil {
			return false, 0, nil, err
		}
		lp.partSkipStep = 0
	}
	return true, 0, nil, nil
}

func (cp *CompiledPlan) partitionBatchRadix(
	ctx context.Context,
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	bufLimit int,
	perWorkerPreAggBudget int64, // < 0 means unbounded; >= 0 caps per-worker dict pre-agg bytes
	filtered bool,
	matched []int,
	dictFilterLUT []uint8, // non-nil when all filter preds are dict preds on plan.strKeySlot
) error {
	// Ultra-fast path 1: single dictionary-encoded string key + COUNT(*)-only.
	// Aggregate per-part dictionary counts in O(dictLen) with zero hashing per
	// row, then emit only surviving local dictionary entries.
	if plan.dictPreAggStr {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			maxDictBytes := int64(8 << 20)
			if perWorkerPreAggBudget >= 0 && perWorkerPreAggBudget < maxDictBytes {
				maxDictBytes = perWorkerPreAggBudget
			}
			if dictLen <= 1<<20 && int64(dictLen)*8 <= maxDictBytes {
				codes := sc.DictCodes
				var nullCnt int64
				scValid := sc.Valid
				scMissing := sc.Missing
				nullable := scValid != nil || scMissing != nil
				uDict := uint32(dictLen)
				useSparse := filtered && dictFilterLUT == nil && len(matched) < dictLen/4 && int64(dictLen)*16 <= maxDictBytes

				if useSparse {
					curGen := w.nextDictGen(dictLen)
					gen := w.dictGen
					if cap(w.dictCounts) < dictLen {
						w.dictCounts = make([]int64, dictLen)
					} else {
						w.dictCounts = w.dictCounts[:dictLen]
					}
					dc := w.dictCounts
					active := w.dictActive[:0]
					if !nullable {
						for _, r := range matched {
							if uc := uint32(codes[r]); uc < uDict {
								if gen[uc] != curGen {
									gen[uc] = curGen
									dc[uc] = 1
									active = append(active, uc)
								} else {
									dc[uc]++
								}
							} else {
								nullCnt++
							}
						}
					} else {
						for _, r := range matched {
							if (scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r]) {
								nullCnt++
								continue
							}
							if uc := uint32(codes[r]); uc < uDict {
								if gen[uc] != curGen {
									gen[uc] = curGen
									dc[uc] = 1
									active = append(active, uc)
								} else {
									dc[uc]++
								}
							} else {
								nullCnt++
							}
						}
					}
					w.dictActive = active[:0]
					for i, uc := range active {
						if i&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						cnt := dc[uc]
						sb, ss, useStr := radixDictEntry(sc, uc)
						var h uint64
						var strLen int
						if useStr {
							strLen = len(ss)
							h = xxh3.HashString(ss)
						} else {
							strLen = len(sb)
							h = radixHashString(sb, false, 0)
						}
						partIdx := int(h >> shift)
						b, n, err := w.reserveBuf(partIdx, 13+strLen, store)
						if err != nil {
							return err
						}
						b[n] = 0
						binary.LittleEndian.PutUint64(b[n+1:], uint64(cnt))
						binary.LittleEndian.PutUint32(b[n+9:], uint32(strLen))
						if useStr {
							copy(b[n+13:], ss)
						} else if strLen > 0 {
							copy(b[n+13:], sb)
						}
						w.bufs[partIdx] = b
						w.counts[partIdx]++
						if len(b) >= bufLimit {
							if err := w.flushPart(partIdx, store); err != nil {
								return err
							}
						}
					}
				} else {
					if cap(w.dictCounts) < dictLen {
						w.dictCounts = make([]int64, dictLen)
					} else {
						w.dictCounts = w.dictCounts[:dictLen]
						clear(w.dictCounts)
					}
					dc := w.dictCounts
					if filtered {
						if !nullable {
							for _, r := range matched {
								if uc := uint32(codes[r]); uc < uDict {
									dc[uc]++
								} else {
									nullCnt++
								}
							}
						} else {
							for _, r := range matched {
								if (scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r]) {
									nullCnt++
									continue
								}
								if uc := uint32(codes[r]); uc < uDict {
									dc[uc]++
								} else {
									nullCnt++
								}
							}
						}
					} else {
						vis := batch.Visible
						if !nullable && vis == nil {
							for _, c := range codes {
								if uc := uint32(c); uc < uDict {
									dc[uc]++
								} else if dictFilterLUT == nil {
									nullCnt++
								}
							}
						} else {
							for r := 0; r < batch.Rows; r++ {
								if vis != nil && !vis[r] {
									continue
								}
								if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
									if dictFilterLUT == nil {
										nullCnt++
									}
									continue
								}
								if uc := uint32(codes[r]); uc < uDict {
									dc[uc]++
								} else if dictFilterLUT == nil {
									nullCnt++
								}
							}
						}
					}

					// Emit active dictionary entries into partition buffers.
					for ci, cnt := range dc {
						if cnt == 0 || (dictFilterLUT != nil && dictFilterLUT[ci] == 0) {
							continue
						}
						if ci&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						sb, ss, useStr := radixDictEntry(sc, uint32(ci))
						var h uint64
						var strLen int
						if useStr {
							strLen = len(ss)
							h = xxh3.HashString(ss)
						} else {
							strLen = len(sb)
							h = radixHashString(sb, false, 0)
						}
						partIdx := int(h >> shift)
						b, n, err := w.reserveBuf(partIdx, 13+strLen, store)
						if err != nil {
							return err
						}
						b[n] = 0
						binary.LittleEndian.PutUint64(b[n+1:], uint64(cnt))
						binary.LittleEndian.PutUint32(b[n+9:], uint32(strLen))
						if useStr {
							copy(b[n+13:], ss)
						} else if strLen > 0 {
							copy(b[n+13:], sb)
						}
						w.bufs[partIdx] = b
						w.counts[partIdx]++
						if len(b) >= bufLimit {
							if err := w.flushPart(partIdx, store); err != nil {
								return err
							}
						}
					}
				}
				if nullCnt > 0 && dictFilterLUT == nil {
					h := radixHashString(nil, true, 0)
					partIdx := int(h >> shift)
					b, n, err := w.reserveBuf(partIdx, 13, store)
					if err != nil {
						return err
					}
					b[n] = 1
					binary.LittleEndian.PutUint64(b[n+1:], uint64(nullCnt))
					binary.LittleEndian.PutUint32(b[n+9:], 0)
					w.bufs[partIdx] = b
					w.counts[partIdx]++
					if len(b) >= bufLimit {
						if err := w.flushPart(partIdx, store); err != nil {
							return err
						}
					}
				}
				return nil
			}
		}
	}

	// Ultra-fast path 2: single dictionary-encoded string key + general aggs
	// (COUNT(*)/COUNT(col)/SUM/MIN/MAX/AVG). Pre-aggregate per-part directly into
	// a dense slice indexed by uint32 dict code (O(1) array indexing, zero
	// per-row string hashing/memmove), then emit only active unique local groups.
	if plan.dictPreAggStrAggs {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			numAggs := len(plan.aggs)
			maxPreAggBytes := int64(16 << 20)
			if perWorkerPreAggBudget >= 0 && perWorkerPreAggBudget < maxPreAggBytes {
				maxPreAggBytes = perWorkerPreAggBudget
			}
			needBytes := int64(dictLen) * (int64(numAggs)*radixAggStateBytes + 8)
			if dictLen <= 1<<19 && needBytes <= maxPreAggBytes {
				curGen := w.nextDictGen(dictLen)
				gen := w.dictGen
				needStates := dictLen * numAggs
				if cap(w.dictAggs) < needStates {
					w.dictAggs = make([]radixAggState, needStates)
				} else {
					w.dictAggs = w.dictAggs[:needStates]
				}
				dictAggs := w.dictAggs
				active := w.dictActive[:0]

				var hAggStack [8]radixHoistedAggInput
				var hAggs []radixHoistedAggInput
				if len(plan.aggInputs) <= len(hAggStack) {
					hAggs = hAggStack[:len(plan.aggInputs)]
				} else {
					hAggs = make([]radixHoistedAggInput, len(plan.aggInputs))
				}
				hoistRadixAggInputs(batch, plan, hAggs)

				var nullAggStack [8]radixAggState
				var nullAggs []radixAggState
				if numAggs <= len(nullAggStack) {
					nullAggs = nullAggStack[:numAggs]
				} else {
					nullAggs = make([]radixAggState, numAggs)
				}
				nullSeen := false

				codes := sc.DictCodes
				scValid := sc.Valid
				scMissing := sc.Missing
				nullable := scValid != nil || scMissing != nil
				uDict := uint32(dictLen)
				sem := cp.opts.NullSemantics
				aggs := plan.aggs

				if filtered {
					for i, r := range matched {
						if i&4095 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
							nullSeen = true
							accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
							continue
						}
						uc := uint32(codes[r])
						if uc >= uDict {
							nullSeen = true
							accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
							continue
						}
						base := int(uc) * numAggs
						dst := dictAggs[base : base+numAggs]
						if gen[uc] != curGen {
							gen[uc] = curGen
							clear(dst)
							active = append(active, uc)
						}
						accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
					}
				} else if dictFilterLUT != nil {
					vis := batch.Visible
					for r := 0; r < batch.Rows; r++ {
						if r&4095 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						if vis != nil && !vis[r] {
							continue
						}
						if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
							continue
						}
						uc := uint32(codes[r])
						if uc >= uDict || dictFilterLUT[uc] == 0 {
							continue
						}
						base := int(uc) * numAggs
						dst := dictAggs[base : base+numAggs]
						if gen[uc] != curGen {
							gen[uc] = curGen
							clear(dst)
							active = append(active, uc)
						}
						accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
					}
				} else {
					vis := batch.Visible
					if !nullable && vis == nil {
						for r := 0; r < batch.Rows; r++ {
							if r&4095 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							uc := uint32(codes[r])
							if uc >= uDict {
								nullSeen = true
								accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
								continue
							}
							base := int(uc) * numAggs
							dst := dictAggs[base : base+numAggs]
							if gen[uc] != curGen {
								gen[uc] = curGen
								clear(dst)
								active = append(active, uc)
							}
							accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
						}
					} else {
						for r := 0; r < batch.Rows; r++ {
							if r&4095 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							if vis != nil && !vis[r] {
								continue
							}
							if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
								nullSeen = true
								accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
								continue
							}
							uc := uint32(codes[r])
							if uc >= uDict {
								nullSeen = true
								accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
								continue
							}
							base := int(uc) * numAggs
							dst := dictAggs[base : base+numAggs]
							if gen[uc] != curGen {
								gen[uc] = curGen
								clear(dst)
								active = append(active, uc)
							}
							accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
						}
					}
				}
				w.dictActive = active[:0]

				for i, uc := range active {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					sb, ss, useStr := radixDictEntry(sc, uc)
					var h uint64
					var strLen int
					if useStr {
						strLen = len(ss)
						h = xxh3.HashString(ss)
					} else {
						strLen = len(sb)
						h = radixHashString(sb, false, 0)
					}
					partIdx := int(h >> shift)
					base := int(uc) * numAggs
					b, n, err := w.reserveBuf(partIdx, plan.fixedBytes+strLen, store)
					if err != nil {
						return err
					}
					writePreAggStrStates(b[n:], 0, aggs, dictAggs[base:base+numAggs], sb, ss, useStr)
					w.bufs[partIdx] = b
					w.counts[partIdx]++
					if len(b) >= bufLimit {
						if err := w.flushPart(partIdx, store); err != nil {
							return err
						}
					}
				}
				if nullSeen {
					h := radixHashString(nil, true, 0)
					partIdx := int(h >> shift)
					b, n, err := w.reserveBuf(partIdx, plan.fixedBytes, store)
					if err != nil {
						return err
					}
					writePreAggStrStates(b[n:], 1, aggs, nullAggs, nil, "", false)
					w.bufs[partIdx] = b
					w.counts[partIdx]++
					if len(b) >= bufLimit {
						if err := w.flushPart(partIdx, store); err != nil {
							return err
						}
					}
				}
				return nil
			}
		}
	}

	// Ultra-fast path 3: single dictionary-encoded string key with 0 aggregates (DISTINCT).
	if plan.dictPreAggStrNoAgg {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			maxDictBytes := int64(8 << 20)
			if perWorkerPreAggBudget >= 0 && perWorkerPreAggBudget < maxDictBytes {
				maxDictBytes = perWorkerPreAggBudget
			}
			if dictLen <= 1<<20 && int64(dictLen)*8 <= maxDictBytes {
				curGen := w.nextDictGen(dictLen)
				gen := w.dictGen
				active := w.dictActive[:0]
				nullSeen := false
				codes := sc.DictCodes
				scValid := sc.Valid
				scMissing := sc.Missing
				nullable := scValid != nil || scMissing != nil
				uDict := uint32(dictLen)

				if filtered {
					for _, r := range matched {
						if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
							nullSeen = true
							continue
						}
						if uc := uint32(codes[r]); uc < uDict {
							if gen[uc] != curGen {
								gen[uc] = curGen
								active = append(active, uc)
							}
						} else {
							nullSeen = true
						}
					}
				} else if dictFilterLUT != nil {
					vis := batch.Visible
					for r := 0; r < batch.Rows; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
							continue
						}
						if uc := uint32(codes[r]); uc < uDict && dictFilterLUT[uc] != 0 {
							if gen[uc] != curGen {
								gen[uc] = curGen
								active = append(active, uc)
							}
						}
					}
				} else {
					vis := batch.Visible
					for r := 0; r < batch.Rows; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
							nullSeen = true
							continue
						}
						if uc := uint32(codes[r]); uc < uDict {
							if gen[uc] != curGen {
								gen[uc] = curGen
								active = append(active, uc)
							}
						} else {
							nullSeen = true
						}
					}
				}
				w.dictActive = active[:0]
				for i, uc := range active {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					sb, ss, useStr := radixDictEntry(sc, uc)
					var h uint64
					var strLen int
					if useStr {
						strLen = len(ss)
						h = xxh3.HashString(ss)
					} else {
						strLen = len(sb)
						h = radixHashString(sb, false, 0)
					}
					partIdx := int(h >> shift)
					b, n, err := w.reserveBuf(partIdx, 5+strLen, store)
					if err != nil {
						return err
					}
					b[n] = 0
					binary.LittleEndian.PutUint32(b[n+1:], uint32(strLen))
					if useStr {
						copy(b[n+5:], ss)
					} else if strLen > 0 {
						copy(b[n+5:], sb)
					}
					w.bufs[partIdx] = b
					w.counts[partIdx]++
					if len(b) >= bufLimit {
						if err := w.flushPart(partIdx, store); err != nil {
							return err
						}
					}
				}
				if nullSeen {
					h := radixHashString(nil, true, 0)
					partIdx := int(h >> shift)
					b, n, err := w.reserveBuf(partIdx, 5, store)
					if err != nil {
						return err
					}
					b[n] = 1
					binary.LittleEndian.PutUint32(b[n+1:], 0)
					w.bufs[partIdx] = b
					w.counts[partIdx]++
					if len(b) >= bufLimit {
						if err := w.flushPart(partIdx, store); err != nil {
							return err
						}
					}
				}
				return nil
			}
		}
	}

	// Precompute extract LUTs for dictionary-encoded timestamp columns (e.g. Q18).
	var hasExtLUT [2]bool
	for i := 0; i < plan.numIntKeys; i++ {
		if plan.intKeys[i].isExtract && plan.intKeys[i].isStrExtract {
			hasExtLUT[i] = prepareExtractLUT(
				&batch.Columns[plan.intKeys[i].colSlot],
				plan.intKeys[i].extractField,
				&w.extractVals[i],
				&w.extractNull[i],
			)
		}
	}

	// Adaptive two-level per-worker local pre-aggregation for Int64, Int64Pair,
	// (Int64, DictCode), and (Int64, Int64, DictCode). Automatically bypasses
	// high-cardinality streams after a tiny probe window.
	startRow := 0
	if plan.supportsLocalPreAgg {
		done, sr, remM, err := cp.tryLocalPreAggBatch(ctx, plan, batch, w, store, shift, bufLimit, perWorkerPreAggBudget, hasExtLUT, filtered, matched)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		startRow = sr
		if filtered {
			matched = remM
			if len(matched) == 0 {
				return nil
			}
		} else if startRow >= batch.Rows {
			return nil
		}
	}

	// Fast inner loops for the hottest non-null dense shapes with direct slab writes.
	if !filtered && batch.Visible == nil && plan.shape == radixShapeInt64 && !plan.intKeys[0].isExtract && plan.nullMaskBytes == 1 {
		kc := &batch.Columns[plan.intKeys[0].colSlot]
		if kc.Valid == nil && kc.Missing == nil {
			if plan.countStarOnly {
				vals := kc.Int64s
				for r := startRow; r < len(vals); r++ {
					k0 := vals[r]
					if r&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					h := radixHashInt64(k0, false, 0)
					partIdx := int(h >> shift)
					b, n, err := w.reserveBuf(partIdx, 9, store)
					if err != nil {
						return err
					}
					b[n] = 0
					binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
					w.bufs[partIdx] = b
					w.counts[partIdx]++
					if len(b) >= bufLimit {
						if err := w.flushPart(partIdx, store); err != nil {
							return err
						}
					}
				}
				return nil
			}
			if plan.valInputCount == 1 {
				allDense := true
				v0Slot := -1
				v0Float := false
				for _, inp := range plan.aggInputs {
					ac := &batch.Columns[inp.colSlot]
					if ac.Valid != nil || ac.Missing != nil {
						allDense = false
						break
					}
					if inp.needVal {
						v0Slot = inp.colSlot
						v0Float = inp.isFloat
					}
				}
				if allDense && v0Slot >= 0 {
					k0s := kc.Int64s
					if !v0Float {
						v0s := batch.Columns[v0Slot].Int64s
						for r := startRow; r < batch.Rows; r++ {
							if r&4095 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							k0 := k0s[r]
							h := radixHashInt64(k0, false, 0)
							partIdx := int(h >> shift)
							b, n, err := w.reserveBuf(partIdx, 17, store)
							if err != nil {
								return err
							}
							b[n] = 0
							binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
							binary.LittleEndian.PutUint64(b[n+9:], uint64(v0s[r]))
							w.bufs[partIdx] = b
							w.counts[partIdx]++
							if len(b) >= bufLimit {
								if err := w.flushPart(partIdx, store); err != nil {
									return err
								}
							}
						}
					} else {
						v0s := batch.Columns[v0Slot].Float64s
						for r := startRow; r < batch.Rows; r++ {
							if r&4095 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							k0 := k0s[r]
							h := radixHashInt64(k0, false, 0)
							partIdx := int(h >> shift)
							b, n, err := w.reserveBuf(partIdx, 17, store)
							if err != nil {
								return err
							}
							b[n] = 0
							binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
							binary.LittleEndian.PutUint64(b[n+9:], math.Float64bits(v0s[r]))
							w.bufs[partIdx] = b
							w.counts[partIdx]++
							if len(b) >= bufLimit {
								if err := w.flushPart(partIdx, store); err != nil {
									return err
								}
							}
						}
					}
					return nil
				}
			}
		}
	}

	if !filtered && batch.Visible == nil && plan.shape == radixShapeInt64Pair && !plan.intKeys[0].isExtract && !plan.intKeys[1].isExtract && plan.nullMaskBytes == 1 {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		c1 := &batch.Columns[plan.intKeys[1].colSlot]
		allDense := c0.Valid == nil && c0.Missing == nil && c1.Valid == nil && c1.Missing == nil
		if allDense {
			for _, inp := range plan.aggInputs {
				ac := &batch.Columns[inp.colSlot]
				if ac.Valid != nil || ac.Missing != nil {
					allDense = false
					break
				}
			}
		}
		if allDense && plan.countStarOnly {
			k0s := c0.Int64s
			k1s := c1.Int64s
			bufs := w.bufs
			counts := w.counts
			if batch.Rows > startRow {
				_ = k0s[batch.Rows-1]
				_ = k1s[batch.Rows-1]
			}
			for r := startRow; r < batch.Rows; r++ {
				if r&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				k0 := k0s[r]
				k1 := k1s[r]
				h := radixHashInt64Pair(k0, k1, 0, 0)
				partIdx := int(h >> shift)
				b := bufs[partIdx]
				n := len(b)
				if n+17 <= cap(b) {
					b = b[:n+17]
				} else {
					var err error
					b, n, err = w.reserveBuf(partIdx, 17, store)
					if err != nil {
						return err
					}
				}
				_ = b[n+16]
				b[n] = 0
				binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
				binary.LittleEndian.PutUint64(b[n+9:], uint64(k1))
				bufs[partIdx] = b
				counts[partIdx]++
				if len(b) >= bufLimit {
					if err := w.flushPart(partIdx, store); err != nil {
						return err
					}
				}
			}
			return nil
		}
		if allDense && plan.valInputCount == 1 {
			v0Slot := -1
			v0Float := false
			for _, inp := range plan.aggInputs {
				if inp.needVal {
					v0Slot = inp.colSlot
					v0Float = inp.isFloat
					break
				}
			}
			if v0Slot >= 0 {
				k0s := c0.Int64s
				k1s := c1.Int64s
				bufs := w.bufs
				counts := w.counts
				if !v0Float {
					v0s := batch.Columns[v0Slot].Int64s
					if batch.Rows > startRow {
						_ = k0s[batch.Rows-1]
						_ = k1s[batch.Rows-1]
						_ = v0s[batch.Rows-1]
					}
					for r := startRow; r < batch.Rows; r++ {
						if r&4095 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						k0 := k0s[r]
						k1 := k1s[r]
						h := radixHashInt64Pair(k0, k1, 0, 0)
						partIdx := int(h >> shift)
						b := bufs[partIdx]
						n := len(b)
						if n+25 <= cap(b) {
							b = b[:n+25]
						} else {
							var err error
							b, n, err = w.reserveBuf(partIdx, 25, store)
							if err != nil {
								return err
							}
						}
						_ = b[n+24]
						b[n] = 0
						binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
						binary.LittleEndian.PutUint64(b[n+9:], uint64(k1))
						binary.LittleEndian.PutUint64(b[n+17:], uint64(v0s[r]))
						bufs[partIdx] = b
						counts[partIdx]++
						if len(b) >= bufLimit {
							if err := w.flushPart(partIdx, store); err != nil {
								return err
							}
						}
					}
				} else {
					v0s := batch.Columns[v0Slot].Float64s
					if batch.Rows > startRow {
						_ = k0s[batch.Rows-1]
						_ = k1s[batch.Rows-1]
						_ = v0s[batch.Rows-1]
					}
					for r := startRow; r < batch.Rows; r++ {
						if r&4095 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						k0 := k0s[r]
						k1 := k1s[r]
						h := radixHashInt64Pair(k0, k1, 0, 0)
						partIdx := int(h >> shift)
						b := bufs[partIdx]
						n := len(b)
						if n+25 <= cap(b) {
							b = b[:n+25]
						} else {
							var err error
							b, n, err = w.reserveBuf(partIdx, 25, store)
							if err != nil {
								return err
							}
						}
						_ = b[n+24]
						b[n] = 0
						binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
						binary.LittleEndian.PutUint64(b[n+9:], uint64(k1))
						binary.LittleEndian.PutUint64(b[n+17:], math.Float64bits(v0s[r]))
						bufs[partIdx] = b
						counts[partIdx]++
						if len(b) >= bufLimit {
							if err := w.flushPart(partIdx, store); err != nil {
								return err
							}
						}
					}
				}
				return nil
			}
		}
		if allDense && plan.valInputCount == 2 {
			v0Slot, v1Slot := -1, -1
			for _, inp := range plan.aggInputs {
				if !inp.needVal {
					continue
				}
				if inp.isFloat {
					v0Slot, v1Slot = -1, -1
					break
				}
				switch inp.valPos {
				case 0:
					v0Slot = inp.colSlot
				case 1:
					v1Slot = inp.colSlot
				}
			}
			if v0Slot >= 0 && v1Slot >= 0 {
				k0s := c0.Int64s
				k1s := c1.Int64s
				v0s := batch.Columns[v0Slot].Int64s
				v1s := batch.Columns[v1Slot].Int64s
				bufs := w.bufs
				counts := w.counts
				if batch.Rows > startRow {
					_ = k0s[batch.Rows-1]
					_ = k1s[batch.Rows-1]
					_ = v0s[batch.Rows-1]
					_ = v1s[batch.Rows-1]
				}
				for r := startRow; r < batch.Rows; r++ {
					if r&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					k0 := k0s[r]
					k1 := k1s[r]
					h := radixHashInt64Pair(k0, k1, 0, 0)
					partIdx := int(h >> shift)
					b := bufs[partIdx]
					n := len(b)
					if n+33 <= cap(b) {
						b = b[:n+33]
					} else {
						var err error
						b, n, err = w.reserveBuf(partIdx, 33, store)
						if err != nil {
							return err
						}
					}
					_ = b[n+32]
					b[n] = 0
					binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
					binary.LittleEndian.PutUint64(b[n+9:], uint64(k1))
					binary.LittleEndian.PutUint64(b[n+17:], uint64(v0s[r]))
					binary.LittleEndian.PutUint64(b[n+25:], uint64(v1s[r]))
					bufs[partIdx] = b
					counts[partIdx]++
					if len(b) >= bufLimit {
						if err := w.flushPart(partIdx, store); err != nil {
							return err
						}
					}
				}
				return nil
			}
		}
	}

	// Fast dense path for (Int64, DictBytes String) + COUNT(*) (e.g. Q16).
	if batch.Visible == nil && plan.shape == radixShapeInt64String && plan.countStarOnly && !plan.intKeys[0].isExtract {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		sc := &batch.Columns[plan.strKeySlot]
		if c0.Valid == nil && c0.Missing == nil && sc.Valid == nil && sc.Missing == nil && (sc.DictBytes != nil || len(sc.DictOffsets) > 1) {
			k0s := c0.Int64s
			codes := sc.DictCodes
			dictBytes := sc.DictBytes
			dictArena := sc.DictArena
			dictOffsets := sc.DictOffsets
			var uDict uint32
			if dictBytes != nil {
				uDict = uint32(len(dictBytes))
			} else {
				uDict = uint32(len(dictOffsets) - 1)
			}
			emitDenseI64Str := func(r int) error {
				k0 := k0s[r]
				uc := uint32(codes[r])
				if uc < uDict {
					var sb []byte
					if dictBytes != nil {
						sb = dictBytes[uc]
					} else {
						sb = dictArena[dictOffsets[uc]:dictOffsets[uc+1]]
					}
					h := radixHashInt64String(k0, sb, 0, 0)
					partIdx := int(h >> shift)
					b, n, err := w.reserveBuf(partIdx, 13+len(sb), store)
					if err != nil {
						return err
					}
					b[n] = 0
					binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
					binary.LittleEndian.PutUint32(b[n+9:], uint32(len(sb)))
					if len(sb) > 0 {
						copy(b[n+13:], sb)
					}
					w.bufs[partIdx] = b
					w.counts[partIdx]++
					if len(b) >= bufLimit {
						return w.flushPart(partIdx, store)
					}
					return nil
				}
				h := radixHashInt64String(k0, nil, 2, 0)
				partIdx := int(h >> shift)
				b, n, err := w.reserveBuf(partIdx, 13, store)
				if err != nil {
					return err
				}
				b[n] = 2
				binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
				binary.LittleEndian.PutUint32(b[n+9:], 0)
				w.bufs[partIdx] = b
				w.counts[partIdx]++
				if len(b) >= bufLimit {
					return w.flushPart(partIdx, store)
				}
				return nil
			}
			if filtered {
				for i, r := range matched {
					if i&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					if err := emitDenseI64Str(r); err != nil {
						return err
					}
				}
				return nil
			}
			for r := startRow; r < batch.Rows; r++ {
				if r&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if err := emitDenseI64Str(r); err != nil {
					return err
				}
			}
			return nil
		}
	}

	// Fast dense path for (Int64, Int64/LUT-Extract, DictBytes String) + COUNT(*) (e.g. Q18).
	if batch.Visible == nil && plan.shape == radixShapeInt64Int64String && plan.countStarOnly &&
		!plan.intKeys[0].isExtract && (!plan.intKeys[1].isExtract || hasExtLUT[1]) {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		c1 := &batch.Columns[plan.intKeys[1].colSlot]
		sc := &batch.Columns[plan.strKeySlot]
		if c0.Valid == nil && c0.Missing == nil && c1.Valid == nil && c1.Missing == nil &&
			sc.Valid == nil && sc.Missing == nil && (sc.DictBytes != nil || len(sc.DictOffsets) > 1) {
			k0s := c0.Int64s
			k1IsLUT := plan.intKeys[1].isExtract
			k1s := c1.Int64s
			k1Codes := c1.DictCodes
			lutVals := w.extractVals[1]
			lutNulls := w.extractNull[1]
			uLut := uint32(len(lutVals))
			strCodes := sc.DictCodes
			dictBytes := sc.DictBytes
			dictArena := sc.DictArena
			dictOffsets := sc.DictOffsets
			var uDict uint32
			if dictBytes != nil {
				uDict = uint32(len(dictBytes))
			} else {
				uDict = uint32(len(dictOffsets) - 1)
			}

			emitDenseI64I64Str := func(r int) error {
				k0 := k0s[r]
				var k1 int64
				var keyMask uint8
				if k1IsLUT {
					c := uint32(k1Codes[r])
					if c < uLut && lutNulls[c] == 0 {
						k1 = lutVals[c]
					} else {
						keyMask |= 2
					}
				} else {
					k1 = k1s[r]
				}
				uc := uint32(strCodes[r])
				var sb []byte
				if uc < uDict {
					if dictBytes != nil {
						sb = dictBytes[uc]
					} else {
						sb = dictArena[dictOffsets[uc]:dictOffsets[uc+1]]
					}
				} else {
					keyMask |= 4
				}
				h := radixHashInt64Int64String(k0, k1, sb, keyMask, 0)
				partIdx := int(h >> shift)
				b, n, err := w.reserveBuf(partIdx, 21+len(sb), store)
				if err != nil {
					return err
				}
				b[n] = keyMask
				binary.LittleEndian.PutUint64(b[n+1:], uint64(k0))
				binary.LittleEndian.PutUint64(b[n+9:], uint64(k1))
				binary.LittleEndian.PutUint32(b[n+17:], uint32(len(sb)))
				if len(sb) > 0 {
					copy(b[n+21:], sb)
				}
				w.bufs[partIdx] = b
				w.counts[partIdx]++
				if len(b) >= bufLimit {
					return w.flushPart(partIdx, store)
				}
				return nil
			}
			if filtered {
				for i, r := range matched {
					if i&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					if err := emitDenseI64I64Str(r); err != nil {
						return err
					}
				}
				return nil
			}
			for r := startRow; r < batch.Rows; r++ {
				if r&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if err := emitDenseI64I64Str(r); err != nil {
					return err
				}
			}
			return nil
		}
	}

	// General hoisted typed row emitter covering all 5 shapes, filters, NULLs,
	// extracts, all aggregates, and non-dict string fallbacks.
	var hk0, hk1 radixHoistedIntKey
	var hStr radixHoistedStrKey
	if plan.numIntKeys >= 1 {
		hk0 = hoistRadixIntKey(&batch.Columns[plan.intKeys[0].colSlot], plan.intKeys[0], hasExtLUT[0], w.extractVals[0], w.extractNull[0])
	}
	if plan.numIntKeys == 2 {
		hk1 = hoistRadixIntKey(&batch.Columns[plan.intKeys[1].colSlot], plan.intKeys[1], hasExtLUT[1], w.extractVals[1], w.extractNull[1])
	}
	if plan.hasStrKey {
		hStr = hoistRadixStrKey(&batch.Columns[plan.strKeySlot])
	}

	var hAggStack [8]radixHoistedAggInput
	var hAggs []radixHoistedAggInput
	if len(plan.aggInputs) <= len(hAggStack) {
		hAggs = hAggStack[:len(plan.aggInputs)]
	} else {
		hAggs = make([]radixHoistedAggInput, len(plan.aggInputs))
	}
	anyAggNull := hoistRadixAggInputs(batch, plan, hAggs)

	var singleRowStateStack [8]radixAggState
	var singleRowStates []radixAggState
	if plan.dictPreAggStrAggs {
		if len(plan.aggs) <= len(singleRowStateStack) {
			singleRowStates = singleRowStateStack[:len(plan.aggs)]
		} else {
			singleRowStates = make([]radixAggState, len(plan.aggs))
		}
	}

	maskBytes := plan.nullMaskBytes
	sem := cp.opts.NullSemantics

	emitRow := func(r int) error {
		var mask uint64
		var k0, k1 int64
		var sb []byte
		var ss string
		var useStr bool

		if plan.numIntKeys >= 1 {
			v, isNull := hk0.read(r)
			if isNull {
				mask |= 1
			} else {
				k0 = v
			}
		}
		if plan.numIntKeys == 2 {
			v, isNull := hk1.read(r)
			if isNull {
				mask |= 2
			} else {
				k1 = v
			}
		}
		if plan.hasStrKey {
			var isNull bool
			sb, ss, useStr, isNull = hStr.read(r)
			if isNull {
				mask |= 1 << uint(plan.numIntKeys)
			}
		}

		var h uint64
		switch plan.shape {
		case radixShapeInt64:
			h = radixHashInt64(k0, mask&1 != 0, 0)
		case radixShapeInt64Pair:
			h = radixHashInt64Pair(k0, k1, uint8(mask&3), 0)
		case radixShapeString:
			if mask&1 != 0 {
				h = radixHashString(nil, true, 0)
			} else if useStr {
				h = xxh3.HashString(ss)
			} else {
				h = radixHashString(sb, false, 0)
			}
		case radixShapeInt64String:
			if useStr && mask&2 == 0 {
				sSeed := fmix64(uint64(k0)) ^ uint64(mask&3)*0x9e3779b97f4a7c15
				h = xxh3.HashStringSeed(ss, sSeed)
			} else {
				h = radixHashInt64String(k0, sb, uint8(mask&3), 0)
			}
		case radixShapeInt64Int64String:
			if useStr && mask&4 == 0 {
				base := pairHash(k0, k1) ^ uint64(mask&7)*0x9e3779b97f4a7c15
				h = xxh3.HashStringSeed(ss, base)
			} else {
				h = radixHashInt64Int64String(k0, k1, sb, uint8(mask&7), 0)
			}
		}

		partIdx := int(h >> shift)

		if plan.dictPreAggStrAggs {
			clear(singleRowStates)
			accumulateRowIntoAggStates(singleRowStates, plan.aggs, hAggs, r, sem)
			strLen := 0
			if mask&1 == 0 {
				if useStr {
					strLen = len(ss)
				} else {
					strLen = len(sb)
				}
			}
			b, n, err := w.reserveBuf(partIdx, plan.fixedBytes+strLen, store)
			if err != nil {
				return err
			}
			writePreAggStrStates(b[n:], byte(mask&1), plan.aggs, singleRowStates, sb, ss, useStr)
			w.bufs[partIdx] = b
			w.counts[partIdx]++
			if len(b) >= bufLimit {
				return w.flushPart(partIdx, store)
			}
			return nil
		}
		if plan.dictPreAggStrNoAgg {
			strLen := 0
			if mask&1 == 0 {
				if useStr {
					strLen = len(ss)
				} else {
					strLen = len(sb)
				}
			}
			b, n, err := w.reserveBuf(partIdx, 5+strLen, store)
			if err != nil {
				return err
			}
			b[n] = byte(mask & 1)
			binary.LittleEndian.PutUint32(b[n+1:], uint32(strLen))
			if strLen > 0 {
				if useStr {
					copy(b[n+5:], ss)
				} else {
					copy(b[n+5:], sb)
				}
			}
			w.bufs[partIdx] = b
			w.counts[partIdx]++
			if len(b) >= bufLimit {
				return w.flushPart(partIdx, store)
			}
			return nil
		}

		if anyAggNull {
			for j := range hAggs {
				hi := &hAggs[j]
				if hi.hasNull && ((hi.missing != nil && hi.missing[r]) || (hi.valid != nil && !hi.valid[r])) {
					mask |= hi.nullBit
				}
			}
		}

		strLen := 0
		strIsNull := plan.hasStrKey && (mask>>uint(plan.numIntKeys))&1 != 0
		if plan.hasStrKey && !strIsNull {
			if useStr {
				strLen = len(ss)
			} else {
				strLen = len(sb)
			}
		}
		b, n, err := w.reserveBuf(partIdx, plan.fixedBytes+strLen, store)
		if err != nil {
			return err
		}
		off := n
		writeNullMask(b[off:], mask, maskBytes)
		off += maskBytes
		if plan.numIntKeys >= 1 {
			binary.LittleEndian.PutUint64(b[off:], uint64(k0))
			off += 8
		}
		if plan.numIntKeys == 2 {
			binary.LittleEndian.PutUint64(b[off:], uint64(k1))
			off += 8
		}
		if plan.dictPreAggStr {
			binary.LittleEndian.PutUint64(b[off:], 1)
			off += 8
		}
		for j := range hAggs {
			hi := &hAggs[j]
			if !hi.needVal {
				continue
			}
			if mask&hi.nullBit != 0 {
				binary.LittleEndian.PutUint64(b[off:], 0)
			} else if hi.isFloat {
				binary.LittleEndian.PutUint64(b[off:], math.Float64bits(hi.float64s[r]))
			} else {
				binary.LittleEndian.PutUint64(b[off:], uint64(hi.int64s[r]))
			}
			off += 8
		}
		if plan.hasStrKey {
			binary.LittleEndian.PutUint32(b[off:], uint32(strLen))
			off += 4
			if strLen > 0 {
				if useStr {
					copy(b[off:], ss)
				} else {
					copy(b[off:], sb)
				}
			}
		}
		w.bufs[partIdx] = b
		w.counts[partIdx]++
		if len(b) >= bufLimit {
			return w.flushPart(partIdx, store)
		}
		return nil
	}

	if filtered {
		for idx, r := range matched {
			if idx&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if err := emitRow(r); err != nil {
				return err
			}
		}
		return nil
	}
	vis := batch.Visible
	for r := startRow; r < batch.Rows; r++ {
		if r&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if vis != nil && !vis[r] {
			continue
		}
		if err := emitRow(r); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Top-level 2-Phase Radix-Partitioned Parallel GROUP BY + Disk Spill entry
// ---------------------------------------------------------------------------

func (cp *CompiledPlan) tryExecColumnarRadixGroupBy(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	plan, ok := cp.compileRadixGroupByPlan()
	if !ok {
		return nil, false, nil
	}
	if workers < 1 {
		workers = 1
	}

	numParts, workerBufBytes := chooseRadixPartitionLayout(workers, maxMem)
	shift := uint(64 - bits.TrailingZeros(uint(numParts)))

	store := newRadixSpillStore(numParts, maxMem, "")
	defer store.Close()

	// Phase 1: Parallel scan & radix partitioning into P hash-disjoint partitions.
	var (
		scanCount atomic.Int64
		wStates   = make([]*radixPhase1Worker, workers)
	)
	defer func() {
		for _, ws := range wStates {
			if ws != nil {
				ws.release()
			}
		}
	}()

	getWorker := func(workerID int) (*radixPhase1Worker, error) {
		if workerID < 0 || workerID >= len(wStates) {
			return nil, collections.ErrColumnQueryPlanUnsupported
		}
		if wStates[workerID] != nil {
			return wStates[workerID], nil
		}
		slotCap := workerBufBytes + 256
		if maxMem > 0 && int64(workers)*int64(numParts)*int64(slotCap) > maxMem/3 {
			slotCap = workerBufBytes
		}
		st := acquireRadixPhase1Staging(numParts, slotCap)
		ws := &radixPhase1Worker{
			staging: st,
			bufs:    st.bufs,
			counts:  st.counts,
		}
		wStates[workerID] = ws
		return ws, nil
	}

	zonePreds := cp.extractColumnarZonePredicates()
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	sameColDictFilter := false
	if hasFastFilter && len(fastFilter) > 0 &&
		(plan.dictPreAggStr || plan.dictPreAggStrAggs || plan.dictPreAggStrNoAgg) {
		sameColDictFilter = true
		for i := range fastFilter {
			if !isDictPredKind(fastFilter[i].kind) || fastFilter[i].slotIdx != plan.strKeySlot {
				sameColDictFilter = false
				break
			}
		}
	}
	emptyMeta := RowMeta{}

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		ZonePredicates:                zonePreds,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		ws, err := getWorker(workerID)
		if err != nil {
			return err
		}
		visCount := int64(batch.Rows)
		if batch.Visible != nil {
			visCount = 0
			for _, v := range batch.Visible {
				if v {
					visCount++
				}
			}
		}
		if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
			return ErrScanLimitExceeded
		}
		if batch.Rows == 0 {
			return nil
		}
		if !batchMatchesRadixPlan(batch, plan) {
			return errRadixFallback
		}

		perWorkerPreAggBudget := int64(-1)
		if maxMem > 0 {
			perWorkerPreAggBudget = maxMem / int64(8*workers)
		}

		filtered := false
		var matched []int
		var dictFilterLUT []uint8
		if cp.filterExpr != nil {
			pushedDictFilter := false
			if sameColDictFilter && validateDictFilterBatch(batch, fastFilter, cp.opts.NullSemantics) {
				sc := &batch.Columns[plan.strKeySlot]
				dictLen := radixDictLen(sc)
				fitsPreAgg := false
				if dictLen > 0 {
					switch {
					case plan.dictPreAggStr, plan.dictPreAggStrNoAgg:
						maxDictBytes := int64(8 << 20)
						if perWorkerPreAggBudget >= 0 && perWorkerPreAggBudget < maxDictBytes {
							maxDictBytes = perWorkerPreAggBudget
						}
						fitsPreAgg = dictLen <= 1<<20 && int64(dictLen)*8 <= maxDictBytes
					case plan.dictPreAggStrAggs:
						maxPreAggBytes := int64(16 << 20)
						if perWorkerPreAggBudget >= 0 && perWorkerPreAggBudget < maxPreAggBytes {
							maxPreAggBytes = perWorkerPreAggBudget
						}
						needBytes := int64(dictLen) * (int64(len(plan.aggs))*radixAggStateBytes + 8)
						fitsPreAgg = dictLen <= 1<<19 && needBytes <= maxPreAggBytes
					}
				}
				if fitsPreAgg {
					luts, _, impossible := buildAllDictPredLUTs(batch, fastFilter, &ws.lutScratch)
					if impossible {
						return nil
					}
					lut := luts[0]
					for li := 1; li < len(luts); li++ {
						other := luts[li]
						anyHit := false
						for ci := range lut {
							if lut[ci] != 0 && other[ci] != 0 {
								anyHit = true
							} else {
								lut[ci] = 0
							}
						}
						if !anyHit {
							return nil
						}
					}
					dictFilterLUT = lut
					pushedDictFilter = true
				}
			}
			if !pushedDictFilter {
				filtered = true
				fastMatched := false
				if hasFastFilter {
					if m, fastOK := evalColumnarDictFilterMask(batch, fastFilter, ws.selRows[:0], &ws.lutScratch, cp.opts.NullSemantics); fastOK {
						matched = m
						ws.selRows = m[:0]
						fastMatched = true
					}
				}
				if !fastMatched {
					if ws.scratch == nil {
						ws.scratch = AcquireExecutorScratch(maxMem)
						ws.scratch.EnsureTuple(cp.totalRowSlots)
					}
					sel := ws.selRows[:0]
					vis := batch.Visible
					for r := 0; r < batch.Rows; r++ {
						if r&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						if vis != nil && !vis[r] {
							continue
						}
						fillTupleFromColumnBatch(ws.scratch.Tuple, batch.Columns, r)
						pass, evalErr := cp.filterExpr.EvalBool(ws.scratch.Tuple, emptyMeta, &ws.scratch.RowArena, cp.opts.NullSemantics)
						ws.scratch.RowArena.Reset()
						if evalErr != nil {
							return evalErr
						}
						if pass {
							sel = append(sel, r)
						}
					}
					matched = sel
					ws.selRows = sel[:0]
				}
				if len(matched) == 0 {
					return nil
				}
			}
		}

		return cp.partitionBatchRadix(ctx, plan, batch, ws, store, shift, workerBufBytes, perWorkerPreAggBudget, filtered, matched, dictFilterLUT)
	})
	if err != nil {
		if errors.Is(err, errRadixFallback) {
			return nil, false, nil
		}
		return nil, true, err
	}

	// Flush all remaining worker local pre-aggregators and staging buffers into partition store.
	for i, ws := range wStates {
		if ws != nil {
			if ws.localPreAgg != nil && ws.localPreAgg.count > 0 {
				if err := ws.flushLocalPreAggCrossPart(ctx, store, shift, workerBufBytes); err != nil {
					return nil, true, err
				}
			}
			if err := ws.flushAll(store); err != nil {
				return nil, true, err
			}
			ws.release()
			wStates[i] = nil
		}
	}
	if err := store.SealForRead(); err != nil {
		return nil, true, err
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)

	// Check if any non-empty partitions exist.
	var totalRows int64
	var maxPartRows int64
	nonEmptyParts := 0
	for p := 0; p < numParts; p++ {
		rc := store.PartitionRowCount(p)
		if rc > 0 {
			nonEmptyParts++
			totalRows += rc
			if rc > maxPartRows {
				maxPartRows = rc
			}
		}
	}
	if totalRows == 0 {
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = 0
		recordRadixTelemetry(numParts, store, 0, false)
		return nil, true, nil
	}

	// Determine Phase 2 output mode & bounded Top-K target.
	mode := radixOutAll
	keep := 0
	offset := cp.plan.Offset
	if offset < 0 {
		offset = 0
	}
	if !cp.plan.Distinct && cp.plan.Limit > 0 {
		if int64(cp.plan.Limit) <= math.MaxInt-int64(offset) {
			keep = offset + cp.plan.Limit
			if len(cp.orderBy) == 0 {
				mode = radixOutUnorderedLimit
			} else {
				mode = radixOutTopK
			}
		}
	}

	// Ensure Phase 2 has at least half of maxMem available for active hash tables.
	if maxMem > 0 {
		if err := store.EnsureMaxLiveBytes(maxMem / 2); err != nil {
			return nil, true, err
		}
	}

	// Choose bounded Phase 2 worker concurrency based on per-partition memory estimate.
	p2Workers := workers
	if nonEmptyParts < p2Workers {
		p2Workers = nonEmptyParts
	}
	if mode == radixOutUnorderedLimit && cp.havingExpr == nil && keep <= 4096 {
		// On unordered LIMIT (e.g. Q17), aggregate 1 partition at a time so we
		// stop after the very first partition that supplies Offset+Limit groups
		// instead of speculatively hashing P2 workers' worth of partitions.
		p2Workers = 1
	}
	var partBudget int64
	if maxMem > 0 {
		htTotalBudget := maxMem - store.LiveMemBytes()
		if htTotalBudget < maxMem/2 {
			htTotalBudget = maxMem / 2
		}
		estPartMem := maxPartRows * plan.entryBytesEstimate()
		if estPartMem < 4096 {
			estPartMem = 4096
		}
		for p2Workers > 1 && int64(p2Workers)*estPartMem > htTotalBudget {
			p2Workers--
		}
		partBudget = htTotalBudget / int64(p2Workers)
		if partBudget < 1024 {
			partBudget = 1024
		}
	}

	collector := &radixPhase2Collector{
		cp:     cp,
		mode:   mode,
		keep:   keep,
		maxMem: maxMem,
	}
	collector.observePeakMem(store.LiveMemBytes())

	p2Ctx, cancelP2 := context.WithCancel(ctx)
	defer cancelP2()

	var (
		nextPart atomic.Int64
		p2Err    error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				p2Err = e
				cancelP2()
			})
		}
	}

	var aggregatePartition func(
		wCtx context.Context,
		st *radixSpillStore,
		partIdx int,
		partSeq int64,
		depth int,
		seed uint64,
		budget int64,
		reusableTbl **radixPartTable,
		chunkScratch *[]byte,
		scratch *ExecutorScratch,
	) error

	aggregatePartition = func(
		wCtx context.Context,
		st *radixSpillStore,
		partIdx int,
		partSeq int64,
		depth int,
		seed uint64,
		budget int64,
		reusableTbl **radixPartTable,
		chunkScratch *[]byte,
		scratch *ExecutorScratch,
	) error {
		if err := wCtx.Err(); err != nil {
			return err
		}
		if mode == radixOutUnorderedLimit && collector.foundGroups.Load() >= int64(keep) {
			collector.earlyStop.Store(true)
			st.ReleasePartition(partIdx)
			return nil
		}
		rc := st.PartitionRowCount(partIdx)
		if rc == 0 {
			st.ReleasePartition(partIdx)
			return nil
		}

		var tbl *radixPartTable
		var err error
		if reusableTbl != nil && *reusableTbl != nil && (budget <= 0 || (*reusableTbl).memBytes() <= budget) {
			tbl = *reusableTbl
			*reusableTbl = nil
			tbl.resetForNextPartition(seed, rc, budget)
		} else {
			if reusableTbl != nil && *reusableTbl != nil {
				releaseRadixPartTable(*reusableTbl)
				*reusableTbl = nil
			}
			tbl, err = acquireRadixPartTable(plan, seed, rc, budget, cp.opts.NullSemantics, cp.opts.ExactIntSumString)
		}
		if err == nil {
			err = st.ForEachChunk(partIdx, chunkScratch, func(ch []byte) error {
				return tbl.consumeChunk(wCtx, ch)
			})
		}

		if err == nil {
			htMem := tbl.memBytes()
			collector.activeHTMem.Add(htMem)
			collector.observePeakMem(store.LiveMemBytes())
			harvestErr := collector.harvestTable(wCtx, tbl, partSeq, scratch)
			collector.activeHTMem.Add(-htMem)
			if harvestErr == nil && reusableTbl != nil && (budget <= 0 || htMem <= budget) {
				*reusableTbl = tbl
			} else {
				releaseRadixPartTable(tbl)
			}
			tbl = nil
			st.ReleasePartition(partIdx)
			return harvestErr
		}

		releaseRadixPartTable(tbl)
		tbl = nil
		if !errors.Is(err, errRadixPartitionTooLarge) {
			st.ReleasePartition(partIdx)
			return err
		}

		// Partition hash table exceeded budget: recursively sub-partition on disk
		// with a fresh hash seed so arbitrarily tight MaxMemoryBytes or skewed
		// keys complete cleanly within RAM bounds.
		if depth >= radixMaxRecursiveDepth || budget < 16*1024 {
			st.ReleasePartition(partIdx)
			return ErrMemoryLimitExceeded
		}
		collector.recSplits.Add(1)

		const subParts = 16
		subShift := uint(64 - bits.TrailingZeros(uint(subParts)))
		nextSeed := radixNextSeed(seed, depth)
		subBufLimit := 2048
		if budget/int64(subParts*4) < int64(subBufLimit) {
			subBufLimit = max(int(budget/int64(subParts*4)), 256)
		}

		// Ensure parent store has a spill dir so sub-partitions nest cleanly under it.
		subStore := newRadixSpillStore(subParts, budget, store.SpillDir())
		defer subStore.Close()
		// Force sub-partitions to spill aggressively so sub-partition RAM stays tiny.
		if subStore.spillTrigger > budget/4 {
			subStore.spillTrigger = max(budget/4, 4096)
		}

		subBufs := make([][]byte, subParts)
		subCounts := make([]int64, subParts)
		repartErr := st.ForEachChunk(partIdx, chunkScratch, func(ch []byte) error {
			return repartitionRadixChunk(wCtx, plan, ch, nextSeed, subShift, subBufs, subCounts, subBufLimit, subStore)
		})
		// Release the parent partition now that all its tuples have been re-scattered.
		st.ReleasePartition(partIdx)
		if repartErr != nil {
			return repartErr
		}
		for sp := 0; sp < subParts; sp++ {
			if len(subBufs[sp]) > 0 {
				if err := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); err != nil {
					return err
				}
				subBufs[sp] = nil
			}
		}
		if err := subStore.SealForRead(); err != nil {
			return err
		}
		if err := subStore.EnsureMaxLiveBytes(budget / 4); err != nil {
			return err
		}

		// Propagate sub-spill observability back to parent store counters.
		defer func() {
			store.spillCount.Add(subStore.spillCount.Load())
			store.spilledParts.Add(subStore.spilledParts.Load())
			store.spilledBytes.Add(subStore.spilledBytes.Load())
		}()

		subBudget := budget - subStore.LiveMemBytes()
		if subBudget < budget/2 {
			subBudget = budget / 2
		}
		subShiftSeq := uint(4 * (radixMaxRecursiveDepth - (depth + 1)))
		var subReusable *radixPartTable
		defer func() {
			if subReusable != nil {
				releaseRadixPartTable(subReusable)
			}
		}()
		for sp := 0; sp < subParts; sp++ {
			subSeq := partSeq + (int64(sp) << subShiftSeq)
			if err := aggregatePartition(wCtx, subStore, sp, subSeq, depth+1, nextSeed, subBudget, &subReusable, chunkScratch, scratch); err != nil {
				return err
			}
		}
		return nil
	}

	for wi := 0; wi < p2Workers; wi++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scratch := AcquireExecutorScratch(maxMem)
			defer scratch.Release()
			var chunkScratch []byte
			var reusableTbl *radixPartTable
			defer func() {
				if reusableTbl != nil {
					releaseRadixPartTable(reusableTbl)
				}
			}()
			for {
				if mode == radixOutUnorderedLimit && collector.foundGroups.Load() >= int64(keep) {
					collector.earlyStop.Store(true)
					return
				}
				p := int(nextPart.Add(1) - 1)
				if p >= numParts {
					return
				}
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				if err := aggregatePartition(p2Ctx, store, p, int64(p)<<uint(4*radixMaxRecursiveDepth), 0, 0, partBudget, &reusableTbl, &chunkScratch, scratch); err != nil {
					setErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()

	if p2Err != nil {
		return nil, true, p2Err
	}

	stats.GroupsCreated = collector.totalGroups.Load()
	if pm := collector.peakMem.Load(); pm > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = pm
	}
	recordRadixTelemetry(numParts, store, collector.recSplits.Load(), collector.earlyStop.Load())

	// Finalize output according to mode.
	switch mode {
	case radixOutUnorderedLimit:
		sort.Slice(collector.partRows, func(i, j int) bool {
			return collector.partRows[i].partSeq < collector.partRows[j].partSeq
		})
		total := 0
		for _, pr := range collector.partRows {
			total += len(pr.rows)
		}
		if offset >= total {
			return nil, true, nil
		}
		selected := make([][]Value, 0, min(cp.plan.Limit, total-offset))
		skipped := 0
		for _, pr := range collector.partRows {
			for _, row := range pr.rows {
				if skipped < offset {
					skipped++
					continue
				}
				selected = append(selected, row)
				if len(selected) >= cp.plan.Limit {
					rows, err := cp.emitGroupedRows(ctx, selected, stats)
					return rows, true, err
				}
			}
		}
		rows, err := cp.emitGroupedRows(ctx, selected, stats)
		return rows, true, err

	case radixOutTopK:
		h := collector.topKHeap
		if len(h) == 0 {
			return nil, true, nil
		}
		sort.Slice(h, func(i, j int) bool {
			return collector.compareTopK(h[i].orderKeys, h[i].partSeq, h[i].entryIdx, h[j].orderKeys, h[j].partSeq, h[j].entryIdx) < 0
		})
		if offset >= len(h) {
			return nil, true, nil
		}
		h = h[offset:]
		if len(h) > cp.plan.Limit {
			h = h[:cp.plan.Limit]
		}
		selected := make([][]Value, len(h))
		for i, item := range h {
			selected[i] = item.row
		}
		rows, err := cp.emitGroupedRows(ctx, selected, stats)
		return rows, true, err

	default: // radixOutAll
		sort.Slice(collector.partRows, func(i, j int) bool {
			return collector.partRows[i].partSeq < collector.partRows[j].partSeq
		})
		total := 0
		for _, pr := range collector.partRows {
			total += len(pr.rows)
		}
		if total == 0 {
			return nil, true, nil
		}
		all := make([][]Value, 0, total)
		for _, pr := range collector.partRows {
			all = append(all, pr.rows...)
		}
		// HAVING was already applied inside Phase 2; run ORDER BY / OFFSET / LIMIT / PostProject / DISTINCT.
		cpNoHaving := *cp
		cpNoHaving.havingExpr = nil
		rows, err := cpNoHaving.finalizeGroupedTuples(ctx, all, stats)
		return rows, true, err
	}
}

func recordRadixTelemetry(numParts int, store *radixSpillStore, recSplits int64, earlyStopped bool) {
	if hooks := radixTestHooks.Load(); hooks != nil && hooks.onComplete != nil {
		hooks.onComplete(radixExecTelemetry{
			partitions:      numParts,
			spillCount:      store.spillCount.Load(),
			spilledParts:    store.spilledParts.Load(),
			spilledBytes:    store.spilledBytes.Load(),
			recursiveSplits: recSplits,
			earlyStopped:    earlyStopped,
			usedRadix:       true,
		})
	}
}
