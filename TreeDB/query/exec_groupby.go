package query

import (
	"math"
	"math/big"
	"sync/atomic"
	"unsafe"
)

const (
	groupTableInitialCap = 64
	groupTableLoadNum    = 7
	groupTableLoadDen    = 10
)

type groupBucket struct {
	hash     uint64
	occupied bool
	entryIdx int32
}

type aggState struct {
	op       AggOp
	count    int64
	sumInt   int64
	sumFloat float64
	sumBig   *big.Int // allocated only on int64 overflow for exact integer subtotals
	hasFloat bool
	hasVal   bool
	val      Value // Min, Max, First, Last
	// For CountDistinct, Push, AddToSet.
	elems    []Value
	elemHash map[uint64][]int // hash -> indices in elems (only allocated for CountDistinct/AddToSet)
}

type groupEntry struct {
	hash     uint64
	keys     []Value
	aggStart int // index into table.aggs
}

const (
	groupBucketSize = int64(unsafe.Sizeof(groupBucket{}))
	groupEntrySize  = int64(unsafe.Sizeof(groupEntry{}))
	aggStateSize    = int64(unsafe.Sizeof(aggState{}))
)

// arenaGroupTable is a worker-local, open-addressed hash table backed by
// ByteArena and ValueArena for zero-per-row-allocation GROUP BY execution.
type arenaGroupTable struct {
	semantics      NullSemantics
	keyCount       int
	aggSpecs       []compiledAggSpec
	buckets        []groupBucket
	entries        []groupEntry
	aggs           []aggState
	byteArena      *ByteArena
	valArena       *ValueArena
	maxMemBytes    int64
	extraBytes     int64 // tracks buckets + entries + aggs + distinct/push overhead
	sharedMem      *atomic.Int64
	accountedBytes int64
}

func newArenaGroupTable(
	keyCount int,
	aggSpecs []compiledAggSpec,
	semantics NullSemantics,
	byteArena *ByteArena,
	valArena *ValueArena,
	maxMemBytes int64,
	sharedMem *atomic.Int64,
) (*arenaGroupTable, error) {
	t := &arenaGroupTable{
		semantics:   semantics,
		keyCount:    keyCount,
		aggSpecs:    aggSpecs,
		byteArena:   byteArena,
		valArena:    valArena,
		maxMemBytes: maxMemBytes,
		sharedMem:   sharedMem,
	}
	initBuckets := groupTableInitialCap
	if keyCount == 0 {
		initBuckets = 4
	}
	bucketBytes := int64(initBuckets) * groupBucketSize
	if err := t.checkMemory(bucketBytes); err != nil {
		return nil, err
	}
	t.buckets = make([]groupBucket, initBuckets)
	t.extraBytes = bucketBytes
	if err := t.commitMemory(); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *arenaGroupTable) memoryUsed() int64 {
	return t.extraBytes + t.byteArena.AllocatedBytes() + t.valArena.AllocatedBytes()
}

func (t *arenaGroupTable) checkMemory(delta int64) error {
	if t.maxMemBytes <= 0 {
		return nil
	}
	cur := t.memoryUsed() + delta
	if t.sharedMem != nil {
		diff := cur - t.accountedBytes
		if diff > 0 && t.sharedMem.Load()+diff > t.maxMemBytes {
			return ErrMemoryLimitExceeded
		}
		return nil
	}
	if cur > t.maxMemBytes {
		return ErrMemoryLimitExceeded
	}
	return nil
}

func (t *arenaGroupTable) commitMemory() error {
	cur := t.memoryUsed()
	if t.sharedMem != nil {
		diff := cur - t.accountedBytes
		if diff > 0 {
			t.accountedBytes = cur
			if t.maxMemBytes > 0 && t.sharedMem.Add(diff) > t.maxMemBytes {
				return ErrMemoryLimitExceeded
			}
		}
		return nil
	}
	if t.maxMemBytes > 0 && cur > t.maxMemBytes {
		return ErrMemoryLimitExceeded
	}
	return nil
}

func (t *arenaGroupTable) grow() error {
	newCap := len(t.buckets) * 2
	if newCap < groupTableInitialCap {
		newCap = groupTableInitialCap
	}
	newBucketBytes := int64(newCap) * groupBucketSize
	if err := t.checkMemory(newBucketBytes); err != nil {
		return err
	}
	oldBucketBytes := int64(len(t.buckets)) * groupBucketSize
	newBuckets := make([]groupBucket, newCap)
	mask := uint64(newCap - 1)
	for i := range t.entries {
		h := t.entries[i].hash
		idx := h & mask
		for newBuckets[idx].occupied {
			idx = (idx + 1) & mask
		}
		newBuckets[idx] = groupBucket{
			hash:     h,
			occupied: true,
			entryIdx: int32(i),
		}
	}
	t.buckets = newBuckets
	t.extraBytes += newBucketBytes - oldBucketBytes
	return t.commitMemory()
}

func (t *arenaGroupTable) keysEqual(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !ValuesEqualForGroup(a[i], b[i], t.semantics) {
			return false
		}
	}
	return true
}

// findOrCreateGroup looks up keys in the open-addressed table. When the group
// already exists, this performs zero heap allocations.
func (t *arenaGroupTable) findOrCreateGroup(keys []Value) (int, error) {
	if t.keyCount == 0 {
		if len(t.entries) == 1 {
			return 0, nil
		}
		return t.insertNewGroup(0, nil)
	}

	h := HashValueTuple(keys)
	mask := uint64(len(t.buckets) - 1)
	idx := h & mask
	for {
		b := t.buckets[idx]
		if !b.occupied {
			break
		}
		if b.hash == h && t.keysEqual(t.entries[b.entryIdx].keys, keys) {
			return int(b.entryIdx), nil
		}
		idx = (idx + 1) & mask
	}

	// Rehash if load factor exceeded before inserting.
	if (len(t.entries)+1)*groupTableLoadDen > len(t.buckets)*groupTableLoadNum {
		if err := t.grow(); err != nil {
			return -1, err
		}
	}
	return t.insertNewGroup(h, keys)
}

func (t *arenaGroupTable) insertNewGroup(h uint64, keys []Value) (int, error) {
	entryDelta := groupEntrySize + int64(len(t.aggSpecs))*aggStateSize
	if err := t.checkMemory(entryDelta); err != nil {
		return -1, err
	}

	var storedKeys []Value
	if len(keys) > 0 {
		var err error
		storedKeys, err = t.valArena.Alloc(len(keys))
		if err != nil {
			return -1, err
		}
		for i := range keys {
			k := keys[i]
			if k.Kind == KindMissing {
				k = NullValue()
			}
			cv, err := CloneValueInto(k, t.byteArena, t.valArena)
			if err != nil {
				return -1, err
			}
			storedKeys[i] = cv
		}
	}

	aggStart := len(t.aggs)
	for _, spec := range t.aggSpecs {
		t.aggs = append(t.aggs, aggState{op: spec.op})
	}
	entryIdx := len(t.entries)
	t.entries = append(t.entries, groupEntry{
		hash:     h,
		keys:     storedKeys,
		aggStart: aggStart,
	})
	t.extraBytes += entryDelta

	if t.keyCount > 0 {
		mask := uint64(len(t.buckets) - 1)
		idx := h & mask
		for t.buckets[idx].occupied {
			idx = (idx + 1) & mask
		}
		t.buckets[idx] = groupBucket{
			hash:     h,
			occupied: true,
			entryIdx: int32(entryIdx),
		}
	}
	if err := t.commitMemory(); err != nil {
		return -1, err
	}
	return entryIdx, nil
}

// UpdateRow evaluates group keys and aggregates for one row and updates the
// worker-local table. Performs 0 heap allocations on existing groups with
// scalar aggregates.
func (t *arenaGroupTable) UpdateRow(
	tuple []Value,
	meta RowMeta,
	keyExprs []compiledNamedExpr,
	keyScratch []Value,
	rowArena *ByteArena,
) error {
	for i, ke := range keyExprs {
		v, err := ke.expr.Eval(tuple, meta, rowArena, t.semantics)
		if err != nil {
			return err
		}
		keyScratch[i] = v
	}

	entryIdx, err := t.findOrCreateGroup(keyScratch[:len(keyExprs)])
	if err != nil {
		return err
	}
	aggBase := t.entries[entryIdx].aggStart

	for i, spec := range t.aggSpecs {
		st := &t.aggs[aggBase+i]
		if spec.op == AggCountStar {
			st.count++
			continue
		}
		v, err := spec.expr.Eval(tuple, meta, rowArena, t.semantics)
		if err != nil {
			return err
		}
		if err := t.updateAggState(st, v); err != nil {
			return err
		}
	}
	if t.sharedMem != nil && t.memoryUsed() > t.accountedBytes {
		if err := t.commitMemory(); err != nil {
			return err
		}
	}
	return nil
}

func (t *arenaGroupTable) updateAggState(st *aggState, v Value) error {
	switch st.op {
	case AggCountStar:
		st.count++
		return nil

	case AggCount:
		if !v.IsNullOrMissing() {
			st.count++
		}
		return nil

	case AggSum:
		if v.IsNullOrMissing() {
			return nil
		}
		if t.semantics == NullSemanticsSQL && v.Kind == KindDateTime {
			v = Int64Value(v.I64)
		}
		switch v.Kind {
		case KindInt64:
			st.count++
			if st.hasFloat {
				st.sumFloat += float64(v.I64)
			} else if st.sumBig != nil {
				st.sumBig.Add(st.sumBig, big.NewInt(v.I64))
			} else if (v.I64 > 0 && st.sumInt > math.MaxInt64-v.I64) || (v.I64 < 0 && st.sumInt < math.MinInt64-v.I64) {
				st.sumBig = big.NewInt(st.sumInt)
				st.sumBig.Add(st.sumBig, big.NewInt(v.I64))
			} else {
				st.sumInt += v.I64
			}
		case KindFloat64:
			if t.semantics == NullSemanticsMongo || !math.IsNaN(v.F64) {
				st.count++
				if !st.hasFloat {
					if st.sumBig != nil {
						st.sumFloat, _ = new(big.Float).SetInt(st.sumBig).Float64()
						st.sumBig = nil
					} else {
						st.sumFloat = float64(st.sumInt)
					}
					st.hasFloat = true
				}
				st.sumFloat += v.F64
			}
		default:
			// In both SQL (non-numeric ignored) and Mongo ($sum ignores non-numeric), skip.
		}
		return nil

	case AggAvg:
		if v.IsNullOrMissing() {
			return nil
		}
		if t.semantics == NullSemanticsSQL && v.Kind == KindDateTime {
			v = Int64Value(v.I64)
		}
		if f, ok := v.AsFloat64(); ok && (t.semantics == NullSemanticsMongo || !math.IsNaN(f)) {
			st.count++
			st.sumFloat += f
			st.hasFloat = true
		}
		return nil

	case AggMin:
		if v.IsNullOrMissing() {
			return nil
		}
		if !st.hasVal {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			st.val = cv
			st.hasVal = true
			return nil
		}
		if cmp, ok := CompareValues(v, st.val, t.semantics); ok && cmp < 0 {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			st.val = cv
		}
		return nil

	case AggMax:
		if v.IsNullOrMissing() {
			return nil
		}
		if !st.hasVal {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			st.val = cv
			st.hasVal = true
			return nil
		}
		if cmp, ok := CompareValues(v, st.val, t.semantics); ok && cmp > 0 {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			st.val = cv
		}
		return nil

	case AggFirst:
		if !st.hasVal {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			st.val = cv
			st.hasVal = true
		}
		return nil

	case AggLast:
		cv, err := CloneValueInto(v, t.byteArena, t.valArena)
		if err != nil {
			return err
		}
		st.val = cv
		st.hasVal = true
		return nil

	case AggPush:
		if v.Kind == KindMissing && t.semantics == NullSemanticsMongo {
			return nil
		}
		delta := ValueApproxBytes(v)
		if err := t.checkMemory(delta); err != nil {
			return err
		}
		cv, err := CloneValueInto(v, t.byteArena, t.valArena)
		if err != nil {
			return err
		}
		st.elems = append(st.elems, cv)
		t.extraBytes += valueElemSize
		return nil

	case AggCountDistinct, AggAddToSet:
		if st.op == AggCountDistinct {
			if v.IsNullOrMissing() {
				return nil
			}
		} else if v.Kind == KindMissing {
			return nil
		}
		h := HashValue(v)
		if st.elemHash == nil {
			st.elemHash = make(map[uint64][]int, 8)
			t.extraBytes += 256
		}
		if idxs, ok := st.elemHash[h]; ok {
			for _, idx := range idxs {
				if ValuesEqualForGroup(st.elems[idx], v, t.semantics) {
					return nil
				}
			}
		}
		delta := ValueApproxBytes(v) + 32
		if err := t.checkMemory(delta); err != nil {
			return err
		}
		cv, err := CloneValueInto(v, t.byteArena, t.valArena)
		if err != nil {
			return err
		}
		newIdx := len(st.elems)
		st.elems = append(st.elems, cv)
		st.elemHash[h] = append(st.elemHash[h], newIdx)
		st.count++
		t.extraBytes += valueElemSize + 32
		return nil
	}
	return nil
}

// Merge merges src into t (used after parallel scan to combine worker-local tables).
func (t *arenaGroupTable) Merge(src *arenaGroupTable) error {
	if src == nil || len(src.entries) == 0 {
		return nil
	}
	for i := range src.entries {
		se := &src.entries[i]
		dstIdx, err := t.findOrCreateGroup(se.keys)
		if err != nil {
			return err
		}
		dstBase := t.entries[dstIdx].aggStart
		srcBase := se.aggStart
		for a := range t.aggSpecs {
			dstSt := &t.aggs[dstBase+a]
			srcSt := &src.aggs[srcBase+a]
			if err := t.mergeAggState(dstSt, srcSt); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *arenaGroupTable) mergeAggState(dst, src *aggState) error {
	switch dst.op {
	case AggCountStar, AggCount:
		dst.count += src.count
		return nil

	case AggSum:
		if src.count == 0 {
			return nil
		}
		dst.count += src.count
		if dst.hasFloat || src.hasFloat {
			if !dst.hasFloat {
				if dst.sumBig != nil {
					dst.sumFloat, _ = new(big.Float).SetInt(dst.sumBig).Float64()
					dst.sumBig = nil
				} else {
					dst.sumFloat = float64(dst.sumInt)
				}
				dst.hasFloat = true
			}
			if src.hasFloat {
				dst.sumFloat += src.sumFloat
			} else if src.sumBig != nil {
				sf, _ := new(big.Float).SetInt(src.sumBig).Float64()
				dst.sumFloat += sf
			} else {
				dst.sumFloat += float64(src.sumInt)
			}
		} else if dst.sumBig != nil || src.sumBig != nil {
			if dst.sumBig == nil {
				dst.sumBig = big.NewInt(dst.sumInt)
			}
			if src.sumBig != nil {
				dst.sumBig.Add(dst.sumBig, src.sumBig)
			} else {
				dst.sumBig.Add(dst.sumBig, big.NewInt(src.sumInt))
			}
		} else if (src.sumInt > 0 && dst.sumInt > math.MaxInt64-src.sumInt) || (src.sumInt < 0 && dst.sumInt < math.MinInt64-src.sumInt) {
			dst.sumBig = big.NewInt(dst.sumInt)
			dst.sumBig.Add(dst.sumBig, big.NewInt(src.sumInt))
		} else {
			dst.sumInt += src.sumInt
		}
		return nil

	case AggAvg:
		dst.count += src.count
		dst.sumFloat += src.sumFloat
		if src.hasFloat {
			dst.hasFloat = true
		}
		return nil

	case AggMin:
		if !src.hasVal {
			return nil
		}
		return t.updateAggState(dst, src.val)

	case AggMax:
		if !src.hasVal {
			return nil
		}
		return t.updateAggState(dst, src.val)

	case AggFirst:
		if !dst.hasVal && src.hasVal {
			cv, err := CloneValueInto(src.val, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			dst.val = cv
			dst.hasVal = true
		}
		return nil

	case AggLast:
		if src.hasVal {
			cv, err := CloneValueInto(src.val, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			dst.val = cv
			dst.hasVal = true
		}
		return nil

	case AggPush:
		for _, v := range src.elems {
			if err := t.updateAggState(dst, v); err != nil {
				return err
			}
		}
		return nil

	case AggCountDistinct, AggAddToSet:
		for _, v := range src.elems {
			if err := t.updateAggState(dst, v); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

func (t *arenaGroupTable) finalizeAgg(st *aggState) Value {
	switch st.op {
	case AggCountStar, AggCount, AggCountDistinct:
		return Int64Value(st.count)
	case AggSum:
		if st.count == 0 {
			if t.semantics == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		if st.hasFloat {
			return Float64Value(st.sumFloat)
		}
		if st.sumBig != nil {
			if st.sumBig.IsInt64() {
				return Int64Value(st.sumBig.Int64())
			}
			f, _ := new(big.Float).SetInt(st.sumBig).Float64()
			return Float64Value(f)
		}
		return Int64Value(st.sumInt)
	case AggAvg:
		if st.count == 0 {
			return NullValue()
		}
		return Float64Value(st.sumFloat / float64(st.count))
	case AggMin, AggMax, AggFirst, AggLast:
		if !st.hasVal || st.val.IsNullOrMissing() {
			return NullValue()
		}
		return CloneValueOwned(st.val)
	case AggPush, AggAddToSet:
		if len(st.elems) == 0 {
			return ArrayValue(nil)
		}
		out := make([]Value, len(st.elems))
		for i, v := range st.elems {
			out[i] = CloneValueOwned(v)
		}
		return ArrayValue(out)
	default:
		return NullValue()
	}
}

// Finalize materializes all grouped rows as owned tuples [Keys..., Aggs...].
func (t *arenaGroupTable) Finalize() [][]Value {
	// SQL/Mongo global aggregate (no GROUP BY keys) on empty input still emits 1 row.
	if t.keyCount == 0 && len(t.entries) == 0 {
		row := make([]Value, len(t.aggSpecs))
		for i, spec := range t.aggSpecs {
			empty := aggState{op: spec.op}
			row[i] = t.finalizeAgg(&empty)
		}
		return [][]Value{row}
	}
	out := make([][]Value, len(t.entries))
	for i := range t.entries {
		e := &t.entries[i]
		row := make([]Value, t.keyCount+len(t.aggSpecs))
		for k := 0; k < t.keyCount; k++ {
			row[k] = CloneValueOwned(e.keys[k])
		}
		for a := range t.aggSpecs {
			row[t.keyCount+a] = t.finalizeAgg(&t.aggs[e.aggStart+a])
		}
		out[i] = row
	}
	return out
}
