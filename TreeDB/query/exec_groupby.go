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

const (
	aggFlagHasFloat uint8 = 1 << iota
	aggFlagHasVal
)

// aggExtra holds non-scalar aggregate state (Min/Max/First/Last/CountDistinct/Push/AddToSet)
// and overflow-only sumBig in a side slice so the hot aggState remains 24 bytes and pointer-free.
type aggExtra struct {
	sumBig   *big.Int         // allocated only on int64 overflow for exact integer subtotals
	val      Value            // Min, Max, First, Last
	elems    []Value          // CountDistinct, Push, AddToSet
	elemHash map[uint64][]int // hash -> indices in elems (only allocated for CountDistinct/AddToSet)
}

// aggState is a compact 24-byte pointer-free aggregate accumulator.
type aggState struct {
	count    int64
	sumBits  uint64 // int64 bits when !hasFloat; math.Float64bits when hasFloat
	extraIdx int32  // index into arenaGroupTable.aggExtras, or -1 if unused
	op       AggOp
	flags    uint8
}

func (s *aggState) hasFloat() bool        { return s.flags&aggFlagHasFloat != 0 }
func (s *aggState) setHasFloat()          { s.flags |= aggFlagHasFloat }
func (s *aggState) hasVal() bool          { return s.flags&aggFlagHasVal != 0 }
func (s *aggState) setHasVal()            { s.flags |= aggFlagHasVal }
func (s *aggState) sumInt() int64         { return int64(s.sumBits) }
func (s *aggState) setSumInt(v int64)     { s.sumBits = uint64(v) }
func (s *aggState) addSumInt(v int64)     { s.sumBits = uint64(int64(s.sumBits) + v) }
func (s *aggState) sumFloat() float64     { return math.Float64frombits(s.sumBits) }
func (s *aggState) setSumFloat(v float64) { s.sumBits = math.Float64bits(v) }

type groupEntry struct {
	hash uint64
	keys []Value
}

const (
	groupBucketSize = int64(unsafe.Sizeof(groupBucket{}))
	groupEntrySize  = int64(unsafe.Sizeof(groupEntry{}))
	aggStateSize    = int64(unsafe.Sizeof(aggState{}))
	aggExtraSize    = int64(unsafe.Sizeof(aggExtra{}))
)

// arenaGroupTable is a worker-local, open-addressed hash table backed by
// ByteArena and ValueArena for zero-per-row-allocation GROUP BY execution.
type arenaGroupTable struct {
	semantics         NullSemantics
	exactIntSumString bool
	keyCount          int
	aggSpecs          []compiledAggSpec
	buckets           []groupBucket
	entries           []groupEntry
	aggs              []aggState
	aggExtras         []aggExtra
	byteArena         *ByteArena
	valArena          *ValueArena
	maxMemBytes       int64
	extraBytes        int64 // tracks buckets + entries + aggs + aggExtras + distinct/push overhead
	sharedMem         *atomic.Int64
	accountedBytes    int64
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

func (t *arenaGroupTable) ensureAggExtra(st *aggState) (*aggExtra, error) {
	if st.extraIdx >= 0 {
		return &t.aggExtras[st.extraIdx], nil
	}
	if err := t.checkMemory(aggExtraSize); err != nil {
		return nil, err
	}
	idx := int32(len(t.aggExtras))
	t.aggExtras = append(t.aggExtras, aggExtra{})
	st.extraIdx = idx
	t.extraBytes += aggExtraSize
	return &t.aggExtras[idx], nil
}

func (t *arenaGroupTable) growTo(newCap int) error {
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

func (t *arenaGroupTable) grow() error {
	return t.growTo(len(t.buckets) * 2)
}

// reserveForMerge opportunistically pre-sizes buckets, entries, and aggs before
// merging worker tables to avoid repeated doubling reallocations. If pre-sizing
// would exceed maxMemBytes (e.g. when workers have heavily overlapping keys),
// it silently skips pre-sizing and lets insertNewGroup grow on demand.
func (t *arenaGroupTable) reserveForMerge(additionalEntries int) {
	if t.keyCount == 0 || additionalEntries <= 0 {
		return
	}
	targetEntries := len(t.entries) + additionalEntries
	newCap := len(t.buckets)
	if newCap < groupTableInitialCap {
		newCap = groupTableInitialCap
	}
	for targetEntries*groupTableLoadDen > newCap*groupTableLoadNum {
		newCap *= 2
	}
	if newCap > len(t.buckets) {
		newBucketBytes := int64(newCap) * groupBucketSize
		if t.checkMemory(newBucketBytes) == nil {
			_ = t.growTo(newCap)
		}
	}
	if cap(t.entries) < targetEntries {
		estDelta := int64(targetEntries-len(t.entries)) * (groupEntrySize + int64(len(t.aggSpecs))*aggStateSize)
		if t.checkMemory(estDelta) == nil {
			newEntries := make([]groupEntry, len(t.entries), targetEntries)
			copy(newEntries, t.entries)
			t.entries = newEntries
			if numAggs := len(t.aggSpecs); numAggs > 0 {
				targetAggs := targetEntries * numAggs
				if cap(t.aggs) < targetAggs {
					newAggs := make([]aggState, len(t.aggs), targetAggs)
					copy(newAggs, t.aggs)
					t.aggs = newAggs
				}
			}
		}
	}
}

func (t *arenaGroupTable) keysEqual(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 1 {
		a0, b0 := a[0], b[0]
		if a0.Kind == b0.Kind {
			switch a0.Kind {
			case KindString:
				return len(a0.Bytes) == len(b0.Bytes) && fastBytesEqualSameLen(a0.Bytes, b0.Bytes)
			case KindBytes:
				return (t.semantics == NullSemanticsSQL || a0.I64 == b0.I64) &&
					len(a0.Bytes) == len(b0.Bytes) && fastBytesEqualSameLen(a0.Bytes, b0.Bytes)
			case KindInt64, KindDateTime:
				return a0.I64 == b0.I64
			case KindUint64:
				return a0.U64 == b0.U64
			case KindBool:
				return a0.Bool == b0.Bool
			case KindNull, KindMissing:
				return true
			}
		}
		return ValuesEqualForGroup(a0, b0, t.semantics)
	}
	for i := range a {
		ai, bi := a[i], b[i]
		if ai.Kind == bi.Kind {
			switch ai.Kind {
			case KindString:
				if len(ai.Bytes) != len(bi.Bytes) || !fastBytesEqualSameLen(ai.Bytes, bi.Bytes) {
					return false
				}
				continue
			case KindBytes:
				if (t.semantics != NullSemanticsSQL && ai.I64 != bi.I64) ||
					len(ai.Bytes) != len(bi.Bytes) || !fastBytesEqualSameLen(ai.Bytes, bi.Bytes) {
					return false
				}
				continue
			case KindInt64, KindDateTime:
				if ai.I64 != bi.I64 {
					return false
				}
				continue
			case KindUint64:
				if ai.U64 != bi.U64 {
					return false
				}
				continue
			case KindBool:
				if ai.Bool != bi.Bool {
					return false
				}
				continue
			case KindNull, KindMissing:
				continue
			}
		}
		if !ValuesEqualForGroup(ai, bi, t.semantics) {
			return false
		}
	}
	return true
}

// findOrCreateGroup looks up keys in the open-addressed table. When the group
// already exists, this performs zero heap allocations.
func (t *arenaGroupTable) findGroup(keys []Value) int {
	if t.keyCount == 0 {
		if len(t.entries) == 1 {
			return 0
		}
		return -1
	}
	if len(t.entries) == 0 {
		return -1
	}
	h := HashValueTuple(keys)
	mask := uint64(len(t.buckets) - 1)
	idx := h & mask
	for {
		b := t.buckets[idx]
		if !b.occupied {
			return -1
		}
		if b.hash == h && t.keysEqual(t.entries[b.entryIdx].keys, keys) {
			return int(b.entryIdx)
		}
		idx = (idx + 1) & mask
	}
}

func (t *arenaGroupTable) currentSumFloat(st *aggState) float64 {
	if st.hasFloat() {
		return st.sumFloat()
	}
	if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
		sf, _ := new(big.Float).SetInt(t.aggExtras[st.extraIdx].sumBig).Float64()
		return sf
	}
	return float64(st.sumInt())
}

func (t *arenaGroupTable) findOrCreateGroup(keys []Value) (int, error) {
	if t.keyCount == 0 {
		if len(t.entries) == 1 {
			return 0, nil
		}
		return t.insertNewGroup(0, nil)
	}
	return t.findOrCreateGroupWithHash(HashValueTuple(keys), keys)
}

func (t *arenaGroupTable) findOrCreateGroupWithHash(h uint64, keys []Value) (int, error) {
	if t.keyCount == 0 {
		if len(t.entries) == 1 {
			return 0, nil
		}
		return t.insertNewGroupAt(0, nil, -1)
	}

	buckets := t.buckets
	entries := t.entries
	mask := uint64(len(buckets) - 1)
	idx := h & mask
	if len(keys) == 1 {
		k0 := keys[0]
		switch k0.Kind {
		case KindString:
			kb := k0.Bytes
			klen := len(kb)
			for {
				b := buckets[idx]
				if !b.occupied {
					break
				}
				if b.hash == h {
					ek := entries[b.entryIdx].keys
					if len(ek) == 1 {
						e0 := ek[0]
						if e0.Kind == KindString && len(e0.Bytes) == klen && fastBytesEqualSameLen(e0.Bytes, kb) {
							return int(b.entryIdx), nil
						}
					}
				}
				idx = (idx + 1) & mask
			}
		case KindInt64:
			ki := k0.I64
			for {
				b := buckets[idx]
				if !b.occupied {
					break
				}
				if b.hash == h {
					ek := entries[b.entryIdx].keys
					if len(ek) == 1 {
						e0 := ek[0]
						if e0.Kind == KindInt64 {
							if e0.I64 == ki {
								return int(b.entryIdx), nil
							}
						} else if ValuesEqualForGroup(e0, k0, t.semantics) {
							return int(b.entryIdx), nil
						}
					}
				}
				idx = (idx + 1) & mask
			}
		default:
			for {
				b := buckets[idx]
				if !b.occupied {
					break
				}
				if b.hash == h && t.keysEqual(entries[b.entryIdx].keys, keys) {
					return int(b.entryIdx), nil
				}
				idx = (idx + 1) & mask
			}
		}
	} else {
		for {
			b := buckets[idx]
			if !b.occupied {
				break
			}
			if b.hash == h && t.keysEqual(entries[b.entryIdx].keys, keys) {
				return int(b.entryIdx), nil
			}
			idx = (idx + 1) & mask
		}
	}

	// Rehash if load factor exceeded before inserting.
	bucketIdx := int(idx)
	if (len(t.entries)+1)*groupTableLoadDen > len(t.buckets)*groupTableLoadNum {
		if err := t.grow(); err != nil {
			return -1, err
		}
		bucketIdx = -1
	}
	return t.insertNewGroupAt(h, keys, bucketIdx)
}

func (t *arenaGroupTable) insertNewGroup(h uint64, keys []Value) (int, error) {
	return t.insertNewGroupAt(h, keys, -1)
}

func (t *arenaGroupTable) insertNewGroupAt(h uint64, keys []Value, bucketIdx int) (int, error) {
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

	for _, spec := range t.aggSpecs {
		t.aggs = append(t.aggs, aggState{op: spec.op, extraIdx: -1})
	}
	entryIdx := len(t.entries)
	t.entries = append(t.entries, groupEntry{
		hash: h,
		keys: storedKeys,
	})
	t.extraBytes += entryDelta

	if t.keyCount > 0 {
		var idx uint64
		if bucketIdx >= 0 {
			idx = uint64(bucketIdx)
		} else {
			mask := uint64(len(t.buckets) - 1)
			idx = h & mask
			for t.buckets[idx].occupied {
				idx = (idx + 1) & mask
			}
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
	var entryIdx int
	if len(keyExprs) == 0 {
		if len(t.entries) == 1 {
			entryIdx = 0
		} else {
			var err error
			entryIdx, err = t.insertNewGroup(0, nil)
			if err != nil {
				return err
			}
		}
	} else {
		for i, ke := range keyExprs {
			if ke.fastSlot >= 0 && ke.fastSlot < len(tuple) {
				keyScratch[i] = tuple[ke.fastSlot]
				continue
			}
			v, err := ke.expr.Eval(tuple, meta, rowArena, t.semantics)
			if err != nil {
				return err
			}
			keyScratch[i] = v
		}
		var err error
		entryIdx, err = t.findOrCreateGroup(keyScratch[:len(keyExprs)])
		if err != nil {
			return err
		}
	}

	numAggs := len(t.aggSpecs)
	aggBase := entryIdx * numAggs
	aggs := t.aggs[aggBase : aggBase+numAggs]

	for i := range t.aggSpecs {
		spec := &t.aggSpecs[i]
		st := &aggs[i]
		if spec.op == AggCountStar {
			st.count++
			continue
		}
		switch spec.fastKind {
		case aggFastField:
			if spec.fastSlot < len(tuple) {
				v := tuple[spec.fastSlot]
				if v.Kind == KindInt64 {
					switch spec.op {
					case AggSum:
						if err := t.addAggSumInt(st, v.I64); err != nil {
							return err
						}
						continue
					case AggAvg:
						st.count++
						st.setSumFloat(st.sumFloat() + float64(v.I64))
						st.setHasFloat()
						continue
					case AggCount:
						st.count++
						continue
					}
				}
				if err := t.updateAggState(st, v); err != nil {
					return err
				}
				continue
			}
		case aggFastFieldAddInt, aggFastFieldSubInt, aggFastFieldMulInt:
			if t.semantics != NullSemanticsMongo && spec.fastSlot < len(tuple) {
				if fv := tuple[spec.fastSlot]; fv.Kind == KindInt64 {
					var val int64
					switch spec.fastKind {
					case aggFastFieldAddInt:
						val = fv.I64 + spec.fastConst
					case aggFastFieldSubInt:
						val = fv.I64 - spec.fastConst
					case aggFastFieldMulInt:
						val = fv.I64 * spec.fastConst
					}
					switch spec.op {
					case AggSum:
						if err := t.addAggSumInt(st, val); err != nil {
							return err
						}
						continue
					case AggAvg:
						st.count++
						st.setSumFloat(st.sumFloat() + float64(val))
						st.setHasFloat()
						continue
					case AggCount:
						st.count++
						continue
					}
				}
			}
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
			if err := t.addAggSumInt(st, v.I64); err != nil {
				return err
			}
		case KindUint64:
			if err := t.addAggSumUint(st, v.U64); err != nil {
				return err
			}
		case KindFloat64:
			if t.semantics == NullSemanticsMongo || !math.IsNaN(v.F64) {
				st.count++
				if !st.hasFloat() {
					if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
						sf, _ := new(big.Float).SetInt(t.aggExtras[st.extraIdx].sumBig).Float64()
						t.aggExtras[st.extraIdx].sumBig = nil
						st.setSumFloat(sf)
					} else {
						st.setSumFloat(float64(st.sumInt()))
					}
					st.setHasFloat()
				}
				st.setSumFloat(st.sumFloat() + v.F64)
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
			st.setSumFloat(st.sumFloat() + f)
			st.setHasFloat()
		}
		return nil

	case AggMin:
		if v.IsNullOrMissing() {
			return nil
		}
		if !st.hasVal() {
			ex, err := t.ensureAggExtra(st)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			st.setHasVal()
			return nil
		}
		ex := &t.aggExtras[st.extraIdx]
		if cmp, ok := CompareValues(v, ex.val, t.semantics); ok && cmp < 0 {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
		}
		return nil

	case AggMax:
		if v.IsNullOrMissing() {
			return nil
		}
		if !st.hasVal() {
			ex, err := t.ensureAggExtra(st)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			st.setHasVal()
			return nil
		}
		ex := &t.aggExtras[st.extraIdx]
		if cmp, ok := CompareValues(v, ex.val, t.semantics); ok && cmp > 0 {
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
		}
		return nil

	case AggFirst:
		if !st.hasVal() {
			ex, err := t.ensureAggExtra(st)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(v, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			st.setHasVal()
		}
		return nil

	case AggLast:
		ex, err := t.ensureAggExtra(st)
		if err != nil {
			return err
		}
		cv, err := CloneValueInto(v, t.byteArena, t.valArena)
		if err != nil {
			return err
		}
		ex.val = cv
		st.setHasVal()
		return nil

	case AggPush:
		if v.Kind == KindMissing && t.semantics == NullSemanticsMongo {
			return nil
		}
		delta := ValueApproxBytes(v)
		if err := t.checkMemory(delta); err != nil {
			return err
		}
		ex, err := t.ensureAggExtra(st)
		if err != nil {
			return err
		}
		cv, err := CloneValueInto(v, t.byteArena, t.valArena)
		if err != nil {
			return err
		}
		ex.elems = append(ex.elems, cv)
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
		ex, err := t.ensureAggExtra(st)
		if err != nil {
			return err
		}
		h := HashValue(v)
		if ex.elemHash == nil {
			ex.elemHash = make(map[uint64][]int, 8)
			t.extraBytes += 256
		}
		if idxs, ok := ex.elemHash[h]; ok {
			for _, idx := range idxs {
				if ValuesEqualForGroup(ex.elems[idx], v, t.semantics) {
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
		newIdx := len(ex.elems)
		ex.elems = append(ex.elems, cv)
		ex.elemHash[h] = append(ex.elemHash[h], newIdx)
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
	numAggs := len(t.aggSpecs)
	for i := range src.entries {
		se := &src.entries[i]
		dstIdx, err := t.findOrCreateGroupWithHash(se.hash, se.keys)
		if err != nil {
			return err
		}
		dstBase := dstIdx * numAggs
		srcBase := i * numAggs
		for a := 0; a < numAggs; a++ {
			dstSt := &t.aggs[dstBase+a]
			srcSt := &src.aggs[srcBase+a]
			if err := t.mergeAggState(dstSt, srcSt, src); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *arenaGroupTable) mergeAggState(dst, src *aggState, srcTable *arenaGroupTable) error {
	switch dst.op {
	case AggCountStar, AggCount:
		dst.count += src.count
		return nil

	case AggSum:
		if src.count == 0 {
			return nil
		}
		dst.count += src.count
		var dstBig, srcBig *big.Int
		if dst.extraIdx >= 0 {
			dstBig = t.aggExtras[dst.extraIdx].sumBig
		}
		if src.extraIdx >= 0 {
			srcBig = srcTable.aggExtras[src.extraIdx].sumBig
		}
		if dst.hasFloat() || src.hasFloat() {
			if !dst.hasFloat() {
				if dstBig != nil {
					sf, _ := new(big.Float).SetInt(dstBig).Float64()
					t.aggExtras[dst.extraIdx].sumBig = nil
					dst.setSumFloat(sf)
				} else {
					dst.setSumFloat(float64(dst.sumInt()))
				}
				dst.setHasFloat()
			}
			if src.hasFloat() {
				dst.setSumFloat(dst.sumFloat() + src.sumFloat())
			} else if srcBig != nil {
				sf, _ := new(big.Float).SetInt(srcBig).Float64()
				dst.setSumFloat(dst.sumFloat() + sf)
			} else {
				dst.setSumFloat(dst.sumFloat() + float64(src.sumInt()))
			}
		} else if dstBig != nil || srcBig != nil {
			ex, err := t.ensureAggExtra(dst)
			if err != nil {
				return err
			}
			if ex.sumBig == nil {
				ex.sumBig = big.NewInt(dst.sumInt())
			}
			if srcBig != nil {
				ex.sumBig.Add(ex.sumBig, srcBig)
			} else {
				ex.sumBig.Add(ex.sumBig, big.NewInt(src.sumInt()))
			}
		} else if dCur, sCur := dst.sumInt(), src.sumInt(); (sCur > 0 && dCur > math.MaxInt64-sCur) || (sCur < 0 && dCur < math.MinInt64-sCur) {
			ex, err := t.ensureAggExtra(dst)
			if err != nil {
				return err
			}
			ex.sumBig = big.NewInt(dCur)
			ex.sumBig.Add(ex.sumBig, big.NewInt(sCur))
		} else {
			dst.addSumInt(src.sumInt())
		}
		return nil

	case AggAvg:
		dst.count += src.count
		dst.setSumFloat(dst.sumFloat() + src.sumFloat())
		if src.hasFloat() {
			dst.setHasFloat()
		}
		return nil

	case AggMin:
		if !src.hasVal() {
			return nil
		}
		return t.updateAggState(dst, srcTable.aggExtras[src.extraIdx].val)

	case AggMax:
		if !src.hasVal() {
			return nil
		}
		return t.updateAggState(dst, srcTable.aggExtras[src.extraIdx].val)

	case AggFirst:
		if !dst.hasVal() && src.hasVal() {
			ex, err := t.ensureAggExtra(dst)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(srcTable.aggExtras[src.extraIdx].val, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			dst.setHasVal()
		}
		return nil

	case AggLast:
		if src.hasVal() {
			ex, err := t.ensureAggExtra(dst)
			if err != nil {
				return err
			}
			cv, err := CloneValueInto(srcTable.aggExtras[src.extraIdx].val, t.byteArena, t.valArena)
			if err != nil {
				return err
			}
			ex.val = cv
			dst.setHasVal()
		}
		return nil

	case AggPush:
		if src.extraIdx < 0 {
			return nil
		}
		for _, v := range srcTable.aggExtras[src.extraIdx].elems {
			if err := t.updateAggState(dst, v); err != nil {
				return err
			}
		}
		return nil

	case AggCountDistinct, AggAddToSet:
		if src.extraIdx < 0 {
			return nil
		}
		for _, v := range srcTable.aggExtras[src.extraIdx].elems {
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
		if st.hasFloat() {
			return Float64Value(st.sumFloat())
		}
		if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
			sb := t.aggExtras[st.extraIdx].sumBig
			if sb.IsInt64() {
				return Int64Value(sb.Int64())
			}
			if t.semantics != NullSemanticsMongo && sb.IsUint64() {
				return Uint64Value(sb.Uint64())
			}
			if t.exactIntSumString {
				return StringValue(sb.String())
			}
			f, _ := new(big.Float).SetInt(sb).Float64()
			return Float64Value(f)
		}
		return Int64Value(st.sumInt())
	case AggAvg:
		if st.count == 0 {
			return NullValue()
		}
		return Float64Value(st.sumFloat() / float64(st.count))
	case AggMin, AggMax, AggFirst, AggLast:
		if !st.hasVal() || t.aggExtras[st.extraIdx].val.IsNullOrMissing() {
			return NullValue()
		}
		return CloneValueOwned(t.aggExtras[st.extraIdx].val)
	case AggPush, AggAddToSet:
		if st.extraIdx < 0 || len(t.aggExtras[st.extraIdx].elems) == 0 {
			return ArrayValue(nil)
		}
		elems := t.aggExtras[st.extraIdx].elems
		out := make([]Value, len(elems))
		for i, v := range elems {
			out[i] = CloneValueOwned(v)
		}
		return ArrayValue(out)
	default:
		return NullValue()
	}
}

// finalizeAggBorrowed returns the finalized aggregate value without cloning
// arena-backed bytes/arrays. The returned Value is valid only while t and its
// arenas remain alive.
func (t *arenaGroupTable) finalizeAggBorrowed(st *aggState) Value {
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
		if st.hasFloat() {
			return Float64Value(st.sumFloat())
		}
		if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
			sb := t.aggExtras[st.extraIdx].sumBig
			if sb.IsInt64() {
				return Int64Value(sb.Int64())
			}
			if t.semantics != NullSemanticsMongo && sb.IsUint64() {
				return Uint64Value(sb.Uint64())
			}
			if t.exactIntSumString {
				return StringValue(sb.String())
			}
			f, _ := new(big.Float).SetInt(sb).Float64()
			return Float64Value(f)
		}
		return Int64Value(st.sumInt())
	case AggAvg:
		if st.count == 0 {
			return NullValue()
		}
		return Float64Value(st.sumFloat() / float64(st.count))
	case AggMin, AggMax, AggFirst, AggLast:
		if !st.hasVal() {
			return NullValue()
		}
		return t.aggExtras[st.extraIdx].val
	case AggPush, AggAddToSet:
		if st.extraIdx < 0 || len(t.aggExtras[st.extraIdx].elems) == 0 {
			return ArrayValue(nil)
		}
		return ArrayValue(t.aggExtras[st.extraIdx].elems)
	default:
		return NullValue()
	}
}

func (t *arenaGroupTable) fillEntryBorrowed(entryIdx int, dst []Value) {
	e := &t.entries[entryIdx]
	copy(dst[:t.keyCount], e.keys)
	numAggs := len(t.aggSpecs)
	aggBase := entryIdx * numAggs
	for a := 0; a < numAggs; a++ {
		dst[t.keyCount+a] = t.finalizeAggBorrowed(&t.aggs[aggBase+a])
	}
}

func (t *arenaGroupTable) materializeEntryOwned(entryIdx int) []Value {
	numAggs := len(t.aggSpecs)
	row := make([]Value, t.keyCount+numAggs)
	e := &t.entries[entryIdx]
	for k := 0; k < t.keyCount; k++ {
		row[k] = CloneValueOwned(e.keys[k])
	}
	aggBase := entryIdx * numAggs
	for a := 0; a < numAggs; a++ {
		row[t.keyCount+a] = t.finalizeAgg(&t.aggs[aggBase+a])
	}
	return row
}

// Finalize materializes all grouped rows as owned tuples [Keys..., Aggs...].
func (t *arenaGroupTable) Finalize() [][]Value {
	numAggs := len(t.aggSpecs)
	// SQL/Mongo global aggregate (no GROUP BY keys) on empty input still emits 1 row.
	if t.keyCount == 0 && len(t.entries) == 0 {
		row := make([]Value, numAggs)
		for i, spec := range t.aggSpecs {
			empty := aggState{op: spec.op, extraIdx: -1}
			row[i] = t.finalizeAgg(&empty)
		}
		return [][]Value{row}
	}
	n := len(t.entries)
	cols := t.keyCount + numAggs
	out := make([][]Value, n)
	flat := make([]Value, n*cols)
	for i := range t.entries {
		e := &t.entries[i]
		row := flat[i*cols : (i+1)*cols]
		for k := 0; k < t.keyCount; k++ {
			row[k] = CloneValueOwned(e.keys[k])
		}
		aggBase := i * numAggs
		for a := 0; a < numAggs; a++ {
			row[t.keyCount+a] = t.finalizeAgg(&t.aggs[aggBase+a])
		}
		out[i] = row
	}
	return out
}

func (t *arenaGroupTable) addAggSumInt(st *aggState, v int64) error {
	st.count++
	if st.hasFloat() {
		st.setSumFloat(st.sumFloat() + float64(v))
		return nil
	}
	if st.extraIdx >= 0 && t.aggExtras[st.extraIdx].sumBig != nil {
		t.aggExtras[st.extraIdx].sumBig.Add(t.aggExtras[st.extraIdx].sumBig, big.NewInt(v))
		return nil
	}
	cur := st.sumInt()
	if (v > 0 && cur > math.MaxInt64-v) || (v < 0 && cur < math.MinInt64-v) {
		ex, err := t.ensureAggExtra(st)
		if err != nil {
			return err
		}
		ex.sumBig = big.NewInt(cur)
		ex.sumBig.Add(ex.sumBig, big.NewInt(v))
		return nil
	}
	st.addSumInt(v)
	return nil
}

func (t *arenaGroupTable) addAggSumUint(st *aggState, v uint64) error {
	if v <= math.MaxInt64 {
		return t.addAggSumInt(st, int64(v))
	}
	st.count++
	if st.hasFloat() {
		st.setSumFloat(st.sumFloat() + float64(v))
		return nil
	}
	ex, err := t.ensureAggExtra(st)
	if err != nil {
		return err
	}
	if ex.sumBig == nil {
		ex.sumBig = big.NewInt(st.sumInt())
	}
	ex.sumBig.Add(ex.sumBig, new(big.Int).SetUint64(v))
	return nil
}

func (t *arenaGroupTable) releaseMemory() {
	if t == nil {
		return
	}
	if t.sharedMem != nil && t.accountedBytes > 0 {
		t.sharedMem.Add(-t.accountedBytes)
		t.accountedBytes = 0
	}
	t.buckets = nil
	t.entries = nil
	t.aggs = nil
	t.aggExtras = nil
	t.extraBytes = 0
}
