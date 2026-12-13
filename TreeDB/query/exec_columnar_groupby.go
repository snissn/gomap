package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/zeebo/xxh3"
)

// Bounded pointer-free slab pools for per-part columnar aggregation workspaces.
// Every pooled slice contains zero Go pointers, avoiding GC mark/scan overhead
// while keeping per-part heap churn near zero across thousands of parts.
const maxPooledColumnarSlabBytes = 8 << 20 // 8 MiB cap per pooled slab

var (
	columnarUint32SlabPool     sync.Pool // *[]uint32
	columnarInt64SlabPool      sync.Pool // *[]int64
	columnarUint8SlabPool      sync.Pool // *[]uint8
	columnarFastIntAggSlabPool sync.Pool // *[]fastIntAggAccum
	columnarInt64TagTablePool  sync.Pool // *int64TagGroupTable
)

func acquireUint32Slab(n int) []uint32 {
	if n <= 0 {
		return nil
	}
	if p := columnarUint32SlabPool.Get(); p != nil {
		s := *p.(*[]uint32)
		if cap(s) >= n {
			s = s[:n]
			clear(s)
			return s
		}
		// Keep the smaller slab in the pool if it's still useful.
		if cap(s) > 0 && cap(s)*4 <= maxPooledColumnarSlabBytes {
			columnarUint32SlabPool.Put(p)
		}
	}
	return make([]uint32, n)
}

func releaseUint32Slab(s []uint32) {
	if cap(s) == 0 || cap(s)*4 > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarUint32SlabPool.Put(&s)
}

func acquireInt64Slab(n int) []int64 {
	if n <= 0 {
		return nil
	}
	if p := columnarInt64SlabPool.Get(); p != nil {
		s := *p.(*[]int64)
		if cap(s) >= n {
			s = s[:n]
			clear(s)
			return s
		}
		if cap(s) > 0 && cap(s)*8 <= maxPooledColumnarSlabBytes {
			columnarInt64SlabPool.Put(p)
		}
	}
	return make([]int64, n)
}

func releaseInt64Slab(s []int64) {
	if cap(s) == 0 || cap(s)*8 > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarInt64SlabPool.Put(&s)
}

func acquireUint8Slab(n int) []uint8 {
	if n <= 0 {
		return nil
	}
	if p := columnarUint8SlabPool.Get(); p != nil {
		s := *p.(*[]uint8)
		if cap(s) >= n {
			s = s[:n]
			clear(s)
			return s
		}
		if cap(s) > 0 && cap(s) <= maxPooledColumnarSlabBytes {
			columnarUint8SlabPool.Put(p)
		}
	}
	return make([]uint8, n)
}

func releaseUint8Slab(s []uint8) {
	if cap(s) == 0 || cap(s) > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarUint8SlabPool.Put(&s)
}

func acquireFastIntAggSlab(n int) []fastIntAggAccum {
	if n <= 0 {
		return nil
	}
	if p := columnarFastIntAggSlabPool.Get(); p != nil {
		s := *p.(*[]fastIntAggAccum)
		if cap(s) >= n {
			s = s[:n]
			clear(s)
			return s
		}
		if cap(s) > 0 && cap(s)*32 <= maxPooledColumnarSlabBytes {
			columnarFastIntAggSlabPool.Put(p)
		}
	}
	return make([]fastIntAggAccum, n)
}

func releaseFastIntAggSlab(s []fastIntAggAccum) {
	if cap(s) == 0 || cap(s)*32 > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarFastIntAggSlabPool.Put(&s)
}

func acquireInt64TagGroupTable(initCap int, numAggs int) *int64TagGroupTable {
	if p := columnarInt64TagTablePool.Get(); p != nil {
		t := p.(*int64TagGroupTable)
		clear(t.tags)
		t.keys = t.keys[:0]
		t.aggs = t.aggs[:0]
		t.numAggs = numAggs
		return t
	}
	return newInt64TagGroupTable(initCap, numAggs)
}

func releaseInt64TagGroupTable(t *int64TagGroupTable) {
	if t == nil || t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	t.keys = t.keys[:0]
	t.aggs = t.aggs[:0]
	columnarInt64TagTablePool.Put(t)
}

// fmix64 is MurmurHash3's 64-bit finalizer, used for tag-filtered open
// addressing and skew-resistant pair-hash partitioning.
func fmix64(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	k ^= k >> 33
	return k
}

// pairHash computes an order-sensitive 64-bit hash for (k, v) pairs so k == v
// never cancels to a constant.
func pairHash(k, v int64) uint64 {
	return fmix64(fmix64(uint64(k)) ^ (fmix64(uint64(v))*0x9e3779b97f4a7c15 + 0x517cc1b727220a95))
}

// fastIntAggSpec describes a simple columnar aggregate that can accumulate
// directly over an int64 column slice without tuple materialization.
type fastIntAggSpec struct {
	op      AggOp
	colSlot int // -1 for AggCountStar
}

// fastIntAggAccum is a 32-byte pointer-free accumulator supporting exact
// 128-bit sums, counts, min, and max without per-row allocations.
type fastIntAggAccum struct {
	count int64
	sumLo uint64
	sumHi int64
	ext   int64 // min or max
}

func (a *fastIntAggAccum) addInt(v int64) {
	a.count++
	uv := uint64(v)
	prev := a.sumLo
	a.sumLo += uv
	if a.sumLo < prev {
		a.sumHi++
	}
	if v < 0 {
		a.sumHi--
	}
}

func (a *fastIntAggAccum) mergeInt(o *fastIntAggAccum, op AggOp) {
	if o.count == 0 {
		return
	}
	switch op {
	case AggCountStar, AggCount:
		a.count += o.count
	case AggSum, AggAvg:
		prev := a.sumLo
		a.sumLo += o.sumLo
		a.sumHi += o.sumHi
		if a.sumLo < prev {
			a.sumHi++
		}
		a.count += o.count
	case AggMin:
		if a.count == 0 || o.ext < a.ext {
			a.ext = o.ext
		}
		a.count += o.count
	case AggMax:
		if a.count == 0 || o.ext > a.ext {
			a.ext = o.ext
		}
		a.count += o.count
	}
}

func (a *fastIntAggAccum) applyToArenaState(tbl *arenaGroupTable, st *aggState, op AggOp) error {
	if a.count == 0 {
		return nil
	}
	switch op {
	case AggCountStar, AggCount:
		st.count += a.count
	case AggAvg:
		loSigned := int64(a.sumLo)
		var delta float64
		if (a.sumHi == 0 && loSigned >= 0) || (a.sumHi == -1 && loSigned < 0) {
			delta = float64(loSigned)
		} else {
			delta, _ = new(big.Float).SetInt(int128ToBigInt(a.sumLo, a.sumHi)).Float64()
		}
		if st.hasFloat() {
			st.setSumFloat(st.sumFloat() + delta)
		} else {
			st.setSumFloat(float64(st.sumInt()) + delta)
			st.setHasFloat()
		}
		st.count += a.count
	case AggSum:
		// Check if 128-bit sum fits in signed int64.
		loSigned := int64(a.sumLo)
		fitsI64 := (a.sumHi == 0 && loSigned >= 0) || (a.sumHi == -1 && loSigned < 0)
		if fitsI64 && st.extraIdx < 0 && !st.hasFloat() {
			cur := st.sumInt()
			if !((loSigned > 0 && cur > math.MaxInt64-loSigned) || (loSigned < 0 && cur < math.MinInt64-loSigned)) {
				st.setSumInt(cur + loSigned)
				st.count += a.count
				return nil
			}
		}
		// Exact big.Int fallback for int64 overflow.
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		if extra.sumBig == nil {
			extra.sumBig = big.NewInt(st.sumInt())
		}
		delta := int128ToBigInt(a.sumLo, a.sumHi)
		extra.sumBig.Add(extra.sumBig, delta)
		if extra.sumBig.IsInt64() {
			st.setSumInt(extra.sumBig.Int64())
			extra.sumBig = nil
		}
		st.count += a.count
	case AggMin:
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		v := Int64Value(a.ext)
		if !st.hasVal() {
			extra.val = v
			st.setHasVal()
		} else if cmp, ok := CompareValues(v, extra.val, tbl.semantics); ok && cmp < 0 {
			extra.val = v
		}
		st.count += a.count
	case AggMax:
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		v := Int64Value(a.ext)
		if !st.hasVal() {
			extra.val = v
			st.setHasVal()
		} else if cmp, ok := CompareValues(v, extra.val, tbl.semantics); ok && cmp > 0 {
			extra.val = v
		}
		st.count += a.count
	}
	return nil
}

func int128ToBigInt(lo uint64, hi int64) *big.Int {
	b := big.NewInt(hi)
	b.Lsh(b, 64)
	var loBig big.Int
	loBig.SetUint64(lo)
	return b.Add(b, &loBig)
}

// compileFastSingleKeyGroupBy inspects cp to see if it is a single-key
// field-ref GROUP BY with simple scalar aggregates on direct int64 fields
// (COUNT(*)/COUNT/SUM/AVG/MIN/MAX).
func (cp *CompiledPlan) compileFastSingleKeyGroupBy() (keySlot int, aggs []fastIntAggSpec, ok bool) {
	if len(cp.groupKeys) != 1 || len(cp.preProject) != 0 {
		return -1, nil, false
	}
	ke := cp.groupKeys[0].expr
	if ke == nil || ke.kind != ExprFieldRef || ke.slotIdx < 0 || len(ke.subPath) != 0 {
		return -1, nil, false
	}
	keySlot = ke.slotIdx
	aggs = make([]fastIntAggSpec, len(cp.groupAggs))
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			aggs[i] = fastIntAggSpec{op: AggCountStar, colSlot: -1}
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			if a.expr == nil || a.expr.kind != ExprFieldRef || a.expr.slotIdx < 0 || len(a.expr.subPath) != 0 {
				return -1, nil, false
			}
			aggs[i] = fastIntAggSpec{op: a.op, colSlot: a.expr.slotIdx}
		default:
			return -1, nil, false
		}
	}
	return keySlot, aggs, true
}

func fastIntAggColumnsReady(batch *collections.ProjectedColumnBatch, aggs []fastIntAggSpec) bool {
	n := batch.Rows
	for _, a := range aggs {
		if a.colSlot < 0 {
			continue
		}
		if a.colSlot >= len(batch.Columns) {
			return false
		}
		c := &batch.Columns[a.colSlot]
		if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != n {
			return false
		}
	}
	return true
}

func updateFastIntAggsRow(batch *collections.ProjectedColumnBatch, aggs []fastIntAggSpec, dst []fastIntAggAccum, r int) {
	for ai, a := range aggs {
		acc := &dst[ai]
		if a.op == AggCountStar {
			acc.count++
			continue
		}
		col := &batch.Columns[a.colSlot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			continue
		}
		switch a.op {
		case AggCount:
			acc.count++
		case AggSum, AggAvg:
			acc.addInt(col.Int64s[r])
		case AggMin:
			v := col.Int64s[r]
			if acc.count == 0 || v < acc.ext {
				acc.ext = v
			}
			acc.count++
		case AggMax:
			v := col.Int64s[r]
			if acc.count == 0 || v > acc.ext {
				acc.ext = v
			}
			acc.count++
		}
	}
}

// accumulateDictKeyPart performs O(1) dictionary-code direct-indexed
// aggregation over a single typedcolumn part (zero per-row hashing or string
// comparisons), then merges only active dictionary entries into tbl.
func accumulateDictKeyPart(
	batch *collections.ProjectedColumnBatch,
	keySlot int,
	aggs []fastIntAggSpec,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if keySlot < 0 || keySlot >= len(batch.Columns) {
		return false, nil
	}
	keyCol := &batch.Columns[keySlot]
	if !isDictStringColumn(keyCol, batch.Rows) {
		return false, nil
	}
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	if !fastIntAggColumnsReady(batch, aggs) {
		return accumulateDictKeyFloatPart(batch, keySlot, aggs, filtered, matched, tbl, scratch)
	}
	if filtered && len(matched) == 0 {
		return true, nil
	}

	dictLen := dictColumnLen(keyCol)
	numAggs := len(aggs)
	// Decline the part-local direct-indexed array if its workspace would
	// exceed half the query memory budget so selective queries can still run.
	if tbl.maxMemBytes > 0 && int64(dictLen)*(int64(numAggs)*32+1) > tbl.maxMemBytes/2 {
		return false, nil
	}
	codes := keyCol.DictCodes
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil

	// Specialized zero-closure single-aggregate hot paths when key and
	// visibility are dense (non-null key, no visibility bitmap).
	if numAggs == 1 && !keyNullable && batch.Visible == nil {
		a0 := aggs[0]
		uDict := uint32(dictLen)
		if a0.op == AggCountStar {
			counts := acquireInt64Slab(dictLen)
			defer releaseInt64Slab(counts)
			if filtered {
				for _, r := range matched {
					if c := uint32(codes[r]); c < uDict {
						counts[c]++
					}
				}
			} else {
				for _, c := range codes {
					if uc := uint32(c); uc < uDict {
						counts[uc]++
					}
				}
			}
			for ci, cnt := range counts {
				if cnt == 0 {
					continue
				}
				scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
				entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
				if err != nil {
					return true, err
				}
				tbl.aggs[entryIdx].count += cnt
			}
			return true, nil
		}
		col := &batch.Columns[a0.colSlot]
		if col.Valid == nil && col.Missing == nil {
			vals := col.Int64s
			partAggs := acquireFastIntAggSlab(dictLen)
			defer releaseFastIntAggSlab(partAggs)
			switch a0.op {
			case AggCount:
				if filtered {
					for _, r := range matched {
						if c := uint32(codes[r]); c < uDict {
							partAggs[c].count++
						}
					}
				} else {
					for _, c := range codes {
						if uc := uint32(c); uc < uDict {
							partAggs[uc].count++
						}
					}
				}
			case AggSum, AggAvg:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						prev := acc.sumLo
						acc.sumLo += uint64(v)
						if v < 0 {
							acc.sumHi--
						}
						if acc.sumLo < prev {
							acc.sumHi++
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						prev := acc.sumLo
						acc.sumLo += uint64(v)
						if v < 0 {
							acc.sumHi--
						}
						if acc.sumLo < prev {
							acc.sumHi++
						}
						acc.count++
					}
				}
			case AggMax:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						if acc.count == 0 || v > acc.ext {
							acc.ext = v
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						if acc.count == 0 || v > acc.ext {
							acc.ext = v
						}
						acc.count++
					}
				}
			case AggMin:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						if acc.count == 0 || v < acc.ext {
							acc.ext = v
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						if acc.count == 0 || v < acc.ext {
							acc.ext = v
						}
						acc.count++
					}
				}
			}
			for ci := range partAggs {
				if partAggs[ci].count == 0 {
					continue
				}
				scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
				entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
				if err != nil {
					return true, err
				}
				if err := partAggs[ci].applyToArenaState(tbl, &tbl.aggs[entryIdx], a0.op); err != nil {
					return true, err
				}
			}
			return true, nil
		}
	}

	active := acquireUint8Slab(dictLen)
	defer releaseUint8Slab(active)
	partAggs := acquireFastIntAggSlab(dictLen * numAggs)
	defer releaseFastIntAggSlab(partAggs)
	var hasNullKey bool
	var nullAggs []fastIntAggAccum

	updateRow := func(r int) {
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateFastIntAggsRow(batch, aggs, nullAggs, r)
			return
		}
		c := codes[r]
		if c < 0 || int(c) >= dictLen {
			return
		}
		ci := int(c)
		active[ci] = 1
		base := ci * numAggs
		updateFastIntAggsRow(batch, aggs, partAggs[base:base+numAggs], r)
	}

	if filtered {
		for _, r := range matched {
			updateRow(r)
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			updateRow(r)
		}
	}

	// Merge active dictionary entries into worker's arenaGroupTable.
	for ci := 0; ci < dictLen; ci++ {
		if active[ci] == 0 {
			continue
		}
		scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		pBase := ci * numAggs
		for ai, a := range aggs {
			if err := partAggs[pBase+ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

// int64TagGroupTable is a compact L1/L2-friendly open-addressed hash table
// with a 1-byte fingerprint tag array (0 = empty, 1..255 = occupied), modeled
// after Rayforce's table-stack group-by engine.
type int64TagGroupTable struct {
	tags    []uint8
	slotIdx []int32
	keys    []int64
	aggs    []fastIntAggAccum
	numAggs int
	limit   int
}

func newInt64TagGroupTable(initCap int, numAggs int) *int64TagGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	// Round up to power of two.
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &int64TagGroupTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		numAggs: numAggs,
		limit:   (c * 7) / 10,
	}
}

func (t *int64TagGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(cap(t.keys))*8 + int64(cap(t.aggs))*32
}

func (t *int64TagGroupTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, k := range t.keys {
		h := fmix64(uint64(k))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *int64TagGroupTable) findOrInsert(k int64) int {
	if len(t.keys) >= t.limit {
		t.grow()
	}
	h := fmix64(uint64(k))
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keys := t.keys
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			idx := len(keys)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keys = append(keys, k)
			need := len(t.aggs) + t.numAggs
			if cap(t.aggs) >= need {
				oldLen := len(t.aggs)
				t.aggs = t.aggs[:need]
				clear(t.aggs[oldLen:need])
			} else {
				newCap := cap(t.aggs) * 2
				if newCap < need {
					newCap = need
				}
				grown := make([]fastIntAggAccum, need, newCap)
				copy(grown, t.aggs)
				t.aggs = grown
			}
			return idx
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if keys[idx] == k {
				return idx
			}
		}
		pos = (pos + 1) & mask
	}
}

// accumulateInt64KeyPart runs tag-filtered open-addressing aggregation over a
// single int64 key column batch and merges into tbl.
func accumulateInt64KeyPart(
	batch *collections.ProjectedColumnBatch,
	keySlot int,
	aggs []fastIntAggSpec,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if keySlot < 0 || keySlot >= len(batch.Columns) {
		return false, nil
	}
	keyCol := &batch.Columns[keySlot]
	if keyCol.Kind != collections.ProjectedColumnInt64 || len(keyCol.Int64s) != batch.Rows {
		return false, nil
	}
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	if !fastIntAggColumnsReady(batch, aggs) {
		return false, nil
	}
	if filtered && len(matched) == 0 {
		return true, nil
	}

	numAggs := len(aggs)
	local := acquireInt64TagGroupTable(256, numAggs)
	defer releaseInt64TagGroupTable(local)
	if tbl.maxMemBytes > 0 {
		if err := tbl.checkMemory(local.approxBytes()); err != nil {
			return false, nil
		}
	}
	keys := keyCol.Int64s
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var hasNullKey bool
	var nullAggs []fastIntAggAccum

	updateRow := func(r int) error {
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateFastIntAggsRow(batch, aggs, nullAggs, r)
			return nil
		}
		prevLen := len(local.keys)
		gi := local.findOrInsert(keys[r])
		if tbl.maxMemBytes > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
			if err := tbl.checkMemory(local.approxBytes()); err != nil {
				return err
			}
		}
		base := gi * numAggs
		updateFastIntAggsRow(batch, aggs, local.aggs[base:base+numAggs], r)
		return nil
	}

	if filtered {
		for _, r := range matched {
			if err := updateRow(r); err != nil {
				return true, err
			}
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			if err := updateRow(r); err != nil {
				return true, err
			}
		}
	}

	for i, k := range local.keys {
		scratch.GroupKeys[0] = Int64Value(k)
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		lBase := i * numAggs
		for ai, a := range aggs {
			if err := local.aggs[lBase+ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

// ============================================================================
// Pair-Hash Partitioned Fused COUNT(DISTINCT v) GROUP BY k (Rayforce cdfuse)
// ============================================================================

const pairHashPartitions = 16

const (
	pairSeenCacheSize = 2048
	pairSeenCacheMask = pairSeenCacheSize - 1
)

// pairSeenCache is a small fixed-size direct-mapped cache of (k, v) pairs
// already known to be present in a worker's pairHashSet partitions. Entries
// are populated only after insertion into the exact set, so a cache hit is
// guaranteed to be a duplicate (zero false positives) and avoids random DRAM
// probes into large per-partition hash tables on repeated pairs.
type pairSeenCache struct {
	valid [pairSeenCacheSize]uint8
	pairs [pairSeenCacheSize]pairHashKV
}

// dictCodeCacheEntry caches the worker-local group ID and canonical string
// hash for a per-part dictionary code under a generation stamp, avoiding both
// repeated xxh3 hashing and random keyHashes[gid] loads in hot row loops.
type dictCodeCacheEntry struct {
	gen  uint32
	gid  int32
	hash uint64
}

type dictKeyFilterMode uint8

const (
	dictFilterNone dictKeyFilterMode = iota
	dictFilterAll
	dictFilterSingleExcl
	dictFilterSingleIncl
	dictFilterLUTMode
)

type pairHashKV struct {
	k int64
	v int64
}

// pairHashPartIdx selects the partition index using bits 48..51 of h so it is
// completely independent of both the bucket index (low bits) and the 8-bit tag
// (bits 56..63), preventing 16x probe clustering inside each partition's table.
func pairHashPartIdx(h uint64) uint64 {
	return (h >> 48) & (pairHashPartitions - 1)
}

// keyMergeShardIdx selects the key merge shard using bits 48..51 of h so it is
// completely independent of both bucket index (low bits) and tag (bits 56..63).
func keyMergeShardIdx(h uint64) int {
	return int((h >> 48) & (keyMergeShards - 1))
}

// fastBytesEqualSameLen compares two byte slices that are already known to have
// the same length, using inline word-wise comparisons for short keys (<= 16 bytes)
// to avoid runtime.memequal call overhead on hot group-table probes.
func fastBytesEqualSameLen(a, b []byte) bool {
	n := len(a)
	if n == 0 {
		return true
	}
	if n <= 16 {
		_ = a[n-1]
		_ = b[n-1]
		if n >= 8 {
			return binary.LittleEndian.Uint64(a[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
				binary.LittleEndian.Uint64(a[n-8:]) == binary.LittleEndian.Uint64(b[n-8:])
		}
		if n >= 4 {
			return binary.LittleEndian.Uint32(a[:4]) == binary.LittleEndian.Uint32(b[:4]) &&
				binary.LittleEndian.Uint32(a[n-4:]) == binary.LittleEndian.Uint32(b[n-4:])
		}
		if n >= 2 {
			return binary.LittleEndian.Uint16(a[:2]) == binary.LittleEndian.Uint16(b[:2]) &&
				a[n-1] == b[n-1]
		}
		return a[0] == b[0]
	}
	return bytes.Equal(a, b)
}

// pairHashSet is an exact open-addressed set of (k, v) int64 pairs using a
// 1-byte fingerprint tag array for L1/L2 cache efficiency and pre-sized dense
// pair storage to avoid repeated growslice/memmove reallocations.
type pairHashSet struct {
	tags    []uint8
	slotIdx []int32
	pairs   []pairHashKV
	limit   int
}

func pairHashCapForItems(n int) int {
	// Maintain <= 70% load factor: c * 7 / 10 >= n => c >= ceil(n * 10 / 7).
	need := (n*10 + 6) / 7
	if need < 64 {
		need = 64
	}
	c := 64
	for c < need {
		c <<= 1
	}
	return c
}

func newPairHashSet(initCap int) *pairHashSet {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	limit := (c * 7) / 10
	return &pairHashSet{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		pairs:   make([]pairHashKV, 0, limit),
		limit:   limit,
	}
}

func (s *pairHashSet) len() int {
	return len(s.pairs)
}

func (s *pairHashSet) approxBytes() int64 {
	return int64(len(s.tags))*5 + int64(cap(s.pairs))*16
}

func (s *pairHashSet) growTo(newCap int) {
	if newCap <= len(s.tags) {
		return
	}
	c := len(s.tags)
	if c < 64 {
		c = 64
	}
	for c < newCap {
		c <<= 1
	}
	limit := (c * 7) / 10
	newTags := make([]uint8, c)
	newSlot := make([]int32, c)
	mask := uint64(c - 1)
	for i, p := range s.pairs {
		h := pairHash(p.k, p.v)
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	if cap(s.pairs) < limit {
		grown := make([]pairHashKV, len(s.pairs), limit)
		copy(grown, s.pairs)
		s.pairs = grown
	}
	s.tags = newTags
	s.slotIdx = newSlot
	s.limit = limit
}

func (s *pairHashSet) grow() {
	s.growTo(len(s.tags) * 2)
}

func (s *pairHashSet) insertWithHash(k, v int64, h uint64) bool {
	tag := uint8(h>>56) | 1
	tags := s.tags
	slotIdx := s.slotIdx
	pairs := s.pairs
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			if len(pairs) >= s.limit {
				s.grow()
				tags = s.tags
				slotIdx = s.slotIdx
				pairs = s.pairs
				mask = uint64(len(tags) - 1)
				pos = h & mask
				for tags[pos] != 0 {
					pos = (pos + 1) & mask
				}
			}
			idx := len(pairs)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			s.pairs = append(pairs, pairHashKV{k: k, v: v})
			return true
		}
		if tg == tag {
			p := pairs[slotIdx[pos]]
			if p.k == k && p.v == v {
				return false
			}
		}
		pos = (pos + 1) & mask
	}
}

// int64OpenSet is a compact, pointer-free open-addressed set of int64 values
// with a 1-byte fingerprint tag array.
type int64OpenSet struct {
	tags    []uint8
	slotIdx []int32
	vals    []int64
}

func newInt64OpenSet(initCap int) *int64OpenSet {
	if initCap < 16 {
		initCap = 16
	}
	c := 16
	for c < initCap {
		c <<= 1
	}
	return &int64OpenSet{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
	}
}

func (s *int64OpenSet) approxBytes() int64 {
	return int64(len(s.tags))*5 + int64(cap(s.vals))*8
}

func (s *int64OpenSet) grow() {
	newCap := len(s.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, v := range s.vals {
		h := fmix64(uint64(v))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	s.tags = newTags
	s.slotIdx = newSlot
}

func (s *int64OpenSet) insert(v int64) bool {
	if (len(s.vals)+1)*10 >= len(s.tags)*7 {
		s.grow()
	}
	h := fmix64(uint64(v))
	tag := uint8(h>>56) | 1
	mask := uint64(len(s.tags) - 1)
	pos := h & mask
	for {
		tg := s.tags[pos]
		if tg == 0 {
			idx := len(s.vals)
			s.tags[pos] = tag
			s.slotIdx[pos] = int32(idx)
			s.vals = append(s.vals, v)
			return true
		}
		if tg == tag && s.vals[s.slotIdx[pos]] == v {
			return false
		}
		pos = (pos + 1) & mask
	}
}

// int32CountTable is a compact, pointer-free open-addressed int32 -> int64
// counter used during parallel distinct partition tallying.
type int32CountTable struct {
	tags    []uint8
	slotIdx []int32
	keys    []int32
	counts  []int64
	limit   int
}

func newInt32CountTable(initCap int) *int32CountTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &int32CountTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		limit:   (c * 7) / 10,
	}
}

func (t *int32CountTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(cap(t.keys))*4 + int64(cap(t.counts))*8
}

func (t *int32CountTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, k := range t.keys {
		h := fmix64(uint64(uint32(k)))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *int32CountTable) inc(k int32) {
	if len(t.keys) >= t.limit {
		t.grow()
	}
	h := fmix64(uint64(uint32(k)))
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keys := t.keys
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			idx := len(keys)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keys = append(keys, k)
			t.counts = append(t.counts, 1)
			return
		}
		if tg == tag {
			idx := slotIdx[pos]
			if keys[idx] == k {
				t.counts[idx]++
				return
			}
		}
		pos = (pos + 1) & mask
	}
}

// int64CountTable is a flat, pointer-free open-addressed int64 -> int64
// counter replacing Go map[int64]int64 in pair-hash distinct partition merges.
type int64CountTable struct {
	tags    []uint8
	slotIdx []int32
	keys    []int64
	counts  []int64
	limit   int
}

func newInt64CountTable(initCap int) *int64CountTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &int64CountTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		limit:   (c * 7) / 10,
	}
}

func (t *int64CountTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(cap(t.keys))*8 + int64(cap(t.counts))*8
}

func (t *int64CountTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, k := range t.keys {
		h := fmix64(uint64(k))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *int64CountTable) inc(k int64) {
	if len(t.keys) >= t.limit {
		t.grow()
	}
	h := fmix64(uint64(k))
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keys := t.keys
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			idx := len(keys)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keys = append(keys, k)
			t.counts = append(t.counts, 1)
			return
		}
		if tg == tag {
			idx := slotIdx[pos]
			if keys[idx] == k {
				t.counts[idx]++
				return
			}
		}
		pos = (pos + 1) & mask
	}
}

type siblingAggKind uint8

const (
	sibKindUnset siblingAggKind = iota
	sibKindCountOnly
	sibKindInt64
	sibKindFloat64
	sibKindString
)

type distinctSiblingAggSpec struct {
	aggIdx  int
	op      AggOp
	colSlot int // -1 for AggCountStar
}

// typedAggAccum is a pointer-free 40-byte scalar aggregate accumulator
// supporting COUNT(*), COUNT(col), SUM/AVG/MIN/MAX over int64/float64, and
// MIN/MAX over string columns (storing arena offset/len in sumLo).
type typedAggAccum struct {
	count  int64
	sumLo  uint64
	sumHi  int64
	ext    int64
	hasNaN bool
}

func (a *typedAggAccum) addInt(v int64) {
	a.count++
	uv := uint64(v)
	prev := a.sumLo
	a.sumLo += uv
	if a.sumLo < prev {
		a.sumHi++
	}
	if v < 0 {
		a.sumHi--
	}
}

func (a *typedAggAccum) floatSum() float64     { return math.Float64frombits(a.sumLo) }
func (a *typedAggAccum) setFloatSum(v float64) { a.sumLo = math.Float64bits(v) }
func (a *typedAggAccum) floatAbsSum() float64  { return math.Float64frombits(uint64(a.sumHi)) }
func (a *typedAggAccum) setFloatAbsSum(v float64) {
	a.sumHi = int64(math.Float64bits(v))
}
func (a *typedAggAccum) floatExt() float64     { return math.Float64frombits(uint64(a.ext)) }
func (a *typedAggAccum) setFloatExt(v float64) { a.ext = int64(math.Float64bits(v)) }
func (a *typedAggAccum) strRange() (uint32, uint32) {
	return uint32(a.sumLo >> 32), uint32(a.sumLo)
}
func (a *typedAggAccum) setStrRange(off, length uint32) {
	a.sumLo = (uint64(off) << 32) | uint64(length)
}

func checkFloatTypedAggSafe(acc *typedAggAccum, existing float64, hasExisting bool) bool {
	if acc.count == 0 {
		return true
	}
	absSum := acc.floatAbsSum()
	sum := acc.floatSum()
	if math.IsInf(absSum, 0) || math.IsNaN(absSum) || absSum > maxSafeFloatPartSum {
		return false
	}
	if math.IsInf(sum, 0) || math.IsNaN(sum) {
		return false
	}
	if hasExisting {
		if math.IsInf(existing, 0) || math.IsNaN(existing) {
			return false
		}
		absExisting := math.Abs(existing)
		if absExisting > maxSafeFloatPartSum || absExisting+absSum > maxSafeFloatPartSum {
			return false
		}
	}
	return true
}

func readColumnStringBytes(col *collections.ProjectedColumnSlice, r int) ([]byte, bool) {
	if col.DictBytes != nil {
		c := col.DictCodes[r]
		if c < 0 || int(c) >= len(col.DictBytes) {
			return nil, false
		}
		return col.DictBytes[c], true
	}
	if len(col.DictOffsets) > 1 {
		c := col.DictCodes[r]
		if c < 0 || int(c)+1 >= len(col.DictOffsets) {
			return nil, false
		}
		return col.DictArena[col.DictOffsets[c]:col.DictOffsets[c+1]], true
	}
	if col.Dict != nil {
		c := col.DictCodes[r]
		if c < 0 || int(c) >= len(col.Dict) {
			return nil, false
		}
		return []byte(col.Dict[c]), true
	}
	if r < 0 || r >= len(col.Strings) {
		return nil, false
	}
	return []byte(col.Strings[r]), true
}

func appendArenaStr(arena *[]byte, b []byte, maxMem int64, usedMem *atomic.Int64, peakMem *atomic.Int64) (uint32, uint32, bool, error) {
	off := uint64(len(*arena))
	blen := uint64(len(b))
	if off+blen > math.MaxUint32 {
		return 0, 0, false, nil
	}
	oldCap := cap(*arena)
	*arena = append(*arena, b...)
	if newCap := cap(*arena); newCap > oldCap && usedMem != nil {
		delta := int64(newCap - oldCap)
		cur := usedMem.Add(delta)
		if peakMem != nil {
			updateAtomicMax(peakMem, cur)
		}
		if maxMem > 0 && cur > maxMem {
			return 0, 0, true, ErrMemoryLimitExceeded
		}
	}
	return uint32(off), uint32(blen), true, nil
}

func updateTypedAggsRow(
	batch *collections.ProjectedColumnBatch,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	dst []typedAggAccum,
	strArena *[]byte,
	r int,
	sem NullSemantics,
	maxMem int64,
	usedMem *atomic.Int64,
	peakMem *atomic.Int64,
) (bool, error) {
	for si, sp := range specs {
		acc := &dst[si]
		if sp.op == AggCountStar {
			acc.count++
			continue
		}
		col := &batch.Columns[sp.colSlot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			continue
		}
		switch kinds[si] {
		case sibKindCountOnly:
			acc.count++
		case sibKindInt64:
			v := col.Int64s[r]
			switch sp.op {
			case AggSum, AggAvg:
				acc.addInt(v)
			case AggMin:
				if acc.count == 0 || v < acc.ext {
					acc.ext = v
				}
				acc.count++
			case AggMax:
				if acc.count == 0 || v > acc.ext {
					acc.ext = v
				}
				acc.count++
			}
		case sibKindFloat64:
			v := col.Float64s[r]
			switch sp.op {
			case AggSum, AggAvg:
				if v == v || sem == NullSemanticsMongo {
					acc.setFloatSum(acc.floatSum() + v)
					acc.setFloatAbsSum(acc.floatAbsSum() + math.Abs(v))
					acc.count++
				}
			case AggMin:
				if acc.count == 0 {
					acc.setFloatExt(v)
					acc.hasNaN = v != v
				} else if !acc.hasNaN && v == v {
					if v < acc.floatExt() {
						acc.setFloatExt(v)
					}
				} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.floatExt()), sem); ok && cmp < 0 {
					acc.setFloatExt(v)
					acc.hasNaN = v != v
				}
				acc.count++
			case AggMax:
				if acc.count == 0 {
					acc.setFloatExt(v)
					acc.hasNaN = v != v
				} else if !acc.hasNaN && v == v {
					if v > acc.floatExt() {
						acc.setFloatExt(v)
					}
				} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.floatExt()), sem); ok && cmp > 0 {
					acc.setFloatExt(v)
					acc.hasNaN = v != v
				}
				acc.count++
			}
		case sibKindString:
			b, ok := readColumnStringBytes(col, r)
			if !ok {
				continue
			}
			if acc.count == 0 {
				off, blen, fits, err := appendArenaStr(strArena, b, maxMem, usedMem, peakMem)
				if err != nil || !fits {
					return fits, err
				}
				acc.setStrRange(off, blen)
				acc.count = 1
			} else {
				off, blen := acc.strRange()
				cur := (*strArena)[off : off+blen]
				cmp := bytes.Compare(b, cur)
				if (sp.op == AggMin && cmp < 0) || (sp.op == AggMax && cmp > 0) {
					nOff, nLen, fits, err := appendArenaStr(strArena, b, maxMem, usedMem, peakMem)
					if err != nil || !fits {
						return fits, err
					}
					acc.setStrRange(nOff, nLen)
				}
				acc.count++
			}
		default:
			return false, nil
		}
	}
	return true, nil
}

func mergeTypedAgg(
	dst *typedAggAccum,
	src *typedAggAccum,
	op AggOp,
	kind siblingAggKind,
	dstArena *[]byte,
	srcArena []byte,
	sem NullSemantics,
	maxMem int64,
	usedMem *atomic.Int64,
	peakMem *atomic.Int64,
) (bool, error) {
	if src.count == 0 {
		return true, nil
	}
	switch kind {
	case sibKindCountOnly:
		dst.count += src.count
		return true, nil
	case sibKindInt64:
		switch op {
		case AggSum, AggAvg:
			prev := dst.sumLo
			dst.sumLo += src.sumLo
			dst.sumHi += src.sumHi
			if dst.sumLo < prev {
				dst.sumHi++
			}
			dst.count += src.count
		case AggMin:
			if dst.count == 0 || src.ext < dst.ext {
				dst.ext = src.ext
			}
			dst.count += src.count
		case AggMax:
			if dst.count == 0 || src.ext > dst.ext {
				dst.ext = src.ext
			}
			dst.count += src.count
		}
		return true, nil
	case sibKindFloat64:
		switch op {
		case AggSum, AggAvg:
			if !checkFloatTypedAggSafe(src, dst.floatSum(), dst.count > 0) {
				return false, nil
			}
			if dst.count > 0 && !checkFloatTypedAggSafe(dst, 0, false) {
				return false, nil
			}
			dst.setFloatSum(dst.floatSum() + src.floatSum())
			dst.setFloatAbsSum(dst.floatAbsSum() + src.floatAbsSum())
			dst.count += src.count
			if !checkFloatTypedAggSafe(dst, 0, false) {
				return false, nil
			}
		case AggMin:
			sv := src.floatExt()
			if dst.count == 0 {
				dst.setFloatExt(sv)
				dst.hasNaN = src.hasNaN
			} else if !dst.hasNaN && !src.hasNaN {
				if sv < dst.floatExt() {
					dst.setFloatExt(sv)
				}
			} else if cmp, ok := CompareValues(Float64Value(sv), Float64Value(dst.floatExt()), sem); ok && cmp < 0 {
				dst.setFloatExt(sv)
				dst.hasNaN = src.hasNaN
			}
			dst.count += src.count
		case AggMax:
			sv := src.floatExt()
			if dst.count == 0 {
				dst.setFloatExt(sv)
				dst.hasNaN = src.hasNaN
			} else if !dst.hasNaN && !src.hasNaN {
				if sv > dst.floatExt() {
					dst.setFloatExt(sv)
				}
			} else if cmp, ok := CompareValues(Float64Value(sv), Float64Value(dst.floatExt()), sem); ok && cmp > 0 {
				dst.setFloatExt(sv)
				dst.hasNaN = src.hasNaN
			}
			dst.count += src.count
		}
		return true, nil
	case sibKindString:
		sOff, sLen := src.strRange()
		sb := srcArena[sOff : sOff+sLen]
		if dst.count == 0 {
			nOff, nLen, fits, err := appendArenaStr(dstArena, sb, maxMem, usedMem, peakMem)
			if err != nil || !fits {
				return fits, err
			}
			dst.setStrRange(nOff, nLen)
			dst.count = src.count
		} else {
			dOff, dLen := dst.strRange()
			db := (*dstArena)[dOff : dOff+dLen]
			cmp := bytes.Compare(sb, db)
			if (op == AggMin && cmp < 0) || (op == AggMax && cmp > 0) {
				nOff, nLen, fits, err := appendArenaStr(dstArena, sb, maxMem, usedMem, peakMem)
				if err != nil || !fits {
					return fits, err
				}
				dst.setStrRange(nOff, nLen)
			}
			dst.count += src.count
		}
		return true, nil
	default:
		return false, nil
	}
}

func finalizeTypedAggValue(
	acc *typedAggAccum,
	op AggOp,
	kind siblingAggKind,
	arena []byte,
	sem NullSemantics,
	exactIntSumString bool,
	borrowed bool,
) Value {
	switch op {
	case AggCountStar, AggCount:
		return Int64Value(acc.count)
	case AggSum:
		if acc.count == 0 {
			if sem == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		if kind == sibKindFloat64 {
			return Float64Value(acc.floatSum())
		}
		loSigned := int64(acc.sumLo)
		if (acc.sumHi == 0 && loSigned >= 0) || (acc.sumHi == -1 && loSigned < 0) {
			return Int64Value(loSigned)
		}
		sb := int128ToBigInt(acc.sumLo, acc.sumHi)
		if sb.IsInt64() {
			return Int64Value(sb.Int64())
		}
		if sem != NullSemanticsMongo && sb.IsUint64() {
			return Uint64Value(sb.Uint64())
		}
		if exactIntSumString {
			return StringValue(sb.String())
		}
		f, _ := new(big.Float).SetInt(sb).Float64()
		return Float64Value(f)
	case AggAvg:
		if acc.count == 0 {
			return NullValue()
		}
		if kind == sibKindFloat64 {
			return Float64Value(acc.floatSum() / float64(acc.count))
		}
		loSigned := int64(acc.sumLo)
		var sumF float64
		if (acc.sumHi == 0 && loSigned >= 0) || (acc.sumHi == -1 && loSigned < 0) {
			sumF = float64(loSigned)
		} else {
			sumF, _ = new(big.Float).SetInt(int128ToBigInt(acc.sumLo, acc.sumHi)).Float64()
		}
		return Float64Value(sumF / float64(acc.count))
	case AggMin, AggMax:
		if acc.count == 0 {
			return NullValue()
		}
		switch kind {
		case sibKindInt64:
			return Int64Value(acc.ext)
		case sibKindFloat64:
			return Float64Value(acc.floatExt())
		case sibKindString:
			off, blen := acc.strRange()
			b := arena[off : off+blen]
			if borrowed {
				return StringBytesValue(b)
			}
			cp := make([]byte, len(b))
			copy(cp, b)
			return StringBytesValue(cp)
		}
	}
	return NullValue()
}

// int64TypedGroupTable is a pointer-free open-addressed hash table mapping
// int64 group keys to flat typedAggAccum slices.
type int64TypedGroupTable struct {
	tags     []uint8
	slotIdx  []int32
	keys     []int64
	aggs     []typedAggAccum
	strArena []byte
	numAggs  int
}

func newInt64TypedGroupTable(initCap int, numAggs int) *int64TypedGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &int64TypedGroupTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		numAggs: numAggs,
	}
}

func (t *int64TypedGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(cap(t.keys))*8 + int64(cap(t.aggs))*40
}

func (t *int64TypedGroupTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, k := range t.keys {
		h := fmix64(uint64(k))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
}

func (t *int64TypedGroupTable) findOrInsert(k int64) (int, bool) {
	if (len(t.keys)+1)*10 >= len(t.tags)*7 {
		t.grow()
	}
	h := fmix64(uint64(k))
	tag := uint8(h>>56) | 1
	mask := uint64(len(t.tags) - 1)
	pos := h & mask
	for {
		tg := t.tags[pos]
		if tg == 0 {
			idx := len(t.keys)
			t.tags[pos] = tag
			t.slotIdx[pos] = int32(idx)
			t.keys = append(t.keys, k)
			for i := 0; i < t.numAggs; i++ {
				t.aggs = append(t.aggs, typedAggAccum{})
			}
			return idx, true
		}
		if tg == tag {
			idx := int(t.slotIdx[pos])
			if t.keys[idx] == k {
				return idx, false
			}
		}
		pos = (pos + 1) & mask
	}
}

const (
	bytesKeyNullSentinel = uint32(math.MaxUint32)
	bytesKeyNullHash     = uint64(0x9e3779b97f4a7c15)
	keyMergeShards       = 16
)

// bytesKeyTypedGroupTable is a flat, pointer-free open-addressed hash table
// storing string or canonical multi-key group keys in a contiguous byte arena
// alongside flat typedAggAccum sibling aggregate slots.
type bytesKeyTypedGroupTable struct {
	tags        []uint8
	slotIdx     []int32
	keyHashes   []uint64
	keyOff      []uint32
	keyLen      []uint32 // bytesKeyNullSentinel when single-key is NULL
	keyArena    []byte
	aggs        []typedAggAccum
	aggStrArena []byte
	numAggs     int
	limit       int
}

func newBytesKeyTypedGroupTable(initCap int, numAggs int) *bytesKeyTypedGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &bytesKeyTypedGroupTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		numAggs: numAggs,
		limit:   (c * 7) / 10,
	}
}

func (t *bytesKeyTypedGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 +
		int64(cap(t.keyHashes))*8 +
		int64(cap(t.keyOff))*4 +
		int64(cap(t.keyLen))*4 +
		int64(cap(t.keyArena)) +
		int64(cap(t.aggs))*40
}

func (t *bytesKeyTypedGroupTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, h := range t.keyHashes {
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *bytesKeyTypedGroupTable) appendZeroAggs() {
	if t.numAggs == 0 {
		return
	}
	need := len(t.aggs) + t.numAggs
	if cap(t.aggs) >= need {
		oldLen := len(t.aggs)
		t.aggs = t.aggs[:need]
		clear(t.aggs[oldLen:need])
		return
	}
	newCap := cap(t.aggs) * 2
	if newCap < need {
		newCap = need
	}
	grown := make([]typedAggAccum, need, newCap)
	copy(grown, t.aggs)
	t.aggs = grown
}

func (t *bytesKeyTypedGroupTable) keyBytes(idx int) ([]byte, bool) {
	l := t.keyLen[idx]
	if l == bytesKeyNullSentinel {
		return nil, true
	}
	off := t.keyOff[idx]
	return t.keyArena[off : off+l], false
}

func (t *bytesKeyTypedGroupTable) findOrInsertBytes(b []byte, h uint64) (int, bool, bool) {
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keyHashes := t.keyHashes
	keyLen := t.keyLen
	keyOff := t.keyOff
	keyArena := t.keyArena
	blen := uint32(len(b))
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			if uint64(len(b)) >= uint64(bytesKeyNullSentinel) || uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
				return -1, false, false
			}
			if len(keyHashes) >= t.limit {
				t.grow()
				tags = t.tags
				slotIdx = t.slotIdx
				mask = uint64(len(tags) - 1)
				pos = h & mask
				for tags[pos] != 0 {
					pos = (pos + 1) & mask
				}
			}
			idx := len(keyHashes)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keyHashes = append(keyHashes, h)
			off := uint32(len(keyArena))
			t.keyArena = append(keyArena, b...)
			t.keyOff = append(keyOff, off)
			t.keyLen = append(keyLen, blen)
			t.appendZeroAggs()
			return idx, true, true
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if keyHashes[idx] == h && keyLen[idx] == blen {
				off := keyOff[idx]
				if fastBytesEqualSameLen(keyArena[off:off+blen], b) {
					return idx, false, true
				}
			}
		}
		pos = (pos + 1) & mask
	}
}

func (t *bytesKeyTypedGroupTable) findOrInsertNull() (int, bool) {
	if len(t.keyHashes) >= t.limit {
		t.grow()
	}
	h := bytesKeyNullHash
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keyLen := t.keyLen
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			idx := len(t.keyHashes)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keyHashes = append(t.keyHashes, h)
			t.keyOff = append(t.keyOff, 0)
			t.keyLen = append(keyLen, bytesKeyNullSentinel)
			t.appendZeroAggs()
			return idx, true
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if keyLen[idx] == bytesKeyNullSentinel {
				return idx, false
			}
		}
		pos = (pos + 1) & mask
	}
}

func encodeMultiKeyRow(
	dst []byte,
	batch *collections.ProjectedColumnBatch,
	keySlots []int,
	keyKinds []collections.ProjectedColumnKind,
	r int,
) ([]byte, bool) {
	dst = dst[:0]
	for ki, slot := range keySlots {
		col := &batch.Columns[slot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			dst = append(dst, 0x00)
			continue
		}
		switch keyKinds[ki] {
		case collections.ProjectedColumnInt64:
			dst = append(dst, 0x01)
			dst = binary.LittleEndian.AppendUint64(dst, uint64(col.Int64s[r]))
		case collections.ProjectedColumnString:
			b, ok := readColumnStringBytes(col, r)
			if !ok {
				dst = append(dst, 0x00)
				continue
			}
			dst = append(dst, 0x02)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)))
			dst = append(dst, b...)
		case collections.ProjectedColumnBool:
			dst = append(dst, 0x03)
			if col.Bools[r] {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		default:
			return nil, false
		}
	}
	return dst, true
}

func decodeMultiKeyValues(raw []byte, dst []Value, keyCount int, borrowed bool) {
	pos := 0
	for ki := 0; ki < keyCount; ki++ {
		if pos >= len(raw) {
			dst[ki] = NullValue()
			continue
		}
		tag := raw[pos]
		pos++
		switch tag {
		case 0x00:
			dst[ki] = NullValue()
		case 0x01:
			v := int64(binary.LittleEndian.Uint64(raw[pos : pos+8]))
			pos += 8
			dst[ki] = Int64Value(v)
		case 0x02:
			blen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
			pos += 4
			b := raw[pos : pos+blen]
			pos += blen
			if borrowed {
				dst[ki] = StringBytesValue(b)
			} else {
				cp := make([]byte, blen)
				copy(cp, b)
				dst[ki] = StringBytesValue(cp)
			}
		case 0x03:
			b := raw[pos] != 0
			pos++
			dst[ki] = BoolValue(b)
		default:
			dst[ki] = NullValue()
		}
	}
}

func updateAtomicMax(dst *atomic.Int64, v int64) {
	for {
		cur := dst.Load()
		if v <= cur {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

// pairHashPlan describes a GROUP BY <direct key cols...> query whose
// aggregates are COUNT(DISTINCT <int64_val>) (for one distinct value column)
// plus zero or more sibling scalar aggregates (COUNT(*), COUNT, SUM, AVG, MIN, MAX).
type pairHashPlan struct {
	keySlots        []int
	valSlot         int
	distinctAggIdxs []int
	siblingAggs     []distinctSiblingAggSpec
}

func (cp *CompiledPlan) compilePairHashCountDistinct() (pairHashPlan, bool) {
	if len(cp.groupKeys) == 0 || len(cp.groupKeys) > 4 || len(cp.preProject) != 0 || len(cp.groupAggs) == 0 {
		return pairHashPlan{}, false
	}
	keySlots := make([]int, len(cp.groupKeys))
	for i, gk := range cp.groupKeys {
		ke := gk.expr
		if ke == nil || ke.kind != ExprFieldRef || ke.slotIdx < 0 || len(ke.subPath) != 0 {
			return pairHashPlan{}, false
		}
		keySlots[i] = ke.slotIdx
	}
	p := pairHashPlan{keySlots: keySlots, valSlot: -1}
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			p.siblingAggs = append(p.siblingAggs, distinctSiblingAggSpec{
				aggIdx:  i,
				op:      AggCountStar,
				colSlot: -1,
			})
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			if a.expr == nil || a.expr.kind != ExprFieldRef || a.expr.slotIdx < 0 || len(a.expr.subPath) != 0 {
				return pairHashPlan{}, false
			}
			p.siblingAggs = append(p.siblingAggs, distinctSiblingAggSpec{
				aggIdx:  i,
				op:      a.op,
				colSlot: a.expr.slotIdx,
			})
		case AggCountDistinct:
			if a.expr == nil || a.expr.kind != ExprFieldRef || a.expr.slotIdx < 0 || len(a.expr.subPath) != 0 {
				return pairHashPlan{}, false
			}
			if p.valSlot < 0 {
				p.valSlot = a.expr.slotIdx
			} else if p.valSlot != a.expr.slotIdx {
				return pairHashPlan{}, false
			}
			p.distinctAggIdxs = append(p.distinctAggIdxs, i)
		default:
			return pairHashPlan{}, false
		}
	}
	if len(p.distinctAggIdxs) == 0 {
		return pairHashPlan{}, false
	}
	return p, true
}

func classifyDistinctBatchSchema(
	batch *collections.ProjectedColumnBatch,
	p pairHashPlan,
	sem NullSemantics,
) (keyKinds []collections.ProjectedColumnKind, sibKinds []siblingAggKind, int64SingleMode bool, ok bool) {
	n := batch.Rows
	if p.valSlot >= len(batch.Columns) {
		return nil, nil, false, false
	}
	vCol := &batch.Columns[p.valSlot]
	if vCol.Kind != collections.ProjectedColumnInt64 || len(vCol.Int64s) != n {
		return nil, nil, false, false
	}

	keyKinds = make([]collections.ProjectedColumnKind, len(p.keySlots))
	for ki, slot := range p.keySlots {
		if slot >= len(batch.Columns) {
			return nil, nil, false, false
		}
		kc := &batch.Columns[slot]
		if kc.Missing != nil && sem != NullSemanticsSQL {
			return nil, nil, false, false
		}
		switch kc.Kind {
		case collections.ProjectedColumnInt64:
			if len(kc.Int64s) != n {
				return nil, nil, false, false
			}
		case collections.ProjectedColumnString:
			if kc.DictBytes != nil || len(kc.DictOffsets) > 1 || kc.Dict != nil {
				if len(kc.DictCodes) != n {
					return nil, nil, false, false
				}
			} else if len(kc.Strings) != n {
				return nil, nil, false, false
			}
		case collections.ProjectedColumnBool:
			if len(p.keySlots) == 1 || len(kc.Bools) != n {
				return nil, nil, false, false
			}
		default:
			return nil, nil, false, false
		}
		keyKinds[ki] = kc.Kind
	}

	sibKinds = make([]siblingAggKind, len(p.siblingAggs))
	for si, sp := range p.siblingAggs {
		if sp.op == AggCountStar {
			sibKinds[si] = sibKindCountOnly
			continue
		}
		if sp.colSlot >= len(batch.Columns) {
			return nil, nil, false, false
		}
		sc := &batch.Columns[sp.colSlot]
		if sp.op == AggCount {
			sibKinds[si] = sibKindCountOnly
			continue
		}
		switch sc.Kind {
		case collections.ProjectedColumnInt64:
			if len(sc.Int64s) != n {
				return nil, nil, false, false
			}
			sibKinds[si] = sibKindInt64
		case collections.ProjectedColumnFloat64:
			if len(sc.Float64s) != n {
				return nil, nil, false, false
			}
			sibKinds[si] = sibKindFloat64
		case collections.ProjectedColumnString:
			if sp.op != AggMin && sp.op != AggMax {
				return nil, nil, false, false
			}
			if sc.DictBytes != nil || len(sc.DictOffsets) > 1 || sc.Dict != nil {
				if len(sc.DictCodes) != n {
					return nil, nil, false, false
				}
			} else if len(sc.Strings) != n {
				return nil, nil, false, false
			}
			sibKinds[si] = sibKindString
		default:
			return nil, nil, false, false
		}
	}

	int64SingleMode = len(p.keySlots) == 1 && keyKinds[0] == collections.ProjectedColumnInt64
	return keyKinds, sibKinds, int64SingleMode, true
}

func validateDistinctBatchSchema(
	batch *collections.ProjectedColumnBatch,
	p pairHashPlan,
	keyKinds []collections.ProjectedColumnKind,
	sibKinds []siblingAggKind,
	sem NullSemantics,
) bool {
	n := batch.Rows
	if p.valSlot >= len(batch.Columns) {
		return false
	}
	vCol := &batch.Columns[p.valSlot]
	if vCol.Kind != collections.ProjectedColumnInt64 || len(vCol.Int64s) != n {
		return false
	}
	for ki, slot := range p.keySlots {
		if slot >= len(batch.Columns) {
			return false
		}
		kc := &batch.Columns[slot]
		if kc.Kind != keyKinds[ki] {
			return false
		}
		if kc.Missing != nil && sem != NullSemanticsSQL {
			return false
		}
		switch kc.Kind {
		case collections.ProjectedColumnInt64:
			if len(kc.Int64s) != n {
				return false
			}
		case collections.ProjectedColumnString:
			if kc.DictBytes != nil || len(kc.DictOffsets) > 1 || kc.Dict != nil {
				if len(kc.DictCodes) != n {
					return false
				}
			} else if len(kc.Strings) != n {
				return false
			}
		case collections.ProjectedColumnBool:
			if len(kc.Bools) != n {
				return false
			}
		default:
			return false
		}
	}
	for si, sp := range p.siblingAggs {
		if sp.op == AggCountStar {
			continue
		}
		if sp.colSlot >= len(batch.Columns) {
			return false
		}
		sc := &batch.Columns[sp.colSlot]
		switch sibKinds[si] {
		case sibKindCountOnly:
			// Any column kind works for COUNT(col).
		case sibKindInt64:
			if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
				return false
			}
		case sibKindFloat64:
			if sc.Kind != collections.ProjectedColumnFloat64 || len(sc.Float64s) != n {
				return false
			}
		case sibKindString:
			if sc.Kind != collections.ProjectedColumnString {
				return false
			}
			if sc.DictBytes != nil || len(sc.DictOffsets) > 1 || sc.Dict != nil {
				if len(sc.DictCodes) != n {
					return false
				}
			} else if len(sc.Strings) != n {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// finalizeTypedDistinctGroups mirrors finalizeGroupedTable without rebuilding
// an intermediate arenaGroupTable, avoiding copying millions of string keys
// on high-cardinality GROUP BY ... ORDER BY ... LIMIT queries (e.g. Q13).
func (cp *CompiledPlan) finalizeTypedDistinctGroups(
	ctx context.Context,
	totalGroups int,
	tupleCols int,
	fillBorrowed func(idx int, dst []Value),
	materializeOwned func(idx int) []Value,
	maxMem int64,
	stats *ExecutionStats,
) ([]Row, error) {
	if totalGroups == 0 {
		return nil, nil
	}
	if cp.plan.Distinct || cp.plan.Limit <= 0 {
		tuples := make([][]Value, totalGroups)
		for i := 0; i < totalGroups; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			tuples[i] = materializeOwned(i)
		}
		return cp.finalizeGroupedTuples(ctx, tuples, stats)
	}

	offset := cp.plan.Offset
	if offset < 0 {
		offset = 0
	}
	if cp.havingExpr == nil && offset >= totalGroups {
		return nil, nil
	}
	keep := totalGroups
	if offset < totalGroups && cp.plan.Limit < totalGroups-offset {
		keep = offset + cp.plan.Limit
	}

	// Fast path A: no ORDER BY, no HAVING, LIMIT < totalGroups.
	if len(cp.orderBy) == 0 && cp.havingExpr == nil && keep < totalGroups {
		selected := make([][]Value, 0, keep-offset)
		for i := offset; i < keep; i++ {
			selected = append(selected, materializeOwned(i))
		}
		return cp.emitGroupedRows(ctx, selected, stats)
	}

	// Fast path B: ORDER BY + LIMIT where keep is much smaller than totalGroups.
	if len(cp.orderBy) > 0 && keep > 0 && keep < totalGroups/4 {
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()

		tupScratch := make([]Value, tupleCols)
		keyScratch := make([]Value, len(cp.orderBy))
		h := make([]topKGroupEntry, 0, keep)

		worse := func(i, j int) bool {
			return cp.compareTopKGroup(h[i].keys, h[i].entryIdx, h[j].keys, h[j].entryIdx) > 0
		}
		siftUp := func(i int) {
			for i > 0 {
				p := (i - 1) / 2
				if !worse(i, p) {
					break
				}
				h[i], h[p] = h[p], h[i]
				i = p
			}
		}
		siftDown := func(i int) {
			hn := len(h)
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
		}

		var heapMem int64
		for i := 0; i < totalGroups; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			fillBorrowed(i, tupScratch)
			if cp.havingExpr != nil {
				ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				scratch.RowArena.Reset()
				if !ok {
					continue
				}
			}
			for oi, ob := range cp.orderBy {
				v, err := ob.expr.Eval(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				keyScratch[oi] = v
			}

			if len(h) < keep {
				owned := make([]Value, len(cp.orderBy))
				entryBytes := int64(len(owned)) * valueElemSize
				for oi := range owned {
					owned[oi] = CloneValueOwned(keyScratch[oi])
					entryBytes += ValueApproxBytes(owned[oi])
				}
				scratch.RowArena.Reset()
				heapMem += entryBytes
				if maxMem > 0 && heapMem > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
				h = append(h, topKGroupEntry{entryIdx: i, keys: owned})
				siftUp(len(h) - 1)
				continue
			}

			if cp.compareTopKGroup(keyScratch, i, h[0].keys, h[0].entryIdx) < 0 {
				owned := h[0].keys
				var oldBytes, newBytes int64
				for oi := range owned {
					oldBytes += ValueApproxBytes(owned[oi])
					owned[oi] = CloneValueOwned(keyScratch[oi])
					newBytes += ValueApproxBytes(owned[oi])
				}
				scratch.RowArena.Reset()
				heapMem += newBytes - oldBytes
				if maxMem > 0 && heapMem > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
				h[0] = topKGroupEntry{entryIdx: i, keys: owned}
				siftDown(0)
			} else {
				scratch.RowArena.Reset()
			}
		}

		sort.Slice(h, func(i, j int) bool {
			return cp.compareTopKGroup(h[i].keys, h[i].entryIdx, h[j].keys, h[j].entryIdx) < 0
		})
		if offset >= len(h) {
			return nil, nil
		}
		h = h[offset:]
		if len(h) > cp.plan.Limit {
			h = h[:cp.plan.Limit]
		}
		selected := make([][]Value, len(h))
		for i, item := range h {
			selected[i] = materializeOwned(item.entryIdx)
		}
		return cp.emitGroupedRows(ctx, selected, stats)
	}

	tuples := make([][]Value, totalGroups)
	for i := 0; i < totalGroups; i++ {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		tuples[i] = materializeOwned(i)
	}
	return cp.finalizeGroupedTuples(ctx, tuples, stats)
}

// execColumnarPairHashCountDistinct executes a skew-resistant pair-hash
// partitioned COUNT(DISTINCT int64) GROUP BY k... (with optional sibling scalar
// aggregates COUNT(*)/COUNT/SUM/AVG/MIN/MAX across int64, float64, and string
// columns, and both integer and string/dict/multi-column group keys) over
// typedcolumn parts.
// Returns (rows, true, nil) on success, or (nil, false, nil) to fall back to
// the general columnar group-by path when column types/expressions don't match.
func (cp *CompiledPlan) execColumnarPairHashCountDistinct(
	ctx context.Context,
	p pairHashPlan,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	zonePreds := cp.extractColumnarZonePredicates()
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	if cp.filterExpr != nil && !hasFastFilter {
		return nil, false, nil
	}

	// Check whether the entire filter consists solely of dictionary string
	// predicates on the single group-key column. When true (e.g., col <> '',
	// col != const, col = const, col IN (...), col LIKE ...), we evaluate the
	// predicate(s) once per dictionary code into a reusable LUT and filter
	// directly in the row loop without materializing matched []int.
	sameColDictFilter := false
	if hasFastFilter && len(p.keySlots) == 1 {
		keySlot0 := p.keySlots[0]
		sameColDictFilter = true
		for i := range fastFilter {
			fp := &fastFilter[i]
			if fp.slotIdx != keySlot0 ||
				(fp.kind != colPredDictEq && fp.kind != colPredDictNeq &&
					fp.kind != colPredDictIn && fp.kind != colPredDictLike &&
					fp.kind != colPredDictMultiLike) {
				sameColDictFilter = false
				break
			}
		}
	}

	type workerDistinctState struct {
		parts     [pairHashPartitions]*pairHashSet
		partMem   [pairHashPartitions]int64
		seenCache *pairSeenCache

		// Mode A (single int64 key):
		intTable        *int64TypedGroupTable
		intTableBytes   int64
		seenNullValKeys *int64OpenSet
		seenNullBytes   int64
		hasNullKey      bool
		nullKeyAggs     []typedAggAccum
		nullKeyStrArena []byte
		nullKeyDistinct *int64OpenSet
		nullDistBytes   int64

		// Mode B (string/dict or multi-column key):
		keys        *bytesKeyTypedGroupTable
		keysBytes   int64
		codeCache   []dictCodeCacheEntry
		curCodeGen  uint32
		multiKeyBuf []byte
		selRows     []int
		lutScratch  []uint8
		lutScratch2 []uint8
	}

	workerStates := make([]*workerDistinctState, workers)
	var (
		scanCount   atomic.Int64
		usedMem     atomic.Int64
		peakMem     atomic.Int64
		fallbackHit atomic.Bool
		schemaReady atomic.Bool
		schemaMu    sync.Mutex

		// Immutable after schemaReady.Store(true).
		lockedKeyKinds  []collections.ProjectedColumnKind
		lockedSibKinds  []siblingAggKind
		int64SingleMode bool
	)
	numSib := len(p.siblingAggs)
	sem := cp.opts.NullSemantics

	addMem := func(delta int64) error {
		if delta == 0 {
			return nil
		}
		cur := usedMem.Add(delta)
		if delta > 0 {
			updateAtomicMax(&peakMem, cur)
			if maxMem > 0 && cur > maxMem {
				return ErrMemoryLimitExceeded
			}
		}
		return nil
	}

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		ZonePredicates:                zonePreds,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackHit.Load() {
			return errUnnestEarlyStop
		}
		if workerID < 0 || workerID >= workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if batch.Rows == 0 {
			return nil
		}

		if !schemaReady.Load() {
			schemaMu.Lock()
			if !schemaReady.Load() && !fallbackHit.Load() {
				kk, sk, singleI64, ok := classifyDistinctBatchSchema(batch, p, sem)
				if !ok {
					fallbackHit.Store(true)
					schemaMu.Unlock()
					return errUnnestEarlyStop
				}
				lockedKeyKinds = kk
				lockedSibKinds = sk
				int64SingleMode = singleI64
				schemaReady.Store(true)
			}
			schemaMu.Unlock()
			if fallbackHit.Load() {
				return errUnnestEarlyStop
			}
		}

		if !validateDistinctBatchSchema(batch, p, lockedKeyKinds, lockedSibKinds, sem) {
			fallbackHit.Store(true)
			return errUnnestEarlyStop
		}

		ws := workerStates[workerID]
		useSameColDictPushdown := sameColDictFilter && !int64SingleMode && lockedKeyKinds[0] == collections.ProjectedColumnString

		var (
			matched     []int
			lutScratch  []uint8
			lutScratch2 []uint8
			filterMode  dictKeyFilterMode
			filterLUT   []uint8
			filterCode  int64 // exclCode for dictFilterSingleExcl, inclCode for dictFilterSingleIncl
			filterHits  int
		)

		if useSameColDictPushdown {
			keyCol0 := &batch.Columns[p.keySlots[0]]
			if ((keyCol0.Valid != nil || keyCol0.Missing != nil) && sem != NullSemanticsSQL) || !isDictStringColumn(keyCol0, batch.Rows) {
				fallbackHit.Store(true)
				return errUnnestEarlyStop
			}
		} else if hasFastFilter {
			var selRows []int
			if ws != nil {
				selRows = ws.selRows[:0]
				lutScratch = ws.lutScratch
			}
			var ok bool
			matched, ok = evalColumnarFastFilterMask(batch, fastFilter, selRows, &lutScratch, sem)
			if !ok {
				fallbackHit.Store(true)
				return errUnnestEarlyStop
			}
			if ws != nil {
				ws.selRows = matched[:0]
				ws.lutScratch = lutScratch
			}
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
		if !useSameColDictPushdown && hasFastFilter && len(matched) == 0 {
			return nil
		}

		if useSameColDictPushdown {
			keyCol0 := &batch.Columns[p.keySlots[0]]
			dictLen := dictColumnLen(keyCol0)
			if dictLen == 0 {
				return nil
			}
			if ws != nil {
				lutScratch = ws.lutScratch
				lutScratch2 = ws.lutScratch2
			}
			if cap(lutScratch) < dictLen {
				lutScratch = make([]uint8, dictLen)
			} else {
				lutScratch = lutScratch[:dictLen]
			}
			filterHits = buildDictPredLUT(keyCol0, &fastFilter[0], lutScratch)
			if ws != nil {
				ws.lutScratch = lutScratch
			}
			if filterHits == 0 {
				return nil
			}
			for fi := 1; fi < len(fastFilter); fi++ {
				if cap(lutScratch2) < dictLen {
					lutScratch2 = make([]uint8, dictLen)
				} else {
					lutScratch2 = lutScratch2[:dictLen]
				}
				h2 := buildDictPredLUT(keyCol0, &fastFilter[fi], lutScratch2)
				if ws != nil {
					ws.lutScratch2 = lutScratch2
				}
				if h2 == 0 {
					return nil
				}
				filterHits = 0
				for ci := 0; ci < dictLen; ci++ {
					if lutScratch[ci] != 0 && lutScratch2[ci] != 0 {
						filterHits++
					} else {
						lutScratch[ci] = 0
					}
				}
				if filterHits == 0 {
					return nil
				}
			}
			filterLUT = lutScratch
			switch {
			case filterHits == dictLen:
				filterMode = dictFilterAll
			case filterHits == 1:
				filterMode = dictFilterSingleIncl
				for ci := 0; ci < dictLen; ci++ {
					if filterLUT[ci] != 0 {
						filterCode = int64(ci)
						break
					}
				}
			case filterHits == dictLen-1:
				filterMode = dictFilterSingleExcl
				for ci := 0; ci < dictLen; ci++ {
					if filterLUT[ci] == 0 {
						filterCode = int64(ci)
						break
					}
				}
			default:
				filterMode = dictFilterLUTMode
			}
		}

		if ws == nil {
			ws = &workerDistinctState{
				lutScratch:  lutScratch,
				lutScratch2: lutScratch2,
			}
			if matched != nil {
				ws.selRows = matched[:0]
			}
			// Pre-size per-partition hash sets from the first non-empty batch
			// to avoid small doubling/memmove cycles on large scans while
			// avoiding over-allocation on selective filters or tight memory budgets.
			initPartCap := 64
			estBatchRows := batch.Rows
			if !useSameColDictPushdown && hasFastFilter {
				estBatchRows = len(matched)
			} else if useSameColDictPushdown {
				if filterMode == dictFilterSingleIncl {
					estBatchRows = 0
				} else if filterMode != dictFilterAll {
					estBatchRows = batch.Rows / 8
				}
			}
			if estBatchRows >= 1024 {
				estPerPart := estBatchRows / pairHashPartitions
				if estPerPart > 2048 {
					estPerPart = 2048
				}
				cand := pairHashCapForItems(estPerPart)
				estBytes := int64(pairHashPartitions) * (int64(cand)*5 + int64((cand*7)/10)*16)
				if maxMem <= 0 || estBytes <= maxMem/int64(workers*4) {
					initPartCap = cand
				}
			}
			var initBytes int64
			for pi := 0; pi < pairHashPartitions; pi++ {
				ws.parts[pi] = newPairHashSet(initPartCap)
				b := ws.parts[pi].approxBytes()
				ws.partMem[pi] = b
				initBytes += b
			}
			if maxMem <= 0 || maxMem >= 4<<20 {
				ws.seenCache = &pairSeenCache{}
			}
			if err := addMem(initBytes); err != nil {
				return err
			}
			if int64SingleMode {
				if numSib > 0 {
					ws.intTable = newInt64TypedGroupTable(64, numSib)
					ws.intTableBytes = ws.intTable.approxBytes()
					if err := addMem(ws.intTableBytes); err != nil {
						return err
					}
				}
			} else {
				ws.keys = newBytesKeyTypedGroupTable(64, numSib)
				ws.keysBytes = ws.keys.approxBytes()
				if err := addMem(ws.keysBytes); err != nil {
					return err
				}
			}
			workerStates[workerID] = ws
		}

		vCol := &batch.Columns[p.valSlot]
		vs := vCol.Int64s
		valNullable := vCol.Valid != nil || vCol.Missing != nil
		sc := ws.seenCache

		if int64SingleMode {
			kCol := &batch.Columns[p.keySlots[0]]
			ks := kCol.Int64s
			keyNullable := kCol.Valid != nil || kCol.Missing != nil

			// Ultra-fast dense path: 0 sibling aggs, non-null key & val.
			if numSib == 0 && !keyNullable && !valNullable {
				n := batch.Rows
				if len(ks) >= n && len(vs) >= n {
					ks = ks[:n]
					vs = vs[:n]
				}
				var lastK, lastV int64
				hasLast := false
				if hasFastFilter {
					for i, r := range matched {
						k := ks[r]
						v := vs[r]
						if hasLast && k == lastK && v == lastV {
							if i&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							continue
						}
						lastK, lastV, hasLast = k, v, true
						h := pairHash(k, v)
						if sc != nil {
							ci := h & pairSeenCacheMask
							if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
								if i&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								continue
							}
							pi := pairHashPartIdx(h)
							part := ws.parts[pi]
							oldLimit := part.limit
							if part.insertWithHash(k, v, h) && part.limit != oldLimit {
								if nb := part.approxBytes(); nb > ws.partMem[pi] {
									if err := addMem(nb - ws.partMem[pi]); err != nil {
										return err
									}
									ws.partMem[pi] = nb
								}
							}
							sc.valid[ci] = 1
							sc.pairs[ci] = pairHashKV{k: k, v: v}
						} else {
							pi := pairHashPartIdx(h)
							part := ws.parts[pi]
							oldLimit := part.limit
							if part.insertWithHash(k, v, h) && part.limit != oldLimit {
								if nb := part.approxBytes(); nb > ws.partMem[pi] {
									if err := addMem(nb - ws.partMem[pi]); err != nil {
										return err
									}
									ws.partMem[pi] = nb
								}
							}
						}
						if i&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				} else {
					vis := batch.Visible
					for r := 0; r < n; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						k := ks[r]
						v := vs[r]
						if hasLast && k == lastK && v == lastV {
							if r&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							continue
						}
						lastK, lastV, hasLast = k, v, true
						h := pairHash(k, v)
						if sc != nil {
							ci := h & pairSeenCacheMask
							if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								continue
							}
							pi := pairHashPartIdx(h)
							part := ws.parts[pi]
							oldLimit := part.limit
							if part.insertWithHash(k, v, h) && part.limit != oldLimit {
								if nb := part.approxBytes(); nb > ws.partMem[pi] {
									if err := addMem(nb - ws.partMem[pi]); err != nil {
										return err
									}
									ws.partMem[pi] = nb
								}
							}
							sc.valid[ci] = 1
							sc.pairs[ci] = pairHashKV{k: k, v: v}
						} else {
							pi := pairHashPartIdx(h)
							part := ws.parts[pi]
							oldLimit := part.limit
							if part.insertWithHash(k, v, h) && part.limit != oldLimit {
								if nb := part.approxBytes(); nb > ws.partMem[pi] {
									if err := addMem(nb - ws.partMem[pi]); err != nil {
										return err
									}
									ws.partMem[pi] = nb
								}
							}
						}
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				}
				return nil
			}

			// Dense Mode A with sibling aggs, non-null key & val (e.g. Q9):
			// inline loop without closure overhead, caching last key->gi and
			// deduplicating repeated (k, v) pairs via consecutive + L1/L2 seenCache.
			if numSib > 0 && !keyNullable && !valNullable {
				n := batch.Rows
				if len(ks) >= n && len(vs) >= n {
					ks = ks[:n]
					vs = vs[:n]
				}
				var (
					lastK    int64
					lastGI   int
					lastV    int64
					hasLastK bool
					hasLastP bool
				)
				intTable := ws.intTable
				runRow := func(r int) error {
					k := ks[r]
					var gi int
					if hasLastK && k == lastK {
						gi = lastGI
					} else {
						var inserted bool
						gi, inserted = intTable.findOrInsert(k)
						if inserted && (len(intTable.keys)&63 == 0 || len(intTable.keys) == 1) {
							nb := intTable.approxBytes()
							if nb > ws.intTableBytes {
								if err := addMem(nb - ws.intTableBytes); err != nil {
									return err
								}
								ws.intTableBytes = nb
							}
						}
						lastK, lastGI, hasLastK = k, gi, true
						hasLastP = false
					}
					base := gi * numSib
					safe, err := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, intTable.aggs[base:base+numSib], &intTable.strArena, r, sem, maxMem, &usedMem, &peakMem)
					if err != nil {
						return err
					}
					if !safe {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
					v := vs[r]
					if hasLastP && v == lastV {
						return nil
					}
					lastV, hasLastP = v, true
					h := pairHash(k, v)
					if sc != nil {
						ci := h & pairSeenCacheMask
						if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
							return nil
						}
						pi := pairHashPartIdx(h)
						part := ws.parts[pi]
						oldLimit := part.limit
						if part.insertWithHash(k, v, h) && part.limit != oldLimit {
							if nb := part.approxBytes(); nb > ws.partMem[pi] {
								if err := addMem(nb - ws.partMem[pi]); err != nil {
									return err
								}
								ws.partMem[pi] = nb
							}
						}
						sc.valid[ci] = 1
						sc.pairs[ci] = pairHashKV{k: k, v: v}
					} else {
						pi := pairHashPartIdx(h)
						part := ws.parts[pi]
						oldLimit := part.limit
						if part.insertWithHash(k, v, h) && part.limit != oldLimit {
							if nb := part.approxBytes(); nb > ws.partMem[pi] {
								if err := addMem(nb - ws.partMem[pi]); err != nil {
									return err
								}
								ws.partMem[pi] = nb
							}
						}
					}
					return nil
				}
				if hasFastFilter {
					for i, r := range matched {
						if err := runRow(r); err != nil {
							return err
						}
						if i&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				} else {
					vis := batch.Visible
					for r := 0; r < n; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						if err := runRow(r); err != nil {
							return err
						}
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				}
				if nb := intTable.approxBytes(); nb > ws.intTableBytes {
					if err := addMem(nb - ws.intTableBytes); err != nil {
						return err
					}
					ws.intTableBytes = nb
				}
				return nil
			}

			// General Mode A: 1 int64 key with sibling aggs (e.g. Q9) and/or nullable key/val.
			processRowA := func(r int) error {
				kNull := keyNullable && columnarRowIsNullOrMissing(kCol, r)
				vNull := valNullable && columnarRowIsNullOrMissing(vCol, r)
				if kNull {
					if !ws.hasNullKey {
						ws.hasNullKey = true
						if numSib > 0 {
							ws.nullKeyAggs = make([]typedAggAccum, numSib)
						}
					}
					if numSib > 0 {
						safe, err := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.nullKeyAggs, &ws.nullKeyStrArena, r, sem, maxMem, &usedMem, &peakMem)
						if err != nil {
							return err
						}
						if !safe {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
					}
					if !vNull {
						if ws.nullKeyDistinct == nil {
							ws.nullKeyDistinct = newInt64OpenSet(16)
							ws.nullDistBytes = ws.nullKeyDistinct.approxBytes()
							if err := addMem(ws.nullDistBytes); err != nil {
								return err
							}
						}
						if ws.nullKeyDistinct.insert(vs[r]) {
							nb := ws.nullKeyDistinct.approxBytes()
							if nb > ws.nullDistBytes {
								if err := addMem(nb - ws.nullDistBytes); err != nil {
									return err
								}
								ws.nullDistBytes = nb
							}
						}
					}
					return nil
				}

				k := ks[r]
				if numSib > 0 {
					gi, inserted := ws.intTable.findOrInsert(k)
					if inserted && (len(ws.intTable.keys)&63 == 0 || len(ws.intTable.keys) == 1) {
						nb := ws.intTable.approxBytes()
						if nb > ws.intTableBytes {
							if err := addMem(nb - ws.intTableBytes); err != nil {
								return err
							}
							ws.intTableBytes = nb
						}
					}
					base := gi * numSib
					safe, err := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.intTable.aggs[base:base+numSib], &ws.intTable.strArena, r, sem, maxMem, &usedMem, &peakMem)
					if err != nil {
						return err
					}
					if !safe {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
				} else if vNull {
					if ws.seenNullValKeys == nil {
						ws.seenNullValKeys = newInt64OpenSet(16)
						ws.seenNullBytes = ws.seenNullValKeys.approxBytes()
						if err := addMem(ws.seenNullBytes); err != nil {
							return err
						}
					}
					if ws.seenNullValKeys.insert(k) {
						nb := ws.seenNullValKeys.approxBytes()
						if nb > ws.seenNullBytes {
							if err := addMem(nb - ws.seenNullBytes); err != nil {
								return err
							}
							ws.seenNullBytes = nb
						}
					}
				}
				if !vNull {
					v := vs[r]
					h := pairHash(k, v)
					if sc != nil {
						ci := h & pairSeenCacheMask
						if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
							return nil
						}
						pi := pairHashPartIdx(h)
						part := ws.parts[pi]
						oldLimit := part.limit
						if part.insertWithHash(k, v, h) && part.limit != oldLimit {
							if nb := part.approxBytes(); nb > ws.partMem[pi] {
								if err := addMem(nb - ws.partMem[pi]); err != nil {
									return err
								}
								ws.partMem[pi] = nb
							}
						}
						sc.valid[ci] = 1
						sc.pairs[ci] = pairHashKV{k: k, v: v}
					} else {
						pi := pairHashPartIdx(h)
						part := ws.parts[pi]
						oldLimit := part.limit
						if part.insertWithHash(k, v, h) && part.limit != oldLimit {
							if nb := part.approxBytes(); nb > ws.partMem[pi] {
								if err := addMem(nb - ws.partMem[pi]); err != nil {
									return err
								}
								ws.partMem[pi] = nb
							}
						}
					}
				}
				return nil
			}

			if hasFastFilter {
				for i, r := range matched {
					if err := processRowA(r); err != nil {
						return err
					}
					if i&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			} else {
				vis := batch.Visible
				for r := 0; r < batch.Rows; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					if err := processRowA(r); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			}
			if ws.intTable != nil {
				if nb := ws.intTable.approxBytes(); nb > ws.intTableBytes {
					if err := addMem(nb - ws.intTableBytes); err != nil {
						return err
					}
					ws.intTableBytes = nb
				}
			}
			return nil
		}

		// Mode B: single string/dict key or multi-column key.
		isSingleStr := len(p.keySlots) == 1 && lockedKeyKinds[0] == collections.ProjectedColumnString

		// Optional generation-stamped dict-code -> (localGID, keyHash) cache for
		// single dict string key. Reusing an already-allocated cache is O(1)
		// (just bump curCodeGen), so it stays enabled even on selective parts.
		var useDictLUT bool
		var dictCodes []int64
		var dictLen int
		var keyNullable bool
		var keyCol0 *collections.ProjectedColumnSlice
		if isSingleStr {
			keyCol0 = &batch.Columns[p.keySlots[0]]
			keyNullable = keyCol0.Valid != nil || keyCol0.Missing != nil
			if isDictStringColumn(keyCol0, batch.Rows) {
				dictCodes = keyCol0.DictCodes
				dictLen = dictColumnLen(keyCol0)
				estRows := batch.Rows
				if !useSameColDictPushdown && hasFastFilter {
					estRows = len(matched)
				}
				if dictLen > 0 && filterMode != dictFilterSingleIncl {
					if cap(ws.codeCache) >= dictLen {
						useDictLUT = true
						ws.codeCache = ws.codeCache[:dictLen]
						ws.curCodeGen++
						if ws.curCodeGen == 0 {
							clear(ws.codeCache)
							ws.curCodeGen = 1
						}
					} else if (dictLen <= 65536 || estRows*8 >= dictLen) && (maxMem <= 0 || int64(dictLen)*16 <= maxMem/8) {
						useDictLUT = true
						ws.codeCache = make([]dictCodeCacheEntry, dictLen)
						ws.curCodeGen = 1
					}
				}
			}
		}

		// Fast inline path for single dict-encoded string key with 0 sibling aggs
		// and non-null distinct value (e.g. Q13: GROUP BY SearchPhrase, COUNT(DISTINCT UserID)
		// WHERE SearchPhrase <> ''). Eliminates closure overhead, matched []int
		// materialization, repeated xxh3 hashing, and keyHashes[gid] random loads.
		if isSingleStr && numSib == 0 && !valNullable && (useDictLUT || filterMode == dictFilterSingleIncl) && (!keyNullable || useSameColDictPushdown) {
			n := batch.Rows
			uDict := uint64(dictLen)
			codeCache := ws.codeCache
			curGen := ws.curCodeGen
			keysTbl := ws.keys
			if len(dictCodes) >= n && len(vs) >= n {
				dictCodes = dictCodes[:n]
				vs = vs[:n]
			}
			var (
				lastCode       int64
				lastV          int64
				hasLast        bool
				singleResolved bool
				singleGID      int
				singleKH       uint64
			)
			insertDictRow := func(c int64, v int64) error {
				if hasLast && c == lastCode && v == lastV {
					return nil
				}
				lastCode, lastV, hasLast = c, v, true

				var gid int
				var kh uint64
				var inserted bool
				if filterMode == dictFilterSingleIncl {
					if !singleResolved {
						b := dictColumnBytesAt(keyCol0, int(c))
						kh = xxh3.Hash(b)
						var fits bool
						gid, inserted, fits = keysTbl.findOrInsertBytes(b, kh)
						if !fits {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
						singleGID = gid
						singleKH = kh
						singleResolved = true
					} else {
						gid = singleGID
						kh = singleKH
					}
				} else if uint64(c) >= uDict {
					gid, inserted = keysTbl.findOrInsertNull()
					kh = keysTbl.keyHashes[gid]
				} else {
					ent := &codeCache[c]
					if ent.gen == curGen {
						gid = int(ent.gid)
						kh = ent.hash
					} else {
						b := dictColumnBytesAt(keyCol0, int(c))
						kh = xxh3.Hash(b)
						var fits bool
						gid, inserted, fits = keysTbl.findOrInsertBytes(b, kh)
						if !fits {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
						ent.gen = curGen
						ent.gid = int32(gid)
						ent.hash = kh
					}
				}
				if inserted && (len(keysTbl.keyHashes)&63 == 0 || len(keysTbl.keyHashes) == 1) {
					if nb := keysTbl.approxBytes(); nb > ws.keysBytes {
						if err := addMem(nb - ws.keysBytes); err != nil {
							return err
						}
						ws.keysBytes = nb
					}
				}
				gid64 := int64(gid)
				slotHash := pairHash(gid64, v)
				if sc != nil {
					ci := slotHash & pairSeenCacheMask
					if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
						return nil
					}
					pi := pairHash(int64(kh), v) & (pairHashPartitions - 1)
					part := ws.parts[pi]
					oldLimit := part.limit
					if part.insertWithHash(gid64, v, slotHash) && part.limit != oldLimit {
						if nb := part.approxBytes(); nb > ws.partMem[pi] {
							if err := addMem(nb - ws.partMem[pi]); err != nil {
								return err
							}
							ws.partMem[pi] = nb
						}
					}
					sc.valid[ci] = 1
					sc.pairs[ci] = pairHashKV{k: gid64, v: v}
				} else {
					pi := pairHash(int64(kh), v) & (pairHashPartitions - 1)
					part := ws.parts[pi]
					oldLimit := part.limit
					if part.insertWithHash(gid64, v, slotHash) && part.limit != oldLimit {
						if nb := part.approxBytes(); nb > ws.partMem[pi] {
							if err := addMem(nb - ws.partMem[pi]); err != nil {
								return err
							}
							ws.partMem[pi] = nb
						}
					}
				}
				return nil
			}

			vis := batch.Visible
			if useSameColDictPushdown {
				switch filterMode {
				case dictFilterSingleExcl:
					excl := filterCode
					for r := 0; r < n; r++ {
						if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
							continue
						}
						c := dictCodes[r]
						if c == excl || uint64(c) >= uDict {
							continue
						}
						if err := insertDictRow(c, vs[r]); err != nil {
							return err
						}
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				case dictFilterSingleIncl:
					incl := filterCode
					for r := 0; r < n; r++ {
						if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
							continue
						}
						c := dictCodes[r]
						if c != incl {
							continue
						}
						if err := insertDictRow(c, vs[r]); err != nil {
							return err
						}
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				case dictFilterAll:
					for r := 0; r < n; r++ {
						if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
							continue
						}
						c := dictCodes[r]
						if uint64(c) >= uDict {
							continue
						}
						if err := insertDictRow(c, vs[r]); err != nil {
							return err
						}
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				default: // dictFilterLUTMode
					for r := 0; r < n; r++ {
						if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
							continue
						}
						c := dictCodes[r]
						if uint64(c) >= uDict || filterLUT[c] == 0 {
							continue
						}
						if err := insertDictRow(c, vs[r]); err != nil {
							return err
						}
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				}
			} else if hasFastFilter {
				for i, r := range matched {
					if err := insertDictRow(dictCodes[r], vs[r]); err != nil {
						return err
					}
					if i&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			} else {
				for r := 0; r < n; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					if err := insertDictRow(dictCodes[r], vs[r]); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			}
			if nb := ws.keys.approxBytes(); nb > ws.keysBytes {
				if err := addMem(nb - ws.keysBytes); err != nil {
					return err
				}
				ws.keysBytes = nb
			}
			return nil
		}

		var (
			singleResolved bool
			singleGID      int
			singleKH       uint64
		)
		processRowB := func(r int) error {
			var gid int
			var kh uint64
			var inserted bool
			if isSingleStr {
				if keyNullable && columnarRowIsNullOrMissing(keyCol0, r) {
					gid, inserted = ws.keys.findOrInsertNull()
					kh = ws.keys.keyHashes[gid]
				} else if filterMode == dictFilterSingleIncl {
					if !singleResolved {
						b := dictColumnBytesAt(keyCol0, int(filterCode))
						kh = xxh3.Hash(b)
						var fits bool
						gid, inserted, fits = ws.keys.findOrInsertBytes(b, kh)
						if !fits {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
						singleGID = gid
						singleKH = kh
						singleResolved = true
					} else {
						gid = singleGID
						kh = singleKH
					}
				} else if useDictLUT {
					c := dictCodes[r]
					if c < 0 || int(c) >= dictLen {
						gid, inserted = ws.keys.findOrInsertNull()
						kh = ws.keys.keyHashes[gid]
					} else {
						ent := &ws.codeCache[c]
						if ent.gen == ws.curCodeGen {
							gid = int(ent.gid)
							kh = ent.hash
						} else {
							b := dictColumnBytesAt(keyCol0, int(c))
							kh = xxh3.Hash(b)
							var fits bool
							gid, inserted, fits = ws.keys.findOrInsertBytes(b, kh)
							if !fits {
								fallbackHit.Store(true)
								return errUnnestEarlyStop
							}
							ent.gen = ws.curCodeGen
							ent.gid = int32(gid)
							ent.hash = kh
						}
					}
				} else {
					b, ok := readColumnStringBytes(keyCol0, r)
					if !ok {
						gid, inserted = ws.keys.findOrInsertNull()
						kh = ws.keys.keyHashes[gid]
					} else {
						kh = xxh3.Hash(b)
						var fits bool
						gid, inserted, fits = ws.keys.findOrInsertBytes(b, kh)
						if !fits {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
					}
				}
			} else {
				var ok bool
				ws.multiKeyBuf, ok = encodeMultiKeyRow(ws.multiKeyBuf, batch, p.keySlots, lockedKeyKinds, r)
				if !ok {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				kh = xxh3.Hash(ws.multiKeyBuf)
				var fits bool
				gid, inserted, fits = ws.keys.findOrInsertBytes(ws.multiKeyBuf, kh)
				if !fits {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
			}

			if inserted && (len(ws.keys.keyHashes)&63 == 0 || len(ws.keys.keyHashes) == 1) {
				if nb := ws.keys.approxBytes(); nb > ws.keysBytes {
					if err := addMem(nb - ws.keysBytes); err != nil {
						return err
					}
					ws.keysBytes = nb
				}
			}

			if numSib > 0 {
				base := gid * numSib
				safe, err := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.keys.aggs[base:base+numSib], &ws.keys.aggStrArena, r, sem, maxMem, &usedMem, &peakMem)
				if err != nil {
					return err
				}
				if !safe {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
			}

			if !(valNullable && columnarRowIsNullOrMissing(vCol, r)) {
				v := vs[r]
				gid64 := int64(gid)
				slotHash := pairHash(gid64, v)
				if sc != nil {
					ci := slotHash & pairSeenCacheMask
					if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
						return nil
					}
					pi := pairHash(int64(kh), v) & (pairHashPartitions - 1)
					part := ws.parts[pi]
					oldLimit := part.limit
					if part.insertWithHash(gid64, v, slotHash) && part.limit != oldLimit {
						if nb := part.approxBytes(); nb > ws.partMem[pi] {
							if err := addMem(nb - ws.partMem[pi]); err != nil {
								return err
							}
							ws.partMem[pi] = nb
						}
					}
					sc.valid[ci] = 1
					sc.pairs[ci] = pairHashKV{k: gid64, v: v}
				} else {
					pi := pairHash(int64(kh), v) & (pairHashPartitions - 1)
					part := ws.parts[pi]
					oldLimit := part.limit
					if part.insertWithHash(gid64, v, slotHash) && part.limit != oldLimit {
						if nb := part.approxBytes(); nb > ws.partMem[pi] {
							if err := addMem(nb - ws.partMem[pi]); err != nil {
								return err
							}
							ws.partMem[pi] = nb
						}
					}
				}
			}
			return nil
		}

		if useSameColDictPushdown {
			vis := batch.Visible
			uDict := uint64(dictLen)
			for r := 0; r < batch.Rows; r++ {
				if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
					continue
				}
				c := dictCodes[r]
				switch filterMode {
				case dictFilterSingleExcl:
					if c == filterCode || uint64(c) >= uDict {
						continue
					}
				case dictFilterSingleIncl:
					if c != filterCode {
						continue
					}
				case dictFilterAll:
					if uint64(c) >= uDict {
						continue
					}
				default:
					if uint64(c) >= uDict || filterLUT[c] == 0 {
						continue
					}
				}
				if err := processRowB(r); err != nil {
					return err
				}
				if r&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		} else if hasFastFilter {
			for i, r := range matched {
				if err := processRowB(r); err != nil {
					return err
				}
				if i&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		} else {
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if err := processRowB(r); err != nil {
					return err
				}
				if r&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		}
		if nb := ws.keys.approxBytes(); nb > ws.keysBytes {
			if err := addMem(nb - ws.keysBytes); err != nil {
				return err
			}
			ws.keysBytes = nb
		}
		return nil
	})
	if err != nil && !errors.Is(err, errUnnestEarlyStop) {
		return nil, true, err
	}
	if fallbackHit.Load() {
		return nil, false, nil
	}

	totalScanned := scanCount.Load()
	if maxScan > 0 && totalScanned > maxScan {
		return nil, true, ErrScanLimitExceeded
	}
	if !schemaReady.Load() {
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}

	numKeys := len(cp.groupKeys)
	numAggs := len(cp.groupAggs)
	tupleCols := numKeys + numAggs

	partWorkers := workers
	if partWorkers > pairHashPartitions {
		partWorkers = pairHashPartitions
	}
	if partWorkers < 1 {
		partWorkers = 1
	}

	// =========================================================================
	// Merge & Finalize: Mode A (single int64 key: Q8, Q9)
	// =========================================================================
	if int64SingleMode {
		// Parallel skew-proof partition merge over (k, v) pairs using flat
		// pointer-free int64CountTable (zero Go map[int64]int64 / GC scan overhead).
		partCounts := make([]*int64CountTable, pairHashPartitions)
		var (
			wg       sync.WaitGroup
			mergeErr atomic.Pointer[error]
		)
		partCh := make(chan int, pairHashPartitions)
		for pi := 0; pi < pairHashPartitions; pi++ {
			partCh <- pi
		}
		close(partCh)

		for w := 0; w < partWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for pi := range partCh {
					if mergeErr.Load() != nil {
						return
					}
					// Pick the largest worker set as merge target to minimize re-inserts & grows,
					// and pre-size it from total partition pair counts when memory budget permits.
					bestIdx := -1
					bestLen := 0
					totalPairs := 0
					for wi, ws := range workerStates {
						if ws != nil && ws.parts[pi] != nil {
							n := len(ws.parts[pi].pairs)
							totalPairs += n
							if n > bestLen {
								bestLen = n
								bestIdx = wi
							}
						}
					}
					if bestIdx < 0 {
						// Release empty partition sets cleanly.
						for _, ws := range workerStates {
							if ws != nil && ws.parts[pi] != nil {
								ws.parts[pi] = nil
								usedMem.Add(-ws.partMem[pi])
								ws.partMem[pi] = 0
							}
						}
						continue
					}
					mergedSet := workerStates[bestIdx].parts[pi]
					mergedMem := workerStates[bestIdx].partMem[pi]
					workerStates[bestIdx].parts[pi] = nil
					workerStates[bestIdx].partMem[pi] = 0
					if totalPairs > mergedSet.limit {
						targetCap := pairHashCapForItems(totalPairs)
						estBytes := int64(targetCap)*5 + int64((targetCap*7)/10)*16
						estDelta := estBytes - mergedMem
						if maxMem <= 0 || usedMem.Load()+estDelta <= maxMem {
							mergedSet.growTo(targetCap)
							nb := mergedSet.approxBytes()
							if nb > mergedMem {
								if err := addMem(nb - mergedMem); err != nil {
									mergeErr.CompareAndSwap(nil, &err)
									return
								}
								mergedMem = nb
							}
						}
					}
					for _, ws := range workerStates {
						if ws == nil || ws.parts[pi] == nil {
							continue
						}
						src := ws.parts[pi]
						for _, kv := range src.pairs {
							h := pairHash(kv.k, kv.v)
							oldLimit := mergedSet.limit
							if mergedSet.insertWithHash(kv.k, kv.v, h) && mergedSet.limit != oldLimit {
								if nb := mergedSet.approxBytes(); nb > mergedMem {
									if err := addMem(nb - mergedMem); err != nil {
										mergeErr.CompareAndSwap(nil, &err)
										return
									}
									mergedMem = nb
								}
							}
						}
						ws.parts[pi] = nil
						usedMem.Add(-ws.partMem[pi])
						ws.partMem[pi] = 0
					}
					if mergedSet == nil || len(mergedSet.pairs) == 0 {
						usedMem.Add(-mergedMem)
						continue
					}
					kc := newInt64CountTable(min(len(mergedSet.pairs), 4096))
					for _, kv := range mergedSet.pairs {
						kc.inc(kv.k)
					}
					usedMem.Add(-mergedMem)
					if err := addMem(kc.approxBytes()); err != nil {
						mergeErr.CompareAndSwap(nil, &err)
						return
					}
					partCounts[pi] = kc
				}
			}()
		}
		wg.Wait()
		if me := mergeErr.Load(); me != nil {
			return nil, true, *me
		}

		// Merge sibling aggregate tables & distinct counts into one global table.
		estGlobalKeys := 128
		for _, ws := range workerStates {
			if ws != nil && ws.intTable != nil && len(ws.intTable.keys) > estGlobalKeys {
				estGlobalKeys = len(ws.intTable.keys)
			}
		}
		for _, kc := range partCounts {
			if kc != nil && len(kc.keys) > estGlobalKeys {
				estGlobalKeys = len(kc.keys)
			}
		}
		if estGlobalKeys > 1<<20 {
			estGlobalKeys = 1 << 20
		}
		globalTable := newInt64TypedGroupTable(estGlobalKeys, numSib)
		var globalTableBytes int64
		if numSib > 0 {
			for _, ws := range workerStates {
				if ws == nil || ws.intTable == nil || len(ws.intTable.keys) == 0 {
					continue
				}
				src := ws.intTable
				for i, k := range src.keys {
					gi, _ := globalTable.findOrInsert(k)
					dBase := gi * numSib
					sBase := i * numSib
					for si, sp := range p.siblingAggs {
						safe, err := mergeTypedAgg(
							&globalTable.aggs[dBase+si],
							&src.aggs[sBase+si],
							sp.op,
							lockedSibKinds[si],
							&globalTable.strArena,
							src.strArena,
							sem,
							maxMem,
							&usedMem,
							&peakMem,
						)
						if err != nil {
							return nil, true, err
						}
						if !safe {
							return nil, false, nil
						}
					}
				}
				srcStrCap := int64(cap(src.strArena))
				ws.intTable = nil
				usedMem.Add(-(ws.intTableBytes + srcStrCap))
				if nb := globalTable.approxBytes(); nb > globalTableBytes {
					if err := addMem(nb - globalTableBytes); err != nil {
						return nil, true, err
					}
					globalTableBytes = nb
				}
			}
		}

		// Ensure any key seen in partCounts or seenNullValKeys exists in globalTable,
		// and accumulate exact distinct counts per global group index.
		var distinctCounts []int64
		ensureDistinctLen := func(n int) {
			if len(distinctCounts) < n {
				oldLen := len(distinctCounts)
				distinctCounts = append(distinctCounts, make([]int64, n-oldLen)...)
			}
		}
		ensureDistinctLen(len(globalTable.keys))

		for pi, kc := range partCounts {
			if kc == nil {
				continue
			}
			for i, k := range kc.keys {
				gi, inserted := globalTable.findOrInsert(k)
				if inserted {
					ensureDistinctLen(len(globalTable.keys))
					if len(globalTable.keys)&255 == 0 {
						if nb := globalTable.approxBytes(); nb > globalTableBytes {
							if err := addMem(nb - globalTableBytes); err != nil {
								return nil, true, err
							}
							globalTableBytes = nb
						}
					}
				}
				distinctCounts[gi] += kc.counts[i]
			}
			usedMem.Add(-kc.approxBytes())
			partCounts[pi] = nil
		}
		for _, ws := range workerStates {
			if ws == nil || ws.seenNullValKeys == nil {
				continue
			}
			for _, k := range ws.seenNullValKeys.vals {
				_, inserted := globalTable.findOrInsert(k)
				if inserted {
					ensureDistinctLen(len(globalTable.keys))
				}
			}
		}
		if nb := globalTable.approxBytes(); nb > globalTableBytes {
			if err := addMem(nb - globalTableBytes); err != nil {
				return nil, true, err
			}
			globalTableBytes = nb
		}

		// Merge optional NULL group key.
		var (
			hasNullGroup    bool
			nullAggs        []typedAggAccum
			nullStrArena    []byte
			nullDistinctSet *int64OpenSet
			nullDistinctCnt int64
		)
		for _, ws := range workerStates {
			if ws == nil || !ws.hasNullKey {
				continue
			}
			if !hasNullGroup {
				hasNullGroup = true
				if numSib > 0 {
					nullAggs = make([]typedAggAccum, numSib)
				}
			}
			for si, sp := range p.siblingAggs {
				safe, err := mergeTypedAgg(
					&nullAggs[si],
					&ws.nullKeyAggs[si],
					sp.op,
					lockedSibKinds[si],
					&nullStrArena,
					ws.nullKeyStrArena,
					sem,
					maxMem,
					&usedMem,
					&peakMem,
				)
				if err != nil {
					return nil, true, err
				}
				if !safe {
					return nil, false, nil
				}
			}
			if ws.nullKeyDistinct != nil && len(ws.nullKeyDistinct.vals) > 0 {
				if nullDistinctSet == nil {
					nullDistinctSet = ws.nullKeyDistinct
					ws.nullKeyDistinct = nil
				} else {
					for _, v := range ws.nullKeyDistinct.vals {
						nullDistinctSet.insert(v)
					}
					ws.nullKeyDistinct = nil
				}
			}
		}
		if nullDistinctSet != nil {
			nullDistinctCnt = int64(len(nullDistinctSet.vals))
		}

		// Final float safety check for single-worker paths that skipped mergeTypedAgg.
		if numSib > 0 {
			for si, sp := range p.siblingAggs {
				if lockedSibKinds[si] == sibKindFloat64 && (sp.op == AggSum || sp.op == AggAvg) {
					for gi := range globalTable.keys {
						if !checkFloatTypedAggSafe(&globalTable.aggs[gi*numSib+si], 0, false) {
							return nil, false, nil
						}
					}
					if hasNullGroup && !checkFloatTypedAggSafe(&nullAggs[si], 0, false) {
						return nil, false, nil
					}
				}
			}
		}

		nonNullGroups := len(globalTable.keys)
		totalGroups := nonNullGroups
		if hasNullGroup {
			totalGroups++
		}
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		stats.GroupsCreated = int64(totalGroups)
		stats.MemoryBytesUsed = peakMem.Load()

		fillGroupA := func(idx int, dst []Value, borrowed bool) {
			if idx < nonNullGroups {
				dst[0] = Int64Value(globalTable.keys[idx])
				dc := distinctCounts[idx]
				for _, ai := range p.distinctAggIdxs {
					dst[1+ai] = Int64Value(dc)
				}
				if numSib > 0 {
					base := idx * numSib
					for si, sp := range p.siblingAggs {
						dst[1+sp.aggIdx] = finalizeTypedAggValue(&globalTable.aggs[base+si], sp.op, lockedSibKinds[si], globalTable.strArena, sem, cp.opts.ExactIntSumString, borrowed)
					}
				}
				return
			}
			dst[0] = NullValue()
			for _, ai := range p.distinctAggIdxs {
				dst[1+ai] = Int64Value(nullDistinctCnt)
			}
			for si, sp := range p.siblingAggs {
				dst[1+sp.aggIdx] = finalizeTypedAggValue(&nullAggs[si], sp.op, lockedSibKinds[si], nullStrArena, sem, cp.opts.ExactIntSumString, borrowed)
			}
		}

		rows, err := cp.finalizeTypedDistinctGroups(
			ctx,
			totalGroups,
			tupleCols,
			func(idx int, dst []Value) { fillGroupA(idx, dst, true) },
			func(idx int) []Value {
				row := make([]Value, tupleCols)
				fillGroupA(idx, row, false)
				return row
			},
			maxMem,
			stats,
		)
		return rows, true, err
	}

	// =========================================================================
	// Merge & Finalize: Mode B (string/dict key or multi-column key: Q10/11/13/22)
	// =========================================================================
	var activeWorkers []int
	for wi, ws := range workerStates {
		if ws != nil && ws.keys != nil && len(ws.keys.keyHashes) > 0 {
			activeWorkers = append(activeWorkers, wi)
		}
	}
	if len(activeWorkers) == 0 {
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}

	var (
		shardTbls    []*bytesKeyTypedGroupTable
		shardOffsets []int
		remap        [][]int32 // remap[wi][localGID] = globalGID (nil when len(activeWorkers) == 1)
		totalGroups  int
	)

	if len(activeWorkers) == 1 {
		wi := activeWorkers[0]
		ws := workerStates[wi]
		// Validate single-worker float sums before finalizing.
		if numSib > 0 {
			for si, sp := range p.siblingAggs {
				if lockedSibKinds[si] == sibKindFloat64 && (sp.op == AggSum || sp.op == AggAvg) {
					for gi := range ws.keys.keyHashes {
						if !checkFloatTypedAggSafe(&ws.keys.aggs[gi*numSib+si], 0, false) {
							return nil, false, nil
						}
					}
				}
			}
		}
		shardTbls = []*bytesKeyTypedGroupTable{ws.keys}
		totalGroups = len(ws.keys.keyHashes)
		shardOffsets = []int{0, totalGroups}
	} else {
		// Phase 2a: Parallel sharded merge of worker key tables & sibling aggs.
		remap = make([][]int32, len(workerStates))
		for _, wi := range activeWorkers {
			n := len(workerStates[wi].keys.keyHashes)
			if err := addMem(int64(n) * 4); err != nil {
				return nil, true, err
			}
			remap[wi] = make([]int32, n)
		}

		shardTbls = make([]*bytesKeyTypedGroupTable, keyMergeShards)
		var (
			wg            sync.WaitGroup
			mergeErr      atomic.Pointer[error]
			mergeFallback atomic.Bool
		)
		shardCh := make(chan int, keyMergeShards)
		for s := 0; s < keyMergeShards; s++ {
			shardCh <- s
		}
		close(shardCh)

		// Pre-size shard tables from observed worker key counts.
		var totalWorkerKeys int
		for _, wi := range activeWorkers {
			totalWorkerKeys += len(workerStates[wi].keys.keyHashes)
		}
		estShardCap := max(64, (totalWorkerKeys/keyMergeShards)*2)
		if estShardCap > 1<<18 {
			estShardCap = 1 << 18
		}
		if maxMem > 0 {
			estShardCap = 64
		}

		for w := 0; w < partWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for s := range shardCh {
					if mergeErr.Load() != nil || mergeFallback.Load() {
						return
					}
					dst := newBytesKeyTypedGroupTable(estShardCap, numSib)
					dstBytes := dst.approxBytes()
					if err := addMem(dstBytes); err != nil {
						mergeErr.CompareAndSwap(nil, &err)
						return
					}
					for _, wi := range activeWorkers {
						src := workerStates[wi].keys
						rm := remap[wi]
						for li, h := range src.keyHashes {
							if keyMergeShardIdx(h) != s {
								continue
							}
							var gi int
							if kb, isNull := src.keyBytes(li); isNull {
								gi, _ = dst.findOrInsertNull()
							} else {
								var fits bool
								gi, _, fits = dst.findOrInsertBytes(kb, h)
								if !fits {
									mergeFallback.Store(true)
									return
								}
							}
							rm[li] = int32(gi)
							if numSib > 0 {
								dBase := gi * numSib
								sBase := li * numSib
								for si, sp := range p.siblingAggs {
									safe, err := mergeTypedAgg(
										&dst.aggs[dBase+si],
										&src.aggs[sBase+si],
										sp.op,
										lockedSibKinds[si],
										&dst.aggStrArena,
										src.aggStrArena,
										sem,
										maxMem,
										&usedMem,
										&peakMem,
									)
									if err != nil {
										mergeErr.CompareAndSwap(nil, &err)
										return
									}
									if !safe {
										mergeFallback.Store(true)
										return
									}
								}
							}
							if len(dst.keyHashes)&255 == 0 {
								if nb := dst.approxBytes(); nb > dstBytes {
									if err := addMem(nb - dstBytes); err != nil {
										mergeErr.CompareAndSwap(nil, &err)
										return
									}
									dstBytes = nb
								}
							}
						}
					}
					if nb := dst.approxBytes(); nb > dstBytes {
						if err := addMem(nb - dstBytes); err != nil {
							mergeErr.CompareAndSwap(nil, &err)
							return
						}
					}
					shardTbls[s] = dst
				}
			}()
		}
		wg.Wait()
		if me := mergeErr.Load(); me != nil {
			return nil, true, *me
		}
		if mergeFallback.Load() {
			return nil, false, nil
		}

		// Compute global group offsets and finalize worker localGID -> globalGID remap.
		shardOffsets = make([]int, keyMergeShards+1)
		for s := 0; s < keyMergeShards; s++ {
			shardOffsets[s+1] = shardOffsets[s] + len(shardTbls[s].keyHashes)
		}
		totalGroups = shardOffsets[keyMergeShards]
		for _, wi := range activeWorkers {
			ws := workerStates[wi]
			rm := remap[wi]
			for li, h := range ws.keys.keyHashes {
				rm[li] += int32(shardOffsets[keyMergeShardIdx(h)])
			}
			srcAggStrCap := int64(cap(ws.keys.aggStrArena))
			ws.keys = nil
			usedMem.Add(-(ws.keysBytes + srcAggStrCap))
			ws.keysBytes = 0
		}
	}

	// Phase 2b: Parallel skew-proof distinct merge over canonical partitions.
	if err := addMem(int64(totalGroups) * 8); err != nil {
		return nil, true, err
	}
	globalDistinctCounts := make([]atomic.Int64, totalGroups)
	{
		var (
			wg       sync.WaitGroup
			mergeErr atomic.Pointer[error]
		)
		partCh := make(chan int, pairHashPartitions)
		for pi := 0; pi < pairHashPartitions; pi++ {
			partCh <- pi
		}
		close(partCh)

		for w := 0; w < partWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for pi := range partCh {
					if mergeErr.Load() != nil {
						return
					}
					// Collect workers with non-empty pairs in partition pi.
					var nonEmptyW []int
					maxPairs := 0
					totalPairs := 0
					for _, wi := range activeWorkers {
						ws := workerStates[wi]
						if ws.parts[pi] != nil {
							n := len(ws.parts[pi].pairs)
							if n > 0 {
								nonEmptyW = append(nonEmptyW, wi)
								totalPairs += n
								if n > maxPairs {
									maxPairs = n
								}
							} else {
								ws.parts[pi] = nil
								usedMem.Add(-ws.partMem[pi])
								ws.partMem[pi] = 0
							}
						}
					}
					if len(nonEmptyW) == 0 {
						continue
					}
					// Fast case: only 1 worker has pairs in partition pi (already unique!).
					if len(nonEmptyW) == 1 {
						wi := nonEmptyW[0]
						srcPairs := workerStates[wi].parts[pi].pairs
						localCnt := newInt32CountTable(min(len(srcPairs), 4096))
						if remap == nil {
							for _, kv := range srcPairs {
								localCnt.inc(int32(kv.k))
							}
						} else {
							rm := remap[wi]
							for _, kv := range srcPairs {
								localCnt.inc(rm[kv.k])
							}
						}
						workerStates[wi].parts[pi] = nil
						usedMem.Add(-workerStates[wi].partMem[pi])
						workerStates[wi].partMem[pi] = 0
						for i, ggid := range localCnt.keys {
							globalDistinctCounts[ggid].Add(localCnt.counts[i])
						}
						continue
					}

					// Multi-worker merge: deduplicate remapped (ggid, v) pairs with pre-sized set.
					initCap := pairHashCapForItems(totalPairs)
					if maxMem > 0 {
						maxCap := pairHashCapForItems(maxPairs)
						if initCap > maxCap {
							initCap = maxCap
						}
					}
					mergedSet := newPairHashSet(initCap)
					mergedMem := mergedSet.approxBytes()
					if err := addMem(mergedMem); err != nil {
						mergeErr.CompareAndSwap(nil, &err)
						return
					}
					for _, wi := range nonEmptyW {
						srcPairs := workerStates[wi].parts[pi].pairs
						rm := remap[wi]
						for _, kv := range srcPairs {
							ggid := int64(rm[kv.k])
							h := pairHash(ggid, kv.v)
							oldLimit := mergedSet.limit
							if mergedSet.insertWithHash(ggid, kv.v, h) && mergedSet.limit != oldLimit {
								if nb := mergedSet.approxBytes(); nb > mergedMem {
									if err := addMem(nb - mergedMem); err != nil {
										mergeErr.CompareAndSwap(nil, &err)
										return
									}
									mergedMem = nb
								}
							}
						}
						workerStates[wi].parts[pi] = nil
						usedMem.Add(-workerStates[wi].partMem[pi])
						workerStates[wi].partMem[pi] = 0
					}

					localCnt := newInt32CountTable(min(len(mergedSet.pairs), 4096))
					for _, kv := range mergedSet.pairs {
						localCnt.inc(int32(kv.k))
					}
					mergedSet = nil
					usedMem.Add(-mergedMem)
					for i, ggid := range localCnt.keys {
						globalDistinctCounts[ggid].Add(localCnt.counts[i])
					}
				}
			}()
		}
		wg.Wait()
		if me := mergeErr.Load(); me != nil {
			return nil, true, *me
		}
		if remap != nil {
			var remapBytes int64
			for _, wi := range activeWorkers {
				remapBytes += int64(len(remap[wi])) * 4
				remap[wi] = nil
			}
			usedMem.Add(-remapBytes)
			remap = nil
		}
	}

	isSingleStr := len(p.keySlots) == 1 && lockedKeyKinds[0] == collections.ProjectedColumnString
	findShard := func(idx int) (int, int) {
		lo, hi := 0, len(shardTbls)-1
		for lo < hi {
			mid := (lo + hi) / 2
			if idx >= shardOffsets[mid+1] {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo, idx - shardOffsets[lo]
	}

	fillGroupB := func(idx int, dst []Value, borrowed bool) {
		s, li := findShard(idx)
		tbl := shardTbls[s]
		kb, isNull := tbl.keyBytes(li)
		if isSingleStr {
			if isNull {
				dst[0] = NullValue()
			} else if borrowed {
				dst[0] = StringBytesValue(kb)
			} else {
				cp := make([]byte, len(kb))
				copy(cp, kb)
				dst[0] = StringBytesValue(cp)
			}
		} else {
			decodeMultiKeyValues(kb, dst[:numKeys], numKeys, borrowed)
		}
		dc := globalDistinctCounts[idx].Load()
		for _, ai := range p.distinctAggIdxs {
			dst[numKeys+ai] = Int64Value(dc)
		}
		if numSib > 0 {
			base := li * numSib
			for si, sp := range p.siblingAggs {
				dst[numKeys+sp.aggIdx] = finalizeTypedAggValue(&tbl.aggs[base+si], sp.op, lockedSibKinds[si], tbl.aggStrArena, sem, cp.opts.ExactIntSumString, borrowed)
			}
		}
	}

	stats.RowsExamined = totalScanned
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	stats.GroupsCreated = int64(totalGroups)
	stats.MemoryBytesUsed = peakMem.Load()

	rows, err := cp.finalizeTypedDistinctGroups(
		ctx,
		totalGroups,
		tupleCols,
		func(idx int, dst []Value) { fillGroupB(idx, dst, true) },
		func(idx int) []Value {
			row := make([]Value, tupleCols)
			fillGroupB(idx, row, false)
			return row
		},
		maxMem,
		stats,
	)
	return rows, true, err
}

const maxSafeFloatPartSum = math.MaxFloat64 / 2

type fastFloatAggAccum struct {
	count  int64
	sum    float64
	absSum float64
	ext    float64
	hasNaN bool
	seen   bool
}

func fastFloatSumSafe(acc *fastFloatAggAccum, existing float64, hasExisting bool) bool {
	if acc.count == 0 {
		return true
	}
	if math.IsInf(acc.absSum, 0) || math.IsNaN(acc.absSum) || acc.absSum > maxSafeFloatPartSum {
		return false
	}
	if math.IsInf(acc.sum, 0) || math.IsNaN(acc.sum) {
		return false
	}
	if hasExisting {
		if math.IsInf(existing, 0) || math.IsNaN(existing) {
			return false
		}
		absExisting := math.Abs(existing)
		if absExisting > maxSafeFloatPartSum || absExisting+acc.absSum > maxSafeFloatPartSum {
			return false
		}
	}
	return true
}

func fastFloatAggColumnsReady(batch *collections.ProjectedColumnBatch, aggs []fastIntAggSpec) bool {
	n := batch.Rows
	hasFloat := false
	for _, a := range aggs {
		if a.colSlot < 0 {
			continue
		}
		if a.colSlot >= len(batch.Columns) {
			return false
		}
		c := &batch.Columns[a.colSlot]
		if c.Kind == collections.ProjectedColumnFloat64 && len(c.Float64s) == n {
			hasFloat = true
			continue
		}
		return false
	}
	return hasFloat
}

func (a *fastFloatAggAccum) applyToArenaState(tbl *arenaGroupTable, st *aggState, op AggOp) error {
	if a.count == 0 {
		return nil
	}
	switch op {
	case AggCountStar, AggCount:
		st.count += a.count
	case AggSum, AggAvg:
		if !st.hasFloat() {
			if st.extraIdx >= 0 && tbl.aggExtras[st.extraIdx].sumBig != nil {
				sf, _ := new(big.Float).SetInt(tbl.aggExtras[st.extraIdx].sumBig).Float64()
				tbl.aggExtras[st.extraIdx].sumBig = nil
				st.setSumFloat(sf)
			} else {
				st.setSumFloat(float64(st.sumInt()))
			}
			st.setHasFloat()
		}
		st.setSumFloat(st.sumFloat() + a.sum)
		st.count += a.count
	case AggMin:
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		v := Float64Value(a.ext)
		if !st.hasVal() {
			extra.val = v
			st.setHasVal()
		} else if cmp, ok := CompareValues(v, extra.val, tbl.semantics); ok && cmp < 0 {
			extra.val = v
		}
		st.count += a.count
	case AggMax:
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		v := Float64Value(a.ext)
		if !st.hasVal() {
			extra.val = v
			st.setHasVal()
		} else if cmp, ok := CompareValues(v, extra.val, tbl.semantics); ok && cmp > 0 {
			extra.val = v
		}
		st.count += a.count
	}
	return nil
}

func updateFastFloatAggsRow(batch *collections.ProjectedColumnBatch, aggs []fastIntAggSpec, dst []fastFloatAggAccum, r int, sem NullSemantics) {
	for ai, a := range aggs {
		acc := &dst[ai]
		if a.op == AggCountStar {
			acc.count++
			continue
		}
		col := &batch.Columns[a.colSlot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			continue
		}
		v := col.Float64s[r]
		switch a.op {
		case AggCount:
			acc.count++
		case AggSum, AggAvg:
			if v == v || sem == NullSemanticsMongo {
				acc.sum += v
				acc.absSum += math.Abs(v)
				acc.count++
			}
		case AggMin:
			if acc.count == 0 {
				acc.ext = v
				acc.hasNaN = v != v
			} else if !acc.hasNaN && v == v {
				if v < acc.ext {
					acc.ext = v
				}
			} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
				acc.ext = v
				acc.hasNaN = v != v
			}
			acc.count++
		case AggMax:
			if acc.count == 0 {
				acc.ext = v
				acc.hasNaN = v != v
			} else if !acc.hasNaN && v == v {
				if v > acc.ext {
					acc.ext = v
				}
			} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
				acc.ext = v
				acc.hasNaN = v != v
			}
			acc.count++
		}
	}
}

func accumulateDictKeyFloatPart(
	batch *collections.ProjectedColumnBatch,
	keySlot int,
	aggs []fastIntAggSpec,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if !fastFloatAggColumnsReady(batch, aggs) {
		return false, nil
	}
	keyCol := &batch.Columns[keySlot]
	if filtered && len(matched) == 0 {
		return true, nil
	}
	dictLen := dictColumnLen(keyCol)
	numAggs := len(aggs)
	if dictLen == 0 || numAggs == 0 {
		return false, nil
	}
	if tbl.maxMemBytes > 0 && int64(dictLen)*(int64(numAggs)*32+1) > tbl.maxMemBytes/2 {
		return false, nil
	}
	codes := keyCol.DictCodes
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	sem := tbl.semantics

	if numAggs == 1 && !keyNullable && batch.Visible == nil {
		a0 := aggs[0]
		col := &batch.Columns[a0.colSlot]
		if col.Valid == nil && col.Missing == nil {
			vals := col.Float64s
			uDict := uint32(dictLen)
			partAggs := make([]fastFloatAggAccum, dictLen)
			switch a0.op {
			case AggCount:
				if filtered {
					for _, r := range matched {
						if c := uint32(codes[r]); c < uDict {
							partAggs[c].count++
							partAggs[c].seen = true
						}
					}
				} else {
					for _, c := range codes {
						if uc := uint32(c); uc < uDict {
							partAggs[uc].count++
							partAggs[uc].seen = true
						}
					}
				}
			case AggSum, AggAvg:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						acc.seen = true
						v := vals[r]
						if v == v || sem == NullSemanticsMongo {
							acc.sum += v
							acc.absSum += math.Abs(v)
							acc.count++
						}
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						acc.seen = true
						v := vals[r]
						if v == v || sem == NullSemanticsMongo {
							acc.sum += v
							acc.absSum += math.Abs(v)
							acc.count++
						}
					}
				}
			case AggMax:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v > acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v > acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				}
			case AggMin:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v < acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v < acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				}
			}
			if a0.op == AggSum || a0.op == AggAvg {
				hasExisting := len(tbl.entries) > 0
				for ci := range partAggs {
					if partAggs[ci].count == 0 {
						continue
					}
					var existing float64
					var found bool
					if hasExisting {
						scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
						if idx := tbl.findGroup(scratch.GroupKeys); idx >= 0 {
							existing = tbl.currentSumFloat(&tbl.aggs[idx])
							found = true
						}
					}
					if !fastFloatSumSafe(&partAggs[ci], existing, found) {
						return false, nil
					}
				}
			}
			for ci := range partAggs {
				if !partAggs[ci].seen && partAggs[ci].count == 0 {
					continue
				}
				scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
				entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
				if err != nil {
					return true, err
				}
				if err := partAggs[ci].applyToArenaState(tbl, &tbl.aggs[entryIdx], a0.op); err != nil {
					return true, err
				}
			}
			return true, nil
		}
	}

	active := make([]uint8, dictLen)
	partAggs := make([]fastFloatAggAccum, dictLen*numAggs)
	var hasNullKey bool
	var nullAggs []fastFloatAggAccum

	// Dense zero-closure hot path when group key, visibility, and all agg columns are non-null.
	allDenseCols := !keyNullable && batch.Visible == nil
	if allDenseCols {
		for _, a := range aggs {
			if a.colSlot >= 0 {
				col := &batch.Columns[a.colSlot]
				if col.Valid != nil || col.Missing != nil {
					allDenseCols = false
					break
				}
			}
		}
	}

	if allDenseCols {
		uDict := uint32(dictLen)
		if !filtered {
			for r, c := range codes {
				uc := uint32(c)
				if uc >= uDict {
					continue
				}
				active[uc] = 1
				dst := partAggs[int(uc)*numAggs:]
				for ai, a := range aggs {
					acc := &dst[ai]
					if a.op == AggCountStar {
						acc.count++
						acc.seen = true
						continue
					}
					v := batch.Columns[a.colSlot].Float64s[r]
					acc.seen = true
					switch a.op {
					case AggCount:
						acc.count++
					case AggSum, AggAvg:
						if v == v || sem == NullSemanticsMongo {
							acc.sum += v
							acc.absSum += math.Abs(v)
							acc.count++
						}
					case AggMin:
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v < acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					case AggMax:
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v > acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				}
			}
		} else {
			for _, r := range matched {
				uc := uint32(codes[r])
				if uc >= uDict {
					continue
				}
				active[uc] = 1
				dst := partAggs[int(uc)*numAggs:]
				for ai, a := range aggs {
					acc := &dst[ai]
					if a.op == AggCountStar {
						acc.count++
						acc.seen = true
						continue
					}
					v := batch.Columns[a.colSlot].Float64s[r]
					acc.seen = true
					switch a.op {
					case AggCount:
						acc.count++
					case AggSum, AggAvg:
						if v == v || sem == NullSemanticsMongo {
							acc.sum += v
							acc.absSum += math.Abs(v)
							acc.count++
						}
					case AggMin:
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v < acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					case AggMax:
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v > acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				}
			}
		}
	} else {
		updateRow := func(r int) {
			if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
				if !hasNullKey {
					hasNullKey = true
					nullAggs = make([]fastFloatAggAccum, numAggs)
				}
				updateFastFloatAggsRow(batch, aggs, nullAggs, r, sem)
				return
			}
			c := codes[r]
			if c < 0 || int(c) >= dictLen {
				return
			}
			ci := int(c)
			active[ci] = 1
			base := ci * numAggs
			updateFastFloatAggsRow(batch, aggs, partAggs[base:base+numAggs], r, sem)
		}

		if filtered {
			for _, r := range matched {
				updateRow(r)
			}
		} else {
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				updateRow(r)
			}
		}
	}

	hasSumAgg := false
	for _, a := range aggs {
		if a.op == AggSum || a.op == AggAvg {
			hasSumAgg = true
			break
		}
	}
	if hasSumAgg {
		hasExisting := len(tbl.entries) > 0
		for ci := 0; ci < dictLen; ci++ {
			if active[ci] == 0 {
				continue
			}
			existingIdx := -1
			if hasExisting {
				scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
				existingIdx = tbl.findGroup(scratch.GroupKeys)
			}
			base := ci * numAggs
			for ai, a := range aggs {
				if a.op != AggSum && a.op != AggAvg {
					continue
				}
				var existing float64
				if existingIdx >= 0 {
					existing = tbl.currentSumFloat(&tbl.aggs[existingIdx*numAggs+ai])
				}
				if !fastFloatSumSafe(&partAggs[base+ai], existing, existingIdx >= 0) {
					return false, nil
				}
			}
		}
		if hasNullKey {
			existingIdx := -1
			if hasExisting {
				scratch.GroupKeys[0] = NullValue()
				existingIdx = tbl.findGroup(scratch.GroupKeys)
			}
			for ai, a := range aggs {
				if a.op != AggSum && a.op != AggAvg {
					continue
				}
				var existing float64
				if existingIdx >= 0 {
					existing = tbl.currentSumFloat(&tbl.aggs[existingIdx*numAggs+ai])
				}
				if !fastFloatSumSafe(&nullAggs[ai], existing, existingIdx >= 0) {
					return false, nil
				}
			}
		}
	}

	for ci := 0; ci < dictLen; ci++ {
		if active[ci] == 0 {
			continue
		}
		scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		base := ci * numAggs
		dstBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := partAggs[base+ai].applyToArenaState(tbl, &tbl.aggs[dstBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		dstBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[dstBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}
