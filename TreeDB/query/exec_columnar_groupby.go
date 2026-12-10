package query

import (
	"context"
	"errors"
	"math"
	"math/big"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/collections"
)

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
	if keyCol.Kind != collections.ProjectedColumnString || keyCol.DictBytes == nil || len(keyCol.DictCodes) != batch.Rows {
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

	dictLen := len(keyCol.DictBytes)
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
			counts := make([]int64, dictLen)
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
				scratch.GroupKeys[0] = StringBytesValue(keyCol.DictBytes[ci])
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
			partAggs := make([]fastIntAggAccum, dictLen)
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
				scratch.GroupKeys[0] = StringBytesValue(keyCol.DictBytes[ci])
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
	partAggs := make([]fastIntAggAccum, dictLen*numAggs)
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
		scratch.GroupKeys[0] = StringBytesValue(keyCol.DictBytes[ci])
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
	}
}

func (t *int64TagGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(len(t.keys))*8 + int64(len(t.aggs))*32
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
}

func (t *int64TagGroupTable) findOrInsert(k int64) int {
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
				t.aggs = append(t.aggs, fastIntAggAccum{})
			}
			return idx
		}
		if tg == tag {
			idx := int(t.slotIdx[pos])
			if t.keys[idx] == k {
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
	local := newInt64TagGroupTable(256, numAggs)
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

type pairHashKV struct {
	k int64
	v int64
}

// pairHashSet is an exact open-addressed set of (k, v) int64 pairs using a
// 1-byte fingerprint tag array for L1/L2 cache efficiency.
type pairHashSet struct {
	tags    []uint8
	slotIdx []int32
	pairs   []pairHashKV
}

func newPairHashSet(initCap int) *pairHashSet {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &pairHashSet{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
	}
}

func (s *pairHashSet) grow() {
	newCap := len(s.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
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
	s.tags = newTags
	s.slotIdx = newSlot
}

func (s *pairHashSet) insertWithHash(k, v int64, h uint64) bool {
	if (len(s.pairs)+1)*10 >= len(s.tags)*7 {
		s.grow()
	}
	tag := uint8(h>>56) | 1
	mask := uint64(len(s.tags) - 1)
	pos := h & mask
	for {
		tg := s.tags[pos]
		if tg == 0 {
			idx := len(s.pairs)
			s.tags[pos] = tag
			s.slotIdx[pos] = int32(idx)
			s.pairs = append(s.pairs, pairHashKV{k: k, v: v})
			return true
		}
		if tg == tag {
			p := s.pairs[s.slotIdx[pos]]
			if p.k == k && p.v == v {
				return false
			}
		}
		pos = (pos + 1) & mask
	}
}

// pairHashPlan describes a GROUP BY <int64_key> query whose aggregates are
// exclusively COUNT(DISTINCT <int64_val>) (for one distinct value column) and
// optionally COUNT(*).
type pairHashPlan struct {
	keySlot          int
	valSlot          int
	countStarAggIdxs []int
	distinctAggIdxs  []int
}

func (cp *CompiledPlan) compilePairHashCountDistinct() (pairHashPlan, bool) {
	if len(cp.groupKeys) != 1 || len(cp.preProject) != 0 || len(cp.groupAggs) == 0 {
		return pairHashPlan{}, false
	}
	ke := cp.groupKeys[0].expr
	if ke == nil || ke.kind != ExprFieldRef || ke.slotIdx < 0 || len(ke.subPath) != 0 {
		return pairHashPlan{}, false
	}
	p := pairHashPlan{keySlot: ke.slotIdx, valSlot: -1}
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			p.countStarAggIdxs = append(p.countStarAggIdxs, i)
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

// execColumnarPairHashCountDistinct executes a skew-resistant pair-hash
// partitioned COUNT(DISTINCT v) GROUP BY k over typedcolumn parts.
// Returns (rows, true, nil) on success, or (nil, false, nil) to fall back to
// the general columnar group-by path when column types/nullability don't match.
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

	type workerPairState struct {
		parts  [pairHashPartitions]*pairHashSet
		counts map[int64]int64
	}
	workerStates := make([]*workerPairState, workers)
	var (
		scanCount   atomic.Int64
		usedMem     atomic.Int64
		fallbackHit bool
		fallbackMu  sync.Mutex
	)
	const pairEntryBytes = 24 // 16B pairHashKV + ~8B table/tag overhead

	_, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:        workers,
		ZonePredicates: zonePreds,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if p.keySlot >= len(batch.Columns) || p.valSlot >= len(batch.Columns) {
			fallbackMu.Lock()
			fallbackHit = true
			fallbackMu.Unlock()
			return errUnnestEarlyStop
		}
		kCol := &batch.Columns[p.keySlot]
		vCol := &batch.Columns[p.valSlot]
		if kCol.Valid != nil || kCol.Missing != nil || vCol.Valid != nil || vCol.Missing != nil ||
			kCol.Kind != collections.ProjectedColumnInt64 || vCol.Kind != collections.ProjectedColumnInt64 ||
			len(kCol.Int64s) != batch.Rows || len(vCol.Int64s) != batch.Rows {
			fallbackMu.Lock()
			fallbackHit = true
			fallbackMu.Unlock()
			return errUnnestEarlyStop
		}

		var matched []int
		if hasFastFilter {
			var selRows []int
			var lutScratch []uint8
			var ok bool
			matched, ok = evalColumnarFastFilterMask(batch, fastFilter, selRows, &lutScratch, cp.opts.NullSemantics)
			if !ok {
				fallbackMu.Lock()
				fallbackHit = true
				fallbackMu.Unlock()
				return errUnnestEarlyStop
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

		if hasFastFilter && len(matched) == 0 {
			return nil
		}

		ws := workerStates[workerID]
		if ws == nil {
			initBytes := int64(pairHashPartitions) * 64 * 5
			if maxMem > 0 && usedMem.Add(initBytes) > maxMem {
				return ErrMemoryLimitExceeded
			}
			ws = &workerPairState{}
			for pi := 0; pi < pairHashPartitions; pi++ {
				ws.parts[pi] = newPairHashSet(64)
			}
			if len(p.countStarAggIdxs) > 0 {
				ws.counts = make(map[int64]int64, 64)
			}
			workerStates[workerID] = ws
		}

		ks := kCol.Int64s
		vs := vCol.Int64s
		needCountStar := len(p.countStarAggIdxs) > 0
		var newPairs int64

		insertRow := func(r int) {
			k := ks[r]
			v := vs[r]
			if needCountStar {
				ws.counts[k]++
			}
			h := pairHash(k, v)
			if ws.parts[h&(pairHashPartitions-1)].insertWithHash(k, v, h) {
				newPairs++
			}
		}

		if hasFastFilter {
			for i, r := range matched {
				insertRow(r)
				if i&1023 == 1023 && maxMem > 0 && newPairs > 0 {
					if usedMem.Add(newPairs*pairEntryBytes) > maxMem {
						return ErrMemoryLimitExceeded
					}
					newPairs = 0
				}
			}
		} else {
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				insertRow(r)
				if r&1023 == 1023 && maxMem > 0 && newPairs > 0 {
					if usedMem.Add(newPairs*pairEntryBytes) > maxMem {
						return ErrMemoryLimitExceeded
					}
					newPairs = 0
				}
			}
		}
		if maxMem > 0 && newPairs > 0 {
			if usedMem.Add(newPairs*pairEntryBytes) > maxMem {
				return ErrMemoryLimitExceeded
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, errUnnestEarlyStop) {
		return nil, true, err
	}
	if fallbackHit {
		return nil, false, nil
	}

	// Parallel skew-proof partition merge: each of the P disjoint partitions is
	// deduplicated independently and tallies distinct counts per group key k.
	partCounts := make([]map[int64]int64, pairHashPartitions)
	var (
		wg       sync.WaitGroup
		mergeErr atomic.Pointer[error]
	)
	partWorkers := workers
	if partWorkers > pairHashPartitions {
		partWorkers = pairHashPartitions
	}
	if partWorkers < 1 {
		partWorkers = 1
	}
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
				var mergedSet *pairHashSet
				for _, ws := range workerStates {
					if ws == nil || ws.parts[pi] == nil || len(ws.parts[pi].pairs) == 0 {
						continue
					}
					if mergedSet == nil {
						mergedSet = ws.parts[pi]
						ws.parts[pi] = nil
						continue
					}
					srcPairs := ws.parts[pi].pairs
					var added int64
					for i, kv := range srcPairs {
						h := pairHash(kv.k, kv.v)
						if mergedSet.insertWithHash(kv.k, kv.v, h) {
							added++
							if i&1023 == 1023 && maxMem > 0 {
								if usedMem.Add(added*pairEntryBytes) > maxMem {
									e := ErrMemoryLimitExceeded
									mergeErr.CompareAndSwap(nil, &e)
									return
								}
								added = 0
							}
						}
					}
					if maxMem > 0 && added > 0 {
						if usedMem.Add(added*pairEntryBytes) > maxMem {
							e := ErrMemoryLimitExceeded
							mergeErr.CompareAndSwap(nil, &e)
							return
						}
					}
					// Release source partition and reclaim its accounted bytes.
					released := int64(len(srcPairs)) * pairEntryBytes
					ws.parts[pi] = nil
					usedMem.Add(-released)
				}
				if mergedSet == nil || len(mergedSet.pairs) == 0 {
					continue
				}
				kc := make(map[int64]int64, 64)
				for _, kv := range mergedSet.pairs {
					kc[kv.k]++
				}
				// Reclaim mergedSet bytes once collapsed into per-key counts.
				usedMem.Add(-int64(len(mergedSet.pairs)) * pairEntryBytes)
				if maxMem > 0 && usedMem.Add(int64(len(kc))*16) > maxMem {
					e := ErrMemoryLimitExceeded
					mergeErr.CompareAndSwap(nil, &e)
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

	// Combine partition distinct counts (and optional COUNT(*)) into final arenaGroupTable.
	distinctTotal := make(map[int64]int64, 128)
	for _, kc := range partCounts {
		for k, c := range kc {
			distinctTotal[k] += c
		}
	}
	var starTotal map[int64]int64
	if len(p.countStarAggIdxs) > 0 {
		starTotal = make(map[int64]int64, len(distinctTotal))
		for _, ws := range workerStates {
			if ws == nil {
				continue
			}
			for k, c := range ws.counts {
				starTotal[k] += c
			}
		}
	}

	scratch := AcquireExecutorScratch(maxMem)
	defer scratch.Release()
	if cap(scratch.GroupKeys) < 1 {
		scratch.GroupKeys = make([]Value, 1)
	} else {
		scratch.GroupKeys = scratch.GroupKeys[:1]
	}
	finalTbl, err := newArenaGroupTable(1, cp.groupAggs, cp.opts.NullSemantics, &scratch.Bytes, &scratch.Values, maxMem, &usedMem)
	if err != nil {
		return nil, true, err
	}
	finalTbl.exactIntSumString = cp.opts.ExactIntSumString
	numAggs := len(cp.groupAggs)
	for k, dc := range distinctTotal {
		scratch.GroupKeys[0] = Int64Value(k)
		entryIdx, err := finalTbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return nil, true, err
		}
		base := entryIdx * numAggs
		for _, ai := range p.distinctAggIdxs {
			finalTbl.aggs[base+ai].count = dc
		}
		if starTotal != nil {
			sc := starTotal[k]
			for _, ai := range p.countStarAggIdxs {
				finalTbl.aggs[base+ai].count = sc
			}
		}
	}

	totalScanned := scanCount.Load()
	if maxScan > 0 && totalScanned > maxScan {
		return nil, true, ErrScanLimitExceeded
	}
	stats.RowsExamined = totalScanned
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.GroupsCreated = int64(len(finalTbl.entries))
	stats.MemoryBytesUsed = finalTbl.memoryUsed()
	rows, err := cp.finalizeGroupedTable(ctx, finalTbl, stats)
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
	dictLen := len(keyCol.DictBytes)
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
						scratch.GroupKeys[0] = StringBytesValue(keyCol.DictBytes[ci])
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
				scratch.GroupKeys[0] = StringBytesValue(keyCol.DictBytes[ci])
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
				scratch.GroupKeys[0] = StringBytesValue(keyCol.DictBytes[ci])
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
		scratch.GroupKeys[0] = StringBytesValue(keyCol.DictBytes[ci])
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
