package main

import (
	"fmt"
	"math"
	"math/bits"
	"math/rand"
	"sort"
	"strings"
	"time"
)

type keyInterval struct {
	lo uint64
	hi uint64 // exclusive
}

type sparseKeyDomain struct {
	base    uint64
	span    uint64
	bits    []uint64
	liveIDs []uint64
	rawIDs  []uint64 // unique IDs ever inserted into this sparse domain
}

func (d *sparseKeyDomain) contains(id uint64) bool {
	if id < d.base || id >= d.base+d.span {
		return false
	}
	off := id - d.base
	return (d.bits[off>>6] & (1 << (off & 63))) != 0
}

func (d *sparseKeyDomain) set(id uint64) {
	if id < d.base || id >= d.base+d.span {
		return
	}
	off := id - d.base
	mask := uint64(1) << (off & 63)
	if (d.bits[off>>6] & mask) == 0 {
		d.bits[off>>6] |= mask
		d.rawIDs = append(d.rawIDs, id)
	}
}

func (d *sparseKeyDomain) clear(id uint64) {
	if id < d.base || id >= d.base+d.span {
		return
	}
	off := id - d.base
	d.bits[off>>6] &^= uint64(1) << (off & 63)
}

// readKeyOracle tracks the exact live uint64 key IDs populated by preceding
// write/delete phases deterministically from cfg.SeedUsed and generates both
// guaranteed-live hit keys and realistic in-distribution miss keys across all
// benchKeyShape encodings.
type readKeyOracle struct {
	shape benchKeyShape
	keys  int
	seed  int64

	intervals     []keyInterval
	sparseDomains []sparseKeyDomain

	deletedBits  []uint64
	deletedLimit uint64
	hasDeletes   bool

	unpopulatedBase uint64

	dirty              bool
	intervalLiveCounts []uint64
	totalLive          uint64
}

func newReadKeyOracle(shape benchKeyShape, keys int, seed int64) *readKeyOracle {
	return &readKeyOracle{
		shape: shape,
		keys:  keys,
		seed:  seed,
		dirty: true,
	}
}

func (o *readKeyOracle) bumpUnpopulatedBase(hi uint64) {
	if hi > o.unpopulatedBase {
		o.unpopulatedBase = hi
	}
}

func (o *readKeyOracle) ensureDeletedBits(limit uint64) {
	if limit <= o.deletedLimit {
		return
	}
	words := int((limit + 63) / 64)
	if len(o.deletedBits) < words {
		grown := make([]uint64, words)
		copy(grown, o.deletedBits)
		o.deletedBits = grown
	}
	o.deletedLimit = limit
}

func (o *readKeyOracle) isDeleted(id uint64) bool {
	if !o.hasDeletes || id >= o.deletedLimit {
		return false
	}
	return (o.deletedBits[id>>6] & (1 << (id & 63))) != 0
}

func (o *readKeyOracle) clearDeletedRange(lo, hi uint64) {
	if !o.hasDeletes || lo >= o.deletedLimit || lo >= hi {
		return
	}
	if hi > o.deletedLimit {
		hi = o.deletedLimit
	}
	for id := lo; id < hi; id++ {
		o.deletedBits[id>>6] &^= uint64(1) << (id & 63)
	}
}

func (o *readKeyOracle) clearDeletedID(id uint64) {
	if !o.hasDeletes || id >= o.deletedLimit {
		return
	}
	o.deletedBits[id>>6] &^= uint64(1) << (id & 63)
}

func (o *readKeyOracle) markDeletedID(id uint64) {
	o.ensureDeletedBits(id + 1)
	o.deletedBits[id>>6] |= uint64(1) << (id & 63)
	o.hasDeletes = true
	for i := range o.sparseDomains {
		o.sparseDomains[i].clear(id)
	}
}

func (o *readKeyOracle) addInterval(lo, hi uint64) {
	if hi <= lo {
		return
	}
	o.clearDeletedRange(lo, hi)
	o.intervals = append(o.intervals, keyInterval{lo: lo, hi: hi})
	sort.Slice(o.intervals, func(i, j int) bool {
		if o.intervals[i].lo != o.intervals[j].lo {
			return o.intervals[i].lo < o.intervals[j].lo
		}
		return o.intervals[i].hi < o.intervals[j].hi
	})
	merged := o.intervals[:0]
	for _, iv := range o.intervals {
		if len(merged) == 0 || iv.lo > merged[len(merged)-1].hi {
			merged = append(merged, iv)
		} else if iv.hi > merged[len(merged)-1].hi {
			merged[len(merged)-1].hi = iv.hi
		}
	}
	o.intervals = merged
	o.bumpUnpopulatedBase(hi)
	o.dirty = true
}

func (o *readKeyOracle) findOrCreateSparseDomain(base, span uint64) *sparseKeyDomain {
	for i := range o.sparseDomains {
		if o.sparseDomains[i].base == base && o.sparseDomains[i].span == span {
			return &o.sparseDomains[i]
		}
	}
	words := int((span + 63) / 64)
	o.sparseDomains = append(o.sparseDomains, sparseKeyDomain{
		base: base,
		span: span,
		bits: make([]uint64, words),
	})
	o.bumpUnpopulatedBase(base + span)
	return &o.sparseDomains[len(o.sparseDomains)-1]
}

func (o *readKeyOracle) addSparseRandom(phase string, base, span uint64, draws int) {
	if span == 0 || draws <= 0 {
		return
	}
	d := o.findOrCreateSparseDomain(base, span)
	rng := rand.New(rand.NewSource(testSeed(o.seed, phase)))
	spanInt := int(span)
	for i := 0; i < draws; i++ {
		id := base + uint64(rng.Intn(spanInt))
		o.clearDeletedID(id)
		d.set(id)
	}
	o.dirty = true
}

func (o *readKeyOracle) addSparseRandomParallel(base, span uint64, total, workers int) {
	if span == 0 || total <= 0 {
		return
	}
	d := o.findOrCreateSparseDomain(base, span)
	spanInt := int(span)
	if workers <= 1 {
		rng := rand.New(rand.NewSource(o.seed))
		for i := 0; i < total; i++ {
			id := base + uint64(rng.Intn(spanInt))
			o.clearDeletedID(id)
			d.set(id)
		}
		o.dirty = true
		return
	}
	perWorker := total / workers
	rem := total % workers
	for w := 0; w < workers; w++ {
		n := perWorker
		if w < rem {
			n++
		}
		rngW := rand.New(rand.NewSource(o.seed + int64(w)))
		for i := 0; i < n; i++ {
			id := base + uint64(rngW.Intn(spanInt))
			o.clearDeletedID(id)
			d.set(id)
		}
	}
	o.dirty = true
}

func (o *readKeyOracle) recordRandomDeletes(phase string, limit uint64, draws int) {
	if limit == 0 || draws <= 0 {
		return
	}
	o.ensureDeletedBits(limit)
	rng := rand.New(rand.NewSource(testSeed(o.seed, phase)))
	limitInt := int(limit)
	for i := 0; i < draws; i++ {
		id := uint64(rng.Intn(limitInt))
		o.markDeletedID(id)
	}
	o.dirty = true
}

func (o *readKeyOracle) recordDeleteRange(lo, hi uint64) {
	if hi <= lo {
		return
	}
	o.ensureDeletedBits(hi)
	for id := lo; id < hi; id++ {
		o.markDeletedID(id)
	}
	o.dirty = true
}

func (o *readKeyOracle) inIntervals(id uint64) bool {
	for _, iv := range o.intervals {
		if id < iv.lo {
			return false
		}
		if id < iv.hi {
			return true
		}
	}
	return false
}

func (o *readKeyOracle) isLive(id uint64) bool {
	if o.isDeleted(id) {
		return false
	}
	if o.inIntervals(id) {
		return true
	}
	for i := range o.sparseDomains {
		if o.sparseDomains[i].contains(id) {
			return true
		}
	}
	return false
}

func (o *readKeyOracle) countDeletedInRange(lo, hi uint64) uint64 {
	if !o.hasDeletes || lo >= o.deletedLimit || lo >= hi {
		return 0
	}
	if hi > o.deletedLimit {
		hi = o.deletedLimit
	}
	var count uint64
	startWord := lo >> 6
	endWord := (hi - 1) >> 6
	if startWord == endWord {
		width := hi - lo
		var mask uint64
		if width == 64 {
			mask = ^uint64(0)
		} else {
			mask = ((uint64(1) << width) - 1) << (lo & 63)
		}
		return uint64(bits.OnesCount64(o.deletedBits[startWord] & mask))
	}
	firstMask := ^uint64(0) << (lo & 63)
	count += uint64(bits.OnesCount64(o.deletedBits[startWord] & firstMask))
	for w := startWord + 1; w < endWord; w++ {
		count += uint64(bits.OnesCount64(o.deletedBits[w]))
	}
	endBits := hi & 63
	var lastMask uint64
	if endBits == 0 {
		lastMask = ^uint64(0)
	} else {
		lastMask = (uint64(1) << endBits) - 1
	}
	count += uint64(bits.OnesCount64(o.deletedBits[endWord] & lastMask))
	return count
}

func (o *readKeyOracle) ensurePrepared() {
	if !o.dirty {
		return
	}
	o.intervalLiveCounts = make([]uint64, len(o.intervals))
	var total uint64
	for i, iv := range o.intervals {
		del := o.countDeletedInRange(iv.lo, iv.hi)
		live := (iv.hi - iv.lo) - del
		o.intervalLiveCounts[i] = live
		total += live
	}
	for i := range o.sparseDomains {
		d := &o.sparseDomains[i]
		d.liveIDs = d.liveIDs[:0]
		for _, id := range d.rawIDs {
			if o.isDeleted(id) || o.inIntervals(id) {
				continue
			}
			if !d.contains(id) {
				continue
			}
			// Avoid double-counting across multiple sparse domains.
			dupEarlier := false
			for j := 0; j < i; j++ {
				if o.sparseDomains[j].contains(id) {
					dupEarlier = true
					break
				}
			}
			if dupEarlier {
				continue
			}
			d.liveIDs = append(d.liveIDs, id)
		}
		total += uint64(len(d.liveIDs))
	}
	o.totalLive = total
	o.dirty = false
}

func (o *readKeyOracle) liveCount() uint64 {
	o.ensurePrepared()
	return o.totalLive
}

func (o *readKeyOracle) hitID(rng *rand.Rand) (uint64, bool) {
	o.ensurePrepared()
	if o.totalLive == 0 {
		return 0, false
	}
	pick := uint64(rng.Int63n(int64(o.totalLive)))
	for i, iv := range o.intervals {
		live := o.intervalLiveCounts[i]
		if pick < live {
			span := iv.hi - iv.lo
			if live == span {
				return iv.lo + pick, true
			}
			// Rejection-sample within the interval, then fall back to linear scan
			// from a random offset so we never spin even when heavily deleted.
			for tries := 0; tries < 32; tries++ {
				cand := iv.lo + uint64(rng.Int63n(int64(span)))
				if !o.isDeleted(cand) {
					return cand, true
				}
			}
			start := iv.lo + uint64(rng.Int63n(int64(span)))
			for off := uint64(0); off < span; off++ {
				cand := iv.lo + ((start - iv.lo + off) % span)
				if !o.isDeleted(cand) {
					return cand, true
				}
			}
			return iv.lo, true
		}
		pick -= live
	}
	for i := range o.sparseDomains {
		ids := o.sparseDomains[i].liveIDs
		if pick < uint64(len(ids)) {
			return ids[pick], true
		}
		pick -= uint64(len(ids))
	}
	return 0, false
}

func (o *readKeyOracle) hitKey(dst []byte, rng *rand.Rand) ([]byte, bool) {
	id, ok := o.hitID(rng)
	if !ok {
		return nil, false
	}
	return o.shape.appendEncode(dst, id), true
}

func (o *readKeyOracle) missKey(dst []byte, rng *rand.Rand) []byte {
	o.ensurePrepared()
	// 1. Prefer unpopulated interior IDs in a sparse random domain (works across
	//    all 5 benchKeyShapes and hits real interior B+Tree leaves).
	if len(o.sparseDomains) > 0 {
		d := &o.sparseDomains[len(o.sparseDomains)-1]
		if d.span > 0 {
			spanInt := int64(d.span)
			for tries := 0; tries < 64; tries++ {
				cand := d.base + uint64(rng.Int63n(spanInt))
				if !o.isLive(cand) {
					return o.shape.appendEncode(dst, cand)
				}
			}
		}
	}

	// 2. When only dense sequential intervals exist, for ASCII/variable-length
	//    key shapes append '!' (0x21) to a uniformly sampled live key so the miss
	//    sorts strictly between encodeKey(liveID) and encodeKey(liveID+1),
	//    traversing into a random live outer leaf before missing.
	if o.totalLive > 0 {
		switch o.shape {
		case benchKeyShapeVarlenMixed, benchKeyShapeVarlenWide, benchKeyShapeHex32:
			if liveID, ok := o.hitID(rng); ok {
				out := o.shape.appendEncode(dst, liveID)
				return append(out, '!')
			}
		}
	}

	// 3. Fallback for dense fixed 8-byte binary shapes (be8, be8_prefix4) or
	//    empty DB: draw uniformly from an adjacent unpopulated integer domain.
	span := uint64(o.keys)
	if span == 0 {
		span = 1
	}
	base := o.unpopulatedBase
	maxKey := o.shape.maxKey()
	if base > maxKey {
		base = 0
	}
	if maxKey-base < span {
		if maxKey >= span {
			base = maxKey - span
		} else {
			base = 0
			span = maxKey + 1
		}
	}
	for tries := 0; tries < 64; tries++ {
		cand := base + uint64(rng.Int63n(int64(span)))
		if !o.isLive(cand) {
			return o.shape.appendEncode(dst, cand)
		}
	}
	return o.shape.appendEncode(dst, base)
}

// benchKeyspacePlan defines deterministic, non-overlapping default key ranges
// for write phases unless -allow-cross-phase-overlap is explicitly enabled.
type benchKeyspacePlan struct {
	SeqWriteBase    uint64
	SeqWriteEnd     uint64
	BatchWriteBase  uint64
	BatchWriteEnd   uint64
	BatchRandomBase uint64
	BatchRandomSpan uint64
	RandomWriteBase uint64
	RandomWriteSpan uint64
	WarmupBase      uint64
}

func planBenchKeyspaces(keys int, allowCrossPhaseOverlap bool) benchKeyspacePlan {
	n := uint64(keys)
	if allowCrossPhaseOverlap {
		return benchKeyspacePlan{
			SeqWriteBase:    0,
			SeqWriteEnd:     n,
			BatchWriteBase:  n,
			BatchWriteEnd:   n * 2,
			BatchRandomBase: 0,
			BatchRandomSpan: n * 10,
			RandomWriteBase: 0,
			RandomWriteSpan: n * 10,
			WarmupBase:      n * 2,
		}
	}
	return benchKeyspacePlan{
		SeqWriteBase:    0,
		SeqWriteEnd:     n,
		BatchWriteBase:  n,
		BatchWriteEnd:   n * 2,
		BatchRandomBase: n * 2,
		BatchRandomSpan: n * 10,
		RandomWriteBase: 0,
		RandomWriteSpan: n * 10,
		WarmupBase:      n * 12,
	}
}

func formatKeyspacePlanBanner(plan benchKeyspacePlan, tests []string, keys int, allowOverlap bool) string {
	var parts []string
	hasAll := contains(tests, "all")
	add := func(name string, lo, hi uint64) {
		parts = append(parts, fmt.Sprintf("%s=[%d,%d)", name, lo, hi))
	}
	if hasAll || contains(tests, "sequential_write") {
		add("sequential_write", plan.SeqWriteBase, plan.SeqWriteEnd)
	}
	if hasAll || contains(tests, "batch_small_seq") {
		add("batch_small_seq", plan.SeqWriteBase, plan.SeqWriteEnd)
	}
	if hasAll || contains(tests, "batch_write") {
		add("batch_write", plan.BatchWriteBase, plan.BatchWriteEnd)
	}
	if hasAll || contains(tests, "batch_write_steady") {
		add("batch_write_steady", plan.BatchWriteBase, plan.BatchWriteEnd)
	}
	if hasAll || contains(tests, "batch_random") {
		add("batch_random", plan.BatchRandomBase, plan.BatchRandomBase+plan.BatchRandomSpan)
	}
	if hasAll || contains(tests, "random_write") || contains(tests, "random_write_parallel") {
		add("random_write", plan.RandomWriteBase, plan.RandomWriteBase+plan.RandomWriteSpan)
	}
	if len(parts) == 0 {
		add("preload", 0, uint64(keys))
	}
	mode := "disjoint"
	if allowOverlap {
		mode = "overlap-allowed"
	}
	return fmt.Sprintf("%s (%s)", strings.Join(parts, " "), mode)
}

type readHitReport struct {
	TargetHitRate  float64 `json:"target_hit_rate"`
	Hits           uint64  `json:"hits"`
	Misses         uint64  `json:"misses"`
	HitRate        float64 `json:"hit_rate"`
	ObservedHitPct float64 `json:"observed_hit_pct"`
}

func makeReadHitReport(target float64, hits, misses uint64) readHitReport {
	total := hits + misses
	rate := 0.0
	if total > 0 {
		rate = float64(hits) / float64(total)
	}
	return readHitReport{
		TargetHitRate:  target,
		Hits:           hits,
		Misses:         misses,
		HitRate:        rate,
		ObservedHitPct: rate * 100.0,
	}
}

func resolveReadHitRate(cfg BenchConfig, testName string) (float64, error) {
	switch testName {
	case "random_read_mixed":
		return 0.50, nil
	case "random_read_low_hit":
		return 0.10, nil
	case "random_read_miss":
		return 0.00, nil
	default:
		if cfg.ReadHitRateSet {
			if math.IsNaN(cfg.ReadHitRate) || cfg.ReadHitRate < 0.0 || cfg.ReadHitRate > 1.0 {
				return 0, fmt.Errorf("invalid -read-hit-rate=%v (expected -1 or value in [0.0, 1.0])", cfg.ReadHitRate)
			}
			return cfg.ReadHitRate, nil
		}
		if cfg.ReadHitRate < 0 && cfg.ReadHitRate != -1 {
			return 0, fmt.Errorf("invalid -read-hit-rate=%v (expected -1 or value in [0.0, 1.0])", cfg.ReadHitRate)
		}
		if cfg.ReadHitRate > 1.0 || math.IsNaN(cfg.ReadHitRate) {
			return 0, fmt.Errorf("invalid -read-hit-rate=%v (expected -1 or value in [0.0, 1.0])", cfg.ReadHitRate)
		}
		if cfg.ReadHitRate > 0 {
			return cfg.ReadHitRate, nil
		}
		return 1.0, nil
	}
}

func isReadNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not found") || strings.Contains(msg, "notfound")
}

func renderReadHitReportsString(instances []*DBInstance, testOrder []string, displayNames map[string]string, reports map[string]map[string]readHitReport) string {
	if len(reports) == 0 {
		return ""
	}
	var sb strings.Builder
	hasRows := false
	for _, testName := range testOrder {
		perDB, ok := reports[testName]
		if !ok || len(perDB) == 0 {
			continue
		}
		label := displayNames[testName]
		if label == "" {
			label = testName
		}
		for _, inst := range instances {
			dbName := inst.Wrapper.Name()
			rep, ok := perDB[dbName]
			if !ok {
				continue
			}
			if !hasRows {
				sb.WriteString(fmt.Sprintf("%-42s %-28s %8s %10s %10s %10s\n",
					"Test", "DB", "Target", "Hits", "Misses", "Hit Rate"))
				hasRows = true
			}
			sb.WriteString(fmt.Sprintf("%-42s %-28s %7.2f%% %10d %10d %9.2f%%\n",
				label, dbName, rep.TargetHitRate*100.0, rep.Hits, rep.Misses, rep.ObservedHitPct))
		}
	}
	return sb.String()
}

func effectivePrefixScanFloor(cfg BenchConfig) (minQueries int, minDuration time.Duration) {
	minQueries = cfg.RangeQueries
	if !cfg.RangeQueriesExplicit && cfg.Keys >= 100_000 {
		if minQueries < 2000 {
			minQueries = 2000
		}
		minDuration = 200 * time.Millisecond
	}
	return minQueries, minDuration
}
