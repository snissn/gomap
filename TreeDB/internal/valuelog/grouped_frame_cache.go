package valuelog

import (
	"math"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/limits"
	"github.com/snissn/gomap/TreeDB/page"
	templ "github.com/snissn/gomap/TreeDB/template"
)

const (
	groupedFrameCacheMaxShards  = 512
	groupedFrameCacheHitStripes = 16
)

type groupedFrameCacheHitStripe struct {
	hits   atomic.Uint64
	misses atomic.Uint64
	_      [48]byte // pad to 64-byte cache line
}

// GroupedFrameCacheStats captures decoded grouped-frame cache behavior.
// RetainedBytes is the currently retained decoded-raw bytes; BudgetBytes is the
// configured manager/file budget (0 means no byte budget beyond entry limits).
type GroupedFrameCacheStats struct {
	Hits              uint64
	Misses            uint64
	Stores            uint64
	Evictions         uint64
	Releases          uint64
	RetainedBytes     uint64
	BudgetBytes       uint64
	SkippedDisabled   uint64
	SkippedOversize   uint64
	SkippedBudget     uint64
	SkippedContention uint64
	Entries           int
	Capacity          int
	AllocatedShards   int
	AllocatedSlots    int
}

type groupedFrameCacheBudget struct {
	limit    atomic.Int64
	retained atomic.Int64
	evict    func(exclude *groupedFrameCache, need int) bool
}

func newGroupedFrameCacheBudget(limit int64) *groupedFrameCacheBudget {
	return newGroupedFrameCacheBudgetWithEvict(limit, nil)
}

func newGroupedFrameCacheBudgetWithEvict(limit int64, evict func(exclude *groupedFrameCache, need int) bool) *groupedFrameCacheBudget {
	b := &groupedFrameCacheBudget{evict: evict}
	b.setLimit(limit)
	return b
}

func (b *groupedFrameCacheBudget) setLimit(limit int64) {
	if b == nil {
		return
	}
	if limit < 0 {
		limit = 0
	}
	b.limit.Store(limit)
}

func (b *groupedFrameCacheBudget) reserve(n int) bool {
	if b == nil || n <= 0 {
		return true
	}
	limit := b.limit.Load()
	if limit <= 0 {
		b.retained.Add(int64(n))
		return true
	}
	want := int64(n)
	for {
		cur := b.retained.Load()
		if cur > limit-want {
			return false
		}
		if b.retained.CompareAndSwap(cur, cur+want) {
			return true
		}
	}
}

func (b *groupedFrameCacheBudget) release(n int) {
	if b == nil || n <= 0 {
		return
	}
	b.retained.Add(-int64(n))
}

func (b *groupedFrameCacheBudget) retainedBytes() uint64 {
	if b == nil {
		return 0
	}
	v := b.retained.Load()
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func (b *groupedFrameCacheBudget) budgetBytes() uint64 {
	if b == nil {
		return 0
	}
	v := b.limit.Load()
	if v < 0 {
		return 0
	}
	return uint64(v)
}

type groupedFrameCache struct {
	owner    *File
	maxRaw   int
	maxBytes int64
	budget   *groupedFrameCacheBudget
	capacity int
	shards   []groupedFrameCacheShard

	hitStripes [groupedFrameCacheHitStripes]groupedFrameCacheHitStripe

	hits              atomic.Uint64
	misses            atomic.Uint64
	stores            atomic.Uint64
	evictions         atomic.Uint64
	releases          atomic.Uint64
	retainedBytes     atomic.Int64
	skippedDisabled   atomic.Uint64
	skippedOversize   atomic.Uint64
	skippedBudget     atomic.Uint64
	skippedContention atomic.Uint64
}

func (c *groupedFrameCache) recordHit(start int64) {
	idx := ((uint64(start) * 0x9e3779b97f4a7c15) >> 60) & (groupedFrameCacheHitStripes - 1)
	c.hitStripes[idx].hits.Add(1)
}

func (c *groupedFrameCache) recordMiss(start int64) {
	idx := ((uint64(start) * 0x9e3779b97f4a7c15) >> 60) & (groupedFrameCacheHitStripes - 1)
	c.hitStripes[idx].misses.Add(1)
}

func (c *groupedFrameCache) totalHits() uint64 {
	total := c.hits.Load()
	for i := range c.hitStripes {
		total += c.hitStripes[i].hits.Load()
	}
	return total
}

func (c *groupedFrameCache) totalMisses() uint64 {
	total := c.misses.Load()
	for i := range c.hitStripes {
		total += c.hitStripes[i].misses.Load()
	}
	return total
}

type groupedFrameCacheShard struct {
	mu        sync.Mutex
	cap       int
	clock     uint64
	allocated atomic.Bool
	liveCount atomic.Int32
	slots     []groupedFrameCacheSlot
}

type groupedFrameCacheSlot struct {
	// fp is zero when the slot is empty or being mutated. Readers check fp before
	// taking the slot lock so non-matching slots are cheap and hit-path contention
	// is bounded to the target slot only.
	fp atomic.Uint64
	mu sync.RWMutex

	valid             bool
	start             int64
	verifyCRC         bool
	expectedRecordLen uint32
	k                 int
	rawLen            uint32
	offsets           [MaxFrameK + 1]uint32
	raw               []byte
	rawPooled         bool
	buf               *groupedFrameRawBuf
	used              uint64

	// COW certificate fields: set only by storeCOWVerified after full CRC32
	// verification, COWRecordShape validation, and bounded decode.
	cowVerified    bool
	cowRecordBytes uint64
	cowDictID      uint64
	cowCodec       BlockCodec
	cowFrame       FrameHeader
	cowLimits      COWReadLimits
}

func newGroupedFrameCache(owner *File, entries, maxRaw int, maxBytes int64, budget *groupedFrameCacheBudget) *groupedFrameCache {
	if entries < 0 {
		entries = 0
	}
	if maxRaw < 0 {
		maxRaw = 0
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	c := &groupedFrameCache{owner: owner, maxRaw: maxRaw, maxBytes: maxBytes, budget: budget, capacity: entries}
	if entries <= 0 {
		return c
	}
	shards := groupedFrameShardCount(entries)
	c.shards = make([]groupedFrameCacheShard, shards)
	base := entries / shards
	rem := entries % shards
	for i := range c.shards {
		capForShard := base
		if i < rem {
			capForShard++
		}
		c.shards[i].cap = capForShard
	}
	return c
}

func groupedFrameShardCount(entries int) int {
	if entries <= 1 {
		if entries <= 0 {
			return 0
		}
		return 1
	}
	max := entries
	if max > groupedFrameCacheMaxShards {
		max = groupedFrameCacheMaxShards
	}
	shards := 1
	for shards*2 <= max {
		shards *= 2
	}
	return shards
}

func (c *groupedFrameCache) budgetBytes() uint64 {
	if c == nil {
		return 0
	}
	if c.budget != nil {
		return c.budget.budgetBytes()
	}
	if c.maxBytes <= 0 {
		return 0
	}
	return uint64(c.maxBytes)
}

func (c *groupedFrameCache) retained() uint64 {
	if c == nil {
		return 0
	}
	v := c.retainedBytes.Load()
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func (c *groupedFrameCache) reserve(n int) bool {
	if c == nil || n <= 0 {
		return true
	}
	if c.maxBytes > 0 {
		want := int64(n)
		for {
			cur := c.retainedBytes.Load()
			if cur > c.maxBytes-want {
				return false
			}
			if c.retainedBytes.CompareAndSwap(cur, cur+want) {
				break
			}
		}
	} else {
		c.retainedBytes.Add(int64(n))
	}
	if c.budget != nil && !c.budget.reserve(n) {
		c.retainedBytes.Add(-int64(n))
		return false
	}
	return true
}

func (c *groupedFrameCache) releaseRetained(n int) {
	if c == nil || n <= 0 {
		return
	}
	c.retainedBytes.Add(-int64(n))
	if c.budget != nil {
		c.budget.release(n)
	}
}

func groupedFrameCacheHash(start int64, verifyCRC bool) uint64 {
	x := uint64(start)
	if verifyCRC {
		x ^= 0x9e3779b97f4a7c15
	}
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

func (c *groupedFrameCache) shardFor(start int64, verifyCRC bool) *groupedFrameCacheShard {
	if c == nil || len(c.shards) == 0 {
		return nil
	}
	h := groupedFrameCacheHash(start, verifyCRC)
	return &c.shards[int(h&uint64(len(c.shards)-1))]
}

func validateGroupedFrameCacheState(k int, offsets *[MaxFrameK + 1]uint32, rawLen int) bool {
	if k <= 0 || k > MaxFrameK || rawLen < 0 {
		return false
	}
	prev := uint32(0)
	for i := 0; i < k+1; i++ {
		cur := offsets[i]
		if i == 0 && cur != 0 {
			return false
		}
		if cur < prev {
			return false
		}
		prev = cur
	}
	return uint32(rawLen) == offsets[k]
}

func groupedFrameOffsetsEqual(a, b *[MaxFrameK + 1]uint32, k int) bool {
	if k < 0 || k > MaxFrameK {
		return false
	}
	for i := 0; i < k+1; i++ {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

var emptyBorrowedValueBytes = []byte{}

type groupedFrameRawBuf struct {
	raw    []byte
	pooled bool
	refs   atomic.Int32
}

var groupedFrameRawBufPool = sync.Pool{
	New: func() any {
		return new(groupedFrameRawBuf)
	},
}

func getGroupedFrameRawBuf(raw []byte, pooled bool) *groupedFrameRawBuf {
	buf := groupedFrameRawBufPool.Get().(*groupedFrameRawBuf)
	buf.raw = raw
	buf.pooled = pooled
	buf.refs.Store(1)
	return buf
}

func putGroupedFrameRawBuf(buf *groupedFrameRawBuf) {
	if buf == nil {
		return
	}
	buf.raw = nil
	buf.pooled = false
	buf.refs.Store(0)
	groupedFrameRawBufPool.Put(buf)
}

func (c *groupedFrameCache) releaseRawBuf(buf *groupedFrameRawBuf, nonBlocking bool) bool {
	if buf == nil {
		return true
	}
	if buf.refs.Add(-1) != 0 {
		return false
	}
	raw, pooled := buf.raw, buf.pooled
	putGroupedFrameRawBuf(buf)
	c.releaseRawWithMode(raw, pooled, nonBlocking)
	return true
}

func (c *groupedFrameCache) releaseRaw(raw []byte, pooled bool) {
	c.releaseRawWithMode(raw, pooled, false)
}

func (c *groupedFrameCache) releaseRawNonBlocking(raw []byte, pooled bool) {
	c.releaseRawWithMode(raw, pooled, true)
}

func (c *groupedFrameCache) releaseRawWithMode(raw []byte, pooled, nonBlocking bool) {
	if c == nil || (len(raw) == 0 && (!pooled || cap(raw) == 0)) {
		return
	}
	c.releaseRetained(len(raw))
	if !pooled {
		return
	}
	c.releases.Add(1)
	if c.owner != nil {
		if c.owner.closed.Load() {
			// A closed file cannot reuse its cached frames. Returning all of
			// them to the process pool can displace scratch used by live files.
			return
		}
		if nonBlocking {
			c.owner.tryReleaseDecodeScratch(raw)
		} else {
			c.owner.releaseDecodeScratch(raw)
		}
		return
	}
	putDecodeScratch(raw)
}

func (c *groupedFrameCache) readTo(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, f *File) (out []byte, usedDst bool, err error, hit bool) {
	return c.readAppendTo(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst[:0], false, f)
}

func (c *groupedFrameCache) readAppendTo(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, appendDst bool, f *File) (out []byte, usedDst bool, err error, hit bool) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 {
		return nil, false, nil, false
	}
	if expectedK <= 0 || expectedK > MaxFrameK || subIndex < 0 || subIndex >= expectedK {
		return nil, false, ErrCorrupt, true
	}
	var slots []groupedFrameCacheSlot
	countMiss := false
	s := c.shardFor(start, verifyCRC)
	if s != nil && s.cap > 0 {
		countMiss = true
		if s.allocated.Load() {
			slots = s.slots
		}
	}
	wantFP := groupedFrameCacheHash(start, verifyCRC) | 1
	for i := range slots {
		slot := &slots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || slot.start != start || slot.verifyCRC != verifyCRC || slot.k != expectedK || slot.rawLen != expectedRawLen || !groupedFrameOffsetsEqual(&slot.offsets, expectedOffsets, expectedK) {
			slot.mu.RUnlock()
			continue
		}
		valStart := slot.offsets[subIndex]
		valEnd := slot.offsets[subIndex+1]
		rawLen := slot.rawLen
		if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
			slot.mu.RUnlock()
			c.recordHit(start)
			return nil, false, ErrCorrupt, true
		}
		val := slot.raw[valStart:valEnd]
		if f != nil && f.templateLookup != nil && templ.IsEncodedPayload(val) {
			encoded := append([]byte(nil), val...)
			slot.mu.RUnlock()
			c.recordHit(start)
			if !appendDst {
				// ReadTo's existing template result is independently owned and
				// reports usedDst=false; append callers may reuse their full dst.
				dst = nil
			}
			decoded, decErr := templ.DecodePayloadAppend(dst, encoded, func(id uint64) (templ.TemplateDef, error) {
				return resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
			}, f.templateDecodeOpts)
			if decErr != nil {
				return nil, false, decErr, true
			}
			return decoded, false, nil, true
		}
		oldLen := len(dst)
		if dst != nil && cap(dst)-oldLen >= len(val) {
			out := dst[:oldLen+len(val)]
			copy(out[oldLen:], val)
			slot.mu.RUnlock()
			c.recordHit(start)
			return out, true, nil, true
		}
		// Materialize directly into the final owned append result while the
		// cache still owns raw. No borrowed bytes escape the slot lock.
		out := make([]byte, oldLen+len(val))
		copy(out, dst)
		copy(out[oldLen:], val)
		slot.mu.RUnlock()
		c.recordHit(start)
		return out, false, nil, true
	}
	// Stored slots are validated before publication, and hits match their full
	// identity under RLock. Only non-hits need the full offset walk.
	if !validateGroupedFrameCacheState(expectedK, expectedOffsets, int(expectedRawLen)) {
		return nil, false, ErrCorrupt, true
	}
	if countMiss {
		c.recordMiss(start)
	}
	return nil, false, nil, false
}

// readBatchAppend resolves all pointers in ptrs (all targeting the same grouped
// frame at start) from the decoded grouped-frame cache, pinning the backing
// buffer so slot.mu.RLock is released before copying/decoding each value.
func (c *groupedFrameCache) readBatchAppend(
	start int64,
	verifyCRC bool,
	expectedK int,
	expectedOffsets *[MaxFrameK + 1]uint32,
	expectedRawLen uint32,
	ptrs []page.ValuePtr,
	dst [][]byte,
	f *File,
) (hit bool, err error) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 || len(ptrs) == 0 || len(dst) < len(ptrs) {
		return false, nil
	}
	if expectedK <= 0 || expectedK > MaxFrameK {
		return true, ErrCorrupt
	}
	s := c.shardFor(start, verifyCRC)
	if s == nil || s.cap <= 0 {
		return false, nil
	}
	if !s.allocated.Load() {
		c.recordMiss(start)
		return false, nil
	}
	slots := s.slots
	wantFP := groupedFrameCacheHash(start, verifyCRC) | 1
	var (
		raw    []byte
		pinned *groupedFrameRawBuf
		found  bool
	)
	for i := range slots {
		slot := &slots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || slot.start != start || slot.verifyCRC != verifyCRC || slot.k != expectedK || slot.rawLen != expectedRawLen || !groupedFrameOffsetsEqual(&slot.offsets, expectedOffsets, expectedK) {
			slot.mu.RUnlock()
			continue
		}
		if uint32(len(slot.raw)) != expectedRawLen || slot.offsets[slot.k] != expectedRawLen {
			slot.mu.RUnlock()
			c.recordHit(start)
			return true, ErrCorrupt
		}
		raw = slot.raw
		if len(raw) > 0 {
			pinned = slot.buf
			if pinned == nil {
				slot.mu.RUnlock()
				c.recordMiss(start)
				return false, nil
			}
			pinned.refs.Add(1)
		}
		slot.mu.RUnlock()
		c.recordHit(start)
		found = true
		break
	}
	if !found {
		c.recordMiss(start)
		return false, nil
	}
	if pinned != nil {
		defer c.releaseRawBuf(pinned, false)
	}
	for i, ptr := range ptrs {
		subIndex := int(page.ValuePtrSubIndex(ptr))
		valStart := expectedOffsets[subIndex]
		valEnd := expectedOffsets[subIndex+1]
		out, valErr := f.appendGroupedBatchValue(dst[i][:0], raw[valStart:valEnd])
		if valErr != nil {
			return true, valErr
		}
		dst[i] = out
	}
	return true, nil
}

// readByOffsetTo satisfies unverified (!verifyCRC) non-mmap grouped-frame reads
// directly from the cache before issuing a file ReadAt. Verified reads must
// validate the on-disk record CRC32 first and then use readTo to skip decode.
func (c *groupedFrameCache) readByOffsetTo(start int64, verifyCRC bool, ptr page.ValuePtr, subIndex int, dst []byte, f *File) (out []byte, usedDst bool, err error, hit bool) {
	if verifyCRC || c == nil || c.capacity <= 0 || len(c.shards) == 0 {
		return nil, false, nil, false
	}
	lookup := func(shardVerifyCRC bool) ([]byte, bool, error, bool) {
		s := c.shardFor(start, shardVerifyCRC)
		if s == nil || s.cap <= 0 || !s.allocated.Load() {
			return nil, false, nil, false
		}
		slots := s.slots
		wantFP := groupedFrameCacheHash(start, shardVerifyCRC) | 1
		for i := range slots {
			slot := &slots[i]
			if slot.fp.Load() != wantFP {
				continue
			}
			slot.mu.RLock()
			if slot.fp.Load() != wantFP || !slot.valid || slot.start != start || !(slot.verifyCRC || !verifyCRC) || slot.expectedRecordLen == 0 {
				slot.mu.RUnlock()
				continue
			}
			if !page.ValuePtrRecordLengthHintMatches(ptr, slot.expectedRecordLen) {
				slot.mu.RUnlock()
				c.recordHit(start)
				return nil, false, ErrCorrupt, true
			}
			if subIndex < 0 || subIndex >= slot.k {
				slot.mu.RUnlock()
				c.recordHit(start)
				return nil, false, ErrCorrupt, true
			}
			if slot.expectedRecordLen < uint32(headerWithoutCRC) {
				slot.mu.RUnlock()
				c.recordHit(start)
				return nil, false, ErrCorrupt, true
			}
			valueLen := slot.expectedRecordLen - uint32(headerWithoutCRC)
			if recordSizeExceedsMax(valueLen) {
				slot.mu.RUnlock()
				c.recordHit(start)
				return nil, false, ErrRecordTooLarge, true
			}
			rawLen := slot.rawLen
			if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
				slot.mu.RUnlock()
				c.recordHit(start)
				return nil, false, ErrRecordTooLarge, true
			}
			valStart := slot.offsets[subIndex]
			valEnd := slot.offsets[subIndex+1]
			if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
				slot.mu.RUnlock()
				c.recordHit(start)
				return nil, false, ErrCorrupt, true
			}
			val := slot.raw[valStart:valEnd]
			if f != nil && f.templateLookup != nil && templ.IsEncodedPayload(val) {
				encoded := append([]byte(nil), val...)
				slot.mu.RUnlock()
				c.recordHit(start)
				decoded, decErr := templ.DecodePayloadAppend(nil, encoded, func(id uint64) (templ.TemplateDef, error) {
					return resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
				}, f.templateDecodeOpts)
				if decErr != nil {
					return nil, false, decErr, true
				}
				return decoded, false, nil, true
			}
			if dst != nil && cap(dst) >= len(val) {
				out := dst[:len(val)]
				copy(out, val)
				slot.mu.RUnlock()
				c.recordHit(start)
				return out, true, nil, true
			}
			out := make([]byte, len(val))
			copy(out, val)
			slot.mu.RUnlock()
			c.recordHit(start)
			return out, false, nil, true
		}
		return nil, false, nil, false
	}
	if verifyCRC {
		return lookup(true)
	}
	if out, usedDst, err, hit := lookup(false); hit {
		return out, usedDst, err, true
	}
	return lookup(true)
}

func cowReadLimitsDominate(caller, credit COWReadLimits) bool {
	return credit.MaxRecordBytes > 0 && credit.MaxRawBytes > 0 && credit.MaxValueBytes > 0 &&
		caller.MaxRecordBytes >= credit.MaxRecordBytes &&
		caller.MaxRawBytes >= credit.MaxRawBytes &&
		caller.MaxValueBytes >= credit.MaxValueBytes
}

// readCOWVerified serves a verified COW grouped value directly from a cached
// decoded frame without re-running CRC32 or decompression. It only matches
// slots populated by storeCOWVerified (full CRC32 + COWRecordShape + bounded
// decode), enforces caller COWReadLimits (including dictionary credit dominance
// for DictID != 0), and rejects template/compact-leaf payloads.
// checkShape runs while holding slot.mu.RLock() and MUST be lock-free / non-blocking.
// When useDst && requireDstCap is true, a hit is returned only if cap(dst) >= len(val),
// letting callers with pre-admitted scratch copy out under RLock without growing.
func (c *groupedFrameCache) readCOWVerified(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	dst []byte,
	useDst bool,
	requireDstCap bool,
) (out []byte, hit bool) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 || ptr.Offset < 4 || !page.ValuePtrIsGrouped(ptr) {
		return nil, false
	}
	start := int64(ptr.Offset - 4)
	subIndex := int(page.ValuePtrSubIndex(ptr))
	s := c.shardFor(start, true)
	if s == nil || s.cap <= 0 {
		return nil, false
	}
	if !s.allocated.Load() {
		c.recordMiss(start)
		return nil, false
	}
	slots := s.slots
	wantFP := groupedFrameCacheHash(start, true) | 1
	recordLenHint := page.ValuePtrRecordLength(ptr)
	for i := range slots {
		slot := &slots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || !slot.cowVerified || !slot.verifyCRC || slot.start != start {
			slot.mu.RUnlock()
			continue
		}
		if recordLenHint != 0 && uint64(recordLenHint)+4 != slot.cowRecordBytes {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, false
		}
		if subIndex < 0 || subIndex >= slot.k {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, false
		}
		valStart := slot.offsets[subIndex]
		valEnd := slot.offsets[subIndex+1]
		rawLen := slot.rawLen
		if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, false
		}
		valLen := uint64(valEnd - valStart)
		if slot.cowRecordBytes > limits.MaxRecordBytes || uint64(rawLen) > limits.MaxRawBytes || valLen > limits.MaxValueBytes {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, false
		}
		if slot.cowDictID != 0 && !cowReadLimitsDominate(limits, slot.cowLimits) {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, false
		}
		if checkShape != nil {
			shape := COWRecordShape{
				RecordBytes: slot.cowRecordBytes,
				RawBytes:    uint64(rawLen),
				ValueBytes:  valLen,
				DictID:      slot.cowDictID,
				Compressed:  true,
				Codec:       slot.cowCodec,
				ptr:         ptr,
				limits:      limits,
				frame:       slot.cowFrame,
				valueStart:  valStart,
				valid:       true,
			}
			if !checkShape(shape) {
				slot.mu.RUnlock()
				c.recordMiss(start)
				return nil, false
			}
		}
		val := slot.raw[valStart:valEnd]
		if templ.IsEncodedPayload(val) || HasCompactLeafLogPayload(val) {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, false
		}
		if useDst {
			if requireDstCap && cap(dst) < len(val) {
				slot.mu.RUnlock()
				c.recordMiss(start)
				return nil, false
			}
			out = append(dst[:0], val...)
		} else {
			out = make([]byte, len(val))
			copy(out, val)
		}
		slot.mu.RUnlock()
		c.recordHit(start)
		return out, true
	}
	c.recordMiss(start)
	return nil, false
}

// pinCOWVerified locates a verified COW grouped frame entry matching ptr,
// limits, and checkShape, pins its backing buffer with an atomic refcount,
// releases slot.mu.RLock(), and returns the borrowed value subslice along with
// its pinned buffer handle. Callers MUST call c.releaseRawBuf(buf, false) once
// done with val when buf != nil.
//
// Template-encoded and compact-leaf payloads miss cleanly so callers fall back
// to the canonical decode+copy path.
func (c *groupedFrameCache) pinCOWVerified(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
) (val []byte, buf *groupedFrameRawBuf, hit bool) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 || ptr.Offset < 4 || !page.ValuePtrIsGrouped(ptr) {
		return nil, nil, false
	}
	start := int64(ptr.Offset - 4)
	subIndex := int(page.ValuePtrSubIndex(ptr))
	s := c.shardFor(start, true)
	if s == nil || s.cap <= 0 {
		return nil, nil, false
	}
	if !s.allocated.Load() {
		c.recordMiss(start)
		return nil, nil, false
	}
	slots := s.slots
	wantFP := groupedFrameCacheHash(start, true) | 1
	recordLenHint := page.ValuePtrRecordLength(ptr)
	for i := range slots {
		slot := &slots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || !slot.cowVerified || !slot.verifyCRC || slot.start != start {
			slot.mu.RUnlock()
			continue
		}
		if recordLenHint != 0 && uint64(recordLenHint)+4 != slot.cowRecordBytes {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, nil, false
		}
		if subIndex < 0 || subIndex >= slot.k {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, nil, false
		}
		valStart := slot.offsets[subIndex]
		valEnd := slot.offsets[subIndex+1]
		rawLen := slot.rawLen
		if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, nil, false
		}
		valLen := uint64(valEnd - valStart)
		if slot.cowRecordBytes > limits.MaxRecordBytes || uint64(rawLen) > limits.MaxRawBytes || valLen > limits.MaxValueBytes {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, nil, false
		}
		if slot.cowDictID != 0 && !cowReadLimitsDominate(limits, slot.cowLimits) {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, nil, false
		}
		if checkShape != nil {
			shape := COWRecordShape{
				RecordBytes: slot.cowRecordBytes,
				RawBytes:    uint64(rawLen),
				ValueBytes:  valLen,
				DictID:      slot.cowDictID,
				Compressed:  true,
				Codec:       slot.cowCodec,
				ptr:         ptr,
				limits:      limits,
				frame:       slot.cowFrame,
				valueStart:  valStart,
				valid:       true,
			}
			if !checkShape(shape) {
				slot.mu.RUnlock()
				c.recordMiss(start)
				return nil, nil, false
			}
		}
		rawVal := slot.raw[valStart:valEnd:valEnd]
		if templ.IsEncodedPayload(rawVal) || HasCompactLeafLogPayload(rawVal) {
			slot.mu.RUnlock()
			c.recordMiss(start)
			return nil, nil, false
		}
		var pinned *groupedFrameRawBuf
		if len(rawVal) > 0 {
			pinned = slot.buf
			if pinned == nil {
				slot.mu.RUnlock()
				c.recordMiss(start)
				return nil, nil, false
			}
			pinned.refs.Add(1)
		} else {
			rawVal = emptyBorrowedValueBytes
		}
		slot.mu.RUnlock()
		c.recordHit(start)
		return rawVal, pinned, true
	}
	c.recordMiss(start)
	return nil, nil, false
}

// readCOWVerifiedBorrowed invokes fn with a zero-copy, pin-scoped borrowed
// slice of a cached verified COW grouped value. slot.mu.RLock() is always
// released before fn runs, and the backing buffer's releaseRaw is deferred
// until all pins drop to zero.
func (c *groupedFrameCache) readCOWVerifiedBorrowed(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	fn func([]byte) error,
) (handled bool, err error) {
	if fn == nil {
		return false, nil
	}
	val, buf, hit := c.pinCOWVerified(ptr, limits, checkShape)
	if !hit {
		return false, nil
	}
	if buf != nil {
		defer c.releaseRawBuf(buf, false)
	}
	return true, fn(val)
}

func (c *groupedFrameCache) store(start int64, verifyCRC bool, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	return c.storeEntry(start, verifyCRC, 0, k, offsets, raw, pooled, false, COWRecordShape{})
}

func (c *groupedFrameCache) storeWithRecordLen(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	return c.storeEntry(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, false, COWRecordShape{})
}

func (c *groupedFrameCache) storeCOWVerified(start int64, shape COWRecordShape, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	if !shape.valid || shape.leaf || !shape.Compressed || shape.frame.K == 0 {
		return false
	}
	var expectedRecordLen uint32
	if shape.RecordBytes >= 4 && shape.RecordBytes-4 <= math.MaxUint32 {
		expectedRecordLen = uint32(shape.RecordBytes - 4)
	}
	return c.storeEntry(start, true, expectedRecordLen, int(shape.frame.K), offsets, raw, pooled, true, shape)
}

func (c *groupedFrameCache) storeEntry(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool, cowVerified bool, shape COWRecordShape) bool {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 {
		if c != nil {
			c.skippedDisabled.Add(1)
		}
		return false
	}
	if !validateGroupedFrameCacheState(k, &offsets, len(raw)) {
		c.skippedOversize.Add(1)
		return false
	}
	if c.maxRaw > 0 && len(raw) > c.maxRaw {
		c.skippedOversize.Add(1)
		return false
	}
	s := c.shardFor(start, verifyCRC)
	if s == nil || s.cap <= 0 {
		c.skippedDisabled.Add(1)
		return false
	}
	if !s.mu.TryLock() {
		c.skippedContention.Add(1)
		return false
	}
	defer s.mu.Unlock()
	if !s.allocated.Load() {
		if !c.reserveWithPeerEvict(len(raw)) {
			c.skippedBudget.Add(1)
			return false
		}
		s.slots = make([]groupedFrameCacheSlot, s.cap)
		s.allocated.Store(true)
	} else {
		// Replace any existing entry for the same identity in this shard. The new
		// entry includes K/raw length/offsets, so stale state cannot be reused across
		// frame shape changes at the same file-local start. Preserve any stricter
		// existing dictionary COW credit so a racing broader reader cannot downgrade it.
		for i := range s.slots {
			slot := &s.slots[i]
			if slot.valid && slot.start == start && slot.verifyCRC == verifyCRC {
				if cowVerified && slot.cowVerified && shape.DictID != 0 && slot.cowDictID == shape.DictID &&
					cowReadLimitsDominate(shape.limits, slot.cowLimits) {
					shape.limits = slot.cowLimits
				}
				s.evictSlotLocked(c, i)
			}
		}

		for !c.reserve(len(raw)) {
			idx := s.oldestIndexLocked()
			if idx < 0 {
				if c.reserveWithPeerEvict(len(raw)) {
					break
				}
				c.skippedBudget.Add(1)
				return false
			}
			s.evictSlotLocked(c, idx)
		}
	}

	idx := s.emptyIndexLocked()
	if idx < 0 {
		idx = s.oldestIndexLocked()
		if idx >= 0 {
			s.evictSlotLocked(c, idx)
		}
	}
	if idx < 0 {
		// Should only happen with a zero-capacity shard, guarded above. Release the
		// reservation and let the caller keep ownership of raw.
		c.releaseRetained(len(raw))
		c.skippedBudget.Add(1)
		return false
	}

	var releaseZeroPooled []byte
	if len(raw) == 0 {
		if pooled && cap(raw) > 0 {
			releaseZeroPooled = raw
		}
		raw = nil
		pooled = false
	}
	var buf *groupedFrameRawBuf
	if len(raw) > 0 {
		buf = getGroupedFrameRawBuf(raw, pooled)
	}

	s.clock++
	slot := &s.slots[idx]
	slot.mu.Lock()
	// Block new readers while publishing; evictSlotLocked already clears fp, but
	// empty slots may still hold zero from initialization.
	slot.fp.Store(0)
	slot.start = start
	slot.verifyCRC = verifyCRC
	slot.expectedRecordLen = expectedRecordLen
	slot.k = k
	slot.rawLen = uint32(len(raw))
	slot.offsets = offsets
	slot.raw = raw
	slot.rawPooled = pooled
	slot.buf = buf
	slot.used = s.clock
	slot.cowVerified = cowVerified
	if cowVerified {
		slot.cowRecordBytes = shape.RecordBytes
		slot.cowDictID = shape.DictID
		slot.cowCodec = shape.Codec
		slot.cowFrame = shape.frame
		slot.cowLimits = shape.limits
	} else {
		slot.cowRecordBytes = 0
		slot.cowDictID = 0
		slot.cowCodec = 0
		slot.cowFrame = FrameHeader{}
		slot.cowLimits = COWReadLimits{}
	}
	slot.valid = true
	s.liveCount.Add(1)
	slot.fp.Store(groupedFrameCacheHash(start, verifyCRC) | 1)
	slot.mu.Unlock()
	if releaseZeroPooled != nil {
		c.releaseRaw(releaseZeroPooled, true)
	}
	c.stores.Add(1)
	return true
}

func (c *groupedFrameCache) reserveWithPeerEvict(n int) bool {
	if c.reserve(n) {
		return true
	}
	if c.budget == nil || c.budget.evict == nil {
		return false
	}
	for attempt := 0; attempt < 4; attempt++ {
		if !c.budget.evict(c, n) {
			return false
		}
		if c.reserve(n) {
			return true
		}
	}
	return false
}

// tryEvictOldestFromShard performs strictly non-blocking eviction of the oldest
// unlocked entry in one shard so peer files sharing a manager byte budget can
// reclaim stale frames without any deadlock or blocking wait.
func (c *groupedFrameCache) tryEvictOldestFromShard(shardIdx int) int {
	if c == nil || shardIdx < 0 || shardIdx >= len(c.shards) {
		return 0
	}
	s := &c.shards[shardIdx]
	if !s.allocated.Load() || s.liveCount.Load() <= 0 || !s.mu.TryLock() {
		return 0
	}
	idx := s.oldestIndexLocked()
	if idx < 0 {
		s.mu.Unlock()
		return 0
	}
	slot := &s.slots[idx]
	if !slot.valid {
		s.mu.Unlock()
		return 0
	}
	if !slot.mu.TryLock() {
		s.mu.Unlock()
		return 0
	}
	slot.fp.Store(0)
	buf := slot.buf
	freed := len(slot.raw)
	slot.valid = false
	s.liveCount.Add(-1)
	slot.start = 0
	slot.verifyCRC = false
	slot.expectedRecordLen = 0
	slot.k = 0
	slot.rawLen = 0
	slot.offsets = [MaxFrameK + 1]uint32{}
	slot.raw = nil
	slot.rawPooled = false
	slot.buf = nil
	slot.used = 0
	slot.cowVerified = false
	slot.cowRecordBytes = 0
	slot.cowDictID = 0
	slot.cowCodec = 0
	slot.cowFrame = FrameHeader{}
	slot.cowLimits = COWReadLimits{}
	slot.mu.Unlock()
	s.mu.Unlock()
	if !c.releaseRawBuf(buf, true) {
		freed = 0
	}
	c.evictions.Add(1)
	return freed
}

func (s *groupedFrameCacheShard) oldestIndexLocked() int {
	idx := -1
	var oldest uint64
	for i := range s.slots {
		slot := &s.slots[i]
		if !slot.valid {
			continue
		}
		if idx < 0 || slot.used < oldest {
			idx = i
			oldest = slot.used
		}
	}
	return idx
}

func (s *groupedFrameCacheShard) emptyIndexLocked() int {
	for i := range s.slots {
		if !s.slots[i].valid {
			return i
		}
	}
	return -1
}

func (s *groupedFrameCacheShard) evictSlotLocked(c *groupedFrameCache, idx int) bool {
	if idx < 0 || idx >= len(s.slots) {
		return false
	}
	slot := &s.slots[idx]
	if !slot.valid {
		return false
	}
	// Clear the fingerprint before taking the writer lock so new readers skip the
	// slot while we wait for existing readers to finish copying from raw.
	slot.fp.Store(0)
	slot.mu.Lock()
	buf := slot.buf
	slot.valid = false
	s.liveCount.Add(-1)
	slot.start = 0
	slot.verifyCRC = false
	slot.expectedRecordLen = 0
	slot.k = 0
	slot.rawLen = 0
	slot.offsets = [MaxFrameK + 1]uint32{}
	slot.raw = nil
	slot.rawPooled = false
	slot.buf = nil
	slot.used = 0
	slot.cowVerified = false
	slot.cowRecordBytes = 0
	slot.cowDictID = 0
	slot.cowCodec = 0
	slot.cowFrame = FrameHeader{}
	slot.cowLimits = COWReadLimits{}
	slot.mu.Unlock()
	c.releaseRawBuf(buf, false)
	c.evictions.Add(1)
	return true
}

func (c *groupedFrameCache) clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		for j := range s.slots {
			s.evictSlotLocked(c, j)
		}
		s.clock = 0
		s.mu.Unlock()
	}
}

func (c *groupedFrameCache) stats() GroupedFrameCacheStats {
	if c == nil {
		return GroupedFrameCacheStats{}
	}
	st := GroupedFrameCacheStats{
		Hits:              c.totalHits(),
		Misses:            c.totalMisses(),
		Stores:            c.stores.Load(),
		Evictions:         c.evictions.Load(),
		Releases:          c.releases.Load(),
		RetainedBytes:     c.retained(),
		BudgetBytes:       c.budgetBytes(),
		SkippedDisabled:   c.skippedDisabled.Load(),
		SkippedOversize:   c.skippedOversize.Load(),
		SkippedBudget:     c.skippedBudget.Load(),
		SkippedContention: c.skippedContention.Load(),
		Capacity:          c.capacity,
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		slots := s.slots
		if len(slots) > 0 {
			st.AllocatedShards++
			st.AllocatedSlots += len(slots)
		}
		for j := range slots {
			slot := &slots[j]
			slot.mu.RLock()
			valid := slot.valid
			slot.mu.RUnlock()
			if valid {
				st.Entries++
			}
		}
		s.mu.Unlock()
	}
	return st
}

func (st *GroupedFrameCacheStats) add(other GroupedFrameCacheStats) {
	st.Hits += other.Hits
	st.Misses += other.Misses
	st.Stores += other.Stores
	st.Evictions += other.Evictions
	st.Releases += other.Releases
	st.RetainedBytes += other.RetainedBytes
	if other.BudgetBytes > st.BudgetBytes {
		st.BudgetBytes = other.BudgetBytes
	}
	st.SkippedDisabled += other.SkippedDisabled
	st.SkippedOversize += other.SkippedOversize
	st.SkippedBudget += other.SkippedBudget
	st.SkippedContention += other.SkippedContention
	st.Entries += other.Entries
	st.Capacity += other.Capacity
	st.AllocatedShards += other.AllocatedShards
	st.AllocatedSlots += other.AllocatedSlots
}
