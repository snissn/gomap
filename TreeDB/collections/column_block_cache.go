package collections

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	columnBlockCacheEnvMB = "TREEDB_COLUMN_BLOCK_CACHE_MB"

	defaultColumnBlockCacheMaxBytes64 int64 = 512 << 20 // 512 MiB on 64-bit
	defaultColumnBlockCacheMaxBytes32 int64 = 64 << 20  // 64 MiB on 32-bit

	columnBlockCacheEntryOverheadBytes int64 = 128
	columnBlockCacheMapEntryBytes      int64 = 48
)

const (
	columnBlockDictModeForward      uint8 = 1 << 0
	columnBlockDictModeReverse      uint8 = 1 << 1
	columnBlockDictModeValuesByCode uint8 = 1 << 2
)

type columnBlockCacheKind uint8

const (
	columnBlockCacheKindDict columnBlockCacheKind = iota + 1
	columnBlockCacheKindGranule
)

// columnBlockPartKey uniquely identifies an immutable, checksum-verified
// typed_column_part image slice within a column asset segment.
type columnBlockPartKey struct {
	rootDir          string
	namespace        string
	fileID           uint32
	offset           int64
	length           int64
	verifiedChecksum uint32
}

func columnBlockPartKeyForRef(rootDir string, ref ColumnAssetRef) (columnBlockPartKey, bool) {
	if rootDir == "" || ref.Namespace == "" || ref.FileID == 0 || ref.Length <= 0 || ref.Offset < 0 || ref.Checksum == 0 {
		return columnBlockPartKey{}, false
	}
	return columnBlockPartKey{
		rootDir:          filepath.Clean(rootDir),
		namespace:        ref.Namespace,
		fileID:           ref.FileID,
		offset:           ref.Offset,
		length:           ref.Length,
		verifiedChecksum: ref.Checksum,
	}, true
}

func columnBlockDictModeMask(mode typedColumnAdapterDictionaryMode) uint8 {
	var mask uint8
	if mode.Forward {
		mask |= columnBlockDictModeForward
	}
	if mode.Reverse {
		mask |= columnBlockDictModeReverse
	}
	if mode.ValuesByCode {
		mask |= columnBlockDictModeValuesByCode
	}
	return mask
}

type columnBlockCacheKey struct {
	part       columnBlockPartKey
	colName    string
	kind       columnBlockCacheKind
	dictMode   uint8
	granuleIdx int32
}

func hashColumnBlockCacheKey(k columnBlockCacheKey) uint64 {
	const (
		offset64 uint64 = 14695981039346656037
		prime64  uint64 = 1099511628211
	)
	h := offset64
	mixByte := func(b byte) {
		h ^= uint64(b)
		h *= prime64
	}
	mixUint64 := func(v uint64) {
		for i := 0; i < 8; i++ {
			h ^= v & 0xff
			h *= prime64
			v >>= 8
		}
	}
	mixString := func(s string) {
		for i := 0; i < len(s); i++ {
			h ^= uint64(s[i])
			h *= prime64
		}
		mixByte(0xff)
	}
	mixString(k.part.rootDir)
	mixString(k.part.namespace)
	mixUint64(uint64(k.part.fileID))
	mixUint64(uint64(k.part.offset))
	mixUint64(uint64(k.part.length))
	mixUint64(uint64(k.part.verifiedChecksum))
	mixString(k.colName)
	mixByte(byte(k.kind))
	mixByte(k.dictMode)
	mixUint64(uint64(uint32(k.granuleIdx)))
	return h
}

// columnBlockCachedDict holds immutable, strictly read-only decoded per-column
// dictionary representations for a verified typed_column_part. Callers must
// never mutate any returned slice or map.
type columnBlockCachedDict struct {
	valuesByCode []string
	dictBytes    [][]byte
	dictArena    []byte
	dictOffsets  []uint32
	forward      map[string]int64
	reverse      map[int64]string
	approxBytes  int64
}

func newColumnBlockCachedDict(
	valuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	d := &columnBlockCachedDict{
		forward: forward,
		reverse: reverse,
	}
	approx := columnBlockCacheEntryOverheadBytes

	if len(valuesByCode) > 0 {
		n := len(valuesByCode)
		vals := make([]string, n)
		copy(vals, valuesByCode)
		d.valuesByCode = vals[:n:n]

		totalBytes := 0
		for _, s := range vals {
			totalBytes += len(s)
		}
		approx += int64(n)*16 + int64(totalBytes)

		dictBytes := make([][]byte, n)
		if totalBytes <= math.MaxUint32 {
			arena := make([]byte, totalBytes)
			offsets := make([]uint32, n+1)
			pos := 0
			for code, s := range vals {
				offsets[code] = uint32(pos)
				if len(s) > 0 {
					copy(arena[pos:pos+len(s)], s)
					end := pos + len(s)
					dictBytes[code] = arena[pos:end:end]
					pos = end
				}
			}
			offsets[n] = uint32(pos)
			d.dictArena = arena[:totalBytes:totalBytes]
			d.dictOffsets = offsets[: n+1 : n+1]
			d.dictBytes = dictBytes[:n:n]
			approx += int64(totalBytes) + int64(n+1)*4 + int64(n)*24
		} else {
			for code, s := range vals {
				if len(s) > 0 {
					b := []byte(s)
					dictBytes[code] = b[:len(b):len(b)]
				}
			}
			d.dictBytes = dictBytes[:n:n]
			approx += int64(totalBytes) + int64(n)*24
		}
	}

	if len(forward) > 0 {
		approx += int64(len(forward)) * columnBlockCacheMapEntryBytes
		if len(valuesByCode) == 0 {
			for k := range forward {
				approx += int64(len(k))
			}
		}
	}
	if len(reverse) > 0 {
		approx += int64(len(reverse)) * columnBlockCacheMapEntryBytes
		if len(valuesByCode) == 0 && len(forward) == 0 {
			for _, v := range reverse {
				approx += int64(len(v))
			}
		}
	}
	if approx < columnBlockCacheEntryOverheadBytes {
		approx = columnBlockCacheEntryOverheadBytes
	}
	d.approxBytes = approx
	return d
}

// columnBlockCachedGranule holds immutable, strictly read-only decoded values
// for a single granule of a projected column. Callers must never mutate any
// slice held by this struct.
type columnBlockCachedGranule struct {
	kind        ProjectedColumnKind
	rows        int
	int64s      []int64
	float64s    []float64
	bools       []bool
	valid       []bool // nil when every row in the granule is valid
	missing     []bool // nil when no row in the granule is missing
	approxBytes int64
}

func newColumnBlockCachedInt64Granule(values []int64, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnInt64,
		rows: len(values),
	}
	approx := columnBlockCacheEntryOverheadBytes
	if n := len(values); n > 0 {
		g.int64s = values[:n:n]
		approx += int64(cap(g.int64s)) * 8
	}
	if n := len(valid); n > 0 {
		g.valid = valid[:n:n]
		approx += int64(cap(g.valid))
	}
	if n := len(missing); n > 0 {
		g.missing = missing[:n:n]
		approx += int64(cap(g.missing))
	}
	g.approxBytes = approx
	return g
}

func newColumnBlockCachedFloat64Granule(values []float64, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnFloat64,
		rows: len(values),
	}
	approx := columnBlockCacheEntryOverheadBytes
	if n := len(values); n > 0 {
		g.float64s = values[:n:n]
		approx += int64(cap(g.float64s)) * 8
	}
	if n := len(valid); n > 0 {
		g.valid = valid[:n:n]
		approx += int64(cap(g.valid))
	}
	if n := len(missing); n > 0 {
		g.missing = missing[:n:n]
		approx += int64(cap(g.missing))
	}
	g.approxBytes = approx
	return g
}

func newColumnBlockCachedBoolGranule(values []bool, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnBool,
		rows: len(values),
	}
	approx := columnBlockCacheEntryOverheadBytes
	if n := len(values); n > 0 {
		g.bools = values[:n:n]
		approx += int64(cap(g.bools))
	}
	if n := len(valid); n > 0 {
		g.valid = valid[:n:n]
		approx += int64(cap(g.valid))
	}
	if n := len(missing); n > 0 {
		g.missing = missing[:n:n]
		approx += int64(cap(g.missing))
	}
	g.approxBytes = approx
	return g
}

type columnBlockCacheEntry struct {
	key     columnBlockCacheKey
	dict    *columnBlockCachedDict
	granule *columnBlockCachedGranule
	bytes   int64
	prev    *columnBlockCacheEntry
	next    *columnBlockCacheEntry
}

type columnBlockCacheShard struct {
	mu        sync.Mutex
	entries   map[columnBlockCacheKey]*columnBlockCacheEntry
	head      *columnBlockCacheEntry // MRU
	tail      *columnBlockCacheEntry // LRU
	usedBytes int64
}

func (s *columnBlockCacheShard) pushFrontLocked(e *columnBlockCacheEntry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	} else {
		s.tail = e
	}
	s.head = e
}

func (s *columnBlockCacheShard) removeLocked(e *columnBlockCacheEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (s *columnBlockCacheShard) moveToFrontLocked(e *columnBlockCacheEntry) {
	if s.head == e {
		return
	}
	s.removeLocked(e)
	s.pushFrontLocked(e)
}

type columnBlockCacheStats struct {
	Hits             uint64
	Misses           uint64
	DictHits         uint64
	DictMisses       uint64
	GranuleHits      uint64
	GranuleMisses    uint64
	Evictions        uint64
	Invalidations    uint64
	RejectedOversize uint64
	ActiveEntries    int
	UsedBytes        int64
	MaxBytes         int64
}

// columnBlockCache is a concurrency-safe, sharded, strictly byte-bounded LRU
// cache for immutable verified column-part artifacts (per-column decoded
// dictionaries and decoded column granules).
type columnBlockCache struct {
	shards    []columnBlockCacheShard
	shardMask uint64
	maxBytes  int64

	usedBytes        atomic.Int64
	evictHand        atomic.Uint64
	closed           atomic.Bool
	hits             atomic.Uint64
	misses           atomic.Uint64
	dictHits         atomic.Uint64
	dictMisses       atomic.Uint64
	granuleHits      atomic.Uint64
	granuleMisses    atomic.Uint64
	evictions        atomic.Uint64
	invalidations    atomic.Uint64
	rejectedOversize atomic.Uint64
}

func defaultColumnBlockCacheMaxBytes() int64 {
	if strconv.IntSize >= 64 {
		return defaultColumnBlockCacheMaxBytes64
	}
	return defaultColumnBlockCacheMaxBytes32
}

func columnBlockCacheMaxBytesFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv(columnBlockCacheEnvMB))
	if raw == "" {
		return defaultColumnBlockCacheMaxBytes()
	}
	mb, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || mb < 0 {
		return defaultColumnBlockCacheMaxBytes()
	}
	if mb == 0 {
		return 0
	}
	const maxMB = math.MaxInt64 >> 20
	if mb > maxMB {
		mb = maxMB
	}
	return mb << 20
}

func columnBlockCacheShardCount(maxBytes int64) int {
	switch {
	case maxBytes >= 64<<20:
		return 64
	case maxBytes >= 16<<20:
		return 16
	case maxBytes >= 1<<20:
		return 4
	default:
		return 1
	}
}

func newColumnBlockCache(maxBytes int64) *columnBlockCache {
	if maxBytes < 0 {
		maxBytes = 0
	}
	shardCount := columnBlockCacheShardCount(maxBytes)
	shards := make([]columnBlockCacheShard, shardCount)
	for i := range shards {
		shards[i].entries = make(map[columnBlockCacheKey]*columnBlockCacheEntry)
	}
	return &columnBlockCache{
		shards:    shards,
		shardMask: uint64(shardCount - 1),
		maxBytes:  maxBytes,
	}
}

var globalColumnBlockCache atomic.Pointer[columnBlockCache]

func init() {
	globalColumnBlockCache.Store(newColumnBlockCache(columnBlockCacheMaxBytesFromEnv()))
}

func activeColumnBlockCache() *columnBlockCache {
	c := globalColumnBlockCache.Load()
	if c == nil || c.maxBytes <= 0 || c.closed.Load() {
		return nil
	}
	return c
}

func setGlobalColumnBlockCacheForTest(cache *columnBlockCache) func() {
	prev := globalColumnBlockCache.Swap(cache)
	return func() {
		globalColumnBlockCache.Store(prev)
	}
}

func (c *columnBlockCache) enabled() bool {
	return c != nil && c.maxBytes > 0 && !c.closed.Load()
}

func (c *columnBlockCache) shardIndex(key columnBlockCacheKey) int {
	if len(c.shards) == 1 {
		return 0
	}
	return int(hashColumnBlockCacheKey(key) & c.shardMask)
}

func (c *columnBlockCache) lookupDict(key columnBlockCacheKey) (*columnBlockCachedDict, bool) {
	if !c.enabled() {
		return nil, false
	}
	shard := &c.shards[c.shardIndex(key)]
	shard.mu.Lock()
	e := shard.entries[key]
	var dict *columnBlockCachedDict
	if e != nil {
		shard.moveToFrontLocked(e)
		dict = e.dict
	}
	shard.mu.Unlock()
	if dict == nil {
		return nil, false
	}
	return dict, true
}

func (c *columnBlockCache) lookupGranule(key columnBlockCacheKey) (*columnBlockCachedGranule, bool) {
	if !c.enabled() {
		return nil, false
	}
	shard := &c.shards[c.shardIndex(key)]
	shard.mu.Lock()
	e := shard.entries[key]
	var granule *columnBlockCachedGranule
	if e != nil {
		shard.moveToFrontLocked(e)
		granule = e.granule
	}
	shard.mu.Unlock()
	if granule == nil {
		return nil, false
	}
	return granule, true
}

func (c *columnBlockCache) getDict(part columnBlockPartKey, colName string, mode uint8) (*columnBlockCachedDict, bool) {
	if !c.enabled() || mode == 0 {
		return nil, false
	}
	key := columnBlockCacheKey{
		part:     part,
		colName:  colName,
		kind:     columnBlockCacheKindDict,
		dictMode: mode,
	}
	if dict, ok := c.lookupDict(key); ok {
		c.hits.Add(1)
		c.dictHits.Add(1)
		return dict, true
	}
	// If only ValuesByCode or only Forward was requested, reuse an already-cached
	// ValuesByCode|Forward superset entry to avoid redundant decompression.
	if mode == columnBlockDictModeValuesByCode || mode == columnBlockDictModeForward {
		supersetKey := key
		supersetKey.dictMode = columnBlockDictModeValuesByCode | columnBlockDictModeForward
		if dict, ok := c.lookupDict(supersetKey); ok {
			c.hits.Add(1)
			c.dictHits.Add(1)
			return dict, true
		}
	}
	c.misses.Add(1)
	c.dictMisses.Add(1)
	return nil, false
}

func (c *columnBlockCache) putDict(part columnBlockPartKey, colName string, mode uint8, dict *columnBlockCachedDict) bool {
	if !c.enabled() || dict == nil || mode == 0 {
		return false
	}
	key := columnBlockCacheKey{
		part:     part,
		colName:  colName,
		kind:     columnBlockCacheKindDict,
		dictMode: mode,
	}
	return c.putEntry(key, dict, nil, dict.approxBytes)
}

func (c *columnBlockCache) getGranule(part columnBlockPartKey, colName string, granuleIdx int32) (*columnBlockCachedGranule, bool) {
	if !c.enabled() || granuleIdx < 0 {
		return nil, false
	}
	key := columnBlockCacheKey{
		part:       part,
		colName:    colName,
		kind:       columnBlockCacheKindGranule,
		granuleIdx: granuleIdx,
	}
	if granule, ok := c.lookupGranule(key); ok {
		c.hits.Add(1)
		c.granuleHits.Add(1)
		return granule, true
	}
	c.misses.Add(1)
	c.granuleMisses.Add(1)
	return nil, false
}

func (c *columnBlockCache) putGranule(part columnBlockPartKey, colName string, granuleIdx int32, granule *columnBlockCachedGranule) bool {
	if !c.enabled() || granule == nil || granuleIdx < 0 {
		return false
	}
	key := columnBlockCacheKey{
		part:       part,
		colName:    colName,
		kind:       columnBlockCacheKindGranule,
		granuleIdx: granuleIdx,
	}
	return c.putEntry(key, nil, granule, granule.approxBytes)
}

func (c *columnBlockCache) putEntry(
	key columnBlockCacheKey,
	dict *columnBlockCachedDict,
	granule *columnBlockCachedGranule,
	entryBytes int64,
) bool {
	if !c.enabled() || entryBytes <= 0 {
		return false
	}
	if entryBytes > c.maxBytes {
		c.rejectedOversize.Add(1)
		return false
	}

	targetIdx := c.shardIndex(key)
	target := &c.shards[targetIdx]

	// Fast path: key already exists and fits within its existing byte slot.
	target.mu.Lock()
	if c.closed.Load() {
		target.mu.Unlock()
		return false
	}
	if existing := target.entries[key]; existing != nil {
		if entryBytes <= existing.bytes {
			delta := entryBytes - existing.bytes
			existing.dict = dict
			existing.granule = granule
			existing.bytes = entryBytes
			target.usedBytes += delta
			c.usedBytes.Add(delta)
			target.moveToFrontLocked(existing)
			target.mu.Unlock()
			return true
		}
		// Remove old smaller entry before reserving space for the larger one.
		target.removeLocked(existing)
		delete(target.entries, key)
		target.usedBytes -= existing.bytes
		c.usedBytes.Add(-existing.bytes)
	}
	target.mu.Unlock()

	if !c.reserveBytes(entryBytes, targetIdx) {
		return false
	}

	target.mu.Lock()
	if c.closed.Load() {
		target.mu.Unlock()
		c.usedBytes.Add(-entryBytes)
		return false
	}
	if existing := target.entries[key]; existing != nil {
		// Another goroutine inserted the same key concurrently.
		oldBytes := existing.bytes
		existing.dict = dict
		existing.granule = granule
		existing.bytes = entryBytes
		target.usedBytes += entryBytes - oldBytes
		// entryBytes was already added by reserveBytes; release oldBytes.
		c.usedBytes.Add(-oldBytes)
		target.moveToFrontLocked(existing)
		target.mu.Unlock()
		return true
	}
	e := &columnBlockCacheEntry{
		key:     key,
		dict:    dict,
		granule: granule,
		bytes:   entryBytes,
	}
	target.pushFrontLocked(e)
	target.entries[key] = e
	target.usedBytes += entryBytes
	target.mu.Unlock()
	return true
}

func (c *columnBlockCache) reserveBytes(need int64, preferredShard int) bool {
	maxPasses := len(c.shards)*2 + 4
	for pass := 0; pass < maxPasses; pass++ {
		if c.closed.Load() {
			return false
		}
		cur := c.usedBytes.Load()
		if cur+need <= c.maxBytes {
			if c.usedBytes.CompareAndSwap(cur, cur+need) {
				return true
			}
			continue
		}
		toFree := (cur + need) - c.maxBytes
		freed := c.evictBytes(toFree, preferredShard)
		if freed == 0 {
			// Recheck once in case concurrent eviction/invalidation freed space.
			cur = c.usedBytes.Load()
			if cur+need <= c.maxBytes && c.usedBytes.CompareAndSwap(cur, cur+need) {
				return true
			}
			return false
		}
	}
	return false
}

func (c *columnBlockCache) evictBytes(targetBytes int64, preferredShard int) int64 {
	var totalFreed int64
	n := len(c.shards)
	// Try preferred shard first, then sweep remaining shards round-robin.
	for attempt := 0; attempt < n && totalFreed < targetBytes; attempt++ {
		var idx int
		if attempt == 0 {
			idx = preferredShard
		} else {
			idx = int(c.evictHand.Add(1) & c.shardMask)
		}
		shard := &c.shards[idx]
		shard.mu.Lock()
		var shardFreed int64
		var shardEvicts uint64
		for shard.tail != nil && totalFreed+shardFreed < targetBytes {
			victim := shard.tail
			shard.removeLocked(victim)
			delete(shard.entries, victim.key)
			shard.usedBytes -= victim.bytes
			shardFreed += victim.bytes
			shardEvicts++
		}
		shard.mu.Unlock()
		if shardFreed > 0 {
			c.usedBytes.Add(-shardFreed)
			c.evictions.Add(shardEvicts)
			totalFreed += shardFreed
		}
	}
	return totalFreed
}

func (c *columnBlockCache) InvalidateSegment(rootDir, namespace string, fileID uint32) int {
	if c == nil || rootDir == "" || namespace == "" || fileID == 0 {
		return 0
	}
	cleanRoot := filepath.Clean(rootDir)
	return c.invalidateMatching(func(k columnBlockCacheKey) bool {
		return k.part.rootDir == cleanRoot && k.part.namespace == namespace && k.part.fileID == fileID
	})
}

func (c *columnBlockCache) InvalidateNamespace(rootDir, namespace string) int {
	if c == nil || rootDir == "" || namespace == "" {
		return 0
	}
	cleanRoot := filepath.Clean(rootDir)
	return c.invalidateMatching(func(k columnBlockCacheKey) bool {
		return k.part.rootDir == cleanRoot && k.part.namespace == namespace
	})
}

func (c *columnBlockCache) InvalidateRoot(rootDir string) int {
	if c == nil || rootDir == "" {
		return 0
	}
	cleanRoot := filepath.Clean(rootDir)
	return c.invalidateMatching(func(k columnBlockCacheKey) bool {
		return k.part.rootDir == cleanRoot
	})
}

func (c *columnBlockCache) invalidateMatching(match func(columnBlockCacheKey) bool) int {
	totalRemoved := 0
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		var freed int64
		removed := 0
		for k, e := range shard.entries {
			if match(k) {
				shard.removeLocked(e)
				delete(shard.entries, k)
				shard.usedBytes -= e.bytes
				freed += e.bytes
				removed++
			}
		}
		shard.mu.Unlock()
		if freed > 0 {
			c.usedBytes.Add(-freed)
		}
		if removed > 0 {
			c.invalidations.Add(uint64(removed))
			totalRemoved += removed
		}
	}
	return totalRemoved
}

func (c *columnBlockCache) Clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		freed := shard.usedBytes
		removed := len(shard.entries)
		clear(shard.entries)
		shard.head = nil
		shard.tail = nil
		shard.usedBytes = 0
		shard.mu.Unlock()
		if freed > 0 {
			c.usedBytes.Add(-freed)
		}
		if removed > 0 {
			c.invalidations.Add(uint64(removed))
		}
	}
}

func (c *columnBlockCache) Close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	c.Clear()
}

func (c *columnBlockCache) Stats() columnBlockCacheStats {
	if c == nil {
		return columnBlockCacheStats{}
	}
	active := 0
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		active += len(shard.entries)
		shard.mu.Unlock()
	}
	return columnBlockCacheStats{
		Hits:             c.hits.Load(),
		Misses:           c.misses.Load(),
		DictHits:         c.dictHits.Load(),
		DictMisses:       c.dictMisses.Load(),
		GranuleHits:      c.granuleHits.Load(),
		GranuleMisses:    c.granuleMisses.Load(),
		Evictions:        c.evictions.Load(),
		Invalidations:    c.invalidations.Load(),
		RejectedOversize: c.rejectedOversize.Load(),
		ActiveEntries:    active,
		UsedBytes:        c.usedBytes.Load(),
		MaxBytes:         c.maxBytes,
	}
}

func invalidateGlobalColumnBlockCacheSegment(rootDir, namespace string, fileID uint32) int {
	return globalColumnBlockCache.Load().InvalidateSegment(rootDir, namespace, fileID)
}

func invalidateGlobalColumnBlockCacheNamespace(rootDir, namespace string) int {
	return globalColumnBlockCache.Load().InvalidateNamespace(rootDir, namespace)
}

func invalidateGlobalColumnBlockCacheRoot(rootDir string) int {
	return globalColumnBlockCache.Load().InvalidateRoot(rootDir)
}

func closeGlobalColumnBlockCache() {
	globalColumnBlockCache.Load().Close()
}
