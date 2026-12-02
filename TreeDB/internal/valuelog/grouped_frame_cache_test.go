package valuelog

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func groupedCacheOffsets(lengths ...int) [MaxFrameK + 1]uint32 {
	var offsets [MaxFrameK + 1]uint32
	var off uint32
	for i, n := range lengths {
		offsets[i] = off
		off += uint32(n)
	}
	offsets[len(lengths)] = off
	return offsets
}

func groupedCacheRaw(parts ...[]byte) []byte {
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	raw := make([]byte, 0, total)
	for _, p := range parts {
		raw = append(raw, p...)
	}
	return raw
}

func newTestGroupedCacheFile(entries int, maxRaw int, maxBytes int64) *File {
	f := &File{
		groupedFrameCacheEntries:  entries,
		groupedFrameCacheMaxRaw:   maxRaw,
		groupedFrameCacheMaxBytes: maxBytes,
	}
	f.resetGroupedFrameCacheLocked()
	return f
}

func TestGroupedFrameCache_StateIsolationAndSubValues(t *testing.T) {
	f := newTestGroupedCacheFile(4, 1024, 0)
	raw := groupedCacheRaw([]byte("aa"), []byte("bbb"), []byte("cccc"))
	offsets := groupedCacheOffsets(2, 3, 4)
	if !f.groupedFrameCacheStore(100, false, 3, offsets, raw, false) {
		t.Fatalf("store grouped frame")
	}

	for i, want := range [][]byte{[]byte("aa"), []byte("bbb"), []byte("cccc")} {
		got, _, err, hit := f.groupedFrameCacheReadTo(100, false, 3, &offsets, uint32(len(raw)), i, nil)
		if err != nil {
			t.Fatalf("read sub-value %d: %v", i, err)
		}
		if !hit || !bytes.Equal(got, want) {
			t.Fatalf("sub-value %d hit=%v got=%q want=%q", i, hit, got, want)
		}
	}

	kChangedOffsets := groupedCacheOffsets(2, 7)
	if _, _, err, hit := f.groupedFrameCacheReadTo(100, false, 2, &kChangedOffsets, kChangedOffsets[2], 0, nil); err != nil || hit {
		t.Fatalf("cache hit crossed K identity: hit=%v err=%v", hit, err)
	}
	if _, _, _, hit := f.groupedFrameCacheReadTo(100, true, 3, &offsets, uint32(len(raw)), 0, nil); hit {
		t.Fatalf("cache hit crossed verifyCRC identity")
	}
	if _, _, _, hit := f.groupedFrameCacheReadTo(101, false, 3, &offsets, uint32(len(raw)), 0, nil); hit {
		t.Fatalf("cache hit crossed start identity")
	}
	changedOffsets := groupedCacheOffsets(1, 4, 4)
	if _, _, err, hit := f.groupedFrameCacheReadTo(100, false, 3, &changedOffsets, changedOffsets[3], 0, nil); err != nil || hit {
		t.Fatalf("cache hit crossed offset-table identity: hit=%v err=%v", hit, err)
	}
	changedRawLenOffsets := groupedCacheOffsets(2, 3, 5)
	if _, _, err, hit := f.groupedFrameCacheReadTo(100, false, 3, &changedRawLenOffsets, changedRawLenOffsets[3], 0, nil); err != nil || hit {
		t.Fatalf("cache hit crossed raw-length identity: hit=%v err=%v", hit, err)
	}
	misses := f.groupedFrameCacheDetailedStats().Misses
	invalidOffsets := offsets
	invalidOffsets[2] = invalidOffsets[1] - 1
	if _, _, err, hit := f.groupedFrameCacheReadTo(100, false, 3, &invalidOffsets, offsets[3], 0, nil); !hit || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected invalid current offset state to fail closed, hit=%v err=%v", hit, err)
	}
	if got := f.groupedFrameCacheDetailedStats().Misses; got != misses {
		t.Fatalf("corrupt miss incremented misses: got=%d want=%d", got, misses)
	}
}

func TestGroupedFrameCache_ZeroStartPublishesFingerprintAndHits(t *testing.T) {
	f := newTestGroupedCacheFile(1, 1024, 0)
	raw := []byte("zero")
	offsets := groupedCacheOffsets(len(raw))
	if groupedFrameCacheHash(0, false) != 0 {
		t.Fatalf("zero-start hash changed")
	}
	if !f.groupedFrameCacheStore(0, false, 1, offsets, raw, false) {
		t.Fatalf("store zero-start frame")
	}

	cache := f.groupedFrameCache.Load()
	slot := &cache.shardFor(0, false).slots[0]
	wantFP := groupedFrameCacheHash(0, false) | 1
	if fp := slot.fp.Load(); fp == 0 || fp != wantFP {
		t.Fatalf("zero-start fingerprint=%d want=%d", fp, wantFP)
	}
	got, _, err, hit := f.groupedFrameCacheReadTo(0, false, 1, &offsets, uint32(len(raw)), 0, nil)
	if err != nil || !hit || !bytes.Equal(got, raw) {
		t.Fatalf("zero-start read: hit=%v err=%v got=%q", hit, err, got)
	}
}

func TestGroupedFrameCache_CorruptNonHitPathsFailClosed(t *testing.T) {
	origin := groupedCacheOffsets(4)
	origin[0] = 1
	order := groupedCacheOffsets(2, 2)
	order[2] = 1
	terminal := groupedCacheOffsets(4)

	capZero := newGroupedFrameCache(nil, 1, 1024, 0, nil)
	capZero.shards[0].cap = 0
	unallocated := newGroupedFrameCache(nil, 1, 1024, 0, nil)
	miss := newGroupedFrameCache(nil, 1, 1024, 0, nil)
	valid := groupedCacheOffsets(4)
	if !miss.store(1, false, 1, valid, []byte("data"), false) {
		t.Fatalf("store miss-path frame")
	}

	tests := []struct {
		name    string
		cache   *groupedFrameCache
		k       int
		offsets [MaxFrameK + 1]uint32
		rawLen  uint32
	}{
		{name: "zero-capacity shard", cache: capZero, offsets: origin, k: 1, rawLen: origin[1]},
		{name: "unallocated shard", cache: unallocated, offsets: terminal, k: 1, rawLen: terminal[1] + 1},
		{name: "populated miss", cache: miss, offsets: order, k: 2, rawLen: order[2]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			misses := tt.cache.misses.Load()
			_, _, err, hit := tt.cache.readTo(2, false, tt.k, &tt.offsets, tt.rawLen, 0, nil, nil)
			if !hit || !errors.Is(err, ErrCorrupt) {
				t.Fatalf("corrupt non-hit read did not fail closed: hit=%v err=%v", hit, err)
			}
			if tt.cache.misses.Load() != misses {
				t.Fatalf("corrupt non-hit read incremented misses")
			}
		})
	}
}

func TestGroupedFrameCache_BudgetEvictionReleaseStats(t *testing.T) {
	f := newTestGroupedCacheFile(2, 1024, 96)
	offsets := groupedCacheOffsets(64)
	raw1 := bytes.Repeat([]byte{'a'}, 64)
	raw2 := bytes.Repeat([]byte{'b'}, 64)
	firstStart := int64(1)
	secondStart := int64(2)
	cache := f.ensureGroupedFrameCache()
	for cache.shardFor(secondStart, false) != cache.shardFor(firstStart, false) {
		secondStart++
	}
	if !f.groupedFrameCacheStore(firstStart, false, 1, offsets, raw1, true) {
		t.Fatalf("store first frame")
	}
	if !f.groupedFrameCacheStore(secondStart, false, 1, offsets, raw2, true) {
		t.Fatalf("store second frame")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Entries != 1 {
		t.Fatalf("expected budget eviction to leave one entry, got %d", stats.Entries)
	}
	if stats.RetainedBytes > 96 || stats.RetainedBytes != 64 {
		t.Fatalf("retained bytes=%d want=64 within budget", stats.RetainedBytes)
	}
	if stats.Evictions == 0 {
		t.Fatalf("expected eviction stat")
	}
	if stats.Releases == 0 {
		t.Fatalf("expected pooled release stat")
	}
}

func TestGroupedFrameCache_SkipsOversizeAndBudget(t *testing.T) {
	f := newTestGroupedCacheFile(4, 8, 0)
	offsets := groupedCacheOffsets(16)
	if f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("oversize frame was admitted")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.SkippedOversize == 0 || stats.Entries != 0 {
		t.Fatalf("expected oversize skip without entry: %+v", stats)
	}

	f = newTestGroupedCacheFile(4, 1024, 8)
	if f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("over-budget frame was admitted")
	}
	stats = f.groupedFrameCacheDetailedStats()
	if stats.SkippedBudget == 0 || stats.Entries != 0 {
		t.Fatalf("expected budget skip without entry: %+v", stats)
	}
}

func TestGroupedFrameCache_DoesNotAdmitAfterClose(t *testing.T) {
	f := newTestGroupedCacheFile(2, 1024, 0)
	f.closed.Store(true)
	offsets := groupedCacheOffsets(16)
	if f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), true) {
		t.Fatalf("closed file admitted grouped-frame cache entry")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Entries != 0 || stats.RetainedBytes != 0 {
		t.Fatalf("closed file retained cache state: %+v", stats)
	}
	if cache := f.ensureGroupedFrameCache(); cache != nil {
		t.Fatalf("closed file recreated grouped-frame cache")
	}
}

func TestGroupedFrameCache_InvalidCachedStateFailsClosed(t *testing.T) {
	f := newTestGroupedCacheFile(2, 1024, 0)
	raw := groupedCacheRaw([]byte("good"), []byte("value"))
	offsets := groupedCacheOffsets(4, 5)
	if !f.groupedFrameCacheStore(10, false, 2, offsets, raw, false) {
		t.Fatalf("store grouped frame")
	}

	cache := f.groupedFrameCache.Load()
	shard := cache.shardFor(10, false)
	shard.mu.Lock()
	var slot *groupedFrameCacheSlot
	for i := range shard.slots {
		if shard.slots[i].valid {
			slot = &shard.slots[i]
			break
		}
	}
	if slot == nil {
		shard.mu.Unlock()
		t.Fatalf("expected one entry")
	}
	slot.mu.Lock()
	slot.raw = slot.raw[:len(slot.raw)-1]
	slot.mu.Unlock()
	shard.mu.Unlock()

	_, _, err, hit := f.groupedFrameCacheReadTo(10, false, 2, &offsets, uint32(len(raw)), 1, nil)
	if !hit {
		t.Fatalf("expected corrupt cached state to be detected on hit")
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt, got %v", err)
	}
}

func TestGroupedFrameCache_AfterCloseDoesNotRecreateOrRetain(t *testing.T) {
	f := newTestGroupedCacheFile(2, 1024, 0)
	f.closed.Store(true)
	f.groupedFrameCache.Store(nil)

	raw := bytes.Repeat([]byte{'z'}, 32)
	offsets := groupedCacheOffsets(32)
	if f.groupedFrameCacheStore(1, false, 1, offsets, raw, false) {
		t.Fatalf("closed file admitted grouped-frame cache entry")
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("closed file recreated grouped-frame cache")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Entries != 0 || stats.RetainedBytes != 0 || stats.Stores != 0 {
		t.Fatalf("closed file retained grouped-frame cache state: %+v", stats)
	}
	if _, _, err, hit := f.groupedFrameCacheReadTo(1, false, 1, &offsets, offsets[1], 0, nil); err != nil || hit {
		t.Fatalf("closed file returned cache hit/state: hit=%v err=%v", hit, err)
	}
}

func TestGroupedFrameCache_CloseDoesNotFillProcessScratchPool(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	handle, err := os.CreateTemp(t.TempDir(), "value-log-*.log")
	if err != nil {
		t.Fatal(err)
	}
	f := newTestGroupedCacheFile(1, 1024, 0)
	f.File = handle
	raw := make([]byte, 64)
	if !f.groupedFrameCacheStore(1, false, 1, groupedCacheOffsets(len(raw)), raw, true) {
		t.Fatal("store pooled frame")
	}
	before := DecodeScratchStatsSnapshot()
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	after := DecodeScratchStatsSnapshot()
	if after.SmallPoolEntries != before.SmallPoolEntries {
		t.Fatalf("closed file returned cached frame to process pool: before=%d after=%d", before.SmallPoolEntries, after.SmallPoolEntries)
	}
}

func TestValueLogManager_GroupedFrameCache_CorruptSourceFailsClosedAfterCachedVerifyRead(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}

	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")

	writer, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	writer.SetBlockCompression(BlockCodecSnappy, true)
	ptrs, want := appendCompressedFrameForCacheTests(t, writer, 0, 4)
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = m.Close() }()
	m.SetDisableReadChecksum(false)
	m.SetGroupedFrameCacheEntries(4)

	f := m.files[fileID]
	f.remapToFileSize()
	got, err := m.ReadUnsafe(ptrs[0])
	if err != nil {
		t.Fatalf("warm verified read: %v", err)
	}
	if !bytes.Equal(got, want[0]) {
		t.Fatalf("warm read mismatch")
	}
	if hits, _, entries, _ := f.groupedFrameCacheStats(); entries == 0 || hits != 0 {
		t.Fatalf("expected verified warm read to populate cache without hit: hits=%d entries=%d", hits, entries)
	}

	fh, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open for corrupt: %v", err)
	}
	corruptAt := int64(ptrs[0].Offset-4) + HeaderSize + FrameHeaderSize
	var one [1]byte
	if _, err := fh.ReadAt(one[:], corruptAt); err != nil {
		_ = fh.Close()
		t.Fatalf("read corrupt byte: %v", err)
	}
	one[0] ^= 0x80
	if _, err := fh.WriteAt(one[:], corruptAt); err != nil {
		_ = fh.Close()
		t.Fatalf("write corrupt byte: %v", err)
	}
	if err := fh.Sync(); err != nil {
		_ = fh.Close()
		t.Fatalf("sync corrupt byte: %v", err)
	}
	if err := fh.Close(); err != nil {
		t.Fatalf("close corrupt writer: %v", err)
	}

	_, err = m.ReadUnsafe(ptrs[1])
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("cached verified read masked source corruption: err=%v", err)
	}
}

func TestGroupedFrameCache_ReadMissDoesNotCreateIdleCache(t *testing.T) {
	f := &File{
		groupedFrameCacheEntries:  4,
		groupedFrameCacheMaxRaw:   1024,
		groupedFrameCacheMaxBytes: 1024,
	}
	offsets := groupedCacheOffsets(16)
	if got, _, err, hit := f.groupedFrameCacheReadTo(1, false, 1, &offsets, offsets[1], 0, nil); err != nil || hit || got != nil {
		t.Fatalf("idle read should miss without value: hit=%v err=%v got=%q", hit, err, got)
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("read miss created grouped cache")
	}
	if stats := f.groupedFrameCacheDetailedStats(); stats != (GroupedFrameCacheStats{}) {
		t.Fatalf("read miss retained stats: %+v", stats)
	}
	if !f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("store after idle read miss")
	}
	if stats := f.groupedFrameCacheDetailedStats(); stats.Stores != 1 || stats.Entries != 1 || stats.Capacity != 4 {
		t.Fatalf("expected live cache stats after store, got %+v", stats)
	}
}

func TestGroupedFrameCache_StatsDoesNotCreateIdleCache(t *testing.T) {
	f := &File{
		groupedFrameCacheEntries:  4,
		groupedFrameCacheMaxRaw:   1024,
		groupedFrameCacheMaxBytes: 1024,
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("new file unexpectedly has grouped cache")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats != (GroupedFrameCacheStats{}) {
		t.Fatalf("idle stats should be zero, got %+v", stats)
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("stats created grouped cache")
	}
	offsets := groupedCacheOffsets(16)
	if !f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("store after idle stats")
	}
	if stats = f.groupedFrameCacheDetailedStats(); stats.Stores != 1 || stats.Entries != 1 || stats.Capacity != 4 {
		t.Fatalf("expected live cache stats after store, got %+v", stats)
	}
}

func TestGroupedFrameCache_AllocatesShardSlotsLazily(t *testing.T) {
	f := newTestGroupedCacheFile(2048, 1024, 0)
	cache := f.ensureGroupedFrameCache()
	if cache == nil {
		t.Fatalf("expected grouped cache")
	}
	if len(cache.shards) == 0 {
		t.Fatalf("expected logical shards")
	}
	for i := range cache.shards {
		if len(cache.shards[i].slots) != 0 {
			t.Fatalf("shard %d allocated slots before admission", i)
		}
	}

	offsets := groupedCacheOffsets(16)
	if !f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("store grouped frame")
	}
	allocatedShards := 0
	allocatedSlots := 0
	for i := range cache.shards {
		if len(cache.shards[i].slots) > 0 {
			allocatedShards++
			allocatedSlots += len(cache.shards[i].slots)
		}
	}
	if allocatedShards != 1 {
		t.Fatalf("allocatedShards=%d want 1", allocatedShards)
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Entries != 1 || stats.Capacity != 2048 {
		t.Fatalf("unexpected stats after first admission: %+v", stats)
	}
	if stats.AllocatedShards != allocatedShards || stats.AllocatedSlots != allocatedSlots {
		t.Fatalf("allocated stats=%d/%d want %d/%d", stats.AllocatedShards, stats.AllocatedSlots, allocatedShards, allocatedSlots)
	}
	if stats.AllocatedSlots >= stats.Capacity {
		t.Fatalf("lazy allocation did not reduce slots: allocated=%d capacity=%d", stats.AllocatedSlots, stats.Capacity)
	}
}

func TestGroupedFrameCache_BudgetSkipDoesNotAllocateColdShard(t *testing.T) {
	f := newTestGroupedCacheFile(2048, 1024, 64)
	cache := f.ensureGroupedFrameCache()
	if cache == nil {
		t.Fatalf("expected grouped cache")
	}
	firstStart := int64(1)
	firstShard := cache.shardFor(firstStart, false)
	coldStart := firstStart + 1
	for cache.shardFor(coldStart, false) == firstShard {
		coldStart++
	}

	firstOffsets := groupedCacheOffsets(64)
	if !f.groupedFrameCacheStore(firstStart, false, 1, firstOffsets, bytes.Repeat([]byte{'x'}, 64), false) {
		t.Fatalf("store first grouped frame")
	}
	before := f.groupedFrameCacheDetailedStats()
	if before.AllocatedShards != 1 || before.AllocatedSlots == 0 || before.RetainedBytes != 64 {
		t.Fatalf("unexpected stats after first admission: %+v", before)
	}

	coldOffsets := groupedCacheOffsets(16)
	if f.groupedFrameCacheStore(coldStart, false, 1, coldOffsets, bytes.Repeat([]byte{'y'}, 16), false) {
		t.Fatalf("over-budget cold shard was admitted")
	}
	after := f.groupedFrameCacheDetailedStats()
	if after.SkippedBudget == before.SkippedBudget {
		t.Fatalf("expected budget skip, before=%+v after=%+v", before, after)
	}
	if after.AllocatedShards != before.AllocatedShards || after.AllocatedSlots != before.AllocatedSlots {
		t.Fatalf("budget skip allocated cold shard slots: before=%+v after=%+v", before, after)
	}
	if coldShard := cache.shardFor(coldStart, false); len(coldShard.slots) != 0 || coldShard.allocated.Load() {
		t.Fatalf("cold shard allocated on budget skip: allocated=%v slots=%d", coldShard.allocated.Load(), len(coldShard.slots))
	}
}

func TestGroupedFrameCache_ConfigSettersDoNotCreateIdleCache(t *testing.T) {
	f := &File{}
	f.setGroupedFrameCacheEntries(4)
	f.setGroupedFrameCacheMaxRawBytes(1024)
	f.setGroupedFrameCacheMaxBytes(1024)
	f.setGroupedFrameCacheBudget(newGroupedFrameCacheBudget(2048))
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("config setters created grouped cache")
	}
	if stats := f.groupedFrameCacheDetailedStats(); stats != (GroupedFrameCacheStats{}) {
		t.Fatalf("idle stats should remain zero after config setters, got %+v", stats)
	}
	offsets := groupedCacheOffsets(16)
	if !f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("store after idle config setters")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Stores != 1 || stats.Entries != 1 || stats.Capacity != 4 || stats.BudgetBytes != 2048 {
		t.Fatalf("expected configured live cache after store, got %+v", stats)
	}
}

func TestGroupedFrameCache_StatsConcurrentAdmissions(t *testing.T) {
	f := newTestGroupedCacheFile(16, 1024, 1024)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = f.groupedFrameCacheDetailedStats()
			}
		}
	}()
	for i := 0; i < 1000; i++ {
		raw := bytes.Repeat([]byte{byte(i)}, 32)
		offsets := groupedCacheOffsets(32)
		_ = f.groupedFrameCacheStore(int64(i), false, 1, offsets, raw, false)
	}
	close(stop)
	wg.Wait()
}

func TestGroupedFrameCache_ConcurrentReadsAndEvictions(t *testing.T) {
	f := newTestGroupedCacheFile(8, 1024, 96)
	baseRaw := groupedCacheRaw([]byte("left"), []byte("right"))
	baseOffsets := groupedCacheOffsets(4, 5)
	if !f.groupedFrameCacheStore(1, false, 2, baseOffsets, append([]byte(nil), baseRaw...), false) {
		t.Fatalf("store base frame")
	}
	if got, _, err, hit := f.groupedFrameCacheReadTo(1, false, 2, &baseOffsets, uint32(len(baseRaw)), 0, nil); err != nil || !hit || !bytes.Equal(got, []byte("left")) {
		t.Fatalf("warm cache hit failed: hit=%v err=%v got=%q", hit, err, got)
	}
	if _, _, err, hit := f.groupedFrameCacheReadTo(2, false, 2, &baseOffsets, uint32(len(baseRaw)), 0, nil); err != nil || hit {
		t.Fatalf("expected deterministic cache miss before concurrent phase: hit=%v err=%v", hit, err)
	}

	cache := f.ensureGroupedFrameCache()
	baseShard := cache.shardFor(1, false)
	evictStarts := make([]int64, 0, 200)
	for start := int64(100); len(evictStarts) < cap(evictStarts); start++ {
		if cache.shardFor(start, false) == baseShard {
			evictStarts = append(evictStarts, start)
		}
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				got, _, err, hit := f.groupedFrameCacheReadTo(1, false, 2, &baseOffsets, uint32(len(baseRaw)), i&1, nil)
				if err != nil {
					t.Errorf("cache read: %v", err)
					return
				}
				if hit {
					want := []byte("left")
					if i&1 == 1 {
						want = []byte("right")
					}
					if !bytes.Equal(got, want) {
						t.Errorf("cache value mismatch got=%q want=%q", got, want)
						return
					}
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i, start := range evictStarts {
			raw := bytes.Repeat([]byte{byte(i)}, 32)
			offsets := groupedCacheOffsets(32)
			_ = f.groupedFrameCacheStore(start, false, 1, offsets, raw, false)
		}
	}()
	wg.Wait()

	stats := f.groupedFrameCacheDetailedStats()
	if stats.Hits == 0 || stats.Misses == 0 || stats.Evictions == 0 {
		t.Fatalf("expected mixed hits/misses/evictions, got %+v", stats)
	}
	if stats.RetainedBytes > stats.BudgetBytes && stats.BudgetBytes > 0 {
		t.Fatalf("retained bytes exceed budget: %+v", stats)
	}
}

func BenchmarkGroupedFrameCache_PeerEvictSparseShards(b *testing.B) {
	// Populate a cache with 512 allocated shards where almost all shards are
	// empty (evicted) and only a handful of shards retain live entries, matching
	// sparse peer eviction under a saturated manager byte budget.
	const totalEntries = 2048
	const rawSize = 1024
	f := newTestGroupedCacheFile(totalEntries, 4096, 1<<30)
	cache := f.ensureGroupedFrameCache()
	offsets := groupedCacheOffsets(rawSize)

	// Allocate every shard by storing one entry per shard, then clear all but 2 shards.
	seen := make([]bool, len(cache.shards))
	remaining := len(cache.shards)
	for start := int64(1); remaining > 0; start++ {
		s := cache.shardFor(start, false)
		idx := int(groupedFrameCacheHash(start, false) & uint64(len(cache.shards)-1))
		if seen[idx] {
			continue
		}
		seen[idx] = true
		remaining--
		raw := make([]byte, rawSize)
		if !cache.store(start, false, 1, offsets, raw, false) {
			b.Fatalf("failed to seed shard %d (ptr=%p)", idx, s)
		}
	}
	for i := range cache.shards {
		if i == 0 || i == len(cache.shards)/2 {
			continue
		}
		_ = cache.tryEvictOldestFromShard(i)
	}

	m := &Manager{
		files: map[uint32]*File{1: f},
	}

	// Keep the 2 populated shards refilled on eviction so evictGroupedFrameCacheBytes
	// always scans across hundreds of empty allocated shards.
	seedStarts := make([]int64, 0, 2)
	for start := int64(1); len(seedStarts) < 2; start++ {
		idx := int(groupedFrameCacheHash(start, false) & uint64(len(cache.shards)-1))
		if (len(seedStarts) == 0 && idx == 0) || (len(seedStarts) == 1 && idx == len(cache.shards)/2) {
			seedStarts = append(seedStarts, start)
		}
	}
	reusableRaw := make([]byte, rawSize)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.evictGroupedFrameCacheBytes(nil, rawSize)
		// Refill the sparse live shards so the next eviction scan stays sparse.
		_ = cache.store(seedStarts[i&1], false, 1, offsets, reusableRaw, false)
	}
}

func TestGroupedFrameCache_ShardLiveCountExact(t *testing.T) {
	assertLiveCounts := func(c *groupedFrameCache, label string) {
		t.Helper()
		totalLive := 0
		for i := range c.shards {
			s := &c.shards[i]
			s.mu.Lock()
			actual := 0
			for j := range s.slots {
				if s.slots[j].valid {
					actual++
				}
			}
			got := int(s.liveCount.Load())
			s.mu.Unlock()
			if got != actual {
				t.Fatalf("%s: shard %d liveCount=%d want %d", label, i, got, actual)
			}
			totalLive += actual
		}
		if stats := c.stats(); stats.Entries != totalLive {
			t.Fatalf("%s: stats.Entries=%d want %d", label, stats.Entries, totalLive)
		}
	}

	// Single shard with 2 slots to exercise store, replace, capacity evict,
	// peer evict, and clear deterministically.
	f := newTestGroupedCacheFile(2, 1024, 1024)
	c := f.ensureGroupedFrameCache()
	offsets := groupedCacheOffsets(16)
	raw := bytes.Repeat([]byte{0x61}, 16)

	assertLiveCounts(c, "initial")

	// Store 1
	if !c.store(1, false, 1, offsets, append([]byte(nil), raw...), false) {
		t.Fatalf("store 1 failed")
	}
	assertLiveCounts(c, "after store 1")

	// Replace same key (must evict old slot and add new slot -> net 1)
	if !c.store(1, false, 1, offsets, append([]byte(nil), raw...), false) {
		t.Fatalf("replace 1 failed")
	}
	assertLiveCounts(c, "after replace 1")

	// Store 2 (fills shard)
	if !c.store(2, false, 1, offsets, append([]byte(nil), raw...), false) {
		t.Fatalf("store 2 failed")
	}
	assertLiveCounts(c, "after store 2")

	// Store 3 (evicts oldest in full shard -> net 2)
	if !c.store(3, false, 1, offsets, append([]byte(nil), raw...), false) {
		t.Fatalf("store 3 failed")
	}
	assertLiveCounts(c, "after store 3 (capacity evict)")

	// Peer evict via tryEvictOldestFromShard
	evictedBytes := 0
	for i := range c.shards {
		if got := c.tryEvictOldestFromShard(i); got > 0 {
			evictedBytes += got
		}
	}
	if evictedBytes == 0 {
		t.Fatalf("expected peer evict to free bytes")
	}
	assertLiveCounts(c, "after peer evict")

	// Clear must zero all shard liveCounts
	c.clear()
	assertLiveCounts(c, "after clear")
	for i := range c.shards {
		if got := c.shards[i].liveCount.Load(); got != 0 {
			t.Fatalf("after clear: shard %d liveCount=%d want 0", i, got)
		}
	}
	// Evicting from empty allocated shards must return 0 immediately.
	for i := range c.shards {
		if got := c.tryEvictOldestFromShard(i); got != 0 {
			t.Fatalf("expected 0 from empty shard %d, got %d", i, got)
		}
	}
}

func TestGroupedFrameCacheReadByOffsetTo_VerifySemanticsAndValidation(t *testing.T) {
	c := newGroupedFrameCache(nil, 8, 64<<10, 0, nil)
	var offsets [MaxFrameK + 1]uint32
	offsets[0] = 0
	offsets[1] = 5
	offsets[2] = 11
	raw := []byte("helloworld!")
	const start int64 = 128
	const expectedRecordLen uint32 = 4096

	ptrSub0 := page.ValuePtr{
		Offset: uint64(start + 4),
		Length: page.ValuePtrMarkGrouped(expectedRecordLen, 0),
	}
	ptrSub1 := page.ValuePtr{
		Offset: uint64(start + 4),
		Length: page.ValuePtrMarkGrouped(expectedRecordLen, 1),
	}

	// 1. Unverified slot satisfies verifyCRC=false, but NOT verifyCRC=true.
	if !c.storeWithRecordLen(start, false, expectedRecordLen, 2, offsets, append([]byte(nil), raw...), false) {
		t.Fatal("storeWithRecordLen(verifyCRC=false) failed")
	}
	if got, _, err, hit := c.readByOffsetTo(start, false, ptrSub0, 0, nil, nil); !hit || err != nil || string(got) != "hello" {
		t.Fatalf("unverified readByOffsetTo(false)=(%q, err=%v, hit=%v) want (%q, nil, true)", got, err, hit, "hello")
	}
	if _, _, err, hit := c.readByOffsetTo(start, true, ptrSub0, 0, nil, nil); hit || err != nil {
		t.Fatalf("unverified slot must not satisfy verifyCRC=true: err=%v hit=%v", err, hit)
	}

	// 2. Verified slot satisfies verifyCRC=false, while verifyCRC=true always
	// misses readByOffsetTo so the caller verifies the on-disk record CRC32.
	c.clear()
	if !c.storeWithRecordLen(start, true, expectedRecordLen, 2, offsets, append([]byte(nil), raw...), false) {
		t.Fatal("storeWithRecordLen(verifyCRC=true) failed")
	}
	if _, _, err, hit := c.readByOffsetTo(start, true, ptrSub1, 1, nil, nil); hit || err != nil {
		t.Fatalf("verified readByOffsetTo(true)=(err=%v, hit=%v) want (nil, false)", err, hit)
	}
	if got, _, err, hit := c.readByOffsetTo(start, false, ptrSub0, 0, nil, nil); !hit || err != nil || string(got) != "hello" {
		t.Fatalf("verified readByOffsetTo(false)=(%q, err=%v, hit=%v) want (%q, nil, true)", got, err, hit, "hello")
	}

	// 3. Mismatched record length hint returns ErrCorrupt.
	badLenPtr := page.ValuePtr{
		Offset: uint64(start + 4),
		Length: page.ValuePtrMarkGrouped(expectedRecordLen+16, 0),
	}
	if _, _, err, hit := c.readByOffsetTo(start, false, badLenPtr, 0, nil, nil); !hit || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("mismatched record length hint=(err=%v, hit=%v) want (ErrCorrupt, true)", err, hit)
	}

	// 4. Out-of-range subIndex returns ErrCorrupt.
	if _, _, err, hit := c.readByOffsetTo(start, false, ptrSub0, 2, nil, nil); !hit || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range subIndex=(err=%v, hit=%v) want (ErrCorrupt, true)", err, hit)
	}

	// 5. Legacy slot without expectedRecordLen (0) misses cleanly.
	c.clear()
	if !c.store(start, true, 2, offsets, append([]byte(nil), raw...), false) {
		t.Fatal("legacy store failed")
	}
	if _, _, err, hit := c.readByOffsetTo(start, false, ptrSub0, 0, nil, nil); hit || err != nil {
		t.Fatalf("legacy slot without expectedRecordLen=(err=%v, hit=%v) want (nil, false)", err, hit)
	}
}
