package db

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func heapCache7153MakeLeafPage(seed byte) []byte {
	return bytes.Repeat([]byte{seed}, page.PageSize)
}

func TestHeapCache7153_LeafPageReadCacheEvictFileIDsReusesBackingWithoutSlabFragmentation(t *testing.T) {
	cache := newLeafPageReadCache(64)
	if cache == nil {
		t.Fatal("newLeafPageReadCache returned nil")
	}

	const fileA uint32 = 101
	const fileB uint32 = 202
	for i := 0; i < 8; i++ {
		cache.store(page.LeafLogPtr{FileID: fileA, Offset: uint64((i + 1) * page.PageSize)}, heapCache7153MakeLeafPage(byte('a'+i)))
		cache.store(page.LeafLogPtr{FileID: fileB, Offset: uint64((i + 1) * page.PageSize)}, heapCache7153MakeLeafPage(byte('A'+i)))
	}
	before := cache.stats()
	if before.Entries != 16 || before.BackingBytes != 16*page.PageSize {
		t.Fatalf("before evict: entries=%d backing=%d, want 16/%d", before.Entries, before.BackingBytes, 16*page.PageSize)
	}

	evictedA := cache.evictFileIDs(map[uint32]struct{}{fileA: {}})
	if evictedA != 8 {
		t.Fatalf("evictFileIDs(fileA)=%d, want 8", evictedA)
	}
	mid := cache.stats()
	if mid.Entries != 8 || mid.BackingBytes != 16*page.PageSize {
		t.Fatalf("after evict(fileA): entries=%d backing=%d, want 8/%d (backing retained for reuse)", mid.Entries, mid.BackingBytes, 16*page.PageSize)
	}
	if _, ok := cache.get(page.LeafLogPtr{FileID: fileA, Offset: page.PageSize}); ok {
		t.Fatal("expected evicted fileA entry to miss")
	}
	if _, ok := cache.get(page.LeafLogPtr{FileID: fileB, Offset: page.PageSize}); !ok {
		t.Fatal("expected retained fileB entry to hit")
	}

	// Regression: 10 partial-eviction/refill rounds on a 1,024-slot (4 MiB)
	// cache retaining one file while evicting/refilling another must reuse
	// existing slot backing instead of pinning fresh 64-page slabs per round.
	const slots = 1024
	const maxBacking = uint64(slots * page.PageSize)
	large := newLeafPageReadCache(slots)
	pageBytes := heapCache7153MakeLeafPage(0x42)

	runtime.GC()
	runtime.GC()
	var baseMS runtime.MemStats
	runtime.ReadMemStats(&baseMS)

	const retainedFile uint32 = 1
	// Populate half the cache with a retained file so slabs stay live.
	for i := 0; i < slots/2; i++ {
		large.store(page.LeafLogPtr{FileID: retainedFile, Offset: uint64((i + 1) * page.PageSize)}, pageBytes)
	}
	for round := 0; round < 10; round++ {
		transientFile := uint32(10 + round)
		for i := 0; i < slots/2; i++ {
			large.store(page.LeafLogPtr{FileID: transientFile, Offset: uint64((i + 1) * page.PageSize)}, pageBytes)
		}
		large.evictFileIDs(map[uint32]struct{}{transientFile: {}})
	}

	st := large.stats()
	if st.BackingBytes > maxBacking {
		t.Fatalf("partial eviction/refill BackingBytes=%d exceeded cache capacity %d", st.BackingBytes, maxBacking)
	}
	runtime.GC()
	runtime.GC()
	var afterMS runtime.MemStats
	runtime.ReadMemStats(&afterMS)
	var delta uint64
	if afterMS.HeapAlloc > baseMS.HeapAlloc {
		delta = afterMS.HeapAlloc - baseMS.HeapAlloc
	}
	// 4 MiB cache backing + slot metadata must stay well below 12 MiB (prior
	// slab-fragmenting implementation retained ~37 MiB across 10 rounds).
	if delta > 12<<20 {
		t.Fatalf("10 partial eviction/refill rounds retained %d bytes (> 12 MiB); slab fragmentation detected", delta)
	}
	runtime.KeepAlive(large)
}

func TestHeapCache7153_LeafPageReadCacheClearAndReleaseBacking(t *testing.T) {
	cache := newLeafPageReadCache(64)
	for i := 0; i < 12; i++ {
		cache.store(page.LeafLogPtr{FileID: 7, Offset: uint64((i + 1) * page.PageSize)}, heapCache7153MakeLeafPage(byte(i)))
	}
	evicted := cache.clearAndReleaseBacking()
	if evicted != 12 {
		t.Fatalf("clearAndReleaseBacking()=%d, want 12", evicted)
	}
	st := cache.stats()
	if st.Entries != 0 || st.BackingBytes != 0 {
		t.Fatalf("after clearAndReleaseBacking: entries=%d backing=%d, want 0/0", st.Entries, st.BackingBytes)
	}

	// Verify cache remains usable and lazily reallocates after clearing.
	ptr := page.LeafLogPtr{FileID: 9, Offset: page.PageSize}
	want := heapCache7153MakeLeafPage(0x5a)
	cache.store(ptr, want)
	got, ok := cache.get(ptr)
	if !ok || !bytes.Equal(got, want) {
		t.Fatalf("expected hit after lazy refill, ok=%v", ok)
	}
}

func TestHeapCache7153_CompactStorageReleasesCacheBackingAndSkipsWritePopulation(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
		LeafPageReadCacheEntries:   256,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Install compact leaf-page log (which must set skipReadCache=true) so outer
	// leaf writes work in standalone backend mode and verify skipReadCache.
	installed, handoff, err := d.installCompactStorageLeafPageLog(CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("installCompactStorageLeafPageLog: %v", err)
	}
	if installed != nil {
		gotLog := d.leafPageLog
		var skip bool
		switch cur := gotLog.(type) {
		case *leafPageLogWithRecordLengthHints:
			skip = cur.skipReadCache
		case *leafPageLogLaneGroup:
			if len(cur.lanes) > 0 {
				if wrapped, ok := cur.lanes[0].(*leafPageLogWithRecordLengthHints); ok {
					skip = wrapped.skipReadCache
				}
			}
		}
		if !skip {
			if handoff != nil {
				_ = handoff.cleanup()
			}
			t.Fatalf("expected compact storage leafPageLog to set skipReadCache=true, got %T skip=%v", gotLog, skip)
		}
	}

	val := bytes.Repeat([]byte("v"), 128)
	b := d.NewBatch()
	for i := 0; i < 400; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k:%06d", i)), val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	// Appends through compact leafPageLog must not have populated leafPageReadCache.
	if st := d.leafPageReadCache.stats(); st.Entries != 0 || st.BackingBytes != 0 {
		t.Fatalf("compact leafPageLog polluted leafPageReadCache: entries=%d backing=%d", st.Entries, st.BackingBytes)
	}
	if handoff != nil {
		if err := handoff.cleanup(); err != nil {
			t.Fatalf("handoff.cleanup: %v", err)
		}
	}

	// Manually populate leafPageReadCache before CompactStorage, then verify
	// CompactStorage releases backing slabs and clears groupedFrameCache.
	d.leafPageReadCache.store(page.LeafLogPtr{FileID: 1, Offset: page.PageSize}, heapCache7153MakeLeafPage(1))
	if st := d.leafPageReadCache.stats(); st.BackingBytes == 0 {
		t.Fatalf("expected non-zero backing bytes before CompactStorage, got %+v", st)
	}

	if _, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}

	afterLeaf := d.leafPageReadCache.stats()
	if afterLeaf.Entries != 0 || afterLeaf.BackingBytes != 0 {
		t.Fatalf("expected CompactStorage to release leafPageReadCache backing, got entries=%d backing=%d", afterLeaf.Entries, afterLeaf.BackingBytes)
	}
	afterGrouped := d.valueLogManager.GroupedFrameCacheDetailedStats()
	if afterGrouped.Entries != 0 || afterGrouped.RetainedBytes != 0 {
		t.Fatalf("expected CompactStorage to clear groupedFrameCache, got entries=%d retained=%d", afterGrouped.Entries, afterGrouped.RetainedBytes)
	}
}

func BenchmarkHeapCache7153_LeafPageReadCacheEvictFileIDs(b *testing.B) {
	cache := newLeafPageReadCache(256)
	pageBytes := heapCache7153MakeLeafPage(0x33)
	ids := map[uint32]struct{}{1: {}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cache.store(page.LeafLogPtr{FileID: 1, Offset: uint64((i%32 + 1) * page.PageSize)}, pageBytes)
		cache.evictFileIDs(ids)
	}
}
