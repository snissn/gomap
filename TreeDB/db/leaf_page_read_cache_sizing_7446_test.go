package db

import (
	"bytes"
	"encoding/binary"
	"testing"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

func leafCache7446MakePage(seed uint64) []byte {
	buf := make([]byte, page.PageSize)
	for off := 0; off < len(buf); off += 8 {
		binary.LittleEndian.PutUint64(buf[off:], seed^uint64(off)*0x9e3779b97f4a7c15)
	}
	return buf
}

func TestLeafPageReadCache7446_DefaultSizingAndMetadataOverhead(t *testing.T) {
	prev := LeafPageReadCacheEntries
	LeafPageReadCacheEntries = defaultLeafPageReadCacheEntries
	t.Cleanup(func() {
		LeafPageReadCacheEntries = prev
	})
	t.Setenv(LeafPageReadCacheEntriesEnvKey, "")

	got := configuredLeafPageReadCacheEntries(0)
	slotSize := unsafe.Sizeof(leafPageReadCacheSlot{})
	bucketSize := unsafe.Sizeof(leafPageReadCacheBucket{})
	keySize := unsafe.Sizeof(leafPageReadCacheKey{})
	metaBytes := uint64(got)*uint64(slotSize) + uint64((got+leafPageReadCacheWays-1)/leafPageReadCacheWays)*uint64(bucketSize)
	t.Logf("defaultEntries=%d slotSize=%dB bucketSize=%dB keySize=%dB eagerMetaBytes=%d (%.2f MiB)",
		got, slotSize, bucketSize, keySize, metaBytes, float64(metaBytes)/(1<<20))

	if got != 8192 {
		t.Fatalf("configuredLeafPageReadCacheEntries(0)=%d, want 8192", got)
	}
	if slotSize > 144 {
		t.Fatalf("leafPageReadCacheSlot size=%dB (>144B); expected lazy cowCert slab + compact layout", slotSize)
	}
	if metaBytes > 2<<20 {
		t.Fatalf("default eager metadata=%d bytes (%.2f MiB), want <= 2 MiB", metaBytes, float64(metaBytes)/(1<<20))
	}
	const semanticEntries = 65536
	semanticMetaBytes := uint64(semanticEntries)*uint64(slotSize) + uint64((semanticEntries+leafPageReadCacheWays-1)/leafPageReadCacheWays)*uint64(bucketSize)
	if semanticMetaBytes > 10<<20 {
		t.Fatalf("semantic(65536) eager metadata=%d bytes (%.2f MiB), want <= 10 MiB", semanticMetaBytes, float64(semanticMetaBytes)/(1<<20))
	}

	// Small DB must lazily allocate only the backing slabs it actually populates.
	cache := newLeafPageReadCache(got)
	if st := cache.stats(); st.Capacity != uint64(got) || st.Entries != 0 || st.BackingBytes != 0 {
		t.Fatalf("fresh default cache stats=%+v, want capacity=%d entries=0 backing=0", st, got)
	}
	const smallPages = 64
	leaf := leafCache7446MakePage(1)
	for i := 0; i < smallPages; i++ {
		cache.storeWrite(page.LeafLogPtr{FileID: 3, Offset: uint64((i + 1) * page.PageSize)}, leaf)
	}
	st := cache.stats()
	if st.Entries != smallPages || st.BackingBytes != smallPages*page.PageSize {
		t.Fatalf("small DB cache stats: entries=%d backing=%d, want %d/%d", st.Entries, st.BackingBytes, smallPages, smallPages*page.PageSize)
	}
	if st.BackingBytes > 1<<20 {
		t.Fatalf("small DB backing=%d (>1 MiB)", st.BackingBytes)
	}

	// clearAndReleaseBacking must release all backing slabs cleanly.
	evicted := cache.clearAndReleaseBacking()
	if evicted != smallPages {
		t.Fatalf("clearAndReleaseBacking()=%d, want %d", evicted, smallPages)
	}
	afterClear := cache.stats()
	if afterClear.Entries != 0 || afterClear.BackingBytes != 0 {
		t.Fatalf("after clearAndReleaseBacking: entries=%d backing=%d, want 0/0", afterClear.Entries, afterClear.BackingBytes)
	}
}

func TestLeafPageReadCache7446_WorkingSet48kMissRate(t *testing.T) {
	const (
		workingSet = 48000 // ~187.5 MiB leaf working set (1M-doc scale)
		rounds     = 3
	)
	limits := valuelog.COWReadLimits{MaxRecordBytes: 64 << 20, MaxRawBytes: 64 << 20, MaxValueBytes: 64 << 20}
	ptrs := make([]page.LeafLogPtr, workingSet)
	templates := make([][]byte, 64)
	for i := range templates {
		templates[i] = leafCache7446MakePage(uint64(i + 1))
	}
	for i := 0; i < workingSet; i++ {
		ptrs[i] = page.LeafLogPtr{FileID: 7, Offset: uint64((i + 1) * page.PageSize)}
	}
	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{RecordBytes: 1024, RawBytes: 4096, ValueBytes: 4096, Compressed: true},
		identity: rootpublication.StableIdentity{Platform: "test", VolumeID: 1, ObjectID: [16]byte{1}},
		valid:    true,
	}

	runWorkload := func(capacity int) (steadyMissRate float64, st leafPageReadCacheStats) {
		cache := newLeafPageReadCache(capacity)
		for i := 0; i < workingSet; i++ {
			cache.storeWrite(ptrs[i], templates[i%len(templates)])
		}
		var dst [page.PageSize]byte
		var steadyHits, steadyMisses uint64
		for round := 0; round < rounds; round++ {
			for i := 0; i < workingSet; i++ {
				leaf := templates[i%len(templates)]
				if _, _, _, hit := cache.getToWithCOWPolicy(ptrs[i], dst[:0], true, limits); hit {
					if round > 0 {
						steadyHits++
					}
					continue
				}
				if round > 0 {
					steadyMisses++
				}
				if _, err := admitVerifiedCachedLeafPageWithShape(cache, ptrs[i], leaf, true, limits, cert); err != nil {
					t.Fatalf("admitVerifiedCachedLeafPageWithShape: %v", err)
				}
			}
		}
		return float64(steadyMisses) / float64(steadyHits+steadyMisses), cache.stats()
	}

	const semanticEntries = 65536
	miss8k, st8k := runWorkload(8192)
	missSemantic, stSemantic := runWorkload(semanticEntries)
	t.Logf("8192 on 48k working set:         steadyMissRate=%.2f%% evictions=%d backingMiB=%.1f",
		miss8k*100, st8k.Evictions, float64(st8k.BackingBytes)/(1<<20))
	t.Logf("semantic(%d) on 48k working set: steadyMissRate=%.2f%% evictions=%d backingMiB=%.1f",
		semanticEntries, missSemantic*100, stSemantic.Evictions, float64(stSemantic.BackingBytes)/(1<<20))

	if miss8k <= 0.80 {
		t.Fatalf("8192 steady miss rate=%.2f%% on 48k working set, expected >80%%", miss8k*100)
	}
	if missSemantic >= 0.20 {
		t.Fatalf("semantic(%d) steady miss rate=%.2f%% on 48k working set, want <20%% (4-way Poisson bound at 73%% load)", semanticEntries, missSemantic*100)
	}
	if missSemantic*4 >= miss8k {
		t.Fatalf("expected >4x miss-rate reduction: 8192=%.2f%% semantic(%d)=%.2f%%", miss8k*100, semanticEntries, missSemantic*100)
	}
}

func TestLeafPageReadCache7446_FusedAdmitMatchesSemantics(t *testing.T) {
	limits := valuelog.COWReadLimits{MaxRecordBytes: 64 << 20, MaxRawBytes: 64 << 20, MaxValueBytes: 64 << 20}
	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{RecordBytes: 1024, RawBytes: 4096, ValueBytes: 4096, Compressed: true},
		identity: rootpublication.StableIdentity{Platform: "test", VolumeID: 1, ObjectID: [16]byte{9}},
		valid:    true,
	}

	cache := newLeafPageReadCache(64)
	ptrA := page.LeafLogPtr{FileID: 11, Offset: page.PageSize}
	pageA := leafCache7446MakePage(101)
	pageWrong := leafCache7446MakePage(202)

	// 1. Existing write-origin entry upgraded in-place on byte-identical admit.
	cache.storeWrite(ptrA, pageA)
	admitted, err := admitVerifiedCachedLeafPageWithShape(cache, ptrA, pageWrong, true, limits, cert)
	if err != nil || admitted {
		t.Fatalf("byte-mismatched upgrade: admitted=%v err=%v, want false/nil", admitted, err)
	}
	admitted, err = admitVerifiedCachedLeafPageWithShape(cache, ptrA, pageA, true, limits, cert)
	if err != nil || !admitted {
		t.Fatalf("byte-identical upgrade: admitted=%v err=%v, want true/nil", admitted, err)
	}
	var dst [page.PageSize]byte
	got, _, _, hit := cache.getToWithCOWPolicy(ptrA, dst[:0], true, limits)
	if !hit || !bytes.Equal(got, pageA) {
		t.Fatalf("expected verified hit after upgrade, hit=%v", hit)
	}

	// 2. Cold miss preserves repeated-miss probation: 1st miss skips, 2nd miss admits.
	ptrB := page.LeafLogPtr{FileID: 11, Offset: 2 * page.PageSize}
	pageB := leafCache7446MakePage(303)
	admitted, err = admitVerifiedCachedLeafPageWithShape(cache, ptrB, pageB, false, valuelog.COWReadLimits{}, cert)
	if err != nil || admitted {
		t.Fatalf("first cold miss: admitted=%v err=%v, want false/nil (probation)", admitted, err)
	}
	admitted, err = admitVerifiedCachedLeafPageWithShape(cache, ptrB, pageB, false, valuelog.COWReadLimits{}, cert)
	if err != nil || !admitted {
		t.Fatalf("second cold miss: admitted=%v err=%v, want true/nil", admitted, err)
	}
	gotB, _, _, hitB := cache.getToWithRecordPolicy(ptrB, dst[:0], true)
	if !hitB || !bytes.Equal(gotB, pageB) {
		t.Fatalf("expected verified hit after second-miss admit, hit=%v", hitB)
	}

	// 3. evictFileIDs invalidates entries while preserving backing for refill.
	backingBefore := cache.stats().BackingBytes
	if evicted := cache.evictFileID(11); evicted != 2 {
		t.Fatalf("evictFileID(11)=%d, want 2", evicted)
	}
	if cache.stats().BackingBytes != backingBefore {
		t.Fatalf("evictFileID changed BackingBytes: got %d want %d", cache.stats().BackingBytes, backingBefore)
	}
	if _, _, _, hit := cache.getToWithRecordPolicy(ptrB, dst[:0], true); hit {
		t.Fatal("expected miss after evictFileID")
	}
}

func BenchmarkLeafPageReadCache7446_WorkingSet48k(b *testing.B) {
	const workingSet = 48000 // ~187.5 MiB leaf working set (1M-doc scale)
	limits := valuelog.COWReadLimits{MaxRecordBytes: 64 << 20, MaxRawBytes: 64 << 20, MaxValueBytes: 64 << 20}
	ptrs := make([]page.LeafLogPtr, workingSet)
	templates := make([][]byte, 64)
	for i := range templates {
		templates[i] = leafCache7446MakePage(uint64(i + 1))
	}
	for i := 0; i < workingSet; i++ {
		ptrs[i] = page.LeafLogPtr{FileID: 7, Offset: uint64((i + 1) * page.PageSize)}
	}
	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{RecordBytes: 1024, RawBytes: 4096, ValueBytes: 4096, Compressed: true},
		identity: rootpublication.StableIdentity{Platform: "test", VolumeID: 1, ObjectID: [16]byte{1}},
		valid:    true,
	}

	b.Run("default_entries", func(b *testing.B) {
		cache := newLeafPageReadCache(defaultLeafPageReadCacheEntries)
		var dst [page.PageSize]byte
		for i := 0; i < workingSet; i++ {
			leaf := templates[i%len(templates)]
			cache.storeWrite(ptrs[i], leaf)
			_, _ = admitVerifiedCachedLeafPageWithShape(cache, ptrs[i], leaf, true, limits, cert)
		}
		var hits, misses uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx := (i * 1009) % workingSet
			if _, _, _, hit := cache.getToWithCOWPolicy(ptrs[idx], dst[:0], true, limits); hit {
				hits++
				continue
			}
			misses++
			_, _ = admitVerifiedCachedLeafPageWithShape(cache, ptrs[idx], templates[idx%len(templates)], true, limits, cert)
		}
		b.StopTimer()
		if total := hits + misses; total > 0 {
			b.ReportMetric(100*float64(misses)/float64(total), "miss_%")
		}
		b.ReportMetric(float64(cache.stats().BackingBytes)/(1<<20), "backing_MiB")
		b.ReportMetric(float64(defaultLeafPageReadCacheEntries), "cap_entries")
	})
}

func BenchmarkLeafPageReadCache7446_AdmitMissPath(b *testing.B) {
	limits := valuelog.COWReadLimits{MaxRecordBytes: 64 << 20, MaxRawBytes: 64 << 20, MaxValueBytes: 64 << 20}
	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{RecordBytes: 1024, RawBytes: 4096, ValueBytes: 4096, Compressed: true},
		identity: rootpublication.StableIdentity{Platform: "test", VolumeID: 1, ObjectID: [16]byte{1}},
		valid:    true,
	}
	leaf := leafCache7446MakePage(99)

	b.Run("cold_miss_probation_and_admit", func(b *testing.B) {
		cache := newLeafPageReadCache(1024)
		// Pre-populate backing slabs so steady-state measures admission CPU/allocs, not slab creation.
		for i := 0; i < 1024; i++ {
			cache.storeWrite(page.LeafLogPtr{FileID: 1, Offset: uint64((i + 1) * page.PageSize)}, leaf)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ptr := page.LeafLogPtr{FileID: 2, Offset: uint64((i + 1) * page.PageSize)}
			_, _ = admitVerifiedCachedLeafPageWithShape(cache, ptr, leaf, false, valuelog.COWReadLimits{}, cert)
			_, _ = admitVerifiedCachedLeafPageWithShape(cache, ptr, leaf, false, valuelog.COWReadLimits{}, cert)
		}
	})

	b.Run("upgrade_existing_with_shape", func(b *testing.B) {
		cache := newLeafPageReadCache(1024)
		ptr := page.LeafLogPtr{FileID: 3, Offset: page.PageSize}
		cache.storeWrite(ptr, leaf)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			admitted, err := admitVerifiedCachedLeafPageWithShape(cache, ptr, leaf, true, limits, cert)
			if err != nil || !admitted {
				b.Fatalf("admit: admitted=%v err=%v", admitted, err)
			}
		}
	})
}
