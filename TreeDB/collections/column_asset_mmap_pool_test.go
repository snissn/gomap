package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"github.com/snissn/gomap/TreeDB/page"
)

func i2MmapPoolCreateSegment(t *testing.T, rootDir, namespace string, fileID uint32, payload []byte) (ColumnAssetRef, string) {
	t.Helper()
	ns, err := columnAssetManagerNamespaceForRoot(rootDir, namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	if err := ensureColumnAssetManagerNamespace(ns); err != nil {
		t.Fatalf("ensureColumnAssetManagerNamespace: %v", err)
	}
	segPath := filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(fileID))
	if err := os.WriteFile(segPath, payload, 0o600); err != nil {
		t.Fatalf("write segment %s: %v", segPath, err)
	}
	ref := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1TypedColumnPart,
		Namespace:  namespace,
		Generation: uint64(fileID),
		PartID:     uint64(fileID),
		FileID:     fileID,
		Offset:     0,
		Length:     int64(len(payload)),
		Checksum:   page.Checksum(payload),
	}
	return ref, segPath
}

func i2MmapPoolBuildPartImage(t *testing.T, partID uint64, baseVal int64, tag string) typedcolumn.ColumnPartImage {
	t.Helper()
	const rows = 16
	ids := make([]int64, rows)
	metrics := make([]int64, rows)
	codes := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i + 1)
		metrics[i] = baseVal + int64(i*10)
		codes[i] = int64(i % 2)
	}
	part, err := typedcolumn.BuildColumnPart(partID, typedcolumn.Options{
		Columns: []typedcolumn.ColumnDefinition{
			{Name: "id", Type: typedcolumn.ColumnTypeInt64},
			{Name: "metric", Type: typedcolumn.ColumnTypeInt64},
			{Name: "tag", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingLowCardinalityUint32},
		},
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
	}, typedcolumn.Batch{
		Columns: map[string][]int64{
			"id":     ids,
			"metric": metrics,
			"tag":    codes,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries: map[string]map[string]int64{
			"tag": {tag + "_a": 0, tag + "_z": 1},
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	return img
}

func i2MmapPoolPlatformSupportsMmap() bool {
	switch runtime.GOOS {
	case "darwin", "linux", "freebsd", "netbsd", "openbsd":
		return true
	default:
		return false
	}
}

func TestColumnAssetMmapPoolConcurrentReadersAndCloseCleanup(t *testing.T) {
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_concurrent_ns"
	const numSegments = 6

	refs := make([]ColumnAssetRef, numSegments)
	payloads := make([][]byte, numSegments)
	for i := 0; i < numSegments; i++ {
		p := bytes.Repeat([]byte{byte('A' + i)}, 8192+i*128)
		payloads[i] = p
		refs[i], _ = i2MmapPoolCreateSegment(t, root, namespace, uint32(i+1), p)
	}

	headerCache := newColumnPartHeaderCache(64)
	pool := newColumnAssetMmapSegmentPoolWithHeaderCache(32, 64<<20, headerCache)

	const workers = 12
	const itersPerWorker = 40
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for iter := 0; iter < itersPerWorker; iter++ {
				rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
				if err != nil {
					errCh <- err
					return
				}
				rc.returnViews = true
				rc.mmapPool = pool

				idx := (workerID + iter) % numSegments
				raw, err := rc.read(refs[idx], nil)
				if err != nil {
					_ = rc.close()
					errCh <- err
					return
				}
				if !bytes.Equal(raw, payloads[idx]) {
					_ = rc.close()
					errCh <- fmt.Errorf("payload mismatch for segment %d", idx)
					return
				}
				if err := rc.close(); err != nil {
					errCh <- err
					return
				}
				ls := rc.lifecycleStats()
				if ls.FileOpens != ls.FileCloses {
					errCh <- fmt.Errorf("asymmetric opens=%d closes=%d", ls.FileOpens, ls.FileCloses)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent reader failed: %v", err)
	}

	st := pool.stats()
	if st.ActiveRefs != 0 {
		t.Fatalf("ActiveRefs=%d want 0 after all readers closed", st.ActiveRefs)
	}
	if st.OSOpens != st.OSCloses {
		t.Fatalf("leaked FDs: OSOpens=%d OSCloses=%d", st.OSOpens, st.OSCloses)
	}
	if i2MmapPoolPlatformSupportsMmap() {
		if st.Hits == 0 {
			t.Fatalf("expected pool hits > 0, got %+v", st)
		}
		if st.ActiveEntries != numSegments {
			t.Fatalf("ActiveEntries=%d want %d", st.ActiveEntries, numSegments)
		}
		if st.Mmaps > uint64(numSegments+workers) {
			t.Fatalf("excessive mmaps=%d for %d segments (stats=%+v)", st.Mmaps, numSegments, st)
		}
	}

	if err := pool.Close(); err != nil {
		t.Fatalf("pool.Close: %v", err)
	}
	closed := pool.stats()
	if closed.ActiveEntries != 0 || closed.ActiveRefs != 0 || closed.LiveMappings != 0 || closed.MappedBytes != 0 {
		t.Fatalf("pool not cleanly empty after Close: %+v", closed)
	}
	if closed.Mmaps != closed.Munmaps {
		t.Fatalf("leaked mmaps after Close: Mmaps=%d Munmaps=%d", closed.Mmaps, closed.Munmaps)
	}
	if closed.OSOpens != closed.OSCloses {
		t.Fatalf("leaked FDs after Close: OSOpens=%d OSCloses=%d", closed.OSOpens, closed.OSCloses)
	}
	ns, err := columnAssetManagerNamespaceForRoot(root, namespace)
	if err != nil {
		t.Fatalf("namespace: %v", err)
	}
	seg0Path := filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(refs[0].FileID))
	if _, err := pool.acquire(root, namespace, refs[0].FileID, seg0Path); !errors.Is(err, errColumnAssetMmapPoolClosed) {
		t.Fatalf("acquire after Close err=%v want %v", err, errColumnAssetMmapPoolClosed)
	}
}

func TestColumnAssetMmapPoolLRUEvictionAndActiveLeaseSafety(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_lru_ns"

	refs := make([]ColumnAssetRef, 4)
	paths := make([]string, 4)
	payloads := make([][]byte, 4)
	for i := 0; i < 4; i++ {
		payloads[i] = bytes.Repeat([]byte{byte('1' + i)}, 4096)
		refs[i], paths[i] = i2MmapPoolCreateSegment(t, root, namespace, uint32(i+1), payloads[i])
	}

	// Pool capacity = 2 entries.
	pool := newColumnAssetMmapSegmentPool(2, 64<<20)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	// Acquire seg 0 and keep its lease held while seg 1 and seg 2 are loaded.
	lease0, err := pool.acquire(root, namespace, refs[0].FileID, paths[0])
	if err != nil {
		t.Fatalf("acquire seg 0: %v", err)
	}
	lease1, err := pool.acquire(root, namespace, refs[1].FileID, paths[1])
	if err != nil {
		t.Fatalf("acquire seg 1: %v", err)
	}
	// Release seg 1 so it becomes the preferred unreferenced LRU victim.
	if err := lease1.Release(); err != nil {
		t.Fatalf("release seg 1: %v", err)
	}

	// Loading seg 2 should evict unreferenced seg 1, NOT actively referenced seg 0.
	lease2, err := pool.acquire(root, namespace, refs[2].FileID, paths[2])
	if err != nil {
		t.Fatalf("acquire seg 2: %v", err)
	}
	st := pool.stats()
	if st.ActiveEntries != 2 || st.Evictions != 1 || st.Munmaps != 1 {
		t.Fatalf("expected seg 1 evicted+unmapped, got %+v", st)
	}

	// Now both seg 0 and seg 2 are actively referenced. Loading seg 3 must
	// retire seg 0 (LRU) without unmapping it while lease0 is still active!
	lease3, err := pool.acquire(root, namespace, refs[3].FileID, paths[3])
	if err != nil {
		t.Fatalf("acquire seg 3: %v", err)
	}
	st = pool.stats()
	if st.ActiveEntries != 2 || st.Evictions != 2 || st.LiveMappings != 3 || st.Munmaps != 1 {
		t.Fatalf("expected deferred unmap for active retired seg 0, got %+v", st)
	}

	// Bytes from retired-but-active lease0 must still be readable and intact!
	if !bytes.Equal(lease0.bytes(), payloads[0]) {
		t.Fatalf("retired active lease0 bytes corrupted")
	}

	// Releasing lease0 must immediately unmap it.
	if err := lease0.Release(); err != nil {
		t.Fatalf("release lease0: %v", err)
	}
	st = pool.stats()
	if st.LiveMappings != 2 || st.Munmaps != 2 || st.ActiveRefs != 2 {
		t.Fatalf("expected seg 0 unmapped on final release, got %+v", st)
	}

	if err := lease2.Release(); err != nil {
		t.Fatalf("release lease2: %v", err)
	}
	if err := lease3.Release(); err != nil {
		t.Fatalf("release lease3: %v", err)
	}
}

func TestColumnAssetMmapPoolUnlinkGCInvalidationAndReplacementSafety(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	resetColumnAssetVerifiedChecksumCacheForTest(t)
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_gc_ns"

	payload1 := bytes.Repeat([]byte("segment-v1-"), 512)
	ref1, path1 := i2MmapPoolCreateSegment(t, root, namespace, 1, payload1)

	headerCache := newColumnPartHeaderCache(32)
	pool := newColumnAssetMmapSegmentPoolWithHeaderCache(16, 64<<20, headerCache)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	// Warm the pool and verified checksum cache.
	rc1, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache 1: %v", err)
	}
	rc1.returnViews = true
	rc1.mmapPool = pool
	got1, err := rc1.read(ref1, nil)
	if err != nil {
		_ = rc1.close()
		t.Fatalf("read 1: %v", err)
	}
	if !bytes.Equal(got1, payload1) {
		_ = rc1.close()
		t.Fatalf("payload mismatch on warm read")
	}
	if err := rc1.close(); err != nil {
		t.Fatalf("close rc1: %v", err)
	}

	// Simulate GC unlinking the segment while cached in the pool.
	if err := os.Remove(path1); err != nil {
		t.Fatalf("remove segment: %v", err)
	}
	rc2, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache 2: %v", err)
	}
	rc2.returnViews = true
	rc2.mmapPool = pool
	if _, err := rc2.read(ref1, nil); !os.IsNotExist(err) {
		_ = rc2.close()
		t.Fatalf("expected os.ErrNotExist after unlink, got %v", err)
	}
	_ = rc2.close()

	st := pool.stats()
	if st.ActiveEntries != 0 || st.LiveMappings != 0 || st.Invalidations == 0 {
		t.Fatalf("expected unlinked segment evicted+unmapped, got %+v", st)
	}

	// Recreate segment with same FileID and length but corrupted bytes + future mtime.
	corrupt := bytes.Clone(payload1)
	corrupt[0] ^= 0xff
	if err := os.WriteFile(path1, corrupt, 0o600); err != nil {
		t.Fatalf("recreate segment: %v", err)
	}
	future := time.Now().Add(2 * time.Hour).Round(0)
	if err := os.Chtimes(path1, future, future); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	rc3, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache 3: %v", err)
	}
	rc3.returnViews = true
	rc3.mmapPool = pool
	if _, err := rc3.read(ref1, nil); err == nil || !strings.Contains(err.Error(), "checksum") {
		_ = rc3.close()
		t.Fatalf("expected checksum failure on recreated corrupt segment, got %v", err)
	}
	_ = rc3.close()

	// Explicit InvalidateSegment while a lease is active defers unmap until Release.
	payload2 := bytes.Repeat([]byte("segment-v2-"), 512)
	ref2, path2 := i2MmapPoolCreateSegment(t, root, namespace, 2, payload2)
	lease2, err := pool.acquire(root, namespace, ref2.FileID, path2)
	if err != nil {
		t.Fatalf("acquire seg 2: %v", err)
	}
	if err := pool.InvalidateSegment(path2); err != nil {
		t.Fatalf("InvalidateSegment: %v", err)
	}
	if !bytes.Equal(lease2.bytes(), payload2) {
		t.Fatalf("active lease2 corrupted after InvalidateSegment")
	}
	if err := lease2.Release(); err != nil {
		t.Fatalf("release lease2: %v", err)
	}
	if err := pool.InvalidateNamespace(root, namespace); err != nil {
		t.Fatalf("InvalidateNamespace: %v", err)
	}
	if st := pool.stats(); st.ActiveEntries != 0 || st.LiveMappings != 0 {
		t.Fatalf("expected 0 entries/mappings after namespace invalidation, got %+v", st)
	}
}

func TestColumnPartHeaderCacheReuseBoundsAndInvalidation(t *testing.T) {
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_header_cache_ns"
	cache := newColumnPartHeaderCache(2)

	imgs := []typedcolumn.ColumnPartImage{
		i2MmapPoolBuildPartImage(t, 1, 100, "alpha"),
		i2MmapPoolBuildPartImage(t, 2, 200, "beta"),
		i2MmapPoolBuildPartImage(t, 3, 300, "gamma"),
	}
	refs := make([]ColumnAssetRef, len(imgs))
	for i, img := range imgs {
		refs[i] = ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1TypedColumnPart,
			Namespace:  namespace,
			Generation: uint64(i + 1),
			PartID:     uint64(i + 1),
			FileID:     uint32(i + 1),
			Offset:     0,
			Length:     int64(len(img.Bytes)),
			Checksum:   page.Checksum(img.Bytes),
		}
	}

	// First parse misses, populates header + stats.
	sum1, hit, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[0], imgs[0].Bytes, true)
	if err != nil || hit {
		t.Fatalf("first summary lookup hit=%v err=%v", hit, err)
	}
	if sum1.Rows != 16 || !sum1.HasIntStats || sum1.IntStats["metric"].Min != 100 {
		t.Fatalf("unexpected summary 1: %+v", sum1)
	}

	// Cached header entry must NEVER retain the raw/mmap byte slice.
	key0, ok := columnPartHeaderCacheKeyForRef(root, refs[0])
	if !ok {
		t.Fatalf("expected valid cache key")
	}
	snap0, ok := cache.get(key0)
	if !ok || snap0.imageHeader.Bytes != nil {
		t.Fatalf("cached header retained Bytes slice (ok=%v len=%d)", ok, len(snap0.imageHeader.Bytes))
	}

	// Second parse hits cache and returns identical summary.
	sum1Again, hit, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[0], imgs[0].Bytes, true)
	if err != nil || !hit {
		t.Fatalf("second summary lookup hit=%v err=%v", hit, err)
	}
	if sum1Again.Rows != sum1.Rows || sum1Again.IntStats["metric"].Max != sum1.IntStats["metric"].Max {
		t.Fatalf("cached summary mismatch: got %+v want %+v", sum1Again, sum1)
	}

	// Header lookup also hits and re-attaches caller's raw slice.
	hdr0, hit, err := lookupOrParseColumnPartImageInCache(cache, root, refs[0], imgs[0].Bytes)
	if err != nil || !hit || len(hdr0.Bytes) != len(imgs[0].Bytes) {
		t.Fatalf("header cache hit=%v len=%d err=%v", hit, len(hdr0.Bytes), err)
	}

	// Fill past maxEntries=2 to verify LRU eviction.
	if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[1], imgs[1].Bytes, true); err != nil {
		t.Fatalf("summary 2: %v", err)
	}
	if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[2], imgs[2].Bytes, true); err != nil {
		t.Fatalf("summary 3: %v", err)
	}
	if st := cache.stats(); st.ActiveEntries != 2 || st.Evictions != 1 {
		t.Fatalf("unexpected cache LRU stats: %+v", st)
	}

	// Invalidate segment 2 and verify removal.
	cache.invalidateSegment(root, namespace, refs[1].FileID)
	if st := cache.stats(); st.ActiveEntries != 1 || st.Invalidations != 1 {
		t.Fatalf("unexpected cache invalidation stats: %+v", st)
	}

	// Concurrent readers + invalidations under -race.
	var wg sync.WaitGroup
	var raceErr atomic.Value
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				idx := (id + i) % len(imgs)
				if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[idx], imgs[idx].Bytes, true); err != nil {
					raceErr.Store(err)
					return
				}
				if i%10 == 0 {
					cache.invalidateSegment(root, namespace, refs[idx].FileID)
				}
			}
		}(g)
	}
	wg.Wait()
	if v := raceErr.Load(); v != nil {
		t.Fatalf("concurrent header cache error: %v", v)
	}
}

func TestQueryColumnMetadataAggregatesWarmPersistentPoolAndPartCache(t *testing.T) {
	ctx := context.Background()
	mgr, closeDB := openColumnZoneMetaTestManager(t)
	defer closeDB()

	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_`+`store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"typed_column_section_compression": "zstd",
			"columns": [
				{"name": "Metric", "path": "Metric", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "i2_meta_agg", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("i2_meta_agg")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 4
	const rowsPerPart = 32
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%04d", p, i))
			val := p*100 + i
			dt := fmt.Sprintf("2025-01-%02d", 1+((p*7+i)%28))
			docs[i] = []byte(fmt.Sprintf(`{"Metric":%d,"EventDate":%q}`, val, dt))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "Metric"},
		{Op: ColumnMetadataAggMin, Column: "Metric"},
		{Op: ColumnMetadataAggMax, Column: "Metric"},
		{Op: ColumnMetadataAggMin, Column: "EventDate"},
		{Op: ColumnMetadataAggMax, Column: "EventDate"},
	}

	// Cold run populates the persistent mmap pool, verified checksum cache,
	// part-header/stats cache, and string min/max cache.
	coldRes, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("cold QueryColumnMetadataAggregates: %v", err)
	}
	if coldRes.RowsExamined != numParts*rowsPerPart {
		t.Fatalf("cold RowsExamined=%d want %d", coldRes.RowsExamined, numParts*rowsPerPart)
	}

	poolBefore := globalColumnAssetMmapPool.stats()
	hdrBefore := globalColumnPartHeaderCache.stats()

	// Warm run must hit the persistent pool + part-header cache + string min/max cache
	// with zero additional os.Open / mmap calls!
	warmRes, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("warm QueryColumnMetadataAggregates: %v", err)
	}
	poolAfter := globalColumnAssetMmapPool.stats()
	hdrAfter := globalColumnPartHeaderCache.stats()

	if len(warmRes.Values) != len(coldRes.Values) {
		t.Fatalf("warm values len=%d want %d", len(warmRes.Values), len(coldRes.Values))
	}
	for i := range coldRes.Values {
		if warmRes.Values[i] != coldRes.Values[i] {
			t.Fatalf("spec[%d] warm=%+v want %+v", i, warmRes.Values[i], coldRes.Values[i])
		}
	}
	if i2MmapPoolPlatformSupportsMmap() {
		if poolAfter.OSOpens != poolBefore.OSOpens || poolAfter.Mmaps != poolBefore.Mmaps {
			t.Fatalf("warm query thrashing mmap pool: before=%+v after=%+v", poolBefore, poolAfter)
		}
		if poolAfter.Hits <= poolBefore.Hits {
			t.Fatalf("expected persistent pool hits to increase: before=%+v after=%+v", poolBefore, poolAfter)
		}
		if hdrAfter.Hits <= hdrBefore.Hits {
			t.Fatalf("expected part-header cache hits to increase: before=%+v after=%+v", hdrBefore, hdrAfter)
		}
	}

	// Clean up this test's root from the global pool so temp dir teardown is tidy.
	if mgr.db != nil {
		if err := globalColumnAssetMmapPool.InvalidateRoot(mgr.db.ColumnAssetRootDir()); err != nil {
			t.Fatalf("InvalidateRoot: %v", err)
		}
	}
}

func TestColumnAssetMmapPoolCachedVerifyRefreshesIdentityOnSameReader(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	resetColumnAssetVerifiedChecksumCacheForTest(t)
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_same_reader_refresh_ns"

	payload := bytes.Repeat([]byte("cached-verify-pooled-same-reader-"), 256)
	ref, segPath := i2MmapPoolCreateSegment(t, root, namespace, 1, payload)

	pool := newColumnAssetMmapSegmentPool(8, 64<<20)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache: %v", err)
	}
	defer func() {
		if err := rc.close(); err != nil {
			t.Fatalf("read cache close: %v", err)
		}
	}()
	rc.returnViews = true
	rc.mmapPool = pool

	raw, err := rc.read(ref, nil)
	if err != nil {
		t.Fatalf("first read: %v", err)
	}
	if !bytes.Equal(raw, payload) {
		t.Fatalf("first read payload mismatch")
	}

	// Corrupt a byte in-place and bump mtime while rc still holds the pooled reader.
	f, err := os.OpenFile(segPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open for corrupt: %v", err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], 0); err != nil {
		_ = f.Close()
		t.Fatalf("read byte: %v", err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], 0); err != nil {
		_ = f.Close()
		t.Fatalf("write corrupt byte: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close corrupt file: %v", err)
	}
	changedModTime := time.Now().Add(2 * time.Hour).Round(0)
	if err := os.Chtimes(segPath, changedModTime, changedModTime); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	// Second read on the SAME non-prepared readCache must refresh identity and fail closed!
	if _, err := rc.read(ref, nil); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("same-reader pooled cached-verify read after corruption err=%v want checksum failure", err)
	}
}
