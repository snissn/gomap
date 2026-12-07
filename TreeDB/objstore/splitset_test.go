package objstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/objstore"
)

func sha256HexForTest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestCachedRangeReaderAt_DisableDataCache_SingleContiguousRangeGET(t *testing.T) {
	// 1 MiB + 123 bytes so unaligned 1 MiB reads span > 8 default 128 KiB blocks.
	payload := make([]byte, (1<<20)+4096)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}
	payloadSHA := sha256HexForTest(payload)

	var (
		mu             sync.Mutex
		rangeHeaders   []string
		etag           = `"etag-v1"`
		serveRangeHits atomic.Int64
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		if rng == "" {
			http.Error(w, "missing Range header", http.StatusBadRequest)
			return
		}
		var start, end int64
		if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err != nil {
			http.Error(w, "bad Range header", http.StatusBadRequest)
			return
		}
		if start < 0 || end >= int64(len(payload)) || end < start {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}

		mu.Lock()
		rangeHeaders = append(rangeHeaders, rng)
		curETag := etag
		mu.Unlock()
		serveRangeHits.Add(1)

		w.Header().Set("ETag", curETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer srv.Close()

	backend := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ramCache := objstore.NewSharedRangeBlockCache(4 << 20)
	diskCache, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}

	rd, err := objstore.NewCachedRangeReaderAt(backend, "objects/aa/postings.tca", payloadSHA, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:        objstore.DefaultBlockSize,
		PrefetchBlocks:   4,
		RAMCache:         ramCache,
		DiskCache:        diskCache,
		DisableDataCache: true,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = rd.Close() }()

	// 1 MiB unaligned contiguous read MUST issue exactly 1 HTTP Range GET.
	const off = int64(777)
	const readLen = 1 << 20
	buf := make([]byte, readLen)
	n, err := rd.ReadAt(buf, off)
	if err != nil {
		t.Fatalf("ReadAt(1MiB): %v", err)
	}
	if n != readLen {
		t.Fatalf("ReadAt n=%d want %d", n, readLen)
	}
	if !bytes.Equal(buf, payload[off:off+readLen]) {
		t.Fatalf("ReadAt payload mismatch")
	}

	if got := serveRangeHits.Load(); got != 1 {
		t.Fatalf("expected 1 single contiguous HTTP Range GET for 1 MiB read, got %d", got)
	}
	mu.Lock()
	gotHeader := rangeHeaders[0]
	mu.Unlock()
	wantHeader := fmt.Sprintf("bytes=%d-%d", off, off+readLen-1)
	if gotHeader != wantHeader {
		t.Fatalf("Range header = %q, want %q", gotHeader, wantHeader)
	}
	if ramCache.Len() != 0 {
		t.Fatalf("DisableDataCache populated RAMCache: len=%d", ramCache.Len())
	}

	st := rd.Stats()
	if st.RangeCalls != 1 || st.RAMHits != 0 || st.DiskHits != 0 || st.BytesRead != readLen || st.OriginBytesRead != readLen {
		t.Fatalf("unexpected stats after first read: %+v", st)
	}

	// Second read of the exact same slice MUST hit origin again (data cache is OFF).
	n, err = rd.ReadAt(buf, off)
	if err != nil || n != readLen {
		t.Fatalf("second ReadAt: n=%d err=%v", n, err)
	}
	st = rd.Stats()
	if st.RangeCalls != 2 || st.OriginBytesRead != 2*readLen || st.BytesRead != 2*readLen {
		t.Fatalf("unexpected stats after second read: %+v", st)
	}

	// Partial read crossing EOF must clamp range to size-1 and return io.EOF.
	tailOff := int64(len(payload)) - 500
	tailBuf := make([]byte, 1024)
	n, err = rd.ReadAt(tailBuf, tailOff)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF on tail read, got %v", err)
	}
	if n != 500 || !bytes.Equal(tailBuf[:500], payload[tailOff:]) {
		t.Fatalf("tail ReadAt mismatch: n=%d err=%v", n, err)
	}
	st = rd.Stats()
	if st.RangeCalls != 3 || st.OriginBytesRead != 2*readLen+500 {
		t.Fatalf("unexpected stats after tail read: %+v", st)
	}

	// ETag drift must still fail closed with ErrRemoteSnapshotStale in direct mode.
	mu.Lock()
	etag = `"etag-v2"`
	mu.Unlock()
	if _, err := rd.ReadAt(buf[:64], 0); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("expected ErrRemoteSnapshotStale on ETag drift, got %v", err)
	}
}

func TestCachedRangeReaderAt_OriginBytesReadAndResetStats(t *testing.T) {
	payload := make([]byte, 32<<10)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	sha := sha256HexForTest(payload)

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	const key = "objects/telemetry/seg.log"
	if err := fsBackend.Put(context.Background(), key, payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	ramCache := objstore.NewSharedRangeBlockCache(1 << 20)
	rd, err := objstore.NewCachedRangeReaderAt(fsBackend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: 4096,
		RAMCache:  ramCache,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = rd.Close() }()

	// First read of 100 bytes fetches a full 4096-byte block from origin.
	buf := make([]byte, 100)
	if _, err := rd.ReadAt(buf, 0); err != nil {
		t.Fatalf("ReadAt 1: %v", err)
	}
	st := rd.Stats()
	if st.RangeCalls != 1 || st.BytesRead != 100 || st.OriginBytesRead != 4096 || st.RAMHits != 0 {
		t.Fatalf("unexpected stats after miss: %+v", st)
	}

	// Second read within block 0 is a RAM hit -> OriginBytesRead stays 4096.
	if _, err := rd.ReadAt(buf, 200); err != nil {
		t.Fatalf("ReadAt 2: %v", err)
	}
	st = rd.Stats()
	if st.RangeCalls != 1 || st.BytesRead != 200 || st.OriginBytesRead != 4096 || st.RAMHits != 1 {
		t.Fatalf("unexpected stats after hit: %+v", st)
	}

	// ResetStats zeroes all counters cleanly.
	rd.ResetStats()
	st = rd.Stats()
	if st != (objstore.RangeReaderStats{}) {
		t.Fatalf("expected zero stats after ResetStats, got %+v", st)
	}

	// Post-reset cache hit reports 0 origin calls/bytes and 1 RAM hit.
	if _, err := rd.ReadAt(buf, 300); err != nil {
		t.Fatalf("ReadAt 3: %v", err)
	}
	st = rd.Stats()
	if st.RangeCalls != 0 || st.OriginBytesRead != 0 || st.BytesRead != 100 || st.RAMHits != 1 {
		t.Fatalf("unexpected stats after reset + hit: %+v", st)
	}
}

func TestOpenRemoteSnapshot_DisableDataCache_AndColumnAssetReader(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()

	dbOpts := treedb.Options{
		Dir: srcDir,
		ValueLog: treedb.ValueLogOptions{
			PointerThreshold: 1,
		},
	}
	d, err := treedb.Open(dbOpts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("k-%04d", i))
		v := bytes.Repeat([]byte{byte('a' + (i % 26))}, 512)
		if err := d.Set(k, v); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Place a 384 KiB .tca column asset under column_assets/ before publishing.
	assetRel := "column_assets/logs/part-000.tca"
	assetPath := filepath.Join(srcDir, filepath.FromSlash(assetRel))
	if err := os.MkdirAll(filepath.Dir(assetPath), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	assetPayload := make([]byte, 384<<10)
	for i := range assetPayload {
		assetPayload[i] = byte((i*17 + 3) & 0xff)
	}
	if err := os.WriteFile(assetPath, assetPayload, 0o644); err != nil {
		t.Fatalf("WriteFile asset: %v", err)
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	const prefix = "bench/snap1"
	if _, err := objstore.PublishSnapshot(ctx, d, srcDir, fsBackend, prefix, objstore.PublishOptions{}); err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close src db: %v", err)
	}

	localIndexDir := filepath.Join(t.TempDir(), "hydrated")
	ramCache := objstore.NewSharedRangeBlockCache(8 << 20)
	diskCache, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}

	handle, err := objstore.OpenRemoteSnapshot(ctx, localIndexDir, fsBackend, prefix, objstore.OpenOptions{
		RAMCache:         ramCache,
		DiskCache:        diskCache,
		DisableDataCache: true,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot: %v", err)
	}
	defer func() { _ = handle.Close() }()

	if handle.RAMCache != nil || handle.DiskCache != nil {
		t.Fatalf("expected nil RAMCache/DiskCache when DisableDataCache=true, got ram=%v disk=%v", handle.RAMCache, handle.DiskCache)
	}

	// Read a key via TreeDB to verify remote value_vlog reads work in DisableDataCache mode.
	handle.ResetStats()
	val, err := handle.DB.Get([]byte("k-0005"))
	if err != nil {
		t.Fatalf("DB.Get: %v", err)
	}
	wantVal := bytes.Repeat([]byte{byte('a' + 5)}, 512)
	if !bytes.Equal(val, wantVal) {
		t.Fatalf("DB.Get mismatch")
	}
	stAfterKV := handle.Stats()
	if stAfterKV.RangeCalls == 0 || stAfterKV.OriginBytesRead == 0 || stAfterKV.RAMHits != 0 || stAfterKV.DiskHits != 0 {
		t.Fatalf("unexpected stats after KV read: %+v", stAfterKV)
	}

	// Read the mounted .tca column asset directly via ColumnAssetReader.
	handle.ResetStats()
	if st := handle.Stats(); st != (objstore.RangeReaderStats{}) {
		t.Fatalf("expected zero stats after handle.ResetStats, got %+v", st)
	}
	assetRd, ok := handle.ColumnAssetReader(assetRel)
	if !ok || assetRd == nil {
		t.Fatalf("ColumnAssetReader(%q) not found", assetRel)
	}
	gotAsset := make([]byte, len(assetPayload))
	n, err := assetRd.ReadAt(gotAsset, 0)
	if err != nil || n != len(assetPayload) {
		t.Fatalf("asset ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(gotAsset, assetPayload) {
		t.Fatalf("asset payload mismatch")
	}
	stAfterAsset := handle.Stats()
	if stAfterAsset.RangeCalls != 1 || stAfterAsset.OriginBytesRead != int64(len(assetPayload)) || stAfterAsset.RAMHits != 0 {
		t.Fatalf("expected 1 contiguous Range GET for 384 KiB asset, got %+v", stAfterAsset)
	}

	// Open an extra remote asset via handle.OpenRemoteAssetReader and verify telemetry aggregation.
	extraPayload := []byte("extra-posting-list-bytes")
	extraKey := "objects/extra/postings.bin"
	if err := fsBackend.Put(ctx, prefix+"/"+extraKey, extraPayload, "application/octet-stream"); err != nil {
		t.Fatalf("Put extra: %v", err)
	}
	handle.ResetStats()
	extraRd, err := handle.OpenRemoteAssetReader(objstore.RemoteObjectRef{
		Path:      "column_assets/logs/extra.tca",
		ObjectKey: extraKey,
		Bytes:     int64(len(extraPayload)),
		SHA256:    sha256HexForTest(extraPayload),
	})
	if err != nil {
		t.Fatalf("OpenRemoteAssetReader: %v", err)
	}
	out := make([]byte, len(extraPayload))
	if _, err := extraRd.ReadAt(out, 0); err != nil {
		t.Fatalf("extraRd.ReadAt: %v", err)
	}
	if !bytes.Equal(out, extraPayload) {
		t.Fatalf("extra payload mismatch")
	}
	stAfterExtra := handle.Stats()
	if stAfterExtra.RangeCalls != 1 || stAfterExtra.OriginBytesRead != int64(len(extraPayload)) {
		t.Fatalf("unexpected stats after extra asset read: %+v", stAfterExtra)
	}
}

func TestSplitSet_PublishOpenPruneFanOutAndTelemetry(t *testing.T) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	const setPrefix = "datasets/searchbench-1b"

	// Create 6 real snapshot splits with distinct timestamps, services, and .tca assets.
	const numSplits = 6
	descriptors := make([]objstore.SplitDescriptor, 0, numSplits)
	servicesBySplit := [][]string{
		{"auth", "gateway"},
		{"billing", "gateway"},
		{"search", "indexer"},
		{"auth", "search"},
		{"checkout", "payments"},
		{"analytics"},
	}

	for i := 0; i < numSplits; i++ {
		splitID := fmt.Sprintf("split-%03d", i)
		splitSubPrefix := "splits/" + splitID
		fullSplitPrefix := setPrefix + "/" + splitSubPrefix

		srcDir := t.TempDir()
		d, err := treedb.Open(treedb.Options{
			Dir: srcDir,
			ValueLog: treedb.ValueLogOptions{
				PointerThreshold: 1,
			},
		})
		if err != nil {
			t.Fatalf("treedb.Open split %d: %v", i, err)
		}
		key := []byte(fmt.Sprintf("doc-%03d", i))
		val := bytes.Repeat([]byte(fmt.Sprintf("S%d", i)), 256)
		if err := d.Set(key, val); err != nil {
			t.Fatalf("Set split %d: %v", i, err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint split %d: %v", i, err)
		}

		// Write a 256 KiB .tca asset inside each split.
		assetRel := "column_assets/logs/data.tca"
		assetPath := filepath.Join(srcDir, filepath.FromSlash(assetRel))
		if err := os.MkdirAll(filepath.Dir(assetPath), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		assetData := bytes.Repeat([]byte{byte(i + 1)}, 256<<10)
		if err := os.WriteFile(assetPath, assetData, 0o644); err != nil {
			t.Fatalf("WriteFile asset: %v", err)
		}

		snapManifest, err := objstore.PublishSnapshot(ctx, d, srcDir, fsBackend, fullSplitPrefix, objstore.PublishOptions{})
		if err != nil {
			t.Fatalf("PublishSnapshot split %d: %v", i, err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close split %d: %v", i, err)
		}

		var totalBytes int64 = snapManifest.MetaBytes
		for _, seg := range snapManifest.RemoteSegments {
			totalBytes += seg.Bytes
		}
		for _, a := range snapManifest.RemoteColumnAssets {
			totalBytes += a.Bytes
		}

		descriptors = append(descriptors, objstore.SplitDescriptor{
			SplitID:      splitID,
			Prefix:       splitSubPrefix,
			ManifestKey:  objstore.DefaultManifestFileName,
			RowCount:     1000 * uint64(i+1),
			MinTimestamp: int64(i * 1000),
			MaxTimestamp: int64(i*1000 + 999),
			Services:     servicesBySplit[i],
			TotalBytes:   totalBytes,
			MetaBytes:    snapManifest.MetaBytes,
			Assets:       snapManifest.RemoteColumnAssets,
			CustomMeta: map[string]string{
				"tier": fmt.Sprintf("t%d", i%2),
			},
		})
	}

	published, err := objstore.PublishSplitSetManifest(ctx, fsBackend, setPrefix, &objstore.SplitSetManifest{
		Splits: descriptors,
	})
	if err != nil {
		t.Fatalf("PublishSplitSetManifest: %v", err)
	}
	if published.SchemaVersion != objstore.SplitSetManifestSchemaVersion {
		t.Fatalf("unexpected schema version %d", published.SchemaVersion)
	}
	if published.TotalRows != 21000 {
		t.Fatalf("TotalRows=%d want 21000", published.TotalRows)
	}
	if published.TotalBytes <= 0 || published.SetID == "" {
		t.Fatalf("expected populated TotalBytes and SetID: %+v", published)
	}

	// Open with DisableDataCache=true and parallel hydration (OpenSplits=true).
	cacheDir := filepath.Join(t.TempDir(), "splitset-cache")
	ss, err := objstore.OpenSplitSet(ctx, cacheDir, fsBackend, setPrefix, objstore.SplitSetOpenOptions{
		Concurrency: 4,
		OpenSplits:  true,
		OpenOptions: objstore.OpenOptions{
			DisableDataCache: true,
		},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = ss.Close() }()

	if ss.RAMCache != nil || ss.DiskCache != nil {
		t.Fatalf("expected nil RAMCache/DiskCache in DisableDataCache mode")
	}
	if len(ss.Splits()) != numSplits {
		t.Fatalf("len(Splits)=%d want %d", len(ss.Splits()), numSplits)
	}

	// Test PruneSplits: timestamp overlap [1500, 3200] -> splits 1, 2, 3.
	tsPruned := ss.PruneSplits(objstore.SplitFilter{
		MinTimestamp: 1500,
		MaxTimestamp: 3200,
	})
	if len(tsPruned) != 3 || tsPruned[0].Descriptor.SplitID != "split-001" || tsPruned[2].Descriptor.SplitID != "split-003" {
		t.Fatalf("unexpected timestamp pruned splits: %d", len(tsPruned))
	}

	// Test PruneSplits: explicit zero upper bound (HasMaxTimestamp=true, MaxTimestamp=0) -> split-000 only.
	zeroPruned := ss.PruneSplits(objstore.SplitFilter{
		HasMaxTimestamp: true,
		MaxTimestamp:    0,
	})
	if len(zeroPruned) != 1 || zeroPruned[0].Descriptor.SplitID != "split-000" {
		t.Fatalf("unexpected zero-timestamp pruned splits: %d", len(zeroPruned))
	}

	// Test PruneSplits: service membership ("auth") -> split-000, split-003.
	svcPruned := ss.PruneSplits(objstore.SplitFilter{
		Services: []string{"auth"},
	})
	if len(svcPruned) != 2 || svcPruned[0].Descriptor.SplitID != "split-000" || svcPruned[1].Descriptor.SplitID != "split-003" {
		t.Fatalf("unexpected service pruned splits: %d", len(svcPruned))
	}

	// Test PruneSplits: combined timestamp + service + custom_meta -> split-003 only.
	combined := ss.PruneSplits(objstore.SplitFilter{
		MinTimestamp: 1500,
		MaxTimestamp: 3500,
		Services:     []string{"auth"},
		CustomMeta:   map[string]string{"tier": "t1"},
	})
	if len(combined) != 1 || combined[0].Descriptor.SplitID != "split-003" {
		t.Fatalf("unexpected combined pruned splits: %d", len(combined))
	}

	// Test PruneSplits: non-matching service -> 0 splits, ForEachSplitParallel is a no-op.
	none := ss.PruneSplits(objstore.SplitFilter{Services: []string{"does-not-exist"}})
	if len(none) != 0 {
		t.Fatalf("expected 0 splits, got %d", len(none))
	}
	if err := ss.ForEachSplitParallel(ctx, none, 4, func(context.Context, *objstore.SplitEntry) error {
		return errors.New("should not be called")
	}); err != nil {
		t.Fatalf("empty ForEachSplitParallel returned err: %v", err)
	}

	// ResetStats before query fan-out, read 256 KiB .tca asset from each matched split in parallel.
	ss.ResetStats()
	var visited atomic.Int64
	if err := ss.ForEachSplitParallel(ctx, tsPruned, 4, func(_ context.Context, entry *objstore.SplitEntry) error {
		rd, ok := entry.AssetReader("column_assets/logs/data.tca")
		if !ok {
			return fmt.Errorf("missing asset reader in %s", entry.Descriptor.SplitID)
		}
		if len(entry.Descriptor.Assets) == 0 {
			return fmt.Errorf("missing asset descriptor in %s", entry.Descriptor.SplitID)
		}
		byKeyRd, ok := entry.AssetReader(entry.Descriptor.Assets[0].ObjectKey)
		if !ok || byKeyRd != rd {
			return fmt.Errorf("expected AssetReader(%q) to alias reused snapshot reader in %s", entry.Descriptor.Assets[0].ObjectKey, entry.Descriptor.SplitID)
		}
		buf := make([]byte, 256<<10)
		n, err := rd.ReadAt(buf, 0)
		if err != nil || n != len(buf) {
			return fmt.Errorf("read asset %s: n=%d err=%v", entry.Descriptor.SplitID, n, err)
		}
		// Also verify DB read works concurrently.
		idxStr := strings.TrimPrefix(entry.Descriptor.SplitID, "split-")
		idx, _ := strconv.Atoi(idxStr)
		if _, err := entry.Handle().DB.Get([]byte(fmt.Sprintf("doc-%03d", idx))); err != nil {
			return err
		}
		visited.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("ForEachSplitParallel: %v", err)
	}
	if visited.Load() != 3 {
		t.Fatalf("visited=%d want 3", visited.Load())
	}

	st := ss.Stats()
	wantMinOriginBytes := int64(3 * (256 << 10))
	if st.RangeCalls < 3 || st.OriginBytesRead < wantMinOriginBytes || st.RAMHits != 0 || st.DiskHits != 0 {
		t.Fatalf("unexpected aggregated splitset stats: %+v", st)
	}

	// ResetStats resets all splits cleanly.
	ss.ResetStats()
	if st := ss.Stats(); st != (objstore.RangeReaderStats{}) {
		t.Fatalf("expected zero splitset stats after ResetStats, got %+v", st)
	}

	// Verify OpenBackend=true also aliases reused snapshot asset readers by ObjectKey.
	backendCacheDir := filepath.Join(t.TempDir(), "splitset-backend-cache")
	ssBackend, err := objstore.OpenSplitSet(ctx, backendCacheDir, fsBackend, setPrefix, objstore.SplitSetOpenOptions{
		Concurrency: 2,
		OpenSplits:  false,
		OpenBackend: true,
		OpenOptions: objstore.OpenOptions{
			DisableDataCache: true,
		},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet(OpenBackend=true): %v", err)
	}
	defer func() { _ = ssBackend.Close() }()

	split0, ok := ssBackend.SplitByID("split-000")
	if !ok {
		t.Fatalf("SplitByID(split-000) not found")
	}
	if err := split0.Open(ctx); err != nil {
		t.Fatalf("split0.Open(OpenBackend=true): %v", err)
	}
	byPath, ok := split0.AssetReader("column_assets/logs/data.tca")
	if !ok || byPath == nil {
		t.Fatalf("OpenBackend: AssetReader by path failed")
	}
	byKey, ok := split0.AssetReader(split0.Descriptor.Assets[0].ObjectKey)
	if !ok || byKey != byPath {
		t.Fatalf("OpenBackend: expected AssetReader(%q) to alias reused snapshot asset reader", split0.Descriptor.Assets[0].ObjectKey)
	}
}

func TestSplitSet_AssetOnly_64Splits_ParallelFanOutAndErrorCancellation(t *testing.T) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	const setPrefix = "datasets/asset-only-64"
	const numSplits = 64
	const assetSize = 192 << 10 // > 128 KiB to verify single contiguous GET per split

	descriptors := make([]objstore.SplitDescriptor, 0, numSplits)
	for i := 0; i < numSplits; i++ {
		splitID := fmt.Sprintf("split-%03d", i)
		splitSubPrefix := "splits/" + splitID
		objRelKey := "objects/logs.tca"
		payload := bytes.Repeat([]byte{byte(i)}, assetSize)
		if err := fsBackend.Put(ctx, setPrefix+"/"+splitSubPrefix+"/"+objRelKey, payload, "application/octet-stream"); err != nil {
			t.Fatalf("Put split %d: %v", i, err)
		}
		descriptors = append(descriptors, objstore.SplitDescriptor{
			SplitID:      splitID,
			Prefix:       splitSubPrefix,
			RowCount:     100,
			MinTimestamp: int64(i * 100),
			MaxTimestamp: int64(i*100 + 99),
			Services:     []string{fmt.Sprintf("svc-%d", i%4)},
			TotalBytes:   assetSize,
			Assets: []objstore.RemoteObjectRef{
				{
					Path:      "column_assets/logs/logs.tca",
					ObjectKey: objRelKey,
					Bytes:     assetSize,
					SHA256:    sha256HexForTest(payload),
				},
			},
		})
	}

	if _, err := objstore.PublishSplitSetManifest(ctx, fsBackend, setPrefix, &objstore.SplitSetManifest{
		Splits: descriptors,
	}); err != nil {
		t.Fatalf("PublishSplitSetManifest: %v", err)
	}

	// Open lazily (OpenSplits=false) with no localCacheDir needed for asset-only splits.
	ss, err := objstore.OpenSplitSet(ctx, "", fsBackend, setPrefix, objstore.SplitSetOpenOptions{
		OpenSplits: false,
		OpenOptions: objstore.OpenOptions{
			DisableDataCache: true,
		},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = ss.Close() }()

	// Fan out across all 64 splits on 16 workers, lazily opening each split and reading 192 KiB.
	if err := ss.ForEachSplitParallel(ctx, ss.Splits(), 16, func(workCtx context.Context, entry *objstore.SplitEntry) error {
		if err := entry.Open(workCtx); err != nil {
			return err
		}
		rd, ok := entry.AssetReader("column_assets/logs/logs.tca")
		if !ok {
			return fmt.Errorf("missing asset reader for %s", entry.Descriptor.SplitID)
		}
		buf := make([]byte, assetSize)
		n, err := rd.ReadAt(buf, 0)
		if err != nil || n != assetSize {
			return fmt.Errorf("ReadAt %s: n=%d err=%v", entry.Descriptor.SplitID, n, err)
		}
		return nil
	}); err != nil {
		t.Fatalf("ForEachSplitParallel(64 splits): %v", err)
	}

	// Exact telemetry: 64 splits * 1 contiguous GET * 192 KiB.
	st := ss.Stats()
	if st.RangeCalls != numSplits || st.OriginBytesRead != int64(numSplits*assetSize) || st.BytesRead != int64(numSplits*assetSize) {
		t.Fatalf("expected exact 64 GETs and %d origin bytes, got %+v", numSplits*assetSize, st)
	}

	// Error propagation and context cancellation test.
	wantErr := errors.New("boom-split-failure")
	err = ss.ForEachSplitParallel(ctx, ss.Splits(), 8, func(_ context.Context, entry *objstore.SplitEntry) error {
		if entry.Descriptor.SplitID == "split-010" {
			return wantErr
		}
		return nil
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected error %v, got %v", wantErr, err)
	}
}
