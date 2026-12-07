package objstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/objstore"
)

func testSHA256(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func assertNoLocalLogOrTCAFiles(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasSuffix(name, ".log") || strings.HasSuffix(name, ".tca") {
			t.Fatalf("unexpected local remote-segment/asset file on disk: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
}

type countingPutBackend struct {
	objstore.Backend
	puts  atomic.Int64
	stats atomic.Int64
	mu    sync.Mutex
	putK  []string
	statK []string
}

func (c *countingPutBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	c.puts.Add(1)
	c.mu.Lock()
	c.putK = append(c.putK, key)
	c.mu.Unlock()
	return c.Backend.Put(ctx, key, data, contentType)
}

func (c *countingPutBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	c.stats.Add(1)
	c.mu.Lock()
	c.statK = append(c.statK, key)
	c.mu.Unlock()
	return c.Backend.Stat(ctx, key)
}

func (c *countingPutBackend) resetCounts() {
	c.puts.Store(0)
	c.stats.Store(0)
	c.mu.Lock()
	c.putK = nil
	c.statK = nil
	c.mu.Unlock()
}

func (c *countingPutBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	if vr, ok := c.Backend.(objstore.VerifiedRangeBackend); ok {
		return vr.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	}
	data, err := c.Backend.GetRange(ctx, key, offset, length)
	return objstore.RangeResponse{Data: data}, err
}

func TestFSBackend_PublishAndOpenRemoteSnapshot_KV(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	ctx := context.Background()
	srcDir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64

	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open RW: %v", err)
	}
	const numKeys = 128
	want := make(map[string][]byte, numKeys)
	b := d.NewBatch()
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("kv-key-%04d", i)
		v := []byte(fmt.Sprintf("kv-val-%04d-%s", i, strings.Repeat("objstore-remote-payload-", 12)))
		want[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("batch Set %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}

	bucketDir := t.TempDir()
	fsBackend, err := objstore.NewFSBackend(bucketDir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	counting := &countingPutBackend{Backend: fsBackend}

	manifest, err := objstore.PublishSnapshot(ctx, d, srcDir, counting, "tenant-a/prod", objstore.PublishOptions{
		SnapshotID: "snap-kv-1",
		BlockSize:  16 << 10,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if len(manifest.RemoteSegments) < 2 {
		_ = d.Close()
		t.Fatalf("expected both leaf_vlog and value_vlog remote segments, got %d", len(manifest.RemoteSegments))
	}
	firstPuts := counting.puts.Load()

	// Publishing a second snapshot of the same quiesced state must deduplicate
	// all immutable content-addressed segment uploads (only meta.tar.zst +
	// versioned manifest + pointer manifest = 3 PUTs).
	if _, err := objstore.PublishSnapshot(ctx, d, srcDir, counting, "tenant-a/prod", objstore.PublishOptions{
		SnapshotID: "snap-kv-2",
		BlockSize:  16 << 10,
	}); err != nil {
		_ = d.Close()
		t.Fatalf("second PublishSnapshot: %v", err)
	}
	secondDeltaPuts := counting.puts.Load() - firstPuts
	if secondDeltaPuts != 3 {
		_ = d.Close()
		t.Fatalf("expected exactly 3 PUTs on dedup republish (meta + versioned manifest + pointer manifest), got %d", secondDeltaPuts)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close RW: %v", err)
	}

	// Open remote snapshot with zero local .log files.
	localIdxDir := t.TempDir()
	diskCache, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}
	handle, err := objstore.OpenRemoteSnapshot(ctx, localIdxDir, fsBackend, "tenant-a/prod", objstore.OpenOptions{
		DiskCache:      diskCache,
		PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot: %v", err)
	}
	assertNoLocalLogOrTCAFiles(t, localIdxDir)

	for k, wantVal := range want {
		got, err := handle.DB.Get([]byte(k))
		if err != nil {
			_ = handle.Close()
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, wantVal) {
			_ = handle.Close()
			t.Fatalf("Get(%s) mismatch: got %d bytes, want %d bytes", k, len(got), len(wantVal))
		}
	}

	it, err := handle.DB.Iterator(nil, nil)
	if err != nil {
		_ = handle.Close()
		t.Fatalf("Iterator: %v", err)
	}
	seen := 0
	for ; it.Valid(); it.Next() {
		k := string(it.Key())
		if !bytes.Equal(it.Value(), want[k]) {
			_ = it.Close()
			_ = handle.Close()
			t.Fatalf("Iterator mismatch for %q", k)
		}
		seen++
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		_ = handle.Close()
		t.Fatalf("Iterator error: %v", err)
	}
	_ = it.Close()
	if seen != numKeys {
		_ = handle.Close()
		t.Fatalf("Iterator saw %d keys, want %d", seen, numKeys)
	}

	st := handle.Stats()
	if st.RangeCalls == 0 || st.BytesRead == 0 {
		_ = handle.Close()
		t.Fatalf("expected non-zero remote range stats, got %+v", st)
	}
	if err := handle.Close(); err != nil {
		t.Fatalf("handle.Close: %v", err)
	}

	// Reopen with fresh RAM cache and same DiskCache: must serve hits from DiskCache.
	handle2, err := objstore.OpenRemoteSnapshot(ctx, localIdxDir, fsBackend, "tenant-a/prod", objstore.OpenOptions{
		DiskCache: diskCache,
	})
	if err != nil {
		t.Fatalf("second OpenRemoteSnapshot: %v", err)
	}
	defer func() { _ = handle2.Close() }()
	got, err := handle2.DB.Get([]byte("kv-key-0000"))
	if err != nil {
		t.Fatalf("reopen Get: %v", err)
	}
	if !bytes.Equal(got, want["kv-key-0000"]) {
		t.Fatalf("reopen Get value mismatch")
	}
	st2 := handle2.Stats()
	if st2.DiskHits == 0 || st2.RangeCalls != 0 {
		t.Fatalf("expected warm disk-cache hits with 0 range calls, got %+v", st2)
	}
}

func TestFSBackend_PublishAndOpenRemoteSnapshot_CollectionsTCA(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	ctx := context.Background()
	srcDir := t.TempDir()
	const (
		numDocs = 48
		dims    = 16
	)
	rwOpts := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
	rwDB, closeRW, err := treedb.OpenBackend(rwOpts)
	if err != nil {
		t.Fatalf("treedb.OpenBackend RW: %v", err)
	}

	mgr := collections.NewCollectionManager(rwDB)
	const vecIndexName = "embedding_graph"
	var colMeta collections.CollectionMeta
	metaJSON := fmt.Sprintf(`{
		"name": "docs",
		"options": {
			"engine": "hybrid",
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"columns": [
					{"name": "time_us", "path": "time_us", "value_type": "int64"},
					{"name": "kind", "path": "kind", "value_type": "string", "dictionary": true},
					{"name": "embedding", "path": "embedding", "owner": "typed_column_part", "value_type": "float32_vector", "vector_dims": %d}
				],
				"sort_key": [{"column": "time_us"}]
			}
		},
		"vector_indexes": [{
			"name": %q,
			"field": "embedding",
			"metric": "cosine",
			"dimensions": %d,
			"m": 8,
			"ef_construction": 32,
			"ef_search": 32,
			"strategy": "column_graph"
		}]
	}`, dims, vecIndexName, dims)
	if err := json.Unmarshal([]byte(metaJSON), &colMeta); err != nil {
		_ = closeRW()
		t.Fatalf("unmarshal collection meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&colMeta); err != nil {
		_ = rwDB.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = rwDB.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	makeVec := func(seed int) []float32 {
		v := make([]float32, dims)
		var norm float64
		for i := 0; i < dims; i++ {
			val := math.Sin(float64(seed*17+i*3+1)) + 0.25*math.Cos(float64(seed+i*5))
			v[i] = float32(val)
			norm += val * val
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for i := range v {
			v[i] *= inv
		}
		return v
	}

	for i := 0; i < numDocs; i++ {
		id := fmt.Sprintf("doc-%06d", i)
		docObj := map[string]any{
			"id":        id,
			"time_us":   int64(1000 + i),
			"kind":      "article",
			"embedding": makeVec(i),
		}
		raw, err := json.Marshal(docObj)
		if err != nil {
			_ = rwDB.Close()
			t.Fatalf("marshal doc %d: %v", i, err)
		}
		if _, err := col.Insert([]byte(id), raw); err != nil {
			_ = rwDB.Close()
			t.Fatalf("Insert %s: %v", id, err)
		}
	}
	if _, err := col.RebuildVectorIndex(vecIndexName); err != nil {
		_ = rwDB.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	queryVec := makeVec(10)
	baseline, err := col.SearchVectorIndex(collections.VectorIndexSearchOptions{
		IndexName: vecIndexName,
		Query:     queryVec,
		TopK:      5,
	})
	if err != nil {
		_ = rwDB.Close()
		t.Fatalf("baseline SearchVectorIndex: %v", err)
	}
	if len(baseline.Results) == 0 {
		_ = rwDB.Close()
		t.Fatalf("expected non-empty baseline vector search results")
	}
	if err := mgr.Close(); err != nil {
		_ = rwDB.Close()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := closeRW(); err != nil {
		t.Fatalf("closeRW: %v", err)
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	manifest, err := objstore.PublishSnapshot(ctx, nil, srcDir, fsBackend, "col-test", objstore.PublishOptions{
		SnapshotID: "snap-col-1",
		BlockSize:  16 << 10,
	})
	if err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if len(manifest.RemoteColumnAssets) == 0 {
		t.Fatalf("expected at least one RemoteColumnAssets (.tca) entry in manifest")
	}

	localIdxDir := t.TempDir()
	h, err := objstore.OpenRemoteBackend(ctx, localIdxDir, fsBackend, "col-test", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteBackend: %v", err)
	}
	defer func() { _ = h.Close() }()
	assertNoLocalLogOrTCAFiles(t, localIdxDir)

	roMgr := collections.NewCollectionManager(h.Backend)
	roCol, err := roMgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("ro OpenCollection: %v", err)
	}
	got, err := roCol.SearchVectorIndex(collections.VectorIndexSearchOptions{
		IndexName: vecIndexName,
		Query:     queryVec,
		TopK:      5,
	})
	if err != nil {
		t.Fatalf("remote SearchVectorIndex: %v", err)
	}
	if len(got.Results) != len(baseline.Results) {
		t.Fatalf("remote SearchVectorIndex len=%d, want %d", len(got.Results), len(baseline.Results))
	}
	for i := range baseline.Results {
		if !bytes.Equal(got.Results[i].ID, baseline.Results[i].ID) {
			t.Fatalf("result[%d] ID=%q, want %q", i, got.Results[i].ID, baseline.Results[i].ID)
		}
	}
	docBytes, err := roCol.Get([]byte("doc-000010"))
	if err != nil {
		t.Fatalf("roCol.Get: %v", err)
	}
	if !bytes.Contains(docBytes, []byte(`"doc-000010"`)) {
		t.Fatalf("unexpected doc payload: %s", docBytes)
	}
	if st := h.Stats(); st.RangeCalls == 0 || st.BytesRead == 0 {
		t.Fatalf("expected non-zero remote range stats for .tca/.log, got %+v", st)
	}
}

func TestHTTPBackend_RangeVerificationAndStaleDetection(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 2048) // 32 KiB
	payloadSHA := testSHA256(payload)

	var (
		mu              sync.Mutex
		mode            = "ok"
		currentETag     = `"etag-v1"`
		sawIdentity     atomic.Int64
		sawAuthHeader   atomic.Int64
		badAcceptHeader atomic.Int64
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer test-token" {
			sawAuthHeader.Add(1)
		}
		if r.Header.Get("Accept-Encoding") == "identity" {
			sawIdentity.Add(1)
		} else {
			badAcceptHeader.Add(1)
		}

		mu.Lock()
		curMode := mode
		etag := currentETag
		mu.Unlock()

		switch curMode {
		case "404":
			http.Error(w, "not found", http.StatusNotFound)
			return
		case "416":
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(payload)))
			http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		case "200":
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}

		rangeHdr := r.Header.Get("Range")
		if !strings.HasPrefix(rangeHdr, "bytes=") {
			http.Error(w, "missing range", http.StatusBadRequest)
			return
		}
		parts := strings.SplitN(strings.TrimPrefix(rangeHdr, "bytes="), "-", 2)
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if end >= int64(len(payload)) {
			end = int64(len(payload)) - 1
		}
		chunk := payload[start : end+1]

		total := int64(len(payload))
		if curMode == "bad-total" {
			total = int64(len(payload)) + 4096
		}
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
		w.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(chunk)
	}))
	defer srv.Close()

	// Intentionally pass Accept-Encoding: gzip in Headers to verify HTTPBackend
	// ALWAYS overrides it with Accept-Encoding: identity on Range GETs.
	httpBackend := objstore.NewHTTPBackend(srv.URL, srv.Client(), map[string]string{
		"Authorization":   "Bearer test-token",
		"Accept-Encoding": "gzip",
	})

	diskCache, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}
	ramCache := objstore.NewSharedRangeBlockCache(1 << 20)

	rd, err := objstore.NewCachedRangeReaderAt(httpBackend, "objects/aa/seg.log", payloadSHA, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: 4096,
		RAMCache:  ramCache,
		DiskCache: diskCache,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = rd.Close() }()

	// 1. Block 0 succeeds and pins ETag "etag-v1".
	buf := make([]byte, 256)
	if n, err := rd.ReadAt(buf, 0); err != nil || n != len(buf) || !bytes.Equal(buf, payload[:256]) {
		t.Fatalf("block 0 ReadAt failed: n=%d err=%v", n, err)
	}
	if badAcceptHeader.Load() != 0 || sawIdentity.Load() == 0 || sawAuthHeader.Load() == 0 {
		t.Fatalf("expected Accept-Encoding: identity and Authorization header on all Range calls (identity=%d bad=%d auth=%d)",
			sawIdentity.Load(), badAcceptHeader.Load(), sawAuthHeader.Load())
	}

	// 2. Content-Range total mismatch on block 1 -> ErrRemoteSnapshotStale & DiskCache NOT poisoned.
	mu.Lock()
	mode = "bad-total"
	mu.Unlock()
	if _, err := rd.ReadAt(buf, 4096); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("expected ErrRemoteSnapshotStale on Content-Range total mismatch, got %v", err)
	}
	if _, ok := diskCache.Get(objstore.BlockKey{SegmentSHA256: payloadSHA, BlockSize: 4096, BlockIdx: 1}); ok {
		t.Fatalf("DiskRangeBlockCache was poisoned by Content-Range mismatch")
	}

	// 3. ETag drift on block 2 -> ErrRemoteSnapshotStale & DiskCache NOT poisoned.
	mu.Lock()
	mode = "ok"
	currentETag = `"etag-v2-mutated"`
	mu.Unlock()
	if _, err := rd.ReadAt(buf, 8192); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("expected ErrRemoteSnapshotStale on ETag drift, got %v", err)
	}
	if _, ok := diskCache.Get(objstore.BlockKey{SegmentSHA256: payloadSHA, BlockSize: 4096, BlockIdx: 2}); ok {
		t.Fatalf("DiskRangeBlockCache was poisoned by ETag drift")
	}

	// 4. HTTP 416 -> ErrRemoteSnapshotStale.
	mu.Lock()
	mode = "416"
	mu.Unlock()
	if _, err := rd.ReadAt(buf, 12288); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("expected ErrRemoteSnapshotStale on HTTP 416, got %v", err)
	}

	// 5. HTTP 404 -> ErrRemoteSnapshotStale.
	mu.Lock()
	mode = "404"
	mu.Unlock()
	if _, err := rd.ReadAt(buf, 16384); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("expected ErrRemoteSnapshotStale on HTTP 404, got %v", err)
	}

	// 6. HTTP 200 (server ignored Range) -> ErrRemoteSnapshotStale.
	mu.Lock()
	mode = "200"
	currentETag = `"etag-v1"`
	mu.Unlock()
	if _, err := rd.ReadAt(buf, 20480); !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("expected ErrRemoteSnapshotStale on HTTP 200 for Range request, got %v", err)
	}
}

func TestCachedRangeReaderAt_ConcurrentSingleflightDedup(t *testing.T) {
	payload := bytes.Repeat([]byte("singleflight-dedup-block-data-!!"), 512) // 16 KiB
	payloadSHA := testSHA256(payload)
	var rangeReqs atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rangeReqs.Add(1)
		time.Sleep(25 * time.Millisecond)
		parts := strings.SplitN(strings.TrimPrefix(r.Header.Get("Range"), "bytes="), "-", 2)
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if end >= int64(len(payload)) {
			end = int64(len(payload)) - 1
		}
		chunk := payload[start : end+1]
		w.Header().Set("ETag", `"sf-etag"`)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(chunk)
	}))
	defer srv.Close()

	backend := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	ramCache := objstore.NewSharedRangeBlockCache(1 << 20)
	rd, err := objstore.NewCachedRangeReaderAt(backend, "objects/sf/seg.log", payloadSHA, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: 4096,
		RAMCache:  ramCache,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = rd.Close() }()

	const workers = 32
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			buf := make([]byte, 128)
			n, err := rd.ReadAt(buf, 64)
			if err != nil {
				errs <- err
				return
			}
			if n != 128 || !bytes.Equal(buf, payload[64:192]) {
				errs <- fmt.Errorf("data mismatch: n=%d", n)
			}
		}()
	}
	close(startCh)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent ReadAt error: %v", err)
	}
	if got := rangeReqs.Load(); got != 1 {
		t.Fatalf("expected singleflight to deduplicate %d concurrent misses into 1 HTTP Range call, got %d", workers, got)
	}
	if st := rd.Stats(); st.RangeCalls != 1 {
		t.Fatalf("expected Stats.RangeCalls == 1, got %+v", st)
	}
}

func TestBlockCache_ContentAddressedIsolationAcrossRebuilds(t *testing.T) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	// Simulate two rebuilds that produce the exact same relative path
	// "value_vlog/value-l0-000001.log" with completely different contents/hashes.
	dataA := bytes.Repeat([]byte("AAAA"), 2048)
	dataB := bytes.Repeat([]byte("BBBB"), 2048)
	shaA := testSHA256(dataA)
	shaB := testSHA256(dataB)

	keyA := fmt.Sprintf("objects/%s/%s/value-l0-000001.log", shaA[:2], shaA)
	keyB := fmt.Sprintf("objects/%s/%s/value-l0-000001.log", shaB[:2], shaB)
	if err := fsBackend.Put(ctx, keyA, dataA, "application/octet-stream"); err != nil {
		t.Fatalf("Put A: %v", err)
	}
	if err := fsBackend.Put(ctx, keyB, dataB, "application/octet-stream"); err != nil {
		t.Fatalf("Put B: %v", err)
	}

	sharedRAM := objstore.NewSharedRangeBlockCache(1 << 20)
	sharedDisk, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}

	rdA, err := objstore.NewCachedRangeReaderAt(fsBackend, keyA, shaA, int64(len(dataA)), objstore.RangeReaderOptions{
		BlockSize: 4096,
		RAMCache:  sharedRAM,
		DiskCache: sharedDisk,
	})
	if err != nil {
		t.Fatalf("reader A: %v", err)
	}
	defer func() { _ = rdA.Close() }()

	rdB, err := objstore.NewCachedRangeReaderAt(fsBackend, keyB, shaB, int64(len(dataB)), objstore.RangeReaderOptions{
		BlockSize: 4096,
		RAMCache:  sharedRAM,
		DiskCache: sharedDisk,
	})
	if err != nil {
		t.Fatalf("reader B: %v", err)
	}
	defer func() { _ = rdB.Close() }()

	bufA := make([]byte, 64)
	if _, err := rdA.ReadAt(bufA, 0); err != nil {
		t.Fatalf("ReadAt A: %v", err)
	}
	if !bytes.Equal(bufA, dataA[:64]) {
		t.Fatalf("ReadAt A returned wrong bytes")
	}

	bufB := make([]byte, 64)
	if _, err := rdB.ReadAt(bufB, 0); err != nil {
		t.Fatalf("ReadAt B: %v", err)
	}
	if !bytes.Equal(bufB, dataB[:64]) {
		t.Fatalf("cross-rebuild cache poisoning detected: ReadAt B returned %q instead of %q", bufB[:8], dataB[:8])
	}
}

func TestDiskRangeBlockCache_CorruptEntryFallsBackToRemote(t *testing.T) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	data := bytes.Repeat([]byte("crc32c-disk-block-verify-payload"), 256) // 8 KiB
	sha := testSHA256(data)
	key := fmt.Sprintf("objects/%s/%s/seg.log", sha[:2], sha)
	if err := fsBackend.Put(ctx, key, data, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	ramCache := objstore.NewSharedRangeBlockCache(1 << 20)
	diskCache, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}

	rd, err := objstore.NewCachedRangeReaderAt(fsBackend, key, sha, int64(len(data)), objstore.RangeReaderOptions{
		BlockSize: 4096,
		RAMCache:  ramCache,
		DiskCache: diskCache,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = rd.Close() }()

	buf := make([]byte, 128)
	if _, err := rd.ReadAt(buf, 0); err != nil {
		t.Fatalf("initial ReadAt: %v", err)
	}

	// Clear RAM and corrupt 1 payload byte on disk.
	ramCache.Clear()
	blkPath, err := diskCache.BlockPath(objstore.BlockKey{SegmentSHA256: sha, BlockSize: 4096, BlockIdx: 0})
	if err != nil {
		t.Fatalf("BlockPath: %v", err)
	}
	rawDisk, err := os.ReadFile(blkPath)
	if err != nil {
		t.Fatalf("ReadFile disk block: %v", err)
	}
	rawDisk[len(rawDisk)-1] ^= 0xff
	if err := os.WriteFile(blkPath, rawDisk, 0o644); err != nil {
		t.Fatalf("corrupt disk block: %v", err)
	}

	// ReadAt must detect CRC32C mismatch, ignore the corrupt file, and fall back to remote fetch.
	buf2 := make([]byte, 128)
	if _, err := rd.ReadAt(buf2, 0); err != nil {
		t.Fatalf("fallback ReadAt: %v", err)
	}
	if !bytes.Equal(buf2, data[:128]) {
		t.Fatalf("fallback ReadAt returned corrupted bytes")
	}
	if st := rd.Stats(); st.RangeCalls != 2 || st.DiskHits != 0 {
		t.Fatalf("expected fallback remote fetch (RangeCalls=2, DiskHits=0), got %+v", st)
	}
}

func TestOpenRemoteSnapshot_MetaSHA256AndPostOpenValidityMarker(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	ctx := context.Background()
	srcDir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64

	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open RW: %v", err)
	}
	if err := d.SetSync([]byte("k1"), bytes.Repeat([]byte("v1-"), 40)); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync k1: %v", err)
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		_ = d.Close()
		t.Fatalf("NewFSBackend: %v", err)
	}
	m1, err := objstore.PublishSnapshot(ctx, d, srcDir, fsBackend, "marker-test", objstore.PublishOptions{
		SnapshotID: "snap-1",
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot 1: %v", err)
	}

	// 1. Tamper with meta.tar.zst -> OpenRemoteSnapshot must fail before unpacking
	//    and leave NO validity marker.
	origMeta, err := fsBackend.Get(ctx, "marker-test/"+m1.MetaFile)
	if err != nil {
		_ = d.Close()
		t.Fatalf("Get origMeta: %v", err)
	}
	tampered := bytes.Clone(origMeta)
	tampered[0] ^= 0xff
	if err := fsBackend.Put(ctx, "marker-test/"+m1.MetaFile, tampered, "application/zstd"); err != nil {
		_ = d.Close()
		t.Fatalf("Put tampered meta: %v", err)
	}
	localIdxDir := t.TempDir()
	if h, err := objstore.OpenRemoteSnapshot(ctx, localIdxDir, fsBackend, "marker-test", objstore.OpenOptions{}); err == nil {
		_ = h.Close()
		_ = d.Close()
		t.Fatalf("expected OpenRemoteSnapshot to fail on tampered meta_sha256")
	}
	if _, err := os.Stat(filepath.Join(localIdxDir, ".objstore_valid.json")); !os.IsNotExist(err) {
		_ = d.Close()
		t.Fatalf("validity marker must not exist after failed meta_sha256 open")
	}

	// Restore valid meta.tar.zst, but publish a broken manifest with truncated segment size
	// so treedb.Open fails AFTER unpack+rebind. Verify validity marker is NOT written.
	if err := fsBackend.Put(ctx, "marker-test/"+m1.MetaFile, origMeta, "application/zstd"); err != nil {
		_ = d.Close()
		t.Fatalf("restore origMeta: %v", err)
	}
	brokenManifest := *m1
	brokenManifest.RemoteSegments = append([]objstore.RemoteObjectRef(nil), m1.RemoteSegments...)
	brokenManifest.RemoteSegments[0].Bytes = 1 // forces treedb.Open to fail closed
	brokenRaw, _ := json.Marshal(brokenManifest)
	if err := fsBackend.Put(ctx, "marker-test/broken-manifest.json", brokenRaw, "application/json"); err != nil {
		_ = d.Close()
		t.Fatalf("put broken manifest: %v", err)
	}
	if h, err := objstore.OpenRemoteSnapshot(ctx, localIdxDir, fsBackend, "marker-test", objstore.OpenOptions{
		ManifestKey: "broken-manifest.json",
	}); err == nil {
		_ = h.Close()
		_ = d.Close()
		t.Fatalf("expected OpenRemoteSnapshot to fail when treedb.Open rejects truncated segment")
	}
	if _, err := os.Stat(filepath.Join(localIdxDir, ".objstore_valid.json")); !os.IsNotExist(err) {
		_ = d.Close()
		t.Fatalf("validity marker must NOT be written when treedb.Open fails")
	}

	// 2. Now open with the valid manifest -> succeeds and writes validity marker.
	h1, err := objstore.OpenRemoteSnapshot(ctx, localIdxDir, fsBackend, "marker-test", objstore.OpenOptions{})
	if err != nil {
		_ = d.Close()
		t.Fatalf("valid OpenRemoteSnapshot: %v", err)
	}
	if _, err := os.Stat(filepath.Join(localIdxDir, ".objstore_valid.json")); err != nil {
		_ = h1.Close()
		_ = d.Close()
		t.Fatalf("expected validity marker after successful OpenRemoteSnapshot: %v", err)
	}
	if err := h1.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("h1.Close: %v", err)
	}

	// 3. Publish a newer snapshot with a new key -> opening on the same localIdxDir
	//    must invalidate the stale marker, unpack the new meta, and see "k2".
	if err := d.SetSync([]byte("k2"), bytes.Repeat([]byte("v2-"), 40)); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync k2: %v", err)
	}
	if _, err := objstore.PublishSnapshot(ctx, d, srcDir, fsBackend, "marker-test", objstore.PublishOptions{
		SnapshotID: "snap-2",
	}); err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot 2: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close RW: %v", err)
	}

	h2, err := objstore.OpenRemoteSnapshot(ctx, localIdxDir, fsBackend, "marker-test", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot snap-2: %v", err)
	}
	defer func() { _ = h2.Close() }()
	got2, err := h2.DB.Get([]byte("k2"))
	if err != nil {
		t.Fatalf("Get k2 from snap-2: %v", err)
	}
	if !bytes.Equal(got2, bytes.Repeat([]byte("v2-"), 40)) {
		t.Fatalf("Get k2 mismatch")
	}
}

func TestBlockCache_BlockSizeIsolationAcrossReaders(t *testing.T) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	payload := []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!!")
	sha := testSHA256(payload)
	key := fmt.Sprintf("objects/%s/%s/seg.log", sha[:2], sha)
	if err := fsBackend.Put(ctx, key, payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	sharedRAM := objstore.NewSharedRangeBlockCache(1 << 20)
	sharedDisk, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}

	rd8, err := objstore.NewCachedRangeReaderAt(fsBackend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: 8,
		RAMCache:  sharedRAM,
		DiskCache: sharedDisk,
	})
	if err != nil {
		t.Fatalf("reader BlockSize=8: %v", err)
	}
	defer func() { _ = rd8.Close() }()

	rd4, err := objstore.NewCachedRangeReaderAt(fsBackend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: 4,
		RAMCache:  sharedRAM,
		DiskCache: sharedDisk,
	})
	if err != nil {
		t.Fatalf("reader BlockSize=4: %v", err)
	}
	defer func() { _ = rd4.Close() }()

	// Populate BlockSize=8 block 1 (bytes [8:16]) in both RAM and Disk caches.
	got8 := make([]byte, 8)
	if _, err := rd8.ReadAt(got8, 8); err != nil {
		t.Fatalf("rd8 ReadAt(8): %v", err)
	}
	if !bytes.Equal(got8, payload[8:16]) {
		t.Fatalf("rd8 ReadAt(8) = %q, want %q", got8, payload[8:16])
	}

	// Read BlockSize=4 block 1 (bytes [4:8]) via shared RAM cache: must NOT alias BlockSize=8 block 1!
	got4 := make([]byte, 4)
	if _, err := rd4.ReadAt(got4, 4); err != nil {
		t.Fatalf("rd4 ReadAt(4): %v", err)
	}
	if !bytes.Equal(got4, payload[4:8]) {
		t.Fatalf("BlockSize RAM cache aliasing: rd4 ReadAt(4) = %q, want %q", got4, payload[4:8])
	}

	// Clear RAM cache and verify DiskRangeBlockCache also isolates BlockSize=8 vs BlockSize=4.
	sharedRAM.Clear()
	got4Disk := make([]byte, 4)
	if _, err := rd4.ReadAt(got4Disk, 4); err != nil {
		t.Fatalf("rd4 disk ReadAt(4): %v", err)
	}
	if !bytes.Equal(got4Disk, payload[4:8]) {
		t.Fatalf("BlockSize Disk cache aliasing: rd4 ReadAt(4) = %q, want %q", got4Disk, payload[4:8])
	}
	got8Disk := make([]byte, 8)
	if _, err := rd8.ReadAt(got8Disk, 8); err != nil {
		t.Fatalf("rd8 disk ReadAt(8): %v", err)
	}
	if !bytes.Equal(got8Disk, payload[8:16]) {
		t.Fatalf("BlockSize Disk cache aliasing: rd8 ReadAt(8) = %q, want %q", got8Disk, payload[8:16])
	}
}

func TestPublishIncrementalSnapshot_OOfDelta(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	ctx := context.Background()
	srcDir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64

	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open RW: %v", err)
	}

	want := make(map[string][]byte)
	writeBatch := func(dbHandle *treedb.DB, prefix string, count int) {
		b := dbHandle.NewBatch()
		for i := 0; i < count; i++ {
			k := fmt.Sprintf("%s-%04d", prefix, i)
			v := []byte(fmt.Sprintf("payload-%s-%04d-%s", prefix, i, strings.Repeat("incremental-segment-data-", 40)))
			want[k] = v
			if err := b.Set([]byte(k), v); err != nil {
				t.Fatalf("batch Set %s: %v", k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("batch WriteSync %s: %v", prefix, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("batch Close %s: %v", prefix, err)
		}
	}

	writeBatch(d, "wave1", 120)

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		_ = d.Close()
		t.Fatalf("NewFSBackend: %v", err)
	}
	counting := &countingPutBackend{Backend: fsBackend}

	m1, err := objstore.PublishSnapshot(ctx, d, srcDir, counting, "inc-test", objstore.PublishOptions{
		SnapshotID: "snap-inc-1",
		BlockSize:  16 << 10,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot wave1: %v", err)
	}
	if len(m1.RemoteSegments) < 2 {
		_ = d.Close()
		t.Fatalf("expected >=2 remote segments after wave1, got %d", len(m1.RemoteSegments))
	}
	// Close and reopen so wave1 segments are sealed immutable files and wave2
	// rotates into fresh segments.
	if err := d.Close(); err != nil {
		t.Fatalf("Close after wave1: %v", err)
	}
	d, err = treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen RW for wave2: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Write wave 2 to create newly sealed segments while wave1 segments remain unchanged.
	writeBatch(d, "wave2", 120)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after wave2: %v", err)
	}

	delta, err := objstore.SealedSegmentsSince(srcDir, m1)
	if err != nil {
		t.Fatalf("SealedSegmentsSince: %v", err)
	}
	if len(delta.UnchangedSegments) == 0 {
		t.Fatalf("expected >=1 unchanged sealed segment from wave1, got 0 (new=%v)", delta.NewSegments)
	}
	if len(delta.NewSegments) == 0 {
		t.Fatalf("expected >=1 new/grown segment after wave2, got 0")
	}

	unchangedKeys := make(map[string]struct{}, len(delta.UnchangedSegments))
	for _, ref := range delta.UnchangedSegments {
		unchangedKeys["inc-test/"+ref.ObjectKey] = struct{}{}
	}

	counting.resetCounts()
	m2, err := objstore.PublishIncrementalSnapshot(ctx, d, srcDir, counting, "inc-test", m1, objstore.PublishOptions{
		SnapshotID: "snap-inc-2",
		BlockSize:  16 << 10,
	})
	if err != nil {
		t.Fatalf("PublishIncrementalSnapshot wave2: %v", err)
	}

	// Verify 0 Put and 0 Stat calls touched any unchanged segment object key.
	counting.mu.Lock()
	putKeys := append([]string(nil), counting.putK...)
	statKeys := append([]string(nil), counting.statK...)
	counting.mu.Unlock()
	for _, k := range putKeys {
		if _, isUnchanged := unchangedKeys[k]; isUnchanged {
			t.Fatalf("PublishIncrementalSnapshot re-uploaded unchanged segment %q", k)
		}
	}
	for _, k := range statKeys {
		if _, isUnchanged := unchangedKeys[k]; isUnchanged {
			t.Fatalf("PublishIncrementalSnapshot called Stat on unchanged segment %q (expected O(delta) skip)", k)
		}
	}
	// Exact PUT budget: len(delta.NewSegments) + len(delta.NewColumnAssets) + 3 (meta + versioned manifest + pointer manifest).
	wantMaxPuts := int64(len(delta.NewSegments) + len(delta.NewColumnAssets) + 3)
	if got := counting.puts.Load(); got > wantMaxPuts {
		t.Fatalf("expected <= %d PUTs on incremental publish, got %d (puts=%v)", wantMaxPuts, got, putKeys)
	}
	if len(m2.RemoteSegments) < len(m1.RemoteSegments) {
		t.Fatalf("m2 remote segments shrank: %d < %d", len(m2.RemoteSegments), len(m1.RemoteSegments))
	}

	// Open m2 in a clean directory with zero local .log/.tca files and verify ALL wave1 + wave2 keys.
	localIdxDir := t.TempDir()
	h, err := objstore.OpenRemoteSnapshot(ctx, localIdxDir, fsBackend, "inc-test", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot m2: %v", err)
	}
	defer func() { _ = h.Close() }()
	assertNoLocalLogOrTCAFiles(t, localIdxDir)

	for k, wantVal := range want {
		gotVal, err := h.DB.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s) from m2: %v", k, err)
		}
		if !bytes.Equal(gotVal, wantVal) {
			t.Fatalf("Get(%s) mismatch from m2", k)
		}
	}
}

func TestPublishIncrementalSnapshot_DestinationAndIdentityGuards(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	makeDB := func(dir string, seed byte) (*treedb.DB, map[string][]byte) {
		opts := treedb.Options{
			Dir:                        dir,
			IndexOuterLeavesInValueLog: true,
		}
		opts.ValueLog.PointerThreshold = 64
		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open %s: %v", dir, err)
		}
		want := make(map[string][]byte)
		b := d.NewBatch()
		for i := 0; i < 40; i++ {
			k := fmt.Sprintf("guard-k-%04d", i)
			v := bytes.Repeat([]byte{seed, byte(i)}, 256)
			want[k] = v
			if err := b.Set([]byte(k), v); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync: %v", err)
		}
		_ = b.Close()
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		return d, want
	}

	// 1. Cross-prefix destination provenance guard: publishing to empty prefix-b
	// with prev from prefix-a must NOT skip uploading objects to prefix-b.
	dirA := t.TempDir()
	dbA, wantA := makeDB(dirA, 'A')
	defer func() { _ = dbA.Close() }()

	mA, err := objstore.PublishSnapshot(ctx, dbA, dirA, fsBackend, "prefix-a", objstore.PublishOptions{SnapshotID: "snap-a"})
	if err != nil {
		t.Fatalf("PublishSnapshot prefix-a: %v", err)
	}
	if _, err := objstore.PublishIncrementalSnapshot(ctx, dbA, dirA, fsBackend, "prefix-b", mA, objstore.PublishOptions{SnapshotID: "snap-b"}); err != nil {
		t.Fatalf("PublishIncrementalSnapshot prefix-b with prev=mA: %v", err)
	}
	hB, err := objstore.OpenRemoteSnapshot(ctx, t.TempDir(), fsBackend, "prefix-b", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot prefix-b: %v", err)
	}
	defer func() { _ = hB.Close() }()
	for k, wantVal := range wantA {
		got, err := hB.DB.Get([]byte(k))
		if err != nil || !bytes.Equal(got, wantVal) {
			t.Fatalf("prefix-b Get(%s) mismatch: err=%v", k, err)
		}
	}

	// 2. File identity guard: rebuilding a fresh DB with identical-size segments
	// at the same relative paths must NOT reuse stale hashes from mA.
	dirRebuilt := t.TempDir()
	dbRebuilt, wantRebuilt := makeDB(dirRebuilt, 'Z')
	defer func() { _ = dbRebuilt.Close() }()

	if _, err := objstore.PublishIncrementalSnapshot(ctx, dbRebuilt, dirRebuilt, fsBackend, "prefix-a", mA, objstore.PublishOptions{SnapshotID: "snap-rebuilt"}); err != nil {
		t.Fatalf("PublishIncrementalSnapshot rebuilt DB: %v", err)
	}
	hRebuilt, err := objstore.OpenRemoteSnapshot(ctx, t.TempDir(), fsBackend, "prefix-a", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot rebuilt DB: %v", err)
	}
	defer func() { _ = hRebuilt.Close() }()
	for k, wantVal := range wantRebuilt {
		got, err := hRebuilt.DB.Get([]byte(k))
		if err != nil || !bytes.Equal(got, wantVal) {
			t.Fatalf("rebuilt DB Get(%s) mismatch: got=%x want=%x err=%v", k, got[:min(8, len(got))], wantVal[:min(8, len(wantVal))], err)
		}
	}

	// 3. Same explicit SnapshotID across two distinct prefixes: prefix-c already
	// has a different manifest at snapshots/snap-1/manifest.json (from dbRebuilt).
	// Publishing dbA to prefix-c with prev from prefix-d (also snap-1) must
	// detect the manifest content mismatch and upload dbA's objects instead of
	// skipping them.
	mSharedD, err := objstore.PublishSnapshot(ctx, dbA, dirA, fsBackend, "prefix-d", objstore.PublishOptions{SnapshotID: "snap-1"})
	if err != nil {
		t.Fatalf("PublishSnapshot prefix-d snap-1: %v", err)
	}
	if _, err := objstore.PublishSnapshot(ctx, dbRebuilt, dirRebuilt, fsBackend, "prefix-c", objstore.PublishOptions{SnapshotID: "snap-1"}); err != nil {
		t.Fatalf("PublishSnapshot prefix-c snap-1: %v", err)
	}
	if _, err := objstore.PublishIncrementalSnapshot(ctx, dbA, dirA, fsBackend, "prefix-c", mSharedD, objstore.PublishOptions{SnapshotID: "snap-2"}); err != nil {
		t.Fatalf("PublishIncrementalSnapshot prefix-c with same-ID prev from prefix-d: %v", err)
	}
	hC, err := objstore.OpenRemoteSnapshot(ctx, t.TempDir(), fsBackend, "prefix-c", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot prefix-c: %v", err)
	}
	defer func() { _ = hC.Close() }()
	for k, wantVal := range wantA {
		got, err := hC.DB.Get([]byte(k))
		if err != nil || !bytes.Equal(got, wantVal) {
			t.Fatalf("prefix-c same-SnapshotID guard Get(%s) mismatch: err=%v", k, err)
		}
	}
}

func TestReadonlyPackageDoesNotImportObjstore(t *testing.T) {
	readonlyDir, err := filepath.Abs(filepath.Join("..", "readonly"))
	if err != nil {
		t.Fatalf("resolve readonly dir: %v", err)
	}
	entries, err := os.ReadDir(readonlyDir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", readonlyDir, err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(readonlyDir, entry.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", entry.Name(), err)
		}
		checked++
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				continue
			}
			if strings.Contains(p, "TreeDB/objstore") {
				t.Fatalf("TreeDB/readonly file %s must NOT import %q", entry.Name(), p)
			}
		}
	}
	if checked == 0 {
		t.Fatalf("expected to check Go files in %s", readonlyDir)
	}
}

func BenchmarkCachedRangeReaderAt_RAMHit(b *testing.B) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(b.TempDir())
	if err != nil {
		b.Fatalf("NewFSBackend: %v", err)
	}
	payload := bytes.Repeat([]byte("benchmark-ram-hit-block-payload-"), 8192) // 256 KiB
	sha := testSHA256(payload)
	key := fmt.Sprintf("objects/%s/%s/bench.log", sha[:2], sha)
	if err := fsBackend.Put(ctx, key, payload, "application/octet-stream"); err != nil {
		b.Fatalf("Put: %v", err)
	}

	ramCache := objstore.NewSharedRangeBlockCache(8 << 20)
	rd, err := objstore.NewCachedRangeReaderAt(fsBackend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: objstore.DefaultBlockSize,
		RAMCache:  ramCache,
	})
	if err != nil {
		b.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = rd.Close() }()

	buf := make([]byte, 4096)
	if _, err := rd.ReadAt(buf, 0); err != nil {
		b.Fatalf("warmup ReadAt: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		off := int64((i * 4096) % int(objstore.DefaultBlockSize-4096))
		if _, err := rd.ReadAt(buf, off); err != nil {
			b.Fatalf("ReadAt: %v", err)
		}
	}
}

func BenchmarkCachedRangeReaderAt_DiskHit(b *testing.B) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(b.TempDir())
	if err != nil {
		b.Fatalf("NewFSBackend: %v", err)
	}
	payload := bytes.Repeat([]byte("benchmark-disk-hit-block-payload"), 8192) // 256 KiB
	sha := testSHA256(payload)
	key := fmt.Sprintf("objects/%s/%s/bench.log", sha[:2], sha)
	if err := fsBackend.Put(ctx, key, payload, "application/octet-stream"); err != nil {
		b.Fatalf("Put: %v", err)
	}

	diskCache, err := objstore.NewDiskRangeBlockCache(b.TempDir())
	if err != nil {
		b.Fatalf("NewDiskRangeBlockCache: %v", err)
	}
	// RAMCache is nil so every ReadAt exercises the CRC32C DiskRangeBlockCache hit path.
	rd, err := objstore.NewCachedRangeReaderAt(fsBackend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: objstore.DefaultBlockSize,
		DiskCache: diskCache,
	})
	if err != nil {
		b.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = rd.Close() }()

	buf := make([]byte, 4096)
	if _, err := rd.ReadAt(buf, 0); err != nil {
		b.Fatalf("warmup ReadAt: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := rd.ReadAt(buf, 0); err != nil {
			b.Fatalf("ReadAt: %v", err)
		}
	}
}

func TestOpenHybridSnapshot_ColdReadsHotWritesReopenAndDeltaPublish(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	ctx := context.Background()
	srcDir := t.TempDir()
	srcOpts := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
	srcOpts.IndexOuterLeavesInValueLog = true
	srcOpts.ValueLog.PointerThreshold = 64

	srcDB, err := treedb.Open(srcOpts)
	if err != nil {
		t.Fatalf("Open src DB: %v", err)
	}

	want := make(map[string][]byte, 96)
	b := srcDB.NewBatch()
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("cold-key-%04d", i)
		v := []byte(fmt.Sprintf("cold-val-%04d-%s", i, strings.Repeat("immutable-cold-payload-", 10)))
		want[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("Set cold %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync src: %v", err)
	}
	_ = b.Close()

	backend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	prefix := "hybrid-snap"
	m1, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, backend, prefix, objstore.PublishOptions{
		SnapshotID: "cold-v1",
		BlockSize:  16 << 10,
	})
	if err != nil {
		t.Fatalf("PublishSnapshot cold-v1: %v", err)
	}
	if err := srcDB.Close(); err != nil {
		t.Fatalf("Close srcDB: %v", err)
	}
	if len(m1.RemoteSegments) == 0 {
		t.Fatal("expected >=1 remote segment in cold-v1")
	}

	// 1. Open cold-v1 in hybrid RW mode into a fresh localDir with RAM + disk range caches.
	hybridDir := t.TempDir()
	diskCache, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}
	ramCache := objstore.NewSharedRangeBlockCache(4 << 20)
	dbOpts := treedb.OptionsFor(treedb.ProfileDurable, hybridDir)
	dbOpts.IndexOuterLeavesInValueLog = true
	dbOpts.ValueLog.PointerThreshold = 64

	h1, err := objstore.OpenHybridSnapshot(ctx, hybridDir, backend, prefix, objstore.OpenOptions{
		RAMCache:       ramCache,
		DiskCache:      diskCache,
		PrefetchBlocks: 1,
		DBOptions:      &dbOpts,
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot #1: %v", err)
	}

	// Verify all cold keys stream from object storage with 0 cold .log files on disk.
	for k, wantVal := range want {
		got, err := h1.DB.Get([]byte(k))
		if err != nil {
			_ = h1.Close()
			t.Fatalf("hybrid Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, wantVal) {
			_ = h1.Close()
			t.Fatalf("hybrid Get(%s) mismatch", k)
		}
	}
	if st := h1.Stats(); st.RangeCalls == 0 || st.BytesRead == 0 {
		_ = h1.Close()
		t.Fatalf("expected non-zero remote range reads on cold keys, got %+v", st)
	}

	// 2. Write local hot keys, overwrite some cold keys, delete some cold keys, Checkpoint,
	// plus an uncheckpointed WAL batch to verify WAL replay on reopen.
	hb := h1.DB.NewBatch()
	for i := 0; i < 24; i++ {
		k := fmt.Sprintf("hot-key-%04d", i)
		v := []byte(fmt.Sprintf("hot-val-%04d-%s", i, strings.Repeat("local-hot-payload-", 10)))
		want[k] = v
		if err := hb.Set([]byte(k), v); err != nil {
			_ = h1.Close()
			t.Fatalf("Set hot %s: %v", k, err)
		}
	}
	for i := 0; i < 8; i++ {
		k := fmt.Sprintf("cold-key-%04d", i)
		v := []byte(fmt.Sprintf("overwritten-%04d-%s", i, strings.Repeat("hot-override-", 10)))
		want[k] = v
		if err := hb.Set([]byte(k), v); err != nil {
			_ = h1.Close()
			t.Fatalf("Overwrite cold %s: %v", k, err)
		}
	}
	deletedKeys := make([]string, 0, 8)
	for i := 8; i < 16; i++ {
		k := fmt.Sprintf("cold-key-%04d", i)
		delete(want, k)
		deletedKeys = append(deletedKeys, k)
		if err := hb.Delete([]byte(k)); err != nil {
			_ = h1.Close()
			t.Fatalf("Delete cold %s: %v", k, err)
		}
	}
	if err := hb.WriteSync(); err != nil {
		_ = h1.Close()
		t.Fatalf("WriteSync hot batch: %v", err)
	}
	_ = hb.Close()
	if err := h1.DB.Checkpoint(); err != nil {
		_ = h1.Close()
		t.Fatalf("Checkpoint hybrid #1: %v", err)
	}

	// Uncheckpointed WAL batch before close.
	wb := h1.DB.NewBatch()
	for i := 0; i < 8; i++ {
		k := fmt.Sprintf("wal-hot-%04d", i)
		v := []byte(fmt.Sprintf("wal-val-%04d-%s", i, strings.Repeat("wal-replay-", 10)))
		want[k] = v
		if err := wb.Set([]byte(k), v); err != nil {
			_ = h1.Close()
			t.Fatalf("Set wal-hot %s: %v", k, err)
		}
	}
	if err := wb.WriteSync(); err != nil {
		_ = h1.Close()
		t.Fatalf("WriteSync wal batch: %v", err)
	}
	_ = wb.Close()

	if err := h1.Close(); err != nil {
		t.Fatalf("Close hybrid #1: %v", err)
	}

	// 3. Reopen the SAME hybridDir via OpenHybridSnapshot: must preserve all local
	// hot writes (checkpointed + WAL-replayed) AND cold reads.
	h2, err := objstore.OpenHybridSnapshot(ctx, hybridDir, backend, prefix, objstore.OpenOptions{
		RAMCache:       ramCache,
		DiskCache:      diskCache,
		PrefetchBlocks: 1,
		DBOptions:      &dbOpts,
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot #2 (reopen): %v", err)
	}
	for k, wantVal := range want {
		got, err := h2.DB.Get([]byte(k))
		if err != nil {
			_ = h2.Close()
			t.Fatalf("reopen Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, wantVal) {
			_ = h2.Close()
			t.Fatalf("reopen Get(%s) mismatch", k)
		}
	}
	for _, k := range deletedKeys {
		got, err := h2.DB.Get([]byte(k))
		if err != nil {
			_ = h2.Close()
			t.Fatalf("reopen Get(deleted %s): %v", k, err)
		}
		if got != nil {
			_ = h2.Close()
			t.Fatalf("expected deleted cold key %s absent after reopen, got %d bytes", k, len(got))
		}
	}

	// 4. Incremental delta publish from hybridDir carries forward cold remote
	// segments + uploads only new local hot segments.
	m2, err := objstore.PublishIncrementalSnapshot(ctx, h2.DB, hybridDir, backend, prefix, h2.Manifest, objstore.PublishOptions{
		SnapshotID: "hybrid-delta-v2",
		BlockSize:  16 << 10,
	})
	if err != nil {
		_ = h2.Close()
		t.Fatalf("PublishIncrementalSnapshot from hybridDir: %v", err)
	}
	if len(m2.RemoteSegments) <= len(m1.RemoteSegments) {
		_ = h2.Close()
		t.Fatalf("expected delta manifest to contain cold (%d) + new hot segments, got %d", len(m1.RemoteSegments), len(m2.RemoteSegments))
	}
	if err := h2.Close(); err != nil {
		t.Fatalf("Close hybrid #2: %v", err)
	}

	// 5. Fail-closed check: opening hybridDir against the newer pointer manifest
	// (hybrid-delta-v2 != cold-v1) must fail closed without wiping hybridDir.
	if _, err := objstore.OpenHybridSnapshot(ctx, hybridDir, backend, prefix, objstore.OpenOptions{
		DBOptions: &dbOpts,
	}); err == nil {
		t.Fatal("expected OpenHybridSnapshot on hybridDir with mismatched snapshot_id to fail closed")
	}
	// And opening hybridDir read-only via OpenRemoteSnapshot must also fail closed.
	if _, err := objstore.OpenRemoteSnapshot(ctx, hybridDir, backend, prefix, objstore.OpenOptions{
		ManifestKey: "snapshots/cold-v1/manifest.json",
	}); err == nil {
		t.Fatal("expected OpenRemoteSnapshot on hybridDir to fail closed")
	}

	// 6. Open the published delta snapshot (hybrid-delta-v2) in a fresh read-only
	// index-only directory (0 local .log/.tca files) and verify ALL cold + hot keys!
	roDir := t.TempDir()
	roHandle, err := objstore.OpenRemoteSnapshot(ctx, roDir, backend, prefix, objstore.OpenOptions{
		PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot hybrid-delta-v2: %v", err)
	}
	defer func() { _ = roHandle.Close() }()
	assertNoLocalLogOrTCAFiles(t, roDir)

	for k, wantVal := range want {
		got, err := roHandle.DB.Get([]byte(k))
		if err != nil {
			t.Fatalf("delta RO Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("delta RO Get(%s) mismatch", k)
		}
	}
	for _, k := range deletedKeys {
		got, err := roHandle.DB.Get([]byte(k))
		if err != nil {
			t.Fatalf("delta RO Get(deleted %s): %v", k, err)
		}
		if got != nil {
			t.Fatalf("expected deleted key %s absent in delta RO snapshot", k)
		}
	}
}

func TestOpenHybridSnapshot_RejectsSubstitutedPrevManifest(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	ctx := context.Background()
	backend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	const prefix = "subst-test"

	publishDB := func(snapID, valPrefix string) *objstore.SnapshotManifest {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.IndexOuterLeavesInValueLog = true
		opts.ValueLog.PointerThreshold = 64
		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open %s: %v", snapID, err)
		}
		b := d.NewBatch()
		for i := 0; i < 32; i++ {
			k := fmt.Sprintf("k-%04d", i)
			v := []byte(fmt.Sprintf("%s-%04d-%s", valPrefix, i, strings.Repeat("payload-", 16)))
			if err := b.Set([]byte(k), v); err != nil {
				_ = d.Close()
				t.Fatalf("Set %s/%s: %v", snapID, k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = d.Close()
			t.Fatalf("WriteSync %s: %v", snapID, err)
		}
		_ = b.Close()
		m, err := objstore.PublishSnapshot(ctx, d, dir, backend, prefix, objstore.PublishOptions{
			SnapshotID: snapID,
			BlockSize:  16 << 10,
		})
		if err != nil {
			_ = d.Close()
			t.Fatalf("PublishSnapshot %s: %v", snapID, err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close %s: %v", snapID, err)
		}
		return m
	}

	// Publish two independent DBs to the same backend+prefix with identical
	// segment filenames (value_vlog/value-l0-000001.log, leaf_vlog/...).
	mA := publishDB("db-a-v1", "database-A-secret")
	mB := publishDB("db-b-v1", "database-B-attacker")
	if len(mA.RemoteSegments) == 0 || len(mB.RemoteSegments) == 0 {
		t.Fatal("expected remote segments in both db-a and db-b")
	}

	// Open db-a in hybrid mode via its versioned manifest.
	hybridDir := t.TempDir()
	dbOpts := treedb.OptionsFor(treedb.ProfileDurable, hybridDir)
	dbOpts.IndexOuterLeavesInValueLog = true
	dbOpts.ValueLog.PointerThreshold = 64
	hA, err := objstore.OpenHybridSnapshot(ctx, hybridDir, backend, prefix, objstore.OpenOptions{
		ManifestKey: "snapshots/db-a-v1/manifest.json",
		DBOptions:   &dbOpts,
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot db-a: %v", err)
	}
	defer func() { _ = hA.Close() }()

	if err := hA.DB.SetSync([]byte("hot-a"), bytes.Repeat([]byte("hot-a-val-"), 16)); err != nil {
		t.Fatalf("SetSync hot-a: %v", err)
	}

	// Attempting to publish db-a's hybrid state using db-b's manifest (even with
	// VerifyPriorObjects=true) MUST fail closed because db-b's segment objects do
	// not match the mounted remote identities recorded for db-a.
	if _, err := objstore.PublishIncrementalSnapshot(ctx, hA.DB, hybridDir, backend, prefix, mB, objstore.PublishOptions{
		SnapshotID:         "bad-subst-delta",
		VerifyPriorObjects: true,
	}); err == nil {
		t.Fatal("expected PublishIncrementalSnapshot with substituted prev manifest mB to fail closed")
	}

	// Publishing with db-a's matching manifest mA succeeds cleanly.
	if _, err := objstore.PublishIncrementalSnapshot(ctx, hA.DB, hybridDir, backend, prefix, mA, objstore.PublishOptions{
		SnapshotID: "valid-a-delta",
	}); err != nil {
		t.Fatalf("PublishIncrementalSnapshot with matching mA failed: %v", err)
	}
}
