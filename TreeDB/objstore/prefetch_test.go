package objstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/objstore"
)

func startSimulatedRTTRangeServer(t *testing.T, payload []byte, etag string, rtt time.Duration, staleAfterCalls int64) (*httptest.Server, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	var (
		totalCalls atomic.Int64
		inFlight   atomic.Int64
		maxFlight  atomic.Int64
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		cur := inFlight.Add(1)
		for {
			prev := maxFlight.Load()
			if cur <= prev || maxFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		callNum := totalCalls.Add(1)
		if rtt > 0 {
			time.Sleep(rtt)
		}

		rng := strings.TrimSpace(r.Header.Get("Range"))
		if !strings.HasPrefix(rng, "bytes=") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
		if len(parts) != 2 {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		start, err1 := strconv.ParseInt(parts[0], 10, 64)
		end, err2 := strconv.ParseInt(parts[1], 10, 64)
		if err1 != nil || err2 != nil || start < 0 || end < start || end >= int64(len(payload)) {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}

		respETag := etag
		if staleAfterCalls > 0 && callNum >= staleAfterCalls {
			respETag = `"drifted-etag-stale"`
		}
		w.Header().Set("ETag", respETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	t.Cleanup(srv.Close)
	return srv, &totalCalls, &maxFlight
}

func deterministicPayload(size int) []byte {
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte((i*31 + i/257 + 17) & 0xff)
	}
	return buf
}

func sha256HexForPrefetchTest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestCachedRangeReaderAt_ParallelPrefetchAndReadAt_25msRTT(t *testing.T) {
	const (
		payloadSize = 4 << 20 // 4 MiB = 32 x 128 KiB blocks = 8 x 512 KiB chunks
		rtt         = 25 * time.Millisecond
		etag        = `"etag-o5-1-v1"`
		key         = "objects/tca/pack.tca"
	)
	payload := deterministicPayload(payloadSize)
	sha := sha256HexForPrefetchTest(payload)

	srv, totalCalls, maxFlight := startSimulatedRTTRangeServer(t, payload, etag, rtt, 0)
	client := srv.Client()
	client.Transport.(*http.Transport).MaxIdleConnsPerHost = 16
	client.Transport.(*http.Transport).MaxConnsPerHost = 16
	backend := objstore.NewHTTPBackend(srv.URL, client, nil)

	// 1. Serial ReadAt (PrefetchConcurrency: 1) vs Parallel ReadAt (PrefetchConcurrency: 8).
	serialReader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 1,
		RAMCache:            objstore.NewSharedRangeBlockCache(16 << 20),
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt serial: %v", err)
	}
	defer func() { _ = serialReader.Close() }()

	serialBuf := make([]byte, payloadSize)
	t0 := time.Now()
	n, err := serialReader.ReadAt(serialBuf, 0)
	serialReadDur := time.Since(t0)
	if err != nil || n != payloadSize {
		t.Fatalf("serial ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(serialBuf, payload) {
		t.Fatalf("serial ReadAt payload mismatch")
	}
	serialReadCalls := serialReader.Stats().RangeCalls

	parallelRAM := objstore.NewSharedRangeBlockCache(16 << 20)
	parallelDisk, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}
	parallelReader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 8,
		RAMCache:            parallelRAM,
		DiskCache:           parallelDisk,
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt parallel: %v", err)
	}
	defer func() { _ = parallelReader.Close() }()

	maxFlight.Store(0)
	parallelBuf := make([]byte, payloadSize)
	t1 := time.Now()
	n, err = parallelReader.ReadAt(parallelBuf, 0)
	parallelReadDur := time.Since(t1)
	if err != nil || n != payloadSize {
		t.Fatalf("parallel ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(parallelBuf, payload) {
		t.Fatalf("parallel ReadAt payload mismatch")
	}
	parallelReadStats := parallelReader.Stats()
	readSpeedup := float64(serialReadDur) / float64(parallelReadDur)
	t.Logf("ReadAt 4MiB @25ms RTT: serial=%v (calls=%d) parallel=%v (calls=%d maxInFlight=%d) speedup=%.2fx",
		serialReadDur, serialReadCalls, parallelReadDur, parallelReadStats.RangeCalls, maxFlight.Load(), readSpeedup)
	if readSpeedup < 4.0 {
		t.Fatalf("expected parallel ReadAt speedup >= 4.0x over serial, got %.2fx (serial=%v parallel=%v)", readSpeedup, serialReadDur, parallelReadDur)
	}

	// Warm ReadAt must issue 0 additional origin calls.
	callsBeforeWarm := totalCalls.Load()
	warmBuf := make([]byte, payloadSize)
	if n, err := parallelReader.ReadAt(warmBuf, 0); err != nil || n != payloadSize {
		t.Fatalf("warm ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(warmBuf, payload) {
		t.Fatalf("warm ReadAt payload mismatch")
	}
	if got := totalCalls.Load(); got != callsBeforeWarm {
		t.Fatalf("warm ReadAt issued %d unexpected origin calls", got-callsBeforeWarm)
	}

	// Verify DiskRangeBlockCache was populated with valid CRC32C blocks: a fresh
	// reader with empty RAM cache + same DiskCache must read all 4 MiB with 0 origin calls.
	diskWarmReader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 8,
		RAMCache:            objstore.NewSharedRangeBlockCache(16 << 20),
		DiskCache:           parallelDisk,
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt diskWarm: %v", err)
	}
	defer func() { _ = diskWarmReader.Close() }()
	diskBuf := make([]byte, payloadSize)
	if n, err := diskWarmReader.ReadAt(diskBuf, 0); err != nil || n != payloadSize {
		t.Fatalf("diskWarm ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(diskBuf, payload) {
		t.Fatalf("diskWarm ReadAt payload mismatch")
	}
	if st := diskWarmReader.Stats(); st.RangeCalls != 0 || st.DiskHits == 0 {
		t.Fatalf("expected diskWarm ReadAt to hit DiskCache with 0 origin calls, got %+v", st)
	}

	// 2. Serial PrefetchRange (PrefetchConcurrency: 1) vs Parallel PrefetchRange (PrefetchConcurrency: 8).
	serialPrefetchReader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 1,
		RAMCache:            objstore.NewSharedRangeBlockCache(16 << 20),
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt serialPrefetch: %v", err)
	}
	defer func() { _ = serialPrefetchReader.Close() }()

	t2 := time.Now()
	if err := serialPrefetchReader.PrefetchRange(context.Background(), 0, payloadSize); err != nil {
		t.Fatalf("serial PrefetchRange: %v", err)
	}
	serialPrefetchDur := time.Since(t2)

	parallelPrefetchReader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 8,
		RAMCache:            objstore.NewSharedRangeBlockCache(16 << 20),
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt parallelPrefetch: %v", err)
	}
	defer func() { _ = parallelPrefetchReader.Close() }()

	maxFlight.Store(0)
	t3 := time.Now()
	if err := parallelPrefetchReader.PrefetchRange(context.Background(), 0, payloadSize); err != nil {
		t.Fatalf("parallel PrefetchRange: %v", err)
	}
	parallelPrefetchDur := time.Since(t3)

	prefetchSpeedup := float64(serialPrefetchDur) / float64(parallelPrefetchDur)
	t.Logf("PrefetchRange 4MiB @25ms RTT: serial=%v (calls=%d) parallel=%v (calls=%d maxInFlight=%d) speedup=%.2fx",
		serialPrefetchDur, serialPrefetchReader.Stats().RangeCalls, parallelPrefetchDur, parallelPrefetchReader.Stats().RangeCalls, maxFlight.Load(), prefetchSpeedup)
	if maxFlight.Load() < 4 {
		t.Fatalf("expected parallel PrefetchRange maxInFlight >= 4, got %d", maxFlight.Load())
	}
	if prefetchSpeedup < 2.5 {
		t.Fatalf("expected parallel PrefetchRange speedup >= 2.5x over serial, got %.2fx (serial=%v parallel=%v)", prefetchSpeedup, serialPrefetchDur, parallelPrefetchDur)
	}

	callsAfterPrefetch := parallelPrefetchReader.Stats().RangeCalls
	checkBuf := make([]byte, payloadSize)
	if n, err := parallelPrefetchReader.ReadAt(checkBuf, 0); err != nil || n != payloadSize {
		t.Fatalf("post-PrefetchRange ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(checkBuf, payload) {
		t.Fatalf("post-PrefetchRange ReadAt payload mismatch")
	}
	if got := parallelPrefetchReader.Stats().RangeCalls; got != callsAfterPrefetch {
		t.Fatalf("post-PrefetchRange ReadAt issued %d unexpected origin calls", got-callsAfterPrefetch)
	}
}

func TestCachedRangeReaderAt_PrefetchRange_SingleflightDedup(t *testing.T) {
	const (
		payloadSize = 2 << 20 // 2 MiB = 16 x 128 KiB blocks
		rtt         = 20 * time.Millisecond
		etag        = `"etag-sf-v1"`
		key         = "objects/tca/sf.tca"
	)
	payload := deterministicPayload(payloadSize)
	sha := sha256HexForPrefetchTest(payload)

	srv, _, _ := startSimulatedRTTRangeServer(t, payload, etag, rtt, 0)
	client := srv.Client()
	client.Transport.(*http.Transport).MaxIdleConnsPerHost = 16
	backend := objstore.NewHTTPBackend(srv.URL, client, nil)

	reader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 8,
		RAMCache:            objstore.NewSharedRangeBlockCache(16 << 20),
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = reader.Close() }()

	const goroutines = 8
	var (
		wg    sync.WaitGroup
		errCh = make(chan error, goroutines)
	)
	startGate := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startGate
			if id%2 == 0 {
				if err := reader.PrefetchRange(context.Background(), 0, payloadSize); err != nil {
					errCh <- fmt.Errorf("goroutine %d PrefetchRange: %w", id, err)
					return
				}
			}
			got := make([]byte, payloadSize)
			n, err := reader.ReadAt(got, 0)
			if err != nil || n != payloadSize {
				errCh <- fmt.Errorf("goroutine %d ReadAt: n=%d err=%v", id, n, err)
				return
			}
			if !bytes.Equal(got, payload) {
				errCh <- fmt.Errorf("goroutine %d payload mismatch", id)
			}
		}(g)
	}
	close(startGate)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	st := reader.Stats()
	if st.OriginBytesRead != payloadSize {
		t.Fatalf("singleflight dedup violated: OriginBytesRead=%d want exactly %d (RangeCalls=%d)", st.OriginBytesRead, payloadSize, st.RangeCalls)
	}
}

func TestCachedRangeReaderAt_PrefetchRange_StaleFailClosed(t *testing.T) {
	const (
		payloadSize = 2 << 20
		etag        = `"etag-initial"`
		key         = "objects/tca/stale.tca"
	)
	payload := deterministicPayload(payloadSize)
	sha := sha256HexForPrefetchTest(payload)

	// Drift ETag on the 2nd Range GET.
	srv, _, _ := startSimulatedRTTRangeServer(t, payload, etag, 5*time.Millisecond, 2)
	backend := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)

	ramCache := objstore.NewSharedRangeBlockCache(16 << 20)
	diskCache, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}
	reader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 4,
		RAMCache:            ramCache,
		DiskCache:           diskCache,
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = reader.Close() }()

	err = reader.PrefetchRange(context.Background(), 0, payloadSize)
	if !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("expected ErrRemoteSnapshotStale from PrefetchRange, got %v", err)
	}

	// ReadAt over the full range must also fail closed with ErrRemoteSnapshotStale
	// (stale blocks were never cached).
	buf := make([]byte, payloadSize)
	_, err = reader.ReadAt(buf, 0)
	if !errors.Is(err, objstore.ErrRemoteSnapshotStale) {
		t.Fatalf("expected ErrRemoteSnapshotStale from ReadAt after drifted ETag, got %v", err)
	}
}

func TestCachedRangeReaderAt_ReadAt_SmallRAMCacheWindowing(t *testing.T) {
	const (
		payloadSize = 2 << 20 // 2 MiB
		etag        = `"etag-window"`
		key         = "objects/tca/window.tca"
	)
	payload := deterministicPayload(payloadSize)
	sha := sha256HexForPrefetchTest(payload)

	srv, _, _ := startSimulatedRTTRangeServer(t, payload, etag, 0, 0)
	backend := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)

	// RAMCache (512 KiB) is intentionally smaller than payloadSize (2 MiB).
	reader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 4,
		RAMCache:            objstore.NewSharedRangeBlockCache(512 << 10),
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = reader.Close() }()

	got := make([]byte, payloadSize)
	n, err := reader.ReadAt(got, 0)
	if err != nil || n != payloadSize {
		t.Fatalf("ReadAt with small RAMCache: n=%d err=%v", n, err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("ReadAt payload mismatch with small RAMCache windowing")
	}
}

func TestCachedRangeReaderAt_PrefetchRange_SkipsWhenExceedsRAMCache(t *testing.T) {
	const (
		payloadSize = 4 << 20 // 4 MiB
		etag        = `"etag-skip-small-ram"`
		key         = "objects/tca/skip-small-ram.tca"
	)
	payload := deterministicPayload(payloadSize)
	sha := sha256HexForPrefetchTest(payload)

	srv, totalCalls, _ := startSimulatedRTTRangeServer(t, payload, etag, 0, 0)
	backend := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)

	// RAMCache (1 MiB) is smaller than payloadSize (4 MiB) and DiskCache is nil.
	reader, err := objstore.NewCachedRangeReaderAt(backend, key, sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize:           objstore.DefaultBlockSize,
		PrefetchConcurrency: 4,
		RAMCache:            objstore.NewSharedRangeBlockCache(1 << 20),
		ETag:                etag,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = reader.Close() }()

	if err := reader.PrefetchRange(context.Background(), 0, payloadSize); err != nil {
		t.Fatalf("PrefetchRange: %v", err)
	}
	if got := totalCalls.Load(); got != 0 {
		t.Fatalf("PrefetchRange issued %d origin calls despite range exceeding RAMCache capacity with no disk cache", got)
	}

	got := make([]byte, payloadSize)
	n, err := reader.ReadAt(got, 0)
	if err != nil || n != payloadSize {
		t.Fatalf("ReadAt after skipped PrefetchRange: n=%d err=%v", n, err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("ReadAt payload mismatch")
	}
}
