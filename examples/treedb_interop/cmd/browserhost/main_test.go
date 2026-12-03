package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/snissn/gomap/examples/treedb_interop/ops"
)

type chunkReader struct {
	data []byte
	pos  int
	step int
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := r.step
	if n > len(p) {
		n = len(p)
	}
	if rem := len(r.data) - r.pos; n > rem {
		n = rem
	}
	copy(p[:n], r.data[r.pos:r.pos+n])
	r.pos += n
	return n, nil
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("boom") }

func openSeededBrowserHostDB(tb testing.TB) (*ops.DB, []byte, []byte) {
	tb.Helper()
	dir := tb.TempDir()
	d, err := ops.Open(dir)
	if err != nil {
		tb.Fatal(err)
	}
	if err := ops.Seed(d); err != nil {
		d.Close()
		tb.Fatal(err)
	}
	if err := d.Close(); err != nil {
		tb.Fatal(err)
	}
	d, err = ops.Open(dir)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = d.Close() })
	k, v := ops.FixtureBuffers(64, 0, true)
	return d, k, v
}

func TestBrowserHostGetContract(t *testing.T) {
	d, k, v := openSeededBrowserHostDB(t)
	host := "127.0.0.1:43210"
	h := newHandler(d, t.TempDir(), host)

	// 1-key and 64-key valid reads.
	for _, n := range []int{1, 64} {
		req := httptest.NewRequest(http.MethodPost, "http://"+host+"/get", bytes.NewReader(k[:n*ops.KeyBytes]))
		req.Host = host
		req.Header.Set("Origin", "http://"+host)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("batchSize=%d status=%d want 200 body=%q", n, rec.Code, rec.Body.String())
		}
		if gotCL := rec.Header().Get("Content-Length"); gotCL == "" {
			t.Fatalf("batchSize=%d missing explicit Content-Length", n)
		}
		if !bytes.Equal(rec.Body.Bytes(), v[:n*ops.ValueBytes]) {
			t.Fatalf("batchSize=%d response bytes mismatch", n)
		}
	}

	// Wrong-length value -> 500 (not 404).
	if rc := ops.IO(d, ops.OpWrite, 1, ops.KeyBytes, 4, []byte("shortkey"), []byte("tiny")); rc != 0 {
		t.Fatalf("seed shortkey: %d", rc)
	}
	reqShort := httptest.NewRequest(http.MethodPost, "http://"+host+"/get", bytes.NewReader([]byte("shortkey")))
	reqShort.Host = host
	recShort := httptest.NewRecorder()
	h.ServeHTTP(recShort, reqShort)
	if recShort.Code != http.StatusInternalServerError {
		t.Fatalf("wrong-length key status=%d want 500", recShort.Code)
	}

	// Missing key -> 404.
	req := httptest.NewRequest(http.MethodPost, "http://"+host+"/get", bytes.NewReader([]byte("missing!")))
	req.Host = host
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing key status=%d want 404", rec.Code)
	}

	// Wrong method -> 405.
	req = httptest.NewRequest(http.MethodGet, "http://"+host+"/get", nil)
	req.Host = host
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /get status=%d want 405", rec.Code)
	}

	// Empty, misaligned, and oversized (> 64*8 = 512 bytes, including exact +1 boundary 513) bodies -> 400.
	for _, body := range [][]byte{{}, []byte("short"), make([]byte, maxBatchSize*ops.KeyBytes+1), make([]byte, 65*ops.KeyBytes)} {
		req = httptest.NewRequest(http.MethodPost, "http://"+host+"/get", bytes.NewReader(body))
		req.Host = host
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad body len=%d status=%d want 400", len(body), rec.Code)
		}
	}

	// Short-chunked reader and erroring reader against readBounded.
	req = httptest.NewRequest(http.MethodPost, "http://"+host+"/get", &chunkReader{data: k[:2*ops.KeyBytes], step: 3})
	req.Host = host
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), v[:2*ops.ValueBytes]) {
		t.Fatalf("chunked body status=%d match=%v", rec.Code, bytes.Equal(rec.Body.Bytes(), v[:2*ops.ValueBytes]))
	}
	req = httptest.NewRequest(http.MethodPost, "http://"+host+"/get", errReader{})
	req.Host = host
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("erroring body status=%d want 400", rec.Code)
	}

	// Bad Host and bad Origin -> 403.
	req = httptest.NewRequest(http.MethodPost, "http://evil.local/get", bytes.NewReader(k[:ops.KeyBytes]))
	req.Host = "evil.local"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("bad host status=%d want 403", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "http://"+host+"/get", bytes.NewReader(k[:ops.KeyBytes]))
	req.Host = host
	req.Header.Set("Origin", "http://evil.local")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("bad origin status=%d want 403", rec.Code)
	}
}

func benchmarkBrowserHostGet(b *testing.B, batchSize int) {
	d, k, _ := openSeededBrowserHostDB(b)
	host := "127.0.0.1:43210"
	h := newHandler(d, b.TempDir(), host)
	payload := k[:batchSize*ops.KeyBytes]

	// Reusable response writer to isolate handler allocations from httptest.ResponseRecorder growth.
	var hdr = make(http.Header)
	rw := &discardResponseWriter{hdr: hdr}
	var reader bytes.Reader

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader.Reset(payload)
		req := httptest.NewRequest(http.MethodPost, "http://"+host+"/get", &reader)
		req.Host = host
		rw.code = 0
		rw.n = 0
		h.ServeHTTP(rw, req)
		if rw.code != http.StatusOK || rw.n != batchSize*ops.ValueBytes {
			b.Fatalf("code=%d n=%d", rw.code, rw.n)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batchSize), "ns/key")
}

type discardResponseWriter struct {
	hdr  http.Header
	code int
	n    int
}

func (w *discardResponseWriter) Header() http.Header { return w.hdr }
func (w *discardResponseWriter) WriteHeader(code int) {
	w.code = code
}
func (w *discardResponseWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	w.n += len(p)
	return len(p), nil
}

func BenchmarkBrowserHostGet_1(b *testing.B)  { benchmarkBrowserHostGet(b, 1) }
func BenchmarkBrowserHostGet_64(b *testing.B) { benchmarkBrowserHostGet(b, 64) }
