package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/snissn/gomap/examples/treedb_interop/ops"
)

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
	k, v := ops.Buffer(64, 0, true)
	return d, k, v
}

func TestBrowserHostGetContract(t *testing.T) {
	d, k, v := openSeededBrowserHostDB(t)
	host := "127.0.0.1:43210"
	h := newHandler(d, t.TempDir(), host)

	// 1-key and 64-key valid reads.
	for _, n := range []int{1, 64} {
		req := httptest.NewRequest(http.MethodPost, "http://"+host+"/get", bytes.NewReader(k[:n*ops.K]))
		req.Host = host
		req.Header.Set("Origin", "http://"+host)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("width=%d status=%d want 200 body=%q", n, rec.Code, rec.Body.String())
		}
		if gotCL := rec.Header().Get("Content-Length"); gotCL == "" {
			t.Fatalf("width=%d missing explicit Content-Length", n)
		}
		if !bytes.Equal(rec.Body.Bytes(), v[:n*ops.V]) {
			t.Fatalf("width=%d response bytes mismatch", n)
		}
	}

	// Wrong-length value -> 500 (not 404).
	if rc := ops.IO(d, ops.OpWrite, 1, ops.K, 4, []byte("shortkey"), []byte("tiny")); rc != 0 {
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

	// Empty, misaligned, and oversized (> 64*8 = 512 bytes) bodies -> 400.
	for _, body := range [][]byte{{}, []byte("short"), make([]byte, 65*ops.K)} {
		req = httptest.NewRequest(http.MethodPost, "http://"+host+"/get", bytes.NewReader(body))
		req.Host = host
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad body len=%d status=%d want 400", len(body), rec.Code)
		}
	}

	// Bad Host and bad Origin -> 403.
	req = httptest.NewRequest(http.MethodPost, "http://evil.local/get", bytes.NewReader(k[:ops.K]))
	req.Host = "evil.local"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("bad host status=%d want 403", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "http://"+host+"/get", bytes.NewReader(k[:ops.K]))
	req.Host = host
	req.Header.Set("Origin", "http://evil.local")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("bad origin status=%d want 403", rec.Code)
	}
}

func benchmarkBrowserHostGet(b *testing.B, width int) {
	d, k, _ := openSeededBrowserHostDB(b)
	host := "127.0.0.1:43210"
	h := newHandler(d, b.TempDir(), host)
	payload := k[:width*ops.K]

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
		if rw.code != http.StatusOK || rw.n != width*ops.V {
			b.Fatalf("code=%d n=%d", rw.code, rw.n)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*width), "ns/key")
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
