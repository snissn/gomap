package objstore_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/objstore"
)

func TestNewS3ExpressBackend_AZIDAutoExtractAndValidation(t *testing.T) {
	b, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "my-bucket--usw2-az1--x-s3",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_IAM",
		SecretAccessKey: "SECRET_IAM",
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend auto-extract: %v", err)
	}
	wantURL := "https://my-bucket--usw2-az1--x-s3.s3express-usw2-az1.us-west-2.amazonaws.com"
	if b.BaseURL != wantURL {
		t.Fatalf("BaseURL=%q want %q", b.BaseURL, wantURL)
	}

	// Explicit AZID overrides suffix extraction.
	b2, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "custom-bucket",
		AZID:            "use1-az4",
		Region:          "us-east-1",
		AccessKeyID:     "AKIA_IAM",
		SecretAccessKey: "SECRET_IAM",
		SessionMode:     "ReadOnly",
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend explicit AZID: %v", err)
	}
	wantURL2 := "https://custom-bucket.s3express-use1-az4.us-east-1.amazonaws.com"
	if b2.BaseURL != wantURL2 {
		t.Fatalf("BaseURL=%q want %q", b2.BaseURL, wantURL2)
	}

	// Invalid configs must fail closed.
	invalidCases := []struct {
		name string
		cfg  objstore.S3ExpressConfig
	}{
		{
			name: "missing bucket and endpoint",
			cfg:  objstore.S3ExpressConfig{Region: "us-west-2", AccessKeyID: "a", SecretAccessKey: "b"},
		},
		{
			name: "unextractable AZID without endpoint",
			cfg:  objstore.S3ExpressConfig{Bucket: "plain-bucket", Region: "us-west-2", AccessKeyID: "a", SecretAccessKey: "b"},
		},
		{
			name: "missing region",
			cfg:  objstore.S3ExpressConfig{Bucket: "my-bucket--usw2-az1--x-s3", AccessKeyID: "a", SecretAccessKey: "b"},
		},
		{
			name: "missing access key",
			cfg:  objstore.S3ExpressConfig{Bucket: "my-bucket--usw2-az1--x-s3", Region: "us-west-2", SecretAccessKey: "b"},
		},
		{
			name: "missing secret key",
			cfg:  objstore.S3ExpressConfig{Bucket: "my-bucket--usw2-az1--x-s3", Region: "us-west-2", AccessKeyID: "a"},
		},
		{
			name: "bad session mode",
			cfg:  objstore.S3ExpressConfig{Bucket: "my-bucket--usw2-az1--x-s3", Region: "us-west-2", AccessKeyID: "a", SecretAccessKey: "b", SessionMode: "Admin"},
		},
	}
	for _, tc := range invalidCases {
		if _, err := objstore.NewS3ExpressBackend(tc.cfg, nil, nil); err == nil {
			t.Fatalf("case %q: expected validation error, got nil", tc.name)
		}
	}
}

func TestNewS3ExpressBackend_CreateSessionAndSigning(t *testing.T) {
	baseNow := time.Date(2026, 12, 7, 19, 0, 0, 0, time.UTC)
	expTime := baseNow.Add(5 * time.Minute)

	var (
		mu             sync.Mutex
		createCalls    int
		objects        = make(map[string][]byte)
		createAuth     string
		createMode     string
		createSecTok   string
		objAuth        string
		objExpressTok  string
		objSecTokFound bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" && r.URL.Query().Has("session") {
			mu.Lock()
			createCalls++
			createAuth = r.Header.Get("Authorization")
			createMode = r.Header.Get("x-amz-create-session-mode")
			createSecTok = r.Header.Get("X-Amz-Security-Token")
			mu.Unlock()

			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<CreateSessionResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Credentials>
    <AccessKeyId>ASIA_S3EXPRESS_1</AccessKeyId>
    <SecretAccessKey>SECRET_S3EXPRESS_1</SecretAccessKey>
    <SessionToken>s3express-session-tok-1</SessionToken>
    <Expiration>%s</Expiration>
  </Credentials>
</CreateSessionResult>`, expTime.Format(time.RFC3339))
			return
		}

		mu.Lock()
		objAuth = r.Header.Get("Authorization")
		objExpressTok = r.Header.Get("x-amz-s3session-token")
		if r.Header.Get("X-Amz-Security-Token") != "" {
			objSecTokFound = true
		}
		mu.Unlock()

		if r.Header.Get("x-amz-s3session-token") != "s3express-session-tok-1" {
			http.Error(w, "invalid s3express token", http.StatusForbidden)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			objects[key] = body
			mu.Unlock()
			w.Header().Set("ETag", `"etag-1"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("ETag", `"etag-1"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodHead:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("ETag", `"etag-1"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			mu.Lock()
			delete(objects, key)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	backend, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "my-bucket--usw2-az1--x-s3",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_IAM_ROOT",
		SecretAccessKey: "SECRET_IAM_ROOT",
		SessionToken:    "iam-sts-tok",
		EndpointURL:     srv.URL,
		Now:             func() time.Time { return baseNow },
	}, srv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend: %v", err)
	}

	ctx := context.Background()
	payload := []byte("treedb-s3-express-payload")
	if err := backend.Put(ctx, "snap/obj.bin", payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	meta, err := backend.Stat(ctx, "snap/obj.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if meta.Size != int64(len(payload)) {
		t.Fatalf("Stat size=%d want %d", meta.Size, len(payload))
	}
	got, err := backend.Get(ctx, "snap/obj.bin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("Get mismatch: got %q want %q", got, payload)
	}
	if err := backend.Delete(ctx, "snap/obj.bin"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if createCalls != 1 {
		t.Fatalf("CreateSession calls=%d want 1", createCalls)
	}
	if !strings.Contains(createAuth, "Credential=AKIA_IAM_ROOT/20261207/us-west-2/s3express/aws4_request") {
		t.Fatalf("CreateSession Authorization=%q want service=s3 with IAM key", createAuth)
	}
	if !strings.Contains(createAuth, "x-amz-create-session-mode") {
		t.Fatalf("CreateSession SignedHeaders missing x-amz-create-session-mode: %q", createAuth)
	}
	if createMode != "ReadWrite" {
		t.Fatalf("x-amz-create-session-mode=%q want ReadWrite", createMode)
	}
	if createSecTok != "iam-sts-tok" {
		t.Fatalf("CreateSession X-Amz-Security-Token=%q want iam-sts-tok", createSecTok)
	}
	if !strings.Contains(objAuth, "Credential=ASIA_S3EXPRESS_1/20261207/us-west-2/s3express/aws4_request") {
		t.Fatalf("Object Authorization=%q want service=s3express with session key", objAuth)
	}
	if !strings.Contains(objAuth, "x-amz-s3session-token") {
		t.Fatalf("Object SignedHeaders missing x-amz-s3session-token: %q", objAuth)
	}
	if objExpressTok != "s3express-session-tok-1" {
		t.Fatalf("x-amz-s3session-token=%q want s3express-session-tok-1", objExpressTok)
	}
	if objSecTokFound {
		t.Fatalf("X-Amz-Security-Token must NEVER be sent on S3 Express object requests")
	}
}

func TestNewS3ExpressBackend_ProactiveRefreshAndConcurrentSingleflight(t *testing.T) {
	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 12, 7, 19, 0, 0, 0, time.UTC)
	)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	setNow := func(ts time.Time) {
		clockMu.Lock()
		now = ts
		clockMu.Unlock()
	}

	var createCalls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" && r.URL.Query().Has("session") {
			// Artificial delay so all 16 concurrent goroutines contend on the singleflight lock.
			time.Sleep(25 * time.Millisecond)
			n := createCalls.Add(1)
			exp := getNow().Add(5 * time.Minute)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<CreateSessionResult><Credentials>
<AccessKeyId>ASIA_GEN_%d</AccessKeyId>
<SecretAccessKey>SECRET_GEN_%d</SecretAccessKey>
<SessionToken>tok-gen-%d</SessionToken>
<Expiration>%s</Expiration>
</Credentials></CreateSessionResult>`, n, n, n, exp.Format(time.RFC3339))
			return
		}
		tok := r.Header.Get("x-amz-s3session-token")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(tok))
	}))
	defer srv.Close()

	backend, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "my-bucket--usw2-az1--x-s3",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_IAM",
		SecretAccessKey: "SECRET_IAM",
		EndpointURL:     srv.URL,
		RefreshBefore:   45 * time.Second,
		Now:             getNow,
	}, srv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend: %v", err)
	}

	runBurst := func(wantToken string) {
		t.Helper()
		const workers = 16
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				got, err := backend.Get(context.Background(), fmt.Sprintf("k/%d", id))
				if err != nil {
					errCh <- err
					return
				}
				if string(got) != wantToken {
					errCh <- fmt.Errorf("got token %q want %q", got, wantToken)
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	}

	// Wave 1: 16 concurrent requests -> exactly 1 CreateSession call.
	runBurst("tok-gen-1")
	if got := createCalls.Load(); got != 1 {
		t.Fatalf("after wave 1: CreateSession calls=%d want 1", got)
	}

	// Advance clock to 4m00s (60s before expiry > 45s RefreshBefore) -> still uses gen 1.
	setNow(now.Add(4 * time.Minute))
	runBurst("tok-gen-1")
	if got := createCalls.Load(); got != 1 {
		t.Fatalf("before proactive refresh window: CreateSession calls=%d want 1", got)
	}

	// Advance clock to 4m20s (40s before expiry < 45s RefreshBefore) -> singleflight proactive refresh to gen 2.
	setNow(now.Add(20 * time.Second))
	runBurst("tok-gen-2")
	if got := createCalls.Load(); got != 2 {
		t.Fatalf("after proactive refresh: CreateSession calls=%d want 2", got)
	}
}

func TestNewS3ExpressBackend_Reactive403RetryGetAndPut(t *testing.T) {
	baseNow := time.Date(2026, 12, 7, 19, 0, 0, 0, time.UTC)

	var (
		mu             sync.Mutex
		createCalls    int
		activeToken    string
		objects        = make(map[string][]byte)
		putAttempts    int
		getAttempts    int
		always403Calls int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" && r.URL.Query().Has("session") {
			mu.Lock()
			createCalls++
			tok := fmt.Sprintf("sess-tok-%d", createCalls)
			activeToken = tok
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<CreateSessionResult><Credentials>
<AccessKeyId>ASIA_SESS_%d</AccessKeyId>
<SecretAccessKey>SECRET_SESS_%d</SecretAccessKey>
<SessionToken>%s</SessionToken>
<Expiration>%s</Expiration>
</Credentials></CreateSessionResult>`, createCalls, createCalls, tok, baseNow.Add(5*time.Minute).Format(time.RFC3339))
			return
		}

		key := strings.TrimPrefix(r.URL.Path, "/")
		if key == "always-forbidden" {
			mu.Lock()
			always403Calls++
			mu.Unlock()
			http.Error(w, "denied", http.StatusForbidden)
			return
		}

		tok := r.Header.Get("x-amz-s3session-token")
		mu.Lock()
		wantTok := activeToken
		if r.Method == http.MethodPut {
			putAttempts++
		} else if r.Method == http.MethodGet {
			getAttempts++
		}
		mu.Unlock()

		if tok != wantTok {
			http.Error(w, "revoked session token", http.StatusForbidden)
			return
		}

		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			objects[key] = body
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	backend, err := objstore.NewS3ExpressBackend(objstore.S3ExpressConfig{
		Bucket:          "my-bucket--usw2-az1--x-s3",
		Region:          "us-west-2",
		AccessKeyID:     "AKIA_IAM",
		SecretAccessKey: "SECRET_IAM",
		EndpointURL:     srv.URL,
		Now:             func() time.Time { return baseNow },
	}, srv.Client(), nil)
	if err != nil {
		t.Fatalf("NewS3ExpressBackend: %v", err)
	}

	ctx := context.Background()
	// Prime session 1.
	if err := backend.Put(ctx, "k1", []byte("initial"), "application/octet-stream"); err != nil {
		t.Fatalf("initial Put: %v", err)
	}

	// Simulate server-side revocation of session 1 before PUT.
	mu.Lock()
	activeToken = "revoked-on-server"
	putAttempts = 0
	mu.Unlock()

	putPayload := []byte("replayed-put-body-after-403")
	if err := backend.Put(ctx, "k2", putPayload, "application/octet-stream"); err != nil {
		t.Fatalf("PUT after 403 revocation failed: %v", err)
	}
	mu.Lock()
	gotPutAttempts := putAttempts
	stored := append([]byte(nil), objects["k2"]...)
	mu.Unlock()
	if gotPutAttempts != 2 {
		t.Fatalf("PUT attempts=%d want 2 (1 failed 403 + 1 replay)", gotPutAttempts)
	}
	if !bytes.Equal(stored, putPayload) {
		t.Fatalf("replayed PUT body mismatch: got %q want %q", stored, putPayload)
	}

	// Simulate server-side revocation of session 2 before GET.
	mu.Lock()
	activeToken = "revoked-again"
	getAttempts = 0
	mu.Unlock()

	got, err := backend.Get(ctx, "k2")
	if err != nil {
		t.Fatalf("GET after 403 revocation failed: %v", err)
	}
	if !bytes.Equal(got, putPayload) {
		t.Fatalf("GET after 403 mismatch: got %q want %q", got, putPayload)
	}
	mu.Lock()
	gotGetAttempts := getAttempts
	mu.Unlock()
	if gotGetAttempts != 2 {
		t.Fatalf("GET attempts=%d want 2 (1 failed 403 + 1 replay)", gotGetAttempts)
	}

	// Persistent 403 must only retry once (2 total HTTP attempts), never loop.
	if _, err := backend.Get(ctx, "always-forbidden"); err == nil {
		t.Fatal("expected error for persistent 403")
	}
	mu.Lock()
	gotAlways403 := always403Calls
	mu.Unlock()
	if gotAlways403 != 2 {
		t.Fatalf("always-forbidden attempts=%d want 2", gotAlways403)
	}
}

func TestMirrorSnapshot_EndToEndIdempotentAndIncremental(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbDir := filepath.Join(tmp, "writer-db")

	opts := treedb.Options{
		Dir: dbDir,
		ValueLog: treedb.ValueLogOptions{
			PointerThreshold: 1,
		},
	}
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() {
		if d != nil {
			_ = d.Close()
		}
	}()

	// Write enough data for snapshot 1 to produce value-log segments.
	val1 := bytes.Repeat([]byte("alpha-payload-"), 256)
	for i := 0; i < 64; i++ {
		if err := d.Set([]byte(fmt.Sprintf("snap1/key-%03d", i)), val1); err != nil {
			t.Fatalf("Set snap1: %v", err)
		}
	}

	src, err := objstore.NewFSBackend(filepath.Join(tmp, "src-store"))
	if err != nil {
		t.Fatalf("NewFSBackend src: %v", err)
	}
	dst, err := objstore.NewFSBackend(filepath.Join(tmp, "dst-store"))
	if err != nil {
		t.Fatalf("NewFSBackend dst: %v", err)
	}

	const prefix = "prod/tenant-a"
	snap1, err := objstore.PublishSnapshot(ctx, d, dbDir, src, prefix, objstore.PublishOptions{
		SnapshotID: "snap-001",
	})
	if err != nil {
		t.Fatalf("PublishSnapshot snap-001: %v", err)
	}
	if len(snap1.RemoteSegments) == 0 {
		t.Fatalf("expected at least 1 remote segment in snap-001")
	}

	// 1. First MirrorSnapshot copies all objects + meta archive.
	mirrored1, stats1, err := objstore.MirrorSnapshot(ctx, src, dst, prefix, objstore.MirrorOptions{
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("MirrorSnapshot #1: %v", err)
	}
	wantTotalObjs1 := len(snap1.RemoteSegments) + len(snap1.RemoteColumnAssets) + 1
	if stats1.SnapshotID != "snap-001" {
		t.Fatalf("stats1.SnapshotID=%q want snap-001", stats1.SnapshotID)
	}
	if stats1.ObjectsCopied != wantTotalObjs1 || stats1.ObjectsSkipped != 0 {
		t.Fatalf("Mirror #1 counts: copied=%d skipped=%d want copied=%d skipped=0",
			stats1.ObjectsCopied, stats1.ObjectsSkipped, wantTotalObjs1)
	}
	if stats1.BytesCopied != stats1.LogicalBytes || stats1.BytesCopied <= 0 {
		t.Fatalf("Mirror #1 bytes: copied=%d logical=%d", stats1.BytesCopied, stats1.LogicalBytes)
	}
	if mirrored1.SnapshotID != "snap-001" {
		t.Fatalf("mirrored1.SnapshotID=%q want snap-001", mirrored1.SnapshotID)
	}

	// Verify OpenRemoteSnapshot works against dst!
	openDir1 := filepath.Join(tmp, "remote-open-1")
	h1, err := objstore.OpenRemoteSnapshot(ctx, openDir1, dst, prefix, objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot on dst (snap-001): %v", err)
	}
	for i := 0; i < 64; i++ {
		got, err := h1.DB.Get([]byte(fmt.Sprintf("snap1/key-%03d", i)))
		if err != nil {
			_ = h1.Close()
			t.Fatalf("Get snap1 key %d from mirrored dst: %v", i, err)
		}
		if !bytes.Equal(got, val1) {
			_ = h1.Close()
			t.Fatalf("value mismatch for snap1 key %d", i)
		}
	}
	if err := h1.Close(); err != nil {
		t.Fatalf("h1.Close: %v", err)
	}

	// 2. Second MirrorSnapshot on same snapshot skips 100% of immutable objects.
	_, statsRepeat, err := objstore.MirrorSnapshot(ctx, src, dst, prefix, objstore.MirrorOptions{
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("MirrorSnapshot repeat: %v", err)
	}
	if statsRepeat.ObjectsCopied != 0 || statsRepeat.ObjectsSkipped != wantTotalObjs1 || statsRepeat.BytesCopied != 0 {
		t.Fatalf("Mirror repeat: copied=%d skipped=%d bytes=%d want copied=0 skipped=%d bytes=0",
			statsRepeat.ObjectsCopied, statsRepeat.ObjectsSkipped, statsRepeat.BytesCopied, wantTotalObjs1)
	}

	// 3. Snapshot 2 (incremental): add more data, checkpoint & publish incrementally.
	// Reopen DB cleanly so a new segment is created while snap1's sealed segments remain unchanged.
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	d, err = treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open #2: %v", err)
	}
	val2 := bytes.Repeat([]byte("beta-delta-payload-"), 256)
	for i := 0; i < 64; i++ {
		if err := d.Set([]byte(fmt.Sprintf("snap2/key-%03d", i)), val2); err != nil {
			t.Fatalf("Set snap2: %v", err)
		}
	}
	snap2, err := objstore.PublishIncrementalSnapshot(ctx, d, dbDir, src, prefix, snap1, objstore.PublishOptions{
		SnapshotID: "snap-002",
	})
	if err != nil {
		t.Fatalf("PublishIncrementalSnapshot snap-002: %v", err)
	}

	_, stats2, err := objstore.MirrorSnapshot(ctx, src, dst, prefix, objstore.MirrorOptions{
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("MirrorSnapshot snap-002: %v", err)
	}
	if stats2.SnapshotID != "snap-002" {
		t.Fatalf("stats2.SnapshotID=%q want snap-002", stats2.SnapshotID)
	}
	if stats2.ObjectsSkipped == 0 {
		t.Fatalf("expected incremental mirror to skip unchanged objects from snap-001, got skipped=0 (copied=%d)", stats2.ObjectsCopied)
	}
	if stats2.ObjectsCopied == 0 || stats2.BytesCopied >= stats2.LogicalBytes {
		t.Fatalf("expected incremental mirror to copy only delta objects: copied=%d skipped=%d bytesCopied=%d logicalBytes=%d",
			stats2.ObjectsCopied, stats2.ObjectsSkipped, stats2.BytesCopied, stats2.LogicalBytes)
	}

	// Verify OpenRemoteSnapshot on dst now reads both snap1 and snap2 keys!
	openDir2 := filepath.Join(tmp, "remote-open-2")
	h2, err := objstore.OpenRemoteSnapshot(ctx, openDir2, dst, prefix, objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot on dst (snap-002): %v", err)
	}
	defer func() { _ = h2.Close() }()
	if h2.Manifest.SnapshotID != snap2.SnapshotID {
		t.Fatalf("opened dst snapshot=%q want %q", h2.Manifest.SnapshotID, snap2.SnapshotID)
	}
	got1, err := h2.DB.Get([]byte("snap1/key-000"))
	if err != nil || !bytes.Equal(got1, val1) {
		t.Fatalf("snap1/key-000 mismatch after snap-002 mirror: err=%v", err)
	}
	got2, err := h2.DB.Get([]byte("snap2/key-063"))
	if err != nil || !bytes.Equal(got2, val2) {
		t.Fatalf("snap2/key-063 mismatch after snap-002 mirror: err=%v", err)
	}

	// 4. VerifyDestination detects and heals a same-size corrupted object on dst.
	corruptKey := filepath.ToSlash(filepath.Join(prefix, snap2.RemoteSegments[0].ObjectKey))
	corruptPayload := bytes.Repeat([]byte("X"), int(snap2.RemoteSegments[0].Bytes))
	if err := dst.Put(ctx, corruptKey, corruptPayload, "application/octet-stream"); err != nil {
		t.Fatalf("corrupt dst object: %v", err)
	}
	_, statsHeal, err := objstore.MirrorSnapshot(ctx, src, dst, prefix, objstore.MirrorOptions{
		Concurrency:       4,
		VerifyDestination: true,
	})
	if err != nil {
		t.Fatalf("MirrorSnapshot VerifyDestination heal: %v", err)
	}
	if statsHeal.ObjectsCopied != 1 {
		t.Fatalf("VerifyDestination heal copied=%d want 1", statsHeal.ObjectsCopied)
	}

	// 5. Atomic cutover: if src object is missing/corrupt, dst manifest.json is NOT updated.
	if err := src.Delete(ctx, filepath.ToSlash(filepath.Join(prefix, snap2.MetaFile))); err != nil {
		t.Fatalf("delete src meta: %v", err)
	}
	dst3, err := objstore.NewFSBackend(filepath.Join(tmp, "dst-store-atomic"))
	if err != nil {
		t.Fatalf("NewFSBackend dst3: %v", err)
	}
	if _, _, err := objstore.MirrorSnapshot(ctx, src, dst3, prefix, objstore.MirrorOptions{}); err == nil {
		t.Fatal("expected MirrorSnapshot to fail when src meta.tar.zst is missing")
	}
	if _, err := dst3.Stat(ctx, filepath.ToSlash(filepath.Join(prefix, objstore.DefaultManifestFileName))); err == nil {
		t.Fatal("dst manifest.json must NOT be published when object mirroring fails")
	}
}
