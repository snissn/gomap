package objstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/objstore"
)

func TestSigV4Transport_AWSReferenceVectorGET(t *testing.T) {
	// Official AWS S3 SigV4 GET Object example vector:
	// https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
	// Modified to test our exact canonical header set deterministically.
	fixedTime := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	var gotAuth, gotDate, gotPayloadHash, gotRange string
	rt := &objstore.SigV4Transport{
		Config: objstore.SigV4Config{
			AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
			SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			Region:          "us-east-1",
			Service:         "s3",
			Now:             func() time.Time { return fixedTime },
		},
		Base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			gotAuth = req.Header.Get("Authorization")
			gotDate = req.Header.Get("X-Amz-Date")
			gotPayloadHash = req.Header.Get("X-Amz-Content-Sha256")
			gotRange = req.Header.Get("Range")
			return &http.Response{
				StatusCode: http.StatusPartialContent,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("ok")),
			}, nil
		}),
	}
	req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", "bytes=0-9")
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	_ = resp.Body.Close()

	// Official AWS S3 SigV4 Example 1 signature for GET /test.txt with Range: bytes=0-9
	const wantAuth = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
	if gotAuth != wantAuth {
		t.Fatalf("Authorization mismatch:\n got: %s\nwant: %s", gotAuth, wantAuth)
	}
	if gotDate != "20130524T000000Z" {
		t.Fatalf("X-Amz-Date=%q want 20130524T000000Z", gotDate)
	}
	if gotPayloadHash != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Fatalf("X-Amz-Content-Sha256=%q", gotPayloadHash)
	}
	if gotRange != "bytes=0-9" {
		t.Fatalf("Range=%q", gotRange)
	}
	// Ensure original caller request was not mutated.
	if req.Header.Get("Authorization") != "" {
		t.Fatalf("caller request was mutated with Authorization header")
	}
}

func TestNewS3SigV4Backend_PutGetRangeDeleteAndSessionToken(t *testing.T) {
	payload := []byte("hello-s3-sigv4-treedb-payload")
	wantHash := sha256.Sum256(payload)
	wantHashHex := hex.EncodeToString(wantHash[:])

	var seenMethods []string
	var seenPutBody []byte
	var seenPutHash string
	var seenSessionTok string
	var seenS3ExpressTok string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethods = append(seenMethods, r.Method)
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=AKIA_TEST/") {
			http.Error(w, "missing sigv4 auth", http.StatusForbidden)
			return
		}
		if r.Header.Get("X-Amz-Security-Token") != "sess-tok-123" {
			http.Error(w, "missing session token", http.StatusForbidden)
			return
		}
		seenSessionTok = r.Header.Get("X-Amz-Security-Token")
		seenS3ExpressTok = r.Header.Get("X-Amz-S3session-Token")
		switch r.Method {
		case http.MethodPut:
			seenPutHash = r.Header.Get("X-Amz-Content-Sha256")
			b, _ := io.ReadAll(r.Body)
			seenPutBody = b
			w.Header().Set("ETag", `"etag-v1"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if r.Header.Get("Range") != "" {
				w.Header().Set("Content-Range", "bytes 0-4/29")
				w.Header().Set("ETag", `"etag-v1"`)
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[:5])
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	backend, err := objstore.NewS3SigV4Backend(
		srv.URL+"/my-bucket",
		objstore.SigV4Config{
			AccessKeyID:     "AKIA_TEST",
			SecretAccessKey: "SECRET_TEST",
			SessionToken:    "sess-tok-123",
			Region:          "us-east-1",
		},
		srv.Client(),
		map[string]string{"x-amz-s3session-token": "express-tok-456"},
	)
	if err != nil {
		t.Fatalf("NewS3SigV4Backend: %v", err)
	}

	ctx := context.Background()
	if err := backend.Put(ctx, "prefix/seg-001.log", payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if !bytes.Equal(seenPutBody, payload) {
		t.Fatalf("Put body mismatch: got %q want %q", seenPutBody, payload)
	}
	if seenPutHash != wantHashHex {
		t.Fatalf("Put X-Amz-Content-Sha256=%q want %q", seenPutHash, wantHashHex)
	}
	if seenSessionTok != "sess-tok-123" || seenS3ExpressTok != "express-tok-456" {
		t.Fatalf("tokens mismatch: session=%q express=%q", seenSessionTok, seenS3ExpressTok)
	}

	gotRange, err := backend.GetRangeVerified(ctx, "prefix/seg-001.log", 0, 5, int64(len(payload)), `"etag-v1"`)
	if err != nil {
		t.Fatalf("GetRangeVerified: %v", err)
	}
	if string(gotRange.Data) != "hello" {
		t.Fatalf("GetRangeVerified=%q want hello", gotRange.Data)
	}

	if err := backend.Delete(ctx, "prefix/seg-001.log"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if len(seenMethods) != 3 {
		t.Fatalf("seenMethods=%v want 3 calls", seenMethods)
	}
}

func TestNewS3SigV4Backend_Validation(t *testing.T) {
	if _, err := objstore.NewS3SigV4Backend("", objstore.SigV4Config{
		AccessKeyID: "a", SecretAccessKey: "b", Region: "us-east-1",
	}, nil, nil); err == nil {
		t.Fatal("expected error for empty baseURL")
	}
	if _, err := objstore.NewS3SigV4Backend("https://example.com", objstore.SigV4Config{
		SecretAccessKey: "b", Region: "us-east-1",
	}, nil, nil); err == nil {
		t.Fatal("expected error for empty AccessKeyID")
	}
	if _, err := objstore.NewS3SigV4Backend("https://example.com", objstore.SigV4Config{
		AccessKeyID: "a", Region: "us-east-1",
	}, nil, nil); err == nil {
		t.Fatal("expected error for empty SecretAccessKey")
	}
	if _, err := objstore.NewS3SigV4Backend("https://example.com", objstore.SigV4Config{
		AccessKeyID: "a", SecretAccessKey: "b",
	}, nil, nil); err == nil {
		t.Fatal("expected error for empty Region")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}
