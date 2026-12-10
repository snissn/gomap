// Package objstore provides zero-dependency object-storage backends,
// content-addressed HTTP 206 Range block caching, and atomic SnapshotManifest
// publish/open helpers for read-only remote TreeDB snapshots.
package objstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
)

var (
	// ErrNotFound is returned when an object key does not exist in the backend.
	ErrNotFound = errors.New("objstore: object not found")
	// ErrRemoteSnapshotStale is returned when a remote range read observes a
	// mutated, truncated, missing, or mismatched remote object (e.g. HTTP 404,
	// HTTP 416, Content-Range total-size mismatch, or ETag drift).
	ErrRemoteSnapshotStale = errors.New("objstore: remote snapshot stale")
)

// ObjectMeta describes metadata returned by Backend.Stat.
type ObjectMeta struct {
	Size int64
	ETag string
}

// RangeResponse carries verified byte-range data and metadata returned by
// VerifiedRangeBackend.GetRangeVerified.
type RangeResponse struct {
	Data      []byte
	TotalSize int64
	ETag      string
}

// Backend is a minimal object-storage interface implemented without external
// cloud SDK dependencies.
type Backend interface {
	// Put durably stores data at key. Returning nil guarantees the object is
	// committed and immediately readable via Get, GetRange, and Stat; async or
	// queued responses (such as HTTP 202 Accepted) must return an error.
	Put(ctx context.Context, key string, data []byte, contentType string) error
	Get(ctx context.Context, key string) ([]byte, error)
	GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error)
	Stat(ctx context.Context, key string) (ObjectMeta, error)
}

// VerifiedRangeBackend is an optional Backend extension that verifies total
// object size and ETag consistency before returning range bytes.
type VerifiedRangeBackend interface {
	GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error)
}

func cleanObjectKey(key string) (string, error) {
	trimmed := strings.TrimSpace(strings.ReplaceAll(key, "\\", "/"))
	trimmed = strings.TrimPrefix(trimmed, "/")
	if trimmed == "" {
		return "", errors.New("objstore: empty object key")
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("objstore: invalid object key %q", key)
	}
	return cleaned, nil
}

// HTTPBackend implements Backend and VerifiedRangeBackend over plain HTTP/1.1
// or HTTP/2 using net/http. Callers can supply authentication headers (such as
// Bearer tokens or SigV4 middleware via a custom http.RoundTripper) without
// pulling external cloud SDKs into go.mod.
type HTTPBackend struct {
	BaseURL string
	Client  *http.Client
	Headers map[string]string
}

// NewHTTPBackend constructs an HTTPBackend rooted at baseURL.
func NewHTTPBackend(baseURL string, client *http.Client, headers map[string]string) *HTTPBackend {
	if client == nil {
		client = http.DefaultClient
	}
	var hdrCopy map[string]string
	if len(headers) > 0 {
		hdrCopy = make(map[string]string, len(headers))
		for k, v := range headers {
			hdrCopy[k] = v
		}
	}
	return &HTTPBackend{
		BaseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		Client:  client,
		Headers: hdrCopy,
	}
}

func (b *HTTPBackend) httpClient() *http.Client {
	if b != nil && b.Client != nil {
		return b.Client
	}
	return http.DefaultClient
}

func (b *HTTPBackend) resolveURL(key string) (string, error) {
	if b == nil || strings.TrimSpace(b.BaseURL) == "" {
		return "", errors.New("objstore: HTTPBackend BaseURL is empty")
	}
	cleaned, err := cleanObjectKey(key)
	if err != nil {
		return "", err
	}
	parts := strings.Split(cleaned, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.TrimRight(b.BaseURL, "/") + "/" + strings.Join(parts, "/"), nil
}

func (b *HTTPBackend) applyHeaders(req *http.Request) {
	for k, v := range b.Headers {
		req.Header.Set(k, v)
	}
}

// Put uploads data to key using HTTP PUT.
func (b *HTTPBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(data))
	b.applyHeaders(req)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		return nil
	default:
		return fmt.Errorf("objstore: PUT %q failed with status %d", key, resp.StatusCode)
	}
}

// Delete removes key from the HTTP backend using HTTP DELETE. HTTP 200, 204,
// and 404 are treated as success for idempotent garbage-collection cleanup.
func (b *HTTPBackend) Delete(ctx context.Context, key string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
	if err != nil {
		return err
	}
	b.applyHeaders(req)
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		return nil
	}
	return fmt.Errorf("objstore: DELETE %q failed with status %d", key, resp.StatusCode)
}

// Get downloads the full object at key.
func (b *HTTPBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	b.applyHeaders(req)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("objstore: GET %q failed with status %d", key, resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

// Stat queries object size and ETag via HTTP HEAD.
func (b *HTTPBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u, nil)
	if err != nil {
		return ObjectMeta{}, err
	}
	b.applyHeaders(req)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return ObjectMeta{}, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound {
		return ObjectMeta{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ObjectMeta{}, fmt.Errorf("objstore: HEAD %q failed with status %d", key, resp.StatusCode)
	}
	return ObjectMeta{
		Size: resp.ContentLength,
		ETag: strings.TrimSpace(resp.Header.Get("ETag")),
	}, nil
}

// GetRange downloads [offset, offset+length) using HTTP 206 Partial Content.
func (b *HTTPBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	res, err := b.GetRangeVerified(ctx, key, offset, length, -1, "")
	if err != nil {
		return nil, err
	}
	return res.Data, nil
}

// GetRangeVerified downloads [offset, offset+length) with Accept-Encoding:
// identity, verifies HTTP 206 Partial Content, validates Content-Range total
// size against expectedSize (when >= 0) and ETag against expectedETag (when
// non-empty), and returns ErrRemoteSnapshotStale on mismatch, HTTP 416, or
// HTTP 404.
func (b *HTTPBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if offset < 0 || length <= 0 {
		return RangeResponse{}, fmt.Errorf("objstore: invalid range offset=%d length=%d", offset, length)
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return RangeResponse{}, err
	}
	end := offset + length - 1
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return RangeResponse{}, err
	}
	b.applyHeaders(req)
	// Always force identity transfer encoding on Range GETs so compressed
	// transport encodings cannot invalidate byte-range offsets.
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, end))

	resp, err := b.httpClient().Do(req)
	if err != nil {
		return RangeResponse{}, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		return RangeResponse{}, fmt.Errorf("%w: HTTP %d for %q range %d-%d", ErrRemoteSnapshotStale, resp.StatusCode, key, offset, end)
	}
	if resp.StatusCode != http.StatusPartialContent {
		return RangeResponse{}, fmt.Errorf("%w: expected HTTP 206 for %q, got %d", ErrRemoteSnapshotStale, key, resp.StatusCode)
	}
	if ce := strings.TrimSpace(resp.Header.Get("Content-Encoding")); ce != "" && !strings.EqualFold(ce, "identity") {
		return RangeResponse{}, fmt.Errorf("%w: unexpected Content-Encoding %q for %q", ErrRemoteSnapshotStale, ce, key)
	}

	crStart, crEnd, crTotal, err := parseContentRange(resp.Header.Get("Content-Range"))
	if err != nil {
		return RangeResponse{}, fmt.Errorf("%w: %v", ErrRemoteSnapshotStale, err)
	}
	if crStart != offset || crEnd < crStart {
		return RangeResponse{}, fmt.Errorf("%w: Content-Range %d-%d/%d does not match requested offset %d", ErrRemoteSnapshotStale, crStart, crEnd, crTotal, offset)
	}
	if expectedSize >= 0 && crTotal != expectedSize {
		return RangeResponse{}, fmt.Errorf("%w: Content-Range total %d != expected %d for %q", ErrRemoteSnapshotStale, crTotal, expectedSize, key)
	}

	respETag := strings.TrimSpace(resp.Header.Get("ETag"))
	if expectedETag != "" && respETag != expectedETag {
		return RangeResponse{}, fmt.Errorf("%w: ETag %q != expected %q for %q", ErrRemoteSnapshotStale, respETag, expectedETag, key)
	}

	wantLen := crEnd - crStart + 1
	if wantLen > length {
		return RangeResponse{}, fmt.Errorf("%w: Content-Range span %d exceeds requested length %d for %q", ErrRemoteSnapshotStale, wantLen, length, key)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, wantLen+1))
	if err != nil {
		return RangeResponse{}, err
	}
	if int64(len(data)) != wantLen {
		return RangeResponse{}, fmt.Errorf("%w: range body length %d != Content-Range span %d for %q", ErrRemoteSnapshotStale, len(data), wantLen, key)
	}
	return RangeResponse{
		Data:      data,
		TotalSize: crTotal,
		ETag:      respETag,
	}, nil
}

// parseContentRange parses "bytes <start>-<end>/<total>" where total is a
// non-negative integer.
func parseContentRange(header string) (start, end, total int64, err error) {
	h := strings.TrimSpace(header)
	if !strings.HasPrefix(h, "bytes ") {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	rest := strings.TrimSpace(strings.TrimPrefix(h, "bytes "))
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	rangePart := rest[:slash]
	totalPart := rest[slash+1:]
	dash := strings.IndexByte(rangePart, '-')
	if dash <= 0 || dash == len(rangePart)-1 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	start, err = strconv.ParseInt(rangePart[:dash], 10, 64)
	if err != nil || start < 0 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range start in %q", header)
	}
	end, err = strconv.ParseInt(rangePart[dash+1:], 10, 64)
	if err != nil || end < start {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range end in %q", header)
	}
	total, err = strconv.ParseInt(totalPart, 10, 64)
	if err != nil || total <= 0 || end >= total {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range total in %q", header)
	}
	return start, end, total, nil
}

// FSBackend implements Backend and VerifiedRangeBackend backed by a local
// filesystem directory (useful for tests, staging, and local mirrors).
type FSBackend struct {
	Root string
}

// NewFSBackend creates a filesystem-backed Backend rooted at root.
func NewFSBackend(root string) (*FSBackend, error) {
	cleaned := filepath.Clean(strings.TrimSpace(root))
	if cleaned == "" || cleaned == "." {
		return nil, errors.New("objstore: FSBackend root directory is empty")
	}
	if err := os.MkdirAll(cleaned, 0o755); err != nil {
		return nil, err
	}
	return &FSBackend{Root: cleaned}, nil
}

func (b *FSBackend) resolvePath(key string) (string, error) {
	if b == nil || strings.TrimSpace(b.Root) == "" {
		return "", errors.New("objstore: FSBackend root is empty")
	}
	cleaned, err := cleanObjectKey(key)
	if err != nil {
		return "", err
	}
	root := filepath.Clean(b.Root)
	full := filepath.Join(root, filepath.FromSlash(cleaned))
	rel, err := filepath.Rel(root, full)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("objstore: object key %q escapes root", key)
	}
	return full, nil
}

func fsObjectETag(info os.FileInfo) string {
	return fmt.Sprintf("\"%d-%d\"", info.Size(), info.ModTime().UnixNano())
}

// Put atomically writes data to key using a temporary file and rename.
func (b *FSBackend) Put(ctx context.Context, key string, data []byte, _ string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	full, err := b.resolvePath(key)
	if err != nil {
		return err
	}
	dir := filepath.Dir(full)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".objstore-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, full); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// Get reads the full object at key, mapping os.ErrNotExist to ErrNotFound.
func (b *FSBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	full, err := b.resolvePath(key)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, err
	}
	return data, nil
}

// Stat returns size and ETag metadata for key, mapping os.ErrNotExist to ErrNotFound.
func (b *FSBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ObjectMeta{}, err
		}
	}
	full, err := b.resolvePath(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	info, err := os.Stat(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ObjectMeta{}, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return ObjectMeta{}, err
	}
	return ObjectMeta{
		Size: info.Size(),
		ETag: fsObjectETag(info),
	}, nil
}

// GetRange reads [offset, offset+length) from key.
func (b *FSBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	res, err := b.GetRangeVerified(ctx, key, offset, length, -1, "")
	if err != nil {
		return nil, err
	}
	return res.Data, nil
}

// Delete removes key from the local filesystem backend. Missing objects are
// ignored for idempotent garbage-collection cleanup.
func (b *FSBackend) Delete(ctx context.Context, key string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	full, err := b.resolvePath(key)
	if err != nil {
		return err
	}
	if err := os.Remove(full); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// GetRangeVerified reads [offset, offset+length) from key and verifies size
// and ETag consistency before returning.
func (b *FSBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return RangeResponse{}, err
		}
	}
	if offset < 0 || length <= 0 {
		return RangeResponse{}, fmt.Errorf("objstore: invalid range offset=%d length=%d", offset, length)
	}
	full, err := b.resolvePath(key)
	if err != nil {
		return RangeResponse{}, err
	}
	f, err := os.Open(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if expectedSize >= 0 || expectedETag != "" {
				return RangeResponse{}, fmt.Errorf("%w: %s", ErrRemoteSnapshotStale, key)
			}
			return RangeResponse{}, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return RangeResponse{}, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return RangeResponse{}, err
	}
	size := info.Size()
	etag := fsObjectETag(info)
	if expectedSize >= 0 && size != expectedSize {
		return RangeResponse{}, fmt.Errorf("%w: size %d != expected %d for %q", ErrRemoteSnapshotStale, size, expectedSize, key)
	}
	if expectedETag != "" && etag != expectedETag {
		return RangeResponse{}, fmt.Errorf("%w: ETag %q != expected %q for %q", ErrRemoteSnapshotStale, etag, expectedETag, key)
	}
	if offset >= size {
		return RangeResponse{}, fmt.Errorf("%w: offset %d >= size %d for %q", ErrRemoteSnapshotStale, offset, size, key)
	}
	want := length
	if offset+want > size {
		want = size - offset
	}
	buf := make([]byte, want)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return RangeResponse{}, err
	}
	if int64(n) != want {
		return RangeResponse{}, fmt.Errorf("%w: short read %d != %d for %q", ErrRemoteSnapshotStale, n, want, key)
	}
	return RangeResponse{
		Data:      buf,
		TotalSize: size,
		ETag:      etag,
	}, nil
}
