package objstore

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	defaultS3ExpressSessionMode   = "ReadWrite"
	defaultS3ExpressRefreshBefore = 45 * time.Second
	maxCreateSessionResponseBytes = 1 << 20 // 1 MiB safety cap
)

// S3ExpressConfig configures zero-dependency AWS S3 Express One Zone directory
// bucket access using automatic CreateSession credential exchange and SigV4
// signing with the "s3express" service scope.
type S3ExpressConfig struct {
	// Bucket is the S3 Express One Zone directory bucket name
	// (for example "my-bucket--usw2-az1--x-s3").
	Bucket string
	// AZID is the Availability Zone ID (for example "usw2-az1"). When empty, it
	// is automatically extracted from Bucket's "--<azid>--x-s3" suffix.
	AZID string
	// Region is the AWS region (for example "us-west-2").
	Region string
	// AccessKeyID is the AWS IAM access key used to call CreateSession.
	AccessKeyID string
	// SecretAccessKey is the AWS IAM secret key used to call CreateSession.
	SecretAccessKey string
	// SessionToken is an optional STS session token used when calling
	// CreateSession with temporary IAM credentials.
	SessionToken string
	// SessionMode is the S3 Express CreateSession mode ("ReadWrite" or
	// "ReadOnly"). Defaults to "ReadWrite".
	SessionMode string
	// EndpointURL optionally overrides the S3 Express bucket endpoint URL (for
	// example an httptest.Server URL in tests). Defaults to
	// "https://<Bucket>.s3express-<AZID>.<Region>.amazonaws.com".
	EndpointURL string
	// RefreshBefore controls how far before session Expiration a new
	// CreateSession call is proactively triggered. Defaults to 45s.
	RefreshBefore time.Duration
	// Now optionally overrides the clock (UTC). Defaults to time.Now.
	Now func() time.Time
}

type resolvedS3ExpressConfig struct {
	bucket          string
	azID            string
	region          string
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
	sessionMode     string
	endpointURL     string
	refreshBefore   time.Duration
	now             func() time.Time
}

func extractS3ExpressAZID(bucket string) (string, bool) {
	b := strings.TrimSpace(bucket)
	const suffix = "--x-s3"
	if !strings.HasSuffix(b, suffix) {
		return "", false
	}
	withoutSuffix := strings.TrimSuffix(b, suffix)
	idx := strings.LastIndex(withoutSuffix, "--")
	if idx <= 0 {
		return "", false
	}
	azID := strings.TrimSpace(withoutSuffix[idx+2:])
	if azID == "" {
		return "", false
	}
	return azID, true
}

func (c S3ExpressConfig) resolve() (resolvedS3ExpressConfig, error) {
	bucket := strings.TrimSpace(c.Bucket)
	endpointURL := strings.TrimRight(strings.TrimSpace(c.EndpointURL), "/")
	if bucket == "" && endpointURL == "" {
		return resolvedS3ExpressConfig{}, errors.New("objstore: S3Express Bucket is empty")
	}
	azID := strings.TrimSpace(c.AZID)
	if azID == "" && bucket != "" {
		if extracted, ok := extractS3ExpressAZID(bucket); ok {
			azID = extracted
		}
	}
	if endpointURL == "" && azID == "" {
		return resolvedS3ExpressConfig{}, fmt.Errorf("objstore: S3Express AZID is empty and could not be extracted from bucket %q", bucket)
	}
	region := strings.TrimSpace(c.Region)
	if region == "" {
		return resolvedS3ExpressConfig{}, errors.New("objstore: S3Express Region is empty")
	}
	accessKeyID := strings.TrimSpace(c.AccessKeyID)
	if accessKeyID == "" {
		return resolvedS3ExpressConfig{}, errors.New("objstore: S3Express AccessKeyID is empty")
	}
	secretAccessKey := strings.TrimSpace(c.SecretAccessKey)
	if secretAccessKey == "" {
		return resolvedS3ExpressConfig{}, errors.New("objstore: S3Express SecretAccessKey is empty")
	}
	sessionMode := strings.TrimSpace(c.SessionMode)
	if sessionMode == "" {
		sessionMode = defaultS3ExpressSessionMode
	}
	if sessionMode != "ReadWrite" && sessionMode != "ReadOnly" {
		return resolvedS3ExpressConfig{}, fmt.Errorf("objstore: unsupported S3Express SessionMode %q (want ReadWrite or ReadOnly)", sessionMode)
	}
	if endpointURL == "" {
		endpointURL = fmt.Sprintf("https://%s.s3express-%s.%s.amazonaws.com", bucket, azID, region)
	}
	refreshBefore := c.RefreshBefore
	if refreshBefore <= 0 {
		refreshBefore = defaultS3ExpressRefreshBefore
	}
	return resolvedS3ExpressConfig{
		bucket:          bucket,
		azID:            azID,
		region:          region,
		accessKeyID:     accessKeyID,
		secretAccessKey: secretAccessKey,
		sessionToken:    strings.TrimSpace(c.SessionToken),
		sessionMode:     sessionMode,
		endpointURL:     endpointURL,
		refreshBefore:   refreshBefore,
		now:             c.Now,
	}, nil
}

// NewS3ExpressBackend constructs an HTTPBackend backed by an AWS S3 Express
// One Zone directory bucket using pure-stdlib CreateSession token exchange and
// SigV4 ("s3express") request signing with zero external SDK dependencies and
// zero background goroutines.
func NewS3ExpressBackend(cfg S3ExpressConfig, client *http.Client, headers map[string]string) (*HTTPBackend, error) {
	resolved, err := cfg.resolve()
	if err != nil {
		return nil, err
	}
	var cloned http.Client
	if client != nil {
		cloned = *client
	}
	baseRT := cloned.Transport
	if baseRT == nil {
		baseRT = http.DefaultTransport
	}
	cloned.Transport = &s3ExpressTransport{
		base: baseRT,
		cfg:  resolved,
	}
	return NewHTTPBackend(resolved.endpointURL, &cloned, headers), nil
}

type s3ExpressSession struct {
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
	expiration      time.Time
	refreshAt       time.Time
	generation      uint64
}

type s3ExpressRefreshCall struct {
	done chan struct{}
	sess s3ExpressSession
	err  error
}

type s3ExpressTransport struct {
	base http.RoundTripper
	cfg  resolvedS3ExpressConfig

	mu         sync.Mutex
	sess       s3ExpressSession
	hasSess    bool
	generation uint64
	inflight   *s3ExpressRefreshCall
}

func (t *s3ExpressTransport) nowUTC() time.Time {
	if t.cfg.now != nil {
		return t.cfg.now().UTC()
	}
	return time.Now().UTC()
}

func (t *s3ExpressTransport) invalidateSession(gen uint64) {
	t.mu.Lock()
	if t.hasSess && t.sess.generation == gen {
		t.hasSess = false
	}
	t.mu.Unlock()
}

func (t *s3ExpressTransport) getSession(ctx context.Context, failedGen uint64) (s3ExpressSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		t.mu.Lock()
		now := t.nowUTC()
		if t.hasSess && t.sess.generation > failedGen && now.Before(t.sess.refreshAt) {
			sess := t.sess
			t.mu.Unlock()
			return sess, nil
		}
		if call := t.inflight; call != nil {
			t.mu.Unlock()
			select {
			case <-call.done:
				if call.err != nil && (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return call.sess, call.err
			case <-ctx.Done():
				return s3ExpressSession{}, ctx.Err()
			}
		}
		call := &s3ExpressRefreshCall{done: make(chan struct{})}
		t.inflight = call
		t.mu.Unlock()

		sess, err := t.createSession(ctx)

		t.mu.Lock()
		if err == nil {
			t.generation++
			sess.generation = t.generation
			t.sess = sess
			t.hasSess = true
			call.sess = sess
		} else {
			call.err = err
		}
		t.inflight = nil
		close(call.done)
		t.mu.Unlock()

		return call.sess, call.err
	}
}

type createSessionResultXML struct {
	XMLName     xml.Name `xml:"CreateSessionResult"`
	Credentials struct {
		AccessKeyID     string `xml:"AccessKeyId"`
		SecretAccessKey string `xml:"SecretAccessKey"`
		SessionToken    string `xml:"SessionToken"`
		Expiration      string `xml:"Expiration"`
	} `xml:"Credentials"`
}

func (t *s3ExpressTransport) createSession(ctx context.Context) (s3ExpressSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sessionURL := t.cfg.endpointURL + "/?session"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sessionURL, nil)
	if err != nil {
		return s3ExpressSession{}, fmt.Errorf("objstore: build S3Express CreateSession request: %w", err)
	}
	req.Header.Set("x-amz-create-session-mode", t.cfg.sessionMode)
	if err := signRequestV4(req, SigV4Config{
		AccessKeyID:     t.cfg.accessKeyID,
		SecretAccessKey: t.cfg.secretAccessKey,
		SessionToken:    t.cfg.sessionToken,
		Region:          t.cfg.region,
		Service:         "s3express",
		Now:             t.cfg.now,
	}); err != nil {
		return s3ExpressSession{}, fmt.Errorf("objstore: sign S3Express CreateSession request: %w", err)
	}

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return s3ExpressSession{}, fmt.Errorf("objstore: S3Express CreateSession request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxCreateSessionResponseBytes+1))
	if err != nil {
		return s3ExpressSession{}, fmt.Errorf("objstore: read S3Express CreateSession response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return s3ExpressSession{}, fmt.Errorf("objstore: S3Express CreateSession failed with status %d", resp.StatusCode)
	}
	if len(body) > maxCreateSessionResponseBytes {
		return s3ExpressSession{}, errors.New("objstore: S3Express CreateSession response exceeds size limit")
	}

	var parsed createSessionResultXML
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return s3ExpressSession{}, fmt.Errorf("objstore: parse S3Express CreateSession XML: %w", err)
	}
	ak := strings.TrimSpace(parsed.Credentials.AccessKeyID)
	sk := strings.TrimSpace(parsed.Credentials.SecretAccessKey)
	st := strings.TrimSpace(parsed.Credentials.SessionToken)
	expStr := strings.TrimSpace(parsed.Credentials.Expiration)
	if ak == "" || sk == "" || st == "" || expStr == "" {
		return s3ExpressSession{}, errors.New("objstore: S3Express CreateSession response missing required credentials")
	}
	exp, err := time.Parse(time.RFC3339Nano, expStr)
	if err != nil {
		return s3ExpressSession{}, fmt.Errorf("objstore: parse S3Express CreateSession Expiration %q: %w", expStr, err)
	}
	now := t.nowUTC()
	effectiveExp := exp.UTC()
	if t.cfg.now == nil {
		if dateHdr := strings.TrimSpace(resp.Header.Get("Date")); dateHdr != "" {
			if serverDate, dErr := http.ParseTime(dateHdr); dErr == nil && effectiveExp.After(serverDate.UTC()) {
				effectiveExp = now.Add(effectiveExp.Sub(serverDate.UTC()))
			}
		}
	}
	ttl := effectiveExp.Sub(now)
	refreshBefore := t.cfg.refreshBefore
	if ttl > 0 && refreshBefore >= ttl {
		refreshBefore = ttl / 2
	}
	return s3ExpressSession{
		accessKeyID:     ak,
		secretAccessKey: sk,
		sessionToken:    st,
		expiration:      effectiveExp,
		refreshAt:       effectiveExp.Add(-refreshBefore),
	}, nil
}

func (t *s3ExpressTransport) signObjectRequest(req *http.Request, sess s3ExpressSession) error {
	// Never send X-Amz-Security-Token with S3 Express session credentials;
	// S3 Express requires x-amz-s3session-token and Service="s3express".
	req.Header.Del("X-Amz-Security-Token")
	req.Header.Del("Authorization")
	req.Header.Del("X-Amz-Date")
	req.Header.Del("X-Amz-Content-Sha256")
	req.Header.Set("x-amz-s3session-token", sess.sessionToken)

	return signRequestV4(req, SigV4Config{
		AccessKeyID:     sess.accessKeyID,
		SecretAccessKey: sess.secretAccessKey,
		Region:          t.cfg.region,
		Service:         "s3express",
		Now:             t.cfg.now,
	})
}

func (t *s3ExpressTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil {
		return nil, errors.New("objstore: nil s3ExpressTransport")
	}
	if req == nil || req.URL == nil {
		return nil, errors.New("objstore: nil HTTP request")
	}
	ctx := req.Context()
	sess, err := t.getSession(ctx, 0)
	if err != nil {
		return nil, err
	}

	attempt1 := req.Clone(ctx)
	if err := t.signObjectRequest(attempt1, sess); err != nil {
		return nil, err
	}
	resp, err := t.base.RoundTrip(attempt1)
	if err != nil || resp.StatusCode != http.StatusForbidden {
		return resp, err
	}

	// Reactive refresh on HTTP 403 (e.g. clock skew or revoked session).
	t.invalidateSession(sess.generation)
	replayable := req.Body == nil || req.Body == http.NoBody || req.GetBody != nil
	if !replayable {
		return resp, nil
	}

	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	refreshedSess, err := t.getSession(ctx, sess.generation)
	if err != nil {
		return nil, err
	}

	attempt2 := req.Clone(ctx)
	if req.Body != nil && req.Body != http.NoBody {
		body, err := req.GetBody()
		if err != nil {
			return nil, fmt.Errorf("objstore: replay request body after S3Express 403: %w", err)
		}
		attempt2.Body = body
	}
	if err := t.signObjectRequest(attempt2, refreshedSess); err != nil {
		return nil, err
	}
	return t.base.RoundTrip(attempt2)
}
