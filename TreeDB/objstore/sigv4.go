package objstore

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

const (
	emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	sigV4TimeFormat    = "20060102T150405Z"
	sigV4DateFormat    = "20060102"
)

// SigV4Config configures zero-dependency AWS Signature Version 4 request
// signing for S3-compatible object storage (AWS S3 Standard, AWS S3 Express
// One Zone, Cloudflare R2, Latitude.sh Object Storage, MinIO).
type SigV4Config struct {
	AccessKeyID     string
	SecretAccessKey string
	// SessionToken is optional (used for STS temporary credentials).
	SessionToken string
	// Region is the signing region (e.g. "us-east-1" or "auto" for R2).
	Region string
	// Service is the AWS signing service name (defaults to "s3"; set
	// "s3express" when signing S3 Express One Zone CreateSession requests).
	Service string
	// Now optionally overrides the signing clock (UTC). Defaults to time.Now.
	Now func() time.Time
}

// Validate checks that required SigV4 fields are populated.
func (c SigV4Config) Validate() error {
	if strings.TrimSpace(c.AccessKeyID) == "" {
		return errors.New("objstore: SigV4 AccessKeyID is empty")
	}
	if strings.TrimSpace(c.SecretAccessKey) == "" {
		return errors.New("objstore: SigV4 SecretAccessKey is empty")
	}
	if strings.TrimSpace(c.Region) == "" {
		return errors.New("objstore: SigV4 Region is empty")
	}
	return nil
}

func (c SigV4Config) serviceName() string {
	if s := strings.TrimSpace(c.Service); s != "" {
		return s
	}
	return "s3"
}

func (c SigV4Config) nowUTC() time.Time {
	if c.Now != nil {
		return c.Now().UTC()
	}
	return time.Now().UTC()
}

// SigV4Transport is an http.RoundTripper that signs outgoing HTTP requests
// using AWS Signature Version 4 without external cloud SDK dependencies.
type SigV4Transport struct {
	Base   http.RoundTripper
	Config SigV4Config
}

// NewS3SigV4Backend constructs an HTTPBackend whose HTTP client signs every
// request with AWS SigV4 (compatible with AWS S3, S3 Express One Zone,
// Cloudflare R2, Latitude.sh Object Storage, and MinIO).
func NewS3SigV4Backend(baseURL string, cfg SigV4Config, client *http.Client, headers map[string]string) (*HTTPBackend, error) {
	if strings.TrimSpace(baseURL) == "" {
		return nil, errors.New("objstore: S3 baseURL is empty")
	}
	if err := cfg.Validate(); err != nil {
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
	cloned.Transport = &SigV4Transport{
		Base:   baseRT,
		Config: cfg,
	}
	return NewHTTPBackend(baseURL, &cloned, headers), nil
}

// RoundTrip clones req, signs it with AWS SigV4, and delegates to Base.
func (t *SigV4Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil {
		return nil, errors.New("objstore: nil SigV4Transport")
	}
	if err := t.Config.Validate(); err != nil {
		return nil, err
	}
	if req == nil || req.URL == nil {
		return nil, errors.New("objstore: nil HTTP request")
	}
	clone := req.Clone(req.Context())
	if err := signRequestV4(clone, t.Config); err != nil {
		return nil, err
	}
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}

func signRequestV4(req *http.Request, cfg SigV4Config) error {
	payloadHash, err := prepareRequestPayloadHash(req)
	if err != nil {
		return err
	}

	now := cfg.nowUTC()
	amzDate := now.Format(sigV4TimeFormat)
	dateStamp := now.Format(sigV4DateFormat)
	region := strings.TrimSpace(cfg.Region)
	service := cfg.serviceName()

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if tok := strings.TrimSpace(cfg.SessionToken); tok != "" {
		req.Header.Set("X-Amz-Security-Token", tok)
	}

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}

	canonicalURI := canonicalS3URI(req.URL)
	canonicalQuery := canonicalQueryString(req.URL.Query())
	canonicalHeaders, signedHeaders := canonicalHeadersAndSigned(req.Header, host)

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/%s/aws4_request", dateStamp, region, service)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256HexString(canonicalRequest),
	}, "\n")

	signingKey := deriveSigningKey(strings.TrimSpace(cfg.SecretAccessKey), dateStamp, region, service)
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	authHeader := fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		strings.TrimSpace(cfg.AccessKeyID),
		credentialScope,
		signedHeaders,
		signature,
	)
	req.Header.Set("Authorization", authHeader)
	return nil
}

func prepareRequestPayloadHash(req *http.Request) (string, error) {
	if existing := strings.TrimSpace(req.Header.Get("X-Amz-Content-Sha256")); existing != "" {
		return existing, nil
	}
	if req.Body == nil || req.Body == http.NoBody {
		return emptyPayloadSHA256, nil
	}
	if req.GetBody != nil {
		rc, err := req.GetBody()
		if err != nil {
			return "", err
		}
		h := sha256.New()
		n, copyErr := io.Copy(h, rc)
		closeErr := rc.Close()
		if copyErr != nil {
			return "", copyErr
		}
		if closeErr != nil {
			return "", closeErr
		}
		if req.ContentLength <= 0 {
			req.ContentLength = n
		}
		if n == 0 {
			return emptyPayloadSHA256, nil
		}
		return hex.EncodeToString(h.Sum(nil)), nil
	}
	bodyBytes, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		return "", err
	}
	req.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(bodyBytes)), nil
	}
	if req.ContentLength <= 0 {
		req.ContentLength = int64(len(bodyBytes))
	}
	if len(bodyBytes) == 0 {
		return emptyPayloadSHA256, nil
	}
	sum := sha256.Sum256(bodyBytes)
	return hex.EncodeToString(sum[:]), nil
}

// canonicalS3URI encodes a request path using AWS SigV4 S3 rules (RFC 3986
// unreserved characters remain unescaped; '/' is preserved; no double-encoding).
func canonicalS3URI(u *url.URL) string {
	p := u.Path
	if p == "" {
		return "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	var b strings.Builder
	b.Grow(len(p))
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '/' || isSigV4Unreserved(c) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func canonicalQueryString(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	type kv struct{ k, v string }
	pairs := make([]kv, 0, len(q))
	for k, vals := range q {
		ek := sigV4PercentEncode(k)
		if len(vals) == 0 {
			pairs = append(pairs, kv{k: ek, v: ""})
			continue
		}
		for _, v := range vals {
			pairs = append(pairs, kv{k: ek, v: sigV4PercentEncode(v)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = p.k + "=" + p.v
	}
	return strings.Join(parts, "&")
}

func canonicalHeadersAndSigned(h http.Header, host string) (canonicalHeaders, signedHeaders string) {
	collected := make(map[string][]string, len(h)+1)
	collected["host"] = []string{trimAllSpaces(host)}
	for k, vals := range h {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "authorization" || lk == "host" || lk == "user-agent" || lk == "accept-encoding" {
			continue
		}
		if strings.HasPrefix(lk, "x-amz-") || lk == "content-type" || lk == "range" {
			cleanVals := make([]string, len(vals))
			for i, v := range vals {
				cleanVals[i] = trimAllSpaces(v)
			}
			collected[lk] = cleanVals
		}
	}
	keys := make([]string, 0, len(collected))
	for k := range collected {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var hdrBuf strings.Builder
	for _, k := range keys {
		hdrBuf.WriteString(k)
		hdrBuf.WriteByte(':')
		hdrBuf.WriteString(strings.Join(collected[k], ","))
		hdrBuf.WriteByte('\n')
	}
	return hdrBuf.String(), strings.Join(keys, ";")
}

func trimAllSpaces(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func sigV4PercentEncode(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isSigV4Unreserved(c) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func isSigV4Unreserved(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '-' || c == '_' || c == '.' || c == '~'
}

func sha256HexString(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

func deriveSigningKey(secret, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	return hmacSHA256(kService, "aws4_request")
}
