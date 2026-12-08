package objstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultFailoverCooldown         = 15 * time.Second
	defaultFailoverFailureThreshold = 1
)

// FailoverOptions configures a FailoverBackend wrapping a low-latency primary
// backend (such as S3 Express One Zone) and a durable fallback backend (such as
// a mirrored multi-AZ S3 Standard bucket).
type FailoverOptions struct {
	// Cooldown is how long reads bypass the primary backend after the circuit
	// trips before a single half-open probe checks whether primary has recovered.
	// Defaults to 15s when <= 0.
	Cooldown time.Duration

	// FailureThreshold is the number of consecutive primary read failures
	// required to trip the circuit. Defaults to 1 when <= 0.
	FailureThreshold int

	// PrimaryTimeout optionally bounds each individual primary read call so a
	// degraded or stalled primary AZ fails over promptly without blocking the
	// caller for the full outer context deadline. Zero disables per-call timeout.
	PrimaryTimeout time.Duration

	// FallbackOnNotFound, when true, falls back to the secondary backend when
	// primary returns ErrNotFound (without tripping the circuit). Defaults to
	// false so genuine missing keys return ErrNotFound immediately.
	FallbackOnNotFound bool

	// Now overrides time.Now for deterministic tests.
	Now func() time.Time
}

// FailoverStats snapshots read routing and circuit-breaker counters for a
// FailoverBackend.
type FailoverStats struct {
	PrimaryReads  int64
	FallbackReads int64
	PrimaryErrors int64
	CircuitTrips  int64
	CircuitOpen   bool
}

// FailoverBackend implements Backend and VerifiedRangeBackend by serving reads
// from a fast primary backend (e.g. S3 Express One Zone) and transparently
// failing over to a mirrored fallback backend (e.g. S3 Standard) on transient
// errors, timeouts, or AZ outages.
//
// Writes (Put) are forwarded to primary; multi-AZ replication is handled
// asynchronously via MirrorSnapshot.
type FailoverBackend struct {
	primary  Backend
	fallback Backend

	cooldown           time.Duration
	failureThreshold   int64
	primaryTimeout     time.Duration
	fallbackOnNotFound bool
	nowFn              func() time.Time

	mu                  sync.Mutex
	consecutiveFailures int64
	openUntil           time.Time
	probeInFlight       bool

	primaryReads  atomic.Int64
	fallbackReads atomic.Int64
	primaryErrors atomic.Int64
	circuitTrips  atomic.Int64
}

var (
	_ Backend              = (*FailoverBackend)(nil)
	_ VerifiedRangeBackend = (*FailoverBackend)(nil)
)

// NewFailoverBackend constructs a FailoverBackend routing reads to primary and
// transparently failing over to fallback on primary errors.
func NewFailoverBackend(primary, fallback Backend, opts FailoverOptions) (*FailoverBackend, error) {
	if primary == nil {
		return nil, errors.New("objstore: failover primary backend is nil")
	}
	if fallback == nil {
		return nil, errors.New("objstore: failover fallback backend is nil")
	}
	cooldown := opts.Cooldown
	if cooldown <= 0 {
		cooldown = defaultFailoverCooldown
	}
	threshold := int64(opts.FailureThreshold)
	if threshold <= 0 {
		threshold = defaultFailoverFailureThreshold
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &FailoverBackend{
		primary:            primary,
		fallback:           fallback,
		cooldown:           cooldown,
		failureThreshold:   threshold,
		primaryTimeout:     opts.PrimaryTimeout,
		fallbackOnNotFound: opts.FallbackOnNotFound,
		nowFn:              nowFn,
	}, nil
}

// Stats returns a point-in-time snapshot of failover routing counters.
func (f *FailoverBackend) Stats() FailoverStats {
	f.mu.Lock()
	open := !f.openUntil.IsZero() && f.nowFn().Before(f.openUntil)
	f.mu.Unlock()
	return FailoverStats{
		PrimaryReads:  f.primaryReads.Load(),
		FallbackReads: f.fallbackReads.Load(),
		PrimaryErrors: f.primaryErrors.Load(),
		CircuitTrips:  f.circuitTrips.Load(),
		CircuitOpen:   open,
	}
}

// Put forwards writes to the primary backend.
func (f *FailoverBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return f.primary.Put(ctx, key, data, contentType)
}

func (f *FailoverBackend) acquirePrimaryAttempt() (tryPrimary bool, isProbe bool) {
	now := f.nowFn()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.openUntil.IsZero() {
		return true, false
	}
	if now.Before(f.openUntil) {
		return false, false
	}
	if f.probeInFlight {
		return false, false
	}
	f.probeInFlight = true
	return true, true
}

func (f *FailoverBackend) recordPrimarySuccess(isProbe bool) {
	f.mu.Lock()
	f.consecutiveFailures = 0
	f.openUntil = time.Time{}
	if isProbe {
		f.probeInFlight = false
	}
	f.mu.Unlock()
}

func (f *FailoverBackend) recordPrimaryFailure(isProbe bool) {
	f.primaryErrors.Add(1)
	now := f.nowFn()
	f.mu.Lock()
	if isProbe {
		f.probeInFlight = false
		f.consecutiveFailures = f.failureThreshold
		f.openUntil = now.Add(f.cooldown)
		f.circuitTrips.Add(1)
		f.mu.Unlock()
		return
	}
	f.consecutiveFailures++
	if f.consecutiveFailures >= f.failureThreshold {
		if f.openUntil.IsZero() || !now.Before(f.openUntil) {
			f.circuitTrips.Add(1)
		}
		f.openUntil = now.Add(f.cooldown)
	}
	f.mu.Unlock()
}

func (f *FailoverBackend) releaseProbe(isProbe bool) {
	if !isProbe {
		return
	}
	f.mu.Lock()
	f.probeInFlight = false
	f.mu.Unlock()
}

func (f *FailoverBackend) primaryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if f.primaryTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, f.primaryTimeout)
}

func (f *FailoverBackend) shouldFallback(outerCtx context.Context, err error, isProbe bool) (useFallback bool, returnErr error) {
	if err == nil {
		f.recordPrimarySuccess(isProbe)
		return false, nil
	}
	// If the caller's own context was canceled/expired, do not trip the circuit
	// or mask cancellation with a fallback attempt.
	if outerCtx.Err() != nil {
		f.releaseProbe(isProbe)
		return false, outerCtx.Err()
	}
	if errors.Is(err, ErrNotFound) {
		f.releaseProbe(isProbe)
		if f.fallbackOnNotFound {
			return true, nil
		}
		return false, err
	}
	f.recordPrimaryFailure(isProbe)
	return true, nil
}

// Get reads the full object from primary, failing over to fallback on primary
// transient/AZ errors.
func (f *FailoverBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		data, useFallback, retErr := f.tryPrimaryGet(ctx, key, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
			}
			return data, retErr
		}
	}
	f.fallbackReads.Add(1)
	return f.fallback.Get(ctx, key)
}

func (f *FailoverBackend) tryPrimaryGet(ctx context.Context, key string, isProbe bool) ([]byte, bool, error) {
	pctx, cancel := f.primaryContext(ctx)
	defer cancel()
	probeHandled := false
	defer func() {
		if isProbe && !probeHandled {
			f.releaseProbe(true)
		}
	}()
	data, err := f.primary.Get(pctx, key)
	useFallback, retErr := f.shouldFallback(ctx, err, isProbe)
	probeHandled = true
	return data, useFallback, retErr
}

// GetRange reads a byte range from primary, failing over to fallback on primary
// transient/AZ errors.
func (f *FailoverBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		data, useFallback, retErr := f.tryPrimaryGetRange(ctx, key, offset, length, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
			}
			return data, retErr
		}
	}
	f.fallbackReads.Add(1)
	return f.fallback.GetRange(ctx, key, offset, length)
}

func (f *FailoverBackend) tryPrimaryGetRange(ctx context.Context, key string, offset, length int64, isProbe bool) ([]byte, bool, error) {
	pctx, cancel := f.primaryContext(ctx)
	defer cancel()
	probeHandled := false
	defer func() {
		if isProbe && !probeHandled {
			f.releaseProbe(true)
		}
	}()
	data, err := f.primary.GetRange(pctx, key, offset, length)
	useFallback, retErr := f.shouldFallback(ctx, err, isProbe)
	probeHandled = true
	return data, useFallback, retErr
}

// GetRangeVerified reads a verified byte range from primary, failing over to
// fallback on primary transient/AZ errors. On failover, expectedSize is still
// strictly verified while expectedETag and the returned fallback ETag are
// cleared because mirrored objects in S3 Express and S3 Standard may carry
// distinct ETags for identical content-addressed bytes.
func (f *FailoverBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		resp, useFallback, retErr := f.tryPrimaryGetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
			}
			return resp, retErr
		}
	}
	f.fallbackReads.Add(1)
	resp, err := readRangeVerifiedBackend(ctx, f.fallback, key, offset, length, expectedSize, "")
	if err != nil {
		return RangeResponse{}, err
	}
	// Never return fallback's ETag so CachedRangeReaderAt does not latch a
	// fallback ETag that differs from primary (or reject failover after latching
	// primary's ETag).
	resp.ETag = ""
	return resp, nil
}

func (f *FailoverBackend) tryPrimaryGetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string, isProbe bool) (RangeResponse, bool, error) {
	pctx, cancel := f.primaryContext(ctx)
	defer cancel()
	probeHandled := false
	defer func() {
		if isProbe && !probeHandled {
			f.releaseProbe(true)
		}
	}()
	resp, err := readRangeVerifiedBackend(pctx, f.primary, key, offset, length, expectedSize, expectedETag)
	useFallback, retErr := f.shouldFallback(ctx, err, isProbe)
	probeHandled = true
	return resp, useFallback, retErr
}

func readRangeVerifiedBackend(ctx context.Context, b Backend, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if vb, ok := b.(VerifiedRangeBackend); ok {
		return vb.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	}
	if offset < 0 || length <= 0 {
		return RangeResponse{}, fmt.Errorf("%w: invalid range [%d,+%d)", ErrRemoteSnapshotStale, offset, length)
	}
	meta, err := b.Stat(ctx, key)
	if err != nil {
		return RangeResponse{}, err
	}
	if expectedSize > 0 && meta.Size != expectedSize {
		return RangeResponse{}, fmt.Errorf("%w: size=%d want %d", ErrRemoteSnapshotStale, meta.Size, expectedSize)
	}
	if expectedETag != "" && meta.ETag != "" && meta.ETag != expectedETag {
		return RangeResponse{}, fmt.Errorf("%w: etag=%q want %q", ErrRemoteSnapshotStale, meta.ETag, expectedETag)
	}
	data, err := b.GetRange(ctx, key, offset, length)
	if err != nil {
		return RangeResponse{}, err
	}
	if int64(len(data)) != length {
		return RangeResponse{}, fmt.Errorf("%w: short range read got %d bytes, want %d", ErrRemoteSnapshotStale, len(data), length)
	}
	return RangeResponse{
		Data:      data,
		TotalSize: meta.Size,
		ETag:      meta.ETag,
	}, nil
}

// Stat retrieves object metadata from primary, failing over to fallback on
// primary transient/AZ errors.
func (f *FailoverBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		meta, useFallback, retErr := f.tryPrimaryStat(ctx, key, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
			}
			return meta, retErr
		}
	}
	f.fallbackReads.Add(1)
	return f.fallback.Stat(ctx, key)
}

func (f *FailoverBackend) tryPrimaryStat(ctx context.Context, key string, isProbe bool) (ObjectMeta, bool, error) {
	pctx, cancel := f.primaryContext(ctx)
	defer cancel()
	probeHandled := false
	defer func() {
		if isProbe && !probeHandled {
			f.releaseProbe(true)
		}
	}()
	meta, err := f.primary.Stat(pctx, key)
	useFallback, retErr := f.shouldFallback(ctx, err, isProbe)
	probeHandled = true
	return meta, useFallback, retErr
}
