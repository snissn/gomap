package objstore

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type faultBackend struct {
	mu      sync.Mutex
	objects map[string][]byte
	etags   map[string]string
	failErr error
	delay   time.Duration
	gets    atomic.Int64
	ranges  atomic.Int64
	stats   atomic.Int64
}

func newFaultBackend() *faultBackend {
	return &faultBackend{
		objects: make(map[string][]byte),
		etags:   make(map[string]string),
	}
}

func (b *faultBackend) setFail(err error) {
	b.mu.Lock()
	b.failErr = err
	b.mu.Unlock()
}

func (b *faultBackend) setDelay(d time.Duration) {
	b.mu.Lock()
	b.delay = d
	b.mu.Unlock()
}

func (b *faultBackend) waitOrErr(ctx context.Context) error {
	b.mu.Lock()
	d := b.delay
	err := b.failErr
	b.mu.Unlock()
	if d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (b *faultBackend) Put(_ context.Context, key string, data []byte, _ string) error {
	b.mu.Lock()
	b.objects[key] = append([]byte(nil), data...)
	b.mu.Unlock()
	return nil
}

func (b *faultBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.gets.Add(1)
	if err := b.waitOrErr(ctx); err != nil {
		return nil, err
	}
	b.mu.Lock()
	data, ok := b.objects[key]
	b.mu.Unlock()
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), data...), nil
}

func (b *faultBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	b.ranges.Add(1)
	if err := b.waitOrErr(ctx); err != nil {
		return nil, err
	}
	b.mu.Lock()
	data, ok := b.objects[key]
	b.mu.Unlock()
	if !ok {
		return nil, ErrNotFound
	}
	if offset < 0 || length < 0 || offset+length > int64(len(data)) {
		return nil, ErrRemoteSnapshotStale
	}
	return append([]byte(nil), data[offset:offset+length]...), nil
}

func (b *faultBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.ranges.Add(1)
	if err := b.waitOrErr(ctx); err != nil {
		return RangeResponse{}, err
	}
	b.mu.Lock()
	data, ok := b.objects[key]
	etag := b.etags[key]
	b.mu.Unlock()
	if !ok {
		return RangeResponse{}, ErrNotFound
	}
	if expectedSize > 0 && int64(len(data)) != expectedSize {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	if expectedETag != "" && etag != "" && etag != expectedETag {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	if offset < 0 || length < 0 || offset+length > int64(len(data)) {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	return RangeResponse{
		Data:      append([]byte(nil), data[offset:offset+length]...),
		TotalSize: int64(len(data)),
		ETag:      etag,
	}, nil
}

func (b *faultBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	b.stats.Add(1)
	if err := b.waitOrErr(ctx); err != nil {
		return ObjectMeta{}, err
	}
	b.mu.Lock()
	data, ok := b.objects[key]
	etag := b.etags[key]
	b.mu.Unlock()
	if !ok {
		return ObjectMeta{}, ErrNotFound
	}
	return ObjectMeta{Size: int64(len(data)), ETag: etag}, nil
}

func TestFailoverBackend_PrimaryFailoverAndCooldownRecovery(t *testing.T) {
	primary := newFaultBackend()
	fallback := newFaultBackend()
	payload := []byte("0123456789abcdef-treedb-failover")
	_ = primary.Put(context.Background(), "seg.log", payload, "application/octet-stream")
	_ = fallback.Put(context.Background(), "seg.log", payload, "application/octet-stream")
	primary.etags["seg.log"] = `"express-etag-1"`
	fallback.etags["seg.log"] = `"standard-etag-2"`

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 8, 7, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	fb, err := NewFailoverBackend(primary, fallback, FailoverOptions{
		Cooldown:         10 * time.Second,
		FailureThreshold: 1,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	ctx := context.Background()

	// 1. Healthy primary serves reads directly.
	got, err := fb.Get(ctx, "seg.log")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("primary Get: err=%v got=%q", err, got)
	}
	if st := fb.Stats(); st.PrimaryReads != 1 || st.FallbackReads != 0 || st.CircuitOpen {
		t.Fatalf("unexpected stats after primary hit: %+v", st)
	}

	// 2. ErrNotFound does not trip the circuit by default.
	if _, err := fb.Get(ctx, "missing.log"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing Get err=%v want ErrNotFound", err)
	}
	if st := fb.Stats(); st.CircuitTrips != 0 || st.CircuitOpen {
		t.Fatalf("ErrNotFound tripped circuit: %+v", st)
	}

	// 3. Simulate S3 Express AZ outage (503). GetRangeVerified fails over to
	// fallback and succeeds even though fallback has a distinct ETag.
	primary.setFail(errors.New("HTTP 503 Service Unavailable"))
	rr, err := fb.GetRangeVerified(ctx, "seg.log", 4, 8, int64(len(payload)), `"express-etag-1"`)
	if err != nil || !bytes.Equal(rr.Data, payload[4:12]) {
		t.Fatalf("failover GetRangeVerified: err=%v data=%q", err, rr.Data)
	}
	if st := fb.Stats(); !st.CircuitOpen || st.CircuitTrips != 1 || st.FallbackReads != 1 {
		t.Fatalf("expected circuit open after primary 503: %+v", st)
	}

	// 4. During cooldown, reads bypass primary completely.
	primaryBefore := primary.gets.Load()
	if _, err := fb.Get(ctx, "seg.log"); err != nil {
		t.Fatalf("cooldown fallback Get: %v", err)
	}
	if primary.gets.Load() != primaryBefore {
		t.Fatalf("expected primary bypass during cooldown, gets=%d want %d", primary.gets.Load(), primaryBefore)
	}

	// 5. After cooldown expires and primary recovers, half-open probe closes circuit.
	primary.setFail(nil)
	advance(11 * time.Second)
	meta, err := fb.Stat(ctx, "seg.log")
	if err != nil || meta.Size != int64(len(payload)) {
		t.Fatalf("recovery Stat: err=%v meta=%+v", err, meta)
	}
	if st := fb.Stats(); st.CircuitOpen || st.PrimaryReads != 2 {
		t.Fatalf("expected recovered circuit: %+v", st)
	}
}

func TestFailoverBackend_PrimaryTimeoutAndConcurrentRace(t *testing.T) {
	primary := newFaultBackend()
	fallback := newFaultBackend()
	payload := []byte("0123456789abcdef")
	_ = primary.Put(context.Background(), "k", payload, "")
	_ = fallback.Put(context.Background(), "k", payload, "")

	primary.setDelay(200 * time.Millisecond)

	fb, err := NewFailoverBackend(primary, fallback, FailoverOptions{
		Cooldown:       20 * time.Millisecond,
		PrimaryTimeout: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	data, err := fb.GetRange(context.Background(), "k", 2, 6)
	if err != nil || !bytes.Equal(data, payload[2:8]) {
		t.Fatalf("timeout failover GetRange: err=%v data=%q", err, data)
	}
	if st := fb.Stats(); !st.CircuitOpen || st.FallbackReads != 1 {
		t.Fatalf("expected timeout failover stats: %+v", st)
	}

	// Caller cancellation must propagate without tripping circuit.
	primary.setDelay(0)
	primary.setFail(nil)
	fb2, _ := NewFailoverBackend(primary, fallback, FailoverOptions{Cooldown: time.Second})
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	primary.setDelay(50 * time.Millisecond)
	if _, err := fb2.Get(canceledCtx, "k"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err=%v want context.Canceled", err)
	}
	if st := fb2.Stats(); st.CircuitOpen || st.CircuitTrips != 0 {
		t.Fatalf("caller cancel must not trip circuit: %+v", st)
	}

	// Concurrent -race stress across failover & half-open recovery.
	primary.setDelay(0)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if id == 0 && i == 10 {
					primary.setFail(errors.New("500"))
				}
				if id == 0 && i == 25 {
					primary.setFail(nil)
				}
				got, err := fb.GetRange(context.Background(), "k", 0, 8)
				if err != nil || !bytes.Equal(got, payload[:8]) {
					t.Errorf("concurrent GetRange err=%v got=%q", err, got)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestFailoverBackend_CachedRangeReaderAtDistinctETags(t *testing.T) {
	primary := newFaultBackend()
	fallback := newFaultBackend()
	payload := make([]byte, 256<<10)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}
	_ = primary.Put(context.Background(), "seg.tca", payload, "application/octet-stream")
	_ = fallback.Put(context.Background(), "seg.tca", payload, "application/octet-stream")
	primary.etags["seg.tca"] = `"express-etag-1"`
	fallback.etags["seg.tca"] = `"standard-etag-2"`

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 8, 7, 10, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	fb, err := NewFailoverBackend(primary, fallback, FailoverOptions{
		Cooldown:         5 * time.Second,
		FailureThreshold: 1,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	reader, err := NewCachedRangeReaderAt(fb, "seg.tca", "abababababababababababababababababababababababababababababababab", int64(len(payload)), RangeReaderOptions{
		BlockSize: 64 << 10,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}

	// 1. Primary latches "express-etag-1" on block 0.
	buf := make([]byte, 1024)
	if n, err := reader.ReadAt(buf, 0); err != nil || n != len(buf) || !bytes.Equal(buf, payload[:1024]) {
		t.Fatalf("primary block 0 ReadAt: n=%d err=%v", n, err)
	}

	// 2. Primary fails with 503; block 1 fails over to fallback (which has distinct ETag)
	// and must NOT trigger ErrRemoteSnapshotStale ETag drift.
	primary.setFail(errors.New("HTTP 503"))
	if n, err := reader.ReadAt(buf, 64<<10); err != nil || n != len(buf) || !bytes.Equal(buf, payload[64<<10:(64<<10)+1024]) {
		t.Fatalf("failover block 1 ReadAt: n=%d err=%v", n, err)
	}

	// 3. Primary recovers after cooldown; block 2 succeeds on primary without ETag conflict.
	primary.setFail(nil)
	advance(6 * time.Second)
	if n, err := reader.ReadAt(buf, 128<<10); err != nil || n != len(buf) || !bytes.Equal(buf, payload[128<<10:(128<<10)+1024]) {
		t.Fatalf("recovered block 2 ReadAt: n=%d err=%v", n, err)
	}
	if st := fb.Stats(); st.CircuitOpen {
		t.Fatalf("expected circuit closed after primary recovery: %+v", st)
	}
}
