package remotecolumn

import (
	"bytes"
	"sync/atomic"
	"testing"
)

type trackingCloser struct {
	*bytes.Reader
	closed atomic.Int64
}

func (c *trackingCloser) Close() error {
	c.closed.Add(1)
	return nil
}

func TestLeaseDelaysCloseAcrossOverlappingHandles(t *testing.T) {
	path := "/tmp/treedb-test-lease/column_assets/docs/assets/segments/segment-000001.tca"
	r1 := &trackingCloser{Reader: bytes.NewReader([]byte("handle-1-payload"))}
	r2 := &trackingCloser{Reader: bytes.NewReader([]byte("handle-2-payload"))}

	unreg1 := Register(path, int64(r1.Len()), r1, r1)
	unreg2 := Register(path, int64(r2.Len()), r2, r2)

	lease, ok := Acquire(path)
	if !ok {
		t.Fatalf("expected Acquire to succeed")
	}

	// Closing handle 2 unregisters r2, but must NOT close r2 while lease is held.
	if err := unreg2(); err != nil {
		t.Fatalf("unreg2: %v", err)
	}
	if r2.closed.Load() != 0 {
		t.Fatalf("expected r2 to stay open while lease is held, closed=%d", r2.closed.Load())
	}

	// Reading through the held lease must remain valid even after handle 2 closed.
	buf := make([]byte, 16)
	n, err := lease.Reader().ReadAt(buf, 0)
	if err != nil || n != 16 || string(buf) != "handle-2-payload" {
		t.Fatalf("lease ReadAt = (%d, %q, %v), want (16, handle-2-payload, nil)", n, string(buf), err)
	}

	// Subsequent lookups fall back to handle 1's still-open registration.
	if gotReader, _, ok := Lookup(path); !ok || gotReader != r1 {
		t.Fatalf("expected Lookup after unreg2 to return r1")
	}

	// Releasing the lease now closes r2 exactly once.
	if err := lease.Release(); err != nil {
		t.Fatalf("lease.Release: %v", err)
	}
	if r2.closed.Load() != 1 {
		t.Fatalf("expected r2 closed=1 after lease release, got %d", r2.closed.Load())
	}

	if err := unreg1(); err != nil {
		t.Fatalf("unreg1: %v", err)
	}
	if r1.closed.Load() != 1 {
		t.Fatalf("expected r1 closed=1 after unreg1, got %d", r1.closed.Load())
	}
	if _, _, ok := Lookup(path); ok {
		t.Fatalf("expected Lookup to be empty after both handles unregistered")
	}
}
