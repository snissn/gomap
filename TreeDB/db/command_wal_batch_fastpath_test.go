package db

import (
	"bytes"
	"errors"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
)

func TestAppendRawKVBatchPayloadRelaxedFusedFlushAndFailpoint(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOnRelaxed,
		CommandWAL: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSet, Key: []byte("fused-batch-k1"), Value: bytes.Repeat([]byte("a"), 128), Revision: 1},
		{Op: commitlog.RawKVOpSet, Key: []byte("fused-batch-k2"), Value: bytes.Repeat([]byte("b"), 128), Revision: 2},
	})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}

	lsn, err := d.AppendRawKVBatchPayloadCommandWALTrustedNoRIDsPreparedWithMode(func() ([]byte, error) {
		return payload, nil
	}, RawKVCommandWALAppendRelaxed)
	if err != nil || lsn == 0 {
		t.Fatalf("AppendRawKVBatchPayloadCommandWALTrustedNoRIDsPreparedWithMode: lsn=%d err=%v", lsn, err)
	}

	// Verify testFailCommandWALFlush failpoint still triggers and poisons handle.
	d.testFailCommandWALFlush.Store(true)
	_, err = d.AppendRawKVBatchPayloadCommandWALTrustedNoRIDsPreparedWithMode(func() ([]byte, error) {
		return payload, nil
	}, RawKVCommandWALAppendRelaxed)
	if !errors.Is(err, errTestCommandWALFlushFailpoint) {
		t.Fatalf("expected errTestCommandWALFlushFailpoint, got %v", err)
	}
	if !d.commandWALFlushPoisoned.Load() {
		t.Fatalf("expected commandWALFlushPoisoned to be set after flush failpoint")
	}
}
