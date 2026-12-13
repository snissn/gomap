package commitlog

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestTryAppendFixedCommandV2DirectMmapParityAndFallback(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes: 4 << 20,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	defer func() { _ = j.Close() }()

	if j.writer == nil || j.writer.fixed == nil || len(j.writer.fixed.mmap) == 0 {
		t.Skip("writable fixed WAL mmap unavailable on this platform")
	}

	smallPayload, err := EncodeRawKVBatchPayload([]RawKVOperation{
		{Op: RawKVOpSet, Key: []byte("alpha-key"), Value: []byte("small-value"), Revision: 1},
	})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload small: %v", err)
	}

	largeOps := make([]RawKVOperation, 32)
	val := bytes.Repeat([]byte("batch-direct-mmap-value-"), 6)
	for i := range largeOps {
		largeOps[i] = RawKVOperation{
			Op:       RawKVOpSet,
			Key:      []byte{byte('k'), byte('0' + (i / 10)), byte('0' + (i % 10)), '_', 'v', 'a', 'r', 'l', 'e', 'n'},
			Value:    val,
			Revision: uint64(i + 2),
		}
	}
	largePayload, err := EncodeRawKVBatchPayload(largeOps)
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload large: %v", err)
	}
	if len(largePayload) < 2048 {
		t.Fatalf("expected large payload >= 2048 bytes, got %d", len(largePayload))
	}

	// 1. Small relaxed batch without precomputed CRC.
	lsn1, deferred, flushed, err := j.AppendCommandObservedAndFlushWithOptions(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityRelaxed,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         smallPayload,
	}, CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true, TrustedNoExternalRIDs: true}, true, false, nil, nil)
	if err != nil || deferred || !flushed || lsn1 != 1 {
		t.Fatalf("small append: lsn=%d deferred=%v flushed=%v err=%v", lsn1, deferred, flushed, err)
	}

	// 2. Large relaxed batch (>= 2048B hitting crc32IEEECombine) with precomputed payload CRC.
	lsn2, deferred, flushed, err := j.AppendCommandObservedAndFlushWithOptions(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityRelaxed,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         largePayload,
	}, CommandAppendOptions{
		ImmutableHooks:        true,
		TrustedPayload:        true,
		TrustedNoExternalRIDs: true,
		PayloadCRC:            ChecksumCommandPayload(largePayload),
		HasPayloadCRC:         true,
	}, true, false, nil, nil)
	if err != nil || deferred || !flushed || lsn2 != 2 {
		t.Fatalf("large append with payload CRC: lsn=%d deferred=%v flushed=%v err=%v", lsn2, deferred, flushed, err)
	}

	// 3. Large relaxed batch with tailZeroed=false to verify zero-clear fallback branch.
	j.mu.Lock()
	j.writer.fixed.tailZeroed = false
	j.mu.Unlock()
	lsn3, deferred, flushed, err := j.AppendCommandObservedAndFlushWithOptions(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityRelaxed,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         largePayload,
	}, CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true, TrustedNoExternalRIDs: true}, true, false, nil, nil)
	if err != nil || deferred || !flushed || lsn3 != 3 {
		t.Fatalf("large append tailZeroed=false: lsn=%d deferred=%v flushed=%v err=%v", lsn3, deferred, flushed, err)
	}

	// Verify w.fixed.pending was never populated by the direct-mmap path.
	j.mu.Lock()
	pendingLen, pendingCap := len(j.writer.fixed.pending), cap(j.writer.fixed.pending)
	activePath := j.path
	j.mu.Unlock()
	if pendingLen != 0 || pendingCap != 0 {
		t.Fatalf("expected zero-copy direct-mmap path to leave fixed.pending unallocated, got len=%d cap=%d", pendingLen, pendingCap)
	}

	// 4. Fallback when fixed.pending is already non-empty (buffered append followed by fused append).
	lsn4, _, err := j.AppendCommandObservedWithOptions(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityRelaxed,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         smallPayload,
	}, CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true, TrustedNoExternalRIDs: true}, nil, nil)
	if err != nil || lsn4 != 4 {
		t.Fatalf("buffered append: lsn=%d err=%v", lsn4, err)
	}
	lsn5, deferred, flushed, err := j.AppendCommandObservedAndFlushWithOptions(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityRelaxed,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         smallPayload,
	}, CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true, TrustedNoExternalRIDs: true}, true, false, nil, nil)
	if err != nil || deferred || !flushed || lsn5 != 5 {
		t.Fatalf("fallback append with non-empty pending: lsn=%d deferred=%v flushed=%v err=%v", lsn5, deferred, flushed, err)
	}

	// 5. Explicit flushSync=true must flush even when DeferFixedFlush=true.
	lsn6, _, err := j.AppendCommandObservedWithOptionsAndFlush(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityDurable,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         smallPayload,
	}, CommandAppendOptions{ImmutableHooks: true, TrustedPayload: true, TrustedNoExternalRIDs: true, DeferFixedFlush: true}, true, nil, nil)
	if err != nil || lsn6 != 6 {
		t.Fatalf("sync append with DeferFixedFlush: lsn=%d err=%v", lsn6, err)
	}
	j.mu.Lock()
	afterSyncPending := len(j.writer.fixed.pending)
	j.mu.Unlock()
	if afterSyncPending != 0 {
		t.Fatalf("expected flushSync=true with DeferFixedFlush=true to flush pending bytes, got len=%d", afterSyncPending)
	}

	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify full recovery parity via both NewReader and TryScanFixedWALFileLSNs.
	r, err := NewReader(activePath)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer func() { _ = r.Close() }()
	var gotLSNs []uint64
	for {
		env, err := r.ReadCommandFrame()
		if err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("ReadCommandFrame: %v", err)
		}
		gotLSNs = append(gotLSNs, env.LSN)
		switch env.LSN {
		case 1, 4, 5, 6:
			if !bytes.Equal(env.Payload, smallPayload) {
				t.Fatalf("LSN %d payload mismatch", env.LSN)
			}
		case 2, 3:
			if !bytes.Equal(env.Payload, largePayload) {
				t.Fatalf("LSN %d payload mismatch", env.LSN)
			}
		}
	}
	if len(gotLSNs) != 6 {
		t.Fatalf("expected 6 recovered frames, got %v", gotLSNs)
	}

	f, err := os.Open(activePath)
	if err != nil {
		t.Fatalf("open %s: %v", filepath.Base(activePath), err)
	}
	defer func() { _ = f.Close() }()
	var scanLSNs []uint64
	_, emptyFixed, handled, err := TryScanFixedWALFileLSNs(f, Options{}, 2, func(lsn uint64, _ int64) error {
		scanLSNs = append(scanLSNs, lsn)
		return nil
	})
	if err != nil || !handled || emptyFixed || len(scanLSNs) != 6 {
		t.Fatalf("TryScanFixedWALFileLSNs: handled=%v empty=%v lsns=%v err=%v", handled, emptyFixed, scanLSNs, err)
	}
}

func BenchmarkCommandJournalBatchAppendRelaxed(b *testing.B) {
	if !FixedWALCreationSupported() {
		b.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := b.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes: 64 << 20,
	})
	if err != nil {
		b.Fatalf("OpenCommandJournal: %v", err)
	}
	defer func() { _ = j.Close() }()
	if j.writer == nil || j.writer.fixed == nil || len(j.writer.fixed.mmap) == 0 {
		b.Skip("writable fixed WAL mmap unavailable on this platform")
	}

	ops := make([]RawKVOperation, 32)
	val := bytes.Repeat([]byte("v"), 128)
	for i := range ops {
		ops[i] = RawKVOperation{
			Op:       RawKVOpSet,
			Key:      []byte{byte('b'), byte('a'), byte('t'), byte('c'), byte('h'), '_', byte('0' + i/10), byte('0' + i%10), '_'},
			Value:    val,
			Revision: uint64(i + 1),
		}
	}
	payload, err := EncodeRawKVBatchPayload(ops)
	if err != nil {
		b.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	env := CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityRelaxed,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}
	opts := CommandAppendOptions{
		ImmutableHooks:        true,
		TrustedPayload:        true,
		TrustedNoExternalRIDs: true,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := j.AppendCommandObservedAndFlushWithOptions(env, opts, true, false, nil, nil); err != nil {
			b.Fatalf("AppendCommandObservedAndFlushWithOptions: %v", err)
		}
	}
}
