package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
)

func testWALFrameCipher(t *testing.T, keyID uint32, seed byte) *crypto.FrameCipher {
	t.Helper()
	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = seed + byte(i)
	}
	ring, err := crypto.NewSingleKeyRing(keyID, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func TestCommitLogEncryptionRoundTripTamperAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")
	fc := testWALFrameCipher(t, 1, 0x21)

	w, err := NewWriterWithOptions(path, Options{
		Compress:  true,
		Cipher:    fc,
		LaneID:    0,
		SegmentID: 1,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}

	secret1 := []byte("wal-secret-inline-value-small")
	secret2 := bytes.Repeat([]byte("wal-compressible-secret-payload-"), 128)
	if err := w.AppendBatch([]Record{
		{Op: OpSetInline, Key: []byte("k1"), Value: secret1, Seq: 1},
	}); err != nil {
		t.Fatalf("AppendBatch(1): %v", err)
	}
	if err := w.AppendBatch([]Record{
		{Op: OpSetInline, Key: []byte("k2"), Value: secret2, Seq: 2},
	}); err != nil {
		t.Fatalf("AppendBatch(2): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rawDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if bytes.Contains(rawDisk, []byte("wal-secret-inline-value")) {
		t.Fatalf("plaintext small WAL value leaked on disk")
	}
	if bytes.Contains(rawDisk, []byte("wal-compressible-secret-payload")) {
		t.Fatalf("plaintext compressed WAL value leaked on disk")
	}

	// Round-trip with matching key + (laneID, segmentID).
	r, err := NewReaderWithOptions(path, Options{Cipher: fc, LaneID: 0, SegmentID: 1})
	if err != nil {
		t.Fatalf("NewReaderWithOptions: %v", err)
	}
	b1, err := r.ReadBatch()
	if err != nil || len(b1) != 1 || !bytes.Equal(b1[0].Value, secret1) {
		t.Fatalf("ReadBatch(1) = %v, %v", b1, err)
	}
	b2, err := r.ReadBatch()
	if err != nil || len(b2) != 1 || !bytes.Equal(b2[0].Value, secret2) {
		t.Fatalf("ReadBatch(2) = %v, %v", b2, err)
	}
	_ = r.Close()

	// Fail-closed with nil cipher.
	rNoKey, err := NewReaderWithOptions(path, Options{})
	if err != nil {
		t.Fatalf("NewReaderWithOptions(noKey): %v", err)
	}
	if _, err := rNoKey.ReadBatch(); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("ReadBatch(noKey) err=%v want ErrMissingKeyRing", err)
	}
	_ = rNoKey.Close()

	// Fail-closed with wrong SegmentID (AAD mismatch).
	rWrongSeg, err := NewReaderWithOptions(path, Options{Cipher: fc, LaneID: 0, SegmentID: 2})
	if err != nil {
		t.Fatalf("NewReaderWithOptions(wrongSeg): %v", err)
	}
	if _, err := rWrongSeg.ReadBatch(); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("ReadBatch(wrongSeg) err=%v want ErrAuthFailed", err)
	}
	_ = rWrongSeg.Close()

	// Bit-flip ciphertext with recomputed CRC must fail with ErrAuthFailed.
	tampered := append([]byte(nil), rawDisk...)
	segLen := int(binary.LittleEndian.Uint32(tampered[0:4]) & segmentLenMask)
	tampered[segmentHeaderSize+segLen-1] ^= 0x01
	binary.LittleEndian.PutUint32(tampered[4:8], crc.Checksum(tampered[segmentHeaderSize:segmentHeaderSize+segLen]))
	if err := os.WriteFile(path, tampered, 0o600); err != nil {
		t.Fatalf("WriteFile(tampered): %v", err)
	}
	rTamper, err := NewReaderWithOptions(path, Options{Cipher: fc, LaneID: 0, SegmentID: 1})
	if err != nil {
		t.Fatalf("NewReaderWithOptions(tamper): %v", err)
	}
	if _, err := rTamper.ReadBatch(); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("ReadBatch(tampered) err=%v want ErrAuthFailed", err)
	}
	_ = rTamper.Close()
}

func TestCommitLogEncryptionDirectAndLargeV2CommandPaths(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")
	fc := testWALFrameCipher(t, 3, 0x41)

	w, err := NewWriterWithOptions(path, Options{
		fixedCapacity: fixedWALDefaultCapacity,
		Cipher:        fc,
		LaneID:        0,
		SegmentID:     1,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	if w.fixed != nil {
		t.Fatalf("expected encrypted writer to select stream WAL instead of fixed container")
	}

	// 1. Unbuffered AppendRawKVPointCommandDirectTrusted (DeferredCommandBufferSize == 0).
	pointKey := []byte("enc-direct-trusted-key-1")
	pointVal := []byte("enc-direct-trusted-secret-value-12345")
	if err := w.AppendRawKVPointCommandDirectTrusted(1, 0, RawKVOpSet, pointKey, pointVal); err != nil {
		t.Fatalf("AppendRawKVPointCommandDirectTrusted: %v", err)
	}

	// 2. Large V2 command payload (>= 64 KiB, hitting directCommandPayloadMinLen).
	largeMarker := []byte("enc-large-v2-command-secret-payload-987654321-")
	largeVal := bytes.Repeat(largeMarker, (70<<10)/len(largeMarker)+1)
	largePayload, err := EncodeRawKVBatchPayload([]RawKVOperation{
		{Op: RawKVOpSet, Key: []byte("large-k"), Value: largeVal},
	})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	if len(largePayload) < directCommandPayloadMinLen {
		t.Fatalf("expected large payload >= %d, got %d", directCommandPayloadMinLen, len(largePayload))
	}
	if err := w.AppendCommandV2(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityDurable,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		LSN:             2,
		BaseAppliedLSN:  1,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         largePayload,
	}); err != nil {
		t.Fatalf("AppendCommandV2(large): %v", err)
	}

	// 3. AppendRawKVBatchPayloadCommandDirectTrusted with >= 64 KiB payload.
	batchMarker := []byte("enc-batch-direct-secret-payload-555555-")
	batchVal := bytes.Repeat(batchMarker, (70<<10)/len(batchMarker)+1)
	batchPayload, err := EncodeRawKVBatchPayload([]RawKVOperation{
		{Op: RawKVOpSet, Key: []byte("batch-k"), Value: batchVal},
	})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload(batch): %v", err)
	}
	if err := w.AppendRawKVBatchPayloadCommandDirectTrusted(3, 2, batchPayload); err != nil {
		t.Fatalf("AppendRawKVBatchPayloadCommandDirectTrusted: %v", err)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rawDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	for _, needle := range [][]byte{pointKey, pointVal, largeMarker, batchMarker} {
		if bytes.Contains(rawDisk, needle) {
			t.Fatalf("plaintext %q leaked in encrypted command WAL on disk", needle)
		}
	}

	// Recover all 3 command frames with matching cipher.
	r, err := NewReaderWithOptions(path, Options{Cipher: fc, LaneID: 0, SegmentID: 1})
	if err != nil {
		t.Fatalf("NewReaderWithOptions: %v", err)
	}
	defer func() { _ = r.Close() }()

	env1, err := r.ReadCommandFrame()
	if err != nil || env1.LSN != 1 {
		t.Fatalf("ReadCommandFrame(1) = LSN %d, err=%v", env1.LSN, err)
	}
	ops1, err := DecodeRawKVBatchPayload(env1.Payload)
	if err != nil || len(ops1) != 1 || !bytes.Equal(ops1[0].Key, pointKey) || !bytes.Equal(ops1[0].Value, pointVal) {
		t.Fatalf("DecodeRawKVBatchPayload(1) = %+v, err=%v", ops1, err)
	}

	env2, err := r.ReadCommandFrame()
	if err != nil || env2.LSN != 2 || !bytes.Equal(env2.Payload, largePayload) {
		t.Fatalf("ReadCommandFrame(2) = LSN %d payloadLen=%d err=%v", env2.LSN, len(env2.Payload), err)
	}

	env3, err := r.ReadCommandFrame()
	if err != nil || env3.LSN != 3 || !bytes.Equal(env3.Payload, batchPayload) {
		t.Fatalf("ReadCommandFrame(3) = LSN %d payloadLen=%d err=%v", env3.LSN, len(env3.Payload), err)
	}

	// Fail closed without cipher.
	rNoKey, err := NewReaderWithOptions(path, Options{})
	if err != nil {
		t.Fatalf("NewReaderWithOptions(noKey): %v", err)
	}
	if _, err := rNoKey.ReadCommandFrame(); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("ReadCommandFrame(noKey) err=%v want ErrMissingKeyRing", err)
	}
	_ = rNoKey.Close()
}

func TestCommitLogEncryptionReadBatchOwnsSlices(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")
	fc := testWALFrameCipher(t, 1, 0x41)

	w, err := NewWriterWithOptions(path, Options{
		Cipher:    fc,
		LaneID:    0,
		SegmentID: 1,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	k1, v1 := []byte("owned-batch-key-1"), []byte("owned-batch-value-1-aaaa")
	k2, v2 := []byte("owned-batch-key-2"), []byte("owned-batch-value-2-bbbb")
	if err := w.AppendBatch([]Record{{Op: OpSetInline, Key: k1, Value: v1, Seq: 1}}); err != nil {
		t.Fatalf("AppendBatch(1): %v", err)
	}
	if err := w.AppendBatch([]Record{{Op: OpSetInline, Key: k2, Value: v2, Seq: 2}}); err != nil {
		t.Fatalf("AppendBatch(2): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	r, err := NewReaderWithOptions(path, Options{
		Cipher:    fc,
		LaneID:    0,
		SegmentID: 1,
	})
	if err != nil {
		t.Fatalf("NewReaderWithOptions: %v", err)
	}
	defer func() { _ = r.Close() }()

	batch1, err := r.ReadBatch()
	if err != nil || len(batch1) != 1 {
		t.Fatalf("ReadBatch(1) = %v, err=%v", batch1, err)
	}
	batch2, err := r.ReadBatch()
	if err != nil || len(batch2) != 1 {
		t.Fatalf("ReadBatch(2) = %v, err=%v", batch2, err)
	}
	if !bytes.Equal(batch1[0].Key, k1) || !bytes.Equal(batch1[0].Value, v1) {
		t.Fatalf("batch1 aliased/overwritten by batch2: got key=%q val=%q", batch1[0].Key, batch1[0].Value)
	}
	if !bytes.Equal(batch2[0].Key, k2) || !bytes.Equal(batch2[0].Value, v2) {
		t.Fatalf("batch2 mismatch: got key=%q val=%q", batch2[0].Key, batch2[0].Value)
	}
}

func TestCommitLogEncryptionMaxSegmentSizeIncludesOverhead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")
	fc := testWALFrameCipher(t, 1, 0x42)

	// Plaintext batch of 1 record: batchHeaderSize(5) + recordHeaderSize(23) + len(k) + len(v).
	key := []byte("k")
	val := bytes.Repeat([]byte("x"), 100)
	plainSize := int64(batchHeaderSize + recordHeaderSize + len(key) + len(val))

	// MaxSegmentSize == plainSize: plaintext fits, but sealed (plainSize + FrameOverhead) exceeds cap.
	wTooSmall, err := NewWriterWithOptions(path, Options{
		MaxSegmentSize: plainSize,
		Cipher:         fc,
		LaneID:         0,
		SegmentID:      1,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions(tooSmall): %v", err)
	}
	if err := wTooSmall.AppendBatch([]Record{{Op: OpSetInline, Key: key, Value: val, Seq: 1}}); !errors.Is(err, ErrRecordTooLarge) {
		_ = wTooSmall.Close()
		t.Fatalf("AppendBatch(tooSmall) err=%v want ErrRecordTooLarge", err)
	}
	_ = wTooSmall.Close()

	// MaxSegmentSize == plainSize + crypto.FrameOverhead: must write AND read cleanly.
	pathExact := filepath.Join(dir, "commit-l0-000002.log")
	exactLimit := plainSize + int64(crypto.FrameOverhead)
	wExact, err := NewWriterWithOptions(pathExact, Options{
		MaxSegmentSize: exactLimit,
		Cipher:         fc,
		LaneID:         0,
		SegmentID:      2,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions(exact): %v", err)
	}
	if err := wExact.AppendBatch([]Record{{Op: OpSetInline, Key: key, Value: val, Seq: 1}}); err != nil {
		_ = wExact.Close()
		t.Fatalf("AppendBatch(exact): %v", err)
	}
	if err := wExact.Close(); err != nil {
		t.Fatalf("Close(exact): %v", err)
	}

	rExact, err := NewReaderWithOptions(pathExact, Options{
		MaxSegmentSize: exactLimit,
		Cipher:         fc,
		LaneID:         0,
		SegmentID:      2,
	})
	if err != nil {
		t.Fatalf("NewReaderWithOptions(exact): %v", err)
	}
	defer func() { _ = rExact.Close() }()
	got, err := rExact.ReadBatch()
	if err != nil || len(got) != 1 || !bytes.Equal(got[0].Value, val) {
		t.Fatalf("ReadBatch(exact) = %d recs, err=%v", len(got), err)
	}
}
