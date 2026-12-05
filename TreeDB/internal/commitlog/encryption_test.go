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
