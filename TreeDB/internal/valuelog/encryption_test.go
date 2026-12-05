package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/page"
)

func testEncryptionKey(seed byte) []byte {
	k := make([]byte, crypto.AES256KeySize)
	for i := range k {
		k[i] = seed + byte(i)
	}
	return k
}

func newTestFrameCipher(t testing.TB, keyID uint32, seed byte) *crypto.FrameCipher {
	t.Helper()
	ring, err := crypto.NewSingleKeyRing(keyID, testEncryptionKey(seed))
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func TestValueLogEncryptionRoundTripAndMmapBypass(t *testing.T) {
	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	fc := newTestFrameCipher(t, 1, 0x33)

	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetCipher(fc)

	secretRaw := []byte("super-secret-uncompressed-payload-12345")
	ptrRaw, err := w.Append(0, nil, 1, secretRaw)
	if err != nil {
		t.Fatalf("Append(raw): %v", err)
	}

	// Block-compressed + encrypted frame.
	w.SetBlockCompression(BlockCodecSnappy, true)
	secretComp := bytes.Repeat([]byte("compressible-secret-pattern-"), 128)
	ptrComp, err := w.Append(0, nil, 2, secretComp)
	if err != nil {
		t.Fatalf("Append(compressed): %v", err)
	}

	// Prepared frame + AppendEncodedFrameInto.
	prep := NewFramePreparer()
	prep.SetBlockCompression(BlockCodecLZ4, true)
	prepVal1 := bytes.Repeat([]byte("prepared-one-"), 80)
	prepVal2 := bytes.Repeat([]byte("prepared-two-"), 80)
	body, _, err := prep.PrepareFrame(0, nil, []Record{
		{RID: 3, Value: prepVal1},
		{RID: 4, Value: prepVal2},
	})
	if err != nil {
		t.Fatalf("PrepareFrame: %v", err)
	}
	var prepPtrs [2]page.ValuePtr
	gotPrepPtrs, err := w.AppendEncodedFrameInto(body, 2, prepPtrs[:])
	if err != nil {
		t.Fatalf("AppendEncodedFrameInto: %v", err)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify plaintext does not appear on disk.
	rawDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if bytes.Contains(rawDisk, []byte("super-secret-uncompressed")) {
		t.Fatalf("plaintext raw secret leaked onto disk")
	}
	if bytes.Contains(rawDisk, []byte("compressible-secret-pattern")) {
		t.Fatalf("plaintext compressed secret leaked onto disk")
	}

	// 1. Read via Manager (exercises mmap path + ReadAppend + ReadBatch).
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetCipher(fc)

	for _, tc := range []struct {
		name string
		ptr  page.ValuePtr
		want []byte
	}{
		{"raw", ptrRaw, secretRaw},
		{"compressed", ptrComp, secretComp},
		{"prep1", gotPrepPtrs[0], prepVal1},
		{"prep2", gotPrepPtrs[1], prepVal2},
	} {
		got, err := mgr.Read(tc.ptr)
		if err != nil {
			t.Fatalf("Manager.Read(%s): %v", tc.name, err)
		}
		if !bytes.Equal(got, tc.want) {
			t.Fatalf("Manager.Read(%s) mismatch", tc.name)
		}
		appended, err := mgr.ReadAppend(tc.ptr, nil)
		if err != nil {
			t.Fatalf("Manager.ReadAppend(%s): %v", tc.name, err)
		}
		if !bytes.Equal(appended, tc.want) {
			t.Fatalf("Manager.ReadAppend(%s) mismatch", tc.name)
		}
	}

	// 2. Read via sequential Reader.ReadNext.
	r, err := NewReader(path, fileID)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	r.SetCipher(fc)
	var seen [][]byte
	for {
		_, val, _, err := r.ReadNext()
		if err != nil {
			break
		}
		seen = append(seen, append([]byte(nil), val...))
	}
	_ = r.Close()
	if len(seen) != 4 || !bytes.Equal(seen[0], secretRaw) || !bytes.Equal(seen[1], secretComp) || !bytes.Equal(seen[2], prepVal1) || !bytes.Equal(seen[3], prepVal2) {
		t.Fatalf("Reader.ReadNext mismatch: got %d records", len(seen))
	}

	// 3. Fail-closed when Manager has no cipher.
	mgrNoKey, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager(noKey): %v", err)
	}
	defer mgrNoKey.Close()
	if _, err := mgrNoKey.Read(ptrRaw); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("Manager.Read(noKey, raw) err=%v want ErrMissingKeyRing", err)
	}
	if _, err := mgrNoKey.Read(ptrComp); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("Manager.Read(noKey, comp) err=%v want ErrMissingKeyRing", err)
	}

	// 4. Fail-closed when Manager has wrong key.
	mgrWrong, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager(wrong): %v", err)
	}
	defer mgrWrong.Close()
	mgrWrong.SetCipher(newTestFrameCipher(t, 1, 0x99))
	if _, err := mgrWrong.Read(ptrRaw); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("Manager.Read(wrongKey, raw) err=%v want ErrAuthFailed", err)
	}
	if _, err := mgrWrong.Read(ptrComp); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("Manager.Read(wrongKey, comp) err=%v want ErrAuthFailed", err)
	}
}

func TestValueLogEncryptionTamperAndFrameSwapFailClosed(t *testing.T) {
	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	fc := newTestFrameCipher(t, 1, 0x44)

	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetCipher(fc)

	val := bytes.Repeat([]byte("exact-same-size-"), 16) // 256 bytes
	ptr1, err := w.Append(0, nil, 1, val)
	if err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	ptr2, err := w.Append(0, nil, 2, val)
	if err != nil {
		t.Fatalf("Append(2): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Bit-flip ciphertext and recompute record CRC so AEAD must catch it.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	start1 := int(ptr1.Offset - 4)
	bodyLen1 := int(binary.LittleEndian.Uint32(data[start1+16 : start1+20]))
	rec1End := start1 + HeaderSize + bodyLen1

	flipped := append([]byte(nil), data...)
	flipped[rec1End-1] ^= 0x80
	binary.LittleEndian.PutUint32(flipped[start1:start1+4], crc.Checksum(flipped[start1+4:rec1End]))
	if err := os.WriteFile(path, flipped, 0o600); err != nil {
		t.Fatalf("WriteFile(flipped): %v", err)
	}

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetCipher(fc)
	if _, err := mgr.Read(ptr1); !errors.Is(err, crypto.ErrAuthFailed) {
		_ = mgr.Close()
		t.Fatalf("tampered ciphertext err=%v want ErrAuthFailed", err)
	}
	_ = mgr.Close()

	// Swap record 1 and record 2 (same length, valid CRCs) -> AAD offset mismatch must fail!
	start2 := int(ptr2.Offset - 4)
	bodyLen2 := int(binary.LittleEndian.Uint32(data[start2+16 : start2+20]))
	if bodyLen1 != bodyLen2 {
		t.Fatalf("expected equal record sizes for swap test: %d vs %d", bodyLen1, bodyLen2)
	}
	swapped := append([]byte(nil), data...)
	copy(swapped[start1:rec1End], data[start2:start2+HeaderSize+bodyLen2])
	copy(swapped[start2:start2+HeaderSize+bodyLen2], data[start1:rec1End])
	if err := os.WriteFile(path, swapped, 0o600); err != nil {
		t.Fatalf("WriteFile(swapped): %v", err)
	}

	mgr2, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager(swapped): %v", err)
	}
	defer mgr2.Close()
	mgr2.SetCipher(fc)
	if _, err := mgr2.Read(ptr1); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("swapped frame err=%v want ErrAuthFailed", err)
	}
}

func TestValueLogCompressThenEncryptPreservesRatio(t *testing.T) {
	dir := t.TempDir()
	fileID, _ := EncodeFileID(0, 1)
	pathPlain := filepath.Join(dir, "plain.log")
	pathEnc := filepath.Join(dir, "enc.log")

	payload := bytes.Repeat([]byte("{\"event\":\"metric\",\"host\":\"node-01\",\"status\":\"ok\"}\n"), 128)

	wPlain, err := NewWriter(pathPlain, fileID)
	if err != nil {
		t.Fatal(err)
	}
	wPlain.SetBlockCompression(BlockCodecZSTD, true)
	if _, err := wPlain.Append(0, nil, 1, payload); err != nil {
		t.Fatal(err)
	}
	if err := wPlain.Close(); err != nil {
		t.Fatal(err)
	}

	wEnc, err := NewWriter(pathEnc, fileID)
	if err != nil {
		t.Fatal(err)
	}
	wEnc.SetBlockCompression(BlockCodecZSTD, true)
	wEnc.SetCipher(newTestFrameCipher(t, 1, 0x55))
	if _, err := wEnc.Append(0, nil, 1, payload); err != nil {
		t.Fatal(err)
	}
	if err := wEnc.Close(); err != nil {
		t.Fatal(err)
	}

	plainInfo, _ := os.Stat(pathPlain)
	encInfo, _ := os.Stat(pathEnc)
	// Encrypted compressed frame should be exactly plain compressed size + FrameOverhead (32 bytes).
	diff := encInfo.Size() - plainInfo.Size()
	if diff != crypto.FrameOverhead {
		t.Fatalf("size diff=%d want %d (plain=%d enc=%d raw=%d)", diff, crypto.FrameOverhead, plainInfo.Size(), encInfo.Size(), len(payload))
	}
	if encInfo.Size() >= int64(len(payload))/4 {
		t.Fatalf("expected strong compression ratio: enc=%d raw=%d", encInfo.Size(), len(payload))
	}
}

func TestValueLogAppendRawFramesBufferedEncrypted(t *testing.T) {
	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	fc := newTestFrameCipher(t, 1, 0x63)

	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetCipher(fc)

	records := []Record{
		{RID: 1, Value: []byte("buffered-raw-secret-payload-alpha-111111")},
		{RID: 2, Value: []byte("buffered-raw-secret-payload-beta-2222222")},
		{RID: 3, Value: []byte("buffered-raw-secret-payload-gamma-333333")},
	}
	dst := make([]page.ValuePtr, len(records))
	ptrs, _, err := w.AppendRawFramesBufferedInto(records, 2, dst)
	if err != nil {
		t.Fatalf("AppendRawFramesBufferedInto: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rawDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	for _, rec := range records {
		if bytes.Contains(rawDisk, rec.Value) {
			t.Fatalf("plaintext %q leaked on disk via AppendRawFramesBufferedInto", rec.Value)
		}
	}

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetCipher(fc)
	for i, ptr := range ptrs {
		got, err := mgr.Read(ptr)
		if err != nil {
			t.Fatalf("mgr.Read(%d): %v", i, err)
		}
		if !bytes.Equal(got, records[i].Value) {
			t.Fatalf("mgr.Read(%d) mismatch: got %q want %q", i, got, records[i].Value)
		}
	}
}

func BenchmarkWriterBlockCompressionSingleRecord4096_Encrypted(b *testing.B) {
	fc := newTestFrameCipher(b, 1, 0x77)
	w := NewWriterWithSink(discardSink{}, 1)
	w.SetBlockCompression(BlockCodecSnappy, true)
	w.SetCipher(fc)

	val := bytes.Repeat([]byte("bench-compressible-value-"), 164)[:4096]
	rec := [1]Record{{RID: 1, Value: val}}
	var dst [1]page.ValuePtr

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := w.AppendFrameWithStatsInto(0, nil, rec[:], dst[:]); err != nil {
			b.Fatal(err)
		}
	}
}

type discardSink struct{}

func (discardSink) Write(p []byte) (int, error) { return len(p), nil }
func (discardSink) Sync() error                 { return nil }
func (discardSink) Close() error                { return nil }
