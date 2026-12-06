package valuelog

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	templ "github.com/snissn/gomap/TreeDB/template"
)

func TestScanSegmentCompressionIDs_DictAndTemplate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}

	// Build a valid zstd dictionary from varied repetitive samples.
	samples := make([][]byte, 32)
	for i := range samples {
		samples[i] = append(bytes.Repeat([]byte("structured-dict-sample-payload-prefix-0123456789-"), 8), []byte(fmt.Sprintf("rec-%04d-val-%06d", i, i*37))...)
	}
	dictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       77,
		Contents: samples,
		History:  samples[0],
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(dictBytes) == 0 {
		t.Fatalf("BuildDict: len=%d err=%v", len(dictBytes), err)
	}
	const dictID uint64 = 1001
	const tplID1 uint64 = 5001
	const tplID2 uint64 = 5002

	tplVal1, err := templ.EncodePayload(tplID1, [][]byte{[]byte("alpha"), []byte("beta")})
	if err != nil {
		t.Fatalf("EncodePayload 1: %v", err)
	}
	tplVal2, err := templ.EncodePayload(tplID2, [][]byte{[]byte("gamma"), []byte("delta")})
	if err != nil {
		t.Fatalf("EncodePayload 2: %v", err)
	}

	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	// Ungrouped template-encoded record.
	if _, err := w.Append(0, nil, 1, tplVal1); err != nil {
		t.Fatalf("Append ungrouped: %v", err)
	}
	// Grouped dict-compressed frame containing a template-encoded record + raw record.
	recs := []Record{
		{RID: 2, Value: append(append([]byte(nil), tplVal2...), bytes.Repeat([]byte("structured-dict-sample-payload-prefix-0123456789-"), 6)...)},
		{RID: 3, Value: bytes.Repeat([]byte("structured-dict-sample-payload-prefix-0123456789-"), 12)},
	}
	if _, err := w.AppendFrame(dictID, dictBytes, recs); err != nil {
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 1) Seek-only dict scan (scanTemplates=false, dictLookup=nil).
	gotSeek, err := ScanSegmentCompressionIDs(path, fileID, false, nil)
	if err != nil {
		t.Fatalf("ScanSegmentCompressionIDs(seek): %v", err)
	}
	if _, ok := gotSeek.DictIDs[dictID]; !ok || len(gotSeek.DictIDs) != 1 {
		t.Fatalf("seek DictIDs=%v want {%d}", gotSeek.DictIDs, dictID)
	}
	if len(gotSeek.TemplateIDs) != 0 {
		t.Fatalf("seek TemplateIDs=%v want empty", gotSeek.TemplateIDs)
	}
	if gotSeek.RecordsScanned != 2 || gotSeek.FramesScanned != 2 {
		t.Fatalf("seek counts records=%d frames=%d want 2,2", gotSeek.RecordsScanned, gotSeek.FramesScanned)
	}

	// 2) Full scan (scanTemplates=true) finds both dictID and both templateIDs.
	lookup := func(id uint64) ([]byte, error) {
		if id == dictID {
			return dictBytes, nil
		}
		return nil, ErrMissingDict
	}
	gotFull, err := ScanSegmentCompressionIDs(path, fileID, true, lookup)
	if err != nil {
		t.Fatalf("ScanSegmentCompressionIDs(full): %v", err)
	}
	if _, ok := gotFull.DictIDs[dictID]; !ok || len(gotFull.DictIDs) != 1 {
		t.Fatalf("full DictIDs=%v want {%d}", gotFull.DictIDs, dictID)
	}
	if _, ok := gotFull.TemplateIDs[tplID1]; !ok {
		t.Fatalf("full TemplateIDs missing %d: %v", tplID1, gotFull.TemplateIDs)
	}
	if _, ok := gotFull.TemplateIDs[tplID2]; !ok {
		t.Fatalf("full TemplateIDs missing %d: %v", tplID2, gotFull.TemplateIDs)
	}
	if len(gotFull.TemplateIDs) != 2 {
		t.Fatalf("full TemplateIDs=%v want 2 entries", gotFull.TemplateIDs)
	}

	// 3) Corrupting the grouped flag (leaving RID=0) must fail closed in both paths.
	rawBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	rawBytes[5] &^= recordFlagGrouped
	corruptPath := filepath.Join(dir, "value-l0-000002.log")
	if err := os.WriteFile(corruptPath, rawBytes, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := ScanSegmentCompressionIDs(corruptPath, fileID, false, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("seek scan on cleared grouped flag err=%v want ErrCorrupt", err)
	}
	if _, err := ScanSegmentCompressionIDs(corruptPath, fileID, true, lookup); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("full scan on cleared grouped flag err=%v want ErrCorrupt", err)
	}

	// 4) Flipping a payload byte (e.g., TM magic) in an uncompressed template record
	// must fail closed via CRC verification during full template scanning.
	flipped, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(flipped): %v", err)
	}
	tmIdx := bytes.Index(flipped, []byte{'T', 'M', 1})
	if tmIdx < 0 {
		t.Fatalf("expected TM\\x01 magic in uncompressed first record")
	}
	flipped[tmIdx] ^= 0x01
	flippedPath := filepath.Join(dir, "value-l0-000003.log")
	if err := os.WriteFile(flippedPath, flipped, 0o600); err != nil {
		t.Fatalf("WriteFile(flipped): %v", err)
	}
	if _, err := ScanSegmentCompressionIDs(flippedPath, fileID, true, lookup); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("full scan on flipped TM magic err=%v want ErrCorrupt", err)
	}

	// 5) Clearing FrameFlagCompressed on the dict-compressed frame must fail
	// closed via CRC verification during dict-only scanning (scanTemplates=false).
	clearedFlag, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(clearedFlag): %v", err)
	}
	// First record ends at HeaderSize + firstValueLen; second record's FrameHeader starts +HeaderSize after that.
	firstValLen := int(clearedFlag[16]) | int(clearedFlag[17])<<8 | int(clearedFlag[18])<<16 | int(clearedFlag[19])<<24
	secondFrameFlagsIdx := HeaderSize + firstValLen + HeaderSize + 1
	if secondFrameFlagsIdx >= len(clearedFlag) || clearedFlag[secondFrameFlagsIdx]&FrameFlagCompressed == 0 {
		t.Fatalf("unexpected second frame flags at idx=%d (len=%d)", secondFrameFlagsIdx, len(clearedFlag))
	}
	clearedFlag[secondFrameFlagsIdx] &^= FrameFlagCompressed
	clearedFlagPath := filepath.Join(dir, "value-l0-000004.log")
	if err := os.WriteFile(clearedFlagPath, clearedFlag, 0o600); err != nil {
		t.Fatalf("WriteFile(clearedFlag): %v", err)
	}
	if _, err := ScanSegmentCompressionIDs(clearedFlagPath, fileID, false, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("dict-only scan on cleared FrameFlagCompressed err=%v want ErrCorrupt", err)
	}
}

func TestScanSegmentCompressionIDs_EncryptedTemplate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}

	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = byte(0x50 + i)
	}
	ring, err := crypto.NewSingleKeyRing(7, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}

	const tplID1 uint64 = 6101
	const tplID2 uint64 = 6102
	tplVal1, err := templ.EncodePayload(tplID1, [][]byte{[]byte("secret-alpha"), []byte("secret-beta")})
	if err != nil {
		t.Fatalf("EncodePayload 1: %v", err)
	}
	tplVal2, err := templ.EncodePayload(tplID2, [][]byte{[]byte("secret-gamma"), []byte("secret-delta")})
	if err != nil {
		t.Fatalf("EncodePayload 2: %v", err)
	}

	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetCipher(fc)
	if _, err := w.Append(0, nil, 1, tplVal1); err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	if _, err := w.AppendFrame(0, nil, []Record{
		{RID: 2, Value: tplVal2},
		{RID: 3, Value: []byte("plain-encrypted-value")},
	}); err != nil {
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Without cipher, full template scan must fail closed with ErrMissingKeyRing.
	if _, err := ScanSegmentCompressionIDs(path, fileID, true, nil); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("ScanSegmentCompressionIDs(nil cipher) err=%v want ErrMissingKeyRing", err)
	}

	// With cipher, full template scan succeeds and discovers both template IDs.
	got, err := ScanSegmentCompressionIDsWithCipher(path, fileID, true, nil, fc)
	if err != nil {
		t.Fatalf("ScanSegmentCompressionIDsWithCipher: %v", err)
	}
	if _, ok := got.TemplateIDs[tplID1]; !ok {
		t.Fatalf("TemplateIDs missing %d: %v", tplID1, got.TemplateIDs)
	}
	if _, ok := got.TemplateIDs[tplID2]; !ok {
		t.Fatalf("TemplateIDs missing %d: %v", tplID2, got.TemplateIDs)
	}
	if len(got.TemplateIDs) != 2 {
		t.Fatalf("TemplateIDs=%v want 2 entries", got.TemplateIDs)
	}
}
