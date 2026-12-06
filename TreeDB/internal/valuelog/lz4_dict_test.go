package valuelog

import (
	"bytes"
	"errors"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestLZ4DictFrame_RoundTripAndErrors(t *testing.T) {
	frames, zstdDict, _, err := buildDatasetForLZ4DictBench("bluesky_json", 2048)
	if err != nil {
		t.Fatalf("buildDataset: %v", err)
	}
	const dictID uint64 = 42
	dictLookup := func(id uint64) ([]byte, error) {
		if id == dictID {
			return zstdDict, nil
		}
		return nil, ErrMissingDict
	}

	records := []Record{
		{RID: 101, Value: frames[0][:512]},
		{RID: 102, Value: frames[1][:512]},
		{RID: 103, Value: frames[2][:512]},
		{RID: 104, Value: frames[3][:512]},
	}
	body, hdr, err := EncodeFrameLZ4Dict(dictID, zstdDict, records)
	if err != nil {
		t.Fatalf("EncodeFrameLZ4Dict: %v", err)
	}
	if hdr.Flags&FrameFlagCompressed == 0 {
		t.Fatalf("expected compressed frame flag")
	}
	if hdr.DictID != dictID {
		t.Fatalf("DictID=%d, want %d", hdr.DictID, dictID)
	}
	if hdr.Reserved != uint8(BlockCodecLZ4) {
		t.Fatalf("Reserved=%d, want %d", hdr.Reserved, BlockCodecLZ4)
	}

	decHdr, rids, offsets, payload, err := DecodeFrame(body)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if decHdr != hdr {
		t.Fatalf("decoded header mismatch: got %+v want %+v", decHdr, hdr)
	}
	if len(rids) != len(records) {
		t.Fatalf("rids len=%d, want %d", len(rids), len(records))
	}
	rawLen := offsets[len(offsets)-1]
	raw, err := decodeFramePayload(decHdr, payload, dictLookup, rawLen)
	if err != nil {
		t.Fatalf("decodeFramePayload: %v", err)
	}
	for i, rec := range records {
		got := raw[offsets[i]:offsets[i+1]]
		if !bytes.Equal(got, rec.Value) {
			t.Fatalf("record %d mismatch", i)
		}
	}

	// Missing dict fails closed.
	if _, err := decodeFramePayload(decHdr, payload, nil, rawLen); !errors.Is(err, ErrMissingDict) {
		t.Fatalf("nil dictLookup: got %v, want ErrMissingDict", err)
	}
	if _, err := decodeFramePayload(decHdr, payload, func(uint64) ([]byte, error) { return nil, nil }, rawLen); !errors.Is(err, ErrMissingDict) {
		t.Fatalf("empty dict: got %v, want ErrMissingDict", err)
	}

	// Unknown Reserved codec id with DictID != 0 fails closed.
	badHdr := decHdr
	badHdr.Reserved = uint8(BlockCodecSnappy)
	var unsupported UnsupportedBlockCodecError
	if _, err := decodeFramePayload(badHdr, payload, dictLookup, rawLen); !errors.As(err, &unsupported) {
		t.Fatalf("unsupported dict codec: got %v, want UnsupportedBlockCodecError", err)
	}

	// Truncated / corrupt payload fails closed.
	if _, err := decodeFramePayload(decHdr, payload[:len(payload)/2], dictLookup, rawLen); err == nil {
		t.Fatalf("expected error on truncated lz4-dict payload")
	}
	corrupt := append([]byte(nil), payload...)
	corrupt[0] ^= 0xff
	if _, err := decodeFramePayload(decHdr, corrupt, dictLookup, rawLen); err == nil {
		t.Fatalf("expected error on corrupt lz4-dict payload")
	}
	if _, err := decodeFramePayload(decHdr, payload, dictLookup, rawLen+16); err == nil {
		t.Fatalf("expected error on mismatched rawLen")
	}
}

func TestLZ4Dict_WriterPreparerManagerAndScanIDs(t *testing.T) {
	frames, zstdDict, _, err := buildDatasetForLZ4DictBench("bluesky_json", 1024)
	if err != nil {
		t.Fatalf("buildDataset: %v", err)
	}
	const dictID uint64 = 77
	dictLookup := func(id uint64) ([]byte, error) {
		if id == dictID {
			return zstdDict, nil
		}
		return nil, ErrMissingDict
	}

	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	segPath := filepath.Join(dir, "value-l0-000001.log")
	w, err := NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	// 1) Direct Writer path with LZ4-dict.
	w.SetDictCodec(BlockCodecLZ4)
	directRecs := []Record{
		{RID: 1, Value: frames[0]},
		{RID: 2, Value: frames[1]},
	}
	directPtrs := make([]page.ValuePtr, len(directRecs))
	directPtrs, directStats, err := w.AppendFrameWithStatsInto(dictID, zstdDict, directRecs, directPtrs)
	if err != nil {
		t.Fatalf("AppendFrameWithStatsInto(lz4-dict): %v", err)
	}
	if !directStats.Kept || directStats.StoredPayloadBytes >= directStats.RawPayloadBytes {
		t.Fatalf("expected direct lz4-dict compression to keep smaller payload: %+v", directStats)
	}

	// 2) FramePreparer path with LZ4-dict.
	prep := NewFramePreparer()
	prep.SetDictCodec(BlockCodecLZ4)
	prepRecs := []Record{
		{RID: 3, Value: frames[2]},
		{RID: 4, Value: frames[3]},
	}
	prepBody, prepStats, err := prep.PrepareFrameInto(nil, dictID, zstdDict, prepRecs)
	if err != nil {
		t.Fatalf("PrepareFrameInto(lz4-dict): %v", err)
	}
	if !prepStats.Kept || prepStats.StoredPayloadBytes >= prepStats.RawPayloadBytes {
		t.Fatalf("expected prepared lz4-dict compression to keep smaller payload: %+v", prepStats)
	}
	prepHdr, _, _, _, err := DecodeFrame(prepBody)
	if err != nil {
		t.Fatalf("DecodeFrame(prepBody): %v", err)
	}
	if prepHdr.Flags&FrameFlagCompressed == 0 || prepHdr.DictID != dictID || prepHdr.Reserved != uint8(BlockCodecLZ4) {
		t.Fatalf("unexpected prepared frame header: %+v", prepHdr)
	}
	prepPtrs := make([]page.ValuePtr, len(prepRecs))
	prepPtrs, err = w.AppendEncodedFrameInto(prepBody, len(prepRecs), prepPtrs)
	if err != nil {
		t.Fatalf("AppendEncodedFrameInto: %v", err)
	}

	// 3) Mixed ZSTD-dict frame in the same segment (coexistence).
	w.SetDictCodec(BlockCodecNone)
	zstdRecs := []Record{{RID: 5, Value: frames[4]}}
	zstdPtrs := make([]page.ValuePtr, 1)
	zstdPtrs, zstdStats, err := w.AppendFrameWithStatsInto(dictID, zstdDict, zstdRecs, zstdPtrs)
	if err != nil {
		t.Fatalf("AppendFrameWithStatsInto(zstd-dict): %v", err)
	}
	if !zstdStats.Kept {
		t.Fatalf("expected zstd-dict frame kept")
	}
	if err := w.Close(); err != nil {
		t.Fatalf("writer Close: %v", err)
	}

	// Verify Manager reads all records cleanly.
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetDictLookup(dictLookup)

	allPtrs := append(append(append([]page.ValuePtr(nil), directPtrs...), prepPtrs...), zstdPtrs...)
	allRecs := append(append(append([]Record(nil), directRecs...), prepRecs...), zstdRecs...)
	for i, ptr := range allPtrs {
		got, err := mgr.Read(ptr)
		if err != nil {
			t.Fatalf("mgr.Read(%d): %v", i, err)
		}
		if !bytes.Equal(got, allRecs[i].Value) {
			t.Fatalf("mgr.Read(%d) mismatch", i)
		}
	}

	// Verify ScanSegmentCompressionIDs sees dictID for LZ4-dict frames.
	ids, err := ScanSegmentCompressionIDs(segPath, fileID, false, dictLookup)
	if err != nil {
		t.Fatalf("ScanSegmentCompressionIDs: %v", err)
	}
	if _, ok := ids.DictIDs[dictID]; !ok {
		t.Fatalf("expected ScanSegmentCompressionIDs to record dictID=%d, got %v", dictID, ids.DictIDs)
	}
}

func TestLZ4Dict_ZeroAllocDecode(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	_, zstdDict, _, err := buildDatasetForLZ4DictBench("bluesky_json", 1024)
	if err != nil {
		t.Fatalf("buildDataset: %v", err)
	}
	raw := makeBlueskyJSONFrame(rng, 1024)
	var scratch blockCodecScratch
	encoded, err := encodeDictLZ4PayloadWithScratch(raw, zstdDict, nil, &scratch)
	if err != nil {
		t.Fatalf("encodeDictLZ4PayloadWithScratch: %v", err)
	}
	dst := make([]byte, len(raw))
	allocs := testing.AllocsPerRun(100, func() {
		out, err := decodeDictLZ4Payload(encoded, zstdDict, uint32(len(raw)), dst)
		if err != nil || len(out) != len(raw) {
			t.Fatalf("decodeDictLZ4Payload: err=%v len=%d", err, len(out))
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op for decodeDictLZ4Payload, got %.1f", allocs)
	}
}
