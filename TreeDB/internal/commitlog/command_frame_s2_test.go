package commitlog

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/minio/minlz"
	"github.com/snissn/compress/s2"
	"github.com/snissn/gomap/TreeDB/internal/crc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCollectionInsertBatchByIDPayloadS2CompressionAndRoundTrip(t *testing.T) {
	t.Run("small-batch-stays-v1", func(t *testing.T) {
		docs := []CollectionDocument{
			{ID: []byte("id-1"), Document: []byte(`{"name":"Ada","city":"London"}`)},
			{ID: []byte("id-2"), Document: []byte(`{"name":"Grace","city":"New York"}`)},
		}
		raw, err := EncodeCollectionInsertBatchByIDPayload("users", docs)
		if err != nil {
			t.Fatalf("Encode raw: %v", err)
		}
		comp, err := EncodeCollectionInsertBatchByIDPayloadCompressed("users", docs)
		if err != nil {
			t.Fatalf("Encode compressed: %v", err)
		}
		if got := binary.LittleEndian.Uint16(comp[0:2]); got != collectionBatchPayloadVersionRaw {
			t.Fatalf("small batch version=%d want %d", got, collectionBatchPayloadVersionRaw)
		}
		if !bytes.Equal(comp, raw) {
			t.Fatalf("expected small batch compressed output to match raw V1 bytes")
		}
	})

	t.Run("large-compressible-batch-emits-v4-and-roundtrips", func(t *testing.T) {
		docs := make([]CollectionDocument, 256)
		for i := range docs {
			docs[i] = CollectionDocument{
				ID: []byte(fmt.Sprintf("doc-%06d", i)),
				Document: []byte(fmt.Sprintf(
					`{"_id":"doc-%06d","email":"user%06d@example.com","city":"San Francisco","active":true,"age":%d,"tag":"repeated-schema-field-padding-0123456789abcdef"}`,
					i, i, 20+(i%50),
				)),
			}
		}
		raw, err := EncodeCollectionInsertBatchByIDPayload("docs", docs)
		if err != nil {
			t.Fatalf("Encode raw: %v", err)
		}
		comp, err := EncodeCollectionInsertBatchByIDPayloadCompressed("docs", docs)
		if err != nil {
			t.Fatalf("Encode compressed: %v", err)
		}
		if got := binary.LittleEndian.Uint16(comp[0:2]); got != collectionBatchPayloadVersionZstd {
			t.Fatalf("large compressible batch version=%d want %d", got, collectionBatchPayloadVersionZstd)
		}
		if len(comp)*2 >= len(raw) {
			t.Fatalf("expected >=2x compression on compressible batch: raw=%d comp=%d", len(raw), len(comp))
		}
		if err := validateCollectionInsertBatchByIDPayload(comp); err != nil {
			t.Fatalf("validate V4 payload: %v", err)
		}
		decoded, err := DecodeCollectionInsertBatchByIDPayload(comp)
		if err != nil {
			t.Fatalf("Decode V4 payload: %v", err)
		}
		if decoded.Collection != "docs" || len(decoded.Documents) != len(docs) {
			t.Fatalf("decoded mismatch: col=%q count=%d", decoded.Collection, len(decoded.Documents))
		}
		for i := range docs {
			if !bytes.Equal(decoded.Documents[i].ID, docs[i].ID) || !bytes.Equal(decoded.Documents[i].Document, docs[i].Document) {
				t.Fatalf("doc %d mismatch after V4 decode", i)
			}
		}

		// Also verify legacy V3 S2 payload remains readable and validates cleanly.
		s2Block := s2.Encode(nil, raw)
		v3 := make([]byte, collectionBatchS2HeaderSize+len(s2Block))
		binary.LittleEndian.PutUint16(v3[0:2], collectionBatchPayloadVersionS2)
		binary.LittleEndian.PutUint32(v3[2:6], uint32(len(raw)))
		copy(v3[collectionBatchS2HeaderSize:], s2Block)
		if err := validateCollectionInsertBatchByIDPayload(v3); err != nil {
			t.Fatalf("validate legacy V3 S2 payload: %v", err)
		}
		decodedV3, err := DecodeCollectionInsertBatchByIDPayload(v3)
		if err != nil {
			t.Fatalf("Decode legacy V3 S2 payload: %v", err)
		}
		if decodedV3.Collection != "docs" || len(decodedV3.Documents) != len(docs) {
			t.Fatalf("decoded V3 mismatch: col=%q count=%d", decodedV3.Collection, len(decodedV3.Documents))
		}

		// Also verify legacy V5 MinLZ payload remains readable and validates cleanly.
		v5 := encodeCollectionInsertBatchMinLZTo(nil, raw, len(raw), collectionBatchMinLZLevel)
		if got := binary.LittleEndian.Uint16(v5[0:2]); got != collectionBatchPayloadVersionMinLZ {
			t.Fatalf("legacy V5 encode version=%d want %d", got, collectionBatchPayloadVersionMinLZ)
		}
		if err := validateCollectionInsertBatchByIDPayload(v5); err != nil {
			t.Fatalf("validate legacy V5 MinLZ payload: %v", err)
		}
		decodedV5, err := DecodeCollectionInsertBatchByIDPayload(v5)
		if err != nil {
			t.Fatalf("Decode legacy V5 MinLZ payload: %v", err)
		}
		if decodedV5.Collection != "docs" || len(decodedV5.Documents) != len(docs) {
			t.Fatalf("decoded V5 mismatch: col=%q count=%d", decodedV5.Collection, len(decodedV5.Documents))
		}
		for i := range docs {
			if !bytes.Equal(decodedV5.Documents[i].ID, docs[i].ID) || !bytes.Equal(decodedV5.Documents[i].Document, docs[i].Document) {
				t.Fatalf("doc %d mismatch after legacy V5 decode", i)
			}
		}

		// Verify corrupt / length-mismatch V4 Zstd payloads are rejected.
		badV4 := append([]byte(nil), comp...)
		binary.LittleEndian.PutUint32(badV4[2:6], uint32(len(raw)+1))
		if err := validateCollectionInsertBatchByIDPayload(badV4); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("V4 length mismatch err=%v want ErrCorrupt", err)
		}
		corruptV4 := append([]byte(nil), comp...)
		corruptV4[len(corruptV4)-1] ^= 0xff
		if err := validateCollectionInsertBatchByIDPayload(corruptV4); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("V4 corrupt frame err=%v want ErrCorrupt", err)
		}

		// Verify corrupt / length-mismatch V5 MinLZ payloads are rejected.
		badV5 := append([]byte(nil), v5...)
		binary.LittleEndian.PutUint32(badV5[2:6], uint32(len(raw)+1))
		if err := validateCollectionInsertBatchByIDPayload(badV5); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("V5 length mismatch err=%v want ErrCorrupt", err)
		}
		corruptV5 := append([]byte(nil), v5...)
		corruptV5[len(corruptV5)-1] ^= 0xff
		if err := validateCollectionInsertBatchByIDPayload(corruptV5); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("V5 corrupt frame err=%v want ErrCorrupt", err)
		}

		// Also verify buffer-reusing To variant matches identically (both
		// small-cap scratch path and large-cap direct-into-dst path).
		reuseBuf := make([]byte, 0, len(comp)+128)
		compTo, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(reuseBuf, "docs", docs)
		if err != nil {
			t.Fatalf("EncodeCompressedTo: %v", err)
		}
		if !bytes.Equal(compTo, comp) {
			t.Fatalf("EncodeCompressedTo output differs from EncodeCompressed")
		}
		if &compTo[0] != &reuseBuf[:1][0] {
			t.Fatalf("EncodeCompressedTo scratch path did not reuse caller dst backing array")
		}
		directBuf := make([]byte, 0, collectionBatchS2HeaderSize+len(raw)+64)
		compDirect, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(directBuf, "docs", docs)
		if err != nil {
			t.Fatalf("EncodeCompressedTo direct: %v", err)
		}
		if !bytes.Equal(compDirect, comp) {
			t.Fatalf("EncodeCompressedTo direct output differs from EncodeCompressed")
		}
		if &compDirect[0] != &directBuf[:1][0] {
			t.Fatalf("EncodeCompressedTo direct did not reuse caller dst backing array")
		}
	})

	t.Run("large-incompressible-batch-falls-back-to-v1", func(t *testing.T) {
		docs := make([]CollectionDocument, 32)
		for i := range docs {
			blob := make([]byte, 1024)
			if _, err := rand.Read(blob); err != nil {
				t.Fatalf("rand.Read: %v", err)
			}
			docs[i] = CollectionDocument{
				ID:       []byte(fmt.Sprintf("rnd-%04d", i)),
				Document: blob,
			}
		}
		raw, err := EncodeCollectionInsertBatchByIDPayload("blobs", docs)
		if err != nil {
			t.Fatalf("Encode raw: %v", err)
		}
		comp, err := EncodeCollectionInsertBatchByIDPayloadCompressed("blobs", docs)
		if err != nil {
			t.Fatalf("Encode compressed: %v", err)
		}
		if got := binary.LittleEndian.Uint16(comp[0:2]); got != collectionBatchPayloadVersionRaw {
			t.Fatalf("incompressible batch version=%d want %d", got, collectionBatchPayloadVersionRaw)
		}
		if !bytes.Equal(comp, raw) {
			t.Fatalf("expected incompressible fallback to emit exact raw V1 bytes")
		}
		directBuf := make([]byte, 0, collectionBatchS2HeaderSize+s2.MaxEncodedLen(len(raw))+64)
		compDirect, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(directBuf, "blobs", docs)
		if err != nil {
			t.Fatalf("EncodeCompressedTo direct incompressible: %v", err)
		}
		if !bytes.Equal(compDirect, raw) {
			t.Fatalf("expected direct incompressible fallback to emit exact raw V1 bytes")
		}
		if &compDirect[0] != &directBuf[:1][0] {
			t.Fatalf("EncodeCompressedTo direct incompressible did not reuse caller dst backing array")
		}
	})
}

func TestCollectionInsertBatchByIDPayloadS2RejectsCorruptAndMaliciousInputs(t *testing.T) {
	validRaw, err := EncodeCollectionInsertBatchByIDPayload("docs", []CollectionDocument{
		{ID: []byte("a"), Document: bytes.Repeat([]byte("x"), 128)},
	})
	if err != nil {
		t.Fatalf("Encode raw: %v", err)
	}
	validS2 := s2.Encode(nil, validRaw)
	makeV3 := func(rawLen uint32, body []byte) []byte {
		out := make([]byte, collectionBatchS2HeaderSize+len(body))
		binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionS2)
		binary.LittleEndian.PutUint32(out[2:6], rawLen)
		copy(out[collectionBatchS2HeaderSize:], body)
		return out
	}

	nestedInner := makeV3(uint32(len(validRaw)), validS2)
	nestedOuter := makeV3(uint32(len(nestedInner)), s2.Encode(nil, nestedInner))

	v2Inner := make([]byte, 32)
	binary.LittleEndian.PutUint16(v2Inner[0:2], 2)
	v2Wrapped := makeV3(uint32(len(v2Inner)), s2.Encode(nil, v2Inner))

	// Valid DecodedLen varint followed by an illegal S2 copy tag so Decode fails.
	var corruptS2 []byte
	corruptS2 = binary.AppendUvarint(corruptS2, uint64(len(validRaw)))
	corruptS2 = append(corruptS2, 0xff, 0xff, 0xff, 0xff)
	// Truncated S2 block so DecodedLen or Decode fails.
	truncatedS2 := validS2[:len(validS2)/2]

	cases := []struct {
		name    string
		payload []byte
		wantErr error
	}{
		{
			name:    "truncated-header",
			payload: []byte{3, 0, 10, 0},
			wantErr: ErrCorrupt,
		},
		{
			name:    "rawLen-below-minimum",
			payload: makeV3(9, s2.Encode(nil, make([]byte, 9))),
			wantErr: ErrCorrupt,
		},
		{
			name:    "rawLen-exceeds-cap",
			payload: makeV3(uint32(collectionBatchS2MaxDecodedBytes+1), validS2),
			wantErr: ErrRecordTooLarge,
		},
		{
			name:    "decodedLen-mismatch",
			payload: makeV3(uint32(len(validRaw)+1), validS2),
			wantErr: ErrCorrupt,
		},
		{
			name:    "truncated-s2-block",
			payload: makeV3(uint32(len(validRaw)), truncatedS2),
			wantErr: ErrCorrupt,
		},
		{
			name:    "corrupt-s2-block",
			payload: makeV3(uint32(len(validRaw)), corruptS2),
			wantErr: ErrCorrupt,
		},
		{
			name:    "nested-v3-in-v3",
			payload: nestedOuter,
			wantErr: ErrCorrupt,
		},
		{
			name:    "v2-in-v3",
			payload: v2Wrapped,
			wantErr: ErrCorrupt,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeCollectionInsertBatchByIDPayload(tc.payload); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Decode err=%v want %v", err, tc.wantErr)
			}
			if err := validateCollectionInsertBatchByIDPayload(tc.payload); !errors.Is(err, tc.wantErr) {
				t.Fatalf("validate err=%v want %v", err, tc.wantErr)
			}
		})
	}
}

func makeTestS2CommandStreamFrame(t *testing.T, lsn uint64) []byte {
	t.Helper()
	docs := make([]CollectionDocument, 256)
	for i := range docs {
		docs[i] = CollectionDocument{
			ID: []byte(fmt.Sprintf("doc-%04d-%06d", lsn, i)),
			Document: []byte(fmt.Sprintf(
				`{"_id":"doc-%04d-%06d","email":"u%06d@example.com","city":"San Francisco","active":true,"pad":"compressible-stream-scan-padding-0123456789abcdef"}`,
				lsn, i, i,
			)),
		}
	}
	payload, err := EncodeCollectionInsertBatchByIDPayloadCompressed("users", docs)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressed: %v", err)
	}
	if binary.LittleEndian.Uint16(payload[0:2]) != collectionBatchPayloadVersionZstd {
		t.Fatalf("expected V4 Zstd payload")
	}
	frame, err := EncodeCommandFrameV2(CommandEnvelope{
		LSN:             lsn,
		DurabilityClass: CommandDurabilityRelaxed,
		Kind:            CommandKindCollectionInsertBatchByID,
		Scope:           CommandScopeCollection,
		PayloadFormat:   PayloadFormatCollectionInsertBatchByIDV1,
		Payload:         payload,
	})
	if err != nil {
		t.Fatalf("EncodeCommandFrameV2: %v", err)
	}
	encoded := make([]byte, segmentHeaderSize+len(frame))
	binary.LittleEndian.PutUint32(encoded[:4], uint32(len(frame)))
	binary.LittleEndian.PutUint32(encoded[4:8], crc.Checksum(frame))
	copy(encoded[segmentHeaderSize:], frame)
	return encoded
}

func TestValidatedWALScanS2FrameZeroAllocs(t *testing.T) {
	encoded := makeTestS2CommandStreamFrame(t, 42)
	source := bytes.NewReader(encoded)
	r := &Reader{input: source, maxSegmentSize: normalizeMaxSegmentSize(0)}
	scan := func() {
		source.Reset(encoded)
		if lsn, err := r.ReadValidatedCommandFrameLSN(); err != nil || lsn != 42 {
			t.Fatalf("scan returned LSN=%d err=%v", lsn, err)
		}
	}
	// Warm up pools and reader scratch buffers.
	scan()
	if !commitlogRaceEnabled {
		if got := testing.AllocsPerRun(50, scan); got != 0 {
			t.Fatalf("steady-state allocations per validated S2 stream frame = %v, want 0", got)
		}
	}
}

func makeTestUncompressedV1CommandStreamFrame(t *testing.T, lsn uint64, docCount int) []byte {
	t.Helper()
	docs := make([]CollectionDocument, docCount)
	for i := range docs {
		docs[i] = CollectionDocument{
			ID: []byte(fmt.Sprintf("v1-%04d-%06d", lsn, i)),
			Document: []byte(fmt.Sprintf(
				`{"_id":"v1-%04d-%06d","email":"v1-%06d@example.com","city":"Austin","active":true,"pad":"uncompressed-v1-parallel-batch-padding-0123456789abcdef"}`,
				lsn, i, i,
			)),
		}
	}
	payload, err := EncodeCollectionInsertBatchByIDPayload("users", docs)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
	}
	if binary.LittleEndian.Uint16(payload[0:2]) != collectionBatchPayloadVersionRaw {
		t.Fatalf("expected V1 raw payload")
	}
	frame, err := EncodeCommandFrameV2(CommandEnvelope{
		LSN:             lsn,
		DurabilityClass: CommandDurabilityRelaxed,
		Kind:            CommandKindCollectionInsertBatchByID,
		Scope:           CommandScopeCollection,
		PayloadFormat:   PayloadFormatCollectionInsertBatchByIDV1,
		Payload:         payload,
	})
	if err != nil {
		t.Fatalf("EncodeCommandFrameV2: %v", err)
	}
	encoded := make([]byte, segmentHeaderSize+len(frame))
	binary.LittleEndian.PutUint32(encoded[:4], uint32(len(frame)))
	binary.LittleEndian.PutUint32(encoded[4:8], crc.Checksum(frame))
	copy(encoded[segmentHeaderSize:], frame)
	return encoded
}

func TestScanValidatedCommandFrameLSNsParallelStream(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(2)
	t.Cleanup(func() { runtime.GOMAXPROCS(prevProcs) })

	t.Run("normal-24-s2-frames", func(t *testing.T) {
		var stream bytes.Buffer
		wantOffsets := make([]int64, 0, 24)
		var firstBatchBytes int
		for i := uint64(1); i <= 24; i++ {
			docs := make([]CollectionDocument, 2500)
			for j := range docs {
				docs[j] = CollectionDocument{
					ID: []byte(fmt.Sprintf("doc-%04d-%06d", i, j)),
					Document: []byte(fmt.Sprintf(
						`{"_id":"doc-%04d-%06d","email":"u%06d-%04d@example.com","city":"San Francisco","seq":%d,"salt":"%08x-%08x","pad":"compressible-stream-scan-padding-0123456789abcdef"}`,
						i, j, j, i, i*1000+uint64(j), uint32(i*2654435761^uint64(j)*2246822519), uint32(uint64(j)*3266489917^i*668265263),
					)),
				}
			}
			payload, err := EncodeCollectionInsertBatchByIDPayloadCompressed("users", docs)
			if err != nil {
				t.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressed: %v", err)
			}
			if binary.LittleEndian.Uint16(payload[0:2]) != collectionBatchPayloadVersionZstd {
				t.Fatalf("expected V4 Zstd payload")
			}
			frame, err := EncodeCommandFrameV2(CommandEnvelope{
				LSN:             i,
				DurabilityClass: CommandDurabilityRelaxed,
				Kind:            CommandKindCollectionInsertBatchByID,
				Scope:           CommandScopeCollection,
				PayloadFormat:   PayloadFormatCollectionInsertBatchByIDV1,
				Payload:         payload,
			})
			if err != nil {
				t.Fatalf("EncodeCommandFrameV2: %v", err)
			}
			rec := make([]byte, segmentHeaderSize+len(frame))
			binary.LittleEndian.PutUint32(rec[:4], uint32(len(frame)))
			binary.LittleEndian.PutUint32(rec[4:8], crc.Checksum(frame))
			copy(rec[segmentHeaderSize:], frame)
			if i <= 2 {
				firstBatchBytes += len(frame)
			}
			stream.Write(rec)
			wantOffsets = append(wantOffsets, int64(stream.Len()))
		}
		if firstBatchBytes < 64<<10 {
			t.Fatalf("expected 2-frame S2 batch >= 64 KiB to trigger parallel validation, got %d", firstBatchBytes)
		}
		data := stream.Bytes()

		r := &Reader{input: bytes.NewReader(data), maxSegmentSize: normalizeMaxSegmentSize(0)}
		var gotLSNs []uint64
		var gotOffsets []int64
		err := r.ScanValidatedCommandFrameLSNs(8, func(lsn uint64, endOffset int64) error {
			gotLSNs = append(gotLSNs, lsn)
			gotOffsets = append(gotOffsets, endOffset)
			return nil
		})
		if !errors.Is(err, io.EOF) {
			t.Fatalf("ScanValidatedCommandFrameLSNs err=%v want io.EOF", err)
		}
		if len(gotLSNs) != 24 {
			t.Fatalf("got %d frames want 24", len(gotLSNs))
		}
		for i := 0; i < 24; i++ {
			if gotLSNs[i] != uint64(i+1) || gotOffsets[i] != wantOffsets[i] {
				t.Fatalf("frame %d: got=(lsn=%d,off=%d) want=(lsn=%d,off=%d)", i, gotLSNs[i], gotOffsets[i], i+1, wantOffsets[i])
			}
		}
	})

	t.Run("uncompressed-v1-parallel-batch", func(t *testing.T) {
		var stream bytes.Buffer
		wantOffsets := make([]int64, 0, 4)
		var firstTwoBytes int
		for i := uint64(1); i <= 4; i++ {
			rec := makeTestUncompressedV1CommandStreamFrame(t, i, 256)
			if i <= 2 {
				firstTwoBytes += len(rec) - segmentHeaderSize
			}
			stream.Write(rec)
			wantOffsets = append(wantOffsets, int64(stream.Len()))
		}
		if firstTwoBytes < 64<<10 {
			t.Fatalf("expected 2-frame V1 batch >= 64 KiB to exercise parallel workers, got %d", firstTwoBytes)
		}

		r := &Reader{input: bytes.NewReader(stream.Bytes()), maxSegmentSize: normalizeMaxSegmentSize(0)}
		var gotLSNs []uint64
		var gotOffsets []int64
		err := r.ScanValidatedCommandFrameLSNs(4, func(lsn uint64, endOffset int64) error {
			gotLSNs = append(gotLSNs, lsn)
			gotOffsets = append(gotOffsets, endOffset)
			return nil
		})
		if !errors.Is(err, io.EOF) {
			t.Fatalf("ScanValidatedCommandFrameLSNs err=%v want io.EOF", err)
		}
		if len(gotLSNs) != 4 {
			t.Fatalf("got %d frames want 4", len(gotLSNs))
		}
		for i := 0; i < 4; i++ {
			if gotLSNs[i] != uint64(i+1) || gotOffsets[i] != wantOffsets[i] {
				t.Fatalf("frame %d: got=(lsn=%d,off=%d) want=(lsn=%d,off=%d)", i, gotLSNs[i], gotOffsets[i], i+1, wantOffsets[i])
			}
		}
	})

	t.Run("corrupt-frame-in-middle-of-batch", func(t *testing.T) {
		var stream bytes.Buffer
		for i := uint64(1); i <= 16; i++ {
			rec := makeTestS2CommandStreamFrame(t, i)
			if i == 6 {
				// Flip a byte inside the payload so CRC fails.
				rec[len(rec)-1] ^= 0xff
			}
			stream.Write(rec)
		}
		r := &Reader{input: bytes.NewReader(stream.Bytes()), maxSegmentSize: normalizeMaxSegmentSize(0)}
		var gotLSNs []uint64
		err := r.ScanValidatedCommandFrameLSNs(8, func(lsn uint64, _ int64) error {
			gotLSNs = append(gotLSNs, lsn)
			return nil
		})
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err=%v want ErrCorrupt", err)
		}
		if len(gotLSNs) != 5 {
			t.Fatalf("delivered %d frames before corrupt frame 6, want 5: %v", len(gotLSNs), gotLSNs)
		}
		for i, lsn := range gotLSNs {
			if lsn != uint64(i+1) {
				t.Fatalf("gotLSNs[%d]=%d want %d", i, lsn, i+1)
			}
		}
	})

	t.Run("terminal-tail-after-valid-frames", func(t *testing.T) {
		var stream bytes.Buffer
		for i := uint64(1); i <= 10; i++ {
			stream.Write(makeTestS2CommandStreamFrame(t, i))
		}
		partial := makeTestS2CommandStreamFrame(t, 11)
		stream.Write(partial[:len(partial)/2])

		r := &Reader{input: bytes.NewReader(stream.Bytes()), maxSegmentSize: normalizeMaxSegmentSize(0)}
		var gotLSNs []uint64
		err := r.ScanValidatedCommandFrameLSNs(8, func(lsn uint64, _ int64) error {
			gotLSNs = append(gotLSNs, lsn)
			return nil
		})
		if !errors.Is(err, ErrCommandWALTerminalTail) {
			t.Fatalf("err=%v want ErrCommandWALTerminalTail", err)
		}
		if len(gotLSNs) != 10 {
			t.Fatalf("delivered %d valid prefix frames want 10", len(gotLSNs))
		}
	})

	t.Run("mixed-valid-and-legacy-payload", func(t *testing.T) {
		var stream bytes.Buffer
		stream.Write(makeTestS2CommandStreamFrame(t, 1))
		// Append a legacy v1 batch payload record (starts with version byte 1, not command magic).
		legacy := make([]byte, batchHeaderSize+16)
		legacy[0] = 1
		legacyRec := make([]byte, segmentHeaderSize+len(legacy))
		binary.LittleEndian.PutUint32(legacyRec[:4], uint32(len(legacy)))
		binary.LittleEndian.PutUint32(legacyRec[4:8], crc.Checksum(legacy))
		copy(legacyRec[segmentHeaderSize:], legacy)
		stream.Write(legacyRec)

		r := &Reader{input: bytes.NewReader(stream.Bytes()), maxSegmentSize: normalizeMaxSegmentSize(0)}
		var gotLSNs []uint64
		err := r.ScanValidatedCommandFrameLSNs(8, func(lsn uint64, _ int64) error {
			gotLSNs = append(gotLSNs, lsn)
			return nil
		})
		if !errors.Is(err, ErrCommandWALLegacyPayload) {
			t.Fatalf("err=%v want ErrCommandWALLegacyPayload", err)
		}
		if len(gotLSNs) != 1 || gotLSNs[0] != 1 {
			t.Fatalf("delivered %v want [1]", gotLSNs)
		}
	})
}

func TestCollectionInsertBatchByIDCompressionWorkspaceBytes(t *testing.T) {
	if got := CollectionInsertBatchByIDCompressionWorkspaceBytes(1, 32<<10); got != 0 {
		t.Fatalf("single-doc workspace=%d want 0", got)
	}
	if got := CollectionInsertBatchByIDCompressionWorkspaceBytes(10, collectionBatchS2MinBytes-1); got != 0 {
		t.Fatalf("below-min workspace=%d want 0", got)
	}
	if got := CollectionInsertBatchByIDCompressionWorkspaceBytes(10, collectionBatchS2MaxDecodedBytes+1); got != 0 {
		t.Fatalf("above-max workspace=%d want 0", got)
	}
	const raw = uint64(64 << 10)
	want := raw + uint64(s2.MaxEncodedLen(int(raw)))
	if got := CollectionInsertBatchByIDCompressionWorkspaceBytes(10, raw); got != want {
		t.Fatalf("eligible workspace=%d want %d", got, want)
	}
}

func TestCollectionInsertBatchByIDCompressedAbove64MiB(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 66 MiB batch compression test in -short mode")
	}
	// Collection.IngestFiles defaults to TargetBatchBytes=64 MiB; with per-doc
	// framing headers (~8 bytes/doc), the canonical version-1 raw payload is
	// ~65-68 MiB and must still compress with Zstd instead of falling back to
	// uncompressed raw payloads.
	const docSize = 4096
	const docCount = (66 << 20) / docSize
	docBody := bytes.Repeat([]byte(`{"kind":"commit","collection":"app.bsky.feed.post","text":"hello world"}`), docSize/72+1)[:docSize]
	docs := make([]CollectionDocument, docCount)
	for i := range docs {
		docs[i] = CollectionDocument{
			ID:       []byte(fmt.Sprintf("doc-%08d", i)),
			Document: docBody,
		}
	}
	encoded, err := EncodeCollectionInsertBatchByIDPayloadCompressed("bluesky", docs)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressed: %v", err)
	}
	if got := binary.LittleEndian.Uint16(encoded[:2]); got != collectionBatchPayloadVersionZstd {
		t.Fatalf("payload version=%d want %d (Zstd)", got, collectionBatchPayloadVersionZstd)
	}
	if len(encoded) >= (66<<20)/4 {
		t.Fatalf("expected strong Zstd compression for 66 MiB batch, got %d bytes", len(encoded))
	}
	decoded, err := DecodeCollectionInsertBatchByIDPayload(encoded)
	if err != nil {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload: %v", err)
	}
	if decoded.Collection != "bluesky" || len(decoded.Documents) != docCount {
		t.Fatalf("decoded col=%q docs=%d want bluesky/%d", decoded.Collection, len(decoded.Documents), docCount)
	}

	// Verify on-disk Command WAL persistence and reopen recovery scan for >64 MiB batches.
	walPath := filepath.Join(t.TempDir(), "commit-l0-000001.log")
	w, err := NewWriter(walPath)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.AppendCommand(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		LSN:             1,
		DurabilityClass: CommandDurabilityDurable,
		Kind:            CommandKindCollectionInsertBatchByID,
		Scope:           CommandScopeCollection,
		PayloadFormat:   PayloadFormatCollectionInsertBatchByIDV1,
		Payload:         encoded,
	}); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommand: %v", err)
	}
	if err := w.Sync(); err != nil {
		_ = w.Close()
		t.Fatalf("Sync: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	replayed, err := ScanCommandFrameSegments([]string{walPath}, Options{})
	if err != nil {
		t.Fatalf("ScanCommandFrameSegments: %v", err)
	}
	if len(replayed) != 1 || replayed[0].LSN != 1 {
		t.Fatalf("replayed envelopes=%d want 1 with LSN=1", len(replayed))
	}
	replayedBatch, err := DecodeCollectionInsertBatchByIDPayload(replayed[0].Payload)
	if err != nil {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload(replayed): %v", err)
	}
	if replayedBatch.Collection != "bluesky" || len(replayedBatch.Documents) != docCount {
		t.Fatalf("replayed col=%q docs=%d want bluesky/%d", replayedBatch.Collection, len(replayedBatch.Documents), docCount)
	}
}

func TestCollectionBatchZstdEncPoolBoundedWindow(t *testing.T) {
	rawEnc := collectionBatchZstdEncPool.New()
	if rawEnc == nil {
		t.Fatalf("collectionBatchZstdEncPool.New() returned nil")
	}
	docs := make([]CollectionDocument, 512)
	for i := range docs {
		docs[i] = CollectionDocument{
			ID:       []byte(fmt.Sprintf("z-%06d", i)),
			Document: bytes.Repeat([]byte(fmt.Sprintf(`{"id":%d,"svc":"api-gateway","duration_ms":12.35}`, i)), 16),
		}
	}
	raw, err := EncodeCollectionInsertBatchByIDPayload("events", docs)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
	}
	comp := encodeCollectionInsertBatchZstdTo(nil, raw, len(raw))
	if got := binary.LittleEndian.Uint16(comp[:2]); got != collectionBatchPayloadVersionZstd {
		t.Fatalf("version=%d want %d", got, collectionBatchPayloadVersionZstd)
	}
	if len(comp)*2 >= len(raw) {
		t.Fatalf("expected strong bounded-window Zstd compression: raw=%d comp=%d", len(raw), len(comp))
	}
	decoded, err := DecodeCollectionInsertBatchByIDPayload(comp)
	if err != nil {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload: %v", err)
	}
	if decoded.Collection != "events" || len(decoded.Documents) != len(docs) {
		t.Fatalf("decoded col=%q docs=%d want events/%d", decoded.Collection, len(decoded.Documents), len(docs))
	}
	for i := range docs {
		if !bytes.Equal(decoded.Documents[i].ID, docs[i].ID) || !bytes.Equal(decoded.Documents[i].Document, docs[i].Document) {
			t.Fatalf("doc %d mismatch after bounded-window Zstd round-trip", i)
		}
	}
}

func makeMinLZTestV5Payload(rawLen uint32, body []byte) []byte {
	out := make([]byte, collectionBatchS2HeaderSize+len(body))
	binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionMinLZ)
	binary.LittleEndian.PutUint32(out[2:6], rawLen)
	copy(out[collectionBatchS2HeaderSize:], body)
	return out
}

func TestCollectionInsertBatchByIDPayloadMinLZRejectsCorruptAndMaliciousInputs(t *testing.T) {
	docs := make([]CollectionDocument, 64)
	for i := range docs {
		docs[i] = CollectionDocument{
			ID:       []byte(fmt.Sprintf("mlz-%04d", i)),
			Document: bytes.Repeat([]byte(fmt.Sprintf(`{"k":%d,"pad":"0123456789abcdef"}`, i)), 12),
		}
	}
	validRaw, err := EncodeCollectionInsertBatchByIDPayload("docs", docs)
	if err != nil {
		t.Fatalf("Encode raw: %v", err)
	}
	validMinLZ, err := minlz.Encode(nil, validRaw, collectionBatchMinLZLevel)
	if err != nil {
		t.Fatalf("minlz.Encode: %v", err)
	}
	validS2 := s2.Encode(nil, validRaw)
	minlzBelowMin, err := minlz.Encode(nil, make([]byte, 9), minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode(9): %v", err)
	}

	nestedInner := makeMinLZTestV5Payload(uint32(len(validRaw)), validMinLZ)
	nestedInnerEnc, err := minlz.Encode(nil, nestedInner, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode nested: %v", err)
	}
	nestedOuter := makeMinLZTestV5Payload(uint32(len(nestedInner)), nestedInnerEnc)

	v2Inner := make([]byte, 32)
	binary.LittleEndian.PutUint16(v2Inner[0:2], 2)
	v2InnerEnc, err := minlz.Encode(nil, v2Inner, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode v2: %v", err)
	}
	v2Wrapped := makeMinLZTestV5Payload(uint32(len(v2Inner)), v2InnerEnc)

	v4Inner := encodeCollectionInsertBatchZstdTo(nil, validRaw, len(validRaw))
	v4InnerEnc, err := minlz.Encode(nil, v4Inner, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode v4: %v", err)
	}
	v4Wrapped := makeMinLZTestV5Payload(uint32(len(v4Inner)), v4InnerEnc)

	truncatedMinLZ := validMinLZ[:len(validMinLZ)/2]
	corruptMinLZ := append([]byte(nil), validMinLZ...)
	corruptMinLZ[len(corruptMinLZ)-1] ^= 0xff

	cases := []struct {
		name    string
		payload []byte
		wantErr error
	}{
		{
			name:    "truncated-header",
			payload: []byte{5, 0, 10, 0},
			wantErr: ErrCorrupt,
		},
		{
			name:    "empty-body",
			payload: makeMinLZTestV5Payload(uint32(len(validRaw)), nil),
			wantErr: ErrCorrupt,
		},
		{
			name:    "rawLen-below-minimum",
			payload: makeMinLZTestV5Payload(9, minlzBelowMin),
			wantErr: ErrCorrupt,
		},
		{
			name:    "rawLen-exceeds-cap",
			payload: makeMinLZTestV5Payload(uint32(collectionBatchS2MaxDecodedBytes+1), validMinLZ),
			wantErr: ErrRecordTooLarge,
		},
		{
			name:    "rawLen-exceeds-minlz-max-block",
			payload: makeMinLZTestV5Payload(uint32(minlz.MaxBlockSize+1), validMinLZ),
			wantErr: ErrCorrupt,
		},
		{
			name:    "non-minlz-s2-body-rejected",
			payload: makeMinLZTestV5Payload(uint32(len(validRaw)), validS2),
			wantErr: ErrCorrupt,
		},
		{
			name:    "decodedLen-mismatch",
			payload: makeMinLZTestV5Payload(uint32(len(validRaw)+1), validMinLZ),
			wantErr: ErrCorrupt,
		},
		{
			name:    "truncated-minlz-block",
			payload: makeMinLZTestV5Payload(uint32(len(validRaw)), truncatedMinLZ),
			wantErr: ErrCorrupt,
		},
		{
			name:    "corrupt-minlz-block",
			payload: makeMinLZTestV5Payload(uint32(len(validRaw)), corruptMinLZ),
			wantErr: ErrCorrupt,
		},
		{
			name:    "nested-v5-in-v5",
			payload: nestedOuter,
			wantErr: ErrCorrupt,
		},
		{
			name:    "v2-in-v5",
			payload: v2Wrapped,
			wantErr: ErrCorrupt,
		},
		{
			name:    "v4-in-v5",
			payload: v4Wrapped,
			wantErr: ErrCorrupt,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeCollectionInsertBatchByIDPayload(tc.payload); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Decode err=%v want %v", err, tc.wantErr)
			}
			if err := validateCollectionInsertBatchByIDPayload(tc.payload); !errors.Is(err, tc.wantErr) {
				t.Fatalf("validate err=%v want %v", err, tc.wantErr)
			}
		})
	}

	// Pre-allocation safety: malformed v5 headers claiming huge rawLen must fail
	// before allocating scratch buffers.
	if !commitlogRaceEnabled {
		hugeClaimBadBody := makeMinLZTestV5Payload(uint32(minlz.MaxBlockSize), validMinLZ)
		if allocs := testing.AllocsPerRun(50, func() {
			if err := validateCollectionInsertBatchByIDPayload(hugeClaimBadBody); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("hugeClaimBadBody err=%v want ErrCorrupt", err)
			}
		}); allocs != 0 {
			t.Fatalf("pre-allocation guard allocated %v times on mismatched rawLen=8MiB", allocs)
		}
		aboveMaxBlock := makeMinLZTestV5Payload(uint32(minlz.MaxBlockSize+1), validMinLZ)
		if allocs := testing.AllocsPerRun(50, func() {
			if err := validateCollectionInsertBatchByIDPayload(aboveMaxBlock); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("aboveMaxBlock err=%v want ErrCorrupt", err)
			}
		}); allocs != 0 {
			t.Fatalf("pre-allocation guard allocated %v times on rawLen > minlz.MaxBlockSize", allocs)
		}
	}
}

func makeMinLZBenchBSON2500Docs(b *testing.B) []CollectionDocument {
	b.Helper()
	type benchOrderDoc struct {
		ID        string   `bson:"_id"`
		TenantID  string   `bson:"tenant_id"`
		UserID    string   `bson:"user_id"`
		Email     string   `bson:"email"`
		Region    string   `bson:"region"`
		Status    string   `bson:"status"`
		Currency  string   `bson:"currency"`
		Amount    int64    `bson:"amount"`
		CreatedAt int64    `bson:"created_at"`
		Active    bool     `bson:"active"`
		Tags      []string `bson:"tags"`
		Note      string   `bson:"note"`
	}
	regions := []string{"us-west-2", "us-east-1", "eu-central-1", "ap-northeast-1"}
	statuses := []string{"pending", "confirmed", "shipped", "delivered"}
	docs := make([]CollectionDocument, 2500)
	for i := range docs {
		id := fmt.Sprintf("ord-%012d", i)
		rec := benchOrderDoc{
			ID:        id,
			TenantID:  fmt.Sprintf("tenant-%03d", i%64),
			UserID:    fmt.Sprintf("usr-%08d", i%50000),
			Email:     fmt.Sprintf("customer-%06d@example.com", i),
			Region:    regions[i%len(regions)],
			Status:    statuses[i%len(statuses)],
			Currency:  "USD",
			Amount:    int64(1000 + (i*37)%99000),
			CreatedAt: 1730000000000 + int64(i)*125,
			Active:    i%7 != 0,
			Tags:      []string{"ecommerce", "v2", regions[i%len(regions)]},
			Note:      fmt.Sprintf("Order batch payload #%06d for realistic BSON WAL compression benchmark", i),
		}
		rawDoc, err := bson.Marshal(rec)
		if err != nil {
			b.Fatalf("bson.Marshal: %v", err)
		}
		docs[i] = CollectionDocument{
			ID:       []byte(id),
			Document: rawDoc,
		}
	}
	return docs
}

func BenchmarkEncodeCollectionInsertBatchByIDPayloadCompressedTo_BSON2500(b *testing.B) {
	docs := makeMinLZBenchBSON2500Docs(b)
	raw, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
	if err != nil {
		b.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
	}
	rawLen := len(raw)

	b.Run("v4_zstd_speed_fastest", func(b *testing.B) {
		dst := make([]byte, 0, collectionBatchS2HeaderSize+rawLen+64)
		out := encodeCollectionInsertBatchZstdTo(dst[:0], raw, rawLen)
		if binary.LittleEndian.Uint16(out[0:2]) != collectionBatchPayloadVersionZstd {
			b.Fatalf("want v4, got %d", binary.LittleEndian.Uint16(out[0:2]))
		}
		compLen := len(out)
		b.SetBytes(int64(rawLen))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out = encodeCollectionInsertBatchZstdTo(dst[:0], raw, rawLen)
		}
		b.ReportMetric(float64(compLen)/float64(rawLen), "ratio")
		b.ReportMetric(float64(compLen), "comp-bytes")
	})

	b.Run("v5_minlz_level_fastest_simd", func(b *testing.B) {
		dst := make([]byte, 0, collectionBatchS2HeaderSize+minlz.MaxEncodedLen(rawLen)+64)
		out := encodeCollectionInsertBatchMinLZTo(dst[:0], raw, rawLen, minlz.LevelFastestSIMD)
		if binary.LittleEndian.Uint16(out[0:2]) != collectionBatchPayloadVersionMinLZ {
			b.Fatalf("want v5, got %d", binary.LittleEndian.Uint16(out[0:2]))
		}
		compLen := len(out)
		b.SetBytes(int64(rawLen))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out = encodeCollectionInsertBatchMinLZTo(dst[:0], raw, rawLen, minlz.LevelFastestSIMD)
		}
		b.ReportMetric(float64(compLen)/float64(rawLen), "ratio")
		b.ReportMetric(float64(compLen), "comp-bytes")
	})

	b.Run("v5_minlz_level_fastest", func(b *testing.B) {
		dst := make([]byte, 0, collectionBatchS2HeaderSize+minlz.MaxEncodedLen(rawLen)+64)
		out := encodeCollectionInsertBatchMinLZTo(dst[:0], raw, rawLen, minlz.LevelFastest)
		if binary.LittleEndian.Uint16(out[0:2]) != collectionBatchPayloadVersionMinLZ {
			b.Fatalf("want v5, got %d", binary.LittleEndian.Uint16(out[0:2]))
		}
		compLen := len(out)
		b.SetBytes(int64(rawLen))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out = encodeCollectionInsertBatchMinLZTo(dst[:0], raw, rawLen, minlz.LevelFastest)
		}
		b.ReportMetric(float64(compLen)/float64(rawLen), "ratio")
		b.ReportMetric(float64(compLen), "comp-bytes")
	})

	b.Run("public_EncodeCollectionInsertBatchByIDPayloadCompressedTo", func(b *testing.B) {
		dst := make([]byte, 0, collectionBatchS2HeaderSize+minlz.MaxEncodedLen(rawLen)+64)
		out, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(dst[:0], "orders", docs)
		if err != nil {
			b.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressedTo: %v", err)
		}
		compLen := len(out)
		b.SetBytes(int64(rawLen))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err = EncodeCollectionInsertBatchByIDPayloadCompressedTo(dst[:0], "orders", docs)
			if err != nil {
				b.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressedTo: %v", err)
			}
		}
		b.ReportMetric(float64(compLen)/float64(rawLen), "ratio")
		b.ReportMetric(float64(compLen), "comp-bytes")
	})
}
