package valuelog

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
)

func TestInspectCOWRecordInto_SingleReadAtAndCache(t *testing.T) {
	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(dir, "value-l0-000001.log")
	w, err := NewWriter(segPath, fileID)
	if err != nil {
		t.Fatal(err)
	}
	w.SetBlockCompression(BlockCodecLZ4, true)

	const k = 16
	records := make([]Record, k)
	want := make([][]byte, k)
	for i := 0; i < k; i++ {
		val := bytes.Repeat([]byte(fmt.Sprintf("val-%02d-", i)), 64)
		want[i] = val
		records[i] = Record{RID: uint64(i + 1), Value: val}
	}
	ptrs, err := w.AppendFrame(0, nil, records)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Disable sealed mmap so reads exercise the unmapped ReadAt path.
	oldSealed := MaxMappedSealedSegments
	MaxMappedSealedSegments = 0
	t.Cleanup(func() { MaxMappedSealedSegments = oldSealed })

	m, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()
	m.SetGroupedFrameCacheEntries(64)
	m.SetGroupedFrameCacheMaxBytes(4 << 20)

	f := m.files[fileID]
	if f == nil {
		t.Fatal("missing registered value-log file")
	}

	limits := COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}
	scratch := make([]byte, 64<<10)
	beforeFallback := f.mmapReadFallbackReadAt.Load()

	shape, buffered, fromMmap, err := f.InspectCOWRecordInto(ptrs[3], limits, scratch)
	if err != nil {
		t.Fatalf("InspectCOWRecordInto: %v", err)
	}
	if fromMmap {
		t.Fatal("expected unmapped buffered read, got fromMmap=true")
	}
	if buffered == nil || uint64(len(buffered)) != shape.RecordBytes {
		t.Fatalf("expected full buffered record len=%d, got len=%d", shape.RecordBytes, len(buffered))
	}
	if gotFallback := f.mmapReadFallbackReadAt.Load() - beforeFallback; gotFallback != 1 {
		t.Fatalf("expected 1 fallback ReadAt from InspectCOWRecordInto, got %d", gotFallback)
	}

	rawScratch := make([]byte, shape.RawBytes)
	outScratch := make([]byte, shape.ValueBytes)
	dec, err := NewCOWBlockDecoder(shape.Codec, shape.RawBytes, shape.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatalf("NewCOWBlockDecoder: %v", err)
	}
	defer dec.Close()
	decode := dec.Decode
	got, err := f.ReadCOWRecordFromInputAndCache(ptrs[3], shape, buffered, fromMmap, scratch, rawScratch, outScratch, decode)
	if err != nil {
		t.Fatalf("ReadCOWRecordFromInputAndCache: %v", err)
	}
	if !bytes.Equal(got, want[3]) {
		t.Fatalf("decoded value mismatch: got %d bytes want %d bytes", len(got), len(want[3]))
	}
	// Crucial: ReadCOWRecordFromInputAndCache must NOT issue a second fallback ReadAt.
	if gotFallback := f.mmapReadFallbackReadAt.Load() - beforeFallback; gotFallback != 1 {
		t.Fatalf("expected total 1 fallback ReadAt across inspect+decode, got %d", gotFallback)
	}
	// Verify the decoded grouped frame was admitted into groupedFrameCache
	// (confirming buffered offsets were not clobbered by decode).
	for i := 0; i < k; i++ {
		cached, hit := f.CopyVerifiedCOWGroupedValueCached(ptrs[i], limits, nil, nil, false, false)
		if !hit || !bytes.Equal(cached, want[i]) {
			t.Fatalf("groupedFrameCache miss/mismatch for subIdx=%d: hit=%t len=%d want=%d", i, hit, len(cached), len(want[i]))
		}
	}

	// Verify AppendCOWRecordFromInputAndCache also matches and preserves offsets.
	shape2, buf2, fromMmap2, err := f.InspectCOWRecordInto(ptrs[7], limits, scratch)
	if err != nil {
		t.Fatalf("InspectCOWRecordInto(7): %v", err)
	}
	appended, err := f.AppendCOWRecordFromInputAndCache(ptrs[7], shape2, buf2, fromMmap2, scratch, rawScratch, nil, decode)
	if err != nil || !bytes.Equal(appended, want[7]) {
		t.Fatalf("AppendCOWRecordFromInputAndCache: err=%v len=%d want=%d", err, len(appended), len(want[7]))
	}
}

func BenchmarkCOWUnmappedInspectAndDecode(b *testing.B) {
	dir := b.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		b.Fatal(err)
	}
	segPath := filepath.Join(dir, "value-l0-000001.log")
	w, err := NewWriter(segPath, fileID)
	if err != nil {
		b.Fatal(err)
	}
	w.SetBlockCompression(BlockCodecLZ4, true)

	const k = 64
	records := make([]Record, k)
	for i := 0; i < k; i++ {
		records[i] = Record{RID: uint64(i + 1), Value: bytes.Repeat([]byte(fmt.Sprintf("doc-%03d-", i)), 64)}
	}
	ptrs, err := w.AppendFrame(0, nil, records)
	if err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}

	oldSealed := MaxMappedSealedSegments
	MaxMappedSealedSegments = 0
	b.Cleanup(func() { MaxMappedSealedSegments = oldSealed })

	m, err := NewManager(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = m.Close() }()
	f := m.files[fileID]
	limits := COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}
	scratch := make([]byte, 64<<10)
	rawScratch := make([]byte, 64<<10)
	outScratch := make([]byte, 4<<10)
	ptr := ptrs[5]
	dec, err := NewCOWBlockDecoder(BlockCodecLZ4, 64<<10, 64<<10, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		b.Fatal(err)
	}
	defer dec.Close()
	decode := dec.Decode

	b.Run("SingleReadAtInto", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			shape, buf, fromMmap, err := f.InspectCOWRecordInto(ptr, limits, scratch)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := f.ReadCOWRecordFromInputAndCache(ptr, shape, buf, fromMmap, scratch, rawScratch, outScratch, decode); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("TwoStepInspectAndRead", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			shape, err := f.InspectCOWRecord(ptr, limits)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := f.ReadCOWRecordAndCache(ptr, shape, scratch, rawScratch, outScratch, decode); err != nil {
				b.Fatal(err)
			}
		}
	})
}
