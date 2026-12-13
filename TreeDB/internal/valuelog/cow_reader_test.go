package valuelog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/page"
	templ "github.com/snissn/gomap/TreeDB/template"
)

var cowTestLimits = COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}

func cowTestFrame(dictID uint64, codec BlockCodec, values [][]byte, compressed []byte) []byte {
	k := len(values)
	p := FrameHeaderSize + k*8 + (k+1)*4
	n := 0
	for _, v := range values {
		n += len(v)
	}
	var payload []byte
	if compressed != nil {
		payload = compressed
	} else {
		payload = make([]byte, n)
		at := 0
		for _, v := range values {
			at += copy(payload[at:], v)
		}
	}
	body := make([]byte, p+len(payload))
	body[0], body[2] = FrameVersion, byte(k)
	if compressed != nil {
		body[1], body[3] = FrameFlagCompressed, byte(codec)
	}
	binary.LittleEndian.PutUint64(body[4:12], dictID)
	pos := 0
	for i, v := range values {
		binary.LittleEndian.PutUint64(body[FrameHeaderSize+i*8:], uint64(i+1))
		binary.LittleEndian.PutUint32(body[FrameHeaderSize+k*8+i*4:], uint32(pos))
		pos += len(v)
	}
	binary.LittleEndian.PutUint32(body[p-4:], uint32(pos))
	copy(body[p:], payload)
	return body
}

func cowTestRecord(t testing.TB, body []byte, grouped bool, sub uint8) (*os.File, page.ValuePtr, []byte) {
	t.Helper()
	record := make([]byte, HeaderSize+len(body))
	record[4] = Version
	if grouped {
		record[5] = recordFlagGrouped
	} else {
		binary.LittleEndian.PutUint64(record[8:16], 1)
	}
	binary.LittleEndian.PutUint32(record[16:20], uint32(len(body)))
	copy(record[HeaderSize:], body)
	binary.LittleEndian.PutUint32(record[:4], crc.ChecksumParts(record[4:HeaderSize], body))
	f, err := os.OpenFile(filepath.Join(t.TempDir(), "record.log"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if _, err := f.WriteAt(record, 0); err != nil {
		t.Fatal(err)
	}
	length := uint32(headerWithoutCRC + len(body))
	if grouped {
		length = page.ValuePtrMarkGrouped(length, sub)
	}
	return f, page.ValuePtr{Offset: 4, Length: length, FileID: page.ValueLogFileID(1)}, record
}

func cowTestRead(t *testing.T, f *os.File, ptr page.ValuePtr, shape COWRecordShape, decode COWDecodeFunc) []byte {
	t.Helper()
	out, err := ReadCOWRecord(f, ptr, shape, true, make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes), make([]byte, shape.ValueBytes), decode)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestCOWRecordRawAndGroupedNoAllocation(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		t.Run(map[bool]string{false: "raw", true: "grouped"}[grouped], func(t *testing.T) {
			want := []byte("second")
			body := want
			var sub uint8
			if grouped {
				body = cowTestFrame(73, BlockCodecNone, [][]byte{[]byte("first"), want, {}}, nil)
				sub = 1
			}
			f, ptr, _ := cowTestRecord(t, body, grouped, sub)
			shape, err := InspectCOWRecord(f, ptr, cowTestLimits)
			if err != nil {
				t.Fatal(err)
			}
			if shape.ValueBytes != uint64(len(want)) || shape.Compressed {
				t.Fatalf("shape=%+v", shape)
			}
			if !bytes.Equal(cowTestRead(t, f, ptr, shape, nil), want) {
				t.Fatal("value mismatch")
			}
			payload, raw, out := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes), make([]byte, shape.ValueBytes)
			// Windows and race ReadAt make these two fixed metadata buffers
			// (single metadata window + value prefix) escape. The caller pre-admits
			// their separate rounded capacities.
			wantInspectAllocs := 0.0
			if COWInspectionMetadataAllocationSizes() != [3]uint64{} {
				wantInspectAllocs = 2
			}
			if n := testing.AllocsPerRun(100, func() {
				if _, err := InspectCOWRecord(f, ptr, cowTestLimits); err != nil {
					panic(err)
				}
			}); n != wantInspectAllocs {
				t.Fatalf("Inspect allocs=%g want=%g", n, wantInspectAllocs)
			}
			if n := testing.AllocsPerRun(100, func() {
				if _, err := ReadCOWRecord(f, ptr, shape, true, payload, raw, out, nil); err != nil {
					panic(err)
				}
			}); n != 0 {
				t.Fatalf("Read allocs=%g", n)
			}
			// Grouped length hints may be omitted; metadata still provides bounds.
			if grouped {
				ptr.Length = page.ValuePtrMarkGrouped(0, sub)
				s, err := InspectCOWRecord(f, ptr, cowTestLimits)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(cowTestRead(t, f, ptr, s, nil), want) {
					t.Fatal("omitted hint")
				}
				ptr.Length = page.ValuePtrMarkGrouped(0, 2)
				empty, err := InspectCOWRecord(f, ptr, cowTestLimits)
				if err != nil || empty.ValueBytes != 0 {
					t.Fatalf("empty shape=%+v err=%v", empty, err)
				}
				if got := cowTestRead(t, f, ptr, empty, nil); len(got) != 0 {
					t.Fatal("empty grouped value")
				}
			}
		})
	}
}

// The two inspectors and full-read revalidation must bind exactly the same
// header/prefix bytes, including the maximum grouped offset table. Value bytes
// and following records must not become part of the metadata authority.
func TestCOWRecordMetadataDigestExactWindow(t *testing.T) {
	for _, k := range []int{0, 1, MaxFrameK} {
		t.Run(fmt.Sprint(k), func(t *testing.T) {
			body := []byte("value")
			prefixBytes := 0
			if k != 0 {
				values := make([][]byte, k)
				for i := range values {
					values[i] = []byte("value")
				}
				body = cowTestFrame(0, BlockCodecNone, values, nil)
				prefixBytes = FrameHeaderSize + k*8 + (k+1)*4
			}
			f, ptr, record := cowTestRecord(t, body, k != 0, 0)
			shape, err := InspectCOWRecord(f, ptr, cowTestLimits)
			if err != nil {
				t.Fatal(err)
			}
			want := cowMetadataDigestSlice(record[:HeaderSize+prefixBytes])
			if shape.metadata != want {
				t.Fatalf("metadata=%+v want=%+v", shape.metadata, want)
			}
			if got := cowTestRead(t, f, ptr, shape, nil); string(got) != "value" {
				t.Fatalf("read=%q", got)
			}
		})
	}
	// Leaf inspection reuses a wider window which can contain value bytes.
	f, ptr := cowTestLeafRecord(t, buildSparseLeafPageForPayloadTest(t), BlockCodecNone)
	shape, err := InspectCOWLeafRecord(f, ptr, cowTestLimits)
	if err != nil {
		t.Fatal(err)
	}
	metadata := make([]byte, HeaderSize+shape.prefix)
	if _, err := f.ReadAt(metadata, int64(ptr.Offset-4)); err != nil {
		t.Fatal(err)
	}
	if want := cowMetadataDigestSlice(metadata); shape.metadata != want {
		t.Fatalf("leaf metadata=%+v want=%+v", shape.metadata, want)
	}
}

// Exercise the leaf inspector's contiguous window at both a short frame and
// its maximum offset table. Bytes beyond the record must grant no authority;
// payload changes still require the independent record CRC to reject a read.
func TestCOWLeafMetadataWindowAndTrailingMutations(t *testing.T) {
	pageBytes := buildSparseLeafPageForPayloadTest(t)
	compact, ok, err := MaybeCompactLeafLogPayload(pageBytes)
	if err != nil || !ok {
		t.Fatalf("compact=%v err=%v", ok, err)
	}
	for _, k := range []int{1, MaxFrameK} {
		t.Run(fmt.Sprint(k), func(t *testing.T) {
			values := make([][]byte, k)
			for i := range values {
				values[i] = compact
			}
			_, ptr, record := cowTestRecord(t, cowTestFrame(0, BlockCodecNone, values, nil), true, uint8(k-1))
			path := compactLeafPayloadTestPath(t, t.TempDir(), 1)
			if err := os.WriteFile(path, append(record, bytes.Repeat([]byte{0x51}, 64)...), 0600); err != nil {
				t.Fatal(err)
			}
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = f.Close() })
			ptr.FileID, err = EncodeFileID(ReservedLeafLogLaneID, 1)
			if err != nil {
				t.Fatal(err)
			}
			shape, err := InspectCOWLeafRecord(f, ptr, cowTestLimits)
			if err != nil {
				t.Fatal(err)
			}
			prefixBytes := FrameHeaderSize + k*8 + (k+1)*4
			if want := cowMetadataDigestSlice(record[:HeaderSize+prefixBytes]); shape.metadata != want {
				t.Fatalf("leaf metadata=%+v want=%+v", shape.metadata, want)
			}
			if k == 1 && len(record) >= HeaderSize+FrameHeaderSize+MaxFrameK*8+(MaxFrameK+1)*4 {
				t.Fatal("short-frame fixture does not put trailing bytes in inspection window")
			}

			payload, raw, out := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes), make([]byte, page.PageSize)
			read := func() ([]byte, error) {
				return ReadCOWLeafPage(f, ptr, shape, true, payload, raw, out, nil)
			}
			got, err := read()
			if err != nil {
				t.Fatal(err)
			}
			requireLeafPagesLogicallyEqual(t, pageBytes, got)
			// In the short frame this following-record byte lies inside the
			// fixed inspection window, but outside the checked record.
			if _, err := f.WriteAt([]byte{0x52}, int64(len(record))); err != nil {
				t.Fatal(err)
			}
			after, err := InspectCOWLeafRecord(f, ptr, cowTestLimits)
			if err != nil || after != shape {
				t.Fatalf("following bytes changed shape: err=%v", err)
			}
			got, err = read()
			if err != nil {
				t.Fatal(err)
			}
			requireLeafPagesLogicallyEqual(t, pageBytes, got)
			// Change only the final value byte, preserving the header and
			// offset table. Metadata authority must stay separate from CRC.
			if _, err := f.WriteAt([]byte{record[len(record)-1] ^ 1}, int64(len(record)-1)); err != nil {
				t.Fatal(err)
			}
			after, err = InspectCOWLeafRecord(f, ptr, cowTestLimits)
			if err != nil || after != shape {
				t.Fatalf("value bytes changed metadata shape: err=%v", err)
			}
			if _, err := read(); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("changed payload CRC: got %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestCOWRecordRefusesLimitsMalformedAndEncodings(t *testing.T) {
	f, ptr, _ := cowTestRecord(t, []byte("value"), false, 0)
	for _, lim := range []COWReadLimits{{}, {HeaderSize + 4, 1 << 20, 1 << 20}, {1 << 20, 4, 1 << 20}, {1 << 20, 1 << 20, 4}} {
		if _, err := InspectCOWRecord(f, ptr, lim); !errors.Is(err, ErrCOWReadCapacity) {
			t.Fatalf("limits=%+v err=%v", lim, err)
		}
	}
	for _, value := range [][]byte{{'T', 'M', 1, 1, 1, 1}, append(compactLeafPagePayloadMagic[:], 0, 0, 0, 0)} {
		f, p, _ := cowTestRecord(t, value, false, 0)
		if _, err := InspectCOWRecord(f, p, cowTestLimits); !errors.Is(err, ErrCOWReadUnsupported) {
			t.Fatalf("encoded=%x err=%v", value, err)
		}
	}
	leafID, err := EncodeFileID(ReservedLeafLogLaneID, 1)
	if err != nil {
		t.Fatal(err)
	}
	ptr.FileID = leafID
	if _, err := InspectCOWRecord(f, ptr, cowTestLimits); !errors.Is(err, ErrCOWReadUnsupported) {
		t.Fatal(err)
	}
	for _, mutate := range []func([]byte){
		func(b []byte) { b[0] = 99 }, func(b []byte) { b[1] = 4 }, func(b []byte) { b[2] = 0 },
		func(b []byte) { b[FrameHeaderSize] = 0 },
		func(b []byte) { binary.LittleEndian.PutUint32(b[FrameHeaderSize+16:], 1) },
		func(b []byte) { binary.LittleEndian.PutUint32(b[FrameHeaderSize+20:], 20) },
		func(b []byte) { b[3] = 99 },
	} {
		body := cowTestFrame(0, 0, [][]byte{[]byte("first"), []byte("second")}, nil)
		mutate(body)
		f, p, _ := cowTestRecord(t, body, true, 1)
		if _, err := InspectCOWRecord(f, p, cowTestLimits); err == nil {
			t.Fatalf("accepted malformed=%x", body)
		}
	}
}

func TestCOWRecordRevalidatesBeforeDecode(t *testing.T) {
	body := cowTestFrame(55, 0, [][]byte{[]byte("value")}, []byte("encoded"))
	f, ptr, record := cowTestRecord(t, body, true, 0)
	shape, err := InspectCOWRecord(f, ptr, cowTestLimits)
	if err != nil {
		t.Fatal(err)
	}
	payload, raw, out := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes), make([]byte, shape.ValueBytes)
	calls := 0
	decode := func(frame FrameHeader, p, dst []byte) ([]byte, error) { calls++; copy(dst, "value"); return dst, nil }
	if shape.PayloadBytes() != shape.RecordBytes {
		t.Fatal("input admission omitted record header")
	}
	if _, err := ReadCOWRecord(f, ptr, shape, true, payload[:0:len(payload)-1], raw, out, decode); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatal(err)
	}
	other := ptr
	other.Offset++
	if _, err := ReadCOWRecord(f, other, shape, true, payload, raw, out, decode); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatal(err)
	}
	if _, err := ReadCOWRecord(f, ptr, shape, true, payload, raw[:0:0], out, decode); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatal("decoded before capacity admission")
	}
	changed := append([]byte(nil), record...)
	changed[HeaderSize+4]++ // encoded dictionary identity
	if _, err := f.WriteAt(changed, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadCOWRecord(f, ptr, shape, false, payload, raw, out, decode); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatal("decoded changed metadata")
	}
	if _, err := f.WriteAt(record, 0); err != nil {
		t.Fatal(err)
	}
	changed = append([]byte(nil), record...)
	changed[len(changed)-1]++
	if _, err := f.WriteAt(changed, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadCOWRecord(f, ptr, shape, true, payload, raw, out, decode); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatal("decoded corrupt CRC")
	}
	if _, err := f.WriteAt(record, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadCOWRecord(f, ptr, shape, true, payload, raw, out, nil); !errors.Is(err, ErrMissingDict) {
		t.Fatal(err)
	}
	bad := func(frame FrameHeader, p, dst []byte) ([]byte, error) {
		return bytes.Repeat([]byte("x"), len(dst)), nil
	}
	if _, err := ReadCOWRecord(f, ptr, shape, true, payload, raw, out, bad); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if got, err := ReadCOWRecord(f, ptr, shape, true, payload, raw, out, decode); err != nil || string(got) != "value" {
		t.Fatalf("got=%q err=%v", got, err)
	}
}

func TestCOWDecoderBlockCodecsAndCompressedTemplateRefusal(t *testing.T) {
	d, err := NewCOWDecoder(0, nil, 1<<20, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, codec := range []BlockCodec{BlockCodecSnappy, BlockCodecLZ4, BlockCodecZSTD, BlockCodecMinLZ} {
		t.Run(map[BlockCodec]string{BlockCodecSnappy: "snappy", BlockCodecLZ4: "lz4", BlockCodecZSTD: "zstd", BlockCodecMinLZ: "minlz"}[codec], func(t *testing.T) {
			want := bytes.Repeat([]byte("bounded-codec-value"), 1024)
			encoded, err := encodeBlockPayload(codec, want, nil)
			if err != nil {
				t.Fatal(err)
			}
			f, ptr, _ := cowTestRecord(t, cowTestFrame(0, codec, [][]byte{want}, encoded), true, 0)
			shape, err := InspectCOWRecord(f, ptr, cowTestLimits)
			if err != nil {
				t.Fatal(err)
			}
			if !shape.Compressed || shape.Codec != codec {
				t.Fatalf("shape=%+v", shape)
			}
			if !bytes.Equal(cowTestRead(t, f, ptr, shape, d.Decode), want) {
				t.Fatal("decoded mismatch")
			}
			payload, raw, out := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes), make([]byte, shape.ValueBytes)
			callback := d.Decode
			if n := testing.AllocsPerRun(100, func() {
				if _, err := ReadCOWRecord(f, ptr, shape, true, payload, raw, out, callback); err != nil {
					panic(err)
				}
			}); codec != BlockCodecMinLZ && n != 0 {
				t.Fatalf("warm read allocs=%g", n)
			}
		})
	}
	value := []byte{'T', 'M', 1, 1, 1, 1}
	encoded, err := encodeBlockPayload(BlockCodecSnappy, value, nil)
	if err != nil {
		t.Fatal(err)
	}
	f, p, _ := cowTestRecord(t, cowTestFrame(0, BlockCodecSnappy, [][]byte{value}, encoded), true, 0)
	s, err := InspectCOWRecord(f, p, cowTestLimits)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadCOWRecord(f, p, s, true, make([]byte, s.PayloadBytes()), make([]byte, s.RawBytes), make([]byte, s.ValueBytes), d.Decode); !errors.Is(err, ErrCOWReadUnsupported) {
		t.Fatal(err)
	}
}

func TestCOWDecoderProvenanceAdmissionAndClose(t *testing.T) {
	denied := errors.New("denied")
	invalid := []byte("not a dictionary")
	digest := sha256.Sum256(invalid)
	id := binary.BigEndian.Uint64(digest[:8])
	called := false
	if _, err := NewCOWDecoder(id, invalid, 1<<20, 1<<20, 1<<20, func(s COWDecoderAllocationSizes) error {
		called = true
		if s.DefinitionCopy != uint64(len(invalid)) || s.FixedAllocationCount != 64 || s.RawBacking != (2<<20)+(512<<10) || s.InputBacking != 1<<20 {
			t.Fatalf("sizes=%+v", s)
		}
		return denied
	}); !errors.Is(err, denied) || !called {
		t.Fatalf("called=%v err=%v", called, err)
	}
	if _, err := NewCOWDecoder(id, nil, 1<<20, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { t.Fatal("admitted missing definition"); return nil }); !errors.Is(err, ErrMissingDict) {
		t.Fatal(err)
	}
	if _, err := NewCOWDecoder(id+1, invalid, 1<<20, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { t.Fatal("admitted corrupt definition"); return nil }); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if _, err := NewCOWDecoder(0, nil, 1<<20, 1<<20, 1<<20, nil); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatal(err)
	}
	for _, caps := range [][2]uint64{{0, 1024}, {1, 0}, {1, 1023}, {1 << 32, 1024}} {
		if _, err := COWDecoderRetentionSizes(0, caps[0], 1024, caps[1]); !errors.Is(err, ErrCOWReadCapacity) {
			t.Fatal(err)
		}
	}
	if _, err := COWDecoderRetentionSizes(0, 1024, 0, 1024); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatal(err)
	}
	d, err := NewCOWDecoder(0, nil, 1024, 1024, 1024, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Decode(FrameHeader{DictID: 1}, nil, nil); !errors.Is(err, ErrMissingDict) {
		t.Fatal(err)
	}
	if _, err := d.Decode(FrameHeader{}, make([]byte, 1025), nil); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatal(err)
	}
	d.Close()
	d.Close()
	if _, err := d.Decode(FrameHeader{}, nil, nil); !errors.Is(err, ErrCOWDecoderClosed) {
		t.Fatal(err)
	}
	if d.decoder != nil {
		t.Fatal("Close retained decoder")
	}
}

func TestCOWDecoderHotGlobalCacheCannotSupplyDefinition(t *testing.T) {
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat([]byte("dictionary-owned-value-with-varied-content"), 256)
		samples[i][0] = byte(i)
	}
	def, err := buildBenchDict(317, samples)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(def)
	id := binary.BigEndian.Uint64(digest[:8])
	warm := getDictCodecs(id, def)
	if warm == nil {
		t.Fatal("cache setup")
	}
	if getDictCodecs(id, nil) == nil {
		t.Fatal("cache is not hot")
	}
	if _, err := NewCOWDecoder(id, nil, 1<<20, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { t.Fatal("missing definition admitted"); return nil }); !errors.Is(err, ErrMissingDict) {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		d, err := NewCOWDecoder(id, def, 1<<20, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		want := samples[i]
		body, header, err := EncodeFrame(id, def, []Record{{RID: 1, Value: want}})
		if err != nil {
			t.Fatal(err)
		}
		if header.Flags&FrameFlagCompressed == 0 {
			t.Fatal("dictionary fixture did not compress")
		}
		f, p, _ := cowTestRecord(t, body, true, 0)
		s, err := InspectCOWRecord(f, p, cowTestLimits)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(cowTestRead(t, f, p, s, d.Decode), want) {
			t.Fatal("dictionary decode")
		}
		frame := s.frame
		frame.DictID++
		if _, err := d.Decode(frame, nil, make([]byte, s.RawBytes)); !errors.Is(err, ErrMissingDict) {
			t.Fatal(err)
		}
		d.Close()
	}
}

func TestCOWDecoderConcurrentReadsDrainBeforeClose(t *testing.T) {
	want := bytes.Repeat([]byte("concurrent"), 100)
	encoded, err := encodeBlockPayload(BlockCodecZSTD, want, nil)
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewCOWDecoder(0, nil, 1024, 1024, 1024, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: byte(BlockCodecZSTD)}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := make([]byte, len(want))
			for j := 0; j < 20; j++ {
				out, err := d.Decode(frame, encoded, dst)
				if err != nil || !bytes.Equal(out, want) {
					t.Errorf("decode=%v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	d.Close()
}

func cowTestLeafRecord(t testing.TB, value []byte, codec BlockCodec) (*os.File, page.ValuePtr) {
	t.Helper()
	var encoded []byte
	if codec != BlockCodecNone {
		var err error
		encoded, err = encodeBlockPayload(codec, value, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	return cowTestLeafFrame(t, cowTestFrame(0, codec, [][]byte{value}, encoded), 0)
}

func cowTestLeafFrame(t testing.TB, body []byte, sub uint8) (*os.File, page.ValuePtr) {
	t.Helper()
	_, ptr, record := cowTestRecord(t, body, true, sub)
	path := compactLeafPayloadTestPath(t, t.TempDir(), 1)
	if err := os.WriteFile(path, record, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	ptr.FileID, err = EncodeFileID(ReservedLeafLogLaneID, 1)
	if err != nil {
		t.Fatal(err)
	}
	return f, ptr
}

func TestCOWValueUsesManagedMapping(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}
	withCurrentWritableMmapTargetBytes(t, 64<<10)
	for _, mode := range []string{"single", "grouped", "compressed"} {
		t.Run(mode, func(t *testing.T) {
			want := []byte("selected value")
			body := want
			var sub uint8
			if mode != "single" {
				first := bytes.Repeat([]byte("a"), 4096)
				values := [][]byte{first, want}
				var encoded []byte
				codec := BlockCodecNone
				if mode == "compressed" {
					codec = BlockCodecSnappy
					var err error
					encoded, err = encodeBlockPayload(codec, append(first, want...), nil)
					if err != nil {
						t.Fatal(err)
					}
				}
				body, sub = cowTestFrame(0, codec, values, encoded), 1
			}
			source, ptr, record := cowTestRecord(t, body, mode != "single", sub)
			if mode == "single" {
				ptr.Length = 0
			} else {
				ptr.Length = page.ValuePtrMarkGrouped(0, sub)
			}
			dir := t.TempDir()
			path := filepath.Join(dir, "value-l0-000001.log")
			if err := os.WriteFile(path, record, 0600); err != nil {
				t.Fatal(err)
			}
			manager, err := NewManager(dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := manager.Close(); err != nil {
					t.Error(err)
				}
			})
			manager.SetCurrentWritableMmapEnabled(true)
			if err := manager.PromoteCurrentWritable(ptr.FileID); err != nil {
				t.Fatal(err)
			}
			f, err := manager.fileFor(ptr.FileID)
			if err != nil {
				t.Fatal(err)
			}
			wantShape, err := InspectCOWRecord(source, ptr, cowTestLimits)
			if err != nil {
				t.Fatal(err)
			}
			shape, err := f.InspectCOWRecord(ptr, cowTestLimits)
			if err != nil || shape != wantShape {
				t.Fatalf("mapped shape=%+v, err=%v, want %+v", shape, err, wantShape)
			}
			input, raw := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes)
			out := make([]byte, shape.ValueBytes)
			var decode COWDecodeFunc
			if shape.Compressed {
				decoder, err := NewCOWBlockDecoder(shape.Codec, shape.RawBytes, shape.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(decoder.Close)
				decode = func(frame FrameHeader, body, dst []byte) ([]byte, error) {
					if len(body) == 0 || &body[0] != &input[0] {
						t.Fatal("decoder received input outside its admitted scratch")
					}
					return decoder.Decode(frame, body, dst)
				}
			}
			got, err := f.ReadCOWRecord(ptr, shape, input, raw, out, decode)
			if err != nil || !bytes.Equal(got, want) || &got[0] != &out[0] {
				t.Fatalf("bounded read=%q, err=%v", got, err)
			}
			dst := make([]byte, 1, 1+len(want))
			dst[0] = '!'
			got, err = f.AppendCOWRecord(ptr, shape, input, raw, dst, decode)
			if err != nil || !bytes.Equal(got[1:], want) || got[0] != '!' || &got[0] != &dst[0] {
				t.Fatalf("bounded append=%q, err=%v", got, err)
			}
			if hits, fallbacks := f.totalMmapReadHits(), f.mmapReadFallbackReadAt.Load(); hits != 3 || fallbacks != 0 {
				t.Fatalf("mmap hits=%d, ReadAt fallbacks=%d, want 3/0", hits, fallbacks)
			}
			// Seal the segment while its original set is pinned and read again
			// through the same registered file as a held snapshot would.
			set := manager.CurrentSetNoRefresh()
			t.Cleanup(func() {
				if err := manager.Release(set); err != nil {
					t.Error(err)
				}
			})
			if set == nil || set.Files[ptr.FileID] != f {
				t.Fatal("retained set lost the registered value-log segment")
			}
			manager.DemoteCurrentWritable(ptr.FileID)
			got, err = f.ReadCOWRecord(ptr, shape, input, raw, out, decode)
			if f.IsCurrentWritable() || err != nil || !bytes.Equal(got, want) || f.mmapReadFallbackReadAt.Load() != 0 {
				t.Fatalf("mapped read after sealing=%q, err=%v, fallback count=%d", got, err, f.mmapReadFallbackReadAt.Load())
			}
			// Damage only the body after inspection. Both readers must detect
			// its bad CRC before handing any bytes off to the decoder.
			writer, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, writeErr := writer.WriteAt([]byte{record[len(record)-1] ^ 1}, int64(len(record)-1))
			if closeErr := writer.Close(); writeErr != nil || closeErr != nil {
				t.Fatalf("damage fixture: write=%v close=%v", writeErr, closeErr)
			}
			rejectDecode := func(FrameHeader, []byte, []byte) ([]byte, error) {
				t.Fatal("decoded a record with a bad CRC")
				return nil, nil
			}
			_, mappedErr := f.ReadCOWRecord(ptr, shape, input, raw, out, rejectDecode)
			_, positionalErr := ReadCOWRecord(f.File, ptr, shape, true, input, raw, out, rejectDecode)
			if !errors.Is(mappedErr, ErrCorrupt) || !errors.Is(positionalErr, ErrCorrupt) {
				t.Fatalf("bad CRC: mapped=%v positional=%v", mappedErr, positionalErr)
			}
		})
	}
}

func TestCOWLeafInspectionUsesManagedMapping(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}
	leaf := buildSparseLeafPageForPayloadTest(t)
	// The selected raw leaf starts beyond the fixed ReadAt metadata window.
	raw, ptr := cowTestLeafFrame(t, cowTestFrame(0, BlockCodecNone, [][]byte{leaf, leaf}, nil), 1)
	f := cowOpenManagedLeafForTest(t, raw.Name(), ptr.FileID)

	want, err := InspectCOWLeafRecord(raw, ptr, cowTestLimits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.InspectCOWLeafRecord(ptr, cowTestLimits)
	if err != nil || got != want {
		t.Fatalf("mapped shape=%+v, err=%v, want %+v", got, err, want)
	}
	if hits, fallbacks := f.totalMmapReadHits(), f.mmapReadFallbackReadAt.Load(); hits != 1 || fallbacks != 0 {
		t.Fatalf("mapped hits=%d, ReadAt fallbacks=%d", hits, fallbacks)
	}
	limited := cowTestLimits
	limited.MaxValueBytes = page.PageSize - 1
	if _, err := f.InspectCOWLeafRecord(ptr, limited); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatalf("mapped read exceeded caller limit: %v", err)
	}
	bad := ptr
	bad.Length = page.ValuePtrMarkGrouped(page.ValuePtrRecordLength(ptr)-1, 1)
	if _, err := f.InspectCOWLeafRecord(bad, cowTestLimits); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("mapped read accepted an invalid length hint: %v", err)
	}
	wrongFile := ptr
	wrongFile.FileID++
	if _, err := f.InspectCOWLeafRecord(wrongFile, cowTestLimits); !errors.Is(err, ErrCOWReadUnsupported) {
		t.Fatalf("mapped read accepted a different segment: %v", err)
	}
	noHint := ptr
	noHint.Length = page.ValuePtrMarkGrouped(0, 1)
	want, err = InspectCOWLeafRecord(raw, noHint, cowTestLimits)
	if err != nil {
		t.Fatal(err)
	}
	got, err = f.InspectCOWLeafRecord(noHint, cowTestLimits)
	if err != nil || got != want || f.totalMmapReadHits() != 4 || f.mmapReadFallbackReadAt.Load() != 0 {
		t.Fatalf("no-hint shape=%+v, err=%v, ReadAt fallbacks=%d, want %+v", got, err, f.mmapReadFallbackReadAt.Load(), want)
	}
}

func TestCOWLeafInspectionNoMappingUsesReadAt(t *testing.T) {
	leaf := buildSparseLeafPageForPayloadTest(t)
	raw, ptr := cowTestLeafRecord(t, leaf, BlockCodecNone)
	want, err := InspectCOWLeafRecord(raw, ptr, cowTestLimits)
	if err != nil {
		t.Fatal(err)
	}
	modes := []string{"sealed-budget-denied", "current-writable-disabled"}
	if runtime.GOOS == "windows" {
		modes = append(modes, "sealed-platform-unsupported")
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			switch mode {
			case "sealed-budget-denied":
				withMappedLeafSealedBudget(t, 0)
			case "current-writable-disabled":
				current, currentLeaf := enableCurrentWritableMmap, enableCurrentLeafWritableMmap
				enableCurrentWritableMmap, enableCurrentLeafWritableMmap = false, false
				t.Cleanup(func() {
					enableCurrentWritableMmap, enableCurrentLeafWritableMmap = current, currentLeaf
				})
			}
			manager, err := NewManager(filepath.Dir(raw.Name()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := manager.Close(); err != nil {
					t.Error(err)
				}
			})
			if mode == "current-writable-disabled" {
				if err := manager.PromoteCurrentWritable(ptr.FileID); err != nil {
					t.Fatal(err)
				}
			}
			f, err := manager.fileFor(ptr.FileID)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "sealed-platform-unsupported" {
				// Starting from an unknown extent exposes a futile mmap
				// admission attempt, which would Stat the sealed segment.
				f.verifiedFileSize.Store(0)
			}
			got, err := f.InspectCOWLeafRecord(ptr, cowTestLimits)
			if err != nil || got != want {
				t.Fatalf("fallback shape=%+v err=%v, want %+v", got, err, want)
			}
			data, _ := f.mmapData.Load().([]byte)
			if hits, fallbacks := f.totalMmapReadHits(), f.mmapReadFallbackReadAt.Load(); len(data) != 0 || hits != 0 || fallbacks != 1 {
				t.Fatalf("mapped bytes=%d hits=%d, ReadAt fallbacks=%d", len(data), hits, fallbacks)
			}
			if mode == "sealed-platform-unsupported" && f.verifiedFileSize.Load() != 0 {
				t.Fatal("inspection tried to verify a mapping extent on Windows")
			}
		})
	}
}

func TestCOWLeafPayloadUsesManagedMapping(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}
	leaf := buildSparseLeafPageForPayloadTest(t)
	for _, codec := range []BlockCodec{BlockCodecNone, BlockCodecSnappy} {
		t.Run(fmt.Sprint(codec), func(t *testing.T) {
			source, ptr := cowTestLeafRecord(t, leaf, codec)
			file := cowOpenManagedLeafForTest(t, source.Name(), ptr.FileID)
			shape, err := file.InspectCOWLeafRecord(ptr, cowTestLimits)
			if err != nil {
				t.Fatal(err)
			}
			input, raw, pageDst := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes), make([]byte, page.PageSize)
			var decode COWDecodeFunc
			if codec != BlockCodecNone {
				d, err := NewCOWBlockDecoder(codec, shape.RawBytes, shape.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(d.Close)
				decode = func(frame FrameHeader, body, dst []byte) ([]byte, error) {
					if len(body) == 0 || &body[0] != &input[0] {
						t.Fatal("decoder received input outside its admitted scratch")
					}
					return d.Decode(frame, body, dst)
				}
			}
			hits, fallbacks := file.totalMmapReadHits(), file.mmapReadFallbackReadAt.Load()
			got, err := file.ReadCOWLeafPage(ptr, shape, input[:0], raw, pageDst, decode)
			if err != nil {
				t.Fatal(err)
			}
			if got == nil || &got[0] != &pageDst[0] {
				t.Fatal("page aliases a mapped or decoder buffer")
			}
			requireLeafPagesLogicallyEqual(t, leaf, got)
			if mapped, positional := file.totalMmapReadHits()-hits, file.mmapReadFallbackReadAt.Load()-fallbacks; mapped != 1 || positional != 0 {
				t.Fatalf("payload reads: mmap=%d ReadAt=%d, want 1/0", mapped, positional)
			}
			if _, err := file.ReadCOWLeafPage(ptr, shape, input[:0:0], raw, pageDst, decode); !errors.Is(err, ErrCOWReadCapacity) {
				t.Fatalf("missing scratch admission: %v", err)
			}
			wrong := ptr
			wrong.FileID++
			if _, err := file.ReadCOWLeafPage(wrong, shape, input, raw, pageDst, decode); !errors.Is(err, ErrCOWReadCapacity) {
				t.Fatalf("foreign pointer accepted: %v", err)
			}
			foreign := &File{ID: wrong.FileID, File: file.File}
			if _, err := foreign.ReadCOWLeafPage(ptr, shape, input, raw, pageDst, decode); !errors.Is(err, ErrCOWReadUnsupported) {
				t.Fatalf("foreign segment accepted: %v", err)
			}

			writer, err := os.OpenFile(source.Name(), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := writer.Close(); err != nil {
					t.Error(err)
				}
			})
			start := int64(ptr.Offset) - 4
			for _, offset := range []int64{start, start + 16, start + int64(shape.RecordBytes) - 1} {
				// Corrupt the record CRC, length and body separately after inspection.
				// The admitted mapping must surface each failure without ReadAt.
				var saved [1]byte
				if _, err := writer.ReadAt(saved[:], offset); err != nil {
					t.Fatal(err)
				}
				if _, err := writer.WriteAt([]byte{saved[0] ^ 1}, offset); err != nil {
					t.Fatal(err)
				}
				_, mappedErr := file.ReadCOWLeafPage(ptr, shape, input, raw, pageDst, decode)
				_, positionalErr := ReadCOWLeafPage(source, ptr, shape, true, input, raw, pageDst, decode)
				if _, err := writer.WriteAt(saved[:], offset); err != nil {
					t.Fatal(err)
				}
				if !errors.Is(mappedErr, ErrCorrupt) || !errors.Is(positionalErr, ErrCorrupt) {
					t.Fatalf("corrupt offset %d: mmap=%v ReadAt=%v", offset, mappedErr, positionalErr)
				}
			}
			if mapped, positional := file.totalMmapReadHits()-hits, file.mmapReadFallbackReadAt.Load()-fallbacks; mapped != 4 || positional != 0 {
				t.Fatalf("corruption fallback: mmap=%d ReadAt=%d, want 4/0", mapped, positional)
			}
			if got, err := file.ReadCOWLeafPage(ptr, shape, input, raw, pageDst, decode); err != nil {
				t.Fatalf("mapped read after repair: %v", err)
			} else {
				requireLeafPagesLogicallyEqual(t, leaf, got)
			}
		})
	}
}

func TestCOWLeafInspectionTruncatedRecord(t *testing.T) {
	leaf := buildSparseLeafPageForPayloadTest(t)
	source, ptr := cowTestLeafRecord(t, leaf, BlockCodecSnappy)
	full, err := os.ReadFile(source.Name())
	if err != nil {
		t.Fatal(err)
	}
	const singleValueTable = 8 + 2*4
	for _, tc := range []struct {
		name  string
		size  int
		err   error
		grows bool
	}{
		{"header", HeaderSize - 1, io.EOF, false},
		{"frame-header", HeaderSize + FrameHeaderSize - 1, io.EOF, false},
		{"offset-table", HeaderSize + FrameHeaderSize + singleValueTable - 1, io.EOF, false},
		{"compressed-body", len(full) - 1, nil, false},
		{"writable-remap-past-eof", len(full) - 1, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.grows && runtime.GOOS == "windows" {
				t.Skip("mmap not supported on windows")
			}
			path := compactLeafPayloadTestPath(t, t.TempDir(), 1)
			if err := os.WriteFile(path, full[:tc.size], 0o600); err != nil {
				t.Fatal(err)
			}
			f := cowOpenManagedLeafForTest(t, path, ptr.FileID)
			end := int64(ptr.Offset + uint64(page.ValuePtrRecordLength(ptr)))
			if tc.grows {
				// Seed an exact-size mapping so inspection has to refresh it.
				if !f.tryEnableSealedLazyMmap() {
					t.Fatal("could not map the short segment")
				}
				data, _ := f.mmapData.Load().([]byte)
				if int64(len(data)) >= end {
					t.Fatalf("initial mapping size %d already spans requested end %d", len(data), end)
				}
				withCurrentWritableMmapTargetBytes(t, 64<<10)
				enabled := enableCurrentLeafWritableMmap
				enableCurrentLeafWritableMmap = true
				t.Cleanup(func() { enableCurrentLeafWritableMmap = enabled })
				f.currentWritable.Store(true)
			}
			want, wantErr := InspectCOWLeafRecord(f.File, ptr, cowTestLimits)
			got, err := f.InspectCOWLeafRecord(ptr, cowTestLimits)
			if !errors.Is(wantErr, tc.err) || !errors.Is(err, wantErr) || got != want {
				t.Fatalf("managed shape=%+v err=%v, positional shape=%+v err=%v, expected error %v", got, err, want, wantErr, tc.err)
			}
			if tc.grows {
				data, _ := f.mmapData.Load().([]byte)
				if int64(len(data)) < end || f.verifiedFileSize.Load() >= end {
					t.Fatalf("expected remap beyond EOF: mapped=%d verified=%d end=%d", len(data), f.verifiedFileSize.Load(), end)
				}
			}
			if hits, fallbacks := f.totalMmapReadHits(), f.mmapReadFallbackReadAt.Load(); hits != 0 || fallbacks != 1 {
				t.Fatalf("mapped hits=%d, ReadAt fallbacks=%d", hits, fallbacks)
			}
			if tc.err == nil {
				payload := make([]byte, got.PayloadBytes())
				raw := make([]byte, got.RawBytes)
				dst := make([]byte, 0, page.PageSize)
				if _, err := ReadCOWLeafPage(f.File, ptr, got, true, payload, raw, dst, nil); !errors.Is(err, io.EOF) {
					t.Fatalf("full read of short body: %v, want EOF", err)
				}
				if _, err := f.ReadCOWLeafPage(ptr, got, payload, raw, dst, nil); !errors.Is(err, io.EOF) {
					t.Fatalf("managed full read of short body: %v, want EOF", err)
				}
				if hits, fallbacks := f.totalMmapReadHits(), f.mmapReadFallbackReadAt.Load(); hits != 0 || fallbacks != 2 {
					t.Fatalf("short payload: mmap hits=%d ReadAt fallbacks=%d, want 0/2", hits, fallbacks)
				}
				if tc.grows {
					writer, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
					if err != nil {
						t.Fatal(err)
					}
					_, writeErr := writer.Write(full[tc.size:])
					if err := errors.Join(writeErr, writer.Close()); err != nil {
						t.Fatal(err)
					}
					d, err := NewCOWBlockDecoder(BlockCodecSnappy, got.RawBytes, got.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
					if err != nil {
						t.Fatal(err)
					}
					defer d.Close()
					result, err := f.ReadCOWLeafPage(ptr, got, payload, raw, dst, d.Decode)
					if err != nil {
						t.Fatalf("full read following observable growth: %v", err)
					}
					requireLeafPagesLogicallyEqual(t, leaf, result)
					if hits, fallbacks := f.totalMmapReadHits(), f.mmapReadFallbackReadAt.Load(); hits != 1 || fallbacks != 2 {
						t.Fatalf("grown payload: mmap hits=%d ReadAt fallbacks=%d, want 1/2", hits, fallbacks)
					}
				}
			}
		})
	}
}

func cowOpenManagedLeafForTest(t *testing.T, path string, fileID uint32) *File {
	t.Helper()
	f, err := openFile(path, fileID, nil, nil, templ.DecodeOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	return f
}

func TestCOWLeafRecordBoundedRawCompactAndCompressed(t *testing.T) {
	pageBytes := buildSparseLeafPageForPayloadTest(t)
	compact, ok, err := MaybeCompactLeafLogPayload(pageBytes)
	if err != nil || !ok {
		t.Fatalf("compact=%v err=%v", ok, err)
	}
	d, err := NewCOWDecoder(0, nil, MaxFrameK*page.PageSize, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, tc := range []struct {
		name  string
		value []byte
		codec BlockCodec
		sub   uint8
	}{
		{"raw", pageBytes, BlockCodecNone, 0},
		{"compact", compact, BlockCodecNone, 0},
		{"snappy-compact", compact, BlockCodecSnappy, 0},
		{"lz4-compact", compact, BlockCodecLZ4, 0},
		{"zstd-compact", compact, BlockCodecZSTD, 0},
		{"grouped-raw", pageBytes, BlockCodecNone, 1},
		{"grouped-compact", compact, BlockCodecNone, 1},
		{"grouped-snappy-compact", compact, BlockCodecSnappy, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := [][]byte{tc.value}
			if tc.sub != 0 {
				values = [][]byte{[]byte("unselected-before"), tc.value, []byte("unselected-after")}
			}
			var encoded []byte
			if tc.codec != BlockCodecNone {
				encoded, err = encodeBlockPayload(tc.codec, bytes.Join(values, nil), nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			f, ptr := cowTestLeafFrame(t, cowTestFrame(0, tc.codec, values, encoded), tc.sub)
			if _, err := InspectCOWRecord(f, ptr, cowTestLimits); !errors.Is(err, ErrCOWReadUnsupported) {
				t.Fatal(err)
			}
			s, err := InspectCOWLeafRecord(f, ptr, cowTestLimits)
			if err != nil {
				t.Fatal(err)
			}
			managed := cowOpenManagedLeafForTest(t, f.Name(), ptr.FileID)
			if mapped, err := managed.InspectCOWLeafRecord(ptr, cowTestLimits); err != nil || mapped != s {
				t.Fatalf("managed shape=%+v err=%v, positional shape=%+v", mapped, err, s)
			}
			if runtime.GOOS != "windows" && managed.totalMmapReadHits() != 1 {
				t.Fatal("managed inspector did not use the sealed mapping")
			}
			payload, raw, out := make([]byte, s.PayloadBytes()), make([]byte, s.RawBytes), make([]byte, 0, page.PageSize)
			callback := d.Decode
			if _, err := ReadCOWLeafPage(f, ptr, s, true, payload, raw, out[:0:0], callback); !errors.Is(err, ErrCOWReadCapacity) {
				t.Fatal(err)
			}
			got, err := ReadCOWLeafPage(f, ptr, s, true, payload, raw, out, callback)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != page.PageSize || &got[0] != &out[:cap(out)][0] {
				t.Fatal("leaf must be materialized into the caller's full page")
			}
			requireLeafPagesLogicallyEqual(t, pageBytes, got)
			want := bytes.Clone(got)
			clear(payload)
			clear(raw)
			if !bytes.Equal(got, want) {
				t.Fatal("returned page aliases reusable input or decoder scratch")
			}
			if n := testing.AllocsPerRun(100, func() {
				if _, err := ReadCOWLeafPage(f, ptr, s, true, payload, raw, out, callback); err != nil {
					panic(err)
				}
			}); n != 0 {
				t.Fatalf("leaf read allocs=%g", n)
			}
		})
	}
	for _, value := range [][]byte{bytes.Repeat([]byte("x"), page.PageSize+1), []byte("short leaf")} {
		f, p := cowTestLeafRecord(t, value, BlockCodecNone)
		_, err := InspectCOWLeafRecord(f, p, cowTestLimits)
		if len(value) > page.PageSize {
			if !errors.Is(err, ErrCOWReadCapacity) {
				t.Fatal(err)
			}
		} else {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatal(err)
			}
		}
	}
	bad := append([]byte(nil), compact...)
	binary.LittleEndian.PutUint16(bad[len(compactLeafPagePayloadMagic):], page.PageSize)
	f, p := cowTestLeafRecord(t, bad, BlockCodecNone)
	if _, err := InspectCOWLeafRecord(f, p, cowTestLimits); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}

func TestCOWLeafRecordDictionaryOwnedPage(t *testing.T) {
	leaf := buildSparseLeafPageForPayloadTest(t)
	compact, ok, err := MaybeCompactLeafLogPayload(leaf)
	if err != nil || !ok {
		t.Fatalf("compact=%v err=%v", ok, err)
	}
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat(compact, 32)
		samples[i][0] = byte(i)
	}
	definition, err := buildBenchDict(5416, samples)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(definition)
	id := binary.BigEndian.Uint64(digest[:8])
	body, header, err := EncodeFrame(id, definition, []Record{{RID: 1, Value: compact}, {RID: 2, Value: compact}})
	if err != nil || header.Flags&FrameFlagCompressed == 0 {
		t.Fatalf("dictionary fixture must compress: header=%+v err=%v", header, err)
	}
	f, ptr := cowTestLeafFrame(t, body, 1)
	s, err := InspectCOWLeafRecord(f, ptr, cowTestLimits)
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewCOWDecoder(id, definition, s.RawBytes, s.PayloadBytes(), 1<<20, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	input, raw, dst := make([]byte, s.PayloadBytes()), make([]byte, s.RawBytes), make([]byte, page.PageSize)
	got, err := ReadCOWLeafPage(f, ptr, s, true, input, raw, dst, d.Decode)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != page.PageSize || &got[0] != &dst[0] {
		t.Fatal("dictionary leaf did not use caller page")
	}
	requireLeafPagesLogicallyEqual(t, leaf, got)
	want := bytes.Clone(got)
	clear(input)
	clear(raw)
	d.Close()
	if !bytes.Equal(got, want) {
		t.Fatal("dictionary page depends on released decoder scratch")
	}
}

// Owned output shares full validation/decode with borrowed reads but does not
// require a second value-sized scratch. No decoder/input alias may escape.
func TestCOWAppendRecordOwnedOutput(t *testing.T) {
	for _, codec := range []BlockCodec{BlockCodecNone, BlockCodecSnappy, BlockCodecLZ4, BlockCodecZSTD} {
		t.Run(fmt.Sprint(codec), func(t *testing.T) {
			want := bytes.Repeat([]byte("owned-record-value"), 300)
			body := want
			var decode COWDecodeFunc
			grouped := codec != BlockCodecNone
			if grouped {
				encoded, err := encodeBlockPayload(codec, want, nil)
				if err != nil {
					t.Fatal(err)
				}
				body = cowTestFrame(0, codec, [][]byte{want}, encoded)
				decoder, err := NewCOWDecoder(0, nil, 1<<20, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
				defer decoder.Close()
				decode = decoder.Decode
			}
			f, ptr, record := cowTestRecord(t, body, grouped, 0)
			shape, err := InspectCOWRecord(f, ptr, cowTestLimits)
			if err != nil {
				t.Fatal(err)
			}
			input, raw := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes)
			prefix := []byte("prefix:")
			dst := make([]byte, len(prefix), len(prefix)+len(want))
			copy(dst, prefix)
			out, err := AppendCOWRecord(f, ptr, shape, true, input, raw, dst, decode)
			if err != nil || !bytes.Equal(out[:len(prefix)], prefix) || !bytes.Equal(out[len(prefix):], want) {
				t.Fatalf("owned append: %d %v", len(out), err)
			}
			clear(input)
			clear(raw)
			if !bytes.Equal(out[len(prefix):], want) {
				t.Fatal("returned decoder/input alias")
			}
			calls := 0
			wrongDecoder := func(FrameHeader, []byte, []byte) ([]byte, error) { calls++; return nil, errors.New("decode failure") }
			if grouped {
				got, err := AppendCOWRecord(f, ptr, shape, true, input, raw, dst, wrongDecoder)
				if err == nil || !bytes.Equal(got, prefix) || calls != 1 {
					t.Fatalf("decode error changed dst: %q %v calls=%d", got, err, calls)
				}
			}
			damaged := append([]byte(nil), record...)
			damaged[len(damaged)-1] ^= 1
			if _, err := f.WriteAt(damaged, 0); err != nil {
				t.Fatal(err)
			}
			calls = 0
			got, err := AppendCOWRecord(f, ptr, shape, true, input, raw, dst, wrongDecoder)
			if !errors.Is(err, ErrCorrupt) || !bytes.Equal(got, prefix) || calls != 0 {
				t.Fatalf("CRC error changed dst or decoded: %q %v calls=%d", got, err, calls)
			}
			if _, err := f.WriteAt(record, 0); err != nil {
				t.Fatal(err)
			}
			got, err = AppendCOWRecord(f, ptr, shape, true, input[:0:0], raw, dst, decode)
			if !errors.Is(err, ErrCOWReadCapacity) || !bytes.Equal(got, prefix) {
				t.Fatalf("capacity error changed dst: %q %v", got, err)
			}
		})
	}
}

func TestCOWMetadataDigestEquivalenceAndTamper(t *testing.T) {
	// Verify split header+prefix digest matches contiguous slice digest across
	// every alignment boundary and detects single-bit flips in either part.
	for headerLen := 0; headerLen <= 32; headerLen++ {
		for prefixLen := 0; prefixLen <= 40; prefixLen++ {
			full := make([]byte, headerLen+prefixLen)
			for i := range full {
				full[i] = byte(i*31 + headerLen*7 + prefixLen*13)
			}
			gotSlice := cowMetadataDigestSlice(full)
			gotParts := cowMetadataDigestParts(full[:headerLen], full[headerLen:])
			if gotSlice != gotParts {
				t.Fatalf("header=%d prefix=%d: slice=%+v parts=%+v", headerLen, prefixLen, gotSlice, gotParts)
			}
			if len(full) > 0 {
				tampered := append([]byte(nil), full...)
				tampered[0] ^= 1
				if cowMetadataDigestSlice(tampered) == gotSlice {
					t.Fatalf("header=%d prefix=%d: bit flip at byte 0 collided", headerLen, prefixLen)
				}
				tampered[0] ^= 1
				tampered[len(tampered)-1] ^= 0x80
				if cowMetadataDigestSlice(tampered) == gotSlice {
					t.Fatalf("header=%d prefix=%d: bit flip at last byte collided", headerLen, prefixLen)
				}
			}
		}
	}
}

func TestInspectCOWLeafRecordPinnedParityAndFaultInjection(t *testing.T) {
	// Build a valid full 4 KiB leaf page and test raw + snappy + lz4 grouped
	// leaf records through both InspectCOWLeafRecord/ReadCOWLeafPage and
	// InspectCOWLeafRecordPinned/ReadCOWLeafPageMapped (mapped + unmapped).
	wantPage := make([]byte, page.PageSize)
	for i := range wantPage {
		wantPage[i] = byte((i*13 + 7) & 0xff)
	}
	for _, tc := range []struct {
		name  string
		codec BlockCodec
	}{
		{name: "raw", codec: BlockCodecNone},
		{name: "snappy", codec: BlockCodecSnappy},
		{name: "lz4", codec: BlockCodecLZ4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			osFile, ptr := cowTestLeafRecord(t, wantPage, tc.codec)
			f := cowOpenManagedLeafForTest(t, osFile.Name(), ptr.FileID)

			var decode COWDecodeFunc
			if tc.codec != BlockCodecNone {
				dec, err := NewCOWBlockDecoder(tc.codec, 256<<10, 256<<10, func(COWDecoderAllocationSizes) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(dec.Close)
				decode = dec.Decode
			}

			wantShape, err := f.InspectCOWLeafRecord(ptr, cowTestLimits)
			if err != nil {
				t.Fatalf("InspectCOWLeafRecord: %v", err)
			}
			hitsBefore := f.mmapReadHits.Load()
			totalHitsBefore := f.totalMmapReadHits()
			pinnedShape, mapped, err := f.InspectCOWLeafRecordPinned(ptr, cowTestLimits)
			if err != nil {
				t.Fatalf("InspectCOWLeafRecordPinned: %v", err)
			}
			if runtime.GOOS != "windows" && mapped == nil {
				t.Fatal("expected non-nil mapped slice on mmap-enabled file")
			}
			if f.mmapReadHits.Load() != hitsBefore {
				t.Fatalf("InspectCOWLeafRecordPinned bumped unstriped mmapReadHits: before=%d after=%d", hitsBefore, f.mmapReadHits.Load())
			}
			if runtime.GOOS != "windows" && f.totalMmapReadHits() != totalHitsBefore+1 {
				t.Fatalf("InspectCOWLeafRecordPinned totalMmapReadHits=%d, want %d", f.totalMmapReadHits(), totalHitsBefore+1)
			}
			// All non-digest fields must match InspectCOWLeafRecord exactly.
			// Mapped borrows omit the metadata digest; unmapped fallbacks (e.g., Windows)
			// delegate to inspectCOWLeafReadAt which retains the digest.
			if mapped != nil && pinnedShape.metadata != (cowMetadataDigest{}) {
				t.Fatalf("mapped InspectCOWLeafRecordPinned unexpectedly populated metadata digest: %+v", pinnedShape.metadata)
			}
			wantNoDigest := wantShape
			wantNoDigest.metadata = cowMetadataDigest{}
			gotNoDigest := pinnedShape
			gotNoDigest.metadata = cowMetadataDigest{}
			if gotNoDigest != wantNoDigest {
				t.Fatalf("pinned shape mismatch:\n got=%+v\nwant=%+v", gotNoDigest, wantNoDigest)
			}

			input := make([]byte, pinnedShape.PayloadBytes())
			raw := make([]byte, pinnedShape.RawBytes)
			dst := make([]byte, page.PageSize)
			// Verify ReadCOWLeafPageMapped copies compressed bytes into payloadScratch
			// (decoderInput) rather than passing a direct mmap alias to decode.
			var sawAlias bool
			wrappedDecode := decode
			if tc.codec != BlockCodecNone {
				wrappedDecode = func(frame FrameHeader, payload, out []byte) ([]byte, error) {
					if mapped != nil && len(payload) > 0 {
						pAddr := uintptr(unsafe.Pointer(&payload[0]))
						mLo := uintptr(unsafe.Pointer(&mapped[0]))
						mHi := uintptr(unsafe.Pointer(&mapped[len(mapped)-1]))
						if pAddr >= mLo && pAddr <= mHi {
							sawAlias = true
						}
					}
					return decode(frame, payload, out)
				}
			}
			got, err := f.ReadCOWLeafPageMapped(ptr, pinnedShape, mapped, input, raw, dst, wrappedDecode)
			if err != nil {
				t.Fatalf("ReadCOWLeafPageMapped: %v", err)
			}
			if sawAlias {
				t.Fatal("decoder received direct mmap alias instead of payloadScratch copy")
			}
			if !bytes.Equal(got, wantPage) {
				t.Fatal("ReadCOWLeafPageMapped returned wrong page bytes")
			}
			if f.mmapReadHits.Load() != hitsBefore {
				t.Fatalf("ReadCOWLeafPageMapped bumped unstriped mmapReadHits: before=%d after=%d", hitsBefore, f.mmapReadHits.Load())
			}
			if runtime.GOOS != "windows" && f.totalMmapReadHits() != totalHitsBefore+2 {
				t.Fatalf("ReadCOWLeafPageMapped totalMmapReadHits=%d, want %d", f.totalMmapReadHits(), totalHitsBefore+2)
			}

			// Scratch capacity error must still be enforced.
			if _, err := f.ReadCOWLeafPageMapped(ptr, pinnedShape, mapped, input[:0:0], raw, dst, decode); !errors.Is(err, ErrCOWReadCapacity) {
				t.Fatalf("short payloadScratch err=%v, want ErrCOWReadCapacity", err)
			}
			// Corrupt CRC in a copied mapped slice must fail with ErrCorrupt.
			if mapped != nil {
				corrupt := append([]byte(nil), mapped...)
				corrupt[len(corrupt)-1] ^= 0xff
				if _, err := f.ReadCOWLeafPageMapped(ptr, pinnedShape, corrupt, input, raw, dst, decode); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("corrupt mapped slice err=%v, want ErrCorrupt", err)
				}
			}
			// Limit rejection parity between InspectCOWLeafRecord and InspectCOWLeafRecordPinned.
			tight := COWReadLimits{MaxRecordBytes: 1, MaxRawBytes: 1, MaxValueBytes: 1}
			if _, _, err := f.InspectCOWLeafRecordPinned(ptr, tight); !errors.Is(err, ErrCOWReadCapacity) {
				t.Fatalf("tight limits err=%v, want ErrCOWReadCapacity", err)
			}

			// Unmapped fallback (fault-injection path): mapped == nil and ReadCOWLeafPageMapped falls back cleanly.
			withMappedLeafSealedBudget(t, 0)
			unmappedMgr, err := NewManager(filepath.Dir(osFile.Name()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := unmappedMgr.Close(); err != nil {
					t.Error(err)
				}
			})
			unmapped, err := unmappedMgr.fileFor(ptr.FileID)
			if err != nil {
				t.Fatal(err)
			}
			uShape, uMapped, err := unmapped.InspectCOWLeafRecordPinned(ptr, cowTestLimits)
			if err != nil {
				t.Fatalf("unmapped InspectCOWLeafRecordPinned: %v", err)
			}
			if uMapped != nil {
				t.Fatal("expected nil mapped slice when mmap is disabled")
			}
			uGot, err := unmapped.ReadCOWLeafPageMapped(ptr, uShape, uMapped, input, raw, dst, decode)
			if err != nil || !bytes.Equal(uGot, wantPage) {
				t.Fatalf("unmapped ReadCOWLeafPageMapped: err=%v eq=%v", err, bytes.Equal(uGot, wantPage))
			}
		})
	}
}
