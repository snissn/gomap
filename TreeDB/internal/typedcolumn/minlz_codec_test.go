package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/minio/minlz"
	"github.com/snissn/compress/s2"
)

func TestMinLZCompressionEnumStability(t *testing.T) {
	if CompressionNone != 0 {
		t.Fatalf("CompressionNone=%d want 0", CompressionNone)
	}
	if CompressionSnappy != 1 {
		t.Fatalf("CompressionSnappy=%d want 1", CompressionSnappy)
	}
	if CompressionLZ4 != 2 {
		t.Fatalf("CompressionLZ4=%d want 2", CompressionLZ4)
	}
	if CompressionZSTD != 3 {
		t.Fatalf("CompressionZSTD=%d want 3", CompressionZSTD)
	}
	if CompressionZSTDDict != 4 {
		t.Fatalf("CompressionZSTDDict=%d want 4", CompressionZSTDDict)
	}
	if CompressionMinLZ != 5 {
		t.Fatalf("CompressionMinLZ=%d want 5", CompressionMinLZ)
	}
	if got := CompressionMinLZ.String(); got != "minlz" {
		t.Fatalf("CompressionMinLZ.String()=%q want %q", got, "minlz")
	}
}

func TestMinLZGranuleRoundTripBufferReuseAndRace(t *testing.T) {
	builder := NewGranuleBuilder(Config{
		Encoding:    EncodingDeltaVarint,
		Compression: CompressionMinLZ,
	})

	sizes := []int{256, 1024, 4096, 8192, 512}
	granules := make([]EncodedGranule, 0, len(sizes))
	expected := make([][]int64, 0, len(sizes))
	for idx, n := range sizes {
		vals := make([]int64, n)
		base := int64(1725500000000000 + idx*100000)
		for i := range vals {
			vals[i] = base + int64(i)*1000 + int64(i%7)
		}
		g, err := builder.BuildInt64(vals)
		if err != nil {
			t.Fatalf("BuildInt64(n=%d): %v", n, err)
		}
		if g.Compression != CompressionMinLZ {
			t.Fatalf("BuildInt64(n=%d): actual compression=%s want minlz (raw=%d stored=%d)", n, g.Compression, g.RawBytes, g.StoredBytes)
		}
		if g.StoredBytes >= g.RawBytes {
			t.Fatalf("BuildInt64(n=%d): stored=%d want < raw=%d", n, g.StoredBytes, g.RawBytes)
		}
		// Clone payload because GranuleBuilder reuses its scratch buffer across calls.
		granules = append(granules, cloneTypedColumnGranule(g))
		expected = append(expected, vals)
	}

	// Sequential buffer reuse on a single GranuleReader.
	var reader GranuleReader
	for i, g := range granules {
		got, err := reader.DecodeInt64(g)
		if err != nil {
			t.Fatalf("DecodeInt64[%d]: %v", i, err)
		}
		if !slices.Equal(got, expected[i]) {
			t.Fatalf("DecodeInt64[%d] mismatch", i)
		}
	}

	// Concurrent readers under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var r GranuleReader
			for iter := 0; iter < 16; iter++ {
				idx := (id + iter) % len(granules)
				got, err := r.DecodeInt64(granules[idx])
				if err != nil {
					errCh <- err
					return
				}
				if !slices.Equal(got, expected[idx]) {
					errCh <- fmt.Errorf("worker %d: decoded granule %d values mismatch", id, idx)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent MinLZ decode failed: %v", err)
		}
	}
}

func TestMinLZCorruptAndOOMPayloadsFailClosed(t *testing.T) {
	base := mustBuildKeptCompressedDeltaGranule(t, CompressionMinLZ)

	// Construct a valid Snappy (non-MinLZ) block of the same decoded length.
	rawPayload, err := decompressPayload(base)
	if err != nil {
		t.Fatalf("decompressPayload(base): %v", err)
	}
	snappyPayload := s2.EncodeSnappy(nil, rawPayload)

	// Construct a malicious MinLZ header advertising a huge decoded length (1 GiB).
	var oomHeader [binary.MaxVarintLen64 + 4]byte
	n := binary.PutUvarint(oomHeader[:], 1<<30)
	oomPayload := append([]byte{0x00}, oomHeader[:n]...)
	// Also test a valid MinLZ frame whose declared length does not match section RawBytes.
	largerRaw := make([]byte, len(rawPayload)+64)
	copy(largerRaw, rawPayload)
	largerMinLZ, err := minlz.Encode(nil, largerRaw, minlz.LevelFastestSIMD)
	if err != nil {
		t.Fatalf("minlz.Encode(largerRaw): %v", err)
	}

	cases := []struct {
		name    string
		payload []byte
		rawLen  int
	}{
		{name: "empty", payload: nil, rawLen: base.RawBytes},
		{name: "truncated", payload: append([]byte(nil), base.Payload[:len(base.Payload)/2]...), rawLen: base.RawBytes},
		{name: "corrupt_all_ff", payload: bytesRepeat(0xff, len(base.Payload)), rawLen: base.RawBytes},
		{name: "non_minlz_snappy", payload: snappyPayload, rawLen: base.RawBytes},
		{name: "oom_varint_header", payload: oomPayload, rawLen: base.RawBytes},
		{name: "decoded_len_mismatch", payload: largerMinLZ, rawLen: base.RawBytes},
	}

	for _, tc := range cases {
		t.Run("granule/"+tc.name, func(t *testing.T) {
			g := cloneTypedColumnGranule(base)
			g.RawBytes = tc.rawLen
			g.CodecReport.RawBytes = tc.rawLen
			g = typedColumnGranuleWithPayload(g, tc.payload)
			var reader GranuleReader
			if _, err := reader.DecodeInt64(g); err == nil {
				t.Fatalf("expected error for corrupt MinLZ granule %s", tc.name)
			}
		})
		t.Run("section/"+tc.name, func(t *testing.T) {
			section := ColumnPartImageSection{
				Kind:        ColumnPartImageSectionDictionaries,
				Compression: CompressionMinLZ,
				Length:      len(tc.payload),
				RawBytes:    tc.rawLen,
			}
			if _, err := sectionPayloadBytesWithKnownRawLength(section, tc.payload, tc.rawLen, maxCompressedDictionarySectionRawBytes, "dictionaries"); err == nil {
				t.Fatalf("expected error for corrupt MinLZ section %s", tc.name)
			}
		})
	}
}

func TestMinLZColumnPartImageSectionsRoundTrip(t *testing.T) {
	const rows = 4096
	ids := make([]int64, rows)
	ts := make([]int64, rows)
	codes := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i + 1)
		ts[i] = 1725500000000000 + int64(i)*1000
		codes[i] = int64(i % 16)
	}

	opts := Options{
		SchemaMode: ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionMinLZ, CompressionSet: true},
			{Name: "ts", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionMinLZ, CompressionSet: true},
			{Name: "kind", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionMinLZ, CompressionSet: true, Cardinality: 128},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "ts", Direction: SortKeyAsc}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 1024},
	}
	batch := Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":   ids,
			"ts":   ts,
			"kind": codes,
		},
	}

	part, err := BuildColumnPart(1, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	dict := make(map[string]int64, 128)
	for i := 0; i < 128; i++ {
		dict[strings.Repeat("app.bsky.feed.post.", 4)+string(rune('a'+(i%26)))+string(rune('0'+(i%10)))] = int64(i)
	}

	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:       map[string]map[string]int64{"kind": dict},
		SectionCompression: CompressionMinLZ,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	parsed, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}

	sawMinLZColumnData := false
	sawMinLZSection := false
	for _, sec := range parsed.Sections {
		if sec.Compression == CompressionMinLZ {
			if sec.Kind == ColumnPartImageSectionColumnData {
				sawMinLZColumnData = true
			} else {
				sawMinLZSection = true
			}
		}
	}
	if !sawMinLZColumnData {
		t.Fatalf("expected at least one MinLZ-compressed column data section")
	}
	if !sawMinLZSection {
		t.Fatalf("expected at least one MinLZ-compressed metadata/locator/dictionary section")
	}

	reconstructed, err := ColumnPartFromImage(parsed)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	var reader GranuleReader
	gotIDs := make([]int64, 0, rows)
	for _, b := range reconstructed.Columns["id"].Blocks {
		vals, err := reader.DecodeInt64(b.Granule)
		if err != nil {
			t.Fatalf("DecodeInt64(id): %v", err)
		}
		gotIDs = append(gotIDs, vals...)
	}
	if !slices.Equal(gotIDs, ids) {
		t.Fatalf("id column round-trip mismatch")
	}
	gotTS := make([]int64, 0, rows)
	for _, b := range reconstructed.Columns["ts"].Blocks {
		vals, err := reader.DecodeInt64(b.Granule)
		if err != nil {
			t.Fatalf("DecodeInt64(ts): %v", err)
		}
		gotTS = append(gotTS, vals...)
	}
	if !slices.Equal(gotTS, ts) {
		t.Fatalf("ts column round-trip mismatch")
	}
	gotDicts, err := parsed.Dictionaries()
	if err != nil {
		t.Fatalf("Dictionaries: %v", err)
	}
	if len(gotDicts["kind"]) != len(dict) {
		t.Fatalf("decoded dict len=%d want %d", len(gotDicts["kind"]), len(dict))
	}
}

func bytesRepeat(b byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return out
}
