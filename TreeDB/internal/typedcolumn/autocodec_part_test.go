package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"sync"
	"testing"
)

// ac2MakeMinLZFriendlyInt64 produces raw int64 runs of repeated pseudo-random
// 64-bit values: LZ77 (MinLZ) collapses the runs to ~20% of raw while the
// high-entropy distinct literals keep ZSTD savings < 12% under AutoCodecBalanced.
func ac2MakeMinLZFriendlyInt64(n int) []int64 {
	vals := make([]int64, n)
	state := uint64(0x9e3779b97f4a7c15)
	for i := 0; i < n; {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		val := int64(state)
		runLen := 5 + int(state%6) // 5..10 identical values
		for j := 0; j < runLen && i < n; j++ {
			vals[i] = val
			i++
		}
	}
	return vals
}

// ac2MakeZSTDFriendlyCodes produces uint32 dictionary codes with a skewed,
// non-trivial symbol distribution where MinLZ shrinks the payload moderately
// (<= 60% of raw on Speed, or moderate ratio) while ZSTD's entropy coding beats
// MinLZ by well over 12% (and under Balanced upgrades to CompressionZSTD).
func ac2MakeZSTDFriendlyCodes(n int) ([]int64, uint32) {
	rng := rand.New(rand.NewSource(723801))
	const card = 64
	vals := make([]int64, n)
	// Strongly skewed distribution over 64 symbols: byte-aligned 1-byte codes
	// have many short/non-repeating transitions that LZ77 (MinLZ) struggles to
	// match, while ZSTD FSE/Huffman entropy coding shrinks them substantially.
	for i := 0; i < n; i++ {
		r := rng.Intn(1000)
		switch {
		case r < 520:
			vals[i] = int64(r % 2)
		case r < 800:
			vals[i] = int64(2 + (r % 6))
		case r < 950:
			vals[i] = int64(8 + (r % 16))
		default:
			vals[i] = int64(24 + (r % (card - 24)))
		}
	}
	return vals, card
}

// ac2MakeSpeedVsBalancedInt64 builds a payload where MinLZ shrinks to <= 60%
// of raw (so AutoCodecSpeed fast-accepts MinLZ without trying ZSTD) while ZSTD
// beats MinLZ by >= 12% (so AutoCodecBalanced upgrades to ZSTD).
func ac2MakeSpeedVsBalancedCodes(n int) ([]int64, uint32) {
	rng := rand.New(rand.NewSource(723802))
	const card = 256
	vals := make([]int64, n)
	// Mixture of repeated 16-row motifs (giving MinLZ <= 60% of raw) interleaved
	// with skewed entropy-dominated symbols (giving ZSTD > 12% extra savings).
	motif := [16]int64{0, 1, 0, 2, 0, 1, 3, 0, 0, 1, 2, 0, 4, 0, 1, 0}
	for i := 0; i < n; i++ {
		if (i/16)%2 == 0 {
			vals[i] = motif[i%16]
		} else {
			r := rng.Intn(100)
			switch {
			case r < 55:
				vals[i] = int64(r % 3)
			case r < 85:
				vals[i] = int64(3 + (r % 9))
			default:
				vals[i] = int64(12 + (r % 32))
			}
		}
	}
	return vals, card
}

func ac2MakeIncompressibleInt64(n int, seed int64) []int64 {
	rng := rand.New(rand.NewSource(seed))
	vals := make([]int64, n)
	for i := 0; i < n; i++ {
		vals[i] = int64(rng.Uint64())
	}
	return vals
}

func TestAutoCodecPartMixedCompressibilityLockAndImageDecode(t *testing.T) {
	const (
		rowsPerGranule = 2048
		granules       = 4
		totalRows      = rowsPerGranule * granules
		vecDims        = 4
	)

	ids := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(1000 + i)
	}
	minlzFriendly := ac2MakeMinLZFriendlyInt64(totalRows)
	zstdFriendly, card := ac2MakeZSTDFriendlyCodes(totalRows)
	incompressible := ac2MakeIncompressibleInt64(totalRows, 723803)
	pinnedLZ4 := ac2MakeMinLZFriendlyInt64(totalRows)
	vecs := make([]float32, totalRows*vecDims)
	for i := range vecs {
		vecs[i] = float32(i%17) * 0.25
	}

	// Verify fixture codec expectations directly with EncodeAutoBlock so the test
	// asserts genuine mixed MinLZ + ZSTD + None outcomes.
	gb := NewGranuleBuilder(Config{Encoding: EncodingRawInt64, Compression: CompressionNone})
	gMinLZ, err := gb.BuildInt64(minlzFriendly[:rowsPerGranule])
	if err != nil {
		t.Fatalf("BuildInt64(minlzFriendly): %v", err)
	}
	wantMinLZCodec, _, err := EncodeAutoBlock(nil, gMinLZ.Payload, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(minlzFriendly): %v", err)
	}
	if wantMinLZCodec != CompressionMinLZ {
		t.Fatalf("minlzFriendly fixture chose %s, want %s", wantMinLZCodec, CompressionMinLZ)
	}

	gbCodes := NewGranuleBuilder(Config{Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone})
	codesU32 := make([]uint32, rowsPerGranule)
	for i := 0; i < rowsPerGranule; i++ {
		codesU32[i] = uint32(zstdFriendly[i])
	}
	gZSTD, err := gbCodes.BuildUint32Codes(codesU32, card)
	if err != nil {
		t.Fatalf("BuildUint32Codes(zstdFriendly): %v", err)
	}
	wantZSTDCodec, _, err := EncodeAutoBlock(nil, gZSTD.Payload, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(zstdFriendly): %v", err)
	}
	if wantZSTDCodec != CompressionZSTD {
		t.Fatalf("zstdFriendly fixture chose %s, want %s", wantZSTDCodec, CompressionZSTD)
	}

	opts := Options{
		SchemaVersion: 7,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "minlz_col", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
			{Name: "zstd_col", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: card},
			{Name: "raw_col", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
			{Name: "pinned_lz4", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionLZ4, CompressionSet: true},
			{Name: "vec", Type: ColumnTypeFloat32Vector, Encoding: EncodingRawFloat32Vector, FixedWidthElements: vecDims},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rowsPerGranule},
		Compression: ColumnCompressionPolicy{
			AutoCodec:        true,
			AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced},
		},
	}
	batch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":         ids,
			"minlz_col":  minlzFriendly,
			"zstd_col":   zstdFriendly,
			"raw_col":    incompressible,
			"pinned_lz4": pinnedLZ4,
		},
		Float32Vectors: map[string][]float32{
			"vec": vecs,
		},
	}

	part, err := BuildColumnPart(42, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	if got := part.Columns["minlz_col"].Definition.Compression; got != CompressionMinLZ {
		t.Fatalf("minlz_col locked compression=%s want %s", got, CompressionMinLZ)
	}
	if got := part.Columns["zstd_col"].Definition.Compression; got != CompressionZSTD {
		t.Fatalf("zstd_col locked compression=%s want %s", got, CompressionZSTD)
	}
	if got := part.Columns["raw_col"].Definition.Compression; got != CompressionNone {
		t.Fatalf("raw_col locked compression=%s want %s", got, CompressionNone)
	}
	if got := part.Columns["pinned_lz4"].Definition.Compression; got != CompressionLZ4 {
		t.Fatalf("pinned_lz4 compression=%s want %s", got, CompressionLZ4)
	}
	if got := part.Columns["vec"].Definition.Compression; got != CompressionNone {
		t.Fatalf("vec compression=%s want %s", got, CompressionNone)
	}

	// Every block in each column must match the column's locked concrete codec or CompressionNone.
	for name, col := range part.Columns {
		for bi, blk := range col.Blocks {
			if blk.Descriptor.Compression != col.Definition.Compression && blk.Descriptor.Compression != CompressionNone {
				t.Fatalf("column %s block %d compression=%s mismatches locked=%s", name, bi, blk.Descriptor.Compression, col.Definition.Compression)
			}
		}
	}

	// Build image with SectionAutoCodec enabled (including dictionaries + pruning).
	dicts := map[string]map[string]int64{
		"zstd_col": make(map[string]int64, card),
	}
	for c := 0; c < int(card); c++ {
		dicts["zstd_col"][string(bytes.Repeat([]byte{'a' + byte(c%26)}, 32))+string(rune('0'+c%10))] = int64(c)
	}
	imgOpts := ColumnPartImageOptions{
		Dictionaries:            dicts,
		SectionAutoCodec:        true,
		SectionAutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced},
	}
	image, err := BuildColumnPartImage(part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	// PrepareColumnPartImage + Finalize must match BuildColumnPartImage byte-for-byte.
	partForPrepare, err := BuildColumnPart(1, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart(prepare): %v", err)
	}
	prepared, err := PrepareColumnPartImage(partForPrepare, imgOpts)
	if err != nil {
		t.Fatalf("PrepareColumnPartImage: %v", err)
	}
	finalized, err := prepared.Finalize(42)
	if err != nil {
		t.Fatalf("PreparedColumnPartImage.Finalize: %v", err)
	}
	if !bytes.Equal(finalized.Bytes, image.Bytes) {
		t.Fatalf("PreparedColumnPartImage.Finalize bytes differ from BuildColumnPartImage (%d vs %d)", len(finalized.Bytes), len(image.Bytes))
	}

	// Verify whole-image dictionary section persisted a concrete wire codec in {None, MinLZ, ZSTD}.
	var sawDictSection bool
	for _, sec := range image.Sections {
		if sec.Kind == ColumnPartImageSectionDictionaries {
			sawDictSection = true
			switch sec.Compression {
			case CompressionNone, CompressionMinLZ, CompressionZSTD:
			default:
				t.Fatalf("dictionary section compression=%s not in {none, minlz, zstd}", sec.Compression)
			}
			if sec.Compression == CompressionNone {
				t.Fatalf("expected compressible dictionary section to compress under SectionAutoCodec")
			}
		}
	}
	if !sawDictSection {
		t.Fatalf("missing dictionary section in image")
	}

	// Reopen via strict part_image_decode validation + WithImagePayloads.
	parsed, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	decoded, err := ColumnPartFromImage(parsed)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	if _, err := part.WithImagePayloads(parsed); err != nil {
		t.Fatalf("WithImagePayloads: %v", err)
	}

	if decoded.Columns["minlz_col"].Definition.Compression != CompressionMinLZ {
		t.Fatalf("decoded minlz_col compression=%s want %s", decoded.Columns["minlz_col"].Definition.Compression, CompressionMinLZ)
	}
	if decoded.Columns["zstd_col"].Definition.Compression != CompressionZSTD {
		t.Fatalf("decoded zstd_col compression=%s want %s", decoded.Columns["zstd_col"].Definition.Compression, CompressionZSTD)
	}
	if decoded.Columns["raw_col"].Definition.Compression != CompressionNone {
		t.Fatalf("decoded raw_col compression=%s want %s", decoded.Columns["raw_col"].Definition.Compression, CompressionNone)
	}

	// Verify full projected scan equality after decode.
	scanRes, err := decoded.NewScanner().ScanProjected([]string{"id", "minlz_col", "zstd_col", "raw_col", "pinned_lz4"})
	if err != nil {
		t.Fatalf("ScanProjected: %v", err)
	}
	if scanRes.Rows != totalRows {
		t.Fatalf("scanned rows=%d want %d", scanRes.Rows, totalRows)
	}
	for i := 0; i < totalRows; i++ {
		if scanRes.Columns["id"][i] != ids[i] ||
			scanRes.Columns["minlz_col"][i] != minlzFriendly[i] ||
			scanRes.Columns["zstd_col"][i] != zstdFriendly[i] ||
			scanRes.Columns["raw_col"][i] != incompressible[i] ||
			scanRes.Columns["pinned_lz4"][i] != pinnedLZ4[i] {
			t.Fatalf("decoded mismatch at row %d", i)
		}
	}
}

func TestAutoCodecPartFirstGranuleIncompressibleThenLaterGranuleLocks(t *testing.T) {
	const (
		rowsPerGranule = 2048
		totalRows      = rowsPerGranule * 4
	)
	ids := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i + 1)
	}
	// Granule 0: incompressible random int64s -> CompressionNone (stays unlocked).
	// Granule 1: compressible repetitive int64s -> locks column codec.
	// Granule 2: incompressible random int64s -> per-granule CompressionNone fallback.
	// Granule 3: compressible repetitive int64s -> uses locked codec.
	mixed := make([]int64, totalRows)
	copy(mixed[0:rowsPerGranule], ac2MakeIncompressibleInt64(rowsPerGranule, 723811))
	for i := rowsPerGranule; i < 2*rowsPerGranule; i++ {
		mixed[i] = int64((i % 4) * 100)
	}
	copy(mixed[2*rowsPerGranule:3*rowsPerGranule], ac2MakeIncompressibleInt64(rowsPerGranule, 723812))
	for i := 3 * rowsPerGranule; i < 4*rowsPerGranule; i++ {
		mixed[i] = int64((i % 4) * 100)
	}

	part, err := BuildColumnPart(99, Options{
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "mixed", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rowsPerGranule},
		Compression: ColumnCompressionPolicy{
			AutoCodec:        true,
			AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced},
		},
	}, Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":    ids,
			"mixed": mixed,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	col := part.Columns["mixed"]
	locked := col.Definition.Compression
	if locked != CompressionMinLZ && locked != CompressionZSTD {
		t.Fatalf("mixed locked compression=%s want MinLZ or ZSTD", locked)
	}
	if len(col.Blocks) != 4 {
		t.Fatalf("mixed blocks=%d want 4", len(col.Blocks))
	}
	if col.Blocks[0].Descriptor.Compression != CompressionNone {
		t.Fatalf("block 0 compression=%s want none", col.Blocks[0].Descriptor.Compression)
	}
	if col.Blocks[1].Descriptor.Compression != locked {
		t.Fatalf("block 1 compression=%s want %s", col.Blocks[1].Descriptor.Compression, locked)
	}
	if col.Blocks[2].Descriptor.Compression != CompressionNone {
		t.Fatalf("block 2 compression=%s want none", col.Blocks[2].Descriptor.Compression)
	}
	if col.Blocks[3].Descriptor.Compression != locked {
		t.Fatalf("block 3 compression=%s want %s", col.Blocks[3].Descriptor.Compression, locked)
	}

	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		SectionAutoCodec:        true,
		SectionAutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	parsed, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	decoded, err := ColumnPartFromImage(parsed)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	scanRes, err := decoded.NewScanner().ScanProjected([]string{"id", "mixed"})
	if err != nil {
		t.Fatalf("ScanProjected: %v", err)
	}
	for i := 0; i < totalRows; i++ {
		if scanRes.Columns["mixed"][i] != mixed[i] {
			t.Fatalf("row %d got=%d want=%d", i, scanRes.Columns["mixed"][i], mixed[i])
		}
	}
}

func TestAutoCodecPartSpeedVsBalancedProfile(t *testing.T) {
	const totalRows = 4096
	ids := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i + 1)
	}
	codes, card := ac2MakeSpeedVsBalancedCodes(totalRows)

	buildWith := func(profile AutoCodecProfile) Compression {
		part, err := BuildColumnPart(10, Options{
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{Name: "codes", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: card},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
			Compression: ColumnCompressionPolicy{
				AutoCodec:        true,
				AutoCodecOptions: AutoCodecOptions{Profile: profile},
			},
		}, Batch{
			Rows: totalRows,
			Columns: map[string][]int64{
				"id":    ids,
				"codes": codes,
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart(%s): %v", profile, err)
		}
		return part.Columns["codes"].Definition.Compression
	}

	speedCodec := buildWith(AutoCodecSpeed)
	balancedCodec := buildWith(AutoCodecBalanced)
	if speedCodec != CompressionMinLZ {
		t.Fatalf("AutoCodecSpeed chose %s, want %s", speedCodec, CompressionMinLZ)
	}
	if balancedCodec != CompressionZSTD {
		t.Fatalf("AutoCodecBalanced chose %s, want %s", balancedCodec, CompressionZSTD)
	}
}

func TestAutoCodecPartAndImageInvalidOptionsFailClosed(t *testing.T) {
	if _, err := ParseAutoCodecProfile("bogus"); err == nil {
		t.Fatal("expected ParseAutoCodecProfile(bogus) to fail")
	}
	for _, tc := range []struct {
		raw  string
		want AutoCodecProfile
	}{
		{"", AutoCodecBalanced},
		{"balanced", AutoCodecBalanced},
		{" SPEED ", AutoCodecSpeed},
		{"Density", AutoCodecDensity},
	} {
		got, err := ParseAutoCodecProfile(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("ParseAutoCodecProfile(%q) = (%v, %v) want (%v, nil)", tc.raw, got, err, tc.want)
		}
	}

	_, err := NewColumnPartBuilder(Options{
		Columns:           []ColumnDefinition{{Name: "id", Type: ColumnTypeInt64}},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		Compression: ColumnCompressionPolicy{
			AutoCodec:        true,
			AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecProfile(99)},
		},
	})
	if err == nil {
		t.Fatal("expected invalid AutoCodecOptions profile to fail NewColumnPartBuilder")
	}

	part, err := BuildColumnPart(1, Options{
		Columns:           []ColumnDefinition{{Name: "id", Type: ColumnTypeInt64}},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
	}, Batch{Rows: 4, Columns: map[string][]int64{"id": {1, 2, 3, 4}}})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	if _, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		SectionAutoCodec:        true,
		SectionAutoCodecOptions: AutoCodecOptions{Profile: AutoCodecProfile(77)},
	}); err == nil {
		t.Fatal("expected invalid SectionAutoCodecOptions to fail BuildColumnPartImage")
	}
	if _, err := PrepareColumnPartImage(part, ColumnPartImageOptions{
		SectionAutoCodec:        true,
		SectionAutoCodecOptions: AutoCodecOptions{MinCompressBytes: -1},
	}); err == nil {
		t.Fatal("expected invalid SectionAutoCodecOptions to fail PrepareColumnPartImage")
	}
}

func TestAutoCodecPartBuilderReuseAndRace(t *testing.T) {
	const totalRows = 2048
	ids := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i + 1)
	}
	zstdVals, _ := ac2MakeZSTDFriendlyCodes(totalRows)
	minlzVals := ac2MakeMinLZFriendlyInt64(totalRows)

	opts := Options{
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "c", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec:        true,
			AutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced},
		},
	}

	// Reusing the same builder must not leak locked codecs from part 1 into part 2.
	builder, err := NewColumnPartBuilder(opts)
	if err != nil {
		t.Fatalf("NewColumnPartBuilder: %v", err)
	}
	p1, err := builder.Build(1, Batch{Rows: totalRows, Columns: map[string][]int64{"id": ids, "c": zstdVals}})
	if err != nil {
		t.Fatalf("Build(p1): %v", err)
	}
	p2, err := builder.Build(2, Batch{Rows: totalRows, Columns: map[string][]int64{"id": ids, "c": minlzVals}})
	if err != nil {
		t.Fatalf("Build(p2): %v", err)
	}
	if p1.Columns["c"].Definition.Compression != CompressionZSTD {
		t.Fatalf("p1 codec=%s want zstd", p1.Columns["c"].Definition.Compression)
	}
	if p2.Columns["c"].Definition.Compression != CompressionMinLZ {
		t.Fatalf("p2 codec=%s want minlz (builder leaked locked codec from p1)", p2.Columns["c"].Definition.Compression)
	}

	// Concurrent independent part builds + image builds under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			p, err := BuildColumnPart(id, opts, Batch{Rows: totalRows, Columns: map[string][]int64{"id": ids, "c": zstdVals}})
			if err != nil {
				errCh <- err
				return
			}
			img, err := BuildColumnPartImage(p, ColumnPartImageOptions{
				SectionAutoCodec:        true,
				SectionAutoCodecOptions: AutoCodecOptions{Profile: AutoCodecBalanced},
			})
			if err != nil {
				errCh <- err
				return
			}
			parsed, err := ParseColumnPartImage(img.Bytes)
			if err != nil {
				errCh <- err
				return
			}
			if _, err := ColumnPartFromImage(parsed); err != nil {
				errCh <- err
			}
		}(uint64(w + 10))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent autocodec build/decode: %v", err)
		}
	}
}

func TestAutoCodecPartImageHeaderProfileRoundTrip(t *testing.T) {
	const totalRows = 1024
	ids := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i + 1)
	}
	vals := ac2MakeMinLZFriendlyInt64(totalRows)
	batch := Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id": ids,
			"v":  vals,
		},
	}

	cases := []struct {
		name            string
		partAuto        bool
		partProfile     AutoCodecProfile
		sectionAuto     bool
		sectionProfile  AutoCodecProfile
		wantProfile     string
		wantHeaderFlags uint16
	}{
		{
			name:            "autocodec_off",
			partAuto:        false,
			sectionAuto:     false,
			wantProfile:     "",
			wantHeaderFlags: 0,
		},
		{
			name:            "speed",
			partAuto:        true,
			partProfile:     AutoCodecSpeed,
			sectionAuto:     true,
			sectionProfile:  AutoCodecSpeed,
			wantProfile:     AutoCodecSpeed.String(),
			wantHeaderFlags: columnPartImageFlagAutoCodecProfileSpeed,
		},
		{
			name:            "balanced",
			partAuto:        true,
			partProfile:     AutoCodecBalanced,
			sectionAuto:     true,
			sectionProfile:  AutoCodecBalanced,
			wantProfile:     AutoCodecBalanced.String(),
			wantHeaderFlags: columnPartImageFlagAutoCodecProfileBalanced,
		},
		{
			name:            "density",
			partAuto:        true,
			partProfile:     AutoCodecDensity,
			sectionAuto:     true,
			sectionProfile:  AutoCodecDensity,
			wantProfile:     AutoCodecDensity.String(),
			wantHeaderFlags: columnPartImageFlagAutoCodecProfileDensity,
		},
		{
			name:            "section_only_density",
			partAuto:        false,
			sectionAuto:     true,
			sectionProfile:  AutoCodecDensity,
			wantProfile:     AutoCodecDensity.String(),
			wantHeaderFlags: columnPartImageFlagAutoCodecProfileDensity,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := Options{
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
					{Name: "v", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
				Compression: ColumnCompressionPolicy{
					AutoCodec:        tc.partAuto,
					AutoCodecOptions: AutoCodecOptions{Profile: tc.partProfile},
				},
			}
			imgOpts := ColumnPartImageOptions{
				SectionAutoCodec:        tc.sectionAuto,
				SectionAutoCodecOptions: AutoCodecOptions{Profile: tc.sectionProfile},
			}

			partDirect, err := BuildColumnPart(111, opts, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart(direct): %v", err)
			}
			imgDirect, err := BuildColumnPartImage(partDirect, imgOpts)
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			if imgDirect.AutoCodecProfile != tc.wantProfile {
				t.Fatalf("direct AutoCodecProfile=%q want %q", imgDirect.AutoCodecProfile, tc.wantProfile)
			}
			gotFlags := binary.LittleEndian.Uint16(imgDirect.Bytes[6:8])
			if gotFlags != tc.wantHeaderFlags {
				t.Fatalf("header flags=0x%04x want 0x%04x", gotFlags, tc.wantHeaderFlags)
			}

			// Full parse round-trip.
			parsedFull, err := ParseColumnPartImage(imgDirect.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			if parsedFull.AutoCodecProfile != tc.wantProfile {
				t.Fatalf("parsed full AutoCodecProfile=%q want %q", parsedFull.AutoCodecProfile, tc.wantProfile)
			}

			// Manifest-only parse round-trip.
			manifestLen, err := ColumnPartImageManifestLength(imgDirect.Bytes[:ColumnPartImageManifestHeaderBytes])
			if err != nil {
				t.Fatalf("ColumnPartImageManifestLength: %v", err)
			}
			parsedManifest, err := ParseColumnPartImageManifest(imgDirect.Bytes[:manifestLen], len(imgDirect.Bytes))
			if err != nil {
				t.Fatalf("ParseColumnPartImageManifest: %v", err)
			}
			if parsedManifest.AutoCodecProfile != tc.wantProfile {
				t.Fatalf("parsed manifest AutoCodecProfile=%q want %q", parsedManifest.AutoCodecProfile, tc.wantProfile)
			}

			// PrepareColumnPartImage + Finalize parity (different PartID).
			partPrep, err := BuildColumnPart(1, opts, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart(prep): %v", err)
			}
			prepared, err := PrepareColumnPartImage(partPrep, imgOpts)
			if err != nil {
				t.Fatalf("PrepareColumnPartImage: %v", err)
			}
			imgFinal, err := prepared.Finalize(111)
			if err != nil {
				t.Fatalf("Finalize: %v", err)
			}
			if imgFinal.AutoCodecProfile != tc.wantProfile {
				t.Fatalf("finalized AutoCodecProfile=%q want %q", imgFinal.AutoCodecProfile, tc.wantProfile)
			}
			if !bytes.Equal(imgFinal.Bytes, imgDirect.Bytes) {
				t.Fatalf("Finalize bytes differ from BuildColumnPartImage bytes for %s", tc.name)
			}
		})
	}
}
