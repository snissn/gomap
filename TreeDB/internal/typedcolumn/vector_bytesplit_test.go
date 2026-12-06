package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/snissn/compress/zstd"
)

func TestByteSplitFloat32VectorBitExactRoundTrip(t *testing.T) {
	special := []uint32{
		0x00000000, // +0.0
		0x80000000, // -0.0
		0x00000001, // smallest positive subnormal
		0x80000001, // smallest negative subnormal
		0x007fffff, // largest subnormal
		0x7f800000, // +Inf
		0xff800000, // -Inf
		0x7fc00001, // quiet NaN with payload 1
		0xffc01234, // negative quiet NaN with payload
		0x7f800001, // signaling NaN with payload
		0x3f800000, // 1.0
		0xbf800000, // -1.0
		0x3e200000, // 0.15625
	}

	shapes := []struct {
		name string
		rows int
		dims int
	}{
		{"1x1", 1, 1},
		{"1x3_odd", 1, 3},
		{"3x5_odd", 3, 5},
		{"7x13_specials", 7, 13},
		{"64x128_embeddings", 64, 128},
	}
	compressions := []Compression{CompressionNone, CompressionLZ4, CompressionZSTD}

	var builder GranuleBuilder
	var reader GranuleReader
	var dst []float32

	for _, sh := range shapes {
		n := sh.rows * sh.dims
		vals := make([]float32, n)
		rng := rand.New(rand.NewSource(int64(sh.rows*1009 + sh.dims)))
		for i := 0; i < n; i++ {
			if i < len(special) {
				vals[i] = math.Float32frombits(special[i])
			} else {
				vals[i] = float32(rng.NormFloat64() * 0.1)
			}
		}

		for _, comp := range compressions {
			t.Run(fmt.Sprintf("%s/%s", sh.name, comp), func(t *testing.T) {
				builder.Reset(Config{Encoding: EncodingByteSplitFloat32Vector, Compression: comp})
				g, err := builder.BuildFloat32Vector(vals, sh.rows, sh.dims)
				if err != nil {
					t.Fatalf("BuildFloat32Vector: %v", err)
				}
				if g.Encoding != EncodingByteSplitFloat32Vector {
					t.Fatalf("encoding=%s want %s", g.Encoding, EncodingByteSplitFloat32Vector)
				}
				if g.RawBytes != n*4 {
					t.Fatalf("raw_bytes=%d want %d", g.RawBytes, n*4)
				}
				if comp == CompressionNone && g.Compression != CompressionNone {
					t.Fatalf("compression=%s want none", g.Compression)
				}
				if comp != CompressionNone && g.Compression != comp && g.Compression != CompressionNone {
					t.Fatalf("unexpected actual compression=%s for requested=%s", g.Compression, comp)
				}
				got, err := reader.DecodeFloat32VectorInto(dst[:0], g, sh.dims)
				if err != nil {
					t.Fatalf("DecodeFloat32VectorInto: %v", err)
				}
				dst = got
				if len(got) != len(vals) {
					t.Fatalf("decoded len=%d want %d", len(got), len(vals))
				}
				for i := range vals {
					if math.Float32bits(got[i]) != math.Float32bits(vals[i]) {
						t.Fatalf("index %d: got bits 0x%08x want 0x%08x", i, math.Float32bits(got[i]), math.Float32bits(vals[i]))
					}
				}
			})
		}
	}
}

func TestByteSplitFloat16AndBFloat16VectorBitExactRoundTrip(t *testing.T) {
	special16 := []uint16{
		0x0000, // +0.0
		0x8000, // -0.0
		0x0001, // smallest positive subnormal
		0x8001, // smallest negative subnormal
		0x7c00, // fp16 +Inf
		0xfc00, // fp16 -Inf
		0x7e01, // fp16 qNaN payload
		0xfe55, // fp16 negative qNaN payload
		0x7f80, // bf16 +Inf
		0xff80, // bf16 -Inf
		0x7fc1, // bf16 qNaN payload
		0xffc7, // bf16 negative qNaN payload
		0x3c00, // fp16 1.0
		0x3f80, // bf16 1.0
	}

	types := []struct {
		name     string
		encoding Encoding
	}{
		{"float16_vector", EncodingByteSplitFloat16Vector},
		{"bfloat16_vector", EncodingByteSplitBFloat16Vector},
	}
	shapes := []struct {
		name string
		rows int
		dims int
	}{
		{"1x1", 1, 1},
		{"1x3_odd", 1, 3},
		{"5x7_odd", 5, 7},
		{"64x128_embeddings", 64, 128},
	}
	compressions := []Compression{CompressionNone, CompressionLZ4, CompressionZSTD}

	var builder GranuleBuilder
	var reader GranuleReader
	var dst []byte

	for _, typ := range types {
		for _, sh := range shapes {
			n := sh.rows * sh.dims
			raw := make([]byte, n*2)
			rng := rand.New(rand.NewSource(int64(sh.rows*2017 + sh.dims)))
			for i := 0; i < n; i++ {
				var bits uint16
				if i < len(special16) {
					bits = special16[i]
				} else if typ.encoding == EncodingByteSplitBFloat16Vector {
					f := float32(rng.NormFloat64() * 0.1)
					bits = uint16(math.Float32bits(f) >> 16)
				} else {
					// Realistic fp16 unit-embedding exponent distribution.
					f := float32(rng.NormFloat64() * 0.1)
					bits = float32ToFloat16Bits(f)
				}
				binary.LittleEndian.PutUint16(raw[i*2:], bits)
			}

			for _, comp := range compressions {
				t.Run(fmt.Sprintf("%s/%s/%s", typ.name, sh.name, comp), func(t *testing.T) {
					builder.Reset(Config{Encoding: typ.encoding, Compression: comp})
					g, err := builder.BuildDenseFixedWidth(raw, sh.rows, sh.dims, 2)
					if err != nil {
						t.Fatalf("BuildDenseFixedWidth: %v", err)
					}
					if g.Encoding != typ.encoding {
						t.Fatalf("encoding=%s want %s", g.Encoding, typ.encoding)
					}
					if g.RawBytes != len(raw) {
						t.Fatalf("raw_bytes=%d want %d", g.RawBytes, len(raw))
					}
					if comp == CompressionNone && g.Compression != CompressionNone {
						t.Fatalf("compression=%s want none", g.Compression)
					}
					if comp != CompressionNone && g.Compression != comp && g.Compression != CompressionNone {
						t.Fatalf("unexpected actual compression=%s for requested=%s", g.Compression, comp)
					}
					got, err := reader.DecodeDenseFixedWidthInto(dst[:0], g, sh.dims, 2)
					if err != nil {
						t.Fatalf("DecodeDenseFixedWidthInto: %v", err)
					}
					dst = got
					if !bytes.Equal(got, raw) {
						t.Fatalf("decoded bytes mismatch for %s %s/%s", typ.name, sh.name, comp)
					}
				})
			}
		}
	}
}

func TestByteSplitVectorCompressionReducesSize(t *testing.T) {
	const (
		rows = 1024
		dims = 128
	)
	f32, _, bf16 := makeUnitEmbeddings(rows, dims, 6531)

	var bc BuildCodec
	defer bc.Close()
	var reader GranuleReader

	// float32_vector + ZSTD on unit embeddings must compress significantly better than raw.
	b := NewGranuleBuilder(Config{Encoding: EncodingByteSplitFloat32Vector, Compression: CompressionZSTD, BuildCodec: &bc})
	gF32, err := b.BuildFloat32Vector(f32, rows, dims)
	if err != nil {
		t.Fatalf("BuildFloat32Vector(zstd): %v", err)
	}
	if gF32.Compression != CompressionZSTD || float64(gF32.RawBytes)/float64(gF32.StoredBytes) < 1.12 {
		t.Fatalf("f32 byte_split+zstd compression=%s ratio=%.3f (stored=%d raw=%d) want zstd ratio>=1.12", gF32.Compression, float64(gF32.RawBytes)/float64(gF32.StoredBytes), gF32.StoredBytes, gF32.RawBytes)
	}
	gotF32, err := reader.DecodeFloat32VectorInto(nil, gF32, dims)
	if err != nil {
		t.Fatalf("DecodeFloat32VectorInto: %v", err)
	}
	for i := range f32 {
		if math.Float32bits(gotF32[i]) != math.Float32bits(f32[i]) {
			t.Fatalf("f32[%d] mismatch", i)
		}
	}

	// bfloat16_vector + ZSTD on unit embeddings must achieve >1.35x lossless compression.
	b.Reset(Config{Encoding: EncodingByteSplitBFloat16Vector, Compression: CompressionZSTD, BuildCodec: &bc})
	gBF16, err := b.BuildDenseFixedWidth(bf16, rows, dims, 2)
	if err != nil {
		t.Fatalf("BuildDenseFixedWidth(bf16/zstd): %v", err)
	}
	if gBF16.Compression != CompressionZSTD || float64(gBF16.RawBytes)/float64(gBF16.StoredBytes) < 1.35 {
		t.Fatalf("bf16 byte_split+zstd compression=%s ratio=%.3f (stored=%d raw=%d) want zstd ratio>=1.35", gBF16.Compression, float64(gBF16.RawBytes)/float64(gBF16.StoredBytes), gBF16.StoredBytes, gBF16.RawBytes)
	}
	gotBF16, err := reader.DecodeDenseFixedWidthInto(nil, gBF16, dims, 2)
	if err != nil {
		t.Fatalf("DecodeDenseFixedWidthInto(bf16): %v", err)
	}
	if !bytes.Equal(gotBF16, bf16) {
		t.Fatal("bf16 round-trip mismatch")
	}

	// bfloat16_vector + LZ4 on 768D unit embeddings must keep LZ4 compression.
	_, _, bf16Large := makeUnitEmbeddings(1024, 768, 6531+768)
	b.Reset(Config{Encoding: EncodingByteSplitBFloat16Vector, Compression: CompressionLZ4})
	gBF16LZ4, err := b.BuildDenseFixedWidth(bf16Large, 1024, 768, 2)
	if err != nil {
		t.Fatalf("BuildDenseFixedWidth(bf16/lz4): %v", err)
	}
	if gBF16LZ4.Compression != CompressionLZ4 || gBF16LZ4.StoredBytes >= gBF16LZ4.RawBytes {
		t.Fatalf("bf16 byte_split+lz4 compression=%s stored=%d raw=%d want lz4 compressed", gBF16LZ4.Compression, gBF16LZ4.StoredBytes, gBF16LZ4.RawBytes)
	}
}

func TestByteSplitVectorTCS1PersistedReopen(t *testing.T) {
	const (
		rows = 128
		dims = 64
	)
	ids := make([]int64, rows)
	f32 := make([]float32, rows*dims)
	f16 := make([]byte, rows*dims*2)
	bf16 := make([]byte, rows*dims*2)
	rng := rand.New(rand.NewSource(6531))

	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
		var normSq float64
		base := r * dims
		for d := 0; d < dims; d++ {
			v := rng.NormFloat64()
			f32[base+d] = float32(v)
			normSq += v * v
		}
		invNorm := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dims; d++ {
			v := f32[base+d] * invNorm
			f32[base+d] = v
			binary.LittleEndian.PutUint16(f16[(base+d)*2:], float32ToFloat16Bits(v))
			binary.LittleEndian.PutUint16(bf16[(base+d)*2:], uint16(math.Float32bits(v)>>16))
		}
	}
	// Inject edge-case IEEE-754 bit patterns into row 0.
	f32[0] = math.Float32frombits(0x80000000) // -0.0
	f32[1] = math.Float32frombits(0x7fc00123) // NaN payload
	f32[2] = math.Float32frombits(0x00000001) // subnormal
	f32[3] = math.Float32frombits(0xff800000) // -Inf
	binary.LittleEndian.PutUint16(f16[0:], 0x8000)
	binary.LittleEndian.PutUint16(f16[2:], 0x7e42)
	binary.LittleEndian.PutUint16(bf16[0:], 0x8000)
	binary.LittleEndian.PutUint16(bf16[2:], 0x7fc9)

	for _, comp := range []Compression{CompressionNone, CompressionLZ4, CompressionZSTD} {
		t.Run(comp.String(), func(t *testing.T) {
			opts := Options{
				SchemaVersion: 1,
				SchemaMode:    ColumnSchemaFixed,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
					{Name: "vec_f32", Type: ColumnTypeFloat32Vector, Encoding: EncodingByteSplitFloat32Vector, Compression: comp, CompressionSet: true, FixedWidthElements: dims},
					{Name: "vec_f16", Type: ColumnTypeFloat16Vector, Encoding: EncodingByteSplitFloat16Vector, Compression: comp, CompressionSet: true, FixedWidthElements: dims},
					{Name: "vec_bf16", Type: ColumnTypeBFloat16Vector, Encoding: EncodingByteSplitBFloat16Vector, Compression: comp, CompressionSet: true, FixedWidthElements: dims},
					// Verify default raw_float32_vector stays uncompressed alongside byte-split columns.
					{Name: "vec_raw", Type: ColumnTypeFloat32Vector, Encoding: EncodingRawFloat32Vector, Compression: CompressionNone, CompressionSet: true, FixedWidthElements: dims},
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: 64},
			}
			batch := Batch{
				Rows: rows,
				Columns: map[string][]int64{
					"id": ids,
				},
				Float32Vectors: map[string][]float32{
					"vec_f32": f32,
					"vec_raw": f32,
				},
				DenseFixedWidthVectors: map[string]RawDenseFixedWidth{
					"vec_f16":  {Rows: rows, ElementsPerRow: dims, ElementWidthBytes: 2, Values: f16},
					"vec_bf16": {Rows: rows, ElementsPerRow: dims, ElementWidthBytes: 2, Values: bf16},
				},
			}

			part, err := BuildColumnPart(6531, opts, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart: %v", err)
			}
			image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
				LayoutLogicalTypes: map[string]string{
					"id":       "int64",
					"vec_f32":  "float32_vector",
					"vec_f16":  "float16_vector",
					"vec_bf16": "bfloat16_vector",
					"vec_raw":  "float32_vector",
				},
			})
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			tcs1, _, err := EncodeTCS1ColumnPartImage(image)
			if err != nil {
				t.Fatalf("EncodeTCS1ColumnPartImage: %v", err)
			}
			reopenedImage, _, err := DecodeTCS1ColumnPartImage(tcs1)
			if err != nil {
				t.Fatalf("DecodeTCS1ColumnPartImage: %v", err)
			}
			reopened, err := ColumnPartFromImage(reopenedImage)
			if err != nil {
				t.Fatalf("ColumnPartFromImage: %v", err)
			}

			if got := reopened.Columns["vec_f32"].Definition.Encoding; got != EncodingByteSplitFloat32Vector {
				t.Fatalf("vec_f32 encoding=%s want %s", got, EncodingByteSplitFloat32Vector)
			}
			if got := reopened.Columns["vec_f16"].Definition.Encoding; got != EncodingByteSplitFloat16Vector {
				t.Fatalf("vec_f16 encoding=%s want %s", got, EncodingByteSplitFloat16Vector)
			}
			if got := reopened.Columns["vec_bf16"].Definition.Encoding; got != EncodingByteSplitBFloat16Vector {
				t.Fatalf("vec_bf16 encoding=%s want %s", got, EncodingByteSplitBFloat16Vector)
			}
			if got := reopened.Columns["vec_raw"].Definition.Encoding; got != EncodingRawFloat32Vector {
				t.Fatalf("vec_raw encoding=%s want %s", got, EncodingRawFloat32Vector)
			}

			gotF32, err := reopened.DenseFloat32VectorColumn("vec_f32", nil)
			if err != nil {
				t.Fatalf("DenseFloat32VectorColumn(vec_f32): %v", err)
			}
			if gotF32.Rows != rows || gotF32.ElementsPerRow != dims || len(gotF32.Values) != len(f32) {
				t.Fatalf("vec_f32 shape mismatch: rows=%d dims=%d len=%d", gotF32.Rows, gotF32.ElementsPerRow, len(gotF32.Values))
			}
			for i := range f32 {
				if math.Float32bits(gotF32.Values[i]) != math.Float32bits(f32[i]) {
					t.Fatalf("vec_f32[%d] bits=0x%08x want 0x%08x", i, math.Float32bits(gotF32.Values[i]), math.Float32bits(f32[i]))
				}
			}

			gotF16, err := reopened.DenseFixedWidthColumn("vec_f16", nil)
			if err != nil {
				t.Fatalf("DenseFixedWidthColumn(vec_f16): %v", err)
			}
			if !bytes.Equal(gotF16.Values, f16) {
				t.Fatalf("vec_f16 bytes mismatch after TCS1 reopen")
			}

			gotBF16, err := reopened.DenseFixedWidthColumn("vec_bf16", nil)
			if err != nil {
				t.Fatalf("DenseFixedWidthColumn(vec_bf16): %v", err)
			}
			if !bytes.Equal(gotBF16.Values, bf16) {
				t.Fatalf("vec_bf16 bytes mismatch after TCS1 reopen")
			}

			// Verify layout contract marks byte-split vector columns as non-direct.
			contractSection, err := reopenedImage.LayoutContractSection()
			if err != nil {
				t.Fatalf("LayoutContractSection: %v", err)
			}
			contractRaw := reopenedImage.Bytes[contractSection.Offset : contractSection.Offset+contractSection.Length]
			descSection, err := reopenedImage.singleSection(ColumnPartImageSectionDescriptor)
			if err != nil {
				t.Fatalf("descriptor section: %v", err)
			}
			descRaw := reopenedImage.Bytes[descSection.Offset : descSection.Offset+descSection.Length]
			cert, err := CertifyColumnPartLayoutContract(reopenedImage, reopened.Descriptor, reopened.Columns, descRaw, contractRaw)
			if err != nil {
				t.Fatalf("CertifyColumnPartLayoutContract: %v", err)
			}
			for _, name := range []string{"vec_f32", "vec_f16", "vec_bf16"} {
				col, ok := cert.Column(name)
				if !ok {
					t.Fatalf("missing contract column %s", name)
				}
				if col.DirectViewCertified {
					t.Fatalf("byte-split column %s must not be direct-view certified", name)
				}
				if col.Endian != ColumnPartLayoutEndianCodecDefined {
					t.Fatalf("byte-split column %s endian=%s want codec_defined", name, col.Endian)
				}
			}
			if rawCol, ok := cert.Column("vec_raw"); !ok || !rawCol.DirectViewCertified {
				t.Fatalf("raw_float32_vector column must remain direct-view certified: ok=%v col=%+v", ok, rawCol)
			}
		})
	}
}

func TestByteSplitVectorFailClosedValidation(t *testing.T) {
	// 1. Raw vector encodings must still reject compression.
	b := NewGranuleBuilder(Config{Encoding: EncodingRawFloat32Vector, Compression: CompressionLZ4})
	if _, err := b.BuildFloat32Vector([]float32{1, 2, 3, 4}, 2, 2); err == nil {
		t.Fatal("expected error for raw_float32_vector with LZ4")
	}
	b.Reset(Config{Encoding: EncodingRawFloat16Vector, Compression: CompressionZSTD})
	if _, err := b.BuildDenseFixedWidth(make([]byte, 8), 2, 2, 2); err == nil {
		t.Fatal("expected error for raw_float16_vector with ZSTD")
	}

	// 2. Byte-split encodings reject unsupported compression (Snappy).
	b.Reset(Config{Encoding: EncodingByteSplitFloat32Vector, Compression: CompressionSnappy})
	if _, err := b.BuildFloat32Vector([]float32{1, 2, 3, 4}, 2, 2); err == nil {
		t.Fatal("expected error for byte_split_float32_vector with Snappy")
	}
	b.Reset(Config{Encoding: EncodingByteSplitBFloat16Vector, Compression: CompressionSnappy})
	if _, err := b.BuildDenseFixedWidth(make([]byte, 8), 2, 2, 2); err == nil {
		t.Fatal("expected error for byte_split_bfloat16_vector with Snappy")
	}

	// 3. Build valid compressed granules and test fail-closed on corruption/truncation/mismatch.
	vals := make([]float32, 64*32)
	for i := range vals {
		vals[i] = float32(i%17) * 0.01
	}
	var reader GranuleReader
	for _, comp := range []Compression{CompressionNone, CompressionLZ4, CompressionZSTD} {
		b.Reset(Config{Encoding: EncodingByteSplitFloat32Vector, Compression: comp})
		g, err := b.BuildFloat32Vector(vals, 64, 32)
		if err != nil {
			t.Fatalf("BuildFloat32Vector(%s): %v", comp, err)
		}
		g.Payload = append([]byte(nil), g.Payload...)

		// Dimension mismatch.
		if _, err := reader.DecodeFloat32VectorInto(nil, g, 31); err == nil {
			t.Fatalf("(%s) expected error on dimension mismatch", comp)
		}
		// Truncated payload.
		trunc := g
		trunc.Payload = g.Payload[:len(g.Payload)-1]
		trunc.StoredBytes = len(trunc.Payload)
		trunc.PayloadRef.Length = len(trunc.Payload)
		if _, err := reader.DecodeFloat32VectorInto(nil, trunc, 32); err == nil {
			t.Fatalf("(%s) expected error on truncated payload", comp)
		}
		// RawBytes mismatch.
		badRaw := g
		badRaw.RawBytes -= 4
		if _, err := reader.DecodeFloat32VectorInto(nil, badRaw, 32); err == nil {
			t.Fatalf("(%s) expected error on raw_bytes mismatch", comp)
		}
		// Corrupt compressed bytes.
		if g.Compression != CompressionNone {
			corrupt := g
			corrupt.Payload = append([]byte(nil), g.Payload...)
			for i := range corrupt.Payload {
				corrupt.Payload[i] ^= 0xff
			}
			if _, err := reader.DecodeFloat32VectorInto(nil, corrupt, 32); err == nil {
				t.Fatalf("(%s) expected error on corrupt compressed payload", comp)
			}
		}
	}

	// 4. Truncated/length-mismatched 2-byte byte-split payload.
	if _, err := DecodeByteSplitDenseFixedWidth2Payload(nil, make([]byte, 7), 2, 2); err == nil {
		t.Fatal("expected error for truncated 2-byte byte-split payload")
	}
	if _, err := DecodeByteSplitFloat32VectorPayload(nil, make([]byte, 12), 2, 2); err == nil {
		t.Fatal("expected error for truncated 4-byte byte-split payload")
	}
}

func makeUnitEmbeddings(rows, dims int, seed int64) ([]float32, []byte, []byte) {
	rng := rand.New(rand.NewSource(seed))
	f32 := make([]float32, rows*dims)
	f16 := make([]byte, rows*dims*2)
	bf16 := make([]byte, rows*dims*2)
	for r := 0; r < rows; r++ {
		base := r * dims
		var normSq float64
		for d := 0; d < dims; d++ {
			v := rng.NormFloat64()
			f32[base+d] = float32(v)
			normSq += v * v
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dims; d++ {
			v := f32[base+d] * inv
			f32[base+d] = v
			binary.LittleEndian.PutUint16(f16[(base+d)*2:], float32ToFloat16Bits(v))
			binary.LittleEndian.PutUint16(bf16[(base+d)*2:], uint16(math.Float32bits(v)>>16))
		}
	}
	return f32, f16, bf16
}

// float32ToFloat16Bits converts a finite float32 to IEEE-754 binary16 bits for test fixtures.
func float32ToFloat16Bits(f float32) uint16 {
	bits := math.Float32bits(f)
	sign := uint16((bits >> 16) & 0x8000)
	exp := int((bits>>23)&0xff) - 127 + 15
	mant := bits & 0x007fffff
	if exp <= 0 {
		return sign
	}
	if exp >= 31 {
		return sign | 0x7c00
	}
	return sign | uint16(exp<<10) | uint16(mant>>13)
}

func BenchmarkVectorByteSplitCompression(b *testing.B) {
	for _, tc := range []struct {
		name string
		rows int
		dims int
	}{
		{"128D_1024rows", 1024, 128},
		{"768D_1024rows", 1024, 768},
	} {
		f32, f16, bf16 := makeUnitEmbeddings(tc.rows, tc.dims, 6531+int64(tc.dims))
		rawF32Bytes := make([]byte, len(f32)*4)
		for i, v := range f32 {
			binary.LittleEndian.PutUint32(rawF32Bytes[i*4:], math.Float32bits(v))
		}

		// Baseline: Raw+ZSTD (without byte-split) on float32.
		zEnc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(false))
		if err != nil {
			b.Fatal(err)
		}
		rawZstd := zEnc.EncodeAll(rawF32Bytes, nil)
		zEnc.Close()
		rawZstdRatio := float64(len(rawF32Bytes)) / float64(len(rawZstd))

		b.Run(tc.name+"/f32/Raw_ZSTD_Ratio", func(b *testing.B) {
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(false))
			if err != nil {
				b.Fatal(err)
			}
			defer enc.Close()
			var dst []byte
			b.SetBytes(int64(len(rawF32Bytes)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst = enc.EncodeAll(rawF32Bytes, dst[:0])
			}
			b.ReportMetric(rawZstdRatio, "ratio")
		})

		for _, comp := range []Compression{CompressionLZ4, CompressionZSTD} {
			// float32_vector
			b.Run(fmt.Sprintf("%s/f32/ByteSplit_%s/Encode", tc.name, comp), func(b *testing.B) {
				var bc BuildCodec
				defer bc.Close()
				builder := NewGranuleBuilder(Config{Encoding: EncodingByteSplitFloat32Vector, Compression: comp, BuildCodec: &bc})
				g, err := builder.BuildFloat32Vector(f32, tc.rows, tc.dims)
				if err != nil {
					b.Fatal(err)
				}
				ratio := float64(g.RawBytes) / float64(g.StoredBytes)
				b.SetBytes(int64(g.RawBytes))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := builder.BuildFloat32Vector(f32, tc.rows, tc.dims); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(ratio, "ratio")
			})

			b.Run(fmt.Sprintf("%s/f32/ByteSplit_%s/Decode", tc.name, comp), func(b *testing.B) {
				builder := NewGranuleBuilder(Config{Encoding: EncodingByteSplitFloat32Vector, Compression: comp})
				g, err := builder.BuildFloat32Vector(f32, tc.rows, tc.dims)
				if err != nil {
					b.Fatal(err)
				}
				g.Payload = append([]byte(nil), g.Payload...)
				var reader GranuleReader
				dst := make([]float32, len(f32))
				// Warm scratch buffers (including zstd +32B fast-decode slack).
				if dst, err = reader.DecodeFloat32VectorInto(dst[:0], g, tc.dims); err != nil {
					b.Fatal(err)
				}
				ratio := float64(g.RawBytes) / float64(g.StoredBytes)
				b.SetBytes(int64(g.RawBytes))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if dst, err = reader.DecodeFloat32VectorInto(dst[:0], g, tc.dims); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(ratio, "ratio")
			})

			// float16_vector & bfloat16_vector
			for _, vec := range []struct {
				name string
				enc  Encoding
				data []byte
			}{
				{"f16", EncodingByteSplitFloat16Vector, f16},
				{"bf16", EncodingByteSplitBFloat16Vector, bf16},
			} {
				b.Run(fmt.Sprintf("%s/%s/ByteSplit_%s/Encode", tc.name, vec.name, comp), func(b *testing.B) {
					var bc BuildCodec
					defer bc.Close()
					builder := NewGranuleBuilder(Config{Encoding: vec.enc, Compression: comp, BuildCodec: &bc})
					g, err := builder.BuildDenseFixedWidth(vec.data, tc.rows, tc.dims, 2)
					if err != nil {
						b.Fatal(err)
					}
					ratio := float64(g.RawBytes) / float64(g.StoredBytes)
					b.SetBytes(int64(g.RawBytes))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if _, err := builder.BuildDenseFixedWidth(vec.data, tc.rows, tc.dims, 2); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(ratio, "ratio")
				})

				b.Run(fmt.Sprintf("%s/%s/ByteSplit_%s/Decode", tc.name, vec.name, comp), func(b *testing.B) {
					builder := NewGranuleBuilder(Config{Encoding: vec.enc, Compression: comp})
					g, err := builder.BuildDenseFixedWidth(vec.data, tc.rows, tc.dims, 2)
					if err != nil {
						b.Fatal(err)
					}
					g.Payload = append([]byte(nil), g.Payload...)
					var reader GranuleReader
					dst := make([]byte, len(vec.data))
					if dst, err = reader.DecodeDenseFixedWidthInto(dst[:0], g, tc.dims, 2); err != nil {
						b.Fatal(err)
					}
					ratio := float64(g.RawBytes) / float64(g.StoredBytes)
					b.SetBytes(int64(g.RawBytes))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if dst, err = reader.DecodeDenseFixedWidthInto(dst[:0], g, tc.dims, 2); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(ratio, "ratio")
				})
			}
		}
	}
}
