package typedcolumn

import (
	"fmt"
	"math"
)

// maxByteSplitVectorGranuleRawBytes caps the uncompressed raw payload size of
// a single byte-split vector granule. It matches maxCompressedImageSectionRawBytes
// (256 MiB), which stays safely below LZ4's single-block bound limit (~2 GiB)
// and keeps per-granule decode scratch bounded.
const maxByteSplitVectorGranuleRawBytes = maxCompressedImageSectionRawBytes

// ByteSplitVectorEncoding returns the opt-in lossless byte-split vector
// encoding for a supported floating-point dense vector column type.
func ByteSplitVectorEncoding(t ColumnType) (Encoding, bool) {
	switch t {
	case ColumnTypeFloat32Vector:
		return EncodingByteSplitFloat32Vector, true
	case ColumnTypeFloat16Vector:
		return EncodingByteSplitFloat16Vector, true
	case ColumnTypeBFloat16Vector:
		return EncodingByteSplitBFloat16Vector, true
	default:
		return 0, false
	}
}

// IsByteSplitVectorEncoding reports whether encoding is one of the opt-in
// lossless byte-split vector granule encodings.
func IsByteSplitVectorEncoding(encoding Encoding) bool {
	switch encoding {
	case EncodingByteSplitFloat32Vector, EncodingByteSplitFloat16Vector, EncodingByteSplitBFloat16Vector:
		return true
	default:
		return false
	}
}

func validateByteSplitVectorCompression(compression Compression) error {
	switch compression {
	case CompressionNone, CompressionLZ4, CompressionZSTD:
		return nil
	default:
		return fmt.Errorf("byte-split vector encoding supports compression none/lz4/zstd, got %s", compression)
	}
}

// encodeByteSplitFloat32Payload transposes N float32 elements (little-endian
// IEEE-754 bit order) into 4 contiguous byte planes:
//
//	[b0_0..b0_(N-1) | b1_0..b1_(N-1) | b2_0..b2_(N-1) | b3_0..b3_(N-1)]
//
// where b0 is the LSB and b3 is the MSB (sign + top 7 exponent bits).
// Every bit pattern (including -0.0, subnormals, ±Inf, and NaN payloads) is
// preserved identically.
func encodeByteSplitFloat32Payload(dst []byte, values []float32) ([]byte, error) {
	n := len(values)
	rawBytes, err := checkedMulInt(n, 4, "byte_split_float32_vector raw bytes")
	if err != nil {
		return nil, err
	}
	out := ensureByteLen(dst[:0], rawBytes)
	if n == 0 {
		return out, nil
	}
	p0 := out[0:n]
	p1 := out[n : 2*n]
	p2 := out[2*n : 3*n]
	p3 := out[3*n : 4*n]
	_ = values[n-1]
	_ = p0[n-1]
	_ = p1[n-1]
	_ = p2[n-1]
	_ = p3[n-1]

	i := 0
	for ; i+3 < n; i += 4 {
		v0 := math.Float32bits(values[i])
		v1 := math.Float32bits(values[i+1])
		v2 := math.Float32bits(values[i+2])
		v3 := math.Float32bits(values[i+3])

		p0[i] = byte(v0)
		p0[i+1] = byte(v1)
		p0[i+2] = byte(v2)
		p0[i+3] = byte(v3)

		p1[i] = byte(v0 >> 8)
		p1[i+1] = byte(v1 >> 8)
		p1[i+2] = byte(v2 >> 8)
		p1[i+3] = byte(v3 >> 8)

		p2[i] = byte(v0 >> 16)
		p2[i+1] = byte(v1 >> 16)
		p2[i+2] = byte(v2 >> 16)
		p2[i+3] = byte(v3 >> 16)

		p3[i] = byte(v0 >> 24)
		p3[i+1] = byte(v1 >> 24)
		p3[i+2] = byte(v2 >> 24)
		p3[i+3] = byte(v3 >> 24)
	}
	for ; i < n; i++ {
		v := math.Float32bits(values[i])
		p0[i] = byte(v)
		p1[i] = byte(v >> 8)
		p2[i] = byte(v >> 16)
		p3[i] = byte(v >> 24)
	}
	return out, nil
}

// DecodeByteSplitFloat32VectorPayload reconstructs row-major []float32 values
// from an uncompressed 4-plane byte-split payload, preserving exact IEEE-754 bits.
func DecodeByteSplitFloat32VectorPayload(dst []float32, raw []byte, rows int, elementsPerRow int) ([]float32, error) {
	if err := validateDensePayloadBytes(len(raw), rows, elementsPerRow, 4, "byte_split_float32_vector"); err != nil {
		return nil, err
	}
	n, err := checkedMulInt(rows, elementsPerRow, "byte_split_float32_vector elements")
	if err != nil {
		return nil, err
	}
	out := resizeFixedWidthValues(dst, n)
	if n == 0 {
		return out, nil
	}
	p0 := raw[0:n]
	p1 := raw[n : 2*n]
	p2 := raw[2*n : 3*n]
	p3 := raw[3*n : 4*n]
	_ = out[n-1]
	_ = p0[n-1]
	_ = p1[n-1]
	_ = p2[n-1]
	_ = p3[n-1]

	i := 0
	for ; i+3 < n; i += 4 {
		out[i] = math.Float32frombits(uint32(p0[i]) | uint32(p1[i])<<8 | uint32(p2[i])<<16 | uint32(p3[i])<<24)
		out[i+1] = math.Float32frombits(uint32(p0[i+1]) | uint32(p1[i+1])<<8 | uint32(p2[i+1])<<16 | uint32(p3[i+1])<<24)
		out[i+2] = math.Float32frombits(uint32(p0[i+2]) | uint32(p1[i+2])<<8 | uint32(p2[i+2])<<16 | uint32(p3[i+2])<<24)
		out[i+3] = math.Float32frombits(uint32(p0[i+3]) | uint32(p1[i+3])<<8 | uint32(p2[i+3])<<16 | uint32(p3[i+3])<<24)
	}
	for ; i < n; i++ {
		out[i] = math.Float32frombits(uint32(p0[i]) | uint32(p1[i])<<8 | uint32(p2[i])<<16 | uint32(p3[i])<<24)
	}
	return out, nil
}

// byteSplit2 transposes N little-endian 2-byte elements (2*N bytes) into 2
// contiguous byte planes [b0_0..b0_(N-1) | b1_0..b1_(N-1)].
// Caller must ensure len(src) is even.
func byteSplit2(dst []byte, src []byte) []byte {
	out := ensureByteLen(dst[:0], len(src))
	n := len(src) / 2
	if n == 0 {
		return out
	}
	p0 := out[0:n]
	p1 := out[n : 2*n]
	_ = src[2*n-1]
	_ = p0[n-1]
	_ = p1[n-1]

	i := 0
	for ; i+3 < n; i += 4 {
		j := i * 2
		p0[i], p1[i] = src[j], src[j+1]
		p0[i+1], p1[i+1] = src[j+2], src[j+3]
		p0[i+2], p1[i+2] = src[j+4], src[j+5]
		p0[i+3], p1[i+3] = src[j+6], src[j+7]
	}
	for ; i < n; i++ {
		j := i * 2
		p0[i] = src[j]
		p1[i] = src[j+1]
	}
	return out
}

// byteUnsplit2 reconstructs row-major 2-byte little-endian elements from a
// 2-plane byte-split payload [b0_0..b0_(N-1) | b1_0..b1_(N-1)].
// Caller must ensure len(raw) is even.
func byteUnsplit2(dst []byte, raw []byte) []byte {
	out := ensureByteLen(dst[:0], len(raw))
	n := len(raw) / 2
	if n == 0 {
		return out
	}
	p0 := raw[0:n]
	p1 := raw[n : 2*n]
	_ = out[2*n-1]
	_ = p0[n-1]
	_ = p1[n-1]

	i := 0
	for ; i+3 < n; i += 4 {
		j := i * 2
		out[j], out[j+1] = p0[i], p1[i]
		out[j+2], out[j+3] = p0[i+1], p1[i+1]
		out[j+4], out[j+5] = p0[i+2], p1[i+2]
		out[j+6], out[j+7] = p0[i+3], p1[i+3]
	}
	for ; i < n; i++ {
		j := i * 2
		out[j] = p0[i]
		out[j+1] = p1[i]
	}
	return out
}

// DecodeByteSplitDenseFixedWidth2Payload reconstructs row-major little-endian
// 2-byte elements (float16_vector or bfloat16_vector) from an uncompressed
// 2-plane byte-split payload, preserving exact raw bits.
func DecodeByteSplitDenseFixedWidth2Payload(dst []byte, raw []byte, rows int, elementsPerRow int) ([]byte, error) {
	if err := validateDensePayloadBytes(len(raw), rows, elementsPerRow, 2, "byte_split_vector"); err != nil {
		return nil, err
	}
	return byteUnsplit2(dst, raw), nil
}

func (r *GranuleReader) decompressByteSplitDensePayload(g EncodedGranule, elementsPerRow int, elementBytes int, name string) ([]byte, error) {
	if err := validateByteSplitVectorCompression(g.Compression); err != nil {
		return nil, fmt.Errorf("typedcolumn: %s %w", name, err)
	}
	if g.NullCount != 0 || g.DefaultCount != 0 {
		return nil, fmt.Errorf("typedcolumn: %s section has null/default counts", name)
	}
	if g.HasMinMax {
		return nil, fmt.Errorf("typedcolumn: %s section unexpectedly has min/max", name)
	}
	if err := validateDensePayloadBytes(g.RawBytes, g.Rows, elementsPerRow, elementBytes, name); err != nil {
		return nil, err
	}
	if g.RawBytes > maxByteSplitVectorGranuleRawBytes {
		return nil, fmt.Errorf("typedcolumn: %s raw bytes=%d exceed max=%d", name, g.RawBytes, maxByteSplitVectorGranuleRawBytes)
	}
	raw, err := r.decompressPayload(g)
	if err != nil {
		return nil, err
	}
	if len(raw) != g.RawBytes {
		return nil, fmt.Errorf("typedcolumn: %s decoded raw bytes=%d want=%d", name, len(raw), g.RawBytes)
	}
	return raw, nil
}
