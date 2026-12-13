package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"time"

	"github.com/minio/minlz"
	"github.com/pierrec/lz4/v4"
	"github.com/snissn/compress/s2"
	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/internal/colsimd"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn/pco"
)

const (
	DefaultRowsPerGranule = 8192
	maxGranuleDecodeRows  = 1 << 20
)

type Encoding uint8

const (
	EncodingRawInt64 Encoding = iota + 1
	EncodingDeltaVarint
	EncodingDoubleDeltaVarint
	EncodingNullableInt64
	EncodingBoolBitpackRLE
	EncodingLowCardinalityUint32
	EncodingRawFloat32Vector
	EncodingRawUint32Dense
	EncodingRawFloat32
	EncodingRawFloat64
	// EncodingRawUint32OffsetsList is the v1 variable-length uint32 list
	// primitive: little-endian uint64 offsets plus little-endian uint32 values.
	EncodingRawUint32OffsetsList
	// EncodingRawBytesOffsets is the v1 non-null opaque bytes primitive:
	// little-endian uint64 offsets plus exact concatenated byte payloads.
	EncodingRawBytesOffsets
	// Raw fixed-width scalar primitives used by quantized side arrays. Multi-byte
	// values are little-endian; float16/bfloat16 are raw uint16 bit payloads.
	EncodingRawInt8
	EncodingRawUint8
	EncodingRawInt16
	EncodingRawUint16
	EncodingRawInt32
	EncodingRawUint32
	EncodingRawUint64
	EncodingRawFloat16
	EncodingRawBFloat16

	// Dense numeric vector encodings. The legacy raw_float32_vector keeps its
	// original value; this block follows #1929's scalar encodings.
	EncodingRawUint8Vector
	EncodingRawInt8Vector
	EncodingRawUint16Vector
	EncodingRawInt16Vector
	EncodingRawUint32Vector
	EncodingRawInt32Vector
	EncodingRawUint64Vector
	EncodingRawInt64Vector
	EncodingRawFloat16Vector
	EncodingRawBFloat16Vector
	EncodingRawFloat64Vector

	// Fixed-byte and packed sub-byte row-major vector encodings. Packed elements
	// are unsigned and LSB-first within each byte; unused high bits in the final
	// byte of each row must be zero.
	EncodingRawFixedBytes
	EncodingRawPackedBitVector
	EncodingRawPackedUint2Vector
	EncodingRawPackedUint4Vector

	// Section-level row locator encoding for contiguous primary IDs. This is
	// not a column granule codec.
	EncodingRowLocatorContiguous
	// Section-level dictionary encoding for dense 0..n-1 dictionary codes. This
	// is not a column granule codec.
	EncodingDictionaryDense
	// EncodingDeltaBitpack is the v1 block-wise delta + bit-packed int64 codec.
	EncodingDeltaBitpack
	// EncodingPCO is the v1 TreeDB-internal PCO (pcodec-inspired) numeric codec
	// supporting int32, uint32, int64, uint64, float32, and float64.
	EncodingPCO
	// Opt-in lossless byte-split (byte-plane transpose) vector encodings for
	// cold float32_vector, float16_vector, and bfloat16_vector granules (#6531).
	EncodingByteSplitFloat32Vector
	EncodingByteSplitFloat16Vector
	EncodingByteSplitBFloat16Vector
	// Section-level row locator encoding for piecewise-contiguous primary ID
	// runs in physical part-row order. This is not a column granule codec.
	EncodingRowLocatorRuns
	// Section-level compact row locator encoding storing primary IDs in
	// physical part-row order. This is not a column granule codec.
	EncodingRowLocatorCompact
)

func (e Encoding) String() string {
	switch e {
	case EncodingRawInt64:
		return "raw_int64"
	case EncodingDeltaVarint:
		return "delta_varint"
	case EncodingDoubleDeltaVarint:
		return "double_delta_varint"
	case EncodingNullableInt64:
		return "nullable_int64"
	case EncodingBoolBitpackRLE:
		return "bool_bitpack_rle"
	case EncodingLowCardinalityUint32:
		return "low_cardinality_uint32"
	case EncodingRawFloat32Vector:
		return "raw_float32_vector"
	case EncodingRawUint32Dense:
		return "raw_uint32_dense"
	case EncodingRawFloat32:
		return "raw_float32"
	case EncodingRawFloat64:
		return "raw_float64"
	case EncodingRawUint32OffsetsList:
		return "raw_uint32_offsets_list"
	case EncodingRawBytesOffsets:
		return "raw_bytes_offsets"
	case EncodingRawInt8:
		return "raw_int8"
	case EncodingRawUint8:
		return "raw_uint8"
	case EncodingRawInt16:
		return "raw_int16"
	case EncodingRawUint16:
		return "raw_uint16"
	case EncodingRawInt32:
		return "raw_int32"
	case EncodingRawUint32:
		return "raw_uint32"
	case EncodingRawUint64:
		return "raw_uint64"
	case EncodingRawFloat16:
		return "raw_float16"
	case EncodingRawBFloat16:
		return "raw_bfloat16"
	case EncodingRawUint8Vector:
		return "raw_uint8_vector"
	case EncodingRawInt8Vector:
		return "raw_int8_vector"
	case EncodingRawUint16Vector:
		return "raw_uint16_vector"
	case EncodingRawInt16Vector:
		return "raw_int16_vector"
	case EncodingRawUint32Vector:
		return "raw_uint32_vector"
	case EncodingRawInt32Vector:
		return "raw_int32_vector"
	case EncodingRawUint64Vector:
		return "raw_uint64_vector"
	case EncodingRawInt64Vector:
		return "raw_int64_vector"
	case EncodingRawFloat16Vector:
		return "raw_float16_vector"
	case EncodingRawBFloat16Vector:
		return "raw_bfloat16_vector"
	case EncodingRawFloat64Vector:
		return "raw_float64_vector"
	case EncodingRawFixedBytes:
		return "raw_fixed_bytes"
	case EncodingRawPackedBitVector:
		return "raw_packed_bit_vector"
	case EncodingRawPackedUint2Vector:
		return "raw_packed_uint2_vector"
	case EncodingRawPackedUint4Vector:
		return "raw_packed_uint4_vector"
	case EncodingRowLocatorContiguous:
		return "row_locator_contiguous"
	case EncodingDictionaryDense:
		return "dictionary_dense"
	case EncodingDeltaBitpack:
		return "delta_bitpack"
	case EncodingPCO:
		return "pco"
	case EncodingByteSplitFloat32Vector:
		return "byte_split_float32_vector"
	case EncodingByteSplitFloat16Vector:
		return "byte_split_float16_vector"
	case EncodingByteSplitBFloat16Vector:
		return "byte_split_bfloat16_vector"
	case EncodingRowLocatorRuns:
		return "row_locator_runs"
	case EncodingRowLocatorCompact:
		return "row_locator_compact"
	default:
		return fmt.Sprintf("encoding_%d", e)
	}
}

type Compression uint8

const (
	CompressionNone Compression = iota
	CompressionSnappy
	CompressionLZ4
	CompressionZSTD
	CompressionZSTDDict
	CompressionMinLZ
)

func (c Compression) String() string {
	switch c {
	case CompressionNone:
		return "none"
	case CompressionSnappy:
		return "snappy"
	case CompressionLZ4:
		return "lz4"
	case CompressionZSTD:
		return "zstd"
	case CompressionZSTDDict:
		return "zstd_dict"
	case CompressionMinLZ:
		return "minlz"
	default:
		return fmt.Sprintf("compression_%d", c)
	}
}

type Config struct {
	BuildCodec  *BuildCodec
	Encoding    Encoding
	Compression Compression
}

type PayloadRefKind uint8

const (
	PayloadRefInline PayloadRefKind = iota + 1
)

func (k PayloadRefKind) String() string {
	switch k {
	case PayloadRefInline:
		return "inline"
	default:
		return fmt.Sprintf("payload_ref_%d", k)
	}
}

type PayloadRef struct {
	Kind   PayloadRefKind
	Offset int64
	Length int
}

type CodecReport struct {
	Encoding                  Encoding
	RequestedCompression      Compression
	ActualCompression         Compression
	CompressionAttempted      bool
	CompressionKept           bool
	CompressionFallbackReason string
	RawBytes                  int
	StoredBytes               int
	CompressionNanos          int64
}

type EncodedGranule struct {
	Rows         int
	NullCount    int
	DefaultCount int
	HasMinMax    bool
	Min          int64
	Max          int64
	Encoding     Encoding
	Compression  Compression
	RawBytes     int
	StoredBytes  int
	PayloadRef   PayloadRef
	CodecReport  CodecReport
	Payload      []byte
}

type GranuleBuilder struct {
	cfg        Config
	raw        []byte
	encoded    []byte
	compressed []byte
	values64   []int64
	pcoScratch *pco.Scratch
}

func (b *GranuleBuilder) ensurePCOScratch() *pco.Scratch {
	if b.pcoScratch == nil {
		b.pcoScratch = new(pco.Scratch)
	}
	return b.pcoScratch
}

func NewGranuleBuilder(cfg Config) *GranuleBuilder {
	return &GranuleBuilder{cfg: cfg}
}

func (b *GranuleBuilder) Reset(cfg Config) {
	b.cfg = cfg
	b.raw = b.raw[:0]
	b.compressed = b.compressed[:0]
}

// BuildInt64 returns a granule whose payload aliases builder-owned scratch until
// the next BuildInt64 or Reset call.
func (b *GranuleBuilder) BuildInt64(values []int64) (EncodedGranule, error) {
	if len(values) == 0 {
		return EncodedGranule{}, errors.New("typedcolumn: empty granule")
	}
	if err := validateGranuleDecodeRows(len(values)); err != nil {
		return EncodedGranule{}, err
	}
	min, max := minMax(values)
	var raw []byte
	var err error
	if b.cfg.Encoding == EncodingPCO {
		raw, err = pco.CompressInt64(b.raw[:0], values, b.ensurePCOScratch())
	} else {
		raw, err = encodeInt64Payload(b.raw[:0], values, b.cfg.Encoding)
	}
	if err != nil {
		return EncodedGranule{}, err
	}
	b.raw = raw
	selection, err := admitCompressionIntoWithCodec(b.compressed[:0], raw, b.cfg.Encoding, b.cfg.Compression, b.cfg.BuildCodec)
	if err != nil {
		return EncodedGranule{}, err
	}
	b.compressed = selection.Scratch
	return newEncodedGranule(len(values), min, max, true, b.cfg.Encoding, selection), nil
}

type GranuleReader struct {
	raw        []byte
	values     []int64
	stored64   []int64
	bools      []bool
	nulls      []bool
	defaults   []bool
	codes      []uint32
	int8s      []int8
	uint8s     []uint8
	int16s     []int16
	uint16s    []uint16
	int32s     []int32
	uint32s    []uint32
	uint64s    []uint64
	float16s   []uint16
	bfloat16s  []uint16
	float32s   []float32
	float64s   []float64
	offsets64  []uint64
	u32values  []uint32
	pcoScratch *pco.Scratch
}

func (r *GranuleReader) ensurePCOScratch() *pco.Scratch {
	if r.pcoScratch == nil {
		r.pcoScratch = new(pco.Scratch)
	}
	return r.pcoScratch
}

func (r *GranuleReader) DecodeInt64(g EncodedGranule) ([]int64, error) {
	values, err := r.DecodeInt64Into(r.values[:0], g)
	if err != nil {
		return nil, err
	}
	r.values = values
	return values, nil
}

func (r *GranuleReader) DecodeInt64Into(dst []int64, g EncodedGranule) ([]int64, error) {
	raw, err := r.decompressPayload(g)
	if err != nil {
		return nil, err
	}
	if g.Encoding == EncodingPCO {
		return pco.DecompressInt64(dst, raw, g.Rows, r.ensurePCOScratch())
	}
	return decodeInt64Payload(dst, raw, g)
}

func (r *GranuleReader) int64Cursor(g EncodedGranule) (int64Cursor, error) {
	raw, err := r.decompressPayload(g)
	if err != nil {
		return int64Cursor{}, err
	}
	cursor := int64Cursor{
		encoding: g.Encoding,
		raw:      raw,
		rows:     g.Rows,
	}
	switch g.Encoding {
	case EncodingRawInt64:
		if len(raw)%8 != 0 || len(raw)/8 != g.Rows {
			return int64Cursor{}, fmt.Errorf("typedcolumn: raw int64 length=%d rows=%d", len(raw), g.Rows)
		}
	case EncodingDeltaVarint, EncodingDoubleDeltaVarint:
	case EncodingDeltaBitpack:
		if len(raw) < deltaBitpackHeaderBytes {
			return int64Cursor{}, errDeltaBitpackTruncatedHeader()
		}
		if raw[0] != deltaBitpackVersion {
			return int64Cursor{}, errDeltaBitpackInvalidVersion(raw[0])
		}
	case EncodingPCO:
		vals, err := pco.DecompressInt64(r.values[:0], raw, g.Rows, r.ensurePCOScratch())
		if err != nil {
			return int64Cursor{}, err
		}
		r.values = vals
		cursor.pcoValues = vals
	default:
		return int64Cursor{}, fmt.Errorf("typedcolumn: unsupported encoding %s", g.Encoding)
	}
	return cursor, nil
}

// Int64Cursor streams int64 values from a granule without materializing a full
// []int64. It is intended for reducers and predicate cursors that have already
// selected a concrete typed-column path during prepare.
type Int64Cursor struct {
	cursor int64Cursor
}

// Int64Cursor returns a cursor over raw, delta-varint, or double-delta int64
// payloads after payload decompression/validation. The cursor aliases reader
// scratch for compressed payloads and is valid until the next GranuleReader
// operation.
func (r *GranuleReader) Int64Cursor(g EncodedGranule) (Int64Cursor, error) {
	cursor, err := r.int64Cursor(g)
	if err != nil {
		return Int64Cursor{}, err
	}
	return Int64Cursor{cursor: cursor}, nil
}

// Next returns the next value. Call Finish after consuming Rows values to catch
// truncated or trailing variable-width payload bytes.
func (c *Int64Cursor) Next() (int64, error) { return c.cursor.Next() }

// Finish validates that exactly the declared rows were consumed and that
// variable-width encodings have no trailing bytes.
func (c *Int64Cursor) Finish() error { return c.cursor.Finish() }

// Row returns the next row index to be decoded.
func (c *Int64Cursor) Row() int { return c.cursor.row }

// Rows returns the declared row count.
func (c *Int64Cursor) Rows() int { return c.cursor.rows }

// RawBytesRead returns the payload byte offset consumed by the cursor.
func (c *Int64Cursor) RawBytesRead() int { return c.cursor.RawBytesRead() }

// CountSumInt64 streams all int64 values in the granule and returns count+sum
// without materializing a []int64. It is intended for full-block reducers on
// certified prepared paths where predicate/visibility/selection do not require
// per-row branching in the caller.
func (r *GranuleReader) CountSumInt64(g EncodedGranule) (int, int64, error) {
	raw, err := r.decompressPayload(g)
	if err != nil {
		return 0, 0, err
	}
	if err := validateGranuleDecodeRows(g.Rows); err != nil {
		return 0, 0, err
	}
	var sum int64
	switch g.Encoding {
	case EncodingRawInt64:
		if len(raw)%8 != 0 || len(raw)/8 != g.Rows {
			return 0, 0, fmt.Errorf("typedcolumn: raw int64 length=%d rows=%d", len(raw), g.Rows)
		}
		if g.HasMinMax && g.Rows > 0 && g.Min != math.MinInt64 {
			maxAbs := g.Max
			if maxAbs < 0 {
				maxAbs = -maxAbs
			}
			minAbs := g.Min
			if minAbs < 0 {
				minAbs = -minAbs
			}
			if minAbs > maxAbs {
				maxAbs = minAbs
			}
			if maxAbs <= math.MaxInt64/int64(g.Rows) {
				return g.Rows, colsimd.SumInt64LE(raw), nil
			}
		}
		for row := 0; row < g.Rows; row++ {
			v := int64(readLittleEndianUint64(raw[row*8:]))
			if err := addCountSumInt64(&sum, v); err != nil {
				return 0, 0, err
			}
		}
	case EncodingDeltaVarint:
		prev := int64(0)
		for row := 0; row < g.Rows; row++ {
			u, n := binary.Uvarint(raw)
			if n <= 0 {
				return 0, 0, errors.New("typedcolumn: malformed delta varint")
			}
			delta := unzigzag(u)
			v := delta
			if row > 0 {
				v = prev + delta
			}
			if err := addCountSumInt64(&sum, v); err != nil {
				return 0, 0, err
			}
			prev = v
			raw = raw[n:]
		}
		if len(raw) != 0 {
			return 0, 0, errors.New("typedcolumn: trailing delta bytes")
		}
	case EncodingDoubleDeltaVarint:
		prev := int64(0)
		prevDelta := int64(0)
		for row := 0; row < g.Rows; row++ {
			u, n := binary.Uvarint(raw)
			if n <= 0 {
				return 0, 0, errors.New("typedcolumn: malformed double-delta varint")
			}
			encoded := unzigzag(u)
			var v int64
			switch row {
			case 0:
				v = encoded
			case 1:
				prevDelta = encoded
				v = prev + encoded
			default:
				delta := prevDelta + encoded
				v = prev + delta
				prevDelta = delta
			}
			if err := addCountSumInt64(&sum, v); err != nil {
				return 0, 0, err
			}
			prev = v
			raw = raw[n:]
		}
		if len(raw) != 0 {
			return 0, 0, errors.New("typedcolumn: trailing double-delta bytes")
		}
	case EncodingDeltaBitpack:
		return countSumDeltaBitpack(raw, g.Rows)
	case EncodingPCO:
		vals, err := pco.DecompressInt64(r.values[:0], raw, g.Rows, r.ensurePCOScratch())
		if err != nil {
			return 0, 0, err
		}
		r.values = vals
		for _, v := range vals {
			if err := addCountSumInt64(&sum, v); err != nil {
				return 0, 0, err
			}
		}
	default:
		return 0, 0, fmt.Errorf("typedcolumn: unsupported encoding %s", g.Encoding)
	}
	return g.Rows, sum, nil
}

func addCountSumInt64(sum *int64, value int64) error {
	updated, err := checkedInt64Add(*sum, value)
	if err != nil {
		return fmt.Errorf("typedcolumn: int64 sum overflow: %w", err)
	}
	*sum = updated
	return nil
}

func checkedInt64Add(current, value int64) (int64, error) {
	if value > 0 && current > math.MaxInt64-value {
		return 0, fmt.Errorf("current=%d value=%d", current, value)
	}
	if value < 0 && current < math.MinInt64-value {
		return 0, fmt.Errorf("current=%d value=%d", current, value)
	}
	return current + value, nil
}

func (r *GranuleReader) RangeScanCountInt64(g EncodedGranule, low, high int64) (int, error) {
	if low > high || (g.HasMinMax && (high < g.Min || low > g.Max)) {
		r.values = r.values[:0]
		return 0, nil
	}
	values, err := r.DecodeInt64(g)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, v := range values {
		if v >= low && v <= high {
			count++
		}
	}
	return count, nil
}

func EncodeInt64(dst []byte, values []int64, cfg Config) (EncodedGranule, error) {
	if len(values) == 0 {
		return EncodedGranule{}, errors.New("typedcolumn: empty granule")
	}
	if err := validateGranuleDecodeRows(len(values)); err != nil {
		return EncodedGranule{}, err
	}
	min, max := minMax(values)
	raw, err := encodeInt64Payload(dst[:0], values, cfg.Encoding)
	if err != nil {
		return EncodedGranule{}, err
	}
	selection, err := compressPayload(raw, cfg.Encoding, cfg.Compression)
	if err != nil {
		return EncodedGranule{}, err
	}
	return newEncodedGranule(len(values), min, max, true, cfg.Encoding, selection), nil
}

func DecodeInt64(dst []int64, g EncodedGranule) ([]int64, error) {
	var reader GranuleReader
	return reader.DecodeInt64Into(dst, g)
}

func decodeInt64Payload(dst []int64, raw []byte, g EncodedGranule) ([]int64, error) {
	out := dst[:0]
	switch g.Encoding {
	case EncodingRawInt64:
		var err error
		out, err = decodeLittleEndian8Payload(out, raw, g.Rows, "raw int64")
		if err != nil {
			return nil, err
		}
	case EncodingDeltaVarint:
		var err error
		out, err = decodeDeltaVarint(out, raw, g.Rows)
		if err != nil {
			return nil, err
		}
	case EncodingDoubleDeltaVarint:
		var err error
		out, err = decodeDoubleDeltaVarint(out, raw, g.Rows)
		if err != nil {
			return nil, err
		}
	case EncodingDeltaBitpack:
		var err error
		out, err = decodeDeltaBitpack(out, raw, g.Rows)
		if err != nil {
			return nil, err
		}
	case EncodingPCO:
		var err error
		out, err = pco.DecompressInt64(out, raw, g.Rows, nil)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("typedcolumn: unsupported encoding %s", g.Encoding)
	}
	return out, nil
}

func RangeScanCount(g EncodedGranule, low, high int64, scratch []int64) (int, []int64, error) {
	if low > high || (g.HasMinMax && (high < g.Min || low > g.Max)) {
		return 0, scratch[:0], nil
	}
	var reader GranuleReader
	values, err := reader.DecodeInt64Into(scratch, g)
	if err != nil {
		return 0, scratch, err
	}
	count := 0
	for _, v := range values {
		if v >= low && v <= high {
			count++
		}
	}
	return count, values, nil
}

func newEncodedGranule(rows int, min int64, max int64, hasMinMax bool, encoding Encoding, selection CompressionSelection) EncodedGranule {
	report := selection.Report
	report.Encoding = encoding
	report.ActualCompression = selection.Actual
	report.StoredBytes = len(selection.Payload)
	return EncodedGranule{
		Rows:        rows,
		HasMinMax:   hasMinMax,
		Min:         min,
		Max:         max,
		Encoding:    encoding,
		Compression: selection.Actual,
		RawBytes:    report.RawBytes,
		StoredBytes: len(selection.Payload),
		PayloadRef: PayloadRef{
			Kind:   PayloadRefInline,
			Length: len(selection.Payload),
		},
		CodecReport: report,
		Payload:     selection.Payload,
	}
}

func encodeInt64Payload(dst []byte, values []int64, encoding Encoding) ([]byte, error) {
	switch encoding {
	case EncodingRawInt64:
		return encodeLittleEndian8Payload(dst, values, "raw int64")
	case EncodingDeltaVarint:
		if len(values) == 0 {
			return dst[:0], nil
		}
		if cap(dst) < len(values)*2 {
			dst = make([]byte, 0, len(values)*2)
		} else {
			dst = dst[:0]
		}
		dst = appendZigzagVarint(dst, values[0])
		prev := values[0]
		for i := 1; i < len(values); i++ {
			v := values[i]
			dst = appendZigzagVarint(dst, v-prev)
			prev = v
		}
		return dst, nil
	case EncodingDoubleDeltaVarint:
		if len(values) == 0 {
			return dst[:0], nil
		}
		if cap(dst) < len(values)*2 {
			dst = make([]byte, 0, len(values)*2)
		} else {
			dst = dst[:0]
		}
		dst = appendZigzagVarint(dst, values[0])
		if len(values) == 1 {
			return dst, nil
		}
		prev := values[1]
		prevDelta := prev - values[0]
		dst = appendZigzagVarint(dst, prevDelta)
		for i := 2; i < len(values); i++ {
			v := values[i]
			delta := v - prev
			dst = appendZigzagVarint(dst, delta-prevDelta)
			prevDelta = delta
			prev = v
		}
		return dst, nil
	case EncodingDeltaBitpack:
		if len(values) == 0 {
			return dst[:0], nil
		}
		return encodeDeltaBitpack(dst, values), nil
	case EncodingPCO:
		return pco.CompressInt64(dst, values, nil)
	default:
		return nil, fmt.Errorf("typedcolumn: unsupported encoding %s", encoding)
	}
}

func appendZigzagVarint(dst []byte, v int64) []byte {
	u := zigzag(v)
	if u < 0x80 {
		return append(dst, byte(u))
	}
	if u < 0x4000 {
		return append(dst, byte(u)|0x80, byte(u>>7))
	}
	return binary.AppendUvarint(dst, u)
}

func unpackDeltaVarints(out []int64, raw []byte, rows int, doubleDelta bool) error {
	if rows == 0 {
		if len(raw) != 0 {
			if doubleDelta {
				return errTrailingDoubleDeltaBytes()
			}
			return errTrailingDeltaBytes()
		}
		return nil
	}
	_ = out[rows-1]
	pos := 0
	nraw := len(raw)
	for i := 0; i < rows; i++ {
		if pos >= nraw {
			if doubleDelta {
				return errMalformedDoubleDeltaVarint()
			}
			return errMalformedDeltaVarint()
		}
		b0 := raw[pos]
		if b0 < 0x80 {
			u := uint64(b0)
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos++
			continue
		}
		if pos+1 < nraw {
			b1 := raw[pos+1]
			if b1 < 0x80 {
				u := uint64(b0&0x7f) | uint64(b1)<<7
				out[i] = int64(u>>1) ^ -int64(u&1)
				pos += 2
				continue
			}
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			if doubleDelta {
				return errMalformedDoubleDeltaVarint()
			}
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
	}
	if pos != nraw {
		if doubleDelta {
			return errTrailingDoubleDeltaBytes()
		}
		return errTrailingDeltaBytes()
	}
	return nil
}

func decodeDeltaVarint(dst []int64, raw []byte, rows int) ([]int64, error) {
	if err := validateGranuleDecodeRows(rows); err != nil {
		return nil, err
	}
	if rows > len(raw) {
		return nil, fmt.Errorf("typedcolumn: delta rows=%d exceed payload bytes=%d", rows, len(raw))
	}
	out := dst[:0]
	if cap(out) < rows {
		out = make([]int64, rows)
	} else {
		out = out[:rows]
	}
	if err := unpackDeltaVarints(out, raw, rows, false); err != nil {
		return nil, err
	}
	prefixSumInt64Order1(out)
	return out, nil
}

func decodeDoubleDeltaVarint(dst []int64, raw []byte, rows int) ([]int64, error) {
	if err := validateGranuleDecodeRows(rows); err != nil {
		return nil, err
	}
	if rows > len(raw) {
		return nil, fmt.Errorf("typedcolumn: double-delta rows=%d exceed payload bytes=%d", rows, len(raw))
	}
	out := dst[:0]
	if cap(out) < rows {
		out = make([]int64, rows)
	} else {
		out = out[:rows]
	}
	if err := unpackDeltaVarints(out, raw, rows, true); err != nil {
		return nil, err
	}
	prefixSumInt64Order2(out)
	return out, nil
}

type int64Cursor struct {
	encoding     Encoding
	raw          []byte
	rows         int
	row          int
	offset       int
	prev         int64
	prevDelta    int64
	bpBlockStart int
	bpBlockEnd   int
	bpBlockRem   int
	bpBlockIdx   int
	bpMinDelta   int64
	bpBitWidth   uint8
	pcoValues    []int64
}

func (c *int64Cursor) Next() (int64, error) {
	if c.row >= c.rows {
		return 0, fmt.Errorf("typedcolumn: int64 cursor row=%d exceeds rows=%d", c.row, c.rows)
	}
	switch c.encoding {
	case EncodingRawInt64:
		v := int64(readLittleEndianUint64(c.raw[c.row*8:]))
		c.row++
		c.offset = c.row * 8
		return v, nil
	case EncodingDeltaVarint:
		u, n := binary.Uvarint(c.raw[c.offset:])
		if n <= 0 {
			return 0, errors.New("typedcolumn: malformed delta varint")
		}
		delta := unzigzag(u)
		v := delta
		if c.row > 0 {
			v = c.prev + delta
		}
		c.row++
		c.offset += n
		c.prev = v
		return v, nil
	case EncodingDoubleDeltaVarint:
		u, n := binary.Uvarint(c.raw[c.offset:])
		if n <= 0 {
			return 0, errors.New("typedcolumn: malformed double-delta varint")
		}
		encoded := unzigzag(u)
		var v int64
		switch c.row {
		case 0:
			v = encoded
		case 1:
			c.prevDelta = encoded
			v = c.prev + encoded
		default:
			delta := c.prevDelta + encoded
			v = c.prev + delta
			c.prevDelta = delta
		}
		c.row++
		c.offset += n
		c.prev = v
		return v, nil
	case EncodingDeltaBitpack:
		if c.row == 0 {
			if len(c.raw) < deltaBitpackHeaderBytes {
				return 0, errDeltaBitpackTruncatedHeader()
			}
			if c.raw[0] != deltaBitpackVersion {
				return 0, errDeltaBitpackInvalidVersion(c.raw[0])
			}
			v := int64(binary.LittleEndian.Uint64(c.raw[1:9]))
			c.prev = v
			c.offset = deltaBitpackHeaderBytes
			c.row = 1
			return v, nil
		}
		if c.bpBlockRem == 0 {
			if c.offset+deltaBitpackBlockHeaderBytes > len(c.raw) {
				return 0, errDeltaBitpackTruncatedBlockHeader()
			}
			bitWidth := c.raw[c.offset]
			if bitWidth > 64 {
				return 0, errDeltaBitpackInvalidBitWidth(bitWidth)
			}
			minDelta := int64(binary.LittleEndian.Uint64(c.raw[c.offset+1 : c.offset+9]))
			n := c.rows - c.row
			if n > deltaBitpackBlockSize {
				n = deltaBitpackBlockSize
			}
			payloadBytes := 0
			if bitWidth > 0 {
				payloadBytes = (n*int(bitWidth) + 7) / 8
			}
			blockStart := c.offset + deltaBitpackBlockHeaderBytes
			blockEnd := blockStart + payloadBytes
			if blockEnd > len(c.raw) {
				return 0, errDeltaBitpackTruncatedPayload()
			}
			if bitWidth > 0 {
				if remBits := uint((n * int(bitWidth)) & 7); remBits != 0 {
					if c.raw[blockEnd-1]&^byte((1<<remBits)-1) != 0 {
						return 0, errDeltaBitpackNonZeroPadding()
					}
				}
			}
			c.bpBitWidth = bitWidth
			c.bpMinDelta = minDelta
			c.bpBlockStart = blockStart
			c.bpBlockEnd = blockEnd
			c.bpBlockRem = n
			c.bpBlockIdx = 0
		}
		var delta int64
		if c.bpBitWidth == 0 {
			delta = c.bpMinDelta
		} else {
			u := readBitpackLSB(c.raw[c.bpBlockStart:c.bpBlockEnd], c.bpBlockIdx*int(c.bpBitWidth), c.bpBitWidth)
			delta = c.bpMinDelta + int64(u)
		}
		v := c.prev + delta
		c.prev = v
		c.row++
		c.bpBlockIdx++
		c.bpBlockRem--
		if c.bpBlockRem == 0 {
			c.offset = c.bpBlockEnd
		}
		return v, nil
	case EncodingPCO:
		v := c.pcoValues[c.row]
		c.row++
		if c.row == c.rows {
			c.offset = len(c.raw)
		}
		return v, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported encoding %s", c.encoding)
	}
}

func (c *int64Cursor) Finish() error {
	if c.row != c.rows {
		return fmt.Errorf("typedcolumn: decoded rows=%d want=%d", c.row, c.rows)
	}
	if c.encoding != EncodingRawInt64 && c.offset != len(c.raw) {
		return fmt.Errorf("typedcolumn: trailing %s bytes", c.encoding)
	}
	return nil
}

func validateGranuleDecodeRows(rows int) error {
	if rows < 0 {
		return fmt.Errorf("typedcolumn: negative rows=%d", rows)
	}
	if rows > maxGranuleDecodeRows {
		return fmt.Errorf("typedcolumn: rows=%d exceed cap %d", rows, maxGranuleDecodeRows)
	}
	return nil
}

func (c *int64Cursor) RawBytesRead() int {
	return c.offset
}

type CompressionSelection struct {
	Payload []byte
	Actual  Compression
	Scratch []byte
	Report  CodecReport
}

func zstdRingCapacity() int {
	n := runtime.GOMAXPROCS(0)
	if n < 8 {
		return 8
	}
	if n > 64 {
		return 64
	}
	return n
}

var (
	zstdEncoderRing = make(chan *zstd.Encoder, zstdRingCapacity())
	zstdEncoderPool sync.Pool
)

func getZstdEncoder() (*zstd.Encoder, error) {
	select {
	case enc := <-zstdEncoderRing:
		if enc != nil {
			return enc, nil
		}
	default:
	}
	if v := zstdEncoderPool.Get(); v != nil {
		if enc, ok := v.(*zstd.Encoder); ok && enc != nil {
			return enc, nil
		}
	}
	return zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
	)
}

func putZstdEncoder(enc *zstd.Encoder) {
	if enc == nil {
		return
	}
	select {
	case zstdEncoderRing <- enc:
	default:
		zstdEncoderPool.Put(enc)
	}
}

const zstdDecoderRingMaxMemory = 8 << 20

var zstdDecoderRing = make(chan *zstd.Decoder, zstdRingCapacity())

func getZstdDecoder(rawBytes int) (*zstd.Decoder, bool, error) {
	if rawBytes <= zstdDecoderRingMaxMemory {
		select {
		case dec := <-zstdDecoderRing:
			return dec, true, nil
		default:
		}
		dec, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(zstdDecoderRingMaxMemory),
			zstd.WithDecodeAllCapLimit(true),
		)
		return dec, err == nil, err
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(uint64(rawBytes)),
		zstd.WithDecodeAllCapLimit(true),
	)
	return dec, false, err
}

func putZstdDecoder(dec *zstd.Decoder, pooled bool) {
	if dec == nil {
		return
	}
	if pooled {
		select {
		case zstdDecoderRing <- dec:
			return
		default:
		}
	}
	dec.Close()
}

// zstdDecodeFastSlack is the trailing capacity slack (>= zstd's
// compressedBlockOverAlloc = 32 B) needed so zstd.DecodeAll selects its fast
// unrolled assembly path instead of the bounds-exact _safe_ fallback.
const zstdDecodeFastSlack = 32

func decodeZstdPayload(label string, payload []byte, rawBytes int, dst []byte) ([]byte, error) {
	if rawBytes < 0 {
		return nil, fmt.Errorf("typedcolumn: %s zstd raw bytes=%d is invalid", label, rawBytes)
	}
	dec, pooled, err := getZstdDecoder(rawBytes)
	if err != nil {
		return nil, fmt.Errorf("typedcolumn: %s zstd decoder: %w", label, err)
	}
	defer putZstdDecoder(dec, pooled)
	decodeDst := dst[:0]
	needCap := rawBytes + zstdDecodeFastSlack
	if rawBytes > math.MaxInt-zstdDecodeFastSlack {
		needCap = rawBytes
	}
	if cap(decodeDst) >= needCap {
		decodeDst = decodeDst[:0:needCap]
	} else {
		decodeDst = make([]byte, 0, needCap)
	}
	out, err := dec.DecodeAll(payload, decodeDst)
	if err != nil {
		return nil, fmt.Errorf("typedcolumn: %s zstd decode: %w", label, err)
	}
	if len(out) != rawBytes {
		return nil, fmt.Errorf("typedcolumn: %s zstd decoded length=%d want=%d", label, len(out), rawBytes)
	}
	return out, nil
}

func decodeMinLZPayload(label string, payload []byte, rawBytes int, dst []byte) ([]byte, error) {
	isMLZ, decodedLen, err := minlz.IsMinLZ(payload)
	if err != nil {
		return nil, fmt.Errorf("typedcolumn: %s minlz decoded length: %w", label, err)
	}
	if !isMLZ {
		return nil, fmt.Errorf("typedcolumn: %s minlz payload is not valid minlz", label)
	}
	if decodedLen != rawBytes {
		return nil, fmt.Errorf("typedcolumn: %s minlz decoded length=%d want=%d", label, decodedLen, rawBytes)
	}
	if cap(dst) < decodedLen {
		dst = make([]byte, decodedLen)
	} else {
		dst = dst[:decodedLen]
	}
	out, err := minlz.Decode(dst, payload)
	if err != nil {
		return nil, fmt.Errorf("typedcolumn: %s minlz decode: %w", label, err)
	}
	if len(out) != rawBytes {
		return nil, fmt.Errorf("typedcolumn: %s minlz decoded length=%d want=%d", label, len(out), rawBytes)
	}
	return out, nil
}

func admitCompressionInto(dst []byte, raw []byte, encoding Encoding, compression Compression) (CompressionSelection, error) {
	report := CodecReport{
		Encoding:             encoding,
		RequestedCompression: compression,
		ActualCompression:    compression,
		RawBytes:             len(raw),
	}
	switch compression {
	case CompressionNone:
		report.ActualCompression = CompressionNone
		report.CompressionKept = true
		report.StoredBytes = len(raw)
		return CompressionSelection{Payload: raw, Actual: CompressionNone, Scratch: dst[:0], Report: report}, nil
	case CompressionSnappy:
		need := s2.MaxEncodedLen(len(raw))
		if cap(dst) < need {
			dst = make([]byte, 0, need)
		} else {
			dst = dst[:0]
		}
		start := time.Now()
		out := s2.EncodeSnappy(dst, raw)
		report.CompressionNanos = time.Since(start).Nanoseconds()
		report.CompressionAttempted = true
		if len(out) >= len(raw) {
			report.ActualCompression = CompressionNone
			report.CompressionFallbackReason = "not_smaller"
			report.StoredBytes = len(raw)
			return CompressionSelection{Payload: raw, Actual: CompressionNone, Scratch: dst[:0], Report: report}, nil
		}
		report.ActualCompression = CompressionSnappy
		report.CompressionKept = true
		report.StoredBytes = len(out)
		return CompressionSelection{Payload: out, Actual: CompressionSnappy, Scratch: out, Report: report}, nil
	case CompressionLZ4:
		need := lz4.CompressBlockBound(len(raw))
		if cap(dst) < need {
			dst = make([]byte, need)
		} else {
			dst = dst[:need]
		}
		start := time.Now()
		n, err := lz4.CompressBlock(raw, dst, nil)
		report.CompressionNanos = time.Since(start).Nanoseconds()
		if err != nil {
			return CompressionSelection{}, err
		}
		report.CompressionAttempted = true
		if n == 0 || n >= len(raw) {
			report.ActualCompression = CompressionNone
			report.CompressionFallbackReason = "not_smaller"
			report.StoredBytes = len(raw)
			return CompressionSelection{Payload: raw, Actual: CompressionNone, Scratch: dst[:0], Report: report}, nil
		}
		out := dst[:n]
		report.ActualCompression = CompressionLZ4
		report.CompressionKept = true
		report.StoredBytes = len(out)
		return CompressionSelection{Payload: out, Actual: CompressionLZ4, Scratch: out, Report: report}, nil
	case CompressionZSTD:
		enc, err := getZstdEncoder()
		if err != nil {
			return CompressionSelection{}, err
		}
		defer putZstdEncoder(enc)
		start := time.Now()
		out := enc.EncodeAll(raw, dst[:0])
		report.CompressionNanos = time.Since(start).Nanoseconds()
		report.CompressionAttempted = true
		if len(out) >= len(raw) {
			report.ActualCompression = CompressionNone
			report.CompressionFallbackReason = "not_smaller"
			report.StoredBytes = len(raw)
			return CompressionSelection{Payload: raw, Actual: CompressionNone, Scratch: out[:0], Report: report}, nil
		}
		report.ActualCompression = CompressionZSTD
		report.CompressionKept = true
		report.StoredBytes = len(out)
		return CompressionSelection{Payload: out, Actual: CompressionZSTD, Scratch: out, Report: report}, nil
	case CompressionMinLZ:
		need := minlz.MaxEncodedLen(len(raw))
		if need < 0 {
			report.ActualCompression = CompressionNone
			report.CompressionAttempted = true
			report.CompressionFallbackReason = "not_smaller"
			report.StoredBytes = len(raw)
			return CompressionSelection{Payload: raw, Actual: CompressionNone, Scratch: dst[:0], Report: report}, nil
		}
		if cap(dst) < need {
			dst = make([]byte, need)
		} else {
			dst = dst[:need]
		}
		start := time.Now()
		out, err := minlz.Encode(dst, raw, minlz.LevelFastestSIMD)
		report.CompressionNanos = time.Since(start).Nanoseconds()
		report.CompressionAttempted = true
		if err != nil {
			if errors.Is(err, minlz.ErrTooLarge) {
				report.ActualCompression = CompressionNone
				report.CompressionFallbackReason = "not_smaller"
				report.StoredBytes = len(raw)
				return CompressionSelection{Payload: raw, Actual: CompressionNone, Scratch: dst[:0], Report: report}, nil
			}
			return CompressionSelection{}, err
		}
		if len(out) >= len(raw) {
			report.ActualCompression = CompressionNone
			report.CompressionFallbackReason = "not_smaller"
			report.StoredBytes = len(raw)
			return CompressionSelection{Payload: raw, Actual: CompressionNone, Scratch: dst[:0], Report: report}, nil
		}
		report.ActualCompression = CompressionMinLZ
		report.CompressionKept = true
		report.StoredBytes = len(out)
		return CompressionSelection{Payload: out, Actual: CompressionMinLZ, Scratch: out, Report: report}, nil
	default:
		return CompressionSelection{}, fmt.Errorf("typedcolumn: unsupported compression %s", compression)
	}
}

func compressPayload(raw []byte, encoding Encoding, compression Compression) (CompressionSelection, error) {
	selection, err := admitCompressionInto(nil, raw, encoding, compression)
	if err != nil {
		return CompressionSelection{}, err
	}
	payload := append([]byte(nil), selection.Payload...)
	selection.Payload = payload
	selection.Report.StoredBytes = len(payload)
	return selection, nil
}

func decompressPayload(g EncodedGranule) ([]byte, error) {
	var reader GranuleReader
	return reader.decompressPayload(g)
}

func (r *GranuleReader) decompressPayload(g EncodedGranule) ([]byte, error) {
	if err := validateGranule(g); err != nil {
		return nil, err
	}
	switch g.Compression {
	case CompressionNone:
		if len(g.Payload) != g.RawBytes {
			return nil, fmt.Errorf("typedcolumn: raw payload length=%d want=%d", len(g.Payload), g.RawBytes)
		}
		return g.Payload, nil
	case CompressionSnappy:
		decodedLen, err := s2.DecodedLen(g.Payload)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: snappy decoded length: %w", err)
		}
		if decodedLen != g.RawBytes {
			return nil, fmt.Errorf("typedcolumn: snappy decoded length=%d want=%d", decodedLen, g.RawBytes)
		}
		if cap(r.raw) < decodedLen {
			r.raw = make([]byte, decodedLen)
		} else {
			r.raw = r.raw[:decodedLen]
		}
		out, err := s2.Decode(r.raw, g.Payload)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: snappy decode: %w", err)
		}
		if len(out) != g.RawBytes {
			return nil, fmt.Errorf("typedcolumn: snappy decoded length=%d want=%d", len(out), g.RawBytes)
		}
		r.raw = out
		return out, nil
	case CompressionLZ4:
		if cap(r.raw) < g.RawBytes {
			r.raw = make([]byte, g.RawBytes)
		} else {
			r.raw = r.raw[:g.RawBytes]
		}
		out := r.raw
		n, err := lz4.UncompressBlock(g.Payload, out)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: lz4 decode: %w", err)
		}
		if n != g.RawBytes {
			return nil, fmt.Errorf("typedcolumn: lz4 decoded length=%d want=%d", n, g.RawBytes)
		}
		return out, nil
	case CompressionZSTD:
		if cap(r.raw) < g.RawBytes {
			r.raw = make([]byte, 0, g.RawBytes)
		} else {
			r.raw = r.raw[:0]
		}
		out, err := decodeZstdPayload("granule", g.Payload, g.RawBytes, r.raw)
		if err != nil {
			return nil, err
		}
		r.raw = out
		return out, nil
	case CompressionMinLZ:
		out, err := decodeMinLZPayload("granule", g.Payload, g.RawBytes, r.raw)
		if err != nil {
			return nil, err
		}
		r.raw = out
		return out, nil
	default:
		return nil, fmt.Errorf("typedcolumn: unsupported compression %s", g.Compression)
	}
}

func validateGranule(g EncodedGranule) error {
	if g.Rows <= 0 {
		return fmt.Errorf("typedcolumn: invalid row count %d", g.Rows)
	}
	if err := validateGranuleDecodeRows(g.Rows); err != nil {
		return err
	}
	if g.NullCount < 0 {
		return fmt.Errorf("typedcolumn: negative null count %d", g.NullCount)
	}
	if g.DefaultCount < 0 {
		return fmt.Errorf("typedcolumn: negative default count %d", g.DefaultCount)
	}
	if g.NullCount > g.Rows || g.DefaultCount > g.Rows-g.NullCount {
		return errors.New("typedcolumn: null/default count exceeds rows")
	}
	if g.RawBytes < 0 {
		return fmt.Errorf("typedcolumn: negative raw payload length %d", g.RawBytes)
	}
	if g.StoredBytes < 0 {
		return fmt.Errorf("typedcolumn: negative stored payload length %d", g.StoredBytes)
	}
	maxRaw := maxGranuleRawPayloadBytes(g.Encoding, g.Rows)
	if maxRaw < 0 {
		return fmt.Errorf("typedcolumn: unsupported encoding %s", g.Encoding)
	}
	if g.RawBytes > maxRaw {
		return fmt.Errorf("typedcolumn: raw payload length=%d exceeds max=%d", g.RawBytes, maxRaw)
	}
	maxStored, err := maxGranuleStoredPayloadBytes(g.Compression, maxRaw)
	if err != nil {
		return err
	}
	if g.StoredBytes > maxStored {
		return fmt.Errorf("typedcolumn: stored payload length=%d exceeds max=%d", g.StoredBytes, maxStored)
	}
	if len(g.Payload) > maxStored {
		return fmt.Errorf("typedcolumn: payload length=%d exceeds max=%d", len(g.Payload), maxStored)
	}
	if g.PayloadRef.Kind != PayloadRefInline {
		return fmt.Errorf("typedcolumn: unsupported payload ref kind %d", g.PayloadRef.Kind)
	}
	if g.PayloadRef.Offset != 0 {
		return fmt.Errorf("typedcolumn: inline payload offset=%d want=0", g.PayloadRef.Offset)
	}
	if g.StoredBytes != len(g.Payload) {
		return fmt.Errorf("typedcolumn: stored payload length=%d want=%d", len(g.Payload), g.StoredBytes)
	}
	if g.PayloadRef.Length != len(g.Payload) {
		return fmt.Errorf("typedcolumn: payload ref length=%d want=%d", g.PayloadRef.Length, len(g.Payload))
	}
	return nil
}

func maxGranuleRawPayloadBytes(encoding Encoding, rows int) int {
	switch encoding {
	case EncodingRawInt64:
		return rows * 8
	case EncodingDeltaVarint, EncodingDoubleDeltaVarint:
		return rows * binary.MaxVarintLen64
	case EncodingDeltaBitpack:
		return maxDeltaBitpackRawBytes(rows)
	case EncodingPCO:
		return pco.MaxEncodedBytes(rows, 8)
	case EncodingNullableInt64:
		return nullableInt64HeaderBytes + 2*bitmapBytes(rows) + rows*binary.MaxVarintLen64
	case EncodingBoolBitpackRLE:
		return 2 + rows*binary.MaxVarintLen64
	case EncodingLowCardinalityUint32:
		return 1 + binary.MaxVarintLen64 + rows*4
	case EncodingRawFloat32:
		return rows * 4
	case EncodingRawFloat64:
		return rows * 8
	case EncodingRawInt8, EncodingRawUint8:
		return rows
	case EncodingRawInt16, EncodingRawUint16, EncodingRawFloat16, EncodingRawBFloat16:
		return rows * 2
	case EncodingRawInt32, EncodingRawUint32:
		return rows * 4
	case EncodingRawUint64:
		return rows * 8
	case EncodingByteSplitFloat32Vector,
		EncodingByteSplitFloat16Vector,
		EncodingByteSplitBFloat16Vector:
		return maxByteSplitVectorGranuleRawBytes
	case EncodingRawFloat32Vector,
		EncodingRawUint8Vector,
		EncodingRawInt8Vector,
		EncodingRawUint16Vector,
		EncodingRawInt16Vector,
		EncodingRawUint32Vector,
		EncodingRawInt32Vector,
		EncodingRawUint64Vector,
		EncodingRawInt64Vector,
		EncodingRawFloat16Vector,
		EncodingRawBFloat16Vector,
		EncodingRawFloat64Vector,
		EncodingRawUint32Dense,
		EncodingRawUint32OffsetsList,
		EncodingRawBytesOffsets,
		EncodingRawFixedBytes,
		EncodingRawPackedBitVector,
		EncodingRawPackedUint2Vector,
		EncodingRawPackedUint4Vector:
		return int(^uint(0) >> 1)
	default:
		return -1
	}
}

func maxGranuleStoredPayloadBytes(compression Compression, maxRaw int) (int, error) {
	switch compression {
	case CompressionNone:
		return maxRaw, nil
	case CompressionSnappy:
		return s2.MaxEncodedLen(maxRaw), nil
	case CompressionLZ4:
		return lz4.CompressBlockBound(maxRaw), nil
	case CompressionZSTD:
		return maxRaw, nil
	case CompressionMinLZ:
		if bound := minlz.MaxEncodedLen(maxRaw); bound >= 0 {
			return bound, nil
		}
		return maxRaw, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported compression %s", compression)
	}
}

func minMax(values []int64) (int64, int64) {
	min, max := int64(math.MaxInt64), int64(math.MinInt64)
	for _, v := range values {
		if v < min {
			min = v
		}
		if v > max {
			max = v
		}
	}
	return min, max
}

func zigzag(v int64) uint64 {
	return uint64(v<<1) ^ uint64(v>>63)
}

func unzigzag(v uint64) int64 {
	return int64(v>>1) ^ -int64(v&1)
}
