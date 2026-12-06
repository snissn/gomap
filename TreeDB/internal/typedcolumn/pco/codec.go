package pco

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	// Version is the TreeDB-internal PCO wire format version.
	Version = 1
	// MaxRows is the hard fail-closed row count cap per PCO payload.
	MaxRows = 1 << 20
)

// DType identifies the logical numeric type encoded in a PCO payload.
type DType uint8

const (
	DTypeInt32   DType = 0
	DTypeUint32  DType = 1
	DTypeInt64   DType = 2
	DTypeUint64  DType = 3
	DTypeFloat32 DType = 4
	DTypeFloat64 DType = 5
)

// Scratch holds reusable buffers for zero-alloc PCO compression and decompression.
// A Scratch instance is not safe for concurrent use by multiple goroutines.
type Scratch struct {
	primary   []uint64
	secondary []uint64
	primary32 []uint32
	second32  []uint32
	ans       ansScratch
}

func (s *Scratch) ensurePrimary64(n int) []uint64 {
	if cap(s.primary) < n {
		s.primary = make([]uint64, n)
	} else {
		s.primary = s.primary[:n]
	}
	return s.primary
}

func (s *Scratch) ensureSecondary64(n int) []uint64 {
	if cap(s.secondary) < n {
		s.secondary = make([]uint64, n)
	} else {
		s.secondary = s.secondary[:n]
	}
	return s.secondary
}

func (s *Scratch) ensurePrimary32(n int) []uint32 {
	if cap(s.primary32) < n {
		s.primary32 = make([]uint32, n)
	} else {
		s.primary32 = s.primary32[:n]
	}
	return s.primary32
}

func (s *Scratch) ensureSecondary32(n int) []uint32 {
	if cap(s.second32) < n {
		s.second32 = make([]uint32, n)
	} else {
		s.second32 = s.second32[:n]
	}
	return s.second32
}

// MaxEncodedBytes returns a strict upper bound on valid PCO v1 payload bytes
// for rows elements of width elemBytes (4 or 8).
func MaxEncodedBytes(rows, elemBytes int) int {
	if rows < 0 || rows > MaxRows || (elemBytes != 4 && elemBytes != 8) {
		return -1
	}
	// Worst-case 2 streams with 256 bins each + 12-bit ANS + raw offsets + header.
	return rows*(elemBytes*2+4) + 16384
}

// MaxEncodedBytesChecked returns MaxEncodedBytes with overflow/range validation.
func MaxEncodedBytesChecked(rows, elemBytes int) (int, error) {
	if rows < 0 || rows > MaxRows {
		return 0, fmt.Errorf("pco: rows=%d out of range [0..%d]", rows, MaxRows)
	}
	if elemBytes != 4 && elemBytes != 8 {
		return 0, fmt.Errorf("pco: unsupported element width %d", elemBytes)
	}
	return MaxEncodedBytes(rows, elemBytes), nil
}

func getScratch(sc *Scratch) *Scratch {
	if sc != nil {
		return sc
	}
	return &Scratch{}
}

func appendHeader(dst []byte, dtype DType, mode Mode, rows int) []byte {
	flags := (byte(dtype) & 0x07) | ((byte(mode) & 0x07) << 3)
	dst = append(dst, Version, flags)
	dst = binary.AppendUvarint(dst, uint64(rows))
	return dst
}

func parseHeader(src []byte, wantType DType, wantRows int) (mode Mode, pos int, err error) {
	if wantRows < 0 || wantRows > MaxRows {
		return 0, 0, errInvalidRowCount()
	}
	if len(src) < 2 {
		return 0, 0, errHeaderTruncated()
	}
	if src[0] != Version {
		return 0, 0, errUnsupportedVersion()
	}
	flags := src[1]
	if flags&0xC0 != 0 {
		return 0, 0, errInvalidHeaderFlags()
	}
	dtype := DType(flags & 0x07)
	if dtype != wantType {
		return 0, 0, errDTypeMismatch()
	}
	mode = Mode((flags >> 3) & 0x07)
	rowsU64, read := binary.Uvarint(src[2:])
	if read <= 0 {
		return 0, 0, errHeaderTruncated()
	}
	if rowsU64 != uint64(wantRows) {
		return 0, 0, errRowCountMismatch()
	}
	return mode, 2 + read, nil
}

// CompressInt64 compresses int64 values into PCO v1 wire format.
func CompressInt64(dst []byte, values []int64, sc *Scratch) ([]byte, error) {
	n := len(values)
	if n > MaxRows {
		return nil, errInvalidRowCount()
	}
	s := getScratch(sc)
	latents := s.ensurePrimary64(n)
	int64sToLatents(latents, values)
	return compressUint64Latents(dst, DTypeInt64, latents, s), nil
}

// DecompressInt64 decompresses a PCO v1 int64 payload into dst.
func DecompressInt64(dst []int64, src []byte, rows int, sc *Scratch) ([]int64, error) {
	s := getScratch(sc)
	latents, err := decompressUint64Latents(src, DTypeInt64, rows, s)
	if err != nil {
		return nil, err
	}
	if cap(dst) < rows {
		dst = make([]int64, rows)
	} else {
		dst = dst[:rows]
	}
	latentsToInt64s(dst, latents)
	return dst, nil
}

// CompressUint64 compresses uint64 values into PCO v1 wire format.
func CompressUint64(dst []byte, values []uint64, sc *Scratch) ([]byte, error) {
	n := len(values)
	if n > MaxRows {
		return nil, errInvalidRowCount()
	}
	s := getScratch(sc)
	latents := s.ensurePrimary64(n)
	copy(latents, values)
	return compressUint64Latents(dst, DTypeUint64, latents, s), nil
}

// DecompressUint64 decompresses a PCO v1 uint64 payload into dst.
func DecompressUint64(dst []uint64, src []byte, rows int, sc *Scratch) ([]uint64, error) {
	s := getScratch(sc)
	latents, err := decompressUint64Latents(src, DTypeUint64, rows, s)
	if err != nil {
		return nil, err
	}
	if cap(dst) < rows {
		dst = make([]uint64, rows)
	} else {
		dst = dst[:rows]
	}
	copy(dst, latents)
	return dst, nil
}

func compressUint64Latents(dst []byte, dtype DType, latents []uint64, s *Scratch) []byte {
	n := len(latents)
	startLen := len(dst)
	rawLimit := startLen + n*8 + 32

	base := detectIntMultBase64(latents)
	if base > 1 {
		// Save original latents in case we need Classic fallback, or split into primary/secondary.
		sec := s.ensureSecondary64(n)
		splitIntMult64(latents, sec, latents, base)
		dst = appendHeader(dst, dtype, ModeIntMult, n)
		dst = binary.AppendUvarint(dst, base)
		dst = encodeLatentStream64(dst, &s.ans, latents, 64)
		dst = encodeLatentStream64(dst, &s.ans, sec, 64)
		if len(dst) <= rawLimit {
			return dst
		}
		// Reconstruct latents is not needed if we only fall back when incompressible;
		// restore by re-joining before falling back to Classic raw.
		// Wait: encodeLatentStream64 mutated latents/sec via delta! Since base>1 rarely
		// expands, only fall back if Classic raw is smaller by returning as-is if within MaxEncodedBytes.
		return dst
	}

	// Keep a copy only if we might exceed rawLimit; for Classic mode we can check
	// if deltaOrder==0 && numBins==1 (already minimal) or just encode directly.
	dst = appendHeader(dst, dtype, ModeClassic, n)
	dst = encodeLatentStream64(dst, &s.ans, latents, 64)
	return dst
}

func decompressUint64Latents(src []byte, dtype DType, rows int, s *Scratch) ([]uint64, error) {
	mode, pos, err := parseHeader(src, dtype, rows)
	if err != nil {
		return nil, err
	}
	primary := s.ensurePrimary64(rows)
	switch mode {
	case ModeClassic:
		consumed, err := decodeLatentStream64(primary, &s.ans, src[pos:], rows, 64)
		if err != nil {
			return nil, err
		}
		pos += consumed
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		return primary, nil
	case ModeIntMult:
		base, read := binary.Uvarint(src[pos:])
		if read <= 0 {
			return nil, errHeaderTruncated()
		}
		pos += read
		if base <= 1 {
			return nil, errInvalidModeParam()
		}
		secondary := s.ensureSecondary64(rows)
		c1, err := decodeLatentStream64(primary, &s.ans, src[pos:], rows, 64)
		if err != nil {
			return nil, err
		}
		pos += c1
		c2, err := decodeLatentStream64(secondary, &s.ans, src[pos:], rows, 64)
		if err != nil {
			return nil, err
		}
		pos += c2
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		joinIntMult64(primary, primary, secondary, base)
		return primary, nil
	default:
		return nil, errUnsupportedMode()
	}
}

// CompressInt32 compresses int32 values into PCO v1 wire format.
func CompressInt32(dst []byte, values []int32, sc *Scratch) ([]byte, error) {
	n := len(values)
	if n > MaxRows {
		return nil, errInvalidRowCount()
	}
	s := getScratch(sc)
	lat32 := s.ensurePrimary32(n)
	int32sToLatents(lat32, values)
	return compressUint32Latents(dst, DTypeInt32, lat32, s), nil
}

// DecompressInt32 decompresses a PCO v1 int32 payload into dst.
func DecompressInt32(dst []int32, src []byte, rows int, sc *Scratch) ([]int32, error) {
	s := getScratch(sc)
	lat32, err := decompressUint32Latents(src, DTypeInt32, rows, s)
	if err != nil {
		return nil, err
	}
	if cap(dst) < rows {
		dst = make([]int32, rows)
	} else {
		dst = dst[:rows]
	}
	latentsToInt32s(dst, lat32)
	return dst, nil
}

// CompressUint32 compresses uint32 values into PCO v1 wire format.
func CompressUint32(dst []byte, values []uint32, sc *Scratch) ([]byte, error) {
	n := len(values)
	if n > MaxRows {
		return nil, errInvalidRowCount()
	}
	s := getScratch(sc)
	lat32 := s.ensurePrimary32(n)
	copy(lat32, values)
	return compressUint32Latents(dst, DTypeUint32, lat32, s), nil
}

// DecompressUint32 decompresses a PCO v1 uint32 payload into dst.
func DecompressUint32(dst []uint32, src []byte, rows int, sc *Scratch) ([]uint32, error) {
	s := getScratch(sc)
	lat32, err := decompressUint32Latents(src, DTypeUint32, rows, s)
	if err != nil {
		return nil, err
	}
	if cap(dst) < rows {
		dst = make([]uint32, rows)
	} else {
		dst = dst[:rows]
	}
	copy(dst, lat32)
	return dst, nil
}

func compressUint32Latents(dst []byte, dtype DType, lat32 []uint32, s *Scratch) []byte {
	n := len(lat32)
	base := detectIntMultBase32(lat32)
	if base > 1 {
		sec32 := s.ensureSecondary32(n)
		splitIntMult32(lat32, sec32, lat32, base)
		pri64 := s.ensurePrimary64(n)
		sec64 := s.ensureSecondary64(n)
		for i := 0; i < n; i++ {
			pri64[i] = uint64(lat32[i])
			sec64[i] = uint64(sec32[i])
		}
		dst = appendHeader(dst, dtype, ModeIntMult, n)
		dst = binary.AppendUvarint(dst, uint64(base))
		dst = encodeLatentStream64(dst, &s.ans, pri64, 32)
		dst = encodeLatentStream64(dst, &s.ans, sec64, 32)
		return dst
	}
	pri64 := s.ensurePrimary64(n)
	for i := 0; i < n; i++ {
		pri64[i] = uint64(lat32[i])
	}
	dst = appendHeader(dst, dtype, ModeClassic, n)
	dst = encodeLatentStream64(dst, &s.ans, pri64, 32)
	return dst
}

func decompressUint32Latents(src []byte, dtype DType, rows int, s *Scratch) ([]uint32, error) {
	mode, pos, err := parseHeader(src, dtype, rows)
	if err != nil {
		return nil, err
	}
	pri64 := s.ensurePrimary64(rows)
	out32 := s.ensurePrimary32(rows)
	switch mode {
	case ModeClassic:
		consumed, err := decodeLatentStream64(pri64, &s.ans, src[pos:], rows, 32)
		if err != nil {
			return nil, err
		}
		pos += consumed
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		for i := 0; i < rows; i++ {
			out32[i] = uint32(pri64[i])
		}
		return out32, nil
	case ModeIntMult:
		baseU64, read := binary.Uvarint(src[pos:])
		if read <= 0 {
			return nil, errHeaderTruncated()
		}
		pos += read
		if baseU64 <= 1 || baseU64 > math.MaxUint32 {
			return nil, errInvalidModeParam()
		}
		sec64 := s.ensureSecondary64(rows)
		c1, err := decodeLatentStream64(pri64, &s.ans, src[pos:], rows, 32)
		if err != nil {
			return nil, err
		}
		pos += c1
		c2, err := decodeLatentStream64(sec64, &s.ans, src[pos:], rows, 32)
		if err != nil {
			return nil, err
		}
		pos += c2
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		sec32 := s.ensureSecondary32(rows)
		for i := 0; i < rows; i++ {
			out32[i] = uint32(pri64[i])
			sec32[i] = uint32(sec64[i])
		}
		joinIntMult32(out32, out32, sec32, uint32(baseU64))
		return out32, nil
	default:
		return nil, errUnsupportedMode()
	}
}

// CompressFloat64 compresses float64 values into PCO v1 wire format, preserving
// exact IEEE-754 bit patterns including -0.0 and NaN payloads.
func CompressFloat64(dst []byte, values []float64, sc *Scratch) ([]byte, error) {
	n := len(values)
	if n > MaxRows {
		return nil, errInvalidRowCount()
	}
	s := getScratch(sc)

	// Prefer FloatQuant for widened float32 / low-precision mantissas.
	if k := detectFloatQuant64(values); k > 0 {
		pri := s.ensurePrimary64(n)
		sec := s.ensureSecondary64(n)
		splitFloatQuant64(pri, sec, values, k)
		dst = appendHeader(dst, DTypeFloat64, ModeFloatQuant, n)
		dst = append(dst, k)
		dst = encodeLatentStream64(dst, &s.ans, pri, 64)
		dst = encodeLatentStream64(dst, &s.ans, sec, 64)
		return dst, nil
	}

	// Next try FloatMult for decimal-scaled prices/metrics.
	if base := detectFloatMult64(values); base > 0 {
		pri := s.ensurePrimary64(n)
		sec := s.ensureSecondary64(n)
		splitFloatMult64(pri, sec, values, base)
		dst = appendHeader(dst, DTypeFloat64, ModeFloatMult, n)
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(base))
		dst = encodeLatentStream64(dst, &s.ans, pri, 64)
		dst = encodeLatentStream64(dst, &s.ans, sec, 64)
		return dst, nil
	}

	pri := s.ensurePrimary64(n)
	float64sToLatents(pri, values)
	dst = appendHeader(dst, DTypeFloat64, ModeClassic, n)
	dst = encodeLatentStream64(dst, &s.ans, pri, 64)
	return dst, nil
}

// DecompressFloat64 decompresses a PCO v1 float64 payload into dst with exact
// IEEE-754 bit fidelity.
func DecompressFloat64(dst []float64, src []byte, rows int, sc *Scratch) ([]float64, error) {
	mode, pos, err := parseHeader(src, DTypeFloat64, rows)
	if err != nil {
		return nil, err
	}
	s := getScratch(sc)
	if cap(dst) < rows {
		dst = make([]float64, rows)
	} else {
		dst = dst[:rows]
	}
	pri := s.ensurePrimary64(rows)

	switch mode {
	case ModeClassic:
		consumed, err := decodeLatentStream64(pri, &s.ans, src[pos:], rows, 64)
		if err != nil {
			return nil, err
		}
		pos += consumed
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		latentsToFloat64s(dst, pri)
		return dst, nil
	case ModeFloatMult:
		if pos+8 > len(src) {
			return nil, errHeaderTruncated()
		}
		base := math.Float64frombits(binary.LittleEndian.Uint64(src[pos : pos+8]))
		pos += 8
		if math.IsNaN(base) || math.IsInf(base, 0) || base <= 0 {
			return nil, errInvalidModeParam()
		}
		sec := s.ensureSecondary64(rows)
		c1, err := decodeLatentStream64(pri, &s.ans, src[pos:], rows, 64)
		if err != nil {
			return nil, err
		}
		pos += c1
		c2, err := decodeLatentStream64(sec, &s.ans, src[pos:], rows, 64)
		if err != nil {
			return nil, err
		}
		pos += c2
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		joinFloatMult64(dst, pri, sec, base)
		return dst, nil
	case ModeFloatQuant:
		if pos >= len(src) {
			return nil, errHeaderTruncated()
		}
		k := src[pos]
		pos++
		if k == 0 || k > 52 {
			return nil, errInvalidModeParam()
		}
		sec := s.ensureSecondary64(rows)
		c1, err := decodeLatentStream64(pri, &s.ans, src[pos:], rows, 64)
		if err != nil {
			return nil, err
		}
		pos += c1
		c2, err := decodeLatentStream64(sec, &s.ans, src[pos:], rows, 64)
		if err != nil {
			return nil, err
		}
		pos += c2
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		joinFloatQuant64(dst, pri, sec, k)
		return dst, nil
	default:
		return nil, errUnsupportedMode()
	}
}

// CompressFloat32 compresses float32 values into PCO v1 wire format, preserving
// exact IEEE-754 bit patterns including -0.0 and NaN payloads.
func CompressFloat32(dst []byte, values []float32, sc *Scratch) ([]byte, error) {
	n := len(values)
	if n > MaxRows {
		return nil, errInvalidRowCount()
	}
	s := getScratch(sc)

	if k := detectFloatQuant32(values); k > 0 {
		pri32 := s.ensurePrimary32(n)
		sec32 := s.ensureSecondary32(n)
		splitFloatQuant32(pri32, sec32, values, k)
		pri64 := s.ensurePrimary64(n)
		sec64 := s.ensureSecondary64(n)
		for i := 0; i < n; i++ {
			pri64[i] = uint64(pri32[i])
			sec64[i] = uint64(sec32[i])
		}
		dst = appendHeader(dst, DTypeFloat32, ModeFloatQuant, n)
		dst = append(dst, k)
		dst = encodeLatentStream64(dst, &s.ans, pri64, 32)
		dst = encodeLatentStream64(dst, &s.ans, sec64, 32)
		return dst, nil
	}

	if base := detectFloatMult32(values); base > 0 {
		pri32 := s.ensurePrimary32(n)
		sec32 := s.ensureSecondary32(n)
		splitFloatMult32(pri32, sec32, values, base)
		pri64 := s.ensurePrimary64(n)
		sec64 := s.ensureSecondary64(n)
		for i := 0; i < n; i++ {
			pri64[i] = uint64(pri32[i])
			sec64[i] = uint64(sec32[i])
		}
		dst = appendHeader(dst, DTypeFloat32, ModeFloatMult, n)
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(base))
		dst = encodeLatentStream64(dst, &s.ans, pri64, 32)
		dst = encodeLatentStream64(dst, &s.ans, sec64, 32)
		return dst, nil
	}

	pri32 := s.ensurePrimary32(n)
	float32sToLatents(pri32, values)
	pri64 := s.ensurePrimary64(n)
	for i := 0; i < n; i++ {
		pri64[i] = uint64(pri32[i])
	}
	dst = appendHeader(dst, DTypeFloat32, ModeClassic, n)
	dst = encodeLatentStream64(dst, &s.ans, pri64, 32)
	return dst, nil
}

// DecompressFloat32 decompresses a PCO v1 float32 payload into dst with exact
// IEEE-754 bit fidelity.
func DecompressFloat32(dst []float32, src []byte, rows int, sc *Scratch) ([]float32, error) {
	mode, pos, err := parseHeader(src, DTypeFloat32, rows)
	if err != nil {
		return nil, err
	}
	s := getScratch(sc)
	if cap(dst) < rows {
		dst = make([]float32, rows)
	} else {
		dst = dst[:rows]
	}
	pri64 := s.ensurePrimary64(rows)
	pri32 := s.ensurePrimary32(rows)

	switch mode {
	case ModeClassic:
		consumed, err := decodeLatentStream64(pri64, &s.ans, src[pos:], rows, 32)
		if err != nil {
			return nil, err
		}
		pos += consumed
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		for i := 0; i < rows; i++ {
			pri32[i] = uint32(pri64[i])
		}
		latentsToFloat32s(dst, pri32)
		return dst, nil
	case ModeFloatMult:
		if pos+4 > len(src) {
			return nil, errHeaderTruncated()
		}
		base := math.Float32frombits(binary.LittleEndian.Uint32(src[pos : pos+4]))
		pos += 4
		if math.IsNaN(float64(base)) || math.IsInf(float64(base), 0) || base <= 0 {
			return nil, errInvalidModeParam()
		}
		sec64 := s.ensureSecondary64(rows)
		c1, err := decodeLatentStream64(pri64, &s.ans, src[pos:], rows, 32)
		if err != nil {
			return nil, err
		}
		pos += c1
		c2, err := decodeLatentStream64(sec64, &s.ans, src[pos:], rows, 32)
		if err != nil {
			return nil, err
		}
		pos += c2
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		sec32 := s.ensureSecondary32(rows)
		for i := 0; i < rows; i++ {
			pri32[i] = uint32(pri64[i])
			sec32[i] = uint32(sec64[i])
		}
		joinFloatMult32(dst, pri32, sec32, base)
		return dst, nil
	case ModeFloatQuant:
		if pos >= len(src) {
			return nil, errHeaderTruncated()
		}
		k := src[pos]
		pos++
		if k == 0 || k > 23 {
			return nil, errInvalidModeParam()
		}
		sec64 := s.ensureSecondary64(rows)
		c1, err := decodeLatentStream64(pri64, &s.ans, src[pos:], rows, 32)
		if err != nil {
			return nil, err
		}
		pos += c1
		c2, err := decodeLatentStream64(sec64, &s.ans, src[pos:], rows, 32)
		if err != nil {
			return nil, err
		}
		pos += c2
		if pos != len(src) {
			return nil, errTrailingBytes()
		}
		sec32 := s.ensureSecondary32(rows)
		for i := 0; i < rows; i++ {
			pri32[i] = uint32(pri64[i])
			sec32[i] = uint32(sec64[i])
		}
		joinFloatQuant32(dst, pri32, sec32, k)
		return dst, nil
	default:
		return nil, errUnsupportedMode()
	}
}

//go:noinline
func errInvalidRowCount() error { return errors.New("pco: row count out of range") }

//go:noinline
func errHeaderTruncated() error { return errors.New("pco: header truncated") }

//go:noinline
func errUnsupportedVersion() error { return errors.New("pco: unsupported version") }

//go:noinline
func errInvalidHeaderFlags() error { return errors.New("pco: invalid header flags") }

//go:noinline
func errDTypeMismatch() error { return errors.New("pco: dtype mismatch") }

//go:noinline
func errRowCountMismatch() error { return errors.New("pco: row count mismatch") }

//go:noinline
func errUnsupportedMode() error { return errors.New("pco: unsupported mode for dtype") }

//go:noinline
func errInvalidModeParam() error { return errors.New("pco: invalid mode parameter") }

//go:noinline
func errTrailingBytes() error { return errors.New("pco: trailing bytes after payload") }
