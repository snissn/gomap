package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn/pco"
)

// DecodeInt64At decodes the single int64 value at row in g without allocating
// a full granule slice for raw, delta-varint, or double-delta-varint payloads.
// For other supported encodings (delta-bitpack, PCO, low-cardinality, bool),
// it reuses GranuleReader internal scratch buffers.
func (r *GranuleReader) DecodeInt64At(g EncodedGranule, row int) (int64, error) {
	if err := validateGranuleDecodeRows(g.Rows); err != nil {
		return 0, err
	}
	if row < 0 || row >= g.Rows {
		return 0, fmt.Errorf("typedcolumn: row %d outside granule rows=%d", row, g.Rows)
	}
	if g.HasMinMax && g.Min == g.Max && g.NullCount == 0 && g.DefaultCount == 0 &&
		(g.Encoding == EncodingRawInt64 || g.Encoding == EncodingDeltaVarint || g.Encoding == EncodingDoubleDeltaVarint || g.Encoding == EncodingDeltaBitpack || g.Encoding == EncodingPCO || g.Encoding == EncodingLowCardinalityUint32) {
		return g.Min, nil
	}
	switch g.Encoding {
	case EncodingLowCardinalityUint32:
		codes, err := r.DecodeUint32CodesInto(r.codes[:0], g)
		if err != nil {
			return 0, err
		}
		r.codes = codes
		if len(codes) != g.Rows {
			return 0, fmt.Errorf("typedcolumn: low-cardinality decoded rows=%d want=%d", len(codes), g.Rows)
		}
		return int64(codes[row]), nil
	case EncodingBoolBitpackRLE:
		bools, err := r.DecodeBoolInto(r.bools[:0], g)
		if err != nil {
			return 0, err
		}
		r.bools = bools
		if len(bools) != g.Rows {
			return 0, fmt.Errorf("typedcolumn: bool decoded rows=%d want=%d", len(bools), g.Rows)
		}
		if bools[row] {
			return 1, nil
		}
		return 0, nil
	}
	raw, err := r.decompressPayload(g)
	if err != nil {
		return 0, err
	}
	return r.decodeInt64PayloadAt(raw, g, row)
}

func (r *GranuleReader) decodeInt64PayloadAt(raw []byte, g EncodedGranule, row int) (int64, error) {
	switch g.Encoding {
	case EncodingRawInt64:
		if len(raw)%8 != 0 || len(raw)/8 != g.Rows {
			return 0, fmt.Errorf("typedcolumn: raw int64 length=%d rows=%d", len(raw), g.Rows)
		}
		return int64(binary.LittleEndian.Uint64(raw[row*8:])), nil
	case EncodingDeltaVarint:
		return decodeDeltaVarintAt(raw, g.Rows, row)
	case EncodingDoubleDeltaVarint:
		return decodeDoubleDeltaVarintAt(raw, g.Rows, row)
	case EncodingPCO:
		vals, err := pco.DecompressInt64(r.values[:0], raw, g.Rows, r.ensurePCOScratch())
		if err != nil {
			return 0, err
		}
		r.values = vals
		if len(vals) != g.Rows {
			return 0, fmt.Errorf("typedcolumn: pco decoded rows=%d want=%d", len(vals), g.Rows)
		}
		return vals[row], nil
	default:
		vals, err := decodeInt64Payload(r.values[:0], raw, g)
		if err != nil {
			return 0, err
		}
		r.values = vals
		if len(vals) != g.Rows {
			return 0, fmt.Errorf("typedcolumn: int64 decoded rows=%d want=%d", len(vals), g.Rows)
		}
		return vals[row], nil
	}
}

func decodeDeltaVarintAt(raw []byte, rows int, targetRow int) (int64, error) {
	if rows > len(raw) {
		return 0, fmt.Errorf("typedcolumn: delta rows=%d exceed payload bytes=%d", rows, len(raw))
	}
	pos := 0
	nraw := len(raw)
	var acc int64
	for i := 0; i <= targetRow; i++ {
		if pos >= nraw {
			return 0, errMalformedDeltaVarint()
		}
		b0 := raw[pos]
		if b0 < 0x80 {
			u := uint64(b0)
			acc += int64(u>>1) ^ -int64(u&1)
			pos++
			continue
		}
		if pos+1 < nraw {
			b1 := raw[pos+1]
			if b1 < 0x80 {
				u := uint64(b0&0x7f) | uint64(b1)<<7
				acc += int64(u>>1) ^ -int64(u&1)
				pos += 2
				continue
			}
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return 0, errMalformedDeltaVarint()
		}
		acc += unzigzag(u)
		pos += n
	}
	if targetRow == rows-1 && pos != nraw {
		return 0, errTrailingDeltaBytes()
	}
	return acc, nil
}

func decodeDoubleDeltaVarintAt(raw []byte, rows int, targetRow int) (int64, error) {
	if rows > len(raw) {
		return 0, fmt.Errorf("typedcolumn: double-delta rows=%d exceed payload bytes=%d", rows, len(raw))
	}
	pos := 0
	nraw := len(raw)
	var val int64
	var delta int64
	for i := 0; i <= targetRow; i++ {
		if pos >= nraw {
			return 0, errMalformedDoubleDeltaVarint()
		}
		var d int64
		b0 := raw[pos]
		if b0 < 0x80 {
			u := uint64(b0)
			d = int64(u>>1) ^ -int64(u&1)
			pos++
		} else if pos+1 < nraw && raw[pos+1] < 0x80 {
			u := uint64(b0&0x7f) | uint64(raw[pos+1])<<7
			d = int64(u>>1) ^ -int64(u&1)
			pos += 2
		} else {
			u, n := binary.Uvarint(raw[pos:])
			if n <= 0 {
				return 0, errMalformedDoubleDeltaVarint()
			}
			d = unzigzag(u)
			pos += n
		}
		if i == 0 {
			val = d
		} else if i == 1 {
			delta = d
			val += delta
		} else {
			delta += d
			val += delta
		}
	}
	if targetRow == rows-1 && pos != nraw {
		return 0, errTrailingDoubleDeltaBytes()
	}
	return val, nil
}

// DecodeNullableInt64At decodes the single nullable int64 value at row in g
// without allocating full-granule value or null/default slices.
func (r *GranuleReader) DecodeNullableInt64At(g EncodedGranule, row int) (val int64, isNull bool, isDefault bool, err error) {
	if g.Encoding != EncodingNullableInt64 {
		return 0, false, false, fmt.Errorf("typedcolumn: nullable int64 decode got encoding %d", g.Encoding)
	}
	if err := validateGranuleDecodeRows(g.Rows); err != nil {
		return 0, false, false, err
	}
	if row < 0 || row >= g.Rows {
		return 0, false, false, fmt.Errorf("typedcolumn: nullable int64 row %d outside granule rows=%d", row, g.Rows)
	}
	if g.NullCount == g.Rows && g.DefaultCount == 0 {
		return 0, true, false, nil
	}
	if g.HasMinMax && g.Min == g.Max && g.NullCount == 0 && g.DefaultCount == 0 {
		return g.Min, false, false, nil
	}
	raw, err := r.decompressPayload(g)
	if err != nil {
		return 0, false, false, err
	}
	header, err := parseNullableInt64Header(raw, g.Rows)
	if err != nil {
		return 0, false, false, err
	}
	nullCount, defaultCount, overlap, err := nullableBitmapCounts(header.nullMask, header.defaultMask, g.Rows)
	if err != nil {
		return 0, false, false, err
	}
	if overlap >= 0 {
		return 0, false, false, fmt.Errorf("typedcolumn: nullable int64 row %d is both null and default", overlap)
	}
	if nullCount != g.NullCount {
		return 0, false, false, fmt.Errorf("typedcolumn: nullable int64 null count=%d want metadata=%d", nullCount, g.NullCount)
	}
	if defaultCount != g.DefaultCount {
		return 0, false, false, fmt.Errorf("typedcolumn: nullable int64 default count=%d want metadata=%d", defaultCount, g.DefaultCount)
	}
	wantStoredRows := g.Rows - nullCount - defaultCount
	if header.storedRows != wantStoredRows {
		return 0, false, false, fmt.Errorf("typedcolumn: nullable int64 stored rows=%d want=%d", header.storedRows, wantStoredRows)
	}
	if nullCount > 0 && (header.nullMask[row/8]&(1<<uint(row%8))) != 0 {
		return 0, true, false, nil
	}
	if defaultCount > 0 && (header.defaultMask[row/8]&(1<<uint(row%8))) != 0 {
		return header.defaultValue, false, true, nil
	}
	storedIdx := row
	if nullCount > 0 || defaultCount > 0 {
		storedIdx = countNullablePresentBefore(header.nullMask, header.defaultMask, row)
	}
	if storedIdx < 0 || storedIdx >= header.storedRows {
		return 0, false, false, errors.New("typedcolumn: nullable int64 stored values underflow")
	}
	storedGranule := EncodedGranule{
		Rows:        header.storedRows,
		HasMinMax:   false,
		Encoding:    header.valueEncoding,
		Compression: CompressionNone,
		RawBytes:    len(header.encodedValues),
		StoredBytes: len(header.encodedValues),
		PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(header.encodedValues)},
		Payload:     header.encodedValues,
	}
	v, err := r.decodeInt64PayloadAt(header.encodedValues, storedGranule, storedIdx)
	if err != nil {
		return 0, false, false, err
	}
	return v, false, false, nil
}

func countNullablePresentBefore(nullMask, defaultMask []byte, row int) int {
	fullBytes := row / 8
	remBits := uint(row % 8)
	absent := 0
	i := 0
	for ; i+8 <= fullBytes; i += 8 {
		n := binary.LittleEndian.Uint64(nullMask[i:])
		d := binary.LittleEndian.Uint64(defaultMask[i:])
		absent += bits.OnesCount64(n | d)
	}
	for ; i < fullBytes; i++ {
		absent += bits.OnesCount8(nullMask[i] | defaultMask[i])
	}
	if remBits > 0 {
		mask := byte((1 << remBits) - 1)
		absent += bits.OnesCount8((nullMask[fullBytes] | defaultMask[fullBytes]) & mask)
	}
	return row - absent
}

// FindInt64Row searches g for target without allocating a full []int64 slice
// for raw, delta-varint, or double-delta-varint payloads. It returns
// (-1, false, nil) if target is not present, (row, false, nil) if target occurs
// once, or (row, true, nil) if target occurs more than once.
func (r *GranuleReader) FindInt64Row(g EncodedGranule, target int64) (int, bool, error) {
	if g.HasMinMax && (target < g.Min || target > g.Max) {
		return -1, false, nil
	}
	if err := validateGranuleDecodeRows(g.Rows); err != nil {
		return -1, false, err
	}
	raw, err := r.decompressPayload(g)
	if err != nil {
		return -1, false, err
	}
	switch g.Encoding {
	case EncodingRawInt64:
		if len(raw)%8 != 0 || len(raw)/8 != g.Rows {
			return -1, false, fmt.Errorf("typedcolumn: raw int64 length=%d rows=%d", len(raw), g.Rows)
		}
		found := -1
		for i := 0; i < g.Rows; i++ {
			if int64(binary.LittleEndian.Uint64(raw[i*8:])) == target {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
		return found, false, nil
	case EncodingDeltaVarint:
		if g.Rows > len(raw) {
			return -1, false, fmt.Errorf("typedcolumn: delta rows=%d exceed payload bytes=%d", g.Rows, len(raw))
		}
		pos := 0
		nraw := len(raw)
		var acc int64
		found := -1
		for i := 0; i < g.Rows; i++ {
			if pos >= nraw {
				return -1, false, errMalformedDeltaVarint()
			}
			b0 := raw[pos]
			if b0 < 0x80 {
				u := uint64(b0)
				acc += int64(u>>1) ^ -int64(u&1)
				pos++
			} else if pos+1 < nraw && raw[pos+1] < 0x80 {
				u := uint64(b0&0x7f) | uint64(raw[pos+1])<<7
				acc += int64(u>>1) ^ -int64(u&1)
				pos += 2
			} else {
				u, n := binary.Uvarint(raw[pos:])
				if n <= 0 {
					return -1, false, errMalformedDeltaVarint()
				}
				acc += unzigzag(u)
				pos += n
			}
			if acc == target {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
		if pos != nraw {
			return -1, false, errTrailingDeltaBytes()
		}
		return found, false, nil
	case EncodingDoubleDeltaVarint:
		if g.Rows > len(raw) {
			return -1, false, fmt.Errorf("typedcolumn: double-delta rows=%d exceed payload bytes=%d", g.Rows, len(raw))
		}
		pos := 0
		nraw := len(raw)
		var val int64
		var delta int64
		found := -1
		for i := 0; i < g.Rows; i++ {
			if pos >= nraw {
				return -1, false, errMalformedDoubleDeltaVarint()
			}
			var d int64
			b0 := raw[pos]
			if b0 < 0x80 {
				u := uint64(b0)
				d = int64(u>>1) ^ -int64(u&1)
				pos++
			} else if pos+1 < nraw && raw[pos+1] < 0x80 {
				u := uint64(b0&0x7f) | uint64(raw[pos+1])<<7
				d = int64(u>>1) ^ -int64(u&1)
				pos += 2
			} else {
				u, n := binary.Uvarint(raw[pos:])
				if n <= 0 {
					return -1, false, errMalformedDoubleDeltaVarint()
				}
				d = unzigzag(u)
				pos += n
			}
			if i == 0 {
				val = d
			} else if i == 1 {
				delta = d
				val += delta
			} else {
				delta += d
				val += delta
			}
			if val == target {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
		if pos != nraw {
			return -1, false, errTrailingDoubleDeltaBytes()
		}
		return found, false, nil
	default:
		vals, err := r.DecodeInt64Into(r.values[:0], g)
		if err != nil {
			return -1, false, err
		}
		r.values = vals
		found := -1
		for i, v := range vals {
			if v == target {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
		return found, false, nil
	}
}
