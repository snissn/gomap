package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
)

const (
	deltaBitpackVersion          = 1
	deltaBitpackHeaderBytes      = 9 // version (1) + firstValue (8)
	deltaBitpackBlockSize        = 128
	deltaBitpackBlockHeaderBytes = 9 // bitWidth (1) + minDelta (8)
)

func maxDeltaBitpackRawBytes(rows int) int {
	if rows <= 1 {
		return deltaBitpackHeaderBytes
	}
	deltas := rows - 1
	blocks := (deltas + deltaBitpackBlockSize - 1) / deltaBitpackBlockSize
	return deltaBitpackHeaderBytes + blocks*deltaBitpackBlockHeaderBytes + deltas*8
}

func maxDeltaBitpackRawBytesChecked(rows int) (int, error) {
	if rows <= 1 {
		return deltaBitpackHeaderBytes, nil
	}
	deltas := rows - 1
	blocks := (deltas + deltaBitpackBlockSize - 1) / deltaBitpackBlockSize
	blockHeaderBytes, err := checkedMulInt(blocks, deltaBitpackBlockHeaderBytes, "delta_bitpack block headers")
	if err != nil {
		return 0, err
	}
	payloadBytes, err := checkedMulInt(deltas, 8, "delta_bitpack payload bytes")
	if err != nil {
		return 0, err
	}
	total, err := checkedAddInt(deltaBitpackHeaderBytes, blockHeaderBytes, "delta_bitpack raw bytes")
	if err != nil {
		return 0, err
	}
	return checkedAddInt(total, payloadBytes, "delta_bitpack raw bytes")
}

// prefixSumInt64Order1Generic computes an in-place inclusive prefix sum over dst
// using 4-way grouped arithmetic with wrapping 64-bit semantics.
func prefixSumInt64Order1Generic(dst []int64) {
	n := len(dst)
	if n <= 1 {
		return
	}
	_ = dst[n-1]
	c := dst[0]
	i := 1
	for ; i+3 < n; i += 4 {
		a0 := dst[i]
		a1 := dst[i+1]
		a2 := dst[i+2]
		a3 := dst[i+3]
		s01 := a0 + a1
		s23 := a2 + a3
		dst[i] = c + a0
		dst[i+1] = c + s01
		dst[i+2] = c + s01 + a2
		c += s01 + s23
		dst[i+3] = c
	}
	for ; i < n; i++ {
		c += dst[i]
		dst[i] = c
	}
}

// prefixSumInt64Order2Generic computes an in-place order-2 prefix sum over dst
// (reversing double-delta encoding) using 4-way grouped arithmetic with
// wrapping 64-bit semantics.
func prefixSumInt64Order2Generic(dst []int64) {
	n := len(dst)
	if n <= 1 {
		return
	}
	_ = dst[n-1]
	v := dst[0]
	d := int64(0)
	i := 1
	for ; i+3 < n; i += 4 {
		dd0 := dst[i]
		dd1 := dst[i+1]
		dd2 := dst[i+2]
		dd3 := dst[i+3]
		d0 := d + dd0
		d1 := d0 + dd1
		d2 := d1 + dd2
		d3 := d2 + dd3
		v0 := v + d0
		v1 := v0 + d1
		v2 := v1 + d2
		v3 := v2 + d3
		dst[i] = v0
		dst[i+1] = v1
		dst[i+2] = v2
		dst[i+3] = v3
		d = d3
		v = v3
	}
	for ; i < n; i++ {
		d += dst[i]
		v += d
		dst[i] = v
	}
}

// diffInt64Order1Generic computes order-1 differences: dst[0]=src[0],
// dst[i]=src[i]-src[i-1] (wrapping 64-bit arithmetic).
func diffInt64Order1Generic(dst, src []int64) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	_ = src[n-1]
	dst[0] = src[0]
	i := 1
	for ; i+3 < n; i += 4 {
		sPrev := src[i-1]
		s0 := src[i]
		s1 := src[i+1]
		s2 := src[i+2]
		s3 := src[i+3]
		dst[i] = s0 - sPrev
		dst[i+1] = s1 - s0
		dst[i+2] = s2 - s1
		dst[i+3] = s3 - s2
	}
	for ; i < n; i++ {
		dst[i] = src[i] - src[i-1]
	}
}

// diffInt64Order2Generic computes order-2 differences in a single pass:
// dst[0]=src[0], dst[1]=src[1]-src[0], dst[i]=(src[i]-src[i-1])-(src[i-1]-src[i-2]).
func diffInt64Order2Generic(dst, src []int64) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	_ = src[n-1]
	dst[0] = src[0]
	if n == 1 {
		return
	}
	dst[1] = src[1] - src[0]
	i := 2
	for ; i+3 < n; i += 4 {
		sm2 := src[i-2]
		sm1 := src[i-1]
		s0 := src[i]
		s1 := src[i+1]
		s2 := src[i+2]
		s3 := src[i+3]
		dPrev := sm1 - sm2
		d0 := s0 - sm1
		d1 := s1 - s0
		d2 := s2 - s1
		d3 := s3 - s2
		dst[i] = d0 - dPrev
		dst[i+1] = d1 - d0
		dst[i+2] = d2 - d1
		dst[i+3] = d3 - d2
	}
	for ; i < n; i++ {
		dst[i] = (src[i] - src[i-1]) - (src[i-1] - src[i-2])
	}
}

func growBytes(dst []byte, need int) []byte {
	if cap(dst)-len(dst) >= need {
		return dst
	}
	newCap := cap(dst) * 2
	if minCap := len(dst) + need; newCap < minCap {
		newCap = minCap
	}
	next := make([]byte, len(dst), newCap)
	copy(next, dst)
	return next
}

// encodeDeltaBitpack encodes non-empty values into the v1 delta_bitpack format.
func encodeDeltaBitpack(dst []byte, values []int64) []byte {
	nVals := len(values)
	initCap := deltaBitpackHeaderBytes
	if nVals > 1 {
		initCap += ((nVals-1+deltaBitpackBlockSize-1)/deltaBitpackBlockSize)*deltaBitpackBlockHeaderBytes + (nVals - 1)
	}
	if cap(dst) < initCap {
		dst = make([]byte, deltaBitpackHeaderBytes, initCap)
	} else {
		dst = dst[:deltaBitpackHeaderBytes]
	}
	dst[0] = deltaBitpackVersion
	binary.LittleEndian.PutUint64(dst[1:9], uint64(values[0]))
	if nVals == 1 {
		return dst
	}

	var deltas [deltaBitpackBlockSize]int64
	prev := values[0]
	for pos := 1; pos < nVals; {
		n := nVals - pos
		if n > deltaBitpackBlockSize {
			n = deltaBitpackBlockSize
		}
		block := values[pos : pos+n]
		firstDelta := block[0] - prev
		deltas[0] = firstDelta
		minD := firstDelta
		maxD := firstDelta
		prev = block[0]
		for j := 1; j < n; j++ {
			v := block[j]
			d := v - prev
			deltas[j] = d
			if d < minD {
				minD = d
			}
			if d > maxD {
				maxD = d
			}
			prev = v
		}
		span := uint64(maxD) - uint64(minD)
		bitWidth := uint8(bits.Len64(span))
		payloadBytes := 0
		if bitWidth > 0 {
			payloadBytes = (n*int(bitWidth) + 7) / 8
		}
		blockBytes := deltaBitpackBlockHeaderBytes + payloadBytes
		dst = growBytes(dst, blockBytes)
		start := len(dst)
		dst = dst[:start+blockBytes]
		dst[start] = bitWidth
		binary.LittleEndian.PutUint64(dst[start+1:start+9], uint64(minD))
		if bitWidth > 0 {
			packDeltaBitpackBlock(dst[start+9:], deltas[:n], minD, bitWidth)
		}
		pos += n
	}
	return dst
}

func packDeltaBitpackBlock(out []byte, deltas []int64, minDelta int64, bitWidth uint8) {
	n := len(deltas)
	minU := uint64(minDelta)
	switch bitWidth {
	case 8:
		_ = out[n-1]
		for i, d := range deltas {
			out[i] = byte(uint64(d) - minU)
		}
	case 16:
		_ = out[n*2-1]
		for i, d := range deltas {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(uint64(d)-minU))
		}
	case 32:
		_ = out[n*4-1]
		for i, d := range deltas {
			binary.LittleEndian.PutUint32(out[i*4:], uint32(uint64(d)-minU))
		}
	case 64:
		_ = out[n*8-1]
		for i, d := range deltas {
			binary.LittleEndian.PutUint64(out[i*8:], uint64(d)-minU)
		}
	default:
		w := uint(bitWidth)
		var acc uint64
		var bitsInAcc uint
		pos := 0
		for _, d := range deltas {
			u := uint64(d) - minU
			acc |= u << bitsInAcc
			bitsInAcc += w
			if bitsInAcc >= 64 {
				binary.LittleEndian.PutUint64(out[pos:], acc)
				pos += 8
				bitsInAcc -= 64
				if bitsInAcc > 0 {
					acc = u >> (w - bitsInAcc)
				} else {
					acc = 0
				}
			}
		}
		for bitsInAcc > 0 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			if bitsInAcc >= 8 {
				bitsInAcc -= 8
			} else {
				bitsInAcc = 0
			}
		}
	}
}

func decodeDeltaBitpack(dst []int64, raw []byte, rows int) ([]int64, error) {
	if err := validateGranuleDecodeRows(rows); err != nil {
		return nil, err
	}
	if rows == 0 {
		if len(raw) != 0 {
			return nil, errDeltaBitpackTrailingBytes()
		}
		return dst[:0], nil
	}
	if len(raw) < deltaBitpackHeaderBytes {
		return nil, errDeltaBitpackTruncatedHeader()
	}
	if raw[0] != deltaBitpackVersion {
		return nil, errDeltaBitpackInvalidVersion(raw[0])
	}
	out := dst[:0]
	if cap(out) < rows {
		out = make([]int64, rows)
	} else {
		out = out[:rows]
	}
	prev := int64(binary.LittleEndian.Uint64(raw[1:9]))
	out[0] = prev
	pos := deltaBitpackHeaderBytes
	row := 1
	for row < rows {
		if pos+deltaBitpackBlockHeaderBytes > len(raw) {
			return nil, errDeltaBitpackTruncatedBlockHeader()
		}
		bitWidth := raw[pos]
		if bitWidth > 64 {
			return nil, errDeltaBitpackInvalidBitWidth(bitWidth)
		}
		minDelta := int64(binary.LittleEndian.Uint64(raw[pos+1 : pos+9]))
		pos += deltaBitpackBlockHeaderBytes
		n := rows - row
		if n > deltaBitpackBlockSize {
			n = deltaBitpackBlockSize
		}
		blockOut := out[row : row+n]
		if bitWidth == 0 {
			fillConstantDeltaBlock(blockOut, prev, minDelta)
			prev = blockOut[n-1]
			row += n
			continue
		}
		payloadBytes := (n*int(bitWidth) + 7) / 8
		if pos+payloadBytes > len(raw) {
			return nil, errDeltaBitpackTruncatedPayload()
		}
		payload := raw[pos : pos+payloadBytes]
		pos += payloadBytes
		if err := unpackDeltaBitpackBlock(blockOut, payload, n, bitWidth, minDelta); err != nil {
			return nil, err
		}
		blockOut[0] += prev
		prefixSumInt64Order1(blockOut)
		prev = blockOut[n-1]
		row += n
	}
	if pos != len(raw) {
		return nil, errDeltaBitpackTrailingBytes()
	}
	return out, nil
}

func fillConstantDeltaBlock(dst []int64, prev, minDelta int64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	if minDelta == 0 {
		for i := range dst {
			dst[i] = prev
		}
		return
	}
	v := prev
	i := 0
	d2 := minDelta + minDelta
	d3 := d2 + minDelta
	d4 := d2 + d2
	for ; i+3 < n; i += 4 {
		dst[i] = v + minDelta
		dst[i+1] = v + d2
		dst[i+2] = v + d3
		v += d4
		dst[i+3] = v
	}
	for ; i < n; i++ {
		v += minDelta
		dst[i] = v
	}
}

func unpackDeltaBitpackBlock(dst []int64, payload []byte, n int, bitWidth uint8, minDelta int64) error {
	if remBits := uint((n * int(bitWidth)) & 7); remBits != 0 {
		if payload[len(payload)-1]&^byte((1<<remBits)-1) != 0 {
			return errDeltaBitpackNonZeroPadding()
		}
	}
	_ = dst[n-1]
	switch bitWidth {
	case 8:
		_ = payload[n-1]
		for i := 0; i < n; i++ {
			dst[i] = minDelta + int64(payload[i])
		}
	case 16:
		_ = payload[n*2-1]
		for i := 0; i < n; i++ {
			dst[i] = minDelta + int64(binary.LittleEndian.Uint16(payload[i*2:]))
		}
	case 32:
		_ = payload[n*4-1]
		for i := 0; i < n; i++ {
			dst[i] = minDelta + int64(binary.LittleEndian.Uint32(payload[i*4:]))
		}
	case 64:
		_ = payload[n*8-1]
		for i := 0; i < n; i++ {
			dst[i] = minDelta + int64(binary.LittleEndian.Uint64(payload[i*8:]))
		}
	default:
		w := uint(bitWidth)
		mask := (uint64(1) << w) - 1
		var buf uint64
		var avail uint
		bytePos := 0
		plen := len(payload)
		for i := 0; i < n; i++ {
			var u uint64
			if avail >= w {
				u = buf & mask
				buf >>= w
				avail -= w
			} else if bytePos+8 <= plen {
				next := binary.LittleEndian.Uint64(payload[bytePos:])
				bytePos += 8
				need := w - avail
				u = (buf | (next << avail)) & mask
				buf = next >> need
				avail = 64 - need
			} else {
				var next uint64
				rem := plen - bytePos
				for b := 0; b < rem; b++ {
					next |= uint64(payload[bytePos+b]) << uint(b*8)
				}
				bytePos = plen
				need := w - avail
				u = (buf | (next << avail)) & mask
				buf = next >> need
				avail = uint(rem*8) - need
			}
			dst[i] = minDelta + int64(u)
		}
	}
	return nil
}

func countSumDeltaBitpack(raw []byte, rows int) (int, int64, error) {
	if rows == 0 {
		if len(raw) != 0 {
			return 0, 0, errDeltaBitpackTrailingBytes()
		}
		return 0, 0, nil
	}
	if len(raw) < deltaBitpackHeaderBytes {
		return 0, 0, errDeltaBitpackTruncatedHeader()
	}
	if raw[0] != deltaBitpackVersion {
		return 0, 0, errDeltaBitpackInvalidVersion(raw[0])
	}
	prev := int64(binary.LittleEndian.Uint64(raw[1:9]))
	sum := prev
	pos := deltaBitpackHeaderBytes
	row := 1
	var buf [deltaBitpackBlockSize]int64
	for row < rows {
		if pos+deltaBitpackBlockHeaderBytes > len(raw) {
			return 0, 0, errDeltaBitpackTruncatedBlockHeader()
		}
		bitWidth := raw[pos]
		if bitWidth > 64 {
			return 0, 0, errDeltaBitpackInvalidBitWidth(bitWidth)
		}
		minDelta := int64(binary.LittleEndian.Uint64(raw[pos+1 : pos+9]))
		pos += deltaBitpackBlockHeaderBytes
		n := rows - row
		if n > deltaBitpackBlockSize {
			n = deltaBitpackBlockSize
		}
		blockOut := buf[:n]
		if bitWidth == 0 {
			fillConstantDeltaBlock(blockOut, prev, minDelta)
		} else {
			payloadBytes := (n*int(bitWidth) + 7) / 8
			if pos+payloadBytes > len(raw) {
				return 0, 0, errDeltaBitpackTruncatedPayload()
			}
			payload := raw[pos : pos+payloadBytes]
			pos += payloadBytes
			if err := unpackDeltaBitpackBlock(blockOut, payload, n, bitWidth, minDelta); err != nil {
				return 0, 0, err
			}
			blockOut[0] += prev
			prefixSumInt64Order1(blockOut)
		}
		for _, v := range blockOut {
			if err := addCountSumInt64(&sum, v); err != nil {
				return 0, 0, err
			}
		}
		prev = blockOut[n-1]
		row += n
	}
	if pos != len(raw) {
		return 0, 0, errDeltaBitpackTrailingBytes()
	}
	return rows, sum, nil
}

// readBitpackLSB reads bitWidth (1..64) bits starting at bitOffset from payload.
func readBitpackLSB(payload []byte, bitOffset int, bitWidth uint8) uint64 {
	if bitWidth == 64 {
		return binary.LittleEndian.Uint64(payload[bitOffset>>3:])
	}
	bytePos := bitOffset >> 3
	bitShift := uint(bitOffset & 7)
	w := uint(bitWidth)
	mask := (uint64(1) << w) - 1
	if bytePos+8 <= len(payload) {
		word := binary.LittleEndian.Uint64(payload[bytePos:]) >> bitShift
		if 64-bitShift >= w {
			return word & mask
		}
		// Spans into 9th byte (possible when bitShift + w > 64).
		high := uint64(payload[bytePos+8])
		return (word | (high << (64 - bitShift))) & mask
	}
	var word uint64
	rem := len(payload) - bytePos
	for b := 0; b < rem && b < 8; b++ {
		word |= uint64(payload[bytePos+b]) << uint(b*8)
	}
	return (word >> bitShift) & mask
}

//go:noinline
func errMalformedDeltaVarint() error {
	return errors.New("typedcolumn: malformed delta varint")
}

//go:noinline
func errTrailingDeltaBytes() error {
	return errors.New("typedcolumn: trailing delta bytes")
}

//go:noinline
func errMalformedDoubleDeltaVarint() error {
	return errors.New("typedcolumn: malformed double-delta varint")
}

//go:noinline
func errTrailingDoubleDeltaBytes() error {
	return errors.New("typedcolumn: trailing double-delta bytes")
}

//go:noinline
func errDeltaBitpackTruncatedHeader() error {
	return errors.New("typedcolumn: truncated delta_bitpack header")
}

//go:noinline
func errDeltaBitpackInvalidVersion(v byte) error {
	return fmt.Errorf("typedcolumn: unsupported delta_bitpack version %d", v)
}

//go:noinline
func errDeltaBitpackTruncatedBlockHeader() error {
	return errors.New("typedcolumn: truncated delta_bitpack block header")
}

//go:noinline
func errDeltaBitpackInvalidBitWidth(bw uint8) error {
	return fmt.Errorf("typedcolumn: invalid delta_bitpack bit width %d", bw)
}

//go:noinline
func errDeltaBitpackTruncatedPayload() error {
	return errors.New("typedcolumn: truncated delta_bitpack block payload")
}

//go:noinline
func errDeltaBitpackNonZeroPadding() error {
	return errors.New("typedcolumn: non-zero delta_bitpack trailing padding bits")
}

//go:noinline
func errDeltaBitpackTrailingBytes() error {
	return errors.New("typedcolumn: trailing delta_bitpack bytes")
}
