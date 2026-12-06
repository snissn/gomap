package vectorops

import (
	"encoding/binary"
	"math/bits"
)

// BRQBitProductImplementation identifies the active 4-plane BRQ bit-product
// backend selected for this build and CPU.
func BRQBitProductImplementation() string { return brqBitProductImplementation }

// BRQBitProduct4Plane computes the exact integer weighted popcount over 4 bit
// planes:
//
//	1*popcnt(code&q1) + 2*popcnt(code&q2) + 4*popcnt(code&q4) + 8*popcnt(code&q8)
//
// If the slices differ in length, the product is computed over the minimum
// length. Empty inputs return 0.
func BRQBitProduct4Plane(code, q1, q2, q4, q8 []byte) uint32 {
	n := brqBitProduct4PlaneMinLen(code, q1, q2, q4, q8)
	if n == 0 {
		return 0
	}
	return brqBitProduct4PlaneDispatch(code[:n], q1[:n], q2[:n], q4[:n], q8[:n])
}

// BRQScoreBatch4PlaneIndexed computes BRQBitProduct4Plane for each row selected
// by rowIDs in flat row-major packed-code storage codes (stride bytesPerCode)
// and writes the exact uint32 results into dst[:rows], where
// rows = min(len(dst), len(rowIDs)).
//
// It returns false without modifying dst when the slice/row shapes or any row
// ID are out of bounds.
func BRQScoreBatch4PlaneIndexed(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int) bool {
	rows := len(rowIDs)
	if len(dst) < rows {
		rows = len(dst)
	}
	if rows == 0 {
		return true
	}
	if !brqScoreBatch4PlaneIndexedShapeOK(codes, q1, q2, q4, q8, rowIDs, bytesPerCode, rows) {
		return false
	}
	brqScoreBatch4PlaneIndexedDispatch(dst[:rows], codes, q1[:bytesPerCode], q2[:bytesPerCode], q4[:bytesPerCode], q8[:bytesPerCode], rowIDs[:rows], bytesPerCode)
	return true
}

func brqBitProduct4PlaneMinLen(code, q1, q2, q4, q8 []byte) int {
	n := len(code)
	if len(q1) < n {
		n = len(q1)
	}
	if len(q2) < n {
		n = len(q2)
	}
	if len(q4) < n {
		n = len(q4)
	}
	if len(q8) < n {
		n = len(q8)
	}
	return n
}

func brqScoreBatch4PlaneIndexedShapeOK(codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode, rows int) bool {
	if bytesPerCode <= 0 || len(codes) < bytesPerCode || len(q1) < bytesPerCode || len(q2) < bytesPerCode || len(q4) < bytesPerCode || len(q8) < bytesPerCode {
		return false
	}
	maxRow := uint64((len(codes) - bytesPerCode) / bytesPerCode)
	for i := 0; i < rows; i++ {
		if uint64(rowIDs[i]) > maxRow {
			return false
		}
	}
	return true
}

// brqBitProduct4PlaneGeneric is the portable pure-Go 64-bit word-wise fast path
// (8x fewer popcount ops than byte-wise) plus byte tail.
func brqBitProduct4PlaneGeneric(code, q1, q2, q4, q8 []byte) uint32 {
	n := brqBitProduct4PlaneMinLen(code, q1, q2, q4, q8)
	if n == 0 {
		return 0
	}
	code = code[:n]
	q1 = q1[:n]
	q2 = q2[:n]
	q4 = q4[:n]
	q8 = q8[:n]

	var c1, c2, c4, c8 uint64
	i := 0
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(code[i:])
		c1 += uint64(bits.OnesCount64(w & binary.LittleEndian.Uint64(q1[i:])))
		c2 += uint64(bits.OnesCount64(w & binary.LittleEndian.Uint64(q2[i:])))
		c4 += uint64(bits.OnesCount64(w & binary.LittleEndian.Uint64(q4[i:])))
		c8 += uint64(bits.OnesCount64(w & binary.LittleEndian.Uint64(q8[i:])))
	}
	for ; i < n; i++ {
		b := code[i]
		c1 += uint64(bits.OnesCount8(b & q1[i]))
		c2 += uint64(bits.OnesCount8(b & q2[i]))
		c4 += uint64(bits.OnesCount8(b & q4[i]))
		c8 += uint64(bits.OnesCount8(b & q8[i]))
	}
	return uint32(c1 + (c2 << 1) + (c4 << 2) + (c8 << 3))
}

func brqScoreBatch4PlaneIndexedGeneric(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int) {
	for i, rowID := range rowIDs {
		start := int(rowID) * bytesPerCode
		dst[i] = brqBitProduct4PlaneGeneric(codes[start:start+bytesPerCode], q1, q2, q4, q8)
	}
}

type brqPopcntVariantForTest struct {
	name   string
	single func(code, q1, q2, q4, q8 []byte) uint32
	batch  func(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int)
}
