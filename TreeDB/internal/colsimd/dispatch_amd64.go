//go:build amd64 && !purego && !noasm

package colsimd

import (
	"encoding/binary"
	"math/bits"

	"github.com/klauspost/cpuid/v2"
)

var (
	hasAVX2     = cpuid.CPU.Supports(cpuid.AVX2, cpuid.POPCNT)
	hasAVX512VL = cpuid.CPU.Supports(cpuid.AVX512F, cpuid.AVX512VL, cpuid.POPCNT)
)

//go:noescape
func filterEqUint8MaskAVX2(src *byte, words int, target uint64, dst *uint64) int

//go:noescape
func filterEqUint16MaskAVX2(src *byte, words int, target uint64, dst *uint64) int

//go:noescape
func filterEqUint32MaskAVX2(src *byte, words int, target uint64, dst *uint64) int

//go:noescape
func countEqUint8AVX2(src *byte, n int, target uint64) int

//go:noescape
func countEqUint16AVX2(src *byte, n int, target uint64) int

//go:noescape
func countEqUint32AVX2(src *byte, n int, target uint64) int

//go:noescape
func filterEq1Uint8IndicesAVX2(v0 *byte, c0 uint64, start, rows int, dst *int, limit int) (int, int)

//go:noescape
func filterEq2Uint8IndicesAVX2(v0, v1 *byte, c0, c1 uint64, start, rows int, dst *int, limit int) (int, int)

//go:noescape
func filterEq3Uint8IndicesAVX2(v0, v1, v2 *byte, c0, c1, c2 uint64, start, rows int, dst *int, limit int) (int, int)

//go:noescape
func filterEq2Uint8IndicesMaskedAVX2(v0, v1 *byte, c0, c1 uint64, abs0, abs1 *byte, start, rows int, dst *int, limit int) (int, int)

//go:noescape
func filterEq3Uint8IndicesMaskedAVX2(v0, v1, v2 *byte, c0, c1, c2 uint64, abs0, abs1, abs2 *byte, start, rows int, dst *int, limit int) (int, int)

//go:noescape
func bitmapAnd64AVX2(dst, a, b *uint64, n int)

//go:noescape
func bitmapAndCount64AVX2(dst, a, b *uint64, n int) int

//go:noescape
func bitmapExtractIndicesAMD64(dst *int, bitmap *uint64, words int) int

//go:noescape
func bitmapExtractIndicesAVX2(dst *int, bitmap *uint64, words int, need int) int

//go:noescape
func bitmapExtractIndicesAVX512(dst *int, bitmap *uint64, words int, need int) int

//go:noescape
func bitmapExtractIndicesU32AMD64(dst *uint32, bitmap *uint64, words int) int

//go:noescape
func bitmapExtractIndicesU32AVX2(dst *uint32, bitmap *uint64, words int, need int) int

//go:noescape
func bitmapExtractIndicesU32AVX512(dst *uint32, bitmap *uint64, words int, need int) int

//go:noescape
func sumInt64AVX2(src *int64, n int) int64

//go:noescape
func minMaxInt64AVX2(src *int64, n int) (int64, int64)

//go:noescape
func filteredSumInt64AMD64(src *int64, mask *uint64, fullWords int) int64

//go:noescape
func countInt64RangeAVX2(src *int64, n int, low, high int64) int

//go:noescape
func sumSecondOfDaySquareLEAVX2(src *byte, n int) (int64, int)

func filterEqUint8Mask(src []byte, target uint8, dst []uint64) int {
	if !hasAVX2 {
		return filterEqUint8MaskScalar(src, target, dst)
	}
	n := len(src)
	words := n / 64
	count := 0
	if words > 0 {
		count = filterEqUint8MaskAVX2(&src[0], words, uint64(target), &dst[0])
	}
	if rem := n - words*64; rem > 0 {
		var mask uint64
		base := words * 64
		for i := 0; i < rem; i++ {
			if src[base+i] == target {
				mask |= uint64(1) << uint(i)
				count++
			}
		}
		dst[words] = mask
	}
	return count
}

func filterEqUint16Mask(src []byte, target uint16, dst []uint64) int {
	if !hasAVX2 {
		return filterEqUint16MaskScalar(src, target, dst)
	}
	n := len(src) / 2
	words := n / 64
	count := 0
	if words > 0 {
		count = filterEqUint16MaskAVX2(&src[0], words, uint64(target), &dst[0])
	}
	if rem := n - words*64; rem > 0 {
		var mask uint64
		base := words * 64
		for i := 0; i < rem; i++ {
			if binary.LittleEndian.Uint16(src[(base+i)*2:]) == target {
				mask |= uint64(1) << uint(i)
				count++
			}
		}
		dst[words] = mask
	}
	return count
}

func filterEqUint32Mask(src []byte, target uint32, dst []uint64) int {
	if !hasAVX2 {
		return filterEqUint32MaskScalar(src, target, dst)
	}
	n := len(src) / 4
	words := n / 64
	count := 0
	if words > 0 {
		count = filterEqUint32MaskAVX2(&src[0], words, uint64(target), &dst[0])
	}
	if rem := n - words*64; rem > 0 {
		var mask uint64
		base := words * 64
		for i := 0; i < rem; i++ {
			if binary.LittleEndian.Uint32(src[(base+i)*4:]) == target {
				mask |= uint64(1) << uint(i)
				count++
			}
		}
		dst[words] = mask
	}
	return count
}

func countEqUint8(src []byte, target uint8) int {
	if !hasAVX2 || len(src) < 32 {
		return countEqUint8Scalar(src, target)
	}
	return countEqUint8AVX2(&src[0], len(src), uint64(target))
}

func countEqUint16(src []byte, target uint16) int {
	n := len(src) / 2
	if !hasAVX2 || n < 16 {
		return countEqUint16Scalar(src, target)
	}
	return countEqUint16AVX2(&src[0], n, uint64(target))
}

func countEqUint32(src []byte, target uint32) int {
	n := len(src) / 4
	if !hasAVX2 || n < 8 {
		return countEqUint32Scalar(src, target)
	}
	return countEqUint32AVX2(&src[0], n, uint64(target))
}

func filterEq1Uint8Indices(v0 []byte, c0 uint8, start, rows int, dst []int) (int, int) {
	row, n := start, 0
	if hasAVX2 && rows-row >= 32 && len(dst) >= 32 {
		row, n = filterEq1Uint8IndicesAVX2(&v0[0], uint64(c0), start, rows, &dst[0], len(dst))
		if n == len(dst) || row >= rows {
			return row, n
		}
	}
	next, tail := filterEq1Uint8IndicesScalar(v0, c0, row, rows, dst[n:])
	return next, n + tail
}

func filterEq2Uint8Indices(v0, v1 []byte, c0, c1 uint8, start, rows int, dst []int) (int, int) {
	row, n := start, 0
	if hasAVX2 && rows-row >= 32 && len(dst) >= 32 {
		row, n = filterEq2Uint8IndicesAVX2(&v0[0], &v1[0], uint64(c0), uint64(c1), start, rows, &dst[0], len(dst))
		if n == len(dst) || row >= rows {
			return row, n
		}
	}
	next, tail := filterEq2Uint8IndicesScalar(v0, v1, c0, c1, row, rows, dst[n:])
	return next, n + tail
}

func filterEq3Uint8Indices(v0, v1, v2 []byte, c0, c1, c2 uint8, start, rows int, dst []int) (int, int) {
	row, n := start, 0
	if hasAVX2 && rows-row >= 32 && len(dst) >= 32 {
		row, n = filterEq3Uint8IndicesAVX2(&v0[0], &v1[0], &v2[0], uint64(c0), uint64(c1), uint64(c2), start, rows, &dst[0], len(dst))
		if n == len(dst) || row >= rows {
			return row, n
		}
	}
	next, tail := filterEq3Uint8IndicesScalar(v0, v1, v2, c0, c1, c2, row, rows, dst[n:])
	return next, n + tail
}

func filterEq2Uint8IndicesMasked(v0, v1 []byte, c0, c1 uint8, abs0, abs1 []byte, start, rows int, dst []int) (int, int) {
	row, n := start, 0
	if hasAVX2 && rows-row >= 32 && len(dst) >= 32 {
		if rem := row & 7; rem != 0 {
			alignEnd := row + (8 - rem)
			if alignEnd > rows {
				alignEnd = rows
			}
			var prefix int
			row, prefix = filterEq2Uint8IndicesMaskedScalar(v0, v1, c0, c1, abs0, abs1, row, alignEnd, dst)
			n += prefix
			if n == len(dst) || row >= rows {
				return row, n
			}
		}
		if rows-row >= 32 && len(dst)-n >= 32 {
			var a0, a1 *byte
			if len(abs0) != 0 {
				a0 = &abs0[0]
			}
			if len(abs1) != 0 {
				a1 = &abs1[0]
			}
			var simdN int
			row, simdN = filterEq2Uint8IndicesMaskedAVX2(&v0[0], &v1[0], uint64(c0), uint64(c1), a0, a1, row, rows, &dst[n], len(dst)-n)
			n += simdN
			if n == len(dst) || row >= rows {
				return row, n
			}
		}
	}
	next, tail := filterEq2Uint8IndicesMaskedScalar(v0, v1, c0, c1, abs0, abs1, row, rows, dst[n:])
	return next, n + tail
}

func filterEq3Uint8IndicesMasked(v0, v1, v2 []byte, c0, c1, c2 uint8, abs0, abs1, abs2 []byte, start, rows int, dst []int) (int, int) {
	row, n := start, 0
	if hasAVX2 && rows-row >= 32 && len(dst) >= 32 {
		if rem := row & 7; rem != 0 {
			alignEnd := row + (8 - rem)
			if alignEnd > rows {
				alignEnd = rows
			}
			var prefix int
			row, prefix = filterEq3Uint8IndicesMaskedScalar(v0, v1, v2, c0, c1, c2, abs0, abs1, abs2, row, alignEnd, dst)
			n += prefix
			if n == len(dst) || row >= rows {
				return row, n
			}
		}
		if rows-row >= 32 && len(dst)-n >= 32 {
			var a0, a1, a2 *byte
			if len(abs0) != 0 {
				a0 = &abs0[0]
			}
			if len(abs1) != 0 {
				a1 = &abs1[0]
			}
			if len(abs2) != 0 {
				a2 = &abs2[0]
			}
			var simdN int
			row, simdN = filterEq3Uint8IndicesMaskedAVX2(&v0[0], &v1[0], &v2[0], uint64(c0), uint64(c1), uint64(c2), a0, a1, a2, row, rows, &dst[n], len(dst)-n)
			n += simdN
			if n == len(dst) || row >= rows {
				return row, n
			}
		}
	}
	next, tail := filterEq3Uint8IndicesMaskedScalar(v0, v1, v2, c0, c1, c2, abs0, abs1, abs2, row, rows, dst[n:])
	return next, n + tail
}

func bitmapAnd64(dst, a, b []uint64) {
	if !hasAVX2 || len(dst) < 4 {
		bitmapAnd64Scalar(dst, a, b)
		return
	}
	bitmapAnd64AVX2(&dst[0], &a[0], &b[0], len(dst))
}

func bitmapAndCount64(dst, a, b []uint64) int {
	if !hasAVX2 || len(dst) < 4 {
		return bitmapAndCount64Scalar(dst, a, b)
	}
	return bitmapAndCount64AVX2(&dst[0], &a[0], &b[0], len(dst))
}

func bitmapExtractIndices(dst []int, bitmap []uint64, maxRow int) []int {
	fullWords := maxRow / 64
	if fullWords > len(bitmap) {
		fullWords = len(bitmap)
	}
	need := countBitmapBits(bitmap, maxRow)
	if need == 0 {
		return dst
	}
	oldLen := len(dst)
	if cap(dst)-oldLen < need {
		grown := make([]int, oldLen, oldLen+need)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:oldLen+need]
	written := 0
	if fullWords > 0 {
		switch {
		case hasAVX512VL && need >= fullWords*6:
			written = bitmapExtractIndicesAVX512(&dst[oldLen], &bitmap[0], fullWords, need)
		case hasAVX2 && need >= fullWords*10:
			written = bitmapExtractIndicesAVX2(&dst[oldLen], &bitmap[0], fullWords, need)
		default:
			written = bitmapExtractIndicesAMD64(&dst[oldLen], &bitmap[0], fullWords)
		}
	}
	if rem := maxRow - fullWords*64; rem > 0 && fullWords < len(bitmap) {
		word := bitmap[fullWords] & ((uint64(1) << uint(rem)) - 1)
		base := fullWords * 64
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			dst[oldLen+written] = base + bit
			written++
			word &= word - 1
		}
	}
	return dst[:oldLen+written]
}

func bitmapExtractIndicesU32(dst []uint32, bitmap []uint64, maxRow int) []uint32 {
	fullWords := maxRow / 64
	if fullWords > len(bitmap) {
		fullWords = len(bitmap)
	}
	need := countBitmapBits(bitmap, maxRow)
	if need == 0 {
		return dst
	}
	oldLen := len(dst)
	if cap(dst)-oldLen < need {
		grown := make([]uint32, oldLen, oldLen+need)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:oldLen+need]
	written := 0
	if fullWords > 0 {
		switch {
		case hasAVX512VL && need >= fullWords*4:
			written = bitmapExtractIndicesU32AVX512(&dst[oldLen], &bitmap[0], fullWords, need)
		case hasAVX2 && need >= fullWords*8:
			written = bitmapExtractIndicesU32AVX2(&dst[oldLen], &bitmap[0], fullWords, need)
		default:
			written = bitmapExtractIndicesU32AMD64(&dst[oldLen], &bitmap[0], fullWords)
		}
	}
	if rem := maxRow - fullWords*64; rem > 0 && fullWords < len(bitmap) {
		word := bitmap[fullWords] & ((uint64(1) << uint(rem)) - 1)
		base := fullWords * 64
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			dst[oldLen+written] = uint32(base + bit)
			written++
			word &= word - 1
		}
	}
	return dst[:oldLen+written]
}

func sumInt64(src []int64) int64 {
	if !hasAVX2 || len(src) < 4 {
		return sumInt64Scalar(src)
	}
	return sumInt64AVX2(&src[0], len(src))
}

func sumInt64LE(src []byte) int64 {
	n := len(src) / 8
	if !hasAVX2 || n < 4 {
		return sumInt64LEScalar(src)
	}
	return sumInt64AVX2((*int64)(unsafePointerByte(src)), n)
}

func minMaxInt64(src []int64) (int64, int64) {
	if !hasAVX2 || len(src) < 4 {
		return minMaxInt64Scalar(src)
	}
	return minMaxInt64AVX2(&src[0], len(src))
}

func minMaxInt64LE(src []byte) (int64, int64) {
	n := len(src) / 8
	if !hasAVX2 || n < 4 {
		return minMaxInt64LEScalar(src)
	}
	return minMaxInt64AVX2((*int64)(unsafePointerByte(src)), n)
}

func filteredSumInt64(src []int64, mask []uint64) int64 {
	n := len(src)
	fullWords := n / 64
	if fullWords > len(mask) {
		fullWords = len(mask)
	}
	var sum int64
	if fullWords > 0 {
		sum = filteredSumInt64AMD64(&src[0], &mask[0], fullWords)
	}
	if rem := n - fullWords*64; rem > 0 && fullWords < len(mask) {
		word := mask[fullWords] & ((uint64(1) << uint(rem)) - 1)
		base := fullWords * 64
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			sum += src[base+bit]
			word &= word - 1
		}
	}
	return sum
}

func countInt64Range(src []int64, low, high int64) int {
	if !hasAVX2 || len(src) < 4 {
		return countInt64RangeScalar(src, low, high)
	}
	return countInt64RangeAVX2(&src[0], len(src), low, high)
}

func sumSecondOfDaySquareLE(src []byte) int64 {
	if !hasAVX2 {
		return sumSecondOfDaySquareLEScalar(src)
	}
	n := len(src) / 8
	var sum int64
	i := 0
	for i < n {
		if n-i >= 4 {
			partSum, consumed := sumSecondOfDaySquareLEAVX2(&src[i*8], n-i)
			sum += partSum
			i += consumed
			if i >= n {
				break
			}
		}
		// Handle out-of-range (<0 or >=2^52) element or <4 tail in scalar.
		v := int64(binary.LittleEndian.Uint64(src[i*8:]))
		sum += secondOfDaySquareScalar(v)
		i++
	}
	return sum
}
