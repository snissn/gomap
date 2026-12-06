// Package colsimd provides AVX2 (amd64) and NEON (arm64) SIMD kernels with
// pure-Go fallbacks for typed-column predicate filtering, bitmap AND/TZCNT
// extraction, and int64 qexpr/aggregation loops.
package colsimd

import (
	"encoding/binary"
	"math/bits"
)

// FilterEqUint8Mask sets bit i in dst[i>>6] iff src[i] == target, clearing all
// other bits in dst[:(len(src)+63)/64], and returns the total number of matches.
// Caller must ensure len(dst) >= (len(src)+63)/64.
func FilterEqUint8Mask(src []byte, target uint8, dst []uint64) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	return filterEqUint8Mask(src, target, dst)
}

// FilterEqUint16Mask evaluates equality on little-endian uint16 elements in src
// (count = len(src)/2), writing a bitmask into dst[:(count+63)/64] and returning
// the match count. Caller must ensure len(dst) >= (len(src)/2+63)/64.
func FilterEqUint16Mask(src []byte, target uint16, dst []uint64) int {
	n := len(src) / 2
	if n == 0 {
		return 0
	}
	return filterEqUint16Mask(src[:n*2], target, dst)
}

// FilterEqUint32Mask evaluates equality on little-endian uint32 elements in src
// (count = len(src)/4), writing a bitmask into dst[:(count+63)/64] and returning
// the match count. Caller must ensure len(dst) >= (len(src)/4+63)/64.
func FilterEqUint32Mask(src []byte, target uint32, dst []uint64) int {
	n := len(src) / 4
	if n == 0 {
		return 0
	}
	return filterEqUint32Mask(src[:n*4], target, dst)
}

// CountEqUint8 returns the number of elements in src equal to target.
func CountEqUint8(src []byte, target uint8) int {
	if len(src) == 0 {
		return 0
	}
	return countEqUint8(src, target)
}

// CountEqUint16 returns the number of little-endian uint16 elements in src equal
// to target.
func CountEqUint16(src []byte, target uint16) int {
	n := len(src) / 2
	if n == 0 {
		return 0
	}
	return countEqUint16(src[:n*2], target)
}

// CountEqUint32 returns the number of little-endian uint32 elements in src equal
// to target.
func CountEqUint32(src []byte, target uint32) int {
	n := len(src) / 4
	if n == 0 {
		return 0
	}
	return countEqUint32(src[:n*4], target)
}

// FilterEq1Uint8Indices scans rows in [start, rows) where v0[row] == c0 and
// writes matching row indices into dst, stopping when rows is reached or dst is
// full. It returns (nextRow, count).
func FilterEq1Uint8Indices(v0 []byte, c0 uint8, start, rows int, dst []int) (int, int) {
	if start >= rows || len(dst) == 0 {
		return start, 0
	}
	return filterEq1Uint8Indices(v0[:rows], c0, start, rows, dst)
}

// FilterEq2Uint8Indices scans rows in [start, rows) where
// v0[row] == c0 && v1[row] == c1 and writes matching row indices into dst.
func FilterEq2Uint8Indices(v0, v1 []byte, c0, c1 uint8, start, rows int, dst []int) (int, int) {
	if start >= rows || len(dst) == 0 {
		return start, 0
	}
	return filterEq2Uint8Indices(v0[:rows], v1[:rows], c0, c1, start, rows, dst)
}

// FilterEq3Uint8Indices scans rows in [start, rows) where
// v0[row] == c0 && v1[row] == c1 && v2[row] == c2 and writes matching row
// indices into dst.
func FilterEq3Uint8Indices(v0, v1, v2 []byte, c0, c1, c2 uint8, start, rows int, dst []int) (int, int) {
	if start >= rows || len(dst) == 0 {
		return start, 0
	}
	return filterEq3Uint8Indices(v0[:rows], v1[:rows], v2[:rows], c0, c1, c2, start, rows, dst)
}

// FilterEq2Uint8IndicesMasked scans rows in [start, rows) where
// v0[row] == c0 && v1[row] == c1 and neither abs0 nor abs1 marks row absent,
// writing matching row indices into dst. Each non-empty absent bitmap must
// have length >= (rows+7)/8. It returns (nextRow, count).
func FilterEq2Uint8IndicesMasked(v0, v1 []byte, c0, c1 uint8, abs0, abs1 []byte, start, rows int, dst []int) (int, int) {
	if start >= rows || len(dst) == 0 {
		return start, 0
	}
	if len(abs0) == 0 && len(abs1) == 0 {
		return filterEq2Uint8Indices(v0[:rows], v1[:rows], c0, c1, start, rows, dst)
	}
	absBytes := (rows + 7) >> 3
	if len(abs0) != 0 {
		abs0 = abs0[:absBytes]
	}
	if len(abs1) != 0 {
		abs1 = abs1[:absBytes]
	}
	return filterEq2Uint8IndicesMasked(v0[:rows], v1[:rows], c0, c1, abs0, abs1, start, rows, dst)
}

// FilterEq3Uint8IndicesMasked scans rows in [start, rows) where
// v0[row] == c0 && v1[row] == c1 && v2[row] == c2 and none of abs0, abs1, abs2
// marks row absent, writing matching row indices into dst. Each non-empty
// absent bitmap must have length >= (rows+7)/8. It returns (nextRow, count).
func FilterEq3Uint8IndicesMasked(v0, v1, v2 []byte, c0, c1, c2 uint8, abs0, abs1, abs2 []byte, start, rows int, dst []int) (int, int) {
	if start >= rows || len(dst) == 0 {
		return start, 0
	}
	if len(abs0) == 0 && len(abs1) == 0 && len(abs2) == 0 {
		return filterEq3Uint8Indices(v0[:rows], v1[:rows], v2[:rows], c0, c1, c2, start, rows, dst)
	}
	absBytes := (rows + 7) >> 3
	if len(abs0) != 0 {
		abs0 = abs0[:absBytes]
	}
	if len(abs1) != 0 {
		abs1 = abs1[:absBytes]
	}
	if len(abs2) != 0 {
		abs2 = abs2[:absBytes]
	}
	return filterEq3Uint8IndicesMasked(v0[:rows], v1[:rows], v2[:rows], c0, c1, c2, abs0, abs1, abs2, start, rows, dst)
}

// BitmapAnd64 computes dst[i] = a[i] & b[i] for i in [0, len(dst)).
// Caller must ensure len(a) >= len(dst) and len(b) >= len(dst).
func BitmapAnd64(dst, a, b []uint64) {
	if len(dst) == 0 {
		return
	}
	bitmapAnd64(dst, a[:len(dst)], b[:len(dst)])
}

// BitmapAndCount64 computes dst[i] = a[i] & b[i] for i in [0, len(dst)) and
// returns the total number of set bits in dst.
func BitmapAndCount64(dst, a, b []uint64) int {
	if len(dst) == 0 {
		return 0
	}
	return bitmapAndCount64(dst, a[:len(dst)], b[:len(dst)])
}

// BitmapExtractIndices appends all set bit indices < maxRow from bitmap to dst.
func BitmapExtractIndices(dst []int, bitmap []uint64, maxRow int) []int {
	if maxRow <= 0 || len(bitmap) == 0 {
		return dst
	}
	return bitmapExtractIndices(dst, bitmap, maxRow)
}

// BitmapExtractIndicesU32 appends all set bit indices < maxRow from bitmap to
// dst as uint32 values.
func BitmapExtractIndicesU32(dst []uint32, bitmap []uint64, maxRow int) []uint32 {
	if maxRow <= 0 || len(bitmap) == 0 {
		return dst
	}
	return bitmapExtractIndicesU32(dst, bitmap, maxRow)
}

// SumInt64 returns the wrapping two's-complement sum of all elements in src.
func SumInt64(src []int64) int64 {
	if len(src) == 0 {
		return 0
	}
	return sumInt64(src)
}

// SumInt64LE returns the wrapping two's-complement sum of little-endian int64
// elements in src (count = len(src)/8).
func SumInt64LE(src []byte) int64 {
	n := len(src) / 8
	if n == 0 {
		return 0
	}
	return sumInt64LE(src[:n*8])
}

// MinMaxInt64 returns the minimum and maximum signed int64 values in src.
func MinMaxInt64(src []int64) (int64, int64, bool) {
	if len(src) == 0 {
		return 0, 0, false
	}
	minV, maxV := minMaxInt64(src)
	return minV, maxV, true
}

// MinMaxInt64LE returns the minimum and maximum signed little-endian int64
// values in src (count = len(src)/8).
func MinMaxInt64LE(src []byte) (int64, int64, bool) {
	n := len(src) / 8
	if n == 0 {
		return 0, 0, false
	}
	minV, maxV := minMaxInt64LE(src[:n*8])
	return minV, maxV, true
}

// FilteredSumInt64 returns the wrapping sum of src[i] for all i where bit i in
// mask is set.
func FilteredSumInt64(src []int64, mask []uint64) int64 {
	if len(src) == 0 || len(mask) == 0 {
		return 0
	}
	return filteredSumInt64(src, mask)
}

// CountInt64Range returns the number of elements v in src with low <= v <= high.
func CountInt64Range(src []int64, low, high int64) int {
	if len(src) == 0 || low > high {
		return 0
	}
	return countInt64Range(src, low, high)
}

// SumSecondOfDaySquareLE computes sum(((floor(micros/1_000_000) mod 86_400)^2))
// over little-endian int64 microsecond timestamps in src (count = len(src)/8).
func SumSecondOfDaySquareLE(src []byte) int64 {
	n := len(src) / 8
	if n == 0 {
		return 0
	}
	return sumSecondOfDaySquareLE(src[:n*8])
}

// --- Scalar reference implementations (also used as fallback & test oracles) ---

func filterEqUint8MaskScalar(src []byte, target uint8, dst []uint64) int {
	n := len(src)
	words := (n + 63) / 64
	count := 0
	for w := 0; w < words; w++ {
		base := w * 64
		end := base + 64
		if end > n {
			end = n
		}
		var mask uint64
		for i := base; i < end; i++ {
			if src[i] == target {
				mask |= uint64(1) << uint(i-base)
				count++
			}
		}
		dst[w] = mask
	}
	return count
}

func filterEqUint16MaskScalar(src []byte, target uint16, dst []uint64) int {
	n := len(src) / 2
	words := (n + 63) / 64
	count := 0
	for w := 0; w < words; w++ {
		base := w * 64
		end := base + 64
		if end > n {
			end = n
		}
		var mask uint64
		for i := base; i < end; i++ {
			if binary.LittleEndian.Uint16(src[i*2:]) == target {
				mask |= uint64(1) << uint(i-base)
				count++
			}
		}
		dst[w] = mask
	}
	return count
}

func filterEqUint32MaskScalar(src []byte, target uint32, dst []uint64) int {
	n := len(src) / 4
	words := (n + 63) / 64
	count := 0
	for w := 0; w < words; w++ {
		base := w * 64
		end := base + 64
		if end > n {
			end = n
		}
		var mask uint64
		for i := base; i < end; i++ {
			if binary.LittleEndian.Uint32(src[i*4:]) == target {
				mask |= uint64(1) << uint(i-base)
				count++
			}
		}
		dst[w] = mask
	}
	return count
}

func countEqUint8Scalar(src []byte, target uint8) int {
	count := 0
	for _, v := range src {
		if v == target {
			count++
		}
	}
	return count
}

func countEqUint16Scalar(src []byte, target uint16) int {
	count := 0
	for i := 0; i+1 < len(src); i += 2 {
		if binary.LittleEndian.Uint16(src[i:]) == target {
			count++
		}
	}
	return count
}

func countEqUint32Scalar(src []byte, target uint32) int {
	count := 0
	for i := 0; i+3 < len(src); i += 4 {
		if binary.LittleEndian.Uint32(src[i:]) == target {
			count++
		}
	}
	return count
}

func filterEq1Uint8IndicesScalar(v0 []byte, c0 uint8, start, rows int, dst []int) (int, int) {
	n := 0
	limit := len(dst)
	for row := start; row < rows; row++ {
		if v0[row] == c0 {
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
	}
	return rows, n
}

func filterEq2Uint8IndicesScalar(v0, v1 []byte, c0, c1 uint8, start, rows int, dst []int) (int, int) {
	n := 0
	limit := len(dst)
	for row := start; row < rows; row++ {
		if v1[row] == c1 && v0[row] == c0 {
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
	}
	return rows, n
}

func filterEq3Uint8IndicesScalar(v0, v1, v2 []byte, c0, c1, c2 uint8, start, rows int, dst []int) (int, int) {
	n := 0
	limit := len(dst)
	for row := start; row < rows; row++ {
		if v2[row] == c2 && v1[row] == c1 && v0[row] == c0 {
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
	}
	return rows, n
}

func filterEq2Uint8IndicesMaskedScalar(v0, v1 []byte, c0, c1 uint8, abs0, abs1 []byte, start, rows int, dst []int) (int, int) {
	n := 0
	limit := len(dst)
	hasAbs0 := len(abs0) != 0
	hasAbs1 := len(abs1) != 0
	for row := start; row < rows; row++ {
		if v1[row] != c1 || v0[row] != c0 {
			continue
		}
		if (hasAbs0 && abs0[row>>3]&(uint8(1)<<uint(row&7)) != 0) ||
			(hasAbs1 && abs1[row>>3]&(uint8(1)<<uint(row&7)) != 0) {
			continue
		}
		dst[n] = row
		n++
		if n == limit {
			return row + 1, n
		}
	}
	return rows, n
}

func filterEq3Uint8IndicesMaskedScalar(v0, v1, v2 []byte, c0, c1, c2 uint8, abs0, abs1, abs2 []byte, start, rows int, dst []int) (int, int) {
	n := 0
	limit := len(dst)
	hasAbs0 := len(abs0) != 0
	hasAbs1 := len(abs1) != 0
	hasAbs2 := len(abs2) != 0
	for row := start; row < rows; row++ {
		if v2[row] != c2 || v1[row] != c1 || v0[row] != c0 {
			continue
		}
		if (hasAbs0 && abs0[row>>3]&(uint8(1)<<uint(row&7)) != 0) ||
			(hasAbs1 && abs1[row>>3]&(uint8(1)<<uint(row&7)) != 0) ||
			(hasAbs2 && abs2[row>>3]&(uint8(1)<<uint(row&7)) != 0) {
			continue
		}
		dst[n] = row
		n++
		if n == limit {
			return row + 1, n
		}
	}
	return rows, n
}

func bitmapAnd64Scalar(dst, a, b []uint64) {
	for i := range dst {
		dst[i] = a[i] & b[i]
	}
}

func bitmapAndCount64Scalar(dst, a, b []uint64) int {
	count := 0
	for i := range dst {
		w := a[i] & b[i]
		dst[i] = w
		count += bits.OnesCount64(w)
	}
	return count
}

func bitmapExtractIndicesScalar(dst []int, bitmap []uint64, maxRow int) []int {
	for wordIndex, word := range bitmap {
		base := wordIndex * 64
		if base >= maxRow {
			break
		}
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			row := base + bit
			if row >= maxRow {
				break
			}
			dst = append(dst, row)
			word &= word - 1
		}
	}
	return dst
}

func bitmapExtractIndicesU32Scalar(dst []uint32, bitmap []uint64, maxRow int) []uint32 {
	for wordIndex, word := range bitmap {
		base := wordIndex * 64
		if base >= maxRow {
			break
		}
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			row := base + bit
			if row >= maxRow {
				break
			}
			dst = append(dst, uint32(row))
			word &= word - 1
		}
	}
	return dst
}

func sumInt64Scalar(src []int64) int64 {
	var sum int64
	for _, v := range src {
		sum += v
	}
	return sum
}

func sumInt64LEScalar(src []byte) int64 {
	var sum int64
	for i := 0; i+7 < len(src); i += 8 {
		sum += int64(binary.LittleEndian.Uint64(src[i:]))
	}
	return sum
}

func minMaxInt64Scalar(src []int64) (int64, int64) {
	minV, maxV := src[0], src[0]
	for _, v := range src[1:] {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	return minV, maxV
}

func minMaxInt64LEScalar(src []byte) (int64, int64) {
	first := int64(binary.LittleEndian.Uint64(src))
	minV, maxV := first, first
	for i := 8; i+7 < len(src); i += 8 {
		v := int64(binary.LittleEndian.Uint64(src[i:]))
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	return minV, maxV
}

func filteredSumInt64Scalar(src []int64, mask []uint64) int64 {
	n := len(src)
	var sum int64
	for wordIndex, word := range mask {
		base := wordIndex * 64
		if base >= n {
			break
		}
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			row := base + bit
			if row >= n {
				break
			}
			sum += src[row]
			word &= word - 1
		}
	}
	return sum
}

func countInt64RangeScalar(src []int64, low, high int64) int {
	count := 0
	for _, v := range src {
		if v >= low && v <= high {
			count++
		}
	}
	return count
}

func secondOfDaySquareScalar(micros int64) int64 {
	var secondOfDay int64
	if micros >= 0 {
		secondOfDay = int64((uint64(micros) / 1_000_000) % 86_400)
	} else {
		q := micros / 1_000_000
		if micros%1_000_000 != 0 {
			q--
		}
		secondOfDay = q % 86_400
		if secondOfDay < 0 {
			secondOfDay += 86_400
		}
	}
	return secondOfDay * secondOfDay
}

func sumSecondOfDaySquareLEScalar(src []byte) int64 {
	var sum int64
	for i := 0; i+7 < len(src); i += 8 {
		sum += secondOfDaySquareScalar(int64(binary.LittleEndian.Uint64(src[i:])))
	}
	return sum
}

// countBitmapBits returns the total number of set bits in bitmap[0:maxRow).
func countBitmapBits(bitmap []uint64, maxRow int) int {
	fullWords := maxRow / 64
	if fullWords > len(bitmap) {
		fullWords = len(bitmap)
	}
	total := 0
	for i := 0; i < fullWords; i++ {
		total += bits.OnesCount64(bitmap[i])
	}
	if rem := maxRow % 64; rem != 0 && fullWords < len(bitmap) {
		total += bits.OnesCount64(bitmap[fullWords] & ((uint64(1) << uint(rem)) - 1))
	}
	return total
}
