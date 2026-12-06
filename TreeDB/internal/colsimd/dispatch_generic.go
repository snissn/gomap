//go:build purego || noasm || (!amd64 && !arm64)

package colsimd

func filterEqUint8Mask(src []byte, target uint8, dst []uint64) int {
	return filterEqUint8MaskScalar(src, target, dst)
}

func filterEqUint16Mask(src []byte, target uint16, dst []uint64) int {
	return filterEqUint16MaskScalar(src, target, dst)
}

func filterEqUint32Mask(src []byte, target uint32, dst []uint64) int {
	return filterEqUint32MaskScalar(src, target, dst)
}

func countEqUint8(src []byte, target uint8) int {
	return countEqUint8Scalar(src, target)
}

func countEqUint16(src []byte, target uint16) int {
	return countEqUint16Scalar(src, target)
}

func countEqUint32(src []byte, target uint32) int {
	return countEqUint32Scalar(src, target)
}

func filterEq1Uint8Indices(v0 []byte, c0 uint8, start, rows int, dst []int) (int, int) {
	return filterEq1Uint8IndicesScalar(v0, c0, start, rows, dst)
}

func filterEq2Uint8Indices(v0, v1 []byte, c0, c1 uint8, start, rows int, dst []int) (int, int) {
	return filterEq2Uint8IndicesScalar(v0, v1, c0, c1, start, rows, dst)
}

func filterEq3Uint8Indices(v0, v1, v2 []byte, c0, c1, c2 uint8, start, rows int, dst []int) (int, int) {
	return filterEq3Uint8IndicesScalar(v0, v1, v2, c0, c1, c2, start, rows, dst)
}

func filterEq2Uint8IndicesMasked(v0, v1 []byte, c0, c1 uint8, abs0, abs1 []byte, start, rows int, dst []int) (int, int) {
	return filterEq2Uint8IndicesMaskedScalar(v0, v1, c0, c1, abs0, abs1, start, rows, dst)
}

func filterEq3Uint8IndicesMasked(v0, v1, v2 []byte, c0, c1, c2 uint8, abs0, abs1, abs2 []byte, start, rows int, dst []int) (int, int) {
	return filterEq3Uint8IndicesMaskedScalar(v0, v1, v2, c0, c1, c2, abs0, abs1, abs2, start, rows, dst)
}

func bitmapAnd64(dst, a, b []uint64) {
	bitmapAnd64Scalar(dst, a, b)
}

func bitmapAndCount64(dst, a, b []uint64) int {
	return bitmapAndCount64Scalar(dst, a, b)
}

func bitmapExtractIndices(dst []int, bitmap []uint64, maxRow int) []int {
	return bitmapExtractIndicesScalar(dst, bitmap, maxRow)
}

func bitmapExtractIndicesU32(dst []uint32, bitmap []uint64, maxRow int) []uint32 {
	return bitmapExtractIndicesU32Scalar(dst, bitmap, maxRow)
}

func sumInt64(src []int64) int64 {
	return sumInt64Scalar(src)
}

func sumInt64LE(src []byte) int64 {
	return sumInt64LEScalar(src)
}

func minMaxInt64(src []int64) (int64, int64) {
	return minMaxInt64Scalar(src)
}

func minMaxInt64LE(src []byte) (int64, int64) {
	return minMaxInt64LEScalar(src)
}

func filteredSumInt64(src []int64, mask []uint64) int64 {
	return filteredSumInt64Scalar(src, mask)
}

func countInt64Range(src []int64, low, high int64) int {
	return countInt64RangeScalar(src, low, high)
}

func sumSecondOfDaySquareLE(src []byte) int64 {
	return sumSecondOfDaySquareLEScalar(src)
}
