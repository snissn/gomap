//go:build purego || (!amd64 && !arm64)

package vectorops

func float32ToFloat16(dst []uint16, src []float32) {
	float32ToFloat16Scalar(dst, src)
}

func float16ToFloat32(dst []float32, src []uint16) {
	float16ToFloat32Scalar(dst, src)
}

func dotFloat16Float32(a []uint16, b []float32) float64 {
	return dotFloat16Float32Scalar(a, b)
}

func l2SquaredFloat16Float32(a []uint16, b []float32) float64 {
	return l2SquaredFloat16Float32Scalar(a, b)
}

func dotFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	return dotFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func l2SquaredFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	return l2SquaredFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func dotFloat16Float32Fast(a []uint16, b []float32) float64 {
	return dotFloat16Float32Scalar(a, b)
}

func l2SquaredFloat16Float32Fast(a []uint16, b []float32) float64 {
	return l2SquaredFloat16Float32Scalar(a, b)
}

func dotFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	return dotFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func l2SquaredFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	return l2SquaredFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}
