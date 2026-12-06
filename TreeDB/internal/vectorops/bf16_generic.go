//go:build purego || (!amd64 && !arm64)

package vectorops

func float32ToBFloat16(dst []uint16, src []float32) {
	float32ToBFloat16Scalar(dst, src)
}

func bfloat16ToFloat32(dst []float32, src []uint16) {
	bfloat16ToFloat32Scalar(dst, src)
}

func dotBFloat16Float32(a []uint16, b []float32) float64 {
	return dotBFloat16Float32Scalar(a, b)
}

func l2SquaredBFloat16Float32(a []uint16, b []float32) float64 {
	return l2SquaredBFloat16Float32Scalar(a, b)
}

func dotBFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	return dotBFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func l2SquaredBFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	return l2SquaredBFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func dotBFloat16Float32Fast(a []uint16, b []float32) float64 {
	return dotBFloat16Float32Scalar(a, b)
}

func l2SquaredBFloat16Float32Fast(a []uint16, b []float32) float64 {
	return l2SquaredBFloat16Float32Scalar(a, b)
}

func dotBFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	return dotBFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func l2SquaredBFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	return l2SquaredBFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}
