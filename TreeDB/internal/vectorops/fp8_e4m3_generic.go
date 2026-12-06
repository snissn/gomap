//go:build purego || (!amd64 && !arm64)

package vectorops

func dotFP8E4M3Float32(a []byte, b []float32) float64 {
	return dotFP8E4M3Float32Scalar(a, b)
}

func l2SquaredFP8E4M3Float32(a []byte, scale float64, b []float32) float64 {
	return l2SquaredFP8E4M3Float32Scalar(a, scale, b)
}

func dotFP8E4M3Float32Batch4(a0, a1, a2, a3 []byte, b []float32) [4]float64 {
	return dotFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func l2SquaredFP8E4M3Float32Batch4(a0, a1, a2, a3 []byte, s0, s1, s2, s3 float64, b []float32) [4]float64 {
	return l2SquaredFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3, s0, s1, s2, s3, b)
}
