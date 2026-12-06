//go:build (!amd64 && !arm64) || purego

package vectorops

func dotSQ4Float32(code []byte, dims int, query []float32, querySum float64) float64 {
	return dotSQ4Float32Scalar(code, dims, query, querySum)
}

func dotSQ4Float32Batch4(c0, c1, c2, c3 []byte, dims int, query []float32) [4]float64 {
	return dotSQ4Float32Batch4Scalar(c0, c1, c2, c3, dims, query)
}

func l2SquaredSQ4Float32(code []byte, dims int, scale float64, query []float32) float64 {
	return l2SquaredSQ4Float32Scalar(code, dims, scale, query)
}

func l2SquaredSQ4Float32Batch4(c0, c1, c2, c3 []byte, dims int, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	return l2SquaredSQ4Float32Batch4Scalar(c0, c1, c2, c3, dims, s0, s1, s2, s3, query)
}
