//go:build purego || (!amd64 && !arm64)

package vectorops

func l2SquaredSQ4Float32Fast(code []byte, dims int, scale float64, query []float32) float64 {
	return l2SquaredSQ4Float32Scalar(code, dims, scale, query)
}

func l2SquaredSQ4Float32Batch4Fast(c0, c1, c2, c3 []byte, dims int, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	return l2SquaredSQ4Float32Batch4Scalar(c0, c1, c2, c3, dims, s0, s1, s2, s3, query)
}

func l2SquaredSQ4AsymmetricFloat32Fast(code []byte, dims int, minVal, scale float64, query []float32) float64 {
	return l2SquaredSQ4AsymmetricFloat32Scalar(code, dims, minVal, scale, query)
}

func l2SquaredSQ4AsymmetricFloat32Batch4Fast(c0, c1, c2, c3 []byte, dims int, m0, m1, m2, m3, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	return l2SquaredSQ4AsymmetricFloat32Batch4Scalar(c0, c1, c2, c3, dims, m0, m1, m2, m3, s0, s1, s2, s3, query)
}
