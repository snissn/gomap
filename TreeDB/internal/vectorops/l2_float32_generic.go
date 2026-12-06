//go:build purego || (!amd64 && !arm64)

package vectorops

const l2SquaredFloat32BatchOptimizedAvailable = false

func l2SquaredFloat32IndexedOptimizedEligible(rows, dims int) bool { return false }

func l2SquaredFloat32(a, b []float32) float64 {
	return l2SquaredFloat32Scalar(a, b)
}

func dotFloat32AsFloat64(a, b []float32) float64 {
	return dotFloat32AsFloat64Scalar(a, b)
}

func l2SquaredFloat32IndexedPrevalidated(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64, rows int) DotFloat32BatchStatus {
	l2SquaredFloat32IndexedScalar(query, flat, dims, ordinals, dst, rows)
	return dotFloat32BatchStatus(rows, false)
}
