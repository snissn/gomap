//go:build arm64 && !purego

package vectorops

const l2SquaredFloat32BatchOptimizedAvailable = true

const (
	l2SquaredFloat32IndexedARM64MinDims = 8
	l2SquaredFloat32IndexedARM64MinRows = 2
)

func l2SquaredFloat32IndexedOptimizedEligible(rows, dims int) bool {
	return rows >= l2SquaredFloat32IndexedARM64MinRows && dims >= l2SquaredFloat32IndexedARM64MinDims
}

func l2SquaredFloat32(a, b []float32) float64 {
	if len(a) >= 8 {
		return l2SquaredFloat32ARM64(&a[0], &b[0], len(a))
	}
	return l2SquaredFloat32Scalar(a, b)
}

func dotFloat32AsFloat64(a, b []float32) float64 {
	if len(a) >= 8 {
		return dotFloat32AsFloat64ARM64(&a[0], &b[0], len(a))
	}
	return dotFloat32AsFloat64Scalar(a, b)
}

func l2SquaredFloat32IndexedPrevalidated(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64, rows int) DotFloat32BatchStatus {
	if !l2SquaredFloat32IndexedOptimizedEligible(rows, dims) {
		l2SquaredFloat32IndexedScalar(query, flat, dims, ordinals, dst, rows)
		return dotFloat32BatchStatus(rows, false)
	}
	l2SquaredFloat32IndexedARM64(query, flat, dims, ordinals, dst, rows)
	return dotFloat32BatchStatus(rows, true)
}

//go:noescape
func l2SquaredFloat32ARM64(a, b *float32, n int) float64

//go:noescape
func dotFloat32AsFloat64ARM64(a, b *float32, n int) float64

func l2SquaredFloat32IndexedARM64(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64, rows int)
