package vectorops

// L2SquaredFloat32 computes the squared Euclidean distance between two equally
// sized FP32 vectors, accumulating in FP64 without FMA rounding drift.
func L2SquaredFloat32(a, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: l2 vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return l2SquaredFloat32(a, b)
}

// DotFloat32AsFloat64 computes the dot product of two equally sized FP32
// vectors, promoting each lane to FP64 before multiplication and accumulating
// in FP64 without FMA rounding drift.
func DotFloat32AsFloat64(a, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: dot vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return dotFloat32AsFloat64(a, b)
}

// L2SquaredFloat32BatchOptimizedAvailable reports whether this build includes a
// platform SIMD backend for indexed FP32 L2 squared batch scoring.
func L2SquaredFloat32BatchOptimizedAvailable() bool {
	return l2SquaredFloat32BatchOptimizedAvailable
}

// L2SquaredFloat32IndexedOptimizedEligible reports whether this build's
// indexed-row L2 squared backend is expected to use optimized SIMD execution
// for a valid rows/dims shape.
func L2SquaredFloat32IndexedOptimizedEligible(rows, dims int) bool {
	return l2SquaredFloat32IndexedOptimizedEligible(rows, dims)
}

// L2SquaredFloat32Indexed writes FP64-accumulated squared L2 distances between
// query and row-major flat rows selected by ordinals into dst. It writes
// min(len(dst), len(ordinals)) results. Invalid shapes leave dst unchanged and
// return Invalid=true.
func L2SquaredFloat32Indexed(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64) DotFloat32BatchStatus {
	rows := l2SquaredFloat32IndexedRows(dst, ordinals)
	if rows == 0 {
		return DotFloat32BatchStatus{}
	}
	if !dotFloat32IndexedShapeOK(flat, query, ordinals, dims, rows) {
		return dotFloat32BatchInvalidStatus()
	}
	return l2SquaredFloat32IndexedPrevalidated(query, flat, dims, ordinals, dst, rows)
}

// L2SquaredFloat32IndexedPrevalidated is the trusted-call variant for callers
// that already checked every ordinal against flat. It still validates non-index
// slice shapes.
func L2SquaredFloat32IndexedPrevalidated(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64) DotFloat32BatchStatus {
	rows := l2SquaredFloat32IndexedRows(dst, ordinals)
	if rows == 0 {
		return DotFloat32BatchStatus{}
	}
	if !dotFloat32IndexedPrevalidatedShapeOK(flat, query, dims, rows) {
		return dotFloat32BatchInvalidStatus()
	}
	return l2SquaredFloat32IndexedPrevalidated(query, flat, dims, ordinals, dst, rows)
}

func l2SquaredFloat32IndexedRows(dst []float64, ordinals []uint32) int {
	rows := len(ordinals)
	if len(dst) < rows {
		rows = len(dst)
	}
	return rows
}

func l2SquaredFloat32Scalar(a, b []float32) float64 {
	var sum float64
	for i, v := range a {
		d := float64(v) - float64(b[i])
		sum += d * d
	}
	return sum
}

func dotFloat32AsFloat64Scalar(a, b []float32) float64 {
	var sum float64
	for i, v := range a {
		sum += float64(v) * float64(b[i])
	}
	return sum
}

func l2SquaredFloat32IndexedScalar(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64, rows int) {
	q := query[:dims]
	for i := 0; i < rows; i++ {
		start := int(ordinals[i]) * dims
		dst[i] = L2SquaredFloat32(q, flat[start:start+dims])
	}
}
