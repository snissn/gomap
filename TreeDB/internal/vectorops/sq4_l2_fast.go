package vectorops

import "math"

const (
	sq4L2FastMinSafeResult = 1e-18
	sq4L2FastMaxSafeResult = 1e35
	sq4L2FastMinSafeScale  = 1e-18
	sq4L2FastMaxSafeScale  = 1e17
)

func sq4L2FastScaleSafe(scale float64) bool {
	if scale == 0 {
		return true
	}
	a := math.Abs(scale)
	return a >= sq4L2FastMinSafeScale && a <= sq4L2FastMaxSafeScale
}

const sq4L2AsymMaxOffsetToScaleRatio = 1024.0

// sq4L2AsymFastParamsSafe checks that minVal and scale are within safe FP32
// bounds and that |minVal| is not so large relative to |scale| that FP32
// reconstruction (minVal + scale*code) would lose small residuals before
// subtracting query.
func sq4L2AsymFastParamsSafe(minVal, scale float64) bool {
	if !sq4L2FastScaleSafe(minVal) || !sq4L2FastScaleSafe(scale) {
		return false
	}
	if minVal == 0 || scale == 0 {
		return true
	}
	return math.Abs(minVal) <= sq4L2AsymMaxOffsetToScaleRatio*math.Abs(scale)
}

func sq4L2FastResultSafe(v float64) bool {
	return v >= sq4L2FastMinSafeResult && v <= sq4L2FastMaxSafeResult
}

// L2SquaredSQ4Float32Fast computes the squared L2 distance between the
// reconstructed SQ4 vector scale*(code[i]-7) and query[i] using a wide FP32
// SIMD FMA fast path (8-wide AVX2+FMA on amd64, 4-wide NEON on arm64) with
// automatic exact FP64 fallback if scale or the resulting sum falls outside
// safe IEEE-754 float32 bounds.
//
// Because squared L2 sums exclusively non-negative terms, there is zero
// catastrophic cancellation; overflow, NaN, and subnormal underflow are caught
// at reduction time and transparently recomputed in FP64.
func L2SquaredSQ4Float32Fast(code []byte, dims int, scale float64, query []float32) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	if len(code) < packed || len(query) < dims {
		panic("vectorops: L2SquaredSQ4Float32Fast input length mismatch")
	}
	return l2SquaredSQ4Float32Fast(code[:packed], dims, scale, query[:dims])
}

// L2SquaredSQ4Float32Batch4Fast computes squared L2 distances for 4 SQ4 rows
// against a shared float32 query using a wide FP32 SIMD FMA fast path with
// per-lane exact FP64 fallback for extreme scales or out-of-range results.
func L2SquaredSQ4Float32Batch4Fast(c0, c1, c2, c3 []byte, dims int, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if dims <= 0 {
		return [4]float64{}
	}
	packed := SQ4PackedBytes(dims)
	if len(c0) < packed || len(c1) < packed || len(c2) < packed || len(c3) < packed || len(query) < dims {
		panic("vectorops: L2SquaredSQ4Float32Batch4Fast input length mismatch")
	}
	return l2SquaredSQ4Float32Batch4Fast(c0[:packed], c1[:packed], c2[:packed], c3[:packed], dims, s0, s1, s2, s3, query[:dims])
}

// L2SquaredSQ4AsymmetricFloat32Fast computes the squared L2 distance between
// the reconstructed asymmetric SQ4 vector (minVal + scale*code[i]) and query[i]
// using a wide FP32 SIMD FMA fast path (8-wide AVX2+FMA on amd64, 4-wide NEON
// on arm64) with automatic exact FP64 fallback if parameters or the resulting
// sum fall outside safe IEEE-754 float32 bounds.
func L2SquaredSQ4AsymmetricFloat32Fast(code []byte, dims int, minVal, scale float64, query []float32) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	if len(code) < packed || len(query) < dims {
		panic("vectorops: L2SquaredSQ4AsymmetricFloat32Fast input length mismatch")
	}
	return l2SquaredSQ4AsymmetricFloat32Fast(code[:packed], dims, minVal, scale, query[:dims])
}

// L2SquaredSQ4AsymmetricFloat32Batch4Fast computes squared L2 distances for 4
// asymmetric SQ4 rows against a shared float32 query using a wide FP32 SIMD FMA
// fast path with per-lane exact FP64 fallback for extreme parameters or
// out-of-range results.
func L2SquaredSQ4AsymmetricFloat32Batch4Fast(c0, c1, c2, c3 []byte, dims int, m0, m1, m2, m3, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if dims <= 0 {
		return [4]float64{}
	}
	packed := SQ4PackedBytes(dims)
	if len(c0) < packed || len(c1) < packed || len(c2) < packed || len(c3) < packed || len(query) < dims {
		panic("vectorops: L2SquaredSQ4AsymmetricFloat32Batch4Fast input length mismatch")
	}
	return l2SquaredSQ4AsymmetricFloat32Batch4Fast(c0[:packed], c1[:packed], c2[:packed], c3[:packed], dims, m0, m1, m2, m3, s0, s1, s2, s3, query[:dims])
}
