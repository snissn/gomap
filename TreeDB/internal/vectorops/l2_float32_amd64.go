//go:build amd64 && !purego

package vectorops

import simdcpu "github.com/tphakala/simd/cpu"

type l2Float32AMD64Variant uint8

const (
	l2Float32AMD64Scalar l2Float32AMD64Variant = iota
	l2Float32AMD64AVX
	l2Float32AMD64AVX512
)

const (
	l2SquaredFloat32IndexedAMD64MinDims = 8
	l2SquaredFloat32IndexedAMD64MinRows = 2
)

var (
	l2Float32AMD64ActiveVariant             = selectL2Float32AMD64Variant()
	l2SquaredFloat32BatchOptimizedAvailable = l2Float32AMD64ActiveVariant != l2Float32AMD64Scalar
)

func selectL2Float32AMD64Variant() l2Float32AMD64Variant {
	switch {
	case simdcpu.X86.AVX512F && simdcpu.X86.AVX512VL:
		return l2Float32AMD64AVX512
	case simdcpu.X86.AVX:
		return l2Float32AMD64AVX
	default:
		return l2Float32AMD64Scalar
	}
}

func l2SquaredFloat32IndexedOptimizedEligible(rows, dims int) bool {
	return l2SquaredFloat32BatchOptimizedAvailable && rows >= l2SquaredFloat32IndexedAMD64MinRows && dims >= l2SquaredFloat32IndexedAMD64MinDims
}

func l2SquaredFloat32(a, b []float32) float64 {
	if len(a) >= 16 && l2Float32AMD64ActiveVariant == l2Float32AMD64AVX512 {
		return l2SquaredFloat32AVX512(&a[0], &b[0], len(a))
	}
	if len(a) >= 8 && l2Float32AMD64ActiveVariant != l2Float32AMD64Scalar {
		return l2SquaredFloat32AVX(&a[0], &b[0], len(a))
	}
	return l2SquaredFloat32Scalar(a, b)
}

func dotFloat32AsFloat64(a, b []float32) float64 {
	if len(a) >= 16 && l2Float32AMD64ActiveVariant == l2Float32AMD64AVX512 {
		return dotFloat32AsFloat64AVX512(&a[0], &b[0], len(a))
	}
	if len(a) >= 8 && l2Float32AMD64ActiveVariant != l2Float32AMD64Scalar {
		return dotFloat32AsFloat64AVX(&a[0], &b[0], len(a))
	}
	return dotFloat32AsFloat64Scalar(a, b)
}

func l2SquaredFloat32IndexedPrevalidated(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64, rows int) DotFloat32BatchStatus {
	if !l2SquaredFloat32IndexedOptimizedEligible(rows, dims) {
		l2SquaredFloat32IndexedScalar(query, flat, dims, ordinals, dst, rows)
		return dotFloat32BatchStatus(rows, false)
	}
	switch l2Float32AMD64ActiveVariant {
	case l2Float32AMD64AVX512:
		l2SquaredFloat32IndexedAVX512(query, flat, dims, ordinals, dst, rows)
	case l2Float32AMD64AVX:
		l2SquaredFloat32IndexedAVX(query, flat, dims, ordinals, dst, rows)
	default:
		l2SquaredFloat32IndexedScalar(query, flat, dims, ordinals, dst, rows)
		return dotFloat32BatchStatus(rows, false)
	}
	return dotFloat32BatchStatus(rows, true)
}

//go:noescape
func l2SquaredFloat32AVX(a, b *float32, n int) float64

//go:noescape
func l2SquaredFloat32AVX512(a, b *float32, n int) float64

//go:noescape
func dotFloat32AsFloat64AVX(a, b *float32, n int) float64

//go:noescape
func dotFloat32AsFloat64AVX512(a, b *float32, n int) float64

func l2SquaredFloat32IndexedAVX(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64, rows int)
func l2SquaredFloat32IndexedAVX512(query []float32, flat []float32, dims int, ordinals []uint32, dst []float64, rows int)
