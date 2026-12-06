//go:build amd64 && !purego

package vectorops

import (
	"math"

	"github.com/klauspost/cpuid/v2"
)

var fp16AMD64HasF16CAVX2FMA = cpuid.CPU.Supports(cpuid.F16C, cpuid.AVX2, cpuid.FMA3)

func float32ToFloat16(dst []uint16, src []float32) {
	if fp16AMD64HasF16CAVX2FMA && len(src) >= 8 {
		n := len(src)
		nVec := n &^ 7
		float32ToFloat16AVX2F16C(&dst[0], &src[0], nVec)
		if nVec < n {
			float32ToFloat16Scalar(dst[nVec:], src[nVec:])
		}
		return
	}
	float32ToFloat16Scalar(dst, src)
}

func float16ToFloat32(dst []float32, src []uint16) {
	if fp16AMD64HasF16CAVX2FMA && len(src) >= 8 {
		n := len(src)
		nVec := n &^ 7
		float16ToFloat32AVX2F16C(&dst[0], &src[0], nVec)
		if nVec < n {
			float16ToFloat32Scalar(dst[nVec:], src[nVec:])
		}
		return
	}
	float16ToFloat32Scalar(dst, src)
}

func dotFloat16Float32(a []uint16, b []float32) float64 {
	if fp16AMD64HasF16CAVX2FMA && len(a) >= 8 {
		sum := dotFloat16Float32AVX2F16C(&a[0], &b[0], len(a))
		if !math.IsInf(sum, 0) && !math.IsNaN(sum) {
			return sum
		}
	}
	return dotFloat16Float32Scalar(a, b)
}

func l2SquaredFloat16Float32(a []uint16, b []float32) float64 {
	if fp16AMD64HasF16CAVX2FMA && len(a) >= 8 {
		sum := l2SquaredFloat16Float32AVX2F16C(&a[0], &b[0], len(a))
		if !math.IsInf(sum, 0) && !math.IsNaN(sum) {
			return sum
		}
	}
	return l2SquaredFloat16Float32Scalar(a, b)
}

func dotFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	if fp16AMD64HasF16CAVX2FMA && len(b) >= 8 {
		var out [4]float64
		n := len(b)
		nVec := n &^ 7
		dotFloat16Float32Batch4AVX2F16C(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out[0])
		if nVec < n {
			tail := dotFloat16Float32Batch4Scalar(a0[nVec:], a1[nVec:], a2[nVec:], a3[nVec:], b[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		if math.IsInf(out[0], 0) || math.IsNaN(out[0]) {
			out[0] = dotFloat16Float32Scalar(a0, b)
		}
		if math.IsInf(out[1], 0) || math.IsNaN(out[1]) {
			out[1] = dotFloat16Float32Scalar(a1, b)
		}
		if math.IsInf(out[2], 0) || math.IsNaN(out[2]) {
			out[2] = dotFloat16Float32Scalar(a2, b)
		}
		if math.IsInf(out[3], 0) || math.IsNaN(out[3]) {
			out[3] = dotFloat16Float32Scalar(a3, b)
		}
		return out
	}
	return dotFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func l2SquaredFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	if fp16AMD64HasF16CAVX2FMA && len(b) >= 8 {
		var out [4]float64
		n := len(b)
		nVec := n &^ 7
		l2SquaredFloat16Float32Batch4AVX2F16C(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out[0])
		if nVec < n {
			tail := l2SquaredFloat16Float32Batch4Scalar(a0[nVec:], a1[nVec:], a2[nVec:], a3[nVec:], b[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		if math.IsInf(out[0], 0) || math.IsNaN(out[0]) {
			out[0] = l2SquaredFloat16Float32Scalar(a0, b)
		}
		if math.IsInf(out[1], 0) || math.IsNaN(out[1]) {
			out[1] = l2SquaredFloat16Float32Scalar(a1, b)
		}
		if math.IsInf(out[2], 0) || math.IsNaN(out[2]) {
			out[2] = l2SquaredFloat16Float32Scalar(a2, b)
		}
		if math.IsInf(out[3], 0) || math.IsNaN(out[3]) {
			out[3] = l2SquaredFloat16Float32Scalar(a3, b)
		}
		return out
	}
	return l2SquaredFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

//go:noescape
func float32ToFloat16AVX2F16C(dst *uint16, src *float32, n int)

//go:noescape
func float16ToFloat32AVX2F16C(dst *float32, src *uint16, n int)

//go:noescape
func dotFloat16Float32AVX2F16C(a *uint16, b *float32, n int) float64

//go:noescape
func l2SquaredFloat16Float32AVX2F16C(a *uint16, b *float32, n int) float64

//go:noescape
func dotFloat16Float32Batch4AVX2F16C(a0, a1, a2, a3 *uint16, b *float32, n int, out *float64)

//go:noescape
func l2SquaredFloat16Float32Batch4AVX2F16C(a0, a1, a2, a3 *uint16, b *float32, n int, out *float64)
