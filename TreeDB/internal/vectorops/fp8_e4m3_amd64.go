//go:build amd64 && !purego

package vectorops

import "github.com/klauspost/cpuid/v2"

var fp8E4M3AMD64HasAVX2FMA = cpuid.CPU.Supports(cpuid.AVX2, cpuid.FMA3)

func dotFP8E4M3Float32(a []byte, b []float32) float64 {
	if fp8E4M3AMD64HasAVX2FMA && len(a) >= 8 {
		n := len(a)
		nVec := n &^ 7
		sum := dotFP8E4M3Float32AVX2(&a[0], &b[0], nVec)
		if nVec < n {
			sum += dotFP8E4M3Float32Scalar(a[nVec:], b[nVec:])
		}
		return sum
	}
	return dotFP8E4M3Float32Scalar(a, b)
}

func l2SquaredFP8E4M3Float32(a []byte, scale float64, b []float32) float64 {
	if fp8E4M3AMD64HasAVX2FMA && len(a) >= 8 {
		n := len(a)
		nVec := n &^ 7
		sum := l2SquaredFP8E4M3Float32AVX2(&a[0], scale, &b[0], nVec)
		if nVec < n {
			sum += l2SquaredFP8E4M3Float32Scalar(a[nVec:], scale, b[nVec:])
		}
		return sum
	}
	return l2SquaredFP8E4M3Float32Scalar(a, scale, b)
}

func dotFP8E4M3Float32Batch4(a0, a1, a2, a3 []byte, b []float32) [4]float64 {
	if fp8E4M3AMD64HasAVX2FMA && len(b) >= 8 {
		var out [4]float64
		n := len(b)
		nVec := n &^ 7
		dotFP8E4M3Float32Batch4AVX2(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out[0])
		if nVec < n {
			tail := dotFP8E4M3Float32Batch4Scalar(a0[nVec:], a1[nVec:], a2[nVec:], a3[nVec:], b[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		return out
	}
	return dotFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func l2SquaredFP8E4M3Float32Batch4(a0, a1, a2, a3 []byte, s0, s1, s2, s3 float64, b []float32) [4]float64 {
	if fp8E4M3AMD64HasAVX2FMA && len(b) >= 8 {
		var out [4]float64
		n := len(b)
		nVec := n &^ 7
		l2SquaredFP8E4M3Float32Batch4AVX2(&a0[0], &a1[0], &a2[0], &a3[0], s0, s1, s2, s3, &b[0], nVec, &out[0])
		if nVec < n {
			tail := l2SquaredFP8E4M3Float32Batch4Scalar(a0[nVec:], a1[nVec:], a2[nVec:], a3[nVec:], s0, s1, s2, s3, b[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		return out
	}
	return l2SquaredFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3, s0, s1, s2, s3, b)
}

//go:noescape
func dotFP8E4M3Float32AVX2(a *byte, b *float32, n int) float64

//go:noescape
func l2SquaredFP8E4M3Float32AVX2(a *byte, scale float64, b *float32, n int) float64

//go:noescape
func dotFP8E4M3Float32Batch4AVX2(a0, a1, a2, a3 *byte, b *float32, n int, out *float64)

//go:noescape
func l2SquaredFP8E4M3Float32Batch4AVX2(a0, a1, a2, a3 *byte, s0, s1, s2, s3 float64, b *float32, n int, out *float64)
