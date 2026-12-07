//go:build amd64 && !purego

package vectorops

import "github.com/klauspost/cpuid/v2"

var bf16AMD64HasAVX2FMA = cpuid.CPU.Supports(cpuid.AVX2, cpuid.FMA3)

func float32ToBFloat16(dst []uint16, src []float32) {
	if bf16AMD64HasAVX2FMA && len(src) >= 8 {
		n := len(src)
		nVec := n &^ 7
		float32ToBFloat16AVX2(&dst[0], &src[0], nVec)
		if nVec < n {
			float32ToBFloat16Scalar(dst[nVec:], src[nVec:])
		}
		return
	}
	float32ToBFloat16Scalar(dst, src)
}

func bfloat16ToFloat32(dst []float32, src []uint16) {
	if bf16AMD64HasAVX2FMA && len(src) >= 8 {
		n := len(src)
		nVec := n &^ 7
		bfloat16ToFloat32AVX2(&dst[0], &src[0], nVec)
		if nVec < n {
			bfloat16ToFloat32Scalar(dst[nVec:], src[nVec:])
		}
		return
	}
	bfloat16ToFloat32Scalar(dst, src)
}

func dotBFloat16Float32(a []uint16, b []float32) float64 {
	if bf16AMD64HasAVX2FMA && len(a) >= 4 {
		n := len(a)
		nVec := n &^ 3
		sum := dotBFloat16Float32AVX2(&a[0], &b[0], nVec)
		if nVec < n {
			sum += dotBFloat16Float32Scalar(a[nVec:], b[nVec:])
		}
		return sum
	}
	return dotBFloat16Float32Scalar(a, b)
}

func l2SquaredBFloat16Float32(a []uint16, b []float32) float64 {
	if bf16AMD64HasAVX2FMA && len(a) >= 4 {
		n := len(a)
		nVec := n &^ 3
		sum := l2SquaredBFloat16Float32AVX2(&a[0], &b[0], nVec)
		if nVec < n {
			sum += l2SquaredBFloat16Float32Scalar(a[nVec:], b[nVec:])
		}
		return sum
	}
	return l2SquaredBFloat16Float32Scalar(a, b)
}

func dotBFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	if bf16AMD64HasAVX2FMA && len(b) >= 4 {
		var out [4]float64
		n := len(b)
		nVec := n &^ 3
		dotBFloat16Float32Batch4AVX2(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out[0])
		if nVec < n {
			tail := dotBFloat16Float32Batch4Scalar(a0[nVec:], a1[nVec:], a2[nVec:], a3[nVec:], b[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		return out
	}
	return dotBFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func l2SquaredBFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	if bf16AMD64HasAVX2FMA && len(b) >= 4 {
		var out [4]float64
		n := len(b)
		nVec := n &^ 3
		l2SquaredBFloat16Float32Batch4AVX2(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out[0])
		if nVec < n {
			tail := l2SquaredBFloat16Float32Batch4Scalar(a0[nVec:], a1[nVec:], a2[nVec:], a3[nVec:], b[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		return out
	}
	return l2SquaredBFloat16Float32Batch4Scalar(a0, a1, a2, a3, b)
}

func dotBFloat16Float32Fast(a []uint16, b []float32) float64 {
	if len(a) >= 8 {
		n := len(a)
		nVec := n &^ 7
		var sum float64
		if bf16AMD64HasAVX512 && n >= 16 {
			sum = float64(dotBFloat16Float32FastAVX512(&a[0], &b[0], nVec))
		} else if bf16AMD64HasAVX2FMA {
			sum = float64(dotBFloat16Float32FastAVX2(&a[0], &b[0], nVec))
		} else {
			return dotBFloat16Float32(a, b)
		}
		if nVec < n {
			sum += dotBFloat16Float32Scalar(a[nVec:], b[nVec:])
		}
		if fastFP32ResultSafe(sum) {
			return sum
		}
	}
	return dotBFloat16Float32(a, b)
}

func l2SquaredBFloat16Float32Fast(a []uint16, b []float32) float64 {
	if len(a) >= 8 {
		n := len(a)
		nVec := n &^ 7
		var sum float64
		if bf16AMD64HasAVX512 && n >= 16 {
			sum = float64(l2SquaredBFloat16Float32FastAVX512(&a[0], &b[0], nVec))
		} else if bf16AMD64HasAVX2FMA {
			sum = float64(l2SquaredBFloat16Float32FastAVX2(&a[0], &b[0], nVec))
		} else {
			return l2SquaredBFloat16Float32(a, b)
		}
		if nVec < n {
			sum += l2SquaredBFloat16Float32Scalar(a[nVec:], b[nVec:])
		}
		if fastFP32ResultSafe(sum) {
			return sum
		}
	}
	return l2SquaredBFloat16Float32(a, b)
}

func dotBFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	if len(b) >= 8 {
		var out32 [4]float32
		n := len(b)
		nVec := n &^ 7
		if bf16AMD64HasAVX512 && n >= 16 {
			dotBFloat16Float32Batch4FastAVX512(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out32[0])
		} else if bf16AMD64HasAVX2FMA {
			dotBFloat16Float32Batch4FastAVX2(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out32[0])
		} else {
			return dotBFloat16Float32Batch4(a0, a1, a2, a3, b)
		}
		out := [4]float64{float64(out32[0]), float64(out32[1]), float64(out32[2]), float64(out32[3])}
		if nVec < n {
			tail := dotBFloat16Float32Batch4Scalar(a0[nVec:], a1[nVec:], a2[nVec:], a3[nVec:], b[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		if !fastFP32ResultSafe(out[0]) {
			out[0] = dotBFloat16Float32(a0, b)
		}
		if !fastFP32ResultSafe(out[1]) {
			out[1] = dotBFloat16Float32(a1, b)
		}
		if !fastFP32ResultSafe(out[2]) {
			out[2] = dotBFloat16Float32(a2, b)
		}
		if !fastFP32ResultSafe(out[3]) {
			out[3] = dotBFloat16Float32(a3, b)
		}
		return out
	}
	return dotBFloat16Float32Batch4(a0, a1, a2, a3, b)
}

func l2SquaredBFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	if len(b) >= 8 {
		var out32 [4]float32
		n := len(b)
		nVec := n &^ 7
		if bf16AMD64HasAVX512 && n >= 16 {
			l2SquaredBFloat16Float32Batch4FastAVX512(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out32[0])
		} else if bf16AMD64HasAVX2FMA {
			l2SquaredBFloat16Float32Batch4FastAVX2(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out32[0])
		} else {
			return l2SquaredBFloat16Float32Batch4(a0, a1, a2, a3, b)
		}
		out := [4]float64{float64(out32[0]), float64(out32[1]), float64(out32[2]), float64(out32[3])}
		if nVec < n {
			tail := l2SquaredBFloat16Float32Batch4Scalar(a0[nVec:], a1[nVec:], a2[nVec:], a3[nVec:], b[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		if !fastFP32ResultSafe(out[0]) {
			out[0] = l2SquaredBFloat16Float32(a0, b)
		}
		if !fastFP32ResultSafe(out[1]) {
			out[1] = l2SquaredBFloat16Float32(a1, b)
		}
		if !fastFP32ResultSafe(out[2]) {
			out[2] = l2SquaredBFloat16Float32(a2, b)
		}
		if !fastFP32ResultSafe(out[3]) {
			out[3] = l2SquaredBFloat16Float32(a3, b)
		}
		return out
	}
	return l2SquaredBFloat16Float32Batch4(a0, a1, a2, a3, b)
}

//go:noescape
func float32ToBFloat16AVX2(dst *uint16, src *float32, n int)

//go:noescape
func bfloat16ToFloat32AVX2(dst *float32, src *uint16, n int)

//go:noescape
func dotBFloat16Float32AVX2(a *uint16, b *float32, n int) float64

//go:noescape
func l2SquaredBFloat16Float32AVX2(a *uint16, b *float32, n int) float64

//go:noescape
func dotBFloat16Float32Batch4AVX2(a0, a1, a2, a3 *uint16, b *float32, n int, out *float64)

//go:noescape
func l2SquaredBFloat16Float32Batch4AVX2(a0, a1, a2, a3 *uint16, b *float32, n int, out *float64)

//go:noescape
func dotBFloat16Float32FastAVX2(a *uint16, b *float32, n int) float32

//go:noescape
func l2SquaredBFloat16Float32FastAVX2(a *uint16, b *float32, n int) float32

//go:noescape
func dotBFloat16Float32Batch4FastAVX2(a0, a1, a2, a3 *uint16, b *float32, n int, out *float32)

//go:noescape
func l2SquaredBFloat16Float32Batch4FastAVX2(a0, a1, a2, a3 *uint16, b *float32, n int, out *float32)
