//go:build amd64 && !purego

package vectorops

import "github.com/klauspost/cpuid/v2"

var sq4DotAMD64HasAVX2FMA = cpuid.CPU.Supports(cpuid.AVX2, cpuid.FMA3)

func dotSQ4Float32(code []byte, dims int, query []float32, querySum float64) float64 {
	if sq4DotAMD64HasAVX2FMA && dims >= 8 {
		nVec := dims &^ 7
		sum := dotSQ4Float32AVX2(&code[0], &query[0], nVec)
		if nVec < dims {
			sum += dotSQ4Float32TailScalar(code[nVec/2:], dims-nVec, query[nVec:])
		}
		return sum
	}
	return dotSQ4Float32Scalar(code, dims, query, querySum)
}

func dotSQ4Float32Batch4(c0, c1, c2, c3 []byte, dims int, query []float32) [4]float64 {
	if sq4DotAMD64HasAVX2FMA && dims >= 8 {
		var out [4]float64
		nVec := dims &^ 7
		dotSQ4Float32Batch4AVX2(&c0[0], &c1[0], &c2[0], &c3[0], &query[0], nVec, &out[0])
		if nVec < dims {
			off := nVec / 2
			tail := dotSQ4Float32Batch4Scalar(c0[off:], c1[off:], c2[off:], c3[off:], dims-nVec, query[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		return out
	}
	return dotSQ4Float32Batch4Scalar(c0, c1, c2, c3, dims, query)
}

func l2SquaredSQ4Float32(code []byte, dims int, scale float64, query []float32) float64 {
	if sq4DotAMD64HasAVX2FMA && dims >= 8 {
		nVec := dims &^ 7
		sum := l2SquaredSQ4Float32AVX2(&code[0], &query[0], nVec, scale)
		if nVec < dims {
			sum += l2SquaredSQ4Float32Scalar(code[nVec/2:], dims-nVec, scale, query[nVec:])
		}
		return sum
	}
	return l2SquaredSQ4Float32Scalar(code, dims, scale, query)
}

func l2SquaredSQ4Float32Batch4(c0, c1, c2, c3 []byte, dims int, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if sq4DotAMD64HasAVX2FMA && dims >= 8 {
		var out [4]float64
		nVec := dims &^ 7
		l2SquaredSQ4Float32Batch4AVX2(&c0[0], &c1[0], &c2[0], &c3[0], s0, s1, s2, s3, &query[0], nVec, &out[0])
		if nVec < dims {
			off := nVec / 2
			tail := l2SquaredSQ4Float32Batch4Scalar(c0[off:], c1[off:], c2[off:], c3[off:], dims-nVec, s0, s1, s2, s3, query[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		return out
	}
	return l2SquaredSQ4Float32Batch4Scalar(c0, c1, c2, c3, dims, s0, s1, s2, s3, query)
}

//go:noescape
func dotSQ4Float32AVX2(code *byte, query *float32, n int) float64

//go:noescape
func dotSQ4Float32Batch4AVX2(c0, c1, c2, c3 *byte, query *float32, n int, out *float64)

//go:noescape
func l2SquaredSQ4Float32AVX2(code *byte, query *float32, n int, scale float64) float64

//go:noescape
func l2SquaredSQ4Float32Batch4AVX2(c0, c1, c2, c3 *byte, s0, s1, s2, s3 float64, query *float32, n int, out *float64)
