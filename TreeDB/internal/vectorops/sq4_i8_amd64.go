//go:build amd64 && !purego

package vectorops

import "github.com/klauspost/cpuid/v2"

var sq4Int8AMD64HasAVX2 = cpuid.CPU.Supports(cpuid.AVX2)

func dotSQ4Int8Query(packed []byte, q []int8, dims int) int64 {
	if dims >= 32 && dims <= sq4Int8QueryMaxSIMDDims {
		if sq4Int8AMD64HasAVX512VNNI {
			nVec := dims &^ 31
			sum := dotSQ4Int8QueryAVX512VNNI(&packed[0], &q[0], nVec)
			if nVec < dims {
				sum += dotSQ4Int8QueryScalar(packed[nVec/2:], q[nVec:], dims-nVec)
			}
			return sum
		}
		if sq4Int8AMD64HasAVX2 {
			nVec := dims &^ 31
			sum := dotSQ4Int8QueryAVX2(&packed[0], &q[0], nVec)
			if nVec < dims {
				sum += dotSQ4Int8QueryScalar(packed[nVec/2:], q[nVec:], dims-nVec)
			}
			return sum
		}
	}
	return dotSQ4Int8QueryScalar(packed, q, dims)
}

func dotSQ4Int8QueryBatch4(p0, p1, p2, p3 []byte, q []int8, dims int) [4]int64 {
	if dims >= 32 && dims <= sq4Int8QueryMaxSIMDDims {
		if sq4Int8AMD64HasAVX512VNNI {
			var out [4]int64
			nVec := dims &^ 31
			dotSQ4Int8QueryBatch4AVX512VNNI(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], nVec, &out[0])
			if nVec < dims {
				off := nVec / 2
				tail := dotSQ4Int8QueryBatch4Scalar(p0[off:], p1[off:], p2[off:], p3[off:], q[nVec:], dims-nVec)
				out[0] += tail[0]
				out[1] += tail[1]
				out[2] += tail[2]
				out[3] += tail[3]
			}
			return out
		}
		if sq4Int8AMD64HasAVX2 {
			var out [4]int64
			nVec := dims &^ 31
			dotSQ4Int8QueryBatch4AVX2(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], nVec, &out[0])
			if nVec < dims {
				off := nVec / 2
				tail := dotSQ4Int8QueryBatch4Scalar(p0[off:], p1[off:], p2[off:], p3[off:], q[nVec:], dims-nVec)
				out[0] += tail[0]
				out[1] += tail[1]
				out[2] += tail[2]
				out[3] += tail[3]
			}
			return out
		}
	}
	return dotSQ4Int8QueryBatch4Scalar(p0, p1, p2, p3, q, dims)
}

//go:noescape
func dotSQ4Int8QueryAVX2(packed *byte, q *int8, n int) int64

//go:noescape
func dotSQ4Int8QueryBatch4AVX2(p0, p1, p2, p3 *byte, q *int8, n int, out *int64)
