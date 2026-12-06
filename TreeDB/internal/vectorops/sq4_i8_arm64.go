//go:build arm64 && !purego

package vectorops

import (
	"runtime"

	"golang.org/x/sys/cpu"
)

// All Apple Silicon (darwin/arm64) CPUs implement ARMv8.4-A+ including
// FEAT_DotProd (SDOT), even when golang.org/x/sys/cpu does not populate
// cpu.ARM64.HasASIMDDP on darwin/arm64.
var sq4Int8ARM64SDOTAvailable = cpu.ARM64.HasASIMDDP || runtime.GOOS == "darwin"

func dotSQ4Int8Query(packed []byte, q []int8, dims int) int64 {
	if dims >= 32 && dims <= sq4Int8QueryMaxSIMDDims {
		nVec := dims &^ 31
		var sum int64
		if sq4Int8ARM64SDOTAvailable {
			sum = dotSQ4Int8QueryARM64SDOT(&packed[0], &q[0], nVec)
		} else {
			sum = dotSQ4Int8QueryARM64(&packed[0], &q[0], nVec)
		}
		if nVec < dims {
			sum += dotSQ4Int8QueryScalar(packed[nVec/2:], q[nVec:], dims-nVec)
		}
		return sum
	}
	return dotSQ4Int8QueryScalar(packed, q, dims)
}

func dotSQ4Int8QueryBatch4(p0, p1, p2, p3 []byte, q []int8, dims int) [4]int64 {
	if dims >= 32 && dims <= sq4Int8QueryMaxSIMDDims {
		var out [4]int64
		nVec := dims &^ 31
		if sq4Int8ARM64SDOTAvailable {
			dotSQ4Int8QueryBatch4ARM64SDOT(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], nVec, &out[0])
		} else {
			dotSQ4Int8QueryBatch4ARM64(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], nVec, &out[0])
		}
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
	return dotSQ4Int8QueryBatch4Scalar(p0, p1, p2, p3, q, dims)
}

//go:noescape
func dotSQ4Int8QueryARM64(packed *byte, q *int8, n int) int64

//go:noescape
func dotSQ4Int8QueryBatch4ARM64(p0, p1, p2, p3 *byte, q *int8, n int, out *int64)

//go:noescape
func dotSQ4Int8QueryARM64SDOT(packed *byte, q *int8, n int) int64

//go:noescape
func dotSQ4Int8QueryBatch4ARM64SDOT(p0, p1, p2, p3 *byte, q *int8, n int, out *int64)
