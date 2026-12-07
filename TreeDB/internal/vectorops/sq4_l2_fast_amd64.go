//go:build amd64 && !purego

package vectorops

func l2SquaredSQ4Float32Fast(code []byte, dims int, scale float64, query []float32) float64 {
	if sq4DotAMD64HasAVX2FMA && dims >= 8 && sq4L2FastScaleSafe(scale) {
		nVec := dims &^ 7
		sum := l2SquaredSQ4Float32FastAVX2(&code[0], &query[0], nVec, float32(scale))
		if nVec < dims {
			sum += l2SquaredSQ4Float32Scalar(code[nVec/2:], dims-nVec, scale, query[nVec:])
		}
		if sq4L2FastResultSafe(sum) {
			return sum
		}
	}
	return l2SquaredSQ4Float32(code, dims, scale, query)
}

func l2SquaredSQ4Float32Batch4Fast(c0, c1, c2, c3 []byte, dims int, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if sq4DotAMD64HasAVX2FMA && dims >= 8 &&
		sq4L2FastScaleSafe(s0) && sq4L2FastScaleSafe(s1) && sq4L2FastScaleSafe(s2) && sq4L2FastScaleSafe(s3) {
		var out [4]float64
		nVec := dims &^ 7
		l2SquaredSQ4Float32Batch4FastAVX2(&c0[0], &c1[0], &c2[0], &c3[0], float32(s0), float32(s1), float32(s2), float32(s3), &query[0], nVec, &out[0])
		if nVec < dims {
			off := nVec / 2
			tail := l2SquaredSQ4Float32Batch4Scalar(c0[off:], c1[off:], c2[off:], c3[off:], dims-nVec, s0, s1, s2, s3, query[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		if !sq4L2FastResultSafe(out[0]) {
			out[0] = l2SquaredSQ4Float32(c0, dims, s0, query)
		}
		if !sq4L2FastResultSafe(out[1]) {
			out[1] = l2SquaredSQ4Float32(c1, dims, s1, query)
		}
		if !sq4L2FastResultSafe(out[2]) {
			out[2] = l2SquaredSQ4Float32(c2, dims, s2, query)
		}
		if !sq4L2FastResultSafe(out[3]) {
			out[3] = l2SquaredSQ4Float32(c3, dims, s3, query)
		}
		return out
	}
	return l2SquaredSQ4Float32Batch4(c0, c1, c2, c3, dims, s0, s1, s2, s3, query)
}

//go:noescape
func l2SquaredSQ4Float32FastAVX2(code *byte, query *float32, n int, scale float32) float64

//go:noescape
func l2SquaredSQ4Float32Batch4FastAVX2(c0, c1, c2, c3 *byte, s0, s1, s2, s3 float32, query *float32, n int, out *float64)

func l2SquaredSQ4AsymmetricFloat32Fast(code []byte, dims int, minVal, scale float64, query []float32) float64 {
	if dims >= 8 && sq4L2AsymFastParamsSafe(minVal, scale) {
		nVec := dims &^ 7
		var sum float64
		if sq4L2FastAMD64HasAVX512 && dims >= 16 {
			sum = l2SquaredSQ4AsymmetricFloat32FastAVX512(&code[0], &query[0], nVec, float32(minVal), float32(scale))
		} else if sq4DotAMD64HasAVX2FMA {
			sum = l2SquaredSQ4AsymmetricFloat32FastAVX2(&code[0], &query[0], nVec, float32(minVal), float32(scale))
		} else {
			return l2SquaredSQ4AsymmetricFloat32Scalar(code, dims, minVal, scale, query)
		}
		if nVec < dims {
			sum += l2SquaredSQ4AsymmetricFloat32Scalar(code[nVec/2:], dims-nVec, minVal, scale, query[nVec:])
		}
		if sq4L2FastResultSafe(sum) {
			return sum
		}
	}
	return l2SquaredSQ4AsymmetricFloat32Scalar(code, dims, minVal, scale, query)
}

func l2SquaredSQ4AsymmetricFloat32Batch4Fast(c0, c1, c2, c3 []byte, dims int, m0, m1, m2, m3, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if dims >= 8 &&
		sq4L2AsymFastParamsSafe(m0, s0) && sq4L2AsymFastParamsSafe(m1, s1) &&
		sq4L2AsymFastParamsSafe(m2, s2) && sq4L2AsymFastParamsSafe(m3, s3) {
		var out [4]float64
		nVec := dims &^ 7
		if sq4L2FastAMD64HasAVX512 && dims >= 16 {
			l2SquaredSQ4AsymmetricFloat32Batch4FastAVX512(&c0[0], &c1[0], &c2[0], &c3[0], float32(m0), float32(m1), float32(m2), float32(m3), float32(s0), float32(s1), float32(s2), float32(s3), &query[0], nVec, &out[0])
		} else if sq4DotAMD64HasAVX2FMA {
			l2SquaredSQ4AsymmetricFloat32Batch4FastAVX2(&c0[0], &c1[0], &c2[0], &c3[0], float32(m0), float32(m1), float32(m2), float32(m3), float32(s0), float32(s1), float32(s2), float32(s3), &query[0], nVec, &out[0])
		} else {
			return l2SquaredSQ4AsymmetricFloat32Batch4Scalar(c0, c1, c2, c3, dims, m0, m1, m2, m3, s0, s1, s2, s3, query)
		}
		if nVec < dims {
			off := nVec / 2
			tail := l2SquaredSQ4AsymmetricFloat32Batch4Scalar(c0[off:], c1[off:], c2[off:], c3[off:], dims-nVec, m0, m1, m2, m3, s0, s1, s2, s3, query[nVec:])
			out[0] += tail[0]
			out[1] += tail[1]
			out[2] += tail[2]
			out[3] += tail[3]
		}
		if !sq4L2FastResultSafe(out[0]) {
			out[0] = l2SquaredSQ4AsymmetricFloat32Scalar(c0, dims, m0, s0, query)
		}
		if !sq4L2FastResultSafe(out[1]) {
			out[1] = l2SquaredSQ4AsymmetricFloat32Scalar(c1, dims, m1, s1, query)
		}
		if !sq4L2FastResultSafe(out[2]) {
			out[2] = l2SquaredSQ4AsymmetricFloat32Scalar(c2, dims, m2, s2, query)
		}
		if !sq4L2FastResultSafe(out[3]) {
			out[3] = l2SquaredSQ4AsymmetricFloat32Scalar(c3, dims, m3, s3, query)
		}
		return out
	}
	return l2SquaredSQ4AsymmetricFloat32Batch4Scalar(c0, c1, c2, c3, dims, m0, m1, m2, m3, s0, s1, s2, s3, query)
}

//go:noescape
func l2SquaredSQ4AsymmetricFloat32FastAVX2(code *byte, query *float32, n int, minVal, scale float32) float64

//go:noescape
func l2SquaredSQ4AsymmetricFloat32Batch4FastAVX2(c0, c1, c2, c3 *byte, m0, m1, m2, m3, s0, s1, s2, s3 float32, query *float32, n int, out *float64)
