//go:build arm64 && !purego

package vectorops

func dotFP8E4M3Float32(a []byte, b []float32) float64 {
	if len(a) >= 4 {
		n := len(a)
		nVec := n &^ 3
		sum, ok := dotFP8E4M3Float32FastARM64(&a[0], &b[0], nVec)
		if !ok {
			sum = dotFP8E4M3Float32ARM64(&a[0], &b[0], nVec)
		}
		if nVec < n {
			sum += dotFP8E4M3Float32Scalar(a[nVec:], b[nVec:])
		}
		return sum
	}
	return dotFP8E4M3Float32Scalar(a, b)
}

func l2SquaredFP8E4M3Float32(a []byte, scale float64, b []float32) float64 {
	if len(a) >= 4 {
		n := len(a)
		nVec := n &^ 3
		var sum float64
		var ok bool
		if fp8SafeScaleFloat32(scale) {
			sum, ok = l2SquaredFP8E4M3Float32FastARM64(&a[0], float32(scale), &b[0], nVec)
		}
		if !ok {
			sum = l2SquaredFP8E4M3Float32ARM64(&a[0], scale, &b[0], nVec)
		}
		if nVec < n {
			sum += l2SquaredFP8E4M3Float32Scalar(a[nVec:], scale, b[nVec:])
		}
		return sum
	}
	return l2SquaredFP8E4M3Float32Scalar(a, scale, b)
}

func dotFP8E4M3Float32Batch4(a0, a1, a2, a3 []byte, b []float32) [4]float64 {
	if len(b) >= 4 {
		var out [4]float64
		n := len(b)
		nVec := n &^ 3
		if !dotFP8E4M3Float32Batch4FastARM64(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out[0]) {
			dotFP8E4M3Float32Batch4ARM64(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], nVec, &out[0])
		}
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
	if len(b) >= 4 {
		var out [4]float64
		n := len(b)
		nVec := n &^ 3
		var ok bool
		if fp8SafeScaleFloat32(s0) && fp8SafeScaleFloat32(s1) && fp8SafeScaleFloat32(s2) && fp8SafeScaleFloat32(s3) {
			ok = l2SquaredFP8E4M3Float32Batch4FastARM64(&a0[0], &a1[0], &a2[0], &a3[0], float32(s0), float32(s1), float32(s2), float32(s3), &b[0], nVec, &out[0])
		}
		if !ok {
			l2SquaredFP8E4M3Float32Batch4ARM64(&a0[0], &a1[0], &a2[0], &a3[0], s0, s1, s2, s3, &b[0], nVec, &out[0])
		}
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
func dotFP8E4M3Float32FastARM64(a *byte, b *float32, n int) (float64, bool)

//go:noescape
func l2SquaredFP8E4M3Float32FastARM64(a *byte, scale float32, b *float32, n int) (float64, bool)

//go:noescape
func dotFP8E4M3Float32Batch4FastARM64(a0, a1, a2, a3 *byte, b *float32, n int, out *float64) bool

//go:noescape
func l2SquaredFP8E4M3Float32Batch4FastARM64(a0, a1, a2, a3 *byte, s0, s1, s2, s3 float32, b *float32, n int, out *float64) bool

//go:noescape
func dotFP8E4M3Float32ARM64(a *byte, b *float32, n int) float64

//go:noescape
func l2SquaredFP8E4M3Float32ARM64(a *byte, scale float64, b *float32, n int) float64

//go:noescape
func dotFP8E4M3Float32Batch4ARM64(a0, a1, a2, a3 *byte, b *float32, n int, out *float64)

//go:noescape
func l2SquaredFP8E4M3Float32Batch4ARM64(a0, a1, a2, a3 *byte, s0, s1, s2, s3 float64, b *float32, n int, out *float64)
