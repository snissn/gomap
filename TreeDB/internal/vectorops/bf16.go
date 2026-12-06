package vectorops

import "math"

// Float32ToBFloat16 converts src (IEEE-754 float32) into dst (bfloat16 raw
// uint16 bits) using round-to-nearest-even and quietening NaN payloads.
// Panics if len(dst) < len(src).
func Float32ToBFloat16(dst []uint16, src []float32) {
	if len(dst) < len(src) {
		panic("vectorops: Float32ToBFloat16 dst shorter than src")
	}
	if len(src) == 0 {
		return
	}
	float32ToBFloat16(dst[:len(src)], src)
}

// BFloat16ToFloat32 converts src (bfloat16 raw uint16 bits) into dst
// (IEEE-754 float32). Panics if len(dst) < len(src).
func BFloat16ToFloat32(dst []float32, src []uint16) {
	if len(dst) < len(src) {
		panic("vectorops: BFloat16ToFloat32 dst shorter than src")
	}
	if len(src) == 0 {
		return
	}
	bfloat16ToFloat32(dst[:len(src)], src)
}

// DotBFloat16Float32 computes the dot product of a bfloat16 vector a and an
// IEEE-754 float32 vector b, returning the result as float64.
func DotBFloat16Float32(a []uint16, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: dot vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return dotBFloat16Float32(a, b)
}

// L2SquaredBFloat16Float32 computes the squared Euclidean distance between a
// bfloat16 vector a and an IEEE-754 float32 vector b, returning the result as
// float64.
func L2SquaredBFloat16Float32(a []uint16, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: l2 vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return l2SquaredBFloat16Float32(a, b)
}

// DotBFloat16Float32Batch4 computes dot products of four bfloat16 vectors
// against a shared float32 query vector b.
func DotBFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: dot batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return dotBFloat16Float32Batch4(a0, a1, a2, a3, b)
}

// L2SquaredBFloat16Float32Batch4 computes squared Euclidean distances between
// four bfloat16 vectors and a shared float32 query vector b.
func L2SquaredBFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: l2 batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return l2SquaredBFloat16Float32Batch4(a0, a1, a2, a3, b)
}

// DotBFloat16Float32Fast computes the dot product of a bfloat16 vector a and
// an IEEE-754 float32 vector b using 8-wide FP32 FMA accumulation on supported
// CPUs, with automatic fallback to exact FP64-widened accumulation when the
// result is near zero, non-finite, or near FP32 overflow. Intended for
// bounded/unit-normalized vectors (e.g. cosine search); callers requiring
// cancellation-free accumulation on arbitrary unnormalized inner products
// should use DotBFloat16Float32.
func DotBFloat16Float32Fast(a []uint16, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: dot vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return dotBFloat16Float32Fast(a, b)
}

// L2SquaredBFloat16Float32Fast computes the squared Euclidean distance between
// a bfloat16 vector a and an IEEE-754 float32 vector b using 8-wide FP32 FMA
// accumulation on supported CPUs, with automatic FP64 fallback.
func L2SquaredBFloat16Float32Fast(a []uint16, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: l2 vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return l2SquaredBFloat16Float32Fast(a, b)
}

// DotBFloat16Float32Batch4Fast computes dot products of four bfloat16 vectors
// against a shared float32 query vector b using 8-wide FP32 FMA accumulation
// on supported CPUs, with per-lane FP64 fallback.
func DotBFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: dot batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return dotBFloat16Float32Batch4Fast(a0, a1, a2, a3, b)
}

// L2SquaredBFloat16Float32Batch4Fast computes squared Euclidean distances
// between four bfloat16 vectors and a shared float32 query vector b using
// 8-wide FP32 FMA accumulation on supported CPUs, with per-lane FP64 fallback.
func L2SquaredBFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: l2 batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return l2SquaredBFloat16Float32Batch4Fast(a0, a1, a2, a3, b)
}

func float32ToBFloat16One(f float32) uint16 {
	bits := math.Float32bits(f)
	if (bits & 0x7fffffff) > 0x7f800000 {
		// NaN: quieten and preserve sign/top payload bits.
		return uint16((bits >> 16) | 0x0040)
	}
	roundingBias := uint32(0x7fff) + ((bits >> 16) & 1)
	return uint16((bits + roundingBias) >> 16)
}

func bfloat16ToFloat32One(b uint16) float32 {
	return math.Float32frombits(uint32(b) << 16)
}

func float32ToBFloat16Scalar(dst []uint16, src []float32) {
	for i, v := range src {
		dst[i] = float32ToBFloat16One(v)
	}
}

func bfloat16ToFloat32Scalar(dst []float32, src []uint16) {
	for i, v := range src {
		dst[i] = bfloat16ToFloat32One(v)
	}
}

func dotBFloat16Float32Scalar(a []uint16, b []float32) float64 {
	var sum float64
	for i, bf := range a {
		sum += float64(bfloat16ToFloat32One(bf)) * float64(b[i])
	}
	return sum
}

func l2SquaredBFloat16Float32Scalar(a []uint16, b []float32) float64 {
	var sum float64
	for i, bf := range a {
		d := float64(bfloat16ToFloat32One(bf)) - float64(b[i])
		sum += d * d
	}
	return sum
}

func dotBFloat16Float32Batch4Scalar(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	var s0, s1, s2, s3 float64
	for i, bv := range b {
		bf := float64(bv)
		s0 += float64(bfloat16ToFloat32One(a0[i])) * bf
		s1 += float64(bfloat16ToFloat32One(a1[i])) * bf
		s2 += float64(bfloat16ToFloat32One(a2[i])) * bf
		s3 += float64(bfloat16ToFloat32One(a3[i])) * bf
	}
	return [4]float64{s0, s1, s2, s3}
}

func l2SquaredBFloat16Float32Batch4Scalar(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	var s0, s1, s2, s3 float64
	for i, bv := range b {
		bf := float64(bv)
		d0 := float64(bfloat16ToFloat32One(a0[i])) - bf
		d1 := float64(bfloat16ToFloat32One(a1[i])) - bf
		d2 := float64(bfloat16ToFloat32One(a2[i])) - bf
		d3 := float64(bfloat16ToFloat32One(a3[i])) - bf
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	return [4]float64{s0, s1, s2, s3}
}
