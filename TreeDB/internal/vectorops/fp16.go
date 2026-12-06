package vectorops

import "math"

// Float32ToFloat16 converts src (IEEE-754 float32) into dst (IEEE-754 binary16
// raw uint16 bits) using round-to-nearest-even. Panics if len(dst) < len(src).
func Float32ToFloat16(dst []uint16, src []float32) {
	if len(dst) < len(src) {
		panic("vectorops: Float32ToFloat16 dst shorter than src")
	}
	if len(src) == 0 {
		return
	}
	float32ToFloat16(dst[:len(src)], src)
}

// Float16ToFloat32 converts src (IEEE-754 binary16 raw uint16 bits) into dst
// (IEEE-754 float32). Panics if len(dst) < len(src).
func Float16ToFloat32(dst []float32, src []uint16) {
	if len(dst) < len(src) {
		panic("vectorops: Float16ToFloat32 dst shorter than src")
	}
	if len(src) == 0 {
		return
	}
	float16ToFloat32(dst[:len(src)], src)
}

// DotFloat16Float32 computes the dot product of an IEEE-754 binary16 vector a
// and an IEEE-754 float32 vector b, returning the result as float64.
func DotFloat16Float32(a []uint16, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: dot vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return dotFloat16Float32(a, b)
}

// L2SquaredFloat16Float32 computes the squared Euclidean distance between an
// IEEE-754 binary16 vector a and an IEEE-754 float32 vector b, returning the
// result as float64.
func L2SquaredFloat16Float32(a []uint16, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: l2 vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return l2SquaredFloat16Float32(a, b)
}

// DotFloat16Float32Batch4 computes dot products of four IEEE-754 binary16
// vectors against a shared float32 query vector b.
func DotFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: dot batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return dotFloat16Float32Batch4(a0, a1, a2, a3, b)
}

// L2SquaredFloat16Float32Batch4 computes squared Euclidean distances between
// four IEEE-754 binary16 vectors and a shared float32 query vector b.
func L2SquaredFloat16Float32Batch4(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: l2 batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return l2SquaredFloat16Float32Batch4(a0, a1, a2, a3, b)
}

const (
	fastFP32MinAbs = 1e-18
	fastFP32MaxAbs = 1e35
)

// fastFP32ResultSafe reports whether an FP32-accumulated distance/dot result is
// guaranteed free of FP32 overflow, NaN, or non-negligible subnormal underflow.
// Results outside [1e-18, 1e35] (including 0, subnormals, Inf, and NaN) fall
// back to the exact FP64-widened kernel.
func fastFP32ResultSafe(v float64) bool {
	a := math.Abs(v)
	return a >= fastFP32MinAbs && a <= fastFP32MaxAbs
}

// DotFloat16Float32Fast computes the dot product of an IEEE-754 binary16 vector
// a and an IEEE-754 float32 vector b using 8-wide FP32 FMA accumulation on
// supported CPUs, with automatic fallback to exact FP64-widened accumulation
// when the result is near zero, non-finite, or near FP32 overflow. Intended for
// bounded/unit-normalized vectors (e.g. cosine search); callers requiring
// cancellation-free accumulation on arbitrary unnormalized inner products
// should use DotFloat16Float32.
func DotFloat16Float32Fast(a []uint16, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: dot vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return dotFloat16Float32Fast(a, b)
}

// L2SquaredFloat16Float32Fast computes the squared Euclidean distance between
// an IEEE-754 binary16 vector a and an IEEE-754 float32 vector b using 8-wide
// FP32 FMA accumulation on supported CPUs, with automatic FP64 fallback.
func L2SquaredFloat16Float32Fast(a []uint16, b []float32) float64 {
	if len(a) != len(b) {
		panic("vectorops: l2 vector dimensions differ")
	}
	if len(a) == 0 {
		return 0
	}
	return l2SquaredFloat16Float32Fast(a, b)
}

// DotFloat16Float32Batch4Fast computes dot products of four IEEE-754 binary16
// vectors against a shared float32 query vector b using 8-wide FP32 FMA
// accumulation on supported CPUs, with per-lane FP64 fallback.
func DotFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: dot batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return dotFloat16Float32Batch4Fast(a0, a1, a2, a3, b)
}

// L2SquaredFloat16Float32Batch4Fast computes squared Euclidean distances
// between four IEEE-754 binary16 vectors and a shared float32 query vector b
// using 8-wide FP32 FMA accumulation on supported CPUs, with per-lane FP64
// fallback.
func L2SquaredFloat16Float32Batch4Fast(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: l2 batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return l2SquaredFloat16Float32Batch4Fast(a0, a1, a2, a3, b)
}

func float32ToFloat16One(f float32) uint16 {
	bits := math.Float32bits(f)
	sign := uint16((bits >> 16) & 0x8000)
	exp := int((bits >> 23) & 0xff)
	mant := bits & 0x007fffff

	if exp == 0xff {
		if mant == 0 {
			return sign | 0x7c00
		}
		// Quiet NaN preserving sign and top 10 payload bits (matches F16C/NEON).
		return sign | 0x7e00 | uint16(mant>>13)
	}

	e := exp - 127
	if e > 15 {
		return sign | 0x7c00
	}
	if e >= -14 {
		hExp := uint32(e + 15)
		hMant := mant >> 13
		rem := mant & 0x1fff
		if rem > 0x1000 || (rem == 0x1000 && (hMant&1) != 0) {
			hMant++
			if hMant == 0x0400 {
				hMant = 0
				hExp++
			}
		}
		if hExp >= 31 {
			return sign | 0x7c00
		}
		return sign | uint16(hExp<<10) | uint16(hMant)
	}
	if e >= -25 {
		sig := mant | 0x00800000
		shift := uint(126 - exp)
		hMant := sig >> shift
		half := uint32(1) << (shift - 1)
		rem := sig & ((uint32(1) << shift) - 1)
		if rem > half || (rem == half && (hMant&1) != 0) {
			hMant++
		}
		// Note: if hMant == 0x0400, this naturally encodes the smallest normal (exp=1, mant=0).
		return sign | uint16(hMant)
	}
	return sign
}

func float16ToFloat32One(h uint16) float32 {
	sign := uint32(h>>15) << 31
	exp := uint32((h >> 10) & 0x1f)
	mant := uint32(h & 0x03ff)

	switch exp {
	case 0:
		if mant == 0 {
			return math.Float32frombits(sign)
		}
		e := uint32(127 - 14)
		for (mant & 0x0400) == 0 {
			mant <<= 1
			e--
		}
		mant &= 0x03ff
		return math.Float32frombits(sign | (e << 23) | (mant << 13))
	case 0x1f:
		if mant == 0 {
			return math.Float32frombits(sign | 0x7f800000)
		}
		// Quiet NaN preserving sign and payload (matches F16C/NEON).
		return math.Float32frombits(sign | 0x7fc00000 | (mant << 13))
	default:
		return math.Float32frombits(sign | ((exp + (127 - 15)) << 23) | (mant << 13))
	}
}

func float32ToFloat16Scalar(dst []uint16, src []float32) {
	for i, v := range src {
		dst[i] = float32ToFloat16One(v)
	}
}

func float16ToFloat32Scalar(dst []float32, src []uint16) {
	for i, v := range src {
		dst[i] = float16ToFloat32One(v)
	}
}

func dotFloat16Float32Scalar(a []uint16, b []float32) float64 {
	var sum float64
	for i, h := range a {
		sum += float64(float16ToFloat32One(h)) * float64(b[i])
	}
	return sum
}

func l2SquaredFloat16Float32Scalar(a []uint16, b []float32) float64 {
	var sum float64
	for i, h := range a {
		d := float64(float16ToFloat32One(h)) - float64(b[i])
		sum += d * d
	}
	return sum
}

func dotFloat16Float32Batch4Scalar(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	var s0, s1, s2, s3 float64
	for i, bv := range b {
		bf := float64(bv)
		s0 += float64(float16ToFloat32One(a0[i])) * bf
		s1 += float64(float16ToFloat32One(a1[i])) * bf
		s2 += float64(float16ToFloat32One(a2[i])) * bf
		s3 += float64(float16ToFloat32One(a3[i])) * bf
	}
	return [4]float64{s0, s1, s2, s3}
}

func l2SquaredFloat16Float32Batch4Scalar(a0, a1, a2, a3 []uint16, b []float32) [4]float64 {
	var s0, s1, s2, s3 float64
	for i, bv := range b {
		bf := float64(bv)
		d0 := float64(float16ToFloat32One(a0[i])) - bf
		d1 := float64(float16ToFloat32One(a1[i])) - bf
		d2 := float64(float16ToFloat32One(a2[i])) - bf
		d3 := float64(float16ToFloat32One(a3[i])) - bf
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	return [4]float64{s0, s1, s2, s3}
}
