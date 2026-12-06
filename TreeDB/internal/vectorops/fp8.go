package vectorops

import "math"

// FP8E4M3MaxFinite is the largest finite magnitude representable in OCP FP8
// E4M3FN (sign=0, exp=15, mant=6 => 2^(15-7) * (1 + 6/8) = 448.0).
const FP8E4M3MaxFinite float32 = 448.0

// fp8SafeScaleFloat32 reports whether s is zero or has magnitude in
// [2^-30, 2^31), guaranteeing that scale*a[i] - b[i] and its square never
// overflow or underflow in IEEE-754 float32 when |b[i]| is in {0} U [2^-40, 2^41).
func fp8SafeScaleFloat32(s float64) bool {
	bits := math.Float64bits(s) & 0x7fffffffffffffff
	if bits == 0 {
		return true
	}
	exp := (bits >> 52) & 0x7ff
	return exp >= 1023-30 && exp <= 1023+30
}

// fp8E4M3ToFloat64LUT maps every 8-bit OCP E4M3FN code (0..255) to its exact
// IEEE-754 float64 value. The 2 KiB table stays L1-cache resident during hot
// Dot/L2 inner loops.
var fp8E4M3ToFloat64LUT [256]float64

// fp8E4M3ToFloat32LUT maps every 8-bit OCP E4M3FN code (0..255) to its exact
// IEEE-754 float32 value (1 KiB L1-resident table).
var fp8E4M3ToFloat32LUT [256]float32

func init() {
	for i := 0; i < 256; i++ {
		f32 := fp8E4M3ToFloat32One(byte(i))
		fp8E4M3ToFloat32LUT[i] = f32
		fp8E4M3ToFloat64LUT[i] = float64(f32)
	}
}

// fp8E4M3ToFloat32One decodes a single OCP FP8 E4M3FN byte to IEEE-754 float32.
// Format: 1 sign bit, 4 exponent bits (bias 7), 3 mantissa bits.
// No infinities: exp=15, mant=7 (0x7f, 0xff) are NaN; exp=15, mant=0..6 are
// finite normal values 256..448.
func fp8E4M3ToFloat32One(code byte) float32 {
	sign := uint32(code>>7) << 31
	exp := uint32((code >> 3) & 0x0f)
	mant := uint32(code & 0x07)

	if exp == 0 {
		if mant == 0 {
			return math.Float32frombits(sign)
		}
		// Subnormal: (-1)^sign * 2^-6 * (mant / 8) = (-1)^sign * mant * 2^-9.
		// Normalize mantissa so implicit 1 sits at bit 3 (0x08).
		e := uint32(127 - 6)
		for (mant & 0x08) == 0 {
			mant <<= 1
			e--
		}
		mant &= 0x07
		return math.Float32frombits(sign | (e << 23) | (mant << 20))
	}
	if exp == 0x0f && mant == 0x07 {
		// Quiet NaN preserving sign.
		return math.Float32frombits(sign | 0x7fc00000)
	}
	return math.Float32frombits(sign | ((exp + (127 - 7)) << 23) | (mant << 20))
}

// float32ToFP8E4M3One converts a single IEEE-754 float32 to OCP FP8 E4M3FN
// using round-to-nearest-even. Finite values exceeding ±448.0 (and ±Inf) clamp
// to ±448.0 (0x7e / 0xfe). ±0.0 sign is preserved. NaN maps to sign|0x7f.
func float32ToFP8E4M3One(f float32) byte {
	bits := math.Float32bits(f)
	sign := byte((bits >> 24) & 0x80)
	exp := int((bits >> 23) & 0xff)
	mant := bits & 0x007fffff

	if exp == 0xff {
		if mant != 0 {
			return sign | 0x7f
		}
		// Saturate ±Inf to ±448.0.
		return sign | 0x7e
	}
	if exp == 0 && mant == 0 {
		return sign
	}

	e := exp - 127
	if e > 8 {
		// |f| >= 512 > 448: clamp to max finite.
		return sign | 0x7e
	}
	if e >= -6 {
		fp8Exp := uint32(e + 7)
		fp8Mant := mant >> 20
		rem := mant & 0x000fffff
		if rem > 0x00080000 || (rem == 0x00080000 && (fp8Mant&1) != 0) {
			fp8Mant++
			if fp8Mant == 8 {
				fp8Mant = 0
				fp8Exp++
			}
		}
		if fp8Exp > 15 || (fp8Exp == 15 && fp8Mant > 6) {
			return sign | 0x7e
		}
		return sign | byte(fp8Exp<<3) | byte(fp8Mant)
	}
	if e >= -10 {
		// Subnormal range (or exact halfway to min subnormal at e == -10).
		// exp is in [117..120], so src is guaranteed normal float32.
		sig := mant | 0x00800000
		shift := uint(141 - exp) // 21..24
		fp8Mant := sig >> shift
		half := uint32(1) << (shift - 1)
		rem := sig & ((uint32(1) << shift) - 1)
		if rem > half || (rem == half && (fp8Mant&1) != 0) {
			fp8Mant++
		}
		// If fp8Mant == 8 (0x08), this naturally encodes the smallest normal (exp=1, mant=0).
		return sign | byte(fp8Mant)
	}
	return sign
}

// Float32ToFP8E4M3 converts src (IEEE-754 float32) into dst (OCP FP8 E4M3FN)
// using round-to-nearest-even, clamping finite magnitudes > 448.0 to ±448.0 and
// preserving ±0. Panics if len(dst) < len(src).
func Float32ToFP8E4M3(dst []byte, src []float32) {
	if len(dst) < len(src) {
		panic("vectorops: Float32ToFP8E4M3 dst shorter than src")
	}
	if len(src) == 0 {
		return
	}
	dst = dst[:len(src)]
	for i, v := range src {
		dst[i] = float32ToFP8E4M3One(v)
	}
}

// Float32ToFP8E4M3Scaled computes a per-vector scale = maxAbs / 448.0 (or 1.0
// if the vector is all zero), encodes src[i] / scale into OCP FP8 E4M3FN using
// the full 8-bit floating-point dynamic range, and returns scale.
// Panics if len(dst) < len(src).
func Float32ToFP8E4M3Scaled(dst []byte, src []float32) float32 {
	if len(dst) < len(src) {
		panic("vectorops: Float32ToFP8E4M3Scaled dst shorter than src")
	}
	if len(src) == 0 {
		return 1.0
	}
	dst = dst[:len(src)]
	var maxAbs float32
	for _, v := range src {
		av := math.Float32frombits(math.Float32bits(v) & 0x7fffffff)
		if av > maxAbs && !math.IsInf(float64(av), 0) {
			maxAbs = av
		}
	}
	if maxAbs == 0 {
		for i, v := range src {
			dst[i] = float32ToFP8E4M3One(v)
		}
		return 1.0
	}
	scale := float32(float64(maxAbs) / float64(FP8E4M3MaxFinite))
	if scale == 0 {
		scale = maxAbs
	}
	invScale := 1.0 / float64(scale)
	for i, v := range src {
		dst[i] = float32ToFP8E4M3One(float32(float64(v) * invScale))
	}
	return scale
}

// FP8E4M3ToFloat32 decodes src (OCP FP8 E4M3FN bytes) into dst (float32).
// Panics if len(dst) < len(src).
func FP8E4M3ToFloat32(dst []float32, src []byte) {
	if len(dst) < len(src) {
		panic("vectorops: FP8E4M3ToFloat32 dst shorter than src")
	}
	if len(src) == 0 {
		return
	}
	dst = dst[:len(src)]
	lut := &fp8E4M3ToFloat32LUT
	for i, c := range src {
		dst[i] = lut[c]
	}
}

// DotFP8E4M3Float32 computes the FP64-accumulated dot product of an OCP FP8
// E4M3FN vector a and an IEEE-754 float32 vector b. Panics if len(a) != len(b).
func DotFP8E4M3Float32(a []byte, b []float32) float64 {
	n := len(a)
	if n != len(b) {
		panic("vectorops: dot vector dimensions differ")
	}
	if n == 0 {
		return 0
	}
	return dotFP8E4M3Float32(a, b)
}

func dotFP8E4M3Float32Scalar(a []byte, b []float32) float64 {
	n := len(a)
	lut := &fp8E4M3ToFloat64LUT
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+7 < n; i += 8 {
		a8 := a[i : i+8 : i+8]
		b8 := b[i : i+8 : i+8]
		s0 += lut[a8[0]] * float64(b8[0])
		s1 += lut[a8[1]] * float64(b8[1])
		s2 += lut[a8[2]] * float64(b8[2])
		s3 += lut[a8[3]] * float64(b8[3])
		s0 += lut[a8[4]] * float64(b8[4])
		s1 += lut[a8[5]] * float64(b8[5])
		s2 += lut[a8[6]] * float64(b8[6])
		s3 += lut[a8[7]] * float64(b8[7])
	}
	for ; i < n; i++ {
		s0 += lut[a[i]] * float64(b[i])
	}
	return (s0 + s1) + (s2 + s3)
}

// L2SquaredFP8E4M3Float32 computes sum((scale*lut[a[i]] - float64(b[i]))^2) in
// FP64. Panics if len(a) != len(b).
func L2SquaredFP8E4M3Float32(a []byte, scale float64, b []float32) float64 {
	n := len(a)
	if n != len(b) {
		panic("vectorops: l2 vector dimensions differ")
	}
	if n == 0 {
		return 0
	}
	return l2SquaredFP8E4M3Float32(a, scale, b)
}

func l2SquaredFP8E4M3Float32Scalar(a []byte, scale float64, b []float32) float64 {
	n := len(a)
	lut := &fp8E4M3ToFloat64LUT
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+7 < n; i += 8 {
		a8 := a[i : i+8 : i+8]
		b8 := b[i : i+8 : i+8]
		d0 := scale*lut[a8[0]] - float64(b8[0])
		d1 := scale*lut[a8[1]] - float64(b8[1])
		d2 := scale*lut[a8[2]] - float64(b8[2])
		d3 := scale*lut[a8[3]] - float64(b8[3])
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
		d4 := scale*lut[a8[4]] - float64(b8[4])
		d5 := scale*lut[a8[5]] - float64(b8[5])
		d6 := scale*lut[a8[6]] - float64(b8[6])
		d7 := scale*lut[a8[7]] - float64(b8[7])
		s0 += d4 * d4
		s1 += d5 * d5
		s2 += d6 * d6
		s3 += d7 * d7
	}
	for ; i < n; i++ {
		d := scale*lut[a[i]] - float64(b[i])
		s0 += d * d
	}
	return (s0 + s1) + (s2 + s3)
}

// DotFP8E4M3Float32Batch4 computes FP64-accumulated dot products of four OCP FP8
// E4M3FN vectors against a shared float32 query vector b.
func DotFP8E4M3Float32Batch4(a0, a1, a2, a3 []byte, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: dot batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return dotFP8E4M3Float32Batch4(a0, a1, a2, a3, b)
}

func dotFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3 []byte, b []float32) [4]float64 {
	n := len(b)
	lut := &fp8E4M3ToFloat64LUT
	var sum0, sum1, sum2, sum3 float64
	i := 0
	for ; i+3 < n; i += 4 {
		b4 := b[i : i+4 : i+4]
		c0 := a0[i : i+4 : i+4]
		c1 := a1[i : i+4 : i+4]
		c2 := a2[i : i+4 : i+4]
		c3 := a3[i : i+4 : i+4]

		bf0 := float64(b4[0])
		bf1 := float64(b4[1])
		bf2 := float64(b4[2])
		bf3 := float64(b4[3])

		sum0 += lut[c0[0]]*bf0 + lut[c0[1]]*bf1 + lut[c0[2]]*bf2 + lut[c0[3]]*bf3
		sum1 += lut[c1[0]]*bf0 + lut[c1[1]]*bf1 + lut[c1[2]]*bf2 + lut[c1[3]]*bf3
		sum2 += lut[c2[0]]*bf0 + lut[c2[1]]*bf1 + lut[c2[2]]*bf2 + lut[c2[3]]*bf3
		sum3 += lut[c3[0]]*bf0 + lut[c3[1]]*bf1 + lut[c3[2]]*bf2 + lut[c3[3]]*bf3
	}
	for ; i < n; i++ {
		bf := float64(b[i])
		sum0 += lut[a0[i]] * bf
		sum1 += lut[a1[i]] * bf
		sum2 += lut[a2[i]] * bf
		sum3 += lut[a3[i]] * bf
	}
	return [4]float64{sum0, sum1, sum2, sum3}
}

// L2SquaredFP8E4M3Float32Batch4 computes FP64-accumulated squared Euclidean
// distances between four scaled OCP FP8 E4M3FN vectors and a shared float32
// query vector b.
func L2SquaredFP8E4M3Float32Batch4(a0, a1, a2, a3 []byte, s0, s1, s2, s3 float64, b []float32) [4]float64 {
	n := len(b)
	if len(a0) != n || len(a1) != n || len(a2) != n || len(a3) != n {
		panic("vectorops: l2 batch4 vector dimensions differ")
	}
	if n == 0 {
		return [4]float64{}
	}
	return l2SquaredFP8E4M3Float32Batch4(a0, a1, a2, a3, s0, s1, s2, s3, b)
}

func l2SquaredFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3 []byte, s0, s1, s2, s3 float64, b []float32) [4]float64 {
	n := len(b)
	lut := &fp8E4M3ToFloat64LUT
	var sum0, sum1, sum2, sum3 float64
	i := 0
	for ; i+3 < n; i += 4 {
		b4 := b[i : i+4 : i+4]
		c0 := a0[i : i+4 : i+4]
		c1 := a1[i : i+4 : i+4]
		c2 := a2[i : i+4 : i+4]
		c3 := a3[i : i+4 : i+4]

		bf0 := float64(b4[0])
		bf1 := float64(b4[1])
		bf2 := float64(b4[2])
		bf3 := float64(b4[3])

		d00 := s0*lut[c0[0]] - bf0
		d01 := s0*lut[c0[1]] - bf1
		d02 := s0*lut[c0[2]] - bf2
		d03 := s0*lut[c0[3]] - bf3
		sum0 += d00*d00 + d01*d01 + d02*d02 + d03*d03

		d10 := s1*lut[c1[0]] - bf0
		d11 := s1*lut[c1[1]] - bf1
		d12 := s1*lut[c1[2]] - bf2
		d13 := s1*lut[c1[3]] - bf3
		sum1 += d10*d10 + d11*d11 + d12*d12 + d13*d13

		d20 := s2*lut[c2[0]] - bf0
		d21 := s2*lut[c2[1]] - bf1
		d22 := s2*lut[c2[2]] - bf2
		d23 := s2*lut[c2[3]] - bf3
		sum2 += d20*d20 + d21*d21 + d22*d22 + d23*d23

		d30 := s3*lut[c3[0]] - bf0
		d31 := s3*lut[c3[1]] - bf1
		d32 := s3*lut[c3[2]] - bf2
		d33 := s3*lut[c3[3]] - bf3
		sum3 += d30*d30 + d31*d31 + d32*d32 + d33*d33
	}
	for ; i < n; i++ {
		bf := float64(b[i])
		d0 := s0*lut[a0[i]] - bf
		d1 := s1*lut[a1[i]] - bf
		d2 := s2*lut[a2[i]] - bf
		d3 := s3*lut[a3[i]] - bf
		sum0 += d0 * d0
		sum1 += d1 * d1
		sum2 += d2 * d2
		sum3 += d3 * d3
	}
	return [4]float64{sum0, sum1, sum2, sum3}
}
