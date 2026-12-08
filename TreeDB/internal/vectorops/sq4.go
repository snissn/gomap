package vectorops

import "math"

// SQ4ZeroCode is the 4-bit unsigned code representing 0 in symmetric SQ4
// quantization: q in [-7..+7] is stored as uint4(q + 7) in [0..14].
const SQ4ZeroCode byte = 7

// SQ4MaxQuant is the maximum symmetric integer magnitude representable in SQ4.
const SQ4MaxQuant = 7

// SQ4AsymmetricMaxCode is the maximum 4-bit unsigned code in asymmetric SQ4
// quantization: values in [min, max] map to uint4 codes in [0..15] with
// x_i ≈ min + scale * code_i where scale = (max - min) / 15.
const SQ4AsymmetricMaxCode = 15

// SQ4PackedBytes returns the packed byte length for an SQ4 vector of dims
// elements (2 nibbles per byte: low nibble = even dim 2*j, high nibble = odd
// dim 2*j+1, unused high nibble zero-padded).
func SQ4PackedBytes(dims int) int {
	if dims <= 0 {
		return 0
	}
	return (dims + 1) / 2
}

// SQ4FastScanBlock32Bytes returns the byte length of a transposed 32-vector
// SQ4 FastScan block for dims dimensions.
func SQ4FastScanBlock32Bytes(dims int) int {
	return SQ4PackedBytes(dims) * 32
}

// SQ4LUTBytes returns the byte length of a per-dimension 16-entry uint8 lookup
// table for FastScanSQ4Block32.
func SQ4LUTBytes(dims int) int {
	if dims <= 0 {
		return 0
	}
	return dims * 16
}

// Float32ToSQ4 encodes src into symmetric per-vector 4-bit quantized codes in
// dst (low nibble = even dim 2*j, high nibble = odd dim 2*j+1) and returns the
// per-vector scale = maxAbs / 7.0. Zero maps exactly to code 7; unused high
// nibble for odd dims is zero-padded. Panics if len(dst) < SQ4PackedBytes(len(src)).
func Float32ToSQ4(dst []byte, src []float32) float32 {
	dims := len(src)
	packed := SQ4PackedBytes(dims)
	if len(dst) < packed {
		panic("vectorops: Float32ToSQ4 dst shorter than packed length")
	}
	if dims == 0 {
		return 0
	}
	dst = dst[:packed]

	var maxAbs float32
	for _, v := range src {
		av := math.Float32frombits(math.Float32bits(v) & 0x7fffffff)
		if av > maxAbs && !math.IsInf(float64(av), 0) {
			maxAbs = av
		}
	}
	if maxAbs == 0 {
		pairs := dims / 2
		for j := 0; j < pairs; j++ {
			dst[j] = SQ4ZeroCode | (SQ4ZeroCode << 4)
		}
		if dims&1 != 0 {
			dst[pairs] = SQ4ZeroCode
		}
		return 0
	}

	scale := float32(float64(maxAbs) / float64(SQ4MaxQuant))
	if scale == 0 {
		scale = maxAbs
	}
	invScale := 1.0 / float64(scale)

	quantize := func(v float32) byte {
		f := float64(v)
		if math.IsNaN(f) {
			return SQ4ZeroCode
		}
		q := int(math.Round(f * invScale))
		if q < -SQ4MaxQuant {
			q = -SQ4MaxQuant
		} else if q > SQ4MaxQuant {
			q = SQ4MaxQuant
		}
		return byte(q + SQ4MaxQuant)
	}

	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		lo := quantize(src[2*j])
		hi := quantize(src[2*j+1])
		dst[j] = lo | (hi << 4)
	}
	if dims&1 != 0 {
		dst[pairs] = quantize(src[dims-1])
	}
	return scale
}

// Float32ToSQ4Asymmetric encodes src into asymmetric per-vector 4-bit
// quantized codes in dst (low nibble = even dim 2*j, high nibble = odd dim
// 2*j+1) using all 16 levels [0..15] across [minVal, maxVal]:
//
//	x_i ≈ minVal + scale * code_i,   scale = (maxVal - minVal) / 15.0
//
// For constant vectors (maxVal == minVal, including all-zero vectors), scale is
// 0 and all codes are 0 so minVal + 0*0 == minVal is exact. Unused high nibble
// for odd dims is zero-padded. Panics if len(dst) < SQ4PackedBytes(len(src)).
func Float32ToSQ4Asymmetric(dst []byte, src []float32) (minVal, scale float32) {
	dims := len(src)
	packed := SQ4PackedBytes(dims)
	if len(dst) < packed {
		panic("vectorops: Float32ToSQ4Asymmetric dst shorter than packed length")
	}
	if dims == 0 {
		return 0, 0
	}
	dst = dst[:packed]

	foundFinite := false
	var minV, maxV float32
	for _, v := range src {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		if !foundFinite {
			minV, maxV = v, v
			foundFinite = true
			continue
		}
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	if !foundFinite {
		clear(dst)
		return 0, 0
	}
	if maxV <= minV {
		clear(dst)
		return minV, 0
	}

	span := float64(maxV) - float64(minV)
	scale = float32(span / float64(SQ4AsymmetricMaxCode))
	if scale == 0 {
		scale = float32(span)
	}
	if scale == 0 || math.IsInf(float64(scale), 0) || math.IsNaN(float64(scale)) {
		clear(dst)
		return minV, 0
	}
	invScale := 1.0 / float64(scale)
	min64 := float64(minV)

	quantize := func(v float32) byte {
		f := float64(v)
		if math.IsNaN(f) {
			return 0
		}
		q := int(math.Round((f - min64) * invScale))
		if q < 0 {
			q = 0
		} else if q > SQ4AsymmetricMaxCode {
			q = SQ4AsymmetricMaxCode
		}
		return byte(q)
	}

	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		lo := quantize(src[2*j])
		hi := quantize(src[2*j+1])
		dst[j] = lo | (hi << 4)
	}
	if dims&1 != 0 {
		dst[pairs] = quantize(src[dims-1])
	}
	return minV, scale
}

// SQ4AsymmetricToFloat32 reconstructs dst[:dims] from asymmetric SQ4 packed
// codes using dst[i] = minVal + scale * float32(nibble[i]). Panics if len(code)
// < SQ4PackedBytes(len(dst)).
func SQ4AsymmetricToFloat32(dst []float32, code []byte, minVal, scale float32) {
	dims := len(dst)
	if dims == 0 {
		return
	}
	packed := SQ4PackedBytes(dims)
	if len(code) < packed {
		panic("vectorops: SQ4AsymmetricToFloat32 code shorter than packed length")
	}
	code = code[:packed]
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		b := code[j]
		dst[2*j] = minVal + scale*float32(b&0x0f)
		dst[2*j+1] = minVal + scale*float32(b>>4)
	}
	if dims&1 != 0 {
		dst[dims-1] = minVal + scale*float32(code[pairs]&0x0f)
	}
}

// Float32ToSQ4AsymmetricRotated applies the orthogonal FWHT rotation plan to
// src and encodes the rotated vector into asymmetric SQ4 packed codes in dst.
// rotScratch and tmpScratch are optional scratch buffers of length >= len(src)
// to avoid allocations in hot loops.
func Float32ToSQ4AsymmetricRotated(dst []byte, src []float32, plan *FWHTRotationPlan, rotScratch, tmpScratch []float32) (minVal, scale float32) {
	if plan == nil {
		return Float32ToSQ4Asymmetric(dst, src)
	}
	dims := len(src)
	if dims != plan.Dimensions() {
		panic("vectorops: Float32ToSQ4AsymmetricRotated dimension mismatch")
	}
	if len(rotScratch) < dims {
		var stackBuf [fwhtStackScratchLimit]float32
		if dims <= fwhtStackScratchLimit {
			rotScratch = stackBuf[:dims]
		} else {
			rotScratch = make([]float32, dims)
		}
	} else {
		rotScratch = rotScratch[:dims]
	}
	plan.Rotate(rotScratch, src, tmpScratch)
	return Float32ToSQ4Asymmetric(dst, rotScratch)
}

// SQ4AsymmetricToFloat32Rotated reconstructs dst[:dims] from FWHT-rotated
// asymmetric SQ4 packed codes by dequantizing and applying the exact inverse
// orthogonal transform Q^T. tmpScratch is optional scratch of length >= dims.
func SQ4AsymmetricToFloat32Rotated(dst []float32, code []byte, minVal, scale float32, plan *FWHTRotationPlan, tmpScratch []float32) {
	SQ4AsymmetricToFloat32(dst, code, minVal, scale)
	if plan != nil {
		plan.InverseRotate(dst, dst, tmpScratch)
	}
}

// DotSQ4AsymmetricFloat32 computes the exact FP64 dot product
// sum_{i=0}^{dims-1} ((minVal + scale*float64(nibble[i])) * float64(query[i])).
// querySum must equal sum_{i=0}^{dims-1} float64(query[i]).
func DotSQ4AsymmetricFloat32(code []byte, dims int, minVal, scale float64, query []float32, querySum float64) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	if len(code) < packed || len(query) < dims {
		panic("vectorops: DotSQ4AsymmetricFloat32 input length mismatch")
	}
	// dotSQ4Float32 returns sum((nib - 7) * q) = sum(nib * q) - 7*querySum, so
	// sum((minVal + scale*nib) * q) = (minVal + 7*scale)*querySum + scale*dotSQ4Float32.
	return (minVal+7.0*scale)*querySum + scale*dotSQ4Float32(code[:packed], dims, query[:dims], querySum)
}

// DotSQ4Float32 computes the unscaled FP64 dot product
// sum_{i=0}^{dims-1} ((float64(nibble[i]) - 7.0) * float64(query[i])).
// Caller multiplies the result by the vector's SQ4 scale. querySum must equal
// sum_{i=0}^{dims-1} float64(query[i]).
func DotSQ4Float32(code []byte, dims int, query []float32, querySum float64) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	if len(code) < packed || len(query) < dims {
		panic("vectorops: DotSQ4Float32 input length mismatch")
	}
	return dotSQ4Float32(code[:packed], dims, query[:dims], querySum)
}

func dotSQ4Float32Scalar(code []byte, dims int, query []float32, querySum float64) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	code = code[:packed]
	query = query[:dims]

	var sum0, sum1, sum2, sum3 float64
	pairs := dims / 2
	j := 0
	for ; j+3 < pairs; j += 4 {
		b0 := code[j]
		b1 := code[j+1]
		b2 := code[j+2]
		b3 := code[j+3]
		i := j * 2
		sum0 += float64(b0&0x0f)*float64(query[i]) + float64(b0>>4)*float64(query[i+1])
		sum1 += float64(b1&0x0f)*float64(query[i+2]) + float64(b1>>4)*float64(query[i+3])
		sum2 += float64(b2&0x0f)*float64(query[i+4]) + float64(b2>>4)*float64(query[i+5])
		sum3 += float64(b3&0x0f)*float64(query[i+6]) + float64(b3>>4)*float64(query[i+7])
	}
	sum := (sum0 + sum1) + (sum2 + sum3)
	for ; j < pairs; j++ {
		b := code[j]
		i := j * 2
		sum += float64(b&0x0f)*float64(query[i]) + float64(b>>4)*float64(query[i+1])
	}
	if dims&1 != 0 {
		sum += float64(code[pairs]&0x0f) * float64(query[dims-1])
	}
	return sum - 7.0*querySum
}

// dotSQ4Float32TailScalar computes sum_{i=0}^{dims-1} ((float64(nibble[i]) - 7.0) * float64(query[i]))
// directly without requiring a precomputed querySum, used for <8-dim SIMD tails.
func dotSQ4Float32TailScalar(code []byte, dims int, query []float32) float64 {
	if dims <= 0 {
		return 0
	}
	var sum float64
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		b := code[j]
		i := j * 2
		sum += (float64(b&0x0f)-7.0)*float64(query[i]) + (float64(b>>4)-7.0)*float64(query[i+1])
	}
	if dims&1 != 0 {
		sum += (float64(code[pairs]&0x0f) - 7.0) * float64(query[dims-1])
	}
	return sum
}

// L2SquaredSQ4Float32 computes the exact FP64 squared L2 distance between the
// reconstructed SQ4 vector scale*(code[i]-7) and query[i].
func L2SquaredSQ4Float32(code []byte, dims int, scale float64, query []float32) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	if len(code) < packed || len(query) < dims {
		panic("vectorops: L2SquaredSQ4Float32 input length mismatch")
	}
	return l2SquaredSQ4Float32(code[:packed], dims, scale, query[:dims])
}

func l2SquaredSQ4Float32Scalar(code []byte, dims int, scale float64, query []float32) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	code = code[:packed]
	query = query[:dims]

	var sum0, sum1 float64
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		b := code[j]
		i := j * 2
		d0 := scale*(float64(b&0x0f)-7.0) - float64(query[i])
		d1 := scale*(float64(b>>4)-7.0) - float64(query[i+1])
		sum0 += d0 * d0
		sum1 += d1 * d1
	}
	sum := sum0 + sum1
	if dims&1 != 0 {
		d := scale*(float64(code[pairs]&0x0f)-7.0) - float64(query[dims-1])
		sum += d * d
	}
	return sum
}

// L2SquaredSQ4Float32Batch4 computes the exact FP64 squared L2 distances for 4
// SQ4 rows against a shared float32 query.
func L2SquaredSQ4Float32Batch4(c0, c1, c2, c3 []byte, dims int, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if dims <= 0 {
		return [4]float64{}
	}
	packed := SQ4PackedBytes(dims)
	if len(c0) < packed || len(c1) < packed || len(c2) < packed || len(c3) < packed || len(query) < dims {
		panic("vectorops: L2SquaredSQ4Float32Batch4 input length mismatch")
	}
	return l2SquaredSQ4Float32Batch4(c0[:packed], c1[:packed], c2[:packed], c3[:packed], dims, s0, s1, s2, s3, query[:dims])
}

func l2SquaredSQ4Float32Batch4Scalar(c0, c1, c2, c3 []byte, dims int, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if dims <= 0 {
		return [4]float64{}
	}
	packed := SQ4PackedBytes(dims)
	c0, c1, c2, c3 = c0[:packed], c1[:packed], c2[:packed], c3[:packed]
	query = query[:dims]

	var acc0, acc1, acc2, acc3 float64
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		i := j * 2
		q0 := float64(query[i])
		q1 := float64(query[i+1])

		b0 := c0[j]
		d00 := s0*(float64(b0&0x0f)-7.0) - q0
		d01 := s0*(float64(b0>>4)-7.0) - q1
		acc0 += d00*d00 + d01*d01

		b1 := c1[j]
		d10 := s1*(float64(b1&0x0f)-7.0) - q0
		d11 := s1*(float64(b1>>4)-7.0) - q1
		acc1 += d10*d10 + d11*d11

		b2 := c2[j]
		d20 := s2*(float64(b2&0x0f)-7.0) - q0
		d21 := s2*(float64(b2>>4)-7.0) - q1
		acc2 += d20*d20 + d21*d21

		b3 := c3[j]
		d30 := s3*(float64(b3&0x0f)-7.0) - q0
		d31 := s3*(float64(b3>>4)-7.0) - q1
		acc3 += d30*d30 + d31*d31
	}
	if dims&1 != 0 {
		q := float64(query[dims-1])
		d0 := s0*(float64(c0[pairs]&0x0f)-7.0) - q
		d1 := s1*(float64(c1[pairs]&0x0f)-7.0) - q
		d2 := s2*(float64(c2[pairs]&0x0f)-7.0) - q
		d3 := s3*(float64(c3[pairs]&0x0f)-7.0) - q
		acc0 += d0 * d0
		acc1 += d1 * d1
		acc2 += d2 * d2
		acc3 += d3 * d3
	}
	return [4]float64{acc0, acc1, acc2, acc3}
}

// L2SquaredSQ4AsymmetricFloat32 computes the exact FP64 squared L2 distance
// between the reconstructed asymmetric SQ4 vector (minVal + scale*code[i]) and
// query[i].
func L2SquaredSQ4AsymmetricFloat32(code []byte, dims int, minVal, scale float64, query []float32) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	if len(code) < packed || len(query) < dims {
		panic("vectorops: L2SquaredSQ4AsymmetricFloat32 input length mismatch")
	}
	return l2SquaredSQ4AsymmetricFloat32Scalar(code[:packed], dims, minVal, scale, query[:dims])
}

func l2SquaredSQ4AsymmetricFloat32Scalar(code []byte, dims int, minVal, scale float64, query []float32) float64 {
	if dims <= 0 {
		return 0
	}
	packed := SQ4PackedBytes(dims)
	code = code[:packed]
	query = query[:dims]

	var sum0, sum1 float64
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		b := code[j]
		i := j * 2
		d0 := (minVal + scale*float64(b&0x0f)) - float64(query[i])
		d1 := (minVal + scale*float64(b>>4)) - float64(query[i+1])
		sum0 += d0 * d0
		sum1 += d1 * d1
	}
	sum := sum0 + sum1
	if dims&1 != 0 {
		d := (minVal + scale*float64(code[pairs]&0x0f)) - float64(query[dims-1])
		sum += d * d
	}
	return sum
}

// L2SquaredSQ4AsymmetricFloat32Batch4 computes the exact FP64 squared L2
// distances for 4 asymmetric SQ4 rows against a shared float32 query.
func L2SquaredSQ4AsymmetricFloat32Batch4(c0, c1, c2, c3 []byte, dims int, m0, m1, m2, m3, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if dims <= 0 {
		return [4]float64{}
	}
	packed := SQ4PackedBytes(dims)
	if len(c0) < packed || len(c1) < packed || len(c2) < packed || len(c3) < packed || len(query) < dims {
		panic("vectorops: L2SquaredSQ4AsymmetricFloat32Batch4 input length mismatch")
	}
	return l2SquaredSQ4AsymmetricFloat32Batch4Scalar(c0[:packed], c1[:packed], c2[:packed], c3[:packed], dims, m0, m1, m2, m3, s0, s1, s2, s3, query[:dims])
}

func l2SquaredSQ4AsymmetricFloat32Batch4Scalar(c0, c1, c2, c3 []byte, dims int, m0, m1, m2, m3, s0, s1, s2, s3 float64, query []float32) [4]float64 {
	if dims <= 0 {
		return [4]float64{}
	}
	packed := SQ4PackedBytes(dims)
	c0, c1, c2, c3 = c0[:packed], c1[:packed], c2[:packed], c3[:packed]
	query = query[:dims]

	var acc0, acc1, acc2, acc3 float64
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		i := j * 2
		q0 := float64(query[i])
		q1 := float64(query[i+1])

		b0 := c0[j]
		d00 := (m0 + s0*float64(b0&0x0f)) - q0
		d01 := (m0 + s0*float64(b0>>4)) - q1
		acc0 += d00*d00 + d01*d01

		b1 := c1[j]
		d10 := (m1 + s1*float64(b1&0x0f)) - q0
		d11 := (m1 + s1*float64(b1>>4)) - q1
		acc1 += d10*d10 + d11*d11

		b2 := c2[j]
		d20 := (m2 + s2*float64(b2&0x0f)) - q0
		d21 := (m2 + s2*float64(b2>>4)) - q1
		acc2 += d20*d20 + d21*d21

		b3 := c3[j]
		d30 := (m3 + s3*float64(b3&0x0f)) - q0
		d31 := (m3 + s3*float64(b3>>4)) - q1
		acc3 += d30*d30 + d31*d31
	}
	if dims&1 != 0 {
		q := float64(query[dims-1])
		d0 := (m0 + s0*float64(c0[pairs]&0x0f)) - q
		d1 := (m1 + s1*float64(c1[pairs]&0x0f)) - q
		d2 := (m2 + s2*float64(c2[pairs]&0x0f)) - q
		d3 := (m3 + s3*float64(c3[pairs]&0x0f)) - q
		acc0 += d0 * d0
		acc1 += d1 * d1
		acc2 += d2 * d2
		acc3 += d3 * d3
	}
	return [4]float64{acc0, acc1, acc2, acc3}
}

// DotSQ4Float32Batch4 computes raw unscaled FP64 dot products
// sum_{i=0}^{dims-1} ((float64(nibble[i]) - 7.0) * float64(query[i]))
// for 4 SQ4 rows against a shared float32 query.
func DotSQ4Float32Batch4(c0, c1, c2, c3 []byte, dims int, query []float32) [4]float64 {
	if dims <= 0 {
		return [4]float64{}
	}
	packed := SQ4PackedBytes(dims)
	if len(c0) < packed || len(c1) < packed || len(c2) < packed || len(c3) < packed || len(query) < dims {
		panic("vectorops: DotSQ4Float32Batch4 input length mismatch")
	}
	return dotSQ4Float32Batch4(c0[:packed], c1[:packed], c2[:packed], c3[:packed], dims, query[:dims])
}

func dotSQ4Float32Batch4Scalar(c0, c1, c2, c3 []byte, dims int, query []float32) [4]float64 {
	if dims <= 0 {
		return [4]float64{}
	}
	packed := SQ4PackedBytes(dims)
	c0, c1, c2, c3 = c0[:packed], c1[:packed], c2[:packed], c3[:packed]
	query = query[:dims]

	var sum0, sum1, sum2, sum3, qSum float64
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		i := j * 2
		q0 := float64(query[i])
		q1 := float64(query[i+1])
		qSum += q0 + q1

		b0 := c0[j]
		sum0 += float64(b0&0x0f)*q0 + float64(b0>>4)*q1
		b1 := c1[j]
		sum1 += float64(b1&0x0f)*q0 + float64(b1>>4)*q1
		b2 := c2[j]
		sum2 += float64(b2&0x0f)*q0 + float64(b2>>4)*q1
		b3 := c3[j]
		sum3 += float64(b3&0x0f)*q0 + float64(b3>>4)*q1
	}
	if dims&1 != 0 {
		q := float64(query[dims-1])
		qSum += q
		sum0 += float64(c0[pairs]&0x0f) * q
		sum1 += float64(c1[pairs]&0x0f) * q
		sum2 += float64(c2[pairs]&0x0f) * q
		sum3 += float64(c3[pairs]&0x0f) * q
	}
	bias := 7.0 * qSum
	return [4]float64{sum0 - bias, sum1 - bias, sum2 - bias, sum3 - bias}
}

// PackSQ4FastScanBlock32 packs up to 32 SQ4 vectors into a transposed 32-vector
// FastScan block of SQ4FastScanBlock32Bytes(dims) bytes. Each 32-byte slice
// dst[j*32 : j*32+32] holds byte j of vectors 0..31 (low nibble = dim 2*j,
// high nibble = dim 2*j+1). Unused vector slots [len(codes)..31] are zeroed.
func PackSQ4FastScanBlock32(dst []byte, codes [][]byte, dims int) {
	if len(codes) > 32 {
		panic("vectorops: PackSQ4FastScanBlock32 accepts at most 32 vectors")
	}
	packed := SQ4PackedBytes(dims)
	need := packed * 32
	if len(dst) < need {
		panic("vectorops: PackSQ4FastScanBlock32 dst too small")
	}
	if packed == 0 {
		return
	}
	for v, c := range codes {
		if len(c) < packed {
			panic("vectorops: PackSQ4FastScanBlock32 code vector too short")
		}
		_ = v
	}
	dst = dst[:need]
	nVec := len(codes)
	for j := 0; j < packed; j++ {
		row := dst[j*32 : j*32+32]
		for v := 0; v < nVec; v++ {
			row[v] = codes[v][j]
		}
		for v := nVec; v < 32; v++ {
			row[v] = 0
		}
	}
}

// QuantizeQueryLUTSQ4 builds per-dimension 16-byte uint8 lookup tables in lut
// (length >= len(query)*16) for FastScanSQ4Block32. For each dimension d and
// SQ4 code c in [0..14], lut[d*16+c] stores the quantized uint8 of
// ((c - 7)*query[d] + 7*|query[d]|) / lutScale, scaled so that the maximum
// possible sum across all dims fits in uint16 (<= 65535) without overflow.
// Reconstructed unscaled dot product for vector v is:
//
//	float64(out[v])*lutScale + lutBias
func QuantizeQueryLUTSQ4(lut []byte, query []float32) (lutScale float64, lutBias float64) {
	dims := len(query)
	need := SQ4LUTBytes(dims)
	if len(lut) < need {
		panic("vectorops: QuantizeQueryLUTSQ4 lut too small")
	}
	if dims == 0 {
		return 0, 0
	}
	lut = lut[:need]

	var maxAbs float64
	var l1 float64
	for _, q := range query {
		aq := math.Abs(float64(q))
		if aq > maxAbs {
			maxAbs = aq
		}
		l1 += aq
	}
	if l1 == 0 || math.IsNaN(l1) || math.IsInf(l1, 0) {
		clear(lut)
		return 0, 0
	}

	// Each dim d has shifted range [0, 14*|query[d]|].
	// Enforce both per-entry <= 255 and sum_d max_entry(d) <= 65535.
	scaleByte := (14.0 * maxAbs) / 255.0
	// Reserve headroom for rounding (+0.5 per dim) so sum_d round(...) <= 65535.
	sumBudget := 65535.0 - float64(dims)*0.5
	if sumBudget < 32768.0 {
		sumBudget = 32768.0
	}
	scaleSum := (14.0 * l1) / sumBudget
	lutScale = scaleByte
	if scaleSum > lutScale {
		lutScale = scaleSum
	}
	invScale := 1.0 / lutScale
	lutBias = -7.0 * l1

	fill := func(useFloor bool) uint32 {
		var maxSum uint32
		for d, qf := range query {
			q := float64(qf)
			minVal := -7.0 * math.Abs(q)
			base := d * 16
			var dimMax uint32
			for c := 0; c <= 14; c++ {
				shifted := (float64(c)-7.0)*q - minVal
				var v int
				if useFloor {
					v = int(math.Floor(shifted * invScale))
				} else {
					v = int(math.Round(shifted * invScale))
				}
				if v < 0 {
					v = 0
				} else if v > 255 {
					v = 255
				}
				lut[base+c] = byte(v)
				if uint32(v) > dimMax {
					dimMax = uint32(v)
				}
			}
			lut[base+15] = 0
			maxSum += dimMax
		}
		return maxSum
	}

	if fill(false) > 65535 {
		// Guaranteed non-overflow fallback for extreme high-dimensional queries.
		lutScale = (14.0 * l1) / 65535.0
		if scaleByte > lutScale {
			lutScale = scaleByte
		}
		invScale = 1.0 / lutScale
		fill(true)
	}
	return lutScale, lutBias
}

// FastScanSQ4Block32 scores 32 transposed SQ4 vectors simultaneously against
// a quantized 16-byte-per-dimension lookup table lut, writing the 32 uint16
// accumulated sums into out. Uses AVX2 VPSHUFB on amd64, NEON TBL on arm64,
// and a bit-exact scalar fallback elsewhere.
func FastScanSQ4Block32(block []byte, lut []byte, dims int, out *[32]uint16) {
	if out == nil {
		panic("vectorops: FastScanSQ4Block32 nil out")
	}
	if dims <= 0 {
		*out = [32]uint16{}
		return
	}
	if len(block) < SQ4FastScanBlock32Bytes(dims) || len(lut) < SQ4LUTBytes(dims) {
		panic("vectorops: FastScanSQ4Block32 input too short")
	}
	fastScanSQ4Block32(block, lut, dims, out)
}

func fastScanSQ4Block32Scalar(block []byte, lut []byte, dims int, out *[32]uint16) {
	*out = [32]uint16{}
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		row := block[j*32 : j*32+32]
		lut0 := lut[(2*j)*16 : (2*j)*16+16]
		lut1 := lut[(2*j+1)*16 : (2*j+1)*16+16]
		for v := 0; v < 32; v++ {
			b := row[v]
			out[v] += uint16(lut0[b&0x0f]) + uint16(lut1[b>>4])
		}
	}
	if dims&1 != 0 {
		row := block[pairs*32 : pairs*32+32]
		lutLast := lut[(dims-1)*16 : (dims-1)*16+16]
		for v := 0; v < 32; v++ {
			out[v] += uint16(lutLast[row[v]&0x0f])
		}
	}
}
