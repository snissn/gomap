package vectorops

import "math"

// sq4Int8QueryMaxSIMDDims bounds SIMD int32 accumulation so that
// dims * max(|nibble * q|) = dims * 15 * 128 = dims * 1920 <= 2,013,265,920 < 2^31-1,
// guaranteeing zero int32 overflow across all lanes and final horizontal reduction.
const sq4Int8QueryMaxSIMDDims = 1 << 20

// QuantizeSQ4Int8Query quantizes a float32 query vector into symmetric int8
// values in [-127, 127] for fast unsigned-nibble × signed-int8 SQ4 dot products.
//
// For packed SQ4 codes c[i] in [0..14] representing (c[i] - 7) * vScale:
//
//	dot(v, q) ≈ vScale * qScale * (DotSQ4Int8Query(packed, dst, dims) - 7*qSum)
//
// Returns (0, 0) and zeros dst[:len(q)] if q is empty or all-zero.
// Panics if len(dst) < len(q).
func QuantizeSQ4Int8Query(dst []int8, q []float32) (qScale float64, qSum int64) {
	dims := len(q)
	if len(dst) < dims {
		panic("vectorops: QuantizeSQ4Int8Query dst shorter than query")
	}
	if dims == 0 {
		return 0, 0
	}
	dst = dst[:dims]

	var maxAbs float64
	for _, v := range q {
		f := math.Abs(float64(v))
		if f > maxAbs && !math.IsInf(f, 0) {
			maxAbs = f
		}
	}
	if maxAbs == 0 {
		clear(dst)
		return 0, 0
	}

	qScale = maxAbs / 127.0
	inv := 127.0 / maxAbs
	for i, v := range q {
		f := float64(v)
		if math.IsNaN(f) {
			dst[i] = 0
			continue
		}
		qv := int(math.Round(f * inv))
		if qv < -127 {
			qv = -127
		} else if qv > 127 {
			qv = 127
		}
		dst[i] = int8(qv)
		qSum += int64(qv)
	}
	return qScale, qSum
}

// DotSQ4Int8Query computes the exact raw unsigned-nibble × signed-int8 dot
// product sum_{i=0}^{dims-1} int64(nibble[i]) * int64(q[i]), where
// nibble[2*j] = packed[j]&0x0f and nibble[2*j+1] = packed[j]>>4.
//
// Callers reconstruct the centered SQ4 dot product as:
//
//	vScale * qScale * float64(DotSQ4Int8Query(packed, q, dims) - 7*qSum)
func DotSQ4Int8Query(packed []byte, q []int8, dims int) int64 {
	if dims <= 0 {
		return 0
	}
	packedLen := SQ4PackedBytes(dims)
	if len(packed) < packedLen || len(q) < dims {
		panic("vectorops: DotSQ4Int8Query input length mismatch")
	}
	return dotSQ4Int8Query(packed[:packedLen], q[:dims], dims)
}

func dotSQ4Int8QueryScalar(packed []byte, q []int8, dims int) int64 {
	if dims <= 0 {
		return 0
	}
	packedLen := SQ4PackedBytes(dims)
	packed = packed[:packedLen]
	q = q[:dims]

	var sum0, sum1, sum2, sum3 int64
	pairs := dims / 2
	j := 0
	for ; j+3 < pairs; j += 4 {
		b0 := packed[j]
		b1 := packed[j+1]
		b2 := packed[j+2]
		b3 := packed[j+3]
		i := j * 2
		sum0 += int64(b0&0x0f)*int64(q[i]) + int64(b0>>4)*int64(q[i+1])
		sum1 += int64(b1&0x0f)*int64(q[i+2]) + int64(b1>>4)*int64(q[i+3])
		sum2 += int64(b2&0x0f)*int64(q[i+4]) + int64(b2>>4)*int64(q[i+5])
		sum3 += int64(b3&0x0f)*int64(q[i+6]) + int64(b3>>4)*int64(q[i+7])
	}
	sum := (sum0 + sum1) + (sum2 + sum3)
	for ; j < pairs; j++ {
		b := packed[j]
		i := j * 2
		sum += int64(b&0x0f)*int64(q[i]) + int64(b>>4)*int64(q[i+1])
	}
	if dims&1 != 0 {
		sum += int64(packed[pairs]&0x0f) * int64(q[dims-1])
	}
	return sum
}

// DotSQ4Int8QueryBatch4 computes raw unsigned-nibble × signed-int8 dot products
// for 4 packed SQ4 rows against a shared quantized int8 query.
func DotSQ4Int8QueryBatch4(p0, p1, p2, p3 []byte, q []int8, dims int) [4]int64 {
	if dims <= 0 {
		return [4]int64{}
	}
	packedLen := SQ4PackedBytes(dims)
	if len(p0) < packedLen || len(p1) < packedLen || len(p2) < packedLen || len(p3) < packedLen || len(q) < dims {
		panic("vectorops: DotSQ4Int8QueryBatch4 input length mismatch")
	}
	return dotSQ4Int8QueryBatch4(p0[:packedLen], p1[:packedLen], p2[:packedLen], p3[:packedLen], q[:dims], dims)
}

func dotSQ4Int8QueryBatch4Scalar(p0, p1, p2, p3 []byte, q []int8, dims int) [4]int64 {
	if dims <= 0 {
		return [4]int64{}
	}
	packedLen := SQ4PackedBytes(dims)
	p0, p1, p2, p3 = p0[:packedLen], p1[:packedLen], p2[:packedLen], p3[:packedLen]
	q = q[:dims]

	var sum0, sum1, sum2, sum3 int64
	pairs := dims / 2
	for j := 0; j < pairs; j++ {
		i := j * 2
		q0 := int64(q[i])
		q1 := int64(q[i+1])

		b0 := p0[j]
		sum0 += int64(b0&0x0f)*q0 + int64(b0>>4)*q1
		b1 := p1[j]
		sum1 += int64(b1&0x0f)*q0 + int64(b1>>4)*q1
		b2 := p2[j]
		sum2 += int64(b2&0x0f)*q0 + int64(b2>>4)*q1
		b3 := p3[j]
		sum3 += int64(b3&0x0f)*q0 + int64(b3>>4)*q1
	}
	if dims&1 != 0 {
		qv := int64(q[dims-1])
		sum0 += int64(p0[pairs]&0x0f) * qv
		sum1 += int64(p1[pairs]&0x0f) * qv
		sum2 += int64(p2[pairs]&0x0f) * qv
		sum3 += int64(p3[pairs]&0x0f) * qv
	}
	return [4]int64{sum0, sum1, sum2, sum3}
}
