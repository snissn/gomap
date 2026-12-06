package pco

import "math"

const (
	signBit32 = uint32(1) << 31
	signBit64 = uint64(1) << 63
)

// Order-preserving bijections between Go numeric types and unsigned latents.
// Float bijections preserve exact IEEE-754 bit patterns including -0.0, +0.0,
// infinities, and all quiet/signaling NaN payloads.

func int32ToLatent(v int32) uint32 {
	return uint32(v) ^ signBit32
}

func latentToInt32(u uint32) int32 {
	return int32(u ^ signBit32)
}

func int64ToLatent(v int64) uint64 {
	return uint64(v) ^ signBit64
}

func latentToInt64(u uint64) int64 {
	return int64(u ^ signBit64)
}

func float32ToLatent(v float32) uint32 {
	bits := math.Float32bits(v)
	mask := uint32(int32(bits)>>31) | signBit32
	return bits ^ mask
}

func latentToFloat32(u uint32) float32 {
	mask := (^uint32(int32(u) >> 31)) | signBit32
	return math.Float32frombits(u ^ mask)
}

func float64ToLatent(v float64) uint64 {
	bits := math.Float64bits(v)
	mask := uint64(int64(bits)>>63) | signBit64
	return bits ^ mask
}

func latentToFloat64(u uint64) float64 {
	mask := (^uint64(int64(u) >> 63)) | signBit64
	return math.Float64frombits(u ^ mask)
}

func int64sToLatents(dst []uint64, src []int64) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, v := range src {
		dst[i] = uint64(v) ^ signBit64
	}
}

func latentsToInt64s(dst []int64, src []uint64) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, u := range src {
		dst[i] = int64(u ^ signBit64)
	}
}

func float64sToLatents(dst []uint64, src []float64) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, v := range src {
		bits := math.Float64bits(v)
		mask := uint64(int64(bits)>>63) | signBit64
		dst[i] = bits ^ mask
	}
}

func latentsToFloat64s(dst []float64, src []uint64) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, u := range src {
		mask := (^uint64(int64(u) >> 63)) | signBit64
		dst[i] = math.Float64frombits(u ^ mask)
	}
}

func int32sToLatents(dst []uint32, src []int32) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, v := range src {
		dst[i] = uint32(v) ^ signBit32
	}
}

func latentsToInt32s(dst []int32, src []uint32) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, u := range src {
		dst[i] = int32(u ^ signBit32)
	}
}

func float32sToLatents(dst []uint32, src []float32) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, v := range src {
		bits := math.Float32bits(v)
		mask := uint32(int32(bits)>>31) | signBit32
		dst[i] = bits ^ mask
	}
}

func latentsToFloat32s(dst []float32, src []uint32) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	for i, u := range src {
		mask := (^uint32(int32(u) >> 31)) | signBit32
		dst[i] = math.Float32frombits(u ^ mask)
	}
}
