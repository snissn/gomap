package pco

import (
	"math"
	"math/bits"
)

// Mode identifies how numeric values are split into 1 or 2 unsigned latent streams.
type Mode uint8

const (
	ModeClassic    Mode = 0
	ModeIntMult    Mode = 1
	ModeFloatMult  Mode = 2
	ModeFloatQuant Mode = 3
)

// fastDiv64 implements Granlund–Montgomery unsigned 64-bit division by a
// runtime-constant divisor d > 1 without hardware DIV instructions.
type fastDiv64 struct {
	d     uint64
	mul   uint64
	shift uint8
	isPow bool
}

func newFastDiv64(d uint64) fastDiv64 {
	if d <= 1 {
		return fastDiv64{d: 1, isPow: true, shift: 0}
	}
	if d&(d-1) == 0 {
		return fastDiv64{
			d:     d,
			shift: uint8(bits.TrailingZeros64(d)),
			isPow: true,
		}
	}
	l := uint8(bits.Len64(d - 1)) // 2 <= l <= 64, 2^(l-1) < d < 2^l
	var hi uint64
	if l == 64 {
		hi = -d // 2^64 - d < d
	} else {
		hi = (uint64(1) << l) - d
	}
	q, _ := bits.Div64(hi, 0, d)
	return fastDiv64{
		d:     d,
		mul:   q + 1,
		shift: l - 1,
	}
}

func (fd fastDiv64) divMod(x uint64) (q, r uint64) {
	if fd.isPow {
		q = x >> fd.shift
		r = x & (fd.d - 1)
		return q, r
	}
	t1, _ := bits.Mul64(fd.mul, x)
	q = (t1 + ((x - t1) >> 1)) >> fd.shift
	r = x - q*fd.d
	return q, r
}

// fastDiv32 implements Granlund–Montgomery unsigned 32-bit division by a
// runtime-constant divisor d > 1 without hardware DIV instructions.
type fastDiv32 struct {
	d     uint32
	mul   uint32
	shift uint8
	isPow bool
}

func newFastDiv32(d uint32) fastDiv32 {
	if d <= 1 {
		return fastDiv32{d: 1, isPow: true, shift: 0}
	}
	if d&(d-1) == 0 {
		return fastDiv32{
			d:     d,
			shift: uint8(bits.TrailingZeros32(d)),
			isPow: true,
		}
	}
	l := uint8(bits.Len32(d - 1)) // 2 <= l <= 32
	var hi uint64
	if l == 32 {
		hi = (uint64(1) << 32) - uint64(d)
	} else {
		hi = (uint64(1) << l) - uint64(d)
	}
	q := (hi << 32) / uint64(d)
	return fastDiv32{
		d:     d,
		mul:   uint32(q + 1),
		shift: l - 1,
	}
}

func (fd fastDiv32) divMod(x uint32) (q, r uint32) {
	if fd.isPow {
		q = x >> fd.shift
		r = x & (fd.d - 1)
		return q, r
	}
	t1 := uint32((uint64(fd.mul) * uint64(x)) >> 32)
	q = (t1 + ((x - t1) >> 1)) >> fd.shift
	r = x - q*fd.d
	return q, r
}

func gcd64(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// detectIntMultBase64 inspects a sample of unsigned 64-bit latents and returns
// a candidate IntMult base > 1 if dividing by base saves significant bits.
func detectIntMultBase64(latents []uint64) uint64 {
	n := len(latents)
	if n < 16 {
		return 0
	}
	const maxSample = 256
	step := 1
	if n > maxSample {
		step = n / maxSample
	}
	var sample [maxSample]uint64
	sn := 0
	for i := 0; i < n && sn < maxSample; i += step {
		sample[sn] = latents[i]
		sn++
	}
	// Check exact GCD of differences from sample[0].
	ref := sample[0]
	var g uint64
	for i := 1; i < sn; i++ {
		var diff uint64
		if sample[i] >= ref {
			diff = sample[i] - ref
		} else {
			diff = ref - sample[i]
		}
		if diff == 0 {
			continue
		}
		if g == 0 {
			g = diff
		} else {
			g = gcd64(g, diff)
		}
		if g == 1 {
			break
		}
	}
	if g > 1 && g < (uint64(1)<<62) {
		return g
	}
	// Check common decimal/time bases where >= 90% of samples share one remainder.
	candidates := [...]uint64{1_000_000_000, 1_000_000, 86400, 3600, 1000, 100, 60, 10}
	for _, base := range candidates {
		fd := newFastDiv64(base)
		// Find mode remainder via Boyer-Moore majority vote.
		var maj uint64
		votes := 0
		for i := 0; i < sn; i++ {
			_, r := fd.divMod(sample[i])
			if votes == 0 {
				maj = r
				votes = 1
			} else if r == maj {
				votes++
			} else {
				votes--
			}
		}
		matches := 0
		for i := 0; i < sn; i++ {
			_, r := fd.divMod(sample[i])
			if r == maj {
				matches++
			}
		}
		if matches*10 >= sn*9 {
			return base
		}
	}
	return 0
}

func detectIntMultBase32(latents []uint32) uint32 {
	n := len(latents)
	if n < 16 {
		return 0
	}
	const maxSample = 256
	step := 1
	if n > maxSample {
		step = n / maxSample
	}
	var sample [maxSample]uint32
	sn := 0
	for i := 0; i < n && sn < maxSample; i += step {
		sample[sn] = latents[i]
		sn++
	}
	ref := sample[0]
	var g uint64
	for i := 1; i < sn; i++ {
		var diff uint32
		if sample[i] >= ref {
			diff = sample[i] - ref
		} else {
			diff = ref - sample[i]
		}
		if diff == 0 {
			continue
		}
		if g == 0 {
			g = uint64(diff)
		} else {
			g = gcd64(g, uint64(diff))
		}
		if g == 1 {
			break
		}
	}
	if g > 1 && g < (uint64(1)<<31) {
		return uint32(g)
	}
	candidates := [...]uint32{1_000_000, 86400, 3600, 1000, 100, 60, 10}
	for _, base := range candidates {
		fd := newFastDiv32(base)
		var maj uint32
		votes := 0
		for i := 0; i < sn; i++ {
			_, r := fd.divMod(sample[i])
			if votes == 0 {
				maj = r
				votes = 1
			} else if r == maj {
				votes++
			} else {
				votes--
			}
		}
		matches := 0
		for i := 0; i < sn; i++ {
			_, r := fd.divMod(sample[i])
			if r == maj {
				matches++
			}
		}
		if matches*10 >= sn*9 {
			return base
		}
	}
	return 0
}

func splitIntMult64(primary, secondary, src []uint64, base uint64) {
	if len(src) == 0 {
		return
	}
	fd := newFastDiv64(base)
	_ = primary[len(src)-1]
	_ = secondary[len(src)-1]
	for i, x := range src {
		q, r := fd.divMod(x)
		primary[i] = q
		secondary[i] = r
	}
}

func joinIntMult64(dst, primary, secondary []uint64, base uint64) {
	if len(dst) == 0 {
		return
	}
	_ = primary[len(dst)-1]
	_ = secondary[len(dst)-1]
	for i := range dst {
		dst[i] = primary[i]*base + secondary[i]
	}
}

func splitIntMult32(primary, secondary, src []uint32, base uint32) {
	if len(src) == 0 {
		return
	}
	fd := newFastDiv32(base)
	_ = primary[len(src)-1]
	_ = secondary[len(src)-1]
	for i, x := range src {
		q, r := fd.divMod(x)
		primary[i] = q
		secondary[i] = r
	}
}

func joinIntMult32(dst, primary, secondary []uint32, base uint32) {
	if len(dst) == 0 {
		return
	}
	_ = primary[len(dst)-1]
	_ = secondary[len(dst)-1]
	for i := range dst {
		dst[i] = primary[i]*base + secondary[i]
	}
}

// FloatQuant detection & split/join.
// Detects common trailing zero mantissa bits (e.g. k=29 for float64 widened from float32).
func detectFloatQuant64(values []float64) uint8 {
	n := len(values)
	if n < 16 {
		return 0
	}
	const maxSample = 256
	step := 1
	if n > maxSample {
		step = n / maxSample
	}
	var sampleBits [maxSample]uint64
	sn := 0
	nonZero := 0
	for i := 0; i < n && sn < maxSample; i += step {
		v := values[i]
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		b := math.Float64bits(v)
		sampleBits[sn] = b
		sn++
		if (b &^ signBit64) != 0 {
			nonZero++
		}
	}
	if nonZero < 8 {
		return 0
	}
	// Check from largest useful quantization shift down (preferring >= 8 bits saved).
	// Common case: k=29 (float32 widened to float64).
	var tzCounts [53]int
	for i := 0; i < sn; i++ {
		b := sampleBits[i]
		if (b &^ signBit64) == 0 {
			tzCounts[52]++
			continue
		}
		tz := bits.TrailingZeros64(b)
		if tz > 52 {
			tz = 52
		}
		tzCounts[tz]++
	}
	// Suffix sum: count of samples with at least k trailing zeros.
	cum := 0
	for k := 52; k >= 8; k-- {
		cum += tzCounts[k]
		if cum*100 >= sn*95 {
			return uint8(k)
		}
	}
	return 0
}

func detectFloatQuant32(values []float32) uint8 {
	n := len(values)
	if n < 16 {
		return 0
	}
	const maxSample = 256
	step := 1
	if n > maxSample {
		step = n / maxSample
	}
	var sampleBits [maxSample]uint32
	sn := 0
	nonZero := 0
	for i := 0; i < n && sn < maxSample; i += step {
		v := values[i]
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			continue
		}
		b := math.Float32bits(v)
		sampleBits[sn] = b
		sn++
		if (b &^ signBit32) != 0 {
			nonZero++
		}
	}
	if nonZero < 8 {
		return 0
	}
	var tzCounts [24]int
	for i := 0; i < sn; i++ {
		b := sampleBits[i]
		if (b &^ signBit32) == 0 {
			tzCounts[23]++
			continue
		}
		tz := bits.TrailingZeros32(b)
		if tz > 23 {
			tz = 23
		}
		tzCounts[tz]++
	}
	cum := 0
	for k := 23; k >= 6; k-- {
		cum += tzCounts[k]
		if cum*100 >= sn*95 {
			return uint8(k)
		}
	}
	return 0
}

func splitFloatQuant64(primary, secondary []uint64, values []float64, k uint8) {
	if len(values) == 0 {
		return
	}
	mask := (uint64(1) << k) - 1
	_ = primary[len(values)-1]
	_ = secondary[len(values)-1]
	for i, v := range values {
		u := float64ToLatent(v)
		isNeg := ^uint64(int64(u) >> 63)
		primary[i] = u >> k
		secondary[i] = (u ^ isNeg) & mask
	}
}

func joinFloatQuant64(dst []float64, primary, secondary []uint64, k uint8) {
	if len(dst) == 0 {
		return
	}
	mask := (uint64(1) << k) - 1
	_ = primary[len(dst)-1]
	_ = secondary[len(dst)-1]
	for i := range dst {
		hi := primary[i] << k
		isNeg := ^uint64(int64(hi) >> 63)
		u := hi | ((secondary[i] ^ isNeg) & mask)
		dst[i] = latentToFloat64(u)
	}
}

func splitFloatQuant32(primary, secondary []uint32, values []float32, k uint8) {
	if len(values) == 0 {
		return
	}
	mask := (uint32(1) << k) - 1
	_ = primary[len(values)-1]
	_ = secondary[len(values)-1]
	for i, v := range values {
		u := float32ToLatent(v)
		isNeg := ^uint32(int32(u) >> 31)
		primary[i] = u >> k
		secondary[i] = (u ^ isNeg) & mask
	}
}

func joinFloatQuant32(dst []float32, primary, secondary []uint32, k uint8) {
	if len(dst) == 0 {
		return
	}
	mask := (uint32(1) << k) - 1
	_ = primary[len(dst)-1]
	_ = secondary[len(dst)-1]
	for i := range dst {
		hi := primary[i] << k
		isNeg := ^uint32(int32(hi) >> 31)
		u := hi | ((secondary[i] ^ isNeg) & mask)
		dst[i] = latentToFloat32(u)
	}
}

// FloatMult detection & split/join (prices/metrics like 0.01, 0.001, 1.0, etc.).
const (
	maxFloatMult64 = float64(1 << 50)
	maxFloatMult32 = float32(1 << 22)
)

var floatMultCandidates64 = [...]float64{
	1.0,
	0.5,
	0.25,
	0.1,
	0.05,
	0.01,
	0.001,
	0.0001,
	1e-5,
	1e-6,
}

var floatMultCandidates32 = [...]float32{
	1.0,
	0.5,
	0.25,
	0.1,
	0.05,
	0.01,
	0.001,
	0.0001,
}

func detectFloatMult64(values []float64) float64 {
	n := len(values)
	if n < 16 {
		return 0
	}
	const maxSample = 256
	step := 1
	if n > maxSample {
		step = n / maxSample
	}
	var sample [maxSample]float64
	sn := 0
	for i := 0; i < n && sn < maxSample; i += step {
		v := values[i]
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			sample[sn] = v
			sn++
		}
	}
	if sn < 16 {
		return 0
	}
	for _, base := range floatMultCandidates64 {
		inv := 1.0 / base
		exact := 0
		distinct := false
		var firstMult int64
		for i := 0; i < sn; i++ {
			v := sample[i]
			scaled := v * inv
			if math.Abs(scaled) > maxFloatMult64 {
				continue
			}
			m := int64(math.Round(scaled))
			if i == 0 {
				firstMult = m
			} else if m != firstMult {
				distinct = true
			}
			approx := float64(m) * base
			diff := int64(float64ToLatent(v) - float64ToLatent(approx))
			if diff >= -2 && diff <= 2 {
				exact++
			}
		}
		if distinct && exact*100 >= sn*90 {
			return base
		}
	}
	return 0
}

func detectFloatMult32(values []float32) float32 {
	n := len(values)
	if n < 16 {
		return 0
	}
	const maxSample = 256
	step := 1
	if n > maxSample {
		step = n / maxSample
	}
	var sample [maxSample]float32
	sn := 0
	for i := 0; i < n && sn < maxSample; i += step {
		v := values[i]
		if !math.IsNaN(float64(v)) && !math.IsInf(float64(v), 0) {
			sample[sn] = v
			sn++
		}
	}
	if sn < 16 {
		return 0
	}
	for _, base := range floatMultCandidates32 {
		inv := float64(1.0) / float64(base)
		exact := 0
		distinct := false
		var firstMult int32
		for i := 0; i < sn; i++ {
			v := sample[i]
			scaled := float64(v) * inv
			if math.Abs(scaled) > float64(maxFloatMult32) {
				continue
			}
			m := int32(math.Round(scaled))
			if i == 0 {
				firstMult = m
			} else if m != firstMult {
				distinct = true
			}
			approx := float32(m) * base
			diff := int32(float32ToLatent(v) - float32ToLatent(approx))
			if diff >= -2 && diff <= 2 {
				exact++
			}
		}
		if distinct && exact*100 >= sn*90 {
			return base
		}
	}
	return 0
}

func splitFloatMult64(primary, secondary []uint64, values []float64, base float64) {
	if len(values) == 0 {
		return
	}
	inv := 1.0 / base
	zeroLatent := float64ToLatent(0.0)
	_ = primary[len(values)-1]
	_ = secondary[len(values)-1]
	for i, v := range values {
		u := float64ToLatent(v)
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			scaled := v * inv
			if math.Abs(scaled) <= maxFloatMult64 {
				m := int64(math.Round(scaled))
				approx := float64(m) * base
				adj := int64(u - float64ToLatent(approx))
				primary[i] = int64ToLatent(m)
				secondary[i] = int64ToLatent(adj)
				continue
			}
		}
		primary[i] = int64ToLatent(0)
		secondary[i] = int64ToLatent(int64(u - zeroLatent))
	}
}

func joinFloatMult64(dst []float64, primary, secondary []uint64, base float64) {
	if len(dst) == 0 {
		return
	}
	_ = primary[len(dst)-1]
	_ = secondary[len(dst)-1]
	for i := range dst {
		m := latentToInt64(primary[i])
		adj := latentToInt64(secondary[i])
		approx := float64(m) * base
		u := float64ToLatent(approx) + uint64(adj)
		dst[i] = latentToFloat64(u)
	}
}

func splitFloatMult32(primary, secondary []uint32, values []float32, base float32) {
	if len(values) == 0 {
		return
	}
	inv := float64(1.0) / float64(base)
	zeroLatent := float32ToLatent(0.0)
	_ = primary[len(values)-1]
	_ = secondary[len(values)-1]
	for i, v := range values {
		u := float32ToLatent(v)
		if !math.IsNaN(float64(v)) && !math.IsInf(float64(v), 0) {
			scaled := float64(v) * inv
			if math.Abs(scaled) <= float64(maxFloatMult32) {
				m := int32(math.Round(scaled))
				approx := float32(m) * base
				adj := int32(u - float32ToLatent(approx))
				primary[i] = int32ToLatent(m)
				secondary[i] = int32ToLatent(adj)
				continue
			}
		}
		primary[i] = int32ToLatent(0)
		secondary[i] = int32ToLatent(int32(u - zeroLatent))
	}
}

func joinFloatMult32(dst []float32, primary, secondary []uint32, base float32) {
	if len(dst) == 0 {
		return
	}
	_ = primary[len(dst)-1]
	_ = secondary[len(dst)-1]
	for i := range dst {
		m := latentToInt32(primary[i])
		adj := latentToInt32(secondary[i])
		approx := float32(m) * base
		u := float32ToLatent(approx) + uint32(adj)
		dst[i] = latentToFloat32(u)
	}
}
