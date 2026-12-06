package vectorops

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

var (
	fp8BenchSinkF64  float64
	fp8BenchSinkArr4 [4]float64
	fp8BenchSinkF32  float32
)

func TestFP8E4M3DecodeLUTExhaustive(t *testing.T) {
	for code := 0; code < 256; code++ {
		b := byte(code)
		sign := 1.0
		if (b & 0x80) != 0 {
			sign = -1.0
		}
		exp := int((b >> 3) & 0x0f)
		mant := int(b & 0x07)

		got32 := fp8E4M3ToFloat32LUT[b]
		got64 := fp8E4M3ToFloat64LUT[b]

		if exp == 15 && mant == 7 {
			if !math.IsNaN(float64(got32)) || !math.IsNaN(got64) {
				t.Fatalf("code=0x%02x want NaN, got f32=%v f64=%v", b, got32, got64)
			}
			continue
		}

		var want float64
		if exp == 0 {
			want = sign * math.Ldexp(float64(mant), -9)
		} else {
			want = sign * math.Ldexp(1.0+float64(mant)/8.0, exp-7)
		}

		if got64 != want || float64(got32) != want {
			t.Fatalf("code=0x%02x (exp=%d mant=%d) got f32=%g f64=%g want %g", b, exp, mant, got32, got64, want)
		}
		// Check ±0 sign preservation.
		if exp == 0 && mant == 0 {
			if math.Signbit(float64(got32)) != (sign < 0) {
				t.Fatalf("code=0x%02x signbit=%v want %v", b, math.Signbit(float64(got32)), sign < 0)
			}
		}

		// Round-trip every finite E4M3FN value back through Float32ToFP8E4M3.
		var rt [1]byte
		Float32ToFP8E4M3(rt[:], []float32{got32})
		if rt[0] != b {
			t.Fatalf("round-trip code=0x%02x (%g) -> got 0x%02x", b, got32, rt[0])
		}
	}

	// Spot-check key OCP E4M3FN constants.
	if fp8E4M3ToFloat64LUT[0x7e] != 448.0 || fp8E4M3ToFloat64LUT[0xfe] != -448.0 {
		t.Fatalf("max finite mismatch: +0x7e=%v -0xfe=%v", fp8E4M3ToFloat64LUT[0x7e], fp8E4M3ToFloat64LUT[0xfe])
	}
	if fp8E4M3ToFloat64LUT[0x08] != 0.015625 {
		t.Fatalf("min normal mismatch: 0x08=%v want 0.015625", fp8E4M3ToFloat64LUT[0x08])
	}
	if fp8E4M3ToFloat64LUT[0x01] != 0.001953125 {
		t.Fatalf("min subnormal mismatch: 0x01=%v want 0.001953125", fp8E4M3ToFloat64LUT[0x01])
	}
}

func TestFloat32ToFP8E4M3RoundingAndSpecials(t *testing.T) {
	negZero := math.Float32frombits(0x80000000)
	cases := []struct {
		name string
		in   float32
		want byte
	}{
		{"pos_zero", 0.0, 0x00},
		{"neg_zero", negZero, 0x80},
		{"one", 1.0, 0x38},
		{"neg_one", -1.0, 0xb8},
		{"max_finite", 448.0, 0x7e},
		{"neg_max_finite", -448.0, 0xfe},
		{"clamp_above_max", 500.0, 0x7e},
		{"clamp_huge", 1e20, 0x7e},
		{"clamp_neg_huge", -1e20, 0xfe},
		{"pos_inf_saturates", float32(math.Inf(1)), 0x7e},
		{"neg_inf_saturates", float32(math.Inf(-1)), 0xfe},
		// Ties-to-even in normal range: 1.0 (0x38, even), 1.125 (0x39, odd), 1.25 (0x3a, even).
		{"tie_to_even_down", 1.0625, 0x38},       // halfway between 1.0 (even) and 1.125 (odd) -> 1.0
		{"tie_to_even_up", 1.1875, 0x3a},         // halfway between 1.125 (odd) and 1.25 (even) -> 1.25
		{"above_half_up", 1.0625 + 1e-6, 0x39},   // just above halfway -> 1.125
		{"below_half_down", 1.1875 - 1e-6, 0x39}, // just below halfway -> 1.125
		// Subnormal ties-to-even: 0 (0x00, even), 2^-9 (0x01, odd), 2*2^-9 (0x02, even).
		{"subnormal_tie_zero_even", float32(math.Ldexp(1, -10)), 0x00},
		{"subnormal_above_half_to_min", float32(math.Ldexp(1, -10) * 1.0001), 0x01},
		{"subnormal_tie_to_2", float32(math.Ldexp(3, -10)), 0x02},
		{"subnormal_to_normal_carry", float32(math.Ldexp(15, -10)), 0x08}, // halfway between 7*2^-9 (odd) and 8*2^-9=2^-6 (even) -> 0x08
		{"tiny_underflow_pos", 1e-10, 0x00},
		{"tiny_underflow_neg", -1e-10, 0x80},
		// 416 (0x7d, odd) .. 448 (0x7e, even): halfway 432 -> 448 (0x7e).
		{"high_tie_to_448", 432.0, 0x7e},
	}

	var dst [1]byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			Float32ToFP8E4M3(dst[:], []float32{tc.in})
			if dst[0] != tc.want {
				t.Fatalf("Float32ToFP8E4M3(%g) = 0x%02x want 0x%02x", tc.in, dst[0], tc.want)
			}
		})
	}

	// NaN check.
	Float32ToFP8E4M3(dst[:], []float32{float32(math.NaN())})
	if (dst[0] & 0x7f) != 0x7f {
		t.Fatalf("Float32ToFP8E4M3(NaN) = 0x%02x want 0x7f/0xff", dst[0])
	}
}

func TestFloat32ToFP8E4M3ScaledDynamicRange(t *testing.T) {
	rng := rand.New(rand.NewSource(6528))
	scales := []float32{1e-20, 1e-5, 1.0, 1e5, 1e20}
	for _, mag := range scales {
		t.Run(fmt.Sprintf("mag_%g", mag), func(t *testing.T) {
			src := make([]float32, 128)
			for i := range src {
				src[i] = (rng.Float32()*2 - 1) * mag
			}
			codes := make([]byte, len(src))
			scale := Float32ToFP8E4M3Scaled(codes, src)
			if scale <= 0 || math.IsNaN(float64(scale)) || math.IsInf(float64(scale), 0) {
				t.Fatalf("invalid scale %v for mag=%g", scale, mag)
			}
			decoded := make([]float32, len(src))
			FP8E4M3ToFloat32(decoded, codes)
			var errSq, normSq float64
			for i := range src {
				recon := float64(decoded[i]) * float64(scale)
				diff := recon - float64(src[i])
				errSq += diff * diff
				normSq += float64(src[i]) * float64(src[i])
			}
			relRMSE := math.Sqrt(errSq / normSq)
			if relRMSE > 0.05 {
				t.Fatalf("mag=%g relative RMSE=%v want <= 0.05", mag, relRMSE)
			}
		})
	}

	// All-zero vector.
	zeros := make([]float32, 16)
	codes := make([]byte, 16)
	if scale := Float32ToFP8E4M3Scaled(codes, zeros); scale != 1.0 {
		t.Fatalf("all-zero scale=%v want 1.0", scale)
	}
	for i, c := range codes {
		if c != 0 {
			t.Fatalf("all-zero code[%d]=0x%02x want 0", i, c)
		}
	}
}

func TestFP8E4M3DotAndL2ParityAcrossLengths(t *testing.T) {
	rng := rand.New(rand.NewSource(652801))
	lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 63, 64, 128, 384, 768, 1536}
	for _, n := range lengths {
		a0 := make([]byte, n)
		a1 := make([]byte, n)
		a2 := make([]byte, n)
		a3 := make([]byte, n)
		b := make([]float32, n)
		for i := 0; i < n; i++ {
			a0[i] = randomFiniteFP8(rng)
			a1[i] = randomFiniteFP8(rng)
			a2[i] = randomFiniteFP8(rng)
			a3[i] = randomFiniteFP8(rng)
			b[i] = rng.Float32()*2 - 1
		}
		scales := [4]float64{0.0025, 0.125, 1.75, 42.5}

		// Reference scalar dot and L2.
		refDot := func(code []byte) float64 {
			var sum float64
			for i, c := range code {
				sum += fp8E4M3ToFloat64LUT[c] * float64(b[i])
			}
			return sum
		}
		refL2 := func(code []byte, sc float64) float64 {
			var sum float64
			for i, c := range code {
				d := sc*fp8E4M3ToFloat64LUT[c] - float64(b[i])
				sum += d * d
			}
			return sum
		}

		gotDot := DotFP8E4M3Float32(a0, b)
		wantDot := refDot(a0)
		if !fp8ApproxEqual(gotDot, wantDot, 1e-5) {
			t.Fatalf("len=%d DotFP8E4M3Float32 got=%g want=%g", n, gotDot, wantDot)
		}

		gotL2 := L2SquaredFP8E4M3Float32(a0, scales[0], b)
		wantL2 := refL2(a0, scales[0])
		if !fp8ApproxEqual(gotL2, wantL2, 1e-5) {
			t.Fatalf("len=%d L2SquaredFP8E4M3Float32 got=%g want=%g", n, gotL2, wantL2)
		}

		gotDot4 := DotFP8E4M3Float32Batch4(a0, a1, a2, a3, b)
		wantDot4 := [4]float64{refDot(a0), refDot(a1), refDot(a2), refDot(a3)}
		for j := 0; j < 4; j++ {
			if !fp8ApproxEqual(gotDot4[j], wantDot4[j], 1e-5) {
				t.Fatalf("len=%d DotBatch4[%d] got=%g want=%g", n, j, gotDot4[j], wantDot4[j])
			}
		}

		gotL24 := L2SquaredFP8E4M3Float32Batch4(a0, a1, a2, a3, scales[0], scales[1], scales[2], scales[3], b)
		wantL24 := [4]float64{refL2(a0, scales[0]), refL2(a1, scales[1]), refL2(a2, scales[2]), refL2(a3, scales[3])}
		for j := 0; j < 4; j++ {
			if !fp8ApproxEqual(gotL24[j], wantL24[j], 1e-5) {
				t.Fatalf("len=%d L2Batch4[%d] got=%g want=%g", n, j, gotL24[j], wantL24[j])
			}
		}
	}
}

func TestFP8E4M3SIMD256CodepointParity(t *testing.T) {
	// 1. Exhaustive per-codepoint check across all 256 FP8 E4M3FN byte values
	// placed in every lane position 0..7 of an 8-element vector (exercising both
	// 8-wide AVX2 and 4-wide NEON SIMD paths).
	var a0, a1, a2, a3 [8]byte
	var b [8]float32
	for code := 0; code < 256; code++ {
		c := byte(code)
		want := fp8E4M3ToFloat64LUT[c]
		isNaN := math.IsNaN(want)
		for lane := 0; lane < 8; lane++ {
			a0, a1, a2, a3 = [8]byte{}, [8]byte{}, [8]byte{}, [8]byte{}
			b = [8]float32{}
			a0[lane] = c
			a1[lane] = c
			a2[lane] = c
			a3[lane] = c
			b[lane] = 1.0

			gotDot := DotFP8E4M3Float32(a0[:], b[:])
			gotL2 := L2SquaredFP8E4M3Float32(a0[:], 1.5, b[:])
			gotDot4 := DotFP8E4M3Float32Batch4(a0[:], a1[:], a2[:], a3[:], b[:])
			gotL24 := L2SquaredFP8E4M3Float32Batch4(a0[:], a1[:], a2[:], a3[:], 1.5, 2.0, 0.5, 0.25, b[:])

			wantL2 := (1.5*want - 1.0) * (1.5*want - 1.0)
			if isNaN {
				if !math.IsNaN(gotDot) {
					t.Fatalf("code=0x%02x lane=%d Dot=%v want NaN", c, lane, gotDot)
				}
				if !math.IsNaN(gotL2) {
					t.Fatalf("code=0x%02x lane=%d L2=%v want NaN", c, lane, gotL2)
				}
				for k := 0; k < 4; k++ {
					if !math.IsNaN(gotDot4[k]) {
						t.Fatalf("code=0x%02x lane=%d DotBatch4[%d]=%v want NaN", c, lane, k, gotDot4[k])
					}
					if !math.IsNaN(gotL24[k]) {
						t.Fatalf("code=0x%02x lane=%d L2Batch4[%d]=%v want NaN", c, lane, k, gotL24[k])
					}
				}
				continue
			}

			if gotDot != want {
				t.Fatalf("code=0x%02x lane=%d Dot got=%g want=%g", c, lane, gotDot, want)
			}
			if !fp8ApproxEqual(gotL2, wantL2, 1e-12) {
				t.Fatalf("code=0x%02x lane=%d L2 got=%g want=%g", c, lane, gotL2, wantL2)
			}
			scales := [4]float64{1.5, 2.0, 0.5, 0.25}
			for k := 0; k < 4; k++ {
				if gotDot4[k] != want {
					t.Fatalf("code=0x%02x lane=%d DotBatch4[%d] got=%g want=%g", c, lane, k, gotDot4[k], want)
				}
				wk := (scales[k]*want - 1.0) * (scales[k]*want - 1.0)
				if !fp8ApproxEqual(gotL24[k], wk, 1e-12) {
					t.Fatalf("code=0x%02x lane=%d L2Batch4[%d] got=%g want=%g", c, lane, k, gotL24[k], wk)
				}
			}
		}
	}

	// 2. Multi-length SIMD vs scalar LUT reference parity across all 254 finite
	// codepoints cycling through each vector.
	finiteCodes := make([]byte, 0, 254)
	for code := 0; code < 256; code++ {
		if (code & 0x7f) != 0x7f {
			finiteCodes = append(finiteCodes, byte(code))
		}
	}
	dimsList := []int{0, 1, 3, 7, 8, 15, 16, 31, 32, 64, 128, 768, 1536}
	rng := rand.New(rand.NewSource(652803))
	for _, n := range dimsList {
		v0 := make([]byte, n)
		v1 := make([]byte, n)
		v2 := make([]byte, n)
		v3 := make([]byte, n)
		q := make([]float32, n)
		for i := 0; i < n; i++ {
			v0[i] = finiteCodes[i%len(finiteCodes)]
			v1[i] = finiteCodes[(i+37)%len(finiteCodes)]
			v2[i] = finiteCodes[(i+113)%len(finiteCodes)]
			v3[i] = finiteCodes[(i+197)%len(finiteCodes)]
			q[i] = rng.Float32()*4 - 2
		}

		gotDot := DotFP8E4M3Float32(v0, q)
		wantDot := dotFP8E4M3Float32Scalar(v0, q)
		if !fp8ApproxEqual(gotDot, wantDot, 1e-5) {
			t.Fatalf("dim=%d Dot SIMD=%g scalar=%g", n, gotDot, wantDot)
		}

		gotL2 := L2SquaredFP8E4M3Float32(v0, 0.375, q)
		wantL2 := l2SquaredFP8E4M3Float32Scalar(v0, 0.375, q)
		if !fp8ApproxEqual(gotL2, wantL2, 1e-5) {
			t.Fatalf("dim=%d L2 SIMD=%g scalar=%g", n, gotL2, wantL2)
		}

		gotDot4 := DotFP8E4M3Float32Batch4(v0, v1, v2, v3, q)
		wantDot4 := dotFP8E4M3Float32Batch4Scalar(v0, v1, v2, v3, q)
		for k := 0; k < 4; k++ {
			if !fp8ApproxEqual(gotDot4[k], wantDot4[k], 1e-5) {
				t.Fatalf("dim=%d DotBatch4[%d] SIMD=%g scalar=%g", n, k, gotDot4[k], wantDot4[k])
			}
		}

		gotL24 := L2SquaredFP8E4M3Float32Batch4(v0, v1, v2, v3, 0.375, 1.25, 0.05, 7.5, q)
		wantL24 := l2SquaredFP8E4M3Float32Batch4Scalar(v0, v1, v2, v3, 0.375, 1.25, 0.05, 7.5, q)
		for k := 0; k < 4; k++ {
			if !fp8ApproxEqual(gotL24[k], wantL24[k], 1e-5) {
				t.Fatalf("dim=%d L2Batch4[%d] SIMD=%g scalar=%g", n, k, gotL24[k], wantL24[k])
			}
		}
	}
}

func TestFP8E4M3ZeroAllocs(t *testing.T) {
	const dims = 768
	rng := rand.New(rand.NewSource(652802))
	src := make([]float32, dims)
	dstF32 := make([]float32, dims)
	a0 := make([]byte, dims)
	a1 := make([]byte, dims)
	a2 := make([]byte, dims)
	a3 := make([]byte, dims)
	for i := range src {
		src[i] = rng.Float32()*2 - 1
	}
	Float32ToFP8E4M3Scaled(a0, src)
	Float32ToFP8E4M3Scaled(a1, src)
	Float32ToFP8E4M3Scaled(a2, src)
	Float32ToFP8E4M3Scaled(a3, src)

	check := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(200, fn)
		if allocs != 0 {
			t.Fatalf("%s allocs/run=%v want 0", name, allocs)
		}
	}
	check("Float32ToFP8E4M3", func() { Float32ToFP8E4M3(a0, src) })
	check("Float32ToFP8E4M3Scaled", func() { fp8BenchSinkF32 = Float32ToFP8E4M3Scaled(a0, src) })
	check("FP8E4M3ToFloat32", func() { FP8E4M3ToFloat32(dstF32, a0) })
	check("DotFP8E4M3Float32", func() { fp8BenchSinkF64 = DotFP8E4M3Float32(a0, src) })
	check("L2SquaredFP8E4M3Float32", func() { fp8BenchSinkF64 = L2SquaredFP8E4M3Float32(a0, 0.01, src) })
	check("DotFP8E4M3Float32Batch4", func() { fp8BenchSinkArr4 = DotFP8E4M3Float32Batch4(a0, a1, a2, a3, src) })
	check("L2SquaredFP8E4M3Float32Batch4", func() {
		fp8BenchSinkArr4 = L2SquaredFP8E4M3Float32Batch4(a0, a1, a2, a3, 0.01, 0.02, 0.03, 0.04, src)
	})
}

func TestFP8E4M3ExtremeQueryAndScaleFP64Fallback(t *testing.T) {
	rng := rand.New(rand.NewSource(652804))
	const dims = 64
	a0 := make([]byte, dims)
	a1 := make([]byte, dims)
	a2 := make([]byte, dims)
	a3 := make([]byte, dims)
	for i := 0; i < dims; i++ {
		a0[i] = randomFiniteFP8(rng)
		a1[i] = randomFiniteFP8(rng)
		a2[i] = randomFiniteFP8(rng)
		a3[i] = randomFiniteFP8(rng)
	}

	assertMatch := func(t *testing.T, name string, got, want float64, tol float64) {
		t.Helper()
		if math.IsNaN(want) {
			if !math.IsNaN(got) {
				t.Fatalf("%s got=%v want NaN", name, got)
			}
			return
		}
		if math.IsInf(want, 0) {
			if !math.IsInf(got, 0) || math.Signbit(got) != math.Signbit(want) {
				t.Fatalf("%s got=%v want %v", name, got, want)
			}
			return
		}
		if !fp8ApproxEqual(got, want, tol) {
			t.Fatalf("%s got=%g want=%g", name, got, want)
		}
	}

	extremeQueries := []struct {
		name string
		val  float32
		tol  float64
	}{
		{"huge_pos_1e20", 1e20, 1e-10},
		{"huge_neg_1e20", -1e20, 1e-10},
		{"near_max_1e35", 1e35, 1e-10},
		{"tiny_pos_1e-20", 1e-20, 1e-10},
		{"tiny_neg_1e-20", -1e-20, 1e-10},
		{"subnormal_min", math.SmallestNonzeroFloat32, 1e-10},
		{"below_min_exp_2m41", float32(math.Ldexp(1, -41)), 1e-10},
		{"above_max_exp_2p41", float32(math.Ldexp(1, 41)), 1e-10},
		{"at_min_exp_2m40", float32(math.Ldexp(1, -40)), 1e-5},
		{"at_max_exp_2p40", float32(math.Ldexp(1, 40)), 1e-5},
		{"pos_inf", float32(math.Inf(1)), 1e-10},
		{"neg_inf", float32(math.Inf(-1)), 1e-10},
		{"nan", float32(math.NaN()), 1e-10},
	}

	for _, tc := range extremeQueries {
		t.Run("query_"+tc.name, func(t *testing.T) {
			q := make([]float32, dims)
			for i := range q {
				if i%7 == 0 {
					q[i] = 0
				} else if i == 37 {
					q[i] = tc.val
				} else {
					q[i] = (rng.Float32()*2 - 1) * tc.val
					if math.IsInf(float64(tc.val), 0) || math.IsNaN(float64(tc.val)) {
						q[i] = rng.Float32()*2 - 1
					}
				}
			}

			assertMatch(t, "Dot", DotFP8E4M3Float32(a0, q), dotFP8E4M3Float32Scalar(a0, q), tc.tol)
			assertMatch(t, "L2", L2SquaredFP8E4M3Float32(a0, 1.25, q), l2SquaredFP8E4M3Float32Scalar(a0, 1.25, q), tc.tol)

			gotDot4 := DotFP8E4M3Float32Batch4(a0, a1, a2, a3, q)
			wantDot4 := dotFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3, q)
			for k := 0; k < 4; k++ {
				assertMatch(t, fmt.Sprintf("DotBatch4[%d]", k), gotDot4[k], wantDot4[k], tc.tol)
			}

			gotL24 := L2SquaredFP8E4M3Float32Batch4(a0, a1, a2, a3, 1.25, 0.5, 2.0, 0.25, q)
			wantL24 := l2SquaredFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3, 1.25, 0.5, 2.0, 0.25, q)
			for k := 0; k < 4; k++ {
				assertMatch(t, fmt.Sprintf("L2Batch4[%d]", k), gotL24[k], wantL24[k], tc.tol)
			}
		})
	}

	// Extreme scales with normal query must fall back to exact FP64 for L2Squared.
	normalQ := make([]float32, dims)
	for i := range normalQ {
		normalQ[i] = rng.Float32()*2 - 1
	}
	extremeScales := []float64{1e20, -1e20, 1e-20, 1e100, 1e-100, math.Inf(1), math.NaN()}
	for _, sc := range extremeScales {
		t.Run(fmt.Sprintf("scale_%g", sc), func(t *testing.T) {
			assertMatch(t, "L2", L2SquaredFP8E4M3Float32(a0, sc, normalQ), l2SquaredFP8E4M3Float32Scalar(a0, sc, normalQ), 1e-10)
			gotL24 := L2SquaredFP8E4M3Float32Batch4(a0, a1, a2, a3, 1.0, sc, 0.5, 2.0, normalQ)
			wantL24 := l2SquaredFP8E4M3Float32Batch4Scalar(a0, a1, a2, a3, 1.0, sc, 0.5, 2.0, normalQ)
			for k := 0; k < 4; k++ {
				assertMatch(t, fmt.Sprintf("L2Batch4[%d]", k), gotL24[k], wantL24[k], 1e-10)
			}
		})
	}
}

func randomFiniteFP8(rng *rand.Rand) byte {
	for {
		b := byte(rng.Intn(256))
		if (b & 0x7f) != 0x7f {
			return b
		}
	}
}

func fp8ApproxEqual(a, b, relTol float64) bool {
	diff := math.Abs(a - b)
	scale := math.Max(1.0, math.Max(math.Abs(a), math.Abs(b)))
	return diff <= relTol*scale
}

func BenchmarkDotFP8E4M3Float32(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		b.Run(fmt.Sprintf("dim=%d", dims), func(b *testing.B) {
			rng := rand.New(rand.NewSource(int64(dims)))
			q := make([]float32, dims)
			v := make([]float32, dims)
			for i := range q {
				q[i] = rng.Float32()*2 - 1
				v[i] = rng.Float32()*2 - 1
			}
			code := make([]byte, dims)
			Float32ToFP8E4M3Scaled(code, v)
			b.ReportAllocs()
			b.ResetTimer()
			var sink float64
			for i := 0; i < b.N; i++ {
				sink += DotFP8E4M3Float32(code, q)
			}
			fp8BenchSinkF64 = sink
		})
	}
}

func BenchmarkDotFP8E4M3Float32Batch4(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		b.Run(fmt.Sprintf("dim=%d", dims), func(b *testing.B) {
			rng := rand.New(rand.NewSource(int64(dims + 1)))
			q := make([]float32, dims)
			codes := [4][]byte{make([]byte, dims), make([]byte, dims), make([]byte, dims), make([]byte, dims)}
			tmp := make([]float32, dims)
			for i := range q {
				q[i] = rng.Float32()*2 - 1
			}
			for j := 0; j < 4; j++ {
				for i := range tmp {
					tmp[i] = rng.Float32()*2 - 1
				}
				Float32ToFP8E4M3Scaled(codes[j], tmp)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink [4]float64
			for i := 0; i < b.N; i++ {
				r := DotFP8E4M3Float32Batch4(codes[0], codes[1], codes[2], codes[3], q)
				sink[0] += r[0]
				sink[1] += r[1]
				sink[2] += r[2]
				sink[3] += r[3]
			}
			fp8BenchSinkArr4 = sink
		})
	}
}

func BenchmarkL2SquaredFP8E4M3Float32(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		b.Run(fmt.Sprintf("dim=%d", dims), func(b *testing.B) {
			rng := rand.New(rand.NewSource(int64(dims + 2)))
			q := make([]float32, dims)
			v := make([]float32, dims)
			for i := range q {
				q[i] = rng.Float32()*2 - 1
				v[i] = rng.Float32()*2 - 1
			}
			code := make([]byte, dims)
			scale := float64(Float32ToFP8E4M3Scaled(code, v))
			b.ReportAllocs()
			b.ResetTimer()
			var sink float64
			for i := 0; i < b.N; i++ {
				sink += L2SquaredFP8E4M3Float32(code, scale, q)
			}
			fp8BenchSinkF64 = sink
		})
	}
}

func BenchmarkL2SquaredFP8E4M3Float32Batch4(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		b.Run(fmt.Sprintf("dim=%d", dims), func(b *testing.B) {
			rng := rand.New(rand.NewSource(int64(dims + 3)))
			q := make([]float32, dims)
			codes := [4][]byte{make([]byte, dims), make([]byte, dims), make([]byte, dims), make([]byte, dims)}
			var scales [4]float64
			tmp := make([]float32, dims)
			for i := range q {
				q[i] = rng.Float32()*2 - 1
			}
			for j := 0; j < 4; j++ {
				for i := range tmp {
					tmp[i] = rng.Float32()*2 - 1
				}
				scales[j] = float64(Float32ToFP8E4M3Scaled(codes[j], tmp))
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink [4]float64
			for i := 0; i < b.N; i++ {
				r := L2SquaredFP8E4M3Float32Batch4(codes[0], codes[1], codes[2], codes[3], scales[0], scales[1], scales[2], scales[3], q)
				sink[0] += r[0]
				sink[1] += r[1]
				sink[2] += r[2]
				sink[3] += r[3]
			}
			fp8BenchSinkArr4 = sink
		})
	}
}
