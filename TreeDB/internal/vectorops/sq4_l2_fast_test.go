package vectorops

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestL2SquaredSQ4Float32FastParity(t *testing.T) {
	t.Parallel()

	dimsList := []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 23, 24, 25, 31, 32, 33, 40, 48, 63, 64, 127, 128, 768, 1536}
	rng := rand.New(rand.NewSource(202604))

	for _, dims := range dimsList {
		t.Run(fmt.Sprintf("dims_%d", dims), func(t *testing.T) {
			packedLen := SQ4PackedBytes(dims)
			var codes [4][]byte
			var scales [4]float64
			for r := 0; r < 4; r++ {
				vec := make([]float32, dims)
				for i := range vec {
					vec[i] = float32(rng.NormFloat64()) * float32(1+r)
				}
				codes[r] = make([]byte, packedLen)
				scales[r] = float64(Float32ToSQ4(codes[r], vec))
			}
			query := make([]float32, dims)
			for i := range query {
				query[i] = float32(rng.NormFloat64())
			}

			for r := 0; r < 4; r++ {
				got := L2SquaredSQ4Float32Fast(codes[r], dims, scales[r], query)
				want := L2SquaredSQ4Float32(codes[r], dims, scales[r], query)
				if dims == 0 {
					if got != 0 {
						t.Fatalf("row=%d dims=0 got=%v want 0", r, got)
					}
					continue
				}
				rel := math.Abs(got-want) / math.Max(math.Abs(want), 1e-12)
				if rel > 1e-4 {
					t.Fatalf("row=%d dims=%d L2SquaredSQ4Float32Fast=%v want=%v rel=%v", r, dims, got, want, rel)
				}
			}

			gotB4 := L2SquaredSQ4Float32Batch4Fast(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
			wantB4 := L2SquaredSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
			for r := 0; r < 4; r++ {
				if dims == 0 {
					if gotB4[r] != 0 {
						t.Fatalf("batch4 row=%d dims=0 got=%v want 0", r, gotB4[r])
					}
					continue
				}
				rel := math.Abs(gotB4[r]-wantB4[r]) / math.Max(math.Abs(wantB4[r]), 1e-12)
				if rel > 1e-4 {
					t.Fatalf("batch4 row=%d dims=%d got=%v want=%v rel=%v", r, dims, gotB4[r], wantB4[r], rel)
				}
			}
		})
	}
}

func TestL2SquaredSQ4Float32FastExtremeFallback(t *testing.T) {
	t.Parallel()

	const dims = 40 // tests loop32/loop16 + tail8
	packedLen := SQ4PackedBytes(dims)
	zeroCode := make([]byte, packedLen)
	for i := range zeroCode {
		zeroCode[i] = SQ4ZeroCode | (SQ4ZeroCode << 4)
	}
	maxCode := make([]byte, packedLen)
	for i := range maxCode {
		maxCode[i] = 14 | (14 << 4) // nibble - 7 = +7
	}

	t.Run("exact_zero", func(t *testing.T) {
		q := make([]float32, dims)
		for i := range q {
			q[i] = 7.0 * 0.5
		}
		got := L2SquaredSQ4Float32Fast(maxCode, dims, 0.5, q)
		if got != 0 {
			t.Fatalf("exact_zero got=%v want 0", got)
		}
		gotB4 := L2SquaredSQ4Float32Batch4Fast(maxCode, maxCode, maxCode, maxCode, dims, 0.5, 0.5, 0.5, 0.5, q)
		for r, v := range gotB4 {
			if v != 0 {
				t.Fatalf("exact_zero batch4[%d]=%v want 0", r, v)
			}
		}
	})

	t.Run("subnormal_underflow_fallback", func(t *testing.T) {
		q := make([]float32, dims)
		for i := range q {
			q[i] = 1e-25
		}
		want := L2SquaredSQ4Float32(zeroCode, dims, 0, q)
		got := L2SquaredSQ4Float32Fast(zeroCode, dims, 0, q)
		if want == 0 || math.Abs(got-want)/want > 1e-12 {
			t.Fatalf("underflow single got=%g want=%g", got, want)
		}
		gotB4 := L2SquaredSQ4Float32Batch4Fast(zeroCode, zeroCode, zeroCode, zeroCode, dims, 0, 0, 0, 0, q)
		for r, v := range gotB4 {
			if math.Abs(v-want)/want > 1e-12 {
				t.Fatalf("underflow batch4[%d]=%g want=%g", r, v, want)
			}
		}
	})

	t.Run("overflow_fp32_fallback", func(t *testing.T) {
		q := make([]float32, dims)
		for i := range q {
			q[i] = 1e25 // square is 1e50, overflows float32 -> +Inf, must fall back to FP64
		}
		want := L2SquaredSQ4Float32(zeroCode, dims, 1.0, q)
		got := L2SquaredSQ4Float32Fast(zeroCode, dims, 1.0, q)
		if math.IsInf(got, 0) || math.IsNaN(got) || math.Abs(got-want)/want > 1e-12 {
			t.Fatalf("overflow single got=%g want=%g", got, want)
		}
		gotB4 := L2SquaredSQ4Float32Batch4Fast(zeroCode, maxCode, zeroCode, maxCode, dims, 1.0, 1.0, 1.0, 1.0, q)
		wantB4 := L2SquaredSQ4Float32Batch4(zeroCode, maxCode, zeroCode, maxCode, dims, 1.0, 1.0, 1.0, 1.0, q)
		for r := 0; r < 4; r++ {
			if math.IsInf(gotB4[r], 0) || math.IsNaN(gotB4[r]) || math.Abs(gotB4[r]-wantB4[r])/wantB4[r] > 1e-12 {
				t.Fatalf("overflow batch4[%d]=%g want=%g", r, gotB4[r], wantB4[r])
			}
		}
	})

	t.Run("extreme_scales_and_nan", func(t *testing.T) {
		q := make([]float32, dims)
		for i := range q {
			q[i] = 1.0
		}
		for _, scale := range []float64{1e-30, 1e25, math.Inf(1), math.NaN()} {
			want := L2SquaredSQ4Float32(maxCode, dims, scale, q)
			got := L2SquaredSQ4Float32Fast(maxCode, dims, scale, q)
			if math.IsNaN(want) {
				if !math.IsNaN(got) {
					t.Fatalf("scale=%g got=%g want NaN", scale, got)
				}
			} else if math.IsInf(want, 0) {
				if !math.IsInf(got, 1) {
					t.Fatalf("scale=%g got=%g want +Inf", scale, got)
				}
			} else if math.Abs(got-want)/math.Max(math.Abs(want), 1e-300) > 1e-12 {
				t.Fatalf("scale=%g got=%g want=%g", scale, got, want)
			}
		}

		// NaN query must propagate NaN.
		qNaN := append([]float32(nil), q...)
		qNaN[7] = float32(math.NaN())
		if got := L2SquaredSQ4Float32Fast(maxCode, dims, 1.0, qNaN); !math.IsNaN(got) {
			t.Fatalf("nan query single got=%v want NaN", got)
		}
		gotB4 := L2SquaredSQ4Float32Batch4Fast(maxCode, zeroCode, maxCode, zeroCode, dims, 1.0, 1.0, 1.0, 1.0, qNaN)
		for r, v := range gotB4 {
			if !math.IsNaN(v) {
				t.Fatalf("nan query batch4[%d]=%v want NaN", r, v)
			}
		}
	})

	t.Run("mixed_batch4_per_lane_fallback", func(t *testing.T) {
		q := make([]float32, dims)
		for i := range q {
			q[i] = 3.5
		}
		// Lane 0: exact zero (7*0.5 - 3.5 == 0 -> fallback)
		// Lane 1: normal positive distance (fast path)
		// Lane 2: scale 0 (normal positive distance 40*12.25)
		// Lane 3: negative scale producing normal positive distance
		gotB4 := L2SquaredSQ4Float32Batch4Fast(maxCode, zeroCode, zeroCode, maxCode, dims, 0.5, 1.0, 0.0, -0.5, q)
		wantB4 := L2SquaredSQ4Float32Batch4(maxCode, zeroCode, zeroCode, maxCode, dims, 0.5, 1.0, 0.0, -0.5, q)
		for r := 0; r < 4; r++ {
			if wantB4[r] == 0 {
				if gotB4[r] != 0 {
					t.Fatalf("mixed lane %d got=%v want 0", r, gotB4[r])
				}
				continue
			}
			rel := math.Abs(gotB4[r]-wantB4[r]) / wantB4[r]
			if rel > 1e-5 {
				t.Fatalf("mixed lane %d got=%v want=%v rel=%v", r, gotB4[r], wantB4[r], rel)
			}
		}
	})
}

func TestL2SquaredSQ4Float32FastZeroAllocs(t *testing.T) {
	const dims = 768
	rng := rand.New(rand.NewSource(99))
	query := make([]float32, dims)
	for i := range query {
		query[i] = float32(rng.NormFloat64())
	}
	var codes [4][]byte
	var scales [4]float64
	for r := 0; r < 4; r++ {
		vec := make([]float32, dims)
		for i := range vec {
			vec[i] = float32(rng.NormFloat64())
		}
		codes[r] = make([]byte, SQ4PackedBytes(dims))
		scales[r] = float64(Float32ToSQ4(codes[r], vec))
	}

	var sink float64
	if allocs := testing.AllocsPerRun(200, func() {
		sink += L2SquaredSQ4Float32Fast(codes[0], dims, scales[0], query)
	}); allocs != 0 {
		t.Fatalf("L2SquaredSQ4Float32Fast allocs/op=%v want 0", allocs)
	}
	var sink4 [4]float64
	if allocs := testing.AllocsPerRun(200, func() {
		sink4 = L2SquaredSQ4Float32Batch4Fast(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
	}); allocs != 0 {
		t.Fatalf("L2SquaredSQ4Float32Batch4Fast allocs/op=%v want 0", allocs)
	}
	_ = sink
	_ = sink4
}

func BenchmarkL2SquaredSQ4Float32Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(2026))
	for _, dims := range []int{128, 768, 1536} {
		query := make([]float32, dims)
		for i := range query {
			query[i] = float32(rng.NormFloat64())
		}
		var codes [4][]byte
		var scales [4]float64
		for r := 0; r < 4; r++ {
			vec := make([]float32, dims)
			for i := range vec {
				vec[i] = float32(rng.NormFloat64())
			}
			codes[r] = make([]byte, SQ4PackedBytes(dims))
			scales[r] = float64(Float32ToSQ4(codes[r], vec))
		}
		b.Run(fmt.Sprintf("dims=%d/SingleFP64", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += L2SquaredSQ4Float32(codes[0], dims, scales[0], query)
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/SingleFast", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += L2SquaredSQ4Float32Fast(codes[0], dims, scales[0], query)
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/Batch4FP64", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res := L2SquaredSQ4Float32Batch4(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
				sink += res[0] + res[1] + res[2] + res[3]
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/Batch4Fast", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res := L2SquaredSQ4Float32Batch4Fast(codes[0], codes[1], codes[2], codes[3], dims, scales[0], scales[1], scales[2], scales[3], query)
				sink += res[0] + res[1] + res[2] + res[3]
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
	}
}

func TestL2SquaredSQ4AsymmetricFloat32FastParityAcrossLengths(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewSource(7001))
	lengths := []int{1, 2, 7, 8, 9, 15, 16, 17, 23, 24, 25, 31, 32, 33, 63, 64, 65, 127, 128, 384, 768, 1536}
	for _, dims := range lengths {
		query := make([]float32, dims)
		for i := range query {
			query[i] = float32(rng.NormFloat64()*2.0 + 3.0)
		}
		var codes [4][]byte
		var mins, scales [4]float64
		for r := 0; r < 4; r++ {
			vec := make([]float32, dims)
			shift := float64(r-1) * 4.5
			for i := range vec {
				vec[i] = float32(rng.NormFloat64() + shift)
			}
			codes[r] = make([]byte, SQ4PackedBytes(dims))
			m, s := Float32ToSQ4Asymmetric(codes[r], vec)
			mins[r], scales[r] = float64(m), float64(s)
		}

		for r := 0; r < 4; r++ {
			want := L2SquaredSQ4AsymmetricFloat32(codes[r], dims, mins[r], scales[r], query)
			got := L2SquaredSQ4AsymmetricFloat32Fast(codes[r], dims, mins[r], scales[r], query)
			tol := math.Max(1e-5*math.Abs(want), 1e-6)
			if math.Abs(got-want) > tol {
				t.Fatalf("dims=%d row=%d Fast=%g want=%g diff=%g tol=%g", dims, r, got, want, math.Abs(got-want), tol)
			}
		}

		wantB4 := L2SquaredSQ4AsymmetricFloat32Batch4(codes[0], codes[1], codes[2], codes[3], dims, mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], query)
		gotB4 := L2SquaredSQ4AsymmetricFloat32Batch4Fast(codes[0], codes[1], codes[2], codes[3], dims, mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], query)
		for r := 0; r < 4; r++ {
			tol := math.Max(1e-5*math.Abs(wantB4[r]), 1e-6)
			if math.Abs(gotB4[r]-wantB4[r]) > tol {
				t.Fatalf("dims=%d row=%d Batch4Fast=%g want=%g diff=%g tol=%g", dims, r, gotB4[r], wantB4[r], math.Abs(gotB4[r]-wantB4[r]), tol)
			}
		}
	}
}

func TestL2SquaredSQ4AsymmetricFloat32FastExtremeFallbackAndZeroAllocs(t *testing.T) {
	const dims = 768
	rng := rand.New(rand.NewSource(7002))
	query := make([]float32, dims)
	for i := range query {
		query[i] = float32(rng.NormFloat64())
	}
	var codes [4][]byte
	var mins, scales [4]float64
	for r := 0; r < 4; r++ {
		vec := make([]float32, dims)
		for i := range vec {
			vec[i] = float32(rng.NormFloat64() + 5.0)
		}
		codes[r] = make([]byte, SQ4PackedBytes(dims))
		m, s := Float32ToSQ4Asymmetric(codes[r], vec)
		mins[r], scales[r] = float64(m), float64(s)
	}

	// Extreme min/scale values must fall back cleanly to exact FP64.
	for _, tc := range []struct {
		name      string
		min, scal float64
	}{
		{"huge_scale", 0, 1e25},
		{"huge_min", 1e25, 1.0},
		{"tiny_scale", 0, 1e-25},
		{"zero_exact", 0, 0},
	} {
		want := L2SquaredSQ4AsymmetricFloat32(codes[0], dims, tc.min, tc.scal, query)
		got := L2SquaredSQ4AsymmetricFloat32Fast(codes[0], dims, tc.min, tc.scal, query)
		if math.IsNaN(got) || math.IsInf(got, 0) != math.IsInf(want, 0) {
			t.Fatalf("%s: got=%g want=%g", tc.name, got, want)
		}
		if !math.IsInf(want, 0) && math.Abs(got-want) > math.Max(1e-5*math.Abs(want), 1e-12) {
			t.Fatalf("%s: got=%g want=%g", tc.name, got, want)
		}
	}

	var sink float64
	if allocs := testing.AllocsPerRun(200, func() {
		sink += L2SquaredSQ4AsymmetricFloat32Fast(codes[0], dims, mins[0], scales[0], query)
	}); allocs != 0 {
		t.Fatalf("L2SquaredSQ4AsymmetricFloat32Fast allocs/op=%v want 0", allocs)
	}
	var sink4 [4]float64
	if allocs := testing.AllocsPerRun(200, func() {
		sink4 = L2SquaredSQ4AsymmetricFloat32Batch4Fast(codes[0], codes[1], codes[2], codes[3], dims, mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], query)
	}); allocs != 0 {
		t.Fatalf("L2SquaredSQ4AsymmetricFloat32Batch4Fast allocs/op=%v want 0", allocs)
	}
	_ = sink
	_ = sink4
}

func BenchmarkL2SquaredSQ4AsymmetricFloat32Fast(b *testing.B) {
	rng := rand.New(rand.NewSource(7003))
	for _, dims := range []int{128, 768, 1536} {
		query := make([]float32, dims)
		for i := range query {
			query[i] = float32(rng.NormFloat64() + 2.0)
		}
		var codes [4][]byte
		var mins, scales [4]float64
		for r := 0; r < 4; r++ {
			vec := make([]float32, dims)
			for i := range vec {
				vec[i] = float32(rng.NormFloat64() + 2.0)
			}
			codes[r] = make([]byte, SQ4PackedBytes(dims))
			m, s := Float32ToSQ4Asymmetric(codes[r], vec)
			mins[r], scales[r] = float64(m), float64(s)
		}
		b.Run(fmt.Sprintf("dims=%d/SingleFast", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += L2SquaredSQ4AsymmetricFloat32Fast(codes[0], dims, mins[0], scales[0], query)
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("dims=%d/Batch4Fast", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res := L2SquaredSQ4AsymmetricFloat32Batch4Fast(codes[0], codes[1], codes[2], codes[3], dims, mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], query)
				sink += res[0] + res[1] + res[2] + res[3]
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
	}
}

func TestL2SquaredSQ4AsymmetricFloat32Batch4FastLaneConsistency(t *testing.T) {
	t.Parallel()

	// Regression test for batch-lane arithmetic order consistency (rows 0..3
	// must all evaluate (min + scale*code) - query identically, matching single).
	const dims = 128
	vec := make([]float32, dims)
	vec[0] = -1e8
	for i := 1; i < dims; i++ {
		vec[i] = 8
	}
	query := make([]float32, dims)
	copy(query, vec)
	query[0] -= 8

	code := make([]byte, SQ4PackedBytes(dims))
	minVal32, scale32 := Float32ToSQ4Asymmetric(code, vec)
	minVal, scale := float64(minVal32), float64(scale32)
	single := L2SquaredSQ4AsymmetricFloat32Fast(code, dims, minVal, scale, query)
	batch := L2SquaredSQ4AsymmetricFloat32Batch4Fast(
		code, code, code, code,
		dims,
		minVal, minVal, minVal, minVal,
		scale, scale, scale, scale,
		query,
	)
	for lane, got := range batch {
		if got != single {
			t.Fatalf("lane %d got=%v want single=%v (all=%v)", lane, got, single, batch)
		}
	}

	// Self-query with large negative min and small positive coordinates must
	// reconstruct (min + scale*code) before subtracting query on all architectures.
	vec2 := make([]float32, dims)
	vec2[0] = -1e8
	for i := 1; i < dims; i++ {
		vec2[i] = 1
	}
	code2 := make([]byte, SQ4PackedBytes(dims))
	m2, s2 := Float32ToSQ4Asymmetric(code2, vec2)
	want2 := L2SquaredSQ4AsymmetricFloat32(code2, dims, float64(m2), float64(s2), vec2)
	gotSingle2 := L2SquaredSQ4AsymmetricFloat32Fast(code2, dims, float64(m2), float64(s2), vec2)
	if math.Abs(gotSingle2-want2) > math.Max(1e-3*math.Abs(want2), 1e-3) {
		t.Fatalf("self-query single=%v want=%v", gotSingle2, want2)
	}
	gotBatch2 := L2SquaredSQ4AsymmetricFloat32Batch4Fast(
		code2, code2, code2, code2, dims,
		float64(m2), float64(m2), float64(m2), float64(m2),
		float64(s2), float64(s2), float64(s2), float64(s2),
		vec2,
	)
	for lane, got := range gotBatch2 {
		if got != gotSingle2 {
			t.Fatalf("self-query lane %d got=%v want single=%v", lane, got, gotSingle2)
		}
	}

	// Large common offset with small spread must fall back to FP64 so
	// reconstruction residuals are not rounded away in FP32.
	vec3 := make([]float32, dims)
	vec3[0] = 1e8
	for i := 1; i < dims-1; i++ {
		vec3[i] = 1e8 + 8
	}
	vec3[dims-1] = 1e8 + 80
	query3 := make([]float32, dims)
	copy(query3, vec3)
	query3[0] -= 8
	code3 := make([]byte, SQ4PackedBytes(dims))
	m3, s3 := Float32ToSQ4Asymmetric(code3, vec3)
	want3 := L2SquaredSQ4AsymmetricFloat32(code3, dims, float64(m3), float64(s3), query3)
	gotSingle3 := L2SquaredSQ4AsymmetricFloat32Fast(code3, dims, float64(m3), float64(s3), query3)
	if math.Abs(gotSingle3-want3) > 1e-6*math.Abs(want3) {
		t.Fatalf("large-offset single=%v want FP64=%v", gotSingle3, want3)
	}
	gotBatch3 := L2SquaredSQ4AsymmetricFloat32Batch4Fast(
		code3, code3, code3, code3, dims,
		float64(m3), float64(m3), float64(m3), float64(m3),
		float64(s3), float64(s3), float64(s3), float64(s3),
		query3,
	)
	for lane, got := range gotBatch3 {
		if math.Abs(got-want3) > 1e-6*math.Abs(want3) {
			t.Fatalf("large-offset lane %d got=%v want FP64=%v", lane, got, want3)
		}
	}
}
