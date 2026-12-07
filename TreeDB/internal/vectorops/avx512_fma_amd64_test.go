//go:build amd64 && !purego

package vectorops

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestAVX512FMAFloat16Parity(t *testing.T) {
	if !fp16AMD64HasAVX512 {
		t.Skip("AVX-512F+VL+F16C unavailable")
	}

	dimsList := []int{0, 1, 7, 8, 15, 16, 24, 31, 32, 40, 48, 63, 64, 72, 128, 136, 384, 768, 1536}
	rng := rand.New(rand.NewSource(51201))

	for _, dims := range dimsList {
		t.Run(fmt.Sprintf("dims_%d", dims), func(t *testing.T) {
			aH := make([][]uint16, 4)
			for r := 0; r < 4; r++ {
				aF := make([]float32, dims)
				aH[r] = make([]uint16, dims)
				for i := 0; i < dims; i++ {
					aF[i] = float32(rng.Float64()*2 - 1)
				}
				Float32ToFloat16(aH[r], aF)
			}
			b := make([]float32, dims)
			for i := 0; i < dims; i++ {
				b[i] = float32(rng.Float64()*2 - 1)
			}

			// Public Fast dispatch vs exact scalar.
			wantDot := dotFloat16Float32Scalar(aH[0], b)
			wantL2 := l2SquaredFloat16Float32Scalar(aH[0], b)
			assertCloseFloat32Accum(t, fmt.Sprintf("DotFloat16Fast dim=%d", dims), DotFloat16Float32Fast(aH[0], b), wantDot)
			assertCloseFloat32Accum(t, fmt.Sprintf("L2Float16Fast dim=%d", dims), L2SquaredFloat16Float32Fast(aH[0], b), wantL2)

			wantDotB4 := dotFloat16Float32Batch4Scalar(aH[0], aH[1], aH[2], aH[3], b)
			wantL2B4 := l2SquaredFloat16Float32Batch4Scalar(aH[0], aH[1], aH[2], aH[3], b)
			gotDotB4 := DotFloat16Float32Batch4Fast(aH[0], aH[1], aH[2], aH[3], b)
			gotL2B4 := L2SquaredFloat16Float32Batch4Fast(aH[0], aH[1], aH[2], aH[3], b)
			for r := 0; r < 4; r++ {
				assertCloseFloat32Accum(t, fmt.Sprintf("DotFloat16Batch4Fast[%d] dim=%d", r, dims), gotDotB4[r], wantDotB4[r])
				assertCloseFloat32Accum(t, fmt.Sprintf("L2Float16Batch4Fast[%d] dim=%d", r, dims), gotL2B4[r], wantL2B4[r])
			}

			// Direct kernel-to-kernel parity: AVX-512 vs AVX2 vs scalar on vector prefix.
			if nVec := dims &^ 7; nVec > 0 {
				got512 := float64(dotFloat16Float32FastAVX512(&aH[0][0], &b[0], nVec))
				got2 := float64(dotFloat16Float32FastAVX2F16C(&aH[0][0], &b[0], nVec))
				want := dotFloat16Float32Scalar(aH[0][:nVec], b[:nVec])
				assertCloseFloat32Accum(t, fmt.Sprintf("dot512 vs scalar nVec=%d", nVec), got512, want)
				assertCloseFloat32Accum(t, fmt.Sprintf("dot512 vs avx2 nVec=%d", nVec), got512, got2)

				gotL2_512 := float64(l2SquaredFloat16Float32FastAVX512(&aH[0][0], &b[0], nVec))
				gotL2_2 := float64(l2SquaredFloat16Float32FastAVX2F16C(&aH[0][0], &b[0], nVec))
				wantL2Vec := l2SquaredFloat16Float32Scalar(aH[0][:nVec], b[:nVec])
				assertCloseFloat32Accum(t, fmt.Sprintf("l2_512 vs scalar nVec=%d", nVec), gotL2_512, wantL2Vec)
				assertCloseFloat32Accum(t, fmt.Sprintf("l2_512 vs avx2 nVec=%d", nVec), gotL2_512, gotL2_2)

				var out512, out2 [4]float32
				dotFloat16Float32Batch4FastAVX512(&aH[0][0], &aH[1][0], &aH[2][0], &aH[3][0], &b[0], nVec, &out512[0])
				dotFloat16Float32Batch4FastAVX2F16C(&aH[0][0], &aH[1][0], &aH[2][0], &aH[3][0], &b[0], nVec, &out2[0])
				wantB4Vec := dotFloat16Float32Batch4Scalar(aH[0][:nVec], aH[1][:nVec], aH[2][:nVec], aH[3][:nVec], b[:nVec])
				for r := 0; r < 4; r++ {
					assertCloseFloat32Accum(t, fmt.Sprintf("dotB4_512[%d] vs scalar nVec=%d", r, nVec), float64(out512[r]), wantB4Vec[r])
					assertCloseFloat32Accum(t, fmt.Sprintf("dotB4_512[%d] vs avx2 nVec=%d", r, nVec), float64(out512[r]), float64(out2[r]))
				}

				l2SquaredFloat16Float32Batch4FastAVX512(&aH[0][0], &aH[1][0], &aH[2][0], &aH[3][0], &b[0], nVec, &out512[0])
				l2SquaredFloat16Float32Batch4FastAVX2F16C(&aH[0][0], &aH[1][0], &aH[2][0], &aH[3][0], &b[0], nVec, &out2[0])
				wantL2B4Vec := l2SquaredFloat16Float32Batch4Scalar(aH[0][:nVec], aH[1][:nVec], aH[2][:nVec], aH[3][:nVec], b[:nVec])
				for r := 0; r < 4; r++ {
					assertCloseFloat32Accum(t, fmt.Sprintf("l2B4_512[%d] vs scalar nVec=%d", r, nVec), float64(out512[r]), wantL2B4Vec[r])
					assertCloseFloat32Accum(t, fmt.Sprintf("l2B4_512[%d] vs avx2 nVec=%d", r, nVec), float64(out512[r]), float64(out2[r]))
				}
			}
		})
	}
}

func TestAVX512FMABFloat16Parity(t *testing.T) {
	if !bf16AMD64HasAVX512 {
		t.Skip("AVX-512F+BW+VL unavailable")
	}

	dimsList := []int{0, 1, 7, 8, 15, 16, 24, 31, 32, 40, 48, 63, 64, 72, 128, 136, 384, 768, 1536}
	rng := rand.New(rand.NewSource(51202))

	for _, dims := range dimsList {
		t.Run(fmt.Sprintf("dims_%d", dims), func(t *testing.T) {
			aBF := make([][]uint16, 4)
			for r := 0; r < 4; r++ {
				aF := make([]float32, dims)
				aBF[r] = make([]uint16, dims)
				for i := 0; i < dims; i++ {
					aF[i] = float32(rng.Float64()*2 - 1)
				}
				Float32ToBFloat16(aBF[r], aF)
			}
			b := make([]float32, dims)
			for i := 0; i < dims; i++ {
				b[i] = float32(rng.Float64()*2 - 1)
			}

			// Public Fast dispatch vs exact scalar.
			wantDot := dotBFloat16Float32Scalar(aBF[0], b)
			wantL2 := l2SquaredBFloat16Float32Scalar(aBF[0], b)
			assertCloseFloat32Accum(t, fmt.Sprintf("DotBFloat16Fast dim=%d", dims), DotBFloat16Float32Fast(aBF[0], b), wantDot)
			assertCloseFloat32Accum(t, fmt.Sprintf("L2BFloat16Fast dim=%d", dims), L2SquaredBFloat16Float32Fast(aBF[0], b), wantL2)

			wantDotB4 := dotBFloat16Float32Batch4Scalar(aBF[0], aBF[1], aBF[2], aBF[3], b)
			wantL2B4 := l2SquaredBFloat16Float32Batch4Scalar(aBF[0], aBF[1], aBF[2], aBF[3], b)
			gotDotB4 := DotBFloat16Float32Batch4Fast(aBF[0], aBF[1], aBF[2], aBF[3], b)
			gotL2B4 := L2SquaredBFloat16Float32Batch4Fast(aBF[0], aBF[1], aBF[2], aBF[3], b)
			for r := 0; r < 4; r++ {
				assertCloseFloat32Accum(t, fmt.Sprintf("DotBFloat16Batch4Fast[%d] dim=%d", r, dims), gotDotB4[r], wantDotB4[r])
				assertCloseFloat32Accum(t, fmt.Sprintf("L2BFloat16Batch4Fast[%d] dim=%d", r, dims), gotL2B4[r], wantL2B4[r])
			}

			// Direct kernel-to-kernel parity: AVX-512 vs AVX2 vs scalar on vector prefix.
			if nVec := dims &^ 7; nVec > 0 {
				got512 := float64(dotBFloat16Float32FastAVX512(&aBF[0][0], &b[0], nVec))
				got2 := float64(dotBFloat16Float32FastAVX2(&aBF[0][0], &b[0], nVec))
				want := dotBFloat16Float32Scalar(aBF[0][:nVec], b[:nVec])
				assertCloseFloat32Accum(t, fmt.Sprintf("bf16 dot512 vs scalar nVec=%d", nVec), got512, want)
				assertCloseFloat32Accum(t, fmt.Sprintf("bf16 dot512 vs avx2 nVec=%d", nVec), got512, got2)

				gotL2_512 := float64(l2SquaredBFloat16Float32FastAVX512(&aBF[0][0], &b[0], nVec))
				gotL2_2 := float64(l2SquaredBFloat16Float32FastAVX2(&aBF[0][0], &b[0], nVec))
				wantL2Vec := l2SquaredBFloat16Float32Scalar(aBF[0][:nVec], b[:nVec])
				assertCloseFloat32Accum(t, fmt.Sprintf("bf16 l2_512 vs scalar nVec=%d", nVec), gotL2_512, wantL2Vec)
				assertCloseFloat32Accum(t, fmt.Sprintf("bf16 l2_512 vs avx2 nVec=%d", nVec), gotL2_512, gotL2_2)

				var out512, out2 [4]float32
				dotBFloat16Float32Batch4FastAVX512(&aBF[0][0], &aBF[1][0], &aBF[2][0], &aBF[3][0], &b[0], nVec, &out512[0])
				dotBFloat16Float32Batch4FastAVX2(&aBF[0][0], &aBF[1][0], &aBF[2][0], &aBF[3][0], &b[0], nVec, &out2[0])
				wantB4Vec := dotBFloat16Float32Batch4Scalar(aBF[0][:nVec], aBF[1][:nVec], aBF[2][:nVec], aBF[3][:nVec], b[:nVec])
				for r := 0; r < 4; r++ {
					assertCloseFloat32Accum(t, fmt.Sprintf("bf16 dotB4_512[%d] vs scalar nVec=%d", r, nVec), float64(out512[r]), wantB4Vec[r])
					assertCloseFloat32Accum(t, fmt.Sprintf("bf16 dotB4_512[%d] vs avx2 nVec=%d", r, nVec), float64(out512[r]), float64(out2[r]))
				}

				l2SquaredBFloat16Float32Batch4FastAVX512(&aBF[0][0], &aBF[1][0], &aBF[2][0], &aBF[3][0], &b[0], nVec, &out512[0])
				l2SquaredBFloat16Float32Batch4FastAVX2(&aBF[0][0], &aBF[1][0], &aBF[2][0], &aBF[3][0], &b[0], nVec, &out2[0])
				wantL2B4Vec := l2SquaredBFloat16Float32Batch4Scalar(aBF[0][:nVec], aBF[1][:nVec], aBF[2][:nVec], aBF[3][:nVec], b[:nVec])
				for r := 0; r < 4; r++ {
					assertCloseFloat32Accum(t, fmt.Sprintf("bf16 l2B4_512[%d] vs scalar nVec=%d", r, nVec), float64(out512[r]), wantL2B4Vec[r])
					assertCloseFloat32Accum(t, fmt.Sprintf("bf16 l2B4_512[%d] vs avx2 nVec=%d", r, nVec), float64(out512[r]), float64(out2[r]))
				}
			}
		})
	}
}

func TestAVX512FMASQ4AsymL2Parity(t *testing.T) {
	if !sq4L2FastAMD64HasAVX512 {
		t.Skip("AVX-512F+BW+VL unavailable")
	}

	dimsList := []int{0, 1, 7, 8, 15, 16, 24, 31, 32, 40, 48, 63, 64, 72, 128, 136, 384, 768, 1536}
	rng := rand.New(rand.NewSource(51203))

	for _, dims := range dimsList {
		t.Run(fmt.Sprintf("dims_%d", dims), func(t *testing.T) {
			packedLen := SQ4PackedBytes(dims)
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
				codes[r] = make([]byte, packedLen)
				if dims > 0 {
					m, s := Float32ToSQ4Asymmetric(codes[r], vec)
					mins[r], scales[r] = float64(m), float64(s)
				}
			}

			// Public dispatch vs scalar.
			for r := 0; r < 4; r++ {
				want := L2SquaredSQ4AsymmetricFloat32(codes[r], dims, mins[r], scales[r], query)
				got := L2SquaredSQ4AsymmetricFloat32Fast(codes[r], dims, mins[r], scales[r], query)
				tol := math.Max(1e-5*math.Abs(want), 1e-6)
				if math.Abs(got-want) > tol {
					t.Fatalf("row=%d dims=%d Fast=%g want=%g diff=%g", r, dims, got, want, math.Abs(got-want))
				}
			}
			wantB4 := L2SquaredSQ4AsymmetricFloat32Batch4(codes[0], codes[1], codes[2], codes[3], dims, mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], query)
			gotB4 := L2SquaredSQ4AsymmetricFloat32Batch4Fast(codes[0], codes[1], codes[2], codes[3], dims, mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], query)
			for r := 0; r < 4; r++ {
				tol := math.Max(1e-5*math.Abs(wantB4[r]), 1e-6)
				if math.Abs(gotB4[r]-wantB4[r]) > tol {
					t.Fatalf("batch4 row=%d dims=%d Fast=%g want=%g diff=%g", r, dims, gotB4[r], wantB4[r], math.Abs(gotB4[r]-wantB4[r]))
				}
			}

			// Direct kernel-to-kernel parity: AVX-512 vs AVX2 vs scalar on vector prefix.
			if nVec := dims &^ 7; nVec > 0 {
				for r := 0; r < 4; r++ {
					got512 := l2SquaredSQ4AsymmetricFloat32FastAVX512(&codes[r][0], &query[0], nVec, float32(mins[r]), float32(scales[r]))
					got2 := l2SquaredSQ4AsymmetricFloat32FastAVX2(&codes[r][0], &query[0], nVec, float32(mins[r]), float32(scales[r]))
					want := l2SquaredSQ4AsymmetricFloat32Scalar(codes[r], nVec, mins[r], scales[r], query[:nVec])
					tol := math.Max(1e-5*math.Abs(want), 1e-6)
					if math.Abs(got512-want) > tol || math.Abs(got512-got2) > tol {
						t.Fatalf("row=%d nVec=%d avx512=%g avx2=%g scalar=%g", r, nVec, got512, got2, want)
					}
				}
				var out512, out2 [4]float64
				l2SquaredSQ4AsymmetricFloat32Batch4FastAVX512(&codes[0][0], &codes[1][0], &codes[2][0], &codes[3][0],
					float32(mins[0]), float32(mins[1]), float32(mins[2]), float32(mins[3]),
					float32(scales[0]), float32(scales[1]), float32(scales[2]), float32(scales[3]),
					&query[0], nVec, &out512[0])
				l2SquaredSQ4AsymmetricFloat32Batch4FastAVX2(&codes[0][0], &codes[1][0], &codes[2][0], &codes[3][0],
					float32(mins[0]), float32(mins[1]), float32(mins[2]), float32(mins[3]),
					float32(scales[0]), float32(scales[1]), float32(scales[2]), float32(scales[3]),
					&query[0], nVec, &out2[0])
				wantVec := l2SquaredSQ4AsymmetricFloat32Batch4Scalar(codes[0], codes[1], codes[2], codes[3], nVec,
					mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], query[:nVec])
				for r := 0; r < 4; r++ {
					tol := math.Max(1e-5*math.Abs(wantVec[r]), 1e-6)
					if math.Abs(out512[r]-wantVec[r]) > tol || math.Abs(out512[r]-out2[r]) > tol {
						t.Fatalf("batch4 row=%d nVec=%d avx512=%g avx2=%g scalar=%g", r, nVec, out512[r], out2[r], wantVec[r])
					}
				}
			}
		})
	}
}

func TestAVX512FMAEdgeCases(t *testing.T) {
	if !fp16AMD64HasAVX512 || !bf16AMD64HasAVX512 || !sq4L2FastAMD64HasAVX512 {
		t.Skip("AVX-512F+BW+VL+F16C unavailable")
	}

	const dims = 88 // exercises loop64/loop32 + tail16 + tail8

	t.Run("fp16_nan_inf_overflow_zero", func(t *testing.T) {
		a := make([]uint16, dims)
		b := make([]float32, dims)
		for i := 0; i < dims; i++ {
			a[i] = float32ToFloat16One(1.0)
			b[i] = 1.0
		}

		// NaN propagation
		bNaN := append([]float32(nil), b...)
		bNaN[65] = float32(math.NaN())
		if got := DotFloat16Float32Fast(a, bNaN); !math.IsNaN(got) {
			t.Fatalf("fp16 NaN single: got=%v want NaN", got)
		}
		gotB4 := DotFloat16Float32Batch4Fast(a, a, a, a, bNaN)
		for r, v := range gotB4 {
			if !math.IsNaN(v) {
				t.Fatalf("fp16 NaN batch4[%d]: got=%v want NaN", r, v)
			}
		}

		// Inf propagation
		bInf := append([]float32(nil), b...)
		bInf[17] = float32(math.Inf(1))
		if got := DotFloat16Float32Fast(a, bInf); !math.IsInf(got, 1) {
			t.Fatalf("fp16 +Inf single: got=%v want +Inf", got)
		}

		// FP32 overflow -> FP64 fallback
		bBig := make([]float32, dims)
		for i := range bBig {
			bBig[i] = 1e35
		}
		wantBig := dotFloat16Float32Scalar(a, bBig)
		gotBig := DotFloat16Float32Fast(a, bBig)
		if math.IsInf(gotBig, 0) || math.Abs(gotBig-wantBig)/wantBig > 1e-12 {
			t.Fatalf("fp16 overflow fallback: got=%g want=%g", gotBig, wantBig)
		}

		// Exact cancellation -> FP64 fallback
		bCancel := make([]float32, dims)
		for i := 0; i < dims; i += 2 {
			bCancel[i] = 1e6
			bCancel[i+1] = -1e6
		}
		if got := DotFloat16Float32Fast(a, bCancel); got != 0 {
			t.Fatalf("fp16 cancel: got=%v want 0", got)
		}
	})

	t.Run("bf16_nan_inf_overflow_zero", func(t *testing.T) {
		a := make([]uint16, dims)
		b := make([]float32, dims)
		for i := 0; i < dims; i++ {
			a[i] = float32ToBFloat16One(1.0)
			b[i] = 1.0
		}

		bNaN := append([]float32(nil), b...)
		bNaN[65] = float32(math.NaN())
		if got := DotBFloat16Float32Fast(a, bNaN); !math.IsNaN(got) {
			t.Fatalf("bf16 NaN single: got=%v want NaN", got)
		}
		gotB4 := DotBFloat16Float32Batch4Fast(a, a, a, a, bNaN)
		for r, v := range gotB4 {
			if !math.IsNaN(v) {
				t.Fatalf("bf16 NaN batch4[%d]: got=%v want NaN", r, v)
			}
		}

		bInf := append([]float32(nil), b...)
		bInf[17] = float32(math.Inf(-1))
		if got := DotBFloat16Float32Fast(a, bInf); !math.IsInf(got, -1) {
			t.Fatalf("bf16 -Inf single: got=%v want -Inf", got)
		}

		bBig := make([]float32, dims)
		for i := range bBig {
			bBig[i] = 1e35
		}
		wantBig := dotBFloat16Float32Scalar(a, bBig)
		gotBig := DotBFloat16Float32Fast(a, bBig)
		if math.IsInf(gotBig, 0) || math.Abs(gotBig-wantBig)/wantBig > 1e-12 {
			t.Fatalf("bf16 overflow fallback: got=%g want=%g", gotBig, wantBig)
		}
	})

	t.Run("sq4_asym_nan_inf_large_offset", func(t *testing.T) {
		packedLen := SQ4PackedBytes(dims)
		code := make([]byte, packedLen)
		for i := range code {
			code[i] = 0x5A
		}
		q := make([]float32, dims)
		for i := range q {
			q[i] = 1.0
		}

		// NaN query
		qNaN := append([]float32(nil), q...)
		qNaN[73] = float32(math.NaN())
		if got := L2SquaredSQ4AsymmetricFloat32Fast(code, dims, 0.0, 0.25, qNaN); !math.IsNaN(got) {
			t.Fatalf("sq4 asym NaN single: got=%v want NaN", got)
		}
		gotB4 := L2SquaredSQ4AsymmetricFloat32Batch4Fast(code, code, code, code, dims, 0, 0, 0, 0, 0.25, 0.25, 0.25, 0.25, qNaN)
		for r, v := range gotB4 {
			if !math.IsNaN(v) {
				t.Fatalf("sq4 asym NaN batch4[%d]: got=%v want NaN", r, v)
			}
		}

		// Inf query
		qInf := append([]float32(nil), q...)
		qInf[19] = float32(math.Inf(1))
		if got := L2SquaredSQ4AsymmetricFloat32Fast(code, dims, 0.0, 0.25, qInf); !math.IsInf(got, 1) {
			t.Fatalf("sq4 asym +Inf single: got=%v want +Inf", got)
		}

		// Large common offset (must trigger sq4L2AsymFastParamsSafe FP64 fallback)
		vec := make([]float32, dims)
		vec[0] = 1e8
		for i := 1; i < dims-1; i++ {
			vec[i] = 1e8 + 8
		}
		vec[dims-1] = 1e8 + 80
		qOff := append([]float32(nil), vec...)
		qOff[0] -= 8
		m32, s32 := Float32ToSQ4Asymmetric(code, vec)
		want := L2SquaredSQ4AsymmetricFloat32(code, dims, float64(m32), float64(s32), qOff)
		got := L2SquaredSQ4AsymmetricFloat32Fast(code, dims, float64(m32), float64(s32), qOff)
		if math.Abs(got-want) > 1e-6*math.Abs(want) {
			t.Fatalf("sq4 asym large-offset single: got=%g want=%g", got, want)
		}
		gotOffB4 := L2SquaredSQ4AsymmetricFloat32Batch4Fast(
			code, code, code, code, dims,
			float64(m32), float64(m32), float64(m32), float64(m32),
			float64(s32), float64(s32), float64(s32), float64(s32),
			qOff,
		)
		for r, v := range gotOffB4 {
			if math.Abs(v-want) > 1e-6*math.Abs(want) {
				t.Fatalf("sq4 asym large-offset batch4[%d]: got=%g want=%g", r, v, want)
			}
		}
	})
}

func TestAVX512FMAZeroAllocs(t *testing.T) {
	if !fp16AMD64HasAVX512 || !bf16AMD64HasAVX512 || !sq4L2FastAMD64HasAVX512 {
		t.Skip("AVX-512F+BW+VL+F16C unavailable")
	}

	const dims = 768
	a0 := make([]uint16, dims)
	a1 := make([]uint16, dims)
	a2 := make([]uint16, dims)
	a3 := make([]uint16, dims)
	b := make([]float32, dims)
	c0 := make([]byte, SQ4PackedBytes(dims))
	c1 := make([]byte, SQ4PackedBytes(dims))
	c2 := make([]byte, SQ4PackedBytes(dims))
	c3 := make([]byte, SQ4PackedBytes(dims))
	for i := 0; i < dims; i++ {
		a0[i] = float32ToFloat16One(float32(i%13) * 0.125)
		a1[i] = a0[i]
		a2[i] = a0[i]
		a3[i] = a0[i]
		b[i] = float32(i%17) * 0.125
	}

	var sink32 float32
	var out32 [4]float32
	var sink64 float64
	var out64 [4]float64

	if allocs := testing.AllocsPerRun(100, func() {
		sink32 += dotFloat16Float32FastAVX512(&a0[0], &b[0], dims)
	}); allocs != 0 {
		t.Fatalf("dotFloat16Float32FastAVX512 allocs=%v want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		dotFloat16Float32Batch4FastAVX512(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], dims, &out32[0])
	}); allocs != 0 {
		t.Fatalf("dotFloat16Float32Batch4FastAVX512 allocs=%v want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		sink32 += dotBFloat16Float32FastAVX512(&a0[0], &b[0], dims)
	}); allocs != 0 {
		t.Fatalf("dotBFloat16Float32FastAVX512 allocs=%v want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		dotBFloat16Float32Batch4FastAVX512(&a0[0], &a1[0], &a2[0], &a3[0], &b[0], dims, &out32[0])
	}); allocs != 0 {
		t.Fatalf("dotBFloat16Float32Batch4FastAVX512 allocs=%v want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		sink64 += l2SquaredSQ4AsymmetricFloat32FastAVX512(&c0[0], &b[0], dims, -1.0, 0.25)
	}); allocs != 0 {
		t.Fatalf("l2SquaredSQ4AsymmetricFloat32FastAVX512 allocs=%v want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		l2SquaredSQ4AsymmetricFloat32Batch4FastAVX512(&c0[0], &c1[0], &c2[0], &c3[0], -1, -1, -1, -1, 0.25, 0.25, 0.25, 0.25, &b[0], dims, &out64[0])
	}); allocs != 0 {
		t.Fatalf("l2SquaredSQ4AsymmetricFloat32Batch4FastAVX512 allocs=%v want 0", allocs)
	}
	_ = sink32
	_ = out32
	_ = sink64
	_ = out64
}

func BenchmarkAVX2VsAVX512FMA(b *testing.B) {
	if !fp16AMD64HasAVX512 || !bf16AMD64HasAVX512 || !sq4L2FastAMD64HasAVX512 {
		b.Skip("AVX-512F+BW+VL+F16C unavailable")
	}

	rng := rand.New(rand.NewSource(51299))
	for _, dims := range []int{128, 768, 1536} {
		q := make([]float32, dims)
		for i := range q {
			q[i] = float32(rng.NormFloat64())
		}

		fp16Rows := make([][]uint16, 4)
		bf16Rows := make([][]uint16, 4)
		sq4Rows := make([][]byte, 4)
		var mins, scales [4]float32
		for r := 0; r < 4; r++ {
			vec := make([]float32, dims)
			for i := range vec {
				vec[i] = float32(rng.NormFloat64() + 1.5)
			}
			fp16Rows[r] = make([]uint16, dims)
			bf16Rows[r] = make([]uint16, dims)
			sq4Rows[r] = make([]byte, SQ4PackedBytes(dims))
			Float32ToFloat16(fp16Rows[r], vec)
			Float32ToBFloat16(bf16Rows[r], vec)
			mins[r], scales[r] = Float32ToSQ4Asymmetric(sq4Rows[r], vec)
		}

		// DotFloat16Fast
		b.Run(fmt.Sprintf("DotFloat16Fast/single/AVX2/dims_%d", dims), func(b *testing.B) {
			var sink float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += dotFloat16Float32FastAVX2F16C(&fp16Rows[0][0], &q[0], dims)
			}
			if sink == math.MaxFloat32 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("DotFloat16Fast/single/AVX512/dims_%d", dims), func(b *testing.B) {
			var sink float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += dotFloat16Float32FastAVX512(&fp16Rows[0][0], &q[0], dims)
			}
			if sink == math.MaxFloat32 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("DotFloat16Fast/batch4/AVX2/dims_%d", dims), func(b *testing.B) {
			var out [4]float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dotFloat16Float32Batch4FastAVX2F16C(&fp16Rows[0][0], &fp16Rows[1][0], &fp16Rows[2][0], &fp16Rows[3][0], &q[0], dims, &out[0])
			}
			if out[0] == math.MaxFloat32 {
				b.Fatal(out)
			}
		})
		b.Run(fmt.Sprintf("DotFloat16Fast/batch4/AVX512/dims_%d", dims), func(b *testing.B) {
			var out [4]float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dotFloat16Float32Batch4FastAVX512(&fp16Rows[0][0], &fp16Rows[1][0], &fp16Rows[2][0], &fp16Rows[3][0], &q[0], dims, &out[0])
			}
			if out[0] == math.MaxFloat32 {
				b.Fatal(out)
			}
		})

		// DotBFloat16Fast
		b.Run(fmt.Sprintf("DotBFloat16Fast/single/AVX2/dims_%d", dims), func(b *testing.B) {
			var sink float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += dotBFloat16Float32FastAVX2(&bf16Rows[0][0], &q[0], dims)
			}
			if sink == math.MaxFloat32 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("DotBFloat16Fast/single/AVX512/dims_%d", dims), func(b *testing.B) {
			var sink float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += dotBFloat16Float32FastAVX512(&bf16Rows[0][0], &q[0], dims)
			}
			if sink == math.MaxFloat32 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("DotBFloat16Fast/batch4/AVX2/dims_%d", dims), func(b *testing.B) {
			var out [4]float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dotBFloat16Float32Batch4FastAVX2(&bf16Rows[0][0], &bf16Rows[1][0], &bf16Rows[2][0], &bf16Rows[3][0], &q[0], dims, &out[0])
			}
			if out[0] == math.MaxFloat32 {
				b.Fatal(out)
			}
		})
		b.Run(fmt.Sprintf("DotBFloat16Fast/batch4/AVX512/dims_%d", dims), func(b *testing.B) {
			var out [4]float32
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dotBFloat16Float32Batch4FastAVX512(&bf16Rows[0][0], &bf16Rows[1][0], &bf16Rows[2][0], &bf16Rows[3][0], &q[0], dims, &out[0])
			}
			if out[0] == math.MaxFloat32 {
				b.Fatal(out)
			}
		})

		// L2SquaredSQ4AsymFast
		b.Run(fmt.Sprintf("L2SQ4AsymFast/single/AVX2/dims_%d", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += l2SquaredSQ4AsymmetricFloat32FastAVX2(&sq4Rows[0][0], &q[0], dims, mins[0], scales[0])
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("L2SQ4AsymFast/single/AVX512/dims_%d", dims), func(b *testing.B) {
			var sink float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += l2SquaredSQ4AsymmetricFloat32FastAVX512(&sq4Rows[0][0], &q[0], dims, mins[0], scales[0])
			}
			if sink == math.MaxFloat64 {
				b.Fatal(sink)
			}
		})
		b.Run(fmt.Sprintf("L2SQ4AsymFast/batch4/AVX2/dims_%d", dims), func(b *testing.B) {
			var out [4]float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				l2SquaredSQ4AsymmetricFloat32Batch4FastAVX2(&sq4Rows[0][0], &sq4Rows[1][0], &sq4Rows[2][0], &sq4Rows[3][0],
					mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], &q[0], dims, &out[0])
			}
			if out[0] == math.MaxFloat64 {
				b.Fatal(out)
			}
		})
		b.Run(fmt.Sprintf("L2SQ4AsymFast/batch4/AVX512/dims_%d", dims), func(b *testing.B) {
			var out [4]float64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				l2SquaredSQ4AsymmetricFloat32Batch4FastAVX512(&sq4Rows[0][0], &sq4Rows[1][0], &sq4Rows[2][0], &sq4Rows[3][0],
					mins[0], mins[1], mins[2], mins[3], scales[0], scales[1], scales[2], scales[3], &q[0], dims, &out[0])
			}
			if out[0] == math.MaxFloat64 {
				b.Fatal(out)
			}
		})
	}
}
