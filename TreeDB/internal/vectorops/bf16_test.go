package vectorops

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestBFloat16ExhaustiveConversionParity(t *testing.T) {
	allBF := make([]uint16, 65536)
	for i := range allBF {
		allBF[i] = uint16(i)
	}

	gotF32 := make([]float32, len(allBF))
	wantF32 := make([]float32, len(allBF))
	BFloat16ToFloat32(gotF32, allBF)
	bfloat16ToFloat32Scalar(wantF32, allBF)

	for i := range allBF {
		gb := math.Float32bits(gotF32[i])
		wb := math.Float32bits(wantF32[i])
		if gb != wb {
			t.Fatalf("BFloat16ToFloat32(0x%04x): got bits 0x%08x, want 0x%08x", allBF[i], gb, wb)
		}
	}

	gotRT := make([]uint16, len(allBF))
	wantRT := make([]uint16, len(allBF))
	Float32ToBFloat16(gotRT, gotF32)
	float32ToBFloat16Scalar(wantRT, gotF32)

	for i, bf := range allBF {
		if gotRT[i] != wantRT[i] {
			t.Fatalf("Float32ToBFloat16(BFloat16ToFloat32(0x%04x)): got 0x%04x, want 0x%04x", bf, gotRT[i], wantRT[i])
		}
		isNaN := (bf & 0x7fff) > 0x7f80
		if !isNaN && gotRT[i] != bf {
			t.Fatalf("BFloat16 round-trip non-NaN 0x%04x -> %v -> 0x%04x", bf, gotF32[i], gotRT[i])
		}
		if isNaN && (gotRT[i]&0x7fff) <= 0x7f80 {
			t.Fatalf("BFloat16 round-trip NaN 0x%04x did not remain NaN: 0x%04x", bf, gotRT[i])
		}
	}
}

func TestFloat32ToBFloat16EdgeCasesAndRNE(t *testing.T) {
	edgeBits := []uint32{
		0x00000000, // +0.0
		0x80000000, // -0.0
		0x00000001, // tiny subnormal -> +0.0
		0x00008000, // exact tie between 0x0000 and 0x0001 (even=0 -> 0x0000)
		0x00008001, // just above tie -> 0x0001
		0x00018000, // exact tie (odd=1 -> 0x0002)
		0x3f800000, // 1.0 -> 0x3f80
		0xbf800000, // -1.0 -> 0xbf80
		0x3f807fff, // below tie -> 0x3f80
		0x3f808000, // exact tie (even -> 0x3f80)
		0x3f808001, // above tie -> 0x3f81
		0x3f818000, // exact tie (odd -> 0x3f82)
		0x7f7f7fff, // max finite bf16 without rounding up -> 0x7f7f
		0x7f7f8000, // exact tie (odd=0x7f7f -> overflows to +Inf 0x7f80)
		0xff7f8000, // negative overflow -> -Inf 0xff80
		0x7f7fffff, // max float32 -> +Inf 0x7f80
		0x7f800000, // +Inf -> 0x7f80
		0xff800000, // -Inf -> 0xff80
		0x7fc00000, // +qNaN -> 0x7fc0
		0xffc00001, // -qNaN -> 0xffc0
		0x7f800001, // +sNaN (low bit only!) -> must quieten to 0x7fc0 (NaN, not Inf)
		0xff800001, // -sNaN (low bit only!) -> must quieten to 0xffc0 (NaN, not -Inf)
	}

	rng := rand.New(rand.NewSource(65002))
	src := make([]float32, 0, len(edgeBits)+500)
	for _, b := range edgeBits {
		src = append(src, math.Float32frombits(b))
	}
	for i := 0; i < 500; i++ {
		src = append(src, float32(rng.NormFloat64()*1000))
	}

	for _, n := range []int{0, 1, 3, 4, 7, 8, 9, 15, 16, 17, 31, len(src)} {
		got := make([]uint16, n)
		want := make([]uint16, n)
		Float32ToBFloat16(got, src[:n])
		float32ToBFloat16Scalar(want, src[:n])
		for i := 0; i < n; i++ {
			if got[i] != want[i] {
				t.Fatalf("len=%d idx=%d src=0x%08x (%v): got 0x%04x, want 0x%04x",
					n, i, math.Float32bits(src[i]), src[i], got[i], want[i])
			}
		}
	}
}

func TestBFloat16DistanceParityAllLengths(t *testing.T) {
	dimsList := []int{0, 1, 3, 4, 5, 7, 8, 15, 16, 31, 64, 128, 384, 768, 1536}
	rng := rand.New(rand.NewSource(65003))

	for _, dims := range dimsList {
		aF := make([][]float32, 4)
		aBF := make([][]uint16, 4)
		for r := 0; r < 4; r++ {
			aF[r] = make([]float32, dims)
			aBF[r] = make([]uint16, dims)
			for i := 0; i < dims; i++ {
				aF[r][i] = float32(rng.Float64()*2 - 1)
			}
			Float32ToBFloat16(aBF[r], aF[r])
		}
		b := make([]float32, dims)
		for i := 0; i < dims; i++ {
			b[i] = float32(rng.Float64()*2 - 1)
		}

		// Single-vector Dot
		gotDot := DotBFloat16Float32(aBF[0], b)
		wantDot := dotBFloat16Float32Scalar(aBF[0], b)
		assertCloseFloat64(t, fmt.Sprintf("DotBFloat16 dim=%d", dims), gotDot, wantDot)

		// Single-vector L2Squared
		gotL2 := L2SquaredBFloat16Float32(aBF[0], b)
		wantL2 := l2SquaredBFloat16Float32Scalar(aBF[0], b)
		assertCloseFloat64(t, fmt.Sprintf("L2BFloat16 dim=%d", dims), gotL2, wantL2)

		// Batch4 Dot
		gotDotB4 := DotBFloat16Float32Batch4(aBF[0], aBF[1], aBF[2], aBF[3], b)
		wantDotB4 := dotBFloat16Float32Batch4Scalar(aBF[0], aBF[1], aBF[2], aBF[3], b)
		for r := 0; r < 4; r++ {
			assertCloseFloat64(t, fmt.Sprintf("DotBFloat16Batch4[%d] dim=%d", r, dims), gotDotB4[r], wantDotB4[r])
		}

		// Batch4 L2Squared
		gotL2B4 := L2SquaredBFloat16Float32Batch4(aBF[0], aBF[1], aBF[2], aBF[3], b)
		wantL2B4 := l2SquaredBFloat16Float32Batch4Scalar(aBF[0], aBF[1], aBF[2], aBF[3], b)
		for r := 0; r < 4; r++ {
			assertCloseFloat64(t, fmt.Sprintf("L2BFloat16Batch4[%d] dim=%d", r, dims), gotL2B4[r], wantL2B4[r])
		}

		// Fast FP32-accumulated variants
		assertCloseFloat32Accum(t, fmt.Sprintf("DotBFloat16Fast dim=%d", dims), DotBFloat16Float32Fast(aBF[0], b), wantDot)
		assertCloseFloat32Accum(t, fmt.Sprintf("L2BFloat16Fast dim=%d", dims), L2SquaredBFloat16Float32Fast(aBF[0], b), wantL2)
		gotDotB4Fast := DotBFloat16Float32Batch4Fast(aBF[0], aBF[1], aBF[2], aBF[3], b)
		gotL2B4Fast := L2SquaredBFloat16Float32Batch4Fast(aBF[0], aBF[1], aBF[2], aBF[3], b)
		for r := 0; r < 4; r++ {
			assertCloseFloat32Accum(t, fmt.Sprintf("DotBFloat16Batch4Fast[%d] dim=%d", r, dims), gotDotB4Fast[r], wantDotB4[r])
			assertCloseFloat32Accum(t, fmt.Sprintf("L2BFloat16Batch4Fast[%d] dim=%d", r, dims), gotL2B4Fast[r], wantL2B4[r])
		}
	}
}

func TestBFloat16Panics(t *testing.T) {
	assertPanics(t, "Float32ToBFloat16 short dst", func() {
		Float32ToBFloat16(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "BFloat16ToFloat32 short dst", func() {
		BFloat16ToFloat32(make([]float32, 3), make([]uint16, 4))
	})
	assertPanics(t, "DotBFloat16Float32 mismatch", func() {
		DotBFloat16Float32(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "L2SquaredBFloat16Float32 mismatch", func() {
		L2SquaredBFloat16Float32(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "DotBFloat16Float32Batch4 mismatch", func() {
		DotBFloat16Float32Batch4(make([]uint16, 4), make([]uint16, 3), make([]uint16, 4), make([]uint16, 4), make([]float32, 4))
	})
	assertPanics(t, "L2SquaredBFloat16Float32Batch4 mismatch", func() {
		L2SquaredBFloat16Float32Batch4(make([]uint16, 4), make([]uint16, 4), make([]uint16, 3), make([]uint16, 4), make([]float32, 4))
	})
	assertPanics(t, "DotBFloat16Float32Fast mismatch", func() {
		DotBFloat16Float32Fast(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "L2SquaredBFloat16Float32Fast mismatch", func() {
		L2SquaredBFloat16Float32Fast(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "DotBFloat16Float32Batch4Fast mismatch", func() {
		DotBFloat16Float32Batch4Fast(make([]uint16, 4), make([]uint16, 3), make([]uint16, 4), make([]uint16, 4), make([]float32, 4))
	})
	assertPanics(t, "L2SquaredBFloat16Float32Batch4Fast mismatch", func() {
		L2SquaredBFloat16Float32Batch4Fast(make([]uint16, 4), make([]uint16, 4), make([]uint16, 3), make([]uint16, 4), make([]float32, 4))
	})
}

func TestBFloat16ZeroAllocs(t *testing.T) {
	const dims = 131 // non-multiple of 8 to exercise both SIMD and tail
	srcF32 := make([]float32, dims)
	dstF32 := make([]float32, dims)
	a0 := make([]uint16, dims)
	a1 := make([]uint16, dims)
	a2 := make([]uint16, dims)
	a3 := make([]uint16, dims)
	for i := range srcF32 {
		srcF32[i] = float32(i%17) * 0.125
	}

	if allocs := testing.AllocsPerRun(50, func() { Float32ToBFloat16(a0, srcF32) }); allocs != 0 {
		t.Fatalf("Float32ToBFloat16 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { BFloat16ToFloat32(dstF32, a0) }); allocs != 0 {
		t.Fatalf("BFloat16ToFloat32 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = DotBFloat16Float32(a0, srcF32) }); allocs != 0 {
		t.Fatalf("DotBFloat16Float32 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = L2SquaredBFloat16Float32(a0, srcF32) }); allocs != 0 {
		t.Fatalf("L2SquaredBFloat16Float32 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = DotBFloat16Float32Batch4(a0, a1, a2, a3, srcF32) }); allocs != 0 {
		t.Fatalf("DotBFloat16Float32Batch4 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = L2SquaredBFloat16Float32Batch4(a0, a1, a2, a3, srcF32) }); allocs != 0 {
		t.Fatalf("L2SquaredBFloat16Float32Batch4 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = DotBFloat16Float32Fast(a0, srcF32) }); allocs != 0 {
		t.Fatalf("DotBFloat16Float32Fast allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = L2SquaredBFloat16Float32Fast(a0, srcF32) }); allocs != 0 {
		t.Fatalf("L2SquaredBFloat16Float32Fast allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = DotBFloat16Float32Batch4Fast(a0, a1, a2, a3, srcF32) }); allocs != 0 {
		t.Fatalf("DotBFloat16Float32Batch4Fast allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = L2SquaredBFloat16Float32Batch4Fast(a0, a1, a2, a3, srcF32) }); allocs != 0 {
		t.Fatalf("L2SquaredBFloat16Float32Batch4Fast allocs=%v, want 0", allocs)
	}
}

var (
	benchBF16SinkF64 float64
	benchBF16SinkB4  [4]float64
)

func BenchmarkBFloat16Conversions(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		src := make([]float32, dims)
		bf := make([]uint16, dims)
		dst := make([]float32, dims)
		rng := rand.New(rand.NewSource(int64(dims + 200)))
		for i := range src {
			src[i] = float32(rng.Float64()*2 - 1)
		}
		Float32ToBFloat16(bf, src)

		b.Run(fmt.Sprintf("F32ToBF16/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			for i := 0; i < b.N; i++ {
				Float32ToBFloat16(bf, src)
			}
		})
		b.Run(fmt.Sprintf("F32ToBF16/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			for i := 0; i < b.N; i++ {
				float32ToBFloat16Scalar(bf, src)
			}
		})
		b.Run(fmt.Sprintf("BF16ToF32/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			for i := 0; i < b.N; i++ {
				BFloat16ToFloat32(dst, bf)
			}
		})
		b.Run(fmt.Sprintf("BF16ToF32/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			for i := 0; i < b.N; i++ {
				bfloat16ToFloat32Scalar(dst, bf)
			}
		})
	}
}

func BenchmarkBFloat16Distances(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		rng := rand.New(rand.NewSource(int64(dims + 300)))
		q := make([]float32, dims)
		for i := range q {
			q[i] = float32(rng.Float64()*2 - 1)
		}
		rows := make([][]uint16, 4)
		tmp := make([]float32, dims)
		for r := range rows {
			rows[r] = make([]uint16, dims)
			for i := range tmp {
				tmp[i] = float32(rng.Float64()*2 - 1)
			}
			Float32ToBFloat16(rows[r], tmp)
		}

		b.Run(fmt.Sprintf("Dot/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = DotBFloat16Float32(rows[0], q)
			}
			benchBF16SinkF64 = s
		})
		b.Run(fmt.Sprintf("Dot/Fast/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = DotBFloat16Float32Fast(rows[0], q)
			}
			benchBF16SinkF64 = s
		})
		b.Run(fmt.Sprintf("Dot/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = dotBFloat16Float32Scalar(rows[0], q)
			}
			benchBF16SinkF64 = s
		})
		b.Run(fmt.Sprintf("L2Squared/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = L2SquaredBFloat16Float32(rows[0], q)
			}
			benchBF16SinkF64 = s
		})
		b.Run(fmt.Sprintf("L2Squared/Fast/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = L2SquaredBFloat16Float32Fast(rows[0], q)
			}
			benchBF16SinkF64 = s
		})
		b.Run(fmt.Sprintf("L2Squared/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = l2SquaredBFloat16Float32Scalar(rows[0], q)
			}
			benchBF16SinkF64 = s
		})
		b.Run(fmt.Sprintf("DotBatch4/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = DotBFloat16Float32Batch4(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchBF16SinkB4 = s
		})
		b.Run(fmt.Sprintf("DotBatch4/Fast/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = DotBFloat16Float32Batch4Fast(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchBF16SinkB4 = s
		})
		b.Run(fmt.Sprintf("DotBatch4/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = dotBFloat16Float32Batch4Scalar(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchBF16SinkB4 = s
		})
		b.Run(fmt.Sprintf("L2SquaredBatch4/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = L2SquaredBFloat16Float32Batch4(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchBF16SinkB4 = s
		})
		b.Run(fmt.Sprintf("L2SquaredBatch4/Fast/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = L2SquaredBFloat16Float32Batch4Fast(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchBF16SinkB4 = s
		})
		b.Run(fmt.Sprintf("L2SquaredBatch4/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = l2SquaredBFloat16Float32Batch4Scalar(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchBF16SinkB4 = s
		})
	}
}

func TestBFloat16FiniteOutsideFP32Range(t *testing.T) {
	// BF16 shares float32's exponent range (up to ~3.39e38), so 1e20 * 1e20 = 1e40
	// overflows FP32 to +Inf while remaining finite in float64.
	for _, n := range []int{4, 5, 8, 11, 16, 23} {
		aF32 := make([]float32, n)
		b := make([]float32, n)
		aCancel := make([]float32, n)
		for i := 0; i < n; i++ {
			aF32[i] = 1e20
			b[i] = 1e20
			if i%2 == 0 {
				aCancel[i] = 1e20
			} else {
				aCancel[i] = -1e20
			}
		}
		a := make([]uint16, n)
		ac := make([]uint16, n)
		Float32ToBFloat16(a, aF32)
		Float32ToBFloat16(ac, aCancel)

		gotDot := DotBFloat16Float32(a, b)
		wantDot := dotBFloat16Float32Scalar(a, b)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBFloat16Float32", n), gotDot, wantDot)

		// Cancelling +Inf/-Inf in FP32 must still match exact FP64 result.
		gotCancel := DotBFloat16Float32(ac, b)
		wantCancel := dotBFloat16Float32Scalar(ac, b)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBFloat16Float32(cancel)", n), gotCancel, wantCancel)

		gotL2 := L2SquaredBFloat16Float32(ac, b)
		wantL2 := l2SquaredBFloat16Float32Scalar(ac, b)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2SquaredBFloat16Float32", n), gotL2, wantL2)

		gotDot4 := DotBFloat16Float32Batch4(a, ac, a, ac, b)
		wantDot4 := dotBFloat16Float32Batch4Scalar(a, ac, a, ac, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBatch4[%d]", n, lane), gotDot4[lane], wantDot4[lane])
		}

		gotL24 := L2SquaredBFloat16Float32Batch4(a, ac, a, ac, b)
		wantL24 := l2SquaredBFloat16Float32Batch4Scalar(a, ac, a, ac, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Batch4[%d]", n, lane), gotL24[lane], wantL24[lane])
		}

		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBFloat16Float32Fast", n), DotBFloat16Float32Fast(a, b), wantDot)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBFloat16Float32Fast(cancel)", n), DotBFloat16Float32Fast(ac, b), wantCancel)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2SquaredBFloat16Float32Fast", n), L2SquaredBFloat16Float32Fast(ac, b), wantL2)
		gotDot4Fast := DotBFloat16Float32Batch4Fast(a, ac, a, ac, b)
		gotL24Fast := L2SquaredBFloat16Float32Batch4Fast(a, ac, a, ac, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBatch4Fast[%d]", n, lane), gotDot4Fast[lane], wantDot4[lane])
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Batch4Fast[%d]", n, lane), gotL24Fast[lane], wantL24[lane])
		}
	}
}

func TestBFloat16UnderflowOutsideFP32Range(t *testing.T) {
	// BF16 shares float32's exponent range, so 1e-30 * 1e-30 ≈ 1e-60 and
	// (0 - 1e-30)^2 = 1e-60 underflow to 0 in FP32 while remaining exact in float64.
	for _, n := range []int{4, 5, 8, 11, 16, 23} {
		aF32 := make([]float32, n)
		b := make([]float32, n)
		for i := 0; i < n; i++ {
			aF32[i] = 1e-30
			b[i] = 1e-30
		}
		a := make([]uint16, n)
		aZero := make([]uint16, n)
		Float32ToBFloat16(a, aF32)

		gotDot := DotBFloat16Float32(a, b)
		wantDot := dotBFloat16Float32Scalar(a, b)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBFloat16Underflow", n), gotDot, wantDot)

		gotL2 := L2SquaredBFloat16Float32(aZero, b)
		wantL2 := l2SquaredBFloat16Float32Scalar(aZero, b)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2BFloat16Underflow", n), gotL2, wantL2)

		gotDot4 := DotBFloat16Float32Batch4(a, aZero, a, aZero, b)
		wantDot4 := dotBFloat16Float32Batch4Scalar(a, aZero, a, aZero, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBatch4Underflow[%d]", n, lane), gotDot4[lane], wantDot4[lane])
		}

		gotL24 := L2SquaredBFloat16Float32Batch4(aZero, a, aZero, a, b)
		wantL24 := l2SquaredBFloat16Float32Batch4Scalar(aZero, a, aZero, a, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Batch4Underflow[%d]", n, lane), gotL24[lane], wantL24[lane])
		}

		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBFloat16UnderflowFast", n), DotBFloat16Float32Fast(a, b), wantDot)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2BFloat16UnderflowFast", n), L2SquaredBFloat16Float32Fast(aZero, b), wantL2)
		gotDot4Fast := DotBFloat16Float32Batch4Fast(a, aZero, a, aZero, b)
		gotL24Fast := L2SquaredBFloat16Float32Batch4Fast(aZero, a, aZero, a, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBatch4UnderflowFast[%d]", n, lane), gotDot4Fast[lane], wantDot4[lane])
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Batch4UnderflowFast[%d]", n, lane), gotL24Fast[lane], wantL24[lane])
		}
	}
}
