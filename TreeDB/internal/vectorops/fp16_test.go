package vectorops

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestFloat16ExhaustiveConversionParity(t *testing.T) {
	allH := make([]uint16, 65536)
	for i := range allH {
		allH[i] = uint16(i)
	}

	gotF32 := make([]float32, len(allH))
	wantF32 := make([]float32, len(allH))
	Float16ToFloat32(gotF32, allH)
	float16ToFloat32Scalar(wantF32, allH)

	for i := range allH {
		gb := math.Float32bits(gotF32[i])
		wb := math.Float32bits(wantF32[i])
		if gb != wb {
			t.Fatalf("Float16ToFloat32(0x%04x): got bits 0x%08x (%v), want 0x%08x (%v)", allH[i], gb, gotF32[i], wb, wantF32[i])
		}
	}

	// Round-trip all non-NaN values back to uint16 and verify bit-exact match.
	gotRT := make([]uint16, len(allH))
	wantRT := make([]uint16, len(allH))
	Float32ToFloat16(gotRT, gotF32)
	float32ToFloat16Scalar(wantRT, gotF32)

	for i, h := range allH {
		if gotRT[i] != wantRT[i] {
			t.Fatalf("Float32ToFloat16(Float16ToFloat32(0x%04x)): got 0x%04x, want 0x%04x", h, gotRT[i], wantRT[i])
		}
		exp := (h >> 10) & 0x1f
		mant := h & 0x03ff
		isNaN := exp == 0x1f && mant != 0
		if !isNaN && gotRT[i] != h {
			t.Fatalf("Float16 round-trip non-NaN 0x%04x -> %v -> 0x%04x", h, gotF32[i], gotRT[i])
		}
		if isNaN {
			rtExp := (gotRT[i] >> 10) & 0x1f
			rtMant := gotRT[i] & 0x03ff
			if rtExp != 0x1f || rtMant == 0 {
				t.Fatalf("Float16 round-trip NaN 0x%04x did not remain NaN: 0x%04x", h, gotRT[i])
			}
		}
	}
}

func TestFloat32ToFloat16EdgeCasesAndRNE(t *testing.T) {
	// Representative edge values: zeros, subnormals, exact RNE ties, overflow, underflow, Inf, NaN.
	edgeBits := []uint32{
		0x00000000, // +0.0
		0x80000000, // -0.0
		0x33000000, // 2^-25 exact tie between 0 and smallest subnormal (even=0 -> 0)
		0x33000001, // just above 2^-25 -> smallest subnormal 0x0001
		0x33800000, // 2^-24 = smallest subnormal 0x0001
		0x33c00000, // 1.5 * 2^-24 exact tie (odd=1 -> rounds to 0x0002)
		0x34000000, // 2 * 2^-24 = 0x0002
		0x34400000, // 2.5 * 2^-24 exact tie (even=2 -> stays 0x0002)
		0x387fe000, // largest subnormal 0x03ff
		0x387ff000, // exact tie between largest subnormal 0x03ff and smallest normal 0x0400 -> 0x0400
		0x38800000, // smallest normal 2^-14 = 0x0400
		0x3f800000, // 1.0 = 0x3c00
		0xbf800000, // -1.0 = 0xbc00
		0x3f801000, // 1.0 + 0.5 ULP (even -> 0x3c00)
		0x3f801001, // 1.0 + >0.5 ULP -> 0x3c01
		0x3f803000, // 1.0 + 1.5 ULP (odd -> 0x3c02)
		0x477fe000, // max finite fp16 = 65504.0 = 0x7bff
		0x477fefff, // just below tie -> 0x7bff
		0x477ff000, // exact tie above max finite (odd -> overflows to +Inf 0x7c00)
		0xc77ff000, // negative overflow -> -Inf 0xfc00
		0x47800000, // 65536.0 -> +Inf
		0x7f7fffff, // max float32 -> +Inf
		0x7f800000, // +Inf
		0xff800000, // -Inf
		0x7fc00000, // +qNaN
		0xffc00001, // -qNaN with payload
		0x7f800001, // +sNaN (minimum payload)
		0x7fa02000, // +sNaN with upper payload bits
		0x00000001, // float32 subnormal -> +0.0
		0x80000001, // -float32 subnormal -> -0.0
	}

	// Also add 500 random values across full dynamic range.
	rng := rand.New(rand.NewSource(6500))
	src := make([]float32, 0, len(edgeBits)+500)
	for _, b := range edgeBits {
		src = append(src, math.Float32frombits(b))
	}
	for i := 0; i < 500; i++ {
		src = append(src, float32(rng.NormFloat64()*100))
	}

	for _, n := range []int{0, 1, 3, 7, 8, 9, 15, 16, 17, 31, len(src)} {
		got := make([]uint16, n)
		want := make([]uint16, n)
		Float32ToFloat16(got, src[:n])
		float32ToFloat16Scalar(want, src[:n])
		for i := 0; i < n; i++ {
			if got[i] != want[i] {
				t.Fatalf("len=%d idx=%d src=0x%08x (%v): got 0x%04x, want 0x%04x",
					n, i, math.Float32bits(src[i]), src[i], got[i], want[i])
			}
		}
	}
}

func TestFloat16DistanceParityAllLengths(t *testing.T) {
	dimsList := []int{0, 1, 3, 4, 5, 7, 8, 15, 16, 31, 64, 128, 384, 768, 1536}
	rng := rand.New(rand.NewSource(65001))

	for _, dims := range dimsList {
		aF := make([][]float32, 4)
		aH := make([][]uint16, 4)
		for r := 0; r < 4; r++ {
			aF[r] = make([]float32, dims)
			aH[r] = make([]uint16, dims)
			for i := 0; i < dims; i++ {
				aF[r][i] = float32(rng.Float64()*2 - 1)
			}
			Float32ToFloat16(aH[r], aF[r])
		}
		b := make([]float32, dims)
		for i := 0; i < dims; i++ {
			b[i] = float32(rng.Float64()*2 - 1)
		}

		// Single-vector Dot
		gotDot := DotFloat16Float32(aH[0], b)
		wantDot := dotFloat16Float32Scalar(aH[0], b)
		assertCloseFloat64(t, fmt.Sprintf("DotFloat16 dim=%d", dims), gotDot, wantDot)

		// Single-vector L2Squared
		gotL2 := L2SquaredFloat16Float32(aH[0], b)
		wantL2 := l2SquaredFloat16Float32Scalar(aH[0], b)
		assertCloseFloat64(t, fmt.Sprintf("L2Float16 dim=%d", dims), gotL2, wantL2)

		// Batch4 Dot
		gotDotB4 := DotFloat16Float32Batch4(aH[0], aH[1], aH[2], aH[3], b)
		wantDotB4 := dotFloat16Float32Batch4Scalar(aH[0], aH[1], aH[2], aH[3], b)
		for r := 0; r < 4; r++ {
			assertCloseFloat64(t, fmt.Sprintf("DotFloat16Batch4[%d] dim=%d", r, dims), gotDotB4[r], wantDotB4[r])
		}

		// Batch4 L2Squared
		gotL2B4 := L2SquaredFloat16Float32Batch4(aH[0], aH[1], aH[2], aH[3], b)
		wantL2B4 := l2SquaredFloat16Float32Batch4Scalar(aH[0], aH[1], aH[2], aH[3], b)
		for r := 0; r < 4; r++ {
			assertCloseFloat64(t, fmt.Sprintf("L2Float16Batch4[%d] dim=%d", r, dims), gotL2B4[r], wantL2B4[r])
		}

		// Fast FP32-accumulated variants
		assertCloseFloat32Accum(t, fmt.Sprintf("DotFloat16Fast dim=%d", dims), DotFloat16Float32Fast(aH[0], b), wantDot)
		assertCloseFloat32Accum(t, fmt.Sprintf("L2Float16Fast dim=%d", dims), L2SquaredFloat16Float32Fast(aH[0], b), wantL2)
		gotDotB4Fast := DotFloat16Float32Batch4Fast(aH[0], aH[1], aH[2], aH[3], b)
		gotL2B4Fast := L2SquaredFloat16Float32Batch4Fast(aH[0], aH[1], aH[2], aH[3], b)
		for r := 0; r < 4; r++ {
			assertCloseFloat32Accum(t, fmt.Sprintf("DotFloat16Batch4Fast[%d] dim=%d", r, dims), gotDotB4Fast[r], wantDotB4[r])
			assertCloseFloat32Accum(t, fmt.Sprintf("L2Float16Batch4Fast[%d] dim=%d", r, dims), gotL2B4Fast[r], wantL2B4[r])
		}
	}
}

func TestFloat16Panics(t *testing.T) {
	assertPanics(t, "Float32ToFloat16 short dst", func() {
		Float32ToFloat16(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "Float16ToFloat32 short dst", func() {
		Float16ToFloat32(make([]float32, 3), make([]uint16, 4))
	})
	assertPanics(t, "DotFloat16Float32 mismatch", func() {
		DotFloat16Float32(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "L2SquaredFloat16Float32 mismatch", func() {
		L2SquaredFloat16Float32(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "DotFloat16Float32Batch4 mismatch", func() {
		DotFloat16Float32Batch4(make([]uint16, 4), make([]uint16, 3), make([]uint16, 4), make([]uint16, 4), make([]float32, 4))
	})
	assertPanics(t, "L2SquaredFloat16Float32Batch4 mismatch", func() {
		L2SquaredFloat16Float32Batch4(make([]uint16, 4), make([]uint16, 4), make([]uint16, 3), make([]uint16, 4), make([]float32, 4))
	})
	assertPanics(t, "DotFloat16Float32Fast mismatch", func() {
		DotFloat16Float32Fast(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "L2SquaredFloat16Float32Fast mismatch", func() {
		L2SquaredFloat16Float32Fast(make([]uint16, 3), make([]float32, 4))
	})
	assertPanics(t, "DotFloat16Float32Batch4Fast mismatch", func() {
		DotFloat16Float32Batch4Fast(make([]uint16, 4), make([]uint16, 3), make([]uint16, 4), make([]uint16, 4), make([]float32, 4))
	})
	assertPanics(t, "L2SquaredFloat16Float32Batch4Fast mismatch", func() {
		L2SquaredFloat16Float32Batch4Fast(make([]uint16, 4), make([]uint16, 4), make([]uint16, 3), make([]uint16, 4), make([]float32, 4))
	})
}

func TestFloat16ZeroAllocs(t *testing.T) {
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

	if allocs := testing.AllocsPerRun(50, func() { Float32ToFloat16(a0, srcF32) }); allocs != 0 {
		t.Fatalf("Float32ToFloat16 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { Float16ToFloat32(dstF32, a0) }); allocs != 0 {
		t.Fatalf("Float16ToFloat32 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = DotFloat16Float32(a0, srcF32) }); allocs != 0 {
		t.Fatalf("DotFloat16Float32 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = L2SquaredFloat16Float32(a0, srcF32) }); allocs != 0 {
		t.Fatalf("L2SquaredFloat16Float32 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = DotFloat16Float32Batch4(a0, a1, a2, a3, srcF32) }); allocs != 0 {
		t.Fatalf("DotFloat16Float32Batch4 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = L2SquaredFloat16Float32Batch4(a0, a1, a2, a3, srcF32) }); allocs != 0 {
		t.Fatalf("L2SquaredFloat16Float32Batch4 allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = DotFloat16Float32Fast(a0, srcF32) }); allocs != 0 {
		t.Fatalf("DotFloat16Float32Fast allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = L2SquaredFloat16Float32Fast(a0, srcF32) }); allocs != 0 {
		t.Fatalf("L2SquaredFloat16Float32Fast allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = DotFloat16Float32Batch4Fast(a0, a1, a2, a3, srcF32) }); allocs != 0 {
		t.Fatalf("DotFloat16Float32Batch4Fast allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() { _ = L2SquaredFloat16Float32Batch4Fast(a0, a1, a2, a3, srcF32) }); allocs != 0 {
		t.Fatalf("L2SquaredFloat16Float32Batch4Fast allocs=%v, want 0", allocs)
	}
}

func assertCloseFloat32Accum(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.IsNaN(got) || math.IsNaN(want) {
		t.Fatalf("%s: unexpected NaN (got=%v want=%v)", name, got, want)
	}
	diff := math.Abs(got - want)
	tol := 1e-4 + 1e-5*math.Abs(want)
	if diff > tol {
		t.Fatalf("%s: got=%.17g want=%.17g diff=%.3e tol=%.3e", name, got, want, diff, tol)
	}
}

func assertCloseFloat64(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.IsNaN(got) || math.IsNaN(want) {
		t.Fatalf("%s: unexpected NaN (got=%v want=%v)", name, got, want)
	}
	diff := math.Abs(got - want)
	tol := 1e-12 + 1e-12*math.Abs(want)
	if diff > tol {
		t.Fatalf("%s: got=%.17g want=%.17g diff=%.3e tol=%.3e", name, got, want, diff, tol)
	}
}

func assertRelCloseFloat64(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.IsInf(got, 0) || math.IsNaN(got) || math.IsInf(want, 0) || math.IsNaN(want) {
		t.Fatalf("%s: non-finite result (got=%v want=%v)", name, got, want)
	}
	if want == 0 {
		if got != 0 {
			t.Fatalf("%s: got=%.17g want=0", name, got)
		}
		return
	}
	diff := math.Abs(got - want)
	tol := 1e-12 * math.Abs(want)
	if got == 0 || diff > tol {
		t.Fatalf("%s: got=%.17g want=%.17g diff=%.3e tol=%.3e", name, got, want, diff, tol)
	}
}

func assertPanics(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s: expected panic, got none", name)
		}
	}()
	fn()
}

var (
	benchFP16SinkF64 float64
	benchFP16SinkB4  [4]float64
)

func BenchmarkFloat16Conversions(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		src := make([]float32, dims)
		h := make([]uint16, dims)
		dst := make([]float32, dims)
		rng := rand.New(rand.NewSource(int64(dims)))
		for i := range src {
			src[i] = float32(rng.Float64()*2 - 1)
		}
		Float32ToFloat16(h, src)

		b.Run(fmt.Sprintf("F32ToF16/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			for i := 0; i < b.N; i++ {
				Float32ToFloat16(h, src)
			}
		})
		b.Run(fmt.Sprintf("F32ToF16/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			for i := 0; i < b.N; i++ {
				float32ToFloat16Scalar(h, src)
			}
		})
		b.Run(fmt.Sprintf("F16ToF32/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			for i := 0; i < b.N; i++ {
				Float16ToFloat32(dst, h)
			}
		})
		b.Run(fmt.Sprintf("F16ToF32/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			for i := 0; i < b.N; i++ {
				float16ToFloat32Scalar(dst, h)
			}
		})
	}
}

func BenchmarkFloat16Distances(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		rng := rand.New(rand.NewSource(int64(dims + 100)))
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
			Float32ToFloat16(rows[r], tmp)
		}

		b.Run(fmt.Sprintf("Dot/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = DotFloat16Float32(rows[0], q)
			}
			benchFP16SinkF64 = s
		})
		b.Run(fmt.Sprintf("Dot/Fast/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = DotFloat16Float32Fast(rows[0], q)
			}
			benchFP16SinkF64 = s
		})
		b.Run(fmt.Sprintf("Dot/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = dotFloat16Float32Scalar(rows[0], q)
			}
			benchFP16SinkF64 = s
		})
		b.Run(fmt.Sprintf("L2Squared/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = L2SquaredFloat16Float32(rows[0], q)
			}
			benchFP16SinkF64 = s
		})
		b.Run(fmt.Sprintf("L2Squared/Fast/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = L2SquaredFloat16Float32Fast(rows[0], q)
			}
			benchFP16SinkF64 = s
		})
		b.Run(fmt.Sprintf("L2Squared/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 6))
			var s float64
			for i := 0; i < b.N; i++ {
				s = l2SquaredFloat16Float32Scalar(rows[0], q)
			}
			benchFP16SinkF64 = s
		})
		b.Run(fmt.Sprintf("DotBatch4/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = DotFloat16Float32Batch4(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchFP16SinkB4 = s
		})
		b.Run(fmt.Sprintf("DotBatch4/Fast/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = DotFloat16Float32Batch4Fast(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchFP16SinkB4 = s
		})
		b.Run(fmt.Sprintf("DotBatch4/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = dotFloat16Float32Batch4Scalar(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchFP16SinkB4 = s
		})
		b.Run(fmt.Sprintf("L2SquaredBatch4/SIMD/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = L2SquaredFloat16Float32Batch4(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchFP16SinkB4 = s
		})
		b.Run(fmt.Sprintf("L2SquaredBatch4/Fast/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = L2SquaredFloat16Float32Batch4Fast(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchFP16SinkB4 = s
		})
		b.Run(fmt.Sprintf("L2SquaredBatch4/Scalar/dim=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(dims * 12))
			var s [4]float64
			for i := 0; i < b.N; i++ {
				s = l2SquaredFloat16Float32Batch4Scalar(rows[0], rows[1], rows[2], rows[3], q)
			}
			benchFP16SinkB4 = s
		})
	}
}

func TestFloat16FiniteOutsideFP32Range(t *testing.T) {
	// FP16 max is 65504; paired with large float32 query values (e.g. 1e35),
	// products (6.55e39) and squared differences (1e70) overflow FP32 but remain
	// finite in float64.
	for _, n := range []int{4, 5, 8, 11, 16, 23} {
		aF32 := make([]float32, n)
		b := make([]float32, n)
		aZero := make([]float32, n)
		for i := 0; i < n; i++ {
			aF32[i] = 65504
			b[i] = 1e35
		}
		a := make([]uint16, n)
		az := make([]uint16, n)
		Float32ToFloat16(a, aF32)
		Float32ToFloat16(az, aZero)

		gotDot := DotFloat16Float32(a, b)
		wantDot := dotFloat16Float32Scalar(a, b)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotFloat16Float32", n), gotDot, wantDot)

		gotL2 := L2SquaredFloat16Float32(a, b)
		wantL2 := l2SquaredFloat16Float32Scalar(a, b)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2SquaredFloat16Float32", n), gotL2, wantL2)

		gotDot4 := DotFloat16Float32Batch4(a, az, a, az, b)
		wantDot4 := dotFloat16Float32Batch4Scalar(a, az, a, az, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBatch4[%d]", n, lane), gotDot4[lane], wantDot4[lane])
		}

		gotL24 := L2SquaredFloat16Float32Batch4(a, az, a, az, b)
		wantL24 := l2SquaredFloat16Float32Batch4Scalar(a, az, a, az, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Batch4[%d]", n, lane), gotL24[lane], wantL24[lane])
		}

		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotFloat16Float32Fast", n), DotFloat16Float32Fast(a, b), wantDot)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2SquaredFloat16Float32Fast", n), L2SquaredFloat16Float32Fast(a, b), wantL2)
		gotDot4Fast := DotFloat16Float32Batch4Fast(a, az, a, az, b)
		gotL24Fast := L2SquaredFloat16Float32Batch4Fast(a, az, a, az, b)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBatch4Fast[%d]", n, lane), gotDot4Fast[lane], wantDot4[lane])
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Batch4Fast[%d]", n, lane), gotL24Fast[lane], wantL24[lane])
		}
	}
}

func TestFloat16UnderflowOutsideFP32Range(t *testing.T) {
	// Small products (e.g. FP16 smallest subnormal 2^-24 * 1e-38 ≈ 5.96e-46) and
	// squared differences (e.g. (0 - 1e-30)^2 = 1e-60) underflow to 0 in FP32
	// but remain exact normal values in float64.
	for _, n := range []int{4, 5, 8, 11, 16, 23} {
		aMin := make([]uint16, n)
		aZero := make([]uint16, n)
		bDot := make([]float32, n)
		bL2 := make([]float32, n)
		for i := 0; i < n; i++ {
			aMin[i] = 0x0001 // 2^-24 ≈ 5.960464477539063e-8
			bDot[i] = 1e-38
			bL2[i] = 1e-30
		}

		gotDot := DotFloat16Float32(aMin, bDot)
		wantDot := dotFloat16Float32Scalar(aMin, bDot)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotFloat16Underflow", n), gotDot, wantDot)

		gotL2 := L2SquaredFloat16Float32(aZero, bL2)
		wantL2 := l2SquaredFloat16Float32Scalar(aZero, bL2)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Float16Underflow", n), gotL2, wantL2)

		gotDot4 := DotFloat16Float32Batch4(aMin, aZero, aMin, aZero, bDot)
		wantDot4 := dotFloat16Float32Batch4Scalar(aMin, aZero, aMin, aZero, bDot)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBatch4Underflow[%d]", n, lane), gotDot4[lane], wantDot4[lane])
		}

		gotL24 := L2SquaredFloat16Float32Batch4(aZero, aMin, aZero, aMin, bL2)
		wantL24 := l2SquaredFloat16Float32Batch4Scalar(aZero, aMin, aZero, aMin, bL2)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Batch4Underflow[%d]", n, lane), gotL24[lane], wantL24[lane])
		}

		assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotFloat16UnderflowFast", n), DotFloat16Float32Fast(aMin, bDot), wantDot)
		assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Float16UnderflowFast", n), L2SquaredFloat16Float32Fast(aZero, bL2), wantL2)
		gotDot4Fast := DotFloat16Float32Batch4Fast(aMin, aZero, aMin, aZero, bDot)
		gotL24Fast := L2SquaredFloat16Float32Batch4Fast(aZero, aMin, aZero, aMin, bL2)
		for lane := 0; lane < 4; lane++ {
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d DotBatch4UnderflowFast[%d]", n, lane), gotDot4Fast[lane], wantDot4[lane])
			assertRelCloseFloat64(t, fmt.Sprintf("n=%d L2Batch4UnderflowFast[%d]", n, lane), gotL24Fast[lane], wantL24[lane])
		}
	}
}
