package vectorops

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
)

var (
	l2BenchFloat64Sink float64
	l2BenchStatusSink  DotFloat32BatchStatus
)

func l2TestDims() []int {
	return []int{
		0, 1, 2, 3, 4, 5, 7, 8, 9,
		15, 16, 17, 23, 24, 25, 31, 32, 33,
		63, 64, 65, 127, 128, 129, 255, 256, 257,
		384, 768, 769, 1024, 1535, 1536,
	}
}

func assertFloat64Near(t *testing.T, label string, got, want float64, dims int) {
	t.Helper()
	if math.IsNaN(want) {
		if !math.IsNaN(got) {
			t.Fatalf("%s: got=%v want=NaN", label, got)
		}
		return
	}
	if math.IsInf(want, 0) {
		if !math.IsInf(got, 0) || math.Signbit(got) != math.Signbit(want) {
			t.Fatalf("%s: got=%v want=%v", label, got, want)
		}
		return
	}
	if math.IsNaN(got) || math.IsInf(got, 0) {
		t.Fatalf("%s: got=%v want=%v", label, got, want)
	}
	diff := math.Abs(got - want)
	tol := math.Abs(want) * float64(max(dims, 1)) * 1e-14
	if tol < 1e-12 && math.Abs(want) > 1e-100 {
		// Allow small FP64 summation reordering ULP drift.
		tol = math.Max(tol, math.Abs(want)*1e-12)
	}
	if diff > tol {
		t.Fatalf("%s: got=%.17g want=%.17g diff=%.17g tol=%.17g", label, got, want, diff, tol)
	}
}

func TestL2SquaredFloat32Differential(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(6470, 1))
	scales := []float32{1, 1e20, 1e-20, math.SmallestNonzeroFloat32, math.MaxFloat32 / 4}

	for _, dims := range l2TestDims() {
		for _, scale := range scales {
			t.Run(fmt.Sprintf("dims=%d/scale=%g", dims, scale), func(t *testing.T) {
				a := make([]float32, dims)
				b := make([]float32, dims)
				for i := range a {
					a[i] = (rng.Float32()*2 - 1) * scale
					b[i] = (rng.Float32()*2 - 1) * scale
				}
				want := l2SquaredFloat32Scalar(a, b)
				got := L2SquaredFloat32(a, b)
				rev := L2SquaredFloat32(b, a)
				assertFloat64Near(t, "L2SquaredFloat32", got, want, dims)
				assertFloat64Near(t, "L2SquaredFloat32_reversed", rev, want, dims)
				if got != rev && !math.IsNaN(got) {
					t.Fatalf("symmetry mismatch: forward=%.17g reverse=%.17g", got, rev)
				}

				copy(b, a)
				if id := L2SquaredFloat32(a, b); id != 0 {
					t.Fatalf("identical vectors L2=%v want 0", id)
				}
			})
		}
	}

	t.Run("dimension_mismatch_panics", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on dimension mismatch")
			}
		}()
		_ = L2SquaredFloat32(make([]float32, 16), make([]float32, 15))
	})
}

func TestDotFloat32AsFloat64Differential(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(6470, 2))
	scales := []float32{1, 1e20, 1e-20, math.SmallestNonzeroFloat32, math.MaxFloat32 / 4}

	for _, dims := range l2TestDims() {
		for _, scale := range scales {
			t.Run(fmt.Sprintf("dims=%d/scale=%g", dims, scale), func(t *testing.T) {
				a := make([]float32, dims)
				b := make([]float32, dims)
				for i := range a {
					a[i] = (rng.Float32()*2 - 1) * scale
					b[i] = (rng.Float32()*2 - 1) * scale
				}
				want := dotFloat32AsFloat64Scalar(a, b)
				got := DotFloat32AsFloat64(a, b)
				rev := DotFloat32AsFloat64(b, a)
				// For opposing-sign cancellations, use max magnitude scale for ULP tolerance.
				var absSum float64
				for i := range a {
					absSum += math.Abs(float64(a[i]) * float64(b[i]))
				}
				tol := absSum * float64(max(dims, 1)) * 1e-14
				if math.IsNaN(want) || math.IsInf(want, 0) {
					assertFloat64Near(t, "DotFloat32AsFloat64", got, want, dims)
				} else if math.Abs(got-want) > tol {
					t.Fatalf("got=%.17g want=%.17g diff=%.17g tol=%.17g", got, want, math.Abs(got-want), tol)
				}
				if got != rev && !math.IsNaN(got) {
					t.Fatalf("symmetry mismatch: forward=%.17g reverse=%.17g", got, rev)
				}
			})
		}
	}

	t.Run("no_fp32_overflow", func(t *testing.T) {
		a := make([]float32, 64)
		b := make([]float32, 64)
		for i := range a {
			a[i] = 1e20
			b[i] = 1e20
		}
		got := DotFloat32AsFloat64(a, b)
		want := dotFloat32AsFloat64Scalar(a, b)
		if math.IsInf(got, 0) || math.IsNaN(got) {
			t.Fatalf("DotFloat32AsFloat64 overflowed FP32: got=%v want=%v", got, want)
		}
		assertFloat64Near(t, "no_fp32_overflow", got, want, len(a))
	})

	t.Run("dimension_mismatch_panics", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on dimension mismatch")
			}
		}()
		_ = DotFloat32AsFloat64(make([]float32, 16), make([]float32, 15))
	})
}

func TestL2AndDotFloat64SpecialValues(t *testing.T) {
	t.Parallel()
	const dims = 67
	cases := []struct {
		name  string
		setup func(a, b []float32)
	}{
		{name: "signed_zero", setup: func(a, b []float32) {
			for i := range a {
				a[i] = math.Float32frombits(0x80000000)
				b[i] = 0
			}
		}},
		{name: "subnormal", setup: func(a, b []float32) {
			for i := range a {
				a[i] = math.Float32frombits(uint32(i%31 + 1))
				b[i] = math.Float32frombits(uint32(i%17 + 1))
			}
		}},
		{name: "nan_vector_lane", setup: func(a, _ []float32) {
			a[17] = float32(math.NaN())
		}},
		{name: "nan_scalar_tail", setup: func(a, _ []float32) {
			a[dims-1] = float32(math.NaN())
		}},
		{name: "pos_inf", setup: func(a, _ []float32) {
			a[9] = float32(math.Inf(1))
		}},
		{name: "neg_inf", setup: func(a, _ []float32) {
			a[9] = float32(math.Inf(-1))
		}},
		{name: "opposing_infs", setup: func(a, b []float32) {
			a[9] = float32(math.Inf(1))
			b[9] = float32(math.Inf(1))
			a[10] = float32(math.Inf(-1))
			b[10] = float32(math.Inf(1))
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := make([]float32, dims)
			b := make([]float32, dims)
			for i := range a {
				a[i] = float32(i%11-5) * 0.25
				b[i] = float32(i%7-3) * 0.5
			}
			tc.setup(a, b)

			gotL2 := L2SquaredFloat32(a, b)
			wantL2 := l2SquaredFloat32Scalar(a, b)
			assertFloat64Near(t, "L2", gotL2, wantL2, dims)

			gotDot := DotFloat32AsFloat64(a, b)
			wantDot := dotFloat32AsFloat64Scalar(a, b)
			assertFloat64Near(t, "Dot64", gotDot, wantDot, dims)

			// Also test via L2SquaredFloat32Indexed (4-row and 1-row paths).
			flat := make([]float32, 5*dims)
			for row := 0; row < 5; row++ {
				copy(flat[row*dims:(row+1)*dims], b)
			}
			ordinals := []uint32{0, 1, 2, 3, 4}
			dst := make([]float64, 5)
			status := L2SquaredFloat32Indexed(a, flat, dims, ordinals, dst)
			if status.Invalid || status.Rows != 5 {
				t.Fatalf("status=%+v want valid rows=5", status)
			}
			for i := range dst {
				assertFloat64Near(t, fmt.Sprintf("L2Indexed[%d]", i), dst[i], wantL2, dims)
			}
		})
	}
}

func TestL2SquaredFloat32IndexedDifferential(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(6470, 3))

	dimsList := []int{1, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 128, 129, 384, 768, 1536}
	rowCounts := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 13, 16}

	for _, dims := range dimsList {
		for _, rows := range rowCounts {
			for _, scattered := range []bool{false, true} {
				name := fmt.Sprintf("dims=%d/rows=%d/scattered=%t", dims, rows, scattered)
				t.Run(name, func(t *testing.T) {
					baseRows := rows*3 + 7
					flat := make([]float32, baseRows*dims)
					for i := range flat {
						flat[i] = rng.Float32()*2 - 1
					}
					query := make([]float32, dims)
					for i := range query {
						query[i] = rng.Float32()*2 - 1
					}
					ordinals := dotBatchTestRowIDs(rows, baseRows, scattered)

					want := make([]float64, rows)
					for i, ord := range ordinals {
						start := int(ord) * dims
						want[i] = l2SquaredFloat32Scalar(query, flat[start:start+dims])
					}

					got := make([]float64, rows)
					status := L2SquaredFloat32Indexed(query, flat, dims, ordinals, got)
					if status.Invalid || status.Rows != rows {
						t.Fatalf("checked status=%+v want valid rows=%d", status, rows)
					}
					wantOpt := L2SquaredFloat32IndexedOptimizedEligible(rows, dims)
					if status.Optimized != wantOpt || status.Fallback != (rows > 0 && !wantOpt) {
						t.Fatalf("checked status=%+v wantOpt=%t", status, wantOpt)
					}
					for i := range got {
						assertFloat64Near(t, fmt.Sprintf("checked[%d]", i), got[i], want[i], dims)
					}

					gotPre := make([]float64, rows)
					preStatus := L2SquaredFloat32IndexedPrevalidated(query, flat, dims, ordinals, gotPre)
					if preStatus.Invalid || preStatus.Rows != rows || preStatus.Optimized != wantOpt {
						t.Fatalf("prevalidated status=%+v wantOpt=%t rows=%d", preStatus, wantOpt, rows)
					}
					for i := range gotPre {
						assertFloat64Near(t, fmt.Sprintf("prevalidated[%d]", i), gotPre[i], want[i], dims)
					}
				})
			}
		}
	}
}

func TestL2SquaredFloat32IndexedInvalidAndZeroAllocs(t *testing.T) {
	base := dotBatchTestBase(2, 4, 4)
	query := dotBatchTestVector(4, 29)
	cases := []struct {
		name     string
		flat     []float32
		query    []float32
		ordinals []uint32
		dims     int
	}{
		{name: "zero_dims", flat: base, query: query, ordinals: []uint32{0, 1}, dims: 0},
		{name: "short_query", flat: base, query: query[:3], ordinals: []uint32{0, 1}, dims: 4},
		{name: "short_flat", flat: base[:3], query: query, ordinals: []uint32{0}, dims: 4},
		{name: "ordinal_oob", flat: base, query: query, ordinals: []uint32{0, 2}, dims: 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := []float64{-1, -2, -3}
			before := append([]float64(nil), dst...)
			status := L2SquaredFloat32Indexed(tc.query, tc.flat, tc.dims, tc.ordinals, dst)
			if !status.Invalid || status.Rows != 0 || status.Optimized || status.Fallback {
				t.Fatalf("status=%+v want invalid", status)
			}
			for i := range dst {
				if dst[i] != before[i] {
					t.Fatalf("dst[%d]=%v modified on invalid call, want %v", i, dst[i], before[i])
				}
			}
		})
	}

	const dims = 128
	flat := dotBatchTestBase(32, dims, dims)
	q := dotBatchTestVector(dims, 13)
	ordinals := []uint32{12, 2, 9, 0, 7, 3, 15, 1, 6, 10, 4, 14, 5}
	dst := make([]float64, len(ordinals))
	allocs := testing.AllocsPerRun(1000, func() {
		l2BenchStatusSink = L2SquaredFloat32Indexed(q, flat, dims, ordinals, dst)
		l2BenchFloat64Sink += dst[0]
	})
	if allocs != 0 {
		t.Fatalf("L2SquaredFloat32Indexed allocs/run=%v want 0", allocs)
	}
	preAllocs := testing.AllocsPerRun(1000, func() {
		l2BenchStatusSink = L2SquaredFloat32IndexedPrevalidated(q, flat, dims, ordinals, dst)
		l2BenchFloat64Sink += dst[0]
	})
	if preAllocs != 0 {
		t.Fatalf("L2SquaredFloat32IndexedPrevalidated allocs/run=%v want 0", preAllocs)
	}
}

func TestDotFloat32StridedExtendedParity(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(6470, 4))

	dimsList := []int{1, 7, 16, 32, 33, 63, 64, 65, 128, 129, 384, 768, 769, 1536}
	rowCounts := []int{1, 2, 3, 4, 5, 7, 8, 9, 13, 16, 32}

	for _, dims := range dimsList {
		for _, rows := range rowCounts {
			for _, pad := range []int{0, 3} {
				stride := dims + pad
				t.Run(fmt.Sprintf("dims=%d/rows=%d/stride=%d", dims, rows, stride), func(t *testing.T) {
					base := make([]float32, (rows-1)*stride+dims)
					for i := range base {
						base[i] = rng.Float32()*2 - 1
					}
					query := make([]float32, dims)
					for i := range query {
						query[i] = rng.Float32()*2 - 1
					}
					got := make([]float32, rows)
					status := DotFloat32Strided(got, base, query, rows, dims, stride)
					if status.Invalid || status.Rows != rows {
						t.Fatalf("status=%+v want valid rows=%d", status, rows)
					}
					wantOpt := DotFloat32IndexedOptimizedEligible(rows, dims)
					if status.Optimized != wantOpt || status.Fallback != (rows > 0 && !wantOpt) {
						t.Fatalf("status=%+v wantOpt=%t", status, wantOpt)
					}
					want := make([]float32, rows)
					dotFloat32StridedScalar(want, base, query, rows, dims, stride)
					assertFloat32SliceNear(t, got, want, dims)
				})
			}
		}
	}
}

func BenchmarkL2SquaredFloat32(b *testing.B) {
	for _, dims := range []int{128, 384, 768, 1536} {
		a := dotBatchTestVector(dims, 11)
		c := dotBatchTestVector(dims, 19)
		b.Run(fmt.Sprintf("dims=%d/simd", dims), func(b *testing.B) {
			b.ReportAllocs()
			var acc float64
			for i := 0; i < b.N; i++ {
				acc += L2SquaredFloat32(a, c)
			}
			l2BenchFloat64Sink = acc
		})
		b.Run(fmt.Sprintf("dims=%d/scalar", dims), func(b *testing.B) {
			b.ReportAllocs()
			var acc float64
			for i := 0; i < b.N; i++ {
				acc += l2SquaredFloat32Scalar(a, c)
			}
			l2BenchFloat64Sink = acc
		})
	}
}

func BenchmarkDotFloat32AsFloat64(b *testing.B) {
	for _, dims := range []int{128, 384, 768, 1536} {
		a := dotBatchTestVector(dims, 11)
		c := dotBatchTestVector(dims, 19)
		b.Run(fmt.Sprintf("dims=%d/simd", dims), func(b *testing.B) {
			b.ReportAllocs()
			var acc float64
			for i := 0; i < b.N; i++ {
				acc += DotFloat32AsFloat64(a, c)
			}
			l2BenchFloat64Sink = acc
		})
		b.Run(fmt.Sprintf("dims=%d/scalar", dims), func(b *testing.B) {
			b.ReportAllocs()
			var acc float64
			for i := 0; i < b.N; i++ {
				acc += dotFloat32AsFloat64Scalar(a, c)
			}
			l2BenchFloat64Sink = acc
		})
	}
}

func BenchmarkL2SquaredFloat32Indexed(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		for _, rows := range []int{4, 16, 32} {
			baseRows := rows*4 + 17
			flat := dotBatchTestBase(baseRows, dims, dims)
			query := dotBatchTestVector(dims, 37)
			ordinals := dotBatchTestRowIDs(rows, baseRows, true)
			dst := make([]float64, rows)
			b.Run(fmt.Sprintf("dims=%d/rows=%d/simd", dims, rows), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					l2BenchStatusSink = L2SquaredFloat32IndexedPrevalidated(query, flat, dims, ordinals, dst)
					l2BenchFloat64Sink += dst[0]
				}
			})
			b.Run(fmt.Sprintf("dims=%d/rows=%d/scalar", dims, rows), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					q := query[:dims]
					for r := 0; r < rows; r++ {
						start := int(ordinals[r]) * dims
						dst[r] = l2SquaredFloat32Scalar(q, flat[start:start+dims])
					}
					l2BenchFloat64Sink += dst[0]
				}
			})
		}
	}
}

func BenchmarkDotFloat32Strided(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		for _, rows := range []int{4, 16, 32} {
			stride := dims + 3
			base := dotBatchTestBase(rows, dims, stride)
			query := dotBatchTestVector(dims, 41)
			dst := make([]float32, rows)
			b.Run(fmt.Sprintf("dims=%d/rows=%d/simd", dims, rows), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					l2BenchStatusSink = DotFloat32Strided(dst, base, query, rows, dims, stride)
					dotBatchFloatSink += dst[0]
				}
			})
			b.Run(fmt.Sprintf("dims=%d/rows=%d/scalar", dims, rows), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					dotFloat32StridedScalar(dst, base, query, rows, dims, stride)
					dotBatchFloatSink += dst[0]
				}
			})
		}
	}
}
