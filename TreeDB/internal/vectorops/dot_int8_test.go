package vectorops

import (
	"fmt"
	"testing"
)

var dotInt8BenchSink int64

func TestDotInt8Parity(t *testing.T) {
	t.Parallel()

	dimsCases := []int{0, 1, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 128, 300, 384, 768, 1000, 1536, 65536, 70000}
	for _, dims := range dimsCases {
		t.Run(fmt.Sprintf("dims=%d", dims), func(t *testing.T) {
			a := make([]int8, dims)
			b := make([]int8, dims)
			for i := 0; i < dims; i++ {
				a[i] = int8((i*37 + 13) - 128)
				b[i] = int8((i*53 + 7) - 128)
			}
			got := DotInt8(a, b)
			want := dotInt8Scalar(a, b)
			if got != want {
				t.Fatalf("DotInt8(dims=%d)=%d want %d (impl=%s)", dims, got, want, DotInt8Implementation())
			}
		})
	}

	t.Run("extremes", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			aVal int8
			bVal int8
			dims int
		}{
			{name: "min_min_1000", aVal: -128, bVal: -128, dims: 1000},
			{name: "min_max_1000", aVal: -128, bVal: 127, dims: 1000},
			{name: "max_max_1000", aVal: 127, bVal: 127, dims: 1000},
			{name: "min_min_70000", aVal: -128, bVal: -128, dims: 70000},
			{name: "min_max_70000", aVal: -128, bVal: 127, dims: 70000},
		} {
			a := make([]int8, tc.dims)
			b := make([]int8, tc.dims)
			for i := range a {
				a[i] = tc.aVal
				b[i] = tc.bVal
			}
			got := DotInt8(a, b)
			want := int64(tc.aVal) * int64(tc.bVal) * int64(tc.dims)
			if got != want {
				t.Fatalf("%s: got=%d want=%d", tc.name, got, want)
			}
		}
	})

	t.Run("mismatched_lengths", func(t *testing.T) {
		a := make([]int8, 100)
		b := make([]int8, 64)
		for i := range a {
			a[i] = int8(i - 50)
		}
		for i := range b {
			b[i] = int8(30 - i)
		}
		if got, want := DotInt8(a, b), dotInt8Scalar(a[:64], b); got != want {
			t.Fatalf("DotInt8(a100,b64)=%d want %d", got, want)
		}
		if got, want := DotInt8(b, a), dotInt8Scalar(b, a[:64]); got != want {
			t.Fatalf("DotInt8(b64,a100)=%d want %d", got, want)
		}
	})
}

func TestDotInt8ZeroAllocs(t *testing.T) {
	a := make([]int8, 768)
	b := make([]int8, 768)
	for i := range a {
		a[i] = int8((i*17 + 3) - 128)
		b[i] = int8((i*29 + 11) - 128)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		dotInt8BenchSink += DotInt8(a, b)
	})
	if allocs != 0 {
		t.Fatalf("DotInt8 allocs/run=%v want 0", allocs)
	}
}

func BenchmarkDotInt8(b *testing.B) {
	for _, dims := range []int{64, 100, 300, 384, 768, 1000, 1536} {
		a := make([]int8, dims)
		v := make([]int8, dims)
		for i := 0; i < dims; i++ {
			a[i] = int8((i*37 + 13) - 128)
			v[i] = int8((i*53 + 7) - 128)
		}
		b.Run(fmt.Sprintf("impl=simd/dims=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(2 * dims))
			for i := 0; i < b.N; i++ {
				dotInt8BenchSink += DotInt8(a, v)
			}
		})
		b.Run(fmt.Sprintf("impl=scalar/dims=%d", dims), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(2 * dims))
			for i := 0; i < b.N; i++ {
				dotInt8BenchSink += dotInt8Scalar(a, v)
			}
		})
	}
}
