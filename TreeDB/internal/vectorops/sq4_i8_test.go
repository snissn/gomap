package vectorops

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestQuantizeSQ4Int8Query(t *testing.T) {
	t.Parallel()

	// Empty query.
	if s, sum := QuantizeSQ4Int8Query(nil, nil); s != 0 || sum != 0 {
		t.Fatalf("empty: got (%v, %d) want (0, 0)", s, sum)
	}

	// All-zero query must zero dst and return (0, 0).
	dst := []int8{1, -2, 3, -4}
	if s, sum := QuantizeSQ4Int8Query(dst, make([]float32, 4)); s != 0 || sum != 0 {
		t.Fatalf("zero: got (%v, %d) want (0, 0)", s, sum)
	}
	for i, v := range dst {
		if v != 0 {
			t.Fatalf("zero dst[%d]=%d want 0", i, v)
		}
	}

	// Symmetric values.
	q := []float32{2.0, -2.0, 1.0, 0.0, -0.5}
	dst = make([]int8, len(q))
	scale, sum := QuantizeSQ4Int8Query(dst, q)
	if math.Abs(scale-2.0/127.0) > 1e-12 {
		t.Fatalf("scale=%v want %v", scale, 2.0/127.0)
	}
	want := []int8{127, -127, 64, 0, -32}
	var wantSum int64
	for i, w := range want {
		if dst[i] != w {
			t.Fatalf("dst[%d]=%d want %d", i, dst[i], w)
		}
		wantSum += int64(w)
	}
	if sum != wantSum {
		t.Fatalf("sum=%d want %d", sum, wantSum)
	}
}

func TestDotSQ4Int8QueryParity(t *testing.T) {
	t.Parallel()

	dimsList := []int{0, 1, 2, 3, 7, 8, 15, 16, 31, 32, 33, 64, 127, 128, 768, 1536}
	rng := rand.New(rand.NewSource(42))

	for _, dims := range dimsList {
		t.Run(fmt.Sprintf("dims_%d", dims), func(t *testing.T) {
			packedLen := SQ4PackedBytes(dims)
			rows := make([][]byte, 4)
			for r := 0; r < 4; r++ {
				rows[r] = make([]byte, packedLen)
				for j := 0; j < packedLen; j++ {
					lo := byte(rng.Intn(15)) // [0..14]
					hi := byte(rng.Intn(15))
					if dims&1 != 0 && j == packedLen-1 {
						hi = 0
					}
					rows[r][j] = lo | (hi << 4)
				}
			}
			q := make([]int8, dims)
			for i := range q {
				q[i] = int8(rng.Intn(255) - 127) // [-127..127]
			}

			for r := 0; r < 4; r++ {
				got := DotSQ4Int8Query(rows[r], q, dims)
				want := dotSQ4Int8QueryScalar(rows[r], q, dims)
				if got != want {
					t.Fatalf("row=%d dims=%d DotSQ4Int8Query=%d want %d", r, dims, got, want)
				}
			}

			gotB4 := DotSQ4Int8QueryBatch4(rows[0], rows[1], rows[2], rows[3], q, dims)
			wantB4 := dotSQ4Int8QueryBatch4Scalar(rows[0], rows[1], rows[2], rows[3], q, dims)
			if gotB4 != wantB4 {
				t.Fatalf("dims=%d DotSQ4Int8QueryBatch4=%v want %v", dims, gotB4, wantB4)
			}

			// Extreme values (negative and positive saturation boundaries, including nibble=15 and q=-128).
			if dims > 0 {
				extRows := make([][]byte, 4)
				for r := 0; r < 4; r++ {
					extRows[r] = make([]byte, packedLen)
				}
				extQPos := make([]int8, dims)
				extQNeg := make([]int8, dims)
				for i := 0; i < dims; i++ {
					extQPos[i] = 127
					extQNeg[i] = -128
				}
				for j := 0; j < packedLen; j++ {
					extRows[0][j] = 0xff // max nibbles 15, 15
					extRows[1][j] = 0xee // max SQ4 codes 14, 14
					extRows[2][j] = 0x0f // alternating 15, 0
					extRows[3][j] = 0xf0 // alternating 0, 15
				}
				for _, qv := range [][]int8{extQPos, extQNeg} {
					for r := 0; r < 4; r++ {
						got := DotSQ4Int8Query(extRows[r], qv, dims)
						want := dotSQ4Int8QueryScalar(extRows[r], qv, dims)
						if got != want {
							t.Fatalf("extreme row=%d dims=%d got=%d want=%d", r, dims, got, want)
						}
					}
					gotB4 := DotSQ4Int8QueryBatch4(extRows[0], extRows[1], extRows[2], extRows[3], qv, dims)
					wantB4 := dotSQ4Int8QueryBatch4Scalar(extRows[0], extRows[1], extRows[2], extRows[3], qv, dims)
					if gotB4 != wantB4 {
						t.Fatalf("extreme batch4 dims=%d got=%v want=%v", dims, gotB4, wantB4)
					}
				}
			}
		})
	}
}

func TestDotSQ4Int8QueryAccuracyVsFloat32(t *testing.T) {
	t.Parallel()

	const dims = 768
	rng := rand.New(rand.NewSource(1337))
	vec := make([]float32, dims)
	query := make([]float32, dims)
	for i := 0; i < dims; i++ {
		vec[i] = float32(rng.NormFloat64())
		query[i] = float32(rng.NormFloat64())
	}

	packed := make([]byte, SQ4PackedBytes(dims))
	vScale := float64(Float32ToSQ4(packed, vec))

	var querySum float64
	for _, v := range query {
		querySum += float64(v)
	}
	wantDot := vScale * DotSQ4Float32(packed, dims, query, querySum)

	qInt8 := make([]int8, dims)
	qScale, qSum := QuantizeSQ4Int8Query(qInt8, query)
	rawDot := DotSQ4Int8Query(packed, qInt8, dims) - 7*qSum
	gotDot := vScale * qScale * float64(rawDot)

	relErr := math.Abs(gotDot-wantDot) / (math.Abs(wantDot) + 1.0)
	if relErr > 0.02 {
		t.Fatalf("gotDot=%v wantDot=%v relErr=%v > 0.02", gotDot, wantDot, relErr)
	}
}

func TestDotSQ4Int8QueryZeroAllocs(t *testing.T) {
	const dims = 768
	packedLen := SQ4PackedBytes(dims)
	p0 := make([]byte, packedLen)
	p1 := make([]byte, packedLen)
	p2 := make([]byte, packedLen)
	p3 := make([]byte, packedLen)
	qf := make([]float32, dims)
	qi := make([]int8, dims)
	for i := range qf {
		qf[i] = float32(i%17 - 8)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = QuantizeSQ4Int8Query(qi, qf)
	}); allocs != 0 {
		t.Fatalf("QuantizeSQ4Int8Query allocs=%v want 0", allocs)
	}

	var sink int64
	if allocs := testing.AllocsPerRun(100, func() {
		sink += DotSQ4Int8Query(p0, qi, dims)
	}); allocs != 0 {
		t.Fatalf("DotSQ4Int8Query allocs=%v want 0", allocs)
	}

	var sink4 [4]int64
	if allocs := testing.AllocsPerRun(100, func() {
		sink4 = DotSQ4Int8QueryBatch4(p0, p1, p2, p3, qi, dims)
	}); allocs != 0 {
		t.Fatalf("DotSQ4Int8QueryBatch4 allocs=%v want 0", allocs)
	}
	_ = sink
	_ = sink4
}

func BenchmarkDotSQ4Int8Query(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		packed := make([]byte, SQ4PackedBytes(dims))
		q := make([]int8, dims)
		for i := range packed {
			packed[i] = byte((i*37)&0x0f) | byte(((i*53)&0x0f)<<4)
		}
		for i := range q {
			q[i] = int8((i % 251) - 125)
		}
		b.Run(fmt.Sprintf("dims_%d", dims), func(b *testing.B) {
			var sink int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += DotSQ4Int8Query(packed, q, dims)
			}
			_ = sink
		})
	}
}

func BenchmarkDotSQ4Int8QueryBatch4(b *testing.B) {
	for _, dims := range []int{128, 768, 1536} {
		packedLen := SQ4PackedBytes(dims)
		p0 := make([]byte, packedLen)
		p1 := make([]byte, packedLen)
		p2 := make([]byte, packedLen)
		p3 := make([]byte, packedLen)
		q := make([]int8, dims)
		for i := 0; i < packedLen; i++ {
			p0[i] = byte((i*37)&0x0f) | byte(((i*53)&0x0f)<<4)
			p1[i] = byte((i*17)&0x0f) | byte(((i*71)&0x0f)<<4)
			p2[i] = byte((i*29)&0x0f) | byte(((i*43)&0x0f)<<4)
			p3[i] = byte((i*61)&0x0f) | byte(((i*19)&0x0f)<<4)
		}
		for i := range q {
			q[i] = int8((i % 251) - 125)
		}
		b.Run(fmt.Sprintf("dims_%d", dims), func(b *testing.B) {
			var sink [4]int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink = DotSQ4Int8QueryBatch4(p0, p1, p2, p3, q, dims)
			}
			_ = sink
		})
	}
}

func BenchmarkQuantizeSQ4Int8Query(b *testing.B) {
	const dims = 768
	qf := make([]float32, dims)
	qi := make([]int8, dims)
	for i := range qf {
		qf[i] = float32(i%101-50) * 0.01
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink float64
	for i := 0; i < b.N; i++ {
		s, sum := QuantizeSQ4Int8Query(qi, qf)
		sink += s + float64(sum)
	}
	_ = sink
}
