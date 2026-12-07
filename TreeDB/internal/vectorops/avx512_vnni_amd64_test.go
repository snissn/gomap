//go:build amd64 && !purego

package vectorops

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestDotSQ4Int8QueryAVX512VNNIOperandOrder(t *testing.T) {
	if !sq4Int8AMD64HasAVX512VNNI {
		t.Skip("AVX-512 VNNI unavailable")
	}

	// Prove unsigned-nibble × signed-int8 operand order on both 32-dim (EVEX YMM)
	// and 64-dim (EVEX ZMM) paths.
	for _, n := range []int{32, 64, 128} {
		packed := make([]byte, n/2)
		q := make([]int8, n)

		// Case 1: packed[0] = 0x10 (lo=0, hi=1), q[0]=1, q[1]=-1 -> 0*1 + 1*(-1) = -1.
		packed[0] = 0x10
		q[0] = 1
		q[1] = -1
		if got := dotSQ4Int8QueryAVX512VNNI(&packed[0], &q[0], n); got != -1 {
			t.Fatalf("n=%d case1 single: got %d want -1", n, got)
		}
		var out [4]int64
		dotSQ4Int8QueryBatch4AVX512VNNI(&packed[0], &packed[0], &packed[0], &packed[0], &q[0], n, &out[0])
		for r := 0; r < 4; r++ {
			if out[r] != -1 {
				t.Fatalf("n=%d case1 batch4[%d]: got %d want -1", n, r, out[r])
			}
		}

		// Case 2: packed[0] = 0xFF (lo=15, hi=15), q[0]=127, q[1]=-128 -> 15*127 + 15*(-128) = -15.
		packed[0] = 0xFF
		q[0] = 127
		q[1] = -128
		if got := dotSQ4Int8QueryAVX512VNNI(&packed[0], &q[0], n); got != -15 {
			t.Fatalf("n=%d case2 single: got %d want -15", n, got)
		}
		dotSQ4Int8QueryBatch4AVX512VNNI(&packed[0], &packed[0], &packed[0], &packed[0], &q[0], n, &out[0])
		for r := 0; r < 4; r++ {
			if out[r] != -15 {
				t.Fatalf("n=%d case2 batch4[%d]: got %d want -15", n, r, out[r])
			}
		}
	}
}

func TestDotSQ4Int8QueryAVX512VNNIParity(t *testing.T) {
	if !sq4Int8AMD64HasAVX512VNNI {
		t.Skip("AVX-512 VNNI unavailable")
	}

	dimsList := []int{0, 1, 2, 7, 15, 16, 31, 32, 33, 63, 64, 65, 95, 96, 97, 127, 128, 129, 192, 255, 256, 768, 1536}
	rng := rand.New(rand.NewSource(991))

	for _, dims := range dimsList {
		t.Run(fmt.Sprintf("dims_%d", dims), func(t *testing.T) {
			packedLen := SQ4PackedBytes(dims)
			rows := make([][]byte, 4)
			for r := 0; r < 4; r++ {
				rows[r] = make([]byte, packedLen)
				for j := 0; j < packedLen; j++ {
					lo := byte(rng.Intn(16)) // full [0..15] nibble range
					hi := byte(rng.Intn(16))
					if dims&1 != 0 && j == packedLen-1 {
						hi = 0
					}
					rows[r][j] = lo | (hi << 4)
				}
			}
			q := make([]int8, dims)
			for i := range q {
				q[i] = int8(rng.Intn(256) - 128) // full [-128..127] int8 range
			}

			// Verify public dispatch vs scalar.
			for r := 0; r < 4; r++ {
				got := DotSQ4Int8Query(rows[r], q, dims)
				want := dotSQ4Int8QueryScalar(rows[r], q, dims)
				if got != want {
					t.Fatalf("row=%d dims=%d public=%d want=%d", r, dims, got, want)
				}
			}
			gotB4 := DotSQ4Int8QueryBatch4(rows[0], rows[1], rows[2], rows[3], q, dims)
			wantB4 := dotSQ4Int8QueryBatch4Scalar(rows[0], rows[1], rows[2], rows[3], q, dims)
			if gotB4 != wantB4 {
				t.Fatalf("dims=%d public batch4=%v want=%v", dims, gotB4, wantB4)
			}

			// Direct kernel-to-kernel parity: AVX-512 VNNI vs AVX2 vs scalar on vector prefix.
			if nVec := dims &^ 31; nVec > 0 {
				for r := 0; r < 4; r++ {
					got512 := dotSQ4Int8QueryAVX512VNNI(&rows[r][0], &q[0], nVec)
					got2 := dotSQ4Int8QueryAVX2(&rows[r][0], &q[0], nVec)
					want := dotSQ4Int8QueryScalar(rows[r], q, nVec)
					if got512 != want || got512 != got2 {
						t.Fatalf("row=%d nVec=%d avx512=%d avx2=%d scalar=%d", r, nVec, got512, got2, want)
					}
				}
				var out512, out2 [4]int64
				dotSQ4Int8QueryBatch4AVX512VNNI(&rows[0][0], &rows[1][0], &rows[2][0], &rows[3][0], &q[0], nVec, &out512[0])
				dotSQ4Int8QueryBatch4AVX2(&rows[0][0], &rows[1][0], &rows[2][0], &rows[3][0], &q[0], nVec, &out2[0])
				want := dotSQ4Int8QueryBatch4Scalar(rows[0], rows[1], rows[2], rows[3], q, nVec)
				if out512 != want || out512 != out2 {
					t.Fatalf("batch4 nVec=%d avx512=%v avx2=%v scalar=%v", nVec, out512, out2, want)
				}
			}

			// Extreme values: 0x00, 0xFF, 0x0F, 0xF0 × (-128, 127).
			if dims > 0 {
				extRows := make([][]byte, 4)
				for r := 0; r < 4; r++ {
					extRows[r] = make([]byte, packedLen)
				}
				for j := 0; j < packedLen; j++ {
					extRows[0][j] = 0x00
					extRows[1][j] = 0xFF
					extRows[2][j] = 0x0F
					extRows[3][j] = 0xF0
				}
				for _, qVal := range []int8{-128, 127} {
					extQ := make([]int8, dims)
					for i := range extQ {
						extQ[i] = qVal
					}
					for r := 0; r < 4; r++ {
						got := DotSQ4Int8Query(extRows[r], extQ, dims)
						want := dotSQ4Int8QueryScalar(extRows[r], extQ, dims)
						if got != want {
							t.Fatalf("extreme row=%d q=%d dims=%d got=%d want=%d", r, qVal, dims, got, want)
						}
					}
					gotB4 := DotSQ4Int8QueryBatch4(extRows[0], extRows[1], extRows[2], extRows[3], extQ, dims)
					wantB4 := dotSQ4Int8QueryBatch4Scalar(extRows[0], extRows[1], extRows[2], extRows[3], extQ, dims)
					if gotB4 != wantB4 {
						t.Fatalf("extreme batch4 q=%d dims=%d got=%v want=%v", qVal, dims, gotB4, wantB4)
					}
				}
			}
		})
	}
}

func TestDotSQ4Int8QueryAVX512VNNIZeroAllocs(t *testing.T) {
	if !sq4Int8AMD64HasAVX512VNNI {
		t.Skip("AVX-512 VNNI unavailable")
	}

	const dims = 768
	packedLen := SQ4PackedBytes(dims)
	p0 := make([]byte, packedLen)
	p1 := make([]byte, packedLen)
	p2 := make([]byte, packedLen)
	p3 := make([]byte, packedLen)
	q := make([]int8, dims)

	var sink int64
	if allocs := testing.AllocsPerRun(100, func() {
		sink += dotSQ4Int8QueryAVX512VNNI(&p0[0], &q[0], dims)
	}); allocs != 0 {
		t.Fatalf("dotSQ4Int8QueryAVX512VNNI allocs=%v want 0", allocs)
	}

	var out [4]int64
	if allocs := testing.AllocsPerRun(100, func() {
		dotSQ4Int8QueryBatch4AVX512VNNI(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], dims, &out[0])
	}); allocs != 0 {
		t.Fatalf("dotSQ4Int8QueryBatch4AVX512VNNI allocs=%v want 0", allocs)
	}
	_ = sink
	_ = out
}

func BenchmarkDotSQ4Int8QueryAVX2VsAVX512VNNI(b *testing.B) {
	if !sq4Int8AMD64HasAVX512VNNI {
		b.Skip("AVX-512 VNNI unavailable")
	}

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

		b.Run(fmt.Sprintf("single/AVX2/dims_%d", dims), func(b *testing.B) {
			var sink int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += dotSQ4Int8QueryAVX2(&p0[0], &q[0], dims)
			}
			_ = sink
		})
		b.Run(fmt.Sprintf("single/AVX512VNNI/dims_%d", dims), func(b *testing.B) {
			var sink int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink += dotSQ4Int8QueryAVX512VNNI(&p0[0], &q[0], dims)
			}
			_ = sink
		})

		b.Run(fmt.Sprintf("batch4/AVX2/dims_%d", dims), func(b *testing.B) {
			var out [4]int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dotSQ4Int8QueryBatch4AVX2(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], dims, &out[0])
			}
			_ = out
		})
		b.Run(fmt.Sprintf("batch4/AVX512VNNI/dims_%d", dims), func(b *testing.B) {
			var out [4]int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dotSQ4Int8QueryBatch4AVX512VNNI(&p0[0], &p1[0], &p2[0], &p3[0], &q[0], dims, &out[0])
			}
			_ = out
		})
	}
}
