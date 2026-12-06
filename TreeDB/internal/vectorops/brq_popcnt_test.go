package vectorops

import (
	"fmt"
	"math/bits"
	"math/rand"
	"testing"
)

func brqBitProduct4PlaneReferenceByte(code, q1, q2, q4, q8 []byte) uint32 {
	n := brqBitProduct4PlaneMinLen(code, q1, q2, q4, q8)
	var total uint32
	for i := 0; i < n; i++ {
		b := code[i]
		total += uint32(bits.OnesCount8(b & q1[i]))
		total += 2 * uint32(bits.OnesCount8(b&q2[i]))
		total += 4 * uint32(bits.OnesCount8(b&q4[i]))
		total += 8 * uint32(bits.OnesCount8(b&q8[i]))
	}
	return total
}

func TestBRQBitProduct4PlaneDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(6469))
	variants := brqPopcntAvailableVariantsForTest()

	lengths := make([]int, 0, 520)
	for n := 0; n <= 512; n++ {
		lengths = append(lengths, n)
	}
	lengths = append(lengths, 513, 544, 600, 768, 1024, 1055, 2048)

	// Random data across all lengths 0..512 and multi-flush sizes.
	for _, n := range lengths {
		code := make([]byte, n)
		q1 := make([]byte, n)
		q2 := make([]byte, n)
		q4 := make([]byte, n)
		q8 := make([]byte, n)
		rng.Read(code)
		rng.Read(q1)
		rng.Read(q2)
		rng.Read(q4)
		rng.Read(q8)

		want := brqBitProduct4PlaneReferenceByte(code, q1, q2, q4, q8)
		if got := BRQBitProduct4Plane(code, q1, q2, q4, q8); got != want {
			t.Fatalf("BRQBitProduct4Plane(n=%d, impl=%s) = %d, want %d", n, BRQBitProductImplementation(), got, want)
		}
		for _, v := range variants {
			if got := v.single(code, q1, q2, q4, q8); got != want {
				t.Fatalf("variant %s single(n=%d) = %d, want %d", v.name, n, got, want)
			}
		}
	}

	// Extreme bit patterns: all zeros, all 0xFF (overflow check), single plane active, alternating bits.
	patterns := []struct {
		name              string
		c, p1, p2, p4, p8 byte
	}{
		{"all_zero", 0x00, 0x00, 0x00, 0x00, 0x00},
		{"all_ones", 0xFF, 0xFF, 0xFF, 0xFF, 0xFF},
		{"q1_only", 0xFF, 0xFF, 0x00, 0x00, 0x00},
		{"q2_only", 0xFF, 0x00, 0xFF, 0x00, 0x00},
		{"q4_only", 0xFF, 0x00, 0x00, 0xFF, 0x00},
		{"q8_only", 0xFF, 0x00, 0x00, 0x00, 0xFF},
		{"alt_55_aa", 0x55, 0x55, 0xAA, 0x55, 0xAA},
		{"alt_aa_55", 0xAA, 0x55, 0xAA, 0xFF, 0x0F},
	}
	fillBytes := func(n int, v byte) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = v
		}
		return b
	}
	for _, n := range []int{0, 1, 7, 8, 15, 16, 31, 32, 63, 64, 128, 256, 512, 544, 1024} {
		for _, pat := range patterns {
			code := fillBytes(n, pat.c)
			q1 := fillBytes(n, pat.p1)
			q2 := fillBytes(n, pat.p2)
			q4 := fillBytes(n, pat.p4)
			q8 := fillBytes(n, pat.p8)
			want := brqBitProduct4PlaneReferenceByte(code, q1, q2, q4, q8)
			if got := BRQBitProduct4Plane(code, q1, q2, q4, q8); got != want {
				t.Fatalf("pattern=%s n=%d got=%d want=%d", pat.name, n, got, want)
			}
			for _, v := range variants {
				if got := v.single(code, q1, q2, q4, q8); got != want {
					t.Fatalf("variant=%s pattern=%s n=%d got=%d want=%d", v.name, pat.name, n, got, want)
				}
			}
		}
	}
}

func TestBRQBitProduct4PlaneUnalignedOffsets(t *testing.T) {
	rng := rand.New(rand.NewSource(6470))
	variants := brqPopcntAvailableVariantsForTest()

	const maxLen = 300
	const pad = 64
	bufC := make([]byte, maxLen+pad)
	buf1 := make([]byte, maxLen+pad)
	buf2 := make([]byte, maxLen+pad)
	buf4 := make([]byte, maxLen+pad)
	buf8 := make([]byte, maxLen+pad)
	rng.Read(bufC)
	rng.Read(buf1)
	rng.Read(buf2)
	rng.Read(buf4)
	rng.Read(buf8)

	for _, n := range []int{1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 257} {
		for off := 0; off < 64; off += 3 {
			o1 := (off * 5) % 64
			o2 := (off * 7) % 64
			o4 := (off * 11) % 64
			o8 := (off * 13) % 64
			c := bufC[off : off+n]
			q1 := buf1[o1 : o1+n]
			q2 := buf2[o2 : o2+n]
			q4 := buf4[o4 : o4+n]
			q8 := buf8[o8 : o8+n]
			want := brqBitProduct4PlaneReferenceByte(c, q1, q2, q4, q8)
			if got := BRQBitProduct4Plane(c, q1, q2, q4, q8); got != want {
				t.Fatalf("unaligned n=%d off=%d got=%d want=%d", n, off, got, want)
			}
			for _, v := range variants {
				if got := v.single(c, q1, q2, q4, q8); got != want {
					t.Fatalf("variant=%s unaligned n=%d off=%d got=%d want=%d", v.name, n, off, got, want)
				}
			}
		}
	}
}

func TestBRQScoreBatch4PlaneIndexedDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(6471))
	variants := brqPopcntAvailableVariantsForTest()

	byteLens := []int{1, 7, 8, 15, 16, 17, 31, 32, 33, 48, 63, 64, 65, 96, 127, 128, 129, 255, 256, 257, 512, 544}
	batchSizes := []int{0, 1, 2, 3, 7, 16, 32, 64, 77}

	for _, bpc := range byteLens {
		const numRows = 64
		codes := make([]byte, numRows*bpc)
		q1 := make([]byte, bpc)
		q2 := make([]byte, bpc)
		q4 := make([]byte, bpc)
		q8 := make([]byte, bpc)
		rng.Read(codes)
		rng.Read(q1)
		rng.Read(q2)
		rng.Read(q4)
		rng.Read(q8)

		for _, batch := range batchSizes {
			rowIDs := make([]uint32, batch)
			want := make([]uint32, batch)
			for i := 0; i < batch; i++ {
				rid := uint32(rng.Intn(numRows))
				rowIDs[i] = rid
				start := int(rid) * bpc
				want[i] = brqBitProduct4PlaneReferenceByte(codes[start:start+bpc], q1, q2, q4, q8)
			}

			got := make([]uint32, batch)
			if ok := BRQScoreBatch4PlaneIndexed(got, codes, q1, q2, q4, q8, rowIDs, bpc); !ok {
				t.Fatalf("BRQScoreBatch4PlaneIndexed(bpc=%d, batch=%d) returned false", bpc, batch)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("BRQScoreBatch4PlaneIndexed(bpc=%d, batch=%d)[%d] = %d, want %d", bpc, batch, i, got[i], want[i])
				}
			}

			if batch > 0 {
				for _, v := range variants {
					vgot := make([]uint32, batch)
					v.batch(vgot, codes, q1, q2, q4, q8, rowIDs, bpc)
					for i := range want {
						if vgot[i] != want[i] {
							t.Fatalf("variant=%s batch(bpc=%d, batch=%d)[%d] = %d, want %d", v.name, bpc, batch, i, vgot[i], want[i])
						}
					}
				}
			}
		}
	}
}

func TestBRQScoreBatch4PlaneIndexedInvalidShapes(t *testing.T) {
	codes := make([]byte, 4*64)
	q := make([]byte, 64)
	dst := []uint32{0xdeadbeef, 0xfeedface}

	// Out of range rowID
	if ok := BRQScoreBatch4PlaneIndexed(dst, codes, q, q, q, q, []uint32{0, 4}, 64); ok {
		t.Fatalf("expected false for out-of-range rowID")
	}
	if dst[0] != 0xdeadbeef || dst[1] != 0xfeedface {
		t.Fatalf("dst mutated on invalid shape: %#x %#x", dst[0], dst[1])
	}

	// bytesPerCode <= 0
	if ok := BRQScoreBatch4PlaneIndexed(dst, codes, q, q, q, q, []uint32{0}, 0); ok {
		t.Fatalf("expected false for bytesPerCode=0")
	}

	// Short query plane
	if ok := BRQScoreBatch4PlaneIndexed(dst, codes, q[:63], q, q, q, []uint32{0}, 64); ok {
		t.Fatalf("expected false for short q1")
	}
}

var brqBenchSink uint32

func BenchmarkBRQBitProduct(b *testing.B) {
	dimsList := []struct {
		name string
		bpc  int
	}{
		{"384d_64B", 64},
		{"768d_128B", 128},
		{"1536d_256B", 256},
	}

	rng := rand.New(rand.NewSource(6469))
	const numRows = 1024
	const batchSize = 32

	for _, tc := range dimsList {
		codes := make([]byte, numRows*tc.bpc)
		q1 := make([]byte, tc.bpc)
		q2 := make([]byte, tc.bpc)
		q4 := make([]byte, tc.bpc)
		q8 := make([]byte, tc.bpc)
		rng.Read(codes)
		rng.Read(q1)
		rng.Read(q2)
		rng.Read(q4)
		rng.Read(q8)

		rowIDs := make([]uint32, batchSize)
		for i := range rowIDs {
			rowIDs[i] = uint32(rng.Intn(numRows))
		}
		dst := make([]uint32, batchSize)
		code0 := codes[:tc.bpc]

		b.Run(fmt.Sprintf("%s/before_byte", tc.name), func(b *testing.B) {
			var acc uint32
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				acc += brqBitProduct4PlaneReferenceByte(code0, q1, q2, q4, q8)
			}
			brqBenchSink = acc
		})

		b.Run(fmt.Sprintf("%s/purego_u64", tc.name), func(b *testing.B) {
			var acc uint32
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				acc += brqBitProduct4PlaneGeneric(code0, q1, q2, q4, q8)
			}
			brqBenchSink = acc
		})

		b.Run(fmt.Sprintf("%s/after_simd_%s", tc.name, BRQBitProductImplementation()), func(b *testing.B) {
			var acc uint32
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				acc += BRQBitProduct4Plane(code0, q1, q2, q4, q8)
			}
			brqBenchSink = acc
		})

		b.Run(fmt.Sprintf("%s/batch32_before_byte", tc.name), func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j, rid := range rowIDs {
					start := int(rid) * tc.bpc
					dst[j] = brqBitProduct4PlaneReferenceByte(codes[start:start+tc.bpc], q1, q2, q4, q8)
				}
			}
			brqBenchSink = dst[0]
		})

		b.Run(fmt.Sprintf("%s/batch32_after_simd_%s", tc.name, BRQBitProductImplementation()), func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				BRQScoreBatch4PlaneIndexed(dst, codes, q1, q2, q4, q8, rowIDs, tc.bpc)
			}
			brqBenchSink = dst[0]
		})
	}
}
