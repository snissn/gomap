package vectorops

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestRaBitQFastScanBlock32_ExactParityAllVariants(t *testing.T) {
	variants := rabitqFastScanAvailableVariantsForTest()
	if len(variants) == 0 {
		t.Fatal("expected at least one fastscan variant")
	}
	rng := rand.New(rand.NewSource(6530))
	dimsList := []int{1, 2, 3, 4, 7, 8, 15, 16, 32, 64, 128, 256, 384, 768, 1024, 1536, 2048}
	for _, dims := range dimsList {
		codeDims := 1
		for codeDims < dims {
			codeDims <<= 1
		}
		codeBytes := (codeDims + 7) / 8
		numNibbles := RaBitQFastScanNumNibbles(codeDims)
		rotated := make([]float32, codeDims)
		for i := range rotated {
			rotated[i] = float32(rng.NormFloat64()) / float32(math.Sqrt(float64(codeDims)))
		}
		lut := make([]uint8, numNibbles*RaBitQFastScanLUTEntryBytes)
		scale, offset := BuildRaBitQFastScanQueryLUT(lut, rotated)
		if scale <= 0 {
			t.Fatalf("dims=%d scale=%v want > 0", dims, scale)
		}
		if offset >= 0 {
			t.Fatalf("dims=%d offset=%v want < 0", dims, offset)
		}

		for _, count := range []int{1, 7, 16, 31, 32} {
			codes := make([][]byte, count)
			flat := make([]byte, count*codeBytes)
			for v := 0; v < count; v++ {
				row := make([]byte, codeBytes)
				for i := 0; i < codeDims; i++ {
					if rng.Intn(2) == 1 {
						row[i>>3] |= 1 << uint(i&7)
					}
				}
				codes[v] = row
				copy(flat[v*codeBytes:(v+1)*codeBytes], row)
			}

			block := make([]byte, RaBitQFastScanBlockBytes(codeBytes))
			PackRaBitQFastScanBlock32(block, codes, codeBytes)

			blockFlat := make([]byte, RaBitQFastScanBlockBytes(codeBytes))
			PackRaBitQFastScanBlock32Flat(blockFlat, flat, codeBytes, count)
			for i := range block {
				if block[i] != blockFlat[i] {
					t.Fatalf("dims=%d count=%d PackRaBitQFastScanBlock32Flat mismatch at byte %d: got %02x want %02x", dims, count, i, blockFlat[i], block[i])
				}
			}

			var want [32]uint16
			rabitqFastScanBlock32Generic(block, lut, numNibbles, &want)

			var dispatched [32]uint16
			RaBitQFastScanBlock32(block, lut, numNibbles, &dispatched)
			if dispatched != want {
				t.Fatalf("dims=%d count=%d dispatch mismatch:\ngot:  %v\nwant: %v", dims, count, dispatched, want)
			}

			for _, variant := range variants {
				var got [32]uint16
				variant.fn(block, lut, numNibbles, &got)
				if got != want {
					t.Fatalf("dims=%d count=%d variant=%s mismatch:\ngot:  %v\nwant: %v", dims, count, variant.name, got, want)
				}
			}

			// Verify reconstructed weighted sign-dot is close to exact float64 sign-dot.
			for v := 0; v < count; v++ {
				var exact float64
				for i := 0; i < codeDims; i++ {
					w := float64(rotated[i])
					if codes[v][i>>3]&(1<<uint(i&7)) != 0 {
						exact += w
					} else {
						exact -= w
					}
				}
				approx := float64(want[v])*scale + offset
				tol := 0.05 * math.Sqrt(float64(codeDims))
				if tol < 0.05 {
					tol = 0.05
				}
				if math.Abs(approx-exact) > tol {
					t.Fatalf("dims=%d count=%d v=%d approx=%v exact=%v diff=%v > tol=%v", dims, count, v, approx, exact, math.Abs(approx-exact), tol)
				}
			}
		}
	}
}

func TestRaBitQFastScanQueryLUT_NoUint16OverflowAtHighDims(t *testing.T) {
	// Adversarial all-equal positive weights at dim=2048 (512 nibbles) and 4096 (1024 nibbles):
	// Every nibble's max entry is hit simultaneously by an all-1s code vector.
	for _, codeDims := range []int{1024, 2048, 4096} {
		numNibbles := RaBitQFastScanNumNibbles(codeDims)
		codeBytes := codeDims / 8
		rotated := make([]float32, codeDims)
		for i := range rotated {
			rotated[i] = 1.0 / float32(math.Sqrt(float64(codeDims)))
		}
		lut := make([]uint8, numNibbles*RaBitQFastScanLUTEntryBytes)
		scale, offset := BuildRaBitQFastScanQueryLUT(lut, rotated)
		if scale <= 0 {
			t.Fatalf("codeDims=%d scale=%v", codeDims, scale)
		}
		// Check sum of max per-nibble LUT entries <= 65535.
		var maxSum uint64
		for g := 0; g < numNibbles; g++ {
			var m uint8
			for nib := 0; nib < 16; nib++ {
				if lut[g*16+nib] > m {
					m = lut[g*16+nib]
				}
			}
			maxSum += uint64(m)
		}
		if maxSum > math.MaxUint16 {
			t.Fatalf("codeDims=%d worst-case LUT sum=%d exceeds uint16 max %d", codeDims, maxSum, math.MaxUint16)
		}

		// All-1s code vector hits max entry in every nibble group.
		allOnes := make([]byte, codeBytes)
		for i := range allOnes {
			allOnes[i] = 0xff
		}
		codes := make([][]byte, 32)
		for v := range codes {
			codes[v] = allOnes
		}
		block := make([]byte, RaBitQFastScanBlockBytes(codeBytes))
		PackRaBitQFastScanBlock32(block, codes, codeBytes)
		var out [32]uint16
		RaBitQFastScanBlock32(block, lut, numNibbles, &out)
		exact := float64(codeDims) / math.Sqrt(float64(codeDims))
		for v := 0; v < 32; v++ {
			if uint64(out[v]) != maxSum {
				t.Fatalf("codeDims=%d v=%d out=%d want maxSum=%d", codeDims, v, out[v], maxSum)
			}
			approx := float64(out[v])*scale + offset
			if math.Abs(approx-exact) > 0.05*exact {
				t.Fatalf("codeDims=%d v=%d approx=%v exact=%v", codeDims, v, approx, exact)
			}
		}
	}
}

func TestRaBitQFastScanBlock32_ZeroAllocs(t *testing.T) {
	const codeDims = 1024
	const codeBytes = codeDims / 8
	numNibbles := RaBitQFastScanNumNibbles(codeDims)
	rotated := make([]float32, codeDims)
	for i := range rotated {
		rotated[i] = float32(i%7-3) * 0.01
	}
	lut := make([]uint8, numNibbles*RaBitQFastScanLUTEntryBytes)
	flat := make([]byte, 32*codeBytes)
	block := make([]byte, RaBitQFastScanBlockBytes(codeBytes))
	var out [32]uint16

	allocsLUT := testing.AllocsPerRun(50, func() {
		_, _ = BuildRaBitQFastScanQueryLUT(lut, rotated)
	})
	if allocsLUT != 0 {
		t.Fatalf("BuildRaBitQFastScanQueryLUT allocs=%v want 0", allocsLUT)
	}
	allocsPack := testing.AllocsPerRun(50, func() {
		PackRaBitQFastScanBlock32Flat(block, flat, codeBytes, 32)
	})
	if allocsPack != 0 {
		t.Fatalf("PackRaBitQFastScanBlock32Flat allocs=%v want 0", allocsPack)
	}
	allocsScore := testing.AllocsPerRun(50, func() {
		RaBitQFastScanBlock32(block, lut, numNibbles, &out)
	})
	if allocsScore != 0 {
		t.Fatalf("RaBitQFastScanBlock32 allocs=%v want 0", allocsScore)
	}
	var byteOffsets [32]int
	for v := range byteOffsets {
		byteOffsets[v] = v * codeBytes
	}
	allocsIndexed := testing.AllocsPerRun(50, func() {
		if !PackRaBitQFastScanBlock32Indexed(block, flat, byteOffsets[:], codeBytes) {
			t.Fatal("PackRaBitQFastScanBlock32Indexed returned false")
		}
	})
	if allocsIndexed != 0 {
		t.Fatalf("PackRaBitQFastScanBlock32Indexed allocs=%v want 0", allocsIndexed)
	}
}

func TestPackRaBitQFastScanBlock32Indexed(t *testing.T) {
	rng := rand.New(rand.NewSource(653002))
	for _, codeBytes := range []int{1, 7, 8, 9, 15, 16, 17, 64, 128, 256} {
		const numRows = 64
		flat := make([]byte, numRows*codeBytes)
		for i := range flat {
			flat[i] = byte(rng.Intn(256))
		}
		for _, count := range []int{1, 4, 15, 16, 31, 32} {
			offsets := make([]int, count)
			codes := make([][]byte, count)
			for v := 0; v < count; v++ {
				row := (v*19 + 5) % numRows
				off := row * codeBytes
				offsets[v] = off
				codes[v] = flat[off : off+codeBytes]
			}
			want := make([]byte, RaBitQFastScanBlockBytes(codeBytes))
			PackRaBitQFastScanBlock32(want, codes, codeBytes)

			got := make([]byte, RaBitQFastScanBlockBytes(codeBytes))
			if !PackRaBitQFastScanBlock32Indexed(got, flat, offsets, codeBytes) {
				t.Fatalf("codeBytes=%d count=%d returned false", codeBytes, count)
			}
			for b := 0; b < codeBytes; b++ {
				for v := 0; v < count; v++ {
					if got[b*RaBitQFastScanBlockWidth+v] != want[b*RaBitQFastScanBlockWidth+v] {
						t.Fatalf("codeBytes=%d count=%d b=%d v=%d got=%#x want=%#x", codeBytes, count, b, v, got[b*RaBitQFastScanBlockWidth+v], want[b*RaBitQFastScanBlockWidth+v])
					}
				}
			}
		}

		// Out-of-bounds offsets must return false cleanly.
		dst := make([]byte, RaBitQFastScanBlockBytes(codeBytes))
		if PackRaBitQFastScanBlock32Indexed(dst, flat, []int{-1}, codeBytes) {
			t.Fatalf("codeBytes=%d negative offset accepted", codeBytes)
		}
		if PackRaBitQFastScanBlock32Indexed(dst, flat, []int{len(flat) - codeBytes + 1}, codeBytes) {
			t.Fatalf("codeBytes=%d OOB offset accepted", codeBytes)
		}
		if PackRaBitQFastScanBlock32Indexed(dst[:RaBitQFastScanBlockBytes(codeBytes)-1], flat, []int{0}, codeBytes) {
			t.Fatalf("codeBytes=%d short dst accepted", codeBytes)
		}
	}
}

func BenchmarkRaBitQFastScanBlock32(b *testing.B) {
	rng := rand.New(rand.NewSource(6530))
	for _, dims := range []int{128, 768, 1536} {
		codeDims := 1
		for codeDims < dims {
			codeDims <<= 1
		}
		codeBytes := codeDims / 8
		numNibbles := RaBitQFastScanNumNibbles(codeDims)
		rotated := make([]float32, codeDims)
		for i := range rotated {
			rotated[i] = float32(rng.NormFloat64()) / float32(math.Sqrt(float64(codeDims)))
		}
		lut := make([]uint8, numNibbles*RaBitQFastScanLUTEntryBytes)
		BuildRaBitQFastScanQueryLUT(lut, rotated)

		flat := make([]byte, 32*codeBytes)
		for i := range flat {
			flat[i] = byte(rng.Intn(256))
		}
		block := make([]byte, RaBitQFastScanBlockBytes(codeBytes))
		PackRaBitQFastScanBlock32Flat(block, flat, codeBytes, 32)

		for _, variant := range rabitqFastScanAvailableVariantsForTest() {
			b.Run(fmt.Sprintf("dim=%d/codeDims=%d/%s", dims, codeDims, variant.name), func(b *testing.B) {
				var out [32]uint16
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					variant.fn(block, lut, numNibbles, &out)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*32), "ns/vec")
			})
		}
	}
}
