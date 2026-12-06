package colsimd

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
)

var testLengths = []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 257, 1024, 4099}

func TestFilterEqUint8MaskDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, n := range testLengths {
		for _, offset := range []int{0, 1, 3} {
			buf := make([]byte, n+offset)
			for i := range buf {
				buf[i] = byte(rng.Intn(8))
			}
			src := buf[offset:]
			for _, mode := range []string{"random", "all", "none"} {
				switch mode {
				case "all":
					for i := range src {
						src[i] = 5
					}
				case "none":
					for i := range src {
						src[i] = 3
					}
				}
				words := (n + 63) / 64
				gotMask := make([]uint64, words)
				wantMask := make([]uint64, words)
				// Pre-poison dst to ensure all bits are overwritten cleanly.
				for i := range gotMask {
					gotMask[i] = ^uint64(0)
					wantMask[i] = ^uint64(0)
				}
				got := FilterEqUint8Mask(src, 5, gotMask)
				want := filterEqUint8MaskScalar(src, 5, wantMask)
				if got != want || !slices.Equal(gotMask, wantMask) {
					t.Fatalf("FilterEqUint8Mask n=%d offset=%d mode=%s: got=%d want=%d maskEq=%v", n, offset, mode, got, want, slices.Equal(gotMask, wantMask))
				}
				gotCnt := CountEqUint8(src, 5)
				wantCnt := countEqUint8Scalar(src, 5)
				if gotCnt != wantCnt {
					t.Fatalf("CountEqUint8 n=%d offset=%d mode=%s: got=%d want=%d", n, offset, mode, gotCnt, wantCnt)
				}
			}
		}
	}
}

func TestFilterEqUint16MaskDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	for _, n := range testLengths {
		for _, offset := range []int{0, 1, 3} {
			buf := make([]byte, n*2+offset)
			src := buf[offset:]
			for i := 0; i < n; i++ {
				binary.LittleEndian.PutUint16(src[i*2:], uint16(rng.Intn(10)+1000))
			}
			for _, mode := range []string{"random", "all", "none"} {
				switch mode {
				case "all":
					for i := 0; i < n; i++ {
						binary.LittleEndian.PutUint16(src[i*2:], 1005)
					}
				case "none":
					for i := 0; i < n; i++ {
						binary.LittleEndian.PutUint16(src[i*2:], 1003)
					}
				}
				words := (n + 63) / 64
				gotMask := make([]uint64, words)
				wantMask := make([]uint64, words)
				for i := range gotMask {
					gotMask[i] = ^uint64(0)
					wantMask[i] = ^uint64(0)
				}
				got := FilterEqUint16Mask(src, 1005, gotMask)
				want := filterEqUint16MaskScalar(src, 1005, wantMask)
				if got != want || !slices.Equal(gotMask, wantMask) {
					t.Fatalf("FilterEqUint16Mask n=%d offset=%d mode=%s: got=%d want=%d", n, offset, mode, got, want)
				}
				gotCnt := CountEqUint16(src, 1005)
				wantCnt := countEqUint16Scalar(src, 1005)
				if gotCnt != wantCnt {
					t.Fatalf("CountEqUint16 n=%d offset=%d mode=%s: got=%d want=%d", n, offset, mode, gotCnt, wantCnt)
				}
			}
		}
	}
}

func TestFilterEqUint32MaskDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for _, n := range testLengths {
		for _, offset := range []int{0, 1, 3} {
			buf := make([]byte, n*4+offset)
			src := buf[offset:]
			for i := 0; i < n; i++ {
				binary.LittleEndian.PutUint32(src[i*4:], uint32(rng.Intn(10)+70000))
			}
			for _, mode := range []string{"random", "all", "none"} {
				switch mode {
				case "all":
					for i := 0; i < n; i++ {
						binary.LittleEndian.PutUint32(src[i*4:], 70005)
					}
				case "none":
					for i := 0; i < n; i++ {
						binary.LittleEndian.PutUint32(src[i*4:], 70003)
					}
				}
				words := (n + 63) / 64
				gotMask := make([]uint64, words)
				wantMask := make([]uint64, words)
				for i := range gotMask {
					gotMask[i] = ^uint64(0)
					wantMask[i] = ^uint64(0)
				}
				got := FilterEqUint32Mask(src, 70005, gotMask)
				want := filterEqUint32MaskScalar(src, 70005, wantMask)
				if got != want || !slices.Equal(gotMask, wantMask) {
					t.Fatalf("FilterEqUint32Mask n=%d offset=%d mode=%s: got=%d want=%d", n, offset, mode, got, want)
				}
				gotCnt := CountEqUint32(src, 70005)
				wantCnt := countEqUint32Scalar(src, 70005)
				if gotCnt != wantCnt {
					t.Fatalf("CountEqUint32 n=%d offset=%d mode=%s: got=%d want=%d", n, offset, mode, gotCnt, wantCnt)
				}
			}
		}
	}
}

func TestFilterEqUint8IndicesDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	for _, rows := range testLengths {
		v0 := make([]byte, rows)
		v1 := make([]byte, rows)
		v2 := make([]byte, rows)
		for i := 0; i < rows; i++ {
			v0[i] = byte(rng.Intn(3))
			v1[i] = byte(rng.Intn(3))
			v2[i] = byte(rng.Intn(3))
		}
		for _, batchCap := range []int{1, 7, 16, 32, 64, 256} {
			// Test 1-col
			var gotAll, wantAll []int
			dst := make([]int, batchCap)
			for cur := 0; cur < rows; {
				next, n := FilterEq1Uint8Indices(v0, 1, cur, rows, dst)
				gotAll = append(gotAll, dst[:n]...)
				if next <= cur {
					t.Fatalf("FilterEq1Uint8Indices stalled at cur=%d rows=%d", cur, rows)
				}
				cur = next
			}
			for cur := 0; cur < rows; {
				next, n := filterEq1Uint8IndicesScalar(v0, 1, cur, rows, dst)
				wantAll = append(wantAll, dst[:n]...)
				cur = next
			}
			if !slices.Equal(gotAll, wantAll) {
				t.Fatalf("FilterEq1Uint8Indices rows=%d cap=%d mismatch: got %d want %d", rows, batchCap, len(gotAll), len(wantAll))
			}

			// Test 2-col
			gotAll = gotAll[:0]
			wantAll = wantAll[:0]
			for cur := 0; cur < rows; {
				next, n := FilterEq2Uint8Indices(v0, v1, 1, 2, cur, rows, dst)
				gotAll = append(gotAll, dst[:n]...)
				if next <= cur {
					t.Fatalf("FilterEq2Uint8Indices stalled at cur=%d rows=%d", cur, rows)
				}
				cur = next
			}
			for cur := 0; cur < rows; {
				next, n := filterEq2Uint8IndicesScalar(v0, v1, 1, 2, cur, rows, dst)
				wantAll = append(wantAll, dst[:n]...)
				cur = next
			}
			if !slices.Equal(gotAll, wantAll) {
				t.Fatalf("FilterEq2Uint8Indices rows=%d cap=%d mismatch", rows, batchCap)
			}

			// Test 3-col
			gotAll = gotAll[:0]
			wantAll = wantAll[:0]
			for cur := 0; cur < rows; {
				next, n := FilterEq3Uint8Indices(v0, v1, v2, 1, 2, 0, cur, rows, dst)
				gotAll = append(gotAll, dst[:n]...)
				if next <= cur {
					t.Fatalf("FilterEq3Uint8Indices stalled at cur=%d rows=%d", cur, rows)
				}
				cur = next
			}
			for cur := 0; cur < rows; {
				next, n := filterEq3Uint8IndicesScalar(v0, v1, v2, 1, 2, 0, cur, rows, dst)
				wantAll = append(wantAll, dst[:n]...)
				cur = next
			}
			if !slices.Equal(gotAll, wantAll) {
				t.Fatalf("FilterEq3Uint8Indices rows=%d cap=%d mismatch", rows, batchCap)
			}
		}
	}
}

func TestBitmapAndAndExtractDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	for _, words := range []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 64, 131} {
		a := make([]uint64, words)
		b := make([]uint64, words)
		for i := range a {
			if i%5 == 0 {
				a[i] = 0
			} else if i%7 == 0 {
				a[i] = ^uint64(0)
			} else {
				a[i] = rng.Uint64()
			}
			b[i] = rng.Uint64()
		}
		got := make([]uint64, words)
		want := make([]uint64, words)
		BitmapAnd64(got, a, b)
		bitmapAnd64Scalar(want, a, b)
		if !slices.Equal(got, want) {
			t.Fatalf("BitmapAnd64 words=%d mismatch", words)
		}

		got2 := make([]uint64, words)
		gotCnt := BitmapAndCount64(got2, a, b)
		wantCnt := bitmapAndCount64Scalar(want, a, b)
		if gotCnt != wantCnt || !slices.Equal(got2, want) {
			t.Fatalf("BitmapAndCount64 words=%d: gotCnt=%d wantCnt=%d", words, gotCnt, wantCnt)
		}

		for _, trim := range []int{0, 1, 13, 63} {
			maxRow := words*64 - trim
			if maxRow < 0 {
				maxRow = 0
			}
			gotIdx := BitmapExtractIndices(nil, got, maxRow)
			wantIdx := bitmapExtractIndicesScalar(nil, want, maxRow)
			if !slices.Equal(gotIdx, wantIdx) {
				t.Fatalf("BitmapExtractIndices words=%d maxRow=%d: got=%d want=%d", words, maxRow, len(gotIdx), len(wantIdx))
			}
			gotIdx32 := BitmapExtractIndicesU32(nil, got, maxRow)
			wantIdx32 := bitmapExtractIndicesU32Scalar(nil, want, maxRow)
			if !slices.Equal(gotIdx32, wantIdx32) {
				t.Fatalf("BitmapExtractIndicesU32 words=%d maxRow=%d: got=%d want=%d", words, maxRow, len(gotIdx32), len(wantIdx32))
			}
		}
	}
}

func makeDensityBitmap(rng *rand.Rand, words int, pct int) []uint64 {
	bm := make([]uint64, words)
	if pct <= 0 {
		return bm
	}
	if pct >= 100 {
		for i := range bm {
			bm[i] = ^uint64(0)
		}
		return bm
	}
	for w := 0; w < words; w++ {
		var word uint64
		for b := 0; b < 64; b++ {
			if rng.Intn(100) < pct {
				word |= uint64(1) << uint(b)
			}
		}
		bm[w] = word
	}
	return bm
}

func verifyBitmapExtractDifferential(t *testing.T, label string) {
	t.Helper()
	rng := rand.New(rand.NewSource(42))
	densities := []int{0, 1, 5, 10, 25, 50, 75, 95, 100}
	wordCounts := []int{0, 1, 2, 3, 4, 7, 16, 64, 131}
	trims := []int{0, 1, 7, 13, 63}
	const canaryU32 = uint32(0xDEADBEEF)
	const canaryInt = 0x5A5A5A5A

	for _, pct := range densities {
		for _, words := range wordCounts {
			bm := makeDensityBitmap(rng, words, pct)
			maxRows := make([]int, 0, len(trims)+2)
			for _, trim := range trims {
				mr := words*64 - trim
				if mr >= 0 {
					maxRows = append(maxRows, mr)
				}
			}
			maxRows = append(maxRows, words*64+17) // maxRow > len(bitmap)*64

			for _, maxRow := range maxRows {
				wantIdx := bitmapExtractIndicesScalar(nil, bm, maxRow)
				wantIdx32 := bitmapExtractIndicesU32Scalar(nil, bm, maxRow)

				// 1. Nil dst (allocates exact capacity).
				if got := BitmapExtractIndices(nil, bm, maxRow); !slices.Equal(got, wantIdx) {
					t.Fatalf("%s BitmapExtractIndices(nil) pct=%d words=%d maxRow=%d: got len=%d want len=%d", label, pct, words, maxRow, len(got), len(wantIdx))
				}
				if got32 := BitmapExtractIndicesU32(nil, bm, maxRow); !slices.Equal(got32, wantIdx32) {
					t.Fatalf("%s BitmapExtractIndicesU32(nil) pct=%d words=%d maxRow=%d: got len=%d want len=%d", label, pct, words, maxRow, len(got32), len(wantIdx32))
				}

				// 2. Pre-populated dst with canary guard past oldLen+need to detect any SIMD over-write.
				const prefixLen = 3
				const guardLen = 32
				bufInt := make([]int, prefixLen+len(wantIdx)+guardLen)
				for i := range bufInt {
					bufInt[i] = canaryInt
				}
				gotInt := BitmapExtractIndices(bufInt[:prefixLen], bm, maxRow)
				if len(gotInt) != prefixLen+len(wantIdx) || !slices.Equal(gotInt[prefixLen:], wantIdx) {
					t.Fatalf("%s BitmapExtractIndices(canary) pct=%d words=%d maxRow=%d mismatch", label, pct, words, maxRow)
				}
				for i := prefixLen + len(wantIdx); i < len(bufInt); i++ {
					if bufInt[i] != canaryInt {
						t.Fatalf("%s BitmapExtractIndices overwrote canary at +%d (pct=%d words=%d maxRow=%d): got %#x", label, i-(prefixLen+len(wantIdx)), pct, words, maxRow, bufInt[i])
					}
				}

				bufU32 := make([]uint32, prefixLen+len(wantIdx32)+guardLen)
				for i := range bufU32 {
					bufU32[i] = canaryU32
				}
				gotU32 := BitmapExtractIndicesU32(bufU32[:prefixLen], bm, maxRow)
				if len(gotU32) != prefixLen+len(wantIdx32) || !slices.Equal(gotU32[prefixLen:], wantIdx32) {
					t.Fatalf("%s BitmapExtractIndicesU32(canary) pct=%d words=%d maxRow=%d mismatch", label, pct, words, maxRow)
				}
				for i := prefixLen + len(wantIdx32); i < len(bufU32); i++ {
					if bufU32[i] != canaryU32 {
						t.Fatalf("%s BitmapExtractIndicesU32 overwrote canary at +%d (pct=%d words=%d maxRow=%d): got %#x", label, i-(prefixLen+len(wantIdx32)), pct, words, maxRow, bufU32[i])
					}
				}
			}
		}
	}
}

func TestBitmapExtractIndicesDensitiesDifferential(t *testing.T) {
	verifyBitmapExtractDifferential(t, "default")
}

func TestInt64AggregationsDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(6))
	extremes := []int64{math.MinInt64, math.MinInt64 + 1, -1_000_000_000_000, -1, 0, 1, 1_000_000_000_000, math.MaxInt64 - 1, math.MaxInt64}
	for _, n := range testLengths {
		src := make([]int64, n)
		raw := make([]byte, n*8+3)
		rawUnaligned := raw[3:]
		for i := range src {
			if i < len(extremes) && i%3 == 0 {
				src[i] = extremes[i]
			} else {
				src[i] = int64(rng.Uint64())
			}
			binary.LittleEndian.PutUint64(rawUnaligned[i*8:], uint64(src[i]))
		}

		if got, want := SumInt64(src), sumInt64Scalar(src); got != want {
			t.Fatalf("SumInt64 n=%d: got=%d want=%d", n, got, want)
		}
		if got, want := SumInt64LE(rawUnaligned), sumInt64LEScalar(rawUnaligned); got != want {
			t.Fatalf("SumInt64LE n=%d: got=%d want=%d", n, got, want)
		}

		gotMin, gotMax, gotOK := MinMaxInt64(src)
		if n == 0 {
			if gotOK {
				t.Fatalf("MinMaxInt64 empty returned ok=true")
			}
		} else {
			wantMin, wantMax := minMaxInt64Scalar(src)
			if !gotOK || gotMin != wantMin || gotMax != wantMax {
				t.Fatalf("MinMaxInt64 n=%d: got=(%d,%d,%v) want=(%d,%d)", n, gotMin, gotMax, gotOK, wantMin, wantMax)
			}
			gotMinLE, gotMaxLE, gotOKLE := MinMaxInt64LE(rawUnaligned)
			if !gotOKLE || gotMinLE != wantMin || gotMaxLE != wantMax {
				t.Fatalf("MinMaxInt64LE n=%d: got=(%d,%d,%v) want=(%d,%d)", n, gotMinLE, gotMaxLE, gotOKLE, wantMin, wantMax)
			}
		}

		// FilteredSumInt64 with sparse, dense, all-ones, all-zeros mask words
		maskWords := (n + 63) / 64
		mask := make([]uint64, maskWords)
		for i := range mask {
			switch i % 4 {
			case 0:
				mask[i] = 0
			case 1:
				mask[i] = ^uint64(0)
			default:
				mask[i] = rng.Uint64()
			}
		}
		if got, want := FilteredSumInt64(src, mask), filteredSumInt64Scalar(src, mask); got != want {
			t.Fatalf("FilteredSumInt64 n=%d: got=%d want=%d", n, got, want)
		}

		// CountInt64Range including extreme bounds
		for _, bounds := range [][2]int64{
			{math.MinInt64, math.MaxInt64},
			{math.MinInt64, 0},
			{0, math.MaxInt64},
			{-1000, 1000},
			{10, 5}, // empty range
			{math.MinInt64, math.MinInt64},
			{math.MaxInt64, math.MaxInt64},
		} {
			got := CountInt64Range(src, bounds[0], bounds[1])
			want := countInt64RangeScalar(src, bounds[0], bounds[1])
			if got != want {
				t.Fatalf("CountInt64Range n=%d [%d,%d]: got=%d want=%d", n, bounds[0], bounds[1], got, want)
			}
		}
	}
}

func TestSumSecondOfDaySquareLEDifferential(t *testing.T) {
	// Boundary values around exact multiples of 1_000_000, 86_400_000_000, 2^52, negative, extremes.
	special := []int64{
		0, 1, 999_999, 1_000_000, 1_000_001,
		86_399_000_000, 86_399_999_999, 86_400_000_000, 86_400_000_001,
		1_700_000_000_000_000, 1_735_689_600_000_000 - 1, 1_735_689_600_000_000, 1_735_689_600_000_000 + 1,
		(1 << 52) - 2, (1 << 52) - 1, 1 << 52, (1 << 52) + 1,
		-1, -999_999, -1_000_000, -1_000_001, -86_400_000_000, -86_400_000_001,
		math.MinInt64, math.MinInt64 + 1, math.MaxInt64 - 1, math.MaxInt64,
	}
	// Check every special value individually and in 4-element combinations.
	buf := make([]byte, len(special)*8)
	for i, v := range special {
		binary.LittleEndian.PutUint64(buf[i*8:], uint64(v))
	}
	if got, want := SumSecondOfDaySquareLE(buf), sumSecondOfDaySquareLEScalar(buf); got != want {
		t.Fatalf("SumSecondOfDaySquareLE special: got=%d want=%d", got, want)
	}

	// Check dense Bluesky-like timestamps (all in [1.7e15, 1.8e15)) across all lengths & alignments.
	rng := rand.New(rand.NewSource(7))
	for _, n := range testLengths {
		for _, offset := range []int{0, 1, 3} {
			raw := make([]byte, n*8+offset)
			src := raw[offset:]
			for i := 0; i < n; i++ {
				// Mix exact multiples of 1e6, 1e6-1, 86400e6, and random micros.
				var v int64
				switch i % 7 {
				case 0:
					v = 1_720_000_000_000_000 + int64(rng.Intn(86400*365))*1_000_000
				case 1:
					v = 1_720_000_000_000_000 + int64(rng.Intn(86400*365))*1_000_000 - 1
				case 2:
					v = (1 << 52) - int64(rng.Intn(10_000_000)) - 1
				default:
					v = 1_700_000_000_000_000 + rng.Int63n(100_000_000_000_000)
				}
				binary.LittleEndian.PutUint64(src[i*8:], uint64(v))
			}
			got := SumSecondOfDaySquareLE(src)
			want := sumSecondOfDaySquareLEScalar(src)
			if got != want {
				t.Fatalf("SumSecondOfDaySquareLE n=%d offset=%d: got=%d want=%d", n, offset, got, want)
			}
		}
	}
}

// --- Microbenchmarks ---

const benchN = 65536

var (
	benchSinkInt   int
	benchSinkInt64 int64
)

func BenchmarkFilterEqUint8Mask(b *testing.B) {
	rng := rand.New(rand.NewSource(11))
	src := make([]byte, benchN)
	for i := range src {
		src[i] = byte(rng.Intn(16))
	}
	dst := make([]uint64, (benchN+63)/64)
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(benchN)
		var acc int
		for i := 0; i < b.N; i++ {
			acc += FilterEqUint8Mask(src, 7, dst)
		}
		benchSinkInt = acc
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(benchN)
		var acc int
		for i := 0; i < b.N; i++ {
			acc += filterEqUint8MaskScalar(src, 7, dst)
		}
		benchSinkInt = acc
	})
}

func BenchmarkFilterEqUint32Mask(b *testing.B) {
	rng := rand.New(rand.NewSource(12))
	src := make([]byte, benchN*4)
	for i := 0; i < benchN; i++ {
		binary.LittleEndian.PutUint32(src[i*4:], uint32(rng.Intn(16)))
	}
	dst := make([]uint64, (benchN+63)/64)
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(benchN * 4)
		var acc int
		for i := 0; i < b.N; i++ {
			acc += FilterEqUint32Mask(src, 7, dst)
		}
		benchSinkInt = acc
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(benchN * 4)
		var acc int
		for i := 0; i < b.N; i++ {
			acc += filterEqUint32MaskScalar(src, 7, dst)
		}
		benchSinkInt = acc
	})
}

func BenchmarkFilterEq2Uint8Indices(b *testing.B) {
	rng := rand.New(rand.NewSource(13))
	v0 := make([]byte, benchN)
	v1 := make([]byte, benchN)
	for i := 0; i < benchN; i++ {
		v0[i] = byte(rng.Intn(4))
		v1[i] = byte(rng.Intn(8))
	}
	dst := make([]int, 256)
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(benchN * 2)
		var acc int
		for i := 0; i < b.N; i++ {
			for cur := 0; cur < benchN; {
				var n int
				cur, n = FilterEq2Uint8Indices(v0, v1, 1, 2, cur, benchN, dst)
				acc += n
			}
		}
		benchSinkInt = acc
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(benchN * 2)
		var acc int
		for i := 0; i < b.N; i++ {
			for cur := 0; cur < benchN; {
				var n int
				cur, n = filterEq2Uint8IndicesScalar(v0, v1, 1, 2, cur, benchN, dst)
				acc += n
			}
		}
		benchSinkInt = acc
	})
}

func BenchmarkBitmapAnd64(b *testing.B) {
	const words = benchN / 64
	rng := rand.New(rand.NewSource(14))
	a := make([]uint64, words)
	c := make([]uint64, words)
	dst := make([]uint64, words)
	for i := range a {
		a[i] = rng.Uint64()
		c[i] = rng.Uint64()
	}
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(words * 16)
		for i := 0; i < b.N; i++ {
			BitmapAnd64(dst, a, c)
		}
		benchSinkInt64 = int64(dst[0])
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(words * 16)
		for i := 0; i < b.N; i++ {
			bitmapAnd64Scalar(dst, a, c)
		}
		benchSinkInt64 = int64(dst[0])
	})
}

func BenchmarkBitmapExtractIndices(b *testing.B) {
	const words = benchN / 64
	rng := rand.New(rand.NewSource(15))
	bm := make([]uint64, words)
	for i := range bm {
		// ~12.5% density
		bm[i] = rng.Uint64() & rng.Uint64() & rng.Uint64()
	}
	dst := make([]int, 0, benchN)
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(words * 8)
		var acc int
		for i := 0; i < b.N; i++ {
			dst = BitmapExtractIndices(dst[:0], bm, benchN)
			acc += len(dst)
		}
		benchSinkInt = acc
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(words * 8)
		var acc int
		for i := 0; i < b.N; i++ {
			dst = bitmapExtractIndicesScalar(dst[:0], bm, benchN)
			acc += len(dst)
		}
		benchSinkInt = acc
	})
}

func BenchmarkBitmapExtractIndicesU32(b *testing.B) {
	const words = benchN / 64
	for _, pct := range []int{1, 10, 25, 50, 90} {
		rng := rand.New(rand.NewSource(int64(100 + pct)))
		bm := makeDensityBitmap(rng, words, pct)
		dst := make([]uint32, 0, benchN)
		b.Run(fmt.Sprintf("pct=%d/SIMD", pct), func(b *testing.B) {
			b.SetBytes(words * 8)
			var acc int
			for i := 0; i < b.N; i++ {
				dst = BitmapExtractIndicesU32(dst[:0], bm, benchN)
				acc += len(dst)
			}
			benchSinkInt = acc
		})
		b.Run(fmt.Sprintf("pct=%d/Scalar", pct), func(b *testing.B) {
			b.SetBytes(words * 8)
			var acc int
			for i := 0; i < b.N; i++ {
				dst = bitmapExtractIndicesU32Scalar(dst[:0], bm, benchN)
				acc += len(dst)
			}
			benchSinkInt = acc
		})
	}
}

func BenchmarkSumInt64(b *testing.B) {
	src := make([]int64, benchN)
	for i := range src {
		src[i] = int64(i*17 - 1000)
	}
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(benchN * 8)
		var acc int64
		for i := 0; i < b.N; i++ {
			acc += SumInt64(src)
		}
		benchSinkInt64 = acc
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(benchN * 8)
		var acc int64
		for i := 0; i < b.N; i++ {
			acc += sumInt64Scalar(src)
		}
		benchSinkInt64 = acc
	})
}

func BenchmarkMinMaxInt64(b *testing.B) {
	rng := rand.New(rand.NewSource(16))
	src := make([]int64, benchN)
	for i := range src {
		src[i] = int64(rng.Uint64())
	}
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(benchN * 8)
		var acc int64
		for i := 0; i < b.N; i++ {
			mn, mx, _ := MinMaxInt64(src)
			acc += mn ^ mx
		}
		benchSinkInt64 = acc
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(benchN * 8)
		var acc int64
		for i := 0; i < b.N; i++ {
			mn, mx := minMaxInt64Scalar(src)
			acc += mn ^ mx
		}
		benchSinkInt64 = acc
	})
}

func BenchmarkSumSecondOfDaySquareLE(b *testing.B) {
	rng := rand.New(rand.NewSource(17))
	raw := make([]byte, benchN*8)
	for i := 0; i < benchN; i++ {
		v := 1_700_000_000_000_000 + rng.Int63n(100_000_000_000_000)
		binary.LittleEndian.PutUint64(raw[i*8:], uint64(v))
	}
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(benchN * 8)
		var acc int64
		for i := 0; i < b.N; i++ {
			acc += SumSecondOfDaySquareLE(raw)
		}
		benchSinkInt64 = acc
	})
	b.Run("Scalar", func(b *testing.B) {
		b.SetBytes(benchN * 8)
		var acc int64
		for i := 0; i < b.N; i++ {
			acc += sumSecondOfDaySquareLEScalar(raw)
		}
		benchSinkInt64 = acc
	})
}

func TestFilterEqUint8IndicesMaskedDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	const canary = 0x5A5A5A5A

	makeAbs := func(rows int, mode int) []byte {
		if mode == 0 {
			return nil
		}
		n := (rows + 7) >> 3
		buf := make([]byte, n)
		switch mode {
		case 1: // all zero (non-empty slice, no absent bits)
		case 2: // partial (~25% absent)
			for i := 0; i < rows; i++ {
				if rng.Intn(4) == 0 {
					buf[i>>3] |= 1 << uint(i&7)
				}
			}
		case 3: // all set (100% absent)
			for i := range buf {
				buf[i] = 0xFF
			}
		}
		return buf
	}

	rowSizes := []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 131, 513}
	batchCaps := []int{1, 7, 15, 16, 17, 31, 32, 33, 64, 256}
	starts := []int{0, 1, 2, 3, 5, 7, 8, 9, 15, 16, 17, 23, 24, 31}

	for _, rows := range rowSizes {
		v0 := make([]byte, rows)
		v1 := make([]byte, rows)
		v2 := make([]byte, rows)
		for i := 0; i < rows; i++ {
			v0[i] = byte(rng.Intn(3))
			v1[i] = byte(rng.Intn(3))
			v2[i] = byte(rng.Intn(2))
		}

		// Test 2-col across all absent mode combinations.
		for m0 := 0; m0 <= 3; m0++ {
			for m1 := 0; m1 <= 3; m1++ {
				abs0 := makeAbs(rows, m0)
				abs1 := makeAbs(rows, m1)
				for _, batchCap := range batchCaps {
					dstBuf := make([]int, batchCap+16)
					for i := range dstBuf {
						dstBuf[i] = canary
					}
					dst := dstBuf[:batchCap]
					dstScalar := make([]int, batchCap)

					for _, st := range starts {
						if st > rows {
							continue
						}
						var gotAll, wantAll []int
						for cur := st; cur < rows; {
							next, n := FilterEq2Uint8IndicesMasked(v0, v1, 1, 2, abs0, abs1, cur, rows, dst)
							gotAll = append(gotAll, dst[:n]...)
							for k := batchCap; k < len(dstBuf); k++ {
								if dstBuf[k] != canary {
									t.Fatalf("FilterEq2Uint8IndicesMasked overwrote canary at +%d (rows=%d cap=%d st=%d)", k-batchCap, rows, batchCap, st)
								}
							}
							if next <= cur {
								t.Fatalf("FilterEq2Uint8IndicesMasked stalled at cur=%d rows=%d", cur, rows)
							}
							cur = next
						}
						for cur := st; cur < rows; {
							next, n := filterEq2Uint8IndicesMaskedScalar(v0, v1, 1, 2, abs0, abs1, cur, rows, dstScalar)
							wantAll = append(wantAll, dstScalar[:n]...)
							cur = next
						}
						if !slices.Equal(gotAll, wantAll) {
							t.Fatalf("FilterEq2Uint8IndicesMasked rows=%d cap=%d st=%d m0=%d m1=%d: got %d want %d", rows, batchCap, st, m0, m1, len(gotAll), len(wantAll))
						}
					}
				}
			}
		}

		// Test 3-col across representative absent mode combinations (including single/pair/all non-empty).
		absCombos3 := [][3]int{
			{0, 0, 0},
			{2, 0, 0},
			{0, 2, 0},
			{0, 0, 2},
			{2, 2, 0},
			{2, 0, 2},
			{0, 2, 2},
			{1, 1, 1},
			{2, 2, 2},
			{3, 0, 0},
			{0, 3, 2},
			{2, 2, 3},
		}
		for _, combo := range absCombos3 {
			abs0 := makeAbs(rows, combo[0])
			abs1 := makeAbs(rows, combo[1])
			abs2 := makeAbs(rows, combo[2])
			for _, batchCap := range batchCaps {
				dstBuf := make([]int, batchCap+16)
				for i := range dstBuf {
					dstBuf[i] = canary
				}
				dst := dstBuf[:batchCap]
				dstScalar := make([]int, batchCap)

				for _, st := range starts {
					if st > rows {
						continue
					}
					var gotAll, wantAll []int
					for cur := st; cur < rows; {
						next, n := FilterEq3Uint8IndicesMasked(v0, v1, v2, 1, 2, 0, abs0, abs1, abs2, cur, rows, dst)
						gotAll = append(gotAll, dst[:n]...)
						for k := batchCap; k < len(dstBuf); k++ {
							if dstBuf[k] != canary {
								t.Fatalf("FilterEq3Uint8IndicesMasked overwrote canary at +%d (rows=%d cap=%d st=%d)", k-batchCap, rows, batchCap, st)
							}
						}
						if next <= cur {
							t.Fatalf("FilterEq3Uint8IndicesMasked stalled at cur=%d rows=%d", cur, rows)
						}
						cur = next
					}
					for cur := st; cur < rows; {
						next, n := filterEq3Uint8IndicesMaskedScalar(v0, v1, v2, 1, 2, 0, abs0, abs1, abs2, cur, rows, dstScalar)
						wantAll = append(wantAll, dstScalar[:n]...)
						cur = next
					}
					if !slices.Equal(gotAll, wantAll) {
						t.Fatalf("FilterEq3Uint8IndicesMasked rows=%d cap=%d st=%d combo=%v: got %d want %d", rows, batchCap, st, combo, len(gotAll), len(wantAll))
					}
				}
			}
		}
	}
}

func BenchmarkFilterEqUint8IndicesMasked(b *testing.B) {
	rng := rand.New(rand.NewSource(101))
	v0 := make([]byte, benchN)
	v1 := make([]byte, benchN)
	v2 := make([]byte, benchN)
	abs0 := make([]byte, (benchN+7)>>3)
	abs1 := make([]byte, (benchN+7)>>3)
	abs2 := make([]byte, (benchN+7)>>3)
	for i := 0; i < benchN; i++ {
		v0[i] = byte(rng.Intn(8))
		v1[i] = byte(rng.Intn(8))
		v2[i] = byte(rng.Intn(4))
		if rng.Intn(20) == 0 {
			abs0[i>>3] |= 1 << uint(i&7)
		}
		if rng.Intn(20) == 0 {
			abs1[i>>3] |= 1 << uint(i&7)
		}
		if rng.Intn(20) == 0 {
			abs2[i>>3] |= 1 << uint(i&7)
		}
	}
	var dst [256]int

	b.Run("2Col/SIMD", func(b *testing.B) {
		b.SetBytes(benchN * 2)
		var acc int
		for i := 0; i < b.N; i++ {
			for cur := 0; cur < benchN; {
				next, n := FilterEq2Uint8IndicesMasked(v0, v1, 1, 2, abs0, abs1, cur, benchN, dst[:])
				acc += n
				cur = next
			}
		}
		benchSinkInt = acc
	})
	b.Run("2Col/Scalar", func(b *testing.B) {
		b.SetBytes(benchN * 2)
		var acc int
		for i := 0; i < b.N; i++ {
			for cur := 0; cur < benchN; {
				next, n := filterEq2Uint8IndicesMaskedScalar(v0, v1, 1, 2, abs0, abs1, cur, benchN, dst[:])
				acc += n
				cur = next
			}
		}
		benchSinkInt = acc
	})
	b.Run("3Col/SIMD", func(b *testing.B) {
		b.SetBytes(benchN * 3)
		var acc int
		for i := 0; i < b.N; i++ {
			for cur := 0; cur < benchN; {
				next, n := FilterEq3Uint8IndicesMasked(v0, v1, v2, 1, 2, 0, abs0, abs1, abs2, cur, benchN, dst[:])
				acc += n
				cur = next
			}
		}
		benchSinkInt = acc
	})
	b.Run("3Col/Scalar", func(b *testing.B) {
		b.SetBytes(benchN * 3)
		var acc int
		for i := 0; i < b.N; i++ {
			for cur := 0; cur < benchN; {
				next, n := filterEq3Uint8IndicesMaskedScalar(v0, v1, v2, 1, 2, 0, abs0, abs1, abs2, cur, benchN, dst[:])
				acc += n
				cur = next
			}
		}
		benchSinkInt = acc
	})
}
