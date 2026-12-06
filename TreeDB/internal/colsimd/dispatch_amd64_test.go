//go:build amd64 && !purego && !noasm

package colsimd

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestBitmapExtractIndicesAMD64AllDispatchPaths(t *testing.T) {
	origAVX512 := hasAVX512VL
	origAVX2 := hasAVX2
	defer func() {
		hasAVX512VL = origAVX512
		hasAVX2 = origAVX2
	}()

	if origAVX512 {
		hasAVX512VL = true
		hasAVX2 = true
		verifyBitmapExtractDifferential(t, "avx512")
	}
	if origAVX2 {
		hasAVX512VL = false
		hasAVX2 = true
		verifyBitmapExtractDifferential(t, "avx2")
	}
	hasAVX512VL = false
	hasAVX2 = false
	verifyBitmapExtractDifferential(t, "bsfq")
}

func BenchmarkBitmapExtractIndicesU32DispatchPaths(b *testing.B) {
	origAVX512 := hasAVX512VL
	origAVX2 := hasAVX2
	defer func() {
		hasAVX512VL = origAVX512
		hasAVX2 = origAVX2
	}()

	const words = benchN / 64
	for _, pct := range []int{1, 10, 25, 50, 90} {
		rng := rand.New(rand.NewSource(int64(100 + pct)))
		bm := makeDensityBitmap(rng, words, pct)
		dst := make([]uint32, 0, benchN)

		if origAVX512 {
			b.Run(fmt.Sprintf("pct=%d/AVX512", pct), func(b *testing.B) {
				hasAVX512VL = true
				hasAVX2 = true
				b.SetBytes(words * 8)
				var acc int
				for i := 0; i < b.N; i++ {
					dst = BitmapExtractIndicesU32(dst[:0], bm, benchN)
					acc += len(dst)
				}
				benchSinkInt = acc
			})
		}
		if origAVX2 {
			b.Run(fmt.Sprintf("pct=%d/AVX2", pct), func(b *testing.B) {
				hasAVX512VL = false
				hasAVX2 = true
				b.SetBytes(words * 8)
				var acc int
				for i := 0; i < b.N; i++ {
					dst = BitmapExtractIndicesU32(dst[:0], bm, benchN)
					acc += len(dst)
				}
				benchSinkInt = acc
			})
		}
		b.Run(fmt.Sprintf("pct=%d/BSFQ", pct), func(b *testing.B) {
			hasAVX512VL = false
			hasAVX2 = false
			b.SetBytes(words * 8)
			var acc int
			for i := 0; i < b.N; i++ {
				dst = BitmapExtractIndicesU32(dst[:0], bm, benchN)
				acc += len(dst)
			}
			benchSinkInt = acc
		})
	}
}
