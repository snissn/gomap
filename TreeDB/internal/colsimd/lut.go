//go:build (amd64 || arm64) && !purego && !noasm

package colsimd

// bitmapExtractU32LUT maps each 8-bit mask m in [0, 255] to its packed set-bit
// offsets [b0, b1, ..., b_{k-1}, 0, ...] as 8 uint32 lanes (256 * 32B = 8 KiB,
// resident in L1d). Shared by AVX2 (amd64) and NEON (arm64) dense bitmap
// extraction kernels.
var bitmapExtractU32LUT [256][8]uint32

// bitmapExtractPopcntLUT maps each 8-bit mask m in [0, 255] to its popcount.
// Used by the ARM64 NEON dense bitmap extraction kernel.
var bitmapExtractPopcntLUT [256]uint8

func init() {
	for m := 0; m < 256; m++ {
		k := 0
		for b := 0; b < 8; b++ {
			if m&(1<<uint(b)) != 0 {
				bitmapExtractU32LUT[m][k] = uint32(b)
				k++
			}
		}
		bitmapExtractPopcntLUT[m] = uint8(k)
	}
}
