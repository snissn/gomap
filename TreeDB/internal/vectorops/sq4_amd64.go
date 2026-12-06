//go:build amd64 && !purego

package vectorops

import "github.com/klauspost/cpuid/v2"

var sq4AMD64HasAVX2 = cpuid.CPU.Supports(cpuid.AVX2)

func fastScanSQ4Block32(block []byte, lut []byte, dims int, out *[32]uint16) {
	if sq4AMD64HasAVX2 && dims > 0 {
		fastScanSQ4Block32AVX2(&block[0], &lut[0], dims, &out[0])
		return
	}
	fastScanSQ4Block32Scalar(block, lut, dims, out)
}

//go:noescape
func fastScanSQ4Block32AVX2(block *byte, lut *byte, dims int, out *uint16)
