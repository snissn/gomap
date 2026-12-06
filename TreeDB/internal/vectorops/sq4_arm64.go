//go:build arm64 && !purego

package vectorops

func fastScanSQ4Block32(block []byte, lut []byte, dims int, out *[32]uint16) {
	if dims > 0 {
		fastScanSQ4Block32ARM64(&block[0], &lut[0], dims, &out[0])
		return
	}
	fastScanSQ4Block32Scalar(block, lut, dims, out)
}

//go:noescape
func fastScanSQ4Block32ARM64(block *byte, lut *byte, dims int, out *uint16)
