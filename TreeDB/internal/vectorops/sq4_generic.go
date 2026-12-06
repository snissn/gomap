//go:build (!amd64 && !arm64) || purego

package vectorops

func fastScanSQ4Block32(block []byte, lut []byte, dims int, out *[32]uint16) {
	fastScanSQ4Block32Scalar(block, lut, dims, out)
}
