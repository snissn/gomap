//go:build arm64 && !purego

package vectorops

const rabitqFastScanImplementation = "arm64_neon_vtbl"

func rabitqFastScanBlock32Dispatch(block []byte, lut []uint8, numNibbles int, out *[32]uint16) {
	rabitqFastScanBlock32ARM64NEON(&block[0], &lut[0], numNibbles, &out[0])
}

//go:noescape
func rabitqFastScanBlock32ARM64NEON(block *byte, lut *uint8, numNibbles int, out *uint16)

func rabitqFastScanPack32IndexedDispatch(dst []byte, flatCodes []byte, offsets *[RaBitQFastScanBlockWidth]int, codeBytes int) {
	rabitqFastScanPack32IndexedGeneric(dst, flatCodes, offsets, codeBytes)
}

func rabitqFastScanAvailableVariantsForTest() []rabitqFastScanVariantForTest {
	return []rabitqFastScanVariantForTest{
		{
			name: "purego_u16",
			fn:   rabitqFastScanBlock32Generic,
		},
		{
			name: "arm64_neon_vtbl",
			fn: func(block []byte, lut []uint8, numNibbles int, out *[32]uint16) {
				rabitqFastScanBlock32ARM64NEON(&block[0], &lut[0], numNibbles, &out[0])
			},
		},
	}
}
