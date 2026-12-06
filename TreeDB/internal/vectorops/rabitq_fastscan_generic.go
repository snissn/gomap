//go:build (!amd64 && !arm64) || purego

package vectorops

const rabitqFastScanImplementation = "purego_u16"

func rabitqFastScanBlock32Dispatch(block []byte, lut []uint8, numNibbles int, out *[32]uint16) {
	rabitqFastScanBlock32Generic(block, lut, numNibbles, out)
}

func rabitqFastScanPack32IndexedDispatch(dst []byte, flatCodes []byte, offsets *[RaBitQFastScanBlockWidth]int, codeBytes int) {
	rabitqFastScanPack32IndexedGeneric(dst, flatCodes, offsets, codeBytes)
}

func rabitqFastScanAvailableVariantsForTest() []rabitqFastScanVariantForTest {
	return []rabitqFastScanVariantForTest{
		{
			name: "purego_u16",
			fn:   rabitqFastScanBlock32Generic,
		},
	}
}
