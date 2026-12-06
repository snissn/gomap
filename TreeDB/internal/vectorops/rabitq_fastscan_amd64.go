//go:build amd64 && !purego

package vectorops

import "golang.org/x/sys/cpu"

var rabitqFastScanAMD64AVX2Available = cpu.X86.HasAVX2

var rabitqFastScanImplementation = rabitqFastScanImplementationAMD64()

func rabitqFastScanImplementationAMD64() string {
	if rabitqFastScanAMD64AVX2Available {
		return "amd64_avx2_vpshufb"
	}
	return "purego_u16"
}

func rabitqFastScanBlock32Dispatch(block []byte, lut []uint8, numNibbles int, out *[32]uint16) {
	if rabitqFastScanAMD64AVX2Available {
		rabitqFastScanBlock32AMD64AVX2(&block[0], &lut[0], numNibbles, &out[0])
		return
	}
	rabitqFastScanBlock32Generic(block, lut, numNibbles, out)
}

//go:noescape
func rabitqFastScanBlock32AMD64AVX2(block *byte, lut *uint8, numNibbles int, out *uint16)

func rabitqFastScanAvailableVariantsForTest() []rabitqFastScanVariantForTest {
	variants := []rabitqFastScanVariantForTest{
		{
			name: "purego_u16",
			fn:   rabitqFastScanBlock32Generic,
		},
	}
	if rabitqFastScanAMD64AVX2Available {
		variants = append(variants, rabitqFastScanVariantForTest{
			name: "amd64_avx2_vpshufb",
			fn: func(block []byte, lut []uint8, numNibbles int, out *[32]uint16) {
				rabitqFastScanBlock32AMD64AVX2(&block[0], &lut[0], numNibbles, &out[0])
			},
		})
	}
	return variants
}
