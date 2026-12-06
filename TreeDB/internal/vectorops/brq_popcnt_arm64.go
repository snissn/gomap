//go:build arm64 && !purego

package vectorops

const brqBitProductImplementation = "arm64_neon_vcnt"

func brqBitProduct4PlaneDispatch(code, q1, q2, q4, q8 []byte) uint32 {
	n := len(code)
	if n >= 16 {
		return brqBitProduct4PlaneARM64NEON(&code[0], &q1[0], &q2[0], &q4[0], &q8[0], n)
	}
	return brqBitProduct4PlaneGeneric(code, q1, q2, q4, q8)
}

func brqScoreBatch4PlaneIndexedDispatch(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int) {
	if bytesPerCode >= 16 {
		brqScoreBatch4PlaneIndexedARM64NEON(&dst[0], &codes[0], &q1[0], &q2[0], &q4[0], &q8[0], &rowIDs[0], bytesPerCode, len(rowIDs))
		return
	}
	brqScoreBatch4PlaneIndexedGeneric(dst, codes, q1, q2, q4, q8, rowIDs, bytesPerCode)
}

//go:noescape
func brqBitProduct4PlaneARM64NEON(code, q1, q2, q4, q8 *byte, n int) uint32

//go:noescape
func brqScoreBatch4PlaneIndexedARM64NEON(dst *uint32, codes *byte, q1, q2, q4, q8 *byte, rowIDs *uint32, bytesPerCode int, rows int)

func brqPopcntAvailableVariantsForTest() []brqPopcntVariantForTest {
	return []brqPopcntVariantForTest{
		{
			name:   "purego_u64",
			single: brqBitProduct4PlaneGeneric,
			batch:  brqScoreBatch4PlaneIndexedGeneric,
		},
		{
			name: "arm64_neon",
			single: func(code, q1, q2, q4, q8 []byte) uint32 {
				n := brqBitProduct4PlaneMinLen(code, q1, q2, q4, q8)
				if n < 16 {
					return brqBitProduct4PlaneGeneric(code, q1, q2, q4, q8)
				}
				return brqBitProduct4PlaneARM64NEON(&code[0], &q1[0], &q2[0], &q4[0], &q8[0], n)
			},
			batch: func(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int) {
				if bytesPerCode < 16 {
					brqScoreBatch4PlaneIndexedGeneric(dst, codes, q1, q2, q4, q8, rowIDs, bytesPerCode)
					return
				}
				brqScoreBatch4PlaneIndexedARM64NEON(&dst[0], &codes[0], &q1[0], &q2[0], &q4[0], &q8[0], &rowIDs[0], bytesPerCode, len(rowIDs))
			},
		},
	}
}
