//go:build (!amd64 && !arm64) || purego

package vectorops

const brqBitProductImplementation = "purego_u64"

func brqBitProduct4PlaneDispatch(code, q1, q2, q4, q8 []byte) uint32 {
	return brqBitProduct4PlaneGeneric(code, q1, q2, q4, q8)
}

func brqScoreBatch4PlaneIndexedDispatch(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int) {
	brqScoreBatch4PlaneIndexedGeneric(dst, codes, q1, q2, q4, q8, rowIDs, bytesPerCode)
}

func brqPopcntAvailableVariantsForTest() []brqPopcntVariantForTest {
	return []brqPopcntVariantForTest{
		{
			name:   "purego_u64",
			single: brqBitProduct4PlaneGeneric,
			batch:  brqScoreBatch4PlaneIndexedGeneric,
		},
	}
}
