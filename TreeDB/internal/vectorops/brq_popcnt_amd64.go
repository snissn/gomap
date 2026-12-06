//go:build amd64 && !purego

package vectorops

import "golang.org/x/sys/cpu"

var (
	brqPopcntAMD64AVX512Available = cpu.X86.HasAVX512F && cpu.X86.HasAVX512VPOPCNTDQ
	brqPopcntAMD64AVX2Available   = cpu.X86.HasAVX2 && cpu.X86.HasPOPCNT
)

var brqBitProductImplementation = brqBitProductImplementationAMD64()

func brqBitProductImplementationAMD64() string {
	switch {
	case brqPopcntAMD64AVX512Available:
		return "amd64_avx512_vpopcntdq"
	case brqPopcntAMD64AVX2Available:
		return "amd64_avx2_pshufb"
	default:
		return "purego_u64"
	}
}

func brqBitProduct4PlaneDispatch(code, q1, q2, q4, q8 []byte) uint32 {
	n := len(code)
	switch {
	case brqPopcntAMD64AVX512Available && n >= 64:
		return brqBitProduct4PlaneAMD64AVX512(&code[0], &q1[0], &q2[0], &q4[0], &q8[0], n)
	case brqPopcntAMD64AVX2Available && n >= 32:
		return brqBitProduct4PlaneAMD64AVX2(&code[0], &q1[0], &q2[0], &q4[0], &q8[0], n)
	default:
		return brqBitProduct4PlaneGeneric(code, q1, q2, q4, q8)
	}
}

func brqScoreBatch4PlaneIndexedDispatch(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int) {
	rows := len(rowIDs)
	switch {
	case brqPopcntAMD64AVX512Available && bytesPerCode >= 64:
		brqScoreBatch4PlaneIndexedAMD64AVX512(&dst[0], &codes[0], &q1[0], &q2[0], &q4[0], &q8[0], &rowIDs[0], bytesPerCode, rows)
	case brqPopcntAMD64AVX2Available && bytesPerCode >= 32:
		brqScoreBatch4PlaneIndexedAMD64AVX2(&dst[0], &codes[0], &q1[0], &q2[0], &q4[0], &q8[0], &rowIDs[0], bytesPerCode, rows)
	default:
		brqScoreBatch4PlaneIndexedGeneric(dst, codes, q1, q2, q4, q8, rowIDs, bytesPerCode)
	}
}

//go:noescape
func brqBitProduct4PlaneAMD64AVX512(code, q1, q2, q4, q8 *byte, n int) uint32

//go:noescape
func brqBitProduct4PlaneAMD64AVX2(code, q1, q2, q4, q8 *byte, n int) uint32

//go:noescape
func brqScoreBatch4PlaneIndexedAMD64AVX512(dst *uint32, codes *byte, q1, q2, q4, q8 *byte, rowIDs *uint32, bytesPerCode int, rows int)

//go:noescape
func brqScoreBatch4PlaneIndexedAMD64AVX2(dst *uint32, codes *byte, q1, q2, q4, q8 *byte, rowIDs *uint32, bytesPerCode int, rows int)

func brqPopcntAvailableVariantsForTest() []brqPopcntVariantForTest {
	variants := []brqPopcntVariantForTest{
		{
			name:   "purego_u64",
			single: brqBitProduct4PlaneGeneric,
			batch:  brqScoreBatch4PlaneIndexedGeneric,
		},
	}
	if brqPopcntAMD64AVX2Available {
		variants = append(variants, brqPopcntVariantForTest{
			name: "amd64_avx2",
			single: func(code, q1, q2, q4, q8 []byte) uint32 {
				n := brqBitProduct4PlaneMinLen(code, q1, q2, q4, q8)
				if n == 0 {
					return 0
				}
				return brqBitProduct4PlaneAMD64AVX2(&code[0], &q1[0], &q2[0], &q4[0], &q8[0], n)
			},
			batch: func(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int) {
				if bytesPerCode < 32 {
					brqScoreBatch4PlaneIndexedGeneric(dst, codes, q1, q2, q4, q8, rowIDs, bytesPerCode)
					return
				}
				brqScoreBatch4PlaneIndexedAMD64AVX2(&dst[0], &codes[0], &q1[0], &q2[0], &q4[0], &q8[0], &rowIDs[0], bytesPerCode, len(rowIDs))
			},
		})
	}
	if brqPopcntAMD64AVX512Available {
		variants = append(variants, brqPopcntVariantForTest{
			name: "amd64_avx512",
			single: func(code, q1, q2, q4, q8 []byte) uint32 {
				n := brqBitProduct4PlaneMinLen(code, q1, q2, q4, q8)
				if n == 0 {
					return 0
				}
				return brqBitProduct4PlaneAMD64AVX512(&code[0], &q1[0], &q2[0], &q4[0], &q8[0], n)
			},
			batch: func(dst []uint32, codes []byte, q1, q2, q4, q8 []byte, rowIDs []uint32, bytesPerCode int) {
				if bytesPerCode < 64 {
					brqScoreBatch4PlaneIndexedGeneric(dst, codes, q1, q2, q4, q8, rowIDs, bytesPerCode)
					return
				}
				brqScoreBatch4PlaneIndexedAMD64AVX512(&dst[0], &codes[0], &q1[0], &q2[0], &q4[0], &q8[0], &rowIDs[0], bytesPerCode, len(rowIDs))
			},
		})
	}
	return variants
}
