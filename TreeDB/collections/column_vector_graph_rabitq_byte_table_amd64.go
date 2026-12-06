//go:build amd64 && !purego

package collections

import "github.com/snissn/gomap/TreeDB/internal/rabitq"

func rabitqByteTableMismatchWeight(querySignBits []byte, code []byte, byteMismatchWeights []float64) float64 {
	n := len(code)
	if n == 0 {
		return 0
	}
	_ = querySignBits[n-1]
	_ = byteMismatchWeights[n*rabitq.ByteMismatchTableEntries-1]
	return rabitqByteTableMismatchWeightAMD64(&querySignBits[0], &code[0], &byteMismatchWeights[0], n)
}

func rabitqByteTableMismatchWeightBatch4(querySignBits []byte, code0, code1, code2, code3 []byte, byteMismatchWeights []float64) [4]float64 {
	n := len(querySignBits)
	if n == 0 {
		return [4]float64{}
	}
	_ = code0[n-1]
	_ = code1[n-1]
	_ = code2[n-1]
	_ = code3[n-1]
	_ = byteMismatchWeights[n*rabitq.ByteMismatchTableEntries-1]
	var out [4]float64
	rabitqByteTableMismatchWeightBatch4AMD64(
		&querySignBits[0],
		&code0[0], &code1[0], &code2[0], &code3[0],
		&byteMismatchWeights[0],
		n,
		&out[0],
	)
	return out
}

// rabitqByteTableMismatchWeightAMD64 sums byteMismatchWeights[i*256 + (code[i]^querySignBits[i])].
// The Go caller must validate that querySignBits and code have at least n bytes and
// that byteMismatchWeights has at least n*256 entries.
//
//go:noescape
func rabitqByteTableMismatchWeightAMD64(querySignBits *byte, code *byte, byteMismatchWeights *float64, n int) float64

// rabitqByteTableMismatchWeightBatch4AMD64 scores 4 candidate codes simultaneously against
// the same querySignBits and byteMismatchWeights table, writing exact float64 sums to out[0..3].
//
//go:noescape
func rabitqByteTableMismatchWeightBatch4AMD64(querySignBits *byte, code0, code1, code2, code3 *byte, byteMismatchWeights *float64, n int, out *float64)
