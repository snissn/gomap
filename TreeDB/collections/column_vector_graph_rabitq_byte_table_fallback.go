//go:build purego || (!arm64 && !amd64)

package collections

func rabitqByteTableMismatchWeight(querySignBits []byte, code []byte, byteMismatchWeights []float64) float64 {
	return rabitqByteTableMismatchWeightPortable(querySignBits, code, byteMismatchWeights)
}

func rabitqByteTableMismatchWeightBatch4(querySignBits []byte, code0, code1, code2, code3 []byte, byteMismatchWeights []float64) [4]float64 {
	return rabitqByteTableMismatchWeightBatch4Portable(querySignBits, code0, code1, code2, code3, byteMismatchWeights)
}
