package collections

import "github.com/snissn/gomap/TreeDB/internal/rabitq"

func rabitqByteTableMismatchWeightPortable(querySignBits []byte, code []byte, byteMismatchWeights []float64) float64 {
	const tableEntries = rabitq.ByteMismatchTableEntries
	n := len(code)
	if n == 0 {
		return 0
	}
	// The checked scorer validates these lengths before reaching the hot loop.
	// Keep the preloads here so portable Go builds have the same fail-fast
	// behavior while giving the compiler enough shape information to remove
	// per-iteration bounds checks in the unrolled loop below.
	_ = querySignBits[n-1]
	_ = byteMismatchWeights[n*tableEntries-1]

	var sum0, sum1, sum2, sum3 float64
	byteIdx := 0
	tableBase := 0
	for ; byteIdx+4 <= n; byteIdx += 4 {
		candidate0 := code[byteIdx]
		candidate1 := code[byteIdx+1]
		candidate2 := code[byteIdx+2]
		candidate3 := code[byteIdx+3]
		query0 := querySignBits[byteIdx]
		query1 := querySignBits[byteIdx+1]
		query2 := querySignBits[byteIdx+2]
		query3 := querySignBits[byteIdx+3]

		sum0 += byteMismatchWeights[tableBase+int(candidate0^query0)]
		sum1 += byteMismatchWeights[tableBase+tableEntries+int(candidate1^query1)]
		sum2 += byteMismatchWeights[tableBase+2*tableEntries+int(candidate2^query2)]
		sum3 += byteMismatchWeights[tableBase+3*tableEntries+int(candidate3^query3)]
		tableBase += 4 * tableEntries
	}
	for ; byteIdx < n; byteIdx++ {
		xorMask := code[byteIdx] ^ querySignBits[byteIdx]
		sum0 += byteMismatchWeights[tableBase+int(xorMask)]
		tableBase += tableEntries
	}
	return (sum0 + sum1) + (sum2 + sum3)
}

func rabitqByteTableMismatchWeightBatch4Portable(querySignBits []byte, code0, code1, code2, code3 []byte, byteMismatchWeights []float64) [4]float64 {
	const tableEntries = rabitq.ByteMismatchTableEntries
	n := len(querySignBits)
	if n == 0 {
		return [4]float64{}
	}
	_ = code0[n-1]
	_ = code1[n-1]
	_ = code2[n-1]
	_ = code3[n-1]
	_ = byteMismatchWeights[n*tableEntries-1]

	var (
		s00, s01, s02, s03 float64
		s10, s11, s12, s13 float64
		s20, s21, s22, s23 float64
		s30, s31, s32, s33 float64
	)
	byteIdx := 0
	tableBase := 0
	for ; byteIdx+4 <= n; byteIdx += 4 {
		q0 := querySignBits[byteIdx]
		q1 := querySignBits[byteIdx+1]
		q2 := querySignBits[byteIdx+2]
		q3 := querySignBits[byteIdx+3]

		t0 := tableBase
		t1 := tableBase + tableEntries
		t2 := tableBase + 2*tableEntries
		t3 := tableBase + 3*tableEntries

		s00 += byteMismatchWeights[t0+int(code0[byteIdx]^q0)]
		s10 += byteMismatchWeights[t0+int(code1[byteIdx]^q0)]
		s20 += byteMismatchWeights[t0+int(code2[byteIdx]^q0)]
		s30 += byteMismatchWeights[t0+int(code3[byteIdx]^q0)]

		s01 += byteMismatchWeights[t1+int(code0[byteIdx+1]^q1)]
		s11 += byteMismatchWeights[t1+int(code1[byteIdx+1]^q1)]
		s21 += byteMismatchWeights[t1+int(code2[byteIdx+1]^q1)]
		s31 += byteMismatchWeights[t1+int(code3[byteIdx+1]^q1)]

		s02 += byteMismatchWeights[t2+int(code0[byteIdx+2]^q2)]
		s12 += byteMismatchWeights[t2+int(code1[byteIdx+2]^q2)]
		s22 += byteMismatchWeights[t2+int(code2[byteIdx+2]^q2)]
		s32 += byteMismatchWeights[t2+int(code3[byteIdx+2]^q2)]

		s03 += byteMismatchWeights[t3+int(code0[byteIdx+3]^q3)]
		s13 += byteMismatchWeights[t3+int(code1[byteIdx+3]^q3)]
		s23 += byteMismatchWeights[t3+int(code2[byteIdx+3]^q3)]
		s33 += byteMismatchWeights[t3+int(code3[byteIdx+3]^q3)]

		tableBase += 4 * tableEntries
	}
	for ; byteIdx < n; byteIdx++ {
		q := querySignBits[byteIdx]
		s00 += byteMismatchWeights[tableBase+int(code0[byteIdx]^q)]
		s10 += byteMismatchWeights[tableBase+int(code1[byteIdx]^q)]
		s20 += byteMismatchWeights[tableBase+int(code2[byteIdx]^q)]
		s30 += byteMismatchWeights[tableBase+int(code3[byteIdx]^q)]
		tableBase += tableEntries
	}
	return [4]float64{
		(s00 + s01) + (s02 + s03),
		(s10 + s11) + (s12 + s13),
		(s20 + s21) + (s22 + s23),
		(s30 + s31) + (s32 + s33),
	}
}
