//go:build arm64 && !purego

#include "textflag.h"

// func rabitqByteTableMismatchWeightARM64(querySignBits []byte, code []byte, byteMismatchWeights []float64, n int) float64
//
// Preconditions are checked by the Go caller: n == len(code) == len(querySignBits)
// and byteMismatchWeights contains n contiguous 256-entry float64 tables.
TEXT ·rabitqByteTableMismatchWeightARM64(SB), NOSPLIT, $0-88
	MOVD querySignBits_base+0(FP), R0
	MOVD code_base+24(FP), R1
	MOVD byteMismatchWeights_base+48(FP), R2
	MOVD n+72(FP), R3

	FMOVD ZR, F0
	FMOVD ZR, F1
	FMOVD ZR, F2
	FMOVD ZR, F3
	CBZ R3, rabitq_byte_table_arm64_reduce

	CMP $4, R3
	BLT rabitq_byte_table_arm64_tail

rabitq_byte_table_arm64_loop4:
	MOVBU 0(R1), R4
	MOVBU 0(R0), R5
	EOR R5, R4, R4
	FMOVD (R2)(R4<<3), F4
	FADDD F4, F0, F0

	MOVBU 1(R1), R4
	MOVBU 1(R0), R5
	EOR R5, R4, R4
	ADD $2048, R2, R6
	FMOVD (R6)(R4<<3), F4
	FADDD F4, F1, F1

	MOVBU 2(R1), R4
	MOVBU 2(R0), R5
	EOR R5, R4, R4
	ADD $4096, R2, R6
	FMOVD (R6)(R4<<3), F4
	FADDD F4, F2, F2

	MOVBU 3(R1), R4
	MOVBU 3(R0), R5
	EOR R5, R4, R4
	ADD $6144, R2, R6
	FMOVD (R6)(R4<<3), F4
	FADDD F4, F3, F3

	ADD $4, R0
	ADD $4, R1
	ADD $8192, R2
	SUB $4, R3
	CMP $4, R3
	BGE rabitq_byte_table_arm64_loop4

rabitq_byte_table_arm64_tail:
	CBZ R3, rabitq_byte_table_arm64_reduce
	MOVBU (R1), R4
	MOVBU (R0), R5
	EOR R5, R4, R4
	FMOVD (R2)(R4<<3), F4
	FADDD F4, F0, F0
	ADD $1, R0
	ADD $1, R1
	ADD $2048, R2
	SUB $1, R3
	B rabitq_byte_table_arm64_tail

rabitq_byte_table_arm64_reduce:
	FADDD F1, F0, F0
	FADDD F3, F2, F2
	FADDD F2, F0, F0
	FMOVD F0, ret+80(FP)
	RET

// func rabitqByteTableMismatchWeightBatch4ARM64(querySignBits *byte, code0, code1, code2, code3 *byte, byteMismatchWeights *float64, n int, out *float64)
//
// Scores 4 candidate rows simultaneously across the same 256-entry float64 byte
// tables using 4 independent FP64 accumulators per row (F0..F3, F4..F7, F8..F11,
// F12..F15) so reduction order is bit-for-bit identical to the single-row and
// portable implementations.
TEXT ·rabitqByteTableMismatchWeightBatch4ARM64(SB), NOSPLIT, $0-64
	MOVD querySignBits+0(FP), R0
	MOVD code0+8(FP), R1
	MOVD code1+16(FP), R2
	MOVD code2+24(FP), R3
	MOVD code3+32(FP), R4
	MOVD byteMismatchWeights+40(FP), R5
	MOVD n+48(FP), R6
	MOVD out+56(FP), R7

	PRFM (R1), PLDL1KEEP
	PRFM (R2), PLDL1KEEP
	PRFM (R3), PLDL1KEEP
	PRFM (R4), PLDL1KEEP

	FMOVD ZR, F0
	FMOVD ZR, F1
	FMOVD ZR, F2
	FMOVD ZR, F3
	FMOVD ZR, F4
	FMOVD ZR, F5
	FMOVD ZR, F6
	FMOVD ZR, F7
	FMOVD ZR, F8
	FMOVD ZR, F9
	FMOVD ZR, F10
	FMOVD ZR, F11
	FMOVD ZR, F12
	FMOVD ZR, F13
	FMOVD ZR, F14
	FMOVD ZR, F15
	CBZ   R6, rabitq_byte_table_batch4_arm64_reduce

	CMP $4, R6
	BLT rabitq_byte_table_batch4_arm64_tail

rabitq_byte_table_batch4_arm64_loop4:
	TST  $60, R6
	BNE  rabitq_byte_table_batch4_arm64_no_pf
	PRFM 64(R1), PLDL1KEEP
	PRFM 64(R2), PLDL1KEEP
	PRFM 64(R3), PLDL1KEEP
	PRFM 64(R4), PLDL1KEEP

rabitq_byte_table_batch4_arm64_no_pf:
	// Byte 0 -> F0, F4, F8, F12 (table R5 + 0)
	MOVBU 0(R0), R8
	MOVBU 0(R1), R9
	MOVBU 0(R2), R10
	MOVBU 0(R3), R11
	MOVBU 0(R4), R12
	EOR   R8, R9, R9
	EOR   R8, R10, R10
	EOR   R8, R11, R11
	EOR   R8, R12, R12
	FMOVD (R5)(R9<<3), F16
	FMOVD (R5)(R10<<3), F17
	FMOVD (R5)(R11<<3), F18
	FMOVD (R5)(R12<<3), F19
	FADDD F16, F0, F0
	FADDD F17, F4, F4
	FADDD F18, F8, F8
	FADDD F19, F12, F12

	// Byte 1 -> F1, F5, F9, F13 (table R5 + 2048)
	ADD   $2048, R5, R13
	MOVBU 1(R0), R8
	MOVBU 1(R1), R9
	MOVBU 1(R2), R10
	MOVBU 1(R3), R11
	MOVBU 1(R4), R12
	EOR   R8, R9, R9
	EOR   R8, R10, R10
	EOR   R8, R11, R11
	EOR   R8, R12, R12
	FMOVD (R13)(R9<<3), F16
	FMOVD (R13)(R10<<3), F17
	FMOVD (R13)(R11<<3), F18
	FMOVD (R13)(R12<<3), F19
	FADDD F16, F1, F1
	FADDD F17, F5, F5
	FADDD F18, F9, F9
	FADDD F19, F13, F13

	// Byte 2 -> F2, F6, F10, F14 (table R5 + 4096)
	ADD   $4096, R5, R13
	MOVBU 2(R0), R8
	MOVBU 2(R1), R9
	MOVBU 2(R2), R10
	MOVBU 2(R3), R11
	MOVBU 2(R4), R12
	EOR   R8, R9, R9
	EOR   R8, R10, R10
	EOR   R8, R11, R11
	EOR   R8, R12, R12
	FMOVD (R13)(R9<<3), F16
	FMOVD (R13)(R10<<3), F17
	FMOVD (R13)(R11<<3), F18
	FMOVD (R13)(R12<<3), F19
	FADDD F16, F2, F2
	FADDD F17, F6, F6
	FADDD F18, F10, F10
	FADDD F19, F14, F14

	// Byte 3 -> F3, F7, F11, F15 (table R5 + 6144)
	ADD   $6144, R5, R13
	MOVBU 3(R0), R8
	MOVBU 3(R1), R9
	MOVBU 3(R2), R10
	MOVBU 3(R3), R11
	MOVBU 3(R4), R12
	EOR   R8, R9, R9
	EOR   R8, R10, R10
	EOR   R8, R11, R11
	EOR   R8, R12, R12
	FMOVD (R13)(R9<<3), F16
	FMOVD (R13)(R10<<3), F17
	FMOVD (R13)(R11<<3), F18
	FMOVD (R13)(R12<<3), F19
	FADDD F16, F3, F3
	FADDD F17, F7, F7
	FADDD F18, F11, F11
	FADDD F19, F15, F15

	ADD $4, R0
	ADD $4, R1
	ADD $4, R2
	ADD $4, R3
	ADD $4, R4
	ADD $8192, R5
	SUB $4, R6
	CMP $4, R6
	BGE rabitq_byte_table_batch4_arm64_loop4

rabitq_byte_table_batch4_arm64_tail:
	CBZ   R6, rabitq_byte_table_batch4_arm64_reduce
	MOVBU (R0), R8
	MOVBU (R1), R9
	MOVBU (R2), R10
	MOVBU (R3), R11
	MOVBU (R4), R12
	EOR   R8, R9, R9
	EOR   R8, R10, R10
	EOR   R8, R11, R11
	EOR   R8, R12, R12
	FMOVD (R5)(R9<<3), F16
	FMOVD (R5)(R10<<3), F17
	FMOVD (R5)(R11<<3), F18
	FMOVD (R5)(R12<<3), F19
	FADDD F16, F0, F0
	FADDD F17, F4, F4
	FADDD F18, F8, F8
	FADDD F19, F12, F12

	ADD $1, R0
	ADD $1, R1
	ADD $1, R2
	ADD $1, R3
	ADD $1, R4
	ADD $2048, R5
	SUB $1, R6
	B   rabitq_byte_table_batch4_arm64_tail

rabitq_byte_table_batch4_arm64_reduce:
	FADDD F1, F0, F0
	FADDD F3, F2, F2
	FADDD F2, F0, F0

	FADDD F5, F4, F4
	FADDD F7, F6, F6
	FADDD F6, F4, F4

	FADDD F9, F8, F8
	FADDD F11, F10, F10
	FADDD F10, F8, F8

	FADDD F13, F12, F12
	FADDD F15, F14, F14
	FADDD F14, F12, F12

	FMOVD F0, 0(R7)
	FMOVD F4, 8(R7)
	FMOVD F8, 16(R7)
	FMOVD F12, 24(R7)
	RET
