//go:build amd64 && !purego

#include "textflag.h"

// func rabitqByteTableMismatchWeightAMD64(querySignBits *byte, code *byte, byteMismatchWeights *float64, n int) float64
//
// Preconditions are checked by the Go caller: n > 0, querySignBits and code
// contain at least n bytes, and byteMismatchWeights contains n contiguous
// 256-entry float64 tables.
TEXT ·rabitqByteTableMismatchWeightAMD64(SB), NOSPLIT, $0-40
	MOVQ querySignBits+0(FP), SI
	MOVQ code+8(FP), DI
	MOVQ byteMismatchWeights+16(FP), R8
	MOVQ n+24(FP), CX

	XORPD X0, X0
	XORPD X1, X1
	XORPD X2, X2
	XORPD X3, X3

	CMPQ CX, $4
	JB   rabitq_byte_table_amd64_tail

rabitq_byte_table_amd64_loop4:
	// Load and XOR 4 bytes at once to halve code/query loads and avoid
	// partial-register stalls before SIB table indexing.
	MOVL (DI), R9
	XORL (SI), R9

	MOVQ  R9, AX
	ANDL  $255, AX
	ADDSD (R8)(AX*8), X0

	MOVQ  R9, DX
	SHRL  $8, DX
	ANDL  $255, DX
	ADDSD 2048(R8)(DX*8), X1

	MOVQ  R9, BX
	SHRL  $16, BX
	ANDL  $255, BX
	ADDSD 4096(R8)(BX*8), X2

	SHRL  $24, R9
	ADDSD 6144(R8)(R9*8), X3

	ADDQ $4, SI
	ADDQ $4, DI
	ADDQ $8192, R8
	SUBQ $4, CX
	CMPQ CX, $4
	JAE  rabitq_byte_table_amd64_loop4

rabitq_byte_table_amd64_tail:
	TESTQ CX, CX
	JZ    rabitq_byte_table_amd64_reduce

rabitq_byte_table_amd64_tail_loop:
	MOVBLZX (DI), AX
	MOVBLZX (SI), DX
	XORL    DX, AX
	ADDSD   (R8)(AX*8), X0

	INCQ SI
	INCQ DI
	ADDQ $2048, R8
	DECQ CX
	JNZ  rabitq_byte_table_amd64_tail_loop

rabitq_byte_table_amd64_reduce:
	ADDSD X1, X0
	ADDSD X3, X2
	ADDSD X2, X0
	MOVSD X0, ret+32(FP)
	RET

// func rabitqByteTableMismatchWeightBatch4AMD64(querySignBits *byte, code0, code1, code2, code3 *byte, byteMismatchWeights *float64, n int, out *float64)
//
// Scores 4 candidate rows simultaneously across the same 256-entry float64 byte
// tables using 4 independent XMM accumulators per row (X0..X3, X4..X7, X8..X11,
// X12..X15) so reduction order is bit-for-bit identical to the single-row and
// portable implementations.
TEXT ·rabitqByteTableMismatchWeightBatch4AMD64(SB), NOSPLIT, $0-64
	MOVQ querySignBits+0(FP), SI
	MOVQ code0+8(FP), R8
	MOVQ code1+16(FP), R9
	MOVQ code2+24(FP), R10
	MOVQ code3+32(FP), R11
	MOVQ byteMismatchWeights+40(FP), R12
	MOVQ n+48(FP), CX

	PREFETCHT0 (R8)
	PREFETCHT0 (R9)
	PREFETCHT0 (R10)
	PREFETCHT0 (R11)

	XORPD X0, X0
	XORPD X1, X1
	XORPD X2, X2
	XORPD X3, X3
	XORPD X4, X4
	XORPD X5, X5
	XORPD X6, X6
	XORPD X7, X7
	XORPD X8, X8
	XORPD X9, X9
	XORPD X10, X10
	XORPD X11, X11
	XORPD X12, X12
	XORPD X13, X13
	XORPD X14, X14
	XORPD X15, X15

	CMPQ CX, $4
	JB   rabitq_byte_table_batch4_amd64_tail

rabitq_byte_table_batch4_amd64_loop4:
	TESTQ $60, CX
	JNZ   rabitq_byte_table_batch4_amd64_no_pf
	PREFETCHT0 64(R8)
	PREFETCHT0 64(R9)
	PREFETCHT0 64(R10)
	PREFETCHT0 64(R11)

rabitq_byte_table_batch4_amd64_no_pf:
	// Load 4 bytes of query and 4 bytes of each candidate row once per iteration.
	MOVL (SI), DI
	MOVL (R8), AX
	MOVL (R9), DX
	MOVL (R10), BX
	MOVL (R11), R13
	XORL DI, AX
	XORL DI, DX
	XORL DI, BX
	XORL DI, R13

	// Byte 0 -> X0, X4, X8, X12 (table R12 + 0)
	MOVBLZX AL, R15
	ADDSD   (R12)(R15*8), X0
	MOVBLZX DL, R15
	ADDSD   (R12)(R15*8), X4
	MOVBLZX BL, R15
	ADDSD   (R12)(R15*8), X8
	MOVQ    R13, R15
	ANDL    $255, R15
	ADDSD   (R12)(R15*8), X12

	SHRL $8, AX
	SHRL $8, DX
	SHRL $8, BX
	SHRL $8, R13

	// Byte 1 -> X1, X5, X9, X13 (table R12 + 2048)
	MOVBLZX AL, R15
	ADDSD   2048(R12)(R15*8), X1
	MOVBLZX DL, R15
	ADDSD   2048(R12)(R15*8), X5
	MOVBLZX BL, R15
	ADDSD   2048(R12)(R15*8), X9
	MOVQ    R13, R15
	ANDL    $255, R15
	ADDSD   2048(R12)(R15*8), X13

	SHRL $8, AX
	SHRL $8, DX
	SHRL $8, BX
	SHRL $8, R13

	// Byte 2 -> X2, X6, X10, X14 (table R12 + 4096)
	MOVBLZX AL, R15
	ADDSD   4096(R12)(R15*8), X2
	MOVBLZX DL, R15
	ADDSD   4096(R12)(R15*8), X6
	MOVBLZX BL, R15
	ADDSD   4096(R12)(R15*8), X10
	MOVQ    R13, R15
	ANDL    $255, R15
	ADDSD   4096(R12)(R15*8), X14

	SHRL $8, AX
	SHRL $8, DX
	SHRL $8, BX
	SHRL $8, R13

	// Byte 3 -> X3, X7, X11, X15 (table R12 + 6144); upper 24 bits are already zero.
	ADDSD 6144(R12)(AX*8), X3
	ADDSD 6144(R12)(DX*8), X7
	ADDSD 6144(R12)(BX*8), X11
	ADDSD 6144(R12)(R13*8), X15

	ADDQ $4, SI
	ADDQ $4, R8
	ADDQ $4, R9
	ADDQ $4, R10
	ADDQ $4, R11
	ADDQ $8192, R12
	SUBQ $4, CX
	CMPQ CX, $4
	JAE  rabitq_byte_table_batch4_amd64_loop4

rabitq_byte_table_batch4_amd64_tail:
	TESTQ CX, CX
	JZ    rabitq_byte_table_batch4_amd64_reduce

rabitq_byte_table_batch4_amd64_tail_loop:
	MOVBLZX (SI), DI
	MOVBLZX (R8), AX
	MOVBLZX (R9), DX
	MOVBLZX (R10), BX
	MOVBLZX (R11), R13
	XORL    DI, AX
	XORL    DI, DX
	XORL    DI, BX
	XORL    DI, R13
	ADDSD   (R12)(AX*8), X0
	ADDSD   (R12)(DX*8), X4
	ADDSD   (R12)(BX*8), X8
	ADDSD   (R12)(R13*8), X12

	INCQ SI
	INCQ R8
	INCQ R9
	INCQ R10
	INCQ R11
	ADDQ $2048, R12
	DECQ CX
	JNZ  rabitq_byte_table_batch4_amd64_tail_loop

rabitq_byte_table_batch4_amd64_reduce:
	ADDSD X1, X0
	ADDSD X3, X2
	ADDSD X2, X0

	ADDSD X5, X4
	ADDSD X7, X6
	ADDSD X6, X4

	ADDSD X9, X8
	ADDSD X11, X10
	ADDSD X10, X8

	ADDSD X13, X12
	ADDSD X15, X14
	ADDSD X14, X12

	MOVQ  out+56(FP), AX
	MOVSD X0, 0(AX)
	MOVSD X4, 8(AX)
	MOVSD X8, 16(AX)
	MOVSD X12, 24(AX)
	RET
