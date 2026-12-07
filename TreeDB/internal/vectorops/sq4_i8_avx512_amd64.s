//go:build amd64 && !purego

#include "textflag.h"

// AVX-512 VNNI (VPDPBUSD) kernels for unsigned 4-bit packed SQ4 codes × signed int8 query.
//
// Each packed byte holds low nibble (even dim 2*j) and high nibble (odd dim 2*j+1)
// in [0..15]. Widening 32 packed bytes via VPMOVZXBW places byte j in word j's low
// byte (with high byte 0). Shifting word j left by 4 places the high nibble into
// word j's high byte (bits 8..11) and low nibble into bits 4..7. A single
// VPTERNLOGD $0xA8 ((a | b) & 0x0f0f0f0f) produces 64 unsigned nibbles in exact
// linear order, ready for a single 64-byte VPDPBUSD directly into 16 int32 lanes.
//
// Go assembler operand order for VPDPBUSD:
//   VPDPBUSD src_i8, src_u8, dst_i32

// func dotSQ4Int8QueryAVX512VNNI(packed *byte, q *int8, n int) int64
// Precondition: n is a positive multiple of 32 and n <= 1<<20.
TEXT ·dotSQ4Int8QueryAVX512VNNI(SB), NOSPLIT, $0-32
	MOVQ packed+0(FP), SI
	MOVQ q+8(FP), DI
	MOVQ n+16(FP), CX

	// Z14 = 64 × 0x0f (nibble mask).
	MOVL $0x0f0f0f0f, AX
	VMOVD AX, X14
	VPBROADCASTD X14, Z14

	VPXORD Z0, Z0, Z0
	VPXORD Z1, Z1, Z1

	CMPQ CX, $128
	JL sq4_i8_avx512_tail64

sq4_i8_avx512_loop128:
	// First 64 dims (32 packed bytes).
	VPMOVZXBW (SI), Z2
	VPSLLW $4, Z2, Z3
	VPTERNLOGD $0xA8, Z14, Z3, Z2
	VPDPBUSD (DI), Z2, Z0

	// Next 64 dims (32 packed bytes).
	VPMOVZXBW 32(SI), Z4
	VPSLLW $4, Z4, Z5
	VPTERNLOGD $0xA8, Z14, Z5, Z4
	VPDPBUSD 64(DI), Z4, Z1

	ADDQ $64, SI
	ADDQ $128, DI
	SUBQ $128, CX
	CMPQ CX, $128
	JGE sq4_i8_avx512_loop128

sq4_i8_avx512_tail64:
	CMPQ CX, $64
	JL sq4_i8_avx512_collapse
	VPMOVZXBW (SI), Z2
	VPSLLW $4, Z2, Z3
	VPTERNLOGD $0xA8, Z14, Z3, Z2
	VPDPBUSD (DI), Z2, Z0
	ADDQ $32, SI
	ADDQ $64, DI
	SUBQ $64, CX

sq4_i8_avx512_collapse:
	// Collapse Z0 + Z1 into Y0 before any 256-bit tail so upper ZMM halves are preserved.
	VPADDD Z1, Z0, Z0
	VEXTRACTI64X4 $1, Z0, Y1
	VPADDD Y1, Y0, Y0

	CMPQ CX, $32
	JL sq4_i8_avx512_reduce
	VPMOVZXBW (SI), Y2
	VPSLLW $4, Y2, Y3
	VPTERNLOGD $0xA8, Y14, Y3, Y2
	VPDPBUSD (DI), Y2, Y0

sq4_i8_avx512_reduce:
	VEXTRACTI128 $1, Y0, X1
	VPADDD X1, X0, X0
	VPSRLDQ $8, X0, X1
	VPADDD X1, X0, X0
	VPSRLDQ $4, X0, X1
	VPADDD X1, X0, X0
	VMOVQ X0, AX
	MOVLQSX AX, AX
	MOVQ AX, ret+24(FP)
	VZEROUPPER
	RET

// func dotSQ4Int8QueryBatch4AVX512VNNI(p0, p1, p2, p3 *byte, q *int8, n int, out *int64)
// Precondition: n is a positive multiple of 32 and n <= 1<<20.
TEXT ·dotSQ4Int8QueryBatch4AVX512VNNI(SB), NOSPLIT, $0-56
	MOVQ p0+0(FP), R8
	MOVQ p1+8(FP), R9
	MOVQ p2+16(FP), R10
	MOVQ p3+24(FP), R11
	MOVQ q+32(FP), SI
	MOVQ n+40(FP), CX
	MOVQ out+48(FP), DI

	// Z14 = 64 × 0x0f (nibble mask).
	MOVL $0x0f0f0f0f, AX
	VMOVD AX, X14
	VPBROADCASTD X14, Z14

	VPXORD Z0, Z0, Z0
	VPXORD Z1, Z1, Z1
	VPXORD Z2, Z2, Z2
	VPXORD Z3, Z3, Z3

	CMPQ CX, $64
	JL sq4_i8_batch4_avx512_collapse

sq4_i8_batch4_avx512_loop64:
	// Load 64 signed int8 query values once for all 4 rows.
	VMOVDQU64 (SI), Z13

	// Rows 0 & 1 interleaved.
	VPMOVZXBW (R8), Z4
	VPMOVZXBW (R9), Z6
	VPSLLW $4, Z4, Z5
	VPSLLW $4, Z6, Z7
	VPTERNLOGD $0xA8, Z14, Z5, Z4
	VPTERNLOGD $0xA8, Z14, Z7, Z6
	VPDPBUSD Z13, Z4, Z0
	VPDPBUSD Z13, Z6, Z1

	// Rows 2 & 3 interleaved.
	VPMOVZXBW (R10), Z8
	VPMOVZXBW (R11), Z10
	VPSLLW $4, Z8, Z9
	VPSLLW $4, Z10, Z11
	VPTERNLOGD $0xA8, Z14, Z9, Z8
	VPTERNLOGD $0xA8, Z14, Z11, Z10
	VPDPBUSD Z13, Z8, Z2
	VPDPBUSD Z13, Z10, Z3

	ADDQ $32, R8
	ADDQ $32, R9
	ADDQ $32, R10
	ADDQ $32, R11
	ADDQ $64, SI
	SUBQ $64, CX
	CMPQ CX, $64
	JGE sq4_i8_batch4_avx512_loop64

sq4_i8_batch4_avx512_collapse:
	// Collapse Z0..Z3 into Y0..Y3 before optional 32-dim EVEX YMM tail.
	VEXTRACTI64X4 $1, Z0, Y4
	VEXTRACTI64X4 $1, Z1, Y5
	VEXTRACTI64X4 $1, Z2, Y6
	VEXTRACTI64X4 $1, Z3, Y7
	VPADDD Y4, Y0, Y0
	VPADDD Y5, Y1, Y1
	VPADDD Y6, Y2, Y2
	VPADDD Y7, Y3, Y3

	CMPQ CX, $32
	JL sq4_i8_batch4_avx512_reduce

	VMOVDQU64 (SI), Y13

	VPMOVZXBW (R8), Y4
	VPMOVZXBW (R9), Y6
	VPSLLW $4, Y4, Y5
	VPSLLW $4, Y6, Y7
	VPTERNLOGD $0xA8, Y14, Y5, Y4
	VPTERNLOGD $0xA8, Y14, Y7, Y6
	VPDPBUSD Y13, Y4, Y0
	VPDPBUSD Y13, Y6, Y1

	VPMOVZXBW (R10), Y8
	VPMOVZXBW (R11), Y10
	VPSLLW $4, Y8, Y9
	VPSLLW $4, Y10, Y11
	VPTERNLOGD $0xA8, Y14, Y9, Y8
	VPTERNLOGD $0xA8, Y14, Y11, Y10
	VPDPBUSD Y13, Y8, Y2
	VPDPBUSD Y13, Y10, Y3

sq4_i8_batch4_avx512_reduce:
	// Parallel horizontal signed int32 reduction for Y0..Y3 -> out[0..3] (int64).
	VEXTRACTI128 $1, Y0, X4
	VEXTRACTI128 $1, Y1, X5
	VEXTRACTI128 $1, Y2, X6
	VEXTRACTI128 $1, Y3, X7
	VPADDD X4, X0, X0
	VPADDD X5, X1, X1
	VPADDD X6, X2, X2
	VPADDD X7, X3, X3
	VPSRLDQ $8, X0, X4
	VPSRLDQ $8, X1, X5
	VPSRLDQ $8, X2, X6
	VPSRLDQ $8, X3, X7
	VPADDD X4, X0, X0
	VPADDD X5, X1, X1
	VPADDD X6, X2, X2
	VPADDD X7, X3, X3
	VPSRLDQ $4, X0, X4
	VPSRLDQ $4, X1, X5
	VPSRLDQ $4, X2, X6
	VPSRLDQ $4, X3, X7
	VPADDD X4, X0, X0
	VPADDD X5, X1, X1
	VPADDD X6, X2, X2
	VPADDD X7, X3, X3

	VMOVQ X0, AX
	MOVLQSX AX, AX
	MOVQ AX, 0(DI)

	VMOVQ X1, AX
	MOVLQSX AX, AX
	MOVQ AX, 8(DI)

	VMOVQ X2, AX
	MOVLQSX AX, AX
	MOVQ AX, 16(DI)

	VMOVQ X3, AX
	MOVLQSX AX, AX
	MOVQ AX, 24(DI)

	VZEROUPPER
	RET
