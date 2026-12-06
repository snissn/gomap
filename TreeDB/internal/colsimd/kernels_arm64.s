//go:build arm64 && !purego && !noasm

#include "textflag.h"

// Bit-position mask for NEON 16-byte -> 16-bit movemask via pairwise adds.
DATA ·neonBitMask<>(SB)/8, $0x8040201008040201
DATA ·neonBitMask<>+8(SB)/8, $0x8040201008040201
GLOBL ·neonBitMask<>(SB), RODATA|NOPTR, $16

// func filterEqUint8MaskNEON(src *byte, words int, target uint64, dst *uint64) int
TEXT ·filterEqUint8MaskNEON(SB), NOSPLIT, $0-40
	MOVD src+0(FP), R0
	MOVD words+8(FP), R1
	MOVD target+16(FP), R2
	MOVD dst+24(FP), R3
	MOVD $0, R4                  // total match count

	VDUP R2, V0.B16
	MOVD $·neonBitMask<>(SB), R5
	VLD1 (R5), [V7.B16]

feq8_mask_loop:
	CBZ R1, feq8_mask_done
	VLD1.P 64(R0), [V1.B16, V2.B16, V3.B16, V4.B16]
	VCMEQ V0.B16, V1.B16, V1.B16
	VCMEQ V0.B16, V2.B16, V2.B16
	VCMEQ V0.B16, V3.B16, V3.B16
	VCMEQ V0.B16, V4.B16, V4.B16

	VAND V7.B16, V1.B16, V1.B16
	VAND V7.B16, V2.B16, V2.B16
	VAND V7.B16, V3.B16, V3.B16
	VAND V7.B16, V4.B16, V4.B16

	// 4x ADDP packs 64 byte masks into V1.D[0] as little-endian uint64.
	WORD $0x4E22BC21 // ADDP V1.16B, V1.16B, V2.16B
	WORD $0x4E24BC63 // ADDP V3.16B, V3.16B, V4.16B
	WORD $0x4E23BC21 // ADDP V1.16B, V1.16B, V3.16B
	WORD $0x4E21BC21 // ADDP V1.16B, V1.16B, V1.16B

	VMOV V1.D[0], R6
	MOVD.P R6, 8(R3)

	// Popcount R6 via VCNT + VADDV on low 8 bytes (V1.B8).
	VCNT V1.B8, V5.B8
	WORD $0x0E31B8A5 // ADDV B5, V5.8B
	VMOV V5.B[0], R7
	ADD R7, R4, R4

	SUB $1, R1
	B feq8_mask_loop

feq8_mask_done:
	MOVD R4, ret+32(FP)
	RET

// func filterEqUint16MaskNEON(src *byte, words int, target uint64, dst *uint64) int
TEXT ·filterEqUint16MaskNEON(SB), NOSPLIT, $0-40
	MOVD src+0(FP), R0
	MOVD words+8(FP), R1
	MOVD target+16(FP), R2
	MOVD dst+24(FP), R3
	MOVD $0, R4

	VDUP R2, V0.H8
	MOVD $·neonBitMask<>(SB), R5
	VLD1 (R5), [V7.B16]

feq16_mask_loop:
	CBZ R1, feq16_mask_done
	// First 32 uint16 (64 bytes) -> V1, V2 (16B each)
	VLD1.P 64(R0), [V1.H8, V2.H8, V3.H8, V4.H8]
	VCMEQ V0.H8, V1.H8, V1.H8
	VCMEQ V0.H8, V2.H8, V2.H8
	VCMEQ V0.H8, V3.H8, V3.H8
	VCMEQ V0.H8, V4.H8, V4.H8
	WORD $0x4E021821 // UZP1 V1.16B, V1.16B, V2.16B
	WORD $0x4E041862 // UZP1 V2.16B, V3.16B, V4.16B

	// Second 32 uint16 (64 bytes) -> V3, V4 (16B each)
	VLD1.P 64(R0), [V3.H8, V4.H8, V5.H8, V6.H8]
	VCMEQ V0.H8, V3.H8, V3.H8
	VCMEQ V0.H8, V4.H8, V4.H8
	VCMEQ V0.H8, V5.H8, V5.H8
	VCMEQ V0.H8, V6.H8, V6.H8
	WORD $0x4E041863 // UZP1 V3.16B, V3.16B, V4.16B
	WORD $0x4E0618A4 // UZP1 V4.16B, V5.16B, V6.16B

	VAND V7.B16, V1.B16, V1.B16
	VAND V7.B16, V2.B16, V2.B16
	VAND V7.B16, V3.B16, V3.B16
	VAND V7.B16, V4.B16, V4.B16

	WORD $0x4E22BC21 // ADDP V1.16B, V1.16B, V2.16B
	WORD $0x4E24BC63 // ADDP V3.16B, V3.16B, V4.16B
	WORD $0x4E23BC21 // ADDP V1.16B, V1.16B, V3.16B
	WORD $0x4E21BC21 // ADDP V1.16B, V1.16B, V1.16B

	VMOV V1.D[0], R6
	MOVD.P R6, 8(R3)

	VCNT V1.B8, V5.B8
	WORD $0x0E31B8A5 // ADDV B5, V5.8B
	VMOV V5.B[0], R7
	ADD R7, R4, R4

	SUB $1, R1
	B feq16_mask_loop

feq16_mask_done:
	MOVD R4, ret+32(FP)
	RET

// func filterEqUint32MaskNEON(src *byte, words int, target uint64, dst *uint64) int
TEXT ·filterEqUint32MaskNEON(SB), NOSPLIT, $0-40
	MOVD src+0(FP), R0
	MOVD words+8(FP), R1
	MOVD target+16(FP), R2
	MOVD dst+24(FP), R3
	MOVD $0, R4

	VDUP R2, V0.S4
	MOVD $·neonBitMask<>(SB), R5
	VLD1 (R5), [V7.B16]

feq32_mask_loop:
	CBZ R1, feq32_mask_done

	// Group 0: 16 uint32 (64B) -> V1.16B
	VLD1.P 64(R0), [V1.S4, V2.S4, V3.S4, V4.S4]
	VCMEQ V0.S4, V1.S4, V1.S4
	VCMEQ V0.S4, V2.S4, V2.S4
	VCMEQ V0.S4, V3.S4, V3.S4
	VCMEQ V0.S4, V4.S4, V4.S4
	WORD $0x4E421821 // UZP1 V1.8H, V1.8H, V2.8H
	WORD $0x4E441863 // UZP1 V3.8H, V3.8H, V4.8H
	WORD $0x4E031821 // UZP1 V1.16B, V1.16B, V3.16B

	// Group 1: 16 uint32 (64B) -> V2.16B
	VLD1.P 64(R0), [V2.S4, V3.S4, V4.S4, V5.S4]
	VCMEQ V0.S4, V2.S4, V2.S4
	VCMEQ V0.S4, V3.S4, V3.S4
	VCMEQ V0.S4, V4.S4, V4.S4
	VCMEQ V0.S4, V5.S4, V5.S4
	WORD $0x4E431842 // UZP1 V2.8H, V2.8H, V3.8H
	WORD $0x4E451884 // UZP1 V4.8H, V4.8H, V5.8H
	WORD $0x4E041842 // UZP1 V2.16B, V2.16B, V4.16B

	// Group 2: 16 uint32 (64B) -> V3.16B
	VLD1.P 64(R0), [V3.S4, V4.S4, V5.S4, V6.S4]
	VCMEQ V0.S4, V3.S4, V3.S4
	VCMEQ V0.S4, V4.S4, V4.S4
	VCMEQ V0.S4, V5.S4, V5.S4
	VCMEQ V0.S4, V6.S4, V6.S4
	WORD $0x4E441863 // UZP1 V3.8H, V3.8H, V4.8H
	WORD $0x4E4618A5 // UZP1 V5.8H, V5.8H, V6.8H
	WORD $0x4E051863 // UZP1 V3.16B, V3.16B, V5.16B

	// Group 3: 16 uint32 (64B) -> V4.16B
	VLD1.P 64(R0), [V8.S4, V9.S4, V10.S4, V11.S4]
	VCMEQ V0.S4, V8.S4, V8.S4
	VCMEQ V0.S4, V9.S4, V9.S4
	VCMEQ V0.S4, V10.S4, V10.S4
	VCMEQ V0.S4, V11.S4, V11.S4
	WORD $0x4E491908 // UZP1 V8.8H, V8.8H, V9.8H
	WORD $0x4E4B194A // UZP1 V10.8H, V10.8H, V11.8H
	WORD $0x4E0A1904 // UZP1 V4.16B, V8.16B, V10.16B

	VAND V7.B16, V1.B16, V1.B16
	VAND V7.B16, V2.B16, V2.B16
	VAND V7.B16, V3.B16, V3.B16
	VAND V7.B16, V4.B16, V4.B16

	WORD $0x4E22BC21 // ADDP V1.16B, V1.16B, V2.16B
	WORD $0x4E24BC63 // ADDP V3.16B, V3.16B, V4.16B
	WORD $0x4E23BC21 // ADDP V1.16B, V1.16B, V3.16B
	WORD $0x4E21BC21 // ADDP V1.16B, V1.16B, V1.16B

	VMOV V1.D[0], R6
	MOVD.P R6, 8(R3)

	VCNT V1.B8, V5.B8
	WORD $0x0E31B8A5 // ADDV B5, V5.8B
	VMOV V5.B[0], R7
	ADD R7, R4, R4

	SUB $1, R1
	B feq32_mask_loop

feq32_mask_done:
	MOVD R4, ret+32(FP)
	RET

// func countEqUint8NEON(src *byte, n int, target uint64) int
TEXT ·countEqUint8NEON(SB), NOSPLIT, $0-32
	MOVD src+0(FP), R0
	MOVD n+8(FP), R1
	MOVD target+16(FP), R2
	MOVD $0, R3

	VDUP R2, V0.B16

ceq8_loop64:
	CMP $64, R1
	BLT ceq8_loop16
	VLD1.P 64(R0), [V1.B16, V2.B16, V3.B16, V4.B16]
	VCMEQ V0.B16, V1.B16, V1.B16
	VCMEQ V0.B16, V2.B16, V2.B16
	VCMEQ V0.B16, V3.B16, V3.B16
	VCMEQ V0.B16, V4.B16, V4.B16
	// Sum -1s (0xFF) as unsigned via USHR #7 (becomes 0 or 1) then VADD.
	VUSHR $7, V1.B16, V1.B16
	VUSHR $7, V2.B16, V2.B16
	VUSHR $7, V3.B16, V3.B16
	VUSHR $7, V4.B16, V4.B16
	VADD V2.B16, V1.B16, V1.B16
	VADD V4.B16, V3.B16, V3.B16
	VADD V3.B16, V1.B16, V1.B16
	WORD $0x4E31B821 // ADDV B1, V1.16B
	VMOV V1.B[0], R4
	ADD R4, R3, R3
	SUB $64, R1
	B ceq8_loop64

ceq8_loop16:
	CMP $16, R1
	BLT ceq8_tail
	VLD1.P 16(R0), [V1.B16]
	VCMEQ V0.B16, V1.B16, V1.B16
	VUSHR $7, V1.B16, V1.B16
	WORD $0x4E31B821 // ADDV B1, V1.16B
	VMOV V1.B[0], R4
	ADD R4, R3, R3
	SUB $16, R1
	B ceq8_loop16

ceq8_tail:
	CBZ R1, ceq8_done
	MOVBU.P 1(R0), R5
	CMP R2, R5
	BNE ceq8_tail_next
	ADD $1, R3
ceq8_tail_next:
	SUB $1, R1
	B ceq8_tail

ceq8_done:
	MOVD R3, ret+24(FP)
	RET

// func countEqUint16NEON(src *byte, n int, target uint64) int
TEXT ·countEqUint16NEON(SB), NOSPLIT, $0-32
	MOVD src+0(FP), R0
	MOVD n+8(FP), R1
	MOVD target+16(FP), R2
	MOVD $0, R3

	VDUP R2, V0.H8

ceq16_loop32:
	CMP $32, R1
	BLT ceq16_loop8
	VLD1.P 64(R0), [V1.H8, V2.H8, V3.H8, V4.H8]
	VCMEQ V0.H8, V1.H8, V1.H8
	VCMEQ V0.H8, V2.H8, V2.H8
	VCMEQ V0.H8, V3.H8, V3.H8
	VCMEQ V0.H8, V4.H8, V4.H8
	VUSHR $15, V1.H8, V1.H8
	VUSHR $15, V2.H8, V2.H8
	VUSHR $15, V3.H8, V3.H8
	VUSHR $15, V4.H8, V4.H8
	VADD V2.H8, V1.H8, V1.H8
	VADD V4.H8, V3.H8, V3.H8
	VADD V3.H8, V1.H8, V1.H8
	WORD $0x4E71B821 // ADDV H1, V1.8H
	VMOV V1.H[0], R4
	ADD R4, R3, R3
	SUB $32, R1
	B ceq16_loop32

ceq16_loop8:
	CMP $8, R1
	BLT ceq16_tail
	VLD1.P 16(R0), [V1.H8]
	VCMEQ V0.H8, V1.H8, V1.H8
	VUSHR $15, V1.H8, V1.H8
	WORD $0x4E71B821 // ADDV H1, V1.8H
	VMOV V1.H[0], R4
	ADD R4, R3, R3
	SUB $8, R1
	B ceq16_loop8

ceq16_tail:
	CBZ R1, ceq16_done
	MOVHU.P 2(R0), R5
	CMP R2, R5
	BNE ceq16_tail_next
	ADD $1, R3
ceq16_tail_next:
	SUB $1, R1
	B ceq16_tail

ceq16_done:
	MOVD R3, ret+24(FP)
	RET

// func countEqUint32NEON(src *byte, n int, target uint64) int
TEXT ·countEqUint32NEON(SB), NOSPLIT, $0-32
	MOVD src+0(FP), R0
	MOVD n+8(FP), R1
	MOVD target+16(FP), R2
	MOVD $0, R3

	VDUP R2, V0.S4

ceq32_loop16:
	CMP $16, R1
	BLT ceq32_loop4
	VLD1.P 64(R0), [V1.S4, V2.S4, V3.S4, V4.S4]
	VCMEQ V0.S4, V1.S4, V1.S4
	VCMEQ V0.S4, V2.S4, V2.S4
	VCMEQ V0.S4, V3.S4, V3.S4
	VCMEQ V0.S4, V4.S4, V4.S4
	VUSHR $31, V1.S4, V1.S4
	VUSHR $31, V2.S4, V2.S4
	VUSHR $31, V3.S4, V3.S4
	VUSHR $31, V4.S4, V4.S4
	VADD V2.S4, V1.S4, V1.S4
	VADD V4.S4, V3.S4, V3.S4
	VADD V3.S4, V1.S4, V1.S4
	WORD $0x4EB1B821 // ADDV S1, V1.4S
	VMOV V1.S[0], R4
	ADD R4, R3, R3
	SUB $16, R1
	B ceq32_loop16

ceq32_loop4:
	CMP $4, R1
	BLT ceq32_tail
	VLD1.P 16(R0), [V1.S4]
	VCMEQ V0.S4, V1.S4, V1.S4
	VUSHR $31, V1.S4, V1.S4
	WORD $0x4EB1B821 // ADDV S1, V1.4S
	VMOV V1.S[0], R4
	ADD R4, R3, R3
	SUB $4, R1
	B ceq32_loop4

ceq32_tail:
	CBZ R1, ceq32_done
	MOVWU.P 4(R0), R5
	CMP R2, R5
	BNE ceq32_tail_next
	ADD $1, R3
ceq32_tail_next:
	SUB $1, R1
	B ceq32_tail

ceq32_done:
	MOVD R3, ret+24(FP)
	RET

// func filterEq1Uint8IndicesNEON(v0 *byte, c0 uint64, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq1Uint8IndicesNEON(SB), NOSPLIT, $0-64
	MOVD v0+0(FP), R0
	MOVD c0+8(FP), R1
	MOVD start+16(FP), R2        // row
	MOVD rows+24(FP), R3
	MOVD dst+32(FP), R4
	MOVD limit+40(FP), R5
	MOVD $0, R6                  // n (written count)

	ADD R2, R0, R0               // v0 + start
	SUB $16, R3, R7              // rows - 16
	SUB $16, R5, R8              // limit - 16

	VDUP R1, V0.B16
	MOVD $·neonBitMask<>(SB), R9
	VLD1 (R9), [V7.B16]

feq1_idx_loop:
	CMP R7, R2
	BGT feq1_idx_done
	CMP R8, R6
	BGT feq1_idx_done

	VLD1.P 16(R0), [V1.B16]
	VCMEQ V0.B16, V1.B16, V1.B16
	VAND V7.B16, V1.B16, V1.B16
	WORD $0x4E21BC21 // ADDP V1.16B, V1.16B, V1.16B
	WORD $0x4E21BC21 // ADDP V1.16B, V1.16B, V1.16B
	WORD $0x4E21BC21 // ADDP V1.16B, V1.16B, V1.16B
	VMOV V1.H[0], R10
	CBZ R10, feq1_idx_next

feq1_idx_bits:
	RBIT R10, R11
	CLZ R11, R11
	ADD R2, R11, R12
	MOVD.P R12, 8(R4)
	ADD $1, R6
	SUB $1, R10, R11
	AND R11, R10, R10
	CBNZ R10, feq1_idx_bits

feq1_idx_next:
	ADD $16, R2
	B feq1_idx_loop

feq1_idx_done:
	MOVD R2, ret+48(FP)
	MOVD R6, ret1+56(FP)
	RET

// func filterEq2Uint8IndicesNEON(v0, v1 *byte, c0, c1 uint64, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq2Uint8IndicesNEON(SB), NOSPLIT, $0-80
	MOVD v0+0(FP), R0
	MOVD v1+8(FP), R1
	MOVD c0+16(FP), R9
	MOVD c1+24(FP), R10
	MOVD start+32(FP), R2        // row
	MOVD rows+40(FP), R3
	MOVD dst+48(FP), R4
	MOVD limit+56(FP), R5
	MOVD $0, R6                  // n

	ADD R2, R0, R0
	ADD R2, R1, R1
	SUB $16, R3, R7
	SUB $16, R5, R8

	VDUP R9, V0.B16
	VDUP R10, V1.B16
	MOVD $·neonBitMask<>(SB), R9
	VLD1 (R9), [V7.B16]

feq2_idx_loop:
	CMP R7, R2
	BGT feq2_idx_done
	CMP R8, R6
	BGT feq2_idx_done

	VLD1.P 16(R0), [V2.B16]
	VLD1.P 16(R1), [V3.B16]
	VCMEQ V0.B16, V2.B16, V2.B16
	VCMEQ V1.B16, V3.B16, V3.B16
	VAND V3.B16, V2.B16, V2.B16
	VAND V7.B16, V2.B16, V2.B16
	WORD $0x4E22BC42 // ADDP V2.16B, V2.16B, V2.16B
	WORD $0x4E22BC42 // ADDP V2.16B, V2.16B, V2.16B
	WORD $0x4E22BC42 // ADDP V2.16B, V2.16B, V2.16B
	VMOV V2.H[0], R10
	CBZ R10, feq2_idx_next

feq2_idx_bits:
	RBIT R10, R11
	CLZ R11, R11
	ADD R2, R11, R12
	MOVD.P R12, 8(R4)
	ADD $1, R6
	SUB $1, R10, R11
	AND R11, R10, R10
	CBNZ R10, feq2_idx_bits

feq2_idx_next:
	ADD $16, R2
	B feq2_idx_loop

feq2_idx_done:
	MOVD R2, ret+64(FP)
	MOVD R6, ret1+72(FP)
	RET

// func filterEq3Uint8IndicesNEON(v0, v1, v2 *byte, c0, c1, c2 uint64, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq3Uint8IndicesNEON(SB), NOSPLIT, $0-96
	MOVD v0+0(FP), R0
	MOVD v1+8(FP), R1
	MOVD v2+16(FP), R13
	MOVD c0+24(FP), R9
	MOVD c1+32(FP), R10
	MOVD c2+40(FP), R11
	MOVD start+48(FP), R2        // row
	MOVD rows+56(FP), R3
	MOVD dst+64(FP), R4
	MOVD limit+72(FP), R5
	MOVD $0, R6                  // n

	ADD R2, R0, R0
	ADD R2, R1, R1
	ADD R2, R13, R13
	SUB $16, R3, R7
	SUB $16, R5, R8

	VDUP R9, V0.B16
	VDUP R10, V1.B16
	VDUP R11, V2.B16
	MOVD $·neonBitMask<>(SB), R9
	VLD1 (R9), [V7.B16]

feq3_idx_loop:
	CMP R7, R2
	BGT feq3_idx_done
	CMP R8, R6
	BGT feq3_idx_done

	VLD1.P 16(R0), [V3.B16]
	VLD1.P 16(R1), [V4.B16]
	VLD1.P 16(R13), [V5.B16]
	VCMEQ V0.B16, V3.B16, V3.B16
	VCMEQ V1.B16, V4.B16, V4.B16
	VCMEQ V2.B16, V5.B16, V5.B16
	VAND V4.B16, V3.B16, V3.B16
	VAND V5.B16, V3.B16, V3.B16
	VAND V7.B16, V3.B16, V3.B16
	WORD $0x4E23BC63 // ADDP V3.16B, V3.16B, V3.16B
	WORD $0x4E23BC63 // ADDP V3.16B, V3.16B, V3.16B
	WORD $0x4E23BC63 // ADDP V3.16B, V3.16B, V3.16B
	VMOV V3.H[0], R10
	CBZ R10, feq3_idx_next

feq3_idx_bits:
	RBIT R10, R11
	CLZ R11, R11
	ADD R2, R11, R12
	MOVD.P R12, 8(R4)
	ADD $1, R6
	SUB $1, R10, R11
	AND R11, R10, R10
	CBNZ R10, feq3_idx_bits

feq3_idx_next:
	ADD $16, R2
	B feq3_idx_loop

feq3_idx_done:
	MOVD R2, ret+80(FP)
	MOVD R6, ret1+88(FP)
	RET

// func filterEq2Uint8IndicesMaskedNEON(v0, v1 *byte, c0, c1 uint64, abs0, abs1 *byte, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq2Uint8IndicesMaskedNEON(SB), NOSPLIT, $0-96
	MOVD v0+0(FP), R0
	MOVD v1+8(FP), R1
	MOVD c0+16(FP), R9
	MOVD c1+24(FP), R10
	MOVD abs0+32(FP), R14
	MOVD abs1+40(FP), R15
	MOVD start+48(FP), R2        // row (8-row aligned)
	MOVD rows+56(FP), R3
	MOVD dst+64(FP), R4
	MOVD limit+72(FP), R5
	MOVD $0, R6                  // n

	ADD R2, R0, R0
	ADD R2, R1, R1
	SUB $16, R3, R7
	SUB $16, R5, R8

	VDUP R9, V0.B16
	VDUP R10, V1.B16
	MOVD $·neonBitMask<>(SB), R9
	VLD1 (R9), [V7.B16]

feq2m_idx_loop:
	CMP R7, R2
	BGT feq2m_idx_done
	CMP R8, R6
	BGT feq2m_idx_done

	VLD1.P 16(R0), [V2.B16]
	VLD1.P 16(R1), [V3.B16]
	VCMEQ V0.B16, V2.B16, V2.B16
	VCMEQ V1.B16, V3.B16, V3.B16
	VAND V3.B16, V2.B16, V2.B16
	VAND V7.B16, V2.B16, V2.B16
	WORD $0x4E22BC42 // ADDP V2.16B, V2.16B, V2.16B
	WORD $0x4E22BC42 // ADDP V2.16B, V2.16B, V2.16B
	WORD $0x4E22BC42 // ADDP V2.16B, V2.16B, V2.16B
	VMOV V2.H[0], R10
	CBZ R10, feq2m_idx_next

	LSR $3, R2, R11
	CBZ R14, feq2m_idx_no_abs0
	ADD R11, R14, R12
	MOVHU (R12), R12
	BIC R12, R10, R10
feq2m_idx_no_abs0:
	CBZ R15, feq2m_idx_no_abs1
	ADD R11, R15, R12
	MOVHU (R12), R12
	BIC R12, R10, R10
feq2m_idx_no_abs1:
	CBZ R10, feq2m_idx_next

feq2m_idx_bits:
	RBIT R10, R11
	CLZ R11, R11
	ADD R2, R11, R12
	MOVD.P R12, 8(R4)
	ADD $1, R6
	SUB $1, R10, R11
	AND R11, R10, R10
	CBNZ R10, feq2m_idx_bits

feq2m_idx_next:
	ADD $16, R2
	B feq2m_idx_loop

feq2m_idx_done:
	MOVD R2, ret+80(FP)
	MOVD R6, ret1+88(FP)
	RET

// func filterEq3Uint8IndicesMaskedNEON(v0, v1, v2 *byte, c0, c1, c2 uint64, abs0, abs1, abs2 *byte, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq3Uint8IndicesMaskedNEON(SB), NOSPLIT, $0-120
	MOVD v0+0(FP), R0
	MOVD v1+8(FP), R1
	MOVD v2+16(FP), R13
	MOVD c0+24(FP), R9
	MOVD c1+32(FP), R10
	MOVD c2+40(FP), R11
	MOVD abs0+48(FP), R14
	MOVD abs1+56(FP), R15
	MOVD abs2+64(FP), R16
	MOVD start+72(FP), R2        // row (8-row aligned)
	MOVD rows+80(FP), R3
	MOVD dst+88(FP), R4
	MOVD limit+96(FP), R5
	MOVD $0, R6                  // n

	ADD R2, R0, R0
	ADD R2, R1, R1
	ADD R2, R13, R13
	SUB $16, R3, R7
	SUB $16, R5, R8

	VDUP R9, V0.B16
	VDUP R10, V1.B16
	VDUP R11, V2.B16
	MOVD $·neonBitMask<>(SB), R9
	VLD1 (R9), [V7.B16]

feq3m_idx_loop:
	CMP R7, R2
	BGT feq3m_idx_done
	CMP R8, R6
	BGT feq3m_idx_done

	VLD1.P 16(R0), [V3.B16]
	VLD1.P 16(R1), [V4.B16]
	VLD1.P 16(R13), [V5.B16]
	VCMEQ V0.B16, V3.B16, V3.B16
	VCMEQ V1.B16, V4.B16, V4.B16
	VCMEQ V2.B16, V5.B16, V5.B16
	VAND V4.B16, V3.B16, V3.B16
	VAND V5.B16, V3.B16, V3.B16
	VAND V7.B16, V3.B16, V3.B16
	WORD $0x4E23BC63 // ADDP V3.16B, V3.16B, V3.16B
	WORD $0x4E23BC63 // ADDP V3.16B, V3.16B, V3.16B
	WORD $0x4E23BC63 // ADDP V3.16B, V3.16B, V3.16B
	VMOV V3.H[0], R10
	CBZ R10, feq3m_idx_next

	LSR $3, R2, R11
	CBZ R14, feq3m_idx_no_abs0
	ADD R11, R14, R12
	MOVHU (R12), R12
	BIC R12, R10, R10
feq3m_idx_no_abs0:
	CBZ R15, feq3m_idx_no_abs1
	ADD R11, R15, R12
	MOVHU (R12), R12
	BIC R12, R10, R10
feq3m_idx_no_abs1:
	CBZ R16, feq3m_idx_no_abs2
	ADD R11, R16, R12
	MOVHU (R12), R12
	BIC R12, R10, R10
feq3m_idx_no_abs2:
	CBZ R10, feq3m_idx_next

feq3m_idx_bits:
	RBIT R10, R11
	CLZ R11, R11
	ADD R2, R11, R12
	MOVD.P R12, 8(R4)
	ADD $1, R6
	SUB $1, R10, R11
	AND R11, R10, R10
	CBNZ R10, feq3m_idx_bits

feq3m_idx_next:
	ADD $16, R2
	B feq3m_idx_loop

feq3m_idx_done:
	MOVD R2, ret+104(FP)
	MOVD R6, ret1+112(FP)
	RET

// func bitmapAnd64NEON(dst, a, b *uint64, n int)
TEXT ·bitmapAnd64NEON(SB), NOSPLIT, $0-32
	MOVD dst+0(FP), R0
	MOVD a+8(FP), R1
	MOVD b+16(FP), R2
	MOVD n+24(FP), R3

band_loop4:
	CMP $4, R3
	BLT band_loop2
	VLD1.P 32(R1), [V0.B16, V1.B16]
	VLD1.P 32(R2), [V2.B16, V3.B16]
	VAND V2.B16, V0.B16, V0.B16
	VAND V3.B16, V1.B16, V1.B16
	VST1.P [V0.B16, V1.B16], 32(R0)
	SUB $4, R3
	B band_loop4

band_loop2:
	CMP $2, R3
	BLT band_tail
	VLD1.P 16(R1), [V0.B16]
	VLD1.P 16(R2), [V2.B16]
	VAND V2.B16, V0.B16, V0.B16
	VST1.P [V0.B16], 16(R0)
	SUB $2, R3
	B band_loop2

band_tail:
	CBZ R3, band_done
	MOVD.P 8(R1), R4
	MOVD.P 8(R2), R5
	AND R5, R4, R4
	MOVD.P R4, 8(R0)
	SUB $1, R3
	B band_tail

band_done:
	RET

// func bitmapAndCount64NEON(dst, a, b *uint64, n int) int
TEXT ·bitmapAndCount64NEON(SB), NOSPLIT, $0-40
	MOVD dst+0(FP), R0
	MOVD a+8(FP), R1
	MOVD b+16(FP), R2
	MOVD n+24(FP), R3
	MOVD $0, R4

bandc_loop4:
	CMP $4, R3
	BLT bandc_tail
	VLD1.P 32(R1), [V0.B16, V1.B16]
	VLD1.P 32(R2), [V2.B16, V3.B16]
	VAND V2.B16, V0.B16, V0.B16
	VAND V3.B16, V1.B16, V1.B16
	VST1.P [V0.B16, V1.B16], 32(R0)
	VCNT V0.B16, V0.B16
	VCNT V1.B16, V1.B16
	VADD V1.B16, V0.B16, V0.B16
	WORD $0x4E303800 // UADDLV H0, V0.16B
	VMOV V0.H[0], R5
	ADD R5, R4, R4
	SUB $4, R3
	B bandc_loop4

bandc_tail:
	CBZ R3, bandc_done
	MOVD.P 8(R1), R5
	MOVD.P 8(R2), R6
	AND R6, R5, R5
	MOVD.P R5, 8(R0)
	VMOV R5, V0.D[0]
	VCNT V0.B8, V0.B8
	WORD $0x0E31B800 // ADDV B0, V0.8B
	VMOV V0.B[0], R7
	ADD R7, R4, R4
	SUB $1, R3
	B bandc_tail

bandc_done:
	MOVD R4, ret+32(FP)
	RET

// func bitmapExtractIndicesARM64(dst *int, bitmap *uint64, words int) int
TEXT ·bitmapExtractIndicesARM64(SB), NOSPLIT, $0-32
	MOVD dst+0(FP), R0
	MOVD bitmap+8(FP), R1
	MOVD words+16(FP), R2
	MOVD $0, R3                  // written
	MOVD $0, R4                  // base = wordIndex * 64

bext_loop:
	CBZ R2, bext_done
	MOVD.P 8(R1), R5
	CBZ R5, bext_next

bext_bits:
	RBIT R5, R6
	CLZ R6, R6
	ADD R4, R6, R7
	MOVD.P R7, 8(R0)
	ADD $1, R3
	SUB $1, R5, R6
	AND R6, R5, R5
	CBNZ R5, bext_bits

bext_next:
	ADD $64, R4
	SUB $1, R2
	B bext_loop

bext_done:
	MOVD R3, ret+24(FP)
	RET

// func bitmapExtractIndicesU32ARM64(dst *uint32, bitmap *uint64, words int) int
TEXT ·bitmapExtractIndicesU32ARM64(SB), NOSPLIT, $0-32
	MOVD dst+0(FP), R0
	MOVD bitmap+8(FP), R1
	MOVD words+16(FP), R2
	MOVD $0, R3                  // written
	MOVD $0, R4                  // base = wordIndex * 64

bext32_loop:
	CBZ R2, bext32_done
	MOVD.P 8(R1), R5
	CBZ R5, bext32_next

bext32_bits:
	RBIT R5, R6
	CLZ R6, R6
	ADD R4, R6, R7
	MOVW.P R7, 4(R0)
	ADD $1, R3
	SUB $1, R5, R6
	AND R6, R5, R5
	CBNZ R5, bext32_bits

bext32_next:
	ADD $64, R4
	SUB $1, R2
	B bext32_loop

bext32_done:
	MOVD R3, ret+24(FP)
	RET

// func bitmapExtractIndicesU32NEON(dst *uint32, bitmap *uint64, words int, need int) int
// Branchless NEON 8-bit LUT dense extraction for uint32 indices (dispatched when
// average density >= 8 bits/word). Extracts up to 8 uint32 indices per byte
// using the 8 KiB L1-resident bitmapExtractU32LUT; final <64 slots use RBIT+CLZ.
TEXT ·bitmapExtractIndicesU32NEON(SB), NOSPLIT, $0-40
	MOVD dst+0(FP), R0
	MOVD bitmap+8(FP), R1
	MOVD words+16(FP), R2
	MOVD need+24(FP), R12
	SUB $64, R12                 // safe limit: written <= need - 64 guarantees 8x uint32 tail room
	MOVD $0, R3                  // written
	MOVD $0, R4                  // base = wordIndex * 64

	MOVD $·bitmapExtractU32LUT(SB), R9
	MOVD $·bitmapExtractPopcntLUT(SB), R10
	MOVD $8, R7
	VDUP R7, V1.S4               // {8, 8, 8, 8}

bext32_neon_loop:
	CBZ R2, bext32_neon_done
	MOVD.P 8(R1), R5
	CBZ R5, bext32_neon_next
	CMP R12, R3
	BGT bext32_neon_sparse

	VDUP R4, V0.S4               // {base, base, base, base}

bext32_neon_dense_byte:
	AND $0xFF, R5, R7
	ADD R7<<5, R9, R8            // &bitmapExtractU32LUT[m][0]
	VLD1 (R8), [V3.S4, V4.S4]
	VADD V0.S4, V3.S4, V3.S4
	VADD V0.S4, V4.S4, V4.S4
	VST1 [V3.S4, V4.S4], (R0)
	MOVBU (R10)(R7), R8          // popcnt(m)
	ADD R8<<2, R0, R0
	ADD R8, R3, R3
	VADD V1.S4, V0.S4, V0.S4
	LSR $8, R5, R5
	CBNZ R5, bext32_neon_dense_byte
	B bext32_neon_next

bext32_neon_sparse:
	RBIT R5, R6
	CLZ R6, R6
	ADD R4, R6, R7
	MOVW.P R7, 4(R0)
	ADD $1, R3
	SUB $1, R5, R6
	AND R6, R5, R5
	CBNZ R5, bext32_neon_sparse

bext32_neon_next:
	ADD $64, R4
	SUB $1, R2
	B bext32_neon_loop

bext32_neon_done:
	MOVD R3, ret+32(FP)
	RET

// func sumInt64NEON(src *int64, n int) int64
TEXT ·sumInt64NEON(SB), NOSPLIT, $0-24
	MOVD src+0(FP), R0
	MOVD n+8(FP), R1

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16

sum64_loop8:
	CMP $8, R1
	BLT sum64_loop2
	VLD1.P 64(R0), [V4.D2, V5.D2, V6.D2, V7.D2]
	VADD V4.D2, V0.D2, V0.D2
	VADD V5.D2, V1.D2, V1.D2
	VADD V6.D2, V2.D2, V2.D2
	VADD V7.D2, V3.D2, V3.D2
	SUB $8, R1
	B sum64_loop8

sum64_loop2:
	VADD V1.D2, V0.D2, V0.D2
	VADD V3.D2, V2.D2, V2.D2
	VADD V2.D2, V0.D2, V0.D2

sum64_loop2_iter:
	CMP $2, R1
	BLT sum64_reduce
	VLD1.P 16(R0), [V4.D2]
	VADD V4.D2, V0.D2, V0.D2
	SUB $2, R1
	B sum64_loop2_iter

sum64_reduce:
	VMOV V0.D[0], R2
	VMOV V0.D[1], R3
	ADD R3, R2, R2

sum64_tail:
	CBZ R1, sum64_done
	MOVD.P 8(R0), R4
	ADD R4, R2, R2
	SUB $1, R1
	B sum64_tail

sum64_done:
	MOVD R2, ret+16(FP)
	RET

// func minMaxInt64NEON(src *int64, n int) (int64, int64)
// Precondition: n >= 2.
TEXT ·minMaxInt64NEON(SB), NOSPLIT, $0-32
	MOVD src+0(FP), R0
	MOVD n+8(FP), R1

	CMP $8, R1
	BLT mm64_init2

	// 4-way unrolled (8 int64 = 64B/iter) with 4 independent min/max accumulators.
	VLD1.P 64(R0), [V0.D2, V1.D2, V2.D2, V3.D2]   // vmin0..3
	VORR V0.B16, V0.B16, V4.B16                   // vmax0
	VORR V1.B16, V1.B16, V5.B16                   // vmax1
	VORR V2.B16, V2.B16, V6.B16                   // vmax2
	VORR V3.B16, V3.B16, V7.B16                   // vmax3
	SUB $8, R1

mm64_loop8:
	CMP $8, R1
	BLT mm64_merge8
	VLD1.P 64(R0), [V8.D2, V9.D2, V10.D2, V11.D2]

	// vmin_i = (vmin_i > v_i) ? v_i : vmin_i  (BIT Vd, Vn, Vm -> Vd = Vm ? Vn : Vd)
	WORD $0x4EE8340C // CMGT V12.2D, V0.2D, V8.2D
	WORD $0x4EE9342D // CMGT V13.2D, V1.2D, V9.2D
	WORD $0x4EEA344E // CMGT V14.2D, V2.2D, V10.2D
	WORD $0x4EEB346F // CMGT V15.2D, V3.2D, V11.2D
	WORD $0x6EAC1D00 // BIT V0.16B, V8.16B, V12.16B
	WORD $0x6EAD1D21 // BIT V1.16B, V9.16B, V13.16B
	WORD $0x6EAE1D42 // BIT V2.16B, V10.16B, V14.16B
	WORD $0x6EAF1D63 // BIT V3.16B, V11.16B, V15.16B

	// vmax_i = (v_i > vmax_i) ? v_i : vmax_i
	WORD $0x4EE4350C // CMGT V12.2D, V8.2D, V4.2D
	WORD $0x4EE5352D // CMGT V13.2D, V9.2D, V5.2D
	WORD $0x4EE6354E // CMGT V14.2D, V10.2D, V6.2D
	WORD $0x4EE7356F // CMGT V15.2D, V11.2D, V7.2D
	WORD $0x6EAC1D04 // BIT V4.16B, V8.16B, V12.16B
	WORD $0x6EAD1D25 // BIT V5.16B, V9.16B, V13.16B
	WORD $0x6EAE1D46 // BIT V6.16B, V10.16B, V14.16B
	WORD $0x6EAF1D67 // BIT V7.16B, V11.16B, V15.16B

	SUB $8, R1
	B mm64_loop8

mm64_merge8:
	// Merge V0..V3 -> V0 (min) and V4..V7 -> V1 (max).
	WORD $0x4EE1340C // CMGT V12.2D, V0.2D, V1.2D
	WORD $0x6EAC1C20 // BIT V0.16B, V1.16B, V12.16B
	WORD $0x4EE3344D // CMGT V13.2D, V2.2D, V3.2D
	WORD $0x6EAD1C62 // BIT V2.16B, V3.16B, V13.16B
	WORD $0x4EE2340C // CMGT V12.2D, V0.2D, V2.2D
	WORD $0x6EAC1C40 // BIT V0.16B, V2.16B, V12.16B

	WORD $0x4EE434AC // CMGT V12.2D, V5.2D, V4.2D
	WORD $0x6EAC1CA4 // BIT V4.16B, V5.16B, V12.16B
	WORD $0x4EE634ED // CMGT V13.2D, V7.2D, V6.2D
	WORD $0x6EAD1CE6 // BIT V6.16B, V7.16B, V13.16B
	WORD $0x4EE434CC // CMGT V12.2D, V6.2D, V4.2D
	WORD $0x6EAC1CC4 // BIT V4.16B, V6.16B, V12.16B
	VORR V4.B16, V4.B16, V1.B16
	B mm64_loop2

mm64_init2:
	VLD1.P 16(R0), [V0.D2]       // vmin
	VORR V0.B16, V0.B16, V1.B16  // vmax
	SUB $2, R1

mm64_loop2:
	CMP $2, R1
	BLT mm64_reduce
	VLD1.P 16(R0), [V2.D2]
	WORD $0x4EE23403 // CMGT V3.2D, V0.2D, V2.2D
	WORD $0x6EA31C40 // BIT V0.16B, V2.16B, V3.16B
	WORD $0x4EE13444 // CMGT V4.2D, V2.2D, V1.2D
	WORD $0x6EA41C41 // BIT V1.16B, V2.16B, V4.16B
	SUB $2, R1
	B mm64_loop2

mm64_reduce:
	VMOV V0.D[0], R2             // min0
	VMOV V0.D[1], R3             // min1
	CMP R2, R3
	CSEL LT, R3, R2, R2

	VMOV V1.D[0], R4             // max0
	VMOV V1.D[1], R5             // max1
	CMP R4, R5
	CSEL GT, R5, R4, R4

	CBZ R1, mm64_done
	MOVD (R0), R6
	CMP R2, R6
	CSEL LT, R6, R2, R2
	CMP R4, R6
	CSEL GT, R6, R4, R4

mm64_done:
	MOVD R2, ret+16(FP)
	MOVD R4, ret1+24(FP)
	RET

// func filteredSumInt64ARM64(src *int64, mask *uint64, fullWords int) int64
TEXT ·filteredSumInt64ARM64(SB), NOSPLIT, $0-32
	MOVD src+0(FP), R0
	MOVD mask+8(FP), R1
	MOVD fullWords+16(FP), R2
	MOVD $0, R3                  // sum

fsum_loop:
	CBZ R2, fsum_done
	MOVD.P 8(R1), R4
	CBZ R4, fsum_skip
	CMP $-1, R4
	BEQ fsum_all64

fsum_bits:
	RBIT R4, R5
	CLZ R5, R5
	MOVD (R0)(R5<<3), R6
	ADD R6, R3, R3
	SUB $1, R4, R5
	AND R5, R4, R4
	CBNZ R4, fsum_bits

fsum_skip:
	ADD $512, R0                 // 64 * 8 bytes
	SUB $1, R2
	B fsum_loop

fsum_all64:
	// All 64 elements selected: sum 64 int64s with NEON (8 iterations of 8).
	MOVD $8, R7
	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
fsum_all64_loop:
	VLD1.P 64(R0), [V4.D2, V5.D2, V6.D2, V7.D2]
	VADD V4.D2, V0.D2, V0.D2
	VADD V5.D2, V1.D2, V1.D2
	VADD V6.D2, V2.D2, V2.D2
	VADD V7.D2, V3.D2, V3.D2
	SUB $1, R7
	CBNZ R7, fsum_all64_loop
	VADD V1.D2, V0.D2, V0.D2
	VADD V3.D2, V2.D2, V2.D2
	VADD V2.D2, V0.D2, V0.D2
	VMOV V0.D[0], R5
	VMOV V0.D[1], R6
	ADD R5, R3, R3
	ADD R6, R3, R3
	SUB $1, R2
	B fsum_loop

fsum_done:
	MOVD R3, ret+24(FP)
	RET

// func countInt64RangeNEON(src *int64, n int, low, high int64) int
TEXT ·countInt64RangeNEON(SB), NOSPLIT, $0-40
	MOVD src+0(FP), R0
	MOVD n+8(FP), R1
	MOVD low+16(FP), R2
	MOVD high+24(FP), R3

	VDUP R2, V0.D2               // low
	VDUP R3, V1.D2               // high
	VEOR V2.B16, V2.B16, V2.B16  // count accumulator (2x int64)

crange_loop2:
	CMP $2, R1
	BLT crange_reduce
	VLD1.P 16(R0), [V3.D2]
	// V4 = (v3 >= low), V5 = (high >= v3)
	WORD $0x4EE03C64 // CMGE V4.2D, V3.2D, V0.2D
	WORD $0x4EE33C25 // CMGE V5.2D, V1.2D, V3.2D
	VAND V5.B16, V4.B16, V4.B16
	// True lanes are -1; subtracting -1 adds 1.
	VSUB V4.D2, V2.D2, V2.D2
	SUB $2, R1
	B crange_loop2

crange_reduce:
	VMOV V2.D[0], R4
	VMOV V2.D[1], R5
	ADD R5, R4, R4

	CBZ R1, crange_done
	MOVD (R0), R6
	CMP R2, R6
	BLT crange_done
	CMP R3, R6
	BGT crange_done
	ADD $1, R4

crange_done:
	MOVD R4, ret+32(FP)
	RET

// func sumSecondOfDaySquareLEARM64(src *byte, n int) (int64, int)
// 4-way unrolled branchless UMULH magic-multiplier kernel with 4 independent
// accumulators for all non-negative int64 microsecond timestamps [0, math.MaxInt64].
// Stops before any negative element (or <4 tail) and returns (partialSum, consumed).
TEXT ·sumSecondOfDaySquareLEARM64(SB), NOSPLIT, $0-32
	MOVD src+0(FP), R0
	MOVD n+8(FP), R1
	MOVD $0, R2                  // sum0
	MOVD $0, R15                 // sum1
	MOVD $0, R16                 // sum2
	MOVD $0, R17                 // sum3
	MOVD $0, R3                  // consumed

	// Magic constants:
	// M1 = ceil(2^82 / 1_000_000) = 0x431BDE82D7B634DB (shift 18)
	// M2 = ceil(2^80 / 86_400)    = 0xC22E450672894ABB (shift 16)
	MOVD $0x431BDE82D7B634DB, R10
	MOVD $0xC22E450672894ABB, R11
	MOVD $86400, R12

sod_loop4:
	CMP $4, R1
	BLT sod_done

	LDP 0(R0), (R4, R5)
	LDP 16(R0), (R6, R7)

	// Check if any of the 4 values is negative (sign bit set).
	ORR R4, R5, R8
	ORR R6, R7, R9
	ORR R8, R9, R8
	TBNZ $63, R8, sod_done

	// sec_i = UMULH(x_i, M1) >> 18
	UMULH R10, R4, R4
	UMULH R10, R5, R5
	UMULH R10, R6, R6
	UMULH R10, R7, R7
	LSR $18, R4, R4
	LSR $18, R5, R5
	LSR $18, R6, R6
	LSR $18, R7, R7

	// day_i = UMULH(sec_i, M2) >> 16
	UMULH R11, R4, R8
	UMULH R11, R5, R9
	UMULH R11, R6, R13
	UMULH R11, R7, R14
	LSR $16, R8, R8
	LSR $16, R9, R9
	LSR $16, R13, R13
	LSR $16, R14, R14

	// sod_i = sec_i - day_i * 86400
	MSUB R12, R4, R8, R4
	MSUB R12, R5, R9, R5
	MSUB R12, R6, R13, R6
	MSUB R12, R7, R14, R7

	// sum_i += sod_i * sod_i (4 independent accumulators!)
	MADD R4, R2, R4, R2
	MADD R5, R15, R5, R15
	MADD R6, R16, R6, R16
	MADD R7, R17, R7, R17

	ADD $32, R0
	ADD $4, R3
	SUB $4, R1
	B sod_loop4

sod_done:
	ADD R15, R2, R2
	ADD R16, R2, R2
	ADD R17, R2, R2
	MOVD R2, ret+16(FP)
	MOVD R3, ret1+24(FP)
	RET
