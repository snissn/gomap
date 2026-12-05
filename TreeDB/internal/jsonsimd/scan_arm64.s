//go:build arm64 && !purego && !noasm

#include "textflag.h"

// func scanStringEndNEON(ptr *byte, n int) int
// Scans n bytes starting at ptr and returns the offset of the first byte
// equal to '"', '\\', or < 0x20, or n if none is found.
// Caller guarantees n >= 16.
TEXT ·scanStringEndNEON(SB), NOSPLIT, $0-24
	MOVD ptr+0(FP), R0
	MOVD n+8(FP), R1
	MOVD R0, R2 // save original base pointer

	MOVD $0x22, R3
	VDUP R3, V1.B16 // V1 = '"' (0x22)
	MOVD $0x5C, R3
	VDUP R3, V2.B16 // V2 = '\\' (0x5C)
	MOVD $0x1F, R3
	VDUP R3, V3.B16 // V3 = 0x1F

loop16:
	CMP   $16, R1
	BLO   tail_scalar
	VLD1  (R0), [V0.B16]
	VCMEQ V0.B16, V1.B16, V4.B16 // V4 = (b == '"')
	VCMEQ V0.B16, V2.B16, V5.B16 // V5 = (b == '\\')
	WORD  $0x6E203C66             // CMHS V6.16B, V3.16B, V0.16B: V6 = (0x1F >= b) unsigned
	VORR  V4.B16, V5.B16, V4.B16
	VORR  V4.B16, V6.B16, V4.B16
	VMOV  V4.D[0], R4
	VMOV  V4.D[1], R5
	ORR   R4, R5, R6
	CBNZ  R6, found_vec
	ADD   $16, R0
	SUB   $16, R1
	B     loop16

found_vec:
	CBZ  R4, found_high
	RBIT R4, R4
	CLZ  R4, R4
	LSR  $3, R4, R4
	SUB  R2, R0, R0
	ADD  R4, R0, R0
	MOVD R0, ret+16(FP)
	RET

found_high:
	RBIT R5, R5
	CLZ  R5, R5
	LSR  $3, R5, R4
	ADD  $8, R4, R4
	SUB  R2, R0, R0
	ADD  R4, R0, R0
	MOVD R0, ret+16(FP)
	RET

tail_scalar:
	CBZ R1, not_found

tail_loop:
	MOVBU (R0), R4
	CMP   $0x22, R4
	BEQ   found_scalar
	CMP   $0x5C, R4
	BEQ   found_scalar
	CMP   $0x20, R4
	BLO   found_scalar
	ADD   $1, R0
	SUB   $1, R1
	CBNZ  R1, tail_loop

not_found:
	SUB  R2, R0, R0
	MOVD R0, ret+16(FP)
	RET

found_scalar:
	SUB  R2, R0, R0
	MOVD R0, ret+16(FP)
	RET
