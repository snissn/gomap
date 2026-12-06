//go:build arm64 && !purego

#include "textflag.h"

// ARMv8.2-A SDOT Vd.4S, Vn.16B, Vm.16B
#define DOT_INT8_SDOT_4S(vd, vn, vm) WORD $(0x4E809400 | ((vm)<<16) | ((vn)<<5) | (vd))

// Baseline NEON signed 8-bit multiply + pairwise accumulate long to int32.
#define DOT_INT8_SMULL_8H(vd, vn, vm)  WORD $(0x0E20C000 | ((vm)<<16) | ((vn)<<5) | (vd))
#define DOT_INT8_SMULL2_8H(vd, vn, vm) WORD $(0x4E20C000 | ((vm)<<16) | ((vn)<<5) | (vd))
#define DOT_INT8_SADALP_4S(vd, vn)     WORD $(0x4E606800 | ((vn)<<5) | (vd))

// func dotInt8ARM64SDOT(a, b []int8) int64
TEXT ·dotInt8ARM64SDOT(SB), NOSPLIT, $0-56
	MOVD a_base+0(FP), R0
	MOVD a_len+8(FP), R2
	MOVD b_base+24(FP), R1

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16

	CMP $64, R2
	BLT dot_int8_sdot_loop16

dot_int8_sdot_loop64:
	VLD1.P 16(R0), [V16.B16]
	VLD1.P 16(R0), [V17.B16]
	VLD1.P 16(R0), [V18.B16]
	VLD1.P 16(R0), [V19.B16]
	VLD1.P 16(R1), [V20.B16]
	VLD1.P 16(R1), [V21.B16]
	VLD1.P 16(R1), [V22.B16]
	VLD1.P 16(R1), [V23.B16]
	DOT_INT8_SDOT_4S(0, 16, 20)
	DOT_INT8_SDOT_4S(1, 17, 21)
	DOT_INT8_SDOT_4S(2, 18, 22)
	DOT_INT8_SDOT_4S(3, 19, 23)
	SUB $64, R2
	CMP $64, R2
	BGE dot_int8_sdot_loop64

dot_int8_sdot_loop16:
	CMP $16, R2
	BLT dot_int8_sdot_reduce
	VLD1.P 16(R0), [V16.B16]
	VLD1.P 16(R1), [V20.B16]
	DOT_INT8_SDOT_4S(0, 16, 20)
	SUB $16, R2
	B dot_int8_sdot_loop16

dot_int8_sdot_reduce:
	VADD V1.S4, V0.S4, V0.S4
	VADD V3.S4, V2.S4, V2.S4
	VADD V2.S4, V0.S4, V0.S4
	WORD $0x4EA02800              // SADDLP V0.2D, V0.4S
	VMOV V0.D[0], R3
	VMOV V0.D[1], R4
	ADD R4, R3, R3

dot_int8_sdot_scalar_tail:
	CBZ R2, dot_int8_sdot_done
	MOVB (R0), R4
	MOVB (R1), R5
	MUL R4, R5, R4
	ADD R4, R3, R3
	ADD $1, R0
	ADD $1, R1
	SUB $1, R2
	B dot_int8_sdot_scalar_tail

dot_int8_sdot_done:
	MOVD R3, ret+48(FP)
	RET

// func dotInt8ARM64NEON(a, b []int8) int64
TEXT ·dotInt8ARM64NEON(SB), NOSPLIT, $0-56
	MOVD a_base+0(FP), R0
	MOVD a_len+8(FP), R2
	MOVD b_base+24(FP), R1

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16

	CMP $32, R2
	BLT dot_int8_neon_tail16

dot_int8_neon_loop32:
	VLD1.P 16(R0), [V16.B16]
	VLD1.P 16(R0), [V17.B16]
	VLD1.P 16(R1), [V20.B16]
	VLD1.P 16(R1), [V21.B16]
	DOT_INT8_SMULL_8H(24, 16, 20)
	DOT_INT8_SMULL2_8H(25, 16, 20)
	DOT_INT8_SMULL_8H(26, 17, 21)
	DOT_INT8_SMULL2_8H(27, 17, 21)
	DOT_INT8_SADALP_4S(0, 24)
	DOT_INT8_SADALP_4S(1, 25)
	DOT_INT8_SADALP_4S(2, 26)
	DOT_INT8_SADALP_4S(3, 27)
	SUB $32, R2
	CMP $32, R2
	BGE dot_int8_neon_loop32

dot_int8_neon_tail16:
	CMP $16, R2
	BLT dot_int8_neon_reduce
	VLD1.P 16(R0), [V16.B16]
	VLD1.P 16(R1), [V20.B16]
	DOT_INT8_SMULL_8H(24, 16, 20)
	DOT_INT8_SMULL2_8H(25, 16, 20)
	DOT_INT8_SADALP_4S(0, 24)
	DOT_INT8_SADALP_4S(1, 25)
	SUB $16, R2

dot_int8_neon_reduce:
	VADD V1.S4, V0.S4, V0.S4
	VADD V3.S4, V2.S4, V2.S4
	VADD V2.S4, V0.S4, V0.S4
	WORD $0x4EA02800              // SADDLP V0.2D, V0.4S
	VMOV V0.D[0], R3
	VMOV V0.D[1], R4
	ADD R4, R3, R3

dot_int8_neon_scalar_tail:
	CBZ R2, dot_int8_neon_done
	MOVB (R0), R4
	MOVB (R1), R5
	MUL R4, R5, R4
	ADD R4, R3, R3
	ADD $1, R0
	ADD $1, R1
	SUB $1, R2
	B dot_int8_neon_scalar_tail

dot_int8_neon_done:
	MOVD R3, ret+48(FP)
	RET
