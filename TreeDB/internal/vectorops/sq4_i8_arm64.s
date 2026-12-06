//go:build arm64 && !purego

#include "textflag.h"

// Baseline ARMv8.0-A NEON kernels for unsigned 4-bit packed SQ4 codes × signed int8 query.
// Because every unpacked 4-bit nibble lies in [0..15], its uint8 value equals its
// signed int8 value, so signed SMULL/SMLAL/SMLAL2 compute exact nibble × q_i8 products
// in [-1920..+1905]. Four products summed per int16 lane stay in [-7680..+7620],
// far below int16 overflow [-32768..+32767], before SADALP widens to int32.

#define SQ4_I8_ZIP1_16B(vd, vn, vm)   WORD $(0x4E003800 | ((vm)<<16) | ((vn)<<5) | (vd))
#define SQ4_I8_ZIP2_16B(vd, vn, vm)   WORD $(0x4E007800 | ((vm)<<16) | ((vn)<<5) | (vd))
#define SQ4_I8_SMULL_8H(vd, vn, vm)   WORD $(0x0E20C000 | ((vm)<<16) | ((vn)<<5) | (vd))
#define SQ4_I8_SMLAL_8H(vd, vn, vm)   WORD $(0x0E208000 | ((vm)<<16) | ((vn)<<5) | (vd))
#define SQ4_I8_SMLAL2_8H(vd, vn, vm)  WORD $(0x4E208000 | ((vm)<<16) | ((vn)<<5) | (vd))
#define SQ4_I8_SADALP_4S(vd, vn)      WORD $(0x4E606800 | ((vn)<<5) | (vd))
#define SQ4_I8_SADDLP_2D(vd, vn)      WORD $(0x4EA02800 | ((vn)<<5) | (vd))
#define SQ4_I8_SDOT_4S(vd, vn, vm)    WORD $(0x4E809400 | ((vm)<<16) | ((vn)<<5) | (vd))
#define SQ4_I8_LD2_16B_P32(vt, xn)    WORD $(0x4CDF8000 | ((xn)<<5) | (vt))

// func dotSQ4Int8QueryARM64(packed *byte, q *int8, n int) int64
// Precondition: n is a positive multiple of 32 and n <= 1<<20.
TEXT ·dotSQ4Int8QueryARM64(SB), NOSPLIT, $0-32
	MOVD packed+0(FP), R0
	MOVD q+8(FP), R1
	MOVD n+16(FP), R2

	MOVD $0x0f0f0f0f0f0f0f0f, R3
	VDUP R3, V28.D2

	VEOR V0.B16, V0.B16, V0.B16

sq4_i8_arm64_loop32:
	VLD1.P 16(R0), [V16.B16]
	VLD1.P 32(R1), [V21.B16, V22.B16]

	VAND V28.B16, V16.B16, V17.B16
	VUSHR $4, V16.B16, V18.B16
	SQ4_I8_ZIP1_16B(19, 17, 18)
	SQ4_I8_ZIP2_16B(20, 17, 18)

	SQ4_I8_SMULL_8H(24, 19, 21)
	SQ4_I8_SMLAL2_8H(24, 19, 21)
	SQ4_I8_SMLAL_8H(24, 20, 22)
	SQ4_I8_SMLAL2_8H(24, 20, 22)
	SQ4_I8_SADALP_4S(0, 24)

	SUB $32, R2
	CBNZ R2, sq4_i8_arm64_loop32

	SQ4_I8_SADDLP_2D(0, 0)
	VMOV V0.D[0], R3
	VMOV V0.D[1], R4
	ADD R4, R3, R3
	MOVD R3, ret+24(FP)
	RET

// func dotSQ4Int8QueryBatch4ARM64(p0, p1, p2, p3 *byte, q *int8, n int, out *int64)
// Precondition: n is a positive multiple of 32 and n <= 1<<20.
TEXT ·dotSQ4Int8QueryBatch4ARM64(SB), NOSPLIT, $0-56
	MOVD p0+0(FP), R0
	MOVD p1+8(FP), R1
	MOVD p2+16(FP), R2
	MOVD p3+24(FP), R3
	MOVD q+32(FP), R4
	MOVD n+40(FP), R5
	MOVD out+48(FP), R6

	MOVD $0x0f0f0f0f0f0f0f0f, R7
	VDUP R7, V28.D2

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16

sq4_i8_batch4_arm64_loop32:
	// Load 32 signed int8 query values once for all 4 rows.
	VLD1.P 32(R4), [V21.B16, V22.B16]

	// Row 0
	VLD1.P 16(R0), [V16.B16]
	VAND V28.B16, V16.B16, V17.B16
	VUSHR $4, V16.B16, V18.B16
	SQ4_I8_ZIP1_16B(19, 17, 18)
	SQ4_I8_ZIP2_16B(20, 17, 18)
	SQ4_I8_SMULL_8H(24, 19, 21)
	SQ4_I8_SMLAL2_8H(24, 19, 21)
	SQ4_I8_SMLAL_8H(24, 20, 22)
	SQ4_I8_SMLAL2_8H(24, 20, 22)
	SQ4_I8_SADALP_4S(0, 24)

	// Row 1
	VLD1.P 16(R1), [V16.B16]
	VAND V28.B16, V16.B16, V17.B16
	VUSHR $4, V16.B16, V18.B16
	SQ4_I8_ZIP1_16B(19, 17, 18)
	SQ4_I8_ZIP2_16B(20, 17, 18)
	SQ4_I8_SMULL_8H(25, 19, 21)
	SQ4_I8_SMLAL2_8H(25, 19, 21)
	SQ4_I8_SMLAL_8H(25, 20, 22)
	SQ4_I8_SMLAL2_8H(25, 20, 22)
	SQ4_I8_SADALP_4S(1, 25)

	// Row 2
	VLD1.P 16(R2), [V16.B16]
	VAND V28.B16, V16.B16, V17.B16
	VUSHR $4, V16.B16, V18.B16
	SQ4_I8_ZIP1_16B(19, 17, 18)
	SQ4_I8_ZIP2_16B(20, 17, 18)
	SQ4_I8_SMULL_8H(26, 19, 21)
	SQ4_I8_SMLAL2_8H(26, 19, 21)
	SQ4_I8_SMLAL_8H(26, 20, 22)
	SQ4_I8_SMLAL2_8H(26, 20, 22)
	SQ4_I8_SADALP_4S(2, 26)

	// Row 3
	VLD1.P 16(R3), [V16.B16]
	VAND V28.B16, V16.B16, V17.B16
	VUSHR $4, V16.B16, V18.B16
	SQ4_I8_ZIP1_16B(19, 17, 18)
	SQ4_I8_ZIP2_16B(20, 17, 18)
	SQ4_I8_SMULL_8H(27, 19, 21)
	SQ4_I8_SMLAL2_8H(27, 19, 21)
	SQ4_I8_SMLAL_8H(27, 20, 22)
	SQ4_I8_SMLAL2_8H(27, 20, 22)
	SQ4_I8_SADALP_4S(3, 27)

	SUB $32, R5
	CBNZ R5, sq4_i8_batch4_arm64_loop32

	SQ4_I8_SADDLP_2D(0, 0)
	VMOV V0.D[0], R7
	VMOV V0.D[1], R8
	ADD R8, R7, R7
	MOVD R7, 0(R6)

	SQ4_I8_SADDLP_2D(1, 1)
	VMOV V1.D[0], R7
	VMOV V1.D[1], R8
	ADD R8, R7, R7
	MOVD R7, 8(R6)

	SQ4_I8_SADDLP_2D(2, 2)
	VMOV V2.D[0], R7
	VMOV V2.D[1], R8
	ADD R8, R7, R7
	MOVD R7, 16(R6)

	SQ4_I8_SADDLP_2D(3, 3)
	VMOV V3.D[0], R7
	VMOV V3.D[1], R8
	ADD R8, R7, R7
	MOVD R7, 24(R6)

	RET

// ARMv8.2-A DotProd (SDOT) kernels for unsigned 4-bit packed SQ4 codes × signed int8 query.
// LD2 deinterleaves 32 query bytes into even (V_even) and odd (V_odd) lanes once,
// eliminating ZIP1/ZIP2 per row, while each SDOT accumulates 16 nibble×int8 products
// directly into int32 lanes. For n <= 1<<20, max per-lane magnitude is
// (n/4) * 15 * 128 <= 503,316,480 << 2^31-1, so int32 accumulation cannot overflow.

// func dotSQ4Int8QueryARM64SDOT(packed *byte, q *int8, n int) int64
// Precondition: n is a positive multiple of 32 and n <= 1<<20.
TEXT ·dotSQ4Int8QueryARM64SDOT(SB), NOSPLIT, $0-32
	MOVD packed+0(FP), R0
	MOVD q+8(FP), R1
	MOVD n+16(FP), R2

	MOVD $0x0f0f0f0f0f0f0f0f, R3
	VDUP R3, V28.D2

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16

	CMP $64, R2
	BLT sq4_i8_sdot_tail32

sq4_i8_sdot_loop64:
	VLD1.P 32(R0), [V16.B16, V17.B16]
	SQ4_I8_LD2_16B_P32(20, 1)
	SQ4_I8_LD2_16B_P32(22, 1)

	VAND V28.B16, V16.B16, V18.B16
	VUSHR $4, V16.B16, V19.B16
	VAND V28.B16, V17.B16, V24.B16
	VUSHR $4, V17.B16, V25.B16

	SQ4_I8_SDOT_4S(0, 18, 20)
	SQ4_I8_SDOT_4S(1, 19, 21)
	SQ4_I8_SDOT_4S(2, 24, 22)
	SQ4_I8_SDOT_4S(3, 25, 23)

	SUB $64, R2
	CMP $64, R2
	BGE sq4_i8_sdot_loop64

sq4_i8_sdot_tail32:
	CBZ R2, sq4_i8_sdot_reduce
	VLD1.P 16(R0), [V16.B16]
	SQ4_I8_LD2_16B_P32(20, 1)

	VAND V28.B16, V16.B16, V18.B16
	VUSHR $4, V16.B16, V19.B16

	SQ4_I8_SDOT_4S(0, 18, 20)
	SQ4_I8_SDOT_4S(1, 19, 21)

sq4_i8_sdot_reduce:
	VADD V1.S4, V0.S4, V0.S4
	VADD V3.S4, V2.S4, V2.S4
	VADD V2.S4, V0.S4, V0.S4
	SQ4_I8_SADDLP_2D(0, 0)
	VMOV V0.D[0], R3
	VMOV V0.D[1], R4
	ADD R4, R3, R3
	MOVD R3, ret+24(FP)
	RET

// func dotSQ4Int8QueryBatch4ARM64SDOT(p0, p1, p2, p3 *byte, q *int8, n int, out *int64)
// Precondition: n is a positive multiple of 32 and n <= 1<<20.
TEXT ·dotSQ4Int8QueryBatch4ARM64SDOT(SB), NOSPLIT, $0-56
	MOVD p0+0(FP), R0
	MOVD p1+8(FP), R1
	MOVD p2+16(FP), R2
	MOVD p3+24(FP), R3
	MOVD q+32(FP), R4
	MOVD n+40(FP), R5
	MOVD out+48(FP), R6

	MOVD $0x0f0f0f0f0f0f0f0f, R7
	VDUP R7, V28.D2

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	VEOR V4.B16, V4.B16, V4.B16
	VEOR V5.B16, V5.B16, V5.B16
	VEOR V6.B16, V6.B16, V6.B16
	VEOR V7.B16, V7.B16, V7.B16

sq4_i8_batch4_sdot_loop32:
	// Load and deinterleave 32 signed int8 query values once for all 4 rows.
	SQ4_I8_LD2_16B_P32(21, 4)

	// Row 0
	VLD1.P 16(R0), [V16.B16]
	VAND V28.B16, V16.B16, V17.B16
	VUSHR $4, V16.B16, V18.B16
	SQ4_I8_SDOT_4S(0, 17, 21)
	SQ4_I8_SDOT_4S(4, 18, 22)

	// Row 1
	VLD1.P 16(R1), [V19.B16]
	VAND V28.B16, V19.B16, V20.B16
	VUSHR $4, V19.B16, V23.B16
	SQ4_I8_SDOT_4S(1, 20, 21)
	SQ4_I8_SDOT_4S(5, 23, 22)

	// Row 2
	VLD1.P 16(R2), [V24.B16]
	VAND V28.B16, V24.B16, V25.B16
	VUSHR $4, V24.B16, V26.B16
	SQ4_I8_SDOT_4S(2, 25, 21)
	SQ4_I8_SDOT_4S(6, 26, 22)

	// Row 3
	VLD1.P 16(R3), [V27.B16]
	VAND V28.B16, V27.B16, V29.B16
	VUSHR $4, V27.B16, V30.B16
	SQ4_I8_SDOT_4S(3, 29, 21)
	SQ4_I8_SDOT_4S(7, 30, 22)

	SUB $32, R5
	CBNZ R5, sq4_i8_batch4_sdot_loop32

	VADD V4.S4, V0.S4, V0.S4
	VADD V5.S4, V1.S4, V1.S4
	VADD V6.S4, V2.S4, V2.S4
	VADD V7.S4, V3.S4, V3.S4

	SQ4_I8_SADDLP_2D(0, 0)
	VMOV V0.D[0], R7
	VMOV V0.D[1], R8
	ADD R8, R7, R7
	MOVD R7, 0(R6)

	SQ4_I8_SADDLP_2D(1, 1)
	VMOV V1.D[0], R7
	VMOV V1.D[1], R8
	ADD R8, R7, R7
	MOVD R7, 8(R6)

	SQ4_I8_SADDLP_2D(2, 2)
	VMOV V2.D[0], R7
	VMOV V2.D[1], R8
	ADD R8, R7, R7
	MOVD R7, 16(R6)

	SQ4_I8_SADDLP_2D(3, 3)
	VMOV V3.D[0], R7
	VMOV V3.D[1], R8
	ADD R8, R7, R7
	MOVD R7, 24(R6)

	RET
