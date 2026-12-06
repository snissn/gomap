//go:build arm64 && !purego && !noasm

#include "textflag.h"

// func prefixSumInt64Order1NEON(data *int64, n int)
TEXT ·prefixSumInt64Order1NEON(SB), NOSPLIT, $0-16
	MOVD data+0(FP), R0
	MOVD n+8(FP), R1

	VEOR V3.B16, V3.B16, V3.B16 // V3 = zero
	VEOR V4.B16, V4.B16, V4.B16 // V4 = carry [c, c]

	LSR $2, R1, R2 // R2 = n / 4
	CBZ R2, psum1_neon_tail

psum1_neon_loop:
	VLD1 (R0), [V0.D2, V1.D2]
	VEXT $8, V0.B16, V3.B16, V2.B16 // [0, a0]
	VADD V2.D2, V0.D2, V0.D2        // [a0, a0+a1]
	VADD V4.D2, V0.D2, V0.D2        // [c+a0, c+a0+a1]
	VDUP V0.D[1], V4.D2             // carry = [c+a0+a1, c+a0+a1]

	VEXT $8, V1.B16, V3.B16, V2.B16 // [0, a2]
	VADD V2.D2, V1.D2, V1.D2        // [a2, a2+a3]
	VADD V4.D2, V1.D2, V1.D2        // [c+a0+a1+a2, c+a0+a1+a2+a3]
	VDUP V1.D[1], V4.D2             // carry = [s3, s3]

	VST1.P [V0.D2, V1.D2], 32(R0)
	SUB $1, R2
	CBNZ R2, psum1_neon_loop

psum1_neon_tail:
	AND $3, R1, R1
	CBZ R1, psum1_neon_done
	VMOV V4.D[0], R3

psum1_neon_tail_loop:
	MOVD (R0), R4
	ADD R4, R3, R3
	MOVD.P R3, 8(R0)
	SUB $1, R1
	CBNZ R1, psum1_neon_tail_loop

psum1_neon_done:
	RET

// func prefixSumInt64Order2NEON(data *int64, n int)
// Reverses double-delta encoding in-place on data[0..n-1] (n >= 5).
TEXT ·prefixSumInt64Order2NEON(SB), NOSPLIT, $0-16
	MOVD data+0(FP), R0
	MOVD n+8(FP), R1

	MOVD (R0), R3               // v0
	VDUP R3, V5.D2              // V5 = carryV [v0, v0]
	VEOR V3.B16, V3.B16, V3.B16 // V3 = zero
	VEOR V4.B16, V4.B16, V4.B16 // V4 = carryD [0, 0]

	ADD $8, R0
	SUB $1, R1
	LSR $2, R1, R2
	CBZ R2, psum2_neon_tail

psum2_neon_loop:
	VLD1 (R0), [V0.D2, V1.D2]

	// First pair: dd -> d -> v
	VEXT $8, V0.B16, V3.B16, V2.B16
	VADD V2.D2, V0.D2, V0.D2
	VADD V4.D2, V0.D2, V0.D2
	VDUP V0.D[1], V4.D2

	VEXT $8, V0.B16, V3.B16, V2.B16
	VADD V2.D2, V0.D2, V0.D2
	VADD V5.D2, V0.D2, V0.D2
	VDUP V0.D[1], V5.D2

	// Second pair: dd -> d -> v
	VEXT $8, V1.B16, V3.B16, V2.B16
	VADD V2.D2, V1.D2, V1.D2
	VADD V4.D2, V1.D2, V1.D2
	VDUP V1.D[1], V4.D2

	VEXT $8, V1.B16, V3.B16, V2.B16
	VADD V2.D2, V1.D2, V1.D2
	VADD V5.D2, V1.D2, V1.D2
	VDUP V1.D[1], V5.D2

	VST1.P [V0.D2, V1.D2], 32(R0)
	SUB $1, R2
	CBNZ R2, psum2_neon_loop

psum2_neon_tail:
	AND $3, R1, R1
	CBZ R1, psum2_neon_done
	VMOV V4.D[0], R3 // d
	VMOV V5.D[0], R4 // v

psum2_neon_tail_loop:
	MOVD (R0), R5
	ADD R5, R3, R3
	ADD R3, R4, R4
	MOVD.P R4, 8(R0)
	SUB $1, R1
	CBNZ R1, psum2_neon_tail_loop

psum2_neon_done:
	RET

// func diffInt64Order1NEON(dst, src *int64, n int)
TEXT ·diffInt64Order1NEON(SB), NOSPLIT, $0-24
	MOVD dst+0(FP), R0
	MOVD src+8(FP), R1
	MOVD n+16(FP), R2

	MOVD (R1), R3
	MOVD R3, (R0)
	ADD $8, R0
	ADD $8, R1
	SUB $1, R2

	LSR $2, R2, R4
	CBZ R4, diff1_neon_tail

diff1_neon_loop:
	SUB $8, R1, R3
	VLD1 (R1), [V0.D2, V1.D2]
	VLD1 (R3), [V2.D2, V3.D2]
	VSUB V2.D2, V0.D2, V0.D2
	VSUB V3.D2, V1.D2, V1.D2
	VST1.P [V0.D2, V1.D2], 32(R0)
	ADD $32, R1
	SUB $1, R4
	CBNZ R4, diff1_neon_loop

diff1_neon_tail:
	AND $3, R2, R2
	CBZ R2, diff1_neon_done

diff1_neon_tail_loop:
	MOVD (R1), R3
	MOVD -8(R1), R4
	SUB R4, R3, R3
	MOVD.P R3, 8(R0)
	ADD $8, R1
	SUB $1, R2
	CBNZ R2, diff1_neon_tail_loop

diff1_neon_done:
	RET

// func diffInt64Order2NEON(dst, src *int64, n int)
TEXT ·diffInt64Order2NEON(SB), NOSPLIT, $0-24
	MOVD dst+0(FP), R0
	MOVD src+8(FP), R1
	MOVD n+16(FP), R2

	MOVD (R1), R3
	MOVD R3, (R0)
	MOVD 8(R1), R4
	SUB R3, R4, R4
	MOVD R4, 8(R0)

	ADD $16, R0
	ADD $16, R1
	SUB $2, R2

	LSR $2, R2, R5
	CBZ R5, diff2_neon_tail

diff2_neon_loop:
	SUB $8, R1, R3
	SUB $16, R1, R4
	VLD1 (R1), [V0.D2, V1.D2]
	VLD1 (R3), [V2.D2, V3.D2]
	VLD1 (R4), [V4.D2, V5.D2]
	VSUB V2.D2, V0.D2, V0.D2
	VSUB V3.D2, V1.D2, V1.D2
	VSUB V4.D2, V2.D2, V2.D2
	VSUB V5.D2, V3.D2, V3.D2
	VSUB V2.D2, V0.D2, V0.D2
	VSUB V3.D2, V1.D2, V1.D2
	VST1.P [V0.D2, V1.D2], 32(R0)
	ADD $32, R1
	SUB $1, R5
	CBNZ R5, diff2_neon_loop

diff2_neon_tail:
	AND $3, R2, R2
	CBZ R2, diff2_neon_done

diff2_neon_tail_loop:
	MOVD (R1), R3
	MOVD -8(R1), R4
	MOVD -16(R1), R5
	SUB R4, R3, R3
	SUB R5, R4, R4
	SUB R4, R3, R3
	MOVD.P R3, 8(R0)
	ADD $8, R1
	SUB $1, R2
	CBNZ R2, diff2_neon_tail_loop

diff2_neon_done:
	RET
