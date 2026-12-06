//go:build arm64 && !purego

#include "textflag.h"

// func fastScanSQ4Block32ARM64(block *byte, lut *byte, dims int, out *uint16)
//
// Preconditions: dims > 0,
//   block has at least ((dims+1)/2)*32 bytes,
//   lut has at least dims*16 bytes,
//   out has at least 32 uint16 elements (64 bytes).
//
// Uses ARM64 NEON VTBL (16-byte table lookup) + UADDW/UADDW2 widening
// accumulation into four uint16x8 accumulators (V0..V3 = out[0..31]).
TEXT ·fastScanSQ4Block32ARM64(SB), NOSPLIT, $0-32
	MOVD block+0(FP), R0
	MOVD lut+8(FP), R1
	MOVD dims+16(FP), R2
	MOVD out+24(FP), R3

	// V0..V3 = uint16x8 accumulators for vectors [0..7], [8..15], [16..23], [24..31]
	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16

	// V4 = 0x0f low-nibble mask
	MOVD $0x0f0f0f0f0f0f0f0f, R4
	VDUP R4, V4.D2

	CMP $2, R2
	BLT sq4_arm64_odd

sq4_arm64_pair_loop:
	VLD1.P 32(R0), [V5.B16, V6.B16]  // V5 = vec[0..15], V6 = vec[16..31]
	VLD1.P 32(R1), [V7.B16, V8.B16]  // V7 = LUT(2*j), V8 = LUT(2*j+1)

	// Low nibbles (dim 2*j)
	VAND V4.B16, V5.B16, V9.B16
	VAND V4.B16, V6.B16, V10.B16
	VTBL V9.B16, [V7.B16], V11.B16
	VTBL V10.B16, [V7.B16], V12.B16
	WORD $0x2E2B1000 // UADDW  V0.8H, V0.8H, V11.8B
	WORD $0x6E2B1021 // UADDW2 V1.8H, V1.8H, V11.16B
	WORD $0x2E2C1042 // UADDW  V2.8H, V2.8H, V12.8B
	WORD $0x6E2C1063 // UADDW2 V3.8H, V3.8H, V12.16B

	// High nibbles (dim 2*j+1)
	VUSHR $4, V5.B16, V9.B16
	VUSHR $4, V6.B16, V10.B16
	VTBL  V9.B16, [V8.B16], V11.B16
	VTBL  V10.B16, [V8.B16], V12.B16
	WORD  $0x2E2B1000 // UADDW  V0.8H, V0.8H, V11.8B
	WORD  $0x6E2B1021 // UADDW2 V1.8H, V1.8H, V11.16B
	WORD  $0x2E2C1042 // UADDW  V2.8H, V2.8H, V12.8B
	WORD  $0x6E2C1063 // UADDW2 V3.8H, V3.8H, V12.16B

	SUB $2, R2
	CMP $2, R2
	BGE sq4_arm64_pair_loop

sq4_arm64_odd:
	CMP $1, R2
	BLT sq4_arm64_done

	VLD1 (R0), [V5.B16, V6.B16]
	VLD1 (R1), [V7.B16]
	VAND V4.B16, V5.B16, V9.B16
	VAND V4.B16, V6.B16, V10.B16
	VTBL V9.B16, [V7.B16], V11.B16
	VTBL V10.B16, [V7.B16], V12.B16
	WORD $0x2E2B1000 // UADDW  V0.8H, V0.8H, V11.8B
	WORD $0x6E2B1021 // UADDW2 V1.8H, V1.8H, V11.16B
	WORD $0x2E2C1042 // UADDW  V2.8H, V2.8H, V12.8B
	WORD $0x6E2C1063 // UADDW2 V3.8H, V3.8H, V12.16B

sq4_arm64_done:
	VST1 [V0.H8, V1.H8, V2.H8, V3.H8], (R3)
	RET
