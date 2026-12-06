//go:build arm64 && !purego

#include "textflag.h"

// func rabitqFastScanBlock32ARM64NEON(block *byte, lut *uint8, numNibbles int, out *uint16)
//
// Preconditions: numNibbles > 0, block has at least ((numNibbles+1)/2)*32 bytes,
// lut has at least numNibbles*16 bytes, out has 32 uint16 entries (64 bytes).
//
// Uses NEON VTBL + UADDW/UADDW2 to score 32 vectors simultaneously into four
// uint16x8 accumulators (V16=v0..7, V17=v8..15, V18=v16..23, V19=v24..31).
TEXT ·rabitqFastScanBlock32ARM64NEON(SB), NOSPLIT, $0-32
	MOVD block+0(FP), R0
	MOVD lut+8(FP), R1
	MOVD numNibbles+16(FP), R2
	MOVD out+24(FP), R3

	VEOR V16.B16, V16.B16, V16.B16 // v0..v7
	VEOR V17.B16, V17.B16, V17.B16 // v8..v15
	VEOR V18.B16, V18.B16, V18.B16 // v16..v23
	VEOR V19.B16, V19.B16, V19.B16 // v24..v31

	MOVD $0x0f, R4
	VDUP R4, V8.B16 // 0x0f mask

	CMP $2, R2
	BLT tail_one_nibble

loop_pair:
	VLD1.P 32(R0), [V0.B16, V1.B16] // V0=v0..15, V1=v16..31
	VLD1.P 32(R1), [V2.B16, V3.B16] // V2=lut[2b], V3=lut[2b+1]

	VAND  V0.B16, V8.B16, V4.B16 // low nibbles v0..15
	VAND  V1.B16, V8.B16, V5.B16 // low nibbles v16..31
	VUSHR $4, V0.B16, V6.B16     // high nibbles v0..15
	VUSHR $4, V1.B16, V7.B16     // high nibbles v16..31

	// VTBL lookups: V4..V7 = uint8 scores
	VTBL V4.B16, [V2.B16], V4.B16
	VTBL V5.B16, [V2.B16], V5.B16
	VTBL V6.B16, [V3.B16], V6.B16
	VTBL V7.B16, [V3.B16], V7.B16

	// UADDW / UADDW2 into V16..V19 (encoding: 0x2E201000 / 0x6E201000 | Rm<<16 | Rn<<5 | Rd)
	WORD $0x2E241210 // UADDW  V16.8H, V16.8H, V4.8B
	WORD $0x6E241231 // UADDW2 V17.8H, V17.8H, V4.16B
	WORD $0x2E251252 // UADDW  V18.8H, V18.8H, V5.8B
	WORD $0x6E251273 // UADDW2 V19.8H, V19.8H, V5.16B

	WORD $0x2E261210 // UADDW  V16.8H, V16.8H, V6.8B
	WORD $0x6E261231 // UADDW2 V17.8H, V17.8H, V6.16B
	WORD $0x2E271252 // UADDW  V18.8H, V18.8H, V7.8B
	WORD $0x6E271273 // UADDW2 V19.8H, V19.8H, V7.16B

	SUB $2, R2
	CMP $2, R2
	BGE loop_pair

tail_one_nibble:
	CBZ R2, store_out

	VLD1 (R0), [V0.B16, V1.B16]
	VLD1 (R1), [V2.B16]
	VAND V0.B16, V8.B16, V4.B16
	VAND V1.B16, V8.B16, V5.B16
	VTBL V4.B16, [V2.B16], V4.B16
	VTBL V5.B16, [V2.B16], V5.B16
	WORD $0x2E241210 // UADDW  V16.8H, V16.8H, V4.8B
	WORD $0x6E241231 // UADDW2 V17.8H, V17.8H, V4.16B
	WORD $0x2E251252 // UADDW  V18.8H, V18.8H, V5.8B
	WORD $0x6E251273 // UADDW2 V19.8H, V19.8H, V5.16B

store_out:
	VST1 [V16.H8, V17.H8, V18.H8, V19.H8], (R3)
	RET
