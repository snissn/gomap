//go:build amd64 && !purego

#include "textflag.h"

// 32-byte 0x0F low-nibble mask for AVX2 VPSHUFB SQ4 FastScan.
DATA sq4LowNibbleMask<>+0(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA sq4LowNibbleMask<>+8(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA sq4LowNibbleMask<>+16(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA sq4LowNibbleMask<>+24(SB)/8, $0x0f0f0f0f0f0f0f0f
GLOBL sq4LowNibbleMask<>(SB), (RODATA|NOPTR), $32

// func fastScanSQ4Block32AVX2(block *byte, lut *byte, dims int, out *uint16)
//
// Preconditions: CPU has AVX2, dims > 0,
//   block has at least ((dims+1)/2)*32 bytes,
//   lut has at least dims*16 bytes,
//   out has at least 32 uint16 elements (64 bytes).
TEXT ·fastScanSQ4Block32AVX2(SB), NOSPLIT, $0-32
	MOVQ block+0(FP), SI
	MOVQ lut+8(FP), DI
	MOVQ dims+16(FP), CX
	MOVQ out+24(FP), DX

	// Y0 = uint16 accumulators for [v0..v7 | v16..v23]
	// Y1 = uint16 accumulators for [v8..v15 | v24..v31]
	VPXOR   Y0, Y0, Y0
	VPXOR   Y1, Y1, Y1
	VMOVDQU sq4LowNibbleMask<>(SB), Y2
	VPXOR   Y3, Y3, Y3

	CMPQ CX, $2
	JB   sq4_avx2_odd

sq4_avx2_pair_loop:
	VMOVDQU      (SI), Y4           // 32 bytes: 32 vectors x 2 dims
	VPAND        Y2, Y4, Y5         // low nibbles (dim 2*j)
	VPSRLW       $4, Y4, Y6
	VPAND        Y2, Y6, Y6         // high nibbles (dim 2*j+1)

	VBROADCASTI128 0(DI), Y7        // 16B LUT for dim 2*j in both 128-bit lanes
	VBROADCASTI128 16(DI), Y8       // 16B LUT for dim 2*j+1 in both 128-bit lanes

	VPSHUFB      Y5, Y7, Y9         // 32 lookups for dim 2*j
	VPSHUFB      Y6, Y8, Y10        // 32 lookups for dim 2*j+1

	VPUNPCKLBW   Y3, Y9, Y11        // uint8 -> uint16 [v0..v7 | v16..v23]
	VPUNPCKHBW   Y3, Y9, Y12        // uint8 -> uint16 [v8..v15 | v24..v31]
	VPADDW       Y11, Y0, Y0
	VPADDW       Y12, Y1, Y1

	VPUNPCKLBW   Y3, Y10, Y11
	VPUNPCKHBW   Y3, Y10, Y12
	VPADDW       Y11, Y0, Y0
	VPADDW       Y12, Y1, Y1

	ADDQ $32, SI
	ADDQ $32, DI
	SUBQ $2, CX
	CMPQ CX, $2
	JAE  sq4_avx2_pair_loop

sq4_avx2_odd:
	CMPQ CX, $1
	JB   sq4_avx2_done

	VMOVDQU        (SI), Y4
	VPAND          Y2, Y4, Y5
	VBROADCASTI128 0(DI), Y7
	VPSHUFB        Y5, Y7, Y9
	VPUNPCKLBW     Y3, Y9, Y11
	VPUNPCKHBW     Y3, Y9, Y12
	VPADDW         Y11, Y0, Y0
	VPADDW         Y12, Y1, Y1

sq4_avx2_done:
	VMOVDQU      X0, 0(DX)          // out[0..7]
	VMOVDQU      X1, 16(DX)         // out[8..15]
	VEXTRACTI128 $1, Y0, 32(DX)     // out[16..23]
	VEXTRACTI128 $1, Y1, 48(DX)     // out[24..31]
	VZEROUPPER
	RET
