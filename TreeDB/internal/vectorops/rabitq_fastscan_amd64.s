//go:build amd64 && !purego

#include "textflag.h"

// 32-byte 0x0F low-nibble mask.
DATA rabitqFastScanLowNibbleMask<>+0(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA rabitqFastScanLowNibbleMask<>+8(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA rabitqFastScanLowNibbleMask<>+16(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA rabitqFastScanLowNibbleMask<>+24(SB)/8, $0x0f0f0f0f0f0f0f0f
GLOBL rabitqFastScanLowNibbleMask<>(SB), (RODATA|NOPTR), $32

// 32-byte 0x00FF even-byte-to-uint16 mask.
DATA rabitqFastScanEvenByteMask<>+0(SB)/8, $0x00ff00ff00ff00ff
DATA rabitqFastScanEvenByteMask<>+8(SB)/8, $0x00ff00ff00ff00ff
DATA rabitqFastScanEvenByteMask<>+16(SB)/8, $0x00ff00ff00ff00ff
DATA rabitqFastScanEvenByteMask<>+24(SB)/8, $0x00ff00ff00ff00ff
GLOBL rabitqFastScanEvenByteMask<>(SB), (RODATA|NOPTR), $32

// func rabitqFastScanBlock32AMD64AVX2(block *byte, lut *uint8, numNibbles int, out *uint16)
//
// Preconditions: CPU has AVX2, numNibbles > 0, block has at least ((numNibbles+1)/2)*32 bytes,
// lut has at least numNibbles*16 bytes, out has 32 uint16 entries (64 bytes).
TEXT ·rabitqFastScanBlock32AMD64AVX2(SB), NOSPLIT, $0-32
	MOVQ block+0(FP), SI
	MOVQ lut+8(FP), DI
	MOVQ numNibbles+16(FP), CX
	MOVQ out+24(FP), DX

	VPXOR   Y0, Y0, Y0 // acc_even: v0,v2..v14 | v16,v18..v30
	VPXOR   Y1, Y1, Y1 // acc_odd:  v1,v3..v15 | v17,v19..v31
	VMOVDQU rabitqFastScanLowNibbleMask<>(SB), Y14
	VMOVDQU rabitqFastScanEvenByteMask<>(SB), Y15

	CMPQ CX, $2
	JB   tail_one_nibble

loop_pair:
	VMOVDQU        (SI), Y2
	VPAND          Y2, Y14, Y3
	VPSRLW         $4, Y2, Y4
	VPAND          Y4, Y14, Y4

	VBROADCASTI128 0(DI), Y5
	VBROADCASTI128 16(DI), Y6

	VPSHUFB        Y3, Y5, Y3
	VPSHUFB        Y4, Y6, Y4

	VPAND          Y3, Y15, Y7
	VPSRLW         $8, Y3, Y8
	VPADDW         Y7, Y0, Y0
	VPADDW         Y8, Y1, Y1

	VPAND          Y4, Y15, Y9
	VPSRLW         $8, Y4, Y10
	VPADDW         Y9, Y0, Y0
	VPADDW         Y10, Y1, Y1

	ADDQ $32, SI
	ADDQ $32, DI
	SUBQ $2, CX
	CMPQ CX, $2
	JAE  loop_pair

tail_one_nibble:
	TESTQ CX, CX
	JZ    store_out

	VMOVDQU        (SI), Y2
	VPAND          Y2, Y14, Y3
	VBROADCASTI128 0(DI), Y5
	VPSHUFB        Y3, Y5, Y3
	VPAND          Y3, Y15, Y7
	VPSRLW         $8, Y3, Y8
	VPADDW         Y7, Y0, Y0
	VPADDW         Y8, Y1, Y1

store_out:
	VPUNPCKLWD Y1, Y0, Y2 // low: v0..v7,  high: v16..v23
	VPUNPCKHWD Y1, Y0, Y3 // low: v8..v15, high: v24..v31
	VPERM2I128 $0x20, Y3, Y2, Y4 // v0..v15
	VPERM2I128 $0x31, Y3, Y2, Y5 // v16..v31
	VMOVDQU    Y4, 0(DX)
	VMOVDQU    Y5, 32(DX)
	VZEROUPPER
	RET

// func rabitqFastScanPack32IndexedAMD64AVX2(dst *byte, base *byte, offsets *int, codeBytes int)
//
// Preconditions: CPU has AVX2, codeBytes >= 8 and codeBytes % 8 == 0,
// offsets points to 32 valid byte offsets in base, dst has at least codeBytes*32 bytes.
//
// Transposes 32 vectors x 8 bytes per iteration using an in-lane 4-stage AVX2 butterfly:
// Y_r (r=0..7) holds [v_r[0..7], v_{r+8}[0..7] | v_{r+16}[0..7], v_{r+24}[0..7]].
TEXT ·rabitqFastScanPack32IndexedAMD64AVX2(SB), NOSPLIT, $0-32
	MOVQ dst+0(FP), DI
	MOVQ base+8(FP), SI
	MOVQ offsets+16(FP), DX
	MOVQ codeBytes+24(FP), CX

pack_loop:
	// r = 0: v0, v8 | v16, v24
	MOVQ        0(DX), AX
	MOVQ        64(DX), BX
	MOVQ        128(DX), R8
	MOVQ        192(DX), R9
	VMOVQ       (SI)(AX*1), X0
	VPINSRQ     $1, (SI)(BX*1), X0, X0
	VMOVQ       (SI)(R8*1), X8
	VPINSRQ     $1, (SI)(R9*1), X8, X8
	VINSERTI128 $1, X8, Y0, Y0

	// r = 1: v1, v9 | v17, v25
	MOVQ        8(DX), AX
	MOVQ        72(DX), BX
	MOVQ        136(DX), R8
	MOVQ        200(DX), R9
	VMOVQ       (SI)(AX*1), X1
	VPINSRQ     $1, (SI)(BX*1), X1, X1
	VMOVQ       (SI)(R8*1), X8
	VPINSRQ     $1, (SI)(R9*1), X8, X8
	VINSERTI128 $1, X8, Y1, Y1

	// r = 2: v2, v10 | v18, v26
	MOVQ        16(DX), AX
	MOVQ        80(DX), BX
	MOVQ        144(DX), R8
	MOVQ        208(DX), R9
	VMOVQ       (SI)(AX*1), X2
	VPINSRQ     $1, (SI)(BX*1), X2, X2
	VMOVQ       (SI)(R8*1), X8
	VPINSRQ     $1, (SI)(R9*1), X8, X8
	VINSERTI128 $1, X8, Y2, Y2

	// r = 3: v3, v11 | v19, v27
	MOVQ        24(DX), AX
	MOVQ        88(DX), BX
	MOVQ        152(DX), R8
	MOVQ        216(DX), R9
	VMOVQ       (SI)(AX*1), X3
	VPINSRQ     $1, (SI)(BX*1), X3, X3
	VMOVQ       (SI)(R8*1), X8
	VPINSRQ     $1, (SI)(R9*1), X8, X8
	VINSERTI128 $1, X8, Y3, Y3

	// r = 4: v4, v12 | v20, v28
	MOVQ        32(DX), AX
	MOVQ        96(DX), BX
	MOVQ        160(DX), R8
	MOVQ        224(DX), R9
	VMOVQ       (SI)(AX*1), X4
	VPINSRQ     $1, (SI)(BX*1), X4, X4
	VMOVQ       (SI)(R8*1), X8
	VPINSRQ     $1, (SI)(R9*1), X8, X8
	VINSERTI128 $1, X8, Y4, Y4

	// r = 5: v5, v13 | v21, v29
	MOVQ        40(DX), AX
	MOVQ        104(DX), BX
	MOVQ        168(DX), R8
	MOVQ        232(DX), R9
	VMOVQ       (SI)(AX*1), X5
	VPINSRQ     $1, (SI)(BX*1), X5, X5
	VMOVQ       (SI)(R8*1), X8
	VPINSRQ     $1, (SI)(R9*1), X8, X8
	VINSERTI128 $1, X8, Y5, Y5

	// r = 6: v6, v14 | v22, v30
	MOVQ        48(DX), AX
	MOVQ        112(DX), BX
	MOVQ        176(DX), R8
	MOVQ        240(DX), R9
	VMOVQ       (SI)(AX*1), X6
	VPINSRQ     $1, (SI)(BX*1), X6, X6
	VMOVQ       (SI)(R8*1), X8
	VPINSRQ     $1, (SI)(R9*1), X8, X8
	VINSERTI128 $1, X8, Y6, Y6

	// r = 7: v7, v15 | v23, v31
	MOVQ        56(DX), AX
	MOVQ        120(DX), BX
	MOVQ        184(DX), R8
	MOVQ        248(DX), R9
	VMOVQ       (SI)(AX*1), X7
	VPINSRQ     $1, (SI)(BX*1), X7, X7
	VMOVQ       (SI)(R8*1), X8
	VPINSRQ     $1, (SI)(R9*1), X8, X8
	VINSERTI128 $1, X8, Y7, Y7

	// Stage 1: interleave bytes (1B -> 2B pairs)
	VPUNPCKLBW Y1, Y0, Y8
	VPUNPCKHBW Y1, Y0, Y9
	VPUNPCKLBW Y3, Y2, Y10
	VPUNPCKHBW Y3, Y2, Y11
	VPUNPCKLBW Y5, Y4, Y12
	VPUNPCKHBW Y5, Y4, Y13
	VPUNPCKLBW Y7, Y6, Y14
	VPUNPCKHBW Y7, Y6, Y15

	// Stage 2: interleave 16-bit words (2B -> 4B quads)
	VPUNPCKLWD Y10, Y8, Y0
	VPUNPCKHWD Y10, Y8, Y1
	VPUNPCKLWD Y14, Y12, Y2
	VPUNPCKHWD Y14, Y12, Y3
	VPUNPCKLWD Y11, Y9, Y4
	VPUNPCKHWD Y11, Y9, Y5
	VPUNPCKLWD Y15, Y13, Y6
	VPUNPCKHWD Y15, Y13, Y7

	// Stage 3: interleave 32-bit dwords (4B -> 8B octets)
	VPUNPCKLDQ Y2, Y0, Y8
	VPUNPCKHDQ Y2, Y0, Y9
	VPUNPCKLDQ Y3, Y1, Y10
	VPUNPCKHDQ Y3, Y1, Y11
	VPUNPCKLDQ Y6, Y4, Y12
	VPUNPCKHDQ Y6, Y4, Y13
	VPUNPCKLDQ Y7, Y5, Y14
	VPUNPCKHDQ Y7, Y5, Y15

	// Stage 4: interleave 64-bit qwords (8B -> 16B per lane = 32B across both lanes)
	VPUNPCKLQDQ Y12, Y8, Y0
	VPUNPCKHQDQ Y12, Y8, Y1
	VPUNPCKLQDQ Y13, Y9, Y2
	VPUNPCKHQDQ Y13, Y9, Y3
	VPUNPCKLQDQ Y14, Y10, Y4
	VPUNPCKHQDQ Y14, Y10, Y5
	VPUNPCKLQDQ Y15, Y11, Y6
	VPUNPCKHQDQ Y15, Y11, Y7

	VMOVDQU Y0, 0(DI)
	VMOVDQU Y1, 32(DI)
	VMOVDQU Y2, 64(DI)
	VMOVDQU Y3, 96(DI)
	VMOVDQU Y4, 128(DI)
	VMOVDQU Y5, 160(DI)
	VMOVDQU Y6, 192(DI)
	VMOVDQU Y7, 224(DI)

	ADDQ $8, SI
	ADDQ $256, DI
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  pack_loop

	VZEROUPPER
	RET
