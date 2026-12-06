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
