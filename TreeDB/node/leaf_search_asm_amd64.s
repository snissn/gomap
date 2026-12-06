//go:build amd64 && !purego && !noasm

#include "textflag.h"

// func searchLeafColumnarV2BE8Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for an 8-byte
// big-endian key in a columnar v2 leaf page. Returns (-1, 0) on any bounds
// violation, corruption, or non-8-byte key so the caller falls back to the
// exact scalar Go path.
TEXT ·searchLeafColumnarV2BE8Asm(SB), NOSPLIT, $0-64
	MOVQ data+0(FP), DI
	MOVQ dataLen+8(FP), SI
	MOVQ keyDirStart+16(FP), R8
	MOVQ headerEnd+24(FP), R9
	MOVQ count+32(FP), R10
	MOVQ target+40(FP), R11

	// Upfront O(1) validation: 0 < count <= 65535, 0 <= keyDirStart <= headerEnd <= dataLen,
	// and keyDirStart + count*2 + 2 <= dataLen so reading keyDir[h+1] is always in-bounds.
	TESTQ R10, R10
	JLE   col_abort
	CMPQ  R10, $0x10000
	JA    col_abort
	TESTQ R8, R8
	JL    col_abort
	CMPQ  R9, R8
	JL    col_abort
	CMPQ  R9, SI
	JG    col_abort
	MOVQ  SI, CX
	SUBQ  R8, CX
	LEAQ  2(R10*2), DX
	CMPQ  CX, DX
	JL    col_abort

	ADDQ  DI, R8    // R8 = &data[keyDirStart]
	XORQ  AX, AX    // lo = 0
	MOVQ  R10, BX   // hi = count

col_loop:
	CMPQ  AX, BX
	JGE   col_done_loop

	// h = (lo + hi) >> 1
	LEAQ  (AX)(BX*1), CX
	SHRQ  $1, CX
	LEAQ  1(CX), DX // hNext = h + 1

	MOVWLZX (R8)(CX*2), R12  // kStart = uint16(keyDir[h])
	MOVWLZX 2(R8)(CX*2), R13 // kEnd = uint16(keyDir[h+1])
	CMPQ    DX, R10
	CMOVQEQ SI, R13          // if h+1 == count { kEnd = dataLen }

	CMPQ  R12, R9            // kStart < headerEnd ?
	JB    col_abort
	CMPQ  R13, SI            // kEnd > dataLen ?
	JA    col_abort
	SUBQ  R12, R13           // kEnd - kStart
	CMPQ  R13, $8            // must be 8 bytes
	JNE   col_abort

	MOVQ   (DI)(R12*1), R12  // load 8-byte key
	BSWAPQ R12               // BE8 -> host uint64

	CMPQ    R12, R11         // unsigned compare entry vs target
	CMOVQCS DX, AX           // if entry < target { lo = h + 1 }
	CMOVQCC CX, BX           // if entry >= target { hi = h }
	JMP     col_loop

col_done_loop:
	CMPQ  AX, R10
	JGE   col_not_found

	LEAQ    1(AX), DX        // loNext = lo + 1
	MOVWLZX (R8)(AX*2), R12  // kStart = uint16(keyDir[lo])
	MOVWLZX 2(R8)(AX*2), R13 // kEnd = uint16(keyDir[lo+1])
	CMPQ    DX, R10
	CMOVQEQ SI, R13          // if lo+1 == count { kEnd = dataLen }

	CMPQ  R12, R9
	JB    col_abort
	CMPQ  R13, SI
	JA    col_abort
	SUBQ  R12, R13
	CMPQ  R13, $8
	JNE   col_abort

	MOVQ    (DI)(R12*1), R12
	BSWAPQ  R12
	XORQ    CX, CX
	MOVQ    $1, DX
	CMPQ    R12, R11
	CMOVQEQ DX, CX

	MOVQ  AX, idx+48(FP)
	MOVQ  CX, found+56(FP)
	RET

col_not_found:
	MOVQ  AX, idx+48(FP)
	MOVQ  $0, found+56(FP)
	RET

col_abort:
	MOVQ  $-1, idx+48(FP)
	MOVQ  $0, found+56(FP)
	RET

// func searchLeafPlainBE8Asm(data *byte, dataLen int, count int, target uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for an 8-byte
// big-endian key in a plain (non-columnar, non-prefix-compressed) leaf page.
// Returns (-1, 0) on any bounds violation, corruption, or non-8-byte key so
// the caller falls back to the exact scalar Go path.
TEXT ·searchLeafPlainBE8Asm(SB), NOSPLIT, $0-48
	MOVQ data+0(FP), DI
	MOVQ dataLen+8(FP), SI
	MOVQ count+16(FP), R10
	MOVQ target+24(FP), R11

	// Upfront O(1) validation: 0 < count <= 65535 and NodeHeaderSize(16) + count*2 <= dataLen.
	TESTQ R10, R10
	JLE   plain_abort
	CMPQ  R10, $0x10000
	JA    plain_abort
	LEAQ  16(R10*2), CX
	CMPQ  CX, SI
	JG    plain_abort

	LEAQ  16(DI), R8 // R8 = &data[NodeHeaderSize]
	XORQ  AX, AX     // lo = 0
	MOVQ  R10, BX    // hi = count

plain_loop:
	CMPQ  AX, BX
	JGE   plain_done_loop

	// h = (lo + hi) >> 1
	LEAQ  (AX)(BX*1), CX
	SHRQ  $1, CX
	LEAQ  1(CX), DX // hNext = h + 1

	MOVWLZX (R8)(CX*2), R12  // ptr = uint16(data[16 + h*2])
	CMPQ    R12, $16         // ptr < NodeHeaderSize ?
	JB      plain_abort
	LEAQ    15(R12), R13     // ptr + 7 + 8
	CMPQ    R13, SI          // ptr + 15 > dataLen ?
	JA      plain_abort
	MOVWLZX (DI)(R12*1), R13 // keyLen = uint16(data[ptr])
	CMPQ    R13, $8
	JNE     plain_abort

	MOVQ   7(DI)(R12*1), R12 // load 8-byte key at data[ptr+7]
	BSWAPQ R12               // BE8 -> host uint64

	CMPQ    R12, R11
	CMOVQCS DX, AX           // if entry < target { lo = h + 1 }
	CMOVQCC CX, BX           // if entry >= target { hi = h }
	JMP     plain_loop

plain_done_loop:
	CMPQ  AX, R10
	JGE   plain_not_found

	MOVWLZX (R8)(AX*2), R12
	CMPQ    R12, $16
	JB      plain_abort
	LEAQ    15(R12), R13
	CMPQ    R13, SI
	JA      plain_abort
	MOVWLZX (DI)(R12*1), R13
	CMPQ    R13, $8
	JNE     plain_abort

	MOVQ    7(DI)(R12*1), R12
	BSWAPQ  R12
	XORQ    CX, CX
	MOVQ    $1, DX
	CMPQ    R12, R11
	CMOVQEQ DX, CX

	MOVQ  AX, idx+32(FP)
	MOVQ  CX, found+40(FP)
	RET

plain_not_found:
	MOVQ  AX, idx+32(FP)
	MOVQ  $0, found+40(FP)
	RET

plain_abort:
	MOVQ  $-1, idx+32(FP)
	MOVQ  $0, found+40(FP)
	RET
