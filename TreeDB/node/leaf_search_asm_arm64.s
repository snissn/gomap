//go:build arm64 && !purego && !noasm

#include "textflag.h"

// func searchLeafColumnarV2BE8Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for an 8-byte
// big-endian key in a columnar v2 leaf page. Returns (-1, 0) on any bounds
// violation, corruption, or non-8-byte key so the caller falls back to the
// exact scalar Go path.
TEXT ·searchLeafColumnarV2BE8Asm(SB), NOSPLIT, $0-64
	MOVD data+0(FP), R0
	MOVD dataLen+8(FP), R1
	MOVD keyDirStart+16(FP), R2
	MOVD headerEnd+24(FP), R3
	MOVD count+32(FP), R4
	MOVD target+40(FP), R5

	// Upfront O(1) validation: 0 < count <= 65535, 0 <= keyDirStart <= headerEnd <= dataLen,
	// and keyDirStart + count*2 + 2 <= dataLen so reading keyDir[h+1] is always in-bounds.
	CMP  $0, R4
	BLE  col_abort
	MOVD $0x10000, R12
	CMP  R12, R4
	BHI  col_abort
	CMP  $0, R2
	BLT  col_abort
	CMP  R2, R3
	BLT  col_abort
	CMP  R1, R3
	BGT  col_abort
	SUB  R2, R1, R12
	LSL  $1, R4, R13
	ADD  $2, R13, R13
	CMP  R13, R12
	BLT  col_abort

	ADD  R0, R2, R2 // R2 = &data[keyDirStart]
	MOVD $0, R6     // lo = 0
	MOVD R4, R7     // hi = count

col_loop:
	CMP R7, R6
	BGE col_done_loop

	// h = (lo + hi) >> 1
	ADD R7, R6, R8
	LSR $1, R8, R8
	ADD $1, R8, R9 // hNext = h + 1

	ADD   R8<<1, R2, R12
	MOVHU (R12), R10        // kStart = uint16(keyDir[h])
	MOVHU 2(R12), R11       // kEnd = uint16(keyDir[h+1])
	CMP   R4, R9
	CSEL  EQ, R1, R11, R11  // if h+1 == count { kEnd = dataLen }

	CMP  R3, R10            // kStart < headerEnd ?
	BLO  col_abort
	CMP  R1, R11            // kEnd > dataLen ?
	BHI  col_abort
	SUB  R10, R11, R12      // kEnd - kStart
	CMP  $8, R12            // must be 8 bytes
	BNE  col_abort

	MOVD (R0)(R10), R10     // load 8-byte key
	REV  R10, R10           // BE8 -> host uint64

	CMP  R5, R10            // unsigned compare entry vs target
	CSEL LO, R9, R6, R6     // if entry < target { lo = h + 1 }
	CSEL HS, R8, R7, R7     // if entry >= target { hi = h }
	B    col_loop

col_done_loop:
	CMP R4, R6
	BGE col_not_found

	ADD   $1, R6, R9        // loNext = lo + 1
	ADD   R6<<1, R2, R12
	MOVHU (R12), R10        // kStart = uint16(keyDir[lo])
	MOVHU 2(R12), R11       // kEnd = uint16(keyDir[lo+1])
	CMP   R4, R9
	CSEL  EQ, R1, R11, R11  // if lo+1 == count { kEnd = dataLen }

	CMP  R3, R10
	BLO  col_abort
	CMP  R1, R11
	BHI  col_abort
	SUB  R10, R11, R12
	CMP  $8, R12
	BNE  col_abort

	MOVD (R0)(R10), R10
	REV  R10, R10
	CMP  R5, R10
	CSET EQ, R12

	MOVD R6, idx+48(FP)
	MOVD R12, found+56(FP)
	RET

col_not_found:
	MOVD R6, idx+48(FP)
	MOVD ZR, found+56(FP)
	RET

col_abort:
	MOVD $-1, R12
	MOVD R12, idx+48(FP)
	MOVD ZR, found+56(FP)
	RET

// func searchLeafPlainBE8Asm(data *byte, dataLen int, count int, target uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for an 8-byte
// big-endian key in a plain (non-columnar, non-prefix-compressed) leaf page.
// Returns (-1, 0) on any bounds violation, corruption, or non-8-byte key so
// the caller falls back to the exact scalar Go path.
TEXT ·searchLeafPlainBE8Asm(SB), NOSPLIT, $0-48
	MOVD data+0(FP), R0
	MOVD dataLen+8(FP), R1
	MOVD count+16(FP), R4
	MOVD target+24(FP), R5

	// Upfront O(1) validation: 0 < count <= 65535 and NodeHeaderSize(16) + count*2 <= dataLen.
	CMP  $0, R4
	BLE  plain_abort
	MOVD $0x10000, R12
	CMP  R12, R4
	BHI  plain_abort
	LSL  $1, R4, R12
	ADD  $16, R12, R12
	CMP  R1, R12
	BGT  plain_abort

	ADD  $16, R0, R2 // R2 = &data[NodeHeaderSize]
	MOVD $0, R6      // lo = 0
	MOVD R4, R7      // hi = count

plain_loop:
	CMP R7, R6
	BGE plain_done_loop

	// h = (lo + hi) >> 1
	ADD R7, R6, R8
	LSR $1, R8, R8
	ADD $1, R8, R9 // hNext = h + 1

	ADD   R8<<1, R2, R12
	MOVHU (R12), R10        // ptr = uint16(data[16 + h*2])
	CMP   $16, R10          // ptr < NodeHeaderSize ?
	BLO   plain_abort
	ADD   $15, R10, R11     // ptr + 7 + 8
	CMP   R1, R11           // ptr + 15 > dataLen ?
	BHI   plain_abort
	MOVHU (R0)(R10), R11    // keyLen = uint16(data[ptr])
	CMP   $8, R11
	BNE   plain_abort

	ADD  $7, R10, R10
	MOVD (R0)(R10), R10     // load 8-byte key at data[ptr+7]
	REV  R10, R10           // BE8 -> host uint64

	CMP  R5, R10
	CSEL LO, R9, R6, R6     // if entry < target { lo = h + 1 }
	CSEL HS, R8, R7, R7     // if entry >= target { hi = h }
	B    plain_loop

plain_done_loop:
	CMP R4, R6
	BGE plain_not_found

	ADD   R6<<1, R2, R12
	MOVHU (R12), R10
	CMP   $16, R10
	BLO   plain_abort
	ADD   $15, R10, R11
	CMP   R1, R11
	BHI   plain_abort
	MOVHU (R0)(R10), R11
	CMP   $8, R11
	BNE   plain_abort

	ADD  $7, R10, R10
	MOVD (R0)(R10), R10
	REV  R10, R10
	CMP  R5, R10
	CSET EQ, R12

	MOVD R6, idx+32(FP)
	MOVD R12, found+40(FP)
	RET

plain_not_found:
	MOVD R6, idx+32(FP)
	MOVD ZR, found+40(FP)
	RET

plain_abort:
	MOVD $-1, R12
	MOVD R12, idx+32(FP)
	MOVD ZR, found+40(FP)
	RET
