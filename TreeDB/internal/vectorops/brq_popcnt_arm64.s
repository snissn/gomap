//go:build arm64 && !purego

#include "textflag.h"

// func brqBitProduct4PlaneARM64NEON(code, q1, q2, q4, q8 *byte, n int) uint32
//
// Preconditions: n >= 16, all pointers valid for n bytes.
// Uses NEON VAND + VCNT (16 B/iter) with 16-iter uint8 batching (max 128 <= 255)
// and UADDLV horizontal reduction into scalar accumulators, plus 8B/1B tail.
TEXT ·brqBitProduct4PlaneARM64NEON(SB), NOSPLIT, $0-52
	MOVD code+0(FP), R0
	MOVD q1+8(FP), R1
	MOVD q2+16(FP), R2
	MOVD q4+24(FP), R3
	MOVD q8+32(FP), R4
	MOVD n+40(FP), R5

	MOVD $0, R12
	MOVD $0, R13
	MOVD $0, R14
	MOVD $0, R15

arm64_single_outer:
	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	MOVD $16, R6

arm64_single_inner16:
	VLD1.P 16(R0), [V16.B16]
	VLD1.P 16(R1), [V17.B16]
	VLD1.P 16(R2), [V18.B16]
	VLD1.P 16(R3), [V19.B16]
	VLD1.P 16(R4), [V20.B16]

	VAND V16.B16, V17.B16, V17.B16
	VAND V16.B16, V18.B16, V18.B16
	VAND V16.B16, V19.B16, V19.B16
	VAND V16.B16, V20.B16, V20.B16

	VCNT V17.B16, V17.B16
	VCNT V18.B16, V18.B16
	VCNT V19.B16, V19.B16
	VCNT V20.B16, V20.B16

	VADD V17.B16, V0.B16, V0.B16
	VADD V18.B16, V1.B16, V1.B16
	VADD V19.B16, V2.B16, V2.B16
	VADD V20.B16, V3.B16, V3.B16

	SUB  $16, R5
	SUB  $1, R6
	CBZ  R6, arm64_single_flush
	CMP  $16, R5
	BGE  arm64_single_inner16

arm64_single_flush:
	WORD $0x6E303804 // UADDLV H4, V0.16B
	WORD $0x6E303825 // UADDLV H5, V1.16B
	WORD $0x6E303846 // UADDLV H6, V2.16B
	WORD $0x6E303867 // UADDLV H7, V3.16B
	VMOV V4.H[0], R7
	ADD  R7, R12
	VMOV V5.H[0], R7
	ADD  R7, R13
	VMOV V6.H[0], R7
	ADD  R7, R14
	VMOV V7.H[0], R7
	ADD  R7, R15

	CMP  $16, R5
	BGE  arm64_single_outer

	// 8-byte tail using NEON VCNT + UADDLV.8B.
	CMP  $8, R5
	BLT  arm64_single_tail1

	MOVD.P 8(R0), R7
	MOVD.P 8(R1), R8
	AND    R7, R8, R8
	FMOVD  R8, F4
	VCNT   V4.B8, V4.B8
	WORD   $0x2E303884 // UADDLV H4, V4.8B
	VMOV   V4.H[0], R8
	ADD    R8, R12

	MOVD.P 8(R2), R8
	AND    R7, R8, R8
	FMOVD  R8, F4
	VCNT   V4.B8, V4.B8
	WORD   $0x2E303884 // UADDLV H4, V4.8B
	VMOV   V4.H[0], R8
	ADD    R8, R13

	MOVD.P 8(R3), R8
	AND    R7, R8, R8
	FMOVD  R8, F4
	VCNT   V4.B8, V4.B8
	WORD   $0x2E303884 // UADDLV H4, V4.8B
	VMOV   V4.H[0], R8
	ADD    R8, R14

	MOVD.P 8(R4), R8
	AND    R7, R8, R8
	FMOVD  R8, F4
	VCNT   V4.B8, V4.B8
	WORD   $0x2E303884 // UADDLV H4, V4.8B
	VMOV   V4.H[0], R8
	ADD    R8, R15

	SUB    $8, R5

arm64_single_tail1:
	CBZ R5, arm64_single_done

arm64_single_tail1_loop:
	MOVBU.P 1(R0), R7
	MOVBU.P 1(R1), R8
	AND     R7, R8, R8
	FMOVD   R8, F4
	VCNT    V4.B8, V4.B8
	VMOV    V4.B[0], R8
	ADD     R8, R12

	MOVBU.P 1(R2), R8
	AND     R7, R8, R8
	FMOVD   R8, F4
	VCNT    V4.B8, V4.B8
	VMOV    V4.B[0], R8
	ADD     R8, R13

	MOVBU.P 1(R3), R8
	AND     R7, R8, R8
	FMOVD   R8, F4
	VCNT    V4.B8, V4.B8
	VMOV    V4.B[0], R8
	ADD     R8, R14

	MOVBU.P 1(R4), R8
	AND     R7, R8, R8
	FMOVD   R8, F4
	VCNT    V4.B8, V4.B8
	VMOV    V4.B[0], R8
	ADD     R8, R15

	SUB $1, R5
	CBNZ R5, arm64_single_tail1_loop

arm64_single_done:
	ADD  R13<<1, R12, R12
	ADD  R14<<2, R12, R12
	ADD  R15<<3, R12, R12
	MOVW R12, ret+48(FP)
	RET

// func brqScoreBatch4PlaneIndexedARM64NEON(dst *uint32, codes *byte, q1, q2, q4, q8 *byte, rowIDs *uint32, bytesPerCode int, rows int)
//
// Preconditions: bytesPerCode >= 16, rows >= 0, all pointers/rowIDs validated by Go wrapper.
TEXT ·brqScoreBatch4PlaneIndexedARM64NEON(SB), NOSPLIT, $0-72
	MOVD dst+0(FP), R19
	MOVD codes+8(FP), R20
	MOVD q1+16(FP), R21
	MOVD q2+24(FP), R22
	MOVD q4+32(FP), R23
	MOVD q8+40(FP), R24
	MOVD rowIDs+48(FP), R9
	MOVD bytesPerCode+56(FP), R10
	MOVD rows+64(FP), R11

arm64_batch_row_loop:
	CBZ     R11, arm64_batch_done
	MOVWU.P 4(R9), R7
	MUL     R10, R7, R8
	ADD     R20, R8, R0

	// Prefetch next row's packed code into L1 cache.
	CMP  $1, R11
	BLE  arm64_batch_no_prefetch
	MOVWU (R9), R7
	MUL   R10, R7, R8
	ADD   R20, R8, R8
	PRFM  (R8), PLDL1KEEP

arm64_batch_no_prefetch:
	MOVD R21, R1
	MOVD R22, R2
	MOVD R23, R3
	MOVD R24, R4
	MOVD R10, R5

	MOVD $0, R12
	MOVD $0, R13
	MOVD $0, R14
	MOVD $0, R15

arm64_batch_outer:
	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	MOVD $16, R6

arm64_batch_inner16:
	VLD1.P 16(R0), [V16.B16]
	VLD1.P 16(R1), [V17.B16]
	VLD1.P 16(R2), [V18.B16]
	VLD1.P 16(R3), [V19.B16]
	VLD1.P 16(R4), [V20.B16]

	VAND V16.B16, V17.B16, V17.B16
	VAND V16.B16, V18.B16, V18.B16
	VAND V16.B16, V19.B16, V19.B16
	VAND V16.B16, V20.B16, V20.B16

	VCNT V17.B16, V17.B16
	VCNT V18.B16, V18.B16
	VCNT V19.B16, V19.B16
	VCNT V20.B16, V20.B16

	VADD V17.B16, V0.B16, V0.B16
	VADD V18.B16, V1.B16, V1.B16
	VADD V19.B16, V2.B16, V2.B16
	VADD V20.B16, V3.B16, V3.B16

	SUB  $16, R5
	SUB  $1, R6
	CBZ  R6, arm64_batch_flush
	CMP  $16, R5
	BGE  arm64_batch_inner16

arm64_batch_flush:
	WORD $0x6E303804 // UADDLV H4, V0.16B
	WORD $0x6E303825 // UADDLV H5, V1.16B
	WORD $0x6E303846 // UADDLV H6, V2.16B
	WORD $0x6E303867 // UADDLV H7, V3.16B
	VMOV V4.H[0], R7
	ADD  R7, R12
	VMOV V5.H[0], R7
	ADD  R7, R13
	VMOV V6.H[0], R7
	ADD  R7, R14
	VMOV V7.H[0], R7
	ADD  R7, R15

	CMP  $16, R5
	BGE  arm64_batch_outer

	CMP  $8, R5
	BLT  arm64_batch_tail1

	MOVD.P 8(R0), R7
	MOVD.P 8(R1), R8
	AND    R7, R8, R8
	FMOVD  R8, F4
	VCNT   V4.B8, V4.B8
	WORD   $0x2E303884 // UADDLV H4, V4.8B
	VMOV   V4.H[0], R8
	ADD    R8, R12

	MOVD.P 8(R2), R8
	AND    R7, R8, R8
	FMOVD  R8, F4
	VCNT   V4.B8, V4.B8
	WORD   $0x2E303884 // UADDLV H4, V4.8B
	VMOV   V4.H[0], R8
	ADD    R8, R13

	MOVD.P 8(R3), R8
	AND    R7, R8, R8
	FMOVD  R8, F4
	VCNT   V4.B8, V4.B8
	WORD   $0x2E303884 // UADDLV H4, V4.8B
	VMOV   V4.H[0], R8
	ADD    R8, R14

	MOVD.P 8(R4), R8
	AND    R7, R8, R8
	FMOVD  R8, F4
	VCNT   V4.B8, V4.B8
	WORD   $0x2E303884 // UADDLV H4, V4.8B
	VMOV   V4.H[0], R8
	ADD    R8, R15

	SUB    $8, R5

arm64_batch_tail1:
	CBZ R5, arm64_batch_store

arm64_batch_tail1_loop:
	MOVBU.P 1(R0), R7
	MOVBU.P 1(R1), R8
	AND     R7, R8, R8
	FMOVD   R8, F4
	VCNT    V4.B8, V4.B8
	VMOV    V4.B[0], R8
	ADD     R8, R12

	MOVBU.P 1(R2), R8
	AND     R7, R8, R8
	FMOVD   R8, F4
	VCNT    V4.B8, V4.B8
	VMOV    V4.B[0], R8
	ADD     R8, R13

	MOVBU.P 1(R3), R8
	AND     R7, R8, R8
	FMOVD   R8, F4
	VCNT    V4.B8, V4.B8
	VMOV    V4.B[0], R8
	ADD     R8, R14

	MOVBU.P 1(R4), R8
	AND     R7, R8, R8
	FMOVD   R8, F4
	VCNT    V4.B8, V4.B8
	VMOV    V4.B[0], R8
	ADD     R8, R15

	SUB  $1, R5
	CBNZ R5, arm64_batch_tail1_loop

arm64_batch_store:
	ADD    R13<<1, R12, R12
	ADD    R14<<2, R12, R12
	ADD    R15<<3, R12, R12
	MOVW.P R12, 4(R19)
	SUB    $1, R11
	B      arm64_batch_row_loop

arm64_batch_done:
	RET
