//go:build amd64 && !purego

#include "textflag.h"

// Nibble popcount lookup table (16 bytes repeated twice for 256-bit VPSHUFB).
DATA brqPopcntNibbleLUT<>+0(SB)/8, $0x0302020102010100
DATA brqPopcntNibbleLUT<>+8(SB)/8, $0x0403030203020201
DATA brqPopcntNibbleLUT<>+16(SB)/8, $0x0302020102010100
DATA brqPopcntNibbleLUT<>+24(SB)/8, $0x0403030203020201
GLOBL brqPopcntNibbleLUT<>(SB), (RODATA|NOPTR), $32

// 32-byte 0x0F low-nibble mask for AVX2 VPSHUFB popcount.
DATA brqLowNibbleMask<>+0(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA brqLowNibbleMask<>+8(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA brqLowNibbleMask<>+16(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA brqLowNibbleMask<>+24(SB)/8, $0x0f0f0f0f0f0f0f0f
GLOBL brqLowNibbleMask<>(SB), (RODATA|NOPTR), $32

// func brqBitProduct4PlaneAMD64AVX512(code, q1, q2, q4, q8 *byte, n int) uint32
//
// Preconditions: CPU has AVX512F + AVX512VPOPCNTDQ, n > 0, all pointers valid for n bytes.
TEXT ·brqBitProduct4PlaneAMD64AVX512(SB), NOSPLIT, $0-52
	MOVQ code+0(FP), SI
	MOVQ q1+8(FP), R8
	MOVQ q2+16(FP), R9
	MOVQ q4+24(FP), R10
	MOVQ q8+32(FP), R11
	MOVQ n+40(FP), CX

	XORQ AX, AX
	CMPQ CX, $64
	JB   avx512_single_tail8

	VPXORQ Z0, Z0, Z0
	VPXORQ Z1, Z1, Z1
	VPXORQ Z2, Z2, Z2
	VPXORQ Z3, Z3, Z3

avx512_single_loop64:
	VMOVDQU64 (SI), Z4
	VPANDQ    (R8), Z4, Z5
	VPOPCNTQ  Z5, Z5
	VPADDQ    Z5, Z0, Z0

	VPANDQ    (R9), Z4, Z6
	VPOPCNTQ  Z6, Z6
	VPADDQ    Z6, Z1, Z1

	VPANDQ    (R10), Z4, Z7
	VPOPCNTQ  Z7, Z7
	VPADDQ    Z7, Z2, Z2

	VPANDQ    (R11), Z4, Z8
	VPOPCNTQ  Z8, Z8
	VPADDQ    Z8, Z3, Z3

	ADDQ $64, SI
	ADDQ $64, R8
	ADDQ $64, R9
	ADDQ $64, R10
	ADDQ $64, R11
	SUBQ $64, CX
	CMPQ CX, $64
	JAE  avx512_single_loop64

	// Combine Z0 + 2*Z1 + 4*Z2 + 8*Z3 before single horizontal reduction.
	VPSLLQ        $1, Z1, Z1
	VPSLLQ        $2, Z2, Z2
	VPSLLQ        $3, Z3, Z3
	VPADDQ        Z1, Z0, Z0
	VPADDQ        Z3, Z2, Z2
	VPADDQ        Z2, Z0, Z0
	VEXTRACTI64X4 $1, Z0, Y1
	VPADDQ        Y1, Y0, Y0
	VEXTRACTI128  $1, Y0, X1
	VPADDQ        X1, X0, X0
	VPSRLDQ       $8, X0, X1
	VPADDQ        X1, X0, X0
	VMOVQ         X0, AX
	VZEROUPPER

avx512_single_tail8:
	CMPQ CX, $8
	JB   avx512_single_tail1

avx512_single_tail8_loop:
	MOVQ    (SI), BX
	MOVQ    BX, DX
	ANDQ    (R8), DX
	POPCNTQ DX, DX
	ADDQ    DX, AX

	MOVQ    BX, DX
	ANDQ    (R9), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*2), AX

	MOVQ    BX, DX
	ANDQ    (R10), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*4), AX

	MOVQ    BX, DX
	ANDQ    (R11), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*8), AX

	ADDQ $8, SI
	ADDQ $8, R8
	ADDQ $8, R9
	ADDQ $8, R10
	ADDQ $8, R11
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  avx512_single_tail8_loop

avx512_single_tail1:
	TESTQ CX, CX
	JZ    avx512_single_done

avx512_single_tail1_loop:
	MOVBQZX (SI), BX
	MOVBQZX (R8), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	ADDQ    DX, AX

	MOVBQZX (R9), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*2), AX

	MOVBQZX (R10), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*4), AX

	MOVBQZX (R11), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*8), AX

	INCQ SI
	INCQ R8
	INCQ R9
	INCQ R10
	INCQ R11
	DECQ CX
	JNZ  avx512_single_tail1_loop

avx512_single_done:
	MOVL AX, ret+48(FP)
	RET

// func brqBitProduct4PlaneAMD64AVX2(code, q1, q2, q4, q8 *byte, n int) uint32
//
// Preconditions: CPU has AVX2 + POPCNT, n > 0, all pointers valid for n bytes.
// Uses VPSHUFB nibble-LUT popcount (32 B/iter) with 16-iter uint8 batching
// (max 16*8=128 <= 255 per byte lane) before VPSADBW widening to uint64.
TEXT ·brqBitProduct4PlaneAMD64AVX2(SB), NOSPLIT, $0-52
	MOVQ code+0(FP), SI
	MOVQ q1+8(FP), R8
	MOVQ q2+16(FP), R9
	MOVQ q4+24(FP), R10
	MOVQ q8+32(FP), R11
	MOVQ n+40(FP), CX

	XORQ AX, AX
	CMPQ CX, $32
	JB   avx2_single_tail8

	VMOVDQU brqPopcntNibbleLUT<>(SB), Y13
	VMOVDQU brqLowNibbleMask<>(SB), Y14
	VPXOR   Y15, Y15, Y15
	VPXOR   Y0, Y0, Y0
	VPXOR   Y1, Y1, Y1
	VPXOR   Y2, Y2, Y2
	VPXOR   Y3, Y3, Y3

avx2_single_outer:
	VPXOR Y8, Y8, Y8
	VPXOR Y9, Y9, Y9
	VPXOR Y10, Y10, Y10
	VPXOR Y11, Y11, Y11
	MOVQ  $16, R12

avx2_single_inner32:
	VMOVDQU (SI), Y4

	VPAND   (R8), Y4, Y7
	VPAND   Y14, Y7, Y5
	VPSRLW  $4, Y7, Y6
	VPAND   Y14, Y6, Y6
	VPSHUFB Y5, Y13, Y5
	VPSHUFB Y6, Y13, Y6
	VPADDB  Y6, Y5, Y5
	VPADDB  Y5, Y8, Y8

	VPAND   (R9), Y4, Y7
	VPAND   Y14, Y7, Y5
	VPSRLW  $4, Y7, Y6
	VPAND   Y14, Y6, Y6
	VPSHUFB Y5, Y13, Y5
	VPSHUFB Y6, Y13, Y6
	VPADDB  Y6, Y5, Y5
	VPADDB  Y5, Y9, Y9

	VPAND   (R10), Y4, Y7
	VPAND   Y14, Y7, Y5
	VPSRLW  $4, Y7, Y6
	VPAND   Y14, Y6, Y6
	VPSHUFB Y5, Y13, Y5
	VPSHUFB Y6, Y13, Y6
	VPADDB  Y6, Y5, Y5
	VPADDB  Y5, Y10, Y10

	VPAND   (R11), Y4, Y7
	VPAND   Y14, Y7, Y5
	VPSRLW  $4, Y7, Y6
	VPAND   Y14, Y6, Y6
	VPSHUFB Y5, Y13, Y5
	VPSHUFB Y6, Y13, Y6
	VPADDB  Y6, Y5, Y5
	VPADDB  Y5, Y11, Y11

	ADDQ $32, SI
	ADDQ $32, R8
	ADDQ $32, R9
	ADDQ $32, R10
	ADDQ $32, R11
	SUBQ $32, CX
	DECQ R12
	JZ   avx2_single_flush
	CMPQ CX, $32
	JAE  avx2_single_inner32

avx2_single_flush:
	VPSADBW Y15, Y8, Y8
	VPADDQ  Y8, Y0, Y0
	VPSADBW Y15, Y9, Y9
	VPADDQ  Y9, Y1, Y1
	VPSADBW Y15, Y10, Y10
	VPADDQ  Y10, Y2, Y2
	VPSADBW Y15, Y11, Y11
	VPADDQ  Y11, Y3, Y3
	CMPQ    CX, $32
	JAE     avx2_single_outer

	VPSLLQ       $1, Y1, Y1
	VPSLLQ       $2, Y2, Y2
	VPSLLQ       $3, Y3, Y3
	VPADDQ       Y1, Y0, Y0
	VPADDQ       Y3, Y2, Y2
	VPADDQ       Y2, Y0, Y0
	VEXTRACTI128 $1, Y0, X1
	VPADDQ       X1, X0, X0
	VPSRLDQ      $8, X0, X1
	VPADDQ       X1, X0, X0
	VMOVQ        X0, AX
	VZEROUPPER

avx2_single_tail8:
	CMPQ CX, $8
	JB   avx2_single_tail1

avx2_single_tail8_loop:
	MOVQ    (SI), BX
	MOVQ    BX, DX
	ANDQ    (R8), DX
	POPCNTQ DX, DX
	ADDQ    DX, AX

	MOVQ    BX, DX
	ANDQ    (R9), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*2), AX

	MOVQ    BX, DX
	ANDQ    (R10), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*4), AX

	MOVQ    BX, DX
	ANDQ    (R11), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*8), AX

	ADDQ $8, SI
	ADDQ $8, R8
	ADDQ $8, R9
	ADDQ $8, R10
	ADDQ $8, R11
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  avx2_single_tail8_loop

avx2_single_tail1:
	TESTQ CX, CX
	JZ    avx2_single_done

avx2_single_tail1_loop:
	MOVBQZX (SI), BX
	MOVBQZX (R8), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	ADDQ    DX, AX

	MOVBQZX (R9), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*2), AX

	MOVBQZX (R10), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*4), AX

	MOVBQZX (R11), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*8), AX

	INCQ SI
	INCQ R8
	INCQ R9
	INCQ R10
	INCQ R11
	DECQ CX
	JNZ  avx2_single_tail1_loop

avx2_single_done:
	MOVL AX, ret+48(FP)
	RET

// func brqScoreBatch4PlaneIndexedAMD64AVX512(dst *uint32, codes *byte, q1, q2, q4, q8 *byte, rowIDs *uint32, bytesPerCode int, rows int)
TEXT ·brqScoreBatch4PlaneIndexedAMD64AVX512(SB), NOSPLIT, $0-72
	MOVQ dst+0(FP), DI
	MOVQ rowIDs+48(FP), R12
	MOVQ bytesPerCode+56(FP), R15
	MOVQ rows+64(FP), R13

avx512_batch_row_loop:
	TESTQ R13, R13
	JZ    avx512_batch_done

	MOVL  (R12), AX
	ADDQ  $4, R12
	IMULQ R15, AX
	MOVQ  codes+8(FP), SI
	ADDQ  AX, SI

	// Prefetch next row's code bytes while scoring the current row.
	CMPQ       R13, $1
	JBE        avx512_batch_no_prefetch
	MOVL       (R12), DX
	IMULQ      R15, DX
	ADDQ       codes+8(FP), DX
	PREFETCHT0 (DX)

avx512_batch_no_prefetch:
	MOVQ q1+16(FP), R8
	MOVQ q2+24(FP), R9
	MOVQ q4+32(FP), R10
	MOVQ q8+40(FP), R11
	MOVQ R15, CX

	VPXORQ Z0, Z0, Z0
	VPXORQ Z1, Z1, Z1
	VPXORQ Z2, Z2, Z2
	VPXORQ Z3, Z3, Z3

avx512_batch_loop64:
	VMOVDQU64 (SI), Z4
	VPANDQ    (R8), Z4, Z5
	VPOPCNTQ  Z5, Z5
	VPADDQ    Z5, Z0, Z0

	VPANDQ    (R9), Z4, Z6
	VPOPCNTQ  Z6, Z6
	VPADDQ    Z6, Z1, Z1

	VPANDQ    (R10), Z4, Z7
	VPOPCNTQ  Z7, Z7
	VPADDQ    Z7, Z2, Z2

	VPANDQ    (R11), Z4, Z8
	VPOPCNTQ  Z8, Z8
	VPADDQ    Z8, Z3, Z3

	ADDQ $64, SI
	ADDQ $64, R8
	ADDQ $64, R9
	ADDQ $64, R10
	ADDQ $64, R11
	SUBQ $64, CX
	CMPQ CX, $64
	JAE  avx512_batch_loop64

	VPSLLQ        $1, Z1, Z1
	VPSLLQ        $2, Z2, Z2
	VPSLLQ        $3, Z3, Z3
	VPADDQ        Z1, Z0, Z0
	VPADDQ        Z3, Z2, Z2
	VPADDQ        Z2, Z0, Z0
	VEXTRACTI64X4 $1, Z0, Y1
	VPADDQ        Y1, Y0, Y0
	VEXTRACTI128  $1, Y0, X1
	VPADDQ        X1, X0, X0
	VPSRLDQ       $8, X0, X1
	VPADDQ        X1, X0, X0
	VMOVQ         X0, AX

	CMPQ CX, $8
	JB   avx512_batch_tail1

avx512_batch_tail8_loop:
	MOVQ    (SI), BX
	MOVQ    BX, DX
	ANDQ    (R8), DX
	POPCNTQ DX, DX
	ADDQ    DX, AX

	MOVQ    BX, DX
	ANDQ    (R9), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*2), AX

	MOVQ    BX, DX
	ANDQ    (R10), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*4), AX

	MOVQ    BX, DX
	ANDQ    (R11), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*8), AX

	ADDQ $8, SI
	ADDQ $8, R8
	ADDQ $8, R9
	ADDQ $8, R10
	ADDQ $8, R11
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  avx512_batch_tail8_loop

avx512_batch_tail1:
	TESTQ CX, CX
	JZ    avx512_batch_store

avx512_batch_tail1_loop:
	MOVBQZX (SI), BX
	MOVBQZX (R8), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	ADDQ    DX, AX

	MOVBQZX (R9), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*2), AX

	MOVBQZX (R10), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*4), AX

	MOVBQZX (R11), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*8), AX

	INCQ SI
	INCQ R8
	INCQ R9
	INCQ R10
	INCQ R11
	DECQ CX
	JNZ  avx512_batch_tail1_loop

avx512_batch_store:
	MOVL AX, (DI)
	ADDQ $4, DI
	DECQ R13
	JMP  avx512_batch_row_loop

avx512_batch_done:
	VZEROUPPER
	RET

// func brqScoreBatch4PlaneIndexedAMD64AVX2(dst *uint32, codes *byte, q1, q2, q4, q8 *byte, rowIDs *uint32, bytesPerCode int, rows int)
TEXT ·brqScoreBatch4PlaneIndexedAMD64AVX2(SB), NOSPLIT, $0-72
	MOVQ dst+0(FP), DI
	MOVQ rowIDs+48(FP), R12
	MOVQ bytesPerCode+56(FP), R15
	MOVQ rows+64(FP), R13

	VMOVDQU brqPopcntNibbleLUT<>(SB), Y13
	VMOVDQU brqLowNibbleMask<>(SB), Y14
	VPXOR   Y15, Y15, Y15

avx2_batch_row_loop:
	TESTQ R13, R13
	JZ    avx2_batch_done

	MOVL  (R12), AX
	ADDQ  $4, R12
	IMULQ R15, AX
	MOVQ  codes+8(FP), SI
	ADDQ  AX, SI

	// Prefetch next row's code bytes while scoring the current row.
	CMPQ       R13, $1
	JBE        avx2_batch_no_prefetch
	MOVL       (R12), DX
	IMULQ      R15, DX
	ADDQ       codes+8(FP), DX
	PREFETCHT0 (DX)

avx2_batch_no_prefetch:
	MOVQ q1+16(FP), R8
	MOVQ q2+24(FP), R9
	MOVQ q4+32(FP), R10
	MOVQ q8+40(FP), R11
	MOVQ R15, CX

	VPXOR Y0, Y0, Y0
	VPXOR Y1, Y1, Y1
	VPXOR Y2, Y2, Y2
	VPXOR Y3, Y3, Y3

avx2_batch_outer:
	VPXOR Y8, Y8, Y8
	VPXOR Y9, Y9, Y9
	VPXOR Y10, Y10, Y10
	VPXOR Y11, Y11, Y11
	MOVQ  $16, BX

avx2_batch_inner32:
	VMOVDQU (SI), Y4

	VPAND   (R8), Y4, Y7
	VPAND   Y14, Y7, Y5
	VPSRLW  $4, Y7, Y6
	VPAND   Y14, Y6, Y6
	VPSHUFB Y5, Y13, Y5
	VPSHUFB Y6, Y13, Y6
	VPADDB  Y6, Y5, Y5
	VPADDB  Y5, Y8, Y8

	VPAND   (R9), Y4, Y7
	VPAND   Y14, Y7, Y5
	VPSRLW  $4, Y7, Y6
	VPAND   Y14, Y6, Y6
	VPSHUFB Y5, Y13, Y5
	VPSHUFB Y6, Y13, Y6
	VPADDB  Y6, Y5, Y5
	VPADDB  Y5, Y9, Y9

	VPAND   (R10), Y4, Y7
	VPAND   Y14, Y7, Y5
	VPSRLW  $4, Y7, Y6
	VPAND   Y14, Y6, Y6
	VPSHUFB Y5, Y13, Y5
	VPSHUFB Y6, Y13, Y6
	VPADDB  Y6, Y5, Y5
	VPADDB  Y5, Y10, Y10

	VPAND   (R11), Y4, Y7
	VPAND   Y14, Y7, Y5
	VPSRLW  $4, Y7, Y6
	VPAND   Y14, Y6, Y6
	VPSHUFB Y5, Y13, Y5
	VPSHUFB Y6, Y13, Y6
	VPADDB  Y6, Y5, Y5
	VPADDB  Y5, Y11, Y11

	ADDQ $32, SI
	ADDQ $32, R8
	ADDQ $32, R9
	ADDQ $32, R10
	ADDQ $32, R11
	SUBQ $32, CX
	DECQ BX
	JZ   avx2_batch_flush
	CMPQ CX, $32
	JAE  avx2_batch_inner32

avx2_batch_flush:
	VPSADBW Y15, Y8, Y8
	VPADDQ  Y8, Y0, Y0
	VPSADBW Y15, Y9, Y9
	VPADDQ  Y9, Y1, Y1
	VPSADBW Y15, Y10, Y10
	VPADDQ  Y10, Y2, Y2
	VPSADBW Y15, Y11, Y11
	VPADDQ  Y11, Y3, Y3
	CMPQ    CX, $32
	JAE     avx2_batch_outer

	VPSLLQ       $1, Y1, Y1
	VPSLLQ       $2, Y2, Y2
	VPSLLQ       $3, Y3, Y3
	VPADDQ       Y1, Y0, Y0
	VPADDQ       Y3, Y2, Y2
	VPADDQ       Y2, Y0, Y0
	VEXTRACTI128 $1, Y0, X1
	VPADDQ       X1, X0, X0
	VPSRLDQ      $8, X0, X1
	VPADDQ       X1, X0, X0
	VMOVQ        X0, AX

	CMPQ CX, $8
	JB   avx2_batch_tail1

avx2_batch_tail8_loop:
	MOVQ    (SI), BX
	MOVQ    BX, DX
	ANDQ    (R8), DX
	POPCNTQ DX, DX
	ADDQ    DX, AX

	MOVQ    BX, DX
	ANDQ    (R9), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*2), AX

	MOVQ    BX, DX
	ANDQ    (R10), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*4), AX

	MOVQ    BX, DX
	ANDQ    (R11), DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*8), AX

	ADDQ $8, SI
	ADDQ $8, R8
	ADDQ $8, R9
	ADDQ $8, R10
	ADDQ $8, R11
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  avx2_batch_tail8_loop

avx2_batch_tail1:
	TESTQ CX, CX
	JZ    avx2_batch_store

avx2_batch_tail1_loop:
	MOVBQZX (SI), BX
	MOVBQZX (R8), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	ADDQ    DX, AX

	MOVBQZX (R9), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*2), AX

	MOVBQZX (R10), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*4), AX

	MOVBQZX (R11), DX
	ANDQ    BX, DX
	POPCNTQ DX, DX
	LEAQ    (AX)(DX*8), AX

	INCQ SI
	INCQ R8
	INCQ R9
	INCQ R10
	INCQ R11
	DECQ CX
	JNZ  avx2_batch_tail1_loop

avx2_batch_store:
	MOVL AX, (DI)
	ADDQ $4, DI
	DECQ R13
	JMP  avx2_batch_row_loop

avx2_batch_done:
	VZEROUPPER
	RET
