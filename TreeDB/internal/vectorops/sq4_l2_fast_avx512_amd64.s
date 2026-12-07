//go:build amd64 && !purego

#include "textflag.h"

// 16-byte 0x0F low-nibble mask for 16-wide FP32 AVX-512 asymmetric SQ4 L2 kernels.
DATA sq4L2FastAVX512LowNibbleMask<>+0(SB)/8, $0x0f0f0f0f0f0f0f0f
DATA sq4L2FastAVX512LowNibbleMask<>+8(SB)/8, $0x0f0f0f0f0f0f0f0f
GLOBL sq4L2FastAVX512LowNibbleMask<>(SB), (RODATA|NOPTR), $16

// func l2SquaredSQ4AsymmetricFloat32FastAVX512(code *byte, query *float32, n int, minVal, scale float32) float64
// Precondition: CPU has AVX512F+AVX512BW+AVX512VL+AVX2+FMA, n is a positive multiple of 8.
// Computes sum_{i=0}^{n-1} ((minVal + scale*float32(nibble[i])) - query[i])^2 in 16-wide FP32,
// preserving exact (min + scale*code) - query reconstruction order, and widening the final
// lanes to FP64 for horizontal reduction.
TEXT ·l2SquaredSQ4AsymmetricFloat32FastAVX512(SB), NOSPLIT, $0-40
	MOVQ         code+0(FP), SI
	MOVQ         query+8(FP), DI
	MOVQ         n+16(FP), CX
	VBROADCASTSS minVal+24(FP), Z15
	VBROADCASTSS scale+28(FP), Z13

	VMOVDQU sq4L2FastAVX512LowNibbleMask<>(SB), X14
	VXORPS  Z0, Z0, Z0
	VXORPS  Z1, Z1, Z1
	VXORPS  Z2, Z2, Z2
	VXORPS  Z3, Z3, Z3

	CMPQ CX, $64
	JL   l2_sq4_asym_fast_avx512_tail16

l2_sq4_asym_fast_avx512_loop64:
	// First 32 nibbles (16 packed bytes) -> X4 (dims 0..15) and X5 (dims 16..31) in [0..15].
	VMOVDQU    0(SI), X4
	VPAND      X14, X4, X6
	VPSRLW     $4, X4, X7
	VPAND      X14, X7, X7
	VPUNPCKLBW X7, X6, X4
	VPUNPCKHBW X7, X6, X5

	// Dims 0..15
	VPMOVZXBD   X4, Z6
	VCVTDQ2PS   Z6, Z6
	VFMADD213PS Z15, Z13, Z6
	VSUBPS      0(DI), Z6, Z6
	VFMADD231PS Z6, Z6, Z0

	// Dims 16..31
	VPMOVZXBD   X5, Z7
	VCVTDQ2PS   Z7, Z7
	VFMADD213PS Z15, Z13, Z7
	VSUBPS      64(DI), Z7, Z7
	VFMADD231PS Z7, Z7, Z1

	// Next 32 nibbles (16 packed bytes) -> X4 (dims 32..47) and X5 (dims 48..63) in [0..15].
	VMOVDQU    16(SI), X4
	VPAND      X14, X4, X6
	VPSRLW     $4, X4, X7
	VPAND      X14, X7, X7
	VPUNPCKLBW X7, X6, X4
	VPUNPCKHBW X7, X6, X5

	// Dims 32..47
	VPMOVZXBD   X4, Z8
	VCVTDQ2PS   Z8, Z8
	VFMADD213PS Z15, Z13, Z8
	VSUBPS      128(DI), Z8, Z8
	VFMADD231PS Z8, Z8, Z2

	// Dims 48..63
	VPMOVZXBD   X5, Z9
	VCVTDQ2PS   Z9, Z9
	VFMADD213PS Z15, Z13, Z9
	VSUBPS      192(DI), Z9, Z9
	VFMADD231PS Z9, Z9, Z3

	ADDQ $32, SI
	ADDQ $256, DI
	SUBQ $64, CX
	CMPQ CX, $64
	JGE  l2_sq4_asym_fast_avx512_loop64

l2_sq4_asym_fast_avx512_tail16:
	CMPQ CX, $16
	JL   l2_sq4_asym_fast_avx512_collapse

	VMOVQ       (SI), X4
	VPSRLW      $4, X4, X5
	VPUNPCKLBW  X5, X4, X4
	VPAND       X14, X4, X4
	VPMOVZXBD   X4, Z6
	VCVTDQ2PS   Z6, Z6
	VFMADD213PS Z15, Z13, Z6
	VSUBPS      0(DI), Z6, Z6
	VFMADD231PS Z6, Z6, Z0

	ADDQ $8, SI
	ADDQ $64, DI
	SUBQ $16, CX
	JMP  l2_sq4_asym_fast_avx512_tail16

l2_sq4_asym_fast_avx512_collapse:
	// Collapse Z0..Z3 into Y0 before optional 8-dim YMM tail so upper ZMM halves are preserved.
	VADDPS       Z1, Z0, Z0
	VADDPS       Z3, Z2, Z2
	VADDPS       Z2, Z0, Z0
	VEXTRACTF64X4 $1, Z0, Y1
	VADDPS       Y1, Y0, Y0

	CMPQ CX, $8
	JL   l2_sq4_asym_fast_avx512_reduce

	VMOVD       (SI), X4
	VPSRLW      $4, X4, X5
	VPUNPCKLBW  X5, X4, X4
	VPAND       X14, X4, X4
	VPMOVZXBD   X4, Y6
	VCVTDQ2PS   Y6, Y6
	VFMADD213PS Y15, Y13, Y6
	VSUBPS      0(DI), Y6, Y6
	VFMADD231PS Y6, Y6, Y0

l2_sq4_asym_fast_avx512_reduce:
	// Widen 8 float32 lanes in Y0 to float64 for horizontal reduction.
	VCVTPS2PD    X0, Y1
	VEXTRACTF128 $1, Y0, X0
	VCVTPS2PD    X0, Y0
	VADDPD       Y1, Y0, Y0
	VEXTRACTF128 $1, Y0, X1
	VADDPD       X1, X0, X0
	VUNPCKHPD    X0, X0, X1
	VADDSD       X1, X0, X0
	VMOVSD       X0, ret+32(FP)
	VZEROUPPER
	RET

// func l2SquaredSQ4AsymmetricFloat32Batch4FastAVX512(c0, c1, c2, c3 *byte, m0, m1, m2, m3, s0, s1, s2, s3 float32, query *float32, n int, out *float64)
// Precondition: CPU has AVX512F+AVX512BW+AVX512VL+AVX2+FMA, n is a positive multiple of 8.
// Uses Z16..Z19 for m0..m3 and Z4..Z7 for s0..s3 so all 8 row parameters stay in registers
// throughout the loop (zero per-iteration broadcasts), and Z20..Z23 as secondary accumulators.
TEXT ·l2SquaredSQ4AsymmetricFloat32Batch4FastAVX512(SB), NOSPLIT, $0-88
	MOVQ         c0+0(FP), R8
	MOVQ         c1+8(FP), R9
	MOVQ         c2+16(FP), R10
	MOVQ         c3+24(FP), R11
	VBROADCASTSS m0+32(FP), Z16
	VBROADCASTSS m1+36(FP), Z17
	VBROADCASTSS m2+40(FP), Z18
	VBROADCASTSS m3+44(FP), Z19
	VBROADCASTSS s0+48(FP), Z4
	VBROADCASTSS s1+52(FP), Z5
	VBROADCASTSS s2+56(FP), Z6
	VBROADCASTSS s3+60(FP), Z7
	MOVQ         query+64(FP), DI
	MOVQ         n+72(FP), CX
	MOVQ         out+80(FP), DX

	VMOVDQU sq4L2FastAVX512LowNibbleMask<>(SB), X14
	VXORPS  Z0, Z0, Z0
	VXORPS  Z1, Z1, Z1
	VXORPS  Z2, Z2, Z2
	VXORPS  Z3, Z3, Z3
	VXORPS  Z20, Z20, Z20
	VXORPS  Z21, Z21, Z21
	VXORPS  Z22, Z22, Z22
	VXORPS  Z23, Z23, Z23

	CMPQ CX, $32
	JL   l2_sq4_asym_b4_fast_avx512_tail16

l2_sq4_asym_b4_fast_avx512_loop32:
	// Load 32 shared float32 query values once for all 4 rows.
	VMOVUPS 0(DI), Z8
	VMOVUPS 64(DI), Z9

	// Row 0 (32 dims = 16 packed bytes)
	VMOVDQU     (R8), X10
	VPAND       X14, X10, X11
	VPSRLW      $4, X10, X12
	VPAND       X14, X12, X12
	VPUNPCKLBW  X12, X11, X10
	VPUNPCKHBW  X12, X11, X11
	VPMOVZXBD   X10, Z12
	VPMOVZXBD   X11, Z13
	VCVTDQ2PS   Z12, Z12
	VCVTDQ2PS   Z13, Z13
	VFMADD213PS Z16, Z4, Z12
	VFMADD213PS Z16, Z4, Z13
	VSUBPS      Z8, Z12, Z12
	VSUBPS      Z9, Z13, Z13
	VFMADD231PS Z12, Z12, Z0
	VFMADD231PS Z13, Z13, Z20

	// Row 1
	VMOVDQU     (R9), X10
	VPAND       X14, X10, X11
	VPSRLW      $4, X10, X12
	VPAND       X14, X12, X12
	VPUNPCKLBW  X12, X11, X10
	VPUNPCKHBW  X12, X11, X11
	VPMOVZXBD   X10, Z12
	VPMOVZXBD   X11, Z13
	VCVTDQ2PS   Z12, Z12
	VCVTDQ2PS   Z13, Z13
	VFMADD213PS Z17, Z5, Z12
	VFMADD213PS Z17, Z5, Z13
	VSUBPS      Z8, Z12, Z12
	VSUBPS      Z9, Z13, Z13
	VFMADD231PS Z12, Z12, Z1
	VFMADD231PS Z13, Z13, Z21

	// Row 2
	VMOVDQU     (R10), X10
	VPAND       X14, X10, X11
	VPSRLW      $4, X10, X12
	VPAND       X14, X12, X12
	VPUNPCKLBW  X12, X11, X10
	VPUNPCKHBW  X12, X11, X11
	VPMOVZXBD   X10, Z12
	VPMOVZXBD   X11, Z13
	VCVTDQ2PS   Z12, Z12
	VCVTDQ2PS   Z13, Z13
	VFMADD213PS Z18, Z6, Z12
	VFMADD213PS Z18, Z6, Z13
	VSUBPS      Z8, Z12, Z12
	VSUBPS      Z9, Z13, Z13
	VFMADD231PS Z12, Z12, Z2
	VFMADD231PS Z13, Z13, Z22

	// Row 3
	VMOVDQU     (R11), X10
	VPAND       X14, X10, X11
	VPSRLW      $4, X10, X12
	VPAND       X14, X12, X12
	VPUNPCKLBW  X12, X11, X10
	VPUNPCKHBW  X12, X11, X11
	VPMOVZXBD   X10, Z12
	VPMOVZXBD   X11, Z13
	VCVTDQ2PS   Z12, Z12
	VCVTDQ2PS   Z13, Z13
	VFMADD213PS Z19, Z7, Z12
	VFMADD213PS Z19, Z7, Z13
	VSUBPS      Z8, Z12, Z12
	VSUBPS      Z9, Z13, Z13
	VFMADD231PS Z12, Z12, Z3
	VFMADD231PS Z13, Z13, Z23

	ADDQ $16, R8
	ADDQ $16, R9
	ADDQ $16, R10
	ADDQ $16, R11
	ADDQ $128, DI
	SUBQ $32, CX
	CMPQ CX, $32
	JGE  l2_sq4_asym_b4_fast_avx512_loop32

l2_sq4_asym_b4_fast_avx512_tail16:
	CMPQ CX, $16
	JL   l2_sq4_asym_b4_fast_avx512_collapse

	VMOVUPS 0(DI), Z8

	// Row 0
	VMOVQ       (R8), X10
	VPSRLW      $4, X10, X11
	VPUNPCKLBW  X11, X10, X10
	VPAND       X14, X10, X10
	VPMOVZXBD   X10, Z12
	VCVTDQ2PS   Z12, Z12
	VFMADD213PS Z16, Z4, Z12
	VSUBPS      Z8, Z12, Z12
	VFMADD231PS Z12, Z12, Z0

	// Row 1
	VMOVQ       (R9), X10
	VPSRLW      $4, X10, X11
	VPUNPCKLBW  X11, X10, X10
	VPAND       X14, X10, X10
	VPMOVZXBD   X10, Z12
	VCVTDQ2PS   Z12, Z12
	VFMADD213PS Z17, Z5, Z12
	VSUBPS      Z8, Z12, Z12
	VFMADD231PS Z12, Z12, Z1

	// Row 2
	VMOVQ       (R10), X10
	VPSRLW      $4, X10, X11
	VPUNPCKLBW  X11, X10, X10
	VPAND       X14, X10, X10
	VPMOVZXBD   X10, Z12
	VCVTDQ2PS   Z12, Z12
	VFMADD213PS Z18, Z6, Z12
	VSUBPS      Z8, Z12, Z12
	VFMADD231PS Z12, Z12, Z2

	// Row 3
	VMOVQ       (R11), X10
	VPSRLW      $4, X10, X11
	VPUNPCKLBW  X11, X10, X10
	VPAND       X14, X10, X10
	VPMOVZXBD   X10, Z12
	VCVTDQ2PS   Z12, Z12
	VFMADD213PS Z19, Z7, Z12
	VSUBPS      Z8, Z12, Z12
	VFMADD231PS Z12, Z12, Z3

	ADDQ $8, R8
	ADDQ $8, R9
	ADDQ $8, R10
	ADDQ $8, R11
	ADDQ $64, DI
	SUBQ $16, CX

l2_sq4_asym_b4_fast_avx512_collapse:
	VADDPS        Z20, Z0, Z0
	VADDPS        Z21, Z1, Z1
	VADDPS        Z22, Z2, Z2
	VADDPS        Z23, Z3, Z3
	VEXTRACTF64X4 $1, Z0, Y10
	VEXTRACTF64X4 $1, Z1, Y11
	VEXTRACTF64X4 $1, Z2, Y12
	VEXTRACTF64X4 $1, Z3, Y13
	VADDPS        Y10, Y0, Y0
	VADDPS        Y11, Y1, Y1
	VADDPS        Y12, Y2, Y2
	VADDPS        Y13, Y3, Y3

	CMPQ CX, $8
	JL   l2_sq4_asym_b4_fast_avx512_reduce

	VMOVUPS 0(DI), Y8

	// Row 0
	VMOVD       (R8), X10
	VPSRLW      $4, X10, X11
	VPUNPCKLBW  X11, X10, X10
	VPAND       X14, X10, X10
	VPMOVZXBD   X10, Y10
	VCVTDQ2PS   Y10, Y10
	VFMADD213PS Y16, Y4, Y10
	VSUBPS      Y8, Y10, Y10
	VFMADD231PS Y10, Y10, Y0

	// Row 1
	VMOVD       (R9), X10
	VPSRLW      $4, X10, X11
	VPUNPCKLBW  X11, X10, X10
	VPAND       X14, X10, X10
	VPMOVZXBD   X10, Y10
	VCVTDQ2PS   Y10, Y10
	VFMADD213PS Y17, Y5, Y10
	VSUBPS      Y8, Y10, Y10
	VFMADD231PS Y10, Y10, Y1

	// Row 2
	VMOVD       (R10), X10
	VPSRLW      $4, X10, X11
	VPUNPCKLBW  X11, X10, X10
	VPAND       X14, X10, X10
	VPMOVZXBD   X10, Y10
	VCVTDQ2PS   Y10, Y10
	VFMADD213PS Y18, Y6, Y10
	VSUBPS      Y8, Y10, Y10
	VFMADD231PS Y10, Y10, Y2

	// Row 3
	VMOVD       (R11), X10
	VPSRLW      $4, X10, X11
	VPUNPCKLBW  X11, X10, X10
	VPAND       X14, X10, X10
	VPMOVZXBD   X10, Y10
	VCVTDQ2PS   Y10, Y10
	VFMADD213PS Y19, Y7, Y10
	VSUBPS      Y8, Y10, Y10
	VFMADD231PS Y10, Y10, Y3

l2_sq4_asym_b4_fast_avx512_reduce:
	// Reduce Y0 (8x float32) -> out[0] (float64)
	VCVTPS2PD    X0, Y4
	VEXTRACTF128 $1, Y0, X0
	VCVTPS2PD    X0, Y0
	VADDPD       Y4, Y0, Y0
	VEXTRACTF128 $1, Y0, X4
	VADDPD       X4, X0, X0
	VUNPCKHPD    X0, X0, X4
	VADDSD       X4, X0, X0
	VMOVSD       X0, 0(DX)

	// Reduce Y1 -> out[1]
	VCVTPS2PD    X1, Y4
	VEXTRACTF128 $1, Y1, X1
	VCVTPS2PD    X1, Y1
	VADDPD       Y4, Y1, Y1
	VEXTRACTF128 $1, Y1, X4
	VADDPD       X4, X1, X1
	VUNPCKHPD    X1, X1, X4
	VADDSD       X4, X1, X1
	VMOVSD       X1, 8(DX)

	// Reduce Y2 -> out[2]
	VCVTPS2PD    X2, Y4
	VEXTRACTF128 $1, Y2, X2
	VCVTPS2PD    X2, Y2
	VADDPD       Y4, Y2, Y2
	VEXTRACTF128 $1, Y2, X4
	VADDPD       X4, X2, X2
	VUNPCKHPD    X2, X2, X4
	VADDSD       X4, X2, X2
	VMOVSD       X2, 16(DX)

	// Reduce Y3 -> out[3]
	VCVTPS2PD    X3, Y4
	VEXTRACTF128 $1, Y3, X3
	VCVTPS2PD    X3, Y3
	VADDPD       Y4, Y3, Y3
	VEXTRACTF128 $1, Y3, X4
	VADDPD       X4, X3, X3
	VUNPCKHPD    X3, X3, X4
	VADDSD       X4, X3, X3
	VMOVSD       X3, 24(DX)

	VZEROUPPER
	RET
