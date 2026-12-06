//go:build amd64 && !purego && !noasm

#include "textflag.h"

// func prefixSumInt64Order1AVX2(data *int64, n int)
TEXT ·prefixSumInt64Order1AVX2(SB), NOSPLIT, $0-16
	MOVQ data+0(FP), DI
	MOVQ n+8(FP), CX

	VPXOR Y3, Y3, Y3 // Y3 = zero
	VPXOR Y2, Y2, Y2 // Y2 = running carry [c, c, c, c]

	MOVQ CX, DX
	SHRQ $2, DX // DX = n / 4
	JZ psum1_tail

psum1_loop:
	VMOVDQU (DI), Y0          // [a0, a1, a2, a3]
	VPSLLDQ $8, Y0, Y1        // [0, a0, 0, a2]
	VPADDQ Y1, Y0, Y0         // [a0, a0+a1, a2, a2+a3]
	VPERMQ $0x55, Y0, Y1      // [a0+a1, a0+a1, a0+a1, a0+a1]
	VPBLENDD $0xF0, Y1, Y3, Y1 // [0, 0, a0+a1, a0+a1]
	VPADDQ Y1, Y0, Y0         // [a0, a0+a1, a0+a1+a2, a0+a1+a2+a3]
	VPADDQ Y2, Y0, Y0         // + carry
	VMOVDQU Y0, (DI)
	VPERMQ $0xFF, Y0, Y2      // broadcast lane 3 as new carry
	ADDQ $32, DI
	DECQ DX
	JNZ psum1_loop

psum1_tail:
	ANDQ $3, CX
	JZ psum1_done
	VMOVQ X2, AX

psum1_tail_loop:
	ADDQ (DI), AX
	MOVQ AX, (DI)
	ADDQ $8, DI
	DECQ CX
	JNZ psum1_tail_loop

psum1_done:
	VZEROUPPER
	RET

// func prefixSumInt64Order2AVX2(data *int64, n int)
// Reverses double-delta encoding in-place on data[0..n-1] (n >= 5).
// data[0] = v0 (unchanged); data[1:] holds [d1, dd2, dd3, ...].
TEXT ·prefixSumInt64Order2AVX2(SB), NOSPLIT, $0-16
	MOVQ data+0(FP), DI
	MOVQ n+8(FP), CX

	VPXOR Y3, Y3, Y3          // Y3 = zero
	VPXOR Y4, Y4, Y4          // Y4 = carryD [0, 0, 0, 0]
	VPBROADCASTQ (DI), Y5     // Y5 = carryV [v0, v0, v0, v0]

	ADDQ $8, DI               // point to data[1]
	DECQ CX                   // remaining = n - 1
	MOVQ CX, DX
	SHRQ $2, DX               // DX = (n - 1) / 4
	JZ psum2_tail

psum2_loop:
	// First prefix sum: dd -> d
	VMOVDQU (DI), Y0
	VPSLLDQ $8, Y0, Y1
	VPADDQ Y1, Y0, Y0
	VPERMQ $0x55, Y0, Y1
	VPBLENDD $0xF0, Y1, Y3, Y1
	VPADDQ Y1, Y0, Y0
	VPADDQ Y4, Y0, Y0         // Y0 = [d0, d1, d2, d3]
	VPERMQ $0xFF, Y0, Y4      // carryD = [d3, d3, d3, d3]

	// Second prefix sum: d -> v
	VPSLLDQ $8, Y0, Y1
	VPADDQ Y1, Y0, Y0
	VPERMQ $0x55, Y0, Y1
	VPBLENDD $0xF0, Y1, Y3, Y1
	VPADDQ Y1, Y0, Y0
	VPADDQ Y5, Y0, Y0         // Y0 = [v0', v1', v2', v3']
	VMOVDQU Y0, (DI)
	VPERMQ $0xFF, Y0, Y5      // carryV = [v3', v3', v3', v3']

	ADDQ $32, DI
	DECQ DX
	JNZ psum2_loop

psum2_tail:
	ANDQ $3, CX
	JZ psum2_done
	VMOVQ X4, AX              // d
	VMOVQ X5, BX              // v

psum2_tail_loop:
	ADDQ (DI), AX
	ADDQ AX, BX
	MOVQ BX, (DI)
	ADDQ $8, DI
	DECQ CX
	JNZ psum2_tail_loop

psum2_done:
	VZEROUPPER
	RET

// func diffInt64Order1AVX2(dst, src *int64, n int)
// Computes dst[0]=src[0], dst[i]=src[i]-src[i-1] for i=1..n-1 (n >= 5).
TEXT ·diffInt64Order1AVX2(SB), NOSPLIT, $0-24
	MOVQ dst+0(FP), DI
	MOVQ src+8(FP), SI
	MOVQ n+16(FP), CX

	MOVQ (SI), AX
	MOVQ AX, (DI)
	ADDQ $8, SI
	ADDQ $8, DI
	DECQ CX                   // remaining = n - 1

	MOVQ CX, DX
	SHRQ $2, DX
	JZ diff1_tail

diff1_loop:
	VMOVDQU (SI), Y0          // src[i..i+3]
	VMOVDQU -8(SI), Y1        // src[i-1..i+2]
	VPSUBQ Y1, Y0, Y0         // Y0 = Y0 - Y1
	VMOVDQU Y0, (DI)
	ADDQ $32, SI
	ADDQ $32, DI
	DECQ DX
	JNZ diff1_loop

diff1_tail:
	ANDQ $3, CX
	JZ diff1_done

diff1_tail_loop:
	MOVQ (SI), AX
	SUBQ -8(SI), AX
	MOVQ AX, (DI)
	ADDQ $8, SI
	ADDQ $8, DI
	DECQ CX
	JNZ diff1_tail_loop

diff1_done:
	VZEROUPPER
	RET

// func diffInt64Order2AVX2(dst, src *int64, n int)
// Computes dst[0]=src[0], dst[1]=src[1]-src[0],
// dst[i]=(src[i]-src[i-1])-(src[i-1]-src[i-2]) for i=2..n-1 (n >= 6).
TEXT ·diffInt64Order2AVX2(SB), NOSPLIT, $0-24
	MOVQ dst+0(FP), DI
	MOVQ src+8(FP), SI
	MOVQ n+16(FP), CX

	MOVQ (SI), AX
	MOVQ AX, (DI)
	MOVQ 8(SI), BX
	SUBQ AX, BX
	MOVQ BX, 8(DI)

	ADDQ $16, SI
	ADDQ $16, DI
	SUBQ $2, CX               // remaining = n - 2

	MOVQ CX, DX
	SHRQ $2, DX
	JZ diff2_tail

diff2_loop:
	VMOVDQU (SI), Y0          // src[i..i+3]
	VMOVDQU -8(SI), Y1        // src[i-1..i+2]
	VMOVDQU -16(SI), Y2       // src[i-2..i+1]
	VPSUBQ Y1, Y0, Y0         // d[i..i+3]
	VPSUBQ Y2, Y1, Y1         // d[i-1..i+2]
	VPSUBQ Y1, Y0, Y0         // dd[i..i+3]
	VMOVDQU Y0, (DI)
	ADDQ $32, SI
	ADDQ $32, DI
	DECQ DX
	JNZ diff2_loop

diff2_tail:
	ANDQ $3, CX
	JZ diff2_done

diff2_tail_loop:
	MOVQ (SI), AX
	MOVQ -8(SI), BX
	MOVQ -16(SI), R8
	SUBQ BX, AX               // d_i = src[i] - src[i-1]
	SUBQ R8, BX               // d_{i-1} = src[i-1] - src[i-2]
	SUBQ BX, AX               // dd_i = d_i - d_{i-1}
	MOVQ AX, (DI)
	ADDQ $8, SI
	ADDQ $8, DI
	DECQ CX
	JNZ diff2_tail_loop

diff2_done:
	VZEROUPPER
	RET
