//go:build amd64 && !purego

#include "textflag.h"

// The per-row arithmetic below mirrors github.com/tphakala/simd/f32 v1.0.22.
// Only row lookup and dispatch move outside the row loop; accumulator and
// reduction order stay identical to DotFloat32 on the selected ISA.

// func dotFloat32IndexedAMD64AVX512Kernel(dst []float32, base []float32, query []float32, rowIDs []uint32, dims, rows int)
TEXT ·dotFloat32IndexedAMD64AVX512Kernel(SB), NOSPLIT, $0-112
	MOVQ dst_base+0(FP), R8
	MOVQ base_base+24(FP), R9
	MOVQ query_base+48(FP), R10
	MOVQ rowIDs_base+72(FP), R11
	MOVQ dims+96(FP), R12
	MOVQ rows+104(FP), R13

indexed_f32_avx512_row:
	TESTQ R13, R13
	JZ indexed_f32_avx512_done
	MOVL (R11), AX
	ADDQ $4, R11
	IMULQ R12, AX
	LEAQ (R9)(AX*4), SI
	MOVQ R10, DI
	MOVQ R12, CX

	VXORPS Z0, Z0, Z0
	VXORPS Z3, Z3, Z3
	VXORPS Z4, Z4, Z4
	VXORPS Z5, Z5, Z5

	MOVQ CX, AX
	SHRQ $6, AX
	JZ indexed_f32_avx512_loop16_check

indexed_f32_avx512_loop64:
	VMOVUPS (SI), Z1
	VMOVUPS (DI), Z2
	VFMADD231PS Z1, Z2, Z0
	VMOVUPS 64(SI), Z1
	VMOVUPS 64(DI), Z2
	VFMADD231PS Z1, Z2, Z3
	VMOVUPS 128(SI), Z1
	VMOVUPS 128(DI), Z2
	VFMADD231PS Z1, Z2, Z4
	VMOVUPS 192(SI), Z1
	VMOVUPS 192(DI), Z2
	VFMADD231PS Z1, Z2, Z5
	ADDQ $256, SI
	ADDQ $256, DI
	DECQ AX
	JNZ indexed_f32_avx512_loop64

	VADDPS Z3, Z0, Z0
	VADDPS Z4, Z0, Z0
	VADDPS Z5, Z0, Z0

indexed_f32_avx512_loop16_check:
	ANDQ $63, CX
	MOVQ CX, AX
	SHRQ $4, AX
	JZ indexed_f32_avx512_reduce

indexed_f32_avx512_loop16:
	VMOVUPS (SI), Z1
	VMOVUPS (DI), Z2
	VFMADD231PS Z1, Z2, Z0
	ADDQ $64, SI
	ADDQ $64, DI
	DECQ AX
	JNZ indexed_f32_avx512_loop16

indexed_f32_avx512_reduce:
	VEXTRACTF32X8 $1, Z0, Y1
	VADDPS Y1, Y0, Y0
	VEXTRACTF128 $1, Y0, X1
	VADDPS X1, X0, X0
	VHADDPS X0, X0, X0
	VHADDPS X0, X0, X0

	ANDQ $15, CX
	JZ indexed_f32_avx512_store

indexed_f32_avx512_scalar:
	VMOVSS (SI), X1
	VMOVSS (DI), X2
	VFMADD231SS X1, X2, X0
	ADDQ $4, SI
	ADDQ $4, DI
	DECQ CX
	JNZ indexed_f32_avx512_scalar

indexed_f32_avx512_store:
	VMOVSS X0, (R8)
	ADDQ $4, R8
	DECQ R13
	JMP indexed_f32_avx512_row

indexed_f32_avx512_done:
	VZEROUPPER
	RET

// func dotFloat32IndexedAMD64AVXFMAKernel(dst []float32, base []float32, query []float32, rowIDs []uint32, dims, rows int)
TEXT ·dotFloat32IndexedAMD64AVXFMAKernel(SB), NOSPLIT, $0-112
	MOVQ dst_base+0(FP), R8
	MOVQ base_base+24(FP), R9
	MOVQ query_base+48(FP), R10
	MOVQ rowIDs_base+72(FP), R11
	MOVQ dims+96(FP), R12
	MOVQ rows+104(FP), R13

indexed_f32_avx_row:
	TESTQ R13, R13
	JZ indexed_f32_avx_done
	MOVL (R11), AX
	ADDQ $4, R11
	IMULQ R12, AX
	LEAQ (R9)(AX*4), SI
	MOVQ R10, DI
	MOVQ R12, CX

	VXORPS Y0, Y0, Y0
	VXORPS Y3, Y3, Y3
	VXORPS Y4, Y4, Y4
	VXORPS Y5, Y5, Y5

	MOVQ CX, AX
	SHRQ $5, AX
	JZ indexed_f32_avx_loop8_check

indexed_f32_avx_loop32:
	VMOVUPS (SI), Y1
	VMOVUPS (DI), Y2
	VFMADD231PS Y1, Y2, Y0
	VMOVUPS 32(SI), Y1
	VMOVUPS 32(DI), Y2
	VFMADD231PS Y1, Y2, Y3
	VMOVUPS 64(SI), Y1
	VMOVUPS 64(DI), Y2
	VFMADD231PS Y1, Y2, Y4
	VMOVUPS 96(SI), Y1
	VMOVUPS 96(DI), Y2
	VFMADD231PS Y1, Y2, Y5
	ADDQ $128, SI
	ADDQ $128, DI
	DECQ AX
	JNZ indexed_f32_avx_loop32

	VADDPS Y3, Y0, Y0
	VADDPS Y4, Y0, Y0
	VADDPS Y5, Y0, Y0

indexed_f32_avx_loop8_check:
	ANDQ $31, CX
	MOVQ CX, AX
	SHRQ $3, AX
	JZ indexed_f32_avx_reduce

indexed_f32_avx_loop8:
	VMOVUPS (SI), Y1
	VMOVUPS (DI), Y2
	VFMADD231PS Y1, Y2, Y0
	ADDQ $32, SI
	ADDQ $32, DI
	DECQ AX
	JNZ indexed_f32_avx_loop8

indexed_f32_avx_reduce:
	VEXTRACTF128 $1, Y0, X1
	VADDPS X1, X0, X0
	VHADDPS X0, X0, X0
	VHADDPS X0, X0, X0

	ANDQ $7, CX
	JZ indexed_f32_avx_store

indexed_f32_avx_scalar:
	VMOVSS (SI), X1
	VMOVSS (DI), X2
	VFMADD231SS X1, X2, X0
	ADDQ $4, SI
	ADDQ $4, DI
	DECQ CX
	JNZ indexed_f32_avx_scalar

indexed_f32_avx_store:
	VMOVSS X0, (R8)
	ADDQ $4, R8
	DECQ R13
	JMP indexed_f32_avx_row

indexed_f32_avx_done:
	VZEROUPPER
	RET

// func dotFloat32IndexedAMD64SSE2Kernel(dst []float32, base []float32, query []float32, rowIDs []uint32, dims, rows int)
TEXT ·dotFloat32IndexedAMD64SSE2Kernel(SB), NOSPLIT, $0-112
	MOVQ dst_base+0(FP), R8
	MOVQ base_base+24(FP), R9
	MOVQ query_base+48(FP), R10
	MOVQ rowIDs_base+72(FP), R11
	MOVQ dims+96(FP), R12
	MOVQ rows+104(FP), R13

indexed_f32_sse2_row:
	TESTQ R13, R13
	JZ indexed_f32_sse2_done
	MOVL (R11), AX
	ADDQ $4, R11
	IMULQ R12, AX
	LEAQ (R9)(AX*4), SI
	MOVQ R10, DI
	MOVQ R12, CX
	XORPS X0, X0

	MOVQ CX, AX
	SHRQ $2, AX
	JZ indexed_f32_sse2_reduce

indexed_f32_sse2_loop4:
	MOVUPS (SI), X1
	MOVUPS (DI), X2
	MULPS X2, X1
	ADDPS X1, X0
	ADDQ $16, SI
	ADDQ $16, DI
	DECQ AX
	JNZ indexed_f32_sse2_loop4

indexed_f32_sse2_reduce:
	MOVAPS X0, X1
	SHUFPS $0x0E, X1, X1
	ADDPS X1, X0
	MOVAPS X0, X1
	SHUFPS $0x01, X1, X1
	ADDSS X1, X0

	ANDQ $3, CX
	JZ indexed_f32_sse2_store

indexed_f32_sse2_scalar:
	MOVSS (SI), X1
	MOVSS (DI), X2
	MULSS X2, X1
	ADDSS X1, X0
	ADDQ $4, SI
	ADDQ $4, DI
	DECQ CX
	JNZ indexed_f32_sse2_scalar

indexed_f32_sse2_store:
	MOVSS X0, (R8)
	ADDQ $4, R8
	DECQ R13
	JMP indexed_f32_sse2_row

indexed_f32_sse2_done:
	RET

// 4-row unrolled strided FP32 dot product kernel (AVX-512).
// func dotFloat32StridedAMD64AVX512Kernel(dst []float32, base []float32, query []float32, rows, dims, stride int)
TEXT ·dotFloat32StridedAMD64AVX512Kernel(SB), NOSPLIT, $0-96
	MOVQ dst_base+0(FP), R8
	MOVQ base_base+24(FP), R9
	MOVQ query_base+48(FP), R10
	MOVQ rows+72(FP), R13
	MOVQ dims+80(FP), R12
	MOVQ stride+88(FP), R11
	SHLQ $2, R11

strided_f32_avx512_row4:
	CMPQ R13, $4
	JL strided_f32_avx512_row1
	MOVQ R9, SI
	LEAQ (SI)(R11*1), DI
	LEAQ (DI)(R11*1), R14
	LEAQ (R14)(R11*1), R15
	LEAQ (R15)(R11*1), R9
	MOVQ R10, BX
	MOVQ R12, CX

	VXORPS Z0, Z0, Z0
	VXORPS Z1, Z1, Z1
	VXORPS Z2, Z2, Z2
	VXORPS Z3, Z3, Z3

strided_f32_avx512_4row_loop32:
	CMPQ CX, $32
	JL strided_f32_avx512_4row_loop16
	VMOVUPS (BX), Z4
	VMOVUPS 64(BX), Z5

	VMOVUPS (SI), Z6
	VMOVUPS 64(SI), Z7
	VFMADD231PS Z6, Z4, Z0
	VFMADD231PS Z7, Z5, Z0

	VMOVUPS (DI), Z6
	VMOVUPS 64(DI), Z7
	VFMADD231PS Z6, Z4, Z1
	VFMADD231PS Z7, Z5, Z1

	VMOVUPS (R14), Z6
	VMOVUPS 64(R14), Z7
	VFMADD231PS Z6, Z4, Z2
	VFMADD231PS Z7, Z5, Z2

	VMOVUPS (R15), Z6
	VMOVUPS 64(R15), Z7
	VFMADD231PS Z6, Z4, Z3
	VFMADD231PS Z7, Z5, Z3

	ADDQ $128, BX
	ADDQ $128, SI
	ADDQ $128, DI
	ADDQ $128, R14
	ADDQ $128, R15
	SUBQ $32, CX
	JMP strided_f32_avx512_4row_loop32

strided_f32_avx512_4row_loop16:
	CMPQ CX, $16
	JL strided_f32_avx512_4row_reduce
	VMOVUPS (BX), Z4

	VMOVUPS (SI), Z6
	VFMADD231PS Z6, Z4, Z0

	VMOVUPS (DI), Z6
	VFMADD231PS Z6, Z4, Z1

	VMOVUPS (R14), Z6
	VFMADD231PS Z6, Z4, Z2

	VMOVUPS (R15), Z6
	VFMADD231PS Z6, Z4, Z3

	ADDQ $64, BX
	ADDQ $64, SI
	ADDQ $64, DI
	ADDQ $64, R14
	ADDQ $64, R15
	SUBQ $16, CX

strided_f32_avx512_4row_reduce:
	VEXTRACTF32X8 $1, Z0, Y6
	VADDPS Y6, Y0, Y0
	VEXTRACTF128 $1, Y0, X6
	VADDPS X6, X0, X0
	VHADDPS X0, X0, X0
	VHADDPS X0, X0, X0

	VEXTRACTF32X8 $1, Z1, Y6
	VADDPS Y6, Y1, Y1
	VEXTRACTF128 $1, Y1, X6
	VADDPS X6, X1, X1
	VHADDPS X1, X1, X1
	VHADDPS X1, X1, X1

	VEXTRACTF32X8 $1, Z2, Y6
	VADDPS Y6, Y2, Y2
	VEXTRACTF128 $1, Y2, X6
	VADDPS X6, X2, X2
	VHADDPS X2, X2, X2
	VHADDPS X2, X2, X2

	VEXTRACTF32X8 $1, Z3, Y6
	VADDPS Y6, Y3, Y3
	VEXTRACTF128 $1, Y3, X6
	VADDPS X6, X3, X3
	VHADDPS X3, X3, X3
	VHADDPS X3, X3, X3

	TESTQ CX, CX
	JZ strided_f32_avx512_4row_store

strided_f32_avx512_4row_scalar:
	VMOVSS (BX), X4
	VMOVSS (SI), X6
	VFMADD231SS X6, X4, X0
	VMOVSS (DI), X6
	VFMADD231SS X6, X4, X1
	VMOVSS (R14), X6
	VFMADD231SS X6, X4, X2
	VMOVSS (R15), X6
	VFMADD231SS X6, X4, X3
	ADDQ $4, BX
	ADDQ $4, SI
	ADDQ $4, DI
	ADDQ $4, R14
	ADDQ $4, R15
	DECQ CX
	JNZ strided_f32_avx512_4row_scalar

strided_f32_avx512_4row_store:
	VMOVSS X0, (R8)
	VMOVSS X1, 4(R8)
	VMOVSS X2, 8(R8)
	VMOVSS X3, 12(R8)
	ADDQ $16, R8
	SUBQ $4, R13
	JMP strided_f32_avx512_row4

strided_f32_avx512_row1:
	TESTQ R13, R13
	JZ strided_f32_avx512_done
	MOVQ R9, SI
	ADDQ R11, R9
	MOVQ R10, DI
	MOVQ R12, CX

	VXORPS Z0, Z0, Z0
	VXORPS Z3, Z3, Z3
	VXORPS Z4, Z4, Z4
	VXORPS Z5, Z5, Z5

	MOVQ CX, AX
	SHRQ $6, AX
	JZ strided_f32_avx512_1row_loop16_check

strided_f32_avx512_1row_loop64:
	VMOVUPS (SI), Z1
	VMOVUPS (DI), Z2
	VFMADD231PS Z1, Z2, Z0
	VMOVUPS 64(SI), Z1
	VMOVUPS 64(DI), Z2
	VFMADD231PS Z1, Z2, Z3
	VMOVUPS 128(SI), Z1
	VMOVUPS 128(DI), Z2
	VFMADD231PS Z1, Z2, Z4
	VMOVUPS 192(SI), Z1
	VMOVUPS 192(DI), Z2
	VFMADD231PS Z1, Z2, Z5
	ADDQ $256, SI
	ADDQ $256, DI
	DECQ AX
	JNZ strided_f32_avx512_1row_loop64

	VADDPS Z3, Z0, Z0
	VADDPS Z4, Z0, Z0
	VADDPS Z5, Z0, Z0

strided_f32_avx512_1row_loop16_check:
	ANDQ $63, CX
	MOVQ CX, AX
	SHRQ $4, AX
	JZ strided_f32_avx512_1row_reduce

strided_f32_avx512_1row_loop16:
	VMOVUPS (SI), Z1
	VMOVUPS (DI), Z2
	VFMADD231PS Z1, Z2, Z0
	ADDQ $64, SI
	ADDQ $64, DI
	DECQ AX
	JNZ strided_f32_avx512_1row_loop16

strided_f32_avx512_1row_reduce:
	VEXTRACTF32X8 $1, Z0, Y1
	VADDPS Y1, Y0, Y0
	VEXTRACTF128 $1, Y0, X1
	VADDPS X1, X0, X0
	VHADDPS X0, X0, X0
	VHADDPS X0, X0, X0

	ANDQ $15, CX
	JZ strided_f32_avx512_1row_store

strided_f32_avx512_1row_scalar:
	VMOVSS (SI), X1
	VMOVSS (DI), X2
	VFMADD231SS X1, X2, X0
	ADDQ $4, SI
	ADDQ $4, DI
	DECQ CX
	JNZ strided_f32_avx512_1row_scalar

strided_f32_avx512_1row_store:
	VMOVSS X0, (R8)
	ADDQ $4, R8
	DECQ R13
	JMP strided_f32_avx512_row1

strided_f32_avx512_done:
	VZEROUPPER
	RET

// 4-row unrolled strided FP32 dot product kernel (AVX+FMA).
// func dotFloat32StridedAMD64AVXFMAKernel(dst []float32, base []float32, query []float32, rows, dims, stride int)
TEXT ·dotFloat32StridedAMD64AVXFMAKernel(SB), NOSPLIT, $0-96
	MOVQ dst_base+0(FP), R8
	MOVQ base_base+24(FP), R9
	MOVQ query_base+48(FP), R10
	MOVQ rows+72(FP), R13
	MOVQ dims+80(FP), R12
	MOVQ stride+88(FP), R11
	SHLQ $2, R11

strided_f32_avx_row4:
	CMPQ R13, $4
	JL strided_f32_avx_row1
	MOVQ R9, SI
	LEAQ (SI)(R11*1), DI
	LEAQ (DI)(R11*1), R14
	LEAQ (R14)(R11*1), R15
	LEAQ (R15)(R11*1), R9
	MOVQ R10, BX
	MOVQ R12, CX

	VXORPS Y0, Y0, Y0
	VXORPS Y1, Y1, Y1
	VXORPS Y2, Y2, Y2
	VXORPS Y3, Y3, Y3

strided_f32_avx_4row_loop16:
	CMPQ CX, $16
	JL strided_f32_avx_4row_loop8
	VMOVUPS (BX), Y4
	VMOVUPS 32(BX), Y5

	VMOVUPS (SI), Y6
	VMOVUPS 32(SI), Y7
	VFMADD231PS Y6, Y4, Y0
	VFMADD231PS Y7, Y5, Y0

	VMOVUPS (DI), Y6
	VMOVUPS 32(DI), Y7
	VFMADD231PS Y6, Y4, Y1
	VFMADD231PS Y7, Y5, Y1

	VMOVUPS (R14), Y6
	VMOVUPS 32(R14), Y7
	VFMADD231PS Y6, Y4, Y2
	VFMADD231PS Y7, Y5, Y2

	VMOVUPS (R15), Y6
	VMOVUPS 32(R15), Y7
	VFMADD231PS Y6, Y4, Y3
	VFMADD231PS Y7, Y5, Y3

	ADDQ $64, BX
	ADDQ $64, SI
	ADDQ $64, DI
	ADDQ $64, R14
	ADDQ $64, R15
	SUBQ $16, CX
	JMP strided_f32_avx_4row_loop16

strided_f32_avx_4row_loop8:
	CMPQ CX, $8
	JL strided_f32_avx_4row_reduce
	VMOVUPS (BX), Y4

	VMOVUPS (SI), Y6
	VFMADD231PS Y6, Y4, Y0

	VMOVUPS (DI), Y6
	VFMADD231PS Y6, Y4, Y1

	VMOVUPS (R14), Y6
	VFMADD231PS Y6, Y4, Y2

	VMOVUPS (R15), Y6
	VFMADD231PS Y6, Y4, Y3

	ADDQ $32, BX
	ADDQ $32, SI
	ADDQ $32, DI
	ADDQ $32, R14
	ADDQ $32, R15
	SUBQ $8, CX

strided_f32_avx_4row_reduce:
	VEXTRACTF128 $1, Y0, X6
	VADDPS X6, X0, X0
	VHADDPS X0, X0, X0
	VHADDPS X0, X0, X0

	VEXTRACTF128 $1, Y1, X6
	VADDPS X6, X1, X1
	VHADDPS X1, X1, X1
	VHADDPS X1, X1, X1

	VEXTRACTF128 $1, Y2, X6
	VADDPS X6, X2, X2
	VHADDPS X2, X2, X2
	VHADDPS X2, X2, X2

	VEXTRACTF128 $1, Y3, X6
	VADDPS X6, X3, X3
	VHADDPS X3, X3, X3
	VHADDPS X3, X3, X3

	TESTQ CX, CX
	JZ strided_f32_avx_4row_store

strided_f32_avx_4row_scalar:
	VMOVSS (BX), X4
	VMOVSS (SI), X6
	VFMADD231SS X6, X4, X0
	VMOVSS (DI), X6
	VFMADD231SS X6, X4, X1
	VMOVSS (R14), X6
	VFMADD231SS X6, X4, X2
	VMOVSS (R15), X6
	VFMADD231SS X6, X4, X3
	ADDQ $4, BX
	ADDQ $4, SI
	ADDQ $4, DI
	ADDQ $4, R14
	ADDQ $4, R15
	DECQ CX
	JNZ strided_f32_avx_4row_scalar

strided_f32_avx_4row_store:
	VMOVSS X0, (R8)
	VMOVSS X1, 4(R8)
	VMOVSS X2, 8(R8)
	VMOVSS X3, 12(R8)
	ADDQ $16, R8
	SUBQ $4, R13
	JMP strided_f32_avx_row4

strided_f32_avx_row1:
	TESTQ R13, R13
	JZ strided_f32_avx_done
	MOVQ R9, SI
	ADDQ R11, R9
	MOVQ R10, DI
	MOVQ R12, CX

	VXORPS Y0, Y0, Y0
	VXORPS Y3, Y3, Y3
	VXORPS Y4, Y4, Y4
	VXORPS Y5, Y5, Y5

	MOVQ CX, AX
	SHRQ $5, AX
	JZ strided_f32_avx_1row_loop8_check

strided_f32_avx_1row_loop32:
	VMOVUPS (SI), Y1
	VMOVUPS (DI), Y2
	VFMADD231PS Y1, Y2, Y0
	VMOVUPS 32(SI), Y1
	VMOVUPS 32(DI), Y2
	VFMADD231PS Y1, Y2, Y3
	VMOVUPS 64(SI), Y1
	VMOVUPS 64(DI), Y2
	VFMADD231PS Y1, Y2, Y4
	VMOVUPS 96(SI), Y1
	VMOVUPS 96(DI), Y2
	VFMADD231PS Y1, Y2, Y5
	ADDQ $128, SI
	ADDQ $128, DI
	DECQ AX
	JNZ strided_f32_avx_1row_loop32

	VADDPS Y3, Y0, Y0
	VADDPS Y4, Y0, Y0
	VADDPS Y5, Y0, Y0

strided_f32_avx_1row_loop8_check:
	ANDQ $31, CX
	MOVQ CX, AX
	SHRQ $3, AX
	JZ strided_f32_avx_1row_reduce

strided_f32_avx_1row_loop8:
	VMOVUPS (SI), Y1
	VMOVUPS (DI), Y2
	VFMADD231PS Y1, Y2, Y0
	ADDQ $32, SI
	ADDQ $32, DI
	DECQ AX
	JNZ strided_f32_avx_1row_loop8

strided_f32_avx_1row_reduce:
	VEXTRACTF128 $1, Y0, X1
	VADDPS X1, X0, X0
	VHADDPS X0, X0, X0
	VHADDPS X0, X0, X0

	ANDQ $7, CX
	JZ strided_f32_avx_1row_store

strided_f32_avx_1row_scalar:
	VMOVSS (SI), X1
	VMOVSS (DI), X2
	VFMADD231SS X1, X2, X0
	ADDQ $4, SI
	ADDQ $4, DI
	DECQ CX
	JNZ strided_f32_avx_1row_scalar

strided_f32_avx_1row_store:
	VMOVSS X0, (R8)
	ADDQ $4, R8
	DECQ R13
	JMP strided_f32_avx_row1

strided_f32_avx_done:
	VZEROUPPER
	RET

// 4-row unrolled strided FP32 dot product kernel (SSE2).
// func dotFloat32StridedAMD64SSE2Kernel(dst []float32, base []float32, query []float32, rows, dims, stride int)
TEXT ·dotFloat32StridedAMD64SSE2Kernel(SB), NOSPLIT, $0-96
	MOVQ dst_base+0(FP), R8
	MOVQ base_base+24(FP), R9
	MOVQ query_base+48(FP), R10
	MOVQ rows+72(FP), R13
	MOVQ dims+80(FP), R12
	MOVQ stride+88(FP), R11
	SHLQ $2, R11

strided_f32_sse2_row4:
	CMPQ R13, $4
	JL strided_f32_sse2_row1
	MOVQ R9, SI
	LEAQ (SI)(R11*1), DI
	LEAQ (DI)(R11*1), R14
	LEAQ (R14)(R11*1), R15
	LEAQ (R15)(R11*1), R9
	MOVQ R10, BX
	MOVQ R12, CX

	XORPS X0, X0
	XORPS X1, X1
	XORPS X2, X2
	XORPS X3, X3

strided_f32_sse2_4row_loop4:
	CMPQ CX, $4
	JL strided_f32_sse2_4row_reduce
	MOVUPS (BX), X4

	MOVUPS (SI), X5
	MULPS X4, X5
	ADDPS X5, X0

	MOVUPS (DI), X5
	MULPS X4, X5
	ADDPS X5, X1

	MOVUPS (R14), X5
	MULPS X4, X5
	ADDPS X5, X2

	MOVUPS (R15), X5
	MULPS X4, X5
	ADDPS X5, X3

	ADDQ $16, BX
	ADDQ $16, SI
	ADDQ $16, DI
	ADDQ $16, R14
	ADDQ $16, R15
	SUBQ $4, CX
	JMP strided_f32_sse2_4row_loop4

strided_f32_sse2_4row_reduce:
	MOVAPS X0, X5
	SHUFPS $0x0E, X5, X5
	ADDPS X5, X0
	MOVAPS X0, X5
	SHUFPS $0x01, X5, X5
	ADDSS X5, X0

	MOVAPS X1, X5
	SHUFPS $0x0E, X5, X5
	ADDPS X5, X1
	MOVAPS X1, X5
	SHUFPS $0x01, X5, X5
	ADDSS X5, X1

	MOVAPS X2, X5
	SHUFPS $0x0E, X5, X5
	ADDPS X5, X2
	MOVAPS X2, X5
	SHUFPS $0x01, X5, X5
	ADDSS X5, X2

	MOVAPS X3, X5
	SHUFPS $0x0E, X5, X5
	ADDPS X5, X3
	MOVAPS X3, X5
	SHUFPS $0x01, X5, X5
	ADDSS X5, X3

	TESTQ CX, CX
	JZ strided_f32_sse2_4row_store

strided_f32_sse2_4row_scalar:
	MOVSS (BX), X4

	MOVSS (SI), X5
	MULSS X4, X5
	ADDSS X5, X0

	MOVSS (DI), X5
	MULSS X4, X5
	ADDSS X5, X1

	MOVSS (R14), X5
	MULSS X4, X5
	ADDSS X5, X2

	MOVSS (R15), X5
	MULSS X4, X5
	ADDSS X5, X3

	ADDQ $4, BX
	ADDQ $4, SI
	ADDQ $4, DI
	ADDQ $4, R14
	ADDQ $4, R15
	DECQ CX
	JNZ strided_f32_sse2_4row_scalar

strided_f32_sse2_4row_store:
	MOVSS X0, (R8)
	MOVSS X1, 4(R8)
	MOVSS X2, 8(R8)
	MOVSS X3, 12(R8)
	ADDQ $16, R8
	SUBQ $4, R13
	JMP strided_f32_sse2_row4

strided_f32_sse2_row1:
	TESTQ R13, R13
	JZ strided_f32_sse2_done
	MOVQ R9, SI
	ADDQ R11, R9
	MOVQ R10, DI
	MOVQ R12, CX
	XORPS X0, X0

	MOVQ CX, AX
	SHRQ $2, AX
	JZ strided_f32_sse2_1row_reduce

strided_f32_sse2_1row_loop4:
	MOVUPS (SI), X1
	MOVUPS (DI), X2
	MULPS X2, X1
	ADDPS X1, X0
	ADDQ $16, SI
	ADDQ $16, DI
	DECQ AX
	JNZ strided_f32_sse2_1row_loop4

strided_f32_sse2_1row_reduce:
	MOVAPS X0, X1
	SHUFPS $0x0E, X1, X1
	ADDPS X1, X0
	MOVAPS X0, X1
	SHUFPS $0x01, X1, X1
	ADDSS X1, X0

	ANDQ $3, CX
	JZ strided_f32_sse2_1row_store

strided_f32_sse2_1row_scalar:
	MOVSS (SI), X1
	MOVSS (DI), X2
	MULSS X2, X1
	ADDSS X1, X0
	ADDQ $4, SI
	ADDQ $4, DI
	DECQ CX
	JNZ strided_f32_sse2_1row_scalar

strided_f32_sse2_1row_store:
	MOVSS X0, (R8)
	ADDQ $4, R8
	DECQ R13
	JMP strided_f32_sse2_row1

strided_f32_sse2_done:
	RET
