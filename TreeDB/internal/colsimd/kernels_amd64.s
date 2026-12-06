//go:build amd64 && !purego && !noasm

#include "textflag.h"

// RODATA constants for sumSecondOfDaySquareLEAVX2 (all 32-byte aligned, PIE safe).
DATA ·sodHighMask<>(SB)/8, $0xFFF0000000000000
DATA ·sodHighMask<>+8(SB)/8, $0xFFF0000000000000
DATA ·sodHighMask<>+16(SB)/8, $0xFFF0000000000000
DATA ·sodHighMask<>+24(SB)/8, $0xFFF0000000000000
GLOBL ·sodHighMask<>(SB), RODATA|NOPTR, $32

DATA ·sodBias52<>(SB)/8, $0x4330000000000000
DATA ·sodBias52<>+8(SB)/8, $0x4330000000000000
DATA ·sodBias52<>+16(SB)/8, $0x4330000000000000
DATA ·sodBias52<>+24(SB)/8, $0x4330000000000000
GLOBL ·sodBias52<>(SB), RODATA|NOPTR, $32

// 1.0 / 1_000_000.0 = 0x3EB0C6F7A0B5ED8D
DATA ·sodInv1e6<>(SB)/8, $0x3EB0C6F7A0B5ED8D
DATA ·sodInv1e6<>+8(SB)/8, $0x3EB0C6F7A0B5ED8D
DATA ·sodInv1e6<>+16(SB)/8, $0x3EB0C6F7A0B5ED8D
DATA ·sodInv1e6<>+24(SB)/8, $0x3EB0C6F7A0B5ED8D
GLOBL ·sodInv1e6<>(SB), RODATA|NOPTR, $32

// 1.0 / 86_400.0 = 0x3EE845C8A0CE5129
DATA ·sodInv86400<>(SB)/8, $0x3EE845C8A0CE5129
DATA ·sodInv86400<>+8(SB)/8, $0x3EE845C8A0CE5129
DATA ·sodInv86400<>+16(SB)/8, $0x3EE845C8A0CE5129
DATA ·sodInv86400<>+24(SB)/8, $0x3EE845C8A0CE5129
GLOBL ·sodInv86400<>(SB), RODATA|NOPTR, $32

DATA ·sod1e6<>(SB)/8, $1000000
DATA ·sod1e6<>+8(SB)/8, $1000000
DATA ·sod1e6<>+16(SB)/8, $1000000
DATA ·sod1e6<>+24(SB)/8, $1000000
GLOBL ·sod1e6<>(SB), RODATA|NOPTR, $32

DATA ·sod999999<>(SB)/8, $999999
DATA ·sod999999<>+8(SB)/8, $999999
DATA ·sod999999<>+16(SB)/8, $999999
DATA ·sod999999<>+24(SB)/8, $999999
GLOBL ·sod999999<>(SB), RODATA|NOPTR, $32

DATA ·sod86400<>(SB)/8, $86400
DATA ·sod86400<>+8(SB)/8, $86400
DATA ·sod86400<>+16(SB)/8, $86400
DATA ·sod86400<>+24(SB)/8, $86400
GLOBL ·sod86400<>(SB), RODATA|NOPTR, $32

DATA ·sod86399<>(SB)/8, $86399
DATA ·sod86399<>+8(SB)/8, $86399
DATA ·sod86399<>+16(SB)/8, $86399
DATA ·sod86399<>+24(SB)/8, $86399
GLOBL ·sod86399<>(SB), RODATA|NOPTR, $32

DATA ·ones64<>(SB)/8, $1
DATA ·ones64<>+8(SB)/8, $1
DATA ·ones64<>+16(SB)/8, $1
DATA ·ones64<>+24(SB)/8, $1
GLOBL ·ones64<>(SB), RODATA|NOPTR, $32

// Sequence constants for AVX-512 bitmap index extraction (64-byte aligned, PIE safe).
DATA ·seq16U32<>(SB)/4, $0
DATA ·seq16U32<>+4(SB)/4, $1
DATA ·seq16U32<>+8(SB)/4, $2
DATA ·seq16U32<>+12(SB)/4, $3
DATA ·seq16U32<>+16(SB)/4, $4
DATA ·seq16U32<>+20(SB)/4, $5
DATA ·seq16U32<>+24(SB)/4, $6
DATA ·seq16U32<>+28(SB)/4, $7
DATA ·seq16U32<>+32(SB)/4, $8
DATA ·seq16U32<>+36(SB)/4, $9
DATA ·seq16U32<>+40(SB)/4, $10
DATA ·seq16U32<>+44(SB)/4, $11
DATA ·seq16U32<>+48(SB)/4, $12
DATA ·seq16U32<>+52(SB)/4, $13
DATA ·seq16U32<>+56(SB)/4, $14
DATA ·seq16U32<>+60(SB)/4, $15
GLOBL ·seq16U32<>(SB), RODATA|NOPTR, $64

DATA ·seq8U64<>(SB)/8, $0
DATA ·seq8U64<>+8(SB)/8, $1
DATA ·seq8U64<>+16(SB)/8, $2
DATA ·seq8U64<>+24(SB)/8, $3
DATA ·seq8U64<>+32(SB)/8, $4
DATA ·seq8U64<>+40(SB)/8, $5
DATA ·seq8U64<>+48(SB)/8, $6
DATA ·seq8U64<>+56(SB)/8, $7
GLOBL ·seq8U64<>(SB), RODATA|NOPTR, $64

// func filterEqUint8MaskAVX2(src *byte, words int, target uint64, dst *uint64) int
TEXT ·filterEqUint8MaskAVX2(SB), NOSPLIT, $0-40
	MOVQ src+0(FP), SI
	MOVQ words+8(FP), CX
	MOVQ target+16(FP), AX
	MOVQ dst+24(FP), DI
	XORQ R9, R9

	MOVQ AX, X0
	VPBROADCASTB X0, Y0

feq8_avx2_loop:
	TESTQ CX, CX
	JZ feq8_avx2_done

	VMOVDQU 0(SI), Y1
	VMOVDQU 32(SI), Y2
	VPCMPEQB Y0, Y1, Y1
	VPCMPEQB Y0, Y2, Y2
	VPMOVMSKB Y1, AX
	VPMOVMSKB Y2, DX
	SHLQ $32, DX
	ORQ DX, AX
	MOVQ AX, (DI)
	POPCNTQ AX, R8
	ADDQ R8, R9

	ADDQ $64, SI
	ADDQ $8, DI
	DECQ CX
	JMP feq8_avx2_loop

feq8_avx2_done:
	MOVQ R9, ret+32(FP)
	VZEROUPPER
	RET

// func filterEqUint16MaskAVX2(src *byte, words int, target uint64, dst *uint64) int
TEXT ·filterEqUint16MaskAVX2(SB), NOSPLIT, $0-40
	MOVQ src+0(FP), SI
	MOVQ words+8(FP), CX
	MOVQ target+16(FP), AX
	MOVQ dst+24(FP), DI
	XORQ R9, R9

	MOVQ AX, X0
	VPBROADCASTW X0, Y0

feq16_avx2_loop:
	TESTQ CX, CX
	JZ feq16_avx2_done

	VMOVDQU 0(SI), Y1
	VMOVDQU 32(SI), Y2
	VPCMPEQW Y0, Y1, Y1
	VPCMPEQW Y0, Y2, Y2
	VPACKSSWB Y2, Y1, Y1
	VPERMQ $0xD8, Y1, Y1
	VPMOVMSKB Y1, AX

	VMOVDQU 64(SI), Y3
	VMOVDQU 96(SI), Y4
	VPCMPEQW Y0, Y3, Y3
	VPCMPEQW Y0, Y4, Y4
	VPACKSSWB Y4, Y3, Y3
	VPERMQ $0xD8, Y3, Y3
	VPMOVMSKB Y3, DX

	SHLQ $32, DX
	ORQ DX, AX
	MOVQ AX, (DI)
	POPCNTQ AX, R8
	ADDQ R8, R9

	ADDQ $128, SI
	ADDQ $8, DI
	DECQ CX
	JMP feq16_avx2_loop

feq16_avx2_done:
	MOVQ R9, ret+32(FP)
	VZEROUPPER
	RET

// func filterEqUint32MaskAVX2(src *byte, words int, target uint64, dst *uint64) int
TEXT ·filterEqUint32MaskAVX2(SB), NOSPLIT, $0-40
	MOVQ src+0(FP), SI
	MOVQ words+8(FP), CX
	MOVQ target+16(FP), AX
	MOVQ dst+24(FP), DI
	XORQ R9, R9

	MOVQ AX, X0
	VPBROADCASTD X0, Y0

feq32_avx2_loop:
	TESTQ CX, CX
	JZ feq32_avx2_done

	VMOVDQU 0(SI), Y1
	VPCMPEQD Y0, Y1, Y1
	VMOVMSKPS Y1, AX

	VMOVDQU 32(SI), Y2
	VPCMPEQD Y0, Y2, Y2
	VMOVMSKPS Y2, DX
	SHLQ $8, DX
	ORQ DX, AX

	VMOVDQU 64(SI), Y3
	VPCMPEQD Y0, Y3, Y3
	VMOVMSKPS Y3, DX
	SHLQ $16, DX
	ORQ DX, AX

	VMOVDQU 96(SI), Y4
	VPCMPEQD Y0, Y4, Y4
	VMOVMSKPS Y4, DX
	SHLQ $24, DX
	ORQ DX, AX

	VMOVDQU 128(SI), Y1
	VPCMPEQD Y0, Y1, Y1
	VMOVMSKPS Y1, DX
	SHLQ $32, DX
	ORQ DX, AX

	VMOVDQU 160(SI), Y2
	VPCMPEQD Y0, Y2, Y2
	VMOVMSKPS Y2, DX
	SHLQ $40, DX
	ORQ DX, AX

	VMOVDQU 192(SI), Y3
	VPCMPEQD Y0, Y3, Y3
	VMOVMSKPS Y3, DX
	SHLQ $48, DX
	ORQ DX, AX

	VMOVDQU 224(SI), Y4
	VPCMPEQD Y0, Y4, Y4
	VMOVMSKPS Y4, DX
	SHLQ $56, DX
	ORQ DX, AX

	MOVQ AX, (DI)
	POPCNTQ AX, R8
	ADDQ R8, R9

	ADDQ $256, SI
	ADDQ $8, DI
	DECQ CX
	JMP feq32_avx2_loop

feq32_avx2_done:
	MOVQ R9, ret+32(FP)
	VZEROUPPER
	RET

// func countEqUint8AVX2(src *byte, n int, target uint64) int
TEXT ·countEqUint8AVX2(SB), NOSPLIT, $0-32
	MOVQ src+0(FP), SI
	MOVQ n+8(FP), CX
	MOVQ target+16(FP), R10
	XORQ R9, R9

	MOVQ R10, X0
	VPBROADCASTB X0, Y0

ceq8_avx2_loop64:
	CMPQ CX, $64
	JL ceq8_avx2_loop32
	VMOVDQU 0(SI), Y1
	VMOVDQU 32(SI), Y2
	VPCMPEQB Y0, Y1, Y1
	VPCMPEQB Y0, Y2, Y2
	VPMOVMSKB Y1, AX
	VPMOVMSKB Y2, DX
	SHLQ $32, DX
	ORQ DX, AX
	POPCNTQ AX, R8
	ADDQ R8, R9
	ADDQ $64, SI
	SUBQ $64, CX
	JMP ceq8_avx2_loop64

ceq8_avx2_loop32:
	CMPQ CX, $32
	JL ceq8_avx2_tail
	VMOVDQU 0(SI), Y1
	VPCMPEQB Y0, Y1, Y1
	VPMOVMSKB Y1, AX
	POPCNTL AX, R8
	ADDQ R8, R9
	ADDQ $32, SI
	SUBQ $32, CX
	JMP ceq8_avx2_loop32

ceq8_avx2_tail:
	TESTQ CX, CX
	JZ ceq8_avx2_done
	MOVBLZX (SI), AX
	CMPB AL, R10
	JNE ceq8_avx2_tail_next
	INCQ R9
ceq8_avx2_tail_next:
	INCQ SI
	DECQ CX
	JMP ceq8_avx2_tail

ceq8_avx2_done:
	MOVQ R9, ret+24(FP)
	VZEROUPPER
	RET

// func countEqUint16AVX2(src *byte, n int, target uint64) int
TEXT ·countEqUint16AVX2(SB), NOSPLIT, $0-32
	MOVQ src+0(FP), SI
	MOVQ n+8(FP), CX
	MOVQ target+16(FP), R10
	XORQ R9, R9

	MOVQ R10, X0
	VPBROADCASTW X0, Y0

ceq16_avx2_loop32:
	CMPQ CX, $32
	JL ceq16_avx2_loop16
	VMOVDQU 0(SI), Y1
	VMOVDQU 32(SI), Y2
	VPCMPEQW Y0, Y1, Y1
	VPCMPEQW Y0, Y2, Y2
	VPACKSSWB Y2, Y1, Y1
	VPMOVMSKB Y1, AX
	POPCNTL AX, R8
	ADDQ R8, R9
	ADDQ $64, SI
	SUBQ $32, CX
	JMP ceq16_avx2_loop32

ceq16_avx2_loop16:
	CMPQ CX, $16
	JL ceq16_avx2_tail
	VMOVDQU 0(SI), Y1
	VPCMPEQW Y0, Y1, Y1
	VPMOVMSKB Y1, AX
	POPCNTL AX, R8
	SHRQ $1, R8
	ADDQ R8, R9
	ADDQ $32, SI
	SUBQ $16, CX
	JMP ceq16_avx2_loop16

ceq16_avx2_tail:
	TESTQ CX, CX
	JZ ceq16_avx2_done
	MOVWLZX (SI), AX
	CMPW AX, R10
	JNE ceq16_avx2_tail_next
	INCQ R9
ceq16_avx2_tail_next:
	ADDQ $2, SI
	DECQ CX
	JMP ceq16_avx2_tail

ceq16_avx2_done:
	MOVQ R9, ret+24(FP)
	VZEROUPPER
	RET

// func countEqUint32AVX2(src *byte, n int, target uint64) int
TEXT ·countEqUint32AVX2(SB), NOSPLIT, $0-32
	MOVQ src+0(FP), SI
	MOVQ n+8(FP), CX
	MOVQ target+16(FP), R10
	XORQ R9, R9

	MOVQ R10, X0
	VPBROADCASTD X0, Y0

ceq32_avx2_loop32:
	CMPQ CX, $32
	JL ceq32_avx2_loop8
	VMOVDQU 0(SI), Y1
	VMOVDQU 32(SI), Y2
	VMOVDQU 64(SI), Y3
	VMOVDQU 96(SI), Y4
	VPCMPEQD Y0, Y1, Y1
	VPCMPEQD Y0, Y2, Y2
	VPCMPEQD Y0, Y3, Y3
	VPCMPEQD Y0, Y4, Y4
	VMOVMSKPS Y1, AX
	VMOVMSKPS Y2, DX
	SHLQ $8, DX
	ORQ DX, AX
	VMOVMSKPS Y3, DX
	SHLQ $16, DX
	ORQ DX, AX
	VMOVMSKPS Y4, DX
	SHLQ $24, DX
	ORQ DX, AX
	POPCNTL AX, R8
	ADDQ R8, R9
	ADDQ $128, SI
	SUBQ $32, CX
	JMP ceq32_avx2_loop32

ceq32_avx2_loop8:
	CMPQ CX, $8
	JL ceq32_avx2_tail
	VMOVDQU 0(SI), Y1
	VPCMPEQD Y0, Y1, Y1
	VMOVMSKPS Y1, AX
	POPCNTL AX, R8
	ADDQ R8, R9
	ADDQ $32, SI
	SUBQ $8, CX
	JMP ceq32_avx2_loop8

ceq32_avx2_tail:
	TESTQ CX, CX
	JZ ceq32_avx2_done
	MOVL (SI), AX
	CMPL AX, R10
	JNE ceq32_avx2_tail_next
	INCQ R9
ceq32_avx2_tail_next:
	ADDQ $4, SI
	DECQ CX
	JMP ceq32_avx2_tail

ceq32_avx2_done:
	MOVQ R9, ret+24(FP)
	VZEROUPPER
	RET

// func filterEq1Uint8IndicesAVX2(v0 *byte, c0 uint64, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq1Uint8IndicesAVX2(SB), NOSPLIT, $0-64
	MOVQ v0+0(FP), SI
	MOVQ c0+8(FP), AX
	MOVQ start+16(FP), R8        // row
	MOVQ rows+24(FP), R9
	MOVQ dst+32(FP), DI
	MOVQ limit+40(FP), R10
	XORQ R11, R11                // n

	ADDQ R8, SI
	SUBQ $32, R9                 // rows - 32
	SUBQ $32, R10                // limit - 32

	MOVQ AX, X0
	VPBROADCASTB X0, Y0

feq1_avx2_loop:
	CMPQ R8, R9
	JG feq1_avx2_done
	CMPQ R11, R10
	JG feq1_avx2_done

	VMOVDQU (SI), Y1
	VPCMPEQB Y0, Y1, Y1
	VPMOVMSKB Y1, AX
	TESTL AX, AX
	JZ feq1_avx2_next

feq1_avx2_bits:
	BSFL AX, CX
	LEAQ (R8)(CX*1), DX
	MOVQ DX, (DI)
	ADDQ $8, DI
	INCQ R11
	LEAL -1(AX), BX
	ANDL BX, AX
	JNZ feq1_avx2_bits

feq1_avx2_next:
	ADDQ $32, SI
	ADDQ $32, R8
	JMP feq1_avx2_loop

feq1_avx2_done:
	MOVQ R8, ret+48(FP)
	MOVQ R11, ret1+56(FP)
	VZEROUPPER
	RET

// func filterEq2Uint8IndicesAVX2(v0, v1 *byte, c0, c1 uint64, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq2Uint8IndicesAVX2(SB), NOSPLIT, $0-80
	MOVQ v0+0(FP), SI
	MOVQ v1+8(FP), R12
	MOVQ c0+16(FP), AX
	MOVQ c1+24(FP), DX
	MOVQ start+32(FP), R8        // row
	MOVQ rows+40(FP), R9
	MOVQ dst+48(FP), DI
	MOVQ limit+56(FP), R10
	XORQ R11, R11                // n

	ADDQ R8, SI
	ADDQ R8, R12
	SUBQ $32, R9
	SUBQ $32, R10

	MOVQ AX, X0
	VPBROADCASTB X0, Y0
	MOVQ DX, X1
	VPBROADCASTB X1, Y1

feq2_avx2_loop:
	CMPQ R8, R9
	JG feq2_avx2_done
	CMPQ R11, R10
	JG feq2_avx2_done

	VMOVDQU (SI), Y2
	VMOVDQU (R12), Y3
	VPCMPEQB Y0, Y2, Y2
	VPCMPEQB Y1, Y3, Y3
	VPAND Y3, Y2, Y2
	VPMOVMSKB Y2, AX
	TESTL AX, AX
	JZ feq2_avx2_next

feq2_avx2_bits:
	BSFL AX, CX
	LEAQ (R8)(CX*1), DX
	MOVQ DX, (DI)
	ADDQ $8, DI
	INCQ R11
	LEAL -1(AX), BX
	ANDL BX, AX
	JNZ feq2_avx2_bits

feq2_avx2_next:
	ADDQ $32, SI
	ADDQ $32, R12
	ADDQ $32, R8
	JMP feq2_avx2_loop

feq2_avx2_done:
	MOVQ R8, ret+64(FP)
	MOVQ R11, ret1+72(FP)
	VZEROUPPER
	RET

// func filterEq3Uint8IndicesAVX2(v0, v1, v2 *byte, c0, c1, c2 uint64, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq3Uint8IndicesAVX2(SB), NOSPLIT, $0-96
	MOVQ v0+0(FP), SI
	MOVQ v1+8(FP), R12
	MOVQ v2+16(FP), R13
	MOVQ c0+24(FP), AX
	MOVQ c1+32(FP), DX
	MOVQ c2+40(FP), CX
	MOVQ start+48(FP), R8        // row
	MOVQ rows+56(FP), R9
	MOVQ dst+64(FP), DI
	MOVQ limit+72(FP), R10
	XORQ R11, R11                // n

	ADDQ R8, SI
	ADDQ R8, R12
	ADDQ R8, R13
	SUBQ $32, R9
	SUBQ $32, R10

	MOVQ AX, X0
	VPBROADCASTB X0, Y0
	MOVQ DX, X1
	VPBROADCASTB X1, Y1
	MOVQ CX, X2
	VPBROADCASTB X2, Y2

feq3_avx2_loop:
	CMPQ R8, R9
	JG feq3_avx2_done
	CMPQ R11, R10
	JG feq3_avx2_done

	VMOVDQU (SI), Y3
	VMOVDQU (R12), Y4
	VMOVDQU (R13), Y5
	VPCMPEQB Y0, Y3, Y3
	VPCMPEQB Y1, Y4, Y4
	VPCMPEQB Y2, Y5, Y5
	VPAND Y4, Y3, Y3
	VPAND Y5, Y3, Y3
	VPMOVMSKB Y3, AX
	TESTL AX, AX
	JZ feq3_avx2_next

feq3_avx2_bits:
	BSFL AX, CX
	LEAQ (R8)(CX*1), DX
	MOVQ DX, (DI)
	ADDQ $8, DI
	INCQ R11
	LEAL -1(AX), BX
	ANDL BX, AX
	JNZ feq3_avx2_bits

feq3_avx2_next:
	ADDQ $32, SI
	ADDQ $32, R12
	ADDQ $32, R13
	ADDQ $32, R8
	JMP feq3_avx2_loop

feq3_avx2_done:
	MOVQ R8, ret+80(FP)
	MOVQ R11, ret1+88(FP)
	VZEROUPPER
	RET

// func filterEq2Uint8IndicesMaskedAVX2(v0, v1 *byte, c0, c1 uint64, abs0, abs1 *byte, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq2Uint8IndicesMaskedAVX2(SB), NOSPLIT, $0-96
	MOVQ v0+0(FP), SI
	MOVQ v1+8(FP), R12
	MOVQ c0+16(FP), AX
	MOVQ c1+24(FP), DX
	MOVQ start+48(FP), R8        // row (8-row aligned)
	MOVQ rows+56(FP), R9
	MOVQ dst+64(FP), DI
	MOVQ limit+72(FP), R10
	XORQ R11, R11                // n

	ADDQ R8, SI
	ADDQ R8, R12
	SUBQ $32, R9
	SUBQ $32, R10

	MOVQ AX, X0
	VPBROADCASTB X0, Y0
	MOVQ DX, X1
	VPBROADCASTB X1, Y1

feq2m_avx2_loop:
	CMPQ R8, R9
	JG feq2m_avx2_done
	CMPQ R11, R10
	JG feq2m_avx2_done

	VMOVDQU (SI), Y2
	VMOVDQU (R12), Y3
	VPCMPEQB Y0, Y2, Y2
	VPCMPEQB Y1, Y3, Y3
	VPAND Y3, Y2, Y2
	VPMOVMSKB Y2, AX
	TESTL AX, AX
	JZ feq2m_avx2_next

	MOVQ R8, BX
	SHRQ $3, BX
	MOVQ abs0+32(FP), DX
	TESTQ DX, DX
	JZ feq2m_avx2_no_abs0
	MOVL (DX)(BX*1), DX
	NOTL DX
	ANDL DX, AX
feq2m_avx2_no_abs0:
	MOVQ abs1+40(FP), DX
	TESTQ DX, DX
	JZ feq2m_avx2_no_abs1
	MOVL (DX)(BX*1), DX
	NOTL DX
	ANDL DX, AX
feq2m_avx2_no_abs1:
	TESTL AX, AX
	JZ feq2m_avx2_next

feq2m_avx2_bits:
	BSFL AX, CX
	LEAQ (R8)(CX*1), DX
	MOVQ DX, (DI)
	ADDQ $8, DI
	INCQ R11
	LEAL -1(AX), BX
	ANDL BX, AX
	JNZ feq2m_avx2_bits

feq2m_avx2_next:
	ADDQ $32, SI
	ADDQ $32, R12
	ADDQ $32, R8
	JMP feq2m_avx2_loop

feq2m_avx2_done:
	MOVQ R8, ret+80(FP)
	MOVQ R11, ret1+88(FP)
	VZEROUPPER
	RET

// func filterEq3Uint8IndicesMaskedAVX2(v0, v1, v2 *byte, c0, c1, c2 uint64, abs0, abs1, abs2 *byte, start, rows int, dst *int, limit int) (int, int)
TEXT ·filterEq3Uint8IndicesMaskedAVX2(SB), NOSPLIT, $0-120
	MOVQ v0+0(FP), SI
	MOVQ v1+8(FP), R12
	MOVQ v2+16(FP), R13
	MOVQ c0+24(FP), AX
	MOVQ c1+32(FP), DX
	MOVQ c2+40(FP), CX
	MOVQ start+72(FP), R8        // row (8-row aligned)
	MOVQ rows+80(FP), R9
	MOVQ dst+88(FP), DI
	MOVQ limit+96(FP), R10
	XORQ R11, R11                // n

	ADDQ R8, SI
	ADDQ R8, R12
	ADDQ R8, R13
	SUBQ $32, R9
	SUBQ $32, R10

	MOVQ AX, X0
	VPBROADCASTB X0, Y0
	MOVQ DX, X1
	VPBROADCASTB X1, Y1
	MOVQ CX, X2
	VPBROADCASTB X2, Y2

feq3m_avx2_loop:
	CMPQ R8, R9
	JG feq3m_avx2_done
	CMPQ R11, R10
	JG feq3m_avx2_done

	VMOVDQU (SI), Y3
	VMOVDQU (R12), Y4
	VMOVDQU (R13), Y5
	VPCMPEQB Y0, Y3, Y3
	VPCMPEQB Y1, Y4, Y4
	VPCMPEQB Y2, Y5, Y5
	VPAND Y4, Y3, Y3
	VPAND Y5, Y3, Y3
	VPMOVMSKB Y3, AX
	TESTL AX, AX
	JZ feq3m_avx2_next

	MOVQ R8, BX
	SHRQ $3, BX
	MOVQ abs0+48(FP), DX
	TESTQ DX, DX
	JZ feq3m_avx2_no_abs0
	MOVL (DX)(BX*1), DX
	NOTL DX
	ANDL DX, AX
feq3m_avx2_no_abs0:
	MOVQ abs1+56(FP), DX
	TESTQ DX, DX
	JZ feq3m_avx2_no_abs1
	MOVL (DX)(BX*1), DX
	NOTL DX
	ANDL DX, AX
feq3m_avx2_no_abs1:
	MOVQ abs2+64(FP), DX
	TESTQ DX, DX
	JZ feq3m_avx2_no_abs2
	MOVL (DX)(BX*1), DX
	NOTL DX
	ANDL DX, AX
feq3m_avx2_no_abs2:
	TESTL AX, AX
	JZ feq3m_avx2_next

feq3m_avx2_bits:
	BSFL AX, CX
	LEAQ (R8)(CX*1), DX
	MOVQ DX, (DI)
	ADDQ $8, DI
	INCQ R11
	LEAL -1(AX), BX
	ANDL BX, AX
	JNZ feq3m_avx2_bits

feq3m_avx2_next:
	ADDQ $32, SI
	ADDQ $32, R12
	ADDQ $32, R13
	ADDQ $32, R8
	JMP feq3m_avx2_loop

feq3m_avx2_done:
	MOVQ R8, ret+104(FP)
	MOVQ R11, ret1+112(FP)
	VZEROUPPER
	RET

// func bitmapAnd64AVX2(dst, a, b *uint64, n int)
TEXT ·bitmapAnd64AVX2(SB), NOSPLIT, $0-32
	MOVQ dst+0(FP), DI
	MOVQ a+8(FP), SI
	MOVQ b+16(FP), DX
	MOVQ n+24(FP), CX

band_avx2_loop8:
	CMPQ CX, $8
	JL band_avx2_loop4
	VMOVDQU 0(SI), Y0
	VMOVDQU 32(SI), Y1
	VPAND 0(DX), Y0, Y0
	VPAND 32(DX), Y1, Y1
	VMOVDQU Y0, 0(DI)
	VMOVDQU Y1, 32(DI)
	ADDQ $64, SI
	ADDQ $64, DX
	ADDQ $64, DI
	SUBQ $8, CX
	JMP band_avx2_loop8

band_avx2_loop4:
	CMPQ CX, $4
	JL band_avx2_tail
	VMOVDQU 0(SI), Y0
	VPAND 0(DX), Y0, Y0
	VMOVDQU Y0, 0(DI)
	ADDQ $32, SI
	ADDQ $32, DX
	ADDQ $32, DI
	SUBQ $4, CX
	JMP band_avx2_loop4

band_avx2_tail:
	TESTQ CX, CX
	JZ band_avx2_done
	MOVQ (SI), AX
	ANDQ (DX), AX
	MOVQ AX, (DI)
	ADDQ $8, SI
	ADDQ $8, DX
	ADDQ $8, DI
	DECQ CX
	JMP band_avx2_tail

band_avx2_done:
	VZEROUPPER
	RET

// func bitmapAndCount64AVX2(dst, a, b *uint64, n int) int
TEXT ·bitmapAndCount64AVX2(SB), NOSPLIT, $0-40
	MOVQ dst+0(FP), DI
	MOVQ a+8(FP), SI
	MOVQ b+16(FP), DX
	MOVQ n+24(FP), CX
	XORQ R9, R9

bandc_avx2_loop4:
	CMPQ CX, $4
	JL bandc_avx2_tail
	MOVQ 0(SI), AX
	ANDQ 0(DX), AX
	MOVQ AX, 0(DI)
	POPCNTQ AX, R8
	ADDQ R8, R9

	MOVQ 8(SI), AX
	ANDQ 8(DX), AX
	MOVQ AX, 8(DI)
	POPCNTQ AX, R8
	ADDQ R8, R9

	MOVQ 16(SI), AX
	ANDQ 16(DX), AX
	MOVQ AX, 16(DI)
	POPCNTQ AX, R8
	ADDQ R8, R9

	MOVQ 24(SI), AX
	ANDQ 24(DX), AX
	MOVQ AX, 24(DI)
	POPCNTQ AX, R8
	ADDQ R8, R9

	ADDQ $32, SI
	ADDQ $32, DX
	ADDQ $32, DI
	SUBQ $4, CX
	JMP bandc_avx2_loop4

bandc_avx2_tail:
	TESTQ CX, CX
	JZ bandc_avx2_done
	MOVQ (SI), AX
	ANDQ (DX), AX
	MOVQ AX, (DI)
	POPCNTQ AX, R8
	ADDQ R8, R9
	ADDQ $8, SI
	ADDQ $8, DX
	ADDQ $8, DI
	DECQ CX
	JMP bandc_avx2_tail

bandc_avx2_done:
	MOVQ R9, ret+32(FP)
	RET

// func bitmapExtractIndicesAMD64(dst *int, bitmap *uint64, words int) int
TEXT ·bitmapExtractIndicesAMD64(SB), NOSPLIT, $0-32
	MOVQ dst+0(FP), DI
	MOVQ bitmap+8(FP), SI
	MOVQ words+16(FP), CX
	XORQ R8, R8                  // written
	XORQ R9, R9                  // base = wordIndex * 64

bext_amd64_loop:
	TESTQ CX, CX
	JZ bext_amd64_done
	MOVQ (SI), AX
	TESTQ AX, AX
	JZ bext_amd64_next

bext_amd64_bits:
	BSFQ AX, DX
	LEAQ (R9)(DX*1), R10
	MOVQ R10, (DI)
	ADDQ $8, DI
	INCQ R8
	LEAQ -1(AX), BX
	ANDQ BX, AX
	JNZ bext_amd64_bits

bext_amd64_next:
	ADDQ $8, SI
	ADDQ $64, R9
	DECQ CX
	JMP bext_amd64_loop

bext_amd64_done:
	MOVQ R8, ret+24(FP)
	RET

// func bitmapExtractIndicesU32AMD64(dst *uint32, bitmap *uint64, words int) int
TEXT ·bitmapExtractIndicesU32AMD64(SB), NOSPLIT, $0-32
	MOVQ dst+0(FP), DI
	MOVQ bitmap+8(FP), SI
	MOVQ words+16(FP), CX
	XORQ R8, R8
	XORQ R9, R9

bext32_amd64_loop:
	TESTQ CX, CX
	JZ bext32_amd64_done
	MOVQ (SI), AX
	TESTQ AX, AX
	JZ bext32_amd64_next

bext32_amd64_bits:
	BSFQ AX, DX
	LEAQ (R9)(DX*1), R10
	MOVL R10, (DI)
	ADDQ $4, DI
	INCQ R8
	LEAQ -1(AX), BX
	ANDQ BX, AX
	JNZ bext32_amd64_bits

bext32_amd64_next:
	ADDQ $8, SI
	ADDQ $64, R9
	DECQ CX
	JMP bext32_amd64_loop

bext32_amd64_done:
	MOVQ R8, ret+24(FP)
	RET

// func bitmapExtractIndicesAVX2(dst *int, bitmap *uint64, words int, need int) int
// Hybrid AVX2 8-bit LUT + TZCNT extraction for 64-bit int indices.
// Dense words (popcount >= 12) use the 8 KiB L1-resident bitmapExtractU32LUT
// with VPMOVZXDQ + VPADDQ; sparse words and the final <64 output slots use BSFQ.
TEXT ·bitmapExtractIndicesAVX2(SB), NOSPLIT, $0-40
	MOVQ dst+0(FP), DI
	MOVQ bitmap+8(FP), SI
	MOVQ words+16(FP), CX
	MOVQ need+24(FP), R15
	SUBQ $64, R15                // safe limit: written <= need - 64 guarantees 8x int64 tail room
	XORQ R8, R8                  // written
	XORQ R9, R9                  // base = wordIndex * 64

	LEAQ ·bitmapExtractU32LUT(SB), R11
	MOVQ $8, AX
	MOVQ AX, X1
	VPBROADCASTQ X1, Y1          // {8, 8, 8, 8}

bext_avx2_loop:
	TESTQ CX, CX
	JZ bext_avx2_done
	MOVQ (SI), AX
	TESTQ AX, AX
	JZ bext_avx2_next
	CMPQ R8, R15
	JG bext_avx2_bits

	MOVQ R9, X0
	VPBROADCASTQ X0, Y0          // {base, base, base, base}

bext_avx2_dense:
	MOVBLZX AL, DX
	MOVQ DX, BX
	SHLQ $5, BX                  // m * 32
	VPMOVZXDQ 0(R11)(BX*1), Y2
	VPADDQ Y0, Y2, Y2
	VMOVDQU Y2, 0(DI)
	VPMOVZXDQ 16(R11)(BX*1), Y3
	VPADDQ Y0, Y3, Y3
	VMOVDQU Y3, 32(DI)
	POPCNTL DX, BX
	LEAQ (DI)(BX*8), DI
	ADDQ BX, R8
	VPADDQ Y1, Y0, Y0
	SHRQ $8, AX
	JNZ bext_avx2_dense
	JMP bext_avx2_next

bext_avx2_bits:
	BSFQ AX, DX
	LEAQ (R9)(DX*1), R10
	MOVQ R10, (DI)
	ADDQ $8, DI
	INCQ R8
	LEAQ -1(AX), BX
	ANDQ BX, AX
	JNZ bext_avx2_bits

bext_avx2_next:
	ADDQ $8, SI
	ADDQ $64, R9
	DECQ CX
	JMP bext_avx2_loop

bext_avx2_done:
	MOVQ R8, ret+32(FP)
	VZEROUPPER
	RET

// func bitmapExtractIndicesAVX512(dst *int, bitmap *uint64, words int, need int) int
// Hybrid AVX-512F VPCOMPRESSQ + TZCNT extraction for 64-bit int indices.
// Dense words (popcount >= 8) compress 8 int64 indices per VPCOMPRESSQ (8 chunks/word);
// sparse words and the final <64 output slots use BSFQ.
TEXT ·bitmapExtractIndicesAVX512(SB), NOSPLIT, $0-40
	MOVQ dst+0(FP), DI
	MOVQ bitmap+8(FP), SI
	MOVQ words+16(FP), CX
	MOVQ need+24(FP), R15
	SUBQ $64, R15
	XORQ R8, R8                  // written
	XORQ R9, R9                  // base = wordIndex * 64

	VMOVDQU64 ·seq8U64<>(SB), Z12
	MOVQ $8, AX
	MOVQ AX, X11
	VPBROADCASTQ X11, Z11        // {8, 8, ..., 8}

bext_avx512_loop:
	TESTQ CX, CX
	JZ bext_avx512_done
	MOVQ (SI), AX
	TESTQ AX, AX
	JZ bext_avx512_next
	CMPQ R8, R15
	JG bext_avx512_bits

	MOVQ R9, X0
	VPBROADCASTQ X0, Z0
	VPADDQ Z12, Z0, Z0           // {base+0 .. base+7}

bext_avx512_chunk:
	MOVBLZX AL, DX
	KMOVW DX, K1
	VPCOMPRESSQ Z0, K1, Z1
	VMOVDQU64 Z1, (DI)
	POPCNTL DX, BX
	LEAQ (DI)(BX*8), DI
	ADDQ BX, R8
	VPADDQ Z11, Z0, Z0
	SHRQ $8, AX
	JNZ bext_avx512_chunk
	JMP bext_avx512_next

bext_avx512_bits:
	BSFQ AX, DX
	LEAQ (R9)(DX*1), R10
	MOVQ R10, (DI)
	ADDQ $8, DI
	INCQ R8
	LEAQ -1(AX), BX
	ANDQ BX, AX
	JNZ bext_avx512_bits

bext_avx512_next:
	ADDQ $8, SI
	ADDQ $64, R9
	DECQ CX
	JMP bext_avx512_loop

bext_avx512_done:
	MOVQ R8, ret+32(FP)
	VZEROUPPER
	RET

// func bitmapExtractIndicesU32AVX2(dst *uint32, bitmap *uint64, words int, need int) int
// Hybrid AVX2 8-bit LUT + TZCNT extraction for uint32 indices.
// Dense words (popcount >= 12) extract up to 8 uint32 indices per byte using the
// 8 KiB L1-resident bitmapExtractU32LUT + VPADDD; sparse words and final <64 slots use BSFQ.
TEXT ·bitmapExtractIndicesU32AVX2(SB), NOSPLIT, $0-40
	MOVQ dst+0(FP), DI
	MOVQ bitmap+8(FP), SI
	MOVQ words+16(FP), CX
	MOVQ need+24(FP), R15
	SUBQ $64, R15                // safe limit: written <= need - 64 guarantees 8x uint32 tail room
	XORQ R8, R8                  // written
	XORQ R9, R9                  // base = wordIndex * 64

	LEAQ ·bitmapExtractU32LUT(SB), R11
	MOVL $8, AX
	MOVD AX, X1
	VPBROADCASTD X1, Y1          // {8, 8, 8, 8, 8, 8, 8, 8}

bext32_avx2_loop:
	TESTQ CX, CX
	JZ bext32_avx2_done
	MOVQ (SI), AX
	TESTQ AX, AX
	JZ bext32_avx2_next
	CMPQ R8, R15
	JG bext32_avx2_bits

	MOVL R9, X0
	VPBROADCASTD X0, Y0          // {base, base, ..., base}

bext32_avx2_dense:
	MOVBLZX AL, DX
	MOVQ DX, BX
	SHLQ $5, BX                  // m * 32
	VPADDD (R11)(BX*1), Y0, Y2
	VMOVDQU Y2, (DI)
	POPCNTL DX, BX
	LEAQ (DI)(BX*4), DI
	ADDQ BX, R8
	VPADDD Y1, Y0, Y0
	SHRQ $8, AX
	JNZ bext32_avx2_dense
	JMP bext32_avx2_next

bext32_avx2_bits:
	BSFQ AX, DX
	LEAQ (R9)(DX*1), R10
	MOVL R10, (DI)
	ADDQ $4, DI
	INCQ R8
	LEAQ -1(AX), BX
	ANDQ BX, AX
	JNZ bext32_avx2_bits

bext32_avx2_next:
	ADDQ $8, SI
	ADDQ $64, R9
	DECQ CX
	JMP bext32_avx2_loop

bext32_avx2_done:
	MOVQ R8, ret+32(FP)
	VZEROUPPER
	RET

// func bitmapExtractIndicesU32AVX512(dst *uint32, bitmap *uint64, words int, need int) int
// Hybrid AVX-512F VPCOMPRESSD + TZCNT extraction for uint32 indices.
// Dense words (popcount >= 6) compress up to 16 uint32 indices per VPCOMPRESSD
// (4 chunks per uint64 word) with POPCNT advance; sparse words and final <64 slots use BSFQ.
TEXT ·bitmapExtractIndicesU32AVX512(SB), NOSPLIT, $0-40
	MOVQ dst+0(FP), DI
	MOVQ bitmap+8(FP), SI
	MOVQ words+16(FP), CX
	MOVQ need+24(FP), R15
	SUBQ $64, R15                // safe limit: written <= need - 64 guarantees 16x uint32 tail room
	XORQ R8, R8                  // written
	XORQ R9, R9                  // base = wordIndex * 64

	VMOVDQU32 ·seq16U32<>(SB), Z12
	MOVL $16, AX
	MOVD AX, X11
	VPBROADCASTD X11, Z11        // {16, 16, ..., 16}

bext32_avx512_loop:
	TESTQ CX, CX
	JZ bext32_avx512_done
	MOVQ (SI), AX
	TESTQ AX, AX
	JZ bext32_avx512_next
	CMPQ R8, R15
	JG bext32_avx512_bits

	MOVL R9, X0
	VPBROADCASTD X0, Z0
	VPADDD Z12, Z0, Z0           // {base+0 .. base+15}

bext32_avx512_chunk:
	MOVWLZX AX, DX
	KMOVW DX, K1
	VPCOMPRESSD Z0, K1, Z1
	VMOVDQU32 Z1, (DI)
	POPCNTL DX, BX
	LEAQ (DI)(BX*4), DI
	ADDQ BX, R8
	VPADDD Z11, Z0, Z0
	SHRQ $16, AX
	JNZ bext32_avx512_chunk
	JMP bext32_avx512_next

bext32_avx512_bits:
	BSFQ AX, DX
	LEAQ (R9)(DX*1), R10
	MOVL R10, (DI)
	ADDQ $4, DI
	INCQ R8
	LEAQ -1(AX), BX
	ANDQ BX, AX
	JNZ bext32_avx512_bits

bext32_avx512_next:
	ADDQ $8, SI
	ADDQ $64, R9
	DECQ CX
	JMP bext32_avx512_loop

bext32_avx512_done:
	MOVQ R8, ret+32(FP)
	VZEROUPPER
	RET

// func sumInt64AVX2(src *int64, n int) int64
TEXT ·sumInt64AVX2(SB), NOSPLIT, $0-24
	MOVQ src+0(FP), SI
	MOVQ n+8(FP), CX
	VPXOR Y0, Y0, Y0
	VPXOR Y1, Y1, Y1

sum64_avx2_loop8:
	CMPQ CX, $8
	JL sum64_avx2_loop4
	VPADDQ 0(SI), Y0, Y0
	VPADDQ 32(SI), Y1, Y1
	ADDQ $64, SI
	SUBQ $8, CX
	JMP sum64_avx2_loop8

sum64_avx2_loop4:
	VPADDQ Y1, Y0, Y0
	CMPQ CX, $4
	JL sum64_avx2_reduce
	VPADDQ 0(SI), Y0, Y0
	ADDQ $32, SI
	SUBQ $4, CX

sum64_avx2_reduce:
	VEXTRACTI128 $1, Y0, X1
	VPADDQ X1, X0, X0
	VPSRLDQ $8, X0, X1
	VPADDQ X1, X0, X0
	MOVQ X0, AX

sum64_avx2_tail:
	TESTQ CX, CX
	JZ sum64_avx2_done
	ADDQ (SI), AX
	ADDQ $8, SI
	DECQ CX
	JMP sum64_avx2_tail

sum64_avx2_done:
	MOVQ AX, ret+16(FP)
	VZEROUPPER
	RET

// func minMaxInt64AVX2(src *int64, n int) (int64, int64)
// Precondition: n >= 4.
TEXT ·minMaxInt64AVX2(SB), NOSPLIT, $0-32
	MOVQ src+0(FP), SI
	MOVQ n+8(FP), CX

	VMOVDQU 0(SI), Y0            // vmin
	VMOVDQA Y0, Y1               // vmax
	ADDQ $32, SI
	SUBQ $4, CX

mm64_avx2_loop4:
	CMPQ CX, $4
	JL mm64_avx2_reduce
	VMOVDQU 0(SI), Y2
	// Signed int64 min: mask = (vmin > v2) -> blendvpd picks v2 where mask MSB=1.
	VPCMPGTQ Y2, Y0, Y3
	VBLENDVPD Y3, Y2, Y0, Y0
	// Signed int64 max: mask = (v2 > vmax) -> blendvpd picks v2 where mask MSB=1.
	VPCMPGTQ Y1, Y2, Y4
	VBLENDVPD Y4, Y2, Y1, Y1
	ADDQ $32, SI
	SUBQ $4, CX
	JMP mm64_avx2_loop4

mm64_avx2_reduce:
	// Reduce Y0 (min) to AX.
	VEXTRACTI128 $1, Y0, X2
	VPCMPGTQ X2, X0, X3
	VBLENDVPD X3, X2, X0, X0
	MOVQ X0, AX
	VPSRLDQ $8, X0, X2
	MOVQ X2, DX
	CMPQ DX, AX
	CMOVQLT DX, AX

	// Reduce Y1 (max) to R8.
	VEXTRACTI128 $1, Y1, X2
	VPCMPGTQ X1, X2, X3
	VBLENDVPD X3, X2, X1, X1
	MOVQ X1, R8
	VPSRLDQ $8, X1, X2
	MOVQ X2, DX
	CMPQ DX, R8
	CMOVQGT DX, R8

mm64_avx2_tail:
	TESTQ CX, CX
	JZ mm64_avx2_done
	MOVQ (SI), DX
	CMPQ DX, AX
	CMOVQLT DX, AX
	CMPQ DX, R8
	CMOVQGT DX, R8
	ADDQ $8, SI
	DECQ CX
	JMP mm64_avx2_tail

mm64_avx2_done:
	MOVQ AX, ret+16(FP)
	MOVQ R8, ret1+24(FP)
	VZEROUPPER
	RET

// func filteredSumInt64AMD64(src *int64, mask *uint64, fullWords int) int64
TEXT ·filteredSumInt64AMD64(SB), NOSPLIT, $0-32
	MOVQ src+0(FP), SI
	MOVQ mask+8(FP), DI
	MOVQ fullWords+16(FP), CX
	XORQ R8, R8                  // sum

fsum_amd64_loop:
	TESTQ CX, CX
	JZ fsum_amd64_done
	MOVQ (DI), AX
	TESTQ AX, AX
	JZ fsum_amd64_skip

fsum_amd64_bits:
	BSFQ AX, DX
	ADDQ (SI)(DX*8), R8
	LEAQ -1(AX), BX
	ANDQ BX, AX
	JNZ fsum_amd64_bits

fsum_amd64_skip:
	ADDQ $512, SI
	ADDQ $8, DI
	DECQ CX
	JMP fsum_amd64_loop

fsum_amd64_done:
	MOVQ R8, ret+24(FP)
	RET

// func countInt64RangeAVX2(src *int64, n int, low, high int64) int
TEXT ·countInt64RangeAVX2(SB), NOSPLIT, $0-40
	MOVQ src+0(FP), SI
	MOVQ n+8(FP), CX
	MOVQ low+16(FP), R8
	MOVQ high+24(FP), R9

	MOVQ R8, X0
	VPBROADCASTQ X0, Y0          // low
	MOVQ R9, X1
	VPBROADCASTQ X1, Y1          // high
	VMOVDQU ·ones64<>(SB), Y5    // {1, 1, 1, 1}
	VPXOR Y6, Y6, Y6             // accumulator

crange_avx2_loop4:
	CMPQ CX, $4
	JL crange_avx2_reduce
	VMOVDQU 0(SI), Y2
	// outOfRange = (low > v) | (v > high)
	VPCMPGTQ Y2, Y0, Y3
	VPCMPGTQ Y1, Y2, Y4
	VPOR Y4, Y3, Y3
	// inRange = ~outOfRange & 1
	VPANDN Y5, Y3, Y3
	VPADDQ Y3, Y6, Y6
	ADDQ $32, SI
	SUBQ $4, CX
	JMP crange_avx2_loop4

crange_avx2_reduce:
	VEXTRACTI128 $1, Y6, X2
	VPADDQ X2, X6, X6
	VPSRLDQ $8, X6, X2
	VPADDQ X2, X6, X6
	MOVQ X6, AX

crange_avx2_tail:
	TESTQ CX, CX
	JZ crange_avx2_done
	MOVQ (SI), DX
	CMPQ DX, R8
	JL crange_avx2_tail_next
	CMPQ DX, R9
	JG crange_avx2_tail_next
	INCQ AX
crange_avx2_tail_next:
	ADDQ $8, SI
	DECQ CX
	JMP crange_avx2_tail

crange_avx2_done:
	MOVQ AX, ret+32(FP)
	VZEROUPPER
	RET

// func sumSecondOfDaySquareLEAVX2(src *byte, n int) (int64, int)
// Vectorized 4-wide AVX2 kernel for [0, 2^52) int64 microsecond timestamps.
// Uses exact 2^52 float64 bias + reciprocal multiply + 1-step integer remainder
// correction, yielding 100% bit-exact results. Stops before any out-of-range
// element (<0 or >=2^52) or <4 tail and returns (partialSum, consumedElements).
TEXT ·sumSecondOfDaySquareLEAVX2(SB), NOSPLIT, $0-32
	MOVQ src+0(FP), SI
	MOVQ n+8(FP), CX
	XORQ R8, R8                  // consumed

	VPXOR Y0, Y0, Y0             // sum accumulator (4x int64)
	VPXOR Y15, Y15, Y15          // zero
	VMOVDQU ·sodHighMask<>(SB), Y8
	VMOVDQU ·sodBias52<>(SB), Y9
	VMOVDQU ·sodInv1e6<>(SB), Y10
	VMOVDQU ·sodInv86400<>(SB), Y11
	VMOVDQU ·sod1e6<>(SB), Y12
	VMOVDQU ·sod999999<>(SB), Y13
	VMOVDQU ·sod86400<>(SB), Y14

sod_avx2_loop4:
	CMPQ CX, $4
	JL sod_avx2_done

	VMOVDQU 0(SI), Y1            // x (4x int64)
	// Guard: all 4 lanes must satisfy (x & 0xFFF0000000000000) == 0, i.e., 0 <= x < 2^52.
	VPTEST Y8, Y1
	JNZ sod_avx2_done

	// Convert x -> exact float64: f = bitcast(x | bias52) - bias52
	VPOR Y9, Y1, Y2
	VSUBPD Y9, Y2, Y2

	// q_f = trunc(f * (1.0 / 1_000_000.0))
	VMULPD Y10, Y2, Y2
	VROUNDPD $3, Y2, Y2

	// Convert q_f -> exact int64 q: q = bitcast(q_f + bias52) ^ bias52
	VADDPD Y9, Y2, Y2
	VPXOR Y9, Y2, Y2             // Y2 = q (0 <= q <= 4.5e9 < 2^33)

	// prod = q * 1_000_000 = (q_lo * 1e6) + ((q >> 32) * 1e6 << 32)
	VPMULUDQ Y12, Y2, Y3
	VPSRLQ $32, Y2, Y4
	VPMULUDQ Y12, Y4, Y4
	VPSLLQ $32, Y4, Y4
	VPADDQ Y4, Y3, Y3            // Y3 = q * 1_000_000

	// Exact 1-step correction on rem = x - prod:
	VPSUBQ Y3, Y1, Y3            // Y3 = rem
	VPCMPGTQ Y3, Y15, Y4         // maskNeg = (0 > rem) ? -1 : 0
	VPADDQ Y4, Y2, Y2            // if rem < 0: q--
	VPCMPGTQ Y13, Y3, Y5         // maskGe  = (rem > 999_999) ? -1 : 0
	VPSUBQ Y5, Y2, Y2            // if rem >= 1_000_000: q++
	// Y2 is now 100% exact sec = x / 1_000_000!

	// day = trunc(float64(sec) * (1.0 / 86_400.0))
	VPOR Y9, Y2, Y3
	VSUBPD Y9, Y3, Y3
	VMULPD Y11, Y3, Y3
	VROUNDPD $3, Y3, Y3
	VADDPD Y9, Y3, Y3
	VPXOR Y9, Y3, Y3             // Y3 = day (< 2^16)

	// sod = sec - day * 86_400
	VPMULUDQ Y14, Y3, Y3
	VPSUBQ Y3, Y2, Y2            // Y2 = sod

	// Exact 1-step correction on sod:
	VPCMPGTQ Y2, Y15, Y4         // maskNeg = (0 > sod)
	VPAND Y14, Y4, Y4            // +86400 where sod < 0
	VPADDQ Y4, Y2, Y2
	VMOVDQU ·sod86399<>(SB), Y5
	VPCMPGTQ Y5, Y2, Y4          // maskGe = (sod > 86399)
	VPAND Y14, Y4, Y4            // -86400 where sod >= 86400
	VPSUBQ Y4, Y2, Y2
	// Y2 is now 100% exact secondOfDay in [0, 86399]!

	// acc += sod * sod (sod < 2^17 -> VPMULUDQ is exact 64-bit)
	VPMULUDQ Y2, Y2, Y2
	VPADDQ Y2, Y0, Y0

	ADDQ $32, SI
	ADDQ $4, R8
	SUBQ $4, CX
	JMP sod_avx2_loop4

sod_avx2_done:
	VEXTRACTI128 $1, Y0, X1
	VPADDQ X1, X0, X0
	VPSRLDQ $8, X0, X1
	VPADDQ X1, X0, X0
	MOVQ X0, AX
	MOVQ AX, ret+16(FP)
	MOVQ R8, ret1+24(FP)
	VZEROUPPER
	RET
