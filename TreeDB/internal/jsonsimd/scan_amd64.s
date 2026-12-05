//go:build amd64 && !purego && !noasm

#include "textflag.h"

// func scanStringEndAVX2(ptr *byte, n int) int
// Scans n bytes starting at ptr and returns the offset of the first byte
// equal to '"', '\\', or < 0x20, or n if none is found.
// Caller guarantees n >= 16 and AVX2 support.
TEXT ·scanStringEndAVX2(SB), NOSPLIT, $0-24
	MOVQ ptr+0(FP), SI
	MOVQ n+8(FP), CX
	MOVQ SI, R8 // save original base pointer

	MOVL         $0x22222222, AX
	VMOVD        AX, X1
	VPBROADCASTB X1, Y1 // Y1 = '"' (0x22)

	MOVL         $0x5C5C5C5C, AX
	VMOVD        AX, X2
	VPBROADCASTB X2, Y2 // Y2 = '\\' (0x5C)

	MOVL         $0x1F1F1F1F, AX
	VMOVD        AX, X3
	VPBROADCASTB X3, Y3 // Y3 = 0x1F

	CMPQ CX, $32
	JB   check16

loop32:
	VMOVDQU   (SI), Y0
	VPCMPEQB  Y0, Y1, Y4 // Y4 = (b == '"')
	VPCMPEQB  Y0, Y2, Y5 // Y5 = (b == '\\')
	VPMAXUB   Y0, Y3, Y6 // Y6 = max_u8(b, 0x1F)
	VPCMPEQB  Y6, Y3, Y6 // Y6 = (b <= 0x1F)
	VPOR      Y4, Y5, Y4
	VPOR      Y4, Y6, Y4
	VPMOVMSKB Y4, AX
	TESTL     AX, AX
	JNZ       found_vec
	ADDQ      $32, SI
	SUBQ      $32, CX
	CMPQ      CX, $32
	JAE       loop32

check16:
	CMPQ      CX, $16
	JB        tail_scalar
	VMOVDQU   (SI), X0
	VPCMPEQB  X0, X1, X4
	VPCMPEQB  X0, X2, X5
	VPMAXUB   X0, X3, X6
	VPCMPEQB  X6, X3, X6
	VPOR      X4, X5, X4
	VPOR      X4, X6, X4
	VPMOVMSKB X4, AX
	TESTL     AX, AX
	JNZ       found_vec
	ADDQ      $16, SI
	SUBQ      $16, CX

tail_scalar:
	TESTQ CX, CX
	JZ    not_found

tail_loop:
	MOVBLZX (SI), AX
	CMPB    AL, $0x22
	JE      found_scalar
	CMPB    AL, $0x5C
	JE      found_scalar
	CMPB    AL, $0x20
	JB      found_scalar
	INCQ    SI
	DECQ    CX
	JNZ     tail_loop

not_found:
	SUBQ R8, SI
	MOVQ SI, ret+16(FP)
	VZEROUPPER
	RET

found_vec:
	BSFL AX, AX
	SUBQ R8, SI
	ADDQ AX, SI
	MOVQ SI, ret+16(FP)
	VZEROUPPER
	RET

found_scalar:
	SUBQ R8, SI
	MOVQ SI, ret+16(FP)
	VZEROUPPER
	RET
