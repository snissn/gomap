//go:build arm64 && !purego

#include "textflag.h"

// func dotScalarU8CenteredIndexedARM64(dst []int64, codes []byte, query []ScalarU8CenteredCode, rowIDs []uint32, dims int, rows int, querySum int64)
//
// Preconditions are checked by the Go wrapper: rows <= len(dst,rowIDs), dims > 0,
// len(query) >= dims, and every row ID addresses a full row in codes. querySum
// is sum(query[:dims]). The kernel computes centered scores as:
//   sum(q * (2*row - 255)) == 2*sum(q*row) - 255*querySum.
TEXT ·dotScalarU8CenteredIndexedARM64(SB), NOSPLIT, $0-120
	MOVD dst_base+0(FP), R0
	MOVD codes_base+24(FP), R1
	MOVD query_base+48(FP), R2
	MOVD rowIDs_base+72(FP), R3
	MOVD dims+96(FP), R4
	MOVD rows+104(FP), R5
	MOVD querySum+112(FP), R6

scalaru8_arm64_row_loop:
	CBZ R5, scalaru8_arm64_done
	MOVWU (R3), R7               // row ID
	ADD $4, R3
	MUL R4, R7, R8               // row offset in bytes (dims is byte width)
	ADD R1, R8, R9               // row pointer
	MOVD R2, R10                 // query pointer
	MOVD R4, R11                 // remaining dims

	// Initialize eight int64 vector accumulators. Products are accumulated as
	// int64 via SMULL+SADDLP, so SIMD accumulation is overflow-safe for all
	// practical Go slice-backed dimensions.
	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	VEOR V4.B16, V4.B16, V4.B16
	VEOR V5.B16, V5.B16, V5.B16
	VEOR V6.B16, V6.B16, V6.B16
	VEOR V7.B16, V7.B16, V7.B16

	CMP $32, R11
	BLT scalaru8_arm64_tail16

scalaru8_arm64_loop32:
	// Load 32 row bytes and 32 int16 centered query values.
	VLD1.P 16(R9), [V16.B16]
	VLD1.P 16(R9), [V17.B16]
	VLD1.P 32(R10), [V20.H8, V21.H8]
	VLD1.P 32(R10), [V22.H8, V23.H8]

	// Zero-extend row bytes to int16 lanes: V16 -> V24,V25; V17 -> V26,V27.
	VUXTL V16.B8, V24.H8
	VUXTL2 V16.B16, V25.H8
	VUXTL V17.B8, V26.H8
	VUXTL2 V17.B16, V27.H8

	// q(int16) * row(uint8 widened to positive int16) -> int32 products.
	WORD $0x0E78C29C              // SMULL V28.4S, V20.4H, V24.4H
	WORD $0x4E78C29D              // SMULL2 V29.4S, V20.8H, V24.8H
	WORD $0x0E79C2BE              // SMULL V30.4S, V21.4H, V25.4H
	WORD $0x4E79C2BF              // SMULL2 V31.4S, V21.8H, V25.8H
	WORD $0x4EA02B9C              // SADDLP V28.2D, V28.4S
	WORD $0x4EA02BBD              // SADDLP V29.2D, V29.4S
	WORD $0x4EA02BDE              // SADDLP V30.2D, V30.4S
	WORD $0x4EA02BFF              // SADDLP V31.2D, V31.4S
	WORD $0x4EFC8400              // ADD V0.2D, V0.2D, V28.2D
	WORD $0x4EFD8421              // ADD V1.2D, V1.2D, V29.2D
	WORD $0x4EFE8442              // ADD V2.2D, V2.2D, V30.2D
	WORD $0x4EFF8463              // ADD V3.2D, V3.2D, V31.2D

	WORD $0x0E7AC2DC              // SMULL V28.4S, V22.4H, V26.4H
	WORD $0x4E7AC2DD              // SMULL2 V29.4S, V22.8H, V26.8H
	WORD $0x0E7BC2FE              // SMULL V30.4S, V23.4H, V27.4H
	WORD $0x4E7BC2FF              // SMULL2 V31.4S, V23.8H, V27.8H
	WORD $0x4EA02B9C              // SADDLP V28.2D, V28.4S
	WORD $0x4EA02BBD              // SADDLP V29.2D, V29.4S
	WORD $0x4EA02BDE              // SADDLP V30.2D, V30.4S
	WORD $0x4EA02BFF              // SADDLP V31.2D, V31.4S
	WORD $0x4EFC8484              // ADD V4.2D, V4.2D, V28.2D
	WORD $0x4EFD84A5              // ADD V5.2D, V5.2D, V29.2D
	WORD $0x4EFE84C6              // ADD V6.2D, V6.2D, V30.2D
	WORD $0x4EFF84E7              // ADD V7.2D, V7.2D, V31.2D

	SUB $32, R11
	CMP $32, R11
	BGE scalaru8_arm64_loop32

scalaru8_arm64_tail16:
	CMP $16, R11
	BLT scalaru8_arm64_reduce

	VLD1.P 16(R9), [V16.B16]
	VLD1.P 32(R10), [V20.H8, V21.H8]
	VUXTL V16.B8, V24.H8
	VUXTL2 V16.B16, V25.H8

	WORD $0x0E78C29C              // SMULL V28.4S, V20.4H, V24.4H
	WORD $0x4E78C29D              // SMULL2 V29.4S, V20.8H, V24.8H
	WORD $0x0E79C2BE              // SMULL V30.4S, V21.4H, V25.4H
	WORD $0x4E79C2BF              // SMULL2 V31.4S, V21.8H, V25.8H
	WORD $0x4EA02B9C              // SADDLP V28.2D, V28.4S
	WORD $0x4EA02BBD              // SADDLP V29.2D, V29.4S
	WORD $0x4EA02BDE              // SADDLP V30.2D, V30.4S
	WORD $0x4EA02BFF              // SADDLP V31.2D, V31.4S
	WORD $0x4EFC8400              // ADD V0.2D, V0.2D, V28.2D
	WORD $0x4EFD8421              // ADD V1.2D, V1.2D, V29.2D
	WORD $0x4EFE8442              // ADD V2.2D, V2.2D, V30.2D
	WORD $0x4EFF8463              // ADD V3.2D, V3.2D, V31.2D
	SUB $16, R11

scalaru8_arm64_reduce:
	// Tree reduction of vector int64 accumulators to R12.
	WORD $0x4EE48400              // ADD V0.2D, V0.2D, V4.2D
	WORD $0x4EE58421              // ADD V1.2D, V1.2D, V5.2D
	WORD $0x4EE68442              // ADD V2.2D, V2.2D, V6.2D
	WORD $0x4EE78463              // ADD V3.2D, V3.2D, V7.2D
	WORD $0x4EE28400              // ADD V0.2D, V0.2D, V2.2D
	WORD $0x4EE38421              // ADD V1.2D, V1.2D, V3.2D
	WORD $0x4EE18400              // ADD V0.2D, V0.2D, V1.2D
	VMOV V0.D[0], R12
	VMOV V0.D[1], R13
	ADD R13, R12, R12

scalaru8_arm64_scalar_tail:
	CBZ R11, scalaru8_arm64_store
	MOVBU (R9), R13
	MOVH (R10), R14
	SXTH R14, R14
	MUL R13, R14, R13
	ADD R13, R12, R12
	ADD $1, R9
	ADD $2, R10
	SUB $1, R11
	B scalaru8_arm64_scalar_tail

scalaru8_arm64_store:
	// centeredScore = 2*rawSum - 255*querySum.
	MOVD R12, R13
	LSL $1, R13
	MOVD R6, R14
	LSL $8, R14
	SUB R6, R14, R14
	SUB R14, R13, R13
	MOVD R13, (R0)
	ADD $8, R0
	SUB $1, R5
	B scalaru8_arm64_row_loop

scalaru8_arm64_done:
	RET

// func dotScalarU8CenteredIndexedARM64Int32(dst []int64, codes []byte, query []ScalarU8CenteredCode, rowIDs []uint32, dims int, rows int, querySum int64)
//
// Preconditions are checked by the Go wrapper: rows <= len(dst,rowIDs), dims is
// within dotScalarU8CenteredIndexedARM64Int32MaxDims, len(query) >= dims, and
// every row ID addresses a full row in codes. This bounded-dimension variant
// keeps q*row partial sums in int32 vector lanes and widens once per row at the
// final reduction, avoiding the per-32-dimension SADDLP/int64 accumulation cost
// in the fully overflow-safe kernel above.
TEXT ·dotScalarU8CenteredIndexedARM64Int32(SB), NOSPLIT, $0-120
	MOVD dst_base+0(FP), R0
	MOVD codes_base+24(FP), R1
	MOVD query_base+48(FP), R2
	MOVD rowIDs_base+72(FP), R3
	MOVD dims+96(FP), R4
	MOVD rows+104(FP), R5
	MOVD querySum+112(FP), R6

scalaru8_arm64_i32_pair_loop:
	CMP $2, R5
	BLT scalaru8_arm64_i32_row_loop
	MOVWU (R3), R7               // first row ID
	MOVWU 4(R3), R8              // second row ID
	ADD $8, R3
	MUL R4, R7, R7               // first row offset in bytes
	MUL R4, R8, R8               // second row offset in bytes
	ADD R1, R7, R9               // first row pointer
	ADD R1, R8, R15              // second row pointer
	MOVD R2, R10                 // query pointer
	MOVD R4, R11                 // remaining dims

	// Keep one set of int32 accumulators per row. Loading each query vector once
	// for both indexed rows cuts query traffic without changing the odd-row path.
	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	VEOR V4.B16, V4.B16, V4.B16
	VEOR V5.B16, V5.B16, V5.B16
	VEOR V6.B16, V6.B16, V6.B16
	VEOR V7.B16, V7.B16, V7.B16
	VEOR V8.B16, V8.B16, V8.B16
	VEOR V9.B16, V9.B16, V9.B16
	VEOR V10.B16, V10.B16, V10.B16
	VEOR V11.B16, V11.B16, V11.B16
	VEOR V12.B16, V12.B16, V12.B16
	VEOR V13.B16, V13.B16, V13.B16
	VEOR V14.B16, V14.B16, V14.B16
	VEOR V15.B16, V15.B16, V15.B16

	CMP $32, R11
	BLT scalaru8_arm64_i32_pair_tail16

scalaru8_arm64_i32_pair_loop32:
	VLD1.P 16(R9), [V16.B16]
	VLD1.P 16(R9), [V17.B16]
	VLD1.P 16(R15), [V18.B16]
	VLD1.P 16(R15), [V19.B16]
	VLD1.P 32(R10), [V20.H8, V21.H8]
	VLD1.P 32(R10), [V22.H8, V23.H8]

	VUXTL V16.B8, V24.H8
	VUXTL2 V16.B16, V25.H8
	VUXTL V17.B8, V26.H8
	VUXTL2 V17.B16, V27.H8
	VUXTL V18.B8, V28.H8
	VUXTL2 V18.B16, V29.H8
	VUXTL V19.B8, V30.H8
	VUXTL2 V19.B16, V31.H8

	WORD $0x0E788280              // SMLAL V0.4S, V20.4H, V24.4H
	WORD $0x4E788281              // SMLAL2 V1.4S, V20.8H, V24.8H
	WORD $0x0E7982A2              // SMLAL V2.4S, V21.4H, V25.4H
	WORD $0x4E7982A3              // SMLAL2 V3.4S, V21.8H, V25.8H
	WORD $0x0E7A82C4              // SMLAL V4.4S, V22.4H, V26.4H
	WORD $0x4E7A82C5              // SMLAL2 V5.4S, V22.8H, V26.8H
	WORD $0x0E7B82E6              // SMLAL V6.4S, V23.4H, V27.4H
	WORD $0x4E7B82E7              // SMLAL2 V7.4S, V23.8H, V27.8H

	WORD $0x0E7C8288              // SMLAL V8.4S, V20.4H, V28.4H
	WORD $0x4E7C8289              // SMLAL2 V9.4S, V20.8H, V28.8H
	WORD $0x0E7D82AA              // SMLAL V10.4S, V21.4H, V29.4H
	WORD $0x4E7D82AB              // SMLAL2 V11.4S, V21.8H, V29.8H
	WORD $0x0E7E82CC              // SMLAL V12.4S, V22.4H, V30.4H
	WORD $0x4E7E82CD              // SMLAL2 V13.4S, V22.8H, V30.8H
	WORD $0x0E7F82EE              // SMLAL V14.4S, V23.4H, V31.4H
	WORD $0x4E7F82EF              // SMLAL2 V15.4S, V23.8H, V31.8H

	SUB $32, R11
	CMP $32, R11
	BGE scalaru8_arm64_i32_pair_loop32

scalaru8_arm64_i32_pair_tail16:
	CMP $16, R11
	BLT scalaru8_arm64_i32_pair_reduce

	VLD1.P 16(R9), [V16.B16]
	VLD1.P 16(R15), [V18.B16]
	VLD1.P 32(R10), [V20.H8, V21.H8]
	VUXTL V16.B8, V24.H8
	VUXTL2 V16.B16, V25.H8
	VUXTL V18.B8, V28.H8
	VUXTL2 V18.B16, V29.H8

	WORD $0x0E788280              // SMLAL V0.4S, V20.4H, V24.4H
	WORD $0x4E788281              // SMLAL2 V1.4S, V20.8H, V24.8H
	WORD $0x0E7982A2              // SMLAL V2.4S, V21.4H, V25.4H
	WORD $0x4E7982A3              // SMLAL2 V3.4S, V21.8H, V25.8H
	WORD $0x0E7C8288              // SMLAL V8.4S, V20.4H, V28.4H
	WORD $0x4E7C8289              // SMLAL2 V9.4S, V20.8H, V28.8H
	WORD $0x0E7D82AA              // SMLAL V10.4S, V21.4H, V29.4H
	WORD $0x4E7D82AB              // SMLAL2 V11.4S, V21.8H, V29.8H
	SUB $16, R11

scalaru8_arm64_i32_pair_reduce:
	WORD $0x4EA02800              // SADDLP V0.2D, V0.4S
	WORD $0x4EA02821              // SADDLP V1.2D, V1.4S
	WORD $0x4EA02842              // SADDLP V2.2D, V2.4S
	WORD $0x4EA02863              // SADDLP V3.2D, V3.4S
	WORD $0x4EA02884              // SADDLP V4.2D, V4.4S
	WORD $0x4EA028A5              // SADDLP V5.2D, V5.4S
	WORD $0x4EA028C6              // SADDLP V6.2D, V6.4S
	WORD $0x4EA028E7              // SADDLP V7.2D, V7.4S
	WORD $0x4EE48400              // ADD V0.2D, V0.2D, V4.2D
	WORD $0x4EE58421              // ADD V1.2D, V1.2D, V5.2D
	WORD $0x4EE68442              // ADD V2.2D, V2.2D, V6.2D
	WORD $0x4EE78463              // ADD V3.2D, V3.2D, V7.2D
	WORD $0x4EE28400              // ADD V0.2D, V0.2D, V2.2D
	WORD $0x4EE38421              // ADD V1.2D, V1.2D, V3.2D
	WORD $0x4EE18400              // ADD V0.2D, V0.2D, V1.2D
	VMOV V0.D[0], R12
	VMOV V0.D[1], R13
	ADD R13, R12, R12

	WORD $0x4EA02908              // SADDLP V8.2D, V8.4S
	WORD $0x4EA02929              // SADDLP V9.2D, V9.4S
	WORD $0x4EA0294A              // SADDLP V10.2D, V10.4S
	WORD $0x4EA0296B              // SADDLP V11.2D, V11.4S
	WORD $0x4EA0298C              // SADDLP V12.2D, V12.4S
	WORD $0x4EA029AD              // SADDLP V13.2D, V13.4S
	WORD $0x4EA029CE              // SADDLP V14.2D, V14.4S
	WORD $0x4EA029EF              // SADDLP V15.2D, V15.4S
	WORD $0x4EEC8508              // ADD V8.2D, V8.2D, V12.2D
	WORD $0x4EED8529              // ADD V9.2D, V9.2D, V13.2D
	WORD $0x4EEE854A              // ADD V10.2D, V10.2D, V14.2D
	WORD $0x4EEF856B              // ADD V11.2D, V11.2D, V15.2D
	WORD $0x4EEA8508              // ADD V8.2D, V8.2D, V10.2D
	WORD $0x4EEB8529              // ADD V9.2D, V9.2D, V11.2D
	WORD $0x4EE98508              // ADD V8.2D, V8.2D, V9.2D
	VMOV V8.D[0], R7
	VMOV V8.D[1], R8
	ADD R8, R7, R7

scalaru8_arm64_i32_pair_scalar_tail:
	CBZ R11, scalaru8_arm64_i32_pair_store
	MOVBU (R9), R13
	MOVBU (R15), R14
	MOVH (R10), R8
	SXTH R8, R8
	MUL R13, R8, R13
	MUL R14, R8, R14
	ADD R13, R12, R12
	ADD R14, R7, R7
	ADD $1, R9
	ADD $1, R15
	ADD $2, R10
	SUB $1, R11
	B scalaru8_arm64_i32_pair_scalar_tail

scalaru8_arm64_i32_pair_store:
	MOVD R6, R14
	LSL $8, R14
	SUB R6, R14, R14            // 255*querySum
	MOVD R12, R13
	LSL $1, R13
	SUB R14, R13, R13
	LSL $1, R7
	SUB R14, R7, R7
	MOVD R13, (R0)
	MOVD R7, 8(R0)
	ADD $16, R0
	SUB $2, R5
	B scalaru8_arm64_i32_pair_loop

scalaru8_arm64_i32_row_loop:
	CBZ R5, scalaru8_arm64_i32_done
	MOVWU (R3), R7               // row ID
	ADD $4, R3
	MUL R4, R7, R8               // row offset in bytes (dims is byte width)
	ADD R1, R8, R9               // row pointer
	MOVD R2, R10                 // query pointer
	MOVD R4, R11                 // remaining dims

	// Initialize eight int32 vector accumulators. The Go wrapper only dispatches
	// here for dimensions whose worst-case lane sums fit in signed int32.
	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	VEOR V4.B16, V4.B16, V4.B16
	VEOR V5.B16, V5.B16, V5.B16
	VEOR V6.B16, V6.B16, V6.B16
	VEOR V7.B16, V7.B16, V7.B16

	CMP $32, R11
	BLT scalaru8_arm64_i32_tail16

scalaru8_arm64_i32_loop32:
	// Load 32 row bytes and 32 int16 centered query values.
	VLD1.P 16(R9), [V16.B16]
	VLD1.P 16(R9), [V17.B16]
	VLD1.P 32(R10), [V20.H8, V21.H8]
	VLD1.P 32(R10), [V22.H8, V23.H8]

	// Zero-extend row bytes to int16 lanes: V16 -> V24,V25; V17 -> V26,V27.
	VUXTL V16.B8, V24.H8
	VUXTL2 V16.B16, V25.H8
	VUXTL V17.B8, V26.H8
	VUXTL2 V17.B16, V27.H8

	// q(int16) * row(uint8 widened to positive int16) accumulates into int32.
	WORD $0x0E788280              // SMLAL V0.4S, V20.4H, V24.4H
	WORD $0x4E788281              // SMLAL2 V1.4S, V20.8H, V24.8H
	WORD $0x0E7982A2              // SMLAL V2.4S, V21.4H, V25.4H
	WORD $0x4E7982A3              // SMLAL2 V3.4S, V21.8H, V25.8H
	WORD $0x0E7A82C4              // SMLAL V4.4S, V22.4H, V26.4H
	WORD $0x4E7A82C5              // SMLAL2 V5.4S, V22.8H, V26.8H
	WORD $0x0E7B82E6              // SMLAL V6.4S, V23.4H, V27.4H
	WORD $0x4E7B82E7              // SMLAL2 V7.4S, V23.8H, V27.8H

	SUB $32, R11
	CMP $32, R11
	BGE scalaru8_arm64_i32_loop32

scalaru8_arm64_i32_tail16:
	CMP $16, R11
	BLT scalaru8_arm64_i32_reduce

	VLD1.P 16(R9), [V16.B16]
	VLD1.P 32(R10), [V20.H8, V21.H8]
	VUXTL V16.B8, V24.H8
	VUXTL2 V16.B16, V25.H8

	WORD $0x0E788280              // SMLAL V0.4S, V20.4H, V24.4H
	WORD $0x4E788281              // SMLAL2 V1.4S, V20.8H, V24.8H
	WORD $0x0E7982A2              // SMLAL V2.4S, V21.4H, V25.4H
	WORD $0x4E7982A3              // SMLAL2 V3.4S, V21.8H, V25.8H
	SUB $16, R11

scalaru8_arm64_i32_reduce:
	// Widen each int32 accumulator to int64 once per row, then reuse the same
	// int64 tree reduction shape as the overflow-safe kernel.
	WORD $0x4EA02800              // SADDLP V0.2D, V0.4S
	WORD $0x4EA02821              // SADDLP V1.2D, V1.4S
	WORD $0x4EA02842              // SADDLP V2.2D, V2.4S
	WORD $0x4EA02863              // SADDLP V3.2D, V3.4S
	WORD $0x4EA02884              // SADDLP V4.2D, V4.4S
	WORD $0x4EA028A5              // SADDLP V5.2D, V5.4S
	WORD $0x4EA028C6              // SADDLP V6.2D, V6.4S
	WORD $0x4EA028E7              // SADDLP V7.2D, V7.4S
	WORD $0x4EE48400              // ADD V0.2D, V0.2D, V4.2D
	WORD $0x4EE58421              // ADD V1.2D, V1.2D, V5.2D
	WORD $0x4EE68442              // ADD V2.2D, V2.2D, V6.2D
	WORD $0x4EE78463              // ADD V3.2D, V3.2D, V7.2D
	WORD $0x4EE28400              // ADD V0.2D, V0.2D, V2.2D
	WORD $0x4EE38421              // ADD V1.2D, V1.2D, V3.2D
	WORD $0x4EE18400              // ADD V0.2D, V0.2D, V1.2D
	VMOV V0.D[0], R12
	VMOV V0.D[1], R13
	ADD R13, R12, R12

scalaru8_arm64_i32_scalar_tail:
	CBZ R11, scalaru8_arm64_i32_store
	MOVBU (R9), R13
	MOVH (R10), R14
	SXTH R14, R14
	MUL R13, R14, R13
	ADD R13, R12, R12
	ADD $1, R9
	ADD $2, R10
	SUB $1, R11
	B scalaru8_arm64_i32_scalar_tail

scalaru8_arm64_i32_store:
	// centeredScore = 2*rawSum - 255*querySum.
	MOVD R12, R13
	LSL $1, R13
	MOVD R6, R14
	LSL $8, R14
	SUB R6, R14, R14
	SUB R14, R13, R13
	MOVD R13, (R0)
	ADD $8, R0
	SUB $1, R5
	B scalaru8_arm64_i32_row_loop

scalaru8_arm64_i32_done:
	RET

// ARMv8.2-A SDOT Vd.4S, Vn.16B, Vm.16B and NEON helper encodings
#define SDOT_4S(vd, vn, vm)  WORD $(0x4E809400 | ((vm)<<16) | ((vn)<<5) | (vd))
#define SHRN_8B_1(vd, vn)    WORD $(0x0F0F8400 | ((vn)<<5) | (vd))
#define SHRN2_16B_1(vd, vn)  WORD $(0x4F0F8400 | ((vn)<<5) | (vd))
#define UZP1_16B(vd, vn, vm) WORD $(0x4E001800 | ((vm)<<16) | ((vn)<<5) | (vd))
#define SADDLP_2D(vd, vn)    WORD $(0x4EA02800 | ((vn)<<5) | (vd))

// func dotScalarU8CenteredIndexedARM64SDOT(dst []int64, codes []byte, queryHalf []int8, rowByteSums []uint32, rowIDs []uint32, dims int, rows int, querySum int64)
//
// Prepared-byte ARM64 SDOT kernel. Each unsigned row byte c is biased by XOR 0x80
// into signed int8 b = c - 128, and SDOT accumulates S = sum((c - 128) * queryHalf).
// Since q_i = 2*queryHalf_i + 1 and sum(q) = 2*sum(queryHalf) + dims, the exact
// centered score is:
//
//   4*S + 2*rowByteSum + querySum - 256*dims
TEXT ·dotScalarU8CenteredIndexedARM64SDOT(SB), NOSPLIT, $0-144
	MOVD dst_base+0(FP), R0
	MOVD codes_base+24(FP), R1
	MOVD queryHalf_base+48(FP), R2
	MOVD rowByteSums_base+72(FP), R3
	MOVD rowIDs_base+96(FP), R4
	MOVD dims+120(FP), R5
	MOVD rows+128(FP), R6
	MOVD querySum+136(FP), R7

	// Precompute biasConst = querySum - 256*dims in R7.
	LSL $8, R5, R8
	SUB R8, R7, R7

	// Broadcast 0x80 into all 16 byte lanes of V31 for unsigned->signed bias.
	MOVD $0x8080808080808080, R8
	VDUP R8, V31.D2

scalaru8_arm64_sdot_four_loop:
	CMP $4, R6
	BLT scalaru8_arm64_sdot_row_loop

	MOVWU (R4), R8
	MOVWU 4(R4), R9
	MOVWU 8(R4), R10
	MOVWU 12(R4), R11
	ADD $16, R4

	MOVWU (R3)(R8<<2), R20
	MOVWU (R3)(R9<<2), R21
	MOVWU (R3)(R10<<2), R22
	MOVWU (R3)(R11<<2), R23

	MUL R5, R8, R8
	MUL R5, R9, R9
	MUL R5, R10, R10
	MUL R5, R11, R11
	ADD R1, R8, R8
	ADD R1, R9, R9
	ADD R1, R10, R10
	ADD R1, R11, R11

	MOVD R2, R12
	MOVD R5, R13

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	VEOR V4.B16, V4.B16, V4.B16
	VEOR V5.B16, V5.B16, V5.B16
	VEOR V6.B16, V6.B16, V6.B16
	VEOR V7.B16, V7.B16, V7.B16

	CMP $32, R13
	BLT scalaru8_arm64_sdot_four_tail16

scalaru8_arm64_sdot_four_loop32:
	VLD1.P 16(R12), [V16.B16]
	VLD1.P 16(R12), [V17.B16]

	VLD1.P 16(R8), [V18.B16]
	VLD1.P 16(R8), [V19.B16]
	VEOR V31.B16, V18.B16, V18.B16
	VEOR V31.B16, V19.B16, V19.B16
	SDOT_4S(0, 18, 16)
	SDOT_4S(4, 19, 17)

	VLD1.P 16(R9), [V20.B16]
	VLD1.P 16(R9), [V21.B16]
	VEOR V31.B16, V20.B16, V20.B16
	VEOR V31.B16, V21.B16, V21.B16
	SDOT_4S(1, 20, 16)
	SDOT_4S(5, 21, 17)

	VLD1.P 16(R10), [V22.B16]
	VLD1.P 16(R10), [V23.B16]
	VEOR V31.B16, V22.B16, V22.B16
	VEOR V31.B16, V23.B16, V23.B16
	SDOT_4S(2, 22, 16)
	SDOT_4S(6, 23, 17)

	VLD1.P 16(R11), [V24.B16]
	VLD1.P 16(R11), [V25.B16]
	VEOR V31.B16, V24.B16, V24.B16
	VEOR V31.B16, V25.B16, V25.B16
	SDOT_4S(3, 24, 16)
	SDOT_4S(7, 25, 17)

	SUB $32, R13
	CMP $32, R13
	BGE scalaru8_arm64_sdot_four_loop32

scalaru8_arm64_sdot_four_tail16:
	CMP $16, R13
	BLT scalaru8_arm64_sdot_four_reduce

	VLD1.P 16(R12), [V16.B16]

	VLD1.P 16(R8), [V18.B16]
	VEOR V31.B16, V18.B16, V18.B16
	SDOT_4S(0, 18, 16)

	VLD1.P 16(R9), [V20.B16]
	VEOR V31.B16, V20.B16, V20.B16
	SDOT_4S(1, 20, 16)

	VLD1.P 16(R10), [V22.B16]
	VEOR V31.B16, V22.B16, V22.B16
	SDOT_4S(2, 22, 16)

	VLD1.P 16(R11), [V24.B16]
	VEOR V31.B16, V24.B16, V24.B16
	SDOT_4S(3, 24, 16)

	SUB $16, R13

scalaru8_arm64_sdot_four_reduce:
	VADD V4.S4, V0.S4, V0.S4
	VADD V5.S4, V1.S4, V1.S4
	VADD V6.S4, V2.S4, V2.S4
	VADD V7.S4, V3.S4, V3.S4

	WORD $0x4EA02800              // SADDLP V0.2D, V0.4S
	WORD $0x4EA02821              // SADDLP V1.2D, V1.4S
	WORD $0x4EA02842              // SADDLP V2.2D, V2.4S
	WORD $0x4EA02863              // SADDLP V3.2D, V3.4S

	VMOV V0.D[0], R14
	VMOV V0.D[1], R24
	ADD R24, R14, R14

	VMOV V1.D[0], R15
	VMOV V1.D[1], R24
	ADD R24, R15, R15

	VMOV V2.D[0], R16
	VMOV V2.D[1], R24
	ADD R24, R16, R16

	VMOV V3.D[0], R17
	VMOV V3.D[1], R24
	ADD R24, R17, R17

scalaru8_arm64_sdot_four_scalar_tail:
	CBZ R13, scalaru8_arm64_sdot_four_store
	MOVB (R12), R24
	MOVBU (R8), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R14, R14

	MOVBU (R9), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R15, R15

	MOVBU (R10), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R16, R16

	MOVBU (R11), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R17, R17

	ADD $1, R8
	ADD $1, R9
	ADD $1, R10
	ADD $1, R11
	ADD $1, R12
	SUB $1, R13
	B scalaru8_arm64_sdot_four_scalar_tail

scalaru8_arm64_sdot_four_store:
	LSL $2, R14, R14
	ADD R20<<1, R14, R14
	ADD R7, R14, R14
	MOVD R14, (R0)

	LSL $2, R15, R15
	ADD R21<<1, R15, R15
	ADD R7, R15, R15
	MOVD R15, 8(R0)

	LSL $2, R16, R16
	ADD R22<<1, R16, R16
	ADD R7, R16, R16
	MOVD R16, 16(R0)

	LSL $2, R17, R17
	ADD R23<<1, R17, R17
	ADD R7, R17, R17
	MOVD R17, 24(R0)

	ADD $32, R0
	SUB $4, R6
	B scalaru8_arm64_sdot_four_loop

scalaru8_arm64_sdot_row_loop:
	CBZ R6, scalaru8_arm64_sdot_done

	MOVWU (R4), R8
	ADD $4, R4
	MOVWU (R3)(R8<<2), R20
	MUL R5, R8, R8
	ADD R1, R8, R8
	MOVD R2, R12
	MOVD R5, R13

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16

	CMP $32, R13
	BLT scalaru8_arm64_sdot_row_tail16

scalaru8_arm64_sdot_row_loop32:
	VLD1.P 16(R12), [V16.B16]
	VLD1.P 16(R12), [V17.B16]
	VLD1.P 16(R8), [V18.B16]
	VLD1.P 16(R8), [V19.B16]
	VEOR V31.B16, V18.B16, V18.B16
	VEOR V31.B16, V19.B16, V19.B16
	SDOT_4S(0, 18, 16)
	SDOT_4S(1, 19, 17)
	SUB $32, R13
	CMP $32, R13
	BGE scalaru8_arm64_sdot_row_loop32

scalaru8_arm64_sdot_row_tail16:
	CMP $16, R13
	BLT scalaru8_arm64_sdot_row_reduce
	VLD1.P 16(R12), [V16.B16]
	VLD1.P 16(R8), [V18.B16]
	VEOR V31.B16, V18.B16, V18.B16
	SDOT_4S(0, 18, 16)
	SUB $16, R13

scalaru8_arm64_sdot_row_reduce:
	VADD V1.S4, V0.S4, V0.S4
	WORD $0x4EA02800              // SADDLP V0.2D, V0.4S
	VMOV V0.D[0], R14
	VMOV V0.D[1], R24
	ADD R24, R14, R14

scalaru8_arm64_sdot_row_scalar_tail:
	CBZ R13, scalaru8_arm64_sdot_row_store
	MOVB (R12), R24
	MOVBU (R8), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R14, R14
	ADD $1, R8
	ADD $1, R12
	SUB $1, R13
	B scalaru8_arm64_sdot_row_scalar_tail

scalaru8_arm64_sdot_row_store:
	LSL $2, R14, R14
	ADD R20<<1, R14, R14
	ADD R7, R14, R14
	MOVD R14, (R0)
	ADD $8, R0
	SUB $1, R6
	B scalaru8_arm64_sdot_row_loop

scalaru8_arm64_sdot_done:
	RET

// func scalarU8CenteredDotARM64Int32(row []byte, query []ScalarU8CenteredCode, querySum int64) int64
TEXT ·scalarU8CenteredDotARM64Int32(SB), NOSPLIT, $0-64
	MOVD row_base+0(FP), R9
	MOVD row_len+8(FP), R11
	MOVD query_base+24(FP), R10
	MOVD querySum+48(FP), R6

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	VEOR V4.B16, V4.B16, V4.B16
	VEOR V5.B16, V5.B16, V5.B16
	VEOR V6.B16, V6.B16, V6.B16
	VEOR V7.B16, V7.B16, V7.B16

	CMP $32, R11
	BLT scalaru8_single_arm64_tail16

scalaru8_single_arm64_loop32:
	VLD1.P 16(R9), [V16.B16]
	VLD1.P 16(R9), [V17.B16]
	VLD1.P 32(R10), [V20.H8, V21.H8]
	VLD1.P 32(R10), [V22.H8, V23.H8]

	VUXTL V16.B8, V24.H8
	VUXTL2 V16.B16, V25.H8
	VUXTL V17.B8, V26.H8
	VUXTL2 V17.B16, V27.H8

	WORD $0x0E788280              // SMLAL V0.4S, V20.4H, V24.4H
	WORD $0x4E788281              // SMLAL2 V1.4S, V20.8H, V24.8H
	WORD $0x0E7982A2              // SMLAL V2.4S, V21.4H, V25.4H
	WORD $0x4E7982A3              // SMLAL2 V3.4S, V21.8H, V25.8H
	WORD $0x0E7A82C4              // SMLAL V4.4S, V22.4H, V26.4H
	WORD $0x4E7A82C5              // SMLAL2 V5.4S, V22.8H, V26.8H
	WORD $0x0E7B82E6              // SMLAL V6.4S, V23.4H, V27.4H
	WORD $0x4E7B82E7              // SMLAL2 V7.4S, V23.8H, V27.8H

	SUB $32, R11
	CMP $32, R11
	BGE scalaru8_single_arm64_loop32

scalaru8_single_arm64_tail16:
	CMP $16, R11
	BLT scalaru8_single_arm64_reduce

	VLD1.P 16(R9), [V16.B16]
	VLD1.P 32(R10), [V20.H8, V21.H8]
	VUXTL V16.B8, V24.H8
	VUXTL2 V16.B16, V25.H8

	WORD $0x0E788280              // SMLAL V0.4S, V20.4H, V24.4H
	WORD $0x4E788281              // SMLAL2 V1.4S, V20.8H, V24.8H
	WORD $0x0E7982A2              // SMLAL V2.4S, V21.4H, V25.4H
	WORD $0x4E7982A3              // SMLAL2 V3.4S, V21.8H, V25.8H
	SUB $16, R11

scalaru8_single_arm64_reduce:
	WORD $0x4EA02800              // SADDLP V0.2D, V0.4S
	WORD $0x4EA02821              // SADDLP V1.2D, V1.4S
	WORD $0x4EA02842              // SADDLP V2.2D, V2.4S
	WORD $0x4EA02863              // SADDLP V3.2D, V3.4S
	WORD $0x4EA02884              // SADDLP V4.2D, V4.4S
	WORD $0x4EA028A5              // SADDLP V5.2D, V5.4S
	WORD $0x4EA028C6              // SADDLP V6.2D, V6.4S
	WORD $0x4EA028E7              // SADDLP V7.2D, V7.4S
	WORD $0x4EE48400              // ADD V0.2D, V0.2D, V4.2D
	WORD $0x4EE58421              // ADD V1.2D, V1.2D, V5.2D
	WORD $0x4EE68442              // ADD V2.2D, V2.2D, V6.2D
	WORD $0x4EE78463              // ADD V3.2D, V3.2D, V7.2D
	WORD $0x4EE28400              // ADD V0.2D, V0.2D, V2.2D
	WORD $0x4EE38421              // ADD V1.2D, V1.2D, V3.2D
	WORD $0x4EE18400              // ADD V0.2D, V0.2D, V1.2D
	VMOV V0.D[0], R12
	VMOV V0.D[1], R13
	ADD R13, R12, R12

scalaru8_single_arm64_scalar_tail:
	CBZ R11, scalaru8_single_arm64_store
	MOVBU (R9), R13
	MOVH (R10), R14
	SXTH R14, R14
	MUL R13, R14, R13
	ADD R13, R12, R12
	ADD $1, R9
	ADD $2, R10
	SUB $1, R11
	B scalaru8_single_arm64_scalar_tail

scalaru8_single_arm64_store:
	MOVD R12, R13
	LSL $1, R13
	MOVD R6, R14
	LSL $8, R14
	SUB R6, R14, R14
	SUB R14, R13, R13
	MOVD R13, ret+56(FP)
	RET

// func dotScalarU8CenteredIndexedARM64SDOTInt16(dst []int64, codes []byte, query []ScalarU8CenteredCode, rowIDs []uint32, dims int, rows int, querySum int64)
//
// ARMv8.2-A SDOT kernel for centered int16 queries in [-255, 255] without
// precomputed rowByteSums. Each query lane q[i] is decomposed on the fly into
// h[i] = q[i] >> 1 (signed int8 in [-128, 127], via SHRN/SHRN2 #1) and
// r[i] = q[i] & 1 (in {0, 1}, via UZP1 + AND 1), so q[i] = 2*h[i] + r[i].
// Each unsigned row byte c[i] is biased via XOR 0x80 into signed int8
// b[i] = c[i] - 128. SDOT accumulates S_hi = sum(b[i]*h[i]) and
// S_lo = sum(b[i]*r[i]), giving sum(q[i]*(c[i]-128)) = 2*S_hi + S_lo and exact
// centered score 2*sum(q[i]*(c[i]-128)) + querySum.
TEXT ·dotScalarU8CenteredIndexedARM64SDOTInt16(SB), NOSPLIT, $0-120
	MOVD dst_base+0(FP), R0
	MOVD codes_base+24(FP), R1
	MOVD query_base+48(FP), R2
	MOVD rowIDs_base+72(FP), R3
	MOVD dims+96(FP), R4
	MOVD rows+104(FP), R5
	MOVD querySum+112(FP), R6

	MOVD $0x8080808080808080, R7
	VDUP R7, V31.D2
	MOVD $0x0101010101010101, R7
	VDUP R7, V30.D2

scalaru8_sdot_i16_four_loop:
	CMP $4, R5
	BLT scalaru8_sdot_i16_row_loop

	MOVWU (R3), R8
	MOVWU 4(R3), R9
	MOVWU 8(R3), R10
	MOVWU 12(R3), R11
	ADD $16, R3

	MUL R4, R8, R8
	MUL R4, R9, R9
	MUL R4, R10, R10
	MUL R4, R11, R11
	ADD R1, R8, R8
	ADD R1, R9, R9
	ADD R1, R10, R10
	ADD R1, R11, R11

	MOVD R2, R12
	MOVD R4, R13

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16
	VEOR V4.B16, V4.B16, V4.B16
	VEOR V5.B16, V5.B16, V5.B16
	VEOR V6.B16, V6.B16, V6.B16
	VEOR V7.B16, V7.B16, V7.B16
	VEOR V8.B16, V8.B16, V8.B16
	VEOR V9.B16, V9.B16, V9.B16
	VEOR V10.B16, V10.B16, V10.B16
	VEOR V11.B16, V11.B16, V11.B16
	VEOR V12.B16, V12.B16, V12.B16
	VEOR V13.B16, V13.B16, V13.B16
	VEOR V14.B16, V14.B16, V14.B16
	VEOR V15.B16, V15.B16, V15.B16

	CMP $32, R13
	BLT scalaru8_sdot_i16_four_tail16

scalaru8_sdot_i16_four_loop32:
	// Unpack 32 int16 query lanes once for all 4 rows.
	VLD1.P 32(R12), [V16.H8, V17.H8]
	VLD1.P 32(R12), [V18.H8, V19.H8]
	SHRN_8B_1(20, 16)
	SHRN2_16B_1(20, 17)
	SHRN_8B_1(21, 18)
	SHRN2_16B_1(21, 19)
	UZP1_16B(22, 16, 17)
	UZP1_16B(23, 18, 19)
	VAND V30.B16, V22.B16, V22.B16
	VAND V30.B16, V23.B16, V23.B16

	// Row 0
	VLD1.P 16(R8), [V24.B16]
	VLD1.P 16(R8), [V25.B16]
	VEOR V31.B16, V24.B16, V24.B16
	VEOR V31.B16, V25.B16, V25.B16
	SDOT_4S(0, 24, 20)
	SDOT_4S(8, 25, 21)
	SDOT_4S(4, 24, 22)
	SDOT_4S(12, 25, 23)

	// Row 1
	VLD1.P 16(R9), [V26.B16]
	VLD1.P 16(R9), [V27.B16]
	VEOR V31.B16, V26.B16, V26.B16
	VEOR V31.B16, V27.B16, V27.B16
	SDOT_4S(1, 26, 20)
	SDOT_4S(9, 27, 21)
	SDOT_4S(5, 26, 22)
	SDOT_4S(13, 27, 23)

	// Row 2
	VLD1.P 16(R10), [V24.B16]
	VLD1.P 16(R10), [V25.B16]
	VEOR V31.B16, V24.B16, V24.B16
	VEOR V31.B16, V25.B16, V25.B16
	SDOT_4S(2, 24, 20)
	SDOT_4S(10, 25, 21)
	SDOT_4S(6, 24, 22)
	SDOT_4S(14, 25, 23)

	// Row 3
	VLD1.P 16(R11), [V26.B16]
	VLD1.P 16(R11), [V27.B16]
	VEOR V31.B16, V26.B16, V26.B16
	VEOR V31.B16, V27.B16, V27.B16
	SDOT_4S(3, 26, 20)
	SDOT_4S(11, 27, 21)
	SDOT_4S(7, 26, 22)
	SDOT_4S(15, 27, 23)

	SUB $32, R13
	CMP $32, R13
	BGE scalaru8_sdot_i16_four_loop32

scalaru8_sdot_i16_four_tail16:
	CMP $16, R13
	BLT scalaru8_sdot_i16_four_reduce

	VLD1.P 32(R12), [V16.H8, V17.H8]
	SHRN_8B_1(20, 16)
	SHRN2_16B_1(20, 17)
	UZP1_16B(22, 16, 17)
	VAND V30.B16, V22.B16, V22.B16

	VLD1.P 16(R8), [V24.B16]
	VEOR V31.B16, V24.B16, V24.B16
	SDOT_4S(0, 24, 20)
	SDOT_4S(4, 24, 22)

	VLD1.P 16(R9), [V26.B16]
	VEOR V31.B16, V26.B16, V26.B16
	SDOT_4S(1, 26, 20)
	SDOT_4S(5, 26, 22)

	VLD1.P 16(R10), [V24.B16]
	VEOR V31.B16, V24.B16, V24.B16
	SDOT_4S(2, 24, 20)
	SDOT_4S(6, 24, 22)

	VLD1.P 16(R11), [V26.B16]
	VEOR V31.B16, V26.B16, V26.B16
	SDOT_4S(3, 26, 20)
	SDOT_4S(7, 26, 22)

	SUB $16, R13

scalaru8_sdot_i16_four_reduce:
	VADD V8.S4, V0.S4, V0.S4
	VADD V9.S4, V1.S4, V1.S4
	VADD V10.S4, V2.S4, V2.S4
	VADD V11.S4, V3.S4, V3.S4
	VADD V12.S4, V4.S4, V4.S4
	VADD V13.S4, V5.S4, V5.S4
	VADD V14.S4, V6.S4, V6.S4
	VADD V15.S4, V7.S4, V7.S4

	SADDLP_2D(0, 0)
	SADDLP_2D(1, 1)
	SADDLP_2D(2, 2)
	SADDLP_2D(3, 3)
	SADDLP_2D(4, 4)
	SADDLP_2D(5, 5)
	SADDLP_2D(6, 6)
	SADDLP_2D(7, 7)

	// R14..R17 = 2*S_hi + S_lo = sum_{vec}(q * (c - 128))
	VMOV V0.D[0], R14
	VMOV V0.D[1], R24
	ADD R24, R14, R14
	VMOV V4.D[0], R24
	VMOV V4.D[1], R25
	ADD R25, R24, R24
	ADD R14<<1, R24, R14

	VMOV V1.D[0], R15
	VMOV V1.D[1], R24
	ADD R24, R15, R15
	VMOV V5.D[0], R24
	VMOV V5.D[1], R25
	ADD R25, R24, R24
	ADD R15<<1, R24, R15

	VMOV V2.D[0], R16
	VMOV V2.D[1], R24
	ADD R24, R16, R16
	VMOV V6.D[0], R24
	VMOV V6.D[1], R25
	ADD R25, R24, R24
	ADD R16<<1, R24, R16

	VMOV V3.D[0], R17
	VMOV V3.D[1], R24
	ADD R24, R17, R17
	VMOV V7.D[0], R24
	VMOV V7.D[1], R25
	ADD R25, R24, R24
	ADD R17<<1, R24, R17

scalaru8_sdot_i16_four_scalar_tail:
	CBZ R13, scalaru8_sdot_i16_four_store
	MOVH (R12), R24
	SXTH R24, R24

	MOVBU (R8), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R14, R14

	MOVBU (R9), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R15, R15

	MOVBU (R10), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R16, R16

	MOVBU (R11), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R17, R17

	ADD $1, R8
	ADD $1, R9
	ADD $1, R10
	ADD $1, R11
	ADD $2, R12
	SUB $1, R13
	B scalaru8_sdot_i16_four_scalar_tail

scalaru8_sdot_i16_four_store:
	// centeredScore = 2*sum(q*(c-128)) + querySum
	ADD R14<<1, R6, R14
	MOVD R14, (R0)
	ADD R15<<1, R6, R15
	MOVD R15, 8(R0)
	ADD R16<<1, R6, R16
	MOVD R16, 16(R0)
	ADD R17<<1, R6, R17
	MOVD R17, 24(R0)

	ADD $32, R0
	SUB $4, R5
	B scalaru8_sdot_i16_four_loop

scalaru8_sdot_i16_row_loop:
	CBZ R5, scalaru8_sdot_i16_done

	MOVWU (R3), R8
	ADD $4, R3
	MUL R4, R8, R8
	ADD R1, R8, R8
	MOVD R2, R12
	MOVD R4, R13

	VEOR V0.B16, V0.B16, V0.B16
	VEOR V1.B16, V1.B16, V1.B16
	VEOR V2.B16, V2.B16, V2.B16
	VEOR V3.B16, V3.B16, V3.B16

	CMP $32, R13
	BLT scalaru8_sdot_i16_row_tail16

scalaru8_sdot_i16_row_loop32:
	VLD1.P 32(R12), [V16.H8, V17.H8]
	VLD1.P 32(R12), [V18.H8, V19.H8]
	VLD1.P 16(R8), [V24.B16]
	VLD1.P 16(R8), [V25.B16]

	SHRN_8B_1(20, 16)
	SHRN2_16B_1(20, 17)
	SHRN_8B_1(21, 18)
	SHRN2_16B_1(21, 19)
	UZP1_16B(22, 16, 17)
	UZP1_16B(23, 18, 19)
	VAND V30.B16, V22.B16, V22.B16
	VAND V30.B16, V23.B16, V23.B16

	VEOR V31.B16, V24.B16, V24.B16
	VEOR V31.B16, V25.B16, V25.B16
	SDOT_4S(0, 24, 20)
	SDOT_4S(1, 25, 21)
	SDOT_4S(2, 24, 22)
	SDOT_4S(3, 25, 23)

	SUB $32, R13
	CMP $32, R13
	BGE scalaru8_sdot_i16_row_loop32

scalaru8_sdot_i16_row_tail16:
	CMP $16, R13
	BLT scalaru8_sdot_i16_row_reduce

	VLD1.P 32(R12), [V16.H8, V17.H8]
	VLD1.P 16(R8), [V24.B16]
	SHRN_8B_1(20, 16)
	SHRN2_16B_1(20, 17)
	UZP1_16B(22, 16, 17)
	VAND V30.B16, V22.B16, V22.B16
	VEOR V31.B16, V24.B16, V24.B16
	SDOT_4S(0, 24, 20)
	SDOT_4S(2, 24, 22)
	SUB $16, R13

scalaru8_sdot_i16_row_reduce:
	VADD V1.S4, V0.S4, V0.S4
	VADD V3.S4, V2.S4, V2.S4
	SADDLP_2D(0, 0)
	SADDLP_2D(2, 2)
	VMOV V0.D[0], R14
	VMOV V0.D[1], R24
	ADD R24, R14, R14
	VMOV V2.D[0], R24
	VMOV V2.D[1], R25
	ADD R25, R24, R24
	ADD R14<<1, R24, R14

scalaru8_sdot_i16_row_scalar_tail:
	CBZ R13, scalaru8_sdot_i16_row_store
	MOVH (R12), R24
	SXTH R24, R24
	MOVBU (R8), R25
	SUB $128, R25, R25
	MUL R24, R25, R25
	ADD R25, R14, R14
	ADD $1, R8
	ADD $2, R12
	SUB $1, R13
	B scalaru8_sdot_i16_row_scalar_tail

scalaru8_sdot_i16_row_store:
	ADD R14<<1, R6, R14
	MOVD R14, (R0)
	ADD $8, R0
	SUB $1, R5
	B scalaru8_sdot_i16_row_loop

scalaru8_sdot_i16_done:
	RET
