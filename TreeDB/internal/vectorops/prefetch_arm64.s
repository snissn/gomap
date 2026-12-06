//go:build arm64 && !purego

#include "textflag.h"

// func PrefetchT0(ptr unsafe.Pointer)
TEXT ·PrefetchT0(SB), NOSPLIT, $0-8
	MOVD ptr+0(FP), R0
	CBZ R0, done
	// PRFM PLDL1KEEP, [X0]
	WORD $0xf9800000
done:
	RET

// func PrefetchRangeT0(ptr unsafe.Pointer, n int)
TEXT ·PrefetchRangeT0(SB), NOSPLIT, $0-16
	MOVD ptr+0(FP), R0
	MOVD n+8(FP), R1
	CBZ R0, done
	CMP $0, R1
	BLE done
loop:
	// PRFM PLDL1KEEP, [X0]
	WORD $0xf9800000
	ADD $64, R0, R0
	SUBS $64, R1, R1
	BGT loop
done:
	RET
