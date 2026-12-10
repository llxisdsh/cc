//go:build arm64

#include "textflag.h"

// func dwcasLSE(ptr unsafe.Pointer, old1 uint64, old2 unsafe.Pointer, new1 uint64, new2 unsafe.Pointer) bool
//
// CASPAL acquires the payload published with the old pair. On success it
// releases prior writes with the new pair, matching LDAXP and STLXP.
TEXT ·dwcasLSE(SB), NOSPLIT|NOFRAME, $0-41
	MOVD	ptr+0(FP), R5
	MOVD	old1+8(FP), R0
	MOVD	old2+16(FP), R1
	MOVD	new1+24(FP), R2
	MOVD	new2+32(FP), R3
	MOVD	R0, R6
	MOVD	R1, R7
	WORD	$0x4860fca2 // CASPAL (R0, R1), (R5), (R2, R3)
	CMP	R0, R6
	CCMP	EQ, R1, R7, $0
	CSET	EQ, R0
	MOVB	R0, ret+40(FP)
	RET
