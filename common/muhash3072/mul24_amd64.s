//go:build amd64

#include "textflag.h"

#define MUL24_STEP(off) \
	MULXQ off(BX), R8, R9; \
	MOVQ  off(DI), R10; \
	ADCXQ R8, R10; \
	ADOXQ R11, R10; \
	MOVQ  R10, off(DI); \
	MOVQ  R9, R11

// func mul24ADXAsm(z *[48]uint64, a, b *[24]uint64)
// Computes exact 48-limb product z = a * b using BMI2 (MULXQ) + ADX (ADCXQ/ADOXQ).
// Caller guarantees z does not alias a or b.
TEXT ·mul24ADXAsm(SB), NOSPLIT, $0-24
	MOVQ z+0(FP), DI
	MOVQ a+8(FP), SI
	MOVQ b+16(FP), BX

	// Zero z[0..23] before row accumulation.
	XORPS X0, X0
	MOVUPS X0, 0(DI)
	MOVUPS X0, 16(DI)
	MOVUPS X0, 32(DI)
	MOVUPS X0, 48(DI)
	MOVUPS X0, 64(DI)
	MOVUPS X0, 80(DI)
	MOVUPS X0, 96(DI)
	MOVUPS X0, 112(DI)
	MOVUPS X0, 128(DI)
	MOVUPS X0, 144(DI)
	MOVUPS X0, 160(DI)
	MOVUPS X0, 176(DI)

	MOVQ $24, CX

loop:
	MOVQ (SI), DX
	ADDQ $8, SI
	XORQ R11, R11 // clears CF and OF, sets prevHi = 0

	MUL24_STEP(0)
	MUL24_STEP(8)
	MUL24_STEP(16)
	MUL24_STEP(24)
	MUL24_STEP(32)
	MUL24_STEP(40)
	MUL24_STEP(48)
	MUL24_STEP(56)
	MUL24_STEP(64)
	MUL24_STEP(72)
	MUL24_STEP(80)
	MUL24_STEP(88)
	MUL24_STEP(96)
	MUL24_STEP(104)
	MUL24_STEP(112)
	MUL24_STEP(120)
	MUL24_STEP(128)
	MUL24_STEP(136)
	MUL24_STEP(144)
	MUL24_STEP(152)
	MUL24_STEP(160)
	MUL24_STEP(168)
	MUL24_STEP(176)
	MUL24_STEP(184)

	// Final carry word z[i+24] = hi_23 + CF + OF (strictly <= 2^64-1).
	MOVQ  $0, R8
	ADCXQ R8, R11
	ADOXQ R8, R11
	MOVQ  R11, 192(DI)

	ADDQ $8, DI
	DECQ CX
	JNZ  loop
	RET
