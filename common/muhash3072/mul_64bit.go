package muhash3072

import (
	"math/big"
	"math/bits"
	"unsafe"
)

// Compile-time check on 64-bit targets happens dynamically via bigWordIs64.
const bigWordIs64 = bits.UintSize == 64 && unsafe.Sizeof(big.Word(0)) == 8

// mul24Generic computes the exact 48-limb product z = a * b in portable Go.
func mul24Generic(z *[48]uint64, a, b *[24]uint64) {
	a0 := a[0]
	var carry uint64
	for j := 0; j < 24; j++ {
		hi, lo := bits.Mul64(a0, b[j])
		lo, c := bits.Add64(lo, carry, 0)
		z[j] = lo
		carry = hi + c
	}
	z[24] = carry

	for i := 1; i < 24; i++ {
		ai := a[i]
		carry = 0
		for j := 0; j < 24; j++ {
			hi, lo := bits.Mul64(ai, b[j])
			sum, c1 := bits.Add64(z[i+j], lo, 0)
			sum, c2 := bits.Add64(sum, carry, 0)
			z[i+j] = sum
			carry = hi + c1 + c2
		}
		z[i+24] = carry
	}
}

// mul48Karatsuba computes the exact 96-limb product z = a * b directly into z
// using 1-level balanced 24+24 Karatsuba over mul24Fast (3x mul24 = 1728 Mul64).
// Caller guarantees z does not alias a or b.
func mul48Karatsuba(z *[96]uint64, a, b *[48]uint64) {
	a0 := (*[24]uint64)(a[0:24])
	a1 := (*[24]uint64)(a[24:48])
	b0 := (*[24]uint64)(b[0:24])
	b1 := (*[24]uint64)(b[24:48])

	zLo := (*[48]uint64)(z[0:48])
	zHi := (*[48]uint64)(z[48:96])
	mul24Fast(zLo, a0, b0)
	mul24Fast(zHi, a1, b1)

	var sa, sb [24]uint64
	var ca, cb uint64
	for i := 0; i < 24; i++ {
		sa[i], ca = bits.Add64(a0[i], a1[i], ca)
		sb[i], cb = bits.Add64(b0[i], b1[i], cb)
	}

	var p1 [48]uint64
	mul24Fast(&p1, &sa, &sb)

	p1Hi := ca & cb
	if ca != 0 {
		var c uint64
		for i := 0; i < 24; i++ {
			p1[24+i], c = bits.Add64(p1[24+i], sb[i], c)
		}
		p1Hi += c
	}
	if cb != 0 {
		var c uint64
		for i := 0; i < 24; i++ {
			p1[24+i], c = bits.Add64(p1[24+i], sa[i], c)
		}
		p1Hi += c
	}

	// mid = p1Full - zLo - zHi (guaranteed >= 0, < 2 * 2^3072).
	var borrow uint64
	for i := 0; i < 48; i++ {
		p1[i], borrow = bits.Sub64(p1[i], zLo[i], borrow)
	}
	p1Hi -= borrow

	borrow = 0
	for i := 0; i < 48; i++ {
		p1[i], borrow = bits.Sub64(p1[i], zHi[i], borrow)
	}
	p1Hi -= borrow

	var c uint64
	for i := 0; i < 48; i++ {
		z[24+i], c = bits.Add64(z[24+i], p1[i], c)
	}
	addHi := p1Hi + c
	for i := 72; i < 96 && addHi != 0; i++ {
		z[i], addHi = bits.Add64(z[i], addHi, 0)
	}
}

// reduce96Mod3072IntoWords reduces a 96-limb unsigned product x < 2^6144 modulo
// p = 2^3072 - 1103717 directly into dst (len == 48) and returns the trimmed length.
func reduce96Mod3072IntoWords(dst []big.Word, x *[96]uint64) int {
	var carry uint64
	for i := 0; i < 48; i++ {
		hi, lo := bits.Mul64(x[48+i], fieldCorrectionWord)
		sum, c1 := bits.Add64(x[i], lo, 0)
		sum, c2 := bits.Add64(sum, carry, 0)
		dst[i] = big.Word(sum)
		carry = hi + c1 + c2
	}
	if carry != 0 {
		sum, c2 := bits.Add64(uint64(dst[0]), carry*fieldCorrectionWord, 0)
		dst[0] = big.Word(sum)
		for i := 1; i < 48 && c2 != 0; i++ {
			sum, c2 = bits.Add64(uint64(dst[i]), c2, 0)
			dst[i] = big.Word(sum)
		}
		if c2 != 0 {
			sum, c3 := bits.Add64(uint64(dst[0]), fieldCorrectionWord, 0)
			dst[0] = big.Word(sum)
			for i := 1; i < 48 && c3 != 0; i++ {
				sum, c3 = bits.Add64(uint64(dst[i]), c3, 0)
				dst[i] = big.Word(sum)
			}
		}
	}
	if wordsGEModulus64(dst) {
		rem := uint64(dst[0]) + fieldCorrectionWord
		if rem == 0 {
			return 0
		}
		dst[0] = big.Word(rem)
		return 1
	}
	trimmed := 48
	for trimmed > 0 && dst[trimmed-1] == 0 {
		trimmed--
	}
	return trimmed
}

// mulMod3072Big multiplies two non-negative <=48-limb big.Ints modulo
// p = 2^3072 - 1103717 and stores the canonical result into dst, reusing
// dst's backing slice without heap allocation once warm.
// Returns false on platforms without a fast mul24 kernel so callers fall back
// to math/big.Mul + reduceProduct.
func mulMod3072Big(dst, a, b *big.Int) bool {
	if !hasFastMul24 || !bigWordIs64 || a.Sign() < 0 || b.Sign() < 0 {
		return false
	}
	aw := a.Bits()
	bw := b.Bits()
	if len(aw) > 48 || len(bw) > 48 {
		return false
	}
	var aaBuf, bbBuf [48]uint64
	var ap, bp *[48]uint64
	if len(aw) == 48 {
		ap = (*[48]uint64)(unsafe.Pointer(&aw[0]))
	} else {
		for i, w := range aw {
			aaBuf[i] = uint64(w)
		}
		ap = &aaBuf
	}
	if len(bw) == 48 {
		bp = (*[48]uint64)(unsafe.Pointer(&bw[0]))
	} else {
		for i, w := range bw {
			bbBuf[i] = uint64(w)
		}
		bp = &bbBuf
	}
	var prod [96]uint64
	mul48Karatsuba(&prod, ap, bp)

	dw := dst.Bits()
	if cap(dw) < 48 {
		dw = make([]big.Word, 48)
	} else {
		dw = dw[:48]
	}
	trimmed := reduce96Mod3072IntoWords(dw, &prod)
	if trimmed == 0 {
		dst.SetBits(nil)
		return true
	}
	dst.SetBits(dw[:trimmed])
	return true
}
