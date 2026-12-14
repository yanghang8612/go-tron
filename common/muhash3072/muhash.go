package muhash3072

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math/big"
	"math/bits"
	"sync"
)

const fieldBytes = 384
const fieldBits = fieldBytes * 8
const fieldWords = fieldBytes / (bits.UintSize / 8)
const fieldCorrectionWord uint64 = 1103717
const modulusWord0 uint64 = ^uint64(0) - fieldCorrectionWord + 1 // 2^64 - 1103717

// State is the complete canonical group element, fixed-width little endian.
// Restoring State resumes an accumulator with denominator one.
type State [fieldBytes]byte

var modulus = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 3072), big.NewInt(1103717))
var fieldMask = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), fieldBits), big.NewInt(1))
var fieldCorrection = big.NewInt(1103717)
var errState = errors.New("invalid MuHash3072 state")
var errZeroElement = errors.New("MuHash3072 mapped element is zero")
var stateMagic = []byte{'G', 'M', 'H', '3', '0', '7', '2', 0}

const stateVersion uint16 = 1

// Accumulator is exclusively owned; copying this struct is forbidden. Clone
// deep-copies math/big storage. The zero value is invalid, never the identity.
type Accumulator struct {
	num, den         big.Int
	mapping, product big.Int
	reduction        reductionScratch
}

// reductionScratch is owned by one accumulator or one Finalize call. Globals
// above are read-only; high/low never borrow the product receiver's storage.
type reductionScratch struct{ high, low big.Int }

// wordsGEModulus64 reports whether a 48-limb (64-bit) little-endian value
// equals or exceeds modulus = 2^3072 - 1103717. Caller guarantees len(w) == 48.
func wordsGEModulus64(w []big.Word) bool {
	for i := fieldWords - 1; i >= 1; i-- {
		if uint64(w[i]) != ^uint64(0) {
			return false
		}
	}
	return uint64(w[0]) >= modulusWord0
}

func isCanonicalFieldElement(n *big.Int) bool {
	if n.Sign() <= 0 {
		return false
	}
	words := n.Bits()
	if len(words) < fieldWords {
		return true
	}
	if len(words) > fieldWords {
		return false
	}
	if bits.UintSize == 64 {
		return !wordsGEModulus64(words)
	}
	return n.Cmp(modulus) < 0
}

// reduceProduct replaces x by x mod p for 0 <= x < 2^(2*fieldBits).
// Callers only pass products of two canonical field elements. For B=2^3072,
// c=1103717 and p=B-c, fold1=low+c*high < (c+1)*B; fold2 < B+c^2 < 2*p.
// Thus two folds followed by at most one subtraction yield a canonical value.
// This is not a reduction API for unbounded or negative big.Int inputs.
func (s *reductionScratch) reduceProduct(x *big.Int) {
	if bits.UintSize == 64 && x.Sign() >= 0 {
		w := x.Bits()
		n := len(w)
		if n <= 2*fieldWords {
			if n > fieldWords {
				// Fold high[0..hiLen) * c into low[0..fieldWords) in place.
				// high and low are disjoint sub-slices of w.
				hiLen := n - fieldWords
				var carry uint64
				for i := 0; i < hiLen; i++ {
					hi, lo := bits.Mul64(uint64(w[fieldWords+i]), fieldCorrectionWord)
					sum, c1 := bits.Add64(uint64(w[i]), lo, 0)
					sum, c2 := bits.Add64(sum, carry, 0)
					w[i] = big.Word(sum)
					carry = hi + c1 + c2
				}
				for i := hiLen; i < fieldWords && carry != 0; i++ {
					sum, c1 := bits.Add64(uint64(w[i]), carry, 0)
					w[i] = big.Word(sum)
					carry = c1
				}
				// Fold remaining carry <= c into w[0..fieldWords).
				// Since carry <= 1103717, carry * c <= c^2 < 2^41 fits in uint64.
				if carry != 0 {
					sum, c2 := bits.Add64(uint64(w[0]), carry*fieldCorrectionWord, 0)
					w[0] = big.Word(sum)
					for i := 1; i < fieldWords && c2 != 0; i++ {
						sum, c2 = bits.Add64(uint64(w[i]), c2, 0)
						w[i] = big.Word(sum)
					}
					// If low_1 + carry*c wrapped past 2^3072, value is 2^3072 + rem
					// with rem < c^2 < 2^41. Subtracting p = 2^3072 - c adds c.
					if c2 != 0 {
						sum, c3 := bits.Add64(uint64(w[0]), fieldCorrectionWord, 0)
						w[0] = big.Word(sum)
						for i := 1; i < fieldWords && c3 != 0; i++ {
							sum, c3 = bits.Add64(uint64(w[i]), c3, 0)
							w[i] = big.Word(sum)
						}
					}
				}
				w = w[:fieldWords]
				if wordsGEModulus64(w) {
					// Since modulus <= w < 2^3072, w - (2^3072 - c) = (w[0] + c) mod 2^64.
					rem := uint64(w[0]) + fieldCorrectionWord
					if rem == 0 {
						x.SetBits(nil)
						return
					}
					w[0] = big.Word(rem)
					x.SetBits(w[:1])
					return
				}
				trimmed := fieldWords
				for trimmed > 0 && w[trimmed-1] == 0 {
					trimmed--
				}
				x.SetBits(w[:trimmed])
				return
			}
			if n == fieldWords && wordsGEModulus64(w) {
				rem := uint64(w[0]) + fieldCorrectionWord
				if rem == 0 {
					x.SetBits(nil)
					return
				}
				w[0] = big.Word(rem)
				x.SetBits(w[:1])
			}
			return
		}
	}
	if x.BitLen() > fieldBits {
		for range 2 {
			// Capture both halves before changing x. The distinct receivers
			// retain owned scratch, including across successive Insert/Remove.
			s.high.Rsh(x, fieldBits)
			s.low.And(x, fieldMask)
			s.high.Mul(&s.high, fieldCorrection)
			x.Add(&s.low, &s.high)
		}
	}
	if x.Cmp(modulus) >= 0 {
		x.Sub(x, modulus)
	}
}

type Finalized struct {
	Digest [32]byte
	State  State
}

func NewAccumulator() *Accumulator {
	a := new(Accumulator)
	a.num.SetInt64(1)
	a.den.SetInt64(1)
	return a
}
func (a *Accumulator) valid() error {
	if a == nil || !isCanonicalFieldElement(&a.num) || !isCanonicalFieldElement(&a.den) {
		return errState
	}
	return nil
}
func (a *Accumulator) Clone() (*Accumulator, error) {
	if e := a.valid(); e != nil {
		return nil, e
	}
	c := new(Accumulator)
	c.num.Set(&a.num)
	c.den.Set(&a.den)
	return c, nil
}
func toLE(n *big.Int) (out [fieldBytes]byte) {
	if bits.UintSize == 64 {
		words := n.Bits()
		for i, w := range words {
			if i >= fieldWords {
				break
			}
			binary.LittleEndian.PutUint64(out[i*8:], uint64(w))
		}
		return out
	}
	var be [fieldBytes]byte
	n.FillBytes(be[:])
	for i := range be {
		out[fieldBytes-1-i] = be[i]
	}
	return out
}

// ResetIdentity resets a to the empty-set identity (1/1) while retaining its
// pre-allocated limb buffers for reuse in pooled chunk accumulators.
func (a *Accumulator) ResetIdentity() {
	if a == nil {
		return
	}
	a.num.SetInt64(1)
	a.den.SetInt64(1)
}

func isBigOne(n *big.Int) bool {
	if n.Sign() <= 0 {
		return false
	}
	w := n.Bits()
	return len(w) == 1 && w[0] == 1
}

// chacha20MapWords expands the 32-byte key with an all-zero 12-byte nonce over
// RFC 8439 counters 0..5 (384 bytes) directly into little-endian big.Word limbs,
// matching the byte-reversed big.Int.SetBytes representation with zero heap
// allocations.
func chacha20MapWords(key [32]byte, dst []big.Word) {
	const (
		c0 = 0x61707865
		c1 = 0x3320646e
		c2 = 0x79622d32
		c3 = 0x6b206574
	)
	k0 := binary.LittleEndian.Uint32(key[0:4])
	k1 := binary.LittleEndian.Uint32(key[4:8])
	k2 := binary.LittleEndian.Uint32(key[8:12])
	k3 := binary.LittleEndian.Uint32(key[12:16])
	k4 := binary.LittleEndian.Uint32(key[16:20])
	k5 := binary.LittleEndian.Uint32(key[20:24])
	k6 := binary.LittleEndian.Uint32(key[24:28])
	k7 := binary.LittleEndian.Uint32(key[28:32])

	for block := uint32(0); block < 6; block++ {
		x0, x1, x2, x3 := uint32(c0), uint32(c1), uint32(c2), uint32(c3)
		x4, x5, x6, x7 := k0, k1, k2, k3
		x8, x9, x10, x11 := k4, k5, k6, k7
		x12, x13, x14, x15 := block, uint32(0), uint32(0), uint32(0)

		for range 10 {
			// Column quarter-rounds.
			x0 += x4
			x12 = bits.RotateLeft32(x12^x0, 16)
			x8 += x12
			x4 = bits.RotateLeft32(x4^x8, 12)
			x0 += x4
			x12 = bits.RotateLeft32(x12^x0, 8)
			x8 += x12
			x4 = bits.RotateLeft32(x4^x8, 7)

			x1 += x5
			x13 = bits.RotateLeft32(x13^x1, 16)
			x9 += x13
			x5 = bits.RotateLeft32(x5^x9, 12)
			x1 += x5
			x13 = bits.RotateLeft32(x13^x1, 8)
			x9 += x13
			x5 = bits.RotateLeft32(x5^x9, 7)

			x2 += x6
			x14 = bits.RotateLeft32(x14^x2, 16)
			x10 += x14
			x6 = bits.RotateLeft32(x6^x10, 12)
			x2 += x6
			x14 = bits.RotateLeft32(x14^x2, 8)
			x10 += x14
			x6 = bits.RotateLeft32(x6^x10, 7)

			x3 += x7
			x15 = bits.RotateLeft32(x15^x3, 16)
			x11 += x15
			x7 = bits.RotateLeft32(x7^x11, 12)
			x3 += x7
			x15 = bits.RotateLeft32(x15^x3, 8)
			x11 += x15
			x7 = bits.RotateLeft32(x7^x11, 7)

			// Diagonal quarter-rounds.
			x0 += x5
			x15 = bits.RotateLeft32(x15^x0, 16)
			x10 += x15
			x5 = bits.RotateLeft32(x5^x10, 12)
			x0 += x5
			x15 = bits.RotateLeft32(x15^x0, 8)
			x10 += x15
			x5 = bits.RotateLeft32(x5^x10, 7)

			x1 += x6
			x12 = bits.RotateLeft32(x12^x1, 16)
			x11 += x12
			x6 = bits.RotateLeft32(x6^x11, 12)
			x1 += x6
			x12 = bits.RotateLeft32(x12^x1, 8)
			x11 += x12
			x6 = bits.RotateLeft32(x6^x11, 7)

			x2 += x7
			x13 = bits.RotateLeft32(x13^x2, 16)
			x8 += x13
			x7 = bits.RotateLeft32(x7^x8, 12)
			x2 += x7
			x13 = bits.RotateLeft32(x13^x2, 8)
			x8 += x13
			x7 = bits.RotateLeft32(x7^x8, 7)

			x3 += x4
			x14 = bits.RotateLeft32(x14^x3, 16)
			x9 += x14
			x4 = bits.RotateLeft32(x4^x9, 12)
			x3 += x4
			x14 = bits.RotateLeft32(x14^x3, 8)
			x9 += x14
			x4 = bits.RotateLeft32(x4^x9, 7)
		}

		x0 += c0
		x1 += c1
		x2 += c2
		x3 += c3
		x4 += k0
		x5 += k1
		x6 += k2
		x7 += k3
		x8 += k4
		x9 += k5
		x10 += k6
		x11 += k7
		x12 += block

		if bits.UintSize == 64 {
			base := int(block) * 8
			dst[base+0] = big.Word(uint64(x0) | uint64(x1)<<32)
			dst[base+1] = big.Word(uint64(x2) | uint64(x3)<<32)
			dst[base+2] = big.Word(uint64(x4) | uint64(x5)<<32)
			dst[base+3] = big.Word(uint64(x6) | uint64(x7)<<32)
			dst[base+4] = big.Word(uint64(x8) | uint64(x9)<<32)
			dst[base+5] = big.Word(uint64(x10) | uint64(x11)<<32)
			dst[base+6] = big.Word(uint64(x12) | uint64(x13)<<32)
			dst[base+7] = big.Word(uint64(x14) | uint64(x15)<<32)
		} else {
			base := int(block) * 16
			dst[base+0] = big.Word(x0)
			dst[base+1] = big.Word(x1)
			dst[base+2] = big.Word(x2)
			dst[base+3] = big.Word(x3)
			dst[base+4] = big.Word(x4)
			dst[base+5] = big.Word(x5)
			dst[base+6] = big.Word(x6)
			dst[base+7] = big.Word(x7)
			dst[base+8] = big.Word(x8)
			dst[base+9] = big.Word(x9)
			dst[base+10] = big.Word(x10)
			dst[base+11] = big.Word(x11)
			dst[base+12] = big.Word(x12)
			dst[base+13] = big.Word(x13)
			dst[base+14] = big.Word(x14)
			dst[base+15] = big.Word(x15)
		}
	}
}

func (a *Accumulator) mapElement(raw []byte) (*big.Int, error) {
	key := sha256.Sum256(raw)
	words := a.mapping.Bits()
	if cap(words) < fieldWords {
		words = make([]big.Word, fieldWords)
	} else {
		words = words[:fieldWords]
	}
	chacha20MapWords(key, words)
	trimmed := fieldWords
	for trimmed > 0 && words[trimmed-1] == 0 {
		trimmed--
	}
	n := a.mapping.SetBits(words[:trimmed])
	// The 384-byte mapping is already below 2^3072, so at most one
	// subtraction is needed. Do not normalize values read by FromState.
	if bits.UintSize == 64 {
		if trimmed == fieldWords && wordsGEModulus64(words) {
			rem := uint64(words[0]) + fieldCorrectionWord
			if rem == 0 {
				return nil, errZeroElement
			}
			words[0] = big.Word(rem)
			n = a.mapping.SetBits(words[:1])
		}
	} else if n.Cmp(modulus) >= 0 {
		n.Sub(n, modulus)
	}
	if n.Sign() == 0 {
		return nil, errZeroElement
	}
	return n, nil
}
func (a *Accumulator) Insert(raw []byte) error {
	if e := a.valid(); e != nil {
		return e
	}
	n, e := a.mapElement(raw)
	if e != nil {
		return e
	}
	if isBigOne(&a.num) {
		a.num.Set(n)
		return nil
	}
	if !mulMod3072Big(&a.product, &a.num, n) {
		a.product.Mul(&a.num, n)
		a.reduction.reduceProduct(&a.product)
	}
	// Move the two exclusively owned limb buffers; no reference to either
	// field survives this move. This is not a general shallow-copy operation.
	a.num, a.product = a.product, a.num
	return nil
}
func (a *Accumulator) Remove(raw []byte) error {
	if e := a.valid(); e != nil {
		return e
	}
	n, e := a.mapElement(raw)
	if e != nil {
		return e
	}
	if isBigOne(&a.den) {
		a.den.Set(n)
		return nil
	}
	if !mulMod3072Big(&a.product, &a.den, n) {
		a.product.Mul(&a.den, n)
		a.reduction.reduceProduct(&a.product)
	}
	a.den, a.product = a.product, a.den
	return nil
}

// Combine multiplies other's numerator and denominator into a modulo p,
// exploiting the commutativity and associativity of the multiplicative group
// for parallel chunked folding. Both accumulators remain exclusively owned.
func (a *Accumulator) Combine(other *Accumulator) error {
	if e := a.valid(); e != nil {
		return e
	}
	if e := other.valid(); e != nil {
		return e
	}
	if !isBigOne(&other.num) {
		if isBigOne(&a.num) {
			a.num.Set(&other.num)
		} else {
			if !mulMod3072Big(&a.product, &a.num, &other.num) {
				a.product.Mul(&a.num, &other.num)
				a.reduction.reduceProduct(&a.product)
			}
			a.num, a.product = a.product, a.num
		}
	}
	if !isBigOne(&other.den) {
		if isBigOne(&a.den) {
			a.den.Set(&other.den)
		} else {
			if !mulMod3072Big(&a.product, &a.den, &other.den) {
				a.product.Mul(&a.den, &other.den)
				a.reduction.reduceProduct(&a.product)
			}
			a.den, a.product = a.product, a.den
		}
	}
	return nil
}

type finalizeScratch struct {
	inv  big.Int
	prod big.Int
	red  reductionScratch
}

var finalizeScratchPool = sync.Pool{
	New: func() any { return new(finalizeScratch) },
}

// Finalize is observational like the official Python reference. It always pays
// ModInverse, fixed-width LE serialization and SHA256, including identity/no-op.
func (a *Accumulator) Finalize() (Finalized, error) {
	var out Finalized
	if e := a.valid(); e != nil {
		return out, e
	}
	sc := finalizeScratchPool.Get().(*finalizeScratch)
	defer finalizeScratchPool.Put(sc)
	if sc.inv.ModInverse(&a.den, modulus) == nil {
		return out, errState
	}
	if !mulMod3072Big(&sc.prod, &a.num, &sc.inv) {
		sc.prod.Mul(&a.num, &sc.inv)
		// Finalize is observational: never mutate the accumulator's scratch or
		// field elements, and never share temporary storage with its parent.
		sc.red.reduceProduct(&sc.prod)
	}
	if sc.prod.Sign() == 0 {
		return out, errState
	}
	out.State = State(toLE(&sc.prod))
	out.Digest = sha256.Sum256(out.State[:])
	return out, nil
}
func (a *Accumulator) Digest() ([32]byte, error) {
	var empty [32]byte
	c, e := a.Clone()
	if e != nil {
		return empty, e
	}
	f, e := c.Finalize()
	if e != nil {
		return empty, e
	}
	return f.Digest, nil
}

// FromState validates and owns a canonical complete state. Invalid state is
// never interpreted as the empty set.
func FromState(state State) (*Accumulator, error) {
	a := NewAccumulator()
	var be [fieldBytes]byte
	for i := range state {
		be[len(be)-1-i] = state[i]
	}
	a.num.SetBytes(be[:])
	if err := a.valid(); err != nil {
		return nil, err
	}
	return a, nil
}
func ValidateState(state State) error { _, err := FromState(state); return err }
func StateDigest(state State) ([32]byte, error) {
	if err := ValidateState(state); err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(state[:]), nil
}
func EmptyState() State     { var state State; state[0] = 1; return state }
func EmptyDigest() [32]byte { state := EmptyState(); return sha256.Sum256(state[:]) }
func EncodeState(state State) ([]byte, error) {
	if err := ValidateState(state); err != nil {
		return nil, err
	}
	out := append([]byte(nil), stateMagic...)
	out = binary.BigEndian.AppendUint16(out, stateVersion)
	return append(out, state[:]...), nil
}
func DecodeState(raw []byte) (State, error) {
	var state State
	if len(raw) != len(stateMagic)+2+fieldBytes || !bytes.Equal(raw[:len(stateMagic)], stateMagic) || binary.BigEndian.Uint16(raw[len(stateMagic):]) != stateVersion {
		return state, errState
	}
	copy(state[:], raw[len(stateMagic)+2:])
	if err := ValidateState(state); err != nil {
		return State{}, err
	}
	return state, nil
}
