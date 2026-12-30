//go:build sapling && cgo

package zksnark

import (
	"encoding/binary"
	"encoding/hex"
	"math/big"
	"slices"
	"sync"

	bls "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	jubjub "github.com/consensys/gnark-crypto/ecc/bls12-381/twistededwards"
	"github.com/ethereum/go-ethereum/crypto/blake2b"
)

type saplingVK struct {
	alpha              bls.G1Affine
	beta, gamma, delta bls.G2Affine
	ic                 []bls.G1Affine
}

// Bellman writes six uncompressed points, then a big-endian u32 and IC.
// SetBytes checks canonical coordinates and subgroup membership. Enforce
// the expected encoding and reject infinity, including the unused G1s.
func parseSaplingVK(data []byte, count int) *saplingVK {
	const g1, g2 = bls.SizeOfG1AffineUncompressed, bls.SizeOfG2AffineUncompressed
	if (count != 8 && count != 6) || len(data) < 3*(g1+g2)+4+count*g1 {
		return nil
	}
	readG1 := func(p *bls.G1Affine) bool {
		n, err := p.SetBytes(data[:g1])
		data = data[g1:]
		return err == nil && n == g1 && !p.IsInfinity()
	}
	readG2 := func(p *bls.G2Affine) bool {
		n, err := p.SetBytes(data[:g2])
		data = data[g2:]
		return err == nil && n == g2 && !p.IsInfinity()
	}
	var vk saplingVK
	var unused bls.G1Affine
	if !readG1(&vk.alpha) || !readG1(&unused) || !readG2(&vk.beta) || !readG2(&vk.gamma) || !readG1(&unused) || !readG2(&vk.delta) || binary.BigEndian.Uint32(data) != uint32(count) {
		return nil
	}
	data = data[4:]
	vk.ic = make([]bls.G1Affine, count)
	for i := range vk.ic {
		if !readG1(&vk.ic[i]) {
			return nil
		}
	}
	return &vk
}

func (vk *saplingVK) verify(proof []byte, inputs ...fr.Element) bool {
	if vk == nil || len(inputs)+1 != len(vk.ic) || len(proof) != 192 {
		return false
	}
	var a, c bls.G1Affine
	var b bls.G2Affine
	if _, err := a.SetBytes(proof[:48]); err != nil || a.IsInfinity() {
		return false
	}
	if _, err := b.SetBytes(proof[48:144]); err != nil || b.IsInfinity() {
		return false
	}
	if _, err := c.SetBytes(proof[144:]); err != nil || c.IsInfinity() {
		return false
	}

	acc := vk.ic[0]
	var term bls.G1Affine
	var scalar big.Int
	for i := range inputs {
		term.ScalarMultiplication(&vk.ic[i+1], inputs[i].BigInt(&scalar))
		acc.Add(&acc, &term)
	}
	// e(A,B) = e(alpha,beta) e(IC(inputs),gamma) e(C,delta).
	a.Neg(&a)
	ok, err := bls.PairingCheck([]bls.G1Affine{a, vk.alpha, acc, c}, []bls.G2Affine{b, vk.beta, vk.gamma, vk.delta})
	return err == nil && ok
}

var historicalSpendVK = sync.OnceValue(func() *saplingVK {
	data, _ := hex.DecodeString(nileSpendVKHex)
	return parseSaplingVK(data, 8)
})
var historicalOutputVK = sync.OnceValue(func() *saplingVK {
	data, _ := hex.DecodeString(nileOutputVKHex)
	return parseSaplingVK(data, 6)
})

// Sapling encodes y little-endian and the parity of x in bit 255.
// gnark's generic Edwards codec uses a different sign convention.
func decodeJubjub(encoded []byte) (jubjub.PointAffine, bool) {
	var p jubjub.PointAffine
	if len(encoded) != 32 {
		return p, false
	}
	y := [32]byte(encoded)
	y[31] &= 0x7f
	var err error
	if p.Y, err = fr.LittleEndian.Element(&y); err != nil {
		return p, false
	}
	curve := jubjub.GetEdwardsCurve()
	var num, den fr.Element
	one := fr.One()
	num.Square(&p.Y)
	den.Mul(&curve.D, &num).Add(&den, &one)
	num.Sub(&num, &one)
	if den.IsZero() || p.X.Sqrt(num.Div(&num, &den)) == nil {
		return p, false
	}
	if byte(p.X.Bits()[0]&1) != encoded[31]>>7 {
		p.X.Neg(&p.X)
	}
	return p, true
}

func smallOrder(p jubjub.PointAffine) bool {
	for range 3 {
		p.Double(&p)
	}
	return p.IsZero()
}

// RedJubjub H* hashes exactly one partial BLAKE2b-512 block with
// personalization Zcash_RedJubjubH. The digest is a little-endian integer.
func spendChallenge(r, rk, sighash []byte) *big.Int {
	h := [8]uint64{0x6a09e667f3bcc908, 0xbb67ae8584caa73b, 0x3c6ef372fe94f82b, 0xa54ff53a5f1d36f1,
		0x510e527fade682d1, 0x9b05688c2b3e6c1f, 0x1f83d9abfb41bd6b, 0x5be0cd19137e2179}
	h[0] ^= 0x01010040
	h[6] ^= binary.LittleEndian.Uint64([]byte("Zcash_Re"))
	h[7] ^= binary.LittleEndian.Uint64([]byte("dJubjubH"))
	var block [16]uint64
	for i, part := range [][]byte{r, rk, sighash} {
		for j := range 4 {
			block[4*i+j] = binary.LittleEndian.Uint64(part[j*8:])
		}
	}
	blake2b.F(&h, block, [2]uint64{96, 0}, true, 12)
	var digest [64]byte
	for i, w := range h {
		binary.BigEndian.PutUint64(digest[56-8*i:], w)
	}
	c := new(big.Int).SetBytes(digest[:])
	curve := jubjub.GetEdwardsCurve()
	return c.Mod(c, &curve.Order)
}

func verifySpendAuth(rk jubjub.PointAffine, spend ShieldedTRC20Spend, sighash []byte) bool {
	sig := spend.SpendAuthoritySignature
	r, ok := decodeJubjub(sig[:32])
	if !ok {
		return false
	}
	scalar := [32]byte(sig[32:])
	slices.Reverse(scalar[:])
	s := new(big.Int).SetBytes(scalar[:])
	curve := jubjub.GetEdwardsCurve()
	if s.Cmp(&curve.Order) >= 0 {
		return false
	}
	// FixedGenerators::SpendingKeyGenerator (librustzcash_ask_to_ak(1)).
	encoded, _ := hex.DecodeString("30b5f2aaad325630bcdddbce4d67656d05fd1cc2d037bb5375b6e96d9e01a1d7")
	generator, ok := decodeJubjub(encoded)
	if !ok {
		return false
	}
	var lhs, rhs jubjub.PointAffine
	lhs.ScalarMultiplication(&generator, s)
	rhs.ScalarMultiplication(&rk, spendChallenge(sig[:32], spend.Rk, sighash))
	rhs.Add(&rhs, &r)
	lhs.Neg(&lhs)
	rhs.Add(&rhs, &lhs)
	return smallOrder(rhs)
}

func verifyHistoricalSpend(s ShieldedTRC20Spend, sighash []byte) bool {
	cv, ok := decodeJubjub(s.ValueCommitment)
	if !ok || smallOrder(cv) {
		return false
	}
	rk, ok := decodeJubjub(s.Rk)
	if !ok || smallOrder(rk) || !verifySpendAuth(rk, s, sighash) {
		return false
	}
	anchor, err := fr.LittleEndian.Element((*[32]byte)(s.Anchor))
	if err != nil {
		return false
	}
	// Bellman multipacks the nullifier into 254-bit limbs, least bit first.
	nf := [32]byte(s.Nullifier)
	high := fr.NewElement(uint64(nf[31] >> 6))
	nf[31] &= 0x3f
	low, _ := fr.LittleEndian.Element(&nf)
	return historicalSpendVK().verify(s.Proof, rk.X, rk.Y, cv.X, cv.Y, anchor, low, high)
}

func verifyHistoricalOutput(o ShieldedTRC20Receive) bool {
	cv, ok := decodeJubjub(o.ValueCommitment)
	if !ok || smallOrder(cv) {
		return false
	}
	epk, ok := decodeJubjub(o.Epk)
	if !ok || smallOrder(epk) {
		return false
	}
	cm, err := fr.LittleEndian.Element((*[32]byte)(o.NoteCommitment))
	return err == nil && historicalOutputVK().verify(o.Proof, cv.X, cv.Y, epk.X, epk.Y, cm)
}

// VerifyHistoricalNileTRC20 retries a failed modern verification with the
// pre-June 2020 keys. The VM gates this by network and block. Keep the
// process-wide Rust parameters unchanged and reuse its binding check.
func VerifyHistoricalNileTRC20(spends []ShieldedTRC20Spend, outputs []ShieldedTRC20Receive, bindingSig, sighash []byte, valueBalance int64) bool {
	if len(bindingSig) != 64 || len(sighash) != 32 || len(spends)+len(outputs) == 0 || len(spends) > 2 || len(outputs) > 2 || ensureProofParams() != nil {
		return false
	}
	var in, out []byte
	for _, s := range spends {
		if validateShieldedTRC20Spend(s) != nil || !verifyHistoricalSpend(s, sighash) {
			return false
		}
		in = append(in, s.ValueCommitment...)
	}
	for _, o := range outputs {
		if validateShieldedTRC20Receive(o) != nil || !verifyHistoricalOutput(o) {
			return false
		}
		out = append(out, o.ValueCommitment...)
	}
	// final_check_new requires a nonempty array on both sides, including
	// mint and burn. The encoded Jubjub identity contributes zero.
	neutral := [32]byte{1}
	if len(in) == 0 {
		in = neutral[:]
	}
	if len(out) == 0 {
		out = neutral[:]
	}
	return checkTRC20Binding(valueBalance, bindingSig, sighash, in, out) == nil
}
