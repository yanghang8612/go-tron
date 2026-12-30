package vm

import (
	"crypto/sha256"
	"errors"
	"math"
	"math/big"
	"math/bits"
	"time"

	"github.com/consensys/gnark-crypto/ecc/bn254"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/crypto/bn256"
	"github.com/ethereum/go-ethereum/crypto/kzg4844"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
)

var precompileSecp256k1N = ethcrypto.S256().Params().N

// validJavaECDSAComponents mirrors java-tron ECKey.ECDSASignature.validateComponents
// for r and s: both must satisfy 1 <= x < secp256k1.N.
func validJavaECDSAComponents(rBytes, sBytes []byte) bool {
	if len(rBytes) != 32 || len(sBytes) != 32 {
		return false
	}
	r := new(big.Int).SetBytes(rBytes)
	if r.Sign() <= 0 || r.Cmp(precompileSecp256k1N) >= 0 {
		return false
	}
	s := new(big.Int).SetBytes(sBytes)
	if s.Sign() <= 0 || s.Cmp(precompileSecp256k1N) >= 0 {
		return false
	}
	return true
}

// ── 0x01 ECRecover ────────────────────────────────────────────────────────────

type ecRecover struct{}

func (c *ecRecover) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 3000
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}

	// Input: hash(32) + v(32) + r(32) + s(32)
	in := getInput(input, 0, 128)
	hash := in[0:32]
	r := in[64:96]
	s := in[96:128]

	// java ECRecover.validateV: every byte of the v word except the last must be
	// zero. A dirty high byte → reject (gtron previously read only in[63]).
	for _, b := range in[32:63] {
		if b != 0 {
			return nil, cost, nil
		}
	}
	// java ECKey.validateComponents: v must be exactly 27 or 28 and r,s in [1,N).
	v := in[63]
	if (v != 27 && v != 28) || !validJavaECDSAComponents(r, s) {
		return nil, cost, nil
	}

	// Build 65-byte [r | s | v] signature (v normalized to {0,1}). Pre-Proposal-100
	// uses SigToAddressJavaCompat (point-at-infinity Q -> 0x41 || keccak("")[12:]);
	// Proposal 100 (ALLOW_STRICT_ECDSA_VALIDATION) rejects point-at-infinity Q.
	sig := make([]byte, 65)
	copy(sig[0:32], r)
	copy(sig[32:64], s)
	sig[64] = v - 27

	var (
		addr tcommon.Address
		err  error
	)
	if tvm != nil && tvm.cfg.StrictEcdsaValidation {
		addr, err = crypto.SigToAddressStrictJava(hash, sig)
	} else {
		addr, err = crypto.SigToAddressJavaCompat(hash, sig)
	}
	if err != nil {
		return nil, cost, nil
	}

	// java-tron returns new DataWord(SignUtils.signatureToAddress(...)), which
	// right-aligns the full 21-byte TRON address (0x41 || 20 bytes) into 32 bytes
	// so byte 11 is 0x41.
	result := make([]byte, 32)
	copy(result[11:], addr[:])
	return result, cost, nil
}

// ── 0x02 SHA256 ───────────────────────────────────────────────────────────────

type sha256hash struct{}

func (c *sha256hash) Run(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	cost := 60 + 12*toWordSize(uint64(len(input)))
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	h := sha256.Sum256(input)
	return h[:], cost, nil
}

// ── 0x03 TronRipemd160 ────────────────────────────────────────────────────────
//
// java-tron's 0x03 precompile is NOT standard RIPEMD-160.  It computes
// SHA256(SHA256(input)[0:20]), returning that 32-byte hash right-padded with zeros.

type tronRipemd160 struct{}

func (c *tronRipemd160) Run(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	cost := 600 + 120*toWordSize(uint64(len(input)))
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	// First SHA256
	first := sha256.Sum256(input)
	// Truncate to 20 bytes, then SHA256 again
	second := sha256.Sum256(first[:20])
	return second[:], cost, nil
}

// ── 0x04 DataCopy (Identity) ──────────────────────────────────────────────────

type dataCopy struct{}

func (c *dataCopy) Run(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	cost := 15 + 3*toWordSize(uint64(len(input)))
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	out := make([]byte, len(input))
	copy(out, input)
	return out, cost, nil
}

// ── 0x02000a KZG point evaluation (EIP-4844) ─────────────────────────────────

const (
	kzgPointEvaluationCost = uint64(50_000)
	kzgPointInputLength    = 192
)

var kzgPointReturnValue = tcommon.FromHex(
	"0000000000000000000000000000000000000000000000000000000000001000" +
		"73eda753299d7d483339d80809a1d80553bda402fffe5bfeffffffff00000001")

// kzgPointEvaluation verifies a commitment opening and returns the field-
// elements-per-blob constant plus the BLS scalar-field modulus. Nile enables
// it with allow_tvm_blob and exposes it at TRON address 0x02000a; mainnet
// continues to treat that address as an ordinary account.
type kzgPointEvaluation struct{}

func (c *kzgPointEvaluation) Run(tvm *TVM, caller tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	ret, used, _, err := c.RunWithStatus(tvm, caller, input, energy)
	return ret, used, err
}

func (c *kzgPointEvaluation) RunWithStatus(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	if energy < kzgPointEvaluationCost {
		return nil, energy, false, ErrOutOfEnergy
	}
	// Every failure is java Pair.of(false, DataWord.ZERO().getData()): a 32-byte
	// zero payload that callToPrecompiledAddress still memorySaves into the
	// caller's out-region, like the shielded verify* precompiles.
	if len(input) != kzgPointInputLength {
		return make([]byte, 32), kzgPointEvaluationCost, false, nil
	}

	var versionedHash [32]byte
	copy(versionedHash[:], input[:32])
	var point kzg4844.Point
	copy(point[:], input[32:64])
	var claim kzg4844.Claim
	copy(claim[:], input[64:96])
	var commitment kzg4844.Commitment
	copy(commitment[:], input[96:144])
	if kzg4844.CalcBlobHashV1(sha256.New(), &commitment) != versionedHash {
		return make([]byte, 32), kzgPointEvaluationCost, false, nil
	}
	var proof kzg4844.Proof
	copy(proof[:], input[144:192])
	if err := kzg4844.VerifyProof(commitment, point, claim, proof); err != nil {
		return make([]byte, 32), kzgPointEvaluationCost, false, nil
	}
	return append([]byte(nil), kzgPointReturnValue...), kzgPointEvaluationCost, true, nil
}

// ── 0x05 BigModExp ────────────────────────────────────────────────────────────
//
// Energy formula follows java-tron's legacy EIP-198-style pricing, with
// TIP-7883 pricing when Osaka is active.

type bigModExp struct {
	istanbul     bool
	osaka        bool
	cpuTimeGuard bool // VERSION_4_8_1_1: degenerate-input OutOfTime guard
}

func (c *bigModExp) Run(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	ret, used, _, err := c.RunWithStatus(nil, tcommon.Address{}, input, energy)
	return ret, used, err
}

func (c *bigModExp) RunWithStatus(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	var (
		// java PrecompiledContracts.parseLen decodes each length via
		// DataWord.intValueSafe() (saturate to Integer.MAX_VALUE for a >4-byte or
		// negative word), NOT raw low-64 bits — otherwise an expLen word of 2^64
		// truncates to 0 and skips the VERSION_4_8_1_1 degenerate OutOfTime guard.
		baseLen = parseLenIntValueSafe(input, 0)
		expLen  = parseLenIntValueSafe(input, 32)
		modLen  = parseLenIntValueSafe(input, 64)
	)

	// Skip the 96-byte header
	data := input
	if len(data) > 96 {
		data = data[96:]
	} else {
		data = nil
	}

	// Retrieve the leading 32 bytes of exp for adjusted exponent length
	var expHead big.Int
	if uint64(len(data)) > baseLen {
		expData := getInput(data, baseLen, min64(expLen, 32))
		expHead.SetBytes(expData)
	}

	cost := c.calcCost(baseLen, expLen, modLen, &expHead)
	if energy < cost {
		return nil, energy, false, ErrOutOfEnergy
	}
	if c.osaka && (baseLen > 1024 || expLen > 1024 || modLen > 1024) {
		return []byte{}, cost, false, nil
	}

	// Handle edge cases
	if baseLen == 0 && modLen == 0 {
		// java-tron PrecompiledContracts.ModExp (MUtil.checkCPUTimeForModExp): under
		// VERSION_4_8_1_1 this degenerate input with expLen > UPPER_BOUND(1024) aborts
		// the tx with OutOfTime instead of cheaply succeeding. Reachable only pre-Osaka
		// — the Osaka upper-bound reject above already short-circuits expLen>1024.
		if c.cpuTimeGuard && expLen > 1024 {
			return nil, cost, false, cpuTimeoutError("CPU timeout for modExp executing")
		}
		return []byte{}, cost, true, nil
	}

	base := new(big.Int).SetBytes(getInput(data, 0, baseLen))
	exp := new(big.Int).SetBytes(getInput(data, baseLen, expLen))
	mod := new(big.Int).SetBytes(getInput(data, baseLen+expLen, modLen))

	var result []byte
	if mod.Sign() == 0 {
		// java PrecompiledContracts.ModExp: post-Osaka (TIP-7883) returns modLen
		// zero-bytes for a zero modulus, pre-Osaka returns EMPTY_BYTE_ARRAY.
		if c.osaka {
			result = make([]byte, modLen)
		} else {
			result = []byte{}
		}
	} else {
		r := new(big.Int).Exp(base, exp, mod)
		// Left-pad result to modLen
		rb := r.Bytes()
		result = make([]byte, modLen)
		if uint64(len(rb)) <= modLen {
			copy(result[modLen-uint64(len(rb)):], rb)
		}
	}
	return result, cost, true, nil
}

func (c *bigModExp) calcCost(baseLen, expLen, modLen uint64, expHead *big.Int) uint64 {
	if c.osaka {
		return c.calcOsakaCost(baseLen, expLen, modLen, expHead)
	}
	maxLen := max64(baseLen, modLen)
	multComplexity := berlinMultComplexity(maxLen)

	adjExpLen := c.adjustedExpLen(expLen, expHead)
	if adjExpLen == 0 {
		adjExpLen = 1
	}

	// Java divides the full product before clamping to Long.MAX_VALUE.
	hi, lo := bits.Mul64(multComplexity, adjExpLen)
	if hi >= 20 {
		return math.MaxInt64
	}
	gas, _ := bits.Div64(hi, lo, 20)
	return min64(gas, math.MaxInt64)
}

func (c *bigModExp) calcOsakaCost(baseLen, expLen, modLen uint64, expHead *big.Int) uint64 {
	const minEnergy = uint64(500)
	maxLen := max64(baseLen, modLen)
	var multComplexity uint64
	if maxLen <= 32 {
		multComplexity = 16
	} else {
		words := (maxLen + 7) / 8
		hi, square := bits.Mul64(words, words)
		if hi != 0 {
			return math.MaxInt64
		}
		hi, multComplexity = bits.Mul64(2, square)
		if hi != 0 {
			return math.MaxInt64
		}
	}

	iterCount := c.osakaIterationCount(expLen, expHead)
	hi, cost := bits.Mul64(multComplexity, iterCount)
	if hi != 0 {
		return math.MaxInt64
	}
	if cost < minEnergy {
		return minEnergy
	}
	return min64(cost, math.MaxInt64)
}

func (c *bigModExp) osakaIterationCount(expLen uint64, expHead *big.Int) uint64 {
	var highestBit uint64
	if expHead.Sign() != 0 {
		highestBit = uint64(expHead.BitLen() - 1)
	}
	var iter uint64
	if expLen <= 32 {
		iter = highestBit
	} else {
		tail := expLen - 32
		if tail > (^uint64(0)-highestBit)/16 {
			return ^uint64(0)
		}
		iter = 16*tail + highestBit
	}
	if iter == 0 {
		return 1
	}
	return iter
}

func (c *bigModExp) adjustedExpLen(expLen uint64, expHead *big.Int) uint64 {
	if expLen <= 32 {
		if expHead.Sign() == 0 {
			return 0
		}
		return uint64(expHead.BitLen() - 1)
	}
	// expLen > 32
	adj := uint64(0)
	if expHead.Sign() != 0 {
		adj = uint64(expHead.BitLen() - 1)
	}
	return 8*(expLen-32) + adj
}

// berlinMultComplexity computes f(words) for EIP-2565.
func berlinMultComplexity(words uint64) uint64 {
	switch {
	case words <= 64:
		return words * words
	case words <= 1024:
		return words*words/4 + 96*words - 3072
	default:
		return words*words/16 + 480*words - 199680
	}
}

func min64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func max64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

// ── 0x06 BN128Add ─────────────────────────────────────────────────────────────

type bn128Add struct {
	istanbul bool
}

func (c *bn128Add) Run(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	ret, used, _, err := c.RunWithStatus(nil, tcommon.Address{}, input, energy)
	return ret, used, err
}

func (c *bn128Add) RunWithStatus(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	cost := uint64(500)
	if c.istanbul {
		cost = 150
	}
	if energy < cost {
		return nil, energy, false, ErrOutOfEnergy
	}
	ret, err := runBN128Add(input)
	if err != nil {
		return []byte{}, cost, false, nil
	}
	return ret, cost, true, nil
}

func runBN128Add(input []byte) ([]byte, error) {
	x, err := newBN128G1(getInput(input, 0, 64))
	if err != nil {
		return nil, err
	}
	y, err := newBN128G1(getInput(input, 64, 64))
	if err != nil {
		return nil, err
	}
	res := new(bn256.G1)
	res.Add(x, y)
	return res.Marshal(), nil
}

// ── 0x07 BN128Mul ─────────────────────────────────────────────────────────────

type bn128Mul struct {
	istanbul bool
}

func (c *bn128Mul) Run(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	ret, used, _, err := c.RunWithStatus(nil, tcommon.Address{}, input, energy)
	return ret, used, err
}

func (c *bn128Mul) RunWithStatus(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	cost := uint64(40000)
	if c.istanbul {
		cost = 6000
	}
	if energy < cost {
		return nil, energy, false, ErrOutOfEnergy
	}
	ret, err := runBN128Mul(input)
	if err != nil {
		return []byte{}, cost, false, nil
	}
	return ret, cost, true, nil
}

func runBN128Mul(input []byte) ([]byte, error) {
	p, err := newBN128G1(getInput(input, 0, 64))
	if err != nil {
		return nil, err
	}
	k := new(big.Int).SetBytes(getInput(input, 64, 32))
	res := new(bn256.G1)
	res.ScalarMult(p, k)
	return res.Marshal(), nil
}

// ── 0x08 BN128Pairing ─────────────────────────────────────────────────────────

const bn128PairSize = 192

type bn128Pairing struct {
	istanbul bool
}

func (c *bn128Pairing) Run(tvm *TVM, addr tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	ret, used, _, err := c.RunWithStatus(tvm, addr, input, energy)
	return ret, used, err
}

func (c *bn128Pairing) RunWithStatus(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	var cost uint64
	pairs := uint64(0)
	if len(input) > 0 {
		pairs = uint64(len(input)) / bn128PairSize
	}
	if c.istanbul {
		cost = 45000 + 34000*pairs
	} else {
		cost = 100000 + 80000*pairs
	}
	if energy < cost {
		return nil, energy, false, ErrOutOfEnergy
	}
	var deadline time.Time
	if tvm != nil {
		deadline = tvm.cfg.Deadline
	}
	ret, err := runBN128Pairing(input, deadline)
	if errors.Is(err, ErrAlreadyTimeOut) {
		return nil, energy, false, err
	}
	if err != nil {
		return []byte{}, cost, false, nil
	}
	return ret, cost, true, nil
}

var errBN128BadPairingInput = errors.New("bad bn128 pairing input size")

func pairingResult(ok bool) []byte {
	out := make([]byte, 32)
	if ok {
		out[31] = 1
	}
	return out
}

const errBN128PairingTimeout = cpuTimeoutError("CPU timeout for 'precompiled contract pair' operation executing")

func runBN128Pairing(input []byte, deadline time.Time) ([]byte, error) {
	if len(input)%bn128PairSize != 0 {
		return nil, errBN128BadPairingInput
	}
	pairs := len(input) / bn128PairSize
	g1s := make([]bn254.G1Affine, pairs)
	g2s := make([]bn254.G2Affine, pairs)
	for i := range g1s {
		if !deadline.IsZero() && time.Now().After(deadline) {
			return nil, errBN128PairingTimeout
		}
		offset := i * bn128PairSize
		g1 := input[offset : offset+64]
		g2 := input[offset+64 : offset+bn128PairSize]
		// BN254's decoder also understands compressed points. The TVM only
		// accepts canonical, uncompressed coordinates (including infinity).
		if g1[0]&0xc0 != 0 || g2[0]&0xc0 != 0 {
			return nil, errBN128BadPairingInput
		}
		if _, err := g1s[i].SetBytes(g1); err != nil {
			return nil, err
		}
		if _, err := g2s[i].SetBytes(g2); err != nil {
			return nil, err
		}
	}
	if deadline.IsZero() {
		if pairs == 0 {
			return pairingResult(true), nil
		}
		ok, err := bn254.PairingCheck(g1s, g2s)
		return pairingResult(ok), err
	}

	// Accumulate individual Miller loops so an expired deadline can stop the
	// precompile between pairs. The shared final exponentiation is unchanged.
	var product bn254.GT
	product.SetOne()
	for i := range g1s {
		factor, err := bn254.MillerLoop(g1s[i:i+1], g2s[i:i+1])
		if err != nil {
			return nil, err
		}
		product.Mul(&product, &factor)
		if time.Now().After(deadline) {
			return nil, errBN128PairingTimeout
		}
	}
	result := bn254.FinalExponentiation(&product)
	if time.Now().After(deadline) {
		return nil, errBN128PairingTimeout
	}
	return pairingResult(result.IsOne()), nil
}

func newBN128G1(blob []byte) (*bn256.G1, error) {
	p := new(bn256.G1)
	if _, err := p.Unmarshal(blob); err != nil {
		return nil, err
	}
	return p, nil
}
