package crypto

import (
	"fmt"
	"hash"
	"math/big"
	"sync"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	gethkeccak "github.com/ethereum/go-ethereum/crypto/keccak"

	"github.com/tronprotocol/go-tron/common"
)

// emptyKeccakAddr20 is keccak256("")[12:] — the 20-byte address java-tron's
// ECKey.recoverPubBytesFromSignature produces when ECDSA recovery yields the
// point at infinity. java does NOT reject that case: it encodes the infinity
// point as a single 0x00 byte and Hash.computeAddress then hashes the empty
// slice. The constant is computed once at init from Keccak256(nil).
var emptyKeccakAddr20 = ethcrypto.Keccak256(nil)[12:]

// secp256k1SqrtExp is (P + 1) / 4 for secp256k1 field prime P ≡ 3 (mod 4),
// used by the BouncyCastle-compatible point decompression fallback.
var (
	secp256k1P       = new(big.Int).Set(ethcrypto.S256().Params().P)
	secp256k1N       = new(big.Int).Set(ethcrypto.S256().Params().N)
	secp256k1Seven   = big.NewInt(7)
	secp256k1SqrtExp = new(big.Int).Rsh(new(big.Int).Add(secp256k1P, big.NewInt(1)), 2)
)

// signerKeccakPool reuses the legacy Keccak state used after public-key
// recovery. Signature prewarming runs concurrently across transactions, so a
// sync.Pool gives each caller exclusive scratch without serializing the crypto
// work. Reset occurs before every use and the digest is copied into a value
// before the state is returned.
type signerKeccakScratch struct {
	h      signerKeccakState
	digest common.Hash
}

// signerKeccakState exposes the sponge's destructive Read path. Sum must copy
// the full state before finalizing; each scratch has exclusive ownership until
// it returns to the pool, so Read can write the address digest directly.
type signerKeccakState interface {
	hash.Hash
	Read([]byte) (int, error)
}

var signerKeccakPool = sync.Pool{
	New: func() any {
		return &signerKeccakScratch{h: gethkeccak.NewLegacyKeccak256().(signerKeccakState)}
	},
}

func signerAddressHash(pubkey []byte) common.Hash {
	scratch := signerKeccakPool.Get().(*signerKeccakScratch)
	scratch.h.Reset()
	_, _ = scratch.h.Write(pubkey)
	_, _ = scratch.h.Read(scratch.digest[:])
	digest := scratch.digest
	signerKeccakPool.Put(scratch)
	return digest
}

// SigToAddressStrict recovers the TRON signer address using strict secp256k1
// ECDSA recovery only (v in {0, 1}, no BouncyCastle fallback for s=0, s>=N,
// or point-at-infinity). Used by non-historical network authentication paths
// such as SR Fast-Forward Relay Hello verification (java-tron #7001).
func SigToAddressStrict(hash, recoverySig []byte) (common.Address, error) {
	if len(hash) != 32 {
		return common.Address{}, fmt.Errorf("invalid message hash length %d, want 32", len(hash))
	}
	if len(recoverySig) != ethcrypto.SignatureLength {
		return common.Address{}, fmt.Errorf("invalid signature length %d, want %d", len(recoverySig), ethcrypto.SignatureLength)
	}
	if recoverySig[ethcrypto.RecoveryIDOffset] > 1 {
		return common.Address{}, fmt.Errorf("invalid recovery id %d", recoverySig[ethcrypto.RecoveryIDOffset])
	}
	pubBytes, err := ethcrypto.Ecrecover(hash, recoverySig)
	if err != nil {
		return common.Address{}, err
	}
	digest := signerAddressHash(pubBytes[1:])
	var addr common.Address
	addr[0] = common.AddressPrefixMainnet
	copy(addr[1:], digest[12:])
	return addr, nil
}

// SigToAddressStrictJava recovers the TRON signer address under java-tron's
// strict ECDSA validation rules (Proposal 100 / ALLOW_STRICT_ECDSA_VALIDATION,
// ECKey.recoverPubBytesFromSignature(..., strictValidation=true)):
//   - len(hash) == 32, len(recoverySig) == 65, recId in [0, 3];
//   - r in [1, N), s in [1, N) (high-S remains accepted, matching java-tron);
//   - recovered public key Q must not be the point at infinity.
func SigToAddressStrictJava(hash, recoverySig []byte) (common.Address, error) {
	if len(hash) != 32 {
		return common.Address{}, fmt.Errorf("invalid message hash length %d, want 32", len(hash))
	}
	if len(recoverySig) != ethcrypto.SignatureLength {
		return common.Address{}, fmt.Errorf("invalid signature length %d, want %d", len(recoverySig), ethcrypto.SignatureLength)
	}
	recID := recoverySig[ethcrypto.RecoveryIDOffset]
	if recID > 3 {
		return common.Address{}, fmt.Errorf("invalid recovery id %d", recID)
	}
	if recID <= 1 {
		pubBytes, err := ethcrypto.Ecrecover(hash, recoverySig)
		if err != nil {
			return common.Address{}, err
		}
		digest := signerAddressHash(pubBytes[1:])
		var addr common.Address
		addr[0] = common.AddressPrefixMainnet
		copy(addr[1:], digest[12:])
		return addr, nil
	}
	if addr, ok := recoverJavaBouncyCastle(hash, recoverySig, true); ok {
		return addr, nil
	}
	return common.Address{}, fmt.Errorf("strict ECDSA recovery failed for recId %d", recID)
}

// SigToAddressJavaCompat recovers the TRON signer address from a transaction
// signature, reproducing java-tron's ECKey.signatureToAddress EXACTLY —
// including the point-at-infinity quirk that go-ethereum/decred reject.
//
// recoverySig must be the 65-byte [r||s||v] form with v already normalized to
// a geth-style recovery id (0/1), i.e. the output of signatureForRecovery.
//
// java's recoverPubBytesFromSignature never checks whether the recovered
// public key Q is the point at infinity; for such a signature it returns a
// single 0x00 byte, and computeAddress hashes the empty slice to
// keccak256("")[12:]. Nile block 18,278,266 carries a TransferContract
// "signed" by exactly this ghost address (its owner == keccak256("")[12:]),
// which every java node accepted — so gtron must mirror it bit-for-bit rather
// than reject the block. Any OTHER recovery failure (malformed R, r/s out of
// range) is a genuine bad signature that java also rejects, so it propagates.
func SigToAddressJavaCompat(hash, recoverySig []byte) (common.Address, error) {
	if len(hash) != 32 {
		return common.Address{}, fmt.Errorf("invalid message hash length %d, want 32", len(hash))
	}
	// Ecrecover returns the uncompressed SEC public key directly. Compared with
	// SigToPub + PubkeyToAddress this avoids converting the native secp256k1 key
	// to ecdsa.PublicKey/big.Int only to serialize it back to the same 65 bytes.
	// It also preserves geth's build-specific acceleration: libsecp256k1 under
	// cgo and the decred implementation on pure-Go builds.
	pubBytes, err := ethcrypto.Ecrecover(hash, recoverySig)
	if err == nil {
		digest := signerAddressHash(pubBytes[1:])
		var addr common.Address
		addr[0] = common.AddressPrefixMainnet
		copy(addr[1:], digest[12:])
		return addr, nil
	}
	// Fallback matching java-tron v4.8.2.4 ECKey.recoverPubBytesFromSignature
	// (BouncyCastle math): handles point-at-infinity (keccak256("")[12:]),
	// s == 0, s >= N (reduced mod N), and N < r < P with recId < 2.
	if addr, ok := recoverJavaBouncyCastle(hash, recoverySig, false); ok {
		return addr, nil
	}
	return common.Address{}, err
}

// recoverJavaBouncyCastle reproduces java-tron ECKey.recoverPubBytesFromSignature
// (BouncyCastle math). When strict is false (legacy pre-Proposal-100), it handles
// inputs that strict libsecp256k1/decred Ecrecover rejects (point at infinity,
// s == 0, s >= N, N < r < P). When strict is true (Proposal 100), it enforces
// r,s in [1, N) and rejects point-at-infinity Q (used for valid recId in {2,3}).
func recoverJavaBouncyCastle(hash, recoverySig []byte, strict bool) (common.Address, bool) {
	if len(recoverySig) != ethcrypto.SignatureLength || hash == nil {
		return common.Address{}, false
	}
	recID := recoverySig[ethcrypto.RecoveryIDOffset]
	if recID > 3 {
		return common.Address{}, false
	}
	r := new(big.Int).SetBytes(recoverySig[0:32])
	s := new(big.Int).SetBytes(recoverySig[32:64])
	if strict {
		if r.Sign() <= 0 || r.Cmp(secp256k1N) >= 0 {
			return common.Address{}, false
		}
		if s.Sign() <= 0 || s.Cmp(secp256k1N) >= 0 {
			return common.Address{}, false
		}
	}

	// 1.1 x = r + (recId / 2) * N
	x := new(big.Int).Set(r)
	if recID >= 2 {
		x.Add(x, secp256k1N)
	}
	if x.Cmp(secp256k1P) >= 0 {
		return common.Address{}, false
	}

	// 1.3 Decompress R = (x, y) on y^2 = x^3 + 7 (mod P) with y parity = recID & 1.
	x3 := new(big.Int).Mul(x, x)
	x3.Mod(x3, secp256k1P)
	x3.Mul(x3, x)
	x3.Mod(x3, secp256k1P)
	y2 := new(big.Int).Add(x3, secp256k1Seven)
	y2.Mod(y2, secp256k1P)

	y := new(big.Int).Exp(y2, secp256k1SqrtExp, secp256k1P)
	check := new(big.Int).Mul(y, y)
	check.Mod(check, secp256k1P)
	if check.Cmp(y2) != 0 {
		return common.Address{}, false
	}
	wantOdd := (recID & 1) == 1
	if (y.Bit(0) == 1) != wantOdd {
		y.Sub(secp256k1P, y)
	}

	// 1.6.1 Q = (r^-1 * (-e) mod N) * G + (r^-1 * s mod N) * R
	// Java calls sig.r.modInverse(n) which throws ArithmeticException iff r ≡ 0 (mod N).
	rInv := new(big.Int).ModInverse(r, secp256k1N)
	if rInv == nil {
		return common.Address{}, false
	}
	e := new(big.Int).SetBytes(hash)
	eInv := new(big.Int).Neg(e)
	eInv.Mod(eInv, secp256k1N)

	srInv := new(big.Int).Mul(rInv, s)
	srInv.Mod(srInv, secp256k1N)
	eInvrInv := new(big.Int).Mul(rInv, eInv)
	eInvrInv.Mod(eInvrInv, secp256k1N)

	curve := ethcrypto.S256()
	var (
		x1, y1 *big.Int
		x2, y2p *big.Int
		qx, qy *big.Int
	)
	p1Inf := eInvrInv.Sign() == 0
	if !p1Inf {
		x1, y1 = curve.ScalarBaseMult(eInvrInv.Bytes())
	}
	p2Inf := srInv.Sign() == 0
	if !p2Inf {
		x2, y2p = curve.ScalarMult(x, y, srInv.Bytes())
	}

	isInf := false
	switch {
	case p1Inf && p2Inf:
		isInf = true
	case p1Inf:
		qx, qy = x2, y2p
	case p2Inf:
		qx, qy = x1, y1
	case x1.Cmp(x2) == 0:
		if y1.Cmp(y2p) == 0 {
			qx, qy = curve.Double(x1, y1)
		} else {
			isInf = true
		}
	default:
		qx, qy = curve.Add(x1, y1, x2, y2p)
	}
	if !isInf && (qx == nil || qy == nil || (qx.Sign() == 0 && qy.Sign() == 0)) {
		isInf = true
	}

	var addr common.Address
	addr[0] = common.AddressPrefixMainnet
	if isInf {
		if strict {
			return common.Address{}, false
		}
		copy(addr[1:], emptyKeccakAddr20)
		return addr, true
	}
	var pub64 [64]byte
	qx.FillBytes(pub64[0:32])
	qy.FillBytes(pub64[32:64])
	digest := signerAddressHash(pub64[:])
	copy(addr[1:], digest[12:])
	return addr, true
}
