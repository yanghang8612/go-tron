package crypto

import (
	"math/big"
	"testing"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"

	"github.com/tronprotocol/go-tron/common"
)

func TestSigToAddressStrictJava_ValidLowAndHighS(t *testing.T) {
	priv, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	wantAddr := PubkeyToAddress(&priv.PublicKey)
	hash := ethcrypto.Keccak256([]byte("greatvoyage-v4.8.3-proposal-100"))

	sig, err := ethcrypto.Sign(hash, priv)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	gotLow, err := SigToAddressStrictJava(hash, sig)
	if err != nil {
		t.Fatalf("SigToAddressStrictJava(low-S): %v", err)
	}
	if gotLow != wantAddr {
		t.Fatalf("low-S addr = %x, want %x", gotLow, wantAddr)
	}

	// Proposal 100 (java-tron ECKey.recoverPubBytesFromSignature(..., strict=true))
	// still accepts high-S (1 <= s < N) with flipped recovery parity.
	highSig := append([]byte(nil), sig...)
	s := new(big.Int).SetBytes(highSig[32:64])
	highS := new(big.Int).Sub(secp256k1N, s)
	highS.FillBytes(highSig[32:64])
	highSig[64] ^= 1

	gotHigh, err := SigToAddressStrictJava(hash, highSig)
	if err != nil {
		t.Fatalf("SigToAddressStrictJava(high-S): %v", err)
	}
	if gotHigh != wantAddr {
		t.Fatalf("high-S addr = %x, want %x", gotHigh, wantAddr)
	}
}

func TestSigToAddressStrictJava_RejectsLegacyNonStrictInputs(t *testing.T) {
	hash := ethcrypto.Keccak256([]byte("strict-ecdsa-reject"))

	// 1. s == 0: legacy BouncyCastle recovers (or returns a point), strict must reject.
	zeroS := make([]byte, 65)
	zeroS[31] = 1 // r = 1 (valid x on secp256k1: 1^3+7 = 8; pick valid x below)
	// Find smallest r >= 1 with x^3 + 7 a quadratic residue mod P.
	validR := findValidSecp256k1X(big.NewInt(1))
	validR.FillBytes(zeroS[0:32])
	zeroS[64] = 0
	if _, err := SigToAddressJavaCompat(hash, zeroS); err != nil {
		t.Fatalf("legacy compat expected to tolerate s=0, got err=%v", err)
	}
	if _, err := SigToAddressStrictJava(hash, zeroS); err == nil {
		t.Fatal("SigToAddressStrictJava accepted s == 0; want error")
	}

	// 2. s >= N (s = N + 1): legacy reduces mod N, strict must reject.
	overS := append([]byte(nil), zeroS...)
	sOver := new(big.Int).Add(secp256k1N, big.NewInt(1))
	sOver.FillBytes(overS[32:64])
	if _, err := SigToAddressJavaCompat(hash, overS); err != nil {
		t.Fatalf("legacy compat expected to tolerate s>=N, got err=%v", err)
	}
	if _, err := SigToAddressStrictJava(hash, overS); err == nil {
		t.Fatal("SigToAddressStrictJava accepted s >= N; want error")
	}

	// 3. r == 0 -> rejected.
	zeroR := make([]byte, 65)
	zeroR[63] = 1
	if _, err := SigToAddressStrictJava(hash, zeroR); err == nil {
		t.Fatal("SigToAddressStrictJava accepted r == 0; want error")
	}

	// 4. r >= N -> rejected.
	overR := make([]byte, 65)
	rOver := findValidSecp256k1X(new(big.Int).Add(secp256k1N, big.NewInt(1)))
	rOver.FillBytes(overR[0:32])
	overR[63] = 1
	if _, err := SigToAddressStrictJava(hash, overR); err == nil {
		t.Fatal("SigToAddressStrictJava accepted r >= N; want error")
	}

	// 5. Point-at-infinity Q: pick k = 1 so R = G = (Gx, Gy), r = Gx, s = e (mod N).
	// Then Q = r^-1 * (-e*G + s*R) = r^-1 * (-e + e)*G = infinity.
	curve := ethcrypto.S256()
	infSig := make([]byte, 65)
	curve.Params().Gx.FillBytes(infSig[0:32])
	eModN := new(big.Int).Mod(new(big.Int).SetBytes(hash), secp256k1N)
	eModN.FillBytes(infSig[32:64])
	if curve.Params().Gy.Bit(0) == 1 {
		infSig[64] = 1
	} else {
		infSig[64] = 0
	}
	legacyInf, err := SigToAddressJavaCompat(hash, infSig)
	if err != nil {
		t.Fatalf("legacy compat expected to recover infinity ghost address, got err=%v", err)
	}
	var wantGhost common.Address
	wantGhost[0] = common.AddressPrefixMainnet
	copy(wantGhost[1:], emptyKeccakAddr20)
	if legacyInf != wantGhost {
		t.Fatalf("legacy infinity addr = %x, want ghost %x", legacyInf, wantGhost)
	}
	if _, err := SigToAddressStrictJava(hash, infSig); err == nil {
		t.Fatal("SigToAddressStrictJava accepted point-at-infinity Q; want error")
	}
}

func TestSigToAddressStrictJava_RecID2And3(t *testing.T) {
	hash := ethcrypto.Keccak256([]byte("recid-2-3-check"))
	// Small r such that x = r + N < P is a valid secp256k1 curve x-coordinate.
	x := findValidSecp256k1X(new(big.Int).Add(secp256k1N, big.NewInt(1)))
	r := new(big.Int).Sub(x, secp256k1N)
	if r.Sign() <= 0 || r.Cmp(secp256k1N) >= 0 {
		t.Fatalf("unexpected r=%x", r)
	}
	sig := make([]byte, 65)
	r.FillBytes(sig[0:32])
	sig[63] = 7 // s = 7 in [1, N)
	sig[64] = 2

	addr2, err := SigToAddressStrictJava(hash, sig)
	if err != nil {
		t.Fatalf("SigToAddressStrictJava(recId=2) failed: %v", err)
	}
	if addr2 == (common.Address{}) {
		t.Fatal("recovered empty address for valid recId=2")
	}

	// recId=2 with large r where r + N >= P must fail.
	badSig := make([]byte, 65)
	new(big.Int).Sub(secp256k1N, big.NewInt(1)).FillBytes(badSig[0:32])
	badSig[63] = 7
	badSig[64] = 2
	if _, err := SigToAddressStrictJava(hash, badSig); err == nil {
		t.Fatal("SigToAddressStrictJava accepted recId=2 with r+N >= P")
	}

	// recId=4 out of range -> rejected.
	sig[64] = 4
	if _, err := SigToAddressStrictJava(hash, sig); err == nil {
		t.Fatal("SigToAddressStrictJava accepted recId=4")
	}
}

func findValidSecp256k1X(start *big.Int) *big.Int {
	x := new(big.Int).Set(start)
	for {
		x3 := new(big.Int).Mul(x, x)
		x3.Mod(x3, secp256k1P)
		x3.Mul(x3, x)
		x3.Mod(x3, secp256k1P)
		y2 := new(big.Int).Add(x3, secp256k1Seven)
		y2.Mod(y2, secp256k1P)
		y := new(big.Int).Exp(y2, secp256k1SqrtExp, secp256k1P)
		check := new(big.Int).Mul(y, y)
		check.Mod(check, secp256k1P)
		if check.Cmp(y2) == 0 {
			return x
		}
		x.Add(x, big.NewInt(1))
	}
}

func TestRecoverySignatureValidation(t *testing.T) {
	hash := Keccak256([]byte("recovery signature format"))
	key, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	sig, err := Sign(hash, key)
	if err != nil {
		t.Fatal(err)
	}
	reject := func(s []byte) {
		t.Helper()
		if pub, err := SigToPub(hash, s); err == nil || pub != nil {
			t.Errorf("SigToPub accepted %x", s)
		}
		if addr, err := SigToAddressJavaCompat(hash, s); err == nil || addr != (common.Address{}) {
			t.Errorf("SigToAddressJavaCompat accepted %x", s)
		}
	}
	for _, s := range [][]byte{nil, sig[:1], sig[:64], append(sig, 0)} {
		reject(s)
	}
	for _, id := range []byte{4, 5, 6, 7, 27, 28, 29, 30, 31, 32, 33, 34, 255} {
		sig[64] = id
		reject(sig)
	}
	for id := byte(0); id <= 3; id++ {
		if id == 2 {
			// Reuse the Proposal 100 fixture for the two high recovery IDs.
			x := findValidSecp256k1X(new(big.Int).Add(secp256k1N, big.NewInt(1)))
			new(big.Int).Sub(x, secp256k1N).FillBytes(sig[:32])
			big.NewInt(7).FillBytes(sig[32:64])
		}
		sig[64] = id
		pub, err := SigToPub(hash, sig)
		if err != nil {
			t.Fatalf("SigToPub(%d): %v", id, err)
		}
		addr, err := SigToAddressJavaCompat(hash, sig)
		if err != nil || addr != PubkeyToAddress(pub) {
			t.Fatalf("recovery mismatch for ID %d: %x, %v", id, addr, err)
		}
	}
}
