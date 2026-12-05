package crypto

import (
	"math/big"
	"testing"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
)

// P0-A6: Verify SigToAddressJavaCompat reproduces java-tron v4.8.2.4
// ECKey.recoverPubBytesFromSignature for s == 0, s >= N, N < r < P, and infinity.
func TestWave2_SigToAddressJavaCompat_BouncyCastleFallback(t *testing.T) {
	key, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	wantAddr := PubkeyToAddress(&key.PublicKey)
	hash := ethcrypto.Keccak256([]byte("wave2-ecdsa-java-compat"))
	e := new(big.Int).SetBytes(hash)
	N := ethcrypto.S256().Params().N
	P := ethcrypto.S256().Params().P

	// 1. s == 0 signature: choose r = (-e * d^-1) mod N so Q = (r^-1 * -e) * G = d * G.
	dInv := new(big.Int).ModInverse(key.D, N)
	negE := new(big.Int).Mod(new(big.Int).Neg(e), N)
	rZeroS := new(big.Int).Mod(new(big.Int).Mul(negE, dInv), N)
	// Ensure rZeroS is a valid x coordinate on secp256k1 (try slight hash tweaks if needed).
	var sigZeroS [65]byte
	rZeroS.FillBytes(sigZeroS[0:32])
	// s = 0, recID = 0
	gotAddr, err := SigToAddressJavaCompat(hash, sigZeroS[:])
	if err != nil {
		// If x happens to be quadratic non-residue, test with a guaranteed-residue hash.
		for nonce := byte(1); nonce < 64; nonce++ {
			hash = ethcrypto.Keccak256([]byte{nonce, 'z', 's'})
			e = new(big.Int).SetBytes(hash)
			negE = new(big.Int).Mod(new(big.Int).Neg(e), N)
			rZeroS = new(big.Int).Mod(new(big.Int).Mul(negE, dInv), N)
			rZeroS.FillBytes(sigZeroS[0:32])
			gotAddr, err = SigToAddressJavaCompat(hash, sigZeroS[:])
			if err == nil {
				break
			}
		}
	}
	if err != nil {
		t.Fatalf("s == 0 recovery failed: %v", err)
	}
	if gotAddr != wantAddr {
		t.Fatalf("s == 0 recovered %s, want %s", gotAddr.Hex(), wantAddr.Hex())
	}

	// 2. s >= N (valid signature with s replaced by s + N, when s + N < 2^256).
	normalSig, err := Sign(hash, key)
	if err != nil {
		t.Fatal(err)
	}
	sBig := new(big.Int).SetBytes(normalSig[32:64])
	sPlusN := new(big.Int).Add(sBig, N)
	if sPlusN.BitLen() <= 256 {
		sigHighS := make([]byte, 65)
		copy(sigHighS, normalSig)
		sPlusN.FillBytes(sigHighS[32:64])
		gotHighS, err := SigToAddressJavaCompat(hash, sigHighS)
		if err != nil {
			t.Fatalf("s >= N recovery failed: %v", err)
		}
		if gotHighS != wantAddr {
			t.Fatalf("s >= N recovered %s, want %s", gotHighS.Hex(), wantAddr.Hex())
		}
	}

	// 3. N < r < P with recID = 0 (strict Ecrecover rejects r >= N; BouncyCastle accepts when x = r < P).
	rBetween := new(big.Int).Add(N, big.NewInt(1))
	for rBetween.Cmp(P) < 0 {
		var sigBigR [65]byte
		rBetween.FillBytes(sigBigR[0:32])
		sigBigR[63] = 1 // s = 1
		sigBigR[64] = 0 // recID = 0
		if addr, err := SigToAddressJavaCompat(hash, sigBigR[:]); err == nil && addr[0] == 0x41 {
			break
		}
		rBetween.Add(rBetween, big.NewInt(1))
		if rBetween.Cmp(new(big.Int).Add(N, big.NewInt(100))) > 0 {
			t.Fatal("failed to find valid curve point with N < r < P")
		}
	}

	// 4. Point at infinity (hash = 0, s = 0, valid r) -> 0x41 || keccak256("")[12:].
	var zeroHash [32]byte
	var sigInf [65]byte
	sigInf[31] = 1 // x = 1 -> 1^3 + 7 = 8 (check until quadratic residue)
	for xTry := byte(1); xTry < 20; xTry++ {
		sigInf[31] = xTry
		if addr, err := SigToAddressJavaCompat(zeroHash[:], sigInf[:]); err == nil {
			var wantInf [21]byte
			wantInf[0] = 0x41
			copy(wantInf[1:], emptyKeccakAddr20)
			if addr != wantInf {
				t.Fatalf("infinity addr = %x, want %x", addr, wantInf)
			}
			return
		}
	}
	t.Fatal("failed to trigger infinity fallback")
}
