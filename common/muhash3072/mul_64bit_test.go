package muhash3072

import (
	"crypto/sha256"
	"encoding/binary"
	"math/big"
	"math/rand"
	"testing"

	"golang.org/x/crypto/chacha20"
)

func wordsFromFixed96(z *[96]uint64) *big.Int {
	w := make([]big.Word, 96)
	for i := 0; i < 96; i++ {
		w[i] = big.Word(z[i])
	}
	trimmed := 96
	for trimmed > 0 && w[trimmed-1] == 0 {
		trimmed--
	}
	var out big.Int
	out.SetBits(w[:trimmed])
	return &out
}

func TestMulMod3072BigDifferential(t *testing.T) {
	if !bigWordIs64 {
		t.Skip("fixed-width 64-bit limbs require 64-bit big.Word")
	}
	p := modulus
	pm1 := new(big.Int).Sub(new(big.Int).Set(p), big.NewInt(1))
	edgeVals := []*big.Int{
		big.NewInt(0),
		big.NewInt(1),
		big.NewInt(2),
		new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 64), big.NewInt(1)),
		new(big.Int).Lsh(big.NewInt(1), 768),
		new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 768), big.NewInt(1)),
		new(big.Int).Lsh(big.NewInt(1), 1536),
		new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 1536), big.NewInt(1)),
		new(big.Int).Sub(new(big.Int).Set(p), big.NewInt(2)),
		pm1,
	}

	checkPair := func(label string, a, b *big.Int) {
		t.Helper()
		wantProd := new(big.Int).Mul(a, b)
		wantMod := new(big.Int).Mod(wantProd, p)

		// Verify all 96 pre-reduction product limbs of mul48Karatsuba directly.
		var aa, bb [48]uint64
		for i, w := range a.Bits() {
			aa[i] = uint64(w)
		}
		for i, w := range b.Bits() {
			bb[i] = uint64(w)
		}
		var prod [96]uint64
		mul48Karatsuba(&prod, &aa, &bb)
		if gotProd := wordsFromFixed96(&prod); gotProd.Cmp(wantProd) != 0 {
			t.Fatalf("%s 96-limb product mismatch:\ngot =%x\nwant=%x", label, gotProd.Bytes(), wantProd.Bytes())
		}

		// Verify reduce96Mod3072IntoWords against generic Mod.
		dw := make([]big.Word, 48)
		trimmed := reduce96Mod3072IntoWords(dw, &prod)
		var gotRed big.Int
		gotRed.SetBits(dw[:trimmed])
		if gotRed.Cmp(wantMod) != 0 {
			t.Fatalf("%s reduction mismatch:\ngot =%x\nwant=%x", label, gotRed.Bytes(), wantMod.Bytes())
		}

		// Verify mulMod3072Big entry point (including distinct dst, dst==a, dst==b, and dst==a==b).
		if hasFastMul24 {
			var got big.Int
			if !mulMod3072Big(&got, a, b) {
				t.Fatalf("%s mulMod3072Big fell back despite hasFastMul24=true", label)
			}
			if got.Cmp(wantMod) != 0 {
				t.Fatalf("%s mulMod3072Big mismatch:\ngot =%x\nwant=%x", label, got.Bytes(), wantMod.Bytes())
			}

			aliasA := new(big.Int).Set(a)
			if !mulMod3072Big(aliasA, aliasA, b) {
				t.Fatalf("%s mulMod3072Big (dst==a) fell back despite hasFastMul24=true", label)
			}
			if aliasA.Cmp(wantMod) != 0 {
				t.Fatalf("%s mulMod3072Big (dst==a) mismatch:\ngot =%x\nwant=%x", label, aliasA.Bytes(), wantMod.Bytes())
			}

			aliasB := new(big.Int).Set(b)
			if !mulMod3072Big(aliasB, a, aliasB) {
				t.Fatalf("%s mulMod3072Big (dst==b) fell back despite hasFastMul24=true", label)
			}
			if aliasB.Cmp(wantMod) != 0 {
				t.Fatalf("%s mulMod3072Big (dst==b) mismatch:\ngot =%x\nwant=%x", label, aliasB.Bytes(), wantMod.Bytes())
			}

			wantSelf := new(big.Int).Mod(new(big.Int).Mul(a, a), p)
			selfA := new(big.Int).Set(a)
			if !mulMod3072Big(selfA, selfA, selfA) {
				t.Fatalf("%s mulMod3072Big (dst==a==b) fell back despite hasFastMul24=true", label)
			}
			if selfA.Cmp(wantSelf) != 0 {
				t.Fatalf("%s mulMod3072Big (dst==a==b) mismatch:\ngot =%x\nwant=%x", label, selfA.Bytes(), wantSelf.Bytes())
			}
		}
	}

	for i, a := range edgeVals {
		for j, b := range edgeVals {
			checkPair("edge", a, b)
			_ = i
			_ = j
		}
	}

	rng := rand.New(rand.NewSource(20261214))
	var rawA, rawB [fieldBytes]byte
	for i := 0; i < 4096; i++ {
		rng.Read(rawA[:])
		rng.Read(rawB[:])
		a := new(big.Int).SetBytes(rawA[:])
		b := new(big.Int).SetBytes(rawB[:])
		a.Mod(a, p)
		b.Mod(b, p)
		checkPair("rand", a, b)
	}
}

func BenchmarkMulMod3072Compare(b *testing.B) {
	if !bigWordIs64 {
		b.Skip("fixed-width 64-bit benchmark requires 64-bit big.Word")
	}
	rng := rand.New(rand.NewSource(1))
	var rawA, rawB [fieldBytes]byte
	rng.Read(rawA[:])
	rng.Read(rawB[:])
	a := new(big.Int).SetBytes(rawA[:])
	a.Mod(a, modulus)
	bv := new(big.Int).SetBytes(rawB[:])
	bv.Mod(bv, modulus)

	var ref big.Int
	var refRed reductionScratch
	ref.Mul(a, bv)
	refRed.reduceProduct(&ref)

	b.Run("BigIntMul+Reduce", func(b *testing.B) {
		var prod big.Int
		var red reductionScratch
		prod.Mul(a, bv)
		red.reduceProduct(&prod)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			prod.Mul(a, bv)
			red.reduceProduct(&prod)
		}
	})

	b.Run("FixedKaratsuba48", func(b *testing.B) {
		if !hasFastMul24 {
			b.Skip("BMI2/ADX multiplication unavailable")
		}
		var dst big.Int
		if !mulMod3072Big(&dst, a, bv) {
			b.Fatal("mulMod3072Big unexpectedly fell back")
		}
		if dst.Cmp(&ref) != 0 {
			b.Fatal("mulMod3072Big result mismatch against reference")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			mulMod3072Big(&dst, a, bv)
		}
	})

	b.Run("ChaCha20Scalar", func(b *testing.B) {
		key := sha256.Sum256([]byte("bench-key"))
		words := make([]big.Word, fieldWords)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			chacha20MapWords(key, words)
		}
	})

	b.Run("ChaCha20XCrypto", func(b *testing.B) {
		key := sha256.Sum256([]byte("bench-key"))
		var nonce [12]byte
		var zero [fieldBytes]byte
		var out [fieldBytes]byte
		words := make([]big.Word, fieldWords)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			c, _ := chacha20.NewUnauthenticatedCipher(key[:], nonce[:])
			c.XORKeyStream(out[:], zero[:])
			for j := 0; j < fieldWords; j++ {
				words[j] = big.Word(binary.LittleEndian.Uint64(out[j*8:]))
			}
		}
	})
}
