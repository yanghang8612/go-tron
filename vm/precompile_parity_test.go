package vm

import (
	"bytes"
	"math"
	"math/big"
	"testing"
	"time"

	"github.com/consensys/gnark-crypto/ecc/bn254"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestMultiSignImplicitOwner(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	owner := crypto.PubkeyToAddress(&key.PublicKey)
	msg := int64ToBytes32(77)
	hash := hashForMultiSign(owner, 0, msg)
	sig, err := crypto.Sign(hash[:], key)
	if err != nil {
		t.Fatal(err)
	}
	multi := validateMultiSignInputN(owner, 0, msg, [][]byte{sig})
	// One ECDSA signature and three empty PQ arrays.
	pq := make([]byte, 16*32)
	copy(pq, multi[:96])
	for i, pos := range []int64{7, 13, 14, 15} {
		copy(pq[(i+3)*32:], int64ToBytes32(pos*32))
	}
	pq[8*32-1] = 1
	pq[9*32-1] = 32
	pq[10*32-1] = 65
	copy(pq[10*32:], sig)
	for _, kind := range []string{"EOA", "contract", "addBalanceLikeJava", "missing", "explicit", "storage error"} {
		t.Run(kind, func(t *testing.T) {
			tvm, db, _ := newTestTVMWithDB(t)
			tvm.cfg.SelfdestructRestrict = true
			switch kind {
			case "EOA":
				db.CreateAccount(owner, corepb.AccountType_Normal)
			case "contract":
				db.CreateAccount(owner, corepb.AccountType_Contract)
			case "explicit":
				db.CreateAccount(owner, corepb.AccountType_Normal)
				db.SetPermissions(owner, types.MakeDefaultOwnerPermission(addrFromUint(1234)), nil, nil)
			case "storage error":
				// Corrupt contract metadata produces a sticky state error. An
				// absent account must never mask this as a negative signature check.
				corrupt := addrFromUint(1234)
				db.CreateAccount(corrupt, corepb.AccountType_Contract)
				if err := db.SetAccountKV(corrupt, kvdomains.ContractMetadata, []byte("meta"), []byte{0xff}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Commit(); err != nil {
					t.Fatal(err)
				}
				_ = tvm.extCodeHash(corrupt)
				if db.Error() == nil {
					t.Fatal("expected sticky storage error")
				}
			case "addBalanceLikeJava":
				if err := tvm.addBalanceLikeJava(owner, 5); err != nil {
					t.Fatal(err)
				}
			}
			for _, tc := range []struct {
				p    precompiledContractWithStatus
				data []byte
			}{
				{&validateMultiSign{}, multi}, {&validateMultiPQSig{}, pq},
			} {
				out, _, ok, err := tc.p.RunWithStatus(tvm, zeroCaller, tc.data, 12000)
				if kind == "storage error" {
					if !IsFatalStorageError(err) || ok || out != nil {
						t.Fatalf("%T masked storage error: %x %t %v", tc.p, out, ok, err)
					}
					continue
				}
				if err != nil || !ok || !bytes.Equal(out, pqBoolWord(kind != "missing" && kind != "explicit")) {
					t.Fatalf("%T: %x ok=%v err=%v", tc.p, out, ok, err)
				}
				acc := db.GetAccount(owner)
				if (acc == nil) != (kind == "missing") || acc != nil && (acc.OwnerPermission() != nil) != (kind == "explicit") {
					t.Fatal("verification changed account")
				}
			}
		})
	}
}

func TestValidateMultiPQSigSchemePricing(t *testing.T) {
	input := make([]byte, 10*32)
	for i, v := range map[int]int64{3: 5 * 32, 4: 6 * 32, 5: 1, 6: 3, 7: int64(corepb.PQScheme_FN_DSA_512), 8: int64(corepb.PQScheme_ML_DSA_44), 9: 999} {
		copy(input[i*32:], int64ToBytes32(v))
	}
	p := &validateMultiPQSig{}
	if cost := p.energy(input); cost != 1500+3*2400 {
		t.Fatalf("mixed pricing %d", cost)
	}
	for _, n := range []int{7, 8, 9} {
		if cost := p.energy(input[:n*32]); cost != 12000 {
			t.Fatalf("truncated at word %d, cost %d", n, cost)
		}
	}
}

func TestBN128PairingFreshResult(t *testing.T) {
	_, _, g1, g2 := bn254.Generators()
	a, b := g1.RawBytes(), g2.RawBytes()
	for _, deadline := range []time.Time{{}, time.Now().Add(time.Minute)} {
		for _, input := range [][]byte{nil, append(a[:], b[:]...)} {
			first, err := runBN128Pairing(input, deadline)
			if err != nil {
				t.Fatal(err)
			}
			want := bytes.Clone(first)
			first[31] ^= 1
			second, err := runBN128Pairing(input, deadline)
			if err != nil || !bytes.Equal(second, want) {
				t.Fatalf("shared result %x, %v", second, err)
			}
		}
	}
}

func TestModExpFullPrecisionCost(t *testing.T) {
	// 2^31-1 bytes and a 96-bit adjusted exponent overflow the product
	// while its quotient is still representable as a Java long.
	const n = math.MaxInt32
	head := new(big.Int).Lsh(big.NewInt(1), 96)
	product := new(big.Int).Mul(new(big.Int).SetUint64(berlinMultComplexity(n)), big.NewInt(96))
	want := product.Quo(product, big.NewInt(20)).Uint64()
	if got := (&bigModExp{}).calcCost(n, 13, 0, head); got != want {
		t.Fatalf("got %d want %d", got, want)
	}
	for _, osaka := range []bool{false, true} {
		p := &bigModExp{osaka: osaka}
		expLens := []uint64{104, 128, n}
		if osaka {
			expLens = append(expLens, 13)
		}
		for _, expLen := range expLens {
			if got := p.calcCost(n, expLen, n, head); got != math.MaxInt64 {
				t.Errorf("osaka=%t expLen=%d: %d", osaka, expLen, got)
			}
		}
	}
}
