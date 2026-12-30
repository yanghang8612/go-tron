package types

import (
	"crypto/ecdsa"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func makeSignedTestTransferPB(t testing.TB, amount int64, keys ...*ecdsa.PrivateKey) (*corepb.Transaction, []common.Address) {
	t.Helper()
	if len(keys) == 0 {
		t.Fatal("at least one signing key is required")
	}
	addrs := make([]common.Address, len(keys))
	for i, k := range keys {
		addrs[i] = crypto.PubkeyToAddress(&k.PublicKey)
	}
	var to common.Address
	to[0] = common.AddressPrefixMainnet
	to[20] = 0x77
	param, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: addrs[0].Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       amount,
	})
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	raw := &corepb.TransactionRaw{
		RefBlockBytes: []byte{0x01, 0x02},
		RefBlockHash:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Expiration:    120_000,
		Timestamp:     1_000 + amount,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: param,
		}},
	}
	unsigned := NewTransactionFromPB(&corepb.Transaction{RawData: raw})
	digest := unsigned.Hash()
	sigs := make([][]byte, len(keys))
	for i, k := range keys {
		sig, err := crypto.Sign(digest[:], k)
		if err != nil {
			t.Fatalf("crypto.Sign[%d]: %v", i, err)
		}
		sigs[i] = sig
	}
	return &corepb.Transaction{
		RawData:   raw,
		Signature: sigs,
	}, addrs
}

func TestCopySignerCacheFrom_SingleAndMultiSigModeIsolation(t *testing.T) {
	k1, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	k2, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	k3, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Strict-only single-sig source warms ONLY strict memo on dst (never legacy).
	pb1, want1 := makeSignedTestTransferPB(t, 100, k1)
	srcStrict := NewTransactionFromPB(pb1)
	if srcStrict.HasCachedSigners(false) || srcStrict.HasCachedSigners(true) {
		t.Fatal("fresh transaction unexpectedly reported cached signers")
	}
	gotStrict, err := srcStrict.RecoverSignersStrict()
	if err != nil || len(gotStrict) != 1 || gotStrict[0] != want1[0] {
		t.Fatalf("RecoverSignersStrict = (%v, %v), want %v", gotStrict, err, want1)
	}
	if !srcStrict.HasVerifiedSigners(true) || srcStrict.HasCachedSigners(false) {
		t.Fatal("strict recovery must set strict verified flag without touching legacy memo")
	}

	clonedPB1 := proto.Clone(pb1).(*corepb.Transaction)
	clonedPB1.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	dstStrict := NewTransactionFromPB(clonedPB1)
	if !dstStrict.CopySignerCacheFrom(srcStrict) {
		t.Fatal("CopySignerCacheFrom returned false for identical RawData + Signature")
	}
	if !dstStrict.HasVerifiedSigners(true) {
		t.Fatal("dstStrict missing verified strict signers after CopySignerCacheFrom")
	}
	if dstStrict.HasCachedSigners(false) {
		t.Fatal("CopySignerCacheFrom leaked strict memo into legacy memo")
	}
	dstAddrs, err := dstStrict.RecoverSignersWithMode(true)
	if err != nil || len(dstAddrs) != 1 || dstAddrs[0] != want1[0] {
		t.Fatalf("dstStrict.RecoverSignersWithMode(true) = (%v, %v), want %v", dstAddrs, err, want1)
	}
	if &dstAddrs[0] == &gotStrict[0] {
		t.Fatal("CopySignerCacheFrom shared mutable inline backing array between src and dst")
	}

	// 2. Legacy-only 69-byte trailing-garbage signature copies ONLY legacy memo;
	// Proposal 100 strict validation on dst MUST still reject ErrBadSignatureLength.
	pb69, want69 := makeSignedTestTransferPB(t, 200, k1)
	pb69.Signature[0] = append(append([]byte(nil), pb69.Signature[0]...), 0xde, 0xad, 0xbe, 0xef) // 69 bytes
	srcLegacy69 := NewTransactionFromPB(pb69)
	gotLegacy, err := srcLegacy69.RecoverSigners()
	if err != nil || len(gotLegacy) != 1 || gotLegacy[0] != want69[0] {
		t.Fatalf("legacy 69B RecoverSigners = (%v, %v), want %v", gotLegacy, err, want69)
	}
	dst69 := NewTransactionFromPB(proto.Clone(pb69).(*corepb.Transaction))
	if !dst69.CopySignerCacheFrom(srcLegacy69) {
		t.Fatal("CopySignerCacheFrom should copy verified legacy memo for identical 69B tx")
	}
	if !dst69.HasVerifiedSigners(false) || dst69.HasCachedSigners(true) {
		t.Fatal("dst69 memo flags wrong after legacy-only copy")
	}
	if _, err := dst69.RecoverSignersStrict(); err != ErrBadSignatureLength {
		t.Fatalf("Proposal 100 strict check after legacy memo copy = %v, want ErrBadSignatureLength", err)
	}
	if !dst69.HasCachedSigners(true) || dst69.HasVerifiedSigners(true) {
		t.Fatal("failed strict check must be cached as non-verified")
	}

	// 3. Multi-sig (3 keys) with both modes warmed copies independent slices.
	pbMulti, wantMulti := makeSignedTestTransferPB(t, 300, k1, k2, k3)
	srcMulti := NewTransactionFromPB(pbMulti)
	if _, err := srcMulti.RecoverSigners(); err != nil {
		t.Fatal(err)
	}
	srcMultiStrict, err := srcMulti.RecoverSignersStrict()
	if err != nil {
		t.Fatal(err)
	}
	dstMulti := WrapProtoWithSignerCache(proto.Clone(pbMulti).(*corepb.Transaction), srcMulti)
	if !dstMulti.HasVerifiedSigners(false) || !dstMulti.HasVerifiedSigners(true) {
		t.Fatal("WrapProtoWithSignerCache failed to copy both verified multi-sig memos")
	}
	dstMultiStrict, err := dstMulti.RecoverSignersStrict()
	if err != nil || !equalAddresses(dstMultiStrict, wantMulti) {
		t.Fatalf("dstMulti.RecoverSignersStrict = (%v, %v), want %v", dstMultiStrict, err, wantMulti)
	}
	if &dstMultiStrict[0] == &srcMultiStrict[0] {
		t.Fatal("multi-sig CopySignerCacheFrom shared slice backing array between src and dst")
	}
}

func TestCopySignerCacheFrom_RejectsAllMutationsAndUnverifiedSources(t *testing.T) {
	k1, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	k2, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pb, _ := makeSignedTestTransferPB(t, 500, k1, k2)

	// Nil / cold / error-cached / unsigned guards.
	var nilTx *Transaction
	if nilTx.CopySignerCacheFrom(nil) {
		t.Fatal("nil CopySignerCacheFrom returned true")
	}
	coldSrc := NewTransactionFromPB(proto.Clone(pb).(*corepb.Transaction))
	coldDst := NewTransactionFromPB(proto.Clone(pb).(*corepb.Transaction))
	if coldDst.CopySignerCacheFrom(coldSrc) {
		t.Fatal("cold source should not copy signer cache")
	}

	badPB := proto.Clone(pb).(*corepb.Transaction)
	badPB.Signature = [][]byte{make([]byte, 64)}
	errSrc := NewTransactionFromPB(badPB)
	_, _ = errSrc.RecoverSignersStrict()
	if NewTransactionFromPB(proto.Clone(badPB).(*corepb.Transaction)).CopySignerCacheFrom(errSrc) {
		t.Fatal("error-memoized source must never propagate as verified signer cache")
	}

	unsignedPB := proto.Clone(pb).(*corepb.Transaction)
	unsignedPB.Signature = nil
	unsignedSrc := NewTransactionFromPB(unsignedPB)
	_, _ = unsignedSrc.RecoverSigners()
	if NewTransactionFromPB(proto.Clone(unsignedPB).(*corepb.Transaction)).CopySignerCacheFrom(unsignedSrc) {
		t.Fatal("unsigned transaction must not propagate signer cache")
	}

	// Warm a valid source.
	src := NewTransactionFromPB(proto.Clone(pb).(*corepb.Transaction))
	if _, err := src.RecoverSignersStrict(); err != nil {
		t.Fatal(err)
	}

	// 1. RawData field mutation on dst rejected.
	mutRawPB := proto.Clone(pb).(*corepb.Transaction)
	mutRawPB.RawData.Timestamp++
	if NewTransactionFromPB(mutRawPB).CopySignerCacheFrom(src) {
		t.Fatal("CopySignerCacheFrom accepted mutated RawData.Timestamp")
	}

	// 2. Unknown field appended to dst RawData rejected.
	unkRawPB := proto.Clone(pb).(*corepb.Transaction)
	unkRawPB.RawData.ProtoReflect().SetUnknown([]byte{0xf8, 0x0f, 0x01})
	if NewTransactionFromPB(unkRawPB).CopySignerCacheFrom(src) {
		t.Fatal("CopySignerCacheFrom accepted RawData with extra unknown wire bytes")
	}

	// 3. Same RawData (same tx.Hash()!) with trailing byte added to signature rejected.
	trailingSigPB := proto.Clone(pb).(*corepb.Transaction)
	trailingSigPB.Signature[0] = append(append([]byte(nil), trailingSigPB.Signature[0]...), 0x00)
	if NewTransactionFromPB(trailingSigPB).CopySignerCacheFrom(src) {
		t.Fatal("CopySignerCacheFrom accepted signature with extra trailing byte")
	}

	// 4. Same RawData with v normalized 0/1 <-> 27/28 (different raw sig bytes) rejected.
	vShiftPB := proto.Clone(pb).(*corepb.Transaction)
	vShiftPB.Signature[0] = append([]byte(nil), vShiftPB.Signature[0]...)
	vShiftPB.Signature[0][64] += 27
	if NewTransactionFromPB(vShiftPB).CopySignerCacheFrom(src) {
		t.Fatal("CopySignerCacheFrom accepted modified v header byte")
	}

	// 5. Same RawData with swapped signature order rejected.
	swappedSigPB := proto.Clone(pb).(*corepb.Transaction)
	swappedSigPB.Signature[0], swappedSigPB.Signature[1] = swappedSigPB.Signature[1], swappedSigPB.Signature[0]
	if NewTransactionFromPB(swappedSigPB).CopySignerCacheFrom(src) {
		t.Fatal("CopySignerCacheFrom accepted reordered multi-sig slice")
	}

	// 6. Post-recovery in-place mutation of shared src.pb.RawData rejected!
	aliasedRawSrc := NewTransactionFromPB(proto.Clone(pb).(*corepb.Transaction))
	if _, err := aliasedRawSrc.RecoverSignersStrict(); err != nil {
		t.Fatal(err)
	}
	aliasedRawSrc.Proto().RawData.Expiration += 3_000
	aliasedRawDst := NewTransactionFromPB(&corepb.Transaction{
		RawData:   aliasedRawSrc.Proto().RawData,
		Signature: aliasedRawSrc.Proto().Signature,
	})
	if aliasedRawDst.CopySignerCacheFrom(aliasedRawSrc) {
		t.Fatal("CopySignerCacheFrom accepted in-place post-recovery mutation of shared RawData")
	}

	// 7. Post-recovery in-place mutation of shared src.pb.Signature[0] rejected!
	aliasedSigSrc := NewTransactionFromPB(proto.Clone(pb).(*corepb.Transaction))
	if _, err := aliasedSigSrc.RecoverSignersStrict(); err != nil {
		t.Fatal(err)
	}
	aliasedSigSrc.Proto().Signature[0][0] ^= 0xff
	aliasedSigDst := NewTransactionFromPB(&corepb.Transaction{
		RawData:   aliasedSigSrc.Proto().RawData,
		Signature: aliasedSigSrc.Proto().Signature,
	})
	if aliasedSigDst.CopySignerCacheFrom(aliasedSigSrc) {
		t.Fatal("CopySignerCacheFrom accepted in-place post-recovery mutation of shared Signature")
	}
}

func TestCloneWithoutRet_StripsUnknownPreservesVerifiedMemosAndPermToken(t *testing.T) {
	k1, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pb, want := makeSignedTestTransferPB(t, 777, k1)
	pb.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	pb.ProtoReflect().SetUnknown([]byte{0x78, 0x2a})

	tx := NewTransactionFromPB(pb)
	tx.SetValidatedPermToken(42)
	if _, err := tx.RecoverSignersStrict(); err != nil {
		t.Fatal(err)
	}

	clean := tx.CloneWithoutRet()
	if clean == tx {
		t.Fatal("CloneWithoutRet returned original wrapper despite non-empty Ret")
	}
	if len(clean.Proto().GetRet()) != 0 {
		t.Fatalf("clean Ret len = %d, want 0", len(clean.Proto().GetRet()))
	}
	if len(tx.Proto().GetRet()) != 1 {
		t.Fatal("CloneWithoutRet mutated original transaction's Ret")
	}
	if got := clean.Proto().ProtoReflect().GetUnknown(); len(got) != 0 || string(pb.ProtoReflect().GetUnknown()) != "\x78\x2a" {
		t.Fatalf("clean unknown fields = %x, want empty and original unchanged", got)
	}
	if clean.ValidatedPermToken() != 42 {
		t.Fatalf("clean ValidatedPermToken = %d, want 42", clean.ValidatedPermToken())
	}
	if !clean.HasVerifiedSigners(true) || clean.HasCachedSigners(false) {
		t.Fatal("CloneWithoutRet did not preserve exact verified signer memo flags")
	}
	got, err := clean.RecoverSignersStrict()
	if err != nil || !equalAddresses(got, want) {
		t.Fatalf("clean.RecoverSignersStrict = (%v, %v), want %v", got, err, want)
	}
	if clean.CloneWithoutRet() != clean {
		t.Fatal("CloneWithoutRet on already Ret-free transaction should be a no-op")
	}
}

func TestCopySignerCacheFrom_ConcurrentRaceFree(t *testing.T) {
	k1, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	k2, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pb, want := makeSignedTestTransferPB(t, 999, k1, k2)
	src := NewTransactionFromPB(pb)
	sharedDst := NewTransactionFromPB(proto.Clone(pb).(*corepb.Transaction))

	const workers = 32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			strict := id%2 == 0
			switch id % 4 {
			case 0:
				addrs, err := src.RecoverSignersWithMode(strict)
				if err != nil || !equalAddresses(addrs, want) {
					t.Errorf("src recover(%v): got (%v, %v), want %v", strict, addrs, err, want)
				}
			case 1:
				_ = sharedDst.CopySignerCacheFrom(src)
				addrs, err := sharedDst.RecoverSignersWithMode(strict)
				if err != nil || !equalAddresses(addrs, want) {
					t.Errorf("sharedDst recover(%v): got (%v, %v), want %v", strict, addrs, err, want)
				}
			case 2:
				local := NewTransactionFromPB(proto.Clone(pb).(*corepb.Transaction))
				_ = local.CopySignerCacheFrom(src)
				addrs, err := local.RecoverSignersWithMode(strict)
				if err != nil || !equalAddresses(addrs, want) {
					t.Errorf("local recover(%v): got (%v, %v), want %v", strict, addrs, err, want)
				}
			default:
				_ = src.HasCachedSigners(strict)
				_ = src.HasVerifiedSigners(strict)
				_ = sharedDst.HasCachedSigners(strict)
				_ = sharedDst.HasVerifiedSigners(strict)
			}
		}(i)
	}
	close(start)
	wg.Wait()
}
