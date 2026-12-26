package txpool

import (
	"crypto/ecdsa"
	"sync"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func makeSignedPoolTestTx(t testing.TB, key *ecdsa.PrivateKey, nonce int64, withRet bool) (*types.Transaction, tcommon.Address) {
	t.Helper()
	owner := crypto.PubkeyToAddress(&key.PublicKey)
	var to tcommon.Address
	to[0] = tcommon.AddressPrefixMainnet
	to[20] = 0x55
	anyC, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       100 + nonce,
	})
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	nowMs := time.Now().UnixMilli()
	raw := &corepb.TransactionRaw{
		RefBlockBytes: []byte{0x00, 0x01},
		RefBlockHash:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Timestamp:     nowMs + nonce,
		Expiration:    nowMs + nonce + 60_000,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: anyC,
		}},
	}
	unsigned := types.NewTransactionFromPB(&corepb.Transaction{RawData: raw})
	digest := unsigned.Hash()
	sig, err := crypto.Sign(digest[:], key)
	if err != nil {
		t.Fatalf("crypto.Sign: %v", err)
	}
	pb := &corepb.Transaction{
		RawData:   raw,
		Signature: [][]byte{sig},
	}
	if withRet {
		pb.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	}
	return types.NewTransactionFromPB(pb), owner
}

func TestTxPool_PreservesSignerMemosAcrossRetStripAndDuplicateUpgrade(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	txWithRet, wantAddr := makeSignedPoolTestTx(t, key, 1, true)
	txWithRet.SetValidatedPermToken(17)
	if _, err := txWithRet.RecoverSignersStrict(); err != nil {
		t.Fatal(err)
	}

	pool := New()
	if err := pool.Add(txWithRet); err != nil {
		t.Fatalf("pool.Add(txWithRet): %v", err)
	}
	stored := pool.Get(txWithRet.Hash())
	if stored == nil {
		t.Fatal("expected tx in pool")
	}
	if len(stored.Proto().GetRet()) != 0 {
		t.Fatal("expected pool.Add to strip Ret field")
	}
	if stored.ValidatedPermToken() != 17 {
		t.Fatalf("stored ValidatedPermToken = %d, want 17", stored.ValidatedPermToken())
	}
	if !stored.HasVerifiedSigners(true) || stored.HasCachedSigners(false) {
		t.Fatal("stored pool tx lost verified strict signer memo across stripTransactionRet")
	}
	pending := pool.Pending()
	if len(pending) != 1 || !pending[0].HasVerifiedSigners(true) {
		t.Fatal("Pending() entry missing verified strict signer memo")
	}
	addrs, err := pending[0].RecoverSignersStrict()
	if err != nil || len(addrs) != 1 || addrs[0] != wantAddr {
		t.Fatalf("pending RecoverSignersStrict = (%v, %v), want [%s]", addrs, err, wantAddr)
	}

	// Duplicate Add with a newly warmed signer memo upgrades an existing cold pool entry.
	coldTx, _ := makeSignedPoolTestTx(t, key, 2, false)
	if err := pool.Add(coldTx); err != nil {
		t.Fatalf("pool.Add(coldTx): %v", err)
	}
	if pool.Get(coldTx.Hash()).HasVerifiedSigners(true) {
		t.Fatal("coldTx unexpectedly had verified signers before warming")
	}
	warmDup := types.NewTransactionFromPB(proto.Clone(coldTx.Proto()).(*corepb.Transaction))
	if _, err := warmDup.RecoverSignersStrict(); err != nil {
		t.Fatal(err)
	}
	if err := pool.Add(warmDup); err != ErrAlreadyKnown {
		t.Fatalf("duplicate pool.Add = %v, want ErrAlreadyKnown", err)
	}
	if !pool.Get(coldTx.Hash()).HasVerifiedSigners(true) {
		t.Fatal("duplicate pool.Add failed to propagate verified signer memo onto existing entry")
	}
}

func TestTxPool_ReorgRePushPreservesVerifiedSignerMemos(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	txOrphaned, _ := makeSignedPoolTestTx(t, key, 10, true)
	txKept, _ := makeSignedPoolTestTx(t, key, 20, true)

	droppedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 12, Timestamp: time.Now().UnixMilli()}},
		Transactions: []*corepb.Transaction{txOrphaned.Proto(), txKept.Proto()},
	})
	// Simulate block execution having already recovered strict signers on droppedBlock.
	for _, btx := range droppedBlock.Transactions() {
		if _, err := btx.RecoverSignersStrict(); err != nil {
			t.Fatal(err)
		}
	}
	appliedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 12, Timestamp: time.Now().UnixMilli()}},
		Transactions: []*corepb.Transaction{txKept.Proto()},
	})

	pool := New()
	pool.OnBlock(droppedBlock)

	validateCalls := 0
	reAdded := pool.ReorgRePush([]*types.Block{droppedBlock}, []*types.Block{appliedBlock}, func(clean *types.Transaction) error {
		validateCalls++
		if !clean.HasVerifiedSigners(true) {
			t.Errorf("ReorgRePush candidate lost verified strict signer memo during stripTransactionRet")
		}
		if len(clean.Proto().GetRet()) != 0 {
			t.Errorf("ReorgRePush candidate still carries Ret")
		}
		clean.SetValidatedPermToken(99)
		return nil
	})
	if reAdded != 1 || validateCalls != 1 {
		t.Fatalf("ReorgRePush reAdded=%d validateCalls=%d, want 1/1", reAdded, validateCalls)
	}
	requeued := pool.Get(txOrphaned.Hash())
	if requeued == nil || !requeued.HasVerifiedSigners(true) || requeued.ValidatedPermToken() != 99 {
		t.Fatalf("requeued tx missing verified signer memo or perm token: %v", requeued)
	}
}

func TestTxPool_PropagateBlockSignerCachesAndRejectMalleatedSignatures(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pool := New()

	// Tx 1: valid tx in pool with verified strict signers.
	tx1, wantAddr := makeSignedPoolTestTx(t, key, 101, false)
	if _, err := tx1.RecoverSignersStrict(); err != nil {
		t.Fatal(err)
	}
	if err := pool.Add(tx1); err != nil {
		t.Fatal(err)
	}

	// Tx 2: valid tx in pool, but peer block carries SAME RawData (same txHash!)
	// with a 69-byte trailing-garbage signature that Proposal 100 MUST reject.
	tx2InPool, _ := makeSignedPoolTestTx(t, key, 102, false)
	if _, err := tx2InPool.RecoverSignersStrict(); err != nil {
		t.Fatal(err)
	}
	if err := pool.Add(tx2InPool); err != nil {
		t.Fatal(err)
	}
	tx2MalleatedPB := proto.Clone(tx2InPool.Proto()).(*corepb.Transaction)
	tx2MalleatedPB.Signature[0] = append(append([]byte(nil), tx2MalleatedPB.Signature[0]...), 1, 2, 3, 4) // 69 bytes

	// Tx 3: not in pool at all.
	tx3Unseen, _ := makeSignedPoolTestTx(t, key, 103, false)

	// Build wire block (attaching Ret[0].ContractRet = SUCCESS on tx1, matching real blocks)
	// and round-trip through Marshal/UnmarshalBlock so every block tx wrapper is cold.
	tx1InBlockPB := proto.Clone(tx1.Proto()).(*corepb.Transaction)
	tx1InBlockPB.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}

	blkPB := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 77}},
		Transactions: []*corepb.Transaction{
			tx1InBlockPB,
			tx2MalleatedPB,
			tx3Unseen.Proto(),
		},
	}
	rawBlock, err := types.NewBlockFromPB(blkPB).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	wireBlock, err := types.UnmarshalBlock(rawBlock)
	if err != nil {
		t.Fatal(err)
	}

	warmed := pool.PropagateBlocksSignerCaches([]*types.Block{wireBlock})
	if warmed != 1 {
		t.Fatalf("PropagateBlocksSignerCaches warmed = %d, want 1 (exact match only)", warmed)
	}

	blockTxs := wireBlock.Transactions()
	// Exact match (even with Ret attached in block!) was warmed from pool.
	if !blockTxs[0].HasVerifiedSigners(true) {
		t.Fatal("exact pool match in wireBlock was not warmed")
	}
	addrs, err := blockTxs[0].RecoverSignersStrict()
	if err != nil || len(addrs) != 1 || addrs[0] != wantAddr {
		t.Fatalf("blockTxs[0].RecoverSignersStrict = (%v, %v), want [%s]", addrs, err, wantAddr)
	}

	// Malleated 69-byte signature with identical txHash MUST NOT inherit pool's verified memo!
	if blockTxs[1].HasCachedSigners(true) || blockTxs[1].HasCachedSigners(false) {
		t.Fatal("malleated-signature block tx inherited TxPool signer memo!")
	}
	if _, err := blockTxs[1].RecoverSignersStrict(); err != types.ErrBadSignatureLength {
		t.Fatalf("malleated 69B block tx RecoverSignersStrict = %v, want ErrBadSignatureLength", err)
	}

	// Unseen tx remains cold until recovered.
	if blockTxs[2].HasCachedSigners(true) {
		t.Fatal("unseen tx unexpectedly reported cached signers")
	}
}

func TestTxPool_ConcurrentSignerPropagationIsRaceFree(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	pool := New()
	const nTxs = 24
	txs := make([]*types.Transaction, nTxs)
	pbTxs := make([]*corepb.Transaction, nTxs)
	for i := 0; i < nTxs; i++ {
		tx, _ := makeSignedPoolTestTx(t, key, int64(1000+i), i%2 == 0)
		txs[i] = tx
		cloned := proto.Clone(tx.Proto()).(*corepb.Transaction)
		cloned.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
		pbTxs[i] = cloned
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	// Writers: warm signers, Add, Pending, Remove/re-Add.
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := id; i < nTxs; i += 2 {
				_, _ = txs[i].RecoverSignersStrict()
				_ = pool.Add(txs[i])
				_ = pool.Pending()
				if i%5 == 0 {
					pool.Remove(txs[i].Hash())
					_ = pool.Add(txs[i])
				}
			}
		}(w)
	}
	// Readers: propagate onto fresh block & standalone tx wrappers and recover signers.
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			blk := types.NewBlockFromPB(&corepb.Block{
				BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(10 + id)}},
				Transactions: pbTxs,
			})
			_ = pool.PropagateBlockSignerCaches(blk)
			for _, btx := range blk.Transactions() {
				_ = pool.PropagateSignerCache(btx)
				if _, err := btx.RecoverSignersStrict(); err != nil {
					t.Errorf("concurrent RecoverSignersStrict failed: %v", err)
				}
			}
		}(r)
	}
	close(start)
	wg.Wait()
}
