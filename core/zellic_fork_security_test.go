package core

import (
	"bytes"
	"crypto/ecdsa"
	"errors"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func signBlockForTest(t *testing.T, blk *types.Block, key *ecdsa.PrivateKey) *types.Block {
	t.Helper()
	if err := SignBlock(blk, key); err != nil {
		t.Fatalf("SignBlock: %v", err)
	}
	return blk
}

func makeSignedEmptyBlock(t *testing.T, num int64, ts int64, parent tcommon.Hash, witness tcommon.Address, key *ecdsa.PrivateKey) *types.Block {
	t.Helper()
	zeroRoot := tcommon.Hash{}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         num,
				Timestamp:      ts,
				ParentHash:     parent.Bytes(),
				WitnessAddress: witness.Bytes(),
				TxTrieRoot:     zeroRoot.Bytes(),
			},
		},
	})
	return signBlockForTest(t, blk, key)
}

func TestValidateBlockPreAdmissionRejectsNonWitnessAndMissingAccountUnderMultiSign(t *testing.T) {
	bc, srKey, err := setupVerifyChain(t)
	if err != nil {
		t.Fatal(err)
	}

	// Advance canonical head to #1.
	srAddr := bc.ActiveWitnesses()[0]
	b1 := makeSignedEmptyBlock(t, 1, 3000, bc.CurrentBlock().Hash(), srAddr, srKey)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("insert b1: %v", err)
	}

	// 1. Zellic 3.1 + 3.14: a brand-new non-witness account signing a fork block
	// at #1 must be rejected BEFORE KhaosDB admission.
	attackerKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	attackerAddr := crypto.PubkeyToAddress(&attackerKey.PublicKey)
	forgedFork := makeSignedEmptyBlock(t, 1, 6000, bc.GetBlockByNumber(0).Hash(), attackerAddr, attackerKey)
	if err := bc.InsertBlock(forgedFork); !errors.Is(err, dpos.ErrInvalidWitness) {
		t.Fatalf("expected ErrInvalidWitness for non-witness fork block, got %v", err)
	}
	if bc.HasBlockInKhaosDB(forgedFork.Hash()) {
		t.Fatal("non-witness forged fork block must not be admitted to KhaosDB (Zellic 3.14)")
	}

	// 2. Zellic 3.1: under AllowMultiSign, if a witness is in ActiveWitnesses
	// but has NO Account record in StateDB, validateBlockPreAdmission must fail
	// closed rather than falling back to witnessAddr.
	dp := bc.DynProps()
	dp.Set("allow_multi_sign", 1)
	bc.SetDynPropsCacheForTest(dp)

	ghostKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	ghostAddr := crypto.PubkeyToAddress(&ghostKey.PublicKey)
	bc.activeWitnesses.Store([]tcommon.Address{srAddr, ghostAddr})

	// Ghost witness has no Account object in StateDB -> must fail closed under AllowMultiSign.
	ghostFork := makeSignedEmptyBlock(t, 1, 6000, bc.GetBlockByNumber(0).Hash(), ghostAddr, ghostKey)
	if err := bc.InsertBlock(ghostFork); !errors.Is(err, dpos.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for missing-account witness under AllowMultiSign, got %v", err)
	}
	if bc.HasBlockInKhaosDB(ghostFork.Hash()) {
		t.Fatal("missing-account witness block must not enter KhaosDB (Zellic 3.1)")
	}
}

func TestValidateBlockPreAdmissionAllowsCrossBranchWitnessPermissionRotation(t *testing.T) {
	// Use a 2-SR chain so genesis stays in the unfinalized fork window across
	// heights 1..2 (a 1-SR chain solidifies every block immediately).
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	srKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	sr2Key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	srAddr := crypto.PubkeyToAddress(&srKey.PublicKey)
	sr2Addr := crypto.PubkeyToAddress(&sr2Key.PublicKey)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: srAddr, Balance: 1_000_000},
			{Address: sr2Addr, Balance: 1_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: srAddr, VoteCount: 1000, URL: "http://sr1"},
			{Address: sr2Addr, VoteCount: 900, URL: "http://sr2"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 9_000_000_000,
			"allow_multi_sign":      1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	eng := dpos.New(bc)
	bc.SetEngine(eng)
	keyFor := func(w tcommon.Address) *ecdsa.PrivateKey {
		if w == srAddr {
			return srKey
		}
		return sr2Key
	}

	// Canonical branch A: #1A, #2A.
	w1, err := eng.GetScheduledWitness(1)
	if err != nil {
		t.Fatal(err)
	}
	b1A := makeSignedEmptyBlock(t, 1, 3000, bc.GetBlockByNumber(0).Hash(), w1, keyFor(w1))
	if err := bc.InsertBlock(b1A); err != nil {
		t.Fatalf("insert b1A: %v", err)
	}
	w2, err := eng.GetScheduledWitness(1) // slot 1 relative to b1A (ts=3000) -> ts=6000
	if err != nil {
		t.Fatal(err)
	}
	b2A := makeSignedEmptyBlock(t, 2, 6000, b1A.Hash(), w2, keyFor(w2))
	if err := bc.InsertBlock(b2A); err != nil {
		t.Fatalf("insert b2A: %v", err)
	}

	// Fork branch B: #1B contains an AccountPermissionUpdateContract for srAddr
	// delegating witness permission to delegateKey (signed by srKey).
	delegateKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	delegateAddr := crypto.PubkeyToAddress(&delegateKey.PublicKey)
	permAny, err := anypb.New(&contractpb.AccountPermissionUpdateContract{
		OwnerAddress: srAddr[:],
		Owner: &corepb.Permission{
			Type:           corepb.Permission_Owner,
			Id:             0,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: srAddr[:], Weight: 1}},
		},
		Witness: &corepb.Permission{
			Type:           corepb.Permission_Witness,
			Id:             1,
			PermissionName: "witness",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: delegateAddr[:], Weight: 1}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	permTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_AccountPermissionUpdateContract,
				Parameter: permAny,
			}},
		},
	}
	merkle1B, err := types.TransactionMerkleRoot([]*corepb.Transaction{permTx})
	if err != nil {
		t.Fatal(err)
	}
	b1B := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      9000,
				ParentHash:     bc.GetBlockByNumber(0).Hash().Bytes(),
				WitnessAddress: srAddr[:],
				TxTrieRoot:     merkle1B[:],
			},
		},
		Transactions: []*corepb.Transaction{permTx},
	})
	signBlockForTest(t, b1B, srKey)
	if err := bc.InsertBlock(b1B); err != nil {
		t.Fatalf("insert fork b1B: %v", err)
	}

	// Prune permUpdatedOwners explicitly (simulating producer.go:697) to prove
	// cross-branch recognition relies on KhaosDB branch inspection (Zellic 3.12).
	bc.PrunePermissionUpdatedOwners(txpool.New())

	// #2B is built on #1B and signed by the rotated delegateKey (which does NOT
	// match canonical head's witness permission yet). Pre-admission must allow
	// it into KhaosDB so a heavier fork branch can switchFork cleanly!
	b2B := makeSignedEmptyBlock(t, 2, 12000, b1B.Hash(), srAddr, delegateKey)
	if err := bc.InsertBlock(b2B); err != nil {
		t.Fatalf("expected fork b2B with rotated delegate key to be admitted to KhaosDB (Zellic 3.12), got %v", err)
	}
	if !bc.HasBlockInKhaosDB(b2B.Hash()) {
		t.Fatal("expected b2B present in KhaosDB")
	}
}

func TestPermUpdatedOwnerSetTracksWitnessCreateContract(t *testing.T) {
	var owner tcommon.Address
	owner[0] = 0x41
	owner[20] = 0x09

	wcAny, err := anypb.New(&contractpb.WitnessCreateContract{
		OwnerAddress: owner[:],
		Url:          []byte("http://sr9.example"),
	})
	if err != nil {
		t.Fatal(err)
	}
	wcTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_WitnessCreateContract,
				Parameter: wcAny,
			}},
		},
	})

	var set permUpdatedOwnerSet
	set.RecordBlock(10, []*types.Transaction{wcTx})
	if !set.Has(owner) {
		t.Fatal("expected permUpdatedOwnerSet to track WitnessCreateContract owner (Zellic 3.15 / #7137)")
	}
	set.Reset()
	blk := types.NewBlockFromPB(&corepb.Block{
		Transactions: []*corepb.Transaction{wcTx.Proto()},
	})
	set.RecordDroppedBlocks(9, []*types.Block{blk})
	if !set.Has(owner) {
		t.Fatal("expected RecordDroppedBlocks to track WitnessCreateContract owner on reorg")
	}
}

func TestValidateTransactionRejectsAuthsAndOversizedSignature(t *testing.T) {
	bc, key, err := setupVerifyChain(t)
	if err != nil {
		t.Fatal(err)
	}
	owner := crypto.PubkeyToAddress(&key.PublicKey)
	tcAny, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    owner[:],
		Amount:       10,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Transaction with raw_data.auths must fail with ErrTransactionHasAuths (Zellic 3.7 / #7064).
	authTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: time.Now().Add(time.Hour).UnixMilli(),
			Auths:      []*corepb.Authority{{}},
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: tcAny,
			}},
		},
		Signature: [][]byte{bytes.Repeat([]byte{0x01}, 65)},
	})
	if err := bc.ValidateTransaction(authTx); !errors.Is(err, ErrTransactionHasAuths) {
		t.Fatalf("expected ErrTransactionHasAuths, got %v", err)
	}

	// 2. Transaction with 120-byte padded signature must fail with ErrInvalidTxSignatureLength (Zellic 3.20 / #7001).
	paddedTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: bc.CurrentBlock().Timestamp() + 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: tcAny,
			}},
		},
		Signature: [][]byte{bytes.Repeat([]byte{0x01}, 120)},
	})
	if err := bc.ValidateTransaction(paddedTx); !errors.Is(err, ErrInvalidTxSignatureLength) {
		t.Fatalf("expected ErrInvalidTxSignatureLength, got %v", err)
	}
}
