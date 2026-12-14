package main

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestNewProductionTxPoolWiresCanonicalHeadTimeFunc(t *testing.T) {
	// Nil chain must never panic.
	nilPool := newProductionTxPool(nil)
	if nilPool == nil {
		t.Fatal("newProductionTxPool(nil) returned nil")
	}
	if pruned := nilPool.PruneExpired(10_000); pruned != 0 {
		t.Fatalf("nilPool.PruneExpired = %d, want 0", pruned)
	}

	// Build a minimal live BlockChain whose canonical head is at timestamp 10_000 ms.
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 10_000,
	}
	db := ethrawdb.NewMemoryDatabase()
	if _, _, err := core.SetupGenesisBlock(db, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := core.NewBlockChain(db, state.NewDatabase(db), genesis.Config)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	t.Cleanup(func() { _ = bc.Close() })

	pool := newProductionTxPool(bc)

	// Simulate stale high recorded head timestamp (e.g. from a discarded missed-slot
	// fork ahead of the live canonical head at 10_000 ms) via PruneExpired(50_000).
	// A tx expiring at 30_000 ms is valid against the live canonical head (10_000 ms)
	// and must NOT be evicted during an expiration sweep bounded by WithCanonicalHeadTimeFunc.
	tx := buildProductionPoolTestTransferTx(t, 30_000)
	if err := pool.Add(tx); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}
	if pruned := pool.PruneExpired(50_000); pruned != 0 {
		t.Fatalf("PruneExpired(50_000) pruned %d txs despite live canonical head=10_000 < tx.Expiration=30_000", pruned)
	}
	if pool.Count() != 1 {
		t.Fatalf("pool.Count() = %d, want 1", pool.Count())
	}

	// A tx expiring at 5_000 ms IS expired even against the live canonical head (10_000 ms).
	expiredTx := buildProductionPoolTestTransferTx(t, 5_000)
	if err := pool.Add(expiredTx); err != nil {
		t.Fatalf("pool.Add(expired): %v", err)
	}
	if pruned := pool.PruneExpired(50_000); pruned != 1 {
		t.Fatalf("PruneExpired(50_000) pruned %d txs, want 1 (only tx with expiration=5_000 <= head=10_000)", pruned)
	}
	if pool.Count() != 1 {
		t.Fatalf("pool.Count() after pruning expired tx = %d, want 1", pool.Count())
	}
}

func buildProductionPoolTestTransferTx(t *testing.T, expirationMs int64) *types.Transaction {
	t.Helper()
	owner := make([]byte, 21)
	owner[0] = 0x41
	owner[20] = 1
	to := make([]byte, 21)
	to[0] = 0x41
	to[20] = 2
	tc := &contractpb.TransferContract{
		OwnerAddress: owner,
		ToAddress:    to,
		Amount:       100,
	}
	val, err := proto.Marshal(tc)
	if err != nil {
		t.Fatalf("marshal TransferContract: %v", err)
	}
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  1_000,
			Expiration: expirationMs,
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.TransferContract",
					Value:   val,
				},
			}},
		},
		Signature: [][]byte{make([]byte, 65)},
	}
	return types.NewTransactionFromPB(pb)
}
