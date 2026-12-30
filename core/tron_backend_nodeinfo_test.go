package core

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/version"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestTronBackendNodeInfoProvider(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{Config: params.MainnetChainConfig}
	SetupGenesisBlock(diskdb, genesis)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	backend := NewTronBackend(bc, txpool.New())
	backend.SetSyncInfoProvider(func() tronapi.SyncInfo {
		return tronapi.SyncInfo{Paused: true, PeerCount: 16, PauseBlock: 1, PauseError: "test failure"}
	})

	info := backend.GetNodeInfo()
	if info.CurrentBlock != 0 || info.LastInsertTime <= 0 {
		t.Fatalf("base node info = %+v", info)
	}
	if info.Client != version.ClientName || info.Version != version.WithCommit() || info.ProtocolVersion != version.ProtocolVersion {
		t.Fatalf("version identity mismatch = %+v", info)
	}
	if info.ConfigNodeInfo == nil || info.ConfigNodeInfo.CodeVersion != version.NetworkProtocolVersion(false) {
		t.Fatalf("configNodeInfo = %+v, want codeVersion %q", info.ConfigNodeInfo, version.NetworkProtocolVersion(false))
	}
	if info.Sync == nil || !info.Sync.Paused || info.Sync.PeerCount != 16 || info.Sync.PauseBlock != 1 || info.Sync.PauseError != "test failure" {
		t.Fatalf("sync node info = %+v", info.Sync)
	}
}

func TestTronBackend_InsertBlockEvictsMinedAndExpiredFromTxPool(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	var sender, receiver tcommon.Address
	sender[0], sender[20] = 0x41, 0x01
	receiver[0], receiver[20] = 0x41, 0x02
	const (
		genesisTimeMs int64 = 3_000
		blockTimeMs   int64 = 6_000
	)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: genesisTimeMs,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 10_000_000},
		},
	}
	SetupGenesisBlock(diskdb, genesis)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	pool := txpool.New()
	_ = NewTronBackend(bc, pool)

	makeTransfer := func(amount, exp int64) *types.Transaction {
		param, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: sender.Bytes(),
			ToAddress:    receiver.Bytes(),
			Amount:       amount,
		})
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  genesisTimeMs,
				Expiration: exp,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		})
	}

	txMined := makeTransfer(100, blockTimeMs+60_000)
	txExpired := makeTransfer(200, blockTimeMs-1_000)
	txKeep := makeTransfer(300, blockTimeMs+60_000)
	for _, tx := range []*types.Transaction{txMined, txExpired, txKeep} {
		if err := pool.Add(tx); err != nil {
			t.Fatalf("pool.Add: %v", err)
		}
	}

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				ParentHash:     bc.CurrentBlock().Hash().Bytes(),
				Timestamp:      blockTimeMs,
				WitnessAddress: sender.Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{txMined.Proto()},
	})
	if err := bc.InsertBlock(blk); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}

	if pool.Count() != 1 {
		t.Fatalf("pool.Count() after block insert = %d, want 1", pool.Count())
	}
	if pool.Get(txKeep.Hash()) == nil {
		t.Fatal("expected txKeep to stay in pool")
	}
	if pool.Get(txMined.Hash()) != nil || !pool.IsKnown(txMined.Hash()) {
		t.Fatal("expected txMined evicted from pending and recorded in recent-mined cache")
	}
	if pool.Get(txExpired.Hash()) != nil {
		t.Fatal("expected txExpired evicted on block insert")
	}
}
