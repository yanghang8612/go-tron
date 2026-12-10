package core

import (
	"errors"
	"strings"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

type compactTransactionIndexAncient struct {
	rawdb.AncientReader
	coverage   uint64
	candidates map[[32]byte][]uint64
}

func (a *compactTransactionIndexAncient) TransactionIndexCandidates(hash [32]byte) ([]uint64, error) {
	return append([]uint64(nil), a.candidates[hash]...), nil
}

func (a *compactTransactionIndexAncient) TransactionIndexCoverage() uint64 {
	return a.coverage
}

func TestBlockChainSyncInsertDefersTransactionLookupUntilStage(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	genesis := &params.Genesis{
		Config: params.MainnetChainConfig,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetTransactionLookupETLOptions(etl.Options{TempDir: t.TempDir(), BufferLimit: 1, BatchSize: 1})

	transfer, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: testInsertAddr(1).Bytes(),
		ToAddress:    testInsertAddr(2).Bytes(),
		Amount:       5_000_000,
	})
	if err != nil {
		t.Fatalf("wrap transfer contract: %v", err)
	}
	txPB := &corepb.Transaction{RawData: &corepb.TransactionRaw{
		Expiration: 60_000,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: transfer,
		}},
	}}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number:     1,
			Timestamp:  3000,
			ParentHash: genesisHash[:],
		}},
		Transactions: []*corepb.Transaction{txPB},
	})
	txHash := block.Transactions()[0].Hash()

	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{block}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	if got := rawdb.ReadTransactionIndex(bc.ChainDB(), txHash[:]); got != nil {
		t.Fatalf("tx lookup before derived stage = %d, want nil", *got)
	}
	if got := rawdb.ReadTransactionInfo(bc.ChainDB(), txHash[:]); got != nil {
		t.Fatalf("tx info before derived stage = %+v, want nil without ti-/tx- materialization", got)
	}
	if infos := rawdb.ReadTransactionInfosByBlock(bc.ChainDB(), block.Number()); len(infos) != 1 {
		t.Fatalf("tx infos by block = %+v, want durable receipt", infos)
	}
	// While block 1 is still unsolidified/unflushed (durable StageFinish=0),
	// AdvanceTransactionLookupStage must NOT publish durable StageTxLookup=1
	// ahead of durable StageFinish.
	if result, err := bc.AdvanceTransactionLookupStage(1); err != nil || result.Advanced {
		t.Fatalf("TxLookup advanced ahead of durable StageFinish=0: result=%+v err=%v", result, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("durable StageTxLookup mutated while unsolidified: row=%+v ok=%v err=%v", row, ok, err)
	}
	if err := bc.buffer.FlushUpTo(block.Number(), diskdb); err != nil {
		t.Fatalf("flush block 1 to durable db: %v", err)
	}
	if result, err := bc.AdvanceTransactionLookupStageInterruptible(1, func() bool { return true }); !errors.Is(err, rawdb.ErrTransactionLookupRebuildInterrupted) || result.Advanced {
		t.Fatalf("interrupted TxLookup result=%+v err=%v", result, err)
	}
	if got := rawdb.ReadTransactionIndex(bc.ChainDB(), txHash[:]); got != nil {
		t.Fatalf("tx lookup after interrupted derived stage = %d, want nil", *got)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 || !row.HasBlockHash || row.BlockHash != genesisHash {
		t.Fatalf("TxLookup progress after interruption = %+v ok=%v err=%v, want genesis", row, ok, err)
	}

	result, err := bc.AdvanceTransactionLookupStage(1)
	if err != nil {
		t.Fatalf("AdvanceTransactionLookupStage: %v", err)
	}
	if !result.Advanced || result.Rebuilt == nil || result.Rebuilt.TransactionsIndexed != 1 {
		t.Fatalf("stage result = %+v, want one advanced transaction index", result)
	}
	if result.Rebuilt.ETL.SpilledRuns == 0 || result.Rebuilt.ETL.BatchWrites == 0 {
		t.Fatalf("TxLookup ETL stats = %+v, want configured spill and batch writes", result.Rebuilt.ETL)
	}
	if got := rawdb.ReadTransactionIndex(bc.ChainDB(), txHash[:]); got == nil || *got != block.Number() {
		t.Fatalf("tx lookup after derived stage = %v, want block %d", got, block.Number())
	}
	if got := rawdb.ReadTransactionInfo(bc.ChainDB(), txHash[:]); got == nil || got.Fee == 0 || got.BlockNumber != int64(block.Number()) {
		t.Fatalf("tx info after derived lookup fallback = %+v, want block receipt", got)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != block.Number() || !row.HasBlockHash || row.BlockHash != block.Hash() {
		t.Fatalf("TxLookup progress = %+v ok=%v err=%v, want block 1 hash-bound", row, ok, err)
	}
	stages := make(map[rawdb.StageID]rawdb.StageProgress)
	if err := rawdb.IterateStageProgress(bc.DB(), func(row rawdb.StageProgress) (bool, error) {
		stages[row.Stage] = row
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStageProgress: %v", err)
	}
	if issues := rawdb.CheckStageProgressOrder(stages); len(issues) != 0 {
		t.Fatalf("durable stage order issues after TxLookup advance: %+v", issues)
	}
}

func TestTransactionLookupStageRebuildsPebbleSnapshotWithoutChainLock(t *testing.T) {
	diskdb, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		diskdb.Close()
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(rawdb.WrapKeyValueStore(diskdb)), cfg)
	if err != nil {
		diskdb.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := bc.Close(); err != nil {
			t.Errorf("close blockchain: %v", err)
		}
		if err := diskdb.Close(); err != nil {
			t.Errorf("close pebble: %v", err)
		}
	})

	block := buildTransferBlock(t, 1, 3000, genesisHash, testInsertAddr(1), 5_000_000)
	txHash := block.Transactions()[0].Hash()
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{block}, nil); err != nil {
		t.Fatalf("insert sync block: %v", err)
	}
	if err := bc.buffer.FlushUpTo(block.Number(), diskdb); err != nil {
		t.Fatalf("flush block 1 to durable pebble: %v", err)
	}
	checkedUnlocked := false
	result, err := bc.AdvanceTransactionLookupStageInterruptible(1, func() bool {
		if checkedUnlocked {
			return false
		}
		checkedUnlocked = bc.chainmu.TryLock()
		if checkedUnlocked {
			bc.chainmu.Unlock()
		}
		return false
	})
	if err != nil {
		t.Fatalf("advance transaction lookup: %v", err)
	}
	if !checkedUnlocked {
		t.Fatal("Pebble transaction-lookup ETL held chainmu while scanning")
	}
	if !result.Advanced || result.Rebuilt == nil || result.Rebuilt.BlocksScanned != 1 || result.Rebuilt.TransactionsIndexed != 1 {
		t.Fatalf("transaction lookup result = %+v, want one block/transaction", result)
	}
	if got := rawdb.ReadTransactionIndex(bc.ChainDB(), txHash[:]); got == nil || *got != block.Number() {
		t.Fatalf("tx lookup after snapshot stage = %v, want block %d", got, block.Number())
	}
}

func TestBlockMetadataWriterDoesNotRecreateCompactHistoricalIndex(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	genesis := &params.Genesis{
		Config: params.MainnetChainConfig,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	ancient := &compactTransactionIndexAncient{
		AncientReader: rawdb.NoopAncient{},
		coverage:      2,
		candidates:    make(map[[32]byte][]uint64),
	}
	bc, err := NewBlockChainWithAncient(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig, ancient)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	transfer, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: testInsertAddr(1).Bytes(),
		ToAddress:    testInsertAddr(2).Bytes(),
		Amount:       5_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number: 1, Timestamp: 3000, ParentHash: genesisHash[:],
		}},
		Transactions: []*corepb.Transaction{{RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract, Parameter: transfer,
			}},
		}}},
	})
	txHash := block.Transactions()[0].Hash()
	ancient.candidates[txHash] = []uint64{block.Number()}
	if err := bc.InsertBlock(block); err != nil {
		t.Fatal(err)
	}
	hotKey := append([]byte("tx-"), txHash[:]...)
	if has, err := diskdb.Has(hotKey); err != nil || has {
		t.Fatalf("covered tx-* row present=%v err=%v, want absent", has, err)
	}
	if got := rawdb.ReadTransactionIndex(bc.ChainDB(), txHash[:]); got == nil || *got != block.Number() {
		t.Fatalf("cold transaction lookup=%v, want block %d", got, block.Number())
	}
}

func TestNewBlockChainClampsTransactionLookupStageAheadOfStoredHead(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	genesis := &params.Genesis{
		Config:            params.MainnetChainConfig,
		DynamicProperties: map[string]int64{},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(diskdb, rawdb.StageTxLookup, 7, [32]byte{0x07}); err != nil {
		t.Fatalf("seed ahead TxLookup stage: %v", err)
	}

	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain with ahead TxLookup stage: %v", err)
	}
	defer bc.Close()
	if row, ok, err := rawdb.ReadStageProgressRow(diskdb, rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 || !row.HasBlockHash || row.BlockHash != genesisHash {
		t.Fatalf("clamped TxLookup stage = %+v ok=%v err=%v, want genesis hash-bound", row, ok, err)
	}
}

func TestTransactionLookupStageSkipsRedundantRebuildWhenBufferedProgressCaughtUp(t *testing.T) {
	diskdb, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	cfg := cloneMainnetChainConfig()
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		diskdb.Close()
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(rawdb.WrapKeyValueStore(diskdb)), cfg)
	if err != nil {
		diskdb.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = bc.Close()
		_ = diskdb.Close()
	})

	block := buildTransferBlock(t, 1, 3000, genesisHash, testInsertAddr(1), 5_000_000)
	if err := bc.InsertBlock(block); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}
	// Block 1 is unsolidified: bc.buffer holds StageTxLookup=1 while bc.db still
	// holds genesis (0). AdvanceTransactionLookupStage must recognize that inline
	// gossip already indexed block 1 and return a no-op without touching bc.db.
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("precondition bc.db StageTxLookup = %+v ok=%v err=%v, want 0", row, ok, err)
	}
	result, err := bc.AdvanceTransactionLookupStage(10)
	if err != nil {
		t.Fatalf("AdvanceTransactionLookupStage: %v", err)
	}
	if result.Advanced || result.Rebuilt != nil {
		t.Fatalf("unexpected rebuild for live-indexed unsolidified block: %+v", result)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("bc.db StageTxLookup mutated to %+v ok=%v err=%v, want untouched 0", row, ok, err)
	}
}

func TestTransactionLookupStageConcurrentForwardAdvanceWrapsSentinelAndFormatsHex(t *testing.T) {
	diskdb, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	cfg := cloneMainnetChainConfig()
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		diskdb.Close()
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(rawdb.WrapKeyValueStore(diskdb)), cfg)
	if err != nil {
		diskdb.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = bc.Close()
		_ = diskdb.Close()
	})

	b1 := buildTransferBlock(t, 1, 3000, genesisHash, testInsertAddr(1), 5_000_000)
	b2 := buildTransferBlock(t, 2, 6000, b1.Hash(), testInsertAddr(1), 6_000_000)
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{b1, b2}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	if err := bc.buffer.FlushUpTo(b2.Number(), diskdb); err != nil {
		t.Fatalf("flush blocks 1..2 to durable pebble: %v", err)
	}

	// Simulate bc.db's StageTxLookup canonically advancing from 0 -> 1 while the
	// unlocked ETL collector scans [1,2].
	advanced := false
	_, err = bc.AdvanceTransactionLookupStageInterruptible(2, func() bool {
		if !advanced {
			advanced = true
			if werr := rawdb.WriteStageProgressWithHash(bc.DB(), rawdb.StageTxLookup, b1.Number(), b1.Hash()); werr != nil {
				t.Errorf("concurrent write StageTxLookup(1): %v", werr)
			}
		}
		return false
	})
	if !errors.Is(err, ErrStageProgressChanged) {
		t.Fatalf("concurrent forward advance err = %v, want errors.Is(_, ErrStageProgressChanged)", err)
	}
	if !strings.Contains(err.Error(), b1.Hash().Hex()) {
		t.Fatalf("error %q did not contain 64-char hex hash %s", err.Error(), b1.Hash().Hex())
	}

	// Simulate bc.db's StageTxLookup canonically advancing all the way to toBlock (2)
	// while the unlocked ETL collector scans [2,2]: validate must succeed cleanly
	// without erroring or re-loading.
	advanced = false
	result, err := bc.AdvanceTransactionLookupStageInterruptible(1, func() bool {
		if !advanced {
			advanced = true
			if werr := rawdb.WriteStageProgressWithHash(bc.DB(), rawdb.StageTxLookup, b2.Number(), b2.Hash()); werr != nil {
				t.Errorf("concurrent write StageTxLookup(2): %v", werr)
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("concurrent advance to >= toBlock returned err = %v, want nil", err)
	}
	if result.Advanced {
		t.Fatalf("concurrent advance to >= toBlock reported Advanced=true, want false")
	}
}

func TestTransactionLookupStageNeverExceedsDurableFinishAcrossUnsolidifiedTail(t *testing.T) {
	diskdb, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	cfg := cloneMainnetChainConfig()
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		diskdb.Close()
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(rawdb.WrapKeyValueStore(diskdb)), cfg)
	if err != nil {
		diskdb.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = bc.Close()
		_ = diskdb.Close()
	})

	b1 := buildTransferBlock(t, 1, 3000, genesisHash, testInsertAddr(1), 5_000_000)
	b2 := buildTransferBlock(t, 2, 6000, b1.Hash(), testInsertAddr(1), 6_000_000)
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{b1, b2}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	// Flush only block 1 (simulating solidified=1, unsolidified head=2 in bc.buffer).
	if err := bc.buffer.FlushUpTo(b1.Number(), diskdb); err != nil {
		t.Fatalf("FlushUpTo(1): %v", err)
	}

	// AdvanceTransactionLookupStage must index ONLY through durable Finish (1),
	// leaving unsolidified block 2 in pendingTxIndex and preserving durable
	// CheckStageProgressOrder (StageTxLookup <= StageFinish).
	res, err := bc.AdvanceTransactionLookupStage(10)
	if err != nil {
		t.Fatalf("AdvanceTransactionLookupStage: %v", err)
	}
	if !res.Advanced {
		t.Fatalf("expected block 1 to advance, got %+v", res)
	}
	row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup)
	if err != nil || !ok || row.BlockNum != 1 || row.BlockHash != b1.Hash() {
		t.Fatalf("durable StageTxLookup = %+v ok=%v err=%v, want block 1", row, ok, err)
	}
	if !bc.HasTransaction(b2.Transactions()[0].Hash()) {
		t.Fatalf("unsolidified block 2 tx missing from pendingTxIndex after pruning through block 1")
	}
	// Verify TronBackend.StorageAlerts reports ok with 0 stage-order issues!
	backend := NewTronBackend(bc, nil)
	alerts, err := backend.StorageAlerts()
	if err != nil {
		t.Fatalf("StorageAlerts: %v", err)
	}
	if alerts.StageStatus != "ok" || alerts.StageIssues != 0 {
		t.Fatalf("StorageAlerts stageStatus=%q issues=%d details=%+v, want ok/0", alerts.StageStatus, alerts.StageIssues, alerts.Issues)
	}

	// Verify EnsureTransactionLookupStage also clamps a residual durable
	// StageTxLookup ahead of durable StageFinish (e.g. from a pre-fix binary).
	if err := rawdb.WriteStageProgressWithHash(bc.DB(), rawdb.StageTxLookup, b2.Number(), b2.Hash()); err != nil {
		t.Fatalf("seed ahead StageTxLookup: %v", err)
	}
	if err := bc.EnsureTransactionLookupStage(); err != nil {
		t.Fatalf("EnsureTransactionLookupStage clamp: %v", err)
	}
	row, ok, err = rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup)
	if err != nil || !ok || row.BlockNum != 1 || row.BlockHash != b1.Hash() {
		t.Fatalf("clamped StageTxLookup = %+v ok=%v err=%v, want block 1", row, ok, err)
	}
}

func TestBlockChainCloseJoinsActiveTransactionLookupStage(t *testing.T) {
	diskdb, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer diskdb.Close()
	cfg := cloneMainnetChainConfig()
	genesis := &params.Genesis{
		Config: cfg,
		Accounts: []params.GenesisAccount{{
			Address: testInsertAddr(1),
			Balance: 99_000_000_000_000_000,
		}},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(rawdb.WrapKeyValueStore(diskdb)), cfg)
	if err != nil {
		t.Fatal(err)
	}

	b1 := buildTransferBlock(t, 1, 3000, genesisHash, testInsertAddr(1), 5_000_000)
	b2 := buildTransferBlock(t, 2, 6000, b1.Hash(), testInsertAddr(1), 6_000_000)
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{b1, b2}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	if err := bc.buffer.FlushUpTo(b2.Number(), diskdb); err != nil {
		t.Fatalf("FlushUpTo(2): %v", err)
	}

	inCollect := make(chan struct{})
	releaseCollect := make(chan struct{})
	stageDone := make(chan error, 1)
	go func() {
		signaled := false
		_, stageErr := bc.AdvanceTransactionLookupStageInterruptible(2, func() bool {
			if !signaled {
				signaled = true
				close(inCollect)
				<-releaseCollect
			}
			return false
		})
		stageDone <- stageErr
	}()

	// Wait until AdvanceTransactionLookupStageInterruptible is inside its
	// unlocked MVCC snapshot collection pass (chainmu released,
	// transactionLookupStageMu still held).
	<-inCollect

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- bc.Close()
	}()

	// Close must block waiting on transactionLookupStageMu rather than
	// returning while the MVCC snapshot collector still owns an open snapshot.
	select {
	case err := <-closeDone:
		t.Fatalf("bc.Close() returned prematurely while tx-lookup snapshot pass was active: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseCollect)

	if err := <-stageDone; err != nil {
		t.Fatalf("AdvanceTransactionLookupStageInterruptible: %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("bc.Close(): %v", err)
	}
}
