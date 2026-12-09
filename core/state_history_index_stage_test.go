package core

import (
	"errors"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
)

func TestBlockChainSyncInsertDefersStateHistoryIndexUntilSolidifiedStage(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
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
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	bc.SetStateHistoryIndexETLOptions(etl.Options{TempDir: t.TempDir(), BufferLimit: 1, BatchSize: 1})

	block := buildTransferBlock(t, 1, 3000, genesisHash, testInsertAddr(1), 5_000_000)
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{block}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook: %v", err)
	}
	var changes uint64
	if err := rawdb.IterateStateDomainChanges(bc.buffer, block.Number(), func(*rawdb.StateDomainChange) (bool, error) {
		changes++
		return true, nil
	}); err != nil || changes == 0 {
		t.Fatalf("authoritative changes after sync insert = %d err=%v, want non-zero", changes, err)
	}
	var indexed []uint64
	if err := rawdb.IterateStateAccountLatestChangeBlocks(bc.buffer, testInsertAddr(1), func(blockNum uint64) (bool, error) {
		indexed = append(indexed, blockNum)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(indexed) != 0 {
		t.Fatalf("inverse index before stage = %v, want empty", indexed)
	}

	// Archive reads must remain complete while the solidified tail has only
	// authoritative changesets and no inverse row.
	reader := state.NewPersistentHistoryReader(bc.buffer, nil, block.Number())
	if err := reader.SetHotHistoryBlockRange(0, block.Number()); err != nil {
		t.Fatal(err)
	}
	pre, err := reader.AccountAt(testInsertAddr(1), 0)
	if err != nil {
		t.Fatalf("AccountAt before history index stage: %v", err)
	}
	if pre == nil || pre.Balance() != 99_000_000_000_000_000 {
		if pre == nil {
			t.Fatal("AccountAt before stage = nil, want genesis sender")
		}
		t.Fatalf("AccountAt before stage balance = %d, want genesis sender balance", pre.Balance())
	}
	block2 := buildTransferBlock(t, 2, 6000, block.Hash(), testInsertAddr(1), 1)
	if err := bc.InsertBlock(block2); err != nil {
		t.Fatalf("ordinary InsertBlock after deferred gap: %v", err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.buffer, rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 || row.BlockHash != genesisHash {
		t.Fatalf("ordinary inline import jumped deferred history-index gap: row=%+v ok=%v err=%v", row, ok, err)
	}
	if result, err := bc.AdvanceStateHistoryIndexStage(1); err != nil || result.Advanced {
		t.Fatalf("history index advanced past unsolidified boundary: result=%+v err=%v", result, err)
	}
	dynProps := bc.cachedDynProps()
	dynProps.SetLatestSolidifiedBlockNum(int64(block.Number()))
	bc.storeDynPropsCache(dynProps)
	// Async-commit flush-lag guard: even after LatestSolidifiedBlockNum advances
	// in memory to block 1, durable bc.db StageFinish is still 0 until FlushUpTo
	// lands; StageStateHistoryIndex must NOT jump ahead of durable StageFinish.
	if result, err := bc.AdvanceStateHistoryIndexStage(1); err != nil || result.Advanced {
		t.Fatalf("history index advanced ahead of durable StageFinish=0: result=%+v err=%v", result, err)
	}
	if err := bc.buffer.FlushUpTo(block.Number(), diskdb); err != nil {
		t.Fatalf("flush block 1 to durable db: %v", err)
	}
	if result, err := bc.AdvanceStateHistoryIndexStageBatchedInterruptible(2, 10, nil); err != nil || result.Advanced {
		t.Fatalf("history index ignored minimum batch: result=%+v err=%v", result, err)
	}

	if result, err := bc.AdvanceStateHistoryIndexStageInterruptible(1, func() bool { return true }); !errors.Is(err, rawdb.ErrStateHistoryIndexRebuildInterrupted) || result.Advanced {
		t.Fatalf("interrupted history index result=%+v err=%v", result, err)
	}
	result, err := bc.AdvanceStateHistoryIndexStage(1)
	if err != nil {
		t.Fatalf("AdvanceStateHistoryIndexStage: %v", err)
	}
	if !result.Advanced || result.Rebuilt == nil || result.Rebuilt.BlocksScanned != 1 || result.Rebuilt.ChangesScanned != changes {
		t.Fatalf("history index result = %+v, want one block/%d changes", result, changes)
	}
	if result.Rebuilt.ETL.SpilledRuns == 0 || result.Rebuilt.ETL.BatchWrites == 0 {
		t.Fatalf("history index ETL stats = %+v, want spill and batch writes", result.Rebuilt.ETL)
	}
	indexed = nil
	if err := rawdb.IterateStateAccountLatestChangeBlocks(bc.buffer, testInsertAddr(1), func(blockNum uint64) (bool, error) {
		indexed = append(indexed, blockNum)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(indexed) != 2 || indexed[0] != block.Number() || indexed[1] != block2.Number() {
		t.Fatalf("inverse index after stage = %v, want [%d %d]", indexed, block.Number(), block2.Number())
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != block.Number() || !row.HasBlockHash || row.BlockHash != block.Hash() {
		t.Fatalf("StateHistoryIndex progress = %+v ok=%v err=%v", row, ok, err)
	}
	stages := make(map[rawdb.StageID]rawdb.StageProgress)
	if err := rawdb.IterateStageProgress(bc.DB(), func(row rawdb.StageProgress) (bool, error) {
		stages[row.Stage] = row
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStageProgress: %v", err)
	}
	if issues := rawdb.CheckStageProgressOrder(stages); len(issues) != 0 {
		t.Fatalf("durable stage order issues after StateHistoryIndex advance: %+v", issues)
	}
}

func TestStateHistoryIndexStage_RebuildsPebbleSnapshotWithoutChainLock(t *testing.T) {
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
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{block}, nil); err != nil {
		t.Fatalf("insert sync block: %v", err)
	}
	dynProps := bc.cachedDynProps()
	dynProps.SetLatestSolidifiedBlockNum(int64(block.Number()))
	bc.storeDynPropsCache(dynProps)
	if err := bc.buffer.FlushUpTo(block.Number(), diskdb); err != nil {
		t.Fatalf("flush block 1 to durable pebble: %v", err)
	}

	checkedUnlocked := false
	result, err := bc.AdvanceStateHistoryIndexStageInterruptible(1, func() bool {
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
		t.Fatalf("advance state history index: %v", err)
	}
	if !checkedUnlocked {
		t.Fatal("Pebble history-index ETL held chainmu while scanning")
	}
	if !result.Advanced || result.Rebuilt == nil || result.Rebuilt.BlocksScanned != 1 {
		t.Fatalf("history index result = %+v, want one advanced block", result)
	}
	row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex)
	if err != nil || !ok || row.BlockNum != block.Number() || row.BlockHash != block.Hash() {
		t.Fatalf("history index progress = %+v ok=%v err=%v", row, ok, err)
	}
}
