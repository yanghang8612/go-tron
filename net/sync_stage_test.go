package net

import (
	"errors"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func assertSyncPipelineProgress(t *testing.T, db ethdb.KeyValueReader, block *types.Block) {
	t.Helper()
	for _, stage := range syncdl.SyncPipelineProgressStages() {
		row, ok, err := rawdb.ReadStageProgressRow(db, stage)
		if err != nil || !ok || row.BlockNum != block.Number() || !row.HasBlockHash || row.BlockHash != block.Hash() {
			t.Fatalf("%s progress = %+v ok=%v err=%v, want block %d hash %x", stage, row, ok, err, block.Number(), block.Hash())
		}
	}
}

func newWitnessStageTestChain(t *testing.T) (*core.BlockChain, []tcommon.Address) {
	t.Helper()
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	cfg := *params.MainnetChainConfig
	cfg.HistoryEnabled = true
	wits := []tcommon.Address{
		{0x41, 0x11},
		{0x41, 0x22},
		{0x41, 0x33},
	}
	genesis := &params.Genesis{
		Config:    &cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: wits[0], Balance: 10_000_000},
			{Address: wits[1], Balance: 10_000_000},
			{Address: wits[2], Balance: 10_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: wits[0], VoteCount: 100},
			{Address: wits[1], VoteCount: 100},
			{Address: wits[2], VoteCount: 100},
		},
		DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
	}
	if _, _, err := core.SetupGenesisBlock(db, genesis); err != nil {
		db.Close()
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := core.NewBlockChain(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg)
	if err != nil {
		db.Close()
		t.Fatalf("NewBlockChain: %v", err)
	}
	t.Cleanup(func() {
		if err := bc.Close(); err != nil {
			t.Errorf("close blockchain: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Errorf("close pebble: %v", err)
		}
	})
	return bc, wits
}

func buildWitnessBlock(t *testing.T, number uint64, parent tcommon.Hash, witness, from, to tcommon.Address) *types.Block {
	t.Helper()
	ts := int64(number) * 3000
	tc := &contractpb.TransferContract{
		OwnerAddress: from.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       100,
	}
	param, err := anypb.New(tc)
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	txPB := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: param,
			}},
			RefBlockBytes: []byte{0, 0},
			Expiration:    ts + 60_000,
		},
	}
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         int64(number),
				Timestamp:      ts,
				ParentHash:     parent.Bytes(),
				WitnessAddress: witness.Bytes(),
			},
			WitnessSignature: make([]byte, 65),
		},
		Transactions: []*corepb.Transaction{txPB},
	})
}

func TestSyncServiceFinishSyncSkipsCompleteHookWhenPaused(t *testing.T) {
	bc, wits := newWitnessStageTestChain(t)
	b1 := buildWitnessBlock(t, 1, bc.CurrentBlock().Hash(), wits[0], wits[0], wits[1])
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{b1}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook(1): %v", err)
	}
	b2 := buildWitnessBlock(t, 2, b1.Hash(), wits[1], wits[0], wits[1])
	if err := bc.InsertBlock(b2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	b3 := buildWitnessBlock(t, 3, b2.Hash(), wits[2], wits[0], wits[1])
	if err := bc.InsertBlock(b3); err != nil {
		t.Fatalf("InsertBlock(3): %v", err)
	}
	bc.WaitForFlushSettled()

	ss := NewSyncService(bc, nil)
	completeFired := false
	ss.AddSyncCompleteHook(func() { completeFired = true })
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	ss.stats.RecordSpeed(time.Now(), 3, time.Millisecond)
	ss.pause.Enter(3, errors.New("paused mid-finish"))
	ss.finishSyncInternal(false)

	if completeFired {
		t.Fatal("finishSyncInternal fired sync-complete hook while paused")
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 1 || row.BlockHash != b1.Hash() {
		t.Fatalf("paused finishSyncInternal advanced StageStateHistoryIndex: row=%+v ok=%v err=%v", row, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("paused finishSyncInternal advanced StageTxLookup: row=%+v ok=%v err=%v", row, ok, err)
	}
}

func TestSyncServiceBulkSyncRetiresDerivedStageLoops(t *testing.T) {
	bc, wits := newWitnessStageTestChain(t)
	b1 := buildWitnessBlock(t, 1, bc.CurrentBlock().Hash(), wits[0], wits[0], wits[1])
	b2 := buildWitnessBlock(t, 2, b1.Hash(), wits[1], wits[0], wits[1])
	b3 := buildWitnessBlock(t, 3, b2.Hash(), wits[2], wits[0], wits[1])
	for _, blk := range []*types.Block{b1, b2, b3} {
		if err := rawdb.WriteSyncStagedBlock(bc.DB(), blk); err != nil {
			t.Fatalf("WriteSyncStagedBlock(%d): %v", blk.Number(), err)
		}
	}

	ss := NewSyncService(bc, nil)
	completeFired := make(chan struct{}, 1)
	ss.AddSyncCompleteHook(func() {
		select {
		case completeFired <- struct{}{}:
		default:
		}
	})
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	ss.Start()
	defer ss.Stop()

	ss.drainBufferedBlocks()
	ss.waitForDrain()
	bc.WaitForFlushSettled()

	if got := bc.CurrentBlock().Number(); got != 3 {
		t.Fatalf("head after bulk sync drain = %d, want 3", got)
	}
	assertSyncPipelineProgress(t, bc.DB(), b3)

	// Explicitly finish the session and verify sync-complete hook fires while
	// retired derived stages (StageStateHistoryIndex, StageTxLookup) remain
	// untouched by SyncService.
	ss.finishSyncInternal(false)
	select {
	case <-completeFired:
	case <-time.After(time.Second):
		t.Fatal("finishSyncInternal did not fire sync-complete hook when unpaused")
	}

	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 1 || row.BlockHash != b1.Hash() {
		t.Fatalf("SyncService unexpectedly ran retired StageStateHistoryIndex: row=%+v ok=%v err=%v", row, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 1 || row.BlockHash != b1.Hash() {
		t.Fatalf("SyncService unexpectedly ran retired StageTxLookup: row=%+v ok=%v err=%v", row, ok, err)
	}
}
