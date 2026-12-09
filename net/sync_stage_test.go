package net

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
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

func newSteadyDerivedStageTestChain(t *testing.T) (*core.BlockChain, []tcommon.Address) {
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

func waitForStageProgressBlock(t *testing.T, db ethdb.KeyValueReader, stage rawdb.StageID, want uint64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		row, ok, err := rawdb.ReadStageProgressRow(db, stage)
		if err == nil && ok && row.BlockNum >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	row, ok, err := rawdb.ReadStageProgressRow(db, stage)
	t.Fatalf("%s did not reach %d within %v: row=%+v ok=%v err=%v", stage, want, timeout, row, ok, err)
}

func waitForStateHistoryIndexBlock(t *testing.T, db ethdb.KeyValueReader, want uint64, timeout time.Duration) {
	t.Helper()
	waitForStageProgressBlock(t, db, rawdb.StageStateHistoryIndex, want, timeout)
}

func TestSyncServiceSteadyDerivedStagesCatchUpStateHistoryIndexInLiveGossip(t *testing.T) {
	bc, wits := newSteadyDerivedStageTestChain(t)

	// Step 1: Bulk-sync block 1 with 3 witnesses; solidified stays 0, leaving
	// StageStateHistoryIndex at 0 when transitioning back to live gossip.
	b1 := buildWitnessBlock(t, 1, bc.CurrentBlock().Hash(), wits[0], wits[0], wits[1])
	if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{b1}, nil); err != nil {
		t.Fatalf("InsertSyncBlocksWithStageHook(1): %v", err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("StageStateHistoryIndex after sync block 1 = %+v ok=%v err=%v, want 0", row, ok, err)
	}

	// Step 2: Live gossip imports blocks 2 & 3 (solidified moves 0 -> 1).
	// Ordinary inline import refuses to jump over the deferred gap at block 1.
	b2 := buildWitnessBlock(t, 2, b1.Hash(), wits[1], wits[0], wits[1])
	if err := bc.InsertBlock(b2); err != nil {
		t.Fatalf("InsertBlock(2): %v", err)
	}
	b3 := buildWitnessBlock(t, 3, b2.Hash(), wits[2], wits[0], wits[1])
	if err := bc.InsertBlock(b3); err != nil {
		t.Fatalf("InsertBlock(3): %v", err)
	}
	if got := bc.DynProps().LatestSolidifiedBlockNum(); got != 1 {
		t.Fatalf("solidified after 3 distinct witnesses = %d, want 1", got)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("inline live gossip jumped deferred gap: row=%+v ok=%v err=%v", row, ok, err)
	}

	// Step 3: Start SyncService in idle/live-gossip mode; steady-state derived
	// worker must catch StageStateHistoryIndex up to solidified (block 1).
	ss := NewSyncService(bc, nil)
	ss.derivedStageInterval = 15 * time.Millisecond
	ss.Start()
	defer ss.Stop()

	waitForStateHistoryIndexBlock(t, bc.DB(), 1, 5*time.Second)
	waitForStageProgressBlock(t, bc.DB(), rawdb.StageTxLookup, 1, 5*time.Second)

	// Step 4: Continue live gossip without any sync session (blocks 4 & 5 push
	// solidified to 3). Steady-state ticker must keep advancing StageStateHistoryIndex
	// through solidified live-gossip blocks so the unindexed hot tail stays bounded.
	b4 := buildWitnessBlock(t, 4, b3.Hash(), wits[0], wits[0], wits[1])
	if err := bc.InsertBlock(b4); err != nil {
		t.Fatalf("InsertBlock(4): %v", err)
	}
	b5 := buildWitnessBlock(t, 5, b4.Hash(), wits[1], wits[0], wits[1])
	if err := bc.InsertBlock(b5); err != nil {
		t.Fatalf("InsertBlock(5): %v", err)
	}
	if got := bc.DynProps().LatestSolidifiedBlockNum(); got != 3 {
		t.Fatalf("solidified after block 5 = %d, want 3", got)
	}

	waitForStateHistoryIndexBlock(t, bc.DB(), 3, 5*time.Second)
	waitForStageProgressBlock(t, bc.DB(), rawdb.StageTxLookup, 3, 5*time.Second)
	bc.WaitForFlushSettled()
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 3 || !row.HasBlockHash || row.BlockHash != b3.Hash() {
		t.Fatalf("StageTxLookup after solidify 3 = %+v ok=%v err=%v, want block 3 hash-bound", row, ok, err)
	}

	// Verify every state change across bulk-synced block 1 and repacked
	// live-gossip blocks 2..3 is indexed in strictly increasing, duplicate-free
	// block order via IterateStateDomainChangeBlocksByKeyRange.
	type changeKey struct {
		flat       rawdb.StateFlatDomain
		owner      tcommon.Address
		generation uint64
		domain     kvdomains.KVDomain
		key        string
	}
	wantBlocks := make(map[changeKey][]uint64)
	for num := uint64(1); num <= 3; num++ {
		seenInBlock := make(map[changeKey]bool)
		if err := rawdb.IterateStateDomainChanges(bc.DB(), num, func(change *rawdb.StateDomainChange) (bool, error) {
			ck := changeKey{
				flat:       change.FlatDomain,
				owner:      change.Owner,
				generation: change.Generation,
				domain:     change.Domain,
				key:        string(change.Key),
			}
			if !seenInBlock[ck] {
				seenInBlock[ck] = true
				wantBlocks[ck] = append(wantBlocks[ck], num)
			}
			return true, nil
		}); err != nil {
			t.Fatalf("IterateStateDomainChanges(%d): %v", num, err)
		}
		if len(seenInBlock) == 0 {
			t.Fatalf("expected non-zero state changes in block %d", num)
		}
	}
	for ck, want := range wantBlocks {
		var got []uint64
		if err := rawdb.IterateStateDomainChangeBlocksByKeyRange(
			bc.DB(), 1, 3,
			ck.flat, ck.owner, ck.generation, ck.domain, []byte(ck.key),
			func(blockNum uint64) (bool, error) {
				got = append(got, blockNum)
				return true, nil
			},
		); err != nil {
			t.Fatalf("IterateStateDomainChangeBlocksByKeyRange(%+v): %v", ck, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("indexed blocks for %+v = %v, want %v", ck, got, want)
		}
	}
}

func TestSyncServiceSteadyDerivedStagesSkipWhenPaused(t *testing.T) {
	bc, wits := newSteadyDerivedStageTestChain(t)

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

	ss := NewSyncService(bc, nil)
	ss.derivedStageInterval = 15 * time.Millisecond
	ss.pauseSync(nil, 3, errors.New("test pause"))
	ss.Start()
	defer ss.Stop()

	time.Sleep(80 * time.Millisecond)
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("paused sync unexpectedly advanced StageStateHistoryIndex: row=%+v ok=%v err=%v", row, ok, err)
	}
}
