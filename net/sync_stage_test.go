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
	// Ensure durable StageFinish has settled through solidified block 1 so
	// StageTxLookup has a genuinely advanceable backlog (L10).
	bc.WaitForFlushSettled()
	if finishRow, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageFinish); err != nil || !ok || finishRow.BlockNum == 0 {
		t.Fatalf("expected settled durable StageFinish > 0, got row=%+v ok=%v err=%v", finishRow, ok, err)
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
	// Ensure durable StageFinish has settled through solidified block 1 so
	// StageTxLookup has a genuinely advanceable backlog (L10).
	bc.WaitForFlushSettled()
	if finishRow, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageFinish); err != nil || !ok || finishRow.BlockNum == 0 {
		t.Fatalf("expected settled durable StageFinish > 0, got row=%+v ok=%v err=%v", finishRow, ok, err)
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
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("paused sync unexpectedly advanced StageTxLookup: row=%+v ok=%v err=%v", row, ok, err)
	}
	// Direct bulk derived-stage wake and finishSyncInternal must also respect pause (M3).
	ss.scheduleDerivedSyncStages()
	ss.derivedWG.Wait()
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("bulk derived wake advanced StageTxLookup while paused: row=%+v ok=%v err=%v", row, ok, err)
	}
}

func TestSyncServiceNearTipFiniteHistoryClassification(t *testing.T) {
	makeChain := func(mode string, window uint64) *SyncService {
		t.Helper()
		db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		cfg := *params.MainnetChainConfig
		cfg.HistoryEnabled = true
		cfg.HistoryMode = mode
		cfg.HistoryPruneWindow = window
		genesis := &params.Genesis{
			Config:            &cfg,
			DynamicProperties: map[string]int64{"next_maintenance_time": 1<<62 - 1},
		}
		if _, _, err := core.SetupGenesisBlock(db, genesis); err != nil {
			t.Fatal(err)
		}
		bc, err := core.NewBlockChain(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { bc.Close() })
		ss := NewSyncService(bc, nil)
		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ss.mu.Unlock()
		return ss
	}

	// Cold modes (snap, archive) must NEVER enter near-tip finite-history acceleration (M2).
	for _, mode := range []string{params.HistoryModeSnap, params.HistoryModeArchive} {
		ss := makeChain(mode, 256)
		ss.targetHeadNum.Store(100_000)
		if ss.shouldFastForwardExpiredStateHistoryIndex() || ss.isNearTipFiniteHistorySync() {
			t.Fatalf("mode %s deep sync: ff=%v nearTip=%v, want false/false", mode, ss.shouldFastForwardExpiredStateHistoryIndex(), ss.isNearTipFiniteHistorySync())
		}
		ss.targetHeadNum.Store(100)
		if ss.shouldFastForwardExpiredStateHistoryIndex() || ss.isNearTipFiniteHistorySync() {
			t.Fatalf("mode %s near tip: ff=%v nearTip=%v, want false/false", mode, ss.shouldFastForwardExpiredStateHistoryIndex(), ss.isNearTipFiniteHistorySync())
		}
	}

	// Finite mode (minimal): deep sync fast-forwards (not near-tip); near-tip switches cleanly.
	ssMin := makeChain(params.HistoryModeMinimal, 1024)
	ssMin.targetHeadNum.Store(100_000)
	if !ssMin.shouldFastForwardExpiredStateHistoryIndex() || ssMin.isNearTipFiniteHistorySync() {
		t.Fatalf("minimal deep sync: ff=%v nearTip=%v, want true/false", ssMin.shouldFastForwardExpiredStateHistoryIndex(), ssMin.isNearTipFiniteHistorySync())
	}
	ssMin.targetHeadNum.Store(1024 + stateHistoryIndexExpiredFastForwardMargin)
	if ssMin.shouldFastForwardExpiredStateHistoryIndex() || !ssMin.isNearTipFiniteHistorySync() {
		t.Fatalf("minimal near tip: ff=%v nearTip=%v, want false/true", ssMin.shouldFastForwardExpiredStateHistoryIndex(), ssMin.isNearTipFiniteHistorySync())
	}
}

func TestSyncServiceInFlightInterruptionAndFinishSyncPauseGuard(t *testing.T) {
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
	// Ensure durable StageFinish has settled through solidified block 1 so
	// StageTxLookup has a genuinely advanceable backlog (L10).
	bc.WaitForFlushSettled()
	if finishRow, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageFinish); err != nil || !ok || finishRow.BlockNum == 0 {
		t.Fatalf("expected settled durable StageFinish > 0, got row=%+v ok=%v err=%v", finishRow, ok, err)
	}

	// 1. Interruptible fast-forward must abort before publishing when interrupted.
	if res, err := bc.AdvanceStateHistoryIndexStageExpiredOnlyInterruptible(1, func() bool { return true }); !errors.Is(err, rawdb.ErrStateHistoryIndexRebuildInterrupted) || res.Advanced {
		t.Fatalf("interrupted expired fast-forward: res=%+v err=%v", res, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("interrupted fast-forward advanced StageStateHistoryIndex: row=%+v ok=%v err=%v", row, ok, err)
	}

	// 2. finishSyncInternal must skip derived drains AND completion hooks when paused (M7).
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
		t.Fatal("finishSyncInternal fired sync-complete hook while paused (M7)")
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("paused finishSyncInternal advanced StageStateHistoryIndex: row=%+v ok=%v err=%v", row, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("paused finishSyncInternal advanced StageTxLookup: row=%+v ok=%v err=%v", row, ok, err)
	}

	// 3. M7-R4: Pre-enqueue reset must reject bulk wake originating from staleGen
	// BEFORE updating pending state or spawning the production worker (0 passes).
	ss2 := NewSyncService(bc, nil)
	preEnqueuePasses := 0
	ss2.onDerivedWorkerPass = func() { preEnqueuePasses++ }
	ss2.mu.Lock()
	ss2.initSessionLocked(time.Now())
	staleGen := ss2.sessionGen
	ss2.bumpSessionGenLocked()
	ss2.mu.Unlock()
	ss2.scheduleDerivedSyncStagesForSession(staleGen)
	ss2.derivedWG.Wait()
	if preEnqueuePasses != 0 {
		t.Fatalf("pre-enqueue stale bulk wake spawned %d worker passes, want 0", preEnqueuePasses)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("pre-enqueue stale bulk wake advanced StageStateHistoryIndex: row=%+v ok=%v err=%v", row, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("pre-enqueue stale bulk wake advanced StageTxLookup: row=%+v ok=%v err=%v", row, ok, err)
	}

	// 4. L10 / M7-R3: Exercise the REAL production derived worker goroutine
	// dequeuing a pending bulk wake whose session reset while the worker was busy.
	ss3 := NewSyncService(bc, nil)
	ss3.mu.Lock()
	ss3.initSessionLocked(time.Now())
	origGen := ss3.sessionGen
	ss3.mu.Unlock()
	passEntered := make(chan struct{})
	passRelease := make(chan struct{})
	passCount := 0
	ss3.onDerivedWorkerPass = func() {
		passCount++
		if passCount == 1 {
			close(passEntered)
			<-passRelease
		}
	}
	// Start the real worker with a steady wake (no-op while syncing=true), pause
	// inside pass 1, enqueue a bulk wake for origGen, reset sessionGen, and release.
	ss3.scheduleSteadyDerivedSyncStages()
	<-passEntered
	ss3.scheduleDerivedSyncStagesForSession(origGen)
	ss3.mu.Lock()
	ss3.bumpSessionGenLocked()
	liveGen := ss3.sessionGen
	ss3.mu.Unlock()
	close(passRelease)
	ss3.derivedWG.Wait()
	if passCount != 2 {
		t.Fatalf("expected real worker to execute pass 1 and dequeue pass 2, got %d passes", passCount)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageStateHistoryIndex); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("real worker advanced StageStateHistoryIndex from stale pending wake: row=%+v ok=%v err=%v", row, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum != 0 {
		t.Fatalf("real worker advanced StageTxLookup from stale pending wake: row=%+v ok=%v err=%v", row, ok, err)
	}

	// Positive control (L10): scheduling under the live generation MUST advance
	// StageTxLookup across the settled durable Finish backlog.
	ss3.onDerivedWorkerPass = nil
	ss3.scheduleDerivedSyncStagesForSession(liveGen)
	ss3.derivedWG.Wait()
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageTxLookup); err != nil || !ok || row.BlockNum == 0 {
		t.Fatalf("positive control under liveGen failed to advance StageTxLookup: row=%+v ok=%v err=%v", row, ok, err)
	}
}
