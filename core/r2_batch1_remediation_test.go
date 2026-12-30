package core

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestR2Batch1RestartLookup(t *testing.T) {
	db, bc, gen, blocks := setupTestRewindChain(t, true, 4)
	defer db.Close()
	if err := bc.Close(); err != nil {
		t.Fatal(err)
	}
	h := blocks[3].Transactions()[0].Hash()
	if err := rawdb.DeleteTransactionIndex(db, h[:]); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.DeleteStageProgress(db, rawdb.StageTxLookup); err != nil {
		t.Fatal(err)
	}
	restarted, err := NewBlockChainWithConfig(db, state.NewDatabase(db), gen.Config, BlockChainConfig{DisableUnfrozenTxIndex: true})
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if ok, err := restarted.HasTransactionTxStrict(blocks[3].Transactions()[0]); err != nil || !ok {
		t.Fatalf("lost duplicate: %v %v", ok, err)
	}
	if n, ok, err := rawdb.ReadTransactionIndexStrict(restarted.chaindb, h[:]); err != nil || !ok || n != 3 {
		t.Fatalf("missing hot row %d %v %v", n, ok, err)
	}
	if n, ok, err := rawdb.ReadVerifiedStageProgressBlock(db, rawdb.StageTxLookup); err != nil || !ok || n != 4 {
		t.Fatalf("lookup watermark %d %v %v", n, ok, err)
	}
}

func TestR2Batch1UnwindRecovery(t *testing.T) {
	db, bc, gen, blocks := setupTestRewindChain(t, true, 5)
	defer db.Close()
	stages := []rawdb.StageID{rawdb.StageSnapshotLatestBuild, rawdb.StageSnapshotEventLogBuild, rawdb.StageSnapshotPrune, rawdb.StageSnapshotSectionBloomPrune, rawdb.StageSnapshotBalanceTracePrune, rawdb.StageSnapshotChainLookupPrune}
	for _, stage := range stages {
		if err := rawdb.WriteStageProgressWithHash(db, stage, 5, blocks[5].Hash()); err != nil {
			t.Fatal(err)
		}
	}
	h := blocks[3].Transactions()[0].Hash()
	if err := rawdb.WriteTransactionIndex(db, h[:], 3); err != nil {
		t.Fatal(err)
	}
	pbftRaw, err := proto.Marshal(&corepb.PBFTMessage_Raw{
		DataType: corepb.PBFTMessage_BLOCK,
		ViewN:    2,
		Data:     blocks[2].Hash().Bytes(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBlockSignData(db, 2, &corepb.PBFTCommitResult{Data: pbftRaw}); err != nil {
		t.Fatal(err)
	}
	rawdb.WriteLatestPbftBlockNum(db, 4)
	if err := rawdb.WriteStateHistoryIndexSkippedThrough(db, 5); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("interrupt post-cut cleanup")
	bc.unwindCleanupTestHook = func() error { return injected }
	if err := bc.RestartSyncFromHeight(2, gen, nil, nil); !errors.Is(err, injected) {
		t.Fatalf("rewind: %v", err)
	}
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(db); err != nil || !pending {
		t.Fatalf("lost marker: %v", err)
	}
	_ = bc.Close()
	restored, err := NewBlockChain(db, state.NewDatabase(db), gen.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(db); err != nil || pending {
		t.Fatalf("pending: %v", err)
	}
	if n, ok, err := rawdb.ReadStateHistoryIndexSkippedThrough(db); err != nil || ok && n > 2 {
		t.Fatalf("index skip survived cut: %d %v", n, err)
	}
	if restored.CurrentBlock().Hash() != blocks[2].Hash() {
		t.Fatal("wrong cut")
	}
	if err := ResumeUnwindCleanup(db, BlockChainConfig{}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if rawdb.ReadLatestPbftBlockNum(db) != 2 {
		t.Fatal("incorrect PBFT cut")
	}
	for _, stage := range stages {
		if n, ok, err := rawdb.ReadVerifiedStageProgressBlock(db, stage); err != nil || !ok || n > 2 {
			t.Fatalf("stage %v=%d %v %v", stage, n, ok, err)
		}
	}
	if _, ok, err := rawdb.ReadTransactionIndexStrict(restored.chaindb, h[:]); err != nil || ok {
		t.Fatalf("orphan tx: %v %v", ok, err)
	}
}

func TestR2Batch1AncientBoundary(t *testing.T) {
	a := &stubRewindAncientWriter{v2Coverage: 9, tail: 4}
	if err := preflightRestartSyncAncientBounds(0, a, 8); err != nil {
		t.Fatal(err)
	}
	if err := preflightRestartSyncAncientBounds(0, a, 7); err == nil {
		t.Fatal("discarded immutable block")
	}
	if err := preflightRestartSyncAncientBounds(0, tailOnlyAncientReader{tail: 4}, 3); err == nil {
		t.Fatal("ignored read-only tail")
	}
}

func TestR2Batch1AsyncAbort(t *testing.T) {
	w := testInsertAddr(1)
	bc, db := newAsyncFlushChain(t, w)
	defer db.Close()
	defer bc.Close()
	bc.SetAsyncCommit(true)
	blocks := chainFrom(bc.CurrentBlock(), w, 6, 0)
	failed := errors.New("fail fold")
	SetCommitFoldHookForTest(func(n uint64) error {
		if n == 3 {
			return failed
		}
		return nil
	})
	defer SetCommitFoldHookForTest(nil)
	if err := bc.InsertBlocks(blocks); err == nil {
		t.Fatal("missed fold failure")
	}
	if bc.CurrentBlock().Number() != 2 || bc.khaosDB.Head().Hash() != blocks[1].Hash() {
		t.Fatal("head drift")
	}
	for _, b := range blocks[2:] {
		if bc.HasBlockInKhaosDB(b.Hash()) {
			t.Fatalf("discarded block %d remains", b.Number())
		}
	}
	if n := bc.durableSolidifiedFloor.Load(); n > 2 {
		t.Fatalf("failed promotion advanced floor to %d", n)
	}
	if head, ok, err := rawdb.ReadStateCommitmentHead(db); err != nil || !ok || head.BlockNum > 2 {
		t.Fatalf("premature durable cut: %v %v", head, err)
	}
}

func TestR2Batch1SessionExclusion(t *testing.T) {
	bc, db := newAsyncFlushChain(t, testInsertAddr(1))
	defer db.Close()
	defer bc.Close()
	s := bc.BeginInsertSession()
	defer s.Finish()
	ready := make(chan struct{})
	next := make(chan *InsertSession, 1)
	go func() { close(ready); next <- bc.BeginSyncInsertSession() }()
	<-ready
	select {
	case second := <-next:
		second.Finish()
		t.Fatal("sessions overlapped")
	case <-time.After(20 * time.Millisecond):
	}
	if err := s.Finish(); err != nil {
		t.Fatal(err)
	}
	other := <-next
	if err := other.Insert(chainFrom(bc.CurrentBlock(), testInsertAddr(1), 1, 0)); err != nil {
		other.Finish()
		t.Fatal(err)
	}
	injected := errors.New("failed background flush")
	bc.flushErr.Store(&injected)
	if err := other.Finish(); !errors.Is(err, injected) {
		t.Fatalf("lost session error: %v", err)
	}
}

func TestR2Batch1StrictAdmission(t *testing.T) {
	p, err := anypb.New(&contractpb.TransferContract{Amount: 1})
	if err != nil {
		t.Fatal(err)
	}
	base := &corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Parameter: p}}}, Ret: []*corepb.Transaction_Result{{}}}
	if err := checkAdmissionProto(types.NewTransactionFromPB(base)); err != nil {
		t.Fatal(err)
	}
	unknown := []byte{0xf8, 0x07, 0x01}
	for i := range 6 {
		pb := proto.Clone(base).(*corepb.Transaction)
		c := pb.RawData.Contract[0]
		if i == 5 {
			c.Parameter.Value = append(c.Parameter.Value, unknown...)
		} else {
			[]proto.Message{pb, pb.RawData, c, c.Parameter, pb.Ret[0]}[i].ProtoReflect().SetUnknown(unknown)
		}
		if err := checkAdmissionProto(types.NewTransactionFromPB(pb)); err == nil {
			t.Fatalf("unknown at level %d admitted", i)
		}
	}
	bc, db := newAsyncFlushChain(t, testInsertAddr(1))
	defer db.Close()
	defer bc.Close()
	tx := types.NewTransactionFromPB(base)
	idx := NewUnfrozenTxIndex(0)
	bc.pendingTxIndex.AddBlock(1, []*types.Transaction{tx})
	bc.unfrozenTxIndex.Store(nil)
	if _, err := bc.hasTransactionBefore(tx.Hash(), 2); err == nil {
		t.Fatal("pending index references missing body")
	}
	bc.unfrozenTxIndex.Store(idx)
	idx.AddBlock(1, []*types.Transaction{tx})
	if _, err := bc.hasUnfrozenTransactionBefore(tx.Hash(), 2); err == nil {
		t.Fatal("index points at missing block")
	}
}

func TestR2Batch1LargeOrdinal(t *testing.T) {
	idx := NewUnfrozenTxIndex(0)
	txs := make([]*types.Transaction, math.MaxUint16+2)
	tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 123}})
	txs[len(txs)-1] = tx
	idx.AddBlock(1, txs)
	hashes := make([]tcommon.Hash, len(txs))
	for i := range hashes {
		hashes[i][1] = byte(i >> 8)
		hashes[i][2] = byte(i)
	}
	hashes[len(hashes)-1] = tx.Hash()
	idx.AddBlockHashes(2, hashes)
	for _, n := range []uint64{1, 2} {
		c, ok := idx.HasCandidateBefore(tx.Hash(), n, n+1)
		if !ok || len(c) != 1 || c[0].TxIndex != math.MaxUint16 {
			t.Fatalf("missing saturated entry %d: %v", n, c)
		}
	}
}

func TestR2Batch1BloomAndOverflow(t *testing.T) {
	var c recentLogBloomCache
	h := tcommon.Hash{1}
	c.record(2, h, true, []*corepb.TransactionInfo{{Log: []*corepb.TransactionInfo_Log{nil, {Topics: [][]byte{nil, {1}}}}}})
	groups := [][][3]uint64{{rawdb.SectionBloomBitIndexes(make([]byte, 20))}, {rawdb.SectionBloomBitIndexes(make([]byte, 32))}, {rawdb.SectionBloomBitIndexes(tcommon.BytesToHash([]byte{1}).Bytes())}}
	if match, ok := c.mayContainSolidified(2, groups, h); !ok || !match {
		t.Fatal("zero or short log field excluded")
	}
	if _, ok := c.mayContainSolidified(2, groups, tcommon.Hash{2}); ok {
		t.Fatal("stale fork hash accepted")
	}
	c.reset()
	if _, ok := c.mayContainSolidified(2, groups, h); ok {
		t.Fatal("reset retained bloom")
	}
	b := new(TronBackend)
	ch := make(chan []jsonrpc.FilterBlockEvent, 1)
	overflow := b.SubscribeFilterEventsWithOverflow(ch, nil)
	b.notifyFilterSubscribersLocked(nil)
	b.notifyFilterSubscribersLocked(nil)
	if !overflow.Load() {
		t.Fatal("lost overflow")
	}
	b.UnsubscribeFilterEvents(ch)
	if sub := b.filterSubs[:1][0]; sub.ch != nil || sub.overflow != nil {
		t.Fatal("subscriber leaked")
	}
}

func TestR2Batch1SeedFenceAndDefensiveCopies(t *testing.T) {
	bc, db := newAsyncFlushChain(t, testInsertAddr(1))
	defer db.Close()
	defer bc.Close()
	if bc.BlackholeAddress() != params.BlackholeAddress {
		t.Fatal("unexpected default sink")
	}
	a := bc.ActiveWitnesses()
	a[0] = testInsertAddr(3)
	if slices.Equal(a, bc.ActiveWitnesses()) {
		t.Fatal("aliased witness slice")
	}
	for _, b := range []*types.Block{nil, {}, types.NewBlockFromPB(&corepb.Block{})} {
		if err := bc.InsertBlockWithoutVerify(b); err == nil {
			t.Fatal("seeded malformed block")
		}
		if _, err := bc.validateBlockPreAdmission(b, bc.CurrentBlock(), false); err == nil {
			t.Fatal("admitted malformed block")
		}
	}
	if defaultStateRootAdapter.ValidateJavaAccountStateRoot(tcommon.Hash{}, tcommon.Hash{1}) == nil {
		t.Fatal("zero root treated as absent")
	}
	blocks := chainFrom(bc.CurrentBlock(), testInsertAddr(1), 2, 0)
	if keys := blockMetadataOverlayKeys(blocks[0]); len(keys) != 3 {
		t.Fatalf("overlay keys: %d", len(keys))
	}
	if err := bc.InsertBlockWithoutVerify(blocks[0]); err != nil {
		t.Fatal(err)
	}
	if bc.khaosDB.Head().Hash() != blocks[0].Hash() {
		t.Fatal("seeded head missing")
	}
	if err := bc.InsertBlock(blocks[1]); err == nil {
		t.Fatal("verified execution extended header-only state")
	}
}

func TestR2Batch1PBFTFork(t *testing.T) {
	bc, keys, addrs, sender := setupMultiSRCompatChain(t, 10, true, true)
	gen := bc.CurrentBlock()
	makeBlock := func(parent *types.Block, ts int64, txs ...*types.Transaction) *types.Block {
		w, key := scheduledKeyForSlot(t, bc, keys, addrs, ts)
		return makeSignedBlockForCompat(t, parent.Number()+1, ts, parent, w, key, txs...)
	}
	old := makeBlock(gen, 3000)
	if err := bc.InsertBlock(old); err != nil {
		t.Fatal(err)
	}
	proof := &corepb.PBFTCommitResult{Data: []byte("proof")}
	epoch := bc.cachedDynProps().NextMaintenanceTime() + 1
	if err := rawdb.WriteBlockSignData(bc.db, 1, proof); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteSrSignData(bc.db, epoch, proof); err != nil {
		t.Fatal(err)
	}
	rawdb.WriteLatestPbftBlockNum(bc.db, 1)
	locked := false
	locks := 0
	var removed []int64
	bc.SetPbftForkFence(func() func() {
		if locked {
			t.Fatal("nested fork lock")
		}
		locked = true
		locks++
		return func() { locked = false }
	}, func(n uint64, epochs []int64) {
		if n != 0 || !locked || !bc.IsForkSwitchInProgress() || bc.HeadStateSeq()%2 == 0 {
			t.Fatal("unfenced rewind notification")
		}
		removed = slices.Clone(epochs)
	})
	tx := makeSignedTransferTxForCompat(t, sender, testInsertAddr(83), 1_000_000, gen, 120_000, []byte("replacement"))
	side := makeBlock(gen, 6000, tx)
	if err := bc.InsertBlock(side); err != nil {
		t.Fatal(err)
	}
	if err := bc.InsertBlock(makeBlock(side, 9000, tx)); !errors.Is(err, ErrDuplicateTransaction) {
		t.Fatalf("failed replacement: %v", err)
	}
	if locked || locks != 1 || len(removed) != 0 || bc.CurrentBlock().Hash() != old.Hash() || bc.archiveReadableHead().Hash() != old.Hash() || bc.HeadStateSeq()%2 != 0 {
		t.Fatal("rollback state")
	}
	if !proto.Equal(rawdb.ReadBlockSignData(bc.db, 1), proof) || !proto.Equal(rawdb.ReadSrSignData(bc.db, epoch), proof) || rawdb.ReadLatestPbftBlockNum(bc.db) != 1 {
		t.Fatal("rollback lost proof")
	}
	if err := bc.InsertBlock(makeBlock(side, 12000)); err != nil {
		t.Fatal(err)
	}
	if locked || locks != 2 || !slices.Contains(removed, epoch) || rawdb.ReadBlockSignData(bc.db, 1) != nil || rawdb.ReadSrSignData(bc.db, epoch) != nil {
		t.Fatalf("proofs after replacement %v", removed)
	}
}

func TestR2Batch1DurableFenceAndClose(t *testing.T) {
	bc, _, db, _, _ := newSyncedTailTestChain(t, true)
	w := testInsertAddr(1)
	gen := bc.CurrentBlock()
	if err := bc.InsertBlock(chainFrom(gen, w, 1, 0)[0]); err != nil {
		t.Fatal(err)
	}
	bc.advanceSolidifiedFloor(1, 1)
	bc.advanceSolidifiedFloor(0, 1)
	side := chainFrom(gen, w, 2, 6)
	if err := bc.InsertBlock(side[0]); err != nil {
		t.Fatal(err)
	}
	if err := bc.InsertBlock(side[1]); !errors.Is(err, ErrForkBelowSolidified) {
		t.Fatalf("dropped finality fence: %v", err)
	}
	epoch := bc.cachedDynProps().NextMaintenanceTime() + 1
	if err := rawdb.WriteSrSignData(db, epoch, &corepb.PBFTCommitResult{Data: []byte("orphan")}); err != nil {
		t.Fatal(err)
	}
	bc.SetFlushSolidifiedOnClose(true)
	if err := bc.Close(); err != nil {
		t.Fatal(err)
	}
	if bc.CurrentBlock().Number() != 0 || bc.khaosDB.Head().Number() != 0 || bc.DynProps().LatestBlockHeaderNumber() != 0 || rawdb.ReadSrSignData(db, epoch) != nil {
		t.Fatal("stale shutdown state")
	}
}

func TestR2Batch1ResetAuthentication(t *testing.T) {
	db, bc, gen, blocks := setupTestRewindChain(t, false, 2)
	defer db.Close()
	defer bc.Close()
	wrong := *gen
	wrong.DynamicProperties = map[string]int64{"next_maintenance_time": 500000}
	if err := bc.RestartSyncFromHeight(1, &wrong, nil, nil); err == nil {
		t.Fatal("wrong internal genesis accepted")
	}
	if bc.CurrentBlock().Hash() != blocks[2].Hash() || bc.commitErr.Load() != nil {
		t.Fatal("preflight damaged head")
	}
	injected := errors.New("after intent")
	bc.resetReplayTestHook = func(stage string) error {
		if stage == "after_intent" {
			pending, err := rawdb.StateCommitmentRestoreInProgress(db)
			if err != nil || !pending {
				t.Fatalf("intent missing: %v", err)
			}
			return injected
		}
		return nil
	}
	if err := bc.RestartSyncFromHeight(1, gen, nil, nil); !errors.Is(err, injected) {
		t.Fatalf("reset error: %v", err)
	}
	if bc.commitErr.Load() == nil || bc.InsertBlock(chainFrom(blocks[2], testInsertAddr(1), 1, 0)[0]) == nil {
		t.Fatal("destructive failure unfenced")
	}
}

func TestR2Batch1JournalSnapshot(t *testing.T) {
	w := testInsertAddr(10)
	kv, fz, journal, _, cfg, sdb, _ := makeArchiveJournalTestFixture(t, []tcommon.Address{w})
	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{Ancient: rawdb.NewFreezerReader(fz), ArchiveJournal: journal})
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	if err := bc.InsertBlocks(chainFrom(bc.CurrentBlock(), w, 2, 0)); err != nil {
		t.Fatal(err)
	}
	view, h, err := bc.AcquireStateLatestSnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if h.BlockNum != 2 {
		t.Fatal("snapshot cut")
	}
	sv, rel := journal.PinStateView(2)
	defer rel()
	tr, ok, err := sv.ReadStateTxRange(2)
	if err != nil || !ok {
		t.Fatalf("journal range %v", err)
	}
	if start, err := bc.resolveCallTraceBlockBeginTxNum(2); err != nil || start != tr.BeginTxNum {
		t.Fatalf("trace ordinal %d: %v", start, err)
	}
	if err := verifyJournalTraceHead(bc.chaindb, journal, h); err != nil {
		t.Fatal(err)
	}
	h.BlockHash[31] ^= 1
	if err := verifyJournalTraceHead(bc.chaindb, journal, h); err == nil {
		t.Fatal("mismatched recovered trace hash")
	}
}

func TestR2Batch1CustomBlackhole(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	sink, w := testInsertAddr(0xaa), testInsertAddr(1)
	gen := &params.Genesis{Config: params.MainnetChainConfig, Accounts: []params.GenesisAccount{{AccountName: "Blackhole", Address: sink, Balance: math.MinInt64}, {Address: w, Balance: 1}}, Witnesses: []params.GenesisWitness{{Address: w, VoteCount: 1, URL: "test"}}}
	if _, _, err := SetupGenesisBlock(db, gen); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), gen.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	if bc.BlackholeAddress() != sink {
		t.Fatal("custom sink lost")
	}
}

type r2GrowingAncient struct {
	rawdb.NoopAncient
	end uint64
}

func (a *r2GrowingAncient) V2Coverage() uint64 { return a.end }

func (a *r2GrowingAncient) TransactionIndexCoverage() uint64 { return a.end }

func (a *r2GrowingAncient) TransactionIndexCandidates([32]byte) ([]uint64, error) {
	return []uint64{1, 3}, nil
}

func (a *r2GrowingAncient) Ancient(_ string, n uint64) ([]byte, error) {
	if n < a.end {
		return []byte("frozen"), nil
	}
	return nil, rawdb.ErrNotInAncient
}

func TestR2Batch1PinnedCoverage(t *testing.T) {
	bc, db := newAsyncFlushChain(t, testInsertAddr(1))
	defer db.Close()
	defer bc.Close()
	live := &r2GrowingAncient{end: 2}
	bc.chaindb.AncientReader = live
	snap, _, err := bc.buffer.NewCommittedReadViewThroughDynamic(func() (uint64, bool) { return 5, true })
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	live.end = 5
	backend := &TronBackend{chain: bc}
	pinned := backend.newPinnedChainView(snap, nil)
	if _, err := pinned.Ancient(rawdb.AncientBlocksTable, 3); !errors.Is(err, rawdb.ErrNotInAncient) {
		t.Fatal("new freezer generation escaped pin")
	}
	idx := pinned.AncientReader.(rawdb.AncientTransactionIndexReader)
	if got, err := idx.TransactionIndexCandidates([32]byte{}); err != nil || !slices.Equal(got, []uint64{1}) {
		t.Fatalf("wrong pinned candidates %v: %v", got, err)
	}
}

func TestR2Batch1ForkStorageFailure(t *testing.T) {
	bc, _, disk, _, _ := newSyncedTailTestChain(t, true)
	genesis := bc.CurrentBlock()
	b := chainFrom(genesis, testInsertAddr(1), 1, 0)[0]
	if err := bc.InsertBlock(b); err != nil {
		t.Fatal(err)
	}
	bc.WaitForFlushSettled()
	fault := &failFlushBatchDB{Database: disk}
	fault.failWrite.Store(true)
	bc.chainmu.Lock()
	bc.db = fault
	_, err := bc.rewindToLCALocked(genesis, []*types.Block{b}, 0)
	bc.chainmu.Unlock()
	if err == nil || bc.commitErr.Load() == nil || bc.khaosDB.Head().Hash() != bc.CurrentBlock().Hash() {
		t.Fatalf("unfenced partial rewind %v", err)
	}
}

func TestR2Batch1UnwindSealingAndPause(t *testing.T) {
	db, bc, _, blocks := setupTestRewindChain(t, true, 4)
	defer db.Close()
	defer bc.Close()
	idx := NewUnfrozenTxIndex(0)
	bc.setUnfrozenTxIndex(idx)
	bc.handleSolidifiedFlushed(unfrozenSubEpochBlocks)
	if len(idx.sealed) != 0 {
		t.Fatal("unsolidified epoch sealed")
	}
	paused, done := false, false
	bc.SetColdWorkersPauser(func() func() { paused = true; return func() { paused = false; done = true } })
	bc.unwindCleanupTestHook = func() error {
		if !paused {
			return errors.New("cold workers running during cleanup")
		}
		return nil
	}
	bc.chainmu.Lock()
	err := bc.materializeForkLCA(blocks[2])
	bc.chainmu.Unlock()
	if err != nil || !done || paused {
		t.Fatalf("cold worker lifecycle: %v", err)
	}
}

func TestR2Batch1InvalidBranchSigner(t *testing.T) {
	bc, keys, addrs, _ := setupMultiSRCompatChain(t, 10, false, true)
	gen := bc.CurrentBlock()
	w, key := scheduledKeyForSlot(t, bc, keys, addrs, 3000)
	old := makeSignedBlockForCompat(t, 1, 3000, gen, w, key)
	if err := bc.InsertBlock(old); err != nil {
		t.Fatal(err)
	}
	dp := bc.DynProps()
	dp.SetAllowMultiSign(true)
	bc.SetDynPropsCacheForTest(dp)
	perm, err := anypb.New(&contractpb.AccountPermissionUpdateContract{OwnerAddress: addrs[0][:], Witness: &corepb.Permission{Type: corepb.Permission_Witness, Threshold: 1, Keys: []*corepb.Key{{Address: addrs[1][:], Weight: 1}}}})
	if err != nil {
		t.Fatal(err)
	}
	tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_AccountPermissionUpdateContract, Parameter: perm}}}})
	side := makeSignedBlockForCompat(t, 1, 6000, gen, addrs[0], keys[0], tx)
	if err := bc.InsertBlock(side); err != nil {
		t.Fatal(err)
	}
	forged := makeSignedBlockForCompat(t, 2, 9000, side, addrs[0], keys[2])
	if err := bc.InsertBlock(forged); err == nil || bc.HasBlockInKhaosDB(forged.Hash()) {
		t.Fatal("invalid signer admitted")
	}
	if ok, err := bc.validateBlockPreAdmission(makeSignedBlockForCompat(t, 2, 9000, side, addrs[0], keys[1]), old, false); err != nil || !ok {
		t.Fatalf("valid delegate rejected %v", err)
	}
}

func TestR2Batch1MissingMaintenanceHistory(t *testing.T) {
	bc, db := newAsyncFlushChain(t, testInsertAddr(1))
	defer db.Close()
	defer bc.Close()
	if err := rawdb.WritePreviousShuffledWitnesses(db, bc.ActiveWitnesses()); err != nil {
		t.Fatal(err)
	}
	s, err := bc.openCurrentState()
	if err != nil {
		t.Fatal(err)
	}
	dp := bc.DynProps()
	dp.SetNextMaintenanceTime(2 * dp.MaintenanceTimeInterval())
	if _, err := bc.solidifiedBlockAtRewindHeight(s, dp, 7000); err == nil {
		t.Fatal("missing canonical header silently reduced finality")
	}
}

func TestR2Batch1StrictCacheReload(t *testing.T) {
	bc, db := newAsyncFlushChain(t, testInsertAddr(1))
	defer db.Close()
	defer bc.Close()
	before := bc.DynProps().NextMaintenanceTime()
	bc.reloadDynPropsCache(tcommon.Hash{})
	if bc.commitErr.Load() == nil || bc.DynProps().NextMaintenanceTime() != before {
		t.Fatal("installed default properties after load failure")
	}
}

func TestR2Batch1RangeInvalidation(t *testing.T) {
	bc, db := newAsyncFlushChain(t, testInsertAddr(1))
	defer db.Close()
	defer bc.Close()
	bc.buffer.SetBaseReadCacheSize(1 << 20)
	key := []byte("range-test-a")
	if err := db.Put(key, key); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := bc.buffer.GetNoCopyCached(key); err != nil {
			t.Fatal(err)
		}
	}
	batch := newCacheInvalidatingBatch(bc.db.NewBatch(), bc.buffer)
	defer batch.Close()
	if err := batch.DeleteRange(key, []byte("range-test-b")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	if _, err := bc.buffer.GetNoCopyCached(key); !bc.buffer.IsKeyNotFound(err) {
		t.Fatalf("range invalidation: %v", err)
	}
}

func TestR2Batch1LookupFailure(t *testing.T) {
	bc, _, err := setupVerifyChain(t)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	key, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	ref, hash := genesisTaposRef(t, bc)
	tx := buildTransferTxWithRef(t, owner, recipient, 100, 0, ref, hash, key)
	if err := bc.ValidateTransaction(tx); err != nil {
		t.Fatal(err)
	}
	db := bc.chaindb
	defer func() { bc.chaindb = db }()
	failure := errors.New("unavailable tx index")
	bc.chaindb = rawdb.NewChainDB(blockchainStartupStrictReadFailingStore{KeyValueStore: bc.db, getErr: failure, hasErr: failure}, nil)
	if _, err := bc.HasTransactionStrict(tx.Hash()); !errors.Is(err, failure) {
		t.Fatalf("lookup: %v", err)
	}
	if _, err := bc.HasTransactionTxStrict(tx); !errors.Is(err, failure) {
		t.Fatalf("tx lookup: %v", err)
	}
	if err := bc.ValidateTransaction(tx); !errors.Is(err, failure) {
		t.Fatalf("admission: %v", err)
	}
}

func TestR2Batch1ColdTraceCut(t *testing.T) {
	db, bc, gen, blocks := setupTestRewindChain(t, true, 4)
	defer db.Close()
	defer bc.Close()
	for _, valid := range []bool{false, true} {
		dir := t.TempDir()
		hash := blocks[4].Hash()
		if !valid {
			hash[31] ^= 1
		}
		manifest := snapshots.NewManifest(4, 4, []snapshots.SegmentRef{
			{Dataset: snapshots.SegmentDatasetCallTraces, Kind: snapshots.SegmentCallTraceIndex, FromTxNum: 1, ToTxNum: 4, Size: 1, Checksum: "sha256:" + strings.Repeat("a", 64), SourceBlockHash: hash.Hex(), Path: "v1-call-traces.000001-000004.cti"},
			{Dataset: snapshots.SegmentDatasetCallTraces, Kind: snapshots.SegmentCallTraceRouting, FromTxNum: 1, ToTxNum: 4, Size: 1, Checksum: "sha256:" + strings.Repeat("b", 64), LookupRoot: "sha256:" + strings.Repeat("c", 64), Path: "v1-call-traces-routing.000001-000004.ctr"},
		})
		if err := snapshots.PublishManifest(dir, manifest); err != nil {
			t.Fatal(err)
		}
		mgr, err := snapshots.OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		probe := &BlockChain{db: db, chaindb: bc.chaindb, config: &params.ChainConfig{CallTracesEnabled: true}, archiveJournal: new(archivejournal.Journal), stateCodeColdHistory: mgr}
		if _, ct, err := probe.authenticatedRetainedColdPrefixLocked(4); err != nil || valid && ct != 4 || !valid && ct != 0 {
			t.Fatalf("trace prefix valid=%v got %d: %v", valid, ct, err)
		}
		bc.SetStateCodeColdHistory(mgr)
		if bc.canIncrementalUnwind(2, 4) {
			t.Fatal("incremental unwind would lose cold trace prefix")
		}
		if err := bc.RestartSyncFromHeight(2, gen, nil, nil); err == nil || !strings.Contains(err.Error(), "retained hot prefix") {
			t.Fatalf("cold preflight: %v", err)
		}
		bc.SetStateCodeColdHistory(nil)
		if bc.CurrentBlock().Number() != 4 || bc.commitErr.Load() != nil {
			t.Fatal("preflight changed live chain")
		}
	}
}

func TestR2Batch1UnfrozenBytes(t *testing.T) {
	db, bc, _, blocks := setupTestRewindChain(t, true, 4)
	defer db.Close()
	defer bc.Close()
	bc.setUnfrozenTxIndex(NewUnfrozenTxIndex(0))
	if err := bc.recomputeUnfrozenChainBytesLocked(); err != nil {
		t.Fatal(err)
	}
	var want uint64
	for _, blk := range blocks[1:] {
		b, found, err := rawdb.ReadBlockRawStrict(bc.chaindb, blk.Number())
		if err != nil || !found {
			t.Fatalf("missing body: %v", err)
		}
		want += uint64(len(b) + 96 + 128*len(blk.Transactions()))
	}
	if got := bc.UnfrozenChainBytes(); got != want {
		t.Fatalf("got %d want %d", got, want)
	}
}
