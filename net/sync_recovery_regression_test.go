package net

import (
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func syncRecoveryFixture(t *testing.T) (*SyncService, *syncPeerState) {
	t.Helper()
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ps := protocolTestPeer(t, h, "primary")
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	t.Cleanup(ss.Stop)
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	sp, _ := ss.addPeerStateLocked(ps.peer)
	ss.mu.Unlock()
	return ss, sp
}

func TestForkAncestorHedgeAccountingAndAdmission(t *testing.T) {
	ss, primary := syncRecoveryFixture(t)
	bc := ss.chain
	genesis := bc.CurrentBlock()
	canonical := stubBlock(1, genesis.Hash())
	if err := bc.InsertBlock(canonical); err != nil {
		t.Fatal(err)
	}
	forkPB := stubBlock(1, genesis.Hash()).Proto()
	forkPB.BlockHeader.RawData.Timestamp++
	fork := types.NewBlockFromPB(forkPB)
	hedge := protocolTestPeer(t, ss.handler, "hedge").peer
	ss.mu.Lock()
	ss.addPeerStateLocked(hedge)
	markPendingLocked(ss, primary, fork.ID())
	ss.activeHedges = map[uint64]*syncHedgeBatch{1: {id: 1, sessionGen: ss.sessionGen, primaryPeerID: primary.peer.ID(), hedgePeer: hedge, hedgePeerID: hedge.ID(), batchStart: 1, batchEnd: 1, pending: map[tcommon.Hash]types.BlockID{fork.Hash(): fork.ID()}, dispatched: true}}
	hol, missing := ss.findHeadOfLineInFlightBatchLocked()
	known := ss.isBlockAlreadyAcceptedLocked(fork.ID())
	diag := ss.snapshotDiagnosticsLocked()
	ss.mu.Unlock()
	if known || hol != primary || len(missing) != 1 || diag.Inflight != 2 || ss.Status().Inflight != 2 {
		t.Fatalf("fork lost before receipt known=%v missing=%v diag=%d", known, missing, diag.Inflight)
	}
	if !ss.HandleBlock(primary.peer, fork, nil) {
		t.Fatal("fork response not consumed")
	}
	ss.forkDrainWG.Wait()
	ss.mu.Lock()
	active := ss.peerActiveHedgeCountLocked(hedge.ID())
	ss.mu.Unlock()
	if active != 0 || !bc.HasBlockInKhaosDB(fork.Hash()) {
		t.Fatalf("active=%d fork admitted=%v", active, bc.HasBlockInKhaosDB(fork.Hash()))
	}
}

func TestInventoryFetchWindowAndDeferredGap(t *testing.T) {
	ss, a := syncRecoveryFixture(t)
	b := protocolTestPeer(t, ss.handler, "other")
	ss.mu.Lock()
	defer ss.mu.Unlock()
	other, _ := ss.addPeerStateLocked(b.peer)
	first := stubBlock(1, ss.chain.CurrentBlock().Hash()).ID()
	reader := syncInventoryCandidateFactReader{service: ss, peerState: a}
	if !reader.ReserveInventoryBlockPath(first) || len(ss.blockPath) != 0 {
		t.Fatal("inventory reserved unrequested body")
	}
	other.lastInventoryNum = 100
	other.advertisedHashes = map[tcommon.Hash]struct{}{first.Hash: {}}
	if ss.canPeerHedgeRangeLocked(other, 1, 1, []types.BlockID{first}) {
		t.Fatal("hedge before first inventory")
	}
	other.inventoryResponses = 1
	if !ss.canPeerHedgeRangeLocked(other, 1, 1, []types.BlockID{first}) {
		t.Fatal("advertised range not fetchable")
	}
	a.fetchList = []types.BlockID{{Num: alwaysFetchRunaheadBlocks + 1}}
	ss.bufferedBytes = maxBufferedRunaheadBytes
	ss.updateFetchBackpressureLocked()
	ss.retryList = []types.BlockID{first}
	if !ss.isWedgedIdleSessionLocked(false, 0) || !ss.sessionProgressLocked().ShouldRestartForStalledRetries() {
		t.Fatal("deferred suffix masked head gap")
	}
	ss.retryList = nil
	other.fetchList = []types.BlockID{first}
	a.inflight = 1
	if out := ss.fillFetchSlotsLocked(time.Now()); len(out) != 0 || other.inflight != 0 {
		t.Fatalf("dispatched second batch under pressure %+v", out)
	}
}

func TestInvalidHedgeSenderIsConnectionBoundAndRecovers(t *testing.T) {
	ss, active := syncRecoveryFixture(t)
	stale, closePeer := testPeer(t, active.peer.ID())
	defer closePeer()
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.penalizeInvalidHedgeSenderLocked(stale, 1, errors.New("stale"))
	if ss.peers[active.peer.ID()] != active {
		t.Fatal("replacement was ejected")
	}
	markPendingLocked(ss, active, stubBlock(1, ss.chain.CurrentBlock().Hash()).ID())
	ss.penalizeInvalidHedgeSenderLocked(active.peer, 1, errors.New("invalid"))
	if ss.IsSyncing() || len(ss.peers) != 0 {
		t.Fatal("empty session left active")
	}
}

func TestStagedHedgePromotionAndDiskInventory(t *testing.T) {
	ss, ps := syncRecoveryFixture(t)
	ss.mu.Lock()
	defer ss.mu.Unlock()
	prev := ss.chain.CurrentBlock()
	first := stubBlock(1, prev.Hash())
	ss.stashRetiredIndeterminateHedgeLocked(first.ID(), rawOf(t, first), ps.peer)
	if !ss.tryPromoteRetiredIndeterminateHedgeLocked(first.ID()) {
		t.Fatal("promotion failed")
	}
	db := ss.chain.DB()
	if row, ok, err := rawdb.ReadSyncStagedBlockMetadata(db, 1); err != nil || !ok || row.Hash != first.Hash() {
		t.Fatal("promotion missing on disk")
	}
	prev = first
	for i := int64(2); i <= 102; i++ {
		prev = stubBlock(i, prev.Hash())
		if err := rawdb.WriteSyncStagedBlock(db, prev); err != nil {
			t.Fatal(err)
		}
	}
	ss.stageDiskMu.Lock()
	ss.writeSyncBodiesReadyProgressWithTarget(102)
	ss.stageDiskMu.Unlock()
	ready := syncdl.ReadStagedBodyReadyDrainLimit(db, 1)
	r := syncInventoryCandidateFactReader{service: ss, peerState: ps, readyThrough: ready.Limit}
	if !ready.Valid() || !r.HasBufferedInventoryBlock(prev.ID()) {
		t.Fatalf("ready row #102 would be requested again %+v", ready)
	}
}

func TestStartupDrainsBeforeInventoryResponse(t *testing.T) {
	bc := makeTestChain(t)
	b := stubBlock(1, bc.CurrentBlock().Hash())
	if err := rawdb.WriteSyncStagedBlock(bc.DB(), b); err != nil {
		t.Fatal(err)
	}
	h := NewTronHandler(bc, txpool.New(), nil)
	ps := protocolTestPeer(t, h, "startup")
	ps.headNum = 10
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	ss.Start()
	defer ss.Stop()
	ss.StartSync(ps.peer)
	deadline := time.Now().Add(3 * time.Second)
	for bc.CurrentBlock().Number() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if bc.CurrentBlock().Hash() != b.Hash() {
		t.Fatal("startup waited for remote response")
	}
}

func TestInventoryAnchorAndProbeCap(t *testing.T) {
	t.Run("unsolicited", func(t *testing.T) {
		ss, a := syncRecoveryFixture(t)
		ss.HandleChainInventory(a.peer, testChainInventoryFromBlocks(t, ss.chain.CurrentBlock()))
		if !strings.Contains(a.peer.DisconnectCause(), "BAD_PROTOCOL") {
			t.Fatal("unsolicited inventory ignored")
		}
	})
	t.Run("fabricated genesis", func(t *testing.T) {
		ss, a := syncRecoveryFixture(t)
		a.chainRequested = true
		a.chainRequestSummary = map[tcommon.Hash]struct{}{ss.chain.CurrentBlock().Hash(): {}}
		ss.HandleChainInventory(a.peer, testChainInventoryPayload(t, 0, 2, 0))
		if !strings.Contains(a.peer.DisconnectCause(), "anchor missing from locator") || !ss.handler.lookupPeerState(a.peer).closing.Load() {
			t.Fatalf("anchor accepted %s", a.peer.DisconnectCause())
		}
	})
	t.Run("parallel limit", func(t *testing.T) {
		ss, _ := syncRecoveryFixture(t)
		for i := 1; i < maxParallelSyncPeers; i++ {
			p := protocolTestPeer(t, ss.handler, fmt.Sprintf("peer%d", i))
			ss.addPeerStateLocked(p.peer)
		}
		extra := protocolTestPeer(t, ss.handler, "probe")
		gen := ss.chain.CurrentBlock()
		ss.pendingChainProbes = map[*p2p.Peer]pendingChainProbe{extra.peer: {count: 1, reqSummary: map[tcommon.Hash]struct{}{gen.Hash(): {}}}}
		ss.HandleChainInventory(extra.peer, testChainInventoryFromBlocks(t, gen, stubBlock(1, gen.Hash())))
		if len(ss.peers) != maxParallelSyncPeers || ss.peers[extra.peer.ID()] != nil {
			t.Fatal("late probe exceeded peer cap")
		}
	})
}

func TestRejectedChainResponseAndLocatorNormalization(t *testing.T) {
	ss, a := syncRecoveryFixture(t)
	wire := ss.chain.CurrentBlock().Hash()
	wire[0] = 0xff
	msg, _ := proto.Marshal(&corepb.BlockInventory{Ids: []*corepb.BlockInventory_BlockId{{Number: 0, Hash: wire[:]}}})
	var attempted bool
	hookPeerQueue(t, func(_ *p2p.Peer, code byte, _ []byte) bool { attempted = code == p2p.MsgChainInventory; return false })
	if err := ss.HandleSyncBlockChain(a.peer, msg); err == nil || !attempted {
		t.Fatalf("normalized locator or failed send mishandled %v", err)
	}
}

func TestStorageHoldProtectsPrefixAndDetachesCallbacks(t *testing.T) {
	ss, a := syncRecoveryFixture(t)
	ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{Enabled: true, PollInterval: time.Second, Probes: maintenance.BackpressureProbes{ChainDataPressure: func() maintenance.StoragePressure {
		return maintenance.StoragePressure{Available: true, SampledAt: time.Now(), WriteStalled: true, L0StopWritesThreshold: 12, MemTableStopWritesThreshold: 8}
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := ss.ConfigureBackpressure(ctrl); err != nil {
		t.Fatal(err)
	}
	bp := ss.backpressure.Load()
	bp.cancelWait()
	if ctx := bp.stopContext(ss); ctx == nil || ctx.Err() != nil {
		t.Fatal("reused cancelled wait")
	}
	ctrl.Evaluate()
	b := stubBlock(1, ss.chain.CurrentBlock().Hash())
	if err := rawdb.WriteSyncStagedBlock(ss.chain.DB(), b); err != nil {
		t.Fatal(err)
	}
	a.fetchList = []types.BlockID{b.ID()}
	ss.mu.Lock()
	out := ss.fillFetchSlotsLocked(time.Now())
	ss.mu.Unlock()
	if !ss.backpressureHolding() || len(out) != 0 {
		t.Fatal("storage hold did not throttle fetches")
	}
	ss.PeerDisconnected(a.peer)
	if _, ok, err := rawdb.ReadSyncStagedBlockMetadata(ss.chain.DB(), 1); err != nil || !ok {
		t.Fatal("last-peer failover destroyed prefix")
	}
	ss.Stop()
	if bp.releaseTarget.Load() != nil || ss.applyTarget.Load() != nil {
		t.Fatal("callbacks still retain stopped service")
	}
}

func TestForkDrainSkipsRepeatedDecodeAndCleansRows(t *testing.T) {
	ss, a := syncRecoveryFixture(t)
	parent := stubBlock(1, ss.chain.CurrentBlock().Hash())
	child := stubBlock(2, parent.Hash())
	if err := rawdb.WriteSyncStagedBlock(ss.chain.DB(), child); err != nil {
		t.Fatal(err)
	}
	ss.stashUnlinkedForkBlocks([]*types.Block{child}, []syncdl.BufferedBlock{{Peer: a.peer}})
	ss.mu.Lock()
	ss.forkWaitID = child.ID()
	(syncLocalDrainSessionRunApplier{service: ss, now: time.Now()}).ReadAndApplyStagedBodyDrain(2, 1)
	_, restored := ss.blockBuffer[2]
	ss.mu.Unlock()
	if restored {
		t.Fatal("decoded fork suffix restored twice")
	}
	if err := ss.chain.InsertBlock(parent); err != nil {
		t.Fatal(err)
	}
	if n := ss.drainSyncForkBlocks(); n != 1 {
		t.Fatalf("admitted %d", n)
	}
	if _, ok, err := rawdb.ReadSyncStagedBlockMetadata(ss.chain.DB(), 2); err != nil || ok {
		t.Fatal("settled row leaked")
	}
}

func TestVerifiedDeliveryOnlyAfterImport(t *testing.T) {
	ss, a := syncRecoveryFixture(t)
	b := stubBlock(1, ss.chain.CurrentBlock().Hash())
	markPendingLocked(ss, a, b.ID())
	var creditedEarly bool
	before := func() { creditedEarly = ss.peerScheduler().Snapshot(a.peer.ID()).VerifiedBlocks != 0 }
	ss.testBeforeImportBatch.Store(&before)
	if !ss.HandleBlock(a.peer, b, nil) {
		t.Fatal("unmatched receipt")
	}
	if n := ss.peerScheduler().Snapshot(a.peer.ID()).VerifiedBlocks; creditedEarly || n != 1 {
		t.Fatalf("premature=%v verified=%d", creditedEarly, n)
	}
	var log stalledFetchRecoveryLogState
	now := time.Now()
	log.observe(1, now)
	log.observe(1, now)
	if got := log.observe(2, now); !got.first || got.attempts != 1 {
		t.Fatal("attempt counter leaked to new height")
	}
}

func TestTransientStagingAndCorruptTailRecovery(t *testing.T) {
	ss, ps := syncRecoveryFixture(t)
	first := stubBlock(1, ss.chain.CurrentBlock().Hash())
	next := stubBlock(2, first.Hash())
	ps.advertisedHashes = map[tcommon.Hash]struct{}{next.Hash(): {}}
	db := ss.chain.DB()
	if err := rawdb.WriteSyncStagedBlockRaw(db, next, []byte{1, 2}); err != nil {
		t.Fatal(err)
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.stageDiskMu.Lock()
	result := ss.stageSyncBodyRawLocked(first.ID(), rawOf(t, first))
	ss.stageDiskMu.Unlock()
	if ss.settleStagedWriteLocked(ps, first.ID(), result) || len(ss.retryList) != 1 || ss.retryList[0] != next.ID() {
		t.Fatalf("failed gap repair %+v", ss.retryList)
	}
	failed := syncdl.StagedBodyAcceptance{Write: rawdb.SyncStagedBlockWriteResult{StageError: syscall.ENOSPC}}
	if !ss.settleStagedWriteLocked(ps, first.ID(), failed) || ss.IsPaused() || len(ss.retryList) != 2 {
		t.Fatal("temporary storage failure blocked recovery")
	}
}

func TestDisconnectedHedgeRequeuesUnsolidifiedFork(t *testing.T) {
	ss, primary := syncRecoveryFixture(t)
	bc := ss.chain
	genesis := bc.CurrentBlock()
	if err := bc.InsertBlock(stubBlock(1, genesis.Hash())); err != nil {
		t.Fatal(err)
	}
	pb := stubBlock(1, genesis.Hash()).Proto()
	pb.BlockHeader.RawData.Timestamp++
	fork := types.NewBlockFromPB(pb)
	hedge := protocolTestPeer(t, ss.handler, "hedge").peer
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.addPeerStateLocked(hedge)
	ss.activeHedges = map[uint64]*syncHedgeBatch{1: {id: 1, primaryPeerID: primary.peer.ID(), hedgePeer: hedge, hedgePeerID: hedge.ID(), pending: map[tcommon.Hash]types.BlockID{fork.Hash(): fork.ID()}}}
	ss.requested[fork.Hash()] = hedge.ID()
	ss.removePeerStateLocked(hedge.ID(), true)
	if len(ss.retryList) != 1 || ss.retryList[0] != fork.ID() || len(ss.activeHedges) != 0 {
		t.Fatalf("orphaned fork lost %+v", ss.retryList)
	}
}
