package net

import (
	"errors"
	gnet "net"
	"strings"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// nopHandler is the minimum p2p.Handler that lets a Peer.Start() / Stop()
// roundtrip without nil-derefing in peer.disconnect(). Tests use it when
// they need writeLoop to actually flush frames to the pipe.
type nopHandler struct{}

func (nopHandler) OnPeerConnected(*p2p.Peer)         {}
func (nopHandler) OnPeerDisconnected(*p2p.Peer)      {}
func (nopHandler) OnMessage(*p2p.Peer, byte, []byte) {}

// stubBlock builds a minimal block at the given number/parent. The block
// won't actually insert (parent hash won't match a real chain head) — the
// stall tests don't care about insertion, only about the SyncService
// bookkeeping that happens before InsertBlock.
func stubBlock(num int64, parent tcommon.Hash) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     num,
				Timestamp:  num * 3000,
				ParentHash: parent[:],
			},
			WitnessSignature: make([]byte, 65),
		},
	})
}

// TestPartialBatchRearmsFetchTimer is the regression for the
// inflight>0-but-timer-stopped stall: when a peer delivers part of a
// batch and then goes silent, the fetch timer must re-arm so
// onFetchTimeout eventually fires and the sync state machine recovers
// via tryFindSyncPeer. Before the fix HandleBlock unconditionally
// stopped the timer without re-arming, leaving inflight>0 forever.
func TestPartialBatchRearmsFetchTimer(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	ss.fetchTimeout = 50 * time.Millisecond

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "partial-peer", false, nil)

	parent := bc.CurrentBlock().Hash()
	first := stubBlock(1, parent)
	second := stubBlock(2, first.Hash())

	// Simulate: a batch of 2 blocks was requested. Set up the state the
	// way fetchNextBatch would have left it.
	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.syncPeer = peer
	ss.inflight = 2
	ss.pending = map[tcommon.Hash]uint64{
		first.Hash():  first.Number(),
		second.Hash(): second.Number(),
	}
	ss.armFetchTimer()
	ss.mu.Unlock()

	// Peer delivers only block 1 of the batch and then goes silent. The
	// HandleBlock path used to stop the timer without re-arming — leaving
	// inflight=1 and no timer.
	consumed := ss.HandleBlock(peer, first, nil)
	if !consumed {
		t.Fatal("HandleBlock should have consumed the block while syncing")
	}

	// After one block we still have inflight=1. The timer must be re-armed
	// so the stall is detectable.
	ss.mu.Lock()
	infl := ss.inflight
	timer := ss.fetchTimer
	ss.mu.Unlock()
	if infl != 1 {
		t.Fatalf("inflight after 1/2 blocks: got %d, want 1", infl)
	}
	if timer == nil {
		t.Fatal("partial batch left fetchTimer nil — peer-silent stall would never recover")
	}

	// Wait past the timeout. onFetchTimeout should fire and clear syncing.
	time.Sleep(200 * time.Millisecond)
	if ss.IsSyncing() {
		t.Fatal("sync should have aborted after fetch timeout on partial batch")
	}
}

func TestUnrequestedSyncPeerBlockDoesNotPauseOrDrainBatch(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "unexpected-sync-peer", false, nil)

	parent := bc.CurrentBlock().Hash()
	requested := stubBlock(1, parent)
	unrequested := stubBlock(99, tcommon.Hash{1, 2, 3})

	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.syncPeer = peer
	ss.inflight = 1
	ss.pending = map[tcommon.Hash]uint64{requested.Hash(): requested.Number()}
	ss.mu.Unlock()

	consumed := ss.HandleBlock(peer, unrequested, nil)
	if consumed {
		t.Fatal("unexpected block must reach ADV request validation")
	}
	if ss.IsPaused() {
		t.Fatal("unrequested block should not trigger sticky pause")
	}
	if !ss.IsSyncing() {
		t.Fatal("unrequested block should not reset active sync")
	}
	ss.mu.Lock()
	inflight := ss.inflight
	_, stillPending := ss.pending[requested.Hash()]
	ss.mu.Unlock()
	if inflight != 1 || !stillPending {
		t.Fatalf("unrequested block drained requested batch: inflight=%d stillPending=%v", inflight, stillPending)
	}
	if got := bc.CurrentBlock().Number(); got != 0 {
		t.Fatalf("unrequested block was inserted, head=%d", got)
	}
}

// TestChainInventorySkipsKhaosDBOrphans verifies HandleChainInventory's
// dedup filter drops block IDs already present on a linked side-chain in KhaosDB.
func TestChainInventorySkipsKhaosDBOrphans(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	// Advance canonical chain to height 20, then insert a linked competing
	// side-chain branch (heights 1..11) into KhaosDB so HasBlockInKhaosDB is
	// true for those non-canonical hashes while GetBlockByHash is nil.
	for i := int64(1); i <= 20; i++ {
		if err := bc.InsertBlock(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert canonical %d: %v", i, err)
		}
	}
	const orphanCount = 11
	orphanHashes := make([]tcommon.Hash, 0, orphanCount)
	parentHash := bc.GetBlockByNumber(0).Hash()
	for i := 0; i < orphanCount; i++ {
		b := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     int64(i + 1),
					Timestamp:  int64(50000 + i*3000),
					ParentHash: parentHash.Bytes(),
				},
			},
		})
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("insert side-chain block %d: %v", i+1, err)
		}
		orphanHashes = append(orphanHashes, b.Hash())
		parentHash = b.Hash()
	}
	for _, h := range orphanHashes {
		if !bc.HasBlockInKhaosDB(h) {
			t.Fatalf("side-chain block %x missing from KhaosDB after InsertBlock", h)
		}
	}

	// Wire a peer the SyncService will accept as syncPeer, draining
	// outbound frames so fetchNextBatch's FETCH_INV_DATA write doesn't
	// block on the pipe.
	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "inv-orphan-peer", false, nopHandler{})
	peer.Start()
	defer peer.Stop()
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := c2.Read(buf); err != nil {
				return
			}
		}
	}()
	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.syncPeer = peer
	psFuture, _ := ss.addPeerStateLocked(peer)
	psFuture.chainRequested = true
	ss.mu.Unlock()

	// Build an inventory with exactly maxFetchBatch (100) gap entries
	// followed by the orphan IDs. After the filter drops the orphans,
	// fetchList has 100 gap entries → fetchNextBatch pops all of them in a
	// single batch → fetchList ends empty. Without the fix the orphans
	// stay in fetchList (101..111 entries total; first 100 popped, 11 left
	// behind) — that's the failing-assertion shape.
	ids := make([]*corepb.ChainInventory_BlockId, 0, maxFetchBatch+orphanCount)
	for i, h := range orphanHashes {
		ids = append(ids, &corepb.ChainInventory_BlockId{
			Hash:   h[:],
			Number: int64(i + 1),
		})
	}
	for n := int64(orphanCount + 1); n <= int64(orphanCount+maxFetchBatch); n++ {
		gapHash := tcommon.Hash{0x9a, byte(n), byte(n >> 8)}
		ids = append(ids, &corepb.ChainInventory_BlockId{
			Hash:   gapHash[:],
			Number: n,
		})
	}
	payload, err := proto.Marshal(&corepb.ChainInventory{Ids: ids, RemainNum: 1000})
	if err != nil {
		t.Fatalf("marshal inv: %v", err)
	}

	ss.HandleChainInventory(peer, payload)

	ss.mu.Lock()
	leaked := append([]types.BlockID(nil), ss.fetchList...)
	ss.mu.Unlock()
	if len(leaked) != 0 {
		nums := make([]uint64, 0, len(leaked))
		for _, b := range leaked {
			nums = append(nums, b.Num)
		}
		t.Fatalf("orphans leaked into fetchList after HandleChainInventory: %v (would trigger BAD_PROTOCOL on next FETCH_INV_DATA)", nums)
	}
}

func TestChainInventoryFetchesStaleFutureDiskBlocks(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	defer ss.Stop()

	stale := stubBlock(1, bc.CurrentBlock().Hash())
	if err := rawdb.WriteBlock(bc.DB(), stale); err != nil {
		t.Fatalf("write stale block body: %v", err)
	}
	if got := bc.GetBlockByNumber(1); got != nil {
		t.Fatal("stale block body above current head should not be canonical")
	}

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "stale-future-peer", false, nopHandler{})
	peer.Start()
	defer peer.Stop()
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := c2.Read(buf); err != nil {
				return
			}
		}
	}()
	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.syncPeer = peer
	psFuture, _ := ss.addPeerStateLocked(peer)
	psFuture.chainRequested = true
	ss.mu.Unlock()

	payload, err := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{{
			Hash:   stale.Hash().Bytes(),
			Number: int64(stale.Number()),
		}},
	})
	if err != nil {
		t.Fatalf("marshal inv: %v", err)
	}

	ss.HandleChainInventory(peer, payload)

	ss.mu.Lock()
	inflight := ss.inflight
	ss.mu.Unlock()
	if inflight != 1 {
		t.Fatalf("stale future disk block was not requested: inflight=%d, want 1", inflight)
	}
}

// TestInsertFailurePausesSync covers the failed-insert path: when InsertBlock
// returns an error, sync must stop sticky (paused) without disconnecting the
// peer. The previous "retry via fetchNextBatch" recovery path was removed —
// retrying the same block from the same/another peer in gtron almost always
// rediscovers the same bug locally (gtron is a re-impl; our state is the more
// likely culprit than a malicious peer), so retrying burns peer budget for
// no recovery. Pausing keeps the peer connection so an operator can diagnose.
// Clears only on process restart.
func TestInsertFailurePausesSync(t *testing.T) {
	t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", "2")
	bc := makeTestChain(t)
	bc.SetAsyncCommit(true)
	ss := NewSyncService(bc, nil)

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "fail-insert-peer", false, nopHandler{})
	peer.Start()
	defer peer.Stop()

	// Drain outbound frames so peer.writeLoop doesn't block. We assert
	// later that NO frame is sent on the failure path.
	gotFrame := make(chan struct{}, 8)
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := c2.Read(buf)
			if err != nil {
				return
			}
			if n > 0 {
				select {
				case gotFrame <- struct{}{}:
				default:
				}
			}
		}
	}()

	// Local storage commit failure (not a peer block-validation error) must latch PauseGate.
	core.SetCommitFoldHookForTest(func(number uint64) error {
		if number == 1 {
			return errors.New("injected local commit error")
		}
		return nil
	})
	t.Cleanup(func() { core.SetCommitFoldHookForTest(nil) })

	block1 := stubBlock(1, bc.CurrentBlock().Hash())

	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.syncPeer = peer
	ss.inflight = 1
	ss.fetchList = nil
	ss.pending = map[tcommon.Hash]uint64{block1.Hash(): block1.Number()}
	ss.mu.Unlock()

	consumed := ss.HandleBlock(peer, block1, nil)
	if !consumed {
		t.Fatal("HandleBlock should have consumed the block while syncing")
	}

	// Sync must be paused, not syncing, and not have sent any outbound
	// frame (no SYNC_BLOCK_CHAIN retry, no FETCH_INV_DATA).
	if !ss.IsPaused() {
		t.Fatal("local InsertBlock commit failure should have paused sync")
	}
	if ss.IsSyncing() {
		t.Fatal("local InsertBlock commit failure should have cleared syncing")
	}
	select {
	case <-gotFrame:
		t.Fatal("paused sync must not send any outbound frame")
	case <-time.After(200 * time.Millisecond):
	}

	paused, atNum, _, err := ss.PausedStatus()
	if !paused || atNum != 1 || err == nil {
		t.Fatalf("PausedStatus mismatch: paused=%v atNum=%d err=%v", paused, atNum, err)
	}

	// Once paused, StartSync must be a no-op even if a fresh sync candidate
	// shows up.
	ss.StartSync(peer)
	if ss.IsSyncing() {
		t.Fatal("StartSync should short-circuit while paused")
	}
}

func TestPeerBadBlockDisconnectsInsteadOfBricking(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	c1, c2 := gnet.Pipe()
	defer c2.Close()
	badPeer := p2p.NewPeer(c1, "bad-block-peer", false, h)
	badPeer.Start()
	defer badPeer.Stop()

	badBlock := stubBlock(1, tcommon.Hash{1, 2, 3})
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps, _ := ss.addPeerStateLocked(badPeer)
	ps.inflight = 1
	ps.pending[badBlock.Hash()] = badBlock.Number()
	ps.pendingIDs[badBlock.Hash()] = badBlock.ID()
	ss.requested[badBlock.Hash()] = badPeer.ID()
	ss.mirrorLegacyLocked()
	ss.mu.Unlock()

	if !ss.HandleBlock(badPeer, badBlock, nil) {
		t.Fatal("expected HandleBlock to consume bad sync block")
	}
	if ss.IsPaused() {
		t.Fatal("peer block validation error must disconnect peer without latching PauseGate")
	}
	if cause := badPeer.DisconnectCause(); cause == "" {
		t.Fatal("expected bad sync peer DisconnectCause to be recorded")
	}
	// Staged body and blockPath at height 1 must be cleared so a good peer can take over.
	ss.mu.Lock()
	_, stillPath := ss.blockPath[1]
	_, stillBuf := ss.blockBuffer[1]
	ss.mu.Unlock()
	if stillPath || stillBuf {
		t.Fatalf("expected height 1 cleared after peer rejection (path=%v buf=%v)", stillPath, stillBuf)
	}
}

func TestUnsolicitedAndMalformedChainInventoryRejectedAndTipRecorded(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	c1, c2 := gnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "inv-guard-peer", false, h)
	h.OnPeerConnected(peer)
	peer.Start()
	defer peer.Stop()

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps, _ := ss.addPeerStateLocked(peer)
	ps.chainRequested = false
	ss.mu.Unlock()

	// 1) Unsolicited valid inventory is ignored without queueing fetches or disconnecting.
	validInv, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{{Hash: tcommon.Hash{1}.Bytes(), Number: 1}},
	})
	ss.HandleChainInventory(peer, validInv)
	ss.mu.Lock()
	inflight := ps.inflight
	ss.mu.Unlock()
	if inflight != 0 || !strings.Contains(peer.DisconnectCause(), "BAD_PROTOCOL") {
		t.Fatalf("expected unsolicited ChainInventory rejected, inflight=%d cause=%q", inflight, peer.DisconnectCause())
	}

	// 2) Solicited valid inventory records remote sync tip.
	peer, closeSolicited := testPeer(t, "solicited")
	defer closeSolicited()
	h.OnPeerConnected(peer)
	ss.mu.Lock()
	ps, _ = ss.addPeerStateLocked(peer)
	ps.chainRequested = true
	ss.mu.Unlock()
	ss.HandleChainInventory(peer, validInv)
	if h.canSendFreshSyncChain(peer, 0) {
		t.Fatal("expected lastRemoteSyncTip=1 to block premature fresh SYNC_BLOCK_CHAIN at head=0")
	}

	// 3) Malformed (non-ascending) ChainInventory disconnects peer with BAD_PROTOCOL.
	badOrderInv, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{
			{Hash: tcommon.Hash{2}.Bytes(), Number: 2},
			{Hash: tcommon.Hash{1}.Bytes(), Number: 1},
		},
	})
	ss.HandleChainInventory(peer, badOrderInv)
	if !strings.Contains(peer.DisconnectCause(), "BAD_PROTOCOL") {
		t.Fatalf("expected BAD_PROTOCOL disconnect on non-ascending ChainInventory, got %q", peer.DisconnectCause())
	}
}

func TestStagedBodyProgressFailurePausesBeforeDrain(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "stage-fail-peer", false, nopHandler{})
	peer.Start()
	defer peer.Stop()

	gotFrame := make(chan struct{}, 8)
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := c2.Read(buf)
			if err != nil {
				return
			}
			if n > 0 {
				select {
				case gotFrame <- struct{}{}:
				default:
				}
			}
		}
	}()

	block1 := stubBlock(1, bc.CurrentBlock().Hash())
	if err := rawdb.WriteSyncStagedBlockRaw(bc.DB(), block1, []byte{0x01, 0x02}); err != nil {
		t.Fatalf("write corrupt staged block1: %v", err)
	}
	if err := rawdb.WriteStageProgressWithHash(bc.DB(), rawdb.StageSyncBodiesReady, block1.Number(), block1.Hash()); err != nil {
		t.Fatalf("write ready progress: %v", err)
	}
	block2 := stubBlock(2, block1.Hash())

	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.syncPeer = peer
	ps, _ := ss.addPeerStateLocked(peer)
	markPendingLocked(ss, ps, block2.ID())
	ss.mu.Unlock()

	consumed := ss.HandleBlock(peer, block2, nil)
	if !consumed {
		t.Fatal("HandleBlock should consume the requested block while syncing")
	}
	if !ss.IsPaused() {
		t.Fatal("staged-body progress failure should pause sync")
	}
	if ss.IsSyncing() {
		t.Fatal("staged-body progress failure should reset active sync")
	}
	select {
	case <-gotFrame:
		t.Fatal("paused sync must not send follow-up fetch frames after staged-body failure")
	case <-time.After(200 * time.Millisecond):
	}

	paused, atNum, _, err := ss.PausedStatus()
	if !paused || atNum != block2.Number() || err == nil {
		t.Fatalf("PausedStatus mismatch: paused=%v atNum=%d err=%v, want block2 staging error", paused, atNum, err)
	}
	ss.mu.Lock()
	buffered := len(ss.blockBuffer)
	_, hashBuffered := ss.bufferedHash[block2.Hash()]
	ss.mu.Unlock()
	if buffered != 0 || hashBuffered {
		t.Fatalf("failed staged body entered drain buffer: buffered=%d hashBuffered=%v", buffered, hashBuffered)
	}
	if row, ok, err := rawdb.ReadSyncStagedBlockRaw(bc.DB(), block2.Number()); err != nil || ok {
		t.Fatalf("staged block2 after pause reset = %+v ok=%v err=%v, want absent", row, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageSyncBodies); err != nil || ok {
		t.Fatalf("SyncBodies after pause reset = %+v ok=%v err=%v, want absent", row, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageSyncBodiesReady); err != nil || ok {
		t.Fatalf("SyncBodiesReady after pause reset = %+v ok=%v err=%v, want absent", row, ok, err)
	}
}

func testStartChainAndRecordOutboundCodes(t *testing.T, bc *core.BlockChain) (*SyncService, *p2p.Peer, <-chan byte) {
	t.Helper()
	ss := NewSyncService(bc, nil)
	t.Cleanup(func() { ss.Stop() })

	c1, c2 := gnet.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	peer := p2p.NewPeer(c1, "lagging-sync-peer", false, nopHandler{})
	peer.Start()
	t.Cleanup(func() { peer.Stop() })

	outbound := make(chan byte, 16)
	go func() {
		for {
			body, err := p2p.ReadFrameBody(c2)
			if err != nil {
				return
			}
			code, _, err := p2p.UnwrapPostHandshake(body)
			if err == nil {
				outbound <- code
			}
		}
	}()

	ss.StartSync(peer)
	select {
	case code := <-outbound:
		if code != p2p.MsgSyncBlockChain {
			t.Fatalf("initial outbound code = %#x, want MsgSyncBlockChain (%#x)", code, p2p.MsgSyncBlockChain)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial MsgSyncBlockChain")
	}
	return ss, peer, outbound
}

func TestChainInventoryLaggingPeerMarksDoneWithoutRepoll(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 8; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	ss, peer, outbound := testStartChainAndRecordOutboundCodes(t, bc)

	var ids []*corepb.ChainInventory_BlockId
	for n := uint64(1); n <= 6; n++ {
		bid, ok := bc.BlockIDByNumber(n)
		if !ok {
			t.Fatalf("missing canonical block %d", n)
		}
		ids = append(ids, &corepb.ChainInventory_BlockId{Hash: bid.Hash[:], Number: int64(n)})
	}
	payload, err := proto.Marshal(&corepb.ChainInventory{
		Ids:       ids,
		RemainNum: 119245,
	})
	if err != nil {
		t.Fatalf("marshal ChainInventory: %v", err)
	}
	ss.HandleChainInventory(peer, payload)

	select {
	case code := <-outbound:
		t.Fatalf("unexpected follow-up outbound frame %#x after lagging non-advancing inventory", code)
	case <-time.After(150 * time.Millisecond):
	}
	if ss.IsSyncing() {
		t.Fatal("sync session should finish instead of re-polling lagging peer in a livelock")
	}
	if st := ss.Status(); st.Remaining != 0 || st.TargetHead > 8 {
		t.Fatalf("unexpected sync status after lagging inventory: %+v", st)
	}
}

func TestChainInventorySlightlyBehindPeerMarksDoneWithoutRepoll(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 6; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	ss, peer, outbound := testStartChainAndRecordOutboundCodes(t, bc)

	var ids []*corepb.ChainInventory_BlockId
	for n := uint64(3); n <= 5; n++ {
		bid, ok := bc.BlockIDByNumber(n)
		if !ok {
			t.Fatalf("missing canonical block %d", n)
		}
		ids = append(ids, &corepb.ChainInventory_BlockId{Hash: bid.Hash[:], Number: int64(n)})
	}
	payload, err := proto.Marshal(&corepb.ChainInventory{
		Ids:       ids,
		RemainNum: 0,
	})
	if err != nil {
		t.Fatalf("marshal ChainInventory: %v", err)
	}
	ss.HandleChainInventory(peer, payload)

	select {
	case code := <-outbound:
		t.Fatalf("unexpected follow-up outbound frame %#x after slightly-behind inventory", code)
	case <-time.After(150 * time.Millisecond):
	}
	if ss.IsSyncing() {
		t.Fatal("sync session should finish cleanly after slightly-behind multi-ID inventory")
	}
}

func TestChainInventoryBelowSolidShortCircuitsCanonicalLookup(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 6; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	dp := state.NewDynamicProperties()
	dp.SetLatestSolidifiedBlockNum(4)
	bc.SetDynPropsCacheForTest(dp)

	ss, peer, outbound := testStartChainAndRecordOutboundCodes(t, bc)

	// Send inventory entries <= solid (4) with mismatched hashes and RemainNum > 0.
	// Solid blocks are finalized and short-circuited without fetching or re-polling.
	payload, err := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{
			{Hash: tcommon.Hash{0xaa, 0x02}.Bytes(), Number: 2},
			{Hash: tcommon.Hash{0xaa, 0x03}.Bytes(), Number: 3},
			{Hash: tcommon.Hash{0xaa, 0x04}.Bytes(), Number: 4},
		},
		RemainNum: 500,
	})
	if err != nil {
		t.Fatalf("marshal ChainInventory: %v", err)
	}
	ss.HandleChainInventory(peer, payload)

	select {
	case code := <-outbound:
		t.Fatalf("unexpected outbound frame %#x for finalized blocks <= solid", code)
	case <-time.After(150 * time.Millisecond):
	}
	if ss.IsSyncing() {
		t.Fatal("sync session should finish after non-advancing below-solid inventory")
	}
	if st := ss.Status(); st.RequestedBlocks != 0 || st.Inflight != 0 || st.Remaining != 0 {
		t.Fatalf("unexpected fetch/remaining state for finalized blocks: %+v", st)
	}
}

func TestDishonestChainInventoryBelowHelloHeadDisconnectsQuarantinesAndFailsOver(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 6; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{MaxPeers: 5}, h)
	h.SetServer(srv)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := gnet.Pipe()
	defer c2.Close()
	badPeer := p2p.NewPeer(c1, "198.51.100.71:18888", false, h)
	badPeer.Start()
	defer badPeer.Stop()

	c3, c4 := gnet.Pipe()
	defer c4.Close()
	goodPeer := p2p.NewPeer(c3, "198.51.100.72:18888", false, h)
	goodPeer.Start()
	defer goodPeer.Stop()

	h.mu.Lock()
	h.peers[badPeer.ID()] = &peerState{
		peer:         badPeer,
		connState:    peerStateHandshaked,
		rl:           p2p.NewRateLimiter(),
		headNum:      20,
		helloHeadNum: 20,
	}
	h.peers[goodPeer.ID()] = &peerState{
		peer:         goodPeer,
		connState:    peerStateHandshaked,
		rl:           p2p.NewRateLimiter(),
		headNum:      20,
		helloHeadNum: 20,
	}
	h.mu.Unlock()

	ss.StartSyncWithReason(badPeer, "hello")

	// Drain initial SYNC_BLOCK_CHAIN sent to badPeer (and joined goodPeer).
	code, _, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgSyncBlockChain {
		t.Fatalf("badPeer initial code=%#x ok=%v, want MsgSyncBlockChain", code, ok)
	}
	codeGood, _, okGood := readAppFrameFromPipe(t, c4)
	if !okGood || codeGood != p2p.MsgSyncBlockChain {
		t.Fatalf("goodPeer joined code=%#x ok=%v, want MsgSyncBlockChain", codeGood, okGood)
	}

	// badPeer lies: replies with 1-ID [6], remain=0 despite helloHead=20.
	headID, _ := bc.BlockIDByNumber(6)
	lyingInv, err := proto.Marshal(&corepb.ChainInventory{
		Ids:       []*corepb.ChainInventory_BlockId{{Hash: headID.Hash[:], Number: 6}},
		RemainNum: 0,
	})
	if err != nil {
		t.Fatalf("marshal lying ChainInventory: %v", err)
	}
	ss.HandleChainInventory(badPeer, lyingInv)

	// badPeer must be disconnected with SYNC_FAIL and quarantined.
	discCode, discPayload, okDisc := readAppFrameFromPipe(t, c2)
	if !okDisc || discCode != p2p.MsgDisconnect {
		t.Fatalf("expected MsgDisconnect to dishonest peer, ok=%v code=%#x", okDisc, discCode)
	}
	var dm corepb.DisconnectMessage
	if err := proto.Unmarshal(discPayload, &dm); err != nil || dm.Reason != corepb.ReasonCode_SYNC_FAIL {
		t.Fatalf("disconnect reason = %v err=%v, want SYNC_FAIL", dm.Reason, err)
	}
	if err := srv.AddPeer(badPeer.ID()); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("expected dishonest peer to be quarantined, got err=%v", err)
	}
	// Session remains active on goodPeer instead of completing with 0 blocks.
	if !ss.IsSyncing() {
		t.Fatal("expected sync session to stay active on surviving honest peer")
	}
}

func TestDishonestChainInventoryBelowAdvBlockDisconnectsAndFinishesWhenRemainingDone(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 6; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{MaxPeers: 5}, h)
	h.SetServer(srv)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := gnet.Pipe()
	defer c2.Close()
	badPeer := p2p.NewPeer(c1, "198.51.100.73:18888", false, h)
	badPeer.Start()
	defer badPeer.Stop()

	c3, c4 := gnet.Pipe()
	defer c4.Close()
	donePeer := p2p.NewPeer(c3, "198.51.100.74:18888", false, h)
	donePeer.Start()
	defer donePeer.Stop()

	badPS := &peerState{
		peer:             badPeer,
		connState:        peerStateHandshaked,
		rl:               p2p.NewRateLimiter(),
		headNum:          10,
		helloHeadNum:     6, // matched head at connect time, later delivered #10 via adv
		deliveredHeadNum: 10,
	}
	badPS.recordAdvBlockHeight(10, time.Now())
	donePS := &peerState{
		peer:         donePeer,
		connState:    peerStateHandshaked,
		rl:           p2p.NewRateLimiter(),
		headNum:      6,
		helloHeadNum: 6,
	}
	h.mu.Lock()
	h.peers[badPeer.ID()] = badPS
	h.peers[donePeer.ID()] = donePS
	h.mu.Unlock()

	ss.StartSyncWithReason(badPeer, "unlinked-block")
	code, _, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgSyncBlockChain {
		t.Fatalf("expected initial MsgSyncBlockChain, ok=%v code=%#x", ok, code)
	}
	// Manually attach a second peer that already completed (done=true) to verify
	// rejecting badPeer cleanly finishes the session instead of wedging syncing=true.
	ss.mu.Lock()
	psDone, _ := ss.addPeerStateLocked(donePeer)
	psDone.done = true
	ss.mu.Unlock()

	headID, _ := bc.BlockIDByNumber(6)
	lyingInv, _ := proto.Marshal(&corepb.ChainInventory{
		Ids:       []*corepb.ChainInventory_BlockId{{Hash: headID.Hash[:], Number: 6}},
		RemainNum: 0,
	})
	ss.HandleChainInventory(badPeer, lyingInv)

	discCode, discPayload, okDisc := readAppFrameFromPipe(t, c2)
	if !okDisc || discCode != p2p.MsgDisconnect {
		t.Fatalf("expected MsgDisconnect to dishonest adv peer, ok=%v code=%#x", okDisc, discCode)
	}
	var dm corepb.DisconnectMessage
	if err := proto.Unmarshal(discPayload, &dm); err != nil || dm.Reason != corepb.ReasonCode_SYNC_FAIL {
		t.Fatalf("disconnect reason = %v err=%v, want SYNC_FAIL", dm.Reason, err)
	}
	if err := srv.AddPeer(badPeer.ID()); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("expected dishonest adv peer to be quarantined, got err=%v", err)
	}
	ss.waitForFinish()
	if ss.IsSyncing() {
		t.Fatal("expected sync session to finish cleanly when only remaining peer is already done")
	}
}

func TestConnectionScopedRemoteSyncFetchedPreventsDuplicateAcrossSessions(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 6; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := gnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.75:18888", false, h)
	peer.Start()
	defer peer.Stop()

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:      peer,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   8,
	}
	h.mu.Unlock()

	headID, _ := bc.BlockIDByNumber(6)
	blk7 := stubBlock(7, headID.Hash)
	blk8 := stubBlock(8, blk7.Hash())
	invPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{
			{Hash: headID.Hash[:], Number: 6},
			{Hash: blk7.Hash().Bytes(), Number: 7},
			{Hash: blk8.Hash().Bytes(), Number: 8},
		},
		RemainNum: 0,
	})

	// Simulate prior session already having sync-fetched block #7 from this peer.
	h.recordRemoteSyncFetched(peer, []types.BlockID{{Hash: blk7.Hash(), Num: 7}})

	ss.StartSyncWithReason(peer, "unlinked-block")
	code1, _, ok1 := readAppFrameFromPipe(t, c2)
	if !ok1 || code1 != p2p.MsgSyncBlockChain {
		t.Fatalf("expected MsgSyncBlockChain, ok=%v code=%#x", ok1, code1)
	}

	ss.HandleChainInventory(peer, invPayload)

	code2, fetchPayload, ok2 := readAppFrameFromPipe(t, c2)
	if !ok2 || code2 != p2p.MsgFetchInvData {
		t.Fatalf("expected MsgFetchInvData for unrequested #8, ok=%v code=%#x", ok2, code2)
	}
	var fetch corepb.Inventory
	if err := proto.Unmarshal(fetchPayload, &fetch); err != nil {
		t.Fatalf("unmarshal fetch: %v", err)
	}
	if len(fetch.Ids) != 1 || tcommon.BytesToHash(fetch.Ids[0]) != blk8.Hash() {
		t.Fatalf("expected only block #8 in fetch batch (skipping already-fetched #7), got %d ids", len(fetch.Ids))
	}
}

func TestDishonestSyncPeerRejectionBackfillsReplacementPeer(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 6; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{MaxPeers: 10}, h)
	h.SetServer(srv)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := gnet.Pipe()
	defer c2.Close()
	badPeer := p2p.NewPeer(c1, "198.51.100.91:18888", false, h)
	badPeer.Start()
	defer badPeer.Stop()

	c3, c4 := gnet.Pipe()
	defer c4.Close()
	goodPeer := p2p.NewPeer(c3, "198.51.100.92:18888", false, h)
	goodPeer.Start()
	defer goodPeer.Stop()

	c5, c6 := gnet.Pipe()
	defer c6.Close()
	sparePeer := p2p.NewPeer(c5, "198.51.100.93:18888", false, h)
	sparePeer.Start()
	defer sparePeer.Stop()

	// Start with only badPeer and goodPeer handshaked so sparePeer joins later.
	h.mu.Lock()
	h.peers[badPeer.ID()] = &peerState{peer: badPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20, helloHeadNum: 20}
	h.peers[goodPeer.ID()] = &peerState{peer: goodPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20, helloHeadNum: 20}
	h.mu.Unlock()

	ss.StartSyncWithReason(badPeer, "hello")
	if code, _, ok := readAppFrameFromPipe(t, c2); !ok || code != p2p.MsgSyncBlockChain {
		t.Fatalf("badPeer initial code=%#x ok=%v, want MsgSyncBlockChain", code, ok)
	}
	if code, _, ok := readAppFrameFromPipe(t, c4); !ok || code != p2p.MsgSyncBlockChain {
		t.Fatalf("goodPeer initial code=%#x ok=%v, want MsgSyncBlockChain", code, ok)
	}

	// Register sparePeer as handshaked after initial session join, then reject badPeer.
	h.mu.Lock()
	h.peers[sparePeer.ID()] = &peerState{peer: sparePeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20, helloHeadNum: 20}
	h.mu.Unlock()

	headID, _ := bc.BlockIDByNumber(6)
	lyingInv, _ := proto.Marshal(&corepb.ChainInventory{
		Ids:       []*corepb.ChainInventory_BlockId{{Hash: headID.Hash[:], Number: 6}},
		RemainNum: 0,
	})
	ss.HandleChainInventory(badPeer, lyingInv)

	// Drain disconnect frame sent to badPeer.
	if code, _, ok := readAppFrameFromPipe(t, c2); !ok || code != p2p.MsgDisconnect {
		t.Fatalf("expected MsgDisconnect to badPeer, ok=%v code=%#x", ok, code)
	}
	// Replacement sparePeer must be immediately joined and sent MsgSyncBlockChain.
	if code, _, ok := readAppFrameFromPipe(t, c6); !ok || code != p2p.MsgSyncBlockChain {
		t.Fatalf("expected replacement sparePeer to receive MsgSyncBlockChain, ok=%v code=%#x", ok, code)
	}
}
