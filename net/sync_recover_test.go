package net

import (
	gnet "net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/p2p"
	"google.golang.org/protobuf/proto"
)

// TestRecoverStalledFetchReRequestsInventory is the regression for the
// async-commit depth>2 lost wakeup: a syncing session whose peers have drained
// their fetch lists and parked on "waiting for local head" must re-request the
// next inventory window when the watchdog calls RecoverStalledFetch (the head
// has caught up by then). Before the fix the watchdog short-circuited on
// IsSyncing() and nothing re-armed the scheduler, so the session wedged forever
// with the peers still connected.
func TestRecoverStalledFetchReRequestsInventory(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "stalled-peer", false, nil)

	// A session marked syncing whose only peer is idle: it drained its fetch
	// list and is neither requesting (chainRequested=false) nor in flight —
	// the state the depth>2 lost wakeup leaves behind once the committed head
	// catches up but no event re-evaluates the scheduler.
	ss.mu.Lock()
	ss.syncing.Store(true)
	ps, added := ss.addPeerStateLocked(peer)
	ss.mu.Unlock()
	if !added || ps == nil {
		t.Fatal("failed to add peer to sync session")
	}

	ss.RecoverStalledFetch()

	ss.mu.Lock()
	rearmed := ps.chainRequested
	ss.mu.Unlock()
	if !rearmed {
		t.Fatal("RecoverStalledFetch did not re-request inventory for a parked peer")
	}
}

// TestRecoverStalledFetchNoopWhenNotSyncing confirms the watchdog re-kick is a
// no-op outside an active session: it must never start one.
func TestRecoverStalledFetchNoopWhenNotSyncing(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	ss.RecoverStalledFetch()

	if ss.IsSyncing() {
		t.Fatal("RecoverStalledFetch must not start a sync session when idle")
	}
}

func TestRecoverStalledFetchFinishesDrainedCompletedSession(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "completed-peer", false, nil)

	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.targetHeadNum.Store(bc.CurrentBlock().Number())
	ps, added := ss.addPeerStateLocked(peer)
	if !added || ps == nil {
		ss.mu.Unlock()
		t.Fatal("failed to add peer to sync session")
	}
	ps.done = true
	ss.mu.Unlock()

	ss.RecoverStalledFetch()

	if ss.IsSyncing() {
		t.Fatal("RecoverStalledFetch left a drained completed session active")
	}
}

// TestFillFetchSlotsRearmsOnWaitingForLocalHead covers the depth>2 lost-wakeup
// root cause: a peer that drained its fetch list while its last inventory tip is
// still ahead of our (commit-worker-lagged) head must arm a re-check timer, so
// it re-requests the next window once the head catches up instead of idling
// until the coarse watchdog poll.
func TestFillFetchSlotsRearmsOnWaitingForLocalHead(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "waiting-peer", false, nil)

	ss.mu.Lock()
	ss.syncing.Store(true)
	ps, _ := ss.addPeerStateLocked(peer)
	// Drained fetch list, last inventory tip ahead of our head: the peer must
	// wait for the local head to catch up before re-requesting.
	ps.lastInventoryNum = bc.CurrentBlock().Number() + 5
	out := ss.fillFetchSlotsLocked(time.Now())
	rearmed := ps.fetchDelayTimer != nil
	requested := ps.chainRequested
	// Stop the timer so it can't fire after the test.
	ss.syncing.Store(false)
	if ps.fetchDelayTimer != nil {
		ps.fetchDelayTimer.Stop()
	}
	ss.mu.Unlock()

	if len(out) != 0 {
		t.Fatalf("parked peer produced %d outbound requests, want 0", len(out))
	}
	if requested {
		t.Fatal("parked peer re-requested inventory while head was behind the inventory tip")
	}
	if !rearmed {
		t.Fatal("parked peer armed no re-check timer — recovery would wait for the watchdog")
	}
}

// TestPopBufferedSyncBatchUsesDrainCursor is the regression for the depth>2
// drain-cursor stall: when the committed head lags the applied tip (the cursor),
// popBufferedSyncBatchLocked must pop the next contiguous run from the cursor,
// not from CurrentBlock+1 (which names an already-imported, deleted entry and
// would break the drain after one batch).
func TestPopBufferedSyncBatchUsesDrainCursor(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.initSessionLocked(time.Now())
	head := bc.CurrentBlock().Number()
	// Simulate async-commit depth>2 lag: 50 blocks applied (cursor at head+50)
	// while the committed head is still `head`.
	ss.syncedTipNum = head + 50
	// A stale entry at CurrentBlock+1 that a committed-head cursor would pop
	// first, plus the real next run past the drain cursor.
	stale := stubBlock(int64(head+1), bc.CurrentBlock().Hash())
	ss.blockBuffer[head+1] = syncdl.BufferedBlock{Hash: stale.Hash(), Num: head + 1}
	ss.bufferedHash[stale.Hash()] = struct{}{}
	for n := head + 51; n <= head+53; n++ {
		b := stubBlock(int64(n), tcommon.Hash{byte(n), byte(n >> 8)})
		ss.blockBuffer[n] = syncdl.BufferedBlock{Hash: b.Hash(), Num: n}
		ss.bufferedHash[b.Hash()] = struct{}{}
	}

	batch := ss.popBufferedSyncBatchLocked(time.Now())

	if len(batch.Buffered) != 3 {
		t.Fatalf("popped %d blocks, want 3 from the drain cursor", len(batch.Buffered))
	}
	if batch.Buffered[0].Num != head+51 {
		t.Fatalf("first popped = #%d, want #%d (cursor+1, not CurrentBlock+1)", batch.Buffered[0].Num, head+51)
	}
	if _, ok := ss.blockBuffer[head+1]; !ok {
		t.Fatal("stale entry at CurrentBlock+1 was popped — cursor ignored the async-commit lag")
	}
	if ss.syncedTipNum != head+53 {
		t.Fatalf("drain cursor = %d, want %d (advanced past the popped run)", ss.syncedTipNum, head+53)
	}
}

// TestPopBufferedSyncBatchTracksCommittedHeadWhenNotAhead confirms the cursor
// degrades to CurrentBlock+1 when async commit is off (the cursor is not ahead),
// so that path is unchanged.
func TestPopBufferedSyncBatchTracksCommittedHeadWhenNotAhead(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.initSessionLocked(time.Now()) // syncedTipNum == CurrentBlock after init
	head := bc.CurrentBlock().Number()
	b1 := stubBlock(int64(head+1), bc.CurrentBlock().Hash())
	ss.blockBuffer[head+1] = syncdl.BufferedBlock{Hash: b1.Hash(), Num: head + 1}
	ss.bufferedHash[b1.Hash()] = struct{}{}

	batch := ss.popBufferedSyncBatchLocked(time.Now())

	if len(batch.Buffered) != 1 || batch.Buffered[0].Num != head+1 {
		t.Fatalf("async-off: expected to pop #%d, got %d blocks", head+1, len(batch.Buffered))
	}
}

// TestDrainResetsWedgedIdleForkSession covers the multi-peer 3-way fork race
// observed in live 4-SR mixed clusters: a peer parks in DrainedPeerWaitLocalHead
// (lastInventoryNum > currentHead) after blockPath blocked its competing-branch
// ancestors, leaving zero buffered/in-flight/queued work anywhere. EmptyDrain
// must reset the wedged session so a fresh sync starts with a clean blockPath.
func TestDrainResetsWedgedIdleForkSession(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "wedged-fork-peer", false, nil)

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.targetHeadNum.Store(bc.CurrentBlock().Number() + 4)
	ps, _ := ss.addPeerStateLocked(peer)
	ps.lastInventoryNum = bc.CurrentBlock().Number() + 4
	ss.mu.Unlock()

	ss.drainBufferedBlocks()

	if ss.IsSyncing() {
		t.Fatal("wedged idle fork session stayed syncing=true with zero in-flight or buffered work")
	}
	if ss.IsPaused() {
		t.Fatal("wedged idle fork session should reset cleanly rather than entering sticky pause")
	}
}

// TestDrainPrunesStaleBufferedBlockAtOrBelowHeadAndFinishes reproduces the
// 2026-12-06 live mainnet deadlock: a concurrent gossip/fork insert advances
// CurrentBlock past an already-buffered sync block height, stranding 1 entry at
// <= head in ss.blockBuffer. Previously that single stale block held
// BlockBufferLen==1 forever, preventing ShouldFinish and isWedgedIdleSessionLocked
// while pinning remain=1 and syncing=true for hours.
func TestDrainPrunesStaleBufferedBlockAtOrBelowHeadAndFinishes(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 5; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	ss := NewSyncService(bc, nil)
	var completed atomic.Int32
	ss.AddSyncCompleteHook(func() { completed.Add(1) })

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "done-peer", false, nil)

	staleBlock := bc.GetBlockByNumber(4)
	if staleBlock == nil {
		t.Fatal("missing canonical block #4")
	}
	rawStale, err := proto.Marshal(staleBlock.Proto())
	if err != nil {
		t.Fatalf("marshal block #4: %v", err)
	}
	if err := rawdb.WriteSyncStagedBlock(bc.DB(), staleBlock); err != nil {
		t.Fatalf("stage block #4: %v", err)
	}

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.targetHeadNum.Store(5)
	ps, _ := ss.addPeerStateLocked(peer)
	ps.done = true
	ss.blockBuffer[4] = syncdl.BufferedBlock{Raw: rawStale, Hash: staleBlock.Hash(), Num: 4, Peer: peer}
	ss.bufferedHash[staleBlock.Hash()] = struct{}{}
	ss.bufferedBytes = int64(len(rawStale))
	ss.blockPath, _ = ss.blockPath.Reserve(staleBlock.ID())
	ss.mu.Unlock()

	if st := ss.Status(); !st.Active || st.Remaining != 1 || st.BufferedBlocks != 1 {
		t.Fatalf("precondition status = %+v, want active=true remain=1 buffered=1", st)
	}

	ss.RecoverStalledFetch()

	if ss.IsSyncing() {
		t.Fatal("sync session remained wedged with stale <=head block in blockBuffer")
	}
	if ss.IsPaused() {
		t.Fatal("stale <=head block recovery should finish cleanly, not pause")
	}
	if completed.Load() != 1 {
		t.Fatalf("sync complete hook calls = %d, want 1", completed.Load())
	}
	if st := ss.Status(); st.BufferedBlocks != 0 || st.BufferedBytes != 0 || st.Remaining != 0 {
		t.Fatalf("post-recovery status = %+v, want buffered=0 bytes=0 remain=0", st)
	}
	if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), 4); err != nil || ok {
		t.Fatalf("stale staged block #4 after recovery ok=%v err=%v, want deleted", ok, err)
	}
}

// TestDrainResetsWedgedGapOrphanedBlockBuffer verifies that an active sync
// session whose peers are all idle/done while a gap-orphaned block (> head+1)
// sits in ss.blockBuffer cleanly resets and clears staged bodies rather than
// wedging forever at remain=1.
func TestDrainResetsWedgedGapOrphanedBlockBuffer(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 3; i++ {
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
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.88:18888", false, h)
	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:      peer,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   3, // lagging/at local head -> no BestSyncCandidate
	}
	h.mu.Unlock()

	orphan := stubBlock(5, tcommon.Hash{0xde, 0xad}) // #4 missing -> gap orphan
	rawOrphan, err := proto.Marshal(orphan.Proto())
	if err != nil {
		t.Fatalf("marshal orphan: %v", err)
	}
	if err := rawdb.WriteSyncStagedBlock(bc.DB(), orphan); err != nil {
		t.Fatalf("stage orphan #5: %v", err)
	}

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.targetHeadNum.Store(5)
	ps, _ := ss.addPeerStateLocked(peer)
	ps.done = true
	ss.blockBuffer[5] = syncdl.BufferedBlock{Raw: rawOrphan, Hash: orphan.Hash(), Num: 5, Peer: peer}
	ss.bufferedHash[orphan.Hash()] = struct{}{}
	ss.bufferedBytes = int64(len(rawOrphan))
	ss.blockPath, _ = ss.blockPath.Reserve(orphan.ID())
	ss.mu.Unlock()

	ss.RecoverStalledFetch()

	if ss.IsSyncing() {
		t.Fatal("gap-orphaned blockBuffer session stayed syncing=true with no peer ahead of head")
	}
	if ss.IsPaused() {
		t.Fatal("gap-orphaned reset must not enter sticky pause")
	}
	if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), 5); err != nil || ok {
		t.Fatalf("orphaned staged block #5 after wedged reset ok=%v err=%v, want deleted", ok, err)
	}
}

// TestConcurrentFinishSyncEmitsSingleCompletion ensures concurrent callers
// finishing the same sync session do not double-reset or emit duplicate
// completion hooks/logs.
func TestConcurrentFinishSyncEmitsSingleCompletion(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	var completions atomic.Int32
	ss.AddSyncCompleteHook(func() { completions.Add(1) })

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ss.finishSync()
		}()
	}
	wg.Wait()
	ss.waitForFinish()

	if got := completions.Load(); got != 1 {
		t.Fatalf("sync complete hook calls = %d, want 1", got)
	}
	if ss.IsSyncing() {
		t.Fatal("expected syncing=false after concurrent finishSync")
	}
}
