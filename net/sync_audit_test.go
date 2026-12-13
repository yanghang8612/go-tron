package net

import (
	"errors"
	stdnet "net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// TestNET03_SinglePeerFetchTimeoutDisconnectsForRecycle verifies that when a
// sole sync peer has lastRemoteSyncTip > localHead and times out mid-fetch,
// onFetchTimeout disconnects it with ReasonCode_TIME_OUT so the TCP connection
// recycles instead of permanently deadlocking behind canSendFreshSyncChain.
func TestNET03_SinglePeerFetchTimeoutDisconnectsForRecycle(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "sole-sync-peer:18888", false, h)
	peer.Start()
	defer peer.Stop()

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:              peer,
		connState:         peerStateHandshaked,
		rl:                p2p.NewRateLimiter(),
		headNum:           500,
		lastRemoteSyncTip: 500,
	}
	h.mu.Unlock()

	missing := types.BlockID{Hash: tcommon.Hash{0x11}, Num: 1}
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps, _ := ss.addPeerStateLocked(peer)
	ps.inflight = 1
	ps.fetchSeq = 3
	ps.pending[missing.Hash] = missing.Num
	ps.pendingIDs[missing.Hash] = missing
	ss.requested[missing.Hash] = peer.ID()
	ss.mu.Unlock()

	ss.onFetchTimeout(3, peer.ID())

	if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_TIME_OUT {
		t.Fatalf("sole-peer fetch timeout disconnect reason = %v, want TIME_OUT", got)
	}
	if ss.IsSyncing() {
		t.Fatal("expected sync session to reset after sole peer timeout")
	}

	// Reconnect sole peer on a fresh TCP connection (same ID): lastRemoteSyncTip
	// is cleared on the new connection, StartSync succeeds, and block #1 imports!
	h.OnPeerDisconnected(peer)
	r1, r2 := stdnet.Pipe()
	defer r2.Close()
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := r2.Read(buf); err != nil {
				return
			}
		}
	}()
	reconn := p2p.NewPeer(r1, peer.ID(), false, h)
	reconn.Start()
	defer reconn.Stop()
	h.mu.Lock()
	h.peers[reconn.ID()] = &peerState{
		peer:      reconn,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   500,
	}
	h.mu.Unlock()

	if !h.canSendFreshSyncChain(reconn, 0) {
		t.Fatal("reconnected sole peer still blocked by prior connection's lastRemoteSyncTip")
	}
	ss.StartSyncWithReason(reconn, "sole-peer-reconnect")
	if !ss.IsSyncPeer(reconn.ID()) {
		t.Fatal("reconnected sole peer failed to start fresh sync session")
	}
	b1 := stubBlock(1, bc.CurrentBlock().Hash())
	invPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{
			{Hash: bc.CurrentBlock().Hash().Bytes(), Number: 0},
			{Hash: b1.Hash().Bytes(), Number: 1},
		},
		RemainNum: 0,
	})
	ss.HandleChainInventory(reconn, invPayload)
	if !ss.HandleRawBlock(reconn, rawOf(t, b1)) {
		t.Fatal("reconnected sole peer block #1 was not consumed")
	}
	if got := bc.CurrentBlock().Number(); got != 1 {
		t.Fatalf("canonical head after reconnected sole peer sync = %d, want 1", got)
	}
}

// TestNET03_MultiPeerSyncChainTimeoutCooldownAndEscalation verifies that a peer
// timing out on SYNC_BLOCK_CHAIN enters exponential cooldown (excluded by
// SyncCandidates/BestSyncCandidate) and disconnects with TIME_OUT on repeated
// consecutive timeouts, while successful sync progress resets the counter.
func TestNET03_MultiPeerSyncChainTimeoutCooldownAndEscalation(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	hung := p2p.NewPeer(c1, "hung-peer:18888", false, h)
	hung.Start()
	defer hung.Stop()

	d1, d2 := stdnet.Pipe()
	defer d2.Close()
	healthy := p2p.NewPeer(d1, "healthy-peer:18888", false, h)
	healthy.Start()
	defer healthy.Stop()

	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := d2.Read(buf); err != nil {
				return
			}
		}
	}()

	h.mu.Lock()
	h.peers[hung.ID()] = &peerState{
		peer:      hung,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   200,
	}
	h.peers[healthy.ID()] = &peerState{
		peer:      healthy,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   150,
	}
	h.mu.Unlock()

	// 1st SYNC_BLOCK_CHAIN timeout: excluded by cooldown, NOT yet disconnected.
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps, _ := ss.addPeerStateLocked(hung)
	ps.chainRequested = true
	ps.fetchSeq = 1
	ss.mu.Unlock()

	ss.onFetchTimeout(1, hung.ID())

	// Failover should have immediately picked healthy (excluding hung).
	if !ss.IsSyncPeer(healthy.ID()) {
		t.Fatal("expected failover to immediately pick healthy peer instead of hung peer")
	}
	// Reset healthy's 400ms SYNC_BLOCK_CHAIN spacing while hung remains in its 30s cooldown.
	h.mu.Lock()
	h.peers[healthy.ID()].lastSyncChainSentAt = time.Time{}
	h.mu.Unlock()

	// Hung peer must be excluded from SyncCandidates and BestSyncCandidate during 30s cooldown.
	cands := h.SyncCandidates(nil, 10)
	for _, p := range cands {
		if p == hung {
			t.Fatal("timed-out peer still returned by SyncCandidates during 30s cooldown")
		}
	}
	if best := h.BestSyncCandidate(nil); best != healthy {
		t.Fatalf("BestSyncCandidate = %v, want healthy peer during hung peer cooldown", best)
	}

	// Simulate cooldown expiry then 2nd consecutive timeout -> must disconnect with TIME_OUT.
	h.mu.Lock()
	h.peers[hung.ID()].syncCooldownUntil = time.Time{}
	h.mu.Unlock()

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps2, _ := ss.addPeerStateLocked(hung)
	ps2.chainRequested = true
	ps2.fetchSeq = 2
	ss.mu.Unlock()

	ss.onFetchTimeout(2, hung.ID())
	if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_TIME_OUT {
		t.Fatalf("repeated timeout disconnect reason = %v, want TIME_OUT", got)
	}

	// Healthy peer progress resets timeout counter.
	h.mu.Lock()
	h.peers[healthy.ID()].lastSyncChainSentAt = time.Time{}
	h.mu.Unlock()
	now := time.Now()
	if disc, timeouts, _ := h.recordSyncTimeout(healthy, 0, now); disc || timeouts != 1 {
		t.Fatalf("healthy 1st timeout = (%v, %d), want (false, 1)", disc, timeouts)
	}
	if h.canSendFreshSyncChain(healthy, 0) {
		t.Fatal("expected healthy peer to be blocked during sync timeout cooldown")
	}
	h.resetSyncTimeout(healthy)
	if !h.canSendFreshSyncChain(healthy, 0) {
		t.Fatal("resetSyncTimeout did not clear peer sync cooldown")
	}
}

// TestNET08_ForkBlockDrainLifecycleLostWakeupAndStop verifies:
// (a) triggerDrain after Stop() does not run synchronous drainBufferedBlocks,
// (b) concurrent fork-block triggers + Stop() join cleanly under -race,
// (c) second fork block queued while forkDrainRunning is active is not lost.
func TestNET08_ForkBlockDrainLifecycleLostWakeupAndStop(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	// (a) triggerDrain after Stop() must return immediately without running drain.
	ss.Stop()
	// Put a block in buffer manually; if triggerDrain ran synchronously, it would touch it.
	b1 := stubBlock(1, bc.CurrentBlock().Hash())
	ss.mu.Lock()
	ss.ensureSessionMapsLocked()
	ss.syncing.Store(true)
	ss.blockBuffer[1] = syncdl.BufferedBlock{Raw: rawOf(t, b1), Hash: b1.Hash(), Num: 1}
	ss.mu.Unlock()
	ss.triggerDrain()
	if bc.CurrentBlock().Number() != 0 {
		t.Fatalf("head = %d after post-Stop triggerDrain, want 0", bc.CurrentBlock().Number())
	}

	// (b) Deterministic lost-wakeup test: pause the fork-drain worker via
	// testAfterForkDrainScan AFTER its empty scan and BEFORE it re-locks forkMu
	// to exit, enqueue f1+f2 in that exact window, release the barrier, and
	// verify the worker re-scans and drains both blocks without losing wakeup.
	bc2 := makeTestChain(t)
	ss2 := NewSyncService(bc2, nil)
	defer ss2.Stop()
	f1 := stubBlock(1, bc2.CurrentBlock().Hash())
	f2 := stubBlock(2, f1.Hash())

	afterScan := make(chan struct{})
	releaseScan := make(chan struct{})
	var scanOnce sync.Once
	scanHook := func() {
		scanOnce.Do(func() {
			close(afterScan)
			<-releaseScan
		})
	}
	ss2.testAfterForkDrainScan.Store(&scanHook)

	// Start worker with an empty forkBlocks map so its first scan returns 0.
	ss2.triggerForkBlockDrain()
	select {
	case <-afterScan:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fork-drain post-scan barrier")
	}

	// Enqueue f1 and f2 right inside the exit window and call triggerForkBlockDrain.
	ss2.forkMu.Lock()
	ss2.forkBlocks = map[tcommon.Hash]bufferedForkBlock{
		f1.Hash(): {block: f1},
		f2.Hash(): {block: f2},
	}
	ss2.forkMu.Unlock()
	ss2.triggerForkBlockDrain()
	close(releaseScan)

	if !waitUntil(3*time.Second, func() bool {
		return bc2.CurrentBlock().Number() == 2
	}) {
		t.Fatalf("fork block drain lost wakeup in post-scan exit window: head = %d, want 2", bc2.CurrentBlock().Number())
	}

	// (c) Stress concurrent triggerForkBlockDrain + Stop under -race.
	bc3 := makeTestChain(t)
	ss3 := NewSyncService(bc3, nil)
	ss3.Start()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				ss3.triggerForkBlockDrain()
			}
		}(i)
	}
	ss3.Stop()
	wg.Wait()
}

// TestNET09_StartSyncAndTimersDoNotOutliveStop races StartSyncWithReason and
// timer callbacks against SyncService.Stop() under -race.
func TestNET09_StartSyncAndTimersDoNotOutliveStop(t *testing.T) {
	for iter := 0; iter < 5; iter++ {
		bc := makeTestChain(t)
		h := NewTronHandler(bc, txpool.New(), nil)
		ss := NewSyncService(bc, h)
		h.SetSyncService(ss)
		ss.fetchTimeout = 2 * time.Millisecond
		ss.Start()

		c1, c2 := stdnet.Pipe()
		go func() {
			buf := make([]byte, 4096)
			for {
				if _, err := c2.Read(buf); err != nil {
					return
				}
			}
		}()
		peer := p2p.NewPeer(c1, "stop-race-peer:18888", false, h)
		peer.Start()
		h.mu.Lock()
		h.peers[peer.ID()] = &peerState{
			peer:      peer,
			connState: peerStateHandshaked,
			rl:        p2p.NewRateLimiter(),
			headNum:   100,
		}
		h.mu.Unlock()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				ss.StartSyncWithReason(peer, "race")
			}
		}()
		go func() {
			defer wg.Done()
			time.Sleep(time.Millisecond)
			ss.Stop()
		}()
		wg.Wait()

		if ss.IsSyncing() {
			t.Fatalf("iter %d: StartSyncWithReason activated session after Stop()", iter)
		}
		peer.Stop()
		c2.Close()
		h.Stop()
	}

	// Deterministic Stop() join barrier for: (a) already-fired fetch + delay
	// timer callbacks, (b) already-admitted StartSyncWithReason in post-lock
	// dispatch, and (c) paused-state guard in onFetchTimeoutBound.
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	peer, closePeer := testPeer(t, "stop-join-peer:18888")
	defer closePeer()
	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 100}
	h.mu.Unlock()

	cbEntered := make(chan struct{}, 2)
	cbRelease := make(chan struct{})
	go ss.runTimerCallback(func() {
		cbEntered <- struct{}{}
		<-cbRelease
	})
	go ss.runTimerCallback(func() {
		cbEntered <- struct{}{}
		<-cbRelease
	})

	startEntered := make(chan struct{})
	startRelease := make(chan struct{})
	var startOnce sync.Once
	blockSend := func(p *p2p.Peer, code byte, _ []byte) bool {
		if code == p2p.MsgSyncBlockChain {
			startOnce.Do(func() {
				close(startEntered)
				<-startRelease
			})
		}
		return true
	}
	prevHook := testPeerTrySendHook.Swap(&blockSend)
	defer testPeerTrySendHook.Store(prevHook)

	startDone := make(chan struct{})
	go func() {
		defer close(startDone)
		ss.StartSyncWithReason(peer, "join-barrier")
	}()

	for range 2 {
		select {
		case <-cbEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for timer callbacks to enter barrier")
		}
	}
	select {
	case <-startEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for StartSyncWithReason to enter post-lock dispatch barrier")
	}

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		ss.Stop()
	}()
	select {
	case <-stopDone:
		t.Fatal("Stop() returned before in-flight timer callbacks and StartSyncWithReason exited")
	case <-time.After(50 * time.Millisecond):
	}

	close(cbRelease)
	select {
	case <-stopDone:
		t.Fatal("Stop() returned before admitted StartSyncWithReason finished dispatch")
	case <-time.After(50 * time.Millisecond):
	}

	close(startRelease)
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop() did not finish after callbacks and StartSyncWithReason exited")
	}
	<-startDone

	// Verify onFetchTimeoutBound is a no-op when sync is paused.
	bcP := makeTestChain(t)
	ssP := NewSyncService(bcP, nil)
	defer ssP.Stop()
	pP, closeP := testPeer(t, "paused-timeout-peer:18888")
	defer closeP()
	ssP.mu.Lock()
	ssP.initSessionLocked(time.Now())
	psP, _ := ssP.addPeerStateLocked(pP)
	psP.inflight = 1
	ssP.armPeerFetchTimerLocked(psP)
	genP, seqP := ssP.sessionGen, psP.fetchSeq
	ssP.mu.Unlock()
	ssP.pause.Enter(1, errors.New("paused"))
	ssP.onFetchTimeoutBound(genP, psP, seqP, pP.ID())
	ssP.mu.Lock()
	stillPresent := ssP.peers[pP.ID()] == psP
	ssP.mu.Unlock()
	if !stillPresent {
		t.Fatal("onFetchTimeoutBound mutated peer state while paused")
	}
}

// TestNET11_StaleFetchChainReconnectAndDelayTimersIgnored verifies:
// (a) already-fired chain timer after HandleChainInventory completes is ignored,
// (b) old peer timeout firing after same-ID reconnect does not kill new peer,
// (c) stale delay timer firing after re-arm does not clear newer fetchDelayTimer.
func TestNET11_StaleFetchChainReconnectAndDelayTimersIgnored(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	ss.fetchTimeout = time.Hour

	p1, close1 := testPeer(t, "same-id-peer:18888")
	defer close1()
	p2, close2 := testPeer(t, "same-id-peer:18888")
	defer close2()

	// (a) Chain timer fires right after HandleChainInventory clears chainRequested.
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps1, _ := ss.addPeerStateLocked(p1)
	ps1.chainRequested = true
	ps1.chainRequestHead = 0
	ss.armPeerChainTimerLocked(ps1)
	staleGen := ss.sessionGen
	staleSeq := ps1.fetchSeq
	ss.mu.Unlock()

	invPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{
			{Hash: bc.CurrentBlock().Hash().Bytes(), Number: 0},
			{Hash: tcommon.Hash{0xaa}.Bytes(), Number: 1},
		},
		RemainNum: 5,
	})
	ss.HandleChainInventory(p1, invPayload)

	// Now deliver the already-fired stale chain timeout callback.
	ss.onFetchTimeoutBound(staleGen, ps1, staleSeq, p1.ID())
	if !ss.IsSyncPeer(p1.ID()) {
		t.Fatal("stale chain timer killed healthy peer whose HandleChainInventory already completed")
	}

	// (b) Same-ID reconnect replaces syncPeerState with p2 (fresh fetchSeq=1).
	// Old timer from p1 (same peerID, same fetchSeq=1!) must NOT kill p2!
	ss.mu.Lock()
	oldGen := ss.sessionGen
	ss.removePeerStateLocked(p1.ID(), false)
	ps2, _ := ss.addPeerStateLocked(p2)
	ps2.inflight = 1
	ps2.fetchSeq = staleSeq // deliberately collide sequence number!
	ss.armPeerFetchTimerLocked(ps2)
	newSeq := ps2.fetchSeq
	wantTimer := ps2.fetchTimer
	wantDeadline := ps2.fetchDeadline
	ss.mu.Unlock()

	ss.onFetchTimeoutBound(oldGen, ps1, newSeq, p2.ID())
	ss.mu.Lock()
	alive := ss.peers[p2.ID()] == ps2
	gotSeq := ps2.fetchSeq
	gotTimer := ps2.fetchTimer
	gotDeadline := ps2.fetchDeadline
	ss.mu.Unlock()
	if !alive || gotSeq != newSeq || gotTimer != wantTimer || !gotDeadline.Equal(wantDeadline) {
		t.Fatalf("stale timer from prior peer instance mutated replacement peer: alive=%v seq=%d/%d timerSame=%v deadlineSame=%v",
			alive, gotSeq, newSeq, gotTimer == wantTimer, gotDeadline.Equal(wantDeadline))
	}

	// (c) Stale delay timer firing after re-arm must not clear newer fetchDelayTimer.
	ss.mu.Lock()
	ss.armPeerDelayTimerLocked(ps2, time.Hour)
	oldDelaySeq := ps2.delaySeq
	ss.armPeerDelayTimerLocked(ps2, time.Hour)
	newerTimer := ps2.fetchDelayTimer
	ss.mu.Unlock()

	ss.onPeerFetchReadyBound(oldGen, ps2, oldDelaySeq, p2.ID())
	ss.mu.Lock()
	stillArmed := ps2.fetchDelayTimer == newerTimer && newerTimer != nil
	ss.doReset()
	ss.mu.Unlock()
	if !stillArmed {
		t.Fatal("stale delay timer callback cleared newer fetchDelayTimer")
	}
}

// TestNET14_SyncTrySendDropRollsBackFetchAndChainState verifies that dropped
// MsgFetchInvData and MsgSyncBlockChain frames roll back in-flight tracking and
// requeue batches without leaving phantom inflight/remoteSyncFetched state.
func TestNET14_SyncTrySendDropRollsBackFetchAndChainState(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()

	peer, closePeer := testPeer(t, "drop-sync-peer:18888")
	defer closePeer()
	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:      peer,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   100,
	}
	h.mu.Unlock()

	var droppedCodes []byte
	var hookMu sync.Mutex
	hook := func(p *p2p.Peer, code byte, payload []byte) bool {
		hookMu.Lock()
		droppedCodes = append(droppedCodes, code)
		hookMu.Unlock()
		return false
	}
	testPeerTrySendHook.Store(&hook)
	defer testPeerTrySendHook.Store(nil)

	// 1. Dropped sendFetchBlocks must roll back pending, requestedHashes, ss.requested, inflight, and requeue to retryList.
	bid := types.BlockID{Hash: tcommon.Hash{0x42}, Num: 1}
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps, _ := ss.addPeerStateLocked(peer)
	ps.inflight = 1
	ps.pending[bid.Hash] = bid.Num
	ps.pendingIDs[bid.Hash] = bid
	ps.requestedHashes[bid.Hash] = bid.Num
	ss.requested[bid.Hash] = peer.ID()
	ss.armPeerFetchTimerLocked(ps)
	ss.mu.Unlock()

	ss.sendFetchBlocks(peer, []types.BlockID{bid})

	ss.mu.Lock()
	if ps.inflight != 0 || len(ps.pending) != 0 || len(ps.requestedHashes) != 0 || len(ss.requested) != 0 {
		ss.mu.Unlock()
		t.Fatalf("failed sendFetchBlocks leaked state: inflight=%d pending=%d reqHashes=%d requested=%d",
			ps.inflight, len(ps.pending), len(ps.requestedHashes), len(ss.requested))
	}
	if len(ss.retryList) != 1 || ss.retryList[0] != bid {
		ss.mu.Unlock()
		t.Fatalf("retryList = %+v, want [%+v]", ss.retryList, bid)
	}
	if ps.fetchTimer != nil {
		ss.mu.Unlock()
		t.Fatal("fetchTimer remained armed after sendFetchBlocks rollback")
	}
	ss.mu.Unlock()
	if h.hasRemoteSyncFetched(peer, bid.Hash) {
		t.Fatal("dropped sendFetchBlocks recorded remoteSyncFetched")
	}

	// 2. Dropped sendSyncBlockChain must roll back chainRequested and not set lastSyncChainSentAt.
	ss.mu.Lock()
	ps.chainRequested = true
	ps.chainRequestHead = 0
	ss.armPeerChainTimerLocked(ps)
	ss.mu.Unlock()

	ss.sendSyncBlockChain(peer)

	ss.mu.Lock()
	if ps.chainRequested || ps.fetchTimer != nil {
		ss.mu.Unlock()
		t.Fatalf("dropped sendSyncBlockChain left chainRequested=%v fetchTimer=%v", ps.chainRequested, ps.fetchTimer != nil)
	}
	ss.mu.Unlock()
	h.mu.RLock()
	sentAt := h.peers[peer.ID()].lastSyncChainSentAt
	h.mu.RUnlock()
	if !sentAt.IsZero() {
		t.Fatalf("dropped sendSyncBlockChain recorded lastSyncChainSentAt=%v", sentAt)
	}

	// 3. Real StartSyncWithReason with failed initial SYNC_BLOCK_CHAIN must NOT
	// set initialSyncRequested or quarantine peer on disconnect; once retry
	// succeeds, a subsequent silent disconnect DOES quarantine peer.
	srv := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0"}, h)
	h.SetServer(srv)
	pInit, closeInit := testPeer(t, "127.0.0.1:1")
	defer closeInit()
	h.mu.Lock()
	h.peers[pInit.ID()] = &peerState{peer: pInit, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 100}
	h.mu.Unlock()
	ss.mu.Lock()
	ss.doReset()
	ss.mu.Unlock()

	ss.StartSyncWithReason(pInit, "initial-drop-test")
	ss.mu.Lock()
	psInit := ss.peers[pInit.ID()]
	initReqAfterDrop := psInit != nil && psInit.initialSyncRequested
	chainReqAfterDrop := psInit != nil && psInit.chainRequested
	ss.mu.Unlock()
	if initReqAfterDrop || chainReqAfterDrop {
		t.Fatalf("failed initial StartSyncWithReason set initialSyncRequested=%v chainRequested=%v, want false/false", initReqAfterDrop, chainReqAfterDrop)
	}
	ss.PeerDisconnected(pInit)
	if err := srv.AddPeer(pInit.ID()); err != nil && strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("peer was falsely quarantined after unsent initial SYNC_BLOCK_CHAIN: %v", err)
	}

	// Now allow retry send to succeed -> initialSyncRequested becomes true -> silent disconnect quarantines peer.
	allowAll := func(_ *p2p.Peer, _ byte, _ []byte) bool { return true }
	testPeerTrySendHook.Store(&allowAll)
	ss.StartSyncWithReason(pInit, "initial-retry-success")
	ss.mu.Lock()
	psRetry := ss.peers[pInit.ID()]
	initReqAfterRetry := psRetry != nil && psRetry.initialSyncRequested
	ss.mu.Unlock()
	if !initReqAfterRetry {
		t.Fatal("successful initial SYNC_BLOCK_CHAIN retry did not set initialSyncRequested=true")
	}
	ss.PeerDisconnected(pInit)
	if err := srv.AddPeer(pInit.ID()); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("expected silent disconnect after delivered initial SYNC_BLOCK_CHAIN to quarantine peer, got err=%v", err)
	}

	// 4. Stale outboundSyncRequest from session 1 failing AFTER session 2 started
	// with the same peer and same block hash must NOT cancel session 2's request!
	testPeerTrySendHook.Store(&hook)
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	gen1 := ss.sessionGen
	ps1, _ := ss.addPeerStateLocked(peer)
	ps1.chainSeq = 1
	staleChainReq := outboundSyncRequest{peer: peer, peerState: ps1, sessionGen: gen1, reqSeq: 1, chain: true}
	staleFetchReq := outboundSyncRequest{peer: peer, peerState: ps1, sessionGen: gen1, reqSeq: 1, blocks: []types.BlockID{bid}}

	// Advance to session 2 with the exact same peer and identical pending hash + chain request.
	ss.initSessionLocked(time.Now())
	ps2, _ := ss.addPeerStateLocked(peer)
	ps2.chainRequested = true
	ps2.chainSeq = 1
	ps2.inflight = 1
	ps2.pending[bid.Hash] = bid.Num
	ps2.pendingIDs[bid.Hash] = bid
	ps2.pendingReqSeq[bid.Hash] = 1
	ps2.requestedHashes[bid.Hash] = bid.Num
	ss.requested[bid.Hash] = peer.ID()
	ss.mu.Unlock()

	ss.sendSyncBlockChainForReq(staleChainReq)
	ss.sendFetchBlocksReq(staleFetchReq)

	ss.mu.Lock()
	stillPending := ps2.inflight == 1 && ps2.pending[bid.Hash] == bid.Num && ps2.chainRequested
	ss.mu.Unlock()
	if !stillPending {
		t.Fatal("stale session-1 outboundSyncRequest rollback cancelled session-2 request state")
	}
}

// TestNET17_HandleChainInventoryStopHeightDoesNotBanHonestPeer verifies that
// --sync.stop-at truncation happens AFTER circularity & dishonest-peer checks.
func TestNET17_HandleChainInventoryStopHeightDoesNotBanHonestPeer(t *testing.T) {
	bc := makeChainWithBlocks(t, 100)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	ss.SetStopAtHeight(105)

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "honest-stop-peer:18888", false, h)
	peer.Start()
	defer peer.Stop()

	// Drain outbound FETCH_INV_DATA frames cleanly.
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := c2.Read(buf); err != nil {
				return
			}
		}
	}()

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:         peer,
		connState:    peerStateHandshaked,
		rl:           p2p.NewRateLimiter(),
		headNum:      110,
		helloHeadNum: 110,
	}
	h.mu.Unlock()

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps, _ := ss.addPeerStateLocked(peer)
	ps.chainRequested = true
	ps.chainRequestHead = 100
	ps.chainRequestAt = time.Now()
	ss.mu.Unlock()

	// Build honest CHAIN_INVENTORY [100..110], RemainNum=0.
	invIDs := make([]*corepb.ChainInventory_BlockId, 0, 11)
	head100 := bc.CurrentBlock()
	invIDs = append(invIDs, &corepb.ChainInventory_BlockId{Hash: head100.Hash().Bytes(), Number: 100})
	for n := int64(101); n <= 110; n++ {
		var hBytes [32]byte
		hBytes[31] = byte(n)
		invIDs = append(invIDs, &corepb.ChainInventory_BlockId{Hash: hBytes[:], Number: n})
	}
	payload, _ := proto.Marshal(&corepb.ChainInventory{Ids: invIDs, RemainNum: 0})

	ss.HandleChainInventory(peer, payload)

	// Peer must NOT be disconnected/marked closing, and ONLY 101..105 may be fetched/queued.
	h.mu.RLock()
	closing := h.peers[peer.ID()].closing.Load()
	h.mu.RUnlock()
	if closing {
		t.Fatal("honest peer was falsely disconnected/banned when inventory tip exceeded stopHeight")
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if !ss.syncing.Load() || ss.peers[peer.ID()] == nil {
		t.Fatal("honest peer was unexpectedly dropped from sync session")
	}
	totalScheduled := len(ps.fetchList) + len(ps.pendingIDs)
	if totalScheduled != 5 {
		t.Fatalf("scheduled blocks = %d (fetchList=%d pending=%d), want 5 (101..105)", totalScheduled, len(ps.fetchList), len(ps.pendingIDs))
	}
	for _, bid := range ps.fetchList {
		if bid.Num < 101 || bid.Num > 105 {
			t.Fatalf("unexpected block #%d in fetchList (stopAt=105)", bid.Num)
		}
	}
	for _, bid := range ps.pendingIDs {
		if bid.Num < 101 || bid.Num > 105 {
			t.Fatalf("unexpected block #%d in pendingIDs (stopAt=105)", bid.Num)
		}
	}
}

// TestNET18_DrainBufferedBlocksOnceRespectsStopAtHeight verifies end-to-end
// drainBufferedBlocksOnce stops strictly at --sync.stop-at without executing
// persisted staged blocks beyond stopHeight.
func TestNET18_DrainBufferedBlocksOnceRespectsStopAtHeight(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	defer ss.Stop()

	// Stage 10 contiguous blocks on disk (1..10).
	parent := bc.CurrentBlock().Hash()
	for n := int64(1); n <= 10; n++ {
		blk := stubBlock(n, parent)
		if res := rawdb.WriteSyncStagedBlockRawAndProgress(bc.DB(), blk, rawOf(t, blk)); res.StageError != nil {
			t.Fatalf("stage block %d: %v", n, res.StageError)
		}
		parent = blk.Hash()
	}

	ss.SetStopAtHeight(5)
	ss.mu.Lock()
	if !ss.initSessionLocked(time.Now()) {
		ss.mu.Unlock()
		t.Fatal("initSessionLocked failed")
	}
	ss.mu.Unlock()

	ss.drainBufferedBlocksOnce()

	if got := bc.CurrentBlock().Number(); got != 5 {
		t.Fatalf("canonical head after drainBufferedBlocksOnce = %d, want strictly 5", got)
	}
	if !ss.IsPaused() {
		t.Fatal("sync did not enter sticky pause at configured stopHeight=5")
	}
	// Staged blocks 6..10 must remain untouched on disk for operator inspection.
	for n := uint64(6); n <= 10; n++ {
		if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
			t.Fatalf("staged block #%d above stopHeight missing: ok=%v err=%v", n, ok, err)
		}
	}
}

// TestNET19_FinishSyncAsyncAndAbortsOnNewlyAdmittedWork verifies:
// (a) HandleChainInventory does not block peer.readLoop across waitForDrain,
// (b) finishSyncInternal aborts without calling doReset if a new peer with
// pending work joins the same sessionGen while finish is waiting on drain.
func TestNET19_FinishSyncAsyncAndAbortsOnNewlyAdmittedWork(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	defer ss.Stop()

	p1, close1 := testPeer(t, "finish-p1:18888")
	defer close1()
	p2, close2 := testPeer(t, "finish-p2:18888")
	defer close2()

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps1, _ := ss.addPeerStateLocked(p1)
	ps1.chainRequested = true
	ps1.chainRequestHead = 0
	gen := ss.sessionGen
	ss.mu.Unlock()

	// Simulate an active drain holding ss.draining=true so waitForDrain blocks,
	// and use testBeforeFinishWait to prove the finish worker entered its
	// off-lock wait BEFORE admitting new session work.
	ss.drainMu.Lock()
	ss.draining = true
	ss.drainMu.Unlock()

	inFinishWait := make(chan struct{})
	var finishOnce sync.Once
	finishHook := func() {
		finishOnce.Do(func() { close(inFinishWait) })
	}
	ss.testBeforeFinishWait.Store(&finishHook)
	t.Cleanup(func() { ss.testBeforeFinishWait.Store(nil) })

	// Send terminal empty-work CHAIN_INVENTORY from p1; HandleChainInventory must
	// dispatch finishSync asynchronously and return immediately!
	invPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids:       []*corepb.ChainInventory_BlockId{{Hash: bc.CurrentBlock().Hash().Bytes(), Number: 0}},
		RemainNum: 0,
	})
	returned := make(chan struct{})
	go func() {
		ss.HandleChainInventory(p1, invPayload)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(500 * time.Millisecond):
		ss.drainMu.Lock()
		ss.draining = false
		ss.drainCond.Broadcast()
		ss.drainMu.Unlock()
		t.Fatal("HandleChainInventory blocked peer.readLoop waiting on waitForDrain")
	}
	select {
	case <-inFinishWait:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async finish worker to enter off-lock waitForDrain")
	}

	// While finish worker is blocked in waitForDrain, admit p2 with pending work on the SAME sessionGen!
	ss.mu.Lock()
	if !ss.syncing.Load() || ss.sessionGen != gen {
		ss.mu.Unlock()
		t.Fatalf("session unexpectedly reset before drain finished: syncing=%v gen=%d want=%d", ss.syncing.Load(), ss.sessionGen, gen)
	}
	ps2, _ := ss.addPeerStateLocked(p2)
	ps2.chainRequested = true
	ss.mu.Unlock()

	// Release drain so the finish worker wakes up, re-checks ShouldFinish(), and MUST abort!
	ss.drainMu.Lock()
	ss.draining = false
	ss.drainCond.Broadcast()
	ss.drainMu.Unlock()

	ss.waitForFinish()

	ss.mu.Lock()
	stillSyncing := ss.syncing.Load()
	sameGen := ss.sessionGen == gen
	p2Alive := ss.peers[p2.ID()] == ps2 && ps2.chainRequested
	ss.mu.Unlock()
	if !stillSyncing || !sameGen || !p2Alive {
		t.Fatalf("finishSync wiped newly admitted peer work: syncing=%v sameGen=%v p2Alive=%v", stillSyncing, sameGen, p2Alive)
	}
}

// TestNET20_LockFreeIsSyncingAndOffLockStagingGenerationRace verifies:
// (a) IsSyncing() and ss.mu never block while handleFetchedBlock is paused in Pebble staging I/O,
// (b) a session reset without replacement cleans up the stale orphan row,
// (c) identical-hash replacement preserves the new session's reservation and disk row,
// (d) different-hash replacement at the same height preserves the new session's reservation and disk row,
// (e) non-stale completion when block #1 was already committed while unlocked does not re-buffer it.
func TestNET20_LockFreeIsSyncingAndOffLockStagingGenerationRace(t *testing.T) {
	// (a) & (b): IsSyncing() and ss.mu.Lock() do not block during Pebble I/O;
	// stale completion after reset without replacement cleans up its own orphan row.
	{
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		defer ss.Stop()

		p1, close1 := testPeer(t, "stage-p1:18888")
		defer close1()

		block1 := stubBlock(1, bc.CurrentBlock().Hash())
		raw1 := rawOf(t, block1)

		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ps1, _ := ss.addPeerStateLocked(p1)
		markPendingLocked(ss, ps1, block1.ID())
		ss.mu.Unlock()

		inStage := make(chan struct{})
		releaseStage := make(chan struct{})
		afterStage := make(chan struct{})
		releaseAfter := make(chan struct{})
		var onceIn, onceAfter sync.Once
		inHook := func(num uint64) {
			if num == 1 {
				onceIn.Do(func() {
					close(inStage)
					<-releaseStage
				})
			}
		}
		afterHook := func(num uint64) {
			if num == 1 {
				onceAfter.Do(func() {
					close(afterStage)
					<-releaseAfter
				})
			}
		}
		ss.testStageBodyHook.Store(&inHook)
		ss.testAfterStageBodyHook.Store(&afterHook)
		t.Cleanup(func() {
			ss.testStageBodyHook.Store(nil)
			ss.testAfterStageBodyHook.Store(nil)
			for _, ch := range []chan struct{}{releaseStage, releaseAfter} {
				select {
				case <-ch:
				default:
					close(ch)
				}
			}
		})

		done := make(chan struct{})
		go func() {
			ss.HandleRawBlock(p1, raw1)
			close(done)
		}()

		select {
		case <-inStage:
		case <-time.After(3 * time.Second):
			t.Fatal("staging hook was not reached")
		}

		// Window 1: IsSyncing() and ss.mu.Lock() MUST NOT block while Pebble I/O runs.
		if !ss.IsSyncing() {
			t.Fatal("IsSyncing() = false while active session is staging")
		}
		muAcquired := make(chan struct{})
		go func() {
			ss.mu.Lock()
			ss.mu.Unlock()
			close(muAcquired)
		}()
		select {
		case <-muAcquired:
		case <-time.After(500 * time.Millisecond):
			close(releaseStage)
			t.Fatal("ss.mu was held across Pebble staging I/O")
		}

		// Let Pebble write complete and pause BEFORE handleFetchedBlock re-acquires ss.mu.
		close(releaseStage)
		select {
		case <-afterStage:
		case <-time.After(3 * time.Second):
			t.Fatal("post-staging hook was not reached")
		}

		// Quiesce/reset session 1 (leaving row #1 on disk) before stale completion resumes.
		ss.mu.Lock()
		syncdl.ApplySessionResetPlan(syncdl.PlanSessionQuiesce(), syncSessionResetApplier{service: ss})
		ss.mu.Unlock()

		close(releaseAfter)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("handleFetchedBlock did not complete after releasing post-stage hook")
		}
		if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), 1); err != nil || ok {
			t.Fatalf("stale orphan staged block #1 after reset ok=%v err=%v, want cleaned up", ok, err)
		}
	}

	// (c) & (d): Same-hash AND different-hash replacement session ownership must
	// survive a stale completion from session 1 (both staging reservation and disk row!).
	for _, sameHash := range []bool{true, false} {
		name := "different-hash-replacement"
		if sameHash {
			name = "same-hash-replacement"
		}
		t.Run(name, func(t *testing.T) {
			bc := makeTestChain(t)
			ss := NewSyncService(bc, nil)
			defer ss.Stop()

			p1, close1 := testPeer(t, "stage-old:18888")
			defer close1()
			p2, close2 := testPeer(t, "stage-new:18888")
			defer close2()

			// Use block #2 (above frontier #1) so HandleRawBlock stages it on disk
			// without triggering immediate synchronous drain/import of #2!
			b1 := stubBlock(1, bc.CurrentBlock().Hash())
			bOld := stubBlock(2, b1.Hash())
			bNew := bOld
			if !sameHash {
				pb := stubBlock(2, b1.Hash()).Proto()
				pb.BlockHeader.RawData.Timestamp = 99999
				bNew = types.NewBlockFromPB(pb)
			}

			ss.mu.Lock()
			ss.initSessionLocked(time.Now())
			ps1, _ := ss.addPeerStateLocked(p1)
			markPendingLocked(ss, ps1, bOld.ID())
			ss.mu.Unlock()

			afterStage := make(chan struct{})
			releaseAfter := make(chan struct{})
			var once sync.Once
			hook := func(num uint64) {
				if num == 2 {
					once.Do(func() {
						close(afterStage)
						<-releaseAfter
					})
				}
			}
			ss.testAfterStageBodyHook.Store(&hook)
			t.Cleanup(func() {
				ss.testAfterStageBodyHook.Store(nil)
				select {
				case <-releaseAfter:
				default:
					close(releaseAfter)
				}
			})

			oldDone := make(chan struct{})
			go func() {
				ss.HandleRawBlock(p1, rawOf(t, bOld))
				close(oldDone)
			}()
			select {
			case <-afterStage:
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for old staging completion pause")
			}
			ss.testAfterStageBodyHook.Store(nil)

			// Session 2 starts and takes ownership of #2 (same or different hash),
			// AND holds an active staging reservation at #2.
			ss.mu.Lock()
			ss.initSessionLocked(time.Now())
			gen2 := ss.sessionGen
			ps2, _ := ss.addPeerStateLocked(p2)
			markPendingLocked(ss, ps2, bNew.ID())
			ss.mu.Unlock()

			// Stage bNew through session 2 so disk row is owned by session 2.
			if !ss.HandleRawBlock(p2, rawOf(t, bNew)) {
				t.Fatal("session 2 failed to accept replacement block #2")
			}
			// Also install a synthetic active reservation for session 2 at #2 to
			// verify old completion does NOT clear session 2's stagingNum/stagingHash!
			ss.mu.Lock()
			ss.nextStageOp++
			res2 := stagingReservation{hash: bNew.Hash(), sessionGen: gen2, opToken: ss.nextStageOp}
			ss.stagingNum[2] = res2
			ss.stagingHash[bNew.Hash()] = res2
			ss.mu.Unlock()

			// Release stale session 1 completion.
			close(releaseAfter)
			<-oldDone

			// Verify session 2's reservation AND persisted disk row are intact!
			ss.mu.Lock()
			gotResNum, okNum := ss.stagingNum[2]
			gotResHash, okHash := ss.stagingHash[bNew.Hash()]
			ss.mu.Unlock()
			if !okNum || gotResNum != res2 || !okHash || gotResHash != res2 {
				t.Fatalf("stale session 1 cleared session 2 reservation: num=(%+v,%v) hash=(%+v,%v) want %+v",
					gotResNum, okNum, gotResHash, okHash, res2)
			}
			row, ok, err := rawdb.ReadSyncStagedBlockMetadata(bc.DB(), 2)
			if err != nil || !ok || row.Hash != bNew.Hash() {
				t.Fatalf("stale session 1 wiped/corrupted session 2 staged block #2: row=%+v ok=%v err=%v", row, ok, err)
			}
		})
	}

	// (e) Non-stale completion when block #1 was already committed while unlocked
	// must NOT re-insert #1 into blockBuffer/bufferedHash/bufferedBytes.
	t.Run("already-committed-while-unlocked", func(t *testing.T) {
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		defer ss.Stop()

		p1, close1 := testPeer(t, "stage-committed:18888")
		defer close1()
		b1 := stubBlock(1, bc.CurrentBlock().Hash())

		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ps1, _ := ss.addPeerStateLocked(p1)
		markPendingLocked(ss, ps1, b1.ID())
		ss.mu.Unlock()

		afterStage := make(chan struct{})
		releaseAfter := make(chan struct{})
		var once sync.Once
		hook := func(num uint64) {
			if num == 1 {
				once.Do(func() {
					close(afterStage)
					<-releaseAfter
				})
			}
		}
		ss.testAfterStageBodyHook.Store(&hook)
		t.Cleanup(func() {
			ss.testAfterStageBodyHook.Store(nil)
			select {
			case <-releaseAfter:
			default:
				close(releaseAfter)
			}
		})

		done := make(chan struct{})
		go func() {
			ss.HandleRawBlock(p1, rawOf(t, b1))
			close(done)
		}()
		select {
		case <-afterStage:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for post-stage barrier")
		}

		// Commit b1 to canonical chain while handleFetchedBlock is unlocked (same session!).
		if err := bc.InsertBlockWithoutVerify(b1); err != nil {
			t.Fatalf("insert b1: %v", err)
		}

		close(releaseAfter)
		<-done

		ss.mu.Lock()
		_, inBuf := ss.blockBuffer[1]
		_, inHash := ss.bufferedHash[b1.Hash()]
		bufBytes := ss.bufferedBytes
		ss.mu.Unlock()
		if inBuf || inHash || bufBytes != 0 {
			t.Fatalf("already-committed block #1 was re-buffered: inBuf=%v inHash=%v bufferedBytes=%d", inBuf, inHash, bufBytes)
		}
	})
}

// failingGetDB injects a transient Get error on targeted keys (e.g. staged block
// metadata lookups) to verify NET-21/NET-22 preserve staged rows on storage I/O errors.
type failingGetDB struct {
	ethdb.Database
	failNextGet atomic.Bool
}

func (d *failingGetDB) Get(key []byte) ([]byte, error) {
	if d.failNextGet.Load() {
		return nil, errors.New("injected transient metadata read error")
	}
	return d.Database.Get(key)
}

// TestNET21_StaleDecodeDoesNotDeleteReplacementStagedBlock verifies:
// (a) a stale decode failure from session 1 driven through production
// drainBufferedBlocksOnce never deletes a replacement staged block #1 written by session 2,
// (b) a transient metadata read error preserves the staged row and propagates error.
func TestNET21_StaleDecodeDoesNotDeleteReplacementStagedBlock(t *testing.T) {
	// (a) Production drainBufferedBlocksOnce caller with stale decode vs replacement row.
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	defer ss.Stop()

	pBad, closeBad := testPeer(t, "bad-decode-peer:18888")
	defer closeBad()

	badHash := tcommon.Hash{0xde, 0xad}
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	gen1 := ss.sessionGen
	badEntry := syncdl.BufferedBlock{Raw: []byte{0x03}, Hash: badHash, Num: 1, Peer: pBad}
	ss.blockBuffer[1] = badEntry
	ss.bufferedHash[badHash] = struct{}{}
	ss.blockPath[1] = badHash
	ss.mu.Unlock()

	batch := syncdl.BufferedBatch{Buffered: []syncdl.BufferedBlock{badEntry}}
	decode := syncdl.DecodeBufferedBatch(&batch)
	if decode.Err == nil {
		t.Fatal("expected decode error for malformed bytes")
	}

	goodBlock1 := stubBlock(1, bc.CurrentBlock().Hash())
	ss.mu.Lock()
	ss.doReset()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	if err := rawdb.WriteSyncStagedBlock(bc.DB(), goodBlock1); err != nil {
		t.Fatalf("write replacement staged block #1: %v", err)
	}

	_, stale, err := ss.commitDecodedBufferedBatchGen(&batch, decode, gen1, time.Now())
	if err != nil || !stale {
		t.Fatalf("stale commitDecodedBufferedBatchGen = (stale=%v, err=%v), want (true, nil)", stale, err)
	}
	row, ok, readErr := rawdb.ReadSyncStagedBlockMetadata(bc.DB(), 1)
	if readErr != nil || !ok || row.Hash != goodBlock1.Hash() {
		t.Fatalf("replacement staged block #1 was wiped or corrupted: row=%+v ok=%v err=%v", row, ok, readErr)
	}

	// Drive production drainBufferedBlocksOnce: pause session 1 AFTER off-lock
	// decode fails on malformed #1 and BEFORE commitDecodedBufferedBatchGen,
	// reset & start session 2 staging replacement goodBlock1 on disk, resume
	// session 1's drain -> stale decode must NOT delete session 2's row #1!
	ss.mu.Lock()
	ss.doReset()
	ss.initSessionLocked(time.Now())
	ss.blockBuffer[1] = badEntry
	ss.bufferedHash[badHash] = struct{}{}
	ss.blockPath[1] = badHash
	ss.mu.Unlock()

	beforeCommit := make(chan struct{})
	releaseCommit := make(chan struct{})
	var commitOnce sync.Once
	commitHook := func() {
		commitOnce.Do(func() {
			close(beforeCommit)
			<-releaseCommit
		})
	}
	ss.testBeforeDecodeCommit.Store(&commitHook)
	t.Cleanup(func() {
		ss.testBeforeDecodeCommit.Store(nil)
		select {
		case <-releaseCommit:
		default:
			close(releaseCommit)
		}
	})

	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		ss.drainBufferedBlocksOnce()
	}()
	select {
	case <-beforeCommit:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for production drain beforeDecodeCommit barrier")
	}
	ss.testBeforeDecodeCommit.Store(nil)

	// Session 2 replaces session 1 and stages valid goodBlock1 at #1.
	ss.mu.Lock()
	ss.doReset()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	if err := rawdb.WriteSyncStagedBlock(bc.DB(), goodBlock1); err != nil {
		t.Fatalf("write session 2 staged block #1: %v", err)
	}
	close(releaseCommit)
	<-drainDone

	row2, ok2, readErr2 := rawdb.ReadSyncStagedBlockMetadata(bc.DB(), 1)
	if readErr2 != nil || !ok2 || row2.Hash != goodBlock1.Hash() {
		t.Fatalf("production drainBufferedBlocksOnce stale decode deleted session 2 row #1: row=%+v ok=%v err=%v", row2, ok2, readErr2)
	}

	// (b) Transient metadata I/O error during commitDecodedBufferedBatchGen must
	// preserve the staged row on disk and return an error instead of deleting.
	baseDB := ethrawdb.NewMemoryDatabase()
	fgdb := &failingGetDB{Database: baseDB}
	genesis := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
	if _, _, err := core.SetupGenesisBlock(fgdb, genesis); err != nil {
		t.Fatalf("setup genesis: %v", err)
	}
	bc2, err := core.NewBlockChain(fgdb, state.NewDatabase(fgdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("new blockchain: %v", err)
	}
	t.Cleanup(func() { _ = bc2.Close() })
	ss2 := NewSyncService(bc2, nil)
	defer ss2.Stop()

	goodB1 := stubBlock(1, bc2.CurrentBlock().Hash())
	if err := rawdb.WriteSyncStagedBlock(baseDB, goodB1); err != nil {
		t.Fatalf("write staged block: %v", err)
	}
	ss2.mu.Lock()
	ss2.initSessionLocked(time.Now())
	gen2 := ss2.sessionGen
	badEntry2 := syncdl.BufferedBlock{Raw: []byte{0x03}, Hash: goodB1.Hash(), Num: 1, Peer: pBad}
	ss2.blockBuffer[1] = badEntry2
	ss2.bufferedHash[goodB1.Hash()] = struct{}{}
	ss2.blockPath[1] = goodB1.Hash()
	ss2.mu.Unlock()

	batch2 := syncdl.BufferedBatch{Buffered: []syncdl.BufferedBlock{badEntry2}}
	dec2 := syncdl.DecodeBufferedBatch(&batch2)
	fgdb.failNextGet.Store(true)
	_, _, ioErr := ss2.commitDecodedBufferedBatchGen(&batch2, dec2, gen2, time.Now())
	fgdb.failNextGet.Store(false)
	if ioErr == nil {
		t.Fatal("expected metadata storage I/O error to propagate instead of deleting row")
	}
	if rowStill, okStill, errStill := rawdb.ReadSyncStagedBlockMetadata(baseDB, 1); errStill != nil || !okStill || rowStill.Hash != goodB1.Hash() {
		t.Fatalf("staged row #1 deleted despite transient metadata read error: row=%+v ok=%v err=%v", rowStill, okStill, errStill)
	}
}

// TestNET22_RejectBadSyncBlockDefersResetAfterAsyncFinishAndDeletesPoppedSuffix
// verifies that when block B in a popped async batch [A(good), B(bad), C, D]
// fails validation, sess.Finish() commits A BEFORE failover starts a new
// session, and B/C/D are all purged from Pebble.
func TestNET22_RejectBadSyncBlockDefersResetAfterAsyncFinishAndDeletesPoppedSuffix(t *testing.T) {
	t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", "2")
	bc := makeTestChain(t)
	bc.SetAsyncCommit(true)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	badPeer := p2p.NewPeer(c1, "bad-batch-peer:18888", false, h)
	badPeer.Start()
	defer badPeer.Stop()
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := c2.Read(buf); err != nil {
				return
			}
		}
	}()

	d1, d2 := stdnet.Pipe()
	defer d2.Close()
	honestPeer := p2p.NewPeer(d1, "honest-failover-peer:18888", false, h)
	honestPeer.Start()
	defer honestPeer.Stop()
	var aCommitted atomic.Bool
	var failoverBeforeCommit atomic.Bool
	honestSentChain := make(chan struct{}, 1)
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := d2.Read(buf)
			if err != nil {
				return
			}
			if n > 0 {
				if !aCommitted.Load() {
					failoverBeforeCommit.Store(true)
				}
				select {
				case honestSentChain <- struct{}{}:
				default:
				}
			}
		}
	}()

	h.mu.Lock()
	h.peers[badPeer.ID()] = &peerState{peer: badPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 10}
	h.peers[honestPeer.ID()] = &peerState{peer: honestPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 10}
	h.mu.Unlock()

	// Build [A(#1 good), B(#2 expired tx -> core.ErrTransactionExpiration peer validation error), C(#3), D(#4)].
	blockA := stubBlock(1, bc.CurrentBlock().Hash())
	expiredTx := makeValidTransferPB(1, make([]byte, 65))
	expiredTx.RawData.Expiration = 1 // < blockB timestamp (6000) -> core.ErrTransactionExpiration
	blockBPB := stubBlock(2, blockA.Hash()).Proto()
	blockBPB.Transactions = []*corepb.Transaction{expiredTx}
	blockB := types.NewBlockFromPB(blockBPB)
	blockC := stubBlock(3, blockB.Hash())
	blockD := stubBlock(4, blockC.Hash())

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.addPeerStateLocked(badPeer)
	for _, blk := range []*types.Block{blockA, blockB, blockC, blockD} {
		raw := rawOf(t, blk)
		if err := rawdb.WriteSyncStagedBlockRaw(bc.DB(), blk, raw); err != nil {
			ss.mu.Unlock()
			t.Fatalf("stage block %d: %v", blk.Number(), err)
		}
		ss.blockBuffer[blk.Number()] = syncdl.BufferedBlock{Raw: raw, Hash: blk.Hash(), Num: blk.Number(), Peer: badPeer}
		ss.bufferedHash[blk.Hash()] = struct{}{}
		ss.blockPath[blk.Number()] = blk.Hash()
		ss.bufferedBytes += int64(len(raw))
	}
	ss.mu.Unlock()

	// Drive production drain loop (ss.Start() + ss.triggerDrain()) with a
	// deterministic barrier RIGHT AFTER sess.Finish() returns (proving Finish()
	// settled before failover AND testing concurrent replacement admission).
	var finishSettled atomic.Bool
	afterFinish := make(chan struct{})
	releaseFinish := make(chan struct{})
	var finishOnce sync.Once
	finishHook := func() {
		finishOnce.Do(func() {
			finishSettled.Store(true)
			close(afterFinish)
			<-releaseFinish
		})
	}
	ss.testAfterDrainCommitFinish.Store(&finishHook)
	t.Cleanup(func() {
		ss.testAfterDrainCommitFinish.Store(nil)
		select {
		case <-releaseFinish:
		default:
			close(releaseFinish)
		}
	})

	core.SetCommitFoldHookForTest(func(number uint64) error {
		if number == 1 {
			time.Sleep(30 * time.Millisecond)
			aCommitted.Store(true)
		}
		return nil
	})
	t.Cleanup(func() { core.SetCommitFoldHookForTest(nil) })

	ss.Start()
	ss.triggerDrain()

	select {
	case <-afterFinish:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for production drain sess.Finish() barrier")
	}
	// Before releaseFinish, finalizeDeferredBadSyncRejection has not run yet:
	// honestPeer must NOT have received failover SYNC_BLOCK_CHAIN yet!
	select {
	case <-honestSentChain:
		t.Fatal("failover started BEFORE sess.Finish() returned")
	default:
	}
	close(releaseFinish)

	// Wait for failover SYNC_BLOCK_CHAIN to arrive on honestPeer FIRST, then check ordering flags.
	select {
	case <-honestSentChain:
	case <-time.After(3 * time.Second):
		t.Fatal("expected failover to honestPeer after sess.Finish() completed")
	}
	ss.waitForDrain()

	if !aCommitted.Load() || !finishSettled.Load() {
		t.Fatalf("block A async commit / sess.Finish() did not complete: committed=%v finishSettled=%v", aCommitted.Load(), finishSettled.Load())
	}
	if failoverBeforeCommit.Load() {
		t.Fatal("failover started a new sync session BEFORE sess.Finish() committed block A")
	}
	if got := bc.CurrentBlock(); got == nil || got.Hash() != blockA.Hash() {
		t.Fatalf("canonical head = %v, want committed block A #%d", got, blockA.Number())
	}
	// B, C, D must ALL be deleted from Pebble (zero orphaned popped-batch suffix).
	for _, num := range []uint64{2, 3, 4} {
		if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), num); err != nil || ok {
			t.Fatalf("orphaned bad suffix block #%d still in Pebble: ok=%v err=%v", num, ok, err)
		}
	}

	// Verify stale prepareBadSyncBlockRejection (mismatched batchGen) does NOT
	// disconnect or quarantine a peer!
	pStale, closeStale := testPeer(t, "stale-reject-peer:18888")
	defer closeStale()
	h.mu.Lock()
	h.peers[pStale.ID()] = &peerState{peer: pStale, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 10}
	h.mu.Unlock()
	ss.mu.Lock()
	wrongGen := ss.sessionGen + 999
	ss.mu.Unlock()
	rej := ss.prepareBadSyncBlockRejection(pStale, 2, errors.New("stale bad block"), wrongGen, nil)
	if !rej.stale {
		t.Fatal("expected stale=true for mismatched batchGen")
	}
	if pStale.IsClosed() || h.lookupPeerState(pStale).closing.Load() {
		t.Fatal("stale prepareBadSyncBlockRejection disconnected peer before checking batchGen")
	}
}

type failingIterDB struct {
	ethdb.Database
	failIter atomic.Bool
}

type errIterator struct {
	ethdb.Iterator
	err error
}

func (e *errIterator) Next() bool   { return false }
func (e *errIterator) Error() error { return e.err }

func (d *failingIterDB) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	it := d.Database.NewIterator(prefix, start)
	if d.failIter.Load() && len(prefix) > 0 {
		return &errIterator{Iterator: it, err: errors.New("injected transient iterator error")}
	}
	return it
}

// TestNET23_NET24_InterruptedStartupDoesNotActivateSyncOrPruneTail verifies
// that a transient iterator error during startup reconciliation interrupts
// ApplySessionStartupPlan, leaves sync inactive with zero peers/messages,
// preserves valid staged rows on disk, and recovers cleanly once cleared.
func TestNET23_NET24_InterruptedStartupDoesNotActivateSyncOrPruneTail(t *testing.T) {
	baseDB := ethrawdb.NewMemoryDatabase()
	fdb := &failingIterDB{Database: baseDB}
	sdb := state.NewDatabase(fdb)
	genesis := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
	if _, _, err := core.SetupGenesisBlock(fdb, genesis); err != nil {
		t.Fatalf("setup genesis: %v", err)
	}
	bc, err := core.NewBlockChain(fdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("new blockchain: %v", err)
	}
	t.Cleanup(func() { _ = bc.Close() })

	parent := bc.CurrentBlock().Hash()
	for n := int64(1); n <= 5; n++ {
		blk := stubBlock(n, parent)
		if err := rawdb.WriteSyncStagedBlock(baseDB, blk); err != nil {
			t.Fatalf("stage block %d: %v", n, err)
		}
		parent = blk.Hash()
	}

	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "startup-fail-peer:18888", false, h)
	peer.Start()
	defer peer.Stop()

	sentCh := make(chan struct{}, 1)
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := c2.Read(buf)
			if err != nil {
				return
			}
			if n > 0 {
				select {
				case sentCh <- struct{}{}:
				default:
				}
			}
		}
	}()

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:      peer,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   20,
	}
	h.mu.Unlock()

	// Pause INSIDE startup RestoreStagedBodies (step 5) AND inject the transient
	// iterator failure right there so we prove BOTH: (a) lock-free IsSyncing()
	// stays FALSE mid-reconciliation (never prematurely published), and
	// (b) RestoreStagedBodies interrupts without pruning valid staged blocks.
	inRestore := make(chan struct{})
	releaseRestore := make(chan struct{})
	var restoreOnce sync.Once
	restoreHook := func() {
		restoreOnce.Do(func() {
			fdb.failIter.Store(true)
			close(inRestore)
			<-releaseRestore
		})
	}
	ss.testInStartupRestore.Store(&restoreHook)
	t.Cleanup(func() {
		ss.testInStartupRestore.Store(nil)
		select {
		case <-releaseRestore:
		default:
			close(releaseRestore)
		}
	})

	startDone := make(chan struct{})
	go func() {
		defer close(startDone)
		ss.StartSyncWithReason(peer, "startup-fault-test")
	}()
	select {
	case <-inRestore:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for startup restore barrier")
	}
	if ss.IsSyncing() {
		close(releaseRestore)
		t.Fatal("IsSyncing() prematurely published true BEFORE startup reconciliation completed (NET-24)")
	}
	close(releaseRestore)
	<-startDone
	ss.testInStartupRestore.Store(nil)

	if ss.IsSyncing() {
		t.Fatal("sync activated despite interrupted startup reconciliation (NET-24)")
	}
	if ss.IsSyncPeer(peer.ID()) {
		t.Fatal("peer attached despite interrupted startup reconciliation")
	}
	select {
	case <-sentCh:
		t.Fatal("SYNC_BLOCK_CHAIN was sent despite interrupted startup reconciliation")
	case <-time.After(50 * time.Millisecond):
	}
	// All 5 staged blocks must still exist on disk (not pruned by transient error, NET-23).
	fdb.failIter.Store(false)
	for n := uint64(1); n <= 5; n++ {
		if _, ok, err := rawdb.ReadSyncStagedBlock(baseDB, n); err != nil || !ok {
			t.Fatalf("valid staged block #%d pruned during transient read error: ok=%v err=%v", n, ok, err)
		}
	}

	// Verify ApplySessionStartupPlan interrupts on:
	// (a) PruneError != nil, (b) ReadyRefreshError != nil, (c) non-corrupt ReadError even with NeedPruneTail=true,
	// (d) final SyncPipelineOrderCheck ReadErrors > 0.
	if !(syncdl.StagedBodyRestoreResult{PruneError: errors.New("prune failed")}).UnresolvedFailure(true) {
		t.Fatal("PruneError did not report UnresolvedFailure")
	}
	if !(syncdl.StagedBodyRestoreResult{ReadyRefreshError: errors.New("ready refresh failed")}).UnresolvedFailure(true) {
		t.Fatal("ReadyRefreshError did not report UnresolvedFailure")
	}
	if !(syncdl.StagedBodyRestoreResult{ReadError: errors.New("disk I/O failed"), NeedPruneTail: true}).UnresolvedFailure(true) {
		t.Fatal("non-corrupt ReadError with NeedPruneTail=true did not report UnresolvedFailure")
	}
	if (syncdl.StagedBodyRestoreResult{ReadError: errors.New("block raw header invalid"), NeedPruneTail: true}).UnresolvedFailure(true) {
		t.Fatal("repaired corrupt staged row falsely reported UnresolvedFailure")
	}

	// Once transient error clears, StartSyncWithReason succeeds and restores all 5 blocks!
	ss.StartSyncWithReason(peer, "startup-recovery-test")
	if !ss.IsSyncing() || !ss.IsSyncPeer(peer.ID()) {
		t.Fatal("sync failed to activate after transient startup error cleared")
	}
	ss.mu.Lock()
	restored := len(ss.blockBuffer)
	ss.mu.Unlock()
	if restored != 5 {
		t.Fatalf("restored staged blocks = %d, want 5", restored)
	}
	select {
	case <-sentCh:
	case <-time.After(2 * time.Second):
		t.Fatal("SYNC_BLOCK_CHAIN was not sent after startup recovered")
	}
}

// TestNET52_PartialBatchReceiptsReuseSingleTimerAndStillTimeoutOnStall verifies
// that (a) receiving 99 blocks of a 100-block batch within fetchTimeout never
// stops or allocates a replacement fetchTimer, and (b) when a peer streams past
// the initial fetchTimeout and then stalls, the lazy deadline re-arms cleanly
// and times out after the last received block.
func TestNET52_PartialBatchReceiptsReuseSingleTimerAndStillTimeoutOnStall(t *testing.T) {
	// (a) Zero timer reallocations across 99 partial block receipts within fetchTimeout.
	{
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		defer ss.Stop()
		ss.fetchTimeout = 2 * time.Second

		peer, closePeer := testPeer(t, "lazy-timer-fast:18888")
		defer closePeer()

		const batchLen = 100
		blocks := make([]*types.Block, batchLen)
		raws := make([][]byte, batchLen)
		parent := bc.CurrentBlock().Hash()
		for i := 0; i < batchLen; i++ {
			blocks[i] = stubBlock(int64(i+1), parent)
			raws[i] = rawOf(t, blocks[i])
			parent = blocks[i].Hash()
		}
		// Start background drain so HandleRawBlock does not synchronously execute blocks on the test goroutine.
		ss.Start()

		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ps, _ := ss.addPeerStateLocked(peer)
		ps.done = true
		ps.inflight = batchLen
		for _, blk := range blocks {
			ps.pending[blk.Hash()] = blk.Number()
			ps.pendingIDs[blk.Hash()] = blk.ID()
			ss.requested[blk.Hash()] = peer.ID()
		}
		ss.armPeerFetchTimerLocked(ps)
		initialTimer := ps.fetchTimer
		ss.mu.Unlock()
		if initialTimer == nil {
			t.Fatal("expected initial fetchTimer to be armed")
		}

		for i := 0; i < batchLen-1; i++ {
			if !ss.HandleRawBlock(peer, raws[i]) {
				t.Fatalf("block %d not consumed", i+1)
			}
			ss.mu.Lock()
			curTimer := ps.fetchTimer
			ss.mu.Unlock()
			if curTimer != initialTimer {
				t.Fatalf("block %d reallocated fetchTimer (got %p, want %p)", i+1, curTimer, initialTimer)
			}
		}
		// Final block completes batch and clears fetchTimer.
		if !ss.HandleRawBlock(peer, raws[batchLen-1]) {
			t.Fatal("final block not consumed")
		}
		ss.mu.Lock()
		finalTimer := ps.fetchTimer
		ss.mu.Unlock()
		if finalTimer != nil {
			t.Fatal("expected fetchTimer to be cleared when batch completed")
		}
	}

	// (b) Lazy re-arm keeps actively streaming peer alive across initial fetchTimeout,
	// then times out cleanly once the peer stalls.
	{
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		defer ss.Stop()
		ss.fetchTimeout = 60 * time.Millisecond

		peer, closePeer := testPeer(t, "lazy-timer-stall:18888")
		defer closePeer()

		parent := bc.CurrentBlock().Hash()
		b1 := stubBlock(1, parent)
		b2 := stubBlock(2, b1.Hash())
		b3 := stubBlock(3, b2.Hash())

		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ps, _ := ss.addPeerStateLocked(peer)
		ps.inflight = 3
		for _, blk := range []*types.Block{b1, b2, b3} {
			ps.pending[blk.Hash()] = blk.Number()
			ps.pendingIDs[blk.Hash()] = blk.ID()
			ss.requested[blk.Hash()] = peer.ID()
		}
		ss.armPeerFetchTimerLocked(ps)
		ss.mu.Unlock()

		// Deliver b1 at 30ms and b2 at 65ms -> peer stays alive past initial 60ms
		// deadline via lazy re-arm, AND b2 extends deadline to ~125ms from start.
		startAt := time.Now()
		time.Sleep(30 * time.Millisecond)
		if !ss.HandleRawBlock(peer, rawOf(t, b1)) {
			t.Fatal("b1 not consumed")
		}
		time.Sleep(35 * time.Millisecond)
		if !ss.IsSyncing() {
			t.Fatal("active peer timed out prematurely before extended fetchDeadline")
		}
		b2At := time.Now()
		if !ss.HandleRawBlock(peer, rawOf(t, b2)) {
			t.Fatal("b2 not consumed")
		}
		// Now stall before b3: must stay alive for at least 35ms after b2 (proving
		// b2 extended the deadline beyond b1's 90ms window!) and time out within 250ms.
		if !waitUntil(300*time.Millisecond, func() bool { return !ss.IsSyncing() }) {
			t.Fatal("partial batch stall did not time out after final partial receipt")
		}
		afterB2 := time.Since(b2At)
		totalElapsed := time.Since(startAt)
		if afterB2 < 35*time.Millisecond || totalElapsed < 100*time.Millisecond {
			t.Fatalf("peer timed out too early (b2 did not extend fetchDeadline): afterB2=%v total=%v", afterB2, totalElapsed)
		}
	}
}

func BenchmarkNET50_RefillAndSendFetch100Blocks(b *testing.B) {
	bc := makeTestChainBench(b)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	go func() {
		buf := make([]byte, 65536)
		for {
			if _, err := c2.Read(buf); err != nil {
				return
			}
		}
	}()
	peer := p2p.NewPeer(c1, "bench-refill-peer:18888", false, h)
	peer.Start()
	defer peer.Stop()
	hps := &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 5000}
	h.mu.Lock()
	h.peers[peer.ID()] = hps
	h.mu.Unlock()

	seed := make([]types.BlockID, 2000)
	for i := range seed {
		var hash tcommon.Hash
		hash[31] = byte(i)
		hash[30] = byte(i >> 8)
		seed[i] = types.BlockID{Hash: hash, Num: uint64(i + 1)}
	}
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.syncedTipNum = uint64(len(seed))
	ps, _ := ss.addPeerStateLocked(peer)
	ps.minFetchNum = 1
	ps.lastInventoryNum = uint64(len(seed))
	ss.mu.Unlock()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ss.mu.Lock()
		if len(ps.fetchList) < maxFetchBatch {
			ps.fetchList = append(ps.fetchList[:0], seed...)
			clear(ps.requestedHashes)
			clear(ss.requested)
			ss.blockPath = syncdl.NewBlockPath()
			hps.remoteSyncFetchMu.Lock()
			clear(hps.remoteSyncFetchedA)
			clear(hps.remoteSyncFetchedB)
			hps.remoteSyncFetchMu.Unlock()
		}
		ps.inflight = 0
		ps.chainRequested = false
		ps.nextFetchAt = time.Time{}
		clear(ps.pending)
		clear(ps.pendingIDs)
		out := ss.fillFetchSlotsLocked(time.Now())
		ss.mu.Unlock()
		if len(out) != 1 || out[0].chain || len(out[0].blocks) != maxFetchBatch {
			b.Fatalf("expected 1 fetch batch of %d blocks, got %+v", maxFetchBatch, out)
		}
		ss.sendOutboundRequests(out)
	}
}
