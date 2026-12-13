package net

import (
	"bytes"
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
	// (a) Verify Stop() independently joins in-flight timerWG callbacks (with NO
	// StartSyncWithReason blocked, proving timerWG.Wait() itself blocks Stop()).
	{
		bcT := makeTestChain(t)
		ssT := NewSyncService(bcT, nil)
		cbEntered := make(chan struct{}, 2)
		cbRelease := make(chan struct{})
		defer func() {
			select {
			case <-cbRelease:
			default:
				close(cbRelease)
			}
		}()
		go ssT.runTimerCallback(func() {
			cbEntered <- struct{}{}
			<-cbRelease
		})
		go ssT.runTimerCallback(func() {
			cbEntered <- struct{}{}
			<-cbRelease
		})
		for range 2 {
			select {
			case <-cbEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for timer callbacks to enter barrier")
			}
		}
		preStopGen := ssT.sessionGenAtomic.Load()
		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			ssT.Stop()
		}()
		// Prove Stop() has entered, bumped sessionGen, and released ss.mu
		// (advancing directly into timerWG.Wait(), since no drain or startOp is active)
		// BEFORE asserting stopDone remains blocked.
		reachedWait := time.After(2 * time.Second)
		for ssT.sessionGenAtomic.Load() == preStopGen {
			select {
			case <-reachedWait:
				t.Fatal("timed out waiting for Stop() to pass ss.mu quiesce")
			case <-time.After(1 * time.Millisecond):
			}
		}
		ssT.mu.Lock()
		ssT.mu.Unlock()
		select {
		case <-stopDone:
			t.Fatal("Stop() returned before in-flight timerWG callbacks exited")
		case <-time.After(30 * time.Millisecond):
		}
		close(cbRelease)
		select {
		case <-stopDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Stop() did not finish after timerWG callbacks exited")
		}
	}

	// (b) Verify Stop() independently joins an admitted StartSyncWithReason
	// through post-lock dispatch (with NO timer callbacks blocked).
	{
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

		startEntered := make(chan struct{})
		startRelease := make(chan struct{})
		defer func() {
			ss.testAfterStartSyncUnlock.Store(nil)
			select {
			case <-startRelease:
			default:
				close(startRelease)
			}
		}()
		var startOnce sync.Once
		afterUnlockHook := func() {
			startOnce.Do(func() {
				close(startEntered)
				<-startRelease
			})
		}
		ss.testAfterStartSyncUnlock.Store(&afterUnlockHook)

		startDone := make(chan struct{})
		go func() {
			defer close(startDone)
			ss.StartSyncWithReason(peer, "join-barrier")
		}()
		select {
		case <-startEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for StartSyncWithReason to enter post-lock dispatch barrier")
		}

		preStopGen := ss.sessionGenAtomic.Load()
		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			ss.Stop()
		}()
		// Prove Stop() bumped sessionGen and exited ss.mu (advancing into
		// startOpWG.Wait()) BEFORE asserting stopDone remains blocked.
		reachedWait := time.After(2 * time.Second)
		for ss.sessionGenAtomic.Load() == preStopGen {
			select {
			case <-reachedWait:
				t.Fatal("timed out waiting for Stop() to pass ss.mu quiesce")
			case <-time.After(1 * time.Millisecond):
			}
		}
		ss.mu.Lock()
		ss.mu.Unlock()
		select {
		case <-stopDone:
			t.Fatal("Stop() returned before admitted StartSyncWithReason finished dispatch")
		case <-time.After(30 * time.Millisecond):
		}
		close(startRelease)
		select {
		case <-stopDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Stop() did not finish after StartSyncWithReason exited")
		}
		<-startDone
	}

	// (c) Verify concurrent Start() and Stop() serialized by lifecycleMu never hang (R2-05).
	{
		bcLC := makeTestChain(t)
		ssLC := NewSyncService(bcLC, nil)
		var wg sync.WaitGroup
		for range 6 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				ssLC.Start()
			}()
			go func() {
				defer wg.Done()
				ssLC.Stop()
			}()
		}
		doneLC := make(chan struct{})
		go func() {
			wg.Wait()
			ssLC.Stop()
			close(doneLC)
		}()
		select {
		case <-doneLC:
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent Start() and Stop() deadlocked on drainLoopWG")
		}
	}

	// (d) Verify onFetchTimeoutBound is a complete no-op when sync is paused:
	// peer state, fetchTimer, fetchDeadline, and fetchSeq must remain unchanged.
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
	timerBefore := psP.fetchTimer
	deadlineBefore := psP.fetchDeadline
	ssP.mu.Unlock()
	ssP.pause.Enter(1, errors.New("paused"))
	ssP.onFetchTimeoutBound(genP, psP, seqP, pP.ID())
	ssP.mu.Lock()
	stillPresent := ssP.peers[pP.ID()] == psP
	timerAfter := psP.fetchTimer
	deadlineAfter := psP.fetchDeadline
	seqAfter := psP.fetchSeq
	ssP.mu.Unlock()
	if !stillPresent || timerAfter != timerBefore || !deadlineAfter.Equal(deadlineBefore) || seqAfter != seqP {
		t.Fatalf("onFetchTimeoutBound mutated state while paused: present=%v timerSame=%v deadlineSame=%v seq=%d/%d",
			stillPresent, timerAfter == timerBefore, deadlineAfter.Equal(deadlineBefore), seqAfter, seqP)
	}
}

// TestNET12_StartSyncRejectsDisconnectedAndReplacesSupersededPeer verifies R2-08:
// (a) a peer that disconnects before StartSyncWithReason acquires ss.mu is rejected,
// (b) a stale superseded peer pointer in ss.peers[id] is cleanly replaced by a fresh
// handshaked peer sharing the same ID instead of being blocked as PeerAlreadyJoined.
func TestNET12_StartSyncRejectsDisconnectedAndReplacesSupersededPeer(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()

	dropSend := func(*p2p.Peer, byte, []byte) bool { return true }
	prev := testPeerTrySendHook.Swap(&dropSend)
	defer testPeerTrySendHook.Store(prev)

	oldP, closeOld := testPeer(t, "reconnect-id:18888")
	defer closeOld()
	newP, closeNew := testPeer(t, "reconnect-id:18888")
	defer closeNew()

	// (a) Peer that disconnects AFTER pre-lock gate checks pass and immediately
	// BEFORE StartSyncWithReason acquires ss.mu is rejected under ss.mu even if
	// the handler peer map was not pruned yet.
	h.mu.Lock()
	h.peers[oldP.ID()] = &peerState{peer: oldP, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
	h.mu.Unlock()
	var beforeLockFired atomic.Bool
	closeBeforeLock := func() {
		beforeLockFired.Store(true)
		oldP.Close()
	}
	ss.testBeforeStartSyncLock.Store(&closeBeforeLock)
	ss.StartSyncWithReason(oldP, "closed-peer-reject")
	ss.testBeforeStartSyncLock.Store(nil)
	if !beforeLockFired.Load() {
		t.Fatal("testBeforeStartSyncLock hook did not fire (pre-lock gate rejected open peer unexpectedly)")
	}
	if ss.IsSyncing() {
		t.Fatal("StartSyncWithReason admitted a peer that closed right before ss.mu.Lock()")
	}

	// (b) Stale oldP occupied ss.peers[id]; fresh newP replaces it cleanly.
	pOther, closeOther := testPeer(t, "other-peer:18888")
	defer closeOther()
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.addPeerStateLocked(pOther)
	ss.addPeerStateLocked(oldP)
	ss.mu.Unlock()

	h.mu.Lock()
	h.peers[newP.ID()] = &peerState{peer: newP, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
	h.mu.Unlock()

	ss.StartSyncWithReason(newP, "fresh-replacement")
	ss.mu.Lock()
	gotPS := ss.peers[newP.ID()]
	ss.mu.Unlock()
	if gotPS == nil || gotPS.peer != newP {
		t.Fatalf("fresh peer with same ID was not admitted over stale peer pointer: got=%v want=%p", gotPS, newP)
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

	// 4. Stale outboundSyncRequest from session 1 dispatched AFTER session 2 started
	// with the same peer and same block hash must NOT reach transport (0 calls)
	// and must NOT cancel session 2's request! (R2-07)
	var staleSendCalls atomic.Int32
	countStaleSends := func(*p2p.Peer, byte, []byte) bool {
		staleSendCalls.Add(1)
		return false
	}
	testPeerTrySendHook.Store(&countStaleSends)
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
	origSummary := map[tcommon.Hash]struct{}{bid.Hash: {}}
	ps2.chainRequestSummary = origSummary
	ps2.inflight = 1
	ps2.pending[bid.Hash] = bid.Num
	ps2.pendingIDs[bid.Hash] = bid
	ps2.pendingReqSeq[bid.Hash] = 1
	ps2.requestedHashes[bid.Hash] = bid.Num
	ss.requested[bid.Hash] = peer.ID()
	ss.armPeerChainTimerLocked(ps2)
	origTimer := ps2.fetchTimer
	ss.mu.Unlock()

	ss.sendSyncBlockChainForReq(staleChainReq)
	ss.sendFetchBlocksReq(staleFetchReq)

	if got := staleSendCalls.Load(); got != 0 {
		t.Fatalf("stale session-1 requests reached transport %d times, want 0", got)
	}
	ss.mu.Lock()
	stillPending := ps2.inflight == 1 && ps2.pending[bid.Hash] == bid.Num && ps2.chainRequested
	ss.mu.Unlock()
	if !stillPending {
		t.Fatal("stale session-1 outboundSyncRequest rollback cancelled session-2 request state")
	}

	// 5. Out-of-session SendSyncChainProbe against a peer with an active session
	// chainRequested=true must be a complete no-op: 0 transport calls, untouched
	// chainRequestSummary, initialSyncRequested, chainRequested, and fetchTimer (R2-06).
	ss.SendSyncChainProbe(peer, types.BlockID{})
	if got := staleSendCalls.Load(); got != 0 {
		t.Fatalf("SendSyncChainProbe transmitted %d frames while session chainRequested was active, want 0", got)
	}
	ss.mu.Lock()
	probeUntouched := ps2.chainRequested && !ps2.initialSyncRequested && ps2.fetchTimer == origTimer && len(ps2.chainRequestSummary) == 1
	_, hasOrigSummaryHash := ps2.chainRequestSummary[bid.Hash]
	ss.mu.Unlock()
	if !probeUntouched || !hasOrigSummaryHash {
		t.Fatalf("SendSyncChainProbe mutated active session chain state: untouched=%v hasOrig=%v", probeUntouched, hasOrigSummaryHash)
	}
	// Even when probe runs for a peer NOT having chainRequested=true and fails send,
	// it must not set initialSyncRequested or corrupt any session state.
	// Also verify R3-06 atomicity: probe, sync-chain, and fetch dispatch ALL hold
	// ss.mu across ownership validation + peerTrySend so neither StartSync nor
	// timeout failover can interleave between validation and transport enqueue!
	var sawProbeUnderLock atomic.Bool
	var sawFetchUnderLock atomic.Bool
	var sawChainUnderLock atomic.Bool
	checkLockHeld := func(_ *p2p.Peer, code byte, _ []byte) bool {
		locked := !ss.mu.TryLock()
		if !locked {
			ss.mu.Unlock()
		}
		switch code {
		case p2p.MsgSyncBlockChain:
			if locked {
				sawProbeUnderLock.Store(true)
				sawChainUnderLock.Store(true)
			}
		case p2p.MsgFetchInvData:
			if locked {
				sawFetchUnderLock.Store(true)
			}
		}
		return false
	}
	testPeerTrySendHook.Store(&checkLockHeld)

	ss.mu.Lock()
	ps2.chainRequested = false
	ss.mu.Unlock()
	ss.SendSyncChainProbe(peer, types.BlockID{})
	if !sawProbeUnderLock.Load() {
		t.Fatal("R3-06: SendSyncChainProbe released ss.mu before peerTrySend (racy against concurrent StartSync)")
	}
	ss.mu.Lock()
	probeInitReq := ps2.initialSyncRequested
	ss.mu.Unlock()
	if probeInitReq {
		t.Fatal("SendSyncChainProbe mutated ps.initialSyncRequested")
	}

	// Verify concurrent probe waiting on ss.mu while session sets chainRequested=true
	// observes chainRequested=true upon lock acquisition and transmits 0 frames.
	var lateProbeSends atomic.Int32
	countLateSends := func(*p2p.Peer, byte, []byte) bool {
		lateProbeSends.Add(1)
		return true
	}
	testPeerTrySendHook.Store(&countLateSends)
	ss.mu.Lock()
	ps2.chainRequested = false
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		ss.SendSyncChainProbe(peer, types.BlockID{})
	}()
	// Transition chainRequested=true under ss.mu before unlocking so the waiting
	// probe acquires ss.mu immediately after the active request is established.
	time.Sleep(10 * time.Millisecond)
	ps2.chainRequested = true
	ss.mu.Unlock()
	<-probeDone
	if got := lateProbeSends.Load(); got != 0 {
		t.Fatalf("R3-06: probe waiting on ss.mu transmitted %d frames after session set chainRequested=true, want 0", got)
	}

	// Verify R3-06 for sendFetchBlocksReq and sendSyncBlockChainForReq:
	// (a) peerTrySend executes atomically under ss.mu (!ss.mu.TryLock()),
	// (b) a fetch request queued right as timeout failover reassigns the peer/reqSeq
	// under ss.mu observes the stale ownership upon lock acquisition and sends 0 frames.
	testPeerTrySendHook.Store(&checkLockHeld)
	sawChainUnderLock.Store(false)
	sawFetchUnderLock.Store(false)
	ss.mu.Lock()
	ps2.chainSeq++
	ps2.chainRequested = true
	validChainReq := outboundSyncRequest{peer: peer, peerState: ps2, sessionGen: ss.sessionGen, reqSeq: ps2.chainSeq, chain: true}
	bid2 := types.BlockID{Num: 2, Hash: tcommon.Hash{0x22}}
	ps2.fetchReqSeq++
	ps2.inflight = 1
	ps2.pending[bid2.Hash] = bid2.Num
	ps2.pendingIDs[bid2.Hash] = bid2
	ps2.pendingReqSeq[bid2.Hash] = ps2.fetchReqSeq
	ps2.requestedHashes[bid2.Hash] = bid2.Num
	ss.requested[bid2.Hash] = peer.ID()
	validFetchReq := outboundSyncRequest{peer: peer, peerState: ps2, sessionGen: ss.sessionGen, reqSeq: ps2.fetchReqSeq, blocks: []types.BlockID{bid2}}
	ss.mu.Unlock()

	ss.sendSyncBlockChainForReq(validChainReq)
	ss.sendFetchBlocksReq(validFetchReq)
	if !sawChainUnderLock.Load() || !sawFetchUnderLock.Load() {
		t.Fatalf("R3-06: outbound dispatch released ss.mu before peerTrySend: chainUnderLock=%v fetchUnderLock=%v",
			sawChainUnderLock.Load(), sawFetchUnderLock.Load())
	}

	// Concurrent fetch vs timeout reassignment under ss.mu: timeout removes/reassigns
	// bid2 before unlocking; waiting sendFetchBlocksReq transmits 0 frames.
	lateProbeSends.Store(0)
	testPeerTrySendHook.Store(&countLateSends)
	ss.mu.Lock()
	ps2.fetchReqSeq++
	ps2.inflight = 1
	ps2.pending[bid2.Hash] = bid2.Num
	ps2.pendingIDs[bid2.Hash] = bid2
	ps2.pendingReqSeq[bid2.Hash] = ps2.fetchReqSeq
	ss.requested[bid2.Hash] = peer.ID()
	racyFetchReq := outboundSyncRequest{peer: peer, peerState: ps2, sessionGen: ss.sessionGen, reqSeq: ps2.fetchReqSeq, blocks: []types.BlockID{bid2}}
	fetchDone := make(chan struct{})
	go func() {
		defer close(fetchDone)
		ss.sendFetchBlocksReq(racyFetchReq)
	}()
	time.Sleep(10 * time.Millisecond)
	// Simulate timeout failover removing bid2 from ps2 and reassigning to another peer.
	delete(ps2.pending, bid2.Hash)
	delete(ps2.pendingIDs, bid2.Hash)
	delete(ps2.pendingReqSeq, bid2.Hash)
	ps2.inflight = 0
	ss.requested[bid2.Hash] = "replacement-peer:18888"
	ss.mu.Unlock()
	<-fetchDone
	if got := lateProbeSends.Load(); got != 0 {
		t.Fatalf("R3-06: fetch waiting on ss.mu transmitted %d frames after timeout failover reassigned block, want 0", got)
	}
	ss.mu.Lock()
	ownerAfter := ss.requested[bid2.Hash]
	ss.mu.Unlock()
	if ownerAfter != "replacement-peer:18888" {
		t.Fatalf("R3-06: stale fetch corrupted reassigned requested owner: got=%q want=replacement-peer:18888", ownerAfter)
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
	// Staged blocks 6..10 AND StageSyncBodiesReady (pointing to #10, hash-bound)
	// must remain preserved both immediately after stop-height pause AND after ss.Stop() (R2-14).
	blk10Row, ok10, err10 := rawdb.ReadSyncStagedBlockMetadata(bc.DB(), 10)
	if err10 != nil || !ok10 {
		t.Fatalf("staged block #10 metadata missing after stop-height pause: ok=%v err=%v", ok10, err10)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageSyncBodiesReady); err != nil || !ok || row.BlockNum != 10 || row.BlockHash != blk10Row.Hash {
		t.Fatalf("StageSyncBodiesReady after stop-height pause = (%+v, ok=%v, err=%v), want #10 hash=%s", row, ok, err, blk10Row.Hash)
	}
	ss.Stop()
	for n := uint64(6); n <= 10; n++ {
		if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
			t.Fatalf("staged block #%d above stopHeight missing after ss.Stop(): ok=%v err=%v", n, ok, err)
		}
	}
	if row, ok, err := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageSyncBodiesReady); err != nil || !ok || row.BlockNum != 10 || row.BlockHash != blk10Row.Hash {
		t.Fatalf("StageSyncBodiesReady after ss.Stop() = (%+v, ok=%v, err=%v), want #10 hash=%s", row, ok, err, blk10Row.Hash)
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
	// and register a LIFO defer AFTER defer ss.Stop() so any early t.Fatal always
	// clears ss.draining BEFORE ss.Stop() calls waitForDrain().
	ss.drainMu.Lock()
	ss.draining = true
	ss.drainMu.Unlock()
	defer func() {
		ss.drainMu.Lock()
		if ss.draining {
			ss.draining = false
			ss.drainCond.Broadcast()
		}
		ss.drainMu.Unlock()
	}()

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

	// (f) R2-01: Drain pause publishes preservation BEFORE pause.Enter / ss.mu.Lock(),
	// so a concurrent handleFetchedBlock completion that sees ss.pause.Paused()==true
	// BEFORE pauseSyncPreservingStaged even acquires ss.mu or returns must NOT delete
	// its staged row via cleanupOwnedOrphan().
	t.Run("preservation-published-before-drain-pause", func(t *testing.T) {
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		defer ss.Stop()

		p1, close1 := testPeer(t, "stage-preserve:18888")
		defer close1()
		b1 := stubBlock(1, bc.CurrentBlock().Hash())
		b2 := stubBlock(2, b1.Hash())

		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ps1, _ := ss.addPeerStateLocked(p1)
		markPendingLocked(ss, ps1, b2.ID())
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
		defer func() {
			ss.testAfterStageBodyHook.Store(nil)
			select {
			case <-releaseAfter:
			default:
				close(releaseAfter)
			}
		}()

		beforePauseLock := make(chan struct{})
		releasePauseLock := make(chan struct{})
		var pauseOnce sync.Once
		pauseHook := func() {
			pauseOnce.Do(func() {
				close(beforePauseLock)
				<-releasePauseLock
			})
		}
		ss.testBeforePauseSyncLock.Store(&pauseHook)
		defer func() {
			ss.testBeforePauseSyncLock.Store(nil)
			select {
			case <-releasePauseLock:
			default:
				close(releasePauseLock)
			}
		}()

		done := make(chan struct{})
		go func() {
			ss.HandleRawBlock(p1, rawOf(t, b2))
			close(done)
		}()
		select {
		case <-afterStage:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for block #2 post-stage hook")
		}

		// Start pauseSyncPreservingStaged and park it right AFTER pause.Enter()
		// and BEFORE ss.mu.Lock() / doReset()!
		pauseDone := make(chan struct{})
		go func() {
			defer close(pauseDone)
			ss.pauseSyncPreservingStaged(p1, 1, errors.New("local import failure"))
		}()
		select {
		case <-beforePauseLock:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for pauseSyncPreservingStaged beforePauseSyncLock barrier")
		}

		// Resume handleFetchedBlock WHILE pauseSyncPreservingStaged is still parked
		// after pause.Enter() and before ss.mu.Lock(). handleFetchedBlock observes
		// ss.pause.Paused()==true -> enters cleanupOwnedOrphan(); preservation MUST
		// already be published!
		close(releaseAfter)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("handleFetchedBlock did not finish while pauseSyncPreservingStaged was parked before ss.mu.Lock")
		}
		if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), 2); err != nil || !ok {
			t.Fatalf("staged block #2 was deleted by cleanupOwnedOrphan between pause.Enter and ss.mu.Lock: ok=%v err=%v", ok, err)
		}

		close(releasePauseLock)
		<-pauseDone

		ss.Stop()
		if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), 2); err != nil || !ok {
			t.Fatalf("staged block #2 was deleted by ss.Stop() after drain pause preservation: ok=%v err=%v", ok, err)
		}
	})

	// (g) R2-10, R3-03, R3-04:
	// (1) Failed async batch deletes retain stagedDiskOwner AND persist pending
	//     entries on SyncService across drainBufferedBlocksOnce() lifetimes until
	//     a subsequent drain retries and deletes them once the DB fault clears.
	// (2) Atomic multi-row import batch abort (Deleted==0, ProgressError==nil,
	//     DeleteErrors=[2]) retains stagedDiskOwner for ALL rows (including #1!).
	t.Run("failed-delete-retains-ownership-and-pending", func(t *testing.T) {
		baseDB := ethrawdb.NewMemoryDatabase()
		fdb := &failingBatchDeleteDB{Database: baseDB}
		sdb := state.NewDatabase(fdb)
		genesis := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
		if _, _, err := core.SetupGenesisBlock(fdb, genesis); err != nil {
			t.Fatalf("setup genesis: %v", err)
		}
		bc, err := core.NewBlockChain(fdb, sdb, params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("new blockchain: %v", err)
		}
		defer func() { _ = bc.Close() }()
		ss := NewSyncService(bc, nil)
		defer ss.Stop()

		b1 := stubBlock(1, bc.CurrentBlock().Hash())
		b2 := stubBlock(2, b1.Hash())
		if err := bc.InsertBlockWithoutVerify(b1); err != nil {
			t.Fatalf("insert b1: %v", err)
		}
		if err := bc.InsertBlockWithoutVerify(b2); err != nil {
			t.Fatalf("insert b2: %v", err)
		}
		if err := rawdb.WriteSyncStagedBlock(baseDB, b1); err != nil {
			t.Fatalf("stage b1: %v", err)
		}
		// Write a mismatched hash at height #2 so atomic multi-row import batch [b1, b2]
		// aborts validation with Deleted==0, ProgressError==nil, DeleteErrors=[2] (R3-03).
		b2Mismatch := stubBlock(2, tcommon.Hash{0xaa, 0xbb})
		if err := rawdb.WriteSyncStagedBlock(baseDB, b2Mismatch); err != nil {
			t.Fatalf("stage mismatched b2: %v", err)
		}
		ss.stageDiskMu.Lock()
		ss.stagedDiskOwner = map[uint64]stagedDiskEntry{
			1: {hash: b1.Hash(), sessionGen: 1, opToken: 1},
			2: {hash: b2Mismatch.Hash(), sessionGen: 1, opToken: 2},
		}
		ss.stageDiskMu.Unlock()

		deletes := []rawdb.SyncStagedBlockDelete{
			{Number: 1, Hash: b1.Hash()},
			{Number: 2, Hash: b2.Hash()},
		}
		progressRows := []rawdb.StageProgress{
			{Stage: rawdb.StageSyncImport, BlockNum: 2, BlockHash: b2.Hash(), HasBlockHash: true},
		}
		// R3-03a: writeImportedSyncProgress (atomic WriteSyncImportProgressBatch).
		res1 := ss.writeImportedSyncProgress(deletes, progressRows)
		if res1.ProgressError != nil || res1.Deleted != 0 || len(res1.DeleteErrors) != 1 || res1.DeleteErrors[0].Number != 2 {
			t.Fatalf("unexpected atomic abort result: %+v", res1)
		}
		ss.stageDiskMu.Lock()
		_, own1A := ss.stagedDiskOwner[1]
		_, own2A := ss.stagedDiskOwner[2]
		ss.stageDiskMu.Unlock()
		if !own1A || !own2A {
			t.Fatalf("R3-03: atomic WriteSyncImportProgressBatch abort cleared stagedDiskOwner (own1=%v own2=%v)", own1A, own2A)
		}
		if _, ok, err := rawdb.ReadSyncStagedBlock(baseDB, 1); err != nil || !ok {
			t.Fatalf("expected b1 to remain on disk after aborted batch: ok=%v err=%v", ok, err)
		}

		// R3-03b: WriteImportedSyncProgressAndReady (atomic WriteSyncImportProgressAndReadyBatch).
		res2, _, usedAtomic := (syncImportedBatchProgressApplier{service: ss}).WriteImportedSyncProgressAndReady(deletes, progressRows)
		if !usedAtomic || res2.ProgressError != nil || res2.Deleted != 0 || len(res2.DeleteErrors) != 1 || res2.DeleteErrors[0].Number != 2 {
			t.Fatalf("unexpected atomic-and-ready abort result: used=%v res=%+v", usedAtomic, res2)
		}
		ss.stageDiskMu.Lock()
		_, own1B := ss.stagedDiskOwner[1]
		_, own2B := ss.stagedDiskOwner[2]
		ss.stageDiskMu.Unlock()
		if !own1B || !own2B {
			t.Fatalf("R3-03: atomic WriteSyncImportProgressAndReadyBatch abort cleared stagedDiskOwner (own1=%v own2=%v)", own1B, own2B)
		}

		// R3-04: Failed async delete retains stagedDiskOwner AND persists pending
		// delete on SyncService across drainBufferedBlocksOnce() lifetimes!
		fdb.failWrite.Store(true)
		pending := []rawdb.SyncStagedBlockDelete{{Number: 1, Hash: b1.Hash()}}
		ss.flushPendingAsyncStagedDeletes(&pending, false)
		fdb.failWrite.Store(false)

		if len(pending) != 1 || pending[0].Number != 1 {
			t.Fatalf("failed async delete was dropped from pending slice: got=%+v", pending)
		}
		if !ss.hasPendingAsyncDeletes() {
			t.Fatal("R3-04: failed async delete was not retained on SyncService.pendingAsyncDeletes")
		}
		ss.stageDiskMu.Lock()
		_, stillOwned := ss.stagedDiskOwner[1]
		ss.stageDiskMu.Unlock()
		if !stillOwned {
			t.Fatal("failed async delete discarded stagedDiskOwner[1] while row stayed on disk")
		}

		// Discard the stack-local pending slice (simulating drainBufferedBlocksOnce returning)
		// and run a subsequent drainBufferedBlocksOnce() with an empty memory buffer:
		// it MUST retry and delete #1 from disk and clear both pendingAsyncDeletes & stagedDiskOwner[1].
		pending = nil
		ss.drainBufferedBlocksOnce()
		if ss.hasPendingAsyncDeletes() {
			t.Fatal("R3-04: subsequent drainBufferedBlocksOnce() did not retry and clear pendingAsyncDeletes")
		}
		if _, ok, err := rawdb.ReadSyncStagedBlock(baseDB, 1); err != nil || ok {
			t.Fatalf("R3-04: committed staged block #1 still on disk after retry drain: ok=%v err=%v", ok, err)
		}
		ss.stageDiskMu.Lock()
		_, ownedAfterRetry := ss.stagedDiskOwner[1]
		ss.stageDiskMu.Unlock()
		if ownedAfterRetry {
			t.Fatal("R3-04: stagedDiskOwner[1] still present after retry drain deleted row #1")
		}
	})

	// (h) R3-01: Concurrent SetStopAtHeight pause entering while initSessionLocked
	// is inside applySessionStartupPlan must abort session startup, keep
	// IsSyncing()==false, preserve preserveStagedOnStop==true, and survive Stop().
	t.Run("R3-01-initSession-aborts-on-concurrent-stop-height-pause", func(t *testing.T) {
		bc := makeTestChain(t)
		h := NewTronHandler(bc, txpool.New(), nil)
		defer h.Stop()
		ss := NewSyncService(bc, h)
		h.SetSyncService(ss)
		defer ss.Stop()

		p1, close1 := testPeer(t, "r301-peer:18888")
		defer close1()
		h.mu.Lock()
		h.peers[p1.ID()] = &peerState{peer: p1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
		h.mu.Unlock()

		parent := bc.CurrentBlock().Hash()
		for n := int64(1); n <= 3; n++ {
			blk := stubBlock(n, parent)
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(bc.DB(), blk, rawOf(t, blk)); res.StageError != nil {
				t.Fatalf("stage block #%d: %v", n, res.StageError)
			}
			parent = blk.Hash()
		}

		inStartup := make(chan struct{})
		releaseStartup := make(chan struct{})
		var startupOnce sync.Once
		startupHook := func() {
			startupOnce.Do(func() {
				close(inStartup)
				<-releaseStartup
			})
		}
		ss.testInStartupRestore.Store(&startupHook)
		defer func() {
			ss.testInStartupRestore.Store(nil)
			select {
			case <-releaseStartup:
			default:
				close(releaseStartup)
			}
		}()

		startDone := make(chan struct{})
		go func() {
			defer close(startDone)
			ss.StartSyncWithReason(p1, "r301-race")
		}()
		select {
		case <-inStartup:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for initSessionLocked startup restore barrier")
		}

		// Concurrently trigger SetStopAtHeight(0) while initSessionLocked holds ss.mu
		// inside applySessionStartupPlan: pauseAtStopHeight publishes preservation and
		// enters pause BEFORE blocking on ss.mu!
		stopHeightDone := make(chan struct{})
		go func() {
			defer close(stopHeightDone)
			ss.SetStopAtHeight(0)
		}()
		waitPause := time.After(3 * time.Second)
		for !ss.IsPaused() {
			select {
			case <-waitPause:
				t.Fatal("timed out waiting for concurrent SetStopAtHeight(0) to enter pause")
			case <-time.After(1 * time.Millisecond):
			}
		}

		// Release initSessionLocked: it MUST see ss.pause.Paused(), preserve staged
		// rows, quiesce without clearing preserveStagedOnStop, and return false!
		close(releaseStartup)
		<-startDone
		<-stopHeightDone

		if ss.IsSyncing() {
			t.Fatal("R3-01: initSessionLocked activated sync despite concurrent pauseAtStopHeight")
		}
		if !ss.IsPaused() {
			t.Fatal("R3-01: sync lost paused state after initSessionLocked aborted")
		}
		if !ss.preserveStagedOnStop.Load() {
			t.Fatal("R3-01: initSessionLocked cleared preserveStagedOnStop set by concurrent pauseAtStopHeight")
		}
		ss.Stop()
		for n := uint64(1); n <= 3; n++ {
			if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
				t.Fatalf("R3-01: staged block #%d wiped after concurrent SetStopAtHeight + Stop(): ok=%v err=%v", n, ok, err)
			}
		}
	})
}

type failingBatchDeleteDB struct {
	ethdb.Database
	failWrite    atomic.Bool
	onWriteHook  atomic.Pointer[func()]
	onDeleteHook atomic.Pointer[func()]
}

type failingWriteBatch struct {
	ethdb.Batch
	db *failingBatchDeleteDB
}

func (d *failingBatchDeleteDB) NewBatch() ethdb.Batch {
	return &failingWriteBatch{Batch: d.Database.NewBatch(), db: d}
}

func (d *failingBatchDeleteDB) NewBatchWithSize(size int) ethdb.Batch {
	return &failingWriteBatch{Batch: d.Database.NewBatchWithSize(size), db: d}
}

func (b *failingWriteBatch) Write() error {
	if hook := b.db.onWriteHook.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	if b.db.failWrite.Load() {
		return errors.New("injected batch write failure")
	}
	return b.Batch.Write()
}

func (d *failingBatchDeleteDB) Delete(key []byte) error {
	if hook := d.onDeleteHook.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	if d.failWrite.Load() {
		return errors.New("injected delete failure")
	}
	return d.Database.Delete(key)
}

func (d *failingBatchDeleteDB) DeleteRange(start, end []byte) error {
	if hook := d.onDeleteHook.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	if d.failWrite.Load() {
		return errors.New("injected delete-range failure")
	}
	return d.Database.DeleteRange(start, end)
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
		ss.drainBufferedBlocks()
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

	// (b) R3-02: Transient metadata I/O error driven through production
	// drainBufferedBlocksOnce():
	// (1) If replacement session gen3 starts AFTER commitDecodedBufferedBatchGen
	//     returns the error and BEFORE pauseSyncPreservingStagedIfGen runs, the
	//     stale gen2 error must NOT pause or reset gen3 (and must keep row #1).
	// (2) When gen matches (no replacement), drainBufferedBlocksOnce() pauses,
	//     resets, and preserves staged row #1.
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
	badEntry2 := syncdl.BufferedBlock{Raw: []byte{0x03}, Hash: goodB1.Hash(), Num: 1, Peer: pBad}
	ss2.blockBuffer[1] = badEntry2
	ss2.bufferedHash[goodB1.Hash()] = struct{}{}
	ss2.blockPath[1] = goodB1.Hash()
	ss2.mu.Unlock()

	afterErr := make(chan struct{})
	releaseAfterErr := make(chan struct{})
	var errOnce sync.Once
	afterErrHook := func() {
		errOnce.Do(func() {
			close(afterErr)
			<-releaseAfterErr
		})
	}
	ss2.testAfterDecodeCommitErr.Store(&afterErrHook)
	defer func() {
		ss2.testAfterDecodeCommitErr.Store(nil)
		select {
		case <-releaseAfterErr:
		default:
			close(releaseAfterErr)
		}
	}()

	// Arm fgdb.failNextGet right before commitDecodedBufferedBatchGen so earlier
	// drain setup reads succeed and the metadata read inside commit fails cleanly.
	armFailBeforeCommit := func() {
		fgdb.failNextGet.Store(true)
	}
	ss2.testBeforeDecodeCommit.Store(&armFailBeforeCommit)
	defer ss2.testBeforeDecodeCommit.Store(nil)

	drainErrDone := make(chan struct{})
	go func() {
		defer close(drainErrDone)
		ss2.drainBufferedBlocks()
	}()
	select {
	case <-afterErr:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for production drain testAfterDecodeCommitErr barrier")
	}
	ss2.testBeforeDecodeCommit.Store(nil)
	ss2.testAfterDecodeCommitErr.Store(nil)
	fgdb.failNextGet.Store(false)

	// Admit replacement session gen3 right in the R3-02 post-error window!
	ss2.mu.Lock()
	ss2.doReset()
	if !ss2.initSessionLocked(time.Now()) {
		ss2.mu.Unlock()
		t.Fatal("replacement initSessionLocked failed")
	}
	gen3 := ss2.sessionGen
	ss2.mu.Unlock()

	close(releaseAfterErr)
	<-drainErrDone

	if ss2.IsPaused() {
		t.Fatal("R3-02: stale decode commitErr paused replacement session gen3")
	}
	ss2.mu.Lock()
	curGen := ss2.sessionGen
	curSyncing := ss2.syncing.Load()
	ss2.mu.Unlock()
	if !curSyncing || curGen != gen3 {
		t.Fatalf("R3-02: stale decode commitErr reset replacement session gen3: syncing=%v gen=%d want=%d", curSyncing, curGen, gen3)
	}
	if rowStill, okStill, errStill := rawdb.ReadSyncStagedBlockMetadata(baseDB, 1); errStill != nil || !okStill || rowStill.Hash != goodB1.Hash() {
		t.Fatalf("staged row #1 deleted despite transient metadata read error: row=%+v ok=%v err=%v", rowStill, okStill, errStill)
	}

	// Non-superseded matching gen through production drainBufferedBlocksOnce() MUST pause & preserve row #1.
	ss2.mu.Lock()
	ss2.blockBuffer[1] = badEntry2
	ss2.bufferedHash[goodB1.Hash()] = struct{}{}
	ss2.blockPath[1] = goodB1.Hash()
	ss2.mu.Unlock()
	ss2.testBeforeDecodeCommit.Store(&armFailBeforeCommit)
	ss2.drainBufferedBlocks()
	ss2.testBeforeDecodeCommit.Store(nil)
	fgdb.failNextGet.Store(false)
	if !ss2.IsPaused() || ss2.IsSyncing() {
		t.Fatalf("matching-gen metadata I/O error did not pause+reset sync: paused=%v syncing=%v", ss2.IsPaused(), ss2.IsSyncing())
	}
	if rowStill2, okStill2, errStill2 := rawdb.ReadSyncStagedBlockMetadata(baseDB, 1); errStill2 != nil || !okStill2 || rowStill2.Hash != goodB1.Hash() {
		t.Fatalf("staged row #1 deleted on matching-gen metadata I/O error: row=%+v ok=%v err=%v", rowStill2, okStill2, errStill2)
	}

	// (c) R3-02: handleFetchedBlock stage failure pauses + resets atomically under
	// ss.mu (pauseSyncLocked) so a stale stage failure never pauses a replacement
	// session AND a matching-gen stage failure pauses cleanly without an unlock gap.
	baseStageDB := ethrawdb.NewMemoryDatabase()
	stageFDB := &failingBatchDeleteDB{Database: baseStageDB}
	if _, _, err := core.SetupGenesisBlock(stageFDB, genesis); err != nil {
		t.Fatalf("setup genesis stage db: %v", err)
	}
	bc3, err := core.NewBlockChain(stageFDB, state.NewDatabase(stageFDB), params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("new blockchain stage db: %v", err)
	}
	t.Cleanup(func() { _ = bc3.Close() })
	ss3 := NewSyncService(bc3, nil)
	defer ss3.Stop()

	pStage, closeStage := testPeer(t, "stage-fail-peer:18888")
	defer closeStage()
	sb1 := stubBlock(1, bc3.CurrentBlock().Hash())

	// Case 1: Session is replaced while handleFetchedBlock is paused right after
	// stageResult.Failed() -> stale check under ss.mu drops the old failure without
	// pausing or resetting the replacement session.
	ss3.mu.Lock()
	ss3.initSessionLocked(time.Now())
	psStage, _ := ss3.addPeerStateLocked(pStage)
	markPendingLocked(ss3, psStage, sb1.ID())
	ss3.mu.Unlock()

	afterStageFail := make(chan struct{})
	releaseStageFail := make(chan struct{})
	var sfOnce sync.Once
	sfHook := func(uint64) {
		sfOnce.Do(func() {
			close(afterStageFail)
			<-releaseStageFail
		})
	}
	ss3.testAfterStageBodyHook.Store(&sfHook)
	defer func() {
		ss3.testAfterStageBodyHook.Store(nil)
		select {
		case <-releaseStageFail:
		default:
			close(releaseStageFail)
		}
	}()

	stageFDB.failWrite.Store(true)
	stageDone := make(chan struct{})
	go func() {
		defer close(stageDone)
		ss3.HandleRawBlock(pStage, rawOf(t, sb1))
	}()
	select {
	case <-afterStageFail:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for handleFetchedBlock post-stage-failure barrier")
	}
	ss3.testAfterStageBodyHook.Store(nil)
	stageFDB.failWrite.Store(false)

	ss3.mu.Lock()
	ss3.doReset()
	if !ss3.initSessionLocked(time.Now()) {
		ss3.mu.Unlock()
		t.Fatal("replacement session init failed")
	}
	genRep := ss3.sessionGen
	ss3.mu.Unlock()

	close(releaseStageFail)
	<-stageDone

	if ss3.IsPaused() || !ss3.IsSyncing() || ss3.sessionGenAtomic.Load() != genRep {
		t.Fatalf("R3-02: stale handleFetchedBlock stage failure disrupted replacement session: paused=%v syncing=%v gen=%d want=%d",
			ss3.IsPaused(), ss3.IsSyncing(), ss3.sessionGenAtomic.Load(), genRep)
	}

	// Case 2: Matching-gen stage failure pauses + resets atomically under ss.mu.
	ss3.mu.Lock()
	psStage2, _ := ss3.addPeerStateLocked(pStage)
	markPendingLocked(ss3, psStage2, sb1.ID())
	ss3.mu.Unlock()
	stageFDB.failWrite.Store(true)
	ss3.HandleRawBlock(pStage, rawOf(t, sb1))
	stageFDB.failWrite.Store(false)
	if !ss3.IsPaused() || ss3.IsSyncing() {
		t.Fatalf("R3-02: matching-gen handleFetchedBlock stage failure did not pause+reset atomically: paused=%v syncing=%v",
			ss3.IsPaused(), ss3.IsSyncing())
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
	var finishSettled atomic.Bool
	var enqueuedHonestChain atomic.Bool
	var failoverBeforeCommit atomic.Bool
	honestSentChain := make(chan *corepb.BlockInventory, 1)
	go func() {
		for {
			body, err := p2p.ReadFrameBody(d2)
			if err != nil {
				return
			}
			code, payload, err := p2p.UnwrapPostHandshake(body)
			if err != nil {
				continue
			}
			if code == p2p.MsgSyncBlockChain {
				var inv corepb.BlockInventory
				if proto.Unmarshal(payload, &inv) == nil && inv.GetType() == corepb.BlockInventory_SYNC && len(inv.GetIds()) > 0 {
					select {
					case honestSentChain <- &inv:
					default:
					}
				}
			}
		}
	}()
	// Inspect at the EXACT synchronous enqueue moment (zero pipe lag): canonical
	// head MUST already have block A (#1) folded & published AND sess.Finish() MUST
	// have returned BEFORE failover SYNC_BLOCK_CHAIN is enqueued to honestPeer.
	inspectFailoverSend := func(p *p2p.Peer, code byte, payload []byte) bool {
		if p == honestPeer && code == p2p.MsgSyncBlockChain {
			curHead := bc.CurrentBlock()
			if curHead == nil || curHead.Number() < 1 || !finishSettled.Load() {
				failoverBeforeCommit.Store(true)
			}
			enqueuedHonestChain.Store(true)
		}
		if ts, ok := any(p).(peerTrySender); ok {
			return ts.TrySend(code, payload)
		}
		p.Send(code, payload)
		return !p.IsClosed()
	}
	prevFailoverHook := testPeerTrySendHook.Swap(&inspectFailoverSend)
	defer testPeerTrySendHook.Store(prevFailoverHook)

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
	// settled before failover AND verifying at synchronous enqueue time).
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
	// Register LIFO defer AFTER defer ss.Stop() so any early t.Fatal releases
	// the drain barrier BEFORE ss.Stop() waits for the drain to exit.
	defer func() {
		ss.testAfterDrainCommitFinish.Store(nil)
		select {
		case <-releaseFinish:
		default:
			close(releaseFinish)
		}
	}()

	var foldHookRan atomic.Bool
	core.SetCommitFoldHookForTest(func(number uint64) error {
		if number == 1 {
			foldHookRan.Store(true)
			time.Sleep(30 * time.Millisecond)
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
	// honestPeer must NOT have had failover SYNC_BLOCK_CHAIN enqueued yet!
	if enqueuedHonestChain.Load() {
		t.Fatal("failover SYNC_BLOCK_CHAIN was enqueued BEFORE sess.Finish() barrier released")
	}
	close(releaseFinish)

	// Wait for failover SYNC_BLOCK_CHAIN to arrive on honestPeer FIRST, then check ordering flags.
	select {
	case <-honestSentChain:
	case <-time.After(3 * time.Second):
		t.Fatal("expected failover to honestPeer after sess.Finish() completed")
	}
	ss.waitForDrain()

	if !foldHookRan.Load() || !finishSettled.Load() || !enqueuedHonestChain.Load() {
		t.Fatalf("block A fold / sess.Finish() / failover did not complete: foldRan=%v finishSettled=%v enqueued=%v",
			foldHookRan.Load(), finishSettled.Load(), enqueuedHonestChain.Load())
	}
	if failoverBeforeCommit.Load() {
		t.Fatal("failover enqueued SYNC_BLOCK_CHAIN BEFORE block A folded/published and sess.Finish() completed")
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

	// R2-03: BOTH (1) suffix delete error (delErr != nil) AND (2) full-reset disk
	// purge error (resetErr != nil) inside finalizeDeferredBadSyncRejection must
	// preserve staged rows, pause, and reset atomically under ss.mu while blocking
	// concurrent StartSyncWithReason replacement admission.
	for _, errCase := range []string{"suffix-delete-error", "full-reset-error"} {
		t.Run(errCase, func(t *testing.T) {
			baseErrDB := ethrawdb.NewMemoryDatabase()
			errDB := &failingBatchDeleteDB{Database: baseErrDB}
			genesisErr := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
			if _, _, err := core.SetupGenesisBlock(errDB, genesisErr); err != nil {
				t.Fatalf("setup genesis: %v", err)
			}
			bcErr, err := core.NewBlockChain(errDB, state.NewDatabase(errDB), params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("new blockchain: %v", err)
			}
			defer func() { _ = bcErr.Close() }()
			hErr := NewTronHandler(bcErr, txpool.New(), nil)
			defer hErr.Stop()
			ssErr := NewSyncService(bcErr, hErr)
			hErr.SetSyncService(ssErr)
			defer ssErr.Stop()

			admitPeer, closeAdmit := testPeer(t, "concurrent-admit-"+errCase+":18888")
			defer closeAdmit()
			hErr.mu.Lock()
			hErr.peers[admitPeer.ID()] = &peerState{peer: admitPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			hErr.mu.Unlock()

			bErr1 := stubBlock(1, bcErr.CurrentBlock().Hash())
			if err := rawdb.WriteSyncStagedBlock(baseErrDB, bErr1); err != nil {
				t.Fatalf("stage bErr1: %v", err)
			}
			ssErr.mu.Lock()
			ssErr.initSessionLocked(time.Now())
			genErr := ssErr.sessionGen
			ssErr.importingHash = map[tcommon.Hash]uint64{bErr1.Hash(): 1}
			ssErr.stageDiskMu.Lock()
			ssErr.stagedDiskOwner = map[uint64]stagedDiskEntry{
				1: {hash: bErr1.Hash(), sessionGen: genErr, opToken: 1},
			}
			ssErr.stageDiskMu.Unlock()
			ssErr.mu.Unlock()

			// While finalizeDeferredBadSyncRejection holds ssErr.mu inside the failing
			// DB write/delete, launch a concurrent StartSyncWithReason(admitPeer) and wait
			// until it reaches testBeforeStartSyncLock right before ssErr.mu.Lock().
			admitAtLock := make(chan struct{})
			admitDone := make(chan struct{})
			var admitOnce sync.Once
			admitHook := func() {
				admitOnce.Do(func() { close(admitAtLock) })
			}
			ssErr.testBeforeStartSyncLock.Store(&admitHook)
			defer ssErr.testBeforeStartSyncLock.Store(nil)

			var spawnOnce sync.Once
			var admitSpawned atomic.Bool
			triggerConcurrentAdmit := func() {
				spawnOnce.Do(func() {
					admitSpawned.Store(true)
					go func() {
						defer close(admitDone)
						ssErr.StartSyncWithReason(admitPeer, "concurrent-admit-"+errCase)
					}()
					select {
					case <-admitAtLock:
					case <-time.After(2 * time.Second):
					}
				})
			}

			// Hook both batch Write and direct Delete/DeleteRange so whichever DB
			// primitive the cleanup path invokes spawns concurrent admission while
			// finalizeDeferredBadSyncRejection holds ssErr.mu.
			errDB.onWriteHook.Store(&triggerConcurrentAdmit)
			defer errDB.onWriteHook.Store(nil)
			errDB.onDeleteHook.Store(&triggerConcurrentAdmit)
			defer errDB.onDeleteHook.Store(nil)

			var rej deferredBadSyncRejection
			if errCase == "suffix-delete-error" {
				rej = deferredBadSyncRejection{
					active:         true,
					batchGen:       genErr,
					blockNum:       1,
					stagedToDelete: []rawdb.SyncStagedBlockDelete{{Number: 1, Hash: bErr1.Hash()}},
				}
			} else {
				rej = deferredBadSyncRejection{
					active:           true,
					batchGen:         genErr,
					blockNum:         1,
					resetAndFailover: true,
				}
			}

			errDB.failWrite.Store(true)
			ssErr.finalizeDeferredBadSyncRejection(rej, false)
			errDB.failWrite.Store(false)

			if !admitSpawned.Load() {
				t.Fatalf("%s: DB failure hook never fired to spawn concurrent admission", errCase)
			}

			select {
			case <-admitDone:
			case <-time.After(2 * time.Second):
				t.Fatal("concurrent StartSyncWithReason did not finish after finalizeDeferredBadSyncRejection")
			}

			if !ssErr.IsPaused() || ssErr.IsSyncing() || ssErr.IsSyncPeer(admitPeer.ID()) {
				t.Fatalf("%s did not pause+reset atomically against concurrent admission: paused=%v syncing=%v peerAdmitted=%v",
					errCase, ssErr.IsPaused(), ssErr.IsSyncing(), ssErr.IsSyncPeer(admitPeer.ID()))
			}
			if !ssErr.preserveStagedOnStop.Load() {
				t.Fatalf("%s did not mark staged rows preserved", errCase)
			}
			if _, ok, err := rawdb.ReadSyncStagedBlock(baseErrDB, 1); err != nil || !ok {
				t.Fatalf("%s lost staged block #1 on disk: ok=%v err=%v", errCase, ok, err)
			}
			ssErr.mu.Lock()
			remImporting := len(ssErr.importingHash)
			ssErr.mu.Unlock()
			if remImporting != 0 {
				t.Fatalf("%s left %d importingHash entries", errCase, remImporting)
			}
		})
	}
}

type failingIterDB struct {
	ethdb.Database
	failIter        atomic.Bool
	failDelete      atomic.Bool
	failReadyPut    atomic.Bool
	failStageGet    atomic.Bool
	countStageGets  atomic.Bool
	stageGetCount   atomic.Int32
	stageGetSkip    atomic.Int32
	hitReadyPut     atomic.Bool
	hitPruneDelete  atomic.Bool
	hitStageReadErr atomic.Bool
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

func (d *failingIterDB) Delete(key []byte) error {
	if d.failDelete.Load() {
		d.hitPruneDelete.Store(true)
		return errors.New("injected prune delete error")
	}
	return d.Database.Delete(key)
}

func (d *failingIterDB) DeleteRange(start, end []byte) error {
	if d.failDelete.Load() {
		d.hitPruneDelete.Store(true)
		return errors.New("injected prune DeleteRange error")
	}
	return d.Database.DeleteRange(start, end)
}

func (d *failingIterDB) Put(key, value []byte) error {
	if d.failReadyPut.Load() && bytes.Contains(key, []byte(rawdb.StageSyncBodiesReady)) {
		d.hitReadyPut.Store(true)
		return errors.New("injected ready progress put error")
	}
	return d.Database.Put(key, value)
}

func (d *failingIterDB) Get(key []byte) ([]byte, error) {
	if bytes.Contains(key, []byte(rawdb.StageSyncBodiesReady)) {
		if d.countStageGets.Load() {
			d.stageGetCount.Add(1)
		}
		if d.failStageGet.Load() && d.stageGetSkip.Add(-1) < 0 {
			d.hitStageReadErr.Store(true)
			return nil, errors.New("injected stage progress read error")
		}
	}
	return d.Database.Get(key)
}

func (d *failingIterDB) Has(key []byte) (bool, error) {
	return d.Database.Has(key)
}

type failingIterBatch struct {
	ethdb.Batch
	db *failingIterDB
}

func (d *failingIterDB) NewBatch() ethdb.Batch {
	return &failingIterBatch{Batch: d.Database.NewBatch(), db: d}
}

func (d *failingIterDB) NewBatchWithSize(size int) ethdb.Batch {
	return &failingIterBatch{Batch: d.Database.NewBatchWithSize(size), db: d}
}

func (b *failingIterBatch) Write() error {
	if b.db.failDelete.Load() {
		b.db.hitPruneDelete.Store(true)
		return errors.New("injected prune batch delete error")
	}
	return b.Batch.Write()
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
	// Register LIFO defer AFTER defer ss.Stop() so any early t.Fatal releases
	// the startup barrier BEFORE ss.Stop() waits on ss.mu.
	defer func() {
		ss.testInStartupRestore.Store(nil)
		select {
		case <-releaseRestore:
		default:
			close(releaseRestore)
		}
	}()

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
	// All 5 staged blocks must still exist on disk (not pruned by transient error, NET-23)
	// AND must survive an orderly ss.Stop() while startup state is unresolved (R2-02)!
	fdb.failIter.Store(false)
	ss.Stop()
	for n := uint64(1); n <= 5; n++ {
		if _, ok, err := rawdb.ReadSyncStagedBlock(baseDB, n); err != nil || !ok {
			t.Fatalf("valid staged block #%d lost after interrupted startup + ss.Stop(): ok=%v err=%v", n, ok, err)
		}
	}
	// Re-enable SyncService after shutdown test.
	ss.Start()

	// Real production fault injection through initSessionLocked & applySessionStartupPlan for:
	// (a) ReadyRefreshError (Put failure on StageSyncBodiesReady -> interrupts at RefreshBodiesReady),
	// (b) final SyncPipelineOrderCheck read error (Get failure on StageSyncFinish AFTER earlier
	//     steps complete -> interrupts specifically at CheckSyncPipelineOrder),
	// (c) PruneError (corrupt staged row #6 + Delete failure on prune -> interrupts at RestoreStagedBodies).
	startupPlan := syncdl.PlanSessionStartup(syncdl.SessionStartupInput{
		Head:         bc.CurrentBlock().Number(),
		RestoreLimit: maxFetchBatch,
	})

	fdb.hitReadyPut.Store(false)
	fdb.failReadyPut.Store(true)
	ss.mu.Lock()
	readyRes := ss.applySessionStartupPlan(bc.CurrentBlock(), startupPlan)
	okReadyFail := ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	fdb.failReadyPut.Store(false)
	if !fdb.hitReadyPut.Load() {
		t.Fatal("StageSyncBodiesReady Put fault injector did not fire")
	}
	if !readyRes.Interrupted || readyRes.ErrorStep != syncdl.SessionStartupRefreshBodiesReady {
		t.Fatalf("ready refresh fault interrupted=(%v, %v), want (true, %v)", readyRes.Interrupted, readyRes.ErrorStep, syncdl.SessionStartupRefreshBodiesReady)
	}
	if okReadyFail || ss.IsSyncing() {
		t.Fatal("initSessionLocked activated sync despite injected StageSyncBodiesReady write failure")
	}

	// Measure exact StageSyncBodiesReady Get() count across a clean startup plan run so
	// we fail specifically on the final read inside CheckSyncPipelineProgressOrder (Step 8).
	fdb.stageGetCount.Store(0)
	fdb.countStageGets.Store(true)
	ss.mu.Lock()
	_ = ss.applySessionStartupPlan(bc.CurrentBlock(), startupPlan)
	ss.mu.Unlock()
	fdb.countStageGets.Store(false)
	totalReadyGets := fdb.stageGetCount.Load()
	if totalReadyGets < 2 {
		t.Fatalf("expected >= 2 StageSyncBodiesReady reads during startup plan, got %d", totalReadyGets)
	}
	skipBeforeFinalOrderCheck := totalReadyGets - 1
	fdb.hitStageReadErr.Store(false)
	fdb.stageGetSkip.Store(skipBeforeFinalOrderCheck)
	fdb.failStageGet.Store(true)
	ss.mu.Lock()
	orderRes := ss.applySessionStartupPlan(bc.CurrentBlock(), startupPlan)
	ss.mu.Unlock()
	fdb.failStageGet.Store(false)
	if !fdb.hitStageReadErr.Load() {
		t.Fatal("StageSyncBodiesReady read fault injector did not fire")
	}
	if !orderRes.Interrupted || orderRes.ErrorStep != syncdl.SessionStartupCheckSyncPipelineOrder || len(orderRes.SyncPipelineOrderErrors) == 0 {
		t.Fatalf("order-check fault interrupted=(%v, %v, errs=%d), want (true, %v, >0)",
			orderRes.Interrupted, orderRes.ErrorStep, len(orderRes.SyncPipelineOrderErrors), syncdl.SessionStartupCheckSyncPipelineOrder)
	}
	fdb.stageGetSkip.Store(skipBeforeFinalOrderCheck)
	fdb.failStageGet.Store(true)
	ss.mu.Lock()
	okOrderFail := ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	fdb.failStageGet.Store(false)
	if okOrderFail || ss.IsSyncing() {
		t.Fatal("initSessionLocked activated sync despite injected final CheckSyncPipelineOrder read error")
	}

	// Inject corrupt staged row #6 with failing Delete so PruneStaleStagedBodyTail fails cleanly.
	corruptKey6 := append([]byte("sync-staged-block-v1-"), 0, 0, 0, 0, 0, 0, 0, 6)
	if err := baseDB.Put(corruptKey6, []byte{0xff, 0xff, 0xff}); err != nil {
		t.Fatalf("write corrupt row #6: %v", err)
	}
	fdb.hitPruneDelete.Store(false)
	fdb.failDelete.Store(true)
	ss.mu.Lock()
	ss.blockBuffer = make(map[uint64]syncdl.BufferedBlock)
	ss.bufferedHash = make(map[tcommon.Hash]struct{})
	ss.blockPath = syncdl.NewBlockPath()
	pruneRes := ss.applySessionStartupPlan(bc.CurrentBlock(), startupPlan)
	okPruneFail := ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	fdb.failDelete.Store(false)
	if !fdb.hitPruneDelete.Load() {
		t.Fatal("PruneStaleStagedBodyTail Delete fault injector did not fire")
	}
	if !pruneRes.Interrupted || pruneRes.ErrorStep != syncdl.SessionStartupRestoreStagedBodies || pruneRes.StagedBodyRestore.PruneError == nil {
		t.Fatalf("prune fault interrupted=(%v, %v, pruneErr=%v), want (true, %v, non-nil)",
			pruneRes.Interrupted, pruneRes.ErrorStep, pruneRes.StagedBodyRestore.PruneError, syncdl.SessionStartupRestoreStagedBodies)
	}
	if okPruneFail || ss.IsSyncing() {
		t.Fatal("initSessionLocked activated sync despite injected prune Delete failure")
	}
	_ = baseDB.Delete(corruptKey6)

	// Once transient errors clear, StartSyncWithReason succeeds and restores all 5 blocks!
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

	// R2-12: Active drain hitting a transient iterator read error must pause and
	// preserve staged rows instead of falling through to resetIfWedgedIdleSession -> wipe.
	ss.mu.Lock()
	// Clear block #1 from memory buffer (keeping #2..#5 buffered and #1..#5 on disk)
	// so active drain must invoke RestoreStagedBodies(from=1) and hit fdb.failIter!
	delete(ss.blockBuffer, 1)
	ss.mu.Unlock()
	fdb.failIter.Store(true)
	ss.drainBufferedBlocksOnce()
	fdb.failIter.Store(false)
	if !ss.IsPaused() {
		t.Fatal("active drain did not pause on unresolved staged-body restore iterator error (R2-12)")
	}
	ss.Stop()
	for n := uint64(1); n <= 5; n++ {
		if _, ok, err := rawdb.ReadSyncStagedBlock(baseDB, n); err != nil || !ok {
			t.Fatalf("active drain restore error + Stop() lost staged block #%d: ok=%v err=%v", n, ok, err)
		}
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
		d0 := ps.fetchDeadline
		ss.mu.Unlock()

		// Deliver b1 at 30ms and b2 at 65ms -> directly assert ps.fetchDeadline
		// advances on BOTH receipts (d1 > d0 and d2 > d1), AND verify the peer
		// stays alive past initial 60ms via lazy re-arm then times out on stall.
		startAt := time.Now()
		time.Sleep(30 * time.Millisecond)
		if !ss.HandleRawBlock(peer, rawOf(t, b1)) {
			t.Fatal("b1 not consumed")
		}
		ss.mu.Lock()
		d1 := ps.fetchDeadline
		ss.mu.Unlock()
		if !d1.After(d0) {
			t.Fatalf("b1 did not extend ps.fetchDeadline: d0=%v d1=%v", d0, d1)
		}
		time.Sleep(35 * time.Millisecond)
		if !ss.IsSyncing() {
			t.Fatal("active peer timed out prematurely before extended fetchDeadline")
		}
		b2At := time.Now()
		if !ss.HandleRawBlock(peer, rawOf(t, b2)) {
			t.Fatal("b2 not consumed")
		}
		ss.mu.Lock()
		d2 := ps.fetchDeadline
		ss.mu.Unlock()
		if !d2.After(d1) {
			t.Fatalf("b2 did not extend ps.fetchDeadline: d1=%v d2=%v", d1, d2)
		}
		// Poll tightly (every 5ms) so a missing second extension (~90ms total expiry)
		// cannot slip past a coarse poll interval: peer MUST still be alive at
		// 100ms total (>= 35ms after b2) and time out cleanly after b2's 60ms window.
		var timedOutAt time.Time
		pollTicker := time.NewTicker(5 * time.Millisecond)
		defer pollTicker.Stop()
		deadline := time.After(350 * time.Millisecond)
		for timedOutAt.IsZero() {
			select {
			case <-pollTicker.C:
				if !ss.IsSyncing() {
					timedOutAt = time.Now()
				}
			case <-deadline:
				t.Fatal("partial batch stall did not time out after final partial receipt")
			}
		}
		afterB2 := timedOutAt.Sub(b2At)
		totalElapsed := timedOutAt.Sub(startAt)
		if afterB2 < 45*time.Millisecond || totalElapsed < 110*time.Millisecond {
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
