package net

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	stdnet "net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	synctest.Test(t, func(t *testing.T) {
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
			<-cbEntered
		}
		atTimerWait := make(chan struct{})
		var timerWaitOnce sync.Once
		timerWaitHook := func() {
			timerWaitOnce.Do(func() { close(atTimerWait) })
		}
		ssT.testBeforeTimerWait.Store(&timerWaitHook)
		defer ssT.testBeforeTimerWait.Store(nil)

		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			ssT.Stop()
		}()
		// synctest.Wait blocks until Stop() is durably parked on timerWG.Wait() (zero sleep).
		<-atTimerWait
		synctest.Wait()
		select {
		case <-stopDone:
			t.Fatal("Stop() returned before in-flight timerWG callbacks exited")
		default:
		}
		close(cbRelease)
		synctest.Wait()
		select {
		case <-stopDone:
		default:
			t.Fatal("Stop() did not finish after timerWG callbacks exited")
		}
	})

	// (b) Verify Stop() independently joins an admitted StartSyncWithReason
	// through post-lock dispatch (with NO timer callbacks blocked).
	synctest.Test(t, func(t *testing.T) {
		bc := makeTestChain(t)
		h := NewTronHandler(bc, txpool.New(), nil)
		defer h.Stop()
		ss := NewSyncService(bc, h)
		h.SetSyncService(ss)

		dropSend := func(*p2p.Peer, byte, []byte) bool { return false }
		prevHook := testPeerTrySendHook.Swap(&dropSend)
		defer testPeerTrySendHook.Store(prevHook)

		c1, c2 := stdnet.Pipe()
		defer c1.Close()
		defer c2.Close()
		peer := p2p.NewPeer(c1, "stop-join-peer:18888", false, h)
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
		<-startEntered

		atStartOpWait := make(chan struct{})
		var startOpWaitOnce sync.Once
		startOpWaitHook := func() {
			startOpWaitOnce.Do(func() { close(atStartOpWait) })
		}
		ss.testBeforeStartOpWait.Store(&startOpWaitHook)
		defer ss.testBeforeStartOpWait.Store(nil)

		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			ss.Stop()
		}()
		// synctest.Wait proves Stop() is durably parked on startOpWG.Wait() (zero sleep).
		<-atStartOpWait
		synctest.Wait()
		select {
		case <-stopDone:
			t.Fatal("Stop() returned before admitted StartSyncWithReason finished dispatch")
		default:
		}
		close(startRelease)
		synctest.Wait()
		select {
		case <-stopDone:
		default:
			t.Fatal("Stop() did not finish after StartSyncWithReason exited")
		}
		<-startDone
	})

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

	// Attached sync peer MUST receive 0 probes even when chainRequested == false
	// (prevents out-of-band probes from wedging attached sessions or violating Java tip monotonicity).
	ss.mu.Lock()
	ps2.chainRequested = false
	ss.mu.Unlock()
	ss.SendSyncChainProbe(peer, types.BlockID{})
	if sawProbeUnderLock.Load() {
		t.Fatal("R3-06: SendSyncChainProbe sent a probe to an attached sync peer with chainRequested==false, want 0")
	}
	ss.mu.Lock()
	probeInitReq := ps2.initialSyncRequested
	ss.mu.Unlock()
	if probeInitReq {
		t.Fatal("SendSyncChainProbe mutated ps.initialSyncRequested")
	}

	// Unattached peer MUST execute SendSyncChainProbe atomically under ss.mu (!ss.mu.TryLock()).
	pUnattached, closeUnattached := testPeer(t, "unattached-probe-lock-peer:18888")
	defer closeUnattached()
	ss.SendSyncChainProbe(pUnattached, types.BlockID{})
	if !sawProbeUnderLock.Load() {
		t.Fatal("R3-06: SendSyncChainProbe on unattached peer released ss.mu before peerTrySend")
	}

	// Verify concurrent probe waiting on ss.mu while session attaches the peer
	// observes attachment upon lock acquisition and transmits 0 frames.
	var lateProbeSends atomic.Int32
	countLateSends := func(*p2p.Peer, byte, []byte) bool {
		lateProbeSends.Add(1)
		return true
	}
	testPeerTrySendHook.Store(&countLateSends)
	ss.mu.Lock()
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		ss.SendSyncChainProbe(pUnattached, types.BlockID{})
	}()
	// Attach pUnattached under ss.mu before unlocking so the waiting probe
	// acquires ss.mu immediately after attachment.
	time.Sleep(10 * time.Millisecond)
	_, _ = ss.addPeerStateLocked(pUnattached)
	ss.mu.Unlock()
	select {
	case <-probeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("R3-06: timed out waiting for concurrent SendSyncChainProbe")
	}
	ss.mu.Lock()
	ss.removePeerStateLocked(pUnattached.ID(), true)
	ss.mu.Unlock()
	if got := lateProbeSends.Load(); got != 0 {
		t.Fatalf("R3-06: probe waiting on ss.mu transmitted %d frames after peer attached to session, want 0", got)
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

	// 6. R3-06 probe-first response ownership + paused sendFetchBlocksReq check:
	// (a) Probe enqueued before StartSyncWithReason records pendingChainProbes[pProbe],
	//     causing StartSyncWithReason to defer attaching pProbe while probe is active,
	//     and causing HandleChainInventory to consume the probe reply without clearing
	//     an active session's chainRequested/summary/timer.
	pProbe, closeProbe := testPeer(t, "probe-first-peer:18888")
	defer closeProbe()
	h.mu.Lock()
	h.peers[pProbe.ID()] = &peerState{peer: pProbe, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
	h.mu.Unlock()
	var probeFirstSends atomic.Int32
	allowProbeSend := func(p *p2p.Peer, code byte, _ []byte) bool {
		if p == pProbe && code == p2p.MsgSyncBlockChain {
			probeFirstSends.Add(1)
			return true
		}
		return false
	}
	testPeerTrySendHook.Store(&allowProbeSend)
	ss.mu.Lock()
	ss.doReset()
	ss.mu.Unlock()

	ss.SendSyncChainProbe(pProbe, types.BlockID{})
	if got := probeFirstSends.Load(); got != 1 {
		t.Fatalf("R3-06: expected 1 probe send, got %d", got)
	}
	// Repeat probe while unanswered must be suppressed (0 extra frames).
	ss.SendSyncChainProbe(pProbe, types.BlockID{})
	if got := probeFirstSends.Load(); got != 1 {
		t.Fatalf("R3-06: duplicate probe sent while probe pending: got %d", got)
	}
	// Clear the 400ms handler cooldown so StartSyncWithReason MUST pass pre-lock
	// cooldown checks and be suppressed specifically by pendingChainProbes under ss.mu!
	h.mu.Lock()
	h.peers[pProbe.ID()].lastSyncChainSentAt = time.Time{}
	h.mu.Unlock()
	var probeStartLockHit atomic.Bool
	noteProbeLock := func() { probeStartLockHit.Store(true) }
	ss.testBeforeStartSyncLock.Store(&noteProbeLock)
	ss.StartSyncWithReason(pProbe, "during-pending-probe")
	ss.testBeforeStartSyncLock.Store(nil)
	if !probeStartLockHit.Load() {
		t.Fatal("R3-06: StartSyncWithReason did not reach ss.mu (cooldown masked probe gate)")
	}
	if ss.IsSyncPeer(pProbe.ID()) || probeFirstSends.Load() != 1 {
		t.Fatalf("R3-06: StartSyncWithReason attached peer or sent chain req while probe was pending: isSyncPeer=%v sends=%d",
			ss.IsSyncPeer(pProbe.ID()), probeFirstSends.Load())
	}

	// Existing-session refill (fillFetchSlotsLocked) must ALSO obey pendingChainProbes
	// and never plan RequestInventory while a probe is unanswered on pProbe.
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	psProbe, _ := ss.addPeerStateLocked(pProbe)
	psProbe.chainRequested = false
	psProbe.inflight = 0
	refillOut := ss.fillFetchSlotsLocked(time.Now())
	refillChainReq := psProbe.chainRequested
	ss.mu.Unlock()
	if len(refillOut) != 0 || refillChainReq {
		t.Fatalf("R3-06: fillFetchSlotsLocked bypassed pendingChainProbes: out=%d chainReq=%v", len(refillOut), refillChainReq)
	}

	// Even past the 10s probe timeout, a delayed 1-ID CHAIN_INVENTORY reply MUST
	// still consume pendingChainProbes[pProbe] and leave an active session's
	// chainRequested, chainRequestSummary, and fetchTimer completely intact!
	ss.mu.Lock()
	ss.pendingChainProbes[pProbe] = pendingChainProbe{count: 1, expiresAt: time.Now().Add(-time.Minute)}
	psProbe.chainRequested = true
	psProbe.chainSeq = 1
	probeSummary := map[tcommon.Hash]struct{}{bid.Hash: {}}
	psProbe.chainRequestSummary = probeSummary
	ss.armPeerChainTimerLocked(psProbe)
	probeOrigTimer := psProbe.fetchTimer
	ss.mu.Unlock()

	genHash := bc.CurrentBlock().Hash()
	probeInvPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{{Hash: genHash[:], Number: 0}},
	})
	ss.HandleChainInventory(pProbe, probeInvPayload)
	ss.mu.Lock()
	probeRem := ss.pendingChainProbes[pProbe].count
	stillChainReq := psProbe.chainRequested && len(psProbe.chainRequestSummary) == 1 && psProbe.fetchTimer == probeOrigTimer
	ss.mu.Unlock()
	if probeRem != 0 || !stillChainReq {
		t.Fatalf("R3-06: delayed probe reply past 10s expiry corrupted active session chain request: probeRem=%d stillChainReq=%v", probeRem, stillChainReq)
	}

	// When a probe HAS timed out (>10s) and StartSyncWithReason wants to use the
	// peer, StartSyncWithReason retires/disconnects the stale TCP connection
	// instead of reusing it with an unanswered probe.
	pTimedOut, closeTimedOut := testPeer(t, "probe-timed-out-peer:18888")
	defer closeTimedOut()
	h.mu.Lock()
	h.peers[pTimedOut.ID()] = &peerState{peer: pTimedOut, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
	h.mu.Unlock()
	ss.mu.Lock()
	ss.doReset()
	ss.pendingChainProbes[pTimedOut] = pendingChainProbe{count: 1, expiresAt: time.Now().Add(-time.Minute)}
	ss.mu.Unlock()
	ss.StartSyncWithReason(pTimedOut, "timed-out-probe-retire")
	if ss.IsSyncPeer(pTimedOut.ID()) {
		t.Fatal("R3-06: StartSyncWithReason attached peer with timed-out probe instead of retiring it")
	}
	if !pTimedOut.IsClosed() && (h.lookupPeerState(pTimedOut) == nil || !h.lookupPeerState(pTimedOut).closing.Load()) {
		t.Fatal("R3-06: StartSyncWithReason did not disconnect peer whose chain probe timed out")
	}

	// PeerDisconnected clears any pending probe even when not syncing.
	ss.mu.Lock()
	ss.doReset()
	ss.pendingChainProbes[pProbe] = pendingChainProbe{count: 1, expiresAt: time.Now().Add(time.Minute)}
	ss.mu.Unlock()
	ss.PeerDisconnected(pProbe)
	ss.mu.Lock()
	_, probeAfterDisc := ss.pendingChainProbes[pProbe]
	ss.mu.Unlock()
	if probeAfterDisc {
		t.Fatal("R3-06: PeerDisconnected leaked pendingChainProbes entry")
	}

	// Advancing-tip [H, H+1] probe reply MUST advance the connection's observed tip
	// so an immediate refill at localHead=H waits for local head (WaitLocalHead)
	// instead of emitting an illegal Java follow-up SYNC_BLOCK_CHAIN ending at H.
	pTip, closeTip := testPeer(t, "probe-tip-advance:18888")
	defer closeTip()
	h.mu.Lock()
	h.peers[pTip.ID()] = &peerState{peer: pTip, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
	h.mu.Unlock()
	ss.mu.Lock()
	ss.doReset()
	ss.initSessionLocked(time.Now())
	psTip, _ := ss.addPeerStateLocked(pTip)
	psTip.chainRequested = false
	psTip.inflight = 0
	psTip.lastInventoryNum = 0
	ss.pendingChainProbes[pTip] = pendingChainProbe{count: 1, expiresAt: time.Now().Add(time.Minute)}
	ss.mu.Unlock()

	var tipRefillSends atomic.Int32
	countTipRefill := func(p *p2p.Peer, code byte, _ []byte) bool {
		if p == pTip && code == p2p.MsgSyncBlockChain {
			tipRefillSends.Add(1)
		}
		return true
	}
	testPeerTrySendHook.Store(&countTipRefill)
	blk1Stub := stubBlock(1, genHash)
	blk1Hash := blk1Stub.Hash()
	advancingInv, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{
			{Hash: genHash[:], Number: 0},
			{Hash: blk1Hash[:], Number: 1},
		},
	})
	ss.HandleChainInventory(pTip, advancingInv)
	ss.mu.Lock()
	tipObserved := ss.peerRemoteSyncTip[pTip]
	psTipInv := psTip.lastInventoryNum
	psTipChainReq := psTip.chainRequested
	refillAfterTip := ss.fillFetchSlotsLocked(time.Now())
	ss.mu.Unlock()
	if tipObserved != 1 || psTipInv != 1 || psTipChainReq || len(refillAfterTip) != 0 || tipRefillSends.Load() != 0 {
		t.Fatalf("R3-06: advancing-tip [0,1] probe reply triggered illegal refill at head=0: tipObserved=%d psInv=%d chainReq=%v refillOut=%d sends=%d",
			tipObserved, psTipInv, psTipChainReq, len(refillAfterTip), tipRefillSends.Load())
	}

	// Autonomous probe timeout retirement via testing/synctest virtual timer
	// WITHOUT calling StartSyncWithReason, plus clean timer cancellation on Stop().
	synctest.Test(t, func(t *testing.T) {
		bcAuto := makeTestChain(t)
		hAuto := NewTronHandler(bcAuto, txpool.New(), nil)
		defer hAuto.Stop()
		ssAuto := NewSyncService(bcAuto, hAuto)
		hAuto.SetSyncService(ssAuto)
		defer ssAuto.Stop()

		ac1, ac2 := stdnet.Pipe()
		defer ac2.Close()
		pAuto := p2p.NewPeer(ac1, "probe-auto-retire:18888", false, hAuto)
		defer pAuto.Close()
		psAuto := &peerState{peer: pAuto, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
		hAuto.mu.Lock()
		hAuto.peers[pAuto.ID()] = psAuto
		hAuto.mu.Unlock()

		allowAutoProbe := func(p *p2p.Peer, code byte, _ []byte) bool {
			return p == pAuto && code == p2p.MsgSyncBlockChain
		}
		testPeerTrySendHook.Store(&allowAutoProbe)

		ssAuto.SendSyncChainProbe(pAuto, types.BlockID{})
		// Advance virtual time past syncChainRequestTimeout without any StartSyncWithReason call.
		time.Sleep(syncChainRequestTimeout + time.Second)
		synctest.Wait()

		if !pAuto.IsClosed() && !psAuto.closing.Load() {
			t.Fatal("R3-06: unanswered chain probe did not autonomously retire peer on virtual timeout")
		}

		// Also verify Stop() cancels a live probe timer cleanly: capture the live
		// timer installed in pendingChainProbes, call Stop(), verify BOTH map
		// removal AND capturedTimer.Stop()==false BEFORE advancing virtual time,
		// and verify advancing virtual time past timeout does NOT close pCancel.
		bc2, bc2Peer := stdnet.Pipe()
		defer bc2Peer.Close()
		pCancel := p2p.NewPeer(bc2, "probe-cancel-stop:18888", false, hAuto)
		defer pCancel.Close()
		allowCancelProbe := func(p *p2p.Peer, code byte, _ []byte) bool {
			return p == pCancel && code == p2p.MsgSyncBlockChain
		}
		testPeerTrySendHook.Store(&allowCancelProbe)
		ssAuto.SendSyncChainProbe(pCancel, types.BlockID{})
		ssAuto.mu.Lock()
		cancelEntry, hasCancelEntry := ssAuto.pendingChainProbes[pCancel]
		ssAuto.mu.Unlock()
		if !hasCancelEntry || cancelEntry.timer == nil {
			t.Fatalf("R3-06: expected live probe timer before Stop(), got hasEntry=%v entry=%+v", hasCancelEntry, cancelEntry)
		}
		capturedTimer := cancelEntry.timer
		ssAuto.Stop()
		ssAuto.mu.Lock()
		_, stillInMap := ssAuto.pendingChainProbes[pCancel]
		ssAuto.mu.Unlock()
		if stillInMap {
			t.Fatal("R3-06: Stop() did not remove pendingChainProbes entry before virtual time advanced")
		}
		if capturedTimer.Stop() {
			t.Fatal("R3-06: Stop() left live probe timer running instead of cancelling it")
		}
		time.Sleep(syncChainRequestTimeout + time.Second)
		synctest.Wait()
		if pCancel.IsClosed() {
			t.Fatal("R3-06: cancelled chain probe timer still closed peer after Stop()")
		}
	})

	// R3-06a: Probe timeout sequence MUST NOT reuse seq=1 across sequential probes
	// on the same peer; a stalled callback from Probe A (seqA) must ignore Probe B (seqB).
	pSeq, closeSeq := testPeer(t, "probe-seq-reuse:18888")
	defer closeSeq()
	psSeq := &peerState{peer: pSeq, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
	h.mu.Lock()
	h.peers[pSeq.ID()] = psSeq
	h.mu.Unlock()
	allowSeqProbe := func(p *p2p.Peer, code byte, _ []byte) bool {
		return p == pSeq && code == p2p.MsgSyncBlockChain
	}
	testPeerTrySendHook.Store(&allowSeqProbe)
	ss.mu.Lock()
	ss.doReset()
	ss.mu.Unlock()
	ss.SendSyncChainProbe(pSeq, types.BlockID{})
	ss.mu.Lock()
	seqA := ss.pendingChainProbes[pSeq].seq
	ss.mu.Unlock()
	if seqA == 0 {
		t.Fatal("R3-06a: Probe A did not record non-zero sequence")
	}
	// Consume Probe A reply (deletes map entry), then send Probe B on same peer.
	ss.HandleChainInventory(pSeq, probeInvPayload)
	ss.SendSyncChainProbe(pSeq, types.BlockID{})
	ss.mu.Lock()
	seqB := ss.pendingChainProbes[pSeq].seq
	ss.mu.Unlock()
	if seqB <= seqA {
		t.Fatalf("R3-06a: Probe B reused or did not advance probe sequence: seqA=%d seqB=%d", seqA, seqB)
	}
	// Simulate stalled timer callback from Probe A firing after Probe B started!
	ss.onChainProbeTimeout(pSeq, seqA)
	ss.mu.Lock()
	stillProbeB := ss.pendingChainProbes[pSeq].count == 1 && ss.pendingChainProbes[pSeq].seq == seqB
	ss.stopPendingChainProbeLocked(pSeq)
	ss.mu.Unlock()
	if !stillProbeB || pSeq.IsClosed() || psSeq.closing.Load() {
		t.Fatalf("R3-06a: stale Probe A timeout callback disrupted Probe B or closed healthy peer: stillProbeB=%v closed=%v closing=%v",
			stillProbeB, pSeq.IsClosed(), psSeq.closing.Load())
	}

	// R3-06a (post-validation retirement barrier): Once onChainProbeTimeout passes
	// sequence validation and unlocks ss.mu, a late CHAIN_INVENTORY MUST NOT make
	// the peer eligible for a replacement Probe B or real session attachment, and
	// shutdown while parked MUST join cleanly without post-Stop delayed disconnect.
	{
		pRetire, closeRetire := testPeer(t, "probe-post-val-retire:18888")
		defer closeRetire()
		psRetire := &peerState{peer: pRetire, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
		h.mu.Lock()
		h.peers[pRetire.ID()] = psRetire
		h.mu.Unlock()
		var retireSends atomic.Int32
		countRetireProbe := func(p *p2p.Peer, code byte, _ []byte) bool {
			if p == pRetire && code == p2p.MsgSyncBlockChain {
				retireSends.Add(1)
				return true
			}
			return false
		}
		testPeerTrySendHook.Store(&countRetireProbe)
		ss.mu.Lock()
		ss.doReset()
		ss.mu.Unlock()
		ss.SendSyncChainProbe(pRetire, types.BlockID{})
		ss.mu.Lock()
		retireSeq := ss.pendingChainProbes[pRetire].seq
		ss.mu.Unlock()
		if retireSends.Load() != 1 || retireSeq == 0 {
			t.Fatalf("R3-06a retire setup failed: sends=%d seq=%d", retireSends.Load(), retireSeq)
		}

		atProbeRetire := make(chan struct{})
		releaseProbeRetire := make(chan struct{})
		var retireOnce sync.Once
		retireHook := func(p *p2p.Peer) {
			if p == pRetire {
				retireOnce.Do(func() {
					close(atProbeRetire)
					<-releaseProbeRetire
				})
			}
		}
		ss.testBeforeProbeRetire.Store(&retireHook)
		defer func() {
			ss.testBeforeProbeRetire.Store(nil)
			select {
			case <-releaseProbeRetire:
			default:
				close(releaseProbeRetire)
			}
		}()

		timeoutDone := make(chan struct{})
		go func() {
			defer close(timeoutDone)
			ss.onChainProbeTimeout(pRetire, retireSeq)
		}()
		select {
		case <-atProbeRetire:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a: timed out waiting for testBeforeProbeRetire barrier")
		}
		ss.testBeforeProbeRetire.Store(nil)

		// While parked AFTER validation and BEFORE transport retirement:
		// 1) Late CHAIN_INVENTORY reply MUST be dropped without clearing retiring entry.
		ss.HandleChainInventory(pRetire, probeInvPayload)
		ss.mu.Lock()
		retireEntry, hasRetireEntry := ss.pendingChainProbes[pRetire]
		ss.mu.Unlock()
		if !hasRetireEntry || !retireEntry.retiring {
			t.Fatalf("R3-06a: late reply cleared retiring probe entry: has=%v entry=%+v", hasRetireEntry, retireEntry)
		}
		// 2) Replacement Probe B MUST be blocked (0 additional frames).
		ss.SendSyncChainProbe(pRetire, types.BlockID{})
		// 3) Clear the independent 400ms SYNC_BLOCK_CHAIN cooldown so StartSyncWithReason
		// genuinely reaches ss.mu.Lock() and is blocked by the retiring probe entry itself!
		h.mu.Lock()
		psRetire.lastSyncChainSentAt = time.Time{}
		h.mu.Unlock()
		var reachedStartLock atomic.Bool
		markStartLock := func() { reachedStartLock.Store(true) }
		ss.testBeforeStartSyncLock.Store(&markStartLock)
		ss.StartSyncWithReason(pRetire, "r306a-attach-during-retire")
		ss.testBeforeStartSyncLock.Store(nil)
		if !reachedStartLock.Load() {
			t.Fatal("R3-06a: StartSyncWithReason returned before ss.mu.Lock() (masked by cooldown)")
		}
		if ss.IsSyncPeer(pRetire.ID()) || retireSends.Load() != 1 {
			t.Fatalf("R3-06a: peer reused while retiring: isSyncPeer=%v sends=%d want=1", ss.IsSyncPeer(pRetire.ID()), retireSends.Load())
		}
		close(releaseProbeRetire)
		select {
		case <-timeoutDone:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a: timed out waiting for onChainProbeTimeout completion")
		}
		if !pRetire.IsClosed() && !psRetire.closing.Load() {
			t.Fatal("R3-06a: released timeout callback did not retire peer")
		}
		ss.PeerDisconnected(pRetire)

		// Shutdown while timer callback is parked at testBeforeProbeRetire MUST block
		// at testBeforeTimerWait until the callback finishes AND avoid post-Stop close!
		bcStopProbe := makeTestChain(t)
		hStopProbe := NewTronHandler(bcStopProbe, txpool.New(), nil)
		defer hStopProbe.Stop()
		ssStopProbe := NewSyncService(bcStopProbe, hStopProbe)
		hStopProbe.SetSyncService(ssStopProbe)
		pRetireStop, closeRetireStop := testPeer(t, "probe-retire-stop:18888")
		defer closeRetireStop()
		psRetireStop := &peerState{peer: pRetireStop, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
		hStopProbe.mu.Lock()
		hStopProbe.peers[pRetireStop.ID()] = psRetireStop
		hStopProbe.mu.Unlock()
		allowStopProbe := func(p *p2p.Peer, code byte, _ []byte) bool {
			return p == pRetireStop && code == p2p.MsgSyncBlockChain
		}
		testPeerTrySendHook.Store(&allowStopProbe)
		ssStopProbe.SendSyncChainProbe(pRetireStop, types.BlockID{})
		ssStopProbe.mu.Lock()
		stopProbeSeq := ssStopProbe.pendingChainProbes[pRetireStop].seq
		ssStopProbe.mu.Unlock()

		atStopRetire := make(chan struct{})
		releaseStopRetire := make(chan struct{})
		var stopRetireOnce sync.Once
		stopRetireHook := func(p *p2p.Peer) {
			if p == pRetireStop {
				stopRetireOnce.Do(func() {
					close(atStopRetire)
					<-releaseStopRetire
				})
			}
		}
		ssStopProbe.testBeforeProbeRetire.Store(&stopRetireHook)
		defer func() {
			ssStopProbe.testBeforeProbeRetire.Store(nil)
			select {
			case <-releaseStopRetire:
			default:
				close(releaseStopRetire)
			}
		}()
		atTimerWait := make(chan struct{})
		var timerWaitOnce sync.Once
		timerWaitHook := func() { timerWaitOnce.Do(func() { close(atTimerWait) }) }
		ssStopProbe.testBeforeTimerWait.Store(&timerWaitHook)
		defer ssStopProbe.testBeforeTimerWait.Store(nil)

		var timerCbCompleted atomic.Bool
		go func() {
			ssStopProbe.runTimerCallback(func() {
				ssStopProbe.onChainProbeTimeout(pRetireStop, stopProbeSeq)
				timerCbCompleted.Store(true)
			})
		}()
		select {
		case <-atStopRetire:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a stop: timed out waiting for testBeforeProbeRetire")
		}
		stopProbeDone := make(chan struct{})
		go func() {
			defer close(stopProbeDone)
			ssStopProbe.Stop()
		}()
		select {
		case <-atTimerWait:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a stop: timed out waiting for Stop() to reach testBeforeTimerWait")
		}
		select {
		case <-stopProbeDone:
			t.Fatal("R3-06a stop: Stop() returned while probe timeout callback was still parked!")
		case <-time.After(20 * time.Millisecond):
		}
		close(releaseStopRetire)
		select {
		case <-stopProbeDone:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a stop: Stop() did not join parked probe timeout callback")
		}
		if !timerCbCompleted.Load() || pRetireStop.IsClosed() || psRetireStop.closing.Load() {
			t.Fatalf("R3-06a stop: cbCompleted=%v closed=%v closing=%v",
				timerCbCompleted.Load(), pRetireStop.IsClosed(), psRetireStop.closing.Load())
		}

		// Symmetric inline-retirement shutdown proof via testBeforeStartOpWait:
		// StartSyncWithReason hitting an expired probe parks at testBeforeProbeRetire;
		// Stop() MUST block at testBeforeStartOpWait until StartSyncWithReason completes!
		bcInlineStop := makeTestChain(t)
		hInlineStop := NewTronHandler(bcInlineStop, txpool.New(), nil)
		defer hInlineStop.Stop()
		ssInlineStop := NewSyncService(bcInlineStop, hInlineStop)
		hInlineStop.SetSyncService(ssInlineStop)
		pInlineStop, closeInlineStop := testPeer(t, "probe-inline-stop:18888")
		defer closeInlineStop()
		psInlineStop := &peerState{peer: pInlineStop, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
		hInlineStop.mu.Lock()
		hInlineStop.peers[pInlineStop.ID()] = psInlineStop
		hInlineStop.mu.Unlock()
		ssInlineStop.mu.Lock()
		ssInlineStop.pendingChainProbes = map[*p2p.Peer]pendingChainProbe{
			pInlineStop: {count: 1, seq: 77, expiresAt: time.Now().Add(-time.Minute)},
		}
		ssInlineStop.mu.Unlock()

		var inlineCompleted atomic.Bool
		atInlineRetire := make(chan struct{})
		releaseInlineRetire := make(chan struct{})
		var inlineRetireOnce sync.Once
		inlineRetireHook := func(p *p2p.Peer) {
			if p == pInlineStop {
				inlineRetireOnce.Do(func() {
					close(atInlineRetire)
					<-releaseInlineRetire
					// Record completion BEFORE StartSyncWithReason's deferred
					// startOpWG.Done() executes so the Stop() join assertion is
					// 100% schedule-independent.
					inlineCompleted.Store(true)
				})
			}
		}
		ssInlineStop.testBeforeProbeRetire.Store(&inlineRetireHook)
		defer func() {
			ssInlineStop.testBeforeProbeRetire.Store(nil)
			select {
			case <-releaseInlineRetire:
			default:
				close(releaseInlineRetire)
			}
		}()
		atStartOpWait := make(chan struct{})
		var startOpWaitOnce sync.Once
		startOpWaitHook := func() { startOpWaitOnce.Do(func() { close(atStartOpWait) }) }
		ssInlineStop.testBeforeStartOpWait.Store(&startOpWaitHook)
		defer ssInlineStop.testBeforeStartOpWait.Store(nil)

		inlineStartDone := make(chan struct{})
		go func() {
			defer close(inlineStartDone)
			ssInlineStop.StartSyncWithReason(pInlineStop, "r306a-inline-retire-stop")
		}()
		select {
		case <-atInlineRetire:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a inline stop: timed out waiting for testBeforeProbeRetire")
		}
		stopInlineDone := make(chan struct{})
		go func() {
			defer close(stopInlineDone)
			ssInlineStop.Stop()
		}()
		select {
		case <-atStartOpWait:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a inline stop: timed out waiting for Stop() to reach testBeforeStartOpWait")
		}
		select {
		case <-stopInlineDone:
			t.Fatal("R3-06a inline stop: Stop() returned while inline retirement StartSyncWithReason was still parked!")
		case <-time.After(20 * time.Millisecond):
		}
		close(releaseInlineRetire)
		select {
		case <-stopInlineDone:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a inline stop: Stop() did not join inline StartSyncWithReason")
		}
		if !inlineCompleted.Load() || pInlineStop.IsClosed() || psInlineStop.closing.Load() {
			t.Fatalf("R3-06a inline stop: completed=%v closed=%v closing=%v",
				inlineCompleted.Load(), pInlineStop.IsClosed(), psInlineStop.closing.Load())
		}
		select {
		case <-inlineStartDone:
		case <-time.After(2 * time.Second):
			t.Fatal("R3-06a inline stop: wrapper goroutine did not exit")
		}
	}

	// R3-06b: Delayed StartSyncWithReason stalling before ss.mu while a pending
	// probe reply [0, 1] advances peerRemoteSyncTip=1 MUST NOT attach or send a
	// head=0 summary, and direct sendSyncBlockChain/SendSyncChainProbe also enforce the floor.
	pDelay, closeDelay := testPeer(t, "probe-delayed-start:18888")
	defer closeDelay()
	psDelay := &peerState{peer: pDelay, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
	h.mu.Lock()
	h.peers[pDelay.ID()] = psDelay
	h.mu.Unlock()
	var delaySends atomic.Int32
	countDelaySends := func(p *p2p.Peer, code byte, _ []byte) bool {
		if p == pDelay && code == p2p.MsgSyncBlockChain {
			delaySends.Add(1)
		}
		return true
	}
	testPeerTrySendHook.Store(&countDelaySends)
	ss.mu.Lock()
	ss.doReset()
	ss.pendingChainProbes[pDelay] = pendingChainProbe{count: 1, seq: 999, expiresAt: time.Now().Add(time.Minute)}
	ss.mu.Unlock()

	atDelayLock := make(chan struct{})
	releaseDelayLock := make(chan struct{})
	var delayOnce sync.Once
	delayHook := func() {
		delayOnce.Do(func() {
			close(atDelayLock)
			<-releaseDelayLock
		})
	}
	ss.testBeforeStartSyncLock.Store(&delayHook)
	defer func() {
		ss.testBeforeStartSyncLock.Store(nil)
		select {
		case <-releaseDelayLock:
		default:
			close(releaseDelayLock)
		}
	}()
	delayStartDone := make(chan struct{})
	go func() {
		defer close(delayStartDone)
		ss.StartSyncWithReason(pDelay, "r306b-delayed-start")
	}()
	select {
	case <-atDelayLock:
	case <-time.After(2 * time.Second):
		t.Fatal("R3-06b: timed out waiting for StartSyncWithReason pre-lock hook")
	}
	ss.testBeforeStartSyncLock.Store(nil)
	// Probe reply [0, 1] arrives while StartSyncWithReason is parked before ss.mu:
	// clears pendingChainProbes[pDelay] and advances peerRemoteSyncTip[pDelay] to 1!
	ss.HandleChainInventory(pDelay, advancingInv)
	close(releaseDelayLock)
	select {
	case <-delayStartDone:
	case <-time.After(2 * time.Second):
		t.Fatal("R3-06b: timed out waiting for delayed StartSyncWithReason")
	}
	if ss.IsSyncPeer(pDelay.ID()) || delaySends.Load() != 0 {
		t.Fatalf("R3-06b: delayed StartSyncWithReason bypassed advertised-tip floor: isSyncPeer=%v sends=%d",
			ss.IsSyncPeer(pDelay.ID()), delaySends.Load())
	}
	// Direct sendSyncBlockChainWithSummaryForReq and SendSyncChainProbe with tail=0 < tip=1 must also transmit 0 frames.
	ss.SendSyncChainProbe(pDelay, types.BlockID{})
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	psDelaySync, _ := ss.addPeerStateLocked(pDelay)
	psDelaySync.chainRequested = true
	psDelaySync.chainSeq = 1
	reqBelowFloor := outboundSyncRequest{peer: pDelay, peerState: psDelaySync, sessionGen: ss.sessionGen, reqSeq: 1, chain: true}
	ss.mu.Unlock()
	ss.sendSyncBlockChainWithSummaryForReq(reqBelowFloor, []types.BlockID{{Num: 0, Hash: genHash}})
	ss.mu.Lock()
	rolledBackFloor := !psDelaySync.chainRequested
	ss.mu.Unlock()
	if delaySends.Load() != 0 || !rolledBackFloor {
		t.Fatalf("R3-06b: summary tail=0 bypassed observedTip=1 floor: sends=%d rolledBack=%v", delaySends.Load(), rolledBackFloor)
	}

	// R3-06b (empty chain summary regressions): BOTH observedTip==0 and observedTip>0
	// must reject len(summary)==0 without panicking, transmitting an illegal empty
	// SYNC_BLOCK_CHAIN frame, installing a probe timer, or releasing recovery preservation.
	for _, tip := range []uint64{0, 5} {
		pEmpty, closeEmpty := testPeer(t, fmt.Sprintf("probe-empty-tip-%d:18888", tip))
		defer closeEmpty()
		var emptySends atomic.Int32
		countEmpty := func(p *p2p.Peer, code byte, _ []byte) bool {
			if p == pEmpty && code == p2p.MsgSyncBlockChain {
				emptySends.Add(1)
			}
			return true
		}
		testPeerTrySendHook.Store(&countEmpty)
		ss.mu.Lock()
		ss.doReset()
		ss.initSessionLocked(time.Now())
		if tip > 0 {
			if ss.peerRemoteSyncTip == nil {
				ss.peerRemoteSyncTip = make(map[*p2p.Peer]uint64)
			}
			ss.peerRemoteSyncTip[pEmpty] = tip
		} else {
			delete(ss.peerRemoteSyncTip, pEmpty)
		}
		psEmpty, _ := ss.addPeerStateLocked(pEmpty)
		psEmpty.chainRequested = true
		psEmpty.chainSeq = 1
		reqEmpty := outboundSyncRequest{peer: pEmpty, peerState: psEmpty, sessionGen: ss.sessionGen, reqSeq: 1, chain: true}
		ss.stageDiskMu.Lock()
		ss.preserveEpoch++
		ss.preserveStagedOnStop.Store(true)
		ss.recoveryPreserveGen = ss.sessionGen
		ss.recoveryPreserveEpoch = ss.preserveEpoch
		ss.stageDiskMu.Unlock()
		ss.mu.Unlock()

		ss.sendSyncBlockChainWithSummaryForReq(reqEmpty, nil)
		ss.mu.Lock()
		emptyRolledBack := !psEmpty.chainRequested && !psEmpty.initialSyncRequested
		preserveIntact := ss.preserveStagedOnStop.Load()
		ss.stageDiskMu.Lock()
		ss.recoveryPreserveGen = 0
		ss.recoveryPreserveEpoch = 0
		ss.preserveStagedOnStop.Store(false)
		ss.stageDiskMu.Unlock()
		ss.doReset()
		ss.mu.Unlock()
		if emptySends.Load() != 0 || !emptyRolledBack || !preserveIntact {
			t.Fatalf("R3-06b empty summary (tip=%d): sends=%d rolledBack=%v preserveIntact=%v",
				tip, emptySends.Load(), emptyRolledBack, preserveIntact)
		}

		ss.sendSyncChainProbeWithSummary(pEmpty, nil)
		ss.mu.Lock()
		_, hasEmptyProbe := ss.pendingChainProbes[pEmpty]
		delete(ss.peerRemoteSyncTip, pEmpty)
		ss.mu.Unlock()
		if emptySends.Load() != 0 || hasEmptyProbe {
			t.Fatalf("R3-06b empty probe summary (tip=%d): sends=%d hasProbe=%v", tip, emptySends.Load(), hasEmptyProbe)
		}
	}

	// R3-06b (catch-up recovery): Once local head catches up to observedTip=1 via
	// another peer or block import, pDelay becomes usable again for StartSyncWithReason!
	testPeerTrySendHook.Store(&countDelaySends)
	if err := bc.InsertBlockWithoutVerify(blk1Stub); err != nil {
		t.Fatalf("R3-06b catch-up insert blk1Stub: %v", err)
	}
	ss.mu.Lock()
	ss.doReset()
	ss.mu.Unlock()
	ss.StartSyncWithReason(pDelay, "r306b-caught-up")
	if !ss.IsSyncPeer(pDelay.ID()) || delaySends.Load() != 1 {
		t.Fatalf("R3-06b catch-up: peer remained stuck after local head caught up to tip=1: isSyncPeer=%v sends=%d",
			ss.IsSyncPeer(pDelay.ID()), delaySends.Load())
	}
	ss.mu.Lock()
	ss.doReset()
	ss.mu.Unlock()
	testPeerTrySendHook.Store(&allowProbeSend)

	// (b) sendFetchBlocksReq must transmit 0 frames when sync is paused!
	var pausedFetchSends atomic.Int32
	countPausedFetch := func(*p2p.Peer, byte, []byte) bool {
		pausedFetchSends.Add(1)
		return true
	}
	testPeerTrySendHook.Store(&countPausedFetch)
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	psPause, _ := ss.addPeerStateLocked(peer)
	psPause.fetchReqSeq = 1
	psPause.inflight = 1
	psPause.pending[bid2.Hash] = bid2.Num
	psPause.pendingIDs[bid2.Hash] = bid2
	psPause.pendingReqSeq[bid2.Hash] = 1
	ss.requested[bid2.Hash] = peer.ID()
	pausedFetchReq := outboundSyncRequest{peer: peer, peerState: psPause, sessionGen: ss.sessionGen, reqSeq: 1, blocks: []types.BlockID{bid2}}
	ss.mu.Unlock()
	ss.pause.Enter(1, errors.New("paused for fetch check"))
	ss.sendFetchBlocksReq(pausedFetchReq)
	if got := pausedFetchSends.Load(); got != 0 {
		t.Fatalf("R3-06: sendFetchBlocksReq transmitted %d frames while paused, want 0", got)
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
		defer func() {
			ss.testStageBodyHook.Store(nil)
			ss.testAfterStageBodyHook.Store(nil)
			for _, ch := range []chan struct{}{releaseStage, releaseAfter} {
				select {
				case <-ch:
				default:
					close(ch)
				}
			}
		}()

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
			defer func() {
				ss.testAfterStageBodyHook.Store(nil)
				select {
				case <-releaseAfter:
				default:
					close(releaseAfter)
				}
			}()

			rawOld := rawOf(t, bOld)
			oldDone := make(chan struct{})
			go func() {
				ss.HandleRawBlock(p1, rawOld)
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
		defer func() {
			ss.testAfterStageBodyHook.Store(nil)
			select {
			case <-releaseAfter:
			default:
				close(releaseAfter)
			}
		}()

		rawB1 := rawOf(t, b1)
		done := make(chan struct{})
		go func() {
			ss.HandleRawBlock(p1, rawB1)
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

		rawB2 := rawOf(t, b2)
		done := make(chan struct{})
		go func() {
			ss.HandleRawBlock(p1, rawB2)
			close(done)
		}()
		select {
		case <-afterStage:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for block #2 post-stage hook")
		}

		// pauseSyncPreservingStaged atomically acquires ss.mu, marks staged rows
		// preserved, enters pause, and resets before releasing ss.mu. When
		// handleFetchedBlock resumes and observes stale==true -> cleanupOwnedOrphan(),
		// preservation is already latched and block #2 survives both cleanup and Stop().
		ss.pauseSyncPreservingStaged(p1, 1, errors.New("local import failure"))
		close(releaseAfter)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("handleFetchedBlock did not finish after pauseSyncPreservingStaged")
		}
		if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), 2); err != nil || !ok {
			t.Fatalf("staged block #2 was deleted by cleanupOwnedOrphan after drain pause preservation: ok=%v err=%v", ok, err)
		}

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
		t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", "2")
		baseDB := ethrawdb.NewMemoryDatabase()
		fdb := newFailingBatchDeleteDB(baseDB)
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

		if len(pending) != 0 || ss.pendingAsyncDeletesCount() != 1 {
			t.Fatalf("failed async delete must move into authoritative service map (clearing local slice): len(pending)=%d count=%d",
				len(pending), ss.pendingAsyncDeletesCount())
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

		// R3-04a: Test ALL 3 branches inside flushPendingAsyncStagedDeletes:
		// (1) conflicting stagedDiskOwner[2] short-circuits & retires stale H_A,
		// (2) disk metadata mismatch WITHOUT stagedDiskOwner[2] still retires stale H_A
		//     without deleting conflicting row H_B on disk,
		// (3) transient metadata read error keeps candidate retryable without deleting.
		stalePending := []rawdb.SyncStagedBlockDelete{{Number: 2, Hash: b2.Hash()}}
		if paused := ss.flushPendingAsyncStagedDeletes(&stalePending, false); paused {
			t.Fatal("R3-04a(1): unexpected pause while retiring conflicting owner candidate")
		}
		if ss.hasPendingAsyncDeletes() {
			t.Fatal("R3-04a(1): stale conflicting candidate (2, b2.Hash) was not retired")
		}
		row2Still, ok2Still, err2Still := rawdb.ReadSyncStagedBlockMetadata(baseDB, 2)
		if err2Still != nil || !ok2Still || row2Still.Hash != b2Mismatch.Hash() {
			t.Fatalf("R3-04a(1): stale H_A retry deleted conflicting staged row H_B at #2: row=%+v ok=%v err=%v", row2Still, ok2Still, err2Still)
		}
		ss.stageDiskMu.Lock()
		own2Still, hasOwn2Still := ss.stagedDiskOwner[2]
		// Clear stagedDiskOwner[2] to exercise branch (2) disk-metadata mismatch directly!
		delete(ss.stagedDiskOwner, 2)
		ss.stageDiskMu.Unlock()
		if !hasOwn2Still || own2Still.hash != b2Mismatch.Hash() {
			t.Fatalf("R3-04a(1): conflicting stagedDiskOwner[2] corrupted: has=%v owner=%+v", hasOwn2Still, own2Still)
		}
		staleNoOwner := []rawdb.SyncStagedBlockDelete{{Number: 2, Hash: b2.Hash()}}
		ss.flushPendingAsyncStagedDeletes(&staleNoOwner, false)
		if ss.hasPendingAsyncDeletes() {
			t.Fatal("R3-04a(2): disk-metadata mismatch without owner did not retire stale H_A")
		}
		if row2B, ok2B, err2B := rawdb.ReadSyncStagedBlockMetadata(baseDB, 2); err2B != nil || !ok2B || row2B.Hash != b2Mismatch.Hash() {
			t.Fatalf("R3-04a(2): disk-metadata mismatch without owner deleted conflicting row H_B: row=%+v ok=%v err=%v", row2B, ok2B, err2B)
		}
		// Branch (3): transient metadata read error preserves candidate in retry map without deleting.
		fdb.failGet.Store(true)
		retryOnReadErr := []rawdb.SyncStagedBlockDelete{{Number: 2, Hash: b2.Hash()}}
		ss.flushPendingAsyncStagedDeletes(&retryOnReadErr, false)
		fdb.failGet.Store(false)
		if ss.pendingAsyncDeletesCount() != 1 || len(retryOnReadErr) != 0 {
			t.Fatalf("R3-04a(3): transient metadata read error must retain candidate in authoritative retry map only: count=%d local=%+v",
				ss.pendingAsyncDeletesCount(), retryOnReadErr)
		}
		if row2C, ok2C, err2C := rawdb.ReadSyncStagedBlockMetadata(baseDB, 2); err2C != nil || !ok2C || row2C.Hash != b2Mismatch.Hash() {
			t.Fatalf("R3-04a(3): transient metadata read error deleted row #2: row=%+v ok=%v err=%v", row2C, ok2C, err2C)
		}
		ss.stageDiskMu.Lock()
		clear(ss.pendingAsyncDeletes)
		ss.pendingAsyncDeleteCount = 0
		ss.stageDiskMu.Unlock()

		// R3-04b:
		// (1) Non-canonical entry at height <= head is retired immediately,
		// (2) Real committed staged-block delete failures hitting maxPendingAsyncStagedDeletes
		//     pause+preserve with retained count strictly <= maxPendingAsyncStagedDeletes,
		// (3) Stale overflow whose backlog was cleared by a replacement session before
		//     reacquiring ss.mu does NOT pause the healthy replacement!
		nonCanon := []rawdb.SyncStagedBlockDelete{{Number: 1, Hash: tcommon.Hash{0xde, 0xad}}}
		ss.flushPendingAsyncStagedDeletes(&nonCanon, false)
		if ss.hasPendingAsyncDeletes() {
			t.Fatal("R3-04b(1): non-canonical entry at height <= head was not retired")
		}
		// R3-04b(2): Real stale overflow inside ACTUAL drainBufferedBlocks() wrapper
		// (so ss.isDraining()==true and doReset() skips DeleteStagedBodies!) vs REAL
		// replacement initSessionLocked clearing the backlog!
		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ss.mu.Unlock()
		if err := rawdb.WriteSyncStagedBlock(baseDB, b1); err != nil {
			t.Fatalf("restage b1: %v", err)
		}
		if err := rawdb.WriteSyncStagedBlock(baseDB, b2); err != nil {
			t.Fatalf("restage b2: %v", err)
		}
		seedOverflow := make([]rawdb.SyncStagedBlockDelete, maxPendingAsyncStagedDeletes-2)
		for i := range seedOverflow {
			var h tcommon.Hash
			h[0] = byte(i >> 8)
			h[1] = byte(i)
			seedOverflow[i] = rawdb.SyncStagedBlockDelete{Number: uint64(1000 + i), Hash: h}
		}
		realCommitted := []rawdb.SyncStagedBlockDelete{{Number: 1, Hash: b1.Hash()}, {Number: 2, Hash: b2.Hash()}}
		ss.stageDiskMu.Lock()
		ss.mergePendingAsyncDeletesLocked(seedOverflow)
		dupCount := ss.pendingAsyncDeleteCountWithLocked(seedOverflow)
		plusOne := ss.pendingAsyncDeleteCountWithLocked(append(append([]rawdb.SyncStagedBlockDelete(nil), seedOverflow...), rawdb.SyncStagedBlockDelete{Number: 1, Hash: b1.Hash()}))
		ss.mergePendingAsyncDeletesLocked(realCommitted)
		ss.stageDiskMu.Unlock()
		if dupCount != len(seedOverflow) || plusOne != len(seedOverflow)+1 {
			t.Fatalf("R3-04b: pendingAsyncDeleteCountWithLocked double-counted overlap: dup=%d plusOne=%d want=%d/%d",
				dupCount, plusOne, len(seedOverflow), len(seedOverflow)+1)
		}

		atOverflowLock := make(chan struct{})
		releaseOverflowLock := make(chan struct{})
		var ovOnce sync.Once
		ovHook := func() {
			ovOnce.Do(func() {
				close(atOverflowLock)
				<-releaseOverflowLock
			})
		}
		ss.testBeforeOverflowPauseLock.Store(&ovHook)
		defer func() {
			ss.testBeforeOverflowPauseLock.Store(nil)
			select {
			case <-releaseOverflowLock:
			default:
				close(releaseOverflowLock)
			}
		}()
		fdb.failStagedDeleteOnly.Store(true)
		drainOverflowDone := make(chan struct{})
		go func() {
			defer close(drainOverflowDone)
			ss.drainBufferedBlocks()
		}()
		select {
		case <-atOverflowLock:
		case <-time.After(3 * time.Second):
			t.Fatal("R3-04b(2): timed out waiting for testBeforeOverflowPauseLock inside drainBufferedBlocks()")
		}
		ss.testBeforeOverflowPauseLock.Store(nil)
		fdb.failStagedDeleteOnly.Store(false)
		// Perform last-peer reset while ss.draining==true so doReset() does NOT
		// clear pendingAsyncDeletes; verify backlog STILL exists before initSessionLocked!
		ss.mu.Lock()
		ss.doReset()
		ss.mu.Unlock()
		if !ss.isDraining() {
			t.Fatal("R3-04b(2): expected ss.isDraining()==true while drainBufferedBlocks() parked at overflow")
		}
		if afterReset := ss.pendingAsyncDeletesCount(); afterReset != maxPendingAsyncStagedDeletes {
			t.Fatalf("R3-04b(2): doReset() cleared pending backlog while draining (got %d, want %d before initSessionLocked)",
				afterReset, maxPendingAsyncStagedDeletes)
		}
		// Now REAL replacement startup (initSessionLocked + attached healthy peer)
		// clears the entire backlog via deleteImportedSyncBodiesThrough /
		// deleteStaleSyncBodiesFromDiskLocked!
		pRepl, closeRepl := testPeer(t, "r304b-healthy-repl:18888")
		defer closeRepl()
		ss.mu.Lock()
		startedRepl := ss.initSessionLocked(time.Now())
		if startedRepl {
			psRepl, _ := ss.addPeerStateLocked(pRepl)
			psRepl.chainRequested = true
		}
		ss.mu.Unlock()
		if !startedRepl || ss.pendingAsyncDeletesCount() != 0 {
			t.Fatalf("R3-04b(2): real replacement initSessionLocked failed to clear backlog: started=%v pending=%d",
				startedRepl, ss.pendingAsyncDeletesCount())
		}
		close(releaseOverflowLock)
		select {
		case <-drainOverflowDone:
			if ss.IsPaused() || !ss.IsSyncing() || ss.pendingAsyncDeletesCount() != 0 {
				t.Fatalf("R3-04b(2): stale overflow contaminated or paused healthy replacement: isPaused=%v isSyncing=%v pending=%d",
					ss.IsPaused(), ss.IsSyncing(), ss.pendingAsyncDeletesCount())
			}
		case <-time.After(3 * time.Second):
			t.Fatal("R3-04b(2): timed out waiting for drainBufferedBlocks() to exit")
		}

		// R3-04b(2b): All-above-head stale-backlog variant (ALL 8,192 candidates
		// strictly above head, zero committed below-head entries): if the resumed old
		// drain resurrected its stale snapshot, it would hit the cap again and pause!
		{
			seedAllAbove := make([]rawdb.SyncStagedBlockDelete, maxPendingAsyncStagedDeletes)
			for i := range seedAllAbove {
				var h tcommon.Hash
				h[0] = byte(i >> 8)
				h[1] = byte(i)
				h[2] = 0xab
				seedAllAbove[i] = rawdb.SyncStagedBlockDelete{Number: uint64(2000 + i), Hash: h}
			}
			ss.stageDiskMu.Lock()
			ss.mergePendingAsyncDeletesLocked(seedAllAbove)
			ss.stageDiskMu.Unlock()

			atAllAbove := make(chan struct{})
			releaseAllAbove := make(chan struct{})
			var allAboveOnce sync.Once
			allAboveHook := func() {
				allAboveOnce.Do(func() {
					close(atAllAbove)
					<-releaseAllAbove
				})
			}
			ss.testBeforeOverflowPauseLock.Store(&allAboveHook)
			defer func() {
				ss.testBeforeOverflowPauseLock.Store(nil)
				select {
				case <-releaseAllAbove:
				default:
					close(releaseAllAbove)
				}
			}()

			drainAboveDone := make(chan struct{})
			go func() {
				defer close(drainAboveDone)
				ss.drainBufferedBlocks()
			}()
			select {
			case <-atAllAbove:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2b): timed out waiting for all-above-head overflow barrier")
			}
			ss.testBeforeOverflowPauseLock.Store(nil)

			ss.mu.Lock()
			ss.doReset()
			ss.mu.Unlock()
			if got := ss.pendingAsyncDeletesCount(); got != maxPendingAsyncStagedDeletes {
				t.Fatalf("R3-04b(2b): expected backlog=%d after doReset while draining, got %d", maxPendingAsyncStagedDeletes, got)
			}
			ss.mu.Lock()
			startedAbove := ss.initSessionLocked(time.Now())
			if startedAbove {
				psRepl2, _ := ss.addPeerStateLocked(pRepl)
				psRepl2.chainRequested = true
			}
			ss.mu.Unlock()
			if !startedAbove || ss.pendingAsyncDeletesCount() != 0 {
				t.Fatalf("R3-04b(2b): replacement initSessionLocked did not clear all-above-head backlog: started=%v pending=%d",
					startedAbove, ss.pendingAsyncDeletesCount())
			}
			close(releaseAllAbove)
			select {
			case <-drainAboveDone:
				if ss.IsPaused() || !ss.IsSyncing() || ss.pendingAsyncDeletesCount() != 0 {
					t.Fatalf("R3-04b(2b): resumed drain resurrected all-above-head backlog or paused replacement: paused=%v syncing=%v pending=%d",
						ss.IsPaused(), ss.IsSyncing(), ss.pendingAsyncDeletesCount())
				}
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2b): timed out waiting for all-above-head drain exit")
			}
		}

		// R3-04b(2c): Replacement startup during testAfterSplitAsyncDeletes exercising
		// BOTH uncommitted (#1000) AND retryLater (via Has() error on already-deleted
		// committed row #2) PLUS Ready #3 preservation (failStagedMetaGet on #3 proves
		// obsolete flush exits on epoch mismatch BEFORE refreshing Ready or merging retries)!
		{
			b3Valid := stubBlock(3, b2.Hash())
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB, b3Valid, rawOf(t, b3Valid)); res.StageError != nil {
				t.Fatalf("R3-04b(2c) stage b3: %v", res.StageError)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB, rawdb.StageSyncBodiesReady, 3, b3Valid.Hash()); err != nil {
				t.Fatalf("R3-04b(2c) write ready #3: %v", err)
			}
			if err := rawdb.WriteSyncStagedBlock(baseDB, b2); err != nil {
				t.Fatalf("R3-04b(2c) restage b2: %v", err)
			}
			pendingBoth := []rawdb.SyncStagedBlockDelete{
				{Number: 2, Hash: b2.Hash()},
				{Number: 1000, Hash: tcommon.Hash{0xaa, 0xbb}},
			}
			atSplit2c := make(chan struct{})
			releaseSplit2c := make(chan struct{})
			var split2cOnce sync.Once
			split2cHook := func() {
				split2cOnce.Do(func() {
					close(atSplit2c)
					<-releaseSplit2c
				})
			}
			ss.testAfterSplitAsyncDeletes.Store(&split2cHook)
			defer func() {
				ss.testAfterSplitAsyncDeletes.Store(nil)
				select {
				case <-releaseSplit2c:
				default:
					close(releaseSplit2c)
				}
			}()
			flush2cDone := make(chan struct{})
			go func() {
				defer close(flush2cDone)
				ss.flushPendingAsyncStagedDeletes(&pendingBoth, true)
			}()
			select {
			case <-atSplit2c:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2c): timed out waiting for testAfterSplitAsyncDeletes")
			}
			ss.testAfterSplitAsyncDeletes.Store(nil)

			// Replacement startup deletes imported #2, restores #3, and advances pendingAsyncDeleteEpoch!
			ss.mu.Lock()
			ok2cRepl := ss.initSessionLocked(time.Now())
			ss.mu.Unlock()
			if !ok2cRepl || ss.pendingAsyncDeletesCount() != 0 {
				t.Fatalf("R3-04b(2c): replacement initSessionLocked failed: ok=%v pending=%d", ok2cRepl, ss.pendingAsyncDeletesCount())
			}
			// Inject BOTH Has() error (for deleted #2 -> would create retryLater) and
			// Get() error (for #3 -> destructive Ready refresh would delete Ready #3)!
			fdb.failStagedMetaHas.Store(true)
			fdb.failStagedMetaGet.Store(true)
			close(releaseSplit2c)
			select {
			case <-flush2cDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2c): timed out waiting for obsolete flush exit")
			}
			fdb.failStagedMetaHas.Store(false)
			fdb.failStagedMetaGet.Store(false)

			if got := ss.pendingAsyncDeletesCount(); got != 0 {
				t.Fatalf("R3-04b(2c): obsolete flush reintroduced retryLater/uncommitted into replacement backlog: got %d, want 0", got)
			}
			ready3, okReady3, errReady3 := rawdb.ReadStageProgressRow(baseDB, rawdb.StageSyncBodiesReady)
			if errReady3 != nil || !okReady3 || ready3.BlockNum != 3 || ready3.BlockHash != b3Valid.Hash() {
				t.Fatalf("R3-04b(2c): obsolete flush corrupted replacement Ready #3: row=%+v ok=%v err=%v", ready3, okReady3, errReady3)
			}
			_ = rawdb.DeleteSyncStagedBlock(baseDB, 3)
			_ = rawdb.DeleteStageProgress(baseDB, rawdb.StageSyncBodiesReady)
		}

		// R3-04b(2d): Same-generation post-split lookahead (runStagedBodyDrainLocked ->
		// restoreSyncStagedBodiesLocked) MUST NOT advance pendingAsyncDeleteEpoch or
		// discard legitimate current-session uncommitted retries!
		{
			ss.mu.Lock()
			if !ss.initSessionLocked(time.Now()) {
				ss.mu.Unlock()
				t.Fatal("R3-04b(2d): initSessionLocked failed")
			}
			ss.mu.Unlock()
			legitUncommitted := []rawdb.SyncStagedBlockDelete{{Number: 999, Hash: tcommon.Hash{0xcc, 0xdd}}}
			atSplit2d := make(chan struct{})
			releaseSplit2d := make(chan struct{})
			var split2dOnce sync.Once
			split2dHook := func() {
				split2dOnce.Do(func() {
					close(atSplit2d)
					<-releaseSplit2d
				})
			}
			ss.testAfterSplitAsyncDeletes.Store(&split2dHook)
			defer func() {
				ss.testAfterSplitAsyncDeletes.Store(nil)
				select {
				case <-releaseSplit2d:
				default:
					close(releaseSplit2d)
				}
			}()
			flush2dDone := make(chan struct{})
			go func() {
				defer close(flush2dDone)
				ss.flushPendingAsyncStagedDeletes(&legitUncommitted, false)
			}()
			select {
			case <-atSplit2d:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2d): timed out waiting for testAfterSplitAsyncDeletes")
			}
			ss.testAfterSplitAsyncDeletes.Store(nil)

			// Run ordinary same-generation lookahead restoration while flush is parked!
			ss.mu.Lock()
			_ = ss.runStagedBodyDrainLocked(time.Now())
			ss.mu.Unlock()

			close(releaseSplit2d)
			select {
			case <-flush2dDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2d): timed out waiting for flush completion")
			}
			if got := ss.pendingAsyncDeletesCount(); got != 1 {
				t.Fatalf("R3-04b(2d): same-generation lookahead restoration discarded legitimate uncommitted retry: got=%d want=1", got)
			}
			ss.stageDiskMu.Lock()
			clear(ss.pendingAsyncDeletes)
			ss.pendingAsyncDeleteCount = 0
			ss.stageDiskMu.Unlock()
		}

		// R3-04b(2e): Delayed old drain parked AFTER successful sess.Finish() and
		// BEFORE its first flushPendingAsyncStagedDeletesForEpoch acquisition while
		// failover + replacement startup advances pendingAsyncDeleteEpoch, deletes
		// imported #5, restores #6, and parks at testBeforeInitActivate (before
		// deferred preservation is armed). Old drain MUST NOT adopt the replacement
		// epoch, resurrect obsolete #5 retries, or corrupt Ready #6!
		{
			baseDB2e := ethrawdb.NewMemoryDatabase()
			fdb2e := newFailingBatchDeleteDB(baseDB2e)
			sdb2e := state.NewDatabase(fdb2e)
			if _, _, err := core.SetupGenesisBlock(fdb2e, genesis); err != nil {
				t.Fatalf("R3-04b(2e): setup genesis: %v", err)
			}
			bc2e, err := core.NewBlockChain(fdb2e, sdb2e, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("R3-04b(2e): new blockchain: %v", err)
			}
			defer func() { _ = bc2e.Close() }()
			parent2e := bc2e.CurrentBlock().Hash()
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2e)
				if err := bc2e.InsertBlock(blk); err != nil {
					t.Fatalf("R3-04b(2e): insert canonical #%d: %v", n, err)
				}
				parent2e = blk.Hash()
			}
			bc2e.SetAsyncCommit(true)
			if bc2e.PipelinedCommitDepth() <= 0 {
				t.Fatal("R3-04b(2e): expected positive PipelinedCommitDepth")
			}
			h2e := NewTronHandler(bc2e, txpool.New(), nil)
			defer h2e.Stop()
			ss2e := NewSyncService(bc2e, h2e)
			h2e.SetSyncService(ss2e)
			defer ss2e.Stop()

			p2eOld, close2eOld := testPeer(t, "r304b-delayed-old:18888")
			defer close2eOld()
			blk2e5 := stubBlock(5, parent2e)
			blk2e6 := stubBlock(6, blk2e5.Hash())
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2e, blk2e5, rawOf(t, blk2e5)); res.StageError != nil {
				t.Fatalf("R3-04b(2e): stage #5: %v", res.StageError)
			}

			ss2e.mu.Lock()
			if !ss2e.initSessionLocked(time.Now()) {
				ss2e.mu.Unlock()
				t.Fatal("R3-04b(2e): initial session G init failed")
			}
			ss2e.addPeerStateLocked(p2eOld)
			ss2e.mu.Unlock()

			atBeforeFlush := make(chan struct{})
			releaseBeforeFlush := make(chan struct{})
			var beforeFlushOnce sync.Once
			beforeFlushHook := func() {
				beforeFlushOnce.Do(func() {
					close(atBeforeFlush)
					<-releaseBeforeFlush
				})
			}
			ss2e.testBeforeFlushAsyncDeletes.Store(&beforeFlushHook)
			defer func() {
				ss2e.testBeforeFlushAsyncDeletes.Store(nil)
				select {
				case <-releaseBeforeFlush:
				default:
					close(releaseBeforeFlush)
				}
			}()

			drain2eDone := make(chan struct{})
			go func() {
				defer close(drain2eDone)
				ss2e.drainBufferedBlocks()
			}()
			select {
			case <-atBeforeFlush:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2e): timed out waiting for old drain at testBeforeFlushAsyncDeletes")
			}
			ss2e.testBeforeFlushAsyncDeletes.Store(nil)
			if gotHead := bc2e.CurrentBlock().Number(); gotHead != 5 {
				t.Fatalf("R3-04b(2e): expected sess.Finish() to commit #5 before flush, got head=%d", gotHead)
			}
			if !ss2e.isDraining() {
				t.Fatal("R3-04b(2e): expected old drain to still hold draining=true at pre-flush barrier")
			}

			// Stage #6 on disk, then fail over p2eOld (skips durable cleanup while drain is active!).
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2e, blk2e6, rawOf(t, blk2e6)); res.StageError != nil {
				t.Fatalf("R3-04b(2e): stage #6: %v", res.StageError)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2e, rawdb.StageSyncBodiesReady, 6, blk2e6.Hash()); err != nil {
				t.Fatalf("R3-04b(2e): write Ready #6: %v", err)
			}
			ss2e.PeerDisconnected(p2eOld)

			// Start replacement session H and park at testBeforeInitActivate (AFTER
			// advancing epoch, deleting #5, restoring #6, and refreshing Ready #6,
			// and BEFORE deferred preservation is armed!).
			atInit2e := make(chan struct{})
			releaseInit2e := make(chan struct{})
			var init2eOnce sync.Once
			init2eHook := func() {
				init2eOnce.Do(func() {
					close(atInit2e)
					<-releaseInit2e
				})
			}
			ss2e.testBeforeInitActivate.Store(&init2eHook)
			defer func() {
				ss2e.testBeforeInitActivate.Store(nil)
				select {
				case <-releaseInit2e:
				default:
					close(releaseInit2e)
				}
			}()
			p2eNew, close2eNew := testPeer(t, "r304b-delayed-new:18888")
			defer close2eNew()
			var init2eOK atomic.Bool
			init2eDone := make(chan struct{})
			go func() {
				defer close(init2eDone)
				ss2e.mu.Lock()
				ok := ss2e.initSessionLockedWithOptions(time.Now(), true)
				if ok {
					psNew, _ := ss2e.addPeerStateLocked(p2eNew)
					if psNew != nil {
						psNew.chainRequested = true
					}
				}
				ss2e.mu.Unlock()
				init2eOK.Store(ok)
			}()
			select {
			case <-atInit2e:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2e): timed out waiting for replacement startup at testBeforeInitActivate")
			}
			ss2e.testBeforeInitActivate.Store(nil)
			if _, ok5, err5 := rawdb.ReadSyncStagedBlockMetadata(baseDB2e, 5); err5 != nil || ok5 {
				t.Fatalf("R3-04b(2e): expected replacement startup to delete imported #5, ok=%v err=%v", ok5, err5)
			}
			readyBeforeResume, okBeforeResume, errBeforeResume := rawdb.ReadStageProgressRow(baseDB2e, rawdb.StageSyncBodiesReady)
			if errBeforeResume != nil || !okBeforeResume || readyBeforeResume.BlockNum != 6 || readyBeforeResume.BlockHash != blk2e6.Hash() {
				t.Fatalf("R3-04b(2e): replacement Ready #6 missing before old drain resumes: row=%+v ok=%v err=%v",
					readyBeforeResume, okBeforeResume, errBeforeResume)
			}

			// Inject BOTH Has() error (for deleted #5) and Get() error (for Ready #6)
			// while replacement startup is parked BEFORE deferred preservation!
			// Observe flush completion via testAfterFlushAsyncDeletes BEFORE releasing
			// releaseInit2e (initSessionLockedWithOptions holds ss2e.mu until released,
			// which drainBufferedBlocksOnce's defer releaseImportingBlocks acquires at exit).
			atAfterFlush := make(chan struct{})
			var afterFlushOnce sync.Once
			afterFlushHook := func() { afterFlushOnce.Do(func() { close(atAfterFlush) }) }
			ss2e.testAfterFlushAsyncDeletes.Store(&afterFlushHook)
			defer ss2e.testAfterFlushAsyncDeletes.Store(nil)

			fdb2e.failStagedMetaHas.Store(true)
			fdb2e.failStagedMetaGet.Store(true)
			close(releaseBeforeFlush)
			select {
			case <-atAfterFlush:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2e): timed out waiting for delayed old drain flush exit")
			}
			ss2e.testAfterFlushAsyncDeletes.Store(nil)
			// Also verify the empty-backlog Ready-refresh path under a stale epoch.
			var emptyLocal []rawdb.SyncStagedBlockDelete
			ss2e.stageDiskMu.Lock()
			staleEmptyEpoch := ss2e.pendingAsyncDeleteEpoch - 1
			ss2e.stageDiskMu.Unlock()
			pausedEmpty, staleEmpty := ss2e.flushPendingAsyncStagedDeletesForEpoch(&emptyLocal, true, staleEmptyEpoch, true)
			fdb2e.failStagedMetaHas.Store(false)
			fdb2e.failStagedMetaGet.Store(false)

			if pausedEmpty || !staleEmpty {
				t.Fatalf("R3-04b(2e): empty-backlog stale flush = (paused=%v stale=%v), want (false, true)", pausedEmpty, staleEmpty)
			}
			if gotPending := ss2e.pendingAsyncDeletesCount(); gotPending != 0 {
				t.Fatalf("R3-04b(2e): delayed old drain resurrected %d obsolete retries into replacement session!", gotPending)
			}
			readyAfterResume, okAfterResume, errAfterResume := rawdb.ReadStageProgressRow(baseDB2e, rawdb.StageSyncBodiesReady)
			if errAfterResume != nil || !okAfterResume || readyAfterResume.BlockNum != 6 || readyAfterResume.BlockHash != blk2e6.Hash() {
				t.Fatalf("R3-04b(2e): delayed old drain corrupted replacement Ready #6: row=%+v ok=%v err=%v",
					readyAfterResume, okAfterResume, errAfterResume)
			}
			if _, ok6, err6 := rawdb.ReadSyncStagedBlockMetadata(baseDB2e, 6); err6 != nil || !ok6 {
				t.Fatalf("R3-04b(2e): replacement staged #6 lost: ok=%v err=%v", ok6, err6)
			}

			close(releaseInit2e)
			select {
			case <-init2eDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2e): timed out waiting for replacement startup activation")
			}
			select {
			case <-drain2eDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2e): timed out waiting for delayed old drain exit")
			}
			if !init2eOK.Load() || !ss2e.IsSyncing() || ss2e.pendingAsyncDeletesCount() != 0 {
				t.Fatalf("R3-04b(2e): replacement activation failed: ok=%v syncing=%v pending=%d",
					init2eOK.Load(), ss2e.IsSyncing(), ss2e.pendingAsyncDeletesCount())
			}
		}

		// R3-04b(2f) — P2-1 + P3-1 + P3-3 + P3-7: Parameterized across BOTH async
		// depths 2 and 4 (verifying deep async drains defer eager InsertSession
		// creation until after reconcileHandoffForEpoch!). Late async commitment of #5
		// after failover + replacement H restores #5 against head #4 MUST NOT sticky-
		// pause H on stale resumePhases, MUST NOT strand durable #5 or
		// stagedDiskOwner[5], and MUST reconcile all 4 sync diagnostic stages + delete
		// #5 BEFORE selecting #6:
		// (a) Stage ONLY #5 initially; park G at BOTH commit fold AND foreground
		//     testBeforeEmptyDrainFinish before staging #6 + Ready #6; drive the REAL
		//     drainBufferedBlocks() wrapper through H's reconcileHandoffForEpoch and
		//     observe via testAfterHandoffReconcile BEFORE H selects #6!
		// (b) Seed durable head-recovery evidence at #4 (net/sync_test.go:792-825) so
		//     H rewinds G's ahead-of-head SyncImport/SyncExecution #5 back to #4, inject
		//     a transient delete fault on #5 (verifying retry retention), and assert H
		//     remains active & unpaused with all 4 sync stages at #5, #5 cleaned up,
		//     and unrelated #7 intact!
		for _, asyncDepth := range []int{2, 4} {
			asyncDepth := asyncDepth
			t.Run(fmt.Sprintf("R3_04b_2f_depth_%d", asyncDepth), func(t *testing.T) {
				t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", strconv.Itoa(asyncDepth))
				// (a) Deterministic #5 isolation + real drainBufferedBlocks() handoff before #6.
				baseDB2f := ethrawdb.NewMemoryDatabase()
				fdb2f := newFailingBatchDeleteDB(baseDB2f)
				sdb2f := state.NewDatabase(fdb2f)
				if _, _, err := core.SetupGenesisBlock(fdb2f, genesis); err != nil {
					t.Fatalf("R3-04b(2f-a/d%d): setup genesis: %v", asyncDepth, err)
				}
				bc2f, err := core.NewBlockChain(fdb2f, sdb2f, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("R3-04b(2f-a/d%d): new blockchain: %v", asyncDepth, err)
				}
				defer func() { _ = bc2f.Close() }()
				parent2f := bc2f.CurrentBlock().Hash()
				for n := int64(1); n <= 4; n++ {
					blk := stubBlock(n, parent2f)
					if err := bc2f.InsertBlock(blk); err != nil {
						t.Fatalf("R3-04b(2f-a/d%d): insert #%d: %v", asyncDepth, n, err)
					}
					parent2f = blk.Hash()
				}
				bc2f.SetAsyncCommit(true)
				if gotDepth := bc2f.PipelinedCommitDepth(); gotDepth != asyncDepth {
					t.Fatalf("R3-04b(2f-a/d%d): expected PipelinedCommitDepth=%d, got %d", asyncDepth, asyncDepth, gotDepth)
				}
				h2f := NewTronHandler(bc2f, txpool.New(), nil)
				defer h2f.Stop()
				ss2f := NewSyncService(bc2f, h2f)
				h2f.SetSyncService(ss2f)
				defer ss2f.Stop()

				// Initially stage ONLY #5 (no #6 on disk yet!) so G cannot restore/acquire #6.
				blk2f5 := stubBlock(5, parent2f)
				blk2f6 := stubBlock(6, blk2f5.Hash())
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2f, blk2f5, rawOf(t, blk2f5)); res.StageError != nil {
					t.Fatalf("R3-04b(2f-a/d%d): stage #5: %v", asyncDepth, res.StageError)
				}

				p2fOld, close2fOld := testPeer(t, fmt.Sprintf("r304b-late-old-d%d:18888", asyncDepth))
				defer close2fOld()
				p2fNew, close2fNew := testPeer(t, fmt.Sprintf("r304b-late-new-d%d:18888", asyncDepth))
				defer close2fNew()

				ss2f.mu.Lock()
				if !ss2f.initSessionLocked(time.Now()) {
					ss2f.mu.Unlock()
					t.Fatalf("R3-04b(2f-a/d%d): initial session G init failed", asyncDepth)
				}
				ss2f.addPeerStateLocked(p2fOld)
				ss2f.mu.Unlock()

				atFold2f := make(chan struct{})
				releaseFold2f := make(chan struct{})
				var fold2fOnce sync.Once
				core.SetCommitFoldHookForTest(func(blockNum uint64) error {
					if blockNum == 5 {
						fold2fOnce.Do(func() {
							close(atFold2f)
							<-releaseFold2f
						})
					}
					return nil
				})
				atEmptyFinish2f := make(chan struct{})
				releaseEmptyFinish2f := make(chan struct{})
				var emptyFinish2fOnce sync.Once
				emptyFinish2fHook := func() {
					emptyFinish2fOnce.Do(func() {
						close(atEmptyFinish2f)
						<-releaseEmptyFinish2f
					})
				}
				ss2f.testBeforeEmptyDrainFinish.Store(&emptyFinish2fHook)
				atAfterHandoff2f := make(chan struct{})
				releaseAfterHandoff2f := make(chan struct{})
				var afterHandoff2fOnce sync.Once
				afterHandoff2fHook := func() {
					afterHandoff2fOnce.Do(func() {
						close(atAfterHandoff2f)
						<-releaseAfterHandoff2f
					})
				}
				ss2f.testAfterHandoffReconcile.Store(&afterHandoff2fHook)

				// P3-7: Release barriers and join <-drain2fDone BEFORE clearing global
				// commitFoldHook so timeouts cannot race an active worker hook read.
				drain2fDone := make(chan struct{})
				var drain2fStarted atomic.Bool
				defer func() {
					for _, ch := range []chan struct{}{releaseFold2f, releaseEmptyFinish2f, releaseAfterHandoff2f} {
						select {
						case <-ch:
						default:
							close(ch)
						}
					}
					if drain2fStarted.Load() {
						<-drain2fDone
					}
					core.SetCommitFoldHookForTest(nil)
					ss2f.testBeforeEmptyDrainFinish.Store(nil)
					ss2f.testAfterHandoffReconcile.Store(nil)
				}()

				drain2fStarted.Store(true)
				go func() {
					defer close(drain2fDone)
					ss2f.drainBufferedBlocks()
				}()
				select {
				case <-atFold2f:
				case <-time.After(3 * time.Second):
					t.Fatalf("R3-04b(2f-a/d%d): timed out waiting for commit fold hook on #5", asyncDepth)
				}
				select {
				case <-atEmptyFinish2f:
				case <-time.After(3 * time.Second):
					t.Fatalf("R3-04b(2f-a/d%d): timed out waiting for testBeforeEmptyDrainFinish", asyncDepth)
				}
				ss2f.testBeforeEmptyDrainFinish.Store(nil)
				if gotHead := bc2f.CurrentBlock().Number(); gotHead != 4 {
					t.Fatalf("R3-04b(2f-a/d%d): expected canonical head=4 before fold release, got %d", asyncDepth, gotHead)
				}

				// Now that G is parked in EmptyDrain right before sess.Finish(), stage #6 +
				// Ready #6, fail over p2fOld, and activate replacement H against head #4!
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2f, blk2f6, rawOf(t, blk2f6)); res.StageError != nil {
					t.Fatalf("R3-04b(2f-a/d%d): stage #6: %v", asyncDepth, res.StageError)
				}
				if err := rawdb.WriteStageProgressWithHash(baseDB2f, rawdb.StageSyncBodiesReady, 6, blk2f6.Hash()); err != nil {
					t.Fatalf("R3-04b(2f-a/d%d): write Ready #6: %v", asyncDepth, err)
				}
				ss2f.PeerDisconnected(p2fOld)
				ss2f.mu.Lock()
				okH := ss2f.initSessionLockedWithOptions(time.Now(), true)
				if okH {
					if psH, _ := ss2f.addPeerStateLocked(p2fNew); psH != nil {
						psH.chainRequested = true
					}
				}
				ss2f.mu.Unlock()
				if !okH || !ss2f.IsSyncing() {
					t.Fatalf("R3-04b(2f-a/d%d): replacement session H failed to activate: ok=%v syncing=%v", asyncDepth, okH, ss2f.IsSyncing())
				}

				// Release G's commit fold & EmptyDrain Finish(); H's real drainBufferedBlocks()
				// pass runs reconcileHandoffForEpoch BEFORE selecting #6 and parks at testAfterHandoffReconcile!
				close(releaseFold2f)
				close(releaseEmptyFinish2f)
				select {
				case <-atAfterHandoff2f:
				case <-time.After(3 * time.Second):
					t.Fatalf("R3-04b(2f-a/d%d): timed out waiting for H reconcileHandoffForEpoch before #6", asyncDepth)
				}
				ss2f.testAfterHandoffReconcile.Store(nil)

				// Observe H's state AFTER handoff reconciliation and BEFORE H selects #6!
				if gotHead := bc2f.CurrentBlock().Number(); gotHead != 5 {
					t.Fatalf("R3-04b(2f-a/d%d): expected head=5 before #6 selection, got %d", asyncDepth, gotHead)
				}
				if _, ok5, err5 := rawdb.ReadSyncStagedBlockMetadata(baseDB2f, 5); err5 != nil || ok5 {
					t.Fatalf("R3-04b(2f-a/d%d): durable #5 remained stranded before #6: ok=%v err=%v", asyncDepth, ok5, err5)
				}
				if _, ok6, err6 := rawdb.ReadSyncStagedBlockMetadata(baseDB2f, 6); err6 != nil || !ok6 {
					t.Fatalf("R3-04b(2f-a/d%d): unrelated durable #6 was lost/consumed before selection: ok=%v err=%v", asyncDepth, ok6, err6)
				}
				ss2f.stageDiskMu.Lock()
				_, own5Mid := ss2f.stagedDiskOwner[5]
				_, own6Mid := ss2f.stagedDiskOwner[6]
				ss2f.stageDiskMu.Unlock()
				if own5Mid || !own6Mid || ss2f.pendingAsyncDeletesCount() != 0 {
					t.Fatalf("R3-04b(2f-a/d%d): handoff reconciliation did not converge: own5=%v own6=%v pending=%d",
						asyncDepth, own5Mid, own6Mid, ss2f.pendingAsyncDeletesCount())
				}
				readyMid, okReadyMid, errReadyMid := rawdb.ReadStageProgressRow(baseDB2f, rawdb.StageSyncBodiesReady)
				if errReadyMid != nil || !okReadyMid || readyMid.BlockNum != 6 || readyMid.BlockHash != blk2f6.Hash() {
					t.Fatalf("R3-04b(2f-a/d%d): Ready #6 corrupted before #6 selection: row=%+v ok=%v err=%v",
						asyncDepth, readyMid, okReadyMid, errReadyMid)
				}
				for _, st := range syncdl.SyncPipelineProgressStages() {
					row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2f, st)
					if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk2f5.Hash() {
						t.Fatalf("R3-04b(2f-a/d%d): sync stage %s before #6 = (%+v, ok=%v, err=%v), want #5", asyncDepth, st, row, okSt, errSt)
					}
				}

				// Release H -> real drainBufferedBlocks() proceeds to import #6 cleanly!
				close(releaseAfterHandoff2f)
				select {
				case <-drain2fDone:
				case <-time.After(3 * time.Second):
					t.Fatalf("R3-04b(2f-a/d%d): timed out waiting for H drainBufferedBlocks() exit", asyncDepth)
				}
				core.SetCommitFoldHookForTest(nil)
				if bc2f.CurrentBlock().Number() != 6 || !ss2f.IsSyncing() || ss2f.IsPaused() || ss2f.pendingAsyncDeletesCount() != 0 {
					t.Fatalf("R3-04b(2f-a/d%d): post-#6 state invalid: head=%d syncing=%v paused=%v pending=%d",
						asyncDepth, bc2f.CurrentBlock().Number(), ss2f.IsSyncing(), ss2f.IsPaused(), ss2f.pendingAsyncDeletesCount())
				}

				// (b) P2-1 + P3-1 regression + delete-retry retention: seed durable
				// head-recovery evidence at #4 (matching net/sync_test.go:792-825) so H
				// rewinds G's ahead-of-head SyncImport/SyncExecution #5 to #4, inject
				// delete fault on H's first handoff pass, and assert H stays active &
				// unpaused (NEVER sticky-paused by G's stale resumePhases!), retains &
				// retries #5 delete, reconciles all 4 hash-bound sync stages to #5 (even
				// at deep async depth 4!), and leaves unrelated #7 untouched!
				baseDB2fb := ethrawdb.NewMemoryDatabase()
				fdb2fb := newFailingBatchDeleteDB(baseDB2fb)
				sdb2fb := state.NewDatabase(fdb2fb)
				if _, _, err := core.SetupGenesisBlock(fdb2fb, genesis); err != nil {
					t.Fatalf("R3-04b(2f-b/d%d): setup genesis: %v", asyncDepth, err)
				}
				bc2fb, err := core.NewBlockChain(fdb2fb, sdb2fb, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("R3-04b(2f-b/d%d): new blockchain: %v", asyncDepth, err)
				}
				defer func() { _ = bc2fb.Close() }()
				parent2fb := bc2fb.CurrentBlock().Hash()
				var blk2fb4 *types.Block
				for n := int64(1); n <= 4; n++ {
					blk := stubBlock(n, parent2fb)
					if err := bc2fb.InsertBlock(blk); err != nil {
						t.Fatalf("R3-04b(2f-b/d%d): insert #%d: %v", asyncDepth, n, err)
					}
					blk2fb4 = blk
					parent2fb = blk.Hash()
				}
				// Seed durable head-recovery evidence at #4 (net/sync_test.go:792-825) so H's
				// startup deletes G's ahead-of-head #5 sync stages and reconstructs all 4 at #4!
				if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB2fb, blk2fb4.Number(), blk2fb4.Hash()); err != nil {
					t.Fatalf("R3-04b(2f-b/d%d): write canonical stage #4: %v", asyncDepth, err)
				}
				if err := rawdb.WriteStageProgressWithHash(baseDB2fb, rawdb.StageTxLookup, blk2fb4.Number(), blk2fb4.Hash()); err != nil {
					t.Fatalf("R3-04b(2f-b/d%d): write tx lookup #4: %v", asyncDepth, err)
				}
				if err := rawdb.WriteStageProgress(baseDB2fb, rawdb.StageSyncInventory, blk2fb4.Number()+100); err != nil {
					t.Fatalf("R3-04b(2f-b/d%d): write sync inventory: %v", asyncDepth, err)
				}
				bc2fb.SetAsyncCommit(true)
				if gotDepth := bc2fb.PipelinedCommitDepth(); gotDepth != asyncDepth {
					t.Fatalf("R3-04b(2f-b/d%d): expected PipelinedCommitDepth=%d, got %d", asyncDepth, asyncDepth, gotDepth)
				}
				h2fb := NewTronHandler(bc2fb, txpool.New(), nil)
				defer h2fb.Stop()
				ss2fb := NewSyncService(bc2fb, h2fb)
				h2fb.SetSyncService(ss2fb)
				defer ss2fb.Stop()
				blk2fb5 := stubBlock(5, parent2fb)
				blk2fb6 := stubBlock(6, blk2fb5.Hash())
				blk2fb7 := stubBlock(7, blk2fb6.Hash())
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2fb, blk2fb5, rawOf(t, blk2fb5)); res.StageError != nil {
					t.Fatalf("R3-04b(2f-b/d%d): stage #5: %v", asyncDepth, res.StageError)
				}
				p2fbOld, close2fbOld := testPeer(t, fmt.Sprintf("r304b-gap-old-d%d:18888", asyncDepth))
				defer close2fbOld()
				p2fbNew, close2fbNew := testPeer(t, fmt.Sprintf("r304b-gap-new-d%d:18888", asyncDepth))
				defer close2fbNew()
				ss2fb.mu.Lock()
				if !ss2fb.initSessionLocked(time.Now()) {
					ss2fb.mu.Unlock()
					t.Fatalf("R3-04b(2f-b/d%d): init G failed", asyncDepth)
				}
				ss2fb.addPeerStateLocked(p2fbOld)
				ss2fb.mu.Unlock()

				atFold2fb := make(chan struct{})
				releaseFold2fb := make(chan struct{})
				var fold2fbOnce sync.Once
				core.SetCommitFoldHookForTest(func(blockNum uint64) error {
					if blockNum == 5 {
						fold2fbOnce.Do(func() {
							close(atFold2fb)
							<-releaseFold2fb
						})
					}
					return nil
				})
				atEmpty2fb := make(chan struct{})
				releaseEmpty2fb := make(chan struct{})
				var empty2fbOnce sync.Once
				empty2fbHook := func() {
					empty2fbOnce.Do(func() {
						close(atEmpty2fb)
						<-releaseEmpty2fb
					})
				}
				ss2fb.testBeforeEmptyDrainFinish.Store(&empty2fbHook)

				// P3-7: Release barriers and join <-drain2fbDone BEFORE clearing global hook.
				drain2fbDone := make(chan struct{})
				var drain2fbStarted atomic.Bool
				defer func() {
					for _, ch := range []chan struct{}{releaseFold2fb, releaseEmpty2fb} {
						select {
						case <-ch:
						default:
							close(ch)
						}
					}
					if drain2fbStarted.Load() {
						<-drain2fbDone
					}
					core.SetCommitFoldHookForTest(nil)
					ss2fb.testBeforeEmptyDrainFinish.Store(nil)
				}()

				drain2fbStarted.Store(true)
				go func() {
					defer close(drain2fbDone)
					ss2fb.drainBufferedBlocks()
				}()
				select {
				case <-atFold2fb:
				case <-time.After(3 * time.Second):
					t.Fatalf("R3-04b(2f-b/d%d): timed out waiting for fold hook on #5", asyncDepth)
				}
				select {
				case <-atEmpty2fb:
				case <-time.After(3 * time.Second):
					t.Fatalf("R3-04b(2f-b/d%d): timed out waiting for testBeforeEmptyDrainFinish", asyncDepth)
				}
				ss2fb.testBeforeEmptyDrainFinish.Store(nil)

				// Verify G wrote SyncExecution #5 (and yielded resumePhases) before H replaces G!
				if execRow, okExec, errExec := rawdb.ReadStageProgressRow(baseDB2fb, rawdb.StageSyncExecution); errExec != nil || !okExec || execRow.BlockNum != 5 {
					t.Fatalf("R3-04b(2f-b/d%d): expected G SyncExecution #5 before failover, got (%+v, ok=%v, err=%v)", asyncDepth, execRow, okExec, errExec)
				}
				ss2fb.PeerDisconnected(p2fbOld)
				ss2fb.mu.Lock()
				ok2fbH := ss2fb.initSessionLockedWithOptions(time.Now(), true)
				if ok2fbH {
					if psH, _ := ss2fb.addPeerStateLocked(p2fbNew); psH != nil {
						psH.chainRequested = true
					}
				}
				ss2fb.mu.Unlock()
				if !ok2fbH {
					t.Fatalf("R3-04b(2f-b/d%d): replacement H init failed", asyncDepth)
				}
				// Verify H reconstructed SyncExecution back to #4 (the exact P2-1 trigger!).
				if execRowH, okExecH, errExecH := rawdb.ReadStageProgressRow(baseDB2fb, rawdb.StageSyncExecution); errExecH != nil || !okExecH || execRowH.BlockNum != 4 {
					t.Fatalf("R3-04b(2f-b/d%d): expected H startup to reconstruct SyncExecution #4, got (%+v, ok=%v, err=%v)", asyncDepth, execRowH, okExecH, errExecH)
				}
				// Stage out-of-order block #7 (gap at #6) and inject transient delete fault on
				// pass 1 so we prove BOTH P2-1 non-pause AND failed-delete retry retention!
				if err := rawdb.WriteSyncStagedBlockRaw(baseDB2fb, blk2fb7, rawOf(t, blk2fb7)); err != nil {
					t.Fatalf("R3-04b(2f-b/d%d): stage #7: %v", asyncDepth, err)
				}
				fdb2fb.failStagedDeleteOnly.Store(true)
				close(releaseFold2fb)
				close(releaseEmpty2fb)
				select {
				case <-drain2fbDone:
				case <-time.After(3 * time.Second):
					t.Fatalf("R3-04b(2f-b/d%d): timed out waiting for drainBufferedBlocks pass 1", asyncDepth)
				}
				core.SetCommitFoldHookForTest(nil)
				fdb2fb.failStagedDeleteOnly.Store(false)

				// P2-1 assertion: healthy replacement H MUST NOT be sticky-paused by G's stale resumePhases!
				if ss2fb.IsPaused() || !ss2fb.IsSyncing() {
					_, pBlk, _, pErr := ss2fb.pause.Status()
					t.Fatalf("P2-1 R3-04b(2f-b/d%d): stale async resumePhases sticky-paused healthy H! paused=%v syncing=%v pauseBlk=%d err=%v",
						asyncDepth, ss2fb.IsPaused(), ss2fb.IsSyncing(), pBlk, pErr)
				}
				if bc2fb.CurrentBlock().Number() != 5 {
					t.Fatalf("R3-04b(2f-b/d%d): head=%d want 5", asyncDepth, bc2fb.CurrentBlock().Number())
				}
				// Failed delete on pass 1 retained #5 in pendingAsyncDeletes & stagedDiskOwner[5].
				ss2fb.stageDiskMu.Lock()
				_, own5Retained := ss2fb.stagedDiskOwner[5]
				ss2fb.stageDiskMu.Unlock()
				if ss2fb.pendingAsyncDeletesCount() != 1 || !own5Retained {
					t.Fatalf("R3-04b(2f-b/d%d): failed delete did not retain retry/owner: pending=%d own5=%v",
						asyncDepth, ss2fb.pendingAsyncDeletesCount(), own5Retained)
				}
				// Pass 2 (fault cleared) through real drainBufferedBlocks() cleans up #5 cleanly!
				ss2fb.drainBufferedBlocks()
				if ss2fb.IsPaused() || !ss2fb.IsSyncing() {
					t.Fatalf("R3-04b(2f-b/d%d): H paused/inactive after pass 2: paused=%v syncing=%v", asyncDepth, ss2fb.IsPaused(), ss2fb.IsSyncing())
				}
				if _, ok5, err5 := rawdb.ReadSyncStagedBlockMetadata(baseDB2fb, 5); err5 != nil || ok5 {
					t.Fatalf("R3-04b(2f-b/d%d): durable #5 stranded after pass 2: ok=%v err=%v", asyncDepth, ok5, err5)
				}
				if _, ok7, err7 := rawdb.ReadSyncStagedBlockMetadata(baseDB2fb, 7); err7 != nil || !ok7 {
					t.Fatalf("R3-04b(2f-b/d%d): unrelated #7 lost: ok=%v err=%v", asyncDepth, ok7, err7)
				}
				ss2fb.stageDiskMu.Lock()
				_, own5b := ss2fb.stagedDiskOwner[5]
				ss2fb.stageDiskMu.Unlock()
				if own5b || ss2fb.pendingAsyncDeletesCount() != 0 {
					t.Fatalf("R3-04b(2f-b/d%d): residual owner/pending: own5=%v pending=%d", asyncDepth, own5b, ss2fb.pendingAsyncDeletesCount())
				}
				for _, st := range syncdl.SyncPipelineProgressStages() {
					row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2fb, st)
					if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk2fb5.Hash() {
						t.Fatalf("P2-1/P3-1 R3-04b(2f-b/d%d): sync stage %s = (%+v, ok=%v, err=%v), want #5", asyncDepth, st, row, okSt, errSt)
					}
				}
			})
		}

		// R3-04b(2f-c) — P3-3 + P3-4:
		// (1) P3-3: Generation-only EmptyDrain exit (last peer disconnects during
		//     sess.Finish() without replacement startup advancing pendingAsyncDeleteEpoch)
		//     MUST retain same-epoch resumePhases and converge to #5/#5/#5/#5.
		// (2) P3-4: Stale async prefix writer (both clearReady=true and clearReady=false
		//     fallback) MUST NOT write obsolete diagnostic rows into H after epoch advances.
		{
			baseDB2fc := ethrawdb.NewMemoryDatabase()
			sdb2fc := state.NewDatabase(baseDB2fc)
			if _, _, err := core.SetupGenesisBlock(baseDB2fc, genesis); err != nil {
				t.Fatalf("P3-3: setup genesis: %v", err)
			}
			bc2fc, err := core.NewBlockChain(baseDB2fc, sdb2fc, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P3-3: new blockchain: %v", err)
			}
			defer func() { _ = bc2fc.Close() }()
			parent2fc := bc2fc.CurrentBlock().Hash()
			var blk2fc4 *types.Block
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2fc)
				if err := bc2fc.InsertBlock(blk); err != nil {
					t.Fatalf("P3-3: insert #%d: %v", n, err)
				}
				blk2fc4 = blk
				parent2fc = blk.Hash()
			}
			if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB2fc, blk2fc4.Number(), blk2fc4.Hash()); err != nil {
				t.Fatalf("P3-3: write canonical #4: %v", err)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2fc, rawdb.StageTxLookup, blk2fc4.Number(), blk2fc4.Hash()); err != nil {
				t.Fatalf("P3-3: write tx lookup #4: %v", err)
			}
			if err := rawdb.WriteStageProgress(baseDB2fc, rawdb.StageSyncInventory, blk2fc4.Number()+100); err != nil {
				t.Fatalf("P3-3: write sync inventory: %v", err)
			}
			bc2fc.SetAsyncCommit(true)
			h2fc := NewTronHandler(bc2fc, txpool.New(), nil)
			defer h2fc.Stop()
			ss2fc := NewSyncService(bc2fc, h2fc)
			h2fc.SetSyncService(ss2fc)
			defer ss2fc.Stop()
			blk2fc5 := stubBlock(5, parent2fc)
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2fc, blk2fc5, rawOf(t, blk2fc5)); res.StageError != nil {
				t.Fatalf("P3-3: stage #5: %v", res.StageError)
			}
			p2fcOld, close2fcOld := testPeer(t, "r304b-p33-old:18888")
			defer close2fcOld()
			ss2fc.mu.Lock()
			if !ss2fc.initSessionLocked(time.Now()) {
				ss2fc.mu.Unlock()
				t.Fatal("P3-3: init G failed")
			}
			ss2fc.addPeerStateLocked(p2fcOld)
			ss2fc.mu.Unlock()

			// P3-4: Hold #5's commit fold so SyncImport/SyncExecution are #5 while
			// SyncCommitment/SyncFinish remain #4 (genuinely exercising pending
			// resumePhases!), and join <-drain2fcDone BEFORE clearing global hook!
			atFold2fc := make(chan struct{})
			releaseFold2fc := make(chan struct{})
			var fold2fcOnce sync.Once
			core.SetCommitFoldHookForTest(func(blockNum uint64) error {
				if blockNum == 5 {
					fold2fcOnce.Do(func() {
						close(atFold2fc)
						<-releaseFold2fc
					})
				}
				return nil
			})
			atEmpty2fc := make(chan struct{})
			releaseEmpty2fc := make(chan struct{})
			var empty2fcOnce sync.Once
			empty2fcHook := func() {
				empty2fcOnce.Do(func() {
					close(atEmpty2fc)
					<-releaseEmpty2fc
				})
			}
			ss2fc.testBeforeEmptyDrainFinish.Store(&empty2fcHook)
			drain2fcDone := make(chan struct{})
			var drain2fcStarted atomic.Bool
			defer func() {
				for _, ch := range []chan struct{}{releaseFold2fc, releaseEmpty2fc} {
					select {
					case <-ch:
					default:
						close(ch)
					}
				}
				if drain2fcStarted.Load() {
					<-drain2fcDone
				}
				core.SetCommitFoldHookForTest(nil)
				ss2fc.testBeforeEmptyDrainFinish.Store(nil)
			}()
			drain2fcStarted.Store(true)
			go func() {
				defer close(drain2fcDone)
				ss2fc.drainBufferedBlocks()
			}()
			select {
			case <-atFold2fc:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-3/P3-4: timed out waiting for commit fold hook on #5")
			}
			select {
			case <-atEmpty2fc:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-3/P3-4: timed out waiting for testBeforeEmptyDrainFinish")
			}
			ss2fc.testBeforeEmptyDrainFinish.Store(nil)
			// Verify intermediate #5/#5/#4/#4 prefix proving resumePhases suffix is genuinely pending!
			wantMid := map[rawdb.StageID]uint64{
				rawdb.StageSyncImport:     5,
				rawdb.StageSyncExecution:  5,
				rawdb.StageSyncCommitment: 4,
				rawdb.StageSyncFinish:     4,
			}
			for st, wantNum := range wantMid {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2fc, st)
				if errSt != nil || !okSt || row.BlockNum != wantNum {
					t.Fatalf("P3-4: expected intermediate stage %s=#%d before disconnect, got (%+v, ok=%v, err=%v)",
						st, wantNum, row, okSt, errSt)
				}
			}
			// Disconnect last peer WITHOUT starting replacement H -> verify sessionGen
			// advances while pendingAsyncDeleteEpoch remains unchanged!
			ss2fc.mu.Lock()
			genBefore2fc := ss2fc.sessionGen
			ss2fc.stageDiskMu.Lock()
			epochBefore2fc := ss2fc.pendingAsyncDeleteEpoch
			ss2fc.stageDiskMu.Unlock()
			ss2fc.mu.Unlock()
			ss2fc.PeerDisconnected(p2fcOld)
			ss2fc.mu.Lock()
			genAfter2fc := ss2fc.sessionGen
			ss2fc.stageDiskMu.Lock()
			epochAfter2fc := ss2fc.pendingAsyncDeleteEpoch
			ss2fc.stageDiskMu.Unlock()
			ss2fc.mu.Unlock()
			if genAfter2fc == genBefore2fc || epochAfter2fc != epochBefore2fc {
				t.Fatalf("P3-4: expected generation-only disconnect (gen %d->%d, epoch %d->%d)",
					genBefore2fc, genAfter2fc, epochBefore2fc, epochAfter2fc)
			}
			close(releaseFold2fc)
			close(releaseEmpty2fc)
			select {
			case <-drain2fcDone:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-3: timed out waiting for drain exit")
			}
			core.SetCommitFoldHookForTest(nil)
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2fc, st)
				if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk2fc5.Hash() {
					t.Fatalf("P3-3: generation-only EmptyDrain exit discarded valid same-epoch suffix! stage %s = (%+v, ok=%v, err=%v), want #5",
						st, row, okSt, errSt)
				}
			}

			// (2) P3-4: Stale async prefix writer MUST NOT write diagnostic rows or Ready
			// into H across BOTH clearReady=true and clearReady=false fallback paths.
			ss2fc.stageDiskMu.Lock()
			staleEpochP34 := ss2fc.pendingAsyncDeleteEpoch
			ss2fc.pendingAsyncDeleteEpoch++
			ss2fc.stageDiskMu.Unlock()
			if err := rawdb.WriteStageProgressWithHash(baseDB2fc, rawdb.StageSyncBodiesReady, 6, stubBlock(6, blk2fc5.Hash()).Hash()); err != nil {
				t.Fatalf("P3-4: seed Ready #6: %v", err)
			}
			staleRows := []rawdb.StageProgress{
				{Stage: rawdb.StageSyncImport, BlockNum: 99, BlockHash: blk2fc5.Hash(), HasBlockHash: true},
				{Stage: rawdb.StageSyncExecution, BlockNum: 99, BlockHash: blk2fc5.Hash(), HasBlockHash: true},
			}
			staleDels := []rawdb.SyncStagedBlockDelete{{Number: 99, Hash: blk2fc5.Hash()}}
			var staleLocalPending []rawdb.SyncStagedBlockDelete
			staleApplier := syncImportedBatchProgressApplier{
				service:             ss2fc,
				pendingAsyncDeletes: &staleLocalPending,
				deleteEpoch:         staleEpochP34,
				checkDeleteEpoch:    true,
			}
			// Fallback clearReady=false path:
			resFallback := staleApplier.WriteImportedSyncProgress(staleDels, staleRows)
			if resFallback.ProgressRows != 0 || resFallback.ProgressError != nil || len(staleLocalPending) != 0 {
				t.Fatalf("P3-4: stale async fallback writer published progress/pending: res=%+v pending=%d", resFallback, len(staleLocalPending))
			}
			// Primary clearReady=true path:
			resPrimary, readyPrimary, usedPrimary := staleApplier.WriteImportedSyncProgressAndReady(staleDels, staleRows)
			if !usedPrimary || resPrimary.ProgressRows != 0 || resPrimary.ProgressError != nil || readyPrimary.Deleted || len(staleLocalPending) != 0 {
				t.Fatalf("P3-4: stale async primary writer published progress/Ready/pending: res=%+v ready=%+v used=%v pending=%d",
					resPrimary, readyPrimary, usedPrimary, len(staleLocalPending))
			}
			for _, st := range []rawdb.StageID{rawdb.StageSyncImport, rawdb.StageSyncExecution} {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2fc, st)
				if errSt != nil || !okSt || row.BlockNum != 5 {
					t.Fatalf("P3-4: stale async writer overwrote stage %s to (%+v, ok=%v, err=%v), want untouched #5", st, row, okSt, errSt)
				}
			}
			if rRow, rOK, rErr := rawdb.ReadStageProgressRow(baseDB2fc, rawdb.StageSyncBodiesReady); rErr != nil || !rOK || rRow.BlockNum != 6 {
				t.Fatalf("P3-4: stale async writer mutated Ready #6: (%+v, ok=%v, err=%v)", rRow, rOK, rErr)
			}
		}

		// R3-04b(2g) — P2-2: Synchronous progress writer & fallback (full
		// ApplyImportedBatchProgressPlan for BOTH ordinary progress AND the
		// empty-progress canonical-covered fast path) MUST honor deleteEpoch so a
		// stale synchronous drain cannot delete H's restored #5 or orphan Ready #5!
		{
			baseDB2g := ethrawdb.NewMemoryDatabase()
			sdb2g := state.NewDatabase(baseDB2g)
			if _, _, err := core.SetupGenesisBlock(baseDB2g, genesis); err != nil {
				t.Fatalf("R3-04b(2g): setup genesis: %v", err)
			}
			bc2g, err := core.NewBlockChain(baseDB2g, sdb2g, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("R3-04b(2g): new blockchain: %v", err)
			}
			defer func() { _ = bc2g.Close() }()
			if bc2g.PipelinedCommitDepth() != 0 {
				t.Fatalf("R3-04b(2g): expected synchronous PipelinedCommitDepth=0, got %d", bc2g.PipelinedCommitDepth())
			}
			parent2g := bc2g.CurrentBlock().Hash()
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2g)
				if err := bc2g.InsertBlock(blk); err != nil {
					t.Fatalf("R3-04b(2g): insert #%d: %v", n, err)
				}
				parent2g = blk.Hash()
			}
			blk2g5 := stubBlock(5, parent2g)
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2g, blk2g5, rawOf(t, blk2g5)); res.StageError != nil {
				t.Fatalf("R3-04b(2g): stage #5: %v", res.StageError)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g, rawdb.StageSyncBodiesReady, 5, blk2g5.Hash()); err != nil {
				t.Fatalf("R3-04b(2g): write Ready #5: %v", err)
			}

			ss2g := NewSyncService(bc2g, nil)
			defer ss2g.Stop()
			ss2g.mu.Lock()
			if !ss2g.initSessionLocked(time.Now()) {
				ss2g.mu.Unlock()
				t.Fatal("R3-04b(2g): init G failed")
			}
			ss2g.stageDiskMu.Lock()
			oldEpoch2g := ss2g.pendingAsyncDeleteEpoch
			ss2g.stageDiskMu.Unlock()
			// Replacement session H starts at head #4, bumps epoch, restores #5, publishes Ready #5!
			if !ss2g.initSessionLocked(time.Now()) {
				ss2g.mu.Unlock()
				t.Fatal("R3-04b(2g): init H failed")
			}
			ss2g.stageDiskMu.Lock()
			curEpoch2g := ss2g.pendingAsyncDeleteEpoch
			ss2g.stageDiskMu.Unlock()
			ss2g.mu.Unlock()
			if curEpoch2g == oldEpoch2g {
				t.Fatalf("R3-04b(2g): expected epoch advance, got %d == %d", curEpoch2g, oldEpoch2g)
			}

			// Simulate G completing its already-acquired synchronous insert of #5 (head becomes 5).
			if err := bc2g.InsertBlock(blk2g5); err != nil {
				t.Fatalf("R3-04b(2g): insert #5: %v", err)
			}
			staleApplier := syncImportedBatchProgressApplier{
				service:          ss2g,
				deleteEpoch:      oldEpoch2g,
				checkDeleteEpoch: true,
			}
			del5 := []rawdb.SyncStagedBlockDelete{{Number: 5, Hash: blk2g5.Hash()}}
			prog5 := []rawdb.StageProgress{{Stage: rawdb.StageSyncImport, BlockNum: 5, BlockHash: blk2g5.Hash(), HasBlockHash: true}}

			// (1) Ordinary synchronous progress plan under stale epoch -> MUST NOT delete H's #5, owner, or Ready #5!
			ordinaryPlan := syncdl.ImportedBatchProgressPlan{
				OK: true,
				Steps: []syncdl.ImportedBatchProgressStep{
					{Action: syncdl.ImportedBatchWriteProgress, Deletes: del5, Progress: prog5},
					{Action: syncdl.ImportedBatchRefreshBodiesReady},
				},
			}
			_ = syncdl.ApplyImportedBatchProgressPlan(ordinaryPlan, staleApplier)
			if _, ok5, err5 := rawdb.ReadSyncStagedBlockMetadata(baseDB2g, 5); err5 != nil || !ok5 {
				t.Fatalf("R3-04b(2g-1): stale synchronous fallback deleted H's #5 row! ok=%v err=%v", ok5, err5)
			}
			ss2g.stageDiskMu.Lock()
			_, own5After1 := ss2g.stagedDiskOwner[5]
			ss2g.stageDiskMu.Unlock()
			readyAfter1, okReady1, errReady1 := rawdb.ReadStageProgressRow(baseDB2g, rawdb.StageSyncBodiesReady)
			if !own5After1 || errReady1 != nil || !okReady1 || readyAfter1.BlockNum != 5 || readyAfter1.BlockHash != blk2g5.Hash() {
				t.Fatalf("R3-04b(2g-1): stale synchronous progress corrupted owner/Ready: own5=%v ready=(%+v, ok=%v, err=%v)",
					own5After1, readyAfter1, okReady1, errReady1)
			}

			// (2) Empty-progress canonical-covered fast path under stale epoch -> MUST NOT delete H's #5, owner, or Ready #5!
			if err := rawdb.WriteStageProgressWithHash(baseDB2g, rawdb.StageSyncImport, 5, blk2g5.Hash()); err != nil {
				t.Fatalf("R3-04b(2g-2): seed StageSyncImport #5: %v", err)
			}
			emptyProgPlan := syncdl.ImportedBatchProgressPlan{
				OK: true,
				Steps: []syncdl.ImportedBatchProgressStep{
					{Action: syncdl.ImportedBatchWriteProgress, Deletes: del5, Progress: nil},
					{Action: syncdl.ImportedBatchRefreshBodiesReady},
				},
			}
			_ = syncdl.ApplyImportedBatchProgressPlan(emptyProgPlan, staleApplier)
			if _, ok5, err5 := rawdb.ReadSyncStagedBlockMetadata(baseDB2g, 5); err5 != nil || !ok5 {
				t.Fatalf("R3-04b(2g-2): stale empty-progress fast path deleted H's #5 row! ok=%v err=%v", ok5, err5)
			}
			ss2g.stageDiskMu.Lock()
			_, own5After2 := ss2g.stagedDiskOwner[5]
			ss2g.stageDiskMu.Unlock()
			readyAfter2, okReady2, errReady2 := rawdb.ReadStageProgressRow(baseDB2g, rawdb.StageSyncBodiesReady)
			if !own5After2 || errReady2 != nil || !okReady2 || readyAfter2.BlockNum != 5 || readyAfter2.BlockHash != blk2g5.Hash() {
				t.Fatalf("R3-04b(2g-2): stale empty-progress fast path corrupted owner/Ready: own5=%v ready=(%+v, ok=%v, err=%v)",
					own5After2, readyAfter2, okReady2, errReady2)
			}

			// (3) Matching current epoch H succeeds cleanly!
			curApplier := syncImportedBatchProgressApplier{
				service:          ss2g,
				deleteEpoch:      curEpoch2g,
				checkDeleteEpoch: true,
			}
			resCur := syncdl.ApplyImportedBatchProgressPlan(emptyProgPlan, curApplier)
			if resCur.WriteResult.Deleted != 1 {
				t.Fatalf("R3-04b(2g-3): current-epoch synchronous delete failed: %+v", resCur.WriteResult)
			}
			if _, ok5, err5 := rawdb.ReadSyncStagedBlockMetadata(baseDB2g, 5); err5 != nil || ok5 {
				t.Fatalf("R3-04b(2g-3): current-epoch synchronous delete left #5 on disk: ok=%v err=%v", ok5, err5)
			}
			ss2g.stageDiskMu.Lock()
			_, own5Final := ss2g.stagedDiskOwner[5]
			ss2g.stageDiskMu.Unlock()
			if own5Final {
				t.Fatal("R3-04b(2g-3): current-epoch synchronous delete left stagedDiskOwner[5]")
			}

			// (4) P3-1 + P3-2 end-to-end synchronous replacement ending at #5: NO manual
			// #5 progress seeding! G parks after acquiring #5 into importingHash and
			// before InsertBlocks, H replaces G at #4, G finishes synchronous import
			// (stale atomic writer declines). Inject transient WriteStageProgressRows
			// failure on H's first handoff pass -> verify target is RETAINED (no spin!),
			// verify second replacement startup H2 preserves target, verify unbound
			// same-height row is repaired, and verify retry converges all 4 stages to #5!
			baseDB2g4 := ethrawdb.NewMemoryDatabase()
			fdb2g4 := newFailingBatchDeleteDB(baseDB2g4)
			sdb2g4 := state.NewDatabase(fdb2g4)
			if _, _, err := core.SetupGenesisBlock(fdb2g4, genesis); err != nil {
				t.Fatalf("R3-04b(2g-4): setup genesis: %v", err)
			}
			bc2g4, err := core.NewBlockChain(fdb2g4, sdb2g4, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("R3-04b(2g-4): new blockchain: %v", err)
			}
			defer func() { _ = bc2g4.Close() }()
			if bc2g4.PipelinedCommitDepth() != 0 {
				t.Fatalf("R3-04b(2g-4): expected sync depth=0, got %d", bc2g4.PipelinedCommitDepth())
			}
			parent2g4 := bc2g4.CurrentBlock().Hash()
			var blk2g4Four *types.Block
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2g4)
				if err := bc2g4.InsertBlock(blk); err != nil {
					t.Fatalf("R3-04b(2g-4): insert #%d: %v", n, err)
				}
				blk2g4Four = blk
				parent2g4 = blk.Hash()
			}
			if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB2g4, blk2g4Four.Number(), blk2g4Four.Hash()); err != nil {
				t.Fatalf("R3-04b(2g-4): write canonical stage #4: %v", err)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g4, rawdb.StageTxLookup, blk2g4Four.Number(), blk2g4Four.Hash()); err != nil {
				t.Fatalf("R3-04b(2g-4): write tx lookup #4: %v", err)
			}
			if err := rawdb.WriteStageProgress(baseDB2g4, rawdb.StageSyncInventory, blk2g4Four.Number()+100); err != nil {
				t.Fatalf("R3-04b(2g-4): write sync inventory: %v", err)
			}
			blk2g4Five := stubBlock(5, parent2g4)
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2g4, blk2g4Five, rawOf(t, blk2g4Five)); res.StageError != nil {
				t.Fatalf("R3-04b(2g-4): stage #5: %v", res.StageError)
			}
			h2g4 := NewTronHandler(bc2g4, txpool.New(), nil)
			defer h2g4.Stop()
			ss2g4 := NewSyncService(bc2g4, h2g4)
			h2g4.SetSyncService(ss2g4)
			defer ss2g4.Stop()
			p2g4Old, close2g4Old := testPeer(t, "r304b-sync-e2e-old:18888")
			defer close2g4Old()
			p2g4New, close2g4New := testPeer(t, "r304b-sync-e2e-new:18888")
			defer close2g4New()
			p2g4H2, close2g4H2 := testPeer(t, "r304b-sync-e2e-h2:18888")
			defer close2g4H2()
			ss2g4.mu.Lock()
			if !ss2g4.initSessionLocked(time.Now()) {
				ss2g4.mu.Unlock()
				t.Fatal("R3-04b(2g-4): init G failed")
			}
			ss2g4.addPeerStateLocked(p2g4Old)
			ss2g4.mu.Unlock()

			atBeforeImport := make(chan struct{})
			releaseBeforeImport := make(chan struct{})
			var beforeImportOnce sync.Once
			beforeImportHook := func() {
				beforeImportOnce.Do(func() {
					close(atBeforeImport)
					<-releaseBeforeImport
				})
			}
			ss2g4.testBeforeImportBatch.Store(&beforeImportHook)
			drain2g4Done := make(chan struct{})
			var drain2g4Started atomic.Bool
			defer func() {
				// P3-5: Always clear failPutFilter BEFORE joining <-drain2g4Done so a
				// spin regression can never hang failure cleanup.
				fdb2g4.failPutFilter.Store(nil)
				select {
				case <-releaseBeforeImport:
				default:
					close(releaseBeforeImport)
				}
				if drain2g4Started.Load() {
					<-drain2g4Done
				}
				ss2g4.testBeforeImportBatch.Store(nil)
			}()
			drain2g4Started.Store(true)
			go func() {
				defer close(drain2g4Done)
				ss2g4.drainBufferedBlocks()
			}()
			select {
			case <-atBeforeImport:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2g-4): timed out waiting for testBeforeImportBatch")
			}
			ss2g4.testBeforeImportBatch.Store(nil)

			// Failover & start H at head #4 (all 4 sync stages at #4, #5 restored on H).
			ss2g4.PeerDisconnected(p2g4Old)
			ss2g4.mu.Lock()
			ok2g4H := ss2g4.initSessionLockedWithOptions(time.Now(), true)
			if ok2g4H {
				if psH, _ := ss2g4.addPeerStateLocked(p2g4New); psH != nil {
					psH.chainRequested = true
				}
			}
			ss2g4.mu.Unlock()
			if !ok2g4H {
				t.Fatal("R3-04b(2g-4): init H failed")
			}

			// P3-2 + P3-5: Inject transient WriteStageProgressRows failure ONLY for the
			// 4 sync diagnostic stage keys during H's first handoff pass and assert
			// EXACTLY 1 failed diagnostic batch attempt (proving zero spin)!
			syncStageKeys := make([][]byte, 0, 4)
			for _, st := range syncdl.SyncPipelineProgressStages() {
				syncStageKeys = append(syncStageKeys, stageProgressKeyForTest(st))
			}
			fdb2g4.filteredPutFailBatches.Store(0)
			failSyncStagePut := func(key []byte) bool {
				for _, k := range syncStageKeys {
					if bytes.Equal(key, k) {
						return true
					}
				}
				return false
			}
			fdb2g4.failPutFilter.Store(&failSyncStagePut)

			close(releaseBeforeImport)
			select {
			case <-drain2g4Done:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-04b(2g-4): timed out waiting for synchronous replacement pass 1")
			}
			if bc2g4.CurrentBlock().Number() != 5 || !ss2g4.IsSyncing() || ss2g4.IsPaused() {
				t.Fatalf("P3-2 R3-04b(2g-4): pass-1 state invalid: head=%d syncing=%v paused=%v",
					bc2g4.CurrentBlock().Number(), ss2g4.IsSyncing(), ss2g4.IsPaused())
			}
			if gotBatches := fdb2g4.filteredPutFailBatches.Load(); gotBatches != 1 {
				t.Fatalf("P3-5 R3-04b(2g-4): expected exactly 1 failed diagnostic batch on pass 1 (no spin), got %d", gotBatches)
			}
			if _, ok5, err5 := rawdb.ReadSyncStagedBlockMetadata(baseDB2g4, 5); err5 != nil || ok5 {
				t.Fatalf("P3-2 R3-04b(2g-4): durable #5 left on disk: ok=%v err=%v", ok5, err5)
			}
			// Target MUST remain retained (not cleared before persistence succeeded!).
			ss2g4.stageDiskMu.Lock()
			keptNeed := ss2g4.handoffReconcileNeeded
			keptNum := ss2g4.handoffCommittedNum
			keptHash := ss2g4.handoffCommittedHash
			ss2g4.stageDiskMu.Unlock()
			if !keptNeed || keptNum != 5 || keptHash != blk2g4Five.Hash() {
				t.Fatalf("P3-2 R3-04b(2g-4): transient WriteStageProgressRows failure lost handoff target: need=%v num=%d hash=%x",
					keptNeed, keptNum, keptHash)
			}

			// P3-2(c): A SECOND replacement startup H2 before retry MUST revalidate &
			// preserve the pending canonical handoff target <= head!
			fdb2g4.failPutFilter.Store(nil)
			ss2g4.PeerDisconnected(p2g4New)
			ss2g4.mu.Lock()
			ok2g4H2 := ss2g4.initSessionLockedWithOptions(time.Now(), true)
			if ok2g4H2 {
				if psH2, _ := ss2g4.addPeerStateLocked(p2g4H2); psH2 != nil {
					psH2.chainRequested = true
				}
			}
			ss2g4.mu.Unlock()
			if !ok2g4H2 {
				t.Fatal("P3-2 R3-04b(2g-4): second replacement H2 init failed")
			}
			ss2g4.stageDiskMu.Lock()
			h2Need := ss2g4.handoffReconcileNeeded
			h2Num := ss2g4.handoffCommittedNum
			h2Hash := ss2g4.handoffCommittedHash
			ss2g4.stageDiskMu.Unlock()
			if !h2Need || h2Num != 5 || h2Hash != blk2g4Five.Hash() {
				t.Fatalf("P3-2(c) R3-04b(2g-4): second replacement startup dropped valid pending target: need=%v num=%d hash=%x",
					h2Need, h2Num, h2Hash)
			}
			// P3-2(b): Also inject an unbound same-height row (#5 without block hash)
			// on StageSyncFinish to verify reconcileHandoffForEpoch upgrades it to hash-bound!
			if err := rawdb.WriteStageProgress(baseDB2g4, rawdb.StageSyncFinish, 5); err != nil {
				t.Fatalf("P3-2(b) R3-04b(2g-4): write unbound StageSyncFinish #5: %v", err)
			}

			// Retry drain on H2 with fault cleared -> converges all 4 stages & clears target!
			ss2g4.drainBufferedBlocks()
			ss2g4.stageDiskMu.Lock()
			finalNeed := ss2g4.handoffReconcileNeeded
			finalNum := ss2g4.handoffCommittedNum
			_, own5g4 := ss2g4.stagedDiskOwner[5]
			ss2g4.stageDiskMu.Unlock()
			if finalNeed || finalNum != 0 || own5g4 || ss2g4.pendingAsyncDeletesCount() != 0 {
				t.Fatalf("P3-2 R3-04b(2g-4): post-retry residual handoff/owner/pending: need=%v num=%d own5=%v pending=%d",
					finalNeed, finalNum, own5g4, ss2g4.pendingAsyncDeletesCount())
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2g4, st)
				if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk2g4Five.Hash() {
					t.Fatalf("P3-2 R3-04b(2g-4): sync stage %s = (%+v, ok=%v, err=%v), want hash-bound #5", st, row, okSt, errSt)
				}
			}
		}

		// (5) P3-1: Last-peer deleteAllSyncBodiesForGen AND inactive failover interval
		// MUST retain diagnostic targets for H2 startup + started-worker triggerDrain!
		{
			baseDB2g5 := ethrawdb.NewMemoryDatabase()
			fdb2g5 := newFailingBatchDeleteDB(baseDB2g5)
			sdb2g5 := state.NewDatabase(fdb2g5)
			if _, _, err := core.SetupGenesisBlock(fdb2g5, genesis); err != nil {
				t.Fatalf("P3-1(2g-5): setup genesis: %v", err)
			}
			bc2g5, err := core.NewBlockChain(fdb2g5, sdb2g5, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P3-1(2g-5): new blockchain: %v", err)
			}
			defer func() { _ = bc2g5.Close() }()
			parent2g5 := bc2g5.CurrentBlock().Hash()
			var blk2g5Four *types.Block
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2g5)
				if err := bc2g5.InsertBlock(blk); err != nil {
					t.Fatalf("P3-1(2g-5): insert #%d: %v", n, err)
				}
				blk2g5Four = blk
				parent2g5 = blk.Hash()
			}
			if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB2g5, blk2g5Four.Number(), blk2g5Four.Hash()); err != nil {
				t.Fatalf("P3-1(2g-5): write canonical #4: %v", err)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g5, rawdb.StageTxLookup, blk2g5Four.Number(), blk2g5Four.Hash()); err != nil {
				t.Fatalf("P3-1(2g-5): write tx lookup #4: %v", err)
			}
			if err := rawdb.WriteStageProgress(baseDB2g5, rawdb.StageSyncInventory, blk2g5Four.Number()+100); err != nil {
				t.Fatalf("P3-1(2g-5): write sync inventory: %v", err)
			}
			blk2g5Five := stubBlock(5, parent2g5)
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2g5, blk2g5Five, rawOf(t, blk2g5Five)); res.StageError != nil {
				t.Fatalf("P3-1(2g-5): stage #5: %v", res.StageError)
			}
			h2g5 := NewTronHandler(bc2g5, txpool.New(), nil)
			defer h2g5.Stop()
			ss2g5 := NewSyncService(bc2g5, h2g5)
			h2g5.SetSyncService(ss2g5)
			defer ss2g5.Stop()
			p5Old, close5Old := testPeer(t, "r304b-p31-old:18888")
			defer close5Old()
			p5H1, close5H1 := testPeer(t, "r304b-p31-h1:18888")
			defer close5H1()
			p5H2, close5H2 := testPeer(t, "r304b-p31-h2:18888")
			defer close5H2()

			allowSend5 := func(_ *p2p.Peer, _ byte, _ []byte) bool { return true }
			prevHook5 := testPeerTrySendHook.Swap(&allowSend5)
			defer testPeerTrySendHook.Store(prevHook5)

			ss2g5.mu.Lock()
			if !ss2g5.initSessionLocked(time.Now()) {
				ss2g5.mu.Unlock()
				t.Fatal("P3-1(2g-5): init G failed")
			}
			ss2g5.addPeerStateLocked(p5Old)
			ss2g5.mu.Unlock()

			atImp5 := make(chan struct{})
			relImp5 := make(chan struct{})
			var imp5Once sync.Once
			imp5Hook := func() {
				imp5Once.Do(func() {
					close(atImp5)
					<-relImp5
				})
			}
			ss2g5.testBeforeImportBatch.Store(&imp5Hook)
			drain5Done := make(chan struct{})
			var drain5Started atomic.Bool
			defer func() {
				fdb2g5.failPutFilter.Store(nil)
				select {
				case <-relImp5:
				default:
					close(relImp5)
				}
				if drain5Started.Load() {
					<-drain5Done
				}
				ss2g5.testBeforeImportBatch.Store(nil)
			}()
			drain5Started.Store(true)
			go func() {
				defer close(drain5Done)
				ss2g5.drainBufferedBlocks()
			}()
			select {
			case <-atImp5:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-1(2g-5): timed out waiting for testBeforeImportBatch")
			}
			ss2g5.testBeforeImportBatch.Store(nil)

			// Start H1 with deferClearPreserve=true, then dispatch initial SYNC_BLOCK_CHAIN
			// so deferred preservation CLEARS (preserveStagedOnStop==false)!
			ss2g5.PeerDisconnected(p5Old)
			ss2g5.mu.Lock()
			okH1 := ss2g5.initSessionLockedWithOptions(time.Now(), true)
			if okH1 {
				if psH1, _ := ss2g5.addPeerStateLocked(p5H1); psH1 != nil {
					psH1.chainRequested = true
				}
			}
			ss2g5.mu.Unlock()
			if !okH1 {
				t.Fatal("P3-1(2g-5): init H1 failed")
			}
			ss2g5.sendSyncBlockChain(p5H1)
			if ss2g5.preserveStagedOnStop.Load() {
				t.Fatal("P3-1(2g-5): expected initial dispatch to clear preserveStagedOnStop")
			}

			// Fail diagnostic stage writes on pass 1 so H1 retains target #5.
			syncStageKeys5 := make([][]byte, 0, 4)
			for _, st := range syncdl.SyncPipelineProgressStages() {
				syncStageKeys5 = append(syncStageKeys5, stageProgressKeyForTest(st))
			}
			failDiag5 := func(key []byte) bool {
				for _, k := range syncStageKeys5 {
					if bytes.Equal(key, k) {
						return true
					}
				}
				return false
			}
			fdb2g5.failPutFilter.Store(&failDiag5)
			close(relImp5)
			select {
			case <-drain5Done:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-1(2g-5): timed out waiting for pass 1")
			}
			fdb2g5.failPutFilter.Store(nil)

			// Disconnect H1's last peer while NOT draining and NOT preserving ->
			// doReset() runs deleteAllSyncBodiesForGen (advancing epoch) yet MUST keep #5 target!
			ss2g5.stageDiskMu.Lock()
			epPreReset := ss2g5.pendingAsyncDeleteEpoch
			ss2g5.stageDiskMu.Unlock()
			ss2g5.PeerDisconnected(p5H1)
			ss2g5.stageDiskMu.Lock()
			epPostReset := ss2g5.pendingAsyncDeleteEpoch
			keptNeed5 := ss2g5.handoffReconcileNeeded
			keptNum5 := ss2g5.handoffCommittedNum
			keptHash5 := ss2g5.handoffCommittedHash
			ss2g5.stageDiskMu.Unlock()
			if epPostReset == epPreReset {
				t.Fatalf("P3-1(2g-5): expected deleteAllSyncBodiesForGen to advance epoch on unpreserved last-peer reset (remained %d)", epPostReset)
			}
			if keptNeed5 || keptNum5 != 5 || keptHash5 != blk2g5Five.Hash() {
				t.Fatalf("P3-1(2g-5): deleteAllSyncBodiesForGen erased diagnostic target! need=%v num=%d hash=%x",
					keptNeed5, keptNum5, keptHash5)
			}

			// Start real background drainWorkerLoop, register p5H2 as handshaked peer
			// ahead of local head, and start H2 via StartSyncWithReason ->
			// StartSyncWithReason MUST wake triggerDrain() automatically and converge to #5!
			h2g5.mu.Lock()
			h2g5.peers[p5H2.ID()] = &peerState{peer: p5H2, connState: peerStateHandshaked, headNum: 20}
			h2g5.mu.Unlock()
			ss2g5.Start()
			ss2g5.StartSyncWithReason(p5H2, "r15-p31")
			deadline5 := time.Now().Add(3 * time.Second)
			for {
				allAt5 := true
				for _, st := range syncdl.SyncPipelineProgressStages() {
					row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2g5, st)
					if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk2g5Five.Hash() {
						allAt5 = false
						break
					}
				}
				if allAt5 {
					break
				}
				if time.Now().After(deadline5) {
					t.Fatal("P3-1(2g-5): started H2 worker did not automatically converge all 4 sync stages to #5 after StartSyncWithReason")
				}
				time.Sleep(10 * time.Millisecond)
			}

			// (b) Inactive-session release interval: H disconnects DURING G's off-lock
			// classification (ss.syncing==false); G still retains #6 target for H3!
			// P3-8: remove p5H2 from h2g5.peers so a >400ms delay cannot auto-failover to p5H2.
			ss2g5.Stop()
			h2g5.mu.Lock()
			delete(h2g5.peers, p5H2.ID())
			h2g5.mu.Unlock()
			blk2g5Six := stubBlock(6, blk2g5Five.Hash())
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2g5, blk2g5Six, rawOf(t, blk2g5Six)); res.StageError != nil {
				t.Fatalf("P3-1(2g-5b): stage #6: %v", res.StageError)
			}
			ss2g5b := NewSyncService(bc2g5, h2g5)
			h2g5.SetSyncService(ss2g5b)
			defer ss2g5b.Stop()
			p5bOld, close5bOld := testPeer(t, "r304b-p31b-old:18888")
			defer close5bOld()
			p5bH1, close5bH1 := testPeer(t, "r304b-p31b-h1:18888")
			defer close5bH1()
			p5bH2, close5bH2 := testPeer(t, "r304b-p31b-h2:18888")
			defer close5bH2()
			ss2g5b.mu.Lock()
			if !ss2g5b.initSessionLocked(time.Now()) {
				ss2g5b.mu.Unlock()
				t.Fatal("P3-1(2g-5b): init G failed")
			}
			ss2g5b.addPeerStateLocked(p5bOld)
			ss2g5b.mu.Unlock()

			atImp5b := make(chan struct{})
			relImp5b := make(chan struct{})
			var imp5bOnce sync.Once
			imp5bHook := func() {
				imp5bOnce.Do(func() {
					close(atImp5b)
					<-relImp5b
				})
			}
			ss2g5b.testBeforeImportBatch.Store(&imp5bHook)
			var disconnectedOffLock atomic.Bool
			offLock5b := func() {
				if disconnectedOffLock.CompareAndSwap(false, true) {
					ss2g5b.PeerDisconnected(p5bH1)
				}
			}
			ss2g5b.testDuringSupersededReleaseOffLock.Store(&offLock5b)
			drain5bDone := make(chan struct{})
			var drain5bStarted atomic.Bool
			defer func() {
				select {
				case <-relImp5b:
				default:
					close(relImp5b)
				}
				if drain5bStarted.Load() {
					<-drain5bDone
				}
				ss2g5b.testBeforeImportBatch.Store(nil)
				ss2g5b.testDuringSupersededReleaseOffLock.Store(nil)
			}()
			drain5bStarted.Store(true)
			go func() {
				defer close(drain5bDone)
				ss2g5b.drainBufferedBlocks()
			}()
			select {
			case <-atImp5b:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-1(2g-5b): timed out waiting for testBeforeImportBatch")
			}
			ss2g5b.testBeforeImportBatch.Store(nil)
			ss2g5b.PeerDisconnected(p5bOld)
			ss2g5b.mu.Lock()
			ok5bH1 := ss2g5b.initSessionLockedWithOptions(time.Now(), true)
			if ok5bH1 {
				if ps, _ := ss2g5b.addPeerStateLocked(p5bH1); ps != nil {
					ps.chainRequested = true
				}
			}
			ss2g5b.mu.Unlock()
			if !ok5bH1 {
				t.Fatal("P3-1(2g-5b): init H1 failed")
			}
			close(relImp5b)
			select {
			case <-drain5bDone:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-1(2g-5b): timed out waiting for inactive release")
			}
			ss2g5b.testDuringSupersededReleaseOffLock.Store(nil)
			if !disconnectedOffLock.Load() || ss2g5b.IsSyncing() {
				t.Fatalf("P3-1(2g-5b): expected inactive disconnect during off-lock release: disc=%v syncing=%v",
					disconnectedOffLock.Load(), ss2g5b.IsSyncing())
			}
			ss2g5b.stageDiskMu.Lock()
			inactNum := ss2g5b.handoffCommittedNum
			inactHash := ss2g5b.handoffCommittedHash
			ss2g5b.stageDiskMu.Unlock()
			if inactNum != 6 || inactHash != blk2g5Six.Hash() {
				t.Fatalf("P3-1(2g-5b): inactive release dropped #6 target: num=%d hash=%x", inactNum, inactHash)
			}
			h2g5.mu.Lock()
			h2g5.peers[p5bH2.ID()] = &peerState{peer: p5bH2, connState: peerStateHandshaked, headNum: 20}
			h2g5.mu.Unlock()
			ss2g5b.Start()
			ss2g5b.StartSyncWithReason(p5bH2, "r15-p31b")
			deadline5b := time.Now().Add(3 * time.Second)
			for {
				allAt6 := true
				for _, st := range syncdl.SyncPipelineProgressStages() {
					row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2g5, st)
					if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 6 || row.BlockHash != blk2g5Six.Hash() {
						allAt6 = false
						break
					}
				}
				if allAt6 {
					break
				}
				if time.Now().After(deadline5b) {
					t.Fatal("P3-1(2g-5b): H2 did not automatically converge all 4 sync stages to #6 after inactive release")
				}
				time.Sleep(10 * time.Millisecond)
			}
		}

		// (6) P3-3: Inconclusive canonical-stage evidence retains target (bounded
		// retry before retiring persistent corruption), and ahead sync rows are
		// verified for hash-binding & canonical match without regressing valid rows!
		{
			baseDB2g6 := ethrawdb.NewMemoryDatabase()
			sdb2g6 := state.NewDatabase(baseDB2g6)
			if _, _, err := core.SetupGenesisBlock(baseDB2g6, genesis); err != nil {
				t.Fatalf("P3-3(2g-6): setup genesis: %v", err)
			}
			bc2g6, err := core.NewBlockChain(baseDB2g6, sdb2g6, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P3-3(2g-6): new blockchain: %v", err)
			}
			defer func() { _ = bc2g6.Close() }()
			parent2g6 := bc2g6.CurrentBlock().Hash()
			var blk6Four, blk6Five, blk6Six *types.Block
			for n := int64(1); n <= 6; n++ {
				blk := stubBlock(n, parent2g6)
				if err := bc2g6.InsertBlock(blk); err != nil {
					t.Fatalf("P3-3(2g-6): insert #%d: %v", n, err)
				}
				parent2g6 = blk.Hash()
				switch n {
				case 4:
					blk6Four = blk
				case 5:
					blk6Five = blk
				case 6:
					blk6Six = blk
				}
			}
			if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB2g6, blk6Six.Number(), blk6Six.Hash()); err != nil {
				t.Fatalf("P3-3(2g-6): write canonical #6: %v", err)
			}
			// Close and reopen bc2g6 so unsolidified blockBuffer flushes to baseDB2g6
			// and BufferedDB() reads StageFinish directly from baseDB2g6!
			if err := bc2g6.Close(); err != nil {
				t.Fatalf("P3-3(2g-6): close initial chain: %v", err)
			}
			bc2g6, err = core.NewBlockChain(baseDB2g6, state.NewDatabase(baseDB2g6), params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P3-3(2g-6): reopen blockchain: %v", err)
			}
			defer func() { _ = bc2g6.Close() }()
			for _, st := range syncdl.SyncPipelineProgressStages() {
				if err := rawdb.WriteStageProgressWithHash(baseDB2g6, st, blk6Four.Number(), blk6Four.Hash()); err != nil {
					t.Fatalf("P3-3(2g-6): seed sync %s #4: %v", st, err)
				}
			}
			ss2g6 := NewSyncService(bc2g6, nil)
			defer ss2g6.Stop()

			// (a) Transient inconclusive canonical stage (StageFinish rewound to #4
			// while BlockIDByNumber(5) matches blk6Five): retains target & yields!
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageFinish, blk6Four.Number(), blk6Four.Hash()); err != nil {
				t.Fatalf("P3-3(2g-6a): rewind StageFinish #4: %v", err)
			}
			ss2g6.stageDiskMu.Lock()
			ss2g6.handoffReconcileNeeded = true
			ss2g6.handoffCommittedNum = 5
			ss2g6.handoffCommittedHash = blk6Five.Hash()
			ss2g6.handoffInconclusiveRetries = 0
			ep6 := ss2g6.pendingAsyncDeleteEpoch
			ss2g6.stageDiskMu.Unlock()

			paused6, retry6 := ss2g6.reconcileHandoffForEpoch(ep6, true)
			ss2g6.stageDiskMu.Lock()
			need6a := ss2g6.handoffReconcileNeeded
			num6a := ss2g6.handoffCommittedNum
			ss2g6.stageDiskMu.Unlock()
			if paused6 || !retry6 || !need6a || num6a != 5 {
				t.Fatalf("P3-3(2g-6a): inconclusive canonical stage prematurely retired target: paused=%v retry=%v need=%v num=%d",
					paused6, retry6, need6a, num6a)
			}
			// Restore StageFinish -> #6 -> retry succeeds and repairs ahead unbound/wrong-hash rows!
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageFinish, blk6Six.Number(), blk6Six.Hash()); err != nil {
				t.Fatalf("P3-3(2g-6c): restore StageFinish #6: %v", err)
			}
			// Seed ahead sync rows:
			// - StageSyncImport: unbound #6 -> repaired/promoted to hash-bound #6 to
			//   preserve valid downstream StageSyncCommitment #6 in an ordered pipeline!
			// - StageSyncExecution: wrong-hash #6 -> repaired/promoted to hash-bound #6!
			// - StageSyncCommitment: valid hash-bound #6 -> preserved at #6!
			// - StageSyncFinish: #4 -> advanced to proven target #5!
			// Resulting ordered pipeline MUST be [#6, #6, #6, #5] with 0 order issues
			// and all 4 stages kept by startup RepairSyncPipelineProgressWithResult!
			if err := rawdb.WriteStageProgress(baseDB2g6, rawdb.StageSyncImport, 6); err != nil {
				t.Fatalf("P3-3(2g-6c): seed unbound Import #6: %v", err)
			}
			wrongHash6 := tcommon.BytesToHash([]byte("wrong-ahead-hash-6"))
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageSyncExecution, 6, wrongHash6); err != nil {
				t.Fatalf("P3-3(2g-6c): seed wrong-hash Exec #6: %v", err)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageSyncCommitment, 6, blk6Six.Hash()); err != nil {
				t.Fatalf("P3-3(2g-6c): seed valid Commitment #6: %v", err)
			}
			paused6c, retry6c := ss2g6.reconcileHandoffForEpoch(ep6, true)
			if paused6c || retry6c {
				t.Fatalf("P3-3(2g-6c): expected clean convergence, got paused=%v retry=%v", paused6c, retry6c)
			}
			for _, st := range []rawdb.StageID{rawdb.StageSyncImport, rawdb.StageSyncExecution, rawdb.StageSyncCommitment} {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2g6, st)
				if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 6 || row.BlockHash != blk6Six.Hash() {
					t.Fatalf("P3-2(2g-6c): stage %s = (%+v, ok=%v, err=%v), want hash-bound #6", st, row, okSt, errSt)
				}
			}
			rowFin, okFin, errFin := rawdb.ReadStageProgressRow(baseDB2g6, rawdb.StageSyncFinish)
			if errFin != nil || !okFin || !rowFin.HasBlockHash || rowFin.BlockNum != 5 || rowFin.BlockHash != blk6Five.Hash() {
				t.Fatalf("P3-2(2g-6c): stage SyncFinish = (%+v, ok=%v, err=%v), want hash-bound #5", rowFin, okFin, errFin)
			}
			order6c := syncdl.CheckSyncPipelineProgressOrderFromDB(baseDB2g6, syncdl.SyncPipelineProgressOrderOptions{})
			if len(order6c.Issues) != 0 || len(order6c.ReadErrors) != 0 {
				t.Fatalf("P3-2(2g-6c): reconciled pipeline violated order invariant: issues=%+v errs=%+v", order6c.Issues, order6c.ReadErrors)
			}
			repair6c := syncdl.RepairSyncPipelineProgressWithResult(baseDB2g6, bc2g6.CurrentBlock().Number(), func(num uint64) (tcommon.Hash, bool) {
				id, ok := bc2g6.BlockIDByNumber(num)
				return id.Hash, ok
			})
			if !repair6c.Complete || repair6c.Kept != 4 || repair6c.Deleted != 0 {
				t.Fatalf("P3-2(2g-6c): startup repair rejected reconciled pipeline: %+v", repair6c)
			}

			// (d) P3-1 + P3-2:
			// (1) Hash-bound above-head StageSyncFinish #7 at head #6 MUST NOT be
			//     silently acknowledged; it must be repaired to proven target #5!
			// (2) Valid downstream StageSyncCommitment #6 WITHOUT upstream canonical
			//     StageBodies #6 (StageBodies=#5) MUST be capped to #5 to preserve
			//     pipeline order!
			blk6Seven := stubBlock(7, blk6Six.Hash())
			for _, st := range []rawdb.StageID{rawdb.StageSyncImport, rawdb.StageSyncExecution, rawdb.StageSyncCommitment} {
				if err := rawdb.WriteStageProgressWithHash(baseDB2g6, st, blk6Four.Number(), blk6Four.Hash()); err != nil {
					t.Fatalf("P3-1(2g-6d): seed %s #4: %v", st, err)
				}
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageSyncFinish, blk6Seven.Number(), blk6Seven.Hash()); err != nil {
				t.Fatalf("P3-1(2g-6d): seed above-head SyncFinish #7: %v", err)
			}
			ss2g6.stageDiskMu.Lock()
			ss2g6.handoffReconcileNeeded = true
			ss2g6.handoffCommittedNum = 5
			ss2g6.handoffCommittedHash = blk6Five.Hash()
			ss2g6.handoffInconclusiveRetries = 0
			ss2g6.stageDiskMu.Unlock()
			if paused6d, retry6d := ss2g6.reconcileHandoffForEpoch(ep6, true); paused6d || retry6d {
				t.Fatalf("P3-1(2g-6d): unexpected paused=%v retry=%v", paused6d, retry6d)
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2g6, st)
				if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk6Five.Hash() {
					t.Fatalf("P3-1(2g-6d): above-head SyncFinish not repaired: stage %s = (%+v, ok=%v, err=%v), want #5", st, row, okSt, errSt)
				}
			}
			// Now test unsupported downstream Commitment #6 when canonical StageBodies is only #5!
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageBodies, blk6Five.Number(), blk6Five.Hash()); err != nil {
				t.Fatalf("P3-2(2g-6d): rewind canonical StageBodies #5: %v", err)
			}
			for _, st := range []rawdb.StageID{rawdb.StageSyncImport, rawdb.StageSyncExecution, rawdb.StageSyncFinish} {
				if err := rawdb.WriteStageProgressWithHash(baseDB2g6, st, blk6Four.Number(), blk6Four.Hash()); err != nil {
					t.Fatalf("P3-2(2g-6d): seed %s #4: %v", st, err)
				}
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageSyncCommitment, blk6Six.Number(), blk6Six.Hash()); err != nil {
				t.Fatalf("P3-2(2g-6d): seed unsupported Commitment #6: %v", err)
			}
			ss2g6.stageDiskMu.Lock()
			ss2g6.handoffReconcileNeeded = true
			ss2g6.handoffCommittedNum = 5
			ss2g6.handoffCommittedHash = blk6Five.Hash()
			ss2g6.handoffInconclusiveRetries = 0
			ss2g6.stageDiskMu.Unlock()
			if paused6d2, retry6d2 := ss2g6.reconcileHandoffForEpoch(ep6, true); paused6d2 || retry6d2 {
				t.Fatalf("P3-2(2g-6d2): unexpected paused=%v retry=%v", paused6d2, retry6d2)
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2g6, st)
				if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk6Five.Hash() {
					t.Fatalf("P3-2(2g-6d2): unsupported Commitment #6 not capped to #5: stage %s = (%+v, ok=%v, err=%v)", st, row, okSt, errSt)
				}
			}
			if order6d2 := syncdl.CheckSyncPipelineProgressOrderFromDB(baseDB2g6, syncdl.SyncPipelineProgressOrderOptions{}); len(order6d2.Issues) != 0 {
				t.Fatalf("P3-2(2g-6d2): pipeline order issues: %+v", order6d2.Issues)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageBodies, blk6Six.Number(), blk6Six.Hash()); err != nil {
				t.Fatalf("P3-2(2g-6d2): restore StageBodies #6: %v", err)
			}

			// (b) P3-9: Persistent inconclusive canonical stage retires cleanly after
			// bounded retries! Run BEFORE (2g-6e) imports #7 so BufferedDB() reads #4
			// directly (explicitly verified below) instead of being shadowed by #7!
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageFinish, blk6Four.Number(), blk6Four.Hash()); err != nil {
				t.Fatalf("P3-9(2g-6b): rewind StageFinish #4: %v", err)
			}
			if bufFin, okBufFin, errBufFin := rawdb.ReadStageProgressRow(bc2g6.BufferedDB(), rawdb.StageFinish); errBufFin != nil || !okBufFin || bufFin.BlockNum != 4 {
				t.Fatalf("P3-9(2g-6b): expected BufferedDB StageFinish=#4 before retries, got (%+v, ok=%v, err=%v)", bufFin, okBufFin, errBufFin)
			}
			ss2g6.stageDiskMu.Lock()
			ss2g6.handoffReconcileNeeded = true
			ss2g6.handoffCommittedNum = 5
			ss2g6.handoffCommittedHash = blk6Five.Hash()
			ss2g6.handoffInconclusiveRetries = 0
			ss2g6.handoffBlockRetries = 0
			ss2g6.stageDiskMu.Unlock()
			for pass := 1; pass < maxHandoffInconclusiveRetries; pass++ {
				paused6b, retry6b := ss2g6.reconcileHandoffForEpoch(ep6, true)
				ss2g6.stageDiskMu.Lock()
				retCnt6b := ss2g6.handoffInconclusiveRetries
				tgt6b := ss2g6.handoffCommittedNum
				need6b := ss2g6.handoffReconcileNeeded
				ss2g6.stageDiskMu.Unlock()
				if paused6b || !retry6b || retCnt6b != pass || tgt6b != 5 || !need6b {
					t.Fatalf("P3-9(2g-6b): pass %d expected bounded retention (paused=%v retry=%v retries=%d tgt=%d need=%v)",
						pass, paused6b, retry6b, retCnt6b, tgt6b, need6b)
				}
			}
			paused6bLast, retry6bLast := ss2g6.reconcileHandoffForEpoch(ep6, true)
			ss2g6.stageDiskMu.Lock()
			stillNeed := ss2g6.handoffReconcileNeeded
			stillNum := ss2g6.handoffCommittedNum
			ss2g6.stageDiskMu.Unlock()
			if paused6bLast || retry6bLast || stillNeed || stillNum != 0 {
				t.Fatalf("P3-9(2g-6b): persistent inconclusive target did not retire on pass %d: paused=%v retry=%v need=%v num=%d",
					maxHandoffInconclusiveRetries, paused6bLast, retry6bLast, stillNeed, stillNum)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageFinish, blk6Six.Number(), blk6Six.Hash()); err != nil {
				t.Fatalf("P3-9(2g-6b): restore StageFinish #6: %v", err)
			}

			// (e) P2-3: Persistent above-head canonical StageFinish #7 at head #6 MUST
			// route through bounded inconclusive retries (NOT transientCanonicalErr),
			// retire cleanly on pass 3, and ADMIT the next import batch #7!
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2g6, blk6Seven, rawOf(t, blk6Seven)); res.StageError != nil {
				t.Fatalf("P2-3(2g-6e): stage #7: %v", res.StageError)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2g6, rawdb.StageFinish, blk6Seven.Number(), blk6Seven.Hash()); err != nil {
				t.Fatalf("P2-3(2g-6e): seed above-head canonical StageFinish #7: %v", err)
			}
			p2g6e, close2g6e := testPeer(t, "r304b-p23-above-head:18888")
			defer close2g6e()
			ss2g6.mu.Lock()
			okInit6e := ss2g6.initSessionLocked(time.Now())
			if okInit6e {
				ss2g6.addPeerStateLocked(p2g6e)
			}
			_, hasBuf7 := ss2g6.blockBuffer[7]
			ss2g6.mu.Unlock()
			if !okInit6e || !hasBuf7 {
				t.Fatalf("P2-3(2g-6e): init failed or #7 not buffered: ok=%v hasBuf7=%v", okInit6e, hasBuf7)
			}
			ss2g6.stageDiskMu.Lock()
			ss2g6.handoffReconcileNeeded = true
			ss2g6.handoffCommittedNum = 5
			ss2g6.handoffCommittedHash = blk6Five.Hash()
			ss2g6.handoffInconclusiveRetries = 0
			ss2g6.handoffBlockRetries = 0
			ss2g6.stageDiskMu.Unlock()
			for pass := 1; pass < maxHandoffInconclusiveRetries; pass++ {
				ss2g6.drainBufferedBlocksOnce()
				ss2g6.stageDiskMu.Lock()
				retCnt := ss2g6.handoffInconclusiveRetries
				stillTgt := ss2g6.handoffCommittedNum
				ss2g6.stageDiskMu.Unlock()
				if retCnt != pass || stillTgt != 5 || bc2g6.CurrentBlock().Number() != 6 {
					t.Fatalf("P2-3(2g-6e): pass %d expected bounded retry (retries=%d target=%d head=%d)",
						pass, retCnt, stillTgt, bc2g6.CurrentBlock().Number())
				}
			}
			// Final pass hits maxHandoffInconclusiveRetries -> retires target AND
			// immediately admits & imports #7!
			ss2g6.drainBufferedBlocksOnce()
			ss2g6.stageDiskMu.Lock()
			need6e := ss2g6.handoffReconcileNeeded
			tgt6e := ss2g6.handoffCommittedNum
			ss2g6.stageDiskMu.Unlock()
			if need6e || tgt6e != 0 || bc2g6.CurrentBlock().Number() != 7 {
				t.Fatalf("P2-3(2g-6e): persistent above-head StageFinish stalled import #7! need=%v target=%d head=%d",
					need6e, tgt6e, bc2g6.CurrentBlock().Number())
			}

			// (f) P2-1 R16: Persistent historical BlockIDByNumber(5) failure MUST
			// NOT block import batch selection forever! After maxHandoffInconclusiveRetries
			// drain passes, drainBufferedBlocksOnce yields to batch selection and
			// imports ready #7 & #8 while PRESERVING durable #5, pendingAsyncDeletes[5],
			// unresolvedHandoffDeletes[5], and handoffUnresolvedDiag[5]; once #5
			// lookup recovers, the next drain deletes #5 and finishes reconciliation!
			{
				baseDB6f := ethrawdb.NewMemoryDatabase()
				fdb6f := newFailingBatchDeleteDB(baseDB6f)
				sdb6f := state.NewDatabase(fdb6f)
				if _, _, err := core.SetupGenesisBlock(fdb6f, genesis); err != nil {
					t.Fatalf("P2-1(2g-6f): setup genesis: %v", err)
				}
				bc6f, err := core.NewBlockChain(fdb6f, sdb6f, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P2-1(2g-6f): new blockchain: %v", err)
				}
				defer func() { _ = bc6f.Close() }()
				parent6f := bc6f.CurrentBlock().Hash()
				var blk6f4, blk6f5, blk6f6 *types.Block
				for n := int64(1); n <= 6; n++ {
					blk := stubBlock(n, parent6f)
					if err := bc6f.InsertBlock(blk); err != nil {
						t.Fatalf("P2-1(2g-6f): insert #%d: %v", n, err)
					}
					switch n {
					case 4:
						blk6f4 = blk
					case 5:
						blk6f5 = blk
					case 6:
						blk6f6 = blk
					}
					parent6f = blk.Hash()
				}
				if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB6f, blk6f6.Number(), blk6f6.Hash()); err != nil {
					t.Fatalf("P2-1(2g-6f): write canonical #6: %v", err)
				}
				for _, st := range syncdl.SyncPipelineProgressStages() {
					if err := rawdb.WriteStageProgressWithHash(baseDB6f, st, blk6f4.Number(), blk6f4.Hash()); err != nil {
						t.Fatalf("P2-1(2g-6f): seed sync %s #4: %v", st, err)
					}
				}
				blk6f7 := stubBlock(7, blk6f6.Hash())
				blk6f8 := stubBlock(8, blk6f7.Hash())
				for _, blk := range []*types.Block{blk6f7, blk6f8} {
					if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB6f, blk, rawOf(t, blk)); res.StageError != nil {
						t.Fatalf("P2-1(2g-6f): stage #%d: %v", blk.Number(), res.StageError)
					}
				}
				ss6f := NewSyncService(bc6f, nil)
				defer ss6f.Stop()
				p6f, close6f := testPeer(t, "r16-p21-persistent:18888")
				defer close6f()
				ss6f.mu.Lock()
				if !ss6f.initSessionLocked(time.Now()) {
					ss6f.mu.Unlock()
					t.Fatal("P2-1(2g-6f): init failed")
				}
				ss6f.addPeerStateLocked(p6f)
				ss6f.mu.Unlock()
				// Restage #5 and install unresolved superseded-import protection + diag identity.
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB6f, blk6f5, rawOf(t, blk6f5)); res.StageError != nil {
					t.Fatalf("P2-1(2g-6f): stage #5: %v", res.StageError)
				}
				del6f5 := rawdb.SyncStagedBlockDelete{Number: 5, Hash: blk6f5.Hash()}
				ss6f.stageDiskMu.Lock()
				ss6f.tryEnqueuePendingAsyncDeleteLocked(del6f5)
				ss6f.markUnresolvedHandoffDeleteLocked(del6f5, true)
				ss6f.recordHandoffUnresolvedDiagLocked(5, blk6f5.Hash())
				ss6f.handoffReconcileNeeded = true
				ss6f.handoffBlockRetries = 0
				ss6f.stageDiskMu.Unlock()

				failHist6f5 := func(key []byte) bool {
					return !fdb6f.isStagedKey(key) && len(key) >= 8 && binary.BigEndian.Uint64(key[len(key)-8:]) == 5
				}
				fdb6f.failGetFilter.Store(&failHist6f5)
				defer fdb6f.failGetFilter.Store(nil)
				for pass := 1; pass < maxHandoffInconclusiveRetries; pass++ {
					ss6f.drainBufferedBlocksOnce()
					if bc6f.CurrentBlock().Number() != 6 {
						t.Fatalf("P2-1(2g-6f): pass %d should still block within retry budget, got head=%d", pass, bc6f.CurrentBlock().Number())
					}
				}
				// Pass 3 reaches blocking budget -> yields to batch selection and imports #7 & #8!
				ss6f.drainBufferedBlocksOnce()
				if bc6f.CurrentBlock().Number() < 7 {
					t.Fatalf("P2-1(2g-6f): persistent #5 lookup failure indefinitely blocked ready #7! head=%d", bc6f.CurrentBlock().Number())
				}
				// Extra pass imports #8 if needed and proves subsequent passes never re-stall.
				if bc6f.CurrentBlock().Number() < 8 {
					ss6f.drainBufferedBlocksOnce()
				}
				if bc6f.CurrentBlock().Number() != 8 {
					t.Fatalf("P2-1(2g-6f): expected head=8 after bounded yield, got %d", bc6f.CurrentBlock().Number())
				}
				// Force an explicit 4th drain pass while the persistent fault is STILL active
				// to prove subsequent passes never re-stall and still preserve all state.
				ss6f.drainBufferedBlocksOnce()
				if bc6f.CurrentBlock().Number() != 8 {
					t.Fatalf("P2-1(2g-6f): expected head=8 after forced 4th pass under fault, got %d", bc6f.CurrentBlock().Number())
				}
				// Durable #5 protection, direct pendingAsyncDeletes[5] membership, and
				// diagnostic identity MUST remain intact while fault persists!
				if _, ok5Disk, err5Disk := rawdb.ReadSyncStagedBlockMetadata(baseDB6f, 5); err5Disk != nil || !ok5Disk {
					t.Fatalf("P2-1(2g-6f): durable #5 was deleted while unresolved! ok=%v err=%v", ok5Disk, err5Disk)
				}
				ss6f.stageDiskMu.Lock()
				_, hasPending6f5 := ss6f.pendingAsyncDeletes[5][blk6f5.Hash()]
				diagHash6f, hasDiag6f := ss6f.handoffUnresolvedDiag[5]
				hasUnres6f := ss6f.hasUnresolvedHandoffDeleteLocked(5, blk6f5.Hash())
				need6f := ss6f.handoffReconcileNeeded
				ss6f.stageDiskMu.Unlock()
				if !hasPending6f5 || !hasDiag6f || diagHash6f != blk6f5.Hash() || !hasUnres6f || !need6f {
					t.Fatalf("P2-1(2g-6f): unresolved #5 protection/identity lost on yield: hasPending=%v hasDiag=%v hasUnres=%v need=%v",
						hasPending6f5, hasDiag6f, hasUnres6f, need6f)
				}
				// Clear persistent fault -> next drain cleans durable #5 and clears handoff obligation!
				fdb6f.failGetFilter.Store(nil)
				ss6f.drainBufferedBlocksOnce()
				if _, ok5After, err5After := rawdb.ReadSyncStagedBlockMetadata(baseDB6f, 5); err5After != nil || ok5After {
					t.Fatalf("P2-1(2g-6f): durable #5 remained after fault cleared: ok=%v err=%v", ok5After, err5After)
				}
				ss6f.stageDiskMu.Lock()
				remDiag6f := len(ss6f.handoffUnresolvedDiag)
				remNeed6f := ss6f.handoffReconcileNeeded
				ss6f.stageDiskMu.Unlock()
				if remDiag6f != 0 || remNeed6f || ss6f.pendingAsyncDeletesCount() != 0 {
					t.Fatalf("P2-1(2g-6f): post-recovery residual: diag=%d need=%v pending=%d",
						remDiag6f, remNeed6f, ss6f.pendingAsyncDeletesCount())
				}

				// Also verify bounded blocking across ALL 3 other historical lookup-failure
				// paths in reconcileHandoffForEpoch: (i) target lookup failure,
				// (ii) canonical-stage ahead lookup failure, and (iii) ahead sync-row
				// lookup failure. Close & reopen bc6f first so buffered canonical stages
				// and #5/#6 block headers are flushed to baseDB6f where fdb6f.failGetFilter
				// deterministically intercepts BlockIDByNumber(5/6) and BufferedDB() reads!
				ss6f.Stop()
				if err := bc6f.Close(); err != nil {
					t.Fatalf("P2-1(2g-6f/modes): close bc6f: %v", err)
				}
				bc6fModes, err := core.NewBlockChain(fdb6f, state.NewDatabase(fdb6f), params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P2-1(2g-6f/modes): reopen bc6f: %v", err)
				}
				defer func() { _ = bc6fModes.Close() }()
				ss6fModes := NewSyncService(bc6fModes, nil)
				defer ss6fModes.Stop()
				for _, mode := range []string{"target-lookup", "canon-stage-ahead", "sync-row-ahead"} {
					// Seed sync stages at #4 (plus StageSyncImport at #6 for sync-row-ahead)
					// and canonical stages at #6 (or #5 for sync-row-ahead).
					if mode == "sync-row-ahead" {
						if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB6f, blk6f5.Number(), blk6f5.Hash()); err != nil {
							t.Fatalf("P2-1(2g-6f/%s): canonical #5: %v", mode, err)
						}
					} else {
						if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB6f, blk6f6.Number(), blk6f6.Hash()); err != nil {
							t.Fatalf("P2-1(2g-6f/%s): canonical #6: %v", mode, err)
						}
					}
					for _, st := range syncdl.SyncPipelineProgressStages() {
						if err := rawdb.WriteStageProgressWithHash(baseDB6f, st, blk6f4.Number(), blk6f4.Hash()); err != nil {
							t.Fatalf("P2-1(2g-6f/%s): sync %s #4: %v", mode, st, err)
						}
					}
					if mode == "sync-row-ahead" {
						if err := rawdb.WriteStageProgressWithHash(baseDB6f, rawdb.StageSyncImport, blk6f6.Number(), blk6f6.Hash()); err != nil {
							t.Fatalf("P2-1(2g-6f/%s): sync import #6: %v", mode, err)
						}
					}
					ss6fModes.stageDiskMu.Lock()
					epMode := ss6fModes.pendingAsyncDeleteEpoch
					ss6fModes.handoffCommittedNum = 5
					ss6fModes.handoffCommittedHash = blk6f5.Hash()
					ss6fModes.handoffInconclusiveRetries = 0
					ss6fModes.handoffBlockRetries = 0
					ss6fModes.handoffReconcileNeeded = true
					ss6fModes.stageDiskMu.Unlock()
					failNum := uint64(6)
					if mode == "target-lookup" {
						failNum = 5
					}
					modeFilter := func(key []byte) bool {
						return !fdb6f.isStagedKey(key) && len(key) >= 8 && binary.BigEndian.Uint64(key[len(key)-8:]) == failNum
					}
					fdb6f.failGetFilter.Store(&modeFilter)
					for pass := 1; pass < maxHandoffInconclusiveRetries; pass++ {
						if p, blk := ss6fModes.reconcileHandoffForEpoch(epMode, true); p || !blk {
							fdb6f.failGetFilter.Store(nil)
							t.Fatalf("P2-1(2g-6f/%s): pass %d want (false, true), got (%v, %v)", mode, pass, p, blk)
						}
					}
					// Pass 3 reaches budget -> yields (blockDrain=false) while keeping target & flag!
					if p, blk := ss6fModes.reconcileHandoffForEpoch(epMode, true); p || blk {
						fdb6f.failGetFilter.Store(nil)
						t.Fatalf("P2-1(2g-6f/%s): pass %d should yield (false, false), got (%v, %v)", mode, maxHandoffInconclusiveRetries, p, blk)
					}
					ss6fModes.stageDiskMu.Lock()
					keptTgt := ss6fModes.handoffCommittedNum
					keptNeed := ss6fModes.handoffReconcileNeeded
					ss6fModes.stageDiskMu.Unlock()
					if keptTgt != 5 || !keptNeed {
						fdb6f.failGetFilter.Store(nil)
						t.Fatalf("P2-1(2g-6f/%s): target lost on yield: tgt=%d need=%v", mode, keptTgt, keptNeed)
					}
					// Clear fault -> next pass converges cleanly!
					fdb6f.failGetFilter.Store(nil)
					if p, blk := ss6fModes.reconcileHandoffForEpoch(epMode, true); p || blk {
						t.Fatalf("P2-1(2g-6f/%s): post-recovery reconcile failed: (%v, %v)", mode, p, blk)
					}
					ss6fModes.stageDiskMu.Lock()
					doneTgt := ss6fModes.handoffCommittedNum
					doneNeed := ss6fModes.handoffReconcileNeeded
					ss6fModes.stageDiskMu.Unlock()
					if doneTgt != 0 || doneNeed {
						t.Fatalf("P2-1(2g-6f/%s): did not retire after recovery: tgt=%d need=%v", mode, doneTgt, doneNeed)
					}
				}
			}

			// (g) P3-4 R16: Competing canonical branches (#6A -> #6B -> #7B) during
			// reconcileHandoffForEpoch MUST be detected via HeadStateSeq() and NEVER
			// publish mixed-branch rows [6A, 6B, 6B, 5]!
			{
				baseDB6g := ethrawdb.NewMemoryDatabase()
				sdb6g := state.NewDatabase(baseDB6g)
				if _, _, err := core.SetupGenesisBlock(baseDB6g, genesis); err != nil {
					t.Fatalf("P3-4(2g-6g): setup genesis: %v", err)
				}
				bc6g, err := core.NewBlockChain(baseDB6g, sdb6g, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P3-4(2g-6g): new blockchain: %v", err)
				}
				parent6g := bc6g.CurrentBlock().Hash()
				var blk6g5 *types.Block
				for n := int64(1); n <= 5; n++ {
					blk := stubBlock(n, parent6g)
					if err := bc6g.InsertBlock(blk); err != nil {
						t.Fatalf("P3-4(2g-6g): insert #%d: %v", n, err)
					}
					if n == 5 {
						blk6g5 = blk
					}
					parent6g = blk.Hash()
				}
				blk6A := stubBlock(6, blk6g5.Hash())
				// Branch B: distinct timestamp -> distinct hash, same parent #5, heavier tip #7B!
				blk6B := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:     6,
							Timestamp:  6*3000 + 1,
							ParentHash: blk6g5.Hash().Bytes(),
						},
						WitnessSignature: make([]byte, 65),
					},
				})
				blk7B := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:     7,
							Timestamp:  7*3000 + 1,
							ParentHash: blk6B.Hash().Bytes(),
						},
						WitnessSignature: make([]byte, 65),
					},
				})
				if blk6A.Hash() == blk6B.Hash() {
					t.Fatal("P3-4(2g-6g): branch A and branch B #6 hashes collided")
				}
				if err := bc6g.InsertBlock(blk6A); err != nil {
					t.Fatalf("P3-4(2g-6g): insert #6A: %v", err)
				}
				defer func() { _ = bc6g.Close() }()
				// Seed existing sync rows [6A, 5, 6B, 5] matching Codex's exact counterexample!
				if err := rawdb.WriteStageProgressWithHash(baseDB6g, rawdb.StageSyncImport, 6, blk6A.Hash()); err != nil {
					t.Fatalf("P3-4(2g-6g): seed SyncImport 6A: %v", err)
				}
				if err := rawdb.WriteStageProgressWithHash(baseDB6g, rawdb.StageSyncExecution, 5, blk6g5.Hash()); err != nil {
					t.Fatalf("P3-4(2g-6g): seed SyncExecution 5: %v", err)
				}
				if err := rawdb.WriteStageProgressWithHash(baseDB6g, rawdb.StageSyncCommitment, 6, blk6B.Hash()); err != nil {
					t.Fatalf("P3-4(2g-6g): seed SyncCommitment 6B: %v", err)
				}
				if err := rawdb.WriteStageProgressWithHash(baseDB6g, rawdb.StageSyncFinish, 5, blk6g5.Hash()); err != nil {
					t.Fatalf("P3-4(2g-6g): seed SyncFinish 5: %v", err)
				}
				ss6g := NewSyncService(bc6g, nil)
				defer ss6g.Stop()
				ss6g.stageDiskMu.Lock()
				ep6g := ss6g.pendingAsyncDeleteEpoch
				ss6g.handoffReconcileNeeded = true
				ss6g.handoffCommittedNum = 5
				ss6g.handoffCommittedHash = blk6g5.Hash()
				ss6g.stageDiskMu.Unlock()

				// Fork-switch from #6A to #6B -> #7B right after SyncImport(6A) is validated!
				var switchedMid atomic.Bool
				var switchErr error
				midSwitchHook := func(st rawdb.StageID) {
					if st == rawdb.StageSyncImport && switchedMid.CompareAndSwap(false, true) {
						if err := bc6g.InsertBlock(blk6B); err != nil {
							switchErr = err
							return
						}
						if err := bc6g.InsertBlock(blk7B); err != nil {
							switchErr = err
							return
						}
					}
				}
				ss6g.testMidHandoffRowValidate.Store(&midSwitchHook)
				paused6g1, retry6g1 := ss6g.reconcileHandoffForEpoch(ep6g, true)
				ss6g.testMidHandoffRowValidate.Store(nil)
				if switchErr != nil || !switchedMid.Load() || bc6g.CurrentBlock().Hash() != blk7B.Hash() {
					t.Fatalf("P3-4(2g-6g): fork switch to #7B did not occur mid-validation: err=%v switched=%v head=%x",
						switchErr, switchedMid.Load(), bc6g.CurrentBlock().Hash())
				}
				if paused6g1 || !retry6g1 {
					t.Fatalf("P3-4(2g-6g): reconciliation published across concurrent fork switch! paused=%v retry=%v", paused6g1, retry6g1)
				}
				// SyncExecution must NOT have been mutated to 6B alongside 6A!
				execRow1, okExec1, _ := rawdb.ReadStageProgressRow(baseDB6g, rawdb.StageSyncExecution)
				if !okExec1 || execRow1.BlockNum != 5 {
					t.Fatalf("P3-4(2g-6g): mixed-branch write occurred during fork switch! SyncExecution=%+v", execRow1)
				}

				// Pass 2 on stable branch B (#7B): converges cleanly to single-branch [6B, 6B, 6B, 5]!
				paused6g2, retry6g2 := ss6g.reconcileHandoffForEpoch(ep6g, true)
				if paused6g2 || retry6g2 {
					t.Fatalf("P3-4(2g-6g): stable pass 2 failed: paused=%v retry=%v", paused6g2, retry6g2)
				}
				for _, st := range []rawdb.StageID{rawdb.StageSyncImport, rawdb.StageSyncExecution, rawdb.StageSyncCommitment} {
					row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB6g, st)
					if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 6 || row.BlockHash != blk6B.Hash() {
						t.Fatalf("P3-4(2g-6g): stage %s = (%+v, ok=%v, err=%v), want single-branch #6B", st, row, okSt, errSt)
					}
				}
				rowFin6g, okFin6g, errFin6g := rawdb.ReadStageProgressRow(baseDB6g, rawdb.StageSyncFinish)
				if errFin6g != nil || !okFin6g || !rowFin6g.HasBlockHash || rowFin6g.BlockNum != 5 || rowFin6g.BlockHash != blk6g5.Hash() {
					t.Fatalf("P3-4(2g-6g): stage SyncFinish = (%+v, ok=%v, err=%v), want #5", rowFin6g, okFin6g, errFin6g)
				}
				if ord6g := syncdl.CheckSyncPipelineProgressOrderFromDB(baseDB6g, syncdl.SyncPipelineProgressOrderOptions{}); len(ord6g.Issues) != 0 {
					t.Fatalf("P3-4(2g-6g): pipeline order check failed: %+v", ord6g.Issues)
				}
				rep6g := syncdl.RepairSyncPipelineProgressWithResult(baseDB6g, bc6g.CurrentBlock().Number(), func(num uint64) (tcommon.Hash, bool) {
					id, ok := bc6g.BlockIDByNumber(num)
					return id.Hash, ok
				})
				if !rep6g.Complete || rep6g.Kept != 4 || rep6g.Deleted != 0 {
					t.Fatalf("P3-4(2g-6g): startup repair rejected reconciled branch-B pipeline: %+v", rep6g)
				}
			}

			// (h) P3-3 R18: Fork switch (#6A -> #6B -> #7B) overlapping
			// WriteStageProgressRows AFTER pre-write HeadStateSeq() check latches
			// handoffRepairSyncRowsNeeded; on the next stable pass, obsolete target
			// #6A retires AND stale published #6A sync rows are repaired back to #5!
			{
				baseDB6h := ethrawdb.NewMemoryDatabase()
				fdb6h := newFailingBatchDeleteDB(baseDB6h)
				sdb6h := state.NewDatabase(fdb6h)
				if _, _, err := core.SetupGenesisBlock(fdb6h, genesis); err != nil {
					t.Fatalf("P3-3(2g-6h): setup genesis: %v", err)
				}
				bc6h, err := core.NewBlockChain(fdb6h, sdb6h, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P3-3(2g-6h): new blockchain: %v", err)
				}
				defer func() { _ = bc6h.Close() }()
				parent6h := bc6h.CurrentBlock().Hash()
				var blk6h5 *types.Block
				for n := int64(1); n <= 5; n++ {
					blk := stubBlock(n, parent6h)
					if err := bc6h.InsertBlock(blk); err != nil {
						t.Fatalf("P3-3(2g-6h): insert #%d: %v", n, err)
					}
					if n == 5 {
						blk6h5 = blk
					}
					parent6h = blk.Hash()
				}
				blk6hA := stubBlock(6, blk6h5.Hash())
				blk6hB := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:     6,
							Timestamp:  6*3000 + 2,
							ParentHash: blk6h5.Hash().Bytes(),
						},
						WitnessSignature: make([]byte, 65),
					},
				})
				blk7hB := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:     7,
							Timestamp:  7*3000 + 2,
							ParentHash: blk6hB.Hash().Bytes(),
						},
						WitnessSignature: make([]byte, 65),
					},
				})
				if err := bc6h.InsertBlock(blk6hA); err != nil {
					t.Fatalf("P3-3(2g-6h): insert #6A: %v", err)
				}
				for _, st := range syncdl.SyncPipelineProgressStages() {
					if err := rawdb.WriteStageProgressWithHash(baseDB6h, st, 5, blk6h5.Hash()); err != nil {
						t.Fatalf("P3-3(2g-6h): seed %s #5: %v", st, err)
					}
				}
				ss6h := NewSyncService(bc6h, nil)
				defer ss6h.Stop()
				ss6h.stageDiskMu.Lock()
				ep6h := ss6h.pendingAsyncDeleteEpoch
				ss6h.handoffReconcileNeeded = true
				ss6h.handoffCommittedNum = 6
				ss6h.handoffCommittedHash = blk6hA.Hash()
				ss6h.stageDiskMu.Unlock()

				// Overlap WriteStageProgressRows (publishing #6A) with a real fork switch
				// #6A -> #6B -> #7B triggered inside failingBatchDeleteDB.onWriteHook!
				var overlapped6h atomic.Bool
				var overlapErr6h error
				overlapWriteHook := func() {
					if overlapped6h.CompareAndSwap(false, true) {
						if err := bc6h.InsertBlock(blk6hB); err != nil {
							overlapErr6h = err
							return
						}
						if err := bc6h.InsertBlock(blk7hB); err != nil {
							overlapErr6h = err
							return
						}
					}
				}
				fdb6h.onWriteHook.Store(&overlapWriteHook)
				p6h1, r6h1 := ss6h.reconcileHandoffForEpoch(ep6h, true)
				fdb6h.onWriteHook.Store(nil)
				if overlapErr6h != nil || !overlapped6h.Load() || bc6h.CurrentBlock().Hash() != blk7hB.Hash() {
					t.Fatalf("P3-3(2g-6h): overlapping fork switch did not occur: err=%v overlapped=%v head=%x",
						overlapErr6h, overlapped6h.Load(), bc6h.CurrentBlock().Hash())
				}
				if p6h1 || !r6h1 {
					t.Fatalf("P3-3(2g-6h): pass 1 did not detect overlapping write transition: paused=%v retry=%v", p6h1, r6h1)
				}
				// Because the fork switch already settled to even #7B before Pass 1 returned,
				// post-write HeadStateSeq() latched handoffRepairSyncRowsNeeded AND
				// repairOverlappedHandoffSyncRows immediately repaired the stale #6A rows
				// back to canonical #5 before Pass 1 even returned!
				for _, st := range syncdl.SyncPipelineProgressStages() {
					row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB6h, st)
					if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk6h5.Hash() {
						t.Fatalf("P3-3(2g-6h): pass 1 left stale overlapped row on %s: (%+v, ok=%v, err=%v)", st, row, okSt, errSt)
					}
				}
				// Pass 2 on stable branch B (#7B) retires obsolete target #6A cleanly!
				p6h2, r6h2 := ss6h.reconcileHandoffForEpoch(ep6h, true)
				if p6h2 || r6h2 {
					t.Fatalf("P3-3(2g-6h): pass 2 retirement failed: paused=%v retry=%v", p6h2, r6h2)
				}
				// Also verify the odd-at-end-of-pass-1 variant: if stale #6A rows and
				// handoffRepairSyncRowsNeeded=true survive into the next stable pass
				// alongside obsolete target #6A, clearTarget(true) MUST NOT clear the
				// repair obligation and repairOverlappedHandoffSyncRows MUST restore all 4
				// stale #6A rows back to canonical #5!
				var preRows6h [4]observedSyncStageRow
				for i, st := range syncdl.SyncPipelineProgressStages() {
					preRows6h[i] = observedSyncStageRow{
						row:   rawdb.StageProgress{Stage: st, BlockNum: 5, BlockHash: blk6h5.Hash(), HasBlockHash: true},
						exist: true,
					}
					if err := rawdb.WriteStageProgressWithHash(baseDB6h, st, 6, blk6hA.Hash()); err != nil {
						t.Fatalf("P3-3(2g-6h/delayed): write stale %s #6A: %v", st, err)
					}
				}
				ss6h.stageDiskMu.Lock()
				ss6h.handoffCommittedNum = 6
				ss6h.handoffCommittedHash = blk6hA.Hash()
				ss6h.handoffRepairSyncRowsNeeded = true
				ss6h.handoffPreOverlapRows = preRows6h
				ss6h.handoffPreOverlapValid = true
				ss6h.handoffReconcileNeeded = true
				ss6h.stageDiskMu.Unlock()
				p6h3, r6h3 := ss6h.reconcileHandoffForEpoch(ep6h, true)
				if p6h3 || r6h3 {
					t.Fatalf("P3-3(2g-6h/delayed): post-retirement repair pass failed: paused=%v retry=%v", p6h3, r6h3)
				}
				ss6h.stageDiskMu.Lock()
				remRepair := ss6h.handoffRepairSyncRowsNeeded
				remNeed := ss6h.handoffReconcileNeeded
				remTgt := ss6h.handoffCommittedNum
				ss6h.stageDiskMu.Unlock()
				if remRepair || remNeed || remTgt != 0 {
					t.Fatalf("P3-3(2g-6h): repair/target residual after pass 2/3: repair=%v need=%v tgt=%d", remRepair, remNeed, remTgt)
				}
				for _, st := range syncdl.SyncPipelineProgressStages() {
					row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB6h, st)
					if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk6h5.Hash() {
						t.Fatalf("P3-3(2g-6h): stage %s = (%+v, ok=%v, err=%v), want repaired canonical #5", st, row, okSt, errSt)
					}
				}
				if ord6h := syncdl.CheckSyncPipelineProgressOrderFromDB(baseDB6h, syncdl.SyncPipelineProgressOrderOptions{}); len(ord6h.Issues) != 0 {
					t.Fatalf("P3-3(2g-6h): pipeline order check failed: %+v", ord6h.Issues)
				}
				rep6h := syncdl.RepairSyncPipelineProgressWithResult(baseDB6h, bc6h.CurrentBlock().Number(), func(num uint64) (tcommon.Hash, bool) {
					id, ok := bc6h.BlockIDByNumber(num)
					return id.Hash, ok
				})
				if !rep6h.Complete || rep6h.Kept != 4 || rep6h.Deleted != 0 {
					t.Fatalf("P3-3(2g-6h): startup repair rejected repaired #5 rows: %+v", rep6h)
				}
			}

			// (i) P3-4 R18: Odd-generation fork transition in core.BlockChain.switchFork
			// temporarily exposes #6B before #7B fails and rolls back to #6A!
			// flushPendingAsyncStagedDeletes running during that odd HeadStateSeq() MUST
			// NOT classify #6A as nonCanonical or retire its pending/unresolved/diag state!
			{
				baseDB6i := ethrawdb.NewMemoryDatabase()
				fdb6i := newFailingBatchDeleteDB(baseDB6i)
				sdb6i := state.NewDatabase(fdb6i)
				if _, _, err := core.SetupGenesisBlock(fdb6i, genesis); err != nil {
					t.Fatalf("P3-4(2g-6i): setup genesis: %v", err)
				}
				bc6i, err := core.NewBlockChain(fdb6i, sdb6i, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P3-4(2g-6i): new blockchain: %v", err)
				}
				defer func() { _ = bc6i.Close() }()
				parent6i := bc6i.CurrentBlock().Hash()
				var blk6i5 *types.Block
				for n := int64(1); n <= 5; n++ {
					blk := stubBlock(n, parent6i)
					if err := bc6i.InsertBlock(blk); err != nil {
						t.Fatalf("P3-4(2g-6i): insert #%d: %v", n, err)
					}
					if n == 5 {
						blk6i5 = blk
					}
					parent6i = blk.Hash()
				}
				blk6iA := stubBlock(6, blk6i5.Hash())
				blk6iB := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:     6,
							Timestamp:  6*3000 + 3,
							ParentHash: blk6i5.Hash().Bytes(),
						},
						WitnessSignature: make([]byte, 65),
					},
				})
				// Malformed transaction (empty contract list) on #7B passes KhaosDB push
				// into switchFork, fails forkExecutor.Apply(#7B) AFTER temporarily
				// applying #6B under odd HeadStateSeq(), and triggers restoreOldBranch to #6A!
				blk7iBad := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:     7,
							Timestamp:  7*3000 + 3,
							ParentHash: blk6iB.Hash().Bytes(),
						},
						WitnessSignature: make([]byte, 65),
					},
					Transactions: []*corepb.Transaction{
						{RawData: &corepb.TransactionRaw{}},
					},
				})
				if err := bc6i.InsertBlock(blk6iA); err != nil {
					t.Fatalf("P3-4(2g-6i): insert #6A: %v", err)
				}
				if err := bc6i.InsertBlock(blk6iB); err != nil {
					t.Fatalf("P3-4(2g-6i): insert side #6B: %v", err)
				}
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB6i, blk6iA, rawOf(t, blk6iA)); res.StageError != nil {
					t.Fatalf("P3-4(2g-6i): stage #6A: %v", res.StageError)
				}
				ss6i := NewSyncService(bc6i, nil)
				defer ss6i.Stop()
				del6iA := rawdb.SyncStagedBlockDelete{Number: 6, Hash: blk6iA.Hash()}
				ss6i.stageDiskMu.Lock()
				ss6i.tryEnqueuePendingAsyncDeleteLocked(del6iA)
				ss6i.markUnresolvedHandoffDeleteLocked(del6iA, true)
				ss6i.recordHandoffUnresolvedDiagLocked(6, blk6iA.Hash())
				ss6i.stageDiskMu.Unlock()

				// Hook DB Get during switchFork: once HeadStateSeq() is odd AND #6B is
				// temporarily visible at height 6, run flushPendingAsyncStagedDeletes!
				var oddFlushRan atomic.Bool
				var oddFlushReenter atomic.Bool
				oddGetHook := func(_ []byte) {
					if oddFlushRan.Load() || !oddFlushReenter.CompareAndSwap(false, true) {
						return
					}
					defer oddFlushReenter.Store(false)
					if bc6i.HeadStateSeq()&1 == 1 {
						if id6, ok := bc6i.BlockIDByNumber(6); ok && id6.Hash == blk6iB.Hash() {
							oddFlushRan.Store(true)
							ss6i.flushPendingAsyncStagedDeletes(nil, true)
						}
					}
				}
				fdb6i.onGetHook.Store(&oddGetHook)
				forkErr6i := bc6i.InsertBlock(blk7iBad)
				fdb6i.onGetHook.Store(nil)
				if forkErr6i == nil {
					t.Fatal("P3-4(2g-6i): expected invalid #7B switchFork to fail and roll back")
				}
				if !oddFlushRan.Load() {
					t.Fatal("P3-4(2g-6i): test did not observe odd HeadStateSeq() with temporary #6B during switchFork")
				}
				if bc6i.CurrentBlock().Hash() != blk6iA.Hash() || bc6i.HeadStateSeq()&1 != 0 {
					t.Fatalf("P3-4(2g-6i): rollback did not restore even #6A: head=%x seq=%d",
						bc6i.CurrentBlock().Hash(), bc6i.HeadStateSeq())
				}
				// #6A's durable row, pending entry, unresolved provenance, and diagnostic
				// identity MUST ALL have survived the odd-generation flush untouched!
				if _, ok6iDisk, err6iDisk := rawdb.ReadSyncStagedBlockMetadata(baseDB6i, 6); err6iDisk != nil || !ok6iDisk {
					t.Fatalf("P3-4(2g-6i): durable #6A lost during odd-generation flush: ok=%v err=%v", ok6iDisk, err6iDisk)
				}
				ss6i.stageDiskMu.Lock()
				_, hasPend6i := ss6i.pendingAsyncDeletes[6][blk6iA.Hash()]
				fromSup6i, hasUnres6i := ss6i.unresolvedHandoffDeletes[6][blk6iA.Hash()]
				diag6i, hasDiag6i := ss6i.handoffUnresolvedDiag[6]
				ss6i.stageDiskMu.Unlock()
				if !hasPend6i || !hasUnres6i || !fromSup6i || !hasDiag6i || diag6i != blk6iA.Hash() {
					t.Fatalf("P3-4(2g-6i): odd-generation flush retired #6A evidence! pend=%v unres=(%v,%v) diag=(%v,%x)",
						hasPend6i, hasUnres6i, fromSup6i, hasDiag6i, diag6i)
				}
				// Next stable even flush classifies #6A as committed, deletes durable #6A, and promotes #6A!
				ss6i.flushPendingAsyncStagedDeletes(nil, true)
				if _, ok6iAfter, err6iAfter := rawdb.ReadSyncStagedBlockMetadata(baseDB6i, 6); err6iAfter != nil || ok6iAfter {
					t.Fatalf("P3-4(2g-6i): durable #6A not deleted after rollback restored even #6A: ok=%v err=%v", ok6iAfter, err6iAfter)
				}
				ss6i.stageDiskMu.Lock()
				prom6iNum := ss6i.handoffCommittedNum
				prom6iHash := ss6i.handoffCommittedHash
				ss6i.stageDiskMu.Unlock()
				if prom6iNum != 6 || prom6iHash != blk6iA.Hash() {
					t.Fatalf("P3-4(2g-6i): #6A was not promoted after stable recovery: num=%d hash=%x", prom6iNum, prom6iHash)
				}
			}

			// (j) P3-5 R18: Inconclusive retirement of #6 MUST clear ONLY exact (#6, h6)
			// attribution and MUST NOT clear lower unproven superseded provenance on #5!
			{
				baseDB6j := ethrawdb.NewMemoryDatabase()
				fdb6j := newFailingBatchDeleteDB(baseDB6j)
				sdb6j := state.NewDatabase(fdb6j)
				if _, _, err := core.SetupGenesisBlock(fdb6j, genesis); err != nil {
					t.Fatalf("P3-5(2g-6j): setup genesis: %v", err)
				}
				bc6j, err := core.NewBlockChain(fdb6j, sdb6j, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P3-5(2g-6j): new blockchain: %v", err)
				}
				parent6j := bc6j.CurrentBlock().Hash()
				var blk6j4, blk6j5, blk6j6 *types.Block
				for n := int64(1); n <= 6; n++ {
					blk := stubBlock(n, parent6j)
					if err := bc6j.InsertBlock(blk); err != nil {
						t.Fatalf("P3-5(2g-6j): insert #%d: %v", n, err)
					}
					switch n {
					case 4:
						blk6j4 = blk
					case 5:
						blk6j5 = blk
					case 6:
						blk6j6 = blk
					}
					parent6j = blk.Hash()
				}
				// Close & reopen so baseDB mutations are visible through BufferedDB(),
				// THEN rewind StageFinish to #5 (after NewBlockChain startup!) so #6
				// genuinely hits recordInconclusive() while #5 stays provable!
				if err := bc6j.Close(); err != nil {
					t.Fatalf("P3-5(2g-6j): close: %v", err)
				}
				bc6j, err = core.NewBlockChain(fdb6j, state.NewDatabase(fdb6j), params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P3-5(2g-6j): reopen blockchain: %v", err)
				}
				defer func() { _ = bc6j.Close() }()
				if err := rawdb.WriteStageProgressWithHash(baseDB6j, rawdb.StageFinish, blk6j5.Number(), blk6j5.Hash()); err != nil {
					t.Fatalf("P3-5(2g-6j): rewind StageFinish #5: %v", err)
				}
				if finRow6j, okFin6j, errFin6j := rawdb.ReadStageProgressRow(bc6j.BufferedDB(), rawdb.StageFinish); errFin6j != nil || !okFin6j || finRow6j.BlockNum != 5 {
					t.Fatalf("P3-5(2g-6j): expected BufferedDB StageFinish=#5, got (%+v, ok=%v, err=%v)", finRow6j, okFin6j, errFin6j)
				}
				for _, st := range syncdl.SyncPipelineProgressStages() {
					if err := rawdb.WriteStageProgressWithHash(baseDB6j, st, blk6j4.Number(), blk6j4.Hash()); err != nil {
						t.Fatalf("P3-5(2g-6j): seed sync %s #4: %v", st, err)
					}
				}
				for _, blk := range []*types.Block{blk6j5, blk6j6} {
					if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB6j, blk, rawOf(t, blk)); res.StageError != nil {
						t.Fatalf("P3-5(2g-6j): stage #%d: %v", blk.Number(), res.StageError)
					}
				}
				ss6j := NewSyncService(bc6j, nil)
				defer ss6j.Stop()
				del6j5 := rawdb.SyncStagedBlockDelete{Number: 5, Hash: blk6j5.Hash()}
				del6j6 := rawdb.SyncStagedBlockDelete{Number: 6, Hash: blk6j6.Hash()}
				ss6j.stageDiskMu.Lock()
				ep6j := ss6j.pendingAsyncDeleteEpoch
				ss6j.tryEnqueuePendingAsyncDeleteLocked(del6j5)
				ss6j.markUnresolvedHandoffDeleteLocked(del6j5, true)
				ss6j.tryEnqueuePendingAsyncDeleteLocked(del6j6)
				ss6j.markUnresolvedHandoffDeleteLocked(del6j6, true)
				ss6j.handoffCommittedNum = 6
				ss6j.handoffCommittedHash = blk6j6.Hash()
				ss6j.handoffReconcileNeeded = true
				ss6j.stageDiskMu.Unlock()

				// Block #5 lookup while #6 exhausts maxHandoffInconclusiveRetries!
				fail6j5 := func(key []byte) bool {
					return !fdb6j.isStagedKey(key) && len(key) >= 8 && binary.BigEndian.Uint64(key[len(key)-8:]) == 5
				}
				fdb6j.failGetFilter.Store(&fail6j5)
				for pass := 1; pass <= maxHandoffInconclusiveRetries; pass++ {
					_, _ = ss6j.reconcileHandoffForEpoch(ep6j, true)
				}
				// #6 retired via recordInconclusive(), yet #5's superseded provenance MUST remain true!
				ss6j.stageDiskMu.Lock()
				tgtAfter6j := ss6j.handoffCommittedNum
				fromSup6j5, hasUnres6j5 := ss6j.unresolvedHandoffDeletes[5][blk6j5.Hash()]
				ss6j.stageDiskMu.Unlock()
				if tgtAfter6j != 0 || !hasUnres6j5 || !fromSup6j5 {
					fdb6j.failGetFilter.Store(nil)
					t.Fatalf("P3-5(2g-6j): inconclusive #6 retirement erased #5 superseded provenance! tgt=%d unres5=(%v,%v)",
						tgtAfter6j, hasUnres6j5, fromSup6j5)
				}
				// Clear #5 fault -> flush deletes durable #5 AND promotes #5 -> reconcile advances sync stages to #5!
				fdb6j.failGetFilter.Store(nil)
				ss6j.flushPendingAsyncStagedDeletes(nil, true)
				ss6j.stageDiskMu.Lock()
				prom6j5 := ss6j.handoffCommittedNum
				ss6j.stageDiskMu.Unlock()
				if prom6j5 != 5 {
					t.Fatalf("P3-5(2g-6j): recovered #5 failed to promote after #6 inconclusive retirement: got %d", prom6j5)
				}
				if p, r := ss6j.reconcileHandoffForEpoch(ep6j, true); p || r {
					t.Fatalf("P3-5(2g-6j): reconcile promoted #5 failed: (%v, %v)", p, r)
				}
				for _, st := range syncdl.SyncPipelineProgressStages() {
					row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB6j, st)
					if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk6j5.Hash() {
						t.Fatalf("P3-5(2g-6j): sync stage %s = (%+v, ok=%v, err=%v), want promoted #5", st, row, okSt, errSt)
					}
				}
			}
		}

		// R3-04b(2h) — P2-1 + P2-2 + P3-6: Beyond-startup-window replacement regressions:
		// (a) 101-block stale-owner handoff (verifying generation-bound lookahead
		//     cannot restore #105 into H before release).
		// (b) 101-block genuinely unowned (!hasOwner) beyond-window handoff.
		// (c) P2-1: 102-block (#106-head) transient canonical lookup failure on #105
		//     during release retains #105 in pendingAsyncDeletes & cleans up on recovery.
		// (d) P2-2: hard-preservation uniformity for owned committed #105 when real
		//     body-staging failure invokes pauseSyncLocked inside testAfterSplitAsyncDeletes
		//     after initial dispatch cleared owner.preserved!
		for _, subUnowned := range []bool{false, true} {
			subLabel := "stale-owner"
			if subUnowned {
				subLabel = "genuinely-unowned"
			}
			baseDB2h := ethrawdb.NewMemoryDatabase()
			sdb2h := state.NewDatabase(baseDB2h)
			if _, _, err := core.SetupGenesisBlock(baseDB2h, genesis); err != nil {
				t.Fatalf("R3-04b(2h/%s): setup genesis: %v", subLabel, err)
			}
			bc2h, err := core.NewBlockChain(baseDB2h, sdb2h, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("R3-04b(2h/%s): new blockchain: %v", subLabel, err)
			}
			defer func() { _ = bc2h.Close() }()
			parent2h := bc2h.CurrentBlock().Hash()
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2h)
				if err := bc2h.InsertBlock(blk); err != nil {
					t.Fatalf("R3-04b(2h/%s): insert #%d: %v", subLabel, n, err)
				}
				parent2h = blk.Hash()
			}
			var blk105, blk106 *types.Block
			for n := int64(5); n <= 105; n++ {
				blk := stubBlock(n, parent2h)
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2h, blk, rawOf(t, blk)); res.StageError != nil {
					t.Fatalf("R3-04b(2h/%s): stage #%d: %v", subLabel, n, res.StageError)
				}
				parent2h = blk.Hash()
				if n == 105 {
					blk105 = blk
				}
			}
			blk106 = stubBlock(106, blk105.Hash())

			h2h := NewTronHandler(bc2h, txpool.New(), nil)
			defer h2h.Stop()
			ss2h := NewSyncService(bc2h, h2h)
			h2h.SetSyncService(ss2h)
			defer ss2h.Stop()
			if err := ss2h.SetImportBatchSize(101); err != nil {
				t.Fatalf("R3-04b(2h/%s): SetImportBatchSize(101): %v", subLabel, err)
			}
			p2hOld, close2hOld := testPeer(t, fmt.Sprintf("r304b-101-old-%s:18888", subLabel))
			defer close2hOld()
			p2hNew, close2hNew := testPeer(t, fmt.Sprintf("r304b-101-new-%s:18888", subLabel))
			defer close2hNew()

			ss2h.mu.Lock()
			if !ss2h.initSessionLocked(time.Now()) {
				ss2h.mu.Unlock()
				t.Fatalf("R3-04b(2h/%s): init G failed", subLabel)
			}
			gGen2h := ss2h.sessionGen
			ss2h.addPeerStateLocked(p2hOld)
			ss2h.mu.Unlock()

			atImport2h := make(chan struct{})
			releaseImport2h := make(chan struct{})
			var import2hOnce sync.Once
			import2hHook := func() {
				import2hOnce.Do(func() {
					close(atImport2h)
					<-releaseImport2h
				})
			}
			ss2h.testBeforeImportBatch.Store(&import2hHook)
			atAfterHandoff2h := make(chan struct{})
			releaseAfterHandoff2h := make(chan struct{})
			var afterHandoff2hOnce sync.Once
			afterHandoff2hHook := func() {
				afterHandoff2hOnce.Do(func() {
					close(atAfterHandoff2h)
					<-releaseAfterHandoff2h
				})
			}
			ss2h.testAfterHandoffReconcile.Store(&afterHandoff2hHook)
			drain2hDone := make(chan struct{})
			var drain2hStarted atomic.Bool
			defer func() {
				for _, ch := range []chan struct{}{releaseImport2h, releaseAfterHandoff2h} {
					select {
					case <-ch:
					default:
						close(ch)
					}
				}
				if drain2hStarted.Load() {
					<-drain2hDone
				}
				ss2h.testBeforeImportBatch.Store(nil)
				ss2h.testAfterHandoffReconcile.Store(nil)
			}()

			drain2hStarted.Store(true)
			go func() {
				defer close(drain2hDone)
				ss2h.drainBufferedBlocks()
			}()
			select {
			case <-atImport2h:
			case <-time.After(3 * time.Second):
				t.Fatalf("R3-04b(2h/%s): timed out waiting for G to acquire 101-block batch", subLabel)
			}
			ss2h.testBeforeImportBatch.Store(nil)
			ss2h.mu.Lock()
			impLen := len(ss2h.importingHash)
			ss2h.mu.Unlock()
			if impLen != 101 {
				t.Fatalf("R3-04b(2h/%s): expected G to own 101 importingHash entries, got %d", subLabel, impLen)
			}

			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2h, blk106, rawOf(t, blk106)); res.StageError != nil {
				t.Fatalf("R3-04b(2h/%s): stage #106: %v", subLabel, res.StageError)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2h, rawdb.StageSyncBodiesReady, 106, blk106.Hash()); err != nil {
				t.Fatalf("R3-04b(2h/%s): write Ready #106: %v", subLabel, err)
			}
			ss2h.PeerDisconnected(p2hOld)
			ss2h.mu.Lock()
			ok2hH := ss2h.initSessionLockedWithOptions(time.Now(), true)
			if ok2hH {
				if psH, _ := ss2h.addPeerStateLocked(p2hNew); psH != nil {
					psH.chainRequested = true
				}
			}
			hGen2h := ss2h.sessionGen
			ss2h.stageDiskMu.Lock()
			if subUnowned {
				delete(ss2h.stagedDiskOwner, 105)
			}
			ss2h.stageDiskMu.Unlock()
			ss2h.mu.Unlock()
			if !ok2hH {
				t.Fatalf("R3-04b(2h/%s): H init failed", subLabel)
			}

			// P3-6: Also verify immediately before releaseImportingBlocksForDrain runs
			// that generation-bound lookahead did NOT restore #105 into H's buffer,
			// AND assert exact G ownership in stale-owner vs explicit absence in unowned!
			var preReleaseChecked atomic.Bool
			var preReleaseViolated atomic.Bool
			checkBeforeRelease := func() {
				if bc2h.CurrentBlock().Number() == 105 && preReleaseChecked.CompareAndSwap(false, true) {
					ss2h.mu.Lock()
					_, inBuf := ss2h.blockBuffer[105]
					ss2h.stageDiskMu.Lock()
					own, hasOwn := ss2h.stagedDiskOwner[105]
					ss2h.stageDiskMu.Unlock()
					ss2h.mu.Unlock()
					if inBuf {
						preReleaseViolated.Store(true)
					} else if subUnowned {
						if hasOwn {
							preReleaseViolated.Store(true)
						}
					} else {
						if !hasOwn || own.sessionGen != gGen2h || own.hash != blk105.Hash() || own.sessionGen == hGen2h {
							preReleaseViolated.Store(true)
						}
					}
				}
			}
			ss2h.testBeforeReleaseImporting.Store(&checkBeforeRelease)
			defer ss2h.testBeforeReleaseImporting.Store(nil)

			close(releaseImport2h)
			select {
			case <-atAfterHandoff2h:
			case <-time.After(5 * time.Second):
				t.Fatalf("R3-04b(2h/%s): timed out waiting for H handoff reconciliation", subLabel)
			}
			ss2h.testAfterHandoffReconcile.Store(nil)
			ss2h.testBeforeReleaseImporting.Store(nil)
			if !preReleaseChecked.Load() || preReleaseViolated.Load() {
				t.Fatalf("P3-6 R3-04b(2h/%s): pre-release check failed: checked=%v violated=%v",
					subLabel, preReleaseChecked.Load(), preReleaseViolated.Load())
			}
			if bc2h.CurrentBlock().Number() != 105 {
				t.Fatalf("R3-04b(2h/%s): head=%d want 105 before #106 selection", subLabel, bc2h.CurrentBlock().Number())
			}
			if _, ok105, err105 := rawdb.ReadSyncStagedBlockMetadata(baseDB2h, 105); err105 != nil || ok105 {
				t.Fatalf("P2-2/P3-6 R3-04b(2h/%s): beyond-window durable #105 remained stranded! ok=%v err=%v", subLabel, ok105, err105)
			}
			ss2h.stageDiskMu.Lock()
			_, own105After := ss2h.stagedDiskOwner[105]
			ss2h.stageDiskMu.Unlock()
			if own105After || ss2h.pendingAsyncDeletesCount() != 0 {
				t.Fatalf("P2-2/P3-6 R3-04b(2h/%s): beyond-window #105 left residual owner/pending: own105=%v pending=%d",
					subLabel, own105After, ss2h.pendingAsyncDeletesCount())
			}
			if _, ok5, err5 := rawdb.ReadSyncStagedBlockMetadata(baseDB2h, 5); err5 != nil || ok5 {
				t.Fatalf("R3-04b(2h/%s): durable #5 remained stranded: ok=%v err=%v", subLabel, ok5, err5)
			}
			if _, ok106, err106 := rawdb.ReadSyncStagedBlockMetadata(baseDB2h, 106); err106 != nil || !ok106 {
				t.Fatalf("R3-04b(2h/%s): unrelated #106 lost: ok=%v err=%v", subLabel, ok106, err106)
			}
			ready106, okR106, errR106 := rawdb.ReadStageProgressRow(baseDB2h, rawdb.StageSyncBodiesReady)
			if errR106 != nil || !okR106 || ready106.BlockNum != 106 || ready106.BlockHash != blk106.Hash() {
				t.Fatalf("R3-04b(2h/%s): Ready #106 corrupted: (%+v, ok=%v, err=%v)", subLabel, ready106, okR106, errR106)
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2h, st)
				if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 105 || row.BlockHash != blk105.Hash() {
					t.Fatalf("R3-04b(2h/%s): sync stage %s = (%+v, ok=%v, err=%v), want #105", subLabel, st, row, okSt, errSt)
				}
			}

			close(releaseAfterHandoff2h)
			select {
			case <-drain2hDone:
			case <-time.After(5 * time.Second):
				t.Fatalf("R3-04b(2h/%s): timed out waiting for H post-#106 drain exit", subLabel)
			}
			if bc2h.CurrentBlock().Number() != 106 || ss2h.pendingAsyncDeletesCount() != 0 {
				t.Fatalf("R3-04b(2h/%s): final state head=%d pending=%d", subLabel, bc2h.CurrentBlock().Number(), ss2h.pendingAsyncDeletesCount())
			}
		}

		// (2h-c) P2-1 + P3-2:
		// (1) 102-block (#106-head) transient canonical lookup failure on BOTH in-window
		//     #104 (in H's restored blockBuffer!) and beyond-window #105 during
		//     superseded release, PLUS a concurrent terminal CHAIN_INVENTORY during
		//     off-lock release, AND H reaching EmptyDrain (pruneStaleBlockBufferLocked):
		//     neither terminal CHAIN_INVENTORY nor EmptyDrain may delete #104/#105
		//     while canonical lookups fail; once recovered, both clean up cleanly!
		// (2) P3-2 unresolved-only diagnostic promotion: head advances to #6 while
		//     G's only committed block #5 fails canonical lookup during release
		//     (maxCommittedNum==0); once #5 lookup recovers, flush deletes #5 AND
		//     promotes #5 to advance all 4 sync diagnostic stages!
		{
			baseDB2hc := ethrawdb.NewMemoryDatabase()
			fdb2hc := newFailingBatchDeleteDB(baseDB2hc)
			sdb2hc := state.NewDatabase(fdb2hc)
			if _, _, err := core.SetupGenesisBlock(fdb2hc, genesis); err != nil {
				t.Fatalf("P2-1(2h-c): setup genesis: %v", err)
			}
			bc2hc, err := core.NewBlockChain(fdb2hc, sdb2hc, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P2-1(2h-c): new blockchain: %v", err)
			}
			defer func() { _ = bc2hc.Close() }()
			parent2hc := bc2hc.CurrentBlock().Hash()
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2hc)
				if err := bc2hc.InsertBlock(blk); err != nil {
					t.Fatalf("P2-1(2h-c): insert #%d: %v", n, err)
				}
				parent2hc = blk.Hash()
			}
			var blk106c *types.Block
			for n := int64(5); n <= 106; n++ {
				blk := stubBlock(n, parent2hc)
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hc, blk, rawOf(t, blk)); res.StageError != nil {
					t.Fatalf("P2-1(2h-c): stage #%d: %v", n, res.StageError)
				}
				parent2hc = blk.Hash()
				if n == 106 {
					blk106c = blk
				}
			}

			h2hc := NewTronHandler(bc2hc, txpool.New(), nil)
			defer h2hc.Stop()
			ss2hc := NewSyncService(bc2hc, h2hc)
			h2hc.SetSyncService(ss2hc)
			defer ss2hc.Stop()
			if err := ss2hc.SetImportBatchSize(102); err != nil {
				t.Fatalf("P2-1(2h-c): SetImportBatchSize(102): %v", err)
			}
			p2hcOld, close2hcOld := testPeer(t, "r304b-p21-old:18888")
			defer close2hcOld()
			p2hcNew, close2hcNew := testPeer(t, "r304b-p21-new:18888")
			defer close2hcNew()
			ss2hc.mu.Lock()
			if !ss2hc.initSessionLocked(time.Now()) {
				ss2hc.mu.Unlock()
				t.Fatal("P2-1(2h-c): init G failed")
			}
			ss2hc.addPeerStateLocked(p2hcOld)
			ss2hc.mu.Unlock()

			atImp2hc := make(chan struct{})
			relImp2hc := make(chan struct{})
			var imp2hcOnce sync.Once
			imp2hcHook := func() {
				imp2hcOnce.Do(func() {
					close(atImp2hc)
					<-relImp2hc
				})
			}
			ss2hc.testBeforeImportBatch.Store(&imp2hcHook)

			// Inject transient canonical lookup failure on BOTH in-window #104 and
			// beyond-window #105 immediately before releaseImportingBlocksForDrain runs!
			var canonFaultInjected atomic.Bool
			var canon104Failed, canon105Failed atomic.Bool
			failCanon104And105 := func(key []byte) bool {
				if fdb2hc.isStagedKey(key) || len(key) < 8 {
					return false
				}
				num := binary.BigEndian.Uint64(key[len(key)-8:])
				return num == 104 || num == 105
			}
			beforeRelease2hc := func() {
				if bc2hc.CurrentBlock().Number() == 106 && canonFaultInjected.CompareAndSwap(false, true) {
					fdb2hc.failGetFilter.Store(&failCanon104And105)
					if _, ok104 := bc2hc.BlockIDByNumber(104); !ok104 {
						canon104Failed.Store(true)
					}
					if _, ok105 := bc2hc.BlockIDByNumber(105); !ok105 {
						canon105Failed.Store(true)
					}
				}
			}
			ss2hc.testBeforeReleaseImporting.Store(&beforeRelease2hc)

			// Exercise terminal CHAIN_INVENTORY (remainNum==0) DURING off-lock release
			// while ss.importingHash still protects in-window #104!
			// P3-9: verify BOTH that terminal inventory was accepted/processed
			// (psNew.finished == true) AND that #104 stayed in blockBuffer during
			// off-lock release!
			var termInvRan atomic.Bool
			var termInvAccepted atomic.Bool
			var buf104ProtectedOffLock atomic.Bool
			offLockTermInv := func() {
				if termInvRan.CompareAndSwap(false, true) {
					ciBytes, _ := proto.Marshal(&corepb.ChainInventory{
						Ids:       []*corepb.ChainInventory_BlockId{{Hash: blk106c.Hash().Bytes(), Number: 106}},
						RemainNum: 0,
					})
					ss2hc.HandleChainInventory(p2hcNew, ciBytes)
					ss2hc.mu.Lock()
					if psH := ss2hc.peers[p2hcNew.ID()]; psH != nil && psH.done && psH.inventoryResponses > 0 {
						termInvAccepted.Store(true)
					}
					if _, stillBuf := ss2hc.blockBuffer[104]; stillBuf {
						buf104ProtectedOffLock.Store(true)
					}
					ss2hc.mu.Unlock()
				}
			}
			ss2hc.testDuringSupersededReleaseOffLock.Store(&offLockTermInv)

			drain2hcDone := make(chan struct{})
			var drain2hcStarted atomic.Bool
			defer func() {
				fdb2hc.failGetFilter.Store(nil)
				select {
				case <-relImp2hc:
				default:
					close(relImp2hc)
				}
				if drain2hcStarted.Load() {
					<-drain2hcDone
				}
				ss2hc.testBeforeImportBatch.Store(nil)
				ss2hc.testBeforeReleaseImporting.Store(nil)
				ss2hc.testDuringSupersededReleaseOffLock.Store(nil)
			}()

			drain2hcStarted.Store(true)
			go func() {
				defer close(drain2hcDone)
				ss2hc.drainBufferedBlocks()
			}()
			select {
			case <-atImp2hc:
			case <-time.After(3 * time.Second):
				t.Fatal("P2-1(2h-c): timed out waiting for G 102-block batch")
			}
			ss2hc.testBeforeImportBatch.Store(nil)

			// Replace G with H at head #4 (restoring #5..#104 into H's blockBuffer,
			// with NO #107 staged so H reaches EmptyDrain -> pruneStaleBlockBufferLocked!),
			// dispatch H's initial SYNC_BLOCK_CHAIN (matching real protocol before
			// p2hcNew can send terminal CHAIN_INVENTORY!), and make #105 genuinely unowned.
			allowSync2hc := func(_ *p2p.Peer, _ byte, _ []byte) bool { return true }
			prevHook2hc := testPeerTrySendHook.Swap(&allowSync2hc)
			defer testPeerTrySendHook.Store(prevHook2hc)
			ss2hc.PeerDisconnected(p2hcOld)
			ss2hc.mu.Lock()
			ok2hcH := ss2hc.initSessionLockedWithOptions(time.Now(), true)
			if ok2hcH {
				if psH, _ := ss2hc.addPeerStateLocked(p2hcNew); psH != nil {
					psH.chainRequested = true
					psH.chainSeq = 1
					psH.chainRequestHead = 4
				}
			}
			_, hasBuf104 := ss2hc.blockBuffer[104]
			ss2hc.stageDiskMu.Lock()
			delete(ss2hc.stagedDiskOwner, 105)
			ss2hc.stageDiskMu.Unlock()
			ss2hc.mu.Unlock()
			if !ok2hcH || !hasBuf104 {
				t.Fatalf("P2-1(2h-c): H init failed or #104 not in H buffer: ok=%v hasBuf104=%v", ok2hcH, hasBuf104)
			}
			ss2hc.sendSyncBlockChain(p2hcNew)

			// Release G -> commits #5..#106, terminal CHAIN_INVENTORY runs off-lock,
			// H runs reconcileHandoffForEpoch + EmptyDrain (pruneStaleBlockBufferLocked)!
			close(relImp2hc)
			select {
			case <-drain2hcDone:
			case <-time.After(5 * time.Second):
				t.Fatal("P2-1(2h-c): timed out waiting for H EmptyDrain exit while #104/#105 unresolved")
			}
			ss2hc.testBeforeReleaseImporting.Store(nil)
			ss2hc.testDuringSupersededReleaseOffLock.Store(nil)

			if !canonFaultInjected.Load() || !canon104Failed.Load() || !canon105Failed.Load() || !termInvRan.Load() ||
				!termInvAccepted.Load() || !buf104ProtectedOffLock.Load() {
				t.Fatalf("P2-1/P3-9(2h-c): preconditions not met: injected=%v f104=%v f105=%v termInv=%v accepted=%v buf104OffLock=%v",
					canonFaultInjected.Load(), canon104Failed.Load(), canon105Failed.Load(), termInvRan.Load(),
					termInvAccepted.Load(), buf104ProtectedOffLock.Load())
			}
			// P3-9: verify EmptyDrain subsequently evicted #104 from in-memory
			// blockBuffer/bufferedHash/blockPath AND allowed the session to finish
			// without wedging, while durable #104 & #105 stayed protected on disk!
			ss2hc.mu.Lock()
			bufLenAfter1 := len(ss2hc.blockBuffer)
			hashLenAfter1 := len(ss2hc.bufferedHash)
			path104After1 := ss2hc.blockPath[104]
			ss2hc.mu.Unlock()
			if bufLenAfter1 != 0 || hashLenAfter1 != 0 || path104After1 != (tcommon.Hash{}) || ss2hc.IsSyncing() {
				t.Fatalf("P3-9(2h-c): EmptyDrain did not evict #104 and finish session: buf=%d hash=%d path104=%x syncing=%v",
					bufLenAfter1, hashLenAfter1, path104After1, ss2hc.IsSyncing())
			}
			// While #104 and #105 canonical lookups are STILL failing after BOTH
			// terminal CHAIN_INVENTORY AND EmptyDrain:
			// - #106 (resident head) WAS cleaned up,
			// - BOTH in-window #104 AND beyond-window #105 MUST remain on disk AND
			//   retained in pendingAsyncDeletes + unresolvedHandoffDeletes!
			if _, ok106m, err106m := rawdb.ReadSyncStagedBlockMetadata(baseDB2hc, 106); err106m != nil || ok106m {
				t.Fatalf("P2-1(2h-c): resident-head #106 should have been deleted: ok=%v err=%v", ok106m, err106m)
			}
			if _, ok104m, err104m := rawdb.ReadSyncStagedBlockMetadata(baseDB2hc, 104); err104m != nil || !ok104m {
				t.Fatalf("P2-1(2h-c): in-window unresolved #104 was deleted without canonical revalidation! ok=%v err=%v", ok104m, err104m)
			}
			if _, ok105m, err105m := rawdb.ReadSyncStagedBlockMetadata(baseDB2hc, 105); err105m != nil || !ok105m {
				t.Fatalf("P2-1(2h-c): beyond-window unresolved #105 was deleted while unresolved! ok=%v err=%v", ok105m, err105m)
			}
			ss2hc.stageDiskMu.Lock()
			unresCnt := ss2hc.unresolvedHandoffDeleteCount
			ss2hc.stageDiskMu.Unlock()
			if ss2hc.pendingAsyncDeletesCount() != 2 || unresCnt != 2 {
				t.Fatalf("P2-1(2h-c): expected both #104 & #105 retained in pending/unresolved: pending=%d unresolved=%d",
					ss2hc.pendingAsyncDeletesCount(), unresCnt)
			}

			// Canonical lookups recover -> H's next drain cleans up BOTH #104 and #105!
			fdb2hc.failGetFilter.Store(nil)
			if _, ok104Rec := bc2hc.BlockIDByNumber(104); !ok104Rec {
				t.Fatal("P2-1(2h-c): expected canonical #104 lookup to recover")
			}
			if _, ok105Rec := bc2hc.BlockIDByNumber(105); !ok105Rec {
				t.Fatal("P2-1(2h-c): expected canonical #105 lookup to recover")
			}
			ss2hc.drainBufferedBlocks()
			ss2hc.stageDiskMu.Lock()
			unresFinal := ss2hc.unresolvedHandoffDeleteCount
			ss2hc.stageDiskMu.Unlock()
			if ss2hc.pendingAsyncDeletesCount() != 0 || unresFinal != 0 {
				t.Fatalf("P2-1(2h-c): post-recovery residual pending=%d unresolved=%d",
					ss2hc.pendingAsyncDeletesCount(), unresFinal)
			}
			for _, num := range []uint64{104, 105} {
				if _, okFinal, errFinal := rawdb.ReadSyncStagedBlockMetadata(baseDB2hc, num); errFinal != nil || okFinal {
					t.Fatalf("P2-1(2h-c): #%d remained stranded after canonical recovery! ok=%v err=%v", num, okFinal, errFinal)
				}
			}

			// (2) P3-2 unresolved-only diagnostic promotion:
			// Head independently advances to #6 while G's sole committed block #5
			// fails canonical lookup during release (maxCommittedNum==0); once #5
			// recovers, flush deletes #5 AND promotes #5 to advance all 4 sync stages!
			baseDB2hp := ethrawdb.NewMemoryDatabase()
			fdb2hp := newFailingBatchDeleteDB(baseDB2hp)
			sdb2hp := state.NewDatabase(fdb2hp)
			if _, _, err := core.SetupGenesisBlock(fdb2hp, genesis); err != nil {
				t.Fatalf("P3-2(2h-c2): setup genesis: %v", err)
			}
			bc2hp, err := core.NewBlockChain(fdb2hp, sdb2hp, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P3-2(2h-c2): new blockchain: %v", err)
			}
			defer func() { _ = bc2hp.Close() }()
			parent2hp := bc2hp.CurrentBlock().Hash()
			var blk2hp4 *types.Block
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2hp)
				if err := bc2hp.InsertBlock(blk); err != nil {
					t.Fatalf("P3-2(2h-c2): insert #%d: %v", n, err)
				}
				blk2hp4 = blk
				parent2hp = blk.Hash()
			}
			if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB2hp, blk2hp4.Number(), blk2hp4.Hash()); err != nil {
				t.Fatalf("P3-2(2h-c2): write canonical #4: %v", err)
			}
			if err := rawdb.WriteStageProgressWithHash(baseDB2hp, rawdb.StageTxLookup, blk2hp4.Number(), blk2hp4.Hash()); err != nil {
				t.Fatalf("P3-2(2h-c2): write tx lookup #4: %v", err)
			}
			if err := rawdb.WriteStageProgress(baseDB2hp, rawdb.StageSyncInventory, blk2hp4.Number()+100); err != nil {
				t.Fatalf("P3-2(2h-c2): write sync inventory: %v", err)
			}
			blk2hp5 := stubBlock(5, parent2hp)
			blk2hp6 := stubBlock(6, blk2hp5.Hash())
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hp, blk2hp5, rawOf(t, blk2hp5)); res.StageError != nil {
				t.Fatalf("P3-2(2h-c2): stage #5: %v", res.StageError)
			}
			h2hp := NewTronHandler(bc2hp, txpool.New(), nil)
			defer h2hp.Stop()
			ss2hp := NewSyncService(bc2hp, h2hp)
			h2hp.SetSyncService(ss2hp)
			defer ss2hp.Stop()
			p2hpOld, close2hpOld := testPeer(t, "r304b-p32-old:18888")
			defer close2hpOld()
			p2hpNew, close2hpNew := testPeer(t, "r304b-p32-new:18888")
			defer close2hpNew()
			ss2hp.mu.Lock()
			if !ss2hp.initSessionLocked(time.Now()) {
				ss2hp.mu.Unlock()
				t.Fatal("P3-2(2h-c2): init G failed")
			}
			ss2hp.addPeerStateLocked(p2hpOld)
			ss2hp.mu.Unlock()

			atImp2hp := make(chan struct{})
			relImp2hp := make(chan struct{})
			var imp2hpOnce sync.Once
			imp2hpHook := func() {
				imp2hpOnce.Do(func() {
					close(atImp2hp)
					<-relImp2hp
				})
			}
			ss2hp.testBeforeImportBatch.Store(&imp2hpHook)

			// Right before G's release classifies #5: advance head to #6 so #5 is no
			// longer the resident head, and fail canonical lookup for #5!
			var p32FaultSet atomic.Bool
			failCanon5 := func(key []byte) bool {
				return !fdb2hp.isStagedKey(key) && len(key) >= 8 && binary.BigEndian.Uint64(key[len(key)-8:]) == 5
			}
			beforeRel2hp := func() {
				if bc2hp.CurrentBlock().Number() == 5 && p32FaultSet.CompareAndSwap(false, true) {
					if err := bc2hp.InsertBlock(blk2hp6); err != nil {
						return
					}
					if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB2hp, blk2hp6.Number(), blk2hp6.Hash()); err != nil {
						return
					}
					fdb2hp.failGetFilter.Store(&failCanon5)
				}
			}
			ss2hp.testBeforeReleaseImporting.Store(&beforeRel2hp)
			drain2hpDone := make(chan struct{})
			var drain2hpStarted atomic.Bool
			defer func() {
				fdb2hp.failGetFilter.Store(nil)
				select {
				case <-relImp2hp:
				default:
					close(relImp2hp)
				}
				if drain2hpStarted.Load() {
					<-drain2hpDone
				}
				ss2hp.testBeforeImportBatch.Store(nil)
				ss2hp.testBeforeReleaseImporting.Store(nil)
			}()
			drain2hpStarted.Store(true)
			go func() {
				defer close(drain2hpDone)
				ss2hp.drainBufferedBlocks()
			}()
			select {
			case <-atImp2hp:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-2(2h-c2): timed out waiting for testBeforeImportBatch")
			}
			ss2hp.testBeforeImportBatch.Store(nil)

			ss2hp.PeerDisconnected(p2hpOld)
			ss2hp.mu.Lock()
			ok2hpH := ss2hp.initSessionLockedWithOptions(time.Now(), true)
			if ok2hpH {
				if ps, _ := ss2hp.addPeerStateLocked(p2hpNew); ps != nil {
					ps.chainRequested = true
				}
			}
			ss2hp.mu.Unlock()
			if !ok2hpH {
				t.Fatal("P3-2(2h-c2): init H failed")
			}

			close(relImp2hp)
			select {
			case <-drain2hpDone:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-2(2h-c2): timed out waiting for pass 1 while #5 unresolved")
			}
			ss2hp.testBeforeReleaseImporting.Store(nil)
			// Verify pass 1 saw maxCommittedNum==0, retained durable #5 & unresolved #5, and left sync stages at #4!
			if bc2hp.CurrentBlock().Number() != 6 {
				t.Fatalf("P3-2(2h-c2): expected head=6, got %d", bc2hp.CurrentBlock().Number())
			}
			if _, ok5p, err5p := rawdb.ReadSyncStagedBlockMetadata(baseDB2hp, 5); err5p != nil || !ok5p {
				t.Fatalf("P3-2(2h-c2): unresolved #5 should remain on disk on pass 1: ok=%v err=%v", ok5p, err5p)
			}
			ss2hp.stageDiskMu.Lock()
			unres5 := ss2hp.unresolvedHandoffDeleteCount
			hc5 := ss2hp.handoffCommittedNum
			ss2hp.stageDiskMu.Unlock()
			if unres5 != 1 || hc5 != 0 {
				t.Fatalf("P3-2(2h-c2): expected unresolved-only handoff (unres=1, target=0), got unres=%d target=%d", unres5, hc5)
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2hp, st)
				if errSt != nil || !okSt || row.BlockNum != 4 {
					t.Fatalf("P3-2(2h-c2): expected stage %s=#4 before recovery, got (%+v, ok=%v, err=%v)", st, row, okSt, errSt)
				}
			}

			// Clear #5 canonical lookup fault -> H's next drain deletes #5 AND promotes
			// #5 to advance all 4 sync diagnostic stages to hash-bound #5!
			fdb2hp.failGetFilter.Store(nil)
			ss2hp.drainBufferedBlocks()
			if _, ok5After, err5After := rawdb.ReadSyncStagedBlockMetadata(baseDB2hp, 5); err5After != nil || ok5After {
				t.Fatalf("P3-2(2h-c2): #5 remained on disk after recovery: ok=%v err=%v", ok5After, err5After)
			}
			ss2hp.stageDiskMu.Lock()
			unres5After := ss2hp.unresolvedHandoffDeleteCount
			need5After := ss2hp.handoffReconcileNeeded
			ss2hp.stageDiskMu.Unlock()
			if unres5After != 0 || need5After || ss2hp.pendingAsyncDeletesCount() != 0 {
				t.Fatalf("P3-2(2h-c2): post-promotion residual: unres=%d need=%v pending=%d",
					unres5After, need5After, ss2hp.pendingAsyncDeletesCount())
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2hp, st)
				if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk2hp5.Hash() {
					t.Fatalf("P3-2(2h-c2): unresolved-only promotion failed for stage %s = (%+v, ok=%v, err=%v), want hash-bound #5",
						st, row, okSt, errSt)
				}
			}

			// (3) P3-4(2h-c3): Unresolved-only diagnostic identity survives BOTH
			// inactive disconnect during off-lock release AND active staged-body
			// reset (deleteAllSyncBodiesForGen) + H2 startup cleanup!
			for _, inactiveDuringRelease := range []bool{true, false} {
				label34 := "inactive-release"
				if !inactiveDuringRelease {
					label34 = "active-then-reset"
				}
				baseDB34 := ethrawdb.NewMemoryDatabase()
				fdb34 := newFailingBatchDeleteDB(baseDB34)
				sdb34 := state.NewDatabase(fdb34)
				if _, _, err := core.SetupGenesisBlock(fdb34, genesis); err != nil {
					t.Fatalf("P3-4(%s): setup genesis: %v", label34, err)
				}
				bc34, err := core.NewBlockChain(fdb34, sdb34, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P3-4(%s): new blockchain: %v", label34, err)
				}
				defer func() { _ = bc34.Close() }()
				parent34 := bc34.CurrentBlock().Hash()
				var blk34Four *types.Block
				for n := int64(1); n <= 4; n++ {
					blk := stubBlock(n, parent34)
					if err := bc34.InsertBlock(blk); err != nil {
						t.Fatalf("P3-4(%s): insert #%d: %v", label34, n, err)
					}
					blk34Four = blk
					parent34 = blk.Hash()
				}
				if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB34, blk34Four.Number(), blk34Four.Hash()); err != nil {
					t.Fatalf("P3-4(%s): write canonical #4: %v", label34, err)
				}
				for _, st := range syncdl.SyncPipelineProgressStages() {
					if err := rawdb.WriteStageProgressWithHash(baseDB34, st, blk34Four.Number(), blk34Four.Hash()); err != nil {
						t.Fatalf("P3-4(%s): seed sync %s #4: %v", label34, st, err)
					}
				}
				blk34Five := stubBlock(5, parent34)
				blk34Six := stubBlock(6, blk34Five.Hash())
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB34, blk34Five, rawOf(t, blk34Five)); res.StageError != nil {
					t.Fatalf("P3-4(%s): stage #5: %v", label34, res.StageError)
				}
				h34 := NewTronHandler(bc34, txpool.New(), nil)
				defer h34.Stop()
				ss34 := NewSyncService(bc34, h34)
				h34.SetSyncService(ss34)
				defer ss34.Stop()
				p34Old, close34Old := testPeer(t, "r304b-p34-old-"+label34+":18888")
				defer close34Old()
				p34H1, close34H1 := testPeer(t, "r304b-p34-h1-"+label34+":18888")
				defer close34H1()
				p34H2, close34H2 := testPeer(t, "r304b-p34-h2-"+label34+":18888")
				defer close34H2()
				ss34.mu.Lock()
				if !ss34.initSessionLocked(time.Now()) {
					ss34.mu.Unlock()
					t.Fatalf("P3-4(%s): init G failed", label34)
				}
				ss34.addPeerStateLocked(p34Old)
				ss34.mu.Unlock()

				atImp34 := make(chan struct{})
				relImp34 := make(chan struct{})
				var imp34Once sync.Once
				imp34Hook := func() {
					imp34Once.Do(func() {
						close(atImp34)
						<-relImp34
					})
				}
				ss34.testBeforeImportBatch.Store(&imp34Hook)

				var fault34Set atomic.Bool
				failCanon34Five := func(key []byte) bool {
					return !fdb34.isStagedKey(key) && len(key) >= 8 && binary.BigEndian.Uint64(key[len(key)-8:]) == 5
				}
				beforeRel34 := func() {
					if bc34.CurrentBlock().Number() == 5 && fault34Set.CompareAndSwap(false, true) {
						if err := bc34.InsertBlock(blk34Six); err != nil {
							return
						}
						if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB34, blk34Six.Number(), blk34Six.Hash()); err != nil {
							return
						}
						fdb34.failGetFilter.Store(&failCanon34Five)
					}
				}
				ss34.testBeforeReleaseImporting.Store(&beforeRel34)
				var offLockDisc34 atomic.Bool
				if inactiveDuringRelease {
					offLock34 := func() {
						if offLockDisc34.CompareAndSwap(false, true) {
							ss34.PeerDisconnected(p34H1)
						}
					}
					ss34.testDuringSupersededReleaseOffLock.Store(&offLock34)
				}
				drain34Done := make(chan struct{})
				var drain34Started atomic.Bool
				defer func() {
					fdb34.failGetFilter.Store(nil)
					select {
					case <-relImp34:
					default:
						close(relImp34)
					}
					if drain34Started.Load() {
						<-drain34Done
					}
					ss34.testBeforeImportBatch.Store(nil)
					ss34.testBeforeReleaseImporting.Store(nil)
					ss34.testDuringSupersededReleaseOffLock.Store(nil)
				}()
				drain34Started.Store(true)
				go func() {
					defer close(drain34Done)
					ss34.drainBufferedBlocks()
				}()
				select {
				case <-atImp34:
				case <-time.After(3 * time.Second):
					t.Fatalf("P3-4(%s): timed out waiting for testBeforeImportBatch", label34)
				}
				ss34.testBeforeImportBatch.Store(nil)

				allowSync34 := func(_ *p2p.Peer, _ byte, _ []byte) bool { return true }
				prevSend34 := testPeerTrySendHook.Swap(&allowSync34)
				ss34.PeerDisconnected(p34Old)
				ss34.mu.Lock()
				ok34H1 := ss34.initSessionLockedWithOptions(time.Now(), true)
				if ok34H1 {
					if ps, _ := ss34.addPeerStateLocked(p34H1); ps != nil {
						ps.chainRequested = true
					}
				}
				ss34.mu.Unlock()
				if !ok34H1 {
					testPeerTrySendHook.Store(prevSend34)
					t.Fatalf("P3-4(%s): init H1 failed", label34)
				}
				ss34.sendSyncBlockChain(p34H1)
				close(relImp34)
				select {
				case <-drain34Done:
				case <-time.After(3 * time.Second):
					testPeerTrySendHook.Store(prevSend34)
					t.Fatalf("P3-4(%s): timed out waiting for superseded release", label34)
				}
				ss34.testBeforeReleaseImporting.Store(nil)
				ss34.testDuringSupersededReleaseOffLock.Store(nil)

				if inactiveDuringRelease {
					if !offLockDisc34.Load() {
						testPeerTrySendHook.Store(prevSend34)
						t.Fatalf("P3-10(2h-c3/%s): off-lock disconnect hook did not execute!", label34)
					}
				} else {
					// P3-10: verify exact queued-before-reset state while H1 is active!
					ss34.stageDiskMu.Lock()
					prePend34 := ss34.pendingAsyncDeleteCount
					preUnres34 := ss34.unresolvedHandoffDeleteCount
					preDiagHash34, preHasDiag34 := ss34.handoffUnresolvedDiag[5]
					ss34.stageDiskMu.Unlock()
					if !ss34.IsSyncing() || prePend34 != 1 || preUnres34 != 1 || !preHasDiag34 || preDiagHash34 != blk34Five.Hash() {
						testPeerTrySendHook.Store(prevSend34)
						t.Fatalf("P3-10(2h-c3/%s): expected active queued state before reset: syncing=%v pend=%d unres=%d hasDiag=%v",
							label34, ss34.IsSyncing(), prePend34, preUnres34, preHasDiag34)
					}
					// Active H1 queued unresolved #5, then loses its last peer & runs
					// deleteAllSyncBodiesForGen while lookup #5 is STILL failing!
					ss34.PeerDisconnected(p34H1)
				}
				ss34.stageDiskMu.Lock()
				diagHash34, hasDiag34 := ss34.handoffUnresolvedDiag[5]
				ss34.stageDiskMu.Unlock()
				if !hasDiag34 || diagHash34 != blk34Five.Hash() || ss34.IsSyncing() {
					testPeerTrySendHook.Store(prevSend34)
					t.Fatalf("P3-4(%s): unresolved diag #5 lost across failover/reset! has=%v hash=%x syncing=%v",
						label34, hasDiag34, diagHash34, ss34.IsSyncing())
				}

				var h2ReconciledWhileFaulting chan struct{}
				var h2ReconcileOnce sync.Once
				if inactiveDuringRelease {
					// Lookup recovers BEFORE H2 starts: initSessionLockedWithOptions
					// revalidates & promotes #5, StartSyncWithReason wakes worker!
					fdb34.failGetFilter.Store(nil)
				} else {
					// P3-10: deterministic barrier proving H2 attempted reconciliation
					// while lookup #5 was STILL failing before clearing the fault!
					h2ReconciledWhileFaulting = make(chan struct{})
					recBarrier34 := func() {
						h2ReconcileOnce.Do(func() {
							close(h2ReconciledWhileFaulting)
						})
					}
					ss34.testAfterHandoffReconcile.Store(&recBarrier34)
				}
				h34.mu.Lock()
				h34.peers[p34H2.ID()] = &peerState{peer: p34H2, connState: peerStateHandshaked, headNum: 20}
				h34.mu.Unlock()
				ss34.Start()
				ss34.StartSyncWithReason(p34H2, "r16-p34-"+label34)
				if !inactiveDuringRelease {
					select {
					case <-h2ReconciledWhileFaulting:
					case <-time.After(3 * time.Second):
						ss34.testAfterHandoffReconcile.Store(nil)
						testPeerTrySendHook.Store(prevSend34)
						t.Fatalf("P3-10(2h-c3/%s): timed out waiting for H2 reconciliation attempt while fault active", label34)
					}
					ss34.testAfterHandoffReconcile.Store(nil)
					// Fault was active during H2's first reconciliation attempt -> #5 diag MUST still be retained!
					ss34.stageDiskMu.Lock()
					_, stillDiagDuringFault := ss34.handoffUnresolvedDiag[5]
					ss34.stageDiskMu.Unlock()
					if !stillDiagDuringFault {
						testPeerTrySendHook.Store(prevSend34)
						t.Fatalf("P3-10(2h-c3/%s): unresolved diag #5 disappeared during faulted H2 pass!", label34)
					}
					fdb34.failGetFilter.Store(nil)
					ss34.triggerDrain()
				}
				deadline34 := time.Now().Add(3 * time.Second)
				for {
					allAt5 := true
					for _, st := range syncdl.SyncPipelineProgressStages() {
						row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB34, st)
						if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk34Five.Hash() {
							allAt5 = false
							break
						}
					}
					if allAt5 {
						break
					}
					if time.Now().After(deadline34) {
						testPeerTrySendHook.Store(prevSend34)
						t.Fatalf("P3-4(%s): H2 did not automatically converge all 4 sync stages to #5!", label34)
					}
					time.Sleep(10 * time.Millisecond)
				}
				testPeerTrySendHook.Store(prevSend34)
			}
		}

		// (2h-d) P2-2: Hard preservation uniformity for owned committed #105!
		// After H's initial SYNC_BLOCK_CHAIN dispatch clears deferred preservation
		// (owner.preserved == false, preserveStagedOnStop == false), if a real
		// body-staging failure invokes pauseSyncLocked inside testAfterSplitAsyncDeletes
		// while a live drain is active (so pendingAsyncDeleteEpoch stays unchanged),
		// flushPendingAsyncStagedDeletesForEpoch MUST protect owned #105 uniformly!
		{
			baseDB2hd := ethrawdb.NewMemoryDatabase()
			fdb2hd := newFailingBatchDeleteDB(baseDB2hd)
			sdb2hd := state.NewDatabase(fdb2hd)
			if _, _, err := core.SetupGenesisBlock(fdb2hd, genesis); err != nil {
				t.Fatalf("P2-2(2h-d): setup genesis: %v", err)
			}
			bc2hd, err := core.NewBlockChain(fdb2hd, sdb2hd, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P2-2(2h-d): new blockchain: %v", err)
			}
			defer func() { _ = bc2hd.Close() }()
			parent2hd := bc2hd.CurrentBlock().Hash()
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2hd)
				if err := bc2hd.InsertBlock(blk); err != nil {
					t.Fatalf("P2-2(2h-d): insert #%d: %v", n, err)
				}
				parent2hd = blk.Hash()
			}
			blk2hd5 := stubBlock(5, parent2hd)
			blk2hd6 := stubBlock(6, blk2hd5.Hash())
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hd, blk2hd5, rawOf(t, blk2hd5)); res.StageError != nil {
				t.Fatalf("P2-2(2h-d): stage #5: %v", res.StageError)
			}

			h2hd := NewTronHandler(bc2hd, txpool.New(), nil)
			defer h2hd.Stop()
			ss2hd := NewSyncService(bc2hd, h2hd)
			h2hd.SetSyncService(ss2hd)
			defer ss2hd.Stop()
			p2hd, close2hd := testPeer(t, "r304b-p22-pause:18888")
			defer close2hd()

			// Allow initial SYNC_BLOCK_CHAIN dispatch to succeed so deferred
			// recovery preservation genuinely clears owner.preserved -> false!
			allowSyncChain2hd := func(_ *p2p.Peer, _ byte, _ []byte) bool { return true }
			prevHook2hd := testPeerTrySendHook.Swap(&allowSyncChain2hd)
			defer testPeerTrySendHook.Store(prevHook2hd)

			// Start H at head #4 with deferClearPreserve=true: restores #5 with
			// stagedDiskOwner[5].preserved == true and preserveStagedOnStop == true!
			ss2hd.mu.Lock()
			if !ss2hd.initSessionLockedWithOptions(time.Now(), true) {
				ss2hd.mu.Unlock()
				t.Fatal("P2-2(2h-d): init H failed")
			}
			ps2hd, _ := ss2hd.addPeerStateLocked(p2hd)
			if ps2hd == nil {
				ss2hd.mu.Unlock()
				t.Fatal("P2-2(2h-d): addPeerStateLocked failed")
			}
			ps2hd.chainRequested = true
			ss2hd.stageDiskMu.Lock()
			own5PreDispatch, hasOwn5Pre := ss2hd.stagedDiskOwner[5]
			ss2hd.stageDiskMu.Unlock()
			ss2hd.mu.Unlock()
			if !hasOwn5Pre || !own5PreDispatch.preserved || !ss2hd.preserveStagedOnStop.Load() {
				t.Fatalf("P2-2(2h-d): expected deferred recovery preservation on #5 before dispatch: has=%v preserved=%v flag=%v",
					hasOwn5Pre, own5PreDispatch.preserved, ss2hd.preserveStagedOnStop.Load())
			}

			// Commit #5 canonically, then dispatch H's initial SYNC_BLOCK_CHAIN so
			// production code clears owner.preserved -> false and preserveStagedOnStop -> false!
			if err := bc2hd.InsertBlock(blk2hd5); err != nil {
				t.Fatalf("P2-2(2h-d): commit #5: %v", err)
			}
			ss2hd.sendSyncBlockChain(p2hd)

			// Remove #5 from H's in-memory blockBuffer so drainLoop hits EmptyDrain
			// and flushes pendingAsyncDeletes[{5, blk2hd5.Hash()}] directly!
			ss2hd.mu.Lock()
			delete(ss2hd.blockBuffer, 5)
			delete(ss2hd.bufferedHash, blk2hd5.Hash())
			ss2hd.mu.Unlock()

			// Verify initial dispatch cleared owner.preserved AND preserveStagedOnStop!
			ss2hd.stageDiskMu.Lock()
			own5Before := ss2hd.stagedDiskOwner[5]
			epochBefore := ss2hd.pendingAsyncDeleteEpoch
			ss2hd.mergePendingAsyncDeletesLocked([]rawdb.SyncStagedBlockDelete{{Number: 5, Hash: blk2hd5.Hash()}})
			ss2hd.stageDiskMu.Unlock()
			if own5Before.preserved || ss2hd.preserveStagedOnStop.Load() {
				t.Fatalf("P2-2(2h-d): expected initial dispatch to clear preservation, got owner.preserved=%v preserveStagedOnStop=%v",
					own5Before.preserved, ss2hd.preserveStagedOnStop.Load())
			}

			// Prepare a real in-flight fetch for #6 so HandleBlock inside
			// testAfterSplitAsyncDeletes hits a real staging DB write failure -> pauseSyncLocked!
			ss2hd.mu.Lock()
			ss2hd.requested[blk2hd6.Hash()] = p2hd.ID()
			if ps := ss2hd.peers[p2hd.ID()]; ps != nil {
				ps.inflight = 1
				ps.pending = map[tcommon.Hash]uint64{blk2hd6.Hash(): 6}
				ps.pendingIDs = map[tcommon.Hash]types.BlockID{blk2hd6.Hash(): blk2hd6.ID()}
			}
			ss2hd.inflight = 1
			ss2hd.mu.Unlock()

			raw6 := rawOf(t, blk2hd6)
			var pauseTriggered atomic.Bool
			afterSplitHook2hd := func() {
				if pauseTriggered.CompareAndSwap(false, true) {
					failStaged6 := func(key []byte) bool { return fdb2hd.isStagedKey(key) }
					fdb2hd.failPutFilter.Store(&failStaged6)
					_ = ss2hd.HandleBlock(p2hd, blk2hd6, raw6)
					fdb2hd.failPutFilter.Store(nil)
				}
			}
			ss2hd.testAfterSplitAsyncDeletes.Store(&afterSplitHook2hd)
			defer ss2hd.testAfterSplitAsyncDeletes.Store(nil)

			// Run live drainBufferedBlocks() so ss2hd.draining == true (doReset keeps
			// pendingAsyncDeleteEpoch unchanged when pauseSyncLocked fires mid-flush!).
			ss2hd.drainBufferedBlocks()

			ss2hd.stageDiskMu.Lock()
			epochAfter := ss2hd.pendingAsyncDeleteEpoch
			own5After, hasOwn5After := ss2hd.stagedDiskOwner[5]
			ss2hd.stageDiskMu.Unlock()
			if !pauseTriggered.Load() || !ss2hd.IsPaused() {
				t.Fatalf("P2-2(2h-d): expected real staging failure to pause sync: triggered=%v paused=%v",
					pauseTriggered.Load(), ss2hd.IsPaused())
			}
			if epochAfter != epochBefore {
				t.Fatalf("P2-2(2h-d): expected epoch unchanged during active drain pause (got %d != %d)", epochAfter, epochBefore)
			}
			if _, ok5Disk, err5Disk := rawdb.ReadSyncStagedBlockMetadata(baseDB2hd, 5); err5Disk != nil || !ok5Disk {
				t.Fatalf("P2-2(2h-d): owned committed #5 was deleted while hardPreserving==true after pauseSyncLocked! ok=%v err=%v", ok5Disk, err5Disk)
			}
			if !hasOwn5After || own5After.hash != blk2hd5.Hash() {
				t.Fatalf("P2-2(2h-d): owned #5 metadata cleared under hard pause: hasOwn=%v owner=%+v", hasOwn5After, own5After)
			}
		}

		// (2h-e) P2-2 + P3-8: Validated stale-body deletion in deletePrunedStagedBodies
		// MUST respect hard preservation activated between off-lock canonical
		// classification and stageDiskMu acquisition (before sessionGen advances)
		// AFTER initial SYNC_BLOCK_CHAIN dispatch genuinely cleared owner.preserved
		// & preserveStagedOnStop! Also run an identical unpaused control proving #5
		// IS deleted without pause.
		for _, injectPause := range []bool{true, false} {
			mode2he := "paused"
			if !injectPause {
				mode2he = "unpaused-control"
			}
			baseDB2he := ethrawdb.NewMemoryDatabase()
			sdb2he := state.NewDatabase(baseDB2he)
			if _, _, err := core.SetupGenesisBlock(baseDB2he, genesis); err != nil {
				t.Fatalf("P2-2(2h-e/%s): setup genesis: %v", mode2he, err)
			}
			bc2he, err := core.NewBlockChain(baseDB2he, sdb2he, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P2-2(2h-e/%s): new blockchain: %v", mode2he, err)
			}
			defer func() { _ = bc2he.Close() }()
			parent2he := bc2he.CurrentBlock().Hash()
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2he)
				if err := bc2he.InsertBlock(blk); err != nil {
					t.Fatalf("P2-2(2h-e/%s): insert #%d: %v", mode2he, n, err)
				}
				parent2he = blk.Hash()
			}
			blk2he5 := stubBlock(5, parent2he)
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2he, blk2he5, rawOf(t, blk2he5)); res.StageError != nil {
				t.Fatalf("P2-2(2h-e/%s): stage #5: %v", mode2he, res.StageError)
			}
			ss2he := NewSyncService(bc2he, nil)
			defer ss2he.Stop()
			p2he, close2he := testPeer(t, "r304b-p22-stale-"+mode2he+":18888")
			defer close2he()
			var syncDispatched2he atomic.Int32
			allowSync2he := func(_ *p2p.Peer, code byte, _ []byte) bool {
				if code == p2p.MsgSyncBlockChain {
					syncDispatched2he.Add(1)
				}
				return true
			}
			prevSend2he := testPeerTrySendHook.Swap(&allowSync2he)
			ss2he.mu.Lock()
			if !ss2he.initSessionLockedWithOptions(time.Now(), true) {
				ss2he.mu.Unlock()
				testPeerTrySendHook.Store(prevSend2he)
				t.Fatalf("P2-2(2h-e/%s): init H failed", mode2he)
			}
			// P3-8: arm ps.chainRequested = true so sendSyncBlockChain actually
			// dispatches SYNC_BLOCK_CHAIN and clears owner.preserved & preserveStagedOnStop!
			ps2he, _ := ss2he.addPeerStateLocked(p2he)
			if ps2he != nil {
				ps2he.chainRequested = true
			}
			gen2he := ss2he.sessionGen
			ss2he.mu.Unlock()
			ss2he.sendSyncBlockChain(p2he)
			testPeerTrySendHook.Store(prevSend2he)

			// P3-8: strictly assert dispatch occurred and preservation cleared BEFORE pause!
			ss2he.mu.Lock()
			initReq2he := ps2he != nil && ps2he.initialSyncRequested
			ss2he.stageDiskMu.Lock()
			own5Pre, hasOwn5Pre := ss2he.stagedDiskOwner[5]
			ss2he.stageDiskMu.Unlock()
			ss2he.mu.Unlock()
			if syncDispatched2he.Load() != 1 || !initReq2he || ss2he.preserveStagedOnStop.Load() || !hasOwn5Pre || own5Pre.preserved {
				t.Fatalf("P3-8(2h-e/%s): initial dispatch did not clear preservation! sent=%d initReq=%v preserveStop=%v hasOwn=%v ownPreserved=%v",
					mode2he, syncDispatched2he.Load(), initReq2he, ss2he.preserveStagedOnStop.Load(), hasOwn5Pre, own5Pre.preserved)
			}

			// Advance canonical head to #5 so #5 becomes a VALIDATED stale row!
			if err := bc2he.InsertBlock(blk2he5); err != nil {
				t.Fatalf("P2-2(2h-e/%s): insert canonical #5: %v", mode2he, err)
			}
			ss2he.mu.Lock()
			prunedN, pruned2he := ss2he.pruneStaleBlockBufferLocked(5, time.Now(), true)
			ss2he.mu.Unlock()
			if prunedN != 1 || len(pruned2he) != 1 || pruned2he[0].Number != 5 {
				t.Fatalf("P2-2(2h-e/%s): expected 1 pruned stale row #5, got count=%d items=%+v", mode2he, prunedN, pruned2he)
			}

			if injectPause {
				// Activate hard pause (pause.Enter BEFORE doReset advances sessionGen!)
				// between off-lock canonical classification and stageDiskMu deletion!
				var pausedBetween atomic.Bool
				afterClassifyHook := func() {
					if pausedBetween.CompareAndSwap(false, true) {
						ss2he.pause.Enter(5, errors.New("r16-p22-pause-before-reset"))
					}
				}
				ss2he.testAfterPrunedStaleClassify.Store(&afterClassifyHook)
				ss2he.deletePrunedStagedBodies(pruned2he, 5, gen2he)
				ss2he.testAfterPrunedStaleClassify.Store(nil)
				if !pausedBetween.Load() || !ss2he.pause.Paused() {
					t.Fatalf("P2-2(2h-e/%s): hook did not activate pause: ran=%v paused=%v", mode2he, pausedBetween.Load(), ss2he.pause.Paused())
				}
				if _, ok5Disk, err5Disk := rawdb.ReadSyncStagedBlockMetadata(baseDB2he, 5); err5Disk != nil || !ok5Disk {
					t.Fatalf("P2-2(2h-e/%s): validated stale #5 was deleted after hard pause activated before sessionGen bumped! ok=%v err=%v", mode2he, ok5Disk, err5Disk)
				}
			} else {
				ss2he.deletePrunedStagedBodies(pruned2he, 5, gen2he)
				if _, ok5Disk, err5Disk := rawdb.ReadSyncStagedBlockMetadata(baseDB2he, 5); err5Disk != nil || ok5Disk {
					t.Fatalf("P3-8(2h-e/%s): unpaused control expected validated stale #5 deleted, got ok=%v err=%v", mode2he, ok5Disk, err5Disk)
				}
			}
		}

		// (2h-f) P3-3: Ordinary stale-buffer lookup failure MUST NOT falsely advance
		// sync-import diagnostics (fromSupersededImport == false), while upgrading
		// to true on a superseded import preserves promotion!
		{
			baseDB2hf := ethrawdb.NewMemoryDatabase()
			fdb2hf := newFailingBatchDeleteDB(baseDB2hf)
			sdb2hf := state.NewDatabase(fdb2hf)
			if _, _, err := core.SetupGenesisBlock(fdb2hf, genesis); err != nil {
				t.Fatalf("P3-3(2h-f): setup genesis: %v", err)
			}
			bc2hf, err := core.NewBlockChain(fdb2hf, sdb2hf, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P3-3(2h-f): new blockchain: %v", err)
			}
			defer func() { _ = bc2hf.Close() }()
			parent2hf := bc2hf.CurrentBlock().Hash()
			var blk2hf4 *types.Block
			for n := int64(1); n <= 4; n++ {
				blk := stubBlock(n, parent2hf)
				if err := bc2hf.InsertBlock(blk); err != nil {
					t.Fatalf("P3-3(2h-f): insert #%d: %v", n, err)
				}
				blk2hf4 = blk
				parent2hf = blk.Hash()
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				if err := rawdb.WriteStageProgressWithHash(baseDB2hf, st, blk2hf4.Number(), blk2hf4.Hash()); err != nil {
					t.Fatalf("P3-3(2h-f): seed sync %s #4: %v", st, err)
				}
			}
			blk2hf5 := stubBlock(5, parent2hf)
			blk2hf6 := stubBlock(6, blk2hf5.Hash())
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hf, blk2hf5, rawOf(t, blk2hf5)); res.StageError != nil {
				t.Fatalf("P3-3(2h-f): stage #5: %v", res.StageError)
			}
			ss2hf := NewSyncService(bc2hf, nil)
			defer ss2hf.Stop()
			ss2hf.mu.Lock()
			if !ss2hf.initSessionLocked(time.Now()) {
				ss2hf.mu.Unlock()
				t.Fatal("P3-3(2h-f): init failed")
			}
			gen2hf := ss2hf.sessionGen
			ss2hf.mu.Unlock()

			// Independent gossip inserts #5 and #6 (downloader NEVER imported #5!).
			if err := bc2hf.InsertBlock(blk2hf5); err != nil {
				t.Fatalf("P3-3(2h-f): gossip insert #5: %v", err)
			}
			if err := bc2hf.InsertBlock(blk2hf6); err != nil {
				t.Fatalf("P3-3(2h-f): gossip insert #6: %v", err)
			}
			if err := rawdb.WriteCanonicalStageProgressWithHash(baseDB2hf, blk2hf6.Number(), blk2hf6.Hash()); err != nil {
				t.Fatalf("P3-3(2h-f): canonical #6: %v", err)
			}

			// Transient lookup failure on #5 during ordinary stale-buffer pruning!
			failCanon2hf5 := func(key []byte) bool {
				return !fdb2hf.isStagedKey(key) && len(key) >= 8 && binary.BigEndian.Uint64(key[len(key)-8:]) == 5
			}
			fdb2hf.failGetFilter.Store(&failCanon2hf5)
			ss2hf.mu.Lock()
			_, pruned2hf := ss2hf.pruneStaleBlockBufferLocked(6, time.Now(), true)
			ss2hf.mu.Unlock()
			ss2hf.deletePrunedStagedBodies(pruned2hf, 6, gen2hf)
			ss2hf.stageDiskMu.Lock()
			fromSup2hf, hasFromSup2hf := ss2hf.unresolvedHandoffDeletes[5][blk2hf5.Hash()]
			unresCnt2hf := ss2hf.unresolvedHandoffDeleteCount
			ss2hf.stageDiskMu.Unlock()
			if unresCnt2hf != 1 || !hasFromSup2hf || fromSup2hf {
				fdb2hf.failGetFilter.Store(nil)
				t.Fatalf("P3-3/P3-10(2h-f): expected ordinary stale entry (cnt=1, has=true, fromSuperseded=false), got cnt=%d has=%v fromSup=%v",
					unresCnt2hf, hasFromSup2hf, fromSup2hf)
			}
			// Lookup recovers -> flush deletes durable #5, MUST NOT promote diagnostics!
			fdb2hf.failGetFilter.Store(nil)
			ss2hf.flushPendingAsyncStagedDeletes(nil, true)
			if _, ok5Disk, err5Disk := rawdb.ReadSyncStagedBlockMetadata(baseDB2hf, 5); err5Disk != nil || ok5Disk {
				t.Fatalf("P3-3(2h-f): expected durable #5 deleted on recovery: ok=%v err=%v", ok5Disk, err5Disk)
			}
			ss2hf.stageDiskMu.Lock()
			promoted2hf := ss2hf.handoffCommittedNum
			need2hf := ss2hf.handoffReconcileNeeded
			ss2hf.stageDiskMu.Unlock()
			if promoted2hf != 0 || need2hf {
				t.Fatalf("P3-3(2h-f): ordinary stale-buffer row falsely promoted sync diagnostics! target=%d need=%v", promoted2hf, need2hf)
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2hf, st)
				if errSt != nil || !okSt || row.BlockNum != 4 {
					t.Fatalf("P3-3(2h-f): sync stage %s moved from #4: (%+v, ok=%v, err=%v)", st, row, okSt, errSt)
				}
			}
			// P3-10: End-to-end false -> true upgrade through real superseded
			// release + flush + reconcileHandoffForEpoch promotion!
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hf, blk2hf5, rawOf(t, blk2hf5)); res.StageError != nil {
				t.Fatalf("P3-10(2h-f): restage #5 for upgrade: %v", res.StageError)
			}
			fdb2hf.failGetFilter.Store(&failCanon2hf5)
			ss2hf.deletePrunedStagedBodies([]rawdb.SyncStagedBlockDelete{{Number: 5, Hash: blk2hf5.Hash()}}, 6, gen2hf)
			ss2hf.stageDiskMu.Lock()
			preUpVal, preUpHas := ss2hf.unresolvedHandoffDeletes[5][blk2hf5.Hash()]
			ss2hf.stageDiskMu.Unlock()
			if !preUpHas || preUpVal {
				fdb2hf.failGetFilter.Store(nil)
				t.Fatalf("P3-10(2h-f): expected pre-upgrade ordinary entry (has=true, false), got has=%v val=%v", preUpHas, preUpVal)
			}
			// Superseded drain (old session gen2hf finishing after replacement session gen2hf+1 took over)
			// releases #5 while lookup STILL fails -> upgrades false -> true!
			ss2hf.mu.Lock()
			ss2hf.sessionGen = gen2hf + 1
			ss2hf.sessionGenAtomic.Store(gen2hf + 1)
			ss2hf.importingHash = map[tcommon.Hash]uint64{blk2hf5.Hash(): 5}
			ss2hf.mu.Unlock()
			ss2hf.releaseImportingBlocksForDrain(gen2hf, 0, false)
			ss2hf.stageDiskMu.Lock()
			postUpVal, postUpHas := ss2hf.unresolvedHandoffDeletes[5][blk2hf5.Hash()]
			ss2hf.stageDiskMu.Unlock()
			if !postUpHas || !postUpVal {
				fdb2hf.failGetFilter.Store(nil)
				t.Fatalf("P3-10(2h-f): superseded release did not upgrade false -> true! has=%v val=%v", postUpHas, postUpVal)
			}
			// Clear fault -> flush promotes #5 and reconciliation advances all 4 sync stages to #5!
			fdb2hf.failGetFilter.Store(nil)
			ss2hf.flushPendingAsyncStagedDeletes(nil, true)
			ss2hf.stageDiskMu.Lock()
			ep2hf := ss2hf.pendingAsyncDeleteEpoch
			promAfterUp := ss2hf.handoffCommittedNum
			ss2hf.stageDiskMu.Unlock()
			if promAfterUp != 5 {
				t.Fatalf("P3-10(2h-f): upgraded entry did not promote target #5 on flush, got %d", promAfterUp)
			}
			if pausedUp, retryUp := ss2hf.reconcileHandoffForEpoch(ep2hf, true); pausedUp || retryUp {
				t.Fatalf("P3-10(2h-f): reconciliation after upgrade failed: paused=%v retry=%v", pausedUp, retryUp)
			}
			for _, st := range syncdl.SyncPipelineProgressStages() {
				row, okSt, errSt := rawdb.ReadStageProgressRow(baseDB2hf, st)
				if errSt != nil || !okSt || !row.HasBlockHash || row.BlockNum != 5 || row.BlockHash != blk2hf5.Hash() {
					t.Fatalf("P3-10(2h-f): sync stage %s = (%+v, ok=%v, err=%v), want hash-bound #5 after upgrade promotion", st, row, okSt, errSt)
				}
			}
		}

		// (2h-g) P3-6: Stale-candidate admission strictly enforces maxPendingAsyncStagedDeletes
		// (NEVER exceeds 8,192), keeps unresolvedHandoffDeletes a strict subset of
		// pendingAsyncDeletes, preserves excess durable rows on disk, and pauses sync!
		{
			baseDB2hg := ethrawdb.NewMemoryDatabase()
			fdb2hg := newFailingBatchDeleteDB(baseDB2hg)
			sdb2hg := state.NewDatabase(fdb2hg)
			if _, _, err := core.SetupGenesisBlock(fdb2hg, genesis); err != nil {
				t.Fatalf("P3-6(2h-g): setup genesis: %v", err)
			}
			bc2hg, err := core.NewBlockChain(fdb2hg, sdb2hg, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P3-6(2h-g): new blockchain: %v", err)
			}
			defer func() { _ = bc2hg.Close() }()
			parent2hg := bc2hg.CurrentBlock().Hash()
			var blk2hg5, blk2hg6 *types.Block
			for n := int64(1); n <= 7; n++ {
				blk := stubBlock(n, parent2hg)
				if err := bc2hg.InsertBlock(blk); err != nil {
					t.Fatalf("P3-6(2h-g): insert #%d: %v", n, err)
				}
				if n == 5 {
					blk2hg5 = blk
				} else if n == 6 {
					blk2hg6 = blk
				}
				parent2hg = blk.Hash()
			}
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hg, blk2hg5, rawOf(t, blk2hg5)); res.StageError != nil {
				t.Fatalf("P3-6(2h-g): stage #5: %v", res.StageError)
			}
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hg, blk2hg6, rawOf(t, blk2hg6)); res.StageError != nil {
				t.Fatalf("P3-6(2h-g): stage #6: %v", res.StageError)
			}
			ss2hg := NewSyncService(bc2hg, nil)
			defer ss2hg.Stop()
			ss2hg.mu.Lock()
			if !ss2hg.initSessionLocked(time.Now()) {
				ss2hg.mu.Unlock()
				t.Fatal("P3-6(2h-g): init failed")
			}
			gen2hg := ss2hg.sessionGen
			ss2hg.mu.Unlock()
			// Restage #5 and #6 after initSessionLocked (which pruned through head #7)
			// so durable rows exist on disk when deletePrunedStagedBodies runs!
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hg, blk2hg5, rawOf(t, blk2hg5)); res.StageError != nil {
				t.Fatalf("P3-6(2h-g): restage #5: %v", res.StageError)
			}
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hg, blk2hg6, rawOf(t, blk2hg6)); res.StageError != nil {
				t.Fatalf("P3-6(2h-g): restage #6: %v", res.StageError)
			}
			seedCapMinus1 := make([]rawdb.SyncStagedBlockDelete, maxPendingAsyncStagedDeletes-1)
			for i := range seedCapMinus1 {
				var h tcommon.Hash
				h[0] = byte(i >> 8)
				h[1] = byte(i)
				h[2] = 0x7c
				seedCapMinus1[i] = rawdb.SyncStagedBlockDelete{Number: uint64(5000 + i), Hash: h}
			}
			ss2hg.stageDiskMu.Lock()
			ss2hg.mergePendingAsyncDeletesLocked(seedCapMinus1)
			ss2hg.stageDiskMu.Unlock()

			fail5And6 := func(key []byte) bool {
				if fdb2hg.isStagedKey(key) || len(key) < 8 {
					return false
				}
				num := binary.BigEndian.Uint64(key[len(key)-8:])
				return num == 5 || num == 6
			}
			fdb2hg.failGetFilter.Store(&fail5And6)
			ss2hg.deletePrunedStagedBodies([]rawdb.SyncStagedBlockDelete{
				{Number: 5, Hash: blk2hg5.Hash()},
				{Number: 6, Hash: blk2hg6.Hash()},
			}, 7, gen2hg)
			fdb2hg.failGetFilter.Store(nil)

			ss2hg.stageDiskMu.Lock()
			pendCnt2hg := ss2hg.pendingAsyncDeleteCount
			unresCnt2hg := ss2hg.unresolvedHandoffDeleteCount
			subsetOK := true
			for num, hashes := range ss2hg.unresolvedHandoffDeletes {
				for h := range hashes {
					if ss2hg.pendingAsyncDeletes[num] == nil {
						subsetOK = false
					} else if _, ok := ss2hg.pendingAsyncDeletes[num][h]; !ok {
						subsetOK = false
					}
				}
			}
			// Also verify an existing duplicate key at full cap consumes 0 new slots!
			dupAdmitted, dupCapHit := ss2hg.tryEnqueuePendingAsyncDeleteLocked(seedCapMinus1[0])
			pendCntAfterDup := ss2hg.pendingAsyncDeleteCount
			ss2hg.stageDiskMu.Unlock()

			if pendCnt2hg != maxPendingAsyncStagedDeletes || pendCntAfterDup != maxPendingAsyncStagedDeletes {
				t.Fatalf("P3-6(2h-g): pendingAsyncDeleteCount exceeded cap! got=%d afterDup=%d want=%d",
					pendCnt2hg, pendCntAfterDup, maxPendingAsyncStagedDeletes)
			}
			if !dupAdmitted || dupCapHit {
				t.Fatalf("P3-6(2h-g): existing key at cap should take 0 slots: admitted=%v capHit=%v", dupAdmitted, dupCapHit)
			}
			if unresCnt2hg != 1 || !subsetOK {
				t.Fatalf("P3-6(2h-g): unresolvedHandoffDeletes diverged from pendingAsyncDeletes: unres=%d subsetOK=%v", unresCnt2hg, subsetOK)
			}
			if !ss2hg.IsPaused() || ss2hg.IsSyncing() || !ss2hg.preserveStagedOnStop.Load() {
				t.Fatalf("P3-6(2h-g): overflow did not pause sync preserving staged rows: paused=%v syncing=%v preserve=%v",
					ss2hg.IsPaused(), ss2hg.IsSyncing(), ss2hg.preserveStagedOnStop.Load())
			}
			for _, num := range []uint64{5, 6} {
				if _, okDisk, errDisk := rawdb.ReadSyncStagedBlockMetadata(baseDB2hg, num); errDisk != nil || !okDisk {
					t.Fatalf("P3-6(2h-g): durable #%d was lost under overflow! ok=%v err=%v", num, okDisk, errDisk)
				}
			}
		}

		// (2h-h) P3-5 + P3-6 R16:
		// (1) Concurrent flush split keeps ALL in-flight candidates accounted in
		//     pendingAsyncDeletes (never dropping count to 0 while off-lock!) so
		//     concurrent stale-prune respects the unified 8,192 budget and
		//     unresolvedHandoffDeletes ⊆ pendingAsyncDeletes holds at every instant.
		// (2) When the flush finishes and frees capacity BEFORE deletePrunedStagedBodies
		//     reacquires ss.mu -> stageDiskMu, overflow revalidation re-admits rejected
		//     unresolved #6 AND deletes skipped validated #4 (zero lost work, no pause!).
		// (3) Single-key removePendingAsyncDeleteLocked & removePendingAsyncDeleteByNumLocked
		//     symmetrically remove unresolvedHandoffDeletes entries (zero orphans).
		{
			baseDB2hh := ethrawdb.NewMemoryDatabase()
			fdb2hh := newFailingBatchDeleteDB(baseDB2hh)
			sdb2hh := state.NewDatabase(fdb2hh)
			if _, _, err := core.SetupGenesisBlock(fdb2hh, genesis); err != nil {
				t.Fatalf("P3-5/P3-6(2h-h): setup genesis: %v", err)
			}
			bc2hh, err := core.NewBlockChain(fdb2hh, sdb2hh, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("P3-5/P3-6(2h-h): new blockchain: %v", err)
			}
			defer func() { _ = bc2hh.Close() }()
			parent2hh := bc2hh.CurrentBlock().Hash()
			var blk2hh4, blk2hh5, blk2hh6 *types.Block
			for n := int64(1); n <= 7; n++ {
				blk := stubBlock(n, parent2hh)
				if err := bc2hh.InsertBlock(blk); err != nil {
					t.Fatalf("P3-5/P3-6(2h-h): insert #%d: %v", n, err)
				}
				switch n {
				case 4:
					blk2hh4 = blk
				case 5:
					blk2hh5 = blk
				case 6:
					blk2hh6 = blk
				}
				parent2hh = blk.Hash()
			}
			ss2hh := NewSyncService(bc2hh, nil)
			defer ss2hh.Stop()
			ss2hh.mu.Lock()
			if !ss2hh.initSessionLocked(time.Now()) {
				ss2hh.mu.Unlock()
				t.Fatal("P3-5/P3-6(2h-h): init failed")
			}
			gen2hh := ss2hh.sessionGen
			ss2hh.mu.Unlock()
			for _, blk := range []*types.Block{blk2hh4, blk2hh5, blk2hh6} {
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hh, blk, rawOf(t, blk)); res.StageError != nil {
					t.Fatalf("P3-5/P3-6(2h-h): stage #%d: %v", blk.Number(), res.StageError)
				}
			}
			// Seed 8,191 non-canonical entries (height 1 with fake hashes -> split
			// classifies all 8,191 as nonCanonical and retires them on flush completion!).
			ss2hh.stageDiskMu.Lock()
			for i := 0; i < maxPendingAsyncStagedDeletes-1; i++ {
				var fh tcommon.Hash
				fh[0] = 0xfe
				fh[1] = byte(i >> 8)
				fh[2] = byte(i)
				del := rawdb.SyncStagedBlockDelete{Number: 1, Hash: fh}
				ss2hh.tryEnqueuePendingAsyncDeleteLocked(del)
				ss2hh.markUnresolvedHandoffDeleteLocked(del, false)
			}
			ss2hh.stageDiskMu.Unlock()

			// Start flush pausing off-lock right after splitSyncDeleteCandidates!
			atSplit2hh := make(chan struct{})
			relSplit2hh := make(chan struct{})
			var splitOnce2hh sync.Once
			splitHook2hh := func() {
				splitOnce2hh.Do(func() {
					close(atSplit2hh)
					<-relSplit2hh
				})
			}
			ss2hh.testAfterSplitAsyncDeletes.Store(&splitHook2hh)
			flushDone2hh := make(chan struct{})
			atReval2hh := make(chan struct{})
			relReval2hh := make(chan struct{})
			var revalOnce2hh sync.Once
			revalHook2hh := func() {
				revalOnce2hh.Do(func() {
					close(atReval2hh)
					<-relReval2hh
				})
			}
			ss2hh.testBeforeStaleOverflowRevalidate.Store(&revalHook2hh)
			pruneDone2hh := make(chan struct{})
			var pruneStarted2hh atomic.Bool
			defer func() {
				fdb2hh.failGetFilter.Store(nil)
				for _, ch := range []chan struct{}{relSplit2hh, relReval2hh} {
					select {
					case <-ch:
					default:
						close(ch)
					}
				}
				<-flushDone2hh
				if pruneStarted2hh.Load() {
					<-pruneDone2hh
				}
				ss2hh.testAfterSplitAsyncDeletes.Store(nil)
				ss2hh.testBeforeStaleOverflowRevalidate.Store(nil)
			}()
			go func() {
				defer close(flushDone2hh)
				ss2hh.flushPendingAsyncStagedDeletes(nil, false)
			}()
			select {
			case <-atSplit2hh:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-5(2h-h): timed out waiting for testAfterSplitAsyncDeletes")
			}

			// Verify P3-5: while flush is off-lock, all 8,191 remain accounted in pendingAsyncDeletes!
			ss2hh.stageDiskMu.Lock()
			midPend := ss2hh.pendingAsyncDeleteCount
			midUnres := ss2hh.unresolvedHandoffDeleteCount
			ss2hh.stageDiskMu.Unlock()
			if midPend != maxPendingAsyncStagedDeletes-1 || midUnres != maxPendingAsyncStagedDeletes-1 {
				t.Fatalf("P3-5(2h-h): pendingAsyncDeleteCount dropped during off-lock split! pend=%d unres=%d want=%d",
					midPend, midUnres, maxPendingAsyncStagedDeletes-1)
			}

			// Concurrently run deletePrunedStagedBodies with validated #4 + unresolved #5 & #6!
			// #5 takes slot 8,192 in BOTH maps; #6 hits capHit and pauses at testBeforeStaleOverflowRevalidate!
			fail5And6hh := func(key []byte) bool {
				if fdb2hh.isStagedKey(key) || len(key) < 8 {
					return false
				}
				num := binary.BigEndian.Uint64(key[len(key)-8:])
				return num == 5 || num == 6
			}
			fdb2hh.failGetFilter.Store(&fail5And6hh)
			pruneStarted2hh.Store(true)
			go func() {
				defer close(pruneDone2hh)
				ss2hh.deletePrunedStagedBodies([]rawdb.SyncStagedBlockDelete{
					{Number: 4, Hash: blk2hh4.Hash()},
					{Number: 5, Hash: blk2hh5.Hash()},
					{Number: 6, Hash: blk2hh6.Hash()},
				}, 7, gen2hh)
			}()
			select {
			case <-atReval2hh:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-5/P3-6(2h-h): timed out waiting for testBeforeStaleOverflowRevalidate")
			}
			// At cap: pend==8192, unres==8192, #5 admitted to BOTH, #6 not yet admitted, #4 not yet deleted!
			ss2hh.stageDiskMu.Lock()
			capPend := ss2hh.pendingAsyncDeleteCount
			capUnres := ss2hh.unresolvedHandoffDeleteCount
			hasUnres5AtCap := ss2hh.hasUnresolvedHandoffDeleteLocked(5, blk2hh5.Hash())
			hasUnres6AtCap := ss2hh.hasUnresolvedHandoffDeleteLocked(6, blk2hh6.Hash())
			ss2hh.stageDiskMu.Unlock()
			if capPend != maxPendingAsyncStagedDeletes || capUnres != maxPendingAsyncStagedDeletes || !hasUnres5AtCap || hasUnres6AtCap {
				t.Fatalf("P3-5(2h-h): unexpected cap-boundary state during split: pend=%d unres=%d has5=%v has6=%v",
					capPend, capUnres, hasUnres5AtCap, hasUnres6AtCap)
			}

			// Release flush -> retires all 8,191 non-canonical entries, freeing capacity!
			close(relSplit2hh)
			select {
			case <-flushDone2hh:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-5/P3-6(2h-h): timed out waiting for flush completion")
			}
			// Now release deletePrunedStagedBodies -> P3-6 revalidation MUST re-admit #6
			// AND delete skipped validated #4 without pausing!
			close(relReval2hh)
			select {
			case <-pruneDone2hh:
			case <-time.After(3 * time.Second):
				t.Fatal("P3-6(2h-h): timed out waiting for prune revalidation")
			}
			fdb2hh.failGetFilter.Store(nil)
			if ss2hh.IsPaused() {
				t.Fatal("P3-6(2h-h): stale prune falsely paused after capacity reopened in same epoch")
			}
			if _, ok4Disk, err4Disk := rawdb.ReadSyncStagedBlockMetadata(baseDB2hh, 4); err4Disk != nil || ok4Disk {
				t.Fatalf("P3-6(2h-h): skipped validated #4 was dropped instead of deleted on revalidation! ok=%v err=%v", ok4Disk, err4Disk)
			}
			ss2hh.stageDiskMu.Lock()
			finalPend2hh := ss2hh.pendingAsyncDeleteCount
			finalUnres2hh := ss2hh.unresolvedHandoffDeleteCount
			has5Final := ss2hh.hasUnresolvedHandoffDeleteLocked(5, blk2hh5.Hash())
			has6Final := ss2hh.hasUnresolvedHandoffDeleteLocked(6, blk2hh6.Hash())
			// (3) Verify single-key & by-num removal symmetrically clean unresolvedHandoffDeletes!
			ss2hh.removePendingAsyncDeleteLocked(5, blk2hh5.Hash())
			afterRem5Unres := ss2hh.unresolvedHandoffDeleteCount
			has5AfterRem := ss2hh.hasUnresolvedHandoffDeleteLocked(5, blk2hh5.Hash())
			ss2hh.removePendingAsyncDeleteByNumLocked(6)
			afterRem6Unres := ss2hh.unresolvedHandoffDeleteCount
			afterRem6Pend := ss2hh.pendingAsyncDeleteCount
			ss2hh.stageDiskMu.Unlock()
			if finalPend2hh != 2 || finalUnres2hh != 2 || !has5Final || !has6Final {
				t.Fatalf("P3-6(2h-h): rejected unresolved #6 lost on revalidation! pend=%d unres=%d has5=%v has6=%v",
					finalPend2hh, finalUnres2hh, has5Final, has6Final)
			}
			if afterRem5Unres != 1 || has5AfterRem || afterRem6Unres != 0 || afterRem6Pend != 0 {
				t.Fatalf("P3-5(2h-h): single-key/by-num removal orphaned unresolvedHandoffDeletes: after5=%d has5=%v after6Unres=%d after6Pend=%d",
					afterRem5Unres, has5AfterRem, afterRem6Unres, afterRem6Pend)
			}

			// (4) P3-6 R18: Unified deduplicated capacity budget across 8,191 shared +
			//     nonempty private localPending (reserved via writeAsyncImportedSyncProgressForEpoch)
			//     + concurrent stale-prune admission MUST enforce budget <= 8,192 continuously!
			{
				var localPend6 []rawdb.SyncStagedBlockDelete
				delPriv := rawdb.SyncStagedBlockDelete{Number: 6, Hash: blk2hh6.Hash()}
				ss2hh.stageDiskMu.Lock()
				for i := 0; i < maxPendingAsyncStagedDeletes-1; i++ {
					var fh tcommon.Hash
					fh[0] = 0xfd
					fh[1] = byte(i >> 8)
					fh[2] = byte(i)
					ss2hh.tryEnqueuePendingAsyncDeleteLocked(rawdb.SyncStagedBlockDelete{Number: 1, Hash: fh})
				}
				ss2hh.stageDiskMu.Unlock()
				// Private drain defers delPriv into localPend6 -> reserves slot 8,192 in unified budget!
				ss2hh.writeAsyncImportedSyncProgress([]rawdb.SyncStagedBlockDelete{delPriv}, nil, &localPend6, false)
				ss2hh.stageDiskMu.Lock()
				budgetWithPriv := ss2hh.pendingAsyncBudgetUsedLocked()
				// Concurrent admission of a distinct 8,193rd key MUST hit capHit!
				var extraHash tcommon.Hash
				extraHash[0] = 0xfc
				admittedExtra, capHitExtra := ss2hh.tryEnqueuePendingAsyncDeleteLocked(rawdb.SyncStagedBlockDelete{Number: 5, Hash: extraHash})
				ss2hh.stageDiskMu.Unlock()
				if budgetWithPriv != maxPendingAsyncStagedDeletes || admittedExtra || !capHitExtra {
					t.Fatalf("P3-6(2h-h/4): unified budget failed to include private localPending! budget=%d admitted=%v capHit=%v",
						budgetWithPriv, admittedExtra, capHitExtra)
				}
				// Flushing &localPend6 converts reserved delPriv with 0 net new slots (len(combined) <= 8192)
				// and retires all 8,191 non-canonical + deletes committed #6 cleanly!
				ss2hh.flushPendingAsyncStagedDeletes(&localPend6, false)
				ss2hh.stageDiskMu.Lock()
				remAfterPrivFlush := ss2hh.pendingAsyncBudgetUsedLocked()
				ss2hh.stageDiskMu.Unlock()
				if remAfterPrivFlush != 0 {
					t.Fatalf("P3-6(2h-h/4): residual budget after unified flush: %d", remAfterPrivFlush)
				}

				// Direct unreserved localOverflow when shared is already full (8,192 uncommitted):
				// flush must NOT expand combined > 8,192 and must pause preserving staged rows!
				ss2hh.stageDiskMu.Lock()
				for i := 0; i < maxPendingAsyncStagedDeletes; i++ {
					var fh tcommon.Hash
					fh[0] = 0xfb
					fh[1] = byte(i >> 8)
					fh[2] = byte(i)
					ss2hh.tryEnqueuePendingAsyncDeleteLocked(rawdb.SyncStagedBlockDelete{Number: 999, Hash: fh})
				}
				ss2hh.stageDiskMu.Unlock()
				unresLocal := []rawdb.SyncStagedBlockDelete{{Number: 998, Hash: extraHash}}
				pausedOver, _ := ss2hh.flushPendingAsyncStagedDeletesForEpoch(&unresLocal, false, 0, false)
				if !pausedOver || !ss2hh.IsPaused() {
					t.Fatalf("P3-6(2h-h/4): expected preserving pause on unreserved localOverflow at cap: pausedRet=%v isPaused=%v",
						pausedOver, ss2hh.IsPaused())
				}
			}

			// (5) P3-7 R18: Transient error deleting a validated stale row (#4) in
			//     deletePrunedStagedBodies (both normal AND overflow-revalidated paths)
			//     MUST enqueue #4 into pendingAsyncDeletes WITHOUT superseded diagnostic
			//     provenance (never silently dropping the cleanup obligation)!
			{
				baseDB2hp7 := ethrawdb.NewMemoryDatabase()
				fdb2hp7 := newFailingBatchDeleteDB(baseDB2hp7)
				sdb2hp7 := state.NewDatabase(fdb2hp7)
				if _, _, err := core.SetupGenesisBlock(fdb2hp7, genesis); err != nil {
					t.Fatalf("P3-7(2h-h/5): setup genesis: %v", err)
				}
				bc2hp7, err := core.NewBlockChain(fdb2hp7, sdb2hp7, params.MainnetChainConfig)
				if err != nil {
					t.Fatalf("P3-7(2h-h/5): new blockchain: %v", err)
				}
				defer func() { _ = bc2hp7.Close() }()
				parent2hp7 := bc2hp7.CurrentBlock().Hash()
				var blkP74, blkP75, blkP76 *types.Block
				for n := int64(1); n <= 7; n++ {
					blk := stubBlock(n, parent2hp7)
					if err := bc2hp7.InsertBlock(blk); err != nil {
						t.Fatalf("P3-7(2h-h/5): insert #%d: %v", n, err)
					}
					switch n {
					case 4:
						blkP74 = blk
					case 5:
						blkP75 = blk
					case 6:
						blkP76 = blk
					}
					parent2hp7 = blk.Hash()
				}
				ssP7 := NewSyncService(bc2hp7, nil)
				defer ssP7.Stop()
				ssP7.mu.Lock()
				if !ssP7.initSessionLocked(time.Now()) {
					ssP7.mu.Unlock()
					t.Fatal("P3-7(2h-h/5): init failed")
				}
				genP7 := ssP7.sessionGen
				ssP7.mu.Unlock()
				for _, blk := range []*types.Block{blkP74, blkP75, blkP76} {
					if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB2hp7, blk, rawOf(t, blk)); res.StageError != nil {
						t.Fatalf("P3-7(2h-h/5): stage #%d: %v", blk.Number(), res.StageError)
					}
				}
				// Seed 8,191 non-canonical entries -> overflow on #6, free capacity before
				// revalidation, then fail validated #4 deletion during overflow revalidation!
				ssP7.stageDiskMu.Lock()
				for i := 0; i < maxPendingAsyncStagedDeletes-1; i++ {
					var fh tcommon.Hash
					fh[0] = 0xfa
					fh[1] = byte(i >> 8)
					fh[2] = byte(i)
					ssP7.tryEnqueuePendingAsyncDeleteLocked(rawdb.SyncStagedBlockDelete{Number: 1, Hash: fh})
				}
				ssP7.stageDiskMu.Unlock()
				fail56P7 := func(key []byte) bool {
					if fdb2hp7.isStagedKey(key) || len(key) < 8 {
						return false
					}
					num := binary.BigEndian.Uint64(key[len(key)-8:])
					return num == 5 || num == 6
				}
				fdb2hp7.failGetFilter.Store(&fail56P7)
				revalHookP7 := func() {
					// Free all 8,191 entries before revalidation AND inject staged-delete error on #4!
					ssP7.stageDiskMu.Lock()
					ssP7.removePendingAsyncDeleteByNumLocked(1)
					ssP7.stageDiskMu.Unlock()
					fdb2hp7.failStagedDeleteOnly.Store(true)
				}
				ssP7.testBeforeStaleOverflowRevalidate.Store(&revalHookP7)
				ssP7.deletePrunedStagedBodies([]rawdb.SyncStagedBlockDelete{
					{Number: 4, Hash: blkP74.Hash()},
					{Number: 5, Hash: blkP75.Hash()},
					{Number: 6, Hash: blkP76.Hash()},
				}, 7, genP7)
				ssP7.testBeforeStaleOverflowRevalidate.Store(nil)
				fdb2hp7.failGetFilter.Store(nil)
				fdb2hp7.failStagedDeleteOnly.Store(false)

				// #4 MUST NOT be dropped: durable #4 still exists AND #4 is in pendingAsyncDeletes
				// WITHOUT superseded-import diagnostic provenance!
				if _, ok4Pre, err4Pre := rawdb.ReadSyncStagedBlockMetadata(baseDB2hp7, 4); err4Pre != nil || !ok4Pre {
					t.Fatalf("P3-7(2h-h/5): durable #4 missing after failed delete: ok=%v err=%v", ok4Pre, err4Pre)
				}
				ssP7.stageDiskMu.Lock()
				_, hasPend4P7 := ssP7.pendingAsyncDeletes[4][blkP74.Hash()]
				fromSup4P7, hasUnres4P7 := ssP7.unresolvedHandoffDeletes[4][blkP74.Hash()]
				ssP7.stageDiskMu.Unlock()
				if !hasPend4P7 || (hasUnres4P7 && fromSup4P7) {
					t.Fatalf("P3-7(2h-h/5): failed validated #4 cleanup was lost or misattributed! pend=%v unres=(%v,%v)",
						hasPend4P7, hasUnres4P7, fromSup4P7)
				}
				// Clear error -> flush deletes durable #4 (and #5, #6) with ZERO diagnostic promotion!
				ssP7.flushPendingAsyncStagedDeletes(nil, true)
				if _, ok4Post, err4Post := rawdb.ReadSyncStagedBlockMetadata(baseDB2hp7, 4); err4Post != nil || ok4Post {
					t.Fatalf("P3-7(2h-h/5): durable #4 was not deleted on retry flush! ok=%v err=%v", ok4Post, err4Post)
				}
				ssP7.stageDiskMu.Lock()
				promP7 := ssP7.handoffCommittedNum
				needP7 := ssP7.handoffReconcileNeeded
				ssP7.stageDiskMu.Unlock()
				if promP7 != 0 || needP7 {
					t.Fatalf("P3-7(2h-h/5): ordinary validated stale retry falsely promoted diagnostics! tgt=%d need=%v", promP7, needP7)
				}
			}
		}

		// R3-04b(3): Real drainBufferedBlocksOnce() admission clamping across failed
		// staged-block deletes! Stage 5 consecutive real blocks (#1..#5) through
		// production WriteSyncStagedBlockRawAndProgress + initSessionLocked on a
		// fresh async-commit chain with only 2 slots of headroom left below
		// maxPendingAsyncStagedDeletes (8190/8192). Real drainLoop MUST clamp
		// drainMax to 2 (committing ONLY #1..#2, NEVER #3..#5!), hit exact cap
		// 8192 on failed staged deletes, pause sync, and preserve #3..#5 on disk.
		// Removing the drainMax clamp imports all 5 blocks (head=5, pending=8195)
		// and fails this test!
		baseDB3 := ethrawdb.NewMemoryDatabase()
		fdb3 := newFailingBatchDeleteDB(baseDB3)
		sdb3 := state.NewDatabase(fdb3)
		if _, _, err := core.SetupGenesisBlock(fdb3, genesis); err != nil {
			t.Fatalf("R3-04b(3): setup genesis: %v", err)
		}
		bc3, err := core.NewBlockChain(fdb3, sdb3, params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("R3-04b(3): new blockchain: %v", err)
		}
		defer func() { _ = bc3.Close() }()
		bc3.SetAsyncCommit(true)
		ss3 := NewSyncService(bc3, nil)
		defer ss3.Stop()

		parentHash := bc3.CurrentBlock().Hash()
		for n := int64(1); n <= 5; n++ {
			blk := stubBlock(n, parentHash)
			parentHash = blk.Hash()
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(fdb3, blk, rawOf(t, blk)); res.StageError != nil {
				t.Fatalf("R3-04b(3): stage block #%d: %v", n, res.StageError)
			}
		}
		ss3.mu.Lock()
		if !ss3.initSessionLocked(time.Now()) {
			ss3.mu.Unlock()
			t.Fatal("R3-04b(3): initSessionLocked failed")
		}
		ss3.mu.Unlock()
		ss3.stageDiskMu.Lock()
		ss3.mergePendingAsyncDeletesLocked(seedOverflow)
		ss3.stageDiskMu.Unlock()

		// Fail ONLY staged-block deletes so async block commits for #1 and #2 succeed!
		fdb3.failStagedDeleteOnly.Store(true)
		ss3.drainBufferedBlocksOnce()
		fdb3.failStagedDeleteOnly.Store(false)

		if gotHead := bc3.CurrentBlock().Number(); gotHead != 2 {
			p, pBlk, _, pErr := ss3.pause.Status()
			t.Fatalf("R3-04b(3): real drainBufferedBlocksOnce did not clamp admission to headroom (2 blocks): head=%d, want 2 (paused=%v pauseBlk=%d pauseErr=%v pending=%d syncing=%v)",
				gotHead, p, pBlk, pErr, ss3.pendingAsyncDeletesCount(), ss3.IsSyncing())
		}
		if gotCount := ss3.pendingAsyncDeletesCount(); gotCount != maxPendingAsyncStagedDeletes {
			t.Fatalf("R3-04b(3): retained pendingAsyncDeletesCount = %d, want exact cap %d", gotCount, maxPendingAsyncStagedDeletes)
		}
		if !ss3.IsPaused() || ss3.IsSyncing() || !ss3.preserveStagedOnStop.Load() {
			t.Fatalf("R3-04b(3): real drain overflow did not pause+preserve sync: paused=%v syncing=%v preserve=%v",
				ss3.IsPaused(), ss3.IsSyncing(), ss3.preserveStagedOnStop.Load())
		}
		for n := uint64(3); n <= 5; n++ {
			if _, ok, err := rawdb.ReadSyncStagedBlock(baseDB3, n); err != nil || !ok {
				t.Fatalf("R3-04b(3): clamped unimported block #%d missing on disk: ok=%v err=%v", n, ok, err)
			}
		}
	})

	// (h) R3-01a & R3-01b:
	// (1) Late SetStopAtHeight(5) with staged blocks 1..10 preserves BOTH staged
	//     rows 6..10 AND uncapped StageSyncBodiesReady at #10 across concurrent Stop() (R3-01b).
	// (2) Concurrent Stop() arriving AFTER initSessionLocked passed its first check
	//     (at testBeforeInitClearPreserve) serializes under stageDiskMu so startup
	//     never clears preservation or activates sync, and Stop() preserves rows (R3-01a).
	t.Run("R3-01-initSession-aborts-on-concurrent-stop-height-pause", func(t *testing.T) {
		// Case 1 (R3-01b): SetStopAtHeight(5) + Stop() preserves blocks 6..10 AND
		// hash-bound StageSyncBodiesReady at #10 (BlockNum==10 && BlockHash==blk10.Hash()),
		// even when Stop()'s preservation scan encounters a transient metadata read error!
		{
			baseDB := ethrawdb.NewMemoryDatabase()
			fdb := newFailingBatchDeleteDB(baseDB)
			sdb := state.NewDatabase(fdb)
			genesis := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
			if _, _, err := core.SetupGenesisBlock(fdb, genesis); err != nil {
				t.Fatalf("setup genesis: %v", err)
			}
			bc, err := core.NewBlockChain(fdb, sdb, params.MainnetChainConfig)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = bc.Close() })
			h := NewTronHandler(bc, txpool.New(), nil)
			defer h.Stop()
			ss := NewSyncService(bc, h)
			h.SetSyncService(ss)
			defer ss.Stop()

			p1, close1 := testPeer(t, "r301-late-stop-height:18888")
			defer close1()
			h.mu.Lock()
			h.peers[p1.ID()] = &peerState{peer: p1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			h.mu.Unlock()

			parent := bc.CurrentBlock().Hash()
			var blk10Hash tcommon.Hash
			for n := int64(1); n <= 10; n++ {
				blk := stubBlock(n, parent)
				if n <= 5 {
					if err := bc.InsertBlockWithoutVerify(blk); err != nil {
						t.Fatalf("insert block #%d: %v", n, err)
					}
				} else if res := rawdb.WriteSyncStagedBlockRawAndProgress(bc.DB(), blk, rawOf(t, blk)); res.StageError != nil {
					t.Fatalf("stage block #%d: %v", n, res.StageError)
				}
				if n == 10 {
					blk10Hash = blk.Hash()
				}
				parent = blk.Hash()
			}
			// Simulate a capped Ready refresh deleting StageSyncBodiesReady right before pause+Stop().
			_ = rawdb.DeleteStageProgress(bc.DB(), rawdb.StageSyncBodiesReady)

			atClearPreserve := make(chan struct{})
			releaseClearPreserve := make(chan struct{})
			var clearOnce sync.Once
			clearHook := func() {
				clearOnce.Do(func() {
					close(atClearPreserve)
					<-releaseClearPreserve
				})
			}
			ss.testBeforeInitClearPreserve.Store(&clearHook)
			defer func() {
				ss.testBeforeInitClearPreserve.Store(nil)
				select {
				case <-releaseClearPreserve:
				default:
					close(releaseClearPreserve)
				}
			}()

			atSetStopLock := make(chan struct{})
			var setStopOnce sync.Once
			setStopHook := func() {
				setStopOnce.Do(func() { close(atSetStopLock) })
			}
			ss.testBeforeSetStopHeightLock.Store(&setStopHook)
			defer ss.testBeforeSetStopHeightLock.Store(nil)

			startDone := make(chan struct{})
			go func() {
				defer close(startDone)
				ss.StartSyncWithReason(p1, "r301-late-race")
			}()
			select {
			case <-atClearPreserve:
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for initSessionLocked testBeforeInitClearPreserve barrier")
			}

			stopHeightDone := make(chan struct{})
			go func() {
				defer close(stopHeightDone)
				ss.SetStopAtHeight(5)
			}()
			select {
			case <-atSetStopLock:
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for SetStopAtHeight(5) to reach ss.mu.Lock")
			}

			close(releaseClearPreserve)
			select {
			case <-startDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-01b Case 1: StartSyncWithReason did not exit after releaseClearPreserve")
			}
			select {
			case <-stopHeightDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-01b Case 1: SetStopAtHeight(5) did not finish after releaseClearPreserve")
			}

			if ss.IsSyncing() || !ss.IsPaused() || !ss.preserveStagedOnStop.Load() {
				t.Fatalf("R3-01 Case 1: late SetStopAtHeight(5) failed to pause+preserve: syncing=%v paused=%v preserve=%v",
					ss.IsSyncing(), ss.IsPaused(), ss.preserveStagedOnStop.Load())
			}
			ss.Stop()
			for n := uint64(6); n <= 10; n++ {
				if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
					t.Fatalf("R3-01b Case 1: staged block #%d wiped after SetStopAtHeight(5) + Stop(): ok=%v err=%v", n, ok, err)
				}
			}
			readyRow, okReady, errReady := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageSyncBodiesReady)
			if errReady != nil || !okReady || readyRow.BlockNum != 10 || !readyRow.HasBlockHash || readyRow.BlockHash != blk10Hash {
				t.Fatalf("R3-01b Case 1: StageSyncBodiesReady after SetStopAtHeight(5) + Stop() = (%+v, ok=%v, err=%v), want BlockNum=10 Hash=%s",
					readyRow, okReady, errReady, blk10Hash.Hex())
			}

			// R3-01b (real overlapping nonempty flush transitioning INTO preservation):
			// Start flushPendingAsyncStagedDeletes BEFORE preservation is latched
			// (preserveStagedOnStop==false), park at testAfterSplitAsyncDeletes,
			// transition to preservation via SetStopAtHeight(5), inject staged-meta Get()
			// fault, handshake Stop() (stopping==true) BEFORE releasing the flush, and
			// overlap writeAsyncImportedSyncProgress(clearReady=true) concurrently!
			{
				ssOverlap := NewSyncService(bc, h)
				defer ssOverlap.Stop()
				if ssOverlap.preserveStagedOnStop.Load() {
					t.Fatal("R3-01b overlap: expected preserveStagedOnStop==false before flush starts")
				}
				blk5Canon := bc.GetBlockByNumber(5)
				if blk5Canon == nil {
					t.Fatal("R3-01b overlap: missing canonical block #5")
				}
				if err := rawdb.WriteSyncStagedBlock(baseDB, blk5Canon); err != nil {
					t.Fatalf("R3-01b overlap: restage block #5: %v", err)
				}
				nonEmptyPending := []rawdb.SyncStagedBlockDelete{{Number: 5, Hash: blk5Canon.Hash()}}
				atSplit := make(chan struct{})
				releaseSplit := make(chan struct{})
				var splitOnce sync.Once
				splitHook := func() {
					splitOnce.Do(func() {
						close(atSplit)
						<-releaseSplit
					})
				}
				ssOverlap.testAfterSplitAsyncDeletes.Store(&splitHook)
				defer func() {
					ssOverlap.testAfterSplitAsyncDeletes.Store(nil)
					select {
					case <-releaseSplit:
					default:
						close(releaseSplit)
					}
				}()
				flushDone := make(chan struct{})
				go func() {
					defer close(flushDone)
					ssOverlap.flushPendingAsyncStagedDeletes(&nonEmptyPending, true)
				}()
				select {
				case <-atSplit:
				case <-time.After(3 * time.Second):
					t.Fatal("R3-01b overlap: timed out waiting for parked nonempty flush")
				}
				ssOverlap.testAfterSplitAsyncDeletes.Store(nil)

				// Transition INTO preservation while flush is parked!
				ssOverlap.SetStopAtHeight(5)
				if !ssOverlap.IsPaused() || !ssOverlap.preserveStagedOnStop.Load() {
					t.Fatalf("R3-01b overlap: SetStopAtHeight(5) did not latch preservation: paused=%v preserve=%v",
						ssOverlap.IsPaused(), ssOverlap.preserveStagedOnStop.Load())
				}

				// Inject metadata-only read fault on staged blocks, launch Stop() and
				// park Stop() deterministically at testBeforeStartOpWait (AFTER stopping=true
				// and BEFORE final Stop cleanup!). While BOTH flush AND Stop() are parked,
				// execute and join writeAsyncImportedSyncProgress(clearReady=true), then
				// release flush, and finally release Stop(), asserting Ready #10 after
				// every single transition!
				fdb.failStagedMetaGet.Store(true)
				atStopWait := make(chan struct{})
				releaseStopWait := make(chan struct{})
				var stopWaitOnce sync.Once
				stopWaitHook := func() {
					stopWaitOnce.Do(func() {
						close(atStopWait)
						<-releaseStopWait
					})
				}
				ssOverlap.testBeforeStartOpWait.Store(&stopWaitHook)
				defer func() {
					ssOverlap.testBeforeStartOpWait.Store(nil)
					select {
					case <-releaseStopWait:
					default:
						close(releaseStopWait)
					}
				}()
				stopOverlapDone := make(chan struct{})
				go func() {
					defer close(stopOverlapDone)
					ssOverlap.Stop()
				}()
				select {
				case <-atStopWait:
				case <-time.After(3 * time.Second):
					t.Fatal("R3-01b overlap: timed out waiting for Stop() at testBeforeStartOpWait")
				}
				ssOverlap.testBeforeStartOpWait.Store(nil)
				if !ssOverlap.stopping.Load() {
					t.Fatal("R3-01b overlap: expected stopping=true when Stop() parked at testBeforeStartOpWait")
				}

				// Transition 1: run and acknowledge writeAsyncImportedSyncProgress(clearReady=true)
				// while BOTH flush AND Stop() remain parked!
				_, _ = ssOverlap.writeAsyncImportedSyncProgress(nil, nil, nil, true)
				readyAfterAsync, okAfterAsync, errAfterAsync := rawdb.ReadStageProgressRow(baseDB, rawdb.StageSyncBodiesReady)
				if errAfterAsync != nil || !okAfterAsync || readyAfterAsync.BlockNum != 10 || !readyAfterAsync.HasBlockHash || readyAfterAsync.BlockHash != blk10Hash {
					t.Fatalf("R3-01b overlap (after async write): Ready corrupted = (%+v, ok=%v, err=%v), want #10",
						readyAfterAsync, okAfterAsync, errAfterAsync)
				}

				// Transition 2: release the parked flush while Stop() is still parked!
				close(releaseSplit)
				select {
				case <-flushDone:
				case <-time.After(3 * time.Second):
					t.Fatal("R3-01b overlap: timed out waiting for overlapping nonempty flush")
				}
				readyAfterFlush, okAfterFlush, errAfterFlush := rawdb.ReadStageProgressRow(baseDB, rawdb.StageSyncBodiesReady)
				if errAfterFlush != nil || !okAfterFlush || readyAfterFlush.BlockNum != 10 || !readyAfterFlush.HasBlockHash || readyAfterFlush.BlockHash != blk10Hash {
					t.Fatalf("R3-01b overlap (after flush): Ready corrupted = (%+v, ok=%v, err=%v), want #10",
						readyAfterFlush, okAfterFlush, errAfterFlush)
				}

				// Transition 3: release Stop() and verify final post-Stop state!
				close(releaseStopWait)
				select {
				case <-stopOverlapDone:
				case <-time.After(3 * time.Second):
					t.Fatal("R3-01b overlap: timed out waiting for overlapping Stop()")
				}
				fdb.failStagedMetaGet.Store(false)

				for n := uint64(6); n <= 10; n++ {
					if _, ok, err := rawdb.ReadSyncStagedBlock(baseDB, n); err != nil || !ok {
						t.Fatalf("R3-01b overlap: staged block #%d wiped: ok=%v err=%v", n, ok, err)
					}
				}
				readyAfterOverlap, okAfterOverlap, errAfterOverlap := rawdb.ReadStageProgressRow(baseDB, rawdb.StageSyncBodiesReady)
				if errAfterOverlap != nil || !okAfterOverlap || readyAfterOverlap.BlockNum != 10 || !readyAfterOverlap.HasBlockHash || readyAfterOverlap.BlockHash != blk10Hash {
					t.Fatalf("R3-01b overlap: StageSyncBodiesReady corrupted = (%+v, ok=%v, err=%v), want BlockNum=10 Hash=%s",
						readyAfterOverlap, okAfterOverlap, errAfterOverlap, blk10Hash.Hex())
				}
			}

			// R3-01b (startup cleanup & tail pruning with metadata-only read fault):
			// Use clean stopped SyncService instances (never mutate ss.pause after Start()!).
			// Test BOTH retry startup (preserveStagedOnStop==true) AND fresh-service startup
			// (preserveStagedOnStop==false) with valid hash-bound Ready #10 and staged-metadata
			// Get() error (iterator still working). Ready #10 MUST survive intact!
			for _, freshService := range []bool{false, true} {
				targetSS := NewSyncService(bc, h)
				if !freshService {
					targetSS.markStagedDiskPreserved()
				}
				fdb.failStagedMetaGet.Store(true)
				targetSS.mu.Lock()
				okRetry := targetSS.initSessionLockedWithOptions(time.Now(), true)
				targetSS.mu.Unlock()
				targetSS.Stop()
				fdb.failStagedMetaGet.Store(false)
				if okRetry || targetSS.IsSyncing() {
					t.Fatalf("R3-01b startup (fresh=%v): activated sync despite metadata-only read fault", freshService)
				}
				for n := uint64(6); n <= 10; n++ {
					if _, ok, err := rawdb.ReadSyncStagedBlock(baseDB, n); err != nil || !ok {
						t.Fatalf("R3-01b startup (fresh=%v): staged block #%d lost: ok=%v err=%v", freshService, n, ok, err)
					}
				}
				readyAfterStartup, okAfterStartup, errAfterStartup := rawdb.ReadStageProgressRow(baseDB, rawdb.StageSyncBodiesReady)
				if errAfterStartup != nil || !okAfterStartup || readyAfterStartup.BlockNum != 10 || !readyAfterStartup.HasBlockHash || readyAfterStartup.BlockHash != blk10Hash {
					t.Fatalf("R3-01b startup (fresh=%v): valid Ready #10 destroyed by startup cleanup/prune on metadata fault: row=%+v ok=%v err=%v",
						freshService, readyAfterStartup, okAfterStartup, errAfterStartup)
				}
			}

			// R3-01b (bounded prefix + confirmed malformed row beyond restore window):
			// (1) Head #0, valid #1..#5, malformed key #6 containing block #7, --sync.stop-at=5;
			// (2) Head #0, valid #1..#100, malformed key #101 containing block #102 (maxFetchBatch=100).
			// Startup RefreshBodiesReady MUST safely prune the confirmed corrupt tail and
			// activate the valid bounded prefix instead of failing startup forever!
			for _, tc := range []struct {
				name       string
				validCount int64
				stopAt     uint64
			}{
				{name: "stop-at-5-corrupt-6", validCount: 5, stopAt: 5},
				{name: "batch-100-corrupt-101", validCount: 100, stopAt: 0},
			} {
				bcCorrupt := makeTestChain(t)
				parentHash := bcCorrupt.CurrentBlock().Hash()
				var lastValidBlk *types.Block
				for n := int64(1); n <= tc.validCount; n++ {
					blk := stubBlock(n, parentHash)
					if res := rawdb.WriteSyncStagedBlockRawAndProgress(bcCorrupt.DB(), blk, rawOf(t, blk)); res.StageError != nil {
						t.Fatalf("R3-01b %s stage #%d: %v", tc.name, n, res.StageError)
					}
					lastValidBlk = blk
					parentHash = blk.Hash()
				}
				badKeyBlk := stubBlock(tc.validCount+1, lastValidBlk.Hash())
				wrongPayloadBlk := stubBlock(tc.validCount+2, badKeyBlk.Hash())
				if err := rawdb.WriteSyncStagedBlockRaw(bcCorrupt.DB(), badKeyBlk, rawOf(t, wrongPayloadBlk)); err != nil {
					t.Fatalf("R3-01b %s write malformed #%d: %v", tc.name, tc.validCount+1, err)
				}
				if err := rawdb.WriteStageProgressWithHash(bcCorrupt.DB(), rawdb.StageSyncBodies, badKeyBlk.Number(), badKeyBlk.Hash()); err != nil {
					t.Fatalf("R3-01b %s write StageSyncBodies: %v", tc.name, err)
				}
				// Also seed an existing hash-bound StageSyncBodiesReady beyond the valid
				// prefix (#10 for stop-at-5, #105 for batch-100) to prove startup rewinds
				// Ready cleanly to the verified prefix (#5 / #100) after pruning!
				staleReadyBlk := stubBlock(tc.validCount+5, wrongPayloadBlk.Hash())
				if err := rawdb.WriteStageProgressWithHash(bcCorrupt.DB(), rawdb.StageSyncBodiesReady, staleReadyBlk.Number(), staleReadyBlk.Hash()); err != nil {
					t.Fatalf("R3-01b %s write stale StageSyncBodiesReady #%d: %v", tc.name, staleReadyBlk.Number(), err)
				}

				ssCorrupt := NewSyncService(bcCorrupt, nil)
				if tc.stopAt > 0 {
					ssCorrupt.SetStopAtHeight(tc.stopAt)
				}
				ssCorrupt.mu.Lock()
				activated := ssCorrupt.initSessionLockedWithOptions(time.Now(), true)
				restoredCount := len(ssCorrupt.blockBuffer)
				ssCorrupt.mu.Unlock()
				defer ssCorrupt.Stop()

				if !activated || !ssCorrupt.IsSyncing() || restoredCount != int(tc.validCount) {
					t.Fatalf("R3-01b %s: valid prefix blocked by out-of-window malformed row: activated=%v syncing=%v restored=%d want=%d",
						tc.name, activated, ssCorrupt.IsSyncing(), restoredCount, tc.validCount)
				}
				if _, okBad, errBad := rawdb.ReadSyncStagedBlockRaw(bcCorrupt.DB(), uint64(tc.validCount+1)); errBad != nil || okBad {
					t.Fatalf("R3-01b %s: malformed out-of-window row #%d was not pruned: ok=%v err=%v", tc.name, tc.validCount+1, okBad, errBad)
				}
				readyRowC, okReadyC, errReadyC := rawdb.ReadStageProgressRow(bcCorrupt.DB(), rawdb.StageSyncBodiesReady)
				if errReadyC != nil || !okReadyC || readyRowC.BlockNum != lastValidBlk.Number() || readyRowC.BlockHash != lastValidBlk.Hash() {
					t.Fatalf("R3-01b %s: StageSyncBodiesReady = (%+v, ok=%v, err=%v), want #%d",
						tc.name, readyRowC, okReadyC, errReadyC, lastValidBlk.Number())
				}
				bodiesRowC, okBodiesC, errBodiesC := rawdb.ReadStageProgressRow(bcCorrupt.DB(), rawdb.StageSyncBodies)
				if errBodiesC != nil || !okBodiesC || bodiesRowC.BlockNum != lastValidBlk.Number() || bodiesRowC.BlockHash != lastValidBlk.Hash() {
					t.Fatalf("R3-01b %s: StageSyncBodies = (%+v, ok=%v, err=%v), want rewound to #%d",
						tc.name, bodiesRowC, okBodiesC, errBodiesC, lastValidBlk.Number())
				}
			}
		}

		// Case 2 (R3-01a): Concurrent Stop() arriving AFTER initSessionLocked completed
		// all bookkeeping (stats.InitSession, bufferWait.Reset) and parked at
		// testBeforeInitActivate -> Stop() sets stopping=true under stageDiskMu,
		// startup rechecks inside the atomic stageDiskMu clear+activate block,
		// keeps preservation, aborts activation, and Stop() preserves staged rows!
		{
			bc := makeTestChain(t)
			h := NewTronHandler(bc, txpool.New(), nil)
			defer h.Stop()
			ss := NewSyncService(bc, h)
			h.SetSyncService(ss)
			defer ss.Stop()

			p2, close2 := testPeer(t, "r301-late-clear-stop:18888")
			defer close2()
			h.mu.Lock()
			h.peers[p2.ID()] = &peerState{peer: p2, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			h.mu.Unlock()

			parent := bc.CurrentBlock().Hash()
			for n := int64(1); n <= 3; n++ {
				blk := stubBlock(n, parent)
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(bc.DB(), blk, rawOf(t, blk)); res.StageError != nil {
					t.Fatalf("stage block #%d: %v", n, res.StageError)
				}
				parent = blk.Hash()
			}
			// Simulate unresolved prior preservation before this retry.
			ss.markStagedDiskPreserved()

			atBeforeActivate := make(chan struct{})
			releaseBeforeActivate := make(chan struct{})
			var activateOnce sync.Once
			activateHook := func() {
				activateOnce.Do(func() {
					close(atBeforeActivate)
					<-releaseBeforeActivate
				})
			}
			ss.testBeforeInitActivate.Store(&activateHook)
			defer func() {
				ss.testBeforeInitActivate.Store(nil)
				select {
				case <-releaseBeforeActivate:
				default:
					close(releaseBeforeActivate)
				}
			}()

			startDone := make(chan struct{})
			go func() {
				defer close(startDone)
				ss.StartSyncWithReason(p2, "r301a-pre-activate-stop")
			}()
			select {
			case <-atBeforeActivate:
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for initSessionLocked testBeforeInitActivate barrier")
			}

			stopDone := make(chan struct{})
			go func() {
				defer close(stopDone)
				ss.Stop()
			}()
			waitStopping := time.After(3 * time.Second)
			for !ss.stopping.Load() {
				select {
				case <-waitStopping:
					t.Fatal("timed out waiting for concurrent Stop() to set stopping=true")
				case <-time.After(1 * time.Millisecond):
				}
			}

			close(releaseBeforeActivate)
			select {
			case <-startDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-01a: StartSyncWithReason did not exit after releaseBeforeActivate")
			}
			select {
			case <-stopDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-01a: Stop() did not finish after releaseBeforeActivate")
			}

			if ss.IsSyncing() || !ss.preserveStagedOnStop.Load() {
				t.Fatalf("R3-01a Case 2: concurrent Stop() at pre-activate window did not abort+preserve: syncing=%v preserve=%v",
					ss.IsSyncing(), ss.preserveStagedOnStop.Load())
			}
			for n := uint64(1); n <= 3; n++ {
				if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
					t.Fatalf("R3-01a Case 2: staged block #%d wiped after late-clear Stop() race: ok=%v err=%v", n, ok, err)
				}
			}
		}

		// Case 3 (R3-01a post-unlock/pre-dispatch): Concurrent Stop() arriving AFTER
		// initSessionLocked activated and AFTER StartSyncWithReason released ss.mu
		// (parked at testAfterStartSyncUnlock), BEFORE initial SYNC_BLOCK_CHAIN dispatch!
		// Deferred recovery preservation stays latched until dispatch succeeds, so
		// Stop() preserves restored rows 1..3 when startup skips dispatch!
		{
			bc := makeTestChain(t)
			h := NewTronHandler(bc, txpool.New(), nil)
			defer h.Stop()
			ss := NewSyncService(bc, h)
			h.SetSyncService(ss)
			defer ss.Stop()

			p3, close3 := testPeer(t, "r301a-post-unlock-stop:18888")
			defer close3()
			h.mu.Lock()
			h.peers[p3.ID()] = &peerState{peer: p3, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			h.mu.Unlock()

			parent := bc.CurrentBlock().Hash()
			for n := int64(1); n <= 3; n++ {
				blk := stubBlock(n, parent)
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(bc.DB(), blk, rawOf(t, blk)); res.StageError != nil {
					t.Fatalf("Case 3 stage block #%d: %v", n, res.StageError)
				}
				parent = blk.Hash()
			}
			ss.markStagedDiskPreserved()

			atAfterUnlock := make(chan struct{})
			releaseAfterUnlock := make(chan struct{})
			var afterOnce sync.Once
			afterHook := func() {
				afterOnce.Do(func() {
					close(atAfterUnlock)
					<-releaseAfterUnlock
				})
			}
			ss.testAfterStartSyncUnlock.Store(&afterHook)
			defer func() {
				ss.testAfterStartSyncUnlock.Store(nil)
				select {
				case <-releaseAfterUnlock:
				default:
					close(releaseAfterUnlock)
				}
			}()

			startDone := make(chan struct{})
			go func() {
				defer close(startDone)
				ss.StartSyncWithReason(p3, "r301a-post-unlock-stop")
			}()
			select {
			case <-atAfterUnlock:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-01a Case 3: timed out waiting for testAfterStartSyncUnlock barrier")
			}

			stopDone := make(chan struct{})
			go func() {
				defer close(stopDone)
				ss.Stop()
			}()
			waitStopping := time.After(3 * time.Second)
			for !ss.stopping.Load() {
				select {
				case <-waitStopping:
					t.Fatal("R3-01a Case 3: timed out waiting for Stop() to set stopping=true")
				case <-time.After(1 * time.Millisecond):
				}
			}

			close(releaseAfterUnlock)
			select {
			case <-startDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-01a Case 3: StartSyncWithReason did not exit")
			}
			select {
			case <-stopDone:
			case <-time.After(3 * time.Second):
				t.Fatal("R3-01a Case 3: Stop() did not finish")
			}

			if ss.IsSyncing() || !ss.preserveStagedOnStop.Load() {
				t.Fatalf("R3-01a Case 3: post-unlock/pre-dispatch Stop() lost preservation: syncing=%v preserve=%v",
					ss.IsSyncing(), ss.preserveStagedOnStop.Load())
			}
			for n := uint64(1); n <= 3; n++ {
				if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
					t.Fatalf("R3-01a Case 3: staged block #%d wiped after post-unlock/pre-dispatch Stop(): ok=%v err=%v", n, ok, err)
				}
			}

			// Positive check: once a subsequent recovery StartSyncWithReason actually
			// dispatches its initial SYNC_BLOCK_CHAIN, deferred preservation clears!
			ss.Start()
			ss.testAfterStartSyncUnlock.Store(nil)
			var acceptedDispatches atomic.Int32
			allowInitialChain := func(p *p2p.Peer, code byte, _ []byte) bool {
				if p == p3 && code == p2p.MsgSyncBlockChain {
					acceptedDispatches.Add(1)
					return true
				}
				return false
			}
			prevHook := testPeerTrySendHook.Swap(&allowInitialChain)
			defer testPeerTrySendHook.Store(prevHook)
			ss.StartSyncWithReason(p3, "r301a-recovery-dispatch-ok")
			if !ss.IsSyncing() || ss.preserveStagedOnStop.Load() || acceptedDispatches.Load() != 1 {
				t.Fatalf("R3-01a Case 3: successful initial dispatch did not clear deferred preservation: syncing=%v preserve=%v dispatches=%d",
					ss.IsSyncing(), ss.preserveStagedOnStop.Load(), acceptedDispatches.Load())
			}
		}

		// Case 3b (R3-01a fresh-service recovery, NO manual markStagedDiskPreserved):
		// A freshly constructed SyncService (preserveStagedOnStop==false) reopening a DB
		// with persisted staged rows #1..#3 MUST arm deferred preservation when startup
		// restores them, protecting against:
		// (i) post-unlock Stop() before dispatch,
		// (ii) failed initial enqueue followed by last-peer disconnect doReset(), and
		// (iii) clearing only once a second peer dispatches SYNC_BLOCK_CHAIN cleanly.
		{
			bc := makeTestChain(t)
			parent := bc.CurrentBlock().Hash()
			var blk3Hash tcommon.Hash
			for n := int64(1); n <= 3; n++ {
				blk := stubBlock(n, parent)
				if res := rawdb.WriteSyncStagedBlockRawAndProgress(bc.DB(), blk, rawOf(t, blk)); res.StageError != nil {
					t.Fatalf("Case 3b stage block #%d: %v", n, res.StageError)
				}
				if n == 3 {
					blk3Hash = blk.Hash()
				}
				parent = blk.Hash()
			}
			if err := rawdb.WriteStageProgressWithHash(bc.DB(), rawdb.StageSyncBodiesReady, 3, blk3Hash); err != nil {
				t.Fatalf("Case 3b write ready #3: %v", err)
			}

			// (i) Fresh service + post-unlock Stop() before dispatch!
			hFresh1 := NewTronHandler(bc, txpool.New(), nil)
			defer hFresh1.Stop()
			ssFresh1 := NewSyncService(bc, hFresh1)
			hFresh1.SetSyncService(ssFresh1)
			defer ssFresh1.Stop()
			if ssFresh1.preserveStagedOnStop.Load() {
				t.Fatal("Case 3b(i): fresh SyncService unexpectedly started with preserveStagedOnStop=true")
			}
			pF1, closeF1 := testPeer(t, "r301a-fresh-stop:18888")
			defer closeF1()
			hFresh1.mu.Lock()
			hFresh1.peers[pF1.ID()] = &peerState{peer: pF1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			hFresh1.mu.Unlock()

			var fresh1Dispatches atomic.Int32
			countF1 := func(p *p2p.Peer, code byte, _ []byte) bool {
				if p == pF1 && code == p2p.MsgSyncBlockChain {
					fresh1Dispatches.Add(1)
					return true
				}
				return false
			}
			prevF1 := testPeerTrySendHook.Swap(&countF1)
			defer testPeerTrySendHook.Store(prevF1)

			atF1Unlock := make(chan struct{})
			releaseF1Unlock := make(chan struct{})
			var f1Once sync.Once
			f1Hook := func() {
				f1Once.Do(func() {
					close(atF1Unlock)
					<-releaseF1Unlock
				})
			}
			ssFresh1.testAfterStartSyncUnlock.Store(&f1Hook)
			defer func() {
				ssFresh1.testAfterStartSyncUnlock.Store(nil)
				select {
				case <-releaseF1Unlock:
				default:
					close(releaseF1Unlock)
				}
			}()
			startF1Done := make(chan struct{})
			go func() {
				defer close(startF1Done)
				ssFresh1.StartSyncWithReason(pF1, "r301a-fresh-post-unlock-stop")
			}()
			select {
			case <-atF1Unlock:
			case <-time.After(3 * time.Second):
				t.Fatal("Case 3b(i): timed out waiting for testAfterStartSyncUnlock")
			}
			stopF1Done := make(chan struct{})
			go func() {
				defer close(stopF1Done)
				ssFresh1.Stop()
			}()
			waitF1Stop := time.After(3 * time.Second)
			for !ssFresh1.stopping.Load() {
				select {
				case <-waitF1Stop:
					t.Fatal("Case 3b(i): timed out waiting for Stop() to set stopping=true")
				case <-time.After(1 * time.Millisecond):
				}
			}
			close(releaseF1Unlock)
			<-startF1Done
			<-stopF1Done
			if fresh1Dispatches.Load() != 0 || !ssFresh1.preserveStagedOnStop.Load() {
				t.Fatalf("Case 3b(i): fresh service lost preservation on post-unlock Stop(): dispatches=%d preserve=%v",
					fresh1Dispatches.Load(), ssFresh1.preserveStagedOnStop.Load())
			}
			for n := uint64(1); n <= 3; n++ {
				if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
					t.Fatalf("Case 3b(i): fresh service wiped restored row #%d on post-unlock Stop(): ok=%v err=%v", n, ok, err)
				}
			}

			// (ii) Fresh service + failed enqueue followed by last-peer disconnect doReset()
			// MUST preserve rows #1..#3; (iii) subsequent second peer dispatch clears preservation!
			hFresh2 := NewTronHandler(bc, txpool.New(), nil)
			defer hFresh2.Stop()
			ssFresh2 := NewSyncService(bc, hFresh2)
			hFresh2.SetSyncService(ssFresh2)
			defer ssFresh2.Stop()
			pF2A, closeF2A := testPeer(t, "r301a-fresh-fail-a:18888")
			defer closeF2A()
			pF2B, closeF2B := testPeer(t, "r301a-fresh-ok-b:18888")
			defer closeF2B()
			hFresh2.mu.Lock()
			hFresh2.peers[pF2A.ID()] = &peerState{peer: pF2A, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			hFresh2.peers[pF2B.ID()] = &peerState{peer: pF2B, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			hFresh2.mu.Unlock()

			var f2Accepted atomic.Int32
			var f2RejectedA atomic.Int32
			var allowF2B atomic.Bool
			f2SendHook := func(p *p2p.Peer, code byte, _ []byte) bool {
				if code == p2p.MsgSyncBlockChain {
					if p == pF2A {
						f2RejectedA.Add(1)
						return false
					}
					if p == pF2B && allowF2B.Load() {
						f2Accepted.Add(1)
						return true
					}
				}
				return false
			}
			testPeerTrySendHook.Store(&f2SendHook)
			// Remove pF2B temporarily so joinAvailablePeers doesn't join it before disconnect test.
			hFresh2.mu.Lock()
			delete(hFresh2.peers, pF2B.ID())
			hFresh2.mu.Unlock()
			ssFresh2.StartSyncWithReason(pF2A, "r301a-fresh-failed-enqueue")
			if f2RejectedA.Load() != 1 || f2Accepted.Load() != 0 || !ssFresh2.preserveStagedOnStop.Load() {
				t.Fatalf("Case 3b(ii): failed enqueue state mismatch: rejectedA=%d accepted=%d preserve=%v",
					f2RejectedA.Load(), f2Accepted.Load(), ssFresh2.preserveStagedOnStop.Load())
			}
			// Last-peer disconnect triggers doReset() -> DeleteStagedBodies() MUST preserve #1..#3!
			ssFresh2.PeerDisconnected(pF2A)
			for n := uint64(1); n <= 3; n++ {
				if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
					t.Fatalf("Case 3b(ii): failed enqueue + disconnect wiped restored row #%d: ok=%v err=%v", n, ok, err)
				}
			}

			// (iii) Fresh service: pF2A fails initial enqueue (explicitly verify rejectedA==1
			// and preserved owners), then pF2B joins SAME gen and succeeds -> clears preservation!
			f2RejectedA.Store(0)
			hFresh3 := NewTronHandler(bc, txpool.New(), nil)
			defer hFresh3.Stop()
			ssFresh3 := NewSyncService(bc, hFresh3)
			hFresh3.SetSyncService(ssFresh3)
			defer ssFresh3.Stop()
			hFresh3.mu.Lock()
			hFresh3.peers[pF2A.ID()] = &peerState{peer: pF2A, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			hFresh3.mu.Unlock()
			allowF2B.Store(false)
			ssFresh3.StartSyncWithReason(pF2A, "r301a-fresh-peer-a-fail")
			if !ssFresh3.IsSyncing() || !ssFresh3.preserveStagedOnStop.Load() || f2RejectedA.Load() != 1 || f2Accepted.Load() != 0 {
				t.Fatalf("Case 3b(iii): after pF2A failed enqueue: syncing=%v preserve=%v rejectedA=%d accepted=%d",
					ssFresh3.IsSyncing(), ssFresh3.preserveStagedOnStop.Load(), f2RejectedA.Load(), f2Accepted.Load())
			}
			ssFresh3.stageDiskMu.Lock()
			for n := uint64(1); n <= 3; n++ {
				if !ssFresh3.stagedDiskOwner[n].preserved {
					ssFresh3.stageDiskMu.Unlock()
					t.Fatalf("Case 3b(iii): restored owner #%d not marked preserved after failed enqueue", n)
				}
			}
			ssFresh3.stageDiskMu.Unlock()
			gen3 := ssFresh3.sessionGenAtomic.Load()
			hFresh3.mu.Lock()
			hFresh3.peers[pF2B.ID()] = &peerState{peer: pF2B, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			hFresh3.mu.Unlock()
			allowF2B.Store(true)
			ssFresh3.StartSyncWithReason(pF2B, "r301a-fresh-peer-b-dispatch")
			if ssFresh3.sessionGenAtomic.Load() != gen3 || f2Accepted.Load() != 1 || ssFresh3.preserveStagedOnStop.Load() {
				t.Fatalf("Case 3b(iii): second-peer dispatch did not hand off same-gen preservation cleanly: gen=%d/%d accepted=%d preserve=%v",
					ssFresh3.sessionGenAtomic.Load(), gen3, f2Accepted.Load(), ssFresh3.preserveStagedOnStop.Load())
			}
			ssFresh3.stageDiskMu.Lock()
			for n := uint64(1); n <= 3; n++ {
				if ssFresh3.stagedDiskOwner[n].preserved {
					ssFresh3.stageDiskMu.Unlock()
					t.Fatalf("Case 3b(iii): restored owner #%d remained preserved after successful dispatch", n)
				}
			}
			ssFresh3.stageDiskMu.Unlock()

			// Case 3c (P2 R3-01a): Fresh SyncService.Stop() BEFORE first reconciled session
			// (both with no eligible peer AND while StartSyncWithReason is parked at
			// testBeforeStartSyncLock) MUST NOT erase persisted recovery rows or Ready #3!
			{
				ssFreshNoPeer := NewSyncService(bc, nil)
				ssFreshNoPeer.Stop()
				for n := uint64(1); n <= 3; n++ {
					if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
						t.Fatalf("Case 3c(no-peer): fresh Stop() wiped persisted row #%d: ok=%v err=%v", n, ok, err)
					}
				}
				if readyRow3, ok3, err3 := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageSyncBodiesReady); err3 != nil || !ok3 || readyRow3.BlockNum != 3 || readyRow3.BlockHash != blk3Hash {
					t.Fatalf("Case 3c(no-peer): fresh Stop() wiped Ready #3: row=%+v ok=%v err=%v", readyRow3, ok3, err3)
				}

				hFreshPreLock := NewTronHandler(bc, txpool.New(), nil)
				defer hFreshPreLock.Stop()
				ssFreshPreLock := NewSyncService(bc, hFreshPreLock)
				hFreshPreLock.SetSyncService(ssFreshPreLock)
				pPreLock, closePreLock := testPeer(t, "r301a-fresh-prelock:18888")
				defer closePreLock()
				hFreshPreLock.mu.Lock()
				hFreshPreLock.peers[pPreLock.ID()] = &peerState{peer: pPreLock, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
				hFreshPreLock.mu.Unlock()

				atPreLock := make(chan struct{})
				releasePreLock := make(chan struct{})
				var preLockOnce sync.Once
				preLockHook := func() {
					preLockOnce.Do(func() {
						close(atPreLock)
						<-releasePreLock
					})
				}
				ssFreshPreLock.testBeforeStartSyncLock.Store(&preLockHook)
				defer func() {
					ssFreshPreLock.testBeforeStartSyncLock.Store(nil)
					select {
					case <-releasePreLock:
					default:
						close(releasePreLock)
					}
				}()
				startPreDone := make(chan struct{})
				go func() {
					defer close(startPreDone)
					ssFreshPreLock.StartSyncWithReason(pPreLock, "r301a-prelock-stop")
				}()
				select {
				case <-atPreLock:
				case <-time.After(3 * time.Second):
					t.Fatal("Case 3c(pre-lock): timed out waiting for testBeforeStartSyncLock")
				}
				stopPreDone := make(chan struct{})
				go func() {
					defer close(stopPreDone)
					ssFreshPreLock.Stop()
				}()
				waitPreStop := time.After(3 * time.Second)
				for !ssFreshPreLock.stopping.Load() {
					select {
					case <-waitPreStop:
						t.Fatal("Case 3c(pre-lock): timed out waiting for Stop() to set stopping=true")
					case <-time.After(1 * time.Millisecond):
					}
				}
				close(releasePreLock)
				<-startPreDone
				<-stopPreDone
				for n := uint64(1); n <= 3; n++ {
					if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), n); err != nil || !ok {
						t.Fatalf("Case 3c(pre-lock): Stop() before reconciliation wiped row #%d: ok=%v err=%v", n, ok, err)
					}
				}
				if readyRow3, ok3, err3 := rawdb.ReadStageProgressRow(bc.DB(), rawdb.StageSyncBodiesReady); err3 != nil || !ok3 || readyRow3.BlockNum != 3 || readyRow3.BlockHash != blk3Hash {
					t.Fatalf("Case 3c(pre-lock): Stop() before reconciliation wiped Ready #3: row=%+v ok=%v err=%v", readyRow3, ok3, err3)
				}
			}

			// Case 3d (P1 R3-01a — fresh-service malformed restored body #2 deletion):
			// Persist structurally valid #1 (passing production syncBlockProtoValidator),
			// valid-header/malformed-nested-tx #2, structurally valid #3, and Ready #3.
			// Fresh startup with failed initial enqueue arms deferred recovery preservation
			// (preserved=true). Drain MUST delete malformed #2 from disk, retain valid #3
			// (verified under production validator), and rewind Ready cleanly to #1!
			{
				bcMal := makeTestChain(t)
				blkM1 := stubBlock(1, bcMal.CurrentBlock().Hash())
				blkM2 := stubBlock(2, blkM1.Hash())
				blkM3 := stubBlock(3, blkM2.Hash())
				rawM1 := rawOf(t, blkM1)
				rawM2 := append(rawOf(t, blkM2), 0x0a, 0x01, 0x80) // valid header, malformed nested tx
				rawM3 := rawOf(t, blkM3)
				if id2, err := types.BlockIDFromRaw(rawM2); err != nil || id2 != blkM2.ID() {
					t.Fatalf("Case 3d fixture id2=%+v err=%v", id2, err)
				}
				if _, err := types.UnmarshalBlock(rawM2); err == nil {
					t.Fatal("Case 3d fixture unexpectedly fully decoded")
				}
				for _, item := range []struct {
					id  types.BlockID
					raw []byte
				}{
					{blkM1.ID(), rawM1},
					{blkM2.ID(), rawM2},
					{blkM3.ID(), rawM3},
				} {
					if res := rawdb.WriteSyncStagedBlockRawIDAndProgress(bcMal.DB(), item.id, item.raw); res.StageError != nil {
						t.Fatalf("Case 3d stage #%d: %v", item.id.Num, res.StageError)
					}
				}
				if err := rawdb.WriteStageProgressWithHash(bcMal.DB(), rawdb.StageSyncBodiesReady, blkM3.Number(), blkM3.Hash()); err != nil {
					t.Fatalf("Case 3d write ready #3: %v", err)
				}

				hMal := NewTronHandler(bcMal, txpool.New(), nil)
				defer hMal.Stop()
				ssMal := NewSyncService(bcMal, hMal)
				hMal.SetSyncService(ssMal)
				defer ssMal.Stop()
				prodVal := ssMal.syncBlockProtoValidator()
				if err := prodVal(rawM1, blkM1); err != nil {
					t.Fatalf("Case 3d fixture #1 failed production validator: %v", err)
				}
				if err := prodVal(rawM3, blkM3); err != nil {
					t.Fatalf("Case 3d fixture #3 failed production validator: %v", err)
				}
				pMal, closeMal := testPeer(t, "r301a-malformed-fresh:18888")
				defer closeMal()
				hMal.mu.Lock()
				hMal.peers[pMal.ID()] = &peerState{peer: pMal, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
				hMal.mu.Unlock()

				rejectAllMal := func(*p2p.Peer, byte, []byte) bool { return false }
				prevMal := testPeerTrySendHook.Swap(&rejectAllMal)
				defer testPeerTrySendHook.Store(prevMal)

				ssMal.StartSyncWithReason(pMal, "r301a-malformed-recovery")
				if !ssMal.IsSyncing() || !ssMal.preserveStagedOnStop.Load() {
					t.Fatalf("Case 3d setup: expected active syncing with deferred preservation: syncing=%v preserve=%v",
						ssMal.IsSyncing(), ssMal.preserveStagedOnStop.Load())
				}
				// Run real production validator decode + commitDecodedBufferedBatchGen on
				// restored batch (verifying #2 is deleted from disk and Ready rewinds to #1!).
				ssMal.mu.Lock()
				peekMal := ssMal.runStagedBodyDrainLocked(time.Now()).Batch
				genMal := ssMal.sessionGen
				ssMal.mu.Unlock()
				decMal := syncdl.DecodeBufferedBatchWithValidator(&peekMal, prodVal)
				if decMal.Err == nil || decMal.Dropped.Num != 2 || len(peekMal.Blocks) != 1 || peekMal.Blocks[0].Hash() != blkM1.Hash() {
					t.Fatalf("Case 3d decode = %+v blocks=%d, want valid prefix #1 + malformed #2", decMal, len(peekMal.Blocks))
				}
				if _, _, err := ssMal.commitDecodedBufferedBatchGen(&peekMal, decMal, genMal, time.Now()); err != nil {
					t.Fatalf("Case 3d commitDecodedBufferedBatchGen failed under deferred recovery preservation: %v", err)
				}
				if _, okM2, errM2 := rawdb.ReadSyncStagedBlockRaw(bcMal.DB(), 2); errM2 != nil || okM2 {
					t.Fatalf("P1 R3-01a Case 3d: malformed restored row #2 remained on disk! ok=%v err=%v", okM2, errM2)
				}
				rowM3, okM3, errM3 := rawdb.ReadSyncStagedBlockRaw(bcMal.DB(), 3)
				if errM3 != nil || !okM3 || rowM3.Hash != blkM3.Hash() {
					t.Fatalf("Case 3d: valid suffix #3 lost: row=%+v ok=%v err=%v", rowM3, okM3, errM3)
				}
				// Independently verify preserved suffix #3 decodes validly under the production validator!
				suffixBatch := syncdl.BufferedBatch{Buffered: []syncdl.BufferedBlock{{Raw: rowM3.Raw, Hash: rowM3.Hash, Num: 3}}}
				decM3 := syncdl.DecodeBufferedBatchWithValidator(&suffixBatch, prodVal)
				if decM3.Err != nil || len(suffixBatch.Blocks) != 1 || suffixBatch.Blocks[0].Hash() != blkM3.Hash() {
					t.Fatalf("Case 3d: preserved suffix #3 failed production validator decode: dec=%+v blocks=%d", decM3, len(suffixBatch.Blocks))
				}
				if readyM, okReadyM, errReadyM := rawdb.ReadStageProgressRow(bcMal.DB(), rawdb.StageSyncBodiesReady); errReadyM != nil || !okReadyM || readyM.BlockNum != 1 || readyM.BlockHash != blkM1.Hash() {
					t.Fatalf("Case 3d: Ready after malformed #2 delete = (%+v, ok=%v, err=%v), want #1", readyM, okReadyM, errReadyM)
				}
				// Hard preservation MUST refuse deletion and return an error (never silent nil)!
				ssMal.markStagedDiskPreserved()
				ssMal.stageDiskMu.Lock()
				hardDelErr := ssMal.deleteOneStagedBlockCheckedLocked(bcMal.DB(), 3, blkM3.Hash(), genMal)
				ssMal.stageDiskMu.Unlock()
				if hardDelErr == nil {
					t.Fatal("Case 3d: hard-preserved row deletion returned nil instead of an error")
				}
				if _, okM3Still, errM3Still := rawdb.ReadSyncStagedBlockRaw(bcMal.DB(), 3); errM3Still != nil || !okM3Still {
					t.Fatalf("Case 3d: hard-preserved row #3 was deleted: ok=%v err=%v", okM3Still, errM3Still)
				}
			}
		}

		// Case 4 (R3-01a same-generation newer preservation event):
		// Generation G activates with deferred preservation (first enqueue fails).
		// Before any successful dispatch, drain hits a decode + metadata error DIRECTLY
		// inside deleteOneStagedBlockCheckedLocked (instrumented via key-specific fault
		// on staged block #1 so it cannot be masked by Ready refresh!) calling
		// markStagedDiskPreserved() and parks in testAfterDecodeCommitErr. A joining
		// peer B then dispatches SYNC_BLOCK_CHAIN for the SAME generation G. Peer B's
		// dispatch MUST NOT clear the newer preservation event, and concurrent Stop()
		// MUST preserve the unresolved staged row!
		{
			baseDB4 := ethrawdb.NewMemoryDatabase()
			stagedKey1 := append(syncStagedBlockKeyPrefixForTest(), 0, 0, 0, 0, 0, 0, 0, 1)
			fgdb4 := &failingGetDB{Database: baseDB4, failOnlyKey: stagedKey1}
			genesis4 := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
			if _, _, err := core.SetupGenesisBlock(fgdb4, genesis4); err != nil {
				t.Fatalf("Case 4 setup genesis: %v", err)
			}
			bc4, err := core.NewBlockChain(fgdb4, state.NewDatabase(fgdb4), params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("Case 4 new blockchain: %v", err)
			}
			t.Cleanup(func() { _ = bc4.Close() })
			h4 := NewTronHandler(bc4, txpool.New(), nil)
			defer h4.Stop()
			ss4 := NewSyncService(bc4, h4)
			h4.SetSyncService(ss4)
			defer ss4.Stop()

			p4A, close4A := testPeer(t, "r301a-samegen-a:18888")
			defer close4A()
			p4B, close4B := testPeer(t, "r301a-samegen-b:18888")
			defer close4B()
			h4.mu.Lock()
			h4.peers[p4A.ID()] = &peerState{peer: p4A, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			h4.mu.Unlock()

			good4Blk1 := stubBlock(1, bc4.CurrentBlock().Hash())
			if res := rawdb.WriteSyncStagedBlockRawAndProgress(baseDB4, good4Blk1, rawOf(t, good4Blk1)); res.StageError != nil {
				t.Fatalf("Case 4 stage block #1: %v", res.StageError)
			}

			var p4BDispatches atomic.Int32
			sendHook4 := func(p *p2p.Peer, code byte, _ []byte) bool {
				if p == p4B && code == p2p.MsgSyncBlockChain {
					p4BDispatches.Add(1)
					return true
				}
				return false
			}
			prev4 := testPeerTrySendHook.Swap(&sendHook4)
			defer testPeerTrySendHook.Store(prev4)

			// Activate generation G on p4A with failed initial enqueue -> deferred recovery preservation armed!
			ss4.StartSyncWithReason(p4A, "r301a-samegen-start")
			genG := ss4.sessionGenAtomic.Load()
			if !ss4.IsSyncing() || !ss4.preserveStagedOnStop.Load() {
				t.Fatalf("Case 4 setup: expected active syncing with deferred preservation: syncing=%v preserve=%v",
					ss4.IsSyncing(), ss4.preserveStagedOnStop.Load())
			}

			// Corrupt in-memory raw buffer entry for #1 so drainBufferedBlocks hits decode
			// failure + metadata lookup failure DIRECTLY inside deleteOneStagedBlockCheckedLocked!
			ss4.mu.Lock()
			ss4.blockBuffer[1] = syncdl.BufferedBlock{Raw: []byte{0x03}, Hash: good4Blk1.Hash(), Num: 1, Peer: p4A}
			ss4.bufferedHash[good4Blk1.Hash()] = struct{}{}
			ss4.blockPath[1] = good4Blk1.Hash()
			ss4.mu.Unlock()

			atErr4 := make(chan struct{})
			releaseErr4 := make(chan struct{})
			var err4Once sync.Once
			errHook4 := func() {
				err4Once.Do(func() {
					close(atErr4)
					<-releaseErr4
				})
			}
			ss4.testAfterDecodeCommitErr.Store(&errHook4)
			defer func() {
				ss4.testAfterDecodeCommitErr.Store(nil)
				select {
				case <-releaseErr4:
				default:
					close(releaseErr4)
				}
			}()
			// Inject a Delete-specific failure on staged key #1 so the test proves
			// commitDecodedBufferedBatchGen hit the deletion-error branch (:5013-5018)
			// inside deleteOneStagedBlockCheckedLocked (writeSyncBodiesReadyProgress
			// never calls Delete on staged key #1!).
			armFail4 := func() { fgdb4.failNextDelete.Store(true) }
			ss4.testBeforeDecodeCommit.Store(&armFail4)
			defer ss4.testBeforeDecodeCommit.Store(nil)

			drain4Done := make(chan struct{})
			go func() {
				defer close(drain4Done)
				ss4.drainBufferedBlocks()
			}()
			select {
			case <-atErr4:
			case <-time.After(3 * time.Second):
				t.Fatal("Case 4: timed out waiting for testAfterDecodeCommitErr")
			}
			ss4.testBeforeDecodeCommit.Store(nil)
			ss4.testAfterDecodeCommitErr.Store(nil)
			fgdb4.failNextDelete.Store(false)
			if fgdb4.matchedDeleteHits.Load() != 1 || fgdb4.matchedGetHits.Load() != 0 {
				t.Fatalf("Case 4: expected deleteOneStagedBlockCheckedLocked to hit staged #1 Delete fault once (and 0 Get faults), got deleteHits=%d getHits=%d",
					fgdb4.matchedDeleteHits.Load(), fgdb4.matchedGetHits.Load())
			}

			// Now join peer B in the EXACT SAME generation G and succeed SYNC_BLOCK_CHAIN dispatch!
			h4.mu.Lock()
			h4.peers[p4B.ID()] = &peerState{peer: p4B, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
			h4.mu.Unlock()
			ss4.StartSyncWithReason(p4B, "r301a-samegen-peer-b")
			if ss4.sessionGenAtomic.Load() != genG || p4BDispatches.Load() != 1 {
				t.Fatalf("Case 4: peer B did not dispatch in same gen G: gen=%d/%d dispatches=%d",
					ss4.sessionGenAtomic.Load(), genG, p4BDispatches.Load())
			}
			if !ss4.preserveStagedOnStop.Load() {
				t.Fatal("R3-01a Case 4: peer B same-generation dispatch cleared a newer preservation event!")
			}

			// Concurrent Stop() before deferred pause MUST preserve staged row #1!
			stop4Done := make(chan struct{})
			go func() {
				defer close(stop4Done)
				ss4.Stop()
			}()
			waitStop4 := time.After(3 * time.Second)
			for !ss4.stopping.Load() {
				select {
				case <-waitStop4:
					t.Fatal("Case 4: timed out waiting for Stop() to set stopping=true")
				case <-time.After(1 * time.Millisecond):
				}
			}
			close(releaseErr4)
			<-drain4Done
			<-stop4Done
			if row4, ok4, err4 := rawdb.ReadSyncStagedBlockMetadata(baseDB4, 1); err4 != nil || !ok4 || row4.Hash != good4Blk1.Hash() {
				t.Fatalf("R3-01a Case 4: staged row #1 lost on Stop() after same-gen dispatch + newer preservation: row=%+v ok=%v err=%v",
					row4, ok4, err4)
			}
		}
	})
}

type keyCaptureWriter struct {
	onPut func([]byte)
}

func (w *keyCaptureWriter) Put(key []byte, _ []byte) error {
	if w.onPut != nil {
		w.onPut(key)
	}
	return nil
}

func (w *keyCaptureWriter) Delete([]byte) error { return nil }

func syncStagedBlockKeyPrefixForTest() []byte {
	var captured []byte
	rec := &keyCaptureWriter{onPut: func(k []byte) { captured = append([]byte(nil), k...) }}
	_ = rawdb.WriteSyncStagedBlock(rec, stubBlock(1, tcommon.Hash{}))
	if len(captured) > 8 {
		return captured[:len(captured)-8]
	}
	return captured
}

type failingBatchDeleteDB struct {
	ethdb.Database
	stagedPrefix           []byte
	failWrite              atomic.Bool
	failStagedDeleteOnly   atomic.Bool
	failGet                atomic.Bool
	failStagedMetaGet      atomic.Bool
	failStagedMetaHas      atomic.Bool
	failGetFilter          atomic.Pointer[func([]byte) bool]
	failPutFilter          atomic.Pointer[func([]byte) bool]
	filteredPutFailBatches atomic.Int32
	onWriteHook            atomic.Pointer[func()]
	onDeleteHook           atomic.Pointer[func()]
	onGetHook              atomic.Pointer[func([]byte)]
}

func stageProgressKeyForTest(stage rawdb.StageID) []byte {
	tmp := ethrawdb.NewMemoryDatabase()
	if err := rawdb.WriteStageProgress(tmp, stage, 1); err != nil {
		return nil
	}
	it := tmp.NewIterator(nil, nil)
	defer it.Release()
	if it.Next() {
		return append([]byte(nil), it.Key()...)
	}
	return nil
}

func newFailingBatchDeleteDB(base ethdb.Database) *failingBatchDeleteDB {
	return &failingBatchDeleteDB{
		Database:     base,
		stagedPrefix: syncStagedBlockKeyPrefixForTest(),
	}
}

func (d *failingBatchDeleteDB) isStagedKey(key []byte) bool {
	return len(d.stagedPrefix) > 0 && bytes.HasPrefix(key, d.stagedPrefix)
}

func (d *failingBatchDeleteDB) Has(key []byte) (bool, error) {
	if d.failStagedMetaHas.Load() && d.isStagedKey(key) {
		return false, errors.New("injected metadata has failure")
	}
	return d.Database.Has(key)
}

func (d *failingBatchDeleteDB) Get(key []byte) ([]byte, error) {
	if hook := d.onGetHook.Load(); hook != nil && *hook != nil {
		(*hook)(key)
	}
	if d.failGet.Load() || (d.failStagedMetaGet.Load() && d.isStagedKey(key)) {
		return nil, errors.New("injected metadata get failure")
	}
	if filter := d.failGetFilter.Load(); filter != nil && *filter != nil && (*filter)(key) {
		return nil, errors.New("injected filtered get failure")
	}
	return d.Database.Get(key)
}

func (d *failingBatchDeleteDB) Put(key, value []byte) error {
	if filter := d.failPutFilter.Load(); filter != nil && *filter != nil && (*filter)(key) {
		return errors.New("injected filtered put failure")
	}
	return d.Database.Put(key, value)
}

type failingWriteBatch struct {
	ethdb.Batch
	db              *failingBatchDeleteDB
	hasStagedDelete bool
	hasFilteredPut  bool
}

func (b *failingWriteBatch) Put(key, value []byte) error {
	if filter := b.db.failPutFilter.Load(); filter != nil && *filter != nil && (*filter)(key) {
		b.hasFilteredPut = true
	}
	return b.Batch.Put(key, value)
}

func (b *failingWriteBatch) Delete(key []byte) error {
	if b.db.isStagedKey(key) {
		b.hasStagedDelete = true
	}
	return b.Batch.Delete(key)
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
	if b.hasFilteredPut {
		b.db.filteredPutFailBatches.Add(1)
		return errors.New("injected batch write failure")
	}
	if b.db.failWrite.Load() || (b.db.failStagedDeleteOnly.Load() && b.hasStagedDelete) {
		return errors.New("injected batch write failure")
	}
	return b.Batch.Write()
}

func (d *failingBatchDeleteDB) Delete(key []byte) error {
	if hook := d.onDeleteHook.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	if d.failWrite.Load() || (d.failStagedDeleteOnly.Load() && d.isStagedKey(key)) {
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

// failingGetDB injects targeted Get or Delete errors on a specific key
// to verify NET-21/NET-22 preserve staged rows on storage I/O errors.
type failingGetDB struct {
	ethdb.Database
	failNextGet       atomic.Bool
	failNextDelete    atomic.Bool
	failOnlyKey       []byte
	matchedGetHits    atomic.Int32
	matchedDeleteHits atomic.Int32
}

func (d *failingGetDB) Get(key []byte) ([]byte, error) {
	if d.failNextGet.Load() {
		if len(d.failOnlyKey) == 0 || bytes.Equal(key, d.failOnlyKey) {
			d.matchedGetHits.Add(1)
			return nil, errors.New("injected transient metadata read error")
		}
	}
	return d.Database.Get(key)
}

func (d *failingGetDB) Delete(key []byte) error {
	if d.failNextDelete.Load() {
		if len(d.failOnlyKey) == 0 || bytes.Equal(key, d.failOnlyKey) {
			d.matchedDeleteHits.Add(1)
			return errors.New("injected staged delete error")
		}
	}
	return d.Database.Delete(key)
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
	// Register LIFO defer AFTER defer ss.Stop() so any early t.Fatal releases
	// the parked drain BEFORE ss.Stop() waits for waitForDrain().
	defer func() {
		ss.testBeforeDecodeCommit.Store(nil)
		select {
		case <-releaseCommit:
		default:
			close(releaseCommit)
		}
	}()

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
	select {
	case <-drainDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for production drain goroutine to exit")
	}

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
	select {
	case <-drainErrDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for production drainErrDone to exit")
	}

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

	// (b2) R3-02: Concurrent Stop() arriving AFTER commitDecodedBufferedBatchGen
	// returns a metadata read error and BEFORE pauseSyncPreservingStagedIfGen runs
	// must still preserve unresolved staged rows across Stop()!
	{
		stopBaseDB := ethrawdb.NewMemoryDatabase()
		stopFGDB := &failingGetDB{Database: stopBaseDB}
		if _, _, err := core.SetupGenesisBlock(stopFGDB, genesis); err != nil {
			t.Fatalf("setup genesis stop db: %v", err)
		}
		bcStop, err := core.NewBlockChain(stopFGDB, state.NewDatabase(stopFGDB), params.MainnetChainConfig)
		if err != nil {
			t.Fatalf("new blockchain stop db: %v", err)
		}
		t.Cleanup(func() { _ = bcStop.Close() })
		ssStop := NewSyncService(bcStop, nil)
		defer ssStop.Stop()

		stopGood1 := stubBlock(1, bcStop.CurrentBlock().Hash())
		if err := rawdb.WriteSyncStagedBlock(stopBaseDB, stopGood1); err != nil {
			t.Fatalf("write staged block for stop test: %v", err)
		}
		ssStop.mu.Lock()
		ssStop.initSessionLocked(time.Now())
		badStopEntry := syncdl.BufferedBlock{Raw: []byte{0x03}, Hash: stopGood1.Hash(), Num: 1, Peer: pBad}
		ssStop.blockBuffer[1] = badStopEntry
		ssStop.bufferedHash[stopGood1.Hash()] = struct{}{}
		ssStop.blockPath[1] = stopGood1.Hash()
		ssStop.mu.Unlock()

		stopAfterErr := make(chan struct{})
		stopReleaseErr := make(chan struct{})
		var stopErrOnce sync.Once
		stopErrHook := func() {
			stopErrOnce.Do(func() {
				close(stopAfterErr)
				<-stopReleaseErr
			})
		}
		ssStop.testAfterDecodeCommitErr.Store(&stopErrHook)
		defer func() {
			ssStop.testAfterDecodeCommitErr.Store(nil)
			select {
			case <-stopReleaseErr:
			default:
				close(stopReleaseErr)
			}
		}()
		armStopFail := func() { stopFGDB.failNextGet.Store(true) }
		ssStop.testBeforeDecodeCommit.Store(&armStopFail)
		defer ssStop.testBeforeDecodeCommit.Store(nil)

		drainStopDone := make(chan struct{})
		go func() {
			defer close(drainStopDone)
			ssStop.drainBufferedBlocks()
		}()
		select {
		case <-stopAfterErr:
		case <-time.After(3 * time.Second):
			t.Fatal("R3-02 stop test: timed out waiting for testAfterDecodeCommitErr")
		}
		ssStop.testBeforeDecodeCommit.Store(nil)
		ssStop.testAfterDecodeCommitErr.Store(nil)
		stopFGDB.failNextGet.Store(false)

		preStopGen := ssStop.sessionGenAtomic.Load()
		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			ssStop.Stop()
		}()
		// Wait until Stop() sets stopping=true and bumps sessionGen (advancing into waitForDrain()).
		waitStop := time.After(3 * time.Second)
		for !ssStop.stopping.Load() || ssStop.sessionGenAtomic.Load() == preStopGen {
			select {
			case <-waitStop:
				t.Fatal("R3-02 stop test: timed out waiting for Stop() to bump sessionGen")
			case <-time.After(1 * time.Millisecond):
			}
		}

		close(stopReleaseErr)
		select {
		case <-drainStopDone:
		case <-time.After(3 * time.Second):
			t.Fatal("R3-02 stop test: timed out waiting for drainStopDone")
		}
		select {
		case <-stopDone:
		case <-time.After(3 * time.Second):
			t.Fatal("R3-02 stop test: timed out waiting for stopDone")
		}

		if !ssStop.preserveStagedOnStop.Load() {
			t.Fatal("R3-02: concurrent Stop() during decode cleanup error did not keep preserveStagedOnStop=true")
		}
		if rowStop, okStop, errStop := rawdb.ReadSyncStagedBlockMetadata(stopBaseDB, 1); errStop != nil || !okStop || rowStop.Hash != stopGood1.Hash() {
			t.Fatalf("R3-02: concurrent Stop() during decode cleanup error deleted staged row #1: row=%+v ok=%v err=%v", rowStop, okStop, errStop)
		}
	}

	// (c) R3-02: handleFetchedBlock stage failure pauses + resets atomically under
	// ss.mu (pauseSyncLocked) so a stale stage failure never pauses a replacement
	// session AND concurrent StartSyncWithReason racing while handleFetchedBlock
	// holds ss.mu on stageResult.Failed() is blocked until pause+reset finish.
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
	h3 := NewTronHandler(bc3, txpool.New(), nil)
	defer h3.Stop()
	ss3 := NewSyncService(bc3, h3)
	h3.SetSyncService(ss3)
	defer ss3.Stop()

	pStage, closeStage := testPeer(t, "stage-fail-peer:18888")
	defer closeStage()
	pAdmit3, closeAdmit3 := testPeer(t, "stage-fail-admit-peer:18888")
	defer closeAdmit3()
	h3.mu.Lock()
	h3.peers[pAdmit3.ID()] = &peerState{peer: pAdmit3, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 20}
	h3.mu.Unlock()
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

	rawSB1 := rawOf(t, sb1)
	stageFDB.failWrite.Store(true)
	stageDone := make(chan struct{})
	go func() {
		defer close(stageDone)
		ss3.HandleRawBlock(pStage, rawSB1)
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
	select {
	case <-stageDone:
	case <-time.After(3 * time.Second):
		t.Fatal("R3-02: timed out waiting for stageDone")
	}

	if ss3.IsPaused() || !ss3.IsSyncing() || ss3.sessionGenAtomic.Load() != genRep {
		t.Fatalf("R3-02: stale handleFetchedBlock stage failure disrupted replacement session: paused=%v syncing=%v gen=%d want=%d",
			ss3.IsPaused(), ss3.IsSyncing(), ss3.sessionGenAtomic.Load(), genRep)
	}

	// Case 2: Matching-gen stage failure holds ss.mu through pauseSyncLocked;
	// spawn concurrent StartSyncWithReason(pAdmit3) WHILE handleFetchedBlock holds
	// ss.mu inside stageResult.Failed() and prove pAdmit3 is never transiently admitted!
	var admit3Sends atomic.Int32
	countAdmit3Sends := func(p *p2p.Peer, _ byte, _ []byte) bool {
		if p == pAdmit3 {
			admit3Sends.Add(1)
		}
		return false
	}
	prevStageHook := testPeerTrySendHook.Swap(&countAdmit3Sends)
	defer testPeerTrySendHook.Store(prevStageHook)

	ss3.mu.Lock()
	psStage2, _ := ss3.addPeerStateLocked(pStage)
	markPendingLocked(ss3, psStage2, sb1.ID())
	genBeforeStagePause := ss3.sessionGen
	ss3.mu.Unlock()

	admit3AtLock := make(chan struct{})
	admit3Done := make(chan struct{})
	var admit3AtLockOnce sync.Once
	admit3Hook := func() {
		admit3AtLockOnce.Do(func() { close(admit3AtLock) })
	}
	ss3.testBeforeStartSyncLock.Store(&admit3Hook)
	defer ss3.testBeforeStartSyncLock.Store(nil)

	var stagePauseHookFired atomic.Bool
	var admit3TimedOut atomic.Bool
	beforeStagePause := func() {
		stagePauseHookFired.Store(true)
		go func() {
			defer close(admit3Done)
			ss3.StartSyncWithReason(pAdmit3, "concurrent-admit-during-stage-pause")
		}()
		select {
		case <-admit3AtLock:
		case <-time.After(2 * time.Second):
			admit3TimedOut.Store(true)
		}
	}
	ss3.testBeforeStagePauseLocked.Store(&beforeStagePause)
	defer ss3.testBeforeStagePauseLocked.Store(nil)

	var admit3Attached atomic.Int32
	noteAdmit3Attached := func() { admit3Attached.Add(1) }
	ss3.testAfterStartSyncUnlock.Store(&noteAdmit3Attached)
	defer ss3.testAfterStartSyncUnlock.Store(nil)

	stageFDB.failWrite.Store(true)
	ss3.HandleRawBlock(pStage, rawOf(t, sb1))
	stageFDB.failWrite.Store(false)
	if !stagePauseHookFired.Load() {
		t.Fatal("R3-02 Case 2: testBeforeStagePauseLocked hook did not fire")
	}
	if admit3TimedOut.Load() {
		t.Fatal("R3-02 Case 2: timed out waiting for concurrent StartSyncWithReason to reach ss3.mu.Lock")
	}
	select {
	case <-admit3Done:
	case <-time.After(2 * time.Second):
		t.Fatal("R3-02 Case 2: concurrent StartSyncWithReason did not finish after pauseSyncLocked")
	}
	if !ss3.IsPaused() || ss3.IsSyncing() || ss3.IsSyncPeer(pAdmit3.ID()) || admit3Sends.Load() != 0 || admit3Attached.Load() != 0 {
		t.Fatalf("R3-02 Case 2: stage failure allowed transient admission: paused=%v syncing=%v peerAdmitted=%v sends=%d attached=%d",
			ss3.IsPaused(), ss3.IsSyncing(), ss3.IsSyncPeer(pAdmit3.ID()), admit3Sends.Load(), admit3Attached.Load())
	}
	if gotGen := ss3.sessionGenAtomic.Load(); gotGen != genBeforeStagePause+1 {
		t.Fatalf("R3-02 Case 2: sessionGen advanced beyond single pause reset: got=%d want=%d", gotGen, genBeforeStagePause+1)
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

			var admitSentFrames atomic.Int32
			countAdmitFrames := func(p *p2p.Peer, _ byte, _ []byte) bool {
				if p == admitPeer {
					admitSentFrames.Add(1)
				}
				return false
			}
			prevAdmitSendHook := testPeerTrySendHook.Swap(&countAdmitFrames)
			defer testPeerTrySendHook.Store(prevAdmitSendHook)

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
			var admitAtLockTimedOut atomic.Bool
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
						admitAtLockTimedOut.Store(true)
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

			var admitAttached atomic.Int32
			noteAdmitAttached := func() { admitAttached.Add(1) }
			ssErr.testAfterStartSyncUnlock.Store(&noteAdmitAttached)
			defer ssErr.testAfterStartSyncUnlock.Store(nil)

			errDB.failWrite.Store(true)
			ssErr.finalizeDeferredBadSyncRejection(rej, false)
			errDB.failWrite.Store(false)

			if !admitSpawned.Load() {
				t.Fatalf("%s: DB failure hook never fired to spawn concurrent admission", errCase)
			}
			if admitAtLockTimedOut.Load() {
				t.Fatalf("%s: timed out waiting for concurrent StartSyncWithReason to reach ssErr.mu.Lock", errCase)
			}

			select {
			case <-admitDone:
			case <-time.After(2 * time.Second):
				t.Fatal("concurrent StartSyncWithReason did not finish after finalizeDeferredBadSyncRejection")
			}

			if !ssErr.IsPaused() || ssErr.IsSyncing() || ssErr.IsSyncPeer(admitPeer.ID()) || admitSentFrames.Load() != 0 || admitAttached.Load() != 0 {
				t.Fatalf("%s did not pause+reset atomically against concurrent admission: paused=%v syncing=%v peerAdmitted=%v sentFrames=%d attached=%d",
					errCase, ssErr.IsPaused(), ssErr.IsSyncing(), ssErr.IsSyncPeer(admitPeer.ID()), admitSentFrames.Load(), admitAttached.Load())
			}
			if gotGen := ssErr.sessionGenAtomic.Load(); gotGen != genErr+1 {
				t.Fatalf("%s allowed transient replacement sessionGen advance: got=%d want=%d", errCase, gotGen, genErr+1)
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

	// Remove existing matching StageSyncBodiesReady so the Put fault exercises a
	// genuinely missing frontier (while an already-matching row skips redundant Put).
	if err := rawdb.DeleteStageProgress(baseDB, rawdb.StageSyncBodiesReady); err != nil {
		t.Fatalf("delete StageSyncBodiesReady before write fault test: %v", err)
	}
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

	// First run a clean startup plan to repopulate StageSyncBodiesReady == #5, then
	// verify exact-match skip under failReadyPut while counting the exact steady-state
	// StageSyncBodiesReady Get() count so we fail specifically on Step 8 (CheckSyncPipelineOrder).
	ss.mu.Lock()
	cleanRes := ss.applySessionStartupPlan(bc.CurrentBlock(), startupPlan)
	ss.mu.Unlock()
	if cleanRes.Interrupted {
		t.Fatalf("clean startup plan unexpectedly interrupted: %+v", cleanRes)
	}
	fdb.stageGetCount.Store(0)
	fdb.countStageGets.Store(true)
	fdb.hitReadyPut.Store(false)
	fdb.failReadyPut.Store(true)
	ss.mu.Lock()
	exactRes := ss.applySessionStartupPlan(bc.CurrentBlock(), startupPlan)
	ss.mu.Unlock()
	fdb.failReadyPut.Store(false)
	fdb.countStageGets.Store(false)
	if fdb.hitReadyPut.Load() || exactRes.Interrupted {
		t.Fatalf("exact-match StageSyncBodiesReady issued redundant Put: hitReadyPut=%v interrupted=%v",
			fdb.hitReadyPut.Load(), exactRes.Interrupted)
	}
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
	// (a) Zero timer reallocations across 99 partial block receipts within fetchTimeout
	// under synctest virtual time (controlling BOTH time.Now() and real time.AfterFunc).
	synctest.Test(t, func(t *testing.T) {
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		defer ss.Stop()
		ss.fetchTimeout = 2 * time.Second

		c1, c2 := stdnet.Pipe()
		defer c1.Close()
		defer c2.Close()
		peer := p2p.NewPeer(c1, "lazy-timer-fast:18888", false, nil)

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
	})

	// (b) Virtual-clock + virtual-AfterFunc lazy re-arm proof under synctest:
	// partial receipts advance ps.fetchDeadline without reallocating fetchTimer,
	// real virtual time.AfterFunc triggers onFetchTimeoutBound which lazily re-arms
	// past initial deadline and d1, and times out cleanly at exact extended d2.
	synctest.Test(t, func(t *testing.T) {
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		defer ss.Stop()
		ss.fetchTimeout = 60 * time.Millisecond

		c1, c2 := stdnet.Pipe()
		defer c1.Close()
		defer c2.Close()
		peer := p2p.NewPeer(c1, "lazy-timer-stall:18888", false, nil)

		parent := bc.CurrentBlock().Hash()
		b1 := stubBlock(1, parent)
		b2 := stubBlock(2, b1.Hash())
		b3 := stubBlock(3, b2.Hash())

		t0 := time.Now()
		ss.mu.Lock()
		ss.initSessionLocked(t0)
		ps, _ := ss.addPeerStateLocked(peer)
		ps.inflight = 3
		for _, blk := range []*types.Block{b1, b2, b3} {
			ps.pending[blk.Hash()] = blk.Number()
			ps.pendingIDs[blk.Hash()] = blk.ID()
			ss.requested[blk.Hash()] = peer.ID()
		}
		ss.armPeerFetchTimerLocked(ps)
		d0 := ps.fetchDeadline
		seq0 := ps.fetchSeq
		timer0 := ps.fetchTimer
		ss.mu.Unlock()
		if !d0.Equal(t0.Add(60 * time.Millisecond)) {
			t.Fatalf("d0 = %v, want %v", d0, t0.Add(60*time.Millisecond))
		}

		// Deliver b1 at t0+30ms -> reuses timer0 and extends fetchDeadline to t0+90ms.
		time.Sleep(30 * time.Millisecond)
		if !ss.HandleRawBlock(peer, rawOf(t, b1)) {
			t.Fatal("b1 not consumed")
		}
		ss.mu.Lock()
		d1 := ps.fetchDeadline
		timerAfterB1 := ps.fetchTimer
		ss.mu.Unlock()
		if timerAfterB1 != timer0 || !d1.Equal(t0.Add(90*time.Millisecond)) {
			t.Fatalf("after b1: timerSame=%v d1=%v want %v", timerAfterB1 == timer0, d1, t0.Add(90*time.Millisecond))
		}

		// Advance virtual clock to t0+60ms -> initial AfterFunc fires & lazily re-arms for 30ms!
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		if !ss.IsSyncing() {
			t.Fatal("active peer timed out prematurely at initial 60ms deadline instead of lazy re-arming")
		}
		ss.mu.Lock()
		seq1 := ps.fetchSeq
		timer1 := ps.fetchTimer
		ss.mu.Unlock()
		if seq1 != seq0+1 || timer1 == nil || timer1 == timer0 {
			t.Fatalf("lazy re-arm did not advance timer/seq: seq=%d/%d timerSame=%v", seq1, seq0+1, timer1 == timer0)
		}

		// Deliver b2 at t0+75ms -> reuses timer1 and extends fetchDeadline to t0+135ms.
		time.Sleep(15 * time.Millisecond)
		if !ss.HandleRawBlock(peer, rawOf(t, b2)) {
			t.Fatal("b2 not consumed")
		}
		ss.mu.Lock()
		d2 := ps.fetchDeadline
		timerAfterB2 := ps.fetchTimer
		ss.mu.Unlock()
		if timerAfterB2 != timer1 || !d2.Equal(t0.Add(135*time.Millisecond)) {
			t.Fatalf("after b2: timerSame=%v d2=%v want %v", timerAfterB2 == timer1, d2, t0.Add(135*time.Millisecond))
		}

		// Advance past d1 (t0+90ms -> t0+95ms) -> second AfterFunc fired & lazily re-armed for 45ms!
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if !ss.IsSyncing() {
			t.Fatal("active peer timed out at d1 despite b2 extending fetchDeadline to d2")
		}
		ss.mu.Lock()
		seq2 := ps.fetchSeq
		ss.mu.Unlock()
		if seq2 != seq1+1 {
			t.Fatalf("second lazy re-arm did not advance fetchSeq: got %d want %d", seq2, seq1+1)
		}

		// Still alive at t0+134ms (1ms before d2), then times out cleanly at t0+136ms (1ms past d2)!
		time.Sleep(39 * time.Millisecond)
		synctest.Wait()
		if !ss.IsSyncing() {
			t.Fatal("peer timed out before final extended fetchDeadline d2")
		}
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		if ss.IsSyncing() {
			t.Fatal("stalled peer did not time out after reaching final fetchDeadline d2")
		}
	})

	// (c) End-to-end real time.AfterFunc wiring check with generous observation window.
	{
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		defer ss.Stop()
		ss.fetchTimeout = 40 * time.Millisecond

		peer, closePeer := testPeer(t, "real-timer-stall:18888")
		defer closePeer()
		b1 := stubBlock(1, bc.CurrentBlock().Hash())

		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ps, _ := ss.addPeerStateLocked(peer)
		ps.inflight = 1
		ps.pending[b1.Hash()] = b1.Number()
		ps.pendingIDs[b1.Hash()] = b1.ID()
		ss.requested[b1.Hash()] = peer.ID()
		ss.armPeerFetchTimerLocked(ps)
		ss.mu.Unlock()

		deadline := time.After(2 * time.Second)
		for ss.IsSyncing() {
			select {
			case <-deadline:
				t.Fatal("real fetchTimer stall did not time out within 2s")
			case <-time.After(5 * time.Millisecond):
			}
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
