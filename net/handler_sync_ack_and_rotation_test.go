package net

import (
	"fmt"
	stdnet "net"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestHandleChainInventoryMarksAndClearsPeerSawUsBehind(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 5; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.41:18888", false, h)
	peer.Start()
	defer peer.Stop()

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:      peer,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   5,
	}
	h.mu.Unlock()

	makeInv := func(remain int64, nums ...int64) []byte {
		ids := make([]*corepb.ChainInventory_BlockId, 0, len(nums))
		for _, n := range nums {
			hash := tcommon.Hash{byte(n)}
			ids = append(ids, &corepb.ChainInventory_BlockId{
				Hash:   hash[:],
				Number: n,
			})
		}
		payload, err := proto.Marshal(&corepb.ChainInventory{
			Ids:       ids,
			RemainNum: remain,
		})
		if err != nil {
			t.Fatalf("marshal ChainInventory: %v", err)
		}
		return payload
	}

	armProbe := func() {
		ss.mu.Lock()
		if ss.pendingChainProbes == nil {
			ss.pendingChainProbes = make(map[*p2p.Peer]pendingChainProbe)
		}
		ss.pendingChainProbes[peer] = pendingChainProbe{count: 1}
		ss.mu.Unlock()
	}

	// Multi-ID CHAIN_INVENTORY means java-tron kept/set needSyncFromUs=true.
	armProbe()
	ss.HandleChainInventory(peer, makeInv(0, 5, 6))
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	sawBehind := ps.peerSawUsBehind
	attempts := ps.syncAckAttempts
	remoteTip := ps.lastRemoteSyncTip
	h.mu.RUnlock()
	if !sawBehind || h.pendingSyncAckCount.Load() != 1 || attempts != 0 || remoteTip != 6 {
		t.Fatalf("after 2-ID inv: sawBehind=%v pending=%d attempts=%d remoteTip=%d, want true/1/0/6",
			sawBehind, h.pendingSyncAckCount.Load(), attempts, remoteTip)
	}

	// Non-zero remain with 1 ID keeps peerSawUsBehind armed without double counting.
	h.mu.Lock()
	h.peers[peer.ID()].syncAckAttempts = 2
	h.mu.Unlock()
	armProbe()
	ss.HandleChainInventory(peer, makeInv(3, 6))
	h.mu.RLock()
	sawBehind = h.peers[peer.ID()].peerSawUsBehind
	attempts = h.peers[peer.ID()].syncAckAttempts
	h.mu.RUnlock()
	if !sawBehind || h.pendingSyncAckCount.Load() != 1 || attempts != 2 {
		t.Fatalf("after remain>0 inv: sawBehind=%v pending=%d attempts=%d, want true/1/2",
			sawBehind, h.pendingSyncAckCount.Load(), attempts)
	}

	// Caught-up 1-ID CHAIN_INVENTORY with remain=0 clears peerSawUsBehind and resets attempts.
	armProbe()
	ss.HandleChainInventory(peer, makeInv(0, 6))
	h.mu.RLock()
	sawBehind = h.peers[peer.ID()].peerSawUsBehind
	attempts = h.peers[peer.ID()].syncAckAttempts
	h.mu.RUnlock()
	if sawBehind || h.pendingSyncAckCount.Load() != 0 || attempts != 0 {
		t.Fatalf("after 1-ID remain=0 inv: sawBehind=%v pending=%d attempts=%d, want false/0/0",
			sawBehind, h.pendingSyncAckCount.Load(), attempts)
	}
}

func TestLiveBlockImportTriggersPendingSyncAcksWithBackoff(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 20; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.42:18888", false, h)
	peer.Start()
	defer peer.Stop()

	bid15, ok := bc.BlockIDByNumber(15)
	if !ok {
		t.Fatal("missing block 15")
	}
	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:            peer,
		connState:       peerStateHandshaked,
		rl:              p2p.NewRateLimiter(),
		headNum:         15,
		headBlockID:     bid15.Hash,
		lowestBlockNum:  16, // exercise PeerLowestBlockNum clamping in SendSyncChainProbe
		peerSawUsBehind: true,
	}
	h.pendingSyncAckCount.Store(1)
	h.mu.Unlock()

	readProbe := func(wantAnchorMax uint64) *corepb.BlockInventory {
		t.Helper()
		code, payload, ok := readAppFrameFromPipe(t, c2)
		if !ok || code != p2p.MsgSyncBlockChain {
			t.Fatalf("expected MsgSyncBlockChain probe, ok=%v code=%#x", ok, code)
		}
		var inv corepb.BlockInventory
		if err := proto.Unmarshal(payload, &inv); err != nil {
			t.Fatalf("unmarshal SYNC_BLOCK_CHAIN: %v", err)
		}
		if len(inv.Ids) == 0 {
			t.Fatal("empty SYNC_BLOCK_CHAIN summary")
		}
		if gotLast := uint64(inv.Ids[len(inv.Ids)-1].Number); gotLast != wantAnchorMax {
			t.Fatalf("probe summary last block = %d, want %d", gotLast, wantAnchorMax)
		}
		// Clear pending probe entry on SyncService as if peer replied with 2-ID inv
		// (keeping peerSawUsBehind armed for backoff testing).
		ss.mu.Lock()
		if entry, exists := ss.pendingChainProbes[peer]; exists {
			if entry.timer != nil {
				entry.timer.Stop()
			}
			delete(ss.pendingChainProbes, peer)
		}
		ss.mu.Unlock()
		return &inv
	}

	// Live block import should asynchronously trigger SendPendingSyncAcks.
	h.recordLiveBlockImported(bc.CurrentBlock(), time.Millisecond, time.Now())
	inv1 := readProbe(20)
	if first := uint64(inv1.Ids[0].Number); first < 16 {
		t.Fatalf("probe first block = %d, want >= lowestBlockNum 16", first)
	}

	h.mu.RLock()
	attempts := h.peers[peer.ID()].syncAckAttempts
	h.mu.RUnlock()
	if attempts != 1 {
		t.Fatalf("syncAckAttempts after 1st probe = %d, want 1", attempts)
	}

	// Immediate retry must be suppressed by tier-1 backoff (2s).
	h.SendPendingSyncAcks()
	h.mu.RLock()
	attempts = h.peers[peer.ID()].syncAckAttempts
	h.mu.RUnlock()
	if attempts != 1 {
		t.Fatalf("immediate retry incremented syncAckAttempts to %d, want 1", attempts)
	}

	// After 2.5s (>= 2s tier-1 backoff), retry #2 fires.
	h.mu.Lock()
	h.peers[peer.ID()].lastSyncAckAt = time.Now().Add(-2500 * time.Millisecond)
	h.peers[peer.ID()].lastSyncChainSentAt = time.Time{}
	h.mu.Unlock()
	h.SendPendingSyncAcks()
	_ = readProbe(20)

	h.mu.RLock()
	attempts = h.peers[peer.ID()].syncAckAttempts
	h.mu.RUnlock()
	if attempts != 2 {
		t.Fatalf("syncAckAttempts after 2nd probe = %d, want 2", attempts)
	}

	// At attempts=2, tier-2 backoff is 10s, so 3s ago must NOT fire.
	h.mu.Lock()
	h.peers[peer.ID()].lastSyncAckAt = time.Now().Add(-3 * time.Second)
	h.peers[peer.ID()].lastSyncChainSentAt = time.Time{}
	h.mu.Unlock()
	h.SendPendingSyncAcks()
	h.mu.RLock()
	attempts = h.peers[peer.ID()].syncAckAttempts
	h.mu.RUnlock()
	if attempts != 2 {
		t.Fatalf("3s elapsed under 10s tier-2 backoff incremented attempts to %d, want 2", attempts)
	}

	// After 11s (>= 10s tier-2 backoff), retry #3 fires.
	h.mu.Lock()
	h.peers[peer.ID()].lastSyncAckAt = time.Now().Add(-11 * time.Second)
	h.peers[peer.ID()].lastSyncChainSentAt = time.Time{}
	h.mu.Unlock()
	h.SendPendingSyncAcks()
	_ = readProbe(20)

	h.mu.RLock()
	attempts = h.peers[peer.ID()].syncAckAttempts
	h.mu.RUnlock()
	if attempts != 3 {
		t.Fatalf("syncAckAttempts after 3rd probe = %d, want 3", attempts)
	}
}

func TestRotateSilentOutboundPeers(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 200; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{
		MaxPeers:             30,
		MaxOutboundPeers:     20,
		MinActiveConnections: 2,
		TrustIPs:             []string{"198.51.100.51"},
	}, h)
	h.SetServer(srv)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	h.silentOutboundMinAge = 100 * time.Millisecond
	h.silentOutboundQuietThreshold = 100 * time.Millisecond
	h.silentOutboundRotateInterval = 50 * time.Millisecond
	h.silentOutboundLagBlocks = 100

	now := time.Now()
	oldTime := now.Add(-10 * time.Minute)

	addOutPeer := func(idx int, addr string, head uint64, connectedAt, lastAct time.Time, sawBehind bool, ackAttempts int) (*p2p.Peer, stdnet.Conn) {
		c1, c2 := stdnet.Pipe()
		p := p2p.NewPeer(c1, addr, false, h)
		p.Start()
		ps := &peerState{
			peer:            p,
			connState:       peerStateHandshaked,
			rl:              p2p.NewRateLimiter(),
			headNum:         head,
			connectedAt:     connectedAt,
			peerSawUsBehind: sawBehind,
			syncAckAttempts: ackAttempts,
		}
		ps.recordBlockActivity(lastAct)
		h.mu.Lock()
		h.peers[p.ID()] = ps
		h.mu.Unlock()
		t.Cleanup(func() {
			p.Stop()
			c2.Close()
		})
		return p, c2
	}

	// 1. Healthy tip peer (lag=1 <= 100) — never rotated.
	_, connHealthy := addOutPeer(0, "198.51.100.50:18888", 199, oldTime, oldTime, false, 0)
	// 2. Trusted lagging peer — never rotated.
	_, connTrusted := addOutPeer(1, "198.51.100.51:18888", 10, oldTime, oldTime, false, 0)
	// 3. Lagging peer still inside sync-ack grace (attempts=1 < 3) — protected.
	pGrace, connGrace := addOutPeer(2, "198.51.100.52:18888", 10, oldTime, oldTime.Add(-time.Minute), true, 1)
	// 4. Silent lagging outbound peer — must be rotated.
	pSilent, connSilent := addOutPeer(3, "198.51.100.53:18888", 20, oldTime, oldTime, false, 0)
	_ = connHealthy
	_ = connTrusted

	// Skipped while syncing.
	ss.syncing.Store(true)
	h.rotateSilentOutboundPeers(now)
	ss.syncing.Store(false)
	if pSilent.IsClosed() {
		t.Fatal("silent outbound peer rotated while syncing")
	}

	// Not syncing: rotates pSilent (ignoring pGrace during ack grace, pTrusted, pHealthy).
	h.rotateSilentOutboundPeers(now)
	code, payload, ok := readAppFrameFromPipe(t, connSilent)
	if !ok || code != p2p.MsgDisconnect {
		t.Fatalf("expected pSilent disconnect, ok=%v code=%#x", ok, code)
	}
	var dm corepb.DisconnectMessage
	if err := proto.Unmarshal(payload, &dm); err != nil || dm.Reason != corepb.ReasonCode_TIME_OUT {
		t.Fatalf("disconnect reason = %v err=%v, want TIME_OUT", dm.Reason, err)
	}
	h.mu.Lock()
	delete(h.peers, pSilent.ID())
	// Exhaust pGrace's sync-ack grace attempts.
	h.peers[pGrace.ID()].syncAckAttempts = silentOutboundMinAckGrace
	h.mu.Unlock()

	// Rate-limited within rotateInterval (10ms < 50ms): pGrace must NOT be rotated yet.
	h.rotateSilentOutboundPeers(now.Add(10 * time.Millisecond))
	if pGrace.IsClosed() {
		t.Fatal("pGrace rotated within rate-limit interval")
	}

	// After rotateInterval (60ms >= 50ms): outboundCount=3 > minActive=2, so pGrace IS rotated.
	h.rotateSilentOutboundPeers(now.Add(60 * time.Millisecond))
	code, payload, ok = readAppFrameFromPipe(t, connGrace)
	if !ok || code != p2p.MsgDisconnect {
		t.Fatalf("expected pGrace disconnect after grace exhausted, ok=%v code=%#x", ok, code)
	}
	if err := proto.Unmarshal(payload, &dm); err != nil || dm.Reason != corepb.ReasonCode_TIME_OUT {
		t.Fatalf("pGrace disconnect reason = %v err=%v, want TIME_OUT", dm.Reason, err)
	}
	h.mu.Lock()
	delete(h.peers, pGrace.ID())
	h.mu.Unlock()

	// Add one more silent peer so outboundCount=3, then raise MinActiveConnections check:
	// with only 2 outbound peers remaining (<= minActive=2), no further rotation occurs.
	h.rotateSilentOutboundPeers(now.Add(200 * time.Millisecond))
	if len(h.peers) != 2 {
		t.Fatalf("remaining peers = %d, want 2", len(h.peers))
	}
	// Sanity check unused helper formatting import.
	_ = fmt.Sprintf("%d", len(h.peers))
}

func TestHandleInventoryUpdatesHeadAndActivityForCanonicalTipBlock(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 20; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.60:18888", false, h)
	peer.Start()
	defer peer.Stop()

	oldAct := time.Now().Add(-10 * time.Minute)
	ps := &peerState{
		peer:        peer,
		connState:   peerStateHandshaked,
		rl:          p2p.NewRateLimiter(),
		headNum:     5,
		connectedAt: oldAct,
	}
	ps.recordBlockActivity(oldAct)
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	sendBlockInv := func(hash tcommon.Hash) {
		payload, err := proto.Marshal(&corepb.Inventory{
			Type: corepb.Inventory_BLOCK,
			Ids:  [][]byte{hash[:]},
		})
		if err != nil {
			t.Fatalf("marshal Inventory: %v", err)
		}
		if !h.handleInventory(peer, ps, payload) {
			t.Fatal("handleInventory returned false")
		}
	}

	// 1. Fake hash at curHeadNum=20 must NOT advance headNum or block activity.
	var fakeHash tcommon.Hash
	fakeHash[7] = 20 // big-endian block num 20, wrong hash bytes
	fakeHash[31] = 0xfe
	sendBlockInv(fakeHash)
	h.mu.RLock()
	gotHead := ps.headNum
	h.mu.RUnlock()
	if gotHead != 5 || !ps.effectiveBlockActivityAt().Equal(oldAct) {
		t.Fatalf("fake hash mutated state: head=%d act=%v, want head=5 oldAct", gotHead, ps.effectiveBlockActivityAt())
	}

	// 2. Old lagging canonical block (num=5 == peerHead, lag=15 > 8) must NOT refresh activity.
	bid5, ok := bc.BlockIDByNumber(5)
	if !ok {
		t.Fatal("missing block 5")
	}
	sendBlockInv(bid5.Hash)
	if !ps.effectiveBlockActivityAt().Equal(oldAct) {
		t.Fatalf("replayed lagging block refreshed activity: got %v, want oldAct", ps.effectiveBlockActivityAt())
	}

	// 3. Verified canonical tip block (num=20 == curHeadNum) announced slightly
	// after a faster peer imported it MUST advance headNum and refresh block activity.
	bid20, ok := bc.BlockIDByNumber(20)
	if !ok {
		t.Fatal("missing block 20")
	}
	sendBlockInv(bid20.Hash)
	h.mu.RLock()
	gotHead = ps.headNum
	gotHash := ps.headBlockID
	h.mu.RUnlock()
	if gotHead != 20 || gotHash != bid20.Hash || !ps.effectiveBlockActivityAt().After(oldAct) {
		t.Fatalf("canonical tip INV failed to update peer state: head=%d hash=%x act=%v", gotHead, gotHash, ps.effectiveBlockActivityAt())
	}
}
