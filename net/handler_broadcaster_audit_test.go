package net

import (
	"bytes"
	"encoding/binary"
	"fmt"
	stdnet "net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// NET-01: Bounded advReqOrder / advReqBlkOrder across 50k request/complete cycles
// and generation-checked eviction so stale order entries never evict live re-requests.
func TestNET01_AdvReqOrderBoundedAndStaleEvictionSafe(t *testing.T) {
	ps := &peerState{}
	now := time.Now()

	// 1) 50,000 normal request/complete cycles (interleaved rolling window of 64 live items).
	const totalCycles = 50_000
	const window = 64
	for i := 0; i < totalCycles; i++ {
		var h tcommon.Hash
		binary.BigEndian.PutUint64(h[:8], uint64(i+1))
		ps.recordAdvRequestForType(corepb.Inventory_TRX, h, now)
		ps.recordAdvRequestForType(corepb.Inventory_BLOCK, h, now)
		if i >= window {
			var old tcommon.Hash
			binary.BigEndian.PutUint64(old[:8], uint64(i-window+1))
			ps.clearAdvRequest(old)
		}
	}
	for i := totalCycles - window; i < totalCycles; i++ {
		var old tcommon.Hash
		binary.BigEndian.PutUint64(old[:8], uint64(i+1))
		ps.clearAdvRequest(old)
	}

	ps.advReqMu.Lock()
	trxLen, trxCap := len(ps.advReqOrder), cap(ps.advReqOrder)
	blkLen, blkCap := len(ps.advReqBlkOrder), cap(ps.advReqBlkOrder)
	ps.advReqMu.Unlock()

	if trxLen != 0 || blkLen != 0 {
		t.Fatalf("expected empty order slices after all requests cleared, got trxLen=%d blkLen=%d", trxLen, blkLen)
	}
	if trxCap > 2*advRequestedMaxSize {
		t.Fatalf("advReqOrder capacity leaked: cap=%d > %d", trxCap, 2*advRequestedMaxSize)
	}
	if blkCap > 2*advRequestedBlockMaxSize {
		t.Fatalf("advReqBlkOrder capacity leaked: cap=%d > %d", blkCap, 2*advRequestedBlockMaxSize)
	}

	// 2) Re-request eviction safety: place a live anchor BEFORE target so
	// clearing target retains target's stale interior order slot instead of
	// trimming it immediately, then re-request target and fill to capacity.
	var anchor tcommon.Hash
	anchor[0] = 0x01
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, anchor, now)
	var target tcommon.Hash
	target[0] = 0xAA
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, target, now)
	ps.clearAdvRequest(target)

	ps.advReqMu.Lock()
	orderLenAfterClear := len(ps.advReqBlkOrder) - ps.advReqBlkHead
	ps.advReqMu.Unlock()
	if orderLenAfterClear < 2 {
		t.Fatalf("expected stale interior order entry for target to remain behind anchor, got len=%d", orderLenAfterClear)
	}

	// Re-request target (gets a newer sequence number).
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, target, now.Add(5*time.Second))

	// Fill up to exact advRequestedBlockMaxSize with live entries; at capacity,
	// provisional inserts must NOT evict any live accepted request, and once
	// anchor expires (>= advReceiveTimeout), pruning pops expired anchor and
	// walks right past target's stale interior entry without evicting live target.
	for i := 0; i < advRequestedBlockMaxSize-2; i++ {
		var h tcommon.Hash
		binary.BigEndian.PutUint64(h[8:16], uint64(i+100))
		if _, ok := ps.recordAdvRequestForType(corepb.Inventory_BLOCK, h, now.Add(6*time.Second)); !ok {
			t.Fatalf("expected live capacity slot %d to succeed", i)
		}
	}
	var overflowLive tcommon.Hash
	overflowLive[31] = 0xfe
	if _, ok := ps.recordAdvRequestForType(corepb.Inventory_BLOCK, overflowLive, now.Add(7*time.Second)); ok {
		t.Fatal("provisional insert at full live capacity unexpectedly evicted an earlier live request")
	}
	if !ps.hasAdvRequestForType(corepb.Inventory_BLOCK, anchor) || !ps.hasAdvRequestForType(corepb.Inventory_BLOCK, target) {
		t.Fatal("full-capacity refusal lost live anchor or target")
	}
	// Advance past anchor's advReceiveTimeout while target (at +5s) is still live:
	// pruning pops expired anchor AND walks through target's stale interior slot!
	if _, ok := ps.recordAdvRequestForType(corepb.Inventory_BLOCK, overflowLive, now.Add(advReceiveTimeout+time.Second)); !ok {
		t.Fatal("expected insert after anchor expiry to prune expired anchor and succeed")
	}
	if ps.hasAdvRequestForType(corepb.Inventory_BLOCK, anchor) {
		t.Fatal("expired anchor was not pruned at capacity")
	}
	if !ps.hasAdvRequestForType(corepb.Inventory_BLOCK, target) {
		t.Fatal("stale interior order entry prematurely evicted newer live re-requested hash")
	}
}

// NET-10: TronHandler.Stop blocks until in-flight TriggerPendingSyncAcks finishes.
func TestNET10_TriggerPendingSyncAcksJoinedByStop(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	t.Cleanup(func() { ss.Stop() })

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.10:18888", false, h)

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:            peer,
		connState:       peerStateHandshaked,
		headNum:         0,
		peerSawUsBehind: true,
	}
	h.mu.Unlock()
	h.pendingSyncAckCount.Store(1)

	entered := make(chan struct{})
	release := make(chan struct{})
	h.testBeforeSendSyncAck = func() {
		close(entered)
		<-release
	}

	h.TriggerPendingSyncAcks()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for TriggerPendingSyncAcks goroutine to start")
	}

	stopDone := make(chan struct{})
	go func() {
		h.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		t.Fatal("TronHandler.Stop returned before in-flight SendPendingSyncAcks exited")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("TronHandler.Stop did not return after SendPendingSyncAcks exited")
	}
}

// NET-12: Same-ID reconnect peer-instance safety:
// (a) stale processIncomingTx(oldPeer, badTx) does not mark new peer closing/bad,
// (b) pendingSyncAckCount returns to 0 after overlapping reconnect,
// (c) old OnPeerDisconnected does not wipe new peer's advFetching.
func TestNET12_SameIDReconnectPeerInstanceIsolation(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	t.Cleanup(func() { h.Stop() })

	const sameID = "198.51.100.12:18888"

	c1a, c1b := stdnet.Pipe()
	defer c1a.Close()
	defer c1b.Close()
	oldPeer := p2p.NewPeer(c1a, sameID, false, h)

	c2a, c2b := stdnet.Pipe()
	defer c2a.Close()
	defer c2b.Close()
	newPeer := p2p.NewPeer(c2a, sameID, false, h)

	// Connect oldPeer with peerSawUsBehind == true.
	h.OnPeerConnected(oldPeer)
	h.mu.Lock()
	h.peers[sameID].connState = peerStateHandshaked
	h.peers[sameID].peerSawUsBehind = true
	h.pendingSyncAckCount.Add(1)
	h.mu.Unlock()

	// Fast reconnect: newPeer replaces oldPeer under sameID BEFORE oldPeer's OnPeerDisconnected runs.
	h.OnPeerConnected(newPeer)
	h.mu.Lock()
	h.peers[sameID].connState = peerStateHandshaked
	h.mu.Unlock()

	if got := h.pendingSyncAckCount.Load(); got != 0 {
		t.Fatalf("pendingSyncAckCount after overlapping reconnect = %d, want 0 (leaked)", got)
	}

	// Reserve an advFetching hash for newPeer.
	newHash := tcommon.Hash{0x42}
	if !h.reserveAdvFetchForPeerInstance(newHash, newPeer, time.Now()) {
		t.Fatal("expected reserveAdvFetchForPeerInstance for newPeer to succeed")
	}

	// Delayed invalid TX from oldPeer triggers rejectBadProtocol(oldPeer, ...).
	badTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{}, // no contract -> ErrNoContract (poisoning error)
	})
	h.processIncomingTx(oldPeer, badTx)

	newPS := h.lookupPeerState(newPeer)
	if newPS == nil || newPS.closing.Load() || newPS.connState != peerStateHandshaked {
		t.Fatalf("stale oldPeer disconnect corrupted live replacement peer state: ps=%+v", newPS)
	}

	// Late OnPeerDisconnected(oldPeer) must NOT wipe newPeer's advFetching reservation or h.peers[sameID].
	h.OnPeerDisconnected(oldPeer)
	if h.lookupPeerState(newPeer) != newPS {
		t.Fatal("stale OnPeerDisconnected(oldPeer) evicted live newPeer from h.peers")
	}
	if h.reserveAdvFetchForPeerInstance(newHash, newPeer, time.Now()) {
		t.Fatal("stale OnPeerDisconnected(oldPeer) wiped live newPeer's advFetching reservation")
	}

	// Stale-instance lookups for oldPeer must never observe or mutate newPeer's state.
	h.mu.Lock()
	newPS.headNum = 500
	newPS.lowestBlockNum = 10
	newPS.lastSyncBlockNum = 400
	newPS.hasLastSync = true
	h.mu.Unlock()
	if got := h.PeerHead(oldPeer); got != 0 {
		t.Fatalf("PeerHead(oldPeer) = %d, want 0", got)
	}
	if got := h.PeerLowestBlockNum(oldPeer); got != 0 {
		t.Fatalf("PeerLowestBlockNum(oldPeer) = %d, want 0", got)
	}
	if canServe, _, _ := h.syncPeerCanServe(oldPeer, 100); canServe {
		t.Fatal("syncPeerCanServe(oldPeer) returned true for superseded peer")
	}
	if h.canSendFreshSyncChain(oldPeer, 0) {
		t.Fatal("canSendFreshSyncChain(oldPeer) returned true for superseded peer")
	}
	if _, ok := h.PeerLastSyncBlockNumForPeer(oldPeer); ok {
		t.Fatal("PeerLastSyncBlockNumForPeer(oldPeer) matched replacement peer")
	}
	h.UpdatePeerSyncServeStateForPeer(oldPeer, true, 99, 999)
	if last, ok := h.PeerLastSyncBlockNumForPeer(newPeer); !ok || last != 400 {
		t.Fatalf("UpdatePeerSyncServeStateForPeer(oldPeer) overwrote newPeer state: last=%d ok=%v", last, ok)
	}

	// Periodic timeout snapshot race: snapshot oldInitPeer in peerStateInit with
	// expired connectedAt, pause after snapshot, replace sameID with handshaked
	// freshPeer, resume checkPeriodicTimeouts -> freshPeer must remain handshaked & open.
	const snapID = "198.51.100.13:18888"
	cs1, cs2 := stdnet.Pipe()
	defer cs1.Close()
	defer cs2.Close()
	oldInit := p2p.NewPeer(cs1, snapID, false, h)

	cf1, cf2 := stdnet.Pipe()
	defer cf1.Close()
	defer cf2.Close()
	freshPeer := p2p.NewPeer(cf1, snapID, false, h)
	freshPS := &peerState{peer: freshPeer, connState: peerStateHandshaked, connectedAt: time.Now()}

	h.mu.Lock()
	h.peers[snapID] = &peerState{
		peer:        oldInit,
		connState:   peerStateInit,
		connectedAt: time.Now().Add(-time.Hour),
	}
	h.mu.Unlock()

	snapPaused := make(chan struct{})
	snapResume := make(chan struct{})
	h.testAfterPeriodicSnapshot = func() {
		close(snapPaused)
		<-snapResume
	}
	checkDone := make(chan struct{})
	go func() {
		defer close(checkDone)
		h.checkPeerStatus(time.Now())
	}()
	select {
	case <-snapPaused:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for periodic timeout snapshot barrier")
	}
	h.mu.Lock()
	h.peers[snapID] = freshPS
	h.mu.Unlock()
	close(snapResume)
	<-checkDone
	h.testAfterPeriodicSnapshot = nil

	h.mu.RLock()
	curFresh := h.peers[snapID]
	freshState := curFresh.connState
	h.mu.RUnlock()
	if curFresh != freshPS || freshState != peerStateHandshaked || freshPS.closing.Load() || freshPeer.IsClosed() {
		t.Fatalf("stale periodic timeout corrupted replacement peer: ps=%v state=%v closing=%v closed=%v",
			curFresh == freshPS, freshState, freshPS.closing.Load(), freshPeer.IsClosed())
	}
}

// NET-13: Hedged block fetch must not disconnect honest second responder while
// InsertBlock is still in flight, and inserts block once.
func TestNET13_HedgedBlockConcurrentSecondResponderAccepted(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	t.Cleanup(func() { h.Stop() })

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     1,
				Timestamp:  time.Now().UnixMilli(),
				ParentHash: bc.CurrentBlock().Hash().Bytes(),
			},
		},
	})
	blkHash := blk.Hash()
	rawBlk, err := proto.Marshal(blk.Proto())
	if err != nil {
		t.Fatal(err)
	}

	c1a, c1b := stdnet.Pipe()
	defer c1a.Close()
	defer c1b.Close()
	p1 := p2p.NewPeer(c1a, "198.51.100.13:18888", false, h)

	c2a, c2b := stdnet.Pipe()
	defer c2a.Close()
	defer c2b.Close()
	p2 := p2p.NewPeer(c2a, "198.51.100.14:18888", false, h)

	c3a, c3b := stdnet.Pipe()
	defer c3a.Close()
	defer c3b.Close()
	p3Unsolicited := p2p.NewPeer(c3a, "198.51.100.15:18888", false, h)

	now := time.Now()
	ps1 := &peerState{peer: p1, connState: peerStateHandshaked}
	ps2 := &peerState{peer: p2, connState: peerStateHandshaked}
	ps3 := &peerState{peer: p3Unsolicited, connState: peerStateHandshaked}
	ps1.recordAdvRequestForType(corepb.Inventory_BLOCK, blkHash, now)
	ps2.recordAdvRequestForType(corepb.Inventory_BLOCK, blkHash, now)

	h.mu.Lock()
	h.peers[p1.ID()] = ps1
	h.peers[p2.ID()] = ps2
	h.peers[p3Unsolicited.ID()] = ps3
	h.mu.Unlock()

	h.fetchBlockMu.Lock()
	h.inFlightBlock = &inFlightNextBlock{
		hash:       blkHash,
		num:        1,
		peer:       p1,
		startedAt:  now,
		attempts:   2,
		triedPeers: map[string]struct{}{p1.ID(): {}, p2.ID(): {}},
	}
	h.hedgedOriginPeers[blkHash] = []*p2p.Peer{p1, p2}
	h.fetchBlockMu.Unlock()

	entered := make(chan struct{})
	release := make(chan struct{})
	var insertStarts atomic.Int32
	h.testBeforeInsertAdvBlock = func(hash tcommon.Hash) {
		if hash == blkHash && insertStarts.Add(1) == 1 {
			close(entered)
			<-release
		}
	}

	p2Done := make(chan bool, 1)
	go func() {
		p2Done <- h.handleBlock(p2, rawBlk)
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for p2 to enter InsertBlock barrier")
	}

	// While p2 is paused mid-InsertBlock, p1 delivers its solicited hedged reply:
	// must return true without disconnecting p1 and without running a second InsertBlock!
	if !h.handleBlock(p1, rawBlk) {
		t.Fatal("honest hedged second responder p1 was rejected with BAD_PROTOCOL")
	}
	if ps1.closing.Load() {
		t.Fatal("honest hedged second responder p1 was marked closing")
	}

	// Meanwhile an unsolicited peer p3 delivering the same block mid-InsertBlock IS rejected.
	if h.handleBlock(p3Unsolicited, rawBlk) {
		t.Fatal("expected unsolicited peer p3 to be rejected with BAD_PROTOCOL")
	}
	if !ps3.closing.Load() {
		t.Fatal("expected unsolicited peer p3 to be marked closing")
	}

	close(release)
	if !<-p2Done {
		t.Fatal("expected p2 handleBlock to succeed")
	}
	if got := insertStarts.Load(); got != 1 {
		t.Fatalf("expected InsertBlock path to execute once, got %d", got)
	}
	if bc.CurrentBlock().Number() != 1 {
		t.Fatalf("expected canonical head == 1, got %d", bc.CurrentBlock().Number())
	}
}

// NET-14: Dropped TrySend rolls back advRequested, advFetching, inFlightBlock,
// and BroadcastService/RelayService advSpread tracking.
func TestNET14_TrySendDropRollbacks(t *testing.T) {
	bc := makeTestChain(t)
	bs := NewBroadcastService(nil)
	h := NewTronHandler(bc, txpool.New(), bs)
	t.Cleanup(func() { h.Stop() })

	// Force all peerTrySend calls to simulate saturated queue drops.
	dropAll := func(_ *p2p.Peer, _ byte, _ []byte) bool { return false }
	prevHook := testPeerTrySendHook.Swap(&dropAll)
	t.Cleanup(func() { testPeerTrySendHook.Store(prevHook) })
	t.Cleanup(func() { bs.Stop() })

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.16:18888", false, h)
	ps := &peerState{peer: peer, connState: peerStateHandshaked}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	// 1) Dropped FETCH_INV_DATA in handleInventory rolls back advRequested, advFetching,
	// inFlightBlock, AND restores unexpired advBlockOffer.
	var blkHash tcommon.Hash
	binary.BigEndian.PutUint64(blkHash[:8], 1)
	blkHash[31] = 0x77
	invBytes, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{blkHash[:]},
	})
	h.handleInventory(peer, ps, invBytes)

	if ps.hasAdvRequest(blkHash) {
		t.Fatal("dropped FETCH_INV_DATA left phantom advRequested entry")
	}
	if !ps.hasFreshAdvBlockOffer(blkHash, time.Now(), advReceiveTimeout) {
		t.Fatal("dropped FETCH_INV_DATA in handleInventory failed to restore unexpired advBlockOffer")
	}
	if !h.reserveAdvFetchForPeerInstance(blkHash, peer, time.Now()) {
		t.Fatal("dropped FETCH_INV_DATA left phantom advFetching reservation")
	}
	h.clearAdvFetching(blkHash)
	if h.hasActiveInFlightNextBlock(1, time.Now()) {
		t.Fatal("dropped FETCH_INV_DATA left phantom inFlightBlock")
	}

	// 1b) Hedged fetch rollback: (i) active fetch restores attempts + unexpired offer;
	// (ii) primary completion DURING failed final-attempt TrySend must NOT resurrect
	// inFlightBlock or restore the offer.
	cAlt1, cAlt2 := stdnet.Pipe()
	defer cAlt1.Close()
	defer cAlt2.Close()
	altPeer := p2p.NewPeer(cAlt1, "198.51.100.17:18888", false, h)
	altPS := &peerState{peer: altPeer, connState: peerStateHandshaked}
	h.mu.Lock()
	h.peers[altPeer.ID()] = altPS
	h.mu.Unlock()

	now := time.Now()
	altPS.recordAdvBlockOffer(blkHash, 1, now)
	h.fetchBlockTimeout = 50 * time.Millisecond
	h.fetchBlockMu.Lock()
	h.inFlightBlock = &inFlightNextBlock{
		hash:        blkHash,
		num:         1,
		peer:        peer,
		startedAt:   now.Add(-200 * time.Millisecond),
		lastAttempt: now.Add(-200 * time.Millisecond),
		attempts:    maxHedgedBlockAttempts - 1, // this hedge hits maxHedgedBlockAttempts
		triedPeers:  map[string]struct{}{peer.ID(): {}},
	}
	h.fetchBlockMu.Unlock()

	// (i) Failed alternate send while primary is still pending rolls back attempts & restores offer.
	if !h.checkHedgedBlockFetch(now) {
		t.Fatal("expected checkHedgedBlockFetch to keep watching after failed send while primary still pending")
	}
	h.fetchBlockMu.Lock()
	fbAfterFail := h.inFlightBlock
	attemptsAfterFail := 0
	if fbAfterFail != nil {
		attemptsAfterFail = fbAfterFail.attempts
	}
	h.fetchBlockMu.Unlock()
	if fbAfterFail == nil || attemptsAfterFail != maxHedgedBlockAttempts-1 {
		t.Fatalf("failed hedge did not roll back attempts cleanly: fb=%v attempts=%d", fbAfterFail != nil, attemptsAfterFail)
	}
	if !altPS.hasFreshAdvBlockOffer(blkHash, time.Now(), advReceiveTimeout) {
		t.Fatal("failed hedge while fetch active did not restore unexpired advBlockOffer")
	}

	// (ii) Primary completes block DURING the failed final-attempt alternate TrySend:
	// must NOT resurrect h.inFlightBlock and must NOT restore altPS's offer.
	completeDuringDrop := func(p *p2p.Peer, code byte, _ []byte) bool {
		if p == altPeer && code == p2p.MsgFetchInvData {
			h.stopInFlightNextBlock(blkHash)
			h.completeNextBlockFetch(blkHash)
		}
		return false
	}
	testPeerTrySendHook.Store(&completeDuringDrop)
	if h.checkHedgedBlockFetch(now) {
		t.Fatal("checkHedgedBlockFetch kept watching even though primary completed during failed send")
	}
	h.fetchBlockMu.Lock()
	resurrected := h.inFlightBlock != nil
	h.fetchBlockMu.Unlock()
	if resurrected {
		t.Fatal("failed hedge rollback resurrected completed inFlightBlock")
	}
	if altPS.hasFreshAdvBlockOffer(blkHash, time.Now(), advReceiveTimeout) {
		t.Fatal("failed hedge restored advBlockOffer after primary already completed the block")
	}

	// (iii) handleInventory failed primary send AFTER a concurrent hedge already
	// incremented trackedInFlight.attempts > 1 must keep h.inFlightBlock active
	// and strip only the failed primary peer from hedgedOriginPeers and triedPeers.
	var blkHashHedge tcommon.Hash
	binary.BigEndian.PutUint64(blkHashHedge[:8], 1)
	blkHashHedge[31] = 0x5d
	hedgeDuringPrimaryDrop := func(p *p2p.Peer, code byte, _ []byte) bool {
		if p == peer && code == p2p.MsgFetchInvData {
			h.fetchBlockMu.Lock()
			if h.inFlightBlock != nil && h.inFlightBlock.hash == blkHashHedge {
				h.inFlightBlock.attempts = 2
				h.inFlightBlock.triedPeers[altPeer.ID()] = struct{}{}
				if h.hedgedOriginPeers == nil {
					h.hedgedOriginPeers = make(map[tcommon.Hash][]*p2p.Peer)
				}
				h.hedgedOriginPeers[blkHashHedge] = []*p2p.Peer{peer, altPeer}
			}
			h.fetchBlockMu.Unlock()
		}
		return false
	}
	testPeerTrySendHook.Store(&hedgeDuringPrimaryDrop)
	invPayloadHedge, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{blkHashHedge[:]},
	})
	h.handleInventory(peer, ps, invPayloadHedge)
	h.fetchBlockMu.Lock()
	keptFB := h.inFlightBlock
	originPeersAfter := append([]*p2p.Peer(nil), h.hedgedOriginPeers[blkHashHedge]...)
	_, primaryStillTried := map[string]struct{}{}[""]
	if keptFB != nil {
		_, primaryStillTried = keptFB.triedPeers[peer.ID()]
	}
	h.inFlightBlock = nil
	delete(h.hedgedOriginPeers, blkHashHedge)
	h.fetchBlockMu.Unlock()
	if keptFB == nil || keptFB.hash != blkHashHedge {
		t.Fatal("failed primary handleInventory cleared h.inFlightBlock despite active concurrent hedge (attempts > 1)")
	}
	if primaryStillTried {
		t.Fatal("failed primary peer remained in triedPeers after rollback")
	}
	if len(originPeersAfter) != 1 || originPeersAfter[0] != altPeer {
		t.Fatalf("hedgedOriginPeers after failed primary rollback = %v, want only [altPeer]", originPeersAfter)
	}

	// (iv) R3-07: Concurrent primary + hedge send failures in BOTH orders must
	// clear h.inFlightBlock (leaving zero phantom tracker) and restore offers.
	// Order A: hedge reserves (attempts=2) -> primary fails FIRST -> hedge fails SECOND.
	{
		var hA tcommon.Hash
		binary.BigEndian.PutUint64(hA[:8], 1)
		hA[31] = 0x6a
		altPS.recordAdvBlockOffer(hA, 1, now)
		h.fetchBlockTimeout = 50 * time.Millisecond
		hedgeStarted := make(chan struct{})
		releaseHedgeSend := make(chan struct{})
		defer func() {
			select {
			case <-releaseHedgeSend:
			default:
				close(releaseHedgeSend)
			}
		}()
		hedgeDone := make(chan bool, 1)
		primaryFailedFirst := make(chan struct{})
		var hedgeHookOnce sync.Once
		var altSendAttempted, hedgeStartedTimedOut atomic.Bool
		orderAHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			if p == peer {
				// Pause primary send until hedge has reserved attempts=2 and entered its TrySend.
				h.fetchBlockMu.Lock()
				if h.inFlightBlock != nil && h.inFlightBlock.hash == hA {
					h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
				}
				h.fetchBlockMu.Unlock()
				go func() {
					hedgeDone <- h.checkHedgedBlockFetch(now)
				}()
				select {
				case <-hedgeStarted:
				case <-time.After(2 * time.Second):
					hedgeStartedTimedOut.Store(true)
				}
				// Primary fails FIRST!
				return false
			}
			if p == altPeer {
				altSendAttempted.Store(true)
				hedgeHookOnce.Do(func() {
					close(hedgeStarted)
					<-releaseHedgeSend
				})
				// Hedge fails SECOND!
				return false
			}
			return false
		}
		testPeerTrySendHook.Store(&orderAHook)
		invA, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hA[:]}})
		go func() {
			h.handleInventory(peer, ps, invA)
			close(primaryFailedFirst)
		}()
		select {
		case <-primaryFailedFirst:
		case <-time.After(2 * time.Second):
			t.Fatal("Order A: timed out waiting for primary rollback")
		}
		if hedgeStartedTimedOut.Load() {
			t.Fatal("Order A: timed out waiting for hedge to enter TrySend")
		}
		if !altSendAttempted.Load() {
			t.Fatal("Order A: alternate peer send was never attempted")
		}
		// After primary rolled back while hedge is still in-flight:
		// (1) tracker stays alive with attempts=1,
		// (2) R3-07: advFetching remains reserved so a 3rd peer INV does NOT dispatch
		//     an untracked duplicate fetch (records offer only)!
		h.fetchBlockMu.Lock()
		midFB := h.inFlightBlock
		midAttempts := 0
		if midFB != nil {
			midAttempts = midFB.attempts
		}
		h.fetchBlockMu.Unlock()
		if midFB == nil || midAttempts != 1 {
			t.Fatalf("Order A: expected tracker alive with attempts=1 while hedge in-flight, got fb=%v attempts=%d", midFB != nil, midAttempts)
		}
		thirdPeer, closeThird := testPeer(t, "198.51.100.99:18888")
		defer closeThird()
		thirdPS := &peerState{peer: thirdPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[thirdPeer.ID()] = thirdPS
		h.mu.Unlock()
		var thirdPeerSends atomic.Int32
		orderAThirdHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if p == thirdPeer && code == p2p.MsgFetchInvData {
				thirdPeerSends.Add(1)
			}
			return false
		}
		testPeerTrySendHook.Store(&orderAThirdHook)
		h.handleInventory(thirdPeer, thirdPS, invA)
		if got := thirdPeerSends.Load(); got != 0 {
			t.Fatalf("R3-07: 3rd peer INV dispatched %d untracked duplicate fetch(es) while hedge was surviving", got)
		}
		if !thirdPS.hasFreshAdvBlockOffer(hA, time.Now(), advReceiveTimeout) {
			t.Fatal("R3-07: 3rd peer INV did not record adv offer while hedge was surviving")
		}
		testPeerTrySendHook.Store(&orderAHook)

		// Now let hedge fail too -> tracker MUST be cleared to nil AND advFetching released!
		close(releaseHedgeSend)
		var keepWatching bool
		select {
		case keepWatching = <-hedgeDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Order A: timed out waiting for hedge rollback")
		}
		if keepWatching {
			t.Fatal("Order A: checkHedgedBlockFetch returned keepWatching=true despite all attempts failing")
		}
		h.fetchBlockMu.Lock()
		phantom := h.inFlightBlock
		_, leftOrigins := h.hedgedOriginPeers[hA]
		h.fetchBlockMu.Unlock()
		if phantom != nil || leftOrigins {
			t.Fatalf("Order A: concurrent primary+hedge failure left phantom inFlightBlock=%v origins=%v", phantom != nil, leftOrigins)
		}
		h.advFetchingMu.Lock()
		_, stillAdvA := h.advFetchingA[hA]
		_, stillAdvB := h.advFetchingB[hA]
		h.advFetchingMu.Unlock()
		if stillAdvA || stillAdvB {
			t.Fatal("R3-07: advFetching stayed stuck after both primary and hedge failed")
		}
		if !altPS.hasFreshAdvBlockOffer(hA, time.Now(), advReceiveTimeout) {
			t.Fatal("Order A: altPS offer was not restored after both attempts failed")
		}
		h.mu.Lock()
		delete(h.peers, thirdPeer.ID())
		h.mu.Unlock()
	}

	// Order B: hedge reserves (attempts=2) concurrently while primary is paused in
	// TrySend -> hedge fails FIRST -> primary fails SECOND.
	{
		var hB tcommon.Hash
		binary.BigEndian.PutUint64(hB[:8], 1)
		hB[31] = 0x6b
		altPS.recordAdvBlockOffer(hB, 1, now)
		h.fetchBlockTimeout = 50 * time.Millisecond
		hedgeDone := make(chan bool, 1)
		primaryEntered := make(chan struct{})
		releasePrimary := make(chan struct{})
		defer func() {
			select {
			case <-releasePrimary:
			default:
				close(releasePrimary)
			}
		}()
		primaryDone := make(chan struct{})
		var altSendAttempted atomic.Bool
		var primaryOnce sync.Once
		orderBHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			if p == altPeer {
				altSendAttempted.Store(true)
				return false
			}
			if p == peer {
				primaryOnce.Do(func() {
					close(primaryEntered)
					<-releasePrimary
				})
				return false
			}
			return false
		}
		testPeerTrySendHook.Store(&orderBHook)
		invB, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hB[:]}})
		go func() {
			defer close(primaryDone)
			h.handleInventory(peer, ps, invB)
		}()
		select {
		case <-primaryEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("Order B: timed out waiting for primary to enter TrySend")
		}
		h.fetchBlockMu.Lock()
		if h.inFlightBlock != nil && h.inFlightBlock.hash == hB {
			h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
		}
		h.fetchBlockMu.Unlock()
		go func() {
			hedgeDone <- h.checkHedgedBlockFetch(now)
		}()
		select {
		case keepWatching := <-hedgeDone:
			if !keepWatching {
				t.Fatal("Order B: hedge failing while primary still in-flight should keep watching")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Order B: timed out waiting for concurrent hedge failure")
		}
		if !altSendAttempted.Load() {
			t.Fatal("Order B: checkHedgedBlockFetch never attempted alternate send")
		}
		close(releasePrimary)
		select {
		case <-primaryDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Order B: timed out waiting for primary rollback")
		}
		h.fetchBlockMu.Lock()
		phantom := h.inFlightBlock
		_, leftOrigins := h.hedgedOriginPeers[hB]
		h.fetchBlockMu.Unlock()
		if phantom != nil || leftOrigins {
			t.Fatalf("Order B: hedge-then-primary failure left phantom inFlightBlock=%v origins=%v", phantom != nil, leftOrigins)
		}
		if !altPS.hasFreshAdvBlockOffer(hB, time.Now(), advReceiveTimeout) {
			t.Fatal("Order B: altPS offer was not restored")
		}
	}

	// Order C (R3-07): Primary A unresolved -> Hedge B succeeds (attempts=2) ->
	// Hedge C reserves attempt 3 (exhausted=true) -> Primary A fails (attempts 3->2,
	// exhausted=false) -> Hedge C succeeds -> tracker MUST remain installed with
	// attempts=2, exhausted=false, and keepWatching=true (unused 3rd attempt kept!).
	{
		peerC, closeC := testPeer(t, "198.51.100.100:18888")
		defer closeC()
		psC := &peerState{peer: peerC, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[peerC.ID()] = psC
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, peerC.ID())
			h.mu.Unlock()
		}()

		var hC tcommon.Hash
		binary.BigEndian.PutUint64(hC[:8], 1)
		hC[31] = 0x6c
		altPS.recordAdvBlockOffer(hC, 1, now)
		h.fetchBlockTimeout = 50 * time.Millisecond

		cEntered := make(chan struct{})
		releaseC := make(chan struct{})
		defer func() {
			select {
			case <-releaseC:
			default:
				close(releaseC)
			}
		}()
		cDone := make(chan bool, 1)
		primaryDone := make(chan struct{})
		var cOnce sync.Once
		var bAttempted, cAttempted, cEnteredTimedOut atomic.Bool
		orderCHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			switch p {
			case peer:
				// 1. Trigger Hedge B (only altPeer has offer so B deterministically picks altPeer and succeeds, attempts=2).
				h.fetchBlockMu.Lock()
				if h.inFlightBlock != nil && h.inFlightBlock.hash == hC {
					h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
				}
				h.fetchBlockMu.Unlock()
				_ = h.checkHedgedBlockFetch(now)
				// 2. Register peerC's offer and trigger Hedge C (reserves attempts=3), pausing C inside TrySend.
				psC.recordAdvBlockOffer(hC, 1, now)
				h.fetchBlockMu.Lock()
				if h.inFlightBlock != nil && h.inFlightBlock.hash == hC {
					h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
				}
				h.fetchBlockMu.Unlock()
				go func() {
					cDone <- h.checkHedgedBlockFetch(now)
				}()
				select {
				case <-cEntered:
				case <-time.After(2 * time.Second):
					cEnteredTimedOut.Store(true)
				}
				// 3. Primary A fails while Hedge C is still in TrySend!
				return false
			case altPeer:
				bAttempted.Store(true)
				return true
			case peerC:
				cAttempted.Store(true)
				cOnce.Do(func() {
					close(cEntered)
					<-releaseC
				})
				return true
			}
			return false
		}
		testPeerTrySendHook.Store(&orderCHook)
		invC, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hC[:]}})
		go func() {
			h.handleInventory(peer, ps, invC)
			close(primaryDone)
		}()
		select {
		case <-primaryDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Order C: timed out waiting for primary rollback")
		}
		if cEnteredTimedOut.Load() {
			t.Fatal("Order C: timed out waiting for Hedge C to enter TrySend")
		}
		close(releaseC)
		var keepC bool
		select {
		case keepC = <-cDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Order C: timed out waiting for Hedge C completion")
		}
		if !bAttempted.Load() || !cAttempted.Load() {
			t.Fatalf("Order C: expected both Hedge B and Hedge C sends (B=%v C=%v)", bAttempted.Load(), cAttempted.Load())
		}
		h.fetchBlockMu.Lock()
		fbC := h.inFlightBlock
		attemptsC := 0
		exhaustedC := false
		if fbC != nil {
			attemptsC = fbC.attempts
			exhaustedC = fbC.exhausted
		}
		h.fetchBlockMu.Unlock()
		h.advFetchingMu.Lock()
		advEntryC, hasAdvC := h.advFetchingA[hC]
		h.advFetchingMu.Unlock()
		if !keepC || fbC == nil || attemptsC != 2 || exhaustedC || !hasAdvC || (advEntryC.peer != altPeer && advEntryC.peer != peerC) {
			t.Fatalf("R3-07 Order C: Hedge C success after primary failure left invalid tracker/reservation: keep=%v fb=%v attempts=%d exhausted=%v hasAdv=%v owner=%v",
				keepC, fbC != nil, attemptsC, exhaustedC, hasAdvC, advEntryC.peer)
		}
		h.completeNextBlockFetch(hC)
		h.clearAdvFetching(hC)
	}

	// Order C2 (R3-07 Reverse Settlement): Primary A remains provisional ->
	// Hedge B succeeds (accepted=1) -> Hedge C succeeds BEFORE Primary A fails
	// (accepted=2 < maxHedgedBlockAttempts, so tracker stays installed!) ->
	// Primary A then fails -> tracker drops to attempts=2 (still alive!),
	// advFetching transfers to surviving hedge (blocking untracked 4th-peer INV),
	// and the unused 3rd attempt remains available for 4th peer!
	{
		peerC2, closeC2 := testPeer(t, "198.51.100.101:18888")
		defer closeC2()
		psC2 := &peerState{peer: peerC2, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		peerD4, closeD4 := testPeer(t, "198.51.100.102:18888")
		defer closeD4()
		psD4 := &peerState{peer: peerD4, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[peerC2.ID()] = psC2
		h.peers[peerD4.ID()] = psD4
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, peerC2.ID())
			delete(h.peers, peerD4.ID())
			h.mu.Unlock()
		}()

		var hC2 tcommon.Hash
		binary.BigEndian.PutUint64(hC2[:8], 1)
		hC2[31] = 0x6e
		altPS.recordAdvBlockOffer(hC2, 1, now)
		h.fetchBlockTimeout = 50 * time.Millisecond
		// Give congested primary A higher latency than peerD4 so the unused 3rd
		// attempt deterministically selects peerD4 regardless of map iteration order.
		ps.blockLatencyMu.Lock()
		prevLatCnt, prevLatAvg := ps.blockFetchCount, ps.blockFetchAvgMs
		ps.blockFetchCount = 1
		ps.blockFetchAvgMs = 500
		ps.blockLatencyMu.Unlock()
		defer func() {
			ps.blockLatencyMu.Lock()
			ps.blockFetchCount = prevLatCnt
			ps.blockFetchAvgMs = prevLatAvg
			ps.blockLatencyMu.Unlock()
		}()

		var keepAfterC2 bool
		var c2Succeeded atomic.Bool
		var d4UntrackedSends atomic.Int32
		var c2PrimaryOnce sync.Once
		orderC2Hook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			switch p {
			case peer:
				c2PrimaryOnce.Do(func() {
					// 1. Hedge B succeeds while primary A is still provisional.
					h.fetchBlockMu.Lock()
					if h.inFlightBlock != nil && h.inFlightBlock.hash == hC2 {
						h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
					}
					h.fetchBlockMu.Unlock()
					_ = h.checkHedgedBlockFetch(now)
					// 2. Hedge C2 succeeds BEFORE Primary A fails!
					psC2.recordAdvBlockOffer(hC2, 1, now)
					h.fetchBlockMu.Lock()
					if h.inFlightBlock != nil && h.inFlightBlock.hash == hC2 {
						h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
					}
					h.fetchBlockMu.Unlock()
					keepAfterC2 = h.checkHedgedBlockFetch(now)
				})
				// 3. Primary A now fails!
				return false
			case altPeer:
				return true
			case peerC2:
				c2Succeeded.Store(true)
				return true
			case peerD4:
				d4UntrackedSends.Add(1)
				return true
			}
			return false
		}
		testPeerTrySendHook.Store(&orderC2Hook)
		invC2, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hC2[:]}})
		h.handleInventory(peer, ps, invC2)

		if !c2Succeeded.Load() || !keepAfterC2 {
			t.Fatalf("R3-07 Order C2: reverse settlement detached tracker prematurely: c2Succeeded=%v keepAfterC2=%v", c2Succeeded.Load(), keepAfterC2)
		}
		h.fetchBlockMu.Lock()
		fbC2 := h.inFlightBlock
		attC2 := 0
		exhC2 := false
		if fbC2 != nil {
			attC2 = fbC2.attempts
			exhC2 = fbC2.exhausted
		}
		h.fetchBlockMu.Unlock()
		if fbC2 == nil || attC2 != 2 || exhC2 {
			t.Fatalf("R3-07 Order C2: tracker state after A failed behind B+C2 = (fb=%v attempts=%d exhausted=%v), want (true, 2, false)",
				fbC2 != nil, attC2, exhC2)
		}
		// 4th peer INV must be blocked from untracked duplicate fetch by surviving-hedge advFetching!
		h.handleInventory(peerD4, psD4, invC2)
		if got := d4UntrackedSends.Load(); got != 0 {
			t.Fatalf("R3-07 Order C2: 4th peer INV dispatched %d untracked fetch(es) despite surviving hedges B+C2", got)
		}
		if !psD4.hasFreshAdvBlockOffer(hC2, time.Now(), advReceiveTimeout) {
			t.Fatal("R3-07 Order C2: 4th peer INV did not record adv offer")
		}
		// And the unused 3rd attempt CAN now be dispatched to peerD4 via checkHedgedBlockFetch!
		h.fetchBlockMu.Lock()
		h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
		h.fetchBlockMu.Unlock()
		keepAfterD4 := h.checkHedgedBlockFetch(now)
		if got := d4UntrackedSends.Load(); got != 1 || keepAfterD4 {
			t.Fatalf("R3-07 Order C2: unused 3rd attempt to peerD4 failed: sends=%d keepAfterD4=%v", got, keepAfterD4)
		}
		h.completeNextBlockFetch(hC2)
		h.clearAdvFetching(hC2)
	}

	// Order D (R3-07): Delivery detaches/completes h.inFlightBlock BEFORE primary
	// peerTrySend fails -> failed primary MUST still be pruned from BOTH
	// hedgedOriginPeers AND recentHedgedBlocks (after completeNextBlockFetch).
	{
		var hD tcommon.Hash
		binary.BigEndian.PutUint64(hD[:8], 1)
		hD[31] = 0x6d
		altPS.recordAdvBlockOffer(hD, 1, now)
		h.fetchBlockTimeout = 50 * time.Millisecond
		var altSentD atomic.Bool
		orderDHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			if p == altPeer {
				altSentD.Store(true)
				return true
			}
			if p == peer {
				h.fetchBlockMu.Lock()
				if h.inFlightBlock != nil && h.inFlightBlock.hash == hD {
					h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
				}
				h.fetchBlockMu.Unlock()
				_ = h.checkHedgedBlockFetch(now)
				// Simulate altPeer delivering hD and moving origins into recentHedgedBlocks BEFORE primary TrySend returns false!
				h.completeNextBlockFetch(hD)
				return false
			}
			return false
		}
		testPeerTrySendHook.Store(&orderDHook)
		invD, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hD[:]}})
		h.handleInventory(peer, ps, invD)
		if !altSentD.Load() {
			t.Fatal("Order D: alternate hedge was not dispatched")
		}
		h.fetchBlockMu.Lock()
		remOrigins := append([]*p2p.Peer(nil), h.hedgedOriginPeers[hD]...)
		_, peerInRecent := h.recentHedgedBlocks[hD].peers[peer]
		_, altInRecent := h.recentHedgedBlocks[hD].peers[altPeer]
		delete(h.hedgedOriginPeers, hD)
		delete(h.recentHedgedBlocks, hD)
		h.fetchBlockMu.Unlock()
		for _, p := range remOrigins {
			if p == peer {
				t.Fatalf("R3-07 Order D: failed primary peer remained in hedgedOriginPeers after detached tracker: %v", remOrigins)
			}
		}
		if peerInRecent || !altInRecent {
			t.Fatalf("R3-07 Order D: unexpected recentHedgedBlocks state after detached rollback: peerInRecent=%v altInRecent=%v (want false/true)",
				peerInRecent, altInRecent)
		}
	}

	// Order E (R3-07 Disconnect Transfer): Primary A accepts send -> Hedge B accepts ->
	// Primary A disconnects via OnPeerDisconnected(peer) -> advFetching[hE] MUST transfer
	// to surviving Hedge B (not be deleted!), blocking a 3rd peer INV from untracked fetch!
	{
		discPeer, closeDisc := testPeer(t, "198.51.100.103:18888")
		defer closeDisc()
		discPS := &peerState{peer: discPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		peerE3, closeE3 := testPeer(t, "198.51.100.104:18888")
		defer closeE3()
		psE3 := &peerState{peer: peerE3, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[discPeer.ID()] = discPS
		h.peers[peerE3.ID()] = psE3
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, discPeer.ID())
			delete(h.peers, peerE3.ID())
			h.mu.Unlock()
		}()

		var hE tcommon.Hash
		binary.BigEndian.PutUint64(hE[:8], 1)
		hE[31] = 0x6f
		altPS.recordAdvBlockOffer(hE, 1, now)
		h.fetchBlockTimeout = 50 * time.Millisecond
		var e3Sends atomic.Int32
		orderEHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			if p == peerE3 {
				e3Sends.Add(1)
			}
			return true
		}
		testPeerTrySendHook.Store(&orderEHook)
		invE, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hE[:]}})
		h.handleInventory(discPeer, discPS, invE)
		h.fetchBlockMu.Lock()
		h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
		h.fetchBlockMu.Unlock()
		_ = h.checkHedgedBlockFetch(now)

		// Disconnect primary discPeer while altPeer hedge survives!
		h.OnPeerDisconnected(discPeer)

		h.advFetchingMu.Lock()
		entryE, hasAdvE := h.advFetchingA[hE]
		h.advFetchingMu.Unlock()
		if !hasAdvE || entryE.peer != altPeer {
			t.Fatalf("R3-07 Order E: OnPeerDisconnected did not transfer advFetching to surviving altPeer: has=%v owner=%v want=%v",
				hasAdvE, entryE.peer, altPeer)
		}
		h.handleInventory(peerE3, psE3, invE)
		if got := e3Sends.Load(); got != 0 {
			t.Fatalf("R3-07 Order E: 3rd peer INV dispatched %d untracked fetch(es) after primary disconnect despite surviving hedge", got)
		}
		h.completeNextBlockFetch(hE)
		h.clearAdvFetching(hE)
	}

	// Order F (R3-07 Disconnect + Provisional Failure): Primary A accepted ->
	// Hedge B provisional (paused in TrySend) -> Primary A disconnects (transfers
	// advFetching to B while retaining A's spent attempt) -> Hedge B fails!
	// Zero live owners remain, so tracker AND dead B's advFetching MUST clear;
	// Peer C then reserves & succeeds with owner=C; disconnecting dead B must NOT
	// delete C's reservation (4th peer INV stays blocked)!
	{
		peerFA, closeFA := testPeer(t, "198.51.100.105:18888")
		defer closeFA()
		psFA := &peerState{peer: peerFA, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		peerFB, closeFB := testPeer(t, "198.51.100.106:18888")
		defer closeFB()
		psFB := &peerState{peer: peerFB, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		peerFC, closeFC := testPeer(t, "198.51.100.107:18888")
		defer closeFC()
		psFC := &peerState{peer: peerFC, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		peerFD, closeFD := testPeer(t, "198.51.100.108:18888")
		defer closeFD()
		psFD := &peerState{peer: peerFD, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[peerFA.ID()] = psFA
		h.peers[peerFB.ID()] = psFB
		h.peers[peerFC.ID()] = psFC
		h.peers[peerFD.ID()] = psFD
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, peerFA.ID())
			delete(h.peers, peerFB.ID())
			delete(h.peers, peerFC.ID())
			delete(h.peers, peerFD.ID())
			h.mu.Unlock()
		}()

		var hF tcommon.Hash
		binary.BigEndian.PutUint64(hF[:8], 1)
		hF[31] = 0x70
		psFB.recordAdvBlockOffer(hF, 1, now)
		h.fetchBlockTimeout = 50 * time.Millisecond

		bEntered := make(chan struct{})
		releaseB := make(chan struct{})
		defer func() {
			select {
			case <-releaseB:
			default:
				close(releaseB)
			}
		}()
		var bOnce sync.Once
		var fcSends, fdSends atomic.Int32
		orderFHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			switch p {
			case peerFA:
				return true
			case peerFB:
				bOnce.Do(func() {
					close(bEntered)
					<-releaseB
				})
				return false
			case peerFC:
				fcSends.Add(1)
				return true
			case peerFD:
				fdSends.Add(1)
				return true
			}
			return false
		}
		testPeerTrySendHook.Store(&orderFHook)
		invF, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hF[:]}})
		h.handleInventory(peerFA, psFA, invF)

		h.fetchBlockMu.Lock()
		h.inFlightBlock.lastAttempt = now.Add(-200 * time.Millisecond)
		h.fetchBlockMu.Unlock()
		hedgeBDone := make(chan bool, 1)
		go func() {
			hedgeBDone <- h.checkHedgedBlockFetch(now)
		}()
		select {
		case <-bEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("Order F: timed out waiting for provisional Hedge B to enter TrySend")
		}

		// Primary A disconnects while Hedge B is provisional!
		h.OnPeerDisconnected(peerFA)

		// Release Hedge B to fail!
		close(releaseB)
		select {
		case keepAfterB := <-hedgeBDone:
			if keepAfterB {
				t.Fatal("R3-07 Order F: checkHedgedBlockFetch kept watching despite zero live owners left")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Order F: timed out waiting for Hedge B rollback")
		}

		h.fetchBlockMu.Lock()
		fbAfterF := h.inFlightBlock
		h.fetchBlockMu.Unlock()
		h.advFetchingMu.Lock()
		_, staleAdvFA := h.advFetchingA[hF]
		_, staleAdvFB := h.advFetchingB[hF]
		h.advFetchingMu.Unlock()
		if fbAfterF != nil || staleAdvFA || staleAdvFB {
			t.Fatalf("R3-07 Order F: stale tracker/advFetching survived after A disconnected and provisional B failed: fb=%v advA=%v advB=%v",
				fbAfterF != nil, staleAdvFA, staleAdvFB)
		}

		// Peer C sends INV(hF) -> cleanly reserves with owner=peerFC and dispatches!
		h.handleInventory(peerFC, psFC, invF)
		if got := fcSends.Load(); got != 1 {
			t.Fatalf("R3-07 Order F: Peer C sent %d fetches, want 1", got)
		}
		// Disconnecting dead peerFB MUST NOT delete Peer C's reservation!
		h.OnPeerDisconnected(peerFB)
		h.advFetchingMu.Lock()
		entryFC, hasAdvFC := h.advFetchingA[hF]
		h.advFetchingMu.Unlock()
		if !hasAdvFC || entryFC.peer != peerFC {
			t.Fatalf("R3-07 Order F: disconnecting dead peerFB broke Peer C reservation: has=%v owner=%v want=%v",
				hasAdvFC, entryFC.peer, peerFC)
		}
		h.handleInventory(peerFD, psFD, invF)
		if got := fdSends.Load(); got != 0 {
			t.Fatalf("R3-07 Order F: 4th peer INV dispatched %d untracked fetch(es) despite Peer C owning reservation", got)
		}
		h.completeNextBlockFetch(hF)
		h.clearAdvFetching(hF)
	}

	// Order G (R3-07 Insertion Protection): Block INV MUST be rejected atomically
	// while insertingAdvBlocks[hash] is active even after advFetching TTL expires
	// or two advFetching map rotations evict the reservation!
	{
		var hG tcommon.Hash
		binary.BigEndian.PutUint64(hG[:8], 1)
		hG[31] = 0x71
		var gSends atomic.Int32
		orderGHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code == p2p.MsgFetchInvData {
				gSends.Add(1)
				return true
			}
			return false
		}
		testPeerTrySendHook.Store(&orderGHook)
		if !h.tryBeginInsertingAdvBlock(hG) {
			t.Fatal("Order G: tryBeginInsertingAdvBlock returned false")
		}
		// Simulate advFetching TTL expiry / two map rotations clearing advFetchingA & B.
		h.advFetchingMu.Lock()
		delete(h.advFetchingA, hG)
		delete(h.advFetchingB, hG)
		h.advFetchingMu.Unlock()

		invG, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hG[:]}})
		h.handleInventory(peer, ps, invG)
		if got := gSends.Load(); got != 0 {
			t.Fatalf("R3-07 Order G: block INV dispatched %d duplicate fetch(es) while insertingAdvBlocks was active", got)
		}
		h.endInsertingAdvBlock(hG)
		h.handleInventory(peer, ps, invG)
		if got := gSends.Load(); got != 1 {
			t.Fatalf("R3-07 Order G: block INV after endInsertingAdvBlock dispatched %d fetches, want 1", got)
		}
		h.completeNextBlockFetch(hG)
		h.clearAdvFetching(hG)
	}

	// Order H (R3-07 Concurrent Primary vs Hedge Single-Offer Claim):
	// Accepted A disconnects leaving a headless tracker. Peer B advertises hH
	// (recording its offer) and pauses before claiming its offer; checkHedgedBlockFetch
	// claims B's offer and sends 1 FETCH_INV_DATA; B's primary handleInventory resumes
	// and MUST NOT send a second FETCH_INV_DATA on B's connection!
	{
		peerHA, closeHA := testPeer(t, "198.51.100.109:18888")
		defer closeHA()
		psHA := &peerState{peer: peerHA, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		peerHB, closeHB := testPeer(t, "198.51.100.110:18888")
		defer closeHB()
		psHB := &peerState{peer: peerHB, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[peerHA.ID()] = psHA
		h.peers[peerHB.ID()] = psHB
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, peerHA.ID())
			delete(h.peers, peerHB.ID())
			h.mu.Unlock()
		}()

		var hH tcommon.Hash
		binary.BigEndian.PutUint64(hH[:8], 1)
		hH[31] = 0x72
		h.fetchBlockTimeout = 50 * time.Millisecond

		var hbSends atomic.Int32
		orderHHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			if p == peerHB {
				hbSends.Add(1)
			}
			return true
		}
		testPeerTrySendHook.Store(&orderHHook)

		invH, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hH[:]}})
		// 1. Primary A accepts send, then disconnects leaving a headless tracker.
		h.handleInventory(peerHA, psHA, invH)
		h.OnPeerDisconnected(peerHA)

		// 2. Peer B advertises hH and parks strictly AFTER recordAdvBlockOffer,
		//    right BEFORE consuming its offer.
		atClaim := make(chan struct{})
		releaseClaim := make(chan struct{})
		var claimOnce sync.Once
		claimHook := func(hash tcommon.Hash) {
			if hash == hH {
				claimOnce.Do(func() {
					close(atClaim)
					<-releaseClaim
				})
			}
		}
		h.testBeforeBlockOfferClaim.Store(&claimHook)
		defer func() {
			h.testBeforeBlockOfferClaim.Store(nil)
			select {
			case <-releaseClaim:
			default:
				close(releaseClaim)
			}
		}()

		primaryBDone := make(chan struct{})
		go func() {
			defer close(primaryBDone)
			h.handleInventory(peerHB, psHB, invH)
		}()
		select {
		case <-atClaim:
		case <-time.After(2 * time.Second):
			t.Fatal("Order H: timed out waiting for testBeforeBlockOfferClaim")
		}
		h.testBeforeBlockOfferClaim.Store(nil)

		// 3. Concurrent hedge wins B's single-use offer and sends 1 FETCH_INV_DATA!
		_ = h.checkHedgedBlockFetch(now)
		if got := hbSends.Load(); got != 1 {
			t.Fatalf("Order H: hedge dispatched %d fetches to peerHB, want 1", got)
		}

		// 4. Release B's primary handleInventory: lost offer claim MUST be excluded
		//    from outgoing batch -> total sends to peerHB remains EXACTLY 1!
		close(releaseClaim)
		select {
		case <-primaryBDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Order H: timed out waiting for peerHB handleInventory")
		}
		if got := hbSends.Load(); got != 1 {
			t.Fatalf("R3-07 Order H: concurrent primary+hedge sent %d FETCH_INV_DATA frames for one offer on peerHB, want 1", got)
		}
		h.completeNextBlockFetch(hH)
		h.clearAdvFetching(hH)
	}

	// Order H2 (R3-07 complementary post-reservation/pre-request barrier):
	// Primary A accepts send and disconnects (leaving a headless tracker). Peer B
	// advertises hH2, consumes its offer, claims reservation + exclusive provisional
	// tracker ownership, and parks at testAfterBlockReserveBeforeReq (BEFORE
	// recordAdvRequestForType). Concurrent checkHedgedBlockFetch MUST dispatch 0
	// sends to peerHB2, leaving total sends at EXACTLY 1 after primary B resumes!
	{
		var hH2 tcommon.Hash
		binary.BigEndian.PutUint64(hH2[:8], 1)
		hH2[31] = 0x9b
		peerHA2, closeHA2 := testPeer(t, "hedge-h2-a:18888")
		defer closeHA2()
		peerHB2, closeHB2 := testPeer(t, "hedge-h2-b:18888")
		defer closeHB2()
		psHA2 := &peerState{peer: peerHA2, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		psHB2 := &peerState{peer: peerHB2, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[peerHA2.ID()] = psHA2
		h.peers[peerHB2.ID()] = psHB2
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, peerHA2.ID())
			delete(h.peers, peerHB2.ID())
			h.mu.Unlock()
		}()

		var hb2Sends atomic.Int32
		orderH2Hook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			if p == peerHB2 {
				hb2Sends.Add(1)
			}
			return true
		}
		testPeerTrySendHook.Store(&orderH2Hook)

		invH2, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hH2[:]}})
		h.handleInventory(peerHA2, psHA2, invH2)
		h.OnPeerDisconnected(peerHA2)

		atReserve := make(chan struct{})
		releaseReserve := make(chan struct{})
		var reserveOnce sync.Once
		reserveHook := func(hash tcommon.Hash) {
			if hash == hH2 {
				reserveOnce.Do(func() {
					close(atReserve)
					<-releaseReserve
				})
			}
		}
		h.testAfterBlockReserveBeforeReq.Store(&reserveHook)
		defer func() {
			h.testAfterBlockReserveBeforeReq.Store(nil)
			select {
			case <-releaseReserve:
			default:
				close(releaseReserve)
			}
		}()

		primaryB2Done := make(chan struct{})
		go func() {
			defer close(primaryB2Done)
			h.handleInventory(peerHB2, psHB2, invH2)
		}()
		select {
		case <-atReserve:
		case <-time.After(2 * time.Second):
			t.Fatal("Order H2: timed out waiting for testAfterBlockReserveBeforeReq")
		}
		h.testAfterBlockReserveBeforeReq.Store(nil)

		// Verify exclusive provisional ownership on h.inFlightBlock and 0 sends while parked.
		h.fetchBlockMu.Lock()
		fbParked := h.inFlightBlock
		var exclusiveOwner bool
		var eligibleHedgeAt time.Time
		if fbParked != nil {
			_, b2Prov := fbParked.provisionalPeers[peerHB2]
			_, b2Tried := fbParked.triedPeers[peerHB2.ID()]
			exclusiveOwner = fbParked.hash == hH2 && fbParked.peer == peerHB2 && b2Prov && b2Tried && len(fbParked.provisionalPeers) == 1
			eligibleHedgeAt = fbParked.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
		}
		h.fetchBlockMu.Unlock()
		if !exclusiveOwner {
			t.Fatalf("Order H2: expected exclusive provisional ownership by peerHB2 while parked, got fb=%+v", fbParked)
		}
		_ = h.checkHedgedBlockFetch(now)
		_ = h.checkHedgedBlockFetch(eligibleHedgeAt)
		if got := hb2Sends.Load(); got != 0 {
			t.Fatalf("Order H2: hedge dispatched %d fetches to peerHB2 while primary held exclusive provisional ownership, want 0", got)
		}

		close(releaseReserve)
		select {
		case <-primaryB2Done:
		case <-time.After(2 * time.Second):
			t.Fatal("Order H2: timed out waiting for peerHB2 handleInventory")
		}
		if got := hb2Sends.Load(); got != 1 {
			t.Fatalf("R3-07 Order H2: total sends to peerHB2 = %d, want 1", got)
		}
		h.completeNextBlockFetch(hH2)
		h.clearAdvFetching(hH2)
	}

	// Order I (R3-07 mixed-batch [outstanding X, new Y] failed-send rollback):
	// Peer A has an accepted outstanding block request for X (whose global advFetching
	// TTL expired after 10s, while per-peer 15s advRequestedBlk[X] is still active).
	// A mixed INV(BLOCK, [X, Y]) with failed peerTrySend MUST exclude X from the
	// outgoing FETCH_INV_DATA, send only [Y], and roll back ONLY Y (leaving original
	// advRequestedBlk[X] with its original sequence intact!). Same for TRX!
	{
		var hX, hY tcommon.Hash
		hX[31] = 0x9c // non-next block (no hedge tracker)
		hY[31] = 0x9d
		peerMix, closeMix := testPeer(t, "mix-batch-rollback:18888")
		defer closeMix()
		psMix := &peerState{peer: peerMix, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[peerMix.ID()] = psMix
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, peerMix.ID())
			h.mu.Unlock()
		}()

		origSeq, origInserted := psMix.recordAdvRequestForType(corepb.Inventory_BLOCK, hX, now.Add(-11*time.Second))
		if !origInserted || origSeq == 0 {
			t.Fatalf("Order I setup: failed to seed original advRequestedBlk[hX]: seq=%d inserted=%v", origSeq, origInserted)
		}
		// Global advFetching[hX] has expired (absent), so hX is globally reservable.
		var capturedBlockFetch *corepb.Inventory
		failCaptureBlock := func(p *p2p.Peer, code byte, data []byte) bool {
			if p == peerMix && code == p2p.MsgFetchInvData {
				var inv corepb.Inventory
				if err := proto.Unmarshal(data, &inv); err == nil {
					capturedBlockFetch = &inv
				}
			}
			return false
		}
		testPeerTrySendHook.Store(&failCaptureBlock)
		mixBlkInv, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hX[:], hY[:]}})
		h.handleInventory(peerMix, psMix, mixBlkInv)

		if capturedBlockFetch == nil || len(capturedBlockFetch.Ids) != 1 || tcommon.BytesToHash(capturedBlockFetch.Ids[0]) != hY {
			t.Fatalf("R3-07 Order I (BLOCK): expected outgoing batch containing only [hY], got %+v", capturedBlockFetch)
		}
		psMix.advReqMu.Lock()
		gotXEntry, stillHasX := psMix.advRequestedBlk[hX]
		_, stillHasY := psMix.advRequestedBlk[hY]
		psMix.advReqMu.Unlock()
		if !stillHasX || gotXEntry.seq != origSeq {
			t.Fatalf("R3-07 Order I (BLOCK): failed mixed-batch rollback erased or mutated original advRequestedBlk[hX]: has=%v seq=%d want=%d",
				stillHasX, gotXEntry.seq, origSeq)
		}
		if stillHasY {
			t.Fatal("R3-07 Order I (BLOCK): failed mixed-batch did not roll back new advRequestedBlk[hY]")
		}
		if !psMix.hasFreshAdvBlockOffer(hY, time.Now(), advReceiveTimeout) {
			t.Fatal("R3-07 Order I (BLOCK): failed mixed-batch did not restore hY offer")
		}
		// Verify advFetching[hY] was freed.
		if !h.reserveAdvFetchForPeerInstance(hY, peerMix, time.Now()) {
			t.Fatal("R3-07 Order I (BLOCK): failed mixed-batch stranded advFetching[hY]")
		}
		h.clearAdvFetching(hY)

		// Mixed TRX batch [outstanding txX, new txY] with failed send.
		txX := tcommon.BytesToHash([]byte("r307-mix-tx-x"))
		txY := tcommon.BytesToHash([]byte("r307-mix-tx-y"))
		origTxSeq, origTxInserted := psMix.recordAdvRequestForType(corepb.Inventory_TRX, txX, now.Add(-11*time.Second))
		if !origTxInserted || origTxSeq == 0 {
			t.Fatalf("Order I TRX setup failed: seq=%d inserted=%v", origTxSeq, origTxInserted)
		}
		var capturedTrxFetch *corepb.Inventory
		failCaptureTrx := func(p *p2p.Peer, code byte, data []byte) bool {
			if p == peerMix && code == p2p.MsgFetchInvData {
				var inv corepb.Inventory
				if err := proto.Unmarshal(data, &inv); err == nil {
					capturedTrxFetch = &inv
				}
			}
			return false
		}
		testPeerTrySendHook.Store(&failCaptureTrx)
		mixTrxInv, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_TRX, Ids: [][]byte{txX[:], txY[:]}})
		h.handleInventory(peerMix, psMix, mixTrxInv)
		if capturedTrxFetch == nil || len(capturedTrxFetch.Ids) != 1 || tcommon.BytesToHash(capturedTrxFetch.Ids[0]) != txY {
			t.Fatalf("R3-07 Order I (TRX): expected outgoing batch containing only [txY], got %+v", capturedTrxFetch)
		}
		psMix.advReqMu.Lock()
		gotTxX, stillHasTxX := psMix.advRequested[txX]
		_, stillHasTxY := psMix.advRequested[txY]
		psMix.advReqMu.Unlock()
		if !stillHasTxX || gotTxX.seq != origTxSeq || stillHasTxY {
			t.Fatalf("R3-07 Order I (TRX): wrong rollback state: hasX=%v seqX=%d/%d hasY=%v",
				stillHasTxX, gotTxX.seq, origTxSeq, stillHasTxY)
		}
		if !h.reserveAdvFetchForPeerInstance(txY, peerMix, time.Now()) {
			t.Fatal("R3-07 Order I (TRX): failed mixed-batch stranded advFetching[txY]")
		}
		h.clearAdvFetching(txY)

		// Verify clearAdvRequestIfSeq rejects stale seqs AND opposite-type same-hash entries,
		// and verify handleInventory drops nil peerState without sending or reserving!
		sameHash := tcommon.BytesToHash([]byte("r307-same-hash-both-types"))
		blkSeq1, okBlk1 := psMix.recordAdvRequestForType(corepb.Inventory_BLOCK, sameHash, now)
		trxSeq1, okTrx1 := psMix.recordAdvRequestForType(corepb.Inventory_TRX, sameHash, now)
		if !okBlk1 || !okTrx1 {
			t.Fatalf("Order I same-hash setup failed: blk=%v trx=%v", okBlk1, okTrx1)
		}
		// Opposite type MUST NOT clear the other map even if passed its seq.
		psMix.clearAdvRequestIfSeq(corepb.Inventory_TRX, sameHash, blkSeq1)
		psMix.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, sameHash, trxSeq1)
		if !psMix.hasAdvRequestForType(corepb.Inventory_BLOCK, sameHash) || !psMix.hasAdvRequestForType(corepb.Inventory_TRX, sameHash) {
			t.Fatal("R3-07 Order I: clearAdvRequestIfSeq crossed inventory type boundaries")
		}
		// Stale seq MUST NOT clear a newer re-registered entry.
		psMix.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, sameHash, blkSeq1)
		blkSeq2, okBlk2 := psMix.recordAdvRequestForType(corepb.Inventory_BLOCK, sameHash, now)
		if !okBlk2 || blkSeq2 <= blkSeq1 {
			t.Fatalf("Order I re-register failed: ok=%v seq1=%d seq2=%d", okBlk2, blkSeq1, blkSeq2)
		}
		psMix.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, sameHash, blkSeq1)
		if !psMix.hasAdvRequestForType(corepb.Inventory_BLOCK, sameHash) {
			t.Fatal("R3-07 Order I: clearAdvRequestIfSeq cleared newer seq using stale seq")
		}
		psMix.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, sameHash, blkSeq2)
		psMix.clearAdvRequestIfSeq(corepb.Inventory_TRX, sameHash, trxSeq1)

		// Nil peerState MUST be dropped (0 sends, no advFetching reservation).
		var nilPSSends atomic.Int32
		countNilPS := func(p *p2p.Peer, code byte, _ []byte) bool {
			if p == peerMix && code == p2p.MsgFetchInvData {
				nilPSSends.Add(1)
			}
			return true
		}
		testPeerTrySendHook.Store(&countNilPS)
		hNilPS := tcommon.BytesToHash([]byte("r307-nil-ps-block"))
		nilPSInv, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hNilPS[:]}})
		h.handleInventory(peerMix, nil, nilPSInv)
		if nilPSSends.Load() != 0 || !h.reserveAdvFetchForPeerInstance(hNilPS, peerMix, time.Now()) {
			t.Fatalf("R3-07 Order I: nil peerState was not dropped cleanly: sends=%d", nilPSSends.Load())
		}
		h.clearAdvFetching(hNilPS)

		// Order I2 (R3-07 capacity-boundary mixed-order [X, Y] and [Y, X] for BOTH
		// successful and failed enqueue): at full live advRequestedMaxSize (12,000),
		// provisional Y MUST NOT evict oldest live X; reversed [Y, X] MUST NOT re-admit X;
		// at cap-1, Y takes the last slot on success and rolls back ONLY Y on failure!
		for _, tc := range []struct {
			name        string
			atFullCap   bool
			reverseXY   bool
			sendSucceed bool
		}{
			{name: "full-cap-XY-fail", atFullCap: true, reverseXY: false, sendSucceed: false},
			{name: "full-cap-YX-fail", atFullCap: true, reverseXY: true, sendSucceed: false},
			{name: "full-cap-YX-succeed", atFullCap: true, reverseXY: true, sendSucceed: true},
			{name: "cap-minus-1-XY-fail", atFullCap: false, reverseXY: false, sendSucceed: false},
			{name: "cap-minus-1-YX-succeed", atFullCap: false, reverseXY: true, sendSucceed: true},
		} {
			pCap, closeCap := testPeer(t, "cap-mix-"+tc.name+":18888")
			psCap := &peerState{peer: pCap, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			capNow := time.Now()
			txCapX := tcommon.BytesToHash([]byte("r307-cap-x-" + tc.name))
			txCapY := tcommon.BytesToHash([]byte("r307-cap-y-" + tc.name))
			// Seed oldest live accepted request X at capNow-11s (still within 15s advReceiveTimeout).
			seqCapX, okCapX := psCap.recordAdvRequestForType(corepb.Inventory_TRX, txCapX, capNow.Add(-11*time.Second))
			if !okCapX || seqCapX == 0 {
				closeCap()
				t.Fatalf("Order I2 %s: failed to seed X", tc.name)
			}
			fillCount := advRequestedMaxSize - 1
			if !tc.atFullCap {
				fillCount = advRequestedMaxSize - 2
			}
			for i := 0; i < fillCount; i++ {
				var fh tcommon.Hash
				binary.BigEndian.PutUint64(fh[:8], uint64(i+1))
				fh[31] = 0x44
				if _, ok := psCap.recordAdvRequestForType(corepb.Inventory_TRX, fh, capNow.Add(-time.Second)); !ok {
					closeCap()
					t.Fatalf("Order I2 %s: fill %d failed", tc.name, i)
				}
			}
			var sentIDs []tcommon.Hash
			capHook := func(p *p2p.Peer, code byte, data []byte) bool {
				if p == pCap && code == p2p.MsgFetchInvData {
					var inv corepb.Inventory
					if err := proto.Unmarshal(data, &inv); err == nil {
						for _, rawID := range inv.Ids {
							sentIDs = append(sentIDs, tcommon.BytesToHash(rawID))
						}
					}
					return tc.sendSucceed
				}
				return false
			}
			testPeerTrySendHook.Store(&capHook)
			ids := [][]byte{txCapX[:], txCapY[:]}
			if tc.reverseXY {
				ids = [][]byte{txCapY[:], txCapX[:]}
			}
			capInv, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_TRX, Ids: ids})
			h.handleInventory(pCap, psCap, capInv)

			psCap.advReqMu.Lock()
			entryX, hasX := psCap.advRequested[txCapX]
			_, hasY := psCap.advRequested[txCapY]
			psCap.advReqMu.Unlock()
			if !hasX || entryX.seq != seqCapX {
				closeCap()
				t.Fatalf("Order I2 %s: oldest live accepted X was evicted or mutated! hasX=%v seq=%d want=%d",
					tc.name, hasX, entryX.seq, seqCapX)
			}
			if tc.atFullCap {
				if len(sentIDs) != 0 || hasY {
					closeCap()
					t.Fatalf("Order I2 %s: full live capacity admitted or sent items: sent=%d hasY=%v",
						tc.name, len(sentIDs), hasY)
				}
			} else {
				if len(sentIDs) != 1 || sentIDs[0] != txCapY {
					closeCap()
					t.Fatalf("Order I2 %s: expected only [Y] sent at cap-1, got %v", tc.name, sentIDs)
				}
				if hasY != tc.sendSucceed {
					closeCap()
					t.Fatalf("Order I2 %s: post-send hasY=%v want=%v", tc.name, hasY, tc.sendSucceed)
				}
			}
			h.clearAdvFetching(txCapX)
			h.clearAdvFetching(txCapY)
			closeCap()
		}
	}

	// Order J (R3-07 sync cancellation between provisional registration and failed peerTrySend):
	// Primary installs provisional tracker & advFetching[hCancel], parks inside peerTrySend,
	// sync starts and checkHedgedBlockFetch cancels the tracker (cancelled=true, NOT completed=true),
	// then peerTrySend returns false -> rollback MUST clear advFetching[hCancel] instead of
	// stranding it for its 10s TTL!
	// Order J2 extends this with an accepted hedge B that disconnects AFTER sync detaches
	// the tracker and BEFORE primary A's peerTrySend fails: rollback MUST NOT transfer
	// advFetching to dead peer B, so healthy peer C can immediately reserve the block!
	{
		var hCancel tcommon.Hash
		binary.BigEndian.PutUint64(hCancel[:8], 1)
		hCancel[31] = 0x9e
		ssCancel := NewSyncService(bc, h)
		defer ssCancel.Stop()
		prevSync := h.syncService
		h.SetSyncService(ssCancel)
		defer h.SetSyncService(prevSync)

		peerCancelA, closeCancelA := testPeer(t, "sync-cancel-a:18888")
		defer closeCancelA()
		peerCancelB, closeCancelB := testPeer(t, "sync-cancel-b:18888")
		defer closeCancelB()
		peerCancelC, closeCancelC := testPeer(t, "sync-cancel-c:18888")
		defer closeCancelC()
		psCancelA := &peerState{peer: peerCancelA, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		psCancelB := &peerState{peer: peerCancelB, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		psCancelC := &peerState{peer: peerCancelC, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[peerCancelA.ID()] = psCancelA
		h.peers[peerCancelB.ID()] = psCancelB
		h.peers[peerCancelC.ID()] = psCancelC
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, peerCancelA.ID())
			delete(h.peers, peerCancelB.ID())
			delete(h.peers, peerCancelC.ID())
			h.mu.Unlock()
		}()

		atCancelSend := make(chan struct{})
		releaseCancelSend := make(chan struct{})
		var cancelSendOnce sync.Once
		cancelSendHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if p == peerCancelA && code == p2p.MsgFetchInvData {
				cancelSendOnce.Do(func() {
					close(atCancelSend)
					<-releaseCancelSend
				})
			}
			return false
		}
		testPeerTrySendHook.Store(&cancelSendHook)
		defer func() {
			select {
			case <-releaseCancelSend:
			default:
				close(releaseCancelSend)
			}
		}()

		invCancel, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hCancel[:]}})
		cancelPrimaryDone := make(chan struct{})
		go func() {
			defer close(cancelPrimaryDone)
			h.handleInventory(peerCancelA, psCancelA, invCancel)
		}()
		select {
		case <-atCancelSend:
		case <-time.After(2 * time.Second):
			t.Fatal("Order J: timed out waiting for peerCancelA peerTrySend")
		}

		// Capture tracker before sync cancellation and explicitly verify sync activation,
		// fb.cancelled==true, and h.inFlightBlock==nil BEFORE releasing failed send!
		h.fetchBlockMu.Lock()
		fbCancel1 := h.inFlightBlock
		h.fetchBlockMu.Unlock()
		if fbCancel1 == nil || fbCancel1.hash != hCancel {
			t.Fatalf("Order J: expected active tracker for hCancel before sync, got %+v", fbCancel1)
		}
		ssCancel.mu.Lock()
		ssCancel.initSessionLocked(time.Now())
		ssCancel.mu.Unlock()
		if !ssCancel.IsSyncing() {
			t.Fatal("Order J: expected ssCancel.IsSyncing() == true")
		}
		_ = h.checkHedgedBlockFetch(now)
		h.fetchBlockMu.Lock()
		j1Cancelled := fbCancel1.cancelled && !fbCancel1.completed && h.inFlightBlock == nil
		h.fetchBlockMu.Unlock()
		if !j1Cancelled {
			t.Fatalf("Order J: sync cancellation did not mark tracker cancelled & detach cleanly: cancelled=%v completed=%v active=%v",
				fbCancel1.cancelled, fbCancel1.completed, h.inFlightBlock != nil)
		}

		// Release peerCancelA's peerTrySend returning false!
		close(releaseCancelSend)
		select {
		case <-cancelPrimaryDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Order J: timed out waiting for peerCancelA handleInventory rollback")
		}
		// End sync: alternate healthy peer B MUST immediately be able to reserve hCancel!
		ssCancel.mu.Lock()
		ssCancel.doReset()
		ssCancel.mu.Unlock()
		if !h.reserveAdvFetchForPeerInstance(hCancel, peerCancelB, time.Now()) {
			t.Fatal("R3-07 Order J: sync cancellation stranded failed primary's advFetching reservation!")
		}
		h.clearAdvFetching(hCancel)

		// Order J2: Primary A provisional (will fail), hedge B accepted, sync cancels
		// & detaches tracker, hedge B disconnects, then A fails -> rollback MUST NOT
		// transfer advFetching to dead peer B, and detachedInFlight MUST be cleaned up!
		var hCancel2 tcommon.Hash
		binary.BigEndian.PutUint64(hCancel2[:8], 1)
		hCancel2[31] = 0x9f
		atCancel2Send := make(chan struct{})
		releaseCancel2Send := make(chan struct{})
		var cancel2Once sync.Once
		var hedgeBSends atomic.Int32
		cancel2Hook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if code != p2p.MsgFetchInvData {
				return false
			}
			if p == peerCancelA {
				cancel2Once.Do(func() {
					close(atCancel2Send)
					<-releaseCancel2Send
				})
				return false
			}
			if p == peerCancelB {
				hedgeBSends.Add(1)
				return true
			}
			return false
		}
		testPeerTrySendHook.Store(&cancel2Hook)
		defer func() {
			select {
			case <-releaseCancel2Send:
			default:
				close(releaseCancel2Send)
			}
		}()

		invCancel2, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hCancel2[:]}})
		cancel2Done := make(chan struct{})
		go func() {
			defer close(cancel2Done)
			h.handleInventory(peerCancelA, psCancelA, invCancel2)
		}()
		select {
		case <-atCancel2Send:
		case <-time.After(2 * time.Second):
			t.Fatal("Order J2: timed out waiting for peerCancelA peerTrySend")
		}
		// Hedge B advertises hCancel2 and wins hedge attempt (accepted!).
		psCancelB.recordAdvBlockOffer(hCancel2, 1, time.Now())
		h.fetchBlockMu.Lock()
		fbCancel2 := h.inFlightBlock
		var hedgeAt time.Time
		var aProvBefore, aAccBefore bool
		if fbCancel2 != nil {
			hedgeAt = fbCancel2.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
			_, aProvBefore = fbCancel2.provisionalPeers[peerCancelA]
			_, aAccBefore = fbCancel2.acceptedPeers[peerCancelA]
		}
		h.fetchBlockMu.Unlock()
		if fbCancel2 == nil || !aProvBefore || aAccBefore {
			t.Fatalf("Order J2: unexpected pre-hedge tracker state: fb=%v aProv=%v aAcc=%v", fbCancel2 != nil, aProvBefore, aAccBefore)
		}
		_ = h.checkHedgedBlockFetch(hedgeAt)
		if hedgeBSends.Load() != 1 {
			t.Fatalf("Order J2: expected hedge B to send 1 fetch, got %d", hedgeBSends.Load())
		}
		h.fetchBlockMu.Lock()
		_, aProvAfterB := fbCancel2.provisionalPeers[peerCancelA]
		_, bAccAfterB := fbCancel2.acceptedPeers[peerCancelB]
		_, bProvAfterB := fbCancel2.provisionalPeers[peerCancelB]
		h.fetchBlockMu.Unlock()
		if !aProvAfterB || !bAccAfterB || bProvAfterB {
			t.Fatalf("Order J2: expected A provisional & B accepted after hedge: aProv=%v bAcc=%v bProv=%v", aProvAfterB, bAccAfterB, bProvAfterB)
		}
		// Sync starts -> checkHedgedBlockFetch cancels & detaches fbCancel2 (tracking it in detachedInFlight).
		ssCancel.mu.Lock()
		ssCancel.initSessionLocked(time.Now())
		ssCancel.mu.Unlock()
		_ = h.checkHedgedBlockFetch(hedgeAt.Add(time.Millisecond))
		h.fetchBlockMu.Lock()
		_, trackedDetached := h.detachedInFlight[fbCancel2]
		_, bAccDetached := fbCancel2.acceptedPeers[peerCancelB]
		j2Cancelled := fbCancel2.cancelled
		j2Active := h.inFlightBlock != nil
		h.fetchBlockMu.Unlock()
		if !j2Cancelled || j2Active || !trackedDetached || !bAccDetached {
			t.Fatalf("Order J2: cancelled tracker state invalid: cancelled=%v active=%v tracked=%v bAcc=%v",
				j2Cancelled, j2Active, trackedDetached, bAccDetached)
		}
		// Hedge B disconnects while primary A is still provisional!
		h.OnPeerDisconnected(peerCancelB)
		h.fetchBlockMu.Lock()
		_, bAccAfterDisc := fbCancel2.acceptedPeers[peerCancelB]
		_, aProvAfterDisc := fbCancel2.provisionalPeers[peerCancelA]
		_, trackedAfterDisc := h.detachedInFlight[fbCancel2]
		h.fetchBlockMu.Unlock()
		if bAccAfterDisc || !aProvAfterDisc || !trackedAfterDisc {
			t.Fatalf("Order J2: OnPeerDisconnected(B) did not remove B from detached acceptedPeers: bAcc=%v aProv=%v tracked=%v",
				bAccAfterDisc, aProvAfterDisc, trackedAfterDisc)
		}
		// Release primary A's failed peerTrySend!
		close(releaseCancel2Send)
		select {
		case <-cancel2Done:
		case <-time.After(2 * time.Second):
			t.Fatal("Order J2: timed out waiting for primary A rollback")
		}
		h.fetchBlockMu.Lock()
		remainingDetached := len(h.detachedInFlight)
		h.fetchBlockMu.Unlock()
		if remainingDetached != 0 {
			t.Fatalf("Order J2: detachedInFlight leaked %d entries after settlement", remainingDetached)
		}
		ssCancel.mu.Lock()
		ssCancel.doReset()
		ssCancel.mu.Unlock()
		if !h.reserveAdvFetchForPeerInstance(hCancel2, peerCancelC, time.Now()) {
			t.Fatal("R3-07 Order J2: rollback transferred advFetching to disconnected hedge peer B, blocking healthy peer C!")
		}
		h.clearAdvFetching(hCancel2)

		// P2 R3-07 (Primary rollback between hedge typed registration and fetchBlockMu
		// tracker revalidation MUST restore alternate peer B's unused offer AND clear B's
		// typed request seq; conversely, if block X completed/inserted, B's offer is NOT restored!).
		{
			var hHedgeRoll tcommon.Hash
			binary.BigEndian.PutUint64(hHedgeRoll[:8], 1)
			hHedgeRoll[31] = 0xb4
			pRollA, closeRollA := testPeer(t, "hedge-roll-a:18888")
			defer closeRollA()
			pRollB, closeRollB := testPeer(t, "hedge-roll-b:18888")
			defer closeRollB()
			psRollA := &peerState{peer: pRollA, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			psRollB := &peerState{peer: pRollB, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			h.mu.Lock()
			h.peers[pRollA.ID()] = psRollA
			h.peers[pRollB.ID()] = psRollB
			h.mu.Unlock()
			defer func() {
				h.mu.Lock()
				delete(h.peers, pRollA.ID())
				delete(h.peers, pRollB.ID())
				h.mu.Unlock()
			}()

			atPrimaryRollSend := make(chan struct{})
			releasePrimaryRollSend := make(chan struct{})
			var primaryRollOnce sync.Once
			var rollBSends atomic.Int32
			rollSendHook := func(p *p2p.Peer, code byte, _ []byte) bool {
				if p == pRollA && code == p2p.MsgFetchInvData {
					primaryRollOnce.Do(func() {
						close(atPrimaryRollSend)
						<-releasePrimaryRollSend
					})
					return false // Primary A fails enqueue -> rollback clears h.inFlightBlock=nil!
				}
				if p == pRollB && code == p2p.MsgFetchInvData {
					rollBSends.Add(1)
					return true
				}
				return false
			}
			testPeerTrySendHook.Store(&rollSendHook)
			defer func() {
				select {
				case <-releasePrimaryRollSend:
				default:
					close(releasePrimaryRollSend)
				}
			}()

			invRoll, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hHedgeRoll[:]}})
			primaryRollDone := make(chan struct{})
			go func() {
				defer close(primaryRollDone)
				h.handleInventory(pRollA, psRollA, invRoll)
			}()
			select {
			case <-atPrimaryRollSend:
			case <-time.After(2 * time.Second):
				t.Fatal("R3-07 hedge rollback: timed out waiting for primary A send")
			}

			// Peer B offers hHedgeRoll; park checkHedgedBlockFetch AFTER B consumed its
			// offer + registered typed block request + marshalled, right BEFORE fetchBlockMu!
			h.fetchBlockMu.Lock()
			fbRoll := h.inFlightBlock
			var rollHedgeAt time.Time
			if fbRoll != nil {
				rollHedgeAt = fbRoll.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
			}
			h.fetchBlockMu.Unlock()
			if fbRoll == nil {
				t.Fatal("R3-07 hedge rollback: expected active inFlightBlock for primary A")
			}
			psRollB.recordAdvBlockOffer(hHedgeRoll, 1, rollHedgeAt.Add(-time.Second))

			atHedgeReval := make(chan struct{})
			releaseHedgeReval := make(chan struct{})
			var hedgeRevalOnce sync.Once
			revalHook := func(got tcommon.Hash) {
				if got == hHedgeRoll {
					hedgeRevalOnce.Do(func() {
						close(atHedgeReval)
						<-releaseHedgeReval
					})
				}
			}
			h.testBeforeHedgeTrackRevalidate.Store(&revalHook)
			defer func() {
				h.testBeforeHedgeTrackRevalidate.Store(nil)
				select {
				case <-releaseHedgeReval:
				default:
					close(releaseHedgeReval)
				}
			}()

			hedgeRollDone := make(chan struct{})
			go func() {
				defer close(hedgeRollDone)
				_ = h.checkHedgedBlockFetch(rollHedgeAt)
			}()
			select {
			case <-atHedgeReval:
			case <-time.After(2 * time.Second):
				t.Fatal("R3-07 hedge rollback: timed out waiting for testBeforeHedgeTrackRevalidate")
			}
			h.testBeforeHedgeTrackRevalidate.Store(nil)
			if psRollB.hasFreshAdvBlockOffer(hHedgeRoll, rollHedgeAt, advReceiveTimeout) || !psRollB.hasAdvRequestForType(corepb.Inventory_BLOCK, hHedgeRoll) {
				t.Fatalf("R3-07 hedge rollback: expected offer consumed and typed request registered before fetchBlockMu: offer=%v req=%v",
					psRollB.hasFreshAdvBlockOffer(hHedgeRoll, rollHedgeAt, advReceiveTimeout),
					psRollB.hasAdvRequestForType(corepb.Inventory_BLOCK, hHedgeRoll))
			}

			// Roll back Primary A while B is parked BEFORE fetchBlockMu -> h.inFlightBlock becomes nil!
			close(releasePrimaryRollSend)
			select {
			case <-primaryRollDone:
			case <-time.After(2 * time.Second):
				t.Fatal("R3-07 hedge rollback: timed out waiting for primary A rollback")
			}
			h.fetchBlockMu.Lock()
			inFlightAfterRollA := h.inFlightBlock
			fbRollDone := fbRoll.completed || fbRoll.cancelled
			h.fetchBlockMu.Unlock()
			if inFlightAfterRollA != nil || fbRollDone {
				t.Fatalf("R3-07 hedge rollback: expected nil inFlightBlock and uncancelled/uncompleted fb after A rollback: inFlight=%v done=%v",
					inFlightAfterRollA != nil, fbRollDone)
			}

			// Release B -> B must clear its typed request seq AND restore its unused offer!
			close(releaseHedgeReval)
			select {
			case <-hedgeRollDone:
			case <-time.After(2 * time.Second):
				t.Fatal("R3-07 hedge rollback: timed out waiting for hedge B exit")
			}
			if rollBSends.Load() != 0 {
				t.Fatalf("R3-07 hedge rollback: hedge B sent %d frames after primary rollback, want 0", rollBSends.Load())
			}
			if psRollB.hasAdvRequestForType(corepb.Inventory_BLOCK, hHedgeRoll) {
				t.Fatal("R3-07 hedge rollback: hedge B typed block request was NOT cleared")
			}
			if !psRollB.hasFreshAdvBlockOffer(hHedgeRoll, rollHedgeAt, advReceiveTimeout) {
				t.Fatal("R3-07 hedge rollback: alternate peer B's unused offer was permanently lost after primary A rollback!")
			}
		}

		// P2-3 R3-07: Offer restoration MUST NOT race a newer accepted claim N+1 on peer B!
		// Park old hedge B AFTER clearAdvRequestIfSeq(N) and BEFORE restoreAdvBlockOfferIfGen
		// via testAfterHedgeClearBeforeOfferRestore; in that window B receives a new INV for X,
		// consumes offer gen 2, registers seq N+1, and sends FETCH. When old hedge B resumes,
		// N+1 MUST survive with zero restored obsolete offer — even after N+1 is later cleared!
		{
			var hP23 tcommon.Hash
			binary.BigEndian.PutUint64(hP23[:8], 1)
			hP23[31] = 0xe1
			p23A, close23A := testPeer(t, "p23-primary-a:18888")
			defer close23A()
			p23B, close23B := testPeer(t, "p23-hedge-b:18888")
			defer close23B()
			ps23A := &peerState{peer: p23A, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			ps23B := &peerState{peer: p23B, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			h.mu.Lock()
			h.peers[p23A.ID()] = ps23A
			h.peers[p23B.ID()] = ps23B
			h.mu.Unlock()
			defer func() {
				h.mu.Lock()
				delete(h.peers, p23A.ID())
				delete(h.peers, p23B.ID())
				h.mu.Unlock()
			}()

			atP23ASend := make(chan struct{})
			releaseP23ASend := make(chan struct{})
			var p23AOnce sync.Once
			var p23BSends atomic.Int32
			p23SendHook := func(p *p2p.Peer, code byte, _ []byte) bool {
				if p == p23A && code == p2p.MsgFetchInvData {
					p23AOnce.Do(func() {
						close(atP23ASend)
						<-releaseP23ASend
					})
					return false
				}
				if p == p23B && code == p2p.MsgFetchInvData {
					p23BSends.Add(1)
					return true
				}
				return false
			}
			testPeerTrySendHook.Store(&p23SendHook)
			defer func() {
				select {
				case <-releaseP23ASend:
				default:
					close(releaseP23ASend)
				}
			}()

			invP23, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP23[:]}})
			p23ADone := make(chan struct{})
			go func() {
				defer close(p23ADone)
				h.handleInventory(p23A, ps23A, invP23)
			}()
			select {
			case <-atP23ASend:
			case <-time.After(2 * time.Second):
				t.Fatal("P2-3: timed out waiting for primary A send")
			}

			h.fetchBlockMu.Lock()
			fb23 := h.inFlightBlock
			var p23HedgeAt time.Time
			if fb23 != nil {
				p23HedgeAt = fb23.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
			}
			h.fetchBlockMu.Unlock()
			if fb23 == nil {
				t.Fatal("P2-3: expected active inFlightBlock for primary A")
			}
			ps23B.recordAdvBlockOffer(hP23, 1, p23HedgeAt.Add(-time.Second))

			atP23Reval := make(chan struct{})
			releaseP23Reval := make(chan struct{})
			var p23RevalOnce sync.Once
			reval23Hook := func(got tcommon.Hash) {
				if got == hP23 {
					p23RevalOnce.Do(func() {
						close(atP23Reval)
						<-releaseP23Reval
					})
				}
			}
			atP23BeforeRestore := make(chan struct{})
			releaseP23BeforeRestore := make(chan struct{})
			var p23RestoreOnce sync.Once
			restore23Hook := func(got tcommon.Hash) {
				if got == hP23 {
					p23RestoreOnce.Do(func() {
						close(atP23BeforeRestore)
						<-releaseP23BeforeRestore
					})
				}
			}
			h.testBeforeHedgeTrackRevalidate.Store(&reval23Hook)
			h.testAfterHedgeClearBeforeOfferRestore.Store(&restore23Hook)
			defer func() {
				h.testBeforeHedgeTrackRevalidate.Store(nil)
				h.testAfterHedgeClearBeforeOfferRestore.Store(nil)
				for _, ch := range []chan struct{}{releaseP23Reval, releaseP23BeforeRestore} {
					select {
					case <-ch:
					default:
						close(ch)
					}
				}
			}()

			p23HedgeDone := make(chan struct{})
			go func() {
				defer close(p23HedgeDone)
				_ = h.checkHedgedBlockFetch(p23HedgeAt)
			}()
			select {
			case <-atP23Reval:
			case <-time.After(2 * time.Second):
				t.Fatal("P2-3: timed out waiting for testBeforeHedgeTrackRevalidate")
			}
			h.testBeforeHedgeTrackRevalidate.Store(nil)

			// Roll back Primary A so old hedge B takes the mismatch branch, clears seq N,
			// and parks right BEFORE restoreAdvBlockOfferIfGen!
			close(releaseP23ASend)
			<-p23ADone
			close(releaseP23Reval)
			select {
			case <-atP23BeforeRestore:
			case <-time.After(2 * time.Second):
				t.Fatal("P2-3: timed out waiting for testAfterHedgeClearBeforeOfferRestore")
			}
			h.testAfterHedgeClearBeforeOfferRestore.Store(nil)

			// In the window between clearAdvRequestIfSeq(N) and restoreAdvBlockOfferIfGen:
			// B receives a fresh INV for hP23 -> consumes offer gen 2, registers seq N+1, sends FETCH!
			h.handleInventory(p23B, ps23B, invP23)
			if p23BSends.Load() != 1 {
				t.Fatalf("P2-3: expected newer primary B request N+1 to send 1 fetch, got %d", p23BSends.Load())
			}
			ps23B.advReqMu.Lock()
			entryNPlus1, hasNPlus1 := ps23B.advRequestedBlk[hP23]
			ps23B.advReqMu.Unlock()
			if !hasNPlus1 || entryNPlus1.seq == 0 {
				t.Fatalf("P2-3: missing newer accepted request N+1 on peer B: has=%v entry=%+v", hasNPlus1, entryNPlus1)
			}

			// Resume old hedge B -> MUST NOT resurrect obsolete offer gen 1 alongside N+1!
			close(releaseP23BeforeRestore)
			select {
			case <-p23HedgeDone:
			case <-time.After(2 * time.Second):
				t.Fatal("P2-3: timed out waiting for old hedge B exit")
			}
			ps23B.advReqMu.Lock()
			afterEntry, stillHasNPlus1 := ps23B.advRequestedBlk[hP23]
			ps23B.advReqMu.Unlock()
			if !stillHasNPlus1 || afterEntry.seq != entryNPlus1.seq {
				t.Fatalf("P2-3: newer accepted request N+1 mutated/lost: has=%v seq=%d want=%d",
					stillHasNPlus1, afterEntry.seq, entryNPlus1.seq)
			}
			if ps23B.hasFreshAdvBlockOffer(hP23, p23HedgeAt, advReceiveTimeout) {
				t.Fatal("P2-3: obsolete offer gen 1 was resurrected alongside live request N+1!")
			}
			// Even after N+1 is later cleared (e.g. response discarded during sync/future ts),
			// obsolete offer gen 1 MUST still remain absent!
			ps23B.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hP23, entryNPlus1.seq)
			if ps23B.hasFreshAdvBlockOffer(hP23, p23HedgeAt, advReceiveTimeout) {
				t.Fatal("P2-3: obsolete offer gen 1 became eligible after N+1 was cleared!")
			}
			h.completeNextBlockFetch(hP23)
			h.clearAdvFetching(hP23)
		}

		// P2-3 (Round-12 inverse ordering): Peer B re-advertises X (gen 2) WHILE B's
		// earlier hedge provisional request seq N STILL EXISTS (before N clears). Primary
		// reservation fails (A still owns X), recording deferredByReqSeq=N on gen 2; then
		// B's hedge peerTrySend fails and clears N -> deferred gen 2 MUST be restored so
		// hasFreshAdvBlockOffer(X)==true and the next hedge selection succeeds on B!
		{
			var hP23Inv tcommon.Hash
			binary.BigEndian.PutUint64(hP23Inv[:8], 1)
			hP23Inv[31] = 0xe2
			p23iA, close23iA := testPeer(t, "p23inv-primary-a:18888")
			defer close23iA()
			p23iB, close23iB := testPeer(t, "p23inv-hedge-b:18888")
			defer close23iB()
			ps23iA := &peerState{peer: p23iA, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			ps23iB := &peerState{peer: p23iB, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			h.mu.Lock()
			h.peers[p23iA.ID()] = ps23iA
			h.peers[p23iB.ID()] = ps23iB
			h.mu.Unlock()
			defer func() {
				h.mu.Lock()
				delete(h.peers, p23iA.ID())
				delete(h.peers, p23iB.ID())
				h.mu.Unlock()
			}()

			var allowBSend atomic.Bool
			var bSendAttempts atomic.Int32
			var bSendAccepted atomic.Int32
			p23iHook := func(p *p2p.Peer, code byte, _ []byte) bool {
				if p == p23iA && code == p2p.MsgFetchInvData {
					return true // Primary A succeeds and stays active!
				}
				if p == p23iB && code == p2p.MsgFetchInvData {
					bSendAttempts.Add(1)
					if allowBSend.Load() {
						bSendAccepted.Add(1)
						return true
					}
					return false // First hedge attempt on B fails peerTrySend!
				}
				return false
			}
			testPeerTrySendHook.Store(&p23iHook)

			invP23i, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP23Inv[:]}})
			// Primary A claims and accepts hP23Inv.
			h.handleInventory(p23iA, ps23iA, invP23i)
			h.fetchBlockMu.Lock()
			fb23i := h.inFlightBlock
			var p23iHedgeAt time.Time
			if fb23i != nil {
				p23iHedgeAt = fb23i.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
			}
			h.fetchBlockMu.Unlock()
			if fb23i == nil {
				t.Fatal("P2-3 inverse: primary A did not establish active tracker")
			}

			// Peer B advertises gen 1; park B's hedge at testBeforeHedgeTrackRevalidate
			// (AFTER gen 1 is consumed and provisional seq N is registered, BEFORE send!).
			ps23iB.recordAdvBlockOffer(hP23Inv, 1, p23iHedgeAt.Add(-time.Second))
			at23iReval := make(chan struct{})
			release23iReval := make(chan struct{})
			var p23iRevalOnce sync.Once
			reval23iHook := func(got tcommon.Hash) {
				if got == hP23Inv {
					p23iRevalOnce.Do(func() {
						close(at23iReval)
						<-release23iReval
					})
				}
			}
			h.testBeforeHedgeTrackRevalidate.Store(&reval23iHook)
			hedge23iDone := make(chan struct{})
			var hedge23iStarted atomic.Bool
			defer func() {
				select {
				case <-release23iReval:
				default:
					close(release23iReval)
				}
				if hedge23iStarted.Load() {
					<-hedge23iDone
				}
				h.testBeforeHedgeTrackRevalidate.Store(nil)
			}()

			hedge23iStarted.Store(true)
			go func() {
				defer close(hedge23iDone)
				_ = h.checkHedgedBlockFetch(p23iHedgeAt)
			}()
			select {
			case <-at23iReval:
			case <-time.After(2 * time.Second):
				t.Fatal("P2-3 inverse: timed out waiting for testBeforeHedgeTrackRevalidate")
			}
			h.testBeforeHedgeTrackRevalidate.Store(nil)

			// BEFORE N clears: B re-advertises X -> recordAdvBlockOffer writes gen 2,
			// handleInventory consumes gen 2, primary reservation fails (A still owns X),
			// and restoreAdvBlockOfferIfGen defers gen 2 under live seq N!
			h.handleInventory(p23iB, ps23iB, invP23i)
			ps23iB.advReqMu.Lock()
			reqN23i, hasReqN23i := ps23iB.advRequestedBlk[hP23Inv]
			ps23iB.advBlockMu.Lock()
			offerBefore23i, hasOfferBefore23i := ps23iB.advBlockOffers[hP23Inv]
			ps23iB.advBlockMu.Unlock()
			ps23iB.advReqMu.Unlock()
			if !hasReqN23i || reqN23i.seq == 0 || !hasOfferBefore23i || offerBefore23i.gen != 2 || !offerBefore23i.consumed || offerBefore23i.deferredByReqSeq != reqN23i.seq {
				t.Fatalf("P2-3 inverse: expected gen 2 deferred under exact seq N=%d, got hasReq=%v hasOffer=%v entry=%+v",
					reqN23i.seq, hasReqN23i, hasOfferBefore23i, offerBefore23i)
			}
			if ps23iB.hasFreshAdvBlockOffer(hP23Inv, p23iHedgeAt, advReceiveTimeout) {
				t.Fatal("P2-3 inverse: gen 2 should remain deferred while provisional seq N is live")
			}

			// Resume B's hedge -> peerTrySend returns false -> clears N and restores deferred gen 2!
			close(release23iReval)
			select {
			case <-hedge23iDone:
			case <-time.After(2 * time.Second):
				t.Fatal("P2-3 inverse: timed out waiting for failed hedge exit")
			}
			if bSendAttempts.Load() != 1 || bSendAccepted.Load() != 0 {
				t.Fatalf("P2-3 inverse: expected 1 failed B send, got attempts=%d accepted=%d",
					bSendAttempts.Load(), bSendAccepted.Load())
			}
			if ps23iB.hasAdvRequestForType(corepb.Inventory_BLOCK, hP23Inv) {
				t.Fatal("P2-3 inverse: provisional seq N was not cleared after failed peerTrySend")
			}
			ps23iB.advBlockMu.Lock()
			offerAfter23i, hasOfferAfter23i := ps23iB.advBlockOffers[hP23Inv]
			ps23iB.advBlockMu.Unlock()
			if !hasOfferAfter23i || offerAfter23i.gen != 2 || offerAfter23i.consumed || offerAfter23i.deferredByReqSeq != 0 {
				t.Fatalf("P2-3 inverse: expected unchanged gen 2 restored cleanly after rollback, got hasOffer=%v entry=%+v",
					hasOfferAfter23i, offerAfter23i)
			}
			if !ps23iB.hasFreshAdvBlockOffer(hP23Inv, time.Now(), advReceiveTimeout) {
				t.Fatal("P2-3 inverse: newer unused offer gen 2 was permanently lost when provisional seq N failed!")
			}
			// Subsequent hedge selection on B MUST succeed now!
			allowBSend.Store(true)
			h.fetchBlockMu.Lock()
			nextHedgeAt := fb23i.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
			h.fetchBlockMu.Unlock()
			_ = h.checkHedgedBlockFetch(nextHedgeAt)
			if bSendAccepted.Load() != 1 {
				t.Fatalf("P2-3 inverse: subsequent hedge selection did not send on B, accepted=%d", bSendAccepted.Load())
			}
			h.completeNextBlockFetch(hP23Inv)
			h.clearAdvFetching(hP23Inv)
		}

		// P2-3 Round-14: Atomic hedge claimAdvBlockOfferAndRecordRequest prevents an
		// intervening INV from B from surviving as fresh after B's hedge sends
		// successfully (including after a future-block discard + new primary peer C).
		{
			var hP23Atom tcommon.Hash
			binary.BigEndian.PutUint64(hP23Atom[:8], 1)
			hP23Atom[31] = 0xeb
			pAtomA, closeAtomA := testPeer(t, "p23-atom-a:18888")
			defer closeAtomA()
			pAtomB, closeAtomB := testPeer(t, "p23-atom-b:18888")
			defer closeAtomB()
			pAtomC, closeAtomC := testPeer(t, "p23-atom-c:18888")
			defer closeAtomC()
			psAtomA := &peerState{peer: pAtomA, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			psAtomB := &peerState{peer: pAtomB, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			psAtomC := &peerState{peer: pAtomC, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			h.mu.Lock()
			h.peers[pAtomA.ID()] = psAtomA
			h.peers[pAtomB.ID()] = psAtomB
			h.peers[pAtomC.ID()] = psAtomC
			h.mu.Unlock()
			defer func() {
				h.mu.Lock()
				delete(h.peers, pAtomA.ID())
				delete(h.peers, pAtomB.ID())
				delete(h.peers, pAtomC.ID())
				h.mu.Unlock()
			}()

			var atomBSends atomic.Int32
			var atomBFirstSendPreTok atomic.Uint64
			atomHook := func(p *p2p.Peer, code byte, _ []byte) bool {
				if code == p2p.MsgFetchInvData {
					if p == pAtomB {
						if atomBSends.Add(1) == 1 {
							atomBFirstSendPreTok.Store(psAtomB.advOrderClock.Load())
						}
					}
					return true
				}
				return false
			}
			testPeerTrySendHook.Store(&atomHook)

			// (i) Deterministic interleaving: B's replacement INV arrives right after
			// atomic claimAdvBlockOfferAndRecordRequest (at testBeforeHedgeTrackRevalidate),
			// hedge succeeds, then future-block discard + new primary C MUST NOT re-fetch B.
			invAtom, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP23Atom[:]}})
			h.handleInventory(pAtomA, psAtomA, invAtom)
			h.fetchBlockMu.Lock()
			fbAtom := h.inFlightBlock
			var atomHedgeAt time.Time
			if fbAtom != nil {
				atomHedgeAt = fbAtom.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
			}
			h.fetchBlockMu.Unlock()
			if fbAtom == nil {
				t.Fatal("P2-3 atomic: primary A did not establish tracker")
			}
			psAtomB.recordAdvBlockOffer(hP23Atom, 1, atomHedgeAt.Add(-time.Second))
			atAtomReval := make(chan struct{})
			releaseAtomReval := make(chan struct{})
			var atomRevalOnce sync.Once
			atomRevalHook := func(got tcommon.Hash) {
				if got == hP23Atom {
					atomRevalOnce.Do(func() {
						close(atAtomReval)
						<-releaseAtomReval
					})
				}
			}
			h.testBeforeHedgeTrackRevalidate.Store(&atomRevalHook)
			atomHedgeDone := make(chan struct{})
			var atomHedgeStarted atomic.Bool
			defer func() {
				select {
				case <-releaseAtomReval:
				default:
					close(releaseAtomReval)
				}
				if atomHedgeStarted.Load() {
					<-atomHedgeDone
				}
				h.testBeforeHedgeTrackRevalidate.Store(nil)
			}()
			atomHedgeStarted.Store(true)
			go func() {
				defer close(atomHedgeDone)
				_ = h.checkHedgedBlockFetch(atomHedgeAt)
			}()
			select {
			case <-atAtomReval:
			case <-time.After(2 * time.Second):
				t.Fatal("P2-3 atomic: timed out waiting for testBeforeHedgeTrackRevalidate")
			}
			h.testBeforeHedgeTrackRevalidate.Store(nil)

			// B re-advertises X while A owns X and B's atomic claim already registered seq N.
			h.handleInventory(pAtomB, psAtomB, invAtom)
			psAtomB.advReqMu.Lock()
			reqAtom, hasReqAtom := psAtomB.advRequestedBlk[hP23Atom]
			psAtomB.advBlockMu.Lock()
			offerMidAtom := psAtomB.advBlockOffers[hP23Atom]
			psAtomB.advBlockMu.Unlock()
			psAtomB.advReqMu.Unlock()
			if !hasReqAtom || reqAtom.seq == 0 || offerMidAtom.gen != 2 || !offerMidAtom.consumed || offerMidAtom.deferredByReqSeq != reqAtom.seq {
				t.Fatalf("P2-3 atomic: expected gen 2 deferred under seq=%d, got hasReq=%v entry=%+v", reqAtom.seq, hasReqAtom, offerMidAtom)
			}
			close(releaseAtomReval)
			select {
			case <-atomHedgeDone:
			case <-time.After(2 * time.Second):
				t.Fatal("P2-3 atomic: timed out waiting for hedge send completion")
			}
			if atomBSends.Load() != 1 {
				t.Fatalf("P2-3 atomic: expected 1 B send, got %d", atomBSends.Load())
			}
			psAtomB.advBlockMu.Lock()
			offerAfterAtom := psAtomB.advBlockOffers[hP23Atom]
			psAtomB.advBlockMu.Unlock()
			if offerAfterAtom.gen != 2 || !offerAfterAtom.consumed || offerAfterAtom.deferredByReqSeq != 0 {
				t.Fatalf("P2-3 atomic: gen 2 must remain consumed with deferred=0 after hedge send, got %+v", offerAfterAtom)
			}
			// Simulate future-block discard (tracker & originating requests cleared without acquiring X),
			// then new primary C claims X -> B MUST NOT be hedge-eligible without a new post-send INV!
			h.completeNextBlockFetch(hP23Atom)
			h.clearAdvFetching(hP23Atom)
			psAtomA.clearAdvRequest(hP23Atom)
			psAtomB.clearAdvRequest(hP23Atom)
			h.handleInventory(pAtomC, psAtomC, invAtom)
			h.fetchBlockMu.Lock()
			fbAtomC := h.inFlightBlock
			var atomCHedgeAt time.Time
			if fbAtomC != nil {
				atomCHedgeAt = fbAtomC.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
			}
			h.fetchBlockMu.Unlock()
			if fbAtomC == nil {
				t.Fatal("P2-3 atomic: primary C did not establish tracker")
			}
			_ = h.checkHedgedBlockFetch(atomCHedgeAt)
			if atomBSends.Load() != 1 {
				t.Fatalf("P2-3 atomic: B received duplicate hedge fetch (%d sends) after future-block discard without new INV!", atomBSends.Load())
			}
			h.completeNextBlockFetch(hP23Atom)
			h.clearAdvFetching(hP23Atom)
			psAtomC.clearAdvRequest(hP23Atom)

			// (ii) P2-2 Round-15 deterministic delayed-INV regression using BOTH
			// testBeforeHedgeTrackRevalidate and testBeforeBlockOfferClaim:
			// B's hedge claims gen 1 + provisional N, B's replacement INV records gen 2
			// (installed directly as consumed+deferred under provisional N!) and suspends
			// at testBeforeBlockOfferClaim; B's hedge sends & settles (provisional=false,
			// deferred=0), A discards tracker & requests while B's handleInventory stays
			// suspended, then resuming B's handleInventory MUST NOT send a 2nd fetch!
			{
				var hP22Delay tcommon.Hash
				binary.BigEndian.PutUint64(hP22Delay[:8], 1)
				hP22Delay[31] = 0xed
				invDelay, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP22Delay[:]}})
				atomBSends.Store(0)
				h.handleInventory(pAtomA, psAtomA, invDelay)
				h.fetchBlockMu.Lock()
				fbDelay := h.inFlightBlock
				var delayHedgeAt time.Time
				if fbDelay != nil {
					delayHedgeAt = fbDelay.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
				}
				h.fetchBlockMu.Unlock()
				if fbDelay == nil {
					t.Fatal("P2-2 delayed-INV: primary A did not establish tracker")
				}
				psAtomB.recordAdvBlockOffer(hP22Delay, 1, delayHedgeAt.Add(-time.Second))

				atDelayReval := make(chan struct{})
				relDelayReval := make(chan struct{})
				var delayRevalOnce sync.Once
				delayRevalHook := func(got tcommon.Hash) {
					if got == hP22Delay {
						delayRevalOnce.Do(func() {
							close(atDelayReval)
							<-relDelayReval
						})
					}
				}
				atDelayClaim := make(chan struct{})
				relDelayClaim := make(chan struct{})
				var delayClaimOnce sync.Once
				delayClaimHook := func(got tcommon.Hash) {
					if got == hP22Delay {
						delayClaimOnce.Do(func() {
							close(atDelayClaim)
							<-relDelayClaim
						})
					}
				}
				h.testBeforeHedgeTrackRevalidate.Store(&delayRevalHook)
				h.testBeforeBlockOfferClaim.Store(&delayClaimHook)
				delayHedgeDone := make(chan struct{})
				delayInvDone := make(chan struct{})
				var delayHedgeStarted, delayInvStarted atomic.Bool
				defer func() {
					for _, ch := range []chan struct{}{relDelayReval, relDelayClaim} {
						select {
						case <-ch:
						default:
							close(ch)
						}
					}
					if delayHedgeStarted.Load() {
						<-delayHedgeDone
					}
					if delayInvStarted.Load() {
						<-delayInvDone
					}
					h.testBeforeHedgeTrackRevalidate.Store(nil)
					h.testBeforeBlockOfferClaim.Store(nil)
				}()

				delayHedgeStarted.Store(true)
				go func() {
					defer close(delayHedgeDone)
					_ = h.checkHedgedBlockFetch(delayHedgeAt)
				}()
				select {
				case <-atDelayReval:
				case <-time.After(2 * time.Second):
					t.Fatal("P2-2 delayed-INV: timed out waiting for testBeforeHedgeTrackRevalidate")
				}
				h.testBeforeHedgeTrackRevalidate.Store(nil)

				// Start B's replacement INV and suspend it AFTER recordAdvBlockOffer
				// and BEFORE consumeAdvBlockOfferAt (testBeforeBlockOfferClaim)!
				delayInvStarted.Store(true)
				go func() {
					defer close(delayInvDone)
					h.handleInventory(pAtomB, psAtomB, invDelay)
				}()
				select {
				case <-atDelayClaim:
				case <-time.After(2 * time.Second):
					t.Fatal("P2-2 delayed-INV: timed out waiting for testBeforeBlockOfferClaim")
				}
				h.testBeforeBlockOfferClaim.Store(nil)

				// Verify gen 2 was installed directly as consumed+deferred under provisional N!
				psAtomB.advReqMu.Lock()
				reqDelay, hasReqDelay := psAtomB.advRequestedBlk[hP22Delay]
				psAtomB.advBlockMu.Lock()
				offerSuspended := psAtomB.advBlockOffers[hP22Delay]
				psAtomB.advBlockMu.Unlock()
				psAtomB.advReqMu.Unlock()
				if !hasReqDelay || !reqDelay.provisional || reqDelay.seq == 0 || !offerSuspended.consumed || offerSuspended.deferredByReqSeq != reqDelay.seq {
					t.Fatalf("P2-2 delayed-INV: expected gen 2 consumed+deferred under provisional seq=%d, got req=%+v offer=%+v",
						reqDelay.seq, reqDelay, offerSuspended)
				}

				// Resume B's hedge -> sends successfully & settles provisional=false, deferred=0!
				close(relDelayReval)
				select {
				case <-delayHedgeDone:
				case <-time.After(2 * time.Second):
					t.Fatal("P2-2 delayed-INV: timed out waiting for hedge send")
				}
				if atomBSends.Load() != 1 {
					t.Fatalf("P2-2 delayed-INV: expected 1 B send after hedge, got %d", atomBSends.Load())
				}
				// Verify request settled to accepted (provisional=false) with exact seq
				// and gen 2 stays consumed with deferredByReqSeq cleared!
				psAtomB.advReqMu.Lock()
				reqSettled, okReqSettled := psAtomB.advRequestedBlk[hP22Delay]
				psAtomB.advBlockMu.Lock()
				offerSettled, hasOfferSettled := psAtomB.advBlockOffers[hP22Delay]
				psAtomB.advBlockMu.Unlock()
				psAtomB.advReqMu.Unlock()
				if !okReqSettled || reqSettled.seq != reqDelay.seq || reqSettled.provisional ||
					!hasOfferSettled || offerSettled.gen != offerSuspended.gen || !offerSettled.consumed || offerSettled.deferredByReqSeq != 0 {
					t.Fatalf("P2-2 delayed-INV: expected settled non-provisional req seq=%d & consumed offer gen=%d, got okReq=%v req=%+v hasOffer=%v offer=%+v",
						reqDelay.seq, offerSuspended.gen, okReqSettled, reqSettled, hasOfferSettled, offerSettled)
				}

				// Complete/discard A while B's handleInventory is STILL suspended!
				h.completeNextBlockFetch(hP22Delay)
				h.clearAdvFetching(hP22Delay)
				psAtomA.clearAdvRequest(hP22Delay)
				psAtomB.clearAdvRequest(hP22Delay)

				// Now release & join B's suspended handleInventory -> MUST NOT send a 2nd fetch!
				close(relDelayClaim)
				select {
				case <-delayInvDone:
				case <-time.After(2 * time.Second):
					t.Fatal("P2-2 delayed-INV: timed out waiting for delayed handleInventory exit")
				}
				if atomBSends.Load() != 1 {
					t.Fatalf("P2-2 delayed-INV: delayed pre-send INV authorized %d B fetches, want 1!", atomBSends.Load())
				}

				// P2-1 R3-07: Deterministic completion-before-peerTrySend regression!
				// Suspend B's hedge INSIDE testPeerTrySendHook (strictly AFTER B is
				// added to hedgedOriginPeers/provisionalPeers and fetchBlockMu.Unlock(),
				// BEFORE peerTrySend returns true), complete A (future-block discard),
				// record B's replacement INV (paused at testBeforeBlockOfferClaim),
				// then resume both workers and require EXACTLY 1 B fetch!
				func() {
					var hP21Comp tcommon.Hash
					binary.BigEndian.PutUint64(hP21Comp[:8], 1)
					hP21Comp[31] = 0xef
					invP21, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP21Comp[:]}})
					atomBSends.Store(0)
					h.handleInventory(pAtomA, psAtomA, invP21)
					h.fetchBlockMu.Lock()
					fbP21 := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbP21 == nil || fbP21.hash != hP21Comp {
						t.Fatal("P2-1 completion-before-send: primary A did not establish tracker")
					}
					hedgeAtP21 := fbP21.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
					psAtomB.recordAdvBlockOffer(hP21Comp, 1, hedgeAtP21.Add(-time.Second))
					psAtomB.advBlockMu.Lock()
					gen1P21 := psAtomB.advBlockOffers[hP21Comp].gen
					psAtomB.advBlockMu.Unlock()

					atP21Send := make(chan struct{})
					relP21Send := make(chan struct{})
					var p21SendOnce sync.Once
					var p21BSends atomic.Int32
					p21BeforeSendHook := func(got tcommon.Hash) {
						if got == hP21Comp {
							p21SendOnce.Do(func() {
								close(atP21Send)
								<-relP21Send
							})
						}
					}
					h.testBeforeHedgeSend.Store(&p21BeforeSendHook)
					p21SendHook := func(p *p2p.Peer, code byte, data []byte) bool {
						if p == pAtomB && code == p2p.MsgFetchInvData {
							p21BSends.Add(1)
						}
						return true
					}
					prevP21Send := testPeerTrySendHook.Swap(&p21SendHook)
					defer testPeerTrySendHook.Store(prevP21Send)

					p21HedgeDone := make(chan struct{})
					p21InvDone := make(chan struct{})
					var p21InvStarted atomic.Bool
					atP21Claim := make(chan struct{})
					relP21Claim := make(chan struct{})
					defer func() {
						select {
						case <-relP21Send:
						default:
							close(relP21Send)
						}
						select {
						case <-relP21Claim:
						default:
							close(relP21Claim)
						}
						<-p21HedgeDone
						if p21InvStarted.Load() {
							<-p21InvDone
						}
						h.testBeforeHedgeSend.Store(nil)
						h.testBeforeBlockOfferClaim.Store(nil)
					}()
					go func() {
						defer close(p21HedgeDone)
						_ = h.checkHedgedBlockFetch(hedgeAtP21)
					}()
					select {
					case <-atP21Send:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-1 completion-before-send: timed out waiting for B testBeforeHedgeSend pause")
					}
					h.testBeforeHedgeSend.Store(nil)

					// A returns future block -> discardNextBlockFetch WHILE B
					// is still suspended pre-send before trySendAdvFetchOrdered!
					h.clearAdvFetching(hP21Comp)
					psAtomA.clearAdvRequest(hP21Comp)
					h.discardNextBlockFetch(hP21Comp)

					// Verify B's provisional request was NOT deleted by completion, only
					// marked completedWhileProv=true!
					psAtomB.advReqMu.Lock()
					reqProvComp, okProvComp := psAtomB.advRequestedBlk[hP21Comp]
					psAtomB.advReqMu.Unlock()
					if !okProvComp || !reqProvComp.provisional || !reqProvComp.completedWhileProv || reqProvComp.seq == 0 {
						t.Fatalf("P2-1 completion-before-send: completion erased provisional request! ok=%v req=%+v",
							okProvComp, reqProvComp)
					}

					// Now B re-advertises X before its first send succeeds; pause its
					// handleInventory at testBeforeBlockOfferClaim!
					var p21ClaimOnce sync.Once
					p21ClaimHook := func(got tcommon.Hash) {
						if got == hP21Comp {
							p21ClaimOnce.Do(func() {
								close(atP21Claim)
								<-relP21Claim
							})
						}
					}
					h.testBeforeBlockOfferClaim.Store(&p21ClaimHook)
					p21InvStarted.Store(true)
					go func() {
						defer close(p21InvDone)
						h.handleInventory(pAtomB, psAtomB, invP21)
					}()
					select {
					case <-atP21Claim:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-1 completion-before-send: timed out waiting for B replacement INV")
					}
					h.testBeforeBlockOfferClaim.Store(nil)

					// Verify gen 2 (exact gen1P21+1) was installed consumed+deferred under provisional seq N!
					psAtomB.advBlockMu.Lock()
					offP21Def, hasOffP21Def := psAtomB.advBlockOffers[hP21Comp]
					psAtomB.advBlockMu.Unlock()
					if !hasOffP21Def || offP21Def.gen != gen1P21+1 || !offP21Def.consumed || offP21Def.deferredByReqSeq != reqProvComp.seq {
						t.Fatalf("P2-1 completion-before-send: replacement INV not deferred under provisional seq=%d (want gen=%d): has=%v offer=%+v",
							reqProvComp.seq, gen1P21+1, hasOffP21Def, offP21Def)
					}

					// Resume B's original hedge send -> succeeds (1st fetch) and retires
					// completedWhileProv request while keeping gen 2 consumed!
					close(relP21Send)
					select {
					case <-p21HedgeDone:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-1 completion-before-send: timed out waiting for B hedge completion")
					}
					psAtomB.advReqMu.Lock()
					_, stillLiveP21 := psAtomB.advRequestedBlk[hP21Comp]
					psAtomB.advBlockMu.Lock()
					offP21Settled, hasOffP21Settled := psAtomB.advBlockOffers[hP21Comp]
					psAtomB.advBlockMu.Unlock()
					psAtomB.advReqMu.Unlock()
					if stillLiveP21 || !hasOffP21Settled || offP21Settled.gen != offP21Def.gen || !offP21Settled.consumed || offP21Settled.deferredByReqSeq != 0 {
						t.Fatalf("P2-1 completion-before-send: unexpected post-settlement state: stillLive=%v hasOff=%v offer=%+v",
							stillLiveP21, hasOffP21Settled, offP21Settled)
					}

					// Resume B's suspended handleInventory -> MUST NOT send a 2nd fetch!
					close(relP21Claim)
					select {
					case <-p21InvDone:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-1 completion-before-send: timed out waiting for B handleInventory exit")
					}
					if p21BSends.Load() != 1 {
						t.Fatalf("P2-1 completion-before-send: B sent %d fetches without a post-send INV, want 1!", p21BSends.Load())
					}
				}()

				// P3-1 R16: Failed hedge dispatch (peerTrySend returning false) after A's
				// future-block discard MUST restore B's unused deferred replacement offer
				// so a subsequent primary tracker C can still hedge to B!
				func() {
					pAtomC31, closeAtomC31 := testPeer(t, "adv-atom-c31:18888")
					defer closeAtomC31()
					psAtomC31 := &peerState{peer: pAtomC31, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
					h.mu.Lock()
					h.peers[pAtomC31.ID()] = psAtomC31
					h.mu.Unlock()
					defer func() {
						h.mu.Lock()
						delete(h.peers, pAtomC31.ID())
						h.mu.Unlock()
					}()

					var hP31Fail tcommon.Hash
					binary.BigEndian.PutUint64(hP31Fail[:8], 1)
					hP31Fail[31] = 0xed
					invP31, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP31Fail[:]}})
					h.handleInventory(pAtomA, psAtomA, invP31)
					h.fetchBlockMu.Lock()
					fbP31 := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbP31 == nil || fbP31.hash != hP31Fail {
						t.Fatal("P3-1 failed-dispatch: primary A did not establish tracker")
					}
					hedgeAtP31 := fbP31.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
					psAtomB.recordAdvBlockOffer(hP31Fail, 1, hedgeAtP31.Add(-time.Second))
					psAtomB.advBlockMu.Lock()
					gen1P31 := psAtomB.advBlockOffers[hP31Fail].gen
					psAtomB.advBlockMu.Unlock()

					atP31Send := make(chan struct{})
					relP31Send := make(chan struct{})
					var p31SendOnce sync.Once
					var p31FailFirst atomic.Bool
					p31FailFirst.Store(true)
					var p31BSends atomic.Int32
					p31BeforeSendHook := func(got tcommon.Hash) {
						if got == hP31Fail {
							p31SendOnce.Do(func() {
								close(atP31Send)
								<-relP31Send
							})
						}
					}
					h.testBeforeHedgeSend.Store(&p31BeforeSendHook)
					p31SendHook := func(p *p2p.Peer, code byte, data []byte) bool {
						if p == pAtomB && code == p2p.MsgFetchInvData {
							if p31FailFirst.Swap(false) {
								return false
							}
							p31BSends.Add(1)
						}
						return true
					}
					prevP31Send := testPeerTrySendHook.Swap(&p31SendHook)
					defer testPeerTrySendHook.Store(prevP31Send)

					p31HedgeDone := make(chan struct{})
					p31InvDone := make(chan struct{})
					var p31InvStarted atomic.Bool
					atP31Claim := make(chan struct{})
					relP31Claim := make(chan struct{})
					defer func() {
						select {
						case <-relP31Send:
						default:
							close(relP31Send)
						}
						select {
						case <-relP31Claim:
						default:
							close(relP31Claim)
						}
						<-p31HedgeDone
						if p31InvStarted.Load() {
							<-p31InvDone
						}
						h.testBeforeHedgeSend.Store(nil)
						h.testBeforeBlockOfferClaim.Store(nil)
					}()
					go func() {
						defer close(p31HedgeDone)
						_ = h.checkHedgedBlockFetch(hedgeAtP31)
					}()
					select {
					case <-atP31Send:
					case <-time.After(2 * time.Second):
						t.Fatal("P3-1 failed-dispatch: timed out waiting for B testBeforeHedgeSend pause")
					}
					h.testBeforeHedgeSend.Store(nil)

					// A returns future block -> discardNextBlockFetch (not acquired)!
					h.clearAdvFetching(hP31Fail)
					psAtomA.clearAdvRequest(hP31Fail)
					h.discardNextBlockFetch(hP31Fail)

					// B advertises replacement INV (gen 2) deferred under N; pause before claim!
					var p31ClaimOnce sync.Once
					p31ClaimHook := func(got tcommon.Hash) {
						if got == hP31Fail {
							p31ClaimOnce.Do(func() {
								close(atP31Claim)
								<-relP31Claim
							})
						}
					}
					h.testBeforeBlockOfferClaim.Store(&p31ClaimHook)
					p31InvStarted.Store(true)
					go func() {
						defer close(p31InvDone)
						h.handleInventory(pAtomB, psAtomB, invP31)
					}()
					select {
					case <-atP31Claim:
					case <-time.After(2 * time.Second):
						t.Fatal("P3-1 failed-dispatch: timed out waiting for B replacement INV")
					}
					h.testBeforeBlockOfferClaim.Store(nil)

					// Resume B's hedge -> peerTrySend returns FALSE (0 fetches sent)!
					// Replacement gen 2 MUST be restored to fresh (consumed=false, deferred=0)!
					close(relP31Send)
					select {
					case <-p31HedgeDone:
					case <-time.After(2 * time.Second):
						t.Fatal("P3-1 failed-dispatch: timed out waiting for failed hedge exit")
					}
					psAtomB.advReqMu.Lock()
					_, hasReqP31After := psAtomB.advRequestedBlk[hP31Fail]
					psAtomB.advBlockMu.Lock()
					offP31Restored, hasOffP31 := psAtomB.advBlockOffers[hP31Fail]
					psAtomB.advBlockMu.Unlock()
					psAtomB.advReqMu.Unlock()
					if hasReqP31After || !hasOffP31 || offP31Restored.gen != gen1P31+1 || offP31Restored.consumed || offP31Restored.deferredByReqSeq != 0 {
						t.Fatalf("P3-1 failed-dispatch: unused replacement offer lost after discard+failed send! hasReq=%v hasOff=%v offer=%+v want gen=%d fresh",
							hasReqP31After, hasOffP31, offP31Restored, gen1P31+1)
					}

					// Let C establish a new primary tracker BEFORE B's suspended handleInventory
					// resumes (so handleInventory hits claimAdvBlockFetchForPeer==false and
					// preserves gen 2!), then verify C stalls -> B hedges using restored gen 2!
					h.handleInventory(pAtomC31, psAtomC31, invP31)
					close(relP31Claim)
					select {
					case <-p31InvDone:
					case <-time.After(2 * time.Second):
						t.Fatal("P3-1 failed-dispatch: timed out waiting for B handleInventory exit")
					}
					h.fetchBlockMu.Lock()
					fbC31 := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbC31 == nil || fbC31.hash != hP31Fail || fbC31.peer != pAtomC31 {
						t.Fatalf("P3-1 failed-dispatch: primary C did not establish tracker: fb=%+v", fbC31)
					}
					_ = h.checkHedgedBlockFetch(fbC31.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond))
					if p31BSends.Load() != 1 {
						t.Fatalf("P3-1 failed-dispatch: B could not hedge on restored gen 2 under C! sends=%d want 1", p31BSends.Load())
					}
					h.completeNextBlockFetch(hP31Fail)
					h.clearAdvFetching(hP31Fail)
					psAtomC31.clearAdvRequest(hP31Fail)
					psAtomB.clearAdvRequest(hP31Fail)
				}()

				// P2-2 R16 (both directions):
				// (a) Delayed pre-send INV paused BEFORE recordAdvBlockOffer (strictly
				//     after ingressToken capture & recordAdvReceive) while B's hedge claims
				//     gen 1, sends, and settles -> resuming handleInventory sees ingressToken
				//     < settledTok and installs gen 2 as consumed -> after A discard + C
				//     primary stall, B MUST send 1 fetch total (NEVER 2)!
				// (b) Opposite interval: genuinely post-send INV arrives AFTER peerTrySend
				//     accepted the frame and BEFORE settleAdvRequestAcceptedAt -> settlement
				//     sees ingressToken > dispatchToken and releases gen 2 as fresh -> after
				//     A discard + C primary stall, B IS hedge-eligible (2 fetches total)!
				func() {
					pAtomC22, closeAtomC22 := testPeer(t, "adv-atom-c22:18888")
					defer closeAtomC22()
					psAtomC22 := &peerState{peer: pAtomC22, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
					h.mu.Lock()
					h.peers[pAtomC22.ID()] = psAtomC22
					h.mu.Unlock()
					defer func() {
						h.mu.Lock()
						delete(h.peers, pAtomC22.ID())
						h.mu.Unlock()
					}()

					// Direction (a): Delayed pre-send INV paused before recordAdvBlockOffer.
					var hP22Pre tcommon.Hash
					binary.BigEndian.PutUint64(hP22Pre[:8], 1)
					hP22Pre[31] = 0xe9
					invPre, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP22Pre[:]}})
					atomBSends.Store(0)
					h.handleInventory(pAtomA, psAtomA, invPre)
					h.fetchBlockMu.Lock()
					fbPre := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbPre == nil || fbPre.hash != hP22Pre {
						t.Fatal("P2-2(a): primary A did not establish tracker")
					}
					hedgeAtPre := fbPre.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
					psAtomB.recordAdvBlockOffer(hP22Pre, 1, hedgeAtPre.Add(-time.Second))
					psAtomB.advBlockMu.Lock()
					gen1Pre22 := psAtomB.advBlockOffers[hP22Pre].gen
					psAtomB.advBlockMu.Unlock()

					atBeforeRec := make(chan struct{})
					relBeforeRec := make(chan struct{})
					var beforeRecOnce sync.Once
					beforeRecHook := func(got tcommon.Hash) {
						if got == hP22Pre {
							beforeRecOnce.Do(func() {
								close(atBeforeRec)
								<-relBeforeRec
							})
						}
					}
					h.testBeforeRecordAdvBlockOffer.Store(&beforeRecHook)
					preInvDone := make(chan struct{})
					defer func() {
						select {
						case <-relBeforeRec:
						default:
							close(relBeforeRec)
						}
						<-preInvDone
						h.testBeforeRecordAdvBlockOffer.Store(nil)
					}()
					go func() {
						defer close(preInvDone)
						h.handleInventory(pAtomB, psAtomB, invPre)
					}()
					select {
					case <-atBeforeRec:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-2(a): timed out waiting for testBeforeRecordAdvBlockOffer")
					}
					h.testBeforeRecordAdvBlockOffer.Store(nil)

					// While B's pre-send INV is paused BEFORE recordAdvBlockOffer, B's
					// hedge claims gen 1, sends (1st fetch), and settles seq N!
					if !h.checkHedgedBlockFetch(hedgeAtPre) || atomBSends.Load() != 1 {
						t.Fatalf("P2-2(a): expected 1st B hedge send, got sends=%d", atomBSends.Load())
					}
					// Resume delayed pre-send INV -> MUST install exact gen1Pre22+1 as consumed!
					close(relBeforeRec)
					select {
					case <-preInvDone:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-2(a): timed out waiting for delayed handleInventory exit")
					}
					psAtomB.advBlockMu.Lock()
					offPre22, hasOffPre22 := psAtomB.advBlockOffers[hP22Pre]
					psAtomB.advBlockMu.Unlock()
					if !hasOffPre22 || offPre22.gen != gen1Pre22+1 || !offPre22.consumed || offPre22.deferredByReqSeq != 0 {
						t.Fatalf("P2-2(a): expected exact consumed replacement gen %d before discard, got has=%v offer=%+v",
							gen1Pre22+1, hasOffPre22, offPre22)
					}
					// A discards future block -> C becomes primary and stalls -> B MUST NOT
					// send a 2nd fetch!
					h.clearAdvFetching(hP22Pre)
					psAtomA.clearAdvRequest(hP22Pre)
					h.discardNextBlockFetch(hP22Pre)
					h.handleInventory(pAtomC22, psAtomC22, invPre)
					h.fetchBlockMu.Lock()
					fbPreC := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbPreC == nil || fbPreC.peer != pAtomC22 {
						t.Fatalf("P2-2(a): primary C did not establish tracker: fb=%+v", fbPreC)
					}
					_ = h.checkHedgedBlockFetch(fbPreC.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond))
					if atomBSends.Load() != 1 {
						t.Fatalf("P2-2(a): delayed pre-send INV authorized %d B fetches under C, want 1!", atomBSends.Load())
					}
					h.completeNextBlockFetch(hP22Pre)
					h.clearAdvFetching(hP22Pre)
					psAtomC22.clearAdvRequest(hP22Pre)
					psAtomB.clearAdvRequest(hP22Pre)

					// Direction (b): Genuinely post-send INV arrives AFTER peerTrySend
					// succeeded and BEFORE settleAdvRequestAcceptedAt -> MUST stay usable!
					var hP22Post tcommon.Hash
					binary.BigEndian.PutUint64(hP22Post[:8], 1)
					hP22Post[31] = 0xe8
					invPost22, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP22Post[:]}})
					atomBSends.Store(0)
					h.handleInventory(pAtomA, psAtomA, invPost22)
					h.fetchBlockMu.Lock()
					fbPost22 := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbPost22 == nil || fbPost22.hash != hP22Post {
						t.Fatal("P2-2(b): primary A did not establish tracker")
					}
					hedgeAtPost22 := fbPost22.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
					psAtomB.recordAdvBlockOffer(hP22Post, 1, hedgeAtPost22.Add(-time.Second))

					atAfterSend := make(chan struct{})
					relAfterSend := make(chan struct{})
					var afterSendOnce sync.Once
					afterSendHook := func(got tcommon.Hash) {
						if got == hP22Post {
							afterSendOnce.Do(func() {
								close(atAfterSend)
								<-relAfterSend
							})
						}
					}
					h.testAfterHedgeSendBeforeSettle.Store(&afterSendHook)
					postHedgeDone := make(chan struct{})
					defer func() {
						select {
						case <-relAfterSend:
						default:
							close(relAfterSend)
						}
						<-postHedgeDone
						h.testAfterHedgeSendBeforeSettle.Store(nil)
					}()
					go func() {
						defer close(postHedgeDone)
						_ = h.checkHedgedBlockFetch(hedgeAtPost22)
					}()
					select {
					case <-atAfterSend:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-2(b): timed out waiting for testAfterHedgeSendBeforeSettle")
					}
					h.testAfterHedgeSendBeforeSettle.Store(nil)

					// B receives a genuinely post-send INV AFTER peerTrySend succeeded
					// (ingressToken > dispatchToken) while settlement is paused!
					h.handleInventory(pAtomB, psAtomB, invPost22)
					close(relAfterSend)
					select {
					case <-postHedgeDone:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-2(b): timed out waiting for hedge settlement")
					}
					if atomBSends.Load() != 1 {
						t.Fatalf("P2-2(b): expected 1 B send before C hedge, got %d", atomBSends.Load())
					}
					// Settlement MUST have released genuinely post-send gen 2 as fresh!
					if !psAtomB.hasFreshAdvBlockOffer(hP22Post, time.Now(), advReceiveTimeout) {
						t.Fatal("P2-2(b): post-send INV arriving between send and settlement was wrongly left consumed!")
					}
					// A discards -> C becomes primary and stalls -> B hedges on gen 2!
					h.clearAdvFetching(hP22Post)
					psAtomA.clearAdvRequest(hP22Post)
					h.discardNextBlockFetch(hP22Post)
					h.handleInventory(pAtomC22, psAtomC22, invPost22)
					h.fetchBlockMu.Lock()
					fbPost22C := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbPost22C == nil || fbPost22C.peer != pAtomC22 {
						t.Fatalf("P2-2(b): primary C did not establish tracker: fb=%+v", fbPost22C)
					}
					_ = h.checkHedgedBlockFetch(fbPost22C.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond))
					if atomBSends.Load() != 2 {
						t.Fatalf("P2-2(b): B was not hedge-eligible on post-send offer under C! sends=%d want 2", atomBSends.Load())
					}
					h.completeNextBlockFetch(hP22Post)
					h.clearAdvFetching(hP22Post)
					psAtomC22.clearAdvRequest(hP22Post)
					psAtomB.clearAdvRequest(hP22Post)

					// Direction (c) R18/R20 P2-1: Atomic peerTrySend + dispatchToken ordering
					// boundary via leaf advOrderMu! Use a deterministic advOrderMu.TryLock()
					// contention probe proving handleInventory actually contended on
					// advOrderMu BEFORE advOrderMu was released and BEFORE dispatchToken was
					// allocated (zero sleep/Gosched), yet serialized with exact
					// dispatchToken=pre+1 and ingressToken=pre+2 so B stays hedge-eligible under C!
					var hP21Ord tcommon.Hash
					binary.BigEndian.PutUint64(hP21Ord[:8], 1)
					hP21Ord[31] = 0xe6
					invP21Ord, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP21Ord[:]}})
					var ordBSends atomic.Int32
					invLaunchCh := make(chan struct{})
					atOrderContention := make(chan struct{})
					invDoneOrd := make(chan struct{})
					var ordLaunchOnce sync.Once
					var ordContentionOnce sync.Once
					var ordContentionTimedOut atomic.Bool
					var ordClockAdvancedEarly atomic.Bool
					var ordPreClock atomic.Uint64
					contentionHook := func() {
						ordContentionOnce.Do(func() { close(atOrderContention) })
					}
					psAtomB.testOnAdvOrderContention.Store(&contentionHook)
					ordSendHook := func(p *p2p.Peer, code byte, _ []byte) bool {
						if code == p2p.MsgFetchInvData {
							if p == pAtomB {
								if ordBSends.Add(1) == 1 {
									// Signal concurrent post-send INV right as send 1 accepts,
									// while advOrderMu is STILL held and BEFORE dispatchToken
									// is allocated! Wait deterministically until handleInventory
									// actually fails advOrderMu.TryLock() (proving real lock
									// contention!) and verify advOrderClock did not advance early.
									ordLaunchOnce.Do(func() {
										preClock := psAtomB.advOrderClock.Load()
										ordPreClock.Store(preClock)
										close(invLaunchCh)
										select {
										case <-atOrderContention:
										case <-time.After(2 * time.Second):
											ordContentionTimedOut.Store(true)
											return
										}
										if psAtomB.advOrderClock.Load() != preClock {
											ordClockAdvancedEarly.Store(true)
										}
									})
								}
							}
							return true
						}
						return false
					}
					prevOrdHook := testPeerTrySendHook.Swap(&ordSendHook)
					var ordInvStarted atomic.Bool
					defer func() {
						psAtomB.testOnAdvOrderContention.Store(nil)
						testPeerTrySendHook.Store(prevOrdHook)
						ordLaunchOnce.Do(func() { close(invLaunchCh) })
						if ordInvStarted.Load() {
							select {
							case <-invDoneOrd:
							case <-time.After(2 * time.Second):
							}
						}
					}()

					h.handleInventory(pAtomA, psAtomA, invP21Ord)
					h.fetchBlockMu.Lock()
					fbOrd := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbOrd == nil || fbOrd.hash != hP21Ord {
						t.Fatal("P2-1(c): primary A did not establish tracker")
					}
					hedgeAtOrd := fbOrd.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
					psAtomB.recordAdvBlockOffer(hP21Ord, 1, hedgeAtOrd.Add(-time.Second))
					psAtomB.advBlockMu.Lock()
					gen1Ord := psAtomB.advBlockOffers[hP21Ord].gen
					psAtomB.advBlockMu.Unlock()

					ordInvStarted.Store(true)
					go func() {
						defer close(invDoneOrd)
						<-invLaunchCh
						h.handleInventory(pAtomB, psAtomB, invP21Ord)
					}()
					if !h.checkHedgedBlockFetch(hedgeAtOrd) {
						t.Fatal("P2-1(c): expected hedge to succeed")
					}
					select {
					case <-invDoneOrd:
					case <-time.After(2 * time.Second):
						t.Fatal("P2-1(c): timed out waiting for post-send INV")
					}
					psAtomB.testOnAdvOrderContention.Store(nil)
					if ordContentionTimedOut.Load() {
						t.Fatal("P2-1(c): concurrent post-send INV did not contend on advOrderMu while peerTrySend was executing!")
					}
					if ordClockAdvancedEarly.Load() {
						t.Fatal("P2-1(c): post-send INV bypassed advOrderMu serialization and advanced advOrderClock before dispatchToken allocation!")
					}
					psAtomB.advReqMu.Lock()
					settledTokOrd, hasSettledOrd := psAtomB.advBlkSettledToken[hP21Ord]
					psAtomB.advBlockMu.Lock()
					offOrd, hasOffOrd := psAtomB.advBlockOffers[hP21Ord]
					psAtomB.advBlockMu.Unlock()
					psAtomB.advReqMu.Unlock()
					wantDispatchTok := ordPreClock.Load() + 1
					wantIngressTok := ordPreClock.Load() + 2
					if !hasSettledOrd || !hasOffOrd || offOrd.gen != gen1Ord+1 || settledTokOrd != wantDispatchTok || offOrd.ingressToken != wantIngressTok || offOrd.consumed {
						t.Fatalf("P2-1(c): post-send INV across send-acceptance boundary misclassified! hasSettled=%v settledTok=%d (want %d) hasOff=%v offer=%+v want gen=%d ingressToken=%d fresh",
							hasSettledOrd, settledTokOrd, wantDispatchTok, hasOffOrd, offOrd, gen1Ord+1, wantIngressTok)
					}
					// Discard A -> C primary stalls -> B MUST hedge on gen 2!
					h.clearAdvFetching(hP21Ord)
					psAtomA.clearAdvRequest(hP21Ord)
					h.discardNextBlockFetch(hP21Ord)
					h.handleInventory(pAtomC22, psAtomC22, invP21Ord)
					h.fetchBlockMu.Lock()
					fbOrdC := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbOrdC == nil || fbOrdC.peer != pAtomC22 {
						t.Fatalf("P2-1(c): primary C did not establish tracker: fb=%+v", fbOrdC)
					}
					_ = h.checkHedgedBlockFetch(fbOrdC.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond))
					if ordBSends.Load() != 2 {
						t.Fatalf("P2-1(c): B was not hedge-eligible under C after send-acceptance post-send INV! sends=%d want 2", ordBSends.Load())
					}
					h.completeNextBlockFetch(hP21Ord)
					h.clearAdvFetching(hP21Ord)
					psAtomC22.clearAdvRequest(hP21Ord)
					psAtomB.clearAdvRequest(hP21Ord)
				}()

				// P3-2 R16: Deduplicated originPeers + exact per-peer reqSeq matching in
				// completeNextBlockFetch ensures an old tracker completion can NEVER
				// clear or mark a newer request N+1 for the same peer & hash!
				func() {
					var hP32Seq tcommon.Hash
					binary.BigEndian.PutUint64(hP32Seq[:8], 1)
					hP32Seq[31] = 0xe7
					invP32, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP32Seq[:]}})
					atomBSends.Store(0)
					h.handleInventory(pAtomA, psAtomA, invP32)
					h.fetchBlockMu.Lock()
					fb32 := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fb32 == nil || fb32.hash != hP32Seq {
						t.Fatal("P3-2 stale-seq: primary A did not establish tracker")
					}
					psAtomB.recordAdvBlockOffer(hP32Seq, 1, fb32.lastAttempt)
					if !h.checkHedgedBlockFetch(fb32.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)) {
						t.Fatal("P3-2 stale-seq: expected B hedge to attach (adding A to hedgedOriginPeers)")
					}
					psAtomA.advReqMu.Lock()
					oldSeqA := psAtomA.advRequestedBlk[hP32Seq].seq
					psAtomA.advReqMu.Unlock()
					if oldSeqA == 0 {
						t.Fatal("P3-2 stale-seq: expected primary A seq > 0")
					}
					// Simulate A's old seq N already cleared and A registering a NEW
					// request N+1 (provisional or accepted) before the old tracker completes!
					psAtomA.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hP32Seq, oldSeqA)
					newSeqA, okNewA := psAtomA.recordProvisionalAdvBlockRequest(hP32Seq, time.Now())
					if !okNewA || newSeqA <= oldSeqA {
						t.Fatalf("P3-2 stale-seq: failed to register newer req N+1: ok=%v newSeq=%d oldSeq=%d", okNewA, newSeqA, oldSeqA)
					}
					// Complete old tracker (which contains A in BOTH fb.peer AND hedgedOriginPeers)!
					h.completeNextBlockFetch(hP32Seq)
					psAtomA.advReqMu.Lock()
					reqNewA, stillHasNewA := psAtomA.advRequestedBlk[hP32Seq]
					psAtomA.advReqMu.Unlock()
					psAtomB.advReqMu.Lock()
					_, stillHasOldB := psAtomB.advRequestedBlk[hP32Seq]
					psAtomB.advReqMu.Unlock()
					if !stillHasNewA || reqNewA.seq != newSeqA || reqNewA.completedWhileProv {
						t.Fatalf("P3-2 stale-seq: old completion corrupted newer request N+1! has=%v req=%+v want seq=%d untouched",
							stillHasNewA, reqNewA, newSeqA)
					}
					if stillHasOldB {
						t.Fatal("P3-2 stale-seq: old tracker completion did not clear owned peer B seq")
					}
					h.clearAdvFetching(hP32Seq)
					psAtomA.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hP32Seq, newSeqA)

					// Also verify detached post-stopInFlightNextBlock completion
					// (normal delivery path where fb is detached with empty
					// provisionalPeers leaving only hedgedOriginPeers + hedgedOriginSeqs):
					// completion MUST still match exact seq and leave N+1 untouched!
					var hP32Det tcommon.Hash
					binary.BigEndian.PutUint64(hP32Det[:8], 1)
					hP32Det[31] = 0xe8
					invP32Det, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP32Det[:]}})
					h.handleInventory(pAtomA, psAtomA, invP32Det)
					psAtomA.advReqMu.Lock()
					oldDetSeqA := psAtomA.advRequestedBlk[hP32Det].seq
					psAtomA.advReqMu.Unlock()
					if oldDetSeqA == 0 {
						t.Fatal("P3-2 detached stale-seq: expected primary A seq > 0")
					}
					// Detach tracker via stopInFlightNextBlock (simulating handleBlock before InsertBlock).
					h.stopInFlightNextBlock(hP32Det)
					// Old seq clears and A registers newer N+1 before completeNextBlockFetch runs.
					psAtomA.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hP32Det, oldDetSeqA)
					newDetSeqA, okNewDetA := psAtomA.recordProvisionalAdvBlockRequest(hP32Det, time.Now())
					if !okNewDetA || newDetSeqA <= oldDetSeqA {
						t.Fatalf("P3-2 detached stale-seq: register N+1 failed: ok=%v new=%d old=%d", okNewDetA, newDetSeqA, oldDetSeqA)
					}
					h.completeNextBlockFetch(hP32Det)
					psAtomA.advReqMu.Lock()
					reqNewDetA, hasNewDetA := psAtomA.advRequestedBlk[hP32Det]
					psAtomA.advReqMu.Unlock()
					if !hasNewDetA || reqNewDetA.seq != newDetSeqA || reqNewDetA.completedWhileProv {
						t.Fatalf("P3-2 detached stale-seq: detached completion corrupted N+1! has=%v req=%+v want seq=%d",
							hasNewDetA, reqNewDetA, newDetSeqA)
					}
					h.clearAdvFetching(hP32Det)
					psAtomA.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hP32Det, newDetSeqA)

					// P3-1 + P3-2 R18: Late primary registration (primary A pauses at
					// testAfterBlockReserveBeforeReq BEFORE recordProvisionalAdvBlockRequest;
					// B hedges & discards; A resumes, registers N, self-clears N via
					// alreadyCompleted, settles N, then registers N+1).
					// Verify: (a) discard skips unguarded clearAdvRequest for unbound A,
					// so N+1 stays untouched; (b) hedgedOriginSeqs has ZERO leaked entries!
					var hP31Late tcommon.Hash
					binary.BigEndian.PutUint64(hP31Late[:8], 1)
					hP31Late[31] = 0xe5
					invP31Late, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hP31Late[:]}})
					atLateRes := make(chan struct{})
					relLateRes := make(chan struct{})
					var lateResOnce sync.Once
					lateResHook := func(got tcommon.Hash) {
						if got == hP31Late {
							lateResOnce.Do(func() {
								close(atLateRes)
								<-relLateRes
							})
						}
					}
					h.testAfterBlockReserveBeforeReq.Store(&lateResHook)
					lateInvDone := make(chan struct{})
					defer func() {
						select {
						case <-relLateRes:
						default:
							close(relLateRes)
						}
						<-lateInvDone
						h.testAfterBlockReserveBeforeReq.Store(nil)
					}()
					go func() {
						defer close(lateInvDone)
						h.handleInventory(pAtomA, psAtomA, invP31Late)
					}()
					select {
					case <-atLateRes:
					case <-time.After(2 * time.Second):
						t.Fatal("P3-1/P3-2 late-primary: timed out waiting for testAfterBlockReserveBeforeReq")
					}
					h.testAfterBlockReserveBeforeReq.Store(nil)

					// Primary A published fb (with pendingSeqPeers[A]) but has NOT registered reqSeq yet.
					// B hedges (verifying B actually dispatched!) and launches discardNextBlockFetch
					// suspended RIGHT AFTER fetchBlockMu.Unlock() (before the peer cleanup loop)!
					h.fetchBlockMu.Lock()
					fbLate := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbLate == nil || fbLate.hash != hP31Late {
						t.Fatalf("P3-1/P3-2 late-primary: expected primary tracker for %s, got %+v", hP31Late, fbLate)
					}
					atomBSends.Store(0)
					psAtomB.recordAdvBlockOffer(hP31Late, 1, fbLate.lastAttempt)
					if !h.checkHedgedBlockFetch(fbLate.lastAttempt.Add(h.fetchBlockTimeout+time.Millisecond)) || atomBSends.Load() != 1 {
						t.Fatalf("P3-1/P3-2 late-primary: expected B hedge to dispatch 1 fetch, got sends=%d", atomBSends.Load())
					}

					atDiscardCleanup := make(chan struct{})
					relDiscardCleanup := make(chan struct{})
					var discardPauseOnce sync.Once
					discardPauseHook := func(got tcommon.Hash) {
						if got == hP31Late {
							discardPauseOnce.Do(func() {
								close(atDiscardCleanup)
								<-relDiscardCleanup
							})
						}
					}
					h.testAfterCompleteCollectBeforeClear.Store(&discardPauseHook)
					firstDiscardDone := make(chan struct{})
					defer func() {
						select {
						case <-relDiscardCleanup:
						default:
							close(relDiscardCleanup)
						}
						<-firstDiscardDone
						h.testAfterCompleteCollectBeforeClear.Store(nil)
					}()
					go func() {
						defer close(firstDiscardDone)
						h.discardNextBlockFetch(hP31Late)
					}()
					select {
					case <-atDiscardCleanup:
					case <-time.After(2 * time.Second):
						t.Fatal("P3-1/P3-2 late-primary: timed out waiting for first discard cleanup barrier")
					}
					h.testAfterCompleteCollectBeforeClear.Store(nil)
					h.clearAdvFetching(hP31Late)

					// Resume A WHILE the first discard's cleanup loop is STILL SUSPENDED:
					// A registers N, sees fb.completed, marks N completedWhileProv, sends &
					// settles (retiring N), and MUST NOT recreate hedgedOriginSeqs[hP31Late]!
					close(relLateRes)
					select {
					case <-lateInvDone:
					case <-time.After(2 * time.Second):
						t.Fatal("P3-1/P3-2 late-primary: timed out waiting for primary A exit")
					}
					// Inspect BOTH origin maps BEFORE releasing the first discard and WITHOUT
					// running any second discard!
					h.fetchBlockMu.Lock()
					leakedPeersBefore := len(h.hedgedOriginPeers)
					leakedSeqsBefore := len(h.hedgedOriginSeqs)
					h.fetchBlockMu.Unlock()
					if leakedPeersBefore != 0 || leakedSeqsBefore != 0 {
						t.Fatalf("P3-2 late-primary: origin maps leaked after late primary registration! peers=%d seqs=%d",
							leakedPeersBefore, leakedSeqsBefore)
					}
					psAtomA.advReqMu.Lock()
					_, stillHasOldLateA := psAtomA.advRequestedBlk[hP31Late]
					psAtomA.advReqMu.Unlock()
					if stillHasOldLateA {
						t.Fatal("P3-1/P3-2 late-primary: primary A's old completedWhileProv request N was not retired on settlement")
					}
					// Register newer request N+1 on A BEFORE the first discard's cleanup loop runs!
					seqLateN1, okLateN1 := psAtomA.recordProvisionalAdvBlockRequest(hP31Late, time.Now())
					if !okLateN1 || seqLateN1 == 0 {
						t.Fatal("P3-1/P3-2 late-primary: failed to register N+1 on A")
					}
					// Now release the suspended FIRST discard's cleanup loop -> it MUST skip
					// unguarded clearAdvRequest for unbound A, leaving N+1 completely untouched!
					close(relDiscardCleanup)
					select {
					case <-firstDiscardDone:
					case <-time.After(2 * time.Second):
						t.Fatal("P3-1/P3-2 late-primary: timed out waiting for first discard exit")
					}
					h.fetchBlockMu.Lock()
					leakedPeersAfter := len(h.hedgedOriginPeers)
					leakedSeqsAfter := len(h.hedgedOriginSeqs)
					h.fetchBlockMu.Unlock()
					if leakedPeersAfter != 0 || leakedSeqsAfter != 0 {
						t.Fatalf("P3-2 late-primary: origin maps non-empty after first discard: peers=%d seqs=%d",
							leakedPeersAfter, leakedSeqsAfter)
					}
					psAtomA.advReqMu.Lock()
					reqLateN1, hasLateN1 := psAtomA.advRequestedBlk[hP31Late]
					psAtomA.advReqMu.Unlock()
					if !hasLateN1 || reqLateN1.seq != seqLateN1 || reqLateN1.completedWhileProv {
						t.Fatalf("P3-1 late-primary: suspended first discard corrupted newer N+1! has=%v req=%+v want seq=%d",
							hasLateN1, reqLateN1, seqLateN1)
					}
					psAtomA.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hP31Late, seqLateN1)
					h.clearAdvFetching(hP31Late)
				}()

				// P3-3 R16: Provisional dispatch lifetime is isolated from peer response
				// timeout, capacity eviction, and repeat block consumption!
				func() {
					pProv, closeProv := testPeer(t, "adv-prov-life:18888")
					defer closeProv()
					psProv := &peerState{peer: pProv, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
					t0 := time.Unix(1_700_000_000, 0)
					var hProv tcommon.Hash
					hProv[0] = 0x55
					psProv.recordAdvBlockOffer(hProv, 1, t0)
					_, _, provSeq, okProv := psProv.claimAdvBlockOfferAndRecordRequest(hProv, t0)
					if !okProv || provSeq == 0 {
						t.Fatal("P3-3 prov-lifetime: failed to register provisional block request")
					}
					tLate := t0.Add(advReceiveTimeout + 10*time.Second)
					// 1. Provisional request must NEVER trigger response-timeout disconnect
					//    (neither before nor after completedWhileProv is marked)!
					if psProv.hasExpiredAdvRequestWithPrune(tLate, advReceiveTimeout, nil) {
						t.Fatal("P3-3 prov-lifetime: unsettled provisional entry triggered peer response timeout!")
					}
					psProv.clearAdvRequest(hProv)
					if psProv.hasExpiredAdvRequestWithPrune(tLate, advReceiveTimeout, nil) {
						t.Fatal("P3-3 prov-lifetime: completedWhileProv entry triggered peer response timeout!")
					}
					// 2. Single-use consumeAdvBlockRequest on provisional entry: 1st call
					//    succeeds, 2nd duplicate call returns false!
					if _, okFirst := psProv.consumeAdvBlockRequest(hProv); !okFirst {
						t.Fatal("P3-3 prov-lifetime: 1st consumeAdvBlockRequest on provisional entry failed")
					}
					if _, okSecond := psProv.consumeAdvBlockRequest(hProv); okSecond {
						t.Fatal("P3-3 prov-lifetime: 2nd duplicate consumeAdvBlockRequest on provisional entry returned true!")
					}
					// Reset to clean unsettled provisional entry to verify capacity eviction
					// immunity AND acceptance-time response timeout start!
					psProv.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hProv, provSeq)
					psProv.recordAdvBlockOffer(hProv, 1, t0)
					_, _, provSeq2, okProv2 := psProv.claimAdvBlockOfferAndRecordRequest(hProv, t0)
					if !okProv2 || provSeq2 == 0 {
						t.Fatal("P3-3 prov-lifetime: failed to register 2nd provisional entry")
					}
					// Seed a LIVE (unexpired) head entry + expired interior accepted entries
					// (forcing outOfOrder full-map sweep rather than head-only FIFO prune!)
					// plus the provisional survivor hProv filling all advRequestedBlockMaxSize slots!
					var hLiveHead tcommon.Hash
					binary.BigEndian.PutUint64(hLiveHead[:8], 9)
					hLiveHead[31] = 0x98
					tLiveHead := tLate.Add(-time.Second) // strictly unexpired at tLate!
					if _, okLive := psProv.recordAdvRequestForType(corepb.Inventory_BLOCK, hLiveHead, tLiveHead); !okLive {
						t.Fatal("P3-3 prov-lifetime: failed to seed live head entry")
					}
					var hExpiredInterior tcommon.Hash
					for i := 0; i < advRequestedBlockMaxSize-2; i++ {
						var hk tcommon.Hash
						binary.BigEndian.PutUint64(hk[:8], uint64(i+10))
						hk[31] = 0x99
						ts := t0.Add(time.Duration(i) * time.Millisecond) // strictly expired at tLate (< tLiveHead -> outOfOrder=true!)
						if i == 0 {
							hExpiredInterior = hk
						}
						if _, okFill := psProv.recordAdvRequestForType(corepb.Inventory_BLOCK, hk, ts); !okFill {
							t.Fatalf("P3-3 prov-lifetime: failed to fill slot %d", i)
						}
					}
					var hTrigger tcommon.Hash
					hTrigger[31] = 0xaa
					if _, okTrig := psProv.recordAdvRequestForType(corepb.Inventory_BLOCK, hTrigger, tLate); !okTrig {
						t.Fatal("P3-3 prov-lifetime: expected full-map sweep to evict expired interior entries while preserving live head & provisional survivor")
					}
					psProv.advReqMu.Lock()
					survProv, hasSurvProv := psProv.advRequestedBlk[hProv]
					_, hasLiveHead := psProv.advRequestedBlk[hLiveHead]
					_, hasExpiredInt := psProv.advRequestedBlk[hExpiredInterior]
					sweepsCount := psProv.advReqBlkMeta.sweeps
					outOfOrderAfter := psProv.advReqBlkMeta.outOfOrder
					psProv.advReqMu.Unlock()
					if !hasSurvProv || survProv.seq != provSeq2 || !survProv.provisional {
						t.Fatalf("P3-3 prov-lifetime: provisional entry was evicted by capacity sweep! has=%v entry=%+v",
							hasSurvProv, survProv)
					}
					if !hasLiveHead || hasExpiredInt {
						t.Fatalf("P3-3 prov-lifetime: unexpected accepted survival after sweep: hasLiveHead=%v hasExpiredInt=%v",
							hasLiveHead, hasExpiredInt)
					}
					if sweepsCount == 0 || outOfOrderAfter {
						t.Fatalf("P3-3 prov-lifetime: expected full-map sweep & clean rebuild: sweeps=%d outOfOrder=%v",
							sweepsCount, outOfOrderAfter)
					}
					psProv.clearAdvRequest(hLiveHead)
					// 3. Settle accepted at tAccept -> response timeout starts at tAccept!
					tAccept := tLate.Add(5 * time.Second)
					psProv.clearAdvRequest(hTrigger)
					psProv.settleAdvRequestAcceptedAt(hProv, provSeq2, psProv.nextAdvOrderToken(), tAccept)
					if psProv.hasExpiredAdvRequest(tAccept.Add(advReceiveTimeout-time.Second), advReceiveTimeout) {
						t.Fatal("P3-3 prov-lifetime: newly accepted request expired before advReceiveTimeout from tAccept!")
					}
					if !psProv.hasExpiredAdvRequest(tAccept.Add(advReceiveTimeout+time.Second), advReceiveTimeout) {
						t.Fatal("P3-3 prov-lifetime: accepted request did not expire after advReceiveTimeout from tAccept!")
					}
				}()

				// P3-5 R3-07: Full handleInventory post-send offer preservation!
				// After B's hedge settles (provisional==false), run FULL handleInventory
				// for a genuinely post-send INV from B while the accepted request is live,
				// verify gen 2 stays fresh/unconsumed, discard A's future block, start a
				// new primary tracker on C, and verify B IS hedge-eligible on gen 2!
				func() {
					pAtomC, closeAtomC := testPeer(t, "adv-atom-c:18888")
					defer closeAtomC()
					psAtomC := &peerState{peer: pAtomC, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
					h.mu.Lock()
					h.peers[pAtomC.ID()] = psAtomC
					h.mu.Unlock()
					defer func() {
						h.mu.Lock()
						delete(h.peers, pAtomC.ID())
						h.mu.Unlock()
					}()

					var hPostSend tcommon.Hash
					binary.BigEndian.PutUint64(hPostSend[:8], 1)
					hPostSend[31] = 0xee
					invPost, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hPostSend[:]}})
					atomBSends.Store(0)

					// Primary A + B initial offer (gen 1) + B hedge settles accepted!
					h.handleInventory(pAtomA, psAtomA, invPost)
					h.fetchBlockMu.Lock()
					fbPost := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbPost == nil || fbPost.hash != hPostSend {
						t.Fatal("P3-5 post-send: primary A did not establish tracker")
					}
					hedgeAtPost := fbPost.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
					psAtomB.recordAdvBlockOffer(hPostSend, 1, hedgeAtPost.Add(-time.Second))
					psAtomB.advBlockMu.Lock()
					gen1Post := psAtomB.advBlockOffers[hPostSend].gen
					psAtomB.advBlockMu.Unlock()
					if !h.checkHedgedBlockFetch(hedgeAtPost) || atomBSends.Load() != 1 {
						t.Fatalf("P3-5 post-send: expected 1st B hedge send, got sends=%d", atomBSends.Load())
					}
					psAtomB.advReqMu.Lock()
					accReqPost, okAccPost := psAtomB.advRequestedBlk[hPostSend]
					psAtomB.advReqMu.Unlock()
					if !okAccPost || accReqPost.provisional || accReqPost.seq == 0 {
						t.Fatalf("P3-5 post-send: expected settled accepted request on B, got ok=%v req=%+v", okAccPost, accReqPost)
					}

					// Run FULL handleInventory for B's genuinely post-send INV while
					// accReqPost is STILL live -> must NOT send yet AND must NOT eat gen 2!
					h.handleInventory(pAtomB, psAtomB, invPost)
					if atomBSends.Load() != 1 {
						t.Fatalf("P3-5 post-send: full handleInventory sent while accepted req live: sends=%d", atomBSends.Load())
					}
					psAtomB.advReqMu.Lock()
					reqAfterInv, okReqAfterInv := psAtomB.advRequestedBlk[hPostSend]
					psAtomB.advBlockMu.Lock()
					postOffer, hasPostOffer := psAtomB.advBlockOffers[hPostSend]
					psAtomB.advBlockMu.Unlock()
					psAtomB.advReqMu.Unlock()
					if !okReqAfterInv || reqAfterInv.seq != accReqPost.seq || reqAfterInv.provisional {
						t.Fatalf("P3-5 post-send: live accepted req mutated: ok=%v req=%+v want seq=%d", okReqAfterInv, reqAfterInv, accReqPost.seq)
					}
					if !hasPostOffer || postOffer.gen != gen1Post+1 || postOffer.consumed || postOffer.deferredByReqSeq != 0 {
						t.Fatalf("P3-5 post-send: full handleInventory consumed genuinely post-send offer! has=%v offer=%+v want gen=%d fresh",
							hasPostOffer, postOffer, gen1Post+1)
					}

					// Future-block discard on A clears A & B accepted requests; B's post-send
					// offer gen1Post+1 stays fresh for a later hedge!
					h.clearAdvFetching(hPostSend)
					psAtomA.clearAdvRequest(hPostSend)
					h.discardNextBlockFetch(hPostSend)
					psAtomB.advReqMu.Lock()
					_, stillReqPost := psAtomB.advRequestedBlk[hPostSend]
					psAtomB.advReqMu.Unlock()
					if stillReqPost {
						t.Fatal("P3-5 post-send: expected accepted request cleared after future-block discard")
					}

					// New primary C starts tracker -> C stalls -> B MUST hedge on gen1Post+1!
					h.handleInventory(pAtomC, psAtomC, invPost)
					h.fetchBlockMu.Lock()
					fbPostC := h.inFlightBlock
					h.fetchBlockMu.Unlock()
					if fbPostC == nil || fbPostC.hash != hPostSend || fbPostC.peer != pAtomC {
						t.Fatalf("P3-5 post-send: new primary C did not establish tracker: fb=%+v", fbPostC)
					}
					hedgeAtPostC := fbPostC.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
					_ = h.checkHedgedBlockFetch(hedgeAtPostC)
					if atomBSends.Load() != 2 {
						t.Fatalf("P3-5 post-send: B was NOT hedge-eligible on preserved post-send offer! sends=%d, want 2", atomBSends.Load())
					}
					h.completeNextBlockFetch(hPostSend)
					h.clearAdvFetching(hPostSend)
					psAtomC.clearAdvRequest(hPostSend)
					psAtomB.clearAdvRequest(hPostSend)
				}()
			}

			// (iii) Concurrent -race stress: race B's checkHedgedBlockFetch, B's
			// handleInventory(INV(X)), and UNGATED concurrent A discard
			// (discardNextBlockFetch, NOT acquisition!) across 30 rounds.
			// Tracks original 0/1/2-send outcomes SEPARATELY from follow-up retries,
			// requires hasSettledTokR on 1-send rounds, compares against exact
			// send-1 dispatch token on 2-send rounds, and validates independent
			// test-side dispatch-vs-ingress ordering!
			var origTotalBSends int32
			var origZeroRounds, origOneRounds, origTwoRounds int
			var followUpRetries int
			var extClock atomic.Uint64
			for round := 0; round < 30; round++ {
				var hRace tcommon.Hash
				binary.BigEndian.PutUint64(hRace[:8], 1)
				hRace[30] = byte(round + 1)
				hRace[31] = 0xec
				invRace, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hRace[:]}})
				atomBSends.Store(0)
				atomBFirstSendPreTok.Store(0)
				var send1PreExt, send1PostExt, invPreExt, invPostExt atomic.Uint64
				raceSendHook := func(p *p2p.Peer, code byte, _ []byte) bool {
					if code == p2p.MsgFetchInvData {
						if p == pAtomB {
							if atomBSends.Add(1) == 1 {
								// Under advOrderMu, advOrderClock is incremented by +1 right after
								// peerTrySend returns true, so exact firstSendDispatchTok == pre + 1.
								atomBFirstSendPreTok.Store(psAtomB.advOrderClock.Load())
								send1PreExt.Store(extClock.Add(1))
							}
						}
						return true
					}
					return false
				}
				prevRaceSend := testPeerTrySendHook.Swap(&raceSendHook)
				afterSendExtHook := func(got tcommon.Hash) {
					if got == hRace {
						send1PostExt.CompareAndSwap(0, extClock.Add(1))
					}
				}
				h.testAfterHedgeSendBeforeSettle.Store(&afterSendExtHook)

				h.handleInventory(pAtomA, psAtomA, invRace)
				h.fetchBlockMu.Lock()
				fbR := h.inFlightBlock
				var hedgeAtR time.Time
				if fbR != nil {
					hedgeAtR = fbR.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond)
				}
				h.fetchBlockMu.Unlock()
				if fbR == nil {
					h.testAfterHedgeSendBeforeSettle.Store(nil)
					testPeerTrySendHook.Store(prevRaceSend)
					t.Fatalf("P2-3 atomic race round %d: primary A did not establish tracker", round)
				}
				psAtomB.advReqMu.Lock()
				baseSettled := psAtomB.advReqBlkSettled
				psAtomB.advReqMu.Unlock()
				psAtomB.recordAdvBlockOffer(hRace, 1, hedgeAtR.Add(-time.Second))
				psAtomB.advBlockMu.Lock()
				gen1Race := psAtomB.advBlockOffers[hRace].gen
				psAtomB.advBlockMu.Unlock()

				var wg sync.WaitGroup
				startCh := make(chan struct{})
				// Run first 15 rounds without concurrent discard and last 15 rounds
				// WITH UNGATED concurrent A future-block discard racing both!
				withConcurrentDiscard := round >= 15
				if withConcurrentDiscard {
					wg.Add(3)
				} else {
					wg.Add(2)
				}
				go func() {
					defer wg.Done()
					<-startCh
					_ = h.checkHedgedBlockFetch(hedgeAtR)
				}()
				go func() {
					defer wg.Done()
					<-startCh
					invPreExt.Store(extClock.Add(1))
					h.handleInventory(pAtomB, psAtomB, invRace)
					invPostExt.Store(extClock.Add(1))
				}()
				if withConcurrentDiscard {
					go func() {
						defer wg.Done()
						<-startCh
						h.discardNextBlockFetch(hRace)
						h.clearAdvFetchingIfOwner(hRace, pAtomA)
						psAtomA.clearAdvRequest(hRace)
					}()
				}
				close(startCh)
				roundDone := make(chan struct{})
				go func() {
					wg.Wait()
					close(roundDone)
				}()
				select {
				case <-roundDone:
				case <-time.After(5 * time.Second):
					t.Fatalf("P2-1/P3-8 round %d: timed out waiting for concurrent hedge/INV/discard goroutines", round)
				}
				h.testAfterHedgeSendBeforeSettle.Store(nil)
				testPeerTrySendHook.Store(prevRaceSend)

				psAtomB.advReqMu.Lock()
				finalSettledR := psAtomB.advReqBlkSettled
				settledTokR, hasSettledTokR := psAtomB.advBlkSettledToken[hRace]
				psAtomB.advBlockMu.Lock()
				finalOfferR, hasFinalOfferR := psAtomB.advBlockOffers[hRace]
				psAtomB.advBlockMu.Unlock()
				psAtomB.advReqMu.Unlock()

				sendsR := atomBSends.Load()
				origTotalBSends += sendsR
				// P3-8: require exact gen1+1 offer existence, exact settlement-counter
				// delta match, at most 2 sends for a 2-generation fixture, independent
				// send-vs-ingress ordering assertions, and explicit 0/1/2-send checks!
				if !hasFinalOfferR || finalOfferR.gen != gen1Race+1 {
					t.Fatalf("P3-8 atomic race round %d: missing or wrong replacement offer gen: has=%v offer=%+v want gen=%d",
						round, hasFinalOfferR, finalOfferR, gen1Race+1)
				}
				if finalSettledR-baseSettled != uint64(sendsR) {
					t.Fatalf("P3-8 atomic race round %d: settlement counter delta=%d != accepted B sends=%d",
						round, finalSettledR-baseSettled, sendsR)
				}
				if sendsR > 2 {
					t.Fatalf("P3-8 atomic race round %d: 2-generation fixture authorized %d sends (max 2)!", round, sendsR)
				}
				// Independent external-clock checks (do NOT depend on implementation's dispatchToken):
				s1Pre, s1Post := send1PreExt.Load(), send1PostExt.Load()
				iPre, iPost := invPreExt.Load(), invPostExt.Load()
				if s1Pre > 0 && iPost < s1Pre {
					if sendsR > 1 || psAtomB.hasFreshAdvBlockOffer(hRace, time.Now(), advReceiveTimeout) {
						t.Fatalf("P2-1/P3-8 atomic race round %d: INV finished strictly before send 1 started (iPost=%d < s1Pre=%d) yet sends=%d or offer fresh!",
							round, iPost, s1Pre, sendsR)
					}
				}
				if s1Post > 0 && iPre > s1Post && sendsR == 1 {
					if !psAtomB.hasFreshAdvBlockOffer(hRace, time.Now(), advReceiveTimeout) {
						t.Fatalf("P2-1/P3-8 atomic race round %d: INV started strictly after send 1 returned (iPre=%d > s1Post=%d) yet offer was consumed!",
							round, iPre, s1Post)
					}
				}
				switch sendsR {
				case 0:
					origZeroRounds++
					// 0 B sends: gen 2 MUST remain fresh and immediately usable for a
					// subsequent eligible hedge retry (counted separately from orig sends!).
					if finalOfferR.consumed || finalOfferR.deferredByReqSeq != 0 || !psAtomB.hasFreshAdvBlockOffer(hRace, time.Now(), advReceiveTimeout) {
						t.Fatalf("P3-8 atomic race round %d: 0-send round lost fresh offer: offer=%+v", round, finalOfferR)
					}
					prevRetrySend := testPeerTrySendHook.Swap(&raceSendHook)
					if !withConcurrentDiscard {
						_ = h.checkHedgedBlockFetch(hedgeAtR)
					} else {
						h.discardNextBlockFetch(hRace)
						h.clearAdvFetching(hRace)
						psAtomA.clearAdvRequest(hRace)
						psAtomB.clearAdvRequest(hRace)
						h.handleInventory(pAtomC, psAtomC, invRace)
						h.fetchBlockMu.Lock()
						fbRetryC := h.inFlightBlock
						h.fetchBlockMu.Unlock()
						if fbRetryC == nil || fbRetryC.peer != pAtomC {
							testPeerTrySendHook.Store(prevRetrySend)
							t.Fatalf("P3-8 atomic race round %d: 0-send follow-up primary C failed: fb=%+v", round, fbRetryC)
						}
						_ = h.checkHedgedBlockFetch(fbRetryC.lastAttempt.Add(h.fetchBlockTimeout + time.Millisecond))
						psAtomC.clearAdvRequest(hRace)
					}
					testPeerTrySendHook.Store(prevRetrySend)
					if atomBSends.Load() != 1 {
						t.Fatalf("P3-8 atomic race round %d: 0-send round follow-up eligible hedge sent %d, want 1", round, atomBSends.Load())
					}
					followUpRetries++
				case 1:
					origOneRounds++
					// Exactly 1 B send: settledTokR MUST exist and equals send 1's exact
					// dispatchToken (pre+1), so ingressToken > settledTokR is exact!
					firstDispatchTok := atomBFirstSendPreTok.Load() + 1
					if !hasSettledTokR || settledTokR != firstDispatchTok {
						t.Fatalf("P3-8 atomic race round %d: 1-send missing/mismatched settledTok: has=%v got=%d want=%d",
							round, hasSettledTokR, settledTokR, firstDispatchTok)
					}
					gen2WasPostSend := finalOfferR.ingressToken > settledTokR
					if !gen2WasPostSend && psAtomB.hasFreshAdvBlockOffer(hRace, time.Now(), advReceiveTimeout) {
						t.Fatalf("P2-1/P2-2/P3-8 atomic race round %d: intervening pre-send INV left fresh offer after 1 B send (settledTok=%d offer=%+v)!",
							round, settledTokR, finalOfferR)
					}
					if gen2WasPostSend && !psAtomB.hasFreshAdvBlockOffer(hRace, time.Now(), advReceiveTimeout) {
						t.Fatalf("P3-8 atomic race round %d: unused post-settlement gen 2 offer was wrongly consumed (settledTok=%d offer=%+v)!",
							round, settledTokR, finalOfferR)
					}
				case 2:
					origTwoRounds++
					// 2 B sends: firstSendDispatchTok == atomBFirstSendPreTok + 1 is send 1's
					// exact dispatch token; gen 2's ingressToken MUST strictly exceed
					// firstSendDispatchTok AND strictly precede send 2's settledTokR!
					firstDispatchTok := atomBFirstSendPreTok.Load() + 1
					if !hasSettledTokR || atomBFirstSendPreTok.Load() == 0 || finalOfferR.ingressToken <= firstDispatchTok || finalOfferR.ingressToken >= settledTokR {
						t.Fatalf("P2-1/P2-2/P3-8 atomic race round %d: pre-send INV authorized 2 B fetches (firstDispatchTok=%d settledTok=%d offer=%+v)!",
							round, firstDispatchTok, settledTokR, finalOfferR)
					}
					if psAtomB.hasFreshAdvBlockOffer(hRace, time.Now(), advReceiveTimeout) {
						t.Fatalf("P3-8 atomic race round %d: offer still fresh after 2 sends (offer=%+v)!", round, finalOfferR)
					}
				}
				h.completeNextBlockFetch(hRace)
				h.clearAdvFetching(hRace)
				psAtomA.clearAdvRequest(hRace)
				psAtomB.clearAdvRequest(hRace)
			}
			// All 30 ungated concurrent rounds are accounted for (strict per-round
			// invariants verified above without scheduler-dependent distribution
			// thresholds; deterministic branch coverage is enforced in (iv) below).
			if origZeroRounds+origOneRounds+origTwoRounds != 30 {
				t.Fatalf("P2-1/P3-8 atomic race: round count mismatch: zero=%d one=%d two=%d origSends=%d followUps=%d",
					origZeroRounds, origOneRounds, origTwoRounds, origTotalBSends, followUpRetries)
			}
			_ = origTotalBSends
			_ = followUpRetries

			// (iv) Controlled deterministic schedules for EVERY 0/1/2-send outcome so
			// coverage of any branch NEVER depends on goroutine scheduling!
			func() {
				// Schedule A (0-send): discard fires BEFORE hedge check -> 0 B sends,
				// replacement INV installs gen1+1 fresh, and follow-up primary C + B hedge sends 1!
				var hCtrl0 tcommon.Hash
				binary.BigEndian.PutUint64(hCtrl0[:8], 1)
				hCtrl0[31] = 0xed
				invCtrl0, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hCtrl0[:]}})
				atomBSends.Store(0)
				h.handleInventory(pAtomA, psAtomA, invCtrl0)
				h.fetchBlockMu.Lock()
				fbCtrl0 := h.inFlightBlock
				h.fetchBlockMu.Unlock()
				if fbCtrl0 == nil || fbCtrl0.hash != hCtrl0 {
					t.Fatal("P3-8 controlled 0-send: primary A did not establish tracker")
				}
				psAtomB.recordAdvBlockOffer(hCtrl0, 1, fbCtrl0.lastAttempt.Add(-time.Second))
				psAtomB.advBlockMu.Lock()
				gen1Ctrl0 := psAtomB.advBlockOffers[hCtrl0].gen
				psAtomB.advBlockMu.Unlock()
				h.discardNextBlockFetch(hCtrl0)
				h.clearAdvFetching(hCtrl0)
				psAtomA.clearAdvRequest(hCtrl0)
				if h.checkHedgedBlockFetch(fbCtrl0.lastAttempt.Add(h.fetchBlockTimeout+time.Millisecond)) || atomBSends.Load() != 0 {
					t.Fatalf("P3-8 controlled 0-send: expected 0 sends after discard, got %d", atomBSends.Load())
				}
				// Re-advertise gen 2 on B while primary C holds fresh tracker -> MUST
				// install gen1Ctrl0+1 fresh without sending yet; C stalls -> B hedges using gen 2!
				h.handleInventory(pAtomC, psAtomC, invCtrl0)
				h.handleInventory(pAtomB, psAtomB, invCtrl0)
				if atomBSends.Load() != 0 {
					t.Fatalf("P3-8 controlled 0-send: B should not send while C holds fresh tracker, got %d", atomBSends.Load())
				}
				psAtomB.advBlockMu.Lock()
				offCtrl0Gen2, hasCtrl0Gen2 := psAtomB.advBlockOffers[hCtrl0]
				psAtomB.advBlockMu.Unlock()
				if !hasCtrl0Gen2 || offCtrl0Gen2.gen != gen1Ctrl0+1 || offCtrl0Gen2.consumed {
					t.Fatalf("P3-8 controlled 0-send: replacement INV did not install fresh gen %d: has=%v offer=%+v",
						gen1Ctrl0+1, hasCtrl0Gen2, offCtrl0Gen2)
				}
				h.fetchBlockMu.Lock()
				fbCtrl0C := h.inFlightBlock
				h.fetchBlockMu.Unlock()
				if fbCtrl0C == nil || fbCtrl0C.peer != pAtomC {
					t.Fatalf("P3-8 controlled 0-send: primary C failed: fb=%+v", fbCtrl0C)
				}
				if !h.checkHedgedBlockFetch(fbCtrl0C.lastAttempt.Add(h.fetchBlockTimeout+time.Millisecond)) || atomBSends.Load() != 1 {
					t.Fatalf("P3-8 controlled 0-send: follow-up B hedge sent %d, want 1", atomBSends.Load())
				}
				psAtomB.advBlockMu.Lock()
				offCtrl0After := psAtomB.advBlockOffers[hCtrl0]
				psAtomB.advBlockMu.Unlock()
				if offCtrl0After.gen != gen1Ctrl0+1 || !offCtrl0After.consumed {
					t.Fatalf("P3-8 controlled 0-send: follow-up B hedge did not consume gen %d: offer=%+v", gen1Ctrl0+1, offCtrl0After)
				}
				h.completeNextBlockFetch(hCtrl0)
				h.clearAdvFetching(hCtrl0)
				psAtomC.clearAdvRequest(hCtrl0)
				psAtomB.clearAdvRequest(hCtrl0)

				// Schedule B (1-send exact settled token): B hedges gen 1 -> exact
				// settledTok == pre+1; post-send INV installs fresh gen 2 with
				// ingressToken == pre+2 > settledTok, no 2nd send while B req live.
				var hCtrl1 tcommon.Hash
				binary.BigEndian.PutUint64(hCtrl1[:8], 1)
				hCtrl1[31] = 0xee
				invCtrl1, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hCtrl1[:]}})
				atomBSends.Store(0)
				h.handleInventory(pAtomA, psAtomA, invCtrl1)
				h.fetchBlockMu.Lock()
				fbCtrl1 := h.inFlightBlock
				h.fetchBlockMu.Unlock()
				if fbCtrl1 == nil || fbCtrl1.hash != hCtrl1 {
					t.Fatal("P3-8 controlled 1-send: primary A did not establish tracker")
				}
				psAtomB.recordAdvBlockOffer(hCtrl1, 1, fbCtrl1.lastAttempt.Add(-time.Second))
				preCtrl1 := psAtomB.advOrderClock.Load()
				if !h.checkHedgedBlockFetch(fbCtrl1.lastAttempt.Add(h.fetchBlockTimeout+time.Millisecond)) || atomBSends.Load() != 1 {
					t.Fatalf("P3-8 controlled 1-send: expected 1 B hedge send, got %d", atomBSends.Load())
				}
				h.handleInventory(pAtomB, psAtomB, invCtrl1)
				if atomBSends.Load() != 1 {
					t.Fatalf("P3-8 controlled 1-send: expected still 1 B send while live, got %d", atomBSends.Load())
				}
				psAtomB.advReqMu.Lock()
				tokCtrl1, hasTokCtrl1 := psAtomB.advBlkSettledToken[hCtrl1]
				psAtomB.advBlockMu.Lock()
				offCtrl1 := psAtomB.advBlockOffers[hCtrl1]
				psAtomB.advBlockMu.Unlock()
				psAtomB.advReqMu.Unlock()
				if !hasTokCtrl1 || tokCtrl1 != preCtrl1+1 || offCtrl1.ingressToken != preCtrl1+2 || !psAtomB.hasFreshAdvBlockOffer(hCtrl1, time.Now(), advReceiveTimeout) {
					t.Fatalf("P3-8 controlled 1-send: exact token mismatch: has=%v tok=%d (want %d) off=%+v (want ingress=%d fresh)",
						hasTokCtrl1, tokCtrl1, preCtrl1+1, offCtrl1, preCtrl1+2)
				}
				h.completeNextBlockFetch(hCtrl1)
				h.clearAdvFetching(hCtrl1)
				psAtomA.clearAdvRequest(hCtrl1)
				psAtomB.clearAdvRequest(hCtrl1)

				// Schedule C (2-send exact boundary): B hedges gen 1 (send 1 ->
				// firstDispatchTok == pre+1), A discards (clearing tracker + B req),
				// THEN B's post-send INV arrives (ingressToken == pre+2 > firstDispatchTok)
				// and immediately dispatches primary send 2 (settledTok == pre+3 > ingressToken),
				// consuming gen 2 with zero remaining fresh offer!
				var hCtrl2 tcommon.Hash
				binary.BigEndian.PutUint64(hCtrl2[:8], 1)
				hCtrl2[31] = 0xef
				invCtrl2, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{hCtrl2[:]}})
				atomBSends.Store(0)
				h.handleInventory(pAtomA, psAtomA, invCtrl2)
				h.fetchBlockMu.Lock()
				fbCtrl2 := h.inFlightBlock
				h.fetchBlockMu.Unlock()
				if fbCtrl2 == nil || fbCtrl2.hash != hCtrl2 {
					t.Fatal("P3-8 controlled 2-send: primary A did not establish tracker")
				}
				psAtomB.recordAdvBlockOffer(hCtrl2, 1, fbCtrl2.lastAttempt.Add(-time.Second))
				preCtrl2 := psAtomB.advOrderClock.Load()
				if !h.checkHedgedBlockFetch(fbCtrl2.lastAttempt.Add(h.fetchBlockTimeout+time.Millisecond)) || atomBSends.Load() != 1 {
					t.Fatalf("P3-8 controlled 2-send: expected 1st B send, got %d", atomBSends.Load())
				}
				// Directly observe send 1's settled token BEFORE discard!
				psAtomB.advReqMu.Lock()
				tokCtrl2First, hasTokCtrl2First := psAtomB.advBlkSettledToken[hCtrl2]
				psAtomB.advReqMu.Unlock()
				if !hasTokCtrl2First || tokCtrl2First != preCtrl2+1 {
					t.Fatalf("P3-8 controlled 2-send: send 1 settled token mismatch before discard: has=%v got=%d want=%d",
						hasTokCtrl2First, tokCtrl2First, preCtrl2+1)
				}
				h.discardNextBlockFetch(hCtrl2)
				h.clearAdvFetching(hCtrl2)
				psAtomA.clearAdvRequest(hCtrl2)
				// Post-send INV on B arrives after discard -> immediately claims primary & sends #2!
				h.handleInventory(pAtomB, psAtomB, invCtrl2)
				if atomBSends.Load() != 2 {
					t.Fatalf("P3-8 controlled 2-send: expected 2 B sends across 2 generations, got %d", atomBSends.Load())
				}
				psAtomB.advReqMu.Lock()
				tokCtrl2, hasTokCtrl2 := psAtomB.advBlkSettledToken[hCtrl2]
				psAtomB.advBlockMu.Lock()
				offCtrl2 := psAtomB.advBlockOffers[hCtrl2]
				psAtomB.advBlockMu.Unlock()
				psAtomB.advReqMu.Unlock()
				wantIngress2 := preCtrl2 + 2
				wantSecondTok := preCtrl2 + 3
				if !hasTokCtrl2 || offCtrl2.ingressToken != wantIngress2 || tokCtrl2 != wantSecondTok || offCtrl2.ingressToken <= tokCtrl2First || offCtrl2.ingressToken >= tokCtrl2 {
					t.Fatalf("P3-8 controlled 2-send: exact 2-send token ordering mismatch: has=%v first=%d ingress=%d (want %d) second=%d (want %d)",
						hasTokCtrl2, tokCtrl2First, offCtrl2.ingressToken, wantIngress2, tokCtrl2, wantSecondTok)
				}
				if psAtomB.hasFreshAdvBlockOffer(hCtrl2, time.Now(), advReceiveTimeout) {
					t.Fatalf("P3-8 controlled 2-send: gen 2 offer still fresh after 2 sends: %+v", offCtrl2)
				}
				h.completeNextBlockFetch(hCtrl2)
				h.clearAdvFetching(hCtrl2)
				psAtomB.clearAdvRequest(hCtrl2)
			}()
		}

		// P3-1 & P3-2 R3-07: Repeated full-capacity live refusals stay strictly O(1),
		// stale interior order entries survive and are safely skipped under disorder,
		// and a single out-of-order timestamp recovers the O(1) FIFO fast path on sweep
		// with amortized O(1) order compaction (no O(N^2) sweeps or copies).
		{
			pO1, closeO1 := testPeer(t, "advreq-o1-cap:18888")
			defer closeO1()
			psO1 := &peerState{peer: pO1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			t0 := time.Unix(1_700_000_000, 0)

			// (a) Monotonic full-live TRX table (12,000 live entries) + 1,000 refusals -> 0 sweeps!
			var firstTrx tcommon.Hash
			firstTrx[31] = 0xc1
			if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_TRX, firstTrx, t0); !ok {
				t.Fatal("O(1) prune: failed to insert first TRX")
			}
			for i := 1; i < advRequestedMaxSize; i++ {
				var fh tcommon.Hash
				binary.BigEndian.PutUint64(fh[:8], uint64(i))
				fh[31] = 0xc2
				if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_TRX, fh, t0.Add(time.Millisecond)); !ok {
					t.Fatalf("O(1) prune: TRX fill %d failed", i)
				}
			}
			for i := 0; i < 1000; i++ {
				var extra tcommon.Hash
				binary.BigEndian.PutUint64(extra[:8], uint64(100_000+i))
				extra[31] = 0xc3
				if seq, ok := psO1.recordAdvRequestForType(corepb.Inventory_TRX, extra, t0.Add(time.Second)); ok || seq != 0 {
					t.Fatalf("O(1) prune: unexpected acceptance at full live TRX capacity on #%d", i)
				}
			}
			psO1.advReqMu.Lock()
			trxSweeps := psO1.advReqMeta.sweeps
			trxCount := len(psO1.advRequested)
			_, hasFirstTrx := psO1.advRequested[firstTrx]
			psO1.advReqMu.Unlock()
			if trxSweeps != 0 || trxCount != advRequestedMaxSize || !hasFirstTrx {
				t.Fatalf("R3-07 P3: monotonic full-live TRX refusals scanned map: sweeps=%d count=%d hasFirst=%v",
					trxSweeps, trxCount, hasFirstTrx)
			}

			// (b) P3-2: Combined out-of-order + REAL interior stale-sequence test on BLOCK table:
			// Place live anchor BEFORE hStale v1 so clearing v1 retains the stale interior order
			// entry, re-insert hStale v2 (newer), fill to capacity, insert out-of-order hOld at t0.
			var hAnchor tcommon.Hash
			hAnchor[31] = 0xd0
			if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hAnchor, t0.Add(9*time.Second)); !ok {
				t.Fatal("P3-2: failed to insert live BLOCK anchor")
			}
			var hStale tcommon.Hash
			hStale[31] = 0xd1
			staleSeq1, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hStale, t0.Add(10*time.Second))
			if !ok {
				t.Fatal("P3-2: failed to insert hStale v1")
			}
			psO1.clearAdvRequestIfSeq(corepb.Inventory_BLOCK, hStale, staleSeq1)
			staleSeq2, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hStale, t0.Add(12*time.Second))
			if !ok || staleSeq2 == staleSeq1 {
				t.Fatalf("P3-2: failed to re-insert hStale v2: ok=%v seq=%d", ok, staleSeq2)
			}
			// Explicitly assert the stale interior v1 order entry ACTUALLY remains behind hAnchor!
			psO1.advReqMu.Lock()
			foundStaleV1 := false
			for _, oe := range psO1.advReqBlkOrder[psO1.advReqBlkHead:] {
				if oe.hash == hStale && oe.seq == staleSeq1 {
					foundStaleV1 = true
					break
				}
			}
			psO1.advReqMu.Unlock()
			if !foundStaleV1 {
				t.Fatal("P3-2: expected stale interior hStale v1 order entry to remain behind live anchor")
			}
			for i := 2; i < advRequestedBlockMaxSize-1; i++ {
				var fh tcommon.Hash
				binary.BigEndian.PutUint64(fh[:8], uint64(i))
				fh[31] = 0xd2
				if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, fh, t0.Add(12*time.Second)); !ok {
					t.Fatalf("P3-2: BLOCK fill %d failed", i)
				}
			}
			var hOldOutOfOrder tcommon.Hash
			hOldOutOfOrder[31] = 0xd3
			if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hOldOutOfOrder, t0); !ok {
				t.Fatal("P3-2: failed to insert out-of-order hOld")
			}
			// At t0+14s (hOld still live): 500 refusals MUST do 0 sweeps!
			for i := 0; i < 500; i++ {
				var extra tcommon.Hash
				binary.BigEndian.PutUint64(extra[:8], uint64(200_000+i))
				extra[31] = 0xd4
				if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, extra, t0.Add(14*time.Second)); ok {
					t.Fatalf("P3-2: unexpected acceptance before expiry at #%d", i)
				}
			}
			psO1.advReqMu.Lock()
			blkSweepsBefore := psO1.advReqBlkMeta.sweeps
			blkOutOfOrder := psO1.advReqBlkMeta.outOfOrder
			psO1.advReqMu.Unlock()
			if blkSweepsBefore != 0 || !blkOutOfOrder {
				t.Fatalf("P3-2: expected 0 sweeps before expiry under outOfOrder=true: sweeps=%d outOfOrder=%v",
					blkSweepsBefore, blkOutOfOrder)
			}
			// At t0+15s (hOld expired, anchor at t0+9s still live!): 1 sweep evicts hOld,
			// compacts stale interior v1, restores outOfOrder=false (exact min=t0+9s), and
			// accepts hNew; next 500 refusals do 0 sweeps!
			var hNewAccepted tcommon.Hash
			hNewAccepted[31] = 0xd5
			if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hNewAccepted, t0.Add(15*time.Second)); !ok {
				t.Fatal("P3-2: out-of-order expired entry hOld was NOT evicted at t0+15s")
			}
			for i := 0; i < 500; i++ {
				var extra tcommon.Hash
				binary.BigEndian.PutUint64(extra[:8], uint64(300_000+i))
				extra[31] = 0xd6
				if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, extra, t0.Add(15*time.Second)); ok {
					t.Fatalf("P3-2: unexpected acceptance after refresh at #%d", i)
				}
			}
			// Advance to t0+25s (past hAnchor at t0+9s and stale v1 at t0+10s, while hStale v2 at
			// t0+12s is STILL live: 13s < 15s!): FIFO prunes hAnchor in O(1) without extra sweep,
			// accepts hAfterAnchor, preserves hStale v2 with exact seq & minSentAt==t0+12s!
			var hAfterAnchor tcommon.Hash
			hAfterAnchor[31] = 0xd7
			if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hAfterAnchor, t0.Add(25*time.Second)); !ok {
				t.Fatal("P3-2: expired hAnchor was not evicted at t0+25s")
			}
			// One more refusal at t0+25s refreshes minSentAt from FIFO head (t0+12s) in O(1).
			var hRefuse25 tcommon.Hash
			hRefuse25[31] = 0xd8
			if _, ok := psO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hRefuse25, t0.Add(25*time.Second)); ok {
				t.Fatal("P3-2: unexpected acceptance at full capacity at t0+25s")
			}
			psO1.advReqMu.Lock()
			blkSweepsAfter := psO1.advReqBlkMeta.sweeps
			blkOutOfOrderAfter := psO1.advReqBlkMeta.outOfOrder
			blkMinAfter := psO1.advReqBlkMeta.minSentAt
			_, oldStillThere := psO1.advRequestedBlk[hOldOutOfOrder]
			_, anchorStillThere := psO1.advRequestedBlk[hAnchor]
			staleEntry, hasStaleLive := psO1.advRequestedBlk[hStale]
			_, hasNewAcc := psO1.advRequestedBlk[hNewAccepted]
			_, hasAfterAnchor := psO1.advRequestedBlk[hAfterAnchor]
			psO1.advReqMu.Unlock()
			if blkSweepsAfter != 1 || blkOutOfOrderAfter || !blkMinAfter.Equal(t0.Add(12*time.Second)) ||
				oldStillThere || anchorStillThere || !hasStaleLive || staleEntry.seq != staleSeq2 || !hasNewAcc || !hasAfterAnchor {
				t.Fatalf("P3-2: post-expiry state invalid: sweeps=%d outOfOrder=%v min=%v old=%v anchor=%v hasStale=%v seq=%d/%d new=%v afterAnchor=%v",
					blkSweepsAfter, blkOutOfOrderAfter, blkMinAfter, oldStillThere, anchorStillThere, hasStaleLive, staleEntry.seq, staleSeq2, hasNewAcc, hasAfterAnchor)
			}

			// (c) P3-1: Post-disorder mixed head-clear / refill regression at full capacity N=2,000.
			// After one transient out-of-order entry expires, clearing and refilling each successive
			// head and attempting a refusal at the removed head's expiry MUST stay O(1) amortized:
			// 1 total sweep (not 1,999!), 1 recovery order traversal, and O(1) order copies (not 1,999!).
			pMixO1, closeMixO1 := testPeer(t, "advreq-post-disorder:18888")
			defer closeMixO1()
			psMixO1 := &peerState{peer: pMixO1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			tBase := time.Unix(1_700_100_000, 0)
			origHeads := make([]tcommon.Hash, advRequestedBlockMaxSize-1)
			for i := 0; i < advRequestedBlockMaxSize-1; i++ {
				var fh tcommon.Hash
				binary.BigEndian.PutUint64(fh[:8], uint64(i+1))
				fh[31] = 0xe5
				origHeads[i] = fh
				if _, ok := psMixO1.recordAdvRequestForType(corepb.Inventory_BLOCK, fh, tBase.Add(time.Duration(i)*time.Millisecond)); !ok {
					t.Fatalf("P3-1: fill %d failed", i)
				}
			}
			var hInvert tcommon.Hash
			hInvert[31] = 0xe6
			if _, ok := psMixO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hInvert, tBase.Add(-time.Second)); !ok {
				t.Fatal("P3-1: insert hInvert failed")
			}
			// Expire hInvert at tBase+14s -> single due sweep evicts hInvert & clears outOfOrder!
			var hReplaceInvert tcommon.Hash
			hReplaceInvert[31] = 0xe7
			if _, ok := psMixO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hReplaceInvert, tBase.Add(14*time.Second)); !ok {
				t.Fatal("P3-1: hInvert was not evicted at tBase+14s")
			}
			psMixO1.advReqMu.Lock()
			outOfOrderAfterRecover := psMixO1.advReqBlkMeta.outOfOrder
			sweepsAfterRecover := psMixO1.advReqBlkMeta.sweeps
			psMixO1.advReqMu.Unlock()
			if outOfOrderAfterRecover || sweepsAfterRecover != 1 {
				t.Fatalf("P3-1: due sweep did not restore ordered fast path: outOfOrder=%v sweeps=%d",
					outOfOrderAfterRecover, sweepsAfterRecover)
			}
			// Repeat N-1=1,999 mixed head-clear + refill + refusal cycles at each removed head's expiry!
			for i, headHash := range origHeads {
				psMixO1.clearAdvRequest(headHash)
				var refill tcommon.Hash
				binary.BigEndian.PutUint64(refill[:8], uint64(50_000+i))
				refill[31] = 0xe8
				headExpiry := tBase.Add(advReceiveTimeout + time.Duration(i)*time.Millisecond)
				if _, ok := psMixO1.recordAdvRequestForType(corepb.Inventory_BLOCK, refill, headExpiry); !ok {
					t.Fatalf("P3-1: refill %d failed", i)
				}
				var refuse tcommon.Hash
				binary.BigEndian.PutUint64(refuse[:8], uint64(90_000+i))
				refuse[31] = 0xe9
				if _, ok := psMixO1.recordAdvRequestForType(corepb.Inventory_BLOCK, refuse, headExpiry); ok {
					t.Fatalf("P3-1: unexpected acceptance at full live capacity on cycle %d", i)
				}
			}
			psMixO1.advReqMu.Lock()
			finalSweeps := psMixO1.advReqBlkMeta.sweeps
			finalTraversals := psMixO1.advReqBlkMeta.orderTraversals
			finalCopies := psMixO1.advReqBlkMeta.orderCopies
			finalOutOfOrder := psMixO1.advReqBlkMeta.outOfOrder
			finalLen := len(psMixO1.advRequestedBlk)
			psMixO1.advReqMu.Unlock()
			if finalSweeps != 1 || finalTraversals != 1 || finalCopies > 4 || finalOutOfOrder || finalLen != advRequestedBlockMaxSize {
				t.Fatalf("P3-1: post-disorder head-clear/refill degraded to linear scans/copies: sweeps=%d traversals=%d copies=%d outOfOrder=%v len=%d",
					finalSweeps, finalTraversals, finalCopies, finalOutOfOrder, finalLen)
			}

			// (d) P3-2: Surviving adjacent tail inversion (offsets 0, 1, ..., 1997, 1999, 1998)
			// across 1,998 head-clear + refill + full-capacity refusal cycles MUST sort once
			// on the single due recovery sweep (sweeps==1, orderTraversals==1, outOfOrder==false)
			// instead of repeating 1,998 full-map sweeps!
			pTailO1, closeTailO1 := testPeer(t, "advreq-tail-invert:18888")
			defer closeTailO1()
			psTailO1 := &peerState{peer: pTailO1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			tTail := time.Unix(1_700_200_000, 0)
			const orderedPrefix = advRequestedBlockMaxSize - 2 // 1998 entries: 0..1997
			tailHeads := make([]tcommon.Hash, orderedPrefix)
			for i := 0; i < orderedPrefix; i++ {
				var fh tcommon.Hash
				binary.BigEndian.PutUint64(fh[:8], uint64(i+1))
				fh[31] = 0xf1
				tailHeads[i] = fh
				if _, ok := psTailO1.recordAdvRequestForType(corepb.Inventory_BLOCK, fh, tTail.Add(time.Duration(i)*time.Millisecond)); !ok {
					t.Fatalf("P3-2 tail-invert: fill %d failed", i)
				}
			}
			var hTail1999, hTail1998 tcommon.Hash
			hTail1999[31] = 0xf2
			hTail1998[31] = 0xf3
			if _, ok := psTailO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hTail1999, tTail.Add(time.Duration(orderedPrefix+1)*time.Millisecond)); !ok {
				t.Fatal("P3-2 tail-invert: insert 1999 failed")
			}
			if _, ok := psTailO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hTail1998, tTail.Add(time.Duration(orderedPrefix)*time.Millisecond)); !ok {
				t.Fatal("P3-2 tail-invert: insert 1998 failed")
			}
			for i, headHash := range tailHeads {
				psTailO1.clearAdvRequest(headHash)
				var refill tcommon.Hash
				binary.BigEndian.PutUint64(refill[:8], uint64(60_000+i))
				refill[31] = 0xf4
				headExpiry := tTail.Add(advReceiveTimeout + time.Duration(i)*time.Millisecond)
				if _, ok := psTailO1.recordAdvRequestForType(corepb.Inventory_BLOCK, refill, headExpiry); !ok {
					t.Fatalf("P3-2 tail-invert: refill %d failed", i)
				}
				var refuse tcommon.Hash
				binary.BigEndian.PutUint64(refuse[:8], uint64(95_000+i))
				refuse[31] = 0xf5
				if _, ok := psTailO1.recordAdvRequestForType(corepb.Inventory_BLOCK, refuse, headExpiry); ok {
					t.Fatalf("P3-2 tail-invert: unexpected acceptance on cycle %d", i)
				}
			}
			psTailO1.advReqMu.Lock()
			tailSweeps := psTailO1.advReqBlkMeta.sweeps
			tailTraversals := psTailO1.advReqBlkMeta.orderTraversals
			tailCopies := psTailO1.advReqBlkMeta.orderCopies
			tailOutOfOrder := psTailO1.advReqBlkMeta.outOfOrder
			tailLen := len(psTailO1.advRequestedBlk)
			_, has1998 := psTailO1.advRequestedBlk[hTail1998]
			_, has1999 := psTailO1.advRequestedBlk[hTail1999]
			var recoveredHead0, recoveredHead1 tcommon.Hash
			if psTailO1.advReqBlkHead+1 < len(psTailO1.advReqBlkOrder) {
				recoveredHead0 = psTailO1.advReqBlkOrder[psTailO1.advReqBlkHead].hash
				recoveredHead1 = psTailO1.advReqBlkOrder[psTailO1.advReqBlkHead+1].hash
			}
			psTailO1.advReqMu.Unlock()
			if tailSweeps != 1 || tailTraversals != 1 || tailCopies > 4 || tailOutOfOrder || tailLen != advRequestedBlockMaxSize || !has1998 || !has1999 || recoveredHead0 != hTail1998 || recoveredHead1 != hTail1999 {
				t.Fatalf("P3-2 tail-invert: surviving tail inversion caused repeated scans or unsorted head: sweeps=%d traversals=%d copies=%d outOfOrder=%v len=%d has1998=%v has1999=%v head0==1998:%v head1==1999:%v",
					tailSweeps, tailTraversals, tailCopies, tailOutOfOrder, tailLen, has1998, has1999, recoveredHead0 == hTail1998, recoveredHead1 == hTail1999)
			}
			// Now expire hTail1998 (at +1998ms) while hTail1999 (at +1999ms) remains live:
			// FIFO MUST evict sorted hTail1998 in O(1) with sweeps still == 1 and traversals == 1!
			var hAfter1998 tcommon.Hash
			hAfter1998[31] = 0xf6
			expire1998At := tTail.Add(advReceiveTimeout + time.Duration(orderedPrefix)*time.Millisecond)
			if _, ok := psTailO1.recordAdvRequestForType(corepb.Inventory_BLOCK, hAfter1998, expire1998At); !ok {
				t.Fatal("P3-2 tail-invert: expired sorted head hTail1998 was not evicted in O(1) FIFO")
			}
			psTailO1.advReqMu.Lock()
			postSweeps := psTailO1.advReqBlkMeta.sweeps
			postTraversals := psTailO1.advReqBlkMeta.orderTraversals
			_, has1998Post := psTailO1.advRequestedBlk[hTail1998]
			_, has1999Post := psTailO1.advRequestedBlk[hTail1999]
			_, hasAfter1998 := psTailO1.advRequestedBlk[hAfter1998]
			psTailO1.advReqMu.Unlock()
			if postSweeps != 1 || postTraversals != 1 || has1998Post || !has1999Post || !hasAfter1998 {
				t.Fatalf("P3-2 tail-invert: expiring hTail1998 did not stay O(1) FIFO: sweeps=%d traversals=%d has1998=%v has1999=%v hasNew=%v",
					postSweeps, postTraversals, has1998Post, has1999Post, hasAfter1998)
			}
		}

		// P3 hedge capacity refusal: when bestPS is at full live advRequestedBlockMaxSize,
		// checkHedgedBlockFetch MUST refuse before marshalling/sending without evicting any
		// live accepted request on bestPS and restore bestPS's offer!
		var hCapHedge tcommon.Hash
		binary.BigEndian.PutUint64(hCapHedge[:8], 1)
		hCapHedge[31] = 0xa1
		pHedgeCap, closeHedgeCap := testPeer(t, "hedge-cap-refuse:18888")
		defer closeHedgeCap()
		psHedgeCap := &peerState{peer: pHedgeCap, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		capHedgeNow := time.Now()
		var oldestBlk tcommon.Hash
		oldestBlk[31] = 0xa2
		if _, ok := psHedgeCap.recordAdvRequestForType(corepb.Inventory_BLOCK, oldestBlk, capHedgeNow.Add(-5*time.Second)); !ok {
			t.Fatal("hedge capacity test: failed to seed oldest live block request")
		}
		for i := 0; i < advRequestedBlockMaxSize-1; i++ {
			var fh tcommon.Hash
			binary.BigEndian.PutUint64(fh[:8], uint64(i+500))
			fh[31] = 0xa3
			if _, ok := psHedgeCap.recordAdvRequestForType(corepb.Inventory_BLOCK, fh, capHedgeNow.Add(-time.Second)); !ok {
				t.Fatalf("hedge capacity test: fill %d failed", i)
			}
		}
		psHedgeCap.recordAdvBlockOffer(hCapHedge, 1, capHedgeNow)
		psHedgeCap.advBlockMu.Lock()
		capOfferBefore := psHedgeCap.advBlockOffers[hCapHedge]
		psHedgeCap.advBlockMu.Unlock()
		h.mu.Lock()
		h.peers[pHedgeCap.ID()] = psHedgeCap
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			delete(h.peers, pHedgeCap.ID())
			h.mu.Unlock()
		}()
		var capHedgeSends atomic.Int32
		capHedgeSendHook := func(p *p2p.Peer, code byte, _ []byte) bool {
			if p == pHedgeCap && code == p2p.MsgFetchInvData {
				capHedgeSends.Add(1)
			}
			return true
		}
		testPeerTrySendHook.Store(&capHedgeSendHook)
		h.fetchBlockMu.Lock()
		h.inFlightBlock = &inFlightNextBlock{
			hash:             hCapHedge,
			num:              1,
			peer:             peerCancelA,
			startedAt:        capHedgeNow.Add(-time.Second),
			lastAttempt:      capHedgeNow.Add(-time.Second),
			attempts:         1,
			triedPeers:       map[string]struct{}{peerCancelA.ID(): {}},
			provisionalPeers: map[*p2p.Peer]struct{}{},
			acceptedPeers:    map[*p2p.Peer]struct{}{peerCancelA: {}},
		}
		h.fetchBlockMu.Unlock()
		_ = h.checkHedgedBlockFetch(capHedgeNow)
		h.completeNextBlockFetch(hCapHedge)
		if capHedgeSends.Load() != 0 {
			t.Fatalf("R3-07 P3: hedge sent %d frames to peer at full live block-request capacity, want 0", capHedgeSends.Load())
		}
		if !psHedgeCap.hasAdvRequestForType(corepb.Inventory_BLOCK, oldestBlk) {
			t.Fatal("R3-07 P3: hedge at full capacity evicted oldest live accepted block request")
		}
		psHedgeCap.advBlockMu.Lock()
		capOfferAfter := psHedgeCap.advBlockOffers[hCapHedge]
		psHedgeCap.advBlockMu.Unlock()
		if capOfferAfter.gen != capOfferBefore.gen || capOfferAfter.consumed || capOfferAfter.deferredByReqSeq != 0 {
			t.Fatalf("R3-07 P2-3: hedge refused at full capacity mutated peer offer: before=%+v after=%+v", capOfferBefore, capOfferAfter)
		}
		if !psHedgeCap.hasFreshAdvBlockOffer(hCapHedge, capHedgeNow, advReceiveTimeout) {
			t.Fatal("R3-07 P3: hedge refused at full capacity did not preserve peer offer")
		}
		// P3-6: Distinguish untouched offer from consume-then-restore on capacity
		// refusal: even an expired offer entry MUST remain untouched in advBlockOffers
		// when claimAdvBlockOfferAndRecordRequest rejects at full live capacity!
		var hCapExpired tcommon.Hash
		binary.BigEndian.PutUint64(hCapExpired[:8], 1)
		hCapExpired[31] = 0xa9
		psHedgeCap.recordAdvBlockOffer(hCapExpired, 1, capHedgeNow.Add(-advReceiveTimeout-time.Second))
		if _, _, _, claimedExp := psHedgeCap.claimAdvBlockOfferAndRecordRequest(hCapExpired, capHedgeNow); claimedExp {
			t.Fatal("R3-07 P3-6: at-capacity claim unexpectedly succeeded on expired offer")
		}
		psHedgeCap.advBlockMu.Lock()
		expEntry, hasExpEntry := psHedgeCap.advBlockOffers[hCapExpired]
		psHedgeCap.advBlockMu.Unlock()
		if !hasExpEntry || expEntry.consumed {
			t.Fatalf("R3-07 P3-6: at-capacity refusal touched advBlockOffers instead of returning before offer lookup: exists=%v entry=%+v",
				hasExpEntry, expEntry)
		}
	}
	testPeerTrySendHook.Store(&dropAll)

	// 2a) Default TronHandler wiring records advSpread before queueing (preventing
	// instant FETCH_INV_DATA races) and rolls it back when TrySend rejects the frame.
	bs.SetPeersFunc(func() []*p2p.Peer { return []*p2p.Peer{peer} })
	blk1 := stubBlock(1, bc.CurrentBlock().Hash())
	var sawSpreadDuringSend atomic.Bool
	hookCheck := func(p *p2p.Peer, code byte, payload []byte) bool {
		if code == p2p.MsgInventory && ps.hasAdvSpread(corepb.Inventory_BLOCK, blk1.Hash()) {
			sawSpreadDuringSend.Store(true)
		}
		return false
	}
	testPeerTrySendHook.Store(&hookCheck)
	bs.BroadcastBlock(blk1)
	bs.wg.Wait()
	bs.flush()
	if !sawSpreadDuringSend.Load() {
		t.Fatal("default handler wiring did not record advSpread before TrySend")
	}
	if ps.hasAdvSpread(corepb.Inventory_BLOCK, blk1.Hash()) {
		t.Fatal("dropped INV left peer advSpread polluted after rollback")
	}

	// 2b) Standalone custom onSpread without rollback is skipped when TrySend drops.
	testPeerTrySendHook.Store(&dropAll)
	var spreadCalls atomic.Int32
	bs.SetOnSpreadFunc(func(p *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
		spreadCalls.Add(1)
		h.RecordAdvSpread(p, invType, hashes)
	})
	blk2 := stubBlock(2, blk1.Hash())
	bs.BroadcastBlock(blk2)
	bs.wg.Wait()
	bs.flush()
	if spreadCalls.Load() != 0 {
		t.Fatalf("dropped INV invoked onSpread %d times, want 0", spreadCalls.Load())
	}
	if ps.hasAdvSpread(corepb.Inventory_BLOCK, blk2.Hash()) {
		t.Fatal("dropped INV polluted peer advSpread")
	}
}

// NET-15: Advertised FETCH_INV_DATA(BLOCK) enforces max 100 cap, rejects
// duplicate hashes, and expires advSpreadBlock after TTL.
func TestNET15_AdvBlockFetchCapDuplicatesAndSpreadTTL(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	t.Cleanup(func() { h.Stop() })

	newPeer := func(id string) (*p2p.Peer, *peerState) {
		c1, c2 := stdnet.Pipe()
		t.Cleanup(func() { c1.Close(); c2.Close() })
		p := p2p.NewPeer(c1, id, false, h)
		ps := &peerState{peer: p, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[id] = ps
		h.mu.Unlock()
		return p, ps
	}

	// 1) >100 hashes on isAdv FETCH_INV_DATA(BLOCK) rejected with BAD_PROTOCOL.
	p1, ps1 := newPeer("198.51.100.21:18888")
	hashes := make([]tcommon.Hash, maxSyncBlockFetchPerPeer+1)
	ids := make([][]byte, maxSyncBlockFetchPerPeer+1)
	for i := range hashes {
		binary.BigEndian.PutUint64(hashes[i][:8], uint64(i+1))
		hashes[i][31] = byte(i)
		ids[i] = hashes[i][:]
	}
	ps1.recordAdvSpread(corepb.Inventory_BLOCK, hashes)
	overPayload, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: ids})
	if h.handleFetchInvData(p1, ps1, overPayload) {
		t.Fatal("expected >100 isAdv block fetch to be rejected with BAD_PROTOCOL")
	}
	if !ps1.closing.Load() {
		t.Fatal("expected peer sending >100 isAdv block fetch to be disconnected")
	}

	// 2) Duplicate hash inside isAdv FETCH_INV_DATA(BLOCK) rejected with BAD_PROTOCOL.
	p2, ps2 := newPeer("198.51.100.22:18888")
	h0 := hashes[0]
	ps2.recordAdvSpread(corepb.Inventory_BLOCK, []tcommon.Hash{h0})
	dupPayload, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{h0[:], h0[:]}})
	if h.handleFetchInvData(p2, ps2, dupPayload) {
		t.Fatal("expected duplicate hashes in isAdv FETCH_INV_DATA(BLOCK) to be rejected")
	}
	if !ps2.closing.Load() {
		t.Fatal("expected peer sending duplicate hashes to be disconnected")
	}

	// 3) Expired advSpreadBlock hash (>1h) does NOT qualify as isAdv.
	p3, ps3 := newPeer("198.51.100.23:18888")
	ps3.recordAdvSpreadAt(corepb.Inventory_BLOCK, []tcommon.Hash{h0}, time.Now().Add(-advSpreadBlockTTL-time.Minute))
	if ps3.hasAdvSpread(corepb.Inventory_BLOCK, h0) {
		t.Fatal("expected expired advSpreadBlock hash to return false")
	}
	expPayload, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{h0[:]}})
	if h.handleFetchInvData(p3, ps3, expPayload) {
		t.Fatal("expected expired advSpreadBlock fetch with needSyncFromUs=false to be rejected")
	}
}

// NET-16: Nil genesis or nil head in buildHello / handleHello fails gracefully without panic.
func TestNET16_NilGenesisOrHeadDoesNotPanic(t *testing.T) {
	// 1) Handler with nil chain: buildHello returns nil and handleHello disconnects cleanly.
	hNil := &TronHandler{
		peers: make(map[string]*peerState),
		quit:  make(chan struct{}),
	}
	if got := hNil.buildHello(); got != nil {
		t.Fatalf("buildHello with nil chain = %v, want nil", got)
	}
	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	p := p2p.NewPeer(c1, "198.51.100.24:18888", false, hNil)
	hNil.OnPeerConnected(p)
	if !p.IsClosed() {
		t.Fatal("expected OnPeerConnected to close peer cleanly when buildHello returns nil")
	}

	// 2) Simulated DB read failure for genesis block (block 0 deleted from backing store).
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
	core.SetupGenesisBlock(diskdb, genesis)
	bc, err := core.NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bc.Close() })

	h := NewTronHandler(bc, txpool.New(), nil)
	h.testDisableGenesisCache = true
	if err := rawdb.DeleteBlockBody(diskdb, 0); err != nil {
		t.Fatal(err)
	}

	if got := h.buildHello(); got != nil {
		t.Fatalf("buildHello with missing genesis block = %v, want nil", got)
	}
	c3, c4 := stdnet.Pipe()
	defer c3.Close()
	defer c4.Close()
	p2 := p2p.NewPeer(c3, "198.51.100.25:18888", false, h)
	ps2 := &peerState{peer: p2, connState: peerStateInit}
	h.mu.Lock()
	h.peers[p2.ID()] = ps2
	h.mu.Unlock()

	helloBytes, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: make([]byte, 32), Number: 0},
	})
	h.handleHello(p2, helloBytes) // must not panic
	if !ps2.closing.Load() {
		t.Fatal("expected handleHello with unavailable genesis to disconnect peer cleanly")
	}

	// 3) Valid cached genesis with unavailable (nil) head block fails gracefully without panic.
	hNilHead := &TronHandler{
		chain:      &core.BlockChain{}, // CurrentBlock() returns nil
		peers:      make(map[string]*peerState),
		quit:       make(chan struct{}),
		genesisID:  types.BlockID{Hash: tcommon.Hash{0x01}, Num: 0},
		hasGenesis: true,
	}
	if got := hNilHead.buildHello(); got != nil {
		t.Fatalf("buildHello with valid genesis and nil head = %v, want nil", got)
	}
	c5, c6 := stdnet.Pipe()
	defer c5.Close()
	defer c6.Close()
	p3 := p2p.NewPeer(c5, "198.51.100.26:18888", false, hNilHead)
	ps3 := &peerState{peer: p3, connState: peerStateInit}
	hNilHead.mu.Lock()
	hNilHead.peers[p3.ID()] = ps3
	hNilHead.mu.Unlock()
	matchingGenesisHello, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: hNilHead.genesisID.Hash[:], Number: 0},
	})
	hNilHead.handleHello(p3, matchingGenesisHello) // must not panic when head is nil
	if !ps3.closing.Load() {
		t.Fatal("expected handleHello with valid genesis and nil head to disconnect peer cleanly")
	}
}

// NET-45: cleanTxForRelay preserves tx.Hash() and exact wire bytes (minus Ret,
// preserving PqAuthSig and protobuf unknown fields) and is race-free under
// concurrent proto.Marshal on the original tx.Proto().
func TestNET45_CleanTxForRelayRaceFreeAndHashPreserving(t *testing.T) {
	origPB := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: 1234567,
			Contract: []*corepb.Transaction_Contract{
				{Type: corepb.Transaction_Contract_TransferContract},
			},
		},
		Signature: [][]byte{bytes.Repeat([]byte{0x11}, 65)},
		PqAuthSig: []*corepb.PQAuthSig{
			{
				Scheme:    corepb.PQScheme(1),
				PublicKey: bytes.Repeat([]byte{0x22}, 32),
				Signature: bytes.Repeat([]byte{0x33}, 64),
			},
		},
		Ret: []*corepb.Transaction_Result{
			{Ret: corepb.Transaction_Result_SUCESS},
		},
	}
	// Attach protobuf unknown field bytes (field 99, wire type Bytes) to verify
	// cleanTxForRelay preserves unknown fields identically to proto.Clone minus Ret.
	unk := protowire.AppendTag(nil, 99, protowire.BytesType)
	unk = protowire.AppendBytes(unk, []byte("future-ext-field"))
	origPB.ProtoReflect().SetUnknown(unk)

	wantClone := proto.Clone(origPB).(*corepb.Transaction)
	wantClone.Ret = nil
	wantWire, err := proto.Marshal(wantClone)
	if err != nil {
		t.Fatalf("marshal reference clone: %v", err)
	}

	tx := types.NewTransactionFromPB(origPB)

	origHash := tx.Hash()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 200 {
			_, _ = proto.Marshal(tx.Proto())
		}
	}()
	go func() {
		defer wg.Done()
		for range 200 {
			cleaned := cleanTxForRelay(tx)
			if cleaned.Hash() != origHash {
				t.Errorf("hash mismatch: got %s want %s", cleaned.Hash(), origHash)
				return
			}
			if len(cleaned.Proto().Ret) != 0 {
				t.Errorf("cleaned tx retained Ret")
				return
			}
			gotWire, err := proto.Marshal(cleaned.Proto())
			if err != nil {
				t.Errorf("marshal cleaned tx: %v", err)
				return
			}
			if !bytes.Equal(gotWire, wantWire) {
				t.Errorf("cleaned wire bytes diverged from proto.Clone minus Ret: got %x want %x", gotWire, wantWire)
				return
			}
		}
	}()
	wg.Wait()
	if len(tx.Proto().Ret) != 1 {
		t.Fatalf("cleanTxForRelay mutated original tx.Ret")
	}
}

// NET-46: Re-cached hash after expiry in GetCachedBlock is not prematurely
// evicted when stale blockCacheOrd slot pops.
func TestNET46_GetCachedBlockExpiryDoesNotPrematurelyEvictRecached(t *testing.T) {
	bs := NewBroadcastService(nil)
	cur := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	bs.nowFunc = func() time.Time { return cur }

	blkH := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 1000},
		},
	})
	hashH := blkH.Hash()

	// Cache H, then another anchor block, then expire H via GetCachedBlock.
	bs.cacheBlock(blkH)
	blkAnchor := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 2, Timestamp: 2000},
		},
	})
	bs.cacheBlock(blkAnchor)

	cur = cur.Add(blockCacheTTL + time.Second)
	if got := bs.GetCachedBlock(hashH); got != nil {
		t.Fatal("expected expired block H to return nil")
	}

	// Re-cache H fresh, then fill cache up to capacity (blockCacheMaxSize - 1 more blocks).
	bs.cacheBlock(blkH)
	for i := 0; i < blockCacheMaxSize-1; i++ {
		b := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: int64(100 + i), Timestamp: int64(100 + i)},
			},
		})
		bs.cacheBlock(b)
	}

	if got := bs.GetCachedBlock(hashH); got == nil {
		t.Fatal("freshly re-cached block H was prematurely evicted by stale blockCacheOrd slot")
	}
}

// NET-47: Concurrent enqueueIncomingTx never overshoots maxTxQueueBytes.
func TestNET47_EnqueueIncomingTxAtomicByteBudget(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	h.txWorkCh = make(chan txWorkItem, 2000)
	h.txWorkersActive.Store(true)

	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{Timestamp: 42},
	})

	const chunkSize = 512 << 10 // 512 KiB
	const workers = 16
	const perWorker = 50
	var maxObserved atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				h.enqueueIncomingTx(nil, tx, chunkSize)
				cur := h.txQueueBytes.Load()
				for {
					prev := maxObserved.Load()
					if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
						break
					}
				}
			}
		}()
	}
	wg.Wait()

	const expectedAccepted = maxTxQueueBytes / chunkSize // 128 items of 512 KiB = 64 MiB
	if got := maxObserved.Load(); got > maxTxQueueBytes {
		t.Fatalf("txQueueBytes overshot maxTxQueueBytes: max=%d limit=%d", got, maxTxQueueBytes)
	}
	if final := h.txQueueBytes.Load(); final != expectedAccepted*chunkSize {
		t.Fatalf("final txQueueBytes=%d, want exact %d (%d accepted items)", final, expectedAccepted*chunkSize, expectedAccepted)
	}
	if qLen := len(h.txWorkCh); qLen != expectedAccepted {
		t.Fatalf("accepted txWorkCh items=%d, want exact %d", qLen, expectedAccepted)
	}

	// Full-channel rejection must refund the CAS-reserved byte budget completely.
	hSmall := NewTronHandler(bc, txpool.New(), nil)
	hSmall.txWorkCh = make(chan txWorkItem, 2)
	hSmall.txWorkersActive.Store(true)
	for range 5 {
		hSmall.enqueueIncomingTx(nil, tx, chunkSize)
	}
	if qLen := len(hSmall.txWorkCh); qLen != 2 {
		t.Fatalf("full-channel queue len=%d, want 2", qLen)
	}
	if got := hSmall.txQueueBytes.Load(); got != 2*chunkSize {
		t.Fatalf("full-channel txQueueBytes=%d, want %d (missing drop refund)", got, 2*chunkSize)
	}
}

// NET-53: Historical sync block serving produces byte-identical canonical
// protobuf Block wire output and preserves PBFT-before-block ordering.
func TestNET53_SyncBlockServingWireIdenticalAndPbftOrder(t *testing.T) {
	bc := makeTestChain(t)
	dp := bc.DynProps()
	dp.Set("allow_pbft", 1)
	bc.SetDynPropsCacheForTest(dp)

	const numBlocks = 5
	blocks := make([]*types.Block, 0, numBlocks)
	ids := make([][]byte, 0, numBlocks)
	expectedWire := make([][]byte, 0, numBlocks)
	for n := uint64(1); n <= numBlocks; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     int64(n),
					Timestamp:  int64(n) * 3000,
					ParentHash: bc.CurrentBlock().Hash().Bytes(),
				},
			},
			Transactions: []*corepb.Transaction{
				{
					RawData: &corepb.TransactionRaw{
						Timestamp: int64(n) * 1000,
						Data:      bytes.Repeat([]byte{byte(n)}, 1024),
					},
				},
			},
		})
		if err := bc.InsertBlockWithoutVerify(blk); err != nil {
			t.Fatal(err)
		}
		rawCommit, _ := proto.Marshal(&corepb.PBFTMessage_Raw{
			MsgType:  corepb.PBFTMessage_COMMIT,
			DataType: corepb.PBFTMessage_BLOCK,
			ViewN:    int64(n),
			Epoch:    6000,
			Data:     blk.Hash().Bytes(),
		})
		if err := rawdb.WriteBlockSignData(bc.DB(), int64(n), &corepb.PBFTCommitResult{
			Data:      rawCommit,
			Signature: [][]byte{bytes.Repeat([]byte{0x02}, 65)},
		}); err != nil {
			t.Fatal(err)
		}
		wire, err := proto.Marshal(blk.Proto())
		if err != nil {
			t.Fatal(err)
		}
		blocks = append(blocks, blk)
		ids = append(ids, blk.Hash().Bytes())
		expectedWire = append(expectedWire, wire)
	}

	h := NewTronHandler(bc, txpool.New(), nil)
	type frame struct {
		code    byte
		payload []byte
	}
	var mu sync.Mutex
	var frames []frame
	prevHook := testPeerTrySendHook.Swap(func() *func(*p2p.Peer, byte, []byte) bool {
		fn := func(_ *p2p.Peer, code byte, payload []byte) bool {
			mu.Lock()
			frames = append(frames, frame{code: code, payload: append([]byte(nil), payload...)})
			mu.Unlock()
			return true
		}
		return &fn
	}())
	t.Cleanup(func() { testPeerTrySendHook.Store(prevHook) })

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.53:18888", false, h)
	ps := &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()
	h.UpdatePeerSyncServeState(peer.ID(), true, 0, numBlocks)

	invBytes, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: ids})
	if !h.handleFetchInvData(peer, ps, invBytes) {
		t.Fatal("handleFetchInvData returned false")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(frames) != numBlocks*2 {
		t.Fatalf("expected %d frames (PBFT+BLOCK per block), got %d", numBlocks*2, len(frames))
	}
	for i := range numBlocks {
		if frames[2*i].code != p2p.MsgPbftCommitMsg || frames[2*i+1].code != p2p.MsgBlock {
			t.Fatalf("block %d ordering wrong: got 0x%x then 0x%x", i+1, frames[2*i].code, frames[2*i+1].code)
		}
		if !bytes.Equal(frames[2*i+1].payload, expectedWire[i]) {
			t.Fatalf("block %d wire bytes differ from canonical proto.Marshal", i+1)
		}
	}
}

// NET-32 Benchmark: 30 peers x 200 TXs per flush using TronHandler's batch filter.
func BenchmarkBroadcastFlush(b *testing.B) {
	bc := makeTestChainBench(b)
	bs := NewBroadcastService(nil)
	h := NewTronHandler(bc, txpool.New(), bs)
	b.Cleanup(func() { h.Stop() })

	var sentFrames atomic.Int64
	prevHook := testPeerTrySendHook.Swap(func() *func(*p2p.Peer, byte, []byte) bool {
		fn := func(_ *p2p.Peer, code byte, _ []byte) bool {
			if code == p2p.MsgInventory {
				sentFrames.Add(1)
			}
			return true
		}
		return &fn
	}())
	b.Cleanup(func() { testPeerTrySendHook.Store(prevHook) })

	const numPeers = 30
	const numTxs = 200
	peers := make([]*p2p.Peer, numPeers)
	for i := range numPeers {
		c1, c2 := stdnet.Pipe()
		b.Cleanup(func() { c1.Close(); c2.Close() })
		id := fmt.Sprintf("198.51.100.%d:18888", i+1)
		p := p2p.NewPeer(c1, id, false, h)
		peers[i] = p
		h.mu.Lock()
		h.peers[id] = &peerState{peer: p, connState: peerStateHandshaked}
		h.mu.Unlock()
	}
	bs.SetPeersFunc(func() []*p2p.Peer { return peers })

	// Prebuild 200 spread items; origin is peer[0] for half to exercise both full-batch and subset paths.
	baseItems := make([]spreadItem, numTxs)
	now := time.Now()
	for i := range numTxs {
		var hash tcommon.Hash
		binary.BigEndian.PutUint64(hash[:8], uint64(i+1))
		var origin *p2p.Peer
		if i < numTxs/2 {
			origin = peers[0]
		}
		baseItems[i] = spreadItem{
			invType: corepb.Inventory_TRX,
			hash:    hash,
			origin:  origin,
			addedAt: now,
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		// Rotate hashes each iteration so spread sets don't skip everything after iter 0.
		batch := make([]spreadItem, numTxs)
		for i := range numTxs {
			batch[i] = baseItems[i]
			binary.BigEndian.PutUint64(batch[i].hash[8:16], uint64(iter+1))
		}
		bs.mu.Lock()
		bs.toSpreadTxs = batch
		bs.mu.Unlock()
		before := sentFrames.Load()
		bs.flush()
		if got := sentFrames.Load() - before; got != numPeers {
			b.Fatalf("flush sent %d INV frames, want %d", got, numPeers)
		}
	}
}

// NET-53 Benchmark: Serving 100 historical 64 KiB sync blocks via handleFetchInvData.
func BenchmarkHandleFetchInvDataSync100Blocks(b *testing.B) {
	bc := makeTestChainBench(b)
	const numBlocks = 100
	ids := make([][]byte, 0, numBlocks)
	payloadChunk := bytes.Repeat([]byte{0xAB}, 64<<10)
	for n := uint64(1); n <= numBlocks; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     int64(n),
					Timestamp:  int64(n) * 3000,
					ParentHash: bc.CurrentBlock().Hash().Bytes(),
				},
			},
			Transactions: []*corepb.Transaction{
				{
					RawData: &corepb.TransactionRaw{
						Timestamp: int64(n) * 1000,
						Data:      payloadChunk,
					},
				},
			},
		})
		if err := bc.InsertBlockWithoutVerify(blk); err != nil {
			b.Fatal(err)
		}
		ids = append(ids, blk.Hash().Bytes())
	}

	h := NewTronHandler(bc, txpool.New(), nil)
	b.Cleanup(func() { h.Stop() })

	var sentBlocks atomic.Int64
	prevHook := testPeerTrySendHook.Swap(func() *func(*p2p.Peer, byte, []byte) bool {
		fn := func(_ *p2p.Peer, code byte, _ []byte) bool {
			if code == p2p.MsgBlock {
				sentBlocks.Add(1)
			}
			return true
		}
		return &fn
	}())
	b.Cleanup(func() { testPeerTrySendHook.Store(prevHook) })

	invBytes, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: ids})
	c1, c2 := stdnet.Pipe()
	b.Cleanup(func() { c1.Close(); c2.Close() })
	peer := p2p.NewPeer(c1, "198.51.100.99:18888", false, h)
	ps := &peerState{peer: peer, connState: peerStateHandshaked}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()
	h.UpdatePeerSyncServeState(peer.ID(), true, 0, numBlocks)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ps.syncCacheMu.Lock()
		ps.syncBlockCacheA = nil
		ps.syncBlockCacheB = nil
		ps.syncCacheMu.Unlock()
		before := sentBlocks.Load()
		if !h.handleFetchInvData(peer, ps, invBytes) {
			b.Fatal("handleFetchInvData failed")
		}
		if got := sentBlocks.Load() - before; got != numBlocks {
			b.Fatalf("handleFetchInvData sent %d blocks, want %d", got, numBlocks)
		}
	}
}

func makeTestChainBench(b *testing.B) *core.BlockChain {
	b.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
	if _, _, err := core.SetupGenesisBlock(diskdb, genesis); err != nil {
		b.Fatal(err)
	}
	bc, err := core.NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = bc.Close() })
	return bc
}
