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

	// 2) Re-request eviction safety: request H, clear H, insert dummy entries, re-request H,
	// then fill to capacity; old stale order entry for H must NOT evict live re-requested H.
	var target tcommon.Hash
	target[0] = 0xAA
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, target, now)
	// Keep one anchor so order slice isn't wiped completely to 0 when target is cleared.
	var anchor tcommon.Hash
	anchor[0] = 0x01
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, anchor, now)
	ps.clearAdvRequest(target)

	// Re-request target (gets a newer sequence number).
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, target, now.Add(time.Second))

	// Fill up to advRequestedBlockMaxSize so eviction runs past the stale front slots.
	for i := 0; i < advRequestedBlockMaxSize-1; i++ {
		var h tcommon.Hash
		binary.BigEndian.PutUint64(h[8:16], uint64(i+100))
		ps.recordAdvRequestForType(corepb.Inventory_BLOCK, h, now.Add(2*time.Second))
	}
	if !ps.hasAdvRequestForType(corepb.Inventory_BLOCK, target) {
		t.Fatal("stale order entry prematurely evicted newer live re-requested hash")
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

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.16:18888", false, h)
	ps := &peerState{peer: peer, connState: peerStateHandshaked}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	// 1) Dropped FETCH_INV_DATA in handleInventory rolls back advRequested, advFetching, and inFlightBlock.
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
	if !h.reserveAdvFetchForPeerInstance(blkHash, peer, time.Now()) {
		t.Fatal("dropped FETCH_INV_DATA left phantom advFetching reservation")
	}
	h.clearAdvFetching(blkHash)
	if h.hasActiveInFlightNextBlock(1, time.Now()) {
		t.Fatal("dropped FETCH_INV_DATA left phantom inFlightBlock")
	}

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
}

// NET-45: cleanTxForRelay preserves tx.Hash() and wire bytes (minus Ret) and
// is race-free under concurrent proto.Marshal on the original tx.Proto().
func TestNET45_CleanTxForRelayRaceFreeAndHashPreserving(t *testing.T) {
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: 1234567,
			Contract: []*corepb.Transaction_Contract{
				{Type: corepb.Transaction_Contract_TransferContract},
			},
		},
		Signature: [][]byte{bytes.Repeat([]byte{0x11}, 65)},
		Ret: []*corepb.Transaction_Result{
			{Ret: corepb.Transaction_Result_SUCESS},
		},
	})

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
			if _, err := proto.Marshal(cleaned.Proto()); err != nil {
				t.Errorf("marshal cleaned tx: %v", err)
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

	if got := maxObserved.Load(); got > maxTxQueueBytes {
		t.Fatalf("txQueueBytes overshot maxTxQueueBytes: max=%d limit=%d", got, maxTxQueueBytes)
	}
	if final := h.txQueueBytes.Load(); final > maxTxQueueBytes {
		t.Fatalf("final txQueueBytes=%d > limit=%d", final, maxTxQueueBytes)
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
