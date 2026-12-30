package net

import (
	stdcrypto "crypto"
	"crypto/ecdsa"
	"crypto/sha256"
	"fmt"
	stdnet "net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa44"
	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	tsync "github.com/tronprotocol/go-tron/net/sync"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

type capturedFetchReq struct {
	at     time.Time
	hashes []tcommon.Hash
}

type hedgeTestPeerHarness struct {
	peer   *p2p.Peer
	remote stdnet.Conn

	mu             sync.Mutex
	fetchReqs      []capturedFetchReq
	seenFetchHash  map[tcommon.Hash]int
	disconnectCode corepb.ReasonCode
	disconnected   atomic.Bool
	done           chan struct{}
}

func newHedgeTestPeerHarness(
	t *testing.T,
	h *TronHandler,
	id string,
	headNum uint64,
	onFetch func(peer *p2p.Peer, hashes []tcommon.Hash),
) *hedgeTestPeerHarness {
	t.Helper()
	cLocal, cRemote := stdnet.Pipe()
	peer := p2p.NewPeer(cLocal, id, false, h)
	peer.Start()

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:      peer,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   headNum,
	}
	h.mu.Unlock()

	ph := &hedgeTestPeerHarness{
		peer:          peer,
		remote:        cRemote,
		seenFetchHash: make(map[tcommon.Hash]int),
		done:          make(chan struct{}),
	}

	go func() {
		defer close(ph.done)
		for {
			body, err := p2p.ReadFrameBody(cRemote)
			if err != nil {
				return
			}
			code, payload, err := p2p.UnwrapPostHandshake(body)
			if err != nil {
				return
			}
			switch code {
			case p2p.MsgFetchInvData:
				recvAt := time.Now()
				var inv corepb.Inventory
				if err := proto.Unmarshal(payload, &inv); err != nil {
					continue
				}
				if inv.Type != corepb.Inventory_BLOCK {
					continue
				}
				hashes := make([]tcommon.Hash, 0, len(inv.Ids))
				for _, rawID := range inv.Ids {
					hashes = append(hashes, tcommon.BytesToHash(rawID))
				}
				ph.mu.Lock()
				ph.fetchReqs = append(ph.fetchReqs, capturedFetchReq{
					at:     recvAt,
					hashes: hashes,
				})
				for _, hash := range hashes {
					ph.seenFetchHash[hash]++
				}
				ph.mu.Unlock()
				if onFetch != nil {
					go onFetch(peer, hashes)
				}
			case p2p.MsgDisconnect:
				var dm corepb.DisconnectMessage
				if err := proto.Unmarshal(payload, &dm); err == nil {
					ph.mu.Lock()
					ph.disconnectCode = dm.Reason
					ph.mu.Unlock()
				}
				ph.disconnected.Store(true)
			}
		}
	}()

	t.Cleanup(func() {
		_ = cRemote.Close()
		peer.Stop()
		<-ph.done
	})
	return ph
}

func (ph *hedgeTestPeerHarness) assertNoPacingOrDuplicateViolations(t *testing.T) {
	t.Helper()
	ph.mu.Lock()
	defer ph.mu.Unlock()
	for i := 1; i < len(ph.fetchReqs); i++ {
		gap := ph.fetchReqs[i].at.Sub(ph.fetchReqs[i-1].at)
		// Allow a tiny 10ms pipe-read scheduling tolerance while enforcing the
		// 400ms (java-tron 3 req/s) sender pacing invariant.
		if gap < tsync.MinFetchRequestInterval-10*time.Millisecond {
			t.Fatalf("peer %s FETCH_INV_DATA pacing violation between req %d and %d: gap=%v < %v",
				ph.peer.ID(), i-1, i, gap, tsync.MinFetchRequestInterval)
		}
	}
	for hash, count := range ph.seenFetchHash {
		if count > 1 {
			t.Fatalf("peer %s requested duplicate sync block hash %x %d times (violates java-tron syncBlockIdCache)",
				ph.peer.ID(), hash, count)
		}
	}
}

func buildStubChainRange(t *testing.T, parent tcommon.Hash, count int) ([]*types.Block, map[tcommon.Hash][]byte) {
	t.Helper()
	blocks := make([]*types.Block, count)
	rawByHash := make(map[tcommon.Hash][]byte, count)
	curParent := parent
	for i := 0; i < count; i++ {
		blk := stubBlock(int64(i+1), curParent)
		raw, err := proto.Marshal(blk.Proto())
		if err != nil {
			t.Fatalf("marshal block %d: %v", i+1, err)
		}
		blocks[i] = blk
		rawByHash[blk.Hash()] = raw
		curParent = blk.Hash()
	}
	return blocks, rawByHash
}

func TestBulkSyncStragglerHedgeEliminates30sHolStallAndHonors400msPacing(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	ss.fetchTimeout = 30 * time.Second // real 30s timeout: hedge must win without waiting 30s
	h.SetSyncService(ss)
	ss.Start()
	defer ss.Stop()

	genesis := bc.CurrentBlock()
	blocks, rawByHash := buildStubChainRange(t, genesis.Hash(), 300)
	invBlocks := append([]*types.Block{genesis}, blocks...)
	invPayload := testChainInventoryFromBlocks(t, invBlocks...)

	// peer-0-stall claims [1..100] and stalls completely (never answers directly).
	stallPH := newHedgeTestPeerHarness(t, h, "peer-0-stall", 300, nil)

	serveFast := func(peer *p2p.Peer, hashes []tcommon.Hash) {
		// Verify every requested hash was registered in requestedHashes before wire receipt.
		ss.mu.Lock()
		if ps := ss.peers[peer.ID()]; ps != nil {
			for _, hash := range hashes {
				if _, ok := ps.requestedHashes[hash]; !ok {
					ss.mu.Unlock()
					t.Errorf("peer %s received wire FETCH_INV_DATA for %x without requestedHashes registration", peer.ID(), hash)
					return
				}
			}
		}
		ss.mu.Unlock()

		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	}

	fast1PH := newHedgeTestPeerHarness(t, h, "peer-1-fast", 300, serveFast)
	fast2PH := newHedgeTestPeerHarness(t, h, "peer-2-fast", 300, serveFast)

	started := time.Now()
	ss.mu.Lock()
	ss.initSessionLocked(started)
	for _, ph := range []*hedgeTestPeerHarness{stallPH, fast1PH, fast2PH} {
		ps, _ := ss.addPeerStateLocked(ph.peer)
		ps.chainRequested = true
		ps.chainRequestHead = 0
		ps.chainRequestAt = started.Add(-30 * time.Millisecond)
	}
	ss.mu.Unlock()

	// Deliver inventory in order so peer-0-stall takes [1..100], peer-1-fast takes [101..200],
	// and peer-2-fast takes [201..300].
	ss.HandleChainInventory(stallPH.peer, invPayload)
	ss.HandleChainInventory(fast1PH.peer, invPayload)
	ss.HandleChainInventory(fast2PH.peer, invPayload)

	deadline := time.Now().Add(2 * time.Second)
	for bc.CurrentBlock().Number() < 300 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	elapsed := time.Since(started)
	if got := bc.CurrentBlock().Number(); got != 300 {
		t.Fatalf("head-of-line stall not resolved within 2s: head=%d elapsed=%v hedgesTriggered=%d hedgesWon=%d",
			got, elapsed, ss.HedgesTriggered(), ss.HedgesWon())
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("head-of-line completion took %v, want < 2s", elapsed)
	}
	if ss.HedgesTriggered() == 0 || ss.HedgesWon() != 100 {
		t.Fatalf("expected straggler hedge to win all 100 stalled blocks: triggered=%d won=%d",
			ss.HedgesTriggered(), ss.HedgesWon())
	}

	// Wait briefly for finishSync to settle, then deliver late duplicate blocks
	// [1..25] from the slow honest primary peer through full TronHandler.OnMessage.
	// It must NOT be penalized or disconnected for "unsolicited adv block".
	waitFinish := time.Now().Add(500 * time.Millisecond)
	for ss.IsSyncing() && time.Now().Before(waitFinish) {
		time.Sleep(10 * time.Millisecond)
	}
	for i := 0; i < 25; i++ {
		h.OnMessage(stallPH.peer, p2p.MsgBlock, rawByHash[blocks[i].Hash()])
	}
	time.Sleep(30 * time.Millisecond)
	if stallPH.disconnected.Load() || stallPH.peer.IsClosed() {
		t.Fatalf("slow honest primary peer was falsely disconnected on late duplicate blocks (code=%v)",
			stallPH.disconnectCode)
	}

	for _, ph := range []*hedgeTestPeerHarness{stallPH, fast1PH, fast2PH} {
		ph.assertNoPacingOrDuplicateViolations(t)
	}
}

func TestBulkSyncTricklingPeerCannotBlockHedgingIndefinitely(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	ss.fetchTimeout = 30 * time.Second
	h.SetSyncService(ss)
	ss.Start()
	defer ss.Stop()

	genesis := bc.CurrentBlock()
	blocks, rawByHash := buildStubChainRange(t, genesis.Hash(), 300)
	invBlocks := append([]*types.Block{genesis}, blocks...)
	invPayload := testChainInventoryFromBlocks(t, invBlocks...)

	trickleStop := make(chan struct{})
	defer close(trickleStop)

	// peer-0-trickle trickles 1 block every 180ms (would take 18s unhedged and
	// previously reset the 30s fetchDeadline on every partial block!).
	tricklePH := newHedgeTestPeerHarness(t, h, "peer-0-trickle", 300, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		for i, hash := range hashes {
			if i > 0 {
				select {
				case <-trickleStop:
					return
				case <-time.After(180 * time.Millisecond):
				}
			}
			select {
			case <-trickleStop:
				return
			default:
			}
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	var hedgedReqLen atomic.Int32
	serveFast := func(peer *p2p.Peer, hashes []tcommon.Hash) {
		if len(hashes) < 100 {
			hedgedReqLen.Store(int32(len(hashes)))
		}
		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	}
	fast1PH := newHedgeTestPeerHarness(t, h, "peer-1-fast", 300, serveFast)
	fast2PH := newHedgeTestPeerHarness(t, h, "peer-2-fast", 300, serveFast)

	started := time.Now()
	ss.mu.Lock()
	ss.initSessionLocked(started)
	for _, ph := range []*hedgeTestPeerHarness{tricklePH, fast1PH, fast2PH} {
		ps, _ := ss.addPeerStateLocked(ph.peer)
		ps.chainRequested = true
		ps.chainRequestAt = started.Add(-25 * time.Millisecond)
	}
	ss.mu.Unlock()

	ss.HandleChainInventory(tricklePH.peer, invPayload)
	ss.HandleChainInventory(fast1PH.peer, invPayload)
	ss.HandleChainInventory(fast2PH.peer, invPayload)

	deadline := time.Now().Add(2 * time.Second)
	for bc.CurrentBlock().Number() < 300 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	elapsed := time.Since(started)
	if got := bc.CurrentBlock().Number(); got != 300 {
		t.Fatalf("trickling head-of-line stall not resolved within 2s: head=%d elapsed=%v", got, elapsed)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("trickling head-of-line completion took %v, want < 2s", elapsed)
	}
	// Because peer-0-trickle delivered a few blocks before hedgeAfter (600ms),
	// the hedged FETCH_INV_DATA must request ONLY the still-missing subset (< 100).
	if gotLen := hedgedReqLen.Load(); gotLen <= 0 || gotLen >= 100 {
		t.Fatalf("hedged request block count = %d, want only still-missing subset in (0, 100)", gotLen)
	}

	// Let a couple more trickled duplicates arrive after completion and verify
	// zero false disconnects on peer-0-trickle.
	time.Sleep(250 * time.Millisecond)
	if tricklePH.disconnected.Load() || tricklePH.peer.IsClosed() {
		t.Fatalf("trickling honest peer was falsely banned/disconnected on late duplicate blocks (code=%v)",
			tricklePH.disconnectCode)
	}
	for _, ph := range []*hedgeTestPeerHarness{tricklePH, fast1PH, fast2PH} {
		ph.assertNoPacingOrDuplicateViolations(t)
	}
}

func TestBulkSyncVerifyBeforeCancelRejectsByzantineHedgeAndPreservesHonestPrimary(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	ss.fetchTimeout = 30 * time.Second
	h.SetSyncService(ss)
	ss.Start()
	defer ss.Stop()

	genesis := bc.CurrentBlock()
	blocks, rawByHash := buildStubChainRange(t, genesis.Hash(), 200)
	invBlocks := append([]*types.Block{genesis}, blocks...)
	invPayload := testChainInventoryFromBlocks(t, invBlocks...)

	releasePrimary := make(chan struct{})
	primaryPH := newHedgeTestPeerHarness(t, h, "peer-0-honest-slow", 200, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		<-releasePrimary
		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	// Byzantine fast peer: serves [101..200] honestly so it looks fast, then when
	// chosen to hedge [1..100] sends a block with matching BlockHeader.RawData
	// (same BlockID!) but an unverified/tampered transaction body failing TxTrieRoot!
	evilHedgeAttempted := make(chan struct{})
	var evilOnce sync.Once
	byzantinePH := newHedgeTestPeerHarness(t, h, "peer-1-byzantine", 200, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		if len(hashes) > 0 && hashes[0] == blocks[0].Hash() {
			// Craft poisoned block #1: exact same BlockHeader (so BlockIDFromRaw
			// matches blocks[0].ID()!), plus a bogus transaction whose Merkle
			// root does NOT match RawData.TxTrieRoot.
			cloned := proto.Clone(blocks[0].Proto()).(*corepb.Block)
			cloned.Transactions = []*corepb.Transaction{makeSignedTransferTx(1000).Proto()}
			poisonedRaw, err := proto.Marshal(cloned)
			if err == nil {
				h.OnMessage(peer, p2p.MsgBlock, poisonedRaw)
			}
			evilOnce.Do(func() { close(evilHedgeAttempted) })
			return
		}
		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	now := time.Now()
	ss.mu.Lock()
	ss.initSessionLocked(now)
	for _, ph := range []*hedgeTestPeerHarness{primaryPH, byzantinePH} {
		ps, _ := ss.addPeerStateLocked(ph.peer)
		ps.chainRequested = true
		ps.chainRequestAt = now.Add(-20 * time.Millisecond)
	}
	ss.mu.Unlock()

	ss.HandleChainInventory(primaryPH.peer, invPayload)
	ss.HandleChainInventory(byzantinePH.peer, invPayload)

	select {
	case <-evilHedgeAttempted:
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("timed out waiting for Byzantine hedge peer to be queried")
	}

	// Wait for Byzantine peer disconnect frame (ReasonCode_BAD_BLOCK).
	waitDisc := time.Now().Add(time.Second)
	for !byzantinePH.disconnected.Load() && time.Now().Before(waitDisc) {
		time.Sleep(10 * time.Millisecond)
	}
	if !byzantinePH.disconnected.Load() {
		t.Fatal("expected Byzantine hedge peer to be disconnected immediately")
	}
	byzantinePH.mu.Lock()
	gotReason := byzantinePH.disconnectCode
	byzantinePH.mu.Unlock()
	if gotReason != corepb.ReasonCode_BAD_BLOCK {
		t.Fatalf("Byzantine hedge peer disconnect reason = %v, want BAD_BLOCK", gotReason)
	}
	if ss.HedgesRejected() == 0 {
		t.Fatal("expected HedgesRejected() > 0 after Byzantine hedge rejection")
	}
	if snap := ss.PeerScheduler().Snapshot(byzantinePH.peer.ID()); snap.InvalidBlocks == 0 {
		t.Fatalf("expected PeerScheduler InvalidBlocks > 0 for Byzantine peer, got %+v", snap)
	}

	// CRITICAL Verify-Before-Cancel invariant: honest primary peer's in-flight
	// tracking for [1..100] must still be 100% intact!
	ss.mu.Lock()
	psPrimary := ss.peers[primaryPH.peer.ID()]
	var primaryInflight int
	var primaryHasBlock1 bool
	if psPrimary != nil {
		primaryInflight = psPrimary.inflight
		_, primaryHasBlock1 = psPrimary.pending[blocks[0].Hash()]
	}
	_, block1IncorrectlyBuffered := ss.blockBuffer[1]
	ss.mu.Unlock()

	if psPrimary == nil || primaryInflight != 100 || !primaryHasBlock1 {
		t.Fatalf("Verify-Before-Cancel violated: primary state after bad hedge = ps:%v inflight:%d hasBlock1:%v",
			psPrimary != nil, primaryInflight, primaryHasBlock1)
	}
	if block1IncorrectlyBuffered {
		t.Fatal("poisoned hedge block #1 must never enter blockBuffer")
	}

	// Also test direct parent-hash continuity rejection in verifyHedgedBlockOffLock.
	badParentBlk := stubBlock(1, tcommon.Hash{0, 0, 0, 0, 0, 0, 0, 0, 0xde, 0xad})
	badParentRaw, _ := proto.Marshal(badParentBlk.Proto())
	if _, _, err := ss.verifyHedgedBlockOffLock(badParentBlk.ID(), nil, badParentRaw, genesis.Hash(), true, tcommon.Hash{}, false); err == nil {
		t.Fatal("expected verifyHedgedBlockOffLock to reject broken parent-hash continuity")
	}

	// Now release the slow honest primary peer's [1..100] response; note that
	// prepareBadSyncBlockRejection only removes bad buffered blocks when a peer fails
	// at import, whereas Verify-Before-Cancel rejected peer-1-byzantine BEFORE buffer,
	// so honest primary's [1..100] + buffered [101..200] import cleanly to #200!
	close(releasePrimary)
	waitImport := time.Now().Add(2 * time.Second)
	for bc.CurrentBlock().Number() < 200 && time.Now().Before(waitImport) {
		time.Sleep(15 * time.Millisecond)
	}
	if got := bc.CurrentBlock().Number(); got != 200 {
		t.Fatalf("honest primary response failed to complete chain import after Byzantine hedge rejection: head=%d", got)
	}
}

func TestSyncCandidatesAndBatchSelectionUseEWMAP95RTTRemoteQueueScheduler(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	makeHandshaked := func(id string, head uint64) *p2p.Peer {
		p, cleanup := testPeer(t, id)
		t.Cleanup(cleanup)
		h.mu.Lock()
		h.peers[p.ID()] = &peerState{
			peer:      p,
			connState: peerStateHandshaked,
			rl:        p2p.NewRateLimiter(),
			headNum:   head,
		}
		h.mu.Unlock()
		return p
	}

	// Slow peer advertises a slightly higher head (505 vs 500), which used to
	// always win head-first sorting even when slow/jittery.
	pSlow := makeHandshaked("peer-slow-high-head", 505)
	pFastA := makeHandshaked("peer-fast-a", 500)
	pFastB := makeHandshaked("peer-fast-b", 500)

	now := time.Now()
	sched := h.SyncScheduler()

	// Slow peer: 600ms RTT, 64 KiB/s throughput.
	sched.RecordRTT(pSlow.ID(), 600*time.Millisecond, now)
	sched.RecordVerifiedDelivery(pSlow.ID(), 64*1024, 100, time.Second, now)

	// Fast peer A: 35ms RTT, 8 MiB/s.
	for i := 0; i < 4; i++ {
		sched.RecordRTT(pFastA.ID(), 35*time.Millisecond, now)
	}
	sched.RecordVerifiedDelivery(pFastA.ID(), 8*1024*1024, 100, time.Second, now)

	// Fast peer B: 50ms RTT, 6 MiB/s.
	for i := 0; i < 4; i++ {
		sched.RecordRTT(pFastB.ID(), 50*time.Millisecond, now)
	}
	sched.RecordVerifiedDelivery(pFastB.ID(), 6*1024*1024, 100, time.Second, now)

	cands := h.SyncCandidates(nil, 3)
	if len(cands) != 3 {
		t.Fatalf("SyncCandidates len = %d, want 3", len(cands))
	}
	if cands[0] != pFastA || cands[1] != pFastB || cands[2] != pSlow {
		t.Fatalf("SyncCandidates order = [%s, %s, %s], want [%s, %s, %s]",
			cands[0].ID(), cands[1].ID(), cands[2].ID(),
			pFastA.ID(), pFastB.ID(), pSlow.ID())
	}
	if best := h.BestSyncCandidate(nil); best != pFastA {
		t.Fatalf("BestSyncCandidate = %v, want %s", best, pFastA.ID())
	}

	// Queue 3 batches on pFastA: remote-queue ExpectedCompletion shifts best candidate to idle pFastB!
	sched.SetInFlightBatches(pFastA.ID(), 3)
	if best := h.BestSyncCandidate(nil); best != pFastB {
		t.Fatalf("BestSyncCandidate with pFastA queued = %v, want idle %s", best, pFastB.ID())
	}
	sched.SetInFlightBatches(pFastA.ID(), 0)

	// Also verify SyncService.fillFetchSlotsLocked assigns the critical lowest-height
	// [1..100] batch to pFastA first even when pSlow was added to ss.peers earlier.
	ss.mu.Lock()
	ss.initSessionLocked(now)
	for i, p := range []*p2p.Peer{pSlow, pFastB, pFastA} {
		ps, _ := ss.addPeerStateLocked(p)
		ps.lastInventoryNum = 300
		for n := uint64(1); n <= 300; n++ {
			hash := tcommon.Hash{0xb2, byte(n), byte(n >> 8)}
			ps.fetchList = append(ps.fetchList, types.BlockID{Hash: hash, Num: n})
		}
		_ = fmt.Sprintf("added-%d", i)
	}
	_ = ss.fillFetchSlotsLocked(now)
	psFastA := ss.peers[pFastA.ID()]
	psFastB := ss.peers[pFastB.ID()]
	psSlow := ss.peers[pSlow.ID()]
	assertPendingRange(t, "pFastA", psFastA.pending, 1, 100)
	assertPendingRange(t, "pFastB", psFastB.pending, 101, 200)
	assertPendingRange(t, "pSlow", psSlow.pending, 201, 300)
	ss.mu.Unlock()
}

func TestBulkSyncBurstThenTrickleHardCapAndMismatchedBlockIDRejection(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	ss.fetchTimeout = 30 * time.Second
	h.SetSyncService(ss)
	ss.Start()
	defer ss.Stop()

	genesis := bc.CurrentBlock()
	blocks, rawByHash := buildStubChainRange(t, genesis.Hash(), 300)
	invBlocks := append([]*types.Block{genesis}, blocks...)
	invPayload := testChainInventoryFromBlocks(t, invBlocks...)

	// peer-0-burst60 immediately delivers 60% of [1..100] (#1..#60) and then
	// stalls on #61..#100, testing HardHedgeDelay so partial-progress bursts
	// cannot postpone head-of-line hedging past < 2s.
	burstPH := newHedgeTestPeerHarness(t, h, "peer-0-burst60", 300, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		limit := min(60, len(hashes))
		for i := 0; i < limit; i++ {
			if raw, ok := rawByHash[hashes[i]]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	// peer-1-wrongid responds to hedged [61..100] with a forged wrong-BlockID block #61.
	wrongIDAttempted := make(chan struct{})
	var wrongOnce sync.Once
	wrongIDPH := newHedgeTestPeerHarness(t, h, "peer-1-wrongid", 300, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		if len(hashes) == 40 && hashes[0] == blocks[60].Hash() {
			forged := forkedStubBlock(61, blocks[59].Hash(), 0x77)
			forgedRaw, err := proto.Marshal(forged.Proto())
			if err == nil {
				h.OnMessage(peer, p2p.MsgBlock, forgedRaw)
			}
			wrongOnce.Do(func() { close(wrongIDAttempted) })
			return
		}
		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	// peer-2-honest-fast rescues [61..100] after peer-1-wrongid is rejected!
	fastPH := newHedgeTestPeerHarness(t, h, "peer-2-honest-fast", 300, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	started := time.Now()
	// Make peer-1-wrongid slightly faster in RTT seed so it gets picked first for
	// the hedge, gets disconnected with BAD_BLOCK, and peer-2-honest-fast finishes < 2s.
	h.SyncScheduler().RecordRTT(wrongIDPH.peer.ID(), 15*time.Millisecond, started)
	h.SyncScheduler().RecordRTT(fastPH.peer.ID(), 35*time.Millisecond, started)

	ss.mu.Lock()
	ss.initSessionLocked(started)
	for _, ph := range []*hedgeTestPeerHarness{burstPH, wrongIDPH, fastPH} {
		ps, _ := ss.addPeerStateLocked(ph.peer)
		ps.chainRequested = true
		ps.chainRequestAt = started.Add(-25 * time.Millisecond)
	}
	ss.mu.Unlock()

	ss.HandleChainInventory(burstPH.peer, invPayload)
	ss.HandleChainInventory(wrongIDPH.peer, invPayload)
	ss.HandleChainInventory(fastPH.peer, invPayload)

	select {
	case <-wrongIDAttempted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for wrong-ID hedge attempt after 60% burst stall")
	}

	deadline := time.Now().Add(2 * time.Second)
	for bc.CurrentBlock().Number() < 300 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	elapsed := time.Since(started)
	if got := bc.CurrentBlock().Number(); got != 300 {
		t.Fatalf("expected honest fallback hedge to complete [1..300], got head=%d elapsed=%v", got, elapsed)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("burst-then-stall recovery + Byzantine fallback took %v, want < 2s", elapsed)
	}

	waitDisc := time.Now().Add(500 * time.Millisecond)
	for !wrongIDPH.disconnected.Load() && time.Now().Before(waitDisc) {
		time.Sleep(10 * time.Millisecond)
	}
	if !wrongIDPH.disconnected.Load() {
		t.Fatal("expected peer-1-wrongid to be disconnected for mismatched hedged BlockID")
	}
	wrongIDPH.mu.Lock()
	gotReason := wrongIDPH.disconnectCode
	wrongIDPH.mu.Unlock()
	if gotReason != corepb.ReasonCode_BAD_BLOCK {
		t.Fatalf("peer-1-wrongid disconnect reason = %v, want BAD_BLOCK", gotReason)
	}
	if burstPH.disconnected.Load() {
		t.Fatal("honest slow burstPH peer must not be disconnected")
	}
	burstPH.assertNoPacingOrDuplicateViolations(t)
	fastPH.assertNoPacingOrDuplicateViolations(t)
}

func TestGlobalConcurrentSyncHedgesCappedAtMax(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	base := time.Unix(1_700_000_000, 0)
	nowAtomic := atomic.Int64{}
	nowAtomic.Store(base.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, nowAtomic.Load()) }
	ss.testNow.Store(&nowFn)

	ss.mu.Lock()
	ss.initSessionLocked(base)
	// Create 1 stalling primary peer + 6 fast idle peers, and pre-fill 3 active
	// hedges on distinct batches to verify maybePlanSyncHedgesLocked caps total
	// active hedges strictly at tsync.MaxConcurrentSyncHedges (4).
	pPrimary, cleanPrimary := testPeer(t, "cap-primary")
	t.Cleanup(cleanPrimary)
	psPrimary, _ := ss.addPeerStateLocked(pPrimary)
	psPrimary.lastInventoryNum = 500
	psPrimary.inflight = 1
	bid1 := types.BlockID{Hash: tcommon.Hash{0, 0, 0, 0, 0, 0, 0, 1, 0xaa}, Num: 1}
	psPrimary.pending[bid1.Hash] = 1
	psPrimary.pendingIDs[bid1.Hash] = bid1
	psPrimary.requestedHashes[bid1.Hash] = 1
	psPrimary.batchStartedAt = base
	psPrimary.batchLastProgressAt = base
	psPrimary.batchRequestCount = 1
	ss.requested[bid1.Hash] = pPrimary.ID()
	ss.reserveBlockPathLocked(bid1)

	for i := 0; i < 3; i++ {
		ss.nextHedgeID++
		id := ss.nextHedgeID
		fakeHash := tcommon.Hash{0, 0, 0, 0, 0, 0, 1, byte(i + 1), 0xbb}
		ss.activeHedges[id] = &syncHedgeBatch{
			id:            id,
			sessionGen:    ss.sessionGen,
			primaryPeerID: fmt.Sprintf("other-primary-%d", i),
			hedgePeerID:   fmt.Sprintf("other-hedge-%d", i),
			plannedAt:     base,
			sentAt:        base,
			pending:       map[tcommon.Hash]types.BlockID{fakeHash: {Hash: fakeHash, Num: uint64(300 + i)}},
		}
	}

	for i := 0; i < 3; i++ {
		cand, cleanCand := testPeer(t, fmt.Sprintf("cap-cand-%d", i))
		t.Cleanup(cleanCand)
		h.mu.Lock()
		h.peers[cand.ID()] = &peerState{peer: cand, connState: peerStateHandshaked, headNum: 500}
		h.mu.Unlock()
		psCand, _ := ss.addPeerStateLocked(cand)
		psCand.lastInventoryNum = 500
		psCand.inventoryResponses = 1
		psCand.advertisedHashes = map[tcommon.Hash]struct{}{bid1.Hash: {}}
	}

	// Advance virtual clock past MinSyncHedgeDelay (600ms -> 700ms).
	nowAtomic.Store(base.Add(700 * time.Millisecond).UnixNano())
	reqs1 := ss.maybePlanSyncHedgesLocked(nowFn())
	if len(reqs1) != 1 || len(ss.activeHedges) != tsync.MaxConcurrentSyncHedges {
		ss.mu.Unlock()
		t.Fatalf("expected 4th hedge admitted up to cap %d, got reqs=%d active=%d",
			tsync.MaxConcurrentSyncHedges, len(reqs1), len(ss.activeHedges))
	}

	// Advance virtual clock another 1s while cap (4) is full: 5th hedge MUST NOT be admitted.
	nowAtomic.Store(base.Add(1800 * time.Millisecond).UnixNano())
	reqs2 := ss.maybePlanSyncHedgesLocked(nowFn())
	activeCount := len(ss.activeHedges)
	ss.mu.Unlock()
	if len(reqs2) != 0 || activeCount > tsync.MaxConcurrentSyncHedges {
		t.Fatalf("expected global hedge cap %d to block 5th hedge, got reqs=%d active=%d",
			tsync.MaxConcurrentSyncHedges, len(reqs2), activeCount)
	}
}

func makeDPoSHedgeTestChain(t *testing.T) (*core.BlockChain, *ecdsa.PrivateKey, tcommon.Address) {
	t.Helper()
	srKey, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	srAddr := crypto.PubkeyToAddress(&srKey.PublicKey)

	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: srAddr, Balance: 1_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: srAddr, VoteCount: 100},
		},
		DynamicProperties: map[string]int64{
			"allow_multi_sign": 1,
		},
	}
	core.SetupGenesisBlock(diskdb, genesis)
	bc, err := core.NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	bc.SetEngine(dpos.New(bc))
	t.Cleanup(func() { _ = bc.Close() })
	return bc, srKey, srAddr
}

func buildSignedDPoSChainRange(
	t *testing.T,
	parent tcommon.Hash,
	startNum int64,
	count int,
	srKey *ecdsa.PrivateKey,
	srAddr tcommon.Address,
) ([]*types.Block, map[tcommon.Hash][]byte) {
	t.Helper()
	blocks := make([]*types.Block, count)
	rawByHash := make(map[tcommon.Hash][]byte, count)
	curParent := parent
	for i := 0; i < count; i++ {
		num := startNum + int64(i)
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         num,
					Timestamp:      num * 3000,
					ParentHash:     curParent.Bytes(),
					TxTrieRoot:     make([]byte, tcommon.HashLength),
					WitnessAddress: srAddr.Bytes(),
				},
			},
		})
		if err := core.SignBlock(blk, srKey); err != nil {
			t.Fatalf("sign DPoS block %d: %v", num, err)
		}
		raw, err := proto.Marshal(blk.Proto())
		if err != nil {
			t.Fatalf("marshal DPoS block %d: %v", num, err)
		}
		blocks[i] = blk
		rawByHash[blk.Hash()] = raw
		curParent = blk.Hash()
	}
	return blocks, rawByHash
}

// TestBulkSyncHedgeVerifyBeforeCancelVerifiesWitnessSignature (P1-2) verifies
// that on a DPoS chain, a Byzantine hedge peer returning matching RawData
// (identical BlockID) with either:
//  1. a corrupted non-empty witness_signature, or
//  2. a cryptographically recoverable signature forged by a non-witness key
//
// is rejected with ReasonCode_BAD_BLOCK BEFORE winning the hedge or cancelling
// the honest primary's in-flight request, allowing the honest primary's signed
// blocks to land and import cleanly.
func TestBulkSyncHedgeVerifyBeforeCancelVerifiesWitnessSignature(t *testing.T) {
	bc, srKey, srAddr := makeDPoSHedgeTestChain(t)
	attackerKey, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}

	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	ss.fetchTimeout = 30 * time.Second
	h.SetSyncService(ss)
	ss.Start()
	defer ss.Stop()

	genesis := bc.CurrentBlock()
	blocks, rawByHash := buildSignedDPoSChainRange(t, genesis.Hash(), 1, 200, srKey, srAddr)
	if err := bc.VerifyAdvBlockSignature(blocks[0]); err != nil {
		t.Fatalf("valid baseline DPoS block #1 failed VerifyAdvBlockSignature: %v", err)
	}
	invBlocks := append([]*types.Block{genesis}, blocks...)
	invPayload := testChainInventoryFromBlocks(t, invBlocks...)

	releasePrimary := make(chan struct{})
	primaryPH := newHedgeTestPeerHarness(t, h, "peer-0-honest-primary", 200, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		<-releasePrimary
		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	// Byzantine hedge peer #1: corrupts 1 byte in WitnessSignature while keeping
	// RawData (and thus BlockID) identical and signature length == 65.
	corruptAttempted := make(chan struct{})
	var corruptOnce sync.Once
	corruptSigPH := newHedgeTestPeerHarness(t, h, "peer-1-corrupt-sig", 200, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		if len(hashes) > 0 && hashes[0] == blocks[0].Hash() {
			cloned := proto.Clone(blocks[0].Proto()).(*corepb.Block)
			cloned.BlockHeader.WitnessSignature = append([]byte(nil), cloned.BlockHeader.WitnessSignature...)
			cloned.BlockHeader.WitnessSignature[10] ^= 0xff
			badBlk := types.NewBlockFromPB(cloned)
			if badBlk.Hash() != blocks[0].Hash() {
				t.Errorf("corrupted witness_signature unexpectedly changed BlockID")
			}
			badRaw, mErr := proto.Marshal(cloned)
			if mErr == nil {
				h.OnMessage(peer, p2p.MsgBlock, badRaw)
			}
			corruptOnce.Do(func() { close(corruptAttempted) })
			return
		}
		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	// Byzantine hedge peer #2: signs the exact same RawData (identical BlockID)
	// with a valid ECDSA key belonging to a non-witness attacker (recoverable on
	// secp256k1, but wrong witness signer).
	forgedAttempted := make(chan struct{})
	var forgedOnce sync.Once
	forgedKeyPH := newHedgeTestPeerHarness(t, h, "peer-2-forged-key", 200, func(peer *p2p.Peer, hashes []tcommon.Hash) {
		if len(hashes) > 0 && hashes[0] == blocks[0].Hash() {
			cloned := proto.Clone(blocks[0].Proto()).(*corepb.Block)
			forgedBlk := types.NewBlockFromPB(cloned)
			if sErr := core.SignBlock(forgedBlk, attackerKey); sErr != nil {
				t.Errorf("forge block sign: %v", sErr)
				return
			}
			if forgedBlk.Hash() != blocks[0].Hash() {
				t.Errorf("forged witness_signature unexpectedly changed BlockID")
			}
			forgedRaw, mErr := proto.Marshal(forgedBlk.Proto())
			if mErr == nil {
				h.OnMessage(peer, p2p.MsgBlock, forgedRaw)
			}
			forgedOnce.Do(func() { close(forgedAttempted) })
			return
		}
		for _, hash := range hashes {
			if raw, ok := rawByHash[hash]; ok {
				h.OnMessage(peer, p2p.MsgBlock, raw)
			}
		}
	})

	started := time.Now()
	h.SyncScheduler().RecordRTT(corruptSigPH.peer.ID(), 15*time.Millisecond, started)
	h.SyncScheduler().RecordRTT(forgedKeyPH.peer.ID(), 30*time.Millisecond, started)

	ss.mu.Lock()
	ss.initSessionLocked(started)
	for _, ph := range []*hedgeTestPeerHarness{primaryPH, corruptSigPH, forgedKeyPH} {
		ps, _ := ss.addPeerStateLocked(ph.peer)
		ps.chainRequested = true
		ps.chainRequestAt = started.Add(-25 * time.Millisecond)
	}
	ss.mu.Unlock()

	ss.HandleChainInventory(primaryPH.peer, invPayload)
	ss.HandleChainInventory(corruptSigPH.peer, invPayload)
	ss.HandleChainInventory(forgedKeyPH.peer, invPayload)

	select {
	case <-corruptAttempted:
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("timed out waiting for corrupted-signature Byzantine hedge peer")
	}
	select {
	case <-forgedAttempted:
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("timed out waiting for forged-key Byzantine hedge peer")
	}

	for _, evil := range []*hedgeTestPeerHarness{corruptSigPH, forgedKeyPH} {
		waitDisc := time.Now().Add(time.Second)
		for !evil.disconnected.Load() && time.Now().Before(waitDisc) {
			time.Sleep(10 * time.Millisecond)
		}
		if !evil.disconnected.Load() {
			t.Fatalf("expected Byzantine hedge peer %s to be disconnected", evil.peer.ID())
		}
		evil.mu.Lock()
		gotReason := evil.disconnectCode
		evil.mu.Unlock()
		if gotReason != corepb.ReasonCode_BAD_BLOCK {
			t.Fatalf("Byzantine hedge peer %s disconnect reason = %v, want BAD_BLOCK", evil.peer.ID(), gotReason)
		}
		if snap := ss.PeerScheduler().Snapshot(evil.peer.ID()); snap.InvalidBlocks == 0 {
			t.Fatalf("expected InvalidBlocks > 0 for Byzantine peer %s, got %+v", evil.peer.ID(), snap)
		}
	}
	if ss.HedgesRejected() < 2 {
		t.Fatalf("expected HedgesRejected() >= 2, got %d", ss.HedgesRejected())
	}

	// Verify-Before-Cancel invariant: honest primary request for [1..100] must
	// remain completely intact and block #1 must never have been buffered.
	ss.mu.Lock()
	psPrimary := ss.peers[primaryPH.peer.ID()]
	var primaryInflight int
	var primaryHasBlock1 bool
	if psPrimary != nil {
		primaryInflight = psPrimary.inflight
		_, primaryHasBlock1 = psPrimary.pending[blocks[0].Hash()]
	}
	_, block1Buffered := ss.blockBuffer[1]
	ss.mu.Unlock()

	if psPrimary == nil || primaryInflight != 100 || !primaryHasBlock1 {
		t.Fatalf("honest primary request cancelled by invalid-signature hedge: ps=%v inflight=%d hasBlock1=%v",
			psPrimary != nil, primaryInflight, primaryHasBlock1)
	}
	if block1Buffered {
		t.Fatal("invalid-signature hedge block #1 must not enter blockBuffer")
	}

	// Release honest primary: all 200 DPoS-signed blocks must land cleanly.
	close(releasePrimary)
	waitImport := time.Now().Add(3 * time.Second)
	for bc.CurrentBlock().Number() < 200 && time.Now().Before(waitImport) {
		time.Sleep(15 * time.Millisecond)
	}
	if got := bc.CurrentBlock().Number(); got != 200 {
		t.Fatalf("honest primary blocks failed to import after Byzantine sig hedge rejection: head=%d paused=%v",
			got, ss.IsPaused())
	}
	if primaryPH.disconnected.Load() || primaryPH.peer.IsClosed() {
		t.Fatalf("honest primary peer was disconnected (code=%v)", primaryPH.disconnectCode)
	}
}

// TestBulkSyncHedgeDoesNotPenalizeOnUnverifiedNeighborMismatch (DSH-F3) verifies
// that a peer delivering a self-consistent, valid witness-signed hedged block is
// NOT penalized or quarantined BAD_BLOCK solely because unverified peer-supplied
// blockPath / stagingNum / blockBuffer entries at N-1 or N+1 conflict with it,
// while still rejecting mismatches against verified local canonical/solidified
// chain state.
func TestBulkSyncHedgeDoesNotPenalizeOnUnverifiedNeighborMismatch(t *testing.T) {
	bc, srKey, srAddr := makeDPoSHedgeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	genesis := bc.CurrentBlock()
	blocks, rawByHash := buildSignedDPoSChainRange(t, genesis.Hash(), 1, 60, srKey, srAddr)

	primaryPH := newHedgeTestPeerHarness(t, h, "peer-primary-honest", 60, nil)
	hedgePH := newHedgeTestPeerHarness(t, h, "peer-hedge-honest", 60, nil)
	byzNeighborPH := newHedgeTestPeerHarness(t, h, "peer-byzantine-neighbor", 60, nil)

	targetBlk := blocks[49] // block #50 (above local head #0)
	targetID := targetBlk.ID()
	targetRaw := rawByHash[targetID.Hash]

	// Craft an unverified poisoned block #51 in blockBuffer claiming a bogus parent != #50.
	bogusParent50 := tcommon.Hash{0, 0, 0, 0, 0, 0, 0, 50, 0xba, 0xd0}
	poisonedChild51 := stubBlock(51, bogusParent50)
	poisonedChildRaw, err := proto.Marshal(poisonedChild51.Proto())
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	ss.mu.Lock()
	ss.initSessionLocked(now)
	ss.syncing.Store(true)
	psPrimary, _ := ss.addPeerStateLocked(primaryPH.peer)
	psHedge, _ := ss.addPeerStateLocked(hedgePH.peer)
	_, _ = ss.addPeerStateLocked(byzNeighborPH.peer)

	// Poison unverified neighbor state at #49 (prev) and #51 (next).
	bogusHash49 := tcommon.Hash{0, 0, 0, 0, 0, 0, 0, 49, 0xde, 0xad}
	ss.blockPath[49] = bogusHash49
	ss.blockBuffer[49] = syncdl.BufferedBlock{
		Raw:  []byte{0x01},
		Hash: bogusHash49,
		Num:  49,
		Peer: byzNeighborPH.peer,
	}
	ss.blockBuffer[51] = syncdl.BufferedBlock{
		Raw:  poisonedChildRaw,
		Hash: poisonedChild51.Hash(),
		Num:  51,
		Peer: byzNeighborPH.peer,
	}

	// Register in-flight primary + active hedge for #50.
	psPrimary.inflight = 1
	psPrimary.pending[targetID.Hash] = targetID.Num
	psPrimary.pendingIDs[targetID.Hash] = targetID
	psPrimary.requestedHashes[targetID.Hash] = targetID.Num
	ss.requested[targetID.Hash] = primaryPH.peer.ID()
	ss.blockPath[targetID.Num] = targetID.Hash

	psHedge.requestedHashes[targetID.Hash] = targetID.Num
	ss.nextHedgeID++
	hb := &syncHedgeBatch{
		id:            ss.nextHedgeID,
		sessionGen:    ss.sessionGen,
		primaryPeerID: primaryPH.peer.ID(),
		hedgePeer:     hedgePH.peer,
		hedgePeerID:   hedgePH.peer.ID(),
		plannedAt:     now.Add(-50 * time.Millisecond),
		sentAt:        now.Add(-50 * time.Millisecond),
		batchStart:    targetID.Num,
		batchEnd:      targetID.Num,
		pending:       map[tcommon.Hash]types.BlockID{targetID.Hash: targetID},
		expectedByNum: map[uint64]tcommon.Hash{
			49:           bogusHash49, // even if stale neighbor existed, must not penalize #50
			targetID.Num: targetID.Hash,
		},
	}
	ss.activeHedges[hb.id] = hb
	ss.mu.Unlock()

	// Deliver genuine signed block #50 from honest hedge peer.
	if consumed := ss.HandleBlock(hedgePH.peer, targetBlk, targetRaw); !consumed {
		t.Fatal("expected hedged block #50 to be consumed by sync")
	}

	time.Sleep(30 * time.Millisecond)
	if hedgePH.disconnected.Load() || hedgePH.peer.IsClosed() {
		t.Fatalf("honest hedge peer falsely penalized BAD_BLOCK due to poisoned unverified neighbors (code=%v)",
			hedgePH.disconnectCode)
	}
	if ss.HedgesRejected() != 0 {
		t.Fatalf("expected HedgesRejected() == 0 for valid honest hedge block, got %d", ss.HedgesRejected())
	}
	if snap := ss.PeerScheduler().Snapshot(hedgePH.peer.ID()); snap.InvalidBlocks != 0 {
		t.Fatalf("expected InvalidBlocks == 0 for honest hedge peer, got %+v", snap)
	}
	if ss.HedgesWon() != 1 {
		t.Fatalf("expected honest hedge peer to win #50 cleanly, HedgesWon=%d", ss.HedgesWon())
	}

	// Contrast: a block #1 mismatching verified local canonical genesis state MUST
	// still be penalized with BAD_BLOCK.
	badGenesisChild := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3000,
				ParentHash:     tcommon.Hash{0, 0, 0, 0, 0, 0, 0, 0, 0xee, 0xff}.Bytes(),
				TxTrieRoot:     make([]byte, tcommon.HashLength),
				WitnessAddress: srAddr.Bytes(),
			},
		},
	})
	if err := core.SignBlock(badGenesisChild, srKey); err != nil {
		t.Fatal(err)
	}
	badGenesisRaw, err := proto.Marshal(badGenesisChild.Proto())
	if err != nil {
		t.Fatal(err)
	}
	badID := badGenesisChild.ID()

	ss.mu.Lock()
	psByz := ss.peers[byzNeighborPH.peer.ID()]
	psByz.requestedHashes[badID.Hash] = 1
	psPrimary.inflight = 1
	psPrimary.pending[badID.Hash] = 1
	psPrimary.pendingIDs[badID.Hash] = badID
	ss.requested[badID.Hash] = primaryPH.peer.ID()
	ss.nextHedgeID++
	ss.activeHedges[ss.nextHedgeID] = &syncHedgeBatch{
		id:            ss.nextHedgeID,
		sessionGen:    ss.sessionGen,
		primaryPeerID: primaryPH.peer.ID(),
		hedgePeer:     byzNeighborPH.peer,
		hedgePeerID:   byzNeighborPH.peer.ID(),
		plannedAt:     now,
		sentAt:        now,
		batchStart:    1,
		batchEnd:      1,
		pending:       map[tcommon.Hash]types.BlockID{badID.Hash: badID},
		expectedByNum: map[uint64]tcommon.Hash{1: badID.Hash},
	}
	ss.mu.Unlock()

	ss.HandleBlock(byzNeighborPH.peer, badGenesisChild, badGenesisRaw)
	waitDisc := time.Now().Add(time.Second)
	for !byzNeighborPH.disconnected.Load() && time.Now().Before(waitDisc) {
		time.Sleep(10 * time.Millisecond)
	}
	if !byzNeighborPH.disconnected.Load() {
		t.Fatal("expected peer mismatching verified local genesis state to be disconnected")
	}
	byzNeighborPH.mu.Lock()
	gotReason := byzNeighborPH.disconnectCode
	byzNeighborPH.mu.Unlock()
	if gotReason != corepb.ReasonCode_BAD_BLOCK {
		t.Fatalf("disconnect reason for verified-state parent mismatch = %v, want BAD_BLOCK", gotReason)
	}
}

// TestBulkSyncAheadOfHeadPostGenesisWitnessHedgeAndOrphanedPrimaryRecovery
// covers Round-2 findings R2-P1-1 and R2-P2-1:
//   - Ahead-of-head hedged blocks signed by a post-genesis witness not yet in
//     committed genesis state (#0) must still fail BAD_BLOCK if their ECDSA
//     signature bytes are corrupted, MUST NOT falsely BAD_BLOCK honest hedge or
//     primary peers when cryptographically valid, and must keep a live primary
//     request intact.
//   - If the primary peer already disconnected before the indeterminate-witness
//     hedge response arrives (!sigVerified && !inPrimary), retiring the hedge
//     must release ss.requested[id.Hash] onto ss.retryList instead of leaking it.
func TestBulkSyncAheadOfHeadPostGenesisWitnessHedgeAndOrphanedPrimaryRecovery(t *testing.T) {
	bc, _, _ := makeDPoSHedgeTestChain(t)
	postGenesisWitnessKey, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	postGenesisWitnessAddr := crypto.PubkeyToAddress(&postGenesisWitnessKey.PublicKey)

	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)

	// Craft ahead-of-head block #50 (committed head is #0) signed by a new
	// witness created at an intermediate unexecuted block (#10).
	parent49 := tcommon.Hash{0, 0, 0, 0, 0, 0, 0, 49, 0xaa, 0xbb}
	aheadBlocks, rawByHash := buildSignedDPoSChainRange(t, parent49, 50, 2, postGenesisWitnessKey, postGenesisWitnessAddr)
	blk50 := aheadBlocks[0]
	id50 := blk50.ID()
	raw50 := rawByHash[id50.Hash]
	blk51 := aheadBlocks[1]
	id51 := blk51.ID()
	raw51 := rawByHash[id51.Hash]

	// Confirm committed head #0 indeed rejects blk50 with ErrInvalidWitness.
	if advErr := bc.VerifyAdvBlockSignature(blk50); advErr == nil {
		t.Fatal("expected committed genesis state to reject post-genesis witness before #1..#49 execute")
	}

	primaryPH := newHedgeTestPeerHarness(t, h, "peer-primary-honest", 60, nil)
	honestHedgePH := newHedgeTestPeerHarness(t, h, "peer-hedge-honest", 60, nil)
	corruptHedgePH := newHedgeTestPeerHarness(t, h, "peer-hedge-corrupt", 60, nil)
	orphanPrimaryPH := newHedgeTestPeerHarness(t, h, "peer-primary-disconnected", 60, nil)

	now := time.Now()
	ss.mu.Lock()
	ss.initSessionLocked(now)
	ss.syncing.Store(true)
	psPrimary, _ := ss.addPeerStateLocked(primaryPH.peer)
	psHonestHedge, _ := ss.addPeerStateLocked(honestHedgePH.peer)
	psCorruptHedge, _ := ss.addPeerStateLocked(corruptHedgePH.peer)
	psOrphanPrimary, _ := ss.addPeerStateLocked(orphanPrimaryPH.peer)

	// 1) Block #50 held by live primary + two hedges (one corrupted sig, one valid post-genesis witness sig).
	psPrimary.inflight = 1
	psPrimary.pending[id50.Hash] = id50.Num
	psPrimary.pendingIDs[id50.Hash] = id50
	psPrimary.requestedHashes[id50.Hash] = id50.Num
	psPrimary.batchHedgedBy = map[string]struct{}{
		honestHedgePH.peer.ID():  {},
		corruptHedgePH.peer.ID(): {},
	}
	ss.requested[id50.Hash] = primaryPH.peer.ID()
	ss.blockPath[id50.Num] = id50.Hash

	psCorruptHedge.requestedHashes[id50.Hash] = id50.Num
	ss.nextHedgeID++
	ss.activeHedges[ss.nextHedgeID] = &syncHedgeBatch{
		id:            ss.nextHedgeID,
		sessionGen:    ss.sessionGen,
		primaryPeerID: primaryPH.peer.ID(),
		hedgePeer:     corruptHedgePH.peer,
		hedgePeerID:   corruptHedgePH.peer.ID(),
		plannedAt:     now.Add(-40 * time.Millisecond),
		sentAt:        now.Add(-40 * time.Millisecond),
		batchStart:    id50.Num,
		batchEnd:      id50.Num,
		pending:       map[tcommon.Hash]types.BlockID{id50.Hash: id50},
		expectedByNum: map[uint64]tcommon.Hash{id50.Num: id50.Hash},
	}

	psHonestHedge.requestedHashes[id50.Hash] = id50.Num
	ss.nextHedgeID++
	ss.activeHedges[ss.nextHedgeID] = &syncHedgeBatch{
		id:            ss.nextHedgeID,
		sessionGen:    ss.sessionGen,
		primaryPeerID: primaryPH.peer.ID(),
		hedgePeer:     honestHedgePH.peer,
		hedgePeerID:   honestHedgePH.peer.ID(),
		plannedAt:     now.Add(-40 * time.Millisecond),
		sentAt:        now.Add(-40 * time.Millisecond),
		batchStart:    id50.Num,
		batchEnd:      id50.Num,
		pending:       map[tcommon.Hash]types.BlockID{id50.Hash: id50},
		expectedByNum: map[uint64]tcommon.Hash{id50.Num: id50.Hash},
	}

	// 2) Block #51 held by orphanPrimary + honestHedge, then orphanPrimary disconnects before hedge responds.
	psOrphanPrimary.inflight = 1
	psOrphanPrimary.pending[id51.Hash] = id51.Num
	psOrphanPrimary.pendingIDs[id51.Hash] = id51
	psOrphanPrimary.requestedHashes[id51.Hash] = id51.Num
	ss.requested[id51.Hash] = orphanPrimaryPH.peer.ID()
	ss.blockPath[id51.Num] = id51.Hash

	psHonestHedge.requestedHashes[id51.Hash] = id51.Num
	h.recordRemoteSyncFetchedHashes(honestHedgePH.peer, []tcommon.Hash{id51.Hash})
	ss.nextHedgeID++
	ss.activeHedges[ss.nextHedgeID] = &syncHedgeBatch{
		id:            ss.nextHedgeID,
		sessionGen:    ss.sessionGen,
		primaryPeerID: orphanPrimaryPH.peer.ID(),
		hedgePeer:     honestHedgePH.peer,
		hedgePeerID:   honestHedgePH.peer.ID(),
		plannedAt:     now.Add(-40 * time.Millisecond),
		sentAt:        now.Add(-40 * time.Millisecond),
		batchStart:    id51.Num,
		batchEnd:      id51.Num,
		pending:       map[tcommon.Hash]types.BlockID{id51.Hash: id51},
		expectedByNum: map[uint64]tcommon.Hash{id51.Num: id51.Hash},
	}
	// Disconnect orphanPrimary so ss.requested[id51.Hash] transfers to honestHedge without retryList.
	ss.removePeerStateLocked(orphanPrimaryPH.peer.ID(), true)
	ss.mu.Unlock()

	// A) Deterministic unrecoverable ECDSA byte (v=0xff) on ahead-of-head #50 MUST
	// always fail stateless ECDSA recovery and reject with BAD_BLOCK (100% deterministic)!
	corruptPB := proto.Clone(blk50.Proto()).(*corepb.Block)
	corruptPB.BlockHeader.WitnessSignature = append([]byte(nil), corruptPB.BlockHeader.WitnessSignature...)
	corruptPB.BlockHeader.WitnessSignature[64] = 0xff
	corruptRaw, err := proto.Marshal(corruptPB)
	if err != nil {
		t.Fatal(err)
	}
	ss.HandleBlock(corruptHedgePH.peer, types.NewBlockFromPB(corruptPB), corruptRaw)
	waitDisc := time.Now().Add(time.Second)
	for !corruptHedgePH.disconnected.Load() && time.Now().Before(waitDisc) {
		time.Sleep(10 * time.Millisecond)
	}
	if !corruptHedgePH.disconnected.Load() {
		t.Fatal("expected corrupted-ECDSA ahead-of-head hedge peer to be disconnected")
	}
	corruptHedgePH.mu.Lock()
	corruptCode := corruptHedgePH.disconnectCode
	corruptHedgePH.mu.Unlock()
	if corruptCode != corepb.ReasonCode_BAD_BLOCK {
		t.Fatalf("corrupted-ECDSA ahead-of-head disconnect reason = %v, want BAD_BLOCK", corruptCode)
	}

	// B) Valid post-genesis witness sig on ahead-of-head #50 from honestHedge MUST NOT BAD_BLOCK
	// honestHedge AND must preserve live primaryPH's pending request!
	ss.HandleBlock(honestHedgePH.peer, blk50, raw50)
	time.Sleep(30 * time.Millisecond)
	if honestHedgePH.disconnected.Load() || honestHedgePH.peer.IsClosed() {
		t.Fatalf("honest hedge peer falsely penalized BAD_BLOCK on ahead-of-head post-genesis witness (code=%v)",
			honestHedgePH.disconnectCode)
	}
	ss.mu.Lock()
	_, primaryStillHolds50 := psPrimary.pending[id50.Hash]
	_, hedgedByCleaned := psPrimary.batchHedgedBy[honestHedgePH.peer.ID()]
	ss.mu.Unlock()
	if !primaryStillHolds50 {
		t.Fatal("indeterminate ahead-of-head hedge cancelled live primary request for #50")
	}
	if hedgedByCleaned {
		t.Fatal("expected completed indeterminate hedge batch to clean primaryPS.batchHedgedBy")
	}

	// Live primary delivers #50 -> MUST NOT BAD_BLOCK primary and must stage #50 cleanly!
	ss.HandleBlock(primaryPH.peer, blk50, raw50)
	time.Sleep(30 * time.Millisecond)
	if primaryPH.disconnected.Load() || primaryPH.peer.IsClosed() {
		t.Fatalf("honest primary peer falsely penalized BAD_BLOCK on ahead-of-head post-genesis witness (code=%v)",
			primaryPH.disconnectCode)
	}
	ss.mu.Lock()
	_, buffered50 := ss.blockBuffer[50]
	_, staging50 := ss.stagingHash[id50.Hash]
	ss.mu.Unlock()
	if !buffered50 && !staging50 {
		t.Fatal("expected honest primary's ahead-of-head block #50 to be accepted into sync buffer/staging")
	}

	// C) R2-P2-1 & R4-1: Valid post-genesis witness sig on #51 from honestHedge after orphanPrimary
	// disconnected (with connection-lifetime remoteSyncFetched already recorded per java-tron #6966!)
	// MUST settle and stage #51 directly into blockBuffer/stagingHash instead of dropping it and
	// stalling on sole-peer RetryKeep!
	ss.HandleBlock(honestHedgePH.peer, blk51, raw51)
	time.Sleep(30 * time.Millisecond)
	ss.mu.Lock()
	_, hasReq51 := ss.requested[id51.Hash]
	_, buffered51 := ss.blockBuffer[51]
	_, staging51 := ss.stagingHash[id51.Hash]
	ss.mu.Unlock()
	if hasReq51 {
		t.Fatalf("R4-1: expected settled orphaned hedge block #51 to clear ss.requested[%x]", id51.Hash)
	}
	if !buffered51 && !staging51 {
		t.Fatal("R4-1: expected orphaned hedge block #51 (with no live primary left to cancel) to be staged directly into blockBuffer/staging without RetryKeep stall")
	}
	if snap := ss.PeerScheduler().Snapshot(honestHedgePH.peer.ID()); snap.VerifiedBlocks != 0 {
		t.Fatalf("R4-1: indeterminate (!sigVerified) orphaned hedge must not inflate scheduler VerifiedBlocks, got VerifiedBlocks=%d", snap.VerifiedBlocks)
	}

	// D) R3-3 rollbackUnsentHedgeReqLocked: unsent hedge rolled back after primary
	// disconnected MUST also reconcile orphaned pending hashes onto ss.retryList!
	id52 := types.BlockID{Hash: tcommon.Hash{0, 0, 0, 0, 0, 0, 0, 52, 0x12, 0x34}, Num: 52}
	ss.mu.Lock()
	ss.requested[id52.Hash] = honestHedgePH.peer.ID()
	ss.blockPath[52] = id52.Hash
	psHonestHedge.requestedHashes[id52.Hash] = 52
	ss.nextHedgeID++
	unsentHB := &syncHedgeBatch{
		id:             ss.nextHedgeID,
		sessionGen:     ss.sessionGen,
		primaryPeerID:  orphanPrimaryPH.peer.ID(),
		hedgePeer:      honestHedgePH.peer,
		hedgePeerID:    honestHedgePH.peer.ID(),
		plannedAt:      now,
		batchStart:     52,
		batchEnd:       52,
		pending:        map[tcommon.Hash]types.BlockID{id52.Hash: id52},
		addedRequested: []tcommon.Hash{id52.Hash},
	}
	ss.activeHedges[unsentHB.id] = unsentHB
	requeuedUnsent := ss.rollbackUnsentHedgeReqLocked(unsentHB, psHonestHedge)
	_, hasReq52AfterRollback := ss.requested[id52.Hash]
	ss.mu.Unlock()
	if requeuedUnsent != 1 || hasReq52AfterRollback {
		t.Fatalf("R3-3 rollbackUnsentHedgeReqLocked: requeued=%d hasReq=%v, want (1, false)",
			requeuedUnsent, hasReq52AfterRollback)
	}

	// D2) R5-2: Indeterminate hedge retires FIRST while primary is still alive
	// (preserving remoteSyncFetched per java-tron #6966), and THEN primary
	// disconnects leaving honestHedgePH as the sole surviving peer -> stashed
	// retiredIndeterminateHedges entry MUST be promoted directly into blockBuffer
	// without stranding on RetryKeep!
	parent52 := tcommon.Hash{0, 0, 0, 0, 0, 0, 0, 52, 0xcc, 0xdd}
	blk53Chain, raw53Map := buildSignedDPoSChainRange(t, parent52, 53, 1, postGenesisWitnessKey, postGenesisWitnessAddr)
	blk53 := blk53Chain[0]
	id53 := blk53.ID()
	raw53 := raw53Map[id53.Hash]
	lateDropPrimaryPH := newHedgeTestPeerHarness(t, h, "peer-primary-late-drop", 60, nil)

	ss.mu.Lock()
	ss.syncing.Store(true)
	psHonestHedge, _ = ss.addPeerStateLocked(honestHedgePH.peer)
	psLateDrop, _ := ss.addPeerStateLocked(lateDropPrimaryPH.peer)
	psLateDrop.inflight = 1
	psLateDrop.pending[id53.Hash] = id53.Num
	psLateDrop.pendingIDs[id53.Hash] = id53
	psLateDrop.requestedHashes[id53.Hash] = id53.Num
	ss.requested[id53.Hash] = lateDropPrimaryPH.peer.ID()
	ss.blockPath[id53.Num] = id53.Hash

	psHonestHedge.requestedHashes[id53.Hash] = id53.Num
	h.recordRemoteSyncFetchedHashes(honestHedgePH.peer, []tcommon.Hash{id53.Hash})
	ss.nextHedgeID++
	ss.activeHedges[ss.nextHedgeID] = &syncHedgeBatch{
		id:            ss.nextHedgeID,
		sessionGen:    ss.sessionGen,
		primaryPeerID: lateDropPrimaryPH.peer.ID(),
		hedgePeer:     honestHedgePH.peer,
		hedgePeerID:   honestHedgePH.peer.ID(),
		plannedAt:     now,
		sentAt:        now,
		batchStart:    id53.Num,
		batchEnd:      id53.Num,
		pending:       map[tcommon.Hash]types.BlockID{id53.Hash: id53},
		expectedByNum: map[uint64]tcommon.Hash{id53.Num: id53.Hash},
	}
	ss.mu.Unlock()

	// Step 1: honestHedge delivers #53 while lateDropPrimary is STILL alive -> hedge retires & stashes!
	ss.HandleBlock(honestHedgePH.peer, blk53, raw53)
	// Step 2: lateDropPrimary subsequently disconnects -> stashed #53 promotes straight to blockBuffer[53]!
	ss.mu.Lock()
	ss.removePeerStateLocked(lateDropPrimaryPH.peer.ID(), true)
	_, buffered53 := ss.blockBuffer[53]
	_, hasReq53 := ss.requested[id53.Hash]
	ss.mu.Unlock()
	if !buffered53 || hasReq53 {
		t.Fatalf("R5-2: expected stashed indeterminate hedge #53 to promote into blockBuffer on subsequent primary disconnect: buffered=%v hasReq=%v",
			buffered53, hasReq53)
	}

	// E) R3-2a & R3-2c: Direct child of genesis (#1, exactParentState == true):
	//   1) Recoverable ECDSA signature signed by wrong/post-genesis witness key -> deterministic BAD_BLOCK!
	//   2) Pre-PQ valid genesis-witness ECDSA block carrying an inert empty PqAuthSig -> accepted cleanly!
	bc2, srKey2, srAddr2 := makeDPoSHedgeTestChain(t)
	h2 := NewTronHandler(bc2, txpool.New(), nil)
	defer h2.Stop()
	ss2 := NewSyncService(bc2, h2)
	h2.SetSyncService(ss2)
	gen2 := bc2.CurrentBlock()

	// E.1) Direct child #1 claiming postGenesisWitnessAddr (not in genesis witnesses, valid recoverable ECDSA):
	wrongWitnessBlocks, wrongRawMap := buildSignedDPoSChainRange(t, gen2.Hash(), 1, 1, postGenesisWitnessKey, postGenesisWitnessAddr)
	wrongBlk1 := wrongWitnessBlocks[0]
	if _, _, _, err := ss2.verifyHedgedBlockOffLockWithSigStatus(wrongBlk1.ID(), wrongBlk1, wrongRawMap[wrongBlk1.Hash()], gen2.Hash(), true, tcommon.Hash{}, false); err == nil {
		t.Fatal("expected exactParentState direct-child #1 with unknown witness recoverable ECDSA sig to fail BAD_BLOCK")
	}

	// E.2) Pre-PQ direct child #1 signed by genesis witness srKey2 with an inert empty PqAuthSig field:
	validBlocks2, _ := buildSignedDPoSChainRange(t, gen2.Hash(), 1, 1, srKey2, srAddr2)
	inertPB := proto.Clone(validBlocks2[0].Proto()).(*corepb.Block)
	inertPB.BlockHeader.PqAuthSig = &corepb.PQAuthSig{}
	inertBlk1 := types.NewBlockFromPB(inertPB)
	inertRaw1, err := proto.Marshal(inertPB)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, sigOK, err := ss2.verifyHedgedBlockOffLockWithSigStatus(inertBlk1.ID(), inertBlk1, inertRaw1, gen2.Hash(), true, tcommon.Hash{}, false); err != nil || !sigOK {
		t.Fatalf("R3-2a: pre-PQ block with valid legacy ECDSA + inert PqAuthSig rejected: sigOK=%v err=%v", sigOK, err)
	}

	// F) R3-2b: With allow_proto_filter_num=1 and AllowPQSignatures()=false at #0:
	//   - Ahead-of-head #50 signed with a valid ML-DSA-44 PQ signature must NOT fail
	//     checkProtoFilterBlock with BAD_BLOCK (returns sigVerified=false, err=nil).
	//   - Ahead-of-head #50 with malformed PQ signature bytes MUST still fail BAD_BLOCK.
	//   - Direct-child #1 (exactParentState) with PQ signature while pre-PQ MUST fail BAD_BLOCK.
	dp2 := bc2.DynProps()
	dp2.Set("allow_proto_filter_num", 1)
	bc2.SetDynPropsCacheForTest(dp2)

	pqPub, pqPriv, err := mldsa44.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	pqPubBytes, err := pqPub.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	pqAddr, err := pq.Address(corepb.PQScheme_ML_DSA_44, pqPubBytes)
	if err != nil {
		t.Fatal(err)
	}
	makePQSignedBlock := func(num int64, parent tcommon.Hash) (*types.Block, []byte) {
		rawHdr := &corepb.BlockHeaderRaw{
			Number:         num,
			Timestamp:      num * 3000,
			ParentHash:     parent.Bytes(),
			TxTrieRoot:     make([]byte, tcommon.HashLength),
			WitnessAddress: pqAddr.Bytes(),
		}
		hdrBytes, mErr := proto.Marshal(rawHdr)
		if mErr != nil {
			t.Fatal(mErr)
		}
		digest := sha256.Sum256(hdrBytes)
		sigBytes, sErr := pqPriv.Sign(nil, digest[:], stdcrypto.Hash(0))
		if sErr != nil {
			t.Fatal(sErr)
		}
		pb := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: rawHdr,
				PqAuthSig: &corepb.PQAuthSig{
					Scheme:    corepb.PQScheme_ML_DSA_44,
					PublicKey: pqPubBytes,
					Signature: sigBytes,
				},
			},
		}
		b := types.NewBlockFromPB(pb)
		rawB, mErr := proto.Marshal(pb)
		if mErr != nil {
			t.Fatal(mErr)
		}
		return b, rawB
	}

	pqAhead50, pqAheadRaw50 := makePQSignedBlock(50, parent49)
	if _, _, sigOK, err := ss2.verifyHedgedBlockOffLockWithSigStatus(pqAhead50.ID(), pqAhead50, pqAheadRaw50, tcommon.Hash{}, false, tcommon.Hash{}, false); err != nil || sigOK {
		t.Fatalf("R3-2b: ahead-of-head valid PQ block under pre-PQ proto filter = (sigOK=%v, err=%v), want (false, nil)", sigOK, err)
	}

	pqBadPB := proto.Clone(pqAhead50.Proto()).(*corepb.Block)
	pqBadPB.BlockHeader.PqAuthSig.Signature = []byte{0xde, 0xad}
	pqBadRaw, _ := proto.Marshal(pqBadPB)
	if _, _, _, err := ss2.verifyHedgedBlockOffLockWithSigStatus(pqAhead50.ID(), types.NewBlockFromPB(pqBadPB), pqBadRaw, tcommon.Hash{}, false, tcommon.Hash{}, false); err == nil {
		t.Fatal("R3-2b: ahead-of-head malformed PQ signature must still fail BAD_BLOCK")
	}

	pqDirect1, pqDirectRaw1 := makePQSignedBlock(1, gen2.Hash())
	if _, _, _, err := ss2.verifyHedgedBlockOffLockWithSigStatus(pqDirect1.ID(), pqDirect1, pqDirectRaw1, gen2.Hash(), true, tcommon.Hash{}, false); err == nil {
		t.Fatal("R3-2b: direct-child pre-PQ block with PQAuthSig under proto filter must fail BAD_BLOCK")
	}
}

func TestHedgeTimerNoSpinAfterHalfProgressAndThrottlesPeerJoin(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	t.Cleanup(func() {
		ss.Stop()
		h.Stop()
	})

	now := time.Now()
	nowFn := func() time.Time { return now }
	ss.testNow.Store(&nowFn)
	ss.syncing.Store(true)
	ss.sessionGen = 1
	ss.fetchTimeout = 30 * time.Second

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.88:18888", false, h)
	defer peer.Close()

	bid := types.BlockID{Num: 10, Hash: tcommon.Hash{0xaa}}
	ps := &syncPeerState{
		peer:                peer,
		inflight:            1,
		pendingIDs:          map[tcommon.Hash]types.BlockID{bid.Hash: bid},
		batchRequestCount:   10,
		batchReceivedCount:  6, // >= 50% received so softDue (600ms) is bypassed while hardDue (1.2s) is in the future
		batchStartedAt:      now.Add(-800 * time.Millisecond),
		batchLastProgressAt: now.Add(-100 * time.Millisecond),
	}
	ss.mu.Lock()
	ss.peers = map[string]*syncPeerState{peer.ID(): ps}
	ss.requested = map[tcommon.Hash]string{bid.Hash: peer.ID()}

	// Sanity check: batch is NOT straggler due because >=50% received and recent progress.
	if ss.isBatchStragglerDueLocked(ps, 1, now) {
		ss.mu.Unlock()
		t.Fatal("expected batch with >=50% progress and recent progress not to be straggler-due")
	}

	// Arm hedge timer and verify it does NOT fire at 50ms (would indicate 20 Hz spin).
	ss.armHedgeTimerLocked(now)
	seqBefore := ss.hedgeSeq
	ss.mu.Unlock()

	time.Sleep(120 * time.Millisecond)

	ss.mu.Lock()
	if ss.hedgeSeq != seqBefore {
		ss.mu.Unlock()
		t.Fatalf("hedgeTimer fired prematurely during >=50%% progress window (seq %d -> %d)", seqBefore, ss.hedgeSeq)
	}
	ss.stopHedgeTimerLocked()

	// Now make batch overdue and verify onHedgeTimerBound throttles lastPeerJoinAttempt.
	ps.batchLastProgressAt = now.Add(-10 * time.Second)
	ps.batchStartedAt = now.Add(-10 * time.Second)
	ss.lastPeerJoinAttempt = now
	seq := ss.hedgeSeq + 1
	ss.hedgeSeq = seq
	ss.mu.Unlock()

	// Call onHedgeTimerBound immediately: lastPeerJoinAttempt was just set to now,
	// so peer-join must remain throttled (lastPeerJoinAttempt unchanged).
	now2 := now.Add(100 * time.Millisecond)
	now2Fn := func() time.Time { return now2 }
	ss.testNow.Store(&now2Fn)
	ss.onHedgeTimerBound(ss.sessionGen, seq)

	ss.mu.Lock()
	gotJoinAt := ss.lastPeerJoinAttempt
	ss.stopHedgeTimerLocked()
	ss.mu.Unlock()
	if !gotJoinAt.Equal(now) {
		t.Fatalf("onHedgeTimerBound bypassed peerJoinAttemptInterval throttle: lastPeerJoinAttempt=%v, want %v", gotJoinAt, now)
	}
}

func TestWedgedUnlinkedForkBlockRecoversAfterSettledDrain(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	t.Cleanup(func() {
		ss.Stop()
		h.Stop()
	})

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.99:18888", false, h)
	defer peer.Close()

	unlinkedHash := tcommon.Hash{0xde, 0xad}
	ss.mu.Lock()
	ss.ensureSessionMapsLocked()
	ss.syncing.Store(true)
	ss.sessionGen = 1
	ss.peers[peer.ID()] = &syncPeerState{
		peer:             peer,
		lastInventoryNum: 50,
	}
	ss.blockBuffer[5] = syncdl.BufferedBlock{
		Num:  5,
		Hash: unlinkedHash,
	}
	ss.bufferedHash[unlinkedHash] = struct{}{}
	ss.importingHash = map[tcommon.Hash]uint64{unlinkedHash: 5}

	// Outside the drain goroutine (isDraining == false), active importingHash
	// must block wedged detection.
	if ss.isWedgedIdleSessionLocked(false, 0) {
		ss.mu.Unlock()
		t.Fatal("expected non-drain caller to reject wedged check while importingHash is populated")
	}

	// On the settled drain path (ss.draining == true), recovery at
	// drainBufferedBlocksOnce (before defer releaseImportingBlocksForDrain)
	// must NOT be blocked by importingHash.
	ss.drainMu.Lock()
	ss.draining = true
	ss.drainMu.Unlock()
	if !ss.isWedgedIdleSessionLocked(false, 0) {
		ss.drainMu.Lock()
		ss.draining = false
		ss.drainMu.Unlock()
		ss.mu.Unlock()
		t.Fatal("settled drain with unlinked block in importingHash was wrongly blocked from wedged recovery")
	}
	ss.mu.Unlock()

	ss.resetIfWedgedIdleSession()

	ss.drainMu.Lock()
	ss.draining = false
	ss.drainMu.Unlock()

	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.syncing.Load() || len(ss.blockBuffer) != 0 {
		t.Fatalf("expected wedged session to reset cleanly, syncing=%v buf=%d",
			ss.syncing.Load(), len(ss.blockBuffer))
	}
	// doReset deliberately leaves importingHash to drainBufferedBlocksOnce's defer.
	if len(ss.importingHash) != 1 {
		t.Fatalf("expected doReset to preserve drain-owned importingHash until defer release, got %d", len(ss.importingHash))
	}
}
