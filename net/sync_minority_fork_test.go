package net

import (
	"fmt"
	gnet "net"
	"sync/atomic"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func stubForkBlock(num int64, parent tcommon.Hash, tsOffset int64) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     num,
				Timestamp:  num*3000 + tsOffset,
				ParentHash: parent[:],
			},
			WitnessSignature: make([]byte, 65),
		},
	})
}

func testChainInventoryPayloadFromBlocks(t *testing.T, remain int64, blocks ...*types.Block) []byte {
	t.Helper()
	ids := make([]*corepb.ChainInventory_BlockId, 0, len(blocks))
	for _, b := range blocks {
		h := b.Hash()
		ids = append(ids, &corepb.ChainInventory_BlockId{
			Hash:   h[:],
			Number: int64(b.Number()),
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

// TestSyncMinorityForkReorgWithAsyncCommitDepth4 reproduces the live 4-SR cold
// startup minority-fork race: local node is on minority branch 0->1B->2B->3B
// with deep async commit (depth=4), starts sync against a peer at 4A (LCA=0),
// and receives blocks 1A, 2A, 3A, 4A back-to-back. Before the fix, either:
//   - EmptyDrain after eager deep-session Finish() falsely declared block #4A
//     wedged and wiped the session, or
//   - drainSyncForkBlocks() raced the async triggerForkBlockDrain goroutine
//     mid-InsertBlock(1A), observed admitted==0, and called
//     resetIfWedgedIdleSession() -> clear(forkBlocks).
func TestSyncMinorityForkReorgWithAsyncCommitDepth4(t *testing.T) {
	t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", "4")
	for iter := 0; iter < 15; iter++ {
		bc := makeTestChain(t)
		bc.SetAsyncCommit(true)
		if got := bc.PipelinedCommitDepth(); got != 4 {
			t.Fatalf("iter %d PipelinedCommitDepth = %d, want 4", iter, got)
		}
		genesis := bc.CurrentBlock()

		// Build minority branch B (1B -> 2B -> 3B) and insert into bc.
		b1 := stubForkBlock(1, genesis.Hash(), 100)
		b2 := stubForkBlock(2, b1.Hash(), 100)
		b3 := stubForkBlock(3, b2.Hash(), 100)
		for _, blk := range []*types.Block{b1, b2, b3} {
			if err := bc.InsertBlock(blk); err != nil {
				t.Fatalf("iter %d insert minority block #%d: %v", iter, blk.Number(), err)
			}
		}

		// Build competing longer branch A (1A -> 2A -> 3A -> 4A), LCA = genesis.
		a1 := stubForkBlock(1, genesis.Hash(), 200)
		a2 := stubForkBlock(2, a1.Hash(), 200)
		a3 := stubForkBlock(3, a2.Hash(), 200)
		a4 := stubForkBlock(4, a3.Hash(), 200)

		h := NewTronHandler(bc, nil, nil)
		ss := NewSyncService(bc, h)
		h.SetSyncService(ss)
		ss.Start()

		var completions atomic.Int32
		ss.AddSyncCompleteHook(func() { completions.Add(1) })

		c1, c2 := gnet.Pipe()
		peer := p2p.NewPeer(c1, fmt.Sprintf("198.51.100.%d:18888", 10+iter), false, h)
		peer.Start()

		h.mu.Lock()
		h.peers[peer.ID()] = &peerState{
			peer:      peer,
			connState: peerStateHandshaked,
			rl:        p2p.NewRateLimiter(),
			headNum:   4,
		}
		h.mu.Unlock()

		// Start sync session and answer with CHAIN_INVENTORY [0, 1A, 2A, 3A, 4A].
		ss.StartSyncWithReason(peer, "unlinked-block")
		code, _, ok := readAppFrameFromPipe(t, c2)
		if !ok || code != p2p.MsgSyncBlockChain {
			t.Fatalf("iter %d: expected MsgSyncBlockChain, ok=%v code=%#x", iter, ok, code)
		}
		invPayload := testChainInventoryPayloadFromBlocks(t, 0, genesis, a1, a2, a3, a4)
		ss.HandleChainInventory(peer, invPayload)

		// Expect FETCH_INV_DATA for [1A, 2A, 3A, 4A].
		code, fetchPayload, ok := readAppFrameFromPipe(t, c2)
		if !ok || code != p2p.MsgFetchInvData {
			t.Fatalf("iter %d: expected MsgFetchInvData, ok=%v code=%#x", iter, ok, code)
		}
		var fetchInv corepb.Inventory
		if err := proto.Unmarshal(fetchPayload, &fetchInv); err != nil {
			t.Fatalf("iter %d: unmarshal FETCH_INV_DATA: %v", iter, err)
		}
		if len(fetchInv.Ids) != 4 {
			t.Fatalf("iter %d: FETCH_INV_DATA len = %d, want 4", iter, len(fetchInv.Ids))
		}

		// Deliver 1A, 2A, 3A, 4A back-to-back exactly as java-tron writes them.
		for _, blk := range []*types.Block{a1, a2, a3, a4} {
			if consumed := ss.HandleRawBlock(peer, rawOf(t, blk)); !consumed {
				t.Fatalf("iter %d: HandleRawBlock(#%d) returned false", iter, blk.Number())
			}
		}

		// Local node must reorg to 4A without resetting as wedged, then send a
		// follow-up SYNC_BLOCK_CHAIN confirmation (replying 1-ID [4A] finishes sync).
		if !waitUntil(5*time.Second, func() bool {
			head := bc.CurrentBlock()
			return head != nil && head.Number() == 4 && head.Hash() == a4.Hash()
		}) {
			head := bc.CurrentBlock()
			t.Fatalf("iter %d: failed to reorg to majority fork 4A: head=%d hash=%x want=%x syncing=%v paused=%v",
				iter, head.Number(), head.Hash(), a4.Hash(), ss.IsSyncing(), ss.IsPaused())
		}
		if ss.IsSyncing() {
			// Clear the 400ms minSyncChainRequestInterval so the confirmation
			// SYNC_BLOCK_CHAIN dispatches immediately if it is still queued.
			code, _, ok = readAppFrameFromPipe(t, c2)
			if !ok || code != p2p.MsgSyncBlockChain {
				t.Fatalf("iter %d: expected confirmation MsgSyncBlockChain, ok=%v code=%#x", iter, ok, code)
			}
			ss.HandleChainInventory(peer, testChainInventoryPayloadFromBlocks(t, 0, a4))
		}

		if !waitUntil(5*time.Second, func() bool {
			return !ss.IsSyncing()
		}) {
			t.Fatalf("iter %d: sync did not complete after 1-ID confirmation: syncing=%v paused=%v completions=%d",
				iter, ss.IsSyncing(), ss.IsPaused(), completions.Load())
		}
		if ss.IsPaused() {
			t.Fatalf("iter %d: sync entered sticky pause during minority-fork reorg", iter)
		}
		if completions.Load() != 1 {
			t.Fatalf("iter %d: sync complete hooks = %d, want 1 (session must not wedge-reset)", iter, completions.Load())
		}

		peer.Stop()
		_ = c1.Close()
		_ = c2.Close()
		ss.Stop()
		h.Stop()
	}
}

// TestSendSyncChainProbeAdoptsDivergentInventory verifies that when an idle
// node on a minority fork sends a SendSyncChainProbe (e.g. via
// SendPendingSyncAcks) and the peer replies with a competing/longer
// CHAIN_INVENTORY, HandleChainInventory adopts that inventory directly into a
// sync session, sends FETCH_INV_DATA (with zero illegal extra SYNC_BLOCK_CHAIN
// frames), and reorgs onto the majority branch.
func TestSendSyncChainProbeAdoptsDivergentInventory(t *testing.T) {
	t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", "4")
	bc := makeTestChain(t)
	bc.SetAsyncCommit(true)
	if got := bc.PipelinedCommitDepth(); got != 4 {
		t.Fatalf("PipelinedCommitDepth = %d, want 4", got)
	}
	genesis := bc.CurrentBlock()

	// Minority branch B: 1B..5B.
	prevB := genesis.Hash()
	for i := int64(1); i <= 5; i++ {
		b := stubForkBlock(i, prevB, 100)
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("insert minority block #%d: %v", i, err)
		}
		prevB = b.Hash()
	}

	// Competing longer majority branch A: 1A..6A (LCA = genesis).
	branchA := make([]*types.Block, 0, 6)
	prevA := genesis.Hash()
	for i := int64(1); i <= 6; i++ {
		a := stubForkBlock(i, prevA, 200)
		branchA = append(branchA, a)
		prevA = a.Hash()
	}

	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	ss.Start()
	defer func() {
		ss.Stop()
		h.Stop()
	}()

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.77:18888", false, h)
	peer.Start()
	defer peer.Stop()

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:            peer,
		connState:       peerStateHandshaked,
		rl:              p2p.NewRateLimiter(),
		headNum:         5,
		peerSawUsBehind: true,
	}
	h.pendingSyncAckCount.Store(1)
	h.mu.Unlock()

	// Send out-of-session probe; verify peer receives SYNC_BLOCK_CHAIN.
	ss.SendSyncChainProbe(peer, types.BlockID{Num: 5})
	code, _, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgSyncBlockChain {
		t.Fatalf("expected MsgSyncBlockChain probe, ok=%v code=%#x", ok, code)
	}

	// Peer replies with competing/longer CHAIN_INVENTORY [0, 1A..6A], remain=0.
	invBlocks := append([]*types.Block{genesis}, branchA...)
	ss.HandleChainInventory(peer, testChainInventoryPayloadFromBlocks(t, 0, invBlocks...))

	// Adopted probe session must send FETCH_INV_DATA (never another SYNC_BLOCK_CHAIN).
	code, fetchPayload, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgFetchInvData {
		t.Fatalf("expected MsgFetchInvData after divergent probe reply, ok=%v code=%#x", ok, code)
	}
	var fetchInv corepb.Inventory
	if err := proto.Unmarshal(fetchPayload, &fetchInv); err != nil {
		t.Fatalf("unmarshal FETCH_INV_DATA: %v", err)
	}
	if len(fetchInv.Ids) != len(branchA) {
		t.Fatalf("FETCH_INV_DATA len = %d, want %d", len(fetchInv.Ids), len(branchA))
	}

	for _, blk := range branchA {
		if consumed := ss.HandleRawBlock(peer, rawOf(t, blk)); !consumed {
			t.Fatalf("HandleRawBlock(#%d) returned false", blk.Number())
		}
	}

	wantHead := branchA[len(branchA)-1]
	if !waitUntil(5*time.Second, func() bool {
		head := bc.CurrentBlock()
		return head != nil && head.Number() == wantHead.Number() && head.Hash() == wantHead.Hash()
	}) {
		head := bc.CurrentBlock()
		t.Fatalf("probe-adopted sync did not reorg to 6A: head=%d hash=%x want=%x syncing=%v paused=%v",
			head.Number(), head.Hash(), wantHead.Hash(), ss.IsSyncing(), ss.IsPaused())
	}
	if ss.IsSyncing() {
		code, _, ok = readAppFrameFromPipe(t, c2)
		if !ok || code != p2p.MsgSyncBlockChain {
			t.Fatalf("expected confirmation MsgSyncBlockChain after 6A reorg, ok=%v code=%#x", ok, code)
		}
		ss.HandleChainInventory(peer, testChainInventoryPayloadFromBlocks(t, 0, wantHead))
	}
	if !waitUntil(5*time.Second, func() bool {
		return !ss.IsSyncing()
	}) {
		t.Fatalf("probe-adopted sync did not finish after 1-ID confirmation: syncing=%v paused=%v",
			ss.IsSyncing(), ss.IsPaused())
	}
}

// TestShouldStartHelloSyncIgnoresPeerSawUsBehind verifies that peers holding
// needSyncFromUs=true for us (tracked as peerSawUsBehind=true) are not counted
// as active live-INV gossip peers when deciding whether to start Hello sync for
// a 1-block-ahead peer.
func TestShouldStartHelloSyncIgnoresPeerSawUsBehind(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 4; i++ {
		if err := bc.InsertBlock(stubForkBlock(i, bc.CurrentBlock().Hash(), 100)); err != nil {
			t.Fatalf("insert block #%d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	defer h.Stop()

	p1, close1 := testPeer(t, "198.51.100.1:18888")
	defer close1()
	p2, close2 := testPeer(t, "198.51.100.2:18888")
	defer close2()
	pNew, closeNew := testPeer(t, "198.51.100.3:18888")
	defer closeNew()

	h.mu.Lock()
	h.peers[p1.ID()] = &peerState{peer: p1, connState: peerStateHandshaked, peerSawUsBehind: true}
	h.peers[p2.ID()] = &peerState{peer: p2, connState: peerStateHandshaked, peerSawUsBehind: true}
	h.peers[pNew.ID()] = &peerState{peer: pNew, connState: peerStateHandshaked}
	h.mu.Unlock()

	if !h.shouldStartHelloSync(pNew, 5, 4, time.Now()) {
		t.Fatal("shouldStartHelloSync returned false when all other peers have peerSawUsBehind=true")
	}

	// Once two other peers are actively gossiping (peerSawUsBehind=false),
	// a 1-block gap at a freshly advancing tip can skip full Hello sync.
	h.mu.Lock()
	h.peers[p1.ID()].peerSawUsBehind = false
	h.peers[p2.ID()].peerSawUsBehind = false
	h.mu.Unlock()

	if h.shouldStartHelloSync(pNew, 5, 4, time.Now()) {
		t.Fatal("shouldStartHelloSync returned true despite 2 healthy gossiping peers at freshly advancing tip")
	}
}
