package net

import (
	"encoding/binary"
	"strings"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/version"
	"google.golang.org/protobuf/proto"
)

func protocolTestPeer(t *testing.T, h *TronHandler, id string) *peerState {
	t.Helper()
	peer, closePeer := testPeer(t, id)
	t.Cleanup(closePeer)
	ps := &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()
	return ps
}

func hookPeerQueue(t *testing.T, fn func(*p2p.Peer, byte, []byte) bool) {
	t.Helper()
	prev := testPeerTrySendHook.Swap(&fn)
	t.Cleanup(func() { testPeerTrySendHook.Store(prev) })
}

func TestHelloExchangedHeadAndNetworkIdentity(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	peer, closePeer := testPeer(t, "hello")
	defer closePeer()
	msg := h.buildHello()
	if msg.NodeType != 0 || msg.LowestBlockNum != 0 || string(msg.CodeVersion) != version.NetworkProtocolVersion(false) {
		t.Fatalf("full node HELLO %v", msg)
	}
	encoded, _ := proto.Marshal(msg)
	h.OnPeerConnected(peer)
	if err := bc.InsertBlock(stubBlock(1, bc.CurrentBlock().Hash())); err != nil {
		t.Fatal(err)
	}
	h.handleHello(peer, encoded)
	ps := h.lookupPeerState(peer)
	if ps == nil || ps.connState != peerStateHandshaked || ps.needSyncFromUs || !ps.sentHello || ps.sentHelloHeadID.Hash != bc.GetBlockByNumber(0).Hash() {
		t.Fatalf("changed exchanged head, reason %s", peer.DisconnectCause())
	}
	h.genesisID.Hash = params.NileGenesisHash
	if got := string(h.buildHello().CodeVersion); got != version.NetworkProtocolVersion(true) {
		t.Fatalf("Nile version %s", got)
	}
}

func TestHelloRequiredFieldsAndSolidGenesis(t *testing.T) {
	h := NewTronHandler(makeTestChain(t), txpool.New(), nil)
	for name, alter := range map[string]func(*corepb.HelloMessage){
		"no head":     func(m *corepb.HelloMessage) { m.HeadBlockId = nil },
		"no solid":    func(m *corepb.HelloMessage) { m.SolidBlockId = nil },
		"no genesis":  func(m *corepb.HelloMessage) { m.GenesisBlockId = nil },
		"wrong solid": func(m *corepb.HelloMessage) { m.SolidBlockId.Hash = make([]byte, 32) },
		"oversize":    func(m *corepb.HelloMessage) { m.CodeVersion = make([]byte, 200) },
	} {
		t.Run(name, func(t *testing.T) {
			peer, closePeer := testPeer(t, name)
			defer closePeer()
			h.OnPeerConnected(peer)
			msg := h.buildHello()
			alter(msg)
			b, _ := proto.Marshal(msg)
			h.handleHello(peer, b)
			if peer.DisconnectCause() == "" || h.lookupPeerState(peer).connState == peerStateHandshaked {
				t.Fatal("accepted invalid HELLO")
			}
		})
	}
}

func TestSyncCooldownAndDisconnectPermits(t *testing.T) {
	h := NewTronHandler(makeTestChain(t), txpool.New(), nil)
	ps := protocolTestPeer(t, h, "sole")
	now := time.Now()
	_, count, wait := h.recordSyncTimeout(ps.peer, 1, now, 2001)
	if count != 1 || ps.canSendFreshSyncChainLocked(1, now) || !ps.canSendFreshSyncChainLocked(1, now.Add(wait+time.Second)) {
		t.Fatal("unanswered probe locked out sole peer")
	}
	if !ps.rl.Allow(p2p.MsgDisconnect) || !ps.rl.Allow(p2p.MsgDisconnect) {
		t.Fatal("missing initial SmoothBursty permits")
	}
	ps.lastRateLimitSummaryNanos.Store(now.UnixNano())
	h.OnMessage(ps.peer, p2p.MsgDisconnect, nil)
	if ps.rateLimitDrops.Load() != 1 || ps.peer.IsClosed() {
		t.Fatal("disconnect bypassed limiter")
	}
}

func TestAdvStrictlyLowerKeepsEqualHeightCheatDetection(t *testing.T) {
	bc := makeTestChain(t)
	bs := NewBroadcastService(nil)
	h := NewTronHandler(bc, txpool.New(), bs)
	ps := protocolTestPeer(t, h, "adv")
	deliver := func(n int64, parent tcommon.Hash, dt int64) *types.Block {
		t.Helper()
		pb := stubBlock(n, parent).Proto()
		pb.BlockHeader.RawData.WitnessAddress = tcommon.Address{0x41, 2}.Bytes()
		pb.BlockHeader.RawData.Timestamp += dt
		b := types.NewBlockFromPB(pb)
		ps.recordAdvRequestForType(corepb.Inventory_BLOCK, b.Hash(), time.Now())
		if !h.handleBlock(ps.peer, rawOf(t, b)) {
			t.Fatalf("rejected #%d %s", n, ps.peer.DisconnectCause())
		}
		return b
	}
	genesis := bc.CurrentBlock().Hash()
	first := deliver(1, genesis, 0)
	deliver(1, genesis, 1)
	if h.cheatDetector.CheatEventCount() != 1 {
		t.Fatal("equal-height competing block skipped cheat detection")
	}
	deliver(2, first.Hash(), 0)
	if bc.CurrentBlock().Number() != 2 {
		t.Fatal("fixture did not advance head")
	}
	low := deliver(1, genesis, 2)
	if bc.HasBlockInKhaosDB(low.Hash()) || bs.GetCachedBlock(low.Hash()) != nil || h.cheatDetector.CheatEventCount() != 1 {
		t.Fatal("low block admitted or broadcast")
	}
}

func TestSyncReceiptSettlesAdvAndRejectsUnsolicited(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ps := protocolTestPeer(t, h, "sync")
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	b := stubBlock(1, bc.CurrentBlock().Hash())
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, b.Hash(), time.Now())
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	sp, _ := ss.addPeerStateLocked(ps.peer)
	markPendingLocked(ss, sp, b.ID())
	ss.mu.Unlock()
	futurePB := stubBlock(2, b.Hash()).Proto()
	futurePB.BlockHeader.RawData.Timestamp = time.Now().Add(time.Hour).UnixMilli()
	if consumed, err := ss.HandleRawBlockChecked(ps.peer, rawOf(t, types.NewBlockFromPB(futurePB))); err == nil || consumed {
		t.Fatal("future sync block accepted")
	}
	if !h.handleBlock(ps.peer, rawOf(t, b)) || ps.hasAdvRequestForType(corepb.Inventory_BLOCK, b.Hash()) {
		t.Fatal("sync left a stale ADV timer")
	}
	if h.handleBlock(ps.peer, rawOf(t, stubBlock(3, stubBlock(2, b.Hash()).Hash()))) || !strings.Contains(ps.peer.DisconnectCause(), "BAD_PROTOCOL") {
		t.Fatalf("unsolicited response %q", ps.peer.DisconnectCause())
	}
}

func TestTxFetchTailOwnershipAndDisconnect(t *testing.T) {
	h := NewTronHandler(makeTestChain(t), txpool.New(), nil)
	a := protocolTestPeer(t, h, "a")
	b := protocolTestPeer(t, h, "b")
	var ids []tcommon.Hash
	for i := 1; i <= maxTrxFetchPerPeer+1; i++ {
		var id tcommon.Hash
		binary.BigEndian.PutUint64(id[24:], uint64(i))
		ids = append(ids, id)
	}
	var sizes []int
	hookPeerQueue(t, func(_ *p2p.Peer, code byte, payload []byte) bool {
		if code == p2p.MsgFetchInvData {
			var inv corepb.Inventory
			if err := proto.Unmarshal(payload, &inv); err != nil {
				t.Fatal(err)
			}
			sizes = append(sizes, len(inv.Ids))
		}
		return true
	})
	inv := &corepb.Inventory{Type: corepb.Inventory_TRX}
	for i := range ids {
		inv.Ids = append(inv.Ids, ids[i][:])
	}
	payload, _ := proto.Marshal(inv)
	if !h.handleInventory(a.peer, a, payload) {
		t.Fatal("valid large inventory rejected")
	}
	h.queueTxFetches(a, nil)
	if len(sizes) != 2 || sizes[0] != maxTrxFetchPerPeer || sizes[1] != 1 {
		t.Fatalf("fetch sizes %v", sizes)
	}
	h.clearAdvFetchingIfOwner(ids[0], b.peer)
	if h.reserveAdvFetchForPeerInstance(ids[0], b.peer, time.Now()) {
		t.Fatal("lost primary ownership")
	}
	b.recordAdvReceive(corepb.Inventory_TRX, ids[0])
	h.OnPeerDisconnected(a.peer)
	if !b.hasAdvRequestForType(corepb.Inventory_TRX, ids[0]) {
		t.Fatal("alternate advertiser not tried")
	}
}

func TestRejectedQueuePreservesSpreadAndRollsBackTx(t *testing.T) {
	bc := makeTestChain(t)
	bs := NewBroadcastService(nil)
	h := NewTronHandler(bc, txpool.New(), bs)
	ps := protocolTestPeer(t, h, "queue")
	bs.SetPeersFunc(func() []*p2p.Peer { return []*p2p.Peer{ps.peer} })
	var sends int
	hookPeerQueue(t, func(_ *p2p.Peer, _ byte, _ []byte) bool { sends++; return false })
	tx := tcommon.Hash{4}
	ps.recordAdvReceive(corepb.Inventory_TRX, tx)
	h.retryPoisonedTxFromAlternatePeer(nil, tx)
	if ps.hasAdvRequestForType(corepb.Inventory_TRX, tx) || sends != 1 {
		t.Fatal("failed tx send retained request")
	}
	old := bc.CurrentBlock().Hash()
	hashes := []tcommon.Hash{old}
	for i := 1; i < 2*advSpreadMaxSize; i++ {
		var id tcommon.Hash
		binary.BigEndian.PutUint64(id[24:], uint64(i))
		hashes = append(hashes, id)
	}
	ps.recordAdvSpread(corepb.Inventory_BLOCK, hashes)
	bs.BroadcastBlockImmediate(stubBlock(1, old))
	if sends != 2 || !ps.hasAdvSpread(corepb.Inventory_BLOCK, old) {
		t.Fatalf("failed INV evicted older generation, sends %d", sends)
	}
	request, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{old[:]}})
	if h.handleFetchInvData(ps.peer, ps, request) || !ps.hasAdvSpread(corepb.Inventory_BLOCK, old) || !strings.Contains(ps.peer.DisconnectCause(), "FETCH_FAIL") {
		t.Fatalf("failed response consumed offer %s", ps.peer.DisconnectCause())
	}
	bs.Stop()
	bs.BroadcastBlockImmediate(stubBlock(2, old))
	if bs.enqueue(corepb.Inventory_BLOCK, tx, nil) || sends != 3 {
		t.Fatalf("broadcast after Stop, sends=%d", sends)
	}
}

func TestFetchAdvertisedTransactionFromChain(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ps := protocolTestPeer(t, h, "canonical")
	tx := makeSignedTransferTx(time.Now().UnixMilli())
	pb := stubBlock(1, bc.CurrentBlock().Hash()).Proto()
	pb.Transactions = []*corepb.Transaction{tx.Proto()}
	block := types.NewBlockFromPB(pb)
	hash := tx.Hash()
	if err := rawdb.WriteBlock(bc.DB(), block); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionLocation(bc.DB(), hash[:], block.Number(), 0); err != nil {
		t.Fatal(err)
	}
	ps.recordAdvSpread(corepb.Inventory_TRX, []tcommon.Hash{hash})
	var served bool
	hookPeerQueue(t, func(_ *p2p.Peer, code byte, payload []byte) bool {
		var response corepb.Transactions
		if code == p2p.MsgTrxs && proto.Unmarshal(payload, &response) == nil && len(response.Transactions) == 1 {
			served = types.NewTransactionFromPB(response.Transactions[0]).Hash() == hash
		}
		return true
	})
	msg, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_TRX, Ids: [][]byte{hash[:]}})
	if !h.handleFetchInvData(ps.peer, ps, msg) || !served || ps.hasAdvSpread(corepb.Inventory_TRX, hash) {
		t.Fatalf("transaction fallback failed %s", ps.peer.DisconnectCause())
	}
}

func TestProtocolDisconnectReasonsAndPbftOwnership(t *testing.T) {
	_, bc := makePbftHandlerForTest(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	for _, tc := range []struct {
		name   string
		code   byte
		reason corepb.ReasonCode
	}{
		{"unknown", 0x7e, corepb.ReasonCode_NO_SUCH_MESSAGE},
		{"bad locator", p2p.MsgSyncBlockChain, corepb.ReasonCode_BAD_PROTOCOL},
		{"bad PBFT", p2p.MsgPbftMsg, corepb.ReasonCode_BAD_PROTOCOL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ps := protocolTestPeer(t, h, tc.name)
			h.OnMessage(ps.peer, tc.code, nil)
			if !ps.closing.Load() || !strings.Contains(ps.peer.DisconnectCause(), tc.reason.String()) {
				t.Fatalf("disconnect %q want %s", ps.peer.DisconnectCause(), tc.reason)
			}
		})
	}
}
