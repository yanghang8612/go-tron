package net

import (
	"errors"
	stdnet "net"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestHelloAndSyncRespectBlockExpiryLowestBlockNum(t *testing.T) {
	bc := makeTestChain(t)
	for i := uint64(1); i <= 5; i++ {
		parent := bc.CurrentBlock()
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     int64(i),
					Timestamp:  int64(i) * 3000,
					ParentHash: parent.Hash().Bytes(),
				},
			},
		})
		if err := bc.InsertBlockWithoutVerify(block); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}

	b0, _ := bc.BlockIDByNumber(0)
	b2, _ := bc.BlockIDByNumber(2)
	b3, _ := bc.BlockIDByNumber(3)
	b5, _ := bc.BlockIDByNumber(5)

	if err := rawdb.WriteStageProgressWithHash(bc.DB(), rawdb.StageChainBlockExpiry, 3, b3.Hash); err != nil {
		t.Fatalf("write StageChainBlockExpiry: %v", err)
	}
	if got := bc.LowestBlockNum(); got != 3 {
		t.Fatalf("bc.LowestBlockNum() = %d, want 3", got)
	}

	handler := NewTronHandler(bc, nil, nil)
	hello := handler.buildHello()
	if hello.NodeType != 1 || hello.LowestBlockNum != 3 {
		t.Fatalf("buildHello().LowestBlockNum = %d, want 3", hello.LowestBlockNum)
	}

	ss := NewSyncService(bc, handler)
	c1, c2 := stdnet.Pipe()
	peer := p2p.NewPeer(c1, "peer-expiry-test", false, handler)
	peer.Start()
	defer peer.Stop()
	defer c2.Close()

	handler.mu.Lock()
	handler.peers[peer.ID()] = &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	handler.mu.Unlock()

	// 1) Peer whose common block #2 is strictly below LowestBlockNum=3 must be rejected.
	reqBelowExpiry, _ := proto.Marshal(&corepb.BlockInventory{
		Type: corepb.BlockInventory_SYNC,
		Ids: []*corepb.BlockInventory_BlockId{
			{Hash: b0.Hash[:], Number: 0},
			{Hash: b2.Hash[:], Number: 2},
		},
	})
	if err := ss.HandleSyncBlockChain(peer, reqBelowExpiry); err == nil || !errors.Is(err, ErrSyncBelowLowestBlock) {
		t.Fatalf("HandleSyncBlockChain below LowestBlockNum=3 err = %v, want ErrSyncBelowLowestBlock", err)
	}

	// 2) Peer whose common block #3 is at LowestBlockNum=3 must succeed and receive [3, 4, 5].
	reqAtExpiry, _ := proto.Marshal(&corepb.BlockInventory{
		Type: corepb.BlockInventory_SYNC,
		Ids: []*corepb.BlockInventory_BlockId{
			{Hash: b0.Hash[:], Number: 0},
			{Hash: b3.Hash[:], Number: 3},
		},
	})
	if err := ss.HandleSyncBlockChain(peer, reqAtExpiry); err != nil {
		t.Fatalf("HandleSyncBlockChain at LowestBlockNum=3 failed: %v", err)
	}
	_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	body, err := p2p.ReadFrameBody(c2)
	if err != nil {
		t.Fatalf("read response frame: %v", err)
	}
	code, payload, err := p2p.UnwrapPostHandshake(body)
	if err != nil || code != p2p.MsgChainInventory {
		t.Fatalf("unexpected response code=%#x err=%v", code, err)
	}
	var inv corepb.ChainInventory
	if err := proto.Unmarshal(payload, &inv); err != nil {
		t.Fatalf("unmarshal ChainInventory: %v", err)
	}
	if len(inv.Ids) != 3 || inv.Ids[0].Number != 3 || inv.Ids[2].Number != 5 || tcommon.BytesToHash(inv.Ids[2].Hash) != b5.Hash {
		t.Fatalf("ChainInventory = %+v, want [3,4,5]", inv.Ids)
	}
}

func readExpiryDisconnectReason(t *testing.T, conn stdnet.Conn) corepb.ReasonCode {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		body, err := p2p.ReadFrameBody(conn)
		if err != nil {
			t.Fatalf("read disconnect frame: %v", err)
		}
		code, payload, err := p2p.UnwrapPostHandshake(body)
		if err != nil {
			t.Fatalf("unwrap frame: %v", err)
		}
		if code == p2p.MsgHello {
			continue
		}
		if code != p2p.MsgDisconnect {
			t.Fatalf("expected MsgDisconnect, got code=%#x", code)
		}
		var msg corepb.DisconnectMessage
		if err := proto.Unmarshal(payload, &msg); err != nil {
			t.Fatalf("unmarshal DisconnectMessage: %v", err)
		}
		return msg.Reason
	}
}

func TestPrunedServerDisconnectsWithLightNodeSyncFail(t *testing.T) {
	bc := makeChainWithBlocks(t, 10)
	b0, _ := bc.BlockIDByNumber(0)
	b2, _ := bc.BlockIDByNumber(2)
	b5, _ := bc.BlockIDByNumber(5)
	if err := rawdb.WriteStageProgressWithHash(bc.DB(), rawdb.StageChainBlockExpiry, 5, b5.Hash); err != nil {
		t.Fatalf("write StageChainBlockExpiry: %v", err)
	}

	handler := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, handler)
	handler.SetSyncService(ss)

	// Case 1: SYNC_BLOCK_CHAIN with commonNum=2 < lowest=5 -> ReasonCode_LIGHT_NODE_SYNC_FAIL.
	c1, c2 := stdnet.Pipe()
	peer := p2p.NewPeer(c1, "peer-below-lowest", false, handler)
	peer.Start()
	defer peer.Stop()
	defer c2.Close()

	handler.mu.Lock()
	handler.peers[peer.ID()] = &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	handler.mu.Unlock()

	req, _ := proto.Marshal(&corepb.BlockInventory{
		Type: corepb.BlockInventory_SYNC,
		Ids: []*corepb.BlockInventory_BlockId{
			{Hash: b0.Hash[:], Number: 0},
			{Hash: b2.Hash[:], Number: 2},
		},
	})
	handler.OnMessage(peer, p2p.MsgSyncBlockChain, req)
	if reason := readExpiryDisconnectReason(t, c2); reason != corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL {
		t.Fatalf("disconnect reason for expired sync = %v, want LIGHT_NODE_SYNC_FAIL", reason)
	}

	// Case 2: SYNC_BLOCK_CHAIN with firstID=2 < lowest=5 -> ReasonCode_LIGHT_NODE_SYNC_FAIL.
	c3, c4 := stdnet.Pipe()
	peer2 := p2p.NewPeer(c3, "peer-first-below-lowest", false, handler)
	peer2.Start()
	defer peer2.Stop()
	defer c4.Close()

	handler.mu.Lock()
	handler.peers[peer2.ID()] = &peerState{peer: peer2, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	handler.mu.Unlock()

	reqFirst, _ := proto.Marshal(&corepb.BlockInventory{
		Type: corepb.BlockInventory_SYNC,
		Ids: []*corepb.BlockInventory_BlockId{
			{Hash: b2.Hash[:], Number: 2},
			{Hash: b5.Hash[:], Number: 5},
		},
	})
	handler.OnMessage(peer2, p2p.MsgSyncBlockChain, reqFirst)
	if reason := readExpiryDisconnectReason(t, c4); reason != corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL {
		t.Fatalf("disconnect reason for firstID<lowest = %v, want LIGHT_NODE_SYNC_FAIL", reason)
	}
}

func TestHandleHelloValidatesMalformedAndBehindLowestBlockNum(t *testing.T) {
	bc := makeChainWithBlocks(t, 10)
	b0, _ := bc.BlockIDByNumber(0)
	b2, _ := bc.BlockIDByNumber(2)
	b5, _ := bc.BlockIDByNumber(5)
	b8, _ := bc.BlockIDByNumber(8)
	if err := rawdb.WriteStageProgressWithHash(bc.DB(), rawdb.StageChainBlockExpiry, 5, b5.Hash); err != nil {
		t.Fatalf("write StageChainBlockExpiry: %v", err)
	}
	handler := NewTronHandler(bc, nil, nil)

	// 1. Malicious peer advertising LowestBlockNum > HeadBlockId.Number -> BAD_PROTOCOL.
	c1, c2 := stdnet.Pipe()
	pBad := p2p.NewPeer(c1, "peer-malicious-lowest", false, handler)
	pBad.Start()
	defer pBad.Stop()
	defer c2.Close()
	handler.mu.Lock()
	handler.peers[pBad.ID()] = &peerState{peer: pBad, connState: peerStateInit, rl: p2p.NewRateLimiter()}
	handler.mu.Unlock()

	badHello, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: b0.Hash[:], Number: 0},
		SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: b8.Hash[:], Number: 8},
		HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: b8.Hash[:], Number: 8},
		LowestBlockNum: 9,
	})
	handler.OnMessage(pBad, p2p.MsgHello, badHello)
	if reason := readExpiryDisconnectReason(t, c2); reason != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("malicious lowest>head disconnect reason = %v, want BAD_PROTOCOL", reason)
	}

	// 2. Peer whose head (#2) is below our LowestBlockNum (#5) -> LIGHT_NODE_SYNC_FAIL.
	c3, c4 := stdnet.Pipe()
	pBehind := p2p.NewPeer(c3, "peer-head-below-local-lowest", false, handler)
	pBehind.Start()
	defer pBehind.Stop()
	defer c4.Close()
	handler.mu.Lock()
	handler.peers[pBehind.ID()] = &peerState{peer: pBehind, connState: peerStateInit, rl: p2p.NewRateLimiter()}
	handler.mu.Unlock()

	behindHello, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: b0.Hash[:], Number: 0},
		SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: b2.Hash[:], Number: 2},
		HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: b2.Hash[:], Number: 2},
		LowestBlockNum: 0,
	})
	handler.OnMessage(pBehind, p2p.MsgHello, behindHello)
	if reason := readExpiryDisconnectReason(t, c4); reason != corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL {
		t.Fatalf("behind-local-lowest disconnect reason = %v, want LIGHT_NODE_SYNC_FAIL", reason)
	}
}

func TestBuildChainSummaryForPeerClampsToPeerLowestAndFallbackSkipsUnservable(t *testing.T) {
	// Client has head=10, solidified=0 (simulated localSolid < peer.lowest <= localHead).
	clientBC := makeChainWithBlocks(t, 10)
	clientHandler := NewTronHandler(clientBC, nil, nil)
	clientSync := NewSyncService(clientBC, clientHandler)

	pPrunedValid, closeValid := testPeer(t, "pruned-valid")
	defer closeValid()
	pPrunedUnservable, closeUnservable := testPeer(t, "pruned-unservable")
	defer closeUnservable()

	clientHandler.mu.Lock()
	clientHandler.peers[pPrunedValid.ID()] = &peerState{
		peer:           pPrunedValid,
		connState:      peerStateHandshaked,
		rl:             p2p.NewRateLimiter(),
		headNum:        15,
		lowestBlockNum: 7, // localSolid(0) < 7 <= localHead(10)
	}
	clientHandler.peers[pPrunedUnservable.ID()] = &peerState{
		peer:           pPrunedUnservable,
		connState:      peerStateHandshaked,
		rl:             p2p.NewRateLimiter(),
		headNum:        20,
		lowestBlockNum: 11, // > localHead(10), unservable
	}
	clientHandler.mu.Unlock()

	// FallbackSyncCandidates must skip the permanently unservable pruned peer.
	fallbacks := clientHandler.FallbackSyncCandidates()
	if len(fallbacks) != 1 || fallbacks[0].ID() != pPrunedValid.ID() {
		t.Fatalf("FallbackSyncCandidates = %v, want only %s", fallbacks, pPrunedValid.ID())
	}

	// Summary for pPrunedValid must clamp firstID to 7 (not 0), so a pruned
	// server with LowestBlockNum=7 accepts it cleanly.
	summary := clientSync.BuildChainSummaryForPeer(pPrunedValid)
	if len(summary) == 0 || summary[0].Num != 7 || summary[len(summary)-1].Num != 10 {
		t.Fatalf("BuildChainSummaryForPeer = %+v, want [7..10]", summary)
	}
}
