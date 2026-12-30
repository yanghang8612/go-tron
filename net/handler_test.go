package net

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	stdnet "net"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/version"
	"google.golang.org/protobuf/proto"
)

func makeTestChain(t *testing.T) *core.BlockChain {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: tcommon.Address{0x41, 1}, Balance: 1_000_000},
		},
	}
	core.SetupGenesisBlock(diskdb, genesis)
	bc, err := core.NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := bc.Close(); err != nil {
			t.Logf("close test chain: %v", err)
		}
	})
	return bc
}

func waitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(25 * time.Millisecond)
	}
	return cond()
}

func TestHandleBlockDropsBroadcastWhileSyncPaused(t *testing.T) {
	bc := makeTestChain(t)
	handler := NewTronHandler(bc, txpool.New(), nil)
	syncSvc := NewSyncService(bc, handler)
	handler.SetSyncService(syncSvc)

	syncSvc.pause.Enter(0, fmt.Errorf("test pause"))

	block := stubBlock(1, bc.CurrentBlock().Hash())
	payload, err := proto.Marshal(block.Proto())
	if err != nil {
		t.Fatalf("marshal block: %v", err)
	}

	handler.handleBlock(p2p.NewPeer(nil, "paused-peer", false, nil), payload)

	if got := bc.CurrentBlock().Number(); got != 0 {
		t.Fatalf("paused sync should drop block broadcasts; head=%d, want 0", got)
	}
}

// connectHandlerTests keeps TCP coverage on hosts that permit listening.
// In restricted environments run the same handlers and framing over net.Pipe.
func connectHandlerTests(t *testing.T, dialer *TronHandler, remotes ...*TronHandler) func() {
	t.Helper()
	if err := dialer.server.Start(); err == nil {
		t.Cleanup(func() { dialer.server.Stop() })
		for _, remote := range remotes {
			if err := remote.server.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { remote.server.Stop() })
			if err := dialer.server.AddPeer(remote.server.ListenAddr()); err != nil {
				t.Fatal(err)
			}
		}
		return func() { remotes[0].server.Stop() }
	} else if !errors.Is(err, syscall.EPERM) && !errors.Is(err, syscall.EACCES) {
		t.Fatal(err)
	}
	t.Log("TCP listener unavailable, exercising the peer protocol over net.Pipe")
	var first *p2p.Peer
	for i, remote := range remotes {
		a, b := stdnet.Pipe()
		client := p2p.NewPeer(a, fmt.Sprintf("pipe-%d", i), false, dialer)
		server := p2p.NewPeer(b, "pipe-client", true, remote)
		if first == nil {
			first = server
		}
		t.Cleanup(func() { client.Stop(); server.Stop() })
		dialer.OnPeerConnected(client)
		remote.OnPeerConnected(server)
		client.Start()
		server.Start()
	}
	return first.Stop
}

func TestHandshakeSuccess(t *testing.T) {
	bc := makeTestChain(t)
	pool := txpool.New()

	h1 := NewTronHandler(bc, pool, nil)
	h2 := NewTronHandler(bc, pool, nil)

	srv1 := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h1)
	srv2 := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h2)
	h1.SetServer(srv1)
	h2.SetServer(srv2)

	defer connectHandlerTests(t, h2, h1)()
	if !waitUntil(3*time.Second, func() bool {
		return h1.HandshakedPeerCount() == 1 && h2.HandshakedPeerCount() == 1
	}) {
		t.Fatalf("handshaked peers: h1=%d h2=%d, want 1/1", h1.HandshakedPeerCount(), h2.HandshakedPeerCount())
	}
}

func TestBuildHelloIncludesFromEndpoint(t *testing.T) {
	bc := makeTestChain(t)
	handler := NewTronHandler(bc, txpool.New(), nil)
	nodeID := bytes.Repeat([]byte{0x42}, 64)
	srv := p2p.NewServer(p2p.ServerConfig{
		ListenAddr: "127.0.0.1:0",
		MaxPeers:   5,
		NodeID:     nodeID,
		NetworkID:  params.NileNetworkID,
		ExternalIP: "203.0.113.9",
		Port:       18888,
	}, handler)
	handler.SetServer(srv)

	hello := handler.buildHello()
	if hello.From == nil {
		t.Fatal("hello.from is nil")
	}
	if !bytes.Equal(hello.From.NodeId, nodeID) {
		t.Fatalf("hello.from.nodeId mismatch")
	}
	if got := string(hello.From.Address); got != "203.0.113.9" {
		t.Fatalf("hello.from.address = %q", got)
	}
	if hello.From.Port != 18888 {
		t.Fatalf("hello.from.port = %d", hello.From.Port)
	}
	if hello.Version != params.NileNetworkID {
		t.Fatalf("hello.version = %d, want %d", hello.Version, params.NileNetworkID)
	}
}

func TestPbftMsgDispatch(t *testing.T) {
	bc := makeTestChain(t)
	pool := txpool.New()

	h1 := NewTronHandler(bc, pool, nil)
	h2 := NewTronHandler(bc, pool, nil)

	srv1 := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h1)
	srv2 := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h2)
	h1.SetServer(srv1)
	h2.SetServer(srv2)

	defer connectHandlerTests(t, h2, h1)()
	if !waitUntil(3*time.Second, func() bool {
		return h1.HandshakedPeerCount() == 1 && h2.HandshakedPeerCount() == 1
	}) {
		t.Fatalf("handshaked peers: h1=%d h2=%d, want 1/1", h1.HandshakedPeerCount(), h2.HandshakedPeerCount())
	}

	// Send PBFT messages from h2 to h1 — stubs must dispatch without panic.
	peers2 := h2.HandshakedPeers()
	peers2[0].Send(p2p.MsgPbftMsg, []byte{})
	peers2[0].Send(p2p.MsgPbftCommitMsg, []byte{})

	// success = no panic, no disconnect
	if !waitUntil(time.Second, func() bool { return h1.HandshakedPeerCount() == 1 }) {
		t.Fatalf("peer disconnected after PBFT messages")
	}
}

func TestHandshakeRejectsWrongGenesis(t *testing.T) {
	bc1 := makeTestChain(t)

	// bc2 has different genesis (different chain ID)
	diskdb2 := ethrawdb.NewMemoryDatabase()
	sdb2 := state.NewDatabase(diskdb2)
	genesis2 := &params.Genesis{
		Config:    &params.ChainConfig{ChainID: 9999, P2PVersion: 1},
		Timestamp: 1000,
	}
	core.SetupGenesisBlock(diskdb2, genesis2)
	bc2, _ := core.NewBlockChain(diskdb2, sdb2, genesis2.Config)
	t.Cleanup(func() {
		if err := bc2.Close(); err != nil {
			t.Logf("close mismatched genesis chain: %v", err)
		}
	})

	pool := txpool.New()
	h1 := NewTronHandler(bc1, pool, nil)
	h2 := NewTronHandler(bc2, pool, nil)

	srv1 := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h1)
	srv2 := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0", MaxPeers: 5}, h2)
	h1.SetServer(srv1)
	h2.SetServer(srv2)

	defer connectHandlerTests(t, h2, h1)()
	time.Sleep(200 * time.Millisecond)

	// Handshake should fail — different genesis
	if h1.HandshakedPeerCount() != 0 {
		t.Fatalf("expected 0 handshaked peers after genesis mismatch, got %d", h1.HandshakedPeerCount())
	}
}

func readAppFrameFromPipe(t *testing.T, c stdnet.Conn) (byte, []byte, bool) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	body, err := p2p.ReadFrameBody(c)
	if err != nil {
		return 0, nil, false
	}
	code, payload, err := p2p.UnwrapPostHandshake(body)
	if err != nil {
		t.Fatalf("unwrap frame: %v", err)
	}
	return code, payload, true
}

func TestBuildHelloIncludesCodeVersion(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	hello := h.buildHello()
	if string(hello.CodeVersion) != version.NetworkProtocolVersion(false) {
		t.Fatalf("CodeVersion = %q, want %q", hello.CodeVersion, version.NetworkProtocolVersion(false))
	}
}

func TestHandleHelloValidationsAndSyncedPeers(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 3; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatal(err)
		}
	}
	genesisID := bc.GetBlockByNumber(0).ID()
	headID := bc.CurrentBlock().ID()
	h := NewTronHandler(bc, txpool.New(), nil)

	newPipePeer := func(id string) (*p2p.Peer, stdnet.Conn) {
		c1, c2 := stdnet.Pipe()
		p := p2p.NewPeer(c1, id, false, h)
		p.Start()
		t.Cleanup(func() {
			p.Stop()
			c2.Close()
		})
		h.mu.Lock()
		h.peers[id] = &peerState{peer: p, rl: p2p.NewRateLimiter()}
		h.mu.Unlock()
		return p, c2
	}
	expectDisconnectReason := func(c stdnet.Conn, want corepb.ReasonCode) {
		t.Helper()
		for {
			code, payload, ok := readAppFrameFromPipe(t, c)
			if !ok {
				t.Fatalf("did not receive disconnect reason %v before deadline", want)
			}
			if code != p2p.MsgDisconnect {
				continue
			}
			var dm corepb.DisconnectMessage
			if err := proto.Unmarshal(payload, &dm); err != nil {
				t.Fatal(err)
			}
			if dm.Reason != want {
				t.Fatalf("disconnect reason = %v, want %v", dm.Reason, want)
			}
			return
		}
	}

	// 1) Version mismatch -> INCOMPATIBLE_VERSION
	pVer, cVer := newPipePeer("peer-ver")
	badVer, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion + 1,
		HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: headID.Hash[:], Number: int64(headID.Num)},
		SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: genesisID.Hash[:]},
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: genesisID.Hash[:], Number: 0},
	})
	h.handleHello(pVer, badVer)
	expectDisconnectReason(cVer, corepb.ReasonCode_INCOMPATIBLE_VERSION)

	// 2) LowestBlockNum > localHead -> LIGHT_NODE_SYNC_FAIL
	pLow, cLow := newPipePeer("peer-low")
	badLow, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		LowestBlockNum: int64(headID.Num) + 10,
		HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: headID.Hash[:], Number: int64(headID.Num) + 10},
		SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: genesisID.Hash[:]},
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: genesisID.Hash[:], Number: 0},
	})
	h.handleHello(pLow, badLow)
	expectDisconnectReason(cLow, corepb.ReasonCode_LIGHT_NODE_SYNC_FAIL)

	// 3) SolidBlockId fork <= localSolid -> FORKED (while an unsolidified height
	// mismatch above localSolid must NOT falsely reject a peer as FORKED).
	dp := bc.DynProps()
	dp.SetLatestSolidifiedBlockNum(1)
	bc.SetDynPropsCacheForTest(dp)
	pFork, cFork := newPipePeer("peer-fork")
	forkHash := tcommon.Hash{0xFA, 0xCE}
	badFork, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: headID.Hash[:], Number: int64(headID.Num)},
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: genesisID.Hash[:], Number: 0},
		SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: forkHash[:], Number: 1},
	})
	h.handleHello(pFork, badFork)
	expectDisconnectReason(cFork, corepb.ReasonCode_FORKED)

	// 4) Peer behind us: accepted, marked needSyncFromUs=true (excluded from SyncedPeers), and duplicate Hello rejected.
	pBehind, cBehind := newPipePeer("peer-behind")
	b1, _ := bc.BlockIDByNumber(1)
	behindHello, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: genesisID.Hash[:], Number: 0},
		SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: b1.Hash[:], Number: 1},
		HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: b1.Hash[:], Number: 1},
	})
	h.handleHello(pBehind, behindHello)
	if len(h.HandshakedPeers()) != 1 || len(h.SyncedPeers()) != 0 {
		t.Fatalf("expected 1 handshaked / 0 synced peer; got %d / %d", len(h.HandshakedPeers()), len(h.SyncedPeers()))
	}
	h.handleHello(pBehind, behindHello)
	expectDisconnectReason(cBehind, corepb.ReasonCode_BAD_PROTOCOL)

	// 5) Caught-up peer appears in SyncedPeers.
	pSynced, _ := newPipePeer("peer-synced")
	syncedHello, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: genesisID.Hash[:], Number: 0},
		SolidBlockId:   &corepb.HelloMessage_BlockId{Hash: b1.Hash[:], Number: 1},
		HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: headID.Hash[:], Number: int64(headID.Num)},
	})
	h.handleHello(pSynced, syncedHello)
	if sp := h.SyncedPeers(); len(sp) != 1 || sp[0].ID() != "peer-synced" {
		t.Fatalf("SyncedPeers = %+v, want [peer-synced]", sp)
	}
}

func TestFetchInvDataBatchingTrxCacheSyncLimitAndPbftCommit(t *testing.T) {
	bc := makeTestChain(t)
	dp := bc.DynProps()
	dp.Set("allow_pbft", 1)
	bc.SetDynPropsCacheForTest(dp)

	b1 := stubBlock(1, bc.CurrentBlock().Hash())
	if err := bc.InsertBlockWithoutVerify(b1); err != nil {
		t.Fatal(err)
	}
	b1Raw, err := proto.Marshal(&corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_COMMIT,
		DataType: corepb.PBFTMessage_BLOCK,
		ViewN:    1,
		Epoch:    6000,
		Data:     b1.Hash().Bytes(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBlockSignData(bc.DB(), 1, &corepb.PBFTCommitResult{
		Data:      b1Raw,
		Signature: [][]byte{{0x02}},
	}); err != nil {
		t.Fatal(err)
	}

	bs := NewBroadcastService(nil)
	pool := txpool.New()
	h := NewTronHandler(bc, pool, bs)

	c1, c2 := stdnet.Pipe()
	peer := p2p.NewPeer(c1, "peer-fetch", false, h)
	peer.Start()
	defer peer.Stop()
	defer c2.Close()

	ps := &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	// 1) Adv TRX fetch uses trxCache fallback and batches 2 txs into 1 MsgTrxs (no rate limit).
	tx1 := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: 100,
			Contract: []*corepb.Transaction_Contract{
				{Type: corepb.Transaction_Contract_TransferContract},
			},
		},
	})
	tx2 := types.NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 200}})
	if err := pool.Add(tx1); err != nil {
		t.Fatalf("pool.Add(tx1): %v", err)
	}
	bs.BroadcastTx(tx2) // only in broadcaster cache, not in pool
	h.RecordAdvSpread(peer, corepb.Inventory_TRX, []tcommon.Hash{tx1.Hash(), tx2.Hash()})

	invBytes, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_TRX,
		Ids:  [][]byte{tx1.Hash().Bytes(), tx2.Hash().Bytes()},
	})
	h.handleFetchInvData(peer, ps, invBytes)

	code, payload, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgTrxs {
		t.Fatalf("expected batched MsgTrxs, ok=%v code=%#x", ok, code)
	}
	var trxs corepb.Transactions
	if err := proto.Unmarshal(payload, &trxs); err != nil || len(trxs.Transactions) != 2 {
		t.Fatalf("expected 2 txs in single MsgTrxs batch, got %d err=%v", len(trxs.Transactions), err)
	}

	// 2) Sync BLOCK fetch emits MsgPbftCommitMsg before MsgBlock when allow_pbft=1.
	b1ID := b1.ID()
	h.UpdatePeerSyncServeState(peer.ID(), true, 0, b1ID.Num)
	blkInvBytes, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{b1ID.Hash[:]},
	})
	h.handleFetchInvData(peer, ps, blkInvBytes)
	c1Code, _, ok1 := readAppFrameFromPipe(t, c2)
	c2Code, _, ok2 := readAppFrameFromPipe(t, c2)
	if !ok1 || !ok2 || c1Code != p2p.MsgPbftCommitMsg || c2Code != p2p.MsgBlock {
		t.Fatalf("expected MsgPbftCommitMsg then MsgBlock, got %#x (%v), %#x (%v)", c1Code, ok1, c2Code, ok2)
	}

	// 3) Sync BLOCK fetch > 100 blocks triggers BAD_PROTOCOL disconnect.
	tooMany := make([][]byte, maxSyncBlockFetchPerPeer+1)
	for i := range tooMany {
		id := make([]byte, tcommon.HashLength)
		id[31] = byte(i)
		tooMany[i] = id
	}
	overCapBytes, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: tooMany})
	h.handleFetchInvData(peer, ps, overCapBytes)
	discCode, _, okDisc := readAppFrameFromPipe(t, c2)
	if !okDisc || discCode != p2p.MsgDisconnect {
		t.Fatalf("expected MsgDisconnect on >100 sync blocks, ok=%v code=%#x", okDisc, discCode)
	}
}

func TestHandleInventoryIsolationDedupAndAdvBlockGuards(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)

	c1, c2 := stdnet.Pipe()
	p1 := p2p.NewPeer(c1, "p1", false, h)
	p1.Start()
	defer p1.Stop()
	defer c2.Close()

	c3, c4 := stdnet.Pipe()
	p2 := p2p.NewPeer(c3, "p2", false, h)
	p2.Start()
	defer p2.Stop()
	defer c4.Close()

	ps1 := &peerState{peer: p1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), needSyncFromUs: true}
	ps2 := &peerState{peer: p2, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}

	hash := tcommon.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	invPayload, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{hash[:]},
	})

	// 1) Peer needing sync from us: INV is ignored.
	h.handleInventory(p1, ps1, invPayload)
	if _, _, ok := readAppFrameFromPipe(t, c2); ok {
		t.Fatal("expected handleInventory to ignore peer with needSyncFromUs=true")
	}

	// 2) Two synced peers announce same block: first fetches, second is deduped by advFetching.
	ps1.needSyncFromUs = false
	h.handleInventory(p1, ps1, invPayload)
	code, _, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgFetchInvData {
		t.Fatalf("expected MsgFetchInvData from first peer, ok=%v code=%#x", ok, code)
	}
	h.handleInventory(p2, ps2, invPayload)
	if _, _, ok := readAppFrameFromPipe(t, c4); ok {
		t.Fatal("expected duplicate INV across peers to be deduped by advFetching")
	}

	// 3) Future adv block (> +3000ms) is dropped without InsertBlock.
	futureBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     1,
				Timestamp:  time.Now().Add(30 * time.Second).UnixMilli(),
				ParentHash: bc.CurrentBlock().Hash().Bytes(),
			},
		},
	})
	futureBytes, _ := proto.Marshal(futureBlock.Proto())
	h.handleBlock(p2, futureBytes)
	if bc.CurrentBlock().Number() != 0 {
		t.Fatalf("expected future adv block to be dropped, head=%d", bc.CurrentBlock().Number())
	}

	// 4) Obsolete MsgPing (0x22) is rejected with BAD_PROTOCOL (java-tron #7127).
	h.OnMessage(p2, p2p.MsgPing, nil)
	discCode, discPayload, okDisc := readAppFrameFromPipe(t, c4)
	if !okDisc || discCode != p2p.MsgDisconnect {
		t.Fatalf("expected MsgDisconnect on obsolete MsgPing, got ok=%v code=%#x", okDisc, discCode)
	}
	var discMsg corepb.DisconnectMessage
	if err := proto.Unmarshal(discPayload, &discMsg); err != nil || discMsg.Reason != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("expected BAD_PROTOCOL disconnect on MsgPing, got reason=%v err=%v", discMsg.Reason, err)
	}
}

func TestHandleFetchInvDataAntiAbuseGuards(t *testing.T) {
	bc := makeTestChain(t)
	dp := bc.DynProps()
	dp.Set("allow_pbft", 1)
	bc.SetDynPropsCacheForTest(dp)
	b1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     1,
				Timestamp:  3000,
				ParentHash: bc.CurrentBlock().Hash().Bytes(),
			},
		},
	})
	if err := bc.InsertBlockWithoutVerify(b1); err != nil {
		t.Fatalf("insert b1: %v", err)
	}
	b2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     2,
				Timestamp:  6000,
				ParentHash: b1.Hash().Bytes(),
			},
		},
	})
	if err := bc.InsertBlockWithoutVerify(b2); err != nil {
		t.Fatalf("insert b2: %v", err)
	}
	_ = rawdb.WriteBlockSignData(bc.DB(), 1, &corepb.PBFTCommitResult{Data: []byte("sig-b1")})

	h := NewTronHandler(bc, txpool.New(), NewBroadcastService(nil))

	newPipePeer := func(id string) (*p2p.Peer, *peerState, stdnet.Conn, func()) {
		c1, c2 := stdnet.Pipe()
		p := p2p.NewPeer(c1, id, false, h)
		p.Start()
		ps := &peerState{peer: p, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[p.ID()] = ps
		h.mu.Unlock()
		return p, ps, c2, func() {
			p.Stop()
			c2.Close()
		}
	}

	assertDisconnectBadProtocol := func(p *p2p.Peer, ps *peerState, c2 stdnet.Conn, inv *corepb.Inventory, label string) {
		t.Helper()
		payload, _ := proto.Marshal(inv)
		h.handleFetchInvData(p, ps, payload)
		code, discBytes, ok := readAppFrameFromPipe(t, c2)
		if !ok || code != p2p.MsgDisconnect {
			t.Fatalf("%s: expected MsgDisconnect, ok=%v code=%#x", label, ok, code)
		}
		var dm corepb.DisconnectMessage
		if err := proto.Unmarshal(discBytes, &dm); err != nil || dm.Reason != corepb.ReasonCode_BAD_PROTOCOL {
			t.Fatalf("%s: disconnect reason=%v err=%v, want BAD_PROTOCOL", label, dm.Reason, err)
		}
	}

	// 1) Unadvertised TRX fetch -> BAD_PROTOCOL disconnect.
	p1, ps1, c1, close1 := newPipePeer("unadv-trx")
	unseenTxHash := tcommon.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222")
	assertDisconnectBadProtocol(p1, ps1, c1, &corepb.Inventory{
		Type: corepb.Inventory_TRX,
		Ids:  [][]byte{unseenTxHash[:]},
	}, "unadvertised TRX")
	close1()

	// 2) Adv BLOCK fetch works without needSyncFromUs and does not emit MsgPbftCommitMsg,
	// and consumes the spread entry so replay is rejected.
	p2, ps2, c2, close2 := newPipePeer("adv-blk")
	b1ID := b1.ID()
	h.RecordAdvSpread(p2, corepb.Inventory_BLOCK, []tcommon.Hash{b1ID.Hash})
	blkInv := &corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{b1ID.Hash[:]}}
	blkPayload, _ := proto.Marshal(blkInv)
	h.handleFetchInvData(p2, ps2, blkPayload)
	code, _, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgBlock {
		t.Fatalf("adv block fetch: expected direct MsgBlock (no PBFT commit), ok=%v code=%#x", ok, code)
	}
	assertDisconnectBadProtocol(p2, ps2, c2, blkInv, "replayed adv BLOCK")
	close2()

	// 3) Sync BLOCK fetch rejects out-of-range height (> lastSyncBlockNum).
	p3, ps3, c3, close3 := newPipePeer("sync-range")
	h.UpdatePeerSyncServeState(p3.ID(), true, 1, 1)
	b2ID := b2.ID()
	assertDisconnectBadProtocol(p3, ps3, c3, &corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{b2ID.Hash[:]},
	}, "block > lastSyncBlockNum")
	close3()

	// 4) Sync BLOCK fetch rejects duplicate block hash across requests.
	p4, ps4, c4, close4 := newPipePeer("sync-dup")
	h.UpdatePeerSyncServeState(p4.ID(), true, 0, 1)
	b1SyncPayload, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{b1ID.Hash[:]}})
	h.handleFetchInvData(p4, ps4, b1SyncPayload)
	_, _, _ = readAppFrameFromPipe(t, c4) // MsgPbftCommitMsg
	_, _, _ = readAppFrameFromPipe(t, c4) // MsgBlock
	assertDisconnectBadProtocol(p4, ps4, c4, &corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{b1ID.Hash[:]},
	}, "duplicate sync BLOCK fetch")
	close4()
}

func TestPeerStatusCheckTimeouts(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	h.statusCheckInterval = 15 * time.Millisecond
	h.appHandshakeTimeout = 50 * time.Millisecond
	h.advRequestTimeout = 60 * time.Millisecond
	h.StartStatusCheck()
	defer h.Stop()

	// 1) Peer stuck in peerStateInit past appHandshakeTimeout receives TIME_OUT disconnect.
	c1, c2 := stdnet.Pipe()
	pStuck := p2p.NewPeer(c1, "stuck-hello", false, h)
	pStuck.Start()
	defer pStuck.Stop()
	defer c2.Close()

	h.mu.Lock()
	h.peers[pStuck.ID()] = &peerState{
		peer:        pStuck,
		connState:   peerStateInit,
		rl:          p2p.NewRateLimiter(),
		connectedAt: time.Now().Add(-100 * time.Millisecond),
	}
	h.mu.Unlock()

	code, payload, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgDisconnect {
		t.Fatalf("stuck init peer: expected MsgDisconnect, ok=%v code=%#x", ok, code)
	}
	var dm corepb.DisconnectMessage
	if err := proto.Unmarshal(payload, &dm); err != nil || dm.Reason != corepb.ReasonCode_TIME_OUT {
		t.Fatalf("stuck init peer: reason=%v err=%v, want TIME_OUT", dm.Reason, err)
	}

	// 2) Handshaked peer with answered Adv request stays connected; unanswered times out.
	c3, c4 := stdnet.Pipe()
	pAnswered := p2p.NewPeer(c3, "answered-adv", false, h)
	pAnswered.Start()
	defer pAnswered.Stop()
	defer c4.Close()

	c5, c6 := stdnet.Pipe()
	pTimedOut := p2p.NewPeer(c5, "timeout-adv", false, h)
	pTimedOut.Start()
	defer pTimedOut.Stop()
	defer c6.Close()

	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: 55,
			Contract: []*corepb.Transaction_Contract{
				{Type: corepb.Transaction_Contract_TransferContract},
			},
		},
	})
	psAnswered := &peerState{peer: pAnswered, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	psTimedOut := &peerState{peer: pTimedOut, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[pAnswered.ID()] = psAnswered
	h.peers[pTimedOut.ID()] = psTimedOut
	h.mu.Unlock()

	txHash := tx.Hash()
	psAnswered.recordAdvRequest(txHash, time.Now().Add(-time.Second))
	trxsBytes, _ := proto.Marshal(&corepb.Transactions{Transactions: []*corepb.Transaction{tx.Proto()}})
	h.handleTrxs(pAnswered, trxsBytes) // clears advRequested before watchdog triggers

	unansweredHash := tcommon.HexToHash("0x3333333333333333333333333333333333333333333333333333333333333333")
	psTimedOut.recordAdvRequest(unansweredHash, time.Now().Add(-150*time.Millisecond))

	code2, payload2, ok2 := readAppFrameFromPipe(t, c6)
	if !ok2 || code2 != p2p.MsgDisconnect {
		t.Fatalf("unanswered adv peer: expected MsgDisconnect, ok=%v code=%#x", ok2, code2)
	}
	var dm2 corepb.DisconnectMessage
	if err := proto.Unmarshal(payload2, &dm2); err != nil || dm2.Reason != corepb.ReasonCode_TIME_OUT {
		t.Fatalf("unanswered adv peer: reason=%v err=%v, want TIME_OUT", dm2.Reason, err)
	}
	if psAnswered.hasExpiredAdvRequest(time.Now(), h.advRequestTimeout) {
		t.Fatal("answered peer still has expired adv request")
	}
}

func TestSyncCandidatesPrefersLowerLatencyOnEqualHead(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, nil, nil)

	cSlow1, cSlow2 := stdnet.Pipe()
	defer cSlow1.Close()
	defer cSlow2.Close()
	pSlow := p2p.NewPeer(cSlow1, "slow-peer", false, h)
	pSlow.UpdateLatency(120 * time.Millisecond)

	cFast1, cFast2 := stdnet.Pipe()
	defer cFast1.Close()
	defer cFast2.Close()
	pFast := p2p.NewPeer(cFast1, "fast-peer", false, h)
	pFast.UpdateLatency(10 * time.Millisecond)

	h.mu.Lock()
	h.peers[pSlow.ID()] = &peerState{peer: pSlow, connState: peerStateHandshaked, headNum: 100}
	h.peers[pFast.ID()] = &peerState{peer: pFast, connState: peerStateHandshaked, headNum: 100}
	h.mu.Unlock()

	cands := h.SyncCandidates(nil, 2)
	if len(cands) != 2 {
		t.Fatalf("SyncCandidates len = %d, want 2", len(cands))
	}
	if cands[0] != pFast || cands[1] != pSlow {
		t.Fatalf("SyncCandidates order = [%s, %s], want [fast-peer, slow-peer]", cands[0].ID(), cands[1].ID())
	}
}

func makeSignedTransferTx(timestamp int64) *types.Transaction {
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: timestamp,
			Contract: []*corepb.Transaction_Contract{
				{Type: corepb.Transaction_Contract_TransferContract},
			},
		},
		Signature: [][]byte{make([]byte, 65)},
	})
}

func TestUnsolicitedAdvBlockAndTrxsRejected(t *testing.T) {
	bc := makeTestChain(t)
	knownBlock := stubBlock(1, bc.CurrentBlock().Hash())
	if err := bc.InsertBlockWithoutVerify(knownBlock); err != nil {
		t.Fatalf("insert known block: %v", err)
	}

	bs := NewBroadcastService(nil)
	h := NewTronHandler(bc, txpool.New(), bs)

	newTrackedPeer := func(id string) (*p2p.Peer, stdnet.Conn, *peerState) {
		c1, c2 := stdnet.Pipe()
		p := p2p.NewPeer(c1, id, false, h)
		p.Start()
		ps := &peerState{peer: p, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Lock()
		h.peers[p.ID()] = ps
		h.mu.Unlock()
		return p, c2, ps
	}

	// 1) Unsolicited unknown MsgBlock triggers ReasonCode_BAD_PROTOCOL disconnect.
	pBlk, cBlk, _ := newTrackedPeer("unsolicited-block")
	defer pBlk.Stop()
	defer cBlk.Close()
	unknownBlock := stubBlock(2, knownBlock.Hash())
	unknownBytes, _ := proto.Marshal(unknownBlock.Proto())
	h.handleBlock(pBlk, unknownBytes)

	code, payload, ok := readAppFrameFromPipe(t, cBlk)
	if !ok || code != p2p.MsgDisconnect {
		t.Fatalf("unsolicited unknown block: expected MsgDisconnect, ok=%v code=%#x", ok, code)
	}
	var dm corepb.DisconnectMessage
	if err := proto.Unmarshal(payload, &dm); err != nil || dm.Reason != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("unsolicited unknown block reason = %v err = %v, want BAD_PROTOCOL", dm.Reason, err)
	}

	// 2) Already-known block without request is silently dropped (no disconnect).
	pKnown, cKnown, _ := newTrackedPeer("known-late-block")
	defer pKnown.Stop()
	defer cKnown.Close()
	knownBytes, _ := proto.Marshal(knownBlock.Proto())
	h.handleBlock(pKnown, knownBytes)
	if _, _, ok := readAppFrameFromPipe(t, cKnown); ok {
		t.Fatal("expected already-known unsolicited block to drop silently without disconnect")
	}

	// 3) Unsolicited MsgTrxs triggers BAD_PROTOCOL disconnect.
	pTrx, cTrx, _ := newTrackedPeer("unsolicited-trxs")
	defer pTrx.Stop()
	defer cTrx.Close()
	tx := makeSignedTransferTx(101)
	trxsBytes, _ := proto.Marshal(&corepb.Transactions{Transactions: []*corepb.Transaction{tx.Proto()}})
	h.handleTrxs(pTrx, trxsBytes)

	code2, payload2, ok2 := readAppFrameFromPipe(t, cTrx)
	if !ok2 || code2 != p2p.MsgDisconnect {
		t.Fatalf("unsolicited trxs: expected MsgDisconnect, ok=%v code=%#x", ok2, code2)
	}
	var dm2 corepb.DisconnectMessage
	if err := proto.Unmarshal(payload2, &dm2); err != nil || dm2.Reason != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("unsolicited trxs reason = %v err = %v, want BAD_PROTOCOL", dm2.Reason, err)
	}

	// 4) Contractless MsgTrxs (even if requested) triggers BAD_PROTOCOL disconnect.
	pEmpty, cEmpty, psEmpty := newTrackedPeer("empty-contract-tx")
	defer pEmpty.Stop()
	defer cEmpty.Close()
	badTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{Timestamp: 202},
	})
	psEmpty.recordAdvRequest(badTx.Hash(), time.Now())
	badBytes, _ := proto.Marshal(&corepb.Transactions{Transactions: []*corepb.Transaction{badTx.Proto()}})
	h.handleTrxs(pEmpty, badBytes)

	code3, payload3, ok3 := readAppFrameFromPipe(t, cEmpty)
	if !ok3 || code3 != p2p.MsgDisconnect {
		t.Fatalf("contractless trxs: expected MsgDisconnect, ok=%v code=%#x", ok3, code3)
	}
	var dm3 corepb.DisconnectMessage
	if err := proto.Unmarshal(payload3, &dm3); err != nil || dm3.Reason != corepb.ReasonCode_BAD_TX {
		t.Fatalf("contractless trxs reason = %v err = %v, want BAD_TX", dm3.Reason, err)
	}

	// 5) advInvReceive recorded in handleInventory suppresses BroadcastService echo.
	cAdv1, cAdv2 := stdnet.Pipe()
	pAdv := p2p.NewPeer(cAdv1, "adv-echo-check", false, h)
	pAdv.Start()
	defer pAdv.Stop()
	defer cAdv2.Close()
	go func() {
		for {
			if _, _, ok := readAppFrameFromPipe(t, cAdv2); !ok {
				return
			}
		}
	}()
	psAdv := &peerState{peer: pAdv, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[pAdv.ID()] = psAdv
	h.mu.Unlock()
	b3 := stubBlock(3, unknownBlock.Hash())
	b3Hash := b3.Hash()
	invPayload, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{b3Hash[:]},
	})
	h.handleInventory(pAdv, psAdv, invPayload)
	if !h.shouldSkipBroadcast(pAdv, corepb.Inventory_BLOCK, b3Hash) {
		t.Fatal("expected advInvReceive to trigger BroadcastService echo suppression")
	}
}

func TestAsyncTxWorkerPoolAndBackpressure(t *testing.T) {
	bc := makeTestChain(t)
	pool := txpool.New()
	h := NewTronHandler(bc, pool, nil)
	h.txQueueCapOverride = 4
	h.txBusyThresholdOverride = 2
	h.StartTxWorkers()
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	peer := p2p.NewPeer(c1, "async-tx-peer", false, h)
	peer.Start()
	defer peer.Stop()
	defer c2.Close()

	ps := &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	tx := makeSignedTransferTx(303)
	ps.recordAdvRequest(tx.Hash(), time.Now())
	trxsBytes, _ := proto.Marshal(&corepb.Transactions{Transactions: []*corepb.Transaction{tx.Proto()}})
	h.handleTrxs(peer, trxsBytes)

	if !waitUntil(time.Second, func() bool { return pool.Get(tx.Hash()) != nil }) {
		t.Fatal("expected async TX worker pool to validate and add requested tx to pool")
	}

	// Simulate busy txWorkCh by injecting buffered items past txBusyThresholdOverride,
	// wait: test check on another tx INV is dropped when queue >= threshold while BLOCK INV proceeds.
	blockedH := NewTronHandler(bc, txpool.New(), nil)
	blockedH.txWorkCh = make(chan txWorkItem, 4)
	blockedH.txBusyThresholdOverride = 2
	blockedH.txWorkersActive.Store(true)
	blockedH.txWorkCh <- txWorkItem{peer: peer, tx: tx}
	blockedH.txWorkCh <- txWorkItem{peer: peer, tx: tx}
	if !blockedH.isTxQueueBusy() {
		t.Fatal("expected isTxQueueBusy() to return true at threshold")
	}

	c3, c4 := stdnet.Pipe()
	pBusy := p2p.NewPeer(c3, "busy-inv-peer", false, blockedH)
	pBusy.Start()
	defer pBusy.Stop()
	defer c4.Close()
	psBusy := &peerState{peer: pBusy, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}

	tx2 := makeSignedTransferTx(404)
	tx2Hash := tx2.Hash()
	txInv, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_TRX, Ids: [][]byte{tx2Hash[:]}})
	blockedH.handleInventory(pBusy, psBusy, txInv)
	if _, _, ok := readAppFrameFromPipe(t, c4); ok {
		t.Fatal("expected Inventory_TRX fetch to be dropped under tx worker queue backpressure")
	}
	if !psBusy.hasAdvReceived(corepb.Inventory_TRX, tx2Hash) {
		t.Fatal("expected dropped Inventory_TRX to still record advInvReceive")
	}

	bHash := tcommon.HexToHash("0x0000000000000001abcdef0123456789abcdef0123456789abcdef01234567")
	blkInv, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{bHash[:]}})
	blockedH.handleInventory(pBusy, psBusy, blkInv)
	code, _, ok := readAppFrameFromPipe(t, c4)
	if !ok || code != p2p.MsgFetchInvData {
		t.Fatalf("expected Inventory_BLOCK fetch to remain unthrottled under TX backpressure, ok=%v code=%#x", ok, code)
	}
}

func TestHedgedNextBlockFetchReissuesToFasterAlternatePeer(t *testing.T) {
	bc := makeTestChain(t) // head = #0, so next block = #1
	h := NewTronHandler(bc, txpool.New(), nil)
	h.fetchBlockTimeout = 40 * time.Millisecond
	h.fetchBlockCheckInterval = 15 * time.Millisecond
	h.StartStatusCheck()
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	pSlow := p2p.NewPeer(c1, "hedge-slow", false, h)
	pSlow.Start()
	defer pSlow.Stop()
	defer c2.Close()

	c3, c4 := stdnet.Pipe()
	pFast := p2p.NewPeer(c3, "hedge-fast", false, h)
	pFast.Start()
	defer pFast.Stop()
	defer c4.Close()

	psSlow := &peerState{peer: pSlow, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	psFast := &peerState{peer: pFast, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	psSlow.recordBlockFetchLatency(250 * time.Millisecond)
	psFast.recordBlockFetchLatency(15 * time.Millisecond)

	h.mu.Lock()
	h.peers[pSlow.ID()] = psSlow
	h.peers[pFast.ID()] = psFast
	h.mu.Unlock()

	var nextID [32]byte
	binary.BigEndian.PutUint64(nextID[:8], 1)
	nextHash := tcommon.BytesToHash(nextID[:])
	invPayload, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{nextID[:]},
	})

	// Both peers announce block #1: slow peer gets initial fetch, fast peer is recorded in advRecv.
	h.handleInventory(pSlow, psSlow, invPayload)
	code1, _, ok1 := readAppFrameFromPipe(t, c2)
	if !ok1 || code1 != p2p.MsgFetchInvData {
		t.Fatalf("expected initial MsgFetchInvData to pSlow, ok=%v code=%#x", ok1, code1)
	}
	h.handleInventory(pFast, psFast, invPayload)

	// Wait for hedgeLoop to detect pSlow stall and hedge-fetch from pFast.
	code2, payload2, ok2 := readAppFrameFromPipe(t, c4)
	if !ok2 || code2 != p2p.MsgFetchInvData {
		t.Fatalf("expected hedged MsgFetchInvData to pFast, ok=%v code=%#x", ok2, code2)
	}
	var fetch corepb.Inventory
	if err := proto.Unmarshal(payload2, &fetch); err != nil || len(fetch.Ids) != 1 || tcommon.BytesToHash(fetch.Ids[0]) != nextHash {
		t.Fatalf("hedged fetch payload mismatch: ids=%d err=%v", len(fetch.Ids), err)
	}
	if !psFast.hasAdvRequest(nextHash) {
		t.Fatal("expected hedged fetch to record advRequested on pFast")
	}
}

func TestBlockStallEvictsStaleNonTrustedPeers(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{
		ListenAddr:           "127.0.0.1:0",
		MaxPeers:             5,
		MinActiveConnections: 2,
		ActiveNodes:          []string{"trusted-out:18888"},
	}, nil)
	h.SetServer(srv)
	h.blockStallThreshold = 50 * time.Millisecond
	h.stallEvictInterval = 10 * time.Millisecond

	makePeer := func(id string, inbound bool) (*p2p.Peer, stdnet.Conn) {
		c1, c2 := stdnet.Pipe()
		p := p2p.NewPeer(c1, id, inbound, h)
		p.Start()
		return p, c2
	}

	// Create stale peers first, then pause briefly so their LastSeen is strictly older.
	pStaleOut, cStaleOut := makePeer("stale-out:1", false)
	defer pStaleOut.Stop()
	defer cStaleOut.Close()
	pStaleIn, cStaleIn := makePeer("stale-in:1", true)
	defer pStaleIn.Stop()
	defer cStaleIn.Close()

	time.Sleep(15 * time.Millisecond)

	pTrustOut, cTrustOut := makePeer("trusted-out:18888", false)
	defer pTrustOut.Stop()
	defer cTrustOut.Close()
	pFreshOut, cFreshOut := makePeer("fresh-out:2", false)
	defer pFreshOut.Stop()
	defer cFreshOut.Close()
	pFreshIn, cFreshIn := makePeer("fresh-in:2", true)
	defer pFreshIn.Stop()
	defer cFreshIn.Close()

	h.mu.Lock()
	for _, p := range []*p2p.Peer{pStaleOut, pStaleIn, pTrustOut, pFreshOut, pFreshIn} {
		h.peers[p.ID()] = &peerState{peer: p, connState: peerStateHandshaked}
	}
	h.mu.Unlock()

	t0 := time.Now()
	h.checkBlockStall(t0) // captures initial head=0 timestamp
	h.checkBlockStall(t0.Add(80 * time.Millisecond))

	// With MaxPeers=5, retention=4, total=5 => evict 1 stale inbound + 1 stale outbound.
	for _, item := range []struct {
		name string
		conn stdnet.Conn
	}{
		{"stale-out", cStaleOut},
		{"stale-in", cStaleIn},
	} {
		code, payload, ok := readAppFrameFromPipe(t, item.conn)
		if !ok || code != p2p.MsgDisconnect {
			t.Fatalf("%s: expected MsgDisconnect on block stall, ok=%v code=%#x", item.name, ok, code)
		}
		var dm corepb.DisconnectMessage
		if err := proto.Unmarshal(payload, &dm); err != nil || dm.Reason != corepb.ReasonCode_TIME_OUT {
			t.Fatalf("%s: disconnect reason = %v err = %v, want TIME_OUT", item.name, dm.Reason, err)
		}
	}

	// Trusted and fresh peers must stay connected.
	for _, item := range []struct {
		name string
		conn stdnet.Conn
	}{
		{"trusted-out", cTrustOut},
		{"fresh-out", cFreshOut},
		{"fresh-in", cFreshIn},
	} {
		if _, _, ok := readAppFrameFromPipe(t, item.conn); ok {
			t.Fatalf("%s: expected trusted/fresh peer not to be evicted", item.name)
		}
	}
}

func TestHandlerRaceSafetyGraceWindowAndSyncTipGuard(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, nil, nil)
	h.StartStatusCheck()
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "grace:1", false, h)
	h.OnPeerConnected(peer)
	peer.Start()
	defer peer.Stop()

	// Transition peer to handshaked.
	h.mu.Lock()
	ps := h.peers[peer.ID()]
	ps.connState = peerStateHandshaked
	h.mu.Unlock()

	// Late in-flight sync block recorded in recentSyncBlocks must be ignored without BAD_PROTOCOL.
	blk := stubBlock(5, tcommon.Hash{0xaa})
	h.recordRecentSyncBlocks(peer, []tcommon.Hash{blk.Hash()})
	rawBlk, err := proto.Marshal(blk.Proto())
	if err != nil {
		t.Fatal(err)
	}
	h.handleBlock(peer, rawBlk)
	if cause := peer.DisconnectCause(); cause != "" {
		t.Fatalf("unexpected disconnect on late sync block in grace window: %q", cause)
	}

	// recordRemoteSyncTip prevents premature SYNC_BLOCK_CHAIN when localHead < lastRemoteSyncTip.
	h.recordRemoteSyncTip(peer, 100)
	if h.canSendFreshSyncChain(peer, 50) {
		t.Fatal("expected canSendFreshSyncChain=false when localHead < lastRemoteSyncTip")
	}
	if !h.canSendFreshSyncChain(peer, 100) {
		t.Fatal("expected canSendFreshSyncChain=true when localHead >= lastRemoteSyncTip")
	}

	// Concurrent Stop/disconnectPeer must not panic or race.
	h.disconnectPeer(peer, corepb.ReasonCode_TIME_OUT)
	h.disconnectPeer(peer, corepb.ReasonCode_BAD_PROTOCOL)
	h.Stop()
	h.Stop()
}

func TestHandleBlockUnlinkedTriggersSyncAndUpdatesPeerHead(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "unlinked-peer:1", false, h)
	peer.Start()
	defer peer.Stop()

	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:      peer,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   bc.CurrentBlock().Number(),
	}
	h.mu.Unlock()

	// Send a requested advertised block whose parent is missing (number=5 > localHead=0).
	var parentHash tcommon.Hash
	binary.BigEndian.PutUint64(parentHash[:8], 4)
	parentHash[31] = 0xaa
	blk := stubBlock(5, parentHash)
	h.mu.RLock()
	ps := h.peers[peer.ID()]
	h.mu.RUnlock()
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, blk.Hash(), time.Now())

	rawBlk, err := proto.Marshal(blk.Proto())
	if err != nil {
		t.Fatal(err)
	}
	h.handleBlock(peer, rawBlk)

	// Drain outbound SYNC_BLOCK_CHAIN frame so peer.Send doesn't block or fail pipe.
	code, _, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgSyncBlockChain {
		t.Fatalf("expected outbound MsgSyncBlockChain after ErrUnlinkedBlock, ok=%v code=%#x", ok, code)
	}

	h.mu.RLock()
	gotHead := ps.headNum
	gotHash := ps.headBlockID
	h.mu.RUnlock()
	if gotHead != blk.Number() || gotHash != blk.Hash() {
		t.Fatalf("peer head after handleBlock = (%d, %x), want (%d, %x)", gotHead, gotHash, blk.Number(), blk.Hash())
	}
	if !ss.IsSyncing() {
		t.Fatal("expected SyncService.IsSyncing() == true after ErrUnlinkedBlock adv block")
	}
}

func TestHedgedBlockFetchConsumesOfferAndSupportsMultiPeerRetry(t *testing.T) {
	bc := makeTestChain(t) // head = #0, next = #1
	h := NewTronHandler(bc, txpool.New(), nil)
	h.fetchBlockTimeout = 30 * time.Millisecond
	h.fetchBlockCheckInterval = 10 * time.Millisecond
	h.StartStatusCheck()
	defer h.Stop()

	makePeer := func(id string, lat time.Duration) (*p2p.Peer, *peerState, stdnet.Conn) {
		c1, c2 := stdnet.Pipe()
		p := p2p.NewPeer(c1, id, false, h)
		p.Start()
		ps := &peerState{peer: p, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		ps.recordBlockFetchLatency(lat)
		h.mu.Lock()
		h.peers[p.ID()] = ps
		h.mu.Unlock()
		return p, ps, c2
	}

	p1, ps1, c1 := makePeer("hedge-p1:18888", 10*time.Millisecond)
	defer p1.Stop()
	defer c1.Close()
	p2, ps2, c2 := makePeer("hedge-p2:18888", 20*time.Millisecond)
	defer p2.Stop()
	defer c2.Close()
	p3, ps3, c3 := makePeer("hedge-p3:18888", 30*time.Millisecond)
	defer p3.Stop()
	defer c3.Close()

	var nextID [32]byte
	binary.BigEndian.PutUint64(nextID[:8], 1)
	nextHash := tcommon.BytesToHash(nextID[:])
	invPayload, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{nextID[:]},
	})

	// p1 wins initial fetch (consumes p1's advBlockOffer); p2 and p3 record offers.
	h.handleInventory(p1, ps1, invPayload)
	code1, _, ok1 := readAppFrameFromPipe(t, c1)
	if !ok1 || code1 != p2p.MsgFetchInvData {
		t.Fatalf("expected initial fetch to p1, ok=%v code=%#x", ok1, code1)
	}
	if ps1.hasFreshAdvBlockOffer(nextHash, time.Now(), advReceiveTimeout) {
		t.Fatal("expected initial fetch to consume p1's advBlockOffer")
	}
	h.handleInventory(p2, ps2, invPayload)
	h.handleInventory(p3, ps3, invPayload)

	// 1st hedge targets faster backup p2 (attempt 2).
	code2, _, ok2 := readAppFrameFromPipe(t, c2)
	if !ok2 || code2 != p2p.MsgFetchInvData {
		t.Fatalf("expected 1st hedged fetch to p2, ok=%v code=%#x", ok2, code2)
	}
	// 2nd hedge targets remaining backup p3 (attempt 3).
	code3, _, ok3 := readAppFrameFromPipe(t, c3)
	if !ok3 || code3 != p2p.MsgFetchInvData {
		t.Fatalf("expected 2nd hedged fetch to p3, ok=%v code=%#x", ok3, code3)
	}
	// p1 must NEVER receive a second adv FETCH_INV_DATA (would trigger java-tron BAD_PROTOCOL).
	if codeDup, _, okDup := readAppFrameFromPipe(t, c1); okDup {
		t.Fatalf("unexpected duplicate fetch to p1: code=%#x", codeDup)
	}

	// Clearing next block fetch clears advRequested on all attempted peers.
	h.completeNextBlockFetch(nextHash)
	for _, ps := range []*peerState{ps1, ps2, ps3} {
		if ps.hasAdvRequest(nextHash) {
			t.Fatalf("expected advRequested cleared on %s after completeNextBlockFetch", ps.peer.ID())
		}
	}
}

func TestHandleInventoryUpdatesPeerHeadActivityAndSkipsKhaosOrphans(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)

	c1, c2 := stdnet.Pipe()
	p1 := p2p.NewPeer(c1, "inv-p1:18888", false, h)
	p1.Start()
	defer p1.Stop()
	defer c2.Close()

	c3, c4 := stdnet.Pipe()
	p2 := p2p.NewPeer(c3, "inv-p2:18888", false, h)
	p2.Start()
	defer p2.Stop()
	defer c4.Close()

	oldActivity := time.Now().Add(-time.Hour)
	ps1 := &peerState{peer: p1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 0}
	ps2 := &peerState{peer: p2, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 0}
	ps2.recordBlockActivity(oldActivity)
	h.mu.Lock()
	h.peers[p1.ID()] = ps1
	h.peers[p2.ID()] = ps2
	h.mu.Unlock()

	var id5 [32]byte
	binary.BigEndian.PutUint64(id5[:8], 5)
	inv5, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{id5[:]}})

	// p1 wins fetch; p2 only sends INV but must still have headNum and block activity updated.
	h.handleInventory(p1, ps1, inv5)
	if code, _, ok := readAppFrameFromPipe(t, c2); !ok || code != p2p.MsgFetchInvData {
		t.Fatalf("expected fetch to p1, ok=%v code=%#x", ok, code)
	}
	h.handleInventory(p2, ps2, inv5)

	if h.PeerHead(p2) != 5 {
		t.Fatalf("p2 head after INV = %d, want 5", h.PeerHead(p2))
	}
	if !ps2.effectiveBlockActivityAt().After(oldActivity) {
		t.Fatal("expected p2 block activity timestamp to refresh on INV(BLOCK) ahead of head")
	}

	// Implausible far-future INV height must NOT spoof peer headNum.
	var idSpoof [32]byte
	binary.BigEndian.PutUint64(idSpoof[:8], 999_999_999)
	invSpoof, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{idSpoof[:]}})
	h.handleInventory(p2, ps2, invSpoof)
	if h.PeerHead(p2) != 5 {
		t.Fatalf("spoofed INV mutated p2 head to %d, want 5", h.PeerHead(p2))
	}
	// Drain any outbound FETCH_INV_DATA triggered for invSpoof before testing orphan skip.
	_, _, _ = readAppFrameFromPipe(t, c4)

	// Linked side-chain block in KhaosDB must be skipped by handleInventory.
	forkB1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     1,
				Timestamp:  99999,
				ParentHash: bc.GetBlockByNumber(0).Hash().Bytes(),
			},
		},
	})
	if err := bc.InsertBlock(forkB1); err != nil {
		t.Fatalf("insert linked side-chain fork block: %v", err)
	}
	if !bc.HasBlockInKhaosDB(forkB1.Hash()) {
		t.Fatal("expected side-chain fork block present in KhaosDB")
	}
	forkHash := forkB1.Hash()
	invFork, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_BLOCK, Ids: [][]byte{forkHash[:]}})
	h.handleInventory(p2, ps2, invFork)
	if code, _, ok := readAppFrameFromPipe(t, c4); ok {
		t.Fatalf("expected handleInventory to skip KhaosDB side-chain block, got outbound code=%#x", code)
	}
}

func TestHandleHelloSkipsOneBlockGapAtLiveTipAndQuarantinesLaggingTimeout(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 5; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{MaxPeers: 10}, h)
	h.SetServer(srv)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	// Seed two existing synced adv peers so live-tip gap=1 check applies.
	for _, id := range []string{"adv-1:18888", "adv-2:18888"} {
		h.mu.Lock()
		h.peers[id] = &peerState{connState: peerStateHandshaked, headNum: 5}
		h.mu.Unlock()
	}

	// Peer with gap=1 (head=6 vs localHead=5) at live tip should NOT trigger full sync.
	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	pGap1 := p2p.NewPeer(c1, "198.51.100.81:18888", false, h)
	pGap1.Start()
	defer pGap1.Stop()
	h.mu.Lock()
	h.peers[pGap1.ID()] = &peerState{peer: pGap1, rl: p2p.NewRateLimiter(), connectedAt: time.Now()}
	h.mu.Unlock()

	genesisID := bc.GetBlockByNumber(0).ID()
	helloGap1, _ := proto.Marshal(&corepb.HelloMessage{
		Version:        p2p.ProtocolVersion,
		GenesisBlockId: &corepb.HelloMessage_BlockId{Hash: genesisID.Hash[:], Number: 0},
		HeadBlockId:    &corepb.HelloMessage_BlockId{Hash: tcommon.Hash{0x06}.Bytes(), Number: 6},
	})
	h.handleHello(pGap1, helloGap1)
	if ss.IsSyncing() {
		t.Fatal("expected gap=1 Hello at live tip not to start full sync session")
	}

	// BestSyncCandidate must skip peers whose lastRemoteSyncTip > localHead.
	h.recordRemoteSyncTip(pGap1, 6)
	h.mu.Lock()
	h.peers["adv-2:18888"].headNum = 6
	c3, c4 := stdnet.Pipe()
	defer c4.Close()
	pFresh := p2p.NewPeer(c3, "198.51.100.82:18888", false, h)
	pFresh.Start()
	defer pFresh.Stop()
	h.peers[pFresh.ID()] = &peerState{peer: pFresh, connState: peerStateHandshaked, headNum: 6}
	h.mu.Unlock()
	if got := h.BestSyncCandidate(nil); got == nil || got.ID() == pGap1.ID() {
		t.Fatalf("BestSyncCandidate picked peer blocked by lastRemoteSyncTip: %v", got)
	}

	// Outbound lagging peer disconnecting with TIME_OUT must be quarantined.
	c5, c6 := stdnet.Pipe()
	defer c6.Close()
	pLag := p2p.NewPeer(c5, "198.51.100.83:18888", false, h)
	pLag.Start()
	defer pLag.Stop()
	h.mu.Lock()
	h.peers[pLag.ID()] = &peerState{
		peer:        pLag,
		connState:   peerStateHandshaked,
		headNum:     1,
		connectedAt: time.Now().Add(-30 * time.Second),
	}
	h.mu.Unlock()
	discPayload, _ := proto.Marshal(&corepb.DisconnectMessage{Reason: corepb.ReasonCode_TIME_OUT})
	h.handleDisconnect(pLag, discPayload)
	if err := srv.AddPeer(pLag.ID()); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("expected short-lived TIME_OUT outbound peer to be quarantined, got err=%v", err)
	}

	// Healthy long-lived peer at tip disconnecting with TIME_OUT should NOT be quarantined.
	if shouldForgetPeerOnDisconnect(corepb.ReasonCode_TIME_OUT, false, 10*time.Minute, 88_500_000, 88_500_000) {
		t.Fatal("expected long-lived synced peer TIME_OUT not to be quarantined")
	}
	if !shouldForgetPeerOnDisconnect(corepb.ReasonCode_TIME_OUT, false, 10*time.Minute, 85_600_000, 88_500_000) {
		t.Fatal("expected far-lagging peer TIME_OUT to be quarantined")
	}
}

func TestHandleInventorySkipsRecentlyMinedTxAndStatusCheckDoesNotTimeoutPeer(t *testing.T) {
	bc := makeTestChain(t)
	pool := txpool.New()
	h := NewTronHandler(bc, pool, nil)
	defer h.Stop()

	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  time.Now().UnixMilli(),
			Expiration: time.Now().Add(time.Minute).UnixMilli(),
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
			}},
		},
	})
	minedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    1,
				Timestamp: time.Now().UnixMilli(),
			},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})
	pool.OnBlock(minedBlock)

	c1, c2 := stdnet.Pipe()
	p := p2p.NewPeer(c1, "198.51.100.90:18888", false, h)
	p.Start()
	defer p.Stop()
	defer c2.Close()

	ps := &peerState{peer: p, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[p.ID()] = ps
	h.mu.Unlock()

	txHash := tx.Hash()
	invPayload, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_TRX,
		Ids:  [][]byte{txHash[:]},
	})
	h.handleInventory(p, ps, invPayload)
	if code, _, ok := readAppFrameFromPipe(t, c2); ok {
		t.Fatalf("expected handleInventory to skip recently-mined tx, got outbound code=%#x", code)
	}

	// An expired advRequest for a tx that was already mined must be pruned
	// without disconnecting the peer for TIME_OUT.
	ps.recordAdvRequest(txHash, time.Now().Add(-30*time.Second))
	h.checkPeerStatus(time.Now())
	if code, _, ok := readAppFrameFromPipe(t, c2); ok {
		t.Fatalf("expected checkPeerStatus not to disconnect peer for recently-mined tx, got code=%#x", code)
	}
}

func TestHandleFetchInvDataTrxBypassesRateLimiterAndSyncBlockEnforcesIt(t *testing.T) {
	var buf bytes.Buffer
	prevLog := gtronlog.Root()
	defer gtronlog.SetDefault(prevLog)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelWarn)))

	bc := makeTestChain(t)
	var blockIDs [][]byte
	for i := int64(1); i <= 5; i++ {
		blk := stubBlock(i, bc.CurrentBlock().Hash())
		if err := bc.InsertBlockWithoutVerify(blk); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
		h := blk.Hash()
		blockIDs = append(blockIDs, h[:])
	}

	pool := txpool.New()
	bs := NewBroadcastService(nil)
	h := NewTronHandler(bc, pool, bs)
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	p := p2p.NewPeer(c1, "38.92.50.218:18888", false, h)
	p.Start()
	defer p.Stop()
	defer c2.Close()

	ps := &peerState{
		peer:             p,
		connState:        peerStateHandshaked,
		rl:               p2p.NewRateLimiter(),
		needSyncFromUs:   true,
		hasLastSync:      true,
		lastSyncBlockNum: 5,
	}
	h.mu.Lock()
	h.peers[p.ID()] = ps
	h.mu.Unlock()

	// Prepare 6 broadcast transactions (2x the 3/s sync FETCH_INV_DATA bucket)
	// and fetch them in 6 back-to-back FETCH_INV_DATA(TRX) messages.
	var txHashes []tcommon.Hash
	for i := 0; i < 6; i++ {
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  int64(1000 + i),
				Expiration: int64(60_000 + i),
				Contract: []*corepb.Transaction_Contract{{
					Type: corepb.Transaction_Contract_TransferContract,
				}},
			},
		})
		if err := pool.Add(tx); err != nil {
			t.Fatalf("pool.Add(%d): %v", i, err)
		}
		bs.BroadcastTx(tx)
		txHashes = append(txHashes, tx.Hash())
	}
	h.RecordAdvSpread(p, corepb.Inventory_TRX, txHashes)

	for i, hash := range txHashes {
		payload, _ := proto.Marshal(&corepb.Inventory{
			Type: corepb.Inventory_TRX,
			Ids:  [][]byte{hash[:]},
		})
		h.handleFetchInvData(p, ps, payload)
		code, _, ok := readAppFrameFromPipe(t, c2)
		if !ok || code != p2p.MsgTrxs {
			t.Fatalf("trx fetch %d: expected MsgTrxs without 3/s rate-limit drop, ok=%v code=%#x", i, ok, code)
		}
	}
	if strings.Contains(buf.String(), `msg="Peer message rate-limit drops"`) {
		t.Fatalf("unexpected rate-limit warning for adv TRX fetches:\n%s", buf.String())
	}
	if strings.Contains(buf.String(), `msg="Peer fetching excessive transactions in 10s"`) {
		t.Fatalf("unexpected excessive-fetch warning when fetchCount <= maxCount:\n%s", buf.String())
	}

	// A 7th TRX spread outside the 60s broadcaster window pushes fetchCount (7)
	// above maxCount (6): warn once (rate-limited) without dropping the response.
	for i := 0; i < 2; i++ {
		staleTx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  int64(2000 + i),
				Expiration: int64(60_000 + i),
				Contract: []*corepb.Transaction_Contract{{
					Type: corepb.Transaction_Contract_TransferContract,
				}},
			},
		})
		if err := pool.Add(staleTx); err != nil {
			t.Fatalf("pool.Add(stale %d): %v", i, err)
		}
		staleHash := staleTx.Hash()
		h.RecordAdvSpread(p, corepb.Inventory_TRX, []tcommon.Hash{staleHash})
		payload, _ := proto.Marshal(&corepb.Inventory{
			Type: corepb.Inventory_TRX,
			Ids:  [][]byte{staleHash[:]},
		})
		h.handleFetchInvData(p, ps, payload)
		code, _, ok := readAppFrameFromPipe(t, c2)
		if !ok || code != p2p.MsgTrxs {
			t.Fatalf("excessive trx fetch %d must warn-only and still reply MsgTrxs, ok=%v code=%#x", i, ok, code)
		}
	}
	if got := strings.Count(buf.String(), `msg="Peer fetching excessive transactions in 10s"`); got != 1 {
		t.Fatalf("excessive-fetch warn count = %d, want 1 (rate-limited):\n%s", got, buf.String())
	}

	// Sync (!isAdv) block fetches on the same peer must still have the full 3/s
	// bucket intact: first 3 succeed, 4th is rate-limited and logged.
	buf.Reset()
	for i := 0; i < 4; i++ {
		payload, _ := proto.Marshal(&corepb.Inventory{
			Type: corepb.Inventory_BLOCK,
			Ids:  [][]byte{blockIDs[i]},
		})
		h.handleFetchInvData(p, ps, payload)
		code, _, ok := readAppFrameFromPipe(t, c2)
		if !ok || code != p2p.MsgBlock {
			t.Fatalf("sync block fetch %d: expected MsgBlock, ok=%v code=%#x", i, ok, code)
		}
	}
	fifthPayload, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{blockIDs[4]},
	})
	h.handleFetchInvData(p, ps, fifthPayload)
	if code, payload, ok := readAppFrameFromPipe(t, c2); !ok || code != p2p.MsgDisconnect {
		t.Fatalf("5th rapid sync block fetch should disconnect BAD_PROTOCOL (java-tron parity), ok=%v code=%#x", ok, code)
	} else {
		var dm corepb.DisconnectMessage
		if err := proto.Unmarshal(payload, &dm); err != nil || dm.Reason != corepb.ReasonCode_BAD_PROTOCOL {
			t.Fatalf("5th rapid sync block fetch disconnect reason = %v (err=%v), want BAD_PROTOCOL", dm.Reason, err)
		}
	}
	if !strings.Contains(buf.String(), `msg="Peer message rate-limit drops"`) {
		t.Fatalf("expected rate-limit warning for 5th rapid sync block fetch, got:\n%s", buf.String())
	}
}

// TestCheckBlockStallBreaksSyncingLaggingFullOutboundDeadlock reproduces the
// 2026-12-06 pure-outbound (inbound=0, outbound=20==MaxOutboundPeers) deadlock:
// when SyncService.IsSyncing()==true and every outbound peer lags at or below
// localHead, checkBlockStall must still evict a lagging outbound peer and
// quarantine it so the dialer can open fresh outbound connections — while
// never evicting during legitimate catch-up (advancing head), history
// backpressure (StallRecoveryBlocked), or sticky pause.
func TestCheckBlockStallBreaksSyncingLaggingFullOutboundDeadlock(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 10; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{
		MaxPeers:             30,
		MaxOutboundPeers:     20,
		MinActiveConnections: 3,
	}, h)
	h.SetServer(srv)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	h.blockStallThreshold = 60 * time.Millisecond
	h.stallEvictInterval = 15 * time.Millisecond

	const totalOut = 20
	peers := make([]*p2p.Peer, totalOut)
	conns := make([]stdnet.Conn, totalOut)
	baseAct := time.Now().Add(-time.Minute)
	h.mu.Lock()
	for i := 0; i < totalOut; i++ {
		c1, c2 := stdnet.Pipe()
		p := p2p.NewPeer(c1, fmt.Sprintf("198.51.100.%d:18888", i+1), false, h)
		p.Start()
		peers[i] = p
		conns[i] = c2
		ps := &peerState{
			peer:      p,
			connState: peerStateHandshaked,
			rl:        p2p.NewRateLimiter(),
			headNum:   uint64(5 + (i % 5)), // all <= localHead (10)
		}
		ps.recordBlockActivity(baseAct.Add(time.Duration(i) * time.Second))
		h.peers[p.ID()] = ps
	}
	h.mu.Unlock()
	t.Cleanup(func() {
		for i := 0; i < totalOut; i++ {
			peers[i].Stop()
			conns[i].Close()
		}
	})

	// Put sync into active syncing=true state.
	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.mu.Unlock()

	t0 := time.Now()
	h.checkBlockStall(t0) // capture head=10
	// All 20 outbound peers are <= localHead: stallThreshold (60ms) must evict oldest lagging peer (peers[0]).
	h.checkBlockStall(t0.Add(70 * time.Millisecond))

	code, payload, ok := readAppFrameFromPipe(t, conns[0])
	if !ok || code != p2p.MsgDisconnect {
		t.Fatalf("expected oldest lagging outbound peer to be evicted during stalled syncing, ok=%v code=%#x", ok, code)
	}
	var dm corepb.DisconnectMessage
	if err := proto.Unmarshal(payload, &dm); err != nil || dm.Reason != corepb.ReasonCode_TIME_OUT {
		t.Fatalf("eviction disconnect reason = %v err=%v, want TIME_OUT", dm.Reason, err)
	}
	if err := srv.AddPeer(peers[0].ID()); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("expected evicted lagging outbound peer to be quarantined, got err=%v", err)
	}

	// Remove peers[0] from h.peers and promote peers[1] ahead of localHead (headNum=50).
	h.mu.Lock()
	delete(h.peers, peers[0].ID())
	h.peers[peers[1].ID()].headNum = 50
	h.peers[peers[1].ID()].recordBlockActivity(baseAct) // oldest activity, yet ahead of head!
	h.mu.Unlock()

	// When a peer IS ahead of head (bestPeerHead=50 > 10), 1.5x threshold (90ms) must NOT evict.
	h.checkBlockStall(t0.Add(95 * time.Millisecond))
	for i := 1; i < totalOut; i++ {
		if ps := h.lookupPeerState(peers[i]); ps != nil && ps.closing.Load() {
			t.Fatalf("peer %d evicted prematurely at 1.5x threshold while bestPeerHead > head", i)
		}
	}

	// Past 2x threshold (120ms), eviction runs and MUST prefer lagging peer peers[2]
	// (headNum<=10) over peers[1] (headNum=50) even though peers[1] had older activity!
	h.checkBlockStall(t0.Add(140 * time.Millisecond))
	if code2, _, ok2 := readAppFrameFromPipe(t, conns[2]); !ok2 || code2 != p2p.MsgDisconnect {
		t.Fatalf("expected lagging peer[2] evicted ahead of higher-head peer[1], ok=%v code=%#x", ok2, code2)
	}
	if ps1 := h.lookupPeerState(peers[1]); ps1 != nil && ps1.closing.Load() {
		t.Fatal("higher-head peer[1] should not be evicted while lagging peers exist")
	}

	// Verify backpressure (StallRecoveryBlocked) suppresses eviction and resets grace clock.
	h.mu.Lock()
	delete(h.peers, peers[2].ID())
	h.mu.Unlock()
	var steps atomic.Uint64
	steps.Store(20)
	ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:               true,
		StateJournalHighSteps: 16,
		StateJournalLowSteps:  8,
		Probes: maintenance.BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) { return 0, steps.Load() },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ss.ConfigureBackpressure(ctrl); err != nil {
		t.Fatal(err)
	}
	_ = ctrl.Evaluate()
	if !ss.StallRecoveryBlocked() {
		t.Fatal("expected StallRecoveryBlocked() == true under backpressure")
	}
	tBlocked := t0.Add(300 * time.Millisecond)
	h.checkBlockStall(tBlocked)
	for i := 3; i < totalOut; i++ {
		if ps := h.lookupPeerState(peers[i]); ps != nil && ps.closing.Load() {
			t.Fatalf("peer %d evicted while StallRecoveryBlocked() == true", i)
		}
	}
	// Clear backpressure: first tick after resume resets the grace clock (no immediate eviction).
	steps.Store(4)
	ctrl.NotifyProgress()
	h.checkBlockStall(tBlocked.Add(200 * time.Millisecond))
	for i := 3; i < totalOut; i++ {
		if ps := h.lookupPeerState(peers[i]); ps != nil && ps.closing.Load() {
			t.Fatalf("peer %d evicted immediately after leaving StallRecoveryBlocked", i)
		}
	}
}

// TestCheckBlockStallNotStarvedByZeroBlockWatchdogSync verifies that periodic
// zero-block sync sessions (e.g. 30s watchdog-stall probes when all peers lag)
// do NOT reset lastHeadChangeAt and starve the 60s stall eviction threshold.
func TestCheckBlockStallNotStarvedByZeroBlockWatchdogSync(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 5; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{
		MaxPeers:             10,
		MaxOutboundPeers:     10,
		MinActiveConnections: 1,
	}, h)
	h.SetServer(srv)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	h.blockStallThreshold = 60 * time.Millisecond
	h.stallEvictInterval = 15 * time.Millisecond

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	p1 := p2p.NewPeer(c1, "198.51.100.101:18888", false, h)
	p1.Start()
	defer p1.Stop()

	c3, c4 := stdnet.Pipe()
	defer c4.Close()
	p2 := p2p.NewPeer(c3, "198.51.100.102:18888", false, h)
	p2.Start()
	defer p2.Stop()

	base := time.Now().Add(-time.Minute)
	ps1 := &peerState{peer: p1, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 4}
	ps1.recordBlockActivity(base)
	ps2 := &peerState{peer: p2, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 5}
	ps2.recordBlockActivity(base.Add(time.Second))
	h.mu.Lock()
	h.peers[p1.ID()] = ps1
	h.peers[p2.ID()] = ps2
	h.mu.Unlock()

	t0 := time.Now()
	h.checkBlockStall(t0) // head=5

	// Simulate a 0-block watchdog sync probe at t0+30ms that finishes at t0+40ms without advancing head.
	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.mu.Unlock()
	h.checkBlockStall(t0.Add(35 * time.Millisecond))
	ss.mu.Lock()
	ss.syncing.Store(false)
	ss.mu.Unlock()
	h.checkBlockStall(t0.Add(45 * time.Millisecond))

	// At t0+65ms (65ms since t0, only 20ms after the 0-block probe), eviction MUST fire.
	h.checkBlockStall(t0.Add(65 * time.Millisecond))
	if code, _, ok := readAppFrameFromPipe(t, c2); !ok || code != p2p.MsgDisconnect {
		t.Fatalf("0-block sync probe starved stall eviction: ok=%v code=%#x", ok, code)
	}
}

// TestHandleInventoryUpdatesPeerHeadWhileSyncingWithoutFetching ensures
// plausible higher INV(BLOCK) announcements still refresh peer head tracking
// during active sync without issuing adv fetches.
func TestHandleInventoryUpdatesPeerHeadWhileSyncingWithoutFetching(t *testing.T) {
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
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.120:18888", false, h)
	peer.Start()
	defer peer.Stop()

	ps := &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter(), headNum: 5}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.mu.Unlock()

	var blkID tcommon.Hash
	binary.BigEndian.PutUint64(blkID[:8], 12)
	blkID[31] = 0x77
	invPayload, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{blkID[:]},
	})
	h.handleInventory(peer, ps, invPayload)

	if got := h.PeerHead(peer); got != 12 {
		t.Fatalf("PeerHead after INV(BLOCK) during sync = %d, want 12", got)
	}
	if code, _, ok := readAppFrameFromPipe(t, c2); ok {
		t.Fatalf("expected no adv fetch while syncing, got outbound code=%#x", code)
	}
}

// TestFallbackSyncCandidatesRanksHighestEligiblePeerFirst verifies watchdog
// fallback selection prefers eligible near-tip peers over ancient or blocked peers.
func TestFallbackSyncCandidatesRanksHighestEligiblePeerFirst(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 10; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	h := NewTronHandler(bc, nil, nil)
	defer h.Stop()

	makePeer := func(id string) *p2p.Peer {
		c1, c2 := stdnet.Pipe()
		t.Cleanup(func() { c1.Close(); c2.Close() })
		return p2p.NewPeer(c1, id, false, h)
	}
	pAncient := makePeer("ancient:1")
	pBlocked := makePeer("blocked:2")
	pMid := makePeer("mid:3")
	pBest := makePeer("best:4")

	now := time.Now()
	h.mu.Lock()
	h.peers[pAncient.ID()] = &peerState{peer: pAncient, connState: peerStateHandshaked, headNum: 2}
	h.peers[pBlocked.ID()] = &peerState{peer: pBlocked, connState: peerStateHandshaked, headNum: 10, lastRemoteSyncTip: 20}
	psMid := &peerState{peer: pMid, connState: peerStateHandshaked, headNum: 9}
	psMid.recordBlockActivity(now.Add(-5 * time.Second))
	h.peers[pMid.ID()] = psMid
	psBest := &peerState{peer: pBest, connState: peerStateHandshaked, headNum: 10}
	psBest.recordBlockActivity(now)
	h.peers[pBest.ID()] = psBest
	h.mu.Unlock()

	got := h.FallbackSyncCandidates()
	if len(got) != 4 {
		t.Fatalf("FallbackSyncCandidates len = %d, want 4", len(got))
	}
	if got[0].ID() != pBest.ID() {
		t.Fatalf("FallbackSyncCandidates[0] = %s, want %s", got[0].ID(), pBest.ID())
	}
	if got[3].ID() != pBlocked.ID() {
		t.Fatalf("ineligible peer should rank last, got %s", got[3].ID())
	}
}

// TestCompareRankedSyncCandidatesStrictWeakOrder (P2-7) verifies that
// compareRankedSyncCandidates eliminates the A<C<B<A non-transitivity cycle and
// satisfies all strict-weak-order axioms (irreflexivity, asymmetry/antisymmetry,
// transitivity, and transitivity of equivalence) exhaustively across a structured
// Cartesian candidate space as well as randomized triples and sort permutations.
func TestCompareRankedSyncCandidatesStrictWeakOrder(t *testing.T) {
	checkAxiomsOnTriple := func(a, b, c rankedSyncCandidate) {
		t.Helper()
		if compareRankedSyncCandidates(a, a) {
			t.Fatalf("irreflexivity violated for %+v", a)
		}
		ab := compareRankedSyncCandidates(a, b)
		ba := compareRankedSyncCandidates(b, a)
		if ab && ba {
			t.Fatalf("asymmetry/antisymmetry violated for a=%+v b=%+v", a, b)
		}
		bc := compareRankedSyncCandidates(b, c)
		ac := compareRankedSyncCandidates(a, c)
		if ab && bc && !ac {
			t.Fatalf("transitivity violated: a<b && b<c but !(a<c)\na=%+v\nb=%+v\nc=%+v", a, b, c)
		}
		ca := compareRankedSyncCandidates(c, a)
		cb := compareRankedSyncCandidates(c, b)
		eqAB := !ab && !ba
		eqBC := !bc && !cb
		eqAC := !ac && !ca
		if eqAB && eqBC && !eqAC {
			t.Fatalf("equivalence transitivity violated: a~b && b~c but !(a~c)\na=%+v\nb=%+v\nc=%+v", a, b, c)
		}
	}

	// 1) Explicit regression for the audit cycle A<C<B<A (Codex F07 / DSH F12).
	candA := rankedSyncCandidate{
		coversBatch:  true,
		penalized:    false,
		expectedComp: 3000 * time.Millisecond,
		headNum:      200,
		latencyMs:    50,
		peerID:       "peer-a",
	}
	candB := rankedSyncCandidate{
		coversBatch:  true,
		penalized:    true,
		expectedComp: 1500 * time.Millisecond,
		headNum:      200,
		latencyMs:    50,
		peerID:       "peer-b",
	}
	candC := rankedSyncCandidate{
		coversBatch:  false,
		penalized:    false,
		expectedComp: 300 * time.Millisecond,
		headNum:      150,
		latencyMs:    50,
		peerID:       "peer-c",
	}
	for _, x := range []rankedSyncCandidate{candA, candB, candC} {
		for _, y := range []rankedSyncCandidate{candA, candB, candC} {
			for _, z := range []rankedSyncCandidate{candA, candB, candC} {
				checkAxiomsOnTriple(x, y, z)
			}
		}
	}
	perms := [][]rankedSyncCandidate{
		{candA, candB, candC},
		{candA, candC, candB},
		{candB, candA, candC},
		{candB, candC, candA},
		{candC, candA, candB},
		{candC, candB, candA},
	}
	for idx, p := range perms {
		cp := append([]rankedSyncCandidate(nil), p...)
		sort.Slice(cp, func(i, j int) bool {
			return compareRankedSyncCandidates(cp[i], cp[j])
		})
		if cp[0].peerID != "peer-a" || cp[1].peerID != "peer-c" || cp[2].peerID != "peer-b" {
			t.Fatalf("perm %d sorted to [%s, %s, %s], want [peer-a, peer-c, peer-b]",
				idx, cp[0].peerID, cp[1].peerID, cp[2].peerID)
		}
	}

	// 2) Exhaustive property check over all 96^3 = 884,736 ordered triples in a
	// Cartesian grid covering all boolean combinations and tie boundaries.
	var grid []rankedSyncCandidate
	for _, covers := range []bool{false, true} {
		for _, pen := range []bool{false, true} {
			for _, ec := range []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second} {
				for _, head := range []uint64{120, 200} {
					for _, lat := range []int64{10, 80} {
						for _, pid := range []string{"p1", "p2"} {
							grid = append(grid, rankedSyncCandidate{
								headNum:      head,
								peerID:       pid,
								expectedComp: ec,
								latencyMs:    lat,
								coversBatch:  covers,
								penalized:    pen,
							})
						}
					}
				}
			}
		}
	}
	for i := range grid {
		for j := range grid {
			for k := range grid {
				checkAxiomsOnTriple(grid[i], grid[j], grid[k])
			}
		}
	}

	// 3) Randomized property check over 100,000 triples (including real *peerState
	// pointers) and sort permutation invariance across 50 random shuffles.
	rng := rand.New(rand.NewSource(0x5eed2026))
	peerPool := make([]*peerState, 8)
	for i := range peerPool {
		c1, c2 := stdnet.Pipe()
		t.Cleanup(func() { _ = c1.Close(); _ = c2.Close() })
		p := p2p.NewPeer(c1, fmt.Sprintf("rand-peer-%02d", i), false, nil)
		peerPool[i] = &peerState{
			peer:    p,
			headNum: uint64(100 + (i%4)*50),
		}
	}
	randomCand := func() rankedSyncCandidate {
		usePS := rng.Intn(2) == 0
		var ps *peerState
		if usePS {
			ps = peerPool[rng.Intn(len(peerPool))]
		}
		return rankedSyncCandidate{
			ps:           ps,
			headNum:      uint64(100 + rng.Intn(5)*25),
			peerID:       fmt.Sprintf("rand-peer-%02d", rng.Intn(8)),
			expectedComp: time.Duration(rng.Intn(8)) * 125 * time.Millisecond,
			latencyMs:    int64(rng.Intn(5)) * 20,
			coversBatch:  rng.Intn(2) == 0,
			penalized:    rng.Intn(2) == 0,
		}
	}
	for iter := 0; iter < 100_000; iter++ {
		checkAxiomsOnTriple(randomCand(), randomCand(), randomCand())
	}

	sample := make([]rankedSyncCandidate, 32)
	for i := range sample {
		sample[i] = randomCand()
		sample[i].ps = nil
		sample[i].peerID = fmt.Sprintf("unique-peer-%02d", i)
	}
	baseline := append([]rankedSyncCandidate(nil), sample...)
	sort.Slice(baseline, func(i, j int) bool {
		return compareRankedSyncCandidates(baseline[i], baseline[j])
	})
	for s := 0; s < 50; s++ {
		perm := append([]rankedSyncCandidate(nil), sample...)
		rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
		sort.Slice(perm, func(i, j int) bool {
			return compareRankedSyncCandidates(perm[i], perm[j])
		})
		for i := range perm {
			if perm[i].peerID != baseline[i].peerID {
				t.Fatalf("shuffle %d index %d produced %s, want %s", s, i, perm[i].peerID, baseline[i].peerID)
			}
		}
	}
}

func TestProcessIncomingTx_NonPoisoningNoRetryAndPoisoningBounded(t *testing.T) {
	bc := makeTestChain(t)
	bc.SetEngine(dpos.New(bc))
	h := NewTronHandler(bc, txpool.New(), nil)
	t.Cleanup(func() { h.Stop() })

	newHandshakedPeer := func(id string) (*p2p.Peer, stdnet.Conn) {
		ca, cb := stdnet.Pipe()
		p := p2p.NewPeer(ca, id, false, h)
		p.Start()
		t.Cleanup(func() {
			p.Stop()
			_ = cb.Close()
		})
		h.OnPeerConnected(p)
		h.mu.Lock()
		h.peers[id].connState = peerStateHandshaked
		h.mu.Unlock()
		return p, cb
	}

	peerA, connA := newHandshakedPeer("198.51.100.1:18888")
	peerB, connB := newHandshakedPeer("198.51.100.2:18888")
	peerC, connC := newHandshakedPeer("198.51.100.3:18888")
	peerD, connD := newHandshakedPeer("198.51.100.4:18888")

	// Drain initial HELLO frames before checking that non-poisoning failure sends no FETCH_INV_DATA.
	drainHello := func(c stdnet.Conn) {
		_ = c.SetReadDeadline(time.Now().Add(40 * time.Millisecond))
		for {
			code, _, ok := readAppFrameFromPipe(t, c)
			if !ok || code != p2p.MsgHello {
				break
			}
		}
		_ = c.SetReadDeadline(time.Time{})
	}
	for _, c := range []stdnet.Conn{connA, connB, connC, connD} {
		drainHello(c)
	}

	// 1) Non-poisoning validation error (expired tx):
	//    must NOT disconnect peerA and must NOT send FETCH_INV_DATA to peerB (prevents infinite ping-pong).
	nonPoisonTx := makeSignedTransferTx(1)
	if err := bc.ValidateTransaction(nonPoisonTx); err == nil || isTxPoisoningError(err) {
		t.Fatalf("expected non-poisoning ValidateTransaction error for expired tx, got %v", err)
	}
	nonPoisonHash := nonPoisonTx.Hash()
	h.lookupPeerState(peerA).recordAdvReceive(corepb.Inventory_TRX, nonPoisonHash)
	h.lookupPeerState(peerB).recordAdvReceive(corepb.Inventory_TRX, nonPoisonHash)

	h.processIncomingTx(peerA, nonPoisonTx)

	if h.lookupPeerState(peerA).closing.Load() {
		t.Fatal("non-poisoning tx failure must not disconnect honest peerA")
	}
	_ = connB.SetReadDeadline(time.Now().Add(40 * time.Millisecond))
	for {
		code, _, ok := readAppFrameFromPipe(t, connB)
		if !ok {
			break
		}
		if code == p2p.MsgFetchInvData {
			t.Fatal("unexpected MsgFetchInvData retry sent to peerB on non-poisoning tx failure")
		}
	}
	_ = connB.SetReadDeadline(time.Time{})

	// 2) Poisoning validation error (ErrNoContract): must disconnect sender and
	//    retry from alternate peers, bounded strictly by maxPoisonedTxRetries.
	poisonTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{},
	})
	if err := bc.ValidateTransaction(poisonTx); err == nil || !isTxPoisoningError(err) {
		t.Fatalf("expected poisoning ValidateTransaction error for 0-contract tx, got %v", err)
	}
	poisonHash := poisonTx.Hash()
	for _, p := range []*p2p.Peer{peerA, peerB, peerC, peerD} {
		h.lookupPeerState(p).recordAdvReceive(corepb.Inventory_TRX, poisonHash)
	}

	readFetchCh := func(c stdnet.Conn) <-chan byte {
		ch := make(chan byte, 4)
		go func() {
			for {
				_ = c.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
				code, _, ok := readAppFrameFromPipe(t, c)
				if !ok {
					close(ch)
					return
				}
				ch <- code
			}
		}()
		return ch
	}
	chB := readFetchCh(connB)
	chC := readFetchCh(connC)
	chD := readFetchCh(connD)
	// Drain connA so peerA's Disconnect send never blocks on net.Pipe.
	_ = readFetchCh(connA)

	h.processIncomingTx(peerA, poisonTx)
	// Clear per-peer advRequest state between simulated deliveries so map
	// iteration order can never collide with an earlier peer's pending request
	// and starve the second retry deterministically.
	for _, p := range []*p2p.Peer{peerB, peerC, peerD} {
		h.lookupPeerState(p).clearAdvRequest(poisonHash)
	}
	h.clearAdvFetching(poisonHash)
	h.processIncomingTx(peerB, poisonTx)
	for _, p := range []*p2p.Peer{peerC, peerD} {
		h.lookupPeerState(p).clearAdvRequest(poisonHash)
	}
	h.clearAdvFetching(poisonHash)
	h.processIncomingTx(peerC, poisonTx)

	fetches := 0
	for _, ch := range []<-chan byte{chB, chC, chD} {
		for code := range ch {
			if code == p2p.MsgFetchInvData {
				fetches++
			}
		}
	}
	if fetches != maxPoisonedTxRetries {
		t.Fatalf("poisoned tx retry fetches = %d, want %d (bounded)", fetches, maxPoisonedTxRetries)
	}
}

func TestHandleBlock_RecentHedgedBlockSurvivesSyncPrecheck(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	t.Cleanup(func() {
		ss.Stop()
		h.Stop()
	})

	ca, cb := stdnet.Pipe()
	peer := p2p.NewPeer(ca, "198.51.100.77:18888", false, h)
	peer.Start()
	defer peer.Stop()
	defer cb.Close()
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := cb.Read(buf); err != nil {
				return
			}
		}
	}()
	h.OnPeerConnected(peer)
	h.mu.Lock()
	h.peers[peer.ID()].connState = peerStateHandshaked
	h.mu.Unlock()

	// Build a valid child of genesis (makeTestChain uses nil engine so block 1 inserts cleanly).
	blk := stubBlock(1, bc.CurrentBlock().Hash())
	rawBlk, err := proto.Marshal(blk.Proto())
	if err != nil {
		t.Fatalf("marshal stub block: %v", err)
	}

	// Register an active sync hedge on peer at the same block height with a
	// different hash so syncService.HandleRawBlockChecked enters
	// checkMismatchedHedgeResponseLocked -> hasPeerAdvBlockRequest(peer, blk.Hash()).
	otherHash := tcommon.Hash{0xee}
	ss.mu.Lock()
	ss.ensureSessionMapsLocked()
	ss.syncing.Store(true)
	ss.peers[peer.ID()] = &syncPeerState{peer: peer}
	ss.activeHedges = map[uint64]*syncHedgeBatch{
		1: {
			id:            1,
			hedgePeer:     peer,
			hedgePeerID:   peer.ID(),
			batchStart:    1,
			batchEnd:      1,
			pending:       map[tcommon.Hash]types.BlockID{otherHash: {Num: 1, Hash: otherHash}},
			expectedByNum: map[uint64]tcommon.Hash{1: otherHash},
		},
	}
	ss.mu.Unlock()

	// Register a single-use recentHedgedBlocks entitlement for peer.
	h.fetchBlockMu.Lock()
	h.recentHedgedBlocks[blk.Hash()] = recentHedgedEntry{
		peers:     map[*p2p.Peer]struct{}{peer: {}},
		expiresAt: time.Now().Add(time.Minute),
	}
	h.fetchBlockMu.Unlock()

	// Non-destructive peek used by sync must NOT consume recentHedgedBlocks.
	if !h.hasPeerAdvBlockRequest(peer, blk.Hash()) {
		t.Fatal("expected hasPeerAdvBlockRequest to see recentHedgedBlocks entitlement")
	}
	if !h.hasPeerAdvBlockRequest(peer, blk.Hash()) {
		t.Fatal("hasPeerAdvBlockRequest destructively consumed recentHedgedBlocks entitlement")
	}

	// handleBlock enters syncService.HandleRawBlockChecked first (which checks
	// hasPeerAdvBlockRequest) and then consumes hasHedgedBlockEntitlement;
	// honest peer must NOT be disconnected as unsolicited.
	h.handleBlock(peer, rawBlk)
	if ps := h.lookupPeerState(peer); ps != nil && ps.closing.Load() {
		t.Fatal("honest peer delivering recentHedgedBlocks adv block was falsely disconnected")
	}
}
