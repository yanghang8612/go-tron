package net

import (
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	stdnet "net"
	"strings"
	"syscall"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestRelayServiceHelloFillVerifyReplayAndDirectBroadcast(t *testing.T) {
	bc := makeTestChain(t)
	dp := bc.DynProps()
	dp.Set("allow_multi_sign", 0)
	bc.SetDynPropsCacheForTest(dp)

	srKey, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	srAddr := crypto.PubkeyToAddress(&srKey.PublicKey)

	// Set active witness schedule [w0Addr, srAddr] so nextWitnesses(w0Addr, 1) resolves srAddr.
	w0Key, _ := ethcrypto.GenerateKey()
	w0Addr := crypto.PubkeyToAddress(&w0Key.PublicKey)
	bc.SetActiveWitnessesForTest([]tcommon.Address{w0Addr, srAddr})

	h := NewTronHandler(bc, txpool.New(), nil)
	srv := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0"}, h)
	h.SetServer(srv)

	relay := NewRelayService(bc, h, RelayConfig{
		FastForward:       true,
		FastForwardNodes:  []string{"198.51.100.77:18888"},
		MaxFastForwardNum: 1,
		WitnessKey:        srKey,
		WitnessAddress:    srAddr,
	})
	h.SetRelayService(relay)

	c1, c2 := stdnet.Pipe()
	peer := p2p.NewPeer(c1, "198.51.100.77:18888", false, h)
	peer.Start()
	defer peer.Stop()
	defer c2.Close()

	// Configured inbound relay IPs MUST be signed (matching java-tron
	// RelayService.fillHelloMessage), while unconfigured inbound IPs and
	// wrong-port outbound peers must never be signed.
	inC1, inC2 := stdnet.Pipe()
	inboundPeer := p2p.NewPeer(inC1, "198.51.100.77:54321", true, h)
	defer inC1.Close()
	defer inC2.Close()
	helloInbound := h.buildHello()
	relay.FillHelloMessage(helloInbound, inboundPeer)
	if len(helloInbound.Address) != tcommon.AddressLength || len(helloInbound.Signature) != 65 {
		t.Fatalf("FillHelloMessage must sign configured inbound relay Hello: addrLen=%d sigLen=%d", len(helloInbound.Address), len(helloInbound.Signature))
	}

	unconfC1, unconfC2 := stdnet.Pipe()
	unconfInbound := p2p.NewPeer(unconfC1, "198.51.100.99:54321", true, h)
	defer unconfC1.Close()
	defer unconfC2.Close()
	helloUnconf := h.buildHello()
	relay.FillHelloMessage(helloUnconf, unconfInbound)
	if len(helloUnconf.Address) != 0 || len(helloUnconf.Signature) != 0 {
		t.Fatal("FillHelloMessage must not sign unconfigured inbound peer Hello")
	}

	wrongPortC1, wrongPortC2 := stdnet.Pipe()
	wrongPortPeer := p2p.NewPeer(wrongPortC1, "198.51.100.77:19999", false, h)
	defer wrongPortC1.Close()
	defer wrongPortC2.Close()
	helloWrongPort := h.buildHello()
	relay.FillHelloMessage(helloWrongPort, wrongPortPeer)
	if len(helloWrongPort.Address) != 0 || len(helloWrongPort.Signature) != 0 {
		t.Fatal("FillHelloMessage must require matching port when configured with host:port")
	}

	hello := h.buildHello()
	relay.FillHelloMessage(hello, peer)
	if len(hello.Address) != tcommon.AddressLength || len(hello.Signature) != 65 {
		t.Fatalf("FillHelloMessage failed: addrLen=%d sigLen=%d", len(hello.Address), len(hello.Signature))
	}

	// 1) Stale timestamp fails.
	stale := proto.Clone(hello).(*corepb.HelloMessage)
	stale.Timestamp = time.Now().Add(-10 * time.Minute).UnixMilli()
	if _, ok := relay.CheckHelloMessage(stale, peer); ok {
		t.Fatal("expected stale timestamp Hello to fail CheckHelloMessage")
	}

	// 2) Valid Hello passes, defers dynamic trust to OnRelayPeerAuthenticated, and rejects replay with <= timestamp.
	gotAddr, ok := relay.CheckHelloMessage(hello, peer)
	if !ok || gotAddr != srAddr {
		t.Fatalf("CheckHelloMessage = (%x, %v), want (%x, true)", gotAddr, ok, srAddr)
	}
	if srv.IsTrustedPeer(peer) {
		t.Fatal("CheckHelloMessage must not prematurely grant dynamic trust before peerStateHandshaked")
	}
	relay.OnRelayPeerAuthenticated(peer)
	if !srv.IsTrustedPeer(peer) {
		t.Fatal("expected OnRelayPeerAuthenticated to dynamically trust peer")
	}
	if _, ok := relay.CheckHelloMessage(hello, peer); ok {
		t.Fatal("expected replayed timestamp Hello to fail CheckHelloMessage")
	}

	// 3) Unknown non-witness fails.
	otherKey, _ := ethcrypto.GenerateKey()
	nonWitness := NewRelayService(bc, h, RelayConfig{FastForward: true, WitnessKey: otherKey})
	badHello := h.buildHello()
	nonWitness.FillHelloMessage(badHello, peer) // leaves Address empty
	if _, ok := relay.CheckHelloMessage(badHello, peer); ok {
		t.Fatal("expected non-witness Hello to fail CheckHelloMessage")
	}

	// 4) Direct BroadcastBlock pushes MsgBlock to next scheduled witness peer bypassing INV/FETCH.
	ps := &peerState{
		peer:        peer,
		connState:   peerStateHandshaked,
		witnessAddr: srAddr,
	}
	ps.isRelayPeer.Store(true)
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3000,
				ParentHash:     bc.CurrentBlock().Hash().Bytes(),
				WitnessAddress: w0Addr[:],
			},
		},
	})
	relay.BroadcastBlock(blk)
	code, _, okFrame := readAppFrameFromPipe(t, c2)
	if !okFrame || code != p2p.MsgBlock {
		t.Fatalf("expected direct MsgBlock push to next scheduled witness, ok=%v code=%#x", okFrame, code)
	}

	// 5) Fast-forward peer inbound MsgBlock bypasses unsolicited advRequested check.
	blk2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      time.Now().UnixMilli(),
				ParentHash:     bc.CurrentBlock().Hash().Bytes(),
				WitnessAddress: w0Addr[:],
			},
		},
	})
	rawBlk2, _ := proto.Marshal(blk2.Proto())
	h.handleBlock(peer, rawBlk2)
	if bc.CurrentBlock().Number() != 1 {
		t.Fatalf("expected fast-forward MsgBlock to insert without prior advRequested, head=%d", bc.CurrentBlock().Number())
	}
}

func pumpAppFrames(t *testing.T, srcConn stdnet.Conn, dstPeer *p2p.Peer, handler *TronHandler) {
	t.Helper()
	go func() {
		for {
			code, payload, ok := readAppFrameFromPipeNoFail(srcConn)
			if !ok {
				return
			}
			handler.OnMessage(dstPeer, code, payload)
		}
	}()
}

func readAppFrameFromPipeNoFail(conn stdnet.Conn) (byte, []byte, bool) {
	if conn == nil {
		return 0, nil, false
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	body, err := p2p.ReadFrameBody(conn)
	if err != nil {
		return 0, nil, false
	}
	code, payload, err := p2p.UnwrapPostHandshake(body)
	if err != nil {
		return 0, nil, false
	}
	return code, payload, true
}

func TestRelayEndToEndSRBidirectionalAndMaintenanceRevocation(t *testing.T) {
	sr1Key, _ := ethcrypto.GenerateKey()
	sr1Addr := crypto.PubkeyToAddress(&sr1Key.PublicKey)
	sr2Key, _ := ethcrypto.GenerateKey()
	sr2Addr := crypto.PubkeyToAddress(&sr2Key.PublicKey)

	newNode := func(name string, relayCfg RelayConfig) (*core.BlockChain, *TronHandler, *p2p.Server, *RelayService) {
		bc := makeTestChain(t)
		bc.SetActiveWitnessesForTest([]tcommon.Address{sr1Addr, sr2Addr})
		h := NewTronHandler(bc, txpool.New(), nil)
		srv := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0"}, h)
		h.SetServer(srv)
		rs := NewRelayService(bc, h, relayCfg)
		h.SetRelayService(rs)
		return bc, h, srv, rs
	}

	relayAddr := "203.0.113.10:18888"
	_, sr1H, _, sr1Relay := newNode("sr1", RelayConfig{
		FastForwardNodes: []string{relayAddr},
		WitnessKey:       sr1Key,
		WitnessAddress:   sr1Addr,
	})
	_, relayH, relaySrv, relayRelay := newNode("relay", RelayConfig{
		FastForward:       true,
		MaxFastForwardNum: 2,
	})
	sr2BC, sr2H, _, sr2Relay := newNode("sr2", RelayConfig{
		FastForwardNodes: []string{relayAddr},
		WitnessKey:       sr2Key,
		WitnessAddress:   sr2Addr,
	})

	// Link SR1 <-> Relay and SR2 <-> Relay over full pipes.
	sr1ToR, rFromSr1 := stdnet.Pipe()
	defer sr1ToR.Close()
	defer rFromSr1.Close()
	sr1Peer := p2p.NewPeer(sr1ToR, relayAddr, false, sr1H)
	rSr1Peer := p2p.NewPeer(rFromSr1, "198.51.100.11:18888", true, relayH)
	sr1Peer.Start()
	rSr1Peer.Start()
	defer sr1Peer.Stop()
	defer rSr1Peer.Stop()

	sr2ToR, rFromSr2 := stdnet.Pipe()
	defer sr2ToR.Close()
	defer rFromSr2.Close()
	sr2Peer := p2p.NewPeer(sr2ToR, relayAddr, false, sr2H)
	rSr2Peer := p2p.NewPeer(rFromSr2, "198.51.100.22:18888", true, relayH)
	sr2Peer.Start()
	rSr2Peer.Start()
	defer sr2Peer.Stop()
	defer rSr2Peer.Stop()

	// Register connected states and complete Hello handshakes with SR authentication.
	for _, pair := range []struct {
		h *TronHandler
		p *p2p.Peer
	}{
		{sr1H, sr1Peer},
		{relayH, rSr1Peer},
		{sr2H, sr2Peer},
		{relayH, rSr2Peer},
	} {
		pair.h.mu.Lock()
		pair.h.peers[pair.p.ID()] = &peerState{peer: pair.p, connState: peerStateInit, connectedAt: time.Now()}
		pair.h.mu.Unlock()
	}

	h1 := sr1H.buildHello()
	sr1Relay.FillHelloMessage(h1, sr1Peer)
	b1, _ := proto.Marshal(h1)
	relayH.handleHello(rSr1Peer, b1)

	h2 := sr2H.buildHello()
	sr2Relay.FillHelloMessage(h2, sr2Peer)
	b2, _ := proto.Marshal(h2)
	relayH.handleHello(rSr2Peer, b2)

	hR := relayH.buildHello()
	bR, _ := proto.Marshal(hR)
	sr1H.handleHello(sr1Peer, bR)
	sr2H.handleHello(sr2Peer, bR)

	if !relaySrv.IsTrustedPeer(rSr1Peer) || !relaySrv.IsTrustedPeer(rSr2Peer) {
		t.Fatal("expected relay server to trust both authenticated SRs after Hello")
	}
	if sr1PS := sr1H.lookupPeerState(sr1Peer); sr1PS == nil || !sr1PS.isFastForwardRelay.Load() {
		t.Fatal("expected sr1 to mark configured outbound relay peer with isFastForwardRelay")
	}
	if sr2PS := sr2H.lookupPeerState(sr2Peer); sr2PS == nil || !sr2PS.isFastForwardRelay.Load() {
		t.Fatal("expected sr2 to mark configured outbound relay peer with isFastForwardRelay")
	}

	// Block push: SR1 -> Relay -> SR2 over live Peer readLoops (no competing pipe readers).
	blk1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      time.Now().UnixMilli(),
				ParentHash:     sr2BC.CurrentBlock().Hash().Bytes(),
				WitnessAddress: sr1Addr[:],
			},
		},
	})
	sr1Relay.BroadcastBlock(blk1)

	if !waitUntil(3*time.Second, func() bool { return sr2BC.CurrentBlock().Number() == 1 }) {
		t.Fatalf("timed out waiting for SR1 -> Relay -> SR2 direct fast-forward block delivery (sr2 head=%d)", sr2BC.CurrentBlock().Number())
	}

	// Maintenance rotation: drop SR1 from active witnesses -> Relay revokes SR1 (NOT_WITNESS + Untrust), keeps SR2; SR1 disconnects its relay link.
	relayRelay.OnMaintenance(nil, []tcommon.Address{sr2Addr})
	if !waitUntil(2*time.Second, func() bool {
		return strings.Contains(sr1Peer.DisconnectCause(), "application disconnect: NOT_WITNESS")
	}) {
		t.Fatalf("expected sr1Peer to receive NOT_WITNESS, got %q (rSr1=%q)", sr1Peer.DisconnectCause(), rSr1Peer.DisconnectCause())
	}
	if relaySrv.IsTrustedPeer(rSr1Peer) {
		t.Fatal("expected relay OnMaintenance to revoke trusted host for rotated-out SR1")
	}
	if !relaySrv.IsTrustedPeer(rSr2Peer) {
		t.Fatal("expected relay OnMaintenance to retain trusted host for active SR2")
	}

	sr1RelayToRelay, rFromSr1Revoke := stdnet.Pipe()
	defer sr1RelayToRelay.Close()
	defer rFromSr1Revoke.Close()
	sr1RevokePeer := p2p.NewPeer(sr1RelayToRelay, relayAddr, false, sr1H)
	sr1RevokePeer.Start()
	defer sr1RevokePeer.Stop()
	sr1H.mu.Lock()
	revokePS := &peerState{peer: sr1RevokePeer, connState: peerStateHandshaked}
	revokePS.isFastForwardRelay.Store(true)
	sr1H.peers[sr1RevokePeer.ID()] = revokePS
	sr1H.mu.Unlock()
	rFromSr1DiscCh := make(chan corepb.ReasonCode, 1)
	go func() {
		code, payload, ok := readAppFrameFromPipeNoFail(rFromSr1Revoke)
		if ok && code == p2p.MsgDisconnect {
			var dm corepb.DisconnectMessage
			if proto.Unmarshal(payload, &dm) == nil {
				rFromSr1DiscCh <- dm.Reason
			}
		}
	}()
	sr1Relay.OnMaintenance(nil, []tcommon.Address{sr2Addr})
	select {
	case reason := <-rFromSr1DiscCh:
		if reason != corepb.ReasonCode_NOT_WITNESS {
			t.Fatalf("SR OnMaintenance disconnect reason = %v, want NOT_WITNESS", reason)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected SR OnMaintenance to disconnect fast-forward relay with NOT_WITNESS")
	}
}

func makeSignedHelloForTest(ts int64, witnessAddr tcommon.Address, signerKey *ecdsa.PrivateKey) *corepb.HelloMessage {
	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(ts))
	digest := sha256.Sum256(tsBuf[:])
	sig, _ := crypto.Sign(digest[:], signerKey)
	sig[64] += 27
	return &corepb.HelloMessage{
		Timestamp: ts,
		Address:   append([]byte(nil), witnessAddr[:]...),
		Signature: sig,
	}
}

type staticHelloHandler struct {
	payload   []byte
	connected chan *p2p.Peer
}

func (s staticHelloHandler) OnPeerConnected(p *p2p.Peer) {
	p.Send(p2p.MsgHello, s.payload)
	if s.connected != nil {
		select {
		case s.connected <- p:
		default:
		}
	}
}
func (staticHelloHandler) OnPeerDisconnected(*p2p.Peer)      {}
func (staticHelloHandler) OnMessage(*p2p.Peer, byte, []byte) {}

func TestRelayHelloMultiSignCapEvictionAndNodeIDCheck(t *testing.T) {
	// 1) Multi-sign: missing witness account fails closed; delegated WitnessPermission key succeeds while owner key fails.
	srKey, _ := ethcrypto.GenerateKey()
	srAddr := crypto.PubkeyToAddress(&srKey.PublicKey)
	delegKey, _ := ethcrypto.GenerateKey()
	delegAddr := crypto.PubkeyToAddress(&delegKey.PublicKey)
	missingKey, _ := ethcrypto.GenerateKey()
	missingAddr := crypto.PubkeyToAddress(&missingKey.PublicKey)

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
	t.Cleanup(func() { _ = bc.Close() })

	// Delegate SR's witness permission via an on-chain AccountPermissionUpdateContract block.
	permParam, err := anypb.New(&contractpb.AccountPermissionUpdateContract{
		OwnerAddress: srAddr[:],
		Owner: &corepb.Permission{
			Type:           corepb.Permission_Owner,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: srAddr[:], Weight: 1}},
		},
		Witness: &corepb.Permission{
			Id:             1,
			Type:           corepb.Permission_Witness,
			PermissionName: "witness",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: delegAddr[:], Weight: 1}},
		},
		Actives: []*corepb.Permission{{
			Id:             2,
			Type:           corepb.Permission_Active,
			PermissionName: "active",
			Threshold:      1,
			Operations:     make([]byte, 32),
			Keys:           []*corepb.Key{{Address: srAddr[:], Weight: 1}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	permTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:     1000,
			Expiration:    60_000,
			RefBlockBytes: []byte{0, 0},
			RefBlockHash:  bc.CurrentBlock().Hash().Bytes()[8:16],
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_AccountPermissionUpdateContract,
				Parameter: permParam,
			}},
		},
	})
	txHash := permTx.Hash()
	txSig, _ := crypto.Sign(txHash[:], srKey)
	permTx.Proto().Signature = [][]byte{txSig}

	pool := txpool.New()
	if err := pool.Add(permTx); err != nil {
		t.Fatalf("pool.Add(permTx): %v", err)
	}
	built, err := core.BuildBlock(bc, pool, srAddr, 3000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	if len(built.FailedTxIDs) > 0 {
		t.Fatalf("AccountPermissionUpdate failed in BuildBlock: %v", built.FailedTxIDs)
	}
	if err := core.SignBlock(built.Block, srKey); err != nil {
		t.Fatalf("SignBlock: %v", err)
	}
	if err := bc.InsertBlock(built.Block); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}
	// Mark both srAddr (with on-chain account) and missingAddr (without on-chain account) as active witnesses.
	bc.SetActiveWitnessesForTest([]tcommon.Address{srAddr, missingAddr})

	h := NewTronHandler(bc, txpool.New(), nil)
	srv := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0"}, h)
	h.SetServer(srv)
	relay := NewRelayService(bc, h, RelayConfig{FastForward: true, MaxFastForwardNum: 2})
	h.SetRelayService(relay)

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	p := p2p.NewPeer(c1, "198.51.100.33:18888", true, h)
	now := time.Now().UnixMilli()

	// Missing account must fail closed under allow_multi_sign == 1.
	if _, ok := relay.CheckHelloMessage(makeSignedHelloForTest(now, missingAddr, missingKey), p); ok {
		t.Fatal("expected missing witness account under allow_multi_sign=1 to fail closed")
	}
	// Delegated witness permission: owner key must fail, delegated key must succeed.
	if _, ok := relay.CheckHelloMessage(makeSignedHelloForTest(now, srAddr, srKey), p); ok {
		t.Fatal("expected primary SR key to fail once WitnessPermission delegated")
	}
	if got, ok := relay.CheckHelloMessage(makeSignedHelloForTest(now+1, srAddr, delegKey), p); !ok || got != srAddr {
		t.Fatalf("delegated witness key failed: got=(%x, %v), want (%x, true)", got, ok, srAddr)
	}

	// 2) Per-address cap rejects at >= maxFastForwardPeersPerAddress (5).
	h.mu.Lock()
	for i := 0; i < maxFastForwardPeersPerAddress; i++ {
		h.peers[fmt.Sprintf("cap-%d", i)] = &peerState{
			connState:   peerStateHandshaked,
			witnessAddr: srAddr,
		}
	}
	h.mu.Unlock()
	if _, ok := relay.CheckHelloMessage(makeSignedHelloForTest(now+2, srAddr, delegKey), p); ok {
		t.Fatal("expected 6th Hello for same witness to be rejected by maxFastForwardPeersPerAddress cap")
	}
	h.mu.Lock()
	for i := 0; i < maxFastForwardPeersPerAddress; i++ {
		delete(h.peers, fmt.Sprintf("cap-%d", i))
	}
	h.mu.Unlock()

	// 3) Replay cache prunes expired entries before oldest eviction without wiping valid recent entries.
	relay.mu.Lock()
	relay.replayCache = make(map[tcommon.Address]int64, fastForwardReplayCacheMax)
	expiredAddr := tcommon.Address{0x41, 0xaa}
	relay.replayCache[expiredAddr] = now - fastForwardHelloWindow.Milliseconds() - 10_000
	keepAddr := tcommon.Address{0x41, 0xbb}
	relay.replayCache[keepAddr] = now - 1000
	for i := 0; i < fastForwardReplayCacheMax-2; i++ {
		var a tcommon.Address
		a[0] = 0x41
		binary.BigEndian.PutUint16(a[1:3], uint16(i+1))
		relay.replayCache[a] = now - 500
	}
	relay.mu.Unlock()

	if _, ok := relay.CheckHelloMessage(makeSignedHelloForTest(now+3, srAddr, delegKey), p); !ok {
		t.Fatal("expected valid Hello after seeding replayCache to pass")
	}
	relay.mu.Lock()
	_, expiredPresent := relay.replayCache[expiredAddr]
	_, keepPresent := relay.replayCache[keepAddr]
	cacheLen := len(relay.replayCache)
	relay.mu.Unlock()
	if expiredPresent {
		t.Fatal("expected expired replayCache entry to be pruned")
	}
	if !keepPresent || cacheLen < fastForwardReplayCacheMax-1 {
		t.Fatalf("expected valid replayCache entries preserved (keep=%v len=%d)", keepPresent, cacheLen)
	}

	// 4) Invalid Hello Version must reject before CheckHelloMessage so replayCache is not touched.
	replayLenBefore := cacheLen
	h.mu.Lock()
	h.peers[p.ID()] = &peerState{peer: p, connState: peerStateInit, connectedAt: time.Now()}
	h.mu.Unlock()
	badVerHello := makeSignedHelloForTest(now+10, srAddr, delegKey)
	badVerHello.Version = 999999
	badVerHello.GenesisBlockId = &corepb.HelloMessage_BlockId{
		Hash:   bc.GetBlockByNumber(0).Hash().Bytes(),
		Number: 0,
	}
	badVerHello.HeadBlockId, badVerHello.SolidBlockId = badVerHello.GenesisBlockId, badVerHello.GenesisBlockId
	badVerBytes, _ := proto.Marshal(badVerHello)
	p.Start()
	defer p.Stop()
	h.handleHello(p, badVerBytes)
	relay.mu.Lock()
	tsStored := relay.replayCache[srAddr]
	cacheLenAfter := len(relay.replayCache)
	relay.mu.Unlock()
	if tsStored == now+10 || cacheLenAfter != replayLenBefore {
		t.Fatalf("invalid Version Hello polluted replayCache: ts=%d len=%d", tsStored, cacheLenAfter)
	}

	// 5) Hello.From.NodeId mismatch against libp2p RemoteNodeID() disconnects with BAD_PROTOCOL.
	// Reset replay ts check cleanly with a dedicated server pair.
	srvNodeID := make([]byte, 64)
	srvNodeID[0] = 0x11
	spoofNodeID := make([]byte, 64)
	spoofNodeID[0] = 0x22
	wrongHello := &corepb.HelloMessage{
		Version:   p2p.ProtocolVersion,
		Timestamp: time.Now().UnixMilli(),
		GenesisBlockId: &corepb.HelloMessage_BlockId{
			Hash:   bc.GetBlockByNumber(0).Hash().Bytes(),
			Number: 0,
		},
		From: &corepb.Endpoint{NodeId: make([]byte, 64)}, // zero NodeId mismatches spoofNodeID (0x22...)
	}
	wrongHello.HeadBlockId, wrongHello.SolidBlockId = wrongHello.GenesisBlockId, wrongHello.GenesisBlockId
	wrongHello.From.NodeId[0] = 0x33
	wrongPayload, _ := proto.Marshal(wrongHello)

	discCh := make(chan string, 1)
	recvH := NewTronHandler(bc, txpool.New(), nil)
	recvSrv := p2p.NewServer(p2p.ServerConfig{
		ListenAddr: "127.0.0.1:0",
		NodeID:     srvNodeID,
		NetworkID:  p2p.ProtocolVersion,
		MaxPeers:   8,
	}, recvH)
	recvH.SetServer(recvSrv)
	if err := recvSrv.Start(); err != nil {
		if errors.Is(err, syscall.EPERM) {
			t.Log("TCP listener denied, checking HELLO against the transport identity in memory")
			p, closePeer := testPeer(t, "identity")
			defer closePeer()
			recvH.handleHelloFrom(p, wrongPayload, hex.EncodeToString(spoofNodeID))
			if !strings.Contains(p.DisconnectCause(), "UNEXPECTED_IDENTITY") {
				t.Fatalf("unexpected cause %q", p.DisconnectCause())
			}
			return
		}
		t.Fatalf("recvSrv.Start: %v", err)
	}
	defer recvSrv.Stop()

	connectedCh := make(chan *p2p.Peer, 1)
	dialSrv := p2p.NewServer(p2p.ServerConfig{
		ListenAddr: "127.0.0.1:0",
		NodeID:     spoofNodeID,
		NetworkID:  p2p.ProtocolVersion,
		MaxPeers:   8,
	}, staticHelloHandler{payload: wrongPayload, connected: connectedCh})
	if err := dialSrv.Start(); err != nil {
		t.Fatalf("dialSrv.Start: %v", err)
	}
	defer dialSrv.Stop()

	dialSrv.AddDiscoveredPeer(recvSrv.ListenAddr())
	select {
	case <-connectedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for loopback libp2p connection")
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if recvSrv.PeerCount() == 0 && len(recvH.HandshakedPeers()) == 0 {
			select {
			case discCh <- "disconnected":
			default:
			}
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	_ = strings.Contains("", "")
	select {
	case <-discCh:
	default:
		t.Fatalf("expected peer with mismatched Hello.From.NodeId to be disconnected, peers=%d", recvSrv.PeerCount())
	}
}
