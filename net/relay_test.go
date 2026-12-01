package net

import (
	stdnet "net"
	"testing"
	"time"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestRelayServiceHelloFillVerifyReplayAndDirectBroadcast(t *testing.T) {
	bc := makeTestChain(t)
	dp := bc.DynProps()
	dp.Set("allow_multi_sign", 1)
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

	dp.Set("allow_multi_sign", 0)
	bc.SetDynPropsCacheForTest(dp)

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

	// 2) Valid Hello passes, dynamically trusts host, and rejects replay with <= timestamp.
	gotAddr, ok := relay.CheckHelloMessage(hello, peer)
	if !ok || gotAddr != srAddr {
		t.Fatalf("CheckHelloMessage = (%x, %v), want (%x, true)", gotAddr, ok, srAddr)
	}
	if !srv.IsTrustedPeer(peer) {
		t.Fatal("expected authenticated fast-forward peer to become dynamically trusted")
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
		isRelayPeer: true,
	}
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
