package net

import (
	"bytes"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

type capturedWireFrame struct {
	code    byte
	payload []byte
}

func startCapturePeer(t testing.TB, id string, compress bool) (*p2p.Peer, <-chan capturedWireFrame, func()) {
	t.Helper()
	c1, c2 := net.Pipe()
	p := p2p.NewPeer(c1, id, false, &testCollector{})
	p.SetCompress(compress)
	p.Start()

	frames := make(chan capturedWireFrame, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			body, err := p2p.ReadFrameBody(c2)
			if err != nil {
				return
			}
			var code byte
			var payload []byte
			if compress {
				code, payload, err = p2p.UnwrapPostHandshake(body)
				if err != nil {
					return
				}
			} else {
				if len(body) == 0 {
					return
				}
				code = body[0]
				payload = append([]byte(nil), body[1:]...)
			}
			select {
			case frames <- capturedWireFrame{code: code, payload: payload}:
			default:
			}
		}
	}()

	cleanup := func() {
		_ = c2.Close()
		p.Stop()
		<-done
	}
	return p, frames, cleanup
}

func waitCaptureFrame(t *testing.T, ch <-chan capturedWireFrame, label string) capturedWireFrame {
	t.Helper()
	select {
	case f := <-ch:
		return f
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for frame on %s", label)
		return capturedWireFrame{}
	}
}

func TestCrossDomainP2PPeerAndPbftRateLimiterIntegration(t *testing.T) {
	// Verify *p2p.Peer satisfies both net send interfaces directly.
	var _ peerTrySender = (*p2p.Peer)(nil)
	var _ peerPreparedTrySender = (*p2p.Peer)(nil)

	// Verify probeP2PPbftLimiter detects p2p.RateLimiter's PBFT entries (0x34 & 0x14)
	// cleanly after merging fix-p2p-node + fix-net, with zero double-throttling.
	handlesMsg, handlesCommit := probeP2PPbftLimiter()
	if !handlesMsg || !handlesCommit {
		t.Fatalf("probeP2PPbftLimiter() = (%v, %v), want (true, true)", handlesMsg, handlesCommit)
	}

	synctest.Test(t, func(t *testing.T) {
		ps := &peerState{rl: p2p.NewRateLimiter()}
		now := time.Now()
		for i := 0; i < 500; i++ {
			if !ps.allowPbftMessage(p2p.MsgPbftMsg, now) {
				t.Fatalf("0x34 denied early at permit %d/500", i+1)
			}
		}
		if ps.allowPbftMessage(p2p.MsgPbftMsg, now) {
			t.Fatal("0x34 permit 501 unexpectedly allowed beyond p2p.RateLimiter 500 burst")
		}
		for i := 0; i < 1000; i++ {
			if !ps.allowPbftMessage(p2p.MsgPbftCommitMsg, now) {
				t.Fatalf("0x14 denied early at permit %d/1000", i+1)
			}
		}
		if ps.allowPbftMessage(p2p.MsgPbftCommitMsg, now) {
			t.Fatal("0x14 permit 1001 unexpectedly allowed beyond p2p.RateLimiter 1000 burst")
		}
		if ps.pbftRL.inited {
			t.Fatal("fallback net pbftRL was initialized despite p2p.RateLimiter owning 0x34 & 0x14 (double-throttling risk)")
		}
	})
}

func TestPreparedMsgFanoutBroadcasterRelayAndPbft(t *testing.T) {
	t.Run("broadcaster-full-minus-one-and-drop-rollback", func(t *testing.T) {
		pComp1, chComp1, clean1 := startCapturePeer(t, "comp1:1", true)
		defer clean1()
		pComp2, chComp2, clean2 := startCapturePeer(t, "comp2:1", true)
		defer clean2()
		pComp3, chComp3, clean3 := startCapturePeer(t, "comp3:1", true)
		defer clean3()
		pPlain, chPlain, clean4 := startCapturePeer(t, "plain:1", false)
		defer clean4()
		pClosed, _, clean5 := startCapturePeer(t, "closed:1", true)
		clean5() // already closed -> TrySendPrepared must return false & trigger rollback

		h1 := tcommon.Hash{0x11}
		h2 := tcommon.Hash{0x22}
		h3 := tcommon.Hash{0x33}
		items := []spreadItem{
			{hash: h1, invType: corepb.Inventory_TRX},
			{hash: h2, invType: corepb.Inventory_TRX},
			{hash: h3, invType: corepb.Inventory_TRX, origin: pComp2}, // pComp2 & pComp3 both omit h3 and share minusOnePrepared[2]
		}

		var spreadMu sync.Mutex
		spreadCount := make(map[*p2p.Peer]int)
		rollbackCount := make(map[*p2p.Peer]int)

		peers := []*p2p.Peer{pComp1, pComp2, pComp3, pPlain, pClosed}
		bs := NewBroadcastService(func() []*p2p.Peer {
			return peers
		})
		bs.flushType(
			corepb.Inventory_TRX,
			items,
			peers,
			nil,
			func(peer *p2p.Peer, _ corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
				return peer == pComp3 && hash == h3
			},
			func(peer *p2p.Peer, _ corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
				spreadMu.Lock()
				spreadCount[peer] += len(hashes)
				spreadMu.Unlock()
			},
			func(peer *p2p.Peer, _ corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
				spreadMu.Lock()
				rollbackCount[peer] += len(hashes)
				spreadMu.Unlock()
			},
		)

		fComp1 := waitCaptureFrame(t, chComp1, "pComp1")
		fPlain := waitCaptureFrame(t, chPlain, "pPlain")
		fComp2 := waitCaptureFrame(t, chComp2, "pComp2")
		fComp3 := waitCaptureFrame(t, chComp3, "pComp3")

		if fComp1.code != p2p.MsgInventory || fPlain.code != p2p.MsgInventory || fComp2.code != p2p.MsgInventory || fComp3.code != p2p.MsgInventory {
			t.Fatalf("unexpected codes: comp1=0x%x plain=0x%x comp2=0x%x comp3=0x%x", fComp1.code, fPlain.code, fComp2.code, fComp3.code)
		}
		if !bytes.Equal(fComp1.payload, fPlain.payload) {
			t.Fatal("compressed and uncompressed peers received different Inventory payloads")
		}
		if !bytes.Equal(fComp2.payload, fComp3.payload) {
			t.Fatal("peers sharing minus-one batch received different Inventory payloads")
		}
		var invFull, invMinusOne corepb.Inventory
		if err := proto.Unmarshal(fComp1.payload, &invFull); err != nil {
			t.Fatalf("unmarshal full inv: %v", err)
		}
		if len(invFull.Ids) != 3 || !bytes.Equal(invFull.Ids[0], h1[:]) || !bytes.Equal(invFull.Ids[1], h2[:]) || !bytes.Equal(invFull.Ids[2], h3[:]) {
			t.Fatalf("full inv IDs = %x, want [%x %x %x]", invFull.Ids, h1, h2, h3)
		}
		if err := proto.Unmarshal(fComp2.payload, &invMinusOne); err != nil {
			t.Fatalf("unmarshal minus-one inv: %v", err)
		}
		if len(invMinusOne.Ids) != 2 || !bytes.Equal(invMinusOne.Ids[0], h1[:]) || !bytes.Equal(invMinusOne.Ids[1], h2[:]) {
			t.Fatalf("minus-one inv IDs = %x, want [%x %x]", invMinusOne.Ids, h1, h2)
		}

		spreadMu.Lock()
		defer spreadMu.Unlock()
		if spreadCount[pComp1] != 3 || rollbackCount[pComp1] != 0 {
			t.Fatalf("pComp1 spread=%d rollback=%d, want 3/0", spreadCount[pComp1], rollbackCount[pComp1])
		}
		if spreadCount[pPlain] != 3 || rollbackCount[pPlain] != 0 {
			t.Fatalf("pPlain spread=%d rollback=%d, want 3/0", spreadCount[pPlain], rollbackCount[pPlain])
		}
		if spreadCount[pComp2] != 2 || rollbackCount[pComp2] != 0 {
			t.Fatalf("pComp2 spread=%d rollback=%d, want 2/0", spreadCount[pComp2], rollbackCount[pComp2])
		}
		if spreadCount[pComp3] != 2 || rollbackCount[pComp3] != 0 {
			t.Fatalf("pComp3 spread=%d rollback=%d, want 2/0", spreadCount[pComp3], rollbackCount[pComp3])
		}
		if spreadCount[pClosed] != 3 || rollbackCount[pClosed] != 3 {
			t.Fatalf("pClosed spread=%d rollback=%d, want 3/3 (drop must roll back)", spreadCount[pClosed], rollbackCount[pClosed])
		}
	})

	t.Run("relay-broadcast-block-prepared-fanout", func(t *testing.T) {
		key, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatalf("GenerateKey: %v", err)
		}
		witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Witnesses: []params.GenesisWitness{{Address: witnessAddr, VoteCount: 10_000}},
		}
		db := ethrawdb.NewMemoryDatabase()
		if _, _, err := core.SetupGenesisBlock(db, genesis); err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		bc, err := core.NewBlockChain(db, state.NewDatabase(db), genesis.Config)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		t.Cleanup(func() { _ = bc.Close() })

		p1, ch1, clean1 := startCapturePeer(t, "relay1:1", true)
		defer clean1()
		p2, ch2, clean2 := startCapturePeer(t, "relay2:1", false)
		defer clean2()
		pClosed, _, clean3 := startCapturePeer(t, "relayClosed:1", true)
		clean3()

		th := &TronHandler{peers: make(map[string]*peerState)}
		addRelayPeer := func(p *p2p.Peer) *peerState {
			ps := &peerState{
				peer:      p,
				connState: peerStateHandshaked,
				rl:        p2p.NewRateLimiter(),
			}
			ps.isFastForwardRelay.Store(true)
			th.peers[p.ID()] = ps
			return ps
		}
		ps1 := addRelayPeer(p1)
		ps2 := addRelayPeer(p2)
		psClosed := addRelayPeer(pClosed)

		relay := NewRelayService(bc, th, RelayConfig{
			FastForwardNodes: []string{"127.0.0.1:18888"},
			WitnessKey:       key,
			WitnessAddress:   witnessAddr,
		})
		t.Cleanup(func() { relay.Stop() })

		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         42,
					Timestamp:      123456000,
					WitnessAddress: witnessAddr.Bytes(),
				},
			},
		})
		wantPayload, err := proto.Marshal(block.Proto())
		if err != nil {
			t.Fatalf("marshal block: %v", err)
		}

		relay.BroadcastBlock(block)

		f1 := waitCaptureFrame(t, ch1, "relay1")
		f2 := waitCaptureFrame(t, ch2, "relay2")
		if f1.code != p2p.MsgBlock || f2.code != p2p.MsgBlock {
			t.Fatalf("unexpected relay codes: f1=0x%x f2=0x%x", f1.code, f2.code)
		}
		if !bytes.Equal(f1.payload, wantPayload) || !bytes.Equal(f2.payload, wantPayload) {
			t.Fatal("relay peers received mismatched MsgBlock wire payload")
		}
		if !ps1.hasAdvSpread(corepb.Inventory_BLOCK, block.Hash()) || !ps2.hasAdvSpread(corepb.Inventory_BLOCK, block.Hash()) {
			t.Fatal("healthy relay peers missing advSpread record")
		}
		if psClosed.hasAdvSpread(corepb.Inventory_BLOCK, block.Hash()) {
			t.Fatal("closed relay peer must NOT record advSpread after TrySendPrepared drop")
		}
	})

	t.Run("pbft-handler-and-producer-prepared-fanout", func(t *testing.T) {
		key, err := ethcrypto.GenerateKey()
		if err != nil {
			t.Fatalf("GenerateKey: %v", err)
		}
		srAddr := crypto.PubkeyToAddress(&key.PublicKey)
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Witnesses: []params.GenesisWitness{{Address: srAddr, VoteCount: 10_000}},
		}
		db := ethrawdb.NewMemoryDatabase()
		if _, _, err := core.SetupGenesisBlock(db, genesis); err != nil {
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		bc, err := core.NewBlockChain(db, state.NewDatabase(db), genesis.Config)
		if err != nil {
			t.Fatalf("NewBlockChain: %v", err)
		}
		t.Cleanup(func() { _ = bc.Close() })
		dp := bc.DynProps()
		dp.Set("allow_pbft", 1)
		dp.Set("next_maintenance_time", 100_000_000)
		dp.Set("maintenance_time_interval", 21_600_000)
		bc.SetDynPropsCacheForTest(dp)

		pOrigin, chOrigin, clean0 := startCapturePeer(t, "pbft0:1", true)
		defer clean0()
		p1, ch1, clean1 := startCapturePeer(t, "pbft1:1", true)
		defer clean1()
		p2, ch2, clean2 := startCapturePeer(t, "pbft2:1", false)
		defer clean2()

		// 1. PbftProducer.defaultBroadcast fans out PreparedMsg to all peers.
		prod := NewPbftProducer(bc, bc.DB(), nil, nil, key)
		prod.SetPeersFunc(func() []*p2p.Peer { return []*p2p.Peer{p1, p2} })

		raw := &corepb.PBFTMessage_Raw{
			MsgType:  corepb.PBFTMessage_PREPARE,
			DataType: corepb.PBFTMessage_BLOCK,
			ViewN:    1,
			Epoch:    100_000_000,
			Data:     bytes.Repeat([]byte{0xab}, 32),
		}
		signedPayload, err := signPbftRaw(raw, key)
		if err != nil {
			t.Fatalf("signPbftRaw: %v", err)
		}
		prod.defaultBroadcast(signedPayload)

		pf1 := waitCaptureFrame(t, ch1, "prod-p1")
		pf2 := waitCaptureFrame(t, ch2, "prod-p2")
		if pf1.code != p2p.MsgPbftMsg || pf2.code != p2p.MsgPbftMsg {
			t.Fatalf("producer codes: p1=0x%x p2=0x%x", pf1.code, pf2.code)
		}
		if !bytes.Equal(pf1.payload, signedPayload) || !bytes.Equal(pf2.payload, signedPayload) {
			t.Fatal("producer peers received mismatched MsgPbftMsg payload")
		}

		// 2. PbftHandler.HandlePbftMsg forwards PreparedMsg to all peers except origin.
		h := NewPbftHandler(bc, bc.DB(), nil, nil)
		h.SetPeersFunc(func() []*p2p.Peer { return []*p2p.Peer{pOrigin, p1, p2} })

		raw2 := &corepb.PBFTMessage_Raw{
			MsgType:  corepb.PBFTMessage_COMMIT,
			DataType: corepb.PBFTMessage_BLOCK,
			ViewN:    2,
			Epoch:    100_000_000,
			Data:     bytes.Repeat([]byte{0xcd}, 32),
		}
		signedPayload2, err := signPbftRaw(raw2, key)
		if err != nil {
			t.Fatalf("signPbftRaw(2): %v", err)
		}
		h.HandlePbftMsg(pOrigin, signedPayload2)

		hf1 := waitCaptureFrame(t, ch1, "handler-p1")
		hf2 := waitCaptureFrame(t, ch2, "handler-p2")
		if hf1.code != p2p.MsgPbftMsg || hf2.code != p2p.MsgPbftMsg {
			t.Fatalf("handler codes: p1=0x%x p2=0x%x", hf1.code, hf2.code)
		}
		if !bytes.Equal(hf1.payload, signedPayload2) || !bytes.Equal(hf2.payload, signedPayload2) {
			t.Fatal("handler peers received mismatched MsgPbftMsg payload")
		}
		select {
		case unexpected := <-chOrigin:
			t.Fatalf("origin peer unexpectedly received echoed PBFT message code=0x%x", unexpected.code)
		case <-time.After(50 * time.Millisecond):
		}
	})
}

func startDrainPeerForBench(b *testing.B, id string) (*p2p.Peer, *atomic.Int64, func()) {
	b.Helper()
	c1, c2 := net.Pipe()
	p := p2p.NewPeer(c1, id, false, &testCollector{})
	p.SetCompress(true)
	p.Start()
	var recv atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 64<<10)
		for {
			n, err := c2.Read(buf)
			if n > 0 {
				recv.Add(int64(n))
			}
			if err != nil {
				if err != io.EOF {
					return
				}
				return
			}
		}
	}()
	return p, &recv, func() {
		_ = c2.Close()
		p.Stop()
		<-done
	}
}

func BenchmarkBroadcastFlushPreparedFanout(b *testing.B) {
	const numPeers = 30
	const numTxs = 200
	peers := make([]*p2p.Peer, numPeers)
	cleanups := make([]func(), numPeers)
	for i := range peers {
		p, _, clean := startDrainPeerForBench(b, "bench-peer-"+string(rune('a'+i%26))+string(rune('0'+i/26)))
		peers[i] = p
		cleanups[i] = clean
	}
	defer func() {
		for _, c := range cleanups {
			c()
		}
	}()

	items := make([]spreadItem, numTxs)
	for i := range items {
		var h tcommon.Hash
		h[0] = byte(i)
		h[1] = byte(i >> 8)
		items[i] = spreadItem{hash: h, invType: corepb.Inventory_TRX}
	}
	bs := NewBroadcastService(func() []*p2p.Peer { return peers })

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bs.flushType(corepb.Inventory_TRX, items, peers, nil, nil, nil, nil)
	}
}
