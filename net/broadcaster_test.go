package net

import (
	"bytes"
	"net"
	"sync"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

type testCollector struct {
	mu    sync.Mutex
	codes []byte
}

func (tc *testCollector) OnPeerConnected(p *p2p.Peer)                   {}
func (tc *testCollector) OnPeerDisconnected(p *p2p.Peer)                {}
func (tc *testCollector) OnMessage(p *p2p.Peer, code byte, data []byte) {}

func TestBroadcastBlockSendsInventory(t *testing.T) {
	// Set up two peers connected via pipe
	c1, c2 := net.Pipe()
	defer c2.Close()
	h := &testCollector{}
	peer := p2p.NewPeer(c1, "test:1", false, h)
	peer.Start()
	defer peer.Stop()

	// Read messages from the other end (post-handshake: CompressMessage-wrapped)
	go func() {
		for {
			body, err := p2p.ReadFrameBody(c2)
			if err != nil {
				return
			}
			code, _, err := p2p.UnwrapPostHandshake(body)
			if err != nil {
				return
			}
			h.mu.Lock()
			h.codes = append(h.codes, code)
			h.mu.Unlock()
		}
	}()

	bc := NewBroadcastService(func() []*p2p.Peer { return []*p2p.Peer{peer} })

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 3000},
		},
	})

	bc.BroadcastBlock(block)
	time.Sleep(50 * time.Millisecond)

	h.mu.Lock()
	defer h.mu.Unlock()
	found := false
	for _, c := range h.codes {
		if c == p2p.MsgInventory {
			found = true
		}
	}
	if !found {
		t.Fatal("expected INVENTORY message to be sent")
	}
}

func TestBroadcastDeduplicates(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()
	h := &testCollector{}
	peer := p2p.NewPeer(c1, "test:1", false, h)
	peer.Start()
	defer peer.Stop()

	go func() {
		for {
			body, err := p2p.ReadFrameBody(c2)
			if err != nil {
				return
			}
			code, _, err := p2p.UnwrapPostHandshake(body)
			if err != nil {
				return
			}
			h.mu.Lock()
			h.codes = append(h.codes, code)
			h.mu.Unlock()
		}
	}()

	bc := NewBroadcastService(func() []*p2p.Peer { return []*p2p.Peer{peer} })

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 3000},
		},
	})

	// Broadcast same block twice
	bc.BroadcastBlock(block)
	bc.BroadcastBlock(block)
	time.Sleep(50 * time.Millisecond)

	h.mu.Lock()
	defer h.mu.Unlock()
	count := 0
	for _, c := range h.codes {
		if c == p2p.MsgInventory {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected 1 INVENTORY (deduplicated), got %d", count)
	}
}

// TestBroadcastBatchesTxs verifies that multiple transactions enqueued before
// the flush ticker fires are delivered in a single INV message to the peer.
func TestBroadcastBatchesTxs(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()
	h := &testCollector{}
	peer := p2p.NewPeer(c1, "test:1", false, h)
	peer.Start()
	defer peer.Stop()

	var invMessages sync.WaitGroup
	var invCount int
	var invMu sync.Mutex

	go func() {
		for {
			body, err := p2p.ReadFrameBody(c2)
			if err != nil {
				return
			}
			code, _, err := p2p.UnwrapPostHandshake(body)
			if err != nil {
				return
			}
			if code == p2p.MsgInventory {
				invMu.Lock()
				invCount++
				invMu.Unlock()
				invMessages.Done()
			}
		}
	}()

	bs := NewBroadcastService(func() []*p2p.Peer { return []*p2p.Peer{peer} })
	bs.Start()
	defer bs.Stop()

	// Enqueue 3 distinct transactions without waiting for the ticker.
	invMessages.Add(1) // expect exactly one flush containing all 3
	for i := 0; i < 3; i++ {
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				RefBlockNum: int64(i + 1),
			},
		})
		bs.BroadcastTx(tx)
	}

	// Wait up to 200ms for the ticker to flush (ticker fires every 30ms).
	done := make(chan struct{})
	go func() { invMessages.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected batched INV flush within 200ms")
	}

	invMu.Lock()
	got := invCount
	invMu.Unlock()
	if got != 1 {
		t.Fatalf("expected 1 batched INV message, got %d", got)
	}
}

// TestBroadcastBlockFromExcludesOrigin verifies that the origin peer does NOT
// receive the INV when a block is relayed via BroadcastBlockFrom.
func TestBroadcastBlockFromExcludesOrigin(t *testing.T) {
	// origin peer (should NOT receive INV)
	o1, o2 := net.Pipe()
	defer o2.Close()
	originH := &testCollector{}
	originPeer := p2p.NewPeer(o1, "origin:1", false, originH)
	originPeer.Start()
	defer originPeer.Stop()

	go func() {
		for {
			body, err := p2p.ReadFrameBody(o2)
			if err != nil {
				return
			}
			code, _, err := p2p.UnwrapPostHandshake(body)
			if err != nil {
				return
			}
			originH.mu.Lock()
			originH.codes = append(originH.codes, code)
			originH.mu.Unlock()
		}
	}()

	// other peer (should receive INV)
	r1, r2 := net.Pipe()
	defer r2.Close()
	otherH := &testCollector{}
	otherPeer := p2p.NewPeer(r1, "other:1", false, otherH)
	otherPeer.Start()
	defer otherPeer.Stop()

	go func() {
		for {
			body, err := p2p.ReadFrameBody(r2)
			if err != nil {
				return
			}
			code, _, err := p2p.UnwrapPostHandshake(body)
			if err != nil {
				return
			}
			otherH.mu.Lock()
			otherH.codes = append(otherH.codes, code)
			otherH.mu.Unlock()
		}
	}()

	bs := NewBroadcastService(func() []*p2p.Peer { return []*p2p.Peer{originPeer, otherPeer} })

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 5, Timestamp: 9000},
		},
	})

	bs.BroadcastBlockFrom(block, originPeer)
	time.Sleep(60 * time.Millisecond)

	// origin must NOT have received an INV
	originH.mu.Lock()
	for _, c := range originH.codes {
		if c == p2p.MsgInventory {
			originH.mu.Unlock()
			t.Fatal("origin peer should not receive INV for block it sent us")
		}
	}
	originH.mu.Unlock()

	// other peer must have received an INV
	otherH.mu.Lock()
	defer otherH.mu.Unlock()
	found := false
	for _, c := range otherH.codes {
		if c == p2p.MsgInventory {
			found = true
		}
	}
	if !found {
		t.Fatal("other peer should have received INV")
	}
}

func TestBroadcastServiceTxCacheFallback(t *testing.T) {
	bs := NewBroadcastService(nil)
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{Timestamp: 42},
	})
	bs.BroadcastTx(tx)
	got := bs.GetCachedTx(tx.Hash())
	if got == nil || got.Hash() != tx.Hash() {
		t.Fatalf("GetCachedTx = %v, want %s", got, tx.Hash().Hex())
	}
}

func TestBroadcastServiceFlushInvokesOnSpread(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "spread:1", false, &testCollector{})
	peer.Start()
	defer peer.Stop()

	go func() {
		for {
			if _, err := p2p.ReadFrameBody(c2); err != nil {
				return
			}
		}
	}()

	bs := NewBroadcastService(func() []*p2p.Peer { return []*p2p.Peer{peer} })
	var mu sync.Mutex
	var gotType corepb.Inventory_InventoryType
	var gotHashes []tcommon.Hash
	bs.SetOnSpreadFunc(func(p *p2p.Peer, invType corepb.Inventory_InventoryType, hashes []tcommon.Hash) {
		if p != peer {
			return
		}
		mu.Lock()
		gotType = invType
		gotHashes = append(gotHashes, hashes...)
		mu.Unlock()
	})

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 7, Timestamp: 10000},
		},
	})
	bs.BroadcastBlock(block)
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if gotType != corepb.Inventory_BLOCK || len(gotHashes) != 1 || gotHashes[0] != block.Hash() {
		t.Fatalf("onSpread got type=%v hashes=%v, want BLOCK [%s]", gotType, gotHashes, block.Hash().Hex())
	}
}

func TestBroadcastServiceShouldSkipSuppressesEcho(t *testing.T) {
	b1, b2 := net.Pipe()
	c1, c2 := net.Pipe()
	defer b2.Close()
	defer c2.Close()

	peerB := p2p.NewPeer(b1, "skip:b", false, &testCollector{})
	peerC := p2p.NewPeer(c1, "send:c", false, &testCollector{})
	peerB.Start()
	peerC.Start()
	defer peerB.Stop()
	defer peerC.Stop()

	bs := NewBroadcastService(func() []*p2p.Peer { return []*p2p.Peer{peerB, peerC} })
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 11, Timestamp: 11000},
		},
	})
	targetHash := block.Hash()
	bs.SetShouldSkipFunc(func(p *p2p.Peer, invType corepb.Inventory_InventoryType, hash tcommon.Hash) bool {
		return p == peerB && invType == corepb.Inventory_BLOCK && hash == targetHash
	})

	chB := make(chan struct{}, 1)
	go func() {
		_ = b2.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
		if _, err := p2p.ReadFrameBody(b2); err == nil {
			chB <- struct{}{}
		}
	}()
	chC := make(chan []byte, 1)
	go func() {
		_ = c2.SetReadDeadline(time.Now().Add(time.Second))
		if body, err := p2p.ReadFrameBody(c2); err == nil {
			if _, payload, err := p2p.UnwrapPostHandshake(body); err == nil {
				chC <- payload
			}
		}
	}()

	bs.BroadcastBlock(block)
	bs.flush()

	select {
	case <-chB:
		t.Fatal("expected shouldSkip to suppress MsgInventory echo to peerB")
	case <-time.After(180 * time.Millisecond):
	}

	select {
	case payload := <-chC:
		var inv corepb.Inventory
		if err := proto.Unmarshal(payload, &inv); err != nil || len(inv.Ids) != 1 || !bytes.Equal(inv.Ids[0], targetHash[:]) {
			t.Fatalf("peerC received unexpected ids=%d err=%v", len(inv.Ids), err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected peerC to receive MsgInventory")
	}
}

func TestBroadcastServiceBlockQueueUnstarvableAndStopJoinsFlush(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "unstarvable:1", false, &testCollector{})
	peer.Start()
	defer peer.Stop()

	ch := make(chan corepb.Inventory_InventoryType, 4)
	go func() {
		for {
			body, err := p2p.ReadFrameBody(c2)
			if err != nil {
				return
			}
			code, payload, err := p2p.UnwrapPostHandshake(body)
			if err != nil || code != p2p.MsgInventory {
				continue
			}
			var inv corepb.Inventory
			if proto.Unmarshal(payload, &inv) == nil {
				ch <- inv.Type
			}
		}
	}()

	bs := NewBroadcastService(func() []*p2p.Peer { return []*p2p.Peer{peer} })
	bs.Start()
	defer bs.Stop()

	// Saturate toSpreadTxs completely.
	for i := 0; i < maxSpreadSize; i++ {
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{Timestamp: int64(i + 1)},
		})
		bs.BroadcastTx(tx)
	}
	// Overflow TX must NOT be marked seen so retrying after flush succeeds.
	overflowTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{Timestamp: 999999},
	})
	bs.BroadcastTx(overflowTx)
	bs.mu.Lock()
	_, overflowSeen := bs.seenA[overflowTx.Hash()]
	bs.mu.Unlock()
	if overflowSeen {
		t.Fatal("overflow TX must not be marked seen before queue capacity check")
	}

	// Block broadcast must NOT be starved by full TX queue.
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 12, Timestamp: 12000},
		},
	})
	bs.BroadcastBlock(block)

	seenBlock := false
	deadline := time.After(time.Second)
	for !seenBlock {
		select {
		case typ := <-ch:
			if typ == corepb.Inventory_BLOCK {
				seenBlock = true
			}
		case <-deadline:
			t.Fatal("expected BLOCK inventory even with saturated TX queue")
		}
	}

	// Now overflowTx can be enqueued cleanly after flush drained toSpreadTxs.
	bs.BroadcastTx(overflowTx)
	bs.mu.Lock()
	_, nowSeen := bs.seenA[overflowTx.Hash()]
	bs.mu.Unlock()
	if !nowSeen {
		t.Fatal("expected overflow TX to be accepted once TX queue drained")
	}
	// Double Stop() is safe and joins all background workers.
	bs.Stop()
	bs.Stop()
}
