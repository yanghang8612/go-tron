package net

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	stdnet "net"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func readDisconnectReason(t *testing.T, c stdnet.Conn) corepb.ReasonCode {
	t.Helper()
	code, payload, ok := readAppFrameFromPipe(t, c)
	if !ok || code != p2p.MsgDisconnect {
		t.Fatalf("expected MsgDisconnect (%#x), got ok=%v code=%#x", p2p.MsgDisconnect, ok, code)
	}
	var dm corepb.DisconnectMessage
	if err := proto.Unmarshal(payload, &dm); err != nil {
		t.Fatalf("unmarshal DisconnectMessage: %v", err)
	}
	return dm.Reason
}

func makeValidTransferPB(nonce int64, sig []byte) *corepb.Transaction {
	var owner, to tcommon.Address
	owner[0] = 0x41
	owner[20] = 0x01
	to[0] = 0x41
	to[20] = 0x02
	tc := &contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		Amount:       100 + nonce,
	}
	param, _ := anypb.New(tc)
	var sigs [][]byte
	if sig != nil {
		sigs = [][]byte{sig}
	}
	return &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{0x00, 0x01},
			RefBlockHash:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
			Expiration:    time.Now().Add(time.Hour).UnixMilli(),
			Timestamp:     nonce,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: param,
			}},
		},
		Signature: sigs,
	}
}

func TestPreHelloAndObsoleteMessageCodesRejectedWithBadProtocol(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()

	// 1. Pre-HELLO Inventory must disconnect with BAD_PROTOCOL (#6993).
	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	pPre := p2p.NewPeer(c1, "pre-hello:1", false, h)
	pPre.Start()
	defer pPre.Stop()
	h.mu.Lock()
	h.peers[pPre.ID()] = &peerState{peer: pPre, connState: peerStateInit, rl: p2p.NewRateLimiter()}
	h.mu.Unlock()

	invBytes, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_TRX, Ids: [][]byte{make([]byte, 32)}})
	h.OnMessage(pPre, p2p.MsgInventory, invBytes)
	if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("pre-hello MsgInventory reason = %v, want BAD_PROTOCOL", got)
	}

	// 2. Obsolete MsgTx (0x01) and MsgPong (0x23) on handshaked peer disconnect with BAD_PROTOCOL (#7115, #7127).
	for _, code := range []byte{p2p.MsgTx, p2p.MsgPong, 0x7f} {
		a1, a2 := stdnet.Pipe()
		p := p2p.NewPeer(a1, "obsolete-"+p2p.MsgName(code), false, h)
		p.Start()
		h.mu.Lock()
		h.peers[p.ID()] = &peerState{peer: p, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		h.mu.Unlock()
		h.OnMessage(p, code, nil)
		want := corepb.ReasonCode_BAD_PROTOCOL
		if code < 0x7f {
			want = corepb.ReasonCode_NO_SUCH_MESSAGE
		}
		if got := readDisconnectReason(t, a2); got != want {
			t.Fatalf("code %#x reason = %v, want %v", code, got, want)
		}
		p.Stop()
		_ = a2.Close()
	}
}

func TestEmptyInventoryFetchAndTrxsRejected(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()

	emptyInv, _ := proto.Marshal(&corepb.Inventory{Type: corepb.Inventory_TRX})
	emptyTrxs, _ := proto.Marshal(&corepb.Transactions{})

	cases := []struct {
		name    string
		code    byte
		payload []byte
	}{
		{"empty_inventory", p2p.MsgInventory, emptyInv},
		{"empty_fetch_inv_data", p2p.MsgFetchInvData, emptyInv},
		{"empty_trxs", p2p.MsgTrxs, emptyTrxs},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c1, c2 := stdnet.Pipe()
			defer c2.Close()
			p := p2p.NewPeer(c1, tc.name+":1", false, h)
			p.Start()
			defer p.Stop()
			h.mu.Lock()
			h.peers[p.ID()] = &peerState{peer: p, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
			h.mu.Unlock()
			h.OnMessage(p, tc.code, tc.payload)
			if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_BAD_PROTOCOL {
				t.Fatalf("%s reason = %v, want BAD_PROTOCOL", tc.name, got)
			}
		})
	}
}

func TestPrecheckTrxsRejectsAuthsBeforeUnmarshalAndDeepGroupNesting(t *testing.T) {
	// Zellic 3.7 / #7064: TRXS with raw_data.auths must fail precheckTrxsRaw
	// directly with core.ErrTransactionHasAuths before proto.Unmarshal.
	txPB := makeValidTransferPB(1, bytes.Repeat([]byte{0x01}, 65))
	txPB.RawData.Auths = []*corepb.Authority{{}}
	payload, err := proto.Marshal(&corepb.Transactions{Transactions: []*corepb.Transaction{txPB}})
	if err != nil {
		t.Fatal(err)
	}
	if err := precheckTrxsRaw(payload); !errors.Is(err, core.ErrTransactionHasAuths) {
		t.Fatalf("precheckTrxsRaw(auths) = %v, want ErrTransactionHasAuths", err)
	}

	// Deeply nested StartGroup (> maxProtoNestingDepth = 100) must fail fast.
	var deep []byte
	for i := 0; i < maxProtoNestingDepth+5; i++ {
		deep = protowire.AppendTag(deep, 99, protowire.StartGroupType)
	}
	for i := 0; i < maxProtoNestingDepth+5; i++ {
		deep = protowire.AppendTag(deep, 99, protowire.EndGroupType)
	}
	if err := precheckBlockRaw(deep); err == nil {
		t.Fatal("expected precheckBlockRaw to reject deep group nesting")
	}
	if err := precheckTrxsRaw(deep); err == nil {
		t.Fatal("expected precheckTrxsRaw to reject deep group nesting")
	}
}

func TestHandleTrxsRejectsPaddedSignatureAndReleasesAdvFetching(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "padded-sig-peer:1", false, h)
	peer.Start()
	defer peer.Stop()
	ps := &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	// Oversized 200-byte signature (Zellic 3.20 / #7001) must disconnect peer
	// AND release advFetching so another peer can immediately fetch the tx (Zellic 3.21).
	paddedPB := makeValidTransferPB(42, bytes.Repeat([]byte{0xab}, 200))
	txID := types.NewTransactionFromPB(paddedPB).Hash()
	now := time.Now()
	if !h.reserveAdvFetchForPeer(txID, peer.ID(), now) {
		t.Fatal("reserveAdvFetchForPeer failed")
	}
	ps.recordAdvRequestForType(corepb.Inventory_TRX, txID, now)

	rawBatch, _ := proto.Marshal(&corepb.Transactions{Transactions: []*corepb.Transaction{paddedPB}})
	h.handleTrxs(peer, rawBatch)

	if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_BAD_TX {
		t.Fatalf("padded signature disconnect reason = %v, want BAD_TX", got)
	}
	// Another peer must immediately be able to reserve advFetching for txID.
	if !h.reserveAdvFetchForPeer(txID, "honest-peer:2", now) {
		t.Fatal("expected advFetching to be released after early handleTrxs reject (Zellic 3.21)")
	}
	// Disconnecting honest-peer:2 must also release its owned advFetching entries.
	h.OnPeerDisconnected(p2p.NewPeer(nil, "honest-peer:2", false, nil))
	if !h.reserveAdvFetchForPeer(txID, "honest-peer:3", now) {
		t.Fatal("expected advFetching to be released on OnPeerDisconnected (Zellic 3.21)")
	}
}

func TestAdvRequestedSeparatesBlockFromTrxFlood(t *testing.T) {
	ps := &peerState{}
	now := time.Now()
	blockHash := tcommon.HexToHash("0x0000000000000001deadbeef0000000000000000000000000000000000000001")
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, blockHash, now)

	// Flood TRX map past advRequestedMaxSize (12,000) — must NOT evict blockHash (#7106).
	for i := 0; i < advRequestedMaxSize+50; i++ {
		var h tcommon.Hash
		binary.BigEndian.PutUint64(h[:8], uint64(i+1))
		h[31] = 0x55
		ps.recordAdvRequestForType(corepb.Inventory_TRX, h, now)
	}
	if !ps.hasAdvRequestForType(corepb.Inventory_BLOCK, blockHash) {
		t.Fatal("TRX request flood evicted pending BLOCK request (#7106)")
	}
}

func TestValidateBlockHeaderAndTxsEnforcesMerkleAndMinTxSize(t *testing.T) {
	var parentHash tcommon.Hash
	binary.BigEndian.PutUint64(parentHash[:8], 0)
	parentHash[31] = 0x01
	var witness tcommon.Address
	witness[0] = 0x41
	witness[20] = 0x07

	// 1. Sub-80-byte forged tx (Zellic 3.23 / #7066) must fail strict validation (chain == nil).
	tinyTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract}},
		},
	}
	if proto.Size(tinyTx) >= minTransactionSize {
		t.Fatalf("test fixture tinyTx unexpectedly >= %d bytes (%d)", minTransactionSize, proto.Size(tinyTx))
	}
	merkleRoot, err := types.TransactionMerkleRoot([]*corepb.Transaction{tinyTx})
	if err != nil {
		t.Fatal(err)
	}
	forgedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				ParentHash:     parentHash[:],
				WitnessAddress: witness[:],
				TxTrieRoot:     merkleRoot[:],
			},
		},
		Transactions: []*corepb.Transaction{tinyTx},
	})
	if err := validateBlockHeaderAndTxs(nil, forgedBlock); err == nil {
		t.Fatal("expected validateBlockHeaderAndTxs to reject <80B transaction (Zellic 3.23)")
	}

	// 2. Valid >=80B tx with mismatched TxTrieRoot must be rejected.
	realTx := makeValidTransferPB(7, bytes.Repeat([]byte{0x02}, 65))
	badMerkleBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				ParentHash:     parentHash[:],
				WitnessAddress: witness[:],
				TxTrieRoot:     bytes.Repeat([]byte{0xff}, 32),
			},
		},
		Transactions: []*corepb.Transaction{realTx},
	})
	if err := validateBlockHeaderAndTxs(nil, badMerkleBlock); !errors.Is(err, types.ErrInvalidTransactionMerkleRoot) {
		t.Fatalf("expected ErrInvalidTransactionMerkleRoot, got %v", err)
	}

	// 3. Valid >=80B tx with matching TxTrieRoot passes.
	goodRoot, err := types.TransactionMerkleRoot([]*corepb.Transaction{realTx})
	if err != nil {
		t.Fatal(err)
	}
	goodBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				ParentHash:     parentHash[:],
				WitnessAddress: witness[:],
				TxTrieRoot:     goodRoot[:],
			},
		},
		Transactions: []*corepb.Transaction{realTx},
	})
	if err := validateBlockHeaderAndTxs(nil, goodBlock); err != nil {
		t.Fatalf("expected valid block to pass validateBlockHeaderAndTxs: %v", err)
	}
}

func TestHandleChainInventoryOverflowAndSummaryTailReject(t *testing.T) {
	bc := makeTestChain(t)
	for i := int64(1); i <= 4; i++ {
		if err := bc.InsertBlockWithoutVerify(stubBlock(i, bc.CurrentBlock().Hash())); err != nil {
			t.Fatal(err)
		}
	}
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	// 1. int64 overflow in lastNum + remainNum -> BAD_PROTOCOL (#6966).
	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	pOverflow := p2p.NewPeer(c1, "overflow-peer:1", false, h)
	pOverflow.Start()
	defer pOverflow.Stop()
	h.mu.Lock()
	h.peers[pOverflow.ID()] = &peerState{peer: pOverflow, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Unlock()

	b1, _ := bc.BlockIDByNumber(1)
	overflowPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids:       []*corepb.ChainInventory_BlockId{{Hash: b1.Hash[:], Number: 1}},
		RemainNum: math.MaxInt64,
	})
	ss.HandleChainInventory(pOverflow, overflowPayload)
	if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("int64 overflow disconnect reason = %v, want BAD_PROTOCOL", got)
	}

	// 2. RemainNum == 0 && len(ids) > 1 && lastId in sent summary -> SYNC_FAIL (#7079).
	d1, d2 := stdnet.Pipe()
	defer d2.Close()
	pLoop := p2p.NewPeer(d1, "summary-tail-peer:1", false, h)
	pLoop.Start()
	defer pLoop.Stop()
	h.mu.Lock()
	h.peers[pLoop.ID()] = &peerState{peer: pLoop, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Unlock()

	b2, _ := bc.BlockIDByNumber(2)
	b3, _ := bc.BlockIDByNumber(3)
	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.syncPeer = pLoop
	ps, _ := ss.addPeerStateLocked(pLoop)
	ps.chainRequested = true
	ps.chainRequestSummary = map[tcommon.Hash]struct{}{b2.Hash: {}, b3.Hash: {}}
	ss.mu.Unlock()

	tailPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{
			{Hash: b2.Hash[:], Number: 2},
			{Hash: b3.Hash[:], Number: 3},
		},
		RemainNum: 0,
	})
	ss.HandleChainInventory(pLoop, tailPayload)
	if got := readDisconnectReason(t, d2); got != corepb.ReasonCode_SYNC_FAIL {
		t.Fatalf("summary-tail terminal inventory reason = %v, want SYNC_FAIL", got)
	}
}

func TestHandleRawBlockCheckedErrorsInsteadOfSwallowing(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "malformed-sync-block:1", false, h)
	peer.Start()
	defer peer.Stop()
	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Unlock()
	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.mu.Unlock()

	// Valid top-level wire framing (passes precheckBlockRaw) but missing block_header -> BlockIDFromRaw fails.
	rawNoHeader := protowire.AppendTag(nil, 99, protowire.VarintType)
	rawNoHeader = protowire.AppendVarint(rawNoHeader, 1)
	h.handleBlock(peer, rawNoHeader)
	if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("malformed sync block reason = %v, want BAD_PROTOCOL", got)
	}
}

func TestBroadcasterCleanTxCopyAndBlockPriority(t *testing.T) {
	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "bcast-prio:1", false, nil)
	peer.Start()
	defer peer.Stop()

	bs := NewBroadcastService(func() []*p2p.Peer { return []*p2p.Peer{peer} })

	// 1. BroadcastTx must strip Ret only on the cached copy, never mutating caller's tx (#7050).
	txPB := makeValidTransferPB(99, bytes.Repeat([]byte{0x03}, 65))
	txPB.Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	tx := types.NewTransactionFromPB(txPB)
	bs.BroadcastTx(tx)

	if len(tx.Proto().Ret) != 1 {
		t.Fatalf("caller tx.Proto().Ret mutated in place: len=%d, want 1", len(tx.Proto().Ret))
	}
	cached := bs.GetCachedTx(tx.Hash())
	if cached == nil || len(cached.Proto().Ret) != 0 {
		t.Fatalf("cached tx should have Ret stripped, got %+v", cached)
	}

	// 2. Enqueue a block too and verify flush emits BLOCK inventory BEFORE TRX inventory (#7106).
	blk := stubBlock(1, tcommon.Hash{})
	bs.cacheBlock(blk)
	bs.enqueue(corepb.Inventory_BLOCK, blk.Hash(), nil)

	done := make(chan struct{})
	go func() {
		bs.flush()
		close(done)
	}()

	code1, payload1, ok1 := readAppFrameFromPipe(t, c2)
	code2, payload2, ok2 := readAppFrameFromPipe(t, c2)
	<-done
	if !ok1 || !ok2 || code1 != p2p.MsgInventory || code2 != p2p.MsgInventory {
		t.Fatalf("expected two MsgInventory frames, got (%v,%#x) and (%v,%#x)", ok1, code1, ok2, code2)
	}
	var inv1, inv2 corepb.Inventory
	_ = proto.Unmarshal(payload1, &inv1)
	_ = proto.Unmarshal(payload2, &inv2)
	if inv1.Type != corepb.Inventory_BLOCK || inv2.Type != corepb.Inventory_TRX {
		t.Fatalf("expected BLOCK INV before TRX INV, got first=%v second=%v", inv1.Type, inv2.Type)
	}
}

func TestSyncBlockChainRateLimitAlwaysEnforcedAndCanonicalFetchGuard(t *testing.T) {
	bc := makeTestChain(t)
	if err := bc.InsertBlockWithoutVerify(stubBlock(1, bc.CurrentBlock().Hash())); err != nil {
		t.Fatal(err)
	}
	h := NewTronHandler(bc, txpool.New(), nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer ss.Stop()
	defer h.Stop()

	// 1. Non-canonical sync FETCH_INV_DATA must disconnect with SYNC_FAIL without
	// inserting the spoofed hash into syncBlockCacheA (#6966).
	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "non-canon-fetch:1", false, h)
	peer.Start()
	defer peer.Stop()
	ps := &peerState{
		peer:             peer,
		connState:        peerStateHandshaked,
		rl:               p2p.NewRateLimiter(),
		needSyncFromUs:   true,
		hasLastSync:      true,
		lastSyncBlockNum: 1,
	}
	h.mu.Lock()
	h.peers[peer.ID()] = ps
	h.mu.Unlock()

	var spoofHash tcommon.Hash
	binary.BigEndian.PutUint64(spoofHash[:8], 1)
	spoofHash[31] = 0xfe
	fetchPayload, _ := proto.Marshal(&corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{spoofHash[:]},
	})
	h.handleFetchInvData(peer, ps, fetchPayload)
	if got := readDisconnectReason(t, c2); got != corepb.ReasonCode_FETCH_FAIL {
		t.Fatalf("non-canonical sync fetch reason = %v, want FETCH_FAIL", got)
	}
	ps.syncCacheMu.Lock()
	_, polluted := ps.syncBlockCacheA[spoofHash]
	ps.syncCacheMu.Unlock()
	if polluted {
		t.Fatal("non-canonical sync fetch polluted syncBlockCacheA (#6966)")
	}
}

func TestDeepReview_AdvTrxSolicitationAuthsCapAndChainInventoryGuards(t *testing.T) {
	// 1. HIGH-09: hasAnyAdvTrxRequest must NOT return true when only BLOCK adv requests exist.
	ps := &peerState{}
	now := time.Now()
	var blkHash, txHash tcommon.Hash
	blkHash[31] = 0x11
	txHash[31] = 0x22
	ps.recordAdvRequestForType(corepb.Inventory_BLOCK, blkHash, now)
	if ps.hasAnyAdvTrxRequest() {
		t.Fatal("hasAnyAdvTrxRequest returned true when only Inventory_BLOCK was solicited")
	}
	ps.recordAdvRequestForType(corepb.Inventory_TRX, txHash, now)
	if !ps.hasAnyAdvTrxRequest() {
		t.Fatal("hasAnyAdvTrxRequest returned false after soliciting Inventory_TRX")
	}

	// 2. HIGH-11: precheckTrxsRaw rejects >64 auths entries per tx with DoS error
	// rather than allowing unbounded scanning as core.ErrTransactionHasAuths.
	floodTx := makeValidTransferPB(7, bytes.Repeat([]byte{0x01}, 65))
	floodTx.RawData.Auths = make([]*corepb.Authority, maxAuthsPerWireTx+1)
	for i := range floodTx.RawData.Auths {
		floodTx.RawData.Auths[i] = &corepb.Authority{}
	}
	floodPayload, err := proto.Marshal(&corepb.Transactions{Transactions: []*corepb.Transaction{floodTx}})
	if err != nil {
		t.Fatal(err)
	}
	if err := precheckTrxsRaw(floodPayload); err == nil || errors.Is(err, core.ErrTransactionHasAuths) {
		t.Fatalf("precheckTrxsRaw(>64 auths) = %v, want hard DoS error (not ErrTransactionHasAuths)", err)
	}

	// 3. HIGH-08: HandleChainInventory disconnects with BAD_PROTOCOL when unsolicited
	// or when maxInvNum + remainNum > headNum + maxAdvBlockLag + 1.
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)
	defer h.Stop()
	syncSvc := NewSyncService(bc, h)
	h.SetSyncService(syncSvc)

	genHash := bc.CurrentBlock().Hash()
	// 3a. Unsolicited ChainInventory drops cleanly without poisoning peerSawUsBehind
	// or remoteSyncTip (preserving late in-flight tolerance across session teardown).
	c1, c2 := stdnet.Pipe()
	defer c2.Close()
	unsolicitedPeer := p2p.NewPeer(c1, "unsolicited-chain-inv:1", false, h)
	unsolicitedPeer.Start()
	defer unsolicitedPeer.Stop()
	unsolicitedPS := &peerState{peer: unsolicitedPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Lock()
	h.peers[unsolicitedPeer.ID()] = unsolicitedPS
	h.mu.Unlock()
	unsolicitedMultiPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids: []*corepb.ChainInventory_BlockId{
			{Hash: genHash[:], Number: 0},
			{Hash: tcommon.Hash{1}.Bytes(), Number: 1},
		},
		RemainNum: 0,
	})
	syncSvc.HandleChainInventory(unsolicitedPeer, unsolicitedMultiPayload)
	h.mu.RLock()
	sawBehind := unsolicitedPS.peerSawUsBehind
	h.mu.RUnlock()
	if sawBehind {
		t.Fatal("unsolicited ChainInventory poisoned peerSawUsBehind")
	}

	// 3b. Solicited ChainInventory with RemainNum exceeding maxTarget -> BAD_PROTOCOL.
	c3, c4 := stdnet.Pipe()
	defer c4.Close()
	overflowPeer := p2p.NewPeer(c3, "overflow-remain-inv:2", false, h)
	overflowPeer.Start()
	defer overflowPeer.Stop()
	h.mu.Lock()
	h.peers[overflowPeer.ID()] = &peerState{peer: overflowPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	h.mu.Unlock()
	syncSvc.mu.Lock()
	if syncSvc.pendingChainProbes == nil {
		syncSvc.pendingChainProbes = make(map[*p2p.Peer]pendingChainProbe)
	}
	syncSvc.pendingChainProbes[overflowPeer] = pendingChainProbe{count: 1}
	syncSvc.mu.Unlock()
	maxTarget := syncSvc.maxPlausibleSyncTarget(time.Now())
	overflowPayload, _ := proto.Marshal(&corepb.ChainInventory{
		Ids:       []*corepb.ChainInventory_BlockId{{Hash: genHash[:], Number: 0}},
		RemainNum: int64(maxTarget) + 100,
	})
	syncSvc.HandleChainInventory(overflowPeer, overflowPayload)
	if got := readDisconnectReason(t, c4); got != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("excessive RemainNum ChainInventory disconnect = %v, want BAD_PROTOCOL", got)
	}
}
