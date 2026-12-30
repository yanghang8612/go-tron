package net

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"errors"
	stdnet "net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// faultInjectDB wraps an ethdb.Database to inject failures on Put and/or Batch.Write.
type faultInjectDB struct {
	ethdb.Database
	onPut        atomic.Pointer[func()]
	failPut      atomic.Bool
	failBatch    atomic.Bool
	onBatchWrite atomic.Pointer[func()]
}

type faultInjectBatch struct {
	ethdb.Batch
	db *faultInjectDB
}

func (db *faultInjectDB) Put(key, value []byte) error {
	if fn := db.onPut.Load(); fn != nil {
		(*fn)()
	}
	if db.failPut.Load() {
		return errors.New("injected put error")
	}
	return db.Database.Put(key, value)
}

func (db *faultInjectDB) NewBatch() ethdb.Batch {
	return &faultInjectBatch{Batch: db.Database.NewBatch(), db: db}
}

func (db *faultInjectDB) NewBatchWithSize(size int) ethdb.Batch {
	return &faultInjectBatch{Batch: db.Database.NewBatchWithSize(size), db: db}
}

func (b *faultInjectBatch) Write() error {
	if fn := b.db.onBatchWrite.Load(); fn != nil && *fn != nil {
		(*fn)()
	}
	if b.db.failBatch.Load() {
		return errors.New("injected batch write error")
	}
	return b.Batch.Write()
}

// NET-02: Forged !verified 0x14 packets must never evict verified cache entries,
// out-of-window packets are dropped before ecrecover, and duplicate 0x14/0x34
// payloads hit pre-ecrecover dedup while legitimate 27-SR bursts pass rate limits.
func TestNET02_PbftCommitCacheProtectionDedupAndRateLimit(t *testing.T) {
	h, bc := makeDataSyncHandler(t)
	h.SetAgreeNodeCount(1)

	validKey, _ := ethcrypto.GenerateKey()
	validAddr := crypto.PubkeyToAddress(&validKey.PublicKey)
	forgedKey, _ := ethcrypto.GenerateKey()
	rawdb.WriteShuffledWitnesses(bc.DB(), []tcommon.Address{validAddr})

	dp := bc.DynProps()
	dp.Set("next_maintenance_time", 100_000_000)
	dp.Set("maintenance_time_interval", 21_600_000)
	bc.SetDynPropsCacheForTest(dp)

	// 1) Insert 200 verified BLOCK entries and 50 verified SRL entries.
	const verifiedBlocks = pbftCommitCacheMaxSize
	for i := int64(1); i <= verifiedBlocks; i++ {
		hash := bytes.Repeat([]byte{byte(i)}, 32)
		payload, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{validKey}, i, 100_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, hash)
		h.HandleCommitMsg(nil, payload)
	}
	for i := int64(1); i <= 50; i++ {
		ep := int64(100_000_000) + i*1000
		payload, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{validKey}, ep, ep, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, []byte("srl"))
		h.HandleCommitMsg(nil, payload)
	}

	// Flood 300 forged (!verified) BLOCK entries and 300 forged SRL entries with distinct keys.
	for i := int64(1); i <= 300; i++ {
		hash := bytes.Repeat([]byte{byte(i)}, 32)
		blkP, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{forgedKey}, verifiedBlocks+i, 100_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, hash)
		h.HandleCommitMsg(nil, blkP)

		ep := int64(100_000_000) + (100+i)*1000
		srlP, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{forgedKey}, ep, ep, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, []byte("forged"))
		h.HandleCommitMsg(nil, srlP)
	}

	h.mu.Lock()
	for i := int64(1); i <= verifiedBlocks; i++ {
		e := h.blockCache[i]
		if e == nil || !e.verified {
			h.mu.Unlock()
			t.Fatalf("verified blockCache entry %d was evicted/corrupted by forged flood", i)
		}
	}
	for i := int64(1); i <= 50; i++ {
		ep := int64(100_000_000) + i*1000
		e := h.srlCache[ep]
		if e == nil || !e.verified {
			h.mu.Unlock()
			t.Fatalf("verified srlCache entry %d was evicted/corrupted by forged flood", ep)
		}
	}
	unvSRL := 0
	for _, e := range h.srlCache {
		if !e.verified {
			unvSRL++
		}
	}
	h.mu.Unlock()
	if unvSRL > pbftCommitUnverifiedMaxSize {
		t.Fatalf("unverified srlCache count = %d, want <= %d", unvSRL, pbftCommitUnverifiedMaxSize)
	}

	// 2) Out-of-window viewN / epoch rejected BEFORE validPbftSign.
	callsBefore := h.validSignCalls.Load()
	farBlk, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{forgedKey}, 100_000, 100_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, make([]byte, 32))
	h.HandleCommitMsg(nil, farBlk)
	farSRL, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{forgedKey}, 1_000_000_000, 1_000_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, []byte("far"))
	h.HandleCommitMsg(nil, farSRL)
	if got := h.validSignCalls.Load(); got != callsBefore {
		t.Fatalf("out-of-window 0x14 invoked validPbftSign: before=%d after=%d", callsBefore, got)
	}

	// 3) Repeated identical 0x14 payload hits pre-ecrecover raw dedup.
	dupPayload, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{forgedKey}, 500, 100_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, make([]byte, 32))
	callsBefore = h.validSignCalls.Load()
	for range 10 {
		h.HandleCommitMsg(nil, dupPayload)
	}
	if got := h.validSignCalls.Load() - callsBefore; got != 1 {
		t.Fatalf("expected 1 validPbftSign call for 10 identical 0x14 replays, got %d", got)
	}

	// 4) Repeated identical 0x34 payload hits pre-ecrecover raw dedup in PbftHandler.
	ph, pbc := makePbftHandlerForTest(t)
	srKeys := generateSRKeys(t, ph, pbc, 27)
	blk := insertCanonicalStubBlocks(t, pbc, 5)
	blkID := blk.ID()

	forged34 := makePbftPayloadWithData(t, forgedKey, 5, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, blkID.Hash[:])
	recBefore := ph.sigRecoverCalls.Load()
	for range 20 {
		ph.HandlePbftMsg(nil, forged34)
	}
	if got := ph.sigRecoverCalls.Load() - recBefore; got != 1 {
		t.Fatalf("expected 1 ecrecover call for 20 identical 0x34 replays, got %d", got)
	}

	// 5) Legitimate 27-SR PBFT burst + 100-block+1-SRL and 3x101 batch delivery
	// through handleProtocolMessage actually populate blockCache/srlCache, while
	// floods exceeding the 500/s (0x34) and 1000/s (0x14) burst are throttled.
	th := NewTronHandler(pbc, txpool.New(), nil)
	t.Cleanup(func() { th.Stop() })
	th.pbftHandler = ph
	th.pbftDataSync = NewPbftDataSyncHandler(pbc, pbc.DB())
	th.pbftDataSync.SetAgreeNodeCount(19)
	dpP := pbc.DynProps()
	dpP.Set("next_maintenance_time", 100_000_000)
	dpP.Set("maintenance_time_interval", 21_600_000)
	pbc.SetDynPropsCacheForTest(dpP)

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.55:18888", false, th)
	peerPS := &peerState{peer: peer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	th.mu.Lock()
	th.peers[peer.ID()] = peerPS
	th.mu.Unlock()

	ph.OnBlockApplied(blk)
	for i := range 27 {
		prep := makePbftPayloadWithDataEpoch(t, srKeys[i], 5, 100_000_000, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, blkID.Hash[:])
		if !th.handleProtocolMessage(peer, p2p.MsgPbftMsg, prep) {
			t.Fatalf("handleProtocolMessage rejected valid 0x34 PREPARE #%d", i)
		}
		comm := makePbftPayloadWithDataEpoch(t, srKeys[i], 5, 100_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, blkID.Hash[:])
		if !th.handleProtocolMessage(peer, p2p.MsgPbftMsg, comm) {
			t.Fatalf("handleProtocolMessage rejected valid 0x34 COMMIT #%d", i)
		}
	}
	if rawdb.ReadBlockSignData(pbc.DB(), 5) == nil {
		t.Fatal("expected 27-SR burst through handleProtocolMessage to persist BlockSignData")
	}

	// 5a) Single 100-block + 1-SRL (101-msg) batch delivery on a fresh peer verifies
	// every message is accepted and stored in blockCache/srlCache.
	c1b, c2b := stdnet.Pipe()
	defer c1b.Close()
	defer c2b.Close()
	syncPeer := p2p.NewPeer(c1b, "198.51.100.56:18888", false, th)
	syncPS := &peerState{peer: syncPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
	th.mu.Lock()
	th.peers[syncPeer.ID()] = syncPS
	th.mu.Unlock()

	for i := int64(1); i <= 100; i++ {
		hash := bytes.Repeat([]byte{byte(i)}, 32)
		payload, _ := buildCommitResultWithData(t, srKeys[:19], i, 100_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, hash)
		th.handleProtocolMessage(syncPeer, p2p.MsgPbftCommitMsg, payload)
	}
	srl1, _ := buildCommitResultWithData(t, srKeys[:19], 100_001_000, 100_001_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, []byte("srl-1"))
	th.handleProtocolMessage(syncPeer, p2p.MsgPbftCommitMsg, srl1)

	if drops := syncPS.rateLimitDrops.Load(); drops != 0 {
		t.Fatalf("101-msg PBFT commit batch suffered %d rate-limit drops, want 0", drops)
	}
	th.pbftDataSync.mu.Lock()
	gotBlocks := len(th.pbftDataSync.blockCache)
	gotSRL := len(th.pbftDataSync.srlCache)
	th.pbftDataSync.mu.Unlock()
	if gotBlocks != 100 || gotSRL != 1 {
		t.Fatalf("after 101-msg batch: blockCache=%d srlCache=%d, want 100 and 1", gotBlocks, gotSRL)
	}

	// 5b) 3x101 (303-msg) burst on a fresh peer (200 blocks retained in blockCache + 3 SRL epochs)
	// must pass without a single rate-limit drop, while flooding beyond 1000 throttles cleanly.
	// Prebuild all payloads before entering the synctest bubble.
	burstPayloads := make([][]byte, 0, 303)
	for batch := int64(0); batch < 3; batch++ {
		for i := int64(1); i <= 100; i++ {
			viewN := batch*100 + i
			hash := make([]byte, 32)
			hash[0] = byte(batch + 1)
			hash[1] = byte(i)
			payload, _ := buildCommitResultWithData(t, srKeys[:1], viewN, 100_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, hash)
			burstPayloads = append(burstPayloads, payload)
		}
		ep := int64(100_000_000) + (batch+1)*1000
		srlP, _ := buildCommitResultWithData(t, srKeys[:1], ep, ep, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, []byte{byte(batch + 1)})
		burstPayloads = append(burstPayloads, srlP)
	}
	floodPayloads := make([][]byte, 800)
	for i := range floodPayloads {
		payload, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{forgedKey}, int64(400+i), 100_000_000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, make([]byte, 32))
		floodPayloads[i] = payload
	}

	// Run live handler burst and flood checks inside a synctest bubble so the
	// virtual clock is frozen for BOTH TronHandler's fallback bucket AND sibling
	// p2p.RateLimiter (which calls time.Now()), making drop assertions 100%
	// refill-proof even under heavy scheduling pauses.
	actualP2POwns := func(code byte) bool {
		rl := p2p.NewRateLimiter()
		for range 4096 {
			if !rl.Allow(code) {
				return true
			}
		}
		return false
	}
	wantP2PMsg := actualP2POwns(p2p.MsgPbftMsg)
	wantP2PCommit := actualP2POwns(p2p.MsgPbftCommitMsg)
	msgFloodPayloads := make([][]byte, 580)
	for i := range msgFloodPayloads {
		msgFloodPayloads[i] = makePbftPayloadWithData(t, forgedKey, int64(10+i), corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, blkID.Hash[:])
	}
	bubbleSRAddrs := make([]tcommon.Address, len(srKeys))
	for i, k := range srKeys {
		bubbleSRAddrs[i] = crypto.PubkeyToAddress(&k.PublicKey)
	}

	synctest.Test(t, func(t *testing.T) {
		bubbleBC := makeTestChain(t)
		bubbleDP := bubbleBC.DynProps()
		bubbleDP.Set("allow_pbft", 1)
		bubbleDP.Set("next_maintenance_time", 100_000_000)
		bubbleDP.Set("maintenance_time_interval", 21_600_000)
		bubbleBC.SetDynPropsCacheForTest(bubbleDP)
		rawdb.WriteShuffledWitnesses(bubbleBC.DB(), bubbleSRAddrs)

		bubbleTH := NewTronHandler(bubbleBC, txpool.New(), nil)
		defer bubbleTH.Stop()
		bubbleTH.pbftDataSync = NewPbftDataSyncHandler(bubbleBC, bubbleBC.DB())
		bubbleTH.pbftDataSync.SetAgreeNodeCount(1)

		nowBubble := time.Now()
		c1c, c2c := stdnet.Pipe()
		defer c1c.Close()
		defer c2c.Close()
		burstPeer := p2p.NewPeer(c1c, "198.51.100.57:18888", false, bubbleTH)
		burstPS := &peerState{peer: burstPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		burstPS.lastRateLimitSummaryNanos.Store(nowBubble.UnixNano())
		bubbleTH.mu.Lock()
		bubbleTH.peers[burstPeer.ID()] = burstPS
		bubbleTH.mu.Unlock()

		for _, payload := range burstPayloads {
			bubbleTH.handleProtocolMessage(burstPeer, p2p.MsgPbftCommitMsg, payload)
		}
		if drops := burstPS.rateLimitDrops.Load(); drops != 0 {
			t.Fatalf("3x101 (303-msg) PBFT commit burst suffered %d drops, want 0", drops)
		}
		bubbleTH.pbftDataSync.mu.Lock()
		gotBurstBlocks := len(bubbleTH.pbftDataSync.blockCache)
		gotBurstSRL := len(bubbleTH.pbftDataSync.srlCache)
		bubbleTH.pbftDataSync.mu.Unlock()
		if gotBurstBlocks != pbftCommitCacheMaxSize || gotBurstSRL != 3 {
			t.Fatalf("after 3x101 burst: blockCache=%d srlCache=%d, want %d and 3", gotBurstBlocks, gotBurstSRL, pbftCommitCacheMaxSize)
		}

		// Drain remaining 697 permits to reach 1000, then 103 more flood packets -> exact 103 drops
		// under the shared frozen virtual clock (or > 0 if p2p.RateLimiter owns 0x14 with a different rate).
		for _, payload := range floodPayloads {
			bubbleTH.handleProtocolMessage(burstPeer, p2p.MsgPbftCommitMsg, payload)
		}
		if !wantP2PCommit {
			if drops := burstPS.rateLimitDrops.Load(); drops != 103 {
				t.Fatalf("0x14 flood under synctest frozen clock dropped %d packets, want exact 103 (303+800-1000)", drops)
			}
		} else if drops := burstPS.rateLimitDrops.Load(); drops == 0 {
			t.Fatal("0x14 flood beyond p2p.RateLimiter burst under synctest suffered 0 drops, want > 0")
		}

		// 5c) 0x34 flood beyond 500 burst throttles deterministically under synctest frozen clock.
		c1d, c2d := stdnet.Pipe()
		defer c1d.Close()
		defer c2d.Close()
		msgFloodPeer := p2p.NewPeer(c1d, "198.51.100.58:18888", false, bubbleTH)
		msgFloodPS := &peerState{peer: msgFloodPeer, connState: peerStateHandshaked, rl: p2p.NewRateLimiter()}
		msgFloodPS.lastRateLimitSummaryNanos.Store(nowBubble.UnixNano())
		bubbleTH.mu.Lock()
		bubbleTH.peers[msgFloodPeer.ID()] = msgFloodPS
		bubbleTH.mu.Unlock()
		for _, p := range msgFloodPayloads {
			bubbleTH.handleProtocolMessage(msgFloodPeer, p2p.MsgPbftMsg, p)
		}
		if !wantP2PMsg {
			if drops := msgFloodPS.rateLimitDrops.Load(); drops != 80 {
				t.Fatalf("0x34 flood under synctest frozen clock dropped %d packets, want exact 80 (580-500)", drops)
			}
		} else if drops := msgFloodPS.rateLimitDrops.Load(); drops == 0 {
			t.Fatal("0x34 flood beyond p2p.RateLimiter burst under synctest suffered 0 drops, want > 0")
		}
	})

	// 5d) Deterministic exact burst/drop counts, sustained 303/s over 5 consecutive seconds,
	// capability detection parity against independent p2p.NewRateLimiter() observation,
	// and single-owner delegation check.
	fixedClock := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	var exactLim peerPbftLimiter
	var allowedCommit, droppedCommit int
	for range 1040 {
		if exactLim.allow(p2p.MsgPbftCommitMsg, fixedClock) {
			allowedCommit++
		} else {
			droppedCommit++
		}
	}
	if allowedCommit != 1000 || droppedCommit != 40 {
		t.Fatalf("deterministic 0x14 burst: allowed=%d dropped=%d, want 1000 and 40", allowedCommit, droppedCommit)
	}
	var allowedMsg, droppedMsg int
	for range 540 {
		if exactLim.allow(p2p.MsgPbftMsg, fixedClock) {
			allowedMsg++
		} else {
			droppedMsg++
		}
	}
	if allowedMsg != 500 || droppedMsg != 40 {
		t.Fatalf("deterministic 0x34 burst: allowed=%d dropped=%d, want 500 and 40", allowedMsg, droppedMsg)
	}

	var lim peerPbftLimiter
	clock := fixedClock
	for sec := range 5 {
		for range 303 {
			if !lim.allow(p2p.MsgPbftCommitMsg, clock) {
				t.Fatalf("sustained 303/s 0x14 dropped at second %d", sec)
			}
		}
		clock = clock.Add(time.Second)
	}
	handlesMsg, handlesCommit := probeP2PPbftLimiter()
	if handlesMsg != wantP2PMsg || handlesCommit != wantP2PCommit {
		t.Fatalf("probeP2PPbftLimiter() = (%v, %v), want independent p2p.RateLimiter behavior (%v, %v)",
			handlesMsg, handlesCommit, wantP2PMsg, wantP2PCommit)
	}
	probePS := &peerState{rl: p2p.NewRateLimiter()}
	for range 10 {
		if !probePS.allowPbftMessage(p2p.MsgPbftCommitMsg, fixedClock) {
			t.Fatal("allowPbftMessage unexpectedly denied within initial burst")
		}
	}
	if wantP2PCommit && probePS.pbftRL.inited {
		t.Fatal("fallback pbftRL initialized despite p2p.RateLimiter owning 0x14")
	}
	if !wantP2PCommit && !probePS.pbftRL.inited {
		t.Fatal("fallback pbftRL was not engaged when p2p.RateLimiter does not own 0x14")
	}
	if wantP2PMsg {
		probeMsgPS := &peerState{rl: p2p.NewRateLimiter()}
		if !probeMsgPS.allowPbftMessage(p2p.MsgPbftMsg, fixedClock) || probeMsgPS.pbftRL.inited {
			t.Fatal("0x34 did not delegate solely to p2p.RateLimiter")
		}
	}
	mergedPS := &peerState{rl: p2p.NewRateLimiter()}
	for range 10 {
		if !mergedPS.allowPbftMessageWithMode(p2p.MsgPbftCommitMsg, clock, true, true) {
			t.Fatal("merged-mode delegation unexpectedly denied")
		}
	}
	if mergedPS.pbftRL.inited {
		t.Fatal("fallback pbftRL must remain unused when p2p.RateLimiter owns the message code")
	}
}

// NET-43: PbftDataSyncHandler.allowPBFT must not latch before solidification.
func TestNET43_PbftDataSyncAllowPBFTOnlyLatchesWhenSolidified(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
	core.SetupGenesisBlock(diskdb, genesis)
	bc, err := core.NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bc.Close() })

	// Advance head to 5 while latest_solidified_block_num remains 0 (head > solid).
	insertCanonicalStubBlocks(t, bc, 5)
	ds := NewPbftDataSyncHandler(bc, bc.DB())

	dp := bc.DynProps()
	dp.Set("allow_pbft", 1)
	dp.Set("latest_solidified_block_num", 0)
	bc.SetDynPropsCacheForTest(dp)

	if !ds.allowPBFT() {
		t.Fatal("expected allowPBFT() == true when allow_pbft=1 unsolidified")
	}
	if ds.pbftActive.Load() {
		t.Fatal("pbftActive must NOT latch permanently while head > solid")
	}

	// Simulate fork rollback reverting allow_pbft back to 0 before solidification.
	dp = bc.DynProps()
	dp.Set("allow_pbft", 0)
	dp.Set("latest_solidified_block_num", 0)
	bc.SetDynPropsCacheForTest(dp)
	if ds.allowPBFT() {
		t.Fatal("expected allowPBFT() to flip back to false after unsolidified rollback")
	}

	// Solidify allow_pbft=1 (solid >= head): must now latch permanently.
	dp = bc.DynProps()
	dp.Set("allow_pbft", 1)
	dp.Set("latest_solidified_block_num", 5)
	bc.SetDynPropsCacheForTest(dp)
	if !ds.allowPBFT() {
		t.Fatal("expected allowPBFT() == true once solidified")
	}
	if !ds.pbftActive.Load() {
		t.Fatal("expected pbftActive to latch permanently once solid >= head")
	}
}

// NET-44: PbftDataSyncHandler enforces 10m TTL on lookup/overwrite/consumption
// and never evicts unrelated entries when updating an existing key in a full cache.
func TestNET44_PbftCommitCacheTTLAndExistingKeyUpdate(t *testing.T) {
	h, bc := makeDataSyncHandler(t)
	h.SetAgreeNodeCount(1)

	k, _ := ethcrypto.GenerateKey()
	addr := crypto.PubkeyToAddress(&k.PublicKey)
	rawdb.WriteShuffledWitnesses(bc.DB(), []tcommon.Address{addr})

	curTime := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	var timeMu sync.Mutex
	h.nowFunc = func() time.Time {
		timeMu.Lock()
		defer timeMu.Unlock()
		return curTime
	}
	advanceTime := func(d time.Duration) {
		timeMu.Lock()
		curTime = curTime.Add(d)
		timeMu.Unlock()
	}

	// 1) Expired entry must be ignored by ProcessOnBlock.
	blk1 := insertCanonicalStubBlocks(t, bc, 1)
	id1 := blk1.ID()
	p1, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{k}, 1, bc.NextMaintenanceTime(), corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id1.Hash[:])
	h.HandleCommitMsg(nil, p1)
	advanceTime(pbftCommitCacheTTL + time.Second)
	h.ProcessOnBlock(blk1)
	if rawdb.ReadBlockSignData(bc.DB(), 1) != nil {
		t.Fatal("expected expired cached commit entry to be ignored by ProcessOnBlock")
	}

	// 2) An expired verified entry must not block an unverified future
	// replacement, even when the latter needs the next witness schedule.
	pOld, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{k}, 3, bc.NextMaintenanceTime(), corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, bytes.Repeat([]byte{0xaa}, 32))
	h.HandleCommitMsg(nil, pOld)
	if e := h.blockCache[3]; e == nil || !e.verified {
		t.Fatal("missing original verified entry")
	}
	advanceTime(pbftCommitCacheTTL + time.Second)
	nextSigner, _ := ethcrypto.GenerateKey()
	futureHash := bytes.Repeat([]byte{0xbb}, 32)
	pFresh, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{nextSigner}, 3, bc.NextMaintenanceTime()+testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, futureHash)
	h.HandleCommitMsg(nil, pFresh)
	if e := h.blockCache[3]; e == nil || e.verified || !bytes.Equal(e.raw.Data, futureHash) {
		t.Fatal("expired verified entry blocked replacement")
	}

	// 3) Updating an existing key in a full cache must NOT evict any unrelated key.
	h.mu.Lock()
	h.blockCache = make(map[int64]*commitCacheEntry, pbftCommitCacheMaxSize)
	h.mu.Unlock()
	for i := int64(10); i < 10+pbftCommitCacheMaxSize; i++ {
		p, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{k}, i, bc.NextMaintenanceTime(), corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, bytes.Repeat([]byte{byte(i)}, 32))
		h.HandleCommitMsg(nil, p)
	}
	// Update existing key 10 with a different payload (different raw hash to bypass rawDedup).
	p10New, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{k}, 10, testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, bytes.Repeat([]byte{0xee}, 32))
	h.HandleCommitMsg(nil, p10New)

	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.blockCache) != pbftCommitCacheMaxSize {
		t.Fatalf("blockCache size = %d, want %d", len(h.blockCache), pbftCommitCacheMaxSize)
	}
	for i := int64(10); i < 10+pbftCommitCacheMaxSize; i++ {
		if h.blockCache[i] == nil {
			t.Fatalf("unrelated key %d was evicted during existing-key update", i)
		}
	}
	if e10 := h.blockCache[10]; e10 == nil || e10.raw.GetEpoch() != testPbftEpoch || !bytes.Equal(e10.raw.GetData(), bytes.Repeat([]byte{0xee}, 32)) {
		t.Fatalf("key 10 was not updated with replacement payload: got %+v", e10)
	}
}

// NET-27: onCommit releases smMu before DB writes, does not advance
// LATEST_PBFT_BLOCK_NUM on batch write error, retains slot on error, and
// ProcessOnBlock handles write errors cleanly without losing cache entries.
func TestNET27_PbftPersistOffLockAtomicAndErrorHandling(t *testing.T) {
	baseDB := ethrawdb.NewMemoryDatabase()
	fdb := &faultInjectDB{Database: baseDB}
	sdb := state.NewDatabase(fdb)
	genesis := &params.Genesis{Config: params.MainnetChainConfig, Timestamp: 0}
	core.SetupGenesisBlock(fdb, genesis)
	bc, err := core.NewBlockChain(fdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bc.Close() })

	dp := bc.DynProps()
	dp.Set("allow_pbft", 1)
	dp.Set("next_maintenance_time", testPbftEpoch)
	bc.SetDynPropsCacheForTest(dp)

	h := NewPbftHandler(bc, fdb, nil, nil)
	h.SetAgreeNodeCount(2)
	keys := generateSRKeys(t, h, bc, 3)

	blk := insertCanonicalStubBlocks(t, bc, 7)
	id := blk.ID()

	// 1) Verify smMu is NOT held during the actual Pebble batch.Write() call.
	entered := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		fdb.onBatchWrite.Store(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var batchHookOnce sync.Once
	batchHook := func() {
		batchHookOnce.Do(func() {
			close(entered)
			<-release
		})
	}
	fdb.onBatchWrite.Store(&batchHook)

	h.OnBlockApplied(blk)
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[0], 7, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[1], 7, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[0], 7, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id.Hash[:]))

	// Inject batch write failure first so we also test atomic failure behavior.
	// Precompute signed payload on the main test goroutine (no t.Fatal in worker).
	commit7Key1 := makePbftPayloadWithData(t, keys[1], 7, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id.Hash[:])
	fdb.failBatch.Store(true)
	doneCommit := make(chan struct{})
	go func() {
		defer close(doneCommit)
		h.HandlePbftMsg(nil, commit7Key1)
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Batch.Write() hook")
	}

	// Acquire smMu while Batch.Write() itself is blocked — would deadlock if smMu were held.
	lockOK := make(chan struct{})
	go func() {
		h.smMu.Lock()
		h.smMu.Unlock()
		close(lockOK)
	}()
	select {
	case <-lockOK:
	case <-time.After(2 * time.Second):
		t.Fatal("smMu remained held across Batch.Write()")
	}
	close(release)
	<-doneCommit
	fdb.onBatchWrite.Store(nil)

	// Batch failed: neither BlockSignData nor LATEST_PBFT_BLOCK_NUM may advance, and slot must remain for retry.
	if rawdb.ReadBlockSignData(fdb, 7) != nil {
		t.Fatal("BlockSignData written despite injected batch failure")
	}
	if got := rawdb.ReadLatestPbftBlockNum(fdb); got != -1 {
		t.Fatalf("LATEST_PBFT_BLOCK_NUM advanced to %d despite batch failure", got)
	}
	h.smMu.Lock()
	_, slotStillPresent := h.preVotes[pbftNo(7, corepb.PBFTMessage_BLOCK)]
	h.smMu.Unlock()
	if !slotStillPresent {
		t.Fatal("slot was dropped before DB write succeeded")
	}

	// Clear fault; 3rd SR vote triggers retry and commits atomically.
	fdb.failBatch.Store(false)
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[2], 7, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[2], 7, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id.Hash[:]))
	if rawdb.ReadBlockSignData(fdb, 7) == nil {
		t.Fatal("expected BlockSignData to persist on retry after fault cleared")
	}
	if got := rawdb.ReadLatestPbftBlockNum(fdb); got != 7 {
		t.Fatalf("LATEST_PBFT_BLOCK_NUM = %d, want 7 after atomic persist", got)
	}

	// 1b) Unavailable canonical block ID with viewN <= head (block #5 deleted from
	// canonical index while head=7) exercises BlockIDByNumber(5)==false as retryable,
	// retaining quorum state and persisting once canonical block #5 is restored.
	blk5 := bc.GetBlockByNumber(5)
	if blk5 == nil {
		t.Fatal("expected block #5 to exist before removal")
	}
	id5 := blk5.ID()
	if err := rawdb.DeleteBlockBody(fdb, 5); err != nil {
		t.Fatalf("delete block #5 body: %v", err)
	}
	if err := rawdb.DeleteBlockNumberHash(fdb, 5); err != nil {
		t.Fatalf("delete block #5 hash index: %v", err)
	}
	if _, ok := bc.BlockIDByNumber(5); ok {
		t.Fatal("expected BlockIDByNumber(5) == false after removing canonical index")
	}
	h.OnBlockApplied(blk5)
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[0], 5, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id5.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[1], 5, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id5.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[0], 5, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id5.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[1], 5, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id5.Hash[:]))
	if rawdb.ReadBlockSignData(fdb, 5) != nil {
		t.Fatal("BlockSignData persisted while canonical block #5 ID was unavailable")
	}
	h.smMu.Lock()
	_, slot5Kept := h.preVotes[pbftNo(5, corepb.PBFTMessage_BLOCK)]
	_, slot5Completed := h.completedSlots[pbftNo(5, corepb.PBFTMessage_BLOCK)]
	h.smMu.Unlock()
	if !slot5Kept || slot5Completed {
		t.Fatalf("missing canonical ID for viewN=5 <= head=7 dropped or falsely completed slot: kept=%v completed=%v", slot5Kept, slot5Completed)
	}
	if err := rawdb.WriteBlock(fdb, blk5); err != nil {
		t.Fatalf("restore block #5: %v", err)
	}
	if _, ok := bc.BlockIDByNumber(5); !ok {
		t.Fatal("expected BlockIDByNumber(5) == true after restore")
	}
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[2], 5, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id5.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[2], 5, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id5.Hash[:]))
	if rawdb.ReadBlockSignData(fdb, 5) == nil {
		t.Fatal("expected block #5 quorum to persist once canonical ID became available")
	}

	// 1c) Concurrent eligible commit arriving WHILE a retryable persist is in-flight
	// must trigger an automatic retry on the persisting goroutine without requiring
	// any subsequent vote (R2-15).
	blk8 := insertCanonicalStubBlocks(t, bc, 8)
	id8 := blk8.ID()
	h.OnBlockApplied(blk8)
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[0], 8, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id8.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[1], 8, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id8.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[2], 8, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id8.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[0], 8, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id8.Hash[:]))

	fdb.failBatch.Store(true)
	attempt1Entered := make(chan struct{})
	attempt1Release := make(chan struct{})
	var attempt1Once sync.Once
	var writeAttempts atomic.Int32
	retryHook := func() {
		writeAttempts.Add(1)
		attempt1Once.Do(func() {
			close(attempt1Entered)
			<-attempt1Release
		})
	}
	fdb.onBatchWrite.Store(&retryHook)
	t.Cleanup(func() {
		fdb.onBatchWrite.Store(nil)
		select {
		case <-attempt1Release:
		default:
			close(attempt1Release)
		}
	})

	commit8Key1 := makePbftPayloadWithData(t, keys[1], 8, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id8.Hash[:])
	commit8Key2 := makePbftPayloadWithData(t, keys[2], 8, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id8.Hash[:])
	done8 := make(chan struct{})
	go func() {
		defer close(done8)
		h.HandlePbftMsg(nil, commit8Key1)
	}()
	select {
	case <-attempt1Entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for attempt 1 Batch.Write() barrier")
	}
	// Deliver SR 2's COMMIT in a bounded goroutine while attempt 1 holds
	// persistingSlots[no] and is about to fail retryably (if a busy-marker
	// regression serialized SR 2 onto pbftLatestBlockNumMu, fail cleanly by timeout).
	sr2Done := make(chan struct{})
	go func() {
		defer close(sr2Done)
		h.HandlePbftMsg(nil, commit8Key2)
	}()
	select {
	case <-sr2Done:
	case <-time.After(2 * time.Second):
		close(attempt1Release)
		t.Fatal("concurrent SR 2 COMMIT blocked while attempt 1 held Batch.Write() (busy-marker regression)")
	}
	// Switch onBatchWrite to clear failBatch on the 2nd attempt so attempt 1 fails
	// retryably and the automatic retry commits atomically.
	attempt2Hook := func() {
		writeAttempts.Add(1)
		fdb.failBatch.Store(false)
	}
	fdb.onBatchWrite.Store(&attempt2Hook)
	close(attempt1Release)
	<-done8
	fdb.onBatchWrite.Store(nil)
	fdb.failBatch.Store(false)

	if got := writeAttempts.Load(); got != 2 {
		t.Fatalf("expected exactly 2 persist attempts (1 failed + 1 automatic concurrent-vote retry), got %d", got)
	}
	sign8 := rawdb.ReadBlockSignData(fdb, 8)
	if sign8 == nil || len(sign8.GetSignature()) != 3 {
		t.Fatalf("block #8 automatic retry did not persist updated 3-sig proof: sign=%v", sign8)
	}
	if got := rawdb.ReadLatestPbftBlockNum(fdb); got != 8 {
		t.Fatalf("LATEST_PBFT_BLOCK_NUM = %d, want 8 after automatic concurrent-vote retry", got)
	}

	// 1d) Unavailable canonical block ID (viewN ahead of head) is retryable, NOT
	// treated as persisted success: slot stays alive and persists once block arrives.
	blk9 := stubBlock(9, id8.Hash)
	id9 := blk9.ID()
	h.OnBlockApplied(blk9)
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[0], 9, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id9.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[1], 9, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id9.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[0], 9, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id9.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[1], 9, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id9.Hash[:]))
	if rawdb.ReadBlockSignData(fdb, 9) != nil {
		t.Fatal("BlockSignData persisted before block #9 was canonical")
	}
	h.smMu.Lock()
	_, slot9Kept := h.preVotes[pbftNo(9, corepb.PBFTMessage_BLOCK)]
	_, slot9Completed := h.completedSlots[pbftNo(9, corepb.PBFTMessage_BLOCK)]
	h.smMu.Unlock()
	if !slot9Kept || slot9Completed {
		t.Fatalf("unavailable canonical block #9 dropped or falsely completed slot: kept=%v completed=%v", slot9Kept, slot9Completed)
	}
	if err := bc.InsertBlockWithoutVerify(blk9); err != nil {
		t.Fatal(err)
	}
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[2], 9, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id9.Hash[:]))
	h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[2], 9, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id9.Hash[:]))
	if rawdb.ReadBlockSignData(fdb, 9) == nil {
		t.Fatal("expected block #9 quorum to persist once canonical block became available")
	}
	if got := rawdb.ReadLatestPbftBlockNum(fdb); got != 9 {
		t.Fatalf("LATEST_PBFT_BLOCK_NUM = %d, want 9", got)
	}

	// 1e) NET-27 SRL fork-switch supersession at testBeforePersist: when a
	// maintenance SRL quorum releases smMu and parks before acquiring the per-slot
	// persist stripe, a concurrent fork switch (OnMaintenanceWithEpoch isSwitch=true)
	// removes its slot generation and the old worker MUST skip rawdb.WriteSrSignData
	// and leave Pebble clean!
	const srlEpoch int64 = 1700000000000
	dp.Set("maintenance_time_interval", 21600000)
	dp.Set("next_maintenance_time", srlEpoch)
	bc.SetDynPropsCacheForTest(dp)
	oldSRs := make([]tcommon.Address, 0, len(keys))
	for _, k := range keys {
		oldSRs = append(oldSRs, crypto.PubkeyToAddress(&k.PublicKey))
	}
	srlProto := &corepb.SRL{}
	for _, a := range oldSRs {
		addr := a
		srlProto.SrAddress = append(srlProto.SrAddress, addr[:])
	}
	srlData, err := proto.Marshal(srlProto)
	if err != nil {
		t.Fatalf("marshal SRL: %v", err)
	}
	makeEpochPayload := func(key *ecdsa.PrivateKey, msgType corepb.PBFTMessage_MsgType) []byte {
		raw := &corepb.PBFTMessage_Raw{
			MsgType:  msgType,
			DataType: corepb.PBFTMessage_SRL,
			ViewN:    srlEpoch,
			Epoch:    srlEpoch,
			Data:     srlData,
		}
		rawBytes, err := proto.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(rawBytes)
		sig, err := crypto.Sign(sum[:], key)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := proto.Marshal(&corepb.PBFTMessage{RawData: raw, Signature: sig})
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}
	h.OnMaintenanceWithEpoch(blk9, oldSRs, srlEpoch, false)
	h.HandlePbftMsg(nil, makeEpochPayload(keys[0], corepb.PBFTMessage_PREPARE))
	h.HandlePbftMsg(nil, makeEpochPayload(keys[1], corepb.PBFTMessage_PREPARE))
	h.HandlePbftMsg(nil, makeEpochPayload(keys[0], corepb.PBFTMessage_COMMIT))

	srlPersistEntered := make(chan struct{})
	srlPersistRelease := make(chan struct{})
	var srlPersistOnce sync.Once
	h.smMu.Lock()
	h.testBeforePersist = func(viewN int64) {
		if viewN == srlEpoch {
			srlPersistOnce.Do(func() {
				close(srlPersistEntered)
				<-srlPersistRelease
			})
		}
	}
	h.smMu.Unlock()
	defer func() {
		h.smMu.Lock()
		h.testBeforePersist = nil
		h.smMu.Unlock()
		select {
		case <-srlPersistRelease:
		default:
			close(srlPersistRelease)
		}
	}()

	srlCommit1Payload := makeEpochPayload(keys[1], corepb.PBFTMessage_COMMIT)
	srlCommitDone := make(chan struct{})
	go func() {
		defer close(srlCommitDone)
		h.HandlePbftMsg(nil, srlCommit1Payload)
	}()
	select {
	case <-srlPersistEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("NET-27 SRL: timed out waiting for testBeforePersist barrier")
	}

	// Fork switch supersedes the SRL slot while the old worker is parked off-lock!
	h.OnMaintenanceWithEpoch(blk9, oldSRs[:1], srlEpoch, true)
	close(srlPersistRelease)
	select {
	case <-srlCommitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("NET-27 SRL: timed out waiting for superseded SRL commit goroutine")
	}
	h.smMu.Lock()
	h.testBeforePersist = nil
	h.smMu.Unlock()
	if got := rawdb.ReadSrSignData(fdb, srlEpoch); got != nil {
		t.Fatalf("NET-27 SRL: superseded maintenance quorum persisted stale SrSignData after fork switch: %+v", got)
	}

	// 1f) NET-27 SRL fork-switch during ACTIVE SYNC: wire a real *SyncService
	// into PbftHandler; park an SRL quorum at testBeforePersist, transition into
	// syncing, and fire OnMaintenanceWithEpoch(..., isSwitch=true) -> switch
	// invalidation MUST still clear slotGen[no] AND the pre-write sync guard MUST
	// skip rawdb.WriteSrSignData, leaving Pebble completely clean!
	ssPbft := NewSyncService(bc, nil)
	defer ssPbft.Stop()
	hSync := NewPbftHandler(bc, fdb, nil, ssPbft)
	hSync.SetAgreeNodeCount(2)
	const srlEpochSync int64 = 1700021600000
	dp.Set("next_maintenance_time", srlEpochSync)
	bc.SetDynPropsCacheForTest(dp)
	makeSyncEpochPayload := func(key *ecdsa.PrivateKey, msgType corepb.PBFTMessage_MsgType) []byte {
		raw := &corepb.PBFTMessage_Raw{
			MsgType:  msgType,
			DataType: corepb.PBFTMessage_SRL,
			ViewN:    srlEpochSync,
			Epoch:    srlEpochSync,
			Data:     srlData,
		}
		rawBytes, err := proto.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(rawBytes)
		sig, err := crypto.Sign(sum[:], key)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := proto.Marshal(&corepb.PBFTMessage{RawData: raw, Signature: sig})
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}
	hSync.OnMaintenanceWithEpoch(blk9, oldSRs, srlEpochSync, false)
	hSync.HandlePbftMsg(nil, makeSyncEpochPayload(keys[0], corepb.PBFTMessage_PREPARE))
	hSync.HandlePbftMsg(nil, makeSyncEpochPayload(keys[1], corepb.PBFTMessage_PREPARE))
	hSync.HandlePbftMsg(nil, makeSyncEpochPayload(keys[0], corepb.PBFTMessage_COMMIT))

	syncPersistEntered := make(chan struct{})
	syncPersistRelease := make(chan struct{})
	var syncPersistOnce sync.Once
	hSync.smMu.Lock()
	hSync.testBeforePersist = func(viewN int64) {
		if viewN == srlEpochSync {
			syncPersistOnce.Do(func() {
				close(syncPersistEntered)
				<-syncPersistRelease
			})
		}
	}
	hSync.smMu.Unlock()
	defer func() {
		hSync.smMu.Lock()
		hSync.testBeforePersist = nil
		hSync.smMu.Unlock()
		select {
		case <-syncPersistRelease:
		default:
			close(syncPersistRelease)
		}
	}()

	// Precompute signed payload on the main test goroutine (never call t.Fatal from a worker goroutine).
	syncCommit1Payload := makeSyncEpochPayload(keys[1], corepb.PBFTMessage_COMMIT)
	syncCommitDone := make(chan struct{})
	go func() {
		defer close(syncCommitDone)
		hSync.HandlePbftMsg(nil, syncCommit1Payload)
	}()
	select {
	case <-syncPersistEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("NET-27 SRL sync: timed out waiting for testBeforePersist barrier")
	}

	// Activate sync and trigger maintenance fork switch while old worker is parked!
	ssPbft.mu.Lock()
	ssPbft.initSessionLocked(time.Now())
	ssPbft.mu.Unlock()
	if !ssPbft.IsSyncing() {
		t.Fatal("NET-27 SRL sync: expected SyncService.IsSyncing() == true")
	}
	hSync.OnMaintenanceWithEpoch(blk9, oldSRs[:1], srlEpochSync, true)
	hSync.smMu.Lock()
	genAfterSyncSwitch := hSync.slotGen[pbftNo(srlEpochSync, corepb.PBFTMessage_SRL)]
	hSync.smMu.Unlock()
	if genAfterSyncSwitch != 0 {
		t.Fatalf("NET-27 SRL sync: fork switch during active sync did not invalidate slotGen: got %d, want 0", genAfterSyncSwitch)
	}
	close(syncPersistRelease)
	select {
	case <-syncCommitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("NET-27 SRL sync: timed out waiting for superseded SRL commit goroutine")
	}
	if got := rawdb.ReadSrSignData(fdb, srlEpochSync); got != nil {
		t.Fatalf("NET-27 SRL sync: superseded quorum persisted stale SrSignData during sync fork switch: %+v", got)
	}

	// 1g) NET-27 independent SYNC-ONLY rejection (NO fork switch, unchanged slotGen)
	// AND 1h) independent PAUSE-ONLY rejection (IsSyncing()==false, IsPaused()==true):
	// Match Java PbftMessageHandle.java:210-216,265-284 — rejecting persistence
	// during sync or pause MUST remove active voting state (removeNoLock) without
	// marking completedSlots, so once sync/pause ends a late 3rd SR's COMMIT CANNOT
	// revive the retained tally and persist the old proposal!
	for _, tc := range []struct {
		name      string
		epoch     int64
		pauseOnly bool
	}{
		{name: "1g-sync-only", epoch: 1700025200000, pauseOnly: false},
		{name: "1h-pause-only", epoch: 1700028800000, pauseOnly: true},
	} {
		ssGuard := NewSyncService(bc, nil)
		defer ssGuard.Stop()
		hGuard := NewPbftHandler(bc, fdb, nil, ssGuard)
		hGuard.SetAgreeNodeCount(2)
		dp.Set("next_maintenance_time", tc.epoch)
		bc.SetDynPropsCacheForTest(dp)

		makeGuardPayload := func(key *ecdsa.PrivateKey, msgType corepb.PBFTMessage_MsgType) []byte {
			raw := &corepb.PBFTMessage_Raw{
				MsgType:  msgType,
				DataType: corepb.PBFTMessage_SRL,
				ViewN:    tc.epoch,
				Epoch:    tc.epoch,
				Data:     srlData,
			}
			rawBytes, err := proto.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(rawBytes)
			sig, err := crypto.Sign(sum[:], key)
			if err != nil {
				t.Fatal(err)
			}
			payload, err := proto.Marshal(&corepb.PBFTMessage{RawData: raw, Signature: sig})
			if err != nil {
				t.Fatal(err)
			}
			return payload
		}
		// Precompute ALL payloads on the main test goroutine.
		prep0 := makeGuardPayload(keys[0], corepb.PBFTMessage_PREPARE)
		prep1 := makeGuardPayload(keys[1], corepb.PBFTMessage_PREPARE)
		prep2 := makeGuardPayload(keys[2], corepb.PBFTMessage_PREPARE)
		comm0 := makeGuardPayload(keys[0], corepb.PBFTMessage_COMMIT)
		comm1 := makeGuardPayload(keys[1], corepb.PBFTMessage_COMMIT)
		comm2 := makeGuardPayload(keys[2], corepb.PBFTMessage_COMMIT)

		hGuard.OnMaintenanceWithEpoch(blk9, oldSRs, tc.epoch, false)
		hGuard.HandlePbftMsg(nil, prep0)
		hGuard.HandlePbftMsg(nil, prep1)
		hGuard.HandlePbftMsg(nil, prep2)
		hGuard.HandlePbftMsg(nil, comm0)

		guardEntered := make(chan struct{})
		guardRelease := make(chan struct{})
		var guardOnce sync.Once
		hGuard.smMu.Lock()
		hGuard.testBeforePersist = func(viewN int64) {
			if viewN == tc.epoch {
				guardOnce.Do(func() {
					close(guardEntered)
					<-guardRelease
				})
			}
		}
		slotNo := pbftNo(tc.epoch, corepb.PBFTMessage_SRL)
		genBeforeGuard := hGuard.slotGen[slotNo]
		hGuard.smMu.Unlock()
		defer func() {
			hGuard.smMu.Lock()
			hGuard.testBeforePersist = nil
			hGuard.smMu.Unlock()
			select {
			case <-guardRelease:
			default:
				close(guardRelease)
			}
		}()
		if genBeforeGuard == 0 {
			t.Fatalf("NET-27 %s: expected non-zero slotGen before persist", tc.name)
		}

		guardDone := make(chan struct{})
		go func() {
			defer close(guardDone)
			hGuard.HandlePbftMsg(nil, comm1)
		}()
		select {
		case <-guardEntered:
		case <-time.After(2 * time.Second):
			t.Fatalf("NET-27 %s: timed out waiting for testBeforePersist", tc.name)
		}

		// Enter sync-only OR pause-only WITHOUT any fork switch (slotGen MUST stay unchanged!).
		if tc.pauseOnly {
			ssGuard.pause.Enter(10, errors.New("test pbft pause-only guard"))
			if ssGuard.IsSyncing() || !ssGuard.IsPaused() {
				t.Fatalf("NET-27 %s: expected IsSyncing()==false && IsPaused()==true", tc.name)
			}
		} else {
			ssGuard.mu.Lock()
			ssGuard.initSessionLocked(time.Now())
			ssGuard.mu.Unlock()
			if !ssGuard.IsSyncing() || ssGuard.IsPaused() {
				t.Fatalf("NET-27 %s: expected IsSyncing()==true && IsPaused()==false", tc.name)
			}
		}
		hGuard.smMu.Lock()
		genDuringGuard := hGuard.slotGen[slotNo]
		hGuard.smMu.Unlock()
		if genDuringGuard != genBeforeGuard {
			t.Fatalf("NET-27 %s: slotGen unexpectedly changed without fork switch: got %d want %d",
				tc.name, genDuringGuard, genBeforeGuard)
		}

		close(guardRelease)
		select {
		case <-guardDone:
		case <-time.After(2 * time.Second):
			t.Fatalf("NET-27 %s: timed out waiting for commit worker exit", tc.name)
		}
		hGuard.smMu.Lock()
		hGuard.testBeforePersist = nil
		genAfterGuard := hGuard.slotGen[slotNo]
		_, stillHasPre := hGuard.preVotes[slotNo]
		completedAfterGuard := hGuard.isSlotCompletedNoLock(slotNo, corepb.PBFTMessage_SRL, srlData, tc.epoch, time.Now())
		hGuard.smMu.Unlock()
		if got := rawdb.ReadSrSignData(fdb, tc.epoch); got != nil {
			t.Fatalf("NET-27 %s: persisted SrSignData despite active sync/pause guard: %+v", tc.name, got)
		}
		if genAfterGuard != 0 || stillHasPre || completedAfterGuard {
			t.Fatalf("NET-27 %s: sync/pause rejection failed to discard active voting state cleanly: slotGen=%d hasPre=%v completed=%v",
				tc.name, genAfterGuard, stillHasPre, completedAfterGuard)
		}

		// End sync / clear pause before slot expiration and deliver 3rd SR's late COMMIT!
		if tc.pauseOnly {
			ssUnpaused := NewSyncService(bc, nil)
			defer ssUnpaused.Stop()
			hGuard.SetSyncService(ssUnpaused)
		} else {
			ssGuard.mu.Lock()
			ssGuard.doReset()
			ssGuard.mu.Unlock()
		}
		hGuard.HandlePbftMsg(nil, comm2)
		if got := rawdb.ReadSrSignData(fdb, tc.epoch); got != nil {
			t.Fatalf("NET-27 %s: late 3rd SR COMMIT after sync/pause ended revived discarded quorum and persisted SrSignData: %+v",
				tc.name, got)
		}
	}

	// 2) PbftDataSyncHandler.ProcessOnBlock retains cache entry on transient Put error and succeeds on retry.
	ds := NewPbftDataSyncHandler(bc, fdb)
	ds.SetAgreeNodeCount(1)
	blk10 := insertCanonicalStubBlocks(t, bc, 10)
	id10 := blk10.ID()
	p10, _ := buildCommitResultWithData(t, keys[:1], 10, bc.NextMaintenanceTime(), corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id10.Hash[:])
	ds.HandleCommitMsg(nil, p10)

	fdb.failPut.Store(true)
	ds.ProcessOnBlock(blk10)
	if rawdb.ReadBlockSignData(fdb, 10) != nil {
		t.Fatal("unexpected BlockSignData write while Put fault injected")
	}
	ds.mu.Lock()
	_, restored := ds.blockCache[10]
	ds.mu.Unlock()
	if !restored {
		t.Fatal("expected ProcessOnBlock to retain/restore cache entry after WriteBlockSignData failure")
	}

	fdb.failPut.Store(false)
	ds.ProcessOnBlock(blk10)
	if rawdb.ReadBlockSignData(fdb, 10) == nil {
		t.Fatal("expected ProcessOnBlock retry to persist BlockSignData once Put fault cleared")
	}
}

// NET-28: Late 20th..27th SR votes after quorum must not pollute pareMsgCache /
// commitMsgCache, and delayed off-lock replay / self-dispatch after fork switch
// must be ignored.
func TestNET28_PostQuorumLateVotesAndForkSwitchStaleReplay(t *testing.T) {
	// 1) 27-SR quorum + late 20th..27th votes leave caches empty.
	h, bc := makePbftHandlerForTest(t)
	keys := generateSRKeys(t, h, bc, 27)
	blk := insertCanonicalStubBlocks(t, bc, 10)
	id := blk.ID()

	h.OnBlockApplied(blk)
	for i := range 19 {
		h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[i], 10, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id.Hash[:]))
		h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[i], 10, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id.Hash[:]))
	}
	if rawdb.ReadBlockSignData(bc.DB(), 10) == nil {
		t.Fatal("expected quorum at 19 votes")
	}
	// Send remaining 20th..27th SR PREPAREs and COMMITs.
	for i := 19; i < 27; i++ {
		h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[i], 10, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id.Hash[:]))
		h.HandlePbftMsg(nil, makePbftPayloadWithData(t, keys[i], 10, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id.Hash[:]))
	}

	h.smMu.Lock()
	pareCacheLen := h.pareMsgCache.len()
	commitCacheLen := h.commitMsgCache.len()
	h.smMu.Unlock()
	if pareCacheLen != 0 || commitCacheLen != 0 {
		t.Fatalf("late 20th..27th SR votes polluted caches: pareMsgCache=%d commitMsgCache=%d", pareCacheLen, commitCacheLen)
	}

	// 2) Fork-switch interleaving during off-lock replay and producer emit.
	rig := newPbftRig(t, 27, 1)
	blk11 := insertCanonicalStubBlocks(t, rig.bc, 11)
	id11 := blk11.ID()

	// Seed a cached PREPARE before OnBlockApplied.
	rig.h.HandlePbftMsg(nil, makePbftPayloadWithData(t, rig.srKeys[1], 11, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id11.Hash[:]))

	paused := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	rig.h.testBeforeReplayPre = func(no string) {
		once.Do(func() {
			close(paused)
			<-resume
		})
	}

	donePre := make(chan struct{})
	go func() {
		defer close(donePre)
		rig.h.OnBlockApplied(blk11)
	}()

	select {
	case <-paused:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for testBeforeReplayPre")
	}

	// Trigger fork switch (isSwitch=true) while original onPrePrepare is paused off-lock.
	rig.h.OnBlockAppliedWithEpoch(blk11, 0, true)
	close(resume)
	select {
	case <-donePre:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for superseded onPrePrepare goroutine")
	}
	// Stop joins all self-dispatch goroutines deterministically (zero sleep).
	rig.h.Stop()

	if got := len(rig.outboundFiltered(corepb.PBFTMessage_PREPARE)); got != 0 {
		t.Fatalf("superseded onPrePrepare emitted %d PREPARE(s) after fork switch, want 0", got)
	}
	rig.h.smMu.Lock()
	pareAfterSwitch := rig.h.pareMsgCache.len()
	pareVotesAfterSwitch := len(rig.h.pareVoteMap)
	rig.h.smMu.Unlock()
	if pareAfterSwitch != 0 || pareVotesAfterSwitch != 0 {
		t.Fatalf("superseded replay polluted state after fork switch: pareMsgCache=%d pareVoteMap=%d", pareAfterSwitch, pareVotesAfterSwitch)
	}

	// 3) Delayed prepare-to-commit replay after fork switch must emit 0 COMMITs
	// and not pollute commitMsgCache / commitVoteMap.
	// Local SR 0 emits PREPARE #1 on OnBlockApplied, SR 1 provides PREPARE #2,
	// and SR 2 reaches threshold=3 right before pausing at testBeforeReplayPrep.
	rig2 := newPbftRig(t, 27, 1)
	rig2.h.SetAgreeNodeCount(3)
	blk12 := insertCanonicalStubBlocks(t, rig2.bc, 12)
	id12 := blk12.ID()
	rig2.h.OnBlockApplied(blk12)
	// Wait for local SR 0's self-dispatched PREPARE (#1) to be recorded.
	if !waitUntil(2*time.Second, func() bool {
		rig2.h.smMu.Lock()
		defer rig2.h.smMu.Unlock()
		return len(rig2.h.pareVoteMap) >= 1
	}) {
		t.Fatal("timed out waiting for local SR 0 PREPARE")
	}
	// Seed a cached COMMIT from SR 2 before SR 2's PREPARE reaches quorum.
	rig2.h.HandlePbftMsg(nil, makePbftPayloadWithData(t, rig2.srKeys[2], 12, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id12.Hash[:]))
	rig2.h.HandlePbftMsg(nil, makePbftPayloadWithData(t, rig2.srKeys[1], 12, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id12.Hash[:]))

	pausedPrep := make(chan struct{})
	resumePrep := make(chan struct{})
	var oncePrep sync.Once
	rig2.h.testBeforeReplayPrep = func(no string) {
		oncePrep.Do(func() {
			close(pausedPrep)
			<-resumePrep
		})
	}
	prep2Payload := makePbftPayloadWithData(t, rig2.srKeys[2], 12, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, id12.Hash[:])
	donePrep := make(chan struct{})
	go func() {
		defer close(donePrep)
		rig2.h.HandlePbftMsg(nil, prep2Payload)
	}()
	select {
	case <-pausedPrep:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for testBeforeReplayPrep")
	}
	// Fork switch supersedes slot 12 while quorum PREPARE is paused off-lock.
	rig2.h.OnBlockAppliedWithEpoch(blk12, 0, true)
	close(resumePrep)
	select {
	case <-donePrep:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for superseded onPrepare goroutine")
	}
	rig2.h.Stop()

	if got := len(rig2.outboundFiltered(corepb.PBFTMessage_COMMIT)); got != 0 {
		t.Fatalf("superseded onPrepare emitted %d COMMIT(s) after fork switch, want 0", got)
	}
	rig2.h.smMu.Lock()
	commitCacheAfterSwitch := rig2.h.commitMsgCache.len()
	commitVotesAfterSwitch := len(rig2.h.commitVoteMap)
	rig2.h.smMu.Unlock()
	if commitCacheAfterSwitch != 0 || commitVotesAfterSwitch != 0 {
		t.Fatalf("superseded prepare replay polluted commit state: cache=%d votes=%d", commitCacheAfterSwitch, commitVotesAfterSwitch)
	}

	// 4) Already-queued self-dispatch enqueued BEFORE fork supersession while
	// workers are parked, then superseded, released, and drained BEFORE Stop()
	// must drop without emitting or mutating handler state.
	rig3 := newPbftRig(t, 27, 1)
	blk13 := insertCanonicalStubBlocks(t, rig3.bc, 13)
	id13 := blk13.ID()
	no13 := pbftNo(13, corepb.PBFTMessage_BLOCK)
	// Temporarily detach producer while seeding slot 13 via OnBlockApplied so no
	// automatic producer PREPARE worker can spawn and satisfy one of the two
	// explicit self-dispatch hook barriers below, then reattach producer before
	// enqueueing the two explicit test workers.
	rig3.h.SetProducer(nil)
	rig3.h.OnBlockApplied(blk13)
	rig3.h.SetProducer(rig3.p)
	rig3.h.mu.Lock()
	clear(rig3.h.dedup)
	rig3.h.mu.Unlock()
	rig3.h.smMu.Lock()
	staleGen := rig3.h.slotGen[no13]
	rig3.h.smMu.Unlock()
	raw13 := &corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_PREPREPARE,
		DataType: corepb.PBFTMessage_BLOCK,
		ViewN:    13,
		Epoch:    testPbftEpoch,
		Data:     id13.Hash[:],
	}
	prepPayload13, err := rig3.p.BuildPrepareMsgWith(raw13, rig3.srKeys[0])
	if err != nil {
		t.Fatalf("build prepare msg: %v", err)
	}
	commitPayload13, err := rig3.p.BuildCommitMsgWith(raw13, rig3.srKeys[0])
	if err != nil {
		t.Fatalf("build commit msg: %v", err)
	}

	// Park BOTH explicit self-dispatch workers strictly AFTER isSlotActive() and
	// signature recovery (testBeforeSelfDedup), trigger fork supersession, then
	// release and await completion BEFORE Stop() -> verifies NET-28 dedup cannot
	// be poisoned in the post-isSlotActive/pre-smMu window either!
	selfEntered := make(chan struct{}, 2)
	selfRelease := make(chan struct{})
	selfDone := make(chan struct{}, 2)
	beforeDedup := func(no string) {
		if no == no13 {
			selfEntered <- struct{}{}
			<-selfRelease
		}
	}
	afterSelf := func(no string) {
		if no == no13 {
			selfDone <- struct{}{}
		}
	}
	rig3.h.testBeforeSelfDedup.Store(&beforeDedup)
	rig3.h.testAfterSelfDispatch.Store(&afterSelf)
	defer func() {
		rig3.h.testBeforeSelfDedup.Store(nil)
		rig3.h.testAfterSelfDispatch.Store(nil)
		select {
		case <-selfRelease:
		default:
			close(selfRelease)
		}
	}()

	// Enqueue BOTH self-dispatch goroutines BEFORE fork supersession while staleGen is active.
	rig3.h.enqueueSelfForSlot(prepPayload13, no13, staleGen, sha256.Sum256(id13.Hash[:]), true)
	rig3.h.enqueueSelfForSlot(commitPayload13, no13, staleGen, [32]byte{}, false)
	for range 2 {
		select {
		case <-selfEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for self-dispatch workers to pass isSlotActive+sig recovery before supersession")
		}
	}

	// Supersede slot 13 AFTER workers passed isSlotActive() + sig recovery, then
	// release workers and wait for BOTH to finish BEFORE Stop() is called!
	rig3.h.OnBlockAppliedWithEpoch(blk13, 0, true)
	outBefore := len(rig3.outboundFiltered(corepb.PBFTMessage_PREPARE)) + len(rig3.outboundFiltered(corepb.PBFTMessage_COMMIT))
	close(selfRelease)
	for range 2 {
		select {
		case <-selfDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for superseded self-dispatch workers to finish before Stop()")
		}
	}

	// Also exercise direct under-smMu slotGen guard inside onPrepareForSlot / onCommitForSlot.
	var prepMsg13, commitMsg13 corepb.PBFTMessage
	_ = proto.Unmarshal(prepPayload13, &prepMsg13)
	_ = proto.Unmarshal(commitPayload13, &commitMsg13)
	prepRawBytes, _ := proto.Marshal(prepMsg13.GetRawData())
	commitRawBytes, _ := proto.Marshal(commitMsg13.GetRawData())
	sr0Addr := crypto.PubkeyToAddress(&rig3.srKeys[0].PublicKey)
	rig3.h.onPrepareForSlot(prepMsg13.GetRawData(), prepRawBytes, prepMsg13.GetSignature(), sr0Addr, staleGen, sha256.Sum256(id13.Hash[:]), true)
	rig3.h.onCommitForSlot(commitMsg13.GetRawData(), commitRawBytes, commitMsg13.GetSignature(), sr0Addr, staleGen)
	rig3.h.Stop()

	outAfter := len(rig3.outboundFiltered(corepb.PBFTMessage_PREPARE)) + len(rig3.outboundFiltered(corepb.PBFTMessage_COMMIT))
	if outAfter != outBefore {
		t.Fatalf("superseded already-queued self-dispatch emitted %d message(s), want 0", outAfter-outBefore)
	}
	rig3.h.mu.Lock()
	prepDK := pbftDedupKeyWithEpoch(prepMsg13.GetRawData().GetViewN(), prepMsg13.GetRawData().GetEpoch(), prepMsg13.GetRawData().GetDataType(), sr0Addr, prepMsg13.GetRawData().GetMsgType(), prepMsg13.GetRawData().GetData())
	commitDK := pbftDedupKeyWithEpoch(commitMsg13.GetRawData().GetViewN(), commitMsg13.GetRawData().GetEpoch(), commitMsg13.GetRawData().GetDataType(), sr0Addr, commitMsg13.GetRawData().GetMsgType(), commitMsg13.GetRawData().GetData())
	_, prepDedupSet := rig3.h.dedup[prepDK]
	_, commitDedupSet := rig3.h.dedup[commitDK]
	rig3.h.mu.Unlock()
	if prepDedupSet || commitDedupSet {
		t.Fatalf("superseded self-dispatch polluted h.dedup: prep=%v commit=%v", prepDedupSet, commitDedupSet)
	}
	rig3.h.smMu.Lock()
	staleVotes := len(rig3.h.pareVoteMap) + len(rig3.h.commitVoteMap) + rig3.h.pareMsgCache.len() + rig3.h.commitMsgCache.len()
	rig3.h.smMu.Unlock()
	if staleVotes != 0 {
		t.Fatalf("superseded already-queued self-dispatch polluted handler state: votes+cache=%d, want 0", staleVotes)
	}
}

// NET-29: sendPbftCommitMessage rejects stale height-keyed fork proofs and does
// not suppress SRL epoch on initial ReadSrSignData miss; ProcessOnBlock overwrites
// stale fork proof with canonical proof.
func TestNET29_SendPbftCommitMessageForkProofAndSRLMiss(t *testing.T) {
	bc := makeTestChain(t)
	dp := bc.DynProps()
	dp.Set("allow_pbft", 1)
	dp.Set("maintenance_time_interval", 6000)
	dp.Set("next_maintenance_time", 12000)
	bc.SetDynPropsCacheForTest(dp)

	k, _ := ethcrypto.GenerateKey()
	addr := crypto.PubkeyToAddress(&k.PublicKey)
	rawdb.WriteShuffledWitnesses(bc.DB(), []tcommon.Address{addr})

	blk := insertCanonicalStubBlocks(t, bc, 1) // timestamp = 3000 -> epoch = (3000/6000 + 1)*6000 = 6000
	id := blk.ID()

	// Seed a stale fork proof at height 1 with a mismatched block hash.
	staleHash := bytes.Repeat([]byte{0xde}, 32)
	_, staleCommit := buildCommitResultWithData(t, []*ecdsa.PrivateKey{k}, 1, 999999, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, staleHash)
	if err := rawdb.WriteBlockSignData(bc.DB(), 1, staleCommit); err != nil {
		t.Fatal(err)
	}

	h := NewTronHandler(bc, txpool.New(), nil)
	var mu sync.Mutex
	var sent [][]byte
	prevHook := testPeerTrySendHook.Swap(func() *func(*p2p.Peer, byte, []byte) bool {
		fn := func(_ *p2p.Peer, code byte, payload []byte) bool {
			if code == p2p.MsgPbftCommitMsg {
				mu.Lock()
				sent = append(sent, append([]byte(nil), payload...))
				mu.Unlock()
			}
			return true
		}
		return &fn
	}())
	t.Cleanup(func() { testPeerTrySendHook.Store(prevHook) })

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "198.51.100.88:18888", false, h)
	ps := &peerState{peer: peer, connState: peerStateHandshaked}

	// 1) Stale fork proof must NOT be sent, and missing SRL at epoch 6000 must NOT suppress epoch 6000.
	h.sendPbftCommitMessage(peer, ps, blk)
	mu.Lock()
	if len(sent) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 commits sent for stale fork proof + missing SRL, got %d", len(sent))
	}
	mu.Unlock()

	// 2) Now write the SRL proof for epoch 6000; calling sendPbftCommitMessage again MUST send it!
	_, srlCommit := buildCommitResultWithData(t, []*ecdsa.PrivateKey{k}, 6000, 6000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, []byte("srl6000"))
	if err := rawdb.WriteSrSignData(bc.DB(), 6000, srlCommit); err != nil {
		t.Fatal(err)
	}
	h.sendPbftCommitMessage(peer, ps, blk)
	mu.Lock()
	gotCount := len(sent)
	mu.Unlock()
	if gotCount != 1 {
		t.Fatalf("expected SRL proof at epoch 6000 to be sent once available (not suppressed by prior miss), got %d frames", gotCount)
	}

	// 3) PbftDataSyncHandler.ProcessOnBlock overwrites stale fork proof at height 1 with canonical proof.
	ds := NewPbftDataSyncHandler(bc, bc.DB())
	ds.SetAgreeNodeCount(1)
	canonPayload, _ := buildCommitResultWithData(t, []*ecdsa.PrivateKey{k}, 1, 12000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, id.Hash[:])
	ds.HandleCommitMsg(nil, canonPayload)
	ds.ProcessOnBlock(blk)

	stored := rawdb.ReadBlockSignData(bc.DB(), 1)
	if !pbftBlockSignDataMatches(stored, 1, id.Hash) {
		t.Fatal("expected ProcessOnBlock to overwrite stale fork proof with canonical block proof")
	}
}

// NET-26: RelayService DNS lookups never block handshake/IsConfiguredRelayPeer
// and partial DNS failure preserves last-known-good IPs of failing domains.
func TestNET26_RelayAsyncDNSAndPartialFailurePreservesCache(t *testing.T) {
	bc := makeTestChain(t)
	h := NewTronHandler(bc, txpool.New(), nil)

	var mu sync.Mutex
	failDomain2 := false
	blockCh := make(chan struct{})
	blockEnabled := false

	lookupFn := func(ctx context.Context, host string) ([]stdnet.IP, error) {
		mu.Lock()
		shouldBlock := blockEnabled
		shouldFail2 := failDomain2
		mu.Unlock()
		if shouldBlock {
			select {
			case <-blockCh:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		switch host {
		case "relay1.example.test":
			return []stdnet.IP{stdnet.ParseIP("198.51.100.1")}, nil
		case "relay2.example.test":
			if shouldFail2 {
				return nil, errors.New("temporary dns failure")
			}
			return []stdnet.IP{stdnet.ParseIP("198.51.100.2")}, nil
		default:
			return nil, errors.New("unknown host")
		}
	}

	relay := newRelayServiceWithResolver(bc, h, RelayConfig{
		FastForwardNodes: []string{"relay1.example.test:18888", "relay2.example.test:18888"},
	}, lookupFn)
	relay.dnsRefreshInterval = 5 * time.Millisecond
	relay.dnsTimeout = 200 * time.Millisecond
	t.Cleanup(func() { relay.Stop() })

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	p1 := p2p.NewPeer(c1, "198.51.100.1:18888", false, h)
	p2 := p2p.NewPeer(c2, "198.51.100.2:18888", false, h)

	if !relay.IsConfiguredRelayPeer(p1) || !relay.IsConfiguredRelayPeer(p2) {
		t.Fatal("expected initial pre-warmed domains to match both relay peers")
	}

	// 1) Partial DNS failure: domain2 fails, domain1 succeeds -> domain2's LKG IP must survive!
	mu.Lock()
	failDomain2 = true
	mu.Unlock()
	relay.refreshDNSOnce()
	if !relay.IsConfiguredRelayPeer(p1) || !relay.IsConfiguredRelayPeer(p2) {
		t.Fatal("partial DNS failure wiped valid cached IP for relay2.example.test")
	}

	// 2) Slow/hanging DNS must NOT block IsConfiguredRelayPeer on handshake/readLoop.
	mu.Lock()
	blockEnabled = true
	mu.Unlock()
	relay.lastDNSLookupNanos.Store(time.Now().Add(-time.Hour).UnixNano())

	start := time.Now()
	ok := relay.IsConfiguredRelayPeer(p1)
	elapsed := time.Since(start)
	close(blockCh)
	if !ok {
		t.Fatal("expected cached relay1 IP to match during async refresh")
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("IsConfiguredRelayPeer blocked on slow DNS for %v", elapsed)
	}
}

// NET-42: Dynamic relay trusted hosts are revoked on peer disconnect and offline
// witness rotation, while shared-IP active relays preserve trust until all leave.
func TestNET42_DynamicRelayTrustRevokedOnDisconnectAndOfflineRotation(t *testing.T) {
	bc := makeTestChain(t)
	k1, _ := ethcrypto.GenerateKey()
	w1 := crypto.PubkeyToAddress(&k1.PublicKey)
	k2, _ := ethcrypto.GenerateKey()
	w2 := crypto.PubkeyToAddress(&k2.PublicKey)
	bc.SetActiveWitnessesForTest([]tcommon.Address{w1, w2})

	h := NewTronHandler(bc, txpool.New(), nil)
	srv := p2p.NewServer(p2p.ServerConfig{ListenAddr: "127.0.0.1:0"}, h)
	h.SetServer(srv)
	relay := NewRelayService(bc, h, RelayConfig{FastForward: true, MaxFastForwardNum: 2})
	h.SetRelayService(relay)
	t.Cleanup(func() { h.Stop() })

	// 1) Two active relays sharing one IP keep trust until BOTH disconnect.
	c1a, c1b := stdnet.Pipe()
	defer c1a.Close()
	defer c1b.Close()
	p1 := p2p.NewPeer(c1a, "198.51.100.70:11111", true, h)

	c2a, c2b := stdnet.Pipe()
	defer c2a.Close()
	defer c2b.Close()
	p2 := p2p.NewPeer(c2a, "198.51.100.70:22222", true, h)

	ps1 := &peerState{peer: p1, connState: peerStateHandshaked, witnessAddr: w1}
	ps1.isRelayPeer.Store(true)
	ps2 := &peerState{peer: p2, connState: peerStateHandshaked, witnessAddr: w2}
	ps2.isRelayPeer.Store(true)

	h.mu.Lock()
	h.peers[p1.ID()] = ps1
	h.peers[p2.ID()] = ps2
	h.mu.Unlock()

	relay.OnRelayPeerAuthenticated(p1)
	relay.OnRelayPeerAuthenticated(p2)
	if !srv.IsTrustedPeer(p1) || !srv.IsTrustedPeer(p2) {
		t.Fatal("expected shared IP to be dynamically trusted")
	}

	// Disconnect p1: p2 still active on same IP -> host remains trusted.
	h.OnPeerDisconnected(p1)
	if !srv.IsTrustedPeer(p2) {
		t.Fatal("expected shared IP trust to remain while p2 is still connected")
	}

	// Disconnect p2: last active relay on IP gone -> host trust revoked.
	h.OnPeerDisconnected(p2)
	if srv.IsTrustedPeer(p2) {
		t.Fatal("expected dynamic trusted host to be revoked after last relay peer disconnects")
	}

	// 2) Witness rotating out while offline (even if disconnect cleanup hadn't run) is revoked on OnMaintenance.
	c3a, c3b := stdnet.Pipe()
	defer c3a.Close()
	defer c3b.Close()
	p3 := p2p.NewPeer(c3a, "198.51.100.71:33333", true, h)
	ps3 := &peerState{peer: p3, connState: peerStateHandshaked, witnessAddr: w1}
	ps3.isRelayPeer.Store(true)
	h.mu.Lock()
	h.peers[p3.ID()] = ps3
	h.mu.Unlock()
	relay.OnRelayPeerAuthenticated(p3)
	if !srv.IsTrustedPeer(p3) {
		t.Fatal("expected p3 host to be dynamically trusted")
	}

	// Remove p3 from h.peers without calling OnPeerDisconnected to simulate offline state before maintenance.
	h.mu.Lock()
	delete(h.peers, p3.ID())
	h.mu.Unlock()

	// Maintenance rotates out w1 (only w2 remains active).
	relay.OnMaintenance(nil, []tcommon.Address{w2})
	if srv.IsTrustedPeer(p3) {
		t.Fatal("expected OnMaintenance to revoke dynamic trusted host for offline rotated-out witness")
	}

	// 3) Concurrent AddTrustedHost vs OnPeerDisconnected on the same host must
	// never revoke trust for a newly authenticated live relay peer.
	bc.SetActiveWitnessesForTest([]tcommon.Address{w1, w2})
	for round := range 20 {
		ca1, ca2 := stdnet.Pipe()
		cb1, cb2 := stdnet.Pipe()
		oldP := p2p.NewPeer(ca1, "198.51.100.72:40001", true, h)
		newP := p2p.NewPeer(cb1, "198.51.100.72:40002", true, h)
		psOld := &peerState{peer: oldP, connState: peerStateHandshaked, witnessAddr: w1}
		psOld.isRelayPeer.Store(true)
		psNew := &peerState{peer: newP, connState: peerStateHandshaked, witnessAddr: w2}
		psNew.isRelayPeer.Store(true)
		h.mu.Lock()
		h.peers[oldP.ID()] = psOld
		h.mu.Unlock()
		relay.OnRelayPeerAuthenticated(oldP)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			h.OnPeerDisconnected(oldP)
		}()
		go func() {
			defer wg.Done()
			h.mu.Lock()
			h.peers[newP.ID()] = psNew
			h.mu.Unlock()
			relay.OnRelayPeerAuthenticated(newP)
		}()
		wg.Wait()

		if !srv.IsTrustedPeer(newP) {
			ca1.Close()
			ca2.Close()
			cb1.Close()
			cb2.Close()
			t.Fatalf("round %d: concurrent disconnect revoked dynamic trust of newly authenticated relay peer", round)
		}
		h.OnPeerDisconnected(newP)
		ca1.Close()
		ca2.Close()
		cb1.Close()
		cb2.Close()
	}

	// 4) Deterministic maintenance-snapshot vs authentication-sequence window test:
	// force OnRelayPeerAuthenticated(freshP) strictly AFTER OnMaintenance releases
	// r.handler.mu.RUnlock() (missing freshP in connectedRelayPeers) and BEFORE
	// OnMaintenance acquires r.mu.Lock() for reconciliation. Without nextAuthSeq >
	// snapAuthSeq, reconciliation would falsely revoke freshP's dynamic host trust!
	{
		ca1, ca2 := stdnet.Pipe()
		cb1, cb2 := stdnet.Pipe()
		defer ca1.Close()
		defer ca2.Close()
		defer cb1.Close()
		defer cb2.Close()
		offlineP := p2p.NewPeer(ca1, "198.51.100.73:41001", true, h)
		freshP := p2p.NewPeer(cb1, "198.51.100.73:41002", true, h)
		psOff := &peerState{peer: offlineP, connState: peerStateHandshaked, witnessAddr: w1}
		psOff.isRelayPeer.Store(true)
		psFresh := &peerState{peer: freshP, connState: peerStateHandshaked, witnessAddr: w2}
		psFresh.isRelayPeer.Store(true)
		// Seed offlineP in trustedByHost then remove from h.peers so OnMaintenance's
		// snapshot sees 0 connected relay peers on 198.51.100.73.
		h.mu.Lock()
		h.peers[offlineP.ID()] = psOff
		h.mu.Unlock()
		relay.OnRelayPeerAuthenticated(offlineP)
		h.mu.Lock()
		delete(h.peers, offlineP.ID())
		h.mu.Unlock()

		var hooked atomic.Bool
		maintHook := func() {
			hooked.Store(true)
			h.mu.Lock()
			h.peers[freshP.ID()] = psFresh
			h.mu.Unlock()
			relay.OnRelayPeerAuthenticated(freshP)
		}
		relay.testAfterMaintenanceSnapshot.Store(&maintHook)
		defer relay.testAfterMaintenanceSnapshot.Store(nil)

		relay.OnMaintenance(nil, []tcommon.Address{w1, w2})
		relay.testAfterMaintenanceSnapshot.Store(nil)

		if !hooked.Load() {
			t.Fatal("OnMaintenance snapshot hook did not fire")
		}
		if !srv.IsTrustedPeer(freshP) {
			t.Fatal("OnMaintenance reconciliation revoked dynamic trust for freshP authenticated after handler.mu snapshot")
		}
		h.OnPeerDisconnected(freshP)
	}
}
