package producer

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa44"
	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func testAddr(b byte) tcommon.Address {
	var addr tcommon.Address
	addr[0] = 0x41
	addr[20] = b
	return addr
}

func setupTestChain(t *testing.T, witnessAddr tcommon.Address) (*core.BlockChain, *txpool.TxPool, *dpos.DPoS) {
	t.Helper()
	return setupTestChainWithDynamicProperties(t, witnessAddr, map[string]int64{
		"next_maintenance_time": 21600000,
	})
}

func setupTestChainWithDynamicProperties(t *testing.T, witnessAddr tcommon.Address, dynamicProperties map[string]int64) (*core.BlockChain, *txpool.TxPool, *dpos.DPoS) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 100_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1000, URL: "http://test"},
		},
		DynamicProperties: dynamicProperties,
	}

	_, _, err := core.SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := core.NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	pool := txpool.New()
	engine := dpos.New(bc)

	return bc, pool, engine
}

func TestProducer_New(t *testing.T) {
	key, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, pool, engine := setupTestChain(t, witnessAddr)

	p := New(bc, pool, engine, key)
	if p == nil {
		t.Fatal("producer should not be nil")
	}
}

func TestProducer_ProduceBlock(t *testing.T) {
	key, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, pool, engine := setupTestChain(t, witnessAddr)
	_ = engine

	p := New(bc, pool, engine, key)

	timestamp := int64(params.BlockProducedInterval)

	err := p.produceBlock(witnessAddr, timestamp)
	if err != nil {
		t.Fatal(err)
	}

	if bc.CurrentBlock().Number() != 1 {
		t.Fatalf("expected block 1, got %d", bc.CurrentBlock().Number())
	}
	if bc.CurrentBlock().Timestamp() != timestamp {
		t.Fatalf("expected timestamp %d, got %d", timestamp, bc.CurrentBlock().Timestamp())
	}

	sig := bc.CurrentBlock().WitnessSignature()
	if len(sig) != 65 {
		t.Fatalf("expected 65-byte signature, got %d", len(sig))
	}
}

func TestProducer_StartStop(t *testing.T) {
	key, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, pool, engine := setupTestChain(t, witnessAddr)

	p := New(bc, pool, engine, key)
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)

	p.Stop()
}

func TestProductionSlotForTimestampAfterMaintenanceSkip(t *testing.T) {
	key, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, pool, engine := setupTestChainWithDynamicProperties(t, witnessAddr, map[string]int64{
		"maintenance_time_interval": 6000,
		"next_maintenance_time":     6000,
	})
	p := New(bc, pool, engine, key)

	if err := p.produceBlock(witnessAddr, int64(params.BlockProducedInterval)); err != nil {
		t.Fatal(err)
	}
	if err := p.produceBlock(witnessAddr, 2*int64(params.BlockProducedInterval)); err != nil {
		t.Fatal(err)
	}
	if got := bc.DynProps().StateFlag(); got != 1 {
		t.Fatalf("state_flag after maintenance block: got %d, want 1", got)
	}

	for _, ts := range []int64{9000, 12000} {
		if got := productionSlotForTimestamp(bc, ts); got != 0 {
			t.Fatalf("timestamp %d should still be inside maintenance skip, got slot %d", ts, got)
		}
	}
	if got := productionSlotForTimestamp(bc, 15000); got != 1 {
		t.Fatalf("first post-maintenance production slot: got %d, want 1", got)
	}
}

// seedFilledSlots writes a 128-byte BLOCK_FILLED_SLOTS ring with `filled`
// ones at the front (rest zeros) so CalculateFilledSlotsCount returns
// 100*filled/128. Used to drive the LOW_PARTICIPATION gate.
func seedFilledSlots(t *testing.T, bc *core.BlockChain, filled int) {
	t.Helper()
	if filled < 0 || filled > 128 {
		t.Fatalf("filled out of range: %d", filled)
	}
	ring := make([]byte, 128)
	for i := 0; i < filled; i++ {
		ring[i] = 1
	}
	// block_filled_slots is a rooted DP key (Phase 3b), no longer in flat dp-.
	// Stage it into the head cache the way applyBlock would: take the current
	// head snapshot, override the ring, store it back.
	dp := bc.DynProps()
	dp.SetBlockFilledSlots(ring)
	bc.SetDynPropsCacheForTest(dp)
}

// TestProduceBlock_LowParticipation_Skips: with rate ~10% (13 ones / 128 →
// 10), gate must skip the slot. Mirrors java-tron StateManager LOW_PARTICIPATION.
func TestProduceBlock_LowParticipation_Skips(t *testing.T) {
	key, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, _, _ := setupTestChain(t, witnessAddr)

	seedFilledSlots(t, bc, 13) // 100*13/128 = 10

	skip, rate := shouldSkipLowParticipation(bc)
	if !skip {
		t.Fatalf("expected skip at rate=%d (threshold=%d)", rate, params.MinParticipationRate)
	}
	if rate != 10 {
		t.Fatalf("expected rate=10, got %d", rate)
	}
}

// TestProduceBlock_NormalParticipation_Produces: with rate 50% (64 ones /
// 128 → 50), gate must NOT skip.
func TestProduceBlock_NormalParticipation_Produces(t *testing.T) {
	key, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, _, _ := setupTestChain(t, witnessAddr)

	seedFilledSlots(t, bc, 64) // 100*64/128 = 50

	skip, rate := shouldSkipLowParticipation(bc)
	if skip {
		t.Fatalf("expected produce at rate=%d (threshold=%d)", rate, params.MinParticipationRate)
	}
	if rate != 50 {
		t.Fatalf("expected rate=50, got %d", rate)
	}
}

// TestProduceBlock_AtThreshold_Produces: java-tron uses strict <, so rate
// equal to the threshold must PRODUCE. With 20 ones / 128 → 15 (exactly the
// default MinParticipationRate). java-tron StateManager.java:56.
func TestProduceBlock_AtThreshold_Produces(t *testing.T) {
	key, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, _, _ := setupTestChain(t, witnessAddr)

	seedFilledSlots(t, bc, 20) // 100*20/128 = 15 exactly

	skip, rate := shouldSkipLowParticipation(bc)
	if skip {
		t.Fatalf("expected produce at threshold rate=%d (threshold=%d, strict <)",
			rate, params.MinParticipationRate)
	}
	if rate != int64(params.MinParticipationRate) {
		t.Fatalf("expected rate=%d, got %d", params.MinParticipationRate, rate)
	}
}

// TestProduceBlock_JustBelowThreshold_Skips: 19 ones → 100*19/128 = 14, just
// below MinParticipationRate=15.
func TestProduceBlock_JustBelowThreshold_Skips(t *testing.T) {
	key, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, _, _ := setupTestChain(t, witnessAddr)

	seedFilledSlots(t, bc, 19) // 100*19/128 = 14

	skip, rate := shouldSkipLowParticipation(bc)
	if !skip {
		t.Fatalf("expected skip at rate=%d (threshold=%d)", rate, params.MinParticipationRate)
	}
	if rate != 14 {
		t.Fatalf("expected rate=14, got %d", rate)
	}
}

func TestProducerSlotWarningsAreDeduplicatedAndStructured(t *testing.T) {
	previous := gtronlog.Root()
	defer gtronlog.SetDefault(previous)
	capture := &producerLogCapture{}
	gtronlog.SetDefault(gtronlog.NewLogger(&producerCaptureHandler{capture: capture}))

	p := &Producer{}
	base := time.Now()
	p.reportLowParticipation(10, 14, base)
	p.reportLowParticipation(10, 14, base.Add(time.Second))
	p.reportLowParticipation(11, 13, base.Add(time.Minute))
	p.reportLowParticipation(12, 12, base.Add(producerWarningSummaryInterval))
	p.reportLowParticipationRecovery(13, 20, base.Add(producerWarningSummaryInterval+time.Minute))
	p.reportProduceFailure(20, 60_000, time.Second, errors.New("first"), base)
	p.reportProduceFailure(20, 60_000, 2*time.Second, errors.New("repeat"), base.Add(time.Second))
	p.reportProduceFailure(21, 63_000, 3*time.Second, errors.New("next"), base.Add(time.Minute))
	p.reportProduceFailure(22, 66_000, 4*time.Second, errors.New("summary"), base.Add(producerWarningSummaryInterval))
	p.reportProduceRecovery(22, base.Add(producerWarningSummaryInterval+time.Minute))

	records := capture.snapshot()
	warnings, infos := 0, 0
	for _, record := range records {
		switch record.level {
		case gtronlog.LevelWarn:
			warnings++
		case gtronlog.LevelInfo:
			infos++
		}
	}
	if warnings != 4 || infos != 2 {
		t.Fatalf("record levels = warn %d info %d, want 4/2: %+v", warnings, infos, records)
	}
	paused := requireProducerLogRecord(t, records, "Block production paused by low participation")
	if paused.attrs["slot"] != int64(10) || paused.attrs["ratePct"] != int64(14) || paused.attrs["thresholdPct"] != int64(15) {
		t.Errorf("low-participation entry attrs = %+v", paused.attrs)
	}
	continued := requireProducerLogRecord(t, records, "Low participation continues")
	if continued.attrs["skippedSlotsSinceLastReport"] != uint64(2) || continued.attrs["retryAttemptsSuppressed"] != uint64(1) {
		t.Errorf("low-participation summary attrs = %+v", continued.attrs)
	}
	failing := requireProducerLogRecord(t, records, "Block production failing")
	if failing.attrs["slot"] != int64(20) || failing.attrs["slotTimestampMs"] != int64(60_000) {
		t.Errorf("production failure attrs = %+v", failing.attrs)
	}
	failureSummary := requireProducerLogRecord(t, records, "Block production failures continue")
	if failureSummary.attrs["failedSlotsSinceLastReport"] != uint64(2) || failureSummary.attrs["retryAttemptsSuppressed"] != uint64(1) {
		t.Errorf("production failure summary attrs = %+v", failureSummary.attrs)
	}
	requireProducerLogRecord(t, records, "Block production resumed after low participation")
	requireProducerLogRecord(t, records, "Block production recovered")
}

type producerLogRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

type producerLogCapture struct {
	mu      sync.Mutex
	records []producerLogRecord
}

func (c *producerLogCapture) snapshot() []producerLogRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]producerLogRecord(nil), c.records...)
}

type producerCaptureHandler struct {
	capture *producerLogCapture
	attrs   []slog.Attr
}

func (h *producerCaptureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *producerCaptureHandler) Handle(_ context.Context, record slog.Record) error {
	attrs := make(map[string]any, len(h.attrs)+record.NumAttrs())
	add := func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value.Resolve().Any()
		return true
	}
	for _, attr := range h.attrs {
		add(attr)
	}
	record.Attrs(add)
	h.capture.mu.Lock()
	h.capture.records = append(h.capture.records, producerLogRecord{level: record.Level, msg: record.Message, attrs: attrs})
	h.capture.mu.Unlock()
	return nil
}

func (h *producerCaptureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	clone := &producerCaptureHandler{capture: h.capture, attrs: append([]slog.Attr(nil), h.attrs...)}
	clone.attrs = append(clone.attrs, attrs...)
	return clone
}

func (h *producerCaptureHandler) WithGroup(string) slog.Handler { return h }

func requireProducerLogRecord(t *testing.T, records []producerLogRecord, msg string) producerLogRecord {
	t.Helper()
	for _, record := range records {
		if record.msg == msg {
			return record
		}
	}
	t.Fatalf("missing producer log event %q: %+v", msg, records)
	return producerLogRecord{}
}

// P1-4: Producer supports delegated witness_permission signing (witnessAddr != signerAddr)
// and enforces CLOCK_ERROR, needSyncCheck, and DUP_WITNESS self-pause gates.
func TestProducer_DelegatedWitnessAndSafetyGates(t *testing.T) {
	srKey, _ := crypto.GenerateKey()
	srAddr := crypto.PubkeyToAddress(&srKey.PublicKey)
	delegKey, _ := crypto.GenerateKey()
	delegAddr := crypto.PubkeyToAddress(&delegKey.PublicKey)

	bc, pool, engine := setupTestChainWithDynamicProperties(t, srAddr, map[string]int64{
		"next_maintenance_time": 9_000_000_000,
		"allow_multi_sign":      1,
	})
	bc.SetEngine(engine)

	// 0) Before delegating witness permission, a mismatched delegated key MUST
	// be rejected under AllowMultiSign.
	pDeleg := New(bc, pool, engine, delegKey)
	pDeleg.SetWitnessAddress(srAddr)
	if err := pDeleg.produceBlock(srAddr, int64(params.BlockProducedInterval)); err == nil {
		t.Fatal("expected delegated key without witness_permission to fail BuildBlockWithOptions")
	}

	// Normal producer with safety gates:
	p := New(bc, pool, engine, srKey)
	nowMs := int64(params.BlockProducedInterval)
	p.nowMsFn = func() int64 { return nowMs }

	// 1) needSyncCheck blocks production while head is behind now (SlotTime(1)=3000 < now=9000).
	nowMs = 9000
	p.SetNeedSyncCheck(true)
	p.tryProduceBlock()
	if bc.CurrentBlock().Number() != 0 {
		t.Fatalf("needSyncCheck must block production while behind wall clock; head=%d", bc.CurrentBlock().Number())
	}
	// Catch up: now=3000 -> SlotTime(1)=3000 >= now -> clears needSyncCheck and produces block 1!
	// Include an AccountPermissionUpdateContract delegating srAddr's witness
	// permission to delegAddr so block 2 can be produced by pDeleg!
	permAny, err := anypb.New(&contractpb.AccountPermissionUpdateContract{
		OwnerAddress: srAddr[:],
		Owner: &corepb.Permission{
			Type:           corepb.Permission_Owner,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: srAddr[:], Weight: 1}},
		},
		Witness: &corepb.Permission{
			Type:           corepb.Permission_Witness,
			Id:             1,
			PermissionName: "witness",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: delegAddr[:], Weight: 1}},
		},
		Actives: []*corepb.Permission{{
			Type:           corepb.Permission_Active,
			Id:             2,
			PermissionName: "active",
			Threshold:      1,
			Operations:     make([]byte, 32),
			Keys:           []*corepb.Key{{Address: srAddr[:], Weight: 1}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	gen := bc.CurrentBlock()
	genNum := gen.Number()
	genHash := gen.Hash()
	permTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{byte(genNum >> 8), byte(genNum)},
			RefBlockHash:  genHash[8:16],
			Expiration:    120_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_AccountPermissionUpdateContract,
				Parameter: permAny,
			}},
		},
	})
	permHash := permTx.Hash()
	permSig, _ := crypto.Sign(permHash[:], srKey)
	permTx.Proto().Signature = [][]byte{permSig}
	pool.Add(types.NewTransactionFromPB(permTx.Proto()))

	nowMs = 3000
	p.tryProduceBlock()
	if bc.CurrentBlock().Number() != 1 {
		t.Fatalf("expected block 1 once synced, got head=%d", bc.CurrentBlock().Number())
	}

	// 2) CLOCK_ERROR: now < head.Timestamp() (2000 < 3000) -> skips production.
	pDeleg.nowMsFn = func() int64 { return nowMs }
	nowMs = 2000
	pDeleg.tryProduceBlock()
	if bc.CurrentBlock().Number() != 1 {
		t.Fatalf("CLOCK_ERROR must skip production; head=%d", bc.CurrentBlock().Number())
	}

	// 3) DUP_WITNESS: observing a competing recent block with our witnessAddr
	// pauses production for one full SR cycle (27 * 3000ms = 81_000ms).
	nowMs = 6000
	competingRes, err := core.BuildBlock(bc, pool, srAddr, 6000)
	if err != nil {
		t.Fatalf("build competing block: %v", err)
	}
	pDeleg.ObserveBlock(competingRes.Block)
	if !pDeleg.isDupWitness(nowMs) {
		t.Fatal("expected DUP_WITNESS to activate after observing competing block")
	}
	pDeleg.tryProduceBlock()
	if bc.CurrentBlock().Number() != 1 {
		t.Fatalf("DUP_WITNESS must pause production; head=%d", bc.CurrentBlock().Number())
	}

	// 4) After 1 SR cycle (81_000ms), DUP_WITNESS expires and pDeleg (using
	// delegKey != srKey!) produces, signs, and inserts block 2 under full DPoS verification!
	nowMs = 6000 + int64(params.BlockProducedInterval)*int64(params.MaxActiveWitnessNum) + 3000
	if pDeleg.isDupWitness(nowMs) {
		t.Fatal("expected DUP_WITNESS to expire after 1 full SR cycle")
	}
	pDeleg.tryProduceBlock()
	if bc.CurrentBlock().Number() != 2 {
		t.Fatalf("expected delegated producer to produce block 2 after DUP_WITNESS expiry; head=%d", bc.CurrentBlock().Number())
	}
	if bc.CurrentBlock().WitnessAddress() != srAddr {
		t.Fatalf("block 2 witness_address = %s, want SR %s", bc.CurrentBlock().WitnessAddress(), srAddr)
	}
}

func TestProducer_MultiSRRotation(t *testing.T) {
	sr1Key, _ := crypto.GenerateKey()
	sr1Addr := crypto.PubkeyToAddress(&sr1Key.PublicKey)
	sr2Key, _ := crypto.GenerateKey()
	sr2Addr := crypto.PubkeyToAddress(&sr2Key.PublicKey)

	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sr1Addr, Balance: 100_000_000},
			{Address: sr2Addr, Balance: 100_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: sr1Addr, VoteCount: 2000, URL: "http://sr1"},
			{Address: sr2Addr, VoteCount: 1000, URL: "http://sr2"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 9_000_000_000,
		},
	}
	if _, _, err := core.SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := core.NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	pool := txpool.New()
	engine := dpos.New(bc)
	bc.SetEngine(engine)

	// One Producer manages BOTH SR1 and SR2.
	p := New(bc, pool, engine, sr1Key)
	p.AddMiner(tcommon.Address{}, sr2Key)
	bc.AddBlockHook(p.ObserveBlock)

	var nowMs int64
	p.nowMsFn = func() int64 { return nowMs }

	producedBy := make(map[tcommon.Address]int)
	for slot := int64(1); slot <= 4; slot++ {
		nowMs = slot * int64(params.BlockProducedInterval)
		p.tryProduceBlock()
		if bc.CurrentBlock().Number() != uint64(slot) {
			t.Fatalf("slot %d: expected head %d, got %d", slot, slot, bc.CurrentBlock().Number())
		}
		producedBy[bc.CurrentBlock().WitnessAddress()]++
	}
	if producedBy[sr1Addr] == 0 || producedBy[sr2Addr] == 0 {
		t.Fatalf("expected multi-SR producer to produce blocks for both SRs; counts=%v", producedBy)
	}

	// Competing recent block for secondary miner sr2Addr must also trigger DUP_WITNESS.
	nowMs = 5 * int64(params.BlockProducedInterval)
	competingRes, err := core.BuildBlock(bc, pool, sr2Addr, nowMs)
	if err != nil {
		t.Fatalf("build competing sr2 block: %v", err)
	}
	p.ObserveBlock(competingRes.Block)
	if !p.isDupWitness(nowMs) {
		t.Fatal("expected ObserveBlock to trigger DUP_WITNESS for secondary SR miner")
	}
}

func TestProducer_BackupManagerWireFormatAndStateMachine(t *testing.T) {
	// 1) Wire format parity: [0x05] || proto(BackupMessage{Flag, Priority}).
	pkt, err := EncodeKeepAlive(true, 10)
	if err != nil {
		t.Fatalf("EncodeKeepAlive: %v", err)
	}
	if len(pkt) <= 1 || pkt[0] != BackupKeepAliveMsgType {
		t.Fatalf("unexpected wire header: %x", pkt)
	}
	flag, prio, err := DecodeKeepAlive(pkt)
	if err != nil || !flag || prio != 10 {
		t.Fatalf("DecodeKeepAlive got flag=%v prio=%d err=%v, want true/10/nil", flag, prio, err)
	}
	if _, _, err := DecodeKeepAlive([]byte{BackupKeepAliveMsgType}); err == nil {
		t.Fatal("expected len<=1 packet to be rejected (java-tron PacketDecoder parity)")
	}
	if _, _, err := DecodeKeepAlive([]byte{0x04, 0x08, 0x01}); err == nil {
		t.Fatal("expected wrong message type byte to be rejected")
	}
	if _, _, err := DecodeKeepAlive(make([]byte, backupMaxPacketSize)); err == nil {
		t.Fatal("expected len>=2048 packet to be rejected")
	}

	// 2) Unconfigured BackupManager stays MASTER.
	unconf, err := NewBackupManager(BackupConfig{Priority: 8})
	if err != nil {
		t.Fatal(err)
	}
	if unconf.IsConfigured() || !unconf.IsMaster() {
		t.Fatalf("unconfigured BackupManager must stay MASTER; configured=%v status=%s", unconf.IsConfigured(), unconf.Status())
	}

	// 3) Deterministic state machine with controllable clock.
	var nowMs int64 = 10_000
	bm, err := NewBackupManager(BackupConfig{
		Port:              10001,
		Priority:          8,
		KeepAliveInterval: 1000 * time.Millisecond, // timeout = 6000ms
		Members:           []string{"10.0.0.2"},
		LocalIP:           "10.0.0.1",
		NowFunc:           func() int64 { return nowMs },
	})
	if err != nil {
		t.Fatal(err)
	}
	if bm.Status() != BackupStatusInit {
		t.Fatalf("initial configured status = %s, want INIT", bm.Status())
	}
	// Unknown sender is ignored.
	if bm.HandleKeepAlive("10.0.0.99", 10001, true, 100) {
		t.Fatal("non-member keep-alive must be ignored")
	}
	if bm.Status() != BackupStatusInit {
		t.Fatalf("status after non-member = %s, want INIT", bm.Status())
	}
	// A lower priority INIT peer does not demote us.
	if !bm.HandleKeepAlive("10.0.0.2", 10001, false, 7) {
		t.Fatal("known member keep-alive should be accepted")
	}
	if bm.Status() != BackupStatusInit {
		t.Fatalf("status after lower-priority INIT = %s, want INIT", bm.Status())
	}
	// Timeout in INIT promotes to MASTER.
	nowMs += 6_001
	bm.Tick()
	if bm.Status() != BackupStatusMaster {
		t.Fatalf("status after INIT timeout = %s, want MASTER", bm.Status())
	}
	// Split-brain tie-breaker: MASTER vs MASTER with equal priority:
	// localIP ("10.0.0.1") < peerIP ("10.0.0.2") -> demote to SLAVER.
	bm.HandleKeepAlive("10.0.0.2", 10001, true, 8)
	if bm.Status() != BackupStatusSlave {
		t.Fatalf("expected equal-priority IP tie-breaker to demote 10.0.0.1 < 10.0.0.2 to SLAVER, got %s", bm.Status())
	}
	// Master silence timeout #1: SLAVER -> INIT; timeout #2: INIT -> MASTER.
	nowMs += 6_001
	bm.Tick()
	if bm.Status() != BackupStatusInit {
		t.Fatalf("status after SLAVER timeout = %s, want INIT", bm.Status())
	}
	nowMs += 6_001
	bm.Tick()
	if bm.Status() != BackupStatusMaster {
		t.Fatalf("status after re-election INIT timeout = %s, want MASTER", bm.Status())
	}
	// Opposite IP tie-breaker: localIP ("10.0.0.5") > peerIP ("10.0.0.2") stays MASTER.
	bmHighIP, err := NewBackupManager(BackupConfig{
		Port:              10001,
		Priority:          8,
		KeepAliveInterval: 1000 * time.Millisecond,
		Members:           []string{"10.0.0.2"},
		LocalIP:           "10.0.0.5",
		NowFunc:           func() int64 { return nowMs },
	})
	if err != nil {
		t.Fatal(err)
	}
	nowMs += 6_001
	bmHighIP.Tick()
	if bmHighIP.Status() != BackupStatusMaster {
		t.Fatalf("expected bmHighIP MASTER, got %s", bmHighIP.Status())
	}
	bmHighIP.HandleKeepAlive("10.0.0.2", 10001, true, 8)
	if bmHighIP.Status() != BackupStatusMaster {
		t.Fatalf("expected higher localIP (10.0.0.5 > 10.0.0.2) to remain MASTER, got %s", bmHighIP.Status())
	}
	// Higher peer priority ALWAYS demotes MASTER -> SLAVER.
	bmHighIP.HandleKeepAlive("10.0.0.2", 10001, true, 9)
	if bmHighIP.Status() != BackupStatusSlave {
		t.Fatalf("expected higher peer priority to demote MASTER -> SLAVER, got %s", bmHighIP.Status())
	}
}

func TestProducer_BackupManagerUDPAndProductionGate(t *testing.T) {
	srKey, _ := crypto.GenerateKey()
	srAddr := crypto.PubkeyToAddress(&srKey.PublicKey)
	bc, pool, engine := setupTestChain(t, srAddr)
	defer bc.Close()
	bc.SetEngine(engine)

	// Start two real BackupManagers over loopback UDP (Node A prio 10, Node B prio 5).
	bmA, err := NewBackupManager(BackupConfig{
		ListenAddr:        "127.0.0.1:0",
		Priority:          10,
		KeepAliveInterval: 40 * time.Millisecond, // timeout = 240ms
		InitialDelay:      10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bmA.Bind(); err != nil {
		t.Fatal(err)
	}
	bmB, err := NewBackupManager(BackupConfig{
		ListenAddr:        "127.0.0.1:0",
		Priority:          5,
		KeepAliveInterval: 40 * time.Millisecond,
		InitialDelay:      10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bmB.Bind(); err != nil {
		_ = bmA.Stop()
		t.Fatal(err)
	}
	if err := bmA.AddMember(bmB.LocalAddr().String()); err != nil {
		t.Fatal(err)
	}
	if err := bmB.AddMember(bmA.LocalAddr().String()); err != nil {
		t.Fatal(err)
	}
	if err := bmA.Start(); err != nil {
		t.Fatal(err)
	}
	defer bmA.Stop()
	if err := bmB.Start(); err != nil {
		t.Fatal(err)
	}
	defer bmB.Stop()

	waitUntil := func(cond func() bool, desc string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s (A=%s, B=%s)", desc, bmA.Status(), bmB.Status())
	}

	// Node A (prio 10) elects MASTER while Node B (prio 5) settles into SLAVER.
	waitUntil(func() bool {
		return bmA.Status() == BackupStatusMaster && bmB.Status() == BackupStatusSlave
	}, "A=MASTER and B=SLAVER")

	// Wire Node B's BackupManager onto a Producer: while SLAVER, production MUST be skipped.
	pB := New(bc, pool, engine, srKey)
	pB.SetBackupManager(bmB)
	nowMs := int64(params.BlockProducedInterval)
	pB.nowMsFn = func() int64 { return nowMs }
	pB.tryProduceBlock()
	if bc.CurrentBlock().Number() != 0 {
		t.Fatalf("SLAVER backup node must not produce blocks; head=%d", bc.CurrentBlock().Number())
	}

	// Stop Node A (simulate Master outage) -> Node B fails over SLAVER -> INIT -> MASTER.
	if err := bmA.Stop(); err != nil {
		t.Fatal(err)
	}
	waitUntil(func() bool {
		return bmB.Status() == BackupStatusMaster
	}, "B failover to MASTER")

	// Now Node B is MASTER and produces block 1 cleanly!
	pB.tryProduceBlock()
	if bc.CurrentBlock().Number() != 1 {
		t.Fatalf("expected promoted MASTER node B to produce block 1; head=%d", bc.CurrentBlock().Number())
	}
}

func TestProducerUnstableHeadAndSyncRecheck(t *testing.T) {
	key, _ := crypto.GenerateKey()
	bc, pool, engine := setupTestChain(t, crypto.PubkeyToAddress(&key.PublicKey))
	defer bc.Close()
	p := New(bc, pool, engine, key)
	p.nowMsFn = func() int64 { return 3000 }
	p.SetNeedSyncCheck(true)
	var reads uint64
	p.tryProduceBlockWithSeq(func() uint64 { reads++; return 2 * reads })
	if reads != 8*2 || !p.needSyncCheck.Load() || bc.CurrentBlock().Number() != 0 {
		t.Fatal("torn snapshot cleared the sync check or produced a block")
	}
	calls := 0
	p.SetSyncingFunc(func() bool { calls++; return calls > 1 })
	p.tryProduceBlock()
	if calls < 2 || bc.CurrentBlock().Number() != 0 || p.lastProducedSlot != 0 {
		t.Fatal("sync started while waiting for the chain lock")
	}
	p.SetSyncingFunc(nil)
	p.tryProduceBlock()
	if bc.CurrentBlock().Number() != 1 {
		t.Fatal("failed pre-check consumed the slot")
	}
}

func TestProducerSigningConsumesSlotOnInsertFailure(t *testing.T) {
	key, _ := crypto.GenerateKey()
	bc, pool, engine := setupTestChain(t, crypto.PubkeyToAddress(&key.PublicKey))
	defer bc.Close()
	bc.SetEngine(engine)
	p := New(bc, pool, engine, key)
	now := int64(2950)
	p.nowMsFn = func() int64 { return now }
	broadcasts := 0
	p.BlockCallback = func(b *types.Block) {
		broadcasts++
		// Force a post-signature local insertion failure.
		b.SetWitnessSignature(nil)
	}
	p.tryProduceBlock()
	now = 3000
	p.tryProduceBlock()
	if broadcasts != 1 || p.lastProducedSlot != 1 || bc.CurrentBlock().Number() != 0 {
		t.Fatalf("broadcasts=%d slot=%d head=%d", broadcasts, p.lastProducedSlot, bc.CurrentBlock().Number())
	}
}

func TestProducerPackingDeadlineEmitsEmptyBlock(t *testing.T) {
	key, _ := crypto.GenerateKey()
	addr := crypto.PubkeyToAddress(&key.PublicKey)
	bc, pool, engine := setupTestChain(t, addr)
	defer bc.Close()
	bc.SetEngine(engine)
	p := New(bc, pool, engine, key)
	p.nowMsFn = func() int64 { return 3751 }
	// An invalid pending transaction would be evicted if the loop ran.
	tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract}}, Expiration: 60000,
	}})
	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}
	if err := p.produceBlockWithDeadline(addr, 3000, 3750); err != nil {
		t.Fatal(err)
	}
	head := bc.CurrentBlock()
	if head.Number() != 1 || len(head.Transactions()) != 0 || len(head.WitnessSignature()) != 65 || pool.Get(tx.Hash()) == nil {
		t.Fatal("packing cutoff must leave the pool untouched and sign an empty block")
	}
}

func TestProducerPQOnlyWitness(t *testing.T) {
	pk, sk := mldsa44.NewKeyFromSeed(new([mldsa44.SeedSize]byte))
	pub, err := pk.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	addr, err := pq.Address(corepb.PQScheme_ML_DSA_44, pub)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	signer := core.PQSigner{Scheme: corepb.PQScheme_ML_DSA_44, PublicKey: pub, Sign: func(digest []byte) ([]byte, error) {
		calls++
		sig := make([]byte, mldsa44.SignatureSize)
		return sig, mldsa44.SignTo(sk, digest, nil, false, sig)
	}}
	for _, enabled := range []int64{0, 1} {
		bc, pool, engine := setupTestChainWithDynamicProperties(t, addr, map[string]int64{"allow_ml_dsa_44": enabled, "next_maintenance_time": 21600000})
		defer bc.Close()
		bc.SetEngine(engine)
		p, err := NewWithPQ(bc, pool, engine, tcommon.Address{}, signer)
		if err != nil {
			t.Fatal(err)
		}
		p.nowMsFn = func() int64 { return 3000 }
		p.Miners()[0].PQ.PublicKey[0] ^= 1
		err = p.produceBlock(addr, 3000)
		if enabled == 0 {
			if !errors.Is(err, core.ErrPQSignatureNotAllowed) || calls != 0 {
				t.Fatalf("disabled scheme: %v calls=%d", err, calls)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		head := bc.CurrentBlock()
		if head.Number() != 1 || calls != 1 || len(head.WitnessSignature()) != 0 || head.Proto().BlockHeader.PqAuthSig == nil {
			t.Fatal("missing PQ-only block")
		}
		if err := dpos.VerifyBlockSignatureOnNetwork(head, addr, true, bc.DynProps()); err != nil {
			t.Fatal(err)
		}
	}
}
