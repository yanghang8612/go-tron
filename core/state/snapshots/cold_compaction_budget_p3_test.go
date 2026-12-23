package snapshots

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func p3TestWriteMixedHistorySegment(t *testing.T, dir string, tx uint64) []SegmentRef {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	blkHash := common.Hash{byte(tx), byte(tx >> 8)}
	if err := rawdb.WriteStateTxRange(db, tx, blkHash, tx, tx); err != nil {
		t.Fatal(err)
	}
	var acctID common.AccountID
	binary.BigEndian.PutUint64(acctID[12:], tx+1000)
	acctAddr := acctID.Address(common.AddressPrefixMainnet)

	var contractID common.AccountID
	binary.BigEndian.PutUint64(contractID[12:], tx+2000)
	contractAddr := contractID.Address(common.AddressPrefixMainnet)

	slotKey := make([]byte, 32)
	binary.BigEndian.PutUint64(slotKey[24:], tx)
	slotPrev := make([]byte, 32)
	binary.BigEndian.PutUint64(slotPrev[24:], tx+1)

	rows := []*rawdb.StateDomainChange{
		{
			BlockNum:   tx,
			BlockHash:  blkHash,
			TxNum:      tx,
			Seq:        1,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      common.SystemAccountAddress,
			Domain:     kvdomains.SystemDynamicProperty,
			Key:        []byte(fmt.Sprintf("p3-sys-%d", tx)),
			PrevExists: true,
			Prev:       []byte{byte(tx)},
		},
		{
			BlockNum:   tx,
			BlockHash:  blkHash,
			TxNum:      tx,
			Seq:        2,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      contractAddr,
			Generation: 1,
			Domain:     kvdomains.ContractMetadata,
			Key:        []byte(fmt.Sprintf("p3-meta-%d", tx)),
			PrevExists: true,
			Prev:       []byte("meta"),
		},
		{
			BlockNum:   tx,
			BlockHash:  blkHash,
			TxNum:      tx,
			Seq:        3,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      acctAddr,
			PrevExists: true,
			Prev:       []byte("acct"),
		},
		{
			BlockNum:   tx,
			BlockHash:  blkHash,
			TxNum:      tx,
			Seq:        4,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      contractAddr,
			Generation: 1,
			Domain:     kvdomains.ContractStorage,
			Key:        slotKey,
			PrevExists: true,
			Prev:       slotPrev,
		},
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
		t.Fatal(err)
	}
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, tx, tx, fmt.Sprintf("history/state-domain-change-p3-%d-%d.seg", tx, tx))
	if err != nil {
		t.Fatal(err)
	}
	return refs
}

func p3TestCountRoutingKind(m *Manifest, kind SegmentKind) int {
	n := 0
	for _, ref := range m.Segments {
		if ref.Kind == kind && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
			n++
		}
	}
	return n
}

func p3TestMaxToByKind(m *Manifest, kind SegmentKind) uint64 {
	var maxTo uint64
	for _, ref := range m.Segments {
		if ref.Kind == kind && ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.ToTxNum > maxTo {
			maxTo = ref.ToTxNum
		}
	}
	return maxTo
}

func TestCompactionBudgetP3IdleFairShareCycleAndLegacySystemDeprioritization(t *testing.T) {
	if idleEventLogCompactionFairShareInterval != 6 {
		t.Fatalf("idleEventLogCompactionFairShareInterval = %d, want 6", idleEventLogCompactionFairShareInterval)
	}
	if eventLogCompactionFairShareInterval != 1 {
		t.Fatalf("eventLogCompactionFairShareInterval = %d, want 1", eventLogCompactionFairShareInterval)
	}
	if heavyRoutingLightFairShareInterval != 1 {
		t.Fatalf("heavyRoutingLightFairShareInterval = %d, want 1", heavyRoutingLightFairShareInterval)
	}
	if idleRoutingCompactionFairShareInterval != 2 {
		t.Fatalf("idleRoutingCompactionFairShareInterval = %d, want 2", idleRoutingCompactionFairShareInterval)
	}

	ctx := context.Background()
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x91))

	const totalLeaves = 72
	var refs []SegmentRef
	for tx := uint64(1); tx <= totalLeaves; tx++ {
		refs = append(refs, p3TestWriteMixedHistorySegment(t, dir, tx)...)
	}
	ev1, idx1 := buildV4TestPairForCompactor(t, dir, 1, 5, common.Hash{1}, []EventLog{
		eventLogV3TestRow(1, 0, 0, addr, common.Hash{1}, common.Hash{11}, common.Hash{21}, []byte("p3-ev-1")),
	})
	ev2, idx2 := buildV4TestPairForCompactor(t, dir, 6, 10, common.Hash{2}, []EventLog{
		eventLogV3TestRow(6, 0, 0, addr, common.Hash{2}, common.Hash{12}, common.Hash{22}, []byte("p3-ev-2")),
	})
	refs = append(refs, ev1, idx1, ev2, idx2)
	if err := PublishManifest(dir, NewManifest(1, totalLeaves, refs)); err != nil {
		t.Fatal(err)
	}

	r := NewRunner(&priorityCompactionTestChain{idle: true}, Config{
		Dir:                 dir,
		Enabled:             true,
		HistoryDataset:      SegmentDatasetStateDomainChange,
		HistoryCatchupMode:  HistoryCatchupThroughput,
		CompactMaxSteps:     2,
		MaxCompactionPasses: 1,
		BuildEventLogs:      true,
		CompactEventLogs:    true,
		EventLogCompaction:  EventLogCompactionConfig{MinV5MergeSegments: 2},
		HeavyWorkGate:       maintenance.NewHeavyWorkGate(),
		MetricsNamespace:    "test/" + strings.ReplaceAll(t.Name(), "/", "_") + "/",
	})
	t.Cleanup(r.cancel)

	runIdleTurn := func(turn int) (HistoryCompactionResult, *Manifest) {
		t.Helper()
		r.compactionBudget.notBefore = time.Time{}
		r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
		res, err := r.compactHistory(ctx, false)
		if err != nil {
			t.Fatalf("idle turn %d: %v", turn, err)
		}
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatalf("load manifest after turn %d: %v", turn, err)
		}
		return res, m
	}

	// Turn 1: light routing builds small-system first.
	t1, m1 := runIdleTurn(1)
	if !t1.RoutingBuilt || t1.Merged || t1.EventLogsCompacted {
		t.Fatalf("turn 1 = %+v, want light routing (small-system)", t1)
	}
	if p3TestCountRoutingKind(m1, SegmentSmallSystemHistoryRouting) != 1 ||
		p3TestCountRoutingKind(m1, SegmentMetadataHistoryRouting) != 0 ||
		p3TestCountRoutingKind(m1, SegmentAccountHistoryRouting) != 0 ||
		p3TestCountRoutingKind(m1, SegmentStorageHistoryRouting) != 0 ||
		p3TestCountRoutingKind(m1, SegmentSystemHistoryRouting) != 0 {
		t.Fatalf("turn 1 unexpected routing families: small=%d meta=%d acct=%d stor=%d sys=%d",
			p3TestCountRoutingKind(m1, SegmentSmallSystemHistoryRouting),
			p3TestCountRoutingKind(m1, SegmentMetadataHistoryRouting),
			p3TestCountRoutingKind(m1, SegmentAccountHistoryRouting),
			p3TestCountRoutingKind(m1, SegmentStorageHistoryRouting),
			p3TestCountRoutingKind(m1, SegmentSystemHistoryRouting))
	}

	// Turn 2: heavy routing preempts after 1 light turn; account runs ahead of storage and legacy system.
	t2, m2 := runIdleTurn(2)
	if !t2.RoutingBuilt || t2.Merged || t2.EventLogsCompacted {
		t.Fatalf("turn 2 = %+v, want heavy routing (account)", t2)
	}
	if p3TestCountRoutingKind(m2, SegmentAccountHistoryRouting) != 1 ||
		p3TestCountRoutingKind(m2, SegmentStorageHistoryRouting) != 0 ||
		p3TestCountRoutingKind(m2, SegmentSystemHistoryRouting) != 0 {
		t.Fatalf("turn 2 expected account ahead of storage & legacy system: acct=%d stor=%d sys=%d",
			p3TestCountRoutingKind(m2, SegmentAccountHistoryRouting),
			p3TestCountRoutingKind(m2, SegmentStorageHistoryRouting),
			p3TestCountRoutingKind(m2, SegmentSystemHistoryRouting))
	}
	if r.compactionBudget.nonEventCompactionTurns != 2 || r.compactionBudget.heavyRoutingTurn != 1 {
		t.Fatalf("turn 2 counters: nonEvent=%d heavyTurn=%d, want 2, 1",
			r.compactionBudget.nonEventCompactionTurns, r.compactionBudget.heavyRoutingTurn)
	}

	// Turn 3: Stage-2 step=1 compaction gets its guaranteed turn after 2 routing turns;
	// Event-Log must NOT preempt at nonEventCompactionTurns == 2 (idle interval is 6).
	t3, _ := runIdleTurn(3)
	if !t3.Merged || t3.RoutingBuilt || t3.EventLogsCompacted {
		t.Fatalf("turn 3 = %+v, want Stage-2 Merged (not EventLog preempt at 2)", t3)
	}
	if r.compactionBudget.nonEventCompactionTurns != 3 {
		t.Fatalf("turn 3 nonEventCompactionTurns = %d, want 3", r.compactionBudget.nonEventCompactionTurns)
	}

	// Turn 4: light routing alternates to metadata; Event-Log still does not preempt at 3.
	t4, m4 := runIdleTurn(4)
	if !t4.RoutingBuilt || t4.Merged || t4.EventLogsCompacted {
		t.Fatalf("turn 4 = %+v, want light routing (metadata)", t4)
	}
	if p3TestCountRoutingKind(m4, SegmentMetadataHistoryRouting) == 0 ||
		p3TestCountRoutingKind(m4, SegmentSystemHistoryRouting) != 0 {
		t.Fatalf("turn 4 expected metadata without legacy system: meta=%d sys=%d",
			p3TestCountRoutingKind(m4, SegmentMetadataHistoryRouting),
			p3TestCountRoutingKind(m4, SegmentSystemHistoryRouting))
	}
	if r.compactionBudget.nonEventCompactionTurns != 4 {
		t.Fatalf("turn 4 nonEventCompactionTurns = %d, want 4", r.compactionBudget.nonEventCompactionTurns)
	}

	// Turn 5: heavy routing preempts after 1 light turn and alternates 3-way to storage (ahead of aux-kv and legacy system).
	t5, m5 := runIdleTurn(5)
	if !t5.RoutingBuilt || t5.Merged || t5.EventLogsCompacted {
		t.Fatalf("turn 5 = %+v, want heavy routing (storage)", t5)
	}
	if p3TestCountRoutingKind(m5, SegmentStorageHistoryRouting) != 1 ||
		p3TestCountRoutingKind(m5, SegmentAuxiliaryKVHistoryRouting) != 0 ||
		p3TestCountRoutingKind(m5, SegmentSystemHistoryRouting) != 0 {
		t.Fatalf("turn 5 expected storage ahead of aux-kv & legacy system: stor=%d aux=%d sys=%d",
			p3TestCountRoutingKind(m5, SegmentStorageHistoryRouting),
			p3TestCountRoutingKind(m5, SegmentAuxiliaryKVHistoryRouting),
			p3TestCountRoutingKind(m5, SegmentSystemHistoryRouting))
	}
	if r.compactionBudget.nonEventCompactionTurns != 5 || r.compactionBudget.heavyRoutingTurn != 2 {
		t.Fatalf("turn 5 counters: nonEvent=%d heavyTurn=%d, want 5, 2",
			r.compactionBudget.nonEventCompactionTurns, r.compactionBudget.heavyRoutingTurn)
	}

	// Turn 6: Stage-2 step=1 compaction gets its guaranteed turn after 2 routing turns;
	// Event-Log still does not preempt at nonEventCompactionTurns == 5.
	t6, _ := runIdleTurn(6)
	if !t6.Merged || t6.RoutingBuilt || t6.EventLogsCompacted {
		t.Fatalf("turn 6 = %+v, want Stage-2 Merged", t6)
	}
	if r.compactionBudget.nonEventCompactionTurns != 6 {
		t.Fatalf("turn 6 nonEventCompactionTurns = %d, want 6", r.compactionBudget.nonEventCompactionTurns)
	}

	// Turn 7: Event-Log compaction preempts at nonEventCompactionTurns == 6.
	t7, _ := runIdleTurn(7)
	if !t7.EventLogsCompacted || t7.RoutingBuilt || t7.Merged {
		t.Fatalf("turn 7 = %+v, want EventLogsCompacted at idle interval 6", t7)
	}
	if r.compactionBudget.nonEventCompactionTurns != 0 {
		t.Fatalf("turn 7 nonEventCompactionTurns = %d, want 0", r.compactionBudget.nonEventCompactionTurns)
	}

	// Verify legacy system-routing ONLY runs once ALL THREE primary sharded
	// families (account, storage, auxiliary-kv) return built=false.
	// Next heavy turn (heavyRoutingTurn == 2) builds auxiliary-kv first; then
	// turns 3 and 6 compacted [1..2] and [3..4], leaving account (turn 2) and
	// storage (turn 5) each needing one refresh pass before all three are caught up.
	builtAux, deniedAux, err := r.refreshHeavyHistoryRouting(ctx, false, defaultAccountRoutingRefreshLimits())
	if err != nil || !builtAux || deniedAux {
		t.Fatalf("heavy catch-up 1 (aux-kv): built=%v denied=%v err=%v", builtAux, deniedAux, err)
	}
	mAux, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p3TestCountRoutingKind(mAux, SegmentAuxiliaryKVHistoryRouting) != 1 ||
		p3TestCountRoutingKind(mAux, SegmentSystemHistoryRouting) != 0 {
		t.Fatalf("expected aux-kv shard ahead of legacy system: aux=%d sys=%d",
			p3TestCountRoutingKind(mAux, SegmentAuxiliaryKVHistoryRouting),
			p3TestCountRoutingKind(mAux, SegmentSystemHistoryRouting))
	}

	builtA, deniedA, err := r.refreshHeavyHistoryRouting(ctx, false, defaultAccountRoutingRefreshLimits())
	if err != nil || !builtA || deniedA {
		t.Fatalf("heavy catch-up 2 (account): built=%v denied=%v err=%v", builtA, deniedA, err)
	}
	mA, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p3TestCountRoutingKind(mA, SegmentSystemHistoryRouting) != 0 {
		t.Fatal("legacy system-routing ran while account still had work")
	}

	builtS, deniedS, err := r.refreshHeavyHistoryRouting(ctx, false, defaultAccountRoutingRefreshLimits())
	if err != nil || !builtS || deniedS {
		t.Fatalf("heavy catch-up 3 (storage): built=%v denied=%v err=%v", builtS, deniedS, err)
	}
	mS, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p3TestCountRoutingKind(mS, SegmentSystemHistoryRouting) != 0 {
		t.Fatal("legacy system-routing ran while storage still had work")
	}

	// Now account, storage, and aux-kv all return built=false -> legacy system-routing finally runs.
	builtSys, deniedSys, err := r.refreshHeavyHistoryRouting(ctx, false, defaultAccountRoutingRefreshLimits())
	if err != nil || !builtSys || deniedSys {
		t.Fatalf("heavy fallback (legacy system): built=%v denied=%v err=%v", builtSys, deniedSys, err)
	}
	mSys, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p3TestCountRoutingKind(mSys, SegmentSystemHistoryRouting) != 1 {
		t.Fatalf("expected legacy system-routing fallback once account, storage & aux-kv caught up, got %d",
			p3TestCountRoutingKind(mSys, SegmentSystemHistoryRouting))
	}
}

func TestCompactionBudgetP3BusyEventLogFairShareStaysOne(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x92))

	var refs []SegmentRef
	for tx := uint64(1); tx <= 16; tx++ {
		refs = append(refs, writeCompactionStateDomainChangeSegment(t, dir, tx, tx,
			binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("busy-acct-%d", tx)))...)
	}
	ev1, idx1 := buildV4TestPairForCompactor(t, dir, 1, 5, common.Hash{1}, []EventLog{
		eventLogV3TestRow(1, 0, 0, addr, common.Hash{1}, common.Hash{11}, common.Hash{21}, []byte("busy-ev-1")),
	})
	ev2, idx2 := buildV4TestPairForCompactor(t, dir, 6, 10, common.Hash{2}, []EventLog{
		eventLogV3TestRow(6, 0, 0, addr, common.Hash{2}, common.Hash{12}, common.Hash{22}, []byte("busy-ev-2")),
	})
	refs = append(refs, ev1, idx1, ev2, idx2)
	if err := PublishManifest(dir, NewManifest(1, 16, refs)); err != nil {
		t.Fatal(err)
	}

	r := NewRunner(&priorityCompactionTestChain{idle: false}, Config{
		Dir:                dir,
		Enabled:            true,
		HistoryDataset:     SegmentDatasetStateDomainChange,
		HistoryCatchupMode: HistoryCatchupThroughput,
		CompactMaxSteps:    4,
		BuildEventLogs:     true,
		CompactEventLogs:   true,
		EventLogCompaction: EventLogCompactionConfig{MinV5MergeSegments: 2},
		HeavyWorkGate:      maintenance.NewHeavyWorkGate(),
		MetricsNamespace:   "test/" + strings.ReplaceAll(t.Name(), "/", "_") + "/",
	})
	t.Cleanup(r.cancel)

	t1, err := r.compactHistory(ctx, true)
	if err != nil || !t1.Merged || t1.EventLogsCompacted {
		t.Fatalf("busy turn 1 = %+v err=%v, want Merged", t1, err)
	}
	r.compactionBudget.notBefore = time.Time{}
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	t2, err := r.compactHistory(ctx, true)
	if err != nil || !t2.EventLogsCompacted || t2.Merged {
		t.Fatalf("busy turn 2 = %+v err=%v, want EventLogsCompacted at busy interval 1", t2, err)
	}
}

func TestSystemRoutingBackoffPreservedAcrossStage2MergeAndResetsOnRewindOrExpiry(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	// Segments 1..3 each carry 1 system key (total 3 keys); segments 4..7 each
	// carry 4 system keys so any single segment >= 4 (or any merge containing 4)
	// exceeds limits.keys = 3.
	var initialRefs []SegmentRef
	for tx := uint64(1); tx <= 7; tx++ {
		blkHash := common.Hash{byte(tx)}
		if err := rawdb.WriteStateTxRange(db, tx, blkHash, tx, tx); err != nil {
			t.Fatal(err)
		}
		keyCount := 1
		if tx >= 4 {
			keyCount = 4
		}
		var rows []*rawdb.StateDomainChange
		for k := 0; k < keyCount; k++ {
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum:   tx,
				BlockHash:  blkHash,
				TxNum:      tx,
				Seq:        uint64(k + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      common.SystemAccountAddress,
				Domain:     kvdomains.SystemDynamicProperty,
				Key:        []byte(fmt.Sprintf("p3-backoff-key-%02d-%d", tx, k)),
				PrevExists: true,
				Prev:       []byte{byte(tx), byte(k)},
			})
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
			t.Fatal(err)
		}
		segRefs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, tx, tx, fmt.Sprintf("history/state-domain-change-backoff-%d.seg", tx))
		if err != nil {
			t.Fatal(err)
		}
		initialRefs = append(initialRefs, segRefs...)
	}
	m := NewManifest(1, 7, initialRefs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	// Seed a system-routing object covering [1..3] (3 keys).
	m = addRoutingFixture(t, dir, m, 3)
	pinnedRouteRef := mustRoutingRef(t, m)

	limits := defaultSystemHistoryRoutingLimits
	limits.keys = 3

	state := systemRoutingRefreshState{}
	state.initMetrics("test/" + t.Name())
	t0 := time.Unix(10_000, 0)

	// Call 1: tries [4..7] -> hits key budget (> 3 keys) -> enters exponential backoff (failures=1, boundTo >= 4).
	if built, err := refreshSystemHistoryRoutingWithLimitsContext(ctx, dir, false, &state, t0, limits); err != nil || built {
		t.Fatalf("refresh 1: built=%v err=%v", built, err)
	}
	if state.failures != 1 || state.boundTo < 4 || state.notBefore.Sub(t0) < systemRoutingBudgetRetryMin {
		t.Fatalf("expected budget backoff after refresh 1, got %+v", state)
	}
	origNotBefore := state.notBefore
	attempts := state.metric.attempts.Snapshot().Count()

	// Stage-2 merge #1: merge covered step=1 segments [1..1] + [2..2] -> [1..2] (keep obsolete files for rewind test).
	comp1, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MinSteps:       2,
		MaxSteps:       2,
		DeleteObsolete: false,
	})
	if err != nil || !comp1.Merged || comp1.FromTxNum != 1 || comp1.ToTxNum != 2 {
		t.Fatalf("Stage-2 merge 1: %+v err=%v", comp1, err)
	}
	afterMerge1, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	var merged12Refs []SegmentRef
	for _, ref := range afterMerge1.Segments {
		if ref.FromTxNum == 1 && ref.ToTxNum == 2 && ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind != SegmentSystemHistoryRouting {
			merged12Refs = append(merged12Refs, ref)
		}
	}
	if built, err := refreshSystemHistoryRoutingWithLimitsContext(ctx, dir, false, &state, t0.Add(5*time.Second), limits); err != nil || built {
		t.Fatalf("after merge 1: built=%v err=%v", built, err)
	}
	if state.failures != 1 || !state.notBefore.Equal(origNotBefore) || state.metric.attempts.Snapshot().Count() != attempts {
		t.Fatalf("Stage-2 merge 1 wiped backoff: failures=%d notBefore=%v (want %v) attempts=%d (want %d)",
			state.failures, state.notBefore, origNotBefore, state.metric.attempts.Snapshot().Count(), attempts)
	}

	// Stage-2 merge #2: merge [3..3] + [4..4] -> [3..4] (covered + uncovered across boundTo).
	comp2, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MinSteps:       2,
		MaxSteps:       2,
		DeleteObsolete: false,
	})
	if err != nil || !comp2.Merged || comp2.FromTxNum != 3 || comp2.ToTxNum != 4 {
		t.Fatalf("Stage-2 merge 2: %+v err=%v", comp2, err)
	}
	if built, err := refreshSystemHistoryRoutingWithLimitsContext(ctx, dir, false, &state, t0.Add(10*time.Second), limits); err != nil || built {
		t.Fatalf("after merge 2: built=%v err=%v", built, err)
	}
	if state.failures != 1 || !state.notBefore.Equal(origNotBefore) || state.metric.attempts.Snapshot().Count() != attempts {
		t.Fatalf("Stage-2 merge 2 wiped backoff: failures=%d notBefore=%v (want %v) attempts=%d (want %d)",
			state.failures, state.notBefore, origNotBefore, state.metric.attempts.Snapshot().Count(), attempts)
	}

	// Stage-2 merge #3: chained merge [1..2] + [3..4] -> [1..4] during the same backoff window.
	comp3, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MinSteps:       4,
		MaxSteps:       4,
		DeleteObsolete: false,
	})
	if err != nil || !comp3.Merged || comp3.FromTxNum != 1 || comp3.ToTxNum != 4 {
		t.Fatalf("Stage-2 merge 3: %+v err=%v", comp3, err)
	}
	if built, err := refreshSystemHistoryRoutingWithLimitsContext(ctx, dir, false, &state, t0.Add(15*time.Second), limits); err != nil || built {
		t.Fatalf("after merge 3: built=%v err=%v", built, err)
	}
	if state.failures != 1 || !state.notBefore.Equal(origNotBefore) || state.metric.attempts.Snapshot().Count() != attempts {
		t.Fatalf("Stage-2 merge 3 wiped backoff: failures=%d notBefore=%v (want %v) attempts=%d (want %d)",
			state.failures, state.notBefore, origNotBefore, state.metric.attempts.Snapshot().Count(), attempts)
	}

	// Expiry: once now >= state.notBefore, retry runs and escalates failures 1 -> 2.
	t1 := state.notBefore
	if built, err := refreshSystemHistoryRoutingWithLimitsContext(ctx, dir, false, &state, t1, limits); err != nil || built {
		t.Fatalf("expiry retry: built=%v err=%v", built, err)
	}
	if state.metric.attempts.Snapshot().Count() <= attempts {
		t.Fatal("expiry did not trigger retry attempt")
	}
	if state.failures != 2 || state.notBefore.Sub(t1) < 2*systemRoutingBudgetRetryMin {
		t.Fatalf("expiry retry did not preserve exponential escalation: failures=%d delay=%v", state.failures, state.notBefore.Sub(t1))
	}
	if state.boundTo < 4 {
		t.Fatalf("expected boundTo >= 4 after expiry retry, got %d", state.boundTo)
	}

	// Rewind: shrink manifest so maxHistoryTo (3) < state.boundTo (>= 4) while keeping
	// the exact same routeID; include merged [1..2] (uncovered, 2 keys) + covered [3..3] (1 key)
	// so the rewind immediately resets backoff and rebuilds well before state.notBefore.
	var rewoundRefs []SegmentRef
	rewoundRefs = append(rewoundRefs, merged12Refs...)
	for _, ref := range initialRefs {
		if ref.FromTxNum == 3 && ref.ToTxNum == 3 {
			rewoundRefs = append(rewoundRefs, ref)
		}
	}
	rewoundRefs = append(rewoundRefs, pinnedRouteRef)
	if err := PublishManifest(dir, NewManifest(1, 3, rewoundRefs)); err != nil {
		t.Fatal(err)
	}
	if built, err := refreshSystemHistoryRoutingWithLimitsContext(ctx, dir, false, &state, t1.Add(time.Second), limits); err != nil || !built {
		t.Fatalf("rewind retry did not reset backoff and rebuild: built=%v err=%v", built, err)
	}
	if state.failures != 0 || !state.notBefore.IsZero() {
		t.Fatalf("after rewind rebuild, expected cleared backoff: failures=%d notBefore=%v", state.failures, state.notBefore)
	}
}

func TestSmallSystemRoutingTipHysteresisWithAndWithoutBacklog(t *testing.T) {
	ctx := context.Background()

	t.Run("defers_1_to_7_tips_builds_at_8_and_repairs_interior_immediately", func(t *testing.T) {
		dir := t.TempDir()
		var refs []SegmentRef
		for tx := uint64(1); tx <= 70; tx++ {
			refs = append(refs, p3TestWriteMixedHistorySegment(t, dir, tx)...)
		}
		m := NewManifest(1, 70, refs)
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		// Initial bootstrap builds immediately even when minTipSources == 8.
		if built, err := refreshSmallSystemHistoryRoutingWithMinTipContext(ctx, dir, false, smallSystemHistoryRoutingIdleTipHysteresis); err != nil || !built {
			t.Fatalf("initial bootstrap: built=%v err=%v", built, err)
		}

		// Add 1..7 steady-state tip segments: each must defer without rewriting manifest.
		for tip := uint64(71); tip <= 77; tip++ {
			tipRefs := p3TestWriteMixedHistorySegment(t, dir, tip)
			mCur, err := NewAggregator(dir).Integrate(1, tip, tipRefs)
			if err != nil {
				t.Fatal(err)
			}
			genBefore := mCur.Generation
			built, err := refreshSmallSystemHistoryRoutingWithMinTipContext(ctx, dir, false, smallSystemHistoryRoutingIdleTipHysteresis)
			if err != nil || built {
				t.Fatalf("tip count %d (tx=%d): built=%v err=%v, want deferred", tip-70, tip, built, err)
			}
			mAfter, err := LoadProductionManifest(dir)
			if err != nil {
				t.Fatal(err)
			}
			if mAfter.Generation != genBefore {
				t.Fatalf("tip count %d rewrote manifest generation %d -> %d", tip-70, genBefore, mAfter.Generation)
			}
		}

		// 8th new tip segment reaches threshold -> builds immediately.
		tip8Refs := p3TestWriteMixedHistorySegment(t, dir, 78)
		if _, err := NewAggregator(dir).Integrate(1, 78, tip8Refs); err != nil {
			t.Fatal(err)
		}
		if built, err := refreshSmallSystemHistoryRoutingWithMinTipContext(ctx, dir, false, smallSystemHistoryRoutingIdleTipHysteresis); err != nil || !built {
			t.Fatalf("8th tip segment did not trigger build: built=%v err=%v", built, err)
		}
		m8, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		smallRef := mustSmallRoutingRef(t, m8)
		if smallRef.ToTxNum != 78 {
			t.Fatalf("small route ToTxNum = %d, want 78", smallRef.ToTxNum)
		}
		if err := CheckSmallSystemHistoryRouting(dir, smallRef); err != nil {
			t.Fatal(err)
		}

		// Interior repair (e.g., Stage-2 compaction of [1..2]) must NOT be deferred by tip hysteresis.
		if comp, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{MinSteps: 2, MaxSteps: 2}); err != nil || !comp.Merged {
			t.Fatalf("compact [1..2]: %+v err=%v", comp, err)
		}
		if built, err := refreshSmallSystemHistoryRoutingWithMinTipContext(ctx, dir, false, smallSystemHistoryRoutingIdleTipHysteresis); err != nil || !built {
			t.Fatalf("interior repair deferred under tip hysteresis: built=%v err=%v", built, err)
		}

		// Direct refreshSmallSystemHistoryRoutingContext (minTipSources=0) still builds immediately on 1 tip.
		tip9Refs := p3TestWriteMixedHistorySegment(t, dir, 79)
		if _, err := NewAggregator(dir).Integrate(1, 79, tip9Refs); err != nil {
			t.Fatal(err)
		}
		if built, err := refreshSmallSystemHistoryRoutingContext(ctx, dir, false); err != nil || !built {
			t.Fatalf("direct refreshSmallSystemHistoryRoutingContext deferred 1 tip: built=%v err=%v", built, err)
		}
	})

	t.Run("runner_applies_hysteresis_with_backlog_and_builds_immediately_without_backlog", func(t *testing.T) {
		// Case 1: step=1 backlog (>= 64 contiguous step=1 segments) -> Runner defers 1..7 tips, builds at 8.
		dirBacklog := t.TempDir()
		var refs []SegmentRef
		for tx := uint64(1); tx <= 70; tx++ {
			refs = append(refs, p3TestWriteMixedHistorySegment(t, dirBacklog, tx)...)
		}
		if err := PublishManifest(dirBacklog, NewManifest(1, 70, refs)); err != nil {
			t.Fatal(err)
		}
		// Prime all four active routing families through tx 70.
		for _, fn := range []func() (bool, error){
			func() (bool, error) { return refreshSmallSystemHistoryRoutingContext(ctx, dirBacklog, false) },
			func() (bool, error) { return refreshMetadataHistoryRoutingContext(ctx, dirBacklog, false) },
			func() (bool, error) {
				return refreshAccountHistoryRoutingWithExpansionContext(ctx, dirBacklog, false, nil, defaultAccountRoutingRefreshLimits())
			},
			func() (bool, error) { return refreshStorageHistoryRoutingContext(ctx, dirBacklog, false) },
		} {
			if built, err := fn(); err != nil || !built {
				t.Fatalf("prime routing: built=%v err=%v", built, err)
			}
		}

		rBacklog := NewRunner(&priorityCompactionTestChain{idle: true}, Config{
			Dir:                 dirBacklog,
			Enabled:             true,
			HistoryDataset:      SegmentDatasetStateDomainChange,
			HistoryCatchupMode:  HistoryCatchupThroughput,
			CompactMaxSteps:     2,
			MaxCompactionPasses: 1,
			HeavyWorkGate:       maintenance.NewHeavyWorkGate(),
			MetricsNamespace:    "test/" + strings.ReplaceAll(t.Name(), "/", "_") + "/backlog/",
		})
		t.Cleanup(rBacklog.cancel)

		// Add 1 tip segment [71..71]: backlog exists (71 contiguous step=1 segments), so small defers
		// and compactHistory advances metadata instead of rewriting small-system-routing.
		if _, err := NewAggregator(dirBacklog).Integrate(1, 71, p3TestWriteMixedHistorySegment(t, dirBacklog, 71)); err != nil {
			t.Fatal(err)
		}
		minTip, err := rBacklog.smallSystemRoutingMinTipSources(false)
		if err != nil || minTip != smallSystemHistoryRoutingIdleTipHysteresis {
			t.Fatalf("with step=1 backlog: minTip=%d err=%v, want %d", minTip, err, smallSystemHistoryRoutingIdleTipHysteresis)
		}
		res1, err := rBacklog.compactHistory(ctx, false)
		if err != nil || !res1.RoutingBuilt {
			t.Fatalf("backlog tip 1 compactHistory: %+v err=%v", res1, err)
		}
		m1, err := LoadProductionManifest(dirBacklog)
		if err != nil {
			t.Fatal(err)
		}
		if got := p3TestMaxToByKind(m1, SegmentSmallSystemHistoryRouting); got != 70 {
			t.Fatalf("small-system-routing rebuilt on 1 tip under backlog: ToTxNum=%d, want 70", got)
		}
		if got := p3TestMaxToByKind(m1, SegmentMetadataHistoryRouting); got != 71 {
			t.Fatalf("expected metadata to take the light turn when small deferred: ToTxNum=%d, want 71", got)
		}

		// Add tips 72..78 (total 8 uncovered tips beyond 70) and reset light turn preference to small.
		for tx := uint64(72); tx <= 78; tx++ {
			if _, err := NewAggregator(dirBacklog).Integrate(1, tx, p3TestWriteMixedHistorySegment(t, dirBacklog, tx)); err != nil {
				t.Fatal(err)
			}
		}
		rBacklog.compactionBudget.preferMetadata = false
		rBacklog.compactionBudget.lightRoutingSinceHeavy = 0
		rBacklog.compactionBudget.routingCompactionTurns = 0
		rBacklog.compactionBudget.heavyRoutingCompactionTurns = 0
		rBacklog.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
		res8, err := rBacklog.compactHistory(ctx, false)
		if err != nil || !res8.RoutingBuilt {
			t.Fatalf("backlog tip 8 compactHistory: %+v err=%v", res8, err)
		}
		m8, err := LoadProductionManifest(dirBacklog)
		if err != nil {
			t.Fatal(err)
		}
		if got := p3TestMaxToByKind(m8, SegmentSmallSystemHistoryRouting); got != 78 {
			t.Fatalf("small-system-routing did not build at 8 tips: ToTxNum=%d, want 78", got)
		}

		// Case 2: No backlog (already-compacted step=64 segments, account & storage caught up) ->
		// Runner builds small-system-routing immediately on a single new tip segment.
		dirQuiet := t.TempDir()
		var quietRefs []SegmentRef
		for tx := uint64(1); tx <= 10; tx++ {
			seg := p3TestWriteMixedHistorySegment(t, dirQuiet, tx)
			setCompactionRefAggregationSteps(seg, 64)
			quietRefs = append(quietRefs, seg...)
		}
		mQuiet := NewManifest(1, 10, quietRefs)
		if err := PublishManifest(dirQuiet, mQuiet); err != nil {
			t.Fatal(err)
		}
		// Install small, metadata, account, storage covering [1..10].
		smallRef, built, err := BuildSmallSystemHistoryRoutingContext(ctx, dirQuiet, mQuiet, 64)
		if err != nil || !built {
			t.Fatalf("seed quiet small: built=%v err=%v", built, err)
		}
		mQuiet, err = NewAggregator(dirQuiet).Integrate(1, 10, []SegmentRef{smallRef})
		if err != nil {
			t.Fatal(err)
		}
		metaRef, built, err := BuildMetadataHistoryRoutingContext(ctx, dirQuiet, mQuiet, 64)
		if err != nil || !built {
			t.Fatalf("seed quiet metadata: built=%v err=%v", built, err)
		}
		mQuiet, err = NewAggregator(dirQuiet).Integrate(1, 10, []SegmentRef{metaRef})
		if err != nil {
			t.Fatal(err)
		}
		acctRef, built, err := buildAccountHistoryRoutingWithPolicy(ctx, dirQuiet, mQuiet, 64,
			accountRoutingDictionaryBudget{remaining: accountRoutingNewDictionaryKeys}, defaultAccountRoutingShardPolicy(), true)
		if err != nil || !built {
			t.Fatalf("seed quiet account: built=%v err=%v", built, err)
		}
		mQuiet, err = NewAggregator(dirQuiet).Integrate(1, 10, []SegmentRef{acctRef})
		if err != nil {
			t.Fatal(err)
		}
		storRef, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dirQuiet, mQuiet, 64,
			storageRoutingIdleDictionaryKeys, defaultStorageRoutingShardPolicy(), true)
		if err != nil || !built {
			t.Fatalf("seed quiet storage: built=%v err=%v", built, err)
		}
		if _, err := NewAggregator(dirQuiet).Integrate(1, 10, []SegmentRef{storRef}); err != nil {
			t.Fatal(err)
		}

		// Add 1 single tip segment [11..11].
		if _, err := NewAggregator(dirQuiet).Integrate(1, 11, p3TestWriteMixedHistorySegment(t, dirQuiet, 11)); err != nil {
			t.Fatal(err)
		}
		rQuiet := NewRunner(&priorityCompactionTestChain{idle: true}, Config{
			Dir:                 dirQuiet,
			Enabled:             true,
			HistoryDataset:      SegmentDatasetStateDomainChange,
			HistoryCatchupMode:  HistoryCatchupThroughput,
			CompactMaxSteps:     1024,
			MaxCompactionPasses: 1,
			HeavyWorkGate:       maintenance.NewHeavyWorkGate(),
			MetricsNamespace:    "test/" + strings.ReplaceAll(t.Name(), "/", "_") + "/quiet/",
		})
		t.Cleanup(rQuiet.cancel)

		minTipQuiet, err := rQuiet.smallSystemRoutingMinTipSources(false)
		if err != nil || minTipQuiet != 0 {
			t.Fatalf("without backlog: minTip=%d err=%v, want 0", minTipQuiet, err)
		}
		resQuiet, err := rQuiet.compactHistory(ctx, false)
		if err != nil || !resQuiet.RoutingBuilt {
			t.Fatalf("quiet tip 1 compactHistory: %+v err=%v", resQuiet, err)
		}
		mQuietAfter, err := LoadProductionManifest(dirQuiet)
		if err != nil {
			t.Fatal(err)
		}
		if got := p3TestMaxToByKind(mQuietAfter, SegmentSmallSystemHistoryRouting); got != 11 {
			t.Fatalf("without backlog small-system-routing did not build immediately on 1 tip: ToTxNum=%d, want 11", got)
		}

		// Case 3: Heavy-routing backlog alone (no step=1 segments, storage lags by >= 8 segments) ->
		// smallSystemRoutingMinTipSources must return 8.
		for tx := uint64(12); tx <= 19; tx++ {
			seg := p3TestWriteMixedHistorySegment(t, dirQuiet, tx)
			setCompactionRefAggregationSteps(seg, 64)
			if _, err := NewAggregator(dirQuiet).Integrate(1, tx, seg); err != nil {
				t.Fatal(err)
			}
		}
		minTipHeavy, err := rQuiet.smallSystemRoutingMinTipSources(false)
		if err != nil || minTipHeavy != smallSystemHistoryRoutingIdleTipHysteresis {
			t.Fatalf("with heavy-routing backlog (>=8 uncovered): minTip=%d err=%v, want %d",
				minTipHeavy, err, smallSystemHistoryRoutingIdleTipHysteresis)
		}
	})
}
