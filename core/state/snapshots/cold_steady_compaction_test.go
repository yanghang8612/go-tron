package snapshots

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestRunnerIdleCompactionPrioritizedAfterGateCooldown(t *testing.T) {
	dir := t.TempDir()
	// Two contiguous step=2 segments require Stage-2 idle compaction (BusyLeafOnly
	// only merges step=1 leaves).
	segA := writeCompactionStateDomainChangeSegment(t, dir, 1, 2,
		binaryStateDomainChange(1, 1, 1, "a1"),
		binaryStateDomainChange(2, 2, 1, "a2"),
	)
	setCompactionRefAggregationSteps(segA, 2)
	segB := writeCompactionStateDomainChangeSegment(t, dir, 3, 4,
		binaryStateDomainChange(3, 3, 1, "b1"),
		binaryStateDomainChange(4, 4, 1, "b2"),
	)
	setCompactionRefAggregationSteps(segB, 2)
	refs := append(append([]SegmentRef(nil), segA...), segB...)
	if err := PublishManifest(dir, NewManifest(1, 4, refs)); err != nil {
		t.Fatal(err)
	}

	chain := &priorityCompactionTestChain{idle: true}
	gate := maintenance.NewHeavyWorkGateWithCooldown(20 * time.Millisecond)
	r := NewRunner(chain, Config{
		Enabled:                  true,
		Dir:                      dir,
		HistoryDataset:           SegmentDatasetStateDomainChange,
		HistoryCatchupMode:       HistoryCatchupThroughput,
		CompactMaxSteps:          1024,
		CatchupHeavyWorkCooldown: 10 * time.Millisecond,
		HeavyWorkGate:            gate,
		MetricsNamespace:         "test/" + t.Name(),
	})
	t.Cleanup(r.cancel)
	r.lastPublishedBlock.Store(4)
	r.lastEligibleCutoff.Store(4)

	// Simulate an active gate cooldown installed right after a steady-state
	// cold history publication. Idle compaction must arm pending priority so the
	// next retry wake runs Stage-2 compaction instead of starving behind another
	// tip publish.
	release, admitted := gate.TryAcquire()
	if !admitted {
		t.Fatal("could not reserve shared gate")
	}
	deferred, err := r.compactHistory(context.Background(), false)
	release()
	if err != nil {
		t.Fatalf("compactHistory deferred: %v", err)
	}
	if !deferred.Deferred || deferred.DeferReason != "heavy-work-gate" {
		t.Fatalf("deferred = %+v, want heavy-work-gate", deferred)
	}
	if !r.compactionBudget.pending || deferred.RetryDeadline.IsZero() {
		t.Fatalf("idle compaction did not arm pending priority: pending=%v result=%+v", r.compactionBudget.pending, deferred)
	}

	// Wait for the gate cooldown and advance pendingAt so the next pass runs the
	// prioritized idle Stage-2 merge immediately.
	time.Sleep(25 * time.Millisecond)
	r.compactionBudget.pendingAt = time.Now().Add(-time.Nanosecond)

	result, err := r.OnePassWithMaintenanceContext(context.Background(), nil)
	if err != nil {
		t.Fatalf("prioritized idle pass: %v", err)
	}
	if !result.Compaction.Merged || result.Compaction.AggregationSteps != 4 {
		t.Fatalf("expected Stage-2 merge to step=4, got %+v", result.Compaction)
	}
	if chain.dbCalls != 0 || result.Built || result.HistoryBuildAttempted {
		t.Fatalf("priority pass unexpectedly built history: dbCalls=%d result=%+v", chain.dbCalls, result)
	}
	if r.compactionBudget.pending {
		t.Fatal("pending flag was not consumed")
	}
	// HistoryRetryDeadline must be refreshed after compaction finishes rather
	// than left at a stale pre-merge timestamp.
	now := time.Now()
	if rem := result.HistoryRetryRemaining(now); rem < time.Second {
		t.Fatalf("history retry remaining = %v, want refreshed >= 1s", rem)
	}
}

func TestRunnerIdleCompactionNoPendingWorkSkipsRetryDeadline(t *testing.T) {
	dir := t.TempDir()
	// Single already-compacted segment with no routing or event-log debt.
	seg := writeCompactionStateDomainChangeSegment(t, dir, 1, 4,
		binaryStateDomainChange(1, 1, 1, "a"),
		binaryStateDomainChange(4, 4, 1, "b"),
	)
	setCompactionRefAggregationSteps(seg, 4)
	if err := PublishManifest(dir, NewManifest(1, 4, seg)); err != nil {
		t.Fatal(err)
	}

	gate := maintenance.NewHeavyWorkGate()
	r := NewRunner(&priorityCompactionTestChain{idle: true}, Config{
		Enabled:            true,
		Dir:                dir,
		HistoryDataset:     SegmentDatasetStateDomainChange,
		HistoryCatchupMode: HistoryCatchupThroughput,
		CompactMaxSteps:    1024,
		HeavyWorkGate:      gate,
		MetricsNamespace:   "test/" + t.Name(),
	})
	t.Cleanup(r.cancel)

	release, admitted := gate.TryAcquire()
	if !admitted {
		t.Fatal("could not reserve shared gate")
	}
	defer release()

	deferred, err := r.compactHistory(context.Background(), false)
	if err != nil {
		t.Fatalf("compactHistory: %v", err)
	}
	if !deferred.Deferred || deferred.DeferReason != "heavy-work-gate" {
		t.Fatalf("deferred = %+v, want heavy-work-gate", deferred)
	}
	if r.compactionBudget.pending {
		t.Fatal("pending armed with no idle compaction, routing, or event-log work")
	}
	if !deferred.RetryDeadline.IsZero() {
		t.Fatalf("unexpected retry deadline %v when no idle compaction work exists", deferred.RetryDeadline)
	}
}

func TestRunnerIdleCompactionPendingDetectsRoutingTailGapAndRespectsSystemBackoff(t *testing.T) {
	dir := t.TempDir()
	// Single step=1024 segment: no history merge candidate, only routing coverage.
	seg := writeCompactionStateDomainChangeSegment(t, dir, 1, 10,
		binaryStateDomainChange(1, 1, 1, "a"),
		binaryStateDomainChange(10, 10, 1, "b"),
	)
	setCompactionRefAggregationSteps(seg, 1024)
	fakeHash := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	routeCovered := []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSmallSystemHistoryRouting, FromTxNum: 1, ToTxNum: 10, Size: 1, Checksum: fakeHash, Path: "history/small.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: 1, ToTxNum: 10, Size: 1, Checksum: fakeHash, Path: "history/meta.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccountHistoryRouting, FromTxNum: 1, ToTxNum: 10, Size: 1, Checksum: fakeHash, LookupRoot: fakeHash, Path: "history/acct.route"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentSystemHistoryRouting, FromTxNum: 1, ToTxNum: 5, Size: 1, Checksum: fakeHash, Path: "history/sys.route"},
	}
	manifest := NewManifest(1, 10, append(append([]SegmentRef(nil), seg...), routeCovered...))

	now := time.Now()
	// System routing is behind (5 < 10), so without backoff it reports pending.
	if !hasPotentialIdleHistoryRouting(manifest, now, time.Time{}) {
		t.Fatal("expected pending routing when system routing is behind")
	}
	// When system routing is in backoff and all other families cover 10, report false.
	if hasPotentialIdleHistoryRouting(manifest, now, now.Add(time.Minute)) {
		t.Fatal("system routing backoff should not trigger pending routing when other families are caught up")
	}

	// Trailing account routing behind history maxToTx must arm pending even with
	// system routing in backoff and zero merge candidates.
	manifest.Segments[len(manifest.Segments)-2].ToTxNum = 8
	if !hasPotentialIdleHistoryRouting(manifest, now, now.Add(time.Minute)) {
		t.Fatal("expected pending routing when account routing lags history frontier")
	}

	if err := PublishManifest(dir, manifest); err != nil {
		t.Fatal(err)
	}
	gate := maintenance.NewHeavyWorkGate()
	r := NewRunner(&priorityCompactionTestChain{idle: true}, Config{
		Enabled:            true,
		Dir:                dir,
		HistoryDataset:     SegmentDatasetStateDomainChange,
		HistoryCatchupMode: HistoryCatchupThroughput,
		CompactMaxSteps:    1024,
		HeavyWorkGate:      gate,
		MetricsNamespace:   "test/" + t.Name(),
	})
	t.Cleanup(r.cancel)
	r.compactionBudget.systemRouting.notBefore = now.Add(time.Minute)

	release, ok := gate.TryAcquire()
	if !ok {
		t.Fatal("could not reserve gate")
	}
	defer release()

	deferred, err := r.compactHistory(context.Background(), false)
	if err != nil {
		t.Fatalf("compactHistory: %v", err)
	}
	if !r.compactionBudget.pending || deferred.RetryDeadline.IsZero() {
		t.Fatalf("expected pending routing to arm retry: pending=%v result=%+v", r.compactionBudget.pending, deferred)
	}
}

func TestRunnerSteadyBatchCoalescingUnblocksIdleStage2Compaction(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	owner := coldBuilderOwner(0x88)

	// Pre-publish blocks 1..4 as two contiguous step=2 cold segments so Stage-2
	// compaction has immediate idle work to perform.
	for b := uint64(1); b <= 4; b++ {
		writeColdBuilderChange(t, db, owner, b, b, fmt.Sprintf("v-%d", b))
		writeColdBuilderCanonicalBlock(t, db, b)
	}
	block4Hash := writeColdBuilderCanonicalBlock(t, db, 4)
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 4, block4Hash); err != nil {
		t.Fatal(err)
	}
	segA := writeCompactionStateDomainChangeSegment(t, dir, 1, 2,
		binaryStateDomainChange(1, 1, 1, "v-1"),
		binaryStateDomainChange(2, 2, 1, "v-2"),
	)
	setCompactionRefAggregationSteps(segA, 2)
	segB := writeCompactionStateDomainChangeSegment(t, dir, 3, 4,
		binaryStateDomainChange(3, 3, 1, "v-3"),
		binaryStateDomainChange(4, 4, 1, "v-4"),
	)
	setCompactionRefAggregationSteps(segB, 2)
	if err := PublishManifest(dir, NewManifest(1, 4, append(append([]SegmentRef(nil), segA...), segB...))); err != nil {
		t.Fatal(err)
	}

	// Add 3 newly solidified hot blocks (5..7): below MinSteadyBatchBlocks=6 and
	// MinSteadyBatchTxNums=10.
	for b := uint64(5); b <= 7; b++ {
		writeColdBuilderChange(t, db, owner, b, b, fmt.Sprintf("v-%d", b))
		writeColdBuilderCanonicalBlock(t, db, b)
	}

	pressured := false
	chain := &coldBuilderChain{db: db, solidified: 8}
	gate := maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
	r := NewRunner(chain, Config{
		Dir:                      dir,
		Enabled:                  true,
		Interval:                 time.Hour,
		HistoryWindow:            1,
		MinSteadyBatchBlocks:     6,
		MinSteadyBatchTxNums:     10,
		HistoryCatchupMode:       HistoryCatchupThroughput,
		CompactMaxSteps:          1024,
		CatchupHeavyWorkCooldown: 5 * time.Millisecond,
		HeavyWorkGate:            gate,
		HistoryPressureHotBytes:  100,
		HistoryPressureProbe: func(context.Context) (HistoryPressure, error) {
			if pressured {
				return HistoryPressure{HotHistoryBytes: 200, HotHistoryBytesAvailable: true}, nil
			}
			return HistoryPressure{HotHistoryBytes: 10, HotHistoryBytesAvailable: true}, nil
		},
		MetricsNamespace: "test/" + t.Name(),
	})
	t.Cleanup(r.cancel)

	// Pass 1: 3 ready blocks are coalesced; HeavyWorkGate stays free for Stage-2
	// compaction in the very same pass (busy=false, merges step=2+2 -> step=4).
	res, err := r.OnePass()
	if err != nil {
		t.Fatalf("coalesced pass: %v", err)
	}
	if res.Built || res.HistoryBuildAttempted || res.HistoryDeferred || !res.HistorySteadyCoalesced {
		t.Fatalf("expected steady coalescing without build/defer, got %+v", res)
	}
	if !res.Compaction.Merged || res.Compaction.AggregationSteps != 4 {
		t.Fatalf("expected immediate Stage-2 idle compaction during coalesced pass, got %+v", res.Compaction)
	}
	if res.Compaction.RetryDeadline.IsZero() {
		t.Fatalf("expected idle drain follow-up retry deadline after compaction, got %+v", res.Compaction)
	}

	// Wait for the short 5ms idle compaction cooldown.
	time.Sleep(10 * time.Millisecond)

	// Pass 2: Reach MinSteadyBatchBlocks=6 by adding blocks 8..10 (blocks 5..10 = 6 blocks).
	for b := uint64(8); b <= 10; b++ {
		writeColdBuilderChange(t, db, owner, b, b, fmt.Sprintf("v-%d", b))
		writeColdBuilderCanonicalBlock(t, db, b)
	}
	chain.solidified = 11
	res, err = r.OnePass()
	if err != nil {
		t.Fatalf("steady threshold pass: %v", err)
	}
	if !res.Built || res.HistorySteadyCoalesced || res.FromBlock != 5 || res.ToBlock != 10 {
		t.Fatalf("expected steady batch [5..10] publication once threshold met, got %+v", res)
	}

	// Pass 3: Add 2 blocks (11..12, below MinSteadyBatchBlocks=6) under storage
	// pressure; pressure must bypass steady coalescing immediately.
	for b := uint64(11); b <= 12; b++ {
		writeColdBuilderChange(t, db, owner, b, b, fmt.Sprintf("v-%d", b))
		writeColdBuilderCanonicalBlock(t, db, b)
	}
	chain.solidified = 13
	pressured = true
	// Reset gate cooldown for deterministic test without sleeping 15s.
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	res, err = r.OnePass()
	if err != nil {
		t.Fatalf("pressured bypass pass: %v", err)
	}
	if !res.Built || res.HistorySteadyCoalesced || res.FromBlock != 11 || res.ToBlock != 12 {
		t.Fatalf("expected storage pressure to bypass steady coalescing for [11..12], got %+v", res)
	}

	// Pass 4: Add 1 block (13) with sync active; active sync must bypass steady
	// coalescing so catch-up/sync logic controls admission directly.
	pressured = false
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	writeColdBuilderChange(t, db, owner, 13, 13, "v-13")
	writeColdBuilderCanonicalBlock(t, db, 13)
	chain.solidified = 14
	chain.syncRemainingOK = true
	chain.syncRemaining = 2
	res, err = r.OnePass()
	if err != nil {
		t.Fatalf("sync bypass pass: %v", err)
	}
	if !res.Built || res.HistorySteadyCoalesced || res.FromBlock != 13 || res.ToBlock != 13 {
		t.Fatalf("expected active sync to bypass steady coalescing for [13..13], got %+v", res)
	}

	// Pass 5: Add a dense block (14) whose txNum span reaches MinSteadyBatchTxNums=10
	// even though readyBlocks=1 < MinSteadyBatchBlocks=6; tx volume triggers publish.
	chain.syncRemainingOK = false
	chain.syncRemaining = 0
	r.historyNotBefore.Store(0)
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	block14Hash := writeColdBuilderCanonicalBlock(t, db, 14)
	if err := rawdb.WriteStateTxRange(db, 14, block14Hash, 14, 24); err != nil {
		t.Fatal(err)
	}
	var changes []*rawdb.StateDomainChange
	for tx := uint64(14); tx <= 24; tx++ {
		changes = append(changes, &rawdb.StateDomainChange{
			BlockNum:   14,
			BlockHash:  block14Hash,
			TxNum:      tx,
			Seq:        tx - 14 + 1,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Domain:     kvdomains.SystemReward,
			Key:        []byte(fmt.Sprintf("k-%d", tx)),
			PrevExists: true,
			Prev:       []byte(fmt.Sprintf("tx-%d", tx)),
		})
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, changes); err != nil {
		t.Fatal(err)
	}
	chain.solidified = 15
	res, err = r.OnePass()
	if err != nil {
		t.Fatalf("tx-volume trigger pass: %v", err)
	}
	if !res.Built || res.HistorySteadyCoalesced || res.FromBlock != 14 || res.ToBlock != 14 {
		t.Fatalf("expected tx-volume threshold to trigger steady publication for [14..14], got %+v", res)
	}
}
