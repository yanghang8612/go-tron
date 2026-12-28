package snapshots

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func seedIndependentFrontierBlocksAndHistory(t *testing.T, db *rawdb.ChainDB, from, to uint64) {
	t.Helper()
	owner := coldBuilderOwner(0x71)
	for n := from; n <= to; n++ {
		block, infos := coldBuilderEventLogBlock(t, n, []*corepb.TransactionInfo_Log{
			{Address: eventLogTestAddress(0x72), Data: []byte{byte(n), byte(n >> 8)}},
		})
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock(%d): %v", n, err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, n, infos); err != nil {
			t.Fatalf("WriteTransactionInfosByBlock(%d): %v", n, err)
		}
		writeColdBuilderChange(t, db, owner, n, n, string([]byte{'h', byte('0' + (n % 10))}))
	}
	h, ok, err := rawdb.ReadBlockHashByNumberStrict(db, to)
	if err != nil || !ok {
		t.Fatalf("ReadBlockHashByNumberStrict(%d): ok=%v err=%v", to, ok, err)
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, to, h); err != nil {
		t.Fatalf("WriteStageProgressWithHash(%d): %v", to, err)
	}
}

func TestIndependentFrontierParallelBuildsDisjointHistoryAndEventLog(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(oldProcs)

	db := rawdb.NewMemoryChainDB()
	seedIndependentFrontierBlocksAndHistory(t, db, 1, 20)

	chain := &coldBuilderChain{db: db, solidified: 20, syncRemaining: 1000, syncRemainingOK: true}
	var eventTarget uint64 = 4
	dir := t.TempDir()
	// Cold throughput start scales initial BatchBlocks/SyncEventLogCatchupBlocks
	// by 1/4, so BatchBlocks=12 -> 3 history blocks [1..3] and
	// SyncEventLogCatchupBlocks=16 -> 4 event blocks [1..4] on pass 1.
	r := NewRunner(chain, Config{
		Dir:                              dir,
		Enabled:                          true,
		HistoryWindow:                    2,
		BatchBlocks:                      12,
		BatchTxNums:                      12,
		MetricsNamespace:                 "test/independent-frontier-parallel/",
		HistoryCatchupMode:               HistoryCatchupThroughput,
		BuildEventLogs:                   true,
		DeferDerivedSidecarsWhileSyncing: true,
		DeferLatestBuildWhileSyncing:     true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        16,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return eventTarget, true, false },
		HeavyWorkGate:                    maintenance.NewHeavyWorkGate(),
		HistoryLoadProbe:                 func() maintenance.StoragePressure { return healthyHistoryLoad(time.Now()) },
		ParallelHistoryEventReady:        func() bool { return true },
	})
	t.Cleanup(r.cancel)
	r.historyLoad.level, r.historyLoad.good = 3, 3
	r.historyLoad.sample = healthyHistoryLoad(time.Now())

	// First pass: history has [1..3] (starting from 0, manifest == nil) and
	// independent event-log target is [1..4] (disjoint end!). Note adaptiveEventBatchLimit
	// caps by BatchBlocks/4 = 3 on cold start, so set eventTarget = 3 for handoff on pass 1
	// while history takes BatchTxNums = 8 -> 2 blocks [1..2] (disjoint!).
	eventTarget = 3
	r.cfg.BatchTxNums = 8
	p1, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if !p1.Built || !p1.EventLogBuilt || !p1.HistoryEventParallel || !p1.EventLogFreezerHandoff {
		t.Fatalf("pass 1 = %+v, want Built+EventLogBuilt+HistoryEventParallel+EventLogFreezerHandoff", p1)
	}
	if p1.FromBlock != 1 || p1.ToBlock != 2 || p1.PublishedBlock != 2 {
		t.Fatalf("pass 1 history range = [%d,%d] published=%d, want [1,2]/2", p1.FromBlock, p1.ToBlock, p1.PublishedBlock)
	}
	if evBlock, ok, err := rawdb.ReadVerifiedStageProgressBlock(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || evBlock != 3 {
		t.Fatalf("StageSnapshotEventLogBuild after pass 1 = %d/%v/%v, want 3/true/nil", evBlock, ok, err)
	}
	if snapBlock, ok, err := rawdb.ReadVerifiedStageProgressBlock(db, rawdb.StageSnapshotBuild); err != nil || !ok || snapBlock != 2 {
		t.Fatalf("StageSnapshotBuild after pass 1 = %d/%v/%v, want 2/true/nil", snapBlock, ok, err)
	}
	// Verify state-history density accounting isolated history bytes from the
	// co-published independent event-log refs.
	if r.historyLoad.history.bytes == 0 || r.historyLoad.history.bytes >= segmentRefsSize(p1.Segments) {
		t.Fatalf("independent parallel history density sample charged event bytes: history=%+v totalSegBytes=%d",
			r.historyLoad.history, segmentRefsSize(p1.Segments))
	}
	if r.historyLoad.history.bytes+r.historyLoad.event.bytes != segmentRefsSize(p1.Segments) {
		t.Fatalf("history (%d) + event (%d) bytes != total segments bytes (%d)",
			r.historyLoad.history.bytes, r.historyLoad.event.bytes, segmentRefsSize(p1.Segments))
	}

	// Second pass: advance event target to 16 (disjoint from history starting at 3)
	// so event builds [4..6] while history builds [3..4] in parallel!
	eventTarget = 16
	r.historyNotBefore.Store(0)
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	p2, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if !p2.Built || !p2.EventLogBuilt || !p2.HistoryEventParallel || p2.EventLogFreezerHandoff {
		t.Fatalf("pass 2 = %+v, want Built+EventLogBuilt+HistoryEventParallel without handoff", p2)
	}
	if p2.FromBlock != 3 || p2.ToBlock < 4 {
		t.Fatalf("pass 2 history range = [%d,%d], want from=3 to>=4", p2.FromBlock, p2.ToBlock)
	}
	evBlock2, ok, err := rawdb.ReadVerifiedStageProgressBlock(db, rawdb.StageSnapshotEventLogBuild)
	if err != nil || !ok || evBlock2 <= 3 || evBlock2 >= 16 {
		t.Fatalf("StageSnapshotEventLogBuild after pass 2 = %d/%v/%v, want in (3,16)", evBlock2, ok, err)
	}
	if r.historyEventMetrics.builds.Snapshot().Count() != 2 {
		t.Fatalf("parallel builds counter = %d, want 2", r.historyEventMetrics.builds.Snapshot().Count())
	}
}

func TestIndependentFrontierParallelFallsBackImmediatelyWhenHistoryNotReady(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(oldProcs)

	db := rawdb.NewMemoryChainDB()
	for n := uint64(1); n <= 4; n++ {
		block, infos := coldBuilderEventLogBlock(t, n, []*corepb.TransactionInfo_Log{
			{Address: eventLogTestAddress(0x73), Data: []byte{byte(n)}},
		})
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, n, infos); err != nil {
			t.Fatal(err)
		}
	}
	h, _, _ := rawdb.ReadBlockHashByNumberStrict(db, 4)
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 4, h); err != nil {
		t.Fatal(err)
	}

	// HistoryWindow=100 > solidified=4 so history has zero ready blocks.
	// Even with ParallelHistoryEventReady=true, pass 1 must fall back in-pass
	// to sync-critical event-log catch-up without wasting a turn.
	chain := &coldBuilderChain{db: db, solidified: 4, syncRemaining: 1000, syncRemainingOK: true}
	r := NewRunner(chain, Config{
		Dir:                              t.TempDir(),
		Enabled:                          true,
		HistoryWindow:                    100,
		BatchBlocks:                      16,
		HistoryCatchupMode:               HistoryCatchupThroughput,
		BuildEventLogs:                   true,
		DeferDerivedSidecarsWhileSyncing: true,
		DeferLatestBuildWhileSyncing:     true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        16,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return 4, true, false },
		HeavyWorkGate:                    maintenance.NewHeavyWorkGate(),
		HistoryLoadProbe:                 func() maintenance.StoragePressure { return healthyHistoryLoad(time.Now()) },
		ParallelHistoryEventReady:        func() bool { return true },
	})
	t.Cleanup(r.cancel)
	r.historyLoad.level, r.historyLoad.good = 3, 3
	r.historyLoad.sample = healthyHistoryLoad(time.Now())

	p1, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if p1.Built || !p1.EventLogBuilt || !p1.DerivedSidecarCatchup || !p1.EventLogFreezerHandoff {
		t.Fatalf("early-sync fallback pass = %+v, want event-only handoff", p1)
	}
}

type parallelAnchorMutatingChain struct {
	*coldBuilderChain
	target uint64
	calls  int
}

func (c *parallelAnchorMutatingChain) CanonicalBlockHashStrict(n uint64) (common.Hash, bool, error) {
	if n == c.target {
		c.calls++
		if c.calls > 1 {
			return common.Hash{0xde, 0xad}, true, nil
		}
	}
	return c.coldBuilderChain.CanonicalBlockHashStrict(n)
}

func TestIndependentFrontierParallelReorgFailsAtomicallyWithoutPublishing(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(oldProcs)

	db := rawdb.NewMemoryChainDB()
	seedIndependentFrontierBlocksAndHistory(t, db, 1, 10)
	chain := &coldBuilderChain{db: db, solidified: 10, syncRemaining: 1000, syncRemainingOK: true}
	dir := t.TempDir()
	// BatchBlocks=20 -> cold throughput starts at 20/4=5 for event-log [1..5],
	// while BatchTxNums=16 -> 16/4=4 for state-history [1..4] (disjoint end!).
	// Mutating CanonicalBlockHashStrict(5) on call #2 triggers verifyIndependentEventSource
	// right after buildHistoryEventFiles joins and BEFORE manifest publication.
	r := NewRunner(&parallelAnchorMutatingChain{coldBuilderChain: chain, target: 5}, Config{
		Dir:                              dir,
		Enabled:                          true,
		HistoryWindow:                    2,
		BatchBlocks:                      20,
		BatchTxNums:                      16,
		HistoryCatchupMode:               HistoryCatchupThroughput,
		BuildEventLogs:                   true,
		DeferDerivedSidecarsWhileSyncing: true,
		DeferLatestBuildWhileSyncing:     true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        20,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return 5, true, false },
		HeavyWorkGate:                    maintenance.NewHeavyWorkGate(),
		HistoryLoadProbe:                 func() maintenance.StoragePressure { return healthyHistoryLoad(time.Now()) },
		ParallelHistoryEventReady:        func() bool { return true },
	})
	t.Cleanup(r.cancel)
	r.historyLoad.level, r.historyLoad.good = 3, 3
	r.historyLoad.sample = healthyHistoryLoad(time.Now())

	res, err := r.OnePass()
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("expected canonical anchor changed error, got res=%+v err=%v", res, err)
	}
	if res.Built || res.EventLogBuilt || res.EventLogFreezerHandoff {
		t.Fatalf("reorged parallel pass reported publication/handoff: %+v", res)
	}
	if _, statErr := os.Stat(filepath.Join(dir, ManifestFile)); !os.IsNotExist(statErr) {
		t.Fatalf("reorged parallel pass published manifest.json: statErr=%v", statErr)
	}
	if _, ok, _ := rawdb.ReadStageProgress(db, rawdb.StageSnapshotBuild); ok {
		t.Fatal("reorged parallel pass advanced StageSnapshotBuild")
	}
	if _, ok, _ := rawdb.ReadStageProgress(db, rawdb.StageSnapshotEventLogBuild); ok {
		t.Fatal("reorged parallel pass advanced StageSnapshotEventLogBuild")
	}
}

func TestIndependentFrontierParallelIsolatesHistoryDensityDuration(t *testing.T) {
	// Independent event-log taking 7s alongside 1s state-history must NOT charge
	// the 6s excess event-only wait tail into state-history density work.
	res := &PassResult{
		Built:                       true,
		EventLogBuilt:               true,
		HistoryEventParallel:        true,
		historyIndependentEventPair: true,
		HistoryDuration:             1 * time.Second,
		EventLogDuration:            7 * time.Second,
		HistoryMetadataDuration:     100 * time.Millisecond,
		BuildDuration:               7200 * time.Millisecond,
	}
	work, meta, measurement := historyDensityWork(res)
	if measurement != 1 || meta != 100*time.Millisecond {
		t.Fatalf("historyDensityWork meta=%v measurement=%d, want 100ms / 1", meta, measurement)
	}
	want := 1100 * time.Millisecond
	if work != want {
		t.Fatalf("historyDensityWork = %v, want %v (excess 6s event wait excluded)", work, want)
	}
}

func TestIndependentFrontierBalancedRateLimitFallsBackToEventLog(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	seedIndependentFrontierBlocksAndHistory(t, db, 1, 20)

	chain := &coldBuilderChain{db: db, solidified: 20, syncRemaining: 1000, syncRemainingOK: true}
	r := NewRunner(chain, Config{
		Dir:                              t.TempDir(),
		Enabled:                          true,
		HistoryWindow:                    2,
		BatchBlocks:                      3,
		BatchTxNums:                      3,
		CatchupBuildMinInterval:          time.Hour,
		HistoryCatchupMode:               HistoryCatchupBalanced,
		BuildEventLogs:                   true,
		DeferDerivedSidecarsWhileSyncing: true,
		DeferLatestBuildWhileSyncing:     true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        2,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return 18, true, false },
	})
	t.Cleanup(r.cancel)
	// Simulate a recent history build so CatchupBuildMinInterval rate-limits history.
	r.lastHistoryBuildAt.Store(time.Now().UnixNano())
	r.consecutiveSyncEventOnlyPasses = maxConsecutiveSyncEventOnlyPasses

	// Even with preferHistoryTurn=true, history's balanced-mode CatchupBuildMinInterval
	// must NOT starve sync-critical event-log catch-up: pass falls back in-pass,
	// persists probed watermarks, and resets consecutiveSyncEventOnlyPasses to 1.
	p, err := r.OnePass()
	if err != nil {
		t.Fatalf("balanced rate-limited fallback pass: %v", err)
	}
	if p.Built || !p.EventLogBuilt || !p.DerivedSidecarCatchup {
		t.Fatalf("pass = %+v, want event-log fallback build", p)
	}
	if r.consecutiveSyncEventOnlyPasses != 1 {
		t.Fatalf("consecutiveSyncEventOnlyPasses = %d, want 1", r.consecutiveSyncEventOnlyPasses)
	}
	if r.lastSolidified.Load() != 20 {
		t.Fatalf("probed lastSolidified = %d, want 20", r.lastSolidified.Load())
	}
}

func TestIndependentFrontierYieldNextPassPreservedAcrossCooldownDeferral(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(oldProcs)

	db := rawdb.NewMemoryChainDB()
	seedIndependentFrontierBlocksAndHistory(t, db, 1, 20)

	chain := &coldBuilderChain{db: db, solidified: 20, syncRemaining: 1000, syncRemainingOK: true}
	r := NewRunner(chain, Config{
		Dir:                              t.TempDir(),
		Enabled:                          true,
		HistoryWindow:                    2,
		BatchBlocks:                      12,
		BatchTxNums:                      12,
		HistoryCatchupMode:               HistoryCatchupThroughput,
		BuildEventLogs:                   true,
		DeferDerivedSidecarsWhileSyncing: true,
		DeferLatestBuildWhileSyncing:     true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        12,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return 18, true, false },
		HeavyWorkGate:                    maintenance.NewHeavyWorkGate(),
		HistoryLoadProbe:                 func() maintenance.StoragePressure { return healthyHistoryLoad(time.Now()) },
		ParallelHistoryEventReady:        func() bool { return true },
	})
	t.Cleanup(r.cancel)
	r.historyLoad.level, r.historyLoad.good = 3, 3
	r.historyLoad.sample = healthyHistoryLoad(time.Now())

	// Arm yieldNextPassToSyncEvent while historyNotBefore blocks admission.
	r.yieldNextPassToSyncEvent = true
	r.historyNotBefore.Store(time.Now().Add(time.Minute).UnixNano())

	deferred, err := r.OnePass()
	if err != nil {
		t.Fatalf("deferred pass: %v", err)
	}
	if deferred.Built || deferred.EventLogBuilt || !deferred.HistoryRateLimited {
		t.Fatalf("expected rate-limited deferral, got %+v", deferred)
	}
	if !r.yieldNextPassToSyncEvent {
		t.Fatal("yieldNextPassToSyncEvent was prematurely cleared by a cooldown deferral")
	}

	// Once cooldown and gate deferral expire, the promised event-only turn must
	// execute and clear the flag.
	r.historyNotBefore.Store(0)
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	admitted, err := r.OnePass()
	if err != nil {
		t.Fatalf("admitted pass: %v", err)
	}
	if admitted.Built || !admitted.EventLogBuilt || !admitted.DerivedSidecarCatchup {
		t.Fatalf("promised event turn did not execute after cooldown: %+v", admitted)
	}
	if r.yieldNextPassToSyncEvent {
		t.Fatal("yieldNextPassToSyncEvent was not cleared after event admission")
	}
}

func TestIndependentFrontierSerialFairnessPreventsHistoryStarvation(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	seedIndependentFrontierBlocksAndHistory(t, db, 1, 20)

	chain := &coldBuilderChain{db: db, solidified: 20, syncRemaining: 1000, syncRemainingOK: true}
	r := NewRunner(chain, Config{
		Dir:                              t.TempDir(),
		Enabled:                          true,
		HistoryWindow:                    2,
		BatchBlocks:                      3,
		BatchTxNums:                      3,
		HistoryCatchupMode:               HistoryCatchupBalanced,
		BuildEventLogs:                   true,
		DeferDerivedSidecarsWhileSyncing: true,
		DeferLatestBuildWhileSyncing:     true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        2,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return 18, true, false },
		// ParallelHistoryEventReady intentionally nil => serial mode.
	})
	t.Cleanup(r.cancel)

	// Pass 1 & Pass 2: event-log gets first admission (maxConsecutiveSyncEventOnlyPasses = 2).
	for pass := 1; pass <= 2; pass++ {
		p, err := r.OnePass()
		if err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if p.Built || !p.EventLogBuilt || !p.DerivedSidecarCatchup {
			t.Fatalf("pass %d = %+v, want event-only catchup", pass, p)
		}
	}
	// Pass 3: fairness alternation MUST yield a turn to cold history instead
	// of letting event-log monopolize all 9 consecutive batches!
	p3, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if !p3.Built || p3.EventLogBuilt {
		t.Fatalf("pass 3 = %+v, want fair history build turn", p3)
	}
	// Pass 4: event-log resumes cleanly (history does not starve event-log either).
	p4, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 4: %v", err)
	}
	if p4.Built || !p4.EventLogBuilt || !p4.DerivedSidecarCatchup {
		t.Fatalf("pass 4 = %+v, want event-log to resume after history turn", p4)
	}
}

func TestSyncEventLogWorkersScaling(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(8)
	defer runtime.GOMAXPROCS(oldProcs)

	now := time.Now()
	r := parallelHistoryEventRunner(&coldBuilderChain{syncRemainingOK: true, syncRemaining: 1000}, t.TempDir(), 8, 4)
	if got := r.syncEventLogWorkers(now); got != min(eventLogPayloadWorkers(), 4) {
		t.Fatalf("healthy syncEventLogWorkers = %d, want %d", got, min(eventLogPayloadWorkers(), 4))
	}

	r.historyLoad.sample.DeviceAwait = 3 * time.Millisecond
	if got := r.syncEventLogWorkers(now); got != min(eventLogPayloadWorkers(), 2) {
		t.Fatalf("pressured syncEventLogWorkers = %d, want %d", got, min(eventLogPayloadWorkers(), 2))
	}

	r.historyLoad.sample.DeviceAwait = time.Millisecond
	r.cfg.ParallelHistoryEventReady = nil
	if got := r.syncEventLogWorkers(now); got != min(eventLogPayloadWorkers(), 2) {
		t.Fatalf("nil-probe syncEventLogWorkers = %d, want %d", got, min(eventLogPayloadWorkers(), 2))
	}

	r.cfg.ParallelHistoryEventReady = func() bool { return true }
	runtime.GOMAXPROCS(4)
	if got := r.syncEventLogWorkers(now); got != min(eventLogPayloadWorkers(), 2) {
		t.Fatalf("small-cpu syncEventLogWorkers = %d, want %d", got, min(eventLogPayloadWorkers(), 2))
	}
}
