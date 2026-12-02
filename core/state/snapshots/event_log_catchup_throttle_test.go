package snapshots

import (
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestSyncEventLogMinUncappedBlocksScaling(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		sync bool
		want uint64
	}{
		{
			name: "production-65k-throughput-syncing",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupThroughput,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   65_536,
			},
			sync: true,
			want: 4_096,
		},
		{
			name: "small-test-catchup-blocks-unthrottled",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupThroughput,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   64,
			},
			sync: true,
			want: 0,
		},
		{
			name: "explicit-override",
			cfg: Config{
				HistoryCatchupMode:            HistoryCatchupThroughput,
				BuildEventLogs:                true,
				BuildEventLogsWhileSyncing:    true,
				EventLogIndependentFrontier:   true,
				SyncEventLogCatchupBlocks:     65_536,
				SyncEventLogMinUncappedBlocks: 256,
			},
			sync: true,
			want: 256,
		},
		{
			name: "idle-keeps-throttle",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupThroughput,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   65_536,
			},
			sync: false,
			want: 4_096,
		},
		{
			name: "balanced-syncing-keeps-throttle",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupBalanced,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   65_536,
			},
			sync: true,
			want: 4_096,
		},
		{
			name: "balanced-idle-keeps-throttle",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupBalanced,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   65_536,
			},
			sync: false,
			want: 4_096,
		},
		{
			name: "non-independent-frontier-disables-throttle",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupThroughput,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: false,
				SyncEventLogCatchupBlocks:   65_536,
			},
			sync: true,
			want: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chain := &coldBuilderChain{
				db:              rawdb.NewMemoryChainDB(),
				syncRemaining:   1000,
				syncRemainingOK: tc.sync,
			}
			r := NewRunner(chain, tc.cfg)
			t.Cleanup(r.cancel)
			if got := r.syncEventLogMinUncappedBlocks(); got != tc.want {
				t.Fatalf("syncEventLogMinUncappedBlocks() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestSyncEventLogUncappedThrottlePreservesFreezerHandoffWhenSyncingAndIdle(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	writeTip := func(upTo uint64) {
		for n := uint64(1); n <= upTo; n++ {
			if _, ok, _ := rawdb.ReadBlockHashByNumberStrict(db, n); ok {
				continue
			}
			block, infos := coldBuilderEventLogBlock(t, n, []*corepb.TransactionInfo_Log{
				{Address: eventLogTestAddress(0x52), Data: []byte{byte(n)}},
			})
			if err := rawdb.WriteBlock(db, block); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteTransactionInfosByBlock(db, n, infos); err != nil {
				t.Fatal(err)
			}
		}
		h, ok, err := rawdb.ReadBlockHashByNumberStrict(db, upTo)
		if err != nil || !ok {
			t.Fatalf("ReadBlockHashByNumberStrict(%d): ok=%v err=%v", upTo, ok, err)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, upTo, h); err != nil {
			t.Fatal(err)
		}
	}

	writeTip(3)
	chain := &coldBuilderChain{db: db, solidified: 3, syncRemaining: 1000, syncRemainingOK: true}
	var target uint64 = 8
	r := NewRunner(chain, Config{
		Dir:                              t.TempDir(),
		Enabled:                          true,
		HistoryWindow:                    100,
		HistoryCatchupMode:               HistoryCatchupThroughput,
		BuildEventLogs:                   true,
		EventLogVersion:                  EventLogSegmentV5Version,
		DeferDerivedSidecarsWhileSyncing: true,
		DeferLatestBuildWhileSyncing:     true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        65_536,
		SyncEventLogMinUncappedBlocks:    4,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return target, true, false },
	})
	t.Cleanup(r.cancel)

	// Pass 1: cap=3 < target=8 (!eventTargetCapped), gap=3 < 4 => throttled.
	p1, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if p1.EventLogBuilt || p1.DerivedSidecarCatchup || p1.HistoryEventAttempted {
		t.Fatalf("expected uncapped sliver [1..3] to be throttled, got %+v", p1)
	}

	// Advance cap to 4 < target=8: gap=4 >= 4 => builds [1..4] without handoff.
	writeTip(4)
	chain.solidified = 4
	r.historyNotBefore.Store(0)
	p2, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if !p2.EventLogBuilt || p2.EventLogFreezerHandoff {
		t.Fatalf("expected [1..4] build without handoff, got %+v", p2)
	}
	if covered, ok := eventLogBuildBlockFromManifest(p2.Manifest); !ok || covered != 4 {
		t.Fatalf("covered after pass 2 = %d/%v, want 4/true", covered, ok)
	}

	// Advance cap to 6 < target=8: gap=2 < 4 => throttled.
	writeTip(6)
	chain.solidified = 6
	r.historyNotBefore.Store(0)
	p3, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if p3.EventLogBuilt || p3.DerivedSidecarCatchup || p3.HistoryEventAttempted {
		t.Fatalf("expected uncapped sliver [5..6] to be throttled, got %+v", p3)
	}

	// Lower target to 6 so cap >= target (eventTargetCapped == true):
	// small tail [5..6] builds immediately with EventLogFreezerHandoff!
	target = 6
	r.historyNotBefore.Store(0)
	p4, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 4: %v", err)
	}
	if !p4.EventLogBuilt || !p4.EventLogFreezerHandoff {
		t.Fatalf("expected capped tail [5..6] build + handoff, got %+v", p4)
	}
	if covered, ok := eventLogBuildBlockFromManifest(p4.Manifest); !ok || covered != 6 {
		t.Fatalf("covered after pass 4 = %d/%v, want 6/true", covered, ok)
	}

	// Advance cap to 7 with target=8 (gap=1 < 4, !eventTargetCapped):
	// throttled BOTH while syncing and after transitioning to idle so live
	// tip blocks do not publish tiny 1-block slivers every few seconds.
	writeTip(7)
	chain.solidified = 7
	target = 8
	r.historyNotBefore.Store(0)
	p5, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 5: %v", err)
	}
	if p5.EventLogBuilt || p5.DerivedSidecarCatchup || p5.HistoryEventAttempted {
		t.Fatalf("expected [7..7] throttled while syncing, got %+v", p5)
	}
	chain.syncRemainingOK = false
	r.historyNotBefore.Store(0)
	p6, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 6: %v", err)
	}
	if p6.EventLogBuilt || p6.DerivedSidecarCatchup || p6.HistoryEventAttempted {
		t.Fatalf("expected uncapped [7..7] to remain throttled while idle, got %+v", p6)
	}

	// Lower target to 7 while idle (eventTargetCapped == true, freezer V2
	// segment boundary reached) => flushes [7..7] immediately with handoff.
	target = 7
	r.historyNotBefore.Store(0)
	p7, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 7: %v", err)
	}
	if !p7.EventLogBuilt || !p7.EventLogFreezerHandoff {
		t.Fatalf("expected idle capped tail [7..7] build + handoff, got %+v", p7)
	}
	if covered, ok := eventLogBuildBlockFromManifest(p7.Manifest); !ok || covered != 7 {
		t.Fatalf("covered after pass 7 = %d/%v, want 7/true", covered, ok)
	}

	// Advance cap by minUncapped (4) blocks to 11 with target=20 while idle =>
	// builds a single bounded [8..11] segment without handoff.
	writeTip(11)
	chain.solidified = 11
	target = 20
	r.historyNotBefore.Store(0)
	p8, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 8: %v", err)
	}
	if !p8.EventLogBuilt || p8.EventLogFreezerHandoff {
		t.Fatalf("expected idle [8..11] build without handoff, got %+v", p8)
	}
	if covered, ok := eventLogBuildBlockFromManifest(p8.Manifest); !ok || covered != 11 {
		t.Fatalf("covered after pass 8 = %d/%v, want 11/true", covered, ok)
	}
}

func TestIdleSidecarPreHistoryAdmissionDoesNotStarveHistoryBuild(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	owner := coldBuilderOwner(0x61)
	traceOwner := balanceTraceTestAddress(0x62)

	writeBlockAndHistory := func(from, to uint64) {
		for n := from; n <= to; n++ {
			block, infos := coldBuilderEventLogBlock(t, n, []*corepb.TransactionInfo_Log{
				{Address: eventLogTestAddress(0x63), Data: []byte{byte(n)}},
			})
			if err := rawdb.WriteBlock(db, block); err != nil {
				t.Fatalf("WriteBlock(%d): %v", n, err)
			}
			if err := rawdb.WriteTransactionInfosByBlock(db, n, infos); err != nil {
				t.Fatalf("WriteTransactionInfosByBlock(%d): %v", n, err)
			}
			trace := coldBuilderBlockBalanceTrace(block, int64(10_000+n))
			trace.TransactionBalanceTrace = []*contractpb.TransactionBalanceTrace{{
				Operation: []*contractpb.TransactionBalanceTrace_Operation{{
					OperationIdentifier: 0,
					Address:             traceOwner.Bytes(),
					Amount:              int64(100 + n),
				}},
			}}
			if err := rawdb.WriteBlockBalanceTrace(db, int64(n), trace); err != nil {
				t.Fatalf("WriteBlockBalanceTrace(%d): %v", n, err)
			}
			if err := rawdb.WriteAccountTrace(db, traceOwner.Bytes(), int64(n), int64(100+n)); err != nil {
				t.Fatalf("WriteAccountTrace(%d): %v", n, err)
			}
			writeColdBuilderChange(t, db, owner, n, n, string([]byte{'v', byte('0' + n)}))
		}
		h, ok, err := rawdb.ReadBlockHashByNumberStrict(db, to)
		if err != nil || !ok {
			t.Fatalf("ReadBlockHashByNumberStrict(%d): ok=%v err=%v", to, ok, err)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, to, h); err != nil {
			t.Fatalf("WriteStageProgressWithHash(%d): %v", to, err)
		}
	}

	// Build initial event-log coverage [1..6] while syncing (target=6).
	writeBlockAndHistory(1, 6)
	chain := &coldBuilderChain{db: db, solidified: 6, syncRemaining: 1000, syncRemainingOK: true}
	var target uint64 = 6
	dir := t.TempDir()
	r := NewRunner(chain, Config{
		Dir:                              dir,
		Enabled:                          true,
		HistoryWindow:                    1,
		BatchBlocks:                      2,
		HistoryCatchupMode:               HistoryCatchupBalanced,
		BuildBalanceTraces:               true,
		BuildSectionBlooms:               true,
		BuildEventLogs:                   true,
		EventLogVersion:                  EventLogSegmentV5Version,
		DeferDerivedSidecarsWhileSyncing: true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        65_536,
		SyncEventLogMinUncappedBlocks:    4,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return target, true, false },
	})
	t.Cleanup(r.cancel)

	p1, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 1 (sync event-log): %v", err)
	}
	if !p1.EventLogBuilt || !p1.EventLogFreezerHandoff || p1.Built {
		t.Fatalf("pass 1 = %+v, want sync-critical event-log [1..6] handoff", p1)
	}

	// Advance tip by 2 blocks (uncapped: target=20 > cap=8, gap=2 < 4) while
	// still syncing so history cuts [1..2] and defers balance-trace [1..2].
	writeBlockAndHistory(7, 8)
	chain.solidified = 8
	target = 20
	p2, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 2 (sync history cut): %v", err)
	}
	if !p2.Built || p2.PublishedBlock != 2 || p2.BalanceTraceBuilt || p2.EventLogBuilt {
		t.Fatalf("pass 2 = %+v, want history [1..2] with deferred balance trace and throttled event log", p2)
	}

	// Verify eventOnly planning explicitly skips optional balance-trace and
	// section-bloom gaps even when both have work below publishedBlock.
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	sectionEnd := uint64(rawdb.SectionBloomBlockPerSection) - 1
	eventOnlyPlan, err := r.derivedSidecarCatchupPlan(manifest, sectionEnd, true)
	if err != nil {
		t.Fatalf("derivedSidecarCatchupPlan(eventOnly=true): %v", err)
	}
	if eventOnlyPlan.balance != nil || eventOnlyPlan.section != nil || eventOnlyPlan.event != nil {
		t.Fatalf("eventOnly plan = %+v, want nil balance/section/throttled-event", eventOnlyPlan)
	}
	fullPlan, err := r.derivedSidecarCatchupPlan(manifest, sectionEnd, false)
	if err != nil {
		t.Fatalf("derivedSidecarCatchupPlan(eventOnly=false): %v", err)
	}
	if fullPlan.balance == nil || fullPlan.section == nil || fullPlan.event != nil {
		t.Fatalf("full plan = %+v, want non-nil balance+section and nil throttled-event", fullPlan)
	}

	// Transition to idle in balanced mode while both a deferred balance-trace
	// gap [1..2] and an uncapped 2-block event-log sliver [7..8] exist alongside
	// cold history debt [3..7]. Pre-history admission must NOT starve history.
	chain.syncRemainingOK = false
	for _, wantPublished := range []uint64{4, 6, 7} {
		p, err := r.OnePass()
		if err != nil {
			t.Fatalf("idle history catch-up (want %d): %v", wantPublished, err)
		}
		if !p.Built || p.PublishedBlock != wantPublished {
			t.Fatalf("idle history catch-up = %+v, want Built=true PublishedBlock=%d", p, wantPublished)
		}
		if p.DerivedSidecarCatchup || p.EventLogBuilt {
			t.Fatalf("idle history catch-up = %+v, want no pre-history sidecar preemption or event-log sliver", p)
		}
	}

	// Now history is caught up (publishedBlock == 7 == eligibleCutoff). The
	// post-history pass must backfill deferred balance-trace [1..2] without
	// publishing the uncapped [7..8] event-log sliver.
	pBackfill, err := r.OnePass()
	if err != nil {
		t.Fatalf("post-history sidecar backfill: %v", err)
	}
	if pBackfill.Built || !pBackfill.DerivedSidecarCatchup || !pBackfill.BalanceTraceBuilt || pBackfill.EventLogBuilt {
		t.Fatalf("post-history backfill = %+v, want balance-trace backfill only", pBackfill)
	}
	if pBackfill.DerivedSidecarsPending || pBackfill.NeedsCatchup() {
		t.Fatalf("post-history backfill = %+v, want no pending sidecars or catchup spin", pBackfill)
	}

	// Next pass must be completely idle (no 2-block event-log sliver loop).
	pIdle, err := r.OnePass()
	if err != nil {
		t.Fatalf("steady idle pass: %v", err)
	}
	if pIdle.Built || pIdle.DerivedSidecarCatchup || pIdle.EventLogBuilt || pIdle.NeedsCatchup() {
		t.Fatalf("steady idle pass = %+v, want idle with no sliver build", pIdle)
	}
	if covered, ok := eventLogBuildBlockFromManifest(pBackfill.Manifest); !ok || covered != 6 {
		t.Fatalf("event-log covered = %d/%v, want 6/true (uncapped [7..8] stayed throttled)", covered, ok)
	}
}
