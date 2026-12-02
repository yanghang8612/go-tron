package snapshots

import (
	"context"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core/maintenance"
)

func TestHistoryCPUBudgetRequiresFreshLowLatencyDevice(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*historyLoadState)
	}{
		{"missing engine", func(s *historyLoadState) { s.sample.Available = false }},
		{"stale engine", func(s *historyLoadState) { s.sample.SampledAt = time.Now().Add(-16 * time.Second) }},
		{"missing device", func(s *historyLoadState) { s.sample.DeviceAvailable = false }},
		{"stale device", func(s *historyLoadState) { s.sample.DeviceSampledAt = time.Now().Add(-16 * time.Second) }},
		{"future device", func(s *historyLoadState) { s.sample.DeviceSampledAt = time.Now().Add(2 * time.Second) }},
		{"latency", func(s *historyLoadState) { s.sample.DeviceAwait = 3 * time.Millisecond }},
		{"invalid latency", func(s *historyLoadState) { s.sample.DeviceAwait = -time.Nanosecond }},
		{"soft pressure", func(s *historyLoadState) { s.level = 1 }},
		{"hard pressure", func(s *historyLoadState) { s.hard = true }},
		{"fresh write stall", func(s *historyLoadState) { s.sample.WriteStalled = true }},
		{"fresh memtable pressure", func(s *historyLoadState) { s.sample.MemTableCount = 3 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := throughputFixture(t)
			r.historyLoad.level = 3
			r.historyLoad.sample = healthyHistoryLoad(time.Now())
			tc.change(&r.historyLoad)
			if r.historyLoad.cpuBurstReady(time.Now()) || r.historyLoad.dutyPPM() > 600_000 {
				t.Fatal("unobserved or pressured storage admitted CPU burst")
			}
			if got := r.throughputRecovery(time.Millisecond, false); got < 3*time.Second {
				t.Fatalf("conservative floor lost: %s", got)
			}
			if got := r.historyLeaseCooldown(); got != 3*time.Second {
				t.Fatalf("gate pause reduced without capacity: %s", got)
			}
		})
	}
}

func TestHistoryCPUBudgetKeepsRealWorkFailureAndExplicitPause(t *testing.T) {
	r := throughputFixture(t)
	r.historyLoad.sample = healthyHistoryLoad(time.Now())
	r.historyLoad.level = 2
	// A four-second complete batch used to receive eight seconds of rest.
	// The same measured work now receives one second while storage is healthy.
	if got := r.throughputRecovery(4*time.Second, false); got != time.Second {
		t.Fatalf("recovering storage throughput: %s", got)
	}
	r.historyLoad.level = 3
	if got := r.throughputRecovery(9*time.Second, false); got != time.Second {
		t.Fatalf("healthy storage throughput: %s", got)
	}
	if got := r.throughputRecovery(time.Millisecond, false); got != historyCPUBurstRecovery {
		t.Fatalf("parallel small job retains obsolete floor: %s", got)
	}
	if got := r.throughputRecovery(9*time.Hour, false); got != time.Hour {
		t.Fatalf("oversized complete block lost measured cost: %s", got)
	}
	if got := r.throughputRecovery(time.Millisecond, true); got < time.Minute {
		t.Fatalf("failure lost backoff: %s", got)
	}
	r.cfg.CatchupHeavyWorkCooldown = 10 * time.Second
	if r.historyLeaseCooldown() != 10*time.Second || r.throughputRecovery(time.Millisecond, false) != 10*time.Second {
		t.Fatal("explicit long operator pause was shortened")
	}
	r.cfg.HistoryCatchupMode = HistoryCatchupBalanced
	r.cfg.CatchupHeavyWorkCooldown = 3 * time.Second
	if r.historyLeaseCooldown() != 3*time.Second {
		t.Fatal("balanced mode gate policy changed")
	}
}

func TestHistoryCPUBudgetRealPublicationKeepsDeadlineAndGate(t *testing.T) {
	r := throughputFixture(t)
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
	r.cfg.HistoryLoadProbe = func() maintenance.StoragePressure { return healthyHistoryLoad(time.Now()) }
	r.historyLoad.level, r.historyLoad.good = 2, 2
	r.historyLoad.lastAccepted = time.Now().Add(-6 * time.Second)
	result, err := r.OnePass()
	if err != nil || !result.Built || !r.historyLoad.cpuBurstReady(time.Now()) {
		t.Fatalf("real history publication: %+v %v", result, err)
	}
	if result.HistoryMinRecovery < historyCPUBurstRecovery || result.HistoryMinRecovery >= 3*time.Second {
		t.Fatalf("small successful batch did not use short recovery: %s", result.HistoryMinRecovery)
	}
	if remaining := r.cfg.HeavyWorkGate.CooldownRemaining(); remaining <= 0 || remaining > historyCPUBurstRecovery {
		t.Fatalf("lease did not use matching short cooldown: %s", remaining)
	}
	deadline := r.historyNotBefore.Load()
	next, err := r.OnePass()
	if err != nil || next.HistoryBuildAttempted || !next.HistoryRateLimited || r.historyNotBefore.Load() != deadline {
		t.Fatalf("short deadline was bypassed or extended by retry: %+v %v", next, err)
	}
}

func TestIdleBacklogDrainUsesCatchupCooldownInsteadOfDefaultGateCooldown(t *testing.T) {
	t.Run("idle-lag-backlog-uses-catchup-cooldown", func(t *testing.T) {
		r := throughputFixture(t)
		r.chain.(*coldBuilderChain).syncRemainingOK = false
		r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
		r.cfg.HistoryLoadProbe = func() maintenance.StoragePressure { return healthyHistoryLoad(time.Now()) }
		r.historyLoad.level, r.historyLoad.good = 3, 3
		r.historyLoad.sample = healthyHistoryLoad(time.Now())
		r.historyLoad.lastAccepted = time.Now()
		r.historyLoad.syncSeenAt = time.Time{}

		result, err := r.OnePass()
		if err != nil || !result.Built {
			t.Fatalf("idle backlog pass: %+v err=%v", result, err)
		}
		if result.HistoryAccelerated {
			t.Fatalf("expected idle HistoryAccelerated=false, got %+v", result)
		}
		if rem := r.cfg.HeavyWorkGate.CooldownRemaining(); rem <= 0 || rem > historyCPUBurstRecovery {
			t.Fatalf("idle backlog gate cooldown = %s, want <= %s (not 15s default)", rem, historyCPUBurstRecovery)
		}
	})

	t.Run("idle-pressure-uses-catchup-cooldown", func(t *testing.T) {
		r := throughputFixture(t)
		r.chain.(*coldBuilderChain).syncRemainingOK = false
		r.cfg.CatchupUnthrottledLagBlocks = 1_000_000
		r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
		r.cfg.HistoryPressureProbe = func(context.Context) (HistoryPressure, error) {
			return HistoryPressure{HotHistoryBytes: 200, HotHistoryBytesAvailable: true, FreeBytes: 200, FreeBytesAvailable: true}, nil
		}
		r.historyLoad.syncSeenAt = time.Time{}

		result, err := r.OnePass()
		if err != nil || !result.Built || !result.HistoryPressureActive {
			t.Fatalf("idle pressured pass: %+v err=%v", result, err)
		}
		if rem := r.cfg.HeavyWorkGate.CooldownRemaining(); rem <= 0 || rem > 3*time.Second {
			t.Fatalf("idle pressured gate cooldown = %s, want <= 3s (not 15s default)", rem)
		}
	})

	t.Run("steady-state-idle-keeps-default-cooldown", func(t *testing.T) {
		r := throughputFixture(t)
		r.chain.(*coldBuilderChain).syncRemainingOK = false
		r.cfg.CatchupUnthrottledLagBlocks = 1_000_000
		r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second)
		r.historyLoad.syncSeenAt = time.Time{}

		result, err := r.OnePass()
		if err != nil || !result.Built || result.HistoryPressureActive {
			t.Fatalf("steady idle pass: %+v err=%v", result, err)
		}
		if rem := r.cfg.HeavyWorkGate.CooldownRemaining(); rem <= 3*time.Second {
			t.Fatalf("steady idle gate cooldown = %s, want default ~15s", rem)
		}
	})
}

func TestIdleThroughputCompactionSchedulesCooldownRetryInsteadOfIntervalSleep(t *testing.T) {
	newRunner := func(dir string, probe func() maintenance.StoragePressure) *Runner {
		r := NewRunner(nil, Config{
			Dir:                      dir,
			Enabled:                  true,
			HistoryDataset:           SegmentDatasetStateDomainChange,
			HistoryCatchupMode:       HistoryCatchupThroughput,
			CatchupHeavyWorkCooldown: 3 * time.Second,
			MaxCompactionPasses:      1,
			CompactMaxSteps:          2,
			HeavyWorkGate:            maintenance.NewHeavyWorkGateWithCooldown(15 * time.Second),
			HistoryLoadProbe:         probe,
		})
		t.Cleanup(r.cancel)
		r.historyLoad.syncSeenAt = time.Time{}
		return r
	}

	// Healthy storage: productive idle compaction uses CatchupHeavyWorkCooldown
	// (<= 3s) instead of the 15s default gate cooldown and schedules retry
	// instead of sleeping for the 60s maintenance interval.
	dirHealthy, _, _ := routingFixture(t)
	healthy := newRunner(dirHealthy, func() maintenance.StoragePressure { return healthyHistoryLoad(time.Now()) })
	healthy.historyLoad.level, healthy.historyLoad.good = 3, 3
	healthy.historyLoad.sample = healthyHistoryLoad(time.Now())
	healthy.historyLoad.lastAccepted = time.Now()

	res1, err := healthy.compactHistory(context.Background(), false)
	if err != nil || (!res1.Merged && !res1.RoutingBuilt && !res1.EventLogsCompacted) {
		t.Fatalf("healthy idle compaction: %+v err=%v", res1, err)
	}
	if rem := healthy.cfg.HeavyWorkGate.CooldownRemaining(); rem <= 0 || rem > 3*time.Second {
		t.Fatalf("healthy idle compaction gate cooldown = %s, want <= 3s", rem)
	}
	if res1.RetryAfter <= 0 || res1.RetryAfter > 3*time.Second || res1.RetryDeadline.IsZero() {
		t.Fatalf("healthy idle compaction retry = %s / %v, want (0, 3s]", res1.RetryAfter, res1.RetryDeadline)
	}

	// Pressured storage (level=1, not hard): keeps 15s default gate backoff
	// while still scheduling a bounded retry instead of a 60s interval sleep.
	dirPressured, _, _ := routingFixture(t)
	pressuredSample := healthyHistoryLoad(time.Now())
	pressuredSample.L0Sublevels = pressuredSample.L0CompactionThreshold
	pressured := newRunner(dirPressured, func() maintenance.StoragePressure { return pressuredSample })
	pressured.historyLoad.level = 1
	pressured.historyLoad.sample = pressuredSample
	pressured.historyLoad.lastAccepted = time.Now()

	res2, err := pressured.compactHistory(context.Background(), false)
	if err != nil || (!res2.Merged && !res2.RoutingBuilt && !res2.EventLogsCompacted) {
		t.Fatalf("pressured idle compaction: %+v err=%v", res2, err)
	}
	if rem := pressured.cfg.HeavyWorkGate.CooldownRemaining(); rem <= 3*time.Second {
		t.Fatalf("pressured idle compaction gate cooldown = %s, want default ~15s", rem)
	}
	if res2.RetryAfter <= 3*time.Second || res2.RetryDeadline.IsZero() {
		t.Fatalf("pressured idle compaction retry = %s / %v, want > 3s bounded retry", res2.RetryAfter, res2.RetryDeadline)
	}

	// Once no compaction or routing work remains, no retry is armed so the
	// lifecycle returns to its quiet maintenance ticker.
	drain := NewRunner(nil, Config{
		Dir:                      dirHealthy,
		Enabled:                  true,
		HistoryDataset:           SegmentDatasetStateDomainChange,
		HistoryCatchupMode:       HistoryCatchupThroughput,
		CatchupHeavyWorkCooldown: 3 * time.Second,
		MaxCompactionPasses:      1,
		CompactMaxSteps:          2,
		HeavyWorkGate:            maintenance.NewHeavyWorkGate(),
	})
	t.Cleanup(drain.cancel)
	drain.historyLoad.syncSeenAt = time.Time{}
	var settled HistoryCompactionResult
	for range 32 {
		r, err := drain.compactHistory(context.Background(), false)
		if err != nil {
			t.Fatalf("drain compactHistory: %v", err)
		}
		if !r.Merged && !r.RoutingBuilt && !r.EventLogsCompacted {
			settled = r
			break
		}
	}
	if settled.RetryAfter != 0 || !settled.RetryDeadline.IsZero() {
		t.Fatalf("settled idle compaction armed retry = %+v, want zero", settled)
	}
}
