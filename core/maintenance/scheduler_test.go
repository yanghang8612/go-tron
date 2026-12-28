package maintenance

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestResourceScheduler_LaneTierAndString(t *testing.T) {
	cases := []struct {
		lane LaneID
		tier uint8
		name string
	}{
		{LaneStateHistory, 0, "state_history"},
		{LaneCallTraces, 0, "call_traces"},
		{LaneChainEpoch, 0, "chain_epoch"},
		{LaneColdCompaction, 1, "cold_compaction"},
		{LaneMaintenanceAux, 1, "maintenance_aux"},
	}
	for _, tc := range cases {
		if !tc.lane.Valid() {
			t.Fatalf("lane %v should be valid", tc.lane)
		}
		if got := tc.lane.Tier(); got != tc.tier {
			t.Fatalf("lane %s tier = %d, want %d", tc.lane, got, tc.tier)
		}
		if got := tc.lane.String(); got != tc.name {
			t.Fatalf("lane %d string = %q, want %q", tc.lane, got, tc.name)
		}
	}
	if LaneID(99).Valid() {
		t.Fatal("unknown lane should not be valid")
	}
}

func TestResourceScheduler_AllThreeTier0Concurrent(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:   DefaultSchedulerMaxMemoryBytes,
		MetricsNamespace: "test/scheduler/tier0_concurrent/",
	})
	defer s.Close()
	s.UpdateSyncActive(true)

	// Production Tier-0 reservations: 1.5 GiB/4 CPU + 512 MiB/2 CPU + 512 MiB/4 CPU
	// = 2.5 GiB <= 3 GiB and 10 CPU <= 10 sync CPU. All 3 must acquire concurrently.
	lHist, ok := s.TryAcquire(ResourceRequest{
		Lane:          LaneStateHistory,
		MemoryBytes:   1536 << 20,
		CPUWorkers:    4,
		MinCPUWorkers: 1,
	})
	if !ok {
		t.Fatal("expected LaneStateHistory acquisition to succeed")
	}
	defer lHist.Release()

	lCT, ok := s.TryAcquire(ResourceRequest{
		Lane:          LaneCallTraces,
		MemoryBytes:   512 << 20,
		CPUWorkers:    2,
		MinCPUWorkers: 1,
	})
	if !ok {
		t.Fatal("expected LaneCallTraces acquisition to succeed concurrently with StateHistory")
	}
	defer lCT.Release()

	lEpoch, ok := s.TryAcquire(ResourceRequest{
		Lane:          LaneChainEpoch,
		MemoryBytes:   512 << 20,
		CPUWorkers:    4,
		MinCPUWorkers: 2,
	})
	if !ok {
		t.Fatal("expected LaneChainEpoch acquisition to succeed concurrently with StateHistory and CallTraces")
	}
	defer lEpoch.Release()

	if lHist.CPUWorkers() != 4 || lCT.CPUWorkers() != 2 || lEpoch.CPUWorkers() != 4 {
		t.Fatalf("unexpected CPU grants: hist=%d ct=%d epoch=%d", lHist.CPUWorkers(), lCT.CPUWorkers(), lEpoch.CPUWorkers())
	}
	if lHist.ShouldYield() || lCT.ShouldYield() || lEpoch.ShouldYield() {
		t.Fatal("Tier-0 leases must never report ShouldYield=true")
	}

	st := s.Stats()
	wantMem := uint64((1536 + 512 + 512) << 20)
	if st.MemoryUsedBytes != wantMem || st.CPUUsed != 10 {
		t.Fatalf("unexpected usage: mem=%d (want %d), cpu=%d (want 10)", st.MemoryUsedBytes, wantMem, st.CPUUsed)
	}

	// Second acquisition on an active Tier-0 lane must be rejected by concurrency=1.
	if _, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneStateHistory,
		MemoryBytes: 64 << 20,
		CPUWorkers:  1,
	}); ok {
		t.Fatal("same lane must enforce concurrency=1")
	}

	// Zero cooldown: releasing and immediately re-acquiring must succeed with zero delay.
	lCT.Release()
	lCT.Release() // idempotent
	lCT2, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneCallTraces,
		MemoryBytes: 512 << 20,
		CPUWorkers:  2,
	})
	if !ok {
		t.Fatal("Tier-0 re-acquire after release must succeed immediately with zero cooldown")
	}
	lCT2.Release()
}

func TestResourceScheduler_ZeroCooldownBackToBack(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:   DefaultSchedulerMaxMemoryBytes,
		MetricsNamespace: "test/scheduler/zero_cooldown/",
	})
	defer s.Close()
	s.UpdateSyncActive(true)

	start := time.Now()
	for i := 0; i < 500; i++ {
		l, ok := s.TryAcquire(ResourceRequest{
			Lane:        LaneStateHistory,
			MemoryBytes: 1536 << 20,
			CPUWorkers:  4,
		})
		if !ok {
			t.Fatalf("iteration %d failed immediate re-acquire", i)
		}
		l.Release()
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("500 back-to-back Tier-0 cycles took %v (expected no cooldown)", elapsed)
	}
}

func TestResourceScheduler_ElasticCPUGrant(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:    3 << 30,
		SyncMaxCPUWorkers: 6,
		IdleMaxCPUWorkers: 10,
		MetricsNamespace:  "test/scheduler/elastic_cpu/",
	})
	defer s.Close()
	s.UpdateSyncActive(true)

	l1, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneStateHistory,
		MemoryBytes: 1 << 30,
		CPUWorkers:  4,
	})
	if !ok || l1.CPUWorkers() != 4 {
		t.Fatalf("expected 4 CPU workers, got ok=%v cpu=%d", ok, l1.CPUWorkers())
	}
	defer l1.Release()

	// Only 2 CPUs remain; request wants 4 with min 2 -> elastic grant of 2.
	l2, ok := s.TryAcquire(ResourceRequest{
		Lane:          LaneChainEpoch,
		MemoryBytes:   512 << 20,
		CPUWorkers:    4,
		MinCPUWorkers: 2,
	})
	if !ok || l2.CPUWorkers() != 2 {
		t.Fatalf("expected elastic grant of 2 CPU workers, got ok=%v", ok)
	}
	defer l2.Release()

	// 0 CPUs remain -> even min 1 must wait.
	if _, ok := s.TryAcquire(ResourceRequest{
		Lane:          LaneCallTraces,
		MemoryBytes:   256 << 20,
		CPUWorkers:    2,
		MinCPUWorkers: 1,
	}); ok {
		t.Fatal("expected CallTraces to be rejected with 0 available CPU")
	}
}

func TestResourceScheduler_Tier1DeniedAndYieldedByBacklogAndBackpressure(t *testing.T) {
	var backlog atomic.Bool
	var bp atomic.Bool

	s := NewResourceScheduler(SchedulerConfig{
		HasTier0Backlog:    backlog.Load,
		BackpressureActive: bp.Load,
		MetricsNamespace:   "test/scheduler/tier1_demand/",
	})
	defer s.Close()
	s.UpdateSyncActive(true)

	// 1. Denied while Tier-0 backlog exists.
	backlog.Store(true)
	if _, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneColdCompaction,
		MemoryBytes: 128 << 20,
		CPUWorkers:  1,
	}); ok {
		t.Fatal("Tier-1 must be denied while Tier-0 has pending backlog")
	}

	// 2. Denied while Backpressure is holding.
	backlog.Store(false)
	bp.Store(true)
	if _, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneColdCompaction,
		MemoryBytes: 128 << 20,
		CPUWorkers:  1,
	}); ok {
		t.Fatal("Tier-1 must be denied while backpressure is holding")
	}

	// 3. Admitted when both clear, and sync Tier-1 caps apply.
	bp.Store(false)
	if _, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneColdCompaction,
		MemoryBytes: 1 << 30, // exceeds DefaultTier1SyncMaxMemoryBytes (512 MiB)
		CPUWorkers:  2,
	}); ok {
		t.Fatal("Tier-1 exceeding sync memory cap must be denied during sync")
	}

	l1, ok := s.TryAcquire(ResourceRequest{
		Lane:          LaneColdCompaction,
		MemoryBytes:   256 << 20,
		CPUWorkers:    4, // clamped to Tier1SyncMaxCPUWorkers (2)
		MinCPUWorkers: 1,
	})
	if !ok {
		t.Fatal("expected Tier-1 to acquire when Tier-0 backlog and backpressure are clear")
	}
	defer l1.Release()
	if l1.CPUWorkers() != DefaultTier1SyncMaxCPUWorkers {
		t.Fatalf("expected Tier-1 sync CPU grant clamped to %d, got %d", DefaultTier1SyncMaxCPUWorkers, l1.CPUWorkers())
	}
	if l1.ShouldYield() {
		t.Fatal("Tier-1 should not yield while demand signals are clear")
	}

	// 4. Active Tier-1 immediately observes ShouldYield & ErrTier1Preempted when backpressure hits.
	bp.Store(true)
	if !l1.ShouldYield() {
		t.Fatal("Tier-1 must report ShouldYield=true when backpressure activates")
	}
	if err := l1.YieldIfNeeded(context.Background()); !errors.Is(err, ErrTier1Preempted) {
		t.Fatalf("expected ErrTier1Preempted, got %v", err)
	}
	// Multiple polls on same lease count as 1 yield event.
	_ = l1.ShouldYield()
	if got := s.Stats().Tier1Yields; got != 1 {
		t.Fatalf("expected Tier1Yields=1, got %d", got)
	}
}

func TestResourceScheduler_Tier0PreemptsRunningTier1(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:    2 << 30,
		SyncMaxCPUWorkers: 4,
		IdleMaxCPUWorkers: 4,
		MetricsNamespace:  "test/scheduler/tier0_preempts/",
	})
	defer s.Close()
	s.UpdateSyncActive(false)

	tier1, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneColdCompaction,
		MemoryBytes: 1 << 30,
		CPUWorkers:  3,
	})
	if !ok {
		t.Fatal("expected Tier-1 acquire to succeed when idle")
	}

	tier0Done := make(chan *ResourceLease, 1)
	go func() {
		l, err := s.Acquire(context.Background(), ResourceRequest{
			Lane:        LaneStateHistory,
			MemoryBytes: 1536 << 20,
			CPUWorkers:  2,
		})
		if err != nil {
			t.Errorf("Tier-0 acquire failed: %v", err)
			return
		}
		tier0Done <- l
	}()

	// Wait until Tier-0 registers as a waiter and flips Tier-1 ShouldYield.
	deadline := time.Now().Add(2 * time.Second)
	for !tier1.ShouldYield() {
		if time.Now().After(deadline) {
			t.Fatal("Tier-1 did not observe ShouldYield while Tier-0 waited")
		}
		time.Sleep(time.Millisecond)
	}

	// Another Tier-1 must be denied while Tier-0 is waiting.
	if _, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneMaintenanceAux,
		MemoryBytes: 64 << 20,
		CPUWorkers:  1,
	}); ok {
		t.Fatal("new Tier-1 must be denied while Tier-0 waiter is pending")
	}

	// Yielding Tier-1 immediately hands budget to Tier-0.
	tier1.Release()
	select {
	case l0 := <-tier0Done:
		l0.Release()
	case <-time.After(2 * time.Second):
		t.Fatal("Tier-0 did not wake after Tier-1 released")
	}
	if got := s.Stats().Tier0Waiters; got != 0 {
		t.Fatalf("expected Tier0Waiters=0 after grant, got %d", got)
	}
}

func TestResourceScheduler_SyncToIdleExpansionWakesWaiter(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:    3 << 30,
		SyncMaxCPUWorkers: 10,
		IdleMaxCPUWorkers: 14,
		MetricsNamespace:  "test/scheduler/sync_to_idle/",
	})
	defer s.Close()
	s.UpdateSyncActive(true)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	gotLease := make(chan *ResourceLease, 1)
	go func() {
		// Exceeds sync Tier-1 caps (1 GiB / 6 CPU), so blocks until idle.
		l, err := s.Acquire(ctx, ResourceRequest{
			Lane:        LaneColdCompaction,
			MemoryBytes: 1 << 30,
			CPUWorkers:  6,
		})
		if err == nil {
			gotLease <- l
		}
	}()

	time.Sleep(20 * time.Millisecond)
	select {
	case <-gotLease:
		t.Fatal("idle-sized Tier-1 job must not acquire while SyncActive=true")
	default:
	}

	s.UpdateSyncActive(false)
	select {
	case l := <-gotLease:
		if l.CPUWorkers() != 6 || l.MemoryBytes() != 1<<30 {
			t.Fatalf("unexpected idle Tier-1 lease: cpu=%d mem=%d", l.CPUWorkers(), l.MemoryBytes())
		}
		l.Release()
	case <-time.After(2 * time.Second):
		t.Fatal("waiting Tier-1 job did not wake on UpdateSyncActive(false)")
	}
}

func TestResourceScheduler_TipFenceIgnoredDuringSyncAndTier0(t *testing.T) {
	fence := NewBlockInsertPriorityFenceWithConfig(5*time.Second, 25*time.Millisecond)
	s := NewResourceScheduler(SchedulerConfig{
		TipFence:         fence,
		MetricsNamespace: "test/scheduler/tip_fence/",
	})
	defer s.Close()

	exitFg := fence.EnterForegroundBlockInsert()
	defer exitFg()

	// 1. Bulk sync: Tier-0 AND Tier-1 ignore TipFence completely (zero 11% choke).
	s.UpdateSyncActive(true)
	l0, ok := s.TryAcquire(ResourceRequest{Lane: LaneStateHistory, MemoryBytes: 1 << 30, CPUWorkers: 4})
	if !ok || l0.ShouldYield() {
		t.Fatal("Tier-0 must ignore TipFence during bulk sync")
	}
	l0.Release()

	l1, ok := s.TryAcquire(ResourceRequest{Lane: LaneColdCompaction, MemoryBytes: 128 << 20, CPUWorkers: 1})
	if !ok || l1.ShouldYield() {
		t.Fatal("Tier-1 must ignore TipFence during bulk sync")
	}
	l1.Release()

	// 2. Idle live tip: Tier-0 STILL ignores TipFence; Tier-1 yields for foreground tip block.
	s.UpdateSyncActive(false)
	l0Idle, ok := s.TryAcquire(ResourceRequest{Lane: LaneChainEpoch, MemoryBytes: 512 << 20, CPUWorkers: 4})
	if !ok || l0Idle.ShouldYield() {
		t.Fatal("Tier-0 must ignore TipFence even at live tip")
	}
	l0Idle.Release()

	if _, ok := s.TryAcquire(ResourceRequest{Lane: LaneColdCompaction, MemoryBytes: 128 << 20, CPUWorkers: 1}); ok {
		t.Fatal("Tier-1 admission should defer while live-tip foreground block holds TipFence")
	}
}

func TestResourceScheduler_Tier1AcquireWakesAfterTipFenceExit(t *testing.T) {
	fence := NewBlockInsertPriorityFenceWithConfig(5*time.Second, 25*time.Millisecond)
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:   DefaultSchedulerMaxMemoryBytes,
		TipFence:         fence,
		PollInterval:     10 * time.Millisecond,
		MetricsNamespace: "test/scheduler/tip_fence_wake/",
	})
	defer s.Close()
	s.UpdateSyncActive(false)

	exitFg := fence.EnterForegroundBlockInsert()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got := make(chan *ResourceLease, 1)
	go func() {
		l, err := s.Acquire(ctx, ResourceRequest{
			Lane:        LaneColdCompaction,
			MemoryBytes: 128 << 20,
			CPUWorkers:  1,
		})
		if err == nil {
			got <- l
		}
	}()

	time.Sleep(25 * time.Millisecond)
	select {
	case <-got:
		t.Fatal("Tier-1 must remain blocked while TipFence is held")
	default:
	}

	// TipFence.Exit() does NOT notify ResourceScheduler; Acquire must wake promptly via fallback poll.
	exitFg()
	select {
	case l := <-got:
		l.Release()
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Tier-1 Acquire hung after TipFence.Exit()")
	}
}

func TestResourceScheduler_Tier1AcquireWakesOnExternalPredicatesWithoutManualNotify(t *testing.T) {
	var syncing atomic.Bool
	var backlog atomic.Bool
	var bp atomic.Bool
	syncing.Store(true)
	backlog.Store(true)
	bp.Store(true)

	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:     DefaultSchedulerMaxMemoryBytes,
		SyncActive:         syncing.Load,
		HasTier0Backlog:    backlog.Load,
		BackpressureActive: bp.Load,
		PollInterval:       10 * time.Millisecond,
		MetricsNamespace:   "test/scheduler/external_predicates_wake/",
	})
	defer s.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got := make(chan *ResourceLease, 1)
	go func() {
		// Idle-sized Tier-1 job (1 GiB / 4 CPU) blocked by SyncActive, Backlog, and Backpressure.
		l, err := s.Acquire(ctx, ResourceRequest{
			Lane:        LaneColdCompaction,
			MemoryBytes: 1 << 30,
			CPUWorkers:  4,
		})
		if err == nil {
			got <- l
		}
	}()

	time.Sleep(25 * time.Millisecond)
	select {
	case <-got:
		t.Fatal("Tier-1 must stay blocked while external predicates deny admission")
	default:
	}

	// Clear external predicates WITHOUT calling NotifyBudgetChanged or UpdateSyncActive.
	backlog.Store(false)
	bp.Store(false)
	syncing.Store(false)

	select {
	case l := <-got:
		if l.CPUWorkers() != 4 || l.MemoryBytes() != 1<<30 {
			t.Fatalf("unexpected lease after external predicates cleared: cpu=%d mem=%d", l.CPUWorkers(), l.MemoryBytes())
		}
		l.Release()
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Tier-1 Acquire hung after external predicates cleared without manual NotifyBudgetChanged")
	}
}

func TestResourceScheduler_YieldIfNeededReChecksPreemptionAfterTipFence(t *testing.T) {
	fence := NewBlockInsertPriorityFenceWithConfig(5*time.Second, 25*time.Millisecond)
	var bp atomic.Bool
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:     DefaultSchedulerMaxMemoryBytes,
		TipFence:           fence,
		BackpressureActive: bp.Load,
		MetricsNamespace:   "test/scheduler/yield_recheck/",
	})
	defer s.Close()
	s.UpdateSyncActive(false)

	l, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneColdCompaction,
		MemoryBytes: 128 << 20,
		CPUWorkers:  1,
	})
	if !ok {
		t.Fatal("expected initial Tier-1 acquire to succeed")
	}
	defer l.Release()

	exitFg := fence.EnterForegroundBlockInsert()
	errCh := make(chan error, 1)
	go func() {
		errCh <- l.YieldIfNeeded(context.Background())
	}()

	// While YieldIfNeeded is parked in TipFence.YieldForForeground, activate backpressure,
	// then release TipFence. YieldIfNeeded MUST re-check and return ErrTier1Preempted.
	time.Sleep(15 * time.Millisecond)
	bp.Store(true)
	exitFg()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrTier1Preempted) {
			t.Fatalf("expected ErrTier1Preempted after TipFence exit under backpressure, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("YieldIfNeeded did not return after TipFence exit")
	}
}

func TestResourceScheduler_CancelAndClose(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:    1 << 30,
		SyncMaxCPUWorkers: 4,
		IdleMaxCPUWorkers: 4,
		MetricsNamespace:  "test/scheduler/cancel_close/",
	})

	holder, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneStateHistory,
		MemoryBytes: 1 << 30,
		CPUWorkers:  4,
	})
	if !ok {
		t.Fatal("expected initial acquire to succeed")
	}

	// Cancel a blocked Tier-0 waiter and confirm tier0Waiters returns to 0.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := s.Acquire(ctx, ResourceRequest{
		Lane:        LaneCallTraces,
		MemoryBytes: 512 << 20,
		CPUWorkers:  2,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	if got := s.Stats().Tier0Waiters; got != 0 {
		t.Fatalf("expected Tier0Waiters=0 after cancel, got %d", got)
	}

	// Close unblocks pending Acquire with ErrSchedulerClosed.
	errCh := make(chan error, 1)
	go func() {
		_, aerr := s.Acquire(context.Background(), ResourceRequest{
			Lane:        LaneChainEpoch,
			MemoryBytes: 512 << 20,
			CPUWorkers:  2,
		})
		errCh <- aerr
	}()

	time.Sleep(15 * time.Millisecond)
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	select {
	case aerr := <-errCh:
		if !errors.Is(aerr, ErrSchedulerClosed) {
			t.Fatalf("expected ErrSchedulerClosed, got %v", aerr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Acquire did not wake on Close")
	}
	holder.Release()
}

func TestResourceScheduler_ValidationErrors(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:    1 << 30,
		SyncMaxCPUWorkers: 4,
		IdleMaxCPUWorkers: 8,
		MetricsNamespace:  "test/scheduler/validation/",
	})
	defer s.Close()

	if _, err := s.Acquire(context.Background(), ResourceRequest{Lane: LaneID(42), CPUWorkers: 1}); !errors.Is(err, ErrInvalidResourceRequest) {
		t.Fatalf("expected ErrInvalidResourceRequest for invalid lane, got %v", err)
	}
	if _, err := s.Acquire(context.Background(), ResourceRequest{Lane: LaneStateHistory, CPUWorkers: 2, MinCPUWorkers: 3}); !errors.Is(err, ErrInvalidResourceRequest) {
		t.Fatalf("expected ErrInvalidResourceRequest for min>max cpu, got %v", err)
	}
	if _, err := s.Acquire(context.Background(), ResourceRequest{Lane: LaneStateHistory, MemoryBytes: 2 << 30, CPUWorkers: 1}); !errors.Is(err, ErrRequestExceedsBudget) {
		t.Fatalf("expected ErrRequestExceedsBudget for oversized mem, got %v", err)
	}
	if _, err := s.Acquire(context.Background(), ResourceRequest{Lane: LaneStateHistory, MemoryBytes: 1 << 20, CPUWorkers: 6, MinCPUWorkers: 5}); !errors.Is(err, ErrRequestExceedsBudget) {
		t.Fatalf("expected ErrRequestExceedsBudget for tier0 minCPU > syncMax, got %v", err)
	}
}

func TestResourceScheduler_ConcurrentRaceStress(t *testing.T) {
	var backlog atomic.Bool
	var bp atomic.Bool
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:     3 << 30,
		SyncMaxCPUWorkers:  10,
		IdleMaxCPUWorkers:  14,
		HasTier0Backlog:    backlog.Load,
		BackpressureActive: bp.Load,
		MetricsNamespace:   "test/scheduler/race_stress/",
	})
	defer s.Close()

	reqs := []ResourceRequest{
		{Lane: LaneStateHistory, MemoryBytes: 1536 << 20, CPUWorkers: 4, MinCPUWorkers: 1},
		{Lane: LaneCallTraces, MemoryBytes: 512 << 20, CPUWorkers: 2, MinCPUWorkers: 1},
		{Lane: LaneChainEpoch, MemoryBytes: 512 << 20, CPUWorkers: 4, MinCPUWorkers: 2},
		{Lane: LaneColdCompaction, MemoryBytes: 256 << 20, CPUWorkers: 2, MinCPUWorkers: 1},
		{Lane: LaneMaintenanceAux, MemoryBytes: 128 << 20, CPUWorkers: 1, MinCPUWorkers: 1},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	// Mutator flipping sync/backlog/backpressure signals concurrently.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ctx.Err() == nil; i++ {
			s.UpdateSyncActive(i%3 != 0)
			backlog.Store(i%5 == 0)
			bp.Store(i%7 == 0)
			s.NotifyBudgetChanged()
			_ = s.Stats()
			time.Sleep(2 * time.Millisecond)
		}
		backlog.Store(false)
		bp.Store(false)
		s.UpdateSyncActive(false)
		s.NotifyBudgetChanged()
	}()

	for w := 0; w < 10; w++ {
		req := reqs[w%len(reqs)]
		wg.Add(1)
		go func(r ResourceRequest) {
			defer wg.Done()
			for ctx.Err() == nil {
				l, err := s.Acquire(ctx, r)
				if err != nil {
					return
				}
				_ = l.ShouldYield()
				st := s.Stats()
				if st.MemoryUsedBytes > st.MemoryLimitBytes {
					t.Errorf("memory budget exceeded: %d > %d", st.MemoryUsedBytes, st.MemoryLimitBytes)
				}
				time.Sleep(time.Millisecond)
				l.Release()
			}
		}(req)
	}

	wg.Wait()
	st := s.Stats()
	if st.MemoryUsedBytes != 0 || st.CPUUsed != 0 || st.Tier0Waiters != 0 {
		t.Fatalf("leaked resources after stress exit: mem=%d cpu=%d tier0Waiters=%d",
			st.MemoryUsedBytes, st.CPUUsed, st.Tier0Waiters)
	}
}

func TestResourceScheduler_Tier0FIFOWakeupPreventsStarvation(t *testing.T) {
	// Tight budget: only ONE 1 GiB Tier-0 lane fits at a time.
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:    1 << 30,
		SyncMaxCPUWorkers: 4,
		IdleMaxCPUWorkers: 4,
		MetricsNamespace:  "test/scheduler/tier0_fifo/",
	})
	defer s.Close()
	s.UpdateSyncActive(true)

	holder, ok := s.TryAcquire(ResourceRequest{
		Lane:        LaneStateHistory,
		MemoryBytes: 1 << 30,
		CPUWorkers:  2,
	})
	if !ok {
		t.Fatal("expected initial LaneStateHistory acquisition")
	}

	// Enqueue CallTraces first, then ChainEpoch second.
	var (
		orderMu sync.Mutex
		order   []LaneID
	)
	ctCh := make(chan *ResourceLease, 1)
	go func() {
		l, err := s.Acquire(context.Background(), ResourceRequest{
			Lane:        LaneCallTraces,
			MemoryBytes: 1 << 30,
			CPUWorkers:  2,
		})
		if err != nil {
			t.Errorf("CallTraces Acquire: %v", err)
			return
		}
		orderMu.Lock()
		order = append(order, LaneCallTraces)
		orderMu.Unlock()
		ctCh <- l
	}()
	deadline := time.Now().Add(time.Second)
	for s.Stats().Tier0Waiters < 1 {
		if time.Now().After(deadline) {
			t.Fatal("CallTraces did not queue")
		}
		time.Sleep(time.Millisecond)
	}

	epochCh := make(chan *ResourceLease, 1)
	go func() {
		l, err := s.Acquire(context.Background(), ResourceRequest{
			Lane:        LaneChainEpoch,
			MemoryBytes: 1 << 30,
			CPUWorkers:  2,
		})
		if err != nil {
			t.Errorf("ChainEpoch Acquire: %v", err)
			return
		}
		orderMu.Lock()
		order = append(order, LaneChainEpoch)
		orderMu.Unlock()
		epochCh <- l
	}()
	deadline = time.Now().Add(time.Second)
	for s.Stats().Tier0Waiters < 2 {
		if time.Now().After(deadline) {
			t.Fatal("ChainEpoch did not queue")
		}
		time.Sleep(time.Millisecond)
	}

	// Release holder and immediately attempt fast re-acquire on LaneStateHistory:
	// FIFO handoff MUST grant LaneCallTraces first, never allowing holder to steal back!
	holder.Release()
	if _, stolen := s.TryAcquire(ResourceRequest{
		Lane:        LaneStateHistory,
		MemoryBytes: 1 << 30,
		CPUWorkers:  2,
	}); stolen {
		t.Fatal("fast lane stole budget ahead of FIFO-queued Tier-0 waiters")
	}

	ctLease := <-ctCh
	// While CallTraces holds budget, releasing it must hand off to ChainEpoch next.
	ctLease.Release()
	epochLease := <-epochCh
	epochLease.Release()

	orderMu.Lock()
	defer orderMu.Unlock()
	if len(order) != 2 || order[0] != LaneCallTraces || order[1] != LaneChainEpoch {
		t.Fatalf("expected FIFO wakeup order [call_traces, chain_epoch], got %v", order)
	}
}

func TestResourceScheduler_BroadcastSkipsChannelChurnWhenNoWaiters(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{
		MaxMemoryBytes:   DefaultSchedulerMaxMemoryBytes,
		MetricsNamespace: "test/scheduler/no_waiter_churn/",
	})
	defer s.Close()

	s.mu.Lock()
	initialCh := s.waitCh
	s.mu.Unlock()

	for i := 0; i < 100; i++ {
		l, ok := s.TryAcquire(ResourceRequest{
			Lane:        LaneStateHistory,
			MemoryBytes: 512 << 20,
			CPUWorkers:  2,
		})
		if !ok {
			t.Fatalf("iter %d acquire failed", i)
		}
		l.Release()
	}
	s.UpdateSyncActive(true)
	s.NotifyBudgetChanged()

	s.mu.Lock()
	afterCh := s.waitCh
	s.mu.Unlock()
	if initialCh != afterCh {
		t.Fatal("waitCh was replaced despite zero Tier-1 waiters")
	}
}
