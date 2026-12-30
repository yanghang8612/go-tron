package maintenance

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestDiskHoldAllowsRetiredGCOnly(t *testing.T) {
	failed := false
	probe := NewCachedDiskAvailProbe([]string{"full", "healthy"}, 0, func(path string) (uint64, uint64, bool) {
		if path == "full" {
			return 1, 100 << 30, !failed
		}
		return 50 << 30, 100 << 30, true
	})
	c, err := NewBackpressureController(BackpressureConfig{Enabled: true, Probes: BackpressureProbes{DiskAvailBytes: probe}})
	if err != nil {
		t.Fatal(err)
	}
	if c.Evaluate().Reasons != BackpressureDiskSpace {
		t.Fatal("missing disk hold")
	}
	failed = true
	if !c.Evaluate().Holding {
		t.Fatal("partial probe released hold")
	}
	fresh, err := NewBackpressureController(BackpressureConfig{Enabled: true, Probes: BackpressureProbes{DiskAvailBytes: probe}})
	if err != nil || !fresh.Evaluate().Holding {
		t.Fatal("first partial sample treated as healthy")
	}
	s := NewResourceScheduler(SchedulerConfig{BackpressureActive: c.HoldingFast, HasTier0Backlog: func() bool { return true }})
	defer s.Close()
	if _, ok := s.TryAcquire(ResourceRequest{Lane: LaneColdCompaction}); ok {
		t.Fatal("compaction admitted")
	}
	l, ok := s.TryAcquire(ResourceRequest{Lane: LaneMaintenanceAux})
	if !ok || l.ShouldYield() || l.YieldIfNeeded(context.Background()) != nil {
		t.Fatal("GC blocked")
	}
	l.Release()
}

func TestPressureOverlapAndSmallMemtableHysteresis(t *testing.T) {
	now := time.Now()
	p := StoragePressure{Available: true, SampledAt: now, L0Sublevels: 48, L0ReadAmp: 2, L0StopWritesThreshold: 64}
	if p.HardLimitReached(now) || !isChainDataPressureLow(p) {
		t.Fatal("low overlap latched")
	}
	for _, stop := range []int{1, 2} {
		p.MemTableStopWritesThreshold = stop
		p.MemTableSizeBytes = 1024
		p.MemTableBytes = 2048
		if !p.HardLimitReached(now) || isChainDataPressureLow(p) {
			t.Fatal("missing hold")
		}
		p.MemTableBytes = 1024
		if p.HardLimitReached(now) || !isChainDataPressureLow(p) {
			t.Fatal("idle arena latched")
		}
	}
}

func TestStalledProbeCannotReleaseOrOverwrite(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	c, err := NewBackpressureController(BackpressureConfig{Enabled: true, Probes: BackpressureProbes{ChainDataPressure: func() StoragePressure {
		close(entered)
		<-release
		return StoragePressure{}
	}}})
	if err != nil {
		t.Fatal(err)
	}
	c.evaluate(false, &slowSample{sequence: 2, pressure: StoragePressure{Available: true, SampledAt: time.Now(), WriteStalled: true}})
	c.evaluate(false, &slowSample{sequence: 1, pressure: StoragePressure{Available: true, SampledAt: time.Now()}})
	if !c.HoldingFast() {
		t.Fatal("older observation released hold")
	}
	c.evaluate(false, &slowSample{sequence: 3, pressure: StoragePressure{Available: true, SampledAt: time.Now().Add(-time.Minute)}})
	if !c.HoldingFast() {
		t.Fatal("stale observation released hold")
	}
	defer close(release)
	done := make(chan struct{})
	go func() { c.NotifyProgress(); close(done) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("probe not started")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("notify blocked")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if !errors.Is(c.WaitUntilReady(ctx), context.DeadlineExceeded) {
		t.Fatal("wait released early")
	}
}

func TestSchedulerPanicCancellationAndSyncTransition(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{BackpressureActive: func() bool { panic("probe") }})
	defer s.Close()
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic")
			}
		}()
		_, _ = s.Acquire(context.Background(), ResourceRequest{Lane: LaneColdCompaction})
	}()
	s.cfg.BackpressureActive = nil
	if s.Stats().CPUUsed != 0 {
		t.Fatal("leaked budget")
	}
	l, ok := s.TryAcquire(ResourceRequest{Lane: LaneColdCompaction, CPUWorkers: 4})
	if !ok {
		t.Fatal("idle grant failed")
	}
	s.UpdateSyncActive(true)
	if !l.ShouldYield() || !errors.Is(l.YieldIfNeeded(context.Background()), ErrTier1Preempted) {
		t.Fatal("oversized lease carried into sync")
	}
	l.Release()
	ctx, cancel := context.WithCancel(context.Background())
	s.cfg.SyncActive = func() bool { cancel(); return true }
	if _, err := s.Acquire(ctx, ResourceRequest{Lane: LaneChainEpoch}); !errors.Is(err, context.Canceled) || s.Stats().CPUUsed != 0 {
		t.Fatalf("canceled grant: %v", err)
	}
}

func TestFenceStatsDoNotOpenGrant(t *testing.T) {
	f := NewBlockInsertPriorityFence()
	f.Enter()
	defer f.Exit()
	f.enteredAtNano.Store(f.currentNano() - f.maxHoldNano - 1)
	if f.Stats().AntiStarvationGrants != 0 {
		t.Fatal("stats mutated grants")
	}
	if f.ShouldYield() || !f.InBackgroundGrant() {
		t.Fatal("missing grant")
	}
	if f.Stats().AntiStarvationGrants != 1 {
		t.Fatal("duplicate grant")
	}
}

func TestFenceConcurrentEvaluatorsShareGrant(t *testing.T) {
	f := NewBlockInsertPriorityFence()
	f.Enter()
	defer f.Exit()
	now := f.enteredAtNano.Load() + f.maxHoldNano
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if yield, grant, _ := f.evaluateAt(now); yield || !grant {
				t.Errorf("yield=%v grant=%v", yield, grant)
			}
		})
	}
	wg.Wait()
	if n := f.antiStarvationGrants.Load(); n != 1 {
		t.Fatalf("grants %d", n)
	}
}

func TestSchedulerSkipsCanceledQueuedGrant(t *testing.T) {
	s := NewResourceScheduler(SchedulerConfig{IdleMaxCPUWorkers: 1})
	defer s.Close()
	l, ok := s.TryAcquire(ResourceRequest{Lane: LaneChainEpoch})
	if !ok {
		t.Fatal("initial grant failed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		lease, err := s.Acquire(ctx, ResourceRequest{Lane: LaneChainEpoch})
		if lease != nil {
			lease.Release()
		}
		done <- err
	}()
	for s.tier0Waiters.Load() == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if ctx.Err() != nil {
		t.Fatal("waiter did not queue")
	}
	cancel()
	l.Release()
	if err := <-done; !errors.Is(err, context.Canceled) || s.Stats().CPUUsed != 0 {
		t.Fatalf("queued cancellation: %v", err)
	}
}
