package sync

import (
	"math"
	stdsync "sync"
	"testing"
	"time"
)

func TestWatchdogConcurrentRestartWithDefaultInterval(t *testing.T) {
	for _, interval := range []time.Duration{0, -time.Second} {
		w := &Watchdog{Interval: interval}
		w.Start()
		var wg stdsync.WaitGroup
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); w.Stop(); w.Start() }()
		}
		wg.Wait()
		w.Stop()
	}
}

func TestLongBatchKeepsItsTelemetry(t *testing.T) {
	s := NewStats()
	now := time.Now()
	s.InitSession(now)
	s.RecordBlocks(1, 1, time.Millisecond, now.Add(time.Second), 10*time.Second)
	s.AddTxKinds(map[string]int{"Transfer": 7})
	got, ok := s.RecordBlocks(1, 7, 90*time.Second, now.Add(91*time.Second), 10*time.Second)
	if !ok || got.TxKinds["Transfer"] != 7 {
		t.Fatalf("lost batch metrics %+v", got)
	}
}

func TestSchedulerResidualExpiryAndVerifiedRecovery(t *testing.T) {
	s := NewPeerScheduler()
	now := time.Now()
	s.SetInFlightUntil("p", 1, now.Add(-time.Second))
	if s.Snapshot("p").InFlightBatches != 0 {
		t.Fatal("expired residual")
	}
	s.RecordInvalidBlock("p", now)
	s.RecordVerifiedDelivery("p", 0, 0, 0, now)
	if got := s.Snapshot("p"); got.TimeoutStreak == 0 || got.InvalidBlocks == 0 {
		t.Fatalf("empty delivery cleared penalty %+v", got)
	}
	s.RecordVerifiedDelivery("p", 500, 1, time.Second, now)
	if got := s.Snapshot("p"); got.InvalidBlocks != 0 || got.VerifiedBlocks != 1 {
		t.Fatalf("recovery %+v", got)
	}
	if d := s.ExpectedCompletionAt("p", math.MaxInt64, math.MaxInt, 0, now); d != math.MaxInt64 {
		t.Fatalf("overflow %v", d)
	}
}
