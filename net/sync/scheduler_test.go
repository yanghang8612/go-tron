package sync

import (
	"fmt"
	"math"
	"sync"
	"testing"
	"time"
)

func TestPeerSchedulerColdStartPriorsAndHedgeClamping(t *testing.T) {
	sched := NewPeerScheduler()
	snap := sched.Snapshot("cold-peer")
	if snap.EWMARTT != DefaultPeerRTT {
		t.Fatalf("cold EWMARTT = %v, want %v", snap.EWMARTT, DefaultPeerRTT)
	}
	if snap.RTTVar != DefaultPeerRTTVar {
		t.Fatalf("cold RTTVar = %v, want %v", snap.RTTVar, DefaultPeerRTTVar)
	}
	wantP95 := DefaultPeerRTT + 2*DefaultPeerRTTVar
	if snap.P95RTT != wantP95 {
		t.Fatalf("cold P95RTT = %v, want %v", snap.P95RTT, wantP95)
	}
	if snap.BytesPerSec != DefaultPeerBytesPerSec {
		t.Fatalf("cold BytesPerSec = %v, want %v", snap.BytesPerSec, DefaultPeerBytesPerSec)
	}
	if got := sched.HedgeDelay("cold-peer"); got != MinSyncHedgeDelay {
		t.Fatalf("cold HedgeDelay = %v, want clamped %v", got, MinSyncHedgeDelay)
	}

	now := time.Unix(1_700_000_000, 0)
	// Fast peer: p95RTT = 60ms -> 1.25 * 60ms = 75ms -> clamps to 600ms.
	sched.RecordRTT("fast", 30*time.Millisecond, now)
	if got := sched.HedgeDelay("fast"); got != MinSyncHedgeDelay {
		t.Fatalf("fast HedgeDelay = %v, want min clamp %v", got, MinSyncHedgeDelay)
	}

	// Medium peer: sample = 800ms -> ewma=800ms, var=400ms -> p95=1600ms -> 1.25*1600ms = 2.0s.
	sched.RecordRTT("med", 800*time.Millisecond, now)
	if got := sched.HedgeDelay("med"); got != 2*time.Second {
		t.Fatalf("medium HedgeDelay = %v, want 2s", got)
	}

	// Slow/jittery peer: sample = 2.5s -> p95=5.0s -> 1.25*5.0s = 6.25s -> clamps to 3s.
	sched.RecordRTT("slow", 2500*time.Millisecond, now)
	if got := sched.HedgeDelay("slow"); got != MaxSyncHedgeDelay {
		t.Fatalf("slow HedgeDelay = %v, want max clamp %v", got, MaxSyncHedgeDelay)
	}
	if got := sched.HardHedgeDelay("fast", 0); got != 1200*time.Millisecond {
		t.Fatalf("fast HardHedgeDelay = %v, want 1.2s", got)
	}
	if got := sched.HardHedgeDelay("slow", 0); got != MaxSyncHedgeDelay {
		t.Fatalf("slow HardHedgeDelay = %v, want %v", got, MaxSyncHedgeDelay)
	}
}

func TestPeerSchedulerEWMAAlphaAndP95RTT(t *testing.T) {
	sched := NewPeerScheduler()
	now := time.Unix(1_700_000_000, 0)

	// Sample 1: RTT = 100ms -> ewmaRTT = 100ms, rttVar = 50ms, p95 = 200ms.
	sched.RecordRTT("p1", 100*time.Millisecond, now)
	snap := sched.Snapshot("p1")
	if snap.EWMARTT != 100*time.Millisecond || snap.RTTVar != 50*time.Millisecond || snap.P95RTT != 200*time.Millisecond {
		t.Fatalf("after RTT sample 1: %+v", snap)
	}

	// Sample 2: RTT = 300ms (alpha = 0.25):
	// diff = |300 - 100| = 200ms -> rttVar = 0.75*50 + 0.25*200 = 87.5ms
	// ewmaRTT = 0.75*100 + 0.25*300 = 150ms
	// p95RTT = 150ms + 2*87.5ms = 325ms.
	sched.RecordRTT("p1", 300*time.Millisecond, now.Add(time.Second))
	snap = sched.Snapshot("p1")
	if snap.EWMARTT != 150*time.Millisecond {
		t.Fatalf("EWMARTT = %v, want 150ms", snap.EWMARTT)
	}
	if snap.RTTVar != 87500*time.Microsecond {
		t.Fatalf("RTTVar = %v, want 87.5ms", snap.RTTVar)
	}
	if snap.P95RTT != 325*time.Millisecond {
		t.Fatalf("P95RTT = %v, want 325ms", snap.P95RTT)
	}

	// Verified throughput EWMA (alpha = 0.25):
	// Sample 1: 1,000,000 bytes in 1s -> 1,000,000 B/s.
	sched.RecordVerifiedDelivery("p1", 1_000_000, 100, time.Second, now.Add(2*time.Second))
	// Sample 2: 5,000,000 bytes in 1s -> 0.75*1,000,000 + 0.25*5,000,000 = 2,000,000 B/s.
	sched.RecordVerifiedDelivery("p1", 5_000_000, 100, time.Second, now.Add(3*time.Second))
	snap = sched.Snapshot("p1")
	if math.Abs(snap.BytesPerSec-2_000_000) > 1e-3 {
		t.Fatalf("BytesPerSec = %v, want 2000000", snap.BytesPerSec)
	}
	if snap.VerifiedBlocks != 200 || snap.VerifiedBytes != 6_000_000 {
		t.Fatalf("verified totals = (%d blocks, %d bytes), want (200, 6000000)", snap.VerifiedBlocks, snap.VerifiedBytes)
	}
}

func TestPeerSchedulerExpectedCompletionSpreadsLoadAndPenalizesVarianceAndTimeouts(t *testing.T) {
	sched := NewPeerScheduler()
	now := time.Unix(1_700_000_000, 0)

	// Fast steady peer: RTT consistently 40ms -> after several samples rttVar shrinks.
	for i := 0; i < 8; i++ {
		sched.RecordRTT("fast-steady", 40*time.Millisecond, now)
	}
	sched.RecordVerifiedDelivery("fast-steady", 4*1024*1024, 100, time.Second, now) // 4 MiB/s

	// High-variance peer with similar mean RTT (~40-60ms) but huge jitter spikes.
	sched.RecordRTT("jittery", 20*time.Millisecond, now)
	sched.RecordRTT("jittery", 420*time.Millisecond, now)
	sched.RecordRTT("jittery", 30*time.Millisecond, now)
	sched.RecordRTT("jittery", 410*time.Millisecond, now)
	sched.RecordVerifiedDelivery("jittery", 4*1024*1024, 100, time.Second, now)

	// Second fast steady peer (slightly slower at 60ms RTT, 3 MiB/s).
	for i := 0; i < 8; i++ {
		sched.RecordRTT("fast-2", 60*time.Millisecond, now)
	}
	sched.RecordVerifiedDelivery("fast-2", 3*1024*1024, 100, time.Second, now)

	ecFast0 := sched.ExpectedCompletionAt("fast-steady", DefaultBatchTargetBytes, 0, 0, now)
	ecFast2_0 := sched.ExpectedCompletionAt("fast-2", DefaultBatchTargetBytes, 0, 0, now)
	ecJittery0 := sched.ExpectedCompletionAt("jittery", DefaultBatchTargetBytes, 0, 0, now)

	if !(ecFast0 < ecFast2_0 && ecFast2_0 < ecJittery0) {
		t.Fatalf("expected fast-steady (%v) < fast-2 (%v) < jittery (%v)", ecFast0, ecFast2_0, ecJittery0)
	}

	// Remote-queue scaling: once fast-steady has 2 batches queued in flight,
	// idle fast-2 has lower ExpectedCompletion so load spreads across fast peers.
	ecFastQueued := sched.ExpectedCompletionAt("fast-steady", DefaultBatchTargetBytes, 2, 0, now)
	if !(ecFast2_0 < ecFastQueued) {
		t.Fatalf("expected idle fast-2 (%v) < queued fast-steady with 2 in-flight (%v)", ecFast2_0, ecFastQueued)
	}

	// Verify exact formula: rtt + (1 + inFlight) * max(0.5*rtt, targetBytes/bw)
	p95 := sched.P95RTT("fast-steady")
	bw := sched.Snapshot("fast-steady").BytesPerSec
	// Small payload where 0.5*rtt dominates targetBytes/bw:
	gotSmall := sched.ExpectedCompletionAt("fast-steady", 100, 1, 0, now)
	wantSmall := p95 + 2*(p95/2)
	if gotSmall != wantSmall {
		t.Fatalf("0.5*rtt floor ExpectedCompletion = %v, want %v", gotSmall, wantSmall)
	}
	// Large payload where targetBytes/bw dominates 0.5*rtt:
	largeBytes := int64(8 * 1024 * 1024)
	transfer := time.Duration(float64(largeBytes) / bw * float64(time.Second))
	gotLarge := sched.ExpectedCompletionAt("fast-steady", largeBytes, 1, 0, now)
	wantLarge := p95 + 2*transfer
	if gotLarge != wantLarge {
		t.Fatalf("bandwidth-bound ExpectedCompletion = %v, want %v", gotLarge, wantLarge)
	}

	// Timeout streak + cooldown penalty pushes timed-out peer behind healthy peers,
	// and verified delivery clears the streak.
	sched.RecordTimeout("fast-2", 5*time.Second, now)
	ecTimedOut := sched.ExpectedCompletionAt("fast-2", DefaultBatchTargetBytes, 0, 0, now.Add(time.Second))
	if ecTimedOut < 6*time.Second {
		t.Fatalf("timed-out ExpectedCompletion = %v, expected >= 6s (2s streak + 4s remaining cooldown)", ecTimedOut)
	}
	sched.RecordVerifiedDelivery("fast-2", DefaultBatchTargetBytes, 100, 80*time.Millisecond, now.Add(2*time.Second))
	ecRecovered := sched.ExpectedCompletionAt("fast-2", DefaultBatchTargetBytes, 0, 0, now.Add(2*time.Second))
	if ecRecovered >= 500*time.Millisecond {
		t.Fatalf("recovered ExpectedCompletion = %v, expected < 500ms after streak reset", ecRecovered)
	}
}

func TestPeerSchedulerConcurrentAccessRaceFree(t *testing.T) {
	sched := NewPeerScheduler()
	now := time.Now()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			peerID := fmt.Sprintf("peer-%d", id%4)
			for i := 0; i < 200; i++ {
				ts := now.Add(time.Duration(i) * time.Millisecond)
				sched.SeedRTT(peerID, 40*time.Millisecond, ts)
				sched.RecordRTT(peerID, time.Duration(30+(i%50))*time.Millisecond, ts)
				sched.SetInFlightBatches(peerID, i%3)
				_ = sched.ExpectedCompletionAt(peerID, DefaultBatchTargetBytes, -1, 50*time.Millisecond, ts)
				_ = sched.HedgeDelay(peerID)
				if i%17 == 0 {
					sched.RecordStraggler(peerID, 700*time.Millisecond, 2048, ts)
				} else if i%29 == 0 {
					sched.RecordTimeout(peerID, time.Second, ts)
				} else {
					sched.RecordVerifiedDelivery(peerID, 256*1024, 100, 80*time.Millisecond, ts)
				}
				_ = sched.Snapshot(peerID)
			}
		}(g)
	}
	wg.Wait()
	sched.ClearAllInFlight()
	for i := 0; i < 4; i++ {
		if got := sched.InFlightBatches(fmt.Sprintf("peer-%d", i)); got != 0 {
			t.Fatalf("peer-%d InFlightBatches after ClearAllInFlight = %d, want 0", i, got)
		}
	}
}
