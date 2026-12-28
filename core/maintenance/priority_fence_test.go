package maintenance

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPriorityFenceNilSafety(t *testing.T) {
	var f *PriorityFence
	f.Enter()
	f.Exit()
	exit := f.EnterForegroundBlockInsert()
	exit()
	f.Reset()
	if f.ActiveCount() != 0 || f.ShouldYield() || f.InBackgroundGrant() {
		t.Fatal("nil fence reported active state")
	}
	if err := f.YieldForForeground(context.Background()); err != nil {
		t.Fatalf("nil fence YieldForForeground: %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if !errors.Is(f.YieldForForeground(canceled), context.Canceled) {
		t.Fatal("nil fence ignored canceled context")
	}

	var g *HeavyWorkGate
	gExit := g.EnterForegroundBlockInsert()
	gExit()
	g.SetPriorityFence(nil)
	if g.PriorityFence() != nil || g.ShouldYieldForForeground() || g.RejectedForeground() != 0 {
		t.Fatal("nil gate priority fence unexpected state")
	}
	if err := g.YieldForForeground(context.Background()); err != nil {
		t.Fatalf("nil gate YieldForForeground: %v", err)
	}
	if !errors.Is(g.YieldForForeground(canceled), context.Canceled) {
		t.Fatal("nil gate ignored canceled context")
	}
}

func TestPriorityFenceZeroAllocHotPath(t *testing.T) {
	f := NewPriorityFence()
	allocsEnterExit := testing.AllocsPerRun(1000, func() {
		f.Enter()
		f.Exit()
	})
	if allocsEnterExit != 0 {
		t.Fatalf("Enter/Exit allocs = %v, want 0", allocsEnterExit)
	}

	allocsGuard := testing.AllocsPerRun(1000, func() {
		exit := f.EnterForegroundBlockInsert()
		exit()
	})
	if allocsGuard != 0 {
		t.Fatalf("EnterForegroundBlockInsert allocs = %v, want 0", allocsGuard)
	}

	ctx := context.Background()
	allocsIdleYield := testing.AllocsPerRun(1000, func() {
		if err := f.YieldForForeground(ctx); err != nil {
			t.Fatal(err)
		}
	})
	if allocsIdleYield != 0 {
		t.Fatalf("idle YieldForForeground allocs = %v, want 0", allocsIdleYield)
	}
}

func TestPriorityFence3sTipBlocksEnjoy100PercentPriority(t *testing.T) {
	var nowNano int64 = int64(10 * time.Second)
	f := NewPriorityFence() // 200ms maxHold, 25ms minBackgroundGrant
	f.nowNano = func() int64 { return nowNano }

	blockDurations := []time.Duration{
		15 * time.Millisecond,
		45 * time.Millisecond,
		80 * time.Millisecond,
		120 * time.Millisecond,
		199 * time.Millisecond,
	}

	for cycle := 0; cycle < 20; cycle++ {
		dur := blockDurations[cycle%len(blockDurations)]
		exit := f.EnterForegroundBlockInsert()

		// Throughout the entire tip block execution [0, dur), foreground
		// preempts background 100% of the time with zero anti-starvation grants.
		for elapsed := time.Duration(0); elapsed < dur; elapsed += 5 * time.Millisecond {
			if !f.ShouldYield() || f.InBackgroundGrant() {
				t.Fatalf("cycle %d elapsed %s/%s: expected 100%% foreground priority", cycle, elapsed, dur)
			}
			nowNano += int64(5 * time.Millisecond)
		}
		exit()

		// Throughout the remainder of the 3000ms slot, background is completely unblocked.
		idleSlot := 3000*time.Millisecond - dur
		if f.ShouldYield() || f.ActiveCount() != 0 {
			t.Fatalf("cycle %d post-exit: fence remained active", cycle)
		}
		nowNano += int64(idleSlot)
		if f.ShouldYield() {
			t.Fatalf("cycle %d end-of-slot: fence unexpectedly active", cycle)
		}
	}

	if grants := f.Stats().AntiStarvationGrants; grants != 0 {
		t.Fatalf("3s tip blocks triggered %d anti-starvation grants, want 0", grants)
	}
}

func TestPriorityFenceContinuousBulkSyncAntiStarvationCap(t *testing.T) {
	t.Run("SingleContinuousSession", func(t *testing.T) {
		var nowNano int64 = int64(time.Second)
		f := NewPriorityFenceWithConfig(200*time.Millisecond, 25*time.Millisecond)
		f.nowNano = func() int64 { return nowNano }

		f.Enter()
		defer f.Exit()

		// Window 1: [0, 200ms) -> foreground holds priority.
		for ms := 0; ms < 200; ms += 10 {
			if !f.ShouldYield() || f.InBackgroundGrant() {
				t.Fatalf("at +%dms: expected foreground priority", ms)
			}
			nowNano += int64(10 * time.Millisecond)
		}

		// At +200ms: mandatory 25ms background grant [200ms, 225ms) opens!
		for ms := 200; ms < 225; ms += 5 {
			if f.ShouldYield() || !f.InBackgroundGrant() {
				t.Fatalf("at +%dms: expected mandatory 25ms background grant", ms)
			}
			nowNano += int64(5 * time.Millisecond)
		}
		if grants := f.Stats().AntiStarvationGrants; grants != 1 {
			t.Fatalf("grants after window 1 = %d, want 1", grants)
		}

		// Window 2: [225ms, 425ms) -> foreground automatically regains priority.
		for ms := 225; ms < 425; ms += 10 {
			if !f.ShouldYield() || f.InBackgroundGrant() {
				t.Fatalf("at +%dms: expected resumed foreground priority", ms)
			}
			nowNano += int64(10 * time.Millisecond)
		}

		// At +425ms: second mandatory 25ms background grant [425ms, 450ms) opens!
		if f.ShouldYield() || !f.InBackgroundGrant() {
			t.Fatal("at +425ms: expected second 25ms background grant")
		}
		if grants := f.Stats().AntiStarvationGrants; grants != 2 {
			t.Fatalf("grants after window 2 = %d, want 2", grants)
		}
	})

	t.Run("RapidPerBlockLoopAccumulatesHold", func(t *testing.T) {
		var nowNano int64 = int64(time.Second)
		f := NewPriorityFenceWithConfig(200*time.Millisecond, 25*time.Millisecond)
		f.nowNano = func() int64 { return nowNano }

		// Simulate rapid 5ms per-block InsertBlock calls with 50µs gaps (< 25ms).
		// Even though each block calls Exit() after 5ms, continuous sync must not
		// starve background maintenance!
		grantObserved := false
		postGrantForegroundObserved := false
		for block := 0; block < 70; block++ {
			exit := f.EnterForegroundBlockInsert()
			nowNano += int64(5 * time.Millisecond)
			if !f.ShouldYield() && f.InBackgroundGrant() {
				grantObserved = true
			} else if grantObserved && f.ShouldYield() {
				postGrantForegroundObserved = true
			}
			exit()
			nowNano += int64(50 * time.Microsecond)
		}
		if !grantObserved {
			t.Fatal("rapid per-block bulk sync starved background (never opened 25ms grant)")
		}
		if !postGrantForegroundObserved {
			t.Fatal("foreground priority did not resume after 25ms grant elapsed")
		}
	})

	t.Run("DelayedBackgroundCheckGetsFullGrantWithoutDrift", func(t *testing.T) {
		var nowNano int64 = int64(time.Second)
		f := NewPriorityFenceWithConfig(200*time.Millisecond, 25*time.Millisecond)
		f.nowNano = func() int64 { return nowNano }

		f.Enter()
		defer f.Exit()

		// Background worker doesn't poll until 550ms into continuous sync.
		nowNano += int64(550 * time.Millisecond)
		if f.ShouldYield() || !f.InBackgroundGrant() {
			t.Fatal("delayed background check at 550ms did not receive grant")
		}
		// Full 25ms [550ms, 575ms) must remain granted.
		nowNano += int64(24 * time.Millisecond)
		if f.ShouldYield() {
			t.Fatal("grant expired before 25ms")
		}
		// At 575ms, fresh 200ms foreground window starts.
		nowNano += int64(time.Millisecond)
		if !f.ShouldYield() {
			t.Fatal("foreground did not regain priority at 575ms")
		}
	})
}

func TestPriorityFenceNestedAndUnmatchedExit(t *testing.T) {
	var nowNano int64 = int64(time.Second)
	f := NewPriorityFence()
	f.nowNano = func() int64 { return nowNano }

	// Unmatched Exit must clamp cleanly at 0.
	f.Exit()
	if f.ActiveCount() != 0 {
		t.Fatalf("ActiveCount after unmatched Exit = %d, want 0", f.ActiveCount())
	}

	f.Enter()
	f.Enter()
	if f.ActiveCount() != 2 || !f.ShouldYield() {
		t.Fatal("nested Enter failed")
	}
	f.Exit()
	if f.ActiveCount() != 1 || !f.ShouldYield() {
		t.Fatal("inner Exit prematurely cleared priority")
	}
	f.Exit()
	if f.ActiveCount() != 0 || f.ShouldYield() {
		t.Fatal("outer Exit did not clear priority")
	}
}

func TestHeavyWorkGateDefersAndCooperativelyYieldsForForeground(t *testing.T) {
	var nowNano atomic.Int64
	nowNano.Store(int64(10 * time.Second))

	f := NewPriorityFenceWithConfig(200*time.Millisecond, 25*time.Millisecond)
	f.nowNano = nowNano.Load

	g := NewHeavyWorkGateWithCooldown(15 * time.Second)
	g.now = func() time.Time { return time.Unix(0, nowNano.Load()) }
	g.SetPriorityFence(f)

	// Reserve a turn before foreground enters: foreground deferral must NOT
	// consume the pending reservation or trigger cooldown!
	res := g.ReserveNext(5 * time.Second)
	if res == nil || !res.Active() {
		t.Fatal("expected active reservation")
	}

	exitFG := g.EnterForegroundBlockInsert()
	if g.CanTryAcquire() {
		t.Fatal("CanTryAcquire returned true during foreground priority")
	}
	if _, ok := res.TryAcquire(time.Second); ok {
		t.Fatal("reserved TryAcquire bypassed active foreground priority")
	}
	if !res.Active() {
		t.Fatal("foreground deferral consumed pending reservation")
	}
	if g.CooldownRemaining() != 0 {
		t.Fatalf("foreground deferral started cooldown: %s", g.CooldownRemaining())
	}
	if g.RejectedForeground() != 1 {
		t.Fatalf("RejectedForeground = %d, want 1", g.RejectedForeground())
	}

	// Advance clock to 200ms: mandatory 25ms background grant opens while
	// foreground is STILL active! Reserved maintenance task must now be admitted.
	nowNano.Add(int64(200 * time.Millisecond))
	release, ok := res.TryAcquire(0)
	if !ok {
		t.Fatal("mandatory 25ms background grant failed to admit reserved task")
	}

	// Inside [200ms, 225ms) grant window, YieldForForeground returns immediately.
	if err := g.YieldForForeground(context.Background()); err != nil {
		t.Fatalf("YieldForForeground during grant: %v", err)
	}

	// Advance past 225ms -> foreground priority resumes [225ms, 425ms).
	// Verify YieldForForeground pauses until virtual waitStep advances into
	// the next grant or foreground exits!
	nowNano.Add(int64(30 * time.Millisecond)) // at +230ms
	steps := 0
	f.waitStep = func(ctx context.Context, d time.Duration) error {
		steps++
		nowNano.Add(int64(50 * time.Millisecond))
		return ctx.Err()
	}
	if err := g.YieldForForeground(context.Background()); err != nil {
		t.Fatalf("YieldForForeground wait loop: %v", err)
	}
	if steps == 0 || f.Stats().YieldCount != 1 {
		t.Fatalf("expected YieldForForeground to pause across steps=%d yields=%d", steps, f.Stats().YieldCount)
	}

	release()
	exitFG()
}

func TestPriorityFenceRealConcurrencyAndCancellation(t *testing.T) {
	f := NewPriorityFenceWithConfig(24*time.Millisecond, 10*time.Millisecond)
	g := NewHeavyWorkGate()
	g.SetPriorityFence(f)

	// 1. Context cancellation wakes YieldForForeground immediately.
	exit := f.EnterForegroundBlockInsert()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Millisecond)
	err := g.YieldForForeground(ctx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		exit()
		t.Fatalf("YieldForForeground cancel err = %v, want DeadlineExceeded", err)
	}

	// 2. Concurrent background chunk worker makes guaranteed progress via the
	// anti-starvation grant even while foreground continuously enters/exits!
	exit()

	stopFG := make(chan struct{})
	var fgWg sync.WaitGroup
	for i := 0; i < 2; i++ {
		fgWg.Add(1)
		go func() {
			defer fgWg.Done()
			for {
				select {
				case <-stopFG:
					return
				default:
				}
				done := f.EnterForegroundBlockInsert()
				time.Sleep(300 * time.Microsecond)
				done()
			}
		}()
	}

	bgCtx, bgCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer bgCancel()
	chunksCompleted := 0
	for chunksCompleted < 6 {
		if err := g.YieldForForeground(bgCtx); err != nil {
			close(stopFG)
			fgWg.Wait()
			t.Fatalf("background starved under continuous foreground load: %v", err)
		}
		chunksCompleted++
		// Wait briefly so we cross multiple foreground windows + grants.
		time.Sleep(6 * time.Millisecond)
	}

	close(stopFG)
	fgWg.Wait()

	if f.ActiveCount() != 0 {
		t.Fatalf("ActiveCount after join = %d, want 0", f.ActiveCount())
	}
	if f.Stats().AntiStarvationGrants == 0 {
		t.Fatal("expected at least one anti-starvation grant under sustained foreground load")
	}
}

func TestGlobalPriorityFenceConnectedToNewHeavyWorkGate(t *testing.T) {
	GlobalPriorityFence().Reset()
	defer GlobalPriorityFence().Reset()

	g := NewHeavyWorkGate()
	if g.PriorityFence() != GlobalPriorityFence() {
		t.Fatal("NewHeavyWorkGate did not attach GlobalPriorityFence by default")
	}
	exit := EnterForegroundBlockInsert()
	if g.CanTryAcquire() {
		exit()
		t.Fatal("process-wide EnterForegroundBlockInsert did not preempt NewHeavyWorkGate")
	}
	exit()
	if !g.CanTryAcquire() {
		t.Fatal("exit from process-wide fence did not restore NewHeavyWorkGate")
	}
}

// TestPriorityFenceFailedCASDoesNotOpenSpuriousGrantAtFreshBlockStart verifies
// DSH-F10 / P2-8: when a new foreground block resets enteredAtNano after an
// idle gap >= minBackgroundGrant while a stale past yieldEnd > old entered is
// observed concurrently, evaluateAt must re-read the new enteredAtNano instead
// of adopting the stale yieldEnd and opening a spurious 25ms background grant.
func TestPriorityFenceFailedCASDoesNotOpenSpuriousGrantAtFreshBlockStart(t *testing.T) {
	var now int64 = int64(time.Second)
	f := NewBlockInsertPriorityFenceWithConfig(200*time.Millisecond, 25*time.Millisecond)
	f.nowNano = func() int64 { return now }

	// Burst 1: hold 210ms to open one legitimate grant ending at 1.235s, then exit.
	exit1 := f.EnterForegroundBlockInsert()
	now += int64(210 * time.Millisecond) // 1.210s -> grant [1.210s, 1.235s]
	if f.ShouldYield() || !f.InBackgroundGrant() {
		t.Fatal("expected legitimate anti-starvation grant at 210ms")
	}
	if got := f.Stats().AntiStarvationGrants; got != 1 {
		t.Fatalf("grants = %d, want 1", got)
	}
	exit1()

	// Simulate an interrupted state where enteredAtNano lagged yieldEnd (1.235s)
	// and a fresh foreground block starts 3s later at 4.300s.
	f.enteredAtNano.Store(int64(time.Second + 100*time.Millisecond))
	now = int64(4300 * time.Millisecond)
	f.lastExitNano.Store(int64(1300 * time.Millisecond))

	// Fresh block enters at 4.300s after a 3s idle gap -> must enjoy 100%
	// foreground priority with ZERO spurious anti-starvation grants!
	exit2 := f.EnterForegroundBlockInsert()
	defer exit2()
	if !f.ShouldYield() || f.InBackgroundGrant() {
		t.Fatalf("fresh foreground block lost priority to spurious grant: stats=%+v", f.Stats())
	}
	if got := f.Stats().AntiStarvationGrants; got != 1 {
		t.Fatalf("spurious anti-starvation grant opened at fresh block start: got %d, want 1", got)
	}

	// Also exercise concurrent Enter/Exit + ShouldYield across rapid idle-gap transitions.
	f2 := NewBlockInsertPriorityFenceWithConfig(50*time.Millisecond, 5*time.Millisecond)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 2000; i++ {
			ex := f2.EnterForegroundBlockInsert()
			_ = f2.ShouldYield()
			ex()
		}
	}()
	for i := 0; i < 2000; i++ {
		_ = f2.ShouldYield()
		_ = f2.InBackgroundGrant()
	}
	<-done
}

// TestPriorityFenceEnterResetInterleavingZeroSpuriousGrant covers R2-P2-2:
// during the 0->1 Enter() transition after an idle gap >= minBackgroundGrant,
// concurrent background readers must never observe activeCount==1 paired with a
// stale pre-idle enteredAtNano and open a spurious background grant.
func TestPriorityFenceEnterResetInterleavingZeroSpuriousGrant(t *testing.T) {
	var virtualNow atomic.Int64
	virtualNow.Store(int64(time.Second))

	// maxHold is 10s while each foreground block holds for only 1ms separated by
	// 100ms idle gaps (>= 25ms minBackgroundGrant). A legitimate anti-starvation
	// grant is mathematically impossible; any grant > 0 proves a stale-anchor race!
	f := NewBlockInsertPriorityFenceWithConfig(10*time.Second, 25*time.Millisecond)
	f.nowNano = func() int64 { return virtualNow.Load() }

	// Seed an ancient burst anchor 20s in the past with an idle exit 19s ago.
	virtualNow.Store(int64(25 * time.Second))
	f.enteredAtNano.Store(int64(5 * time.Second))
	f.lastExitNano.Store(int64(6 * time.Second))

	stopBG := make(chan struct{})
	var spuriousInGrant atomic.Uint64
	var bgWG sync.WaitGroup
	for w := 0; w < 6; w++ {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			for {
				select {
				case <-stopBG:
					return
				default:
					if f.InBackgroundGrant() {
						spuriousInGrant.Add(1)
					}
					_ = f.ShouldYield()
				}
			}
		}()
	}

	for iter := 0; iter < 4000; iter++ {
		// Advance virtual clock by 100ms idle gap before each 1ms block.
		virtualNow.Add(int64(100 * time.Millisecond))
		exit := f.EnterForegroundBlockInsert()
		virtualNow.Add(int64(time.Millisecond))
		if !f.ShouldYield() || f.InBackgroundGrant() {
			exit()
			close(stopBG)
			bgWG.Wait()
			t.Fatalf("iter %d: foreground lost priority at fresh block start: stats=%+v", iter, f.Stats())
		}
		exit()
	}

	close(stopBG)
	bgWG.Wait()
	if grants := f.Stats().AntiStarvationGrants; grants != 0 || spuriousInGrant.Load() != 0 {
		t.Fatalf("R2-P2-2 race opened spurious grants: AntiStarvationGrants=%d bgObserved=%d",
			grants, spuriousInGrant.Load())
	}
}

// TestPriorityFenceOverlappingExitTimestampAndCountClamp covers R3-5:
//   - Overlapping 1->2->1->0 exits always advance lastExitNano monotonically so
//     rapid <25ms bulk-sync bursts preserve their burst anchor across overlaps.
//   - 31-bit active count saturates cleanly at priorityFenceCountMask without wrapping.
func TestPriorityFenceOverlappingExitTimestampAndCountClamp(t *testing.T) {
	var now int64 = int64(time.Second)
	f := NewBlockInsertPriorityFenceWithConfig(200*time.Millisecond, 25*time.Millisecond)
	f.nowNano = func() int64 { return now }

	// Entrant A starts at 1.000s; Entrant B overlaps at 1.050s (count=2);
	// Entrant B exits at 1.180s (2->1); Entrant A exits at 1.185s (1->0).
	exitA := f.EnterForegroundBlockInsert()
	now += int64(50 * time.Millisecond)
	exitB := f.EnterForegroundBlockInsert()
	now += int64(130 * time.Millisecond) // 1.180s
	exitB()
	if got := f.lastExitNano.Load(); got != now {
		t.Fatalf("2->1 exit did not update lastExitNano: got %d, want %d", got, now)
	}
	now += int64(5 * time.Millisecond) // 1.185s
	exitA()
	if got := f.lastExitNano.Load(); got != now {
		t.Fatalf("1->0 exit did not update lastExitNano: got %d, want %d", got, now)
	}

	// Next block enters 10ms later (1.195s, < 25ms gap): burst anchor MUST stay
	// at 1.000s so holding 10ms more (1.205s, 205ms cumulative) opens the grant!
	now += int64(10 * time.Millisecond) // 1.195s
	exitC := f.EnterForegroundBlockInsert()
	defer exitC()
	now += int64(10 * time.Millisecond) // 1.205s -> 205ms since 1.000s
	if f.ShouldYield() || !f.InBackgroundGrant() {
		t.Fatalf("expected cumulative burst hold across overlap to open grant at 205ms: stats=%+v", f.Stats())
	}

	// Verify 31-bit count saturation (cannot wrap to 0 on overflow).
	fClamp := NewBlockInsertPriorityFence()
	fClamp.state.Store(packPriorityFenceState(1, priorityFenceCountMask, true))
	fClamp.Enter()
	if got := fClamp.ActiveCount(); got != int64(priorityFenceCountMask) {
		t.Fatalf("saturated ActiveCount = %d, want %d", got, priorityFenceCountMask)
	}
}

func BenchmarkPriorityFenceHotPath(b *testing.B) {
	f := NewPriorityFence()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		exit := f.EnterForegroundBlockInsert()
		exit()
	}
}

func TestHeavyWorkGateCanTryAcquireIgnoringForegroundAndRetryDelay(t *testing.T) {
	f := NewBlockInsertPriorityFenceWithConfig(200*time.Millisecond, 25*time.Millisecond)
	g := NewHeavyWorkGateWithCooldown(time.Second)
	g.SetPriorityFence(f)

	// Idle gate: both hints true, foreground retry delay 0.
	if !g.CanTryAcquire() || !g.CanTryAcquireIgnoringForeground() {
		t.Fatal("expected idle gate to allow acquisition")
	}
	if got := g.ForegroundRetryDelay(); got != 0 {
		t.Fatalf("idle ForegroundRetryDelay = %v, want 0", got)
	}

	// Active foreground hold: CanTryAcquire is false, CanTryAcquireIgnoringForeground
	// stays true (preventing directV2Lease.yield livelock), and ForegroundRetryDelay
	// returns the short 225ms fence cycle delay.
	exitFG := f.EnterForegroundBlockInsert()
	if g.CanTryAcquire() {
		exitFG()
		t.Fatal("expected CanTryAcquire=false during active foreground hold")
	}
	if !g.CanTryAcquireIgnoringForeground() {
		exitFG()
		t.Fatal("expected CanTryAcquireIgnoringForeground=true during active foreground hold")
	}
	if got := g.ForegroundRetryDelay(); got != DefaultPriorityMaxHold+DefaultMinBackgroundGrant {
		exitFG()
		t.Fatalf("ForegroundRetryDelay = %v, want %v", got, DefaultPriorityMaxHold+DefaultMinBackgroundGrant)
	}
	exitFG()

	// Verify HeavyWorkCallTrace owner identity is preserved (not clamped).
	release, ok := g.TryAcquireNamed(HeavyWorkCallTrace)
	if !ok {
		t.Fatal("expected TryAcquireNamed(HeavyWorkCallTrace) to succeed when idle")
	}
	if obs := g.Observation(); obs.Owner != HeavyWorkCallTrace {
		release()
		t.Fatalf("Observation.Owner = %v, want HeavyWorkCallTrace (%v)", obs.Owner, HeavyWorkCallTrace)
	}
	if g.CanTryAcquireIgnoringForeground() {
		release()
		t.Fatal("expected CanTryAcquireIgnoringForeground=false while gate token is held")
	}
	if got := g.ForegroundRetryDelay(); got != 0 {
		release()
		t.Fatalf("held gate ForegroundRetryDelay = %v, want 0", got)
	}
	release()
}
