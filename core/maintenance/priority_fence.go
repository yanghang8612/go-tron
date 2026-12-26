package maintenance

import (
	"context"
	"sync/atomic"
	"time"
)

const (
	// DefaultPriorityMaxHold bounds continuous foreground priority hold before
	// opening a mandatory anti-starvation background grant window. Normal 3s tip
	// blocks (15-120ms execution every 3000ms) finish well within this cap and
	// enjoy 100% zero-contention foreground priority.
	DefaultPriorityMaxHold = 200 * time.Millisecond

	// DefaultMinBackgroundGrant is the mandatory window granted to background
	// maintenance (compaction, pruning, snapshot/freezer chunks) once continuous
	// bulk-sync foreground hold reaches DefaultPriorityMaxHold.
	DefaultMinBackgroundGrant = 25 * time.Millisecond
)

// monotonicOrigin is anchored one hour before process start so monotonicNowNano
// always returns a strictly positive integer (> 0), reserving 0 as the unset
// atomic sentinel while using pure user-space monotonic clock deltas (vDSO /
// commpage, zero syscalls).
var monotonicOrigin = time.Now().Add(-time.Hour)

func monotonicNowNano() int64 {
	ns := time.Since(monotonicOrigin).Nanoseconds()
	if ns <= 0 {
		return 1
	}
	return ns
}

var noopFenceExit = func() {}

// BlockInsertPriorityFence is a wait-free, zero-lock, zero-syscall hot-path
// priority coordinator between foreground canonical block insertion and
// background maintenance workers.
//
// Foreground callers call Enter/Exit (or EnterForegroundBlockInsert) without
// ever blocking, acquiring mutexes, allocating on the heap, or issuing kernel
// syscalls. Background workers query ShouldYield or cooperatively pause via
// YieldForForeground(ctx) between work chunks.
//
// Anti-starvation contract:
//   - While foreground execution is active for less than maxHold (200ms),
//     background workers yield immediately.
//   - During continuous bulk sync (either one multi-block session or rapid
//     back-to-back per-block InsertBlock calls with < minBackgroundGrant idle
//     gaps), once continuous foreground hold reaches maxHold (200ms), a
//     mandatory minBackgroundGrant (25ms) window opens during which
//     ShouldYield returns false so background maintenance makes guaranteed
//     progress without stalling foreground execution.
type BlockInsertPriorityFence struct {
	// state packs (gen32 << 32) | (activeCount31 << 1) | anchorReady1 into one
	// atomic word so 0->1 Enter() transitions activeCount to 1 with ready=0 in a
	// single CAS before publishing the refreshed enteredAtNano burst anchor.
	state            atomic.Uint64
	enteredAtNano    atomic.Int64
	lastExitNano     atomic.Int64
	lastYieldEndNano atomic.Int64

	antiStarvationGrants atomic.Uint64
	yieldCount           atomic.Uint64
	yieldWaitNanos       atomic.Int64

	maxHoldNano            int64
	minBackgroundGrantNano int64

	// Test seams (nil in production for zero overhead).
	nowNano  func() int64
	waitStep func(ctx context.Context, d time.Duration) error

	exitFn func()
}

// PriorityFence aliases BlockInsertPriorityFence for ergonomic use across
// maintenance and caller packages.
type PriorityFence = BlockInsertPriorityFence

// PriorityFenceStats snapshots fence state and anti-starvation counters.
type PriorityFenceStats struct {
	ActiveCount          int64
	ForegroundPreempting bool
	InBackgroundGrant    bool
	AntiStarvationGrants uint64
	YieldCount           uint64
	YieldWait            time.Duration
}

var globalPriorityFence = NewBlockInsertPriorityFence()

// GlobalPriorityFence returns the process-wide default block-insert priority
// fence shared with NewHeavyWorkGate instances unless overridden.
func GlobalPriorityFence() *BlockInsertPriorityFence {
	return globalPriorityFence
}

// EnterForegroundBlockInsert marks foreground block insertion on the
// process-wide priority fence and returns a zero-allocation release callback
// intended for `defer`.
func EnterForegroundBlockInsert() func() {
	return globalPriorityFence.EnterForegroundBlockInsert()
}

// NewBlockInsertPriorityFence constructs a fence with the production 200ms
// max-hold cap and 25ms mandatory background grant window.
func NewBlockInsertPriorityFence() *BlockInsertPriorityFence {
	return NewBlockInsertPriorityFenceWithConfig(DefaultPriorityMaxHold, DefaultMinBackgroundGrant)
}

// NewPriorityFence constructs a fence with the production 200ms max-hold cap
// and 25ms mandatory background grant window.
func NewPriorityFence() *PriorityFence {
	return NewBlockInsertPriorityFence()
}

// NewBlockInsertPriorityFenceWithConfig constructs a fence with explicit
// anti-starvation parameters. Non-positive durations fall back to defaults.
func NewBlockInsertPriorityFenceWithConfig(maxHold, minBackgroundGrant time.Duration) *BlockInsertPriorityFence {
	if maxHold <= 0 {
		maxHold = DefaultPriorityMaxHold
	}
	if minBackgroundGrant <= 0 {
		minBackgroundGrant = DefaultMinBackgroundGrant
	}
	f := &BlockInsertPriorityFence{
		maxHoldNano:            maxHold.Nanoseconds(),
		minBackgroundGrantNano: minBackgroundGrant.Nanoseconds(),
	}
	f.exitFn = f.Exit
	return f
}

// NewPriorityFenceWithConfig constructs a fence with explicit anti-starvation
// parameters. Non-positive durations fall back to defaults.
func NewPriorityFenceWithConfig(maxHold, minBackgroundGrant time.Duration) *PriorityFence {
	return NewBlockInsertPriorityFenceWithConfig(maxHold, minBackgroundGrant)
}

func (f *BlockInsertPriorityFence) currentNano() int64 {
	if f != nil && f.nowNano != nil {
		ns := f.nowNano()
		if ns <= 0 {
			return 1
		}
		return ns
	}
	return monotonicNowNano()
}

const priorityFenceCountMask = uint64(0x7fffffff)

func unpackPriorityFenceState(st uint64) (gen uint32, count uint64, ready bool) {
	return uint32(st >> 32), (st >> 1) & priorityFenceCountMask, (st & 1) != 0
}

func packPriorityFenceState(gen uint32, count uint64, ready bool) uint64 {
	var r uint64
	if ready {
		r = 1
	}
	return (uint64(gen) << 32) | ((count & priorityFenceCountMask) << 1) | r
}

// Enter records foreground block-execution entry. Wait-free, zero-lock,
// zero-alloc, zero-syscall. Foreground execution never blocks here.
func (f *BlockInsertPriorityFence) Enter() {
	if f == nil {
		return
	}
	var myGen uint32
	for {
		cur := f.state.Load()
		gen, count, ready := unpackPriorityFenceState(cur)
		if count == 0 {
			myGen = gen + 1
			if myGen == 0 {
				myGen = 1
			}
			// Atomically publish activeCount=1 with anchorReady=0 so concurrent
			// background readers yield immediately without consulting a stale
			// pre-idle enteredAtNano anchor while we initialize the new burst.
			if f.state.CompareAndSwap(cur, packPriorityFenceState(myGen, 1, false)) {
				break
			}
			continue
		}
		nextCount := count + 1
		if nextCount > priorityFenceCountMask {
			nextCount = priorityFenceCountMask
		}
		if f.state.CompareAndSwap(cur, packPriorityFenceState(gen, nextCount, ready)) {
			return
		}
	}

	now := f.currentNano()
	lastExit := f.lastExitNano.Load()
	entered := f.enteredAtNano.Load()
	yieldEnd := f.lastYieldEndNano.Load()

	// Reset the burst anchor only when starting from cold state or after an
	// idle gap of at least minBackgroundGrant (e.g., ~2.9s idle between 3s tip
	// blocks). Rapid back-to-back per-block InsertBlock calls during bulk sync
	// (< 25ms idle gap) preserve enteredAtNano so short blocks accumulate
	// toward the 200ms anti-starvation cap.
	targetEntered := entered
	shouldStore := false
	if entered == 0 || (lastExit > 0 && now-lastExit >= f.minBackgroundGrantNano) {
		targetEntered = now
		if yieldEnd > targetEntered {
			targetEntered = yieldEnd
		}
		shouldStore = true
	} else if yieldEnd > entered && now >= yieldEnd {
		targetEntered = yieldEnd
		shouldStore = true
	}
	if shouldStore {
		if gen, count, _ := unpackPriorityFenceState(f.state.Load()); gen == myGen && count > 0 {
			f.enteredAtNano.Store(targetEntered)
		}
	}

	for {
		cur := f.state.Load()
		gen, count, ready := unpackPriorityFenceState(cur)
		if gen != myGen || count == 0 || ready {
			return
		}
		if f.state.CompareAndSwap(cur, packPriorityFenceState(gen, count, true)) {
			return
		}
	}
}

func (f *BlockInsertPriorityFence) advanceLastExitNano(exitNow int64) {
	for {
		prevExit := f.lastExitNano.Load()
		if exitNow <= prevExit || f.lastExitNano.CompareAndSwap(prevExit, exitNow) {
			return
		}
	}
}

// Exit records foreground block-execution completion. Wait-free, zero-lock,
// zero-alloc, zero-syscall. Safe against unmatched Exit calls.
func (f *BlockInsertPriorityFence) Exit() {
	if f == nil {
		return
	}
	for {
		cur := f.state.Load()
		gen, count, ready := unpackPriorityFenceState(cur)
		if count == 0 {
			return
		}
		nextCount := count - 1
		if nextCount == 0 {
			// Publish monotonic lastExitNano before releasing count 1->0 AND
			// refresh monotonically after winning the CAS so neither an overlapping
			// 1->2->1 exit nor preemption before the 1->0 CAS can leave a stale
			// earlier timestamp to falsely reset a <25ms bulk-sync burst.
			f.advanceLastExitNano(f.currentNano())
			if f.state.CompareAndSwap(cur, packPriorityFenceState(gen, 0, false)) {
				f.advanceLastExitNano(f.currentNano())
				return
			}
			continue
		}
		if f.state.CompareAndSwap(cur, packPriorityFenceState(gen, nextCount, ready)) {
			f.advanceLastExitNano(f.currentNano())
			return
		}
	}
}

// EnterForegroundBlockInsert enters the fence and returns a zero-allocation
// exit callback (`exit := fence.EnterForegroundBlockInsert(); defer exit()`).
func (f *BlockInsertPriorityFence) EnterForegroundBlockInsert() func() {
	if f == nil {
		return noopFenceExit
	}
	f.Enter()
	return f.exitFn
}

// ActiveCount returns the current number of active foreground entrants.
func (f *BlockInsertPriorityFence) ActiveCount() int64 {
	if f == nil {
		return 0
	}
	_, count, _ := unpackPriorityFenceState(f.state.Load())
	return int64(count)
}

// Reset clears dynamic fence state and counters. Intended for isolated tests
// exercising the process-wide fence.
func (f *BlockInsertPriorityFence) Reset() {
	if f == nil {
		return
	}
	f.state.Store(0)
	f.enteredAtNano.Store(0)
	f.lastExitNano.Store(0)
	f.lastYieldEndNano.Store(0)
	f.antiStarvationGrants.Store(0)
	f.yieldCount.Store(0)
	f.yieldWaitNanos.Store(0)
}

func (f *BlockInsertPriorityFence) evaluateAt(now int64) (shouldYield bool, inGrant bool, waitBound time.Duration) {
	if f == nil {
		return false, false, 0
	}
	for {
		st := f.state.Load()
		gen, count, ready := unpackPriorityFenceState(st)
		if count == 0 {
			return false, false, 0
		}
		yieldEnd := f.lastYieldEndNano.Load()
		if now < yieldEnd {
			return false, true, 0
		}
		if !ready {
			// A 0->1 entrant is actively initializing enteredAtNano: yield
			// conservatively without reading stale pre-idle enteredAtNano.
			return true, false, time.Duration(f.maxHoldNano)
		}
		entered := f.enteredAtNano.Load()
		if gen2, count2, ready2 := unpackPriorityFenceState(f.state.Load()); gen2 != gen || count2 == 0 || !ready2 {
			continue
		}
		if entered <= 0 {
			return true, false, time.Duration(f.maxHoldNano)
		}
		if entered < yieldEnd {
			if !f.enteredAtNano.CompareAndSwap(entered, yieldEnd) {
				continue
			}
			entered = yieldEnd
		}
		held := now - entered
		if held < f.maxHoldNano {
			return true, false, time.Duration(f.maxHoldNano - held)
		}
		// Continuous foreground hold reached maxHold: re-verify burst generation
		// and CAS enteredAtNano before opening the mandatory background grant.
		newYieldEnd := now + f.minBackgroundGrantNano
		if gen3, count3, ready3 := unpackPriorityFenceState(f.state.Load()); gen3 != gen || count3 == 0 || !ready3 {
			continue
		}
		if !f.enteredAtNano.CompareAndSwap(entered, newYieldEnd) {
			continue
		}
		for curYield := f.lastYieldEndNano.Load(); curYield < newYieldEnd; curYield = f.lastYieldEndNano.Load() {
			if f.lastYieldEndNano.CompareAndSwap(curYield, newYieldEnd) {
				break
			}
		}
		f.antiStarvationGrants.Add(1)
		return false, true, 0
	}
}

// ShouldYield reports whether background maintenance should defer or pause for
// active foreground block insertion right now. Returns false when foreground is
// idle or during the mandatory anti-starvation background grant window.
func (f *BlockInsertPriorityFence) ShouldYield() bool {
	if f == nil {
		return false
	}
	shouldYield, _, _ := f.evaluateAt(f.currentNano())
	return shouldYield
}

// InBackgroundGrant reports whether an active foreground burst is currently
// inside its mandatory minBackgroundGrant anti-starvation window.
func (f *BlockInsertPriorityFence) InBackgroundGrant() bool {
	if f == nil {
		return false
	}
	_, inGrant, _ := f.evaluateAt(f.currentNano())
	return inGrant
}

// Stats returns a point-in-time diagnostic snapshot of the fence.
func (f *BlockInsertPriorityFence) Stats() PriorityFenceStats {
	if f == nil {
		return PriorityFenceStats{}
	}
	now := f.currentNano()
	shouldYield, inGrant, _ := f.evaluateAt(now)
	return PriorityFenceStats{
		ActiveCount:          f.ActiveCount(),
		ForegroundPreempting: shouldYield,
		InBackgroundGrant:    inGrant,
		AntiStarvationGrants: f.antiStarvationGrants.Load(),
		YieldCount:           f.yieldCount.Load(),
		YieldWait:            time.Duration(f.yieldWaitNanos.Load()),
	}
}

// YieldForForeground cooperatively pauses a background worker until foreground
// block execution finishes, the mandatory anti-starvation background grant
// window opens, or ctx is canceled.
func (f *BlockInsertPriorityFence) YieldForForeground(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if f == nil {
		return nil
	}
	shouldYield, _, remaining := f.evaluateAt(f.currentNano())
	if !shouldYield {
		return nil
	}

	f.yieldCount.Add(1)
	waitStart := f.currentNano()
	defer func() {
		if elapsed := f.currentNano() - waitStart; elapsed > 0 {
			f.yieldWaitNanos.Add(elapsed)
		}
	}()

	pollCap := time.Duration(f.minBackgroundGrantNano) / 16
	if pollCap < 200*time.Microsecond {
		pollCap = 200 * time.Microsecond
	}
	if pollCap > 2*time.Millisecond {
		pollCap = 2 * time.Millisecond
	}

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		step := pollCap
		if remaining > 0 && remaining < step {
			step = remaining
		}
		if step <= 0 {
			step = 100 * time.Microsecond
		}
		if f.waitStep != nil {
			if err := f.waitStep(ctx, step); err != nil {
				return err
			}
		} else {
			if timer == nil {
				timer = time.NewTimer(step)
			} else {
				timer.Reset(step)
			}
			if ctx != nil {
				select {
				case <-ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return ctx.Err()
				case <-timer.C:
				}
			} else {
				<-timer.C
			}
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		shouldYield, _, remaining = f.evaluateAt(f.currentNano())
		if !shouldYield {
			return nil
		}
	}
}

// SetPriorityFence attaches an explicit BlockInsertPriorityFence to g. Passing
// nil disables foreground priority preemption on g.
func (g *HeavyWorkGate) SetPriorityFence(fence *BlockInsertPriorityFence) {
	if g == nil {
		return
	}
	g.priorityFence.Store(fence)
}

// PriorityFence returns the BlockInsertPriorityFence attached to g, or nil.
func (g *HeavyWorkGate) PriorityFence() *BlockInsertPriorityFence {
	if g == nil {
		return nil
	}
	return g.priorityFence.Load()
}

// EnterForegroundBlockInsert marks foreground block execution on g's attached
// priority fence and returns a zero-allocation exit callback.
func (g *HeavyWorkGate) EnterForegroundBlockInsert() func() {
	if g == nil {
		return noopFenceExit
	}
	return g.priorityFence.Load().EnterForegroundBlockInsert()
}

// ShouldYieldForForeground reports whether background work coordinated by g
// should defer or pause between chunks for active foreground block execution.
func (g *HeavyWorkGate) ShouldYieldForForeground() bool {
	if g == nil {
		return false
	}
	return g.priorityFence.Load().ShouldYield()
}

// YieldForForeground cooperatively pauses the calling background maintenance
// worker between chunks while g's priority fence grants foreground priority.
func (g *HeavyWorkGate) YieldForForeground(ctx context.Context) error {
	if g == nil {
		if ctx != nil {
			return ctx.Err()
		}
		return nil
	}
	return g.priorityFence.Load().YieldForForeground(ctx)
}

// RejectedForeground returns the number of gate acquisitions deferred because
// foreground block execution held priority.
func (g *HeavyWorkGate) RejectedForeground() uint64 {
	if g == nil {
		return 0
	}
	return g.rejectedForeground.Load()
}
