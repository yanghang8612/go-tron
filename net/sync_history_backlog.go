package net

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/core/maintenance"
)

// HistoryBacklogAdmissionStatus preserves the operational status surface on
// SyncStatus, populated from BackpressureController.Snapshot().
type HistoryBacklogAdmissionStatus struct {
	Enabled         bool
	Holding         bool
	Reason          string
	HighBlocks      uint64
	LowBlocks       uint64
	HeadBlock       uint64
	EligibleBlock   uint64
	PublishedBlock  uint64
	LagBlocks       uint64
	HeadGapBlocks   uint64
	ObservedAt      time.Time
	CheckedAt       time.Time
	Since           time.Time
	LastError       string
	Checks          uint64
	ProbeErrors     uint64
	HoldTransitions uint64
}

type syncBackpressure struct {
	ctrl          *maintenance.BackpressureController
	releaseTarget *atomic.Pointer[SyncService]
	releaseCancel func()

	// Lifecycle for the background release waiter (started in Start, joined in Stop).
	mu         sync.Mutex
	stopCtx    context.Context
	stopCancel context.CancelFunc
	done       chan struct{}
	waitCh     chan struct{}

	// Transition logging state; green fast path reads loggedHolding atomically
	// without acquiring logMu.
	logMu         sync.Mutex
	loggedInit    bool
	loggedHolding atomic.Bool
	loggedReasons maintenance.BackpressureReason
}

// ConfigureBackpressure attaches a closed-loop BackpressureController to the
// sync service. Must be called before Start. Passing nil or a disabled
// controller disables backpressure admission with zero runtime overhead.
func (ss *SyncService) ConfigureBackpressure(ctrl *maintenance.BackpressureController) error {
	if ss == nil {
		return errors.New("sync backpressure: nil sync service")
	}
	ss.lifecycleMu.Lock()
	defer ss.lifecycleMu.Unlock()
	if ss.backpressureStarted.Load() {
		return errors.New("sync backpressure: configure before Start")
	}
	if prev := ss.backpressure.Load(); prev != nil {
		prev.detachReleaseHook()
		prev.cancelWait()
	}
	if ctrl == nil || !ctrl.Snapshot().Enabled {
		ss.backpressure.Store(nil)
		return nil
	}
	stopCtx, stopCancel := context.WithCancel(context.Background())
	bp := &syncBackpressure{
		ctrl:       ctrl,
		stopCtx:    stopCtx,
		stopCancel: stopCancel,
		waitCh:     make(chan struct{}, 1),
	}
	target := new(atomic.Pointer[SyncService])
	target.Store(ss)
	bp.releaseTarget = target
	ss.backpressure.Store(bp)
	bp.attachReleaseHook()
	return nil
}

// backpressureAdmissionReady refreshes the controller's O(1) probes and reports
// whether foreground bulk import may proceed. When disabled or not configured,
// returns (true, nil) with a single atomic load and zero locks.
func (ss *SyncService) backpressureAdmissionReady(ctx context.Context) (bool, error) {
	if ss == nil {
		return true, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if ss.stopping.Load() {
		return false, context.Canceled
	}
	bp := ss.backpressure.Load()
	if bp == nil || bp.ctrl == nil {
		return true, nil
	}
	if !ss.IsSyncing() || ss.pause.Paused() {
		return true, nil // Existing idle/pause handling still owns these paths.
	}
	ready := bp.ctrl.AdmissionReady()
	if !ready || bp.loggedHolding.Load() {
		bp.logTransition(bp.ctrl.Snapshot())
	}
	return ready, nil
}

// backpressureShouldYieldFast checks the latched hold state with a single
// atomic load so an active drainLoop yields cleanly at the next InsertSession
// chunk boundary without blocking or holding chainmu.
func (ss *SyncService) backpressureShouldYieldFast() bool {
	if ss == nil {
		return false
	}
	bp := ss.backpressure.Load()
	if bp == nil || bp.ctrl == nil {
		return false
	}
	return bp.ctrl.HoldingFast()
}

// waitForBackpressureRelease blocks cleanly on ctrl.WaitUntilReady until
// backpressure clears (<1ms wakeup via NotifyProgress, with PollInterval
// fallback for Pebble L0/memtable and disk-space recovery) or until ctx or
// SyncService.Stop cancels the wait. Callers MUST NOT hold chainmu, an
// InsertSession, or ss.mu, and this method NEVER sets ss.pause.
func (ss *SyncService) waitForBackpressureRelease(ctx context.Context) error {
	if ss == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if ss.stopping.Load() {
		return context.Canceled
	}
	bp := ss.backpressure.Load()
	if bp == nil || bp.ctrl == nil {
		return nil
	}
	stopCtx := bp.stopContext(ss)
	if stopCtx == nil {
		return context.Canceled
	}
	if ctx == stopCtx {
		err := bp.ctrl.WaitUntilReady(stopCtx)
		if err == nil {
			bp.logTransition(bp.ctrl.Snapshot())
		}
		return err
	}
	waitCtx, cancel := context.WithCancel(ctx)
	unregister := context.AfterFunc(stopCtx, cancel)
	defer func() {
		unregister()
		cancel()
	}()
	err := bp.ctrl.WaitUntilReady(waitCtx)
	if err == nil {
		bp.logTransition(bp.ctrl.Snapshot())
	}
	return err
}

func (ss *SyncService) armBackpressureWait() {
	if ss == nil || ss.stopping.Load() {
		return
	}
	if bp := ss.backpressure.Load(); bp != nil {
		bp.armWait()
	}
}

func (ss *SyncService) wakeDrainFromBackpressure() {
	if ss == nil || ss.stopping.Load() || !ss.IsSyncing() || ss.pause.Paused() {
		return
	}
	ss.wakeDrainLoop()
}

func (ss *SyncService) backpressureHolding() bool {
	if ss == nil {
		return false
	}
	bp := ss.backpressure.Load()
	if bp == nil || bp.ctrl == nil {
		return false
	}
	// Never take ss.mu here; Status/reset hold ss.mu. A disconnected session
	// still needs its watchdog, and sticky pause supersedes capacity holds.
	return ss.IsSyncing() && !ss.pause.Paused() && bp.ctrl.HoldingFast()
}

func (ss *SyncService) backpressureStatus() (HistoryBacklogAdmissionStatus, bool, string, maintenance.BackpressureSnapshot) {
	if ss == nil {
		return HistoryBacklogAdmissionStatus{}, false, "", maintenance.BackpressureSnapshot{}
	}
	bp := ss.backpressure.Load()
	if bp == nil || bp.ctrl == nil {
		return HistoryBacklogAdmissionStatus{}, false, "", maintenance.BackpressureSnapshot{}
	}
	snap := bp.ctrl.Snapshot()
	if !snap.Enabled {
		return HistoryBacklogAdmissionStatus{}, false, "", snap
	}
	reason := ""
	histReason := "ready"
	if snap.Holding {
		reason = snap.Reasons.String()
		histReason = reason
	}
	hist := HistoryBacklogAdmissionStatus{
		Enabled:         snap.Enabled,
		Holding:         snap.Holding,
		Reason:          histReason,
		ObservedAt:      snap.EvaluatedAt,
		CheckedAt:       snap.EvaluatedAt,
		Since:           snap.Since,
		HoldTransitions: snap.HoldTransitions,
	}
	return hist, snap.Holding, reason, snap
}

func (bp *syncBackpressure) attachReleaseHook() {
	bp.mu.Lock()
	if bp.releaseCancel == nil && bp.ctrl != nil && bp.releaseTarget != nil {
		target := bp.releaseTarget
		bp.releaseCancel = bp.ctrl.OnReleaseWithCancel(func() {
			if service := target.Load(); service != nil {
				if current := service.backpressure.Load(); current != nil && current.releaseTarget == target {
					current.logTransition(current.ctrl.Snapshot())
					service.wakeDrainFromBackpressure()
				}
			}
		})
	}
	bp.mu.Unlock()
}

func (bp *syncBackpressure) detachReleaseHook() {
	if bp.releaseTarget != nil {
		bp.releaseTarget.Store(nil)
	}
	bp.mu.Lock()
	cancel := bp.releaseCancel
	bp.releaseCancel = nil
	bp.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (bp *syncBackpressure) start(ss *SyncService) {
	bp.releaseTarget.Store(ss)
	bp.attachReleaseHook()
	bp.mu.Lock()
	if bp.done != nil {
		bp.mu.Unlock()
		return
	}
	if bp.stopCtx == nil || bp.stopCtx.Err() != nil {
		bp.stopCtx, bp.stopCancel = context.WithCancel(context.Background())
	}
	ctx := bp.stopCtx
	done := make(chan struct{})
	bp.done = done
	bp.mu.Unlock()

	if bp.ctrl.HoldingFast() {
		bp.armWait()
	}
	go bp.waitLoop(ss, ctx, done)
}

func (bp *syncBackpressure) cancelWait() {
	bp.mu.Lock()
	cancel := bp.stopCancel
	bp.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (bp *syncBackpressure) stop() {
	bp.mu.Lock()
	cancel, done := bp.stopCancel, bp.done
	bp.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
		bp.mu.Lock()
		if bp.done == done {
			bp.done = nil
		}
		bp.mu.Unlock()
	}
}

func (bp *syncBackpressure) stopContext(ss *SyncService) context.Context {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	if ss.stopping.Load() {
		return nil
	}
	if bp.stopCtx == nil || bp.stopCtx.Err() != nil {
		bp.stopCtx, bp.stopCancel = context.WithCancel(context.Background())
	}
	return bp.stopCtx
}

func (bp *syncBackpressure) armWait() {
	select {
	case bp.waitCh <- struct{}{}:
	default:
	}
}

func (bp *syncBackpressure) waitLoop(ss *SyncService, ctx context.Context, done chan struct{}) {
	defer close(done)
	for {
		select {
		case <-ctx.Done():
			return
		case <-bp.waitCh:
			if err := ss.waitForBackpressureRelease(ctx); err != nil {
				return
			}
			ss.wakeDrainFromBackpressure()
		}
	}
}

func (bp *syncBackpressure) logTransition(snap maintenance.BackpressureSnapshot) {
	if bp == nil || !snap.Enabled {
		return
	}
	bp.logMu.Lock()
	changed := false
	if !bp.loggedInit {
		bp.loggedInit = true
		bp.loggedHolding.Store(snap.Holding)
		bp.loggedReasons = snap.Reasons
		changed = snap.Holding
	} else if bp.loggedHolding.Load() != snap.Holding || bp.loggedReasons != snap.Reasons {
		bp.loggedHolding.Store(snap.Holding)
		bp.loggedReasons = snap.Reasons
		changed = true
	}
	bp.logMu.Unlock()
	if changed {
		syncLog.Info("Sync backpressure changed",
			"holding", snap.Holding,
			"reasons", snap.Reasons.String(),
			"stateJournalBytes", snap.StateJournalBytes,
			"stateJournalSteps", snap.StateJournalSteps,
			"callTraceBytes", snap.CallTraceBytes,
			"callTraceEpochs", snap.CallTraceEpochs,
			"chainReadyEpochs", snap.ChainReadyEpochs,
			"chainUnfrozenBytes", snap.ChainUnfrozenBytes,
			"chainDataStalled", snap.ChainDataStalled,
			"chainDataL0", snap.ChainDataL0Sublevels,
			"chainDataMemTableBytes", snap.ChainDataMemTableBytes,
			"chainDataMemTableCount", snap.ChainDataMemTableCount,
			"diskAvailBytes", snap.DiskAvailBytes,
			"holdTransitions", snap.HoldTransitions)
	}
}
