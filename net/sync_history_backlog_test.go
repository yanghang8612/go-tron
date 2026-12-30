package net

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
)

func TestBackpressureConfigurationAndDisabledFastPath(t *testing.T) {
	if err := (*SyncService)(nil).ConfigureBackpressure(nil); err == nil {
		t.Fatal("nil SyncService accepted ConfigureBackpressure")
	}

	var probeCalls atomic.Int32
	disabledCtrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled: false,
		Probes: maintenance.BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) {
				probeCalls.Add(1)
				return 1 << 40, 100
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController(disabled): %v", err)
	}

	ss := NewSyncService(makeTestChain(t), nil)
	if err := ss.ConfigureBackpressure(disabledCtrl); err != nil {
		t.Fatalf("ConfigureBackpressure(disabled): %v", err)
	}
	if ss.backpressure.Load() != nil {
		t.Fatal("disabled controller should leave sync backpressure unset")
	}

	// Reconfiguring before Start (enabled -> nil) must not retain stale state.
	var steps atomic.Uint64
	steps.Store(20)
	enabledCtrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:               true,
		StateJournalHighSteps: 16,
		StateJournalLowSteps:  8,
		Probes: maintenance.BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) { return 0, steps.Load() },
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController(enabled): %v", err)
	}
	if err := ss.ConfigureBackpressure(enabledCtrl); err != nil {
		t.Fatalf("ConfigureBackpressure(enabled): %v", err)
	}
	if err := ss.ConfigureBackpressure(nil); err != nil {
		t.Fatalf("ConfigureBackpressure(nil): %v", err)
	}
	// Triggering old controller release must be a harmless no-op after clearing.
	_ = enabledCtrl.Evaluate()
	steps.Store(0)
	enabledCtrl.NotifyProgress()

	ss.Start()
	t.Cleanup(ss.Stop)

	ready, err := ss.backpressureAdmissionReady(context.Background())
	if err != nil || !ready {
		t.Fatalf("backpressureAdmissionReady(disabled) = (%v, %v), want (true, nil)", ready, err)
	}
	if ss.backpressureShouldYieldFast() {
		t.Fatal("backpressureShouldYieldFast(disabled) = true, want false")
	}
	if err := ss.waitForBackpressureRelease(context.Background()); err != nil {
		t.Fatalf("waitForBackpressureRelease(disabled) = %v, want nil", err)
	}
	status := ss.Status()
	if status.BackpressureHolding || status.BackpressureReason != "" || status.HistoryBacklog.Enabled {
		t.Fatalf("disabled mode reported backpressure status: %+v", status)
	}
	if probeCalls.Load() != 0 {
		t.Fatalf("disabled controller invoked probes %d times, want 0", probeCalls.Load())
	}
	if err := ss.ConfigureBackpressure(enabledCtrl); err == nil {
		t.Fatal("ConfigureBackpressure after Start accepted")
	}
}

func TestBackpressureAllDimensionsHoldAndHysteresis(t *testing.T) {
	var (
		stateBytes  atomic.Uint64
		stateSteps  atomic.Uint64
		ctBytes     atomic.Uint64
		ctEpochs    atomic.Uint64
		chainEpochs atomic.Uint64
		chainBytes  atomic.Uint64
		stalled     atomic.Bool
		diskAvail   atomic.Uint64
	)
	diskAvail.Store(100 << 30)

	ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:               true,
		StateJournalHighBytes: 1000,
		StateJournalLowBytes:  500,
		StateJournalHighSteps: 16,
		StateJournalLowSteps:  8,
		CallTraceHighEpochs:   3,
		CallTraceLowEpochs:    1,
		CallTraceHighBytes:    2000,
		CallTraceLowBytes:     1000,
		ChainEpochHighEpochs:  2,
		ChainEpochLowEpochs:   1,
		ChainEpochHighBytes:   3000,
		ChainEpochLowBytes:    1500,
		MinFreeHighBytes:      2 << 30,
		MinFreeLowBytes:       4 << 30,
		PollInterval:          10 * time.Second,
		Probes: maintenance.BackpressureProbes{
			StateJournalBacklog:     func() (uint64, uint64) { return stateBytes.Load(), stateSteps.Load() },
			CallTraceJournalBacklog: func() (uint64, uint64) { return ctBytes.Load(), ctEpochs.Load() },
			ChainEpochBacklog:       func() (uint64, uint64) { return chainEpochs.Load(), chainBytes.Load() },
			ChainDataPressure: func() maintenance.StoragePressure {
				return maintenance.StoragePressure{
					Available:                   true,
					SampledAt:                   time.Now(),
					WriteStalled:                stalled.Load(),
					L0StopWritesThreshold:       12,
					MemTableStopWritesThreshold: 8,
				}
			},
			DiskAvailBytes: func() (uint64, uint64, bool) {
				return diskAvail.Load(), 100 << 30, true
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	ss := NewSyncService(makeTestChain(t), nil)
	if err := ss.ConfigureBackpressure(ctrl); err != nil {
		t.Fatalf("ConfigureBackpressure: %v", err)
	}
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()

	checkDimension := func(name, wantReason string, triggerHigh, setMid, setLow func()) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			if ready, err := ss.backpressureAdmissionReady(context.Background()); err != nil || !ready {
				t.Fatalf("expected green before trigger, got (%v, %v)", ready, err)
			}
			triggerHigh()
			if ready, err := ss.backpressureAdmissionReady(context.Background()); err != nil || ready {
				t.Fatalf("expected hold at high watermark, got (%v, %v)", ready, err)
			}
			if !ss.backpressureShouldYieldFast() || !ss.StallRecoveryBlocked() || ss.IsPaused() {
				t.Fatalf("expected HoldingFast=true, StallRecoveryBlocked=true, IsPaused=false")
			}
			st := ss.Status()
			if !st.BackpressureHolding || st.BackpressureReason != wantReason || !st.HistoryBacklog.Enabled || !st.HistoryBacklog.Holding {
				t.Fatalf("unexpected status under hold: holding=%v reason=%q hist=%+v", st.BackpressureHolding, st.BackpressureReason, st.HistoryBacklog)
			}

			if setMid != nil {
				setMid()
				if ready, err := ss.backpressureAdmissionReady(context.Background()); err != nil || ready {
					t.Fatalf("released prematurely in hysteresis band: (%v, %v)", ready, err)
				}
			}

			// Disk and Pebble are sampled asynchronously. Wait for this
			// transition before changing the next dimension's probes.
			released := make(chan struct{}, 1)
			cancel := ctrl.OnReleaseWithCancel(func() { released <- struct{}{} })
			defer cancel()
			setLow()
			ctrl.NotifyProgress()
			select {
			case <-released:
			case <-time.After(2 * time.Second):
				t.Fatalf("no release at low watermark: %+v", ctrl.Snapshot())
			}
			if ss.backpressureShouldYieldFast() || ss.StallRecoveryBlocked() {
				t.Fatalf("failed to release at low watermark: %+v", ss.Status().Backpressure)
			}
			if ready, err := ss.backpressureAdmissionReady(context.Background()); err != nil || !ready {
				t.Fatalf("expected green after low watermark, got (%v, %v)", ready, err)
			}
			st = ss.Status()
			if st.BackpressureHolding || st.BackpressureReason != "" {
				t.Fatalf("unexpected status after release: holding=%v reason=%q", st.BackpressureHolding, st.BackpressureReason)
			}
		})
	}

	checkDimension("state-journal-bytes", "state-journal",
		func() { stateBytes.Store(1000) },
		func() { stateBytes.Store(700) },
		func() { stateBytes.Store(500) },
	)
	checkDimension("state-journal-steps", "state-journal",
		func() { stateSteps.Store(16) },
		func() { stateSteps.Store(12) },
		func() { stateSteps.Store(8) },
	)
	checkDimension("calltrace-epochs", "calltrace-journal",
		func() { ctEpochs.Store(3) },
		func() { ctEpochs.Store(2) },
		func() { ctEpochs.Store(1) },
	)
	checkDimension("chain-epoch-epochs", "chain-epoch",
		func() { chainEpochs.Store(2) },
		nil,
		func() { chainEpochs.Store(1) },
	)
	checkDimension("chaindata-pebble-stall", "chaindata-pebble",
		func() { stalled.Store(true) },
		nil,
		func() { stalled.Store(false) },
	)
	checkDimension("disk-space", "disk-space",
		func() { diskAvail.Store(1 << 30) },
		func() { diskAvail.Store(3 << 30) },
		func() { diskAvail.Store(4 << 30) },
	)

	// Multi-dimension latch: clearing only one dimension keeps Holding true.
	stateSteps.Store(16)
	chainEpochs.Store(2)
	if ready, err := ss.backpressureAdmissionReady(context.Background()); err != nil || ready {
		t.Fatalf("expected multi-dimension hold, got (%v, %v)", ready, err)
	}
	if got := ss.Status().BackpressureReason; got != "state-journal,chain-epoch" {
		t.Fatalf("multi-dimension reason = %q, want state-journal,chain-epoch", got)
	}
	stateSteps.Store(0)
	ctrl.NotifyProgress()
	if !ss.backpressureShouldYieldFast() || ss.Status().BackpressureReason != "chain-epoch" {
		t.Fatalf("expected chain-epoch still latched: %+v", ss.Status().Backpressure)
	}
	chainEpochs.Store(0)
	ctrl.NotifyProgress()
	if ss.backpressureShouldYieldFast() {
		t.Fatal("expected release after all latched dimensions cleared")
	}
}

func TestBackpressureWaitForReleaseNotifyProgressSub50ms(t *testing.T) {
	var stateSteps atomic.Uint64
	stateSteps.Store(16)

	ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:               true,
		StateJournalHighSteps: 16,
		StateJournalLowSteps:  8,
		PollInterval:          10 * time.Second, // deliberately huge to prove NotifyProgress wakes immediately
		Probes: maintenance.BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) { return 0, stateSteps.Load() },
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	ss := NewSyncService(makeTestChain(t), nil)
	if err := ss.ConfigureBackpressure(ctrl); err != nil {
		t.Fatalf("ConfigureBackpressure: %v", err)
	}
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()

	if ready, err := ss.backpressureAdmissionReady(context.Background()); err != nil || ready {
		t.Fatalf("expected hold, got (%v, %v)", ready, err)
	}

	// Verify caller ctx cancellation unblocks waitForBackpressureRelease immediately.
	cancelCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := ss.waitForBackpressureRelease(cancelCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waitForBackpressureRelease(timeout) = %v, want DeadlineExceeded", err)
	}

	// Verify NotifyProgress wakes waitForBackpressureRelease in <50ms.
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- ss.waitForBackpressureRelease(context.Background())
	}()
	time.Sleep(15 * time.Millisecond)

	start := time.Now()
	stateSteps.Store(8)
	ctrl.NotifyProgress()

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("waitForBackpressureRelease returned error: %v", err)
		}
		if elapsed := time.Since(start); elapsed >= 50*time.Millisecond {
			t.Fatalf("NotifyProgress wakeup latency = %v, want <50ms", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("waitForBackpressureRelease did not wake on NotifyProgress")
	}
}

func TestBackpressureRealServiceHoldMidSessionYieldAndResume(t *testing.T) {
	for _, depth := range []int{0, 4} {
		t.Run(fmt.Sprintf("depth=%d", depth), func(t *testing.T) {
			t.Setenv("GTRON_ASYNC_COMMIT_DEPTH", "4")
			bc := makeTestChain(t)
			if depth > 0 {
				bc.SetAsyncCommit(true)
			}
			ss := NewSyncService(bc, nil)
			if err := ss.SetImportBatchSize(2); err != nil {
				t.Fatalf("SetImportBatchSize: %v", err)
			}

			var stateSteps atomic.Uint64
			ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
				Enabled:               true,
				StateJournalHighSteps: 16,
				StateJournalLowSteps:  8,
				PollInterval:          10 * time.Second, // prove NotifyProgress drives resume, not polling
				Probes: maintenance.BackpressureProbes{
					StateJournalBacklog: func() (uint64, uint64) { return 0, stateSteps.Load() },
				},
			})
			if err != nil {
				t.Fatalf("NewBackpressureController: %v", err)
			}
			if err := ss.ConfigureBackpressure(ctrl); err != nil {
				t.Fatalf("ConfigureBackpressure: %v", err)
			}

			parent := bc.CurrentBlock().Hash()
			var last *types.Block
			for n := int64(1); n <= 6; n++ {
				blk := stubBlock(n, parent)
				if err := rawdb.WriteSyncStagedBlock(bc.DB(), blk); err != nil {
					t.Fatalf("WriteSyncStagedBlock(%d): %v", n, err)
				}
				parent = blk.Hash()
				last = blk
			}

			batch2Entered := make(chan time.Time, 1)
			var batchCalls atomic.Int32
			beforeBatch := func() {
				switch batchCalls.Add(1) {
				case 1:
					// Simulate ArchiveJournal crossing high watermark during batch 1
					// (synchronously on the drain goroutine so depth=0 and depth=4
					// deterministically yield right at the batch 1 chunk boundary).
					stateSteps.Store(16)
				case 2:
					select {
					case batch2Entered <- time.Now():
					default:
					}
				}
			}
			ss.testBeforeImportBatch.Store(&beforeBatch)
			t.Cleanup(func() { ss.testBeforeImportBatch.Store(nil) })

			ss.mu.Lock()
			ss.initSessionLocked(time.Now())
			ss.mu.Unlock()
			ss.Start()
			t.Cleanup(ss.Stop)

			ss.drainBufferedBlocks()
			ss.waitForDrain()

			// Must have yielded cleanly at the chunk boundary after batch 1 (block 2),
			// executed sess.Finish(), released InsertSession/chainmu, and NOT set pause.
			if got := bc.CurrentBlock().Number(); got != 2 {
				t.Fatalf("head after mid-session backpressure yield = %d, want 2", got)
			}
			assertSyncPipelineProgress(t, bc.DB(), bc.CurrentBlock())
			if !ss.StallRecoveryBlocked() || ss.IsPaused() || !ss.IsSyncing() {
				t.Fatalf("unexpected sync state under backpressure: blocked=%v paused=%v syncing=%v",
					ss.StallRecoveryBlocked(), ss.IsPaused(), ss.IsSyncing())
			}

			// Prove InsertSession / chainmu are completely free while held (zero deadlock
			// for background workers or concurrent chain operations).
			bgSess := bc.BeginInsertSession()
			if err := bgSess.Finish(); err != nil {
				t.Fatalf("background InsertSession while held failed: %v", err)
			}

			// Reentrant drains and watchdog stall recovery must respect the hold.
			var wg sync.WaitGroup
			for i := 0; i < 30; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ss.drainBufferedBlocks()
				}()
			}
			wg.Wait()
			ss.RecoverStalledFetch()
			if got := bc.CurrentBlock().Number(); got != 2 {
				t.Fatalf("reentrant drain/watchdog escaped backpressure hold: head=%d", got)
			}
			if _, exists, err := rawdb.ReadSyncStagedBlock(bc.DB(), 6); err != nil || !exists {
				t.Fatalf("held staged block #6 disappeared: exists=%v err=%v", exists, err)
			}

			// Simulate Tier-0 worker reclaiming extents below low watermark and calling NotifyProgress().
			notifyAt := time.Now()
			stateSteps.Store(8)
			ctrl.NotifyProgress()

			select {
			case resumedAt := <-batch2Entered:
				if latency := resumedAt.Sub(notifyAt); latency >= 50*time.Millisecond {
					t.Fatalf("foreground drain resume latency after NotifyProgress = %v, want <50ms", latency)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("foreground drain did not resume after NotifyProgress: %+v", ss.Status().Backpressure)
			}

			if !waitUntil(2*time.Second, func() bool { return bc.CurrentBlock().Number() == 6 }) {
				t.Fatalf("did not import remaining blocks 3..6: head=%d status=%+v", bc.CurrentBlock().Number(), ss.Status())
			}
			ss.waitForDrain()
			assertSyncPipelineProgress(t, bc.DB(), last)
			if ss.StallRecoveryBlocked() || ss.IsPaused() {
				t.Fatalf("completed import retained hold or pause: blocked=%v paused=%v", ss.StallRecoveryBlocked(), ss.IsPaused())
			}
		})
	}
}

func TestBackpressureChainDataPebbleFallbackPollRecovery(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	var stalled atomic.Bool
	stalled.Store(true)
	ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:      true,
		PollInterval: 20 * time.Millisecond,
		Probes: maintenance.BackpressureProbes{
			ChainDataPressure: func() maintenance.StoragePressure {
				return maintenance.StoragePressure{
					Available:                   true,
					SampledAt:                   time.Now(),
					WriteStalled:                stalled.Load(),
					L0StopWritesThreshold:       12,
					MemTableStopWritesThreshold: 8,
				}
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}
	if err := ss.ConfigureBackpressure(ctrl); err != nil {
		t.Fatalf("ConfigureBackpressure: %v", err)
	}

	b1 := stubBlock(1, bc.CurrentBlock().Hash())
	b2 := stubBlock(2, b1.Hash())
	for _, blk := range []*types.Block{b1, b2} {
		if err := rawdb.WriteSyncStagedBlock(bc.DB(), blk); err != nil {
			t.Fatalf("WriteSyncStagedBlock(%d): %v", blk.Number(), err)
		}
	}

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	ss.Start()
	t.Cleanup(ss.Stop)

	ss.drainBufferedBlocks()
	if bc.CurrentBlock().Number() != 0 || !ss.StallRecoveryBlocked() || ss.IsPaused() {
		t.Fatalf("expected Pebble stall hold at block 0: head=%d blocked=%v paused=%v",
			bc.CurrentBlock().Number(), ss.StallRecoveryBlocked(), ss.IsPaused())
	}

	// Clear Pebble write stall WITHOUT calling NotifyProgress; WaitUntilReady's
	// PollInterval fallback must observe recovery and wake the foreground drain.
	stalled.Store(false)
	if !waitUntil(2*time.Second, func() bool { return bc.CurrentBlock().Number() == 2 }) {
		t.Fatalf("fallback poll did not resume after Pebble stall cleared: head=%d status=%+v",
			bc.CurrentBlock().Number(), ss.Status())
	}
	ss.waitForDrain()
	assertSyncPipelineProgress(t, bc.DB(), b2)
}

func TestBackpressureBackgroundWorkersUnobstructedZeroDeadlock(t *testing.T) {
	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	if err := ss.SetImportBatchSize(2); err != nil {
		t.Fatalf("SetImportBatchSize: %v", err)
	}

	var (
		stateSteps  atomic.Uint64
		ctEpochs    atomic.Uint64
		chainEpochs atomic.Uint64
	)
	ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:               true,
		StateJournalHighSteps: 4,
		StateJournalLowSteps:  1,
		CallTraceHighEpochs:   2,
		CallTraceLowEpochs:    1,
		ChainEpochHighEpochs:  2,
		ChainEpochLowEpochs:   1,
		PollInterval:          10 * time.Second,
		Probes: maintenance.BackpressureProbes{
			StateJournalBacklog:     func() (uint64, uint64) { return 0, stateSteps.Load() },
			CallTraceJournalBacklog: func() (uint64, uint64) { return 0, ctEpochs.Load() },
			ChainEpochBacklog:       func() (uint64, uint64) { return chainEpochs.Load(), 0 },
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}
	if err := ss.ConfigureBackpressure(ctrl); err != nil {
		t.Fatalf("ConfigureBackpressure: %v", err)
	}

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:     3 << 30,
		SyncMaxCPUWorkers:  10,
		IdleMaxCPUWorkers:  14,
		SyncActive:         ss.IsSyncing,
		HasTier0Backlog:    ctrl.HasTier0Backlog,
		BackpressureActive: ctrl.HoldingFast,
	})

	const totalBlocks = 16
	parent := bc.CurrentBlock().Hash()
	var last *types.Block
	for n := int64(1); n <= totalBlocks; n++ {
		blk := stubBlock(n, parent)
		if err := rawdb.WriteSyncStagedBlock(bc.DB(), blk); err != nil {
			t.Fatalf("WriteSyncStagedBlock(%d): %v", n, err)
		}
		parent = blk.Hash()
		last = blk
	}

	// Each imported block generates drainable backlog across all 3 Tier-0 lanes.
	workerWake := make(chan struct{}, 1)
	signalWorkers := func() {
		select {
		case workerWake <- struct{}{}:
		default:
		}
	}
	bc.AddBlockHook(func(block *types.Block) {
		stateSteps.Add(2)
		if block.Number()%2 == 0 {
			ctEpochs.Add(1)
			chainEpochs.Add(1)
		}
		signalWorkers()
	})

	workerCtx, workerCancel := context.WithCancel(context.Background())
	var workerWG sync.WaitGroup
	var tier0Runs atomic.Int32
	spawnTier0 := func(lane maintenance.LaneID, mem uint64, cpu int, counter *atomic.Uint64) {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-workerCtx.Done():
					return
				case <-workerWake:
				case <-ticker.C:
				}
				if counter.Load() == 0 {
					continue
				}
				lease, err := sched.Acquire(workerCtx, maintenance.ResourceRequest{
					Lane:          lane,
					MemoryBytes:   mem,
					CPUWorkers:    cpu,
					MinCPUWorkers: 1,
				})
				if err != nil {
					return
				}
				if lease.ShouldYield() {
					t.Errorf("Tier-0 lane %s yielded during backpressure!", lane)
				}
				// Drain one unit and notify controller.
				for {
					cur := counter.Load()
					if cur == 0 || counter.CompareAndSwap(cur, cur-1) {
						break
					}
				}
				tier0Runs.Add(1)
				lease.Release()
				ctrl.NotifyProgress()
			}
		}()
	}
	spawnTier0(maintenance.LaneStateHistory, 1536<<20, 4, &stateSteps)
	spawnTier0(maintenance.LaneCallTraces, 512<<20, 2, &ctEpochs)
	spawnTier0(maintenance.LaneChainEpoch, 512<<20, 4, &chainEpochs)

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	ss.Start()
	t.Cleanup(func() {
		workerCancel()
		workerWG.Wait()
		ss.Stop()
	})

	ss.triggerDrain()

	if !waitUntil(5*time.Second, func() bool { return bc.CurrentBlock().Number() == totalBlocks }) {
		t.Fatalf("closed-loop sync stalled/deadlocked: head=%d/%d status=%+v",
			bc.CurrentBlock().Number(), totalBlocks, ss.Status())
	}
	ss.waitForDrain()
	assertSyncPipelineProgress(t, bc.DB(), last)

	if ss.IsPaused() {
		t.Fatal("SyncService unexpectedly entered pause during closed-loop backpressure")
	}
	if tier0Runs.Load() == 0 {
		t.Fatal("expected Tier-0 workers to run concurrently and drain backlog")
	}
	if snap := ctrl.Snapshot(); snap.HoldTransitions == 0 {
		t.Fatalf("expected at least one backpressure hold/release transition, got %+v", snap)
	}
}

func TestBackpressureStopExitsImmediatelyWhileHeld(t *testing.T) {
	t.Run("waitLoop_and_restart", func(t *testing.T) {
		var stateSteps atomic.Uint64
		stateSteps.Store(16)
		ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
			Enabled:               true,
			StateJournalHighSteps: 16,
			StateJournalLowSteps:  8,
			PollInterval:          30 * time.Second, // huge poll interval to prove Stop cancels immediately
			Probes: maintenance.BackpressureProbes{
				StateJournalBacklog: func() (uint64, uint64) { return 0, stateSteps.Load() },
			},
		})
		if err != nil {
			t.Fatalf("NewBackpressureController: %v", err)
		}

		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		if err := ss.ConfigureBackpressure(ctrl); err != nil {
			t.Fatalf("ConfigureBackpressure: %v", err)
		}
		if err := rawdb.WriteSyncStagedBlock(bc.DB(), stubBlock(1, bc.CurrentBlock().Hash())); err != nil {
			t.Fatal(err)
		}
		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ss.mu.Unlock()
		ss.Start()

		// Trigger drain so bp.waitLoop enters waitForBackpressureRelease (blocked on 30s poll).
		ss.drainBufferedBlocks()
		if !ss.StallRecoveryBlocked() {
			t.Fatal("expected backpressure hold")
		}

		// Also spawn a direct waitForBackpressureRelease caller to prove Stop unblocks it too.
		directErr := make(chan error, 1)
		go func() {
			directErr <- ss.waitForBackpressureRelease(context.Background())
		}()
		time.Sleep(15 * time.Millisecond)

		stopStart := time.Now()
		stopped := make(chan struct{})
		go func() {
			ss.Stop()
			close(stopped)
		}()

		select {
		case <-stopped:
			if elapsed := time.Since(stopStart); elapsed >= 500*time.Millisecond {
				t.Fatalf("Stop took too long while held in backpressure: %v", elapsed)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Stop blocked while held in backpressure wait")
		}

		select {
		case err := <-directErr:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("direct waitForBackpressureRelease on Stop = %v, want context.Canceled", err)
			}
		case <-time.After(time.Second):
			t.Fatal("direct waitForBackpressureRelease did not unblock on Stop")
		}

		// Idempotent Stop + clean restart + Stop must not leak waiter goroutines.
		ss.Stop()
		ss.Start()
		ss.Stop()
		if bp := ss.backpressure.Load(); bp == nil || bp.done != nil {
			t.Fatal("Stop/restart leaked backpressure waiter goroutine")
		}
	})

	t.Run("stop_quiesces_resumed_drain_at_batch_boundary", func(t *testing.T) {
		bc := makeTestChain(t)
		ss := NewSyncService(bc, nil)
		if err := ss.SetImportBatchSize(2); err != nil {
			t.Fatal(err)
		}
		var stateSteps atomic.Uint64
		stateSteps.Store(16)
		ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
			Enabled:               true,
			StateJournalHighSteps: 16,
			StateJournalLowSteps:  8,
			PollInterval:          10 * time.Second,
			Probes: maintenance.BackpressureProbes{
				StateJournalBacklog: func() (uint64, uint64) { return 0, stateSteps.Load() },
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := ss.ConfigureBackpressure(ctrl); err != nil {
			t.Fatal(err)
		}

		parent := bc.CurrentBlock().Hash()
		for n := int64(1); n <= 6; n++ {
			blk := stubBlock(n, parent)
			if err := rawdb.WriteSyncStagedBlock(bc.DB(), blk); err != nil {
				t.Fatal(err)
			}
			parent = blk.Hash()
		}

		entered, release := make(chan struct{}), make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		bc.AddBlockHook(func(block *types.Block) {
			if block.Number() == 1 {
				close(entered)
				<-release
			}
		})

		ss.mu.Lock()
		ss.initSessionLocked(time.Now())
		ss.mu.Unlock()
		ss.Start()
		t.Cleanup(func() { unblock(); ss.Stop() })

		ss.drainBufferedBlocks() // Establish hold.
		stateSteps.Store(8)
		ctrl.NotifyProgress() // Wake drain via OnRelease/waitLoop.

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("resumed drain did not enter import batch")
		}

		stopped := make(chan struct{})
		go func() {
			ss.Stop()
			close(stopped)
		}()
		if !waitUntil(2*time.Second, func() bool { return ss.stopping.Load() }) {
			t.Error("Stop did not mark service stopping before joining drain")
		}
		if _, ok, err := rawdb.ReadSyncStagedBlock(bc.DB(), 6); err != nil || !ok {
			t.Errorf("Stop deleted staged bodies before import barrier: ok=%v err=%v", ok, err)
		}
		unblock()

		select {
		case <-stopped:
		case <-time.After(3 * time.Second):
			t.Fatal("Stop did not join after selected batch finished")
		}
		if ss.IsSyncing() {
			t.Fatal("Stop left sync session active")
		}
		if got := bc.CurrentBlock().Number(); got != 2 {
			t.Fatalf("Stop imported beyond selected two-block batch: head=%d", got)
		}
		assertSyncPipelineProgress(t, bc.DB(), bc.CurrentBlock())
	})
}

func TestBackpressureStopHeightTakesPrecedence(t *testing.T) {
	ss := NewSyncService(makeTestChain(t), nil)
	var calls atomic.Int32
	ctrl, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:               true,
		StateJournalHighSteps: 16,
		StateJournalLowSteps:  8,
		Probes: maintenance.BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) {
				calls.Add(1)
				return 0, 20
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ss.ConfigureBackpressure(ctrl); err != nil {
		t.Fatal(err)
	}
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	ss.SetStopAtHeight(0)
	ss.Start()
	t.Cleanup(ss.Stop)

	ss.drainBufferedBlocks()
	ss.RecoverStalledFetch()
	if calls.Load() != 0 || !ss.IsPaused() {
		t.Fatalf("backpressure overrode sticky stop-height pause: calls=%d paused=%v", calls.Load(), ss.IsPaused())
	}
	_, _, _, pauseErr := ss.PausedStatus()
	if !errors.Is(pauseErr, ErrSyncStopHeightReached) {
		t.Fatalf("pause error replaced: %v", pauseErr)
	}
}
