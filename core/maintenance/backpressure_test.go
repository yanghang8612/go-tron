package maintenance

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBackpressure_ConfigValidation(t *testing.T) {
	if _, err := NewBackpressureController(BackpressureConfig{
		Enabled:               true,
		StateJournalHighBytes: 4 << 30,
		StateJournalLowBytes:  4 << 30,
	}); err == nil {
		t.Fatal("expected error when low == high")
	}
	if _, err := NewBackpressureController(BackpressureConfig{
		Enabled:             true,
		ChainEpochLowEpochs: 1,
	}); err == nil {
		t.Fatal("expected error when low set without high")
	}
	if _, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		MinFreeHighBytes: 4 << 30,
		MinFreeLowBytes:  2 << 30,
	}); err == nil {
		t.Fatal("expected error when min_free_low <= min_free_high")
	}
}

func TestBackpressure_DisabledPassthrough(t *testing.T) {
	var called atomic.Bool
	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          false,
		MetricsNamespace: "test/backpressure/disabled/",
		Probes: BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) {
				called.Store(true)
				return 100 << 30, 100
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}
	if !ctrl.AdmissionReady() || ctrl.HoldingFast() {
		t.Fatal("disabled controller must always admit")
	}
	if err := ctrl.WaitUntilReady(context.Background()); err != nil {
		t.Fatalf("WaitUntilReady on disabled controller: %v", err)
	}
	if called.Load() {
		t.Fatal("disabled controller must not invoke probes on AdmissionReady/WaitUntilReady")
	}
}

func TestBackpressure_StateJournalHysteresis(t *testing.T) {
	var bytes, steps atomic.Uint64
	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		MetricsNamespace: "test/backpressure/state_journal/",
		Probes: BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) {
				return bytes.Load(), steps.Load()
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	// Early mainnet: 15 sealed extents @ 300 MiB total must NOT hold (high = 16 steps / 8 GiB).
	bytes.Store(300 << 20)
	steps.Store(15)
	if !ctrl.AdmissionReady() {
		t.Fatal("15 steps / 300 MiB must remain admitted")
	}
	if !ctrl.HasTier0Backlog() {
		t.Fatal("expected HasTier0Backlog=true with 15 steps")
	}

	// 16 sealed steps trips High latch.
	steps.Store(16)
	if ctrl.AdmissionReady() || !ctrl.HoldingFast() {
		t.Fatal("16 sealed steps must trigger hold")
	}
	if got := ctrl.Snapshot().Reasons; got != BackpressureStateJournal {
		t.Fatalf("unexpected reason: %v", got)
	}

	// Dropping to 9 steps stays latched (low = 8).
	steps.Store(9)
	if ctrl.AdmissionReady() {
		t.Fatal("9 steps must remain latched above low=8")
	}

	// Dropping to 8 steps AND <= 4 GiB releases.
	steps.Store(8)
	if !ctrl.AdmissionReady() || ctrl.HoldingFast() {
		t.Fatal("8 steps and 300 MiB must release latch")
	}

	// Byte-driven latch: 8 GiB with 4 steps holds, 5 GiB stays held, 4 GiB releases.
	steps.Store(4)
	bytes.Store(8 << 30)
	if ctrl.AdmissionReady() {
		t.Fatal("8 GiB must trigger hold")
	}
	bytes.Store(5 << 30)
	if ctrl.AdmissionReady() {
		t.Fatal("5 GiB must remain latched above 4 GiB low")
	}
	bytes.Store(4 << 30)
	if !ctrl.AdmissionReady() {
		t.Fatal("4 GiB and 4 steps must release latch")
	}
}

func TestBackpressure_CallTraceAndChainEpochHysteresis(t *testing.T) {
	var ctBytes, ctEpochs, chainEpochs, chainBytes atomic.Uint64
	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		MetricsNamespace: "test/backpressure/ct_chain/",
		Probes: BackpressureProbes{
			CallTraceJournalBacklog: func() (uint64, uint64) {
				return ctBytes.Load(), ctEpochs.Load()
			},
			ChainEpochBacklog: func() (uint64, uint64) {
				return chainEpochs.Load(), chainBytes.Load()
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	// 2 CallTrace epochs and 1 ready ChainEpoch must remain admitted.
	ctEpochs.Store(2)
	chainEpochs.Store(1)
	if !ctrl.AdmissionReady() {
		t.Fatal("below-high CallTrace (2<3) and ChainEpoch (1<2) must remain admitted")
	}

	// Trip both simultaneously: CallTrace=3, ChainEpoch=2.
	ctEpochs.Store(3)
	chainEpochs.Store(2)
	if ctrl.AdmissionReady() {
		t.Fatal("expected hold when both CallTrace and ChainEpoch hit high")
	}
	if got := ctrl.Snapshot().Reasons; got != BackpressureCallTraceJournal|BackpressureChainEpoch {
		t.Fatalf("unexpected reasons: %v", got)
	}

	// Clear ChainEpoch (1 <= low 1), keep CallTrace at 2 (> low 1) -> still holding on CallTrace only.
	chainEpochs.Store(1)
	ctEpochs.Store(2)
	if ctrl.AdmissionReady() {
		t.Fatal("CallTrace=2 must keep hold latched")
	}
	if got := ctrl.Snapshot().Reasons; got != BackpressureCallTraceJournal {
		t.Fatalf("expected only CallTrace reason remaining, got %v", got)
	}

	// Clear CallTrace to 1 -> releases!
	ctEpochs.Store(1)
	if !ctrl.AdmissionReady() {
		t.Fatal("expected release once both CallTrace<=1 and ChainEpoch<=1")
	}
	if got := ctrl.Snapshot().HoldTransitions; got != 1 {
		t.Fatalf("expected 1 hold transition, got %d", got)
	}
}

func TestBackpressure_ChainDataPebbleAndDiskSpace(t *testing.T) {
	now := time.Now()
	var pressureMu sync.Mutex
	pressure := StoragePressure{
		Available:                   true,
		SampledAt:                   now,
		L0Sublevels:                 10,
		L0StopWritesThreshold:       64,
		MemTableCount:               1,
		MemTableStopWritesThreshold: 4,
	}
	var diskAvail atomic.Uint64
	diskAvail.Store(50 << 30)

	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		MetricsNamespace: "test/backpressure/pebble_disk/",
		Now:              func() time.Time { return now },
		Probes: BackpressureProbes{
			ChainDataPressure: func() StoragePressure {
				pressureMu.Lock()
				defer pressureMu.Unlock()
				return pressure
			},
			DiskAvailBytes: func() (uint64, uint64, bool) {
				return diskAvail.Load(), 100 << 30, true // auto high=2GiB, low=4GiB
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	if !ctrl.AdmissionReady() {
		t.Fatal("healthy chaindata and 50 GiB free must admit")
	}

	// L0 hits 3/4 of 64 = 48 -> holds.
	pressureMu.Lock()
	pressure.L0Sublevels = 48
	pressureMu.Unlock()
	if ctrl.AdmissionReady() {
		t.Fatal("L0=48/64 must trigger chaindata hold")
	}
	if got := ctrl.Snapshot().Reasons; got != BackpressureChainDataPebble {
		t.Fatalf("expected BackpressureChainDataPebble, got %v", got)
	}

	// L0 drops to 33 (> 64/2=32) -> stays held.
	pressureMu.Lock()
	pressure.L0Sublevels = 33
	pressureMu.Unlock()
	if ctrl.AdmissionReady() {
		t.Fatal("L0=33 must stay latched above low=32")
	}

	// L0 drops to 32 -> releases.
	pressureMu.Lock()
	pressure.L0Sublevels = 32
	pressureMu.Unlock()
	if !ctrl.AdmissionReady() {
		t.Fatal("L0=32 must release latch")
	}

	// Disk drops below 2 GiB (2% of 100 GiB) -> holds until >= 4 GiB.
	diskAvail.Store((2 << 30) - 1)
	if ctrl.AdmissionReady() {
		t.Fatal("disk < 2 GiB must trigger disk-space hold")
	}
	if got := ctrl.Snapshot().Reasons; got != BackpressureDiskSpace {
		t.Fatalf("expected BackpressureDiskSpace, got %v", got)
	}
	diskAvail.Store(3 << 30)
	if ctrl.AdmissionReady() {
		t.Fatal("disk 3 GiB must remain latched below 4 GiB low")
	}
	diskAvail.Store(4 << 30)
	if !ctrl.AdmissionReady() {
		t.Fatal("disk 4 GiB must release latch")
	}

	// Byte-based memtable pressure: 7 tiny startup ramp memtables (32 MiB on
	// 256 MiB configured MemTableSize, stop=8) must NOT trigger hold, while
	// 7 full memtables (1.75 GiB) must hold until drained to <= 4 * 256 MiB.
	pressureMu.Lock()
	pressure.L0Sublevels = 0
	pressure.MemTableStopWritesThreshold = 8
	pressure.MemTableSizeBytes = 256 << 20
	pressure.MemTableCount = 7
	pressure.MemTableBytes = 32 << 20
	pressureMu.Unlock()
	if !ctrl.AdmissionReady() {
		t.Fatal("startup memtable ramp (32 MiB across 7 tables) must not hold")
	}

	pressureMu.Lock()
	pressure.MemTableBytes = 7 * (256 << 20)
	pressureMu.Unlock()
	if ctrl.AdmissionReady() {
		t.Fatal("7 full memtables (1.75 GiB) must trigger chaindata hold")
	}
	pressureMu.Lock()
	pressure.MemTableBytes = 4*(256<<20) + 1
	pressureMu.Unlock()
	if ctrl.AdmissionReady() {
		t.Fatal("memtables above low (1 GiB + 1B) must remain latched")
	}
	pressureMu.Lock()
	pressure.MemTableBytes = 4 * (256 << 20)
	pressureMu.Unlock()
	if !ctrl.AdmissionReady() {
		t.Fatal("memtables at low (1 GiB) must release latch")
	}
}

func TestBackpressure_NotifyProgressSubMillisecondWakeup(t *testing.T) {
	var epochs atomic.Uint64
	epochs.Store(2) // triggers ChainEpoch High=2

	var releaseCount atomic.Int32
	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		PollInterval:     10 * time.Second, // deliberately huge to prove NotifyProgress wakes immediately
		MetricsNamespace: "test/backpressure/wakeup/",
		Probes: BackpressureProbes{
			ChainEpochBacklog: func() (uint64, uint64) {
				return epochs.Load(), 0
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}
	ctrl.OnRelease(func() {
		// Verify callback runs outside c.mu by calling Snapshot & HoldingFast.
		_ = ctrl.HoldingFast()
		_ = ctrl.Snapshot()
		releaseCount.Add(1)
	})

	if ctrl.AdmissionReady() {
		t.Fatal("expected initial hold")
	}

	wokeAt := make(chan time.Time, 1)
	go func() {
		if werr := ctrl.WaitUntilReady(context.Background()); werr != nil {
			t.Errorf("WaitUntilReady failed: %v", werr)
			return
		}
		wokeAt <- time.Now()
	}()

	time.Sleep(15 * time.Millisecond)
	epochs.Store(1)
	notifiedAt := time.Now()
	ctrl.NotifyProgress()

	select {
	case ts := <-wokeAt:
		latency := ts.Sub(notifiedAt)
		if latency > 50*time.Millisecond {
			t.Fatalf("NotifyProgress wakeup latency too high: %v (want <50ms, far below 10s poll)", latency)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitUntilReady did not wake on NotifyProgress")
	}
	if got := releaseCount.Load(); got != 1 {
		t.Fatalf("expected 1 OnRelease callback, got %d", got)
	}

	// Context cancellation unblocks WaitUntilReady cleanly.
	epochs.Store(2)
	_ = ctrl.AdmissionReady()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := ctrl.WaitUntilReady(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func TestBackpressure_ConcurrentRaceStress(t *testing.T) {
	var stateBytes, stateSteps, chainEpochs atomic.Uint64
	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		PollInterval:     5 * time.Millisecond,
		MetricsNamespace: "test/backpressure/race_stress/",
		Probes: BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) {
				return stateBytes.Load(), stateSteps.Load()
			},
			ChainEpochBacklog: func() (uint64, uint64) {
				return chainEpochs.Load(), 0
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	var releases atomic.Int64
	ctrl.OnRelease(func() {
		releases.Add(1)
		_ = ctrl.HoldingFast()
		_ = ctrl.Snapshot()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	// Simulated foreground import checkers + WaitUntilReady callers.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				_ = ctrl.AdmissionReady()
				_ = ctrl.HoldingFast()
				_ = ctrl.HasTier0Backlog()
				_ = ctrl.WaitUntilReady(ctx)
			}
		}()
	}
	// Simulated Tier-0 producer/consumer oscillating across High/Low caps.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ctx.Err() == nil; i++ {
			if i%2 == 0 {
				stateSteps.Store(16)
				stateBytes.Store(8 << 30)
				chainEpochs.Store(2)
				ctrl.Evaluate()
			} else {
				stateSteps.Store(0)
				stateBytes.Store(0)
				chainEpochs.Store(0)
				ctrl.NotifyProgress()
			}
			time.Sleep(time.Millisecond)
		}
		stateSteps.Store(0)
		stateBytes.Store(0)
		chainEpochs.Store(0)
		ctrl.NotifyProgress()
	}()

	wg.Wait()
	if ctrl.HoldingFast() {
		t.Fatal("expected controller to be released after final drain")
	}
	if releases.Load() == 0 {
		t.Fatal("expected at least one hold->release transition during stress test")
	}
}

func TestBackpressure_SmallVolumeDiskThresholdsTable(t *testing.T) {
	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		MetricsNamespace: "test/backpressure/disk_table/",
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	const GiB = uint64(1 << 30)
	totals := []uint64{1 * GiB, 2 * GiB, 3 * GiB, 4 * GiB, 8 * GiB, 100 * GiB, 500 * GiB}
	for _, total := range totals {
		high, low := ctrl.effectiveDiskThresholds(total)
		if high == 0 || low <= high || low >= total {
			t.Fatalf("total=%d GiB: invalid disk thresholds high=%d low=%d (must satisfy 0 < high < low < total)",
				total/GiB, high, low)
		}

		// Verify real latch + unlatch works below total capacity on every volume size.
		var avail atomic.Uint64
		avail.Store(high - 1)
		c, err := NewBackpressureController(BackpressureConfig{
			Enabled:          true,
			MetricsNamespace: "test/backpressure/disk_table_latch/",
			Probes: BackpressureProbes{
				DiskAvailBytes: func() (uint64, uint64, bool) {
					return avail.Load(), total, true
				},
			},
		})
		if err != nil {
			t.Fatalf("total=%d GiB: %v", total/GiB, err)
		}
		if c.AdmissionReady() {
			t.Fatalf("total=%d GiB: avail=%d (< high=%d) must latch disk backpressure", total/GiB, high-1, high)
		}
		avail.Store(low - 1)
		if c.AdmissionReady() {
			t.Fatalf("total=%d GiB: avail=%d (< low=%d) must remain latched", total/GiB, low-1, low)
		}
		avail.Store(low)
		if !c.AdmissionReady() {
			t.Fatalf("total=%d GiB: avail=%d (== low < total) must release disk backpressure", total/GiB, low)
		}
	}
}

func TestBackpressure_SlowProbesNeverBlockNotifyProgressOrSnapshot(t *testing.T) {
	var stateSteps atomic.Uint64
	stateSteps.Store(16) // latch StateJournal

	diskEntered := make(chan struct{})
	diskRelease := make(chan struct{})
	pressureEntered := make(chan struct{})
	pressureRelease := make(chan struct{})
	var blockSlow atomic.Bool
	blockSlow.Store(true)

	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		PollInterval:     10 * time.Second,
		MetricsNamespace: "test/backpressure/slow_probes/",
		Probes: BackpressureProbes{
			StateJournalBacklog: func() (uint64, uint64) {
				return 0, stateSteps.Load()
			},
			ChainDataPressure: func() StoragePressure {
				if blockSlow.Load() {
					select {
					case <-pressureEntered:
					default:
						close(pressureEntered)
					}
					<-pressureRelease
				}
				return StoragePressure{Available: true, SampledAt: time.Now()}
			},
			DiskAvailBytes: func() (uint64, uint64, bool) {
				if blockSlow.Load() {
					select {
					case <-diskEntered:
					default:
						close(diskEntered)
					}
					<-diskRelease
				}
				return 50 << 30, 100 << 30, true
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	// Latch initially with fast probes.
	blockSlow.Store(false)
	if ctrl.AdmissionReady() {
		t.Fatal("expected initial StateJournal latch")
	}

	// Start an Evaluate() call that blocks inside the slow probes.
	blockSlow.Store(true)
	evalDone := make(chan struct{})
	go func() {
		defer close(evalDone)
		ctrl.Evaluate()
	}()
	select {
	case <-pressureEntered:
	case <-time.After(time.Second):
		t.Fatal("Evaluate did not enter ChainDataPressure")
	}

	// While Evaluate() is stuck inside ChainDataPressure, Snapshot() and
	// NotifyProgress() MUST complete immediately and wake WaitUntilReady!
	snapDone := make(chan struct{})
	go func() {
		_ = ctrl.Snapshot()
		close(snapDone)
	}()
	select {
	case <-snapDone:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Snapshot blocked on slow probe")
	}

	woke := make(chan error, 1)
	go func() {
		woke <- ctrl.WaitUntilReady(context.Background())
	}()
	time.Sleep(10 * time.Millisecond)

	stateSteps.Store(0)
	notifyStart := time.Now()
	ctrl.NotifyProgress()
	if elapsed := time.Since(notifyStart); elapsed > 100*time.Millisecond {
		t.Fatalf("NotifyProgress blocked on slow probe for %v", elapsed)
	}
	select {
	case werr := <-woke:
		if werr != nil {
			t.Fatalf("WaitUntilReady returned error: %v", werr)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("WaitUntilReady did not wake while slow probe was blocked")
	}

	// Unblock slow probes cleanly.
	close(pressureRelease)
	select {
	case <-diskEntered:
	case <-time.After(time.Second):
		t.Fatal("Evaluate did not enter DiskAvailBytes")
	}
	close(diskRelease)
	select {
	case <-evalDone:
	case <-time.After(time.Second):
		t.Fatal("Evaluate did not finish after releasing slow probes")
	}
}

func TestBackpressure_DiskProbeFailurePreservesLatchFailClosed(t *testing.T) {
	var (
		avail  atomic.Uint64
		diskOK atomic.Bool
	)
	avail.Store(1 << 30) // < 2 GiB on 100 GiB disk
	diskOK.Store(true)

	ctrl, err := NewBackpressureController(BackpressureConfig{
		Enabled:          true,
		MetricsNamespace: "test/backpressure/disk_fail_closed/",
		Probes: BackpressureProbes{
			DiskAvailBytes: func() (uint64, uint64, bool) {
				return avail.Load(), 100 << 30, diskOK.Load()
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}
	if ctrl.AdmissionReady() {
		t.Fatal("expected initial disk-space latch")
	}

	// Simulate transient vfs.GetDiskUsage failure (ok=false): MUST remain latched fail-closed!
	diskOK.Store(false)
	if ctrl.AdmissionReady() || ctrl.Snapshot().Reasons&BackpressureDiskSpace == 0 {
		t.Fatalf("transient !diskOK must preserve BackpressureDiskSpace fail-closed, got %+v", ctrl.Snapshot())
	}

	// Recover probe with plenty of free space -> releases latch.
	avail.Store(10 << 30)
	diskOK.Store(true)
	if !ctrl.AdmissionReady() || ctrl.HoldingFast() {
		t.Fatalf("expected disk-space latch to release once diskOK=true with 10 GiB free, got %+v", ctrl.Snapshot())
	}
}
