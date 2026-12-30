package freezer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
)

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func TestChainEpochBacklog_AccuracyAndLockFree(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks*4-1)
	env.setStageFinish(segBlocks*2 - 1) // StageFinish at 127 (2 full epochs)
	env.source.solidified.Store(int64(segBlocks*4 - 1))

	// 1. Disabled runner always reports 0 ready epochs.
	disabled := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:       false,
		SegmentBlocks: segBlocks,
		FrameBlocks:   16,
	})
	if ready, bytes := disabled.ChainEpochBacklog(); ready != 0 || bytes != env.source.UnfrozenChainBytes() {
		t.Fatalf("disabled ChainEpochBacklog = (%d, %d), want (0, %d)", ready, bytes, env.source.UnfrozenChainBytes())
	}

	// 2. StageFinish clamps readyEpochs strictly <= StageFinish (2, not 4!).
	r := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:       true,
		MarginBlocks:  10,
		SegmentBlocks: segBlocks,
		FrameBlocks:   16,
	})
	if ready, bytes := r.ChainEpochBacklog(); ready != 2 || bytes != env.source.UnfrozenChainBytes() {
		t.Fatalf("StageFinish-clamped ChainEpochBacklog = (%d, %d), want (2, %d)", ready, bytes, env.source.UnfrozenChainBytes())
	}

	// 3. Advancing StageFinish via lock-free NotifyStageFinish unlocks epoch 3
	// (solid=255, margin=10 => maxInclusive=245 => targetExclusive=246 => 3 full 64-block epochs).
	r.NotifyStageFinish(segBlocks*4 - 1)
	if ready, _ := r.ChainEpochBacklog(); ready != 3 {
		t.Fatalf("margin-clamped ChainEpochBacklog = %d, want 3 (solid=255, margin=10 -> 246/64=3)", ready)
	}

	// 4. Advancing solidified past 255 + 10 = 265 unlocks epoch 4 (clamped at StageFinish=255 -> 4 epochs).
	r.NotifySolidified(segBlocks*4 - 1 + 10)
	if ready, _ := r.ChainEpochBacklog(); ready != 4 {
		t.Fatalf("post-NotifySolidified ChainEpochBacklog = %d, want 4", ready)
	}

	// 5. Margin exceeding solidified returns 0 without underflow.
	envLow := newEpochTestEnv(t, func() bool { return false })
	envLow.source.solidified.Store(5)
	rLow := NewEpochRunner(envLow.source, envLow.fz, EpochRunnerConfig{
		Enabled:       true,
		MarginBlocks:  128,
		SegmentBlocks: segBlocks,
		FrameBlocks:   16,
	})
	if ready, _ := rLow.ChainEpochBacklog(); ready != 0 {
		t.Fatalf("solid < margin readyEpochs = %d, want 0", ready)
	}

	// 6. Concurrent lock-free stress under -race while freezing epochs.
	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					_, _ = r.ChainEpochBacklog()
					_ = r.Snapshot()
				}
			}
		}()
	}
	env.setStageFinish(segBlocks*4 - 1)
	env.source.solidified.Store(int64(segBlocks*4 - 1 + 10))
	for ep := 0; ep < 2; ep++ {
		_, didWork, err := r.FinalizeNextEpochOnce(context.Background())
		if err != nil || !didWork {
			t.Fatalf("FinalizeNextEpochOnce(%d): didWork=%v err=%v", ep, didWork, err)
		}
	}
	close(stopReaders)
	readerWG.Wait()

	if ready, _ := r.ChainEpochBacklog(); ready != 2 {
		t.Fatalf("after freezing 2 of 4 epochs, readyEpochs = %d, want 2", ready)
	}
}

func TestEpochRunner_MultiEpochNotifySolidifiedAndBackpressure(t *testing.T) {
	var syncFlag atomic.Bool
	syncFlag.Store(true)
	env := newEpochTestEnv(t, syncFlag.Load)

	const (
		segBlocks   uint64 = 64
		frameBlocks uint32 = 16
	)
	// Seed 3 full epochs + 5 tail blocks.
	env.seedBlocks(0, segBlocks*3+4)
	env.source.solidified.Store(int64(segBlocks*3 + 4))
	env.setStageFinish(segBlocks*3 + 4)

	var runner *EpochRunner
	var bp *maintenance.BackpressureController

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:    3 << 30,
		SyncMaxCPUWorkers: 10,
		IdleMaxCPUWorkers: 14,
		SyncActive:        syncFlag.Load,
		HasTier0Backlog: func() bool {
			return bp != nil && bp.HasTier0Backlog()
		},
		BackpressureActive: func() bool {
			return bp != nil && bp.HoldingFast()
		},
	})
	t.Cleanup(func() { _ = sched.Close() })

	var err error
	bp, err = maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:              true,
		ChainEpochHighEpochs: 2,
		ChainEpochLowEpochs:  1,
		ChainEpochHighBytes:  1 << 30,
		ChainEpochLowBytes:   512 << 20,
		Probes: maintenance.BackpressureProbes{
			ChainEpochBacklog: func() (uint64, uint64) {
				if runner == nil {
					return 0, 0
				}
				return runner.ChainEpochBacklog()
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	releasedCh := make(chan struct{}, 4)
	bp.OnRelease(func() {
		select {
		case releasedCh <- struct{}{}:
		default:
		}
		sched.NotifyBudgetChanged()
	})

	env.source.mu.Lock()
	env.source.onFrozenHook = func(epochEnd uint64) {
		var dec uint64
		start := uint64(0)
		if epochEnd >= segBlocks {
			start = epochEnd - segBlocks
		}
		for n := start; n < epochEnd; n++ {
			dec += env.blocks[n].totalBytes
		}
		for {
			cur := env.source.unfrozenBytes.Load()
			next := uint64(0)
			if cur > dec {
				next = cur - dec
			}
			if env.source.unfrozenBytes.CompareAndSwap(cur, next) {
				break
			}
		}
	}
	env.source.mu.Unlock()

	runner = NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   time.Hour, // prove NotifySolidified wakes immediately without ticker!
		TxCompactInterval:          50 * time.Millisecond,
		MarginBlocks:               0,
		SegmentBlocks:              segBlocks,
		FrameBlocks:                frameBlocks,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             true,
		ExternalizeV2ReceiptLogs:   true,
		Scheduler:                  sched,
		Backpressure:               bp,
		EventLogPublisher:          env.eventPub,
		SyncActive:                 syncFlag.Load,
		MetricsNamespace:           "test/epoch_runner/multi/",
	})

	if ready, _ := runner.ChainEpochBacklog(); ready != 3 {
		t.Fatalf("initial ChainEpochBacklog = %d, want 3", ready)
	}
	if snap := bp.Evaluate(); !snap.Holding || snap.Reasons&maintenance.BackpressureChainEpoch == 0 {
		t.Fatalf("expected BackpressureChainEpoch latch at 3 ready epochs, got %+v", snap)
	}

	if err := runner.Start(); err != nil {
		t.Fatalf("EpochRunner.Start: %v", err)
	}
	t.Cleanup(func() { _ = runner.Stop() })

	// Backpressure MUST release via NotifyProgress() as Tier-0 LaneChainEpoch drains at 100% duty.
	select {
	case <-releasedCh:
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for backpressure release; stats=%+v", runner.Snapshot())
	}

	waitUntil(t, 15*time.Second, "3 epochs frozen during sync", func() bool {
		return env.fz.V2Coverage() == segBlocks*3 && env.fz.TransactionIndexCoverage() == segBlocks*3
	})
	if ready, _ := runner.ChainEpochBacklog(); ready != 0 {
		t.Fatalf("readyEpochs after drain = %d, want 0", ready)
	}
	if bp.HoldingFast() {
		t.Fatal("backpressure should not hold when readyEpochs == 0")
	}

	// Verify Tier-0 LaneChainEpoch scheduler stats recorded 3 acquisitions.
	schedStats := sched.Stats()
	if schedStats.Lanes[maintenance.LaneChainEpoch].Acquisitions < 3 {
		t.Fatalf("LaneChainEpoch acquisitions = %d, want >= 3", schedStats.Lanes[maintenance.LaneChainEpoch].Acquisitions)
	}

	// Seed a 4th epoch while running (Interval is 1 hour -> MUST wake solely via NotifySolidified!).
	env.seedBlocks(segBlocks*3+5, segBlocks*4-1)
	env.setStageFinish(segBlocks*4 - 1)
	env.source.solidified.Store(int64(segBlocks*4 - 1))
	runner.NotifyStageFinish(segBlocks*4 - 1)
	runner.NotifySolidified(segBlocks*4 - 1)

	waitUntil(t, 10*time.Second, "4th epoch woken via NotifySolidified", func() bool {
		return env.fz.V2Coverage() == segBlocks*4 && env.fz.TransactionIndexCoverage() == segBlocks*4
	})

	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks*4-1)

	stats := runner.Snapshot()
	if stats.EpochsFrozen != 4 || stats.EventLogEpochsBuilt != 4 || stats.O1HotPrunes < 4 {
		t.Fatalf("unexpected runner stats: %+v", stats)
	}
	if err := runner.Stop(); err != nil {
		t.Fatalf("EpochRunner.Stop: %v", err)
	}
}

func TestEpochRunner_ConcurrentEpochLoopAndTxCompactLoopNoStarvation(t *testing.T) {
	var syncFlag atomic.Bool
	syncFlag.Store(false)
	env := newEpochTestEnv(t, syncFlag.Load)

	const (
		segBlocks   uint64 = 32
		frameBlocks uint32 = 16
		totalEpochs uint64 = 8
	)
	// Seed first 4 epochs first so txCompactLoop gets 4 runs to merge while
	// epochs 5..8 stream in concurrently!
	env.seedBlocks(0, segBlocks*4-1)
	env.setStageFinish(segBlocks*4 - 1)
	env.source.solidified.Store(int64(segBlocks*4 - 1))

	var forceTier0Backlog atomic.Bool
	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:    3 << 30,
		SyncMaxCPUWorkers: 10,
		IdleMaxCPUWorkers: 14,
		SyncActive:        syncFlag.Load,
		HasTier0Backlog: func() bool {
			return forceTier0Backlog.Load()
		},
	})
	t.Cleanup(func() { _ = sched.Close() })

	runner := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   20 * time.Millisecond,
		TxCompactInterval:          15 * time.Millisecond,
		MarginBlocks:               0,
		SegmentBlocks:              segBlocks,
		FrameBlocks:                frameBlocks,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             false,
		ExternalizeV2ReceiptLogs:   false,
		Scheduler:                  sched,
		SyncActive:                 syncFlag.Load,
		IdleTxCompactRunThreshold:  1, // aggressively compact down to <= 1 run while idle
		SyncTxCompactRunThreshold:  2,
		SyncTxCompactMaxRows:       32_000_000,
		MetricsNamespace:           "test/epoch_runner/concurrent/",
	})
	if err := runner.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = runner.Stop() })

	// Stream epochs 4..7 progressively while txCompactLoop is concurrently compacting
	// earlier .gtxi runs off-lock on LaneColdCompaction.
	for ep := uint64(4); ep < totalEpochs; ep++ {
		waitUntil(t, 10*time.Second, "previous epoch frozen", func() bool {
			return env.fz.V2Coverage() >= ep*segBlocks
		})
		start := ep * segBlocks
		end := start + segBlocks - 1
		env.seedBlocks(start, end)
		env.setStageFinish(end)
		env.source.solidified.Store(int64(end))
		runner.NotifyStageFinish(end)
		runner.NotifySolidified(end)
	}

	waitUntil(t, 15*time.Second, "all 8 epochs frozen with zero tx-index debt", func() bool {
		return env.fz.V2Coverage() == segBlocks*totalEpochs && env.fz.TransactionIndexCoverage() == segBlocks*totalEpochs
	})
	waitUntil(t, 10*time.Second, "txCompactLoop merges runs off-lock", func() bool {
		return runner.Snapshot().TxCompactMerges > 0 && env.fz.TransactionIndexRunCount() <= 2
	})

	// Verify Tier-1 respects HasTier0Backlog preemption cleanly.
	forceTier0Backlog.Store(true)
	if _, ok := runner.tryAcquireTxCompactLease(); ok {
		t.Fatal("expected Tier-1 LaneColdCompaction TryAcquire denied while HasTier0Backlog is true")
	}
	forceTier0Backlog.Store(false)

	// Verify bounded sync-mode compaction threshold policy.
	syncFlag.Store(true)
	if need, maxRows := runner.txCompactPolicy(); need {
		t.Fatalf("expected no sync compaction when runCount=%d <= SyncTxCompactRunThreshold=2 (maxRows=%d)",
			env.fz.TransactionIndexRunCount(), maxRows)
	}

	// Verify EVERY tx across all 8 epochs still resolves after concurrent freezing + merging!
	for n := uint64(0); n < segBlocks*totalEpochs; n++ {
		for txIdx, h := range env.blocks[n].txHashes {
			cands, err := env.fz.TransactionIndexCandidates([32]byte(h))
			if err != nil || len(cands) == 0 {
				t.Fatalf("tx lookup failed after concurrent compaction blk=%d tx=%d: cands=%v err=%v", n, txIdx, cands, err)
			}
		}
	}

	stats := runner.Snapshot()
	if stats.EpochErrors != 0 || stats.TxCompactErrors != 0 {
		t.Fatalf("unexpected errors under concurrent two-lane execution: %+v", stats)
	}
	if err := runner.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestEpochRunner_O1BlockExpiryWindowIgnoresLegacyStageGuards(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return true })
	const (
		segBlocks    uint64 = 64
		frameBlocks  uint32 = 16
		expiryWindow uint64 = 64
	)
	// Seed 4 epochs + boundary block 256 (blocks 0..256).
	env.seedBlocks(0, segBlocks*4)

	// Plant stale StageTxLookup=0 and StageStateHistoryIndex=0 to PROVE EpochRunner
	// has ZERO StageTxLookup / StageStateHistoryIndex guards!
	if err := rawdb.WriteStageProgressWithHash(env.pdb, rawdb.StageTxLookup, 0, env.blocks[0].hash); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(env.pdb, rawdb.StageStateHistoryIndex, 0, env.blocks[0].hash); err != nil {
		t.Fatal(err)
	}

	// Phase A: solid=192, StageFinish=192 => expireTarget = 192 - 64 = 128.
	// Epochs [0, 64) and [64, 128) MUST expire directly via O(1) DeleteFrozenBlockRangeO1
	// (no V2 compression); epoch [128, 192) MUST freeze into Ancient V2!
	env.setStageFinish(segBlocks * 3)
	env.source.solidified.Store(int64(segBlocks * 3))

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:    3 << 30,
		SyncMaxCPUWorkers: 10,
		IdleMaxCPUWorkers: 14,
	})
	t.Cleanup(func() { _ = sched.Close() })

	runner := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   20 * time.Millisecond,
		MarginBlocks:               0,
		SegmentBlocks:              segBlocks,
		FrameBlocks:                frameBlocks,
		TransactionIndexPrefixBits: 8,
		BlockExpiryWindow:          expiryWindow,
		Scheduler:                  sched,
		MetricsNamespace:           "test/epoch_runner/expiry/",
	})
	if err := runner.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = runner.Stop() })

	waitUntil(t, 10*time.Second, "O(1) direct expiry [0,128) + freeze [128,192)", func() bool {
		return env.fz.V2Tail() == segBlocks*2 && env.fz.V2Coverage() == segBlocks*3
	})

	// Genesis #0 MUST remain hot; [1, 191] MUST be pruned from hot Pebble; 192..256 remain hot.
	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks*3-1)
	env.assertHotBlockPresent(segBlocks * 3)

	// Verify StageChainBlockExpiry == (128, hash[128]).
	expStage, ok, err := rawdb.ReadStageProgressRow(env.pdb, rawdb.StageChainBlockExpiry)
	if err != nil || !ok || expStage.BlockNum != segBlocks*2 || !expStage.HasBlockHash || expStage.BlockHash != env.blocks[segBlocks*2].hash {
		t.Fatalf("StageChainBlockExpiry = (%+v, ok=%v, err=%v), want (%d, %s)",
			expStage, ok, err, segBlocks*2, env.blocks[segBlocks*2].hash.Hex())
	}

	statsA := runner.Snapshot()
	if statsA.BlockExpiryDirectHotExpired != segBlocks*2 {
		t.Fatalf("BlockExpiryDirectHotExpired = %d, want %d", statsA.BlockExpiryDirectHotExpired, segBlocks*2)
	}
	if statsA.EpochsFrozen != 1 {
		t.Fatalf("EpochsFrozen = %d, want 1 (only [128,192) frozen; [0,128) expired directly)", statsA.EpochsFrozen)
	}
	if statsA.TxCompactMerges != 0 {
		t.Fatalf("txCompactLoop must remain disabled when BlockExpiryWindow > 0, got merges=%d", statsA.TxCompactMerges)
	}

	// Phase B: Advance solid=256, StageFinish=256 => expireTarget = 256 - 64 = 192.
	// Retained Ancient V2 segment [128, 192) MUST expire via ExpireV2Tail(192)
	// and epoch [192, 256) MUST freeze into Ancient V2!
	env.setStageFinish(segBlocks * 4)
	env.source.solidified.Store(int64(segBlocks * 4))
	runner.NotifyStageFinish(segBlocks * 4)
	runner.NotifySolidified(segBlocks * 4)

	waitUntil(t, 10*time.Second, "retained V2 expiry to 192 + freeze [192,256)", func() bool {
		return env.fz.V2Tail() == segBlocks*3 && env.fz.V2Coverage() == segBlocks*4
	})

	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks*4-1)
	env.assertHotBlockPresent(segBlocks * 4)

	statsB := runner.Snapshot()
	if statsB.BlockExpiryTail != segBlocks*3 || statsB.BlockExpirySegmentsRemoved < 1 {
		t.Fatalf("expected retained V2 tail expiry to %d, got stats=%+v", segBlocks*3, statsB)
	}
	if statsB.BlockExpiryErrors != 0 {
		t.Fatalf("unexpected block expiry errors: %+v", statsB)
	}
	if err := runner.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestEpochRunner_StartupCrashRecoveryLaggingTxIndexAndHotPrune(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks+4)
	env.setStageFinish(segBlocks + 4)
	env.source.solidified.Store(int64(segBlocks + 4))

	// Simulate crash where V2 segment [0, 64) committed, but BOTH tx-index [0, 64)
	// AND O(1) hot prune [1, 63] lagged.
	_, err := env.fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
		MaxSegments:   1,
		SegmentBlocks: segBlocks,
		FrameBlocks:   16,
		Online:        true,
		SourceHead:    segBlocks,
		Source: func(kind string, num uint64) ([]byte, error) {
			sb := env.blocks[num]
			switch kind {
			case rawdbAncientBlocks:
				return sb.rawBlock, nil
			case rawdbAncientTxInfos:
				return sb.rawTxInfo, nil
			case rawdbAncientStateRoots:
				if sb.hasRoot {
					return sb.stateRoot[:], nil
				}
				return nil, nil
			}
			return nil, errors.New("unknown table")
		},
	})
	if err != nil {
		t.Fatalf("seed V2-only epoch 0: %v", err)
	}
	env.assertHotBlockPresent(1)
	env.assertHotBlockPresent(segBlocks - 1)

	// Recovery cannot measure already committed bytes, even when the
	// source also supports exact byte notifications for normal finalization.
	source := &measuredEpochSource{pebbleEpochChainSource: env.source}
	runner := NewEpochRunner(source, env.fz, EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   time.Hour, // startup pass alone must recover both!
		MarginBlocks:               0,
		SegmentBlocks:              segBlocks,
		FrameBlocks:                16,
		TransactionIndexPrefixBits: 8,
		MetricsNamespace:           "test/epoch_runner/recovery/",
	})
	if err := runner.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = runner.Stop() })

	waitUntil(t, 10*time.Second, "startup recovery finishes tx-index + O(1) hot prune", func() bool {
		if env.fz.TransactionIndexCoverage() != segBlocks {
			return false
		}
		row, ok, err := rawdb.ReadStageProgressRow(env.pdb, rawdb.StageChainFreezer)
		return err == nil && ok && row.BlockNum >= segBlocks-1
	})

	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks-1)
	env.assertHotBlockPresent(segBlocks)

	stats := runner.Snapshot()
	if stats.TxIndexRecoveries != 1 || stats.O1HotPrunes < 1 {
		t.Fatalf("expected startup tx-index recovery + O(1) hot prune, got %+v", stats)
	}

	// Verify a transaction in the recovered epoch resolves in tx-index V4.
	var checked int
	for n := uint64(1); n < segBlocks; n++ {
		for _, h := range env.blocks[n].txHashes {
			cands, err := env.fz.TransactionIndexCandidates([32]byte(h))
			if err != nil || len(cands) == 0 {
				t.Fatalf("tx lookup failed after startup recovery blk=%d hash=%s: cands=%v err=%v", n, h.Hex(), cands, err)
			}
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("expected at least one tx checked")
	}

	// Also ensure non-zero hash check helper stays exercised via verified StageChainFreezer.
	row, ok, err := rawdb.ReadStageProgressRow(env.pdb, rawdb.StageChainFreezer)
	if err != nil || !ok || !row.HasBlockHash || row.BlockHash == (tcommon.Hash{}) || row.BlockHash != env.blocks[segBlocks-1].hash {
		t.Fatalf("StageChainFreezer after startup recovery = (%+v, ok=%v, err=%v)", row, ok, err)
	}

	if err := runner.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if calls := source.frozenCalls(); len(calls) != 1 || calls[0] != segBlocks || source.end != 0 || source.bytes != 0 {
		t.Fatalf("recovery notifications: estimates %v measured (%d,%d)", calls, source.end, source.bytes)
	}
}

type yieldTriggeringFreezer struct {
	EpochFreezerStore
	onFirstCompact func()
	fired          atomic.Bool
}

func (f *yieldTriggeringFreezer) CompactTransactionIndexTailWithStatsContext(ctx context.Context) (rawdbfreezer.TransactionIndexCompactStats, error) {
	stats, err := f.EpochFreezerStore.CompactTransactionIndexTailWithStatsContext(ctx)
	if f.fired.CompareAndSwap(false, true) && f.onFirstCompact != nil {
		f.onFirstCompact()
	}
	return stats, err
}

func TestEpochRunner_TxCompactCooperativeYieldOnTier0Demand(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const (
		segBlocks   uint64 = 32
		frameBlocks uint32 = 16
	)
	// Seed and freeze 4 epochs so there are 4 .gtxi runs (requiring >= 3 merges to reach 1 run).
	env.seedBlocks(0, segBlocks*4-1)
	env.setStageFinish(segBlocks*4 - 1)
	env.source.solidified.Store(int64(segBlocks*4 - 1))

	for ep := uint64(0); ep < 4; ep++ {
		if _, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
			StartBlock:                 ep * segBlocks,
			Count:                      segBlocks,
			FrameBlocks:                frameBlocks,
			Workers:                    2,
			TransactionIndexPrefixBits: 8,
			Source:                     env.source,
			Freezer:                    env.fz,
		}); err != nil {
			t.Fatalf("FinalizeChainEpoch(%d): %v", ep, err)
		}
	}
	if runs := env.fz.TransactionIndexRunCount(); runs != 4 {
		t.Fatalf("initial runCount = %d, want 4", runs)
	}

	var tier0Backlog atomic.Bool
	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:    3 << 30,
		SyncMaxCPUWorkers: 10,
		IdleMaxCPUWorkers: 14,
		HasTier0Backlog:   tier0Backlog.Load,
	})
	t.Cleanup(func() { _ = sched.Close() })

	wrapped := &yieldTriggeringFreezer{
		EpochFreezerStore: env.fz,
		onFirstCompact: func() {
			// Flip Tier-0 backlog active right after the first merge so the
			// second iteration of drainTxCompactions cooperatively yields!
			tier0Backlog.Store(true)
		},
	}

	runner := NewEpochRunner(env.source, wrapped, EpochRunnerConfig{
		Enabled:                   true,
		Interval:                  time.Hour,
		TxCompactInterval:         time.Hour,
		MarginBlocks:              0,
		SegmentBlocks:             segBlocks,
		FrameBlocks:               frameBlocks,
		Scheduler:                 sched,
		IdleTxCompactRunThreshold: 1,
		MetricsNamespace:          "test/epoch_runner/yield/",
	})
	runner.drainTxCompactions(context.Background())

	stats := runner.Snapshot()
	if stats.TxCompactMerges != 1 {
		t.Fatalf("TxCompactMerges = %d, want 1 before cooperative yield", stats.TxCompactMerges)
	}
	if stats.TxCompactYields == 0 {
		t.Fatalf("expected TxCompactYields > 0 after Tier-0 backlog preemption, got %+v", stats)
	}
	if sched.Stats().Lanes[maintenance.LaneColdCompaction].Active {
		t.Fatal("LaneColdCompaction lease must be released after cooperative yield")
	}
}

func TestEpochRunner_CrashAfterAdvanceExpiredV2RangeCompletesO1Prune(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return true })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks+4)
	env.setStageFinish(segBlocks + 4)
	env.source.solidified.Store(int64(segBlocks + 4))

	// Simulate crash strictly after StageChainBlockExpiry + AdvanceExpiredV2Range(0, 64)
	// succeeded, BEFORE DeleteFrozenBlockRangeO1(1, 63) ran.
	if err := rawdb.WriteStageProgressWithHash(env.pdb, rawdb.StageChainBlockExpiry, segBlocks, env.blocks[segBlocks].hash); err != nil {
		t.Fatal(err)
	}
	if err := env.fz.AdvanceExpiredV2Range(0, segBlocks); err != nil {
		t.Fatalf("AdvanceExpiredV2Range(0, %d): %v", segBlocks, err)
	}
	env.assertHotBlockPresent(1)
	env.assertHotBlockPresent(segBlocks - 1)

	runner := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:           true,
		Interval:          time.Hour,
		MarginBlocks:      0,
		SegmentBlocks:     segBlocks,
		FrameBlocks:       16,
		BlockExpiryWindow: segBlocks,
		MetricsNamespace:  "test/epoch_runner/expiry_crash/",
	})
	res, didWork, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || !didWork {
		t.Fatalf("FinalizeNextEpochOnce recovery: didWork=%v err=%v", didWork, err)
	}
	if !res.HotPruned || !res.UsedO1RangeDelete {
		t.Fatalf("expected O(1) hot prune recovery, got %+v", res)
	}
	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks-1)
	env.assertHotBlockPresent(segBlocks)
}

func TestEpochRunner_AdvanceExpiryStageRejectsHashConflict(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	env.seedBlocks(0, 10)
	if err := rawdb.WriteStageProgressWithHash(env.pdb, rawdb.StageChainBlockExpiry, 5, env.blocks[5].hash); err != nil {
		t.Fatal(err)
	}
	wrong := env.blocks[5].hash
	wrong[31] ^= 0xFF
	if err := advanceEpochExpiryStage(env.pdb, 5, wrong, env.source.ReadBlockHashByNumberStrict); err == nil {
		t.Fatal("expected fail-closed error on conflicting StageChainBlockExpiry hash")
	}
	// Existing stage ahead of newTail with corrupted hash must also fail closed.
	if err := rawdb.WriteStageProgressWithHash(env.pdb, rawdb.StageChainBlockExpiry, 8, wrong); err != nil {
		t.Fatal(err)
	}
	if err := advanceEpochExpiryStage(env.pdb, 5, env.blocks[5].hash, env.source.ReadBlockHashByNumberStrict); err == nil {
		t.Fatal("expected fail-closed error when ahead StageChainBlockExpiry fails canonical verification")
	}
}

func TestEpochRunner_ExpiryBoundaryWaitsForStageFinishWithoutSpinOrV2Compress(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return true })
	const (
		segBlocks    uint64 = 64
		frameBlocks  uint32 = 16
		expiryWindow uint64 = 64
	)
	// Seed ONLY [0, segBlocks-1]; block segBlocks is absent and StageFinish == segBlocks-1,
	// while solid >= segBlocks + expiryWindow.
	env.seedBlocks(0, segBlocks-1)
	env.setStageFinish(segBlocks - 1)
	env.source.solidified.Store(int64(segBlocks + expiryWindow))

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:    3 << 30,
		SyncMaxCPUWorkers: 10,
		IdleMaxCPUWorkers: 14,
	})
	t.Cleanup(func() { _ = sched.Close() })

	runner := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:           true,
		Interval:          20 * time.Millisecond,
		MarginBlocks:      0,
		SegmentBlocks:     segBlocks,
		FrameBlocks:       frameBlocks,
		BlockExpiryWindow: expiryWindow,
		Scheduler:         sched,
		MetricsNamespace:  "test/epoch_runner/expiry_wait/",
	})

	// 1. Synchronous call MUST return didWork=false without error, without
	// compressing epoch 0 into V2, and without acquiring LaneChainEpoch.
	_, didWork, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || didWork {
		t.Fatalf("FinalizeNextEpochOnce = (didWork=%v, err=%v), want (false, nil)", didWork, err)
	}
	if env.fz.V2Coverage() != 0 || env.fz.V2Tail() != 0 {
		t.Fatalf("must not compress or expire epoch 0 before StageFinish covers boundary block %d: v2Cov=%d v2Tail=%d",
			segBlocks, env.fz.V2Coverage(), env.fz.V2Tail())
	}

	// 2. Running background epochLoop MUST NOT busy-spin re-acquiring LaneChainEpoch!
	if err := runner.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = runner.Stop() })
	time.Sleep(100 * time.Millisecond)
	if acq := sched.Stats().Lanes[maintenance.LaneChainEpoch].Acquisitions; acq != 0 {
		t.Fatalf("expected 0 LaneChainEpoch acquisitions while waiting for StageFinish boundary, got %d (busy-spin!)", acq)
	}
	if env.fz.V2Coverage() != 0 || env.fz.V2Tail() != 0 {
		t.Fatalf("background loop mutated freezer prematurely: v2Cov=%d v2Tail=%d", env.fz.V2Coverage(), env.fz.V2Tail())
	}

	// 3. Once boundary block segBlocks exists and StageFinish advances to segBlocks,
	// EpochRunner expires [0, segBlocks) directly via O(1) without V2 compression.
	env.seedBlocks(segBlocks, segBlocks)
	env.setStageFinish(segBlocks)
	runner.NotifyStageFinish(segBlocks)
	runner.NotifySolidified(segBlocks + expiryWindow)

	waitUntil(t, 10*time.Second, "O(1) direct expiry after StageFinish covers boundary block", func() bool {
		st := runner.Snapshot()
		return env.fz.V2Tail() == segBlocks && env.fz.V2Coverage() == segBlocks && st.BlockExpiryDirectHotExpired == segBlocks
	})
	if stats := runner.Snapshot(); stats.EpochsFrozen != 0 || stats.BlockExpiryDirectHotExpired != segBlocks {
		t.Fatalf("expected direct expiry without V2 compression, got stats=%+v", stats)
	}
	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks-1)
	env.assertHotBlockPresent(segBlocks)
	if err := runner.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestEpochRunner_LaggingHotPruneRefusesWithoutEventLogAndCleansRestoreBridge(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const (
		segBlocks   uint64 = 64
		frameBlocks uint32 = 16
	)
	env.seedBlocks(0, segBlocks+4)
	env.setStageFinish(segBlocks + 4)
	env.source.solidified.Store(int64(segBlocks + 4))

	// Commit epoch 0 V2+txIndex WITHOUT EventLog, crashing strictly before hot prune.
	errCrash := errors.New("crash before hot prune")
	_, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                frameBlocks,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             false,
		ExternalizeV2ReceiptLogs:   false,
		Source:                     env.source,
		Freezer:                    env.fz,
		AfterV2Commit: func(rawdbfreezer.V2MigrationResult) error {
			return errCrash
		},
	})
	if !errors.Is(err, errCrash) {
		t.Fatalf("seed err = %v, want %v", err, errCrash)
	}
	// Plant a satisfied AncientRestoreAlignmentBoundary (boundaryHead = 32 < v2Cov = 64).
	if err := rawdb.WriteAncientRestoreAlignmentBoundary(env.pdb, 32, 31, env.blocks[31].hash); err != nil {
		t.Fatal(err)
	}

	// Part A: EpochRunner with ExternalizeV2ReceiptLogs=true MUST fail closed and
	// preserve hot rows when manifest lacks durable EventLog coverage!
	runner := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:                  true,
		Interval:                 time.Hour,
		MarginBlocks:             0,
		SegmentBlocks:            segBlocks,
		FrameBlocks:              frameBlocks,
		ExternalizeV2ReceiptLogs: true,
		EventLogPublisher:        env.eventPub,
		MetricsNamespace:         "test/epoch_runner/lag_evlog/",
	})
	if _, _, err := runner.FinalizeNextEpochOnce(context.Background()); err == nil {
		t.Fatal("expected EpochRunner lagging hot prune to fail closed without EventLog coverage")
	}
	env.assertHotBlockPresent(1)
	env.assertHotBlockPresent(segBlocks - 1)
	if _, _, _, ok, err := rawdb.ReadAncientRestoreAlignmentBoundary(env.pdb); err != nil || !ok {
		t.Fatalf("restore alignment boundary should remain intact after failed prune: ok=%v err=%v", ok, err)
	}

	// Part B: Publish durable EventLog V8+V3 for [1, 63], then retry -> MUST prune
	// hot rows [1, 63], preserve genesis #0, AND delete the satisfied restore bridge!
	termHash := env.blocks[segBlocks-1].hash
	stream, err := env.eventPub.NewEventLogStream(context.Background(), 1, segBlocks-1, termHash, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Abort()
	for n := uint64(1); n < segBlocks; n++ {
		sb := env.blocks[n]
		if err := stream.AddBlock(n, sb.hash, sb.ret.Transactioninfo); err != nil {
			t.Fatal(err)
		}
	}
	evRef, idxRef, err := stream.Finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.eventPub.PublishEventLogEpoch(context.Background(), 1, segBlocks-1, termHash, evRef, idxRef); err != nil {
		t.Fatal(err)
	}

	res, didWork, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || !didWork {
		t.Fatalf("FinalizeNextEpochOnce after EventLog publish: didWork=%v err=%v", didWork, err)
	}
	if !res.HotPruned || !res.UsedO1RangeDelete {
		t.Fatalf("expected O(1) hot prune, got %+v", res)
	}
	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks-1)
	if _, _, _, ok, err := rawdb.ReadAncientRestoreAlignmentBoundary(env.pdb); err != nil || ok {
		t.Fatalf("expected satisfied restore alignment boundary deleted, got ok=%v err=%v", ok, err)
	}
}

func TestEpochRunner_RecoverTxIndexLaggingBehindV2Tail(t *testing.T) {
	const (
		segBlocks   uint64 = 64
		frameBlocks uint32 = 16
	)

	t.Run("V2Tail_equals_V2Coverage", func(t *testing.T) {
		env := newEpochTestEnv(t, func() bool { return false })
		env.seedBlocks(0, segBlocks*2+2)
		env.setStageFinish(segBlocks*2 + 2)
		env.source.solidified.Store(int64(segBlocks*2 + 2))

		if err := env.fz.AdvanceExpiredV2Range(0, segBlocks); err != nil {
			t.Fatal(err)
		}
		fz := &laggingTxTailFreezer{EpochFreezerStore: env.fz}
		fz.lagging.Store(true)

		runner := NewEpochRunner(env.source, fz, EpochRunnerConfig{
			Enabled:                    true,
			Interval:                   time.Hour,
			MarginBlocks:               0,
			SegmentBlocks:              segBlocks,
			FrameBlocks:                frameBlocks,
			TransactionIndexPrefixBits: 8,
			MetricsNamespace:           "test/epoch_runner/txtail_eq/",
		})
		res1, didWork1, err := runner.FinalizeNextEpochOnce(context.Background())
		if err != nil || !didWork1 || !res1.TxIndexRecovered {
			t.Fatalf("step 1 recovery = (%+v, didWork=%v, err=%v)", res1, didWork1, err)
		}
		if fz.expireTxTailCalls.Load() != 1 || fz.lastExpireTarget.Load() != segBlocks {
			t.Fatalf("ExpireTransactionIndexTail calls=%d target=%d, want 1 / %d",
				fz.expireTxTailCalls.Load(), fz.lastExpireTarget.Load(), segBlocks)
		}
		if fz.ancientCalls.Load() != 0 {
			t.Fatalf("must never read expired ancient bodies < V2Tail, got %d calls", fz.ancientCalls.Load())
		}
		if fz.TransactionIndexTail() != segBlocks || fz.TransactionIndexCoverage() != segBlocks {
			t.Fatalf("post-recovery tx-index = [%d,%d), want [%d,%d)",
				fz.TransactionIndexTail(), fz.TransactionIndexCoverage(), segBlocks, segBlocks)
		}
		// Subsequent lagging hot prune [1, 63] and epoch [64, 128) must now proceed without wedging!
		for env.fz.V2Coverage() < segBlocks*2 {
			_, dw, fErr := runner.FinalizeNextEpochOnce(context.Background())
			if fErr != nil || !dw {
				t.Fatalf("drain to epoch 1: didWork=%v err=%v", dw, fErr)
			}
		}
		if env.fz.TransactionIndexCoverage() != segBlocks*2 {
			t.Fatalf("tx-index coverage = %d, want %d", env.fz.TransactionIndexCoverage(), segBlocks*2)
		}
	})

	t.Run("V2Tail_below_V2Coverage", func(t *testing.T) {
		env := newEpochTestEnv(t, func() bool { return false })
		env.seedBlocks(0, segBlocks*2+2)
		env.setStageFinish(segBlocks*2 + 2)
		env.source.solidified.Store(int64(segBlocks*2 + 2))

		if err := env.fz.AdvanceExpiredV2Range(0, segBlocks); err != nil {
			t.Fatal(err)
		}
		if _, err := env.fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
			MaxSegments:   1,
			SegmentBlocks: segBlocks,
			FrameBlocks:   frameBlocks,
			Online:        true,
			SourceHead:    segBlocks * 2,
			Source: func(kind string, num uint64) ([]byte, error) {
				sb := env.blocks[num]
				switch kind {
				case rawdbAncientBlocks:
					return sb.rawBlock, nil
				case rawdbAncientTxInfos:
					return sb.rawTxInfo, nil
				case rawdbAncientStateRoots:
					if sb.hasRoot {
						return sb.stateRoot[:], nil
					}
					return nil, nil
				}
				return nil, errors.New("unknown table")
			},
		}); err != nil {
			t.Fatal(err)
		}
		fz := &laggingTxTailFreezer{EpochFreezerStore: env.fz}
		fz.lagging.Store(true)

		runner := NewEpochRunner(env.source, fz, EpochRunnerConfig{
			Enabled:                    true,
			Interval:                   time.Hour,
			MarginBlocks:               0,
			SegmentBlocks:              segBlocks,
			FrameBlocks:                frameBlocks,
			TransactionIndexPrefixBits: 8,
			MetricsNamespace:           "test/epoch_runner/txtail_lt/",
		})
		res, didWork, err := runner.FinalizeNextEpochOnce(context.Background())
		if err != nil || !didWork || !res.TxIndexRecovered {
			t.Fatalf("recovery = (%+v, didWork=%v, err=%v)", res, didWork, err)
		}
		if fz.expireTxTailCalls.Load() != 1 || fz.lastExpireTarget.Load() != segBlocks {
			t.Fatalf("ExpireTransactionIndexTail calls=%d target=%d, want 1 / %d",
				fz.expireTxTailCalls.Load(), fz.lastExpireTarget.Load(), segBlocks)
		}
		if fz.ancientCalls.Load() != 0 {
			t.Fatalf("must never read expired ancient bodies < V2Tail, got %d calls", fz.ancientCalls.Load())
		}
		if env.fz.TransactionIndexTail() != segBlocks || env.fz.TransactionIndexCoverage() != segBlocks*2 {
			t.Fatalf("post-recovery tx-index = [%d,%d), want [%d,%d)",
				env.fz.TransactionIndexTail(), env.fz.TransactionIndexCoverage(), segBlocks, segBlocks*2)
		}
		for _, n := range []uint64{segBlocks, segBlocks + 10, segBlocks*2 - 1} {
			for txIdx, h := range env.blocks[n].txHashes {
				cands, err := env.fz.TransactionIndexCandidates([32]byte(h))
				if err != nil || len(cands) == 0 {
					t.Fatalf("tx lookup failed blk=%d tx=%d: cands=%v err=%v", n, txIdx, cands, err)
				}
			}
		}
	})
}

func TestEpochRunner_VerifiedFinishClampsFinalizeAndRetainedExpiryNoSpuriousOnEpochFrozen(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const (
		segBlocks   uint64 = 64
		frameBlocks uint32 = 16
	)
	env.seedBlocks(0, segBlocks*2+4)
	env.setStageFinish(segBlocks*2 + 4)
	env.source.solidified.Store(int64(segBlocks*2 + 4))

	// Clamp VerifiedFinish to segBlocks-1 while DB StageFinish is segBlocks*2+4.
	var vfBlock atomic.Uint64
	vfBlock.Store(segBlocks - 1)

	runner := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   time.Hour,
		MarginBlocks:               0,
		SegmentBlocks:              segBlocks,
		FrameBlocks:                frameBlocks,
		TransactionIndexPrefixBits: 8,
		VerifiedFinish: func() (uint64, bool) {
			return vfBlock.Load(), true
		},
		MetricsNamespace: "test/epoch_runner/vfinish/",
	})

	// Epoch 0 freezes; epoch 1 MUST be clamped by VerifiedFinish!
	_, didWork0, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || !didWork0 || env.fz.V2Coverage() != segBlocks {
		t.Fatalf("epoch 0: didWork=%v v2Cov=%d err=%v", didWork0, env.fz.V2Coverage(), err)
	}
	_, didWork1, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || didWork1 || env.fz.V2Coverage() != segBlocks {
		t.Fatalf("epoch 1 should be clamped by VerifiedFinish: didWork=%v v2Cov=%d err=%v", didWork1, env.fz.V2Coverage(), err)
	}

	// Advance VerifiedFinish to segBlocks*2 -> epoch 1 now freezes cleanly!
	vfBlock.Store(segBlocks * 2)
	_, didWork2, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || !didWork2 || env.fz.V2Coverage() != segBlocks*2 {
		t.Fatalf("epoch 1 after VerifiedFinish advance: didWork=%v v2Cov=%d err=%v", didWork2, env.fz.V2Coverage(), err)
	}

	// Now expire retained V2 segment [0, 64) via BlockExpiryWindow = 64:
	// OnEpochFrozen MUST NOT fire again for already-frozen segments!
	callsBefore := len(env.source.frozenCalls())
	runnerExpiry := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:           true,
		Interval:          time.Hour,
		MarginBlocks:      0,
		SegmentBlocks:     segBlocks,
		FrameBlocks:       frameBlocks,
		BlockExpiryWindow: segBlocks,
		MetricsNamespace:  "test/epoch_runner/vfinish_exp/",
	})
	_, didExp, err := runnerExpiry.FinalizeNextEpochOnce(context.Background())
	if err != nil || !didExp || env.fz.V2Tail() != segBlocks {
		t.Fatalf("retained expiry: didExp=%v v2Tail=%d err=%v", didExp, env.fz.V2Tail(), err)
	}
	callsAfter := len(env.source.frozenCalls())
	if callsAfter != callsBefore {
		t.Fatalf("expireRetainedV2Tail spuriously called OnEpochFrozen: before=%d after=%d calls=%v",
			callsBefore, callsAfter, env.source.frozenCalls())
	}
}

func TestEpochRunner_RecoversInProcessAfterFusedTxIndexPublishFailure(t *testing.T) {
	// P1-04 regression: when V2 manifest becomes durable and fused tx-index publish
	// fails, v2PublishPending == true while live txCov == live V2Coverage == 0.
	// The SAME Freezer + EpochRunner MUST reconcile on the next pass, recover the
	// missing tx-index, finish hot prune, and freeze the next epoch cleanly.
	env := newEpochTestEnv(t, func() bool { return false })
	const (
		segBlocks   uint64 = 64
		frameBlocks uint32 = 16
	)
	env.seedBlocks(0, segBlocks*2+4)
	env.setStageFinish(segBlocks*2 + 4)
	env.source.solidified.Store(int64(segBlocks*2 + 4))

	injectErr := errors.New("injected fused tx-index publish failure")
	_, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                    0,
		Count:                         segBlocks,
		FrameBlocks:                   frameBlocks,
		Workers:                       2,
		TransactionIndexPrefixBits:    8,
		Source:                        env.source,
		Freezer:                       env.fz,
		BeforeTransactionIndexPublish: func() error { return injectErr },
	})
	if !errors.Is(err, injectErr) {
		t.Fatalf("FinalizeChainEpoch injected failure err = %v, want %v", err, injectErr)
	}
	if !env.fz.HasUnresolvedV2Publication() || env.fz.V2Coverage() != 0 || env.fz.TransactionIndexCoverage() != 0 {
		t.Fatalf("post-failure precondition mismatch: unresolved=%v v2Cov=%d txCov=%d",
			env.fz.HasUnresolvedV2Publication(), env.fz.V2Coverage(), env.fz.TransactionIndexCoverage())
	}

	runner := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:                    true,
		Interval:                   time.Hour,
		MarginBlocks:               0,
		SegmentBlocks:              segBlocks,
		FrameBlocks:                frameBlocks,
		TransactionIndexPrefixBits: 8,
		MetricsNamespace:           "test/epoch_runner/p104_recover/",
	})

	// Pass 1: reconciles unresolved V2 [0,64) AND rebuilds/publishes missing [0,64) tx-index!
	res1, did1, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || !did1 || !res1.TxIndexRecovered {
		t.Fatalf("Pass 1 recovery = (%+v, did=%v, err=%v), want TxIndexRecovered=true", res1, did1, err)
	}
	if env.fz.HasUnresolvedV2Publication() || env.fz.V2Coverage() != segBlocks || env.fz.TransactionIndexCoverage() != segBlocks {
		t.Fatalf("post-Pass1 state: unresolved=%v v2Cov=%d txCov=%d, want false/%d/%d",
			env.fz.HasUnresolvedV2Publication(), env.fz.V2Coverage(), env.fz.TransactionIndexCoverage(), segBlocks, segBlocks)
	}

	// Pass 2: finishes lagging O(1) hot prune for [1, 63].
	res2, did2, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || !did2 || !res2.HotPruned {
		t.Fatalf("Pass 2 lagging hot prune = (%+v, did=%v, err=%v)", res2, did2, err)
	}

	// Pass 3: freezes the NEXT epoch [64, 128) cleanly on the same Freezer/EpochRunner!
	res3, did3, err := runner.FinalizeNextEpochOnce(context.Background())
	if err != nil || !did3 || !res3.V2Committed || res3.EndBlock != segBlocks*2 {
		t.Fatalf("Pass 3 next epoch = (%+v, did=%v, err=%v)", res3, did3, err)
	}
	if env.fz.V2Coverage() != segBlocks*2 || env.fz.TransactionIndexCoverage() != segBlocks*2 {
		t.Fatalf("final cov/txCov = %d/%d, want %d/%d",
			env.fz.V2Coverage(), env.fz.TransactionIndexCoverage(), segBlocks*2, segBlocks*2)
	}
	for _, n := range []uint64{1, segBlocks - 1, segBlocks, segBlocks*2 - 1} {
		for txIdx, h := range env.blocks[n].txHashes {
			cands, err := env.fz.TransactionIndexCandidates([32]byte(h))
			if err != nil || len(cands) == 0 {
				t.Fatalf("tx lookup failed blk=%d tx=%d: cands=%v err=%v", n, txIdx, cands, err)
			}
		}
	}
}

func TestEpochRunner_MinimalModeDirectExpiryBoundaryNoDeadlock(t *testing.T) {
	// P2-01 regression: in minimal mode (BlockExpiryWindow > 0), direct expiry of
	// [start, end) requires exclusive boundary block `end <= freezeTo`.
	// ChainEpochBacklog() MUST share the exact same eligibility check so
	// BackpressureController never latches on an epoch FinalizeNextEpochOnce cannot run.
	env := newEpochTestEnv(t, func() bool { return false })
	const (
		segBlocks    uint64 = 64
		frameBlocks  uint32 = 16
		marginBlocks uint64 = 128
		expiryWindow uint64 = 64
	)
	env.seedBlocks(0, segBlocks*4+8)

	var runner *EpochRunner
	bp, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:              true,
		ChainEpochHighEpochs: 1,
		ChainEpochLowEpochs:  0,
		ChainEpochHighBytes:  1 << 30,
		ChainEpochLowBytes:   512 << 20,
		Probes: maintenance.BackpressureProbes{
			ChainEpochBacklog: func() (uint64, uint64) {
				if runner == nil {
					return 0, 0
				}
				return runner.ChainEpochBacklog()
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}

	// Case 1: solid = 191, margin = 128 => freezeTo = 63; solid - expiryWindow = 127 >= 64.
	// Epoch [0, 64) is a direct-expiry epoch whose exclusive boundary block 64 > freezeTo (63).
	// BOTH ChainEpochBacklog() and FinalizeNextEpochOnce() MUST agree: 0 ready, didWork=false!
	env.source.solidified.Store(191)
	env.setStageFinish(191)
	runner = NewEpochRunner(env.source, env.fz, EpochRunnerConfig{
		Enabled:           true,
		Interval:          time.Hour,
		MarginBlocks:      marginBlocks,
		SegmentBlocks:     segBlocks,
		FrameBlocks:       frameBlocks,
		BlockExpiryWindow: expiryWindow,
		Backpressure:      bp,
		MetricsNamespace:  "test/epoch_runner/p201_minimal/",
	})
	if ready, _ := runner.ChainEpochBacklog(); ready != 0 {
		t.Fatalf("solid=191 (freezeTo=63, direct boundary 64 > 63): readyEpochs = %d, want 0", ready)
	}
	if snap := bp.Evaluate(); snap.Holding {
		t.Fatalf("backpressure must not latch when 0 epochs eligible, got %+v", snap)
	}
	if _, didWork, err := runner.FinalizeNextEpochOnce(context.Background()); err != nil || didWork {
		t.Fatalf("FinalizeNextEpochOnce(solid=191) = (didWork=%v, err=%v), want (false, nil)", didWork, err)
	}

	// Case 2: solid = 255, margin = 128 => freezeTo = 127; solid - expiryWindow = 191 >= 128.
	// Epoch [0, 64) has boundary 64 <= 127 (eligible!), while [64, 128) has boundary 128 > 127 (NOT eligible!).
	env.source.solidified.Store(255)
	env.setStageFinish(255)
	runner.NotifySolidified(255)
	runner.NotifyStageFinish(255)
	if ready, _ := runner.ChainEpochBacklog(); ready != 1 {
		t.Fatalf("solid=255 (freezeTo=127): readyEpochs = %d, want 1 (only [0,64))", ready)
	}
	if snap := bp.Evaluate(); !snap.Holding {
		t.Fatalf("expected backpressure to hold at readyEpochs=1")
	}
	if _, didWork, err := runner.FinalizeNextEpochOnce(context.Background()); err != nil || !didWork {
		t.Fatalf("FinalizeNextEpochOnce(solid=255) = (didWork=%v, err=%v), want (true, nil)", didWork, err)
	}
	if env.fz.V2Coverage() != segBlocks {
		t.Fatalf("V2Coverage after direct expiry [0,64) = %d, want %d", env.fz.V2Coverage(), segBlocks)
	}
	if ready, _ := runner.ChainEpochBacklog(); ready != 0 {
		t.Fatalf("after expiring [0,64) at solid=255: readyEpochs = %d, want 0", ready)
	}
	if bp.HoldingFast() {
		t.Fatal("backpressure deadlocked after draining all eligible minimal-mode epochs")
	}

	// Case 3: Advance solid by 1 to 256 (freezeTo = 128): boundary 128 <= 128 unlocks [64, 128)!
	env.source.solidified.Store(256)
	env.setStageFinish(256)
	runner.NotifySolidified(256)
	runner.NotifyStageFinish(256)
	if ready, _ := runner.ChainEpochBacklog(); ready != 1 {
		t.Fatalf("solid=256 (freezeTo=128): readyEpochs = %d, want 1", ready)
	}
	if _, didWork, err := runner.FinalizeNextEpochOnce(context.Background()); err != nil || !didWork || env.fz.V2Coverage() != segBlocks*2 {
		t.Fatalf("FinalizeNextEpochOnce(solid=256): didWork=%v v2Cov=%d err=%v", didWork, env.fz.V2Coverage(), err)
	}
}

type countingSolidifiedEpochSource struct {
	*pebbleEpochChainSource
	solidCalls atomic.Int64
}

func (s *countingSolidifiedEpochSource) LatestSolidifiedBlockNum() int64 {
	s.solidCalls.Add(1)
	return s.pebbleEpochChainSource.LatestSolidifiedBlockNum()
}

func TestChainEpochBacklog_LockFreeDoesNotCallLatestSolidifiedBlockNum(t *testing.T) {
	// MiniMax P2-7 regression: ChainEpochBacklog() MUST stay 100% lock-free O(1)
	// using solidifiedAtomic cached via RefreshWatermarks / NotifySolidified
	// without calling source.LatestSolidifiedBlockNum() (which copies DynProps).
	env := newEpochTestEnv(t, func() bool { return false })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks*3-1)
	env.setStageFinish(segBlocks*3 - 1)
	env.source.solidified.Store(int64(segBlocks - 1))

	spy := &countingSolidifiedEpochSource{pebbleEpochChainSource: env.source}
	runner := NewEpochRunner(spy, env.fz, EpochRunnerConfig{
		Enabled:       true,
		MarginBlocks:  0,
		SegmentBlocks: segBlocks,
		FrameBlocks:   16,
	})

	// Reset counter after constructor RefreshWatermarks; subsequent ChainEpochBacklog
	// and NotifySolidified calls must NEVER invoke LatestSolidifiedBlockNum().
	spy.solidCalls.Store(0)
	if ready, _ := runner.ChainEpochBacklog(); ready != 1 {
		t.Fatalf("initial readyEpochs = %d, want 1", ready)
	}
	runner.NotifySolidified(segBlocks*3 - 1)
	for i := 0; i < 100; i++ {
		if ready, _ := runner.ChainEpochBacklog(); ready != 3 {
			t.Fatalf("post-NotifySolidified readyEpochs = %d, want 3", ready)
		}
	}
	if calls := spy.solidCalls.Load(); calls != 0 {
		t.Fatalf("ChainEpochBacklog called LatestSolidifiedBlockNum %d times, want 0", calls)
	}
}

func TestAdvanceEpochExpiryStage_AheadExpiredStageTrustedAndSynced(t *testing.T) {
	// MiniMax P2-11 regression: when persisted StageChainBlockExpiry is ahead of a
	// lowered target (e.g. operator increased BlockExpiryWindow) and lookupHash
	// reports !found because that height was already expired, trust the persisted
	// stage and sync instead of returning a permanent error.
	env := newEpochTestEnv(t, func() bool { return false })
	env.seedBlocks(0, 10)

	aheadHash := tcommon.Hash{0x11, 0x22, 0x33}
	if err := rawdb.WriteStageProgressWithHash(env.pdb, rawdb.StageChainBlockExpiry, 500, aheadHash); err != nil {
		t.Fatalf("WriteStageProgressWithHash: %v", err)
	}

	// Block 500 is absent (!found, nil error) -> MUST succeed and preserve stage 500!
	if err := advanceEpochExpiryStage(env.pdb, 5, env.blocks[5].hash, env.source.ReadBlockHashByNumberStrict); err != nil {
		t.Fatalf("advanceEpochExpiryStage ahead+!found err = %v, want nil", err)
	}
	row, ok, err := rawdb.ReadStageProgressRow(env.pdb, rawdb.StageChainBlockExpiry)
	if err != nil || !ok || row.BlockNum != 500 || !row.HasBlockHash || row.BlockHash != aheadHash {
		t.Fatalf("persisted ahead stage modified: (%+v, ok=%v, err=%v)", row, ok, err)
	}

	// Real lookup error MUST still fail closed.
	ioErr := errors.New("injected lookup I/O error")
	if err := advanceEpochExpiryStage(env.pdb, 5, env.blocks[5].hash, func(uint64) (tcommon.Hash, bool, error) {
		return tcommon.Hash{}, false, ioErr
	}); !errors.Is(err, ioErr) {
		t.Fatalf("advanceEpochExpiryStage lookup error = %v, want %v", err, ioErr)
	}

	// Zero block hash on ahead stage MUST still fail closed.
	if err := rawdb.WriteStageProgressWithHash(env.pdb, rawdb.StageChainBlockExpiry, 500, tcommon.Hash{}); err != nil {
		t.Fatal(err)
	}
	if err := advanceEpochExpiryStage(env.pdb, 5, env.blocks[5].hash, env.source.ReadBlockHashByNumberStrict); err == nil {
		t.Fatal("expected error for ahead stage with zero hash")
	}
}
