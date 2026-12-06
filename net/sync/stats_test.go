package sync

import (
	"sync"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/state"
)

func TestStats_DefaultSnapshotIsZero(t *testing.T) {
	s := NewStats()
	snap := s.CurrentSnapshot()
	if snap.Blocks != 0 || snap.Txs != 0 || snap.TotalBlocks != 0 ||
		snap.ExecElapsed != 0 || snap.BufferWaitElapsed != 0 ||
		!snap.StartTime.IsZero() || !snap.TotalStart.IsZero() ||
		snap.ApplyStats.Total() != 0 {
		t.Fatalf("zero Stats has non-zero snapshot: %+v", snap)
	}
}

func TestStats_InitSessionSetsBothStartTimes(t *testing.T) {
	s := NewStats()
	now := time.Unix(1_700_000_000, 0)
	s.InitSession(now)
	snap := s.CurrentSnapshot()
	if !snap.StartTime.Equal(now) {
		t.Fatalf("StartTime = %v, want %v", snap.StartTime, now)
	}
	if !snap.TotalStart.Equal(now) {
		t.Fatalf("TotalStart = %v, want %v", snap.TotalStart, now)
	}
}

func TestStatsObserveSpeedUsesRollingWeightedWindow(t *testing.T) {
	stats := NewStats()
	now := time.Unix(1_000, 0)

	first := stats.ObserveSpeed(now, 8, 8*time.Second, 2*time.Minute)
	if first.Samples != 1 || first.Average != 1 || first.Minimum != 1 || first.Maximum != 1 {
		t.Fatalf("first speed summary = %+v, want one sample at 1 block/s", first)
	}
	second := stats.ObserveSpeed(now.Add(time.Minute), 32, 8*time.Second, 2*time.Minute)
	if second.Samples != 2 || second.Average != 2.5 || second.Minimum != 1 || second.Maximum != 4 {
		t.Fatalf("second speed summary = %+v, want avg=2.5 min=1 max=4", second)
	}

	// The first two samples have expired, leaving only the newest interval.
	latest := stats.ObserveSpeed(now.Add(3*time.Minute+time.Second), 16, 8*time.Second, 2*time.Minute)
	if latest.Samples != 1 || latest.Average != 2 || latest.Minimum != 2 || latest.Maximum != 2 {
		t.Fatalf("pruned speed summary = %+v, want one sample at 2 blocks/s", latest)
	}
}

func TestStatsInitSessionPreservesClockSpeedHistory(t *testing.T) {
	stats := NewStats()
	now := time.Unix(2_000, 0)
	stats.ObserveSpeed(now, 8, 8*time.Second, 5*time.Minute)
	stats.InitSession(now.Add(time.Minute))

	summary := stats.ObserveSpeed(now.Add(2*time.Minute), 16, 8*time.Second, 5*time.Minute)
	if summary.Samples != 2 || summary.Average != 1.5 || summary.Minimum != 1 || summary.Maximum != 2 {
		t.Fatalf("speed history did not survive session reset: %+v", summary)
	}
}

func TestStatsCalendarSpeedSummaryUsesWallClockCoverage(t *testing.T) {
	stats := NewStats()
	loc := time.FixedZone("UTC+8", 8*60*60)
	from := time.Date(2026, 7, 31, 10, 0, 0, 0, loc)
	started := from.Add(2 * time.Minute)
	stats.InitSession(started)
	end := from.Add(4 * time.Minute)
	stats.SnapshotAndReset(end)
	stats.ObserveSpeed(end, 120, 2*time.Minute, 5*time.Minute)

	summary := stats.CalendarSpeedSummary(from, from.Add(5*time.Minute))
	if summary.Coverage != 3*time.Minute {
		t.Fatalf("coverage = %v, want 3m", summary.Coverage)
	}
	if summary.Blocks != 120 || summary.Average != 120.0/180.0 || summary.Minimum != 0 || summary.Maximum != 1 {
		t.Fatalf("calendar speed summary = %+v, want blocks=120 avg=2/3 min=0 max=1", summary)
	}
}

func TestStatsEndSessionRetainsPartialWindow(t *testing.T) {
	stats := NewStats()
	from := time.Unix(10_000, 0)
	stats.InitSession(from)
	stats.AddBlocks(12, 0, time.Second)
	stats.EndSession(from.Add(4 * time.Second))
	stats.InitSession(from.Add(10 * time.Second))

	summary := stats.CalendarSpeedSummary(from, from.Add(12*time.Second))
	if summary.Blocks != 12 || summary.Average != 1 || summary.Minimum != 0 || summary.Maximum != 3 {
		t.Fatalf("partial session summary = %+v, want blocks=12 avg=1 min=0 max=3", summary)
	}
}

func TestStats_AddBlockAccumulates(t *testing.T) {
	s := NewStats()
	s.InitSession(time.Unix(0, 0))

	s.AddBlock(3, 10*time.Millisecond)
	s.AddBlocks(2, 5, 20*time.Millisecond)
	s.AddBlock(2, 7*time.Millisecond)

	snap := s.CurrentSnapshot()
	if snap.Blocks != 4 {
		t.Fatalf("Blocks=%d, want 4", snap.Blocks)
	}
	if snap.TotalBlocks != 4 {
		t.Fatalf("TotalBlocks=%d, want 4", snap.TotalBlocks)
	}
	if snap.Txs != 10 {
		t.Fatalf("Txs=%d, want 10", snap.Txs)
	}
	if snap.ExecElapsed != 37*time.Millisecond {
		t.Fatalf("ExecElapsed=%v, want 37ms", snap.ExecElapsed)
	}
}

func TestStats_AddTxKindsAccumulatesAndResets(t *testing.T) {
	s := NewStats()
	s.InitSession(time.Unix(0, 0))

	s.AddTxKinds(map[string]int{"TransferContract": 3, "TriggerSmartContract": 5})
	s.AddTxKinds(map[string]int{"TransferContract": 2, "VoteWitnessContract": 1})
	s.AddTxKinds(nil) // no-op

	snap := s.CurrentSnapshot()
	if snap.TxKinds["TransferContract"] != 5 ||
		snap.TxKinds["TriggerSmartContract"] != 5 ||
		snap.TxKinds["VoteWitnessContract"] != 1 {
		t.Fatalf("TxKinds = %v, want merged TransferContract=5,TriggerSmartContract=5,VoteWitnessContract=1", snap.TxKinds)
	}

	// SnapshotAndReset carries the kinds into the snapshot and clears the window.
	out := s.SnapshotAndReset(time.Unix(1, 0))
	if out.TxKinds["TransferContract"] != 5 {
		t.Fatalf("snapshot lost TxKinds: %v", out.TxKinds)
	}
	if got := s.CurrentSnapshot().TxKinds; len(got) != 0 {
		t.Fatalf("TxKinds not cleared after reset: %v", got)
	}
	// The returned snapshot must not alias the now-reset accumulator.
	s.AddTxKinds(map[string]int{"TransferContract": 1})
	if out.TxKinds["TransferContract"] != 5 {
		t.Fatalf("snapshot aliased the live accumulator: %v", out.TxKinds)
	}
}

func TestTopTxKindsString(t *testing.T) {
	kinds := map[string]int{
		"TriggerSmartContract":  900,
		"TransferContract":      400,
		"TransferAssetContract": 100,
		"VoteWitnessContract":   10,
	}
	if got := TopTxKindsString(kinds, 2); got != "TriggerSmartContract=900,TransferContract=400" {
		t.Fatalf("TopTxKindsString(2) = %q", got)
	}
	// limit<=0 or beyond len → all, count desc, ties broken by name asc.
	if got := TopTxKindsString(map[string]int{"B": 5, "A": 5, "C": 1}, 0); got != "A=5,B=5,C=1" {
		t.Fatalf("tie-break/all = %q, want A=5,B=5,C=1", got)
	}
	if got := TopTxKindsString(nil, 3); got != "" {
		t.Fatalf("empty kinds = %q, want \"\"", got)
	}
}

func TestStats_AddBufferWaitAccumulates(t *testing.T) {
	s := NewStats()
	s.AddBufferWait(100 * time.Millisecond)
	s.AddBufferWait(50 * time.Millisecond)
	if got := s.CurrentSnapshot().BufferWaitElapsed; got != 150*time.Millisecond {
		t.Fatalf("BufferWaitElapsed=%v, want 150ms", got)
	}
	// Non-positive durations are ignored so a clock-skew protection in
	// drainBufferedBlocks doesn't pollute the window.
	s.AddBufferWait(0)
	s.AddBufferWait(-time.Second)
	if got := s.CurrentSnapshot().BufferWaitElapsed; got != 150*time.Millisecond {
		t.Fatalf("BufferWaitElapsed=%v after no-op adds, want 150ms", got)
	}
}

func TestStats_AddApplyBlockSumsPerPhase(t *testing.T) {
	s := NewStats()
	var mut1 state.CommitMutationStats
	mut1.AccountUpdates = 4
	mut1.KVPutItems = 2
	var mut2 state.CommitMutationStats
	mut2.AccountUpdates = 40
	mut2.KVPutItems = 20
	s.AddApplyBlock(core.ApplyStats{
		Validate:           1 * time.Millisecond,
		Execute:            2 * time.Millisecond,
		TransactionExecute: 3 * time.Millisecond,
		AccountStateRoot:   4 * time.Millisecond,
		AdaptiveEnergy:     5 * time.Millisecond,
		Rewards:            6 * time.Millisecond,
		ShieldedFinalize:   7 * time.Millisecond,
		WitnessFlush:       8 * time.Millisecond,
		BlockStatistics:    9 * time.Millisecond,
		EnergyUsageTotal:   1_000,
		VMTransactions:     1,
		NativeTransactions: 2,
		VMExecution:        10 * time.Millisecond,
		VMRawEnergyUsage:   800,
		Maintenance:        3 * time.Millisecond,
		StateCommit:        4 * time.Millisecond,
		StateCommitDetail: state.CommitStats{
			Prepare:               time.Millisecond,
			KVCompute:             2 * time.Millisecond,
			AccountTrieMarshal:    3 * time.Millisecond,
			AccountTrieGeneration: 4 * time.Millisecond,
			AccountTrieWrite:      5 * time.Millisecond,
			Accounts:              3,
			KVAccounts:            2,
			KVItems:               5,
			CommitmentUpdates:     7,
			Mutations:             mut1,
		},
		DPUpdate: 5 * time.Millisecond,
		Persist:  6 * time.Millisecond,
		PersistDetail: core.PersistStats{
			MetadataRecords:       6,
			MetadataBytes:         100,
			TransactionLookupRows: 2,
			TraceAccounts:         3,
		},
		Hooks: 7 * time.Millisecond,
	})
	s.AddApplyBlock(core.ApplyStats{
		Validate:           10 * time.Millisecond,
		Execute:            20 * time.Millisecond,
		TransactionExecute: 30 * time.Millisecond,
		AccountStateRoot:   40 * time.Millisecond,
		AdaptiveEnergy:     50 * time.Millisecond,
		Rewards:            60 * time.Millisecond,
		ShieldedFinalize:   70 * time.Millisecond,
		WitnessFlush:       80 * time.Millisecond,
		BlockStatistics:    90 * time.Millisecond,
		EnergyUsageTotal:   20_000,
		VMTransactions:     10,
		NativeTransactions: 20,
		VMExecution:        100 * time.Millisecond,
		VMRawEnergyUsage:   8_000,
		Maintenance:        30 * time.Millisecond,
		StateCommit:        40 * time.Millisecond,
		StateCommitDetail: state.CommitStats{
			Prepare:               10 * time.Millisecond,
			KVCompute:             20 * time.Millisecond,
			AccountTrieMarshal:    30 * time.Millisecond,
			AccountTrieGeneration: 40 * time.Millisecond,
			AccountTrieWrite:      50 * time.Millisecond,
			Accounts:              30,
			KVAccounts:            20,
			KVItems:               50,
			CommitmentUpdates:     70,
			Mutations:             mut2,
		},
		DPUpdate: 50 * time.Millisecond,
		Persist:  60 * time.Millisecond,
		PersistDetail: core.PersistStats{
			MetadataRecords:       60,
			MetadataBytes:         1_000,
			TransactionLookupRows: 20,
			TraceAccounts:         30,
		},
		Hooks: 70 * time.Millisecond,
	})
	got := s.CurrentSnapshot().ApplyStats
	want := core.ApplyStats{
		Validate:           11 * time.Millisecond,
		Execute:            22 * time.Millisecond,
		TransactionExecute: 33 * time.Millisecond,
		AccountStateRoot:   44 * time.Millisecond,
		AdaptiveEnergy:     55 * time.Millisecond,
		Rewards:            66 * time.Millisecond,
		ShieldedFinalize:   77 * time.Millisecond,
		WitnessFlush:       88 * time.Millisecond,
		BlockStatistics:    99 * time.Millisecond,
		EnergyUsageTotal:   21_000,
		VMTransactions:     11,
		NativeTransactions: 22,
		VMExecution:        110 * time.Millisecond,
		VMRawEnergyUsage:   8_800,
		Maintenance:        33 * time.Millisecond,
		StateCommit:        44 * time.Millisecond,
		StateCommitDetail: state.CommitStats{
			Prepare:               11 * time.Millisecond,
			KVCompute:             22 * time.Millisecond,
			AccountTrieMarshal:    33 * time.Millisecond,
			AccountTrieGeneration: 44 * time.Millisecond,
			AccountTrieWrite:      55 * time.Millisecond,
			Accounts:              33,
			KVAccounts:            22,
			KVItems:               55,
			CommitmentUpdates:     77,
			Mutations: state.CommitMutationStats{
				AccountUpdates: 44,
				KVPutItems:     22,
			},
		},
		DPUpdate: 55 * time.Millisecond,
		Persist:  66 * time.Millisecond,
		PersistDetail: core.PersistStats{
			MetadataRecords:       66,
			MetadataBytes:         1_100,
			TransactionLookupRows: 22,
			TraceAccounts:         33,
		},
		Hooks: 77 * time.Millisecond,
	}
	if got != want {
		t.Fatalf("ApplyStats=%+v, want %+v", got, want)
	}
	if snapshot := s.CurrentSnapshot(); snapshot.ApplyBlocks != 2 || snapshot.ApplyTxs != 0 {
		t.Fatalf("apply coverage = %d blocks/%d txs, want 2/0", snapshot.ApplyBlocks, snapshot.ApplyTxs)
	}
}

func TestStats_SnapshotAndResetReturnsThenClears(t *testing.T) {
	s := NewStats()
	start := time.Unix(1_700_000_000, 0)
	s.InitSession(start)
	s.AddBlock(3, 10*time.Millisecond)
	s.AddBufferWait(5 * time.Millisecond)
	s.AddApplyBlockWithTxs(3, core.ApplyStats{Validate: 1 * time.Millisecond})

	newStart := start.Add(time.Second)
	snap := s.SnapshotAndReset(newStart)

	// Snapshot reflects pre-reset state.
	if snap.Blocks != 1 {
		t.Fatalf("snap.Blocks=%d, want 1", snap.Blocks)
	}
	if snap.Txs != 3 {
		t.Fatalf("snap.Txs=%d, want 3", snap.Txs)
	}
	if snap.ExecElapsed != 10*time.Millisecond {
		t.Fatalf("snap.ExecElapsed=%v, want 10ms", snap.ExecElapsed)
	}
	if snap.BufferWaitElapsed != 5*time.Millisecond {
		t.Fatalf("snap.BufferWaitElapsed=%v, want 5ms", snap.BufferWaitElapsed)
	}
	if snap.ApplyStats.Validate != 1*time.Millisecond {
		t.Fatalf("snap.ApplyStats.Validate=%v, want 1ms", snap.ApplyStats.Validate)
	}
	if snap.ApplyBlocks != 1 || snap.ApplyTxs != 3 {
		t.Fatalf("snap apply coverage=%d/%d, want 1/3", snap.ApplyBlocks, snap.ApplyTxs)
	}
	if !snap.StartTime.Equal(start) {
		t.Fatalf("snap.StartTime=%v, want %v", snap.StartTime, start)
	}
	if snap.TotalBlocks != 1 {
		t.Fatalf("snap.TotalBlocks=%d, want 1", snap.TotalBlocks)
	}

	// Post-reset: window cleared, session-wide counters preserved.
	now := s.CurrentSnapshot()
	if now.Blocks != 0 || now.Txs != 0 || now.ApplyBlocks != 0 || now.ApplyTxs != 0 || now.ExecElapsed != 0 ||
		now.BufferWaitElapsed != 0 || now.ApplyStats.Total() != 0 {
		t.Fatalf("window not cleared after SnapshotAndReset: %+v", now)
	}
	if !now.StartTime.Equal(newStart) {
		t.Fatalf("StartTime not advanced: got %v, want %v", now.StartTime, newStart)
	}
	if now.TotalBlocks != 1 {
		t.Fatalf("TotalBlocks lost across reset: got %d, want 1", now.TotalBlocks)
	}
	if !now.TotalStart.Equal(start) {
		t.Fatalf("TotalStart lost across reset: got %v, want %v", now.TotalStart, start)
	}
}

func TestStats_WindowElapsedBoundary(t *testing.T) {
	s := NewStats()
	if got := s.WindowElapsed(time.Now()); got != 0 {
		t.Fatalf("uninitialised WindowElapsed=%v, want 0", got)
	}
	t0 := time.Unix(1_700_000_000, 0)
	s.InitSession(t0)
	if got := s.WindowElapsed(t0); got != 0 {
		t.Fatalf("WindowElapsed at start=%v, want 0", got)
	}
	if got := s.WindowElapsed(t0.Add(500 * time.Millisecond)); got != 500*time.Millisecond {
		t.Fatalf("WindowElapsed mid-window=%v, want 500ms", got)
	}
	// After SnapshotAndReset, WindowElapsed restarts at the new start.
	newStart := t0.Add(2 * time.Second)
	s.SnapshotAndReset(newStart)
	if got := s.WindowElapsed(newStart.Add(100 * time.Millisecond)); got != 100*time.Millisecond {
		t.Fatalf("post-reset WindowElapsed=%v, want 100ms", got)
	}
}

func TestStats_RecordBlocksSnapshotsWholeRange(t *testing.T) {
	s := NewStats()
	start := time.Unix(1_700_000_000, 0)
	s.InitSession(start)

	snap, emit := s.RecordBlocks(3, 7, 30*time.Millisecond, start.Add(time.Second), 500*time.Millisecond)
	if !emit {
		t.Fatal("RecordBlocks did not emit after interval")
	}
	if snap.Blocks != 3 || snap.TotalBlocks != 3 || snap.Txs != 7 || snap.ExecElapsed != 30*time.Millisecond {
		t.Fatalf("snapshot = %+v, want 3 blocks/7 txs/30ms", snap)
	}
	if got := s.CurrentSnapshot(); got.Blocks != 0 || got.TotalBlocks != 3 || got.Txs != 0 || got.ExecElapsed != 0 {
		t.Fatalf("post-reset snapshot = %+v, want cleared window with total blocks preserved", got)
	}
}

func TestStats_TotalAccessors(t *testing.T) {
	s := NewStats()
	if s.TotalBlocks() != 0 {
		t.Fatal("zero stats: TotalBlocks should be 0")
	}
	if !s.TotalStart().IsZero() {
		t.Fatal("zero stats: TotalStart should be zero")
	}
	start := time.Unix(42, 0)
	s.InitSession(start)
	s.AddBlock(0, 0)
	s.AddBlock(0, 0)
	if s.TotalBlocks() != 2 {
		t.Fatalf("TotalBlocks=%d, want 2", s.TotalBlocks())
	}
	if !s.TotalStart().Equal(start) {
		t.Fatalf("TotalStart=%v, want %v", s.TotalStart(), start)
	}
}

// TestStats_Concurrent stresses the mutex with many writers + readers; the
// invariant is that observed snapshots are internally consistent (cur is
// only read while holding the lock, so partial-write tearing is impossible).
// Run with `go test -race`.
func TestStats_Concurrent(t *testing.T) {
	s := NewStats()
	s.InitSession(time.Now())

	const writers = 32
	const readers = 4
	const writesPer = 200

	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < writesPer; j++ {
				s.AddBlock(1, time.Microsecond)
				s.AddBufferWait(time.Microsecond)
				s.AddApplyBlock(core.ApplyStats{Validate: time.Microsecond})
			}
		}()
	}
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 200; j++ {
				_ = s.CurrentSnapshot()
				_ = s.TotalBlocks()
				_ = s.WindowElapsed(time.Now())
			}
		}()
	}

	close(start)
	wg.Wait()

	snap := s.CurrentSnapshot()
	wantBlocks := writers * writesPer
	if snap.Blocks != wantBlocks {
		t.Fatalf("Blocks=%d, want %d", snap.Blocks, wantBlocks)
	}
	if snap.TotalBlocks != wantBlocks {
		t.Fatalf("TotalBlocks=%d, want %d", snap.TotalBlocks, wantBlocks)
	}
	if snap.Txs != wantBlocks {
		t.Fatalf("Txs=%d, want %d", snap.Txs, wantBlocks)
	}
	wantElapsed := time.Duration(wantBlocks) * time.Microsecond
	if snap.ExecElapsed != wantElapsed {
		t.Fatalf("ExecElapsed=%v, want %v", snap.ExecElapsed, wantElapsed)
	}
	if snap.BufferWaitElapsed != wantElapsed {
		t.Fatalf("BufferWaitElapsed=%v, want %v", snap.BufferWaitElapsed, wantElapsed)
	}
	if snap.ApplyStats.Validate != wantElapsed {
		t.Fatalf("ApplyStats.Validate=%v, want %v", snap.ApplyStats.Validate, wantElapsed)
	}
}

// TestStats_RecordBlock pins the emit-boundary contract of RecordBlock —
// the central novel API for slice 3 (combines count++ and the
// window-elapsed snapshot+reset under one Stats.mu critical section so the
// producer-path onApplyStats hook can never observe a half-counted window).
func TestStats_RecordBlock(t *testing.T) {
	const interval = 100 * time.Millisecond
	base := time.Now()

	t.Run("within window counts but does not emit", func(t *testing.T) {
		s := NewStats()
		s.InitSession(base)
		snap, emit := s.RecordBlock(3, 5*time.Millisecond, base.Add(time.Millisecond), interval)
		if emit {
			t.Fatalf("expected no emit within window, got %+v", snap)
		}
		cur := s.CurrentSnapshot()
		if cur.Blocks != 1 || cur.Txs != 3 || cur.TotalBlocks != 1 {
			t.Fatalf("counters after 1 block: Blocks=%d Txs=%d TotalBlocks=%d, want 1/3/1",
				cur.Blocks, cur.Txs, cur.TotalBlocks)
		}
	})

	t.Run("past window emits pre-reset snapshot then resets window", func(t *testing.T) {
		s := NewStats()
		s.InitSession(base)
		s.RecordBlock(2, time.Millisecond, base.Add(time.Millisecond), interval)
		s.RecordBlock(4, 2*time.Millisecond, base.Add(2*time.Millisecond), interval)
		emitAt := base.Add(interval + time.Millisecond)
		snap, emit := s.RecordBlock(1, 3*time.Millisecond, emitAt, interval)
		if !emit {
			t.Fatal("expected emit past window")
		}
		// Snapshot carries the full pre-reset window: 3 blocks, 7 txs.
		if snap.Blocks != 3 || snap.Txs != 7 {
			t.Fatalf("emit snapshot: Blocks=%d Txs=%d, want 3/7", snap.Blocks, snap.Txs)
		}
		cur := s.CurrentSnapshot()
		if cur.Blocks != 0 || cur.Txs != 0 {
			t.Fatalf("window not reset after emit: Blocks=%d Txs=%d", cur.Blocks, cur.Txs)
		}
		if cur.TotalBlocks != 3 {
			t.Fatalf("TotalBlocks must persist across emit: got %d, want 3", cur.TotalBlocks)
		}
		if !cur.StartTime.Equal(emitAt) {
			t.Fatalf("new window StartTime: got %v, want %v", cur.StartTime, emitAt)
		}
	})

	t.Run("zero StartTime never emits", func(t *testing.T) {
		s := NewStats()
		// No InitSession → StartTime is zero; even a far-future now must not emit.
		if _, emit := s.RecordBlock(1, time.Millisecond, base.Add(time.Hour), interval); emit {
			t.Fatal("RecordBlock must not emit when StartTime is zero (no session)")
		}
	})
}

func TestApplyP95WindowSamples(t *testing.T) {
	s := NewStats()
	now := time.Unix(100, 0)
	s.InitSession(now)
	for ms := 20; ms >= 1; ms-- {
		s.AddApplyBlockWithTxs(1, core.ApplyStats{
			Execute: time.Duration(ms)*time.Millisecond - 125*time.Microsecond,
			Persist: 125 * time.Microsecond,
		})
	}
	got, emit := s.RecordBlocks(20, 20, time.Second, now.Add(time.Second), time.Second)
	if !emit || got.ApplyP95 != 19*time.Millisecond || got.ApplyP95Samples != 20 {
		t.Fatalf("first window: emit=%v p95=%s samples=%d", emit, got.ApplyP95, got.ApplyP95Samples)
	}
	if got := s.SnapshotAndReset(now.Add(time.Second)); got.ApplyP95 != 0 || got.ApplyP95Samples != 0 {
		t.Fatalf("empty window: p95=%s samples=%d", got.ApplyP95, got.ApplyP95Samples)
	}

	for i := 0; i <= maxApplyP95Samples; i++ {
		s.AddApplyBlock(core.ApplyStats{Execute: time.Second})
	}
	got = s.SnapshotAndReset(now.Add(2 * time.Second))
	if got.ApplyBlocks != maxApplyP95Samples+1 || got.ApplyP95 != 0 || got.ApplyP95Samples != 0 {
		t.Fatalf("overflow: blocks=%d p95=%s samples=%d", got.ApplyBlocks, got.ApplyP95, got.ApplyP95Samples)
	}
	s.AddApplyBlock(core.ApplyStats{Execute: 250 * time.Microsecond})
	got = s.SnapshotAndReset(now.Add(3 * time.Second))
	if got.ApplyP95 != 250*time.Microsecond || got.ApplyP95Samples != 1 {
		t.Fatalf("post-overflow: p95=%s samples=%d", got.ApplyP95, got.ApplyP95Samples)
	}
	s.AddApplyBlock(core.ApplyStats{Execute: time.Second})
	s.EndSession(now.Add(3 * time.Second))
	if got := s.SnapshotAndReset(now.Add(3 * time.Second)); got.ApplyP95Samples != 0 {
		t.Fatalf("ended session: p95 samples=%d", got.ApplyP95Samples)
	}
	s.AddApplyBlock(core.ApplyStats{Execute: time.Second})
	s.InitSession(now.Add(4 * time.Second))
	if got := s.SnapshotAndReset(now.Add(4 * time.Second)); got.ApplyP95Samples != 0 {
		t.Fatalf("fresh session: p95 samples=%d", got.ApplyP95Samples)
	}
}

func TestStatsCalendarSpeedSummaryDoesNotSmearStalledWindow(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*60*60)
	t0 := time.Date(2026, 12, 6, 4, 54, 50, 0, loc)

	s := NewStats()
	s.InitSession(t0)
	// Import 150 blocks in [04:54:50, 04:54:55], leaving the partial window open
	// (below the 8s StatsReportInterval).
	if _, emit := s.RecordBlocks(150, 300, 2*time.Second, t0.Add(5*time.Second), StatsReportInterval); emit {
		t.Fatal("unexpected emit within report interval")
	}

	// Within the grace period at 04:55:00 (5s after last block <= 8s), the window
	// still reports normal throughput without falsely clamping Minimum to zero.
	active := s.CalendarSpeedSummary(t0, t0.Add(10*time.Second))
	if active.Blocks != 150 || active.Average != 15 || active.Minimum != 15 || active.Maximum != 15 {
		t.Fatalf("active boundary summary = %+v, want blocks=150 avg=15 min=15 max=15", active)
	}

	// After a 3-hour stall with zero new blocks, 5m/30m/1h summaries must report
	// zero blocks and zero rate instead of smearing the pre-stall 150 blocks.
	stallEnd := time.Date(2026, 12, 6, 7, 55, 0, 0, loc)
	for _, dur := range []time.Duration{5 * time.Minute, 30 * time.Minute, time.Hour} {
		stalled := s.CalendarSpeedSummary(stallEnd.Add(-dur), stallEnd)
		if stalled.Blocks != 0 || stalled.Average != 0 || stalled.Minimum != 0 || stalled.Maximum != 0 {
			t.Fatalf("stalled %s summary = %+v, want all zeroes", dur, stalled)
		}
	}

	// Resuming after the 3-hour stall seals the pre-stall window at its last block
	// timestamp and starts a clean post-stall window instead of emitting a 3h span.
	resumeAt := time.Date(2026, 12, 6, 8, 2, 32, 0, loc)
	if _, emit := s.RecordBlocks(10, 20, 100*time.Millisecond, resumeAt, StatsReportInterval); emit {
		t.Fatal("first post-stall batch should start a fresh window rather than emitting a 3h span")
	}
	// Pre-stall window remains intact in its original 04:50..04:55 bucket, and
	// 07:00..08:00 still has zero blocks.
	origBucket := s.CalendarSpeedSummary(time.Date(2026, 12, 6, 4, 50, 0, 0, loc), time.Date(2026, 12, 6, 4, 55, 0, 0, loc))
	if origBucket.Blocks != 150 {
		t.Fatalf("original pre-stall bucket blocks = %.2f, want 150", origBucket.Blocks)
	}
	emptyHour := s.CalendarSpeedSummary(time.Date(2026, 12, 6, 7, 0, 0, 0, loc), time.Date(2026, 12, 6, 8, 0, 0, 0, loc))
	if emptyHour.Blocks != 0 || emptyHour.Average != 0 {
		t.Fatalf("post-recovery empty stall hour = %+v, want zero", emptyHour)
	}
}

func TestStatsEndSessionAfterStallDoesNotSmearAcrossGap(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*60*60)
	t0 := time.Date(2026, 12, 6, 4, 54, 50, 0, loc)

	s := NewStats()
	s.InitSession(t0)
	s.RecordBlocks(100, 100, time.Second, t0.Add(5*time.Second), StatsReportInterval)
	s.EndSession(time.Date(2026, 12, 6, 8, 0, 0, 0, loc))

	stalledHour := s.CalendarSpeedSummary(time.Date(2026, 12, 6, 7, 0, 0, 0, loc), time.Date(2026, 12, 6, 8, 0, 0, 0, loc))
	if stalledHour.Blocks != 0 || stalledHour.Average != 0 {
		t.Fatalf("EndSession smeared pre-stall blocks into 07:00..08:00: %+v", stalledHour)
	}
}
