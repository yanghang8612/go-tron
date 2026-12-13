package pruning

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

func newHistoryRangeQueueWorker(t *testing.T, count uint64) (Worker, *pruneBatchCountingStore) {
	t.Helper()
	base := rawdb.NewMemoryDatabase()
	t.Cleanup(func() { _ = base.Close() })
	db := &pruneBatchCountingStore{KeyValueStore: base}
	dir := t.TempDir()
	for block := uint64(1); block <= count; block++ {
		writeSnapPruningChange(t, base, block, block*10, block*10+2)
	}
	if err := rawdb.WriteStageProgress(base, rawdb.StageStateHistoryIndex, count); err != nil {
		t.Fatal(err)
	}
	refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(base, dir, 10, count*10+2, "history/state-domain-change-queued-range.seg")
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshots.PublishManifest(dir, snapshots.NewManifest(10, count*10+2, refs)); err != nil {
		t.Fatal(err)
	}
	return Worker{DB: db, Policy: SnapPolicy(2, 1), SnapshotDir: dir, HistoryRangePrune: true}, db
}

func assertHistoryQueueBlockPresent(t *testing.T, db rawdb.StateKVLatestStore, block uint64, want bool) {
	t.Helper()
	if _, exists, err := rawdb.ReadStateDomainChange(db, block, 1); err != nil || exists != want {
		t.Fatalf("block %d exists=%v want=%v err=%v", block, exists, want, err)
	}
}

func TestWorkerHistoryRangeQueuedGuardBudgetAndBusy(t *testing.T) {
	for _, mode := range []string{"accepted", "index_busy", "try_only"} {
		t.Run(mode, func(t *testing.T) {
			worker, db := newHistoryRangeQueueWorker(t, 600)
			worker.HistoryRangeQueuedChunkBlocks = 64
			worker.HistoryRangeQueuedMaxBlocks = 256
			var queued, tried []uint64
			workAndVerify := func(through uint64, work func() error) (bool, error) {
				if err := work(); err != nil {
					return true, err
				}
				// The durable deletion must finish before either guard releases.
				assertHistoryQueueBlockPresent(t, db, through, false)
				return true, nil
			}
			worker.HistoryRangeGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
				tried = append(tried, through)
				return workAndVerify(through, work)
			}
			if mode != "try_only" {
				worker.HistoryRangeQueuedGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
					queued = append(queued, through)
					if mode == "index_busy" {
						return false, nil
					}
					return workAndVerify(through, work)
				}
			}
			stats, err := worker.PruneTo(602)
			if err != nil {
				t.Fatal(err)
			}
			wantQueued, wantTried := []uint64{64, 128, 192, 256}, []uint64{512, 600}
			wantRuns, wantRows, wantFallback := uint64(6), uint64(600), uint64(0)
			switch mode {
			case "index_busy":
				wantRuns, wantRows, wantFallback = 2, 344, 256
			case "try_only":
				wantQueued, wantTried, wantRuns = nil, []uint64{256, 512, 600}, 3
			}
			if !slices.Equal(queued, wantQueued) || !slices.Equal(tried, wantTried) {
				t.Fatalf("queued=%v tried=%v; want queued=%v tried=%v", queued, tried, wantQueued, wantTried)
			}
			if stats.DeletedDomainChangeBlocks != 600 || stats.HistoryDeletes.RangeRuns != wantRuns || stats.HistoryDeletes.RangeRows != wantRows || stats.HistoryRangeFallbackBlocks != wantFallback {
				t.Fatalf("stats=%+v", stats)
			}
			for _, block := range []uint64{1, 64, 65, 256, 257, 512, 513, 600} {
				assertHistoryQueueBlockPresent(t, db, block, false)
			}
			if db.directDeletes != 0 {
				t.Fatalf("direct deletes bypassed batches: %d", db.directDeletes)
			}
		})
	}
}

func TestWorkerHistoryRangeQueuedGuardFailuresDoNotPublish(t *testing.T) {
	for _, mode := range []string{"proof", "write", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			worker, db := newHistoryRangeQueueWorker(t, 192)
			worker.HistoryRangeQueuedChunkBlocks = 64
			worker.HistoryRangeQueuedMaxBlocks = 256
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			injected := errors.New("queued range failed")
			wantErr := injected
			calls, tries := 0, 0
			worker.HistoryRangeGuard = func(context.Context, uint64, func() error) (bool, error) {
				tries++
				return false, nil
			}
			worker.HistoryRangeQueuedGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
				calls++
				if calls == 2 {
					switch mode {
					case "proof":
						return false, injected
					case "write":
						db.writeErr = injected
					case "cancel":
						cancel()
						wantErr = context.Canceled
						return false, ctx.Err()
					}
				}
				return true, work()
			}
			stats, err := worker.PruneToContext(ctx, 194)
			if !errors.Is(err, wantErr) || stats != (Stats{}) || calls != 2 || tries != 0 {
				t.Fatalf("stats=%+v queued=%d tried=%d err=%v want=%v", stats, calls, tries, err, wantErr)
			}
			// An earlier successful chunk is retry-safe and atomically removed both
			// changesets and StateTxRange rows; the failed chunk must keep both intact
			// and neither fall back to points nor publish pass progress.
			assertHistoryQueueBlockPresent(t, db, 64, false)
			assertHistoryQueueBlockPresent(t, db, 65, true)
			assertHistoryQueueBlockPresent(t, db, 128, true)
			assertHistoryQueueBlockPresent(t, db, 192, true)
			if _, ok, err := rawdb.ReadStateTxRange(db, 64); err != nil || ok {
				t.Fatalf("chunk 1 tx-range 64 survived changeset delete: ok=%v err=%v", ok, err)
			}
			if _, ok, err := rawdb.ReadStateTxRange(db, 65); err != nil || !ok {
				t.Fatalf("failed chunk 2 tx-range 65 unexpectedly deleted: ok=%v err=%v", ok, err)
			}
			for _, stage := range []rawdb.StageID{rawdb.StageSnapshotHotPrune, rawdb.StageSnapshotPrune} {
				if _, exists, err := rawdb.ReadStageProgress(db, stage); err != nil || exists {
					t.Fatalf("failed pass published %s: exists=%v err=%v", stage, exists, err)
				}
			}
			manifest, err := snapshots.LoadProductionManifest(worker.SnapshotDir)
			if err != nil {
				t.Fatal(err)
			}
			if manifest.Progress != nil && (manifest.Progress.HotPruneBlockNum != 0 || manifest.Progress.HotPruneTxNum != 0) {
				t.Fatalf("failed pass published manifest progress: %+v", manifest.Progress)
			}
		})
	}
}

func TestWorkerHistoryRangeQueuedGuardBudgetSurvivesCallbacks(t *testing.T) {
	worker, db := newHistoryRangeQueueWorker(t, 600)
	worker.HistoryRangeQueuedChunkBlocks = 64
	worker.HistoryRangeQueuedMaxBlocks = 256
	var queued, tried []uint64
	worker.HistoryRangeGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
		tried = append(tried, through)
		return true, work()
	}
	worker.HistoryRangeQueuedGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
		queued = append(queued, through)
		return true, work()
	}
	store, flush := newPruneBatchStoreWithRanges(db, maxPruneBatchValueSize, true)
	var stats Stats
	var deleted rawdb.StateDomainChangeDeleteStats
	deleter := worker.historyRangeBlockDeleter(context.Background(), flush, &stats, &deleted)
	if err := deleter(store, nil); err != nil {
		t.Fatal(err)
	}
	// The first short plan spends no queue allowance. Four later eligible
	// attempts exhaust the one pass budget, despite separate callback calls.
	first := uint64(1)
	for _, last := range []uint64{63, 191, 319, 600} {
		blocks := make([]uint64, last-first+1)
		for i := range blocks {
			blocks[i] = first + uint64(i)
		}
		if err := deleter(store, blocks); err != nil {
			t.Fatal(err)
		}
		assertHistoryQueueBlockPresent(t, db, last, false)
		first = last + 1
	}
	if !slices.Equal(queued, []uint64{127, 191, 255, 319}) || !slices.Equal(tried, []uint64{63, 575, 600}) {
		t.Fatalf("callback queue budget or short-tail behavior changed: queued=%v tried=%v", queued, tried)
	}
	if deleted.RangeRuns != 5 || deleted.RangeRows != 512 || deleted.PointRows != 88 {
		t.Fatalf("callback deletes=%+v", deleted)
	}
}

func TestWorkerHistoryRangeQueuedGuardStillRequiresTryGuard(t *testing.T) {
	worker, db := newHistoryRangeQueueWorker(t, 64)
	worker.HistoryRangeQueuedGuard = func(context.Context, uint64, func() error) (bool, error) {
		t.Fatal("queued guard ran without the required Try guard")
		return false, nil
	}
	if _, err := worker.PruneTo(66); err == nil {
		t.Fatal("queue-only worker silently lost its fallback guard")
	}
	assertHistoryQueueBlockPresent(t, db, 1, true)
}

func TestWorkerHistoryRangeQueuedDefaultCoversLargePassAndTail(t *testing.T) {
	worker, db := newHistoryRangeQueueWorker(t, 2150)
	var queued, tried []uint64
	worker.HistoryRangeGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
		tried = append(tried, through)
		return false, nil
	}
	worker.HistoryRangeQueuedGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
		queued = append(queued, through)
		return true, work()
	}
	stats, err := worker.PruneTo(2152)
	if err != nil {
		t.Fatal(err)
	}
	wantQueued := []uint64{256, 512, 768, 1024, 1280, 1536, 1792, 2048, 2150}
	if !slices.Equal(queued, wantQueued) || len(tried) != 0 {
		t.Fatalf("queued=%v tried=%v, want queued=%v tried=[]", queued, tried, wantQueued)
	}
	if stats.HistoryRangeFallbackBlocks != 0 || stats.HistoryDeletes.RangeRuns != 9 || stats.HistoryDeletes.RangeRows != 2150 {
		t.Fatalf("stats=%+v, want 0 fallback and 9 range runs / 2150 rows", stats)
	}
	for _, b := range []uint64{1, 256, 1024, 2048, 2150} {
		assertHistoryQueueBlockPresent(t, db, b, false)
	}
}

func TestWorkerMinimalHistoryRangeCapsAtIndexedCeiling(t *testing.T) {
	for _, rangePrune := range []bool{true, false} {
		name := "range_enabled"
		if !rangePrune {
			name = "range_disabled_point_prune"
		}
		t.Run(name, func(t *testing.T) {
			base := rawdb.NewMemoryDatabase()
			t.Cleanup(func() { _ = base.Close() })
			db := &pruneBatchCountingStore{KeyValueStore: base}
			for block := uint64(1); block <= 200; block++ {
				writeSnapPruningChange(t, base, block, block*10, block*10+2)
			}
			// StageStateHistoryIndex is at 100 while minimal retain window would allow up to 190.
			if err := rawdb.WriteStageProgress(base, rawdb.StageStateHistoryIndex, 100); err != nil {
				t.Fatal(err)
			}
			var maxGuarded uint64
			worker := Worker{
				DB:                db,
				Policy:            MinimalPolicy(10, 5),
				HistoryRangePrune: rangePrune,
			}
			if rangePrune {
				worker.HistoryRangeGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
					if through > maxGuarded {
						maxGuarded = through
					}
					if through > 100 {
						return false, errors.New("proof error: exceeded StageStateHistoryIndex")
					}
					return true, work()
				}
				worker.HistoryRangeQueuedGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
					if through > maxGuarded {
						maxGuarded = through
					}
					if through > 100 {
						return false, errors.New("proof error: exceeded StageStateHistoryIndex")
					}
					return true, work()
				}
			}
			stats, err := worker.PruneTo(200)
			if err != nil {
				t.Fatalf("PruneTo(200) failed despite indexed ceiling: %v", err)
			}
			if stats.DeletedDomainChangeBlocks != 100 || stats.DeletedTxRanges != 100 || stats.HistoryRangeFallbackBlocks != 0 {
				t.Fatalf("stats=%+v, want 100 deleted blocks & tx ranges with 0 fallback", stats)
			}
			if rangePrune && maxGuarded != 100 {
				t.Fatalf("maxGuarded=%d, want 100", maxGuarded)
			}
			assertHistoryQueueBlockPresent(t, db, 100, false)
			assertHistoryQueueBlockPresent(t, db, 101, true)
			if _, ok, err := rawdb.ReadStateTxRange(db, 100); err != nil || ok {
				t.Fatalf("tx-range 100 survived prune: ok=%v err=%v", ok, err)
			}
			if _, ok, err := rawdb.ReadStateTxRange(db, 101); err != nil || !ok {
				t.Fatalf("unindexed tx-range 101 was pruned past indexed ceiling (H3): ok=%v err=%v", ok, err)
			}

			// Normal ETL must still advance cleanly across 101..150 after pruning.
			expectedHash := func(num uint64) (common.Hash, bool, error) {
				tr, ok, err := rawdb.ReadStateTxRange(base, num)
				if err != nil || !ok {
					return common.Hash{}, ok, err
				}
				return tr.BlockHash, true, nil
			}
			rebuilt, err := rawdb.RebuildStateHistoryIndexInterruptible(base, base, 101, 150, etl.Options{TempDir: t.TempDir(), BufferLimit: 1 << 20, BatchSize: 64}, expectedHash, nil)
			if err != nil || rebuilt.BlocksScanned != 50 {
				t.Fatalf("RebuildStateHistoryIndexInterruptible(101..150) after prune: res=%+v err=%v", rebuilt, err)
			}

			// Re-running a zero-delete pass while StageStateHistoryIndex is still at 100
			// must cap VerifiedHotPrunedThrough at 100 instead of headNum-HistoryWindow (190),
			// so PostingPruneWorker cannot drop postings for still-unpruned blocks 101..190.
			stats2, err := worker.PruneTo(200)
			if err != nil {
				t.Fatalf("second PruneTo(200): %v", err)
			}
			if stats2.DeletedDomainChangeBlocks != 0 {
				t.Fatalf("expected 0 deleted blocks on capped second pass, got %+v", stats2)
			}
			if stats2.VerifiedHotPrunedThrough != 100 {
				t.Fatalf("VerifiedHotPrunedThrough = %d, want capped at indexedCeiling 100", stats2.VerifiedHotPrunedThrough)
			}
		})
	}
}

func TestWorkerFiniteModeMidPassFailureAtomicTxRangeAndRetentionGrowth(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	t.Cleanup(func() { _ = base.Close() })
	db := &pruneBatchCountingStore{KeyValueStore: base}
	for block := uint64(1); block <= 768; block++ {
		writeSnapPruningChange(t, base, block, block*10, block*10+2)
	}
	if err := rawdb.WriteStageProgress(base, rawdb.StageStateHistoryIndex, 512); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("chunk 2 interrupted")
	calls := 0
	worker := Worker{
		DB:                            db,
		Policy:                        BlocksPolicy(256, 2),
		HistoryRangePrune:             true,
		HistoryRangeQueuedChunkBlocks: 256,
		HistoryRangeQueuedMaxBlocks:   512,
		HistoryRangeGuard: func(context.Context, uint64, func() error) (bool, error) {
			return false, nil
		},
		HistoryRangeQueuedGuard: func(_ context.Context, through uint64, work func() error) (bool, error) {
			calls++
			if calls == 2 {
				return false, injected
			}
			return true, work()
		},
	}
	if _, err := worker.PruneTo(768); !errors.Is(err, injected) {
		t.Fatalf("PruneTo(768) err = %v, want %v", err, injected)
	}
	// Chunk 1 (1..256) committed atomically: BOTH changesets AND StateTxRange
	// must be gone so reopening with retention=1024 never exposes missing history.
	for _, b := range []uint64{1, 100, 256} {
		assertHistoryQueueBlockPresent(t, db, b, false)
		if _, ok, err := rawdb.ReadStateTxRange(db, b); err != nil || ok {
			t.Fatalf("block %d tx-range survived atomic chunk 1 prune (H2): ok=%v err=%v", b, ok, err)
		}
	}
	// Chunk 2 (257..512) and retained suffix (513..768) must keep BOTH intact.
	for _, b := range []uint64{257, 512, 768} {
		assertHistoryQueueBlockPresent(t, db, b, true)
		if _, ok, err := rawdb.ReadStateTxRange(db, b); err != nil || !ok {
			t.Fatalf("block %d tx-range lost on failed chunk 2: ok=%v err=%v", b, ok, err)
		}
	}
}

func TestWorkerHistoryRangeQueuedClampsChunkAndEnforcesDurationBudget(t *testing.T) {
	worker, db := newHistoryRangeQueueWorker(t, 800)
	// Exceeding maxHistoryRangeGuardBlocks (256) must be clamped to 256, and
	// exhausting HistoryRangeQueuedMaxDuration must fall back to Try guard (M5).
	worker.HistoryRangeQueuedChunkBlocks = 1024
	worker.HistoryRangeQueuedMaxBlocks = 25_000
	worker.HistoryRangeQueuedMaxDuration = 15 * time.Millisecond
	var queued, tried []uint64
	worker.HistoryRangeQueuedGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
		queued = append(queued, through)
		time.Sleep(20 * time.Millisecond)
		return true, work()
	}
	worker.HistoryRangeGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
		tried = append(tried, through)
		return true, work()
	}
	stats, err := worker.PruneTo(802)
	if err != nil {
		t.Fatalf("PruneTo(802): %v", err)
	}
	// Chunk 1 must be clamped to 256 (not 1024), and its 20ms sleep exhausts the
	// 15ms queued duration budget so remaining chunks (512, 768, 800) use Try guard.
	if !slices.Equal(queued, []uint64{256}) || !slices.Equal(tried, []uint64{512, 768, 800}) {
		t.Fatalf("queued=%v tried=%v, want queued=[256] tried=[512 768 800]", queued, tried)
	}
	if stats.DeletedDomainChangeBlocks != 800 || stats.DeletedTxRanges != 800 {
		t.Fatalf("stats=%+v, want 800 blocks and tx-ranges deleted", stats)
	}
	assertHistoryQueueBlockPresent(t, db, 800, false)
}

func TestWorkerColdModeCapsAtIndexedCeilingAcrossRangeDisabledAndBusyFallback(t *testing.T) {
	for _, tc := range []struct {
		name       string
		policy     Policy
		rangePrune bool
	}{
		{name: "snap_range_disabled", policy: SnapPolicy(2, 1), rangePrune: false},
		{name: "snap_guard_busy_fallback", policy: SnapPolicy(2, 1), rangePrune: true},
		{name: "archive_range_disabled", policy: ArchiveColdPolicy(2, 1), rangePrune: false},
		{name: "archive_guard_busy_fallback", policy: ArchiveColdPolicy(2, 1), rangePrune: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			worker, db := newHistoryRangeQueueWorker(t, 200)
			worker.Policy = tc.policy
			worker.HistoryRangePrune = tc.rangePrune
			// Simulate bounded sync completion leaving StageStateHistoryIndex lagging
			// at 100 while verified cold segments already cover blocks 1..200 (H4).
			if err := rawdb.WriteStageProgress(db, rawdb.StageStateHistoryIndex, 100); err != nil {
				t.Fatal(err)
			}
			if tc.rangePrune {
				// Always return busy so hot pruning takes the fallback branch.
				worker.HistoryRangeGuard = func(context.Context, uint64, func() error) (bool, error) {
					return false, nil
				}
				worker.HistoryRangeQueuedGuard = func(context.Context, uint64, func() error) (bool, error) {
					return false, nil
				}
			}
			stats, err := worker.PruneTo(202)
			if err != nil {
				t.Fatalf("PruneTo(202): %v", err)
			}
			if stats.DeletedDomainChangeBlocks != 100 || stats.DeletedTxRanges != 100 {
				t.Fatalf("stats=%+v, want capped at indexed ceiling 100", stats)
			}
			if tc.rangePrune && stats.HistoryRangeFallbackBlocks != 100 {
				t.Fatalf("expected 100 busy-fallback blocks, got %+v", stats)
			}
			assertHistoryQueueBlockPresent(t, db, 100, false)
			assertHistoryQueueBlockPresent(t, db, 101, true)
			if _, ok, err := rawdb.ReadStateTxRange(db, 100); err != nil || ok {
				t.Fatalf("tx-range 100 survived prune: ok=%v err=%v", ok, err)
			}
			if _, ok, err := rawdb.ReadStateTxRange(db, 101); err != nil || !ok {
				t.Fatalf("unindexed cold-covered tx-range 101 was pruned past indexed ceiling (H4): ok=%v err=%v", ok, err)
			}

			// Normal ETL must still advance cleanly across 101..150 after cold pruning.
			expectedHash := func(num uint64) (common.Hash, bool, error) {
				tr, ok, err := rawdb.ReadStateTxRange(db, num)
				if err != nil || !ok {
					return common.Hash{}, ok, err
				}
				return tr.BlockHash, true, nil
			}
			rebuilt, err := rawdb.RebuildStateHistoryIndexInterruptible(db, db, 101, 150, etl.Options{TempDir: t.TempDir(), BufferLimit: 1 << 20, BatchSize: 64}, expectedHash, nil)
			if err != nil || rebuilt.BlocksScanned != 50 {
				t.Fatalf("RebuildStateHistoryIndexInterruptible(101..150) after cold prune: res=%+v err=%v", rebuilt, err)
			}
		})
	}
}

type nonBatchingPruneStore struct {
	Store
}

func TestWorkerRejectsNonBatchingStoreForHotHistoryPrune(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	t.Cleanup(func() { _ = base.Close() })
	writeSnapPruningChange(t, base, 1, 10, 12)
	if err := rawdb.WriteStageProgress(base, rawdb.StageStateHistoryIndex, 1); err != nil {
		t.Fatal(err)
	}
	worker := Worker{
		DB:     nonBatchingPruneStore{Store: base},
		Policy: MinimalPolicy(2, 1),
	}
	_, err := worker.PruneTo(10)
	if err == nil || !strings.Contains(err.Error(), "atomic batch-capable store") {
		t.Fatalf("expected atomic batch-capable store error (M8/L9), got %v", err)
	}
	// Must fail before deleting either changeset or tx-range.
	assertHistoryQueueBlockPresent(t, base, 1, true)
	if _, ok, err := rawdb.ReadStateTxRange(base, 1); err != nil || !ok {
		t.Fatalf("non-batching store mutated tx-range before failing: ok=%v err=%v", ok, err)
	}
}
