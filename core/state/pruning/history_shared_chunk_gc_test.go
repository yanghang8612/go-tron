package pruning

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

type gcTxRangeScanCounter struct {
	ethdb.KeyValueStore
	starts []uint64
}

func (d *gcTxRangeScanCounter) NewIterator(prefix, start []byte) ethdb.Iterator {
	if len(start) == 8 {
		block := binary.BigEndian.Uint64(start)
		if block >= 1024 && block <= 3071 {
			d.starts = append(d.starts, block)
		}
	}
	return d.KeyValueStore.NewIterator(prefix, start)
}

func TestWorkerSharedGCProbeBusySkipsCoverageAndRetriesAfterWrap(t *testing.T) {
	w, db := newSharedGCWorkerBuckets(t, 2)
	w.HistorySharedChunkGC = false
	if _, err := w.PruneTo(3074); err != nil {
		t.Fatal(err)
	}
	tracked := &gcTxRangeScanCounter{KeyValueStore: db}
	w.DB, w.HistorySharedChunkGC = tracked, true
	w.HistoryRangeGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) { return true, work() }
	w.HistoryRangeQueuedGuard = w.HistoryRangeGuard
	w.HistoryRangeGuardProbe = func(context.Context) (bool, error) { return false, nil }
	first, err := w.PruneTo(3074)
	if err != nil || first.HistoryChunkGC.Candidates != 2 || first.HistoryChunkGC.Retired != 1 || first.HistoryChunkGC.ProbeAttempts != 1 || first.HistoryChunkGC.ProbeBusy != 1 || first.HistoryChunkGC.Busy != 0 || first.HistoryChunkGC.QueuedAttempts != 1 || !slices.Contains(tracked.starts, uint64(1024)) || slices.Contains(tracked.starts, uint64(2048)) {
		t.Fatalf("busy probe re-read cold coverage: stats=%+v starts=%v err=%v", first.HistoryChunkGC, tracked.starts, err)
	}
	second, err := w.PruneTo(3074) // the completed first page wrapped the cursor
	if err != nil || second.HistoryChunkGC.Retired != 1 || second.HistoryChunkGC.QueuedAttempts != 1 {
		t.Fatalf("queued retry after wrap = %+v %v", second.HistoryChunkGC, err)
	}
	third, err := w.PruneTo(3074)
	if err != nil || third.HistoryChunkGC.Candidates != 0 {
		t.Fatalf("retired buckets revisited as active: %+v %v", third.HistoryChunkGC, err)
	}
}

func TestWorkerSharedGCReadyProbeNeverAuthorizesRetirement(t *testing.T) {
	w, db := newSharedGCWorkerBuckets(t, 3)
	w.HistorySharedChunkGC = false
	if _, err := w.PruneTo(4098); err != nil {
		t.Fatal(err)
	}
	w.HistorySharedChunkGC = true
	w.HistoryRangeGuardProbe = func(context.Context) (bool, error) { return true, nil }
	w.HistoryRangeQueuedGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) { return true, work() }
	guardCalls := 0
	w.HistoryRangeGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) {
		guardCalls++
		switch guardCalls {
		case 1:
			return false, nil // lock became busy after the ready hint
		case 2:
			return false, errors.New("canonical proof changed")
		default:
			return true, work()
		}
	}
	first, err := w.PruneTo(4098)
	if err != nil || first.HistoryChunkGC.ProbeAttempts != 2 || first.HistoryChunkGC.ProbeBusy != 0 || first.HistoryChunkGC.Busy != 1 || first.HistoryChunkGC.Errors != 1 || first.HistoryChunkGC.Retired != 1 {
		t.Fatalf("final busy after ready probe = %+v %v", first.HistoryChunkGC, err)
	}
	second, err := w.PruneTo(4098) // error retained the cursor for another full proof
	if err != nil || second.HistoryChunkGC.Retired != 2 || second.HistoryChunkGC.ProbeAttempts != 1 {
		t.Fatalf("retry after changed proof = %+v %v", second.HistoryChunkGC, err)
	}
	if guardCalls != 3 {
		t.Fatalf("final guard calls = %d, want retry after changed proof", guardCalls)
	}
	page, err := rawdb.ScanStateHistoryChunkGCBuckets(context.Background(), db, nil, 4098, 64, 4)
	if err != nil || len(page.Buckets) != 0 {
		t.Fatalf("retired metadata still active: %+v %v", page, err)
	}
}

func TestWorkerSharedGCNoQueueRetainsFirstFullGuardAttempt(t *testing.T) {
	w, _ := newSharedGCWorkerBuckets(t, 2)
	w.HistorySharedChunkGC = false
	if _, err := w.PruneTo(3074); err != nil {
		t.Fatal(err)
	}
	w.HistorySharedChunkGC = true
	w.HistoryRangeGuardProbe = func(context.Context) (bool, error) { return false, nil }
	guardCalls := 0
	w.HistoryRangeGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) {
		guardCalls++
		return true, work()
	}
	stats, err := w.PruneTo(3074)
	if err != nil || stats.HistoryChunkGC.Retired != 1 || stats.HistoryChunkGC.ProbeBusy != 1 || stats.HistoryChunkGC.ProbeAttempts != 1 || guardCalls != 1 {
		t.Fatalf("first no-queue guard starved by busy hint: %+v calls=%d err=%v", stats.HistoryChunkGC, guardCalls, err)
	}
}

func TestWorkerSharedGCIncompleteFirstBucketRetainsQueue(t *testing.T) {
	w, db := newSharedGCWorkerBuckets(t, 2)
	w.HistorySharedChunkGC = false
	if _, err := w.PruneTo(3074); err != nil {
		t.Fatal(err)
	}
	w.HistorySharedChunkGC = true
	// Republish cold coverage covering only bucket 2 ([2048..3071]) so bucket 1
	// genuinely lacks complete coverage in both hot and cold storage.
	republishSharedGCMissingFirstBucketCoverage(t, w.SnapshotDir, db, 2)
	queued, probed := 0, 0
	w.HistoryRangeGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) { return true, work() }
	w.HistoryRangeQueuedGuard = func(ctx context.Context, through uint64, work func() error) (bool, error) {
		queued++
		if through != 3071 {
			t.Fatalf("queued incomplete bucket boundary %d", through)
		}
		return w.HistoryRangeGuard(ctx, through, work)
	}
	w.HistoryRangeGuardProbe = func(context.Context) (bool, error) { probed++; return true, nil }
	first, err := w.PruneTo(3074)
	if err != nil || first.HistoryChunkGC.NotCovered != 1 || first.HistoryChunkGC.Retired != 1 || first.HistoryChunkGC.QueuedAttempts != 1 || queued != 1 || probed != 0 {
		t.Fatalf("incomplete first bucket consumed queue/probe: %+v queued=%d probed=%d err=%v", first.HistoryChunkGC, queued, probed, err)
	}
	// The incomplete first bucket has not consumed the queue allowance.
}

func TestWorkerSharedGCProbeCancellation(t *testing.T) {
	w, _ := newSharedGCWorkerBuckets(t, 2)
	ctx, cancel := context.WithCancel(context.Background())
	guardCalls := 0
	w.HistoryRangeGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) {
		guardCalls++
		return false, nil // the first covered candidate retains the full Try attempt
	}
	w.HistoryRangeGuardProbe = func(context.Context) (bool, error) { cancel(); return true, nil }
	gate, err := w.newSnapshotStateDomainChangeCoverageGate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	canceledStats := w.pruneHistorySharedChunks(ctx, gate, 3074)
	if !errors.Is(ctx.Err(), context.Canceled) || canceledStats.ProbeAttempts != 1 || canceledStats.Errors != 1 || guardCalls != 1 || canceledStats.Retired != 0 {
		t.Fatalf("canceled ready hint reached final guard: ctx=%v stats=%+v calls=%d", ctx.Err(), canceledStats, guardCalls)
	}
}

// This scope is private to a fixture's one complete pack; Put queues into one
// atomic Pebble batch and reads see committed prior data. No test writes schema
// prefixes or manufactures a shared pack/meta: the production writer does it.
type sharedGCFixtureWriter struct {
	ethdb.KeyValueStore
	batch ethdb.Batch
}

func (w sharedGCFixtureWriter) Put(key, value []byte) error       { return w.batch.Put(key, value) }
func (sharedGCFixtureWriter) StateHistoryChunkWritesAtomic() bool { return true }

func newSharedGCWorker(t *testing.T) (Worker, ethdb.KeyValueStore) {
	return newSharedGCWorkerBuckets(t, 1)
}

func newSharedGCWorkerBuckets(t *testing.T, buckets uint64) (Worker, ethdb.KeyValueStore) {
	t.Helper()
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	first, last := uint64(1024), (buckets+1)*1024-1
	for block := first; block <= last; block++ {
		change, _, _ := writeSnapPruningChange(t, db, block, block*10, block*10+2)
		change.BlockHash = common.Hash{1, byte(block)}
		if err := rawdb.WriteStateTxRange(db, block, change.BlockHash, block*10, block*10+2); err != nil {
			t.Fatal(err)
		}
		if block%rawdb.StateHistoryChunkBucketBlocks == 0 {
			rng := rand.New(rand.NewPCG(19, 29))
			piece := make([]byte, 128<<10)
			for i := range piece {
				piece[i] = byte(rng.Uint32())
			}
			change.Prev = bytes.Repeat(piece, 8)
			batch := db.NewBatch()
			scope := sharedGCFixtureWriter{KeyValueStore: db, batch: batch}
			rawdb.SetStateHistoryCrossBlockDedup(true)
			err := rawdb.WriteStateDomainChangeBlockRows(scope, []*rawdb.StateDomainChange{change})
			rawdb.SetStateHistoryCrossBlockDedup(false)
			if err != nil {
				t.Fatal(err)
			}
			if err := batch.Write(); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
			if closer, ok := batch.(interface{ Close() }); ok {
				closer.Close()
			}
		}
	}
	page, err := rawdb.ScanStateHistoryChunkGCBuckets(context.Background(), db, nil, last, 64, 4)
	if err != nil || len(page.Buckets) != int(min(buckets, 4)) || page.Buckets[0] != 1 {
		t.Fatalf("production writer did not seed shared bucket: %+v %v", page, err)
	}
	if err := rawdb.WriteStageProgress(db, rawdb.StageStateHistoryIndex, last); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, first*10, last*10+2, "history/state-domain-change-shared-gc.seg")
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshots.PublishManifest(dir, snapshots.NewManifest(first*10, last*10+2, refs)); err != nil {
		t.Fatal(err)
	}
	return Worker{DB: db, Policy: ArchiveColdPolicy(2, 1), SnapshotDir: dir, HistorySharedChunkGC: true, historyChunkGC: &historyChunkGCState{}}, db
}

func TestWorkerSharedChunkGCAfterFlushAndBusyRetry(t *testing.T) {
	w, db := newSharedGCWorker(t)
	calls := 0
	w.HistoryRangeGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
		calls++
		if through != 2047 {
			t.Fatalf("guard boundary = %d", through)
		}
		// GC must see the committed pack deletion even when the old hot
		// pruner took its unguarded point path and its cursor has moved on.
		rows := 0
		if err := rawdb.IterateStateDomainChanges(db, 1024, func(*rawdb.StateDomainChange) (bool, error) { rows++; return true, nil }); err != nil {
			t.Fatal(err)
		}
		if rows != 0 {
			t.Fatal("GC invoked before pack-delete batch flush")
		}
		if calls == 1 {
			return false, nil
		}
		return true, work()
	}
	first, err := w.PruneTo(2050)
	if err != nil || first.HistoryChunkGC.Busy != 1 || first.HistoryChunkGC.Retired != 0 {
		t.Fatalf("first = %+v %v", first, err)
	}
	if _, ok, err := rawdb.ReadStateTxRange(db, 1024); err != nil || ok {
		t.Fatalf("hot tx range 1024 survived snap prune %v %v", ok, err)
	}
	// Even with hot StateTxRange rows pruned, retry resolves cold coverage via
	// Manager.IterateStateTxRangesByBlockRangeContext and retires the bucket.
	second, err := w.PruneTo(2050)
	if err != nil || second.HistoryChunkGC.Retired != 1 || second.DeletedDomainChangeBlocks != 0 {
		t.Fatalf("retry = %+v %v", second, err)
	}
	third, err := w.PruneTo(2050)
	if err != nil || third.HistoryChunkGC.Candidates != 0 || calls != 2 {
		t.Fatalf("retired revisit = %+v calls=%d %v", third, calls, err)
	}
}

func TestWorkerSharedChunkGCRetainsMissingProofAndRepairs(t *testing.T) {
	w, db := newSharedGCWorker(t)
	w.HistoryRangeGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) { return true, work() }
	coverage, err := w.newSnapshotStateDomainChangeCoverageGate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	covered, err := w.historyChunkBucketCovered(context.Background(), coverage, 2050, 1024, 2047)
	if err != nil || !covered {
		t.Fatalf("complete bucket proof = %v %v", covered, err)
	}
	// Write a zero-hash hot tx range row at 1536 (corrupt proof) and verify fail-closed retention.
	if err := rawdb.WriteStateTxRange(db, 1536, common.Hash{}, 15360, 15362); err != nil {
		t.Fatal(err)
	}
	got := w.pruneHistorySharedChunks(context.Background(), coverage, 2050)
	if got.NotCovered != 1 || got.Retired != 0 || got.Errors != 0 {
		t.Fatalf("corrupt hot proof = %+v", got)
	}
	if err := rawdb.WriteStateTxRange(db, 1536, common.Hash{1, byte(1536 & 0xff)}, 15360, 15362); err != nil {
		t.Fatal(err)
	}
	// Complete proof is still insufficient while any pack/repair remains.
	got = w.pruneHistorySharedChunks(context.Background(), coverage, 2050)
	if got.NonEmpty != 1 || got.Retired != 0 {
		t.Fatalf("live pack = %+v", got)
	}
	// Missing cold coverage at 1536 (with hot row deleted) must also retain bucket.
	if err := rawdb.DeleteStateTxRange(db, 1536); err != nil {
		t.Fatal(err)
	}
	partialDir := t.TempDir()
	refs1, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, partialDir, 1024*10, 1535*10+2, "history/state-domain-change-partial-a.seg")
	if err != nil {
		t.Fatal(err)
	}
	refs2, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, partialDir, 1537*10, 2047*10+2, "history/state-domain-change-partial-b.seg")
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshots.PublishManifest(partialDir, snapshots.NewManifest(1024*10, 2047*10+2, append(refs1, refs2...))); err != nil {
		t.Fatal(err)
	}
	w.SnapshotDir = partialDir
	partialCoverage, err := w.newSnapshotStateDomainChangeCoverageGate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got = w.pruneHistorySharedChunks(context.Background(), partialCoverage, 2050)
	if got.NotCovered != 1 || got.Retired != 0 || got.Errors != 0 {
		t.Fatalf("missing cold+hot proof = %+v", got)
	}
}

func TestWorkerSharedChunkGCErrorDoesNotBlockNormalPrune(t *testing.T) {
	w, _ := newSharedGCWorker(t)
	w.HistoryRangeGuard = func(context.Context, uint64, func() error) (bool, error) { return false, errors.New("proof changed") }
	stats, err := w.PruneTo(2050)
	if err != nil || stats.DeletedDomainChangeBlocks != 1024 || stats.HistoryChunkGC.Errors != 1 || stats.HistoryChunkGC.LastError != "proof changed" {
		t.Fatalf("isolated GC failure = %+v %v", stats, err)
	}
	w.HistoryRangeGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) { return true, work() }
	retry, err := w.PruneTo(2050)
	if err != nil || retry.HistoryChunkGC.Retired != 1 {
		t.Fatalf("error retry = %+v %v", retry, err)
	}
}

func TestWorkerSharedChunkGCRequiresLiveSafetyConfiguration(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	for _, worker := range []Worker{
		{DB: db, Policy: FullPolicy(2, 1), HistorySharedChunkGC: true},
		{DB: db, Policy: ArchiveColdPolicy(2, 1), SnapshotDir: t.TempDir(), HistorySharedChunkGC: true},
	} {
		if _, err := worker.PruneTo(2050); err == nil {
			t.Fatal("accepted missing live GC proof")
		}
	}
}

func TestWorkerSharedChunkGCQueuedBudgetAndMetrics(t *testing.T) {
	for _, mode := range []string{"accepted", "index-busy", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			w, _ := newSharedGCWorkerBuckets(t, 5)
			var queued, tried []uint64
			w.HistoryRangeGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
				tried = append(tried, through)
				return true, work()
			}
			if mode != "disabled" {
				w.HistoryRangeQueuedGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
					queued = append(queued, through)
					if mode == "index-busy" {
						return false, nil
					}
					return true, work()
				}
			}
			stats, err := w.PruneTo(6146)
			if err != nil {
				t.Fatal(err)
			}
			got := stats.HistoryChunkGC
			wantTried, wantQueued, wantRetired := []uint64{3071, 4095, 5119}, []uint64{2047}, uint64(4)
			if mode == "disabled" {
				wantTried, wantQueued = []uint64{2047, 3071, 4095, 5119}, nil
			} else if mode == "index-busy" {
				wantRetired = 3
			}
			if !slices.Equal(tried, wantTried) || !slices.Equal(queued, wantQueued) || got.Candidates != 4 || got.Retired != wantRetired || got.Errors != 0 {
				t.Fatalf("queued=%v tried=%v stats=%+v", queued, tried, got)
			}
			if got.QueuedAttempts != uint64(len(wantQueued)) || got.QueuedErrors != 0 || got.QueuedWorkMaxNanos > got.QueuedWorkNanos {
				t.Fatalf("queue accounting=%+v", got)
			}
			if mode == "accepted" && (got.QueuedAdmitted != 1 || got.QueuedBusy != 0 || got.QueuedWorkNanos == 0) {
				t.Fatalf("admitted accounting=%+v", got)
			}
			if mode == "index-busy" && (got.Busy != 1 || got.QueuedBusy != 1 || got.QueuedAdmitted != 0 || got.QueuedWorkNanos != 0) {
				t.Fatalf("busy accounting=%+v", got)
			}
			// The independent page limit remains four. A later pass grants a
			// fresh, single queue allowance to the fifth bucket.
			queued, tried = nil, nil
			second, err := w.PruneTo(6146)
			if err != nil || second.HistoryChunkGC.Candidates != 1 || second.HistoryChunkGC.QueuedAttempts != uint64(len(wantQueued)) {
				t.Fatalf("next page=%+v err=%v", second.HistoryChunkGC, err)
			}
			if mode != "disabled" && !slices.Equal(queued, []uint64{6143}) {
				t.Fatalf("next queue=%v", queued)
			}
			total := w.historyChunkGC.stats()
			if total.QueuedAttempts != got.QueuedAttempts+second.HistoryChunkGC.QueuedAttempts || total.QueuedWorkNanos != got.QueuedWorkNanos+second.HistoryChunkGC.QueuedWorkNanos || total.QueuedWorkMaxNanos != max(got.QueuedWorkMaxNanos, second.HistoryChunkGC.QueuedWorkMaxNanos) {
				t.Fatalf("cumulative queue accounting=%+v", total)
			}
			gauges := newHistoryChunkGCMetrics(t.Name() + "/")
			updateHistoryChunkGCMetrics(gauges, true, total)
			for name, want := range map[string]uint64{"queued_attempts": total.QueuedAttempts, "queued_admitted": total.QueuedAdmitted, "queued_busy": total.QueuedBusy, "queued_errors": total.QueuedErrors, "queued_work_total_ns": total.QueuedWorkNanos, "queued_work_max_ns": total.QueuedWorkMaxNanos} {
				if got := gauges[name].Snapshot().Value(); got != int64(want) {
					t.Fatalf("%s=%d want=%d", name, got, want)
				}
			}
		})
	}
}

func TestWorkerSharedChunkGCQueueRequiresEntireCoverage(t *testing.T) {
	w, db := newSharedGCWorkerBuckets(t, 2)
	// Omit block 1536 from cold coverage and delete its hot row so bucket 1
	// genuinely lacks complete coverage while bucket 2 remains fully covered.
	republishSharedGCMissingFirstBucketCoverage(t, w.SnapshotDir, db, 2)
	coverage, err := w.newSnapshotStateDomainChangeCoverageGate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var queued []uint64
	w.HistoryRangeGuard = func(context.Context, uint64, func() error) (bool, error) {
		t.Fatal("missing coverage consumed queue allowance")
		return false, nil
	}
	w.HistoryRangeQueuedGuard = func(_ context.Context, through uint64, work func() error) (bool, error) {
		queued = append(queued, through)
		return true, work()
	}
	got := w.pruneHistorySharedChunks(context.Background(), coverage, 3074)
	if !slices.Equal(queued, []uint64{3071}) || got.NotCovered != 1 || got.NonEmpty != 1 || got.QueuedAttempts != 1 || got.Retired != 0 || got.Errors != 0 {
		t.Fatalf("covered admission=%v stats=%+v", queued, got)
	}
}

func republishSharedGCMissingFirstBucketCoverage(t *testing.T, dir string, db ethdb.KeyValueStore, buckets uint64) {
	t.Helper()
	if err := rawdb.DeleteStateTxRange(db, 1536); err != nil {
		t.Fatal(err)
	}
	last := (buckets+1)*rawdb.StateHistoryChunkBucketBlocks - 1
	// Publish cold coverage only for [2048, last] (bucket 2+), omitting bucket 1.
	fromTx := uint64(2048) * 10
	toTx := last*10 + 2
	// Ensure hot rows for bucket 2 exist if already pruned by earlier pass by
	// reading from the existing cold manifest if needed.
	oldMgr, err := snapshots.OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	wasPruned := false
	if _, ok, err := rawdb.ReadStateTxRange(db, 2048); err != nil {
		t.Fatal(err)
	} else if !ok {
		wasPruned = true
		if _, err := oldMgr.RestoreStateDomainHistory(db, fromTx, toTx); err != nil {
			t.Fatal(err)
		}
	}
	refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTx, toTx, "history/state-domain-change-shared-gc-bucket2.seg")
	if err != nil {
		t.Fatal(err)
	}
	manifest := snapshots.NewManifest(fromTx, toTx, refs)
	if oldManifest := oldMgr.Manifest(); oldManifest != nil && oldManifest.Progress != nil {
		manifest.Progress = oldManifest.Progress
	}
	if err := snapshots.PublishManifest(dir, manifest); err != nil {
		t.Fatal(err)
	}
	// Remove restored bucket 2 hot rows if the caller had already pruned them.
	if wasPruned {
		for block := uint64(2048); block <= last; block++ {
			if err := rawdb.DeleteStateDomainChanges(db, block); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.DeleteStateTxRange(db, block); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestWorkerSharedChunkGCQueueContentionAndCancellation(t *testing.T) {
	for _, mode := range []string{"handoff", "cancel", "proof-changed"} {
		t.Run(mode, func(t *testing.T) {
			w, db := newSharedGCWorker(t)
			var chain sync.Mutex
			chain.Lock()
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(chain.Unlock) }
			defer release()
			entered := make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			proofErr := errors.New("canonical proof changed while waiting")
			proofChanged := false // written under chain; observed after handoff
			w.HistoryRangeGuard = func(context.Context, uint64, func() error) (bool, error) {
				t.Error("queued candidate fell back to opportunistic guard")
				return false, nil
			}
			w.HistoryRangeQueuedGuard = func(ctx context.Context, through uint64, work func() error) (bool, error) {
				close(entered)
				chain.Lock()
				defer chain.Unlock()
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if proofChanged {
					return false, proofErr
				}
				return true, work()
			}
			type outcome struct {
				stats Stats
				err   error
			}
			done := make(chan outcome, 1)
			go func() {
				stats, err := w.PruneToContext(ctx, 2050)
				done <- outcome{stats, err}
			}()
			joined := false
			defer func() {
				cancel()
				release()
				if !joined {
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Error("queued GC goroutine did not finish")
					}
				}
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("GC did not queue")
			}
			select {
			case result := <-done:
				joined = true
				t.Fatalf("GC escaped held writer mutex: %+v", result)
			default:
			}
			// Normal hot deletions are committed before GC waits, but chunks
			// are still available until the protected retirement can run.
			page, err := rawdb.ScanStateHistoryChunkGCBuckets(context.Background(), db, nil, 2050, 64, 4)
			if err != nil || len(page.Buckets) != 1 {
				t.Fatalf("retired before handoff: %+v %v", page, err)
			}
			if mode == "cancel" {
				cancel()
			} else if mode == "proof-changed" {
				proofChanged = true
			}
			release()
			var result outcome
			select {
			case result = <-done:
				joined = true
			case <-time.After(5 * time.Second):
				t.Fatal("GC did not finish after handoff")
			}
			got := w.historyChunkGC.stats()
			if mode == "handoff" {
				if result.err != nil || got.Retired != 1 || got.QueuedAdmitted != 1 || got.QueuedErrors != 0 {
					t.Fatalf("handoff result=%+v GC=%+v", result, got)
				}
			} else {
				if got.Retired != 0 || got.QueuedAdmitted != 0 || got.QueuedErrors != 1 || got.QueuedWorkNanos != 0 || len(w.historyChunkGC.cursor) != 0 {
					t.Fatalf("failed handoff published retirement/cursor: %+v", got)
				}
				if mode == "cancel" && (!errors.Is(result.err, context.Canceled) || result.stats != (Stats{})) {
					t.Fatalf("cancellation published pass: %+v", result)
				}
				if mode == "proof-changed" && (result.err != nil || result.stats.HistoryChunkGC.LastError != proofErr.Error()) {
					t.Fatalf("optional GC error blocked normal prune: %+v", result)
				}
				w.HistoryRangeQueuedGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) { return true, work() }
				retry, err := w.PruneTo(2050)
				if err != nil || retry.HistoryChunkGC.Retired != 1 {
					t.Fatalf("failed handoff retry=%+v %v", retry, err)
				}
			}
			if !chain.TryLock() {
				t.Fatal("GC leaked the writer mutex")
			}
			chain.Unlock()
		})
	}
}

type sharedGCQueuedFailStore struct {
	ethdb.KeyValueStore
	err error
}

func (s *sharedGCQueuedFailStore) NewBatch() ethdb.Batch {
	return &sharedGCQueuedFailBatch{Batch: s.KeyValueStore.NewBatch(), store: s}
}

type sharedGCQueuedFailBatch struct {
	ethdb.Batch
	store *sharedGCQueuedFailStore
}

func (b *sharedGCQueuedFailBatch) Close() {
	if closer, ok := b.Batch.(interface{ Close() }); ok {
		closer.Close()
	}
}

func (b *sharedGCQueuedFailBatch) Write() error {
	if b.store.err != nil {
		return b.store.err
	}
	return b.Batch.Write()
}

func TestWorkerSharedChunkGCQueuedRetirementFailureIsRetryable(t *testing.T) {
	w, db := newSharedGCWorker(t)
	store := &sharedGCQueuedFailStore{KeyValueStore: db}
	w.DB = store
	injected := errors.New("retirement batch failed")
	w.HistoryRangeGuard = func(context.Context, uint64, func() error) (bool, error) {
		t.Fatal("failed queued retirement fell back")
		return false, nil
	}
	w.HistoryRangeQueuedGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) {
		// Inject only in the retirement callback, after ordinary history
		// deletes were flushed; later progress writes remain available.
		store.err = injected
		defer func() { store.err = nil }()
		return true, work()
	}
	first, err := w.PruneTo(2050)
	got := first.HistoryChunkGC
	if err != nil || first.DeletedDomainChangeBlocks != 1024 || got.Retired != 0 || got.Errors != 1 || got.QueuedAttempts != 1 || got.QueuedAdmitted != 1 || got.QueuedErrors != 1 || got.QueuedWorkNanos == 0 || len(w.historyChunkGC.cursor) != 0 {
		t.Fatalf("retirement failure=%+v %v", first, err)
	}
	page, err := rawdb.ScanStateHistoryChunkGCBuckets(context.Background(), db, nil, 2050, 64, 4)
	if err != nil || len(page.Buckets) != 1 {
		t.Fatalf("failed batch published retired marker: %+v %v", page, err)
	}
	w.HistoryRangeQueuedGuard = func(_ context.Context, _ uint64, work func() error) (bool, error) { return true, work() }
	second, err := w.PruneTo(2050)
	if err != nil || second.DeletedDomainChangeBlocks != 0 || second.HistoryChunkGC.Retired != 1 || second.HistoryChunkGC.QueuedErrors != 0 {
		t.Fatalf("retry=%+v %v", second, err)
	}
}
