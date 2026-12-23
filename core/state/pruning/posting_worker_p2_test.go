package pruning

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestPostingPruneWorkerDefaultMinAdvanceBlocks(t *testing.T) {
	if DefaultStateChangeIndexPruneIntervalBlocks != 65_536 {
		t.Fatalf("DefaultStateChangeIndexPruneIntervalBlocks = %d, want 65536", DefaultStateChangeIndexPruneIntervalBlocks)
	}
	w := NewPostingPruneWorker(PostingPruneWorkerConfig{
		MetricsNamespace: "test/" + t.Name() + "/",
	})
	defer w.Stop()
	if w.cfg.MinAdvanceBlocks != 65_536 {
		t.Fatalf("default worker MinAdvanceBlocks = %d, want 65536", w.cfg.MinAdvanceBlocks)
	}
}

func TestPostingPruneWorkerLiveFilterWrapAroundInvalidationAndStopCleanup(t *testing.T) {
	t.Run("wrap-around-lifecycle", func(t *testing.T) {
		hint := makeWorkerTestPostingCursor(5, 1)
		var postingFilters []*rawdb.StateChangeLivePostingFilter
		var dirFilters []*rawdb.StateChangeLivePostingFilter
		postingStep := 0
		dirStep := 0

		cfg := postingWorkerTestConfig(t,
			func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(_ context.Context, _ PostingPruneBoundary, _ common.Hash, _ []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				postingFilters = append(postingFilters, limits.LiveFilter)
				if limits.LiveFilter == nil {
					t.Error("posting chunk missing LiveFilter")
				} else if !rawdb.IsLivePostingFilterRegistered(limits.LiveFilter) {
					t.Error("posting chunk LiveFilter not registered")
				}
				postingStep++
				switch postingStep {
				case 1:
					return PostingPruneChunkOutcome{
						Anchor: common.Hash{2},
						Result: rawdb.StateChangePostingPruneChunkResult{
							NextCursor: makeWorkerTestPostingCursor(1, 1), RowsScanned: 1, RowsDeleted: 1, BytesDeleted: 50,
						},
					}, nil
				case 2:
					return PostingPruneChunkOutcome{
						Anchor: common.Hash{2},
						Result: rawdb.StateChangePostingPruneChunkResult{
							NextCursor: makeWorkerTestPostingCursor(9, 1), Complete: true, RowsScanned: 2, RowsDeleted: 1, BytesDeleted: 50,
						},
					}, nil
				default:
					return PostingPruneChunkOutcome{
						Anchor: common.Hash{2},
						Result: rawdb.StateChangePostingPruneChunkResult{
							NextCursor: bytes.Clone(hint), Complete: true, RowsScanned: 2, RowsDeleted: 1, BytesDeleted: 50,
						},
					}, nil
				}
			},
		)
		cfg.LiveFilterBytes = 4096
		cfg.LoadCursorHint = func() []byte { return bytes.Clone(hint) }
		cfg.DirectoryChunk = func(_ context.Context, _ PostingPruneBoundary, _ common.Hash, _ []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			dirFilters = append(dirFilters, limits.LiveFilter)
			if limits.LiveFilter == nil {
				t.Error("directory chunk missing LiveFilter after full wrap-around posting sweep")
			} else if !rawdb.IsLivePostingFilterRegistered(limits.LiveFilter) {
				t.Error("directory chunk LiveFilter not registered")
			}
			dirStep++
			return PostingPruneChunkOutcome{
				Anchor: common.Hash{2},
				Result: rawdb.StateChangePostingPruneChunkResult{
					NextCursor: []byte{byte(dirStep)}, Complete: dirStep >= 2, RowsScanned: 2, RowsDeleted: 1, BytesDeleted: 40,
				},
			}, nil
		}
		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })

		// Chunk 1: anchor probe -> jumps to hint. liveFilterReady must be false.
		runPostingWorkerTestChunk(t, w)
		if w.liveFilter == nil || w.liveFilterReady {
			t.Fatalf("after probe: filter=%v ready=%v", w.liveFilter != nil, w.liveFilterReady)
		}
		firstFilter := w.liveFilter
		// Chunk 2: Phase 1 EOF -> wraps, still NOT ready for directory phase.
		runPostingWorkerTestChunk(t, w)
		if !w.wrapped || w.directoryPhase || w.liveFilterReady {
			t.Fatalf("after phase 1 wrap: wrapped=%v dir=%v ready=%v", w.wrapped, w.directoryPhase, w.liveFilterReady)
		}
		// Chunk 3: Phase 2 wrapped EOF -> enters directoryPhase with liveFilterReady=true.
		runPostingWorkerTestChunk(t, w)
		if !w.directoryPhase || !w.liveFilterReady {
			t.Fatalf("after phase 2 EOF: dir=%v ready=%v", w.directoryPhase, w.liveFilterReady)
		}
		// Chunks 4 & 5: Directory sweep completes and releases + unregisters liveFilter.
		runPostingWorkerTestChunk(t, w)
		runPostingWorkerTestChunk(t, w)
		if w.liveFilter != nil || w.liveFilterReady || rawdb.IsLivePostingFilterRegistered(firstFilter) {
			t.Fatalf("liveFilter leaked after finishSweep: filter=%v ready=%v registered=%v", w.liveFilter != nil, w.liveFilterReady, rawdb.IsLivePostingFilterRegistered(firstFilter))
		}
		if len(postingFilters) != 3 || len(dirFilters) != 2 {
			t.Fatalf("unexpected chunk counts posting=%d dir=%d", len(postingFilters), len(dirFilters))
		}
		for i, f := range append(postingFilters, dirFilters...) {
			if f != firstFilter {
				t.Fatalf("chunk %d saw different liveFilter pointer", i)
			}
		}
	})

	t.Run("boundary-changed-invalidates-filter", func(t *testing.T) {
		boundary := postingWorkerTestBoundary(100, 1)
		step := 0
		var seen []*rawdb.StateChangeLivePostingFilter
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
			func(_ context.Context, _ PostingPruneBoundary, _ common.Hash, _ []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				seen = append(seen, limits.LiveFilter)
				step++
				if step == 2 {
					return PostingPruneChunkOutcome{BoundaryChanged: true}, nil
				}
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{2},
					Result: rawdb.StateChangePostingPruneChunkResult{
						NextCursor: makeWorkerTestPostingCursor(byte(step), 1), RowsScanned: 1,
					},
				}, nil
			})
		cfg.LiveFilterBytes = 4096
		cfg.DirectoryChunk = func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			t.Error("directory chunk ran despite BoundaryChanged")
			return PostingPruneChunkOutcome{}, nil
		}
		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })

		runPostingWorkerTestChunk(t, w)
		oldFilter := w.liveFilter
		if oldFilter == nil || !rawdb.IsLivePostingFilterRegistered(oldFilter) {
			t.Fatal("expected registered liveFilter on active sweep")
		}
		runPostingWorkerTestChunk(t, w) // triggers BoundaryChanged
		if w.liveFilter != nil || w.liveFilterReady || rawdb.IsLivePostingFilterRegistered(oldFilter) {
			t.Fatal("BoundaryChanged did not unregister and drop liveFilter")
		}
		boundary = postingWorkerTestBoundary(100, 2)
		runPostingWorkerTestChunk(t, w) // fresh sweep must allocate a brand-new filter
		if w.liveFilter == nil || w.liveFilter == oldFilter || !rawdb.IsLivePostingFilterRegistered(w.liveFilter) {
			t.Fatal("fresh sweep reused invalidated filter or failed to register new one")
		}
		if len(seen) != 3 || seen[0] != oldFilter || seen[2] == oldFilter {
			t.Fatalf("unexpected filter sequence: len=%d", len(seen))
		}
	})

	t.Run("incomplete-filter-never-attached-to-directory", func(t *testing.T) {
		var sawFilter *rawdb.StateChangeLivePostingFilter
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				return PostingPruneChunkOutcome{}, nil
			})
		cfg.LiveFilterBytes = 4096
		cfg.DirectoryChunk = func(_ context.Context, _ PostingPruneBoundary, _ common.Hash, _ []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			sawFilter = limits.LiveFilter
			return PostingPruneChunkOutcome{Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 1}}, nil
		}
		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })
		// Force an inconsistent state where directoryPhase is set without liveFilterReady.
		w.target = postingWorkerTestBoundary(100, 1)
		w.initLiveFilter()
		w.directoryPhase = true
		w.liveFilterReady = false
		runPostingWorkerTestChunk(t, w)
		if sawFilter != nil {
			t.Fatal("incomplete LiveFilter was attached to directory chunk")
		}
	})

	t.Run("stop-unregisters-active-filter", func(t *testing.T) {
		entered := make(chan *rawdb.StateChangeLivePostingFilter, 1)
		release := make(chan struct{})
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(ctx context.Context, _ PostingPruneBoundary, _ common.Hash, _ []byte, limits rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				select {
				case entered <- limits.LiveFilter:
				default:
				}
				<-ctx.Done()
				<-release
				return PostingPruneChunkOutcome{}, ctx.Err()
			})
		cfg.LiveFilterBytes = 4096
		cfg.DirectoryChunk = func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			return PostingPruneChunkOutcome{}, nil
		}
		w := NewPostingPruneWorker(cfg)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		var activeFilter *rawdb.StateChangeLivePostingFilter
		select {
		case activeFilter = <-entered:
		case <-time.After(5 * time.Second):
			close(release)
			_ = w.Stop()
			t.Fatal("timed out waiting for chunk")
		}
		if activeFilter == nil || !rawdb.IsLivePostingFilterRegistered(activeFilter) {
			close(release)
			_ = w.Stop()
			t.Fatal("active filter was not registered during running loop")
		}
		close(release)
		if err := w.Stop(); err != nil {
			t.Fatal(err)
		}
		if rawdb.IsLivePostingFilterRegistered(activeFilter) {
			t.Fatal("Stop leaked liveFilter in global registry")
		}
	})
}

func TestPostingPruneWorkerIdleSliceCompactionAndCancellation(t *testing.T) {
	t.Run("zero-deletes-skips-compaction", func(t *testing.T) {
		var compactCalls int
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{1},
					Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 5, RowsDeleted: 0, BytesDeleted: 0},
				}, nil
			})
		cfg.SyncActive = func() bool { return false }
		cfg.CompactSlice = func(context.Context, []byte, []byte) error {
			compactCalls++
			return nil
		}
		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })

		runPostingWorkerTestChunk(t, w) // completes sweep with 0 deleted bytes
		runPostingWorkerTestChunk(t, w) // idle tick
		if compactCalls != 0 || w.compactPending {
			t.Fatalf("zero-delete sweep scheduled compaction: calls=%d pending=%v", compactCalls, w.compactPending)
		}
	})

	t.Run("idle-only-bounded-one-nonempty-slice-per-tick", func(t *testing.T) {
		var syncing atomic.Bool
		var pressureOK atomic.Bool
		pressureOK.Store(true)
		var compactedIndices []int
		var calls int

		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{1},
					Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 10, RowsDeleted: 5, BytesDeleted: 500},
				}, nil
			})
		cfg.SyncActive = syncing.Load
		cfg.LoadProbe = func() maintenance.StoragePressure {
			p := postingWorkerTestPressure(time.Now())
			if !pressureOK.Load() {
				p.WriteStalled = true
			}
			return p
		}
		// Only slices 2 and 5 are non-empty; all others return ErrPostingCompactSliceEmpty.
		cfg.CompactSlice = func(_ context.Context, start, limit []byte) error {
			if !rawdb.IsValidStateHistoryPostingCompactRange(start, limit) {
				t.Errorf("invalid compact slice range [%x, %x)", start, limit)
			}
			idx := calls
			calls++
			if idx == 2 || idx == 5 {
				compactedIndices = append(compactedIndices, idx)
				return nil
			}
			return ErrPostingCompactSliceEmpty
		}

		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })
		// Use 8 slices from the canonical list to keep the test focused and fast.
		allSlices := rawdb.StateHistoryPostingCompactSlices()
		w.compactSlices = allSlices[:8]

		// 1. Complete sweep while syncing -> schedules compaction, does not run while syncing.
		syncing.Store(true)
		runPostingWorkerTestChunk(t, w)
		if !w.compactPending || w.gauges["compact/pending"].Snapshot().Value() != 1 {
			t.Fatalf("expected compactPending=true after productive sweep")
		}
		runPostingWorkerTestChunk(t, w)
		if calls != 0 {
			t.Fatalf("compaction ran while syncing: calls=%d", calls)
		}

		// 2. Idle but pressure unhealthy -> defers without advancing slice index.
		syncing.Store(false)
		pressureOK.Store(false)
		runPostingWorkerTestChunk(t, w)
		if calls != 0 || w.counts["deferred/pressure"] != 1 {
			t.Fatalf("compaction bypassed pressure check: calls=%d deferred=%d", calls, w.counts["deferred/pressure"])
		}

		// 3. Idle and healthy -> tick 1 skips empty slices 0,1 and compacts ONLY slice 2.
		pressureOK.Store(true)
		runPostingWorkerTestChunk(t, w)
		if len(compactedIndices) != 1 || compactedIndices[0] != 2 || w.compactSliceIdx != 3 || !w.compactPending {
			t.Fatalf("tick 1 unexpected state: compacted=%v idx=%d pending=%v", compactedIndices, w.compactSliceIdx, w.compactPending)
		}

		// 4. Tick 2 skips empty slices 3,4 and compacts ONLY slice 5.
		runPostingWorkerTestChunk(t, w)
		if len(compactedIndices) != 2 || compactedIndices[1] != 5 || w.compactSliceIdx != 6 || !w.compactPending {
			t.Fatalf("tick 2 unexpected state: compacted=%v idx=%d pending=%v", compactedIndices, w.compactSliceIdx, w.compactPending)
		}

		// 5. Tick 3 skips empty slices 6,7 and finishes compaction pass.
		runPostingWorkerTestChunk(t, w)
		if w.compactPending || w.compactSliceIdx != 0 || w.counts["compact/passes"] != 1 || w.counts["compact/slices"] != 2 || w.counts["compact/skipped_slices"] != 6 || w.gauges["compact/pending"].Snapshot().Value() != 0 {
			t.Fatalf("tick 3 completion state: pending=%v idx=%d counts=%+v", w.compactPending, w.compactSliceIdx, w.counts)
		}
	})

	t.Run("stops-promptly-on-context-cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var mu sync.Mutex
		var calls int
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{1},
					Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 1, RowsDeleted: 1, BytesDeleted: 64},
				}, nil
			})
		cfg.SyncActive = func() bool { return false }
		cfg.CompactSlice = func(sliceCtx context.Context, _, _ []byte) error {
			mu.Lock()
			calls++
			c := calls
			mu.Unlock()
			if c == 2 {
				cancel()
				return ErrPostingCompactSliceEmpty
			}
			return ErrPostingCompactSliceEmpty
		}

		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })
		runPostingWorkerTestChunk(t, w) // finish sweep -> compactPending = true
		w.compactSlices = rawdb.StateHistoryPostingCompactSlices()[:8]

		err := w.runChunk(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if calls != 2 || !w.compactPending || w.compactSliceIdx != 2 {
			t.Fatalf("compaction did not stop promptly on cancel: calls=%d pending=%v idx=%d", calls, w.compactPending, w.compactSliceIdx)
		}
	})
}

func TestPostingPruneWorkerDropsV4EpochsWhileV3SweepInProgress(t *testing.T) {
	boundary := postingWorkerTestBoundary(140000, 1) // expiredEndEpoch = 2
	now := time.Now()
	pressure := maintenance.StoragePressure{
		Available:                   true,
		SampledAt:                   now,
		L0Sublevels:                 12, // >= 8 defers heavy row-scanning chunks, but NOT O(1) v4 epoch drops!
		L0StopWritesThreshold:       64,
		MemTableCount:               2,
		MemTableStopWritesThreshold: 8,
		DeviceAvailable:             true,
		DeviceSampledAt:             now,
		DeviceAwait:                 time.Millisecond,
		DeviceQueueMilli:            1000,
	}

	var dropCalls []uint64
	var chunkCalls int
	v3Cursor := makeWorkerTestPostingCursor(0x42, 10)
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(_ context.Context, target PostingPruneBoundary, _ common.Hash, cursor []byte, _ rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			chunkCalls++
			return PostingPruneChunkOutcome{
				Anchor: target.ProofHash,
				Result: rawdb.StateChangePostingPruneChunkResult{
					NextCursor:   v3Cursor,
					RowsScanned:  1,
					BytesScanned: 64,
				},
			}, nil
		})
	cfg.LoadProbe = func() maintenance.StoragePressure { return pressure }
	cfg.DropV4Epochs = func(_ context.Context, b PostingPruneBoundary) (PostingPruneChunkOutcome, error) {
		dropCalls = append(dropCalls, b.PrunedThrough)
		return PostingPruneChunkOutcome{
			Anchor: b.ProofHash,
			Result: rawdb.StateChangePostingPruneChunkResult{
				V4RangeDeletes:  1,
				V4EpochsDropped: 1,
			},
		}, nil
	}

	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })

	// Tick 1: L0Sublevels=12 -> O(1) DropV4Epochs STILL runs for epoch 2!
	runPostingWorkerTestChunk(t, w)
	if len(dropCalls) != 1 || dropCalls[0] != 140000 || w.v4EpochsDroppedThrough != 2 || chunkCalls != 0 {
		t.Fatalf("tick 1: dropCalls=%v v4Dropped=%d chunkCalls=%d", dropCalls, w.v4EpochsDroppedThrough, chunkCalls)
	}

	// Tick 2: same epoch 2 with L0Sublevels=12 -> DropV4Epochs is skipped; heavy chunk defers on pressure.
	runPostingWorkerTestChunk(t, w)
	if len(dropCalls) != 1 || chunkCalls != 0 || w.counts["deferred/pressure"] != 1 {
		t.Fatalf("tick 2: dropCalls=%v chunkCalls=%d deferredPressure=%d", dropCalls, chunkCalls, w.counts["deferred/pressure"])
	}

	// Tick 3: L0 clears -> heavy v3 chunk starts sweep with frozen w.target=140000.
	pressure.L0Sublevels = 2
	runPostingWorkerTestChunk(t, w)
	if chunkCalls != 1 || w.target.PrunedThrough != 140000 || !bytes.Equal(w.cursor, v3Cursor) {
		t.Fatalf("tick 3: chunkCalls=%d target=%d cursor=%x", chunkCalls, w.target.PrunedThrough, w.cursor)
	}

	// Tick 4: live boundary crosses epoch 3 (200000) while v3 sweep is STILL mid-cursor at target=140000!
	// DropV4Epochs must fire immediately for epoch 3 WITHOUT resetting w.target or w.cursor.
	boundary = postingWorkerTestBoundary(200000, 2)
	pressure.L0Sublevels = 12
	runPostingWorkerTestChunk(t, w)
	if len(dropCalls) != 2 || dropCalls[1] != 200000 || w.v4EpochsDroppedThrough != 3 {
		t.Fatalf("tick 4: dropCalls=%v v4Dropped=%d", dropCalls, w.v4EpochsDroppedThrough)
	}
	if w.target.PrunedThrough != 140000 || !bytes.Equal(w.cursor, v3Cursor) {
		t.Fatalf("DropV4Epochs disturbed active v3 sweep: target=%d cursor=%x", w.target.PrunedThrough, w.cursor)
	}

	// Tick 5: hard write stall MUST still defer DropV4Epochs on epoch 4.
	boundary = postingWorkerTestBoundary(270000, 3) // expiredEndEpoch = 4
	pressure.WriteStalled = true
	runPostingWorkerTestChunk(t, w)
	if len(dropCalls) != 2 || w.v4EpochsDroppedThrough != 3 {
		t.Fatalf("hard write stall failed to defer DropV4Epochs: dropCalls=%v v4Dropped=%d", dropCalls, w.v4EpochsDroppedThrough)
	}

	// Boundary regression must reset v4EpochsDroppedThrough.
	pressure.WriteStalled = false
	boundary = postingWorkerTestBoundary(100000, 4) // regressed below w.target=140000
	runPostingWorkerTestChunk(t, w)
	if w.v4EpochsDroppedThrough != 0 || w.target.PrunedThrough != 0 {
		t.Fatalf("regression did not reset v4EpochsDroppedThrough: v4Dropped=%d target=%d", w.v4EpochsDroppedThrough, w.target.PrunedThrough)
	}

	// Regression when w.target == 0 && w.completed == 0 must STILL reset v4EpochsDroppedThrough!
	boundary = postingWorkerTestBoundary(200000, 5) // epoch 3
	w.cfg.CompactSlice = func(_ context.Context, _, _ []byte) error { return nil }
	runPostingWorkerTestChunk(t, w)
	if w.v4EpochsDroppedThrough != 3 || !w.compactPending || len(w.compactSlices) != 1 || w.compactSlices[0].Name != "state_change_posting_v4" {
		t.Fatalf("idle v4-only drop should schedule only the 1 v4 slice: v4Dropped=%d pending=%v slices=%d", w.v4EpochsDroppedThrough, w.compactPending, len(w.compactSlices))
	}
	boundary = postingWorkerTestBoundary(140000, 6) // regressed to epoch 2 while target=0 completed=0
	runPostingWorkerTestChunk(t, w)
	if w.v4EpochsDroppedThrough != 0 || w.compactPending {
		t.Fatalf("regression with target=0/completed=0 did not reset v4EpochsDroppedThrough: v4Dropped=%d pending=%v", w.v4EpochsDroppedThrough, w.compactPending)
	}

	// Stage lag (out.Deferred) on a newer epoch must back off DropV4Epochs so an
	// active w.target sweep is NEVER starved!
	boundary = postingWorkerTestBoundary(140000, 7) // epoch 2
	w.cfg.CompactSlice = nil
	runPostingWorkerTestChunk(t, w) // drops epoch 2
	pressure.L0Sublevels = 2
	runPostingWorkerTestChunk(t, w) // starts active v3 sweep at w.target=140000
	chunksBefore := chunkCalls
	deferDrop := true
	origDrop := cfg.DropV4Epochs
	w.cfg.DropV4Epochs = func(ctx context.Context, b PostingPruneBoundary) (PostingPruneChunkOutcome, error) {
		if deferDrop {
			return PostingPruneChunkOutcome{Deferred: true}, nil
		}
		return origDrop(ctx, b)
	}
	boundary = postingWorkerTestBoundary(200000, 8) // epoch 3 (not yet indexed -> Deferred)
	runPostingWorkerTestChunk(t, w)                 // tick gets Deferred -> sets backoff
	runPostingWorkerTestChunk(t, w)                 // next tick must NOT starve active v3 sweep!
	if chunkCalls != chunksBefore+1 {
		t.Fatalf("deferred DropV4Epochs starved active v3 sweep: chunkCalls=%d want=%d", chunkCalls, chunksBefore+1)
	}
}

func TestPostingPruneWorkerCompactionSkipsLegacyV3SlicesWhenNoV3Deleted(t *testing.T) {
	countByFamily := func(slices []rawdb.PhysicalSpaceRange) (v3, v4, dir int) {
		for _, s := range slices {
			switch s.Name {
			case "state_change_posting":
				v3++
			case "state_change_posting_v4":
				v4++
			default:
				dir++
			}
		}
		return v3, v4, dir
	}

	t.Run("directory-only-sweep-skips-legacy-v3-slices", func(t *testing.T) {
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{1},
					Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 0, RowsDeleted: 0, BytesDeleted: 0},
				}, nil
			})
		cfg.DirectoryChunk = func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			return PostingPruneChunkOutcome{
				Anchor: common.Hash{1},
				Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 4, RowsDeleted: 2, BytesDeleted: 128},
			}, nil
		}
		cfg.SyncActive = func() bool { return false }
		cfg.CompactSlice = func(context.Context, []byte, []byte) error { return nil }

		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })

		runPostingWorkerTestChunk(t, w) // v3 phase completes with 0 deletes -> enters directory phase
		runPostingWorkerTestChunk(t, w) // directory phase completes with 2 deletes -> finishSweep
		if !w.compactPending {
			t.Fatal("expected compactPending=true after directory deletes")
		}
		v3, v4, dir := countByFamily(w.compactSlices)
		if v3 != 0 || v4 != 0 || dir == 0 {
			t.Fatalf("directory-only sweep scheduled wrong families: v3=%d v4=%d dir=%d (want v3=0 v4=0 dir>0)", v3, v4, dir)
		}
	})

	t.Run("v4-only-sweep-schedules-only-v4-slice", func(t *testing.T) {
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{1},
					Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, V4RangeDeletes: 1, V4EpochsDropped: 1},
				}, nil
			})
		cfg.DirectoryChunk = func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			return PostingPruneChunkOutcome{
				Anchor: common.Hash{1},
				Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 2, RowsDeleted: 0, BytesDeleted: 0},
			}, nil
		}
		cfg.SyncActive = func() bool { return false }
		cfg.CompactSlice = func(context.Context, []byte, []byte) error { return nil }

		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })

		runPostingWorkerTestChunk(t, w) // v3 phase drops v4 epoch only
		runPostingWorkerTestChunk(t, w) // directory phase deletes 0 rows -> finishSweep
		if !w.compactPending {
			t.Fatal("expected compactPending=true after v4 epoch drop")
		}
		v3, v4, dir := countByFamily(w.compactSlices)
		if v3 != 0 || v4 != 1 || dir != 0 {
			t.Fatalf("v4-only sweep scheduled wrong families: v3=%d v4=%d dir=%d (want v3=0 v4=1 dir=0)", v3, v4, dir)
		}
	})

	t.Run("v4-and-directory-sweep-skips-legacy-v3-slices", func(t *testing.T) {
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{1},
					Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, V4RangeDeletes: 1, V4EpochsDropped: 1},
				}, nil
			})
		cfg.DirectoryChunk = func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			return PostingPruneChunkOutcome{
				Anchor: common.Hash{1},
				Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 3, RowsDeleted: 1, BytesDeleted: 64},
			}, nil
		}
		cfg.SyncActive = func() bool { return false }
		cfg.CompactSlice = func(context.Context, []byte, []byte) error { return nil }

		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })

		runPostingWorkerTestChunk(t, w)
		runPostingWorkerTestChunk(t, w)
		if !w.compactPending {
			t.Fatal("expected compactPending=true after v4+directory deletes")
		}
		v3, v4, dir := countByFamily(w.compactSlices)
		if v3 != 0 || v4 != 1 || dir == 0 {
			t.Fatalf("v4+directory sweep scheduled wrong families: v3=%d v4=%d dir=%d (want v3=0 v4=1 dir>0)", v3, v4, dir)
		}
	})

	t.Run("v4-point-delete-sweep-schedules-v4-slice", func(t *testing.T) {
		cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return postingWorkerTestBoundary(100, 1) },
			func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
				return PostingPruneChunkOutcome{
					Anchor: common.Hash{1},
					Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 5, RowsDeleted: 2, BytesDeleted: 128},
				}, nil
			})
		cfg.DirectoryChunk = func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			return PostingPruneChunkOutcome{
				Anchor: common.Hash{1},
				Result: rawdb.StateChangePostingPruneChunkResult{Complete: true, RowsScanned: 1, RowsDeleted: 0, BytesDeleted: 0},
			}, nil
		}
		cfg.SyncActive = func() bool { return false }
		cfg.CompactSlice = func(context.Context, []byte, []byte) error { return nil }

		w := NewPostingPruneWorker(cfg)
		t.Cleanup(func() { _ = w.Stop() })

		runPostingWorkerTestChunk(t, w)
		runPostingWorkerTestChunk(t, w)
		if !w.compactPending {
			t.Fatal("expected compactPending=true after v4 point deletes")
		}
		v3, v4, dir := countByFamily(w.compactSlices)
		if v3 != 0 || v4 != 1 || dir != 0 {
			t.Fatalf("v4-point-delete sweep scheduled wrong families: v3=%d v4=%d dir=%d (want v3=0 v4=1 dir=0)", v3, v4, dir)
		}
	})
}
