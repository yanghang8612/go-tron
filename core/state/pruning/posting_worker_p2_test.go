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

		err := w.runChunk(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if calls != 2 || !w.compactPending || w.compactSliceIdx != 2 {
			t.Fatalf("compaction did not stop promptly on cancel: calls=%d pending=%v idx=%d", calls, w.compactPending, w.compactSliceIdx)
		}
	})
}
