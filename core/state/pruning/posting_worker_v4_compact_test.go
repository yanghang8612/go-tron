package pruning

import (
	"bytes"
	"context"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestPostingPruneWorkerV4EpochDropCompactsOnlyExpiredEpochs(t *testing.T) {
	boundary := postingWorkerTestBoundary(140000, 1) // expired epochs [0, 2); retained epochs [2, 6)
	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			return PostingPruneChunkOutcome{Anchor: common.Hash{1}, Result: rawdb.StateChangePostingPruneChunkResult{Complete: true}}, nil
		})
	cfg.SyncActive = func() bool { return false }
	cfg.DropV4Epochs = func(_ context.Context, _ PostingPruneBoundary) (PostingPruneChunkOutcome, error) {
		return PostingPruneChunkOutcome{
			Result: rawdb.StateChangePostingPruneChunkResult{
				V4RangeDeletes:      1,
				V4EpochsDropped:     2,
				V4DeletedStartEpoch: 0,
				V4DeletedEndEpoch:   2,
			},
		}, nil
	}
	type compactCall struct {
		start []byte
		limit []byte
	}
	var compacted []compactCall
	cfg.CompactSlice = func(_ context.Context, start, limit []byte) error {
		compacted = append(compacted, compactCall{
			start: bytes.Clone(start),
			limit: bytes.Clone(limit),
		})
		return nil
	}

	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })

	// Tick 1: DropV4Epochs deletes [0, 2) and schedules 2 narrow per-epoch slices.
	runPostingWorkerTestChunk(t, w)
	if !w.compactPending {
		t.Fatal("expected compactPending=true after v4 epoch drop")
	}
	wantSlices, err := rawdb.StateHistoryPostingV4EpochCompactSlices(0, 2)
	if err != nil {
		t.Fatalf("StateHistoryPostingV4EpochCompactSlices(0,2): %v", err)
	}
	if len(w.compactSlices) != len(wantSlices) {
		t.Fatalf("scheduled v4 compact slices = %d, want %d", len(w.compactSlices), len(wantSlices))
	}

	// Tick 2 & Tick 3: drain both narrow per-epoch slices.
	runPostingWorkerTestChunk(t, w)
	runPostingWorkerTestChunk(t, w)
	if w.compactPending {
		t.Fatal("expected compactPending=false after draining both per-epoch v4 slices")
	}
	if len(compacted) != 2 {
		t.Fatalf("compacted %d slices, want 2", len(compacted))
	}

	ep0Start, ep2Start, err := rawdb.StateHistoryPostingV4EpochRangeBounds(0, 2)
	if err != nil {
		t.Fatalf("StateHistoryPostingV4EpochRangeBounds(0,2): %v", err)
	}
	v4Start, v4End := rawdb.StateHistoryPostingV4KeyspaceBounds()
	for i, c := range compacted {
		if !rawdb.IsValidStateHistoryPostingCompactRange(c.start, c.limit) {
			t.Fatalf("slice %d invalid compact range [%x, %x)", i, c.start, c.limit)
		}
		if !bytes.Equal(c.start, wantSlices[i].Start) || !bytes.Equal(c.limit, wantSlices[i].End) {
			t.Fatalf("slice %d = [%x,%x), want [%x,%x)", i, c.start, c.limit, wantSlices[i].Start, wantSlices[i].End)
		}
		if bytes.Compare(c.start, ep0Start) < 0 || bytes.Compare(c.limit, ep2Start) > 0 {
			t.Fatalf("slice %d [%x,%x) escapes expired range [%x,%x)", i, c.start, c.limit, ep0Start, ep2Start)
		}
		if bytes.Equal(c.start, v4Start) && bytes.Equal(c.limit, v4End) {
			t.Fatalf("slice %d compacted full v4 namespace instead of expired epochs", i)
		}
	}

	// Prove no compacted slice overlaps retained epochs [2, 6).
	for ep := uint64(2); ep < 6; ep++ {
		retStart, retEnd, err := rawdb.StateHistoryPostingV4EpochRangeBounds(ep, ep+1)
		if err != nil {
			t.Fatalf("StateHistoryPostingV4EpochRangeBounds(%d,%d): %v", ep, ep+1, err)
		}
		for i, c := range compacted {
			if bytes.Compare(c.start, retEnd) < 0 && bytes.Compare(retStart, c.limit) < 0 {
				t.Fatalf("compacted slice %d [%x,%x) overlaps retained epoch %d [%x,%x)", i, c.start, c.limit, ep, retStart, retEnd)
			}
		}
	}
}

func TestPostingPruneWorkerV4EpochDropCoalescesIncrementalDrops(t *testing.T) {
	boundary := postingWorkerTestBoundary(140000, 1) // epoch end = 2
	dropStart, dropEnd := uint64(0), uint64(2)

	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			return PostingPruneChunkOutcome{Anchor: common.Hash{1}, Result: rawdb.StateChangePostingPruneChunkResult{Complete: true}}, nil
		})
	cfg.SyncActive = func() bool { return false }
	cfg.DropV4Epochs = func(_ context.Context, _ PostingPruneBoundary) (PostingPruneChunkOutcome, error) {
		return PostingPruneChunkOutcome{
			Result: rawdb.StateChangePostingPruneChunkResult{
				V4RangeDeletes:      1,
				V4EpochsDropped:     dropEnd - dropStart,
				V4DeletedStartEpoch: dropStart,
				V4DeletedEndEpoch:   dropEnd,
			},
		}, nil
	}
	var compacted []rawdb.PhysicalSpaceRange
	cfg.CompactSlice = func(_ context.Context, start, limit []byte) error {
		compacted = append(compacted, rawdb.PhysicalSpaceRange{
			Name:  "state_change_posting_v4",
			Start: bytes.Clone(start),
			End:   bytes.Clone(limit),
		})
		return nil
	}

	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })

	// Tick 1: drop [0, 2) -> queues [0,1), [1,2).
	runPostingWorkerTestChunk(t, w)
	// Tick 2: compact [0, 1); [1, 2) stays pending at compactSliceIdx=1.
	runPostingWorkerTestChunk(t, w)
	if len(compacted) != 1 || !w.compactPending || w.compactSliceIdx != 1 {
		t.Fatalf("after 1 slice: compacted=%d pending=%v idx=%d", len(compacted), w.compactPending, w.compactSliceIdx)
	}

	// Advance boundary to drop [2, 4) while [1, 2) is still pending.
	boundary = postingWorkerTestBoundary(270000, 2) // epoch end = 4
	dropStart, dropEnd = 2, 4
	runPostingWorkerTestChunk(t, w) // Tick 3: drops [2, 4) and appends [2,3), [3,4)
	runPostingWorkerTestChunk(t, w) // Tick 4: compacts [1, 2)
	runPostingWorkerTestChunk(t, w) // Tick 5: compacts [2, 3)
	runPostingWorkerTestChunk(t, w) // Tick 6: compacts [3, 4) -> finishes pass

	if w.compactPending {
		t.Fatal("expected compactPending=false after compacting epochs 0..3")
	}
	wantAll, err := rawdb.StateHistoryPostingV4EpochCompactSlices(0, 4)
	if err != nil {
		t.Fatalf("StateHistoryPostingV4EpochCompactSlices(0,4): %v", err)
	}
	if len(compacted) != len(wantAll) {
		t.Fatalf("compacted %d slices, want %d", len(compacted), len(wantAll))
	}
	for i := range wantAll {
		if !bytes.Equal(compacted[i].Start, wantAll[i].Start) || !bytes.Equal(compacted[i].End, wantAll[i].End) {
			t.Fatalf("compacted[%d] = [%x,%x), want [%x,%x)", i, compacted[i].Start, compacted[i].End, wantAll[i].Start, wantAll[i].End)
		}
	}
}

func TestPostingPruneWorkerV4EpochDropDuringActiveSweepAndFinishSweep(t *testing.T) {
	boundary := postingWorkerTestBoundary(140000, 1) // epoch end = 2
	dirDeletes := uint64(0)

	cfg := postingWorkerTestConfig(t, func() PostingPruneBoundary { return boundary },
		func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
			return PostingPruneChunkOutcome{
				Anchor: common.Hash{1},
				Result: rawdb.StateChangePostingPruneChunkResult{
					Complete:            true,
					V4RangeDeletes:      1,
					V4EpochsDropped:     2,
					V4DeletedStartEpoch: 0,
					V4DeletedEndEpoch:   2,
				},
			}, nil
		})
	cfg.DirectoryChunk = func(context.Context, PostingPruneBoundary, common.Hash, []byte, rawdb.StateChangePostingPruneLimits) (PostingPruneChunkOutcome, error) {
		return PostingPruneChunkOutcome{
			Anchor: common.Hash{1},
			Result: rawdb.StateChangePostingPruneChunkResult{
				Complete:     true,
				RowsScanned:  2,
				RowsDeleted:  dirDeletes,
				BytesDeleted: dirDeletes * 32,
			},
		}, nil
	}
	cfg.SyncActive = func() bool { return false }
	cfg.CompactSlice = func(context.Context, []byte, []byte) error { return nil }

	w := NewPostingPruneWorker(cfg)
	t.Cleanup(func() { _ = w.Stop() })

	// Sweep 1: chunk drops v4 epochs [0, 2) + directory deletes 1 row.
	dirDeletes = 1
	runPostingWorkerTestChunk(t, w) // chunk -> enters directory phase
	runPostingWorkerTestChunk(t, w) // directory -> finishSweep
	if !w.compactPending {
		t.Fatal("expected compactPending=true after sweep 1")
	}

	wantV4, err := rawdb.StateHistoryPostingV4EpochCompactSlices(0, 2)
	if err != nil {
		t.Fatalf("StateHistoryPostingV4EpochCompactSlices(0,2): %v", err)
	}
	var gotV4 []rawdb.PhysicalSpaceRange
	for _, s := range w.compactSlices {
		if s.Name == "state_change_posting_v4" {
			gotV4 = append(gotV4, s)
		}
	}
	if len(gotV4) != len(wantV4) {
		t.Fatalf("sweep 1 v4 slices = %d, want %d", len(gotV4), len(wantV4))
	}
	for i := range wantV4 {
		if !bytes.Equal(gotV4[i].Start, wantV4[i].Start) || !bytes.Equal(gotV4[i].End, wantV4[i].End) {
			t.Fatalf("sweep 1 v4 slice %d = [%x,%x), want [%x,%x)", i, gotV4[i].Start, gotV4[i].End, wantV4[i].Start, wantV4[i].End)
		}
	}

	// Compact both V4 slices (leaving directory slices still pending), then run a
	// directory-only finishSweep and ensure completed V4 slices are NOT resurrected.
	for w.compactSliceIdx < len(w.compactSlices) && w.compactSlices[w.compactSliceIdx].Name == "state_change_posting_v4" {
		runPostingWorkerTestChunk(t, w)
	}
	if !w.compactPending {
		t.Fatal("expected directory slices to remain pending")
	}
	w.target = postingWorkerTestBoundary(150000, 2)
	w.sweepDirectoryDeletedRows = 1
	w.finishSweep()
	for _, s := range w.compactSlices {
		if s.Name == "state_change_posting_v4" {
			t.Fatalf("directory-only finishSweep unexpectedly resurrected completed v4 compaction slice [%x,%x)", s.Start, s.End)
		}
	}
}
