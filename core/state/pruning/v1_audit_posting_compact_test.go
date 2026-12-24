package pruning

import (
	"bytes"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestV1AuditF13_PointDeleteSchedulesBoundedEpochCompaction(t *testing.T) {
	// Point-deleted V4 rows in epoch 2 (with zero whole-epoch range deletes)
	// MUST produce a bounded epoch-2 compaction slice, NOT full V4 keyspace.
	res := rawdb.StateChangePostingPruneChunkResult{
		RowsDeleted:       7,
		V4PointStartEpoch: 2,
		V4PointEndEpoch:   3,
	}
	slices, full := v4CompactSlicesForResult(res, 1)
	if full {
		t.Fatal("point-deleted V4 rows fell back to full V4 compaction")
	}
	if len(slices) != 1 {
		t.Fatalf("got %d slices, want 1", len(slices))
	}
	fullStart, fullEnd := rawdb.StateHistoryPostingV4KeyspaceBounds()
	if bytes.Equal(slices[0].Start, fullStart) && bytes.Equal(slices[0].End, fullEnd) {
		t.Fatal("point-deleted slice equals entire V4 keyspace")
	}
	wantEpoch, err := rawdb.StateHistoryPostingV4EpochCompactSlices(2, 3)
	if err != nil || len(wantEpoch) != 1 {
		t.Fatalf("StateHistoryPostingV4EpochCompactSlices(2,3): %v", err)
	}
	if !bytes.Equal(slices[0].Start, wantEpoch[0].Start) || !bytes.Equal(slices[0].End, wantEpoch[0].End) {
		t.Fatalf("got slice [%x,%x), want epoch 2 [%x,%x)", slices[0].Start, slices[0].End, wantEpoch[0].Start, wantEpoch[0].End)
	}

	// Mixed range delete [0,1) + point delete [3,4) must include both bounded epochs.
	mixed := rawdb.StateChangePostingPruneChunkResult{
		RowsDeleted:         3,
		V4RangeDeletes:      1,
		V4DeletedStartEpoch: 0,
		V4DeletedEndEpoch:   1,
		V4PointStartEpoch:   3,
		V4PointEndEpoch:     4,
	}
	mixedSlices, mixedFull := v4CompactSlicesForResult(mixed, 1)
	if mixedFull || len(mixedSlices) != 2 {
		t.Fatalf("mixed range+point delete = (len=%d, full=%v), want (2, false)", len(mixedSlices), mixedFull)
	}
}
