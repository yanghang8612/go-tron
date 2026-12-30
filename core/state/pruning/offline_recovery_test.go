package pruning

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

func TestOfflineHistoryJournalOnly(t *testing.T) {
	source, opts := offlineHistoryFixture(t)
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	if err := rawdb.WriteHistoryPruneMode(db, "archive"); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 8, common.Hash{8}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(filepath.Dir(opts.SnapshotDir), "journal")
	j, err := archivejournal.Open(archivejournal.Config{Dir: dir, StateEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	for n := uint64(1); n <= 4; n++ {
		row, ok, err := rawdb.ReadStateTxRange(source, n)
		if err != nil || !ok {
			t.Fatal(n, err)
		}
		c, ok, err := rawdb.ReadStateDomainChange(source, n, 1)
		if err != nil || !ok {
			t.Fatal(n, err)
		}
		changes := []*rawdb.StateDomainChange{c}
		if n == 2 {
			changes = nil
		}
		frame, err := archivejournal.EncodeStateBlockFrame(row, changes)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: n, StateFrame: frame}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	for i, count := range []uint64{1, 2} {
		res, err := OfflineHistoryPassContext(context.Background(), db, opts)
		if err != nil || !res.Plan.JournalSource || res.ComparedRecords != count || !res.ProgressDurable || res.DeletedBlocks != 0 || res.Plan.ToBlock != uint64(2*i+2) {
			t.Fatalf("pass %d: %+v err=%v", i, res, err)
		}
	}
	if _, ok, err := archivejournal.ReadStateTxRangeReadOnly(dir, 1); err != nil || !ok {
		t.Fatal("journal lost", err)
	}
}

func TestOfflineHistoryRepairStageWithoutBlocks(t *testing.T) {
	db, opts := offlineHistoryFixture(t)
	opts.MaxBlocks = 6
	if _, err := OfflineHistoryPassContext(context.Background(), db, opts); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotHotPrune, 2); err != nil {
		t.Fatal(err)
	}
	res, err := OfflineHistoryPassContext(context.Background(), db, opts)
	if err != nil || !res.Plan.StageRepairNeeded || !res.ProgressDurable || res.Plan.Blocks != 0 || res.ProgressPublished {
		t.Fatal(res, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotHotPrune); err != nil || !ok || row.BlockNum != 18 {
		t.Fatal(row, err)
	}
}

func TestRetiredSegmentStatFailsClosed(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "file"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "escape")); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"../bad", "file/child", "escape/child", dir, "."} {
		m := &snapshots.Manifest{Retired: []snapshots.SegmentRef{{Path: "file"}, {Path: path}}}
		if _, err := presentRetiredSegmentRefs(dir, m); err == nil {
			t.Fatalf("accepted %q", path)
		}
	}
}

func TestRetiredVerificationCacheWriteFailure(t *testing.T) {
	db, opts := offlineHistoryFixture(t)
	if _, err := OfflineHistoryPassContext(context.Background(), db, opts); err != nil {
		t.Fatal(err)
	}
	dir := opts.SnapshotDir
	m := offlineHistoryManifest(t, dir)
	cache := newSnapshotCoverageVerificationCache(dir)
	path := filepath.Join(dir, snapshotCoverageVerificationCacheFile)
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := verifyActiveSnapshotManifest(context.Background(), dir, m, cache, nil); err != nil {
		t.Fatal(err)
	}
	if !cache.dirty || len(cache.verified) != 1 {
		t.Fatal("failed persistence lost verified entry")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	cache.flush()
	if cache.dirty || len(newSnapshotCoverageVerificationCache(dir).persistent) != 1 {
		t.Fatal("retry failed")
	}
}

func TestOfflineHistoryColdProducerTailFailure(t *testing.T) {
	db, opts := offlineHistoryFixture(t)
	plan, err := PlanOfflineHistoryContext(t.Context(), db, opts)
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("cold tail failed")
	n, err := compareOfflineHistoryRows(t.Context(), db, plan, func(_ context.Context, emit func(*rawdb.StateDomainChange) (bool, error)) error {
		if err := rawdb.IterateStateDomainChangesByBlockTxRangeBorrowed(db, plan.FromBlock, plan.ToBlock, plan.FromTxNum, plan.ToTxNum, emit); err != nil {
			return err
		}
		return failure
	})
	if n != plan.Blocks || !errors.Is(err, failure) {
		t.Fatalf("compared %d: %v", n, err)
	}
}

type trackedPruneStore struct {
	ethdb.KeyValueStore
	opened, closed int
}
type trackedPruneBatch struct {
	ethdb.Batch
	store *trackedPruneStore
}

func (s *trackedPruneStore) NewBatch() ethdb.Batch {
	s.opened++
	return &trackedPruneBatch{s.KeyValueStore.NewBatch(), s}
}
func (b *trackedPruneBatch) Close() {
	b.store.closed++
	b.Batch.Close()
}

func TestOfflineHistoryClosesBatches(t *testing.T) {
	for _, fail := range []bool{false, true} {
		db, opts := offlineHistoryFixture(t)
		tracked := &trackedPruneStore{KeyValueStore: db}
		if fail {
			opts.Sync = func() error { return errors.New("sync failure") }
		}
		_, err := OfflineHistoryPassContext(t.Context(), tracked, opts)
		if (err != nil) != fail || tracked.opened == 0 || tracked.opened != tracked.closed {
			t.Fatal(tracked.opened, tracked.closed, err)
		}
	}
}

func TestRetiredPruneUnlinksWhenCacheUnavailable(t *testing.T) {
	db, opts := offlineHistoryFixture(t)
	dir := opts.SnapshotDir
	first, err := OfflineHistoryPassContext(t.Context(), db, opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := OfflineHistoryPassContext(t.Context(), db, opts)
	if err != nil {
		t.Fatal(err)
	}
	m := snapshots.NewManifestForChain(second.Plan.FromTxNum, second.Plan.ToTxNum, second.Segments, opts.ExpectedChain)
	m.Retired = first.Segments
	m.Generation = offlineHistoryManifest(t, dir).Generation + 1
	if err := snapshots.PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, snapshotCoverageVerificationCacheFile), 0700); err != nil {
		t.Fatal(err)
	}
	res, err := PruneRetiredSnapshotFilesContext(t.Context(), dir)
	if err != nil || res.FilesDeleted != len(first.Segments) {
		t.Fatal(res, err)
	}
}
