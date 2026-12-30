package snapshots

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestExternalHistoryCacheResetOnRewindAndRetirement(t *testing.T) {
	dir := t.TempDir()
	refs, _ := buildManyBinaryTxRangeSegments(t, dir, 0, 2, 1)
	publish := func() {
		if err := PublishManifest(dir, NewManifest(1, 4, refs)); err != nil {
			t.Fatal(err)
		}
	}
	publish()
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	c := NewHistoryColdRangeCache()
	read := func() uint64 {
		view, release, err := mgr.PinHistoryReadView()
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		view.SetColdRangeCache(c)
		if _, err := view.FirstStateDomainChangesContext(t.Context(), 1, 4, []StateHistoryQuery{{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: common.Address{0x41, 1}}}); err != nil {
			t.Fatal(err)
		}
		return c.gen
	}
	gen := read()
	if err := mgr.RewindManifestAbove(1, 2, true); err != nil {
		t.Fatal(err)
	}
	publish()
	if read() == gen {
		t.Fatal("same-height replacement reused pre-rewind cache")
	}
	gen = read()
	if err := mgr.RetireAllStateHistorySegments(); err != nil {
		t.Fatal(err)
	}
	if read() == gen {
		t.Fatal("empty coverage retained retired cache")
	}
}

func TestHistoryPruneFloorRequiresBlockWatermark(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotHotPrune, 2500); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotPrune, 500); err != nil {
		t.Fatal(err)
	}
	for block, want := range map[uint64]uint64{100: 100, 500: 2500, 501: 2500} {
		if got, err := StateDomainHistoryTxNumAtBlockEnd(db, block); err != nil || got != want {
			t.Fatalf("block %d: %d %v", block, got, err)
		}
	}
}

func assertHistoryRetirementBlocked(t *testing.T) {
	t.Helper()
	if release, ok := tryHistoryRetirement(); ok {
		release()
		t.Fatal("retirement admitted during unpinned read")
	}
}

func TestHistoryReadLeaseRowFilterAndPackedRestore(t *testing.T) {
	dir := t.TempDir()
	refs, _ := buildManyBinaryTxRangeSegments(t, dir, 0, 1, 3)
	if err := PublishManifest(dir, NewManifest(1, 6, refs)); err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	if err := mgr.IterateStateTxRangesByBlockAndTxRangeContext(t.Context(), 1, 3, 3, 4, func(row *rawdb.StateTxRange) (bool, error) {
		assertHistoryRetirementBlocked(t)
		if row.BlockNum != 2 {
			t.Fatalf("unfiltered row: %+v", row)
		}
		n++
		return true, nil
	}); err != nil || n != 1 {
		t.Fatalf("rows %d %v", n, err)
	}
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	if _, err := mgr.RestoreStateDomainHistory(db, 1, 5); err == nil {
		t.Fatal("truncated end block accepted")
	}
	if _, err := mgr.RestoreStateDomainHistory(db, 2, 6); err == nil {
		t.Fatal("truncated start block accepted")
	}
	if _, err := mgr.RestoreStateDomainHistory(db, 1, 6); err != nil {
		t.Fatal(err)
	}
	n = 0
	if err := rawdb.IterateStateDomainChangesByBlockTxRangeBorrowed(db, 1, 3, 1, 6, func(row *rawdb.StateDomainChange) (bool, error) {
		n++
		if row.BlockNum != uint64(n) || row.TxNum != row.BlockNum*2-1 {
			t.Fatalf("wrong packed row: %+v", row)
		}
		return true, nil
	}); err != nil || n != 3 {
		t.Fatalf("borrowed rows %d: %v", n, err)
	}
}

func TestHistoryCoverageRejectsGapsAndInvisibleRanges(t *testing.T) {
	dir := t.TempDir()
	part := func(lo, hi uint64, blocks ...uint64) []SegmentRef {
		var rows []*rawdb.StateTxRange
		var changes []*rawdb.StateDomainChange
		for i, b := range blocks {
			tx := lo + uint64(i)
			change := binaryStateDomainChange(b, tx, 1, "k")
			changes = append(changes, change)
			rows = append(rows, &rawdb.StateTxRange{BlockNum: b, BlockHash: change.BlockHash, BeginTxNum: tx, EndTxNum: tx})
		}
		seg, _, acc, err := writeHistorySegmentFiles(dir, SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: lo, ToTxNum: hi, Path: stateDomainChangeHistorySegmentPath(lo, hi)}, changes, rows)
		if err != nil {
			t.Fatal(err)
		}
		return []SegmentRef{seg, acc}
	}
	sparse := newPinnedManager(dir, NewManifest(1, 2, part(1, 2, 1, 3)), nil)
	if _, _, _, ok, err := sparse.StateHistoryColdBlockCoverage(t.Context()); err != nil || ok {
		t.Fatalf("sparse: %v %v", ok, err)
	}
	refs := append(part(1, 1, 1), part(3, 3, 2)...)
	for _, lo := range []uint64{1, 3} {
		mgr := newPinnedManager(dir, NewManifest(lo, 3, refs), nil)
		first, last, tx, ok, err := mgr.StateHistoryColdBlockCoverage(t.Context())
		if err != nil || !ok || first != last || tx != lo {
			t.Fatalf("window %d coverage: %d %d %d %v %v", lo, first, last, tx, ok, err)
		}
	}
	prev := &rawdb.StateTxRange{BlockNum: 1, BeginTxNum: 1, EndTxNum: 2}
	if err := validateStateDomainChangeBinaryTxRange(SegmentRef{FromTxNum: 1, ToTxNum: 3}, &rawdb.StateTxRange{BlockNum: 2, BeginTxNum: 2, EndTxNum: 3}, 1, []*rawdb.StateTxRange{prev}); err == nil {
		t.Fatal("accepted overlapping tx ranges")
	}
}

func TestColdWorkerStopWhilePaused(t *testing.T) {
	for _, w := range []interface {
		Pause() func()
		Start() error
		Stop() error
	}{
		&HistoryColdWorker{cfg: HistoryColdWorkerConfig{PollInterval: time.Hour}},
		&CallTraceColdWorker{cfg: CallTraceColdWorkerConfig{PollInterval: time.Hour}},
		&ColdMaintenanceWorker{cfg: ColdMaintenanceWorkerConfig{PollInterval: time.Hour}},
	} {
		resume := w.Pause()
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- w.Stop() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			resume()
			t.Fatalf("paused %T stuck in Stop", w)
		}
		resume()
	}
	var gate coldStepGate
	ctx, finish, err := gate.begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	paused := make(chan func(), 1)
	go func() { paused <- gate.pause() }()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("step not cancelled")
	}
	finish()
	(<-paused)()
}

func TestRetiredCoverageRejectsInteriorGap(t *testing.T) {
	retired := []SegmentRef{{FromTxNum: 1, ToTxNum: 9}}
	active := []SegmentRef{{FromTxNum: 2, ToTxNum: 4}, {FromTxNum: 6, ToTxNum: 8}}
	if _, err := retiredCallTraceTargets(retired, active); err == nil {
		t.Fatal("interior gap accepted")
	}
	active[1].FromTxNum = 5
	if got, err := retiredCallTraceTargets(retired, active); err != nil || len(got) != 2 {
		t.Fatalf("contiguous interior: %+v %v", got, err)
	}
}

func TestColdCacheAndSlabCapacity(t *testing.T) {
	arena := newV7SlabArena(8192)
	arena.slabSize = 4096
	arena.alloc(3000)
	arena.alloc(3000)
	if arena.totalBytes != 8192 || arena.canFit(1100) || !arena.canFit(1096) {
		t.Fatal("incorrect slab capacity")
	}
	shared := newCompressedBlockSharedCache(8 << 20)
	var budget int
	for i := range shared.shards {
		budget += shared.shards[i].maxBytes
	}
	if budget != 8<<20 {
		t.Fatalf("cache budget %d", budget)
	}
	dir := t.TempDir()
	refs, _ := buildManyBinaryTxRangeSegments(t, dir, 0, 1, 2)
	c := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer c.Close()
	reader, _, _, err := c.acquireHistorySegmentReader(t.Context(), dir, refs[0])
	if err != nil {
		t.Fatal(err)
	}
	c.EvictPath(refs[0].Path)
	if got := c.Stats().SegmentOpenFDs; got != 1 {
		t.Fatalf("borrowed FDs %d", got)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if got := c.Stats().SegmentOpenFDs; got != 0 {
		t.Fatalf("released FDs %d", got)
	}
}

func TestSnapshotExternalTierCleanupAndDirectorySync(t *testing.T) {
	dir, tier := t.TempDir(), t.TempDir()
	if err := os.Symlink(tier, filepath.Join(dir, "history")); err != nil {
		t.Skip(err)
	}
	path := filepath.Join(tier, ".old.tmp")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := CleanupStaleTempFiles(dir, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("external temp retained")
	}
	if err := syncSnapshotDir(tier); err != nil {
		t.Fatal(err)
	}
	if err := syncSnapshotDir(filepath.Join(tier, "missing")); err == nil {
		t.Fatal("missing directory sync succeeded")
	}
}

func TestManifestQueueReleaseAndEmptyLatestPrefix(t *testing.T) {
	p := &ManifestPublisher{closing: true, queue: []*manifestPublishReq{{}}}
	var timer *time.Timer
	batch, _, _ := p.dequeueBatch(&timer)
	if len(batch) != 1 || batch[0] == nil || p.queue[:1][0] != nil {
		t.Fatal("queue retained request")
	}
	dir := t.TempDir()
	seg, _, bt, err := writeLatestBinarySegmentWithCompanions(dir, SegmentRef{Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest, FromTxNum: 1, ToTxNum: 1, Path: "latest/empty.seg"}, func(func(LatestEntry) error) error { return nil }, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := iterateLatestBinaryPrefixByBTreeFile(dir, filepath.Join(dir, seg.Path), seg, bt, []byte{1}, func([]byte, []byte) (bool, error) { t.Fatal("empty result"); return false, nil }); err != nil {
		t.Fatal(err)
	}
}

func TestRetainedPrefixDropsSplitBlock(t *testing.T) {
	dir := t.TempDir()
	shared := &rawdb.StateTxRange{BlockNum: 2, BlockHash: common.Hash{2}, BeginTxNum: 2, EndTxNum: 3}
	first := writeFastV6TestSegment(t, dir, 1, 1, binaryStateDomainChange(1, 1, 1, "first"))
	write := func(lo, hi uint64, rows []*rawdb.StateTxRange, changes ...*rawdb.StateDomainChange) []SegmentRef {
		for i, c := range changes {
			c.BlockHash = rows[i].BlockHash
		}
		h, _, a, err := writeHistorySegmentFiles(dir, SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: lo, ToTxNum: hi, Path: stateDomainChangeHistorySegmentPath(lo, hi)}, changes, rows)
		if err != nil {
			t.Fatal(err)
		}
		return []SegmentRef{h, a}
	}
	refs := append(first, write(2, 2, []*rawdb.StateTxRange{shared}, binaryStateDomainChange(2, 2, 1, "left"))...)
	refs = append(refs, write(3, 4, []*rawdb.StateTxRange{shared, {BlockNum: 3, BlockHash: common.Hash{3}, BeginTxNum: 4, EndTxNum: 4}}, binaryStateDomainChange(2, 3, 2, "right"), binaryStateDomainChange(3, 4, 1, "last"))...)
	mgr := newPinnedManager(dir, NewManifest(1, 4, refs), nil)
	if b, tx, spans, ok, err := mgr.StateHistoryColdRetainedPrefix(t.Context(), 2); err != nil || !ok || b != 1 || tx != 1 || len(spans) != 1 {
		t.Fatalf("retained split: %d %d %+v %v %v", b, tx, spans, ok, err)
	}
}

func TestRetiredStateMixedExpiryVerifiesFirstSurvivor(t *testing.T) {
	dir := t.TempDir()
	refs, _ := buildManyBinaryTxRangeSegments(t, dir, 0, 3, 1)
	m := NewManifest(3, 6, refs[2:])
	m.Retired = append(refs[:2:2], writeFastV6TestSegment(t, dir, 5, 5, binaryStateDomainChange(5, 5, 1, "old"))...)
	sortSegments(m.Retired)
	verify := NewScopedCachedActiveManifestVerifier()
	if err := verify(t.Context(), dir, m); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, refs[3].Path)); err != nil {
		t.Fatal(err)
	}
	if err := verify(t.Context(), dir, m); err == nil {
		t.Fatal("mixed expiry skipped first surviving accessor")
	}
}
