package snapshots

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/node"
)

var (
	_ node.Lifecycle = (*HistoryColdWorker)(nil)
	_ node.Lifecycle = (*CallTraceColdWorker)(nil)
)

func appendStateBlocksToJournal(t *testing.T, j *archivejournal.Journal, fromBlk, toBlk, startTx uint64) uint64 {
	t.Helper()
	owner := testJournalAddr(common.AddressPrefixMainnet, 0x71)
	tx := startTx
	frames := make([]archivejournal.FlushedBlockFrames, 0, toBlk-fromBlk+1)
	for blk := fromBlk; blk <= toBlk; blk++ {
		h := common.Hash{byte(blk >> 8), byte(blk), 0x33}
		beginTx := tx
		rows := []*rawdb.StateDomainChange{
			{
				BlockNum:   blk,
				BlockHash:  h,
				TxNum:      tx,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 0,
				Domain:     kvdomains.ContractStorage,
				Key:        []byte{byte(blk >> 8), byte(blk)},
				PrevExists: true,
				Prev:       []byte("state-val"),
			},
		}
		endTx := tx
		tx++
		f, err := archivejournal.EncodeStateBlockFrame(&rawdb.StateTxRange{
			BlockNum:   blk,
			BlockHash:  h,
			BeginTxNum: beginTx,
			EndTxNum:   endTx,
		}, rows)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, StateFrame: f})
	}
	if err := j.AppendBlockFrames(frames); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	return tx
}

func TestHistoryColdWorker_EndToEndPublishStageReclaimBackpressure(t *testing.T) {
	dir := t.TempDir()
	var syncActive atomic.Bool
	syncActive.Store(true)

	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "journal"),
		StateEnabled: true,
		BulkStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           4,
			MaxTxNums:           1000,
			MaxLogicalPrevBytes: 1 << 20,
			MaxRecords:          1000,
			MaxFileBytes:        1 << 20,
		},
		SyncActive: syncActive.Load,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Append 12 blocks -> 3 sealed 4-block state extents.
	appendStateBlocksToJournal(t, j, 1, 12, 1)
	if _, steps := j.StateJournalBacklog(); steps != 3 {
		t.Fatalf("expected 3 sealed state extents, got %d", steps)
	}

	bp, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:               true,
		StateJournalHighSteps: 2,
		StateJournalLowSteps:  1,
		Probes: maintenance.BackpressureProbes{
			StateJournalBacklog: j.StateJournalBacklog,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	releasedCh := make(chan struct{}, 1)
	bp.OnRelease(func() {
		select {
		case releasedCh <- struct{}{}:
		default:
		}
	})
	if snap := bp.Evaluate(); !snap.Holding || snap.Reasons&maintenance.BackpressureStateJournal == 0 {
		t.Fatalf("expected state-journal backpressure holding, got %+v", snap)
	}

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		SyncActive:         syncActive.Load,
		HasTier0Backlog:    bp.HasTier0Backlog,
		BackpressureActive: bp.HoldingFast,
	})
	defer sched.Close()

	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:            dir,
		SyncActive:     syncActive.Load,
		CoalesceWindow: 15 * time.Millisecond,
	})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	var (
		stageMu      sync.Mutex
		stageBlocks  []uint64
		manifestSeen []uint64
	)
	worker, err := NewHistoryColdWorker(HistoryColdWorkerConfig{
		Dir:          dir,
		Journal:      j,
		Scheduler:    sched,
		Publisher:    pub,
		Backpressure: bp,
		SyncActive:   syncActive.Load,
		PollInterval: 10 * time.Millisecond,
		OnStageSnapshotBuild: func(toBlock uint64, _ common.Hash, toTxNum uint64) error {
			// Must execute strictly AFTER durable manifest publication!
			m, err := LoadProductionManifest(dir)
			if err != nil {
				return err
			}
			stageMu.Lock()
			stageBlocks = append(stageBlocks, toBlock)
			manifestSeen = append(manifestSeen, m.VisibleTxEnd)
			stageMu.Unlock()
			if m.VisibleTxEnd < toTxNum {
				t.Errorf("OnStageSnapshotBuild saw stale manifest VisibleTxEnd=%d < toTxNum=%d", m.VisibleTxEnd, toTxNum)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	defer worker.Stop()

	select {
	case <-releasedCh:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for backpressure release; stats=%+v bp=%+v", worker.Stats(), bp.Snapshot())
	}

	// Wait until all 3 extents drain completely.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, steps := j.StateJournalBacklog(); steps == 0 && worker.Stats().ExtentsBuilt == 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := worker.Stop(); err != nil {
		t.Fatal(err)
	}

	st := worker.Stats()
	if st.ExtentsBuilt != 3 || st.ReclaimedExtents != 3 || st.LastPublishedBlock != 12 {
		t.Fatalf("unexpected worker stats: %+v", st)
	}
	if bp.HoldingFast() {
		t.Fatalf("expected backpressure cleared, got %+v", bp.Snapshot())
	}
	stageMu.Lock()
	if len(stageBlocks) != 3 || stageBlocks[2] != 12 {
		t.Fatalf("unexpected stage callbacks: blocks=%v manifestSeen=%v", stageBlocks, manifestSeen)
	}
	stageMu.Unlock()

	// Verify cold Manager reads all 12 blocks seamlessly.
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	for blk := uint64(1); blk <= 12; blk++ {
		if tr, found, err := mgr.StateTxRangeForBlock(blk); err != nil || !found || tr.BlockNum != blk {
			t.Fatalf("block %d missing in cold manifest: tr=%+v found=%v err=%v", blk, tr, found, err)
		}
	}
}

func TestHistoryColdWorker_LiveTipMicroSeal(t *testing.T) {
	dir := t.TempDir()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "journal"),
		StateEnabled: true,
		SyncActive:   func() bool { return false },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()
	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	now := time.Unix(1_700_000_000, 0)
	worker, err := NewHistoryColdWorker(HistoryColdWorkerConfig{
		Dir:                    dir,
		Journal:                j,
		Scheduler:              sched,
		Publisher:              pub,
		SyncActive:             func() bool { return false },
		LiveTipMicroSealBlocks: 4,
		LiveTipMicroSealAge:    60 * time.Second,
		Now:                    func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Append 2 blocks (< 4 block threshold, age 0s) -> must NOT micro-seal yet.
	tx := appendStateBlocksToJournal(t, j, 1, 2, 1)
	progressed, err := worker.StepOnce(context.Background())
	if err != nil || progressed {
		t.Fatalf("expected no micro-seal at 2 blocks / 0s: progressed=%v err=%v", progressed, err)
	}

	// Advance clock by 61s -> triggers age-based micro-seal!
	now = now.Add(61 * time.Second)
	progressed, err = worker.StepOnce(context.Background())
	if err != nil || !progressed {
		t.Fatalf("expected age-based micro-seal: progressed=%v err=%v", progressed, err)
	}
	// Next StepOnce drains the micro-sealed extent.
	progressed, err = worker.StepOnce(context.Background())
	if err != nil || !progressed {
		t.Fatalf("expected drain of age-micro-sealed extent: progressed=%v err=%v", progressed, err)
	}
	if st := worker.Stats(); st.MicroSeals != 1 || st.ExtentsBuilt != 1 || st.LastPublishedBlock != 2 {
		t.Fatalf("unexpected age micro-seal stats: %+v", st)
	}

	// Append 4 blocks (>= LiveTipMicroSealBlocks=4) -> triggers block-count micro-seal!
	appendStateBlocksToJournal(t, j, 3, 6, tx)
	progressed, err = worker.StepOnce(context.Background())
	if err != nil || !progressed {
		t.Fatalf("expected block-count micro-seal: progressed=%v err=%v", progressed, err)
	}
	progressed, err = worker.StepOnce(context.Background())
	if err != nil || !progressed {
		t.Fatalf("expected drain of block-micro-sealed extent: progressed=%v err=%v", progressed, err)
	}
	if st := worker.Stats(); st.MicroSeals != 2 || st.ExtentsBuilt != 2 || st.LastPublishedBlock != 6 {
		t.Fatalf("unexpected block micro-seal stats: %+v", st)
	}
}

func TestHistoryColdWorker_NonArchiveFastDropAndRollingExpiry(t *testing.T) {
	dir := t.TempDir()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "journal"),
		StateEnabled: true,
		BulkStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           5,
			MaxTxNums:           1000,
			MaxLogicalPrevBytes: 1 << 20,
			MaxRecords:          1000,
			MaxFileBytes:        1 << 20,
		},
		SyncActive: func() bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Append 15 blocks -> 3 sealed 5-block extents: [1..5], [6..10], [11..15].
	appendStateBlocksToJournal(t, j, 1, 15, 1)

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()
	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	var solidified atomic.Uint64
	solidified.Store(15) // Window=8 -> cutoff=7 -> [1..5] fast-drops, [6..10] & [11..15] build!

	worker, err := NewHistoryColdWorker(HistoryColdWorkerConfig{
		Dir:                    dir,
		Journal:                j,
		Scheduler:              sched,
		Publisher:              pub,
		SyncActive:             func() bool { return true },
		HistoryWindowBlocks:    8,
		CurrentSolidifiedBlock: solidified.Load,
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		progressed, err := worker.StepOnce(context.Background())
		if err != nil || !progressed {
			t.Fatalf("step %d: progressed=%v err=%v", i, progressed, err)
		}
	}
	st := worker.Stats()
	if st.ExtentsFastDropped != 1 || st.ExtentsBuilt != 2 {
		t.Fatalf("expected 1 fast-drop + 2 built, got %+v", st)
	}
	mBeforeExp, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if mBeforeExp.VisibleTxStart != 6 {
		t.Fatalf("expected VisibleTxStart=6 after fast-dropping [1..5], got %d", mBeforeExp.VisibleTxStart)
	}

	// Advance solidified to 20 (cutoff=12 -> [6..10] expires via rolling expiry!).
	solidified.Store(20)
	if err := worker.maybeRunRollingExpiry(context.Background(), true); err != nil {
		t.Fatalf("rolling expiry: %v", err)
	}
	if st := worker.Stats(); st.ExpiredSegments != 1 {
		t.Fatalf("expected 1 expired segment, got %+v", st)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	var activeHist int
	for _, ref := range m.Segments {
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			activeHist++
		}
	}
	if activeHist != 1 || len(m.Retired) != 2 {
		t.Fatalf("expected 1 active history seg and 2 retired (seg+kv), got active=%d retired=%d", activeHist, len(m.Retired))
	}
}

func TestHistoryColdWorker_CrashIdempotentResume(t *testing.T) {
	dir := t.TempDir()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "journal"),
		StateEnabled: true,
		BulkStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           4,
			MaxTxNums:           1000,
			MaxLogicalPrevBytes: 1 << 20,
			MaxRecords:          1000,
			MaxFileBytes:        1 << 20,
		},
		SyncActive: func() bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	appendStateBlocksToJournal(t, j, 1, 4, 1)

	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	// Pre-publish the extent's V7+V13 into manifest.json WITHOUT reclaiming the
	// journal extent (simulates a crash strictly after Publish and before Reclaim).
	h, ok := j.NextSealedStateExtent()
	if !ok {
		t.Fatal("expected sealed extent")
	}
	refs, err := BuildV7HistoryFromJournalExtent(context.Background(), h, dir, 2)
	meta := h.Meta()
	h.Release()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:         maintenance.LaneStateHistory,
		Kind:         MutationAddHistory,
		Priority:     PublishImmediate,
		NewSegments:  refs,
		VisibleTxEnd: meta.ToTxNum,
	}); err != nil {
		t.Fatal(err)
	}

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()

	var stageCalled atomic.Int32
	worker, err := NewHistoryColdWorker(HistoryColdWorkerConfig{
		Dir:        dir,
		Journal:    j,
		Scheduler:  sched,
		Publisher:  pub,
		SyncActive: func() bool { return true },
		OnStageSnapshotBuild: func(toBlock uint64, _ common.Hash, _ uint64) error {
			if toBlock == 4 {
				stageCalled.Add(1)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	progressed, err := worker.StepOnce(context.Background())
	if err != nil || !progressed {
		t.Fatalf("crash-resume StepOnce: progressed=%v err=%v", progressed, err)
	}
	st := worker.Stats()
	if st.ExtentsResumed != 1 || st.ExtentsBuilt != 0 || st.ReclaimedExtents != 1 {
		t.Fatalf("expected ExtentsResumed=1 ExtentsBuilt=0 ReclaimedExtents=1, got %+v", st)
	}
	if stageCalled.Load() != 1 {
		t.Fatalf("expected OnStageSnapshotBuild called once on crash resume, got %d", stageCalled.Load())
	}
	if _, steps := j.StateJournalBacklog(); steps != 0 {
		t.Fatalf("expected journal extent reclaimed after crash resume, got steps=%d", steps)
	}
}

func TestCallTraceColdWorker_EndToEndPublishStageReclaimBackpressure(t *testing.T) {
	dir := t.TempDir()
	const epochBlocks = uint64(32)
	var syncActive atomic.Bool
	syncActive.Store(true)

	j, err := archivejournal.Open(archivejournal.Config{
		Dir:                  filepath.Join(t.TempDir(), "journal"),
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: epochBlocks,
		SyncActive:           syncActive.Load,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	addr := testCTAddr(0x99)
	frames := make([]archivejournal.FlushedBlockFrames, 0, epochBlocks*2)
	txCursor := uint64(1)
	for blk := uint64(0); blk < epochBlocks*2; blk++ {
		rec := &rawdb.CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  2,
			Entries: []rawdb.CallTraceBlockEntry{
				{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
			},
		}
		f, err := archivejournal.EncodeCallTraceBlockFrame(rec, common.Hash{byte(blk), 0xaa}, txCursor)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, CallTraceFrame: f})
		txCursor += 3
	}
	if err := j.AppendBlockFrames(frames); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}

	if _, epochs := j.CallTraceJournalBacklog(); epochs != 2 {
		t.Fatalf("expected 2 sealed calltrace epochs, got %d", epochs)
	}

	bp, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:             true,
		CallTraceHighEpochs: 2,
		CallTraceLowEpochs:  1,
		Probes: maintenance.BackpressureProbes{
			CallTraceJournalBacklog: j.CallTraceJournalBacklog,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	releasedCh := make(chan struct{}, 1)
	bp.OnRelease(func() {
		select {
		case releasedCh <- struct{}{}:
		default:
		}
	})
	if !bp.Evaluate().Holding {
		t.Fatal("expected calltrace backpressure holding")
	}

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		SyncActive:         syncActive.Load,
		HasTier0Backlog:    bp.HasTier0Backlog,
		BackpressureActive: bp.HoldingFast,
	})
	defer sched.Close()

	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:            dir,
		SyncActive:     syncActive.Load,
		CoalesceWindow: 15 * time.Millisecond,
	})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	var stageCount atomic.Int32
	worker, err := NewCallTraceColdWorker(CallTraceColdWorkerConfig{
		Dir:          dir,
		Journal:      j,
		Scheduler:    sched,
		Publisher:    pub,
		Backpressure: bp,
		SyncActive:   syncActive.Load,
		PollInterval: 10 * time.Millisecond,
		OnStageCallTraceBuild: func(toBlock uint64, _ common.Hash) error {
			m, err := LoadProductionManifest(dir)
			if err != nil {
				return err
			}
			segs := m.CallTraceIndexSegments()
			if len(segs) == 0 || segs[len(segs)-1].ToTxNum < toBlock {
				t.Errorf("OnStageCallTraceBuild ran before durable publish for block %d", toBlock)
			}
			stageCount.Add(1)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	defer worker.Stop()

	select {
	case <-releasedCh:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for calltrace backpressure release; stats=%+v", worker.Stats())
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, epochs := j.CallTraceJournalBacklog(); epochs == 0 && worker.Stats().EpochsBuilt == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := worker.Stop(); err != nil {
		t.Fatal(err)
	}

	st := worker.Stats()
	if st.EpochsBuilt != 2 || st.ReclaimedExtents != 2 || st.LastPublishedBlock != epochBlocks*2-1 {
		t.Fatalf("unexpected calltrace worker stats: %+v", st)
	}
	if stageCount.Load() != 2 {
		t.Fatalf("expected 2 stage updates, got %d", stageCount.Load())
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	hits := 0
	if err := mgr.IterateColdCallTraces(context.Background(), addr, 0, epochBlocks*2-1, 0, false, 0, false, func(_ rawdb.CallTraceHit) (bool, error) {
		hits++
		return true, nil
	}); err != nil {
		t.Fatalf("IterateColdCallTraces: %v", err)
	}
	if hits != int(epochBlocks*2) {
		t.Fatalf("cold calltrace hits = %d, want %d", hits, epochBlocks*2)
	}
}

func TestHistoryColdWorker_PublishFastDropPublishNoGap(t *testing.T) {
	dir := t.TempDir()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "journal"),
		StateEnabled: true,
		BulkStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           5,
			MaxTxNums:           1000,
			MaxLogicalPrevBytes: 1 << 20,
			MaxRecords:          1000,
			MaxFileBytes:        1 << 20,
		},
		SyncActive: func() bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()
	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	var solidified atomic.Uint64
	solidified.Store(5) // Window=8 -> cutoff=0 -> extent 1 builds & publishes!

	worker, err := NewHistoryColdWorker(HistoryColdWorkerConfig{
		Dir:                    dir,
		Journal:                j,
		Scheduler:              sched,
		Publisher:              pub,
		SyncActive:             func() bool { return true },
		HistoryWindowBlocks:    8,
		CurrentSolidifiedBlock: solidified.Load,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Step 1: Extent 1 (blocks 1..5, tx 1..5) builds & publishes.
	tx := appendStateBlocksToJournal(t, j, 1, 5, 1)
	if progressed, err := worker.StepOnce(context.Background()); err != nil || !progressed {
		t.Fatalf("step 1 (publish extent 1): progressed=%v err=%v", progressed, err)
	}
	m1, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if m1.VisibleTxStart != 1 || m1.VisibleTxEnd != 5 {
		t.Fatalf("after extent 1: visible=[%d,%d], want [1,5]", m1.VisibleTxStart, m1.VisibleTxEnd)
	}

	// Step 2: Append extent 2 (blocks 6..10, tx 6..10) and extent 3 (blocks 11..15, tx 11..15)
	// while solidified jumps to 19 (window=8 -> cutoff=11):
	// extent 2 (ToBlock=10 < 11) MUST fast-drop AND retire extent 1 + advance VisibleTxStart=11!
	tx = appendStateBlocksToJournal(t, j, 6, 10, tx)
	appendStateBlocksToJournal(t, j, 11, 15, tx)
	solidified.Store(19)

	if progressed, err := worker.StepOnce(context.Background()); err != nil || !progressed {
		t.Fatalf("step 2 (fast-drop extent 2): progressed=%v err=%v", progressed, err)
	}
	m2, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := m2.Validate(); err != nil {
		t.Fatalf("manifest after fast-drop invalid: %v", err)
	}
	if m2.VisibleTxStart != 11 || m2.VisibleTxEnd != 11 {
		t.Fatalf("after fast-drop extent 2: visible=[%d,%d], want [11,11]", m2.VisibleTxStart, m2.VisibleTxEnd)
	}
	if len(m2.Segments) != 0 || len(m2.Retired) != 2 {
		t.Fatalf("expected extent 1 (seg+kv) retired on fast-drop of extent 2: active=%d retired=%d", len(m2.Segments), len(m2.Retired))
	}

	// Step 3: Extent 3 (blocks 11..15, tx 11..15) builds & publishes cleanly with zero gap!
	if progressed, err := worker.StepOnce(context.Background()); err != nil || !progressed {
		t.Fatalf("step 3 (publish extent 3): progressed=%v err=%v", progressed, err)
	}
	m3, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := m3.Validate(); err != nil {
		t.Fatalf("manifest after extent 3 invalid: %v", err)
	}
	if err := m3.ValidateProduction(); err != nil {
		t.Fatalf("manifest ValidateProduction after extent 3 invalid: %v", err)
	}
	var activeHist []SegmentRef
	for _, ref := range m3.Segments {
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			activeHist = append(activeHist, ref)
		}
	}
	if len(activeHist) != 1 || activeHist[0].FromTxNum != 11 || activeHist[0].ToTxNum != 15 {
		t.Fatalf("expected single contiguous active history [11,15], got %+v", activeHist)
	}
	if m3.VisibleTxStart != 11 || m3.VisibleTxEnd != 15 {
		t.Fatalf("expected visible=[11,15] with zero coverage hole, got [%d,%d]", m3.VisibleTxStart, m3.VisibleTxEnd)
	}
}

func TestCallTraceColdWorker_ReclaimsOrphanCTIOnPublishFailure(t *testing.T) {
	dir := t.TempDir()
	const epochBlocks = uint64(16)

	// Seed manifest with chain identity A, then configure ManifestPublisher with
	// mismatched chain identity B so Publish fails cleanly pre-rename!
	chainA := &ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: "0000000000000000000000000000000000000000000000000000000000000001"}
	chainB := &ChainIdentity{ChainID: 2, NetworkID: 2, GenesisHash: "0000000000000000000000000000000000000000000000000000000000000002"}
	m0 := NewManifest(0, 0, nil)
	m0.Chain = chainA
	if err := PublishManifest(dir, m0); err != nil {
		t.Fatal(err)
	}

	j, err := archivejournal.Open(archivejournal.Config{
		Dir:                  filepath.Join(t.TempDir(), "journal"),
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: epochBlocks,
		SyncActive:           func() bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	frames := make([]archivejournal.FlushedBlockFrames, 0, epochBlocks)
	for blk := uint64(0); blk < epochBlocks; blk++ {
		rec := &rawdb.CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  1,
			Entries:  []rawdb.CallTraceBlockEntry{{Addr: testCTAddr(0xaa), TxIndex: 0, Role: rawdb.CallTraceRoleFrom}},
		}
		f, err := archivejournal.EncodeCallTraceBlockFrame(rec, common.Hash{byte(blk + 1)}, blk+1)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, CallTraceFrame: f})
	}
	if err := j.AppendBlockFrames(frames); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:            dir,
		Chain:          chainB, // mismatch -> pre-rename rejection!
		CoalesceWindow: -1,
	})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	worker, err := NewCallTraceColdWorker(CallTraceColdWorkerConfig{
		Dir:       dir,
		Journal:   j,
		Scheduler: sched,
		Publisher: pub,
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := worker.StepOnce(context.Background()); err == nil {
		t.Fatal("expected publish error due to chain identity mismatch")
	}
	entries, err := os.ReadDir(filepath.Join(dir, "traces"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	for _, e := range entries {
		t.Fatalf("expected orphan .cti reclaimed on publish failure, found %q", e.Name())
	}
	// Journal extent must remain unreclaimed after failed publish!
	if _, epochs := j.CallTraceJournalBacklog(); epochs != 1 {
		t.Fatalf("expected calltrace epoch kept in journal on publish failure, got epochs=%d", epochs)
	}
}
