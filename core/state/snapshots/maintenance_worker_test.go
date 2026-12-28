package snapshots

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/node"
)

var _ node.Lifecycle = (*ColdMaintenanceWorker)(nil)

func TestColdMaintenanceWorker_SyncLeafThresholdAndDeferredRouting(t *testing.T) {
	dir := t.TempDir()
	var syncActive atomic.Bool
	syncActive.Store(true)

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		SyncActive: syncActive.Load,
	})
	defer sched.Close()

	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:            dir,
		SyncActive:     syncActive.Load,
		CoalesceWindow: -1,
	})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	// Publish 8 step=1 leaves (< 16 threshold).
	txCursor := uint64(1)
	for i := 0; i < 8; i++ {
		fromBlk := uint64(i*2 + 1)
		refs, nextTx := buildTestV7SegmentRange(t, dir, fromBlk, fromBlk+1, txCursor)
		txCursor = nextTx
		if _, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			Priority:     PublishImmediate,
			NewSegments:  refs,
			VisibleTxEnd: refs[0].ToTxNum,
		}); err != nil {
			t.Fatal(err)
		}
	}

	worker, err := NewColdMaintenanceWorker(ColdMaintenanceWorkerConfig{
		Dir:        dir,
		Scheduler:  sched,
		Publisher:  pub,
		SyncActive: syncActive.Load,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Below 16 step=1 leaves during SyncActive: must NOT compact and must NOT build routing.
	res, err := worker.StepOnce(context.Background())
	if err != nil {
		t.Fatalf("StepOnce(<16 leaves): %v", err)
	}
	if res.HistoryMerged || res.HistoryRoutingBuilt || res.CallTraceRoutingBuilt {
		t.Fatalf("expected no merge/routing below 16 leaves during sync, got %+v", res)
	}

	// Publish 8 more step=1 leaves -> total 16 leaves!
	for i := 8; i < 16; i++ {
		fromBlk := uint64(i*2 + 1)
		refs, nextTx := buildTestV7SegmentRange(t, dir, fromBlk, fromBlk+1, txCursor)
		txCursor = nextTx
		if _, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			Priority:     PublishImmediate,
			NewSegments:  refs,
			VisibleTxEnd: refs[0].ToTxNum,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Now StepOnce must merge leaves during sync, still deferring routing completely!
	res, err = worker.StepOnce(context.Background())
	if err != nil {
		t.Fatalf("StepOnce(16 leaves): %v", err)
	}
	if !res.HistoryMerged || res.HistoryRoutingBuilt {
		t.Fatalf("expected HistoryMerged=true & HistoryRoutingBuilt=false during sync, got %+v", res)
	}

	mAfterMerge, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(mAfterMerge.Retired) == 0 {
		t.Fatal("expected replaced step=1 leaves moved to manifest.Retired")
	}
	for _, ref := range mAfterMerge.Segments {
		if isHistoryRoutingSegmentKind(ref.Kind) || ref.Kind == SegmentCallTraceRouting {
			t.Fatalf("unexpected routing shard %q built while SyncActive=true", ref.Kind)
		}
	}

	// Next StepOnce runs retired-file unlink + metadata trim via LaneMaintenanceAux.
	resPrune, err := worker.StepOnce(context.Background())
	if err != nil {
		t.Fatalf("StepOnce(retired prune): %v", err)
	}
	if resPrune.RetiredFilesDeleted == 0 {
		t.Fatalf("expected retired files deleted, got %+v", resPrune)
	}
	if resPrune.RetiredMetadataTrimmed == 0 {
		t.Fatalf("expected retired metadata trimmed, got %+v", resPrune)
	}
}

func TestColdMaintenanceWorker_IdleCallTraceMergeRoutingAndHistoryRouting(t *testing.T) {
	dir := t.TempDir()
	var syncActive atomic.Bool
	syncActive.Store(true)

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		SyncActive: syncActive.Load,
	})
	defer sched.Close()

	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:            dir,
		SyncActive:     syncActive.Load,
		CoalesceWindow: -1,
	})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	// Seed 2 V7+V13 history segments + 2 contiguous .cti CallTrace epochs.
	refs1, nextTx := buildTestV7SegmentRange(t, dir, 1, 5, 1)
	refs2, _ := buildTestV7SegmentRange(t, dir, 6, 10, nextTx)
	for _, refs := range [][]SegmentRef{refs1, refs2} {
		if _, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			Priority:     PublishImmediate,
			NewSegments:  refs,
			VisibleTxEnd: refs[0].ToTxNum,
		}); err != nil {
			t.Fatal(err)
		}
	}

	addr := testCTAddr(0x55)
	makeCTI := func(fromBlk, toBlk, startTx uint64) SegmentRef {
		n := toBlk - fromBlk + 1
		recs := make([]*rawdb.CallTraceBlockRecord, n)
		begins := make([]uint64, n)
		tx := startTx
		for i := uint64(0); i < n; i++ {
			begins[i] = tx
			recs[i] = &rawdb.CallTraceBlockRecord{
				BlockNum: fromBlk + i,
				TxCount:  1,
				Entries:  []rawdb.CallTraceBlockEntry{{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom}},
			}
			tx += 2
		}
		ref, err := BuildCallTraceSegmentFromRecords(dir, fromBlk, toBlk, common.Hash{byte(toBlk)}, recs, begins)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	cti1 := makeCTI(1, 10, 1)
	cti2 := makeCTI(11, 20, 21)
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{cti1, cti2},
		Apply: func(next *Manifest) error {
			return applyCallTraceManifestUpdate(next, []SegmentRef{cti1, cti2}, nil)
		},
	}); err != nil {
		t.Fatal(err)
	}

	worker, err := NewColdMaintenanceWorker(ColdMaintenanceWorkerConfig{
		Dir:          dir,
		Scheduler:    sched,
		Publisher:    pub,
		SyncActive:   syncActive.Load,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	// While SyncActive=true: .cti merge CAN run, but .ctr & history routing MUST NOT build.
	res, err := worker.StepOnce(context.Background())
	if err != nil {
		t.Fatalf("StepOnce(sync cti merge): %v", err)
	}
	if !res.CallTraceMerged {
		t.Fatalf("expected .cti power-of-2 merge during sync, got %+v", res)
	}
	// Drain retired .cti files.
	if _, err := worker.StepOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Another sync step must do zero routing builds.
	resIdleSync, err := worker.StepOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resIdleSync.CallTraceRoutingBuilt || resIdleSync.HistoryRoutingBuilt {
		t.Fatalf("routing built unexpectedly while SyncActive=true: %+v", resIdleSync)
	}

	// Flip to idle (!SyncActive): run lifecycle loop to drain idle history merge + .ctr + CompactRouting V2/V3!
	syncActive.Store(false)
	sched.UpdateSyncActive(false)

	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	defer worker.Stop()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		st := worker.Stats()
		m, err := LoadProductionManifest(dir)
		if err == nil && st.HistoryMerges >= 1 && st.CallTraceRoutingBuilds >= 1 &&
			st.HistoryRoutingBuilds >= 1 && ManifestCallTraceRoutingUpToDate(dir, m) && len(m.Retired) == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := worker.Stop(); err != nil {
		t.Fatal(err)
	}

	st := worker.Stats()
	if st.HistoryMerges < 1 || st.CallTraceMerges < 1 || st.CallTraceRoutingBuilds < 1 || st.HistoryRoutingBuilds < 1 {
		t.Fatalf("expected all idle maintenance milestones completed, got %+v", st)
	}
	mFinal, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ManifestCallTraceRoutingUpToDate(dir, mFinal) {
		t.Fatal("expected .ctr routing shard up to date after idle maintenance")
	}
	if len(mFinal.CallTraceIndexSegments()) != 1 || mFinal.CallTraceIndexSegments()[0].AggregationSteps != 2 {
		t.Fatalf("expected 1 merged step=2 .cti segment, got %+v", mFinal.CallTraceIndexSegments())
	}
	// Verify retired .cti files were physically removed.
	if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(cti1.Path))); !os.IsNotExist(err) {
		t.Fatalf("expected retired cti1 unlinked, err=%v", err)
	}
}

func TestColdMaintenanceWorker_YieldsUnderBackpressureAndTier0Backlog(t *testing.T) {
	dir := t.TempDir()
	var (
		hasBacklog   atomic.Bool
		backpressure atomic.Bool
	)
	hasBacklog.Store(true)
	backpressure.Store(true)

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		HasTier0Backlog:    hasBacklog.Load,
		BackpressureActive: backpressure.Load,
	})
	defer sched.Close()

	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	// Seed 2 mergeable V7+V13 segments.
	refs1, nextTx := buildTestV7SegmentRange(t, dir, 1, 5, 1)
	refs2, _ := buildTestV7SegmentRange(t, dir, 6, 10, nextTx)
	for _, refs := range [][]SegmentRef{refs1, refs2} {
		if _, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			Priority:     PublishImmediate,
			NewSegments:  refs,
			VisibleTxEnd: refs[0].ToTxNum,
		}); err != nil {
			t.Fatal(err)
		}
	}

	worker, err := NewColdMaintenanceWorker(ColdMaintenanceWorkerConfig{
		Dir:        dir,
		Scheduler:  sched,
		Publisher:  pub,
		SyncActive: func() bool { return false },
	})
	if err != nil {
		t.Fatal(err)
	}

	// While Tier-0 backlog / backpressure holds, Tier-1 must be denied without error.
	res, err := worker.StepOnce(context.Background())
	if err != nil {
		t.Fatalf("StepOnce under backpressure: %v", err)
	}
	if res.HistoryMerged || res.HistoryRoutingBuilt {
		t.Fatalf("Tier-1 unexpectedly executed while backpressure held: %+v", res)
	}

	// Clear backlog & backpressure -> Tier-1 immediately runs and merges!
	hasBacklog.Store(false)
	backpressure.Store(false)
	sched.NotifyBudgetChanged()

	res, err = worker.StepOnce(context.Background())
	if err != nil {
		t.Fatalf("StepOnce after backpressure cleared: %v", err)
	}
	if !res.HistoryMerged {
		t.Fatalf("expected HistoryMerged=true after backpressure cleared, got %+v", res)
	}
}

func TestColdMaintenanceWorker_PreemptsWhenTier0WaiterArrives(t *testing.T) {
	dir := t.TempDir()
	// Tight budget so a Tier-0 waiter blocks on an active Tier-1 lease,
	// triggering lease.ShouldYield() -> ErrTier1Preempted!
	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:    1024 << 20,
		SyncMaxCPUWorkers: 2,
		IdleMaxCPUWorkers: 2,
	})
	defer sched.Close()

	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	worker, err := NewColdMaintenanceWorker(ColdMaintenanceWorkerConfig{
		Dir:                dir,
		Scheduler:          sched,
		Publisher:          pub,
		YieldCheckInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Acquire a Tier-1 lease consuming 512 MiB.
	tier1Lease, ok := sched.TryAcquire(maintenance.ResourceRequest{
		Lane:          maintenance.LaneColdCompaction,
		MemoryBytes:   512 << 20,
		CPUWorkers:    1,
		MinCPUWorkers: 1,
	})
	if !ok {
		t.Fatal("failed to acquire Tier-1 lease")
	}
	defer tier1Lease.Release()

	workCtx, stopWatch, wasPreempted := worker.withTier1PreemptionContext(context.Background(), tier1Lease, false)
	defer stopWatch()

	// Start a Tier-0 waiter requesting 768 MiB (> remaining 512 MiB).
	tier0Acquired := make(chan *maintenance.ResourceLease, 1)
	go func() {
		l, err := sched.Acquire(context.Background(), maintenance.ResourceRequest{
			Lane:          maintenance.LaneStateHistory,
			MemoryBytes:   768 << 20,
			CPUWorkers:    1,
			MinCPUWorkers: 1,
		})
		if err == nil {
			tier0Acquired <- l
		}
	}()

	// Preemption watcher must cancel workCtx and report wasPreempted() == true.
	select {
	case <-workCtx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Tier-1 workCtx preemption")
	}
	if !wasPreempted() {
		t.Fatal("expected wasPreempted() == true when Tier-0 waiter blocked on budget")
	}

	// Releasing the Tier-1 lease immediately unblocks Tier-0!
	stopWatch()
	tier1Lease.Release()
	select {
	case l0 := <-tier0Acquired:
		l0.Release()
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Tier-0 lease after Tier-1 release")
	}
}

func TestColdMaintenanceWorker_ReclaimsOrphanCTIAndCTROnPublishFailure(t *testing.T) {
	dir := t.TempDir()
	chainA := &ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: "0000000000000000000000000000000000000000000000000000000000000001"}
	chainB := &ChainIdentity{ChainID: 2, NetworkID: 2, GenesisHash: "0000000000000000000000000000000000000000000000000000000000000002"}

	addr := testCTAddr(0x66)
	makeCTI := func(fromBlk, toBlk, startTx uint64) SegmentRef {
		n := toBlk - fromBlk + 1
		recs := make([]*rawdb.CallTraceBlockRecord, n)
		begins := make([]uint64, n)
		tx := startTx
		for i := uint64(0); i < n; i++ {
			begins[i] = tx
			recs[i] = &rawdb.CallTraceBlockRecord{
				BlockNum: fromBlk + i,
				TxCount:  1,
				Entries:  []rawdb.CallTraceBlockEntry{{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom}},
			}
			tx += 2
		}
		ref, err := BuildCallTraceSegmentFromRecords(dir, fromBlk, toBlk, common.Hash{byte(toBlk)}, recs, begins)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	cti1 := makeCTI(1, 5, 1)
	cti2 := makeCTI(6, 10, 11)

	m0 := NewManifest(0, 0, []SegmentRef{cti1, cti2})
	m0.Chain = chainA
	if err := PublishManifest(dir, m0); err != nil {
		t.Fatal(err)
	}

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()
	// Mismatched ChainIdentity forces pre-rename publish failure for BOTH .cti merge and .ctr build.
	badPub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:            dir,
		Chain:          chainB,
		CoalesceWindow: -1,
	})
	if err := badPub.Start(); err != nil {
		t.Fatal(err)
	}
	defer badPub.Close()

	worker, err := NewColdMaintenanceWorker(ColdMaintenanceWorkerConfig{
		Dir:       dir,
		Scheduler: sched,
		Publisher: badPub,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Failed .cti merge must clean up its newly written merged .cti file.
	if _, _, err := worker.tryCompactCallTraces(context.Background(), m0, false); err == nil {
		t.Fatal("expected .cti merge publish error")
	}
	// 2. Failed .ctr routing refresh must clean up its newly written .ctr file.
	if _, _, err := worker.tryRefreshCallTraceRouting(context.Background(), m0); err == nil {
		t.Fatal("expected .ctr routing publish error")
	}

	// Only original active cti1 and cti2 may remain in traces/!
	entries, err := os.ReadDir(filepath.Join(dir, "traces"))
	if err != nil {
		t.Fatal(err)
	}
	wantNames := map[string]bool{
		filepath.Base(cti1.Path): true,
		filepath.Base(cti2.Path): true,
	}
	if len(entries) != 2 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("expected only active cti1+cti2 in traces/, got orphans: %v", names)
	}
	for _, e := range entries {
		if !wantNames[e.Name()] {
			t.Fatalf("unexpected orphan trace file %q", e.Name())
		}
	}
}

func TestColdMaintenanceWorker_RejectsAndCleansStaleHistoryRouting(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	refs1, nextTx := buildTestV7SegmentRange(t, dir, 1, 5, 1)
	refs2, _ := buildTestV7SegmentRange(t, dir, 6, 10, nextTx)
	for _, refs := range [][]SegmentRef{refs1, refs2} {
		if _, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			Priority:     PublishImmediate,
			NewSegments:  refs,
			VisibleTxEnd: refs[0].ToTxNum,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Snapshot the stale manifest BEFORE expiring refs1.
	staleManifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}

	// Concurrently expire refs1 so live manifest.json only has refs2 active!
	if _, err := ExpireHistoryBeforeBlock(context.Background(), dir, pub, 6, PublishImmediate); err != nil {
		t.Fatalf("ExpireHistoryBeforeBlock: %v", err)
	}

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()
	worker, err := NewColdMaintenanceWorker(ColdMaintenanceWorkerConfig{
		Dir:       dir,
		Scheduler: sched,
		Publisher: pub,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Count routing files in history/ before calling tryRefreshHistoryRouting with staleManifest.
	listRoutingFiles := func() []string {
		var out []string
		_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				if _, ok := parseHistoryRoutingFilename(d.Name()); ok {
					out = append(out, p)
				}
			}
			return nil
		})
		return out
	}

	if _, built, _, err := worker.tryRefreshHistoryRouting(context.Background(), staleManifest); err == nil || built {
		t.Fatalf("expected stale history routing rejected by Validate, got built=%v err=%v", built, err)
	}
	if leftover := listRoutingFiles(); len(leftover) != 0 {
		t.Fatalf("expected rejected stale history routing file cleaned up, found %v", leftover)
	}
}

func TestColdMaintenanceWorker_RetiredTrimLockedRevalidationSkipsRecreatedOrPinned(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	// Seed 2 segments, expire segment 1, and physically remove its files.
	refs1, nextTx := buildTestV7SegmentRange(t, dir, 1, 5, 1)
	refs2, _ := buildTestV7SegmentRange(t, dir, 6, 10, nextTx)
	for _, refs := range [][]SegmentRef{refs1, refs2} {
		if _, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			Priority:     PublishImmediate,
			NewSegments:  refs,
			VisibleTxEnd: refs[0].ToTxNum,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ExpireHistoryBeforeBlock(context.Background(), dir, pub, 6, PublishImmediate); err != nil {
		t.Fatal(err)
	}
	if _, err := PruneRetiredSegmentFiles(dir); err != nil {
		t.Fatal(err)
	}

	// Pin one of the retired paths in pendingSnapshotOutputs BEFORE tryPruneRetired
	// runs: locked revalidation under manifestPublicationMu MUST refuse to trim the
	// pinned retired ref while still safely trimming the unpinned absent ref!
	pinnedScope := newPendingOutputScope(dir)
	defer pinnedScope.Release()
	pinnedScope.PinRefs(refs1[0])

	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()
	worker, err := NewColdMaintenanceWorker(ColdMaintenanceWorkerConfig{
		Dir:       dir,
		Scheduler: sched,
		Publisher: pub,
	})
	if err != nil {
		t.Fatal(err)
	}

	mBefore, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(mBefore.Retired) != 2 {
		t.Fatalf("expected 2 retired refs before trim, got %d", len(mBefore.Retired))
	}

	_, trimmed, _, err := worker.tryPruneRetired(context.Background(), mBefore, false)
	if err != nil {
		t.Fatalf("tryPruneRetired: %v", err)
	}
	if trimmed != 1 {
		t.Fatalf("expected only unpinned retired ref trimmed (1), got %d", trimmed)
	}
	mMid, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(mMid.Retired) != 1 || mMid.Retired[0].Path != refs1[0].Path {
		t.Fatalf("expected pinned retired ref %q preserved in manifest.Retired, got %+v", refs1[0].Path, mMid.Retired)
	}

	// Release pending pin -> next pass trims the remaining absent ref cleanly!
	pinnedScope.Release()
	_, trimmed2, _, err := worker.tryPruneRetired(context.Background(), mMid, false)
	if err != nil {
		t.Fatalf("tryPruneRetired after unpin: %v", err)
	}
	if trimmed2 != 1 {
		t.Fatalf("expected remaining retired ref trimmed after unpin (1), got %d", trimmed2)
	}
	mAfter, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(mAfter.Retired) != 0 {
		t.Fatalf("expected empty manifest.Retired after unpin trim, got %+v", mAfter.Retired)
	}
}

func TestColdMaintenanceWorker_DefaultScopedCachedVerifierSkipsUnrelatedActiveV7(t *testing.T) {
	dir := t.TempDir()
	sched := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer sched.Close()
	pub := NewManifestPublisher(ManifestPublisherConfig{Dir: dir, CoalesceWindow: -1})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	// Seed an unrelated active V7+V13 segment AND two contiguous .cti segments.
	v7Refs, _ := buildTestV7SegmentRange(t, dir, 1, 5, 1)
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:         maintenance.LaneStateHistory,
		Kind:         MutationAddHistory,
		Priority:     PublishImmediate,
		NewSegments:  v7Refs,
		VisibleTxEnd: v7Refs[0].ToTxNum,
	}); err != nil {
		t.Fatal(err)
	}

	addr := testCTAddr(0x77)
	makeCTI := func(fromBlk, toBlk, startTx uint64) SegmentRef {
		n := toBlk - fromBlk + 1
		recs := make([]*rawdb.CallTraceBlockRecord, n)
		begins := make([]uint64, n)
		tx := startTx
		for i := uint64(0); i < n; i++ {
			begins[i] = tx
			recs[i] = &rawdb.CallTraceBlockRecord{
				BlockNum: fromBlk + i,
				TxCount:  1,
				Entries:  []rawdb.CallTraceBlockEntry{{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom}},
			}
			tx += 2
		}
		ref, err := BuildCallTraceSegmentFromRecords(dir, fromBlk, toBlk, common.Hash{byte(toBlk)}, recs, begins)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	cti1 := makeCTI(1, 5, 1)
	cti2 := makeCTI(6, 10, 11)
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{cti1, cti2},
		Apply: func(next *Manifest) error {
			return applyCallTraceManifestUpdate(next, []SegmentRef{cti1, cti2}, nil)
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Merge cti1 + cti2 -> retires cti1 & cti2, leaving the unrelated V7+V13 active.
	mergedCTI, err := MergeCallTraceSegmentsWithWorkers(context.Background(), dir, []SegmentRef{cti1, cti2}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:            maintenance.LaneColdCompaction,
		Kind:            MutationCompactCallTrace,
		Priority:        PublishImmediate,
		NewSegments:     []SegmentRef{mergedCTI},
		RequireExisting: true,
		Apply: func(next *Manifest) error {
			return applyCallTraceManifestUpdate(next, []SegmentRef{mergedCTI}, nil)
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Corrupt a payload byte inside the UNRELATED active V7 .seg file while keeping
	// its size intact. Under the old uncached global VerifyLoadedManifestFiles
	// default, retiring .cti files would re-hash the entire V7 archive and fail;
	// under our default NewScopedCachedActiveManifestVerifier, retiring .cti
	// verifies ONLY the overlapping active .cti replacement!
	v7Abs := filepath.Join(dir, filepath.FromSlash(v7Refs[0].Path))
	v7Bytes, err := os.ReadFile(v7Abs)
	if err != nil {
		t.Fatal(err)
	}
	v7Bytes[len(v7Bytes)-1] ^= 0xff
	if err := os.WriteFile(v7Abs, v7Bytes, 0o644); err != nil {
		t.Fatal(err)
	}

	worker, err := NewColdMaintenanceWorker(ColdMaintenanceWorkerConfig{
		Dir:       dir,
		Scheduler: sched,
		Publisher: pub,
		// VerifyActive deliberately omitted -> must use NewScopedCachedActiveManifestVerifier!
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}

	// First verify fail-closed: corrupting the overlapping active .cti replacement
	// MUST reject retired-file deletion and preserve retired cti1/cti2 on disk!
	mergedAbs := filepath.Join(dir, filepath.FromSlash(mergedCTI.Path))
	origMerged, err := os.ReadFile(mergedAbs)
	if err != nil {
		t.Fatal(err)
	}
	badMerged := append([]byte(nil), origMerged...)
	badMerged[len(badMerged)-1] ^= 0xff
	if err := os.WriteFile(mergedAbs, badMerged, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := worker.tryPruneRetired(context.Background(), m, false); err == nil {
		t.Fatal("expected scoped verifier to fail closed when overlapping active .cti replacement is corrupt")
	}
	if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(cti1.Path))); err != nil {
		t.Fatalf("retired cti1 must remain intact on verification failure: %v", err)
	}
	// Restore valid mergedCTI while keeping the unrelated V7 file corrupted.
	if err := os.WriteFile(mergedAbs, origMerged, 0o644); err != nil {
		t.Fatal(err)
	}

	deleted, trimmed, _, err := worker.tryPruneRetired(context.Background(), m, false)
	if err != nil {
		t.Fatalf("scoped verifier should retire .cti without re-hashing unrelated V7 archive: %v", err)
	}
	if deleted != 2 || trimmed != 2 {
		t.Fatalf("expected 2 retired .cti deleted & trimmed, got deleted=%d trimmed=%d", deleted, trimmed)
	}
}
