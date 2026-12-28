package snapshots

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core/maintenance"
)

func writeTestSnapshotFile(t *testing.T, root, rel string, payload []byte) (uint64, string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(full), err)
	}
	if err := os.WriteFile(full, payload, 0o644); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
	sum := sha256.Sum256(payload)
	return uint64(len(payload)), "sha256:" + hex.EncodeToString(sum[:])
}

func makeTestHistoryV7V13Refs(t *testing.T, dir string, fromTx, toTx uint64) []SegmentRef {
	t.Helper()
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change domain config")
	}
	segPath := cfg.HistoryPath(fromTx, toTx)
	accPath := cfg.HistoryAccessorPathFor(segPath)
	segSize, segSum := writeTestSnapshotFile(t, dir, segPath, []byte(fmt.Sprintf("seg-%d-%d", fromTx, toTx)))
	accSize, accSum := writeTestSnapshotFile(t, dir, accPath, []byte(fmt.Sprintf("kv-%d-%d", fromTx, toTx)))
	return []SegmentRef{
		{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentHistory,
			FromTxNum:        fromTx,
			ToTxNum:          toTx,
			AggregationSteps: 1,
			Path:             segPath,
			Size:             segSize,
			Checksum:         segSum,
		},
		{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             SegmentAccessor,
			FromTxNum:        fromTx,
			ToTxNum:          toTx,
			AggregationSteps: 1,
			Path:             accPath,
			Size:             accSize,
			Checksum:         accSum,
			SelfIndexed:      true,
		},
	}
}

func makeTestCallTraceRef(t *testing.T, dir string, fromBlock, toBlock uint64) SegmentRef {
	t.Helper()
	rel := fmt.Sprintf("calltrace/ct-%010d-%010d.cti", fromBlock, toBlock)
	size, sum := writeTestSnapshotFile(t, dir, rel, []byte(fmt.Sprintf("cti-%d-%d", fromBlock, toBlock)))
	return SegmentRef{
		Dataset:   SegmentDatasetCallTraces,
		Kind:      SegmentCallTraceIndex,
		FromTxNum: fromBlock,
		ToTxNum:   toBlock,
		Path:      rel,
		Size:      size,
		Checksum:  sum,
	}
}

func makeTestEventLogRefs(t *testing.T, dir string, fromBlock, toBlock uint64) []SegmentRef {
	t.Helper()
	segRel := fmt.Sprintf("log/event-log-%010d-%010d.seg", fromBlock, toBlock)
	idxRel := fmt.Sprintf("log/event-log-%010d-%010d.idx", fromBlock, toBlock)
	segSize, segSum := writeTestSnapshotFile(t, dir, segRel, []byte(fmt.Sprintf("evseg-%d-%d", fromBlock, toBlock)))
	idxSize, idxSum := writeTestSnapshotFile(t, dir, idxRel, []byte(fmt.Sprintf("evidx-%d-%d", fromBlock, toBlock)))
	return []SegmentRef{
		{
			Dataset:   SegmentDatasetEventLog,
			Kind:      SegmentEventLog,
			FromTxNum: fromBlock,
			ToTxNum:   toBlock,
			Path:      segRel,
			Size:      segSize,
			Checksum:  segSum,
		},
		{
			Dataset:   SegmentDatasetEventLog,
			Kind:      SegmentEventLogIndex,
			FromTxNum: fromBlock,
			ToTxNum:   toBlock,
			Path:      idxRel,
			Size:      idxSize,
			Checksum:  idxSum,
		},
	}
}

func evalDir(t *testing.T, dir string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return filepath.Clean(dir)
	}
	return filepath.Clean(resolved)
}

func TestManifestPublisher_SinglePublishAndDurability(t *testing.T) {
	dir := t.TempDir()
	canonDir := evalDir(t, dir)
	var rootSyncs atomic.Int64
	var syncOrder []string
	var orderMu sync.Mutex

	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		CoalesceWindow:   -1, // immediate
		MetricsNamespace: "test/manifest_publisher/single/",
		SyncDir: func(d string) error {
			orderMu.Lock()
			syncOrder = append(syncOrder, d)
			orderMu.Unlock()
			if filepath.Clean(d) == canonDir {
				rootSyncs.Add(1)
			}
			return nil
		},
	})
	defer pub.Close()

	refs := makeTestHistoryV7V13Refs(t, dir, 1, 100)
	var afterSawGen uint64
	var afterSawSyncs int64
	published, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:         maintenance.LaneStateHistory,
		Kind:         MutationAddHistory,
		Priority:     PublishImmediate,
		NewSegments:  refs,
		VisibleTxEnd: 100,
		AfterPublish: func(m *Manifest) {
			afterSawGen = m.Generation
			afterSawSyncs = rootSyncs.Load()
		},
	})
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if published.Version != CurrentManifestVersion || published.Generation != 1 || published.VisibleTxEnd != 100 {
		t.Fatalf("unexpected published manifest header: ver=%d gen=%d visibleEnd=%d",
			published.Version, published.Generation, published.VisibleTxEnd)
	}
	if afterSawGen != 1 || afterSawSyncs != 1 {
		t.Fatalf("AfterPublish must run strictly after root dirsync: gen=%d syncs=%d", afterSawGen, afterSawSyncs)
	}

	disk, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest failed: %v", err)
	}
	if disk.Generation != 1 || len(disk.Segments) != 2 || disk.VisibleTxEnd != 100 {
		t.Fatalf("on-disk manifest mismatch: gen=%d segs=%d visibleEnd=%d",
			disk.Generation, len(disk.Segments), disk.VisibleTxEnd)
	}
}

func TestManifestPublisher_CoalescesConcurrentSyncMutations(t *testing.T) {
	dir := t.TempDir()
	canonDir := evalDir(t, dir)
	var rootSyncs atomic.Int64
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		SyncActive:       func() bool { return true },
		CoalesceWindow:   120 * time.Millisecond,
		MaxBatchSize:     8,
		MetricsNamespace: "test/manifest_publisher/coalesce/",
		SyncDir: func(d string) error {
			if filepath.Clean(d) == canonDir {
				rootSyncs.Add(1)
			}
			return nil
		},
	})
	defer pub.Close()

	histRefs := makeTestHistoryV7V13Refs(t, dir, 1, 500)
	ctRef1 := makeTestCallTraceRef(t, dir, 0, 65535)
	ctRef2 := makeTestCallTraceRef(t, dir, 65536, 131071)
	evRefs := makeTestEventLogRefs(t, dir, 1, 65535)

	muts := []ManifestMutation{
		{Lane: maintenance.LaneStateHistory, Kind: MutationAddHistory, NewSegments: histRefs, VisibleTxEnd: 500},
		{Lane: maintenance.LaneCallTraces, Kind: MutationAddCallTrace, NewSegments: []SegmentRef{ctRef1}},
		{Lane: maintenance.LaneChainEpoch, Kind: MutationAddEventLog, NewSegments: evRefs},
		{Lane: maintenance.LaneCallTraces, Kind: MutationAddCallTrace, NewSegments: []SegmentRef{ctRef2}},
	}

	var afterCount atomic.Int32
	results := make([]*Manifest, len(muts))
	errs := make([]error, len(muts))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range muts {
		idx := i
		m := muts[i]
		m.AfterPublish = func(_ *Manifest) {
			afterCount.Add(1)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = pub.Publish(context.Background(), m)
		}()
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("mutation %d failed: %v", i, err)
		}
		if results[i].Generation != 1 {
			t.Fatalf("expected all 4 concurrent sync mutations to coalesce into generation 1, mut %d got gen %d", i, results[i].Generation)
		}
	}
	if got := rootSyncs.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced root dirsync, got %d", got)
	}
	if got := afterCount.Load(); got != 4 {
		t.Fatalf("expected 4 AfterPublish invocations, got %d", got)
	}

	disk, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	// 2 history + 2 calltrace + 2 eventlog = 6 segments in one generation.
	if disk.Generation != 1 || len(disk.Segments) != 6 || disk.VisibleTxEnd != 500 {
		t.Fatalf("unexpected coalesced manifest: gen=%d segs=%d visibleEnd=%d",
			disk.Generation, len(disk.Segments), disk.VisibleTxEnd)
	}
}

func TestManifestPublisher_ImmediateBypassesCoalesceWindow(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		SyncActive:       func() bool { return true },
		CoalesceWindow:   5 * time.Second,
		MetricsNamespace: "test/manifest_publisher/immediate/",
	})
	defer pub.Close()

	ctRef := makeTestCallTraceRef(t, dir, 0, 65535)
	started := time.Now()
	m, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{ctRef},
	})
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("PublishImmediate waited %v (should bypass 5s coalesce window)", elapsed)
	}
	if m.Generation != 1 || len(m.Segments) != 1 {
		t.Fatalf("unexpected manifest: gen=%d segs=%d", m.Generation, len(m.Segments))
	}
}

func TestManifestPublisher_ErrorIsolationAndRollback(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		SyncActive:       func() bool { return true },
		CoalesceWindow:   120 * time.Millisecond,
		MaxBatchSize:     8,
		MetricsNamespace: "test/manifest_publisher/isolation/",
	})
	defer pub.Close()

	// Seed generation 1 with CallTrace [0, 65535].
	seedRef := makeTestCallTraceRef(t, dir, 0, 65535)
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{seedRef},
	}); err != nil {
		t.Fatalf("seed publish failed: %v", err)
	}

	histRefs := makeTestHistoryV7V13Refs(t, dir, 1, 200)
	ctValid := makeTestCallTraceRef(t, dir, 65536, 131071)
	ctOverlap := makeTestCallTraceRef(t, dir, 0, 65535) // overlaps seedRef -> Validate() fails!
	ctOverlap.Path = "calltrace/overlap-0-65535.cti"
	sz, sum := writeTestSnapshotFile(t, dir, ctOverlap.Path, []byte("overlap"))
	ctOverlap.Size, ctOverlap.Checksum = sz, sum

	errValidate := errors.New("stale base rejected in Validate")
	errApply := errors.New("apply aborted midway")

	var badAfterFired atomic.Int32
	var goodAfterFired atomic.Int32

	muts := []ManifestMutation{
		{
			Lane:         maintenance.LaneStateHistory,
			Kind:         MutationAddHistory,
			NewSegments:  histRefs,
			VisibleTxEnd: 200,
			AfterPublish: func(_ *Manifest) { goodAfterFired.Add(1) },
		},
		{
			Lane:     maintenance.LaneChainEpoch,
			Kind:     MutationAddEventLog,
			Validate: func(_ *Manifest) error { return errValidate },
			Apply:    func(next *Manifest) error { next.VisibleTxEnd = 999999; return nil },
			AfterPublish: func(_ *Manifest) {
				badAfterFired.Add(1)
			},
		},
		{
			Lane: maintenance.LaneColdCompaction,
			Kind: MutationCompactHistory,
			Apply: func(next *Manifest) error {
				// Mutate halfway then fail; publisher must roll back this candidate!
				next.VisibleTxEnd = 888888
				next.Segments = nil
				return errApply
			},
			AfterPublish: func(_ *Manifest) { badAfterFired.Add(1) },
		},
		{
			Lane:         maintenance.LaneCallTraces,
			Kind:         MutationAddCallTrace,
			NewSegments:  []SegmentRef{ctOverlap},
			AfterPublish: func(_ *Manifest) { badAfterFired.Add(1) },
		},
		{
			Lane:         maintenance.LaneCallTraces,
			Kind:         MutationAddCallTrace,
			NewSegments:  []SegmentRef{ctValid},
			AfterPublish: func(_ *Manifest) { goodAfterFired.Add(1) },
		},
	}

	errs := make([]error, len(muts))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range muts {
		idx := i
		m := muts[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, errs[idx] = pub.Publish(context.Background(), m)
		}()
	}
	close(start)
	wg.Wait()

	if errs[0] != nil {
		t.Fatalf("valid history mutation failed: %v", errs[0])
	}
	if !errors.Is(errs[1], errValidate) {
		t.Fatalf("expected errValidate, got %v", errs[1])
	}
	if !errors.Is(errs[2], errApply) {
		t.Fatalf("expected errApply, got %v", errs[2])
	}
	if errs[3] == nil {
		t.Fatal("expected overlapping segment mutation to fail validation")
	}
	if errs[4] != nil {
		t.Fatalf("valid calltrace mutation failed: %v", errs[4])
	}
	if badAfterFired.Load() != 0 {
		t.Fatalf("rejected mutations must never invoke AfterPublish, got %d", badAfterFired.Load())
	}
	if goodAfterFired.Load() != 2 {
		t.Fatalf("expected 2 AfterPublish callbacks for valid mutations, got %d", goodAfterFired.Load())
	}

	disk, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if disk.Generation != 2 || disk.VisibleTxEnd != 200 || len(disk.Segments) != 4 {
		t.Fatalf("unexpected post-isolation manifest: gen=%d visibleEnd=%d segs=%d",
			disk.Generation, disk.VisibleTxEnd, len(disk.Segments))
	}
}

func TestManifestPublisher_RollingHistoryExpiry(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		CoalesceWindow:   -1,
		MetricsNamespace: "test/manifest_publisher/rolling_expiry/",
	})
	defer pub.Close()

	step1 := makeTestHistoryV7V13Refs(t, dir, 1, 100)
	step2 := makeTestHistoryV7V13Refs(t, dir, 101, 200)

	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:         maintenance.LaneStateHistory,
		Kind:         MutationAddHistory,
		Priority:     PublishImmediate,
		NewSegments:  append(step1, step2...),
		VisibleTxEnd: 200,
	}); err != nil {
		t.Fatalf("initial publish failed: %v", err)
	}

	// Expire step1 [1,100] (rolling full/blocks/minimal prune mode per #6).
	m, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:            maintenance.LaneStateHistory,
		Kind:            MutationExpireHistory,
		Priority:        PublishImmediate,
		RequireExisting: true,
		Apply: func(next *Manifest) error {
			kept := next.Segments[:0]
			for _, ref := range next.Segments {
				if ref.NormalizedDataset() == SegmentDatasetStateDomainChange && ref.ToTxNum <= 100 {
					next.Retired = append(next.Retired, ref)
					continue
				}
				kept = append(kept, ref)
			}
			next.Segments = kept
			next.VisibleTxStart = 101
			return nil
		},
	})
	if err != nil {
		t.Fatalf("rolling expiry publish failed: %v", err)
	}
	if m.Generation != 2 || m.VisibleTxStart != 101 || m.VisibleTxEnd != 200 || len(m.Segments) != 2 || len(m.Retired) != 2 {
		t.Fatalf("unexpected post-expiry manifest: gen=%d visible=[%d,%d] segs=%d retired=%d",
			m.Generation, m.VisibleTxStart, m.VisibleTxEnd, len(m.Segments), len(m.Retired))
	}
}

func TestManifestPublisher_CancelFlushCloseAndSyncFailure(t *testing.T) {
	// 1. Queued cancellation does not mutate disk.
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		SyncActive:       func() bool { return true },
		CoalesceWindow:   2 * time.Second,
		MetricsNamespace: "test/manifest_publisher/cancel/",
	})
	ctRef := makeTestCallTraceRef(t, dir, 0, 65535)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := pub.Publish(ctx, ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		NewSegments: []SegmentRef{ctRef},
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on queued cancel, got %v", err)
	}
	if err := pub.Flush(context.Background()); err != nil {
		t.Fatalf("Flush after cancel: %v", err)
	}
	if _, err := LoadProductionManifest(dir); !os.IsNotExist(err) {
		t.Fatalf("canceled queued mutation must not write manifest.json, got err=%v", err)
	}

	// 2. Flush commits a coalesced mutation immediately without waiting 2s.
	doneCh := make(chan error, 1)
	go func() {
		_, err := pub.Publish(context.Background(), ManifestMutation{
			Lane:        maintenance.LaneCallTraces,
			Kind:        MutationAddCallTrace,
			NewSegments: []SegmentRef{ctRef},
		})
		doneCh <- err
	}()
	time.Sleep(15 * time.Millisecond)
	flushStart := time.Now()
	if err := pub.Flush(context.Background()); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	if err := <-doneCh; err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if elapsed := time.Since(flushStart); elapsed > time.Second {
		t.Fatalf("Flush took %v (should not wait 2s coalesce window)", elapsed)
	}

	// 3. Close drains and rejects subsequent calls.
	if err := pub.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		NewSegments: []SegmentRef{ctRef},
	}); !errors.Is(err, ErrManifestPublisherClosed) {
		t.Fatalf("expected ErrManifestPublisherClosed after Close, got %v", err)
	}
	if err := pub.Flush(context.Background()); !errors.Is(err, ErrManifestPublisherClosed) {
		t.Fatalf("expected ErrManifestPublisherClosed on Flush after Close, got %v", err)
	}

	// 4. SyncDir failure fails closed and never invokes AfterPublish.
	dirFail := t.TempDir()
	canonFailDir := evalDir(t, dirFail)
	errSync := errors.New("injected dirsync error")
	var failAfterCalled atomic.Bool
	pubFail := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dirFail,
		CoalesceWindow:   -1,
		MetricsNamespace: "test/manifest_publisher/sync_fail/",
		SyncDir: func(d string) error {
			if filepath.Clean(d) == canonFailDir {
				return errSync
			}
			return nil
		},
	})
	defer pubFail.Close()

	ctFail := makeTestCallTraceRef(t, dirFail, 0, 65535)
	if _, err := pubFail.Publish(context.Background(), ManifestMutation{
		Lane:         maintenance.LaneCallTraces,
		Kind:         MutationAddCallTrace,
		Priority:     PublishImmediate,
		NewSegments:  []SegmentRef{ctFail},
		AfterPublish: func(_ *Manifest) { failAfterCalled.Store(true) },
	}); !errors.Is(err, errSync) {
		t.Fatalf("expected injected errSync, got %v", err)
	}
	if failAfterCalled.Load() {
		t.Fatal("AfterPublish must not execute when dirsync fails")
	}
}

func TestManifestPublisher_ConcurrentStressRace(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		SyncActive:       func() bool { return true },
		CoalesceWindow:   5 * time.Millisecond,
		MaxBatchSize:     8,
		MetricsNamespace: "test/manifest_publisher/race_stress/",
	})
	defer pub.Close()

	const totalEpochs = 24
	refs := make([]SegmentRef, totalEpochs)
	for i := 0; i < totalEpochs; i++ {
		from := uint64(i) * 65536
		refs[i] = makeTestCallTraceRef(t, dir, from, from+65535)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, totalEpochs)
	for i := 0; i < totalEpochs; i++ {
		ref := refs[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := pub.Publish(context.Background(), ManifestMutation{
				Lane:        maintenance.LaneCallTraces,
				Kind:        MutationAddCallTrace,
				NewSegments: []SegmentRef{ref},
			})
			if err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent publish error: %v", err)
	}

	disk, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if len(disk.Segments) != totalEpochs {
		t.Fatalf("expected %d calltrace segments on disk, got %d", totalEpochs, len(disk.Segments))
	}
	if disk.Generation == 0 || disk.Generation > totalEpochs {
		t.Fatalf("unexpected generation %d for %d epochs", disk.Generation, totalEpochs)
	}
}

func TestManifestPublisher_MaxBatchSizeTriggersImmediateCommit(t *testing.T) {
	dir := t.TempDir()
	canonDir := evalDir(t, dir)
	var rootSyncs atomic.Int64
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		SyncActive:       func() bool { return true },
		CoalesceWindow:   5 * time.Second,
		MaxBatchSize:     4,
		MetricsNamespace: "test/manifest_publisher/max_batch/",
		SyncDir: func(d string) error {
			if filepath.Clean(d) == canonDir {
				rootSyncs.Add(1)
			}
			return nil
		},
	})
	defer pub.Close()

	refs := make([]SegmentRef, 4)
	for i := 0; i < 4; i++ {
		refs[i] = makeTestCallTraceRef(t, dir, uint64(i)*65536, uint64(i)*65536+65535)
	}

	started := time.Now()
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := 0; i < 4; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[idx] = pub.Publish(context.Background(), ManifestMutation{
				Lane:        maintenance.LaneCallTraces,
				Kind:        MutationAddCallTrace,
				NewSegments: []SegmentRef{refs[idx]},
			})
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("mutation %d failed: %v", i, err)
		}
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("MaxBatchSize=4 waited %v (should commit immediately without 5s timer)", elapsed)
	}
	if got := rootSyncs.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced root dirsync for 4 mutations, got %d", got)
	}
}

func TestManifestPublisher_CancelDuringActiveCommitWaitsForAuthoritativeOutcome(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		CoalesceWindow:   -1,
		MetricsNamespace: "test/manifest_publisher/cancel_during_commit/",
	})
	defer pub.Close()

	ctRef := makeTestCallTraceRef(t, dir, 0, 65535)
	enteredValidate := make(chan struct{})
	releaseValidate := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	resCh := make(chan manifestPublishResult, 1)
	go func() {
		m, err := pub.Publish(ctx, ManifestMutation{
			Lane:        maintenance.LaneCallTraces,
			Kind:        MutationAddCallTrace,
			Priority:    PublishImmediate,
			NewSegments: []SegmentRef{ctRef},
			Validate: func(_ *Manifest) error {
				close(enteredValidate)
				<-releaseValidate
				return nil
			},
		})
		resCh <- manifestPublishResult{manifest: m, err: err}
	}()

	<-enteredValidate
	cancel()
	time.Sleep(15 * time.Millisecond)
	select {
	case res := <-resCh:
		t.Fatalf("Publish returned early (%v, %v) while commit was still executing", res.manifest, res.err)
	default:
	}

	close(releaseValidate)
	res := <-resCh
	if res.err != nil || res.manifest == nil || res.manifest.Generation != 1 {
		t.Fatalf("expected authoritative committed manifest despite mid-commit cancel, got manifest=%v err=%v", res.manifest, res.err)
	}
}

func TestManifestPublisher_DisappearedFileIsolatedPerMutation(t *testing.T) {
	dir := t.TempDir()
	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		SyncActive:       func() bool { return true },
		CoalesceWindow:   100 * time.Millisecond,
		MaxBatchSize:     8,
		MetricsNamespace: "test/manifest_publisher/disappeared_file/",
	})
	defer pub.Close()

	goodRef := makeTestCallTraceRef(t, dir, 0, 65535)
	vanishRef := makeTestCallTraceRef(t, dir, 65536, 131071)

	vanishQueued := make(chan struct{})
	var wg sync.WaitGroup
	var goodErr, vanishErr error

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-vanishQueued
		// Remove vanishRef's file while both mutations sit in the coalesce window.
		_ = os.Remove(filepath.Join(dir, filepath.FromSlash(vanishRef.Path)))
		_, goodErr = pub.Publish(context.Background(), ManifestMutation{
			Lane:        maintenance.LaneCallTraces,
			Kind:        MutationAddCallTrace,
			NewSegments: []SegmentRef{goodRef},
		})
	}()
	go func() {
		defer wg.Done()
		go func() {
			time.Sleep(20 * time.Millisecond)
			close(vanishQueued)
		}()
		_, vanishErr = pub.Publish(context.Background(), ManifestMutation{
			Lane:        maintenance.LaneCallTraces,
			Kind:        MutationAddCallTrace,
			NewSegments: []SegmentRef{vanishRef},
		})
	}()
	wg.Wait()

	if goodErr != nil {
		t.Fatalf("valid sibling mutation should succeed despite vanished file in other mutation: %v", goodErr)
	}
	if vanishErr == nil {
		t.Fatal("mutation whose file disappeared before commit must fail closed")
	}

	disk, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if len(disk.Segments) != 1 || disk.Segments[0].Path != goodRef.Path {
		t.Fatalf("unexpected on-disk segments: %+v", disk.Segments)
	}
}

func TestManifestPublisher_ChainIdentityEnforcement(t *testing.T) {
	chainA := ChainIdentity{
		ChainID:     728126428,
		NetworkID:   0,
		GenesisHash: "00000000000000001ebf88508a03865c71d452e25f4d51194196a1d22b6653dc",
	}
	chainB := ChainIdentity{
		ChainID:     3448148188,
		NetworkID:   2,
		GenesisHash: "0000000000000000d698d4192c56cb6be724a558448e2684802de4d6ead8690e",
	}

	// 1. Existing unbound manifest (Chain == nil) gets publisher's Chain attached.
	dir := t.TempDir()
	seedRef := makeTestCallTraceRef(t, dir, 0, 65535)
	unbound := NewManifest(0, 0, []SegmentRef{seedRef})
	if err := PublishManifest(dir, unbound); err != nil {
		t.Fatalf("PublishManifest unbound: %v", err)
	}

	pubA := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		Chain:            &chainA,
		CoalesceWindow:   -1,
		MetricsNamespace: "test/manifest_publisher/chain_a/",
	})
	defer pubA.Close()

	ct2 := makeTestCallTraceRef(t, dir, 65536, 131071)
	published, err := pubA.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{ct2},
	})
	if err != nil {
		t.Fatalf("Publish attaching chainA failed: %v", err)
	}
	if published.Chain == nil || published.ValidateChainIdentity(chainA) != nil {
		t.Fatalf("expected chainA attached to published manifest, got %+v", published.Chain)
	}

	// 2. Publisher configured with conflicting Chain B MUST fail closed without mutating disk.
	pubB := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		Chain:            &chainB,
		CoalesceWindow:   -1,
		MetricsNamespace: "test/manifest_publisher/chain_b/",
	})
	defer pubB.Close()

	ct3 := makeTestCallTraceRef(t, dir, 131072, 196607)
	if _, err := pubB.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{ct3},
	}); err == nil {
		t.Fatal("expected publication with mismatched chain identity to fail closed")
	}

	// 3. Mutations that drop or relabel Chain in Apply are rejected & isolated while valid siblings commit.
	pubCoalesce := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		Chain:            &chainA,
		SyncActive:       func() bool { return true },
		CoalesceWindow:   100 * time.Millisecond,
		MaxBatchSize:     8,
		MetricsNamespace: "test/manifest_publisher/chain_apply_guard/",
	})
	defer pubCoalesce.Close()

	var wg sync.WaitGroup
	var dropErr, relabelErr, validErr error
	start := make(chan struct{})
	wg.Add(3)
	go func() {
		defer wg.Done()
		<-start
		_, dropErr = pubCoalesce.Publish(context.Background(), ManifestMutation{
			Lane: maintenance.LaneColdCompaction,
			Kind: MutationCustom,
			Apply: func(next *Manifest) error {
				next.Chain = nil
				return nil
			},
		})
	}()
	go func() {
		defer wg.Done()
		<-start
		_, relabelErr = pubCoalesce.Publish(context.Background(), ManifestMutation{
			Lane: maintenance.LaneColdCompaction,
			Kind: MutationCustom,
			Apply: func(next *Manifest) error {
				c := chainB
				next.Chain = &c
				return nil
			},
		})
	}()
	go func() {
		defer wg.Done()
		<-start
		_, validErr = pubCoalesce.Publish(context.Background(), ManifestMutation{
			Lane:        maintenance.LaneCallTraces,
			Kind:        MutationAddCallTrace,
			NewSegments: []SegmentRef{ct3},
		})
	}()
	close(start)
	wg.Wait()

	if dropErr == nil {
		t.Fatal("expected mutation dropping manifest Chain to be rejected")
	}
	if relabelErr == nil {
		t.Fatal("expected mutation relabeling manifest Chain to be rejected")
	}
	if validErr != nil {
		t.Fatalf("valid sibling mutation should commit despite rejected chain mutations: %v", validErr)
	}
	disk, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if disk.Chain == nil || disk.ValidateChainIdentity(chainA) != nil || len(disk.Segments) != 3 {
		t.Fatalf("on-disk manifest chain or segments corrupted: chain=%+v segs=%d", disk.Chain, len(disk.Segments))
	}
}

func TestManifestPublisher_EmptyChecksumStillVerifiesFileAndSyncsNestedDir(t *testing.T) {
	dir := t.TempDir()
	canonDir := evalDir(t, dir)
	var nestedSyncs atomic.Int64
	var rootSyncs atomic.Int64

	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		CoalesceWindow:   -1,
		MetricsNamespace: "test/manifest_publisher/empty_checksum/",
		SyncDir: func(d string) error {
			clean := filepath.Clean(d)
			if clean == canonDir {
				rootSyncs.Add(1)
			} else if clean == filepath.Join(canonDir, "calltrace") {
				nestedSyncs.Add(1)
			}
			return nil
		},
	})
	defer pub.Close()

	// Missing physical file with empty Checksum MUST be rejected.
	missingRef := SegmentRef{
		Dataset:   SegmentDatasetCallTraces,
		Kind:      SegmentCallTraceIndex,
		FromTxNum: 0,
		ToTxNum:   65535,
		Path:      "calltrace/missing.cti",
		Size:      10,
	}
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{missingRef},
	}); err == nil {
		t.Fatal("expected missing segment file with empty checksum to be rejected")
	}

	// Present physical file with empty Checksum MUST verify size and fsync nested dir + root dir.
	ref := makeTestCallTraceRef(t, dir, 0, 65535)
	ref.Checksum = ""
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{ref},
	}); err != nil {
		t.Fatalf("Publish with empty checksum on existing file failed: %v", err)
	}
	if nestedSyncs.Load() == 0 || rootSyncs.Load() == 0 {
		t.Fatalf("expected both nested and root dirsyncs for empty-checksum ref, got nested=%d root=%d",
			nestedSyncs.Load(), rootSyncs.Load())
	}
}

func TestManifestPublisher_EnsureDirSyncedRetryAndCoalesceBypass(t *testing.T) {
	// 1. EnsureDirSynced retries a failed post-rename dirsync cleanly.
	dir := t.TempDir()
	canonDir := evalDir(t, dir)
	var failRootSync atomic.Bool
	failRootSync.Store(true)
	var rootSyncCalls atomic.Int64
	errSync := errors.New("injected manifest dirsync failure")

	pub := NewManifestPublisher(ManifestPublisherConfig{
		Dir:              dir,
		CoalesceWindow:   -1,
		MetricsNamespace: "test/manifest_publisher/ensure_dir_synced/",
		SyncDir: func(d string) error {
			if filepath.Clean(d) == canonDir {
				rootSyncCalls.Add(1)
				if failRootSync.Load() {
					return errSync
				}
			}
			return nil
		},
	})
	defer pub.Close()

	ctRef := makeTestCallTraceRef(t, dir, 0, 65535)
	if _, err := pub.Publish(context.Background(), ManifestMutation{
		Lane:        maintenance.LaneCallTraces,
		Kind:        MutationAddCallTrace,
		Priority:    PublishImmediate,
		NewSegments: []SegmentRef{ctRef},
	}); !errors.Is(err, errSync) {
		t.Fatalf("expected injected errSync on Publish, got %v", err)
	}
	// On-disk rename already happened, but EnsureDirSynced MUST still fail while fault is active.
	if err := pub.EnsureDirSynced(context.Background()); !errors.Is(err, errSync) {
		t.Fatalf("expected EnsureDirSynced to fail while dirsync fault persists, got %v", err)
	}
	// Clear fault -> EnsureDirSynced succeeds and clears pending sync state.
	failRootSync.Store(false)
	if err := pub.EnsureDirSynced(context.Background()); err != nil {
		t.Fatalf("EnsureDirSynced after fault clear: %v", err)
	}
	callsAfterSuccess := rootSyncCalls.Load()
	// Subsequent EnsureDirSynced is an O(1) no-op with zero extra dirsync syscalls.
	if err := pub.EnsureDirSynced(context.Background()); err != nil {
		t.Fatalf("idempotent EnsureDirSynced: %v", err)
	}
	if rootSyncCalls.Load() != callsAfterSuccess {
		t.Fatalf("expected zero extra dirsync calls once synced: %d -> %d", callsAfterSuccess, rootSyncCalls.Load())
	}

	// 2. BackpressureActive and sole-lane CompetingPublishersActive=false bypass 5s CoalesceWindow.
	for _, tc := range []struct {
		name      string
		bp        bool
		competing bool
	}{
		{"BackpressureHolding", true, true},
		{"SoleActivePublisher", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := t.TempDir()
			p := NewManifestPublisher(ManifestPublisherConfig{
				Dir:                       d,
				SyncActive:                func() bool { return true },
				BackpressureActive:        func() bool { return tc.bp },
				CompetingPublishersActive: func() bool { return tc.competing },
				CoalesceWindow:            5 * time.Second,
				MetricsNamespace:          "test/manifest_publisher/bypass_" + tc.name + "/",
			})
			defer p.Close()

			ref := makeTestCallTraceRef(t, d, 0, 65535)
			start := time.Now()
			if _, err := p.Publish(context.Background(), ManifestMutation{
				Lane:        maintenance.LaneCallTraces,
				Kind:        MutationAddCallTrace,
				Priority:    PublishCoalesce,
				NewSegments: []SegmentRef{ref},
			}); err != nil {
				t.Fatalf("Publish failed: %v", err)
			}
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("%s waited %v (should bypass 5s coalesce window)", tc.name, elapsed)
			}
		})
	}
}
