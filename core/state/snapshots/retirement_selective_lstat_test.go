package snapshots

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRetirementTwoPhaseProtectionAndR11P103 verifies that all three
// retirement cleanup paths (history compaction, event-log compaction, and
// retired segment prune):
//  1. Perform ZERO unrelated leaf Lstats while holding historyReadLeaseGate.Lock(),
//  2. Allow concurrent history read leases during Phase 1 strict preparation,
//  3. Preserve R11-P1-03 (fail-closed rejection of different-basename active
//     leaf symlinks) across all three paths,
//  4. Defer fail-closed if a tracked parent directory mutates between Phase 1
//     and Phase 2,
//  5. Isolate PruneRetiredSegmentFiles from mutations inside a custom
//     verifyActive callback, and
//  6. Fall back safely when OS directory change-time metadata is unavailable.
func TestRetirementTwoPhaseProtectionAndR11P103(t *testing.T) {
	t.Run("zero_unrelated_leaf_lstats_under_exclusive_lock_and_concurrent_readers", func(t *testing.T) {
		const unrelatedCount = 400
		dir := t.TempDir()
		histDir := filepath.Join(dir, "history")
		logDir := filepath.Join(dir, "log")
		if err := os.MkdirAll(histDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(logDir, 0o755); err != nil {
			t.Fatal(err)
		}

		writeDummy := func(rel string, body []byte, tx uint64) SegmentRef {
			t.Helper()
			full := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.WriteFile(full, body, 0o600); err != nil {
				t.Fatal(err)
			}
			return SegmentRef{
				Dataset:   SegmentDatasetAccountLatest,
				Kind:      SegmentLatest,
				FromTxNum: tx,
				ToTxNum:   tx,
				Path:      rel,
				Size:      uint64(len(body)),
				Checksum:  checksumBytes(body),
			}
		}

		segments := make([]SegmentRef, 0, unrelatedCount+1)
		for i := 0; i < unrelatedCount; i++ {
			rel := fmt.Sprintf("log/unrelated-%04d.json", i)
			segments = append(segments, writeDummy(rel, []byte(fmt.Sprintf("unrelated-%04d", i)), uint64(i+1)))
		}
		activeSameBase := writeDummy("history/shared-name.json", []byte("active-shared"), uint64(unrelatedCount+5))
		segments = append(segments, activeSameBase)

		obsHist := writeDummy("history/obsolete-compacted.seg", []byte("old-hist"), 901)
		obsEv := writeDummy("log/obsolete-event.seg", []byte("old-ev"), 902)
		obsRetired := writeDummy("history/obsolete-retired.json", []byte("old-ret"), 903)

		retiredHardlink := filepath.Join(logDir, "shared-name.json")
		if err := os.Link(filepath.Join(dir, filepath.FromSlash(activeSameBase.Path)), retiredHardlink); err != nil {
			t.Fatal(err)
		}
		retiredHardlinkRef := SegmentRef{
			Dataset:   SegmentDatasetAccountLatest,
			Kind:      SegmentLatest,
			FromTxNum: 904,
			ToTxNum:   904,
			Path:      "log/shared-name.json",
			Size:      activeSameBase.Size,
			Checksum:  activeSameBase.Checksum,
		}

		m := NewManifest(1, uint64(unrelatedCount+10), segments)
		m.Retired = []SegmentRef{obsRetired, retiredHardlinkRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		measureUnderLock := func(run func() error) uint64 {
			t.Helper()
			var lockStart uint64
			var lockHookCalled bool
			prevVerify := testBeforeRetirementLockVerifyHook
			testBeforeRetirementLockVerifyHook = func(string) {
				lockHookCalled = true
				lockStart = protectedManifestCacheLeafStats.Load()
			}
			defer func() { testBeforeRetirementLockVerifyHook = prevVerify }()

			var readerAcquiredDuringPrepare bool
			prevPrep := testAfterRetirementPrepareHook
			testAfterRetirementPrepareHook = func(canonRoot string) {
				_, release, err := (&Manager{dir: canonRoot}).PinHistoryReadView()
				if err == nil {
					readerAcquiredDuringPrepare = true
					release()
				}
			}
			defer func() { testAfterRetirementPrepareHook = prevPrep }()

			if err := run(); err != nil {
				t.Fatalf("cleanup failed: %v", err)
			}
			if !lockHookCalled {
				t.Fatal("expected Phase 2 lock verification hook to execute")
			}
			if !readerAcquiredDuringPrepare {
				t.Fatal("expected live RPC history read lease to succeed during Phase 1 preparation")
			}
			return protectedManifestCacheLeafStats.Load() - lockStart
		}

		// 1. History compaction cleanup: 0 unrelated leaf Lstats under exclusive lock.
		if delta := measureUnderLock(func() error {
			return deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{{history: obsHist}}, nil, syncSnapshotDir)
		}); delta > 4 {
			t.Fatalf("history compaction cleanup incurred %d leaf Lstats under lock across %d unrelated segments (want <= 4)", delta, unrelatedCount)
		}
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(obsHist.Path))); !os.IsNotExist(err) {
			t.Fatalf("expected obsolete history file removed, stat err = %v", err)
		}

		// 2. Event-log compaction cleanup: 0 unrelated leaf Lstats under exclusive lock.
		if delta := measureUnderLock(func() error {
			_, err := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{obsEv}, nil, nil, syncSnapshotDir)
			return err
		}); delta > 4 {
			t.Fatalf("event-log compaction cleanup incurred %d leaf Lstats under lock across %d unrelated segments (want <= 4)", delta, unrelatedCount)
		}
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(obsEv.Path))); !os.IsNotExist(err) {
			t.Fatalf("expected obsolete event-log file removed, stat err = %v", err)
		}

		// 3. Retired segment prune: 0 unrelated leaf Lstats under exclusive lock +
		//    custom verifyActive mutation isolation + hardlink alias preservation.
		var pruneRes *PruneRetiredSegmentFilesResult
		if delta := measureUnderLock(func() error {
			var err error
			pruneRes, err = pruneRetiredSegmentFilesContextWithVerifierAndSync(context.Background(), dir, func(_ context.Context, _ string, vm *Manifest) error {
				// Adversarially mutate the verifier's manifest slice to confirm
				// snapshotManifest / prot isolation.
				vm.Segments = nil
				return nil
			}, syncSnapshotDir)
			return err
		}); delta > 4 {
			t.Fatalf("retired prune incurred %d leaf Lstats under lock across %d unrelated segments (want <= 4)", delta, unrelatedCount)
		}
		if pruneRes.FilesDeleted != 1 || pruneRes.FilesSkippedActive != 1 {
			t.Fatalf("retired prune result = %+v, want FilesDeleted=1 FilesSkippedActive=1", pruneRes)
		}
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(obsRetired.Path))); !os.IsNotExist(err) {
			t.Fatalf("expected retired file removed, stat err = %v", err)
		}
		if _, err := os.Stat(retiredHardlink); err != nil {
			t.Fatalf("hardlink alias to active segment was unexpectedly removed: %v", err)
		}
	})

	t.Run("r11_p1_03_different_basename_active_leaf_symlink_rejected_across_all_three_paths", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xB7)
		oldRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "latest/target-old.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("r11-p1-03-target")}})
		if err != nil {
			t.Fatal(err)
		}
		// Active segment uses a DIFFERENT basename leaf symlink pointing to oldRef!
		if err := os.Symlink(filepath.Join(dir, "latest", "target-old.json"), filepath.Join(dir, "latest", "active-alias.json")); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		activeRef := oldRef
		activeRef.Path = "latest/active-alias.json"
		m := NewManifest(1, 1, []SegmentRef{activeRef})
		m.Retired = []SegmentRef{oldRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		// 1. History compaction cleanup MUST fail closed on active leaf symlink!
		if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{{history: oldRef}}, nil, syncSnapshotDir); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("history compaction cleanup err = %v, want symlink rejection", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "latest", "target-old.json")); err != nil {
			t.Fatalf("history compaction deleted target despite active leaf symlink: %v", err)
		}

		// 2. Event-log compaction cleanup MUST fail closed on active leaf symlink!
		if _, err := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{oldRef}, nil, nil, syncSnapshotDir); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("event-log compaction cleanup err = %v, want symlink rejection", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "latest", "target-old.json")); err != nil {
			t.Fatalf("event-log compaction deleted target despite active leaf symlink: %v", err)
		}

		// 3. Retired segment prune MUST fail closed on active leaf symlink!
		if _, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(context.Background(), dir, func(context.Context, string, *Manifest) error { return nil }, syncSnapshotDir); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("retired prune err = %v, want symlink rejection", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "latest", "target-old.json")); err != nil {
			t.Fatalf("retired prune deleted target despite active leaf symlink: %v", err)
		}
	})

	t.Run("tracked_dir_mutation_between_phase1_and_phase2_defers_fail_closed", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xC8)
		activeRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "latest/active.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("active")}})
		if err != nil {
			t.Fatal(err)
		}
		oldRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 2, ToTxNum: 2, Path: "latest/retired.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("retired")}})
		if err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, 2, []SegmentRef{activeRef})
		m.Retired = []SegmentRef{oldRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		mutated := false
		prevPrep := testAfterRetirementPrepareHook
		testAfterRetirementPrepareHook = func(canonRoot string) {
			if !mutated {
				mutated = true
				_ = os.WriteFile(filepath.Join(canonRoot, "latest", "injected.tmp"), []byte("x"), 0o600)
			}
		}
		defer func() { testAfterRetirementPrepareHook = prevPrep }()

		res, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(context.Background(), dir, func(context.Context, string, *Manifest) error { return nil }, syncSnapshotDir)
		if err != nil {
			t.Fatalf("pruneRetiredSegmentFiles: %v", err)
		}
		if !mutated || !res.DeferredForReaders || res.FilesDeleted != 0 {
			t.Fatalf("expected fail-closed defer on tracked dir mutation, mutated=%v res=%+v", mutated, res)
		}
		if _, err := os.Stat(filepath.Join(dir, "latest", "retired.json")); err != nil {
			t.Fatalf("retired.json should not be deleted after tracked dir mutation: %v", err)
		}
	})

	t.Run("no_change_time_fallback_succeeds_safely", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xD9)
		activeRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "latest/active.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("active")}})
		if err != nil {
			t.Fatal(err)
		}
		oldRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 2, ToTxNum: 2, Path: "latest/retired.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("retired")}})
		if err != nil {
			t.Fatal(err)
		}
		obsHist, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 3, ToTxNum: 3, Path: "latest/obs-hist.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("obs-hist")}})
		if err != nil {
			t.Fatal(err)
		}
		obsEv, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 4, ToTxNum: 4, Path: "latest/obs-ev.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("obs-ev")}})
		if err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, 4, []SegmentRef{activeRef})
		m.Retired = []SegmentRef{oldRef, obsHist, obsEv}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		testForceNoChangeTime.Store(true)
		defer testForceNoChangeTime.Store(false)

		if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{{history: obsHist}}, nil, syncSnapshotDir); err != nil {
			t.Fatalf("history compaction cleanup under no-ctime fallback: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, obsHist.Path)); !os.IsNotExist(err) {
			t.Fatalf("expected obsHist removed under no-ctime fallback, stat err = %v", err)
		}
		if _, err := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{obsEv}, nil, nil, syncSnapshotDir); err != nil {
			t.Fatalf("event-log compaction cleanup under no-ctime fallback: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, obsEv.Path)); !os.IsNotExist(err) {
			t.Fatalf("expected obsEv removed under no-ctime fallback, stat err = %v", err)
		}
		res, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(context.Background(), dir, func(context.Context, string, *Manifest) error { return nil }, syncSnapshotDir)
		if err != nil {
			t.Fatalf("pruneRetiredSegmentFiles under no-ctime fallback: %v", err)
		}
		if res.FilesDeleted != 1 {
			t.Fatalf("expected FilesDeleted=1 under no-ctime fallback, got %+v", res)
		}
	})

	t.Run("concurrent_manifest_publication_during_phase1_defers_cleanly", func(t *testing.T) {
		dir := t.TempDir()
		owner := coldBuilderOwner(0xEA)
		activeRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 1, ToTxNum: 1, Path: "latest/active.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("active")}})
		if err != nil {
			t.Fatal(err)
		}
		oldRef, err := WriteLatestSegment(dir, SegmentRef{
			Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest,
			FromTxNum: 2, ToTxNum: 2, Path: "latest/old.json",
		}, []LatestEntry{{Key: owner.AccountID().Bytes(), Value: []byte("old")}})
		if err != nil {
			t.Fatal(err)
		}
		m := NewManifest(1, 2, []SegmentRef{activeRef})
		m.Retired = []SegmentRef{oldRef}
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}

		// Simulate an atomic manifest replacement occurring between pre-read
		// Lstat and os.ReadFile in Phase 1: all three paths must defer cleanly
		// rather than returning a hard cleanup error.
		var republishCount int
		prevHook := testAfterManifestPreStatHook
		testAfterManifestPreStatHook = func(canonRoot string) {
			republishCount++
			m2 := cloneManifest(m)
			m2.Generation = uint64(1 + republishCount)
			_ = PublishManifest(canonRoot, m2)
		}
		defer func() { testAfterManifestPreStatHook = prevHook }()

		if err := deleteObsoleteHistoryCompactionFilesWithSync(dir, []historyCompactionCandidate{{history: oldRef}}, nil, syncSnapshotDir); err != nil {
			t.Fatalf("history compaction cleanup should defer on concurrent manifest publish, got err = %v", err)
		}
		if _, err := deleteObsoleteEventLogCompactionFilesWithSync(dir, []SegmentRef{oldRef}, nil, nil, syncSnapshotDir); err != nil {
			t.Fatalf("event-log compaction cleanup should defer on concurrent manifest publish, got err = %v", err)
		}
		res, err := pruneRetiredSegmentFilesContextWithVerifierAndSync(context.Background(), dir, func(context.Context, string, *Manifest) error { return nil }, syncSnapshotDir)
		if err != nil {
			t.Fatalf("retired prune should defer on concurrent manifest publish, got err = %v", err)
		}
		if !res.DeferredForReaders || res.FilesDeleted != 0 {
			t.Fatalf("retired prune res = %+v, want DeferredForReaders=true FilesDeleted=0", res)
		}
		if republishCount != 3 {
			t.Fatalf("republishCount = %d, want 3", republishCount)
		}
		if _, err := os.Stat(filepath.Join(dir, oldRef.Path)); err != nil {
			t.Fatalf("oldRef should remain intact on deferred cleanup: %v", err)
		}
	})
}
