package freezer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPreparedMergeSurvivesExpirySweepAndRequiresOutput(t *testing.T) {
	dir := t.TempDir()
	f := newV2EpochTestFreezer(t, dir)
	defer f.Close()
	for start := uint64(0); start < 48; start += 16 {
		writeTestV2Epoch(t, f, start, 16, 4, makeEpochFixtureBlocks(start, 16), false)
	}
	ctx := context.Background()
	prepared, ok, err := prepareTransactionIndexMergeContext(ctx, dir, 0, func(path string) {
		f.v2Migrate.Lock()
		defer f.v2Migrate.Unlock()
		f.preparedMergePath = path
	})
	if err != nil || !ok {
		t.Fatalf("prepare: %v %v", ok, err)
	}
	if prepared.left.StartBlock != 16 {
		t.Fatalf("unexpected merge pair: %+v", prepared.left)
	}
	if _, _, _, err := f.ExpireV2Tail(16); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(prepared.result.Path); err != nil {
		t.Fatalf("sweep removed prepared output: %v", err)
	}
	if _, _, err := publishPreparedTransactionIndexMergeContext(ctx, dir, prepared); err == nil {
		t.Fatal("published missing output")
	}
	if err := validateSelectedTransactionIndexStore(dir, f.txIndex); err != nil {
		t.Fatal(err)
	}
}

func pendingFixtureWriter(t *testing.T, f *Freezer, start uint64, before func() error) *V2EpochWriter {
	t.Helper()
	w, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{StartBlock: start, Count: 16, FrameBlocks: 4, CompressionWorkers: 4, TransactionIndexPrefixBits: 8, BeforeTransactionIndexPublish: before})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Abort)
	for i, b := range makeEpochFixtureBlocks(start, 16) {
		if err := w.AppendBlock(start+uint64(i), b.body, b.txInfo, b.stateRoot, b.txHashes); err != nil {
			t.Fatal(err)
		}
	}
	return w
}

func TestStreamingSegmentSyncFailureCleansRenamedFiles(t *testing.T) {
	f := newV2EpochTestFreezer(t, t.TempDir())
	defer f.Close()
	w := pendingFixtureWriter(t, f, 0, nil)
	fault := errors.New("segment directory sync")
	orig := v2SegmentSyncDir
	defer func() { v2SegmentSyncDir = orig }()
	v2SegmentSyncDir = func(string) error { return fault }
	if _, err := w.CommitAndInstall(context.Background()); !errors.Is(err, fault) {
		t.Fatalf("commit: %v", err)
	}
	for _, tw := range []*v2StreamingTableWriter{w.bodies, w.txInfos, w.stateRoots} {
		if _, err := os.Stat(tw.destPath); !os.IsNotExist(err) {
			t.Fatalf("leaked %s: %v", tw.destPath, err)
		}
	}
	v2SegmentSyncDir = orig
	writeTestV2Epoch(t, f, 0, 16, 4, makeEpochFixtureBlocks(0, 16), false)
}

func TestStreamingWorkAccountingAndDictionaryIdentity(t *testing.T) {
	f := newV2EpochTestFreezer(t, t.TempDir())
	defer f.Close()
	corpus := makeEpochFixtureBlocks(16, 64)
	dict, err := TrainV2BodiesDictionary(16, 64, func(n uint64) ([]byte, error) { return corpus[n-16].body, nil })
	if err != nil || len(dict) == 0 {
		t.Fatalf("dict: %v", err)
	}
	if w, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{Count: 16, FrameBlocks: 4, BodiesDict: dict, TransactionIndexPrefixBits: 8}); err == nil {
		w.Abort()
		t.Fatal("accepted dictionary from another segment")
	}
	before := v2Work.snapshot()
	writeTestV2Epoch(t, f, 0, 16, 4, makeEpochFixtureBlocks(0, 16), false)
	after := v2Work.snapshot()
	for field, n := range map[string]int64{"segment/completed": 3, "frame_read/completed_frames": 12, "frame_write/completed_frames": 12, "encode/completed_frames": 12} {
		if delta := after[field] - before[field]; delta != n {
			t.Fatalf("%s delta %d want %d", field, delta, n)
		}
	}
	assertV2WorkIdle(t, after)
	w := pendingFixtureWriter(t, f, 16, nil)
	w.Abort()
	assertV2WorkIdle(t, v2Work.snapshot())
}

func TestRetainedTxManifestDirSyncDebtRetriesWithoutNewExpiry(t *testing.T) {
	dir := t.TempDir()
	f := newV2EpochTestFreezer(t, dir)
	defer f.Close()
	writeTestV2Epoch(t, f, 0, 16, 4, makeEpochFixtureBlocks(0, 16), false)
	orig := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = orig }()
	fault := errors.New("transaction manifest directory sync")
	atomicRenameSyncDir = func(path string) error {
		if filepath.Clean(path) == filepath.Join(dir, transactionIndexDirectoryName) {
			return fault
		}
		return orig(path)
	}
	if _, _, _, err := f.ExpireV2Tail(16); !errors.Is(err, fault) {
		t.Fatalf("expiry: %v", err)
	}
	if f.V2Tail() != 16 || f.TransactionIndexTail() != 0 || !f.HasPendingV2ExpiryCleanup() {
		t.Fatal("missing retry debt or premature adoption")
	}
	atomicRenameSyncDir = orig
	if _, _, _, err := f.ExpireV2Tail(f.V2Tail()); err != nil {
		t.Fatal(err)
	}
	if f.HasPendingV2ExpiryCleanup() || f.TransactionIndexTail() != 16 {
		t.Fatal("did not reconcile lagging tail")
	}
	writeTestV2Epoch(t, f, 16, 16, 4, makeEpochFixtureBlocks(16, 16), false)
}

func TestReconcileReusesInstalledSegmentReaders(t *testing.T) {
	f := newV2EpochTestFreezer(t, t.TempDir())
	defer f.Close()
	writeTestV2Epoch(t, f, 0, 16, 4, makeEpochFixtureBlocks(0, 16), false)
	old := f.v2.segments[v2EpochTableBodies][0]
	fault := errors.New("before index publication")
	w := pendingFixtureWriter(t, f, 16, func() error { return fault })
	if _, err := w.CommitAndInstall(context.Background()); !errors.Is(err, fault) {
		t.Fatalf("commit: %v", err)
	}
	ok, err := f.ReconcileUnresolvedV2Publication(context.Background())
	if err != nil || !ok || f.V2Coverage() != 32 || f.v2.segments[v2EpochTableBodies][0] != old {
		t.Fatalf("incremental reconcile: %v %v", ok, err)
	}
}

func TestClosedTransactionIndexAndCorruptStartupFailClosed(t *testing.T) {
	dir := t.TempDir()
	f := newV2EpochTestFreezer(t, dir)
	writeTestV2Epoch(t, f, 0, 16, 4, makeEpochFixtureBlocks(0, 16), false)
	index := f.txIndex
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.TransactionIndexCandidates([32]byte{}); !errors.Is(err, errClosed) {
		t.Fatalf("closed candidates: %v", err)
	}
	if _, err := f.TransactionIndexCandidatesSince([32]byte{}, 1); !errors.Is(err, errClosed) {
		t.Fatalf("closed candidates since: %v", err)
	}
	if _, err := index.Candidates([32]byte{}); !errors.Is(err, errClosed) {
		t.Fatalf("closed store: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if reopened, err := NewFreezer(dir, "", false, 0, v2EpochTestTables); err == nil {
		reopened.Close()
		t.Fatal("accepted unreadable transaction manifest")
	}
}

func TestStreamingRejectsPayloadDamageAfterRename(t *testing.T) {
	f := newV2EpochTestFreezer(t, t.TempDir())
	defer f.Close()
	var w *V2EpochWriter
	modified := false
	w = pendingFixtureWriter(t, f, 0, func() error {
		file, err := os.OpenFile(w.bodies.destPath, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		defer file.Close()
		var b [1]byte
		off := int64(w.bodies.dataOffset)
		if _, err := file.ReadAt(b[:], off); err != nil {
			return err
		}
		b[0] ^= 0xff
		if _, err := file.WriteAt(b[:], off); err != nil {
			return err
		}
		modified = true
		return file.Sync()
	})
	if _, err := w.CommitAndInstall(context.Background()); !modified || err == nil || f.V2Coverage() != 0 || !f.HasUnresolvedV2Publication() {
		t.Fatalf("damaged payload accepted or fault not reached: modified=%v coverage=%d err=%v", modified, f.V2Coverage(), err)
	}
	if _, err := f.ReconcileUnresolvedV2Publication(context.Background()); err == nil || f.V2Coverage() != 0 {
		t.Fatal("recovery installed a damaged payload")
	}
}
