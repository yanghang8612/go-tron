package vfsfault

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"syscall"
	"testing"

	"github.com/cockroachdb/errors/oserror"
	"github.com/cockroachdb/pebble/vfs"
)

func readAllFile(fs vfs.FS, name string) ([]byte, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

func syncDir(t *testing.T, fs vfs.FS, dir string) {
	t.Helper()
	d, err := fs.OpenDir(dir)
	if err != nil {
		t.Fatalf("OpenDir(%q): %v", dir, err)
	}
	if err := d.Sync(); err != nil {
		d.Close()
		t.Fatalf("Dir.Sync(%q): %v", dir, err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Dir.Close(%q): %v", dir, err)
	}
}

func TestFaultInjectingFS4TierDirectorySyncAndManifestAtomicity(t *testing.T) {
	fs := NewFaultInjectingFS()

	// Seed 4-tier directory layout and sync root + tier dirs.
	tiers := map[string]StorageTier{
		"gtron/chaindata":       TierChainData,
		"gtron/history":         TierHistory,
		"gtron/state-snapshots": TierStateSnapshots,
		"gtron/ancient":         TierAncient,
	}
	for dir, wantTier := range tiers {
		if got := ClassifyTier(dir + "/file.dat"); got != wantTier {
			t.Fatalf("ClassifyTier(%q) = %s, want %s", dir, got, wantTier)
		}
		if err := fs.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", dir, err)
		}
		syncDir(t, fs, dir)
	}

	// 1. Write & File.Sync() a new file WITHOUT syncing parent directory:
	//    must NOT survive DropAllUnsynced across power loss!
	snapSeg := "gtron/state-snapshots/seg-0001.kv"
	f, err := fs.Create(snapSeg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("immutable-cold-segment-v13")); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	crashNoDirSync := fs.CloneCrashImage(DropAllUnsynced, 0)
	if _, err := crashNoDirSync.Stat(snapSeg); !oserror.IsNotExist(err) {
		t.Fatalf("new file survived power cut without parent dir Sync: err=%v", err)
	}
	// Live FS must still see the file untouched!
	if got, err := readAllFile(fs, snapSeg); err != nil || string(got) != "immutable-cold-segment-v13" {
		t.Fatalf("live FS mutated by CloneCrashImage: got=%q err=%v", got, err)
	}

	// Sync parent dir -> segment is now durable.
	syncDir(t, fs, "gtron/state-snapshots")
	crashSynced := fs.CloneCrashImage(DropAllUnsynced, 0)
	if got, err := readAllFile(crashSynced, snapSeg); err != nil || string(got) != "immutable-cold-segment-v13" {
		t.Fatalf("synced file+dir missing after power cut: got=%q err=%v", got, err)
	}

	// 2. Snapshot MANIFEST v4 atomic publish protocol:
	//    Establish durable MANIFEST v1, then write MANIFEST.tmp (v2), test BOTH:
	//      (a) delayed-allocation bug: Rename + Dir.Sync() WITHOUT File.Sync() -> 0-byte MANIFEST!
	//      (b) proper protocol: Write + File.Sync() + Rename -> old v1 before Dir.Sync(), new v2 after Dir.Sync()!
	manifestPath := "gtron/state-snapshots/MANIFEST"
	mf1, err := fs.Create(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mf1.Write([]byte("manifest-v4-epoch-1")); err != nil {
		t.Fatal(err)
	}
	if err := mf1.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = mf1.Close()
	syncDir(t, fs, "gtron/state-snapshots")

	// (a) Write MANIFEST.unflushed without File.Sync, Rename over MANIFEST, and Dir.Sync()
	//     on an isolated branch clone to verify ALICE delayed-allocation anomaly detection.
	branchBad := fs.CloneCrashFaultFS(DropAllUnsynced, 0)
	badTmp, err := branchBad.Create("gtron/state-snapshots/MANIFEST.badtmp")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = badTmp.Write([]byte("manifest-v4-epoch-2-unsynced"))
	// SyncTo returns fullSync=false and MUST NOT provide durability!
	if full, err := badTmp.SyncTo(16); err != nil || full {
		t.Fatalf("SyncTo = (%v, %v), want (false, nil)", full, err)
	}
	_ = badTmp.Close() // Notice: NO badTmp.Sync()!
	if err := branchBad.Rename("gtron/state-snapshots/MANIFEST.badtmp", manifestPath); err != nil {
		t.Fatal(err)
	}
	syncDir(t, branchBad, "gtron/state-snapshots")
	badCrash := branchBad.CloneCrashImage(DropAllUnsynced, 0)
	if got, err := readAllFile(badCrash, manifestPath); err != nil || len(got) != 0 {
		t.Fatalf("expected 0-byte torn manifest when File.Sync omitted before Rename+Dir.Sync, got %q err=%v", got, err)
	}

	// (b) Proper atomic manifest rotation on fs: Create tmp -> Write -> File.Sync -> Rename -> Dir.Sync.
	tmpPath := "gtron/state-snapshots/MANIFEST.tmp"
	mf2, err := fs.Create(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mf2.Write([]byte("manifest-v4-epoch-2")); err != nil {
		t.Fatal(err)
	}
	if err := mf2.SyncData(); err != nil {
		t.Fatal(err)
	}
	_ = mf2.Close()
	if err := fs.Rename(tmpPath, manifestPath); err != nil {
		t.Fatal(err)
	}

	// Before Dir.Sync(): DropAllUnsynced MUST still expose old epoch-1 MANIFEST!
	crashBeforeDirSync := fs.CloneCrashImage(DropAllUnsynced, 0)
	if got, err := readAllFile(crashBeforeDirSync, manifestPath); err != nil || string(got) != "manifest-v4-epoch-1" {
		t.Fatalf("Rename became durable before Dir.Sync: got=%q err=%v", got, err)
	}
	// Every KeepVolatilePrefix(k) before Dir.Sync() must expose EITHER epoch-1 OR epoch-2, never empty/corrupt!
	totalPending := fs.VolatileOpCount()
	for k := 0; k <= totalPending; k++ {
		img := fs.CloneCrashImage(KeepVolatilePrefix(k), 0)
		got, err := readAllFile(img, manifestPath)
		if err != nil {
			t.Fatalf("KeepVolatilePrefix(%d) read MANIFEST failed: %v", k, err)
		}
		if string(got) != "manifest-v4-epoch-1" && string(got) != "manifest-v4-epoch-2" {
			t.Fatalf("KeepVolatilePrefix(%d) produced non-atomic MANIFEST %q", k, got)
		}
	}

	// After Dir.Sync(): epoch-2 is 100% durable and volatile queue is drained.
	syncDir(t, fs, "gtron/state-snapshots")
	if fs.VolatileOpCount() != 0 {
		t.Fatalf("VolatileOpCount after full sync = %d, want 0", fs.VolatileOpCount())
	}
	crashAfterDirSync := fs.CloneCrashImage(DropAllUnsynced, 0)
	if got, err := readAllFile(crashAfterDirSync, manifestPath); err != nil || string(got) != "manifest-v4-epoch-2" {
		t.Fatalf("MANIFEST after Dir.Sync = %q err=%v, want epoch-2", got, err)
	}
}

func TestFaultInjectingFSLiveWritesLinkRemoveCoalesceAndLocks(t *testing.T) {
	fs := NewFaultInjectingFS()
	fs.SetPageCoalesceSize(4096)

	if err := fs.MkdirAll("gtron/ancient/v2", 0o755); err != nil {
		t.Fatal(err)
	}
	syncDir(t, fs, "gtron/ancient/v2")

	// Lock held on running FS must reject duplicate Lock on running FS with EAGAIN,
	// while CloneCrashImage clears ephemeral process locks so recovery can lock cleanly!
	lk, err := fs.Lock("gtron/ancient/v2/LOCK")
	if err != nil {
		t.Fatalf("initial Lock: %v", err)
	}
	defer lk.Close()
	if _, err := fs.Lock("gtron/ancient/v2/LOCK"); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("duplicate Lock on live FS = %v, want EAGAIN", err)
	}

	// Three small contiguous writes inside one 4KiB page coalesce into 1 OpFileWrite.
	seg, err := fs.Create("gtron/ancient/v2/bodies-0000.dat")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = seg.Write([]byte("frame-0:"))
	_, _ = seg.Write([]byte("frame-1:"))
	_, _ = seg.Write([]byte("frame-2"))
	// Plus one random-access header patch via WriteAt.
	_, _ = seg.WriteAt([]byte("FRAME"), 0)
	_ = seg.Close()

	ops := fs.VolatileOps()
	writeOps := 0
	for _, op := range ops {
		if op.Kind == OpFileWrite && op.Path == "gtron/ancient/v2/bodies-0000.dat" {
			writeOps++
		}
	}
	if writeOps != 2 { // 1 coalesced sequential append + 1 WriteAt(0)
		t.Fatalf("coalesced writeOps = %d, want 2", writeOps)
	}

	// Hard-link + Remove semantics across power cut.
	if err := fs.Link("gtron/ancient/v2/bodies-0000.dat", "gtron/ancient/v2/bodies-0000.link"); err != nil {
		t.Fatal(err)
	}
	fOpen, err := fs.OpenReadWrite("gtron/ancient/v2/bodies-0000.link")
	if err != nil {
		t.Fatal(err)
	}
	if err := fOpen.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = fOpen.Close()
	syncDir(t, fs, "gtron/ancient/v2")

	// Remove original without syncing directory: crash image still retains BOTH links!
	if err := fs.Remove("gtron/ancient/v2/bodies-0000.dat"); err != nil {
		t.Fatal(err)
	}
	crashImg := fs.CloneCrashImage(DropAllUnsynced, 0)
	for _, p := range []string{"gtron/ancient/v2/bodies-0000.dat", "gtron/ancient/v2/bodies-0000.link"} {
		got, err := readAllFile(crashImg, p)
		if err != nil || string(got) != "FRAME-0:frame-1:frame-2" {
			t.Fatalf("crashImg read %q = %q err=%v", p, got, err)
		}
	}
	// Rebooted crash image allows acquiring LOCK while live FS still holds its lock!
	crashLock, err := crashImg.Lock("gtron/ancient/v2/LOCK")
	if err != nil {
		t.Fatalf("Lock on crashImg failed: %v", err)
	}
	_ = crashLock.Close()
	if _, err := fs.Lock("gtron/ancient/v2/LOCK"); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("live FS lock disturbed by crashImg lock: %v", err)
	}
}

func TestFaultInjectingFSDualPebblePowerLossModes(t *testing.T) {
	fs := NewFaultInjectingFS()

	hot, err := OpenPebbleStore(fs, "gtron/chaindata")
	if err != nil {
		t.Fatalf("open hot Pebble: %v", err)
	}
	defer hot.Close()

	hist, err := OpenPebbleStore(fs, "gtron/history")
	if err != nil {
		t.Fatalf("open history Pebble: %v", err)
	}
	defer hist.Close()

	// Step 1: Write durable baseline cut #1 to both history and hot, and sync both.
	if err := hist.Put([]byte("h/cut1"), []byte("hist-durable-1")); err != nil {
		t.Fatal(err)
	}
	if err := hist.SyncKeyValue(); err != nil {
		t.Fatal(err)
	}
	if err := hot.Put([]byte("c/head"), []byte("block-1")); err != nil {
		t.Fatal(err)
	}
	if err := hot.SyncKeyValue(); err != nil {
		t.Fatal(err)
	}

	// Step 2: Simulate DirectHistoryStore inter-tier window:
	//   - history writes cut #2 AND calls SyncKeyValue() (durable!)
	//   - hot writes 3 NoSync batches (cut #2, #3, #4) sitting in volatile WAL!
	if err := hist.Put([]byte("h/cut2"), []byte("hist-durable-2")); err != nil {
		t.Fatal(err)
	}
	if err := hist.SyncKeyValue(); err != nil {
		t.Fatal(err)
	}
	for n := 2; n <= 4; n++ {
		b := hot.NewBatch()
		_ = b.Put([]byte("c/head"), []byte(fmt.Sprintf("block-%d", n)))
		_ = b.Put([]byte(fmt.Sprintf("c/body/%d", n)), bytes.Repeat([]byte{byte(n)}, 128))
		if err := b.Write(); err != nil {
			t.Fatal(err)
		}
		b.Close()
	}

	// Verify tier metrics captured writes and syncs across chaindata & history.
	hotStats := fs.TierStats(TierChainData)
	histStats := fs.TierStats(TierHistory)
	if hotStats.Writes == 0 || hotStats.PendingVolatileOps == 0 || histStats.FileSyncs < 2 {
		t.Fatalf("unexpected tier stats: hot=%+v hist=%+v", hotStats, histStats)
	}

	// A. DropAllUnsynced: history has cut2 (synced!), hot recovers cleanly to block-1!
	{
		img := fs.CloneCrashImage(DropAllUnsynced, 0)
		recHot, err := OpenPebbleStore(img, "gtron/chaindata")
		if err != nil {
			t.Fatalf("reopen hot after DropAllUnsynced: %v", err)
		}
		recHist, err := OpenPebbleStore(img, "gtron/history")
		if err != nil {
			recHot.Close()
			t.Fatalf("reopen history after DropAllUnsynced: %v", err)
		}
		gotHead, err := recHot.Get([]byte("c/head"))
		if err != nil || string(gotHead) != "block-1" {
			t.Fatalf("DropAllUnsynced hot head = %q err=%v, want block-1", gotHead, err)
		}
		gotHist2, err := recHist.Get([]byte("h/cut2"))
		if err != nil || string(gotHist2) != "hist-durable-2" {
			t.Fatalf("DropAllUnsynced synced history row lost: %q err=%v", gotHist2, err)
		}
		_ = recHist.Close()
		_ = recHot.Close()
	}

	// B. KeepVolatilePrefix(k) for every k in 0..VolatileOpCount():
	//    hot must recover cleanly to monotonic atomic batch states block-1..block-4!
	pending := fs.VolatileOpCount()
	lastSeenBlock := 1
	for k := 0; k <= pending; k++ {
		img := fs.CloneCrashImage(KeepVolatilePrefix(k), 0)
		recHot, err := OpenPebbleStore(img, "gtron/chaindata")
		if err != nil {
			t.Fatalf("reopen hot KeepVolatilePrefix(%d): %v", k, err)
		}
		gotHead, err := recHot.Get([]byte("c/head"))
		if err != nil {
			recHot.Close()
			t.Fatalf("Get c/head KeepVolatilePrefix(%d): %v", k, err)
		}
		var num int
		if _, scanErr := fmt.Sscanf(string(gotHead), "block-%d", &num); scanErr != nil {
			recHot.Close()
			t.Fatalf("parse c/head %q: %v", gotHead, scanErr)
		}
		if num < lastSeenBlock || num > 4 {
			recHot.Close()
			t.Fatalf("KeepVolatilePrefix(%d) non-monotonic head %d (prev %d)", k, num, lastSeenBlock)
		}
		if num >= 2 {
			// Atomic Pebble batch invariant: if c/head == block-N, c/body/N MUST also exist!
			body, err := recHot.Get([]byte(fmt.Sprintf("c/body/%d", num)))
			if err != nil || len(body) != 128 {
				recHot.Close()
				t.Fatalf("KeepVolatilePrefix(%d) torn Pebble batch at block-%d: err=%v len=%d", k, num, err, len(body))
			}
		}
		lastSeenBlock = num
		_ = recHot.Close()
	}
	if lastSeenBlock != 4 {
		t.Fatalf("full volatile prefix did not reach block-4 (reached %d)", lastSeenBlock)
	}

	// C. RandomUnsyncedSubset(rng) across 25 seeds: every crash image must open
	//    cleanly in both chaindata/ and history/ with atomic batch consistency!
	for seed := int64(1); seed <= 25; seed++ {
		rng := rand.New(rand.NewSource(seed * 7919))
		img := fs.CloneCrashImage(RandomUnsyncedSubset(rng), seed)
		recHot, err := OpenPebbleStore(img, "gtron/chaindata")
		if err != nil {
			t.Fatalf("RandomUnsyncedSubset(seed=%d) reopen hot: %v", seed, err)
		}
		recHist, err := OpenPebbleStore(img, "gtron/history")
		if err != nil {
			recHot.Close()
			t.Fatalf("RandomUnsyncedSubset(seed=%d) reopen history: %v", seed, err)
		}
		gotHead, err := recHot.Get([]byte("c/head"))
		if err != nil {
			recHist.Close()
			recHot.Close()
			t.Fatalf("RandomUnsyncedSubset(seed=%d) read head: %v", seed, err)
		}
		var num int
		if _, err := fmt.Sscanf(string(gotHead), "block-%d", &num); err != nil || num < 1 || num > 4 {
			recHist.Close()
			recHot.Close()
			t.Fatalf("RandomUnsyncedSubset(seed=%d) invalid head %q", seed, gotHead)
		}
		if num >= 2 {
			if _, err := recHot.Get([]byte(fmt.Sprintf("c/body/%d", num))); err != nil {
				recHist.Close()
				recHot.Close()
				t.Fatalf("RandomUnsyncedSubset(seed=%d) missing body for head %d: %v", seed, num, err)
			}
		}
		_ = recHist.Close()
		_ = recHot.Close()
	}

	// Running hot DB on live fs must still read block-4 without any side effect!
	liveHead, err := hot.Get([]byte("c/head"))
	if err != nil || string(liveHead) != "block-4" {
		t.Fatalf("live hot DB corrupted after crash simulations: %q err=%v", liveHead, err)
	}
}

func TestFaultInjectingFSCrossDirRenameOverlayFaultRuleAndObserver(t *testing.T) {
	src := vfs.NewMem()
	if err := src.MkdirAll("gtron/state-snapshots", 0o755); err != nil {
		t.Fatal(err)
	}
	f0, err := src.Create("gtron/state-snapshots/seed.manifest")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f0.Write([]byte("seeded-v4"))
	_ = f0.Sync()
	_ = f0.Close()

	fs, err := NewOverlayFromFS(src, "gtron")
	if err != nil {
		t.Fatalf("NewOverlayFromFS: %v", err)
	}
	if err := fs.MkdirAll("gtron/staging", 0o755); err != nil {
		t.Fatal(err)
	}
	syncDir(t, fs, "gtron/staging")

	// Verify seeded file is already durable across DropAllUnsynced.
	img0 := fs.CloneCrashImage(DropAllUnsynced, 0)
	if got, err := readAllFile(img0, "gtron/state-snapshots/seed.manifest"); err != nil || string(got) != "seeded-v4" {
		t.Fatalf("overlay seeded file missing: %q err=%v", got, err)
	}

	// Cross-directory Rename: sync only destination dir -> destination durable,
	// source not yet durably unlinked until source dir is synced.
	tmp, err := fs.Create("gtron/staging/next.seg")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = tmp.Write([]byte("seg-payload"))
	_ = tmp.Sync()
	_ = tmp.Close()
	syncDir(t, fs, "gtron/staging")

	if err := fs.Rename("gtron/staging/next.seg", "gtron/state-snapshots/next.seg"); err != nil {
		t.Fatal(err)
	}
	syncDir(t, fs, "gtron/state-snapshots")
	partialCrash := fs.CloneCrashImage(DropAllUnsynced, 0)
	if got, err := readAllFile(partialCrash, "gtron/state-snapshots/next.seg"); err != nil || string(got) != "seg-payload" {
		t.Fatalf("dst synced cross-dir rename missing at dst: %q err=%v", got, err)
	}
	if _, err := partialCrash.Stat("gtron/staging/next.seg"); err != nil {
		t.Fatalf("unsynced src dir lost entry prematurely: %v", err)
	}
	syncDir(t, fs, "gtron/staging")
	fullCrash := fs.CloneCrashImage(DropAllUnsynced, 0)
	if _, err := fullCrash.Stat("gtron/staging/next.seg"); !oserror.IsNotExist(err) {
		t.Fatalf("synced src dir retained unlinked entry: %v", err)
	}

	// ReuseForWrite & RemoveAll & GetDiskUsage.
	reused, err := fs.ReuseForWrite("gtron/state-snapshots/next.seg", "gtron/state-snapshots/reused.seg")
	if err != nil {
		t.Fatalf("ReuseForWrite: %v", err)
	}
	_, _ = reused.Write([]byte("SEG"))
	_ = reused.Sync()
	_ = reused.Close()
	if got, err := readAllFile(fs, "gtron/state-snapshots/reused.seg"); err != nil || string(got) != "SEG-payload" {
		t.Fatalf("ReuseForWrite content = %q err=%v", got, err)
	}
	usage, err := fs.GetDiskUsage("gtron")
	if err != nil || usage.UsedBytes == 0 || usage.AvailBytes == 0 {
		t.Fatalf("GetDiskUsage = %+v err=%v", usage, err)
	}
	if err := fs.RemoveAll("gtron/staging"); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}

	// Observer can safely invoke CloneCrashImage inside callback without deadlock,
	// and SetFaultRule injects deterministic errors.
	var observedSnapshots int
	fs.SetObserver(func(ev OpEvent) {
		if ev.Kind == OpFileSync && ev.Tier == TierStateSnapshots {
			_ = fs.CloneCrashImage(DropAllUnsynced, 0)
			observedSnapshots++
		}
	})
	obsFile, err := fs.Create("gtron/state-snapshots/obs.dat")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = obsFile.Write([]byte("ok"))
	if err := obsFile.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = obsFile.Close()
	fs.SetObserver(nil)
	if observedSnapshots != 1 {
		t.Fatalf("observedSnapshots = %d, want 1", observedSnapshots)
	}

	injectedErr := errors.New("injected ENOSPC")
	fs.SetFaultRule(func(ev OpEvent) error {
		if ev.Kind == OpFileWrite && ev.Tier == TierAncient {
			return injectedErr
		}
		return nil
	})
	_ = fs.MkdirAll("gtron/ancient", 0o755)
	af, err := fs.Create("gtron/ancient/fail.dat")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := af.Write([]byte("boom")); !errors.Is(err, injectedErr) {
		t.Fatalf("expected injected fault error, got %v", err)
	}
	_ = af.Close()
	fs.SetFaultRule(nil)
}

func TestConcurrentOpenReadWriteSharesCreatedInode(t *testing.T) {
	fs := NewFaultInjectingFS()
	const workers = 32
	for round := 0; round < 10; round++ {
		name := fmt.Sprintf("shared-%d", round)
		start := make(chan struct{})
		results := make(chan *faultInode, workers)
		for range workers {
			go func() {
				<-start
				f, err := fs.OpenReadWrite(name)
				if err != nil {
					t.Error(err)
					results <- nil
					return
				}
				ino := f.(*faultFile).ino
				if err := f.Close(); err != nil {
					t.Error(err)
				}
				results <- ino
			}()
		}
		close(start)
		first := <-results
		for i := 1; i < workers; i++ {
			if ino := <-results; ino == nil || ino != first {
				t.Errorf("open created distinct inodes %p and %p", first, ino)
			}
		}
	}
}

func TestVolatileWALSkipsSyncFaultsOnlyForLogs(t *testing.T) {
	fs := NewFaultInjectingFS()
	if err := fs.MkdirAll("db", 0755); err != nil {
		t.Fatal(err)
	}
	wal, err := fs.Create("db/000001.log")
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	table, err := fs.Create("db/000002.sst")
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	fs.SetFaultRule(func(ev OpEvent) error {
		if ev.Kind == OpFileSync || ev.Kind == OpFileSyncData {
			return syscall.EIO
		}
		return nil
	})
	fs.beginVolatileWALFlush("db")
	if err := wal.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := wal.SyncData(); err != nil {
		t.Fatal(err)
	}
	if err := table.Sync(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("table sync %v", err)
	}
	fs.endVolatileWALFlush("db")
	if err := wal.Sync(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("WAL sync %v", err)
	}
	if err := wal.SyncData(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("WAL sync data %v", err)
	}
}
