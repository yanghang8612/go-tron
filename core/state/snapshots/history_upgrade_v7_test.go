package snapshots

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// seedClusterableV6History creates realistic repetitive multi-version contract
// storage + account history where key-clustering yields major disk savings.
func seedClusterableV6History(t *testing.T, db ethdb.KeyValueStore, startBlk, startTx uint64, blocks, keysPerBlock int) (uint64, uint64, []*rawdb.StateDomainChange) {
	t.Helper()
	var rows []*rawdb.StateDomainChange
	blk := startBlk
	tx := startTx
	// Reuse 40 hot keys across all blocks so key-clustering compresses heavily.
	t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "2")
	const hotPool = 40
	for b := 0; b < blocks; b++ {
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], blk)
		beginTx := tx
		blockRows := make([]*rawdb.StateDomainChange, 0, keysPerBlock)
		for k := 0; k < keysPerBlock; k++ {
			id := (b*keysPerBlock + k) % hotPool
			owner := makeV7TestAddress(uint64(id))
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], uint64(id%10))
			val := make([]byte, 32)
			binary.BigEndian.PutUint64(val[0:8], uint64(id))
			binary.BigEndian.PutUint64(val[24:32], uint64(b*10+k))
			c := &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        uint64(k + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractStorage,
				Key:        slot[:],
				PrevExists: true,
				Prev:       val,
			}
			blockRows = append(blockRows, c)
			rows = append(rows, c)
			if k%2 == 1 {
				tx++
			}
		}
		endTx := tx
		if endTx < beginTx {
			endTx = beginTx
		}
		if err := rawdb.WriteStateTxRange(db, blk, bhash, beginTx, endTx); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, blockRows); err != nil {
			t.Fatal(err)
		}
		blk++
		tx = endTx + 1
	}
	return startTx, tx - 1, rows
}

func TestUpgradeHistoryV7_DryRunUpgradeBitExactAndIdempotent(t *testing.T) {
	ctx := context.Background()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	// Create 2 segments of different sizes: seg1 smaller (self-indexed V6+V12),
	// seg2 larger (V6+V12 with .idx) to verify largest-first ordering AND .idx cleanup!
	f1, t1, rows1 := seedClusterableV6History(t, db, 1, 10, 60, 8)
	f2, t2, rows2 := seedClusterableV6History(t, db, 61, t1+1, 180, 10)

	SetOmitV12HistoryIndex(true)
	refs1, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, f1, t1, cfg.HistoryPath(f1, t1))
	if err != nil {
		t.Fatalf("build seg1: %v", err)
	}
	SetOmitV12HistoryIndex(false)
	refs2, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, f2, t2, cfg.HistoryPath(f2, t2))
	if err != nil {
		t.Fatalf("build seg2: %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(f1, t1, refs1); err != nil {
		t.Fatalf("integrate seg1: %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(f2, t2, refs2); err != nil {
		t.Fatalf("integrate seg2: %v", err)
	}

	// Capture pre-upgrade digests for both segments.
	preManifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	preDigests := make(map[uint64][32]byte)
	var oldPaths []string
	for _, c := range historyCompactionCandidates(preManifest, cfg) {
		oldPaths = append(oldPaths, c.history.Path)
		for _, comp := range c.companions {
			oldPaths = append(oldPaths, comp.Path)
		}
		accRef, _ := historyCompactionCompanion(c, SegmentAccessor)
		idxRef, _ := historyCompactionCompanion(c, SegmentInverted)
		src, err := validateAndReadStateDomainChangeBinaryCompactionSource(ctx, dir, c.history, idxRef, accRef)
		if err != nil {
			t.Fatalf("pre source: %v", err)
		}
		dig, err := offlineHistoryRepairRangeDigest(ctx, dir, []stateDomainChangeBinaryCompactionSource{src}, c.history.FromTxNum, c.history.ToTxNum)
		if err != nil {
			t.Fatalf("pre digest: %v", err)
		}
		preDigests[c.history.FromTxNum] = dig
	}

	// 1. Dry-run reports exact inventory without modifying files or manifest.
	dry, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{DryRun: true})
	if err != nil {
		t.Fatalf("UpgradeHistoryV7Context(dry-run): %v", err)
	}
	if dry.TotalSegments != 2 || dry.EligibleV6 != 2 || dry.AlreadyV7 != 0 || dry.Upgraded != 0 || dry.BytesBefore == 0 {
		t.Fatalf("unexpected dry-run result: %+v", dry)
	}

	// 2. Real upgrade (1 worker so progress order strictly reflects largest-first!).
	var upgradeOrder []uint64
	res, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{
		Workers:           1,
		MinSavingsPercent: 1,
		OnProgress: func(p HistoryV7UpgradeProgress) {
			upgradeOrder = append(upgradeOrder, p.FromTxNum)
		},
	})
	if err != nil {
		t.Fatalf("UpgradeHistoryV7Context(apply): %v", err)
	}
	if res.Upgraded != 2 || res.Skipped != 0 || res.RemainingEligible != 0 || res.BytesSaved <= 0 {
		t.Fatalf("unexpected upgrade result: %+v", res)
	}
	if len(upgradeOrder) != 2 || upgradeOrder[0] != f2 || upgradeOrder[1] != f1 {
		t.Fatalf("expected largest-first order [%d, %d], got %v", f2, f1, upgradeOrder)
	}

	// 3. Old files reclaimed from disk.
	for _, rel := range oldPaths {
		if _, err := os.Stat(filepath.Join(dir, rel)); !os.IsNotExist(err) {
			t.Fatalf("expected obsolete file %q reclaimed, stat err=%v", rel, err)
		}
	}

	// 4. Post-upgrade manifest verification + bit-exact parity.
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
		t.Fatalf("VerifyManifestFiles after V7 upgrade: %v", err)
	}
	postManifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range historyCompactionCandidates(postManifest, cfg) {
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		_, hasIdx := historyCompactionCompanion(c, SegmentInverted)
		if !okAcc || !accRef.SelfIndexed || hasIdx {
			t.Fatalf("expected self-indexed V7+V13 pair without .idx, got acc=%v selfIdx=%v hasIdx=%v", okAcc, accRef.SelfIndexed, hasIdx)
		}
		src, err := validateAndReadStateDomainChangeBinaryCompactionSource(ctx, dir, c.history, SegmentRef{}, accRef)
		if err != nil {
			t.Fatalf("post source: %v", err)
		}
		dig, err := offlineHistoryRepairRangeDigest(ctx, dir, []stateDomainChangeBinaryCompactionSource{src}, c.history.FromTxNum, c.history.ToTxNum)
		if err != nil {
			t.Fatalf("post digest: %v", err)
		}
		if dig != preDigests[c.history.FromTxNum] {
			t.Fatalf("post-upgrade digest mismatch for range [%d,%d]: got %x want %x", c.history.FromTxNum, c.history.ToTxNum, dig, preDigests[c.history.FromTxNum])
		}
		got, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, c.history)
		if err != nil {
			t.Fatalf("read upgraded V7: %v", err)
		}
		if c.history.FromTxNum == f1 {
			assertStateDomainChangesSemanticEqual(t, got, rows1)
		} else {
			assertStateDomainChangesSemanticEqual(t, got, rows2)
		}
	}

	// 5. Idempotency check.
	again, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{MinSavingsPercent: 1})
	if err != nil {
		t.Fatalf("idempotent re-run: %v", err)
	}
	if again.AlreadyV7 != 2 || again.EligibleV6 != 0 || again.Upgraded != 0 {
		t.Fatalf("expected idempotent no-op, got %+v", again)
	}
}

func TestUpgradeHistoryV7_ProofRangeDeferAndConcurrentSourceChange(t *testing.T) {
	ctx := context.Background()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	f1, t1, _ := seedClusterableV6History(t, db, 1, 10, 80, 8)
	SetOmitV12HistoryIndex(true)
	defer SetOmitV12HistoryIndex(false)
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, f1, t1, cfg.HistoryPath(f1, t1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(f1, t1, refs); err != nil {
		t.Fatal(err)
	}

	// 1. Active proof range causes clean deferral (NOT permanent skip).
	releaseProof, claimed, err := claimHistoryProofRange(dir, f1, t1, false)
	if err != nil || !claimed {
		t.Fatalf("claimHistoryProofRange: claimed=%v err=%v", claimed, err)
	}
	resDef, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{Workers: 1, MinSavingsPercent: 1})
	releaseProof()
	if err != nil {
		t.Fatalf("upgrade while proof active: %v", err)
	}
	if resDef.Upgraded != 0 || resDef.Deferred != 1 || resDef.Skipped != 0 || len(resDef.SkippedPaths) != 0 {
		t.Fatalf("expected clean deferral, got %+v", resDef)
	}

	// 2. Concurrent source change mid-install rolls back newly installed files cleanly!
	prevHook := testAfterHistoryV7InstallHook
	defer func() { testAfterHistoryV7InstallHook = prevHook }()
	hookFired := false
	testAfterHistoryV7InstallHook = func(d string) {
		if hookFired {
			return
		}
		hookFired = true
		// Mutate manifest generation with a replacement segment on the same range
		// (different checksum) so manifestHasExactActiveRefs returns false.
		m, loadErr := LoadProductionManifest(d)
		if loadErr != nil {
			return
		}
		// Replace checksum slightly via synthetic re-integrate or rewrite manifest directly.
		m.Generation++
		for i := range m.Segments {
			if m.Segments[i].Kind == SegmentHistory {
				sum := sha256.Sum256([]byte("concurrent-replacement"))
				m.Segments[i].Checksum = fmt.Sprintf("sha256:%x", sum)
			}
		}
		_ = PublishManifest(d, m)
	}
	resRace, err := UpgradeHistoryV7Context(ctx, dir, HistoryV7UpgradeOptions{Workers: 1, MinSavingsPercent: 1})
	if err != nil {
		t.Fatalf("upgrade under concurrent source change: %v", err)
	}
	if !hookFired || resRace.Upgraded != 0 || resRace.Skipped != 1 {
		t.Fatalf("expected source-changed skip, hookFired=%v res=%+v", hookFired, resRace)
	}
	// Verify no orphaned V7 .seg files remain in history/.
	entries, err := os.ReadDir(filepath.Join(dir, "history"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		p := filepath.Join("history", e.Name())
		if isStateDomainChangeBinarySegmentPath(p) {
			magic, _, _ := probeHistorySegmentMagic(dir, SegmentRef{Path: p})
			if magic == historyKeyClusteredSegmentMagic {
				t.Fatalf("orphaned V7 segment %q was not reclaimed after source-changed abort", p)
			}
		}
	}
}

func TestUpgradeHistoryV7_IdleRunnerIntegration(t *testing.T) {
	ctx := context.Background()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	f1, t1, _ := seedClusterableV6History(t, db, 1, 10, 80, 8)
	SetOmitV12HistoryIndex(true)
	defer SetOmitV12HistoryIndex(false)
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, f1, t1, cfg.HistoryPath(f1, t1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(dir).Integrate(f1, t1, refs); err != nil {
		t.Fatal(err)
	}

	runner := NewRunner(nil, Config{
		Enabled:          true,
		Dir:              dir,
		HistoryDataset:   SegmentDatasetStateDomainChange,
		CompactMaxSteps:  1, // disable merging so idle turn reaches V7 upgrade
		UpgradeHistoryV7: true,
	})

	// Drain routing builds first (since routing runs before V7 upgrade), then verify V7 upgrade fires.
	upgraded := false
	for pass := 0; pass < 12; pass++ {
		res, err := runner.compactHistory(ctx, false)
		if err != nil {
			t.Fatalf("runner.compactHistory pass %d: %v", pass, err)
		}
		if res.HistoryUpgradedV7 {
			upgraded = true
			if res.HistoryUpgradeV7.Upgraded != 1 || res.HistoryUpgradeV7.BytesSaved <= 0 {
				t.Fatalf("unexpected runner V7 upgrade result: %+v", res.HistoryUpgradeV7)
			}
			break
		}
	}
	if !upgraded {
		t.Fatal("expected Runner.compactHistory to trigger UpgradeHistoryV7")
	}

	// Next idle passes should cover the new V7+V13 segment in routing and settle idle gen.
	for pass := 0; pass < 10; pass++ {
		res, err := runner.compactHistory(ctx, false)
		if err != nil {
			t.Fatalf("post-upgrade runner pass %d: %v", pass, err)
		}
		if !res.RoutingBuilt && !res.HistoryUpgradedV7 && !res.Merged {
			break
		}
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if runner.hasPotentialHistoryV7Upgrade(m, false) {
		t.Fatal("expected hasPotentialHistoryV7Upgrade to settle to false after upgrade")
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{}); err != nil {
		t.Fatalf("VerifyManifestFiles after runner V7 upgrade + routing: %v", err)
	}
}
