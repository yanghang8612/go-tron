package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func sha256RefChecksum(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func TestV1AuditF01_VerificationCacheV2AndPhysicalMagicChecks(t *testing.T) {
	dir := t.TempDir()
	// Legacy v1 verification cache file must be ignored cleanly (no LoadError).
	if err := os.WriteFile(filepath.Join(dir, ".chain-freezer-verification-v1.json"), []byte(`{"version":1,"eventEntries":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cache := NewChainFreezerVerificationCache(dir)
	if cache.LoadError() != nil {
		t.Fatalf("expected legacy v1 cache file to be ignored cleanly, got LoadError=%v", cache.LoadError())
	}
	if chainFreezerVerificationCacheVersion != 2 || chainFreezerVerificationCacheFile != ".chain-freezer-verification-v2.json" {
		t.Fatalf("unexpected cache constants: v=%d file=%s", chainFreezerVerificationCacheVersion, chainFreezerVerificationCacheFile)
	}

	// Event-log V7 file with valid size+SHA256 must still fail metadata/checksum verification.
	if err := os.MkdirAll(filepath.Join(dir, "log"), 0o755); err != nil {
		t.Fatal(err)
	}
	v7Data := append(append([]byte(nil), eventLogMagicV7[:]...), make([]byte, 32)...)
	v7Rel := "log/event-log-1-5.seg"
	if err := os.WriteFile(filepath.Join(dir, v7Rel), v7Data, 0o600); err != nil {
		t.Fatal(err)
	}
	v7Ref := SegmentRef{
		Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
		FromTxNum: 1, ToTxNum: 5, Path: v7Rel,
		Size: uint64(len(v7Data)), Checksum: sha256RefChecksum(v7Data),
	}
	if err := checkSegmentFileMetadataContextWithOpts(context.Background(), dir, v7Ref, true, false); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("expected legacy V7 event-log rejection with archive guidance, got: %v", err)
	}

	// Event-log index V2 file with valid size+SHA256 must still fail metadata/checksum verification.
	idxV2Data := append(append([]byte(nil), eventLogIndexMagic[:]...), make([]byte, 32)...)
	idxV2Rel := "log/event-log-1-5.idx"
	if err := os.WriteFile(filepath.Join(dir, idxV2Rel), idxV2Data, 0o600); err != nil {
		t.Fatal(err)
	}
	idxV2Ref := SegmentRef{
		Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex,
		FromTxNum: 1, ToTxNum: 5, Path: idxV2Rel,
		Size: uint64(len(idxV2Data)), Checksum: sha256RefChecksum(idxV2Data),
	}
	if err := checkSegmentFileMetadataContextWithOpts(context.Background(), dir, idxV2Ref, true, false); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("expected legacy V2 event-log index rejection with archive guidance, got: %v", err)
	}

	// Legacy V6 compressed-block history segment and V12 accessor with valid SHA256 must fail checksum auth.
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
		t.Fatal(err)
	}
	v6Seg := append([]byte("gtcblk01"), make([]byte, 40)...)
	v6SegRel := "history/state-domain-change-1-5.seg"
	if err := os.WriteFile(filepath.Join(dir, v6SegRel), v6Seg, 0o600); err != nil {
		t.Fatal(err)
	}
	v6SegRef := SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: 1, ToTxNum: 5, Path: v6SegRel,
		Size: uint64(len(v6Seg)), Checksum: sha256RefChecksum(v6Seg),
	}
	if err := checkStateDomainChangeBinarySegmentChecksumContext(context.Background(), dir, v6SegRef); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("expected legacy V6 segment rejection, got: %v", err)
	}

	v12Acc := make([]byte, 32)
	copy(v12Acc[:8], stateDomainChangeBinaryAccessorMagic[:])
	binary.BigEndian.PutUint32(v12Acc[8:12], 12)
	v12AccRel := "history/state-domain-change-1-5.kv"
	if err := os.WriteFile(filepath.Join(dir, v12AccRel), v12Acc, 0o600); err != nil {
		t.Fatal(err)
	}
	v12AccRef := SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor,
		FromTxNum: 1, ToTxNum: 5, SelfIndexed: true, Path: v12AccRel,
		Size: uint64(len(v12Acc)), Checksum: sha256RefChecksum(v12Acc),
	}
	if err := checkStateDomainChangeBinaryAccessorChecksumContext(context.Background(), dir, v12AccRef); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("expected legacy V12 accessor rejection, got: %v", err)
	}
}

func TestV1AuditF02_ProductionManifestEnforcesV7V13And1To1EventLog(t *testing.T) {
	// Multi-segment event-log index is rejected by ValidateProduction.
	multiIdx := NewManifest(0, 0, []SegmentRef{
		{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.seg"},
		{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 6, ToTxNum: 10, Path: "log/ev-6-10.seg"},
		{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: 1, ToTxNum: 10, Path: "log/ev-1-10.idx"},
	})
	if err := multiIdx.ValidateProduction(); err == nil {
		t.Fatal("ValidateProduction accepted multi-segment event-log index")
	}

	// Unindexed event-log main remains valid.
	unindexed := NewManifest(0, 0, []SegmentRef{
		{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 5, Path: "log/ev-1-5.seg"},
	})
	if err := unindexed.ValidateProduction(); err != nil {
		t.Fatalf("ValidateProduction rejected unindexed event-log segment: %v", err)
	}

	// Non-SelfIndexed V13 accessor is rejected by ValidateProduction.
	nonSelf := NewManifest(1, 5, []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 5, Path: "history/state-domain-change-1-5.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 5, SelfIndexed: false, Path: "history/state-domain-change-1-5.kv"},
	})
	if err := nonSelf.ValidateProduction(); err == nil {
		t.Fatal("ValidateProduction accepted non-SelfIndexed state-domain-change accessor")
	}
}

func TestV1AuditF05_UnverifiedRetainedEventLogMarkerDefersCleanup(t *testing.T) {
	for _, danglingSymlink := range []bool{false, true} {
		name := "regular_file"
		if danglingSymlink {
			name = "dangling_symlink"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "log"), 0o755); err != nil {
				t.Fatal(err)
			}
			retiredRel := "log/old-v7-1-5.seg"
			retiredAbs := filepath.Join(dir, retiredRel)
			if err := os.WriteFile(retiredAbs, []byte("old-v7-payload"), 0o600); err != nil {
				t.Fatal(err)
			}
			m := NewManifest(0, 0, nil)
			m.Retired = []SegmentRef{{
				Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog,
				FromTxNum: 1, ToTxNum: 5, Path: retiredRel, Size: 14,
				Checksum: sha256RefChecksum([]byte("old-v7-payload")),
			}}
			if err := PublishManifest(dir, m); err != nil {
				t.Fatal(err)
			}
			markerPath := filepath.Join(dir, eventLogV8UnverifiedRetainedFile)
			if danglingSymlink {
				if err := os.Symlink(filepath.Join(dir, "nonexistent-target"), markerPath); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.WriteFile(markerPath, []byte(`{"version":2}`), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			res, err := PruneRetiredSegmentFiles(dir)
			if err != nil {
				t.Fatalf("PruneRetiredSegmentFiles returned error: %v", err)
			}
			if !res.DeferredForStaging || res.FilesDeleted != 0 {
				t.Fatalf("expected retired prune deferred by marker, got %+v", res)
			}
			if _, statErr := os.Stat(retiredAbs); statErr != nil {
				t.Fatalf("retired original was deleted despite marker: %v", statErr)
			}

			_, deferred := retiredMetadataSweepGuard(dir, retiredMetadataOS)
			if deferred != retiredMetadataDeferredMigration {
				t.Fatalf("retiredMetadataSweepGuard = %q, want %q", deferred, retiredMetadataDeferredMigration)
			}
		})
	}
}

func TestV1AuditB1_StrictReceiptExternalizationCoveragePropagatesBadIndex(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	defer db.Close()
	addr := make([]byte, 20)
	addr[19] = 0x42
	topic := common.Hash{0xaa}
	for b := uint64(1); b <= 3; b++ {
		blk, infos := eventLogTestBlock(t, b, []*corepb.TransactionInfo_Log{
			{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte("event-payload")},
		})
		if err := rawdb.WriteBlock(db, blk); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, blk.Number(), infos); err != nil {
			t.Fatal(err)
		}
	}
	evRef, err := BuildEventLogSegmentFromChain(db, dir, "log/ev-1-3.seg", 1, 3)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	idxRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{evRef}, "log/ev-1-3.idx")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegment: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{evRef, idxRef})); err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetEventLogTxHashResolver(NewChainDBEventLogTxHashResolver(db))

	// Valid indexed pair passes strict externalization coverage.
	ok, err := mgr.EventLogRangeCoveredForReceiptExternalization(1, 3)
	if err != nil || !ok {
		t.Fatalf("valid pair strict coverage = (%v, %v), want (true, nil)", ok, err)
	}

	// Remove the referenced V3 index file: ordinary coverage falls back, strict MUST fail!
	if err := os.Remove(filepath.Join(dir, idxRef.Path)); err != nil {
		t.Fatal(err)
	}
	ok, err = mgr.EventLogRangeCoveredForReceiptExternalization(1, 3)
	if err == nil || ok {
		t.Fatalf("strict externalization coverage with missing index = (%v, %v), want (false, non-nil error)", ok, err)
	}

	// Main-only manifest (no declared index) still passes strict coverage.
	mUnindexed := NewManifest(0, 0, []SegmentRef{evRef})
	mUnindexed.Generation = 2
	if err := PublishManifest(dir, mUnindexed); err != nil {
		t.Fatal(err)
	}
	ok, err = mgr.EventLogRangeCoveredForReceiptExternalization(1, 3)
	if err != nil || !ok {
		t.Fatalf("unindexed main-only strict coverage = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestV1AuditB2_PartialTxRangeVerificationTruncatesHistoryDeletion(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	for b := uint64(1); b <= 3; b++ {
		txNum := b * 10
		if err := rawdb.WriteStateTxRange(db, b, common.Hash{byte(b)}, txNum, txNum); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChange(db, &rawdb.StateDomainChange{
			BlockNum: b, Seq: 1, TxNum: txNum, BlockHash: common.Hash{byte(b)},
			FlatDomain: rawdb.StateFlatDomainKVLatest, Domain: kvdomains.SystemDynamicProperty,
			Key: []byte{byte(b)}, PrevExists: true, Prev: []byte("prev"),
		}); err != nil {
			t.Fatal(err)
		}
	}

	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change dataset config")
	}
	stats, err := cfg.PruneHotHistory(db, HotHistoryPruneOptions{
		StartBlock: 1,
		MaxBlocks:  10,
		Decide: func(row rawdb.StateTxRange) (HotHistoryPruneDecision, error) {
			return HotHistoryPruneDecision{DeleteTxRange: true, DeleteHistoryBlock: true}, nil
		},
		VerifyTxRangeDeletes: func(candidates []rawdb.StateTxRange) (int, error) {
			// Only block 1 is verified; block 2 failed verification.
			return 1, nil
		},
	})
	if err != nil {
		t.Fatalf("PruneHotHistory: %v", err)
	}
	if stats.DeletedTxRanges != 1 || stats.DeletedHistoryBlocks != 1 || stats.MaxDeletedHistoryBlock != 1 {
		t.Fatalf("unexpected prune stats after partial verification: %+v", stats)
	}
	// Block 2 and block 3 changesets & tx ranges MUST remain intact.
	for _, b := range []uint64{2, 3} {
		if _, ok, err := rawdb.ReadStateTxRange(db, b); err != nil || !ok {
			t.Fatalf("block %d tx range should survive: ok=%v err=%v", b, ok, err)
		}
		if _, ok, err := rawdb.ReadStateDomainChange(db, b, 1); err != nil || !ok {
			t.Fatalf("block %d changeset should survive: ok=%v err=%v", b, ok, err)
		}
	}
}

func TestDeepReview_ColdH04EnsureManifestDirSyncedAndM08M05(t *testing.T) {
	// 1. COLD H-04: EnsureManifestDirSynced blocks hot-pruning gates after a post-rename
	// syncDir error until directory sync succeeds.
	dir := t.TempDir()
	injected := errors.New("injected post-rename dir sync failure")
	prevHook := testWriteManifestPostRenameSyncHook
	failSync := true
	testWriteManifestPostRenameSyncHook = func(syncTarget string) error {
		if failSync {
			return injected
		}
		return syncSnapshotDir(syncTarget)
	}
	defer func() { testWriteManifestPostRenameSyncHook = prevHook }()

	if err := PublishManifest(dir, NewManifest(1, 2, nil)); !errors.Is(err, injected) {
		t.Fatalf("PublishManifest post-rename sync err = %v, want %v", err, injected)
	}
	if err := EnsureManifestDirSynced(dir); !errors.Is(err, injected) {
		t.Fatalf("EnsureManifestDirSynced while dir sync failing = %v, want %v", err, injected)
	}
	failSync = false
	if err := EnsureManifestDirSynced(dir); err != nil {
		t.Fatalf("EnsureManifestDirSynced after recovery = %v, want nil", err)
	}
	// Subsequent calls must short-circuit without re-invoking the hook.
	failSync = true
	if err := EnsureManifestDirSynced(dir); err != nil {
		t.Fatalf("EnsureManifestDirSynced after already synced = %v, want nil", err)
	}
	testWriteManifestPostRenameSyncHook = prevHook

	// 2. COLD M-08: V13 accessor block reader rejects storedLen > rawLen before allocation.
	h := stateDomainChangeBinaryAccessorV6Header{
		version:    stateDomainChangeBinaryAccessorVersionV13,
		headerSize: stateDomainChangeBinaryAccessorV7HeaderSize,
		keyDataLen: 1024,
	}
	totalSize := historyAccessorFileEnd(h)
	blk := stateDomainChangeBinaryAccessorV6Block{
		keyCount: 1,
		dataOff:  h.headerSize,
		dataLen:  128, // storedLen = 128 > rawLen = 16
		rawLen:   16,
	}
	if _, err := stateDomainChangeBinaryAccessorV6ReadBlock(bytes.NewReader(make([]byte, totalSize)), totalSize, h, blk, 0); err == nil || !strings.Contains(err.Error(), "stored length exceeds raw length") {
		t.Fatalf("expected V13 storedLen > rawLen rejection, got: %v", err)
	}

	// 3. COLD M-05: EventLogCompactionConfig.AuthenticatedFrontier prevents merging
	// an anchored <= frontier segment with an anchored > frontier segment.
	evDir := t.TempDir()
	evDB := rawdb.NewChainDB(rawdb.NewMemoryDatabase(), nil)
	defer evDB.Close()
	addr20 := make([]byte, 20)
	addr20[19] = 0x09
	buildAnchoredPair := func(b uint64) []SegmentRef {
		blk, infos := eventLogTestBlock(t, b, []*corepb.TransactionInfo_Log{
			{Address: addr20, Data: []byte("m05")},
		})
		if err := rawdb.WriteBlock(evDB, blk); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(evDB, blk.Number(), infos); err != nil {
			t.Fatal(err)
		}
		evRef, err := BuildEventLogSegmentFromChain(evDB, evDir, fmt.Sprintf("log/ev-%d-%d.seg", b, b), b, b)
		if err != nil {
			t.Fatal(err)
		}
		idxRef, err := BuildEventLogIndexSegmentFromEventLogSegments(evDir, []SegmentRef{evRef}, fmt.Sprintf("log/ev-%d-%d.idx", b, b))
		if err != nil {
			t.Fatal(err)
		}
		evRef.SourceBlockHash = blk.Hash().Hex()
		return []SegmentRef{evRef, idxRef}
	}
	refs := append(buildAnchoredPair(1), buildAnchoredPair(2)...)
	mEv := NewManifest(0, 0, refs)
	if err := PublishManifest(evDir, mEv); err != nil {
		t.Fatal(err)
	}
	_, okCross, err := selectEventLogCompactionRun(evDir, mEv, EventLogCompactionConfig{
		TargetBlocks:             4,
		MaxSourceSegments:        4,
		MinV5MergeSegments:       2,
		HasAuthenticatedFrontier: true,
		AuthenticatedFrontier:    1, // block 1 authenticated, block 2 ahead of frontier!
	}.withDefaults())
	if err != nil || okCross {
		t.Fatalf("selectEventLogCompactionRun merged across AuthenticatedFrontier=1: ok=%v err=%v", okCross, err)
	}
	_, okWithin, err := selectEventLogCompactionRun(evDir, mEv, EventLogCompactionConfig{
		TargetBlocks:             4,
		MaxSourceSegments:        4,
		MinV5MergeSegments:       2,
		HasAuthenticatedFrontier: true,
		AuthenticatedFrontier:    2,
	}.withDefaults())
	if err != nil || !okWithin {
		t.Fatalf("selectEventLogCompactionRun within AuthenticatedFrontier=2: ok=%v err=%v", okWithin, err)
	}
}
