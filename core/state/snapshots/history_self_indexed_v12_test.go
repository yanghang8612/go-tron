package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func seedSelfIndexedTestHistory(t *testing.T, db ethdb.KeyValueStore, startBlk, startTx uint64, count int) (uint64, uint64, []*rawdb.StateDomainChange) {
	t.Helper()
	t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
	var rows []*rawdb.StateDomainChange
	blk := startBlk
	tx := startTx
	for i := 0; i < count; i++ {
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], blk)
		// Emit 2 changes in the same tx for even blocks, 1 for odd blocks to test multi-row runs + singletons.
		perBlock := 1
		if i%2 == 0 {
			perBlock = 2
		}
		blockRows := make([]*rawdb.StateDomainChange, 0, perBlock)
		for s := 0; s < perBlock; s++ {
			sum := sha256.Sum256([]byte(fmt.Sprintf("self-idx/%d/%d/%d", startBlk, i, s)))
			var owner common.Address
			owner[0] = common.AddressPrefixMainnet
			copy(owner[1:], sum[:20])
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], uint64(i*4+s))
			c := &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  bhash,
				TxNum:      tx,
				Seq:        uint64(s + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractStorage,
				Key:        slot[:],
				PrevExists: true,
				Prev:       []byte{byte(blk), byte(tx), byte(s + 1)},
			}
			blockRows = append(blockRows, c)
			rows = append(rows, c)
		}
		if err := rawdb.WriteStateTxRange(db, blk, bhash, tx, tx); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, blockRows); err != nil {
			t.Fatal(err)
		}
		blk++
		tx += 2
	}
	return startTx, tx - 2, rows
}

func TestHistorySelfIndexedV12_BuildVerifyIterateRestoreAndTamperFailClosed(t *testing.T) {
	ctx := context.Background()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	fromTx, toTx, wantRows := seedSelfIndexedTestHistory(t, db, 1, 10, 60)
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change dataset config")
	}

	dir := t.TempDir()
	SetOmitV12HistoryIndex(true)
	defer SetOmitV12HistoryIndex(false)

	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTx, toTx, cfg.HistoryPath(fromTx, toTx))
	if err != nil {
		t.Fatalf("BuildStateDomainChangeHistorySegmentsFromDB(omit-idx): %v", err)
	}
	if len(refs) != 2 {
		t.Fatalf("expected 2 refs (history + self-indexed accessor), got %d: %+v", len(refs), refs)
	}
	var hRef, aRef SegmentRef
	for _, ref := range refs {
		switch ref.Kind {
		case SegmentHistory:
			hRef = ref
		case SegmentAccessor:
			aRef = ref
		case SegmentInverted:
			t.Fatalf("unexpected SegmentInverted emitted when OmitV12HistoryIndex=true: %+v", ref)
		}
	}
	if !aRef.SelfIndexed {
		t.Fatalf("expected SegmentAccessor.SelfIndexed=true, got false")
	}
	if _, err := os.Stat(filepath.Join(dir, cfg.HistoryIndexPathFor(hRef.Path))); !os.IsNotExist(err) {
		t.Fatalf("expected no .idx file on disk, stat err=%v", err)
	}

	m := NewManifest(fromTx, toTx, refs)
	if err := m.Validate(); err != nil {
		t.Fatalf("Manifest.Validate(self-indexed): %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(fromTx, toTx, refs); err != nil {
		t.Fatalf("Integrate(self-indexed): %v", err)
	}
	loaded, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}

	// Full verification passes without .idx.
	if err := VerifyHistorySegmentCompanionChecksumsContext(ctx, dir, loaded, hRef); err != nil {
		t.Fatalf("VerifyHistorySegmentCompanionChecksumsContext: %v", err)
	}
	if err := VerifyHistorySegmentWithCompanionsContext(ctx, dir, loaded, hRef); err != nil {
		t.Fatalf("VerifyHistorySegmentWithCompanionsContext: %v", err)
	}

	// IterateStateDomainChanges parity (full + subrange).
	gotFull, err := readStateDomainChangeHistoryRange(dir, loaded, hRef, fromTx, toTx)
	if err != nil {
		t.Fatalf("readStateDomainChangeHistoryRange(full): %v", err)
	}
	if len(gotFull) != len(wantRows) {
		t.Fatalf("readStateDomainChangeHistoryRange(full) count=%d, want %d", len(gotFull), len(wantRows))
	}
	for i := range wantRows {
		if gotFull[i].TxNum != wantRows[i].TxNum || gotFull[i].BlockNum != wantRows[i].BlockNum || gotFull[i].Seq != uint64(i+1) || !bytes.Equal(gotFull[i].Prev, wantRows[i].Prev) {
			t.Fatalf("row %d mismatch: got blk=%d tx=%d seq=%d prev=%x, want blk=%d tx=%d seq=%d prev=%x",
				i, gotFull[i].BlockNum, gotFull[i].TxNum, gotFull[i].Seq, gotFull[i].Prev, wantRows[i].BlockNum, wantRows[i].TxNum, i+1, wantRows[i].Prev)
		}
	}

	midFrom, midTo := fromTx+10, toTx-10
	gotSub, err := readStateDomainChangeHistoryRange(dir, loaded, hRef, midFrom, midTo)
	if err != nil {
		t.Fatalf("readStateDomainChangeHistoryRange(sub): %v", err)
	}
	wantSub := 0
	for _, r := range wantRows {
		if r.TxNum >= midFrom && r.TxNum <= midTo {
			wantSub++
		}
	}
	if len(gotSub) != wantSub {
		t.Fatalf("readStateDomainChangeHistoryRange(sub) count=%d, want %d", len(gotSub), wantSub)
	}

	// StateTxRange lookups via Manager without .idx.
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	tr, found, err := mgr.StateTxRangeForBlock(15)
	if err != nil || !found || tr.BlockNum != 15 {
		t.Fatalf("StateTxRangeForBlock(15): found=%v tr=%+v err=%v", found, tr, err)
	}
	var rangeBlocks int
	if err := mgr.IterateStateTxRangesByBlockRangeContext(ctx, 10, 20, func(row *rawdb.StateTxRange) (bool, error) {
		rangeBlocks++
		return true, nil
	}); err != nil || rangeBlocks != 11 {
		t.Fatalf("IterateStateTxRangesByBlockRangeContext(10..20): count=%d err=%v", rangeBlocks, err)
	}

	// RestoreStateDomainHistory into fresh DB.
	restoreDB := rawdb.NewMemoryDatabase()
	defer restoreDB.Close()
	restoreRes, err := mgr.RestoreStateDomainHistory(restoreDB, fromTx, toTx)
	if err != nil {
		t.Fatalf("RestoreStateDomainHistory: %v", err)
	}
	if restoreRes.ChangesRestored != uint64(len(wantRows)) {
		t.Fatalf("RestoreStateDomainHistory changes=%d, want %d", restoreRes.ChangesRestored, len(wantRows))
	}
	for i, r := range wantRows {
		got, found, err := rawdb.ReadStateDomainChange(restoreDB, r.BlockNum, uint64(i+1))
		if err != nil || !found || !bytes.Equal(got.Prev, r.Prev) {
			t.Fatalf("ReadStateDomainChange(blk=%d,seq=%d): found=%v err=%v", r.BlockNum, i+1, found, err)
		}
	}

	// HistoryStagingColdProver authentication + span collection without .idx.
	prover, err := NewHistoryStagingColdProver(dir, loaded)
	if err != nil {
		t.Fatalf("NewHistoryStagingColdProver: %v", err)
	}
	defer prover.Close()
	trio := [3]SegmentRef{hRef, {}, aRef}
	id, err := historyStagingTrioID(trio)
	if err != nil {
		t.Fatalf("historyStagingTrioID(pair): %v", err)
	}
	if err := prover.authenticate(ctx, trio, id); err != nil {
		t.Fatalf("prover.authenticate(self-indexed): %v", err)
	}

	// Fail-closed validation checks:
	// 1. Missing .idx with SelfIndexed=false must fail Manifest.Validate().
	badNoFlag := cloneManifest(loaded)
	for i := range badNoFlag.Segments {
		if badNoFlag.Segments[i].Kind == SegmentAccessor {
			badNoFlag.Segments[i].SelfIndexed = false
		}
	}
	if err := badNoFlag.Validate(); err == nil {
		t.Fatal("expected Manifest.Validate failure when .idx is absent and SelfIndexed=false")
	}

	// 2. SelfIndexed=true on SegmentHistory must fail Manifest.Validate().
	badKind := cloneManifest(loaded)
	for i := range badKind.Segments {
		if badKind.Segments[i].Kind == SegmentHistory {
			badKind.Segments[i].SelfIndexed = true
		}
	}
	if err := badKind.Validate(); err == nil {
		t.Fatal("expected Manifest.Validate failure when SelfIndexed=true on SegmentHistory")
	}
}

func TestHistorySelfIndexedV12_PruneExistingAndCompactMixed(t *testing.T) {
	ctx := context.Background()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	from1, to1, rows1 := seedSelfIndexedTestHistory(t, db, 1, 10, 30)
	from2, to2, rows2 := seedSelfIndexedTestHistory(t, db, 31, to1+1, 30)
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)

	dir := t.TempDir()
	// Build segment 1 with normal .idx (default OmitV12HistoryIndex=false).
	SetOmitV12HistoryIndex(false)
	refs1, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, from1, to1, cfg.HistoryPath(from1, to1))
	if err != nil {
		t.Fatalf("build seg1: %v", err)
	}
	if len(refs1) != 3 {
		t.Fatalf("expected 3 refs for seg1, got %d", len(refs1))
	}
	if _, err := NewAggregator(dir).Integrate(from1, to1, refs1); err != nil {
		t.Fatalf("integrate seg1: %v", err)
	}

	// Dry-run prune reports 1 eligible V12 segment and non-zero reclaimable .idx bytes
	// while keeping IndexBytesFreed == 0 (no disk files deleted on dry-run).
	dry, err := PruneV12IndexesContext(ctx, dir, HistoryV12IndexPruneOptions{DryRun: true})
	if err != nil {
		t.Fatalf("PruneV12IndexesContext(dry-run): %v", err)
	}
	if dry.EligibleV12 != 1 || dry.AlreadySelfIndexed != 0 || dry.IndexBytesReclaimable == 0 || dry.IndexBytesFreed != 0 {
		t.Fatalf("unexpected dry-run result: %+v", dry)
	}

	// Pending migration journal must block pruning cleanly.
	journalPath := filepath.Join(dir, historyReferenceMigrationJournalFile)
	if err := os.WriteFile(journalPath, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := PruneV12IndexesContext(ctx, dir, HistoryV12IndexPruneOptions{}); !errors.Is(err, errPendingHistoryMigrationJournal) {
		t.Fatalf("PruneV12IndexesContext with pending journal err = %v, want errPendingHistoryMigrationJournal", err)
	}
	if err := os.Remove(journalPath); err != nil {
		t.Fatal(err)
	}

	// Active staging proof-range claim must defer transiently (not populate SkippedPaths).
	releaseClaim, claimed, err := TryProtectHistoryStagingProofRange(dir, from1, to1)
	if err != nil || !claimed {
		t.Fatalf("TryProtectHistoryStagingProofRange: claimed=%v err=%v", claimed, err)
	}
	deferred, err := PruneV12IndexesContext(ctx, dir, HistoryV12IndexPruneOptions{})
	releaseClaim()
	if err != nil {
		t.Fatalf("PruneV12IndexesContext(proof-range busy): %v", err)
	}
	if deferred.Pruned != 0 || deferred.Deferred != 1 || deferred.RemainingEligible != 1 || len(deferred.SkippedPaths) != 0 {
		t.Fatalf("unexpected proof-range deferred result: %+v", deferred)
	}

	// Real prune drops seg1 .idx and reclaims disk file while preserving data.
	var oldIdxPath string
	for _, r := range refs1 {
		if r.Kind == SegmentInverted {
			oldIdxPath = r.Path
		}
	}
	pruned, err := PruneV12IndexesContext(ctx, dir, HistoryV12IndexPruneOptions{})
	if err != nil {
		t.Fatalf("PruneV12IndexesContext: %v", err)
	}
	if pruned.Pruned != 1 || pruned.RemainingEligible != 0 || pruned.IndexBytesReclaimable == 0 || pruned.IndexBytesFreed != pruned.IndexBytesReclaimable {
		t.Fatalf("unexpected prune result: %+v", pruned)
	}
	if _, err := os.Stat(filepath.Join(dir, oldIdxPath)); !os.IsNotExist(err) {
		t.Fatalf("expected old .idx %q to be deleted, stat err=%v", oldIdxPath, err)
	}

	// Idempotent second prune run is a no-op.
	again, err := PruneV12IndexesContext(ctx, dir, HistoryV12IndexPruneOptions{})
	if err != nil {
		t.Fatalf("PruneV12IndexesContext(second): %v", err)
	}
	if again.EligibleV12 != 0 || again.AlreadySelfIndexed != 1 || again.Pruned != 0 {
		t.Fatalf("unexpected idempotent prune result: %+v", again)
	}

	// Add segment 2 WITH .idx, then run Stage-2 compaction with OmitV12HistoryIndex=true
	// to verify mixed (self-indexed + .idx-present) compaction retires old .idx cleanly.
	refs2, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, from2, to2, cfg.HistoryPath(from2, to2))
	if err != nil {
		t.Fatalf("build seg2: %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(from2, to2, refs2); err != nil {
		t.Fatalf("integrate seg2: %v", err)
	}

	SetOmitV12HistoryIndex(true)
	defer SetOmitV12HistoryIndex(false)
	compRes, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps: 4,
	})
	if err != nil {
		t.Fatalf("CompactHistorySegmentsContext(mixed): %v", err)
	}
	if !compRes.Merged {
		t.Fatalf("expected mixed segments to compact, got %+v", compRes)
	}

	finalM, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest(final): %v", err)
	}
	var segCount, accCount, idxCount int
	var mergedHistory SegmentRef
	for _, r := range finalM.Segments {
		switch r.Kind {
		case SegmentHistory:
			segCount++
			mergedHistory = r
		case SegmentAccessor:
			accCount++
			if !r.SelfIndexed {
				t.Fatalf("expected merged accessor SelfIndexed=true")
			}
		case SegmentInverted:
			idxCount++
		}
	}
	if segCount != 1 || accCount != 1 || idxCount != 0 {
		t.Fatalf("expected 1 history + 1 self-indexed accessor + 0 inverted, got seg=%d acc=%d idx=%d", segCount, accCount, idxCount)
	}

	// Verify all rows across merged [from1..to2] are intact.
	mergedRows, err := readStateDomainChangeHistoryRange(dir, finalM, mergedHistory, from1, to2)
	if err != nil {
		t.Fatalf("readStateDomainChangeHistoryRange(merged): %v", err)
	}
	if len(mergedRows) != len(rows1)+len(rows2) {
		t.Fatalf("merged row count=%d, want %d", len(mergedRows), len(rows1)+len(rows2))
	}

	// Verify rollback restoration: RestoreV12IndexesContext reconstructs canonical
	// V7 .idx directly from GTTRUN11 + GTOFFS09 and republishes a complete 3-file trio.
	restoreDry, err := RestoreV12IndexesContext(ctx, dir, HistoryV12IndexRestoreOptions{DryRun: true})
	if err != nil {
		t.Fatalf("RestoreV12IndexesContext(dry-run): %v", err)
	}
	if restoreDry.EligibleSelfIndexed != 1 || restoreDry.AlreadyIndexed != 0 {
		t.Fatalf("unexpected restore dry-run: %+v", restoreDry)
	}
	restored, err := RestoreV12IndexesContext(ctx, dir, HistoryV12IndexRestoreOptions{})
	if err != nil {
		t.Fatalf("RestoreV12IndexesContext: %v", err)
	}
	if restored.Restored != 1 || restored.RemainingEligible != 0 || restored.IndexBytesWritten == 0 {
		t.Fatalf("unexpected restore result: %+v", restored)
	}
	restoredM, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest(restored): %v", err)
	}
	var rSeg, rAcc, rIdx int
	var restoredHistory SegmentRef
	for _, r := range restoredM.Segments {
		switch r.Kind {
		case SegmentHistory:
			rSeg++
			restoredHistory = r
		case SegmentAccessor:
			rAcc++
			if r.SelfIndexed {
				t.Fatalf("expected restored accessor SelfIndexed=false")
			}
		case SegmentInverted:
			rIdx++
		}
	}
	if rSeg != 1 || rAcc != 1 || rIdx != 1 {
		t.Fatalf("expected restored complete 3-file trio, got seg=%d acc=%d idx=%d", rSeg, rAcc, rIdx)
	}
	if err := VerifyHistorySegmentWithCompanionsContext(ctx, dir, restoredM, restoredHistory); err != nil {
		t.Fatalf("VerifyHistorySegmentWithCompanionsContext(restored): %v", err)
	}

	// Verify RetainObsolete=true reports IndexBytesReclaimable > 0 and IndexBytesFreed == 0.
	retainedPrune, err := PruneV12IndexesContext(ctx, dir, HistoryV12IndexPruneOptions{RetainObsolete: true})
	if err != nil {
		t.Fatalf("PruneV12IndexesContext(retain-obsolete): %v", err)
	}
	if retainedPrune.Pruned != 1 || retainedPrune.IndexBytesReclaimable == 0 || retainedPrune.IndexBytesFreed != 0 {
		t.Fatalf("expected RetainObsolete to report Reclaimable>0 and Freed==0, got %+v", retainedPrune)
	}
}

func TestHistorySelfIndexedV12_AuditCoverageSortStagingFactsAndRepair(t *testing.T) {
	ctx := context.Background()

	// 1. Mixed-format coverage validation: [1,50] SegmentInverted + [51,100] self-indexed
	// SegmentAccessor must cover existing [1,100] SegmentInverted despite Kind sort order.
	oldM := NewManifest(1, 100, []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 100, Path: "history/a.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 100, Path: "history/a.idx"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 100, Path: "history/a.kv"},
	})
	incoming := []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 50, Path: "history/b1.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 1, ToTxNum: 50, Path: "history/b1.idx"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 1, ToTxNum: 50, Path: "history/b1.kv"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 51, ToTxNum: 100, Path: "history/b2.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 51, ToTxNum: 100, Path: "history/b2.kv", SelfIndexed: true},
	}
	if err := validateHistoryCoveragePreserved(oldM, incoming); err != nil {
		t.Fatalf("validateHistoryCoveragePreserved(mixed inverted+self-indexed): %v", err)
	}

	// 2. Staging physical-fact collector, receipt certificate, RecheckColdBindingPublication,
	// HistoryStagingReceiptAudit, offline repair planning, and V7/reference migration inventory
	// must all accept valid self-indexed pairs end-to-end.
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	dir := t.TempDir()
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	fromTx, toTx, _ := seedSelfIndexedTestHistory(t, db, 1, 10, 8)

	buildCtx := withOmitV12HistoryIndex(ctx, true)
	refs, err := cfg.BuildHistoryBlockRangeContext(buildCtx, db, dir, fromTx, toTx, 1, 8, cfg.HistoryPath(fromTx, toTx), HistoryReadOptions{})
	if err != nil {
		t.Fatalf("build self-indexed pair via context override: %v", err)
	}
	if len(refs) != 2 {
		t.Fatalf("expected 2-ref self-indexed pair via withOmitV12HistoryIndex(true), got %d", len(refs))
	}
	manifest, err := NewAggregator(dir).Integrate(fromTx, toTx, refs)
	if err != nil {
		t.Fatalf("Integrate: %v", err)
	}
	var hRef, aRef SegmentRef
	for _, r := range refs {
		if r.Kind == SegmentHistory {
			hRef = r
		} else if r.Kind == SegmentAccessor {
			aRef = r
		}
	}

	// Physical fact collector + certificate + RecheckColdBindingPublication.
	factCtx, collector, err := WithHistoryStagingPhysicalFacts(ctx, dir)
	if err != nil {
		t.Fatalf("WithHistoryStagingPhysicalFacts: %v", err)
	}
	prover, err := NewHistoryStagingColdProver(dir, manifest)
	if err != nil {
		t.Fatalf("NewHistoryStagingColdProver: %v", err)
	}
	defer prover.Close()
	trio, id, err := prover.trio(hRef)
	if err != nil {
		t.Fatalf("prover.trio: %v", err)
	}
	if err := prover.authenticate(factCtx, trio, id); err != nil {
		t.Fatalf("prover.authenticate(factCtx): %v", err)
	}
	binding := rawdb.HistoryStagingColdBinding{
		Version:       rawdb.HistoryStagingFormatVersion,
		Bucket:        0,
		Epoch:         1,
		BindingEpoch:  1,
		ManifestEpoch: manifest.Generation,
		Spans: []rawdb.HistoryStagingColdSpan{{
			From:          fromTx,
			To:            toTx,
			ContentID:     id,
			SemanticHash:  [32]byte{1},
			TxRangeDigest: [32]byte{2},
		}},
	}
	if _, err := collector.RecheckColdBindingPublication(ctx, manifest, manifest, binding); err != nil {
		t.Fatalf("RecheckColdBindingPublication(self-indexed): %v", err)
	}
	if err := collector.CommitPhysicalCertificates(ctx); err != nil {
		t.Fatalf("CommitPhysicalCertificates(self-indexed): %v", err)
	}
	certs := historyStagingReadCertificates(dir)
	if _, ok := certs[id]; !ok {
		t.Fatalf("expected committed sidecar certificate for self-indexed ContentID %x", id)
	}

	// Offline receipt authenticator with taskVerified (strong change timestamp check).
	auth := &historyStagingReceiptAuthenticator{
		dir:          dir,
		manifest:     manifest,
		persistent:   certs,
		taskVerified: make(map[[32]byte][3]historyStagingFileState),
	}
	if err := auth.authenticate(ctx, trio, id); err != nil {
		t.Fatalf("historyStagingReceiptAuthenticator.authenticate(self-indexed): %v", err)
	}
	if auth.persistentHits != 1 {
		t.Fatalf("expected persistent certificate hit on self-indexed pair, got hits=%d sha=%d", auth.persistentHits, auth.physicalSHATrios)
	}

	// Offline repair plan + transcode/migration identity + V7 check on self-indexed pair.
	plan, err := PlanOfflineHistoryRepair(manifest, fromTx, toTx)
	if err != nil {
		t.Fatalf("PlanOfflineHistoryRepair(self-indexed): %v", err)
	}
	if len(plan.SourceRefs) != 2 {
		t.Fatalf("expected 2 SourceRefs in repair plan for self-indexed pair, got %d", len(plan.SourceRefs))
	}
	if err := AuthenticateOfflineHistoryRepairTrios(ctx, dir, plan.SourceRefs); err != nil {
		t.Fatalf("AuthenticateOfflineHistoryRepairTrios(self-indexed): %v", err)
	}
	if err := historyReferenceMigrationValidateTrio([]SegmentRef{hRef, aRef}); err != nil {
		t.Fatalf("historyReferenceMigrationValidateTrio(self-indexed): %v", err)
	}
	curV7, err := historyCandidateUsesCurrentV7(dir, historyCompactionCandidate{history: hRef, companions: []SegmentRef{aRef}})
	if err != nil || !curV7 {
		t.Fatalf("historyCandidateUsesCurrentV7(self-indexed) = (%v, %v), want (true, nil)", curV7, err)
	}

	// Legacy unbound boundary verifier must accept self-indexed pair.
	genesisHash := common.Hash{31: 1}
	canonical := func(blockNum uint64) (common.Hash, bool, error) {
		if blockNum == 0 {
			return genesisHash, true, nil
		}
		var h common.Hash
		binary.BigEndian.PutUint64(h[24:], blockNum)
		return h, true, nil
	}
	expectedChain := ChainIdentity{
		ChainID:     728126428,
		NetworkID:   1,
		GenesisHash: genesisHash.Hex(),
	}
	if err := VerifyLegacyStateDomainHistoryBoundariesContext(ctx, db, dir, manifest, expectedChain, canonical); err != nil {
		t.Fatalf("VerifyLegacyStateDomainHistoryBoundariesContext(self-indexed): %v", err)
	}
}
