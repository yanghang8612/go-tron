package snapshots

import (
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestPruneHotBalanceTracesKeepsColdReads(t *testing.T) {
	root := t.TempDir()
	snapshotDir := root + "/snapshot"
	db := rawdb.NewMemoryChainDB()
	ownerA := balanceTraceTestAddress(0xd1)
	ownerB := balanceTraceTestAddress(0xd2)

	if err := rawdb.WriteBlockBalanceTrace(db, 10, balanceTraceTestBlockTrace(10, 1000)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace 10: %v", err)
	}
	if err := rawdb.WriteBlockBalanceTrace(db, 11, balanceTraceTestBlockTrace(11, 1100)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace 11: %v", err)
	}
	if err := rawdb.WriteBlockBalanceTrace(db, 12, balanceTraceTestBlockTrace(12, 1200)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace 12: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, ownerA.Bytes(), 10, 100); err != nil {
		t.Fatalf("WriteAccountTrace ownerA: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, ownerB.Bytes(), 12, 200); err != nil {
		t.Fatalf("WriteAccountTrace ownerB: %v", err)
	}

	ref, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 10, 12)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{ref})
	if _, err := PruneHotBalanceTraces(db, snapshotDir, manifest); err == nil {
		t.Fatal("pruned using unpublished balance trace")
	}
	if err := PublishManifest(snapshotDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	result, err := PruneHotBalanceTraces(db, snapshotDir, manifest)
	if err != nil {
		t.Fatalf("PruneHotBalanceTraces: %v", err)
	}
	if !result.HasRange || result.FromBlock != 10 || result.ToBlock != 12 ||
		result.ColdTraceSegments != 1 || result.BlockTracesDeleted != 3 || result.AccountTracesDeleted != 2 {
		t.Fatalf("prune result = %+v, want range 10..12 with three block rows and two account rows", result)
	}
	if got := rawdb.ReadBlockBalanceTrace(db, 12); got != nil {
		t.Fatalf("hot ReadBlockBalanceTrace after prune = %+v, want nil", got)
	}
	if balance, ok := rawdb.ReadAccountTrace(db, ownerB.Bytes(), 12); ok || balance != 0 {
		t.Fatalf("hot ReadAccountTrace after prune = %d/%v, want 0/false", balance, ok)
	}

	mgr, err := OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	db.SetBalanceTraceReader(mgr)
	if err := mgr.PreflightRewindManifestWithDB(db, 11, 11, 0); err == nil {
		t.Fatal("untracked balance trace deletion admitted rewind")
	}
	if err := rawdb.WriteAccountTrace(db, ownerA.Bytes(), 10, 100); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBlockBalanceTrace(db, 11, balanceTraceTestBlockTrace(11, 1100)); err != nil {
		t.Fatal(err)
	}
	retry, err := PruneHotBalanceTraces(db, snapshotDir, manifest)
	if err != nil || retry.BlockTracesDeleted != 1 || retry.AccountTracesDeleted != 1 {
		t.Fatalf("retry counts %+v %v", retry, err)
	}
	if got := rawdb.ReadBlockBalanceTrace(db, 12); got == nil || got.GetTimestamp() != 1200 {
		t.Fatalf("cold ReadBlockBalanceTrace after prune = %+v, want timestamp 1200", got)
	}
	block, balance, ok, err := rawdb.ReadAccountTraceAtOrBefore(db, ownerB.Bytes(), 20)
	if err != nil || !ok || block != 12 || balance != 200 {
		t.Fatalf("cold ReadAccountTraceAtOrBefore after prune = %d/%d/%v/%v, want 12/200/true/nil", block, balance, ok, err)
	}
}

func TestPruneHotBalanceTracesRejectsColdMismatchBeforeDeleting(t *testing.T) {
	root := t.TempDir()
	snapshotDir := root + "/snapshot"
	db := rawdb.NewMemoryChainDB()
	owner := balanceTraceTestAddress(0xe1)
	if err := rawdb.WriteBlockBalanceTrace(db, 12, balanceTraceTestBlockTrace(12, 1200)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace original: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, owner.Bytes(), 12, 120); err != nil {
		t.Fatalf("WriteAccountTrace original: %v", err)
	}
	ref, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 12, 12)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{ref})
	if err := PublishManifest(snapshotDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	if err := rawdb.WriteBlockBalanceTrace(db, 12, balanceTraceTestBlockTrace(12, 9999)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace changed: %v", err)
	}

	_, err = PruneHotBalanceTraces(db, snapshotDir, manifest)
	if err == nil || !strings.Contains(err.Error(), "differs from hot block trace") {
		t.Fatalf("PruneHotBalanceTraces error = %v, want cold/hot mismatch", err)
	}
	if got := rawdb.ReadBlockBalanceTrace(db, 12); got == nil || got.GetTimestamp() != 9999 {
		t.Fatalf("hot block trace after failed prune = %+v, want changed timestamp 9999", got)
	}
	if balance, ok := rawdb.ReadAccountTrace(db, owner.Bytes(), 12); !ok || balance != 120 {
		t.Fatalf("hot account trace after failed prune = %d/%v, want 120/true", balance, ok)
	}
}

func TestPruneHotBalanceTracesWithProgressSkipsProcessedBlocks(t *testing.T) {
	root := t.TempDir()
	snapshotDir := root + "/snapshot"
	db := rawdb.NewMemoryChainDB()
	ownerA := balanceTraceTestAddress(0xf1)
	ownerB := balanceTraceTestAddress(0xf2)
	if err := rawdb.WriteBlockBalanceTrace(db, 10, balanceTraceTestBlockTrace(10, 1000)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace 10: %v", err)
	}
	for blockNum := int64(11); blockNum <= 20; blockNum++ {
		if err := rawdb.WriteBlockBalanceTrace(db, blockNum, balanceTraceTestBlockTrace(blockNum, blockNum*100)); err != nil {
			t.Fatalf("WriteBlockBalanceTrace %d: %v", blockNum, err)
		}
	}
	if err := rawdb.WriteAccountTrace(db, ownerA.Bytes(), 10, 100); err != nil {
		t.Fatalf("WriteAccountTrace ownerA: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, ownerB.Bytes(), 12, 200); err != nil {
		t.Fatalf("WriteAccountTrace ownerB: %v", err)
	}
	refA, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 10, 10)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB A: %v", err)
	}
	refB, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 11, 20)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB B: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{refA, refB})
	if err := PublishManifest(snapshotDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	first, err := PruneHotBalanceTracesWithProgress(db, snapshotDir, manifest)
	if err != nil {
		t.Fatalf("first PruneHotBalanceTracesWithProgress: %v", err)
	}
	if !first.HasRange || first.FromBlock != 10 || first.ToBlock != 20 ||
		first.ColdTraceSegments != 2 || first.BlockTracesDeleted != 11 || first.AccountTracesDeleted != 2 {
		t.Fatalf("first prune result = %+v, want range 10..20 with eleven block rows and two account rows", first)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotBalanceTracePrune); err != nil || !ok || got != 20 {
		t.Fatalf("balance trace prune stage = %d ok=%v err=%v, want 20", got, ok, err)
	}
	wantHash := common.Hash{}
	for i := range wantHash {
		wantHash[i] = 20
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotBalanceTracePrune); err != nil || !ok || !row.HasBlockHash || row.BlockHash != wantHash {
		t.Fatalf("balance trace prune stage row = %+v ok=%v err=%v, want block 20 hash %x", row, ok, err, wantHash)
	}

	second, err := PruneHotBalanceTracesWithProgress(db, snapshotDir, manifest)
	if err != nil {
		t.Fatalf("second PruneHotBalanceTracesWithProgress: %v", err)
	}
	if second.HasRange || second.ColdTraceSegments != 0 || second.BlockTracesDeleted != 0 || second.AccountTracesDeleted != 0 {
		t.Fatalf("second prune result = %+v, want no repeated work", second)
	}
}

func TestPruneHotBalanceTracesRejectsSparseColdCoverageBeforeStageAdvance(t *testing.T) {
	root := t.TempDir()
	snapshotDir := root + "/snapshot"
	db := rawdb.NewMemoryChainDB()
	owner := balanceTraceTestAddress(0xf4)
	if err := rawdb.WriteBlockBalanceTrace(db, 3, balanceTraceTestBlockTrace(3, 300)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, owner.Bytes(), 3, 30); err != nil {
		t.Fatalf("WriteAccountTrace: %v", err)
	}
	ref, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 3, 5)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{ref})
	if err := PublishManifest(snapshotDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	_, err = PruneHotBalanceTracesWithProgress(db, snapshotDir, manifest)
	if err == nil || !strings.Contains(err.Error(), "missing block trace coverage") {
		t.Fatalf("PruneHotBalanceTracesWithProgress sparse coverage error = %v, want missing block trace coverage", err)
	}
	if got := rawdb.ReadBlockBalanceTrace(db, 3); got == nil || got.GetTimestamp() != 300 {
		t.Fatalf("hot block trace after failed prune = %+v, want timestamp 300", got)
	}
	if balance, ok := rawdb.ReadAccountTrace(db, owner.Bytes(), 3); !ok || balance != 30 {
		t.Fatalf("hot account trace after failed prune = %d/%v, want 30/true", balance, ok)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotBalanceTracePrune); err != nil || ok {
		t.Fatalf("balance trace prune stage after failed prune = %d ok=%v err=%v, want absent", got, ok, err)
	}
}

func TestPruneHotBalanceTracesWithProgressUpgradesUnboundResumeStage(t *testing.T) {
	root := t.TempDir()
	snapshotDir := root + "/snapshot"
	db := rawdb.NewMemoryChainDB()
	owner := balanceTraceTestAddress(0xf5)
	if err := rawdb.WriteBlockBalanceTrace(db, 12, balanceTraceTestBlockTrace(12, 1200)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, owner.Bytes(), 12, 120); err != nil {
		t.Fatalf("WriteAccountTrace: %v", err)
	}
	ref, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 12, 12)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{ref})
	if err := PublishManifest(snapshotDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotBalanceTracePrune, 12); err != nil {
		t.Fatalf("WriteStageProgress SnapshotBalanceTracePrune: %v", err)
	}

	result, err := PruneHotBalanceTracesWithProgress(db, snapshotDir, manifest)
	if err != nil {
		t.Fatalf("PruneHotBalanceTracesWithProgress: %v", err)
	}
	if !result.HasRange || result.BlockTracesDeleted != 1 || result.AccountTracesDeleted != 1 {
		t.Fatalf("prune result = %+v, want reprocessed balance trace rows", result)
	}
	wantHash := common.Hash{}
	for i := range wantHash {
		wantHash[i] = 12
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotBalanceTracePrune); err != nil || !ok || !row.HasBlockHash || row.BlockHash != wantHash {
		t.Fatalf("upgraded balance trace prune row = %+v ok=%v err=%v, want block hash %x", row, ok, err, wantHash)
	}
}

func TestPruneHotBalanceTracesWithProgressRejectsResumeHashMismatchBeforeDelete(t *testing.T) {
	root := t.TempDir()
	snapshotDir := root + "/snapshot"
	db := rawdb.NewMemoryChainDB()
	ownerA := balanceTraceTestAddress(0xf6)
	ownerB := balanceTraceTestAddress(0xf7)
	if err := rawdb.WriteBlockBalanceTrace(db, 12, balanceTraceTestBlockTrace(12, 1200)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace 12: %v", err)
	}
	if err := rawdb.WriteBlockBalanceTrace(db, 13, balanceTraceTestBlockTrace(13, 1300)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace 13: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, ownerA.Bytes(), 12, 120); err != nil {
		t.Fatalf("WriteAccountTrace ownerA: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, ownerB.Bytes(), 13, 130); err != nil {
		t.Fatalf("WriteAccountTrace ownerB: %v", err)
	}
	refA, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 12, 12)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB A: %v", err)
	}
	refB, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 13, 13)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB B: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{refA, refB})
	if err := PublishManifest(snapshotDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	wrongHash := common.Hash{0xee}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBalanceTracePrune, 12, wrongHash); err != nil {
		t.Fatalf("WriteStageProgressWithHash SnapshotBalanceTracePrune: %v", err)
	}

	_, err = PruneHotBalanceTracesWithProgress(db, snapshotDir, manifest)
	if err == nil || !strings.Contains(err.Error(), "does not match balance trace segment hash") {
		t.Fatalf("PruneHotBalanceTracesWithProgress resume mismatch err = %v, want balance trace segment hash mismatch", err)
	}
	if got := rawdb.ReadBlockBalanceTrace(db, 13); got == nil || got.GetTimestamp() != 1300 {
		t.Fatalf("hot block trace after rejected resume mismatch = %+v, want timestamp 1300", got)
	}
	if balance, ok := rawdb.ReadAccountTrace(db, ownerB.Bytes(), 13); !ok || balance != 130 {
		t.Fatalf("hot account trace after rejected resume mismatch = %d/%v, want 130/true", balance, ok)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotBalanceTracePrune); err != nil || !ok || !row.HasBlockHash || row.BlockHash != wrongHash {
		t.Fatalf("balance trace prune row after rejected resume mismatch = %+v ok=%v err=%v, want original wrong hash %x", row, ok, err, wrongHash)
	}
}

func TestBalanceTracePruneLifecycleOnePass(t *testing.T) {
	root := t.TempDir()
	snapshotDir := root + "/snapshot"
	db := rawdb.NewMemoryChainDB()
	owner := balanceTraceTestAddress(0xf3)
	if err := rawdb.WriteBlockBalanceTrace(db, 12, balanceTraceTestBlockTrace(12, 1200)); err != nil {
		t.Fatalf("WriteBlockBalanceTrace: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, owner.Bytes(), 12, 120); err != nil {
		t.Fatalf("WriteAccountTrace: %v", err)
	}
	ref, err := BuildBalanceTraceSegmentFromDB(db, snapshotDir, "", 12, 12)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{ref})
	if err := PublishManifest(snapshotDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	lifecycle := NewBalanceTracePruneLifecycle(db, BalanceTracePruneLifecycleConfig{Dir: snapshotDir})
	result, err := lifecycle.OnePass()
	if err != nil {
		t.Fatalf("OnePass: %v", err)
	}
	if result == nil || !result.HasRange || result.BlockTracesDeleted != 1 || result.AccountTracesDeleted != 1 {
		t.Fatalf("OnePass result = %+v, want one block/account row", result)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotBalanceTracePrune); err != nil || !ok || got != 12 {
		t.Fatalf("balance trace prune stage = %d ok=%v err=%v, want 12", got, ok, err)
	}
	wantHash := common.Hash{}
	for i := range wantHash {
		wantHash[i] = 12
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotBalanceTracePrune); err != nil || !ok || !row.HasBlockHash || row.BlockHash != wantHash {
		t.Fatalf("balance trace prune stage row = %+v ok=%v err=%v, want block 12 hash %x", row, ok, err, wantHash)
	}
}

func TestBalanceTracePruneLifecycleNoManifestNoop(t *testing.T) {
	lifecycle := NewBalanceTracePruneLifecycle(rawdb.NewMemoryChainDB(), BalanceTracePruneLifecycleConfig{Dir: t.TempDir()})
	result, err := lifecycle.OnePass()
	if err != nil {
		t.Fatalf("OnePass: %v", err)
	}
	if result != nil {
		t.Fatalf("OnePass result = %+v, want nil without manifest", result)
	}
}
