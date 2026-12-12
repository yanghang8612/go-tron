package rawdb

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
)

type stageProgressFailingReader struct {
	has    bool
	hasErr error
	getErr error
	data   []byte
}

func (r stageProgressFailingReader) Has([]byte) (bool, error) {
	if r.hasErr != nil {
		return false, r.hasErr
	}
	return r.has, nil
}

func (r stageProgressFailingReader) Get([]byte) ([]byte, error) {
	if r.getErr != nil {
		return nil, r.getErr
	}
	return append([]byte(nil), r.data...), nil
}

func TestStageProgressReadWriteIterateDelete(t *testing.T) {
	db := NewMemoryDatabase()
	if _, ok, err := ReadStageProgress(db, StageExecution); err != nil || ok {
		t.Fatalf("empty stage progress ok=%v err=%v", ok, err)
	}
	if err := WriteStageProgress(db, StageExecution, 42); err != nil {
		t.Fatalf("write execution progress: %v", err)
	}
	if err := WriteStageProgress(db, StageCommitment, 41); err != nil {
		t.Fatalf("write commitment progress: %v", err)
	}
	executionHash := common.Hash{0x2a}
	if err := WriteStageProgressWithHash(db, StageExecution, 42, executionHash); err != nil {
		t.Fatalf("write hash-bound execution progress: %v", err)
	}
	if got, ok, err := ReadStageProgress(db, StageExecution); err != nil || !ok || got != 42 {
		t.Fatalf("read execution progress = %d ok=%v err=%v", got, ok, err)
	}
	if row, ok, err := ReadStageProgressRow(db, StageExecution); err != nil || !ok || row.BlockNum != 42 || !row.HasBlockHash || row.BlockHash != executionHash {
		t.Fatalf("read execution progress row = %+v ok=%v err=%v, want hash-bound 42", row, ok, err)
	}
	var got []StageProgress
	if err := IterateStageProgress(db, func(progress StageProgress) (bool, error) {
		got = append(got, progress)
		return true, nil
	}); err != nil {
		t.Fatalf("iterate stage progress: %v", err)
	}
	if len(got) != 2 || got[0].Stage != StageCommitment || got[0].BlockNum != 41 || got[0].HasBlockHash ||
		got[1].Stage != StageExecution || got[1].BlockNum != 42 || !got[1].HasBlockHash || got[1].BlockHash != executionHash {
		t.Fatalf("stage progress rows = %+v", got)
	}
	if err := DeleteStageProgress(db, StageExecution); err != nil {
		t.Fatalf("delete execution progress: %v", err)
	}
	if _, ok, err := ReadStageProgress(db, StageExecution); err != nil || ok {
		t.Fatalf("deleted stage progress ok=%v err=%v", ok, err)
	}
}

func TestReadStageProgressRowSurfacesStorageErrors(t *testing.T) {
	if _, ok, err := ReadStageProgressRow(stageProgressFailingReader{
		hasErr: errors.New("stage has failed"),
	}, StageFinish); err == nil || ok || !strings.Contains(err.Error(), "stage has failed") {
		t.Fatalf("Has failure row ok=%v err=%v, want storage error", ok, err)
	}
	if _, ok, err := ReadStageProgress(stageProgressFailingReader{
		has:    true,
		getErr: errors.New("stage get failed"),
	}, StageFinish); err == nil || ok || !strings.Contains(err.Error(), "stage get failed") {
		t.Fatalf("Get failure progress ok=%v err=%v, want storage error", ok, err)
	}
	if _, ok, err := ReadVerifiedStageProgressBlock(stageProgressFailingReader{
		hasErr: errors.New("stage verify failed"),
	}, StageFinish); err == nil || ok || !strings.Contains(err.Error(), "stage verify failed") {
		t.Fatalf("verified stage row read failure ok=%v err=%v, want storage error", ok, err)
	}
}

func TestWriteStageProgressRows(t *testing.T) {
	db := NewMemoryDatabase()
	rows := []StageProgress{
		{Stage: StageSyncImport, BlockNum: 10, BlockHash: common.Hash{0x10}, HasBlockHash: true},
		{Stage: StageSyncExecution, BlockNum: 9, BlockHash: common.Hash{0x09}, HasBlockHash: true},
		{Stage: StageSnapshotBuild, BlockNum: 8},
	}

	if err := WriteStageProgressRows(db, rows); err != nil {
		t.Fatalf("write stage progress rows: %v", err)
	}
	for _, want := range rows {
		got, ok, err := ReadStageProgressRow(db, want.Stage)
		if err != nil || !ok {
			t.Fatalf("read %s progress ok=%v err=%v", want.Stage, ok, err)
		}
		if got.BlockNum != want.BlockNum || got.BlockHash != want.BlockHash || got.HasBlockHash != want.HasBlockHash {
			t.Fatalf("%s progress = %+v, want %+v", want.Stage, got, want)
		}
	}
}

func TestWriteStageProgressRowsNilEmptyAndInvalid(t *testing.T) {
	if err := WriteStageProgressRows(nil, nil); err != nil {
		t.Fatalf("empty rows with nil db: %v", err)
	}
	if err := WriteStageProgressRows(nil, []StageProgress{{Stage: StageSyncImport, BlockNum: 1}}); err == nil {
		t.Fatal("nil db with rows returned nil error")
	}

	db := NewMemoryDatabase()
	rows := []StageProgress{
		{Stage: StageSyncImport, BlockNum: 1, BlockHash: common.Hash{0x01}, HasBlockHash: true},
		{BlockNum: 2, BlockHash: common.Hash{0x02}, HasBlockHash: true},
	}
	if err := WriteStageProgressRows(db, rows); err == nil || !strings.Contains(err.Error(), "empty stage id") {
		t.Fatalf("invalid rows error = %v, want empty stage id", err)
	}
	if _, ok, err := ReadStageProgressRow(db, StageSyncImport); err != nil || ok {
		t.Fatalf("invalid batch wrote first row: ok=%v err=%v", ok, err)
	}
}

func TestReadVerifiedStageProgressBlock(t *testing.T) {
	db := NewMemoryDatabase()
	block := testSyncStagedBlock(3, common.Hash{0x02})
	if err := WriteBlock(db, block); err != nil {
		t.Fatalf("write block: %v", err)
	}
	if err := WriteStageProgressWithHash(db, StageFinish, block.Number(), block.Hash()); err != nil {
		t.Fatalf("write finish stage: %v", err)
	}
	got, ok, err := ReadVerifiedStageProgressBlock(db, StageFinish)
	if err != nil || !ok || got != block.Number() {
		t.Fatalf("verified finish stage = %d ok=%v err=%v, want block %d", got, ok, err, block.Number())
	}

	if err := WriteStageProgress(db, StageFinish, block.Number()); err != nil {
		t.Fatalf("write unbound finish stage: %v", err)
	}
	if _, ok, err := ReadVerifiedStageProgressBlock(db, StageFinish); err == nil || !ok || !strings.Contains(err.Error(), "finish stage 3 is not hash-bound") {
		t.Fatalf("unbound verified finish stage ok=%v err=%v, want not hash-bound", ok, err)
	}

	if err := WriteStageProgressWithHash(db, StageFinish, block.Number(), common.Hash{0xee}); err != nil {
		t.Fatalf("write mismatched finish stage: %v", err)
	}
	if _, ok, err := ReadVerifiedStageProgressBlock(db, StageFinish); err == nil || !ok || !strings.Contains(err.Error(), "finish stage 3 hash") {
		t.Fatalf("mismatched verified finish stage ok=%v err=%v, want hash mismatch", ok, err)
	}

	if err := WriteStageProgressWithHash(db, StageCommitment, 9, common.Hash{0x09}); err != nil {
		t.Fatalf("write missing-block commitment stage: %v", err)
	}
	if _, ok, err := ReadVerifiedStageProgressBlock(db, StageCommitment); err == nil || !ok || !strings.Contains(err.Error(), "commitment stage 9 has hash") {
		t.Fatalf("missing-block verified commitment stage ok=%v err=%v, want unavailable block", ok, err)
	}

	if err := db.Put(blockKey(10), []byte("not-a-valid-block")); err != nil {
		t.Fatalf("put malformed block: %v", err)
	}
	if err := WriteStageProgressWithHash(db, StageBodies, 10, common.Hash{0x10}); err != nil {
		t.Fatalf("write malformed-block bodies stage: %v", err)
	}
	if _, ok, err := ReadVerifiedStageProgressBlock(db, StageBodies); err == nil || !ok || !strings.Contains(err.Error(), "canonical hash lookup") || !strings.Contains(err.Error(), "block 10 decode") {
		t.Fatalf("malformed-block verified bodies stage ok=%v err=%v, want canonical hash decode error", ok, err)
	}

	if _, ok, err := ReadVerifiedStageProgressBlock(db, StageExecution); err != nil || ok {
		t.Fatalf("missing verified execution stage ok=%v err=%v, want absent", ok, err)
	}
}

func TestReadVerifiedStageProgressBlockWithHashReader(t *testing.T) {
	db := NewMemoryDatabase()
	hash := common.Hash{0x42}
	if err := WriteStageProgressWithHash(db, StageFinish, 99, hash); err != nil {
		t.Fatalf("write finish stage: %v", err)
	}
	got, ok, err := ReadVerifiedStageProgressBlockWithHashReader(db, StageFinish, func(number uint64) common.Hash {
		if number != 99 {
			return common.Hash{}
		}
		return hash
	})
	if err != nil || !ok || got != 99 {
		t.Fatalf("custom-hash verified finish stage = %d ok=%v err=%v, want block 99", got, ok, err)
	}
}

func TestReadVerifiedStageProgressBlockWithHashLookupSurfacesReaderError(t *testing.T) {
	db := NewMemoryDatabase()
	hash := common.Hash{0x42}
	if err := WriteStageProgressWithHash(db, StageFinish, 99, hash); err != nil {
		t.Fatalf("write finish stage: %v", err)
	}
	got, ok, err := ReadVerifiedStageProgressBlockWithHashLookup(db, StageFinish, func(number uint64) (common.Hash, bool, error) {
		if number != 99 {
			t.Fatalf("canonical lookup number = %d, want 99", number)
		}
		return common.Hash{}, false, errors.New("canonical hash reader failed")
	})
	if err == nil || !ok || got != 0 || !strings.Contains(err.Error(), "canonical hash reader failed") {
		t.Fatalf("error-aware verified finish stage = %d/%v/%v, want ok reader error", got, ok, err)
	}
}

func TestRestoreSyncInventoryTarget(t *testing.T) {
	tests := []struct {
		name     string
		head     uint64
		row      uint64
		haveRow  bool
		target   uint64
		restored bool
	}{
		{name: "missing", head: 10, target: 10},
		{name: "ahead", head: 10, row: 25, haveRow: true, target: 25, restored: true},
		{name: "stale", head: 10, row: 7, haveRow: true, target: 10},
		{name: "equal", head: 10, row: 10, haveRow: true, target: 10},
	}
	for _, tt := range tests {
		db := NewMemoryDatabase()
		if tt.haveRow {
			if err := WriteStageProgress(db, StageSyncInventory, tt.row); err != nil {
				t.Fatalf("%s: write sync inventory: %v", tt.name, err)
			}
		}
		got := RestoreSyncInventoryTarget(db, tt.head)
		if got.Target != tt.target || got.Restored != tt.restored || got.ReadError != nil || got.HaveRow != tt.haveRow {
			t.Fatalf("%s: restore = %+v, want target %d restored %v haveRow %v", tt.name, got, tt.target, tt.restored, tt.haveRow)
		}
	}
}

func TestCanonicalStageProgressWriteAndRewind(t *testing.T) {
	db := NewMemoryDatabase()
	hash12 := common.Hash{0x12}
	if err := WriteCanonicalStageProgressWithHash(db, 12, hash12); err != nil {
		t.Fatalf("write canonical progress: %v", err)
	}
	for _, stage := range CanonicalExecutionStages() {
		if row, ok, err := ReadStageProgressRow(db, stage); err != nil || !ok || row.BlockNum != 12 || !row.HasBlockHash || row.BlockHash != hash12 {
			t.Fatalf("%s progress after write = %+v ok=%v err=%v, want 12 hash", stage, row, ok, err)
		}
	}
	for _, stage := range []StageID{StageChainFreezer, StageChainFreezerStateRootPrune, StageSyncInventory, StageSyncBodies, StageSyncBodiesReady, StageSyncImport, StageSyncExecution, StageSyncCommitment, StageSyncFinish, StageSnapshotEventLogBuild, StageSnapshotChainFreezerTailPrune} {
		if _, ok, err := ReadStageProgressRow(db, stage); err != nil || ok {
			t.Fatalf("%s downloader progress should not be written by canonical helper: ok=%v err=%v", stage, ok, err)
		}
	}
	hash7 := common.Hash{0x07}
	if err := RewindCanonicalStageProgressWithHash(db, 7, hash7); err != nil {
		t.Fatalf("rewind canonical progress: %v", err)
	}
	for _, stage := range CanonicalExecutionStages() {
		if row, ok, err := ReadStageProgressRow(db, stage); err != nil || !ok || row.BlockNum != 7 || !row.HasBlockHash || row.BlockHash != hash7 {
			t.Fatalf("%s progress after rewind = %+v ok=%v err=%v, want 7 hash", stage, row, ok, err)
		}
	}
}

func TestCheckStageProgressOrder(t *testing.T) {
	hashA := common.Hash{0xaa}
	hashB := common.Hash{0xbb}
	rows := map[StageID]StageProgress{
		StageBodies: {
			Stage:    StageBodies,
			BlockNum: 5,
		},
		StageExecution: {
			Stage:    StageExecution,
			BlockNum: 6,
		},
		StageFinish: {
			Stage:        StageFinish,
			BlockNum:     20,
			BlockHash:    hashA,
			HasBlockHash: true,
		},
		StageSnapshotBuild: {
			Stage:    StageSnapshotBuild,
			BlockNum: 21,
		},
		StageSnapshotLatestBuild: {
			Stage:    StageSnapshotLatestBuild,
			BlockNum: 22,
		},
		StageChainFreezer: {
			Stage:        StageChainFreezer,
			BlockNum:     20,
			BlockHash:    hashB,
			HasBlockHash: true,
		},
		StageChainFreezerStateRootPrune: {
			Stage:    StageChainFreezerStateRootPrune,
			BlockNum: 21,
		},
		StageSnapshotChainLookupPrune: {
			Stage:    StageSnapshotChainLookupPrune,
			BlockNum: 23,
		},
		StageSnapshotEventLogBuild: {
			Stage:    StageSnapshotEventLogBuild,
			BlockNum: 24,
		},
		StageSnapshotChainFreezerTailPrune: {
			Stage:    StageSnapshotChainFreezerTailPrune,
			BlockNum: 25,
		},
	}

	issues := CheckStageProgressOrder(rows)
	for _, want := range []string{
		"Execution=6 ahead of Bodies=5",
		"SnapshotBuild=21 ahead of Finish=20",
		"SnapshotLatestBuild=22 ahead of Finish=20",
		"ChainFreezerStateRootPrune=21 ahead of ChainFreezer=20",
		"SnapshotChainLookupPrune=23 ahead of ChainFreezer=20",
		"SnapshotEventLogBuild=24 ahead of Finish=20",
		"SnapshotChainFreezerTailPrune=25 ahead of SnapshotChainLookupPrune=23",
		"SnapshotChainFreezerTailPrune=25 ahead of SnapshotEventLogBuild=24",
	} {
		found := false
		for _, issue := range issues {
			if issue.String() == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("stage progress order issues missing %q in %+v", want, issues)
		}
	}

	hashIssues := CheckStageProgressOrder(map[StageID]StageProgress{
		StageFinish: {
			Stage:        StageFinish,
			BlockNum:     20,
			BlockHash:    hashA,
			HasBlockHash: true,
		},
		StageChainFreezer: {
			Stage:        StageChainFreezer,
			BlockNum:     20,
			BlockHash:    hashB,
			HasBlockHash: true,
		},
	})
	wantHashIssue := fmt.Sprintf("ChainFreezer=20/%x hash does not match Finish=20/%x", hashB, hashA)
	if len(hashIssues) != 1 || hashIssues[0].String() != wantHashIssue {
		t.Fatalf("hash issues = %+v, want %q", hashIssues, wantHashIssue)
	}

	missing := CheckStageProgressOrder(map[StageID]StageProgress{
		StageSnapshotBuild: {
			Stage:    StageSnapshotBuild,
			BlockNum: 12,
		},
		StageChainFreezerStateRootPrune: {
			Stage:    StageChainFreezerStateRootPrune,
			BlockNum: 8,
		},
		StageSnapshotChainLookupPrune: {
			Stage:    StageSnapshotChainLookupPrune,
			BlockNum: 8,
		},
	})
	for _, want := range []string{
		"SnapshotBuild requires Finish",
		"ChainFreezerStateRootPrune requires ChainFreezer",
		"SnapshotChainLookupPrune requires ChainFreezer",
	} {
		found := false
		for _, issue := range missing {
			if issue.String() == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing-upstream issues missing %q in %+v", want, missing)
		}
	}

	genesisTail := CheckStageProgressOrder(map[StageID]StageProgress{
		StageFinish: {
			Stage:    StageFinish,
			BlockNum: 0,
		},
		StageChainFreezer: {
			Stage:    StageChainFreezer,
			BlockNum: 0,
		},
		StageSnapshotChainLookupPrune: {
			Stage:    StageSnapshotChainLookupPrune,
			BlockNum: 0,
		},
		StageSnapshotChainFreezerTailPrune: {
			Stage:    StageSnapshotChainFreezerTailPrune,
			BlockNum: 0,
		},
	})
	if len(genesisTail) != 0 {
		t.Fatalf("genesis-only tail prune issues = %+v, want none without event-log stage", genesisTail)
	}
}

func TestCheckStageProgressOrderChainBlockExpiryVsTxLookup(t *testing.T) {
	hash10 := common.Hash{0x10}
	hash10Alt := common.Hash{0x11}
	hash20 := common.Hash{0x20}

	// 1. ChainBlockExpiry ahead of TxLookup reports an ordering issue.
	ahead := CheckStageProgressOrder(map[StageID]StageProgress{
		StageFinish:           {Stage: StageFinish, BlockNum: 20, BlockHash: hash20, HasBlockHash: true},
		StageTxLookup:         {Stage: StageTxLookup, BlockNum: 10, BlockHash: hash10, HasBlockHash: true},
		StageChainBlockExpiry: {Stage: StageChainBlockExpiry, BlockNum: 12, BlockHash: common.Hash{0x12}, HasBlockHash: true},
	})
	if len(ahead) != 1 || ahead[0].String() != "ChainBlockExpiry=12 ahead of TxLookup=10" {
		t.Fatalf("ahead issues = %+v, want ChainBlockExpiry=12 ahead of TxLookup=10", ahead)
	}

	// 2. ChainBlockExpiry == TxLookup with matching hash is valid (exclusive tail
	// keeps block 10 readable so TxLookup=10 remains verifiable).
	equal := CheckStageProgressOrder(map[StageID]StageProgress{
		StageFinish:           {Stage: StageFinish, BlockNum: 20, BlockHash: hash20, HasBlockHash: true},
		StageTxLookup:         {Stage: StageTxLookup, BlockNum: 10, BlockHash: hash10, HasBlockHash: true},
		StageChainBlockExpiry: {Stage: StageChainBlockExpiry, BlockNum: 10, BlockHash: hash10, HasBlockHash: true},
	})
	if len(equal) != 0 {
		t.Fatalf("equal height matching hash issues = %+v, want none", equal)
	}

	// 3. ChainBlockExpiry == TxLookup with mismatched hash reports hash mismatch.
	mismatch := CheckStageProgressOrder(map[StageID]StageProgress{
		StageFinish:           {Stage: StageFinish, BlockNum: 20, BlockHash: hash20, HasBlockHash: true},
		StageTxLookup:         {Stage: StageTxLookup, BlockNum: 10, BlockHash: hash10, HasBlockHash: true},
		StageChainBlockExpiry: {Stage: StageChainBlockExpiry, BlockNum: 10, BlockHash: hash10Alt, HasBlockHash: true},
	})
	wantMismatch := fmt.Sprintf("ChainBlockExpiry=10/%x hash does not match TxLookup=10/%x", hash10Alt, hash10)
	if len(mismatch) != 1 || mismatch[0].String() != wantMismatch {
		t.Fatalf("mismatch issues = %+v, want %q", mismatch, wantMismatch)
	}

	// 4. ChainBlockExpiry without TxLookup is tolerated (RequireUpstream=false),
	// and a frozen historical StageStateHistoryIndex behind ChainBlockExpiry is
	// not unconditionally rejected (e.g. when --history.enabled=false).
	withoutTxLookup := CheckStageProgressOrder(map[StageID]StageProgress{
		StageFinish:            {Stage: StageFinish, BlockNum: 20, BlockHash: hash20, HasBlockHash: true},
		StageStateHistoryIndex: {Stage: StageStateHistoryIndex, BlockNum: 2, BlockHash: common.Hash{0x02}, HasBlockHash: true},
		StageChainBlockExpiry:  {Stage: StageChainBlockExpiry, BlockNum: 8, BlockHash: common.Hash{0x08}, HasBlockHash: true},
	})
	if len(withoutTxLookup) != 0 {
		t.Fatalf("without TxLookup issues = %+v, want none", withoutTxLookup)
	}
}

func TestPlanStageProgressPipelineCursor(t *testing.T) {
	var (
		hashA = common.Hash{0x0a}
		hashB = common.Hash{0x0b}
		hashC = common.Hash{0x0c}
	)
	empty := PlanStageProgressPipelineCursor(nil)
	if !empty.Complete || empty.Pending != 0 || len(empty.Tasks) != 0 || len(empty.Issues) != 0 {
		t.Fatalf("empty cursor = %+v, want complete without tasks", empty)
	}

	cursor := PlanStageProgressPipelineCursor(map[StageID]StageProgress{
		StageHeaders: {
			Stage:        StageHeaders,
			BlockNum:     10,
			BlockHash:    hashA,
			HasBlockHash: true,
		},
		StageBodies: {
			Stage:        StageBodies,
			BlockNum:     8,
			BlockHash:    hashB,
			HasBlockHash: true,
		},
		StageExecution: {
			Stage:        StageExecution,
			BlockNum:     8,
			BlockHash:    hashB,
			HasBlockHash: true,
		},
		StageCommitment: {
			Stage:        StageCommitment,
			BlockNum:     8,
			BlockHash:    hashB,
			HasBlockHash: true,
		},
		StageFinish: {
			Stage:        StageFinish,
			BlockNum:     8,
			BlockHash:    hashB,
			HasBlockHash: true,
		},
		StageSnapshotBuild: {
			Stage:        StageSnapshotBuild,
			BlockNum:     8,
			BlockHash:    hashC,
			HasBlockHash: true,
		},
		StageChainFreezer: {
			Stage:        StageChainFreezer,
			BlockNum:     6,
			BlockHash:    hashA,
			HasBlockHash: true,
		},
	})
	if cursor.Complete || cursor.Pending != len(cursor.Tasks) || len(cursor.Tasks) < 4 {
		t.Fatalf("cursor = %+v, want incomplete pending tasks", cursor)
	}
	wantTasks := map[StageID]StageProgressPipelineTaskStatus{
		StageBodies:                     StageProgressPipelineTaskBehind,
		StageSnapshotBuild:              StageProgressPipelineTaskHashMismatch,
		StageSnapshotLatestBuild:        StageProgressPipelineTaskMissing,
		StageSnapshotEventLogBuild:      StageProgressPipelineTaskMissing,
		StageSnapshotPrune:              StageProgressPipelineTaskMissing,
		StageChainFreezer:               StageProgressPipelineTaskBehind,
		StageChainFreezerStateRootPrune: StageProgressPipelineTaskMissing,
		StageSnapshotSectionBloomPrune:  StageProgressPipelineTaskMissing,
		StageSnapshotBalanceTracePrune:  StageProgressPipelineTaskMissing,
	}
	for stage, status := range wantTasks {
		task, ok := stageProgressCursorTask(cursor.Tasks, stage)
		if !ok {
			t.Fatalf("cursor tasks missing %s in %+v", stage, cursor.Tasks)
		}
		if task.Status != status {
			t.Fatalf("%s task status = %s, want %s", stage, task.Status, status)
		}
	}
	if bodyTask, ok := stageProgressCursorTask(cursor.Tasks, StageBodies); !ok || bodyTask.TargetBlock != 10 || bodyTask.CurrentBlock != 8 || bodyTask.TargetHash != hashA || bodyTask.CurrentHash != hashB {
		t.Fatalf("body task = %+v ok=%v, want target headers 10/hashA current 8/hashB", bodyTask, ok)
	}
	if snapshotTask, ok := stageProgressCursorTask(cursor.Tasks, StageSnapshotBuild); !ok || snapshotTask.TargetBlock != 8 || snapshotTask.TargetHash != hashB || snapshotTask.CurrentHash != hashC {
		t.Fatalf("snapshot task = %+v ok=%v, want same-height hash mismatch against finish", snapshotTask, ok)
	}
	if len(cursor.Issues) == 0 {
		t.Fatalf("cursor issues = nil, want hash/order issues for blocked stages")
	}
}

func TestPlanStageProgressPipelineCursorHoldsTailPruneUntilEventLogsCovered(t *testing.T) {
	hash := common.Hash{0x10}
	cursor := PlanStageProgressPipelineCursor(map[StageID]StageProgress{
		StageFinish: {
			Stage:        StageFinish,
			BlockNum:     100,
			BlockHash:    hash,
			HasBlockHash: true,
		},
		StageChainFreezer: {
			Stage:        StageChainFreezer,
			BlockNum:     100,
			BlockHash:    hash,
			HasBlockHash: true,
		},
		StageSnapshotChainLookupPrune: {
			Stage:        StageSnapshotChainLookupPrune,
			BlockNum:     100,
			BlockHash:    hash,
			HasBlockHash: true,
		},
	})
	if task, ok := stageProgressCursorTask(cursor.Tasks, StageSnapshotChainFreezerTailPrune); ok {
		t.Fatalf("tail-prune task = %+v, want no non-genesis task before event-log coverage exists", task)
	}
	if task, ok := stageProgressCursorTask(cursor.Tasks, StageSnapshotEventLogBuild); !ok || task.TargetBlock != 100 || task.Upstream != StageFinish {
		t.Fatalf("event-log build task = %+v ok=%v, want missing task at finish boundary", task, ok)
	}
}

func TestPlanStageProgressPipelineCursorUsesLowestTailPruneDependency(t *testing.T) {
	hash100 := common.Hash{0x10}
	hash90 := common.Hash{0x09}
	cursor := PlanStageProgressPipelineCursor(map[StageID]StageProgress{
		StageFinish: {
			Stage:        StageFinish,
			BlockNum:     100,
			BlockHash:    hash100,
			HasBlockHash: true,
		},
		StageChainFreezer: {
			Stage:        StageChainFreezer,
			BlockNum:     100,
			BlockHash:    hash100,
			HasBlockHash: true,
		},
		StageSnapshotChainLookupPrune: {
			Stage:        StageSnapshotChainLookupPrune,
			BlockNum:     100,
			BlockHash:    hash100,
			HasBlockHash: true,
		},
		StageSnapshotEventLogBuild: {
			Stage:        StageSnapshotEventLogBuild,
			BlockNum:     90,
			BlockHash:    hash90,
			HasBlockHash: true,
		},
	})
	var tailTasks []StageProgressPipelineTask
	for _, task := range cursor.Tasks {
		if task.Stage == StageSnapshotChainFreezerTailPrune {
			tailTasks = append(tailTasks, task)
		}
	}
	if len(tailTasks) != 1 {
		t.Fatalf("tail-prune tasks = %+v, want one task capped by lowest upstream", tailTasks)
	}
	task := tailTasks[0]
	if task.Upstream != StageSnapshotEventLogBuild || task.Status != StageProgressPipelineTaskMissing || task.TargetBlock != 90 || task.TargetHash != hash90 {
		t.Fatalf("tail-prune task = %+v, want target event-log boundary 90/hash90", task)
	}
}

func stageProgressCursorTask(tasks []StageProgressPipelineTask, stage StageID) (StageProgressPipelineTask, bool) {
	for _, task := range tasks {
		if task.Stage == stage {
			return task, true
		}
	}
	return StageProgressPipelineTask{}, false
}
