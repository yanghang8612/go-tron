package downloader

import (
	"errors"
	"reflect"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestRestoreStagedBodiesConsumesBufferedThenRows(t *testing.T) {
	h2 := tcommon.Hash{0x02}
	block3 := testBufferedBlock(3)
	h3 := block3.Hash()
	buffer := map[uint64]BufferedBlock{
		2: {Num: 2, Hash: h2},
	}
	hashes := map[tcommon.Hash]struct{}{h2: {}}
	path := NewBlockPath()
	path[2] = h2
	rows := []rawdb.SyncStagedBlockRow{stagedRestoreRow(t, block3)}

	got := RestoreStagedBodies(2, 2, 1, buffer, hashes, &path, stagedRows(rows, nil))
	if got.NeedPruneTail {
		t.Fatalf("NeedPruneTail = true, want false: %+v", got)
	}
	if got.Restored != 2 || got.TargetHead != 3 || got.NextExpected != 4 {
		t.Fatalf("result = %+v, want restored 2 target 3 next 4", got)
	}
	if got.RestoredBytes != int64(len(rows[0].Raw)) {
		t.Fatalf("RestoredBytes = %d, want newly restored row bytes %d", got.RestoredBytes, len(rows[0].Raw))
	}
	if !got.HaveLastRestored || got.LastRestoredNum != 3 || got.LastRestoredHash != h3 {
		t.Fatalf("last restored = %+v, want block3", got)
	}
	if _, ok := buffer[3]; !ok {
		t.Fatal("row 3 was not restored into buffer")
	}
	if _, ok := hashes[h3]; !ok {
		t.Fatal("hash 3 was not registered")
	}
	if path[3] != h3 {
		t.Fatalf("path[3] = %x, want %x", path[3], h3)
	}
}

func TestRestoreStagedBodiesRequestsPruneAtGap(t *testing.T) {
	block2 := testBufferedBlock(2)
	block4 := testBufferedBlock(4)
	h2 := block2.Hash()
	buffer := map[uint64]BufferedBlock{}
	hashes := map[tcommon.Hash]struct{}{}
	path := NewBlockPath()
	rows := []rawdb.SyncStagedBlockRow{
		stagedRestoreRow(t, block2),
		stagedRestoreRow(t, block4),
	}

	got := RestoreStagedBodies(2, 10, 1, buffer, hashes, &path, stagedRows(rows, nil))
	if !got.NeedPruneTail || got.PruneFrom != 3 {
		t.Fatalf("prune = %v from %d, want true from 3", got.NeedPruneTail, got.PruneFrom)
	}
	if got.Restored != 1 || got.TargetHead != 2 || got.NextExpected != 3 {
		t.Fatalf("result = %+v, want restored 1 target 2 next 3", got)
	}
	if !got.HaveLastRestored || got.LastRestoredNum != 2 || got.LastRestoredHash != h2 {
		t.Fatalf("last restored = %+v, want block2", got)
	}
	if _, ok := buffer[4]; ok {
		t.Fatal("gapped row 4 was restored")
	}
}

func TestRestoreStagedBodiesBridgesPersistedGapWithBufferedBlock(t *testing.T) {
	block2 := testBufferedBlock(2)
	block3 := testBufferedBlock(3)
	block4 := testBufferedBlock(4)
	h3 := block3.Hash()
	buffer := map[uint64]BufferedBlock{
		block3.Number(): {Num: block3.Number(), Hash: h3},
	}
	hashes := map[tcommon.Hash]struct{}{h3: {}}
	path := NewBlockPath()
	path[block3.Number()] = h3
	rows := []rawdb.SyncStagedBlockRow{
		stagedRestoreRow(t, block2),
		stagedRestoreRow(t, block4),
	}

	got := RestoreStagedBodies(block2.Number(), 10, 1, buffer, hashes, &path, stagedRows(rows, nil))
	if !got.NeedPruneTail || got.PruneFrom != block4.Number()+1 {
		t.Fatalf("prune = %v from %d, want tail prune from block5 after bridging buffered gap: %+v", got.NeedPruneTail, got.PruneFrom, got)
	}
	if got.Restored != 3 || got.TargetHead != block4.Number() || got.NextExpected != block4.Number()+1 {
		t.Fatalf("result = %+v, want restored block2..4", got)
	}
	if !got.HaveLastRestored || got.LastRestoredNum != block4.Number() || got.LastRestoredHash != block4.Hash() {
		t.Fatalf("last restored = %+v, want block4", got)
	}
	for _, block := range []*types.Block{block2, block3, block4} {
		buffered, ok := buffer[block.Number()]
		if !ok || buffered.Hash != block.Hash() {
			t.Fatalf("buffer[%d] = %+v ok=%v, want restored hash %x", block.Number(), buffered, ok, block.Hash())
		}
		if _, ok := hashes[block.Hash()]; !ok {
			t.Fatalf("hash %x for block %d was not registered", block.Hash(), block.Number())
		}
		if path[block.Number()] != block.Hash() {
			t.Fatalf("path[%d] = %x, want %x", block.Number(), path[block.Number()], block.Hash())
		}
	}
}

func TestRestoreStagedBodiesStopsAtPathConflict(t *testing.T) {
	block2 := testBufferedBlock(2)
	conflict := tcommon.Hash{0xff}
	buffer := map[uint64]BufferedBlock{}
	hashes := map[tcommon.Hash]struct{}{}
	path := NewBlockPath()
	path[2] = conflict

	got := RestoreStagedBodies(2, 10, 1, buffer, hashes, &path, stagedRows([]rawdb.SyncStagedBlockRow{
		stagedRestoreRow(t, block2),
	}, nil))
	if !got.NeedPruneTail || got.PruneFrom != 2 {
		t.Fatalf("prune = %v from %d, want true from 2", got.NeedPruneTail, got.PruneFrom)
	}
	if got.Restored != 0 || got.HaveLastRestored {
		t.Fatalf("result = %+v, want no restored row", got)
	}
	if _, ok := buffer[2]; ok {
		t.Fatal("conflicting row was restored")
	}
	if path[2] != conflict {
		t.Fatal("conflicting path reservation was overwritten")
	}
}

func TestRestoreStagedBodiesReadErrorDoesNotPruneTail(t *testing.T) {
	readErr := errors.New("read rows")
	block2 := testBufferedBlock(2)
	buffer := map[uint64]BufferedBlock{}
	hashes := map[tcommon.Hash]struct{}{}
	path := NewBlockPath()

	got := RestoreStagedBodies(2, 10, 1, buffer, hashes, &path, stagedRows([]rawdb.SyncStagedBlockRow{
		stagedRestoreRow(t, block2),
	}, readErr))
	if !errors.Is(got.ReadError, readErr) {
		t.Fatalf("ReadError = %v, want %v", got.ReadError, readErr)
	}
	if got.NeedPruneTail || got.PruneFrom != 0 || got.NextExpected != 3 {
		t.Fatalf("result = %+v, want NeedPruneTail=false and NextExpected=3 on transient read error", got)
	}
	if got.Restored != 1 || got.LastRestoredNum != 2 {
		t.Fatalf("result = %+v, want restored block2", got)
	}
}

func TestRestoreStagedBodiesPrunesInvalidRawAtRow(t *testing.T) {
	block2 := testBufferedBlock(2)
	block3 := testBufferedBlock(3)
	rows := []rawdb.SyncStagedBlockRow{
		stagedRestoreRow(t, block2),
		{Number: block3.Number(), Hash: block3.Hash(), Raw: []byte{0x03}},
	}
	buffer := map[uint64]BufferedBlock{}
	hashes := map[tcommon.Hash]struct{}{}
	path := NewBlockPath()

	got := RestoreStagedBodies(2, 10, 1, buffer, hashes, &path, stagedRows(rows, nil))
	if got.InvalidError == nil {
		t.Fatalf("InvalidError = nil, want decode error: %+v", got)
	}
	if got.InvalidRow.Number != block3.Number() || got.InvalidRow.Hash != block3.Hash() {
		t.Fatalf("InvalidRow = %+v, want block3 row", got.InvalidRow)
	}
	if !got.NeedPruneTail || got.PruneFrom != block3.Number() || got.NextExpected != block3.Number() {
		t.Fatalf("restore result = %+v, want prune from invalid block3", got)
	}
	if got.Restored != 1 || got.LastRestoredNum != block2.Number() || got.LastRestoredHash != block2.Hash() {
		t.Fatalf("restore result = %+v, want only block2 restored", got)
	}
	if _, ok := buffer[block2.Number()]; !ok {
		t.Fatal("valid prefix block2 was not restored")
	}
	if _, ok := buffer[block3.Number()]; ok {
		t.Fatal("invalid block3 was restored")
	}
}

func TestRestoreStagedBodiesPrunesMetadataMismatchAtRow(t *testing.T) {
	block2 := testBufferedBlock(2)
	block3 := testBufferedBlock(3)
	raw3, err := block3.Marshal()
	if err != nil {
		t.Fatalf("marshal block3: %v", err)
	}
	wrongHash := tcommon.Hash{0xee}
	rows := []rawdb.SyncStagedBlockRow{
		stagedRestoreRow(t, block2),
		{Number: block3.Number(), Hash: wrongHash, Raw: raw3},
	}
	buffer := map[uint64]BufferedBlock{}
	hashes := map[tcommon.Hash]struct{}{}
	path := NewBlockPath()

	got := RestoreStagedBodies(2, 10, 1, buffer, hashes, &path, stagedRows(rows, nil))
	var mismatch *BufferedBlockMetadataMismatchError
	if !errors.As(got.InvalidError, &mismatch) {
		t.Fatalf("InvalidError = %T %[1]v, want metadata mismatch", got.InvalidError)
	}
	if mismatch.ExpectedNum != block3.Number() || mismatch.ExpectedHash != wrongHash || mismatch.GotHash != block3.Hash() {
		t.Fatalf("mismatch = %+v, want staged wrong hash and decoded block3", mismatch)
	}
	if !got.NeedPruneTail || got.PruneFrom != block3.Number() || got.Restored != 1 {
		t.Fatalf("restore result = %+v, want restored prefix and prune from block3", got)
	}
	if got.InvalidRow.Number != block3.Number() || got.InvalidRow.Hash != wrongHash || !reflect.DeepEqual(got.InvalidRow.Raw, raw3) {
		t.Fatalf("invalid row = %+v, want staged block3 mismatch", got.InvalidRow)
	}
	if _, ok := buffer[block3.Number()]; ok {
		t.Fatal("metadata-mismatched block3 was restored")
	}
	if _, ok := hashes[wrongHash]; ok {
		t.Fatal("metadata-mismatched hash was registered")
	}
}

func TestPlanStagedBodyRestoreSettlement(t *testing.T) {
	hash := tcommon.Hash{0x04}
	restore := StagedBodyRestoreResult{
		TargetHead:       9,
		NeedPruneTail:    true,
		PruneFrom:        5,
		LastRestoredNum:  4,
		LastRestoredHash: hash,
		HaveLastRestored: true,
	}

	got := PlanStagedBodyRestoreSettlement(restore, true)
	wantSteps := []StagedBodyRestoreSettlementStep{
		{Action: StagedBodyRestoreSetTargetHead, TargetHead: 9},
		{
			Action:           StagedBodyRestorePruneStaleTail,
			PruneFrom:        5,
			LastRestoredNum:  4,
			LastRestoredHash: hash,
			HaveLastRestored: true,
		},
	}
	if !reflect.DeepEqual(got.Restore, restore) || !got.PruneStaleTail || !reflect.DeepEqual(got.Steps, wantSteps) {
		t.Fatalf("settlement plan = %+v, want restore/prune steps %+v", got, wantSteps)
	}

	noPrune := PlanStagedBodyRestoreSettlement(restore, false)
	if noPrune.PruneStaleTail || len(noPrune.Steps) != 1 || noPrune.Steps[0].Action != StagedBodyRestoreSetTargetHead {
		t.Fatalf("no-prune settlement plan = %+v, want only target update", noPrune)
	}

	clean := restore
	clean.NeedPruneTail = false
	cleanPlan := PlanStagedBodyRestoreSettlement(clean, true)
	if len(cleanPlan.Steps) != 1 || cleanPlan.Steps[0].Action != StagedBodyRestoreSetTargetHead {
		t.Fatalf("clean settlement plan = %+v, want only target update", cleanPlan)
	}

	// P3-3a.1b: Suppressing gap-only tail pruning (pruneStaleTail=false) with
	// pruneCorruptTail=true preserves non-corrupt missing-height gaps while still
	// pruning confirmed corrupt staged rows (IsCorruptStagedBlockRowError / InvalidError).
	gapSuppressed := PlanStagedBodyRestoreSettlementWithCorruptRepair(restore, false, true)
	if gapSuppressed.PruneStaleTail || len(gapSuppressed.Steps) != 1 || gapSuppressed.Steps[0].Action != StagedBodyRestoreSetTargetHead {
		t.Fatalf("gap-suppressed plan = %+v, want no prune step on non-corrupt gap", gapSuppressed)
	}
	corruptRestore := restore
	corruptRestore.ReadError = errors.New("rawdb: sync staged block key 7 contains block 8")
	corruptPlan := PlanStagedBodyRestoreSettlementWithCorruptRepair(corruptRestore, false, true)
	if !corruptPlan.PruneStaleTail || len(corruptPlan.Steps) != 2 || corruptPlan.Steps[1].Action != StagedBodyRestorePruneStaleTail {
		t.Fatalf("corrupt-repair plan = %+v, want prune step for confirmed corrupt row", corruptPlan)
	}
	corruptRestore.CorruptTailPruned = true
	if corruptRestore.UnresolvedFailure(false) {
		t.Fatal("expected UnresolvedFailure(false)=false once CorruptTailPruned=true")
	}
	transientRestore := restore
	transientRestore.ReadError = errors.New("pebble: transient read I/O error")
	transientPlan := PlanStagedBodyRestoreSettlementWithCorruptRepair(transientRestore, false, true)
	if transientPlan.PruneStaleTail || len(transientPlan.Steps) != 1 || !transientRestore.UnresolvedFailure(false) {
		t.Fatalf("transient error plan = %+v, want non-destructive fail-closed", transientPlan)
	}

	// InvalidError-only (ReadError == nil) MUST schedule corrupt-row repair even
	// when gap-only pruning is suppressed, while failed prune or failed Ready
	// refresh MUST ALWAYS keep UnresolvedFailure==true (never permitting activation).
	invalidOnlyRestore := restore
	invalidOnlyRestore.ReadError = nil
	invalidOnlyRestore.InvalidError = errors.New("buffered block id hash mismatch")
	invalidOnlyPlan := PlanStagedBodyRestoreSettlementWithCorruptRepair(invalidOnlyRestore, false, true)
	if !invalidOnlyPlan.PruneStaleTail || len(invalidOnlyPlan.Steps) != 2 || invalidOnlyPlan.Steps[1].Action != StagedBodyRestorePruneStaleTail {
		t.Fatalf("invalid-only corrupt plan = %+v, want prune step for invalid decoded row", invalidOnlyPlan)
	}
	failedPrune := corruptRestore
	failedPrune.CorruptTailPruned = false
	failedPrune.PruneError = errors.New("pebble: prune write failed")
	if !failedPrune.UnresolvedFailure(false) || !failedPrune.UnresolvedFailure(true) {
		t.Fatalf("failed prune must remain unresolved regardless of pruneAttempted: %+v", failedPrune)
	}
	failedReady := corruptRestore
	failedReady.CorruptTailPruned = false
	failedReady.ReadyRefreshError = errors.New("pebble: ready progress write failed")
	if !failedReady.UnresolvedFailure(false) || !failedReady.UnresolvedFailure(true) {
		t.Fatalf("failed Ready refresh must remain unresolved regardless of pruneAttempted: %+v", failedReady)
	}
	unprunedCorrupt := restore
	unprunedCorrupt.ReadError = errors.New("rawdb: sync staged block key 7 contains block 8")
	unprunedCorrupt.CorruptTailPruned = false
	if !unprunedCorrupt.UnresolvedFailure(false) {
		t.Fatalf("unpruned corrupt row without pruneAttempted must remain unresolved: %+v", unprunedCorrupt)
	}
}

func TestApplyStagedBodyRestoreSettlementPlan(t *testing.T) {
	hash := tcommon.Hash{0x04}
	plan := StagedBodyRestoreSettlementPlan{
		Steps: []StagedBodyRestoreSettlementStep{
			{Action: StagedBodyRestoreSetTargetHead, TargetHead: 9},
			{Action: StagedBodyRestoreSettlementStepAction(255)},
			{Action: StagedBodyRestorePruneStaleTail, PruneFrom: 5, LastRestoredNum: 4, LastRestoredHash: hash, HaveLastRestored: true},
		},
	}
	var applier recordingStagedBodyRestoreSettlementApplier

	got := ApplyStagedBodyRestoreSettlementPlan(plan, &applier)
	wantCalls := []recordedStagedBodyRestoreSettlementCall{
		{action: StagedBodyRestoreSetTargetHead, target: 9},
		{action: StagedBodyRestorePruneStaleTail, from: 5, last: 4, hash: hash, haveLast: true},
	}
	if !reflect.DeepEqual(applier.calls, wantCalls) {
		t.Fatalf("calls = %+v, want %+v", applier.calls, wantCalls)
	}
	wantApplied := []StagedBodyRestoreSettlementStepAction{
		StagedBodyRestoreSetTargetHead,
		StagedBodyRestorePruneStaleTail,
	}
	if !reflect.DeepEqual(got.AppliedSteps, wantApplied) {
		t.Fatalf("applied steps = %+v, want %+v", got.AppliedSteps, wantApplied)
	}
	if !reflect.DeepEqual(got.UnknownSteps, []StagedBodyRestoreSettlementStepAction{StagedBodyRestoreSettlementStepAction(255)}) {
		t.Fatalf("unknown steps = %+v, want [255]", got.UnknownSteps)
	}

	if nilResult := ApplyStagedBodyRestoreSettlementPlan(plan, nil); len(nilResult.AppliedSteps) != 0 || len(nilResult.UnknownSteps) != 0 {
		t.Fatalf("nil applier result = %+v, want empty", nilResult)
	}
}

type recordedStagedBodyRestoreSettlementCall struct {
	action   StagedBodyRestoreSettlementStepAction
	target   uint64
	from     uint64
	last     uint64
	hash     tcommon.Hash
	haveLast bool
}

type recordingStagedBodyRestoreSettlementApplier struct {
	calls []recordedStagedBodyRestoreSettlementCall
}

func (a *recordingStagedBodyRestoreSettlementApplier) SetStagedBodyRestoreTargetHead(targetHead uint64) {
	a.calls = append(a.calls, recordedStagedBodyRestoreSettlementCall{
		action: StagedBodyRestoreSetTargetHead,
		target: targetHead,
	})
}

func (a *recordingStagedBodyRestoreSettlementApplier) PruneStaleStagedBodyTail(from uint64, lastRestoredNum uint64, lastRestoredHash tcommon.Hash, haveLastRestored bool) {
	a.calls = append(a.calls, recordedStagedBodyRestoreSettlementCall{
		action:   StagedBodyRestorePruneStaleTail,
		from:     from,
		last:     lastRestoredNum,
		hash:     lastRestoredHash,
		haveLast: haveLastRestored,
	})
}

func stagedRows(rows []rawdb.SyncStagedBlockRow, err error) StagedBodyIterator {
	return func(start uint64, fn func(rawdb.SyncStagedBlockRow) (bool, error)) error {
		for _, row := range rows {
			if row.Number < start {
				continue
			}
			cont, callErr := fn(row)
			if callErr != nil {
				return callErr
			}
			if !cont {
				return nil
			}
		}
		return err
	}
}

func stagedRestoreRow(t *testing.T, block *types.Block) rawdb.SyncStagedBlockRow {
	t.Helper()
	raw, err := block.Marshal()
	if err != nil {
		t.Fatalf("marshal block %d: %v", block.Number(), err)
	}
	return rawdb.SyncStagedBlockRow{Number: block.Number(), Hash: block.Hash(), Raw: raw}
}

func TestNET23_RestoreStagedBodiesTransientReadErrorPreservesSuffix(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	for n := int64(2); n <= 10; n++ {
		if err := rawdb.WriteSyncStagedBlock(db, testBufferedBlock(n)); err != nil {
			t.Fatalf("stage block %d: %v", n, err)
		}
	}
	transientErr := errors.New("transient pebble iterator io error")
	buffer := map[uint64]BufferedBlock{}
	hashes := map[tcommon.Hash]struct{}{}
	path := NewBlockPath()

	got := RestoreStagedBodies(2, 10, 1, buffer, hashes, &path, func(start uint64, fn func(rawdb.SyncStagedBlockRow) (bool, error)) error {
		seen := 0
		err := rawdb.IterateSyncStagedBlocksFrom(db, start, func(row rawdb.SyncStagedBlockRow) (bool, error) {
			seen++
			if seen > 2 {
				return false, transientErr
			}
			return fn(row)
		})
		return err
	})
	if !errors.Is(got.ReadError, transientErr) {
		t.Fatalf("ReadError = %v, want %v", got.ReadError, transientErr)
	}
	if got.NeedPruneTail {
		t.Fatalf("NeedPruneTail = true (PruneFrom=%d), want false on transient iterator error", got.PruneFrom)
	}
	if got.Restored != 2 || got.LastRestoredNum != 3 || got.NextExpected != 4 {
		t.Fatalf("restore result = %+v, want restored blocks 2..3 and NextExpected=4", got)
	}
	plan := PlanStagedBodyRestoreSettlement(got, true)
	for _, step := range plan.Steps {
		if step.Action == StagedBodyRestorePruneStaleTail {
			t.Fatalf("settlement plan unexpectedly scheduled tail prune on transient read error: %+v", plan)
		}
	}
	// Verify blocks 4..10 remain completely intact in DB.
	for n := uint64(4); n <= 10; n++ {
		if _, ok, err := rawdb.ReadSyncStagedBlock(db, n); err != nil || !ok {
			t.Fatalf("valid staged block %d missing after transient read error: ok=%v err=%v", n, ok, err)
		}
	}
}

func BenchmarkRestoreStagedBodies(b *testing.B) {
	const numBlocks = 100
	rows := make([]rawdb.SyncStagedBlockRow, 0, numBlocks)
	for i := int64(1); i <= numBlocks; i++ {
		txs := make([]*corepb.Transaction, 20)
		for j := range txs {
			txs[j] = &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Timestamp:  i*3000 + int64(j),
					Expiration: i*3000 + 60000,
					Data:       make([]byte, 128),
				},
				Signature: [][]byte{make([]byte, 65)},
			}
		}
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:    i,
					Timestamp: i * 3000,
				},
			},
			Transactions: txs,
		})
		raw, err := blk.Marshal()
		if err != nil {
			b.Fatalf("marshal block %d: %v", i, err)
		}
		rows = append(rows, rawdb.SyncStagedBlockRow{
			Number: blk.Number(),
			Hash:   blk.Hash(),
			Raw:    raw,
		})
	}
	iter := stagedRows(rows, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buffer := make(map[uint64]BufferedBlock, numBlocks)
		hashes := make(map[tcommon.Hash]struct{}, numBlocks)
		path := NewBlockPath()
		res := RestoreStagedBodies(1, numBlocks, 0, buffer, hashes, &path, iter)
		if res.Restored != numBlocks || res.InvalidError != nil || res.ReadError != nil {
			b.Fatalf("unexpected restore result: %+v", res)
		}
	}
}
