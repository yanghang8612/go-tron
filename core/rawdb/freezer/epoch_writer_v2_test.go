package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var v2EpochTestTables = map[string]TableConfig{
	v2EpochTableBodies:     {NoSnappy: true},
	v2EpochTableTxInfos:    {NoSnappy: true},
	v2EpochTableStateRoots: {NoSnappy: true},
}

type epochFixtureBlock struct {
	body      []byte
	txInfo    []byte
	stateRoot []byte
	txHashes  [][32]byte
}

func makeEpochFixtureBlocks(start, count uint64) []epochFixtureBlock {
	out := make([]epochFixtureBlock, count)
	bodyTemplate := bytes.Repeat([]byte("tron-block-body-smart-contract-transfer-"), 400)
	for i := uint64(0); i < count; i++ {
		blk := start + i
		var suffix [16]byte
		binary.BigEndian.PutUint64(suffix[0:8], blk)
		binary.BigEndian.PutUint64(suffix[8:16], blk*31+17)
		body := append(append([]byte(nil), bodyTemplate...), suffix[:]...)
		txInfo := append([]byte("tx-info-block-"), suffix[:]...)

		var root []byte
		if blk%5 != 0 {
			root = make([]byte, 32)
			binary.BigEndian.PutUint64(root[0:8], blk)
			binary.BigEndian.PutUint64(root[24:32], blk^0xA5A5A5A5)
		}

		// Mix empty-tx blocks (e.g. genesis / sparse) and multi-tx blocks.
		var txHashes [][32]byte
		if blk%7 != 0 {
			nTx := int(blk%4) + 1
			txHashes = make([][32]byte, nTx)
			for idx := 0; idx < nTx; idx++ {
				binary.BigEndian.PutUint64(txHashes[idx][0:8], (blk*97+uint64(idx)+1)<<12)
				binary.BigEndian.PutUint64(txHashes[idx][8:16], blk)
				binary.BigEndian.PutUint64(txHashes[idx][24:32], uint64(idx+1000))
			}
		}
		out[i] = epochFixtureBlock{
			body:      body,
			txInfo:    txInfo,
			stateRoot: root,
			txHashes:  txHashes,
		}
	}
	return out
}

func newV2EpochTestFreezer(t *testing.T, dir string) *Freezer {
	t.Helper()
	f, err := NewFreezer(dir, "", false, 0, v2EpochTestTables)
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	return f
}

func writeTestV2Epoch(t *testing.T, f *Freezer, start, count uint64, frameBlocks uint32, blocks []epochFixtureBlock, withDict bool) V2MigrationResult {
	t.Helper()
	var dict []byte
	if withDict {
		var err error
		dict, err = TrainV2BodiesDictionary(start, count, func(n uint64) ([]byte, error) {
			return blocks[n-start].body, nil
		})
		if err != nil {
			t.Fatalf("TrainV2BodiesDictionary(%d,%d): %v", start, count, err)
		}
		if len(dict) == 0 {
			t.Fatalf("expected non-empty trained dictionary for realistic bodies corpus")
		}
	}
	w, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
		StartBlock:                 start,
		Count:                      count,
		FrameBlocks:                frameBlocks,
		BodiesDict:                 dict,
		CompressionWorkers:         4,
		TransactionIndexPrefixBits: 8,
		TxInfoIDsCompacted:         true,
	})
	if err != nil {
		t.Fatalf("BeginDirectV2Epoch(%d,%d): %v", start, count, err)
	}
	defer w.Abort()
	for i, blk := range blocks {
		if err := w.AppendBlock(start+uint64(i), blk.body, blk.txInfo, blk.stateRoot, blk.txHashes); err != nil {
			t.Fatalf("AppendBlock(%d): %v", start+uint64(i), err)
		}
	}
	res, err := w.CommitAndInstall(context.Background())
	if err != nil {
		t.Fatalf("CommitAndInstall(%d,%d): %v", start, count, err)
	}
	return res
}

func assertFreezerBlocksAndTxIndex(t *testing.T, f *Freezer, start uint64, blocks []epochFixtureBlock) {
	t.Helper()
	for i, blk := range blocks {
		num := start + uint64(i)
		gotBody, err := f.Ancient(v2EpochTableBodies, num)
		if err != nil || !bytes.Equal(gotBody, blk.body) {
			t.Fatalf("body[%d] err=%v match=%v", num, err, bytes.Equal(gotBody, blk.body))
		}
		gotInfo, err := f.Ancient(v2EpochTableTxInfos, num)
		if err != nil || !bytes.Equal(gotInfo, blk.txInfo) {
			t.Fatalf("txInfo[%d] err=%v match=%v", num, err, bytes.Equal(gotInfo, blk.txInfo))
		}
		gotRoot, err := f.Ancient(v2EpochTableStateRoots, num)
		if err != nil || !bytes.Equal(gotRoot, blk.stateRoot) {
			t.Fatalf("stateRoot[%d] err=%v match=%v", num, err, bytes.Equal(gotRoot, blk.stateRoot))
		}
		for txIdx, h := range blk.txHashes {
			cands, err := f.TransactionIndexCandidates(h)
			if err != nil {
				t.Fatalf("TransactionIndexCandidates(%d,%d): %v", num, txIdx, err)
			}
			wantLoc := transactionLocationMarker | (num << transactionLocationOrdinalBits) | uint64(txIdx)
			found := false
			for _, loc := range cands {
				if loc == wantLoc {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("tx (%d,%d) location %x not found in candidates %x", num, txIdx, wantLoc, cands)
			}
		}
	}
}

func TestV2EpochWriter_FullEpochWithDictAndTxIndex(t *testing.T) {
	dir := t.TempDir()
	f := newV2EpochTestFreezer(t, dir)

	epoch0 := makeEpochFixtureBlocks(0, 128)
	epoch1 := makeEpochFixtureBlocks(128, 128)

	res0 := writeTestV2Epoch(t, f, 0, 128, 32, epoch0, true)
	if res0.Start != 0 || res0.End != 128 || res0.TransactionIndexRuns != 1 {
		t.Fatalf("unexpected epoch0 result: %+v", res0)
	}
	res1 := writeTestV2Epoch(t, f, 128, 128, 32, epoch1, true)
	if res1.Start != 128 || res1.End != 256 || res1.TransactionIndexRuns != 1 {
		t.Fatalf("unexpected epoch1 result: %+v", res1)
	}

	if f.V2Coverage() != 256 || f.TransactionIndexCoverage() != 256 || f.TransactionIndexRunCount() != 2 {
		t.Fatalf("cov/txCov/runs = %d/%d/%d, want 256/256/2",
			f.V2Coverage(), f.TransactionIndexCoverage(), f.TransactionIndexRunCount())
	}
	assertFreezerBlocksAndTxIndex(t, f, 0, epoch0)
	assertFreezerBlocksAndTxIndex(t, f, 128, epoch1)

	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from disk and verify full durability (including trained Zstd dicts + tx-index V4).
	f2 := newV2EpochTestFreezer(t, dir)
	defer f2.Close()
	if f2.V2Coverage() != 256 || f2.TransactionIndexCoverage() != 256 || f2.TransactionIndexRunCount() != 2 {
		t.Fatalf("reopened cov/txCov/runs = %d/%d/%d, want 256/256/2",
			f2.V2Coverage(), f2.TransactionIndexCoverage(), f2.TransactionIndexRunCount())
	}
	assertFreezerBlocksAndTxIndex(t, f2, 0, epoch0)
	assertFreezerBlocksAndTxIndex(t, f2, 128, epoch1)
}

func TestV2EpochWriter_OffLockConcurrency(t *testing.T) {
	dir := t.TempDir()
	f := newV2EpochTestFreezer(t, dir)
	defer f.Close()

	epoch0 := makeEpochFixtureBlocks(0, 64)
	epoch1 := makeEpochFixtureBlocks(64, 64)
	epoch2 := makeEpochFixtureBlocks(128, 64)

	writeTestV2Epoch(t, f, 0, 64, 16, epoch0, false)
	writeTestV2Epoch(t, f, 64, 64, 16, epoch1, false)
	if f.TransactionIndexRunCount() != 2 {
		t.Fatalf("runs before open epoch2 = %d, want 2", f.TransactionIndexRunCount())
	}

	// Open epoch 2 and append half of its blocks. While V2EpochWriter is open,
	// v2Migrate and writeLock MUST NOT be held.
	w, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
		StartBlock:                 128,
		Count:                      64,
		FrameBlocks:                16,
		CompressionWorkers:         2,
		TransactionIndexPrefixBits: 8,
	})
	if err != nil {
		t.Fatalf("BeginDirectV2Epoch(128): %v", err)
	}
	defer w.Abort()

	for i := 0; i < 32; i++ {
		blk := epoch2[i]
		if err := w.AppendBlock(128+uint64(i), blk.body, blk.txInfo, blk.stateRoot, blk.txHashes); err != nil {
			t.Fatalf("AppendBlock(%d): %v", 128+i, err)
		}
	}

	// 1) TryDirectV2AppendStatus MUST succeed immediately while V2EpochWriter is open.
	cov, canAppend, observed := f.TryDirectV2AppendStatus()
	if !observed || cov != 128 || !canAppend {
		t.Fatalf("TryDirectV2AppendStatus while epoch open = (cov=%d can=%v obs=%v), want (128,true,true)",
			cov, canAppend, observed)
	}

	// 2) Concurrent Ancient reads on earlier epochs MUST succeed.
	gotBody, err := f.Ancient(v2EpochTableBodies, 42)
	if err != nil || !bytes.Equal(gotBody, epoch0[42].body) {
		t.Fatalf("concurrent Ancient read failed: err=%v", err)
	}

	// 3) Off-lock tx-index geometric compaction MUST succeed concurrently while
	//    V2EpochWriter holds v2BuildMu, without deadlocking or invalidating epoch 2!
	compactStats, err := f.CompactTransactionIndexTailWithStatsContext(context.Background())
	if err != nil {
		t.Fatalf("concurrent CompactTransactionIndexTailWithStatsContext: %v", err)
	}
	if !compactStats.Merged || f.TransactionIndexRunCount() != 1 {
		t.Fatalf("expected concurrent compaction merge to 1 run, got stats=%+v runs=%d",
			compactStats, f.TransactionIndexRunCount())
	}

	// 4) Finish streaming epoch 2 and install cleanly on top of the compacted [0,128) run.
	for i := 32; i < 64; i++ {
		blk := epoch2[i]
		if err := w.AppendBlock(128+uint64(i), blk.body, blk.txInfo, blk.stateRoot, blk.txHashes); err != nil {
			t.Fatalf("AppendBlock(%d): %v", 128+i, err)
		}
	}
	if _, err := w.CommitAndInstall(context.Background()); err != nil {
		t.Fatalf("CommitAndInstall after concurrent compaction: %v", err)
	}
	if f.V2Coverage() != 192 || f.TransactionIndexCoverage() != 192 || f.TransactionIndexRunCount() != 2 {
		t.Fatalf("post-install cov/txCov/runs = %d/%d/%d, want 192/192/2",
			f.V2Coverage(), f.TransactionIndexCoverage(), f.TransactionIndexRunCount())
	}
	assertFreezerBlocksAndTxIndex(t, f, 0, epoch0)
	assertFreezerBlocksAndTxIndex(t, f, 64, epoch1)
	assertFreezerBlocksAndTxIndex(t, f, 128, epoch2)
}

func TestV2EpochWriter_AbortAndErrorHandling(t *testing.T) {
	dir := t.TempDir()
	f := newV2EpochTestFreezer(t, dir)
	defer f.Close()

	blocks := makeEpochFixtureBlocks(0, 32)

	// 1) Abort mid-epoch cleans temp files and releases v2BuildMu cleanly.
	w, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
		StartBlock:                 0,
		Count:                      32,
		FrameBlocks:                8,
		CompressionWorkers:         2,
		TransactionIndexPrefixBits: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.AppendBlock(1, blocks[1].body, blocks[1].txInfo, blocks[1].stateRoot, blocks[1].txHashes); err == nil {
		t.Fatal("expected out-of-order block error")
	}
	if err := w.AppendBlock(0, nil, blocks[0].txInfo, blocks[0].stateRoot, blocks[0].txHashes); err == nil {
		t.Fatal("expected empty body error")
	}
	if err := w.AppendBlock(0, blocks[0].body, blocks[0].txInfo, []byte{1, 2, 3}, blocks[0].txHashes); err == nil {
		t.Fatal("expected invalid state root length error")
	}
	for i := 0; i < 10; i++ {
		if err := w.AppendBlock(uint64(i), blocks[i].body, blocks[i].txInfo, blocks[i].stateRoot, blocks[i].txHashes); err != nil {
			t.Fatal(err)
		}
	}
	w.Abort()
	w.Abort() // idempotent

	if f.V2Coverage() != 0 || f.TransactionIndexCoverage() != 0 {
		t.Fatalf("Abort mutated coverage: v2=%d tx=%d", f.V2Coverage(), f.TransactionIndexCoverage())
	}
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.Contains(d.Name(), ".tmp") {
			t.Errorf("leftover temp file after Abort: %s", path)
		}
		return nil
	})

	// 2) Incomplete CommitAndInstall fails cleanly and releases v2BuildMu.
	w2, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
		StartBlock:                 0,
		Count:                      32,
		FrameBlocks:                8,
		TransactionIndexPrefixBits: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := w2.AppendBlock(0, blocks[0].body, blocks[0].txInfo, blocks[0].stateRoot, blocks[0].txHashes); err != nil {
		t.Fatal(err)
	}
	if _, err := w2.CommitAndInstall(context.Background()); err == nil {
		t.Fatal("expected incomplete epoch error")
	}

	// 3) BeforeTransactionIndexPublish failure cleans unpublished .gtxi without leaving orphan.
	injectErr := errors.New("injected prerequisite failure")
	w3, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
		StartBlock:                    0,
		Count:                         32,
		FrameBlocks:                   8,
		TransactionIndexPrefixBits:    8,
		BeforeTransactionIndexPublish: func() error { return injectErr },
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, blk := range blocks {
		if err := w3.AppendBlock(uint64(i), blk.body, blk.txInfo, blk.stateRoot, blk.txHashes); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w3.CommitAndInstall(context.Background()); !errors.Is(err, injectErr) {
		t.Fatalf("BeforeTransactionIndexPublish err = %v, want %v", err, injectErr)
	}
	txRunPath := TransactionIndexRunPath(dir, 0, 32)
	if _, statErr := os.Stat(txRunPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("unpublished tx-index file %s should be removed on prerequisite failure, statErr=%v", txRunPath, statErr)
	}
}

func TestV2EpochWriter_StickyErrorFailClosed(t *testing.T) {
	dir := t.TempDir()
	f := newV2EpochTestFreezer(t, dir)
	defer f.Close()

	blocks := makeEpochFixtureBlocks(0, 32)
	w, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
		StartBlock:                 0,
		Count:                      32,
		FrameBlocks:                8,
		TransactionIndexPrefixBits: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()

	if err := w.AppendBlock(0, blocks[0].body, blocks[0].txInfo, blocks[0].stateRoot, blocks[0].txHashes); err != nil {
		t.Fatalf("AppendBlock(0): %v", err)
	}

	// Simulate a mid-write failure in txInfos after bodies.appendRecord succeeds.
	w.txInfos.aborted = true
	firstErr := w.AppendBlock(1, blocks[1].body, blocks[1].txInfo, blocks[1].stateRoot, blocks[1].txHashes)
	if firstErr == nil {
		t.Fatal("expected mid-write error when txInfos writer is aborted")
	}

	// Retry on the same block MUST fail closed with the sticky error rather than
	// advancing bodies ahead of txInfos.
	retryErr := w.AppendBlock(1, blocks[1].body, blocks[1].txInfo, blocks[1].stateRoot, blocks[1].txHashes)
	if !errors.Is(retryErr, firstErr) {
		t.Fatalf("retry AppendBlock err = %v, want sticky err %v", retryErr, firstErr)
	}

	// CommitAndInstall MUST also fail closed with the sticky error and leave coverage unchanged.
	if _, commitErr := w.CommitAndInstall(context.Background()); !errors.Is(commitErr, firstErr) {
		t.Fatalf("CommitAndInstall err = %v, want sticky err %v", commitErr, firstErr)
	}
	if f.V2Coverage() != 0 || f.TransactionIndexCoverage() != 0 {
		t.Fatalf("sticky error mutated coverage: v2=%d tx=%d", f.V2Coverage(), f.TransactionIndexCoverage())
	}
}

func TestV2EpochWriter_ZeroTransactionEpoch(t *testing.T) {
	dir := t.TempDir()
	f := newV2EpochTestFreezer(t, dir)
	defer f.Close()

	// Entire epoch of 64 empty blocks (0 transactions across all blocks, like early genesis epochs).
	blocks := make([]epochFixtureBlock, 64)
	for i := range blocks {
		blocks[i] = epochFixtureBlock{
			body:      []byte("empty-genesis-block-body"),
			txInfo:    nil,
			stateRoot: make([]byte, 32),
			txHashes:  nil,
		}
	}
	res := writeTestV2Epoch(t, f, 0, 64, 16, blocks, false)
	if res.Start != 0 || res.End != 64 || res.TransactionIndexRows != 0 || res.TransactionIndexRuns != 1 {
		t.Fatalf("unexpected zero-tx epoch result: %+v", res)
	}
	if f.V2Coverage() != 64 || f.TransactionIndexCoverage() != 64 || f.TransactionIndexRunCount() != 1 {
		t.Fatalf("zero-tx cov/txCov/runs = %d/%d/%d, want 64/64/1",
			f.V2Coverage(), f.TransactionIndexCoverage(), f.TransactionIndexRunCount())
	}
	gotBody, err := f.Ancient(v2EpochTableBodies, 0)
	if err != nil || !bytes.Equal(gotBody, blocks[0].body) {
		t.Fatalf("zero-tx body[0] mismatch: err=%v", err)
	}
	cands, err := f.TransactionIndexCandidates([32]byte{1, 2, 3})
	if err != nil || len(cands) != 0 {
		t.Fatalf("zero-tx lookup = (%v, %v), want empty/nil", cands, err)
	}
}

func TestCompactTransactionIndex_OffLockConcurrentPublishAndTailExpiry(t *testing.T) {
	publishRun := func(t *testing.T, dir string, start, end uint64) {
		t.Helper()
		var h [32]byte
		binary.BigEndian.PutUint64(h[0:8], (start+1)<<16)
		binary.BigEndian.PutUint64(h[24:32], end)
		res, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: start,
			EndBlock:   end,
			Iterate: transactionIndexTestIterator([]TransactionIndexEntry{{
				Hash:     h,
				Location: transactionLocationMarker | (start << transactionLocationOrdinalBits),
			}}),
		})
		if err != nil {
			t.Fatalf("build run [%d,%d): %v", start, end, err)
		}
		if err := PublishTransactionIndexRun(dir, res); err != nil {
			t.Fatalf("publish run [%d,%d): %v", start, end, err)
		}
	}

	t.Run("concurrent_append_and_tail_expiry_shifted_index", func(t *testing.T) {
		dir := t.TempDir()
		// Create 3 runs: [0,10), [10,20), [20,30). Priority 1 picks rightmost equal-level pair: [10,20)+[20,30) at index 1.
		publishRun(t, dir, 0, 10)
		publishRun(t, dir, 10, 20)
		publishRun(t, dir, 20, 30)

		prepared, ok, err := prepareTransactionIndexMergeContext(context.Background(), dir, 0)
		if err != nil || !ok {
			t.Fatalf("prepareTransactionIndexMergeContext: ok=%v err=%v", ok, err)
		}
		if prepared.left.StartBlock != 10 || prepared.right.EndBlock != 30 {
			t.Fatalf("prepared pair = [%d,%d)+[%d,%d), want [10,20)+[20,30)",
				prepared.left.StartBlock, prepared.left.EndBlock, prepared.right.StartBlock, prepared.right.EndBlock)
		}

		// Simulate BOTH concurrent tail expiry of [0,10) (shifting pair index 1 -> 0)
		// AND concurrent append of [30,40) at the tail while Phase 2 was off-lock!
		if _, _, err := ExpireTransactionIndexTail(dir, 10); err != nil {
			t.Fatalf("ExpireTransactionIndexTail(10): %v", err)
		}
		publishRun(t, dir, 30, 40)

		// Phase 3 block-range CAS MUST locate [10,20)+[20,30) at shifted index 0 and succeed!
		mergedDecl, mergeIdx, err := publishPreparedTransactionIndexMergeContext(context.Background(), dir, prepared)
		if err != nil {
			t.Fatalf("publishPreparedTransactionIndexMergeContext after concurrent shift: %v", err)
		}
		if mergeIdx != 0 || mergedDecl.StartBlock != 10 || mergedDecl.EndBlock != 30 {
			t.Fatalf("unexpected publish outcome: idx=%d decl=%+v", mergeIdx, mergedDecl)
		}

		store, err := OpenTransactionIndexStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		if store.Tail() != 10 || store.Coverage() != 40 || len(store.runs) != 2 {
			t.Fatalf("post-CAS store tail=%d cov=%d runs=%d, want 10/40/2",
				store.Tail(), store.Coverage(), len(store.runs))
		}
	})

	t.Run("concurrent_expiry_of_prepared_pair_cleans_orphan", func(t *testing.T) {
		dir := t.TempDir()
		publishRun(t, dir, 0, 10)
		publishRun(t, dir, 10, 20)

		prepared, ok, err := prepareTransactionIndexMergeContext(context.Background(), dir, 0)
		if err != nil || !ok {
			t.Fatalf("prepare: ok=%v err=%v", ok, err)
		}

		// Expire [0,10) while merge [0,10)+[10,20) is off-lock.
		if _, _, err := ExpireTransactionIndexTail(dir, 10); err != nil {
			t.Fatalf("ExpireTransactionIndexTail(10): %v", err)
		}

		if _, _, err := publishPreparedTransactionIndexMergeContext(context.Background(), dir, prepared); err == nil {
			t.Fatal("expected error publishing merge whose left run was expired")
		}
		// Unpublished merged .gtxi MUST be removed cleanly.
		if _, statErr := os.Stat(prepared.result.Path); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected unpublished merged file %s to be deleted, statErr=%v", prepared.result.Path, statErr)
		}
	})

	t.Run("canceled_ctx_between_phase2_and_phase3_cleans_orphan", func(t *testing.T) {
		dir := t.TempDir()
		publishRun(t, dir, 0, 10)
		publishRun(t, dir, 10, 20)

		prepared, ok, err := prepareTransactionIndexMergeContext(context.Background(), dir, 0)
		if err != nil || !ok {
			t.Fatalf("prepare: ok=%v err=%v", ok, err)
		}
		if _, statErr := os.Stat(prepared.result.Path); statErr != nil {
			t.Fatalf("expected prepared merged file %s to exist before Phase 3: %v", prepared.result.Path, statErr)
		}

		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := publishPreparedTransactionIndexMergeContext(cancelCtx, dir, prepared); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Phase 3 err = %v, want context.Canceled", err)
		}
		if _, statErr := os.Stat(prepared.result.Path); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected canceled Phase 3 unpublished file %s to be deleted, statErr=%v", prepared.result.Path, statErr)
		}
	})

	t.Run("range_mismatch_in_phase3_cleans_orphan", func(t *testing.T) {
		dir := t.TempDir()
		publishRun(t, dir, 0, 10)
		publishRun(t, dir, 10, 20)

		prepared, ok, err := prepareTransactionIndexMergeContext(context.Background(), dir, 0)
		if err != nil || !ok {
			t.Fatalf("prepare: ok=%v err=%v", ok, err)
		}
		prepared.result.Rows++ // corrupt expected row count to fail Phase 3 range/row check
		if _, _, err := publishPreparedTransactionIndexMergeContext(context.Background(), dir, prepared); err == nil {
			t.Fatal("expected range/row mismatch error in Phase 3")
		}
		if _, statErr := os.Stat(prepared.result.Path); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected mismatched Phase 3 unpublished file %s to be deleted, statErr=%v", prepared.result.Path, statErr)
		}
	})
}

func TestV2EpochWriter_ReconcileUnresolvedV2Publication(t *testing.T) {
	t.Run("fused_txindex_publish_failure_recovers_in_process", func(t *testing.T) {
		dir := t.TempDir()
		f := newV2EpochTestFreezer(t, dir)
		defer f.Close()

		epoch0 := makeEpochFixtureBlocks(0, 64)
		epoch1 := makeEpochFixtureBlocks(64, 64)

		// Fail fused tx-index publish strictly AFTER V2 manifest [0, 64) becomes durable.
		injectErr := errors.New("injected fused tx-index publish failure")
		w0, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
			StartBlock:                    0,
			Count:                         64,
			FrameBlocks:                   16,
			CompressionWorkers:            2,
			TransactionIndexPrefixBits:    8,
			BeforeTransactionIndexPublish: func() error { return injectErr },
		})
		if err != nil {
			t.Fatalf("BeginDirectV2Epoch(0): %v", err)
		}
		for i, blk := range epoch0 {
			if err := w0.AppendBlock(uint64(i), blk.body, blk.txInfo, blk.stateRoot, blk.txHashes); err != nil {
				t.Fatalf("AppendBlock(%d): %v", i, err)
			}
		}
		if _, err := w0.CommitAndInstall(context.Background()); !errors.Is(err, injectErr) {
			t.Fatalf("CommitAndInstall err = %v, want %v", err, injectErr)
		}

		// Precondition for P1-04: v2PublishPending == true while live V2Coverage == live txCov == 0!
		if !f.HasUnresolvedV2Publication() || f.V2Coverage() != 0 || f.TransactionIndexCoverage() != 0 {
			t.Fatalf("post-failure state: unresolved=%v v2Cov=%d txCov=%d, want true/0/0",
				f.HasUnresolvedV2Publication(), f.V2Coverage(), f.TransactionIndexCoverage())
		}
		if _, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
			StartBlock: 0, Count: 64, FrameBlocks: 16, TransactionIndexPrefixBits: 8,
		}); !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("BeginDirectV2Epoch while unresolved err = %v, want ErrUnresolvedV2Publication", err)
		}

		// ReconcileUnresolvedV2Publication MUST install durable V2 [0, 64) in-process
		// and clear v2PublishPending so tx-index recovery & subsequent epochs proceed!
		reconciled, err := f.ReconcileUnresolvedV2Publication(context.Background())
		if err != nil || !reconciled {
			t.Fatalf("ReconcileUnresolvedV2Publication = (%v, %v), want (true, nil)", reconciled, err)
		}
		if f.HasUnresolvedV2Publication() || f.V2Coverage() != 64 || f.TransactionIndexCoverage() != 0 {
			t.Fatalf("post-reconcile state: unresolved=%v v2Cov=%d txCov=%d, want false/64/0",
				f.HasUnresolvedV2Publication(), f.V2Coverage(), f.TransactionIndexCoverage())
		}
		// Idempotent second call is a clean no-op.
		if again, err := f.ReconcileUnresolvedV2Publication(context.Background()); err != nil || again {
			t.Fatalf("second ReconcileUnresolvedV2Publication = (%v, %v), want (false, nil)", again, err)
		}

		// Rebuild & publish missing [0, 64) tx-index run, then freeze epoch 1 [64, 128) on the SAME Freezer.
		var entries []TransactionIndexEntry
		for i, blk := range epoch0 {
			for ord, h := range blk.txHashes {
				entries = append(entries, TransactionIndexEntry{
					Hash:     h,
					Location: transactionLocationMarker | (uint64(i) << transactionLocationOrdinalBits) | uint64(ord),
				})
			}
		}
		txRes, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, 0, 64), TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: 0,
			EndBlock:   64,
			Iterate:    transactionIndexTestIterator(entries),
		})
		if err != nil {
			t.Fatalf("BuildTransactionIndexRun(0,64): %v", err)
		}
		if err := f.PublishTransactionIndexRun(txRes); err != nil {
			t.Fatalf("PublishTransactionIndexRun(0,64): %v", err)
		}
		writeTestV2Epoch(t, f, 64, 64, 16, epoch1, false)
		if f.V2Coverage() != 128 || f.TransactionIndexCoverage() != 128 {
			t.Fatalf("post-epoch1 cov/txCov = %d/%d, want 128/128", f.V2Coverage(), f.TransactionIndexCoverage())
		}
		assertFreezerBlocksAndTxIndex(t, f, 0, epoch0)
		assertFreezerBlocksAndTxIndex(t, f, 64, epoch1)
	})

	t.Run("txindex_published_then_install_failed_recovers_both", func(t *testing.T) {
		dir := t.TempDir()
		f := newV2EpochTestFreezer(t, dir)
		defer f.Close()

		epoch0 := makeEpochFixtureBlocks(0, 64)
		w0, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
			StartBlock:                 0,
			Count:                      64,
			FrameBlocks:                16,
			CompressionWorkers:         2,
			TransactionIndexPrefixBits: 8,
		})
		if err != nil {
			t.Fatal(err)
		}
		for i, blk := range epoch0 {
			if err := w0.AppendBlock(uint64(i), blk.body, blk.txInfo, blk.stateRoot, blk.txHashes); err != nil {
				t.Fatal(err)
			}
		}

		// Force the reload branch (liveTxStore == nil) and fail reload strictly
		// AFTER BOTH V2 manifest and tx-index manifest become durable on disk.
		f.v2Mu.Lock()
		if f.txIndex != nil {
			_ = f.txIndex.Close()
			f.txIndex = nil
		}
		f.v2Mu.Unlock()
		reloadErr := errors.New("injected tx-index reload failure")
		prevReload := openTransactionIndexStoreForReload
		openTransactionIndexStoreForReload = func(string) (*TransactionIndexStore, error) {
			return nil, reloadErr
		}
		_, commitErr := w0.CommitAndInstall(context.Background())
		openTransactionIndexStoreForReload = prevReload
		if !errors.Is(commitErr, reloadErr) {
			t.Fatalf("CommitAndInstall err = %v, want %v", commitErr, reloadErr)
		}
		if !f.HasUnresolvedV2Publication() || f.V2Coverage() != 0 || f.TransactionIndexCoverage() != 0 {
			t.Fatalf("post-reload-fail state: unresolved=%v v2Cov=%d txCov=%d",
				f.HasUnresolvedV2Publication(), f.V2Coverage(), f.TransactionIndexCoverage())
		}

		reconciled, err := f.ReconcileUnresolvedV2Publication(context.Background())
		if err != nil || !reconciled {
			t.Fatalf("ReconcileUnresolvedV2Publication = (%v, %v), want (true, nil)", reconciled, err)
		}
		if f.HasUnresolvedV2Publication() || f.V2Coverage() != 64 || f.TransactionIndexCoverage() != 64 {
			t.Fatalf("post-reconcile state: unresolved=%v v2Cov=%d txCov=%d, want false/64/64",
				f.HasUnresolvedV2Publication(), f.V2Coverage(), f.TransactionIndexCoverage())
		}
		assertFreezerBlocksAndTxIndex(t, f, 0, epoch0)
	})

	t.Run("unrecoverable_corrupt_segment_surfaces_clear_error", func(t *testing.T) {
		dir := t.TempDir()
		f := newV2EpochTestFreezer(t, dir)
		defer f.Close()

		epoch0 := makeEpochFixtureBlocks(0, 64)
		injectErr := errors.New("injected tx-index failure")
		w0, err := f.BeginDirectV2Epoch(context.Background(), V2EpochWriterOptions{
			StartBlock:                    0,
			Count:                         64,
			FrameBlocks:                   16,
			CompressionWorkers:            1,
			TransactionIndexPrefixBits:    8,
			BeforeTransactionIndexPublish: func() error { return injectErr },
		})
		if err != nil {
			t.Fatal(err)
		}
		for i, blk := range epoch0 {
			if err := w0.AppendBlock(uint64(i), blk.body, blk.txInfo, blk.stateRoot, blk.txHashes); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := w0.CommitAndInstall(context.Background()); !errors.Is(err, injectErr) {
			t.Fatalf("CommitAndInstall err = %v, want %v", err, injectErr)
		}

		// Corrupt the published bodies segment on disk so recovery MUST fail closed.
		segPath := filepath.Join(dir, "v2", v2EpochTableBodies, v2SegmentName(0, 64))
		if err := os.WriteFile(segPath, []byte("corrupt-v2-segment"), 0o644); err != nil {
			t.Fatal(err)
		}
		reconciled, err := f.ReconcileUnresolvedV2Publication(context.Background())
		if err == nil || reconciled {
			t.Fatalf("expected unrecoverable error on corrupt segment, got reconciled=%v err=%v", reconciled, err)
		}
		if !f.HasUnresolvedV2Publication() || f.V2Coverage() != 0 {
			t.Fatalf("failed reconcile must keep unresolved=true and v2Cov=0, got %v/%d",
				f.HasUnresolvedV2Publication(), f.V2Coverage())
		}
	})
}

func TestResolveV2EpochCompressionWorkers_NeverDoublesBudget(t *testing.T) {
	for _, budget := range []int{1, 2, 3, 4, 5, 6, 8, 12} {
		bodiesW, txInfoW := resolveV2EpochCompressionWorkers(budget, 0)
		if bodiesW < 1 || txInfoW < 1 {
			t.Fatalf("budget=%d produced invalid workers (%d, %d)", budget, bodiesW, txInfoW)
		}
		bg := 0
		if bodiesW > 1 {
			bg += bodiesW
		}
		if txInfoW > 1 {
			bg += txInfoW
		}
		if bg > budget {
			t.Fatalf("budget=%d spawned %d background workers (bodies=%d, txInfo=%d)", budget, bg, bodiesW, txInfoW)
		}
	}
}
