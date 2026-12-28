package snapshots

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
)

func TestBuildCallTraceSegmentFromJournal_GoldenParityVsLegacyDB(t *testing.T) {
	// Use 128-block test epoch and a tight max extent byte cap so epoch 0 spans
	// multiple .cjrn extents (testing multi-extent contiguous scanning).
	const epochBlocks = uint64(128)

	inlineAddr := testCTAddr(0x01)  // Tier 0: count = 1
	packedAddr := testCTAddr(0x02)  // Tier 1: count = ~200
	hotspotAddr := testCTAddr(0x03) // Tier 2: count > 4096 BigChunk!
	createdAddr := testCTAddr(0x44)
	bn128Addr := common.PrecompileAccountID(0x06)
	pqAddr := common.PrecompileAccountID(0x02000016)

	db := rawdb.NewMemoryDatabase()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:                     filepath.Join(t.TempDir(), "journal"),
		CallTracesEnabled:       true,
		CallTraceEpochBlocks:    epochBlocks,
		CallTraceMaxExtentBytes: 2 << 10, // force multi-extent split within one epoch
		SyncActive:              func() bool { return true },
	})
	if err != nil {
		t.Fatalf("archivejournal.Open: %v", err)
	}
	defer j.Close()

	records := make([]*rawdb.CallTraceBlockRecord, epochBlocks)
	beginTxNums := make([]uint64, epochBlocks)
	blockHashes := make(map[uint64]common.Hash, epochBlocks)
	frames := make([]archivejournal.FlushedBlockFrames, 0, epochBlocks)

	txCursor := uint64(1)
	for i := uint64(0); i < epochBlocks; i++ {
		blk := i // epoch 0 covers [0 .. epochBlocks-1]
		h := common.Hash{byte(blk >> 8), byte(blk), 0x77}
		blockHashes[blk] = h
		beginTxNums[i] = txCursor

		rec := &rawdb.CallTraceBlockRecord{BlockNum: blk}
		switch {
		case blk == 0 || blk == 3 || blk == epochBlocks-1:
			// Empty blocks (including genesis and terminal block).
			rec.TxCount = 0
		default:
			rec.TxCount = 50
			if blk == 5 {
				rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
					Addr: inlineAddr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom,
				})
			}
			if blk == 12 {
				rec.Entries = append(rec.Entries,
					rawdb.CallTraceBlockEntry{Addr: createdAddr, TxIndex: 3, Role: rawdb.CallTraceRoleTo},
					rawdb.CallTraceBlockEntry{Addr: createdAddr, TxIndex: 3, Role: rawdb.CallTraceRoleCreate},
				)
			}
			rec.Entries = append(rec.Entries,
				rawdb.CallTraceBlockEntry{Addr: packedAddr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
				rawdb.CallTraceBlockEntry{Addr: packedAddr, TxIndex: 1, Role: rawdb.CallTraceRoleTo},
			)
			for txIdx := uint32(0); txIdx < 40; txIdx++ {
				role := rawdb.CallTraceRoleTo
				if txIdx == 0 {
					role |= rawdb.CallTraceRoleFrom
				}
				rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
					Addr: hotspotAddr, TxIndex: txIdx, Role: role,
				})
			}
			if blk == 50 {
				rec.PrecompilePresenceMask |= common.PrecompileBitMaskFromAccountID(bn128Addr)
				rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
					Addr: bn128Addr, TxIndex: 7, Role: rawdb.CallTraceRoleTo | rawdb.CallTraceRolePrecompile | rawdb.CallTraceRolePrecompileOk,
				})
			}
			if blk == 100 {
				rec.PrecompilePresenceMask |= common.PrecompileBitMaskFromAccountID(pqAddr)
				rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
					Addr: pqAddr, TxIndex: 9, Role: rawdb.CallTraceRoleTo | rawdb.CallTraceRolePrecompile | rawdb.CallTraceRolePrecompileFail,
				})
			}
		}
		records[i] = rec
		if err := rawdb.WriteCallTraceBlock(db, rec); err != nil {
			t.Fatalf("WriteCallTraceBlock blk=%d: %v", blk, err)
		}
		frame, err := archivejournal.EncodeCallTraceBlockFrame(rec, h, txCursor)
		if err != nil {
			t.Fatalf("EncodeCallTraceBlockFrame blk=%d: %v", blk, err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{
			BlockNum:       blk,
			CallTraceFrame: frame,
		})
		txCursor += uint64(rec.TxCount) + 1
	}

	if err := j.AppendBlockFrames(frames); err != nil {
		t.Fatalf("AppendBlockFrames: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatalf("PublishAppended: %v", err)
	}

	epoch, handles, ok := j.NextSealedCallTraceEpoch()
	if !ok || epoch != 0 || len(handles) < 2 {
		t.Fatalf("NextSealedCallTraceEpoch: ok=%v epoch=%d handles=%d (want >=2 extents)", ok, epoch, len(handles))
	}
	defer func() {
		for _, h := range handles {
			h.Release()
		}
	}()

	// 1. Legacy DB reference build.
	legacyDir := t.TempDir()
	legacyRef, err := BuildCallTraceSegmentFromRawDB(
		context.Background(),
		db,
		legacyDir,
		0,
		epochBlocks-1,
		func(blk uint64) (uint64, error) { return beginTxNums[blk], nil },
		func(blk uint64) (common.Hash, error) { return blockHashes[blk], nil },
	)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRawDB: %v", err)
	}
	legacyBytes, err := os.ReadFile(filepath.Join(legacyDir, filepath.FromSlash(legacyRef.Path)))
	if err != nil {
		t.Fatalf("read legacy .cti: %v", err)
	}

	// 2. Journal build (in-memory fast path — zero ETL spill).
	jDirMem := t.TempDir()
	memRef, err := BuildCallTraceSegmentFromJournalEpoch(context.Background(), epoch, handles, jDirMem, 2)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromJournalEpoch(in-mem): %v", err)
	}
	if memRef != legacyRef {
		t.Fatalf("in-mem SegmentRef mismatch:\n got =%+v\n want=%+v", memRef, legacyRef)
	}
	memBytes, err := os.ReadFile(filepath.Join(jDirMem, filepath.FromSlash(memRef.Path)))
	if err != nil {
		t.Fatalf("read in-mem .cti: %v", err)
	}
	if !bytes.Equal(memBytes, legacyBytes) {
		t.Fatalf("in-mem .cti is NOT byte-for-byte identical to legacy BuildCallTraceSegmentFromRawDB")
	}
	if _, statErr := os.Stat(filepath.Join(jDirMem, "etl")); !os.IsNotExist(statErr) {
		t.Fatalf("expected zero ETL spill dir on in-memory path, got %v", statErr)
	}
	if err := CheckCallTraceSegment(jDirMem, memRef); err != nil {
		t.Fatalf("CheckCallTraceSegment(in-mem): %v", err)
	}

	// 3. Journal build with forced ETL spill (tiny inMemLimitBytes=4096).
	jDirSpill := t.TempDir()
	spillRef, err := buildCallTraceSegmentFromJournalEpochWithLimit(context.Background(), epoch, handles, jDirSpill, 2, 4096)
	if err != nil {
		t.Fatalf("buildCallTraceSegmentFromJournalEpochWithLimit(spill): %v", err)
	}
	if spillRef != legacyRef {
		t.Fatalf("spill SegmentRef mismatch:\n got =%+v\n want=%+v", spillRef, legacyRef)
	}
	spillBytes, err := os.ReadFile(filepath.Join(jDirSpill, filepath.FromSlash(spillRef.Path)))
	if err != nil {
		t.Fatalf("read spill .cti: %v", err)
	}
	if !bytes.Equal(spillBytes, legacyBytes) {
		t.Fatalf("spilled ETL .cti is NOT byte-for-byte identical to legacy BuildCallTraceSegmentFromRawDB")
	}
	if err := CheckCallTraceSegment(jDirSpill, spillRef); err != nil {
		t.Fatalf("CheckCallTraceSegment(spill): %v", err)
	}
}

func TestBuildCallTraceSegmentFromJournal_EmptyEpochAndValidation(t *testing.T) {
	const epochBlocks = uint64(16)
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:                  filepath.Join(t.TempDir(), "journal"),
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: epochBlocks,
		SyncActive:           func() bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	frames := make([]archivejournal.FlushedBlockFrames, 0, epochBlocks)
	for blk := uint64(0); blk < epochBlocks; blk++ {
		rec := &rawdb.CallTraceBlockRecord{BlockNum: blk, TxCount: 0}
		f, err := archivejournal.EncodeCallTraceBlockFrame(rec, common.Hash{byte(blk + 1)}, blk+1)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, CallTraceFrame: f})
	}
	if err := j.AppendBlockFrames(frames); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}

	epoch, handles, ok := j.NextSealedCallTraceEpoch()
	if !ok {
		t.Fatal("expected sealed empty calltrace epoch")
	}
	defer func() {
		for _, h := range handles {
			h.Release()
		}
	}()

	dir := t.TempDir()
	ref, err := BuildCallTraceSegmentFromJournalEpoch(context.Background(), epoch, handles, dir, 2)
	if err != nil {
		t.Fatalf("empty calltrace epoch build: %v", err)
	}
	if ref.Rows != 0 || ref.FromTxNum != 0 || ref.ToTxNum != epochBlocks-1 {
		t.Fatalf("unexpected empty epoch ref: %+v", ref)
	}
	if err := CheckCallTraceSegment(dir, ref); err != nil {
		t.Fatalf("CheckCallTraceSegment(empty): %v", err)
	}

	// Wrong epoch must fail closed.
	if _, err := BuildCallTraceSegmentFromJournalEpoch(context.Background(), epoch+1, handles, t.TempDir(), 2); err == nil {
		t.Fatal("expected error for mismatched epoch ID")
	}

	// Canceled context must fail cleanly.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := BuildCallTraceSegmentFromJournalEpoch(ctx, epoch, handles, t.TempDir(), 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestBuildCallTraceSegmentFromJournalEpoch_WorkersAndSpilledBigChunkParity(t *testing.T) {
	const epochBlocks = uint64(64)
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:                  filepath.Join(t.TempDir(), "journal"),
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: epochBlocks,
		SyncActive:           func() bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Create a hot address with > 2*callTraceBigChunkRows (9,000 postings)
	// plus normal inline and packed addresses to exercise all 3 .cti encodings
	// across both in-memory and streaming ETL spill paths with 1 vs 4 CPU workers.
	hotAddr := testCTAddr(0x01)
	packedAddr := testCTAddr(0x02)
	inlineAddr := testCTAddr(0x03)

	const txsPerBlock = 150 // 64 * 150 = 9,600 postings for hotAddr (> 2 * 4096 BigChunks!)
	frames := make([]archivejournal.FlushedBlockFrames, 0, epochBlocks)
	txCursor := uint64(1)
	for blk := uint64(0); blk < epochBlocks; blk++ {
		entries := make([]rawdb.CallTraceBlockEntry, 0, txsPerBlock+2)
		for ti := uint32(0); ti < txsPerBlock; ti++ {
			role := rawdb.CallTraceRoleTo
			if ti%2 == 0 {
				role = rawdb.CallTraceRoleFrom
			}
			entries = append(entries, rawdb.CallTraceBlockEntry{Addr: hotAddr, TxIndex: ti, Role: role})
		}
		if blk < 10 {
			entries = append(entries, rawdb.CallTraceBlockEntry{Addr: packedAddr, TxIndex: 0, Role: rawdb.CallTraceRoleInternal})
		}
		if blk == 0 {
			entries = append(entries, rawdb.CallTraceBlockEntry{Addr: inlineAddr, TxIndex: 0, Role: rawdb.CallTraceRoleCreate})
		}
		rec := &rawdb.CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  txsPerBlock,
			Entries:  entries,
		}
		f, err := archivejournal.EncodeCallTraceBlockFrame(rec, common.Hash{byte(blk + 1)}, txCursor)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, CallTraceFrame: f})
		txCursor += txsPerBlock
	}
	if err := j.AppendBlockFrames(frames); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}

	epoch, handles, ok := j.NextSealedCallTraceEpoch()
	if !ok {
		t.Fatal("expected sealed calltrace epoch")
	}
	defer func() {
		for _, h := range handles {
			h.Release()
		}
	}()

	dirInMem1 := t.TempDir()
	refInMem1, err := buildCallTraceSegmentFromJournalEpochWithLimit(context.Background(), epoch, handles, dirInMem1, 1, defaultCallTraceJournalInMemLimitBytes)
	if err != nil {
		t.Fatalf("in-mem 1 worker: %v", err)
	}
	dirInMem4 := t.TempDir()
	refInMem4, err := buildCallTraceSegmentFromJournalEpochWithLimit(context.Background(), epoch, handles, dirInMem4, 4, defaultCallTraceJournalInMemLimitBytes)
	if err != nil {
		t.Fatalf("in-mem 4 workers: %v", err)
	}
	dirSpill4 := t.TempDir()
	refSpill4, err := buildCallTraceSegmentFromJournalEpochWithLimit(context.Background(), epoch, handles, dirSpill4, 4, 1)
	if err != nil {
		t.Fatalf("spilled ETL 4 workers: %v", err)
	}

	if refInMem1.Checksum != refInMem4.Checksum || refInMem1.Size != refInMem4.Size {
		t.Fatalf("1 vs 4 worker parity mismatch: (%s,%d) vs (%s,%d)",
			refInMem1.Checksum, refInMem1.Size, refInMem4.Checksum, refInMem4.Size)
	}
	if refInMem1.Checksum != refSpill4.Checksum || refInMem1.Size != refSpill4.Size {
		t.Fatalf("in-mem vs spilled-ETL 4-worker parity mismatch: (%s,%d) vs (%s,%d)",
			refInMem1.Checksum, refInMem1.Size, refSpill4.Checksum, refSpill4.Size)
	}
	if err := CheckCallTraceSegment(dirSpill4, refSpill4); err != nil {
		t.Fatalf("CheckCallTraceSegment(spill4): %v", err)
	}
}
