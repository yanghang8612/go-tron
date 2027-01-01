package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func testCTAddr(b byte) common.AccountID {
	var id common.AccountID
	id[19] = b
	return id
}

func TestCallTraceColdSegment3TierBigChunkRoutingAndMerge(t *testing.T) {
	dir := t.TempDir()

	// Seed an initial valid v4 manifest so PublishCallTraceSegments & Manager work end-to-end.
	baseManifest := NewManifest(0, 100000, nil)
	if err := PublishManifest(dir, baseManifest); err != nil {
		t.Fatalf("PublishManifest base: %v", err)
	}

	inlineAddr := testCTAddr(0x01)  // Tier 0: count = 1
	packedAddr := testCTAddr(0x02)  // Tier 1: count = 200
	hotspotAddr := testCTAddr(0x03) // Tier 2: count = 9000 (> 4096 BigChunk!)
	createdAddr := testCTAddr(0x44) // Committed contract creation at block 12
	bn128Addr := common.PrecompileAccountID(0x06)
	pqAddr := common.PrecompileAccountID(0x02000016)

	// Build segment 1 covering blocks [1, 100] (with hotspot hitting 90 txs/block -> 9,000 postings!).
	const seg1Blocks = 100
	seg1Recs := make([]*rawdb.CallTraceBlockRecord, seg1Blocks)
	seg1Begins := make([]uint64, seg1Blocks)
	txCursor := uint64(1)
	for i := 0; i < seg1Blocks; i++ {
		blk := uint64(1 + i)
		seg1Begins[i] = txCursor
		rec := &rawdb.CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  100,
		}
		if blk == 5 {
			rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
				Addr: inlineAddr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom,
			})
		}
		if blk == 12 {
			rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
				Addr: createdAddr, TxIndex: 3, Role: rawdb.CallTraceRoleTo | rawdb.CallTraceRoleCreate,
			})
		}
		if blk <= 100 {
			rec.Entries = append(rec.Entries,
				rawdb.CallTraceBlockEntry{Addr: packedAddr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
				rawdb.CallTraceBlockEntry{Addr: packedAddr, TxIndex: 1, Role: rawdb.CallTraceRoleTo},
			)
		}
		for txIdx := uint32(0); txIdx < 90; txIdx++ {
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
				Addr: bn128Addr, TxIndex: 7, Role: rawdb.CallTraceRoleTo | rawdb.CallTraceRoleInternal | rawdb.CallTraceRolePrecompile | rawdb.CallTraceRolePrecompileOk | rawdb.CallTraceRolePrecompileCommit,
			})
		}
		seg1Recs[i] = rec
		txCursor += 101 // 100 txs + 1 block-final system txNum
	}

	ref1, err := BuildCallTraceSegmentFromRecords(dir, 1, 100, common.Hash{0x11}, seg1Recs, seg1Begins)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRecords seg1: %v", err)
	}
	if err := CheckCallTraceSegment(dir, ref1); err != nil {
		t.Fatalf("CheckCallTraceSegment seg1: %v", err)
	}

	// Build segment 2 covering blocks [101, 150] (with pq precompile at block 120).
	const seg2Blocks = 50
	seg2Recs := make([]*rawdb.CallTraceBlockRecord, seg2Blocks)
	seg2Begins := make([]uint64, seg2Blocks)
	for i := 0; i < seg2Blocks; i++ {
		blk := uint64(101 + i)
		seg2Begins[i] = txCursor
		rec := &rawdb.CallTraceBlockRecord{BlockNum: blk, TxCount: 10}
		rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
			Addr: hotspotAddr, TxIndex: 0, Role: rawdb.CallTraceRoleTo,
		})
		if blk == 120 {
			rec.PrecompilePresenceMask |= common.PrecompileBitMaskFromAccountID(pqAddr)
			rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
				Addr: pqAddr, TxIndex: 4, Role: rawdb.CallTraceRoleTo | rawdb.CallTraceRoleInternal | rawdb.CallTraceRolePrecompile | rawdb.CallTraceRolePrecompileFail,
			})
		}
		seg2Recs[i] = rec
		txCursor += 11
	}

	ref2, err := BuildCallTraceSegmentFromRecords(dir, 101, 150, common.Hash{0x22}, seg2Recs, seg2Begins)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRecords seg2: %v", err)
	}

	// Build GTCTRT01 routing shard over [ref1, ref2].
	routingRef, err := BuildCallTraceRoutingShard(context.Background(), dir, []SegmentRef{ref1, ref2})
	if err != nil {
		t.Fatalf("BuildCallTraceRoutingShard: %v", err)
	}
	if err := CheckCallTraceRouting(dir, routingRef); err != nil {
		t.Fatalf("CheckCallTraceRouting: %v", err)
	}

	// Publish into manifest v4 and query through Manager + ImmutableReadCache.
	if _, err := PublishCallTraceSegments(dir, []SegmentRef{ref1, ref2}, []SegmentRef{routingRef}); err != nil {
		t.Fatalf("PublishCallTraceSegments: %v", err)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	mgr.EnableImmutableReadCache(DefaultImmutableReadCacheConfig())
	defer mgr.Close()

	from, to, hasCold, err := mgr.CallTraceColdCoverage()
	if err != nil || !hasCold || from != 1 || to != 150 {
		t.Fatalf("CallTraceColdCoverage = [%d,%d] hasCold=%v err=%v", from, to, hasCold, err)
	}

	// 1. O(1) FindColdContractCreation via GTCTRT01 routing + RoleCreate.
	createHit, found, err := mgr.FindColdContractCreation(context.Background(), createdAddr)
	if err != nil || !found || createHit.BlockNum != 12 || createHit.TxIndex != 3 {
		t.Fatalf("FindColdContractCreation = %+v found=%v err=%v, want block 12 tx 3", createHit, found, err)
	}
	// Non-created address must return found=false via aggRoleMask skip.
	if _, found, err := mgr.FindColdContractCreation(context.Background(), inlineAddr); err != nil || found {
		t.Fatalf("expected non-created address not found, got found=%v err=%v", found, err)
	}

	// 2. Tier 2 BigChunk descending pagination on hotspot (9050 total hits across seg1+seg2).
	var descPage []rawdb.CallTraceHit
	if err := mgr.IterateColdCallTraces(context.Background(), hotspotAddr, 1, 150, 0, true, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		descPage = append(descPage, h)
		return len(descPage) < 25, nil
	}); err != nil {
		t.Fatalf("hotspot desc page 1: %v", err)
	}
	if len(descPage) != 25 || descPage[0].BlockNum != 150 || descPage[24].BlockNum != 126 {
		t.Fatalf("unexpected hotspot desc page 1: len=%d first=%+v last=%+v", len(descPage), descPage[0], descPage[len(descPage)-1])
	}

	// 3. Hotspot RoleFrom filter across BigChunks (only 1 hit/block in seg1 -> 100 hits total).
	fromHits := 0
	if err := mgr.IterateColdCallTraces(context.Background(), hotspotAddr, 1, 150, rawdb.CallTraceRoleFrom, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		fromHits++
		return true, nil
	}); err != nil {
		t.Fatalf("hotspot RoleFrom: %v", err)
	}
	if fromHits != 100 {
		t.Fatalf("hotspot RoleFrom hits = %d, want 100", fromHits)
	}

	// 4. Precompile fast search (bn128Add at block 50, pq at block 120).
	var bnHits []rawdb.CallTraceHit
	if err := mgr.IterateColdCallTraces(context.Background(), bn128Addr, 1, 150, rawdb.CallTraceRolePrecompile|rawdb.CallTraceRolePrecompileCommit, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		bnHits = append(bnHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("bn128 precompile search: %v", err)
	}
	if len(bnHits) != 1 || bnHits[0].BlockNum != 50 || bnHits[0].TxIndex != 7 {
		t.Fatalf("unexpected bn128 hits: %+v", bnHits)
	}

	// 5. K-way streaming compaction merge [ref1, ref2] -> single merged .cti + new .ctr.
	mergedRef, err := MergeCallTraceSegments(context.Background(), dir, []SegmentRef{ref1, ref2})
	if err != nil {
		t.Fatalf("MergeCallTraceSegments: %v", err)
	}
	if err := CheckCallTraceSegment(dir, mergedRef); err != nil {
		t.Fatalf("CheckCallTraceSegment merged: %v", err)
	}
	mergedRouting, err := BuildCallTraceRoutingShard(context.Background(), dir, []SegmentRef{mergedRef})
	if err != nil {
		t.Fatalf("BuildCallTraceRoutingShard merged: %v", err)
	}
	if _, err := PublishCallTraceSegments(dir, []SegmentRef{mergedRef}, []SegmentRef{mergedRouting}); err != nil {
		t.Fatalf("PublishCallTraceSegments merged: %v", err)
	}

	// Verify exact parity after merge across all tiers!
	totalHotspot := 0
	if err := mgr.IterateColdCallTraces(context.Background(), hotspotAddr, 1, 150, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		totalHotspot++
		return true, nil
	}); err != nil {
		t.Fatalf("merged hotspot scan: %v", err)
	}
	if totalHotspot != 9050 {
		t.Fatalf("merged hotspot count = %d, want 9050", totalHotspot)
	}
	createHit2, found2, err := mgr.FindColdContractCreation(context.Background(), createdAddr)
	if err != nil || !found2 || createHit2.BlockNum != 12 || createHit2.TxIndex != 3 {
		t.Fatalf("merged FindColdContractCreation = %+v found=%v err=%v", createHit2, found2, err)
	}

	// 6. Verify inline ReclaimRetiredCallTraceSegments verifies active replacements,
	// unlinks retired .cti/.ctr files, AND trims manifest.Retired atomically.
	mBeforeReclaim, err := LoadManifest(dir)
	if err != nil || !ManifestHasRetiredCallTraces(mBeforeReclaim) {
		t.Fatalf("expected retired CallTraces before reclaim: err=%v retired=%d", err, len(mBeforeReclaim.Retired))
	}
	reclaimRes, err := ReclaimRetiredCallTraceSegments(context.Background(), dir)
	if err != nil {
		t.Fatalf("ReclaimRetiredCallTraceSegments: %v", err)
	}
	if reclaimRes.FilesDeleted != 3 || reclaimRes.RetiredTrimmed != 3 || reclaimRes.BytesDeleted == 0 || reclaimRes.Deferred {
		t.Fatalf("unexpected ReclaimRetiredCallTraceSegments result: %+v", reclaimRes)
	}
	mAfterReclaim, err := LoadManifest(dir)
	if err != nil {
		t.Fatalf("LoadManifest after reclaim: %v", err)
	}
	if ManifestHasRetiredCallTraces(mAfterReclaim) || len(mAfterReclaim.Retired) != 0 {
		t.Fatalf("expected manifest.Retired trimmed to 0, got %+v", mAfterReclaim.Retired)
	}
	if !ManifestCallTraceRoutingUpToDate(dir, mAfterReclaim) {
		t.Fatal("expected ManifestCallTraceRoutingUpToDate=true after merge+routing publish")
	}
	// Active merged segment must still be readable after reclaiming obsolete files.
	if hit, found, err := mgr.FindColdContractCreation(context.Background(), createdAddr); err != nil || !found || hit.BlockNum != 12 {
		t.Fatalf("active lookup after reclaim failed: hit=%+v found=%v err=%v", hit, found, err)
	}

	// 7. Verify BuildCallTraceSegmentFromRawDB streaming ETL path matches exact hits.
	memDB := rawdb.NewMemoryDatabase()
	for blk := uint64(151); blk <= 160; blk++ {
		rec := &rawdb.CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  2,
			Entries: []rawdb.CallTraceBlockEntry{
				{Addr: inlineAddr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
				{Addr: bn128Addr, TxIndex: 1, Role: rawdb.CallTraceRolePrecompile | rawdb.CallTraceRolePrecompileCommit},
			},
			PrecompilePresenceMask: common.PrecompileBitMaskFromAccountID(bn128Addr),
		}
		if err := rawdb.WriteCallTraceBlock(memDB, rec); err != nil {
			t.Fatalf("WriteCallTraceBlock %d: %v", blk, err)
		}
	}
	ref3, err := BuildCallTraceSegmentFromRawDB(
		context.Background(),
		memDB,
		dir,
		151,
		160,
		func(blk uint64) (uint64, error) { return 200_000 + (blk-151)*10, nil },
		func(blk uint64) (common.Hash, error) { return common.BytesToHash([]byte{byte(blk)}), nil },
	)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRawDB: %v", err)
	}
	if err := CheckCallTraceSegment(dir, ref3); err != nil {
		t.Fatalf("CheckCallTraceSegment ref3: %v", err)
	}
	// Publish ref3 without routing (simulating SyncActive=true) and verify ManifestCallTraceRoutingUpToDate=false.
	mAfterSync, err := PublishCallTraceSegments(dir, []SegmentRef{ref3}, nil)
	if err != nil {
		t.Fatalf("PublishCallTraceSegments ref3: %v", err)
	}
	if ManifestCallTraceRoutingUpToDate(dir, mAfterSync) {
		t.Fatal("expected ManifestCallTraceRoutingUpToDate=false when new .cti added without routing refresh")
	}
	// Verify ref3 hits via Manager even before routing refresh.
	etlHits := 0
	if err := mgr.IterateColdCallTraces(context.Background(), bn128Addr, 151, 160, rawdb.CallTraceRolePrecompileCommit, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		etlHits++
		return true, nil
	}); err != nil {
		t.Fatalf("IterateColdCallTraces ref3: %v", err)
	}
	if etlHits != 10 {
		t.Fatalf("ref3 bn128 hits = %d, want 10", etlHits)
	}

	// 8. Verify BuildCallTraceSegmentFromRawDB fails closed if any block in [fromBlock, toBlock] is missing.
	if _, err := BuildCallTraceSegmentFromRawDB(
		context.Background(),
		memDB,
		dir,
		151,
		161, // block 161 is not written to memDB
		func(blk uint64) (uint64, error) { return 200_000 + (blk-151)*10, nil },
		func(blk uint64) (common.Hash, error) { return common.BytesToHash([]byte{byte(blk)}), nil },
	); err == nil {
		t.Fatal("expected BuildCallTraceSegmentFromRawDB to fail closed on missing hot call-trace block 161")
	}
}

func TestCallTraceSegmentLazyBlockTxTableAndCloseRace(t *testing.T) {
	dir := t.TempDir()
	hitAddr := testCTAddr(0x11)
	missAddr := testCTAddr(0x22)
	recs := make([]*rawdb.CallTraceBlockRecord, 32)
	begins := make([]uint64, 32)
	for i := range recs {
		begins[i] = uint64(100 + i*10)
		recs[i] = &rawdb.CallTraceBlockRecord{
			BlockNum: uint64(1 + i),
			TxCount:  5,
		}
		if i == 10 {
			recs[i].Entries = []rawdb.CallTraceBlockEntry{
				{Addr: hitAddr, TxIndex: 2, Role: rawdb.CallTraceRoleTo},
			}
		}
	}
	ref, err := BuildCallTraceSegmentFromRecords(dir, 1, 32, common.Hash{0xaa}, recs, begins)
	if err != nil {
		t.Fatalf("BuildCallTraceSegmentFromRecords: %v", err)
	}

	seg, err := OpenCallTraceSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenCallTraceSegment: %v", err)
	}
	if seg.blockTxTable.Load() != nil {
		t.Fatal("OpenCallTraceSegment eagerly retained blockTxTable in RAM")
	}

	// Non-overlapping, inverted, and missing-address queries must NOT load blockTxTable.
	if _, err := seg.IterateAddress(context.Background(), hitAddr, 20, 10, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		t.Fatal("unexpected hit in inverted range")
		return true, nil
	}); err != nil {
		t.Fatalf("inverted IterateAddress: %v", err)
	}
	if _, err := seg.IterateAddress(context.Background(), hitAddr, 100, 200, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		t.Fatal("unexpected hit in non-overlapping range")
		return true, nil
	}); err != nil {
		t.Fatalf("non-overlapping IterateAddress: %v", err)
	}
	if _, err := seg.IterateAddress(context.Background(), missAddr, 1, 32, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		t.Fatal("unexpected hit for missing address")
		return true, nil
	}); err != nil {
		t.Fatalf("missing addr IterateAddress: %v", err)
	}
	if seg.blockTxTable.Load() != nil {
		t.Fatal("blockTxTable was loaded despite non-overlapping/missing queries")
	}

	// Corrupt a byte inside blockTxTable on a copy and verify OpenCallTraceSegment still fails closed.
	origBytes, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(ref.Path)))
	if err != nil {
		t.Fatal(err)
	}
	corruptBytes := append([]byte(nil), origBytes...)
	corruptBytes[seg.header.blockTxTableOff+seg.header.blockTxTableLen-1] ^= 0xff
	corruptRel := "traces/corrupt-blocktx.cti"
	if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(corruptRel)), corruptBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	corruptRef := ref
	corruptRef.Path = corruptRel
	if _, err := OpenCallTraceSegment(dir, corruptRef); err == nil {
		t.Fatal("expected OpenCallTraceSegment to fail closed on corrupted blockTxTable")
	}

	// Corrupt header keyDataLen out of bounds (recomputing header CRC) and verify OpenCallTraceSegment rejects it.
	corruptBounds := append([]byte(nil), origBytes...)
	binary.BigEndian.PutUint64(corruptBounds[112:120], uint64(len(corruptBounds))+1)
	binary.BigEndian.PutUint32(corruptBounds[184:188], crc32.Checksum(corruptBounds[:184], castagnoliTable))
	boundsRel := "traces/corrupt-bounds.cti"
	if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(boundsRel)), corruptBounds, 0o644); err != nil {
		t.Fatal(err)
	}
	boundsRef := ref
	boundsRef.Path = boundsRel
	if _, err := OpenCallTraceSegment(dir, boundsRef); err == nil {
		t.Fatal("expected OpenCallTraceSegment to reject out-of-bounds keyDataLen")
	}

	// 1. Synchronized concurrent first lazy load under -race: every goroutine must succeed cleanly.
	startCh := make(chan struct{})
	var loadWG sync.WaitGroup
	for g := 0; g < 8; g++ {
		loadWG.Add(1)
		go func() {
			defer loadWG.Done()
			<-startCh
			var count int
			cont, err := seg.IterateAddress(context.Background(), hitAddr, 1, 32, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
				count++
				if h.BlockNum != 11 || h.TxIndex != 2 {
					t.Errorf("unexpected hit %+v", h)
				}
				return true, nil
			})
			if err != nil || !cont || count != 1 {
				t.Errorf("concurrent first load: cont=%v count=%d err=%v", cont, count, err)
			}
			if blk, txIdx, ok := seg.ResolveTxNum(202); !ok || blk != 11 || txIdx != 2 {
				t.Errorf("ResolveTxNum(202) = (%d,%d,%v), want (11,2,true)", blk, txIdx, ok)
			}
		}()
	}
	close(startCh)
	loadWG.Wait()
	if seg.blockTxTable.Load() == nil {
		t.Fatal("expected blockTxTable populated after matching query")
	}

	// 2. Closing a previously warmed segment clears blockTxTable and fails closed on ALL query paths.
	if err := seg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := seg.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if seg.blockTxTable.Load() != nil {
		t.Fatal("Close did not release cached blockTxTable")
	}
	if _, _, ok := seg.ResolveTxNum(202); ok {
		t.Fatal("ResolveTxNum succeeded after Close")
	}
	if _, _, ok := seg.BlockRangeRelTxBounds(1, 32); ok {
		t.Fatal("BlockRangeRelTxBounds succeeded after Close")
	}
	if cont, err := seg.IterateAddress(context.Background(), missAddr, 1, 32, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		return true, nil
	}); cont || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("IterateAddress(missAddr) after Close = (%v, %v), want (false, os.ErrClosed)", cont, err)
	}
	if err := seg.ForEachKey(func(common.AccountID, rawdb.CallTraceRole) error { return nil }); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("ForEachKey after Close err = %v, want os.ErrClosed", err)
	}

	// 3. Concurrent queries racing directly with Close() under -race.
	segRace, err := OpenCallTraceSegment(dir, ref)
	if err != nil {
		t.Fatalf("reopen for close race: %v", err)
	}
	raceStart := make(chan struct{})
	var raceWG sync.WaitGroup
	for g := 0; g < 8; g++ {
		raceWG.Add(1)
		go func() {
			defer raceWG.Done()
			<-raceStart
			for i := 0; i < 20; i++ {
				_, err := segRace.IterateAddress(context.Background(), hitAddr, 1, 32, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
					if h.BlockNum != 11 || h.TxIndex != 2 {
						t.Errorf("unexpected hit %+v", h)
					}
					return true, nil
				})
				if err != nil && !errors.Is(err, os.ErrClosed) {
					t.Errorf("unexpected error during close race: %v", err)
				}
				_, _, _ = segRace.ResolveTxNum(202)
				_, _, _ = segRace.BlockRangeRelTxBounds(1, 32)
			}
		}()
	}
	close(raceStart)
	_ = segRace.Close()
	raceWG.Wait()

	// 4. Fresh segment closed before first query must fail closed on IterateAddress.
	segClosed, err := OpenCallTraceSegment(dir, ref)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if err := segClosed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if cont, err := segClosed.IterateAddress(context.Background(), hitAddr, 1, 32, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		return true, nil
	}); cont || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("IterateAddress on closed segment = (%v, %v), want (false, os.ErrClosed)", cont, err)
	}
}

func TestCallTraceMergeMultiFramePackedAndBlockTxParity(t *testing.T) {
	dir := t.TempDir()

	// Build 3 contiguous segments with 700 addresses each having 1..40 postings so
	// packed posting streams span multiple 16 KiB packed frames, crossing frame
	// boundaries and exercising ctiKeyCursor's 1-frame cache + scratch buffers.
	const (
		numSegs      = 3
		blocksPerSeg = 40
		addrCount    = 700
	)
	var (
		refs          []SegmentRef
		allBlockTable []callTraceBlockTxEntry
		wantByAddr    = make(map[common.AccountID][]rawdb.CallTraceHit, addrCount)
		txCursor      = uint64(500)
	)
	for sIdx := 0; sIdx < numSegs; sIdx++ {
		fromBlk := uint64(sIdx*blocksPerSeg + 1)
		toBlk := fromBlk + blocksPerSeg - 1
		recs := make([]*rawdb.CallTraceBlockRecord, blocksPerSeg)
		begins := make([]uint64, blocksPerSeg)
		for b := 0; b < blocksPerSeg; b++ {
			blk := fromBlk + uint64(b)
			begins[b] = txCursor
			allBlockTable = append(allBlockTable, callTraceBlockTxEntry{beginTxNum: txCursor, txCount: addrCount})
			rec := &rawdb.CallTraceBlockRecord{BlockNum: blk, TxCount: addrCount}
			for a := 0; a < addrCount; a++ {
				// Mix inline (1 hit), packed (2..40 hits), and cross-segment addresses.
				if a%10 == 0 && !(sIdx == 0 && b == 0) {
					continue
				}
				if a%3 == 0 && b%2 == 1 {
					continue
				}
				var id common.AccountID
				binary.BigEndian.PutUint32(id[16:20], uint32(a+1))
				role := rawdb.CallTraceRoleTo
				if (a+b+sIdx)%2 == 0 {
					role = rawdb.CallTraceRoleFrom
				}
				rec.Entries = append(rec.Entries, rawdb.CallTraceBlockEntry{
					Addr:    id,
					TxIndex: uint32(a),
					Role:    role,
				})
				wantByAddr[id] = append(wantByAddr[id], rawdb.CallTraceHit{
					BlockNum: blk,
					TxIndex:  uint32(a),
					TxNum:    txCursor + uint64(a),
					Role:     role,
				})
			}
			recs[b] = rec
			txCursor += addrCount + 1
		}
		ref, err := BuildCallTraceSegmentFromRecords(dir, fromBlk, toBlk, common.Hash{byte(sIdx + 1)}, recs, begins)
		if err != nil {
			t.Fatalf("build seg %d: %v", sIdx, err)
		}
		refs = append(refs, ref)
	}

	// Verify streaming encodeBlockTxTableFromSegments is byte-for-byte identical to encodeBlockTxTable.
	openSegs := make([]*CallTraceSegment, len(refs))
	for i, ref := range refs {
		seg, err := OpenCallTraceSegment(dir, ref)
		if err != nil {
			t.Fatalf("open seg %d: %v", i, err)
		}
		defer seg.Close()
		openSegs[i] = seg
		if len(seg.packedFrames) < 2 {
			t.Fatalf("expected multi-frame packed postings in seg %d, got %d frames", i, len(seg.packedFrames))
		}
	}
	wantBlockTxBytes, err := encodeBlockTxTable(openSegs[0].header.fromTxNum, allBlockTable)
	if err != nil {
		t.Fatalf("encodeBlockTxTable: %v", err)
	}
	gotBlockTxBytes, err := encodeBlockTxTableFromSegments(openSegs[0].header.fromTxNum, uint64(len(allBlockTable)), openSegs)
	if err != nil {
		t.Fatalf("encodeBlockTxTableFromSegments: %v", err)
	}
	if !bytes.Equal(gotBlockTxBytes, wantBlockTxBytes) {
		t.Fatalf("streaming blockTxTable bytes differ from encodeBlockTxTable: got %d bytes, want %d bytes", len(gotBlockTxBytes), len(wantBlockTxBytes))
	}

	// Merge and verify exact hit-for-hit parity across every address.
	mergedRef, err := MergeCallTraceSegments(context.Background(), dir, refs)
	if err != nil {
		t.Fatalf("MergeCallTraceSegments: %v", err)
	}
	if err := CheckCallTraceSegment(dir, mergedRef); err != nil {
		t.Fatalf("CheckCallTraceSegment merged: %v", err)
	}
	mergedSeg, err := OpenCallTraceSegment(dir, mergedRef)
	if err != nil {
		t.Fatalf("OpenCallTraceSegment merged: %v", err)
	}
	defer mergedSeg.Close()
	if mergedSeg.blockTxTable.Load() != nil {
		t.Fatal("merged segment eagerly retained blockTxTable")
	}
	for a := 0; a < addrCount; a++ {
		var id common.AccountID
		binary.BigEndian.PutUint32(id[16:20], uint32(a+1))
		want := wantByAddr[id]
		var got []rawdb.CallTraceHit
		if _, err := mergedSeg.IterateAddress(context.Background(), id, 1, numSegs*blocksPerSeg, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
			got = append(got, h)
			return true, nil
		}); err != nil {
			t.Fatalf("IterateAddress addr %d: %v", a, err)
		}
		if len(got) != len(want) {
			t.Fatalf("addr %d hit count = %d, want %d", a, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("addr %d hit[%d] = %+v, want %+v", a, i, got[i], want[i])
			}
		}
	}
}

func TestMergeCallTraceSegmentsWithWorkers_BigChunkStreamingAndCancel(t *testing.T) {
	dir := t.TempDir()
	var hotAddr common.AccountID
	hotAddr[19] = 0x99

	// Build 2 contiguous .cti segments where hotAddr has 5,000 postings in EACH
	// segment (> callTraceBigChunkRows=4096) so merge streams across multiple BigChunks!
	buildBigSeg := func(fromBlk, toBlk, startTx uint64) SegmentRef {
		n := toBlk - fromBlk + 1
		recs := make([]*rawdb.CallTraceBlockRecord, n)
		begins := make([]uint64, n)
		tx := startTx
		for i := uint64(0); i < n; i++ {
			begins[i] = tx
			entries := make([]rawdb.CallTraceBlockEntry, 250) // 20 * 250 = 5,000 postings
			for ti := uint32(0); ti < 250; ti++ {
				entries[ti] = rawdb.CallTraceBlockEntry{Addr: hotAddr, TxIndex: ti, Role: rawdb.CallTraceRoleFrom}
			}
			recs[i] = &rawdb.CallTraceBlockRecord{BlockNum: fromBlk + i, TxCount: 250, Entries: entries}
			tx += 250
		}
		ref, err := BuildCallTraceSegmentFromRecords(dir, fromBlk, toBlk, common.Hash{byte(toBlk)}, recs, begins)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}

	s1 := buildBigSeg(1, 20, 1)
	s2 := buildBigSeg(21, 40, 5001)

	merged1, err := MergeCallTraceSegmentsWithWorkers(context.Background(), dir, []SegmentRef{s1, s2}, 1)
	if err != nil {
		t.Fatalf("merge 1 worker: %v", err)
	}
	merged4, err := MergeCallTraceSegmentsWithWorkers(context.Background(), dir, []SegmentRef{s1, s2}, 4)
	if err != nil {
		t.Fatalf("merge 4 workers: %v", err)
	}
	if merged1.Checksum != merged4.Checksum || merged1.Size != merged4.Size || merged1.Rows != 10_000 {
		t.Fatalf("1 vs 4 worker big-chunk merge mismatch: (%s,%d,%d) vs (%s,%d,%d)",
			merged1.Checksum, merged1.Size, merged1.Rows, merged4.Checksum, merged4.Size, merged4.Rows)
	}
	if err := CheckCallTraceSegment(dir, merged4); err != nil {
		t.Fatalf("CheckCallTraceSegment(merged4): %v", err)
	}

	// Pre-canceled context returns context.Canceled cleanly without leaking goroutines.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := MergeCallTraceSegmentsWithWorkers(cctx, dir, []SegmentRef{s1, s2}, 4); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestCallTraceBuildMergeWorkerByteParity(t *testing.T) {
	// Interleave inline, packed and multi-chunk runs. A packed run after
	// each hot address reuses builder scratch while jobs may still be live.
	const txCount = 2*callTraceBigChunkRows + 7
	postings := make([]callTracePosting, txCount)
	for i := range postings {
		postings[i] = callTracePosting{uint64(i), rawdb.CallTraceRole(i%3 + 1)}
	}
	// Complete .cti files from the original encoder at 64c5f05d5.
	want := [...]string{
		"sha256:dcb9882a601b5a0cd079ee5560b14f0286324bbe7cf29b7e048054805ef46388",
		"sha256:e7b3f3dd9a94613564aca2c5e8bff36d9e4f4989f1feb31a26bcdad5cb97bcbe",
		"sha256:eae9828d710c0ded288615c996f7c5367bca6bda889d929fbb6df0413ff721d2",
	}
	for _, workers := range []int{1, 2} {
		dir := t.TempDir()
		var refs []SegmentRef
		for block := uint64(1); block <= 2; block++ {
			start := 1 + (block-1)*txCount
			table := []callTraceBlockTxEntry{{beginTxNum: start, txCount: txCount}}
			key := 0
			ref, err := buildCallTraceSegmentStreamWithWorkers(t.Context(), dir, block, block,
				start, start+txCount-1, 0, common.Hash{byte(block)}, 1, table, nil, workers,
				func() (common.AccountID, []callTracePosting, bool, error) {
					if key == callTraceKeyBlockKeys+4 {
						return common.AccountID{}, nil, false, nil
					}
					var id common.AccountID
					binary.BigEndian.PutUint32(id[16:], uint32(key+1))
					n := 64
					switch key {
					case 0, 1:
						n = 1
					case 3, callTraceKeyBlockKeys:
						n = txCount
					}
					key++
					return id, postings[:n], true, nil
				})
			if err != nil {
				t.Fatal(err)
			}
			refs = append(refs, ref)
		}
		merged, err := MergeCallTraceSegmentsWithWorkers(t.Context(), dir, refs, workers)
		if err != nil {
			t.Fatal(err)
		}
		for i, ref := range append(refs, merged) {
			if err := CheckCallTraceSegment(dir, ref); err != nil {
				t.Fatal(err)
			}
			if ref.Checksum != want[i] {
				t.Fatalf("%d workers, segment %d checksum %s, want %s", workers, i, ref.Checksum, want[i])
			}
		}
	}
}

// One operation writes 256 sorted keys of 32 postings each, filling one
// packed frame and one key block. Exclude filesystem creation and fsync.
func BenchmarkCallTraceBuilderPacked(b *testing.B) {
	f, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	w := &callTracePackedWriter{file: f}
	builder := &callTraceSegmentBuilder{cpuWorkers: 1, keyDataFile: f, pw: w}
	var postings [32]callTracePosting
	for i := range postings {
		postings[i] = callTracePosting{uint64(i), rawdb.CallTraceRoleFrom}
	}
	writeBlock := func() {
		builder.hasPrevKey = false
		builder.keyDirs = builder.keyDirs[:0]
		w.frames = w.frames[:0]
		w.rawLen = 0
		for i := range callTraceKeyBlockKeys {
			if err := builder.writeKey(testCTAddr(byte(i)), postings[:]); err != nil {
				b.Fatal(err)
			}
		}
	}
	writeBlock() // warm the shared codec and the builder's bounded buffers
	b.ReportAllocs()
	for b.Loop() {
		writeBlock()
	}
}

func BenchmarkCallTraceStreamInline(b *testing.B) {
	cursor := ctiKeyCursor{txBaseDiff: 1}
	entry := callTraceKeyEntry{tag: callTraceTagInline, inlineRole: rawdb.CallTraceRoleFrom}
	b.ReportAllocs()
	for b.Loop() {
		if err := cursor.streamPostings(nil, entry, nil, func(p []callTracePosting) error {
			entry.inlineRelTx = p[0].relTxNum
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
}
