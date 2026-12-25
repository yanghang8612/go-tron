package snapshots

import (
	"context"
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

	inlineAddr := testCTAddr(0x01)   // Tier 0: count = 1
	packedAddr := testCTAddr(0x02)   // Tier 1: count = 200
	hotspotAddr := testCTAddr(0x03)  // Tier 2: count = 9000 (> 4096 BigChunk!)
	createdAddr := testCTAddr(0x44)  // Committed contract creation at block 12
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
