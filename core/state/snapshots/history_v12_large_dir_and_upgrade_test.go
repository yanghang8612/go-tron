package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func buildLargeTxTableBlob(t *testing.T, runCount uint64, recordsPerRun uint32) ([]byte, stateDomainChangeBinaryAccessorV6Header, uint64, uint64) {
	t.Helper()
	dir := t.TempDir()
	b, err := newHistoryTxBuilder(dir, "large-tx")
	if err != nil {
		t.Fatalf("newHistoryTxBuilder: %v", err)
	}
	defer b.Close()

	const baseTx = uint64(1000)
	var ord uint32
	for r := uint64(0); r < runCount; r++ {
		tx := baseTx + r*3
		if err := b.AddRun(tx, ord, recordsPerRun); err != nil {
			t.Fatalf("AddRun(%d): %v", r, err)
		}
		ord += recordsPerRun
	}
	if err := b.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if b.tooLarge {
		t.Fatalf("builder marked tooLarge for runCount=%d (pages=%d)", runCount, len(b.pages))
	}
	fromTx := baseTx
	toTx := baseTx + (runCount-1)*3

	// Prefix with minimum valid 120 + historyOffsetFooterSize bytes so footer
	// prefix checks pass identically to a full accessor file.
	prefixSize := uint64(120 + historyOffsetFooterSize)
	var out bytes.Buffer
	out.Write(make([]byte, prefixSize))
	if err := b.AppendTo(&out, prefixSize, false); err != nil {
		t.Fatalf("AppendTo: %v", err)
	}
	h := stateDomainChangeBinaryAccessorV6Header{
		version:     stateDomainChangeBinaryAccessorVersionV12,
		fromTxNum:   fromTx,
		toTxNum:     toTx,
		recordCount: uint64(ord),
	}
	return out.Bytes(), h, fromTx, toTx
}

func TestHistoryTxTableLargeSparseDirectoryBoundsCheckAndCorruption(t *testing.T) {
	// 9,000 pages = 2,304,000 distinct tx runs -> dirLen = 288,000 B (> 256 KiB
	// inline threshold), forcing the streaming verification + stride-128 sparse
	// index path.
	const runCount = uint64(9000 * historyTxPageRuns)
	const recsPerRun = uint32(2)
	blob, h, fromTx, toTx := buildLargeTxTableBlob(t, runCount, recsPerRun)

	c := &historyTxMetadataCache[historyTxDirectoryKey, historyTxPage]{maxBytes: historyTxMetadataBytes, maxEntries: 4, rowBytes: 32}
	table, err := decodeHistoryTxFooterWithCache(bytes.NewReader(blob), uint64(len(blob)), h, c)
	if err != nil {
		t.Fatalf("decodeHistoryTxFooterWithCache(large): %v", err)
	}
	if len(table.pages) != 0 {
		t.Fatalf("large directory retained %d dense pages, want 0 (sparse mode)", len(table.pages))
	}
	wantPages := ceilDiv(runCount, historyTxPageRuns)
	if table.pageCount() != wantPages {
		t.Fatalf("pageCount = %d, want %d", table.pageCount(), wantPages)
	}
	if table.endOffset() != uint64(len(blob)) {
		t.Fatalf("endOffset = %d, want %d", table.endOffset(), len(blob))
	}
	wantSparse := int(ceilDiv(wantPages, historyTxSparseStride))
	if len(table.sparse) != wantSparse {
		t.Fatalf("sparse len = %d, want %d", len(table.sparse), wantSparse)
	}

	// Verify TxNum across start, stride boundaries (127, 128, 129), middle, and end.
	checkRuns := []uint64{
		0, 1, 255, 256,
		127*historyTxPageRuns - 1, 127 * historyTxPageRuns,
		128*historyTxPageRuns - 1, 128 * historyTxPageRuns, 128*historyTxPageRuns + 1,
		129 * historyTxPageRuns,
		runCount / 2,
		runCount - 2, runCount - 1,
	}
	for _, r := range checkRuns {
		wantTx := fromTx + r*3
		for sub := uint32(0); sub < recsPerRun; sub++ {
			ord := uint32(r)*recsPerRun + sub
			gotTx, err := table.TxNum(ord)
			if err != nil || gotTx != wantTx {
				t.Fatalf("TxNum(%d) = (%d, %v), want (%d, nil)", ord, gotTx, err, wantTx)
			}
		}
	}

	// Verify Bounds across below-range, exact, gap, cross-stride, and above-range intervals.
	boundCases := []struct {
		from, to uint64
		lo, hi   uint64
	}{
		{0, fromTx - 1, 0, 0},
		{fromTx, fromTx, 0, uint64(recsPerRun)},
		{fromTx + 1, fromTx + 2, uint64(recsPerRun), uint64(recsPerRun)}, // gap between run 0 and run 1
		{fromTx + (128*historyTxPageRuns-1)*3, fromTx + (128*historyTxPageRuns+1)*3, (128*historyTxPageRuns - 1) * uint64(recsPerRun), (128*historyTxPageRuns + 2) * uint64(recsPerRun)},
		{toTx, toTx + 100, (runCount - 1) * uint64(recsPerRun), runCount * uint64(recsPerRun)},
		{toTx + 1, toTx + 100, runCount * uint64(recsPerRun), runCount * uint64(recsPerRun)},
		{fromTx, toTx, 0, runCount * uint64(recsPerRun)},
	}
	for _, tc := range boundCases {
		lo, hi, err := table.Bounds(tc.from, tc.to)
		if err != nil || lo != tc.lo || hi != tc.hi {
			t.Fatalf("Bounds(%d, %d) = (%d, %d, %v), want (%d, %d, nil)", tc.from, tc.to, lo, hi, err, tc.lo, tc.hi)
		}
	}

	// Verify cloneForReader shares immutable sparse index and reads independently.
	cloned := table.cloneForReader(bytes.NewReader(blob))
	if &cloned.sparse[0] != &table.sparse[0] {
		t.Fatal("cloneForReader did not share immutable sparse slice")
	}
	if tx, err := cloned.TxNum(uint32(128*historyTxPageRuns) * recsPerRun); err != nil || tx != fromTx+128*historyTxPageRuns*3 {
		t.Fatalf("cloned.TxNum = (%d, %v), want %d", tx, err, fromTx+128*historyTxPageRuns*3)
	}

	// Verify endOffset() matches file end even in sparse mode (used by aux/metadata
	// routing and key-oriented readers).
	h.txRuns = table
	if fileEnd := h.txRuns.endOffset(); fileEnd != uint64(len(blob)) {
		t.Fatalf("h.txRuns.endOffset() = %d, want %d", fileEnd, len(blob))
	}

	// Verify full Check() passes in sparse mode.
	if err := table.Check(); err != nil {
		t.Fatalf("sparse table.Check(): %v", err)
	}

	// Verify sequential cursor crosses page and stride boundaries.
	cursor := historyTxSequentialCursor{table: cloned}
	for ord := uint64(0); ord < uint64(130*historyTxPageRuns)*uint64(recsPerRun); ord++ {
		wantTx := fromTx + (ord/uint64(recsPerRun))*3
		gotTx, err := cursor.Next(ord)
		if err != nil || gotTx != wantTx {
			t.Fatalf("cursor.Next(%d) = (%d, %v), want %d", ord, gotTx, err, wantTx)
		}
	}

	// Corruption 1: flip a bit deep in the directory (page 5000) -> fail closed at open.
	badDir := append([]byte(nil), blob...)
	badDir[table.prefix+table.dataLen+5000*historyTxEntrySize] ^= 0x01
	if _, err := decodeHistoryTxFooterWithCache(bytes.NewReader(badDir), uint64(len(badDir)), h, c); err == nil {
		t.Fatal("accepted large directory with corrupted entry at page 5000")
	}

	// Corruption 2: flip a payload byte in page 5000 -> TxNum/Check fails closed.
	p5000, err := table.readDirEntry(5000)
	if err != nil {
		t.Fatalf("readDirEntry(5000): %v", err)
	}
	badPayload := append([]byte(nil), blob...)
	badPayload[table.prefix+p5000.off] ^= 0x80
	badTable, err := decodeHistoryTxFooterWithCache(bytes.NewReader(badPayload), uint64(len(badPayload)), h, c)
	if err != nil {
		t.Fatalf("open with payload corruption unexpectedly failed before page read: %v", err)
	}
	if _, err := badTable.TxNum(p5000.first); err == nil {
		t.Fatal("sparse TxNum accepted corrupted page 5000 payload")
	}
	if err := badTable.Check(); err == nil {
		t.Fatal("sparse Check accepted corrupted page 5000 payload")
	}
}

func TestHistoryTxBuilderExceedsOld1MiBCapWithin16MiBLimit(t *testing.T) {
	// 33,000 pages = 8,448,000 runs -> dirLen = 1,056,000 B (> old 1 MiB cap,
	// well inside new 16 MiB cap). Previously this set tooLarge=true and forced
	// every large Stage-2 mainnet segment to fall back to V9/V10.
	const runCount = uint64(33000 * historyTxPageRuns)
	dir := t.TempDir()
	b, err := newHistoryTxBuilder(dir, "gt-1mib")
	if err != nil {
		t.Fatalf("newHistoryTxBuilder: %v", err)
	}
	defer b.Close()

	for r := uint64(0); r < runCount; r++ {
		if err := b.AddRun(10+r, uint32(r), 1); err != nil {
			t.Fatalf("AddRun(%d): %v", r, err)
		}
	}
	if err := b.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if b.tooLarge {
		t.Fatalf("builder unexpectedly hit tooLarge at %d runs (dirLen=%d)", runCount, len(b.pages)*int(historyTxEntrySize))
	}
	if uint64(len(b.pages))*historyTxEntrySize <= 1<<20 {
		t.Fatalf("expected dirLen > 1 MiB, got %d", len(b.pages)*int(historyTxEntrySize))
	}
}

// buildVersionedHistoryTrioFixture writes a canonical V6 .seg + V8 .idx trio
// with an explicit accessor version (e.g. V9 or V10) so V9/V10 -> V12 upgrades
// can be tested deterministically against real segment layouts.
func buildVersionedHistoryTrioFixture(t *testing.T, dir string, fromTx, toTx uint64, accVersion uint32, ownerHeavy bool, txShift uint64) ([]SegmentRef, []*rawdb.StateDomainChange) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	var changes []*rawdb.StateDomainChange
	tx := fromTx
	blk := fromTx / 2
	if blk == 0 {
		blk = 1
	}

	if ownerHeavy {
		// Mirror mainnet accounts+storage sharing 20-byte owners across distinct
		// FlatDomains so V10 owner-dictionary encoding genuinely beats V9 prefix
		// compression (matching history_v10_test.go).
		const numOwners = 600
		owners := make([]common.Address, numOwners)
		for i := range owners {
			sum := sha256.Sum256([]byte(fmt.Sprintf("v%d-%d-owner-%d", accVersion, fromTx, i)))
			owners[i][0] = common.AddressPrefixMainnet
			copy(owners[i][1:], sum[:20])
		}
		for i, owner := range owners {
			var bhash common.Hash
			binary.BigEndian.PutUint64(bhash[24:], blk)
			rowTx := tx
			if txShift > 0 && i == 10 {
				rowTx += txShift
			}
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum: blk, BlockHash: bhash, TxNum: rowTx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner, Generation: 0,
				Domain: 0, Key: nil,
				PrevExists: true, Prev: bytes.Repeat([]byte{byte(i)}, 20),
			})
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], uint64(i+1))
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum: blk, BlockHash: bhash, TxNum: rowTx, Seq: 2,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
				Domain: kvdomains.ContractStorage, Key: slot[:],
				PrevExists: true, Prev: bytes.Repeat([]byte{byte(i ^ 0x5a)}, 24),
			})
			tx += 2
			blk++
		}
		// Add multi-posting hot keys (>128 postings each to exercise multi-frame V7/V12 postings).
		for h := 0; h < 4; h++ {
			owner := owners[h]
			var slot [32]byte
			slot[0] = 0xaa
			slot[31] = byte(h + 1)
			for p := 0; p < 160; p++ {
				var bhash common.Hash
				binary.BigEndian.PutUint64(bhash[24:], blk)
				changes = append(changes, &rawdb.StateDomainChange{
					BlockNum: blk, BlockHash: bhash, TxNum: tx, Seq: 1,
					FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
					Domain: kvdomains.ContractStorage, Key: slot[:],
					PrevExists: true, Prev: []byte{0xcc, byte(h), byte(p)},
				})
				if p%3 == 0 {
					tx += 3
					blk++
				}
			}
		}
	} else {
		owners := make([]common.Address, 6)
		for i := range owners {
			owners[i][0] = common.AddressPrefixMainnet
			owners[i][20] = byte(0x10 + i)
		}
		// Singletons (300 keys)
		for i := 0; i < 300; i++ {
			var owner common.Address
			sum := sha256.Sum256([]byte(fmt.Sprintf("v%d-%d-s-%d", accVersion, fromTx, i)))
			owner[0] = common.AddressPrefixMainnet
			copy(owner[1:], sum[:20])
			var bhash common.Hash
			binary.BigEndian.PutUint64(bhash[24:], blk)
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], uint64(i+1))
			rowTx := tx
			if txShift > 0 && i == 10 {
				rowTx += txShift
			}
			c := &rawdb.StateDomainChange{
				BlockNum: blk, BlockHash: bhash, TxNum: rowTx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
				Domain: kvdomains.ContractStorage, Key: slot[:],
				PrevExists: true, Prev: bytes.Repeat([]byte{byte(i)}, 24),
			}
			changes = append(changes, c)
			tx += 2
			blk++
		}
		// Multi-posting hot keys (>128 postings each to exercise multi-frame V7 posting lists).
		for h := 0; h < 6; h++ {
			owner := owners[h%len(owners)]
			var slot [32]byte
			slot[0] = 0xaa
			slot[31] = byte(h + 1)
			for p := 0; p < 180; p++ {
				var bhash common.Hash
				binary.BigEndian.PutUint64(bhash[24:], blk)
				c := &rawdb.StateDomainChange{
					BlockNum: blk, BlockHash: bhash, TxNum: tx, Seq: uint64(p + 1),
					FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
					Domain: kvdomains.ContractStorage, Key: slot[:],
					PrevExists: true, Prev: []byte{0xbb, byte(h), byte(p)},
				}
				changes = append(changes, c)
				if p%3 == 0 {
					tx += 3
					blk++
				}
			}
		}
	}
	if tx > toTx {
		toTx = tx + 10
	}
	// Group rows by block for WriteStateDomainChangeBlockRows.
	byBlk := make(map[uint64][]*rawdb.StateDomainChange)
	var blkOrder []uint64
	for _, c := range changes {
		if _, exists := byBlk[c.BlockNum]; !exists {
			blkOrder = append(blkOrder, c.BlockNum)
		}
		byBlk[c.BlockNum] = append(byBlk[c.BlockNum], c)
	}
	for _, bnum := range blkOrder {
		rows := byBlk[bnum]
		for i, r := range rows {
			r.Seq = uint64(i + 1)
		}
		minTx, maxTx := rows[0].TxNum, rows[len(rows)-1].TxNum
		if err := rawdb.WriteStateTxRange(db, bnum, rows[0].BlockHash, minTx, maxTx); err != nil {
			t.Fatalf("WriteStateTxRange: %v", err)
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
			t.Fatalf("WriteStateDomainChangeBlockRows: %v", err)
		}
	}

	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change dataset")
	}
	t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "5")
	// First build standard trio (which writes V6 .seg + V8 .idx + V12 .kv), then
	// rebuild ONLY the accessor at the requested legacy version (V9 or V10) so we
	// have an exact authentic V9/V10 trio on disk.
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTx, toTx, cfg.HistoryPath(fromTx, toTx))
	if err != nil {
		t.Fatalf("BuildStateDomainChangeHistorySegmentsFromDB: %v", err)
	}
	var hRef, iRef, aRef SegmentRef
	for _, r := range refs {
		switch r.Kind {
		case SegmentHistory:
			hRef = r
		case SegmentInverted:
			iRef = r
		case SegmentAccessor:
			aRef = r
		}
	}

	// Rebuild accessor at accVersion (V9 or V10) directly from the canonical .seg.
	builder, err := newStateDomainChangeV6Build(etl.Options{TempDir: t.TempDir()}, dir, filepath.Base(aRef.Path)+".legacy-build")
	if err != nil {
		t.Fatalf("newStateDomainChangeV6Build: %v", err)
	}
	defer builder.Close()

	var recordCount uint64
	collectFromSeg := func(keysPass bool) {
		t.Helper()
		seg, segSize, segHdr, err := openHistorySegmentForSequentialRead(dir, hRef)
		if err != nil {
			t.Fatalf("openHistorySegmentForSequentialRead: %v", err)
		}
		defer seg.Close()
		recordCount = segHdr.count
		_, off, err := stateDomainChangeBinaryTxRangeTableBoundsAt(seg, segSize, hRef, segHdr)
		if err != nil {
			t.Fatalf("stateDomainChangeBinaryTxRangeTableBoundsAt: %v", err)
		}
		for ord := uint64(0); ord < segHdr.count; ord++ {
			rec, nextOff, err := readStateDomainChangeBinaryRecordAtBoundedIndex(seg, off, segSize, ord)
			if err != nil {
				t.Fatalf("read record %d: %v", ord, err)
			}
			if keysPass {
				if err := builder.CollectKey(rec); err != nil {
					t.Fatalf("CollectKey: %v", err)
				}
			} else {
				id, err := builder.KeyID(stateDomainChangeBinaryAccessorKey(rec))
				if err != nil {
					t.Fatalf("KeyID: %v", err)
				}
				if err := builder.CollectPosting(id, rec.TxNum, off, ord); err != nil {
					t.Fatalf("CollectPosting: %v", err)
				}
			}
			off = nextOff
		}
		if off != segSize {
			t.Fatalf("segment trailing bytes: %d", segSize-off)
		}
	}
	collectFromSeg(true)
	if err := builder.FinishDictionary(); err != nil {
		t.Fatalf("FinishDictionary: %v", err)
	}
	collectFromSeg(false)

	legacyAccRef := aRef
	legacyAccRef.Path = aRef.Path + ".legacy"
	rebuilt, _, err := builder.buildAccessorContextVersion(context.Background(), dir, legacyAccRef, recordCount, accVersion)
	if err != nil {
		t.Fatalf("buildAccessorContextVersion(v%d): %v", accVersion, err)
	}
	// Replace active accessor file with the legacy versioned accessor at the same stem.
	if err := os.Rename(filepath.Join(dir, rebuilt.Path), filepath.Join(dir, aRef.Path)); err != nil {
		t.Fatalf("rename legacy accessor: %v", err)
	}
	aRef.Size = rebuilt.Size
	aRef.Checksum = rebuilt.Checksum

	gotVer, isRaw, err := probeHistoryAccessorV12Version(dir, aRef)
	if err != nil || !isRaw || gotVer != accVersion {
		t.Fatalf("probed legacy accessor = (v%d, raw=%v, err=%v), want v%d", gotVer, isRaw, err, accVersion)
	}
	return []SegmentRef{hRef, iRef, aRef}, changes
}

func TestUpgradeHistoryAccessorsV12_V9AndV10ParityAndSavings(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	v9Refs, v9Changes := buildVersionedHistoryTrioFixture(t, dir, 100, 1999, stateDomainChangeBinaryAccessorVersionV9, false, 0)
	v10Refs, v10Changes := buildVersionedHistoryTrioFixture(t, dir, 2000, 5999, stateDomainChangeBinaryAccessorVersionV10, true, 0)

	if _, err := NewAggregator(dir).Integrate(v9Refs[0].FromTxNum, v9Refs[0].ToTxNum, v9Refs); err != nil {
		t.Fatalf("Integrate v9: %v", err)
	}
	mBefore, err := NewAggregator(dir).Integrate(v10Refs[0].FromTxNum, v10Refs[0].ToTxNum, v10Refs)
	if err != nil {
		t.Fatalf("Integrate v10: %v", err)
	}
	oldPaths := []string{
		v9Refs[0].Path, v9Refs[1].Path, v9Refs[2].Path,
		v10Refs[0].Path, v10Refs[1].Path, v10Refs[2].Path,
	}

	// 1. Dry-run must report exact inventory without mutating manifest or files.
	dry, err := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{DryRun: true})
	if err != nil {
		t.Fatalf("dry-run: %v", err)
	}
	if !dry.DryRun || dry.TotalTrios != 2 || dry.EligibleV9 != 1 || dry.EligibleV10 != 1 || dry.AlreadyV12 != 0 || dry.Upgraded != 0 {
		t.Fatalf("unexpected dry-run result: %+v", dry)
	}
	mCheck, err := LoadProductionManifest(dir)
	if err != nil || mCheck.Generation != mBefore.Generation {
		t.Fatalf("dry-run mutated manifest: gen=%d want %d err=%v", mCheck.Generation, mBefore.Generation, err)
	}

	// 2. Apply parallel upgrade (2 workers).
	res, err := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{
		Workers:           2,
		MinSavingsPercent: 1,
	})
	if err != nil {
		t.Fatalf("UpgradeHistoryAccessorsV12Context: %v", err)
	}
	if res.Upgraded != 2 || res.Skipped != 0 || res.RemainingEligible != 0 || res.BytesAfter >= res.BytesBefore || res.BytesSaved <= 0 {
		t.Fatalf("unexpected upgrade result: %+v", res)
	}
	t.Logf("V9+V10 -> V12 upgraded 2 trios: before=%d after=%d saved=%d (%.1f%%)",
		res.BytesBefore, res.BytesAfter, res.BytesSaved, float64(res.BytesSaved)*100/float64(res.BytesBefore))

	// 3. Verify old .kv files were deleted and new V12 trios are active and valid.
	for _, oldP := range oldPaths {
		if _, err := os.Stat(filepath.Join(dir, oldP)); !os.IsNotExist(err) {
			t.Fatalf("expected old accessor %q to be deleted, stat err=%v", oldP, err)
		}
	}
	mAfter, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest after upgrade: %v", err)
	}
	if err := mAfter.ValidateProduction(); err != nil {
		t.Fatalf("ValidateProduction after upgrade: %v", err)
	}
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	candidates := historyCompactionCandidates(mAfter, cfg)
	if len(candidates) != 2 {
		t.Fatalf("active trios = %d, want 2", len(candidates))
	}
	for _, c := range candidates {
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		idxRef, okIdx := historyCompactionCompanion(c, SegmentInverted)
		if !okAcc || !okIdx {
			t.Fatalf("missing companions for %+v", c.history)
		}
		ver, raw, err := probeHistoryAccessorV12Version(dir, accRef)
		if err != nil || !raw || ver != stateDomainChangeBinaryAccessorVersionV12 {
			t.Fatalf("upgraded accessor %q version=(v%d, raw=%v, err=%v), want V12", accRef.Path, ver, raw, err)
		}
		// Full joint verification of .seg + .idx + new V12 .kv!
		if err := verifyStateDomainChangeBinaryTriplet(dir, c.history, idxRef, accRef); err != nil {
			t.Fatalf("joint verification failed for %q: %v", accRef.Path, err)
		}
	}

	// 4. Verify 100% point & range read parity across every written record.
	allChanges := append(append([]*rawdb.StateDomainChange(nil), v9Changes...), v10Changes...)
	byKey := make(map[string][]*rawdb.StateDomainChange)
	for _, c := range allChanges {
		k := string(stateDomainChangeBinaryAccessorKey(c))
		byKey[k] = append(byKey[k], c)
	}
	for k, wantRows := range byKey {
		gotRows, err := lookupStateDomainChangeHistoryByAccessorKey(ctx, dir, mAfter, []byte(k), 100, 5999)
		if err != nil {
			t.Fatalf("lookup key %x: %v", []byte(k), err)
		}
		if len(gotRows) != len(wantRows) {
			t.Fatalf("key %x rows=%d, want %d", []byte(k), len(gotRows), len(wantRows))
		}
		for i := range wantRows {
			if gotRows[i].TxNum != wantRows[i].TxNum || !bytes.Equal(gotRows[i].Prev, wantRows[i].Prev) {
				t.Fatalf("key %x row %d mismatch: got (tx=%d prev=%x) want (tx=%d prev=%x)",
					[]byte(k), i, gotRows[i].TxNum, gotRows[i].Prev, wantRows[i].TxNum, wantRows[i].Prev)
			}
		}
	}

	// 5. Idempotency: second run finds 0 eligible and leaves manifest untouched.
	res2, err := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{Workers: 2})
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if res2.AlreadyV12 != 2 || res2.EligibleV9 != 0 || res2.EligibleV10 != 0 || res2.Upgraded != 0 {
		t.Fatalf("unexpected second run result: %+v", res2)
	}
	mFinal, err := LoadProductionManifest(dir)
	if err != nil || mFinal.Generation != mAfter.Generation {
		t.Fatalf("idempotent second run changed manifest generation: %d vs %d", mFinal.Generation, mAfter.Generation)
	}
}

func verifyStateDomainChangeBinaryTriplet(dir string, hRef, iRef, aRef SegmentRef) error {
	return verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(context.Background(), dir, hRef, iRef, aRef)
}

func lookupStateDomainChangeHistoryByAccessorKey(ctx context.Context, dir string, manifest *Manifest, key []byte, fromTx, toTx uint64) ([]*rawdb.StateDomainChange, error) {
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	var out []*rawdb.StateDomainChange
	for _, c := range historyCompactionCandidates(manifest, cfg) {
		if c.history.ToTxNum < fromTx || c.history.FromTxNum > toTx {
			continue
		}
		accRef, ok := historyCompactionCompanion(c, SegmentAccessor)
		if !ok {
			continue
		}
		segR, segSize, _, err := openHistorySegmentForRead(dir, c.history)
		if err != nil {
			return nil, err
		}
		accFile, err := os.Open(filepath.Join(dir, accRef.Path))
		if err != nil {
			_ = segR.Close()
			return nil, err
		}
		accStat, err := accFile.Stat()
		if err != nil {
			_ = accFile.Close()
			_ = segR.Close()
			return nil, err
		}
		err = iterateStateDomainChangeBinarySegmentByAccessorV7Key(segR, segSize, accFile, uint64(accStat.Size()), key, fromTx, toTx, func(row *rawdb.StateDomainChange) (bool, error) {
			out = append(out, cloneStateDomainChangeForSegment(row))
			return true, nil
		})
		_ = accFile.Close()
		_ = segR.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func TestUpgradeHistoryAccessorsV12_SavingsGuardAndTamperFailClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	v9Refs, _ := buildVersionedHistoryTrioFixture(t, dir, 100, 1999, stateDomainChangeBinaryAccessorVersionV9, false, 0)
	mBefore, err := NewAggregator(dir).Integrate(v9Refs[0].FromTxNum, v9Refs[0].ToTxNum, v9Refs)
	if err != nil {
		t.Fatalf("Integrate: %v", err)
	}

	// 1. Savings guard (99% unattainable) must skip without modifying manifest or leaving temp files.
	res, err := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{
		Workers:           1,
		MinSavingsPercent: 99,
	})
	if err != nil {
		t.Fatalf("savings-guard run: %v", err)
	}
	if res.Upgraded != 0 || res.Skipped != 1 || len(res.SkippedPaths) != 1 || res.SkippedPaths[0] != v9Refs[2].Path {
		t.Fatalf("unexpected savings-guard result: %+v", res)
	}
	mCheck, err := LoadProductionManifest(dir)
	if err != nil || mCheck.Generation != mBefore.Generation {
		t.Fatalf("savings-guard mutated manifest: gen=%d want %d", mCheck.Generation, mBefore.Generation)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "history"))
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".v12-upgrade-") {
			t.Fatalf("leftover temp file after skip: %s", e.Name())
		}
	}

	// 2. Tamper test: swap in a mismatched .idx with identical [fromTx..toTx]
	// and recordCount but one shifted middle txNum so the 128-bit (ordinal, txNum)
	// commitment MUST fail closed before publication.
	otherDir := t.TempDir()
	otherRefs, _ := buildVersionedHistoryTrioFixture(t, otherDir, 100, 1999, stateDomainChangeBinaryAccessorVersionV9, false, 1)
	origIdxBytes, err := os.ReadFile(filepath.Join(dir, v9Refs[1].Path))
	if err != nil {
		t.Fatalf("read orig idx: %v", err)
	}
	otherIdxBytes, err := os.ReadFile(filepath.Join(otherDir, otherRefs[1].Path))
	if err != nil {
		t.Fatalf("read other idx: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, v9Refs[1].Path), otherIdxBytes, 0o644); err != nil {
		t.Fatalf("overwrite idx: %v", err)
	}
	if _, err := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{Workers: 1}); err == nil {
		t.Fatal("upgrade succeeded despite mismatched .idx (ordinal, txNum) commitment")
	}
	// Restore original .idx and verify clean recovery still succeeds.
	if err := os.WriteFile(filepath.Join(dir, v9Refs[1].Path), origIdxBytes, 0o644); err != nil {
		t.Fatalf("restore idx: %v", err)
	}
	okRes, err := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{Workers: 1, MinSavingsPercent: 1})
	if err != nil || okRes.Upgraded != 1 {
		t.Fatalf("recovery upgrade after tamper restore failed: res=%+v err=%v", okRes, err)
	}
}

func TestIdleRunnerUpgradeHistoryAccessorsV12LowestPriorityAndNoOpSettled(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Two non-contiguous trios (V9 + V10) so Stage-2 cannot merge them, allowing
	// us to verify bounded 1-segment-per-idle-turn V12 upgrade pacing and final
	// 0-syscall settle.
	v9Refs, _ := buildVersionedHistoryTrioFixture(t, dir, 100, 1999, stateDomainChangeBinaryAccessorVersionV9, false, 0)
	v10Refs, _ := buildVersionedHistoryTrioFixture(t, dir, 5000, 8999, stateDomainChangeBinaryAccessorVersionV10, true, 0)
	if _, err := NewAggregator(dir).Integrate(v9Refs[0].FromTxNum, v9Refs[0].ToTxNum, v9Refs); err != nil {
		t.Fatalf("Integrate v9: %v", err)
	}
	if _, err := NewAggregator(dir).Integrate(v10Refs[0].FromTxNum, v10Refs[0].ToTxNum, v10Refs); err != nil {
		t.Fatalf("Integrate v10: %v", err)
	}

	runner := NewRunner(nil, Config{
		Enabled:                    true,
		Dir:                        dir,
		HistoryDataset:             SegmentDatasetStateDomainChange,
		CompactMaxSteps:            64,
		MaxCompactionPasses:        1,
		HistoryCatchupMode:         HistoryCatchupThroughput,
		UpgradeHistoryAccessorsV12: true,
		HeavyWorkGate:              maintenance.NewHeavyWorkGateWithCooldown(10 * time.Millisecond),
		HistoryLoadProbe:           func() maintenance.StoragePressure { return healthyHistoryLoad(time.Now()) },
	})
	t.Cleanup(runner.cancel)

	// 1. Busy mode MUST NEVER run V9/V10 -> V12 upgrades (including during startup
	// syncSeenAt grace window).
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if runner.hasPotentialHistoryAccessorV12Upgrade(m, true) {
		t.Fatal("busy mode reported potential V12 accessor upgrade")
	}
	if !runner.hasPotentialHistoryAccessorV12Upgrade(m, false) {
		t.Fatal("idle mode failed to detect eligible V9/V10 accessors")
	}
	busyRes, err := runner.compactHistory(ctx, false)
	if err != nil {
		t.Fatalf("startup-busy turn: %v", err)
	}
	if busyRes.AccessorsUpgradedV12 {
		t.Fatal("startup busy grace window unexpectedly upgraded accessor to V12")
	}

	// Transition runner into settled healthy idle mode with a fresh short-cooldown gate.
	runner.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGateWithCooldown(5 * time.Millisecond)
	runner.historyLoad.syncSeenAt = time.Time{}
	runner.historyLoad.level, runner.historyLoad.good = 3, 3
	runner.historyLoad.sample = healthyHistoryLoad(time.Now())
	runner.historyLoad.lastAccepted = time.Now()
	runner.compactionBudget.notBefore = time.Time{}

	// 2. Run idle turns until both V9 and V10 accessors upgrade one per turn and
	// the runner settles into a no-op.
	upgradedTurns := 0
	for turn := 0; turn < 30; turn++ {
		time.Sleep(10 * time.Millisecond)
		res, err := runner.compactHistory(ctx, false)
		if err != nil {
			t.Fatalf("idle turn %d: %v", turn, err)
		}
		if res.AccessorsUpgradedV12 {
			if res.AccessorUpgradeV12.Upgraded != 1 {
				t.Fatalf("expected exactly 1 upgraded accessor per idle turn, got %+v", res.AccessorUpgradeV12)
			}
			upgradedTurns++
		}
		if upgradedTurns == 2 && !res.Merged && !res.RoutingBuilt && !res.EventLogsCompacted && !res.AccessorsUpgradedV12 {
			break
		}
	}
	if upgradedTurns != 2 {
		t.Fatalf("idle runner upgraded %d turns, want 2 (1 V9 + 1 V10)", upgradedTurns)
	}

	// 3. After V12 upgrade + subsequent routing refresh settle, idle readiness
	// must report false and cache accessorV12UpgradeIdleGen for 0-syscall no-op.
	mAfter, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest after settle: %v", err)
	}
	if has, err := runner.hasPotentialIdleCompaction(time.Now()); err != nil || has {
		t.Fatalf("expected settled idle compaction = false, got (%v, %v)", has, err)
	}
	if runner.compactionBudget.accessorV12UpgradeIdleGen != mAfter.Generation {
		t.Fatalf("accessorV12UpgradeIdleGen = %d, want %d", runner.compactionBudget.accessorV12UpgradeIdleGen, mAfter.Generation)
	}
}

func collectHistorySegmentFiles(t *testing.T, dir string) map[string]struct{} {
	t.Helper()
	files := make(map[string]struct{})
	err := filepath.Walk(dir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if strings.HasSuffix(rel, ".seg") || strings.HasSuffix(rel, ".idx") || strings.HasSuffix(rel, ".kv") {
			files[rel] = struct{}{}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %q: %v", dir, err)
	}
	return files
}

func assertV12TrioIntactAndReadable(t *testing.T, ctx context.Context, dir string, expectedChanges []*rawdb.StateDomainChange, fromTx, toTx uint64) {
	t.Helper()
	mAfter, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if err := mAfter.ValidateProduction(); err != nil {
		t.Fatalf("ValidateProduction: %v", err)
	}
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	candidates := historyCompactionCandidates(mAfter, cfg)
	if len(candidates) != 1 {
		t.Fatalf("active trios = %d, want 1", len(candidates))
	}
	c := candidates[0]
	accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
	idxRef, okIdx := historyCompactionCompanion(c, SegmentInverted)
	if !okAcc || !okIdx {
		t.Fatalf("missing companions for %+v", c.history)
	}
	for _, ref := range []SegmentRef{c.history, idxRef, accRef} {
		size, checksum, metaErr := stateDomainChangeBinaryFileMetadataContext(ctx, filepath.Join(dir, ref.Path))
		if metaErr != nil {
			t.Fatalf("stat/hash active ref %q: %v", ref.Path, metaErr)
		}
		if size != ref.Size || !strings.EqualFold(checksum, ref.Checksum) {
			t.Fatalf("active ref %q mismatch: got (%d,%s), want (%d,%s)", ref.Path, size, checksum, ref.Size, ref.Checksum)
		}
	}
	ver, raw, err := probeHistoryAccessorV12Version(dir, accRef)
	if err != nil || !raw || ver != stateDomainChangeBinaryAccessorVersionV12 {
		t.Fatalf("upgraded accessor %q version=(v%d, raw=%v, err=%v), want V12", accRef.Path, ver, raw, err)
	}
	if err := verifyStateDomainChangeBinaryTriplet(dir, c.history, idxRef, accRef); err != nil {
		t.Fatalf("verifyStateDomainChangeBinaryTriplet(%q): %v", accRef.Path, err)
	}
	byKey := make(map[string][]*rawdb.StateDomainChange)
	for _, ch := range expectedChanges {
		k := string(stateDomainChangeBinaryAccessorKey(ch))
		byKey[k] = append(byKey[k], ch)
	}
	for k, wantRows := range byKey {
		gotRows, err := lookupStateDomainChangeHistoryByAccessorKey(ctx, dir, mAfter, []byte(k), fromTx, toTx)
		if err != nil {
			t.Fatalf("lookup key %x: %v", []byte(k), err)
		}
		if len(gotRows) != len(wantRows) {
			t.Fatalf("key %x rows=%d, want %d", []byte(k), len(gotRows), len(wantRows))
		}
		for i := range wantRows {
			if gotRows[i].TxNum != wantRows[i].TxNum || !bytes.Equal(gotRows[i].Prev, wantRows[i].Prev) {
				t.Fatalf("key %x row %d mismatch: got (tx=%d prev=%x) want (tx=%d prev=%x)",
					[]byte(k), i, gotRows[i].TxNum, gotRows[i].Prev, wantRows[i].TxNum, wantRows[i].Prev)
			}
		}
	}
}

func TestUpgradeHistoryAccessorsV12_ConcurrentPublisherAdoptionPreservesActiveFiles(t *testing.T) {
	ctx := context.Background()

	t.Run("concurrent-in-process-v12-publisher-adoption", func(t *testing.T) {
		dir := t.TempDir()
		v9Refs, v9Changes := buildVersionedHistoryTrioFixture(t, dir, 100, 1999, stateDomainChangeBinaryAccessorVersionV9, false, 0)
		if _, err := NewAggregator(dir).Integrate(v9Refs[0].FromTxNum, v9Refs[0].ToTxNum, v9Refs); err != nil {
			t.Fatalf("Integrate v9: %v", err)
		}

		aInstalled := make(chan struct{})
		releaseA := make(chan struct{})
		var paused atomic.Bool
		prevHook := testAfterHistoryAccessorV12InstallHook
		testAfterHistoryAccessorV12InstallHook = func(hookDir string) {
			if paused.CompareAndSwap(false, true) {
				close(aInstalled)
				<-releaseA
			}
		}
		t.Cleanup(func() { testAfterHistoryAccessorV12InstallHook = prevHook })

		type upgradeOutcome struct {
			res *HistoryAccessorV12UpgradeResult
			err error
		}
		doneA := make(chan upgradeOutcome, 1)
		go func() {
			resA, errA := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{
				Workers:           1,
				MinSavingsPercent: 1,
			})
			doneA <- upgradeOutcome{res: resA, err: errA}
		}()

		select {
		case <-aInstalled:
		case <-time.After(15 * time.Second):
			t.Fatal("timed out waiting for caller A to install V12 destination files")
		}

		// Caller B runs concurrently against the same directory, reuses A's
		// content-addressed files, publishes manifest.json, and deletes oldH/I/A.
		resB, errB := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{
			Workers:           1,
			MinSavingsPercent: 1,
		})
		if errB != nil {
			close(releaseA)
			t.Fatalf("caller B upgrade failed: %v", errB)
		}
		if resB.Upgraded != 1 || resB.Skipped != 0 {
			close(releaseA)
			t.Fatalf("unexpected caller B result: %+v", resB)
		}
		for _, oldRef := range v9Refs {
			if _, err := os.Stat(filepath.Join(dir, oldRef.Path)); !os.IsNotExist(err) {
				close(releaseA)
				t.Fatalf("expected caller B to delete obsolete %q, stat err=%v", oldRef.Path, err)
			}
		}

		// Resume caller A: it must hit errV12SourceChanged, skip cleanly, and
		// MUST NOT delete any of B's active V12 trio files.
		close(releaseA)
		outA := <-doneA
		if outA.err != nil {
			t.Fatalf("caller A returned unexpected error: %v", outA.err)
		}
		if outA.res.Upgraded != 0 || outA.res.Skipped != 1 {
			t.Fatalf("caller A result = %+v, want Upgraded=0 Skipped=1", outA.res)
		}
		assertV12TrioIntactAndReadable(t, ctx, dir, v9Changes, 100, 1999)
	})

	t.Run("cross-process-manifest-adoption-without-reuse-table", func(t *testing.T) {
		dir := t.TempDir()
		v9Refs, v9Changes := buildVersionedHistoryTrioFixture(t, dir, 100, 1999, stateDomainChangeBinaryAccessorVersionV9, false, 0)
		if _, err := NewAggregator(dir).Integrate(v9Refs[0].FromTxNum, v9Refs[0].ToTxNum, v9Refs); err != nil {
			t.Fatalf("Integrate v9: %v", err)
		}
		beforeFiles := collectHistorySegmentFiles(t, dir)

		aInstalled := make(chan struct{})
		releaseA := make(chan struct{})
		var paused atomic.Bool
		prevHook := testAfterHistoryAccessorV12InstallHook
		testAfterHistoryAccessorV12InstallHook = func(hookDir string) {
			if paused.CompareAndSwap(false, true) {
				close(aInstalled)
				<-releaseA
			}
		}
		t.Cleanup(func() { testAfterHistoryAccessorV12InstallHook = prevHook })

		type upgradeOutcome struct {
			res *HistoryAccessorV12UpgradeResult
			err error
		}
		doneA := make(chan upgradeOutcome, 1)
		go func() {
			resA, errA := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{
				Workers:           1,
				MinSavingsPercent: 1,
			})
			doneA <- upgradeOutcome{res: resA, err: errA}
		}()

		select {
		case <-aInstalled:
		case <-time.After(15 * time.Second):
			t.Fatal("timed out waiting for caller A to install V12 destination files")
		}

		// Simulate another OS process adopting A's exact newly installed files
		// into manifest.json directly (without calling recordReusedOutputOwnership
		// in this process's ownership map).
		afterFiles := collectHistorySegmentFiles(t, dir)
		var newSeg, newIdx, newKv string
		for rel := range afterFiles {
			if _, existed := beforeFiles[rel]; existed {
				continue
			}
			switch {
			case strings.HasSuffix(rel, ".seg"):
				newSeg = rel
			case strings.HasSuffix(rel, ".idx"):
				newIdx = rel
			case strings.HasSuffix(rel, ".kv"):
				newKv = rel
			}
		}
		if newSeg == "" || newIdx == "" || newKv == "" {
			close(releaseA)
			t.Fatalf("expected 3 newly installed files (.seg/.idx/.kv), got seg=%q idx=%q kv=%q", newSeg, newIdx, newKv)
		}
		newH, newI, newA := v9Refs[0], v9Refs[1], v9Refs[2]
		newH.Path, newI.Path, newA.Path = newSeg, newIdx, newKv
		var metaErr error
		newA.Size, newA.Checksum, metaErr = stateDomainChangeBinaryFileMetadataContext(ctx, filepath.Join(dir, newA.Path))
		if metaErr != nil {
			close(releaseA)
			t.Fatalf("hash newA: %v", metaErr)
		}
		if _, err := NewAggregator(dir).Integrate(newH.FromTxNum, newH.ToTxNum, []SegmentRef{newH, newI, newA}); err != nil {
			close(releaseA)
			t.Fatalf("external Integrate adopting newRefs: %v", err)
		}

		close(releaseA)
		outA := <-doneA
		if outA.err != nil {
			t.Fatalf("caller A returned unexpected error: %v", outA.err)
		}
		if outA.res.Upgraded != 0 || outA.res.Skipped != 1 {
			t.Fatalf("caller A result = %+v, want Upgraded=0 Skipped=1", outA.res)
		}
		assertV12TrioIntactAndReadable(t, ctx, dir, v9Changes, 100, 1999)
	})

	t.Run("non-adopting-source-change-reclaims-orphans", func(t *testing.T) {
		dir := t.TempDir()
		v9Refs, _ := buildVersionedHistoryTrioFixture(t, dir, 100, 1999, stateDomainChangeBinaryAccessorVersionV9, false, 0)
		if _, err := NewAggregator(dir).Integrate(v9Refs[0].FromTxNum, v9Refs[0].ToTxNum, v9Refs); err != nil {
			t.Fatalf("Integrate v9: %v", err)
		}
		beforeFiles := collectHistorySegmentFiles(t, dir)

		aInstalled := make(chan struct{})
		releaseA := make(chan struct{})
		var paused atomic.Bool
		prevHook := testAfterHistoryAccessorV12InstallHook
		testAfterHistoryAccessorV12InstallHook = func(hookDir string) {
			if paused.CompareAndSwap(false, true) {
				close(aInstalled)
				<-releaseA
			}
		}
		t.Cleanup(func() { testAfterHistoryAccessorV12InstallHook = prevHook })

		type upgradeOutcome struct {
			res *HistoryAccessorV12UpgradeResult
			err error
		}
		doneA := make(chan upgradeOutcome, 1)
		go func() {
			resA, errA := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{
				Workers:           1,
				MinSavingsPercent: 1,
			})
			doneA <- upgradeOutcome{res: resA, err: errA}
		}()

		select {
		case <-aInstalled:
		case <-time.After(15 * time.Second):
			t.Fatal("timed out waiting for caller A to install V12 destination files")
		}

		afterFiles := collectHistorySegmentFiles(t, dir)
		var createdByA []string
		for rel := range afterFiles {
			if _, existed := beforeFiles[rel]; !existed {
				createdByA = append(createdByA, rel)
			}
		}
		if len(createdByA) != 3 {
			close(releaseA)
			t.Fatalf("expected 3 newly created files by A, got %v", createdByA)
		}

		// Replace [100, 1999] with a wider [100, 2499] trio so A's newly created
		// files are genuinely unreferenced and must be reclaimed on rollback.
		widerRefs, widerChanges := buildVersionedHistoryTrioFixture(t, dir, 100, 2499, stateDomainChangeBinaryAccessorVersionV12, false, 0)
		if _, err := NewAggregator(dir).Integrate(widerRefs[0].FromTxNum, widerRefs[0].ToTxNum, widerRefs); err != nil {
			close(releaseA)
			t.Fatalf("Integrate wider replacement: %v", err)
		}

		close(releaseA)
		outA := <-doneA
		if outA.err != nil {
			t.Fatalf("caller A returned unexpected error: %v", outA.err)
		}
		if outA.res.Upgraded != 0 || outA.res.Skipped != 1 {
			t.Fatalf("caller A result = %+v, want Upgraded=0 Skipped=1", outA.res)
		}
		for _, orphan := range createdByA {
			if _, err := os.Stat(filepath.Join(dir, orphan)); !os.IsNotExist(err) {
				t.Fatalf("expected unreferenced rollback output %q to be reclaimed, stat err=%v", orphan, err)
			}
		}
		assertV12TrioIntactAndReadable(t, ctx, dir, widerChanges, 100, 2499)
	})
}

func TestUpgradeHistoryAccessorsV12_StagingBoundPublishAndRollbackNoDeadlock(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	v9Refs, v9Changes := buildVersionedHistoryTrioFixture(t, dir, 100, 1999, stateDomainChangeBinaryAccessorVersionV9, false, 0)
	manifest := NewManifestForChain(100, 1999, v9Refs, ChainIdentity{
		ChainID:     1,
		NetworkID:   1,
		GenesisHash: (common.Hash{1}).Hex(),
	})
	if err := PublishManifest(dir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	root := t.TempDir()
	hot, err := rawdb.NewPebbleDB(filepath.Join(root, "hot"), 16, 16)
	if err != nil {
		t.Fatalf("NewPebbleDB: %v", err)
	}
	stage, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(root, "stage"), 16, 16, false)
	if err != nil {
		_ = hot.Close()
		t.Fatalf("NewHistoryStagingPebbleDB: %v", err)
	}
	t.Cleanup(func() {
		historyStagingRetention.Delete(historyStagingRetentionKey(dir))
		_ = hot.Close()
		_ = stage.Close()
	})

	identity := rawdb.HistoryStagingIdentity{
		Version:     rawdb.HistoryStagingFormatVersion,
		GenesisHash: common.Hash{1},
		NetworkID:   1,
		SourceID:    [32]byte{2},
		TargetID:    [32]byte{3},
	}
	staging, err := rawdb.NewHistoryStagingManager(hot, stage, identity)
	if err != nil {
		t.Fatalf("NewHistoryStagingManager: %v", err)
	}
	if err := staging.Initialize(ctx); err != nil {
		t.Fatalf("staging.Initialize: %v", err)
	}
	if err := staging.InitializeOfflineSourceRoutes(ctx, 1, 1, 1); err != nil {
		t.Fatalf("InitializeOfflineSourceRoutes: %v", err)
	}
	if err := BindHistoryStagingColdRetention(dir, staging); err != nil {
		t.Fatalf("BindHistoryStagingColdRetention: %v", err)
	}
	if releaseRead, err := AcquireHistoryStagingPublicationRead(ctx, dir); err != nil {
		t.Fatalf("pre-test AcquireHistoryStagingPublicationRead: %v", err)
	} else {
		releaseRead()
	}

	// 1. Pre-rename rollback under an active staging binding: remove the newly
	// installed .kv right before coordinated manifest publication so
	// integrateWithPhysicalCheckCoordinatedAndSync fails pre-rename AFTER
	// validate sets stagingBinding.ready=false. Must restore staging readiness,
	// release bound.mu/bound.publication, and reclaim the remaining new .seg/.idx
	// without deadlocking.
	beforeFiles := collectHistorySegmentFiles(t, dir)
	var createdByRollback []string
	prevHook := testAfterHistoryAccessorV12InstallHook
	testAfterHistoryAccessorV12InstallHook = func(hookDir string) {
		_ = filepath.Walk(hookDir, func(path string, info os.FileInfo, walkErr error) error {
			if walkErr != nil || info.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(hookDir, path)
			if err != nil {
				return nil
			}
			rel = filepath.ToSlash(rel)
			if !strings.HasSuffix(rel, ".seg") && !strings.HasSuffix(rel, ".idx") && !strings.HasSuffix(rel, ".kv") {
				return nil
			}
			if _, existed := beforeFiles[rel]; existed {
				return nil
			}
			createdByRollback = append(createdByRollback, rel)
			if strings.HasSuffix(rel, ".kv") {
				_ = os.Remove(filepath.Join(hookDir, rel))
			}
			return nil
		})
	}
	t.Cleanup(func() { testAfterHistoryAccessorV12InstallHook = prevHook })

	rollbackDone := make(chan error, 1)
	go func() {
		_, upErr := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{
			Workers:           1,
			MinSavingsPercent: 1,
			RetainObsolete:    false,
		})
		rollbackDone <- upErr
	}()
	select {
	case rollErr := <-rollbackDone:
		if rollErr == nil {
			t.Fatal("expected pre-rename physical verification error when new .kv was removed")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("staging-bound V12 pre-rename rollback deadlocked")
	}
	testAfterHistoryAccessorV12InstallHook = prevHook

	// Staging readiness must be restored after definitive pre-rename failure.
	if releaseRead, err := AcquireHistoryStagingPublicationRead(ctx, dir); err != nil {
		t.Fatalf("AcquireHistoryStagingPublicationRead after pre-rename rollback: %v", err)
	} else {
		releaseRead()
	}
	// All unreferenced rollback files (.seg/.idx/.kv) must be reclaimed cleanly.
	if len(createdByRollback) != 3 {
		t.Fatalf("expected 3 created files during rollback test, got %v", createdByRollback)
	}
	for _, rel := range createdByRollback {
		if _, err := os.Stat(filepath.Join(dir, rel)); !os.IsNotExist(err) {
			t.Fatalf("expected staging-bound rollback output %q to be reclaimed, stat err=%v", rel, err)
		}
	}
	// Source V9 trio must remain completely untouched.
	for _, oldRef := range v9Refs {
		if _, err := os.Stat(filepath.Join(dir, oldRef.Path)); err != nil {
			t.Fatalf("source V9 file %q damaged during rollback: %v", oldRef.Path, err)
		}
	}

	// 2. Full staging-bound V12 publish with RetainObsolete=false must complete
	// without deadlocking across staging cold rebind and lease-aware obsolete
	// file deletion, keep staging publication read-ready, delete old V9 files,
	// and preserve full V12 read parity.
	type pubOutcome struct {
		res *HistoryAccessorV12UpgradeResult
		err error
	}
	pubDone := make(chan pubOutcome, 1)
	go func() {
		res, upErr := UpgradeHistoryAccessorsV12Context(ctx, dir, HistoryAccessorV12UpgradeOptions{
			Workers:           1,
			MinSavingsPercent: 1,
			RetainObsolete:    false,
		})
		pubDone <- pubOutcome{res: res, err: upErr}
	}()
	var pubOut pubOutcome
	select {
	case pubOut = <-pubDone:
	case <-time.After(15 * time.Second):
		t.Fatal("staging-bound V12 publish + obsolete deletion deadlocked")
	}
	if pubOut.err != nil {
		t.Fatalf("staging-bound V12 upgrade failed: %v", pubOut.err)
	}
	if pubOut.res.Upgraded != 1 || pubOut.res.Skipped != 0 {
		t.Fatalf("unexpected staging-bound V12 upgrade result: %+v", pubOut.res)
	}
	if releaseRead, err := AcquireHistoryStagingPublicationRead(ctx, dir); err != nil {
		t.Fatalf("AcquireHistoryStagingPublicationRead after V12 publish: %v", err)
	} else {
		releaseRead()
	}
	for _, oldRef := range v9Refs {
		if _, err := os.Stat(filepath.Join(dir, oldRef.Path)); !os.IsNotExist(err) {
			t.Fatalf("expected obsolete V9 file %q to be deleted after staging-bound publish, stat err=%v", oldRef.Path, err)
		}
	}
	assertV12TrioIntactAndReadable(t, ctx, dir, v9Changes, 100, 1999)
}
