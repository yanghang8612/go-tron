package snapshots

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func testJournalAddr(prefix byte, tag byte) common.Address {
	raw := make([]byte, 1+common.AccountIDLength)
	raw[0] = prefix
	for i := 1; i < len(raw); i++ {
		raw[i] = tag
	}
	raw[len(raw)-1] = tag ^ 0x5a
	return common.BytesToAddress(raw)
}

func TestBuildV7History_EncodeLogicalKeyParity(t *testing.T) {
	owners := []common.Address{
		testJournalAddr(common.AddressPrefixMainnet, 0x01),
		testJournalAddr(common.AddressPrefixMainnet, 0xff),
		testJournalAddr(0xa0, 0x42),
		{},
	}
	kvDomains := kvdomains.All()
	generations := []uint64{0, 1, 42, (1 << 32) + 7, ^uint64(0)}
	keys := [][]byte{
		nil,
		{},
		{0x00},
		{0x00, 0x01, 0xfe, 0xff},
		bytes.Repeat([]byte{0xab}, 32),
		bytes.Repeat([]byte{0xcd}, 128),
	}

	var legacyScratch []byte
	var journalScratch []byte
	checked := 0
	for _, owner := range owners {
		for _, flat := range []rawdb.StateFlatDomain{
			rawdb.StateFlatDomainAccountLatest,
			rawdb.StateFlatDomainKVGeneration,
		} {
			got := archivejournal.EncodeLogicalKey(flat, owner, 99, kvdomains.ContractStorage, []byte("ignored"))
			want := appendStateDomainChangeBinaryAccessorLookupKey(legacyScratch[:0], flat, owner, 99, kvdomains.ContractStorage, []byte("ignored"))
			if !bytes.Equal(got, want) {
				t.Fatalf("logical key mismatch for flat=%v owner=%x:\n got =%x\n want=%x", flat, owner, got, want)
			}
			journalScratch = archivejournal.AppendLogicalKey(journalScratch[:0], flat, owner, 99, kvdomains.ContractStorage, []byte("ignored"))
			if !bytes.Equal(journalScratch, want) {
				t.Fatalf("AppendLogicalKey mismatch for flat=%v owner=%x", flat, owner)
			}
			checked++
		}
		for _, dom := range kvDomains {
			for _, gen := range generations {
				for _, k := range keys {
					got := archivejournal.EncodeLogicalKey(rawdb.StateFlatDomainKVLatest, owner, gen, dom, k)
					want := appendStateDomainChangeBinaryAccessorLookupKey(legacyScratch[:0], rawdb.StateFlatDomainKVLatest, owner, gen, dom, k)
					if !bytes.Equal(got, want) {
						t.Fatalf("logical key mismatch for kv owner=%x dom=%#x gen=%d key=%x:\n got =%x\n want=%x",
							owner, uint16(dom), gen, k, got, want)
					}
					journalScratch = archivejournal.AppendLogicalKey(journalScratch[:0], rawdb.StateFlatDomainKVLatest, owner, gen, dom, k)
					if !bytes.Equal(journalScratch, want) {
						t.Fatalf("AppendLogicalKey mismatch for kv owner=%x dom=%#x gen=%d", owner, uint16(dom), gen)
					}
					checked++
				}
			}
		}
	}
	if checked < 1000 {
		t.Fatalf("expected broad parity matrix, only checked %d keys", checked)
	}
}

type goldenHistoryFixture struct {
	txRanges []*rawdb.StateTxRange
	byBlock  map[uint64][]*rawdb.StateDomainChange
	fromBlk  uint64
	toBlk    uint64
	fromTx   uint64
	toTx     uint64
}

func makeGoldenHistoryFixture() goldenHistoryFixture {
	ownerA := testJournalAddr(common.AddressPrefixMainnet, 0x11)
	ownerB := testJournalAddr(common.AddressPrefixMainnet, 0x22)
	ownerC := testJournalAddr(common.AddressPrefixMainnet, 0x33)

	txRanges := []*rawdb.StateTxRange{
		// Block 1: empty block at start (tests leading empty block).
		{BlockNum: 1, BlockHash: common.Hash{0x01}, BeginTxNum: 10, EndTxNum: 10},
		// Block 2: mixed domains, absent vs present-empty Prev, same-tx multi-key & same-key repairs/subSeq.
		{BlockNum: 2, BlockHash: common.Hash{0x02}, BeginTxNum: 11, EndTxNum: 14},
		// Block 3: empty interior block.
		{BlockNum: 3, BlockHash: common.Hash{0x03}, BeginTxNum: 15, EndTxNum: 15},
		// Block 4: multi-tx same-key updates + large (>256B) in-place Prev + KVGeneration.
		{BlockNum: 4, BlockHash: common.Hash{0x04}, BeginTxNum: 16, EndTxNum: 19},
		// Block 5: empty trailing block.
		{BlockNum: 5, BlockHash: common.Hash{0x05}, BeginTxNum: 20, EndTxNum: 20},
	}

	largeBlob1 := bytes.Repeat([]byte("large-prev-payload-block4-v1-"), 40) // > 1 KiB -> in-place!
	largeBlob2 := bytes.Repeat([]byte("large-prev-payload-block4-v2-"), 60) // > 1.7 KiB -> in-place!

	byBlock := map[uint64][]*rawdb.StateDomainChange{
		2: {
			// Absent Prev (PrevExists=false, Prev=nil).
			{BlockNum: 2, BlockHash: common.Hash{0x02}, TxNum: 11, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerA, PrevExists: false, NextExists: true, Next: []byte("accA-1")},
			// Present-empty Prev (PrevExists=true, Prev=[]byte{}) — MUST stay distinct from absent!
			{BlockNum: 2, BlockHash: common.Hash{0x02}, TxNum: 11, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{0x00, 0x01}, PrevExists: true, Prev: []byte{}, NextExists: true, Next: []byte("v1")},
			// Same txNum=11, same key, multiple subSeq updates (dense txSubSeq 1, 2, 3).
			{BlockNum: 2, BlockHash: common.Hash{0x02}, TxNum: 11, Seq: 3, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{0x00, 0x01}, PrevExists: true, Prev: []byte("v1"), NextExists: true, Next: []byte("v2")},
			{BlockNum: 2, BlockHash: common.Hash{0x02}, TxNum: 11, Seq: 4, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{0x00, 0x01}, PrevExists: true, Prev: []byte("v2"), NextExists: true, Next: []byte("v3")},
			// Different txNum=12, same key + KVGeneration domain.
			{BlockNum: 2, BlockHash: common.Hash{0x02}, TxNum: 12, Seq: 5, FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: ownerA, PrevExists: true, Prev: []byte{0, 0, 0, 0, 0, 0, 0, 1}, NextExists: true, Next: []byte{0, 0, 0, 0, 0, 0, 0, 2}},
			{BlockNum: 2, BlockHash: common.Hash{0x02}, TxNum: 14, Seq: 6, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerB, PrevExists: true, Prev: []byte{}, NextExists: false},
		},
		4: {
			{BlockNum: 4, BlockHash: common.Hash{0x04}, TxNum: 16, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte{0x00, 0x01}, PrevExists: true, Prev: []byte("v3"), NextExists: true, Next: []byte("v4")},
			{BlockNum: 4, BlockHash: common.Hash{0x04}, TxNum: 17, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerC, Generation: 0, Domain: kvdomains.ContractABI, Key: []byte("abi"), PrevExists: true, Prev: largeBlob1, NextExists: true, Next: largeBlob2},
			{BlockNum: 4, BlockHash: common.Hash{0x04}, TxNum: 18, Seq: 3, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerC, Generation: 0, Domain: kvdomains.ContractABI, Key: []byte("abi"), PrevExists: true, Prev: largeBlob2, NextExists: false},
			{BlockNum: 4, BlockHash: common.Hash{0x04}, TxNum: 19, Seq: 4, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerB, Generation: 2, Domain: kvdomains.SystemDelegation, Key: []byte{0xaa, 0xbb}, PrevExists: false, NextExists: true, Next: []byte("del")},
		},
	}

	return goldenHistoryFixture{
		txRanges: txRanges,
		byBlock:  byBlock,
		fromBlk:  1,
		toBlk:    5,
		fromTx:   10,
		toTx:     20,
	}
}

func seedSealedStateJournal(t *testing.T, fixture goldenHistoryFixture) (*archivejournal.Journal, *archivejournal.ExtentHandle) {
	t.Helper()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "journal"),
		StateEnabled: true,
	})
	if err != nil {
		t.Fatalf("archivejournal.Open: %v", err)
	}
	t.Cleanup(func() { _ = j.Close() })

	frames := make([]archivejournal.FlushedBlockFrames, 0, len(fixture.txRanges))
	for _, tr := range fixture.txRanges {
		frame, err := archivejournal.EncodeStateBlockFrame(tr, fixture.byBlock[tr.BlockNum])
		if err != nil {
			t.Fatalf("EncodeStateBlockFrame blk=%d: %v", tr.BlockNum, err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{
			BlockNum:   tr.BlockNum,
			StateFrame: frame,
		})
	}
	if err := j.AppendBlockFrames(frames); err != nil {
		t.Fatalf("AppendBlockFrames: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Journal.Sync: %v", err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatalf("Journal.PublishAppended: %v", err)
	}
	h, sealed, err := j.SealActiveStateIfNonEmpty()
	if err != nil || !sealed {
		t.Fatalf("SealActiveStateIfNonEmpty: sealed=%v err=%v", sealed, err)
	}
	t.Cleanup(h.Release)
	return j, h
}

func TestBuildV7History_GoldenParityVsLegacyDB(t *testing.T) {
	fixture := makeGoldenHistoryFixture()

	// 1. Build legacy DB reference V7+V13 files.
	db := rawdb.NewMemoryDatabase()
	for _, tr := range fixture.txRanges {
		if err := rawdb.WriteStateTxRange(db, tr.BlockNum, tr.BlockHash, tr.BeginTxNum, tr.EndTxNum); err != nil {
			t.Fatalf("WriteStateTxRange blk=%d: %v", tr.BlockNum, err)
		}
		if rows := fixture.byBlock[tr.BlockNum]; len(rows) > 0 {
			if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
				t.Fatalf("WriteStateDomainChangeBlockRows blk=%d: %v", tr.BlockNum, err)
			}
		}
	}

	legacyDir := t.TempDir()
	relPath := stateDomainChangeHistorySegmentPath(fixture.fromTx, fixture.toTx)
	legacyRefs, err := BuildStateDomainChangeHistorySegmentsFromDBByBlockRangeContext(
		context.Background(),
		db,
		legacyDir,
		fixture.fromTx,
		fixture.toTx,
		fixture.fromBlk,
		fixture.toBlk,
		relPath,
		etl.Options{TempDir: filepath.Join(legacyDir, "etl")},
	)
	if err != nil {
		t.Fatalf("legacy BuildStateDomainChangeHistorySegmentsFromDBByBlockRangeContext: %v", err)
	}
	if len(legacyRefs) != 2 {
		t.Fatalf("legacy refs = %d, want 2", len(legacyRefs))
	}
	legacySegBytes, err := os.ReadFile(filepath.Join(legacyDir, legacyRefs[0].Path))
	if err != nil {
		t.Fatalf("read legacy seg: %v", err)
	}
	legacyAccBytes, err := os.ReadFile(filepath.Join(legacyDir, legacyRefs[1].Path))
	if err != nil {
		t.Fatalf("read legacy acc: %v", err)
	}

	// 2. Build via BuildV7HistoryFromJournalExtent across multiple configs:
	//    - cpuWorkers=1 hybrid inline+in-place
	//    - cpuWorkers=4 parallel page compression hybrid
	//    - cpuWorkers=4 100% in-place (inlinePrevMaxBytes=0)
	_, handle := seedSealedStateJournal(t, fixture)

	cases := []struct {
		name       string
		cpuWorkers int
		opts       []V7JournalBuildOption
	}{
		{name: "1cpu_hybrid", cpuWorkers: 1},
		{name: "4cpu_hybrid", cpuWorkers: 4},
		{name: "4cpu_all_inplace", cpuWorkers: 4, opts: []V7JournalBuildOption{WithV7JournalInlinePrevMaxBytes(0)}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jDir := t.TempDir()
			var stats V7JournalBuildStats
			opts := append([]V7JournalBuildOption{WithV7JournalStats(&stats)}, tc.opts...)
			gotRefs, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, jDir, tc.cpuWorkers, opts...)
			if err != nil {
				t.Fatalf("BuildV7HistoryFromJournalExtent: %v", err)
			}
			if !reflect.DeepEqual(gotRefs, legacyRefs) {
				t.Fatalf("SegmentRefs mismatch:\n got =%+v\n want=%+v", gotRefs, legacyRefs)
			}
			gotSegBytes, err := os.ReadFile(filepath.Join(jDir, gotRefs[0].Path))
			if err != nil {
				t.Fatalf("read journal seg: %v", err)
			}
			gotAccBytes, err := os.ReadFile(filepath.Join(jDir, gotRefs[1].Path))
			if err != nil {
				t.Fatalf("read journal acc: %v", err)
			}
			if !bytes.Equal(gotSegBytes, legacySegBytes) {
				t.Fatalf("V7 .seg file is NOT byte-for-byte identical to legacy DB builder (got=%d bytes want=%d bytes)", len(gotSegBytes), len(legacySegBytes))
			}
			if !bytes.Equal(gotAccBytes, legacyAccBytes) {
				t.Fatalf("V13 .kv file is NOT byte-for-byte identical to legacy DB builder (got=%d bytes want=%d bytes)", len(gotAccBytes), len(legacyAccBytes))
			}
			// Zero ETL scratch directory should ever be created.
			if _, statErr := os.Stat(filepath.Join(jDir, "etl")); !os.IsNotExist(statErr) {
				t.Fatalf("expected zero ETL temp dir, got statErr=%v", statErr)
			}
			if err := verifyStateDomainChangeBinaryCompanionsAgainstSegment(jDir, gotRefs[0], SegmentRef{}, gotRefs[1]); err != nil {
				t.Fatalf("companion verification: %v", err)
			}

			// Verify present-empty vs absent Prev readback via Manager.
			if err := PublishManifest(jDir, NewManifest(fixture.fromTx, fixture.toTx, gotRefs)); err != nil {
				t.Fatalf("PublishManifest: %v", err)
			}
			mgr, err := OpenManager(jDir)
			if err != nil {
				t.Fatalf("OpenManager: %v", err)
			}
			defer mgr.Close()

			ownerA := testJournalAddr(common.AddressPrefixMainnet, 0x11)
			var gotVersions []struct {
				tx     uint64
				exists bool
				prev   string
			}
			if err := mgr.IterateStateDomainChangesByKey(fixture.fromTx, fixture.toTx, rawdb.StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, []byte{0x00, 0x01}, func(ch *rawdb.StateDomainChange) (bool, error) {
				gotVersions = append(gotVersions, struct {
					tx     uint64
					exists bool
					prev   string
				}{ch.TxNum, ch.PrevExists, string(ch.Prev)})
				return true, nil
			}); err != nil {
				t.Fatalf("IterateStateDomainChangesByKey: %v", err)
			}
			if len(gotVersions) != 4 ||
				!gotVersions[0].exists || gotVersions[0].prev != "" || gotVersions[0].tx != 11 ||
				gotVersions[1].prev != "v1" || gotVersions[1].tx != 11 ||
				gotVersions[2].prev != "v2" || gotVersions[2].tx != 11 ||
				gotVersions[3].prev != "v3" || gotVersions[3].tx != 16 {
				t.Fatalf("unexpected present-empty/multi-subSeq readback: %+v", gotVersions)
			}

			// Absent Prev check on ownerA account creation.
			var accA []*rawdb.StateDomainChange
			if err := mgr.IterateStateDomainChangesByKey(fixture.fromTx, fixture.toTx, rawdb.StateFlatDomainAccountLatest, ownerA, 0, 0, nil, func(ch *rawdb.StateDomainChange) (bool, error) {
				accA = append(accA, cloneStateDomainChangeForSegment(ch))
				return true, nil
			}); err != nil {
				t.Fatalf("IterateStateDomainChangesByKey accountA: %v", err)
			}
			if len(accA) != 1 || accA[0].PrevExists || len(accA[0].Prev) != 0 {
				t.Fatalf("expected absent Prev for accountA, got %+v", accA)
			}

			// Present-empty Prev check on ownerB account delete.
			ownerB := testJournalAddr(common.AddressPrefixMainnet, 0x22)
			var accB []*rawdb.StateDomainChange
			if err := mgr.IterateStateDomainChangesByKey(fixture.fromTx, fixture.toTx, rawdb.StateFlatDomainAccountLatest, ownerB, 0, 0, nil, func(ch *rawdb.StateDomainChange) (bool, error) {
				accB = append(accB, cloneStateDomainChangeForSegment(ch))
				return true, nil
			}); err != nil {
				t.Fatalf("IterateStateDomainChangesByKey accountB: %v", err)
			}
			if len(accB) != 1 || !accB[0].PrevExists || len(accB[0].Prev) != 0 {
				t.Fatalf("expected present-empty Prev for accountB, got %+v", accB)
			}
		})
	}
}

func TestBuildV7History_EmptyBlocksExtentParity(t *testing.T) {
	fixture := goldenHistoryFixture{
		txRanges: []*rawdb.StateTxRange{
			{BlockNum: 1, BlockHash: common.Hash{0xaa}, BeginTxNum: 1, EndTxNum: 2},
			{BlockNum: 2, BlockHash: common.Hash{0xbb}, BeginTxNum: 3, EndTxNum: 5},
		},
		byBlock: map[uint64][]*rawdb.StateDomainChange{},
		fromBlk: 1,
		toBlk:   2,
		fromTx:  1,
		toTx:    5,
	}

	db := rawdb.NewMemoryDatabase()
	for _, tr := range fixture.txRanges {
		if err := rawdb.WriteStateTxRange(db, tr.BlockNum, tr.BlockHash, tr.BeginTxNum, tr.EndTxNum); err != nil {
			t.Fatal(err)
		}
	}
	legacyDir := t.TempDir()
	relPath := stateDomainChangeHistorySegmentPath(1, 5)
	legacyRefs, err := BuildStateDomainChangeHistorySegmentsFromDBByBlockRangeContext(
		context.Background(), db, legacyDir, 1, 5, 1, 2, relPath, etl.Options{TempDir: filepath.Join(legacyDir, "etl")},
	)
	if err != nil {
		t.Fatalf("legacy empty build: %v", err)
	}

	_, handle := seedSealedStateJournal(t, fixture)
	jDir := t.TempDir()
	gotRefs, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, jDir, 4)
	if err != nil {
		t.Fatalf("journal empty build: %v", err)
	}
	if !reflect.DeepEqual(gotRefs, legacyRefs) {
		t.Fatalf("empty SegmentRefs mismatch:\n got =%+v\n want=%+v", gotRefs, legacyRefs)
	}
	gotSeg, _ := os.ReadFile(filepath.Join(jDir, gotRefs[0].Path))
	wantSeg, _ := os.ReadFile(filepath.Join(legacyDir, legacyRefs[0].Path))
	if !bytes.Equal(gotSeg, wantSeg) {
		t.Fatalf("empty V7 .seg bytes differ")
	}
	gotAcc, _ := os.ReadFile(filepath.Join(jDir, gotRefs[1].Path))
	wantAcc, _ := os.ReadFile(filepath.Join(legacyDir, legacyRefs[1].Path))
	if !bytes.Equal(gotAcc, wantAcc) {
		t.Fatalf("empty V13 .kv bytes differ")
	}
}

func TestBuildV7History_Drax0MultiVersionInPlaceAndParallelParity(t *testing.T) {
	// Simulate TRON #25M-#35M drax-0 multi-MB contract payload (4.36 MiB per version)
	// alongside hundreds of small 32B storage slots spanning multiple 256 KiB V7 pages.
	const draxBlobLen = 4_571_791 // 4.36 MiB
	const draxVersions = 4
	const smallSlotsPerBlock = 200

	draxOwner := testJournalAddr(common.AddressPrefixMainnet, 0xd0)
	smallOwner := testJournalAddr(common.AddressPrefixMainnet, 0x55)

	makeDraxPayload := func(ver byte) []byte {
		buf := make([]byte, draxBlobLen)
		// Structured semi-compressible pattern with distinct header/mid/tail bytes per version.
		for i := 0; i < len(buf); i += 64 {
			buf[i] = ver
			buf[i+1] = byte(i >> 8)
			buf[i+2] = byte(i >> 16)
			if i+63 < len(buf) {
				buf[i+63] = ver ^ 0xa5
			}
		}
		buf[0] = ver
		buf[len(buf)/2] = ver + 17
		buf[len(buf)-1] = ver + 33
		return buf
	}

	expectedBlobs := make([][]byte, draxVersions)
	for v := 0; v < draxVersions; v++ {
		expectedBlobs[v] = makeDraxPayload(byte(v + 1))
	}

	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "journal"),
		StateEnabled: true,
	})
	if err != nil {
		t.Fatalf("archivejournal.Open: %v", err)
	}
	defer j.Close()

	txCursor := uint64(1)
	frames := make([]archivejournal.FlushedBlockFrames, 0, draxVersions)
	for b := 0; b < draxVersions; b++ {
		blkNum := uint64(b + 1)
		blkHash := common.Hash{byte(blkNum)}
		beginTx := txCursor
		rows := make([]*rawdb.StateDomainChange, 0, smallSlotsPerBlock+1)
		seq := uint64(1)

		// 1 multi-MB drax-0 blob per block.
		rows = append(rows, &rawdb.StateDomainChange{
			BlockNum:   blkNum,
			BlockHash:  blkHash,
			TxNum:      txCursor,
			Seq:        seq,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      draxOwner,
			Generation: 0,
			Domain:     kvdomains.SystemDelegation,
			Key:        []byte("drax-0"),
			PrevExists: true,
			Prev:       expectedBlobs[b],
		})
		seq++
		txCursor++

		// Small 32B slots that populate multiple 256 KiB V7 pages (triggers parallel compression).
		for s := 0; s < smallSlotsPerBlock; s++ {
			var k [32]byte
			k[0] = byte(s >> 8)
			k[1] = byte(s)
			k[31] = byte(b)
			val := bytes.Repeat([]byte{byte(s ^ b), byte(s + 3)}, 16) // 32B -> inline!
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum:   blkNum,
				BlockHash:  blkHash,
				TxNum:      txCursor,
				Seq:        seq,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      smallOwner,
				Generation: 0,
				Domain:     kvdomains.ContractStorage,
				Key:        k[:],
				PrevExists: true,
				Prev:       val,
			})
			seq++
			if s%5 == 4 {
				txCursor++
			}
		}
		endTx := txCursor
		txCursor++

		tr := &rawdb.StateTxRange{
			BlockNum:   blkNum,
			BlockHash:  blkHash,
			BeginTxNum: beginTx,
			EndTxNum:   endTx,
		}
		rawFrame, err := archivejournal.EncodeStateBlockFrame(tr, rows)
		if err != nil {
			t.Fatalf("EncodeStateBlockFrame blk=%d: %v", blkNum, err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{
			BlockNum:   blkNum,
			StateFrame: rawFrame,
		})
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
	handle, sealed, err := j.SealActiveStateIfNonEmpty()
	if err != nil || !sealed {
		t.Fatalf("SealActiveStateIfNonEmpty: sealed=%v err=%v", sealed, err)
	}
	defer handle.Release()

	// Build with 1 worker and 4 parallel workers and prove byte-for-byte parity.
	dir1 := t.TempDir()
	var stats1 V7JournalBuildStats
	refs1, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, dir1, 1, WithV7JournalStats(&stats1))
	if err != nil {
		t.Fatalf("BuildV7HistoryFromJournalExtent(1 CPU): %v", err)
	}
	if stats1.InPlacePrevCount != draxVersions {
		t.Fatalf("InPlacePrevCount = %d, want %d", stats1.InPlacePrevCount, draxVersions)
	}
	if stats1.InPlacePrevBytes != draxVersions*draxBlobLen {
		t.Fatalf("InPlacePrevBytes = %d, want %d", stats1.InPlacePrevBytes, draxVersions*draxBlobLen)
	}
	if stats1.InlinePrevCount != draxVersions*smallSlotsPerBlock {
		t.Fatalf("InlinePrevCount = %d, want %d", stats1.InlinePrevCount, draxVersions*smallSlotsPerBlock)
	}
	if _, statErr := os.Stat(filepath.Join(dir1, "etl")); !os.IsNotExist(statErr) {
		t.Fatalf("expected zero ETL scratch dir for drax-0 build, got %v", statErr)
	}

	dir4 := t.TempDir()
	var stats4 V7JournalBuildStats
	refs4, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, dir4, 4, WithV7JournalStats(&stats4))
	if err != nil {
		t.Fatalf("BuildV7HistoryFromJournalExtent(4 CPU): %v", err)
	}
	if !reflect.DeepEqual(refs1, refs4) {
		t.Fatalf("1-CPU vs 4-CPU refs mismatch:\n 1cpu=%+v\n 4cpu=%+v", refs1, refs4)
	}
	seg1, _ := os.ReadFile(filepath.Join(dir1, refs1[0].Path))
	seg4, _ := os.ReadFile(filepath.Join(dir4, refs4[0].Path))
	if !bytes.Equal(seg1, seg4) {
		t.Fatalf("4-CPU parallel V7 .seg bytes differ from 1-CPU build")
	}
	acc1, _ := os.ReadFile(filepath.Join(dir1, refs1[1].Path))
	acc4, _ := os.ReadFile(filepath.Join(dir4, refs4[1].Path))
	if !bytes.Equal(acc1, acc4) {
		t.Fatalf("4-CPU parallel V13 .kv bytes differ from 1-CPU build")
	}

	// Verify lockstep companion integrity and read back all 4 multi-MB drax-0 versions.
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir4, refs4[0], SegmentRef{}, refs4[1]); err != nil {
		t.Fatalf("verify drax-0 companion pair: %v", err)
	}
	meta := handle.Meta()
	if err := PublishManifest(dir4, NewManifest(meta.FromTxNum, meta.ToTxNum, refs4)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir4)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	defer mgr.Close()

	var readBack [][]byte
	if err := mgr.IterateStateDomainChangesByKey(meta.FromTxNum, meta.ToTxNum, rawdb.StateFlatDomainKVLatest, draxOwner, 0, kvdomains.SystemDelegation, []byte("drax-0"), func(ch *rawdb.StateDomainChange) (bool, error) {
		readBack = append(readBack, append([]byte(nil), ch.Prev...))
		return true, nil
	}); err != nil {
		t.Fatalf("read back drax-0 versions: %v", err)
	}
	if len(readBack) != draxVersions {
		t.Fatalf("readBack drax-0 versions = %d, want %d", len(readBack), draxVersions)
	}
	for i := range readBack {
		if !bytes.Equal(readBack[i], expectedBlobs[i]) {
			t.Fatalf("drax-0 version %d content mismatch (len=%d want=%d)", i, len(readBack[i]), len(expectedBlobs[i]))
		}
	}
}

func TestBuildV7History_NonContiguousRepairSeq(t *testing.T) {
	owner := testJournalAddr(common.AddressPrefixMainnet, 0x91)
	fixture := goldenHistoryFixture{
		txRanges: []*rawdb.StateTxRange{
			{BlockNum: 1, BlockHash: common.Hash{0x11}, BeginTxNum: 1, EndTxNum: 2},
		},
		byBlock: map[uint64][]*rawdb.StateDomainChange{
			1: {
				{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 1, Seq: 10, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte{0x01}, PrevExists: true, Prev: []byte("r0")},
				{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 1, Seq: 42, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte{0x01}, PrevExists: true, Prev: []byte("r1")},
				{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 1, Seq: 99, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte{0x01}, PrevExists: true, Prev: []byte("r2")},
				{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 2, Seq: 150, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte{0x01}, PrevExists: true, Prev: []byte("r3")},
			},
		},
		fromBlk: 1,
		toBlk:   1,
		fromTx:  1,
		toTx:    2,
	}
	_, handle := seedSealedStateJournal(t, fixture)
	dir := t.TempDir()
	refs, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, dir, 4)
	if err != nil {
		t.Fatalf("BuildV7HistoryFromJournalExtent(repair seq): %v", err)
	}
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir, refs[0], SegmentRef{}, refs[1]); err != nil {
		t.Fatalf("companion verification(repair seq): %v", err)
	}
	changes, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, refs[0])
	if err != nil {
		t.Fatalf("read back repair seq: %v", err)
	}
	if len(changes) != 4 || string(changes[0].Prev) != "r0" || string(changes[1].Prev) != "r1" || string(changes[2].Prev) != "r2" || string(changes[3].Prev) != "r3" {
		t.Fatalf("unexpected repair seq readback: %+v", changes)
	}
}

func TestBuildV7History_CanceledContextCleansUp(t *testing.T) {
	fixture := makeGoldenHistoryFixture()
	_, handle := seedSealedStateJournal(t, fixture)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	dir := t.TempDir()
	_, err := BuildV7HistoryFromJournalExtent(ctx, handle, dir, 4)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func BenchmarkBuildV7History_JournalDescriptorVsLegacyDB(b *testing.B) {
	const (
		numBlocks       = 64
		rowsPerBlock    = 256
		uniqueKeyMod    = 2048
		largeEveryNRows = 128
		largeValBytes   = 16 << 10
	)

	owners := make([]common.Address, 16)
	for i := range owners {
		owners[i] = testJournalAddr(common.AddressPrefixMainnet, byte(i+1))
	}
	largePayload := bytes.Repeat([]byte("benchmark-large-prev-value-0123456789abcdef"), largeValBytes/43+1)[:largeValBytes]

	db := rawdb.NewMemoryDatabase()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(b.TempDir(), "journal"),
		StateEnabled: true,
	})
	if err != nil {
		b.Fatalf("archivejournal.Open: %v", err)
	}
	defer j.Close()

	txCursor := uint64(1)
	var (
		fromTx uint64 = 1
		toTx   uint64
		frames = make([]archivejournal.FlushedBlockFrames, 0, numBlocks)
	)
	for blk := uint64(1); blk <= numBlocks; blk++ {
		blkHash := common.Hash{byte(blk >> 8), byte(blk)}
		beginTx := txCursor
		rows := make([]*rawdb.StateDomainChange, 0, rowsPerBlock)
		for r := 0; r < rowsPerBlock; r++ {
			kIdx := (int(blk)*31 + r) % uniqueKeyMod
			owner := owners[kIdx%len(owners)]
			var key [32]byte
			key[0] = byte(kIdx >> 8)
			key[1] = byte(kIdx)
			prev := []byte(fmt.Sprintf("slot-value-%06d-%04d-padding-32", kIdx, blk))
			if r%largeEveryNRows == 0 {
				prev = largePayload
			}
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum:   blk,
				BlockHash:  blkHash,
				TxNum:      txCursor,
				Seq:        uint64(r + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 0,
				Domain:     kvdomains.ContractStorage,
				Key:        key[:],
				PrevExists: true,
				Prev:       prev,
			})
			if r%4 == 3 {
				txCursor++
			}
		}
		endTx := txCursor
		toTx = endTx
		txCursor++

		tr := &rawdb.StateTxRange{
			BlockNum:   blk,
			BlockHash:  blkHash,
			BeginTxNum: beginTx,
			EndTxNum:   endTx,
		}
		if err := rawdb.WriteStateTxRange(db, blk, blkHash, beginTx, endTx); err != nil {
			b.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
			b.Fatal(err)
		}
		frame, err := archivejournal.EncodeStateBlockFrame(tr, rows)
		if err != nil {
			b.Fatal(err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, StateFrame: frame})
	}
	if err := j.AppendBlockFrames(frames); err != nil {
		b.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		b.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		b.Fatal(err)
	}
	handle, sealed, err := j.SealActiveStateIfNonEmpty()
	if err != nil || !sealed {
		b.Fatalf("SealActiveStateIfNonEmpty: sealed=%v err=%v", sealed, err)
	}
	defer handle.Release()

	relPath := stateDomainChangeHistorySegmentPath(fromTx, toTx)

	b.Run("JournalDescriptor_1CPU", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dir := b.TempDir()
			if _, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, dir, 1); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("JournalDescriptor_4CPU", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dir := b.TempDir()
			if _, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, dir, 4); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("LegacyDB_ETL", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dir := b.TempDir()
			if _, err := BuildStateDomainChangeHistorySegmentsFromDBByBlockRangeContext(
				context.Background(),
				db,
				dir,
				fromTx,
				toTx,
				1,
				numBlocks,
				relPath,
				etl.Options{TempDir: filepath.Join(dir, "etl")},
			); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestBuildV7HistoryFromJournalExtent_KeyArenaCapAndMultiSlabParity(t *testing.T) {
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          filepath.Join(t.TempDir(), "journal"),
		StateEnabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	owner := testJournalAddr(common.AddressPrefixMainnet, 0x33)
	var frames []archivejournal.FlushedBlockFrames
	tx := uint64(1)
	for blk := uint64(1); blk <= 8; blk++ {
		h := common.Hash{byte(blk)}
		beginTx := tx
		var rows []*rawdb.StateDomainChange
		for s := 0; s < 40; s++ {
			slot := make([]byte, 32)
			slot[0] = byte(blk)
			slot[31] = byte(s)
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum: blk, BlockHash: h, TxNum: tx, Seq: uint64(s + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner, Domain: kvdomains.ContractStorage,
				Key: slot, PrevExists: true, Prev: []byte("slab-parity-prev-value"),
			})
			tx++
		}
		sf, err := archivejournal.EncodeStateBlockFrame(&rawdb.StateTxRange{
			BlockNum: blk, BlockHash: h, BeginTxNum: beginTx, EndTxNum: tx - 1,
		}, rows)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, archivejournal.FlushedBlockFrames{BlockNum: blk, StateFrame: sf})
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
	handle, sealed, err := j.SealActiveStateIfNonEmpty()
	if err != nil || !sealed {
		t.Fatalf("seal: sealed=%v err=%v", sealed, err)
	}
	defer handle.Release()

	// 1. Key arena cap smaller than total unique key bytes MUST fail cleanly!
	if _, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, t.TempDir(), 2, WithV7JournalKeyArenaCap(256)); err == nil {
		t.Fatal("expected error when unique keys exceed WithV7JournalKeyArenaCap(256)")
	}

	// 2. Small key arena cap that fits across multiple slabs + small inline Prev arena cap
	// produces byte-for-byte identical V7+V13 checksums as default caps!
	refsDefault, err := BuildV7HistoryFromJournalExtent(context.Background(), handle, t.TempDir(), 2)
	if err != nil {
		t.Fatalf("default build failed: %v", err)
	}
	refsTight, err := BuildV7HistoryFromJournalExtent(
		context.Background(), handle, t.TempDir(), 2,
		WithV7JournalKeyArenaCap(64<<10),
		WithV7JournalSmallPrevArenaCap(1024),
	)
	if err != nil {
		t.Fatalf("tight-cap build failed: %v", err)
	}
	if refsDefault[0].Checksum != refsTight[0].Checksum || refsDefault[1].Checksum != refsTight[1].Checksum {
		t.Fatalf("checksum mismatch between default and tight-cap builds: seg %s vs %s, acc %s vs %s",
			refsDefault[0].Checksum, refsTight[0].Checksum, refsDefault[1].Checksum, refsTight[1].Checksum)
	}
}
