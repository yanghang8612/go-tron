package archivejournal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func makeStateFrame(t *testing.T, blockNum, beginTx, endTx uint64, changes []*rawdb.StateDomainChange) []byte {
	t.Helper()
	tr := &rawdb.StateTxRange{
		BlockNum:   blockNum,
		BlockHash:  testHash(byte(blockNum)),
		BeginTxNum: beginTx,
		EndTxNum:   endTx,
	}
	for _, ch := range changes {
		ch.BlockNum = blockNum
		ch.BlockHash = tr.BlockHash
	}
	raw, err := EncodeStateBlockFrame(tr, changes)
	if err != nil {
		t.Fatalf("EncodeStateBlockFrame(%d): %v", blockNum, err)
	}
	return raw
}

func makeCallTraceFrame(t *testing.T, blockNum, beginTx uint64, txCount uint32, mask uint64, entries []rawdb.CallTraceBlockEntry) []byte {
	t.Helper()
	rec := &rawdb.CallTraceBlockRecord{
		BlockNum:               blockNum,
		TxCount:                txCount,
		PrecompilePresenceMask: mask,
		Entries:                entries,
	}
	raw, err := EncodeCallTraceBlockFrame(rec, testHash(byte(blockNum^0x33)), beginTx)
	if err != nil {
		t.Fatalf("EncodeCallTraceBlockFrame(%d): %v", blockNum, err)
	}
	return raw
}

func openTestJournal(t *testing.T, useMemory bool, cfg Config) *Journal {
	t.Helper()
	if useMemory {
		j, err := OpenMemory(cfg)
		if err != nil {
			t.Fatalf("OpenMemory: %v", err)
		}
		return j
	}
	if cfg.Dir == "" {
		cfg.Dir = t.TempDir()
	}
	j, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open(%s): %v", cfg.Dir, err)
	}
	return j
}

func TestTwoPhaseVisibilityAndSyncOrdering(t *testing.T) {
	for _, mem := range []bool{false, true} {
		name := "disk"
		if mem {
			name = "memory"
		}
		t.Run(name, func(t *testing.T) {
			j := openTestJournal(t, mem, Config{
				StateEnabled:         true,
				CallTracesEnabled:    true,
				CallTraceEpochBlocks: 2,
				LiveTipStateLimits:   StateSealLimits{MaxBlocks: 2},
			})
			defer j.Close()

			a1 := testAddr(0x10)
			f1 := makeStateFrame(t, 1, 1, 2, []*rawdb.StateDomainChange{
				{TxNum: 1, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: []byte("v1")},
			})
			c1 := makeCallTraceFrame(t, 1, 1, 2, 0x1, []rawdb.CallTraceBlockEntry{
				{Addr: a1.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
			})
			f2 := makeStateFrame(t, 2, 3, 4, []*rawdb.StateDomainChange{
				{TxNum: 3, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: []byte("v2")},
			})
			c2 := makeCallTraceFrame(t, 2, 3, 2, 0x2, []rawdb.CallTraceBlockEntry{
				{Addr: a1.AccountID(), TxIndex: 1, Role: rawdb.CallTraceRoleTo},
			})

			// Append without Sync/Publish -> must be invisible!
			if err := j.AppendBlockFrames([]FlushedBlockFrames{
				{BlockNum: 1, StateFrame: f1, CallTraceFrame: c1},
				{BlockNum: 2, StateFrame: f2, CallTraceFrame: c2},
			}); err != nil {
				t.Fatalf("AppendBlockFrames: %v", err)
			}
			// Publish before Sync must fail with ErrUnpublishedPending.
			if err := j.PublishAppended(); !errors.Is(err, ErrUnpublishedPending) {
				t.Fatalf("expected ErrUnpublishedPending before Sync, got %v", err)
			}
			sv, relS := j.PinStateView(100)
			if _, _, ok := sv.Bounds(); ok {
				t.Fatal("unpublished state blocks leaked into StateView")
			}
			relS()
			cv, relC := j.PinCallTraceView(100)
			if _, _, ok := cv.Bounds(); ok {
				t.Fatal("unpublished calltrace blocks leaked into CallTraceView")
			}
			relC()
			if b, steps := j.StateJournalBacklog(); b != 0 || steps != 0 {
				t.Fatalf("unpublished state leaked into backlog: bytes=%d steps=%d", b, steps)
			}
			if _, ok := j.NextSealedStateExtent(); ok {
				t.Fatal("unpublished sealed state extent returned before PublishAppended")
			}

			// Sync + Publish -> now visible atomically!
			if err := j.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			if err := j.PublishAppended(); err != nil {
				t.Fatalf("PublishAppended: %v", err)
			}
			sv, relS = j.PinStateView(100)
			from, to, ok := sv.Bounds()
			relS()
			if !ok || from != 1 || to != 2 {
				t.Fatalf("published StateView bounds = (%d,%d,%v), want (1,2,true)", from, to, ok)
			}
			if b, steps := j.StateJournalBacklog(); b == 0 || steps != 1 {
				t.Fatalf("expected 1 sealed state extent in backlog, got bytes=%d steps=%d", b, steps)
			}
			h, ok := j.NextSealedStateExtent()
			if !ok || h.Meta().FromBlock != 1 || h.Meta().ToBlock != 2 {
				t.Fatalf("NextSealedStateExtent unexpected: ok=%v meta=%+v", ok, h.Meta())
			}
			h.Release()
		})
	}
}

func TestMultiDimensionalStateSealingAndSingleHugeBlock(t *testing.T) {
	a1 := testAddr(0x31)

	tests := []struct {
		name   string
		limits StateSealLimits
		build  func(t *testing.T) [][]byte
		want   int // expected sealed extents
	}{
		{
			name:   "MaxBlocks",
			limits: StateSealLimits{MaxBlocks: 2},
			build: func(t *testing.T) [][]byte {
				return [][]byte{
					makeStateFrame(t, 1, 1, 1, nil),
					makeStateFrame(t, 2, 2, 2, nil),
					makeStateFrame(t, 3, 3, 3, nil),
					makeStateFrame(t, 4, 4, 4, nil),
				}
			},
			want: 2,
		},
		{
			name:   "MaxTxNums",
			limits: StateSealLimits{MaxTxNums: 10},
			build: func(t *testing.T) [][]byte {
				return [][]byte{
					makeStateFrame(t, 1, 1, 6, nil),  // span 6
					makeStateFrame(t, 2, 7, 15, nil), // adding would make span 15 > 10 -> seal blk 1, blk 2 span 9
					makeStateFrame(t, 3, 16, 25, nil),
				}
			},
			want: 3, // blk 1 sealed before blk 2; blk 2 sealed before blk 3; blk 3 span 10 >= 10 seals immediately
		},
		{
			name:   "MaxLogicalPrevBytes",
			limits: StateSealLimits{MaxLogicalPrevBytes: 100},
			build: func(t *testing.T) [][]byte {
				p60 := bytes.Repeat([]byte{'a'}, 60)
				return [][]byte{
					makeStateFrame(t, 1, 1, 1, []*rawdb.StateDomainChange{{TxNum: 1, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: p60}}),
					makeStateFrame(t, 2, 2, 2, []*rawdb.StateDomainChange{{TxNum: 2, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: p60}}),
				}
			},
			want: 1, // blk 1 sealed before blk 2; blk 2 stays active (60 < 100)
		},
		{
			name:   "MaxRecords",
			limits: StateSealLimits{MaxRecords: 3},
			build: func(t *testing.T) [][]byte {
				mkRows := func(tx uint64, n int) []*rawdb.StateDomainChange {
					out := make([]*rawdb.StateDomainChange, n)
					for i := 0; i < n; i++ {
						out[i] = &rawdb.StateDomainChange{TxNum: tx, Seq: uint64(i), FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: false}
					}
					return out
				}
				return [][]byte{
					makeStateFrame(t, 1, 1, 1, mkRows(1, 2)),
					makeStateFrame(t, 2, 2, 2, mkRows(2, 2)), // 2+2 > 3 -> seals blk 1
					makeStateFrame(t, 3, 3, 3, mkRows(3, 1)), // 2+1 == 3 -> seals blk 2..3
				}
			},
			want: 2,
		},
		{
			name:   "MaxFileBytes",
			limits: StateSealLimits{MaxFileBytes: 300},
			build: func(t *testing.T) [][]byte {
				p120 := bytes.Repeat([]byte{'z'}, 120)
				return [][]byte{
					makeStateFrame(t, 1, 1, 1, []*rawdb.StateDomainChange{{TxNum: 1, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: p120}}),
					makeStateFrame(t, 2, 2, 2, []*rawdb.StateDomainChange{{TxNum: 2, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: p120}}),
				}
			},
			want: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			j := openTestJournal(t, false, Config{
				StateEnabled:       true,
				LiveTipStateLimits: tc.limits,
			})
			defer j.Close()
			frames := tc.build(t)
			batch := make([]FlushedBlockFrames, len(frames))
			for i, f := range frames {
				batch[i] = FlushedBlockFrames{BlockNum: uint64(i + 1), StateFrame: f}
			}
			if err := j.AppendBlockFrames(batch); err != nil {
				t.Fatalf("AppendBlockFrames: %v", err)
			}
			if err := j.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			if err := j.PublishAppended(); err != nil {
				t.Fatalf("PublishAppended: %v", err)
			}
			_, steps := j.StateJournalBacklog()
			if int(steps) != tc.want {
				t.Fatalf("sealed steps = %d, want %d", steps, tc.want)
			}
		})
	}

	// Single 4.36 MiB drax-0 block exceeding 1 MiB limits must fit atomically and seal immediately.
	t.Run("SingleHugeDrax0Block", func(t *testing.T) {
		j := openTestJournal(t, false, Config{
			StateEnabled: true,
			LiveTipStateLimits: StateSealLimits{
				MaxBlocks:           100,
				MaxLogicalPrevBytes: 1 << 20,
				MaxFileBytes:        1 << 20,
			},
		})
		defer j.Close()

		const draxSize = 4*1024*1024 + 377_487
		bigPrev := bytes.Repeat([]byte{0x5a}, draxSize)
		f1 := makeStateFrame(t, 1, 1, 1, []*rawdb.StateDomainChange{
			{TxNum: 1, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: []byte("small")},
		})
		f2 := makeStateFrame(t, 2, 2, 2, []*rawdb.StateDomainChange{
			{TxNum: 2, Seq: 0, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: a1, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("drax-0"), PrevExists: true, Prev: bigPrev},
		})
		f3 := makeStateFrame(t, 3, 3, 3, []*rawdb.StateDomainChange{
			{TxNum: 3, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: []byte("after")},
		})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{
			{BlockNum: 1, StateFrame: f1},
			{BlockNum: 2, StateFrame: f2},
			{BlockNum: 3, StateFrame: f3},
		}); err != nil {
			t.Fatalf("AppendBlockFrames: %v", err)
		}
		if err := j.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatalf("PublishAppended: %v", err)
		}
		// Expect blk 1 sealed, blk 2 sealed alone, blk 3 active.
		sealed := j.SealedStateExtents()
		if len(sealed) != 2 {
			t.Fatalf("expected 2 sealed extents, got %d", len(sealed))
		}
		if sealed[0].Meta().FromBlock != 1 || sealed[0].Meta().ToBlock != 1 {
			t.Fatalf("ext 0 bounds = [%d,%d]", sealed[0].Meta().FromBlock, sealed[0].Meta().ToBlock)
		}
		if sealed[1].Meta().FromBlock != 2 || sealed[1].Meta().ToBlock != 2 || sealed[1].Meta().LogicalPrevBytes != draxSize {
			t.Fatalf("ext 1 meta = %+v", sealed[1].Meta())
		}
		// Stream-scan huge extent and verify in-place pread matches bigPrev!
		var preadOK bool
		err := ScanStateExtentFrames(sealed[1].NewDataSectionReader(), ExtentHeaderSize, sealed[1].Meta().DataEndOff, nil,
			func(_ StateFrameHeader, _, _ uint64, _ []byte, prevExists bool, prevFileOff uint64, prevLen uint32, _ io.Reader) error {
				if !prevExists || prevLen != draxSize {
					t.Fatalf("unexpected prev meta: exists=%v len=%d", prevExists, prevLen)
				}
				got := make([]byte, prevLen)
				if _, err := sealed[1].ReaderAt().ReadAt(got, int64(prevFileOff)); err != nil {
					return err
				}
				if !bytes.Equal(got, bigPrev) {
					t.Fatal("pread drax-0 mismatch")
				}
				preadOK = true
				return nil
			})
		if err != nil || !preadOK {
			t.Fatalf("ScanStateExtentFrames huge: err=%v preadOK=%v", err, preadOK)
		}
		for _, h := range sealed {
			h.Release()
		}

		// Explicitly seal active block 3 via SealActiveStateIfNonEmpty.
		h3, ok, err := j.SealActiveStateIfNonEmpty()
		if err != nil || !ok || h3.Meta().FromBlock != 3 || h3.Meta().ToBlock != 3 {
			t.Fatalf("SealActiveStateIfNonEmpty: ok=%v err=%v meta=%+v", ok, err, h3.Meta())
		}
		h3.Release()
		// Second call when empty returns ok=false.
		if _, ok2, err2 := j.SealActiveStateIfNonEmpty(); err2 != nil || ok2 {
			t.Fatalf("expected empty SealActiveStateIfNonEmpty=(false,nil), got (%v,%v)", ok2, err2)
		}
	})
}

func TestStateViewAllIndexModesOracleParity(t *testing.T) {
	ownerA := testAddr(0x01)
	ownerB := testAddr(0x02)

	type blockFixture struct {
		blockNum uint64
		beginTx  uint64
		endTx    uint64
		changes  []*rawdb.StateDomainChange
	}
	fixtures := []blockFixture{
		{
			blockNum: 1, beginTx: 1, endTx: 3,
			changes: []*rawdb.StateDomainChange{
				{TxNum: 1, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerA, PrevExists: false},
				{TxNum: 2, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("aa1"), PrevExists: true, Prev: []byte("p-aa1-t2")},
				{TxNum: 2, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("aa2"), PrevExists: true, Prev: []byte("p-aa2-t2")},
				{TxNum: 3, Seq: 3, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.AccountAssetV2, Key: []byte("tok1"), PrevExists: true, Prev: []byte("p-tok1-t3")},
			},
		},
		{
			blockNum: 2, beginTx: 4, endTx: 5,
			changes: nil, // empty block
		},
		{
			blockNum: 3, beginTx: 6, endTx: 8,
			changes: []*rawdb.StateDomainChange{
				{TxNum: 6, Seq: 0, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("aa1"), PrevExists: true, Prev: []byte("p-aa1-t6")},
				{TxNum: 7, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("ab1"), PrevExists: true, Prev: []byte("p-ab1-t7")},
				{TxNum: 8, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: ownerA, PrevExists: true, Prev: []byte{0, 0, 0, 0, 0, 0, 0, 1}},
			},
		},
		{
			blockNum: 4, beginTx: 9, endTx: 11,
			changes: []*rawdb.StateDomainChange{
				{TxNum: 9, Seq: 0, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 2, Domain: kvdomains.ContractStorage, Key: []byte("aa1"), PrevExists: false},
				{TxNum: 10, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerB, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("aa1"), PrevExists: true, Prev: []byte("p-B-aa1-t10")},
				{TxNum: 11, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("aa1"), PrevExists: true, Prev: []byte("p-aa1-t11")},
			},
		},
	}

	modes := []struct {
		name              string
		useMem            bool
		syncActive        bool
		activeIdxMax      int64
		maxSealedIdxBytes int64
		sealBlocks        uint64
	}{
		{"LiveActiveIndex_Disk", false, false, 32 << 20, 32 << 20, 10},
		{"LiveActiveIndex_Mem", true, false, 32 << 20, 32 << 20, 10},
		{"ActiveOverflowFallback", false, false, 64, 32 << 20, 10},
		{"BulkSyncUnindexedActive", false, true, 32 << 20, 32 << 20, 10},
		{"SealedPromotedIndex", false, false, 32 << 20, 32 << 20, 2},
		{"SealedLazyBuiltIndex", false, true, 32 << 20, 32 << 20, 2},
		{"SealedTooLargeFallback", false, true, 32 << 20, 64, 2},
	}

	ctx := context.Background()
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			j := openTestJournal(t, m.useMem, Config{
				StateEnabled:          true,
				LiveTipStateLimits:    StateSealLimits{MaxBlocks: m.sealBlocks},
				BulkStateLimits:       StateSealLimits{MaxBlocks: m.sealBlocks},
				LiveTipActiveIndexMax: m.activeIdxMax,
				MaxSealedIndexBytes:   m.maxSealedIdxBytes,
				SyncActive:            func() bool { return m.syncActive },
			})
			defer j.Close()

			batch := make([]FlushedBlockFrames, len(fixtures))
			for i, fx := range fixtures {
				// Deep copy changes so fixtures stay pristine across subtests.
				copied := make([]*rawdb.StateDomainChange, len(fx.changes))
				for k, c := range fx.changes {
					cp := *c
					copied[k] = &cp
				}
				batch[i] = FlushedBlockFrames{
					BlockNum:   fx.blockNum,
					StateFrame: makeStateFrame(t, fx.blockNum, fx.beginTx, fx.endTx, copied),
				}
			}
			if err := j.AppendBlockFrames(batch); err != nil {
				t.Fatalf("Append: %v", err)
			}
			if err := j.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			if err := j.PublishAppended(); err != nil {
				t.Fatalf("Publish: %v", err)
			}

			v, rel := j.PinStateView(4)
			defer rel()

			// 1. ReadStateTxRange
			for _, fx := range fixtures {
				tr, ok, err := v.ReadStateTxRange(fx.blockNum)
				if err != nil || !ok || tr.BeginTxNum != fx.beginTx || tr.EndTxNum != fx.endTx {
					t.Fatalf("ReadStateTxRange(%d): ok=%v err=%v tr=%+v", fx.blockNum, ok, err, tr)
				}
			}
			if _, ok, err := v.ReadStateTxRange(99); err != nil || ok {
				t.Fatalf("ReadStateTxRange(99) = (%v,%v), want (false,nil)", ok, err)
			}

			// 2. IterateBlockChanges
			var blk3Rows []*rawdb.StateDomainChange
			if err := v.IterateBlockChanges(3, func(ch *rawdb.StateDomainChange) (bool, error) {
				blk3Rows = append(blk3Rows, ch)
				return true, nil
			}); err != nil || len(blk3Rows) != 3 || blk3Rows[0].TxNum != 6 || blk3Rows[2].FlatDomain != rawdb.StateFlatDomainKVGeneration {
				t.Fatalf("IterateBlockChanges(3) mismatch: err=%v rows=%d", err, len(blk3Rows))
			}

			// 3. ReadFirstChangeAfter (raw logical key)
			lkAA1 := EncodeLogicalKey(rawdb.StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, []byte("aa1"))
			ch, err := v.ReadFirstChangeAfter(ctx, lkAA1, 2, 11)
			if err != nil || ch == nil || ch.TxNum != 6 || string(ch.Prev) != "p-aa1-t6" {
				t.Fatalf("ReadFirstChangeAfter(>2): err=%v ch=%+v", err, ch)
			}
			ch, err = v.ReadFirstChangeAfter(ctx, lkAA1, 0, 11)
			if err != nil || ch == nil || ch.TxNum != 2 || string(ch.Prev) != "p-aa1-t2" {
				t.Fatalf("ReadFirstChangeAfter(>0): err=%v ch=%+v", err, ch)
			}

			// 4. FirstChangeByKey with block window (fromBlock, toBlock]
			ch, err = v.FirstChangeByKey(ctx, 1, 4, 2, 11, rawdb.StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, []byte("aa1"))
			if err != nil || ch == nil || ch.TxNum != 6 || ch.BlockNum != 3 {
				t.Fatalf("FirstChangeByKey(1,4): err=%v ch=%+v", err, ch)
			}
			// Bounded view maxBlock=3 excludes block 4
			v3, rel3 := j.PinStateView(3)
			ch, err = v3.FirstChangeByKey(ctx, 3, 4, 8, 11, rawdb.StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, []byte("aa1"))
			rel3()
			if err != nil || ch != nil {
				t.Fatalf("PinStateView(3) leaked block 4: err=%v ch=%+v", err, ch)
			}

			// 5. FirstChangesByKeys
			gotKeys, err := v.FirstChangesByKeys(ctx, 0, 4, 1, 11, ownerA, 1, kvdomains.ContractStorage, [][]byte{[]byte("aa1"), []byte("aa2"), []byte("ab1"), []byte("missing")})
			if err != nil || len(gotKeys) != 3 ||
				string(gotKeys["aa1"].Prev) != "p-aa1-t2" ||
				string(gotKeys["aa2"].Prev) != "p-aa2-t2" ||
				string(gotKeys["ab1"].Prev) != "p-ab1-t7" {
				t.Fatalf("FirstChangesByKeys mismatch: err=%v got=%+v", err, gotKeys)
			}

			// 6. FirstChangesByPrefix (with skipKey)
			gotPfx, err := v.FirstChangesByPrefix(ctx, 0, 4, 0, 11, ownerA, 1, kvdomains.ContractStorage, []byte("aa"), func(k []byte) bool {
				return string(k) == "aa2"
			})
			if err != nil || len(gotPfx) != 1 || string(gotPfx["aa1"].Prev) != "p-aa1-t2" {
				t.Fatalf("FirstChangesByPrefix mismatch: err=%v got=%+v", err, gotPfx)
			}

			// 7. FirstChangesByDomains
			gotDoms, err := v.FirstChangesByDomains(ctx, 0, 4, 0, 11, ownerA, 1, []kvdomains.KVDomain{kvdomains.ContractStorage, kvdomains.AccountAssetV2}, nil)
			if err != nil || len(gotDoms[kvdomains.ContractStorage]) != 3 || len(gotDoms[kvdomains.AccountAssetV2]) != 1 ||
				string(gotDoms[kvdomains.AccountAssetV2]["tok1"].Prev) != "p-tok1-t3" {
				t.Fatalf("FirstChangesByDomains mismatch: err=%v got=%+v", err, gotDoms)
			}

			// 8. IterateChangesByKey (all chronological mutations of aa1 gen=1: tx 2, 6, 11)
			var iterTxs []uint64
			if err := v.IterateChangesByKey(ctx, 0, 4, 0, 11, rawdb.StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, []byte("aa1"), func(ch *rawdb.StateDomainChange) (bool, error) {
				iterTxs = append(iterTxs, ch.TxNum)
				return true, nil
			}); err != nil {
				t.Fatalf("IterateChangesByKey: %v", err)
			}
			if len(iterTxs) != 3 || iterTxs[0] != 2 || iterTxs[1] != 6 || iterTxs[2] != 11 {
				t.Fatalf("IterateChangesByKey txs = %v, want [2 6 11]", iterTxs)
			}

			// 9. IterateChangesByPrefix
			var pfxTxs []uint64
			if err := v.IterateChangesByPrefix(ctx, 0, 4, 0, 11, ownerA, 1, kvdomains.ContractStorage, []byte("a"), func(ch *rawdb.StateDomainChange) (bool, error) {
				pfxTxs = append(pfxTxs, ch.TxNum)
				return true, nil
			}); err != nil {
				t.Fatalf("IterateChangesByPrefix: %v", err)
			}
			if len(pfxTxs) != 5 || pfxTxs[0] != 2 || pfxTxs[1] != 2 || pfxTxs[2] != 6 || pfxTxs[3] != 7 || pfxTxs[4] != 11 {
				t.Fatalf("IterateChangesByPrefix txs = %v, want [2 2 6 7 11]", pfxTxs)
			}
		})
	}
}

func TestStateViewBlockZeroReadFirstChangeAfter(t *testing.T) {
	j := openTestJournal(t, true, Config{StateEnabled: true})
	defer j.Close()

	owner := testAddr(0x77)
	f0 := makeStateFrame(t, 0, 1, 2, []*rawdb.StateDomainChange{
		{TxNum: 1, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner, PrevExists: true, Prev: []byte("genesis-0")},
	})
	if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 0, StateFrame: f0}}); err != nil {
		t.Fatalf("Append blk 0: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	v, rel := j.PinStateView(0)
	defer rel()
	lk := EncodeLogicalKey(rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil)
	ch, err := v.ReadFirstChangeAfter(context.Background(), lk, 0, 2)
	if err != nil || ch == nil || ch.BlockNum != 0 || string(ch.Prev) != "genesis-0" {
		t.Fatalf("ReadFirstChangeAfter block 0 failed: err=%v ch=%+v", err, ch)
	}
}

func TestSealedLazyIndexNotPoisonedByPartialPinView(t *testing.T) {
	// Seal blocks 1..4 in bulk-sync mode (so sealedIdxPtr starts nil).
	// First read through a partial PinStateView(2) triggers lazy sealed-index
	// construction; a subsequent PinStateView(4) must still see blocks 3..4!
	j := openTestJournal(t, false, Config{
		StateEnabled:    true,
		BulkStateLimits: StateSealLimits{MaxBlocks: 4},
		SyncActive:      func() bool { return true },
	})
	defer j.Close()

	owner := testAddr(0x88)
	batch := make([]FlushedBlockFrames, 4)
	for blk := uint64(1); blk <= 4; blk++ {
		tx := blk * 10
		batch[blk-1] = FlushedBlockFrames{
			BlockNum: blk,
			StateFrame: makeStateFrame(t, blk, tx, tx, []*rawdb.StateDomainChange{
				{
					TxNum:      tx,
					Seq:        0,
					FlatDomain: rawdb.StateFlatDomainKVLatest,
					Owner:      owner,
					Generation: 1,
					Domain:     kvdomains.ContractStorage,
					Key:        []byte{byte('k'), byte('0' + blk)},
					PrevExists: true,
					Prev:       []byte{byte(blk)},
				},
			}),
		}
	}
	if err := j.AppendBlockFrames(batch); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	ctx := context.Background()
	// Partial view <= 2 triggers lazy sealedStateIndex build.
	v2, rel2 := j.PinStateView(2)
	ch1, err := v2.FirstChangeByKey(ctx, 0, 2, 0, 100, rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, []byte("k1"))
	if err != nil || ch1 == nil || ch1.BlockNum != 1 {
		rel2()
		t.Fatalf("partial view k1 failed: err=%v ch=%+v", err, ch1)
	}
	// k4 in block 4 MUST NOT be visible through PinStateView(2).
	ch4Hidden, err := v2.FirstChangeByKey(ctx, 0, 4, 0, 100, rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, []byte("k4"))
	rel2()
	if err != nil || ch4Hidden != nil {
		t.Fatalf("partial view leaked k4: err=%v ch=%+v", err, ch4Hidden)
	}

	// Full view <= 4 MUST see k3 and k4 from the same cached sealedStateIndex!
	v4, rel4 := j.PinStateView(4)
	defer rel4()
	ch4, err := v4.FirstChangeByKey(ctx, 0, 4, 0, 100, rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, []byte("k4"))
	if err != nil || ch4 == nil || ch4.BlockNum != 4 || len(ch4.Prev) != 1 || ch4.Prev[0] != 4 {
		t.Fatalf("full view missed k4 after partial-view lazy index build: err=%v ch=%+v", err, ch4)
	}
}

func TestSyncActiveFlipMidExtentStateOracleParity(t *testing.T) {
	syncing := false
	j := openTestJournal(t, false, Config{
		StateEnabled:          true,
		LiveTipStateLimits:    StateSealLimits{MaxBlocks: 4},
		BulkStateLimits:       StateSealLimits{MaxBlocks: 4},
		LiveTipActiveIndexMax: 32 << 20,
		SyncActive:            func() bool { return syncing },
	})
	defer j.Close()

	owner := testAddr(0x66)
	appendBlk := func(blk uint64) {
		t.Helper()
		tx := blk * 10
		f := makeStateFrame(t, blk, tx, tx, []*rawdb.StateDomainChange{
			{
				TxNum:      tx,
				Seq:        0,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Generation: 1,
				Domain:     kvdomains.ContractStorage,
				Key:        []byte{byte('s'), byte('0' + blk)},
				PrevExists: true,
				Prev:       []byte{byte(blk)},
			},
		})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: f}}); err != nil {
			t.Fatalf("Append(%d): %v", blk, err)
		}
		if err := j.Sync(); err != nil {
			t.Fatalf("Sync(%d): %v", blk, err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatalf("Publish(%d): %v", blk, err)
		}
	}

	// Blocks 1..2 appended with SyncActive=false -> activeIdx created & populated.
	appendBlk(1)
	appendBlk(2)

	// Flip SyncActive false -> true mid-extent!
	syncing = true
	// Block 3 appended to SAME still-active extent -> activeIdx MUST be invalidated, not left partial!
	appendBlk(3)

	ctx := context.Background()
	verifyAll := func(maxBlk uint64) {
		t.Helper()
		v, rel := j.PinStateView(maxBlk)
		defer rel()
		for blk := uint64(1); blk <= maxBlk; blk++ {
			k := []byte{byte('s'), byte('0' + blk)}
			ch, err := v.FirstChangeByKey(ctx, 0, maxBlk, 0, 1000, rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
			if err != nil || ch == nil || ch.BlockNum != blk || len(ch.Prev) != 1 || ch.Prev[0] != byte(blk) {
				t.Fatalf("maxBlk=%d missing key s%d after SyncActive flip: err=%v ch=%+v", maxBlk, blk, err, ch)
			}
		}
		pfx, err := v.FirstChangesByPrefix(ctx, 0, maxBlk, 0, 1000, owner, 1, kvdomains.ContractStorage, []byte("s"), nil)
		if err != nil || len(pfx) != int(maxBlk) {
			t.Fatalf("maxBlk=%d FirstChangesByPrefix got %d keys, want %d (err=%v)", maxBlk, len(pfx), maxBlk, err)
		}
	}

	// Pre-seal check (blocks 1..3 in active extent).
	verifyAll(3)

	// Block 4 seals the extent; post-seal check must NOT have promoted a partial index!
	appendBlk(4)
	if _, steps := j.StateJournalBacklog(); steps != 1 {
		t.Fatalf("expected 1 sealed extent at block 4, got %d", steps)
	}
	verifyAll(4)
}

func TestCrossStreamAppendAtomicValidation(t *testing.T) {
	j := openTestJournal(t, false, Config{
		StateEnabled:      true,
		CallTracesEnabled: true,
	})
	defer j.Close()

	a1 := testAddr(0x51)
	sf1 := makeStateFrame(t, 1, 1, 2, []*rawdb.StateDomainChange{
		{TxNum: 1, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: false},
	})
	cf1 := makeCallTraceFrame(t, 1, 1, 2, 0, nil)
	if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 1, StateFrame: sf1, CallTraceFrame: cf1}}); err != nil {
		t.Fatalf("Append blk 1: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync blk 1: %v", err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatalf("Publish blk 1: %v", err)
	}

	// Valid StateFrame for block 2 paired with NON-MONOTONIC CallTraceFrame (block 5) -> MUST fail without mutating State!
	sf2 := makeStateFrame(t, 2, 3, 4, []*rawdb.StateDomainChange{
		{TxNum: 3, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: a1, PrevExists: true, Prev: []byte("ok")},
	})
	cfBad := makeCallTraceFrame(t, 5, 3, 2, 0, nil)
	if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 2, StateFrame: sf2, CallTraceFrame: cfBad}}); err == nil {
		t.Fatal("expected error for non-monotonic CallTraceFrame")
	}

	// Valid StateFrame for block 2 paired with mismatched FlushedBlockFrames.BlockNum=99 -> MUST fail without mutating either stream!
	cf2 := makeCallTraceFrame(t, 2, 3, 2, 0, nil)
	if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 99, StateFrame: sf2, CallTraceFrame: cf2}}); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame for BlockNum mismatch, got %v", err)
	}

	// Subsequent valid block 2 MUST succeed cleanly (proving state was NOT mutated by failed calls)!
	if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 2, StateFrame: sf2, CallTraceFrame: cf2}}); err != nil {
		t.Fatalf("valid Append blk 2 after rejected batches failed: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync blk 2: %v", err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatalf("Publish blk 2: %v", err)
	}
	sv, rel := j.PinStateView(10)
	from, to, ok := sv.Bounds()
	rel()
	if !ok || from != 1 || to != 2 {
		t.Fatalf("bounds = (%d,%d,%v), want (1,2,true)", from, to, ok)
	}
}

func TestCallTraceEpochSealingRotationAndTipIndexOracle(t *testing.T) {
	for _, syncMode := range []bool{false, true} {
		modeName := "liveTipIndexed"
		if syncMode {
			modeName = "bulkSyncUnindexed"
		}
		t.Run(modeName, func(t *testing.T) {
			const epochBlocks = 16
			j := openTestJournal(t, false, Config{
				CallTracesEnabled:       true,
				CallTraceEpochBlocks:    epochBlocks,
				CallTraceTipChunkBlocks: 4,
				CallTraceMaxExtentBytes: 420, // force mid-epoch rotation (multiple extents per epoch)
				SyncActive:              func() bool { return syncMode },
			})
			defer j.Close()

			addrs := []common.AccountID{
				testAddr(0x01).AccountID(),
				testAddr(0x02).AccountID(),
				testAddr(0x03).AccountID(),
			}
			// Build 26 blocks (0..25):
			// - Epoch 0: blocks 0..15 (COMPLETE -> must be ready in backlog & NextSealedCallTraceEpoch)
			// - Epoch 1: blocks 16..25 (PARTIAL -> must NOT count in backlog!)
			oracle := make(map[common.AccountID][]rawdb.CallTraceHit)
			var txCursor uint64 = 100
			for blk := uint64(0); blk < 26; blk++ {
				var entries []rawdb.CallTraceBlockEntry
				txCount := uint32(3)
				// Deterministic multi-role entries across blocks
				a := addrs[blk%uint64(len(addrs))]
				b := addrs[(blk+1)%uint64(len(addrs))]
				roleA := rawdb.CallTraceRoleFrom
				if blk == 2 || blk == 18 {
					roleA |= rawdb.CallTraceRoleCreate
				}
				entries = append(entries,
					rawdb.CallTraceBlockEntry{Addr: a, TxIndex: 0, Role: roleA},
					rawdb.CallTraceBlockEntry{Addr: b, TxIndex: 1, Role: rawdb.CallTraceRoleTo},
					rawdb.CallTraceBlockEntry{Addr: addrs[0], TxIndex: 2, Role: rawdb.CallTraceRoleInternal},
				)
				raw := makeCallTraceFrame(t, blk, txCursor, txCount, uint64(blk), entries)
				_, norm, err := DecodeCallTraceBlockFrame(raw, false)
				if err != nil {
					t.Fatalf("DecodeCallTraceBlockFrame(%d): %v", blk, err)
				}
				for _, e := range norm.Entries {
					oracle[e.Addr] = append(oracle[e.Addr], rawdb.CallTraceHit{
						BlockNum: blk,
						TxIndex:  e.TxIndex,
						TxNum:    txCursor + uint64(e.TxIndex),
						Role:     e.Role,
					})
				}
				if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, CallTraceFrame: raw}}); err != nil {
					t.Fatalf("Append blk %d: %v", blk, err)
				}
				if err := j.Sync(); err != nil {
					t.Fatalf("Sync blk %d: %v", blk, err)
				}
				if err := j.PublishAppended(); err != nil {
					t.Fatalf("Publish blk %d: %v", blk, err)
				}
				txCursor += uint64(txCount)

				// Before block 15, backlog MUST report 0 ready epochs!
				if blk < epochBlocks-1 {
					if bytesReady, epochsReady := j.CallTraceJournalBacklog(); bytesReady != 0 || epochsReady != 0 {
						t.Fatalf("blk %d partial epoch leaked into backlog: bytes=%d epochs=%d", blk, bytesReady, epochsReady)
					}
				}
			}

			// Exactly 1 complete epoch (epoch 0: blocks 0..15) ready; epoch 1 (16..25) partial!
			readyBytes, readyEpochs := j.CallTraceJournalBacklog()
			if readyEpochs != 1 || readyBytes == 0 {
				t.Fatalf("CallTraceJournalBacklog = (%d, %d), want (>0, 1)", readyBytes, readyEpochs)
			}
			ep, handles, ok := j.NextSealedCallTraceEpoch()
			if !ok || ep != 0 {
				t.Fatalf("NextSealedCallTraceEpoch = (%d, %d handles, %v)", ep, len(handles), ok)
			}
			// Verify mid-epoch rotation actually produced >1 extent for epoch 0 and covers [0..15] contiguously!
			if len(handles) < 2 {
				t.Fatalf("expected mid-epoch rotation to produce >=2 extents for epoch 0, got %d", len(handles))
			}
			var prevTo uint64
			for i, h := range handles {
				m := h.Meta()
				if m.EpochID != 0 {
					t.Fatalf("handle %d epoch=%d", i, m.EpochID)
				}
				if i == 0 && m.FromBlock != 0 {
					t.Fatalf("handle 0 fromBlock=%d", m.FromBlock)
				}
				if i > 0 && m.FromBlock != prevTo+1 {
					t.Fatalf("non-contiguous epoch handles: %d after %d", m.FromBlock, prevTo)
				}
				if i < len(handles)-1 && m.EpochComplete {
					t.Fatalf("intermediate handle %d marked EpochComplete", i)
				}
				if i == len(handles)-1 && (!m.EpochComplete || m.ToBlock != epochBlocks-1) {
					t.Fatalf("final epoch handle meta=%+v", m)
				}
				prevTo = m.ToBlock
				h.Release()
			}

			// Query CallTraceView across chunks + active map + raw scan and verify 100% oracle parity!
			cv, rel := j.PinCallTraceView(25)
			defer rel()

			ctx := context.Background()
			for _, addr := range addrs {
				wantAll := oracle[addr]
				sort.Slice(wantAll, func(i, j int) bool { return wantAll[i].TxNum < wantAll[j].TxNum })

				for _, desc := range []bool{false, true} {
					for _, role := range []rawdb.CallTraceRole{0, rawdb.CallTraceRoleFrom, rawdb.CallTraceRoleTo, rawdb.CallTraceRoleCreate} {
						for _, sub := range [][2]uint64{{0, 25}, {3, 21}, {15, 25}, {0, 7}} {
							var want []rawdb.CallTraceHit
							for _, h := range wantAll {
								if h.BlockNum < sub[0] || h.BlockNum > sub[1] {
									continue
								}
								if role != 0 && h.Role&role == 0 {
									continue
								}
								want = append(want, h)
							}
							if desc {
								for i, k := 0, len(want)-1; i < k; i, k = i+1, k-1 {
									want[i], want[k] = want[k], want[i]
								}
							}

							var got []rawdb.CallTraceHit
							err := cv.IterateAddressCallTraces(ctx, addr, sub[0], sub[1], role, desc, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
								got = append(got, h)
								return true, nil
							})
							if err != nil {
								t.Fatalf("IterateAddressCallTraces: %v", err)
							}
							if len(got) != len(want) {
								t.Fatalf("addr=%x desc=%v role=%d range=%v: len got=%d want=%d", addr[:4], desc, role, sub, len(got), len(want))
							}
							for i := range want {
								if got[i] != want[i] {
									t.Fatalf("addr=%x desc=%v role=%d range=%v idx=%d: got=%+v want=%+v", addr[:4], desc, role, sub, i, got[i], want[i])
								}
							}
						}
					}
				}

				// Verify cursor pagination in both asc & desc!
				if len(wantAll) > 4 {
					midTx := wantAll[len(wantAll)/2].TxNum
					var gotAsc []rawdb.CallTraceHit
					_ = cv.IterateAddressCallTraces(ctx, addr, 0, 25, 0, false, midTx, true, func(h rawdb.CallTraceHit) (bool, error) {
						gotAsc = append(gotAsc, h)
						return true, nil
					})
					if len(gotAsc) != len(wantAll)-len(wantAll)/2-1 || gotAsc[0].TxNum <= midTx {
						t.Fatalf("asc cursor mismatch: midTx=%d got=%v", midTx, gotAsc)
					}

					var gotDesc []rawdb.CallTraceHit
					_ = cv.IterateAddressCallTraces(ctx, addr, 0, 25, 0, true, midTx, true, func(h rawdb.CallTraceHit) (bool, error) {
						gotDesc = append(gotDesc, h)
						return true, nil
					})
					if len(gotDesc) != len(wantAll)/2 || gotDesc[0].TxNum >= midTx {
						t.Fatalf("desc cursor mismatch: midTx=%d got=%v", midTx, gotDesc)
					}
				}
			}

			// Verify FindContractCreation
			hit, found, err := cv.FindContractCreation(ctx, addrs[2]) // blk 2 % 3 == 2 -> addr[2] created at blk 2
			if err != nil || !found || hit.BlockNum != 2 {
				t.Fatalf("FindContractCreation(addrs[2]): found=%v err=%v hit=%+v", found, err, hit)
			}
			hit0, found0, err := cv.FindContractCreation(ctx, addrs[0]) // blk 18 % 3 == 0 -> addr[0] created at blk 18
			if err != nil || !found0 || hit0.BlockNum != 18 {
				t.Fatalf("FindContractCreation(addrs[0]): found=%v err=%v hit=%+v", found0, err, hit0)
			}
		})
	}
}
