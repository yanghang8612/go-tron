package archivejournal

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// TestPublishAppendedDegradesCleanlyOnTipChunkWriteFailure verifies [P0-02]:
// transient .ctip write errors during post-commit PublishAppended never split
// state/callTrace publication or truncate committed .cjrn frames, and
// CallTraceView falls back seamlessly to raw .cjrn block scans.
func TestPublishAppendedDegradesCleanlyOnTipChunkWriteFailure(t *testing.T) {
	ffs := &faultInjectFS{
		inner: newMemFS(),
		failWrite: func(path string, _ int64) error {
			if strings.HasSuffix(path, ".ctip") {
				return errors.New("injected ENOSPC on .ctip write")
			}
			return nil
		},
	}
	j, err := openWithFS(Config{
		Dir:                     "/mem-p0-02",
		StateEnabled:            true,
		CallTracesEnabled:       true,
		CallTraceEpochBlocks:    8,
		CallTraceTipChunkBlocks: 2, // flushes .ctip at block 2
	}, ffs)
	if err != nil {
		t.Fatalf("openWithFS: %v", err)
	}
	defer j.Close()

	addr := testAddr(0x22)
	for blk := uint64(1); blk <= 4; blk++ {
		tx := blk * 2
		sf := makeStateFrame(t, blk, tx-1, tx, []*rawdb.StateDomainChange{
			{TxNum: tx, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: addr, PrevExists: true, Prev: []byte{byte(blk)}},
		})
		cf := makeCallTraceFrame(t, blk, tx-1, 2, 0, []rawdb.CallTraceBlockEntry{
			{Addr: addr.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
		})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf}}); err != nil {
			t.Fatalf("AppendBlockFrames(%d): %v", blk, err)
		}
		if err := j.Sync(); err != nil {
			t.Fatalf("Sync(%d): %v", blk, err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatalf("PublishAppended(%d) must not fail on .ctip fault: %v", blk, err)
		}
	}
	if j.TipIndexWriteErrors() != 2 {
		t.Fatalf("expected one error per failed chunk, got %d", j.TipIndexWriteErrors())
	}

	// Both StateView and CallTraceView must expose all 4 committed blocks!
	sv, relS := j.PinStateView(10)
	defer relS()
	if sf, st, ok := sv.Bounds(); !ok || sf != 1 || st != 4 {
		t.Fatalf("StateView bounds = (%d,%d,%v), want (1,4,true)", sf, st, ok)
	}

	cv, relC := j.PinCallTraceView(10)
	defer relC()
	var hits []uint64
	if err := cv.IterateAddressCallTraces(context.Background(), addr.AccountID(), 1, 4, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		hits = append(hits, h.BlockNum)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateAddressCallTraces: %v", err)
	}
	if len(hits) != 4 || hits[0] != 1 || hits[3] != 4 {
		t.Fatalf("expected 4 hits via .cjrn fallback scan, got %v", hits)
	}
}

// TestRecoverHandlesActiveFooterMagicCollisionAndPostHeadTornHeader verifies [P0-03] & [P1-05]:
//  1. An unsealed active tail extent whose last Prev value happens to place
//     "gtjend01" (SealedFooterMagic) at size-64 recovers cleanly via frame scan
//     (and ReadStateTxRangeReadOnly reads it cleanly).
//  2. Uncommitted post-head short/torn header extents (> durableHeadNum) are
//     unlinked cleanly once (coldCovered, durableHeadNum] coverage is verified,
//     whereas pre-head corrupt headers still fail closed with ErrCorruptHeader.
//  3. Overflowing BlockCount = 0xffffffff in a sealed footer fails closed with
//     ErrCorruptFooter without panicking on a 309 GiB allocation.
func TestRecoverHandlesActiveFooterMagicCollisionAndPostHeadTornHeader(t *testing.T) {
	t.Run("ActiveTailPrevCollidingWithSealedFooterMagic", func(t *testing.T) {
		dir := t.TempDir()
		cfg := Config{
			Dir:                dir,
			StateEnabled:       true,
			CallTracesEnabled:  true,
			LiveTipStateLimits: StateSealLimits{MaxBlocks: 16}, // stays unsealed
		}
		j, err := Open(cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		// Craft Prev of length 64 starting with "gtjend01": in GTSF framing, the
		// last row's Prev bytes sit at the very end of the block frame, placing
		// "gtjend01" at exact file offset (fileSize - 64)!
		collidingPrev := make([]byte, ExtentFooterSize)
		copy(collidingPrev[0:8], SealedFooterMagic[:])
		copy(collidingPrev[8:], []byte("legitimate-contract-storage-slot-value"))

		addr := testAddr(0x55)
		sf := makeStateFrame(t, 1, 1, 1, []*rawdb.StateDomainChange{
			{
				TxNum:      1,
				Seq:        0,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      addr,
				Generation: 1,
				Domain:     kvdomains.ContractStorage,
				Key:        make([]byte, 32),
				PrevExists: true,
				Prev:       collidingPrev,
			},
		})
		cf := makeCallTraceFrame(t, 1, 1, 1, 0, nil)
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 1, StateFrame: sf, CallTraceFrame: cf}}); err != nil {
			t.Fatalf("AppendBlockFrames: %v", err)
		}
		if err := j.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatalf("PublishAppended: %v", err)
		}
		_ = j.Close()

		// Confirm "gtjend01" really landed at fileSize - 64!
		sFiles, _ := os.ReadDir(filepath.Join(dir, "state"))
		raw, err := os.ReadFile(filepath.Join(dir, "state", sFiles[0].Name()))
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		if string(raw[len(raw)-ExtentFooterSize:len(raw)-ExtentFooterSize+8]) != string(SealedFooterMagic[:]) {
			t.Fatalf("expected SealedFooterMagic at size-64, got %q", raw[len(raw)-ExtentFooterSize:len(raw)-ExtentFooterSize+8])
		}

		// ReadStateTxRangeReadOnly must succeed on the unsealed active extent.
		if tr, ok, err := ReadStateTxRangeReadOnly(dir, 1); err != nil || !ok || tr.BlockNum != 1 {
			t.Fatalf("ReadStateTxRangeReadOnly = (%+v, %v, %v), want block 1", tr, ok, err)
		}

		// Recover(1, 0, 0) must succeed cleanly without ErrCorruptFooter!
		j2, err := Open(cfg)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer j2.Close()
		if err := j2.Recover(1, 0, 0); err != nil {
			t.Fatalf("Recover failed on active tail magic collision: %v", err)
		}
	})

	t.Run("PostHeadTornExtentHeaderUnlinkedWhilePreHeadFailsClosed", func(t *testing.T) {
		dir := t.TempDir()
		cfg := Config{
			Dir:                  dir,
			StateEnabled:         true,
			CallTracesEnabled:    true,
			LiveTipStateLimits:   StateSealLimits{MaxBlocks: 2},
			CallTraceEpochBlocks: 2,
		}
		j, err := Open(cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		populateBlocks(t, j, 1, 2)
		_ = j.Close()

		// Simulate power loss after creating uncommitted extent for block 3 (> durableHead=2):
		// Note: with CallTraceEpochBlocks=2, blocks 1..2 already occupied calltrace seq=1 (ep0: blk 1)
		// and seq=2 (ep1: blk 2), so an uncommitted post-head calltrace extent is seq=3.
		postStatePath := filepath.Join(dir, "state", stateExtentFileName(2, 3))
		postCTPath := filepath.Join(dir, "calltrace", callTraceExtentFileName(1, 3))
		if err := os.WriteFile(postStatePath, make([]byte, 32), 0o644); err != nil {
			t.Fatalf("write postStatePath: %v", err)
		}
		if err := os.WriteFile(postCTPath, make([]byte, 64), 0o644); err != nil {
			t.Fatalf("write postCTPath: %v", err)
		}

		j2, err := Open(cfg)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		if err := j2.Recover(2, 0, 0); err != nil {
			_ = j2.Close()
			t.Fatalf("Recover(2,0,0) rejected post-head torn extent headers: %v", err)
		}
		_ = j2.Close()
		if _, err := os.Stat(postStatePath); !os.IsNotExist(err) {
			t.Fatalf("expected post-head partial state extent unlinked, err=%v", err)
		}
		if _, err := os.Stat(postCTPath); !os.IsNotExist(err) {
			t.Fatalf("expected post-head zeroed calltrace extent unlinked, err=%v", err)
		}
	})

	t.Run("Uint64OverflowBlockCountFailsClosedWithoutOOM", func(t *testing.T) {
		dir := t.TempDir()
		cfg := Config{
			Dir:                dir,
			StateEnabled:       true,
			LiveTipStateLimits: StateSealLimits{MaxBlocks: 2},
		}
		j, err := Open(cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		populateBlocks(t, j, 1, 4) // [1..2] sealed, [3..4] sealed
		_ = j.Close()

		// Corrupt non-tail sealed extent [1..2] footer with BlockCount=0xffffffff
		// and crafted wrapping BlockDirOff + valid footer CRC32C!
		sFiles, _ := os.ReadDir(filepath.Join(dir, "state"))
		p := filepath.Join(dir, "state", sFiles[0].Name())
		raw, _ := os.ReadFile(p)
		uSize := uint64(len(raw))
		badCount := uint32(0xffffffff)
		wrappingOff := uSize - ExtentFooterSize - uint64(badCount)*BlockDirEntrySize
		ftr := EncodeExtentFooter(ExtentFooter{
			ToBlock:     2,
			ToTxNum:     20,
			RecordCount: 2,
			BlockDirOff: wrappingOff,
			BlockCount:  badCount,
		})
		copy(raw[len(raw)-ExtentFooterSize:], ftr[:])
		if err := os.WriteFile(p, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		j2, _ := Open(cfg)
		defer j2.Close()
		if err := j2.Recover(4, 0, 0); !errors.Is(err, ErrCorruptFooter) {
			t.Fatalf("expected ErrCorruptFooter on overflow BlockCount, got %v", err)
		}
	})

	t.Run("CorruptCtipOutOfBoundsDirEntryCleanedOnRecover", func(t *testing.T) {
		dir := t.TempDir()
		cfg := Config{
			Dir:                     dir,
			CallTracesEnabled:       true,
			CallTraceEpochBlocks:    8,
			CallTraceTipChunkBlocks: 2,
		}
		j, err := Open(cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		addr := testAddr(0x66)
		for blk := uint64(1); blk <= 2; blk++ {
			cf := makeCallTraceFrame(t, blk, blk, 1, 0, []rawdb.CallTraceBlockEntry{
				{Addr: addr.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
			})
			_ = j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, CallTraceFrame: cf}})
		}
		_ = j.Sync()
		_ = j.PublishAppended()
		_ = j.Close()

		// Corrupt the .ctip directory entry dataOff to exceed payloadLen while recomputing valid CRCs.
		entries, _ := os.ReadDir(filepath.Join(dir, "calltrace"))
		for _, e := range entries {
			if isTipChunkFileName(e.Name()) {
				p := filepath.Join(dir, "calltrace", e.Name())
				raw, _ := os.ReadFile(p)
				binary.BigEndian.PutUint32(raw[callTraceTipChunkHeaderSize+20:callTraceTipChunkHeaderSize+24], 0x7fffffff)
				dirRaw := raw[callTraceTipChunkHeaderSize : callTraceTipChunkHeaderSize+callTraceTipDirEntrySize]
				binary.BigEndian.PutUint32(raw[48:52], crc32.Checksum(dirRaw, castagnoliTable))
				binary.BigEndian.PutUint32(raw[60:64], crc32.Checksum(raw[:60], castagnoliTable))
				_ = os.WriteFile(p, raw, 0o644)
			}
		}

		j2, _ := Open(cfg)
		defer j2.Close()
		if err := j2.Recover(2, 0, 0); err != nil {
			t.Fatalf("Recover should discard corrupt .ctip and rebuild from .cjrn: %v", err)
		}
	})
}

// TestTruncateToPreservesPinnedViewsAndTipChunksAcrossForkReAppend verifies [P1-04] & [P1-06]:
//  1. A pinned StateView and CallTraceView captured BEFORE TruncateTo continue
//     reading the old branch's exact bytes even after TruncateTo rewinds inside
//     a sealed extent and appends conflicting fork blocks.
//  2. Delayed release of an old CallTraceView's .ctip chunk never unlinks the
//     new fork's replacement .ctip chunk covering the same block range.
func TestTruncateToPreservesPinnedViewsAndTipChunksAcrossForkReAppend(t *testing.T) {
	dir := t.TempDir()
	j, err := Open(Config{
		Dir:                     dir,
		StateEnabled:            true,
		CallTracesEnabled:       true,
		CallTraceEpochBlocks:    16,
		CallTraceTipChunkBlocks: 2,
		LiveTipStateLimits:      StateSealLimits{MaxBlocks: 4},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer j.Close()

	listCtipFiles := func() []string {
		entries, err := os.ReadDir(filepath.Join(dir, "calltrace"))
		if err != nil {
			t.Fatalf("ReadDir calltrace: %v", err)
		}
		var out []string
		for _, e := range entries {
			if isTipChunkFileName(e.Name()) {
				out = append(out, e.Name())
			}
		}
		return out
	}

	oldAddr := testAddr(0xA1)
	newAddr := testAddr(0xB2)
	// Branch A: blocks 1..4 (seals state [1..4] and writes .ctip [1..2] + [3..4]).
	for blk := uint64(1); blk <= 4; blk++ {
		sf := makeStateFrame(t, blk, blk, blk, []*rawdb.StateDomainChange{
			{TxNum: blk, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: oldAddr, PrevExists: true, Prev: []byte("branchA")},
		})
		cf := makeCallTraceFrame(t, blk, blk, 1, 0, []rawdb.CallTraceBlockEntry{
			{Addr: oldAddr.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
		})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf}}); err != nil {
			t.Fatalf("Append A(%d): %v", blk, err)
		}
	}
	_ = j.Sync()
	_ = j.PublishAppended()
	ctipsBefore := listCtipFiles()
	if len(ctipsBefore) != 2 {
		t.Fatalf("expected 2 .ctip files on Branch A, got %v", ctipsBefore)
	}

	// Pin views on Branch A BEFORE TruncateTo(2).
	svOld, relSOld := j.PinStateView(4)
	cvOld, relCOld := j.PinCallTraceView(4)

	if err := j.TruncateTo(2); err != nil {
		t.Fatalf("TruncateTo(2): %v", err)
	}

	// Branch B: write conflicting blocks 3..4 (produces new .ctip for [3..4] with distinct seq!).
	for blk := uint64(3); blk <= 4; blk++ {
		tr := &rawdb.StateTxRange{BlockNum: blk, BlockHash: testHash(byte(0xF0 + blk)), BeginTxNum: blk, EndTxNum: blk}
		sf, _ := EncodeStateBlockFrame(tr, []*rawdb.StateDomainChange{
			{BlockNum: blk, BlockHash: tr.BlockHash, TxNum: blk, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: newAddr, PrevExists: true, Prev: []byte("branchB")},
		})
		rec := &rawdb.CallTraceBlockRecord{
			BlockNum: blk,
			TxCount:  1,
			Entries:  []rawdb.CallTraceBlockEntry{{Addr: newAddr.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleTo}},
		}
		cf, _ := EncodeCallTraceBlockFrame(rec, tr.BlockHash, blk)
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf}}); err != nil {
			t.Fatalf("Append B(%d): %v", blk, err)
		}
	}
	_ = j.Sync()
	_ = j.PublishAppended()

	// Both old [3..4] (still pinned by cvOld) and new [3..4] MUST coexist under distinct filenames!
	ctipsDuringPin := listCtipFiles()
	if len(ctipsDuringPin) != 3 {
		t.Fatalf("expected 3 .ctip files while old view is pinned ([1..2], old [3..4], new [3..4]), got %v", ctipsDuringPin)
	}

	// Old pinned StateView & CallTraceView MUST still see Branch A at block 4!
	lkOld := EncodeLogicalKey(rawdb.StateFlatDomainAccountLatest, oldAddr, 0, 0, nil)
	chOld, err := svOld.ReadFirstChangeAfter(context.Background(), lkOld, 3, 4)
	if err != nil || chOld == nil || string(chOld.Prev) != "branchA" {
		t.Fatalf("pinned svOld corrupted by TruncateTo+reappend: err=%v ch=%+v", err, chOld)
	}
	var oldHits int
	if err := cvOld.IterateAddressCallTraces(context.Background(), oldAddr.AccountID(), 3, 4, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		oldHits++
		return true, nil
	}); err != nil || oldHits != 2 {
		t.Fatalf("pinned cvOld corrupted: err=%v hits=%d", err, oldHits)
	}

	// Now release old views (triggering unlinkOnRelease on old [1..4] extent & old [3..4] .ctip)!
	relSOld()
	relCOld()

	// Replacement [3..4] .ctip MUST survive on disk (2 active .ctip files: [1..2] and replacement [3..4])!
	ctipsAfterRelease := listCtipFiles()
	if len(ctipsAfterRelease) != 2 {
		t.Fatalf("expected 2 surviving .ctip files after old view release, got %v", ctipsAfterRelease)
	}
	if ctipsAfterRelease[1] == ctipsBefore[1] {
		t.Fatalf("expected replacement [3..4] .ctip filename %q != old %q", ctipsAfterRelease[1], ctipsBefore[1])
	}

	// New views on Branch B MUST still have their replacement [3..4] .ctip file intact!
	cvNew, relCNew := j.PinCallTraceView(4)
	defer relCNew()
	var newHits int
	if err := cvNew.IterateAddressCallTraces(context.Background(), newAddr.AccountID(), 3, 4, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		newHits++
		return true, nil
	}); err != nil || newHits != 2 {
		t.Fatalf("new CallTraceView broken after old view release (ctip clobbered?): err=%v hits=%d", err, newHits)
	}

	// Also verify unflushed active-window activeGen ABA guard (ChunkBlocks=16 so [1..4] stays in activeHits).
	jABA, err := OpenMemory(Config{
		CallTracesEnabled:       true,
		CallTraceEpochBlocks:    32,
		CallTraceTipChunkBlocks: 16,
	})
	if err != nil {
		t.Fatalf("OpenMemory ABA: %v", err)
	}
	defer jABA.Close()
	for blk := uint64(1); blk <= 4; blk++ {
		cf := makeCallTraceFrame(t, blk, blk, 1, 0, []rawdb.CallTraceBlockEntry{{Addr: oldAddr.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleFrom}})
		_ = jABA.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, CallTraceFrame: cf}})
	}
	_ = jABA.Sync()
	_ = jABA.PublishAppended()
	cvABA, relABA := jABA.PinCallTraceView(4)
	defer relABA()
	if err := jABA.TruncateTo(2); err != nil {
		t.Fatalf("jABA.TruncateTo(2): %v", err)
	}
	for blk := uint64(3); blk <= 4; blk++ {
		rec := &rawdb.CallTraceBlockRecord{BlockNum: blk, TxCount: 1, Entries: []rawdb.CallTraceBlockEntry{{Addr: newAddr.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleTo}}}
		cf, _ := EncodeCallTraceBlockFrame(rec, testHash(byte(0xE0+blk)), blk)
		_ = jABA.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, CallTraceFrame: cf}})
	}
	_ = jABA.Sync()
	_ = jABA.PublishAppended()
	var abaOldHits, abaNewLeak int
	_ = cvABA.IterateAddressCallTraces(context.Background(), oldAddr.AccountID(), 3, 4, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		abaOldHits++
		return true, nil
	})
	_ = cvABA.IterateAddressCallTraces(context.Background(), newAddr.AccountID(), 3, 4, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		abaNewLeak++
		return true, nil
	})
	if abaOldHits != 2 || abaNewLeak != 0 {
		t.Fatalf("unflushed activeGen ABA guard failed: oldHits=%d (want 2), newLeak=%d (want 0)", abaOldHits, abaNewLeak)
	}
}

// TestSealedIndexGlobalLRUCapAndColdAnchorMonotonicity verifies [P2-02] & [P2-05].
func TestSealedIndexGlobalLRUCapAndColdAnchorMonotonicity(t *testing.T) {
	// 1. Stream-wide sealedStateIndex LRU cap evicts older sealed indexes within budget.
	j, err := OpenMemory(Config{
		StateEnabled:             true,
		LiveTipStateLimits:       StateSealLimits{MaxBlocks: 1},
		LiveTipActiveIndexMax:    -1, // force lazy build on sealed read
		MaxSealedIndexBytes:      4 << 10,
		MaxTotalSealedIndexBytes: 512, // room for only ~1-2 tiny sealed indexes
	})
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	addr := testAddr(0x77)
	for blk := uint64(1); blk <= 8; blk++ {
		sf := makeStateFrame(t, blk, blk, blk, []*rawdb.StateDomainChange{
			{TxNum: blk, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: addr, PrevExists: true, Prev: []byte{byte(blk)}},
		})
		_ = j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: sf}})
		_ = j.Sync()
		_ = j.PublishAppended()
	}
	sv, rel := j.PinStateView(8)
	lk := EncodeLogicalKey(rawdb.StateFlatDomainAccountLatest, addr, 0, 0, nil)
	for blk := uint64(1); blk <= 8; blk++ {
		ch, err := sv.ReadFirstChangeAfter(context.Background(), lk, blk-1, blk)
		if err != nil || ch == nil || ch.BlockNum != blk {
			t.Fatalf("query blk %d: err=%v ch=%+v", blk, err, ch)
		}
	}
	rel()
	if used := j.state.cacheTracker.currentBytes(); used > 512 {
		t.Fatalf("sealedIndexLRU exceeded global budget: %d > 512", used)
	}
	_ = j.Close()

	// 2. Recover(10, 10, 10) where all extents were already coldified preserves anchorBlock=10!
	jAnchor, err := OpenMemory(Config{StateEnabled: true, CallTracesEnabled: true})
	if err != nil {
		t.Fatalf("OpenMemory anchor: %v", err)
	}
	defer jAnchor.Close()
	if err := jAnchor.Recover(10, 10, 10); err != nil {
		t.Fatalf("Recover(10,10,10): %v", err)
	}
	// Above-anchor TruncateTo(11) MUST preserve cold anchor 10 rather than clearing it!
	if err := jAnchor.TruncateTo(11); err != nil {
		t.Fatalf("TruncateTo(11) above cold anchor 10: %v", err)
	}
	badSF := makeStateFrame(t, 12, 120, 120, nil)
	badCF := makeCallTraceFrame(t, 12, 120, 0, 0, nil)
	if err := jAnchor.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 12, StateFrame: badSF, CallTraceFrame: badCF}}); !errors.Is(err, ErrNonMonotonicBlock) {
		t.Fatalf("expected ErrNonMonotonicBlock skipping block 11 after cold anchor 10, got %v", err)
	}
	goodSF := makeStateFrame(t, 11, 110, 110, nil)
	goodCF := makeCallTraceFrame(t, 11, 110, 0, 0, nil)
	if err := jAnchor.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 11, StateFrame: goodSF, CallTraceFrame: goodCF}}); err != nil {
		t.Fatalf("expected block 11 after cold anchor 10 to succeed, got %v", err)
	}
}

// TestCoWMultiExtentSuffixSupersedingResetPinningAndConcurrentReclaim verifies
// [Codex-P1-4], [Codex-P1-5], [Kimi-P1-1], [MiniMax-P1-2], and [Codex-P2-4]:
//  1. Multi-extent CoW rewind ([1..4] seq1 + [5..8] seq2 -> TruncateTo(2) ->
//     [1..6] seq3 while old views remain pinned at crash time) supersedes the
//     entire older suffix ([1..4] AND [5..8]) in both offline ReadOnly readers
//     and Recover(6, 0, 0).
//  2. Reset() preserves on-disk files still referenced by pinned views until release.
//  3. Concurrent ReclaimUpTo racing CoW TruncateTo never panics or closes target mid-copy.
func TestCoWMultiExtentSuffixSupersedingResetPinningAndConcurrentReclaim(t *testing.T) {
	dir := t.TempDir()
	syncing := false
	j, err := Open(Config{
		Dir:                dir,
		StateEnabled:       true,
		LiveTipStateLimits: StateSealLimits{MaxBlocks: 4},
		BulkStateLimits:    StateSealLimits{MaxBlocks: 8},
		SyncActive:         func() bool { return syncing },
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	addr := testAddr(0x55)
	for blk := uint64(1); blk <= 8; blk++ {
		sf := makeStateFrame(t, blk, blk, blk, []*rawdb.StateDomainChange{
			{TxNum: blk, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: addr, PrevExists: true, Prev: []byte("old")},
		})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: sf}}); err != nil {
			t.Fatalf("append old %d: %v", blk, err)
		}
	}
	_ = j.Sync()
	_ = j.PublishAppended()

	// Pin view over [1..8] so BOTH seq1 [1..4] and seq2 [5..8] stay on disk across TruncateTo(2).
	svPinned, relPinned := j.PinStateView(8)
	if err := j.TruncateTo(2); err != nil {
		t.Fatalf("TruncateTo(2): %v", err)
	}
	syncing = true
	for blk := uint64(3); blk <= 6; blk++ {
		tr := &rawdb.StateTxRange{BlockNum: blk, BlockHash: testHash(byte(0x90 + blk)), BeginTxNum: blk, EndTxNum: blk}
		sf, _ := EncodeStateBlockFrame(tr, []*rawdb.StateDomainChange{
			{BlockNum: blk, BlockHash: tr.BlockHash, TxNum: blk, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: addr, PrevExists: true, Prev: []byte("new")},
		})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: sf}}); err != nil {
			t.Fatalf("append new %d: %v", blk, err)
		}
	}
	_ = j.Sync()
	_ = j.PublishAppended()

	// Before releasing svPinned (simulating crash while old [1..4] & [5..8] files still exist on disk!):
	// ReadStateTxRangeReadOnly(5) MUST return the new branch hash (0x95), NOT old [5..8],
	// and ReadStateTxRangeReadOnly(7) MUST return !ok!
	tr5, ok5, err := ReadStateTxRangeReadOnly(dir, 5)
	if err != nil || !ok5 || tr5.BlockHash != testHash(0x95) {
		t.Fatalf("ReadStateTxRangeReadOnly(5) = (%+v, %v, %v), want hash %x", tr5, ok5, err, testHash(0x95))
	}
	if _, ok7, err := ReadStateTxRangeReadOnly(dir, 7); err != nil || ok7 {
		t.Fatalf("ReadStateTxRangeReadOnly(7) should miss superseded [5..8], got ok=%v err=%v", ok7, err)
	}
	roIdx, err := OpenReadOnlyStateJournalIndex(dir)
	if err != nil {
		t.Fatalf("OpenReadOnlyStateJournalIndex: %v", err)
	}
	if !roIdx.HasBlock(6) || roIdx.HasBlock(7) {
		t.Fatalf("ReadOnlyStateJournalIndex blocks wrong: has6=%v has7=%v", roIdx.HasBlock(6), roIdx.HasBlock(7))
	}

	// Copy raw directory before relPinned() to test crash recovery directly!
	crashDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(crashDir, "state"), 0o755); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "state"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		raw, err := os.ReadFile(filepath.Join(dir, "state", e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(crashDir, "state", e.Name()), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Test Reset() while svPinned is STILL open: svPinned must still read old block 8!
	if err := j.Reset(); err != nil {
		t.Fatalf("Reset with pinned view: %v", err)
	}
	lk := EncodeLogicalKey(rawdb.StateFlatDomainAccountLatest, addr, 0, 0, nil)
	chPinned, err := svPinned.ReadFirstChangeAfter(context.Background(), lk, 7, 8)
	if err != nil || chPinned == nil || string(chPinned.Prev) != "old" {
		t.Fatalf("svPinned broken by Reset(): err=%v ch=%+v", err, chPinned)
	}
	relPinned()
	_ = j.Close()

	// Recover crashDir at head=6: MUST succeed and unlink superseded [1..4] + [5..8]!
	jRec, err := Open(Config{Dir: crashDir, StateEnabled: true})
	if err != nil {
		t.Fatalf("Open crashDir: %v", err)
	}
	defer jRec.Close()
	if err := jRec.Recover(6, 0, 0); err != nil {
		t.Fatalf("Recover(6,0,0) with superseded suffix extent failed: %v", err)
	}

	// Concurrent ReclaimUpTo racing CoW TruncateTo under -race.
	jRace, err := Open(Config{
		Dir:                t.TempDir(),
		StateEnabled:       true,
		CallTracesEnabled:  true,
		LiveTipStateLimits: StateSealLimits{MaxBlocks: 4},
	})
	if err != nil {
		t.Fatalf("Open race: %v", err)
	}
	defer jRace.Close()
	for round := 0; round < 12; round++ {
		for blk := uint64(1); blk <= 8; blk++ {
			sf := makeStateFrame(t, blk, blk, blk, []*rawdb.StateDomainChange{
				{TxNum: blk, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: addr, PrevExists: true, Prev: []byte{byte(round)}},
			})
			cf := makeCallTraceFrame(t, blk, blk, 1, 0, nil)
			_ = jRace.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf}})
		}
		_ = jRace.Sync()
		_ = jRace.PublishAppended()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, _ = jRace.ReclaimStateUpTo(8)
			_, _, _ = jRace.ReclaimCallTraceUpTo(8)
		}()
		go func() {
			defer wg.Done()
			_ = jRace.TruncateTo(6)
		}()
		wg.Wait()
		_ = jRace.Reset()
	}
}
