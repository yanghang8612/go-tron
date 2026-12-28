package archivejournal

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func populateBlocks(t *testing.T, j *Journal, fromBlock, toBlock uint64) {
	t.Helper()
	a1 := testAddr(0x41)
	for blk := fromBlock; blk <= toBlock; blk++ {
		beginTx := blk*10 + 1
		endTx := blk*10 + 2
		sf := makeStateFrame(t, blk, beginTx, endTx, []*rawdb.StateDomainChange{
			{
				TxNum:      beginTx,
				Seq:        0,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      a1,
				PrevExists: true,
				Prev:       []byte{byte(blk), byte(blk >> 8), 0xaa, 0xbb},
			},
		})
		cf := makeCallTraceFrame(t, blk, beginTx, 2, blk, []rawdb.CallTraceBlockEntry{
			{Addr: a1.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
		})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{
			{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf},
		}); err != nil {
			t.Fatalf("Append blk %d: %v", blk, err)
		}
		if err := j.Sync(); err != nil {
			t.Fatalf("Sync blk %d: %v", blk, err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatalf("Publish blk %d: %v", blk, err)
		}
	}
}

func TestRecoverCrashTornWritesAndOverHeadTruncation(t *testing.T) {
	cfgFor := func(dir string) Config {
		return Config{
			Dir:                     dir,
			StateEnabled:            true,
			CallTracesEnabled:       true,
			LiveTipStateLimits:      StateSealLimits{MaxBlocks: 4},
			CallTraceEpochBlocks:    4,
			CallTraceTipChunkBlocks: 2,
		}
	}

	// Case 1: Crash after Sync before chaindata commit — active extent + straddling sealed extent + orphan sealed extent.
	t.Run("OverHeadTruncationAndOrphanUnlink", func(t *testing.T) {
		dir := t.TempDir()
		j, err := Open(cfgFor(dir))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		// Write blocks 1..10:
		// State extents: [1..4] sealed, [5..8] sealed, [9..10] active.
		// CallTrace epochs (epochBlocks=4): [1..3] sealed(ep0), [4..7] sealed(ep1), [8..10] active(ep2).
		populateBlocks(t, j, 1, 10)
		if err := j.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Simulate chaindata durableHead = 6, coldStateCovered = 4, coldCallTraceCovered = 3:
		// - State [1..4] <= coldCovered(4) -> unlinked!
		// - State [5..8] straddles durableHead(6) -> ftruncated to 6 and reopened writable!
		// - State [9..10] > durableHead(6) -> unlinked!
		// - CallTrace [1..3] <= coldCovered(3) -> unlinked!
		// - CallTrace [4..7] straddles durableHead(6) -> ftruncated to 6 and reopened writable!
		// - CallTrace [8..10] > durableHead(6) -> unlinked!
		j2, err := Open(cfgFor(dir))
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer j2.Close()
		if err := j2.Recover(6, 4, 3); err != nil {
			t.Fatalf("Recover(6,4,3): %v", err)
		}

		sv, relS := j2.PinStateView(100)
		sf, st, sok := sv.Bounds()
		relS()
		if !sok || sf != 5 || st != 6 {
			t.Fatalf("recovered StateView bounds = (%d,%d,%v), want (5,6,true)", sf, st, sok)
		}
		cv, relC := j2.PinCallTraceView(100)
		cf, ct, cok := cv.Bounds()
		relC()
		if !cok || cf != 4 || ct != 6 {
			t.Fatalf("recovered CallTraceView bounds = (%d,%d,%v), want (4,6,true)", cf, ct, cok)
		}
		// Verify orphan & coldified files are gone from disk!
		stateFiles, _ := os.ReadDir(filepath.Join(dir, "state"))
		if len(stateFiles) != 1 {
			t.Fatalf("expected 1 surviving state extent file, got %d", len(stateFiles))
		}

		// Resume appending from block 7 -> must work seamlessly on reopened writable extent!
		populateBlocks(t, j2, 7, 10)
		sv, relS = j2.PinStateView(100)
		sf, st, sok = sv.Bounds()
		relS()
		if !sok || sf != 5 || st != 10 {
			t.Fatalf("post-recovery append StateView bounds = (%d,%d,%v), want (5,10,true)", sf, st, sok)
		}
		// Verify live-tip index rebuilt and answers queries for both recovered blk 5 and new blk 9!
		sv, relS = j2.PinStateView(10)
		lk := EncodeLogicalKey(rawdb.StateFlatDomainAccountLatest, testAddr(0x41), 0, 0, nil)
		ch5, err := sv.ReadFirstChangeAfter(context.Background(), lk, 0, 1000)
		if err != nil || ch5 == nil || ch5.BlockNum != 5 {
			t.Fatalf("post-recovery query blk 5 failed: err=%v ch=%+v", err, ch5)
		}
		ch9, err := sv.ReadFirstChangeAfter(context.Background(), lk, 82, 1000)
		if err != nil || ch9 == nil || ch9.BlockNum != 9 {
			t.Fatalf("post-recovery query blk 9 failed: err=%v ch=%+v", err, ch9)
		}
		relS()
	})

	// Case 2: Torn write mid-frame header and mid-frame payload after durableHead -> O(1) ftruncate!
	t.Run("TornWriteMidHeaderAndMidPayload", func(t *testing.T) {
		for _, tearBytes := range []int{25, StateFrameHeaderSize + 5} {
			dir := t.TempDir()
			j, err := Open(cfgFor(dir))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			populateBlocks(t, j, 1, 3)
			if err := j.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Append torn bytes of block 4 to both state and calltrace active files.
			sFiles, _ := os.ReadDir(filepath.Join(dir, "state"))
			sPath := filepath.Join(dir, "state", sFiles[0].Name())
			origSInfo, _ := os.Stat(sPath)
			f4 := makeStateFrame(t, 4, 41, 42, []*rawdb.StateDomainChange{
				{TxNum: 41, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: testAddr(0x41), PrevExists: true, Prev: []byte("torn-payload-data")},
			})
			sf, _ := os.OpenFile(sPath, os.O_WRONLY|os.O_APPEND, 0o644)
			_, _ = sf.Write(f4[:tearBytes])
			_ = sf.Close()

			// Also drop a 0-byte orphan stub file simulating power loss immediately after O_CREATE.
			stubPath := filepath.Join(dir, "state", stateExtentFileName(99, 999))
			_ = os.WriteFile(stubPath, nil, 0o644)

			j2, err := Open(cfgFor(dir))
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			if err := j2.Recover(3, 0, 0); err != nil {
				j2.Close()
				t.Fatalf("Recover torn(%d): %v", tearBytes, err)
			}
			newSInfo, _ := os.Stat(sPath)
			if newSInfo.Size() != origSInfo.Size() {
				j2.Close()
				t.Fatalf("expected ftruncate back to %d, got %d", origSInfo.Size(), newSInfo.Size())
			}
			if _, err := os.Stat(stubPath); !os.IsNotExist(err) {
				j2.Close()
				t.Fatalf("expected 0-byte stub to be unlinked, stat err=%v", err)
			}
			populateBlocks(t, j2, 4, 4)
			_ = j2.Close()
		}
	})
}

func TestRecoverFailClosedOnCorruptionAndGaps(t *testing.T) {
	cfgFor := func(dir string) Config {
		return Config{
			Dir:                  dir,
			StateEnabled:         true,
			CallTracesEnabled:    true,
			LiveTipStateLimits:   StateSealLimits{MaxBlocks: 3},
			CallTraceEpochBlocks: 4,
		}
	}

	// Helper to create blocks 1..5 on disk and close cleanly.
	setup := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		j, err := Open(cfgFor(dir))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		populateBlocks(t, j, 1, 5)
		if err := j.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return dir
	}

	flipByte := func(t *testing.T, path string, off int64) int64 {
		t.Helper()
		f, err := os.OpenFile(path, os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("open %s: %v", path, err)
		}
		defer f.Close()
		info, _ := f.Stat()
		if off < 0 {
			off = info.Size() + off
		}
		var b [1]byte
		if _, err := f.ReadAt(b[:], off); err != nil {
			t.Fatalf("readAt %d: %v", off, err)
		}
		b[0] ^= 0x01
		if _, err := f.WriteAt(b[:], off); err != nil {
			t.Fatalf("writeAt %d: %v", off, err)
		}
		return info.Size()
	}

	t.Run("CorruptStateExtentHeader", func(t *testing.T) {
		dir := setup(t)
		files, _ := os.ReadDir(filepath.Join(dir, "state"))
		flipByte(t, filepath.Join(dir, "state", files[0].Name()), 12)
		j, _ := Open(cfgFor(dir))
		defer j.Close()
		if err := j.Recover(5, 0, 0); !errors.Is(err, ErrCorruptHeader) {
			t.Fatalf("expected ErrCorruptHeader, got %v", err)
		}
	})

	t.Run("CorruptStateSealedFooter", func(t *testing.T) {
		dir := setup(t)
		files, _ := os.ReadDir(filepath.Join(dir, "state"))
		// files[0] is sealed [1..3]; flip a byte inside footer CRC (last 4 bytes, preserving magic).
		flipByte(t, filepath.Join(dir, "state", files[0].Name()), -2)
		j, _ := Open(cfgFor(dir))
		defer j.Close()
		if err := j.Recover(5, 0, 0); !errors.Is(err, ErrCorruptFooter) {
			t.Fatalf("expected ErrCorruptFooter, got %v", err)
		}
	})

	t.Run("CorruptStateSealedBlockDir", func(t *testing.T) {
		dir := setup(t)
		files, _ := os.ReadDir(filepath.Join(dir, "state"))
		// Flip byte inside BlockDir (just before 64B footer).
		flipByte(t, filepath.Join(dir, "state", files[0].Name()), -ExtentFooterSize-10)
		j, _ := Open(cfgFor(dir))
		defer j.Close()
		if err := j.Recover(5, 0, 0); !errors.Is(err, ErrCorruptBlockDir) {
			t.Fatalf("expected ErrCorruptBlockDir, got %v", err)
		}
	})

	t.Run("CorruptCommittedStateFramePayloadDoesNotTruncate", func(t *testing.T) {
		dir := setup(t)
		files, _ := os.ReadDir(filepath.Join(dir, "state"))
		// files[1] is active [4..5]; flip byte in block 4 payload (offset 64+80+10).
		p := filepath.Join(dir, "state", files[1].Name())
		origSize := flipByte(t, p, ExtentHeaderSize+StateFrameHeaderSize+10)
		j, _ := Open(cfgFor(dir))
		defer j.Close()
		if err := j.Recover(5, 0, 0); !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame, got %v", err)
		}
		info, _ := os.Stat(p)
		if info.Size() != origSize {
			t.Fatalf("fail-closed violation: corrupted committed extent was truncated from %d to %d!", origSize, info.Size())
		}
	})

	t.Run("CorruptCommittedStateFrameHeaderDoesNotTruncate", func(t *testing.T) {
		dir := setup(t)
		files, _ := os.ReadDir(filepath.Join(dir, "state"))
		p := filepath.Join(dir, "state", files[1].Name())
		origSize := flipByte(t, p, ExtentHeaderSize+12)
		j, _ := Open(cfgFor(dir))
		defer j.Close()
		if err := j.Recover(5, 0, 0); !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame, got %v", err)
		}
		info, _ := os.Stat(p)
		if info.Size() != origSize {
			t.Fatalf("fail-closed violation: extent truncated from %d to %d", origSize, info.Size())
		}
	})

	t.Run("CorruptCommittedCallTracePayloadDoesNotTruncate", func(t *testing.T) {
		dir := setup(t)
		var activeCT string
		entries, _ := os.ReadDir(filepath.Join(dir, "calltrace"))
		for _, e := range entries {
			if isCallTraceExtentFileName(e.Name()) {
				activeCT = filepath.Join(dir, "calltrace", e.Name())
			}
		}
		origSize := flipByte(t, activeCT, ExtentHeaderSize+CallTraceFrameHeaderSize+5)
		j, _ := Open(cfgFor(dir))
		defer j.Close()
		if err := j.Recover(5, 0, 0); !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame on calltrace, got %v", err)
		}
		info, _ := os.Stat(activeCT)
		if info.Size() != origSize {
			t.Fatalf("calltrace fail-closed violation: truncated from %d to %d", origSize, info.Size())
		}
	})

	t.Run("MissingStateGapFailsClosed", func(t *testing.T) {
		dir := setup(t)
		files, _ := os.ReadDir(filepath.Join(dir, "state"))
		// Delete first extent [1..3] while coldCovered = 0 -> gap!
		_ = os.Remove(filepath.Join(dir, "state", files[0].Name()))
		j, _ := Open(cfgFor(dir))
		defer j.Close()
		if err := j.Recover(5, 0, 0); !errors.Is(err, ErrCoverageGap) {
			t.Fatalf("expected ErrCoverageGap, got %v", err)
		}
	})

	t.Run("MissingCallTraceGapFailsClosed", func(t *testing.T) {
		dir := setup(t)
		entries, _ := os.ReadDir(filepath.Join(dir, "calltrace"))
		for _, e := range entries {
			if isCallTraceExtentFileName(e.Name()) {
				_ = os.Remove(filepath.Join(dir, "calltrace", e.Name()))
				break
			}
		}
		j, _ := Open(cfgFor(dir))
		defer j.Close()
		if err := j.Recover(5, 0, 0); !errors.Is(err, ErrCoverageGap) {
			t.Fatalf("expected ErrCoverageGap for missing calltrace extent, got %v", err)
		}
	})
}

func TestTruncateToRewindAndReset(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		Dir:                     dir,
		StateEnabled:            true,
		CallTracesEnabled:       true,
		LiveTipStateLimits:      StateSealLimits{MaxBlocks: 3},
		CallTraceEpochBlocks:    4,
		CallTraceTipChunkBlocks: 2,
	}
	j, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer j.Close()

	// Write blocks 1..8:
	// State extents: [1..3] sealed, [4..6] sealed, [7..8] active.
	populateBlocks(t, j, 1, 8)
	if _, steps := j.StateJournalBacklog(); steps != 2 {
		t.Fatalf("expected 2 sealed extents before rewind, got %d", steps)
	}

	// 1. TruncateTo(7): inside active extent [7..8]
	if err := j.TruncateTo(7); err != nil {
		t.Fatalf("TruncateTo(7): %v", err)
	}
	sv, rel := j.PinStateView(100)
	f, to, ok := sv.Bounds()
	rel()
	if !ok || f != 1 || to != 7 {
		t.Fatalf("after TruncateTo(7) bounds=(%d,%d,%v)", f, to, ok)
	}

	// 2. TruncateTo(5): inside SEALED extent [4..6]! Must unlink [7..8], unseal [4..6], reopen writable!
	if err := j.TruncateTo(5); err != nil {
		t.Fatalf("TruncateTo(5): %v", err)
	}
	if _, steps := j.StateJournalBacklog(); steps != 1 {
		t.Fatalf("expected 1 sealed extent after TruncateTo(5), got %d", steps)
	}
	sv, rel = j.PinStateView(100)
	f, to, ok = sv.Bounds()
	rel()
	if !ok || f != 1 || to != 5 {
		t.Fatalf("after TruncateTo(5) bounds=(%d,%d,%v)", f, to, ok)
	}

	// Resume appending blocks 6..9 on reopened writable extent -> must seal [4..6] and [7..9]!
	populateBlocks(t, j, 6, 9)
	if _, steps := j.StateJournalBacklog(); steps != 3 {
		t.Fatalf("expected 3 sealed extents after re-append to 9, got %d", steps)
	}

	// Verify CallTraceView after TruncateTo + re-append returns exact hits 1..9!
	cv, relC := j.PinCallTraceView(100)
	var ctHits []rawdb.CallTraceHit
	if err := cv.IterateAddressCallTraces(context.Background(), testAddr(0x41).AccountID(), 1, 9, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		ctHits = append(ctHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("CallTraceView after rewind: %v", err)
	}
	relC()
	if len(ctHits) != 9 || ctHits[0].BlockNum != 1 || ctHits[8].BlockNum != 9 {
		t.Fatalf("calltrace hits after rewind unexpected: len=%d", len(ctHits))
	}

	// 3. TruncateTo(0): below oldest extent -> empties cleanly!
	if err := j.TruncateTo(0); err != nil {
		t.Fatalf("TruncateTo(0): %v", err)
	}
	if b, s := j.StateJournalBacklog(); b != 0 || s != 0 {
		t.Fatalf("expected empty backlog after TruncateTo(0), got (%d,%d)", b, s)
	}
	sv, rel = j.PinStateView(100)
	_, _, ok = sv.Bounds()
	rel()
	if ok {
		t.Fatal("expected empty StateView after TruncateTo(0)")
	}

	// 4. Re-populate and Reset() -> disk directories must have zero extent/tip files!
	populateBlocks(t, j, 1, 5)
	if err := j.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	sDir, _ := os.ReadDir(filepath.Join(dir, "state"))
	cDir, _ := os.ReadDir(filepath.Join(dir, "calltrace"))
	if len(sDir) != 0 || len(cDir) != 0 {
		t.Fatalf("Reset left files on disk: state=%d calltrace=%d", len(sDir), len(cDir))
	}
}

func TestRefcountDeferredUnlinkStateAndCallTrace(t *testing.T) {
	dir := t.TempDir()
	j, err := Open(Config{
		Dir:                     dir,
		StateEnabled:            true,
		CallTracesEnabled:       true,
		LiveTipStateLimits:      StateSealLimits{MaxBlocks: 4},
		CallTraceEpochBlocks:    4,
		CallTraceTipChunkBlocks: 2,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer j.Close()

	// Write blocks 0..4:
	// - State [0..3] sealed, [4] active
	// - CallTrace epoch 0 [0..3] sealed + 2 .ctip chunks ([0..1], [2..3]), [4] active
	populateBlocks(t, j, 0, 4)

	// Pin both ExtentHandle and StateView BEFORE reclaiming state [0..3].
	sh, ok := j.NextSealedStateExtent()
	if !ok {
		t.Fatal("expected sealed state extent")
	}
	statePath := sh.Meta().Path
	sv, relS := j.PinStateView(4)

	removed, freed, err := j.ReclaimStateUpTo(3)
	if err != nil || removed != 1 || freed == 0 {
		t.Fatalf("ReclaimStateUpTo(3) = (%d,%d,%v)", removed, freed, err)
	}
	// Backlog drops to 0 immediately, yet file MUST still exist on disk while pinned!
	if b, steps := j.StateJournalBacklog(); b != 0 || steps != 0 {
		t.Fatalf("expected 0 backlog after detach, got (%d,%d)", b, steps)
	}
	if _, err := os.Stat(statePath); err != nil {
		t.Fatalf("extent unlinked prematurely while ExtentHandle+StateView pinned: %v", err)
	}

	// Release handle -> StateView STILL holds a ref, so file MUST still exist and be readable!
	sh.Release()
	if _, err := os.Stat(statePath); err != nil {
		t.Fatalf("extent unlinked prematurely while StateView still pinned: %v", err)
	}
	lk := EncodeLogicalKey(rawdb.StateFlatDomainAccountLatest, testAddr(0x41), 0, 0, nil)
	if ch, err := sv.ReadFirstChangeAfter(context.Background(), lk, 0, 100); err != nil || ch == nil || ch.BlockNum != 0 {
		t.Fatalf("StateView read failed on detached-but-pinned extent: err=%v ch=%+v", err, ch)
	}
	// Release StateView -> refcount hits 0 -> file MUST now be unlinked!
	relS()
	if _, err := os.Stat(statePath); !os.IsNotExist(err) {
		t.Fatalf("expected unlinked state extent after last ref released, stat err=%v", err)
	}

	// Same refcount-deferred unlink test for CallTraces (.cjrn + .ctip chunks)!
	ep, cHandles, ok := j.NextSealedCallTraceEpoch()
	if !ok || ep != 0 || len(cHandles) != 1 {
		t.Fatalf("NextSealedCallTraceEpoch = (%d, %d, %v)", ep, len(cHandles), ok)
	}
	ctPath := cHandles[0].Meta().Path
	cv, relC := j.PinCallTraceView(4)

	// Record existing .ctip chunk paths <= 3.
	var tipPaths []string
	ctEntries, _ := os.ReadDir(filepath.Join(dir, "calltrace"))
	for _, e := range ctEntries {
		if isTipChunkFileName(e.Name()) {
			tipPaths = append(tipPaths, filepath.Join(dir, "calltrace", e.Name()))
		}
	}
	if len(tipPaths) == 0 {
		t.Fatal("expected at least one .ctip chunk file for epoch 0")
	}

	cRemoved, cFreed, err := j.ReclaimCallTraceUpTo(3)
	if err != nil || cRemoved != 1 || cFreed == 0 {
		t.Fatalf("ReclaimCallTraceUpTo(3) = (%d,%d,%v)", cRemoved, cFreed, err)
	}
	// Both .cjrn and .ctip files must still exist while pinned by cHandles + cv!
	if _, err := os.Stat(ctPath); err != nil {
		t.Fatalf(".cjrn unlinked prematurely: %v", err)
	}
	for _, tp := range tipPaths {
		if _, err := os.Stat(tp); err != nil {
			t.Fatalf(".ctip %s unlinked prematurely while CallTraceView pinned: %v", tp, err)
		}
	}
	cHandles[0].Release()
	// CallTraceView still reads blocks 0..3 cleanly!
	var hits int
	if err := cv.IterateAddressCallTraces(context.Background(), testAddr(0x41).AccountID(), 0, 3, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
		hits++
		return true, nil
	}); err != nil || hits != 4 {
		t.Fatalf("CallTraceView read on detached-but-pinned epoch failed: err=%v hits=%d", err, hits)
	}
	relC()
	// Now both .cjrn and .ctip files MUST be unlinked!
	if _, err := os.Stat(ctPath); !os.IsNotExist(err) {
		t.Fatalf("expected .cjrn unlinked after release, stat err=%v", err)
	}
	for _, tp := range tipPaths {
		if _, err := os.Stat(tp); !os.IsNotExist(err) {
			t.Fatalf("expected .ctip %s unlinked after release, stat err=%v", tp, err)
		}
	}
}

func TestRecoverGenesisBlockZeroAndColdCoveredZero(t *testing.T) {
	cfgFor := func(dir string, stateMaxBlocks uint64) Config {
		return Config{
			Dir:                     dir,
			StateEnabled:            true,
			CallTracesEnabled:       true,
			LiveTipStateLimits:      StateSealLimits{MaxBlocks: stateMaxBlocks},
			CallTraceEpochBlocks:    4,
			CallTraceTipChunkBlocks: 1, // flush a .ctip chunk right on block #0!
		}
	}

	// Subtest 1: Recover(0, 0, 0) preserves BOTH sealed and active block #0 (plus .ctip chunk) and truncates uncommitted block #1.
	for _, sealBlockZero := range []bool{false, true} {
		name := "ActiveBlockZero"
		maxBlk := uint64(4)
		if sealBlockZero {
			name = "SealedBlockZero"
			maxBlk = 1
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			j, err := Open(cfgFor(dir, maxBlk))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			// Write block #0 and uncommitted block #1.
			populateBlocks(t, j, 0, 1)
			if err := j.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			j2, err := Open(cfgFor(dir, maxBlk))
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			defer j2.Close()
			if err := j2.Recover(0, 0, 0); err != nil {
				t.Fatalf("Recover(0,0,0): %v", err)
			}

			sv, relS := j2.PinStateView(10)
			sf, st, sok := sv.Bounds()
			relS()
			if !sok || sf != 0 || st != 0 {
				t.Fatalf("StateView bounds after Recover(0,0,0) = (%d,%d,%v), want (0,0,true)", sf, st, sok)
			}
			cv, relC := j2.PinCallTraceView(10)
			cf, ct, cok := cv.Bounds()
			var ctHits int
			_ = cv.IterateAddressCallTraces(context.Background(), testAddr(0x41).AccountID(), 0, 0, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
				ctHits++
				return true, nil
			})
			relC()
			if !cok || cf != 0 || ct != 0 || ctHits != 1 {
				t.Fatalf("CallTraceView after Recover(0,0,0) = (%d,%d,%v,hits=%d), want (0,0,true,1)", cf, ct, cok, ctHits)
			}
			// Verify block #0 .ctip chunk was NOT unlinked!
			ctFiles, _ := os.ReadDir(filepath.Join(dir, "calltrace"))
			foundTip := false
			for _, e := range ctFiles {
				if isTipChunkFileName(e.Name()) {
					foundTip = true
				}
			}
			if !foundTip {
				t.Fatal("block #0 .ctip chunk was erroneously unlinked when coldCovered==0")
			}
		})
	}

	// Subtest 2: Recover(5, 0, 0) starting from genesis block #0.
	t.Run("RangeFromBlockZero", func(t *testing.T) {
		dir := t.TempDir()
		j, err := Open(cfgFor(dir, 3))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		populateBlocks(t, j, 0, 5)
		_ = j.Close()

		j2, err := Open(cfgFor(dir, 3))
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer j2.Close()
		if err := j2.Recover(5, 0, 0); err != nil {
			t.Fatalf("Recover(5,0,0): %v", err)
		}
		sv, relS := j2.PinStateView(10)
		sf, st, sok := sv.Bounds()
		relS()
		if !sok || sf != 0 || st != 5 {
			t.Fatalf("bounds=(%d,%d,%v), want (0,5,true)", sf, st, sok)
		}
	})

	// Subtest 3: Corrupted block #0 (0 valid blocks from 0) must fail closed WITHOUT uint64 underflow.
	t.Run("CorruptBlockZeroNoUint64Underflow", func(t *testing.T) {
		dir := t.TempDir()
		j, err := Open(cfgFor(dir, 4))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		populateBlocks(t, j, 0, 0)
		_ = j.Close()

		sFiles, _ := os.ReadDir(filepath.Join(dir, "state"))
		p := filepath.Join(dir, "state", sFiles[0].Name())
		f, _ := os.OpenFile(p, os.O_RDWR, 0o644)
		var b [1]byte
		_, _ = f.ReadAt(b[:], ExtentHeaderSize+10)
		b[0] ^= 0xff
		_, _ = f.WriteAt(b[:], ExtentHeaderSize+10)
		_ = f.Close()

		j2, _ := Open(cfgFor(dir, 4))
		defer j2.Close()
		err = j2.Recover(0, 0, 0)
		if !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame, got %v", err)
		}
		if strings.Contains(err.Error(), "18446744073709551615") {
			t.Fatalf("uint64 underflow leaked into error message: %v", err)
		}
	})
}

func TestRecoverRejectsCorruptSealedBlockDirBoundsAndEmptyRowNonZeroPayload(t *testing.T) {
	// 1. Sealed state extent with valid CRCs on BlockDir+Footer, but crafted bogus FrameOff in BlockDir -> ErrCorruptBlockDir!
	t.Run("CorruptSealedBlockDirFrameOffsets", func(t *testing.T) {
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
		populateBlocks(t, j, 1, 2)
		_ = j.Close()

		sFiles, _ := os.ReadDir(filepath.Join(dir, "state"))
		p := filepath.Join(dir, "state", sFiles[0].Name())
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		ftr, err := DecodeExtentFooter(raw[len(raw)-ExtentFooterSize:])
		if err != nil {
			t.Fatalf("DecodeExtentFooter: %v", err)
		}
		dirBytes := raw[ftr.BlockDirOff : len(raw)-ExtentFooterSize]
		blocks, err := DecodeBlockDir(dirBytes, ftr.BlockCount, ftr.BlockDirCRC32C)
		if err != nil {
			t.Fatalf("DecodeBlockDir: %v", err)
		}
		// Corrupt block 1's FrameOff so it overlaps block 0, recompute valid CRCs for both BlockDir and Footer!
		blocks[1].FrameOff = blocks[0].FrameOff
		newDir, newDirCRC := EncodeBlockDir(blocks)
		copy(raw[ftr.BlockDirOff:len(raw)-ExtentFooterSize], newDir)
		ftr.BlockDirCRC32C = newDirCRC
		newFtr := EncodeExtentFooter(ftr)
		copy(raw[len(raw)-ExtentFooterSize:], newFtr[:])
		if err := os.WriteFile(p, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		j2, _ := Open(cfg)
		defer j2.Close()
		if err := j2.Recover(2, 0, 0); !errors.Is(err, ErrCorruptBlockDir) {
			t.Fatalf("expected ErrCorruptBlockDir for overlapping FrameOff, got %v", err)
		}
	})

	// 2. State frame with RowCount==0 && PayloadLen>0 (with valid CRCs) -> rejected by DecodeStateFrameHeader & Recover!
	t.Run("EmptyRowCountNonZeroPayloadRejected", func(t *testing.T) {
		payload := []byte("spurious-bytes")
		buf := make([]byte, StateFrameHeaderSize+len(payload))
		binary.BigEndian.PutUint32(buf[0:4], StateFrameMagic)
		binary.BigEndian.PutUint32(buf[4:8], 0)
		binary.BigEndian.PutUint64(buf[8:16], 1)
		binary.BigEndian.PutUint64(buf[48:56], 1)
		binary.BigEndian.PutUint64(buf[56:64], 1)
		binary.BigEndian.PutUint32(buf[64:68], 0) // RowCount == 0
		binary.BigEndian.PutUint32(buf[68:72], uint32(len(payload)))
		binary.BigEndian.PutUint32(buf[72:76], crc32.Checksum(payload, castagnoliTable))
		binary.BigEndian.PutUint32(buf[76:80], crc32.Checksum(buf[:76], castagnoliTable))
		copy(buf[StateFrameHeaderSize:], payload)

		if _, err := DecodeStateFrameHeader(buf); !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame for RowCount==0 && PayloadLen>0, got %v", err)
		}
	})
}
