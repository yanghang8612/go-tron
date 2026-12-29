package archivejournal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// countingExtentFile wraps an extentFile to count ReadAt calls and optionally
// inject WriteAt failures for fault-injection tests.
type countingExtentFile struct {
	inner     extentFile
	reads     *atomic.Int64
	failWrite func(path string, off int64) error
	path      string
}

func (c *countingExtentFile) ReadAt(p []byte, off int64) (int, error) {
	if c.reads != nil {
		c.reads.Add(1)
	}
	return c.inner.ReadAt(p, off)
}

func (c *countingExtentFile) WriteAt(p []byte, off int64) (int, error) {
	if c.failWrite != nil {
		if err := c.failWrite(c.path, off); err != nil {
			return 0, err
		}
	}
	return c.inner.WriteAt(p, off)
}

func (c *countingExtentFile) Truncate(size int64) error    { return c.inner.Truncate(size) }
func (c *countingExtentFile) Sync() error                  { return c.inner.Sync() }
func (c *countingExtentFile) CloseWrite() error            { return c.inner.CloseWrite() }
func (c *countingExtentFile) Close() error                 { return c.inner.Close() }
func (c *countingExtentFile) StatSize() (int64, error)     { return c.inner.StatSize() }
func (c *countingExtentFile) OSFile() *os.File             { return c.inner.OSFile() }
func (c *countingExtentFile) MarkSealed() error            { return c.inner.MarkSealed() }
func (c *countingExtentFile) MarkUnsealed() error          { return c.inner.MarkUnsealed() }
func (c *countingExtentFile) PinReadFD() (*os.File, error) { return c.inner.PinReadFD() }
func (c *countingExtentFile) UnpinReadFD()                 { c.inner.UnpinReadFD() }

type faultInjectFS struct {
	inner     journalFS
	reads     atomic.Int64
	failWrite func(path string, off int64) error
}

func (f *faultInjectFS) isMemory() bool             { return f.inner.isMemory() }
func (f *faultInjectFS) ensureDir(dir string) error { return f.inner.ensureDir(dir) }
func (f *faultInjectFS) listFiles(dir string) ([]string, error) {
	return f.inner.listFiles(dir)
}
func (f *faultInjectFS) renameFile(oldPath, newPath string) error {
	return f.inner.renameFile(oldPath, newPath)
}
func (f *faultInjectFS) removeFile(path string) error { return f.inner.removeFile(path) }
func (f *faultInjectFS) syncDir(dir string) error     { return f.inner.syncDir(dir) }
func (f *faultInjectFS) openSealedFDCount() int       { return f.inner.openSealedFDCount() }
func (f *faultInjectFS) createFile(path string) (extentFile, error) {
	ef, err := f.inner.createFile(path)
	if err != nil {
		return nil, err
	}
	return &countingExtentFile{inner: ef, reads: &f.reads, failWrite: f.failWrite, path: path}, nil
}
func (f *faultInjectFS) openFile(path string, writable bool) (extentFile, error) {
	ef, err := f.inner.openFile(path, writable)
	if err != nil {
		return nil, err
	}
	return &countingExtentFile{inner: ef, reads: &f.reads, failWrite: f.failWrite, path: path}, nil
}

func corruptByteAt(t *testing.T, path string, off int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open %s for corruption: %v", path, err)
	}
	defer f.Close()
	var b [1]byte
	if _, err := f.ReadAt(b[:], off); err != nil {
		t.Fatalf("read %s at %d: %v", path, off, err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], off); err != nil {
		t.Fatalf("write %s at %d: %v", path, off, err)
	}
}

func TestStateJournal_PayloadCRCVerificationOnIndexedAndFallbackReads(t *testing.T) {
	owner := testAddr(0x41)
	slotKey := []byte("corrupt-target-slot")

	// Subtest 1: Active indexed read (normal <=1 MiB frame) detects disk bitrot.
	t.Run("ActiveIndexedNormalFrame", func(t *testing.T) {
		dir := t.TempDir()
		j, err := Open(Config{
			Dir:          dir,
			StateEnabled: true,
			SyncActive:   func() bool { return false }, // builds active index!
		})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()

		sf := makeStateFrame(t, 1, 1, 1, []*rawdb.StateDomainChange{{
			BlockNum: 1, TxNum: 1, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Domain:     kvdomains.ContractStorage,
			Key:        slotKey,
			PrevExists: true,
			Prev:       []byte("authentic-prev-payload"),
		}})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 1, StateFrame: sf}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatal(err)
		}

		// Flip a byte inside the Prev payload on disk AFTER active index was built.
		extPath := j.state.extents[0].path
		bm := j.state.extents[0].blockDir[0]
		corruptByteAt(t, extPath, int64(bm.FrameOff)+int64(bm.FrameLen)-1)

		view, release := j.PinStateView(10)
		defer release()
		if _, err := view.FirstChangeByKey(context.Background(), 0, 10, 0, 10, rawdb.StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, slotKey); !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame on active indexed read, got %v", err)
		}
		if _, err := view.FirstChangesByPrefix(context.Background(), 0, 10, 0, 10, owner, 0, kvdomains.ContractStorage, nil, nil); !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame on active indexed prefix read, got %v", err)
		}
	})

	// Subtest 2: Active indexed read on multi-MB (>1 MiB) frame exercises
	// VerifyStateFrameAndExtract streaming verification and catches bitrot.
	t.Run("ActiveIndexedLargeFrameStreamingCRC", func(t *testing.T) {
		dir := t.TempDir()
		j, err := Open(Config{
			Dir:          dir,
			StateEnabled: true,
			SyncActive:   func() bool { return false },
			LiveTipStateLimits: StateSealLimits{
				MaxBlocks:           100,
				MaxTxNums:           1000,
				MaxLogicalPrevBytes: 64 << 20,
				MaxRecords:          1000,
				MaxFileBytes:        64 << 20,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()

		bigPrev := bytes.Repeat([]byte("D"), (1<<20)+64*1024) // > maxCachedStateFrameBytes (1 MiB)
		sf := makeStateFrame(t, 1, 1, 1, []*rawdb.StateDomainChange{{
			BlockNum: 1, TxNum: 1, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Domain:     kvdomains.ContractStorage,
			Key:        slotKey,
			PrevExists: true,
			Prev:       bigPrev,
		}})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 1, StateFrame: sf}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatal(err)
		}

		// Valid read succeeds first.
		view, release := j.PinStateView(10)
		ch, err := view.FirstChangeByKey(context.Background(), 0, 10, 0, 10, rawdb.StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, slotKey)
		release()
		if err != nil || ch == nil || !bytes.Equal(ch.Prev, bigPrev) {
			t.Fatalf("valid multi-MB indexed read failed: ch=%v err=%v", ch != nil, err)
		}

		// Corrupt middle byte of the >1 MiB payload on disk -> streaming CRC must fail!
		extPath := j.state.extents[0].path
		bm := j.state.extents[0].blockDir[0]
		corruptByteAt(t, extPath, int64(bm.FrameOff)+StateFrameHeaderSize+512*1024)

		view2, release2 := j.PinStateView(10)
		defer release2()
		if _, err := view2.FirstChangeByKey(context.Background(), 0, 10, 0, 10, rawdb.StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, slotKey); !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame on corrupted >1 MiB indexed read, got %v", err)
		}
	})

	// Subtest 3: Lazy sealed-index construction & unindexed fallback scans detect corruption.
	t.Run("LazySealedIndexAndFallbackScan", func(t *testing.T) {
		for _, maxSealedIdx := range []int64{DefaultMaxSealedIndexBytes, 1} {
			dir := t.TempDir()
			j, err := Open(Config{
				Dir:                 dir,
				StateEnabled:        true,
				SyncActive:          func() bool { return true }, // bulk sync -> no active index
				MaxSealedIndexBytes: maxSealedIdx,                // 1 forces unindexed fallback scan
				BulkStateLimits: StateSealLimits{
					MaxBlocks: 1, MaxTxNums: 100, MaxLogicalPrevBytes: 1 << 20, MaxRecords: 100, MaxFileBytes: 1 << 20,
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			sf := makeStateFrame(t, 1, 1, 1, []*rawdb.StateDomainChange{{
				BlockNum: 1, TxNum: 1, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Domain:     kvdomains.ContractStorage,
				Key:        slotKey,
				PrevExists: true,
				Prev:       []byte("sealed-prev-value"),
			}})
			if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 1, StateFrame: sf}}); err != nil {
				t.Fatal(err)
			}
			if err := j.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := j.PublishAppended(); err != nil {
				t.Fatal(err)
			}

			extPath := j.state.extents[0].path
			bm := j.state.extents[0].blockDir[0]
			corruptByteAt(t, extPath, int64(bm.FrameOff)+int64(bm.FrameLen)-1)

			view, release := j.PinStateView(10)
			_, err = view.FirstChangeByKey(context.Background(), 0, 10, 0, 10, rawdb.StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, slotKey)
			if !errors.Is(err, ErrCorruptFrame) {
				release()
				j.Close()
				t.Fatalf("maxSealedIdx=%d: FirstChangeByKey expected ErrCorruptFrame, got %v", maxSealedIdx, err)
			}
			_, err = view.FirstChangesByKeys(context.Background(), 0, 10, 0, 10, owner, 0, kvdomains.ContractStorage, [][]byte{slotKey})
			release()
			j.Close()
			if !errors.Is(err, ErrCorruptFrame) {
				t.Fatalf("maxSealedIdx=%d: FirstChangesByKeys expected ErrCorruptFrame, got %v", maxSealedIdx, err)
			}
		}
	})
}

func TestJournal_SealedFDCapAndLazyReopen(t *testing.T) {
	dir := t.TempDir()
	const (
		totalExtents = 120
		maxOpenFDs   = 8
	)
	cfg := Config{
		Dir:              dir,
		StateEnabled:     true,
		MaxOpenSealedFDs: maxOpenFDs,
		SyncActive:       func() bool { return true },
		BulkStateLimits: StateSealLimits{
			MaxBlocks:           1,
			MaxTxNums:           100,
			MaxLogicalPrevBytes: 1 << 20,
			MaxRecords:          100,
			MaxFileBytes:        1 << 20,
		},
	}
	j, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	owner := testAddr(0x52)
	for blk := uint64(1); blk <= totalExtents; blk++ {
		sf := makeStateFrame(t, blk, blk, blk, []*rawdb.StateDomainChange{{
			BlockNum: blk, TxNum: blk, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
			PrevExists: true,
			Prev:       []byte{byte(blk)},
		}})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: blk, StateFrame: sf}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatal(err)
		}
		if got := j.OpenSealedFDCount(); got > maxOpenFDs {
			t.Fatalf("after blk %d: OpenSealedFDCount=%d exceeds cap %d", blk, got, maxOpenFDs)
		}
	}

	// Verify BlockDir memory optimization (writtenBlockDir cleared on seal, ExtentHandle shares slice).
	handles := j.SealedStateExtents()
	if len(handles) != totalExtents {
		t.Fatalf("expected %d sealed handles, got %d", totalExtents, len(handles))
	}
	for i, ext := range j.state.extents {
		if ext.writtenBlockDir != nil {
			t.Fatalf("sealed extent %d retained writtenBlockDir", i)
		}
		bd := handles[i].BlockDir()
		if len(bd) != 1 || cap(bd) != 1 || &bd[0] != &ext.blockDir[0] {
			t.Fatalf("ExtentHandle %d did not share immutable blockDir[:n:n]", i)
		}
	}

	// Concurrent reads across all 120 extents via ReaderAt + lazy File() pinning.
	var wg sync.WaitGroup
	for i, h := range handles {
		wg.Add(1)
		go func(idx int, handle *ExtentHandle) {
			defer wg.Done()
			defer handle.Release()
			var hdr [ExtentHeaderSize]byte
			if _, err := handle.ReaderAt().ReadAt(hdr[:], 0); err != nil {
				t.Errorf("handle %d ReaderAt: %v", idx, err)
			}
			if idx%20 == 0 {
				f := handle.File()
				if f == nil {
					t.Errorf("handle %d File() returned nil", idx)
					return
				}
				var hdr2 [ExtentHeaderSize]byte
				if _, err := f.ReadAt(hdr2[:], 0); err != nil {
					t.Errorf("handle %d File().ReadAt: %v", idx, err)
				}
			}
		}(i, h)
	}
	wg.Wait()

	if got := j.OpenSealedFDCount(); got > maxOpenFDs {
		t.Fatalf("after concurrent reads: OpenSealedFDCount=%d exceeds cap %d", got, maxOpenFDs)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Re-open & Recover over all 120 sealed extents: must never exceed maxOpenFDs.
	j2, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer j2.Close()
	if err := j2.Recover(totalExtents, 0, 0); err != nil {
		t.Fatalf("Recover over %d extents: %v", totalExtents, err)
	}
	if got := j2.OpenSealedFDCount(); got > maxOpenFDs {
		t.Fatalf("after Recover: OpenSealedFDCount=%d exceeds cap %d", got, maxOpenFDs)
	}
	if _, steps := j2.StateJournalBacklog(); steps != totalExtents {
		t.Fatalf("recovered StateJournalBacklog steps=%d, want %d", steps, totalExtents)
	}
}

func TestJournal_TransactionalAppendRollbackAndIdempotentReplay(t *testing.T) {
	owner := testAddr(0x61)
	addr := owner.AccountID()

	// 1. Fault-inject CallTrace write failure AFTER State stream already wrote & crossed a seal boundary.
	var failCT atomic.Bool
	injectedErr := errors.New("injected calltrace disk write failure")
	ffs := &faultInjectFS{
		inner: newMemFS(),
		failWrite: func(path string, off int64) error {
			if failCT.Load() && filepath.Base(filepath.Dir(path)) == "calltrace" && off >= ExtentHeaderSize {
				return injectedErr
			}
			return nil
		},
	}
	j, err := openWithFS(Config{
		Dir:                  "/fault-mem",
		StateEnabled:         true,
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: 4,
		SyncActive:           func() bool { return true },
		BulkStateLimits: StateSealLimits{
			MaxBlocks: 2, MaxTxNums: 100, MaxLogicalPrevBytes: 1 << 20, MaxRecords: 100, MaxFileBytes: 1 << 20,
		},
	}, ffs)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	makeBlock := func(blk uint64) FlushedBlockFrames {
		sf := makeStateFrame(t, blk, blk*2-1, blk*2, []*rawdb.StateDomainChange{{
			BlockNum: blk, TxNum: blk * 2, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
			PrevExists: true,
			Prev:       []byte{byte(blk)},
		}})
		cf := makeCallTraceFrame(t, blk, blk*2-1, 2, 0, []rawdb.CallTraceBlockEntry{
			{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
		})
		return FlushedBlockFrames{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf}
	}

	// Publish block 1 cleanly.
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeBlock(1)}); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	preStateOff := j.state.active.writtenEndOff

	// Inject CallTrace failure on batch [2, 3] (which seals state extent 1 at blk 2 and creates extent 2 at blk 3!).
	failCT.Store(true)
	batch23 := []FlushedBlockFrames{makeBlock(2), makeBlock(3)}
	if err := j.AppendBlockFrames(batch23); !errors.Is(err, injectedErr) {
		t.Fatalf("expected injectedErr, got %v", err)
	}
	// State stream MUST have rolled back extent 2 unlink + extent 1 truncate to preStateOff!
	if len(j.state.extents) != 1 || j.state.active == nil || j.state.active.writtenEndOff != preStateOff || j.state.lastBlock != 1 {
		t.Fatalf("state stream did not roll back atomically: extents=%d active=%v endOff=%d (want %d) lastBlock=%d",
			len(j.state.extents), j.state.active != nil, j.state.active.writtenEndOff, preStateOff, j.state.lastBlock)
	}

	// Clear fault and retry batch [2, 3]: must succeed cleanly!
	failCT.Store(false)
	if err := j.AppendBlockFrames(batch23); err != nil {
		t.Fatalf("retry batch23 after rollback failed: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}

	// 2. Exact unpublished tail replay (before PublishAppended) is idempotent!
	if err := j.AppendBlockFrames(batch23); err != nil {
		t.Fatalf("idempotent unpublished tail replay failed: %v", err)
	}
	// Conflicting payload on same unpublished block numbers MUST still fail closed!
	badBlk3 := makeBlock(3)
	badBlk3.StateFrame = makeStateFrame(t, 3, 5, 6, []*rawdb.StateDomainChange{{
		BlockNum: 3, TxNum: 6, Seq: 1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      owner,
		PrevExists: true,
		Prev:       []byte{0xee},
	}})
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeBlock(2), badBlk3}); !errors.Is(err, ErrNonMonotonicBlock) {
		t.Fatalf("conflicting tail replay should fail with ErrNonMonotonicBlock, got %v", err)
	}

	// 3. RollbackUnpublished() rewinds synced-but-unpublished batch [2, 3] (including newly created sealed extent!).
	if err := j.RollbackUnpublished(); err != nil {
		t.Fatalf("RollbackUnpublished: %v", err)
	}
	if len(j.state.extents) != 1 || j.state.lastBlock != 1 || j.callTrace.lastBlock != 1 {
		t.Fatalf("RollbackUnpublished did not rewind both streams: stateExt=%d stateLast=%d ctLast=%d",
			len(j.state.extents), j.state.lastBlock, j.callTrace.lastBlock)
	}

	// Re-append [2, 3, 4] and publish cleanly.
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeBlock(2), makeBlock(3), makeBlock(4)}); err != nil {
		t.Fatalf("post-rollback append failed: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	sv, relS := j.PinStateView(10)
	defer relS()
	from, to, ok := sv.Bounds()
	if !ok || from != 1 || to != 4 {
		t.Fatalf("unexpected StateView bounds after rollback+reappend: [%d,%d] ok=%v", from, to, ok)
	}
}

func TestStateJournal_FirstChangesByKeysSinglePassScan(t *testing.T) {
	ffs := &faultInjectFS{inner: newMemFS()}
	j, err := openWithFS(Config{
		Dir:                 "/multikey-mem",
		StateEnabled:        true,
		SyncActive:          func() bool { return true }, // unindexed active extent!
		MaxSealedIndexBytes: 1,                           // force unindexed even if sealed
	}, ffs)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	owner := testAddr(0x73)
	const (
		numBlocks = 10
		numKeys   = 50
	)
	var keys [][]byte
	for k := 0; k < numKeys; k++ {
		keys = append(keys, []byte{0x01, byte(k)})
	}

	tx := uint64(1)
	frames := make([]FlushedBlockFrames, 0, numBlocks)
	for blk := uint64(1); blk <= numBlocks; blk++ {
		beginTx := tx
		var rows []*rawdb.StateDomainChange
		for k := 0; k < 5; k++ {
			keyIdx := int((blk-1)*5) + k
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum: blk, TxNum: tx, Seq: uint64(k + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      owner,
				Domain:     kvdomains.ContractStorage,
				Key:        keys[keyIdx],
				PrevExists: true,
				Prev:       []byte{byte(blk), byte(keyIdx)},
			})
			tx++
		}
		sf := makeStateFrame(t, blk, beginTx, tx-1, rows)
		frames = append(frames, FlushedBlockFrames{BlockNum: blk, StateFrame: sf})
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

	ffs.reads.Store(0)
	view, release := j.PinStateView(100)
	defer release()
	res, err := view.FirstChangesByKeys(context.Background(), 0, 100, 0, tx, owner, 0, kvdomains.ContractStorage, keys)
	if err != nil {
		t.Fatalf("FirstChangesByKeys: %v", err)
	}
	if len(res) != numKeys {
		t.Fatalf("resolved %d keys, want %d", len(res), numKeys)
	}
	// Each of the 10 blocks must be read AT MOST ONCE (not 50 * 10 = 500 reads!).
	if reads := ffs.reads.Load(); reads > numBlocks {
		t.Fatalf("unindexed FirstChangesByKeys performed %d ReadAt calls (want <= %d single-pass block reads)", reads, numBlocks)
	}
}

func TestCallTraceView_CursorSeekSkipsIrrelevantBlocks(t *testing.T) {
	ffs := &faultInjectFS{inner: newMemFS()}
	j, err := openWithFS(Config{
		Dir:                  "/ct-cursor-mem",
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: 1000,
		SyncActive:           func() bool { return true }, // raw .cjrn scan without .ctip
	}, ffs)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	addr := testAddr(0x88).AccountID()
	const numBlocks = 100
	frames := make([]FlushedBlockFrames, 0, numBlocks)
	for blk := uint64(0); blk < numBlocks; blk++ {
		beginTx := blk*10 + 1
		cf := makeCallTraceFrame(t, blk, beginTx, 2, 0, []rawdb.CallTraceBlockEntry{
			{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
			{Addr: addr, TxIndex: 1, Role: rawdb.CallTraceRoleTo},
		})
		frames = append(frames, FlushedBlockFrames{BlockNum: blk, CallTraceFrame: cf})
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

	view, release := j.PinCallTraceView(numBlocks)
	defer release()

	// Ascending cursor at block 95 tx0 (txNum = 951): should skip blocks 0..94 completely!
	ffs.reads.Store(0)
	var ascHits []rawdb.CallTraceHit
	if err := view.IterateAddressCallTraces(context.Background(), addr, 0, numBlocks-1, 0, false, 951, true, func(h rawdb.CallTraceHit) (bool, error) {
		ascHits = append(ascHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("asc cursor iterate: %v", err)
	}
	if len(ascHits) != 9 || ascHits[0].TxNum != 952 { // block 95 tx1 + blocks 96..99 (2 each) = 9 hits
		t.Fatalf("unexpected asc cursor hits: len=%d first=%+v", len(ascHits), ascHits)
	}
	if reads := ffs.reads.Load(); reads > 6 {
		t.Fatalf("asc cursor seek read %d blocks (expected <= 6 blocks from blk 95..99)", reads)
	}

	// Descending cursor at block 4 tx1 (txNum = 42): should skip blocks 5..99 completely!
	ffs.reads.Store(0)
	var descHits []rawdb.CallTraceHit
	if err := view.IterateAddressCallTraces(context.Background(), addr, 0, numBlocks-1, 0, true, 42, true, func(h rawdb.CallTraceHit) (bool, error) {
		descHits = append(descHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("desc cursor iterate: %v", err)
	}
	if len(descHits) != 9 || descHits[0].TxNum != 41 { // block 4 tx0 + blocks 3..0 (2 each) = 9 hits
		t.Fatalf("unexpected desc cursor hits: len=%d first=%+v", len(descHits), descHits)
	}
	if reads := ffs.reads.Load(); reads > 6 {
		t.Fatalf("desc cursor seek read %d blocks (expected <= 6 blocks from blk 4..0)", reads)
	}
}

func TestCallTraceRecover_RejectsNonMonotonicTxRange(t *testing.T) {
	dir := t.TempDir()
	ctDir := filepath.Join(dir, "calltrace")
	if err := os.MkdirAll(ctDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Manually write an unsealed .cjrn file where block 1 has BeginTxNum=10 (TxCount=3 -> EndTx=12)
	// and block 2 regresses to BeginTxNum=12 (<= 12!).
	extPath := filepath.Join(ctDir, callTraceExtentFileName(0, 1))
	f, err := os.OpenFile(extPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	hdr := EncodeExtentHeader(ExtentHeader{
		Version:   FormatVersion,
		Kind:      StreamCallTrace,
		Seq:       1,
		FromBlock: 1,
		FromTxNum: 10,
		EpochID:   0,
	})
	f1 := makeCallTraceFrame(t, 1, 10, 3, 0, nil)
	f2 := makeCallTraceFrame(t, 2, 12, 2, 0, nil) // overlaps block 1 EndTx=12!
	var buf []byte
	buf = append(buf, hdr[:]...)
	buf = append(buf, f1...)
	buf = append(buf, f2...)
	if _, err := f.Write(buf); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	j, err := Open(Config{
		Dir:                  dir,
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if err := j.Recover(2, 0, 0); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame on non-monotonic CallTrace tx range during Recover, got %v", err)
	}
}

func TestJournal_RollbackToCheckpointWithConcurrentReclaim(t *testing.T) {
	owner := testAddr(0x91)
	addr := owner.AccountID()
	injectedErr := errors.New("injected calltrace extent write failure")

	var (
		j              *Journal
		triggerReclaim atomic.Bool
		reclaimOnce    sync.Once
		reclaimErr     error
	)
	ffs := &faultInjectFS{
		inner: newMemFS(),
		failWrite: func(path string, off int64) error {
			// Fire on the frame write into newly created calltrace seq 3 (epoch 2):
			// by this point BOTH stateStream and callTraceStream have snapshotted
			// their checkpoints, sealed seq 2, and created seq 3.
			if triggerReclaim.Load() && filepath.Base(filepath.Dir(path)) == "calltrace" &&
				filepath.Base(path) == callTraceExtentFileName(2, 3) && off >= ExtentHeaderSize {
				reclaimOnce.Do(func() {
					done := make(chan error, 1)
					go func() {
						remS, _, errS := j.ReclaimStateUpTo(1)
						remC, _, errC := j.ReclaimCallTraceUpTo(1)
						if errS != nil || errC != nil {
							done <- errors.Join(errS, errC)
							return
						}
						if remS != 1 || remC != 1 {
							done <- errors.New("expected 1 reclaimed extent on both streams")
							return
						}
						done <- nil
					}()
					reclaimErr = <-done
				})
				return injectedErr
			}
			return nil
		},
	}

	var err error
	j, err = openWithFS(Config{
		Dir:                  "/rollback-reclaim-mem",
		StateEnabled:         true,
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: 2, // epoch 0: [0..1], epoch 1: [2..3], epoch 2: [4..5]
		SyncActive:           func() bool { return true },
		BulkStateLimits: StateSealLimits{
			MaxBlocks: 2, MaxTxNums: 100, MaxLogicalPrevBytes: 1 << 20, MaxRecords: 100, MaxFileBytes: 1 << 20,
		},
	}, ffs)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	makeBlock := func(blk uint64) FlushedBlockFrames {
		beginTx := blk*2 + 1
		endTx := beginTx + 1
		sf := makeStateFrame(t, blk, beginTx, endTx, []*rawdb.StateDomainChange{{
			BlockNum: blk, TxNum: endTx, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
			PrevExists: true,
			Prev:       []byte{byte(blk + 1)},
		}})
		cf := makeCallTraceFrame(t, blk, beginTx, 2, 0, []rawdb.CallTraceBlockEntry{
			{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
		})
		return FlushedBlockFrames{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf}
	}

	// Publish blocks [0, 1] (seals state seq 1 & calltrace epoch 0 seq 1) and block 2 (opens active seq 2 on both streams).
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeBlock(0), makeBlock(1), makeBlock(2)}); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}

	preStateOff := j.state.active.writtenEndOff
	preCTOff := j.callTrace.active.writtenEndOff

	// Trigger concurrent ReclaimUpTo(1) mid-AppendBlockFrames([3, 4]) right before failing!
	triggerReclaim.Store(true)
	batch34 := []FlushedBlockFrames{makeBlock(3), makeBlock(4)}
	if err := j.AppendBlockFrames(batch34); !errors.Is(err, injectedErr) {
		t.Fatalf("expected injectedErr, got %v", err)
	}
	if reclaimErr != nil {
		t.Fatalf("concurrent reclaim failed: %v", reclaimErr)
	}

	// Both streams MUST have detached & unlinked newly created seq 3 extents despite
	// ReclaimUpTo(1) concurrently shrinking the front of s.extents!
	if len(j.state.extents) != 1 || j.state.extents[0].seq != 2 || j.state.extents[0].publishedBlocks != 1 {
		t.Fatalf("state extents corrupted after concurrent reclaim + rollback: len=%d", len(j.state.extents))
	}
	if j.state.active != j.state.extents[0] || j.state.active.writtenEndOff != preStateOff || j.state.active.writtenSealed || j.state.lastBlock != 2 {
		t.Fatalf("state active not restored cleanly: off=%d (want %d) sealed=%v lastBlock=%d",
			j.state.active.writtenEndOff, preStateOff, j.state.active.writtenSealed, j.state.lastBlock)
	}
	if len(j.callTrace.extents) != 1 || j.callTrace.extents[0].seq != 2 || j.callTrace.extents[0].publishedBlocks != 1 {
		t.Fatalf("calltrace extents corrupted after concurrent reclaim + rollback: len=%d", len(j.callTrace.extents))
	}
	if j.callTrace.active != j.callTrace.extents[0] || j.callTrace.active.writtenEndOff != preCTOff || j.callTrace.active.writtenSealed || j.callTrace.lastBlock != 2 {
		t.Fatalf("calltrace active not restored cleanly: off=%d (want %d) sealed=%v lastBlock=%d",
			j.callTrace.active.writtenEndOff, preCTOff, j.callTrace.active.writtenSealed, j.callTrace.lastBlock)
	}
	stateFiles, err := ffs.listFiles(j.state.dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(stateFiles) != 1 || stateFiles[0] != stateExtentFileName(2, 2) {
		t.Fatalf("unexpected state files left on disk: %v", stateFiles)
	}
	ctFiles, err := ffs.listFiles(j.callTrace.dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ctFiles) != 1 || ctFiles[0] != callTraceExtentFileName(1, 2) {
		t.Fatalf("unexpected calltrace files left on disk: %v", ctFiles)
	}

	// Clear fault and retry [3, 4]: must succeed and serve [2..4] cleanly on both streams.
	triggerReclaim.Store(false)
	if err := j.AppendBlockFrames(batch34); err != nil {
		t.Fatalf("retry batch34 after concurrent reclaim + rollback failed: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	sv, relS := j.PinStateView(10)
	defer relS()
	if from, to, ok := sv.Bounds(); !ok || from != 2 || to != 4 {
		t.Fatalf("unexpected StateView bounds: [%d,%d] ok=%v", from, to, ok)
	}
	cv, relC := j.PinCallTraceView(10)
	defer relC()
	if from, to, ok := cv.Bounds(); !ok || from != 2 || to != 4 {
		t.Fatalf("unexpected CallTraceView bounds: [%d,%d] ok=%v", from, to, ok)
	}
}

func TestJournal_RollbackToCheckpointTruncatesPartialSealWrite(t *testing.T) {
	owner := testAddr(0x92)
	injectedErr := errors.New("injected footer write failure")

	var (
		failOnFooter atomic.Bool
		writesSeen   atomic.Int32
	)
	ffs := &faultInjectFS{
		inner: newMemFS(),
		failWrite: func(path string, off int64) error {
			// When block 2 triggers sealExtentWriteLocked on extent 1:
			// write 1 = block 2 frame, write 2 = BlockDir, write 3 = ExtentFooter (fail!).
			if failOnFooter.Load() && filepath.Base(filepath.Dir(path)) == "state" {
				if writesSeen.Add(1) == 3 {
					return injectedErr
				}
			}
			return nil
		},
	}
	j, err := openWithFS(Config{
		Dir:          "/partial-seal-mem",
		StateEnabled: true,
		SyncActive:   func() bool { return true },
		BulkStateLimits: StateSealLimits{
			MaxBlocks: 2, MaxTxNums: 100, MaxLogicalPrevBytes: 1 << 20, MaxRecords: 100, MaxFileBytes: 1 << 20,
		},
	}, ffs)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	makeState := func(blk uint64) FlushedBlockFrames {
		sf := makeStateFrame(t, blk, blk*2-1, blk*2, []*rawdb.StateDomainChange{{
			BlockNum: blk, TxNum: blk * 2, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
			PrevExists: true,
			Prev:       []byte{byte(blk)},
		}})
		return FlushedBlockFrames{BlockNum: blk, StateFrame: sf}
	}

	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeState(1)}); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	preOff := j.state.active.writtenEndOff

	// Fail on ExtentFooter write (after frame + BlockDir were already written to file).
	failOnFooter.Store(true)
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeState(2)}); !errors.Is(err, injectedErr) {
		t.Fatalf("expected injectedErr, got %v", err)
	}
	sz, err := j.state.active.file.StatSize()
	if err != nil {
		t.Fatal(err)
	}
	if uint64(sz) != preOff {
		t.Fatalf("partial seal write not truncated back to preOff: size=%d want %d", sz, preOff)
	}
}

func TestJournal_RollbackUnpublishedPreservesWatermarkAfterFullReclaim(t *testing.T) {
	owner := testAddr(0x93)
	addr := owner.AccountID()

	j, err := OpenMemory(Config{
		Dir:                  "/rollback-watermark-mem",
		StateEnabled:         true,
		CallTracesEnabled:    true,
		CallTraceEpochBlocks: 2,
		SyncActive:           func() bool { return true },
		BulkStateLimits: StateSealLimits{
			MaxBlocks: 2, MaxTxNums: 100, MaxLogicalPrevBytes: 1 << 20, MaxRecords: 100, MaxFileBytes: 1 << 20,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	makeBlock := func(blk uint64) FlushedBlockFrames {
		beginTx := blk*2 + 1
		endTx := beginTx + 1
		sf := makeStateFrame(t, blk, beginTx, endTx, []*rawdb.StateDomainChange{{
			BlockNum: blk, TxNum: endTx, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner,
			PrevExists: true,
			Prev:       []byte{byte(blk + 1)},
		}})
		cf := makeCallTraceFrame(t, blk, beginTx, 2, 0, []rawdb.CallTraceBlockEntry{
			{Addr: addr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
		})
		return FlushedBlockFrames{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf}
	}

	// Publish sealed extent [0, 1] on both streams, then reclaim ALL extents so len(s.extents) == 0.
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeBlock(0), makeBlock(1)}); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	if rem, _, err := j.ReclaimStateUpTo(1); err != nil || rem != 1 {
		t.Fatalf("ReclaimStateUpTo(1): rem=%d err=%v", rem, err)
	}
	if rem, _, err := j.ReclaimCallTraceUpTo(1); err != nil || rem != 1 {
		t.Fatalf("ReclaimCallTraceUpTo(1): rem=%d err=%v", rem, err)
	}

	// Append + Sync block 2 (unpublished), then RollbackUnpublished() while len(s.extents) becomes 0.
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeBlock(2)}); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.RollbackUnpublished(); err != nil {
		t.Fatalf("RollbackUnpublished: %v", err)
	}

	// Watermark at block 1 MUST be preserved: re-appending block 1 fails closed,
	// while re-appending block 2 succeeds cleanly.
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeBlock(1)}); !errors.Is(err, ErrNonMonotonicBlock) {
		t.Fatalf("expected ErrNonMonotonicBlock for stale block 1 after rollback, got %v", err)
	}
	if err := j.AppendBlockFrames([]FlushedBlockFrames{makeBlock(2)}); err != nil {
		t.Fatalf("expected block 2 to succeed after rollback, got %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	sv, relS := j.PinStateView(10)
	defer relS()
	if from, to, ok := sv.Bounds(); !ok || from != 2 || to != 2 {
		t.Fatalf("unexpected StateView bounds after rollback+reappend: [%d,%d] ok=%v", from, to, ok)
	}
	cv, relC := j.PinCallTraceView(10)
	defer relC()
	if from, to, ok := cv.Bounds(); !ok || from != 2 || to != 2 {
		t.Fatalf("unexpected CallTraceView bounds after rollback+reappend: [%d,%d] ok=%v", from, to, ok)
	}
}
