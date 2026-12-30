package archivejournal

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestPinnedStateIndexStopsAtCapturedTip(t *testing.T) {
	for _, limit := range []uint64{2, 3} {
		j := openTestJournal(t, true, Config{StateEnabled: true, LiveTipStateLimits: StateSealLimits{MaxBlocks: limit}})
		defer j.Close()
		populateBlocks(t, j, 1, 1)
		v, release := j.PinStateView(math.MaxUint64)
		defer release()
		addr := testAddr(0x77)
		sf := makeStateFrame(t, 2, 21, 22, []*rawdb.StateDomainChange{{TxNum: 21, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: addr}})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 2, StateFrame: sf}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := j.PublishAppended(); err != nil {
			t.Fatal(err)
		}
		key := EncodeLogicalKey(rawdb.StateFlatDomainAccountLatest, addr, 0, 0, nil)
		if row, err := v.ReadFirstChangeAfter(context.Background(), key, 0, 22); err != nil || row != nil {
			t.Fatalf("captured view returned %v, %v", row, err)
		}
		if err := v.IterateChangesByKey(context.Background(), 0, 2, 0, 22, rawdb.StateFlatDomainAccountLatest, addr, 0, 0, nil, func(*rawdb.StateDomainChange) (bool, error) { t.Fatal("saw future row"); return false, nil }); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDormantCallTraceRewindAndHashBinding(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), StateEnabled: true, CallTracesEnabled: true, CallTraceEpochBlocks: 4, CallTraceTipChunkBlocks: 2}
	j, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	bad := makeCallTraceFrame(t, 1, 11, 2, 0, nil)
	bad[16] ^= 1
	binary.BigEndian.PutUint32(bad[76:], crc32.Checksum(bad[:76], castagnoliTable))
	if err := j.AppendBlockFrames([]FlushedBlockFrames{{BlockNum: 1, StateFrame: makeStateFrame(t, 1, 11, 12, nil), CallTraceFrame: bad}}); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("mixed fork accepted: %v", err)
	}
	populateBlocks(t, j, 1, 9)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	disabled := cfg
	disabled.CallTracesEnabled = false
	d, err := Open(disabled)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Recover(9, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.TruncateTo(5); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := TruncateDormantCallTraceDir(cfg.Dir, 8); err != nil {
		t.Fatal(err)
	}
	j, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Recover(5, 0, 0); err != nil {
		t.Fatal(err)
	}
	if h, ok, err := j.CallTraceTerminalBlockHash(5); err != nil || !ok || h != testHash(5) {
		t.Fatalf("terminal hash %x %v %v", h, ok, err)
	}
	if _, ok, err := j.CallTraceTerminalBlockHash(6); ok || err != nil {
		t.Fatalf("stale fork: %v %v", ok, err)
	}
	populateBlocks(t, j, 6, 7)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = Open(disabled)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.Reset(); err != nil {
		t.Fatal(err)
	}
	if names, err := os.ReadDir(filepath.Join(cfg.Dir, "calltrace")); err != nil || len(names) != 0 {
		t.Fatalf("dormant files after reset: %v %v", names, err)
	}
}

func TestTruncateStagesBothStreamsAndDegradesTipErrors(t *testing.T) {
	failCopy := true
	fs := &faultInjectFS{inner: newMemFS(), failWrite: func(p string, _ int64) error {
		if failCopy && strings.HasSuffix(p, ".cjrn.cowtmp") || strings.HasSuffix(p, ".ctip") {
			return errors.New("injected write failure")
		}
		return nil
	}}
	cfg := Config{Dir: "/test", StateEnabled: true, CallTracesEnabled: true, LiveTipStateLimits: StateSealLimits{MaxBlocks: 4}, CallTraceEpochBlocks: 4, CallTraceTipChunkBlocks: 2}
	j, err := openWithFS(cfg, fs)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	populateBlocks(t, j, 1, 9)
	if err := j.TruncateTo(2); err == nil {
		t.Fatal("ignored CoW fault")
	}
	if j.state.lastBlock != 9 || j.callTrace.lastBlock != 9 {
		t.Fatal("partially rewound")
	}
	if err := j.Recover(9, 0, 0); err != nil {
		t.Fatal(err)
	}
	failCopy = false
	if err := j.TruncateTo(2); err != nil {
		t.Fatal(err)
	}
	if j.state.lastBlock != 2 || j.callTrace.lastBlock != 2 {
		t.Fatal("tip error stranded watermark")
	}
	populateBlocks(t, j, 3, 4)
}

type brokenRollbackFile struct {
	extentFile
	failure error
}

func (f brokenRollbackFile) Truncate(int64) error { return f.failure }
func TestAppendLatchesCheckpointRollbackFailure(t *testing.T) {
	inject := false
	fs := &faultInjectFS{inner: newMemFS(), failWrite: func(p string, _ int64) error {
		if inject && strings.HasSuffix(p, ".cjrn") {
			return errors.New("trace write")
		}
		return nil
	}}
	j, err := openWithFS(Config{Dir: "/test", StateEnabled: true, CallTracesEnabled: true}, fs)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	populateBlocks(t, j, 1, 1)
	fail := errors.New("state rollback")
	j.state.active.file = brokenRollbackFile{j.state.active.file, fail}
	inject = true
	b := []FlushedBlockFrames{{BlockNum: 2, StateFrame: makeStateFrame(t, 2, 21, 22, nil), CallTraceFrame: makeCallTraceFrame(t, 2, 21, 2, 0, nil)}}
	if err := j.AppendBlockFrames(b); !errors.Is(err, fail) {
		t.Fatalf("rollback failure lost: %v", err)
	}
	inject = false
	if err := j.AppendBlockFrames(b); !errors.Is(err, fail) {
		t.Fatalf("latch lost: %v", err)
	}
	if err := j.Reset(); err != nil {
		t.Fatal(err)
	}
	populateBlocks(t, j, 1, 1)
}

func TestRetiredCoWDoesNotResurrectAfterColdReclaim(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), StateEnabled: true, CallTracesEnabled: true, LiveTipStateLimits: StateSealLimits{MaxBlocks: 4}, CallTraceEpochBlocks: 5, MaxOpenSealedFDs: 1}
	j, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	populateBlocks(t, j, 1, 8)
	v, rv := j.PinStateView(8)
	defer rv()
	cv, rc := j.PinCallTraceView(8)
	defer rc()
	if err := j.TruncateTo(2); err != nil {
		t.Fatal(err)
	}
	populateBlocks(t, j, 3, 6)
	if n, _, err := j.ReclaimStateUpTo(4); err != nil || n != 1 {
		t.Fatalf("state reclaim %d %v", n, err)
	}
	if n, _, err := j.ReclaimCallTraceUpTo(4); err != nil || n != 1 {
		t.Fatalf("trace reclaim %d %v", n, err)
	}
	crash := cfg
	crash.Dir = t.TempDir()
	for _, sub := range []string{"state", "calltrace"} {
		if err := os.CopyFS(filepath.Join(crash.Dir, sub), os.DirFS(filepath.Join(cfg.Dir, sub))); err != nil {
			t.Fatal(err)
		}
	}
	recovered, err := Open(crash)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if err := recovered.Recover(6, 4, 4); err != nil {
		t.Fatal(err)
	}
	if recovered.state.extents[0].fromBlock != 5 || recovered.callTrace.extents[0].fromBlock != 5 {
		t.Fatal("superseded predecessor reappeared")
	}
	if err := j.Reset(); err != nil {
		t.Fatal(err)
	}
	if _, _, ok, err := cv.ReadBlock(8); err != nil || !ok {
		t.Fatalf("old trace: %v %v", ok, err)
	}
	if err := v.IterateBlockChanges(1, func(*rawdb.StateDomainChange) (bool, error) { return true, nil }); err != nil {
		t.Fatal(err)
	}
}

func TestRejectAmbiguousCallTraceReplacement(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), CallTracesEnabled: true}
	j, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	populateBlocks(t, j, 1, 4)
	predecessor := j.callTrace.active.path
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(predecessor)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cfg.Dir, "calltrace", callTraceExtentFileName(0, 2))
	b[0] ^= 1
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	j, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if err := j.Recover(2, 0, 0); !errors.Is(err, ErrCorruptHeader) {
		t.Fatalf("resurrected old fork: %v", err)
	}
}

func TestReadOnlyRejectsInteriorStateCorruption(t *testing.T) {
	for _, delta := range []int64{0, StateFrameHeaderSize} {
		cfg := Config{Dir: t.TempDir(), StateEnabled: true}
		j, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		populateBlocks(t, j, 1, 3)
		e := j.state.active
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		corruptByteAt(t, e.path, int64(e.blockDir[1].FrameOff)+delta)
		if _, err := OpenReadOnlyStateJournalIndex(cfg.Dir); err == nil {
			t.Fatal("index swallowed interior corruption")
		}
		if _, _, err := ReadStateTxRangeReadOnly(cfg.Dir, 3); err == nil {
			t.Fatal("range lookup swallowed interior corruption")
		}
	}
}

func TestJournalOffsetOverflowAndBlockDirectoryLimit(t *testing.T) {
	cf := makeCallTraceFrame(t, 1, 1, 2, 0, nil)
	binary.BigEndian.PutUint64(cf[48:], math.MaxUint64)
	binary.BigEndian.PutUint32(cf[76:], crc32.Checksum(cf[:76], castagnoliTable))
	if _, err := DecodeCallTraceFrameHeader(cf); !errors.Is(err, ErrCorruptFrame) {
		t.Fatal("transaction end wrapped")
	}
	raw, crc := EncodeBlockDir([]BlockMeta{{FrameOff: math.MaxUint64, FrameLen: 80}})
	if _, err := DecodeBlockDir(raw, 1, crc); !errors.Is(err, ErrCorruptBlockDir) {
		t.Fatal("offset wrapped")
	}
	if err := copyExtentPrefixBytes(nil, nil, [ExtentHeaderSize]byte{}, math.MaxUint64); !errors.Is(err, ErrCorruptFrame) {
		t.Fatal("copy narrowed offset")
	}
	if _, err := IterateStateFrameRows(math.MaxUint64, makeStateFrame(t, 1, 1, 2, nil), true, nil); !errors.Is(err, ErrCorruptFrame) {
		t.Fatal("row offset wrapped")
	}
	s := new(stateStream)
	e := &stateExtent{writtenBlockDir: make([]BlockMeta, MaxBlockDirCount)}
	limits := StateSealLimits{MaxBlocks: math.MaxUint64}
	if !s.reachedSealLimits(e, limits) || !s.wouldExceedSealLimits(e, StateFrameHeader{}, 0, 0, limits) {
		t.Fatal("custom limit bypasses directory cap")
	}
}

func TestSealedFDConcurrentMissesAndResetPinnedReaders(t *testing.T) {
	cfg := Config{Dir: t.TempDir(), StateEnabled: true, LiveTipStateLimits: StateSealLimits{MaxBlocks: 1}, MaxOpenSealedFDs: 2, MaxSealedIndexBytes: 1}
	j, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	populateBlocks(t, j, 1, 10)
	for _, e := range j.state.extents {
		if !e.sealedIdxTooLg.Load() || e.sealedIdxPtr.Load() != nil {
			t.Fatal("promoted oversized index")
		}
	}
	v, release := j.PinStateView(10)
	defer release()
	if _, _, err := j.ReclaimStateUpTo(8); err != nil {
		t.Fatal(err)
	}
	if err := j.Reset(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for n := uint64(1); n <= 10; n++ {
		wg.Go(func() {
			for range 8 {
				if err := v.IterateBlockChanges(n, func(*rawdb.StateDomainChange) (bool, error) { return true, nil }); err != nil {
					t.Error(err)
					return
				}
				if count := j.OpenSealedFDCount(); count > 2 {
					t.Errorf("open descriptors: %d", count)
				}
			}
		})
	}
	wg.Wait()
}

func TestCallTraceReclaimDuringTipRebuild(t *testing.T) {
	j := openTestJournal(t, true, Config{CallTracesEnabled: true, CallTraceEpochBlocks: 8, CallTraceTipChunkBlocks: 4})
	defer j.Close()
	restore := j.PushBulkSyncMode()
	populateBlocks(t, j, 1, 65)
	restore()
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := uint64(1); i <= 40; i++ {
			if _, _, err := j.ReclaimCallTraceUpTo(i); err != nil {
				t.Error(err)
			}
		}
	})
	if err := j.TruncateTo(60); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	populateBlocks(t, j, 61, 61)
}

type failedListing struct{ journalFS }

func (f failedListing) listFiles(string) ([]string, error) { return nil, os.ErrPermission }

func TestJournalResetSurfacesDiscoveryFailure(t *testing.T) {
	j, err := openWithFS(Config{Dir: "/test", StateEnabled: true, CallTracesEnabled: true}, failedListing{newMemFS()})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if err := j.Reset(); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("ignored failed directory sweep: %v", err)
	}
}
