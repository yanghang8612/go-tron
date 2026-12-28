package archivejournal

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// TestConcurrentAppendSealColdifyReadReclaimRace exercises all concurrent paths
// under -race: writer (Append+Sync+Publish+SealActiveIfNonEmpty), state builder
// (NextSealedStateExtent+Scan+pread+Reclaim), calltrace builder
// (NextSealedCallTraceEpoch+decode+Reclaim), and multiple RPC reader goroutines
// (PinStateView + PinCallTraceView + lock-free Backlog probes).
func TestConcurrentAppendSealColdifyReadReclaimRace(t *testing.T) {
	dir := t.TempDir()
	var syncMode atomic.Bool

	j, err := Open(Config{
		Dir:                     dir,
		StateEnabled:            true,
		CallTracesEnabled:       true,
		BulkStateLimits:         StateSealLimits{MaxBlocks: 8, MaxRecords: 64},
		LiveTipStateLimits:      StateSealLimits{MaxBlocks: 6, MaxRecords: 48},
		LiveTipActiveIndexMax:   64 << 10,
		MaxSealedIndexBytes:     64 << 10,
		CallTraceEpochBlocks:    16,
		CallTraceTipChunkBlocks: 4,
		CallTraceMaxExtentBytes: 1024,
		SyncActive:              syncMode.Load,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer j.Close()

	const totalBlocks = 128
	owners := []byte{0x11, 0x22, 0x33, 0x44}
	var (
		publishedHead atomic.Uint64
		writerDone    atomic.Bool
		errOnce       sync.Once
		firstErr      error
	)
	recordErr := func(e error) {
		if e != nil {
			errOnce.Do(func() { firstErr = e })
		}
	}

	var wg sync.WaitGroup

	// 1. State coldifier goroutine: consumes sealed extents, scans & preads Prev, reclaims.
	wg.Add(1)
	go func() {
		defer wg.Done()
		var lastCold uint64
		for {
			h, ok := j.NextSealedStateExtent()
			if !ok {
				if writerDone.Load() {
					// Drain final active extent if any.
					if h2, ok2, err := j.SealActiveStateIfNonEmpty(); err != nil {
						recordErr(err)
						return
					} else if ok2 {
						h = h2
						ok = true
					} else {
						return
					}
				} else {
					time.Sleep(time.Millisecond)
					continue
				}
			}
			m := h.Meta()
			err := ScanStateExtentFrames(h.NewDataSectionReader(), ExtentHeaderSize, m.DataEndOff, nil,
				func(_ StateFrameHeader, _, _ uint64, _ []byte, prevExists bool, prevOff uint64, prevLen uint32, _ io.Reader) error {
					if prevExists && prevLen > 0 {
						buf := make([]byte, prevLen)
						if _, err := h.ReaderAt().ReadAt(buf, int64(prevOff)); err != nil {
							return err
						}
					}
					return nil
				})
			if err != nil {
				h.Release()
				recordErr(err)
				return
			}
			// Reclaim WHILE handle is still held to exercise deferred unlink!
			if _, _, err := j.ReclaimStateUpTo(m.ToBlock); err != nil {
				h.Release()
				recordErr(err)
				return
			}
			h.Release()
			lastCold = m.ToBlock
			if lastCold >= totalBlocks-1 && writerDone.Load() {
				if _, steps := j.StateJournalBacklog(); steps == 0 {
					return
				}
			}
		}
	}()

	// 2. CallTrace coldifier goroutine: consumes complete 16-block epochs, decodes all frames, reclaims.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			_, handles, ok := j.NextSealedCallTraceEpoch()
			if !ok {
				if writerDone.Load() {
					return
				}
				time.Sleep(time.Millisecond)
				continue
			}
			var maxTo uint64
			for _, h := range handles {
				for _, bm := range h.BlockDir() {
					buf := make([]byte, bm.FrameLen)
					if _, err := h.ReaderAt().ReadAt(buf, int64(bm.FrameOff)); err != nil {
						for _, x := range handles {
							x.Release()
						}
						recordErr(err)
						return
					}
					if _, _, err := DecodeCallTraceBlockFrame(buf, true); err != nil {
						for _, x := range handles {
							x.Release()
						}
						recordErr(err)
						return
					}
				}
				if h.Meta().ToBlock > maxTo {
					maxTo = h.Meta().ToBlock
				}
			}
			// Reclaim while handles are still pinned!
			if _, _, err := j.ReclaimCallTraceUpTo(maxTo); err != nil {
				for _, x := range handles {
					x.Release()
				}
				recordErr(err)
				return
			}
			for _, x := range handles {
				x.Release()
			}
		}
	}()

	// 3. Four concurrent RPC reader goroutines pinning StateView + CallTraceView continuously.
	ctx := context.Background()
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			owner := testAddr(owners[id%len(owners)])
			addrID := owner.AccountID()
			lk := EncodeLogicalKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, []byte("slot-0"))
			for !writerDone.Load() {
				head := publishedHead.Load()
				if head == 0 {
					time.Sleep(time.Millisecond)
					continue
				}
				_, _ = j.StateJournalBacklog()
				_, _ = j.CallTraceJournalBacklog()

				sv, relS := j.PinStateView(head)
				if from, to, ok := sv.Bounds(); ok {
					if _, _, err := sv.ReadStateTxRange(to); err != nil {
						relS()
						recordErr(err)
						return
					}
					if _, err := sv.ReadFirstChangeAfter(ctx, lk, 0, (to+1)*10); err != nil {
						relS()
						recordErr(err)
						return
					}
					if _, err := sv.FirstChangesByPrefix(ctx, from, to, 0, (to+1)*10, owner, 1, kvdomains.ContractStorage, []byte("slot"), nil); err != nil {
						relS()
						recordErr(err)
						return
					}
					if err := sv.IterateBlockChanges(to, func(*rawdb.StateDomainChange) (bool, error) { return true, nil }); err != nil {
						relS()
						recordErr(err)
						return
					}
				}
				relS()

				cv, relC := j.PinCallTraceView(head)
				if from, to, ok := cv.Bounds(); ok {
					if _, _, _, err := cv.ReadBlock(to); err != nil {
						relC()
						recordErr(err)
						return
					}
					if err := cv.IterateAddressCallTraces(ctx, addrID, from, to, 0, id%2 == 1, 0, false, func(rawdb.CallTraceHit) (bool, error) {
						return true, nil
					}); err != nil {
						relC()
						recordErr(err)
						return
					}
				}
				relC()
			}
		}(r)
	}

	// 4. Writer loop (main test goroutine) appending blocks 0..totalBlocks-1.
	for blk := uint64(0); blk < totalBlocks; blk++ {
		// Flip SyncActive midway to exercise both bulk-sync and live-tip index paths concurrently.
		syncMode.Store(blk >= 32 && blk < 80)

		beginTx := blk*10 + 1
		endTx := blk*10 + 4
		o := testAddr(owners[blk%uint64(len(owners))])
		prevVal := bytes.Repeat([]byte{byte(blk)}, 64)
		sf := makeStateFrame(t, blk, beginTx, endTx, []*rawdb.StateDomainChange{
			{TxNum: beginTx, Seq: 0, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: o, PrevExists: true, Prev: prevVal},
			{TxNum: beginTx + 1, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: o, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("slot-0"), PrevExists: true, Prev: prevVal},
			{TxNum: beginTx + 2, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: o, Generation: 1, Domain: kvdomains.ContractStorage, Key: []byte("slot-1"), PrevExists: false},
		})
		cf := makeCallTraceFrame(t, blk, beginTx, 4, blk, []rawdb.CallTraceBlockEntry{
			{Addr: o.AccountID(), TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
			{Addr: testAddr(owners[(blk+1)%uint64(len(owners))]).AccountID(), TxIndex: 1, Role: rawdb.CallTraceRoleTo},
		})
		if err := j.AppendBlockFrames([]FlushedBlockFrames{
			{BlockNum: blk, StateFrame: sf, CallTraceFrame: cf},
		}); err != nil {
			recordErr(err)
			break
		}
		if err := j.Sync(); err != nil {
			recordErr(err)
			break
		}
		if err := j.PublishAppended(); err != nil {
			recordErr(err)
			break
		}
		publishedHead.Store(blk)
	}
	writerDone.Store(true)
	wg.Wait()

	if firstErr != nil {
		t.Fatalf("concurrent stress error: %v", firstErr)
	}
	// After all 128 blocks (8 exact 16-block epochs) were coldified & reclaimed, zero files should remain!
	if b, s := j.StateJournalBacklog(); b != 0 || s != 0 {
		t.Fatalf("expected 0 state backlog after drain, got (%d,%d)", b, s)
	}
	if b, e := j.CallTraceJournalBacklog(); b != 0 || e != 0 {
		t.Fatalf("expected 0 calltrace backlog after drain, got (%d,%d)", b, e)
	}
	sDir, _ := os.ReadDir(filepath.Join(dir, "state"))
	cDir, _ := os.ReadDir(filepath.Join(dir, "calltrace"))
	if len(sDir) != 0 || len(cDir) != 0 {
		t.Fatalf("leaked journal files after full drain: state=%d calltrace=%d", len(sDir), len(cDir))
	}
}
