package blockbuffer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func makeTestLayerHistory(t *testing.T, blockNum uint64, owner tcommon.Address, prevVal []byte, ctAddr tcommon.AccountID) *LayerHistoryData {
	t.Helper()
	blockHash := tcommon.Hash{byte(blockNum >> 8), byte(blockNum), 0xAB}
	beginTx := (blockNum-1)*2 + 1
	endTx := beginTx + 1
	tr := &rawdb.StateTxRange{
		BlockNum:   blockNum,
		BlockHash:  blockHash,
		BeginTxNum: beginTx,
		EndTxNum:   endTx,
	}
	var keyBuf [8]byte
	binary.BigEndian.PutUint64(keyBuf[:], blockNum%3)
	ch1 := &rawdb.StateDomainChange{
		BlockNum:   blockNum,
		TxNum:      beginTx,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        append([]byte("slot/"), keyBuf[:]...),
		PrevExists: len(prevVal) > 0,
		Prev:       append([]byte(nil), prevVal...),
	}
	ch2 := &rawdb.StateDomainChange{
		BlockNum:   blockNum,
		TxNum:      endTx,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      owner,
		Generation: 0,
		Domain:     kvdomains.AccountFrozenV2Aux,
		Key:        []byte{byte(blockNum % 2)},
		PrevExists: true,
		Prev:       []byte{byte(blockNum)},
	}
	stateFrame, err := archivejournal.EncodeStateBlockFrame(tr, []*rawdb.StateDomainChange{ch1, ch2})
	if err != nil {
		t.Fatalf("EncodeStateBlockFrame(%d): %v", blockNum, err)
	}
	ctRec := &rawdb.CallTraceBlockRecord{
		BlockNum: blockNum,
		TxCount:  2,
		Entries: rawdb.NormalizeCallTraceBlockEntries([]rawdb.CallTraceBlockEntry{
			{Addr: ctAddr, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
			{Addr: ctAddr, TxIndex: 1, Role: rawdb.CallTraceRoleTo | rawdb.CallTraceRoleCreate},
		}),
	}
	ctFrame, err := archivejournal.EncodeNormalizedCallTraceBlockFrame(ctRec, blockHash, beginTx)
	if err != nil {
		t.Fatalf("EncodeNormalizedCallTraceBlockFrame(%d): %v", blockNum, err)
	}
	return &LayerHistoryData{
		BlockNum:         blockNum,
		BlockHash:        blockHash,
		BeginTxNum:       beginTx,
		EndTxNum:         endTx,
		StateFrame:       stateFrame,
		CallTraceFrame:   ctFrame,
		CallTraceBeginTx: beginTx,
		CallTraceRec:     ctRec,
		StateRowCount:    2,
		CallTraceCount:   uint32(len(ctRec.Entries)),
		LogicalPrevBytes: uint64(len(ch1.Prev) + len(ch2.Prev)),
	}
}

type hookBatch struct {
	ethdb.Batch
	onWrite func() error
}

func (b *hookBatch) Write() error {
	if b.onWrite != nil {
		if err := b.onWrite(); err != nil {
			return err
		}
	}
	return b.Batch.Write()
}

type hookKVStore struct {
	ethdb.KeyValueStore
	onBatchWrite func() error
}

func (s *hookKVStore) NewBatch() ethdb.Batch {
	return &hookBatch{Batch: s.KeyValueStore.NewBatch(), onWrite: s.onBatchWrite}
}

func (s *hookKVStore) NewBatchWithSize(size int) ethdb.Batch {
	return &hookBatch{Batch: s.KeyValueStore.NewBatchWithSize(size), onWrite: s.onBatchWrite}
}

func stateExtentTotalSize(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "state"))
	if err != nil {
		t.Fatalf("ReadDir(state): %v", err)
	}
	var total int64
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".sjrn" {
			continue
		}
		info, err := e.Info()
		if err != nil {
			t.Fatalf("stat %s: %v", e.Name(), err)
		}
		total += info.Size()
	}
	return total
}

func TestBufferFlushUpToDurabilityOrderAndFailureInjection(t *testing.T) {
	journalDir := t.TempDir()
	journal, err := archivejournal.Open(archivejournal.Config{
		Dir:               journalDir,
		StateEnabled:      true,
		CallTracesEnabled: true,
	})
	if err != nil {
		t.Fatalf("archivejournal.Open: %v", err)
	}
	defer func() { _ = journal.Close() }()

	mem := rawdb.NewMemoryDatabase()
	var (
		batchWrites     atomic.Int64
		failNextBatch   atomic.Bool
		sawSyncedBefore atomic.Bool
		sawUnpublished  atomic.Bool
		onFlushEvents   []uint64
		eventsMu        sync.Mutex
	)
	store := &hookKVStore{
		KeyValueStore: mem,
		onBatchWrite: func() error {
			n := batchWrites.Add(1)
			// At the exact moment chaindata batch.Write() starts, the journal
			// MUST already have durably synced the frames to disk, MUST NOT
			// have published them to readers yet, and OnSolidifiedFlushed MUST
			// NOT have fired yet.
			if stateExtentTotalSize(t, journalDir) > archivejournal.ExtentHeaderSize {
				sawSyncedBefore.Store(true)
			}
			sv, rel := journal.PinStateView(100)
			_, jt, hasJ := sv.Bounds()
			rel()
			if n == 1 && !hasJ {
				sawUnpublished.Store(true)
			}
			if n == 2 && hasJ && jt == 2 {
				sawUnpublished.Store(true)
			}
			if failNextBatch.Load() {
				return errors.New("injected chaindata batch write failure")
			}
			return nil
		},
	}

	buf := New(store)
	buf.SetArchiveJournal(journal)
	buf.SetOnSolidifiedFlushed(func(flushedUpTo uint64) {
		eventsMu.Lock()
		onFlushEvents = append(onFlushEvents, flushedUpTo)
		eventsMu.Unlock()
	})

	owner := tcommon.Address{0x41, 0x11}
	ctAddr := owner.AccountID()

	commitLayer := func(num uint64) {
		lh := makeTestLayerHistory(t, num, owner, []byte{byte(num)}, ctAddr)
		buf.BeginBlock(lh.BlockHash, num)
		if err := buf.Put([]byte{0x01, byte(num)}, []byte{byte(num)}); err != nil {
			t.Fatalf("Put(%d): %v", num, err)
		}
		if err := buf.SetActiveHistoryData(lh); err != nil {
			t.Fatalf("SetActiveHistoryData(%d): %v", num, err)
		}
		buf.CommitBlock()
	}

	commitLayer(1)
	commitLayer(2)
	commitLayer(3)

	// 1. Normal FlushUpTo(2): verifies Append -> Sync -> batch.Write -> PublishAppended -> dropFlushedPrefix -> OnSolidifiedFlushed.
	if err := buf.FlushUpTo(2, store); err != nil {
		t.Fatalf("FlushUpTo(2): %v", err)
	}
	if !sawSyncedBefore.Load() {
		t.Fatal("expected ArchiveJournal extent bytes on disk BEFORE chaindata batch.Write()")
	}
	if !sawUnpublished.Load() {
		t.Fatal("expected ArchiveJournal frames NOT yet published during chaindata batch.Write()")
	}
	sv, rel := journal.PinStateView(10)
	jf, jt, ok := sv.Bounds()
	rel()
	if !ok || jf != 1 || jt != 2 {
		t.Fatalf("journal StateView bounds after FlushUpTo(2) = [%d,%d] ok=%v, want [1,2] true", jf, jt, ok)
	}
	if _, ok := buf.LayerHistoryByBlock(2); ok {
		t.Fatal("flushed block 2 should have been dropped from blockbuffer")
	}
	if _, ok := buf.LayerHistoryByBlock(3); !ok {
		t.Fatal("unsolidified block 3 should remain in blockbuffer")
	}
	eventsMu.Lock()
	if len(onFlushEvents) != 1 || onFlushEvents[0] != 2 {
		t.Fatalf("OnSolidifiedFlushed events = %v, want [2]", onFlushEvents)
	}
	eventsMu.Unlock()

	// 2. Inject chaindata batch.Write() failure on FlushUpTo(3):
	//    Journal synced block 3 to disk, batch.Write() failed -> PublishAppended
	//    MUST NOT have run, block 3 stays in buffer, and OnSolidifiedFlushed MUST NOT fire!
	sawUnpublished.Store(false)
	failNextBatch.Store(true)
	if err := buf.FlushUpTo(3, store); err == nil {
		t.Fatal("expected FlushUpTo(3) to fail on injected batch write error")
	}
	if !sawUnpublished.Load() {
		t.Fatal("expected block 3 unpublished during failed batch.Write()")
	}
	sv, rel = journal.PinStateView(10)
	_, jt, _ = sv.Bounds()
	rel()
	if jt != 2 {
		t.Fatalf("journal StateView maxBlock after failed batch.Write = %d, want 2 (unpublished)", jt)
	}
	if _, ok := buf.LayerHistoryByBlock(3); !ok {
		t.Fatal("failed block 3 must remain in blockbuffer")
	}
	eventsMu.Lock()
	if len(onFlushEvents) != 1 {
		t.Fatalf("OnSolidifiedFlushed fired on failed flush: %v", onFlushEvents)
	}
	eventsMu.Unlock()

	// 3. Simulate crash recovery at durableHead = 2: Journal.Recover truncates
	//    the synced-but-uncommitted block 3 tail cleanly, and subsequent
	//    re-append of block 3 succeeds without ErrNonMonotonicBlock.
	if err := journal.Recover(2, 0, 0); err != nil {
		t.Fatalf("journal.Recover(2, 0, 0): %v", err)
	}
	failNextBatch.Store(false)
	if err := buf.FlushUpTo(3, store); err != nil {
		t.Fatalf("retry FlushUpTo(3) after Recover: %v", err)
	}
	sv, rel = journal.PinStateView(10)
	jf, jt, ok = sv.Bounds()
	rel()
	if !ok || jf != 1 || jt != 3 {
		t.Fatalf("journal StateView bounds after recovery retry = [%d,%d] ok=%v, want [1,3] true", jf, jt, ok)
	}
	eventsMu.Lock()
	if len(onFlushEvents) != 2 || onFlushEvents[1] != 3 {
		t.Fatalf("OnSolidifiedFlushed events after retry = %v, want [2 3]", onFlushEvents)
	}
	eventsMu.Unlock()
}

func TestBufferFlushPartialFailureDropsFlushedPrefix(t *testing.T) {
	journal, err := archivejournal.OpenMemory(archivejournal.Config{
		StateEnabled:      true,
		CallTracesEnabled: true,
	})
	if err != nil {
		t.Fatalf("archivejournal.OpenMemory: %v", err)
	}
	defer func() { _ = journal.Close() }()

	mem := rawdb.NewMemoryDatabase()
	var writes atomic.Int64
	store := &hookKVStore{
		KeyValueStore: mem,
		onBatchWrite: func() error {
			if writes.Add(1) == 2 {
				return errors.New("fail layer 2")
			}
			return nil
		},
	}

	buf := New(store)
	buf.SetArchiveJournal(journal)
	owner := tcommon.Address{0x41, 0x22}
	for num := uint64(1); num <= 3; num++ {
		lh := makeTestLayerHistory(t, num, owner, []byte{byte(num)}, owner.AccountID())
		buf.BeginBlock(lh.BlockHash, num)
		_ = buf.Put([]byte{0x02, byte(num)}, []byte{byte(num)})
		if err := buf.SetActiveHistoryData(lh); err != nil {
			t.Fatalf("SetActiveHistoryData(%d): %v", num, err)
		}
		buf.CommitBlock()
	}

	if err := buf.Flush(store); err == nil {
		t.Fatal("expected Buffer.Flush to fail on layer 2")
	}
	// Layer 1 was already written & published; it MUST have been dropped from b.layers.
	if _, ok := buf.LayerHistoryByBlock(1); ok {
		t.Fatal("layer 1 should have been dropped after partial Buffer.Flush")
	}
	if _, ok := buf.LayerHistoryByBlock(2); !ok {
		t.Fatal("layer 2 should remain in buffer after failed flush")
	}
	if _, ok := buf.LayerHistoryByBlock(3); !ok {
		t.Fatal("layer 3 should remain in buffer after failed flush")
	}
	// Recover to durable block 1, then retry Buffer.Flush: layers 2..3 succeed cleanly.
	if err := journal.Recover(1, 0, 0); err != nil {
		t.Fatalf("journal.Recover(1, 0, 0): %v", err)
	}
	if err := buf.Flush(store); err != nil {
		t.Fatalf("retry Buffer.Flush: %v", err)
	}
	sv, rel := journal.PinStateView(10)
	jf, jt, ok := sv.Bounds()
	rel()
	if !ok || jf != 1 || jt != 3 {
		t.Fatalf("journal StateView bounds after retry Flush = [%d,%d] ok=%v, want [1,3] true", jf, jt, ok)
	}
}

func TestHotHistoryViewAndCallTraceSnapshotZeroGapUnderConcurrentFlush(t *testing.T) {
	journal, err := archivejournal.OpenMemory(archivejournal.Config{
		StateEnabled:      true,
		CallTracesEnabled: true,
		BulkStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           8,
			MaxTxNums:           1024,
			MaxLogicalPrevBytes: 1 << 20,
			MaxRecords:          1024,
			MaxFileBytes:        1 << 20,
		},
		CallTraceEpochBlocks:    16,
		CallTraceTipChunkBlocks: 4,
	})
	if err != nil {
		t.Fatalf("archivejournal.OpenMemory: %v", err)
	}
	defer func() { _ = journal.Close() }()

	mem := rawdb.NewMemoryDatabase()
	buf := New(mem)
	buf.SetArchiveJournal(journal)

	owner := tcommon.Address{0x41, 0x33}
	ctAddr := owner.AccountID()

	const totalBlocks = 64
	var publishedHead atomic.Uint64
	stopReaders := make(chan struct{})
	errCh := make(chan error, 8)
	var wg sync.WaitGroup

	// Launch concurrent state-history + call-trace readers continuously pinning
	// views while the writer commits layers and flushes solidified prefixes.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				head := publishedHead.Load()
				if head == 0 {
					continue
				}
				snap, pinnedHead, err := buf.NewCommittedReadViewThroughDynamic(func() (uint64, bool) {
					h := publishedHead.Load()
					return h, h > 0
				})
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				hv := snap.HotHistory()
				if hv == nil {
					_ = snap.Close()
					select {
					case errCh <- errors.New("nil HotHistory on snapshot with ArchiveJournal"):
					default:
					}
					return
				}
				// Every block in [1, pinnedHead] MUST be visible with ZERO gap.
				for b := uint64(1); b <= pinnedHead; b++ {
					tr, ok, err := hv.ReadStateTxRange(b)
					if err != nil || !ok || tr == nil || tr.BlockNum != b {
						_ = snap.Close()
						select {
						case errCh <- errors.New("visibility gap in HotHistoryView ReadStateTxRange"):
						default:
						}
						return
					}
				}
				// Verify FirstChangeByKey from block 1 -> pinnedHead finds block 2's change when pinnedHead >= 2.
				if pinnedHead >= 2 {
					var keyBuf [8]byte
					binary.BigEndian.PutUint64(keyBuf[:], 2%3)
					ch, err := hv.FirstChangeByKey(ctx, 1, pinnedHead, 2, pinnedHead*2, rawdb.StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, append([]byte("slot/"), keyBuf[:]...))
					if err != nil || ch == nil || ch.BlockNum != 2 || !bytes.Equal(ch.Prev, []byte{2}) {
						_ = snap.Close()
						select {
						case errCh <- errors.New("unexpected FirstChangeByKey result across concurrent flush"):
						default:
						}
						return
					}
				}
				_ = snap.Close()

				// Also pin CallTraceBufferSnapshot and verify zero gap & exact hit count.
				ctSnap, relCT := buf.PinCallTraceSnapshot(pinnedHead)
				cf, ct, hasCT := ctSnap.Bounds()
				if !hasCT || cf != 1 || ct != pinnedHead {
					relCT()
					select {
					case errCh <- errors.New("visibility gap in CallTraceBufferSnapshot bounds"):
					default:
					}
					return
				}
				var hits int
				iterErr := ctSnap.IterateAddressCallTraces(ctx, ctAddr, 1, pinnedHead, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
					hits++
					return true, nil
				})
				relCT()
				if iterErr != nil || hits != int(pinnedHead*2) {
					select {
					case errCh <- errors.New("calltrace hit mismatch across concurrent flush"):
					default:
					}
					return
				}
			}
		}()
	}

	for num := uint64(1); num <= totalBlocks; num++ {
		lh := makeTestLayerHistory(t, num, owner, []byte{byte(num)}, ctAddr)
		buf.BeginBlock(lh.BlockHash, num)
		if err := buf.Put([]byte{0x03, byte(num)}, []byte{byte(num)}); err != nil {
			t.Fatalf("Put(%d): %v", num, err)
		}
		if err := buf.SetActiveHistoryData(lh); err != nil {
			t.Fatalf("SetActiveHistoryData(%d): %v", num, err)
		}
		buf.CommitBlock()
		publishedHead.Store(num)
		if num%5 == 0 {
			if err := buf.FlushUpTo(num-2, mem); err != nil {
				t.Fatalf("FlushUpTo(%d): %v", num-2, err)
			}
		}
	}
	if err := buf.FlushUpTo(totalBlocks, mem); err != nil {
		t.Fatalf("final FlushUpTo(%d): %v", totalBlocks, err)
	}

	close(stopReaders)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatalf("concurrent reader failure: %v", err)
	default:
	}
}

func TestLayerHistoryDataLazyDecodeAndByteCharge(t *testing.T) {
	journal, err := archivejournal.OpenMemory(archivejournal.Config{
		StateEnabled:      true,
		CallTracesEnabled: true,
	})
	if err != nil {
		t.Fatalf("archivejournal.OpenMemory: %v", err)
	}
	defer func() { _ = journal.Close() }()

	mem := rawdb.NewMemoryDatabase()
	buf := New(mem)
	buf.SetArchiveJournal(journal)

	owner := tcommon.Address{0x41, 0x44}
	ctAddr := owner.AccountID()

	for num := uint64(1); num <= 6; num++ {
		lh := makeTestLayerHistory(t, num, owner, []byte{byte(num), 0xEE}, ctAddr)
		buf.BeginBlock(lh.BlockHash, num)
		if err := buf.SetActiveHistoryData(lh); err != nil {
			t.Fatalf("SetActiveHistoryData(%d): %v", num, err)
		}
		buf.CommitBlock()
	}
	if buf.BufferedLayersBytes() <= 0 {
		t.Fatalf("expected positive CommittedBytes accounting for LayerHistoryData, got %d", buf.BufferedLayersBytes())
	}

	hv, rel := buf.NewHotHistoryView(6)
	defer rel()
	ctx := context.Background()

	// Prefix scan across all unsolidified buffer layers.
	pref, err := hv.FirstChangesByPrefix(ctx, 1, 6, 2, 12, owner, 0, kvdomains.ContractStorage, []byte("slot/"), nil)
	if err != nil {
		t.Fatalf("FirstChangesByPrefix: %v", err)
	}
	if len(pref) != 3 {
		t.Fatalf("FirstChangesByPrefix len = %d, want 3 distinct slots", len(pref))
	}

	// Multi-domain scan across Storage + AccountFrozenV2.
	doms, err := hv.FirstChangesByDomains(ctx, 1, 6, 2, 12, owner, 0, []kvdomains.KVDomain{kvdomains.ContractStorage, kvdomains.AccountFrozenV2Aux}, nil)
	if err != nil {
		t.Fatalf("FirstChangesByDomains: %v", err)
	}
	if len(doms[kvdomains.ContractStorage]) != 3 || len(doms[kvdomains.AccountFrozenV2Aux]) != 2 {
		t.Fatalf("FirstChangesByDomains counts = storage:%d frozen:%d, want 3/2", len(doms[kvdomains.ContractStorage]), len(doms[kvdomains.AccountFrozenV2Aux]))
	}

	// CallTrace asc + desc + roleFilter + cursor over unsolidified buffer layers.
	ctSnap, relCT := buf.PinCallTraceSnapshot(6)
	defer relCT()
	var ascHits []rawdb.CallTraceHit
	if err := ctSnap.IterateAddressCallTraces(ctx, ctAddr, 1, 6, rawdb.CallTraceRoleCreate, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		ascHits = append(ascHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateAddressCallTraces asc: %v", err)
	}
	if len(ascHits) != 6 {
		t.Fatalf("asc CallTraceRoleCreate hits = %d, want 6", len(ascHits))
	}
	var descHits []rawdb.CallTraceHit
	if err := ctSnap.IterateAddressCallTraces(ctx, ctAddr, 1, 6, rawdb.CallTraceRoleCreate, true, ascHits[4].TxNum, true, func(h rawdb.CallTraceHit) (bool, error) {
		descHits = append(descHits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateAddressCallTraces desc cursor: %v", err)
	}
	if len(descHits) != 4 || descHits[0].TxNum != ascHits[3].TxNum || descHits[3].TxNum != ascHits[0].TxNum {
		t.Fatalf("desc cursor hits = %+v, want strictly descending below %d", descHits, ascHits[4].TxNum)
	}
}

type nonBatchFailWriter struct {
	ethdb.KeyValueReader
	put func([]byte, []byte) error
	del func([]byte) error
}

func (w *nonBatchFailWriter) Put(k, v []byte) error { return w.put(k, v) }
func (w *nonBatchFailWriter) Delete(k []byte) error { return w.del(k) }

// TestBlockBufferFlushTransientWriteErrorRollsBackUnpublishedJournal verifies
// DeepSeek P2-3 / MiniMax P2-3 / Kimi P2-4: if chaindata batch.Write() or
// non-batcher Put() fails after journal.AppendBlockFrames + journal.Sync(),
// blockbuffer calls journal.RollbackUnpublished() so a subsequent retry never
// fails with archivejournal.ErrNonMonotonicBlock.
func TestBlockBufferFlushTransientWriteErrorRollsBackUnpublishedJournal(t *testing.T) {
	owner := tcommon.Address{0x41, 0x77}
	ctAddr := owner.AccountID()

	t.Run("batcher_FlushUpTo", func(t *testing.T) {
		jDir := t.TempDir()
		journal, err := archivejournal.Open(archivejournal.Config{
			Dir:               jDir,
			StateEnabled:      true,
			CallTracesEnabled: true,
		})
		if err != nil {
			t.Fatalf("open journal: %v", err)
		}
		defer journal.Close()

		base := rawdb.NewMemoryDatabase()
		defer base.Close()
		var failNext atomic.Bool
		injected := errors.New("transient chaindata batch write error")
		store := &hookKVStore{
			KeyValueStore: base,
			onBatchWrite: func() error {
				if failNext.Swap(false) {
					return injected
				}
				return nil
			},
		}

		buf := New(store)
		buf.SetArchiveJournal(journal)

		// Block 1 flushes cleanly.
		lh1 := makeTestLayerHistory(t, 1, owner, []byte("v1"), ctAddr)
		buf.BeginBlock(lh1.BlockHash, 1)
		_ = buf.Put([]byte("k1"), []byte("v1"))
		if err := buf.SetActiveHistoryData(lh1); err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()
		if err := buf.FlushUpTo(1, store); err != nil {
			t.Fatalf("FlushUpTo(1): %v", err)
		}

		// Block 2 encounters a transient chaindata batch.Write() failure AFTER
		// journal.AppendBlockFrames + journal.Sync() succeeded.
		lh2 := makeTestLayerHistory(t, 2, owner, []byte("v2"), ctAddr)
		buf.BeginBlock(lh2.BlockHash, 2)
		_ = buf.Put([]byte("k2"), []byte("v2"))
		if err := buf.SetActiveHistoryData(lh2); err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()

		failNext.Store(true)
		if err := buf.FlushUpTo(2, store); !errors.Is(err, injected) {
			t.Fatalf("FlushUpTo(2) under fault = %v, want %v", err, injected)
		}

		// Retry after fault clears: MUST succeed with zero ErrNonMonotonicBlock!
		if err := buf.FlushUpTo(2, store); err != nil {
			t.Fatalf("FlushUpTo(2) retry after RollbackUnpublished failed: %v", err)
		}

		sv, rel := journal.PinStateView(2)
		defer rel()
		from, to, ok := sv.Bounds()
		if !ok || from != 1 || to != 2 {
			t.Fatalf("journal state bounds after retry = (%d..%d, %v), want (1..2, true)", from, to, ok)
		}
		cv, relCT := journal.PinCallTraceView(2)
		defer relCT()
		cFrom, cTo, cOK := cv.Bounds()
		if !cOK || cFrom != 1 || cTo != 2 {
			t.Fatalf("journal calltrace bounds after retry = (%d..%d, %v), want (1..2, true)", cFrom, cTo, cOK)
		}
	})

	t.Run("non_batcher_FlushUpTo_and_Flush", func(t *testing.T) {
		jDir := t.TempDir()
		journal, err := archivejournal.Open(archivejournal.Config{
			Dir:               jDir,
			StateEnabled:      true,
			CallTracesEnabled: true,
		})
		if err != nil {
			t.Fatalf("open journal: %v", err)
		}
		defer journal.Close()

		base := rawdb.NewMemoryDatabase()
		defer base.Close()
		var failNext atomic.Bool
		injected := errors.New("transient non-batch Put error")
		nbWriter := &nonBatchFailWriter{
			KeyValueReader: base,
			put: func(k, v []byte) error {
				if failNext.Swap(false) {
					return injected
				}
				return base.Put(k, v)
			},
			del: base.Delete,
		}

		buf := New(base)
		buf.SetArchiveJournal(journal)

		lh1 := makeTestLayerHistory(t, 1, owner, []byte("nb1"), ctAddr)
		buf.BeginBlock(lh1.BlockHash, 1)
		_ = buf.Put([]byte("nbk1"), []byte("nbv1"))
		if err := buf.SetActiveHistoryData(lh1); err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()

		failNext.Store(true)
		if err := buf.FlushUpTo(1, nbWriter); !errors.Is(err, injected) {
			t.Fatalf("non-batcher FlushUpTo(1) under fault = %v, want %v", err, injected)
		}
		if err := buf.FlushUpTo(1, nbWriter); err != nil {
			t.Fatalf("non-batcher FlushUpTo(1) retry failed: %v", err)
		}

		lh2 := makeTestLayerHistory(t, 2, owner, []byte("nb2"), ctAddr)
		buf.BeginBlock(lh2.BlockHash, 2)
		_ = buf.Put([]byte("nbk2"), []byte("nbv2"))
		if err := buf.SetActiveHistoryData(lh2); err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()

		failNext.Store(true)
		if err := buf.Flush(nbWriter); !errors.Is(err, injected) {
			t.Fatalf("non-batcher Flush(2) under fault = %v, want %v", err, injected)
		}
		if err := buf.Flush(nbWriter); err != nil {
			t.Fatalf("non-batcher Flush(2) retry failed: %v", err)
		}

		sv, rel := journal.PinStateView(2)
		defer rel()
		from, to, ok := sv.Bounds()
		if !ok || from != 1 || to != 2 {
			t.Fatalf("journal state bounds after non-batcher retries = (%d..%d, %v), want (1..2, true)", from, to, ok)
		}
	})
}
