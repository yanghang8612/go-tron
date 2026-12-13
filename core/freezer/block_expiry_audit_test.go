package freezer

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

type countingExpiryChain struct {
	*fakeChain
	rawReads atomic.Int64
}

func (c *countingExpiryChain) ReadBlockRawStrict(number uint64) ([]byte, bool, error) {
	c.rawReads.Add(1)
	return c.fakeChain.ReadBlockRawStrict(number)
}

func plantMultiTxBlock(t testing.TB, chain *fakeChain, n uint64, txsPerBlock int) (tcommon.Hash, [][32]byte) {
	t.Helper()
	var txs []*corepb.Transaction
	if n > 0 {
		txs = make([]*corepb.Transaction, txsPerBlock)
		for i := 0; i < txsPerBlock; i++ {
			txs[i] = &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Timestamp:  int64(n)*3000 + int64(i+1),
					Expiration: int64(n)*3000 + 60000 + int64(i),
				},
			}
		}
	}
	block := coretypes.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(n),
				Timestamp: int64(n) * 3000,
			},
		},
		Transactions: txs,
	})
	rawBody, err := proto.Marshal(block.Proto())
	if err != nil {
		t.Fatalf("marshal block %d: %v", n, err)
	}
	hash := block.Hash()
	txHashes := make([][32]byte, 0, len(block.Transactions()))
	infos := make([]*corepb.TransactionInfo, 0, len(block.Transactions()))
	for _, tx := range block.Transactions() {
		th := tx.Hash()
		txHashes = append(txHashes, th)
		infos = append(infos, &corepb.TransactionInfo{
			Id:             th[:],
			BlockNumber:    int64(n),
			BlockTimeStamp: int64(n) * 3000,
		})
	}
	if err := rawdb.WriteTransactionInfosByBlock(chain.db, n, infos); err != nil {
		t.Fatalf("write tx infos %d: %v", n, err)
	}
	txBlob, err := chain.db.Get(txInfoBlockKVKey(n))
	if err != nil {
		t.Fatalf("read encoded tx infos %d: %v", n, err)
	}
	stateRoot := stateRootBytes(n)

	chain.mu.Lock()
	chain.blockRaw[n] = rawBody
	chain.txInfosRaw[n] = txBlob
	chain.stateRootRaw[n] = stateRoot
	chain.blockHashByNo[n] = hash
	chain.mu.Unlock()

	if err := rawdb.WriteBlock(chain.db, block); err != nil {
		t.Fatalf("write block %d: %v", n, err)
	}
	if err := rawdb.WriteBlockStateRoot(chain.db, hash, tcommon.BytesToHash(stateRoot)); err != nil {
		t.Fatalf("write state root %d: %v", n, err)
	}
	for _, th := range txHashes {
		if err := rawdb.WriteTransactionIndex(chain.db, th[:], n); err != nil {
			t.Fatalf("write tx index %d: %v", n, err)
		}
		if err := rawdb.WriteTransactionInfo(chain.db, th[:], &corepb.TransactionInfo{Id: th[:], BlockNumber: int64(n)}); err != nil {
			t.Fatalf("write legacy ti %d: %v", n, err)
		}
	}
	return hash, txHashes
}

// TestExpireDirectHotSegmentSinglePassSpoolAndFallbacks covers STORAGE-08:
//   - proves 1 ReadBlockRawStrict call per expiring block (not 2) for both
//     in-memory spool and spilled-temp-file spool thresholds;
//   - verifies identical deletion of tx-*, legacy ti-*, bh-*, bsr-* and genesis #0 retention;
//   - verifies zero leftover spool temp files;
//   - verifies spool temp-file failure gracefully falls back to hot-body scan;
//   - verifies crash-retry recovery after StageChainBlockExpiry before AdvanceExpiredV2Range.
func TestExpireDirectHotSegmentSinglePassSpoolAndFallbacks(t *testing.T) {
	runScenario := func(t *testing.T, memLimit int, failTemp bool, wantReads int64) {
		t.Helper()
		origLimit := expiryTxHashSpoolMemBytes
		origCreate := expiryTxHashSpoolCreateTemp
		expiryTxHashSpoolMemBytes = memLimit
		if failTemp {
			expiryTxHashSpoolCreateTemp = func(string, string) (*os.File, error) {
				return nil, errors.New("injected ENOSPC")
			}
		}
		defer func() {
			expiryTxHashSpoolMemBytes = origLimit
			expiryTxHashSpoolCreateTemp = origCreate
		}()

		ancientDir := t.TempDir()
		store, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
		if err != nil {
			t.Fatalf("open freezer: %v", err)
		}
		defer store.Close()

		fc := newFakeChain()
		chain := &countingExpiryChain{fakeChain: fc}
		const segBlocks = uint64(8)
		hashes := make(map[uint64]tcommon.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 16; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 4)
			hashes[n] = h
			txHashes[n] = ths
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(16)

		runner := New(chain, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         true,
			DirectV2:          true,
			V2SegmentBlocks:   segBlocks,
			V2FrameBlocks:     4,
			BlockExpiryWindow: 6, // solid=16 -> expireTarget=10 -> [0,8) expires directly
			Interval:          time.Hour,
		})

		expired, err := runner.expireDirectHotSegment(0, segBlocks)
		if err != nil {
			t.Fatalf("expireDirectHotSegment: %v", err)
		}
		if expired != segBlocks {
			t.Fatalf("expired = %d, want %d", expired, segBlocks)
		}
		if gotReads := chain.rawReads.Load(); gotReads != wantReads {
			t.Fatalf("ReadBlockRawStrict calls = %d, want %d", gotReads, wantReads)
		}

		// Verify genesis #0 retained and blocks [1, segBlocks-1] fully expired.
		hot := rawdb.NewChainDB(fc.db, nil)
		if gen := rawdb.ReadBlock(hot, 0); gen == nil || gen.Hash() != hashes[0] {
			t.Fatalf("genesis #0 missing after expiry")
		}
		for n := uint64(1); n < segBlocks; n++ {
			if rawdb.ReadBlock(hot, n) != nil {
				t.Fatalf("block %d body still present", n)
			}
			if rawdb.ReadBlockNumber(hot, hashes[n]) != nil {
				t.Fatalf("block %d bh- still present", n)
			}
			if rawdb.ReadBlockStateRootRaw(hot, hashes[n]) != nil {
				t.Fatalf("block %d bsr- still present", n)
			}
			for _, th := range txHashes[n] {
				if rawdb.ReadTransactionIndex(hot, th[:]) != nil {
					t.Fatalf("block %d tx- %x still present", n, th)
				}
				if rawdb.ReadTransactionInfo(hot, th[:]) != nil {
					t.Fatalf("block %d legacy ti- %x still present", n, th)
				}
			}
		}
		// Retained boundary block segBlocks must remain intact.
		if rawdb.ReadBlock(hot, segBlocks) == nil {
			t.Fatalf("retained block %d missing", segBlocks)
		}
		for _, th := range txHashes[segBlocks] {
			if rawdb.ReadTransactionIndex(hot, th[:]) == nil {
				t.Fatalf("retained block %d tx- %x deleted", segBlocks, th)
			}
		}

		// No temporary spool files may remain in ancientDir.
		entries, err := os.ReadDir(ancientDir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.Contains(e.Name(), "txspool") {
				t.Fatalf("leaked spool temp file: %s", filepath.Join(ancientDir, e.Name()))
			}
		}
	}

	t.Run("inMemorySpoolSinglePass", func(t *testing.T) {
		// 8 blocks read once each in pass 1 (0 reads in pass 2).
		runScenario(t, 4<<20, false, 8)
	})
	t.Run("spilledFileSpoolSinglePass", func(t *testing.T) {
		// 64B limit = 2 tx hashes -> forces spill across 28 tx hashes; still 1 read/block!
		runScenario(t, 64, false, 8)
	})
	t.Run("spoolFailureFallsBackToHotBodies", func(t *testing.T) {
		// Inject spill failure -> falls back to scanning blocks 1..7 in pass 2 (8 + 7 = 15 reads).
		runScenario(t, 64, true, 15)
	})

	t.Run("crashRetryAfterStagePublish", func(t *testing.T) {
		ancientDir := t.TempDir()
		store, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()

		fc := newFakeChain()
		chain := &countingExpiryChain{fakeChain: fc}
		const segBlocks = uint64(8)
		hashes := make(map[uint64]tcommon.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 16; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 3)
			hashes[n] = h
			txHashes[n] = ths
		}
		// Simulate crash right after StageChainBlockExpiry was persisted to segBlocks
		// before AdvanceExpiredV2Range ran (b-* bodies still present).
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageChainBlockExpiry, segBlocks, hashes[segBlocks]); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(16)

		runner := New(chain, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         true,
			DirectV2:          true,
			V2SegmentBlocks:   segBlocks,
			V2FrameBlocks:     4,
			BlockExpiryWindow: 6,
			Interval:          time.Hour,
		})
		if _, err := runner.OnePass(); err != nil {
			t.Fatalf("crash-retry OnePass: %v", err)
		}
		if store.V2Tail() != segBlocks {
			t.Fatalf("V2Tail after crash retry = %d, want %d", store.V2Tail(), segBlocks)
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < segBlocks; n++ {
			for _, th := range txHashes[n] {
				if rawdb.ReadTransactionIndex(hot, th[:]) != nil {
					t.Fatalf("block %d tx- %x survived crash retry", n, th)
				}
			}
		}
	})
}

type expiryOrderLog struct {
	mu     sync.Mutex
	events []string
}

func (l *expiryOrderLog) record(ev string) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *expiryOrderLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

type orderingExpiryDB struct {
	ethdb.KeyValueStore
	log           *expiryOrderLog
	failSyncAfter int // >0: return syncErr on the Nth SyncKeyValue call after derived deletes start
	syncErr       error
	derivedSeen   atomic.Bool
	postDelSyncs  atomic.Int32
}

type orderingExpiryBatch struct {
	ethdb.Batch
	db         *orderingExpiryDB
	hasDerived bool
}

func (b *orderingExpiryBatch) Delete(key []byte) error {
	if isDerivedExpiryKey(key) {
		b.hasDerived = true
	}
	return b.Batch.Delete(key)
}

func (b *orderingExpiryBatch) Write() error {
	if err := b.Batch.Write(); err != nil {
		return err
	}
	if b.hasDerived {
		b.db.derivedSeen.Store(true)
		b.db.log.record("derived-delete")
	}
	return nil
}

func (b *orderingExpiryBatch) Reset() {
	b.hasDerived = false
	b.Batch.Reset()
}

func isDerivedExpiryKey(key []byte) bool {
	return strings.HasPrefix(string(key), "tx-") ||
		strings.HasPrefix(string(key), "ti-") ||
		strings.HasPrefix(string(key), "bh-") ||
		strings.HasPrefix(string(key), "bsr-")
}

func (db *orderingExpiryDB) NewBatch() ethdb.Batch {
	return &orderingExpiryBatch{Batch: db.KeyValueStore.NewBatch(), db: db}
}

func (db *orderingExpiryDB) NewBatchWithSize(size int) ethdb.Batch {
	return &orderingExpiryBatch{Batch: db.KeyValueStore.NewBatchWithSize(size), db: db}
}

func (db *orderingExpiryDB) Delete(key []byte) error {
	if err := db.KeyValueStore.Delete(key); err != nil {
		return err
	}
	if isDerivedExpiryKey(key) {
		db.derivedSeen.Store(true)
		db.log.record("derived-delete")
	}
	return nil
}

func (db *orderingExpiryDB) SyncKeyValue() error {
	if db.derivedSeen.Load() {
		n := int(db.postDelSyncs.Add(1))
		if db.failSyncAfter > 0 && n == db.failSyncAfter {
			db.log.record("sync-failed")
			return db.syncErr
		}
	}
	db.log.record("sync")
	return nil
}

type orderingExpiryStore struct {
	*rawdbfreezer.Freezer
	log           *expiryOrderLog
	advanceCalled atomic.Int32
}

func (s *orderingExpiryStore) AdvanceExpiredV2Range(from, to uint64) error {
	s.advanceCalled.Add(1)
	s.log.record("advance-v2-range")
	return s.Freezer.AdvanceExpiredV2Range(from, to)
}

// TestExpireDirectHotSegmentDurabilitySyncOrderAndOrphanSpoolCleanup covers
// STORAGE-08 crash safety and orphan temp-file cleanup:
//   - SyncKeyValue MUST succeed AFTER derived hot-artifact deletion and BEFORE
//     AdvanceExpiredV2Range on in-memory spool, spilled spool, and fallback paths;
//   - a SyncKeyValue failure MUST abort BEFORE AdvanceExpiredV2Range so V2Tail
//     stays unchanged and a retry cleanly removes all derived keys without orphans;
//   - orphan .gtron-expiry-txspool-*.tmp files from a prior killed process are
//     cleaned up at the start of expireDirectHotSegment.
func TestExpireDirectHotSegmentDurabilitySyncOrderAndOrphanSpoolCleanup(t *testing.T) {
	setupScenario := func(t *testing.T, memLimit int, failTemp bool, failPostDeleteSync bool) (*Runner, *fakeChain, *orderingExpiryDB, *orderingExpiryStore, *expiryOrderLog, string, map[uint64][][32]byte) {
		t.Helper()
		origLimit := expiryTxHashSpoolMemBytes
		origCreate := expiryTxHashSpoolCreateTemp
		expiryTxHashSpoolMemBytes = memLimit
		if failTemp {
			expiryTxHashSpoolCreateTemp = func(string, string) (*os.File, error) {
				return nil, errors.New("injected ENOSPC")
			}
		}
		t.Cleanup(func() {
			expiryTxHashSpoolMemBytes = origLimit
			expiryTxHashSpoolCreateTemp = origCreate
		})

		ancientDir := t.TempDir()
		rawStore, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
		if err != nil {
			t.Fatalf("open freezer: %v", err)
		}
		t.Cleanup(func() { _ = rawStore.Close() })

		fc := newFakeChain()
		const segBlocks = uint64(8)
		hashes := make(map[uint64]tcommon.Hash)
		txHashes := make(map[uint64][][32]byte)
		for n := uint64(0); n <= 16; n++ {
			h, ths := plantMultiTxBlock(t, fc, n, 4)
			hashes[n] = h
			txHashes[n] = ths
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
			t.Fatal(err)
		}
		fc.setSolidified(16)

		log := &expiryOrderLog{}
		ordDB := &orderingExpiryDB{
			KeyValueStore: fc.db,
			log:           log,
			syncErr:       errors.New("injected post-delete SyncKeyValue failure"),
		}
		if failPostDeleteSync {
			ordDB.failSyncAfter = 1
		}
		fc.db = ordDB
		ordStore := &orderingExpiryStore{Freezer: rawStore, log: log}

		// Plant an orphan spool temp file simulating a prior abrupt crash.
		orphanPath := filepath.Join(ancientDir, expiryTxHashSpoolPrefix+"stale"+expiryTxHashSpoolSuffix)
		if err := os.WriteFile(orphanPath, []byte("stale-spool"), 0o600); err != nil {
			t.Fatalf("plant orphan spool: %v", err)
		}

		runner := New(fc, ordStore, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       16,
			V2Enabled:         true,
			DirectV2:          true,
			V2SegmentBlocks:   segBlocks,
			V2FrameBlocks:     4,
			BlockExpiryWindow: 6,
			Interval:          time.Hour,
		})
		return runner, fc, ordDB, ordStore, log, orphanPath, txHashes
	}

	assertSyncBetweenDerivedDeleteAndAdvance := func(t *testing.T, events []string) {
		t.Helper()
		lastDerived := -1
		advanceIdx := -1
		for i, ev := range events {
			if ev == "derived-delete" && advanceIdx == -1 {
				lastDerived = i
			}
			if ev == "advance-v2-range" && advanceIdx == -1 {
				advanceIdx = i
			}
		}
		if lastDerived == -1 || advanceIdx == -1 {
			t.Fatalf("missing expected events in %v (lastDerived=%d advanceIdx=%d)", events, lastDerived, advanceIdx)
		}
		if lastDerived >= advanceIdx {
			t.Fatalf("derived-delete occurred after advance-v2-range in %v", events)
		}
		foundSync := false
		for i := lastDerived + 1; i < advanceIdx; i++ {
			if events[i] == "sync" {
				foundSync = true
				break
			}
		}
		if !foundSync {
			t.Fatalf("no SyncKeyValue durability barrier between last derived-delete (%d) and advance-v2-range (%d): %v",
				lastDerived, advanceIdx, events)
		}
	}

	for _, tc := range []struct {
		name     string
		memLimit int
		failTemp bool
	}{
		{name: "inMemorySpool", memLimit: 4 << 20, failTemp: false},
		{name: "spilledFileSpool", memLimit: 64, failTemp: false},
		{name: "fallbackHotBodyScan", memLimit: 64, failTemp: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runner, _, _, _, log, orphanPath, _ := setupScenario(t, tc.memLimit, tc.failTemp, false)
			if _, err := runner.expireDirectHotSegment(0, 8); err != nil {
				t.Fatalf("expireDirectHotSegment: %v", err)
			}
			assertSyncBetweenDerivedDeleteAndAdvance(t, log.snapshot())
			if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
				t.Fatalf("orphan spool file %q was not cleaned up: err=%v", orphanPath, err)
			}
		})
	}

	t.Run("syncFailureAbortsBeforeAdvanceV2RangeAndRecovers", func(t *testing.T) {
		runner, fc, ordDB, ordStore, _, orphanPath, txHashes := setupScenario(t, 4<<20, false, true)
		_, err := runner.expireDirectHotSegment(0, 8)
		if err == nil || !strings.Contains(err.Error(), "sync deleted hot block artifacts") {
			t.Fatalf("expireDirectHotSegment err = %v, want sync deleted hot block artifacts error", err)
		}
		if ordStore.advanceCalled.Load() != 0 || ordStore.V2Tail() != 0 {
			t.Fatalf("AdvanceExpiredV2Range must not run when SyncKeyValue fails: calls=%d V2Tail=%d",
				ordStore.advanceCalled.Load(), ordStore.V2Tail())
		}
		if _, statErr := os.Stat(orphanPath); !os.IsNotExist(statErr) {
			t.Fatalf("orphan spool file %q was not cleaned up: err=%v", orphanPath, statErr)
		}

		// Simulate power loss losing the unsynchronized derived-key deletions
		// by restoring tx-* keys while V2Tail is still 0 and hot b-* bodies remain.
		for n := uint64(1); n < 8; n++ {
			for _, th := range txHashes[n] {
				if err := rawdb.WriteTransactionIndex(fc.db, th[:], n); err != nil {
					t.Fatalf("restore tx-%x: %v", th, err)
				}
			}
		}

		// Clear injected sync error and retry via OnePass(): because V2Tail
		// never advanced before sync, recovery re-scans hot bodies, removes
		// every derived key, syncs, and advances V2Tail cleanly.
		ordDB.failSyncAfter = 0
		if _, err := runner.OnePass(); err != nil {
			t.Fatalf("recovery OnePass: %v", err)
		}
		if ordStore.V2Tail() != 8 {
			t.Fatalf("V2Tail after recovery = %d, want 8", ordStore.V2Tail())
		}
		hot := rawdb.NewChainDB(fc.db, nil)
		for n := uint64(1); n < 8; n++ {
			for _, th := range txHashes[n] {
				if rawdb.ReadTransactionIndex(hot, th[:]) != nil {
					t.Fatalf("block %d tx-%x orphaned after recovery", n, th)
				}
			}
		}
	})
}

func BenchmarkExpireDirectHotSegment(b *testing.B) {
	const (
		segBlocks   = uint64(256)
		txsPerBlock = 16
	)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		ancientDir := b.TempDir()
		store, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
		if err != nil {
			b.Fatal(err)
		}
		fc := newFakeChain()
		var lastHash tcommon.Hash
		for n := uint64(0); n <= segBlocks+4; n++ {
			h, _ := plantMultiTxBlock(b, fc, n, txsPerBlock)
			lastHash = h
		}
		if err := rawdb.WriteStageProgressWithHash(fc.db, rawdb.StageFinish, segBlocks+4, lastHash); err != nil {
			b.Fatal(err)
		}
		fc.setSolidified(int64(segBlocks + 4))
		runner := New(fc, store, Config{
			Enabled:           true,
			MarginBlocks:      1,
			BatchBlocks:       segBlocks,
			V2Enabled:         true,
			DirectV2:          true,
			V2SegmentBlocks:   segBlocks,
			V2FrameBlocks:     64,
			BlockExpiryWindow: 2,
			Interval:          time.Hour,
		})
		b.StartTimer()
		if _, err := runner.expireDirectHotSegment(0, segBlocks); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		_ = store.Close()
	}
}
