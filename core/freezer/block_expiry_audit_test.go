package freezer

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
