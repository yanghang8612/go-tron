package freezer

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

func plantBlockWithTx(t *testing.T, chain *fakeChain, n uint64) (tcommon.Hash, [32]byte) {
	t.Helper()
	var txs []*corepb.Transaction
	if n > 0 {
		txs = []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{
				Timestamp:  int64(n)*3000 + 1,
				Expiration: int64(n)*3000 + 60000,
			},
		}}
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
	var infos []*corepb.TransactionInfo
	var txHash [32]byte
	if len(block.Transactions()) > 0 {
		txHash = block.Transactions()[0].Hash()
		infos = []*corepb.TransactionInfo{{
			Id:             txHash[:],
			BlockNumber:    int64(n),
			BlockTimeStamp: int64(n) * 3000,
		}}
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
	owner := tcommon.Address{0x41, byte(n + 1)}
	if err := rawdb.WriteBlockBalanceTrace(chain.db, int64(n), &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Hash:   hash.Bytes(),
			Number: int64(n),
		},
		TransactionBalanceTrace: []*contractpb.TransactionBalanceTrace{{
			Operation: []*contractpb.TransactionBalanceTrace_Operation{{
				Address: owner.Bytes(),
				Amount:  100,
			}},
		}},
	}); err != nil {
		t.Fatalf("write balance trace %d: %v", n, err)
	}
	if err := rawdb.WriteAccountTrace(chain.db, owner.Bytes(), int64(n), int64(n)*100); err != nil {
		t.Fatalf("write account trace %d: %v", n, err)
	}
	if err := rawdb.WriteBlockSignData(chain.db, int64(n), &corepb.PBFTCommitResult{Data: []byte{byte(n)}}); err != nil {
		t.Fatalf("write block sign data %d: %v", n, err)
	}
	if err := rawdb.WriteTreeBlockIndex(chain.db, int64(n), []byte{0xaa, byte(n)}); err != nil {
		t.Fatalf("write tree block index %d: %v", n, err)
	}
	if err := rawdb.WriteMerkleTreeRootByBlock(chain.db, int64(n), []byte{0xbb, byte(n)}); err != nil {
		t.Fatalf("write merkle tree root %d: %v", n, err)
	}
	if len(block.Transactions()) > 0 {
		if err := rawdb.WriteTransactionIndex(chain.db, txHash[:], n); err != nil {
			t.Fatalf("write tx index %d: %v", n, err)
		}
	}
	return hash, txHash
}

func TestRunnerDirectHotBlockExpiryCatchupAndRetainedV2Expiry(t *testing.T) {
	ancientDir := t.TempDir()
	store, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer store.Close()

	chain := newFakeChain()
	hashes := make(map[uint64]tcommon.Hash)
	txHashes := make(map[uint64][32]byte)
	for n := uint64(0); n <= 15; n++ {
		h, txH := plantBlockWithTx(t, chain, n)
		hashes[n] = h
		txHashes[n] = txH
	}
	if err := rawdb.WriteSectionBloom(chain.db, 0, 0, []byte{0x01}); err != nil {
		t.Fatalf("write section bloom: %v", err)
	}
	if err := rawdb.WriteStageProgressWithHash(chain.db, rawdb.StageFinish, 11, hashes[11]); err != nil {
		t.Fatalf("write StageFinish: %v", err)
	}
	chain.setSolidified(11)

	cfg := Config{
		Enabled:           true,
		MarginBlocks:      1,
		BatchBlocks:       16,
		V2Enabled:         true,
		DirectV2:          true,
		V2SegmentBlocks:   4,
		V2FrameBlocks:     2,
		BlockExpiryWindow: 4, // solid=11 -> expireTarget=7, freezeTo=10
		Interval:          time.Hour,
	}

	runner := New(chain, store, cfg)

	// Pass 1: [0, 4) has capExclusive=4 <= expireTarget(7) -> direct hot expiry
	// skips V2 Zstd compression, pins genesis #0 hot, deletes blocks 1..3.
	if _, err := runner.OnePass(); err != nil {
		t.Fatalf("pass 1 OnePass: %v", err)
	}
	if store.V2Tail() != 4 || store.V2Coverage() != 4 {
		t.Fatalf("after pass 1: v2Tail=%d v2Coverage=%d, want 4/4", store.V2Tail(), store.V2Coverage())
	}
	if entries, err := os.ReadDir(filepath.Join(ancientDir, "v2", "bodies")); err == nil && len(entries) != 0 {
		t.Fatalf("direct expiry should skip V2 compression for [0,4), found %d files", len(entries))
	}

	// Genesis #0 MUST remain pinned in hot KV.
	hotChain := rawdb.NewChainDB(chain.db, nil)
	if gen := rawdb.ReadBlock(hotChain, 0); gen == nil || gen.Hash() != hashes[0] {
		t.Fatalf("genesis #0 not pinned hot after expiry: got=%v", gen)
	}
	if num := rawdb.ReadBlockNumber(hotChain, hashes[0]); num == nil || *num != 0 {
		t.Fatalf("genesis bh- lookup missing after expiry: num=%v", num)
	}

	// Expired blocks [1, 3] and their tx/hash/state-root/balance-trace rows must be gone from hot KV.
	for n := uint64(1); n <= 3; n++ {
		if blk := rawdb.ReadBlock(hotChain, n); blk != nil {
			t.Fatalf("expired block %d still present in hot KV", n)
		}
		if num := rawdb.ReadBlockNumber(hotChain, hashes[n]); num != nil {
			t.Fatalf("expired block %d bh- still present in hot KV: %d", n, *num)
		}
		txH := txHashes[n]
		if num := rawdb.ReadTransactionIndex(hotChain, txH[:]); num != nil {
			t.Fatalf("expired block %d tx- index still present in hot KV: %d", n, *num)
		}
		if trace := rawdb.ReadBlockBalanceTrace(chain.db, int64(n)); trace != nil {
			t.Fatalf("expired block %d balance trace still present: %v", n, trace)
		}
		owner := tcommon.Address{0x41, byte(n + 1)}
		if _, ok := rawdb.ReadAccountTrace(chain.db, owner.Bytes(), int64(n)); ok {
			t.Fatalf("expired block %d account trace (at-*) still present", n)
		}
		if psd := rawdb.ReadBlockSignData(chain.db, int64(n)); psd != nil {
			t.Fatalf("expired block %d PBFT sign data (psd-*) still present", n)
		}
		if tbi := rawdb.ReadTreeBlockIndex(chain.db, int64(n)); tbi != nil {
			t.Fatalf("expired block %d tree block index (tbi-*) still present", n)
		}
		if mti := rawdb.ReadMerkleTreeRootByBlock(chain.db, int64(n)); mti != nil {
			t.Fatalf("expired block %d merkle tree root (mti-*) still present", n)
		}
	}

	// StageChainBlockExpiry must be hash-bound to retained block 4.
	expiryRow, ok, err := rawdb.ReadStageProgressRow(chain.db, rawdb.StageChainBlockExpiry)
	if err != nil || !ok || expiryRow.BlockNum != 4 || !expiryRow.HasBlockHash || expiryRow.BlockHash != hashes[4] {
		t.Fatalf("StageChainBlockExpiry = %+v ok=%v err=%v, want block=4 hash=%x", expiryRow, ok, err, hashes[4])
	}

	// Pass 2: [4, 8) has capExclusive=8 > expireTarget(7) -> freezes real V2 segment [4, 8).
	if _, err := runner.OnePass(); err != nil {
		t.Fatalf("pass 2 OnePass: %v", err)
	}
	if store.V2Tail() != 4 || store.V2Coverage() != 8 {
		t.Fatalf("after pass 2: v2Tail=%d v2Coverage=%d, want 4/8", store.V2Tail(), store.V2Coverage())
	}
	if _, err := store.Ancient(rawdb.AncientBlocksTable, 5); err != nil {
		t.Fatalf("retained V2 block 5 unreadable: %v", err)
	}

	// Advance solidified head so [4, 8) falls outside BlockExpiryWindow (15-4=11 >= 8).
	if err := rawdb.WriteStageProgressWithHash(chain.db, rawdb.StageFinish, 15, hashes[15]); err != nil {
		t.Fatalf("write StageFinish 15: %v", err)
	}
	chain.setSolidified(15)
	if _, err := runner.OnePass(); err != nil {
		t.Fatalf("pass 3 OnePass: %v", err)
	}
	if store.V2Tail() != 8 {
		t.Fatalf("after pass 3: v2Tail=%d, want 8", store.V2Tail())
	}
	if _, err := store.Ancient(rawdb.AncientBlocksTable, 5); err == nil {
		t.Fatal("expired V2 block 5 still readable after retained expiry")
	}
	for n := uint64(4); n <= 7; n++ {
		txH := txHashes[n]
		if num := rawdb.ReadTransactionIndex(hotChain, txH[:]); num != nil {
			t.Fatalf("expired V2 block %d hot tx- index still present: %d", n, *num)
		}
		owner := tcommon.Address{0x41, byte(n + 1)}
		if _, ok := rawdb.ReadAccountTrace(chain.db, owner.Bytes(), int64(n)); ok {
			t.Fatalf("expired V2 block %d account trace (at-*) still present", n)
		}
		if psd := rawdb.ReadBlockSignData(chain.db, int64(n)); psd != nil {
			t.Fatalf("expired V2 block %d PBFT sign data (psd-*) still present", n)
		}
		if tbi := rawdb.ReadTreeBlockIndex(chain.db, int64(n)); tbi != nil {
			t.Fatalf("expired V2 block %d tree block index (tbi-*) still present", n)
		}
		if mti := rawdb.ReadMerkleTreeRootByBlock(chain.db, int64(n)); mti != nil {
			t.Fatalf("expired V2 block %d merkle tree root (mti-*) still present", n)
		}
	}
	expiryRow, ok, err = rawdb.ReadStageProgressRow(chain.db, rawdb.StageChainBlockExpiry)
	if err != nil || !ok || expiryRow.BlockNum != 8 || !expiryRow.HasBlockHash || expiryRow.BlockHash != hashes[8] {
		t.Fatalf("StageChainBlockExpiry after pass 3 = %+v ok=%v err=%v, want block=8 hash=%x", expiryRow, ok, err, hashes[8])
	}
	// Genesis #0 MUST still remain pinned hot.
	if gen := rawdb.ReadBlock(hotChain, 0); gen == nil || gen.Hash() != hashes[0] {
		t.Fatalf("genesis #0 lost after retained V2 expiry: got=%v", gen)
	}
}

func TestRunnerLegacyV1BlockExpiryWithoutColdSnapshots(t *testing.T) {
	ancientDir := t.TempDir()
	store, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer store.Close()

	chain := newFakeChain()
	hashes := make(map[uint64]tcommon.Hash)
	txHashes := make(map[uint64][32]byte)
	for n := uint64(0); n <= 10; n++ {
		h, txH := plantBlockWithTx(t, chain, n)
		hashes[n] = h
		txHashes[n] = txH
	}
	if err := rawdb.WriteStageProgressWithHash(chain.db, rawdb.StageFinish, 10, hashes[10]); err != nil {
		t.Fatalf("write StageFinish: %v", err)
	}
	chain.setSolidified(10)

	cfg := Config{
		Enabled:           true,
		MarginBlocks:      1,
		BatchBlocks:       16,
		V2Enabled:         false,
		DirectV2:          false,
		BlockExpiryWindow: 4, // solid=10 -> expireTarget=6
		Interval:          time.Hour,
	}

	runner := New(chain, store, cfg)
	if _, err := runner.OnePass(); err != nil {
		t.Fatalf("V1 OnePass: %v", err)
	}
	tail, err := store.Tail()
	if err != nil || tail != 6 {
		t.Fatalf("V1 Tail() = %d err=%v, want 6", tail, err)
	}
	// Genesis #0 pinned hot even after V1 tail moved to 6.
	hotChain := rawdb.NewChainDB(chain.db, nil)
	if gen := rawdb.ReadBlock(hotChain, 0); gen == nil || gen.Hash() != hashes[0] {
		t.Fatalf("genesis #0 missing from hot KV after V1 expiry: %v", gen)
	}
	for n := uint64(1); n < 6; n++ {
		txH := txHashes[n]
		if num := rawdb.ReadTransactionIndex(hotChain, txH[:]); num != nil {
			t.Fatalf("V1 expired block %d tx- index still present: %d", n, *num)
		}
		if _, err := store.Ancient(rawdb.AncientBlocksTable, n); err == nil {
			t.Fatalf("V1 expired block %d still readable from ancient", n)
		}
	}
	if _, err := store.Ancient(rawdb.AncientBlocksTable, 6); err != nil {
		t.Fatalf("V1 retained block 6 unreadable: %v", err)
	}
	expiryRow, ok, err := rawdb.ReadStageProgressRow(chain.db, rawdb.StageChainBlockExpiry)
	if err != nil || !ok || expiryRow.BlockNum != 6 || !expiryRow.HasBlockHash || expiryRow.BlockHash != hashes[6] {
		t.Fatalf("V1 StageChainBlockExpiry = %+v ok=%v err=%v, want block=6 hash=%x", expiryRow, ok, err, hashes[6])
	}
}

func TestRunnerExpiryCrashReconciliationRepairsStageAndSurfacesMissingBoundary(t *testing.T) {
	ancientDir := t.TempDir()
	store, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer store.Close()

	chain := newFakeChain()
	hashes := make(map[uint64]tcommon.Hash)
	for n := uint64(0); n <= 10; n++ {
		h, _ := plantBlockWithTx(t, chain, n)
		hashes[n] = h
	}
	// Simulate crash right after AdvanceExpiredV2Range(0, 4) before stages updated.
	if err := store.AdvanceExpiredV2Range(0, 4); err != nil {
		t.Fatalf("AdvanceExpiredV2Range: %v", err)
	}
	if err := rawdb.WriteStageProgressWithHash(chain.db, rawdb.StageFinish, 10, hashes[10]); err != nil {
		t.Fatalf("write StageFinish: %v", err)
	}
	chain.setSolidified(10)

	cfg := Config{
		Enabled:           true,
		MarginBlocks:      1,
		BatchBlocks:       16,
		V2Enabled:         true,
		DirectV2:          true,
		V2SegmentBlocks:   4,
		V2FrameBlocks:     2,
		BlockExpiryWindow: 8, // solid=10 -> expireTarget=2 (no new expiry, only crash reconciliation)
		Interval:          time.Hour,
	}
	runner := New(chain, store, cfg)
	if _, err := runner.OnePass(); err != nil {
		t.Fatalf("crash reconciliation OnePass: %v", err)
	}
	expiryRow, ok, err := rawdb.ReadStageProgressRow(chain.db, rawdb.StageChainBlockExpiry)
	if err != nil || !ok || expiryRow.BlockNum != 4 || !expiryRow.HasBlockHash || expiryRow.BlockHash != hashes[4] {
		t.Fatalf("reconciled StageChainBlockExpiry = %+v ok=%v err=%v, want block=4 hash=%x", expiryRow, ok, err, hashes[4])
	}
	if txPrune, ok, err := rawdb.ReadStageProgress(chain.db, rawdb.StageFreezerTxIndexPrune); err != nil || !ok || txPrune != 4 {
		t.Fatalf("reconciled StageFreezerTxIndexPrune = %d ok=%v err=%v, want 4", txPrune, ok, err)
	}

	// Now delete StageChainBlockExpiry and remove block 4 hash from chain: reconciliation
	// must surface the error instead of silently swallowing it.
	if err := rawdb.DeleteStageProgress(chain.db, rawdb.StageChainBlockExpiry); err != nil {
		t.Fatalf("delete StageChainBlockExpiry: %v", err)
	}
	chain.mu.Lock()
	delete(chain.blockHashByNo, 4)
	chain.mu.Unlock()
	if _, err := runner.OnePass(); err == nil {
		t.Fatal("expected error when boundary block hash is missing during crash reconciliation, got nil")
	}
}

func TestRunnerBlockExpiryDedicatedMetricsNotContaminatingBlocksFrozen(t *testing.T) {
	ancientDir := t.TempDir()
	store, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer store.Close()

	chain := newFakeChain()
	hashes := make(map[uint64]tcommon.Hash)
	for n := uint64(0); n <= 16; n++ {
		h, _ := plantBlockWithTx(t, chain, n)
		hashes[n] = h
	}
	if err := rawdb.WriteStageProgressWithHash(chain.db, rawdb.StageFinish, 16, hashes[16]); err != nil {
		t.Fatalf("write StageFinish: %v", err)
	}
	chain.setSolidified(16)

	cfg := Config{
		Enabled:           true,
		MarginBlocks:      1,
		BatchBlocks:       16,
		V2Enabled:         true,
		DirectV2:          true,
		V2SegmentBlocks:   4,
		V2FrameBlocks:     2,
		BlockExpiryWindow: 8, // solid=16 -> expireTarget=8; first two segments [0,4) and [4,8) expire directly
		Interval:          time.Hour,
		MetricsNamespace:  "test/freezer/block_expiry_metrics/",
	}
	runner := New(chain, store, cfg)
	if _, err := runner.OnePass(); err != nil {
		t.Fatalf("OnePass 1: %v", err)
	}
	stats := runner.Snapshot()
	if stats.BlocksFrozen != 0 {
		t.Fatalf("direct hot expiry contaminated BlocksFrozen=%d, want 0", stats.BlocksFrozen)
	}
	if stats.BlockExpiryTail != 4 || stats.BlockExpiryBlocksExpired != 4 || stats.BlockExpiryDirectHotExpired != 4 || stats.BlockExpiryErrors != 0 {
		t.Fatalf("unexpected block expiry stats: %+v", stats)
	}
}

type expirySpyDB struct {
	ethdb.KeyValueStore
	deletedKeys    []string
	deleteRanges   [][2]string
	compactCalls   [][2]string
	estimatedUsage uint64
}

func (d *expirySpyDB) Delete(key []byte) error {
	d.deletedKeys = append(d.deletedKeys, string(key))
	return d.KeyValueStore.Delete(key)
}

func (d *expirySpyDB) DeleteRange(start, end []byte) error {
	d.deleteRanges = append(d.deleteRanges, [2]string{string(start), string(end)})
	return d.KeyValueStore.DeleteRange(start, end)
}

func (d *expirySpyDB) Compact(start, limit []byte) error {
	d.compactCalls = append(d.compactCalls, [2]string{string(start), string(limit)})
	return d.KeyValueStore.Compact(start, limit)
}

func (d *expirySpyDB) EstimateDiskUsage(start, end []byte) (uint64, error) {
	return d.estimatedUsage, nil
}

func (d *expirySpyDB) NewBatch() ethdb.Batch {
	return &expirySpyBatch{Batch: d.KeyValueStore.NewBatch(), spy: d}
}

func (d *expirySpyDB) NewBatchWithSize(size int) ethdb.Batch {
	return &expirySpyBatch{Batch: d.KeyValueStore.NewBatchWithSize(size), spy: d}
}

type expirySpyBatch struct {
	ethdb.Batch
	spy *expirySpyDB
}

func (b *expirySpyBatch) Delete(key []byte) error {
	b.spy.deletedKeys = append(b.spy.deletedKeys, string(key))
	return b.Batch.Delete(key)
}

func (b *expirySpyBatch) DeleteRange(start, end []byte) error {
	b.spy.deleteRanges = append(b.spy.deleteRanges, [2]string{string(start), string(end)})
	return b.Batch.DeleteRange(start, end)
}

func TestRunnerBlockExpiryEmptyOptionalFamiliesAndStageSkip(t *testing.T) {
	ancientDir := t.TempDir()
	store, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 2049, FreezerTableSet())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer store.Close()

	chain := newFakeChain()
	spy := &expirySpyDB{KeyValueStore: chain.db}
	chain.db = spy

	// Plant 16 blocks WITHOUT optional legacy ti-*, btrace-*, psd-*, tbi-*, mti-*.
	hashes := make(map[uint64]tcommon.Hash)
	txHashes := make(map[uint64][32]byte)
	for n := uint64(0); n <= 15; n++ {
		var txs []*corepb.Transaction
		if n > 0 {
			txs = []*corepb.Transaction{{
				RawData: &corepb.TransactionRaw{Timestamp: int64(n)*3000 + 1, Expiration: int64(n)*3000 + 60000},
			}}
		}
		block := coretypes.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(n), Timestamp: int64(n) * 3000}},
			Transactions: txs,
		})
		rawBody, err := proto.Marshal(block.Proto())
		if err != nil {
			t.Fatal(err)
		}
		hash := block.Hash()
		hashes[n] = hash
		var infos []*corepb.TransactionInfo
		if len(block.Transactions()) > 0 {
			txH := block.Transactions()[0].Hash()
			txHashes[n] = txH
			infos = []*corepb.TransactionInfo{{Id: txH[:], BlockNumber: int64(n), BlockTimeStamp: int64(n) * 3000}}
			if err := rawdb.WriteTransactionIndex(chain.db, txH[:], n); err != nil {
				t.Fatal(err)
			}
		}
		if err := rawdb.WriteTransactionInfosByBlock(chain.db, n, infos); err != nil {
			t.Fatal(err)
		}
		txBlob, err := chain.db.Get(txInfoBlockKVKey(n))
		if err != nil {
			t.Fatal(err)
		}
		stateRoot := stateRootBytes(n)
		chain.mu.Lock()
		chain.blockRaw[n] = rawBody
		chain.txInfosRaw[n] = txBlob
		chain.stateRootRaw[n] = stateRoot
		chain.blockHashByNo[n] = hash
		chain.mu.Unlock()
		if err := rawdb.WriteBlock(chain.db, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteBlockStateRoot(chain.db, hash, tcommon.BytesToHash(stateRoot)); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawdb.WriteStageProgressWithHash(chain.db, rawdb.StageFinish, 15, hashes[15]); err != nil {
		t.Fatal(err)
	}
	chain.setSolidified(7)

	runner := New(chain, store, Config{
		Enabled:           true,
		MarginBlocks:      1,
		BatchBlocks:       16,
		V2Enabled:         true,
		DirectV2:          true,
		V2SegmentBlocks:   4,
		V2FrameBlocks:     2,
		BlockExpiryWindow: 8,
		Interval:          time.Hour,
	})
	// Pass 1: freezes [0, 4) into V2 and fast-forwards bsr-*/bh-* stages.
	if _, err := runner.OnePass(); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	// Reset spy before retained V2 expiry of [0, 4).
	spy.deletedKeys = nil
	spy.deleteRanges = nil
	chain.setSolidified(15) // expireTarget = 7 -> expires V2 [0, 4)
	if _, err := runner.OnePass(); err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	for _, k := range spy.deletedKeys {
		for _, forbidden := range []string{"ti-", "btrace-", "psd-", "tbi-", "mti-"} {
			if len(k) >= len(forbidden) && k[:len(forbidden)] == forbidden {
				t.Fatalf("unexpected futile delete for empty family %q: key=%x", forbidden, k)
			}
		}
	}
	// Hot tx-* for blocks 1..3 must still be deleted cleanly.
	hotChain := rawdb.NewChainDB(chain.db, nil)
	for n := uint64(1); n <= 3; n++ {
		txH := txHashes[n]
		if num := rawdb.ReadTransactionIndex(hotChain, txH[:]); num != nil {
			t.Fatalf("expired tx %d still present in hot KV", n)
		}
	}
}

func TestRunnerCompactFrozenHotRangesSyncActiveSafetyValve(t *testing.T) {
	chain := newFakeChain()
	spy := &expirySpyDB{KeyValueStore: chain.db}
	chain.db = spy

	syncActive := true
	runner := &Runner{
		chain: chain,
		cfg: Config{
			Enabled:    true,
			SyncActive: func() bool { return syncActive },
		},
	}

	// 1. SyncActive=true and dead older prefix < 2 GiB: skips manual Compact.
	spy.estimatedUsage = frozenHotDeadCompactThreshold - 1
	runner.compactFrozenHotRanges(65536, 131071, "freeze")
	if len(spy.compactCalls) != 0 {
		t.Fatalf("expected 0 compact calls below threshold while syncing, got %d", len(spy.compactCalls))
	}

	// 2. SyncActive=true and dead older prefix >= 2 GiB: compacts settled [1, lo-1] only.
	spy.estimatedUsage = frozenHotDeadCompactThreshold
	runner.compactFrozenHotRanges(65536, 131071, "freeze")
	if len(spy.compactCalls) != 2 {
		t.Fatalf("expected 2 safety-valve compact calls for settled prefix, got %d", len(spy.compactCalls))
	}
	wantBStart, wantBLimit := rawdb.BlockRangeSettledBounds(1, 65535)
	if spy.compactCalls[0][0] != string(wantBStart) || spy.compactCalls[0][1] != string(wantBLimit) {
		t.Fatalf("safety valve compacted wrong b-* range: got [%x,%x) want [%x,%x)",
			spy.compactCalls[0][0], spy.compactCalls[0][1], wantBStart, wantBLimit)
	}

	// 3. SyncActive=true with crash-leftover still compacts [lo, hi] immediately.
	spy.compactCalls = nil
	spy.estimatedUsage = 0
	runner.compactFrozenHotRanges(65536, 131071, "crash-leftover")
	if len(spy.compactCalls) != 2 {
		t.Fatalf("expected crash-leftover to compact immediately, got %d", len(spy.compactCalls))
	}

	// 4. SyncActive=false (chain tip): compacts [lo, hi] immediately as before.
	spy.compactCalls = nil
	syncActive = false
	runner.compactFrozenHotRanges(65536, 131071, "freeze")
	if len(spy.compactCalls) != 2 {
		t.Fatalf("expected steady-state freeze to compact immediately, got %d", len(spy.compactCalls))
	}
	wantCurStart, wantCurLimit := rawdb.BlockRangeBounds(65536, 131071)
	if spy.compactCalls[0][0] != string(wantCurStart) || spy.compactCalls[0][1] != string(wantCurLimit) {
		t.Fatalf("steady-state compacted wrong range")
	}
}
