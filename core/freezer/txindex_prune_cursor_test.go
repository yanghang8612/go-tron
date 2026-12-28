package freezer

import (
	"context"
	"encoding/binary"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

type countingPointReadDB struct {
	*pebbledb.Database
	snapshotsOpened atomic.Int64
	snapshotsClosed atomic.Int64
	cursorsOpened   atomic.Int64
	cursorsClosed   atomic.Int64
	cursorGets      atomic.Int64
	failCursorAt    int64
	failErr         error
}

type countingPointReadSnapshot struct {
	pointread.Snapshot
	db *countingPointReadDB
}

type countingPointReadCursor struct {
	pointread.Cursor
	db *countingPointReadDB
}

func (db *countingPointReadDB) NewPointReadSnapshot() (pointread.Snapshot, error) {
	return db.NewPointReadSnapshotWithCapacity(1)
}

func (db *countingPointReadDB) NewPointReadSnapshotWithCapacity(capacity int) (pointread.Snapshot, error) {
	snap, err := db.Database.NewPointReadSnapshotWithCapacity(capacity)
	if err != nil {
		return nil, err
	}
	db.snapshotsOpened.Add(1)
	return &countingPointReadSnapshot{Snapshot: snap, db: db}, nil
}

func (s *countingPointReadSnapshot) NewCursor(prefix []byte) (pointread.Cursor, error) {
	return s.NewCursorWithPurpose(prefix, pointread.CursorPurposeDefault)
}

func (s *countingPointReadSnapshot) NewCursorWithPurpose(prefix []byte, purpose pointread.CursorPurpose) (pointread.Cursor, error) {
	cur, err := pointread.NewCursorWithPurpose(s.Snapshot, prefix, purpose)
	if err != nil {
		return nil, err
	}
	s.db.cursorsOpened.Add(1)
	return &countingPointReadCursor{Cursor: cur, db: s.db}, nil
}

func (s *countingPointReadSnapshot) Close() error {
	s.db.snapshotsClosed.Add(1)
	return s.Snapshot.Close()
}

func (c *countingPointReadCursor) GetPrefixedHash8(prefix []byte, hash [32]byte) ([8]byte, int, bool, error) {
	n := c.db.cursorGets.Add(1)
	if c.db.failCursorAt > 0 && n == c.db.failCursorAt {
		return [8]byte{}, 0, false, c.db.failErr
	}
	if fast, ok := c.Cursor.(pointread.PrefixedHashCursor); ok {
		return fast.GetPrefixedHash8(prefix, hash)
	}
	var out [8]byte
	var valLen int
	key := append(append([]byte(nil), prefix...), hash[:]...)
	found, err := c.Cursor.View(key, func(data []byte) error {
		valLen = len(data)
		if len(data) == len(out) {
			copy(out[:], data)
		}
		return nil
	})
	return out, valLen, found, err
}

func (c *countingPointReadCursor) Close() error {
	c.db.cursorsClosed.Add(1)
	return c.Cursor.Close()
}

var (
	_ ethdb.KeyValueStore          = (*countingPointReadDB)(nil)
	_ pointread.Snapshotter        = (*countingPointReadDB)(nil)
	_ pointread.PrefixedHashCursor = (*countingPointReadCursor)(nil)
)

func seedParallelPruneFixture(t *testing.T, numBlocks, txsPerBlock int) (*Runner, *countingPointReadDB, []tcommon.Hash, []tcommon.Hash) {
	t.Helper()
	pdb, err := pebbledb.New(filepath.Join(t.TempDir(), "pebble"), 16, 64, "test/txindex-prune/", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	t.Cleanup(func() { _ = pdb.Close() })
	cdb := &countingPointReadDB{Database: pdb}

	chain := newFakeChain()
	_ = chain.db.Close()
	chain.db = cdb
	store := newFreezer(t)

	prunedHashes := make([]tcommon.Hash, 0, numBlocks*txsPerBlock)
	keptHashes := make([]tcommon.Hash, 0, 16)
	batch := cdb.NewBatch()
	for number := uint64(0); number < uint64(numBlocks); number++ {
		txs := make([]*corepb.Transaction, txsPerBlock)
		infos := make([]*corepb.TransactionInfo, txsPerBlock)
		for i := 0; i < txsPerBlock; i++ {
			var nonce [8]byte
			binary.BigEndian.PutUint64(nonce[:], number*1000+uint64(i)+1)
			txs[i] = &corepb.Transaction{RawData: &corepb.TransactionRaw{
				Timestamp: int64(number*1000 + uint64(i) + 1),
				Data:      nonce[:],
			}}
		}
		block := coretypes.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(number), Timestamp: int64(number) * 3000}},
			Transactions: txs,
		})
		body, err := block.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		for i, tx := range block.Transactions() {
			h := tx.Hash()
			infos[i] = &corepb.TransactionInfo{Id: h[:]}
			// Place every 100th tx at hotBlock >= numBlocks (simulating a
			// newer duplicate above the pruned range) so we verify exact
			// preservation across parallel partitions.
			hotBlock := number
			if (int(number)*txsPerBlock+i)%100 == 0 {
				hotBlock = uint64(numBlocks + 5)
				keptHashes = append(keptHashes, h)
			} else {
				prunedHashes = append(prunedHashes, h)
			}
			if err := rawdb.WriteTransactionLocation(batch, h[:], hotBlock, i); err != nil {
				t.Fatal(err)
			}
		}
		ret, err := proto.Marshal(&corepb.TransactionRet{Transactioninfo: infos})
		if err != nil {
			t.Fatal(err)
		}
		chain.blockRaw[number] = body
		chain.txInfosRaw[number] = ret
		chain.stateRootRaw[number] = stateRootBytes(number)
		chain.blockHashByNo[number] = block.Hash()
		if err := rawdb.WriteBlock(batch, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteBlockStateRoot(batch, block.Hash(), tcommon.BytesToHash(stateRootBytes(number))); err != nil {
			t.Fatal(err)
		}
		if err := writeTxInfosKV(cdb, number, ret); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	batch.Close()

	chain.setSolidified(int64(numBlocks - 1))
	r := New(chain, wrapFreezer(store), Config{
		Enabled:                    true,
		V2Enabled:                  true,
		DirectV2:                   true,
		V2FrameBlocks:              8,
		V2SegmentBlocks:            uint64(numBlocks),
		TransactionIndexPrefixBits: 8,
	})
	if frozen, err := r.OnePass(); err != nil || frozen != uint64(numBlocks) {
		t.Fatalf("OnePass freeze = %d/%v, want %d", frozen, err, numBlocks)
	}
	r.cfg.TransactionIndexEnabled = true
	return r, cdb, prunedHashes, keptHashes
}

func TestPruneHotTransactionIndexParallelSortedSnapshotCursors(t *testing.T) {
	// 16 blocks * 96 txs = 1,536 hashes > txIndexPruneParallelMin (1024),
	// exercising both sorted replay and unsorted debt prune parallel partitions.
	for _, mode := range []string{"sorted_replay", "unsorted_debt"} {
		t.Run(mode, func(t *testing.T) {
			r, cdb, prunedHashes, keptHashes := seedParallelPruneFixture(t, 16, 96)

			if mode == "sorted_replay" {
				changed, err := r.buildAndPruneTransactionIndexContext(context.Background(), 16)
				if err != nil || !changed {
					t.Fatalf("buildAndPrune = %t/%v", changed, err)
				}
			} else {
				if changed, err := r.ensureTransactionIndexCoverageContext(context.Background(), 16); err != nil || !changed {
					t.Fatalf("ensureTransactionIndexCoverage = %t/%v", changed, err)
				}
				if changed, err := r.pruneTransactionIndexDebtContext(context.Background(), 16); err != nil || !changed {
					t.Fatalf("pruneTransactionIndexDebt = %t/%v", changed, err)
				}
			}

			if opened, closed := cdb.snapshotsOpened.Load(), cdb.snapshotsClosed.Load(); opened == 0 || opened != closed {
				t.Fatalf("snapshot lifecycle mismatch: opened=%d closed=%d", opened, closed)
			}
			if opened, closed := cdb.cursorsOpened.Load(), cdb.cursorsClosed.Load(); opened < 2 || opened != closed {
				t.Fatalf("expected parallel cursors (>=2) cleanly closed: opened=%d closed=%d", opened, closed)
			}
			totalTxs := int64(len(prunedHashes) + len(keptHashes))
			if gets := cdb.cursorGets.Load(); gets != totalTxs {
				t.Fatalf("cursorGets = %d, want %d", gets, totalTxs)
			}

			for i, h := range prunedHashes {
				if blk, ok, err := rawdb.ReadHotTransactionIndexStrict(cdb, h[:]); err != nil || ok {
					t.Fatalf("pruned hash %d still hot: blk=%d ok=%v err=%v", i, blk, ok, err)
				}
			}
			for i, h := range keptHashes {
				if blk, ok, err := rawdb.ReadHotTransactionIndexStrict(cdb, h[:]); err != nil || !ok || blk != 21 {
					t.Fatalf("kept hash %d lost/corrupted: blk=%d ok=%v err=%v", i, blk, ok, err)
				}
			}
		})
	}
}

func TestPruneHotTransactionIndexParallelCursorErrorClosesResources(t *testing.T) {
	r, cdb, _, _ := seedParallelPruneFixture(t, 16, 96)
	if changed, err := r.ensureTransactionIndexCoverageContext(context.Background(), 16); err != nil || !changed {
		t.Fatalf("ensureTransactionIndexCoverage = %t/%v", changed, err)
	}
	injected := errors.New("injected parallel txindex cursor read error")
	cdb.failCursorAt = 600
	cdb.failErr = injected

	changed, err := r.pruneTransactionIndexDebtContext(context.Background(), 16)
	if changed || !errors.Is(err, injected) {
		t.Fatalf("prune with injected cursor error = %t/%v, want false/%v", changed, err, injected)
	}
	if opened, closed := cdb.snapshotsOpened.Load(), cdb.snapshotsClosed.Load(); opened == 0 || opened != closed {
		t.Fatalf("leaked snapshot on error: opened=%d closed=%d", opened, closed)
	}
	if opened, closed := cdb.cursorsOpened.Load(), cdb.cursorsClosed.Load(); opened == 0 || opened != closed {
		t.Fatalf("leaked cursor on error: opened=%d closed=%d", opened, closed)
	}
}
