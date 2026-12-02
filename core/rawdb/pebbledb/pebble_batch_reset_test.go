package pebbledb_test

import (
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
)

func TestNewBatchWithSmallSizeResetDoesNotPanic(t *testing.T) {
	db, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("open pebble db: %v", err)
	}
	defer db.Close()

	// Exercise sub-header capacities (1..11) including the production 8-byte
	// case where an untouched pebble.Batch had cap(data) < batchHeaderLen (12)
	// and panicked inside (*pebble.Batch).Reset().
	for _, size := range []int{-1, 0, 1, 4, 8, 11, 12, 64} {
		b := db.NewBatchWithSize(size)
		b.Reset()
		if err := b.Put([]byte("k"), []byte("v")); err != nil {
			t.Fatalf("size=%d put after reset: %v", size, err)
		}
		if err := b.Write(); err != nil {
			t.Fatalf("size=%d write after reset: %v", size, err)
		}
		b.Reset()
		if closer, ok := b.(interface{ Close() }); ok {
			closer.Close()
		}
	}
}

func TestDeleteSyncStagedBlockBatchSingleBlockDirectHistoryPebble(t *testing.T) {
	hot, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("open hot pebble db: %v", err)
	}
	defer hot.Close()
	history, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("open history pebble db: %v", err)
	}
	defer history.Close()

	store := rawdb.NewDirectHistoryStore(hot, history)
	// DeleteSyncStagedBlockBatch with 1 block calls NewBatchWithSize(8), which
	// DirectHistoryStore forwards to history.NewBatchWithSize(8). Because sync
	// staged block keys route only to hot, the history pebble.Batch remains
	// untouched until defer batch.Reset() runs.
	res := rawdb.DeleteSyncStagedBlockBatch(store, []rawdb.SyncStagedBlockDelete{
		{Number: 88_511_888, Hash: common.Hash{0x42}},
	})
	if len(res.Errors) != 0 || res.Deleted != 1 {
		t.Fatalf("unexpected delete result: %+v", res)
	}
}
