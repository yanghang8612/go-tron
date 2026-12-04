package rawdb

import (
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
)

type txRangePointOnlyWriter struct {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}

func TestDeleteStateTxRangeBlockRangePebbleAndFallback(t *testing.T) {
	t.Run("pebble_delete_range", func(t *testing.T) {
		db, err := NewPebbleDB(t.TempDir(), 16, 16)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		for b := uint64(0); b <= 100; b++ {
			if err := WriteStateTxRange(db, b, common.Hash{byte(b)}, b*2+1, b*2+2); err != nil {
				t.Fatal(err)
			}
		}
		if err := DeleteStateTxRangeBlockRange(db, 10, 75); err != nil {
			t.Fatalf("DeleteStateTxRangeBlockRange: %v", err)
		}
		for b := uint64(0); b <= 100; b++ {
			_, ok, err := ReadStateTxRange(db, b)
			if err != nil {
				t.Fatal(err)
			}
			want := b < 10 || b > 75
			if ok != want {
				t.Fatalf("block %d present=%v, want %v", b, ok, want)
			}
		}
		if err := DeleteStateTxRangeBlockRange(db, 20, 10); err == nil {
			t.Fatal("expected error for inverted block range")
		}
	})

	t.Run("point_delete_fallback", func(t *testing.T) {
		mem := NewMemoryDatabase()
		defer mem.Close()
		for b := uint64(1); b <= 10; b++ {
			if err := WriteStateTxRange(mem, b, common.Hash{byte(b)}, b*2, b*2+1); err != nil {
				t.Fatal(err)
			}
		}
		wrapped := txRangePointOnlyWriter{KeyValueReader: mem, KeyValueWriter: mem, Iteratee: mem}
		if err := DeleteStateTxRangeBlockRange(wrapped, 3, 7); err != nil {
			t.Fatalf("DeleteStateTxRangeBlockRange fallback: %v", err)
		}
		for b := uint64(1); b <= 10; b++ {
			_, ok, err := ReadStateTxRange(mem, b)
			if err != nil {
				t.Fatal(err)
			}
			want := b < 3 || b > 7
			if ok != want {
				t.Fatalf("block %d present=%v, want %v", b, ok, want)
			}
		}
	})
}
