package rawdb

import (
	"encoding/binary"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
)

// WriteTreeBlockIndex stores the merkle-root identifier for a given block
// number. Mirrors java-tron TreeBlockIndexStore.put. Payload is treated
// as opaque — it's whatever MerkleContainer serialised.
func WriteTreeBlockIndex(db ethdb.KeyValueWriter, blockNum int64, treeKey []byte) error {
	return db.Put(treeBlockIndexKey(blockNum), treeKey)
}

// ReadTreeBlockIndex returns the merkle-root identifier or nil if absent.
func ReadTreeBlockIndex(db ethdb.KeyValueReader, blockNum int64) []byte {
	data, err := db.Get(treeBlockIndexKey(blockNum))
	if err != nil || len(data) == 0 {
		return nil
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out
}

// DeleteTreeBlockIndex removes the entry.
func DeleteTreeBlockIndex(db ethdb.KeyValueWriter, blockNum int64) error {
	return db.Delete(treeBlockIndexKey(blockNum))
}

// DeleteTreeBlockIndexRange removes all hot tree-block-index rows in the
// inclusive range [lo, hi]. A single prefix probe skips writing empty range
// tombstones when no shielded tree-block-index rows exist in the range.
func DeleteTreeBlockIndexRange(db ethdb.KeyValueStore, lo, hi int64) error {
	if db == nil {
		return nil
	}
	if lo < 0 || hi < 0 {
		return fmt.Errorf("rawdb: negative tree block index range [%d,%d]", lo, hi)
	}
	if lo > hi {
		return nil
	}
	var start [8]byte
	binary.BigEndian.PutUint64(start[:], uint64(lo))
	it := db.NewIterator(treeBlockIndexPrefix, start[:])
	hasInRange := false
	if it.Next() {
		key := it.Key()
		if len(key) != len(treeBlockIndexPrefix)+8 || binary.BigEndian.Uint64(key[len(treeBlockIndexPrefix):]) <= uint64(hi) {
			hasInRange = true
		}
	}
	iterErr := it.Error()
	it.Release()
	if iterErr != nil {
		return iterErr
	}
	if !hasInRange {
		return nil
	}
	return db.DeleteRange(treeBlockIndexKey(lo), append(treeBlockIndexKey(hi), 0))
}
