package rawdb

import (
	"encoding/binary"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
)

// taposRefBytes converts a block number to the 2-byte refBlockBytes form
// java-tron uses for RecentBlockStore lookups: the low 16 bits of the
// block number, big-endian. Mirrors
// TransactionCapsule.getRefBlockBytes -> num[6], num[7].
func taposRefBytes(blockNum uint64) [2]byte {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], uint16(blockNum&0xFFFF))
	return b
}

// TaposPrefixBytes returns a fixed-size copy of the physical key prefix for
// the 65,536-slot TAPOS ring without exposing the mutable package slice or
// allocating on hot paths.
func TaposPrefixBytes() [4]byte {
	var out [4]byte
	copy(out[:], taposPrefix)
	return out
}

// AppendTaposRefKey appends the physical TAPOS storage key for slot to dst.
func AppendTaposRefKey(dst []byte, slot uint16) []byte {
	dst = append(dst, taposPrefix...)
	return binary.BigEndian.AppendUint16(dst, slot)
}

// TaposRefFastReader is an optional capability implemented by canonical
// execution KV views backed by a rollback-safe 65,536-slot TAPOS ring cache.
// When handled is true, (hash, found) is authoritative and the caller skips
// blockbuffer/Pebble lookups; when handled is false, the caller falls back to
// ReadTaposRefNoCopy.
type TaposRefFastReader interface {
	ReadTaposRefFast(slot uint16) (hash [8]byte, found bool, handled bool)
}

// TaposRefStorageKey returns the recent-block ring key selected by blockNum.
// It is used by layered writers that retain the TAPOS row for overlay/reorg
// reads after a direct metadata batch has already persisted the same value.
func TaposRefStorageKey(blockNum uint64) []byte {
	ref := taposRefBytes(blockNum)
	return taposKey(ref[:])
}

// TaposRefStorageKeyFromReference returns the recent-block ring key selected
// by a transaction's two-byte ref_block_bytes. Speculative execution uses this
// schema-owned helper to freeze the mandatory envelope dependency even when an
// earlier incarnation did not retain a completed raw read set.
func TaposRefStorageKeyFromReference(refBlockBytes []byte) []byte {
	if len(refBlockBytes) != 2 {
		return nil
	}
	return taposKey(refBlockBytes)
}

// WriteTaposRef records a block's hash tail (bytes 8..16 of its
// 32-byte hash) under the 2-byte ref slot derived from its block number.
// Each new block at the same lower-half number overwrites the previous
// occupant — a 65536-entry ring whose bound is enforced by the keyspace.
// Mirrors java-tron Manager.updateRecentBlock at the head of every
// pushBlockInner.
func WriteTaposRef(db ethdb.KeyValueWriter, blockNum uint64, blockHash common.Hash) error {
	ref := taposRefBytes(blockNum)
	return db.Put(taposKey(ref[:]), blockHash[8:16])
}

// ReadTaposRef returns the stored 8-byte hash tail for the given
// refBlockBytes, or nil if no block has yet been written at that slot.
// java-tron throws ItemNotFoundException on miss; we surface that as a nil
// return and let the caller (ValidateTAPOS) treat it as TAPOS failure.
func ReadTaposRef(db ethdb.KeyValueReader, refBlockBytes []byte) []byte {
	if len(refBlockBytes) != 2 {
		return nil
	}
	v, err := db.Get(taposKey(refBlockBytes))
	if err != nil || len(v) != 8 {
		return nil
	}
	return v
}

// ReadTaposRefNoCopy is the validation hot-path variant. Layered readers can
// resolve the fixed prefix and slot without allocating a physical key and may
// return their immutable cached value directly.
func ReadTaposRefNoCopy(db ethdb.KeyValueReader, refBlockBytes []byte) []byte {
	if len(refBlockBytes) != 2 {
		return nil
	}
	var (
		v   []byte
		err error
	)
	if reader, ok := db.(cachedNoCopyKeyPartsReader); ok {
		v, err = reader.GetNoCopyCachedKeyParts(taposPrefix, refBlockBytes)
	} else {
		v, err = db.Get(taposKey(refBlockBytes))
	}
	if err != nil || len(v) != 8 {
		return nil
	}
	return v
}

// ReadTaposRefStrict distinguishes an absent slot from malformed data or a
// storage failure. Returned bytes are owned by the caller.
func ReadTaposRefStrict(db ethdb.KeyValueReader, refBlockBytes []byte) ([]byte, bool, error) {
	return readTaposRefStrict(db, refBlockBytes, false)
}

// ReadTaposRefNoCopyStrict may return immutable bytes borrowed from the reader.
func ReadTaposRefNoCopyStrict(db ethdb.KeyValueReader, refBlockBytes []byte) ([]byte, bool, error) {
	return readTaposRefStrict(db, refBlockBytes, true)
}

// ReadTaposRefByBlockNumStrict selects the low 16 bits of blockNum.
func ReadTaposRefByBlockNumStrict(db ethdb.KeyValueReader, blockNum uint64) ([]byte, bool, error) {
	ref := taposRefBytes(blockNum)
	return ReadTaposRefStrict(db, ref[:])
}

func readTaposRefStrict(db ethdb.KeyValueReader, ref []byte, borrow bool) ([]byte, bool, error) {
	if len(ref) != 2 {
		return nil, false, fmt.Errorf("rawdb: TAPOS reference length %d, want 2", len(ref))
	}
	var v []byte
	var err error
	if r, ok := db.(cachedNoCopyKeyPartsReader); borrow && ok {
		v, err = r.GetNoCopyCachedKeyParts(taposPrefix, ref)
	} else if !borrow {
		var present bool
		v, present, err = readPresentValue(db, taposKey(ref), "TAPOS slot")
		if err != nil || !present {
			return nil, present, err
		}
	} else {
		// A separate Has can hide a Get fault or observe a different slot.
		v, err = db.Get(taposKey(ref))
	}
	if err != nil {
		if isHotKeyNotFoundError(db, err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if len(v) != 8 {
		return nil, true, fmt.Errorf("rawdb: TAPOS slot %x has length %d, want 8", ref, len(v))
	}
	return v, true, nil
}
