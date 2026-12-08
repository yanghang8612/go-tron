package rawdb

import (
	"bytes"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
)

type StateAccountLatestRow struct {
	Owner common.Address
	Value []byte
}

// cachedNoCopyStateAccountLatestReader keeps the fixed schema prefix and
// AccountID separate until they reach a layered store. The store can assemble
// the physical key in stack storage and avoid the accessor-level allocation on
// overlay/cache hits.
type cachedNoCopyStateAccountLatestReader interface {
	GetNoCopyCachedStateAccountLatest(prefix []byte, accountID common.AccountID) ([]byte, error)
}

func WriteStateAccountLatest(db ethdb.KeyValueWriter, owner common.Address, value []byte) error {
	// KeyValueWriter implementations own/copy Put inputs (Pebble batches,
	// memorydb and blockbuffer all do). Avoid a redundant accessor-level value
	// clone before the writer performs its required ownership copy.
	return WriteStateAccountLatestByKey(db, stateAccountLatestKey(owner), value)
}

// WriteStateAccountLatestByKey writes an account-latest row using a physical
// key already constructed by StateAccountLatestCommitmentKey or its append
// variant. Commit paths use it to build all write keys in one arena.
func WriteStateAccountLatestByKey(db ethdb.KeyValueWriter, physicalKey, value []byte) error {
	return db.Put(physicalKey, value)
}

type ownedValueWriter interface {
	PutOwnedValue(key, value []byte) error
}

// stringOwnedValueWriter is the fixed-key counterpart of ownedValueWriter.
// The caller transfers an immutable string and freshly encoded immutable
// value; layered writers may retain both backings directly.
type stringOwnedValueWriter interface {
	PutStringOwnedValue(key string, value []byte) error
}

// ownedKeyValueWriter is a narrowly scoped extension for commit writers that
// can retain both inputs directly. Callers transfer ownership of both byte
// ranges and must keep their contents immutable after the call.
type ownedKeyValueWriter interface {
	PutOwnedKeyValue(key, value []byte) error
}

// WriteStateAccountLatestOwnedByKey is the ownership-taking counterpart of
// WriteStateAccountLatestByKey. Commit planning calls it only with a freshly
// encoded account envelope that will never be mutated again. Writers that do
// not advertise the optional extension retain the normal copying Put fallback.
func WriteStateAccountLatestOwnedByKey(db ethdb.KeyValueWriter, physicalKey, value []byte) error {
	if writer, ok := db.(ownedKeyValueWriter); ok {
		return writer.PutOwnedKeyValue(physicalKey, value)
	}
	if writer, ok := db.(ownedValueWriter); ok {
		return writer.PutOwnedValue(physicalKey, value)
	}
	return db.Put(physicalKey, value)
}

func ReadStateAccountLatest(db ethdb.KeyValueReader, owner common.Address) ([]byte, bool, error) {
	value, ok, err := ReadStateAccountLatestNoCopy(db, owner)
	if err != nil || !ok {
		return nil, ok, err
	}
	return append([]byte(nil), value...), true, nil
}

// ReadStateAccountLatestNoCopy returns the encoded account envelope without a
// trailing defensive copy. The returned bytes may alias the reader's cache or
// overlay and must be consumed before the next database operation. StateDB's
// hydration path decodes the RLP envelope immediately and retains only the
// decoder-owned fields.
func ReadStateAccountLatestNoCopy(db ethdb.KeyValueReader, owner common.Address) ([]byte, bool, error) {
	if reader, ok := db.(cachedNoCopyStateAccountLatestReader); ok {
		value, err := reader.GetNoCopyCachedStateAccountLatest(stateAccountLatestPrefix, owner.AccountID())
		if err != nil {
			return verifyStateReadMiss(db, stateAccountLatestKey(owner), fmt.Sprintf("state account latest for %s", owner.Hex()), err)
		}
		return value, true, nil
	}
	return readStatePresentNoCopy(db, stateAccountLatestKey(owner), fmt.Sprintf("state account latest for %s", owner.Hex()))
}

// PrefetchStateAccountLatest admits a deterministic near-future account read
// directly into a reader's bounded cache when that capability is available.
func PrefetchStateAccountLatest(db ethdb.KeyValueReader, owner common.Address) ([]byte, bool, error) {
	return prefetchStatePresentNoCopy(db, stateAccountLatestKey(owner), fmt.Sprintf("state account latest for %s", owner.Hex()))
}

func DeleteStateAccountLatest(db ethdb.KeyValueWriter, owner common.Address) error {
	return DeleteStateAccountLatestByKey(db, stateAccountLatestKey(owner))
}

// DeleteStateAccountLatestByKey is the delete counterpart of
// WriteStateAccountLatestByKey.
func DeleteStateAccountLatestByKey(db ethdb.KeyValueWriter, physicalKey []byte) error {
	return db.Delete(physicalKey)
}

func IterateStateAccountLatest(db ethdb.Iteratee, ownerPrefix []byte, fn func(StateAccountLatestRow) (bool, error)) error {
	prefix := stateAccountLatestLogicalPrefix(ownerPrefix)
	headerLen := len(stateAccountLatestPrefix)
	it := db.NewIterator(prefix, nil)
	defer it.Release()
	for it.Next() {
		key := it.Key()
		if len(key) != headerLen+common.AccountIDLength || !bytes.HasPrefix(key, prefix) {
			continue
		}
		var id common.AccountID
		copy(id[:], key[headerLen:])
		cont, err := fn(StateAccountLatestRow{
			Owner: id.Address(common.AddressPrefixMainnet),
			Value: append([]byte(nil), it.Value()...),
		})
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	if err := it.Error(); err != nil {
		return fmt.Errorf("iterate state account latest: %w", err)
	}
	return nil
}

// NewStateAccountLatestIterator opens a lexicographic iterator over physical
// state-account-latest-v1 rows whose 20-byte AccountID starts with
// accountIDPrefix. Keys are ordered identically to 20-byte AccountID bytes.
func NewStateAccountLatestIterator(db ethdb.Iteratee, accountIDPrefix []byte) ethdb.Iterator {
	return db.NewIterator(stateAccountLatestLogicalPrefix(accountIDPrefix), nil)
}

// ParseStateAccountLatestKey parses a physical state-account-latest-v1 key
// without allocating.
func ParseStateAccountLatestKey(key []byte) (common.AccountID, bool) {
	headerLen := len(stateAccountLatestPrefix)
	if len(key) != headerLen+common.AccountIDLength || !bytes.HasPrefix(key, stateAccountLatestPrefix) {
		return common.AccountID{}, false
	}
	var id common.AccountID
	copy(id[:], key[headerLen:])
	return id, true
}
