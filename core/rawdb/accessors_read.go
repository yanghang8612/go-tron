package rawdb

import (
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/pointread"
)

func readPresentValue(db ethdb.KeyValueReader, key []byte, context string) ([]byte, bool, error) {
	// Buffered readers can keep an overlay key visible only until a concurrent
	// reorg replaces its layer. Ask them for one presence-coupled view instead
	// of allowing a Has/Get pair to straddle that replacement. Plain databases
	// retain the explicit Has-first error semantics below.
	if reader, ok := db.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		value, exists, err := reader.GetWithPresence(key)
		if err != nil {
			return nil, false, fmt.Errorf("rawdb: read %s: %w", context, err)
		}
		return value, exists, nil
	}
	exists, err := readKeyPresence(db, key, context)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return nil, false, nil
	}
	value, err := db.Get(key)
	if err != nil {
		return nil, false, fmt.Errorf("rawdb: read %s: %w", context, err)
	}
	if reader, ok := db.(pointread.OwnedKeyValueReader); ok && reader.GetReturnsOwnedBytes() {
		// The original Has/Get sequence and errors above are unchanged. An
		// explicitly owned Get result needs no second copy; preserve the old
		// fallback's nil representation for present zero-length values.
		if len(value) == 0 {
			return nil, true, nil
		}
		return value, true, nil
	}
	return append([]byte(nil), value...), true, nil
}

func readKeyPresence(db ethdb.KeyValueReader, key []byte, context string) (bool, error) {
	if db == nil {
		return false, fmt.Errorf("rawdb: nil database while reading %s", context)
	}
	exists, err := db.Has(key)
	if err != nil {
		return false, fmt.Errorf("rawdb: read %s presence: %w", context, err)
	}
	return exists, nil
}

func readValueThenVerifyMiss(db ethdb.KeyValueReader, key []byte, context string, read func([]byte) ([]byte, error)) ([]byte, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database while reading %s", context)
	}
	if read == nil {
		read = db.Get
	}
	value, err := read(key)
	if err == nil {
		return value, true, nil
	}
	return verifyStateReadMiss(db, key, context, err)
}

var errSidecarNotFound = errors.New("rawdb: sidecar key not found")

// Preserve native zero-copy views. For stores lacking View, couple the
// value with its presence and return an unambiguous miss sentinel.
func sidecarView(store ethdb.KeyValueStore, key []byte, fn func([]byte) error) error {
	if v, ok := store.(interface {
		View([]byte, func([]byte) error) error
	}); ok {
		return v.View(key, fn)
	}
	val, found, err := readPresentValue(store, key, "sidecar view")
	if err != nil {
		return err
	}
	if !found {
		return errSidecarNotFound
	}
	return fn(val)
}
