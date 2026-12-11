package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
)

const (
	// StateStoragePreimageLegacyKeyLen is the 32-byte legacy java-tron physical
	// ContractStorage row key length.
	StateStoragePreimageLegacyKeyLen = common.HashLength
	// StateStoragePreimageOptimizedKeyLen is the 48-byte Proposal 99/102
	// optimized physical ContractStorage row key length (addrHash[:16] || slotHash[:32]).
	StateStoragePreimageOptimizedKeyLen = 16 + common.HashLength

	stateStoragePreimageHeaderLen = len("sp1-") + common.AccountIDLength + 8
)

var (
	errInvalidStoragePreimagePhysicalKey = errors.New("rawdb: invalid contract storage preimage physical key length")
	errInvalidStoragePreimageValue       = errors.New("rawdb: invalid contract storage preimage value length")
)

func validStoragePreimagePhysicalKeyLen(n int) bool {
	return n == StateStoragePreimageLegacyKeyLen || n == StateStoragePreimageOptimizedKeyLen
}

// StateStoragePreimageKey encodes the physical key for a contract storage slot
// reverse mapping: sp1- || owner AccountID(20B) || generation(8B BE) || physicalKey(32B|48B).
func StateStoragePreimageKey(owner common.Address, generation uint64, physicalKey []byte) []byte {
	return AppendStateStoragePreimageKeyByID(nil, owner.AccountID(), generation, physicalKey)
}

// AppendStateStoragePreimageKey appends the encoded storage preimage key onto dst.
func AppendStateStoragePreimageKey(dst []byte, owner common.Address, generation uint64, physicalKey []byte) []byte {
	return AppendStateStoragePreimageKeyByID(dst, owner.AccountID(), generation, physicalKey)
}

// AppendStateStoragePreimageKeyByID appends the encoded storage preimage key
// for ownerID onto dst without allocating when cap(dst) suffices.
func AppendStateStoragePreimageKeyByID(dst []byte, ownerID common.AccountID, generation uint64, physicalKey []byte) []byte {
	dst = append(dst, stateStoragePreimagePrefix...)
	dst = append(dst, ownerID[:]...)
	var genBuf [8]byte
	binary.BigEndian.PutUint64(genBuf[:], generation)
	dst = append(dst, genBuf[:]...)
	return append(dst, physicalKey...)
}

// StateStoragePreimageOwnerPrefix returns the iteration prefix for all storage
// preimage mappings belonging to (owner, generation).
func StateStoragePreimageOwnerPrefix(owner common.Address, generation uint64) []byte {
	out := make([]byte, 0, stateStoragePreimageHeaderLen)
	out = append(out, stateStoragePreimagePrefix...)
	id := owner.AccountID()
	out = append(out, id[:]...)
	var genBuf [8]byte
	binary.BigEndian.PutUint64(genBuf[:], generation)
	return append(out, genBuf[:]...)
}

// StateStoragePreimageContractPrefix returns the iteration prefix for all
// generations of storage preimage mappings belonging to owner.
func StateStoragePreimageContractPrefix(owner common.Address) []byte {
	out := make([]byte, 0, len(stateStoragePreimagePrefix)+common.AccountIDLength)
	out = append(out, stateStoragePreimagePrefix...)
	id := owner.AccountID()
	return append(out, id[:]...)
}

// ParseStateStoragePreimageKey decodes a physical sp1- key into owner AccountID,
// account-KV generation, and a borrowed slice of the 32B/48B physical row key.
func ParseStateStoragePreimageKey(key []byte) (ownerID common.AccountID, generation uint64, physicalKey []byte, ok bool) {
	if len(key) < stateStoragePreimageHeaderLen || !bytes.HasPrefix(key, stateStoragePreimagePrefix) {
		return common.AccountID{}, 0, nil, false
	}
	physLen := len(key) - stateStoragePreimageHeaderLen
	if !validStoragePreimagePhysicalKeyLen(physLen) {
		return common.AccountID{}, 0, nil, false
	}
	off := len(stateStoragePreimagePrefix)
	copy(ownerID[:], key[off:off+common.AccountIDLength])
	off += common.AccountIDLength
	generation = binary.BigEndian.Uint64(key[off : off+8])
	off += 8
	return ownerID, generation, key[off:], true
}

// WriteStateStoragePreimage writes one physical-row-key -> raw-32B-slot mapping.
func WriteStateStoragePreimage(db ethdb.KeyValueWriter, owner common.Address, generation uint64, physicalKey []byte, rawSlot common.Hash) error {
	if !validStoragePreimagePhysicalKeyLen(len(physicalKey)) {
		return fmt.Errorf("%w: got %d", errInvalidStoragePreimagePhysicalKey, len(physicalKey))
	}
	var keyBuf [stateStoragePreimageHeaderLen + StateStoragePreimageOptimizedKeyLen]byte
	k := AppendStateStoragePreimageKey(keyBuf[:0], owner, generation, physicalKey)
	return db.Put(k, rawSlot[:])
}

// ReadStateStoragePreimage resolves the original 32-byte TVM storage slot for
// (owner, generation, physicalKey). Returns (zero, false, nil) if absent.
func ReadStateStoragePreimage(db ethdb.KeyValueReader, owner common.Address, generation uint64, physicalKey []byte) (common.Hash, bool, error) {
	if !validStoragePreimagePhysicalKeyLen(len(physicalKey)) {
		return common.Hash{}, false, fmt.Errorf("%w: got %d", errInvalidStoragePreimagePhysicalKey, len(physicalKey))
	}
	var keyBuf [stateStoragePreimageHeaderLen + StateStoragePreimageOptimizedKeyLen]byte
	k := AppendStateStoragePreimageKey(keyBuf[:0], owner, generation, physicalKey)
	val, ok, err := readValueThenVerifyMiss(db, k, fmt.Sprintf("storage preimage %x", k), nil)
	if err != nil || !ok {
		return common.Hash{}, ok, err
	}
	if len(val) != common.HashLength {
		return common.Hash{}, false, fmt.Errorf("%w: got %d", errInvalidStoragePreimageValue, len(val))
	}
	return common.BytesToHash(val), true, nil
}

// HasAnyStateStoragePreimages reports whether db already contains at least one
// persisted sp1- storage preimage mapping.
func HasAnyStateStoragePreimages(db ethdb.Iteratee) (bool, error) {
	if db == nil {
		return false, nil
	}
	it := db.NewIterator(stateStoragePreimagePrefix, nil)
	defer it.Release()
	if it.Next() {
		return true, it.Error()
	}
	return false, it.Error()
}

// IterateStateStoragePreimages iterates all persisted storage preimage mappings
// for (owner, generation) in ascending physical-key order. The physicalKey slice
// passed to fn is copied and safe to retain.
func IterateStateStoragePreimages(db ethdb.Iteratee, owner common.Address, generation uint64, fn func(physicalKey []byte, rawSlot common.Hash) (bool, error)) error {
	prefix := StateStoragePreimageOwnerPrefix(owner, generation)
	it := db.NewIterator(prefix, nil)
	defer it.Release()
	for it.Next() {
		_, _, phys, ok := ParseStateStoragePreimageKey(it.Key())
		if !ok {
			return fmt.Errorf("%w: malformed key %x", errInvalidStoragePreimagePhysicalKey, it.Key())
		}
		val := it.Value()
		if len(val) != common.HashLength {
			return fmt.Errorf("%w: got %d", errInvalidStoragePreimageValue, len(val))
		}
		cont, err := fn(bytes.Clone(phys), common.BytesToHash(val))
		if err != nil {
			return err
		}
		if !cont {
			break
		}
	}
	return it.Error()
}

// IterateAllStateStoragePreimages scans every persisted sp1- storage preimage
// mapping in ascending (ownerID, generation, physicalKey) order.
func IterateAllStateStoragePreimages(db ethdb.Iteratee, fn func(ownerID common.AccountID, generation uint64, physicalKey []byte, rawSlot common.Hash) (bool, error)) error {
	it := db.NewIterator(stateStoragePreimagePrefix, nil)
	defer it.Release()
	for it.Next() {
		ownerID, gen, phys, ok := ParseStateStoragePreimageKey(it.Key())
		if !ok {
			return fmt.Errorf("%w: malformed key %x", errInvalidStoragePreimagePhysicalKey, it.Key())
		}
		val := it.Value()
		if len(val) != common.HashLength {
			return fmt.Errorf("%w: got %d", errInvalidStoragePreimageValue, len(val))
		}
		cont, err := fn(ownerID, gen, bytes.Clone(phys), common.BytesToHash(val))
		if err != nil {
			return err
		}
		if !cont {
			break
		}
	}
	return it.Error()
}
