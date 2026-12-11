package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	stateKVLatestPresencePrefix = 0x01
	stateKVLatestWordPrefix     = 0x02
	stateKVLatestUint64Prefix   = 0x03
)

// StateKVLatestStore is the mutable flat-latest database surface needed by
// state-domain history unwind and pruning helpers.
type StateKVLatestStore interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}

type stateKVLatestStore = StateKVLatestStore

// cachedNoCopyStateKVLatestReader is the optional layered-store fast path for
// the hot flat-latest lookup. Keeping the structured fields separate lets the
// store assemble the physical key in stack storage for overlay/cache hits;
// passing a prebuilt []byte here would make stateKVLatestKey allocate before
// the store has a chance to avoid it.
type cachedNoCopyStateKVLatestReader interface {
	GetNoCopyCachedStateKVLatest(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey []byte) ([]byte, error)
}

// stateKVLatestStructuredWriter is the write/delete counterpart. Layered
// stores whose native map key is a string can join the schema fields directly
// into that owned string instead of allocating a temporary []byte and then
// copying it again during Put/Delete.
type stateKVLatestStructuredWriter interface {
	PutStateKVLatest(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey, value []byte) error
	DeleteStateKVLatest(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey []byte) error
}

// stateKVLatestStructuredOwnedWriter retains a freshly encoded immutable value
// while still assembling the structured physical key without an intermediate
// byte slice. It is intentionally optional; ordinary writes preserve the
// defensive-copy contract of stateKVLatestStructuredWriter.
type stateKVLatestStructuredOwnedWriter interface {
	PutStateKVLatestOwnedValue(prefix []byte, accountID common.AccountID, generation uint64, domain uint16, logicalKey, value []byte) error
}

// stateKVLatestStructuredIteratee lets layered stores narrow an overlay scan by
// account without teaching the storage layer rawdb's private physical prefix.
// The returned iterator still exposes physical keys and therefore preserves
// the ordinary ethdb.Iterator contract used by the fallback below.
type stateKVLatestStructuredIteratee interface {
	NewStateKVLatestIterator(schemaPrefix []byte, accountID common.AccountID, physicalPrefix []byte) ethdb.Iterator
}

type StateKVLatestRow struct {
	Owner      common.Address
	Generation uint64
	Domain     kvdomains.KVDomain
	Key        []byte
	Value      []byte
}

type StateKVGenerationRow struct {
	Owner      common.Address
	Generation uint64
}

func WriteStateKVLatest(db ethdb.KeyValueWriter, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, value []byte) error {
	return WriteStateKVLatestEncoded(db, owner, generation, domain, logicalKey, EncodeStateKVLatestValue(value))
}

func EncodeStateKVLatestValue(value []byte) []byte {
	return AppendStateKVLatestValue(make([]byte, 0, StateKVLatestValueSize(value)), value)
}

// StateKVLatestValueSize returns the canonical envelope length without allocating.
func StateKVLatestValueSize(value []byte) int {
	if (len(value) == common.HashLength || len(value) == 8) && value[0] == 0 {
		return 1 + len(bytes.TrimLeft(value, "\x00"))
	}
	return 1 + len(value)
}

// AppendStateKVLatestValue appends the latest-state presence envelope to dst.
// Callers that repeatedly replace a captured value can pass dst[:0] to reuse
// its backing allocation; EncodeStateKVLatestValue remains the owning helper.
func AppendStateKVLatestValue(dst, value []byte) []byte {
	if (len(value) == common.HashLength || len(value) == 8) && value[0] == 0 {
		tag := byte(stateKVLatestWordPrefix)
		if len(value) == 8 {
			tag = stateKVLatestUint64Prefix
		}
		dst = append(dst, tag)
		return append(dst, bytes.TrimLeft(value, "\x00")...)
	}
	dst = append(dst, stateKVLatestPresencePrefix)
	return append(dst, value...)
}

// WriteStateKVLatestEncoded writes a value that is already encoded with the
// canonical latest-state envelope. State commit shares these exact bytes with
// physical source capture and avoids encoding each update twice.
func WriteStateKVLatestEncoded(db ethdb.KeyValueWriter, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, wrapped []byte) error {
	if err := ValidateStateKVLatestValue(wrapped); err != nil {
		return err
	}
	if writer, ok := db.(stateKVLatestStructuredWriter); ok {
		return writer.PutStateKVLatest(stateKVLatestPrefix, owner.AccountID(), generation, uint16(domain), logicalKey, wrapped)
	}
	return db.Put(stateKVLatestKey(owner, generation, domain, logicalKey), wrapped)
}

// WriteStateKVLatestEncodedOwned transfers an already encoded immutable value
// to writers that advertise an ownership-taking path. Fallback writers retain
// the normal copying Put semantics.
func WriteStateKVLatestEncodedOwned(db ethdb.KeyValueWriter, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey, wrapped []byte) error {
	if err := ValidateStateKVLatestValue(wrapped); err != nil {
		return err
	}
	if writer, ok := db.(stateKVLatestStructuredOwnedWriter); ok {
		return writer.PutStateKVLatestOwnedValue(stateKVLatestPrefix, owner.AccountID(), generation, uint16(domain), logicalKey, wrapped)
	}
	if writer, ok := db.(ownedValueWriter); ok {
		return writer.PutOwnedValue(stateKVLatestKey(owner, generation, domain, logicalKey), wrapped)
	}
	return WriteStateKVLatestEncoded(db, owner, generation, domain, logicalKey, wrapped)
}

// WriteStateKVLatestEncodedOwnedByKey transfers a prebuilt physical key and
// encoded value to ownership-aware writers. Batched state commit uses it with
// key slices packed into one immutable arena.
func WriteStateKVLatestEncodedOwnedByKey(db ethdb.KeyValueWriter, physicalKey, wrapped []byte) error {
	if err := ValidateStateKVLatestValue(wrapped); err != nil {
		return err
	}
	if writer, ok := db.(ownedKeyValueWriter); ok {
		return writer.PutOwnedKeyValue(physicalKey, wrapped)
	}
	if writer, ok := db.(ownedValueWriter); ok {
		return writer.PutOwnedValue(physicalKey, wrapped)
	}
	return db.Put(physicalKey, wrapped)
}

func ReadStateKVLatest(db ethdb.KeyValueReader, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) ([]byte, bool, error) {
	var scratch [common.HashLength]byte
	value, ok, err := ReadStateKVLatestNoCopyInto(db, owner, generation, domain, logicalKey, &scratch)
	if err != nil || !ok {
		return nil, ok, err
	}
	return append([]byte(nil), value...), true, nil
}

// ReadStateKVLatestNoCopy returns the unwrapped state value without a trailing
// defensive copy. The returned bytes may alias the reader's cache or overlay
// and must be consumed before the next database operation. Internal StateDB
// decode paths use it only for immediate protobuf or scalar decoding.
func ReadStateKVLatestNoCopy(db ethdb.KeyValueReader, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) ([]byte, bool, error) {
	return ReadStateKVLatestNoCopyInto(db, owner, generation, domain, logicalKey, nil)
}

// ReadStateKVLatestNoCopyInto is ReadStateKVLatestNoCopy that expands compact
// 32-byte word and 8-byte uint64 envelopes into caller-owned scratch storage
// instead of allocating a fresh byte slice on every read. Callers must consume
// the returned slice before reusing scratch or performing another database read.
func ReadStateKVLatestNoCopyInto(db ethdb.KeyValueReader, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte, scratch *[common.HashLength]byte) ([]byte, bool, error) {
	var raw []byte
	if reader, ok := db.(cachedNoCopyStateKVLatestReader); ok {
		var err error
		raw, err = reader.GetNoCopyCachedStateKVLatest(stateKVLatestPrefix, owner.AccountID(), generation, uint16(domain), logicalKey)
		if err != nil {
			// A native not-found result needs neither a physical key nor an error
			// context. Construct both only for errors that need the Has fallback
			// or a diagnostic; SLOAD reaches this branch frequently for absent
			// storage rows.
			if classifier, ok := db.(keyNotFoundClassifier); ok && classifier.IsKeyNotFound(err) {
				return nil, false, nil
			}
			context := fmt.Sprintf("state kv latest for %s generation %d domain %#04x", owner.Hex(), generation, uint16(domain))
			return verifyStateReadMiss(db, stateKVLatestKey(owner, generation, domain, logicalKey), context, err)
		}
	} else {
		context := fmt.Sprintf("state kv latest for %s generation %d domain %#04x", owner.Hex(), generation, uint16(domain))
		var ok bool
		var err error
		raw, ok, err = readStatePresentNoCopy(db, stateKVLatestKey(owner, generation, domain, logicalKey), context)
		if err != nil || !ok {
			return nil, ok, err
		}
	}
	value, err := decodeStateKVLatestValueNoCopyInto(raw, scratch)
	if err != nil {
		return nil, false, fmt.Errorf("%w for %s domain %#04x", err, owner.Hex(), uint16(domain))
	}
	return value, true, nil
}

// PrefetchStateKVLatest is the direct-admission counterpart of
// ReadStateKVLatestNoCopy for deterministic near-future reads.
func PrefetchStateKVLatest(db ethdb.KeyValueReader, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) ([]byte, bool, error) {
	context := fmt.Sprintf("state kv latest for %s generation %d domain %#04x", owner.Hex(), generation, uint16(domain))
	raw, ok, err := prefetchStatePresentNoCopy(db, stateKVLatestKey(owner, generation, domain, logicalKey), context)
	if err != nil || !ok {
		return nil, ok, err
	}
	value, err := decodeStateKVLatestValueNoCopy(raw)
	if err != nil {
		return nil, false, fmt.Errorf("%w for %s domain %#04x", err, owner.Hex(), uint16(domain))
	}
	return value, true, nil
}

func DeleteStateKVLatest(db ethdb.KeyValueWriter, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) error {
	if writer, ok := db.(stateKVLatestStructuredWriter); ok {
		return writer.DeleteStateKVLatest(stateKVLatestPrefix, owner.AccountID(), generation, uint16(domain), logicalKey)
	}
	return db.Delete(stateKVLatestKey(owner, generation, domain, logicalKey))
}

func IterateStateKVLatest(db ethdb.Iteratee, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalPrefix []byte, fn func(logicalKey, value []byte) (bool, error)) error {
	prefix := stateKVLatestLogicalPrefix(owner, generation, domain, logicalPrefix)
	headerLen := len(stateKVLatestDomainPrefix(owner, generation, domain))
	var it ethdb.Iterator
	if structured, ok := db.(stateKVLatestStructuredIteratee); ok {
		it = structured.NewStateKVLatestIterator(stateKVLatestPrefix, owner.AccountID(), prefix)
	} else {
		it = db.NewIterator(prefix, nil)
	}
	defer it.Release()
	for it.Next() {
		key := it.Key()
		if len(key) < headerLen || !bytes.HasPrefix(key, prefix) {
			continue
		}
		value, err := DecodeStateKVLatestValue(it.Value())
		if err != nil {
			return fmt.Errorf("%w for key %x", err, key)
		}
		cont, err := fn(append([]byte(nil), key[headerLen:]...), value)
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return it.Error()
}

// IterateStateKVLatestDomainGroup scans every committed latest-KV row for
// (owner, generation) whose 2-byte big-endian domain ID starts with
// domainHighByte (for example 0x02 for all account-local split domains
// 0x0200..0x02ff) in a single iterator pass. logicalKey is borrowed from the
// underlying iterator and valid only for the duration of fn.
func IterateStateKVLatestDomainGroup(db ethdb.Iteratee, owner common.Address, generation uint64, domainHighByte byte, fn func(domain kvdomains.KVDomain, logicalKey, value []byte) (bool, error)) error {
	prefix := stateKVLatestDomainGroupPrefix(owner, generation, domainHighByte)
	domainOff := len(stateKVLatestPrefix) + common.AccountIDLength + 8
	headerLen := domainOff + 2
	var it ethdb.Iterator
	if structured, ok := db.(stateKVLatestStructuredIteratee); ok {
		it = structured.NewStateKVLatestIterator(stateKVLatestPrefix, owner.AccountID(), prefix)
	} else {
		it = db.NewIterator(prefix, nil)
	}
	defer it.Release()
	for it.Next() {
		key := it.Key()
		if len(key) < headerLen || !bytes.HasPrefix(key, prefix) {
			continue
		}
		domain := kvdomains.KVDomain(binary.BigEndian.Uint16(key[domainOff:headerLen]))
		value, err := DecodeStateKVLatestValue(it.Value())
		if err != nil {
			return fmt.Errorf("%w for key %x", err, key)
		}
		cont, err := fn(domain, key[headerLen:], value)
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return it.Error()
}

func IterateStateKVLatestRows(db ethdb.Iteratee, fn func(StateKVLatestRow) (bool, error)) error {
	return IterateStateKVLatestRowsContext(context.Background(), db, fn)
}

// IterateStateKVLatestRowsContext is the cancellable form of
// IterateStateKVLatestRows. The context is checked around every iterator step
// so callers can stop even when their row filter matches no entries.
func IterateStateKVLatestRowsContext(ctx context.Context, db ethdb.Iteratee, fn func(StateKVLatestRow) (bool, error)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	it := db.NewIterator(stateKVLatestPrefix, nil)
	defer it.Release()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !it.Next() {
			break
		}
		if isStateKVLatestForeignKey(it.Key()) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		owner, generation, domain, logicalKey, ok := DecodeStateKVLatestKey(it.Key())
		if !ok {
			continue
		}
		value, err := DecodeStateKVLatestValue(it.Value())
		if err != nil {
			return fmt.Errorf("%w for key %x", err, it.Key())
		}
		cont, err := fn(StateKVLatestRow{
			Owner:      owner,
			Generation: generation,
			Domain:     domain,
			Key:        logicalKey,
			Value:      value,
		})
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return it.Error()
}

// Legacy hash-addressed trie nodes are exactly 32 bytes and share the same KV
// backend. The compact namespace has a 34-byte minimum key, so these unrelated
// hash keys are unambiguously outside this source even if their hash prefix
// happens to match kv3-. Do not skip other malformed source keys.
func isStateKVLatestForeignKey(key []byte) bool { return len(key) == common.HashLength }

func IterateStateKVLatestDomainRows(db ethdb.Iteratee, domain kvdomains.KVDomain, fn func(StateKVLatestRow) (bool, error)) error {
	return IterateStateKVLatestDomainRowsContext(context.Background(), db, domain, fn)
}

// IterateStateKVLatestDomainRowsContext is the cancellable form of
// IterateStateKVLatestDomainRows. Cancellation is observed while scanning
// non-matching domains, not only when fn is invoked.
func IterateStateKVLatestDomainRowsContext(ctx context.Context, db ethdb.Iteratee, domain kvdomains.KVDomain, fn func(StateKVLatestRow) (bool, error)) error {
	if !kvdomains.IsRegistered(domain) {
		return fmt.Errorf("state kv latest: unregistered domain %#04x", uint16(domain))
	}
	return IterateStateKVLatestRowsContext(ctx, db, func(row StateKVLatestRow) (bool, error) {
		if row.Domain != domain {
			return true, nil
		}
		return fn(row)
	})
}

func isValidStateKVLatestKey(key []byte) bool {
	headerLen := len(stateKVLatestPrefix) + common.AccountIDLength + 8 + 2
	if len(key) < headerLen || !bytes.HasPrefix(key, stateKVLatestPrefix) {
		return false
	}
	off := len(stateKVLatestPrefix) + common.AccountIDLength + 8
	return kvdomains.IsRegistered(kvdomains.KVDomain(binary.BigEndian.Uint16(key[off : off+2])))
}

func DecodeStateKVLatestKey(key []byte) (common.Address, uint64, kvdomains.KVDomain, []byte, bool) {
	headerLen := len(stateKVLatestPrefix) + common.AccountIDLength + 8 + 2
	if len(key) < headerLen || !bytes.HasPrefix(key, stateKVLatestPrefix) {
		return common.Address{}, 0, 0, nil, false
	}
	off := len(stateKVLatestPrefix)
	var id common.AccountID
	copy(id[:], key[off:off+common.AccountIDLength])
	off += common.AccountIDLength
	generation := binary.BigEndian.Uint64(key[off : off+8])
	off += 8
	domain := kvdomains.KVDomain(binary.BigEndian.Uint16(key[off : off+2]))
	if !kvdomains.IsRegistered(domain) {
		return common.Address{}, 0, 0, nil, false
	}
	off += 2
	return id.Address(common.AddressPrefixMainnet), generation, domain, append([]byte(nil), key[off:]...), true
}

// NewStateKVLatestOwnerPrefixIterator opens a lexicographic iterator over
// physical kv3- rows whose 20-byte AccountID starts with accountIDPrefix.
func NewStateKVLatestOwnerPrefixIterator(db ethdb.Iteratee, accountIDPrefix []byte) ethdb.Iterator {
	prefix := make([]byte, 0, len(stateKVLatestPrefix)+len(accountIDPrefix))
	prefix = append(prefix, stateKVLatestPrefix...)
	prefix = append(prefix, accountIDPrefix...)
	return db.NewIterator(prefix, nil)
}

// ParseStateKVLatestKeyNoCopy parses a physical kv3- key without allocating,
// borrowing logicalKey from key. Legacy 32-byte trie hash keys are rejected.
func ParseStateKVLatestKeyNoCopy(key []byte) (common.AccountID, uint64, kvdomains.KVDomain, []byte, bool) {
	if isStateKVLatestForeignKey(key) {
		return common.AccountID{}, 0, 0, nil, false
	}
	headerLen := len(stateKVLatestPrefix) + common.AccountIDLength + 8 + 2
	if len(key) < headerLen || !bytes.HasPrefix(key, stateKVLatestPrefix) {
		return common.AccountID{}, 0, 0, nil, false
	}
	off := len(stateKVLatestPrefix)
	var id common.AccountID
	copy(id[:], key[off:off+common.AccountIDLength])
	off += common.AccountIDLength
	generation := binary.BigEndian.Uint64(key[off : off+8])
	off += 8
	domain := kvdomains.KVDomain(binary.BigEndian.Uint16(key[off : off+2]))
	if !kvdomains.IsRegistered(domain) {
		return common.AccountID{}, 0, 0, nil, false
	}
	off += 2
	return id, generation, domain, key[off:], true
}

func DecodeStateKVLatestValue(raw []byte) ([]byte, error) {
	value, err := decodeStateKVLatestValueNoCopy(raw)
	if err != nil {
		return nil, err
	}
	if raw[0] == stateKVLatestWordPrefix || raw[0] == stateKVLatestUint64Prefix {
		// Compact words were already materialized into owned storage.
		return value, nil
	}
	return append([]byte(nil), value...), nil
}

// DecodeStateKVLatestValueNoCopy borrows ordinary payloads and materializes a
// compact word. The caller must not mutate a borrowed database/cache value.
func DecodeStateKVLatestValueNoCopy(raw []byte) ([]byte, error) {
	return decodeStateKVLatestValueNoCopy(raw)
}

func decodeStateKVLatestValueNoCopy(raw []byte) ([]byte, error) {
	return decodeStateKVLatestValueNoCopyInto(raw, nil)
}

func decodeStateKVLatestValueNoCopyInto(raw []byte, scratch *[common.HashLength]byte) ([]byte, error) {
	if err := ValidateStateKVLatestValue(raw); err != nil {
		return nil, err
	}
	if raw[0] == stateKVLatestWordPrefix || raw[0] == stateKVLatestUint64Prefix {
		// Canonical word envelopes save at least one byte. The empty suffix
		// is a present zero word; an ordinary present empty string has tag 1.
		width := common.HashLength
		if raw[0] == stateKVLatestUint64Prefix {
			width = 8
		}
		if scratch != nil {
			word := scratch[:width:width]
			clear(word)
			copy(word[width-len(raw)+1:], raw[1:])
			return word, nil
		}
		word := make([]byte, width)
		copy(word[width-len(raw)+1:], raw[1:])
		return word, nil
	}
	return raw[1:], nil
}

func ValidateStateKVLatestValue(raw []byte) error {
	if len(raw) == 0 {
		return fmt.Errorf("state kv latest: empty encoded value")
	}
	switch raw[0] {
	case stateKVLatestPresencePrefix:
		if (len(raw) == common.HashLength+1 || len(raw) == 9) && raw[1] == 0 {
			return fmt.Errorf("state kv latest: noncanonical uncompressed word")
		}
	case stateKVLatestWordPrefix, stateKVLatestUint64Prefix:
		width := common.HashLength
		if raw[0] == stateKVLatestUint64Prefix {
			width = 8
		}
		if len(raw) > width || len(raw) > 1 && raw[1] == 0 {
			return fmt.Errorf("state kv latest: noncanonical compact word")
		}
	default:
		return fmt.Errorf("state kv latest: bad presence prefix %#x", raw[0])
	}
	return nil
}

func DeleteStateKVLatestPrefix(db stateKVLatestStore, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalPrefix []byte) error {
	prefix := stateKVLatestLogicalPrefix(owner, generation, domain, logicalPrefix)
	return deleteStateKVPrefixByScan(db, prefix)
}

func DeleteStateKVLatestOwner(db stateKVLatestStore, owner common.Address) error {
	return deleteStateKVPrefixByScan(db, stateKVLatestOwnerPrefix(owner))
}

func WriteStateKVGeneration(db ethdb.KeyValueWriter, owner common.Address, generation uint64) error {
	return db.Put(stateKVGenerationKey(owner), EncodeStateKVGenerationValue(generation))
}

func EncodeStateKVGenerationValue(generation uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], generation)
	return append([]byte(nil), buf[:]...)
}

func ReadStateKVGeneration(db ethdb.KeyValueReader, owner common.Address) (uint64, bool, error) {
	key := stateKVGenerationKey(owner)
	data, ok, err := readStatePresentNoCopy(db, key, fmt.Sprintf("state kv generation for %s", owner.Hex()))
	if err != nil || !ok {
		return 0, ok, err
	}
	generation, err := DecodeStateKVGenerationValue(data)
	if err != nil {
		return 0, false, fmt.Errorf("%w for %s", err, owner.Hex())
	}
	return generation, true, nil
}

func DecodeStateKVGenerationValue(data []byte) (uint64, error) {
	if len(data) != 8 {
		return 0, fmt.Errorf("state kv generation: bad length %d", len(data))
	}
	return binary.BigEndian.Uint64(data), nil
}

func DeleteStateKVGeneration(db ethdb.KeyValueWriter, owner common.Address) error {
	return db.Delete(stateKVGenerationKey(owner))
}

func DecodeStateKVGenerationKey(key []byte) (common.Address, bool) {
	headerLen := len(stateKVGenerationPrefix)
	if len(key) != headerLen+common.AccountIDLength || !bytes.HasPrefix(key, stateKVGenerationPrefix) {
		return common.Address{}, false
	}
	var id common.AccountID
	copy(id[:], key[headerLen:])
	return id.Address(common.AddressPrefixMainnet), true
}

func IterateStateKVGeneration(db ethdb.Iteratee, ownerPrefix []byte, fn func(StateKVGenerationRow) (bool, error)) error {
	prefix := append(append([]byte{}, stateKVGenerationPrefix...), ownerPrefix...)
	it := db.NewIterator(prefix, nil)
	defer it.Release()
	for it.Next() {
		owner, ok := DecodeStateKVGenerationKey(it.Key())
		if !ok {
			continue
		}
		generation, err := DecodeStateKVGenerationValue(it.Value())
		if err != nil {
			return fmt.Errorf("%w for key %x", err, it.Key())
		}
		cont, err := fn(StateKVGenerationRow{Owner: owner, Generation: generation})
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return it.Error()
}

func deleteStateKVPrefixByScan(db stateKVLatestStore, prefix []byte) error {
	if deleter, ok := db.(ethdb.KeyValueRangeDeleter); ok {
		if err := deleter.DeleteRange(prefix, prefixUpperBound(prefix)); err == nil {
			return nil
		} else if !errors.Is(err, ethdb.ErrTooManyKeys) {
			return err
		}
	}
	return deleteStateKVPrefixByPointScan(db, prefix)
}

func deleteStateKVPrefixByPointScan(db stateKVLatestStore, prefix []byte) error {
	// Keep one iterator snapshot for the entire scan. Some pruning callers read
	// from the committed store while directing deletes into an uncommitted
	// batch. Reopening the iterator after every chunk would see the same keys
	// again in that setup and append duplicate deletes forever.
	it := db.NewIterator(prefix, nil)
	defer it.Release()
	// Delete and batch implementations synchronously copy the key before
	// returning. Feed the iterator view directly into the writer instead of
	// first allocating an owned copy for every history row. A native store gets
	// a bounded batch; layered pruning stores already direct Delete into their
	// own bounded writer and intentionally need not expose Batcher.
	if batcher, ok := db.(ethdb.Batcher); ok {
		batch := batcher.NewBatch()
		defer batch.Reset()
		pending := 0
		flush := func() error {
			if pending == 0 {
				return nil
			}
			if err := batch.Write(); err != nil {
				return err
			}
			batch.Reset()
			pending = 0
			return nil
		}
		for it.Next() {
			if err := batch.Delete(it.Key()); err != nil {
				return err
			}
			pending++
			if pending >= resetScanBatch {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := it.Error(); err != nil {
			return err
		}
		return flush()
	}
	for it.Next() {
		if err := db.Delete(it.Key()); err != nil {
			return err
		}
	}
	return it.Error()
}

// ReadStateKVLatestBefore returns the last logical row below exclusive upper.
// Both returned slices are owned. nil upper leaves the logical prefix unbounded.
func ReadStateKVLatestBefore(db ethdb.Iteratee, owner common.Address, generation uint64, domain kvdomains.KVDomain, prefix, upper []byte) ([]byte, []byte, bool, error) {
	physicalPrefix := stateKVLatestLogicalPrefix(owner, generation, domain, prefix)
	var physicalUpper []byte
	if upper != nil {
		physicalUpper = stateKVLatestKey(owner, generation, domain, upper)
	}
	key, encoded, ok, err := pointread.SeekBefore(db, physicalPrefix, physicalUpper)
	if err != nil || !ok {
		return nil, nil, false, err
	}
	value, err := DecodeStateKVLatestValue(encoded)
	if err != nil {
		return nil, nil, false, err
	}
	return bytes.Clone(key[len(stateKVLatestDomainPrefix(owner, generation, domain)):]), value, true, nil
}
