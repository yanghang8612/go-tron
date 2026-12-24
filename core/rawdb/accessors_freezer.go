// Freezer-side helpers used by the slice-3 background freezing goroutine.
//
// The runner package (core/freezer) needs to (a) read the raw KV bytes for
// every freezable kind at a given block number and (b) delete those rows
// from Pebble once they have been durably appended to ancient. Both
// concerns straddle the rawdb key-layout boundary, so the helpers live
// here next to the schema rather than reaching into private prefixes from
// outside the package.
//
// The freezer runner owns the num-keyed hot rows (`b-<num>`, `tib-<num>`) and
// the hash-keyed state-root row (`bsr-<hash>`), because the latter has an
// identical durable copy in the ancient `state_roots` table. Block/transaction
// hash lookup rows (`bh-<hash>`, `tx-<hash>`, `ti-<txid>`) still require a
// verified cold chain-index sidecar before they can leave Pebble.

package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/cockroachdb/pebble"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
)

// WriteAncientRestoreAlignmentBoundary records a verified snapshot-restored
// ancient head and canonical anchor block so DirectV2 freezing may bridge a
// single partial segment up to the next configured V2SegmentBlocks boundary.
func WriteAncientRestoreAlignmentBoundary(db ethdb.KeyValueWriter, head, anchorBlock uint64, anchorHash common.Hash) error {
	if db == nil {
		return errors.New("rawdb: nil database during write ancient restore alignment boundary")
	}
	if head == 0 || anchorHash == (common.Hash{}) {
		return errors.New("rawdb: invalid ancient restore alignment boundary")
	}
	var raw [16 + common.HashLength]byte
	binary.BigEndian.PutUint64(raw[0:8], head)
	binary.BigEndian.PutUint64(raw[8:16], anchorBlock)
	copy(raw[16:], anchorHash.Bytes())
	return db.Put(ancientRestoreAlignmentBoundaryKey, raw[:])
}

// ReadAncientRestoreAlignmentBoundary returns the verified snapshot-restored
// ancient alignment boundary if present.
func ReadAncientRestoreAlignmentBoundary(db ethdb.KeyValueReader) (head, anchorBlock uint64, anchorHash common.Hash, ok bool, err error) {
	if db == nil {
		return 0, 0, common.Hash{}, false, errors.New("rawdb: nil database during read ancient restore alignment boundary")
	}
	data, present, err := readPresentValue(db, ancientRestoreAlignmentBoundaryKey, "ancient restore alignment boundary")
	if err != nil || !present {
		return 0, 0, common.Hash{}, false, err
	}
	if len(data) != 16+common.HashLength {
		return 0, 0, common.Hash{}, false, fmt.Errorf("rawdb: malformed ancient restore alignment boundary length %d", len(data))
	}
	head = binary.BigEndian.Uint64(data[0:8])
	anchorBlock = binary.BigEndian.Uint64(data[8:16])
	anchorHash = common.BytesToHash(data[16:])
	if head == 0 || anchorHash == (common.Hash{}) {
		return 0, 0, common.Hash{}, false, errors.New("rawdb: malformed zero ancient restore alignment boundary")
	}
	return head, anchorBlock, anchorHash, true, nil
}

// DeleteAncientRestoreAlignmentBoundary clears the one-time snapshot restore
// alignment authorization after the bridge segment is durably published.
func DeleteAncientRestoreAlignmentBoundary(db ethdb.KeyValueWriter) error {
	if db == nil {
		return errors.New("rawdb: nil database during delete ancient restore alignment boundary")
	}
	return db.Delete(ancientRestoreAlignmentBoundaryKey)
}

// ReadBlockRaw returns the marshalled `corepb.Block` bytes stored under
// `b-<num>` in Pebble, or nil if no row exists. The freezer pass calls
// this on every block in the freeze range and forwards the bytes to
// `Freezer.ModifyAncients` via AppendRaw without re-encoding. Skipping the
// proto unmarshal/marshal round-trip costs the freezer goroutine about an
// order of magnitude less CPU per pass on Nile (~30 µs/block instead of
// ~300 µs/block at h≈10M).
//
// The returned slice is a fresh copy when the backing store is Pebble (its
// Get always returns a copy), so the freezer batch may safely retain it
// across the ModifyAncients call.
func ReadBlockRaw(db ethdb.KeyValueReader, number uint64) []byte {
	if cdb, ok := db.(*ChainDB); ok {
		if data, ok := readAncient(cdb, ancientBlocks, number); ok {
			return data
		}
	}
	data, err := db.Get(blockKey(number))
	if err != nil {
		return nil
	}
	return data
}

// ReadBlockRawStrict returns the raw block row at number and preserves freezer
// or hot-KV read errors. It does not decode the block; callers that need to
// validate the proto and key number should use ReadBlockStrict.
func ReadBlockRawStrict(db ethdb.KeyValueReader, number uint64) ([]byte, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during read block raw")
	}
	var cdb *ChainDB
	if chainDB, ok := db.(*ChainDB); ok {
		if chainDB == nil {
			return nil, false, fmt.Errorf("rawdb: nil database during read block raw")
		}
		cdb = chainDB
		data, ok, err := readAncientStrict(cdb, ancientBlocks, number)
		if err != nil || ok {
			return data, ok, err
		}
	}
	key := blockKey(number)
	kv := unwrapFreezerPresenceReader(db, cdb)
	if reader, ok := kv.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		data, found, err := reader.GetWithPresence(key)
		if err != nil || found {
			return data, found, err
		}
		// Close the concurrent freeze TOCTOU window where a background pass
		// publishes an ancient segment and deletes hot `b-<num>` between our
		// initial ancient miss and the hot lookup above.
		if cdb != nil {
			return readAncientStrict(cdb, ancientBlocks, number)
		}
		return nil, false, nil
	}
	exists, err := db.Has(key)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		if cdb != nil {
			return readAncientStrict(cdb, ancientBlocks, number)
		}
		return nil, false, nil
	}
	data, err := db.Get(key)
	if err != nil {
		if cdb != nil {
			if ancientData, ok, ancientErr := readAncientStrict(cdb, ancientBlocks, number); ancientErr != nil || ok {
				return ancientData, ok, ancientErr
			}
		}
		return nil, false, err
	}
	return data, true, nil
}

// ReadTransactionInfosRaw returns the marshalled `corepb.TransactionRet`
// bytes stored under `tib-<num>` in Pebble, or nil if the row is absent.
// Same fast-path rationale as ReadBlockRaw: avoid round-tripping the proto
// for blocks that will be appended to ancient verbatim.
//
// Slice-1 of the freezer design includes tx-info-per-block in the frozen
// kinds; the per-tx index (`ti-<txid>`) and tx-hash reverse index
// (`tx-<hash>`) remain hot, so they intentionally do not have a *Raw
// counterpart here.
func ReadTransactionInfosRaw(db ethdb.KeyValueReader, number uint64) []byte {
	if cdb, ok := db.(*ChainDB); ok {
		if data, ok := readAncient(cdb, ancientTxInfos, number); ok {
			return data
		}
	}
	data, err := db.Get(txInfoBlockKey(number))
	if err != nil {
		return nil
	}
	return data
}

func unwrapFreezerPresenceReader(db ethdb.KeyValueReader, cdb *ChainDB) ethdb.KeyValueReader {
	if cdb != nil && cdb.KeyValueStore != nil {
		return cdb.KeyValueStore
	}
	if view, ok := db.(*ChainDBReadView); ok && view != nil && view.reader != nil {
		return view.reader
	}
	return db
}

// ReadTransactionInfosRawStrict returns the raw per-block TransactionRet row
// and preserves freezer/hot-KV read errors. A missing row is not an error:
// old empty-block fixtures and pre-backfill data can legitimately lack tx-info
// coverage, and freezer validation decides whether that is acceptable for the
// corresponding block body.
func ReadTransactionInfosRawStrict(db ethdb.KeyValueReader, number uint64) ([]byte, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during read transaction infos raw")
	}
	var cdb *ChainDB
	if chainDB, ok := db.(*ChainDB); ok {
		if chainDB == nil {
			return nil, false, fmt.Errorf("rawdb: nil database during read transaction infos raw")
		}
		cdb = chainDB
		data, ok, err := readAncientStrict(cdb, ancientTxInfos, number)
		if err != nil || ok {
			return data, ok, err
		}
	}
	key := txInfoBlockKey(number)
	kv := unwrapFreezerPresenceReader(db, cdb)
	if reader, ok := kv.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		data, found, err := reader.GetWithPresence(key)
		if err != nil || found {
			return data, found, err
		}
		// Close the concurrent freeze TOCTOU window where a background pass
		// publishes an ancient segment and deletes hot `tib-<num>` between our
		// initial ancient miss and the hot lookup above.
		if cdb != nil {
			return readAncientStrict(cdb, ancientTxInfos, number)
		}
		return nil, false, nil
	}
	exists, err := db.Has(key)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		if cdb != nil {
			return readAncientStrict(cdb, ancientTxInfos, number)
		}
		return nil, false, nil
	}
	data, err := db.Get(key)
	if err != nil {
		// Only retry ancient when Get itself reports a positively classified
		// missing-key error (concurrent freeze between Has and Get); never mask
		// an unclassified/genuine hot-KV I/O error even if the key also vanished.
		if cdb != nil && isHotKeyNotFoundError(kv, err) {
			if ancientData, ok, ancientErr := readAncientStrict(cdb, ancientTxInfos, number); ancientErr != nil || ok {
				return ancientData, ok, ancientErr
			}
		}
		return nil, false, err
	}
	return data, true, nil
}

const maxHotKeyNotFoundUnwrapSteps = 64

func inspectSingleCauseErrorChain(err error, budget *int) (multi []error, hasMulti bool, leaf error, truncated bool) {
	leaf = err
	cur := err
	for cur != nil {
		if *budget <= 0 {
			return nil, false, leaf, true
		}
		*budget--
		if m, ok := cur.(interface{ Unwrap() []error }); ok {
			return m.Unwrap(), true, leaf, false
		}
		leaf = cur
		wrapped, ok := cur.(interface{ Unwrap() error })
		if !ok {
			return nil, false, leaf, false
		}
		next := wrapped.Unwrap()
		if next == nil {
			return nil, false, leaf, false
		}
		cur = next
	}
	return nil, false, leaf, false
}

func isGenericNotFoundMessage(msg string) bool {
	return msg == "not found" || msg == "leveldb: not found" || msg == "pebble: not found"
}

func isHotKeyNotFoundError(kv ethdb.KeyValueReader, getErr error) bool {
	budget := maxHotKeyNotFoundUnwrapSteps
	return isHotKeyNotFoundErrorBounded(kv, getErr, &budget)
}

func isHotKeyNotFoundErrorBounded(kv ethdb.KeyValueReader, getErr error, budget *int) bool {
	if getErr == nil || *budget <= 0 {
		return false
	}
	// Reject multi-cause joined errors (e.g. errors.Join(pebble.ErrNotFound, ioErr),
	// raw or wrapped) unless at least one non-nil cause is present and EVERY
	// non-nil cause independently establishes key absence within the shared
	// traversal budget.
	errs, hasMulti, leaf, truncated := inspectSingleCauseErrorChain(getErr, budget)
	if truncated {
		return false
	}
	if hasMulti {
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isHotKeyNotFoundErrorBounded(kv, sub, budget) {
				return false
			}
		}
		return hasNonNil
	}
	// Single-cause chain: pass the original unmodified getErr so wrapped
	// sentinels like cockroachdb/errors-backed pebble.ErrNotFound keep their
	// full sentinel identity for both kv.IsKeyNotFound and errors.Is.
	if checker, ok := kv.(interface{ IsKeyNotFound(error) bool }); ok {
		return checker.IsKeyNotFound(getErr)
	}
	if errors.Is(getErr, pebble.ErrNotFound) {
		return true
	}
	if isGenericNotFoundMessage(getErr.Error()) {
		return true
	}
	return leaf != nil && isGenericNotFoundMessage(leaf.Error())
}

// WriteTransactionInfosRaw stores a pre-marshalled `corepb.TransactionRet`
// blob under `tib-<num>` without decoding or validating it. Normal execution
// and backfill paths must use one of the validated typed writers instead;
// this helper exists for raw snapshot/freezer replay and corruption fixtures
// that intentionally need to preserve bytes at the schema boundary.
func WriteTransactionInfosRaw(db ethdb.KeyValueWriter, number uint64, data []byte) error {
	return db.Put(txInfoBlockKey(number), data)
}

// ReadBlockHashByNumber returns the canonical block hash for the given block
// number. When the caller passes a ChainDB, this walks the normal ReadBlock
// path, so frozen block bodies are served from ancient and hot bodies from KV.
// Plain KV readers keep the original hot-only path.
//
// The freezer pass uses this to resolve the `bsr-<hash>` key for each
// block in the freeze range — `bsr-<hash>` is the hash-keyed state-root
// row that the freezer copies into the num-keyed `state_roots` ancient
// table. Once the freezer has caught up the row also gets deleted from
// Pebble.
//
// Cost: one Pebble Get + one proto Unmarshal + Hash() per call. Hot enough
// for a per-block freezer pass; not intended for VM/RPC hot paths.
func ReadBlockHashByNumber(db ethdb.KeyValueReader, number uint64) common.Hash {
	if cdb, ok := db.(*ChainDB); ok {
		block := ReadBlock(cdb, number)
		if block == nil {
			return common.Hash{}
		}
		return block.Hash()
	}
	data, err := db.Get(blockKey(number))
	if err != nil {
		return common.Hash{}
	}
	block, err := types.UnmarshalBlock(data)
	if err != nil {
		return common.Hash{}
	}
	return block.Hash()
}

// ReadBlockHashByNumberStrict returns the canonical block hash for number and
// preserves block-row read/decode errors. It is intended for verifier paths
// that must distinguish "canonical body missing" from "canonical body corrupt".
// It extracts BlockHeader via BlockHashFromRaw (with BlockIDFromRaw fallback for
// non-canonical protobuf field order) instead of unmarshaling transactions.
func ReadBlockHashByNumberStrict(db ethdb.KeyValueReader, number uint64) (common.Hash, bool, error) {
	data, ok, err := ReadBlockRawStrict(db, number)
	if err != nil || !ok {
		return common.Hash{}, ok, err
	}
	hash, scanErr := types.BlockHashFromRaw(data)
	if scanErr == nil && binary.BigEndian.Uint64(hash[:8]) == number {
		return hash, true, nil
	}
	id, err := types.BlockIDFromRaw(data)
	if err != nil {
		return common.Hash{}, true, fmt.Errorf("rawdb: block %d decode during read block hash: %w", number, err)
	}
	if id.Num != number {
		return common.Hash{}, true, fmt.Errorf("rawdb: block hash lookup row %d contains block number %d", number, id.Num)
	}
	return id.Hash, true, nil
}

// ReadBlockStateRootRaw returns the raw 32-byte state root stored under
// `bsr-<hash>`, or nil if absent. Used by the freezer pass to copy the
// row into the `state_roots` ancient table verbatim.
func ReadBlockStateRootRaw(db ethdb.KeyValueReader, hash common.Hash) []byte {
	data, err := db.Get(blockStateRootKey(hash.Bytes()))
	if err == nil && len(data) == common.HashLength {
		return data
	}
	if cdb, ok := db.(*ChainDB); ok {
		numPtr := ReadBlockNumber(cdb, hash)
		if numPtr == nil {
			return nil
		}
		if data, ok := readAncient(cdb, ancientStateRoots, *numPtr); ok && len(data) == common.HashLength {
			return data
		}
	}
	return nil
}

// ReadBlockStateRootRawStrict returns the raw 32-byte state root for hash and
// reports whether a state-root row was found. Unlike ReadBlockStateRootRaw, it
// surfaces malformed hot rows, malformed ancient rows, and cold chain-index
// lookup errors instead of folding them into "missing".
func ReadBlockStateRootRawStrict(db ethdb.KeyValueReader, hash common.Hash) ([]byte, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during read block state root")
	}
	var cdb *ChainDB
	if chainDB, ok := db.(*ChainDB); ok {
		if chainDB == nil {
			return nil, false, fmt.Errorf("rawdb: nil database during read block state root")
		}
		cdb = chainDB
	}
	key := blockStateRootKey(hash.Bytes())
	kv := unwrapFreezerPresenceReader(db, cdb)
	if reader, ok := kv.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		data, found, err := reader.GetWithPresence(key)
		if err != nil {
			return nil, false, err
		}
		if found {
			if len(data) != common.HashLength {
				return nil, true, fmt.Errorf("rawdb: block state root %x has length %d, want %d", hash.Bytes(), len(data), common.HashLength)
			}
			return data, true, nil
		}
	} else {
		exists, err := db.Has(key)
		if err != nil {
			return nil, false, err
		}
		if exists {
			data, err := db.Get(key)
			if err != nil {
				return nil, false, err
			}
			if len(data) != common.HashLength {
				return nil, true, fmt.Errorf("rawdb: block state root %x has length %d, want %d", hash.Bytes(), len(data), common.HashLength)
			}
			return data, true, nil
		}
	}

	if cdb == nil {
		return nil, false, nil
	}
	num, ok, err := ReadBlockNumberStrict(cdb, hash)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	return readAncientBlockStateRootRawStrict(cdb, hash, num)
}

func readAncientBlockStateRootRawStrict(db *ChainDB, hash common.Hash, number uint64) ([]byte, bool, error) {
	if db == nil || db.AncientReader == nil {
		return nil, false, nil
	}
	exists, err := db.HasAncient(ancientStateRoots, number)
	if err != nil {
		if errors.Is(err, ErrNotInAncient) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !exists {
		return nil, false, nil
	}
	data, err := db.Ancient(ancientStateRoots, number)
	if err != nil {
		if errors.Is(err, ErrNotInAncient) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if len(data) != common.HashLength {
		return nil, true, fmt.Errorf("rawdb: ancient block state root %x at block %d has length %d, want %d", hash.Bytes(), number, len(data), common.HashLength)
	}
	return data, true, nil
}

// DeleteFrozenBlockRange removes the hot Pebble rows that the slice-3
// freezer has just copied into ancient: `b-<num>` (block proto) and
// `tib-<num>` (tx-info-per-block) for every num in [lo, hi].
//
// `bh-<hash>`, `bsr-<hash>`, `tx-<hash>`, and `ti-<txid>` are intentionally
// left to the chain-lookup prune lifecycle because deleting them safely
// requires a verified chain-index sidecar. This helper stays narrow so the
// freezer writer only deletes rows it copied in the same pass.
//
// Implementation: one atomic batch containing two DeleteRange calls — one per
// prefix — wrapping the half-open `[prefix||lo, prefix||(hi+1))` window.
// Keeping both tombstones in the same commit prevents a crash from deleting
// b-* while permanently leaving tib-* behind. Stores without batch support
// use the same two range deletes as a compatibility fallback.
//
// hi is INCLUSIVE: a caller wanting "every block strictly below cutoff"
// passes (lo, cutoff-1). Returns silently when lo > hi (no rows to drop).
func DeleteFrozenBlockRange(db ethdb.KeyValueStore, lo, hi uint64) error {
	if db == nil {
		return errors.New("rawdb: nil database while deleting frozen block range")
	}
	if lo > hi {
		return nil
	}
	if batcher, ok := db.(ethdb.Batcher); ok {
		batch := batcher.NewBatch()
		defer batch.Close()
		if err := deleteFrozenBlockRows(batch, lo, hi); err != nil {
			return err
		}
		return batch.Write()
	}
	return deleteFrozenBlockRows(db, lo, hi)
}

// HasHotFrozenBlockRows probes only the canonical Pebble rows for a frozen
// block boundary. It deliberately does not consult ancient fallbacks: the
// freezer runner uses it to detect duplicate b-* or tib-* rows left after an
// interrupted hot cleanup.
func HasHotFrozenBlockRows(db ethdb.KeyValueReader, number uint64) (block, txInfos bool, err error) {
	if db == nil {
		return false, false, errors.New("rawdb: nil database while probing frozen hot rows")
	}
	block, err = db.Has(blockKey(number))
	if err != nil {
		return false, false, err
	}
	txInfos, err = db.Has(txInfoBlockKey(number))
	if err != nil {
		return false, false, err
	}
	return block, txInfos, nil
}

// HasHotBlockStateRoot probes only the canonical Pebble `bsr-<hash>` row for a
// frozen block without consulting ancient fallbacks.
func HasHotBlockStateRoot(db ethdb.KeyValueReader, hash common.Hash) (bool, error) {
	if db == nil {
		return false, errors.New("rawdb: nil database while probing hot block state root")
	}
	return db.Has(blockStateRootKey(hash.Bytes()))
}

// ReadHotBlockStateRootRaw reads only the canonical Pebble `bsr-<hash>` row
// without consulting ancient fallbacks. Returns (nil, false, nil) when absent
// and fails closed if a stored hot row is not exactly 32 bytes (R25-P1-8).
func ReadHotBlockStateRootRaw(db ethdb.KeyValueReader, hash common.Hash) ([]byte, bool, error) {
	if db == nil {
		return nil, false, errors.New("rawdb: nil database while reading hot block state root")
	}
	raw, err := db.Get(blockStateRootKey(hash.Bytes()))
	if err != nil {
		if isHotKeyNotFoundError(db, err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if len(raw) != common.HashLength {
		return nil, false, fmt.Errorf("rawdb: hot block state root %s has invalid length %d, want %d", hash.Hex(), len(raw), common.HashLength)
	}
	return raw, true, nil
}

// FirstHotFrozenBlockInRange returns the lowest block number in [lo, hi] that
// still has a hot `b-<num>` or `tib-<num>` row in db using two single-step
// iterator seeks (O(log N)), allowing crash-leftover reconciliation to avoid
// re-verifying already-swept historical prefixes (R24-P2-6).
func FirstHotFrozenBlockInRange(db ethdb.Iteratee, lo, hi uint64) (uint64, bool, error) {
	if db == nil {
		return 0, false, errors.New("rawdb: nil database while scanning frozen hot range")
	}
	if lo > hi {
		return 0, false, nil
	}
	var startBuf [8]byte
	binary.BigEndian.PutUint64(startBuf[:], lo)
	var (
		best  uint64
		found bool
	)
	for _, prefix := range [][]byte{blockPrefix, txInfoBlockPrefix} {
		wantLen := len(prefix) + 8
		it := db.NewIterator(prefix, startBuf[:])
		for it.Next() {
			k := it.Key()
			if len(k) != wantLen || !bytes.HasPrefix(k, prefix) {
				continue
			}
			num := binary.BigEndian.Uint64(k[len(prefix):])
			if num >= lo && num <= hi {
				if !found || num < best {
					best = num
					found = true
				}
			}
			break
		}
		err := it.Error()
		it.Release()
		if err != nil {
			return 0, false, err
		}
	}
	return best, found, nil
}

func deleteFrozenBlockRanges(db ethdb.KeyValueRangeDeleter, lo, hi uint64) error {
	endBlock := hi + 1
	// When hi == MaxUint64 the +1 overflows; that's only reachable via a
	// caller passing the sentinel, which the slice-3 runner never does.
	// Guard anyway so an integration test that pokes the edge cases
	// doesn't trip a panic.
	if endBlock < hi {
		endBlock = hi
	}
	if err := db.DeleteRange(blockKey(lo), blockKey(endBlock)); err != nil {
		return err
	}
	if err := db.DeleteRange(txInfoBlockKey(lo), txInfoBlockKey(endBlock)); err != nil {
		return err
	}
	return nil
}

// DeleteFrozenBlockRangeWithStateRoots removes frozen number-keyed block rows
// plus their hash-keyed state-root rows and self-identifying `bh-<hash>` rows.
// The caller must provide exactly the canonical block hashes for [lo, hi],
// after the same blocks and roots are durable in ancient storage. A `bh-<hash>`
// row is deleted only when hash[0:8] encodes its block number (true for every
// canonical TRON BlockID), preserving ReadBlockNumberStrict's ancient fallback
// while keeping any non-standard synthetic test hashes intact.
func DeleteFrozenBlockRangeWithStateRoots(db ethdb.KeyValueStore, lo, hi uint64, blockHashes []common.Hash) error {
	return DeleteFrozenBlockRangeWithSelectiveStateRoots(db, lo, hi, blockHashes, blockHashes)
}

// DeleteFrozenBlockRangeWithSelectiveStateRoots removes frozen number-keyed
// block rows (`b-<num>`, `tib-<num>`) for [lo, hi], self-identifying
// `bh-<hash>` rows for blockHashes, and ONLY the `bsr-<hash>` rows listed in
// stateRootHashes so blocks whose ancient state_roots entry is an empty
// placeholder preserve any valid hot `bsr-<hash>` copy (R25-P1-8).
func DeleteFrozenBlockRangeWithSelectiveStateRoots(db ethdb.KeyValueStore, lo, hi uint64, blockHashes []common.Hash, stateRootHashes []common.Hash) error {
	if db == nil {
		return errors.New("rawdb: nil database while deleting frozen block range")
	}
	if lo > hi {
		return nil
	}
	if len(blockHashes) == 0 || uint64(len(blockHashes)-1) != hi-lo {
		return fmt.Errorf("rawdb: frozen block state-root hashes %d do not cover range [%d,%d]", len(blockHashes), lo, hi)
	}
	if batcher, ok := db.(ethdb.Batcher); ok {
		batch := batcher.NewBatch()
		defer batch.Close()
		if err := deleteFrozenBlockRows(batch, lo, hi); err != nil {
			return err
		}
		for _, hash := range stateRootHashes {
			if err := batch.Delete(blockStateRootKey(hash.Bytes())); err != nil {
				return err
			}
		}
		for i, hash := range blockHashes {
			if binary.BigEndian.Uint64(hash[:8]) == lo+uint64(i) {
				if err := batch.Delete(blockHashKey(hash.Bytes())); err != nil {
					return err
				}
			}
		}
		return batch.Write()
	}
	if err := DeleteFrozenBlockRange(db, lo, hi); err != nil {
		return err
	}
	for _, hash := range stateRootHashes {
		if err := db.Delete(blockStateRootKey(hash.Bytes())); err != nil {
			return err
		}
	}
	for i, hash := range blockHashes {
		if binary.BigEndian.Uint64(hash[:8]) == lo+uint64(i) {
			if err := db.Delete(blockHashKey(hash.Bytes())); err != nil {
				return err
			}
		}
	}
	return nil
}

// BlockHashRangeBounds returns the half-open `bh-` key range covering all TRON
// BlockIDs whose big-endian height prefix lies in [lo, hi].
func BlockHashRangeBounds(lo, hi uint64) (start, limit []byte) {
	var loBuf [8]byte
	binary.BigEndian.PutUint64(loBuf[:], lo)
	start = append(append([]byte(nil), blockHashPrefix...), loBuf[:]...)
	if hi == math.MaxUint64 {
		limit = append([]byte(nil), blockHashPrefix...)
		limit[len(limit)-1]++
		return start, limit
	}
	var hiBuf [8]byte
	binary.BigEndian.PutUint64(hiBuf[:], hi+1)
	limit = append(append([]byte(nil), blockHashPrefix...), hiBuf[:]...)
	return start, limit
}

// DeleteFrozenBlockHashesInRange removes legacy hot `bh-<hash>` rows for
// frozen heights in [lo, hi] whose key height prefix matches their stored
// 8-byte block number. When every key in [start, limit) satisfies that
// invariant and db supports DeleteRange, a single range tombstone deletes the
// entire slice without reading ancient block bodies. Any non-standard synthetic
// row with mismatched prefix/value is left untouched via the batch fallback.
func DeleteFrozenBlockHashesInRange(db ethdb.KeyValueStore, lo, hi uint64) (deleted uint64, usedRangeDelete bool, err error) {
	if db == nil {
		return 0, false, errors.New("rawdb: nil database while deleting frozen block hashes")
	}
	if lo > hi {
		return 0, false, nil
	}
	start, limit := BlockHashRangeBounds(lo, hi)
	var loBuf [8]byte
	binary.BigEndian.PutUint64(loBuf[:], lo)

	matchesBlockHash := func(k, v []byte) bool {
		if len(k) != len(blockHashPrefix)+common.HashLength || len(v) != 8 {
			return false
		}
		prefixNum := binary.BigEndian.Uint64(k[len(blockHashPrefix) : len(blockHashPrefix)+8])
		valNum := binary.BigEndian.Uint64(v)
		return prefixNum == valNum && valNum >= lo && valNum <= hi
	}

	var count uint64
	allSafe := true
	it := db.NewIterator(blockHashPrefix, loBuf[:])
	for it.Next() {
		k := it.Key()
		if hi < math.MaxUint64 && bytes.Compare(k, limit) >= 0 {
			break
		}
		if !matchesBlockHash(k, it.Value()) {
			allSafe = false
			break
		}
		count++
	}
	iterErr := it.Error()
	it.Release()
	if iterErr != nil {
		return 0, false, iterErr
	}
	if allSafe && count == 0 {
		return 0, false, nil
	}
	if allSafe {
		if rangeDeleter, ok := db.(ethdb.KeyValueRangeDeleter); ok {
			if err := rangeDeleter.DeleteRange(start, limit); err != nil {
				return 0, false, err
			}
			return count, true, nil
		}
	}

	// Fallback when db has no range deleter or a non-standard row exists in
	// [start, limit): batch-delete only verified self-identifying rows.
	const flushThreshold = 16384
	var batch ethdb.Batch
	var pending int
	if batcher, ok := db.(ethdb.Batcher); ok {
		batch = batcher.NewBatch()
		defer batch.Close()
	}
	flush := func() error {
		if batch == nil || pending == 0 {
			return nil
		}
		if err := batch.Write(); err != nil {
			return err
		}
		batch.Reset()
		pending = 0
		return nil
	}
	it2 := db.NewIterator(blockHashPrefix, loBuf[:])
	defer it2.Release()
	for it2.Next() {
		k := it2.Key()
		if hi < math.MaxUint64 && bytes.Compare(k, limit) >= 0 {
			break
		}
		if !matchesBlockHash(k, it2.Value()) {
			continue
		}
		keyCopy := append([]byte(nil), k...)
		if batch != nil {
			if err := batch.Delete(keyCopy); err != nil {
				return deleted, false, err
			}
			pending++
			if pending >= flushThreshold {
				if err := flush(); err != nil {
					return deleted, false, err
				}
			}
		} else if err := db.Delete(keyCopy); err != nil {
			return deleted, false, err
		}
		deleted++
	}
	if err := it2.Error(); err != nil {
		return deleted, false, err
	}
	if err := flush(); err != nil {
		return deleted, false, err
	}
	return deleted, false, nil
}

// HasAnyHotBlockStateRootInRange reports whether any hot `bsr-<hash>` row
// exists in db whose TRON BlockID big-endian height prefix lies in [lo, hi]
// using a single O(1) prefix seek. Used by rolling block expiry so preserved
// placeholder-backed state roots are still cleaned before ancient expiry even
// when StageChainFreezerStateRootPrune already passed hi, while healthy
// already-pruned segments emit zero tombstones (R26-P2-5).
func HasAnyHotBlockStateRootInRange(db ethdb.Iteratee, lo, hi uint64) (bool, error) {
	if db == nil || lo > hi {
		return false, nil
	}
	var loBuf [8]byte
	binary.BigEndian.PutUint64(loBuf[:], lo)
	it := db.NewIterator(blockStateRootPrefix, loBuf[:])
	defer it.Release()
	if !it.Next() {
		return false, it.Error()
	}
	k := it.Key()
	if err := it.Error(); err != nil {
		return false, err
	}
	if hi == math.MaxUint64 {
		return true, nil
	}
	var limitBuf [4 + 8]byte
	copy(limitBuf[:], blockStateRootPrefix)
	binary.BigEndian.PutUint64(limitBuf[len(blockStateRootPrefix):], hi+1)
	return bytes.Compare(k, limitBuf[:len(blockStateRootPrefix)+8]) < 0, nil
}

// DeleteFrozenBlockStateRoots removes only hash-keyed state-root rows whose
// ancient copies are already known durable. It is used to incrementally clean
// bsr- rows left by freezer versions that predate the combined freezer delete
// batch. The caller owns the coverage proof and stage progress update.
func DeleteFrozenBlockStateRoots(db ethdb.KeyValueStore, blockHashes []common.Hash) error {
	if db == nil {
		return errors.New("rawdb: nil database while deleting frozen block state roots")
	}
	if len(blockHashes) == 0 {
		return nil
	}
	if batcher, ok := db.(ethdb.Batcher); ok {
		batch := batcher.NewBatch()
		defer batch.Close()
		for _, hash := range blockHashes {
			if err := batch.Delete(blockStateRootKey(hash.Bytes())); err != nil {
				return err
			}
		}
		return batch.Write()
	}
	for _, hash := range blockHashes {
		if err := db.Delete(blockStateRootKey(hash.Bytes())); err != nil {
			return err
		}
	}
	return nil
}

func deleteFrozenBlockRows(writer ethdb.KeyValueWriter, lo, hi uint64) error {
	if rangeDeleter, ok := writer.(ethdb.KeyValueRangeDeleter); ok {
		return deleteFrozenBlockRanges(rangeDeleter, lo, hi)
	}
	for number := lo; ; number++ {
		if err := writer.Delete(blockKey(number)); err != nil {
			return err
		}
		if err := writer.Delete(txInfoBlockKey(number)); err != nil {
			return err
		}
		if number == hi {
			return nil
		}
	}
}

// BlockRangeBounds returns the prefix-encoded `b-<num>` half-open key
// bounds covering [lo, hi]. Used by the slice-3 freezer runner to call
// Pebble's `Compact(start, limit)` over the range it just deleted so the
// LSM reclaims the freed space promptly.
//
// The bounds are byte-identical to what DeleteFrozenBlockRange would use
// against the `b-` prefix; exposing them separately lets the runner trigger
// compaction without re-deleting (Compact is idempotent — re-running it
// over a fully-compacted range is harmless but wastes IO).
func BlockRangeBounds(lo, hi uint64) (start, limit []byte) {
	endBlock := hi + 1
	if endBlock < hi {
		endBlock = hi
	}
	return blockKey(lo), blockKey(endBlock)
}

// BlockRangeSettledBounds returns inclusive-end Pebble bounds covering
// [lo, hi] whose upper bound `b-<hi>\x00` stays strictly below `b-<hi+1>`.
// Used by Pebble EstimateDiskUsage and deferred Compacts so an inclusive upper
// bound never overlaps the active memtable or SSTs starting at block hi+1.
func BlockRangeSettledBounds(lo, hi uint64) (start, end []byte) {
	return blockKey(lo), append(blockKey(hi), 0)
}

// TxInfoBlockRangeBounds returns the prefix-encoded `tib-<num>` half-open key
// bounds covering [lo, hi]. The freezer compacts this range independently from
// b-* because the two keyspaces are not adjacent and transaction receipts are
// commonly the larger of the two datasets.
func TxInfoBlockRangeBounds(lo, hi uint64) (start, limit []byte) {
	endBlock := hi + 1
	if endBlock < hi {
		endBlock = hi
	}
	return txInfoBlockKey(lo), txInfoBlockKey(endBlock)
}

// TxInfoBlockRangeSettledBounds is the tib-* counterpart of BlockRangeSettledBounds.
func TxInfoBlockRangeSettledBounds(lo, hi uint64) (start, end []byte) {
	return txInfoBlockKey(lo), append(txInfoBlockKey(hi), 0)
}
