package rawdb

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
)

// BlockStorageKey returns the hot canonical block-body key for number. It is
// exposed for layered writers that need to retain a block row for overlay and
// reorg reads after the same row has already been committed in a direct batch.
func BlockStorageKey(number uint64) []byte {
	return blockKey(number)
}

func WriteHeadBlockHash(db ethdb.KeyValueWriter, hash common.Hash) {
	db.Put(headBlockKey, hash.Bytes())
}

func ReadHeadBlockHash(db ethdb.KeyValueReader) common.Hash {
	data, err := db.Get(headBlockKey)
	if err != nil {
		return common.Hash{}
	}
	hash, ok := decodeHashRow(data)
	if !ok {
		return common.Hash{}
	}
	return hash
}

// ReadHeadBlockHashStrict returns the canonical head hash and surfaces
// storage/corruption errors. Missing rows return (zero, false, nil).
func ReadHeadBlockHashStrict(db ethdb.KeyValueReader) (common.Hash, bool, error) {
	return readHashRowStrict(db, headBlockKey, "head block hash")
}

func WriteHeadSolidBlockHash(db ethdb.KeyValueWriter, hash common.Hash) {
	db.Put(headSolidBlockKey, hash.Bytes())
}

func ReadHeadSolidBlockHash(db ethdb.KeyValueReader) common.Hash {
	data, err := db.Get(headSolidBlockKey)
	if err != nil {
		return common.Hash{}
	}
	hash, ok := decodeHashRow(data)
	if !ok {
		return common.Hash{}
	}
	return hash
}

// ReadHeadSolidBlockHashStrict returns the latest solid block hash and
// surfaces storage/corruption errors. Missing rows return (zero, false, nil).
func ReadHeadSolidBlockHashStrict(db ethdb.KeyValueReader) (common.Hash, bool, error) {
	return readHashRowStrict(db, headSolidBlockKey, "head solid block hash")
}

func WriteDynamicProperty(db ethdb.KeyValueWriter, name string, value []byte) {
	db.Put(dynPropKey(name), value)
}

// WriteDynamicPropertyOwned lets layered stores retain a freshly encoded
// immutable derived value without another defensive copy.
func WriteDynamicPropertyOwned(db ethdb.KeyValueWriter, name string, value []byte) {
	if writer, ok := db.(stringOwnedValueWriter); ok {
		_ = writer.PutStringOwnedValue(dynPropKeyString(name), value)
		return
	}
	if writer, ok := db.(ownedValueWriter); ok {
		_ = writer.PutOwnedValue(dynPropKey(name), value)
		return
	}
	_ = db.Put(dynPropKey(name), value)
}

func ReadDynamicProperty(db ethdb.KeyValueReader, name string) []byte {
	data, err := db.Get(dynPropKey(name))
	if err != nil {
		return nil
	}
	return data
}

// ReadDynamicPropertyStrict returns a dynamic property value and surfaces
// storage errors. Missing rows return (nil, false, nil).
func ReadDynamicPropertyStrict(db ethdb.KeyValueReader, name string) ([]byte, bool, error) {
	return readPresentValue(db, dynPropKey(name), fmt.Sprintf("dynamic property %s", name))
}

// IterateDynamicProperties invokes fn for every persisted DynamicProperties
// key-value pair the underlying iterator can see. Callers that need many DP
// keys in a single pass (state.LoadDynamicProperties) use this in place of
// N point Gets — a profile on Nile at h≈890k showed 133 Gets per applyBlock
// dominating CPU at 46% of total samples.
//
// The visible name (the part after the "dp-" key prefix) is passed
// unprefixed so callers can route by name without re-parsing. fn must not
// retain the slice arguments past the call; the iterator owns them. Stops
// silently on iterator error (no return) — the caller cannot distinguish
// "no DP rows" from "iteration broke", which mirrors the pre-existing
// per-key path that silently dropped failing Gets.
func IterateDynamicProperties(db ethdb.Iteratee, fn func(name string, value []byte)) {
	it := db.NewIterator(dynPropPrefix, nil)
	defer it.Release()
	for it.Next() {
		name := string(bytes.TrimPrefix(it.Key(), dynPropPrefix))
		fn(name, it.Value())
	}
}

// IterateDynamicPropertiesStrict invokes fn for every persisted dynamic
// property row and returns iterator or callback errors to the caller.
func IterateDynamicPropertiesStrict(db ethdb.Iteratee, fn func(name string, value []byte) error) error {
	if db == nil {
		return fmt.Errorf("rawdb: nil database while iterating dynamic properties")
	}
	if fn == nil {
		return nil
	}
	it := db.NewIterator(dynPropPrefix, nil)
	defer it.Release()
	for it.Next() {
		name := string(bytes.TrimPrefix(it.Key(), dynPropPrefix))
		if err := fn(name, append([]byte(nil), it.Value()...)); err != nil {
			return err
		}
	}
	if err := it.Error(); err != nil {
		return fmt.Errorf("rawdb: iterate dynamic properties: %w", err)
	}
	return nil
}

// GenesisWitness is the immutable {address, initial vote count} pair captured
// at genesis. java-tron's tryRemoveThePowerOfTheGr subtracts the *initial*
// vote count (not the current count after vote accumulation), so this list
// is recorded once at genesis setup and never mutated.
type GenesisWitness struct {
	Address   common.Address
	VoteCount int64
}

const genesisWitnessRecordLen = common.AddressLength + 8

func WriteGenesisWitnesses(db ethdb.KeyValueWriter, witnesses []GenesisWitness) {
	buf := make([]byte, 4+len(witnesses)*genesisWitnessRecordLen)
	binary.BigEndian.PutUint32(buf[:4], uint32(len(witnesses)))
	for i, w := range witnesses {
		off := 4 + i*genesisWitnessRecordLen
		copy(buf[off:], w.Address.Bytes())
		binary.BigEndian.PutUint64(buf[off+common.AddressLength:], uint64(w.VoteCount))
	}
	db.Put(genesisWitnessesKey, buf)
}

func ReadGenesisWitnesses(db ethdb.KeyValueReader) []GenesisWitness {
	data, err := db.Get(genesisWitnessesKey)
	if err != nil || len(data) < 4 {
		return nil
	}
	out, ok, err := decodeGenesisWitnesses(data, true)
	if err != nil || !ok {
		return nil
	}
	return out
}

// ReadGenesisWitnessesStrict returns the immutable genesis witness vote set
// and surfaces storage/corruption errors. Missing rows return
// (nil, false, nil).
func ReadGenesisWitnessesStrict(db ethdb.KeyValueReader) ([]GenesisWitness, bool, error) {
	data, ok, err := readPresentValue(db, genesisWitnessesKey, "genesis witnesses")
	if err != nil || !ok {
		return nil, ok, err
	}
	out, valid, err := decodeGenesisWitnesses(data, false)
	if err != nil {
		return nil, true, err
	}
	if !valid {
		return nil, false, nil
	}
	return out, true, nil
}

func decodeGenesisWitnesses(data []byte, allowTrailing bool) ([]GenesisWitness, bool, error) {
	if len(data) < 4 {
		return nil, false, fmt.Errorf("rawdb: decode genesis witnesses: length %d, want at least 4", len(data))
	}
	count := int(binary.BigEndian.Uint32(data[:4]))
	wantLen := 4 + count*genesisWitnessRecordLen
	if len(data) < wantLen || !allowTrailing && len(data) != wantLen {
		return nil, false, fmt.Errorf("rawdb: decode genesis witnesses: length %d, want %d", len(data), wantLen)
	}
	out := make([]GenesisWitness, count)
	for i := 0; i < count; i++ {
		off := 4 + i*genesisWitnessRecordLen
		out[i].Address = common.BytesToAddress(data[off : off+common.AddressLength])
		out[i].VoteCount = int64(binary.BigEndian.Uint64(data[off+common.AddressLength : off+genesisWitnessRecordLen]))
	}
	return out, true, nil
}

// ReadTotalTransactionCount returns the cumulative number of transactions ever
// processed by this node. Returns 0 if the counter has not been written yet.
// Non-consensus metric: not part of any state root or block hash.
func ReadTotalTransactionCount(db ethdb.KeyValueReader) int64 {
	data, err := db.Get(totalTransactionCountKey)
	if err != nil || len(data) != 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(data))
}

// ReadTotalTransactionCountStrict returns the cumulative transaction count and
// surfaces storage/corruption errors. Missing rows return (0, false, nil).
func ReadTotalTransactionCountStrict(db ethdb.KeyValueReader) (int64, bool, error) {
	data, ok, err := readPresentValue(db, totalTransactionCountKey, "total transaction count")
	if err != nil || !ok {
		return 0, ok, err
	}
	if len(data) != 8 {
		return 0, false, fmt.Errorf("rawdb: decode total transaction count: length %d, want 8", len(data))
	}
	return int64(binary.BigEndian.Uint64(data)), true, nil
}

// WriteTotalTransactionCount persists the cumulative transaction count.
func WriteTotalTransactionCount(db ethdb.KeyValueWriter, count int64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(count))
	db.Put(totalTransactionCountKey, buf[:])
}

// WriteGenesisStateRoot persists the post-genesis StateDB root, used to
// bootstrap block #1's parent state. The genesis block itself omits
// `account_state_root` to match java-tron's wire format.
func WriteGenesisStateRoot(db ethdb.KeyValueWriter, root common.Hash) {
	db.Put(genesisStateRootKey, root.Bytes())
}

// ReadGenesisStateRoot returns the post-genesis StateDB root, or the zero
// hash if it has not been written yet.
func ReadGenesisStateRoot(db ethdb.KeyValueReader) common.Hash {
	data, err := db.Get(genesisStateRootKey)
	if err != nil {
		return common.Hash{}
	}
	root, ok := decodeHashRow(data)
	if !ok {
		return common.Hash{}
	}
	return root
}

// ReadGenesisStateRootStrict returns the post-genesis StateDB root and
// surfaces storage/corruption errors. Missing rows return (zero, false, nil).
func ReadGenesisStateRootStrict(db ethdb.KeyValueReader) (common.Hash, bool, error) {
	return readHashRowStrict(db, genesisStateRootKey, "genesis state root")
}

// WriteBlockStateRoot persists the post-apply state root for the given
// block hash. Stored out-of-band so that the block proto's
// `account_state_root` field can stay empty for wire-format parity with
// java-tron blocks that arrived without it.
func WriteBlockStateRoot(db ethdb.KeyValueWriter, blockHash, root common.Hash) error {
	return db.Put(blockStateRootKey(blockHash.Bytes()), root.Bytes())
}

// DeleteBlockStateRoot removes the hash-keyed post-apply state root for the
// given block. After this, ReadBlockStateRoot falls through to the freezer
// (frozen blocks) or returns the zero hash, and TronBackend.GetAccountAt
// reconstructs the account from flat temporal history instead of opening a
// StateDB at the (now-absent) root. State-history-aware pruning and tests that
// simulate a pruned state root use this.
func DeleteBlockStateRoot(db ethdb.KeyValueWriter, blockHash common.Hash) {
	_ = DeleteBlockStateRootStrict(db, blockHash)
}

// DeleteBlockStateRootStrict reports storage failures to pruning callers.
func DeleteBlockStateRootStrict(db ethdb.KeyValueWriter, blockHash common.Hash) error {
	return db.Delete(blockStateRootKey(blockHash.Bytes()))
}

// HasHotTransactionInfos checks whether tib-<blockNum> exists directly in hot KV.
func HasHotTransactionInfos(db ethdb.KeyValueReader, blockNum uint64) (bool, error) {
	return db.Has(txInfoBlockKey(blockNum))
}

// ancientStateRoots names the freezer table holding the 32-byte
// post-apply state root for each frozen block, keyed by block number.
// The KV side of the index remains hash-keyed (`bsr-<hash>`); the
// num-keyed ancient is reached via the two-step
// `bh-<hash>` → num → `state_roots[num]` fall-through encoded in
// `ReadBlockStateRoot`.
const ancientStateRoots = AncientStateRootsTable

// ReadBlockStateRoot returns the post-apply state root for the given
// block hash, or the zero hash if not stored.
//
// The KV side is the source of truth for live (still-hot) blocks; the
// freezer holds the same value keyed by num for frozen blocks. On a KV
// miss we resolve `hash → num` (`bh-<hash>` is intentionally kept hot by
// the slice-1 freezer spec) and probe the `state_roots` ancient table.
// Paying the extra `Get(bh-<hash>)` only on the miss path keeps the
// hot-block read path single-Get.
func ReadBlockStateRoot(db *ChainDB, blockHash common.Hash) common.Hash {
	if data, err := db.Get(blockStateRootKey(blockHash.Bytes())); err == nil {
		if root, ok := decodeHashRow(data); ok {
			return root
		}
	}
	// KV miss: try the freezer via hash->number. Recent blocks use the hot
	// bh-<hash> reverse index; historical blocks may resolve through the cold
	// chain-index sidecar attached to ChainDB.
	numPtr := ReadBlockNumber(db, blockHash)
	if numPtr == nil {
		return common.Hash{}
	}
	if data, ok := readAncient(db, ancientStateRoots, *numPtr); ok {
		if root, ok := decodeHashRow(data); ok {
			return root
		}
	}
	return common.Hash{}
}

// ReadBlockStateRootStrict returns the post-apply state root for the given
// block hash and reports malformed hot/freezer rows or cold lookup errors.
// The legacy ReadBlockStateRoot accessor deliberately keeps its zero-on-error
// contract for existing chain code; strict callers use this when corruption
// must abort the operation instead of looking like a missing root.
func ReadBlockStateRootStrict(db *ChainDB, blockHash common.Hash) (common.Hash, bool, error) {
	data, ok, err := ReadBlockStateRootRawStrict(db, blockHash)
	if err != nil || !ok {
		return common.Hash{}, ok, err
	}
	root, ok := decodeHashRow(data)
	if !ok {
		return common.Hash{}, true, fmt.Errorf("rawdb: block state root %x has length %d, want %d", blockHash.Bytes(), len(data), common.HashLength)
	}
	return root, true, nil
}

func decodeHashRow(data []byte) (common.Hash, bool) {
	if len(data) != common.HashLength {
		return common.Hash{}, false
	}
	return common.BytesToHash(data), true
}

func readHashRowStrict(db ethdb.KeyValueReader, key []byte, context string) (common.Hash, bool, error) {
	data, ok, err := readPresentValue(db, key, context)
	if err != nil || !ok {
		return common.Hash{}, ok, err
	}
	hash, valid := decodeHashRow(data)
	if !valid {
		return common.Hash{}, false, fmt.Errorf("rawdb: decode %s: length %d, want %d", context, len(data), common.HashLength)
	}
	return hash, true, nil
}
