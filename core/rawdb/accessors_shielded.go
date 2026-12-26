package rawdb

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	shieldpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// HasNullifier returns true if the nullifier has already been spent.
func HasNullifier(db ethdb.KeyValueReader, nullifier []byte) bool {
	has, err := db.Has(nullifierKey(nullifier))
	return err == nil && has
}

// HasNullifierStrict reports whether the nullifier has already been spent and
// surfaces storage errors.
func HasNullifierStrict(db ethdb.KeyValueReader, nullifier []byte) (bool, error) {
	return readKeyPresence(db, nullifierKey(nullifier), fmt.Sprintf("shielded nullifier %x", nullifier))
}

// WriteNullifier marks a nullifier as spent (double-spend prevention).
func WriteNullifier(db ethdb.KeyValueWriter, nullifier []byte) error {
	return db.Put(nullifierKey(nullifier), []byte{1})
}

// NoteCommitmentCount returns the total number of note commitments stored.
func NoteCommitmentCount(db ethdb.KeyValueReader) int64 {
	data, err := db.Get(noteCommitmentCountKey)
	if err != nil || len(data) != 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(data))
}

// NoteCommitmentCountStrict returns the total note commitment count and
// surfaces storage/corruption errors. Missing rows return (0, false, nil).
func NoteCommitmentCountStrict(db ethdb.KeyValueReader) (int64, bool, error) {
	data, ok, err := readPresentValue(db, noteCommitmentCountKey, "note commitment count")
	if err != nil || !ok {
		return 0, ok, err
	}
	if len(data) != 8 {
		return 0, false, fmt.Errorf("rawdb: decode note commitment count: length %d, want 8", len(data))
	}
	return int64(binary.BigEndian.Uint64(data)), true, nil
}

// AppendNoteCommitment stores a note commitment at the next sequential index.
// The index is used for Merkle tree position tracking. The db parameter is
// the read+write composite so both the on-disk store and a buffer-aware
// view (`core/blockbuffer.Buffer`) work — slice 3 of the fork-rewind fix
// routes shielded-transfer writes through the buffer for switchFork
// rewindability.
func AppendNoteCommitment(db interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
}, commitment []byte) error {
	idx := NoteCommitmentCount(db)
	if err := db.Put(noteCommitmentKey(idx), commitment); err != nil {
		return err
	}
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(idx+1))
	return db.Put(noteCommitmentCountKey, buf)
}

// ReadNoteCommitment returns the note commitment at the given index.
func ReadNoteCommitment(db ethdb.KeyValueReader, index int64) []byte {
	data, err := db.Get(noteCommitmentKey(index))
	if err != nil {
		return nil
	}
	return data
}

// ReadNoteCommitmentStrict returns the note commitment at index and surfaces
// storage errors. Missing rows return (nil, false, nil).
func ReadNoteCommitmentStrict(db ethdb.KeyValueReader, index int64) ([]byte, bool, error) {
	return readPresentValue(db, noteCommitmentKey(index), fmt.Sprintf("note commitment %d", index))
}

// HasZKProof returns true if this shielded transaction has a cached proof
// result. Mirrors java-tron ZKProofStore.has.
func HasZKProof(db ethdb.KeyValueReader, txID []byte) bool {
	ok, _ := db.Has(zkProofKey(txID))
	return ok
}

// HasZKProofStrict reports whether this shielded transaction has a cached
// proof result and surfaces storage errors.
func HasZKProofStrict(db ethdb.KeyValueReader, txID []byte) (bool, error) {
	return readKeyPresence(db, zkProofKey(txID), fmt.Sprintf("zk proof result %x", txID))
}

// ReadZKProofResult returns the cached proof-verification result for a
// shielded transaction. The second return value is false when no record exists.
func ReadZKProofResult(db ethdb.KeyValueReader, txID []byte) (bool, bool) {
	data, err := db.Get(zkProofKey(txID))
	if err != nil || len(data) == 0 {
		return false, false
	}
	return data[0] == 0x01, true
}

// ReadZKProofResultStrict returns the cached proof-verification result for a
// shielded transaction and surfaces storage/corruption errors. Missing rows
// return (false, false, nil).
func ReadZKProofResultStrict(db ethdb.KeyValueReader, txID []byte) (bool, bool, error) {
	data, ok, err := readPresentValue(db, zkProofKey(txID), fmt.Sprintf("zk proof result %x", txID))
	if err != nil || !ok {
		return false, ok, err
	}
	if len(data) != 1 {
		return false, false, fmt.Errorf("rawdb: decode zk proof result %x: length %d, want 1", txID, len(data))
	}
	return data[0] == 0x01, true, nil
}

// WriteZKProofResult stores the proof-verification result for a shielded
// transaction. Mirrors java-tron ZKProofStore.put.
func WriteZKProofResult(db ethdb.KeyValueWriter, txID []byte, ok bool) error {
	value := byte(0x00)
	if ok {
		value = 0x01
	}
	return db.Put(zkProofKey(txID), []byte{value})
}

// WriteZKProof marks a shielded transaction proof as accepted. Kept as a
// convenience wrapper for callers that only need the accepted state.
func WriteZKProof(db ethdb.KeyValueWriter, txID []byte) error {
	return WriteZKProofResult(db, txID, true)
}

// DeleteZKProof removes a cached proof entry (used during state rollback).
func DeleteZKProof(db ethdb.KeyValueWriter, txID []byte) error {
	return db.Delete(zkProofKey(txID))
}

func validIncrMerkleRoot(root []byte) error {
	if len(root) == 0 {
		return fmt.Errorf("rawdb: empty incremental merkle tree root")
	}
	if bytes.Equal(root, []byte("LAST_TREE")) || bytes.Equal(root, []byte("CURRENT_TREE")) {
		return fmt.Errorf("rawdb: incremental merkle tree root collides with reserved sentinel %q", string(root))
	}
	return nil
}

// WriteIncrMerkleTree stores the IncrementalMerkleTree state keyed by the
// 32-byte commitment-tree root (anchor). Mirrors java-tron
// IncrementalMerkleTreeStore.put.
func WriteIncrMerkleTree(db ethdb.KeyValueWriter, root []byte, tree *shieldpb.IncrementalMerkleTree) error {
	if err := validIncrMerkleRoot(root); err != nil {
		return err
	}
	data, err := proto.Marshal(tree)
	if err != nil {
		return err
	}
	return db.Put(incrMerkleTreeKey(root), data)
}

// ReadIncrMerkleTree returns the IncrementalMerkleTree for the given
// commitment-tree root (anchor), or nil if absent. Mirrors java-tron
// IncrementalMerkleTreeStore.get.
func ReadIncrMerkleTree(db ethdb.KeyValueReader, root []byte) *shieldpb.IncrementalMerkleTree {
	if validIncrMerkleRoot(root) != nil {
		return nil
	}
	data, err := db.Get(incrMerkleTreeKey(root))
	if err != nil || len(data) == 0 {
		return nil
	}
	var tree shieldpb.IncrementalMerkleTree
	if err := proto.Unmarshal(data, &tree); err != nil {
		return nil
	}
	return &tree
}

// ReadIncrMerkleTreeStrict returns the root-keyed IncrementalMerkleTree and
// distinguishes absence from unreadable or malformed payloads. A zero-byte
// payload is a valid empty IncrementalMerkleTree proto and returns a non-nil
// zero-value tree with ok=true.
func ReadIncrMerkleTreeStrict(db ethdb.KeyValueReader, root []byte) (*shieldpb.IncrementalMerkleTree, bool, error) {
	if err := validIncrMerkleRoot(root); err != nil {
		return nil, false, err
	}
	data, ok, err := readPresentValue(db, incrMerkleTreeKey(root), fmt.Sprintf("incremental merkle tree %x", root))
	if err != nil || !ok {
		return nil, ok, err
	}
	var tree shieldpb.IncrementalMerkleTree
	if err := proto.Unmarshal(data, &tree); err != nil {
		return nil, true, fmt.Errorf("rawdb: decode incremental merkle tree %x: %w", root, err)
	}
	return &tree, true, nil
}

// HasIncrMerkleTree reports whether a tree state is stored for root.
func HasIncrMerkleTree(db ethdb.KeyValueReader, root []byte) bool {
	if validIncrMerkleRoot(root) != nil {
		return false
	}
	ok, err := db.Has(incrMerkleTreeKey(root))
	return err == nil && ok
}

// HasIncrMerkleTreeStrict reports whether a tree state is stored for root and
// surfaces storage errors.
func HasIncrMerkleTreeStrict(db ethdb.KeyValueReader, root []byte) (bool, error) {
	if err := validIncrMerkleRoot(root); err != nil {
		return false, err
	}
	return readKeyPresence(db, incrMerkleTreeKey(root), fmt.Sprintf("incremental merkle tree %x", root))
}

// DeleteIncrMerkleTree removes the tree state for root (state rollback).
func DeleteIncrMerkleTree(db ethdb.KeyValueWriter, root []byte) error {
	if err := validIncrMerkleRoot(root); err != nil {
		return err
	}
	return db.Delete(incrMerkleTreeKey(root))
}

// ReadLastMerkleTree returns the best (most-recently-saved) IncrementalMerkleTree.
// Mirrors java-tron `MerkleContainer.getBestMerkle()` reading the "LAST_TREE"
// sentinel from the IncrementalMerkleTreeStore. Returns nil when absent —
// callers should treat that as the empty-tree case.
func ReadLastMerkleTree(db ethdb.KeyValueReader) *shieldpb.IncrementalMerkleTree {
	data, err := db.Get(incrMerkleLastTreeKey)
	if err != nil || len(data) == 0 {
		return nil
	}
	var tree shieldpb.IncrementalMerkleTree
	if err := proto.Unmarshal(data, &tree); err != nil {
		return nil
	}
	return &tree
}

// ReadLastMerkleTreeStrict returns the best IncrementalMerkleTree sentinel and
// surfaces storage/corruption errors. Missing rows return (nil, false, nil).
// A present zero-byte protobuf is decoded as an empty tree with ok=true.
func ReadLastMerkleTreeStrict(db ethdb.KeyValueReader) (*shieldpb.IncrementalMerkleTree, bool, error) {
	return readShieldedMerkleTreeStrict(db, incrMerkleLastTreeKey, "last incremental merkle tree")
}

// WriteLastMerkleTree persists the best tree under the "LAST_TREE" sentinel.
// Called by MerkleContainer.SaveCurrentAsBest after a block's shielded txs
// have been applied.
func WriteLastMerkleTree(db ethdb.KeyValueWriter, tree *shieldpb.IncrementalMerkleTree) error {
	data, err := proto.Marshal(tree)
	if err != nil {
		return err
	}
	return db.Put(incrMerkleLastTreeKey, data)
}

// ReadCurrentMerkleTree returns the working tree being mutated by the active
// block's shielded txs. Returns nil if no current tree is set; callers should
// fall back to ReadLastMerkleTree (and then the empty tree).
func ReadCurrentMerkleTree(db ethdb.KeyValueReader) *shieldpb.IncrementalMerkleTree {
	data, err := db.Get(incrMerkleCurrentTreeKey)
	if err != nil || len(data) == 0 {
		return nil
	}
	var tree shieldpb.IncrementalMerkleTree
	if err := proto.Unmarshal(data, &tree); err != nil {
		return nil
	}
	return &tree
}

// ReadCurrentMerkleTreeStrict returns the working IncrementalMerkleTree
// sentinel and surfaces storage/corruption errors. Missing rows return
// (nil, false, nil). A present zero-byte protobuf is decoded as an empty tree
// with ok=true.
func ReadCurrentMerkleTreeStrict(db ethdb.KeyValueReader) (*shieldpb.IncrementalMerkleTree, bool, error) {
	return readShieldedMerkleTreeStrict(db, incrMerkleCurrentTreeKey, "current incremental merkle tree")
}

// WriteCurrentMerkleTree persists the working tree under the "CURRENT_TREE"
// sentinel. Reset at block start (copy of best) and advanced per shielded
// receive.
func WriteCurrentMerkleTree(db ethdb.KeyValueWriter, tree *shieldpb.IncrementalMerkleTree) error {
	data, err := proto.Marshal(tree)
	if err != nil {
		return err
	}
	return db.Put(incrMerkleCurrentTreeKey, data)
}

// DeleteCurrentMerkleTree clears the working-tree sentinel — used when
// resetting from a fresh empty tree (i.e. best is absent and we want
// current to be absent too).
func DeleteCurrentMerkleTree(db ethdb.KeyValueWriter) error {
	return db.Delete(incrMerkleCurrentTreeKey)
}

// ReadMerkleTreeRootByBlock returns the 32-byte tree root indexed at
// blockNum, or nil if absent. Mirrors java-tron's MerkleTreeIndexStore.
func ReadMerkleTreeRootByBlock(db ethdb.KeyValueReader, blockNum int64) []byte {
	data, err := db.Get(merkleTreeIndexKey(blockNum))
	if err != nil || len(data) == 0 {
		return nil
	}
	return data
}

// ReadMerkleTreeRootByBlockStrict returns the 32-byte tree root indexed at
// blockNum and surfaces storage/corruption errors. Missing rows return
// (nil, false, nil).
func ReadMerkleTreeRootByBlockStrict(db ethdb.KeyValueReader, blockNum int64) ([]byte, bool, error) {
	data, ok, err := readPresentValue(db, merkleTreeIndexKey(blockNum), fmt.Sprintf("merkle tree root by block %d", blockNum))
	if err != nil || !ok {
		return nil, ok, err
	}
	if len(data) != 32 {
		return nil, true, fmt.Errorf("rawdb: decode merkle tree root by block %d: length %d, want 32", blockNum, len(data))
	}
	return data, true, nil
}

// WriteMerkleTreeRootByBlock indexes blockNum → tree root. Called after a
// block successfully promotes its current tree to best.
func WriteMerkleTreeRootByBlock(db ethdb.KeyValueWriter, blockNum int64, root []byte) error {
	return db.Put(merkleTreeIndexKey(blockNum), root)
}

// DeleteMerkleTreeRootByBlock drops the block-number → root mapping (used
// during reorg-driven rollback).
func DeleteMerkleTreeRootByBlock(db ethdb.KeyValueWriter, blockNum int64) error {
	return db.Delete(merkleTreeIndexKey(blockNum))
}

// DeleteMerkleTreeRootByBlockRange removes all hot merkle-tree-index rows in
// the inclusive range [lo, hi]. A single prefix probe skips writing empty range
// tombstones when no rows exist in the range.
func DeleteMerkleTreeRootByBlockRange(db ethdb.KeyValueStore, lo, hi int64) error {
	if db == nil {
		return nil
	}
	if lo < 0 || hi < 0 {
		return fmt.Errorf("rawdb: negative merkle tree index range [%d,%d]", lo, hi)
	}
	if lo > hi {
		return nil
	}
	var start [8]byte
	binary.BigEndian.PutUint64(start[:], uint64(lo))
	it := db.NewIterator(merkleTreeIndexPrefix, start[:])
	hasInRange := false
	if it.Next() {
		key := it.Key()
		if len(key) != len(merkleTreeIndexPrefix)+8 || binary.BigEndian.Uint64(key[len(merkleTreeIndexPrefix):]) <= uint64(hi) {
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
	return db.DeleteRange(merkleTreeIndexKey(lo), append(merkleTreeIndexKey(hi), 0))
}

func NullifierStateKey(nullifier []byte) []byte {
	return nullifierKey(nullifier)
}

func NoteCommitmentCountStateKey() []byte {
	return append([]byte(nil), noteCommitmentCountKey...)
}

func NoteCommitmentStateKey(index int64) []byte {
	return noteCommitmentKey(index)
}

func ZKProofStateKey(txID []byte) []byte {
	return zkProofKey(txID)
}

func IncrMerkleTreeStateKey(root []byte) []byte {
	return incrMerkleTreeKey(root)
}

func IncrMerkleLastTreeStateKey() []byte {
	return append([]byte(nil), incrMerkleLastTreeKey...)
}

func IncrMerkleCurrentTreeStateKey() []byte {
	return append([]byte(nil), incrMerkleCurrentTreeKey...)
}

func MerkleTreeIndexStateKey(blockNum int64) []byte {
	return merkleTreeIndexKey(blockNum)
}

func readShieldedMerkleTreeStrict(db ethdb.KeyValueReader, key []byte, context string) (*shieldpb.IncrementalMerkleTree, bool, error) {
	data, ok, err := readPresentValue(db, key, context)
	if err != nil || !ok {
		return nil, ok, err
	}
	var tree shieldpb.IncrementalMerkleTree
	if err := proto.Unmarshal(data, &tree); err != nil {
		return nil, true, fmt.Errorf("rawdb: decode %s: %w", context, err)
	}
	return &tree, true, nil
}

// ShieldedRootChangePrefix returns the logical change-point namespace.
func ShieldedRootChangePrefix() []byte { return bytes.Clone(shieldedRootChangePrefix) }
func ShieldedRootChangeStateKey(blockNum uint64) []byte {
	key := make([]byte, len(shieldedRootChangePrefix)+8)
	copy(key, shieldedRootChangePrefix)
	binary.BigEndian.PutUint64(key[len(shieldedRootChangePrefix):], blockNum)
	return key
}
func DecodeShieldedRootChangeStateKey(key []byte) (uint64, error) {
	if len(key) != len(shieldedRootChangePrefix)+8 || !bytes.HasPrefix(key, shieldedRootChangePrefix) {
		return 0, fmt.Errorf("invalid shielded root change key %x", key)
	}
	height := binary.BigEndian.Uint64(key[len(shieldedRootChangePrefix):])
	if height == 0 {
		return 0, fmt.Errorf("invalid shielded root change at genesis")
	}
	return height, nil
}
