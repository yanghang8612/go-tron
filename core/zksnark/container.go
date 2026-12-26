package zksnark

import (
	"bytes"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	shieldpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// DB is the read+write capability MerkleContainer needs from rawdb-or-buffer.
// Mirrors actuator.BufferedKVStore but is declared here so the zksnark
// package does not depend on the actuator package.
type DB interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
}

type Store interface {
	ReadLastMerkleTree() *shieldpb.IncrementalMerkleTree
	WriteLastMerkleTree(*shieldpb.IncrementalMerkleTree) error
	ReadCurrentMerkleTree() *shieldpb.IncrementalMerkleTree
	WriteCurrentMerkleTree(*shieldpb.IncrementalMerkleTree) error
	ReadIncrMerkleTree(root []byte) *shieldpb.IncrementalMerkleTree
	WriteIncrMerkleTree(root []byte, tree *shieldpb.IncrementalMerkleTree) error
	HasIncrMerkleTree(root []byte) bool
	ReadMerkleTreeRootByBlock(blockNum int64) []byte
	WriteMerkleTreeRootByBlock(blockNum int64, root []byte) error
}

type strictIncrMerkleTreeReader interface {
	ReadIncrMerkleTreeStrict(root []byte) (*shieldpb.IncrementalMerkleTree, bool, error)
}

type shieldedBestFastPath interface {
	ShieldedCurrentMatchesBest() bool
	MarkShieldedCurrentMatchesBest()
	ShieldedAdvanceUnchangedBest(blockNum int64) (bool, error)
	RecordShieldedBest(blockNum int64, root []byte)
}

type rawDBStore struct {
	db DB
}

func (s rawDBStore) ReadLastMerkleTree() *shieldpb.IncrementalMerkleTree {
	return rawdb.ReadLastMerkleTree(s.db)
}

func (s rawDBStore) WriteLastMerkleTree(tree *shieldpb.IncrementalMerkleTree) error {
	return rawdb.WriteLastMerkleTree(s.db, tree)
}

func (s rawDBStore) ReadCurrentMerkleTree() *shieldpb.IncrementalMerkleTree {
	return rawdb.ReadCurrentMerkleTree(s.db)
}

func (s rawDBStore) WriteCurrentMerkleTree(tree *shieldpb.IncrementalMerkleTree) error {
	return rawdb.WriteCurrentMerkleTree(s.db, tree)
}

func (s rawDBStore) ReadIncrMerkleTree(root []byte) *shieldpb.IncrementalMerkleTree {
	return rawdb.ReadIncrMerkleTree(s.db, root)
}

func (s rawDBStore) ReadIncrMerkleTreeStrict(root []byte) (*shieldpb.IncrementalMerkleTree, bool, error) {
	return rawdb.ReadIncrMerkleTreeStrict(s.db, root)
}

func (s rawDBStore) WriteIncrMerkleTree(root []byte, tree *shieldpb.IncrementalMerkleTree) error {
	return rawdb.WriteIncrMerkleTree(s.db, root, tree)
}

func (s rawDBStore) HasIncrMerkleTree(root []byte) bool {
	return rawdb.HasIncrMerkleTree(s.db, root)
}

func (s rawDBStore) ReadMerkleTreeRootByBlock(blockNum int64) []byte {
	return rawdb.ReadMerkleTreeRootByBlock(s.db, blockNum)
}

func (s rawDBStore) WriteMerkleTreeRootByBlock(blockNum int64, root []byte) error {
	return rawdb.WriteMerkleTreeRootByBlock(s.db, blockNum, root)
}

// MerkleContainer orchestrates the LAST_TREE / CURRENT_TREE / root-keyed
// store the way java-tron's `org.tron.common.zksnark.MerkleContainer`
// does. It is intentionally stateless: every method reads + writes through
// the provided `db`, so a `bc.buffer.Buffer` view rolls back together with
// the block on switchFork / discard.
//
// All operations use the production Sapling depth (`Depth = 32`).
type MerkleContainer struct {
	store Store
}

// NewMerkleContainer returns a container wrapping a typed shielded store.
func NewMerkleContainer(store Store) *MerkleContainer {
	return &MerkleContainer{store: store}
}

// NewMerkleContainerFromDB returns a compatibility container wrapping a raw
// key/value DB. Production state execution should use NewMerkleContainer with
// StateDB's SystemShielded store.
func NewMerkleContainerFromDB(db DB) *MerkleContainer {
	return NewMerkleContainer(rawDBStore{db: db})
}

// GetBest returns the best (most-recently-saved) tree. Empty when no shielded
// receive has fired yet on this chain.
func (c *MerkleContainer) GetBest() *IncrementalMerkleTree {
	if pb := c.store.ReadLastMerkleTree(); pb != nil {
		return FromProto(pb)
	}
	return NewTree()
}

// GetCurrent returns the working tree being mutated by this block's shielded
// receives. Falls back to GetBest (and then the empty tree) when the
// CURRENT_TREE sentinel is absent — same fallback chain as java-tron's
// `MerkleContainer.getCurrentMerkle`.
func (c *MerkleContainer) GetCurrent() *IncrementalMerkleTree {
	if pb := c.store.ReadCurrentMerkleTree(); pb != nil {
		return FromProto(pb)
	}
	return c.GetBest()
}

// ResetCurrent copies the best tree into the CURRENT_TREE sentinel. Called
// from applyBlock before transaction execution.
func (c *MerkleContainer) ResetCurrent() error {
	fp, hasFP := c.store.(shieldedBestFastPath)
	if hasFP && fp.ShieldedCurrentMatchesBest() {
		return nil
	}
	best := c.GetBest()
	currentPB := c.store.ReadCurrentMerkleTree()
	if currentPB == nil && best.Size() == 0 {
		if hasFP {
			fp.MarkShieldedCurrentMatchesBest()
		}
		return nil
	}
	if currentPB != nil && proto.Equal(currentPB, best.Proto()) {
		if hasFP {
			fp.MarkShieldedCurrentMatchesBest()
		}
		return nil
	}
	if err := c.store.WriteCurrentMerkleTree(best.Proto()); err != nil {
		return err
	}
	if hasFP {
		fp.MarkShieldedCurrentMatchesBest()
	}
	return nil
}

// AppendCommitment is the actuator-side hook: load CURRENT_TREE, append the
// note commitment, persist. Mirrors java-tron's
// `MerkleContainer.saveCmIntoMerkleTree`.
//
// Does not compute the new tree root — that's deferred to SaveCurrentAsBest,
// keeping append cheap and (critically) not requiring the Pedersen backend
// when the tree state happens to fit in the bottom slots (which lets unit
// tests of the actuator pass on the default no-CGO build).
func (c *MerkleContainer) AppendCommitment(cm PedersenHash) error {
	cur := c.GetCurrent()
	if err := cur.Append(cm); err != nil {
		return err
	}
	return c.store.WriteCurrentMerkleTree(cur.Proto())
}

// SaveCurrentAsBest promotes CURRENT_TREE to LAST_TREE, stores the tree
// under its root (so anchor lookups succeed), and records the
// blockNum → root mapping.
//
// Mirrors java-tron's `MerkleContainer.saveCurrentMerkleTreeAsBestMerkleTree`.
func (c *MerkleContainer) SaveCurrentAsBest(blockNum int64) error {
	fp, hasFP := c.store.(shieldedBestFastPath)
	if hasFP {
		if handled, err := fp.ShieldedAdvanceUnchangedBest(blockNum); handled || err != nil {
			return err
		}
	}
	cur := c.GetCurrent()
	last := c.store.ReadLastMerkleTree()
	if root := c.store.ReadMerkleTreeRootByBlock(blockNum - 1); len(root) == len(PedersenHash{}) {
		if last != nil && proto.Equal(cur.Proto(), last) {
			if err := c.store.WriteMerkleTreeRootByBlock(blockNum, root); err != nil {
				return err
			}
			if hasFP {
				fp.RecordShieldedBest(blockNum, root)
			}
			return nil
		}
		if last == nil && cur.Size() == 0 {
			if strict, ok := c.store.(strictIncrMerkleTreeReader); ok {
				tree, exists, err := strict.ReadIncrMerkleTreeStrict(root)
				if err != nil {
					return err
				}
				if exists && proto.Equal(tree, NewTree().Proto()) {
					// Empty IncrementalMerkleTree marshals to zero bytes. The
					// previous block's root-keyed store entry proves the best tree
					// is still empty; reuse it instead of recomputing the 32-level
					// Sapling empty root on every post-activation transparent block.
					if err := c.store.WriteMerkleTreeRootByBlock(blockNum, root); err != nil {
						return err
					}
					if hasFP {
						fp.RecordShieldedBest(blockNum, root)
					}
					return nil
				}
			} else if c.store.HasIncrMerkleTree(root) && c.store.ReadIncrMerkleTree(root) == nil {
				if err := c.store.WriteMerkleTreeRootByBlock(blockNum, root); err != nil {
					return err
				}
				if hasFP {
					fp.RecordShieldedBest(blockNum, root)
				}
				return nil
			}
		}
	}
	root, err := cur.MerkleTreeKey()
	if err != nil {
		return err
	}
	if err := c.writeBestRootIndex(blockNum, root, cur); err != nil {
		return err
	}
	if hasFP {
		fp.RecordShieldedBest(blockNum, root)
	}
	return nil
}

func (c *MerkleContainer) writeBestRootIndex(blockNum int64, root []byte, tree *IncrementalMerkleTree) error {
	if err := c.store.WriteLastMerkleTree(tree.Proto()); err != nil {
		return err
	}
	if err := c.store.WriteIncrMerkleTree(root, tree.Proto()); err != nil {
		return err
	}
	return c.store.WriteMerkleTreeRootByBlock(blockNum, root)
}

// emptySaplingMerkleRoot is the fixed depth-32 Sapling commitment-tree root of
// an empty IncrementalMerkleTree (EmptyRoots()[Depth]). In java-tron an empty
// IncrementalMerkleTree serializes to 0 protobuf bytes, so
// IncrementalMerkleTreeStore.has(emptyRoot) (!ArrayUtils.isEmpty(value)) is
// always false and the empty-tree root is never accepted as a spend anchor.
var emptySaplingMerkleRoot = [32]byte{
	0xfb, 0xc2, 0xf4, 0x30, 0x0c, 0x01, 0xf0, 0xb7,
	0x82, 0x0d, 0x00, 0xe3, 0x34, 0x7c, 0x8d, 0xa4,
	0xee, 0x61, 0x46, 0x74, 0x37, 0x6c, 0xbc, 0x45,
	0x35, 0x9d, 0xaa, 0x54, 0xf9, 0xb5, 0x49, 0x3e,
}

// AnchorExists reports whether the given root is a valid spend anchor —
// i.e. a non-empty tree root we previously committed in some prior block.
// Mirrors `MerkleContainer.merkleRootExist`.
func (c *MerkleContainer) AnchorExists(root []byte) bool {
	if bytes.Equal(root, emptySaplingMerkleRoot[:]) {
		return false
	}
	return c.store.HasIncrMerkleTree(root)
}
