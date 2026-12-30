package core

import (
	"errors"
	"sync"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
)

var (
	ErrUnlinkedBlock  = errors.New("block parent not in KhaosDB")
	ErrNonCommonBlock = errors.New("no common ancestor in KhaosDB window")
	ErrBadBlockNumber = errors.New("block number not parent+1")
)

// KhaosBlock is a node in the in-memory fork tree. It deliberately holds NO
// pointer to its parent block: parents are resolved on demand through the
// store's by-hash index (see resolveParent), so a block that slides out of the
// eviction window becomes unreachable and collectable. java-tron achieves the
// same with a WeakReference parent (KhaosDatabase.KhaosBlock); a strong parent
// pointer here would chain head→…→genesis and leak every block ever seen.
type KhaosBlock struct {
	block *types.Block
	id    tcommon.Hash
	num   uint64
}

func (kb *KhaosBlock) Block() *types.Block      { return kb.block }
func (kb *KhaosBlock) ParentHash() tcommon.Hash { return kb.block.ParentHash() }

// khaosStore is a dual-indexed in-memory block store with capacity-based eviction.
type khaosStore struct {
	mu          sync.Mutex
	byHash      map[tcommon.Hash]*KhaosBlock
	byNum       map[uint64][]*KhaosBlock
	numHeap     []uint64 // min-heap of active height keys for O(evicted * log H) eviction
	maxCapacity int
}

func newKhaosStore(maxCapacity int) *khaosStore {
	return &khaosStore{
		byHash:      make(map[tcommon.Hash]*KhaosBlock),
		byNum:       make(map[uint64][]*KhaosBlock),
		maxCapacity: maxCapacity,
	}
}

func (s *khaosStore) pushNumLocked(num uint64) {
	s.numHeap = append(s.numHeap, num)
	i := len(s.numHeap) - 1
	for i > 0 {
		parent := (i - 1) / 2
		if s.numHeap[parent] <= s.numHeap[i] {
			break
		}
		s.numHeap[parent], s.numHeap[i] = s.numHeap[i], s.numHeap[parent]
		i = parent
	}
}

func (s *khaosStore) popMinNumLocked() uint64 {
	h := s.numHeap
	minVal := h[0]
	last := len(h) - 1
	h[0] = h[last]
	h = h[:last]
	s.numHeap = h
	n := len(h)
	i := 0
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && h[right] < h[left] {
			smallest = right
		}
		if h[i] <= h[smallest] {
			break
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
	return minVal
}

func (s *khaosStore) compactNumHeapLocked() {
	s.numHeap = s.numHeap[:0]
	for num := range s.byNum {
		s.pushNumLocked(num)
	}
}

func (s *khaosStore) setMaxCapacity(n int) {
	s.mu.Lock()
	s.maxCapacity = n
	s.mu.Unlock()
}

func (s *khaosStore) insert(kb *KhaosBlock, evictAnchor uint64, pinnedHash tcommon.Hash) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.byHash[kb.id]; !exists {
		firstAtNum := len(s.byNum[kb.num]) == 0
		s.byHash[kb.id] = kb
		s.byNum[kb.num] = append(s.byNum[kb.num], kb)
		if firstAtNum {
			s.pushNumLocked(kb.num)
			if len(s.numHeap) > 2*len(s.byNum)+64 {
				s.compactNumHeapLocked()
			}
		}
	}
	// Evict entries older than the window relative to evictAnchor. When a
	// canonical head is pinned (Zellic 3.1), evictAnchor stays anchored to
	// canonicalHead so an uncommitted fork taller than canonicalHead cannot
	// evict the canonical head or its unfinalized spine.
	if evictAnchor >= uint64(s.maxCapacity) {
		threshold := evictAnchor - uint64(s.maxCapacity)
		var (
			hasPinned bool
			pinnedNum uint64
		)
		for len(s.numHeap) > 0 && s.numHeap[0] <= threshold {
			num := s.popMinNumLocked()
			for len(s.numHeap) > 0 && s.numHeap[0] == num {
				s.popMinNumLocked()
			}
			list, exists := s.byNum[num]
			if !exists {
				continue
			}
			var kept []*KhaosBlock
			for _, candidate := range list {
				if pinnedHash != (tcommon.Hash{}) && candidate.id == pinnedHash {
					kept = append(kept, candidate)
					continue
				}
				delete(s.byHash, candidate.id)
			}
			if len(kept) > 0 {
				s.byNum[num] = kept
				hasPinned = true
				pinnedNum = num
			} else {
				delete(s.byNum, num)
			}
		}
		if hasPinned {
			s.pushNumLocked(pinnedNum)
		}
	}
}

// remove returns true if the block was found and removed.
func (s *khaosStore) remove(hash tcommon.Hash) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	kb, ok := s.byHash[hash]
	if !ok {
		return false
	}
	list := s.byNum[kb.num]
	for i, b := range list {
		if b.id == hash {
			s.byNum[kb.num] = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(s.byNum[kb.num]) == 0 {
		delete(s.byNum, kb.num)
	}
	delete(s.byHash, hash)
	return true
}

func (s *khaosStore) getByHash(hash tcommon.Hash) *KhaosBlock {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.byHash[hash]
}

func (s *khaosStore) maxNum() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var max uint64
	for num := range s.byNum {
		if num > max {
			max = num
		}
	}
	return max
}

func (s *khaosStore) empty() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byHash) == 0
}

// KhaosDB is the in-memory fork-aware block buffer. It tracks a sliding window
// of recent linked blocks across competing chain tips, enabling fork detection
// and LCA computation. Mirrors java-tron 4.8.3 KhaosDatabase (#7047): unlinked
// blocks with missing parents are rejected immediately without caching, and
// the committed canonical head is pinned so uncommitted forks cannot evict it
// (Zellic 3.1, 3.26).
type KhaosDB struct {
	mu              sync.RWMutex
	miniStore       *khaosStore
	head            *KhaosBlock
	canonicalHead   *KhaosBlock
	canonicalPinned bool
}

const khaosDefaultCapacity = 1024

type khaosSnapshot struct {
	miniStore       *khaosStore
	head            *KhaosBlock
	canonicalHead   *KhaosBlock
	canonicalPinned bool
}

// NewKhaosDB creates an empty KhaosDB.
func NewKhaosDB() *KhaosDB {
	return &KhaosDB{
		miniStore: newKhaosStore(khaosDefaultCapacity),
	}
}

func (k *KhaosDB) readStore() *khaosStore {
	k.mu.RLock()
	s := k.miniStore
	k.mu.RUnlock()
	return s
}

// ResetTo reinitializes KhaosDB in place under k.mu.Lock() so off-lock readers
// holding bc.khaosDB never race a struct-field pointer swap.
func (k *KhaosDB) ResetTo(head *types.Block) {
	if k == nil {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.miniStore = newKhaosStore(khaosDefaultCapacity)
	k.head = nil
	k.canonicalHead = nil
	k.canonicalPinned = false
	if head != nil {
		kb := &KhaosBlock{block: head, id: head.Hash(), num: head.Number()}
		k.miniStore.insert(kb, kb.num, kb.id)
		k.head = kb
		k.canonicalHead = kb
		k.canonicalPinned = true
	}
}

func (k *KhaosDB) snapshot() khaosSnapshot {
	k.mu.Lock()
	defer k.mu.Unlock()
	return khaosSnapshot{
		miniStore:       k.miniStore,
		head:            k.head,
		canonicalHead:   k.canonicalHead,
		canonicalPinned: k.canonicalPinned,
	}
}

func (k *KhaosDB) restore(s khaosSnapshot) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.miniStore = s.miniStore
	k.head = s.head
	k.canonicalHead = s.canonicalHead
	k.canonicalPinned = s.canonicalPinned
}

// Start initializes KhaosDB with the current chain head (genesis or last committed block).
func (k *KhaosDB) Start(block *types.Block) {
	k.mu.Lock()
	defer k.mu.Unlock()
	kb := &KhaosBlock{block: block, id: block.Hash(), num: block.Number()}
	k.miniStore.insert(kb, kb.num, kb.id)
	k.head = kb
	if k.canonicalPinned {
		k.canonicalHead = kb
	}
}

// SetCanonicalHead pins the committed canonical chain head in KhaosDB so
// eviction stays anchored to committed canonical progress and never evicts
// canonicalHead when longer uncommitted forks are pushed (Zellic 3.1).
func (k *KhaosDB) SetCanonicalHead(block *types.Block) {
	if k == nil || block == nil {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	kb := k.miniStore.getByHash(block.Hash())
	if kb == nil {
		kb = &KhaosBlock{block: block, id: block.Hash(), num: block.Number()}
	}
	k.canonicalPinned = true
	k.canonicalHead = kb
	k.miniStore.insert(kb, kb.num, kb.id)
	if k.head == nil || kb.num >= k.head.num {
		k.head = kb
	}
}

// SetMaxSize sets the sliding-window capacity on miniStore.
func (k *KhaosDB) SetMaxSize(n int) {
	if n < 1 {
		n = 1
	}
	k.readStore().setMaxCapacity(n)
}

// Push adds a block to KhaosDB, linking it to its parent if known.
// Returns the current KhaosDB head (highest block seen) and an error if the
// block's parent is not in miniStore (ErrUnlinkedBlock) or its number is wrong.
func (k *KhaosDB) Push(block *types.Block) (*types.Block, error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	kb := &KhaosBlock{block: block, id: block.Hash(), num: block.Number()}
	parentHash := block.ParentHash()

	// Once initialized (k.head != nil), EVERY pushed block—including one whose
	// parentHash happens to be all-zero (Zellic 3.26)—must link to an existing
	// parent in miniStore with num == parent.num + 1. Unlinked blocks are never
	// retained (#7047).
	if k.head != nil {
		parent := k.miniStore.getByHash(parentHash)
		if parent == nil {
			return nil, ErrUnlinkedBlock
		}
		if block.Number() != parent.num+1 {
			return nil, ErrBadBlockNumber
		}
	}

	evictAnchor := kb.num
	var pinnedHash tcommon.Hash
	if k.canonicalPinned && k.canonicalHead != nil {
		evictAnchor = k.canonicalHead.num
		pinnedHash = k.canonicalHead.id
	} else if k.head != nil && k.head.num > evictAnchor {
		evictAnchor = k.head.num
	}
	k.miniStore.insert(kb, evictAnchor, pinnedHash)
	if k.head == nil || kb.num > k.head.num {
		k.head = kb
	}

	return k.head.block, nil
}

// resolveParent returns the in-window parent of kb, or nil if that parent has
// been evicted from the window or was never linked (genesis / an unlinked
// block). It mirrors java-tron's KhaosBlock.getParent() returning null once the
// weak parent reference is cleared: the parent is found by hash through the
// store's index rather than followed through a strong pointer, so an evicted
// ancestor is reported absent (and stays collectable). Callers hold k.mu.
func (k *KhaosDB) resolveParent(kb *KhaosBlock) *KhaosBlock {
	return k.miniStore.getByHash(kb.ParentHash())
}

// GetBranch returns the list of KhaosBlocks on each side of the two tips,
// back to (but not including) their lowest common ancestor.
// branch1 goes from hash1 toward LCA; branch2 from hash2 toward LCA.
// The LCA is the (in-window) parent of branch1[last] and of branch2[last].
// Returns ErrNonCommonBlock if either walk leaves the window before meeting.
func (k *KhaosDB) GetBranch(hash1, hash2 tcommon.Hash) (branch1, branch2 []*KhaosBlock, err error) {
	k.mu.RLock()
	defer k.mu.RUnlock()

	kb1 := k.miniStore.getByHash(hash1)
	if kb1 == nil {
		return nil, nil, ErrNonCommonBlock
	}
	kb2 := k.miniStore.getByHash(hash2)
	if kb2 == nil {
		return nil, nil, ErrNonCommonBlock
	}

	// Phase 1: equalize heights.
	for kb1.num > kb2.num {
		branch1 = append(branch1, kb1)
		kb1 = k.resolveParent(kb1)
		if kb1 == nil {
			return nil, nil, ErrNonCommonBlock
		}
	}
	for kb2.num > kb1.num {
		branch2 = append(branch2, kb2)
		kb2 = k.resolveParent(kb2)
		if kb2 == nil {
			return nil, nil, ErrNonCommonBlock
		}
	}

	// Phase 2: walk together until LCA.
	for kb1.id != kb2.id {
		branch1 = append(branch1, kb1)
		branch2 = append(branch2, kb2)
		kb1 = k.resolveParent(kb1)
		if kb1 == nil {
			return nil, nil, ErrNonCommonBlock
		}
		kb2 = k.resolveParent(kb2)
		if kb2 == nil {
			return nil, nil, ErrNonCommonBlock
		}
	}

	return branch1, branch2, nil
}

// RemoveBlk removes a block from miniStore (never removing the pinned canonical
// head), then recomputes head only if the removed block was the current head.
func (k *KhaosDB) RemoveBlk(hash tcommon.Hash) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.canonicalPinned && k.canonicalHead != nil && k.canonicalHead.id == hash {
		return
	}
	if !k.miniStore.remove(hash) {
		return
	}
	if k.head != nil && k.head.id != hash {
		return
	}
	// Recompute head.
	maxN := k.miniStore.maxNum()
	k.miniStore.mu.Lock()
	var newHead *KhaosBlock
	for _, candidate := range k.miniStore.byNum[maxN] {
		if newHead == nil {
			newHead = candidate
		}
		if k.canonicalPinned && k.canonicalHead != nil && candidate.id == k.canonicalHead.id {
			newHead = candidate
			break
		}
	}
	k.miniStore.mu.Unlock()
	if newHead == nil && k.canonicalPinned {
		newHead = k.canonicalHead
	}
	k.head = newHead
}

// Pop rewinds the in-memory head pointer by one (does not touch committed state).
// Returns false if there is no in-window parent to rewind to.
func (k *KhaosDB) Pop() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.head == nil {
		return false
	}
	parent := k.resolveParent(k.head)
	if parent == nil {
		return false
	}
	k.head = parent
	return true
}

// SetHead sets the in-memory head to the KhaosBlock for the given block.
// Used in error-recovery paths.
func (k *KhaosDB) SetHead(block *types.Block) {
	if k == nil || block == nil {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	kb := k.miniStore.getByHash(block.Hash())
	if kb != nil {
		k.head = kb
	} else if k.canonicalPinned && k.canonicalHead != nil && k.canonicalHead.id == block.Hash() {
		k.miniStore.insert(k.canonicalHead, k.canonicalHead.num, k.canonicalHead.id)
		k.head = k.canonicalHead
	}
}

// ContainsBlock returns true if the hash is in miniStore.
func (k *KhaosDB) ContainsBlock(hash tcommon.Hash) bool {
	return k.readStore().getByHash(hash) != nil
}

// ContainsInMiniStore returns true if the hash is in the linked store.
func (k *KhaosDB) ContainsInMiniStore(hash tcommon.Hash) bool {
	return k.readStore().getByHash(hash) != nil
}

// GetBlock returns the block for the given hash from miniStore, or nil.
func (k *KhaosDB) GetBlock(hash tcommon.Hash) *types.Block {
	if kb := k.readStore().getByHash(hash); kb != nil {
		return kb.block
	}
	return nil
}

// Head returns the current highest block in the linked store.
func (k *KhaosDB) Head() *types.Block {
	k.mu.RLock()
	defer k.mu.RUnlock()
	if k.head == nil {
		return nil
	}
	return k.head.block
}

// HasData reports whether the linked store has any blocks.
func (k *KhaosDB) HasData() bool {
	return !k.readStore().empty()
}
