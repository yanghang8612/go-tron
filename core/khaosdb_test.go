package core

import (
	"fmt"
	"runtime"
	"testing"
	"weak"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// makeKhaosBlock builds a minimal Block with a given number and parentHash.
// Each unique (num, parentHash) pair gets a distinct hash because the RawData
// number field differs.
func makeKhaosTestBlock(num uint64, parentHash tcommon.Hash) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     int64(num),
				ParentHash: parentHash.Bytes(),
			},
		},
	})
}

// chainOfBlocks builds a linear chain of n blocks starting from genesis (num=0, parentHash=zero).
func chainOfBlocks(n int) []*types.Block {
	blocks := make([]*types.Block, n+1)
	blocks[0] = makeKhaosTestBlock(0, tcommon.Hash{})
	for i := 1; i <= n; i++ {
		blocks[i] = makeKhaosTestBlock(uint64(i), blocks[i-1].Hash())
	}
	return blocks
}

func TestKhaosDB_Push_Linear(t *testing.T) {
	k := NewKhaosDB()
	chain := chainOfBlocks(10)
	k.Start(chain[0])

	for i := 1; i <= 10; i++ {
		head, err := k.Push(chain[i])
		if err != nil {
			t.Fatalf("push block %d: %v", i, err)
		}
		if head.Number() != uint64(i) {
			t.Fatalf("head.Number() = %d, want %d", head.Number(), i)
		}
	}

	if k.Head().Number() != 10 {
		t.Fatalf("final head = %d, want 10", k.Head().Number())
	}
}

func TestKhaosDB_Push_Duplicate(t *testing.T) {
	k := NewKhaosDB()
	chain := chainOfBlocks(3)
	k.Start(chain[0])
	k.Push(chain[1])
	k.Push(chain[2])

	// Re-push block 1 — should succeed (idempotent insert doesn't error)
	// In practice the BlockChain deduplicates before calling Push, but KhaosDB
	// should not panic on a duplicate.
	_, err := k.Push(chain[1])
	if err != nil {
		t.Fatalf("re-push of existing block should not error: %v", err)
	}
}

func TestKhaosDB_Push_UnlinkedRejectedWithoutRetaining(t *testing.T) {
	k := NewKhaosDB()
	chain := chainOfBlocks(5)
	k.Start(chain[0])
	if _, err := k.Push(chain[1]); err != nil {
		t.Fatal(err)
	}

	// Push block 3 before block 2 → unlinked and NOT cached (java-tron #7047).
	_, err := k.Push(chain[3])
	if err != ErrUnlinkedBlock {
		t.Fatalf("want ErrUnlinkedBlock, got %v", err)
	}
	if k.ContainsBlock(chain[3].Hash()) {
		t.Fatal("unlinked block must not be retained in KhaosDB")
	}

	// Pushing block 2 links cleanly, and block 3 can then be pushed normally.
	if _, err := k.Push(chain[2]); err != nil {
		t.Fatalf("push block 2: %v", err)
	}
	if _, err := k.Push(chain[3]); err != nil {
		t.Fatalf("push block 3 after parent: %v", err)
	}
	if k.Head().Number() != 3 {
		t.Fatalf("head should be 3, got %d", k.Head().Number())
	}
}

func TestKhaosDB_ZeroParentHashAndCanonicalHeadPinning(t *testing.T) {
	k := NewKhaosDB()
	k.SetMaxSize(4)
	chain := chainOfBlocks(6)
	k.Start(chain[0])
	k.SetCanonicalHead(chain[0])
	for i := 1; i <= 3; i++ {
		if _, err := k.Push(chain[i]); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
		k.SetCanonicalHead(chain[i])
	}

	// Zellic 3.26: zero parent hash must be rejected once head != nil.
	zeroParent := makeKhaosTestBlock(100, tcommon.Hash{})
	if _, err := k.Push(zeroParent); err != ErrUnlinkedBlock {
		t.Fatalf("expected ErrUnlinkedBlock for zero parent hash, got %v", err)
	}

	// Zellic 3.1: pushing a long uncommitted fork taller than maxCapacity must
	// NEVER evict the pinned canonical head (chain[3]).
	parent := chain[3].Hash()
	for h := uint64(4); h <= 15; h++ {
		fb := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     int64(h),
					ParentHash: parent.Bytes(),
					Timestamp:  int64(h * 999),
				},
			},
		})
		if _, err := k.Push(fb); err != nil {
			t.Fatalf("push fork %d: %v", h, err)
		}
		parent = fb.Hash()
	}
	if !k.ContainsBlock(chain[3].Hash()) {
		t.Fatal("pinned canonical head was evicted by uncommitted fork (Zellic 3.1)")
	}
}

func TestKhaosDB_GetBranch_NoFork(t *testing.T) {
	k := NewKhaosDB()
	chain := chainOfBlocks(5)
	k.Start(chain[0])
	for i := 1; i <= 5; i++ {
		k.Push(chain[i])
	}

	// Same hash for both arguments → both branches empty.
	b1, b2, err := k.GetBranch(chain[5].Hash(), chain[5].Hash())
	if err != nil {
		t.Fatal(err)
	}
	if len(b1) != 0 || len(b2) != 0 {
		t.Fatalf("same hash: want empty branches, got %d/%d", len(b1), len(b2))
	}
}

func TestKhaosDB_GetBranch_10Block(t *testing.T) {
	// Common stem: blocks 0-5.
	// Fork A from block 5: blocks 6A, 7A, 8A.
	// Fork B from block 5: blocks 6B, 7B, 8B.
	k := NewKhaosDB()
	stem := chainOfBlocks(5)
	k.Start(stem[0])
	for i := 1; i <= 5; i++ {
		k.Push(stem[i])
	}

	// Build fork A (number 6-8, chained from stem[5]).
	forkA := make([]*types.Block, 4) // [0]=stem[5], [1..3]=A blocks
	forkA[0] = stem[5]
	for i := 1; i <= 3; i++ {
		forkA[i] = makeKhaosTestBlock(uint64(5+i), forkA[i-1].Hash())
		_, err := k.Push(forkA[i])
		if err != nil {
			t.Fatalf("push forkA[%d]: %v", i, err)
		}
	}

	// Build fork B (distinct blocks at same heights, also chained from stem[5]).
	forkB := make([]*types.Block, 4)
	forkB[0] = stem[5]
	for i := 1; i <= 3; i++ {
		// Use a different timestamp byte to get a distinct hash.
		forkB[i] = types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     int64(5 + i),
					ParentHash: forkB[i-1].Hash().Bytes(),
					Timestamp:  int64(i * 1000), // distinguishes from forkA
				},
			},
		})
		_, err := k.Push(forkB[i])
		if err != nil {
			t.Fatalf("push forkB[%d]: %v", i, err)
		}
	}

	// GetBranch(tipA, tipB) should return 3 blocks on each side (6A/7A/8A and 6B/7B/8B).
	b1, b2, err := k.GetBranch(forkA[3].Hash(), forkB[3].Hash())
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if len(b1) != 3 {
		t.Fatalf("branch A: want 3 blocks, got %d", len(b1))
	}
	if len(b2) != 3 {
		t.Fatalf("branch B: want 3 blocks, got %d", len(b2))
	}
	// LCA must be stem[5].
	lcaHash := b1[len(b1)-1].ParentHash()
	if lcaHash != stem[5].Hash() {
		t.Fatalf("LCA hash = %x, want stem[5] = %x", lcaHash, stem[5].Hash())
	}
}

func TestKhaosDB_GetBranch_AsymmetricDepth(t *testing.T) {
	// Common stem 0-5; branch A extends 3 more (6A/7A/8A);
	// branch B extends only 1 (6B). LCA = stem[5].
	k := NewKhaosDB()
	stem := chainOfBlocks(5)
	k.Start(stem[0])
	for i := 1; i <= 5; i++ {
		k.Push(stem[i])
	}

	branchA := make([]*types.Block, 4)
	branchA[0] = stem[5]
	for i := 1; i <= 3; i++ {
		branchA[i] = makeKhaosTestBlock(uint64(5+i), branchA[i-1].Hash())
		k.Push(branchA[i])
	}

	branchB1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     6,
				ParentHash: stem[5].Hash().Bytes(),
				Timestamp:  99999,
			},
		},
	})
	k.Push(branchB1)

	b1, b2, err := k.GetBranch(branchA[3].Hash(), branchB1.Hash())
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if len(b1) != 3 {
		t.Fatalf("branch A: want 3, got %d", len(b1))
	}
	if len(b2) != 1 {
		t.Fatalf("branch B: want 1, got %d", len(b2))
	}
}

func TestKhaosDB_Eviction(t *testing.T) {
	const cap = 10
	k := NewKhaosDB()
	k.SetMaxSize(cap)

	chain := chainOfBlocks(cap + 5)
	k.Start(chain[0])
	for i := 1; i <= cap+5; i++ {
		k.Push(chain[i])
	}

	// Blocks with num ≤ head.num - cap should be evicted.
	headNum := uint64(cap + 5)
	threshold := headNum - uint64(cap)
	for i := 1; i <= int(threshold); i++ {
		if k.ContainsInMiniStore(chain[i].Hash()) {
			t.Errorf("block %d should have been evicted (threshold=%d)", i, threshold)
		}
	}
	// Blocks above the threshold must still be present.
	for i := int(threshold) + 1; i <= cap+5; i++ {
		if !k.ContainsInMiniStore(chain[i].Hash()) {
			t.Errorf("block %d should still be in miniStore", i)
		}
	}
}

func TestKhaosDB_RemoveBlk_UpdatesHead(t *testing.T) {
	k := NewKhaosDB()
	chain := chainOfBlocks(5)
	k.Start(chain[0])
	for i := 1; i <= 5; i++ {
		k.Push(chain[i])
	}
	if k.Head().Number() != 5 {
		t.Fatal("pre-condition: head should be 5")
	}

	k.RemoveBlk(chain[5].Hash())
	if k.ContainsInMiniStore(chain[5].Hash()) {
		t.Fatal("block 5 should be removed")
	}
	// Head should now be the highest remaining block (4).
	if k.Head().Number() != 4 {
		t.Fatalf("head after removing block 5: got %d, want 4", k.Head().Number())
	}
}

func TestKhaosDB_Pop(t *testing.T) {
	k := NewKhaosDB()
	chain := chainOfBlocks(3)
	k.Start(chain[0])
	for i := 1; i <= 3; i++ {
		k.Push(chain[i])
	}

	ok := k.Pop()
	if !ok {
		t.Fatal("Pop should return true when parent exists")
	}
	if k.Head().Number() != 2 {
		t.Fatalf("head after Pop: got %d, want 2", k.Head().Number())
	}
}

func TestKhaosDB_BadBlockNumber(t *testing.T) {
	k := NewKhaosDB()
	chain := chainOfBlocks(2)
	k.Start(chain[0])
	k.Push(chain[1])

	// Block claims number 5 but parent is block 1 (num=1 → expected 2).
	bad := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     5,
				ParentHash: chain[1].Hash().Bytes(),
			},
		},
	})
	_, err := k.Push(bad)
	if err != ErrBadBlockNumber {
		t.Fatalf("want ErrBadBlockNumber, got %v", err)
	}
}

// TestKhaosDB_GetBranch_WindowExceeded verifies that GetBranch returns
// ErrNonCommonBlock when the LCA has been evicted from the window.
func TestKhaosDB_GetBranch_WindowExceeded(t *testing.T) {
	const cap = 5
	k := NewKhaosDB()
	k.SetMaxSize(cap)

	// Build stem of 20 blocks; LCA will be evicted.
	chain := chainOfBlocks(20)
	k.Start(chain[0])
	for i := 1; i <= 10; i++ {
		k.Push(chain[i])
	}

	// Fork from block 3 — but first push 20 more blocks on main chain to evict it.
	// (We can't actually fork from block 3 since it's already evicted after head=15.)
	// Instead: start a fresh KhaosDB with cap=5, build common stem of 3 blocks,
	// then fork, then push 6 more on main to evict the LCA.
	k2 := NewKhaosDB()
	k2.SetMaxSize(5)
	stem2 := chainOfBlocks(3)
	k2.Start(stem2[0])
	k2.Push(stem2[1])
	k2.Push(stem2[2])
	k2.Push(stem2[3])

	// Fork at block 3: forkTip at height 4.
	forkTip := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     4,
				ParentHash: stem2[3].Hash().Bytes(),
				Timestamp:  7777,
			},
		},
	})
	k2.Push(forkTip)

	// Extend main chain 8 more blocks — this evicts blocks 0-3 (LCA is block 3).
	ext := make([]*types.Block, 9)
	ext[0] = stem2[3]
	for i := 1; i <= 8; i++ {
		ext[i] = makeKhaosTestBlock(uint64(3+i), ext[i-1].Hash())
		k2.Push(ext[i])
	}

	// LCA (block 3) should now be evicted from mainStore; GetBranch must error.
	_, _, err := k2.GetBranch(ext[8].Hash(), forkTip.Hash())
	if err != ErrNonCommonBlock {
		t.Fatalf("want ErrNonCommonBlock after LCA eviction, got %v", err)
	}
}

// pushWeak pushes a freshly-built block and returns a weak pointer to it, plus
// its hash and number, WITHOUT leaking a strong reference into the caller's
// frame. Keeping the block only inside this helper frame ensures no lingering
// stack slot keeps it alive once the helper returns, so a later weak-pointer
// check observes only references held by KhaosDB itself.
func pushWeak(t *testing.T, k *KhaosDB, num uint64, parentHash tcommon.Hash) (weak.Pointer[types.Block], tcommon.Hash, uint64) {
	t.Helper()
	b := makeKhaosTestBlock(num, parentHash)
	w := weak.Make(b)
	h := b.Hash()
	if _, err := k.Push(b); err != nil {
		t.Fatalf("push block %d: %v", num, err)
	}
	return w, h, num
}

// TestKhaosDB_EvictedBlocksAreCollectable is a leak regression: once a block
// slides out of the eviction window it must become collectable. java-tron keeps
// each KhaosBlock's parent as a WeakReference (KhaosDatabase.java) precisely so
// the decoded block can be GC'd after it leaves the window; a strong parent
// pointer would chain head→…→genesis and pin every block (and its decoded
// *types.Block) seen since process start — an unbounded heap leak under sync.
func TestKhaosDB_EvictedBlocksAreCollectable(t *testing.T) {
	const capacity = 64
	const total = capacity * 4

	k := NewKhaosDB()
	k.SetMaxSize(capacity)
	genesis := makeKhaosTestBlock(0, tcommon.Hash{})
	k.Start(genesis)

	earlyWeak, earlyHash, earlyNum := pushWeak(t, k, 1, genesis.Hash())
	genesis = nil

	// Extend far past capacity, threading ONLY the previous hash forward — never
	// retaining a *types.Block — so the early block is reachable solely through
	// whatever KhaosDB itself holds.
	prevHash := earlyHash
	for i := earlyNum + 1; i <= total; i++ {
		b := makeKhaosTestBlock(i, prevHash)
		if _, err := k.Push(b); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
		prevHash = b.Hash()
	}

	if k.ContainsInMiniStore(earlyHash) {
		t.Fatal("precondition failed: early block should have been evicted from miniStore")
	}

	var collected bool
	for attempt := 0; attempt < 10; attempt++ {
		runtime.GC()
		if earlyWeak.Value() == nil {
			collected = true
			break
		}
	}
	// Keep k alive across the whole GC loop: otherwise the compiler would treat
	// k as dead after its last use above, collect the entire KhaosDB (head chain
	// included), and the block would appear collectable even WITH the leak. In
	// production KhaosDB lives for the process lifetime, so this models reality.
	runtime.KeepAlive(k)
	if !collected {
		t.Fatal("evicted block is still reachable after GC: KhaosDB leaks the parent-pointer chain")
	}
}

// Verify ContainsBlock and GetBlock cover linked blocks and reject orphans.
func TestKhaosDB_GetBlock(t *testing.T) {
	k := NewKhaosDB()
	chain := chainOfBlocks(2)
	k.Start(chain[0])
	k.Push(chain[1])

	// Unlinked block is rejected and not retained (#7047).
	orphan := makeKhaosTestBlock(99, tcommon.HexToHash(fmt.Sprintf("%064d", 99)))
	if _, err := k.Push(orphan); err != ErrUnlinkedBlock {
		t.Fatalf("expected ErrUnlinkedBlock for orphan, got %v", err)
	}

	if k.GetBlock(chain[1].Hash()) == nil {
		t.Error("block 1 should be retrievable from miniStore")
	}
	if k.GetBlock(orphan.Hash()) != nil {
		t.Error("unlinked orphan must not be retained in KhaosDB")
	}
	if k.GetBlock(tcommon.Hash{0xff}) != nil {
		t.Error("unknown hash should return nil")
	}
}

// TestKhaosDB_HeapEvictionEdgeCases verifies CHAIN-26 across steady-state
// sliding eviction, out-of-order fork insertions, dynamic SetMaxSize shrinks,
// pinned canonical block retention at num <= threshold, multi-block heights,
// and remove+reinsert compaction.
func TestKhaosDB_HeapEvictionEdgeCases(t *testing.T) {
	// 1. Steady-state window eviction + out-of-order fork + multi-block heights + dynamic shrink.
	k := NewKhaosDB()
	k.SetMaxSize(10)
	stem := chainOfBlocks(15)
	k.Start(stem[0])
	for i := 1; i <= 12; i++ {
		if _, err := k.Push(stem[i]); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
	}
	// Head is 12, cap is 10 -> threshold = 2: blocks 0..2 evicted, 3..12 retained.
	for i := 0; i <= 2; i++ {
		if k.ContainsBlock(stem[i].Hash()) {
			t.Fatalf("block %d should have been evicted", i)
		}
	}
	for i := 3; i <= 12; i++ {
		if !k.ContainsBlock(stem[i].Hash()) {
			t.Fatalf("block %d should still be retained", i)
		}
	}

	// Out-of-order fork insertion at height 5 (multi-block height with stem[5]).
	fork5 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     5,
				ParentHash: stem[4].Hash().Bytes(),
				Timestamp:  99_999,
			},
		},
	})
	if _, err := k.Push(fork5); err != nil {
		t.Fatalf("push fork5: %v", err)
	}
	if !k.ContainsBlock(fork5.Hash()) || !k.ContainsBlock(stem[5].Hash()) {
		t.Fatal("both stem[5] and fork5 should coexist at height 5")
	}

	// Dynamic shrink SetMaxSize(4) followed by pushing stem[13]: threshold = 13-4 = 9 -> 3..9 (including fork5!) evicted.
	k.SetMaxSize(4)
	if _, err := k.Push(stem[13]); err != nil {
		t.Fatalf("push stem[13]: %v", err)
	}
	if k.ContainsBlock(fork5.Hash()) {
		t.Fatal("fork5 at height 5 was not evicted after dynamic shrink")
	}
	for i := 3; i <= 9; i++ {
		if k.ContainsBlock(stem[i].Hash()) {
			t.Fatalf("block %d should have been evicted after shrink", i)
		}
	}
	for i := 10; i <= 13; i++ {
		if !k.ContainsBlock(stem[i].Hash()) {
			t.Fatalf("block %d should remain after shrink", i)
		}
	}

	// 2. Pinned canonical block retention at num <= threshold AND later eviction once unpinned.
	store := newKhaosStore(5)
	pinnedBlk := makeKhaosTestBlock(2, tcommon.Hash{1})
	pinnedKB := &KhaosBlock{block: pinnedBlk, id: pinnedBlk.Hash(), num: 2}
	siblingBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 2, ParentHash: tcommon.Hash{1}.Bytes(), Timestamp: 777},
		},
	})
	siblingKB := &KhaosBlock{block: siblingBlk, id: siblingBlk.Hash(), num: 2}
	store.insert(pinnedKB, 2, pinnedKB.id)
	store.insert(siblingKB, 2, pinnedKB.id)

	// Advance anchor to 10 (threshold = 5 >= 2) while keeping pinnedKB pinned:
	// siblingKB at height 2 MUST be evicted while pinnedKB MUST survive.
	blk10 := makeKhaosTestBlock(10, tcommon.Hash{9})
	store.insert(&KhaosBlock{block: blk10, id: blk10.Hash(), num: 10}, 10, pinnedKB.id)
	if store.getByHash(siblingKB.id) != nil {
		t.Fatal("unpinned sibling at height 2 should be evicted")
	}
	if store.getByHash(pinnedKB.id) == nil {
		t.Fatal("pinned block at height 2 should be retained")
	}

	// Once pin moves to blk10, pinnedKB at height 2 MUST be evicted on next insert!
	blk11 := makeKhaosTestBlock(11, blk10.Hash())
	store.insert(&KhaosBlock{block: blk11, id: blk11.Hash(), num: 11}, 11, blk10.Hash())
	if store.getByHash(pinnedKB.id) != nil {
		t.Fatal("previously pinned block at height 2 was not evicted after pin moved")
	}

	// 3. Repeated remove + reinsert triggers heap compaction without losing heights.
	compactStore := newKhaosStore(100)
	for i := 0; i < 150; i++ {
		b := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: int64(i + 1)},
			},
		})
		kb := &KhaosBlock{block: b, id: b.Hash(), num: 1}
		compactStore.insert(kb, 1, tcommon.Hash{})
		if i < 149 {
			compactStore.remove(kb.id)
		}
	}
	if len(compactStore.numHeap) > 2*len(compactStore.byNum)+64 {
		t.Fatalf("numHeap not compacted: len=%d byNum=%d", len(compactStore.numHeap), len(compactStore.byNum))
	}
	// Evict height 1 via anchor 105 (threshold=5 >= 1): the surviving block at height 1 MUST be evicted!
	b105 := makeKhaosTestBlock(105, tcommon.Hash{1})
	compactStore.insert(&KhaosBlock{block: b105, id: b105.Hash(), num: 105}, 105, tcommon.Hash{})
	if len(compactStore.byNum[1]) != 0 {
		t.Fatalf("compacted height 1 was lost from numHeap and not evicted: %d left", len(compactStore.byNum[1]))
	}
}

func BenchmarkKhaosDB_InsertWindow1000(b *testing.B) {
	k := NewKhaosDB()
	k.SetMaxSize(1000)
	prev := makeKhaosTestBlock(0, tcommon.Hash{})
	k.Start(prev)
	// Warm up window to full capacity (1000 blocks).
	for i := uint64(1); i <= 1000; i++ {
		next := makeKhaosTestBlock(i, prev.Hash())
		if _, err := k.Push(next); err != nil {
			b.Fatal(err)
		}
		prev = next
	}
	// Pre-build blocks so the benchmark measures KhaosDB.Push (not block hashing).
	prebuilt := make([]*types.Block, b.N)
	cur := prev
	for i := 0; i < b.N; i++ {
		next := makeKhaosTestBlock(1001+uint64(i), cur.Hash())
		prebuilt[i] = next
		cur = next
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := k.Push(prebuilt[i]); err != nil {
			b.Fatal(err)
		}
	}
}
