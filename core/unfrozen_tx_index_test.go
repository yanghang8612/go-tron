package core

import (
	"encoding/binary"
	"sync"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
)

func makeUnfrozenTestHash(prefix uint16, suffix36 uint64, tail uint64) tcommon.Hash {
	var h tcommon.Hash
	binary.BigEndian.PutUint16(h[0:2], prefix)
	// Pack suffix36 into top 36 bits of bytes [2:10], tail into remaining 28 bits + [10:18].
	word := (suffix36 << 28) | (tail & ((uint64(1) << 28) - 1))
	binary.BigEndian.PutUint64(h[2:10], word)
	binary.BigEndian.PutUint64(h[10:18], tail)
	return h
}

func makeUnfrozenTestTx(nonce uint64) *types.Transaction {
	var ref [8]byte
	binary.BigEndian.PutUint64(ref[:], nonce)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: ref[:2],
			RefBlockHash:  ref[:],
			Timestamp:     int64(nonce + 1),
		},
	})
}

func TestUnfrozenTxIndex_ActiveAndSealedLookup(t *testing.T) {
	idx := NewUnfrozenTxIndex(0)

	// Populate blocks spanning 3 sealed 4,096-block sub-epochs [0,12288) plus
	// active tail [12288, 12305], including empty blocks and crafted 52-bit
	// fingerprint collisions in both small buckets and a >32-entry large bucket
	// (to cover both linear and binary-search lookup paths).
	const collidePrefix uint16 = 0xCAFE
	const collideSuffix uint64 = 0x123456789 // 36-bit suffix

	hSealedCollA := makeUnfrozenTestHash(collidePrefix, collideSuffix, 1)
	hSealedCollB := makeUnfrozenTestHash(collidePrefix, collideSuffix, 2)
	hActiveColl := makeUnfrozenTestHash(collidePrefix, collideSuffix, 3)

	// Block 0: empty (0 txs).
	idx.AddBlockHashes(0, nil)
	// Block 10: two colliding hashes + one unique hash.
	hBlock10Unique := makeUnfrozenTestHash(0x0001, 0xABC, 10)
	idx.AddBlockHashes(10, []tcommon.Hash{hSealedCollA, hBlock10Unique})
	// Block 4095 (last block of sub-epoch 0): colliding hash B.
	idx.AddBlockHashes(4095, []tcommon.Hash{hSealedCollB})

	// Sub-epoch 1 [4096, 8192): insert 48 hashes sharing prefix 0xBEEF so the
	// bucket exceeds the 32-entry linear threshold and exercises sort.Search.
	const largeBucketPrefix uint16 = 0xBEEF
	largeHashes := make([]tcommon.Hash, 48)
	for i := range largeHashes {
		largeHashes[i] = makeUnfrozenTestHash(largeBucketPrefix, uint64(i*7+3), uint64(i+100))
	}
	idx.AddBlockHashes(5000, largeHashes[:24])
	idx.AddBlockHashes(6000, largeHashes[24:])

	// Sub-epoch 2 [8192, 12288): completely empty blocks (offsets should stay nil).
	// Active tail [12288, ...): colliding hash C + unique active hash.
	hActiveUnique := makeUnfrozenTestHash(0x9999, 0x55555, 99)
	idx.AddBlockHashes(12288, []tcommon.Hash{hActiveColl, hActiveUnique})
	idx.AddBlockHashes(12300, []tcommon.Hash{makeUnfrozenTestHash(0x7777, 0x1, 7)})

	wantTotal := uint64(2 + 1 + 48 + 2 + 1)
	if got := idx.UnfrozenTxCount(); got != wantTotal {
		t.Fatalf("UnfrozenTxCount before seal = %d, want %d", got, wantTotal)
	}

	// Seal up to 12287 -> seals [0,4096), [4096,8192), [8192,12288); leaves 12288 & 12300 active.
	idx.SealUpTo(12287)
	if got := idx.UnfrozenTxCount(); got != wantTotal {
		t.Fatalf("UnfrozenTxCount after seal = %d, want %d", got, wantTotal)
	}

	// Verify colliding lookup across sealed + active returns BOTH sealed colliding
	// locations (same 52-bit fingerprint) and exact active match (full 32B hash).
	cands := idx.LookupCandidates(hSealedCollA, 0, 12300, nil)
	if len(cands) != 2 {
		t.Fatalf("LookupCandidates(hSealedCollA) = %+v, want 2 sealed 52-bit matches", cands)
	}
	if cands[0] != (UnfrozenTxLocation{BlockNum: 10, TxIndex: 0}) ||
		cands[1] != (UnfrozenTxLocation{BlockNum: 4095, TxIndex: 0}) {
		t.Fatalf("unexpected sealed collision candidates: %+v", cands)
	}

	// Lookup hActiveColl across [0, 12300] should return the 2 sealed 52-bit
	// collisions PLUS the exact active match at block 12288.
	cands = idx.LookupCandidates(hActiveColl, 0, 12300, nil)
	if len(cands) != 3 {
		t.Fatalf("LookupCandidates(hActiveColl) = %+v, want 3 matches", cands)
	}
	if cands[2] != (UnfrozenTxLocation{BlockNum: 12288, TxIndex: 0}) {
		t.Fatalf("unexpected active candidate: %+v", cands[2])
	}

	// Verify all 48 entries in the large (>32) binary-searched prefix bucket.
	for i, h := range largeHashes {
		got := idx.LookupCandidates(h, 0, 12300, nil)
		wantBlock := uint64(5000)
		wantIdx := uint16(i)
		if i >= 24 {
			wantBlock = 6000
			wantIdx = uint16(i - 24)
		}
		if len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: wantBlock, TxIndex: wantIdx}) {
			t.Fatalf("large bucket hash[%d] = %+v, want {BlockNum:%d TxIndex:%d}", i, got, wantBlock, wantIdx)
		}
	}

	// Verify HasCandidateBefore boundary semantics (strictly < blockNum).
	if got, ok := idx.HasCandidateBefore(hBlock10Unique, 0, 10); ok || len(got) != 0 {
		t.Fatalf("HasCandidateBefore(block 10, at 10) = (%+v, %v), want empty/false", got, ok)
	}
	if got, ok := idx.HasCandidateBefore(hBlock10Unique, 0, 11); !ok || len(got) != 1 || got[0].BlockNum != 10 {
		t.Fatalf("HasCandidateBefore(block 10, at 11) = (%+v, %v), want block 10", got, ok)
	}
	if got, ok := idx.HasCandidateBefore(hActiveUnique, 12288, 12288); ok || len(got) != 0 {
		t.Fatalf("HasCandidateBefore(active, at 12288) = (%+v, %v), want false", got, ok)
	}
	if got, ok := idx.HasCandidateBefore(hActiveUnique, 12288, 12289); !ok || len(got) != 1 || got[0].BlockNum != 12288 {
		t.Fatalf("HasCandidateBefore(active, at 12289) = (%+v, %v), want block 12288", got, ok)
	}

	// Unknown hash misses cleanly.
	if got := idx.LookupCandidates(makeUnfrozenTestHash(0x1111, 0x9999, 1), 0, 12300, nil); len(got) != 0 {
		t.Fatalf("unexpected hit for unknown hash: %+v", got)
	}
}

func TestUnfrozenTxIndex_AdvanceFrozenCoverageAndBounds(t *testing.T) {
	// Start at unaligned frozenCoverage = 1000.
	idx := NewUnfrozenTxIndex(1000)
	if idx.FrozenCoverage() != 1000 {
		t.Fatalf("initial FrozenCoverage = %d, want 1000", idx.FrozenCoverage())
	}

	// Adding block < frozenCov MUST be ignored.
	hBelow := makeUnfrozenTestHash(0x1001, 1, 1)
	idx.AddBlockHashes(999, []tcommon.Hash{hBelow})
	if idx.UnfrozenTxCount() != 0 {
		t.Fatalf("block below frozenCov should be ignored, got count %d", idx.UnfrozenTxCount())
	}

	h1000 := makeUnfrozenTestHash(0x1001, 2, 2)
	h2500 := makeUnfrozenTestHash(0x1002, 3, 3)
	h4095 := makeUnfrozenTestHash(0x1003, 4, 4)
	h5000 := makeUnfrozenTestHash(0x1004, 5, 5)
	h9000 := makeUnfrozenTestHash(0x1005, 6, 6)
	idx.AddBlockHashes(1000, []tcommon.Hash{h1000})
	idx.AddBlockHashes(2500, []tcommon.Hash{h2500})
	idx.AddBlockHashes(4095, []tcommon.Hash{h4095})
	idx.AddBlockHashes(5000, []tcommon.Hash{h5000})
	idx.AddBlockHashes(9000, []tcommon.Hash{h9000})

	idx.SealUpTo(8191) // seals [0,4096) with minValid=1000, and [4096,8192); 9000 stays active.
	if idx.UnfrozenTxCount() != 5 {
		t.Fatalf("count = %d, want 5", idx.UnfrozenTxCount())
	}

	// Unaligned AdvanceFrozenCoverage(2500): compacts leading sealed sub-epoch [0,4096) in place.
	genBefore := idx.Generation()
	idx.AdvanceFrozenCoverage(2500)
	if idx.FrozenCoverage() != 2500 || idx.Generation() != genBefore+1 {
		t.Fatalf("after AdvanceFrozenCoverage(2500): cov=%d gen=%d (want %d)", idx.FrozenCoverage(), idx.Generation(), genBefore+1)
	}
	if idx.UnfrozenTxCount() != 4 {
		t.Fatalf("count after AdvanceFrozenCoverage(2500) = %d, want 4", idx.UnfrozenTxCount())
	}
	if got := idx.LookupCandidates(h1000, 0, 9000, nil); len(got) != 0 {
		t.Fatalf("dropped h1000 still found: %+v", got)
	}
	if got := idx.LookupCandidates(h2500, 0, 9000, nil); len(got) != 1 || got[0].BlockNum != 2500 {
		t.Fatalf("retained h2500 lookup = %+v, want block 2500", got)
	}

	// Aligned AdvanceFrozenCoverage(8192): drops both sealed sub-epochs completely, keeps active 9000.
	genBefore8192 := idx.Generation()
	idx.AdvanceFrozenCoverage(8192)
	if gotGen := idx.Generation(); gotGen != genBefore8192+1 {
		t.Fatalf("single AdvanceFrozenCoverage(8192) bumped generation by %d, want 1", gotGen-genBefore8192)
	}
	if idx.UnfrozenTxCount() != 1 {
		t.Fatalf("count after AdvanceFrozenCoverage(8192) = %d, want 1", idx.UnfrozenTxCount())
	}
	if got := idx.LookupCandidates(h5000, 0, 9000, nil); len(got) != 0 {
		t.Fatalf("dropped h5000 still found: %+v", got)
	}
	if got := idx.LookupCandidates(h9000, 0, 9000, nil); len(got) != 1 || got[0].BlockNum != 9000 {
		t.Fatalf("retained active h9000 lookup = %+v, want block 9000", got)
	}

	// AdvanceFrozenCoverage past active tail drops active block too.
	genBefore65536 := idx.Generation()
	idx.AdvanceFrozenCoverage(65536)
	if gotGen := idx.Generation(); gotGen != genBefore65536+1 {
		t.Fatalf("single AdvanceFrozenCoverage(65536) bumped generation by %d, want 1", gotGen-genBefore65536)
	}
	if idx.UnfrozenTxCount() != 0 || idx.FrozenCoverage() != 65536 {
		t.Fatalf("after AdvanceFrozenCoverage(65536): count=%d cov=%d", idx.UnfrozenTxCount(), idx.FrozenCoverage())
	}
	// Monotonicity: retreating coverage is a no-op.
	genNow := idx.Generation()
	idx.AdvanceFrozenCoverage(10000)
	if idx.FrozenCoverage() != 65536 || idx.Generation() != genNow {
		t.Fatalf("retreating AdvanceFrozenCoverage mutated state: cov=%d gen=%d", idx.FrozenCoverage(), idx.Generation())
	}
}

func TestUnfrozenTxIndex_AdvanceFrozenCoverageGenerationBeforeNarrowing(t *testing.T) {
	// Any reader observing the narrowed FrozenCoverage() MUST subsequently
	// observe a bumped Generation() (never newCoverage paired with pre-freeze gen).
	const rounds = 200
	for round := 0; round < rounds; round++ {
		idx := NewUnfrozenTxIndex(0)
		idx.AddBlockHashes(5, []tcommon.Hash{makeUnfrozenTestHash(0x0005, 5, uint64(round))})
		gen0 := idx.Generation()
		start := make(chan struct{})
		errCh := make(chan uint64, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			<-start
			for idx.FrozenCoverage() == 0 {
				if g := idx.Generation(); g > gen0 {
					// Once generation advances first, loop until coverage moves or stop.
					if idx.FrozenCoverage() >= 65536 {
						break
					}
				}
			}
			// Re-check the exact consumer order: FrozenCoverage() followed by Generation().
			cov := idx.FrozenCoverage()
			gen := idx.Generation()
			if cov >= 65536 && gen <= gen0 {
				errCh <- gen
			}
		})
		wg.Go(func() {
			<-start
			idx.AdvanceFrozenCoverage(65536)
		})
		close(start)
		wg.Wait()
		select {
		case badGen := <-errCh:
			t.Fatalf("round %d observed new FrozenCoverage with stale generation %d == gen0 %d", round, badGen, gen0)
		default:
		}
	}
}

func TestUnfrozenTxIndex_ReorgAndRemoveBlock(t *testing.T) {
	idx := NewUnfrozenTxIndex(0)

	h100 := makeUnfrozenTestHash(0x0100, 100, 100)
	h2500Old := makeUnfrozenTestHash(0x0250, 2500, 1)
	h5000Old := makeUnfrozenTestHash(0x0500, 5000, 1)
	h9000Active := makeUnfrozenTestHash(0x0900, 9000, 1)
	h9001Active := makeUnfrozenTestHash(0x0901, 9001, 1)

	idx.AddBlockHashes(100, []tcommon.Hash{h100})
	idx.AddBlockHashes(2500, []tcommon.Hash{h2500Old})
	idx.AddBlockHashes(5000, []tcommon.Hash{h5000Old})
	idx.SealUpTo(8191) // seals [0,4096) and [4096,8192).
	idx.AddBlockHashes(9000, []tcommon.Hash{h9000Active})
	idx.AddBlockHashes(9001, []tcommon.Hash{h9001Active})

	// 1) RemoveBlock for uncommitted async-commit failure rollback.
	gen := idx.Generation()
	idx.RemoveBlock(9001)
	if idx.Generation() <= gen || idx.UnfrozenTxCount() != 4 {
		t.Fatalf("RemoveBlock(9001): gen=%d (prev=%d) count=%d, want 4", idx.Generation(), gen, idx.UnfrozenTxCount())
	}
	if got := idx.LookupCandidates(h9001Active, 0, 10000, nil); len(got) != 0 {
		t.Fatalf("removed block 9001 still visible: %+v", got)
	}

	// 1b) Replacing an active block with an empty block clears its old entries.
	idx.AddBlockHashes(9001, []tcommon.Hash{h9001Active})
	gen = idx.Generation()
	idx.AddBlockHashes(9001, nil)
	if idx.Generation() <= gen || idx.UnfrozenTxCount() != 4 {
		t.Fatalf("empty replacement on block 9001: gen=%d (prev=%d) count=%d, want 4", idx.Generation(), gen, idx.UnfrozenTxCount())
	}
	if got := idx.LookupCandidates(h9001Active, 0, 10000, nil); len(got) != 0 {
		t.Fatalf("replaced block 9001 still visible: %+v", got)
	}

	// 2) Live RewindAfter inside active tail.
	idx.RewindAfter(8999)
	if idx.UnfrozenTxCount() != 3 {
		t.Fatalf("after RewindAfter(8999): count=%d, want 3", idx.UnfrozenTxCount())
	}
	if got := idx.LookupCandidates(h9000Active, 0, 10000, nil); len(got) != 0 {
		t.Fatalf("rewound active block 9000 still visible: %+v", got)
	}

	// 3) Offline RewindAfter mid-sealed sub-epoch (drops [4096,8192) and compacts [0,4096) to <= 2000).
	idx.RewindAfter(2000)
	if idx.UnfrozenTxCount() != 1 {
		t.Fatalf("after RewindAfter(2000): count=%d, want 1", idx.UnfrozenTxCount())
	}
	if got := idx.LookupCandidates(h100, 0, 10000, nil); len(got) != 1 || got[0].BlockNum != 100 {
		t.Fatalf("block 100 missing after RewindAfter(2000): %+v", got)
	}
	if got := idx.LookupCandidates(h2500Old, 0, 10000, nil); len(got) != 0 {
		t.Fatalf("stale block 2500 survived RewindAfter(2000): %+v", got)
	}
	if got := idx.LookupCandidates(h5000Old, 0, 10000, nil); len(got) != 0 {
		t.Fatalf("stale block 5000 survived RewindAfter(2000): %+v", got)
	}

	// 4) Insert replacement fork blocks > 2000 inside the partial sub-epoch and re-seal.
	h2500New := makeUnfrozenTestHash(0x0251, 2501, 999)
	h4095New := makeUnfrozenTestHash(0x0409, 4095, 999)
	h5000New := makeUnfrozenTestHash(0x0501, 5001, 999)
	idx.AddBlockHashes(2500, []tcommon.Hash{h2500New})
	idx.AddBlockHashes(4095, []tcommon.Hash{h4095New})
	idx.AddBlockHashes(5000, []tcommon.Hash{h5000New})
	if idx.UnfrozenTxCount() != 4 {
		t.Fatalf("count before re-seal = %d, want 4", idx.UnfrozenTxCount())
	}

	// Re-seal through 8191: must merge partial [0,2000] with active [2001,4095] and seal [4096,8192).
	idx.SealUpTo(8191)
	if idx.UnfrozenTxCount() != 4 {
		t.Fatalf("count after re-seal = %d, want 4", idx.UnfrozenTxCount())
	}
	for name, tc := range map[string]struct {
		h     tcommon.Hash
		block uint64
	}{
		"h100":     {h100, 100},
		"h2500New": {h2500New, 2500},
		"h4095New": {h4095New, 4095},
		"h5000New": {h5000New, 5000},
	} {
		got := idx.LookupCandidates(tc.h, 0, 10000, nil)
		if len(got) != 1 || got[0].BlockNum != tc.block {
			t.Fatalf("%s lookup after re-seal = %+v, want block %d", name, got, tc.block)
		}
	}
	if got := idx.LookupCandidates(h5000Old, 0, 10000, nil); len(got) != 0 {
		t.Fatalf("old block 5000 reappeared after re-seal: %+v", got)
	}
}

func TestUnfrozenTxIndex_CanonicalAliasParity(t *testing.T) {
	// Construct a non-canonical wire Transaction whose RawData contains
	// out-of-order unknown protobuf fields so CanonicalJavaTransactionHash(tx) != tx.Hash().
	var unk []byte
	unk = protowire.AppendTag(unk, 99, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 7)
	unk = protowire.AppendTag(unk, 50, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 3)

	raw := &corepb.TransactionRaw{
		RefBlockBytes: []byte{0x01, 0x02},
		RefBlockHash:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Timestamp:     1700000000000,
	}
	raw.ProtoReflect().SetUnknown(unk)
	tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: raw})
	normalTx := makeUnfrozenTestTx(42)

	wireHash := tx.Hash()
	canonHash := types.CanonicalJavaTransactionHash(tx)
	if wireHash == canonHash {
		t.Fatalf("test fixture expected distinct wire and canonical hashes, both %x", wireHash)
	}

	idx := NewUnfrozenTxIndex(0)
	idx.AddBlock(123, []*types.Transaction{normalTx, tx})
	// 1 normal tx + 2 aliases (wire + canonical) for non-canonical tx = 3 entries.
	if got := idx.UnfrozenTxCount(); got != 3 {
		t.Fatalf("UnfrozenTxCount = %d, want 3", got)
	}

	check := func(phase string) {
		t.Helper()
		for label, h := range map[string]tcommon.Hash{
			"wire":  wireHash,
			"canon": canonHash,
		} {
			got := idx.LookupCandidates(h, 0, 500, nil)
			if len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 123, TxIndex: 1}) {
				t.Fatalf("%s lookup(%s) = %+v, want {BlockNum:123 TxIndex:1}", phase, label, got)
			}
		}
		got := idx.LookupCandidates(normalTx.Hash(), 0, 500, nil)
		if len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 123, TxIndex: 0}) {
			t.Fatalf("%s lookup(normal) = %+v, want {BlockNum:123 TxIndex:0}", phase, got)
		}
	}

	check("active")
	idx.SealUpTo(4095)
	check("sealed")
}

func TestUnfrozenTxIndex_ConcurrentStressRace(t *testing.T) {
	idx := NewUnfrozenTxIndex(0)
	const totalBlocks = 10000

	done := make(chan struct{})
	var wg sync.WaitGroup

	// 6 concurrent readers hammering lookups and atomic accessors.
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var buf []UnfrozenTxLocation
			for i := 0; ; i++ {
				select {
				case <-done:
					return
				default:
				}
				blk := uint64((i*31 + id*17) % totalBlocks)
				h := makeUnfrozenTestHash(uint16(blk), blk+1, uint64(id))
				buf = idx.LookupCandidates(h, 0, totalBlocks, buf[:0])
				_, _ = idx.HasCandidateBefore(h, 0, blk+1)
				_ = idx.Generation()
				_ = idx.FrozenCoverage()
				_ = idx.UnfrozenTxCount()
			}
		}(r)
	}

	// Single writer simulating block ingestion, sealing, rollback, and freeze advance.
	for blk := uint64(0); blk < totalBlocks; blk++ {
		h := makeUnfrozenTestHash(uint16(blk), blk+1, blk)
		idx.AddBlockHashes(blk, []tcommon.Hash{h})
		if blk%128 == 127 {
			idx.RemoveBlock(blk)
			idx.AddBlockHashes(blk, []tcommon.Hash{h})
		}
		if blk > 20 && blk%512 == 0 {
			idx.SealUpTo(blk - 20)
		}
		if blk == 8500 {
			idx.AdvanceFrozenCoverage(4096)
		}
	}
	close(done)
	wg.Wait()

	if idx.FrozenCoverage() != 4096 {
		t.Fatalf("final FrozenCoverage = %d, want 4096", idx.FrozenCoverage())
	}
	// Verify tail block is still accurately indexed after concurrent churn.
	lastHash := makeUnfrozenTestHash(uint16(totalBlocks-1), totalBlocks, totalBlocks-1)
	got := idx.LookupCandidates(lastHash, 4096, totalBlocks, nil)
	if len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: totalBlocks - 1, TxIndex: 0}) {
		t.Fatalf("final lookup mismatch: %+v", got)
	}
}

func TestUnfrozenTxIndex_FinalPrefixBucketFFFF(t *testing.T) {
	const finalPrefix uint16 = 0xFFFF

	t.Run("mixed_buckets_small_and_large_binary_search", func(t *testing.T) {
		idx := NewUnfrozenTxIndex(0)

		// Sub-epoch 0 [0, 4096): mixed prefixes including a small <=32 bucket at 0xFFFF.
		hZero := makeUnfrozenTestHash(0x0000, 0x101, 1)
		hMid := makeUnfrozenTestHash(0x1234, 0x202, 2)
		hFFSmall1 := makeUnfrozenTestHash(finalPrefix, 0x303, 3)
		hFFSmall2 := makeUnfrozenTestHash(finalPrefix, 0x404, 4)
		hFFMiss := makeUnfrozenTestHash(finalPrefix, 0x999, 9)

		idx.AddBlockHashes(10, []tcommon.Hash{hZero, hFFSmall1})
		idx.AddBlockHashes(200, []tcommon.Hash{hMid, hFFSmall2})

		// Sub-epoch 1 [4096, 8192): mixed prefix + >32 entries in 0xFFFF to exercise binary search.
		largeFF := make([]tcommon.Hash, 48)
		for i := range largeFF {
			largeFF[i] = makeUnfrozenTestHash(finalPrefix, uint64(i*13+5), uint64(i+500))
		}
		idx.AddBlockHashes(4100, []tcommon.Hash{makeUnfrozenTestHash(0x0042, 0x55, 55)})
		idx.AddBlockHashes(5000, largeFF[:24])
		idx.AddBlockHashes(6000, largeFF[24:])

		idx.SealUpTo(8191)

		// Verify 0xFFFF hits in small bucket without slice-bounds panic.
		if got := idx.LookupCandidates(hFFSmall1, 0, 8191, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 10, TxIndex: 1}) {
			t.Fatalf("hFFSmall1 = %+v, want {10, 1}", got)
		}
		if got := idx.LookupCandidates(hFFSmall2, 0, 8191, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 200, TxIndex: 1}) {
			t.Fatalf("hFFSmall2 = %+v, want {200, 1}", got)
		}
		if got := idx.LookupCandidates(hFFMiss, 0, 8191, nil); len(got) != 0 {
			t.Fatalf("hFFMiss = %+v, want empty", got)
		}
		if got, ok := idx.HasCandidateBefore(hFFSmall2, 0, 200); ok || len(got) != 0 {
			t.Fatalf("HasCandidateBefore(hFFSmall2, 200) = (%+v, %v), want empty/false", got, ok)
		}
		if got, ok := idx.HasCandidateBefore(hFFSmall2, 0, 201); !ok || len(got) != 1 || got[0].BlockNum != 200 {
			t.Fatalf("HasCandidateBefore(hFFSmall2, 201) = (%+v, %v), want block 200", got, ok)
		}

		// Verify every 0xFFFF entry in the large (>32) binary-searched bucket.
		for i, h := range largeFF {
			got := idx.LookupCandidates(h, 0, 8191, nil)
			wantBlk := uint64(5000)
			wantIdx := uint16(i)
			if i >= 24 {
				wantBlk = 6000
				wantIdx = uint16(i - 24)
			}
			if len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: wantBlk, TxIndex: wantIdx}) {
				t.Fatalf("largeFF[%d] = %+v, want {%d, %d}", i, got, wantBlk, wantIdx)
			}
		}
	})

	t.Run("isolated_FFFF_only_subepoch", func(t *testing.T) {
		idx := NewUnfrozenTxIndex(0)
		h1 := makeUnfrozenTestHash(finalPrefix, 0x1111, 1)
		h2 := makeUnfrozenTestHash(finalPrefix, 0x2222, 2)
		hMiss := makeUnfrozenTestHash(finalPrefix, 0x3333, 3)

		idx.AddBlockHashes(100, []tcommon.Hash{h1})
		idx.AddBlockHashes(4095, []tcommon.Hash{h2})
		idx.SealUpTo(4095)

		// Previously lo==0 and offsets[uint16(0xFFFF+1)]==offsets[0]==0 silently dropped all entries!
		if got := idx.LookupCandidates(h1, 0, 4095, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 100, TxIndex: 0}) {
			t.Fatalf("isolated 0xFFFF h1 = %+v, want {100, 0}", got)
		}
		if got := idx.LookupCandidates(h2, 0, 4095, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 4095, TxIndex: 0}) {
			t.Fatalf("isolated 0xFFFF h2 = %+v, want {4095, 0}", got)
		}
		if got := idx.LookupCandidates(hMiss, 0, 4095, nil); len(got) != 0 {
			t.Fatalf("isolated 0xFFFF miss = %+v, want empty", got)
		}
	})

	t.Run("rewind_after_partial_reseal_and_restart_rehydration", func(t *testing.T) {
		idx := NewUnfrozenTxIndex(0)
		h100 := makeUnfrozenTestHash(finalPrefix, 0x100, 1)
		h2000 := makeUnfrozenTestHash(finalPrefix, 0x2000, 2)
		h5000 := makeUnfrozenTestHash(finalPrefix, 0x5000, 3)
		hOther := makeUnfrozenTestHash(0x0001, 0x10, 4)

		idx.AddBlockHashes(100, []tcommon.Hash{hOther, h100})
		idx.AddBlockHashes(2000, []tcommon.Hash{h2000})
		idx.AddBlockHashes(5000, []tcommon.Hash{h5000})
		idx.SealUpTo(8191)

		// Rewind into middle of sub-epoch 0: keeps 100, drops 2000 & 5000.
		idx.RewindAfter(1500)
		if got := idx.LookupCandidates(h100, 0, 8191, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 100, TxIndex: 1}) {
			t.Fatalf("post-rewind h100 = %+v, want {100, 1}", got)
		}
		if got := idx.LookupCandidates(h2000, 0, 8191, nil); len(got) != 0 {
			t.Fatalf("post-rewind dropped h2000 still found: %+v", got)
		}
		if got := idx.LookupCandidates(h5000, 0, 8191, nil); len(got) != 0 {
			t.Fatalf("post-rewind dropped h5000 still found: %+v", got)
		}

		// Re-add fork blocks with 0xFFFF entries and re-seal the partial sub-epoch.
		h2500New := makeUnfrozenTestHash(finalPrefix, 0x2500, 5)
		idx.AddBlockHashes(2500, []tcommon.Hash{h2500New})
		idx.SealUpTo(4095)
		if got := idx.LookupCandidates(h100, 0, 4095, nil); len(got) != 1 || got[0].BlockNum != 100 {
			t.Fatalf("post-reseal h100 = %+v, want block 100", got)
		}
		if got := idx.LookupCandidates(h2500New, 0, 4095, nil); len(got) != 1 || got[0].BlockNum != 2500 {
			t.Fatalf("post-reseal h2500New = %+v, want block 2500", got)
		}

		// Straddling AdvanceFrozenCoverage(1000) drops 100, retains 2500.
		idx.AdvanceFrozenCoverage(1000)
		if got := idx.LookupCandidates(h100, 0, 4095, nil); len(got) != 0 {
			t.Fatalf("post-advance dropped h100 still found: %+v", got)
		}
		if got := idx.LookupCandidates(h2500New, 0, 4095, nil); len(got) != 1 || got[0].BlockNum != 2500 {
			t.Fatalf("post-advance retained h2500New = %+v, want block 2500", got)
		}

		// Restart rehydration from frozenCoverage=1000 reproduces identical 0xFFFF lookup.
		rehydrated := NewUnfrozenTxIndex(1000)
		rehydrated.AddBlockHashes(2500, []tcommon.Hash{h2500New})
		rehydrated.SealUpTo(4095)
		if got := rehydrated.LookupCandidates(h2500New, 1000, 4095, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 2500, TxIndex: 0}) {
			t.Fatalf("rehydrated h2500New = %+v, want {2500, 0}", got)
		}
		if got := rehydrated.LookupCandidates(h100, 1000, 4095, nil); len(got) != 0 {
			t.Fatalf("rehydrated unexpected h100 hit: %+v", got)
		}
	})
}

func TestUnfrozenTxIndexGenesisZeroLocationAndDuplicatePromotion(t *testing.T) {
	idx := NewUnfrozenTxIndex(0)
	h0 := makeUnfrozenTestHash(0x0001, 0x1, 1)
	hDup := makeUnfrozenTestHash(0x0002, 0x2, 2)

	// Block 0, TxIndex 0 produces zero-value UnfrozenTxLocation{0, 0}; comma-ok
	// map lookup must treat it as present and allow duplicate promotion/demotion.
	// Include a same-block duplicate of hDup (TxIndex 1 and 2) in block 0.
	idx.AddBlockHashes(0, []tcommon.Hash{h0, hDup, hDup})
	if len(idx.active.extraHashes) != 1 || len(idx.active.extraHashes[hDup]) != 1 {
		t.Fatalf("expected same-block duplicate in extraHashes, got %v", idx.active.extraHashes)
	}
	if got := idx.LookupCandidates(h0, 0, 10, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 0, TxIndex: 0}) {
		t.Fatalf("genesis {0,0} lookup = %+v, want [{0 0}]", got)
	}

	// Add h0 again in block 1 and block 2, and hDup again in block 3.
	idx.AddBlockHashes(1, []tcommon.Hash{h0})
	idx.AddBlockHashes(2, []tcommon.Hash{h0})
	idx.AddBlockHashes(3, []tcommon.Hash{hDup})
	if len(idx.active.extraHashes) != 2 {
		t.Fatalf("extraHashes len = %d, want 2", len(idx.active.extraHashes))
	}
	if got := idx.LookupCandidates(h0, 0, 10, nil); len(got) != 3 {
		t.Fatalf("h0 3-way lookup = %+v, want 3 locations", got)
	}
	if got := idx.LookupCandidates(hDup, 0, 10, nil); len(got) != 3 {
		t.Fatalf("hDup 3-way lookup (2 same-block + 1 cross-block) = %+v, want 3 locations", got)
	}

	// Remove genesis block 0: h0 promotes {1,0} to byHash and keeps {2,0} in extraHashes;
	// hDup promotes {3,0} to byHash and deletes hDup from extraHashes.
	idx.RemoveBlock(0)
	if got := idx.LookupCandidates(h0, 0, 10, nil); len(got) != 2 {
		t.Fatalf("h0 after RemoveBlock(0) = %+v, want 2 locations", got)
	}
	if got := idx.LookupCandidates(hDup, 0, 10, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 3, TxIndex: 0}) {
		t.Fatalf("hDup after RemoveBlock(0) = %+v, want [{3 0}]", got)
	}
	if len(idx.active.extraHashes) != 1 {
		t.Fatalf("extraHashes len after hDup demotion = %d, want 1", len(idx.active.extraHashes))
	}

	// Remove block 2: h0 demotes to single entry in byHash and drops extraHashes to nil.
	idx.RemoveBlock(2)
	if idx.active.extraHashes != nil {
		t.Fatalf("expected extraHashes == nil after last duplicate demoted, got %v", idx.active.extraHashes)
	}
	if got := idx.LookupCandidates(h0, 0, 10, nil); len(got) != 1 || got[0] != (UnfrozenTxLocation{BlockNum: 1, TxIndex: 0}) {
		t.Fatalf("h0 after RemoveBlock(2) = %+v, want [{1 0}]", got)
	}

	// Removing remaining blocks clears maps cleanly while keeping bounded decaying hints.
	idx.RemoveBlock(1)
	idx.RemoveBlock(3)
	if idx.active.byHash != nil || idx.active.byBlock != nil || idx.active.extraHashes != nil {
		t.Fatalf("active maps not cleared when empty: byHash=%v byBlock=%v extra=%v",
			idx.active.byHash != nil, idx.active.byBlock != nil, idx.active.extraHashes != nil)
	}
	if idx.active.recentPeakHashCap <= 0 || idx.active.recentPeakHashCap > unfrozenActiveHashCapHintMax ||
		idx.active.recentPeakBlockCap <= 0 || idx.active.recentPeakBlockCap > unfrozenActiveBlockCapHintMax {
		t.Fatalf("unexpected decaying capacity hints: hash=%d block=%d",
			idx.active.recentPeakHashCap, idx.active.recentPeakBlockCap)
	}

	// B5-01: Rewind shrinking a duplicate-heavy active set from >65536 to 1
	// surviving duplicate must rebuild extraHashes alongside byHash/byBlock.
	idx2 := NewUnfrozenTxIndex(0)
	hKeep := makeUnfrozenTestHash(0x0010, 0x1, 1)
	idx2.AddBlockHashes(0, []tcommon.Hash{hKeep})
	idx2.AddBlockHashes(1, []tcommon.Hash{hKeep})
	const batchSize = 512
	for pair := 0; pair < 130; pair++ {
		hashes := make([]tcommon.Hash, batchSize)
		for j := 0; j < batchSize; j++ {
			hashes[j] = makeUnfrozenTestHash(uint16(pair+100), uint64(j+1), uint64(pair*batchSize+j+10))
		}
		blk := uint64(2 + pair*2)
		idx2.AddBlockHashes(blk, hashes)
		idx2.AddBlockHashes(blk+1, hashes)
	}
	if len(idx2.active.extraHashes) < unfrozenActiveShrinkPeakThreshold {
		t.Fatalf("expected >= %d duplicate hashes, got %d", unfrozenActiveShrinkPeakThreshold, len(idx2.active.extraHashes))
	}
	idx2.RewindAfter(1)
	if len(idx2.active.extraHashes) != 1 {
		t.Fatalf("extraHashes len after rewind = %d, want 1", len(idx2.active.extraHashes))
	}
	if got := idx2.LookupCandidates(hKeep, 0, 10, nil); len(got) != 2 {
		t.Fatalf("hKeep after duplicate-heavy rewind = %+v, want 2 locations", got)
	}
}

func BenchmarkUnfrozenTxIndex(b *testing.B) {
	b.Run("AddBlockHashes_SlidingWindow", func(b *testing.B) {
		const (
			txsPerBlock   = 8
			windowBlocks  = 256
			sealInterval  = 4096
			peakBurstBlks = 1024
		)
		// Pre-build deterministic hash batches so the benchmark times index work,
		// not PRNG/hashing setup.
		blockHashes := make([][]tcommon.Hash, 8192)
		for blk := range blockHashes {
			list := make([]tcommon.Hash, txsPerBlock)
			for j := range list {
				list[j] = makeUnfrozenTestHash(uint16(blk+j*31), uint64(blk)*17+uint64(j), uint64(blk*txsPerBlock+j))
			}
			blockHashes[blk] = list
		}

		idx := NewUnfrozenTxIndex(0)
		// Warm up a realistic peak followed by SealUpTo + AdvanceFrozenCoverage
		// shrink to model post-freeze steady state.
		for blk := uint64(0); blk < peakBurstBlks; blk++ {
			idx.AddBlockHashes(blk, blockHashes[int(blk)%len(blockHashes)])
		}
		idx.SealUpTo(4095)
		idx.AdvanceFrozenCoverage(4096)

		curBlock := uint64(4096)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx.AddBlockHashes(curBlock, blockHashes[int(curBlock)%len(blockHashes)])
			if (curBlock+1)%sealInterval == 0 {
				idx.SealUpTo(curBlock)
				if curBlock > windowBlocks+sealInterval {
					idx.AdvanceFrozenCoverage(curBlock - windowBlocks)
				}
			}
			curBlock++
		}
	})

	b.Run("LookupCandidates", func(b *testing.B) {
		const (
			sealedBlocks = 4096
			activeBlocks = 512
			txsPerBlock  = 8
		)
		idx := NewUnfrozenTxIndex(0)
		var sealedHit, activeHit tcommon.Hash
		for blk := uint64(0); blk < sealedBlocks+activeBlocks; blk++ {
			hashes := make([]tcommon.Hash, txsPerBlock)
			for j := range hashes {
				hashes[j] = makeUnfrozenTestHash(uint16(blk*13+uint64(j)), blk+uint64(j)*97, blk*uint64(txsPerBlock)+uint64(j))
			}
			if blk == 2048 {
				sealedHit = hashes[3]
			}
			if blk == sealedBlocks+256 {
				activeHit = hashes[5]
			}
			idx.AddBlockHashes(blk, hashes)
		}
		idx.SealUpTo(sealedBlocks - 1)
		missHash := makeUnfrozenTestHash(0xDEAD, 0xBEEF1234, 0x9999)
		var dst []UnfrozenTxLocation

		b.Run("ActiveHit", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				dst = idx.LookupCandidates(activeHit, 0, sealedBlocks+activeBlocks, dst[:0])
				if len(dst) != 1 {
					b.Fatalf("expected 1 hit, got %d", len(dst))
				}
			}
		})
		b.Run("SealedHit", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				dst = idx.LookupCandidates(sealedHit, 0, sealedBlocks+activeBlocks, dst[:0])
				if len(dst) != 1 {
					b.Fatalf("expected 1 hit, got %d", len(dst))
				}
			}
		})
		b.Run("Miss", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				dst = idx.LookupCandidates(missHash, 0, sealedBlocks+activeBlocks, dst[:0])
				if len(dst) != 0 {
					b.Fatalf("expected 0 hits, got %d", len(dst))
				}
			}
		})
	})

	b.Run("SealUpTo_And_Advance", func(b *testing.B) {
		const txsPerBlock = 8
		templateHashes := make([][]tcommon.Hash, 4096)
		for blk := range templateHashes {
			list := make([]tcommon.Hash, txsPerBlock)
			for j := range list {
				list[j] = makeUnfrozenTestHash(uint16(blk*7+j), uint64(blk)+uint64(j)*11, uint64(blk*txsPerBlock+j))
			}
			templateHashes[blk] = list
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			idx := NewUnfrozenTxIndex(0)
			for blk := uint64(0); blk < 4096; blk++ {
				idx.AddBlockHashes(blk, templateHashes[blk])
			}
			b.StartTimer()
			idx.SealUpTo(4095)
			idx.AdvanceFrozenCoverage(4096)
		}
	})
}
