package core

import (
	"testing"

	tronrawdb "github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
)

func makeDistinctRawCanonTx(t *testing.T, ts int64) *types.Transaction {
	t.Helper()
	var unk []byte
	unk = protowire.AppendTag(unk, 99, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 7)
	unk = protowire.AppendTag(unk, 50, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 3)

	raw := &corepb.TransactionRaw{
		RefBlockBytes: []byte{0x01, 0x02},
		RefBlockHash:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Timestamp:     ts,
	}
	raw.ProtoReflect().SetUnknown(unk)
	tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: raw})
	if tx.Hash() == types.CanonicalJavaTransactionHash(tx) {
		t.Fatalf("fixture requires distinct wire and canonical hashes, both %x", tx.Hash())
	}
	return tx
}

func writeTestBlockToChainDB(t *testing.T, pdb *pebbledb.Database, num uint64, txs ...*types.Transaction) {
	t.Helper()
	pbTxs := make([]*corepb.Transaction, len(txs))
	for i, tx := range txs {
		pbTxs[i] = tx.Proto()
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(num),
				Timestamp: int64(num) * 3000,
			},
		},
		Transactions: pbTxs,
	})
	if err := tronrawdb.WriteBlock(pdb, blk); err != nil {
		t.Fatalf("WriteBlock(%d): %v", num, err)
	}
}

func TestHasUnfrozenTransactionBeforeHashes_DualHashAndCoverageGuards(t *testing.T) {
	pdb, err := pebbledb.New(t.TempDir(), 16, 64, "unfrozen-bloom-test", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()
	chaindb := tronrawdb.NewChainDB(pdb, tronrawdb.NoopAncient{})

	// (a) rawHash miss + canonHash hit MUST NOT short-circuit and must catch the
	//     duplicate via UnfrozenTxIndex.
	t.Run("raw_miss_canon_hit_does_not_short_circuit", func(t *testing.T) {
		const frozenCov uint64 = 10_000
		const dupBlock uint64 = 10_050
		const headBlock uint64 = 10_100
		idx := NewUnfrozenTxIndex(frozenCov)
		bc := &BlockChain{chaindb: chaindb}
		bc.unfrozenTxIndex.Store(idx)

		origTx := makeDistinctRawCanonTx(t, 1_700_000_000_001)
		canonHash := types.CanonicalJavaTransactionHash(origTx)
		// Construct a synthetic query whose rawHash is a fresh unseen hash (misses
		// bloom) while canonHash matches origTx's canonical hash (hits bloom + idx).
		freshRaw := makeBloomTestTx(555_001).Hash()

		writeTestBlockToChainDB(t, pdb, dupBlock, origTx)
		idx.AddBlock(dupBlock, []*types.Transaction{origTx})

		bc.recentTxBloom.ResetAfter(frozenCov - 1)
		for h := frozenCov; h <= headBlock; h++ {
			if h == dupBlock {
				bc.recentTxBloom.AddBlock(h, []*types.Transaction{origTx})
			} else {
				bc.recentTxBloom.AddBlock(h, nil)
			}
		}

		// Sanity: freshRaw misses bloom while canonHash hits bloom.
		if cov, may := bc.recentTxBloom.MayContainInRange(freshRaw, frozenCov, headBlock); !cov || may {
			t.Fatalf("fixture sanity: freshRaw = (%v,%v), want (true,false)", cov, may)
		}
		if cov, may := bc.recentTxBloom.MayContainInRange(canonHash, frozenCov, headBlock); !cov || !may {
			t.Fatalf("fixture sanity: canonHash = (%v,%v), want (true,true)", cov, may)
		}

		found, err := bc.hasUnfrozenTransactionBeforeHashes(freshRaw, canonHash, true, headBlock+1)
		if err != nil || !found {
			t.Fatalf("raw miss + canon hit = (%v, %v), want (true, nil)", found, err)
		}
	})

	// (b) frozenCov < coveredFrom MUST NOT clamp frozenCov up to coveredFrom and
	//     MUST fall through to UnfrozenTxIndex to catch duplicates in [frozenCov, coveredFrom).
	t.Run("frozenCov_below_coveredFrom_does_not_short_circuit", func(t *testing.T) {
		const frozenCov uint64 = 20_000
		const gapBlock uint64 = 20_005
		const bloomStart uint64 = 20_010
		const headBlock uint64 = 20_050
		idx := NewUnfrozenTxIndex(frozenCov)
		bc := &BlockChain{chaindb: chaindb}
		bc.unfrozenTxIndex.Store(idx)

		gapTx := makeBloomTestTx(666_001)
		writeTestBlockToChainDB(t, pdb, gapBlock, gapTx)
		idx.AddBlock(gapBlock, []*types.Transaction{gapTx})

		// Bloom only starts covering at bloomStart+1 > frozenCov.
		bc.recentTxBloom.ResetAfter(bloomStart)
		for h := bloomStart + 1; h <= headBlock; h++ {
			bc.recentTxBloom.AddBlock(h, nil)
		}

		found, err := bc.hasUnfrozenTransactionBeforeHashes(gapTx.Hash(), gapTx.Hash(), false, headBlock+1)
		if err != nil || !found {
			t.Fatalf("duplicate in [frozenCov, coveredFrom) = (%v, %v), want (true, nil)", found, err)
		}
	})

	// (c) Post-reorg bloom RewindAfter stays sound: fork tx after rewind is caught,
	//     and queries above rewound coveredThrough report uncovered and fall through.
	t.Run("post_reorg_bloom_rewind_stays_sound", func(t *testing.T) {
		const frozenCov uint64 = 30_000
		const oldTip uint64 = 30_040
		const lca uint64 = 30_030
		idx := NewUnfrozenTxIndex(frozenCov)
		bc := &BlockChain{chaindb: chaindb}
		bc.unfrozenTxIndex.Store(idx)

		bc.recentTxBloom.ResetAfter(frozenCov - 1)
		for h := frozenCov; h <= oldTip; h++ {
			bc.recentTxBloom.AddBlock(h, nil)
		}

		// Simulate fork rewind to LCA, then apply a new fork block at lca+1.
		bc.recentTxBloom.RewindAfter(lca)
		idx.RewindAfter(lca)

		// Querying past rewound coveredThrough (e.g. target = oldTip+1) must NOT
		// short-circuit because [frozenCov, oldTip] is no longer covered.
		canaryAbove := makeBloomTestTx(777_001)
		writeTestBlockToChainDB(t, pdb, lca+2, canaryAbove)
		idx.AddBlock(lca+2, []*types.Transaction{canaryAbove})
		foundAbove, err := bc.hasUnfrozenTransactionBeforeHashes(canaryAbove.Hash(), canaryAbove.Hash(), false, oldTip+1)
		if err != nil || !foundAbove {
			t.Fatalf("post-rewind uncovered range missed tx: (%v, %v), want (true, nil)", foundAbove, err)
		}

		// Re-rewind cleanly to lca, add forkTx to BOTH bloom and UnfrozenTxIndex at lca+1.
		idx.RewindAfter(lca)
		forkTx := makeBloomTestTx(777_002)
		writeTestBlockToChainDB(t, pdb, lca+1, forkTx)
		idx.AddBlock(lca+1, []*types.Transaction{forkTx})
		bc.recentTxBloom.AddBlock(lca+1, []*types.Transaction{forkTx})

		foundFork, err := bc.hasUnfrozenTransactionBeforeHashes(forkTx.Hash(), forkTx.Hash(), false, lca+2)
		if err != nil || !foundFork {
			t.Fatalf("post-rewind fork tx missed: (%v, %v), want (true, nil)", foundFork, err)
		}
	})

	// (d) Covered dual-hash miss MUST skip UnfrozenTxIndex.LookupCandidates.
	//     Verified by planting a canary entry directly in UnfrozenTxIndex (without
	//     inserting it into recentTxBloom) and asserting both txDupBloomHits++ and
	//     found == false.
	t.Run("covered_dual_hash_miss_skips_lookup_candidates", func(t *testing.T) {
		const frozenCov uint64 = 40_000
		const headBlock uint64 = 40_050
		idx := NewUnfrozenTxIndex(frozenCov)
		bc := &BlockChain{chaindb: chaindb}
		bc.unfrozenTxIndex.Store(idx)

		canaryTx := makeDistinctRawCanonTx(t, 1_700_000_000_099)
		rawHash := canaryTx.Hash()
		canonHash := types.CanonicalJavaTransactionHash(canaryTx)

		// Put canary in chaindb + UnfrozenTxIndex, deliberately NOT in recentTxBloom.
		writeTestBlockToChainDB(t, pdb, frozenCov+10, canaryTx)
		idx.AddBlock(frozenCov+10, []*types.Transaction{canaryTx})

		bc.recentTxBloom.ResetAfter(frozenCov - 1)
		for h := frozenCov; h <= headBlock; h++ {
			bc.recentTxBloom.AddBlock(h, nil)
		}

		hitsBefore := txDupBloomHitsCounter.Snapshot().Count()
		found, err := bc.hasUnfrozenTransactionBeforeHashes(rawHash, canonHash, true, headBlock+1)
		if err != nil || found {
			t.Fatalf("covered dual-hash miss did not short-circuit LookupCandidates: found=%v err=%v", found, err)
		}
		if txDupBloomHitsCounter.Snapshot().Count()-hitsBefore != 1 {
			t.Fatalf("expected txDupBloomHitsCounter +1, got +%d", txDupBloomHitsCounter.Snapshot().Count()-hitsBefore)
		}
	})
}
