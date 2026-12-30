package core

import (
	"sync"
	"sync/atomic"
	"testing"

	tronrawdb "github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
)

func makeBloomTestTx(nonce int64) *types.Transaction {
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:     nonce,
			Expiration:    nonce + 60_000,
			RefBlockBytes: []byte{byte(nonce >> 8), byte(nonce)},
		},
	})
}

func TestRecentTxBloomCoverageWindowRolloverAndRewind(t *testing.T) {
	var bloom recentTxBloom

	// Uninitialized bloom must report uncovered (fall through to chaindb).
	txProbe := makeBloomTestTx(1)
	if covered, mayContain := bloom.MayContainInWindow(txProbe.Hash(), 0); covered || !mayContain {
		t.Fatalf("uninitialized MayContainInWindow = (%v, %v), want (false, true)", covered, mayContain)
	}

	// Simulate restart at height 100,000: must remain uncovered until minBlock >= 100,001.
	const startHead uint64 = 100_000
	bloom.ResetAfter(startHead)
	if bloom.IsCoveredFrom(startHead) {
		t.Fatal("bloom unexpectedly covered before any post-restart blocks")
	}

	// Feed 75,000 contiguous blocks (> 18 * 4,096 = 73,728) to exercise multiple
	// epoch rollovers while keeping sparse test txs at known heights.
	inserted := make(map[uint64]*types.Transaction)
	for h := startHead + 1; h <= startHead+75_000; h++ {
		var txs []*types.Transaction
		if h%1000 == 1 || h == startHead+1 || h == startHead+65_536 || h == startHead+75_000 {
			tx := makeBloomTestTx(int64(h))
			txs = []*types.Transaction{tx}
			inserted[h] = tx
		}
		bloom.AddBlock(h, txs)
	}

	// Window for next block (175,001): minBlock = 175,001 - 65,536 = 109,465.
	// coveredFrom should be <= 109,465 with full safety margin.
	minBlock := startHead + 75_001 - recentTxWindowBlocks
	if !bloom.IsCoveredFrom(minBlock) {
		t.Fatalf("expected bloom covered from minBlock=%d (coveredFrom=%d coveredThrough=%d)",
			minBlock, bloom.coveredFrom, bloom.coveredThrough)
	}

	// 0% false negatives: every tx inserted at h >= minBlock MUST report mayContain=true.
	for h, tx := range inserted {
		if h < minBlock {
			continue
		}
		covered, mayContain := bloom.MayContainInRange(tx.Hash(), minBlock, startHead+75_000)
		if !covered || !mayContain {
			t.Fatalf("FALSE NEGATIVE at block %d (minBlock=%d): covered=%v mayContain=%v", h, minBlock, covered, mayContain)
		}
		coveredW, mayContainW := bloom.MayContainInWindow(tx.Hash(), minBlock)
		if !coveredW || !mayContainW {
			t.Fatalf("FALSE NEGATIVE (window) at block %d (minBlock=%d): covered=%v mayContain=%v", h, minBlock, coveredW, mayContainW)
		}
	}

	// Fresh unseen txs must overwhelmingly report covered=true, mayContain=false.
	const probes = 2000
	falsePositives := 0
	for i := 0; i < probes; i++ {
		fresh := makeBloomTestTx(9_000_000 + int64(i))
		covered, mayContain := bloom.MayContainInRange(fresh.Hash(), minBlock, startHead+75_000)
		if !covered {
			t.Fatalf("probe %d unexpectedly uncovered", i)
		}
		if mayContain {
			falsePositives++
		}
	}
	if falsePositives > 5 {
		t.Fatalf("sparse window false positives = %d / %d, want <= 5", falsePositives, probes)
	}

	// Evicted pre-window block (startHead+1) must be outside coveredFrom now.
	if bloom.IsCoveredFrom(startHead + 1) {
		t.Fatalf("expected startHead+1 (%d) to be evicted past coveredFrom=%d", startHead+1, bloom.coveredFrom)
	}

	// RewindAfter within covered range clamps coveredThrough while keeping prior
	// blocks intact and allowing new fork blocks to advance cleanly.
	rewindTo := startHead + 74_900
	bloom.RewindAfter(rewindTo)
	if covered, _ := bloom.MayContainInRange(txProbe.Hash(), minBlock, startHead+75_000); covered {
		t.Fatal("range above rewound coveredThrough unexpectedly reported covered")
	}
	forkTx := makeBloomTestTx(88_888_888)
	bloom.AddBlock(rewindTo+1, []*types.Transaction{forkTx})
	if covered, mayContain := bloom.MayContainInRange(forkTx.Hash(), minBlock, rewindTo+1); !covered || !mayContain {
		t.Fatalf("post-rewind fork tx = (%v, %v), want (true, true)", covered, mayContain)
	}

	// Cross-epoch RewindAfter: advance across an epoch boundary (into epoch 43),
	// rewind back into epoch 42, then re-advance through epochs 43 and 44,
	// verifying zero false negatives across both prior and post-rewind blocks.
	epochBoundary := ((rewindTo+1)/recentTxBloomSegmentBlocks + 1) * recentTxBloomSegmentBlocks
	for h := rewindTo + 2; h <= epochBoundary+10; h++ {
		bloom.AddBlock(h, []*types.Transaction{makeBloomTestTx(int64(h) + 1_000_000)})
	}
	bloom.RewindAfter(epochBoundary - 5)
	reEpochTxA := makeBloomTestTx(88_000_001)
	reEpochTxB := makeBloomTestTx(88_000_002)
	for h := epochBoundary - 4; h <= epochBoundary+recentTxBloomSegmentBlocks+5; h++ {
		var txs []*types.Transaction
		if h == epochBoundary {
			txs = []*types.Transaction{reEpochTxA}
		} else if h == epochBoundary+recentTxBloomSegmentBlocks+5 {
			txs = []*types.Transaction{reEpochTxB}
		}
		bloom.AddBlock(h, txs)
	}
	topHeight := epochBoundary + recentTxBloomSegmentBlocks + 5
	crossMin := topHeight - recentTxWindowBlocks
	for name, htx := range map[string]*types.Transaction{"epochBoundary": reEpochTxA, "nextEpoch": reEpochTxB, "preBoundaryFork": forkTx} {
		if covered, mayContain := bloom.MayContainInRange(htx.Hash(), crossMin, topHeight); !covered || !mayContain {
			t.Fatalf("cross-epoch rewind tx %s = (%v, %v), want (true, true)", name, covered, mayContain)
		}
	}

	// Boundary RewindAfter(coveredFrom-1) must reset coverage completely.
	cf := bloom.coveredFrom
	if cf == 0 {
		t.Fatal("expected coveredFrom > 0 after rollovers")
	}
	bloom.RewindAfter(cf - 1)
	if bloom.IsCoveredFrom(cf-1) || bloom.IsCoveredFrom(cf) {
		t.Fatalf("RewindAfter(coveredFrom-1=%d) failed to reset coverage", cf-1)
	}

	// Re-seed two blocks then verify non-contiguous forward jump resets coverage.
	bloom.AddBlock(cf, []*types.Transaction{makeBloomTestTx(99_000_001)})
	bloom.AddBlock(cf+1, []*types.Transaction{makeBloomTestTx(99_000_002)})
	bloom.AddBlock(cf+10, []*types.Transaction{makeBloomTestTx(99_999_999)})
	if bloom.IsCoveredFrom(cf) {
		t.Fatal("non-contiguous forward jump failed to reset coveredFrom")
	}

	// RewindAfter(0) resets cleanly without underflow.
	bloom.RewindAfter(0)
	if bloom.IsCoveredFrom(0) || bloom.IsCoveredFrom(1) {
		t.Fatal("RewindAfter(0) failed to clear coverage")
	}
}

func TestBlockChainHasTransactionInChainDBBeforeUsesRecentTxBloom(t *testing.T) {
	// Verify foreground hasTransactionInChainDBBefore consults recentTxBloom:
	// - absent tx short-circuits in Bloom with zero chaindb hits (txDupBloomHits++),
	// - real duplicate in Bloom falls through to chaindb and returns true,
	// - uncovered window (< coveredFrom) always falls through to chaindb.
	pdb, err := pebbledb.New(t.TempDir(), 16, 64, "bc-bloom-fg-test", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()
	chaindb := tronrawdb.NewChainDB(pdb, tronrawdb.NoopAncient{})
	bc := &BlockChain{chaindb: chaindb}

	const startHead uint64 = 100_000
	bc.recentTxBloom.ResetAfter(startHead)
	dupTx := makeBloomTestTx(424242)
	dupBlock := startHead + 60_000
	for h := startHead + 1; h <= startHead+70_000; h++ {
		if h == dupBlock {
			bc.recentTxBloom.AddBlock(h, []*types.Transaction{dupTx})
		} else {
			bc.recentTxBloom.AddBlock(h, nil)
		}
	}
	if err := tronrawdb.WriteTransactionIndex(pdb, dupTx.Hash().Bytes(), dupBlock); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}

	targetBlock := startHead + 70_001
	hitsBefore := txDupBloomHitsCounter.Snapshot().Count()
	fgHitsBefore := txDupBloomFgHitsCounter.Snapshot().Count()
	precheckHitsBefore := txDupBloomPrecheckHitsCounter.Snapshot().Count()
	fallBefore := txDupBloomFallthroughCounter.Snapshot().Count()
	fgFallBefore := txDupBloomFgFallthroughCounter.Snapshot().Count()

	fresh := makeBloomTestTx(999888777)
	found, err := bc.hasTransactionInChainDBBefore(fresh.Hash(), targetBlock)
	if err != nil || found {
		t.Fatalf("fresh tx hasTransactionInChainDBBefore = (%v, %v), want (false, nil)", found, err)
	}
	if txDupBloomHitsCounter.Snapshot().Count()-hitsBefore != 1 {
		t.Fatal("expected foreground Bloom hit on fresh tx")
	}
	if txDupBloomFgHitsCounter.Snapshot().Count()-fgHitsBefore != 1 {
		t.Fatal("expected foreground fg_hits +1 on fresh tx")
	}
	if txDupBloomPrecheckHitsCounter.Snapshot().Count() != precheckHitsBefore {
		t.Fatal("unexpected precheck_hits increment on foreground lookup")
	}

	foundDup, err := bc.hasTransactionInChainDBBefore(dupTx.Hash(), targetBlock)
	if err != nil || !foundDup {
		t.Fatalf("dup tx hasTransactionInChainDBBefore = (%v, %v), want (true, nil)", foundDup, err)
	}
	if txDupBloomFallthroughCounter.Snapshot().Count()-fallBefore != 1 {
		t.Fatal("expected foreground Bloom fallthrough on duplicate tx")
	}
	if txDupBloomFgFallthroughCounter.Snapshot().Count()-fgFallBefore != 1 {
		t.Fatal("expected foreground fg_fallthroughs +1 on duplicate tx")
	}

	// Pre-coverage height falls through to chaindb directly without Bloom hit.
	oldTx := makeBloomTestTx(111222)
	if err := tronrawdb.WriteTransactionIndex(pdb, oldTx.Hash().Bytes(), startHead-10); err != nil {
		t.Fatalf("WriteTransactionIndex oldTx: %v", err)
	}
	foundOld, err := bc.hasTransactionInChainDBBefore(oldTx.Hash(), startHead+10)
	if err != nil || !foundOld {
		t.Fatalf("uncovered pre-restart dup tx = (%v, %v), want (true, nil)", foundOld, err)
	}
}

func TestRecentTxBloomConcurrentSigPrewarmAndFalseNegativeSafety(t *testing.T) {
	// Verify:
	// 1. When recentTxBloom covers batchMinBlock, startBlockSignaturePrewarmWithBloom
	//    skips opening Pebble txSnap / chainIndexView on absent txs (0 pinned reads,
	//    0 direct chain-index reads) while STILL catching real durable duplicates
	//    present in the Bloom via live chaindb fallback!
	// 2. Concurrent AddBlock + sig_prefetch workers stay 100% race-free under -race.
	pdb, err := pebbledb.New(t.TempDir(), 16, 64, "sig-bloom-test", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()
	chaindb := tronrawdb.NewChainDB(pdb, tronrawdb.NoopAncient{})
	spy := &spyPinnedChainIndex{}
	chaindb.SetChainIndexReader(spy)

	var bloom recentTxBloom
	const baseBlock uint64 = 100_000
	bloom.ResetAfter(baseBlock)

	dupTx := makeBloomTestTx(777)
	dupBlock := baseBlock + 50_000
	for h := baseBlock + 1; h <= baseBlock+70_000; h++ {
		if h == dupBlock {
			bloom.AddBlock(h, []*types.Transaction{dupTx})
		} else {
			bloom.AddBlock(h, nil)
		}
	}
	if err := tronrawdb.WriteTransactionIndex(pdb, dupTx.Hash().Bytes(), dupBlock); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}

	txPBs := make([]*corepb.Transaction, 32)
	txs := make([]*types.Transaction, 32)
	for i := range txs {
		if i == 5 {
			txs[i] = dupTx
		} else {
			txs[i] = makeBloomTestTx(500_000 + int64(i))
		}
		txPBs[i] = txs[i].Proto()
	}
	targetBlockNum := baseBlock + 70_001
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: int64(targetBlockNum), Timestamp: 9000},
		},
		Transactions: txPBs,
	})

	var pending pendingTxIndex
	var closed atomic.Bool

	// Run concurrent AddBlock writer alongside prewarm workers to exercise -race.
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for h := targetBlockNum; h < targetBlockNum+64; h++ {
			bloom.AddBlock(h, []*types.Transaction{makeBloomTestTx(700_000 + int64(h))})
		}
	}()

	hitsBefore := txDupBloomHitsCounter.Snapshot().Count()
	precheckHitsBefore := txDupBloomPrecheckHitsCounter.Snapshot().Count()
	fgHitsBefore := txDupBloomFgHitsCounter.Snapshot().Count()
	precheckFallBefore := txDupBloomPrecheckFallthroughCounter.Snapshot().Count()
	run := startBlockSignaturePrewarmWithBloom([]*types.Block{blk}, nil, false, nil, chaindb, &pending, &bloom, &closed)
	run.Wait()
	writerWG.Wait()

	// Bloom fast-path must have skipped opening txSnap / pinning chainIndexView!
	if got := spy.pinCalls.Load(); got != 0 {
		t.Fatalf("PinChainIndexSinceReader calls under covered bloom = %d, want 0", got)
	}
	if got := txDupBloomHitsCounter.Snapshot().Count() - hitsBefore; got < 30 {
		t.Fatalf("txDupBloomHits = %d, want >= 30 (out of 31 absent txs)", got)
	}
	if got := txDupBloomPrecheckHitsCounter.Snapshot().Count() - precheckHitsBefore; got < 30 {
		t.Fatalf("txDupBloomPrecheckHits = %d, want >= 30", got)
	}
	if got := txDupBloomPrecheckFallthroughCounter.Snapshot().Count() - precheckFallBefore; got != 1 {
		t.Fatalf("txDupBloomPrecheckFallthroughs = %d, want 1", got)
	}
	if txDupBloomFgHitsCounter.Snapshot().Count() != fgHitsBefore {
		t.Fatal("unexpected fg_hits increment during worker precheck")
	}

	cursor := 0
	slots, _ := run.txDupForBlock(blk, &cursor)
	if len(slots) != len(txs) {
		t.Fatalf("slots = %d, want %d", len(slots), len(txs))
	}
	if slots[5].state.Load() != txDupPrecheckHit || slots[5].foundBlock != dupBlock || slots[5].hash != dupTx.Hash() {
		t.Fatalf("duplicate tx slot[5] = (state=%d block=%d), want hit@%d",
			slots[5].state.Load(), slots[5].foundBlock, dupBlock)
	}
	for i := range slots {
		if i == 5 {
			continue
		}
		if slots[i].state.Load() != txDupPrecheckMiss {
			t.Fatalf("fresh tx slot[%d] state = %d, want miss", i, slots[i].state.Load())
		}
	}
}

func TestRecentTxBloom_CanonicalAndWireAliasInsertion(t *testing.T) {
	// Construct a non-canonical transaction with out-of-order unknown protobuf
	// fields so tx.Hash() (wire order) != types.CanonicalJavaTransactionHash(tx).
	var unk []byte
	unk = protowire.AppendTag(unk, 99, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 7)
	unk = protowire.AppendTag(unk, 50, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 3)

	raw := &corepb.TransactionRaw{
		RefBlockBytes: []byte{0x01, 0x02},
		RefBlockHash:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Timestamp:     1_700_000_000_000,
	}
	raw.ProtoReflect().SetUnknown(unk)
	aliasTx := types.NewTransactionFromPB(&corepb.Transaction{RawData: raw})

	wireHash := aliasTx.Hash()
	canonHash := types.CanonicalJavaTransactionHash(aliasTx)
	if wireHash == canonHash {
		t.Fatalf("fixture requires distinct wire and canonical hashes, both %x", wireHash)
	}

	var bloom recentTxBloom
	const startHead uint64 = 10_000
	bloom.ResetAfter(startHead)
	const insertBlock uint64 = startHead + 50
	for h := startHead + 1; h <= startHead+100; h++ {
		if h == insertBlock {
			bloom.AddBlock(h, []*types.Transaction{aliasTx})
		} else {
			bloom.AddBlock(h, nil)
		}
	}

	// Both wireHash and canonHash MUST report mayContain=true with zero false negatives.
	for label, h := range map[string]struct{ hash [32]byte }{
		"wire":  {wireHash},
		"canon": {canonHash},
	} {
		covered, mayContain := bloom.MayContainInRange(h.hash, startHead+1, startHead+100)
		if !covered || !mayContain {
			t.Fatalf("MayContainInRange(%s) = (covered=%v, mayContain=%v), want (true, true)", label, covered, mayContain)
		}
		coveredW, mayContainW := bloom.MayContainInWindow(h.hash, startHead+1)
		if !coveredW || !mayContainW {
			t.Fatalf("MayContainInWindow(%s) = (covered=%v, mayContain=%v), want (true, true)", label, coveredW, mayContainW)
		}
	}

	// Unseen fresh tx must still report covered=true, mayContain=false.
	fresh := makeBloomTestTx(987654321)
	if covered, mayContain := bloom.MayContainInRange(fresh.Hash(), startHead+1, startHead+100); !covered || mayContain {
		t.Fatalf("fresh tx MayContainInRange = (covered=%v, mayContain=%v), want (true, false)", covered, mayContain)
	}
}

func TestRecentTxBloomCombinedPrecheckAndForegroundAccounting(t *testing.T) {
	pdb, err := pebbledb.New(t.TempDir(), 16, 64, "sig-bloom-combined", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()
	chaindb := tronrawdb.NewChainDB(pdb, tronrawdb.NoopAncient{})

	const baseBlock uint64 = 100_000
	frozenCov := baseBlock + 69_990
	idx := NewUnfrozenTxIndex(frozenCov)

	bc := &BlockChain{chaindb: chaindb}
	bc.recentTxBloom.ResetAfter(baseBlock)
	for h := baseBlock + 1; h <= baseBlock+70_000; h++ {
		bc.recentTxBloom.AddBlock(h, nil)
	}
	bc.unfrozenTxIndex.Store(idx)

	targetBlock := baseBlock + 70_001
	nTxs := defaultParallelSigVerifyMinTxs
	if nTxs < 1 {
		nTxs = 1
	}
	freshTxs := make([]*types.Transaction, nTxs)
	txPBs := make([]*corepb.Transaction, nTxs)
	for i := range freshTxs {
		freshTxs[i] = makeBloomTestTx(555_666_777 + int64(i))
		txPBs[i] = freshTxs[i].Proto()
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: int64(targetBlock), Timestamp: 9001},
		},
		Transactions: txPBs,
	})

	hitsBefore := txDupBloomHitsCounter.Snapshot().Count()
	precheckHitsBefore := txDupBloomPrecheckHitsCounter.Snapshot().Count()
	fgHitsBefore := txDupBloomFgHitsCounter.Snapshot().Count()
	slotHitsBefore := txDupPrecheckHitsCounter.Snapshot().Count()

	run := bc.startSignaturePrewarmWithModeAndDupPrecheck([]*types.Block{blk}, false, true)
	run.Wait()

	wantPrecheck := int64(nTxs)
	if d := txDupBloomPrecheckHitsCounter.Snapshot().Count() - precheckHitsBefore; d != wantPrecheck {
		t.Fatalf("worker precheck_hits delta = %d, want %d", d, wantPrecheck)
	}
	if d := txDupBloomHitsCounter.Snapshot().Count() - hitsBefore; d != wantPrecheck {
		t.Fatalf("worker hits delta = %d, want %d", d, wantPrecheck)
	}
	if d := txDupBloomFgHitsCounter.Snapshot().Count() - fgHitsBefore; d != 0 {
		t.Fatalf("worker fg_hits delta = %d, want 0", d)
	}

	cursor := 0
	slots, precheckGen := run.txDupForBlock(blk, &cursor)
	if len(slots) != nTxs {
		t.Fatalf("slots len = %d, want %d", len(slots), nTxs)
	}

	// Foreground lookup checks [frozenCov, targetBlock-1] via recentTxBloom (+1 fg_hits/+1 hits)
	// before consuming the precheck miss slot (which skips durable Pebble lookup).
	found, err := bc.hasTransactionForTxBeforeWithPrecheck(freshTxs[0], targetBlock, true, precheckGen, &slots[0])
	if err != nil || found {
		t.Fatalf("hasTransactionForTxBeforeWithPrecheck = (%v, %v), want (false, nil)", found, err)
	}
	if d := txDupBloomPrecheckHitsCounter.Snapshot().Count() - precheckHitsBefore; d != wantPrecheck {
		t.Fatalf("combined precheck_hits delta = %d, want %d", d, wantPrecheck)
	}
	if d := txDupBloomFgHitsCounter.Snapshot().Count() - fgHitsBefore; d != 1 {
		t.Fatalf("combined fg_hits delta = %d, want 1", d)
	}
	if d := txDupBloomHitsCounter.Snapshot().Count() - hitsBefore; d != wantPrecheck+1 {
		t.Fatalf("combined total hits delta = %d, want %d", d, wantPrecheck+1)
	}
	if d := txDupPrecheckHitsCounter.Snapshot().Count() - slotHitsBefore; d != 1 {
		t.Fatalf("txDupPrecheckHitsCounter delta = %d, want 1", d)
	}
}
