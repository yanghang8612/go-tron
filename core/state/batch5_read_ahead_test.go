package state

import (
	"strconv"
	"sync"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestStateReadAheadStakeV2GateSkipsAccountFrozenV2Aux(t *testing.T) {
	owner := readAheadAddress(0x61)
	to := readAheadAddress(0x62)
	contract := readAheadAddress(0x63)
	witness := readAheadAddress(0x64)

	run := func(allowStakeV2 bool) (rows, missing uint64, hasBWV2, hasENV2 bool) {
		disk := rawdb.NewMemoryDatabase()
		code := []byte{0x60, 0x00}
		codeHash := tcommon.Keccak256(code)
		for addr, env := range map[tcommon.Address]*StateAccountV3{
			owner:    {Version: StateAccountVersion},
			to:       {Version: StateAccountVersion},
			contract: {Version: StateAccountVersion, AccountKVGeneration: 3, CodeHash: codeHash},
			witness:  {Version: StateAccountVersion},
		} {
			encoded, err := env.Encode()
			if err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
				t.Fatal(err)
			}
		}
		if err := rawdb.WriteStateKVLatest(disk, contract, 3, kvdomains.ContractMetadata, contractMetaKVKey, []byte("m")); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVLatest(disk, contract, 3, kvdomains.ContractRuntimeState, contractStateKVKey, []byte("s")); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateCode(disk, codeHash, code); err != nil {
			t.Fatal(err)
		}

		base := &readAheadCountingReader{KeyValueReader: disk}
		buffer := blockbuffer.New(base)
		buffer.SetBaseReadCacheSize(1 << 20)
		p := NewStateReadAhead(buffer, StateReadAheadConfig{
			Workers:      1,
			QueueBlocks:  4,
			QueueBytes:   1 << 20,
			AllowStakeV2: func() bool { return allowStakeV2 },
		})
		p.Start()
		p.EnqueueBlocks([]*types.Block{readAheadTestBlock(t, owner, to, contract, witness)})
		p.Wait()
		defer p.Close()

		before := base.gets.Load()
		_, _, _ = rawdb.ReadStateKVLatestNoCopy(buffer, owner, 0, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH))
		hasBWV2 = base.gets.Load() == before
		before = base.gets.Load()
		_, _, _ = rawdb.ReadStateKVLatestNoCopy(buffer, owner, 0, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY))
		hasENV2 = base.gets.Load() == before

		st := p.Stats()
		return st.Rows, st.Missing, hasBWV2, hasENV2
	}

	preRows, preMissing, preBW, preEN := run(false)
	postRows, postMissing, postBW, postEN := run(true)
	if preBW || preEN {
		t.Fatalf("pre-Stake2.0 unexpectedly prefetched AccountFrozenV2Aux: bw=%v en=%v", preBW, preEN)
	}
	if !postBW || !postEN {
		t.Fatalf("post-Stake2.0 failed to prefetch AccountFrozenV2Aux: bw=%v en=%v", postBW, postEN)
	}
	if postRows-preRows != 2 || postMissing-preMissing != 2 {
		t.Fatalf("Stake2.0 delta = rows:%d->%d missing:%d->%d, want +2 each", preRows, postRows, preMissing, postMissing)
	}
}

func TestStateReadAheadSharedCachesSurviveSessionRotationAndReset(t *testing.T) {
	shared := NewReadAheadSharedCaches()
	contract := readAheadAddress(0x71)
	caller := readAheadAddress(0x72)
	recipient := readAheadAddress(0x73)
	var caller20, arg0, arg1 [20]byte
	copy(caller20[:], caller[1:])
	copy(arg0[:], recipient[1:])

	disk := rawdb.NewMemoryDatabase()
	buf := blockbuffer.New(disk)
	buf.SetBaseReadCacheSize(1 << 20)

	// Session 1 learns a contract template and layout.
	p1 := NewStateReadAhead(buf, StateReadAheadConfig{
		Workers:      1,
		QueueBlocks:  4,
		QueueBytes:   1 << 20,
		SharedCaches: shared,
	})
	p1.Start()
	pk := readAheadKeccakPool.Get().(*pooledReadAheadKeccak)
	sCaller := pk.mappingSlot(caller20, 1)
	sArg0 := pk.mappingSlot(arg0, 1)
	readAheadKeccakPool.Put(pk)
	p1.ObserveContractSlots(contract, 5, selectorERC20Transfer, caller20, arg0, arg1, []tcommon.Hash{sCaller, sArg0})
	p1.ObserveContractSlots(contract, 5, selectorERC20Transfer, caller20, arg0, arg1, []tcommon.Hash{sCaller, sArg0})
	if p1.slotLearner.learnedCountFast() != 1 {
		t.Fatalf("session 1 learned count = %d, want 1", p1.slotLearner.learnedCountFast())
	}
	p1.Close()

	// Session 2 reuses the same SharedCaches and retains the learned template.
	p2 := NewStateReadAhead(buf, StateReadAheadConfig{
		Workers:      1,
		QueueBlocks:  4,
		QueueBytes:   1 << 20,
		SharedCaches: shared,
	})
	p2.Start()
	defer p2.Close()
	if p2.slotLearner.learnedCountFast() != 1 {
		t.Fatalf("session 2 lost learned templates across rotation: got %d, want 1", p2.slotLearner.learnedCountFast())
	}
	if p2.NeedsStorageObservation(contract, 5, selectorERC20Transfer) {
		t.Fatal("session 2 unexpectedly requested re-learning for already-learned contract")
	}

	// Reorg Reset clears all shared hint caches cleanly.
	shared.Reset()
	if p2.slotLearner.learnedCountFast() != 0 {
		t.Fatalf("learned count after Reset = %d, want 0", p2.slotLearner.learnedCountFast())
	}
	if !p2.NeedsStorageObservation(contract, 5, selectorERC20Transfer) {
		t.Fatal("expected NeedsStorageObservation=true after Reset")
	}
}

func makeTransferAssetTestBlock(t *testing.T, number int64, owner, to, witness tcommon.Address, tokenID int64, withUpdate bool) *types.Block {
	t.Helper()
	var txs []*corepb.Transaction
	if withUpdate {
		updAny, err := anypb.New(&contractpb.UpdateAssetContract{
			OwnerAddress:   owner.Bytes(),
			NewPublicLimit: 1000,
			NewLimit:       500,
		})
		if err != nil {
			t.Fatal(err)
		}
		txs = append(txs, &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_UpdateAssetContract,
					Parameter: updAny,
				}},
			},
		})
	}
	assetAny, err := anypb.New(&contractpb.TransferAssetContract{
		AssetName:    []byte(strconv.FormatInt(tokenID, 10)),
		OwnerAddress: owner.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       100,
	})
	if err != nil {
		t.Fatal(err)
	}
	txs = append(txs, &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferAssetContract,
				Parameter: assetAny,
			}},
		},
	})
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         number,
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: txs,
	})
}

func TestStateReadAheadAssetPublicFreeNetGatingAndInvalidation(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner := readAheadAddress(0x81)
	to := readAheadAddress(0x82)
	witness := readAheadAddress(0x83)
	const (
		noFreeTokenID   = int64(1002992)
		withFreeTokenID = int64(1002993)
	)
	for _, addr := range []tcommon.Address{owner, to, witness, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}
	writeAssetMeta := func(tokenID, pubFree int64) {
		raw, err := encodeAssetIssue(&contractpb.AssetIssueContract{
			Id:                      strconv.FormatInt(tokenID, 10),
			OwnerAddress:            owner.Bytes(),
			Name:                    []byte("TOK"),
			Abbr:                    []byte("TK"),
			TotalSupply:             1_000_000,
			PublicFreeAssetNetLimit: pubFree,
			FreeAssetNetLimit:       pubFree,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVLatest(disk, tcommon.SystemAccountAddress, 0, kvdomains.SystemAsset, assetIDKey(assetV2Tag, tokenID), raw); err != nil {
			t.Fatal(err)
		}
	}
	writeAssetMeta(noFreeTokenID, 0)
	writeAssetMeta(withFreeTokenID, 5000)

	shared := NewReadAheadSharedCaches()
	base := &readAheadCountingReader{KeyValueReader: disk}
	buf := blockbuffer.New(base)
	buf.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buf, StateReadAheadConfig{
		Workers:                 1,
		QueueBlocks:             8,
		QueueBytes:              1 << 20,
		SkipLegacyAssetPrefetch: func() bool { return true },
		AllowStakeV2:            func() bool { return false },
		SharedCaches:            shared,
	})
	p.Start()
	defer p.Close()

	// Block 1: unseen token -> prefetches both AccountFreeAssetNetUsageV2 &
	// AccountAssetOperationTimeV2 and learns publicFreeAssetNetLimit == 0.
	p.EnqueueBlocks([]*types.Block{makeTransferAssetTestBlock(t, 1, owner, to, witness, noFreeTokenID, false)})
	p.Wait()
	st1 := p.Stats()
	if !shared.assetFreeNet.knownNoPublicFreeNet(noFreeTokenID) {
		t.Fatalf("expected token %d cached as no-public-free-net", noFreeTokenID)
	}
	// Block 2 (different sender): cached no-public-free-net -> skips those 2 rows!
	owner2 := readAheadAddress(0x84)
	enc2, _ := (&StateAccountV3{Version: StateAccountVersion}).Encode()
	_ = rawdb.WriteStateAccountLatest(disk, owner2, enc2)
	p.EnqueueBlocks([]*types.Block{makeTransferAssetTestBlock(t, 2, owner2, to, witness, noFreeTokenID, false)})
	p.Wait()
	st2 := p.Stats()
	// Block 1 V2 asset rows: owner bal + to bal + v2Meta + v2Bw + freeNet + opTime = 6
	// Block 2 V2 asset rows: owner2 bal + to bal + v2Meta + v2Bw = 4 (skipped freeNet + opTime!)
	if st1.AssetV2Rows != 6 {
		t.Fatalf("block 1 AssetV2Rows = %d, want 6", st1.AssetV2Rows)
	}
	if st2.AssetV2Rows-st1.AssetV2Rows != 4 {
		t.Fatalf("block 2 AssetV2Rows delta = %d, want 4 (freeNet & opTime skipped)", st2.AssetV2Rows-st1.AssetV2Rows)
	}

	// Token with publicFreeAssetNetLimit > 0 keeps prefetching all 6 rows.
	p.EnqueueBlocks([]*types.Block{makeTransferAssetTestBlock(t, 3, owner, to, witness, withFreeTokenID, false)})
	p.Wait()
	st3 := p.Stats()
	if shared.assetFreeNet.knownNoPublicFreeNet(withFreeTokenID) {
		t.Fatalf("token %d has pubFree>0 and must not be marked no-public-free-net", withFreeTokenID)
	}
	p.EnqueueBlocks([]*types.Block{makeTransferAssetTestBlock(t, 4, owner2, to, witness, withFreeTokenID, false)})
	p.Wait()
	st4 := p.Stats()
	if st4.AssetV2Rows-st3.AssetV2Rows != 6 {
		t.Fatalf("block 4 AssetV2Rows delta for pubFree>0 token = %d, want 6", st4.AssetV2Rows-st3.AssetV2Rows)
	}

	// Epoch guard rejects stale pre-invalidation writes after UpdateAssetContract.
	staleEpoch := shared.assetFreeNet.currentEpoch()
	shared.InvalidateAssetFreeNet()
	if shared.assetFreeNet.has(noFreeTokenID) {
		t.Fatal("InvalidateAssetFreeNet did not clear cache")
	}
	staleRaw, _, _ := rawdb.ReadStateKVLatestNoCopy(disk, tcommon.SystemAccountAddress, 0, kvdomains.SystemAsset, assetIDKey(assetV2Tag, noFreeTokenID))
	shared.assetFreeNet.setEncoded(noFreeTokenID, staleRaw, staleEpoch)
	if shared.assetFreeNet.has(noFreeTokenID) {
		t.Fatal("stale epoch write bypassed InvalidateAssetFreeNet guard")
	}

	// UpdateAssetContract in a block forces full 6-row prefetch without clearing
	// canonical pending-update state.
	shared.assetFreeNet.setEncoded(noFreeTokenID, staleRaw, shared.assetFreeNet.currentEpoch())
	stBeforeUpd := p.Stats()
	p.EnqueueBlocks([]*types.Block{makeTransferAssetTestBlock(t, 5, owner2, to, witness, noFreeTokenID, true)})
	p.Wait()
	stAfterUpd := p.Stats()
	if stAfterUpd.AssetV2Rows-stBeforeUpd.AssetV2Rows != 6 {
		t.Fatalf("UpdateAsset block AssetV2Rows delta = %d, want 6", stAfterUpd.AssetV2Rows-stBeforeUpd.AssetV2Rows)
	}

	// Deferred solidification flush suppression prevents pre-flush stale poisoning,
	// and a speculative UpdateAssetContract block must NOT clear pendingUpdateBlock (M4).
	shared.MarkPendingAssetUpdate(100)
	pendingEpoch := shared.assetFreeNet.currentEpoch()
	p.EnqueueBlocks([]*types.Block{
		makeTransferAssetTestBlock(t, 105, owner2, to, witness, noFreeTokenID, true),
		makeTransferAssetTestBlock(t, 106, owner2, to, witness, noFreeTokenID, false),
	})
	p.Wait()
	if got := shared.assetFreeNet.pendingUpdateBlock.Load(); got != 100 {
		t.Fatalf("speculative UpdateAssetContract erased canonical pendingUpdateBlock: got %d, want 100", got)
	}
	shared.assetFreeNet.setEncoded(noFreeTokenID, staleRaw, pendingEpoch)
	if shared.assetFreeNet.has(noFreeTokenID) {
		t.Fatal("cached pre-flush asset metadata while pendingUpdateBlock > 0")
	}
	shared.NoteAssetFlushedThrough(99)
	shared.assetFreeNet.setEncoded(noFreeTokenID, staleRaw, shared.assetFreeNet.currentEpoch())
	if shared.assetFreeNet.has(noFreeTokenID) {
		t.Fatal("released pendingUpdateBlock before cutoff reached 100")
	}
	shared.NoteAssetFlushedThrough(100)
	shared.assetFreeNet.setEncoded(noFreeTokenID, staleRaw, shared.assetFreeNet.currentEpoch())
	if !shared.assetFreeNet.knownNoPublicFreeNet(noFreeTokenID) {
		t.Fatal("failed to resume caching after NoteAssetFlushedThrough(100)")
	}
}

func TestSlotLearnerLastUsedMonotonicUnderConcurrency(t *testing.T) {
	l := newContractSlotLearner()
	var caller20, arg0, arg1 [20]byte
	caller20[0] = 0xAA
	arg0[0] = 0xBB
	pk := readAheadKeccakPool.Get().(*pooledReadAheadKeccak)
	obs := []tcommon.Hash{pk.mappingSlot(caller20, 1), pk.mappingSlot(arg0, 1)}
	readAheadKeccakPool.Put(pk)

	addr := readAheadAddress(0x91)
	l.observe(addr, 1, selectorERC20Transfer, caller20, arg0, arg1, obs)
	if !l.observe(addr, 1, selectorERC20Transfer, caller20, arg0, arg1, obs) {
		t.Fatal("failed to learn template")
	}
	key := slotLearnerKey{address: addr, generation: 1, selector: selectorERC20Transfer}
	entry := l.learned[key]

	const goroutines = 8
	const iters = 500
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			var maxSeen uint64
			for i := 0; i < iters; i++ {
				if _, ok := l.learnedTemplate(addr, 1, selectorERC20Transfer); !ok {
					t.Errorf("template disappeared")
					return
				}
				cur := entry.lastUsed.Load()
				if cur < maxSeen {
					t.Errorf("lastUsed moved backwards: %d < %d (L1)", cur, maxSeen)
					return
				}
				maxSeen = cur
			}
		}()
	}
	wg.Wait()
	if got := entry.lastUsed.Load(); got == 0 {
		t.Fatalf("expected non-zero monotonic lastUsed after %d concurrent reads", goroutines*iters)
	}
}

func TestHistoricalLatestViewIntraBlockKVReadsRespectTxNum(t *testing.T) {
	// M10 regression: an unbounded hot-only reader using SetHistoricalLatestViewAtTxNum
	// with cycleBlockNum=10 and targetTxNum=100 (mid-block before tx 2 at txNum=101
	// in block 10) must NOT treat cycleBlockNum=10 as an exclusive lower bound.
	db := rawdb.NewMemoryDatabase()
	defer db.Close()

	owner := readAheadAddress(0x95)
	key := []byte("slot-intra")
	if err := rawdb.WriteStateKVGeneration(db, owner, 1); err != nil {
		t.Fatal(err)
	}
	// Latest value after block 10 tx 2 (and unchanged through block 11) is "B".
	if err := rawdb.WriteStateKVLatest(db, owner, 1, kvdomains.ContractStorage, key, []byte("B")); err != nil {
		t.Fatal(err)
	}
	// Block 10: tx 1 (txNum=100) wrote "" -> "A"; tx 2 (txNum=101) wrote "A" -> "B".
	if err := rawdb.WriteStateTxRange(db, 10, tcommon.Hash{10}, 100, 101); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, []*rawdb.StateDomainChange{
		{
			BlockNum: 10, Seq: 1, TxNum: 100,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
			Key: key, PrevExists: false, NextExists: true, Next: []byte("A"),
		},
		{
			BlockNum: 10, Seq: 2, TxNum: 101,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
			Key: key, PrevExists: true, Prev: []byte("A"), NextExists: true, Next: []byte("B"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Block 11: unrelated change (txNum=110).
	if err := rawdb.WriteStateTxRange(db, 11, tcommon.Hash{11}, 110, 110); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgress(db, rawdb.StageStateHistoryIndex, 11); err != nil {
		t.Fatal(err)
	}
	// Also write postings for block 10 so indexed lookup finds block 10.
	if err := rawdb.WriteStateDomainChangePostingIndex(db, &rawdb.StateDomainChange{
		BlockNum: 10, Seq: 2, TxNum: 101,
		FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
		Key: key,
	}); err != nil {
		t.Fatal(err)
	}

	reader := NewPersistentHistoryReader(db, nil, 11)
	view := historicalLatestView{reader: reader, blockNum: 10, useTxNum: true, targetTxNum: 100}

	gotSingle, ok, err := view.KVLatest(owner, 1, kvdomains.ContractStorage, key)
	if err != nil || !ok || string(gotSingle) != "A" {
		t.Fatalf("intra-block single KVLatest = (%q, %v, %v), want (\"A\", true, nil) (M10)", gotSingle, ok, err)
	}
	gotBatch, err := view.KVLatestBatch(owner, 1, kvdomains.ContractStorage, [][]byte{key})
	if err != nil || string(gotBatch[string(key)]) != "A" {
		t.Fatalf("intra-block KVLatestBatch = (%q, %v), want \"A\" (M10)", gotBatch[string(key)], err)
	}
}

func TestLayoutCacheEpochRejectsStaleInsertAfterForkReset(t *testing.T) {
	// L11 regression: a speculative worker capturing layoutCacheEpoch before a
	// fork-triggered Reset() must not repopulate the shared layout cache afterward.
	shared := NewReadAheadSharedCaches()
	addr, _, input := contractRuntimeFixture(t)
	raw, err := statecodec.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	staleEpoch := shared.layoutCache.currentEpoch()
	shared.Reset()
	shared.layoutCache.setEncodedWithEpoch(addr, 1, raw, staleEpoch)
	if _, ok := shared.layoutCache.get(addr, 1); ok {
		t.Fatal("stale pre-reset layout write repopulated shared layoutCache after Reset (L11)")
	}
	shared.layoutCache.setEncodedWithEpoch(addr, 1, raw, shared.layoutCache.currentEpoch())
	if _, ok := shared.layoutCache.get(addr, 1); !ok {
		t.Fatal("current-epoch layout write failed after Reset")
	}
}

func TestSlotLearnerEvictsColdEntriesAndRetainsHotAtHighHeights(t *testing.T) {
	l := newContractSlotLearner()
	var caller20, arg0, arg1 [20]byte
	caller20[0] = 0xAA
	arg0[0] = 0xBB
	pk := readAheadKeccakPool.Get().(*pooledReadAheadKeccak)
	sCaller := pk.mappingSlot(caller20, 1)
	sArg0 := pk.mappingSlot(arg0, 1)
	readAheadKeccakPool.Put(pk)
	obs := []tcommon.Hash{sCaller, sArg0}

	makeAddr := func(idx int) tcommon.Address {
		var a tcommon.Address
		a[0] = 0x41
		a[17] = byte(idx >> 16)
		a[18] = byte(idx >> 8)
		a[19] = byte(idx)
		return a
	}

	// Fill to capacity (4096).
	for i := 0; i < maxSlotLearnerLearnedEntries; i++ {
		addr := makeAddr(i)
		l.observe(addr, 1, selectorERC20Transfer, caller20, arg0, arg1, obs)
		if !l.observe(addr, 1, selectorERC20Transfer, caller20, arg0, arg1, obs) {
			t.Fatalf("entry %d failed to learn", i)
		}
	}
	if l.learnedCountFast() != maxSlotLearnerLearnedEntries {
		t.Fatalf("learned count = %d, want %d", l.learnedCountFast(), maxSlotLearnerLearnedEntries)
	}

	// Repeatedly hit entry 0 (simulating USDT) so its lastUsed advances past cold entries.
	hotAddr := makeAddr(0)
	for i := 0; i < 128; i++ {
		if _, ok := l.learnedTemplate(hotAddr, 1, selectorERC20Transfer); !ok {
			t.Fatal("hot contract missing before eviction")
		}
	}

	// A 4097th contract (e.g. deployed at #50M-#88M+) must evict coldest 25% and learn cleanly.
	newAddr := makeAddr(maxSlotLearnerLearnedEntries + 1)
	l.observe(newAddr, 1, selectorERC20Transfer, caller20, arg0, arg1, obs)
	if !l.observe(newAddr, 1, selectorERC20Transfer, caller20, arg0, arg1, obs) {
		t.Fatal("4097th contract was locked out instead of evicting coldest entries")
	}
	if _, ok := l.learnedTemplate(hotAddr, 1, selectorERC20Transfer); !ok {
		t.Fatal("hot contract was evicted during coldest-25% eviction")
	}
	if _, ok := l.learnedTemplate(newAddr, 1, selectorERC20Transfer); !ok {
		t.Fatal("newly learned high-height contract missing after eviction")
	}
	wantCount := maxSlotLearnerLearnedEntries - maxSlotLearnerLearnedEntries/4 + 1
	if l.learnedCountFast() != wantCount {
		t.Fatalf("learned count after eviction = %d, want %d", l.learnedCountFast(), wantCount)
	}
}

func TestStateReadAheadTargetPermissionBitmaskAndScratchReuse(t *testing.T) {
	// Verify exact first-seen deduplicated ordering across inline [4]int32 and
	// overflow extraPermissions, including IDs in [0..7], >=8, and negative IDs.
	for _, tc := range []struct {
		name string
		in   []int32
		want []int32
	}{
		{name: "descending_mask_order", in: []int32{7, 2, 7}, want: []int32{7, 2}},
		{name: "high_then_low", in: []int32{9, 2, 0, 2, 9}, want: []int32{9, 2, 0}},
		{name: "witness_then_owner", in: []int32{1, 0, 1}, want: []int32{1, 0}},
		{name: "inline_and_overflow_with_negatives", in: []int32{9, 2, 0, 7, 1, 8, -1, 0, 8, -1, 3}, want: []int32{9, 2, 0, 7, 1, 8, -1, 3}},
	} {
		var target stateReadAheadTarget
		if target.hasPermissions() {
			t.Fatalf("%s: zero target unexpectedly has permissions", tc.name)
		}
		for _, id := range tc.in {
			target.addPermission(id)
		}
		if !target.hasPermissions() {
			t.Fatalf("%s: expected target.hasPermissions() == true", tc.name)
		}
		var got []int32
		target.forEachPermission(func(id int32) {
			got = append(got, id)
		})
		if len(got) != len(tc.want) {
			t.Fatalf("%s: permissions = %v, want %v", tc.name, got, tc.want)
		}
		for i := range tc.want {
			if got[i] != tc.want[i] {
				t.Fatalf("%s: permissions[%d] = %d, want %d (full=%v)", tc.name, i, got[i], tc.want[i], got)
			}
		}
	}

	// Verify warmBlockWithScratch reuses scratch cleanly across distinct blocks,
	// clears backing-array pointers (no pinned protobuf slices), handles
	// asset-free / VM-token-only / stale / duplicate-heavy blocks, and drops
	// oversized structures.
	disk := rawdb.NewMemoryDatabase()
	witness := readAheadAddress(0x90)
	owner1 := readAheadAddress(0x91)
	to1 := readAheadAddress(0x92)
	owner2 := readAheadAddress(0x93)
	to2 := readAheadAddress(0x94)
	contract := readAheadAddress(0x95)
	for _, addr := range []tcommon.Address{witness, owner1, to1, owner2, to2, contract, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}
	p := NewStateReadAhead(disk, StateReadAheadConfig{Workers: 1, QueueBlocks: 4, QueueBytes: 1 << 20})
	var scratch stateReadAheadWorkerScratch

	// 1. Asset-free block must skip initializing assetAccounts and seenKV.
	transferAny, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner1.Bytes(),
		ToAddress:    to1.Bytes(),
		Amount:       100,
	})
	if err != nil {
		t.Fatal(err)
	}
	assetFreeBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 9, WitnessAddress: witness.Bytes()},
		},
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: transferAny,
				}},
			},
		}},
	})
	if !p.warmBlockWithScratch(stateReadAheadJob{block: assetFreeBlock}, &scratch) {
		t.Fatal("warmBlockWithScratch(assetFreeBlock) returned false")
	}
	if scratch.assetAccounts != nil || scratch.seenKV != nil {
		t.Fatal("asset-free block unexpectedly allocated assetAccounts or seenKV")
	}

	// 2. VM-token-only block initializes and clears assetAccounts / seenKV.
	vmTokenAny, err := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner1.Bytes(),
		ContractAddress: contract.Bytes(),
		CallTokenValue:  50,
		TokenId:         1002000,
	})
	if err != nil {
		t.Fatal(err)
	}
	vmTokenBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 10, WitnessAddress: witness.Bytes()},
		},
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: vmTokenAny,
				}},
			},
		}},
	})
	if !p.warmBlockWithScratch(stateReadAheadJob{block: vmTokenBlock}, &scratch) {
		t.Fatal("warmBlockWithScratch(vmTokenBlock) returned false")
	}
	if scratch.assetAccounts == nil || len(scratch.assetAccounts) != 0 || scratch.seenKV == nil || len(scratch.seenKV) != 0 {
		t.Fatal("VM-token-only block did not retain cleared assetAccounts/seenKV")
	}

	// 3. Asset transfer & permission-overflow blocks: verify backing array
	// pointers (including assetName and extraPermissions) are zeroed on return.
	b1 := makeTransferAssetTestBlock(t, 11, owner1, to1, witness, 1002000, false)
	b2 := makeTransferAssetTestBlock(t, 12, owner2, to2, witness, 1002001, false)
	if !p.warmBlockWithScratch(stateReadAheadJob{block: b1}, &scratch) {
		t.Fatal("warmBlockWithScratch(b1) returned false")
	}
	if cap(scratch.assetTransfers) == 0 || cap(scratch.targets) == 0 {
		t.Fatalf("expected positive retained scratch caps after b1, got assets=%d targets=%d", cap(scratch.assetTransfers), cap(scratch.targets))
	}
	for i, tr := range scratch.assetTransfers[:cap(scratch.assetTransfers)] {
		if tr.assetName != nil {
			t.Fatalf("retained assetTransfers[%d].assetName pointer after warmBlockWithScratch", i)
		}
	}
	// Populate extraPermissions on owner1 (>4 distinct permission IDs) so the
	// backing-array clearing check exercises non-nil extraPermissions slices.
	var permOverflowTxs []*corepb.Transaction
	for _, permID := range []int32{0, 2, 3, 4, 8} {
		permOverflowTxs = append(permOverflowTxs, &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:         corepb.Transaction_Contract_TransferContract,
					Parameter:    transferAny,
					PermissionId: permID,
				}},
			},
		})
	}
	permOverflowBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 12, WitnessAddress: witness.Bytes()},
		},
		Transactions: permOverflowTxs,
	})
	planPerm := stateReadAheadTargetsInto(&scratch, permOverflowBlock)
	foundOverflow := false
	for _, tgt := range planPerm.targets {
		if tgt.address == owner1 && len(tgt.extraPermissions) == 1 && tgt.extraPermissions[0] == 8 {
			foundOverflow = true
		}
	}
	if !foundOverflow {
		t.Fatal("expected owner1 to populate extraPermissions=[8] before warmBlockWithScratch reset")
	}
	if !p.warmBlockWithScratch(stateReadAheadJob{block: permOverflowBlock}, &scratch) {
		t.Fatal("warmBlockWithScratch(permOverflowBlock) returned false")
	}
	if cap(scratch.targets) == 0 {
		t.Fatal("expected positive retained scratch.targets cap after permOverflowBlock")
	}
	for i, tgt := range scratch.targets[:cap(scratch.targets)] {
		if tgt.extraPermissions != nil || tgt.permInlineLen != 0 || tgt.permMask != 0 {
			t.Fatalf("retained targets[%d] data after warmBlockWithScratch: %+v", i, tgt)
		}
	}
	if !p.warmBlockWithScratch(stateReadAheadJob{block: b2}, &scratch) {
		t.Fatal("warmBlockWithScratch(b2) returned false")
	}
	if len(scratch.targets) != 0 || len(scratch.index) != 0 {
		t.Fatalf("scratch not cleared after b2: targets=%d index=%d", len(scratch.targets), len(scratch.index))
	}

	// 4. Stale epoch early return still runs defer scratch.reset() cleanly.
	if p.warmBlockWithScratch(stateReadAheadJob{block: b1, epoch: 999}, &scratch) {
		t.Fatal("expected stale epoch warmBlockWithScratch to return false")
	}
	if len(scratch.targets) != 0 || len(scratch.index) != 0 || len(scratch.assetTransfers) != 0 {
		t.Fatal("stale warmBlockWithScratch did not clear scratch")
	}

	// 5. Duplicate-heavy 3000-tx block (F3): inspect plan BEFORE reset() so an
	// uncapped initial allocation hint (e.g. 6001) would fail immediately.
	dupTxs := make([]*corepb.Transaction, 3000)
	for i := range dupTxs {
		dupTxs[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: transferAny,
				}},
			},
		}
	}
	dupBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 13, WitnessAddress: witness.Bytes()},
		},
		Transactions: dupTxs,
	})
	var dupScratch stateReadAheadWorkerScratch
	dupPlan := stateReadAheadTargetsInto(&dupScratch, dupBlock)
	if len(dupPlan.targets) != 3 {
		t.Fatalf("duplicate-heavy targets len = %d, want 3", len(dupPlan.targets))
	}
	if cap(dupPlan.targets) != stateReadAheadScratchMaxSliceCap {
		t.Fatalf("duplicate-heavy targets cap = %d, want %d", cap(dupPlan.targets), stateReadAheadScratchMaxSliceCap)
	}
	dupScratch.reset()
	if cap(dupScratch.targets) != stateReadAheadScratchMaxSliceCap || len(dupScratch.targets) != 0 {
		t.Fatalf("expected clamped dupScratch.targets retained (cap=%d len=%d)", cap(dupScratch.targets), len(dupScratch.targets))
	}
	if dupScratch.index == nil || len(dupScratch.index) != 0 {
		t.Fatal("expected bounded duplicate-heavy scratch.index to be retained and cleared")
	}

	// 6. Oversized scratch maps/slices must be released by reset().
	for i := 0; i < stateReadAheadScratchMaxMapEntries+5; i++ {
		var a tcommon.Address
		a[0] = 0x41
		a[18] = byte(i >> 8)
		a[19] = byte(i)
		scratch.index[a] = i
	}
	scratch.targets = make([]stateReadAheadTarget, 0, stateReadAheadScratchMaxSliceCap+1)
	scratch.reset()
	if scratch.index != nil {
		t.Fatal("expected oversized scratch.index map to be dropped")
	}
	if scratch.targets != nil {
		t.Fatal("expected oversized scratch.targets slice to be dropped")
	}
}

func BenchmarkStateReadAheadWarmBlock(b *testing.B) {
	disk := rawdb.NewMemoryDatabase()
	witness := readAheadAddress(0x01)
	const numAccounts = 256
	addrs := make([]tcommon.Address, numAccounts)
	for i := 0; i < numAccounts; i++ {
		var a tcommon.Address
		a[0] = 0x41
		a[18] = byte(i >> 8)
		a[19] = byte(i)
		addrs[i] = a
		encoded, err := (&StateAccountV3{Version: StateAccountVersion}).Encode()
		if err != nil {
			b.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, a, encoded); err != nil {
			b.Fatal(err)
		}
	}
	for _, sys := range []tcommon.Address{witness, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion}).Encode()
		if err != nil {
			b.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, sys, encoded); err != nil {
			b.Fatal(err)
		}
	}

	// Build a realistic ~300 tx block: 40% TriggerSmartContract, 35% Transfer, 15% DelegateResource, 10% TransferAsset.
	txs := make([]*corepb.Transaction, 0, 300)
	for i := 0; i < 300; i++ {
		from := addrs[i%numAccounts]
		to := addrs[(i+7)%numAccounts]
		var (
			cType corepb.Transaction_Contract_ContractType
			param *anypb.Any
			err   error
		)
		switch {
		case i%10 < 4:
			cType = corepb.Transaction_Contract_TriggerSmartContract
			param, err = anypb.New(&contractpb.TriggerSmartContract{
				OwnerAddress:    from.Bytes(),
				ContractAddress: addrs[(i%12)+1].Bytes(),
				Data:            []byte{0xa9, 0x05, 0x9c, 0xbb},
			})
		case i%10 < 7 || i%20 == 7:
			cType = corepb.Transaction_Contract_TransferContract
			param, err = anypb.New(&contractpb.TransferContract{
				OwnerAddress: from.Bytes(),
				ToAddress:    to.Bytes(),
				Amount:       1000,
			})
		case i%10 < 9:
			cType = corepb.Transaction_Contract_DelegateResourceContract
			param, err = anypb.New(&contractpb.DelegateResourceContract{
				OwnerAddress:    from.Bytes(),
				ReceiverAddress: to.Bytes(),
				Resource:        corepb.ResourceCode_ENERGY,
				Balance:         1000,
			})
		default:
			cType = corepb.Transaction_Contract_TransferAssetContract
			param, err = anypb.New(&contractpb.TransferAssetContract{
				AssetName:    []byte("1002000"),
				OwnerAddress: from.Bytes(),
				ToAddress:    to.Bytes(),
				Amount:       100,
			})
		}
		if err != nil {
			b.Fatal(err)
		}
		txs = append(txs, &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      cType,
					Parameter: param,
				}},
			},
		})
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         53_000_000,
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: txs,
	})
	p := NewStateReadAhead(disk, StateReadAheadConfig{Workers: 1, QueueBlocks: 8, QueueBytes: 1 << 20})

	b.Run("FreshScratchPerBlock", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !p.warmBlock(stateReadAheadJob{block: blk}) {
				b.Fatal("warmBlock returned false")
			}
		}
	})
	b.Run("ReusedWorkerScratch", func(b *testing.B) {
		var scratch stateReadAheadWorkerScratch
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if !p.warmBlockWithScratch(stateReadAheadJob{block: blk}, &scratch) {
				b.Fatal("warmBlockWithScratch returned false")
			}
		}
	})
}
