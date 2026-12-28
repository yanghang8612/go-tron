package state

import (
	"slices"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"golang.org/x/crypto/sha3"
	"google.golang.org/protobuf/types/known/anypb"
)

func testTRC20Calldata(selector [4]byte, addrs ...[20]byte) []byte {
	data := make([]byte, 4+32*(len(addrs)+1))
	copy(data[:4], selector[:])
	for i, a := range addrs {
		copy(data[4+32*i+12:4+32*(i+1)], a[:])
	}
	return data
}

func testMapSlot(key20 [20]byte, slot uint8) tcommon.Hash {
	h := sha3.NewLegacyKeccak256()
	var buf [64]byte
	copy(buf[12:32], key20[:])
	buf[63] = slot
	_, _ = h.Write(buf[:])
	var out tcommon.Hash
	h.Sum(out[:0])
	return out
}

func testNestedMapSlot(outer20, inner20 [20]byte, slot uint8) tcommon.Hash {
	h := sha3.NewLegacyKeccak256()
	outer := testMapSlot(outer20, slot)
	var buf [64]byte
	copy(buf[12:32], inner20[:])
	copy(buf[32:64], outer[:])
	_, _ = h.Write(buf[:])
	var out tcommon.Hash
	h.Sum(out[:0])
	return out
}

func testTriggerBlock(t *testing.T, num int64, owner, contract tcommon.Address, data []byte) *types.Block {
	t.Helper()
	param, err := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner.Bytes(),
		ContractAddress: contract.Bytes(),
		Data:            data,
	})
	if err != nil {
		t.Fatal(err)
	}
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: num},
		},
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: param,
				}},
			},
		}},
	})
}

func TestExtractTriggerStorageCall(t *testing.T) {
	owner := readAheadAddress(0x11)
	arg0 := [20]byte{0: 0xaa, 19: 0x01}
	arg1 := [20]byte{0: 0xbb, 19: 0x02}

	sel, caller, a0, a1, ok := ExtractTriggerStorageCall(owner[:], testTRC20Calldata(selectorERC20Transfer, arg0))
	if !ok || sel != selectorERC20Transfer || caller != [20]byte(owner[1:21]) || a0 != arg0 || a1 != ([20]byte{}) {
		t.Fatalf("transfer extract = (ok=%v sel=%x caller=%x a0=%x a1=%x)", ok, sel, caller, a0, a1)
	}

	sel, caller, a0, a1, ok = ExtractTriggerStorageCall(owner[:], testTRC20Calldata(selectorERC20TransferFrom, arg0, arg1))
	if !ok || sel != selectorERC20TransferFrom || caller != [20]byte(owner[1:21]) || a0 != arg0 || a1 != arg1 {
		t.Fatalf("transferFrom extract = (ok=%v sel=%x caller=%x a0=%x a1=%x)", ok, sel, caller, a0, a1)
	}

	if _, _, _, _, ok := ExtractTriggerStorageCall(owner[:], []byte{0xa9, 0x05, 0x9c, 0xbb}); ok {
		t.Fatal("short calldata accepted")
	}
}

func TestSlotLearnerLearnsAndBecomesUnlearnable(t *testing.T) {
	learner := newContractSlotLearner()
	contract := readAheadAddress(0x31)

	caller1 := [20]byte{19: 0x01}
	to1 := [20]byte{19: 0x02}
	caller2 := [20]byte{19: 0x03}
	to2 := [20]byte{19: 0x04}

	// Sample 1: transfer reads balance[caller] @ slot 2, balance[to] @ slot 2, and paused @ slot 10.
	if !learner.needsObservation(contract, 0, selectorERC20Transfer) {
		t.Fatal("expected initial observation needed")
	}
	if learned := learner.observe(contract, 0, selectorERC20Transfer, caller1, to1, [20]byte{}, []tcommon.Hash{
		{31: 10},
		testMapSlot(caller1, 2),
		testMapSlot(to1, 2),
		testMapSlot(caller1, 7), // spurious slot only present in tx1
	}); learned {
		t.Fatal("learned after only 1 sample")
	}
	if !learner.needsObservation(contract, 0, selectorERC20Transfer) {
		t.Fatal("expected second observation needed")
	}
	// Sample 2 confirms slot 2 + const slot 10, intersects away slot 7.
	if learned := learner.observe(contract, 0, selectorERC20Transfer, caller2, to2, [20]byte{}, []tcommon.Hash{
		{31: 10},
		testMapSlot(caller2, 2),
		testMapSlot(to2, 2),
	}); !learned {
		t.Fatal("expected template to be learned after 2 consistent samples")
	}
	if learner.needsObservation(contract, 0, selectorERC20Transfer) {
		t.Fatal("expected NeedsObservation=false once learned")
	}
	// Different generation still needs learning.
	if !learner.needsObservation(contract, 1, selectorERC20Transfer) {
		t.Fatal("generation bump must require new learning")
	}
	tpl, ok := learner.learnedTemplate(contract, 0, selectorERC20Transfer)
	if !ok {
		t.Fatal("missing learned template")
	}
	predicted := appendPredictedStorageSlots(nil, tpl, caller1, to1, [20]byte{})
	wantSet := map[tcommon.Hash]bool{
		testMapSlot(caller1, 2): false,
		testMapSlot(to1, 2):     false,
		{31: 10}:                false,
	}
	for _, s := range predicted {
		if _, exists := wantSet[s]; exists {
			wantSet[s] = true
		}
	}
	for s, seen := range wantSet {
		if !seen {
			t.Fatalf("predicted slots %x missing %x", predicted, s)
		}
	}

	// Non-standard contract transitions to unlearnable after 4 inconsistent samples.
	weird := readAheadAddress(0x32)
	for i := range 4 {
		learner.observe(weird, 0, selectorERC20Transfer, caller1, to1, [20]byte{}, []tcommon.Hash{{0: byte(i + 1), 31: 99}})
	}
	if learner.needsObservation(weird, 0, selectorERC20Transfer) {
		t.Fatal("expected unlearnable contract to stop observing after 4 misses")
	}

	// Test nested allowance slot learning for approve & transferFrom.
	if !learner.needsObservation(contract, 0, selectorERC20Approve) {
		t.Fatal("approve needs observation")
	}
	learner.observe(contract, 0, selectorERC20Approve, caller1, to1, [20]byte{}, []tcommon.Hash{testNestedMapSlot(caller1, to1, 3)})
	if !learner.observe(contract, 0, selectorERC20Approve, caller2, to2, [20]byte{}, []tcommon.Hash{testNestedMapSlot(caller2, to2, 3)}) {
		t.Fatal("expected approve nested slot to be learned")
	}
	approveTpl, ok := learner.learnedTemplate(contract, 0, selectorERC20Approve)
	if !ok {
		t.Fatal("missing approve template")
	}
	approvePredicted := appendPredictedStorageSlots(nil, approveTpl, caller1, to1, [20]byte{})
	if len(approvePredicted) != 1 || approvePredicted[0] != testNestedMapSlot(caller1, to1, 3) {
		t.Fatalf("approve predicted = %x, want [%x]", approvePredicted, testNestedMapSlot(caller1, to1, 3))
	}
}

func TestStateReadAheadPrefetchesLearnedTRC20Storage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		version   int32
		trxHash   []byte
		optimized bool
	}{
		{name: "legacy_v0", version: 0, trxHash: []byte{1, 2, 3}, optimized: false},
		{name: "legacy_v1_hashed_slot", version: 1, trxHash: []byte{4, 5, 6}, optimized: false},
		{name: "optimized_and_legacy", version: 0, trxHash: []byte{7, 8, 9}, optimized: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disk := rawdb.NewMemoryDatabase()
			contract := readAheadAddress(0x61)
			owner1 := readAheadAddress(0x62)
			to1 := readAheadAddress(0x63)
			owner2 := readAheadAddress(0x64)
			to2 := readAheadAddress(0x65)

			meta := &contractpb.SmartContract{
				OriginAddress: owner1.Bytes(),
				TrxHash:       tc.trxHash,
				Version:       tc.version,
			}
			metaEncoded, err := statecodec.Marshal(meta)
			if err != nil {
				t.Fatal(err)
			}
			contractEnv, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 3}).Encode()
			if err != nil {
				t.Fatal(err)
			}
			ownerEnv, err := (&StateAccountV3{Version: StateAccountVersion}).Encode()
			if err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateAccountLatest(disk, contract, contractEnv); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateAccountLatest(disk, owner1, ownerEnv); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateAccountLatest(disk, owner2, ownerEnv); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateKVLatest(disk, contract, 3, kvdomains.ContractMetadata, contractMetaKVKey, metaEncoded); err != nil {
				t.Fatal(err)
			}

			// Pre-populate storage rows for tx2 (both legacy and/or optimized depending on mode).
			caller20_2 := [20]byte(owner2[1:21])
			to20_2 := [20]byte(to2[1:21])
			slotFrom := testMapSlot(caller20_2, 2)
			slotTo := testMapSlot(to20_2, 2)
			valFrom := tcommon.Hash{31: 0x11}
			valTo := tcommon.Hash{31: 0x22}

			legacyKeyFrom := LegacyStorageRowKey(contract, slotFrom, meta)
			if err := rawdb.WriteStateKVLatest(disk, contract, 3, kvdomains.ContractStorage, legacyKeyFrom[:], valFrom[:]); err != nil {
				t.Fatal(err)
			}
			if tc.optimized {
				optKeyTo := OptimizedStorageRowKey(contract, slotTo, meta)
				if err := rawdb.WriteStateKVLatest(disk, contract, 3, kvdomains.ContractStorage, optKeyTo, valTo[:]); err != nil {
					t.Fatal(err)
				}
			} else {
				legacyKeyTo := LegacyStorageRowKey(contract, slotTo, meta)
				if err := rawdb.WriteStateKVLatest(disk, contract, 3, kvdomains.ContractStorage, legacyKeyTo[:], valTo[:]); err != nil {
					t.Fatal(err)
				}
			}

			base := &readAheadCountingReader{KeyValueReader: disk}
			buffer := blockbuffer.New(base)
			buffer.SetBaseReadCacheSize(1 << 20)
			prefetcher := NewStateReadAhead(buffer, StateReadAheadConfig{
				Workers:             1,
				QueueBlocks:         4,
				QueueBytes:          1 << 20,
				UseOptimizedStorage: func() bool { return tc.optimized },
			})
			prefetcher.Start()
			defer prefetcher.Close()

			// Block 1 warms ContractMetadata into layoutCache while canonical execution learns slot 2.
			b1 := testTriggerBlock(t, 1, owner1, contract, testTRC20Calldata(selectorERC20Transfer, [20]byte(to1[1:21])))
			prefetcher.EnqueueBlocks([]*types.Block{b1})
			prefetcher.Wait()

			caller20_1 := [20]byte(owner1[1:21])
			to20_1 := [20]byte(to1[1:21])
			prefetcher.ObserveContractSlots(contract, 3, selectorERC20Transfer, caller20_1, to20_1, [20]byte{}, []tcommon.Hash{
				testMapSlot(caller20_1, 2),
				testMapSlot(to20_1, 2),
			})
			prefetcher.ObserveContractSlots(contract, 3, selectorERC20Transfer, caller20_2, to20_2, [20]byte{}, []tcommon.Hash{
				slotFrom,
				slotTo,
			})

			// Block 2 should now prefetch both sender & recipient storage slots via Stage 2.
			b2 := testTriggerBlock(t, 2, owner2, contract, testTRC20Calldata(selectorERC20Transfer, to20_2))
			prefetcher.EnqueueBlocks([]*types.Block{b2})
			prefetcher.Wait()

			stats := prefetcher.Stats()
			if stats.StorageLearnedContracts != 1 {
				t.Fatalf("StorageLearnedContracts = %d, want 1", stats.StorageLearnedContracts)
			}
			if stats.StorageRows == 0 || stats.StoragePresent < 2 {
				t.Fatalf("expected prefetched storage rows present >= 2, got stats = %+v", stats)
			}

			// Verify canonical reads now hit buffer cache with zero additional durable base reads!
			readsBeforeCanonical := base.gets.Load()
			if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, contract, 3, kvdomains.ContractStorage, legacyKeyFrom[:]); err != nil || !ok || tcommon.BytesToHash(got) != valFrom {
				t.Fatalf("prefetched legacy row = (%x, ok=%v, err=%v), want %x", got, ok, err, valFrom)
			}
			if tc.optimized {
				optKeyTo := OptimizedStorageRowKey(contract, slotTo, meta)
				if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, contract, 3, kvdomains.ContractStorage, optKeyTo); err != nil || !ok || tcommon.BytesToHash(got) != valTo {
					t.Fatalf("prefetched optimized row = (%x, ok=%v, err=%v), want %x", got, ok, err, valTo)
				}
			}
			if after := base.gets.Load(); after != readsBeforeCanonical {
				t.Fatalf("canonical storage reads missed cache after prefetch: before=%d after=%d", readsBeforeCanonical, after)
			}
		})
	}
}

func TestStateReadAheadStagePriorityAndBehindApplyShedding(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	contract := readAheadAddress(0x71)
	owner := readAheadAddress(0x72)
	to := readAheadAddress(0x73)

	meta := &contractpb.SmartContract{OriginAddress: owner.Bytes(), TrxHash: []byte{1, 2, 3}}
	metaEncoded, err := statecodec.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	permEncoded, err := statecodec.Marshal(&corepb.Permission{Type: corepb.Permission_Owner, Id: 0, Threshold: 1})
	if err != nil {
		t.Fatal(err)
	}
	contractEnv, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 3}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	ownerEnv, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 2}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(disk, contract, contractEnv); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(disk, owner, ownerEnv); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, owner, 2, kvdomains.AccountPermissionAux, accountOwnerPermissionKey, permEncoded); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, contract, 3, kvdomains.ContractMetadata, contractMetaKVKey, metaEncoded); err != nil {
		t.Fatal(err)
	}

	caller20 := [20]byte(owner[1:21])
	to20 := [20]byte(to[1:21])
	slotFrom := testMapSlot(caller20, 2)
	slotTo := testMapSlot(to20, 2)
	legacyKeyFrom := LegacyStorageRowKey(contract, slotFrom, meta)
	if err := rawdb.WriteStateKVLatest(disk, contract, 3, kvdomains.ContractStorage, legacyKeyFrom[:], []byte{1}); err != nil {
		t.Fatal(err)
	}

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	prefetcher := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1, QueueBlocks: 8, QueueBytes: 1 << 20})
	prefetcher.Start()
	defer prefetcher.Close()

	// Warm metadata on block 1 and teach the ERC20 template (two distinct samples).
	b1 := testTriggerBlock(t, 1, owner, contract, testTRC20Calldata(selectorERC20Transfer, to20))
	prefetcher.EnqueueBlocks([]*types.Block{b1})
	prefetcher.Wait()
	ownerAlt := readAheadAddress(0x74)
	toAlt := readAheadAddress(0x75)
	caller20Alt := [20]byte(ownerAlt[1:21])
	to20Alt := [20]byte(toAlt[1:21])
	prefetcher.ObserveContractSlots(contract, 3, selectorERC20Transfer, caller20Alt, to20Alt, [20]byte{}, []tcommon.Hash{testMapSlot(caller20Alt, 2), testMapSlot(to20Alt, 2)})
	prefetcher.ObserveContractSlots(contract, 3, selectorERC20Transfer, caller20, to20, [20]byte{}, []tcommon.Hash{slotFrom, slotTo})

	// 1. Strictly passed block (< applyingBlock) is skipped as stale with zero durable reads.
	prefetcher.MarkApplying(10)
	readsBefore := base.gets.Load()
	bPassed := testTriggerBlock(t, 9, owner, contract, testTRC20Calldata(selectorERC20Transfer, to20))
	prefetcher.EnqueueBlocks([]*types.Block{bPassed})
	prefetcher.Wait()
	if got := base.gets.Load(); got != readsBefore {
		t.Fatalf("passed block still read durable base: before=%d after=%d", readsBefore, got)
	}
	if st := prefetcher.Stats(); st.StaleBlocks == 0 {
		t.Fatalf("expected passed block to increment StaleBlocks, got %+v", st)
	}

	// 2. Caught-up block (applyingBlock+1) still warms Stage 2A permissions, while shedding Stage 2B storage.
	storageRowsBefore := prefetcher.Stats().StorageRows
	bCaughtUp := testTriggerBlock(t, 11, owner, contract, testTRC20Calldata(selectorERC20Transfer, to20))
	prefetcher.EnqueueBlocks([]*types.Block{bCaughtUp})
	prefetcher.Wait()
	if got := prefetcher.Stats().StorageRows; got != storageRowsBefore {
		t.Fatalf("expected Stage 2B storage shed at applying+1, storage rows %d -> %d", storageRowsBefore, got)
	}
	readsBefore = base.gets.Load()
	if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, owner, 2, kvdomains.AccountPermissionAux, accountOwnerPermissionKey); err != nil || !ok || len(got) == 0 {
		t.Fatalf("Stage 2A owner permission missing: ok=%v err=%v", ok, err)
	}
	if got := base.gets.Load(); got != readsBefore {
		t.Fatalf("Stage 2A owner permission missed cache after caught-up warmup: %d -> %d", readsBefore, got)
	}

	// 3. Ahead block (> applyingBlock+1) warms Stage 2B storage rows too.
	bAhead := testTriggerBlock(t, 12, owner, contract, testTRC20Calldata(selectorERC20Transfer, to20))
	prefetcher.EnqueueBlocks([]*types.Block{bAhead})
	prefetcher.Wait()
	if got := prefetcher.Stats().StorageRows; got <= storageRowsBefore {
		t.Fatalf("expected Stage 2B storage warmup ahead of apply, storage rows stayed %d", got)
	}
}

func testMapSlotWord(word tcommon.Hash, slot, offset uint8) tcommon.Hash {
	h := sha3.NewLegacyKeccak256()
	var buf [64]byte
	copy(buf[:32], word[:])
	buf[63] = slot
	_, _ = h.Write(buf[:])
	var out tcommon.Hash
	h.Sum(out[:0])
	return addStorageSlotOffset(out, offset)
}

func testNestedMapSlotWord(outerWord, innerWord tcommon.Hash, slot, offset uint8) tcommon.Hash {
	outer := testMapSlotWord(outerWord, slot, 0)
	h := sha3.NewLegacyKeccak256()
	var buf [64]byte
	copy(buf[:32], innerWord[:])
	copy(buf[32:64], outer[:])
	_, _ = h.Write(buf[:])
	var out tcommon.Hash
	h.Sum(out[:0])
	return addStorageSlotOffset(out, offset)
}

func testHashWord32(word tcommon.Hash) tcommon.Hash {
	h := sha3.NewLegacyKeccak256()
	_, _ = h.Write(word[:])
	var out tcommon.Hash
	h.Sum(out[:0])
	return out
}

func testWordsCalldata(selector [4]byte, words ...tcommon.Hash) []byte {
	data := make([]byte, 4+32*len(words))
	copy(data[:4], selector[:])
	for i, w := range words {
		copy(data[4+32*i:4+32*(i+1)], w[:])
	}
	return data
}

func TestGeneralizedWordsStructOffsetsRevealAndNegativeStoragePrefetch(t *testing.T) {
	// 1. Verify 256-bit big-endian carry wrap in addStorageSlotOffset.
	maxHash := tcommon.Hash{}
	for i := range maxHash {
		maxHash[i] = 0xff
	}
	if got := addStorageSlotOffset(maxHash, 1); got != (tcommon.Hash{}) {
		t.Fatalf("0xff..ff + 1 = %x, want 0x00..00", got)
	}
	if got := addStorageSlotOffset(maxHash, 3); got != (tcommon.Hash{31: 2}) {
		t.Fatalf("0xff..ff + 3 = %x, want 0x00..02", got)
	}

	// 2. Verify recordObservedStorageSlot deduplicates repeated SLOAD/SSTORE touches
	// so >16 repeated pairs never drop slots 17..24.
	sdb := newTestStateDB(t)
	obsContract := readAheadAddress(0x91)
	sdb.BeginStorageReadObservation(obsContract)
	for i := 0; i < 24; i++ {
		slot := tcommon.Hash{31: byte(i + 1)}
		sdb.recordObservedStorageSlot(obsContract, slot)
		sdb.recordObservedStorageSlot(obsContract, slot) // SSTORE re-read duplicate
	}
	observed := sdb.FinishStorageReadObservation()
	if len(observed) != 24 {
		t.Fatalf("deduplicated observed slot count = %d, want 24", len(observed))
	}

	// 3. Learn 4 real-world DApp patterns in contractSlotLearner:
	//    (a) TRONbet placeBet(mask, modulo, commitLastBlock, commit, r, s): arg3 bytes32 struct fields +0 and +1
	//    (b) TRONbet settleBet(uint256 reveal, bytes32 cleanCommit): keccak256(arg0) struct fields +0 and +1
	//    (c) MasterChef deposit(uint256 pid, uint256 amount) with pid == 0: nested mapping(uint256 => mapping(address => UserInfo)) +0 and +1
	//    (d) TRC-1155 safeTransferFrom(from, to, id, amount): nested (arg2, arg0) and (arg2, arg1)
	learner := newContractSlotLearner()
	owner1 := readAheadAddress(0x92)
	owner2 := readAheadAddress(0x93)

	// (a) placeBet arg3 struct offsets +0, +1
	selPlaceBet := [4]byte{0x11, 0x22, 0x33, 0x44}
	commit1 := tcommon.Hash{0: 0xaa, 31: 0x11}
	commit2 := tcommon.Hash{0: 0xbb, 31: 0x22}
	callPB1, ok := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selPlaceBet, tcommon.Hash{31: 2}, tcommon.Hash{31: 100}, tcommon.Hash{30: 0x13, 31: 0x88}, commit1))
	if !ok || callPB1.ArgMask != 0x0f {
		t.Fatalf("ExtractTriggerStorageWords placeBet1 = (%+v, %v)", callPB1, ok)
	}
	callPB2, _ := ExtractTriggerStorageWords(owner2[:], testWordsCalldata(selPlaceBet, tcommon.Hash{31: 3}, tcommon.Hash{31: 100}, tcommon.Hash{30: 0x13, 31: 0x89}, commit2))
	if learner.observeWords(obsContract, 1, callPB1, []tcommon.Hash{
		{31: 3},
		testMapSlotWord(commit1, 7, 0),
		testMapSlotWord(commit1, 7, 1),
	}) {
		t.Fatal("learned placeBet after 1 sample")
	}
	if !learner.observeWords(obsContract, 1, callPB2, []tcommon.Hash{
		{31: 3},
		testMapSlotWord(commit2, 7, 0),
		testMapSlotWord(commit2, 7, 1),
	}) {
		t.Fatal("failed to learn placeBet arg3 struct offsets +0/+1")
	}
	pbTpl, ok := learner.learnedTemplate(obsContract, 1, selPlaceBet)
	if !ok {
		t.Fatal("missing placeBet template")
	}
	commit3 := tcommon.Hash{0: 0xcc, 31: 0x33}
	callPB3, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selPlaceBet, tcommon.Hash{31: 1}, tcommon.Hash{31: 50}, tcommon.Hash{30: 0x13, 31: 0x8a}, commit3))
	pbPred := appendPredictedStorageSlotWords(nil, pbTpl, &callPB3)
	if gotCount := countPredictedStorageSlotWords(pbTpl, &callPB3); gotCount != uint64(len(pbPred)) || len(pbPred) != 3 {
		t.Fatalf("placeBet predicted len=%d count=%d (%x), want 3", len(pbPred), gotCount, pbPred)
	}

	// (b) settleBet keccak256(arg0) reveal -> commit struct offsets +0, +1
	selSettle := [4]byte{0x55, 0x66, 0x77, 0x88}
	reveal1 := tcommon.Hash{15: 0xde, 31: 0x01}
	reveal2 := tcommon.Hash{15: 0xad, 31: 0x02}
	cSettle1, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selSettle, reveal1))
	cSettle2, _ := ExtractTriggerStorageWords(owner2[:], testWordsCalldata(selSettle, reveal2))
	learner.observeWords(obsContract, 1, cSettle1, []tcommon.Hash{
		testMapSlotWord(testHashWord32(reveal1), 7, 0),
		testMapSlotWord(testHashWord32(reveal1), 7, 1),
	})
	if !learner.observeWords(obsContract, 1, cSettle2, []tcommon.Hash{
		testMapSlotWord(testHashWord32(reveal2), 7, 0),
		testMapSlotWord(testHashWord32(reveal2), 7, 1),
	}) {
		t.Fatal("failed to learn settleBet keccak256(arg0) struct offsets")
	}

	// (c) MasterChef deposit(uint256 pid=0, uint256 amount) with all-zero arg0 word!
	selDeposit := [4]byte{0xe2, 0xbb, 0xb1, 0x58}
	pidZero := tcommon.Hash{}
	cDep1, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selDeposit, pidZero, tcommon.Hash{31: 100}))
	cDep2, _ := ExtractTriggerStorageWords(owner2[:], testWordsCalldata(selDeposit, pidZero, tcommon.Hash{31: 250}))
	learner.observeWords(obsContract, 1, cDep1, []tcommon.Hash{
		testNestedMapSlotWord(pidZero, cDep1.CallerWord, 4, 0),
		testNestedMapSlotWord(pidZero, cDep1.CallerWord, 4, 1),
		testNestedMapSlotWord(pidZero, cDep1.CallerWord, 4, 2),
	})
	if !learner.observeWords(obsContract, 1, cDep2, []tcommon.Hash{
		testNestedMapSlotWord(pidZero, cDep2.CallerWord, 4, 0),
		testNestedMapSlotWord(pidZero, cDep2.CallerWord, 4, 1),
		testNestedMapSlotWord(pidZero, cDep2.CallerWord, 4, 2),
	}) {
		t.Fatal("failed to learn MasterChef pid=0 nested userInfo struct fields +0/+1/+2")
	}
	depTpl, _ := learner.learnedTemplate(obsContract, 1, selDeposit)
	depPred := appendPredictedStorageSlotWords(nil, depTpl, &cDep1)
	if len(depPred) != 3 {
		t.Fatalf("MasterChef pid=0 predicted len=%d (%x), want 3", len(depPred), depPred)
	}

	// (d) TRC-1155 safeTransferFrom(from, to, id, amount): (arg2, arg0) and (arg2, arg1)
	sel1155 := [4]byte{0xf2, 0x42, 0x43, 0x2a}
	var from1, to1, from2, to2 tcommon.Hash
	addrA1 := readAheadAddress(0xa1)
	addrA2 := readAheadAddress(0xa2)
	addrA3 := readAheadAddress(0xa3)
	addrA4 := readAheadAddress(0xa4)
	copy(from1[12:], addrA1[1:21])
	copy(to1[12:], addrA2[1:21])
	copy(from2[12:], addrA3[1:21])
	copy(to2[12:], addrA4[1:21])
	tokenID1 := tcommon.Hash{31: 77}
	tokenID2 := tcommon.Hash{31: 88}
	c1155_1, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(sel1155, from1, to1, tokenID1, tcommon.Hash{31: 5}))
	c1155_2, _ := ExtractTriggerStorageWords(owner2[:], testWordsCalldata(sel1155, from2, to2, tokenID2, tcommon.Hash{31: 9}))
	learner.observeWords(obsContract, 1, c1155_1, []tcommon.Hash{
		testNestedMapSlotWord(tokenID1, from1, 1, 0),
		testNestedMapSlotWord(tokenID1, to1, 1, 0),
	})
	if !learner.observeWords(obsContract, 1, c1155_2, []tcommon.Hash{
		testNestedMapSlotWord(tokenID2, from2, 1, 0),
		testNestedMapSlotWord(tokenID2, to2, 1, 0),
	}) {
		t.Fatal("failed to learn TRC-1155 (arg2, arg0)/(arg2, arg1) nested slots")
	}

	// (e) Holder-initiated TRC-1155 safeTransferFrom (from == msg.sender, i.e., arg0 == CallerWord)
	// followed by operator-initiated transfer (caller != from): MUST predict BOTH sender & recipient slots!
	sel1155Holder := [4]byte{0xf2, 0x42, 0x43, 0x2b}
	var owner1Word, owner2Word tcommon.Hash
	copy(owner1Word[12:], owner1[1:21])
	copy(owner2Word[12:], owner2[1:21])
	cHolder1, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(sel1155Holder, owner1Word, to1, tokenID1, tcommon.Hash{31: 5}))
	cHolder2, _ := ExtractTriggerStorageWords(owner2[:], testWordsCalldata(sel1155Holder, owner2Word, to2, tokenID2, tcommon.Hash{31: 9}))
	learner.observeWords(obsContract, 1, cHolder1, []tcommon.Hash{
		testNestedMapSlotWord(tokenID1, owner1Word, 1, 0),
		testNestedMapSlotWord(tokenID1, to1, 1, 0),
	})
	if !learner.observeWords(obsContract, 1, cHolder2, []tcommon.Hash{
		testNestedMapSlotWord(tokenID2, owner2Word, 1, 0),
		testNestedMapSlotWord(tokenID2, to2, 1, 0),
	}) {
		t.Fatal("failed to learn holder-initiated TRC-1155 nested slots")
	}
	holderTpl, _ := learner.learnedTemplate(obsContract, 1, sel1155Holder)
	operator := readAheadAddress(0xa5)
	cOperator, _ := ExtractTriggerStorageWords(operator[:], testWordsCalldata(sel1155Holder, from1, to1, tokenID1, tcommon.Hash{31: 3}))
	opPred := appendPredictedStorageSlotWords(nil, holderTpl, &cOperator)
	wantSender := testNestedMapSlotWord(tokenID1, from1, 1, 0)
	wantRecipient := testNestedMapSlotWord(tokenID1, to1, 1, 0)
	if !slices.Contains(opPred, wantSender) || !slices.Contains(opPred, wantRecipient) {
		t.Fatalf("operator TRC-1155 predictions after holder training = %x, want both sender=%x and recipient=%x", opPred, wantSender, wantRecipient)
	}

	// (f) Self-approve(self, amount), self-transferFrom(self, to, amount), and dirty-upper-12B ERC20 masking.
	selfApproveContract := readAheadAddress(0xa6)
	cSelfApp1, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selectorERC20Approve, owner1Word, tcommon.Hash{31: 100}))
	cSelfApp2, _ := ExtractTriggerStorageWords(owner2[:], testWordsCalldata(selectorERC20Approve, owner2Word, tcommon.Hash{31: 200}))
	if cSelfApp1.ArgMask != 0x01 {
		t.Fatalf("ERC20 approve ArgMask = %#x, want 0x01 (amount omitted)", cSelfApp1.ArgMask)
	}
	learner.observeWords(selfApproveContract, 1, cSelfApp1, []tcommon.Hash{testNestedMapSlotWord(owner1Word, owner1Word, 3, 0)})
	if !learner.observeWords(selfApproveContract, 1, cSelfApp2, []tcommon.Hash{testNestedMapSlotWord(owner2Word, owner2Word, 3, 0)}) {
		t.Fatal("self-approve failed to learn allowance[caller][arg0]")
	}
	selfAppTpl, _ := learner.learnedTemplate(selfApproveContract, 1, selectorERC20Approve)
	cOtherSpender, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selectorERC20Approve, to1, tcommon.Hash{31: 50}))
	if got := appendPredictedStorageSlotWords(nil, selfAppTpl, &cOtherSpender); len(got) != 1 || got[0] != testNestedMapSlotWord(owner1Word, to1, 3, 0) {
		t.Fatalf("post-self-approve prediction = %x, want [%x]", got, testNestedMapSlotWord(owner1Word, to1, 3, 0))
	}

	dirtyAddrWord := to1
	dirtyAddrWord[0] = 0xde
	dirtyAddrWord[11] = 0xad
	cDirtyTransfer, ok := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selectorERC20Transfer, dirtyAddrWord, tcommon.Hash{31: 77}))
	if !ok || cDirtyTransfer.ArgMask != 0x01 || cDirtyTransfer.Args[0] != to1 {
		t.Fatalf("dirty upper-12B ERC20 transfer word = (ok=%v mask=%#x arg0=%x), want arg0=%x", ok, cDirtyTransfer.ArgMask, cDirtyTransfer.Args[0], to1)
	}

	// (g) RA-02: claim(uint256 pid, address recipient) with recipient == msg.sender
	// reading 3 consecutive struct fields (+0, +1, +2) of users[pid][msg.sender]
	// must retain all 3 distinct fields instead of exhausting maxTemplateNestedMapSlots on aliases.
	selClaim3 := [4]byte{0xaa, 0xbb, 0xcc, 0xdd}
	pidClaim := tcommon.Hash{31: 2}
	cClaim1, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selClaim3, pidClaim, owner1Word))
	cClaim2, _ := ExtractTriggerStorageWords(owner2[:], testWordsCalldata(selClaim3, pidClaim, owner2Word))
	learner.observeWords(obsContract, 1, cClaim1, []tcommon.Hash{
		testNestedMapSlotWord(pidClaim, owner1Word, 5, 0),
		testNestedMapSlotWord(pidClaim, owner1Word, 5, 1),
		testNestedMapSlotWord(pidClaim, owner1Word, 5, 2),
	})
	if !learner.observeWords(obsContract, 1, cClaim2, []tcommon.Hash{
		testNestedMapSlotWord(pidClaim, owner2Word, 5, 0),
		testNestedMapSlotWord(pidClaim, owner2Word, 5, 1),
		testNestedMapSlotWord(pidClaim, owner2Word, 5, 2),
	}) {
		t.Fatal("failed to learn 3-field nested claim with recipient == msg.sender")
	}
	claim3Tpl, _ := learner.learnedTemplate(obsContract, 1, selClaim3)
	cClaimOtherRecipient, _ := ExtractTriggerStorageWords(owner1[:], testWordsCalldata(selClaim3, pidClaim, to1))
	claim3Pred := appendPredictedStorageSlotWords(nil, claim3Tpl, &cClaimOtherRecipient)
	for _, off := range []uint8{0, 1, 2} {
		wantField := testNestedMapSlotWord(pidClaim, owner1Word, 5, off)
		if !slices.Contains(claim3Pred, wantField) {
			t.Fatalf("claim3 predictions %x missing struct field +%d (%x)", claim3Pred, off, wantField)
		}
	}

	// 4. End-to-end negative-SLOAD prewarm verification: StateReadAhead pre-fetches
	// brand-new absent bets[commit3] (+0 and +1) into blockbuffer.baseReadCache so
	// foreground reads resolve ErrNotFound from RAM with ZERO durable base reads.
	disk := rawdb.NewMemoryDatabase()
	meta := &contractpb.SmartContract{
		OriginAddress: owner1.Bytes(),
		TrxHash:       []byte{0x42, 0x99},
		Version:       1,
	}
	metaEncoded, err := statecodec.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	contractEnv, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 1}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	ownerEnv, err := (&StateAccountV3{Version: StateAccountVersion}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(disk, obsContract, contractEnv); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(disk, owner1, ownerEnv); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, obsContract, 1, kvdomains.ContractMetadata, contractMetaKVKey, metaEncoded); err != nil {
		t.Fatal(err)
	}

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	shared := NewReadAheadSharedCaches()
	shared.slotLearner = learner
	prefetcher := NewStateReadAhead(buffer, StateReadAheadConfig{
		Workers:      2,
		QueueBlocks:  8,
		QueueBytes:   1 << 20,
		SharedCaches: shared,
	})
	prefetcher.Start()
	defer prefetcher.Close()

	// Block 1 warms ContractMetadata into layoutCache; Block 5 pre-fetches absent bets[commit3] (+0 and +1).
	bWarm := testTriggerBlock(t, 1, owner1, obsContract, testWordsCalldata(selPlaceBet, tcommon.Hash{31: 1}, tcommon.Hash{31: 50}, tcommon.Hash{30: 0x13, 31: 0x88}, commit1))
	prefetcher.EnqueueBlocks([]*types.Block{bWarm})
	prefetcher.Wait()

	prefetcher.MarkApplying(2)
	bAheadBet := testTriggerBlock(t, 5, owner1, obsContract, testWordsCalldata(selPlaceBet, tcommon.Hash{31: 1}, tcommon.Hash{31: 50}, tcommon.Hash{30: 0x13, 31: 0x8a}, commit3))
	prefetcher.EnqueueBlocks([]*types.Block{bAheadBet})
	prefetcher.Wait()

	if st := prefetcher.Stats(); st.StorageMissing < 3 {
		t.Fatalf("expected >= 3 absent storage slots pre-warmed into baseReadCache, got %+v", st)
	}

	readsBeforeForeground := base.gets.Load()
	for _, off := range []uint8{0, 1} {
		logicalSlot := testMapSlotWord(commit3, 7, off)
		physRow := LegacyStorageRowKey(obsContract, logicalSlot, meta)
		_, found, rErr := rawdb.ReadStateKVLatestNoCopy(buffer, obsContract, 1, kvdomains.ContractStorage, physRow[:])
		if rErr != nil || found {
			t.Fatalf("foreground read absent bets[commit3]+%d = (found=%v err=%v), want (false, nil)", off, found, rErr)
		}
	}
	if after := base.gets.Load(); after != readsBeforeForeground {
		t.Fatalf("foreground negative SLOAD missed baseReadCache and hit durable base: %d -> %d", readsBeforeForeground, after)
	}
}

func TestContractStorageLayoutCacheAdaptiveProbeKinds(t *testing.T) {
	cache := newContractStorageLayoutCache()
	cOpt := readAheadAddress(0xc1)
	cLeg := readAheadAddress(0xc2)
	cMix := readAheadAddress(0xc3)

	// Pre-Proposal 108 always probes legacy only.
	if pl, po := cache.storageProbeKinds(cOpt, 1, false, 10); !pl || po {
		t.Fatalf("useOptimized=false probeKinds = (%v, %v), want (true, false)", pl, po)
	}
	// Unknown contract probes both during warmup.
	if pl, po := cache.storageProbeKinds(cOpt, 1, true, 10); !pl || !po {
		t.Fatalf("warmup probeKinds = (%v, %v), want (true, true)", pl, po)
	}

	ep := cache.currentEpoch()
	cache.recordStorageProbeHitsWithEpoch(map[contractGenKey]storageLayoutProbeStats{
		{address: cOpt, generation: 1}: {legacyHits: 0, optHits: storageProbeWarmupHits},
		{address: cLeg, generation: 1}: {legacyHits: storageProbeWarmupHits, optHits: 0},
		{address: cMix, generation: 1}: {legacyHits: 40, optHits: 40},
	}, ep)

	// 48B-dominant skips 32B on normal blocks, but re-probes both every 64 blocks.
	if pl, po := cache.storageProbeKinds(cOpt, 1, true, 11); pl || !po {
		t.Fatalf("48B-dominant block 11 = (%v, %v), want (false, true)", pl, po)
	}
	if pl, po := cache.storageProbeKinds(cOpt, 1, true, 64); !pl || !po {
		t.Fatalf("48B-dominant reprobe block 64 = (%v, %v), want (true, true)", pl, po)
	}

	// 32B-dominant skips 48B on normal blocks, re-probes both every 64 blocks.
	if pl, po := cache.storageProbeKinds(cLeg, 1, true, 11); !pl || po {
		t.Fatalf("32B-dominant block 11 = (%v, %v), want (true, false)", pl, po)
	}
	if pl, po := cache.storageProbeKinds(cLeg, 1, true, 128); !pl || !po {
		t.Fatalf("32B-dominant reprobe block 128 = (%v, %v), want (true, true)", pl, po)
	}

	// 50/50 mixed contract keeps probing both.
	if pl, po := cache.storageProbeKinds(cMix, 1, true, 11); !pl || !po {
		t.Fatalf("mixed contract block 11 = (%v, %v), want (true, true)", pl, po)
	}

	// Migration adaptation: 32B-dominant contract migrates hot slots to 48B;
	// a single re-probe batch with optHits drops it back to dual-probe, and
	// sustained optHits switches it to 48B-dominant.
	cache.recordStorageProbeHitsWithEpoch(map[contractGenKey]storageLayoutProbeStats{
		{address: cLeg, generation: 1}: {legacyHits: 0, optHits: 10},
	}, ep)
	if pl, po := cache.storageProbeKinds(cLeg, 1, true, 129); !pl || !po {
		t.Fatalf("migrating contract block 129 = (%v, %v), want (true, true)", pl, po)
	}
	for range 6 {
		cache.recordStorageProbeHitsWithEpoch(map[contractGenKey]storageLayoutProbeStats{
			{address: cLeg, generation: 1}: {legacyHits: 0, optHits: 64},
		}, ep)
	}
	if pl, po := cache.storageProbeKinds(cLeg, 1, true, 130); pl || !po {
		t.Fatalf("post-migration contract block 130 = (%v, %v), want (false, true)", pl, po)
	}

	// Epoch mismatch after reset ignores stale hit batches.
	cache.reset()
	cache.recordStorageProbeHitsWithEpoch(map[contractGenKey]storageLayoutProbeStats{
		{address: cOpt, generation: 1}: {legacyHits: 0, optHits: 64},
	}, ep)
	if pl, po := cache.storageProbeKinds(cOpt, 1, true, 131); !pl || !po {
		t.Fatalf("post-reset stale epoch probeKinds = (%v, %v), want (true, true)", pl, po)
	}
}

func TestStateReadAheadAdaptiveOptimizedLayoutAndFilterSkip(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(4096, rawdb.DefaultStorageFilterBitsKey), 0)
	wrappedDisk := rawdb.WrapStoreWithStorageFilter(disk, tracker)

	contract := readAheadAddress(0xd1)
	meta := &contractpb.SmartContract{
		OriginAddress: readAheadAddress(0xd0).Bytes(),
		TrxHash:       []byte{0x77, 0x88, 0x99},
		Version:       1,
	}
	metaEncoded, err := statecodec.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	contractEnv, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 1}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(wrappedDisk, contract, contractEnv); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(wrappedDisk, contract, 1, kvdomains.ContractMetadata, contractMetaKVKey, metaEncoded); err != nil {
		t.Fatal(err)
	}

	// Seed 20 senders & recipients with 48B optimized rows ONLY (zero 32B legacy rows).
	val := tcommon.Hash{31: 0x42}
	senders := make([]tcommon.Address, 20)
	recipients := make([]tcommon.Address, 20)
	for i := range senders {
		senders[i] = readAheadAddress(byte(0x10 + i))
		recipients[i] = readAheadAddress(byte(0x40 + i))
		env, encErr := (&StateAccountV3{Version: StateAccountVersion}).Encode()
		if encErr != nil {
			t.Fatal(encErr)
		}
		if err := rawdb.WriteStateAccountLatest(wrappedDisk, senders[i], env); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(wrappedDisk, recipients[i], env); err != nil {
			t.Fatal(err)
		}
		for _, actor := range []tcommon.Address{senders[i], recipients[i]} {
			slot := testMapSlot(actor.AccountID(), 0)
			optRow := OptimizedStorageRowKey(contract, slot, meta)
			if err := rawdb.WriteStateKVLatest(wrappedDisk, contract, 1, kvdomains.ContractStorage, optRow[:], val[:]); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Train TRC20 transfer(address,uint256) template for balanceOf[caller] & balanceOf[arg0].
	shared := NewReadAheadSharedCaches()
	for i := 0; i < 2; i++ {
		c, ok := ExtractTriggerStorageWords(senders[i][:], testTRC20Calldata(selectorERC20Transfer, recipients[i].AccountID()))
		if !ok {
			t.Fatal("ExtractTriggerStorageWords failed")
		}
		shared.slotLearner.observeWords(contract, 1, c, []tcommon.Hash{
			testMapSlot(senders[i].AccountID(), 0),
			testMapSlot(recipients[i].AccountID(), 0),
		})
	}
	if shared.slotLearner.learnedCountFast() == 0 {
		t.Fatal("expected learned TRC20 transfer template")
	}

	// Part 1: Before .sflt enrollment, verify 48B-dominant adaptive skipping.
	buffer := blockbuffer.New(wrappedDisk)
	buffer.SetBaseReadCacheSize(4 << 20)
	prefetcher := NewStateReadAhead(buffer, StateReadAheadConfig{
		Workers:             1,
		QueueBlocks:         32,
		QueueBytes:          4 << 20,
		UseOptimizedStorage: func() bool { return true },
		SharedCaches:        shared,
	})
	prefetcher.Start()
	defer prefetcher.Close()

	buildMultiTransferBlock := func(num uint64, count int) *types.Block {
		txs := make([]*corepb.Transaction, 0, count)
		for i := 0; i < count; i++ {
			tc := &contractpb.TriggerSmartContract{
				OwnerAddress:    senders[i].Bytes(),
				ContractAddress: contract.Bytes(),
				Data:            testTRC20Calldata(selectorERC20Transfer, recipients[i].AccountID()),
			}
			param, pErr := anypb.New(tc)
			if pErr != nil {
				t.Fatal(pErr)
			}
			txs = append(txs, &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Contract: []*corepb.Transaction_Contract{{
						Type:      corepb.Transaction_Contract_TriggerSmartContract,
						Parameter: param,
					}},
				},
			})
		}
		return types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: int64(num), Timestamp: int64(num) * 3000},
			},
			Transactions: txs,
		})
	}

	// Block 1 warms ContractMetadata into layoutCache.
	prefetcher.EnqueueBlocks([]*types.Block{buildMultiTransferBlock(1, 1)})
	prefetcher.Wait()

	// Block 2 (20 txs = 40 unique 48B hits, 0 legacy hits) completes warmup.
	prefetcher.EnqueueBlocks([]*types.Block{buildMultiTransferBlock(2, 20)})
	prefetcher.Wait()
	stWarm := prefetcher.Stats()
	if stWarm.StoragePresent < 40 {
		t.Fatalf("warmup StoragePresent = %d, want >= 40", stWarm.StoragePresent)
	}

	// Block 3 must skip 32B legacy probes (only 40 48B rows queued, 40 layout-skipped).
	prefetcher.EnqueueBlocks([]*types.Block{buildMultiTransferBlock(3, 20)})
	prefetcher.Wait()
	stAdapt := prefetcher.Stats()
	if deltaRows := stAdapt.StorageRows - stWarm.StorageRows; deltaRows != 40 {
		t.Fatalf("adapted block 3 StorageRows delta = %d, want 40 (48B-only)", deltaRows)
	}
	if deltaSkip := stAdapt.StorageLayoutSkipped - stWarm.StorageLayoutSkipped; deltaSkip != 40 {
		t.Fatalf("adapted block 3 StorageLayoutSkipped delta = %d, want 40", deltaSkip)
	}

	// Block 64 (re-probe boundary) must probe BOTH 32B and 48B (80 rows, 0 layout-skipped).
	prefetcher.EnqueueBlocks([]*types.Block{buildMultiTransferBlock(64, 20)})
	prefetcher.Wait()
	stReprobe := prefetcher.Stats()
	if deltaRows := stReprobe.StorageRows - stAdapt.StorageRows; deltaRows != 80 {
		t.Fatalf("reprobe block 64 StorageRows delta = %d, want 80 (dual-probe)", deltaRows)
	}
	if deltaSkip := stReprobe.StorageLayoutSkipped - stAdapt.StorageLayoutSkipped; deltaSkip != 0 {
		t.Fatalf("reprobe block 64 StorageLayoutSkipped delta = %d, want 0", deltaSkip)
	}

	// Part 2: Enroll contract in .sflt; absent predicted slots must be skipped
	// before hitting storageRows while existing slots still prefetch cleanly.
	if _, err := tracker.EnrollContract(disk, contract, 1); err != nil {
		t.Fatalf("EnrollContract: %v", err)
	}
	absentSender := readAheadAddress(0xf1)
	absentRecipient := readAheadAddress(0xf2)
	for _, actor := range []tcommon.Address{absentSender, absentRecipient} {
		env, encErr := (&StateAccountV3{Version: StateAccountVersion}).Encode()
		if encErr != nil {
			t.Fatal(encErr)
		}
		if err := rawdb.WriteStateAccountLatest(wrappedDisk, actor, env); err != nil {
			t.Fatal(err)
		}
	}
	beforeFilter := prefetcher.Stats()
	bAbsent := testTriggerBlock(t, 65, absentSender, contract, testTRC20Calldata(selectorERC20Transfer, absentRecipient.AccountID()))
	prefetcher.EnqueueBlocks([]*types.Block{bAbsent})
	prefetcher.Wait()
	afterFilter := prefetcher.Stats()
	if deltaFilterSkip := afterFilter.StorageFilterSkipped - beforeFilter.StorageFilterSkipped; deltaFilterSkip != 2 {
		t.Fatalf("enrolled absent slots StorageFilterSkipped delta = %d, want 2", deltaFilterSkip)
	}
	if deltaRows := afterFilter.StorageRows - beforeFilter.StorageRows; deltaRows != 0 {
		t.Fatalf("enrolled absent slots StorageRows delta = %d, want 0", deltaRows)
	}
}
