package dbcompare

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

type stubCodeColdHistory struct {
	codes map[tcommon.Hash][]byte
}

func (s stubCodeColdHistory) GetCodeAtOrBefore(codeHash tcommon.Hash, _ uint64) ([]byte, bool, error) {
	code, ok := s.codes[codeHash]
	return code, ok, nil
}

func TestCompareStorageRows48ByteKeysBothModes(t *testing.T) {
	for _, mode := range []string{"bucket", "full-index"} {
		t.Run(mode, func(t *testing.T) {
			gtron := rawdb.NewMemoryDatabase()
			javaRows := rawdb.NewMemoryDatabase()
			javaContracts := rawdb.NewMemoryDatabase()
			owner := tcommon.BytesToAddress(address(0x55))
			meta := &contractpb.SmartContract{
				ContractAddress: owner.Bytes(),
				OriginAddress:   owner.Bytes(),
				Version:         1,
			}
			writeStorageContract(t, gtron, meta)
			writeJavaProto(t, javaContracts, owner.Bytes(), meta)

			// 32B legacy equal row + 48B optimized equal row + 48B explicit zero row + 48B gtron-only row.
			slot1 := tcommon.BytesToHash([]byte{1})
			slot2 := tcommon.BytesToHash([]byte{2})
			slot3 := tcommon.BytesToHash([]byte{3})
			slot4 := tcommon.BytesToHash([]byte{4})
			legacyKey := state.LegacyStorageRowKey(owner, slot1, meta)
			optEqualKey := state.OptimizedStorageRowKey(owner, slot2, meta)
			optZeroKey := state.OptimizedStorageRowKey(owner, slot3, meta)
			optExtraGtronKey := state.OptimizedStorageRowKey(owner, slot4, meta)

			val1 := bytes.Repeat([]byte{0x11}, 32)
			val2 := bytes.Repeat([]byte{0x22}, 32)
			zeroVal := make([]byte, 32)
			val4 := bytes.Repeat([]byte{0x44}, 32)

			if err := javaRows.Put(legacyKey[:], val1); err != nil {
				t.Fatal(err)
			}
			if err := javaRows.Put(optEqualKey, val2); err != nil {
				t.Fatal(err)
			}
			if err := javaRows.Put(optZeroKey, zeroVal); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateKVLatest(gtron, owner, 0, kvdomains.ContractStorage, legacyKey[:], val1); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateKVLatest(gtron, owner, 0, kvdomains.ContractStorage, optEqualKey, val2); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateKVLatest(gtron, owner, 0, kvdomains.ContractStorage, optZeroKey, zeroVal); err != nil {
				t.Fatal(err)
			}
			// Extra 48-byte row present ONLY in gtron must be caught (not silently skipped).
			if err := rawdb.WriteStateKVLatest(gtron, owner, 0, kvdomains.ContractStorage, optExtraGtronKey, val4); err != nil {
				t.Fatal(err)
			}

			c := &comparer{opts: Options{MaxDifferences: 20, MaxDifferencesPerStore: 20, StorageMode: mode, TmpDir: t.TempDir()}, report: new(Report)}
			if err := c.compareStorageRows(gtron, javaRows, javaContracts); err != nil {
				t.Fatal(err)
			}
			got := c.report.Stores[0]
			if got.Compared != 3 || got.Equal != 3 || got.MissingJava != 1 || got.MissingGtron != 0 || got.Different != 0 {
				t.Fatalf("mode=%s result = %+v, want Compared=3 Equal=3 MissingJava=1", mode, got)
			}

			// Now add the matching 48-byte row to java and verify exact zero-diff fast path.
			if err := javaRows.Put(optExtraGtronKey, val4); err != nil {
				t.Fatal(err)
			}
			c2 := &comparer{opts: Options{MaxDifferences: 20, MaxDifferencesPerStore: 20, StorageMode: mode, TmpDir: t.TempDir()}, report: new(Report)}
			if err := c2.compareStorageRows(gtron, javaRows, javaContracts); err != nil {
				t.Fatal(err)
			}
			got2 := c2.report.Stores[0]
			if got2.Compared != 4 || got2.Equal != 4 || got2.Mismatches() != 0 {
				t.Fatalf("mode=%s exact match result = %+v", mode, got2)
			}
		})
	}
}

func TestCompareCodeFallsBackToColdCodeDomain(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	javaCode := rawdb.NewMemoryDatabase()
	addr := tcommon.BytesToAddress(address(0x61))
	bytecode := []byte{0x60, 0x00, 0x60, 0x00, 0xf3}
	codeHash := tcommon.Keccak256(bytecode)

	storageCore, err := types.NewAccountFromPB(&corepb.Account{Address: addr.Bytes(), Type: corepb.AccountType_Contract}).MarshalStorageCoreV4()
	if err != nil {
		t.Fatal(err)
	}
	env, err := (&state.StateAccountV3{
		Version:       state.StateAccountVersion,
		AccountProto:  storageCore,
		AccountKVRoot: state.EmptyKVRoot,
		CodeHash:      codeHash,
	}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(gtron, addr, env); err != nil {
		t.Fatal(err)
	}
	// Deliberately omit hot state-code-v1- (simulating --prune.mode archive CodeDomain pruning).
	if err := javaCode.Put(addr.Bytes(), bytecode); err != nil {
		t.Fatal(err)
	}

	c := &comparer{
		opts: Options{
			MaxDifferences:  10,
			CodeColdHistory: stubCodeColdHistory{codes: map[tcommon.Hash][]byte{codeHash: bytecode}},
			ReverseStores:   true,
		},
		report: new(Report),
	}
	if err := c.compareCode(gtron, javaCode); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 1 || got.Equal != 1 || got.Mismatches() != 0 {
		t.Fatalf("cold code fallback result = %+v", got)
	}
}

func TestCompareContractsPreservesEmptyCodeHash4824(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	javaContracts := rawdb.NewMemoryDatabase()
	addr := tcommon.BytesToAddress(address(0x62))
	writeGtronAccount(t, gtron, &corepb.Account{Address: addr.Bytes(), Type: corepb.AccountType_Contract})

	// TIP-2935 / proposal-102 empty-code contract: Java SmartContract has empty CodeHash.
	meta := &contractpb.SmartContract{
		Name:                       "BlockHashHistory",
		ContractAddress:            addr.Bytes(),
		OriginAddress:              address(0x01),
		ConsumeUserResourcePercent: 100,
	}
	rawMeta, err := statecodec.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(gtron, addr, 0, kvdomains.ContractMetadata, []byte("meta"), rawMeta); err != nil {
		t.Fatal(err)
	}
	writeJavaProto(t, javaContracts, addr.Bytes(), meta)

	c := &comparer{opts: Options{MaxDifferences: 10, ReverseStores: true}, report: new(Report)}
	if err := c.compareContracts(gtron, javaContracts); err != nil {
		t.Fatal(err)
	}
	if got := c.report.Stores[0]; got.Compared != 1 || got.Equal != 1 || got.Mismatches() != 0 {
		t.Fatalf("empty code_hash 4.8.2.4 result = %+v diffs=%+v", got, c.report.Differences)
	}
}

func TestCompareAccountsConditionalAssetOptimized(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	javaAccounts := rawdb.NewMemoryDatabase()
	addr := tcommon.BytesToAddress(address(0x63))

	// Write gtron account with AssetV2["1000001"] = 500 via AccountAssetV2 domain.
	writeGtronAccount(t, gtron, &corepb.Account{Address: addr.Bytes(), Balance: 100})
	var bal [8]byte
	binary.BigEndian.PutUint64(bal[:], 500)
	if err := rawdb.WriteStateKVLatest(gtron, addr, 0, kvdomains.AccountAssetV2, []byte("1000001"), bal[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := domains.RebuildMuHashCommitment(gtron); err != nil {
		t.Fatal(err)
	}

	// Java unoptimized account (AssetOptimized=false) has WRONG balance 999 inline.
	writeJavaProto(t, javaAccounts, addr.Bytes(), &corepb.Account{
		Address:        addr.Bytes(),
		Balance:        100,
		AssetV2:        map[string]int64{"1000001": 999},
		AssetOptimized: false,
	})

	c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	if err := c.compareAccounts(gtron, javaAccounts); err != nil {
		t.Fatal(err)
	}
	if got := c.report.Stores[0]; got.Different != 1 {
		t.Fatalf("expected unoptimized TRC10 difference to be caught, got %+v diffs=%+v", got, c.report.Differences)
	}

	// Also verify stateless direct compareAccountAssets matches 500.
	javaAssets := rawdb.NewMemoryDatabase()
	if err := javaAssets.Put(append(append([]byte(nil), addr.Bytes()...), []byte("1000001")...), bal[:]); err != nil {
		t.Fatal(err)
	}
	c2 := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	if err := c2.compareAccountAssets(gtron, javaAssets); err != nil {
		t.Fatal(err)
	}
	if got := c2.report.Stores[0]; got.Compared != 1 || got.Equal != 1 || got.Mismatches() != 0 {
		t.Fatalf("direct account-asset result = %+v", got)
	}
}

func TestAsOfOverlayRewindsFlatStateAndReusesMeta(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	history := rawdb.NewMemoryDatabase()
	overlay := rawdb.NewMemoryDatabase()
	chainDB := rawdb.NewChainDB(base, rawdb.NoopAncient{})

	// Write minimal blocks 0, 1, 2, 3.
	var prevHash tcommon.Hash
	var blocks [4]*types.Block
	for n := uint64(0); n <= 3; n++ {
		pb := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(n),
					Timestamp:      int64(1_700_000_000_000 + n*3000),
					ParentHash:     prevHash.Bytes(),
					WitnessAddress: address(0x11),
				},
			},
		}
		b := types.NewBlockFromPB(pb)
		blocks[n] = b
		prevHash = b.Hash()
		if err := rawdb.WriteBlock(base, b); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateTxRange(history, n, b.Hash(), n*10+1, n*10+5); err != nil {
			t.Fatal(err)
		}
	}
	rawdb.WriteHeadBlockHash(base, blocks[3].Hash())

	// Head state at block 3:
	// - accA modified at block 2 (tx 21, before=100) and block 3 (tx 31, before=200), head=300
	// - accB created at block 2 (tx 22, PrevExists=false), head=50
	// - accC deleted at block 3 (tx 32, PrevExists=true, before=77), absent at head
	// - kv slot on accA modified at block 2 (tx 23, before=val1) and block 3 (tx 33, before=val2), head=val3
	accA := tcommon.BytesToAddress(address(0xa1))
	accB := tcommon.BytesToAddress(address(0xb2))
	accC := tcommon.BytesToAddress(address(0xc3))
	encodeAcc := func(addr tcommon.Address, balance int64) []byte {
		coreBytes, err := types.NewAccountFromPB(&corepb.Account{Address: addr.Bytes(), Balance: balance}).MarshalStorageCoreV4()
		if err != nil {
			t.Fatal(err)
		}
		env, err := (&state.StateAccountV3{Version: state.StateAccountVersion, AccountProto: coreBytes, AccountKVRoot: state.EmptyKVRoot}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		return env
	}
	accA100, accA200, accA300 := encodeAcc(accA, 100), encodeAcc(accA, 200), encodeAcc(accA, 300)
	accB50 := encodeAcc(accB, 50)
	accC77 := encodeAcc(accC, 77)
	slotKey := bytes.Repeat([]byte{0x99}, 48)
	val1 := bytes.Repeat([]byte{0x01}, 32)
	val2 := bytes.Repeat([]byte{0x02}, 32)
	val3 := bytes.Repeat([]byte{0x03}, 32)

	if err := rawdb.WriteStateAccountLatest(base, accA, accA300); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(base, accB, accB50); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(base, accA, 0, kvdomains.ContractStorage, slotKey, val3); err != nil {
		t.Fatal(err)
	}
	if _, err := domains.RebuildMuHashCommitment(base); err != nil {
		t.Fatal(err)
	}

	// Write block 2 and block 3 changesets into history (sequence numbers start at 1).
	if err := rawdb.WriteStateDomainChangeBlockRows(history, []*rawdb.StateDomainChange{
		{BlockNum: 2, TxNum: 21, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: accA, PrevExists: true, Prev: accA100},
		{BlockNum: 2, TxNum: 22, Seq: 2, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: accB, PrevExists: false},
		{BlockNum: 2, TxNum: 23, Seq: 3, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: accA, Generation: 0, Domain: kvdomains.ContractStorage, Key: slotKey, PrevExists: true, Prev: val1},
	}); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(history, []*rawdb.StateDomainChange{
		{BlockNum: 3, TxNum: 31, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: accA, PrevExists: true, Prev: accA200},
		{BlockNum: 3, TxNum: 32, Seq: 2, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: accC, PrevExists: true, Prev: accC77},
		{BlockNum: 3, TxNum: 33, Seq: 3, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: accA, Generation: 0, Domain: kvdomains.ContractStorage, Key: slotKey, PrevExists: true, Prev: val2},
	}); err != nil {
		t.Fatal(err)
	}

	// Build As-Of overlay for target block 1!
	meta, err := BuildAsOfOverlay(context.Background(), AsOfOverlayConfig{
		BaseChainData: base,
		HistoryDB:     history,
		ChainDB:       chainDB,
		OverlayDB:     overlay,
		TargetHeight:  1,
	})
	if err != nil {
		t.Fatalf("BuildAsOfOverlay: %v", err)
	}
	if !meta.Complete || meta.TargetHeight != 1 || meta.BaseHeadHeight != 3 {
		t.Fatalf("unexpected meta: %+v", meta)
	}

	view := NewOverlayKV(overlay, base)
	headNum, err := ReadGtronHead(view, rawdb.NewChainDB(view, rawdb.NoopAncient{}))
	if err != nil || headNum != 1 {
		t.Fatalf("reverted head = %d, %v, want 1", headNum, err)
	}
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(view)))
	if err != nil {
		t.Fatal(err)
	}
	if gotA := sdb.GetAccount(accA); gotA == nil || gotA.Balance() != 100 {
		t.Fatalf("accA at block 1 = %v, want balance 100", gotA)
	}
	if gotB := sdb.GetAccount(accB); gotB != nil {
		t.Fatalf("accB at block 1 should not exist, got %v", gotB)
	}
	if gotC := sdb.GetAccount(accC); gotC == nil || gotC.Balance() != 77 {
		t.Fatalf("accC at block 1 = %v, want balance 77", gotC)
	}
	gotSlot, ok, err := rawdb.ReadStateKVLatest(view, accA, 0, kvdomains.ContractStorage, slotKey)
	if err != nil || !ok || !bytes.Equal(gotSlot, val1) {
		t.Fatalf("slot at block 1 = %x (ok=%t, err=%v), want %x", gotSlot, ok, err, val1)
	}

	// Verify merge iterator skips tombstoned accB and emits accA + accC.
	seen := make(map[tcommon.Address]bool)
	if err := state.IterateAccountLatestRows(view, nil, func(owner tcommon.Address, _ []byte) (bool, error) {
		seen[owner] = true
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !seen[accA] || seen[accB] || !seen[accC] {
		t.Fatalf("iterator accounts = %+v, want {accA, accC}", seen)
	}

	// Verify reuse skips rebuild when called again.
	meta2, err := BuildAsOfOverlay(context.Background(), AsOfOverlayConfig{
		BaseChainData: base,
		HistoryDB:     history,
		ChainDB:       chainDB,
		OverlayDB:     overlay,
		TargetHeight:  1,
	})
	if err != nil || meta2.BuiltUnix != meta.BuiltUnix {
		t.Fatalf("overlay reuse failed: %+v vs %+v (err=%v)", meta2, meta, err)
	}
}

func TestStoreCheckpointSaveLoadAndFilter(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cp")
	meta := storeCheckpointMeta{
		Version:                       storeCheckpointVersion,
		Store:                         "witness",
		Height:                        100,
		GtronHead:                     100,
		JavaHead:                      100,
		Network:                       "mainnet",
		GtronCanonicalTargetBlockHash: "0x1111",
		GtronHeadBlockHash:            "0x1111",
		JavaBlockIndexTargetHash:      "0x1111",
		JavaHeaderPropertyHash:        "0x1111",
		ReverseAccounts:               true,
		ReverseStores:                 true,
		StorageMode:                   "bucket",
		MaxDifferences:                100,
		MaxDifferencesPerStore:        100,
	}
	fp, err := meta.fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	cp := storeCheckpoint{
		Version:     storeCheckpointVersion,
		Fingerprint: fp,
		Meta:        meta,
		Height:      100,
		GtronHead:   100,
		JavaHead:    100,
		Result:      StoreResult{Name: "witness", Scope: "state", Present: true, Compared: 27, Equal: 27},
	}
	if err := saveStoreCheckpoint(dir, cp); err != nil {
		t.Fatal(err)
	}
	loaded, ok, err := loadStoreCheckpoint(dir, "witness", meta)
	if err != nil || !ok || loaded.Result.Equal != 27 {
		t.Fatalf("loadStoreCheckpoint = %+v, %t, %v", loaded, ok, err)
	}
	// Height mismatch must not reuse stale checkpoint.
	staleMeta := meta
	staleMeta.Height, staleMeta.GtronHead, staleMeta.JavaHead = 101, 101, 101
	if _, ok, err := loadStoreCheckpoint(dir, "witness", staleMeta); err != nil || ok {
		t.Fatalf("stale checkpoint should not match: ok=%t err=%v", ok, err)
	}
	c := &comparer{
		includeStores: normalizeStoreSet([]string{"properties,witness"}),
		excludeStores: normalizeStoreSet([]string{"witness"}),
	}
	if !c.storeSelected("properties") || c.storeSelected("witness") || c.storeSelected("account") {
		t.Fatalf("unexpected store selection behavior")
	}
}

var _ ethdb.KeyValueStore = (*OverlayKV)(nil)

func TestNormalizeJavaPropertyValueSerializedLong(t *testing.T) {
	// Exact 82-byte Java ObjectOutputStream serialized java.lang.Long(21600000)
	// observed in mainnet LiteFullNode properties/MAINTENANCE_TIME_INTERVAL.
	raw, err := hex.DecodeString("aced00057372000e6a6176612e6c616e672e4c6f6e673b8be490cc8f23df0200014a000576616c7565787200106a6176612e6c616e672e4e756d62657286ac951d0b94e08b02000078700000000001499700")
	if err != nil {
		t.Fatal(err)
	}
	got := normalizeJavaPropertyValue("maintenance_time_interval", raw)
	if len(got) != 8 {
		t.Fatalf("len=%d, want 8", len(got))
	}
	if v := binary.BigEndian.Uint64(got); v != 21600000 {
		t.Fatalf("value=%d, want 21600000", v)
	}
}

func TestCompareStorageRowsBucketedSkipsDeadSelfDestructOrphans(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	javaRows := rawdb.NewMemoryDatabase()
	javaContracts := rawdb.NewMemoryDatabase()

	liveOwner := tcommon.BytesToAddress(address(0x41))
	deadOwner := tcommon.BytesToAddress(address(0x42))
	liveMeta := &contractpb.SmartContract{ContractAddress: liveOwner.Bytes(), Version: 1}
	writeStorageContract(t, gtron, liveMeta)
	writeJavaProto(t, javaContracts, liveOwner.Bytes(), liveMeta)

	slot := tcommon.BytesToHash([]byte{1})
	liveKey := state.OptimizedStorageRowKey(liveOwner, slot, liveMeta)
	deadKey := state.LegacyStorageRowKey(deadOwner, slot, nil)
	val := bytes.Repeat([]byte{0xab}, 32)

	if err := javaRows.Put(liveKey, val); err != nil {
		t.Fatal(err)
	}
	// Java leaves dead SELFDESTRUCT storage-row behind without a contract row.
	if err := javaRows.Put(deadKey[:], val); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(gtron, liveOwner, 0, kvdomains.ContractStorage, liveKey, val); err != nil {
		t.Fatal(err)
	}
	// gtron also leaves physical gen=0 storage behind without StateAccountLatest.
	if err := rawdb.WriteStateKVLatest(gtron, deadOwner, 0, kvdomains.ContractStorage, deadKey[:], val); err != nil {
		t.Fatal(err)
	}

	c := &comparer{opts: Options{StorageMode: "bucket", MaxDifferences: 10, MaxDifferencesPerStore: 10}, report: new(Report)}
	if err := c.compareStorageRows(gtron, javaRows, javaContracts); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 1 || got.Equal != 1 || got.Skipped != 1 || got.Mismatches() != 0 {
		t.Fatalf("unexpected result: %+v", got)
	}
}

func TestReconstructHistoryBlockHashAtHeight(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	overlay := rawdb.NewMemoryDatabase()
	chainDB := rawdb.NewChainDB(base, rawdb.NoopAncient{})

	const targetHeight = uint64(9000)
	const baseHead = uint64(18000)
	// Seed target parent block (8999) for slot 8999%8191 = 808.
	slot := (targetHeight - 1) % tip2935ServeWindow
	parentBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(targetHeight - 1),
				Timestamp: 1_700_000_000_000,
			},
		},
	})
	wantHash := parentBlock.Hash()
	if err := rawdb.WriteBlock(base, parentBlock); err != nil {
		t.Fatal(err)
	}

	// Base chaindata has a stale TIP-2935 value from baseHead-1 (> targetHeight).
	var staleHash tcommon.Hash
	binary.BigEndian.PutUint64(staleHash[:8], baseHead-1)
	staleHash[31] = 0x99
	var slotWord tcommon.Hash
	binary.BigEndian.PutUint64(slotWord[24:], slot)
	optKey := state.OptimizedStorageRowKey(tip2935HistoryStorageAddress, slotWord, nil)
	if err := rawdb.WriteStateKVLatest(base, tip2935HistoryStorageAddress, 0, kvdomains.ContractStorage, optKey, staleHash[:]); err != nil {
		t.Fatal(err)
	}

	// Mark BlockHashHistoryInstalled and AllowOptimizeTvmStorageKey in base DP.
	dp := state.LoadDynamicProperties(base, nil)
	dp.SetBlockHashHistoryInstalled(true)
	dp.Set("allow_optimize_tvm_storage_key", 1)

	revertedView := NewOverlayKV(overlay, base)
	batch := overlay.NewBatch()
	if err := reconstructHistoryBlockHashAtHeight(overlayDirectWriter{batch: batch}, revertedView, chainDB, dp, targetHeight, func(string, ...any) {}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	batch.Close()

	got, ok, err := rawdb.ReadStateKVLatest(revertedView, tip2935HistoryStorageAddress, 0, kvdomains.ContractStorage, optKey)
	if err != nil || !ok {
		t.Fatalf("read reverted TIP-2935 slot: ok=%t err=%v", ok, err)
	}
	if !bytes.Equal(got, wantHash[:]) {
		t.Fatalf("reverted TIP-2935 slot = %x, want %x", got, wantHash[:])
	}
}

func appendLevelDBJournalRecord(dst []byte, payload []byte) []byte {
	const typ byte = 1 // Full
	c := crc32.Update(0, castagnoliTable, []byte{typ})
	c = crc32.Update(c, castagnoliTable, payload)
	masked := ((c >> 15) | (c << 17)) + 0xa282ead8
	var hdr [7]byte
	binary.LittleEndian.PutUint32(hdr[0:4], masked)
	binary.LittleEndian.PutUint16(hdr[4:6], uint16(len(payload)))
	hdr[6] = typ
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

func appendLevelDBWriteBatch(seq uint64, ops []struct {
	del bool
	k   string
	v   string
}) []byte {
	var b []byte
	var hdr [12]byte
	binary.LittleEndian.PutUint64(hdr[0:8], seq)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(ops)))
	b = append(b, hdr[:]...)
	var tmp [10]byte
	for _, op := range ops {
		if op.del {
			b = append(b, 0)
			n := binary.PutUvarint(tmp[:], uint64(len(op.k)))
			b = append(b, tmp[:n]...)
			b = append(b, op.k...)
		} else {
			b = append(b, 1)
			n := binary.PutUvarint(tmp[:], uint64(len(op.k)))
			b = append(b, tmp[:n]...)
			b = append(b, op.k...)
			n = binary.PutUvarint(tmp[:], uint64(len(op.v)))
			b = append(b, tmp[:n]...)
			b = append(b, op.v...)
		}
	}
	return b
}

func TestWrapJavaLevelDBWithWALRecovery(t *testing.T) {
	dir := t.TempDir()
	// Write CURRENT + MANIFEST-000001 with logNum=7, lastSeq=100.
	if err := os.WriteFile(filepath.Join(dir, "CURRENT"), []byte("MANIFEST-000001\n"), 0644); err != nil {
		t.Fatal(err)
	}
	var edit []byte
	var tmp [10]byte
	edit = append(edit, 2) // kLogNumber
	edit = append(edit, tmp[:binary.PutUvarint(tmp[:], 7)]...)
	edit = append(edit, 4) // kLastSequence
	edit = append(edit, tmp[:binary.PutUvarint(tmp[:], 100)]...)
	if err := os.WriteFile(filepath.Join(dir, "MANIFEST-000001"), appendLevelDBJournalRecord(nil, edit), 0644); err != nil {
		t.Fatal(err)
	}

	// Write 000007.log containing seq=50 (< lastSeq=100) and seq=105 (>= lastSeq).
	var wal []byte
	wal = appendLevelDBJournalRecord(wal, appendLevelDBWriteBatch(50, []struct {
		del bool
		k   string
		v   string
	}{
		{k: "a/k1", v: "new1"},
		{k: "a/k2", v: "v2"},
		{del: true, k: "a/k3"},
	}))
	wal = appendLevelDBJournalRecord(wal, appendLevelDBWriteBatch(105, []struct {
		del bool
		k   string
		v   string
	}{
		{k: "a/k1", v: "newer1"},
	}))
	if err := os.WriteFile(filepath.Join(dir, "000007.log"), wal, 0644); err != nil {
		t.Fatal(err)
	}

	base := rawdb.NewMemoryDatabase()
	_ = base.Put([]byte("a/k1"), []byte("old1"))
	_ = base.Put([]byte("a/k3"), []byte("old3"))
	_ = base.Put([]byte("a/k4"), []byte("base4"))
	_ = base.Put([]byte("b/k5"), []byte("other"))

	wrapped, recovered, err := wrapJavaLevelDBWithWALRecovery(dir, base)
	if err != nil {
		t.Fatal(err)
	}
	if recovered != 3 {
		t.Fatalf("recovered=%d, want 3", recovered)
	}
	if v, err := wrapped.Get([]byte("a/k1")); err != nil || string(v) != "newer1" {
		t.Fatalf("Get(a/k1) = %q, %v; want newer1", v, err)
	}
	if v, err := wrapped.Get([]byte("a/k2")); err != nil || string(v) != "v2" {
		t.Fatalf("Get(a/k2) = %q, %v; want v2", v, err)
	}
	if has, err := wrapped.Has([]byte("a/k3")); err != nil || has {
		t.Fatalf("Has(a/k3) = %v, %v; want false", has, err)
	}
	if v, err := wrapped.Get([]byte("a/k4")); err != nil || string(v) != "base4" {
		t.Fatalf("Get(a/k4) = %q, %v; want base4", v, err)
	}

	// Verify merged prefix iteration order and deletion suppression.
	it := wrapped.NewIterator([]byte("a/"), nil)
	defer it.Release()
	var gotKeys, gotVals []string
	for it.Next() {
		gotKeys = append(gotKeys, string(it.Key()))
		gotVals = append(gotVals, string(it.Value()))
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	wantKeys := []string{"a/k1", "a/k2", "a/k4"}
	wantVals := []string{"newer1", "v2", "base4"}
	if len(gotKeys) != len(wantKeys) {
		t.Fatalf("iter keys = %v, want %v", gotKeys, wantKeys)
	}
	for i := range wantKeys {
		if gotKeys[i] != wantKeys[i] || gotVals[i] != wantVals[i] {
			t.Fatalf("iter[%d] = (%q,%q), want (%q,%q)", i, gotKeys[i], gotVals[i], wantKeys[i], wantVals[i])
		}
	}
}

func TestCompareDelegationValueNormalizesVIAndAccountVote(t *testing.T) {
	// Java BigInteger positive sign byte 0x00 vs Go unsigned big.Int bytes.
	javaVI, _ := hex.DecodeString("0080d54b2f5fe74d74c8")
	gtronVI, _ := hex.DecodeString("80d54b2f5fe74d74c8")
	eq, _, err := compareDelegationValue([]byte("10000-addr-vi"), javaVI, gtronVI)
	if err != nil || !eq {
		t.Fatalf("vi compare = (%v, %v), want (true, nil)", eq, err)
	}
	// Java account-vote with AssetOptimized=true strips inline AssetV2.
	addr := address(0x99)
	javaAcc, err := proto.Marshal(&corepb.Account{Address: addr, Balance: 100, AssetOptimized: true})
	if err != nil {
		t.Fatal(err)
	}
	gtronAcc, err := proto.Marshal(&corepb.Account{Address: addr, Balance: 100, AssetOptimized: true, AssetV2: map[string]int64{"1005027": 42}})
	if err != nil {
		t.Fatal(err)
	}
	eq, detail, err := compareDelegationValue([]byte("10000-addr-account-vote"), javaAcc, gtronAcc)
	if err != nil || !eq {
		t.Fatalf("account-vote compare = (%v, %q, %v), want (true, '', nil)", eq, detail, err)
	}
}

func TestCompareAccountsStreamingMergeJoinParity(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	overlay := rawdb.NewMemoryDatabase()
	javaAccounts := rawdb.NewMemoryDatabase()

	disk := state.NewDatabase(rawdb.WrapKeyValueStore(base))
	sdb, err := state.New(tcommon.Hash{}, disk)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Complex account populating all 14 split domains (AssetOptimized=false).
	addr1 := tcommon.BytesToAddress(address(0x11))
	sdb.CreateAccount(addr1, corepb.AccountType_Normal)
	sdb.AddBalance(addr1, 123_456_789)
	sdb.SetTRC10BalanceByName(addr1, []byte("WIN"), 500)
	sdb.SetTRC10Balance(addr1, 1000161, 500)
	sdb.SetFreeAssetNetUsage(addr1, "WIN", 120)
	sdb.SetFreeAssetNetUsageV2(addr1, "1000161", 120)
	sdb.SetLatestAssetOperationTime(addr1, "WIN", 510000000)
	sdb.SetLatestAssetOperationTimeV2(addr1, "1000161", 510000000)
	sdb.SetVotes(addr1, []*corepb.Vote{
		{VoteAddress: address(0x91), VoteCount: 10},
		{VoteAddress: address(0x92), VoteCount: 25},
	})
	sdb.FreezeV1Bandwidth(addr1, 5_000_000, 1_700_000_000_000)
	sdb.FreezeV1TronPower(addr1, 2_000_000, 1_700_000_000_000)
	sdb.AddFreezeV2(addr1, corepb.ResourceCode_BANDWIDTH, 10_000_000)
	sdb.AddFreezeV2(addr1, corepb.ResourceCode_ENERGY, 20_000_000)
	sdb.AddUnfreezeV2(addr1, corepb.ResourceCode_ENERGY, 1_000_000, 1_710_000_000_000)
	sdb.AddFrozenSupply(addr1, []*corepb.Account_Frozen{
		{FrozenBalance: 1000, ExpireTime: 1_720_000_000_000},
	})
	sdb.SetEnergyUsage(addr1, 777)
	sdb.SetPermissions(addr1,
		&corepb.Permission{
			Type:           corepb.Permission_Owner,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: addr1.Bytes(), Weight: 1}},
		},
		&corepb.Permission{
			Type:           corepb.Permission_Witness,
			Id:             1,
			PermissionName: "witness",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: addr1.Bytes(), Weight: 1}},
		},
		[]*corepb.Permission{
			{
				Type:           corepb.Permission_Active,
				Id:             2,
				PermissionName: "active0",
				Threshold:      1,
				Operations:     bytes.Repeat([]byte{0xff}, 32),
				Keys:           []*corepb.Key{{Address: addr1.Bytes(), Weight: 1}},
			},
		},
	)

	// 2. AssetOptimized=true account where gtron holds TRC10 assets in KV while Java stripped them.
	addr2 := tcommon.BytesToAddress(address(0x22))
	sdb.CreateAccount(addr2, corepb.AccountType_Normal)
	sdb.AddBalance(addr2, 999)
	sdb.SetTRC10Balance(addr2, 1002000, 42_000)
	sdb.AddFreezeV2(addr2, corepb.ResourceCode_BANDWIDTH, 0)
	sdb.AddFreezeV2(addr2, corepb.ResourceCode_ENERGY, 0)

	// 3. Deleted + recreated account (generation=1) with stale gen=0 rows + ContractStorage row.
	addr3 := tcommon.BytesToAddress(address(0x33))
	sdb.CreateAccount(addr3, corepb.AccountType_Normal)
	sdb.AddBalance(addr3, 500)
	sdb.SetVotes(addr3, []*corepb.Vote{{VoteAddress: address(0x91), VoteCount: 5}})
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	sdb, err = state.New(root, disk)
	if err != nil {
		t.Fatal(err)
	}
	sdb.DeleteAccount(addr3)
	root, err = sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	sdb, err = state.New(root, disk)
	if err != nil {
		t.Fatal(err)
	}
	sdb.CreateAccount(addr3, corepb.AccountType_Contract)
	sdb.AddBalance(addr3, 888)

	// 4. Mismatched account (different balance).
	addr4 := tcommon.BytesToAddress(address(0x44))
	sdb.CreateAccount(addr4, corepb.AccountType_Normal)
	sdb.AddBalance(addr4, 100)

	// 5. gtron-only account (missing_java).
	addr5 := tcommon.BytesToAddress(address(0x55))
	sdb.CreateAccount(addr5, corepb.AccountType_Normal)
	sdb.AddBalance(addr5, 77)

	// 6. System account in gtron must be skipped in missing_java.
	sdb.CreateAccount(tcommon.SystemAccountAddress, corepb.AccountType_Normal)

	root, err = sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	// Inject stale gen=0 AccountVotesAux and active ContractStorage rows under addr3.
	if err := rawdb.WriteStateKVLatest(base, addr3, 0, kvdomains.AccountVotesAux, []byte{0, 0, 0, 0}, []byte{0xde, 0xad}); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(base, addr3, 1, kvdomains.ContractStorage, bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)); err != nil {
		t.Fatal(err)
	}

	// Read back canonical StateDB.GetAccount protos to verify 100% parity with streaming merge-join.
	verifySDB, err := state.New(root, disk)
	if err != nil {
		t.Fatal(err)
	}
	pb1 := proto.Clone(verifySDB.GetAccount(addr1).Proto()).(*corepb.Account)
	pb2Java := proto.Clone(verifySDB.GetAccount(addr2).Proto()).(*corepb.Account)
	pb2Java.AssetOptimized = true
	pb2Java.AssetV2 = nil
	pb3 := proto.Clone(verifySDB.GetAccount(addr3).Proto()).(*corepb.Account)
	pb4Java := proto.Clone(verifySDB.GetAccount(addr4).Proto()).(*corepb.Account)
	pb4Java.Balance = 200
	addr6 := tcommon.BytesToAddress(address(0x66))
	pb6Java := &corepb.Account{Address: addr6.Bytes(), Balance: 33}

	writeJavaProto(t, javaAccounts, addr1.Bytes(), pb1)
	writeJavaProto(t, javaAccounts, addr2.Bytes(), pb2Java)
	writeJavaProto(t, javaAccounts, addr3.Bytes(), pb3)
	writeJavaProto(t, javaAccounts, addr4.Bytes(), pb4Java)
	writeJavaProto(t, javaAccounts, addr6.Bytes(), pb6Java)

	view := NewOverlayKV(overlay, base)
	// Verify fast-path DecodeStateAccountCore + ApplyStateAccountSplitDomains
	// matches canonical StateDB.GetAccount directly (zero fallback on equal accounts).
	for idx, tc := range []struct {
		addr       tcommon.Address
		want       *corepb.Account
		skipAssets bool
	}{
		{addr1, pb1, false},
		{addr2, pb2Java, true},
		{addr3, pb3, false},
	} {
		rawEnv, ok, err := rawdb.ReadStateAccountLatest(view, tc.addr)
		if err != nil || !ok {
			t.Fatalf("case %d ReadStateAccountLatest: ok=%v err=%v", idx, ok, err)
		}
		gotPB, gen, err := state.DecodeStateAccountCore(tc.addr, rawEnv)
		if err != nil {
			t.Fatalf("case %d DecodeStateAccountCore: %v", idx, err)
		}
		var rows []state.StreamAccountKVRow
		idBytes := tc.addr.AccountID()
		it := rawdb.NewStateKVLatestOwnerPrefixIterator(view, idBytes[:])
		for it.Next() {
			id, kvGen, dom, lk, parsed := rawdb.ParseStateKVLatestKeyNoCopy(it.Key())
			if !parsed || id != idBytes || kvGen != gen {
				continue
			}
			if dom < kvdomains.AccountPermissionAux || dom > kvdomains.AccountTronPowerAux {
				continue
			}
			val, err := rawdb.DecodeStateKVLatestValueNoCopy(it.Value())
			if err != nil {
				t.Fatalf("case %d DecodeStateKVLatestValueNoCopy: %v", idx, err)
			}
			rows = append(rows, state.StreamAccountKVRow{Domain: dom, Key: append([]byte(nil), lk...), Value: append([]byte(nil), val...)})
		}
		it.Release()
		if err := state.ApplyStateAccountSplitDomains(gotPB, rows, tc.skipAssets); err != nil {
			t.Fatalf("case %d ApplyStateAccountSplitDomains: %v", idx, err)
		}
		wantClone := proto.Clone(tc.want).(*corepb.Account)
		normalizeAccountPairInPlace(wantClone, gotPB)
		if !proto.Equal(wantClone, gotPB) {
			t.Fatalf("case %d fast-path mismatch:\nwant=%v\ngot=%v", idx, wantClone, gotPB)
		}
	}

	c := &comparer{
		opts: Options{
			Workers:                4,
			ReverseAccounts:        true,
			MaxDifferences:         100,
			MaxDifferencesPerStore: 100,
		},
		report: new(Report),
	}
	if err := c.compareAccounts(view, javaAccounts); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 4 || got.Equal != 3 || got.Different != 1 || got.MissingGtron != 1 || got.MissingJava != 1 || got.Invalid != 0 {
		t.Fatalf("unexpected account merge-join result: %+v (diffs=%+v)", got, c.report.Differences)
	}
}

func TestCompareCodeReverseSkipsEmptyCodeHash(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	javaCode := rawdb.NewMemoryDatabase()

	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
	if err != nil {
		t.Fatal(err)
	}
	emptyContract := tcommon.BytesToAddress(address(0x71))
	sdb.CreateAccount(emptyContract, corepb.AccountType_Contract)
	sdb.SetCode(emptyContract, nil)
	nonEmptyContract := tcommon.BytesToAddress(address(0x72))
	sdb.CreateAccount(nonEmptyContract, corepb.AccountType_Contract)
	sdb.SetCode(nonEmptyContract, []byte{0x60, 0x00, 0x00})
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := javaCode.Put(nonEmptyContract.Bytes(), []byte{0x60, 0x00, 0x00}); err != nil {
		t.Fatal(err)
	}

	c := &comparer{
		opts: Options{
			Workers:                2,
			ReverseStores:          true,
			MaxDifferences:         10,
			MaxDifferencesPerStore: 10,
		},
		report: new(Report),
	}
	if err := c.compareCode(gtron, javaCode); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 1 || got.Equal != 1 || got.MissingJava != 0 || got.Mismatches() != 0 {
		t.Fatalf("unexpected code result: %+v (diffs=%+v)", got, c.report.Differences)
	}
}

func TestCompareAccountAssetsDetectsSpuriousGtronRowOnOptimizedAccount(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	javaAssets := rawdb.NewMemoryDatabase()
	javaAccounts := rawdb.NewMemoryDatabase()

	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
	if err != nil {
		t.Fatal(err)
	}
	owner := tcommon.BytesToAddress(address(0x81))
	sdb.CreateAccount(owner, corepb.AccountType_Normal)
	sdb.SetTRC10Balance(owner, 1000001, 500)
	sdb.SetTRC10Balance(owner, 1000002, 999) // extra gtron-only asset row on AssetOptimized java account

	unoptOwner := tcommon.BytesToAddress(address(0x82))
	sdb.CreateAccount(unoptOwner, corepb.AccountType_Normal)
	sdb.SetTRC10Balance(unoptOwner, 1000003, 777) // unoptimized java account keeps TRC10 inline in account store

	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	writeJavaProto(t, javaAccounts, owner.Bytes(), &corepb.Account{
		Address:        owner.Bytes(),
		AssetOptimized: true,
	})
	writeJavaProto(t, javaAccounts, unoptOwner.Bytes(), &corepb.Account{
		Address:        unoptOwner.Bytes(),
		AssetOptimized: false,
		AssetV2:        map[string]int64{"1000003": 777},
	})

	var val500 [8]byte
	binary.BigEndian.PutUint64(val500[:], 500)
	if err := javaAssets.Put(append(owner.Bytes(), []byte("1000001")...), val500[:]); err != nil {
		t.Fatal(err)
	}

	c := &comparer{
		opts: Options{
			Workers:                2,
			ReverseStores:          true,
			MaxDifferences:         10,
			MaxDifferencesPerStore: 10,
		},
		report: new(Report),
	}
	if err := c.compareAccountAssets(gtron, javaAssets, javaAccounts); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 1 || got.Equal != 1 || got.MissingJava != 1 {
		t.Fatalf("expected MissingJava=1 for extra gtron AccountAssetV2 row, got %+v (diffs=%+v)", got, c.report.Differences)
	}
}

func TestReconstructCycleRewardPendingBlock1GridInitCycleZero(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	chainDB := rawdb.NewChainDB(db, rawdb.NoopAncient{})
	wit := tcommon.BytesToAddress(address(0x11))

	// Genesis at timestamp 0 with change_delegation=1; block 1 only aligns
	// next_maintenance_time to 1798632000000 (interval=21600000, prevBoundary=1798610400000)
	// while skipping doMaintenance (current_cycle_number stays 0). Blocks 1..3
	// all contribute to cycle-0 pending rewards.
	timestamps := []int64{0, 1798615500000, 1798615503000, 1798615506000}
	var prevHash tcommon.Hash
	var targetBlock *types.Block
	for n, ts := range timestamps {
		var witnessBytes []byte
		if n > 0 {
			witnessBytes = wit.Bytes()
		}
		b := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(n),
					Timestamp:      ts,
					ParentHash:     prevHash.Bytes(),
					WitnessAddress: witnessBytes,
				},
			},
		})
		prevHash = b.Hash()
		if err := rawdb.WriteBlock(db, b); err != nil {
			t.Fatal(err)
		}
		if n == 3 {
			targetBlock = b
		}
	}

	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(db)))
	if err != nil {
		t.Fatal(err)
	}
	wCap := types.NewWitness(wit, "https://sr1")
	wCap.SetVoteCount(1000)
	wCap.SetIsJobs(true)
	if err := sdb.SetWitnessCapsule(wCap); err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteWitnessIndex([]tcommon.Address{wit}); err != nil {
		t.Fatal(err)
	}
	sdb.WriteCycleBrokerage(0, wit.Bytes(), 20)

	dp := state.NewDynamicProperties()
	dp.Set("change_delegation", 1)
	dp.Set("current_cycle_number", 0)
	dp.Set("maintenance_time_interval", 21_600_000)
	dp.Set("next_maintenance_time", 1_798_632_000_000)
	dp.Set("witness_pay_per_block", 16_000_000)
	dp.Set("witness_127_pay_per_block", 32_000_000)

	out := rawdb.NewMemoryDatabase()
	if err := reconstructCycleRewardPendingAtHeight(out, chainDB, sdb, dp, targetBlock, func(string, ...any) {}); err != nil {
		t.Fatalf("reconstructCycleRewardPendingAtHeight failed in cycle 0 after block-1 grid init: %v", err)
	}
	gotCycle, gotRewards, ok, err := rawdb.ReadCycleRewardPending(out)
	if err != nil || !ok || gotCycle != 0 {
		t.Fatalf("ReadCycleRewardPending = cycle=%d ok=%t err=%v, want cycle=0 ok=true", gotCycle, ok, err)
	}
	// Blocks 1, 2, and 3 (all 3 blocks in cycle 0): per block voter share at 20%
	// brokerage is 80% of (16_000_000 + 32_000_000) = 38_400_000 -> 115_200_000.
	if gotRewards[wit] != 115_200_000 {
		t.Fatalf("pending voter reward = %d, want 115200000", gotRewards[wit])
	}
}
