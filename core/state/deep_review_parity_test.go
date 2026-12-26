package state

import (
	"bytes"
	"encoding/binary"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func newTestStateDBOnDisk(t testing.TB) (ethdb.Database, *StateDB) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb, err := New(tcommon.Hash(ethtypes.EmptyRootHash), NewDatabase(diskdb))
	if err != nil {
		t.Fatal(err)
	}
	return diskdb, sdb
}

func TestSTOR_CRIT_01_TRC10PointCacheClearedAcrossDeleteAccount(t *testing.T) {
	diskdb, sdb := newTestStateDBOnDisk(t)
	contractAddr := testAddr(0x11)
	beneficiary := testAddr(0x12)
	const tokenID = int64(1000001)
	const initialAmount = int64(500)

	sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	sdb.CreateAccount(beneficiary, corepb.AccountType_Normal)
	sdb.SetTRC10Balance(contractAddr, tokenID, initialAmount)
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("commit block 1: %v", err)
	}

	// Block 2 Tx 1: populate trc10Point cache, then SELFDESTRUCT + DeleteAccount.
	sdb2, err := New(tcommon.Hash(ethtypes.EmptyRootHash), NewDatabase(diskdb))
	if err != nil {
		t.Fatal(err)
	}
	if got := sdb2.GetTRC10Balance(contractAddr, tokenID); got != initialAmount {
		t.Fatalf("pre-suicide TRC10 balance = %d, want %d", got, initialAmount)
	}
	sdb2.TransferAllTRC10Balance(contractAddr, beneficiary)
	sdb2.DeleteAccount(contractAddr)

	// Block 2 Tx 2: credit the exact same amount X=500 to contractAddr.
	// Previously setAccountAuxValue reused generation 0's trc10Point=500 and
	// short-circuited on bytes.Equal(prev, next), burning 500 tokens!
	sdb2.AddTRC10Balance(contractAddr, tokenID, initialAmount)
	if got := sdb2.GetTRC10Balance(contractAddr, tokenID); got != initialAmount {
		t.Fatalf("post-recreation TRC10 balance = %d, want %d (must not burn equal credit)", got, initialAmount)
	}
	if _, err := sdb2.Commit(); err != nil {
		t.Fatalf("commit block 2 (equal credit): %v", err)
	}

	reopened, err := New(tcommon.Hash(ethtypes.EmptyRootHash), NewDatabase(diskdb))
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.GetTRC10Balance(contractAddr, tokenID); got != initialAmount {
		t.Fatalf("durable post-recreation TRC10 balance = %d, want %d", got, initialAmount)
	}
}

func TestSTOR_CRIT_02_RetainedTombstoneGuardsAndNoResurrection(t *testing.T) {
	f := newHistoryFixture(t)
	dead := testAddr(0x21)
	owner := testAddr(0x22)
	witness := testAddr(0x23)

	f.applyBlock(tcommon.Hash{1}, func(sdb *StateDB) {
		sdb.CreateAccount(dead, corepb.AccountType_Contract)
		sdb.CreateAccount(owner, corepb.AccountType_Normal)
		sdb.AddFreezeV2(dead, corepb.ResourceCode_ENERGY, 10_000_000)
		sdb.FreezeV1Bandwidth(dead, 5_000_000, 999_999)
		sdb.SetVotes(dead, []*corepb.Vote{{VoteAddress: witness.Bytes(), VoteCount: 15}})
		sdb.FreezeV1DelegatedBandwidth(owner, dead, 3_000_000)
		sdb.FreezeV1DelegatedEnergy(owner, dead, 4_000_000)
		sdb.SetState(dead, tcommon.BytesToHash([]byte{1}), tcommon.BytesToHash([]byte{0xaa}))
	})

	// Block 2: populate split caches on dead, then DeleteAccount and verify
	// intra-block getters/mutators observe dead state and do not resurrect it.
	f.applyBlock(tcommon.Hash{2}, func(sdb *StateDB) {
		_ = sdb.GetVotes(dead)
		_ = sdb.GetFrozenV2Amount(dead, corepb.ResourceCode_ENERGY)
		_ = sdb.GetAllTronPower(dead)
		_ = sdb.GetLegacyTronPower(dead)
		sdb.DeleteAccount(dead)

		if got := len(sdb.GetVotes(dead)); got != 0 {
			t.Fatalf("intra-block GetVotes on tombstone = %d, want 0", got)
		}
		if got := sdb.GetFrozenV2Amount(dead, corepb.ResourceCode_ENERGY); got != 0 {
			t.Fatalf("intra-block GetFrozenV2Amount on tombstone = %d, want 0", got)
		}
		if got := sdb.GetAllTronPower(dead); got != 0 {
			t.Fatalf("intra-block GetAllTronPower on tombstone = %d, want 0", got)
		}
		if got := sdb.GetLegacyTronPower(dead); got != 0 {
			t.Fatalf("intra-block GetLegacyTronPower on tombstone = %d, want 0", got)
		}
		if v, ok := sdb.GetStateWithExist(dead, tcommon.BytesToHash([]byte{1})); ok || v != (tcommon.Hash{}) {
			t.Fatalf("intra-block GetStateWithExist on tombstone = (%x, %v), want (0, false)", v, ok)
		}
		sdb.UnfreezeV1DelegatedEnergy(owner, dead, 2_000_000)
		if sdb.AccountExists(dead) {
			t.Fatalf("UnfreezeV1DelegatedEnergy resurrected deleted account intra-block")
		}
	})

	// Block 3 on the same warm StateDB (retained committed tombstone):
	f.applyBlock(tcommon.Hash{3}, func(sdb *StateDB) {
		sdb.UnfreezeV1DelegatedBandwidth(owner, dead, 3_000_000)
		sdb.UnfreezeV1DelegatedEnergy(owner, dead, 2_000_000)
		sdb.MarkJavaAccountStorePut(dead)
		if sdb.AccountExists(dead) {
			t.Fatalf("dead account resurrected in block 3")
		}
		if got := len(sdb.GetVotes(dead)); got != 0 {
			t.Fatalf("block 3 GetVotes on retained tombstone = %d, want 0", got)
		}
	})
}

func TestSH_HIGH_01_AddResourceWeightJournaledUnclampedAndExactRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	dp := NewDynamicProperties()
	dp.SetAllowNewReward(true)
	dp.SetTotalEnergyWeight(2)

	snap := sdb.Snapshot()
	sdb.AddResourceWeightJournaled(dp, corepb.ResourceCode_ENERGY, -5)
	if got := dp.TotalEnergyWeight(); got != -3 {
		t.Fatalf("TVM resource weight = %d, want unclamped -3 matching RepositoryImpl.java", got)
	}
	sdb.RevertToSnapshot(snap)
	if got := dp.TotalEnergyWeight(); got != 2 {
		t.Fatalf("reverted TVM resource weight = %d, want exact 2", got)
	}
}

func TestSH_HIGH_03_LazyDynamicPropertiesSetAndRevert(t *testing.T) {
	diskdb, sysState := newTestStateDBOnDisk(t)
	var eight [8]byte
	binary.BigEndian.PutUint64(eight[:], 1)
	if err := sysState.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("allow_pbft"), eight[:]); err != nil {
		t.Fatalf("seed allow_pbft: %v", err)
	}
	if _, err := sysState.Commit(); err != nil {
		t.Fatalf("commit seed: %v", err)
	}

	readState, err := New(tcommon.Hash(ethtypes.EmptyRootHash), NewDatabase(diskdb))
	if err != nil {
		t.Fatal(err)
	}
	dp, err := LoadTVMExecutionDynamicPropertiesStrict(diskdb, readState)
	if err != nil {
		t.Fatalf("LoadTVMExecutionDynamicPropertiesStrict: %v", err)
	}
	// allow_pbft is not in tvmExecutionDPKeys; Set inside a snapshot must load
	// durable 1 before journaling so RevertToSnapshot restores 1 (not genesis 0).
	snap := dp.Snapshot()
	dp.Set("allow_pbft", 0)
	if v, _ := dp.Get("allow_pbft"); v != 0 {
		t.Fatalf("after Set(0) got %d, want 0", v)
	}
	dp.RevertToSnapshot(snap)
	if v, _ := dp.Get("allow_pbft"); v != 1 {
		t.Fatalf("after RevertToSnapshot got %d, want durable 1", v)
	}
}

func TestSH_HIGH_05_06_HistoryDeadContractAndSameTxGenerationBoundary(t *testing.T) {
	f := newHistoryFixture(t)
	addr := testAddr(0x31)

	// Block 1: deploy contract with metadata and key "k"="v0".
	f.applyBlock(tcommon.Hash{1}, func(sdb *StateDB) {
		sdb.CreateAccount(addr, corepb.AccountType_Contract)
		sdb.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DeadOrReset"})
		if err := sdb.SetAccountKV(addr, kvdomains.ContractStorage, []byte("k"), []byte("v0")); err != nil {
			t.Fatalf("set v0: %v", err)
		}
	})

	// Block 2 with 2 transactions:
	// - Tx 0 (txNum = begin+1): update "k" -> "v1" in generation 0.
	// - Tx 1 (txNum = begin+2): ResetAccountKV (bumping generation 0 -> 1).
	f.head++
	begin, end, err := rawdb.NextStateTxRange(f.endTxNum, 2)
	if err != nil {
		t.Fatalf("NextStateTxRange: %v", err)
	}
	f.endTxNum = end
	if err := rawdb.WriteStateTxRange(f.disk, f.head, tcommon.Hash{2}, begin, end); err != nil {
		t.Fatalf("WriteStateTxRange: %v", err)
	}
	f.state.BeginDomainChangeJournalCapture(f.disk, f.head, tcommon.Hash{2}, begin, end)
	mark0 := f.state.DomainChangeJournalMark()
	if err := f.state.SetAccountKV(addr, kvdomains.ContractStorage, []byte("k"), []byte("v1")); err != nil {
		t.Fatalf("set v1: %v", err)
	}
	tx0Num := begin + 1
	if err := f.state.FlushDomainChangesSince(mark0, tx0Num); err != nil {
		t.Fatalf("flush tx0: %v", err)
	}
	mark1 := f.state.DomainChangeJournalMark()
	if err := f.state.ResetAccountKV(addr); err != nil {
		t.Fatalf("ResetAccountKV: %v", err)
	}
	tx1Num := begin + 2
	if err := f.state.FlushDomainChangesSince(mark1, tx1Num); err != nil {
		t.Fatalf("flush tx1: %v", err)
	}
	if _, err := f.state.Commit(); err != nil {
		t.Fatalf("commit block 2: %v", err)
	}

	// Reconstruct "k" as of tx0Num (between V0->V1 and ResetAccountKV at tx1Num): must be "v1"!
	got, exists, err := rawdb.ReadStateAccountKVAsOfTxNum(f.disk, addr, kvdomains.ContractStorage, []byte("k"), tx0Num, end)
	if err != nil {
		t.Fatalf("ReadStateAccountKVAsOfTxNum: %v", err)
	}
	if !exists || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("ReadStateAccountKVAsOfTxNum(tx0Num) = (%q, %v), want (\"v1\", true)", got, exists)
	}

	// Block 3: DeleteAccount(addr). ContractAt(addr, 3) must be nil, while ContractAt(addr, 1) exists.
	f.applyBlock(tcommon.Hash{3}, func(sdb *StateDB) {
		sdb.DeleteAccount(addr)
	})

	reader := f.reader()
	if meta, err := reader.ContractAt(addr, 3); err != nil || meta != nil {
		t.Fatalf("ContractAt after DeleteAccount = (%v, %v), want (nil, nil)", meta, err)
	}
	if meta, err := reader.ContractAt(addr, 1); err != nil || meta == nil || meta.Name != "DeadOrReset" {
		t.Fatalf("ContractAt at block 1 = (%v, %v), want DeadOrReset", meta, err)
	}
}

func TestCP_M09_IsGenesisWitnessRecordsStickyDecodeError(t *testing.T) {
	diskdb, sdb := newTestStateDBOnDisk(t)
	gw := testAddr(0x41)
	rawdb.WriteGenesisWitnesses(diskdb, []rawdb.GenesisWitness{{Address: gw, VoteCount: 100}})
	raw, err := diskdb.Get([]byte("GenesisWitnesses"))
	if err != nil {
		t.Fatal(err)
	}
	if err := diskdb.Put([]byte("GenesisWitnesses"), append(append([]byte(nil), raw...), 0xee)); err != nil {
		t.Fatal(err)
	}
	if sdb.IsGenesisWitness(diskdb, gw) {
		t.Fatal("expected IsGenesisWitness to return false on corrupt GenesisWitnesses payload")
	}
	if sdb.Error() == nil {
		t.Fatal("expected StateDB.Error() to capture corrupt GenesisWitnesses decode failure")
	}
}
