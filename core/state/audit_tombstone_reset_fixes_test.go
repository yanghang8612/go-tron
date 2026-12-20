package state

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestAuditFixes_DeferFoldClearedOnEarlyCommitError(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x81)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 100)

	// Arm single-shot deferFold without a commit scope on a non-layered store,
	// forcing an early commit error.
	sdb.SetDeferFold(true)
	if _, err := sdb.Commit(); err == nil {
		t.Fatal("expected standalone deferred fold without commit scope to fail")
	}
	if sdb.deferFold {
		t.Fatal("expected deferFold to be cleared even when Commit returns early error")
	}
	// Retry synchronously must succeed and fold normally.
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("sync retry commit failed: %v", err)
	}
	if root == (tcommon.Hash{}) {
		t.Fatal("expected non-zero root on synchronous retry after failed deferred commit")
	}
}

func TestAuditFixes_ShieldedBestCurrentMatchesClearedOnRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	snap := sdb.Snapshot()
	if err := sdb.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemShielded, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	// Mark currentMatches AFTER SetAccountKV (which clears shieldedBest) so the
	// test specifically exercises revertForState's checkShielded condition.
	sdb.MarkShieldedCurrentMatchesBest()
	if !sdb.shieldedBest.currentMatches || sdb.shieldedBest.valid {
		t.Fatalf("expected currentMatches=true valid=false, got %+v", sdb.shieldedBest)
	}
	sdb.RevertToSnapshot(snap)
	if sdb.shieldedBest.currentMatches {
		t.Fatal("expected shieldedBest.currentMatches to be cleared when shielded write is reverted")
	}
}

func TestAuditFixes_SelfDestructTxFinalizeDirtyRestoredOnRevert(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x82)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetCode(addr, []byte{0x60, 0x00})
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	sdb.SelfDestruct(addr)
	snap := sdb.Snapshot()
	sdb.FinalizeTransaction()
	if !sdb.stateObjects[addr].deleted {
		t.Fatal("expected FinalizeTransaction to delete self-destructed account")
	}
	sdb.RevertToSnapshot(snap)
	if obj := sdb.stateObjects[addr]; obj == nil || !obj.selfDestructed || obj.deleted {
		t.Fatalf("expected reverted object to have selfDestructed=true deleted=false, got %+v", obj)
	}
	if _, ok := sdb.txFinalizeDirty[addr]; !ok {
		t.Fatal("expected txFinalizeDirty membership to be restored on revert")
	}
	sdb.FinalizeTransaction()
	if !sdb.stateObjects[addr].deleted {
		t.Fatal("expected subsequent FinalizeTransaction to delete restored self-destructed account")
	}
}

func TestAuditFixes_ZeroStorageSlotFinalizedOnDirectCommit(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x83)
	slot := tcommon.BytesToHash([]byte{0x01})
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetState(addr, slot, tcommon.BytesToHash([]byte{0xaa}))
	sdb.FinalizeTransaction()
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Write zero to a non-existent slot and Commit directly without FinalizeTransaction.
	zeroKey := tcommon.BytesToHash([]byte{0x02})
	sdb.SetState(addr, zeroKey, tcommon.Hash{})
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	if len(sdb.txZeroStorageSlots) != 0 {
		t.Fatalf("expected txZeroStorageSlots cleared on Commit, got %d", len(sdb.txZeroStorageSlots))
	}
	if _, exists := sdb.GetStateWithExist(addr, zeroKey); exists {
		t.Fatal("expected zero storage slot to report exists=false after direct Commit")
	}
}

func TestAuditFixes_MiscCommitAndSnapshotResets(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x84)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetCode(addr, []byte{0x60, 0x00})
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// needContractMetaReconcile cleared on Commit.
	sdb.needContractMetaReconcile = true
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	if sdb.needContractMetaReconcile {
		t.Fatal("expected needContractMetaReconcile=false after Commit")
	}

	// balanceTraceSnapshots backing array cleared on RevertToSnapshot and resetJournal.
	rec := newBalanceTraceRecorder(1, nil, 0)
	sdb.balanceTrace = rec
	s0 := sdb.Snapshot()
	s1 := sdb.Snapshot()
	_ = s1
	if cap(sdb.balanceTraceSnapshots) < 2 {
		t.Fatalf("expected balanceTraceSnapshots cap>=2, got %d", cap(sdb.balanceTraceSnapshots))
	}
	sdb.RevertToSnapshot(s0)
	full := sdb.balanceTraceSnapshots[:cap(sdb.balanceTraceSnapshots)]
	if full[0].recorder != nil || full[1].recorder != nil {
		t.Fatal("expected balanceTraceSnapshots backing entries cleared on RevertToSnapshot")
	}
	_ = sdb.Snapshot()
	sdb.resetJournal()
	full = sdb.balanceTraceSnapshots[:cap(sdb.balanceTraceSnapshots)]
	if full[0].recorder != nil {
		t.Fatal("expected balanceTraceSnapshots backing entries cleared on resetJournal")
	}
}

func TestAuditFixes_KVResetPreservesPrevRoot(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x85)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.DeleteAccount(addr)
	wantRoot := tcommon.HexToHash("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	sdb.stateObjects[addr].accountKVRoot = wantRoot

	snap := sdb.Snapshot()
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.RevertToSnapshot(snap)
	if got := sdb.stateObjects[addr].accountKVRoot; got != wantRoot {
		t.Fatalf("reverted accountKVRoot = %s, want %s", got.Hex(), wantRoot.Hex())
	}
}

func TestAuditFixes_DeleteAccountKVOnCommittedTombstoneNoopInSinglePass(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := New(tcommon.Hash{}, NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x86)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	if err := sdb.SetAccountKV(addr, kvdomains.AccountAssetV2, []byte("1000001"), []byte{0, 0, 0, 0, 0, 0, 0, 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	sdb.DeleteAccount(addr)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: tcommon.HexToHash("0x02"), BeginTxNum: 10, EndTxNum: 11}
	cfg := DefaultStateDomainChangePublicationConfig()
	cfg.SinglePassCommit = true
	stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, cfg)
	if err != nil {
		t.Fatal(err)
	}
	m0 := stage.JournalMark()
	if err := sdb.DeleteAccountKV(addr, kvdomains.AccountAssetV2, []byte("1000001")); err != nil {
		t.Fatalf("DeleteAccountKV on clean tombstone: %v", err)
	}
	if err := stage.FlushOrdinal(m0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("SinglePassCommit after DeleteAccountKV on clean tombstone failed: %v", err)
	}
}

func TestAuditFixes_DeletedAccountScalarGettersAndVersionedHydration(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := New(tcommon.Hash{}, NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x87)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddBalance(addr, 500)
	sdb.SetAllowance(addr, 77)
	sdb.SetNetUsage(addr, 33)
	sdb.SetLatestWithdrawTime(addr, 111)
	sdb.SetLatestOperationTime(addr, 222)
	sdb.SetLatestConsumeTime(addr, 333)
	sdb.SetFreeNetUsage(addr, 44)
	sdb.SetLatestConsumeFreeTime(addr, 444)
	sdb.SetNetWindow(addr, 555, true)
	sdb.SetIsWitness(addr, true)
	sdb.SetAccountName(addr, "alice")
	sdb.SetAccountId(addr, "id-1")
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	sdb.DeleteAccount(addr)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	copied, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	execBase, err := sdb.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	for name, st := range map[string]*StateDB{"reused": sdb, "copy": copied, "execBase": execBase} {
		if got := st.GetBalance(addr); got != 0 {
			t.Fatalf("%s GetBalance(deleted) = %d, want 0", name, got)
		}
		if got := st.GetAllowance(addr); got != 0 {
			t.Fatalf("%s GetAllowance(deleted) = %d, want 0", name, got)
		}
		if got := st.GetNetUsage(addr); got != 0 {
			t.Fatalf("%s GetNetUsage(deleted) = %d, want 0", name, got)
		}
		if got := st.GetLatestWithdrawTime(addr); got != 0 {
			t.Fatalf("%s GetLatestWithdrawTime(deleted) = %d, want 0", name, got)
		}
		if got := st.GetLatestOperationTime(addr); got != 0 {
			t.Fatalf("%s GetLatestOperationTime(deleted) = %d, want 0", name, got)
		}
		if got := st.GetLatestConsumeTime(addr); got != 0 {
			t.Fatalf("%s GetLatestConsumeTime(deleted) = %d, want 0", name, got)
		}
		if got := st.GetFreeNetUsage(addr); got != 0 {
			t.Fatalf("%s GetFreeNetUsage(deleted) = %d, want 0", name, got)
		}
		if got := st.GetLatestConsumeFreeTime(addr); got != 0 {
			t.Fatalf("%s GetLatestConsumeFreeTime(deleted) = %d, want 0", name, got)
		}
		if raw, opt := st.GetNetWindow(addr); raw != 0 || opt {
			t.Fatalf("%s GetNetWindow(deleted) = (%d, %v), want (0, false)", name, raw, opt)
		}
		if err := st.SubBalance(addr, 1); err != ErrInsufficientBalance {
			t.Fatalf("%s SubBalance(deleted) err = %v, want ErrInsufficientBalance", name, err)
		}
		if st.IsWitness(addr) {
			t.Fatalf("%s IsWitness(deleted) = true, want false", name)
		}
		if got := st.GetAccountName(addr); got != "" {
			t.Fatalf("%s GetAccountName(deleted) = %q, want empty", name, got)
		}
		if got := st.GetAccountId(addr); got != "" {
			t.Fatalf("%s GetAccountId(deleted) = %q, want empty", name, got)
		}
		st.SetFreeAssetNetUsage(addr, "1000001", 9)
		st.SetFreeAssetNetUsageV2(addr, "1000001", 9)
		st.SetLatestAssetOperationTime(addr, "1000001", 9)
		st.SetLatestAssetOperationTimeV2(addr, "1000001", 9)
		st.AddAllowanceFinalReward(addr, 10)
		st.SetOldTronPower(addr, 10)
		if st.AccountExists(addr) {
			t.Fatalf("%s setters on deleted account unexpectedly recreated account", name)
		}
		if obj := st.stateObjects[addr]; obj != nil && obj.dirty {
			t.Fatalf("%s setters on deleted account dirtied tombstone", name)
		}
	}

	// Versioned reader supplying a live account over Copy()'s clean committed tombstone
	// must hydrate as live (matching CopyBlockExecutionBase).
	liveDB := ethrawdb.NewMemoryDatabase()
	liveSDB, err := New(tcommon.Hash{}, NewDatabase(liveDB))
	if err != nil {
		t.Fatal(err)
	}
	liveSDB.CreateAccount(addr, corepb.AccountType_Normal)
	liveSDB.AddBalance(addr, 999)
	if _, err := liveSDB.Commit(); err != nil {
		t.Fatal(err)
	}
	envBytes, ok, err := rawdb.ReadStateAccountLatest(liveDB, addr)
	if err != nil || !ok {
		t.Fatalf("read live envelope: ok=%v err=%v", ok, err)
	}
	liveReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 0, value: TransactionWriteValue{Exists: true, Value: envBytes}},
		},
	}
	copied.SetTransactionVersionedValueReader(liveReader, 1)
	if !copied.AccountExists(addr) {
		t.Fatal("expected Copy() with live versioned reader to observe AccountExists=true over clean tombstone")
	}
	if got := copied.GetBalance(addr); got != 999 {
		t.Fatalf("expected Copy() with live versioned reader GetBalance=999, got %d", got)
	}
	copied.SetTransactionVersionedValueReader(nil, 0)

	// Versioned reader overriding only generation on a clean committed tombstone,
	// followed by create+revert+unbind, must leave tombstone clean for SinglePassCommit.
	genReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
			{txIndex: 0, value: TransactionWriteValue{Exists: true, Value: rawdb.EncodeStateKVGenerationValue(2)}},
		},
	}
	sdb.SetTransactionVersionedValueReader(genReader, 1)
	snap := sdb.Snapshot()
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.RevertToSnapshot(snap)
	sdb.SetTransactionVersionedValueReader(nil, 0)
	if _, inDirty := sdb.dirtyObjects[addr]; inDirty {
		t.Fatal("expected clean tombstone absent from dirtyObjects after versioned generation override + revert + unbind")
	}
	if obj := sdb.stateObjects[addr]; obj != nil && obj.dirty {
		t.Fatal("expected clean tombstone dirty=false after versioned generation override + revert + unbind")
	}
	txRange := &rawdb.StateTxRange{BlockNum: 3, BlockHash: tcommon.HexToHash("0x03"), BeginTxNum: 12, EndTxNum: 13}
	cfg := DefaultStateDomainChangePublicationConfig()
	cfg.SinglePassCommit = true
	stage, err := sdb.BeginDomainChangeStageWithConfig(db, txRange, cfg)
	if err != nil {
		t.Fatal(err)
	}
	m0 := stage.JournalMark()
	if err := stage.FlushOrdinal(m0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatalf("SinglePassCommit after versioned generation override + revert + unbind failed: %v", err)
	}
}
