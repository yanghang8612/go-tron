package state

import (
	"bytes"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestV1AuditF19_CopiedStorageSlotIndexPreservedAndPurgedOnDelete(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	defer disk.Close()
	db := NewDatabase(disk)

	addr := common.BytesToAddress([]byte("v1-audit-f19-slot"))
	slot1 := common.BytesToHash([]byte{0x11})
	val1 := common.BytesToHash([]byte{0x22})
	b1Hash := common.Hash{0x01}
	b2Hash := common.Hash{0x02}

	s1, err := New(common.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slot1, val1)
	if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
		t.Fatal(err)
	}
	sk := flushedStorageSlotKey{addr: addr, gen: 0, slot: slot1}
	wantRowKey, okOrig := s2.changeSet.getFlushedStorageSlot(sk)
	if !okOrig {
		t.Fatal("expected flushedStorageSlots populated on source")
	}

	cp, err := s2.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if cp.copiedPublished == nil || len(cp.copiedPublished.storageSlots) != 1 {
		t.Fatalf("expected 1 copied storageSlot index entry, got %+v", cp.copiedPublished)
	}
	if gotRow, okCP := cp.effectiveFlushedStorageSlot(nil, sk); !okCP || gotRow != wantRowKey {
		t.Fatalf("copied effectiveFlushedStorageSlot=(%s,%v), want (%s,true)", gotRow.Hex(), okCP, wantRowKey.Hex())
	}

	cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)
	mTx2 := cp.DomainChangeJournalMark()
	cp.DeleteAccount(addr)
	spy2 := &spyDomainChangePublisher{}
	if err := cp.publishDomainChangesSince(spy2, mTx2, 3); err != nil {
		t.Fatal(err)
	}
	sawSlotInv := false
	for _, ch := range spy2.changes {
		if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Generation == 0 &&
			ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, wantRowKey[:]) {
			if !ch.PrevExists || !bytes.Equal(ch.Prev, val1[:]) || ch.NextExists {
				t.Fatalf("storage row inverse=(%x,%v)->(%x,%v), want val1->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
			sawSlotInv = true
		}
	}
	if !sawSlotInv {
		t.Fatalf("copied DeleteAccount missing storage row inverse in %+v", spy2.changes)
	}
	if _, okAfter := cp.effectiveFlushedStorageSlot(nil, sk); okAfter {
		t.Fatal("expected effectiveFlushedStorageSlot masked after DeleteAccount")
	}
	if cp.copiedPublished == nil || len(cp.copiedPublished.storageSlots) != 1 {
		t.Fatalf("immutable copiedPublished.storageSlots must remain intact across DeleteAccount, got %+v", cp.copiedPublished)
	}
}

func TestV1AuditF19_DynamicPropertiesSnapshotChangedBeforeNestedCommit(t *testing.T) {
	dp := NewDynamicProperties()
	blockSnapshot := dp.Snapshot()
	firstTx := dp.Snapshot()
	if dp.SnapshotChanged(firstTx) {
		t.Fatal("fresh transaction snapshot reported a change")
	}
	dp.SetPublicNetUsage(1)
	if !dp.SnapshotChanged(firstTx) {
		t.Fatal("transaction dynamic-property write was not observed")
	}
	dp.CommitSnapshot(firstTx)

	secondTx := dp.Snapshot()
	dp.SetPublicNetUsage(2)
	if !dp.SnapshotChanged(secondTx) {
		t.Fatal("repeated key write in a later transaction was not observed")
	}
	dp.CommitSnapshot(secondTx)
	dp.RevertToSnapshot(blockSnapshot)
	if got := dp.PublicNetUsage(); got != 0 {
		t.Fatalf("public net usage after outer rollback = %d, want 0", got)
	}
}

func TestV1AuditF19_SettlementMutationsRetainSnapshotRollback(t *testing.T) {
	s := newTestStateDB(t)
	blackhole := testAddr(0x3a)
	s.CreateAccount(blackhole, corepb.AccountType_Normal)
	s.AddBalance(blackhole, 100)
	dp := NewDynamicProperties()

	stateSnapshot := s.Snapshot()
	dynamicSnapshot := dp.Snapshot()
	s.AddSettlementBalance(blackhole, 9)
	dp.AddTransactionFeePool(11)
	dp.AddTotalTransactionCost(13)
	if got := s.GetBalance(blackhole); got != 109 {
		t.Fatalf("settlement balance = %d, want 109", got)
	}
	if got := dp.TransactionFeePool(); got != 11 {
		t.Fatalf("fee pool = %d, want 11", got)
	}
	if got := dp.TotalTransactionCost(); got != 13 {
		t.Fatalf("transaction cost = %d, want 13", got)
	}

	s.RevertToSnapshot(stateSnapshot)
	dp.RevertToSnapshot(dynamicSnapshot)
	if got := s.GetBalance(blackhole); got != 100 {
		t.Fatalf("balance after rollback = %d, want 100", got)
	}
	if got := dp.TransactionFeePool(); got != 0 {
		t.Fatalf("fee pool after rollback = %d, want 0", got)
	}
	if got := dp.TotalTransactionCost(); got != 0 {
		t.Fatalf("transaction cost after rollback = %d, want 0", got)
	}
}

func TestV1AuditF19_CopyOwnsBlockStartLatestBytes(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	defer disk.Close()
	db := NewDatabase(disk)
	s, err := New(common.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	addr := testAddr(0x5b)
	s.CreateAccount(addr, corepb.AccountType_Normal)
	s.AddBalance(addr, 500)
	root, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: common.Hash{1}, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	live, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	live.AddBalance(addr, 250)
	origObj := live.stateObjects[addr]
	if origObj == nil || !origObj.blockStartLatestLoaded || len(origObj.blockStartLatest) == 0 {
		t.Fatalf("expected live dirty object with blockStartLatest, got %+v", origObj)
	}
	origBytes := bytes.Clone(origObj.blockStartLatest)

	for _, name := range []string{"Copy", "CopyBlockExecutionBase"} {
		t.Run(name, func(t *testing.T) {
			var cp *StateDB
			var err error
			if name == "Copy" {
				cp, err = live.Copy()
			} else {
				cp, err = live.CopyBlockExecutionBase()
			}
			if err != nil {
				t.Fatal(err)
			}
			cpObj := cp.stateObjects[addr]
			if cpObj == nil || !cpObj.blockStartLatestLoaded || !bytes.Equal(cpObj.blockStartLatest, origBytes) {
				t.Fatalf("%s did not preserve blockStartLatest bytes", name)
			}
			cpObj.blockStartLatest[0] ^= 0xff
			if !bytes.Equal(origObj.blockStartLatest, origBytes) {
				t.Fatalf("mutating %s blockStartLatest corrupted source bytes", name)
			}
		})
	}
}
