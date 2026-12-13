package state

import (
	"bytes"
	"encoding/binary"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// Round-2 Defect #1 (STATE-05): Direct SetState over durable 48B (including
// explicit-zero and same-block preserveLegacy 48B) must survive GetStateStrict,
// Commit, fresh Database reopen, and MuHash rebuild.
func TestSetStateReconciles48ByteOptimizedRowsAcrossCommitAndReopen(t *testing.T) {
	addr := testAddr(0xb1)
	slot := tcommon.Hash{31: 0x01}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	meta := &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		TrxHash:         bytes.Repeat([]byte{0x21}, 32),
		Version:         1,
	}

	t.Run("durable_48B_then_SetState_commit_and_fresh_DB_reopen", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db1 := NewDatabase(disk)
		t.Cleanup(func() { _ = db1.Close() })
		s1, err := New(tcommon.Hash{}, db1)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if _, _, _, err := store.Read(s1, addr, slot); err != nil {
			t.Fatal(err)
		}
		if err := store.Write(s1, addr, slot, vA); err != nil {
			t.Fatal(err)
		}
		root1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		// Reopen with a brand-new Database simulating process restart.
		db2 := NewDatabase(disk)
		t.Cleanup(func() { _ = db2.Close() })
		s2, err := New(root1, db2)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != vA {
			t.Fatalf("pre-SetState GetStateStrict=%x err=%v, want %x", got, err, vA)
		}
		s2.SetState(addr, slot, vB)
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != vB {
			t.Fatalf("in-block GetStateStrict=%x err=%v, want %x", got, err, vB)
		}
		root2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s3, err := New(root2, db2)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := s3.GetStateStrict(addr, slot); err != nil || got != vB {
			t.Fatalf("post-commit reopen GetStateStrict=%x err=%v, want %x", got, err, vB)
		}
		rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
		if err != nil || rebuilt != root2 {
			t.Fatalf("MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, root2.Hex())
		}
	})

	t.Run("same_block_48B_preserveLegacy_then_SetState_and_revert", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, meta)
		// Seed BOTH durable legacy=vB and durable 48B=v0 so a pricing Read in
		// block 2 observes the 48B row and caches preserveLegacy=true.
		v0 := tcommon.Hash{31: 0x09}
		legacyKey := LegacyStorageRowKey(addr, slot, meta)
		optKey := OptimizedStorageRowKey(addr, slot, meta)
		if err := s.SetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:], vB[:]); err != nil {
			t.Fatal(err)
		}
		if err := s.SetAccountKV(addr, kvdomains.ContractStorage, optKey[:], v0[:]); err != nil {
			t.Fatal(err)
		}
		root1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		// Pricing Read hits durable 48B -> sets preserveLegacy=true; Write updates
		// ONLY 48B=vA while leaving durable legacy=vB intact.
		store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if got, exists, alias, err := store.Read(s2, addr, slot); err != nil || !exists || alias || got != v0 {
			t.Fatalf("pricing Read=(%x,%v,%v,%v), want (%x,true,false,nil)", got, exists, alias, err, v0)
		}
		if err := store.Write(s2, addr, slot, vA); err != nil {
			t.Fatal(err)
		}
		if rawLeg, okLeg, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:]); err != nil || !okLeg || !bytes.Equal(rawLeg, vB[:]) {
			t.Fatalf("preserveLegacy=true should keep legacy=vB intact: got (%x,%v,%v)", rawLeg, okLeg, err)
		}
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != vA {
			t.Fatalf("after 48B write GetStateStrict=%x err=%v, want %x", got, err, vA)
		}
		snap := s2.Snapshot()
		// Now SetState back to vB (same as durable legacy vB!) must delete dirty 48B=vA.
		s2.SetState(addr, slot, vB)
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != vB {
			t.Fatalf("after SetState(vB) GetStateStrict=%x err=%v, want %x", got, err, vB)
		}
		// Revert must restore 48B=vA.
		s2.RevertToSnapshot(snap)
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != vA {
			t.Fatalf("after revert GetStateStrict=%x err=%v, want %x", got, err, vA)
		}
		// Re-apply SetState(vB) and commit -> reopen must return vB!
		s2.SetState(addr, slot, vB)
		root2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s3, err := New(root2, db)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := s3.GetStateStrict(addr, slot); err != nil || got != vB {
			t.Fatalf("reopen after same-block SetState=%x err=%v, want %x", got, err, vB)
		}
	})

	t.Run("durable_48B_explicit_zero_shadowing_legacy_then_SetState", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, meta)
		s.SetState(addr, slot, vA)
		root1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		// Write explicit 48B zero over durable legacy vA.
		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		optKey := OptimizedStorageRowKey(addr, slot, meta)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optKey, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
		root2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}

		// Reopen, SetState(slot, vA) (same as durable legacy vA!), commit, reopen -> must be vA!
		s3, err := New(root2, db)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := s3.GetStateStrict(addr, slot); err != nil || got != (tcommon.Hash{}) {
			t.Fatalf("explicit 48B zero GetStateStrict=%x err=%v, want 0", got, err)
		}
		s3.SetState(addr, slot, vA)
		root3, err := s3.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s4, err := New(root3, db)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := s4.GetStateStrict(addr, slot); err != nil || got != vA {
			t.Fatalf("reopen after SetState over explicit 48B zero=%x err=%v, want %x", got, err, vA)
		}
	})
}

// Round-2 Defect #2 (STATE-05 / STATE-07): TVMStorage.Read must resolve
// obj.dirtyStorage BEFORE Proposal 99 migration, invalidate cached slot reads on
// external overlay mutations, and ReplaceContractStorageForOverride must work
// even when overriding with the same value as a durable 48B row.
func TestTVMStorageReadDirtyStorageProtectionAndOverrideSameValue(t *testing.T) {
	addr := testAddr(0xb2)
	slot := tcommon.Hash{31: 0x02}
	slotOther := tcommon.Hash{31: 0x03}
	vA := tcommon.Hash{31: 0x11}
	vB := tcommon.Hash{31: 0x22}
	vC := tcommon.Hash{31: 0x33}
	meta := &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		TrxHash:         bytes.Repeat([]byte{0x22}, 32),
		Version:         1,
	}

	t.Run("Prop99_read_after_SetState_does_not_destroy_newer_write", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		s1.SetState(addr, slot, vA)
		root1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.SetState(addr, slot, vB)
		store := &TVMStorage{Optimize: true, ProtectLegacyReads: false}
		got, exists, alias, err := store.Read(s2, addr, slot)
		if err != nil || alias || !exists || got != vB {
			t.Fatalf("Prop99 Read after SetState = (%x, exists=%v, alias=%v, err=%v), want (%x, true)", got, exists, alias, err, vB)
		}
		root2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s3, err := New(root2, db)
		if err != nil {
			t.Fatal(err)
		}
		if got3, err := s3.GetStateStrict(addr, slot); err != nil || got3 != vB {
			t.Fatalf("post-commit GetStateStrict=%x err=%v, want %x (Prop99 read destroyed B!)", got3, err, vB)
		}
		rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
		if err != nil || rebuilt != root2 {
			t.Fatalf("MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, root2.Hex())
		}
	})

	t.Run("TVMStorage_cache_invalidates_on_external_SetState_and_revert", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, meta)
		s.SetState(addr, slot, vA)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if got, exists, _, err := store.Read(s2, addr, slot); err != nil || !exists || got != vA {
			t.Fatalf("initial Read=%x/%v err=%v, want %x", got, exists, err, vA)
		}
		snap := s2.Snapshot()
		s2.SetState(addr, slot, vB)
		if got, exists, _, err := store.Read(s2, addr, slot); err != nil || !exists || got != vB {
			t.Fatalf("post-SetState Read=%x/%v err=%v, want %x", got, exists, err, vB)
		}
		s2.RevertToSnapshot(snap)
		if got, exists, _, err := store.Read(s2, addr, slot); err != nil || !exists || got != vA {
			t.Fatalf("post-revert Read=%x/%v err=%v, want %x", got, exists, err, vA)
		}
		if err := store.Write(s2, addr, slot, vC); err != nil {
			t.Fatal(err)
		}
		if got, exists, _, err := store.Read(s2, addr, slot); err != nil || !exists || got != vC {
			t.Fatalf("post-Write Read=%x/%v err=%v, want %x", got, exists, err, vC)
		}
	})

	t.Run("ReplaceContractStorageForOverride_same_value_as_durable_48B", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		seedStore := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if err := seedStore.Write(s1, addr, slot, vA); err != nil {
			t.Fatal(err)
		}
		if err := seedStore.Write(s1, addr, slotOther, vB); err != nil {
			t.Fatal(err)
		}
		root1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		// Override with ONLY slot=vA (same bytes as durable 48B row!).
		s2.ReplaceContractStorageForOverride(addr, map[tcommon.Hash]tcommon.Hash{slot: vA}, true)
		readStore := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if got, exists, _, err := readStore.Read(s2, addr, slot); err != nil || !exists || got != vA {
			t.Fatalf("override TVMStorage.Read(slot)=%x/%v err=%v, want (%x, true)", got, exists, err, vA)
		}
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != vA {
			t.Fatalf("override GetStateStrict(slot)=%x err=%v, want %x", got, err, vA)
		}
		if got := s2.GetState(addr, slot); got != vA {
			t.Fatalf("override GetState(slot)=%x, want %x", got, vA)
		}
		if got, exists, _, err := readStore.Read(s2, addr, slotOther); err != nil || exists || got != (tcommon.Hash{}) {
			t.Fatalf("cleared slotOther=%x/%v err=%v, want (0, false)", got, exists, err)
		}
	})
}

// Round-2 Defect #3 (STATE-05): Generic SetAccountKV / DeleteAccountKV on
// ContractStorage (32B & 48B) must reconcile obj.dirtyStorage so Commit does
// not replay stale logical writes over newer physical KV mutations.
func TestGenericContractStorageKVReconcilesDirtyStorage(t *testing.T) {
	addr := testAddr(0xb3)
	slot1 := tcommon.Hash{31: 0x01}
	slot2 := tcommon.Hash{31: 0x02}
	slot3 := tcommon.Hash{31: 0x03}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	meta := &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		TrxHash:         bytes.Repeat([]byte{0x23}, 32),
		Version:         1,
	}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, meta)
	s.SetState(addr, slot1, vB)
	s.SetState(addr, slot2, vB)
	s.SetState(addr, slot3, vB)

	row1 := s.LegacyTVMStorageRowKey(addr, slot1)
	row2 := s.LegacyTVMStorageRowKey(addr, slot2)
	opt3 := OptimizedStorageRowKey(addr, slot3, meta)

	// Generic 32B put, 32B delete, and 48B put over dirty logical slots.
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, row1[:], vC[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteAccountKV(addr, kvdomains.ContractStorage, row2[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, opt3, vC[:]); err != nil {
		t.Fatal(err)
	}
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s2, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s2.GetStateStrict(addr, slot1); err != nil || got != vC {
		t.Fatalf("slot1 after generic 32B SetAccountKV=%x err=%v, want %x", got, err, vC)
	}
	if got, err := s2.GetStateStrict(addr, slot2); err != nil || got != (tcommon.Hash{}) {
		t.Fatalf("slot2 after generic 32B DeleteAccountKV=%x err=%v, want 0", got, err)
	}
	if got, err := s2.GetStateStrict(addr, slot3); err != nil || got != vC {
		t.Fatalf("slot3 after generic 48B SetAccountKV=%x err=%v, want %x", got, err, vC)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil || rebuilt != root {
		t.Fatalf("MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, root.Hex())
	}
}

// Round-2 Defect #4 (STATE-04 / STATE-05): storageOverlayClearChange must
// preserve tx-boundary historical Prev across durable no-op deletes/writes and
// cross-tx replacements, and fail closed on OCC speculative publication.
func TestStorageOverlayClearPreservesTxHistoryAndMarksOCCUnsupported(t *testing.T) {
	addr := testAddr(0xb4)
	slotDel := tcommon.Hash{31: 0x01}
	slotRep := tcommon.Hash{31: 0x02}
	slotNoop := tcommon.Hash{31: 0x03}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	b1Hash := tcommon.Hash{31: 0x01}
	b2Hash := tcommon.Hash{31: 0x02}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: seed slotNoop=vA (slotDel and slotRep absent).
	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m0 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetState(addr, slotNoop, vA)
	if err := s1.FlushDomainChangesSince(m0, 1); err != nil {
		t.Fatal(err)
	}
	root1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Block 2 (txNums 2..3):
	// Tx 2: SetState writes vB to all three slots.
	// Tx 3:
	//   - slotDel: WriteLegacyTVMStorageRow(zero) -> durable no-op delete clearing dirty vB
	//   - slotRep: WriteLegacyTVMStorageRow(vC) -> physical replacement over dirty vB (durable absent)
	//   - slotNoop: SetAccountKV(vA) -> durable no-op write back to vA clearing dirty vB
	s2, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	mTx2 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slotDel, vB)
	s2.SetState(addr, slotRep, vB)
	s2.SetState(addr, slotNoop, vB)
	s2.FinalizeTransaction()
	if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
		t.Fatal(err)
	}

	rowDel := s2.LegacyTVMStorageRowKey(addr, slotDel)
	rowRep := s2.LegacyTVMStorageRowKey(addr, slotRep)
	rowNoop := s2.LegacyTVMStorageRowKey(addr, slotNoop)

	mTx3 := s2.DomainChangeJournalMark()
	var rec TransactionAccessRecorder
	rec.Reset(16)
	s2.SetTransactionAccessRecorder(&rec)
	if err := s2.WriteLegacyTVMStorageRow(addr, rowDel, tcommon.Hash{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s2.WriteLegacyTVMStorageRow(addr, rowRep, vC, nil); err != nil {
		t.Fatal(err)
	}
	if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowNoop[:], vA[:]); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionAccessRecorder(nil)
	// OCC must fail closed on cross-representation overlay clears!
	if s2.VisitTransactionAccessWritesSince(mTx3, nil) {
		t.Fatal("VisitTransactionAccessWritesSince unexpectedly returned true across storageOverlayClearChange")
	}
	if !rec.WritesUnsupported() {
		t.Fatal("TransactionAccessRecorder did not mark cross-representation storageOverlayClearChange unsupported")
	}
	s2.FinalizeTransaction()
	if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
		t.Fatal(err)
	}
	root2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}

	rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil || rebuilt != root2 {
		t.Fatalf("MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, root2.Hex())
	}

	// Verify historical state at end of Tx 2 (txNum=2) AND end of Tx 3 (txNum=3)!
	reader := NewPersistentHistoryReader(disk, nil, 2)
	for name, row := range map[string]tcommon.Hash{"slotDel": rowDel, "slotRep": rowRep, "slotNoop": rowNoop} {
		gotTx2, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, row[:], 2, 3)
		if err != nil || !ok || !bytes.Equal(gotTx2, vB[:]) {
			t.Fatalf("%s at txNum=2: got (%x, %v) err=%v, want (%x, true)", name, gotTx2, ok, err, vB)
		}
	}
	if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowDel[:], 3, 3); err != nil || ok {
		t.Fatalf("slotDel at txNum=3: got (%x, %v) err=%v, want absent", got, ok, err)
	}
	if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowRep[:], 3, 3); err != nil || !ok || !bytes.Equal(got, vC[:]) {
		t.Fatalf("slotRep at txNum=3: got (%x, %v) err=%v, want (%x, true)", got, ok, err, vC)
	}
	if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowNoop[:], 3, 3); err != nil || !ok || !bytes.Equal(got, vA[:]) {
		t.Fatalf("slotNoop at txNum=3: got (%x, %v) err=%v, want (%x, true)", got, ok, err, vA)
	}
}

// Round-2 Defect #5 (STATE-05 / STATE-08): SetState(K, Hash{}) after
// WriteLegacyTVMStorageRow(row, V1) must keep present-zero existence until
// FinalizeTransaction() and record TransactionAccessStorage.
func TestSetStateZeroOverDirtyPhysicalRowPreservesZeroExistenceAndAccessKind(t *testing.T) {
	s := newTestStateDB(t)
	addr := testAddr(0xb5)
	slot := tcommon.Hash{31: 0x05}
	v1 := tcommon.Hash{31: 0x55}

	s.CreateAccount(addr, corepb.AccountType_Contract)
	row := s.LegacyTVMStorageRowKey(addr, slot)
	if err := s.WriteLegacyTVMStorageRow(addr, row, v1, nil); err != nil {
		t.Fatal(err)
	}

	// Also verify R2-05: non-zero SetState over physical WriteLegacyTVMStorageRow
	// is observed consistently by both GetStateWithExist and ReadLegacyTVMStorageRow/Slot.
	v2 := tcommon.Hash{31: 0x66}
	s.SetState(addr, slot, v2)
	if got, exists := s.GetStateWithExist(addr, slot); got != v2 || !exists {
		t.Fatalf("same-tx GetStateWithExist after SetState(v2) = (%x, %v), want (%x, true)", got, exists, v2)
	}
	if got, _, _, _, exists, err := s.ReadLegacyTVMStorageRow(addr, slot, row); err != nil || got != v2 || !exists {
		t.Fatalf("same-tx ReadLegacyTVMStorageRow after SetState(v2) = (%x, %v, %v), want (%x, true, nil)", got, exists, err, v2)
	}
	if _, got, _, _, _, exists, err := s.ReadLegacyTVMStorageSlot(addr, slot); err != nil || got != v2 || !exists {
		t.Fatalf("same-tx ReadLegacyTVMStorageSlot after SetState(v2) = (%x, %v, %v), want (%x, true, nil)", got, exists, err, v2)
	}

	var rec TransactionAccessRecorder
	rec.Reset(16)
	s.SetTransactionAccessRecorder(&rec)
	mark := s.journal.length()
	s.SetState(addr, slot, tcommon.Hash{})
	s.SetTransactionAccessRecorder(nil)

	// Immediately inside the same tx: value==0, exists==true across logical AND legacy TVM readers!
	if got, exists := s.GetStateWithExist(addr, slot); got != (tcommon.Hash{}) || !exists {
		t.Fatalf("same-tx GetStateWithExist after SetState(0) = (%x, %v), want (0, true)", got, exists)
	}
	if got, _, _, _, exists, err := s.ReadLegacyTVMStorageRow(addr, slot, row); err != nil || got != (tcommon.Hash{}) || !exists {
		t.Fatalf("same-tx ReadLegacyTVMStorageRow after SetState(0) = (%x, %v, %v), want (0, true, nil)", got, exists, err)
	}
	if _, got, _, _, _, exists, err := s.ReadLegacyTVMStorageSlot(addr, slot); err != nil || got != (tcommon.Hash{}) || !exists {
		t.Fatalf("same-tx ReadLegacyTVMStorageSlot after SetState(0) = (%x, %v, %v), want (0, true, nil)", got, exists, err)
	}
	// Verify TransactionAccessStorage (NOT TransactionAccessAccountKV) was written.
	foundStorageWrite := false
	s.VisitTransactionAccessWritesSince(mark, func(k TransactionAccessKey) bool {
		if k.Kind == TransactionAccessStorage && k.Address == addr && k.StorageKey == slot {
			foundStorageWrite = true
		}
		if k.Kind == TransactionAccessAccountKV {
			t.Fatalf("SetState(0) unexpectedly wrote TransactionAccessAccountKV: %+v", k)
		}
		return true
	})
	if !foundStorageWrite {
		t.Fatal("SetState(0) did not record TransactionAccessStorage write")
	}

	// After FinalizeTransaction(): exists flips to false across both readers!
	s.FinalizeTransaction()
	if got, exists := s.GetStateWithExist(addr, slot); got != (tcommon.Hash{}) || exists {
		t.Fatalf("post-FinalizeTransaction GetStateWithExist = (%x, %v), want (0, false)", got, exists)
	}
	if got, _, _, _, exists, err := s.ReadLegacyTVMStorageRow(addr, slot, row); err != nil || got != (tcommon.Hash{}) || exists {
		t.Fatalf("post-FinalizeTransaction ReadLegacyTVMStorageRow = (%x, %v, %v), want (0, false, nil)", got, exists, err)
	}
	if _, got, _, _, _, exists, err := s.ReadLegacyTVMStorageSlot(addr, slot); err != nil || got != (tcommon.Hash{}) || exists {
		t.Fatalf("post-FinalizeTransaction ReadLegacyTVMStorageSlot = (%x, %v, %v), want (0, false, nil)", got, exists, err)
	}

	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s2, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	if got, exists := s2.GetStateWithExist(addr, slot); got != (tcommon.Hash{}) || exists {
		t.Fatalf("post-commit GetStateWithExist = (%x, %v), want (0, false)", got, exists)
	}
}

// Round-2 Defect #6 (STATE-01 / STATE-05): Under an active
// transactionVersionedReader, SetState(K, A) must not short-circuit against a
// stale clean cached obj.storage[K]=A when the versioned reader holds B.
func TestVersionedSetStateDoesNotDropWriteOnStaleCleanStorageCache(t *testing.T) {
	source := newTestStateDB(t)
	contract := testAddr(0xb6)
	slot := tcommon.Hash{31: 0x06}
	valA := tcommon.Hash{31: 0xaa}
	valB := tcommon.Hash{31: 0xbb}

	source.CreateAccount(contract, corepb.AccountType_Contract)
	source.SetState(contract, slot, valA)
	root, err := source.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Warm clean cache with durable valA on template (simulating reverted retry template).
	template, err := New(root, source.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := template.GetState(contract, slot); got != valA {
		t.Fatalf("template warm GetState=%x, want %x", got, valA)
	}
	// Use Copy() (which preserves clean obj.storage slots, unlike CopyBlockExecutionBase)
	// and assert the stale clean cache entry is genuinely populated before binding.
	worker, err := template.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if cached, ok := worker.stateObjects[contract].storage[slot]; !ok || cached.value != valA {
		t.Fatalf("expected pre-warmed clean storage cache %x on worker copy, got (%+v, %v)", valA, cached, ok)
	}
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessStorage, Address: contract, StorageKey: slot}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: valB[:]}},
		},
	}
	worker.SetTransactionVersionedValueReader(reader, 2)

	// Call SetState(contract, slot, valA) BEFORE any intervening read!
	worker.SetState(contract, slot, valA)
	if got, exists := worker.GetStateWithExist(contract, slot); !exists || got != valA {
		t.Fatalf("post-SetState versioned read=(%x, %v), want (%x, true) (write dropped!)", got, exists, valA)
	}
	if _, dirty := worker.stateObjects[contract].dirtyStorage[slot]; !dirty {
		t.Fatal("SetState(valA) over versioned valB did not mark dirtyStorage")
	}
}

// Round-2 Defect #7 (STATE-14): contractMetadataKVChange.revert must preserve
// exact prevMetaDirty without wrongly deleting ABI after generic DeleteAccountKV
// or clearing contractMetaDirty=true after SetContract(nil) on absent metadata.
func TestContractMetadataKVChangeRevertPreservesPrevMetaDirtyAndABI(t *testing.T) {
	addr := testAddr(0xb7)
	abi := &contractpb.SmartContract_ABI{Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "transfer"}}}
	origMeta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "orig"}
	newMeta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "new"}

	t.Run("generic_DeleteAccountKV_then_reverted_SetContract_keeps_ABI", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, origMeta)
		if err := s.WriteContractABI(addr, abi); err != nil {
			t.Fatal(err)
		}
		root1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if err := s2.DeleteAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey); err != nil {
			t.Fatal(err)
		}
		snap := s2.Snapshot()
		s2.SetContract(addr, newMeta)
		s2.RevertToSnapshot(snap)

		if s2.getStateObject(addr).contractMetaDirty {
			t.Fatal("reverted SetContract after generic DeleteAccountKV set contractMetaDirty=true")
		}
		root2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s3, err := New(root2, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if gotABI := s3.ReadContractABI(addr); gotABI == nil || len(gotABI.Entrys) != 1 || gotABI.Entrys[0].Name != "transfer" {
			t.Fatalf("ABI was wrongly deleted after reverted SetContract: got %+v", gotABI)
		}
	})

	t.Run("SetContract_nil_on_absent_metadata_then_reverted_SetContract_still_deletes_ABI", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s.WriteContractABI(addr, abi); err != nil {
			t.Fatal(err)
		}
		root1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, s.db)
		if err != nil {
			t.Fatal(err)
		}
		// Metadata is absent durably; SetContract(nil) sets contractMetaDirty=true with no kvDirty row.
		s2.SetContract(addr, nil)
		snap := s2.Snapshot()
		s2.SetContract(addr, newMeta)
		s2.RevertToSnapshot(snap)

		if !s2.getStateObject(addr).contractMetaDirty {
			t.Fatal("reverted SetContract after SetContract(nil) on absent metadata cleared contractMetaDirty")
		}
		root2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s3, err := New(root2, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if gotABI := s3.ReadContractABI(addr); gotABI != nil {
			t.Fatalf("ABI survived despite committed SetContract(nil): got %+v", gotABI)
		}
	})
}

type nonComparableDatabaseWrapper struct {
	ethdb.Database
	tag []byte // makes struct non-comparable for Go interface ==
}

// Round-2 Defects #8 & #15 (STATE-06 / STATE-22):
//   - Buffered/deferred preimage writes with colliding V0 slots must invalidate
//     stale canonical cache entries so a subsequent sync commit writes the original slot.
//   - Non-comparable ethdb.Database wrappers must never panic during cache eligibility checks.
func TestStoragePreimageBufferedCollisionEvictionAndNonComparableStore(t *testing.T) {
	addr := testAddr(0xb8)
	// Two distinct V0 slots sharing their low 16 bytes -> same physical legacy key P!
	slotA := tcommon.Hash{0: 0x01, 31: 0x77}
	slotB := tcommon.Hash{0: 0x02, 31: 0x77}
	v1 := tcommon.Hash{31: 0x11}
	v2 := tcommon.Hash{31: 0x22}
	v3 := tcommon.Hash{31: 0x33}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
	t.Cleanup(func() { _ = db.Close() })

	// 1. Standalone sync commit writes P -> slotA (cached in db.storagePreimages).
	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetState(addr, slotA, v1)
	physKey := s1.LegacyTVMStorageRowKey(addr, slotA)
	if physKey != s1.LegacyTVMStorageRowKey(addr, slotB) {
		t.Fatalf("expected V0 collision between slotA and slotB")
	}
	root1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
		t.Fatalf("step 1 preimage=(%x, %v, %v), want %x", got, ok, err, slotA)
	}

	// 2. Buffered commit writes P -> slotB (useCache=false -> must evict P from cache!)
	// and flushes to canonical disk.
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	buf := blockbuffer.New(disk)
	s2, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	s2.SetAccountKVIndexStore(buf)
	buf.BeginBlock(b1Hash, 1)
	s2.SetState(addr, slotB, v2)
	root2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()
	if err := buf.Flush(disk); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotB {
		t.Fatalf("step 2 preimage=(%x, %v, %v), want %x", got, ok, err, slotB)
	}

	// 3. Standalone sync commit requests P -> slotA again: must NOT be suppressed by stale cache!
	s3, err := New(root2, db)
	if err != nil {
		t.Fatal(err)
	}
	s3.SetState(addr, slotA, v3)
	if _, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
		t.Fatalf("step 3 preimage=(%x, %v, %v), want %x (stale cache suppressed rewrite!)", got, ok, err, slotA)
	}

	// Defect #15: Non-comparable ethdb.Database wrapper must not panic on commit with preimages.
	ncDisk := nonComparableDatabaseWrapper{Database: ethrawdb.NewMemoryDatabase(), tag: []byte("nc")}
	ncDB := NewDatabaseWithConfig(ncDisk, DatabaseConfig{RecordStoragePreimages: true})
	t.Cleanup(func() { _ = ncDB.Close() })
	ncS, err := New(tcommon.Hash{}, ncDB)
	if err != nil {
		t.Fatal(err)
	}
	ncS.CreateAccount(addr, corepb.AccountType_Contract)
	ncS.SetState(addr, slotA, v1)
	if _, err := ncS.Commit(); err != nil {
		t.Fatalf("commit on non-comparable Database wrapper failed: %v", err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(ncDisk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
		t.Fatalf("non-comparable wrapper preimage=(%x, %v, %v), want %x", got, ok, err, slotA)
	}
}

// Round-2 Defect #9 (STATE-05): LegacyTVMStorageCommitter.writeRow with
// allowNoOpSkip=true must NOT skip V0 colliding reconciliation when dirtyStorage is non-empty.
func TestLegacyTVMStorageCommitterNoOpSkipReconcilesV0CollidingDirtyStorage(t *testing.T) {
	addr := testAddr(0xb9)
	slot1 := tcommon.Hash{0: 0x01, 31: 0x88}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x88}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetState(addr, slot1, vA)
	root1, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root1, s.db)
	if err != nil {
		t.Fatal(err)
	}
	physP := s2.LegacyTVMStorageRowKey(addr, slot1)
	if physP != s2.LegacyTVMStorageRowKey(addr, slot2) {
		t.Fatal("expected V0 collision")
	}
	// Tx 1 writes logical slot1 = vB into dirtyStorage.
	s2.SetState(addr, slot1, vB)
	// Tx 2 uses LegacyTVMStorageCommitter with allowNoOpSkip=true to write
	// colliding slot2 back to durable vA (hasBefore=true, before32=true, value==initialValue==vA).
	committer := s2.BeginLegacyTVMStorageCommit(addr, true)
	if err := committer.WriteRowWithSlot(slot2, physP, vA, vA, true, true, nil); err != nil {
		t.Fatal(err)
	}
	root2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s3, err := New(root2, s.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := s3.GetState(addr, slot1); got != vA {
		t.Fatalf("post-commit value=%x, want %x (dirtyStorage[slot1]=vB was not cleared on fastNoOp!)", got, vA)
	}
}

// Round-2 Defect #10 (STATE-07 / EXEC-08):
//   - tvmStorageSlotKey must discriminate V0 vs V1 even when TrxHash (addrHash) is unchanged.
//   - resolveStorageLayout caches addrHash on stateObject (0-Keccak on materialized contractMeta)
//     while detecting in-place metadata TrxHash/Version mutation.
func TestTVMStorageV0ToV1SameSaltAndMaterializedMetaLayoutCache(t *testing.T) {
	addr := testAddr(0xba)
	slot := tcommon.Hash{31: 0x09}
	v1 := tcommon.Hash{31: 0x11}
	v2 := tcommon.Hash{31: 0x22}
	sameSalt := bytes.Repeat([]byte{0x44}, 32)
	metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Clone(sameSalt), Version: 0}
	metaV1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Clone(sameSalt), Version: 1}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, metaV0)
	v0LegacyKey := LegacyStorageRowKey(addr, slot, metaV0)
	v1LegacyKey := LegacyStorageRowKey(addr, slot, metaV1)
	if v0LegacyKey == v1LegacyKey {
		t.Fatal("expected distinct V0 vs V1 legacy row keys for same TrxHash")
	}
	// Seed BOTH V0 and V1 legacy rows durably so we can verify which one is deleted.
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, v0LegacyKey[:], v1[:]); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, v1LegacyKey[:], v1[:]); err != nil {
		t.Fatal(err)
	}
	root1, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root1, s.db)
	if err != nil {
		t.Fatal(err)
	}
	store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	// Read under V0 (caches V0 slotKey with hashSlot=false).
	if got, exists, _, err := store.Read(s2, addr, slot); err != nil || !exists || got != v1 {
		t.Fatalf("V0 Read=%x/%v err=%v", got, exists, err)
	}
	// Upgrade metadata to V1 with the SAME TrxHash!
	snap := s2.Snapshot()
	s2.SetContract(addr, metaV1)
	if got, exists, _, err := store.Read(s2, addr, slot); err != nil || !exists || got != v1 {
		t.Fatalf("V1 Read=%x/%v err=%v", got, exists, err)
	}
	if err := store.Write(s2, addr, slot, v2); err != nil {
		t.Fatal(err)
	}
	// V1 write must delete V1 legacy row (NOT V0 legacy row!).
	if _, okV0, _ := s2.GetAccountKV(addr, kvdomains.ContractStorage, v0LegacyKey[:]); !okV0 {
		t.Fatal("V1 TVMStorage.Write mistakenly deleted V0 legacy key via stale cached slotKey!")
	}
	if _, okV1, _ := s2.GetAccountKV(addr, kvdomains.ContractStorage, v1LegacyKey[:]); okV1 {
		t.Fatal("V1 TVMStorage.Write did not delete V1 legacy key")
	}
	// Snapshot revert must restore V0 layout cleanly.
	s2.RevertToSnapshot(snap)
	if got := s2.LegacyTVMStorageRowKey(addr, slot); got != v0LegacyKey {
		t.Fatalf("reverted legacy row key=%x, want V0 %x", got, v0LegacyKey)
	}

	// Verify materialized contractMeta caches addrHash AND detects in-place TrxHash mutation.
	gotMeta := s2.GetContract(addr)
	addrHash1, _, hashSlot1 := s2.resolveStorageLayout(addr)
	obj := s2.getStateObject(addr)
	if !obj.storageKeyLayoutCached || !obj.storageLayoutFromMeta || hashSlot1 {
		t.Fatalf("expected cached layout from materialized meta: cached=%v fromMeta=%v hashSlot=%v",
			obj.storageKeyLayoutCached, obj.storageLayoutFromMeta, hashSlot1)
	}
	gotMeta.TrxHash[0] ^= 0xff
	addrHash2, _, _ := s2.resolveStorageLayout(addr)
	if addrHash2 == addrHash1 {
		t.Fatal("resolveStorageLayout failed to detect in-place contractMeta.TrxHash mutation")
	}
}

// Round-2 Defect #12 (STATE-01): Unbinding SetTransactionVersionedValueReader(nil, 0)
// must invalidate clean speculative ContractMetadata/ContractRuntime and clear lastStateObject,
// while preserving locally dirty SetContract mutations.
func TestUnbindVersionedReaderInvalidatesCleanContractMetadataAndPreservesDirty(t *testing.T) {
	s := newTestStateDB(t)
	addrClean := testAddr(0xbc)
	addrDirty := testAddr(0xbd)

	s.CreateAccount(addrClean, corepb.AccountType_Contract)
	s.SetContract(addrClean, &contractpb.SmartContract{ContractAddress: addrClean.Bytes(), ConsumeUserResourcePercent: 50})
	s.CreateAccount(addrDirty, corepb.AccountType_Contract)
	s.SetContract(addrDirty, &contractpb.SmartContract{ContractAddress: addrDirty.Bytes(), ConsumeUserResourcePercent: 40})
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	worker, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	specMetaBytes, err := proto.Marshal(&contractpb.SmartContract{ContractAddress: addrClean.Bytes(), ConsumeUserResourcePercent: 75})
	if err != nil {
		t.Fatal(err)
	}
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessContractMetadata, Address: addrClean}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: specMetaBytes}},
		},
	}
	worker.SetTransactionVersionedValueReader(reader, 2)
	if rt, ok := worker.ContractRuntime(addrClean); !ok || rt.ConsumeUserResourcePercent != 75 {
		t.Fatalf("bound ContractRuntime = (%+v, %v), want ConsumeUserResourcePercent=75", rt, ok)
	}
	// Make addrDirty locally dirty before unbinding.
	worker.SetContract(addrDirty, &contractpb.SmartContract{ContractAddress: addrDirty.Bytes(), ConsumeUserResourcePercent: 90})

	// Unbind versioned reader.
	worker.SetTransactionVersionedValueReader(nil, 0)
	if worker.lastStateObject != nil {
		t.Fatal("unbind did not clear lastStateObject")
	}
	if rt, ok := worker.ContractRuntime(addrClean); !ok || rt.ConsumeUserResourcePercent != 50 {
		t.Fatalf("post-unbind ContractRuntime(addrClean) = (%+v, %v), want durable 50", rt, ok)
	}
	if rt, ok := worker.ContractRuntime(addrDirty); !ok || rt.ConsumeUserResourcePercent != 90 {
		t.Fatalf("post-unbind ContractRuntime(addrDirty) = (%+v, %v), want local dirty 90", rt, ok)
	}
}

type boundaryOnlyColdHistory struct {
	changes  []*rawdb.StateDomainChange
	boundary map[uint64]map[kvdomains.KVDomain]map[string][]byte
}

func (b *boundaryOnlyColdHistory) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	for _, ch := range b.changes {
		if ch.TxNum >= fromTxNum && ch.TxNum <= toTxNum {
			cont, err := fn(ch)
			if err != nil || !cont {
				return err
			}
		}
	}
	return nil
}

func (b *boundaryOnlyColdHistory) IterateKVLatestPrefix(domain kvdomains.KVDomain, _ tcommon.Address, _ uint64, _ []byte, txNum uint64, fn func(logicalKey, value []byte) (bool, error)) error {
	for k, v := range b.boundary[txNum][domain] {
		cont, err := fn([]byte(k), bytes.Clone(v))
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

// Round-2 Defect #13 (STATE-02): A cold backend implementing ONLY
// StateDomainChangeColdHistory + StateKVColdBoundary (without coldStateLatestReader)
// with pruned hot KV rows must reconstruct unchanged boundary values while still
// honoring subsequent changes, deletions, and future creations.
func TestHistoricalAccountAtColdBoundaryOnlyBackend(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	addr := testAddr(0xbe)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.SetTRC10Balance(addr, 1000001, 100) // unchanged across block 2
	s1.SetTRC10Balance(addr, 1000002, 200) // modified in block 2 -> 250
	s1.SetTRC10Balance(addr, 1000003, 300) // deleted in block 2
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	root1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	s2.SetTRC10Balance(addr, 1000002, 250)
	if err := s2.DeleteAccountKV(addr, kvdomains.AccountAssetV2, []byte("1000003")); err != nil {
		t.Fatal(err)
	}
	s2.SetTRC10Balance(addr, 1000004, 400) // future-created in block 2
	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err != nil {
		t.Fatal(err)
	}

	// Collect all block-2 changes into the cold backend, then prune hot KV rows for addr!
	var coldChanges []*rawdb.StateDomainChange
	if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 2, func(ch *rawdb.StateDomainChange) (bool, error) {
		coldChanges = append(coldChanges, ch)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, tok := range []string{"1000001", "1000002", "1000003", "1000004"} {
		if err := rawdb.DeleteStateKVLatest(disk, addr, 0, kvdomains.AccountAssetV2, []byte(tok)); err != nil {
			t.Fatal(err)
		}
	}

	cold := &boundaryOnlyColdHistory{
		changes: coldChanges,
		boundary: map[uint64]map[kvdomains.KVDomain]map[string][]byte{
			1: {
				kvdomains.AccountAssetV2: {
					"1000001": encodeAccountAuxInt64(100),
					"1000002": encodeAccountAuxInt64(200),
					"1000003": encodeAccountAuxInt64(300),
				},
			},
			2: {
				kvdomains.AccountAssetV2: {
					"1000001": encodeAccountAuxInt64(100),
					"1000002": encodeAccountAuxInt64(250),
					"1000004": encodeAccountAuxInt64(400),
				},
			},
		},
	}

	reader := NewPersistentHistoryReaderWithColdHistory(disk, nil, 2, cold)
	acc1, err := reader.AccountAt(addr, 1)
	if err != nil || acc1 == nil {
		t.Fatalf("AccountAt(block 1): acc=%v err=%v", acc1, err)
	}
	assets := acc1.Proto().GetAssetV2()
	if assets["1000001"] != 100 {
		t.Fatalf("unchanged boundary asset 1000001=%d, want 100", assets["1000001"])
	}
	if assets["1000002"] != 200 {
		t.Fatalf("modified asset 1000002=%d, want 200", assets["1000002"])
	}
	if assets["1000003"] != 300 {
		t.Fatalf("deleted-in-block-2 asset 1000003=%d, want 300", assets["1000003"])
	}
	if _, present := assets["1000004"]; present {
		t.Fatalf("future-created asset 1000004 leaked into block 1: %v", assets)
	}
}

// Round-3 R2-01 (STATE-05/07): Reverting an unrelated child call must NOT
// invalidate parent TVMStorage.slots (preserving SSTORE 5,000-energy exists=true
// on optimized zero writes and Proposal 102 legacyFound alias checks), and
// TVMStorage.Write must not reuse stale preserveLegacy after an external write.
func TestTVMStorageUnrelatedChildRevertPreservesSStorePricingAndProp102Alias(t *testing.T) {
	addr := testAddr(0xc1)
	unrelated := testAddr(0xc2)
	slot1 := tcommon.Hash{0: 0x01, 31: 0x33}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x33} // collides with slot1 on V0 legacy key
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x55}, 32), Version: 0}

	t.Run("unrelated_child_revert_keeps_zero_exists_and_prop102_alias", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, metaV0)
		s.CreateAccount(unrelated, corepb.AccountType_Normal)
		s.AddBalance(unrelated, 100)
		s.SetState(addr, slot1, vA)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if s2.LegacyTVMStorageRowKey(addr, slot1) != s2.LegacyTVMStorageRowKey(addr, slot2) {
			t.Fatal("expected V0 collision between slot1 and slot2")
		}
		store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		// Parent reads durable legacy slot1 (sets legacyFound=true), then writes 0 (exists=true).
		if got, exists, alias, err := store.Read(s2, addr, slot1); err != nil || !exists || alias || got != vA {
			t.Fatalf("parent Read(slot1)=(%x,%v,%v,%v), want (%x,true,false,nil)", got, exists, alias, err, vA)
		}
		if err := store.Write(s2, addr, slot1, tcommon.Hash{}); err != nil {
			t.Fatal(err)
		}

		// Unrelated child call mutates another account and reverts.
		childSnap := s2.Snapshot()
		s2.AddBalance(unrelated, 50)
		s2.RevertToSnapshot(childSnap)

		// Parent re-reads slot1: MUST still observe exists=true (5,000 energy, NOT 20,000!).
		if got, exists, alias, err := store.Read(s2, addr, slot1); err != nil || !exists || alias || got != (tcommon.Hash{}) {
			t.Fatalf("post-unrelated-child-revert Read(slot1)=(%x,exists=%v,alias=%v,err=%v), want (0,exists=true,alias=false)", got, exists, alias, err)
		}
		// Colliding V0 slot2 MUST still observe Prop-102 alias=true (OUT_OF_TIME)!
		if _, _, alias, err := store.Read(s2, addr, slot2); err != nil || !alias {
			t.Fatalf("post-unrelated-child-revert Read(slot2) alias=%v err=%v, want alias=true", alias, err)
		}
	})

	t.Run("Write_after_external_legacy_mutation_does_not_reuse_stale_preserveLegacy", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, metaV0)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		// Missing slot caches preserveLegacy=true.
		if _, exists, _, err := store.Read(s2, addr, slot1); err != nil || exists {
			t.Fatalf("initial miss Read exists=%v err=%v", exists, err)
		}
		// External physical write populates legacy row (advancing storageOverlayEpoch).
		legacyKey := s2.LegacyTVMStorageRowKey(addr, slot1)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:], vA[:]); err != nil {
			t.Fatal(err)
		}
		// TVMStorage.Write must NOT reuse stale preserveLegacy=true; it must delete legacyKey.
		if err := store.Write(s2, addr, slot1, vB); err != nil {
			t.Fatal(err)
		}
		if _, okLeg, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:]); err != nil || okLeg {
			t.Fatalf("stale preserveLegacy left legacy row intact: ok=%v err=%v", okLeg, err)
		}
	})
}

// Round-3 R2-02 (STATE-05): Mixed physical SetAccountKV + logical SetState
// rollback must evict clean obj.storage sourced from kvDirty so future reads
// and MuHash before-images observe durable A.
func TestMixedPhysicalLogicalRollbackPreservesDurableValueAndMuHash(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	addr := testAddr(0xc3)
	slot := tcommon.Hash{31: 0x04}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	vD := tcommon.Hash{31: 0xdd}

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetState(addr, slot, vA)
	root1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	legacyKey := s2.LegacyTVMStorageRowKey(addr, slot)
	snap := s2.Snapshot()
	if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:], vB[:]); err != nil {
		t.Fatal(err)
	}
	s2.SetState(addr, slot, vC)
	s2.RevertToSnapshot(snap)

	if got := s2.GetState(addr, slot); got != vA {
		t.Fatalf("post-revert GetState=%x, want durable %x (stale physical B leaked into clean cache!)", got, vA)
	}
	s2.SetState(addr, slot, vD)
	root2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil || rebuilt != root2 {
		t.Fatalf("MuHash mismatch after mixed rollback: rebuild=%s err=%v, want %s", rebuilt.Hex(), err, root2.Hex())
	}
}

// Round-3 R2-03 & R2-06 (STATE-05):
//   - History-enabled vs history-disabled must produce identical persisted state
//     and MuHash after durable 48B -> Tx1 SetState -> Tx2 SetAccountKV(legacy).
//   - Two independent Database wrappers over the same initially empty disk must
//     both reconcile 48B rows on SetState.
func TestSetState48BReconciliationHistoryParityAndTwoDatabaseWrappers(t *testing.T) {
	addr := testAddr(0xc4)
	slot := tcommon.Hash{31: 0x05}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x66}, 32), Version: 1}

	run := func(withHistory bool) (tcommon.Hash, tcommon.Hash) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		if withHistory {
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		}
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if _, _, _, err := store.Read(s1, addr, slot); err != nil {
			t.Fatal(err)
		}
		if err := store.Write(s1, addr, slot, vA); err != nil {
			t.Fatal(err)
		}
		if withHistory {
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
		}
		root1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		if withHistory {
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		}
		m2 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slot, vB)
		if withHistory {
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
		}
		m3 := s2.DomainChangeJournalMark()
		legacyKey := s2.LegacyTVMStorageRowKey(addr, slot)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:], vC[:]); err != nil {
			t.Fatal(err)
		}
		if withHistory {
			if err := s2.FlushDomainChangesSince(m3, 3); err != nil {
				t.Fatal(err)
			}
		}
		root2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
		if err != nil || rebuilt != root2 {
			t.Fatalf("withHistory=%v MuHash rebuild=%s err=%v, want %s", withHistory, rebuilt.Hex(), err, root2.Hex())
		}
		s3, err := New(root2, db)
		if err != nil {
			t.Fatal(err)
		}
		got, err := s3.GetStateStrict(addr, slot)
		if err != nil {
			t.Fatal(err)
		}
		return root2, got
	}

	rootNoHist, gotNoHist := run(false)
	rootWithHist, gotWithHist := run(true)
	if gotNoHist != vC || gotWithHist != vC {
		t.Fatalf("history parity broken: noHist=%x withHist=%x, want both %x", gotNoHist, gotWithHist, vC)
	}
	if rootNoHist != rootWithHist {
		t.Fatalf("history parity root mismatch: noHist=%s withHist=%s", rootNoHist.Hex(), rootWithHist.Hex())
	}

	// R2-06: Two independent Database wrappers created on the SAME initially empty disk.
	disk := ethrawdb.NewMemoryDatabase()
	db1 := NewDatabase(disk)
	db2 := NewDatabase(disk)
	t.Cleanup(func() {
		_ = db1.Close()
		_ = db2.Close()
	})
	s1, err := New(tcommon.Hash{}, db1)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, meta)
	store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if _, _, _, err := store.Read(s1, addr, slot); err != nil {
		t.Fatal(err)
	}
	if err := store.Write(s1, addr, slot, vA); err != nil {
		t.Fatal(err)
	}
	root1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}
	// Open through second wrapper db2 (created when disk was still empty!) and call SetState(B).
	s2, err := New(root1, db2)
	if err != nil {
		t.Fatal(err)
	}
	s2.SetState(addr, slot, vB)
	root2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s3, err := New(root2, db2)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s3.GetStateStrict(addr, slot); err != nil || got != vB {
		t.Fatalf("second Database wrapper reopen GetStateStrict=%x err=%v, want %x", got, err, vB)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil || rebuilt != root2 {
		t.Fatalf("second Database wrapper MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, root2.Hex())
	}
}

// Round-3 R2-04 (STATE-14): Identical-bytes no-op SetContract(M) followed by
// reverted SetContract(N) must preserve BOTH metadata M and ABI on commit.
func TestContractMetadataIdenticalNoOpSetThenRevertedSetPreservesMetaAndABI(t *testing.T) {
	addr := testAddr(0xc5)
	metaM := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "metaM"}
	metaN := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "metaN"}
	abi := &contractpb.SmartContract_ABI{Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "mint"}}}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, metaM)
	if err := s.WriteContractABI(addr, abi); err != nil {
		t.Fatal(err)
	}
	root1, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root1, s.db)
	if err != nil {
		t.Fatal(err)
	}
	// Identical-bytes SetContract(M) produces physical no-op (kvDirty absent) while setting contractMetaDirty=true.
	s2.SetContract(addr, metaM)
	if _, dirty := s2.getStateObject(addr).kvDirty[contractMetaCompositeKey]; dirty {
		t.Fatal("expected identical-bytes SetContract(M) to leave kvDirty absent")
	}
	snap := s2.Snapshot()
	s2.SetContract(addr, metaN)
	s2.RevertToSnapshot(snap)

	if gotMeta := s2.GetContract(addr); gotMeta == nil || gotMeta.Name != "metaM" {
		t.Fatalf("in-block post-revert GetContract=%+v, want metaM", gotMeta)
	}
	root2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s3, err := New(root2, s.db)
	if err != nil {
		t.Fatal(err)
	}
	if gotMeta := s3.GetContract(addr); gotMeta == nil || gotMeta.Name != "metaM" {
		t.Fatalf("post-commit GetContract=%+v, want metaM (deleted on revert!)", gotMeta)
	}
	if gotABI := s3.ReadContractABI(addr); gotABI == nil || len(gotABI.Entrys) != 1 || gotABI.Entrys[0].Name != "mint" {
		t.Fatalf("post-commit ReadContractABI=%+v, want mint (deleted on revert!)", gotABI)
	}
}

// Round-3 R2-07, R2-08, R2-09 (STATE-01):
// - UnfrozenV2 8-byte uint64 sequence probing & active permission 2..9 probing.
// - ResetAccountKV generation bump does not resurrect pre-reset versioned FrozenSupply.
// - Unbinding versioned reader drops clean speculative storage & hydrated fields.
func TestVersionedReaderUnfrozenV2PermissionsResetAndUnbindCleanup(t *testing.T) {
	addr := testAddr(0xc6)
	contract := testAddr(0xc7)
	slot := tcommon.Hash{31: 0x07}
	valA := tcommon.Hash{31: 0xaa}
	valB := tcommon.Hash{31: 0xbb}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Normal)
	s.AddBalance(addr, 100)
	s.AddUnfreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 500, 1000) // seq=0
	s.CreateAccount(contract, corepb.AccountType_Contract)
	s.SetState(contract, slot, valA)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	unfreeze1Bytes, err := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{
		Type:               corepb.ResourceCode_ENERGY,
		UnfreezeAmount:     700,
		UnfreezeExpireTime: 2000,
	})
	if err != nil {
		t.Fatal(err)
	}
	activePerm3 := &corepb.Permission{
		Type:           corepb.Permission_Active,
		Id:             3,
		PermissionName: "ops3",
		Threshold:      1,
		Keys:           []*corepb.Key{{Address: addr.Bytes(), Weight: 1}},
	}
	activePerm3Bytes, err := appendAccountPermission(nil, activePerm3)
	if err != nil {
		t.Fatal(err)
	}
	frozenSup0Bytes, err := encodeAccountFrozen(&corepb.Account_Frozen{FrozenBalance: 888, ExpireTime: 3000})
	if err != nil {
		t.Fatal(err)
	}
	var bal999 [8]byte
	binary.BigEndian.PutUint64(bal999[:], 999)

	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountUnfrozenV2Aux, LogicalKey: string(accountUnfrozenV2Key(1))}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: unfreeze1Bytes}},
		},
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountPermissionAux, LogicalKey: string(accountActivePermissionKey(3))}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: activePerm3Bytes}},
		},
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountFrozenSupplyAux, LogicalKey: string(accountFrozenSupplyKey(0))}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: frozenSup0Bytes}},
		},
		{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
		},
		{Kind: TransactionAccessStorage, Address: contract, StorageKey: slot}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: valB[:]}},
		},
	}

	worker, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	worker.SetTransactionVersionedValueReader(reader, 2)

	// R2-07: UnfrozenV2 sees seq=0 (durable) + seq=1 (versioned 8-byte key).
	unfrozen := worker.GetUnfrozenV2(addr)
	if len(unfrozen) != 2 || unfrozen[1].UnfreezeAmount != 700 {
		t.Fatalf("versioned GetUnfrozenV2 = %+v, want 2 entries with [1].UnfreezeAmount=700", unfrozen)
	}
	// R2-07: Active permission id=3 is visible through prefix iteration.
	foundPerm3 := false
	if err := worker.IterateAccountKV(addr, kvdomains.AccountPermissionAux, accountActivePermissionRoot, func(k, _ []byte) (bool, error) {
		if bytes.Equal(k, accountActivePermissionKey(3)) {
			foundPerm3 = true
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !foundPerm3 {
		t.Fatal("versioned active permission id=3 missing from IterateAccountKV")
	}
	// R2-09: Warm speculative balance=999 and storage=valB BEFORE unbinding.
	if got := worker.GetBalance(addr); got != 999 {
		t.Fatalf("bound GetBalance=%d, want 999", got)
	}
	if got := worker.GetState(contract, slot); got != valB {
		t.Fatalf("bound GetState=%x, want %x", got, valB)
	}

	// Unbind versioned reader: speculative balance & storage MUST NOT survive!
	worker.SetTransactionVersionedValueReader(nil, 0)
	if got := worker.GetBalance(addr); got != 100 {
		t.Fatalf("post-unbind GetBalance=%d, want durable 100", got)
	}
	if got := worker.GetState(contract, slot); got != valA {
		t.Fatalf("post-unbind GetState=%x, want durable %x", got, valA)
	}
	// Writing valB after unbinding must NOT be discarded as a no-op against stale speculative valB!
	worker.SetState(contract, slot, valB)
	if _, dirty := worker.stateObjects[contract].dirtyStorage[slot]; !dirty {
		t.Fatal("SetState(valB) after unbinding was dropped against stale speculative cache!")
	}

	// R2-08: ResetAccountKV generation bump must NOT resurrect pre-reset versioned FrozenSupply.
	worker2, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	worker2.SetTransactionVersionedValueReader(reader, 2)
	if err := worker2.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	resurrected := 0
	if err := worker2.IterateAccountKV(addr, kvdomains.AccountFrozenSupplyAux, nil, func(_, _ []byte) (bool, error) {
		resurrected++
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if resurrected != 0 {
		t.Fatalf("ResetAccountKV resurrected %d pre-reset versioned FrozenSupply rows, want 0", resurrected)
	}
}

// Round-3 R2-10 & R2-11 (STATE-04/05/07):
// - TVMStorage.Read dirtyStorage branch records TransactionAccessStorage read.
// - ResetAccountKV and V0->V1->V0 metadata transitions invalidate reused TVMStorage cache.
func TestTVMStorageDirtyReadAccessRecordingAndResetV0V1V0Invalidation(t *testing.T) {
	addr := testAddr(0xc8)
	slot := tcommon.Hash{31: 0x08}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	sameSalt := bytes.Repeat([]byte{0x77}, 32)
	metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Clone(sameSalt), Version: 0}
	metaV1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Clone(sameSalt), Version: 1}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, metaV0)
	s.SetState(addr, slot, vA)

	// R2-10: Recorder attached AFTER SetState must still see TransactionAccessStorage read.
	var rec TransactionAccessRecorder
	rec.Reset(16)
	s.SetTransactionAccessRecorder(&rec)
	store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if got, exists, _, err := store.Read(s, addr, slot); err != nil || !exists || got != vA {
		t.Fatalf("dirty Read=(%x,%v,%v), want (%x,true,nil)", got, exists, err, vA)
	}
	s.SetTransactionAccessRecorder(nil)
	sawRead := false
	rec.Visit(func(k TransactionAccessKey, m TransactionAccessMode) bool {
		if k.Kind == TransactionAccessStorage && k.Address == addr && k.StorageKey == slot && (m&TransactionAccessRead) != 0 {
			sawRead = true
		}
		return true
	})
	if !sawRead {
		t.Fatal("TVMStorage.Read dirtyStorage branch did not record TransactionAccessStorage read")
	}

	// R2-11 (a): ResetAccountKV must invalidate reused TVMStorage cache.
	if err := s.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if got, exists, _, err := store.Read(s, addr, slot); err != nil || exists || got != (tcommon.Hash{}) {
		t.Fatalf("post-ResetAccountKV Read=(%x,%v,%v), want (0,false,nil)", got, exists, err)
	}

	// R2-11 (b): Same-salt V0 -> V1 (Write vB) -> V0 without snapshot revert must not revive stale V0=vA.
	s.SetContract(addr, metaV0)
	if err := store.Write(s, addr, slot, vA); err != nil {
		t.Fatal(err)
	}
	s.SetContract(addr, metaV1)
	if err := store.Write(s, addr, slot, vB); err != nil {
		t.Fatal(err)
	}
	s.SetContract(addr, metaV0)
	if got, exists, _, err := store.Read(s, addr, slot); err != nil || !exists || got != vB {
		t.Fatalf("V0->V1(Write vB)->V0 Read=(%x,%v,%v), want (%x,true,nil) (stale V0 cache revived!)", got, exists, err, vB)
	}
}

// Round-3 R2-12 & R2-13 (STATE-05):
//   - Mixed physical/logical same-tx history preserves exact raw non-32B and
//     present encoded-zero Prev bytes without lossy Hash coercion.
//   - Multiple V0-colliding dirty logical slots cleared in Tx2 record the LAST
//     (highest-sorted) colliding slot's value as Prev, matching Commit order.
func TestMixedPhysicalLogicalExactRawPrevBytesAndMultiCollidingPrevOrder(t *testing.T) {
	t.Run("exact_raw_non32_and_present_zero_prev_bytes", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		addr := testAddr(0xc9)
		slotNon32 := tcommon.Hash{31: 0x01}
		slotZero := tcommon.Hash{31: 0x02}
		raw2B := []byte{0x12, 0x34}
		rawZero := make([]byte, 32)
		vMid := tcommon.Hash{31: 0x55}
		vFinal := tcommon.Hash{31: 0x99}
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		rowNon32 := s1.LegacyTVMStorageRowKey(addr, slotNon32)
		rowZero := s1.LegacyTVMStorageRowKey(addr, slotZero)
		if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, rowNon32[:], raw2B); err != nil {
			t.Fatal(err)
		}
		if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, rowZero[:], rawZero); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		root1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		// Same tx: physical write then logical SetState.
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowNon32[:], vMid[:]); err != nil {
			t.Fatal(err)
		}
		s2.SetState(addr, slotNon32, vFinal)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowZero[:], vMid[:]); err != nil {
			t.Fatal(err)
		}
		s2.SetState(addr, slotZero, tcommon.Hash{})
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err != nil {
			t.Fatal(err)
		}

		reader := NewPersistentHistoryReader(disk, nil, 2)
		got2B, ok2B, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowNon32[:], 1, 2)
		if err != nil || !ok2B || !bytes.Equal(got2B, raw2B) {
			t.Fatalf("raw 2B row at txNum=1: got (%x,%v,%v), want (%x,true,nil)", got2B, ok2B, err, raw2B)
		}
		gotZero, okZero, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowZero[:], 1, 2)
		if err != nil || !okZero || !bytes.Equal(gotZero, rawZero) {
			t.Fatalf("present encoded-zero row at txNum=1: got (%x,%v,%v), want (%x,true,nil)", gotZero, okZero, err, rawZero)
		}
	})

	t.Run("multi_V0_colliding_slots_retain_last_slot_prev", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		addr := testAddr(0xca)
		slot1 := tcommon.Hash{0: 0x01, 31: 0x44}
		slot2 := tcommon.Hash{0: 0x02, 31: 0x44} // slot1 < slot2, identical V0 legacy row
		v1 := tcommon.Hash{31: 0x11}
		v2 := tcommon.Hash{31: 0x22}
		v3 := tcommon.Hash{31: 0x33}
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		root1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		rowP := s2.LegacyTVMStorageRowKey(addr, slot1)
		if rowP != s2.LegacyTVMStorageRowKey(addr, slot2) {
			t.Fatal("expected V0 collision")
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		// Tx 2 writes both colliding slots (slot1=v1, slot2=v2; commit order chooses slot2=v2).
		mTx2 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slot1, v1)
		s2.SetState(addr, slot2, v2)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
			t.Fatal(err)
		}
		// Tx 3 overwrites rowP physically with v3 -> Prev at Tx 3 MUST be v2 (slot2), NOT v1 (slot1)!
		mTx3 := s2.DomainChangeJournalMark()
		if err := s2.WriteLegacyTVMStorageRow(addr, rowP, v3, nil); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3}); err != nil {
			t.Fatal(err)
		}

		reader := NewPersistentHistoryReader(disk, nil, 2)
		gotTx2, okTx2, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], 2, 3)
		if err != nil || !okTx2 || !bytes.Equal(gotTx2, v2[:]) {
			t.Fatalf("colliding row at txNum=2: got (%x,%v,%v), want last colliding slot %x", gotTx2, okTx2, err, v2)
		}
		gotTx3, okTx3, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], 3, 3)
		if err != nil || !okTx3 || !bytes.Equal(gotTx3, v3[:]) {
			t.Fatalf("colliding row at txNum=3: got (%x,%v,%v), want %x", gotTx3, okTx3, err, v3)
		}
	})
}

type anyTagComparableStructDB struct {
	ethdb.Database
	tag any // struct type is statically Comparable() == true, but dynamic []byte value panics on ==!
}

// Round-3 R2-14 & R2-15 (STATE-06/22):
//   - Struct wrapper with `any` field holding a slice must not panic in sameLatestStore.
//   - Delayed buffer flush ordering: sync(A) -> buffered-stage(B) -> sync(A) ->
//     delayed-buffer-flush(B) -> sync(A) must NOT falsely deduplicate the final sync(A).
func TestStoragePreimageDelayedBufferFlushAndAnyTagStructWrapper(t *testing.T) {
	addr := testAddr(0xcb)
	slotA := tcommon.Hash{0: 0x01, 31: 0x66}
	slotB := tcommon.Hash{0: 0x02, 31: 0x66}
	v1 := tcommon.Hash{31: 0x11}
	v2 := tcommon.Hash{31: 0x22}
	v3 := tcommon.Hash{31: 0x33}
	v4 := tcommon.Hash{31: 0x44}

	// R2-14: Static Comparable() struct carrying dynamic non-comparable `any` ([]byte) must never panic.
	anyDisk := anyTagComparableStructDB{Database: ethrawdb.NewMemoryDatabase(), tag: []byte{1}}
	if sameLatestStore(anyDisk, anyDisk) {
		t.Fatal("sameLatestStore must return false for non-pointer value wrappers")
	}
	anyDB := NewDatabaseWithConfig(anyDisk, DatabaseConfig{RecordStoragePreimages: true})
	t.Cleanup(func() { _ = anyDB.Close() })
	anyS, err := New(tcommon.Hash{}, anyDB)
	if err != nil {
		t.Fatal(err)
	}
	anyS.CreateAccount(addr, corepb.AccountType_Contract)
	anyS.SetState(addr, slotA, v1)
	if _, err := anyS.Commit(); err != nil {
		t.Fatalf("commit on anyTagComparableStructDB failed: %v", err)
	}

	// R2-15: Delayed buffer flush must not allow an intervening sync write to re-admit key into cache.
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetState(addr, slotA, v1)
	physKey := s1.LegacyTVMStorageRowKey(addr, slotA)
	if physKey != s1.LegacyTVMStorageRowKey(addr, slotB) {
		t.Fatal("expected V0 collision")
	}
	root1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Stage colliding slotB into blockbuffer WITHOUT flushing to disk yet!
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}
	buf := blockbuffer.New(disk)
	sBuf, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	sBuf.SetAccountKVIndexStore(buf)
	buf.BeginBlock(b1Hash, 1)
	sBuf.SetState(addr, slotB, v2)
	rootBuf, _, err := sBuf.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	// Intervening standalone sync commit writes slotA BEFORE buf flushes to disk:
	// must NOT re-admit physKey into storagePreimages cache!
	sMid, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	sMid.SetState(addr, slotA, v3)
	if _, _, err := sMid.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1}); err != nil {
		t.Fatal(err)
	}

	// Now delayed buffer flushes slotB onto canonical disk!
	if err := buf.Flush(disk); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotB {
		t.Fatalf("after delayed flush preimage=(%x,%v,%v), want %x", got, ok, err, slotB)
	}

	// Final standalone sync commit requests slotA: MUST write slotA (not suppressed by sMid!).
	sFinal, err := New(rootBuf, db)
	if err != nil {
		t.Fatal(err)
	}
	sFinal.SetState(addr, slotA, v4)
	if _, _, err := sFinal.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err != nil {
		t.Fatal(err)
	}
	_ = b3Hash
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
		t.Fatalf("final sync preimage=(%x,%v,%v), want %x (delayed-flush cache pollution!)", got, ok, err, slotA)
	}
}

type staticTRC10LatestReader struct {
	val int64
}

func (r staticTRC10LatestReader) GetLatest(_ tcommon.Address, domain kvdomains.KVDomain, _ []byte) ([]byte, bool, error) {
	if domain == kvdomains.AccountAssetV2 {
		return encodeAccountAuxInt64(r.val), true, nil
	}
	return nil, false, nil
}

// Round-3 R2-16 (STATE-01): Changing backing latest view must invalidate cached
// trc10Point values on resident stateObjects so reads and before-images reflect
// the new backing view.
func TestBackingViewSwitchInvalidatesTRC10PointCache(t *testing.T) {
	addr := testAddr(0xcc)
	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Normal)
	s.SetTRC10Balance(addr, 1000001, 100)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	if got := s2.GetTRC10Balance(addr, 1000001); got != 100 {
		t.Fatalf("initial GetTRC10Balance=%d, want 100", got)
	}
	// Switch backing view to one holding 555 at the same generation.
	s2.setAccountKVLatestView(staticTRC10LatestReader{val: 555}, nil)
	if got := s2.GetTRC10Balance(addr, 1000001); got != 555 {
		t.Fatalf("post-view-switch GetTRC10Balance=%d, want 555 (stale trc10Point leaked!)", got)
	}
	s2.AddTRC10Balance(addr, 1000001, 45)
	if got := s2.GetTRC10Balance(addr, 1000001); got != 600 {
		t.Fatalf("post-AddTRC10Balance=%d, want 600", got)
	}
	// Verify the dirty KV entry also captured 555 (not stale 100) as its exact pre-image!
	obj2 := s2.getStateObject(addr)
	entry, ok := lookupKVEntry(obj2.kvDirty, kvdomains.AccountAssetV2, []byte("1000001"))
	if !ok || !entry.prevLoaded || !entry.prevExists || !bytes.Equal(entry.prev, encodeAccountAuxInt64(555)) {
		t.Fatalf("post-view-switch TRC10 kvDirty before-image = (%x, loaded=%v, exists=%v), want 555",
			entry.prev, entry.prevLoaded, entry.prevExists)
	}
}

// Round-4 P1-01 (STATE-05): Layout transition A -> B -> A with durable 48B
// opt(A,K)=X (and legacy rows), with history enabled & disabled and nested
// snapshot rollback, plus clean obj.storage invalidation across layout changes.
func TestLayoutTransitionABA48BReconciliationRollbackAndCleanStorageInvalidation(t *testing.T) {
	addr := testAddr(0xd1)
	slot := tcommon.Hash{31: 0x01}
	vX := tcommon.Hash{31: 0x11}
	vY := tcommon.Hash{31: 0x22}
	vZ := tcommon.Hash{31: 0x33}
	vLeg := tcommon.Hash{31: 0x44}
	metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0xaa}, 32), Version: 1}
	metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0xbb}, 32), Version: 1}

	runABA := func(withHistory, secondSetState bool) (tcommon.Hash, tcommon.Hash) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		if withHistory {
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		}
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		optA := OptimizedStorageRowKey(addr, slot, metaA)
		if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, optA[:], vX[:]); err != nil {
			t.Fatal(err)
		}
		if withHistory {
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
		}
		root1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		if withHistory {
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		}
		m2 := s2.DomainChangeJournalMark()
		s2.SetContract(addr, metaB)
		s2.SetState(addr, slot, vY)
		s2.SetContract(addr, metaA)
		want := vY
		if secondSetState {
			s2.SetState(addr, slot, vZ)
			want = vZ
		}
		if got, err := s2.GetStateStrict(addr, slot); err != nil || got != want {
			t.Fatalf("in-block GetStateStrict=%x err=%v, want %x", got, err, want)
		}
		if withHistory {
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
		}
		root2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
		if err != nil || rebuilt != root2 {
			t.Fatalf("withHistory=%v secondSet=%v MuHash rebuild=%s err=%v, want %s", withHistory, secondSetState, rebuilt.Hex(), err, root2.Hex())
		}
		s3, err := New(root2, db)
		if err != nil {
			t.Fatal(err)
		}
		got, err := s3.GetStateStrict(addr, slot)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("withHistory=%v secondSet=%v reopened GetStateStrict=%x, want %x (stale opt(A,K) survived!)", withHistory, secondSetState, got, want)
		}
		return root2, got
	}

	for _, secondSet := range []bool{false, true} {
		rNo, gNo := runABA(false, secondSet)
		rYes, gYes := runABA(true, secondSet)
		if rNo != rYes || gNo != gYes {
			t.Fatalf("secondSet=%v history parity mismatch: no=(%s,%x) yes=(%s,%x)", secondSet, rNo.Hex(), gNo, rYes.Hex(), gYes)
		}
	}

	// Nested rollback A -> B (SetState Y) -> Snapshot -> A -> Revert -> Commit keeps opt(A,K)=X & commits legacy(B)=Y,
	// AND clean obj.storage read under temporary B does not leak after revert to A.
	t.Run("nested_rollback_and_clean_storage_invalidation", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		s1.SetState(addr, slot, vLeg)
		root1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		// Warm clean obj.storage under A, temporarily switch to B, read 0 under B, revert to A -> must reload vLeg!
		snapClean := s2.Snapshot()
		s2.SetContract(addr, metaB)
		if got := s2.GetState(addr, slot); got != (tcommon.Hash{}) {
			t.Fatalf("GetState under B=%x, want 0", got)
		}
		s2.RevertToSnapshot(snapClean)
		if got := s2.GetState(addr, slot); got != vLeg {
			t.Fatalf("GetState after revert B->A=%x, want %x (stale clean B observation survived!)", got, vLeg)
		}
	})
}

// Round-4 P1-02 & P2-09 case 1 (STATE-05): Short 1/2/8/31-byte nonzero legacy
// rows must preserve exact physical before-images for MuHash (both directly and
// after physical+logical rollback) and for cross-tx history without prior Tx2
// physical writes.
func TestShortNonZeroLegacyRowsMuHashAndCrossTxRawHistory(t *testing.T) {
	shortValues := [][]byte{
		{0x7f},
		{0x12, 0x34},
		{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef},
		bytes.Repeat([]byte{0x5a}, 31),
	}
	for _, rawShort := range shortValues {
		t.Run("len_"+string(rune('0'+len(rawShort)/10))+string(rune('0'+len(rawShort)%10)), func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })
			addr := testAddr(0xd2)
			slot := tcommon.Hash{31: byte(len(rawShort))}
			vB := tcommon.Hash{31: 0xbb}
			vC := tcommon.Hash{31: 0xcc}
			vD := tcommon.Hash{31: 0xdd}

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			legKey := s1.LegacyTVMStorageRowKey(addr, slot)
			if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], rawShort); err != nil {
				t.Fatal(err)
			}
			root1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}

			s2, err := New(root1, db)
			if err != nil {
				t.Fatal(err)
			}
			snap := s2.Snapshot()
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], vB[:]); err != nil {
				t.Fatal(err)
			}
			s2.SetState(addr, slot, vC)
			s2.RevertToSnapshot(snap)

			// Cold read + SetState(D) -> Commit -> MuHash rebuild MUST match!
			_ = s2.GetState(addr, slot)
			s2.SetState(addr, slot, vD)
			root2, err := s2.Commit()
			if err != nil {
				t.Fatal(err)
			}
			rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
			if err != nil || rebuilt != root2 {
				t.Fatalf("len=%d MuHash mismatch: rebuild=%s err=%v, want %s", len(rawShort), rebuilt.Hex(), err, root2.Hex())
			}
		})
	}

	// Cross-tx raw history (P2-09 case 1): Tx1 writes 2B & present-zero physical
	// rows; Tx2 begins directly with SetState (no prior Tx2 physical touch).
	t.Run("cross_tx_physical_2B_and_present_zero_then_SetState", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		addr := testAddr(0xd3)
		slot2B := tcommon.Hash{31: 0x01}
		slotZero := tcommon.Hash{31: 0x02}
		raw2B := []byte{0x12, 0x34}
		rawZero := make([]byte, 32)
		vFinal := tcommon.Hash{31: 0xee}
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		root1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(root1, db)
		if err != nil {
			t.Fatal(err)
		}
		row2B := s2.LegacyTVMStorageRowKey(addr, slot2B)
		rowZero := s2.LegacyTVMStorageRowKey(addr, slotZero)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		// Tx 2 writes 2B and present-zero rows physically.
		mTx2 := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, row2B[:], raw2B); err != nil {
			t.Fatal(err)
		}
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowZero[:], rawZero); err != nil {
			t.Fatal(err)
		}
		if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
			t.Fatal(err)
		}

		// Tx 3 begins directly with logical SetState (NO Tx 3 physical write!).
		mTx3 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slot2B, vFinal)
		s2.SetState(addr, slotZero, tcommon.Hash{})
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
			t.Fatal(err)
		}
		root2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
		if err != nil || rebuilt != root2 {
			t.Fatalf("cross-tx MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, root2.Hex())
		}

		reader := NewPersistentHistoryReader(disk, nil, 2)
		got2B, ok2B, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, row2B[:], 2, 3)
		if err != nil || !ok2B || !bytes.Equal(got2B, raw2B) {
			t.Fatalf("cross-tx 2B at txNum=2: got (%x,%v,%v), want (%x,true,nil)", got2B, ok2B, err, raw2B)
		}
		gotZero, okZero, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowZero[:], 2, 3)
		if err != nil || !okZero || !bytes.Equal(gotZero, rawZero) {
			t.Fatalf("cross-tx present-zero at txNum=2: got (%x,%v,%v), want (%x,true,nil)", gotZero, okZero, err, rawZero)
		}
	})
}

// Round-4 P1-03 (STATE-05): V0 colliding SetState(K1, A); SetState(K2, B); Commit()
// must invalidate clean aliased obj.storage[K1] on the retained StateDB so
// retained-vs-reopened reads and follow-up MuHash before-images match.
func TestV0CollidingLogicalSlotsRetainedStateMatchesReopenedAndMuHash(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	addr := testAddr(0xd4)
	slot1 := tcommon.Hash{0: 0x01, 31: 0x55}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x55} // slot1 < slot2, identical V0 legacy row
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}

	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s.CreateAccount(addr, corepb.AccountType_Contract)
	if s.LegacyTVMStorageRowKey(addr, slot1) != s.LegacyTVMStorageRowKey(addr, slot2) {
		t.Fatal("expected V0 collision")
	}
	s.SetState(addr, slot1, vA)
	s.SetState(addr, slot2, vB)
	s.FinalizeTransaction()
	root1, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	gotRetained := s.GetState(addr, slot1)
	gotReopened := reopened.GetState(addr, slot1)
	if gotRetained != vB || gotReopened != vB {
		t.Fatalf("V0 colliding post-commit GetState(slot1): retained=%x reopened=%x, want both %x", gotRetained, gotReopened, vB)
	}

	// Follow-up SetState on retained StateDB must use B as exact MuHash before-image!
	s.SetState(addr, slot1, vC)
	root2, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := statedomains.RebuildMuHashCommitment(disk)
	if err != nil || rebuilt != root2 {
		t.Fatalf("follow-up MuHash mismatch: rebuild=%s err=%v, want %s", rebuilt.Hex(), err, root2.Hex())
	}
}

// Round-4 P2-01 & P2-02 (STATE-05/07):
// - Unrelated child ResetAccountKV + revert preserves parent txWritten/legacyFound.
// - Same-account ResetAccountKV and FinalizeTransaction do not leak old owners.
// - Generic SetAccountKV(ContractMetadata) V0 -> V1 (Write) -> V0 invalidates V0 cache.
func TestTVMStorageChildResetRevertGenerationOwnersAndGenericMetadataTransition(t *testing.T) {
	addr := testAddr(0xd5)
	unrelated := testAddr(0xd6)
	slot1 := tcommon.Hash{0: 0x01, 31: 0x77}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x77} // collides with slot1 on V0
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	sameSalt := bytes.Repeat([]byte{0x88}, 32)
	metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Clone(sameSalt), Version: 0}
	metaV1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Clone(sameSalt), Version: 1}
	metaV0Bytes, err := statecodec.Marshal(metaV0)
	if err != nil {
		t.Fatal(err)
	}
	metaV1Bytes, err := statecodec.Marshal(metaV1)
	if err != nil {
		t.Fatal(err)
	}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, metaV0)
	s.SetState(addr, slot1, vA)
	s.CreateAccount(unrelated, corepb.AccountType_Normal)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root, s.db)
	if err != nil {
		t.Fatal(err)
	}
	store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if got, exists, alias, err := store.Read(s2, addr, slot1); err != nil || !exists || alias || got != vA {
		t.Fatalf("parent Read=(%x,%v,%v,%v)", got, exists, alias, err)
	}
	if err := store.Write(s2, addr, slot1, tcommon.Hash{}); err != nil {
		t.Fatal(err)
	}

	// Unrelated child calls ResetAccountKV and reverts!
	childSnap := s2.Snapshot()
	if err := s2.ResetAccountKV(unrelated); err != nil {
		t.Fatal(err)
	}
	s2.RevertToSnapshot(childSnap)

	// Parent MUST still observe exists=true (5,000 energy) and Prop-102 alias=true!
	if got, exists, alias, err := store.Read(s2, addr, slot1); err != nil || !exists || alias || got != (tcommon.Hash{}) {
		t.Fatalf("post-unrelated-ResetAccountKV-revert Read(slot1)=(%x,exists=%v,alias=%v,err=%v), want (0,true,false)", got, exists, alias, err)
	}
	if _, _, alias, err := store.Read(s2, addr, slot2); err != nil || !alias {
		t.Fatalf("post-unrelated-ResetAccountKV-revert Read(slot2) alias=%v err=%v, want true", alias, err)
	}

	// Same-account ResetAccountKV must scope owners by generation (no false alias in new generation!).
	if err := s2.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	s2.SetContract(addr, metaV0)
	legKey := s2.LegacyTVMStorageRowKey(addr, slot2)
	if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], vB[:]); err != nil {
		t.Fatal(err)
	}
	if got, exists, alias, err := store.Read(s2, addr, slot2); err != nil || alias || !exists || got != vB {
		t.Fatalf("new-generation colliding slot2 Read=(%x,exists=%v,alias=%v,err=%v), want (%x,true,false)", got, exists, alias, err, vB)
	}

	// Generic SetAccountKV(ContractMetadata) V0 -> V1 (Write) -> V0 must invalidate stale V0 cache!
	if err := s2.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, metaV0Bytes); err != nil {
		t.Fatal(err)
	}
	if err := store.Write(s2, addr, slot1, vA); err != nil {
		t.Fatal(err)
	}
	if err := s2.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, metaV1Bytes); err != nil {
		t.Fatal(err)
	}
	if err := store.Write(s2, addr, slot1, vB); err != nil {
		t.Fatal(err)
	}
	if err := s2.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, metaV0Bytes); err != nil {
		t.Fatal(err)
	}
	if got, exists, _, err := store.Read(s2, addr, slot1); err != nil || !exists || got != vB {
		t.Fatalf("generic metadata V0->V1->V0 Read=(%x,%v,%v), want (%x,true,nil)", got, exists, err, vB)
	}
}

// Round-4 P2-03, P2-04, P2-08 (STATE-05/14):
// - ReplaceContractStorageForOverride(optimize=true) followed by SetState(K, B) returns B in GetStateStrict.
// - SetContract(nil) -> Snapshot -> SetAccountKV(ContractMetadata, N) -> Revert -> Commit deletes ABI.
// - No-op SetState(K, X) on non-fresh contract records AccountKV + generation OCC reads for 48B optRow.
func TestOverrideSetStateGenericMetaRevertAndNegative48BOCCDependency(t *testing.T) {
	t.Run("override_optimized_then_SetState", func(t *testing.T) {
		s := newTestStateDB(t)
		addr := testAddr(0xd7)
		slot := tcommon.Hash{31: 0x03}
		vA := tcommon.Hash{31: 0xaa}
		vB := tcommon.Hash{31: 0xbb}
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.ReplaceContractStorageForOverride(addr, map[tcommon.Hash]tcommon.Hash{slot: vA}, true)
		s.SetState(addr, slot, vB)
		if got := s.GetState(addr, slot); got != vB {
			t.Fatalf("GetState=%x, want %x", got, vB)
		}
		if got, err := s.GetStateStrict(addr, slot); err != nil || got != vB {
			t.Fatalf("GetStateStrict=%x err=%v, want %x (dirty override 48B shadowed SetState!)", got, err, vB)
		}
	})

	t.Run("SetContract_nil_then_reverted_generic_SetAccountKV_deletes_ABI", func(t *testing.T) {
		addr := testAddr(0xd8)
		metaM := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "M"}
		metaN := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "N"}
		abi := &contractpb.SmartContract_ABI{Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "burn"}}}
		encodedN, err := statecodec.Marshal(metaN)
		if err != nil {
			t.Fatal(err)
		}
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, metaM)
		if err := s.WriteContractABI(addr, abi); err != nil {
			t.Fatal(err)
		}
		root1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(root1, s.db)
		if err != nil {
			t.Fatal(err)
		}
		s2.SetContract(addr, nil)
		snap := s2.Snapshot()
		if err := s2.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, encodedN); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap)
		if !s2.getStateObject(addr).contractMetaDirty {
			t.Fatal("reverted generic SetAccountKV(ContractMetadata) lost contractMetaDirty=true from SetContract(nil)")
		}
		root2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s3, err := New(root2, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if gotABI := s3.ReadContractABI(addr); gotABI != nil {
			t.Fatalf("ABI survived after SetContract(nil) + reverted generic metadata write: %+v", gotABI)
		}
	})

	t.Run("noop_SetState_records_48B_optRow_and_generation_OCC_reads", func(t *testing.T) {
		addr := testAddr(0xd9)
		slot := tcommon.Hash{31: 0x09}
		vX := tcommon.Hash{31: 0x99}
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slot, vX)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		optKey := OptimizedStorageRowKey(addr, slot, nil)
		var rec TransactionAccessRecorder
		rec.Reset(16)
		s2.SetTransactionAccessRecorder(&rec)
		s2.SetState(addr, slot, vX) // logical no-op on non-fresh contract!
		s2.SetTransactionAccessRecorder(nil)

		var sawOptRead, sawGenRead bool
		rec.Visit(func(k TransactionAccessKey, m TransactionAccessMode) bool {
			if (m & TransactionAccessRead) == 0 {
				return true
			}
			if k.Kind == TransactionAccessAccountKV && k.Address == addr && k.KVDomain == kvdomains.ContractStorage && k.LogicalKey == string(optKey[:]) {
				sawOptRead = true
			}
			if k.Kind == TransactionAccessAccountKVGeneration && k.Address == addr {
				sawGenRead = true
			}
			return true
		})
		if !sawOptRead || !sawGenRead {
			t.Fatalf("no-op SetState missing negative 48B OCC read dependency: sawOptRead=%v sawGenRead=%v", sawOptRead, sawGenRead)
		}
	})
}

// Round-4 P2-05, P2-06, P2-07 (STATE-01):
// - Sparse UnfrozenV2 {5, 9} -> versioned delete 9 + insert 6 discovered cleanly.
// - ResetAccountKV blocks pre-reset versioned TransactionAccessStorage.
// - Hydrated AddBalance+revert+unbind, hydrated+local KV+unbind, and local KV+rebind full-account.
func TestVersionedSparseUnfrozenV2ResetStorageAndDirtyHydratedUnbindRebind(t *testing.T) {
	t.Run("sparse_UnfrozenV2_delete_9_insert_6", func(t *testing.T) {
		addr := testAddr(0xda)
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Normal)
		enc5, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{Type: corepb.ResourceCode_BANDWIDTH, UnfreezeAmount: 500, UnfreezeExpireTime: 1000})
		enc9, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{Type: corepb.ResourceCode_BANDWIDTH, UnfreezeAmount: 900, UnfreezeExpireTime: 2000})
		enc6, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{Type: corepb.ResourceCode_ENERGY, UnfreezeAmount: 600, UnfreezeExpireTime: 3000})
		if err := s.SetAccountKV(addr, kvdomains.AccountUnfrozenV2Aux, accountUnfrozenV2Key(5), enc5); err != nil {
			t.Fatal(err)
		}
		if err := s.SetAccountKV(addr, kvdomains.AccountUnfrozenV2Aux, accountUnfrozenV2Key(9), enc9); err != nil {
			t.Fatal(err)
		}
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		worker, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountUnfrozenV2Aux, LogicalKey: string(accountUnfrozenV2Key(9))}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountUnfrozenV2Aux, LogicalKey: string(accountUnfrozenV2Key(6))}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: enc6}},
			},
		}
		worker.SetTransactionVersionedValueReader(reader, 2)
		got := worker.GetUnfrozenV2(addr)
		if len(got) != 2 || got[0].UnfreezeAmount != 500 || got[1].UnfreezeAmount != 600 {
			t.Fatalf("sparse versioned UnfrozenV2 = %+v, want amounts [500, 600]", got)
		}
	})

	t.Run("ResetAccountKV_blocks_pre_reset_versioned_storage", func(t *testing.T) {
		addr := testAddr(0xdb)
		slot := tcommon.Hash{31: 0x0b}
		valB := tcommon.Hash{31: 0xbb}
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		worker, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessStorage, Address: addr, StorageKey: slot}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: valB[:]}},
			},
		}
		worker.SetTransactionVersionedValueReader(reader, 2)
		if err := worker.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if got, exists := worker.GetStateWithExist(addr, slot); exists || got != (tcommon.Hash{}) {
			t.Fatalf("post-ResetAccountKV GetStateWithExist=(%x,%v), want (0,false)", got, exists)
		}
		worker.SetState(addr, slot, valB)
		if _, dirty := worker.getStateObject(addr).dirtyStorage[slot]; !dirty {
			t.Fatal("SetState(valB) after ResetAccountKV was dropped as no-op against stale versioned storage")
		}
	})

	t.Run("dirty_hydrated_revert_unbind_and_rebind_preservation", func(t *testing.T) {
		addr := testAddr(0xdc)
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 100)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		var bal999 [8]byte
		binary.BigEndian.PutUint64(bal999[:], 999)
		reader1 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
			},
		}

		// Case 1: Hydrated balance 999 -> Snapshot -> AddBalance(1) -> Revert -> Unbind -> durable 100.
		w1, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		w1.SetTransactionVersionedValueReader(reader1, 2)
		if got := w1.GetBalance(addr); got != 999 {
			t.Fatalf("hydrated GetBalance=%d, want 999", got)
		}
		snap := w1.Snapshot()
		w1.AddBalance(addr, 1)
		w1.RevertToSnapshot(snap)
		w1.SetTransactionVersionedValueReader(nil, 0)
		if got := w1.GetBalance(addr); got != 100 {
			t.Fatalf("post-revert-unbind GetBalance=%d, want durable 100 (speculative 999 leaked!)", got)
		}

		// Case 2: Hydrated balance 999 + surviving local KV write -> Unbind reloads durable 100 & keeps local KV!
		w2, err := New(root, s.db)
		if err != nil {
			t.Fatal(err)
		}
		w2.SetTransactionVersionedValueReader(reader1, 2)
		if got := w2.GetBalance(addr); got != 999 {
			t.Fatalf("hydrated w2 GetBalance=%d, want 999", got)
		}
		w2.SetTRC10Balance(addr, 1000001, 50)
		w2.SetTransactionVersionedValueReader(nil, 0)
		if got := w2.GetBalance(addr); got != 100 {
			t.Fatalf("w2 post-unbind GetBalance=%d, want durable 100", got)
		}
		if got := w2.GetTRC10Balance(addr, 1000001); got != 50 {
			t.Fatalf("w2 post-unbind local TRC10=%d, want 50", got)
		}

		// Case 3: Surviving local KV write -> rebind to full-account post-image (balance 777) preserves local KV!
		acc777 := types.NewAccount(addr, corepb.AccountType_Normal)
		acc777.SetBalance(777)
		core777, err := acc777.MarshalStorageCoreV4(addr)
		if err != nil {
			t.Fatal(err)
		}
		env777 := appendStateAccountV2Fields(nil, StateAccountVersion, core777, EmptyKVRoot, 0, tcommon.Hash{})
		reader2 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env777}},
			},
		}
		w2.SetTransactionVersionedValueReader(reader2, 3)
		if got := w2.GetBalance(addr); got != 777 {
			t.Fatalf("w2 post-rebind GetBalance=%d, want 777", got)
		}
		if got := w2.GetTRC10Balance(addr, 1000001); got != 50 {
			t.Fatalf("w2 post-rebind local TRC10=%d, want 50 (full-account rebind dropped local kvDirty!)", got)
		}
	})
}

// Round-4 P2-09 case 2 (STATE-05): Tx1 writes colliding K1=A, K2=B (K1<K2);
// Tx2 rewrites K2=C then physically overwrites P=D -> history at end of Tx1
// MUST see B (the winning higher slot at Tx2 entry), NOT A!
func TestRewrittenHigherV0CollidingSlotPreservesWinningTxBoundaryPrev(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	addr := testAddr(0xdd)
	slot1 := tcommon.Hash{0: 0x01, 31: 0x88}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x88} // slot1 < slot2, identical V0 legacy row
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	vD := tcommon.Hash{31: 0xdd}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	root1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	rowP := s2.LegacyTVMStorageRowKey(addr, slot1)
	if rowP != s2.LegacyTVMStorageRowKey(addr, slot2) {
		t.Fatal("expected V0 collision")
	}
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Tx 2 writes K1=A, K2=B.
	mTx2 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slot1, vA)
	s2.SetState(addr, slot2, vB)
	s2.FinalizeTransaction()
	if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
		t.Fatal(err)
	}

	// Tx 3 rewrites K2=C (prevDirty=true, prev=B) and then physically overwrites P=D!
	mTx3 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slot2, vC)
	if err := s2.WriteLegacyTVMStorageRow(addr, rowP, vD, nil); err != nil {
		t.Fatal(err)
	}
	s2.FinalizeTransaction()
	if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3}); err != nil {
		t.Fatal(err)
	}

	reader := NewPersistentHistoryReader(disk, nil, 2)
	gotTx2, okTx2, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], 2, 3)
	if err != nil || !okTx2 || !bytes.Equal(gotTx2, vB[:]) {
		t.Fatalf("at txNum=2: got (%x,%v,%v), want %x (K1=A wrongly beat rewritten K2=B!)", gotTx2, okTx2, err, vB)
	}
	gotTx3, okTx3, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], 3, 3)
	if err != nil || !okTx3 || !bytes.Equal(gotTx3, vD[:]) {
		t.Fatalf("at txNum=3: got (%x,%v,%v), want %x", gotTx3, okTx3, err, vD)
	}
}

// Round-4 P2-09 case 3 & P3-01 (STATE-06/22):
//   - Independent Database wrappers sharing the same diskdb coordinate preimage
//     invalidation/bypass on both buffered and sync colliding V0 writes.
//   - Oversized bypass batch jumps directly to bypassAll=true without over-allocating,
//     and duplicate keys at capacity do not trigger premature bypassAll.
func TestStoragePreimageTwoWrappersCoordinationAndBypassCap(t *testing.T) {
	addr := testAddr(0xde)
	slotA := tcommon.Hash{0: 0x01, 31: 0x99}
	slotB := tcommon.Hash{0: 0x02, 31: 0x99}
	v1 := tcommon.Hash{31: 0x11}
	v2 := tcommon.Hash{31: 0x22}
	v3 := tcommon.Hash{31: 0x33}
	v4 := tcommon.Hash{31: 0x44}

	disk := ethrawdb.NewMemoryDatabase()
	db1 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
	db2 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
	t.Cleanup(func() {
		_ = db1.Close()
		_ = db2.Close()
	})

	// 1. db1 sync commits P -> slotA (cached in db1).
	s1, err := New(tcommon.Hash{}, db1)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetState(addr, slotA, v1)
	physKey := s1.LegacyTVMStorageRowKey(addr, slotA)
	if physKey != s1.LegacyTVMStorageRowKey(addr, slotB) {
		t.Fatal("expected V0 collision")
	}
	root1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// 2. db2 stages colliding P -> slotB into delayed buffer (must bypass db1 too!).
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	buf := blockbuffer.New(disk)
	sBuf, err := New(root1, db2)
	if err != nil {
		t.Fatal(err)
	}
	sBuf.SetAccountKVIndexStore(buf)
	buf.BeginBlock(b1Hash, 1)
	sBuf.SetState(addr, slotB, v2)
	rootBuf, _, err := sBuf.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	buf.CommitBlock()

	// 3. Intervening db1 sync write slotA BEFORE delayed buffer flush must NOT re-admit physKey in db1.
	sMid, err := New(root1, db1)
	if err != nil {
		t.Fatal(err)
	}
	sMid.SetState(addr, slotA, v3)
	if _, _, err := sMid.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1}); err != nil {
		t.Fatal(err)
	}

	// 4. Delayed buffer flushes slotB onto canonical disk.
	if err := buf.Flush(disk); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotB {
		t.Fatalf("after db2 delayed flush preimage=(%x,%v,%v), want %x", got, ok, err, slotB)
	}

	// 5. db1 sync requests slotA -> MUST write slotA (not falsely deduplicated by db1!).
	sFinal, err := New(rootBuf, db1)
	if err != nil {
		t.Fatal(err)
	}
	sFinal.SetState(addr, slotA, v4)
	if _, _, err := sFinal.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
		t.Fatalf("db1 final sync preimage=(%x,%v,%v), want %x (independent wrapper cache stale!)", got, ok, err, slotA)
	}

	// P3-01: Bypass cap & duplicate-key-at-capacity check.
	t.Run("bypass_cap_and_duplicate_keys_at_capacity", func(t *testing.T) {
		cOver := newStoragePreimageCache(4096)
		oversized := make([]pendingStoragePreimageWrite, storagePreimageMaxBypassedKeys+1)
		for i := range oversized {
			oversized[i].entry = storagePreimageCacheEntry{kLo: uint64(i + 1), kHi: 1}
		}
		cOver.markBypassed(oversized)
		if !cOver.bypassAll || cOver.bypassedKeys != nil {
			t.Fatalf("oversized batch expected bypassAll=true bypassedKeys=nil, got bypassAll=%v len=%d", cOver.bypassAll, len(cOver.bypassedKeys))
		}

		cDup := newStoragePreimageCache(4096)
		exact := make([]pendingStoragePreimageWrite, storagePreimageMaxBypassedKeys)
		for i := range exact {
			exact[i].entry = storagePreimageCacheEntry{kLo: uint64(i + 1), kHi: 2}
		}
		cDup.markBypassed(exact)
		if cDup.bypassAll || len(cDup.bypassedKeys) != storagePreimageMaxBypassedKeys {
			t.Fatalf("exact-cap batch: bypassAll=%v len=%d, want false/%d", cDup.bypassAll, len(cDup.bypassedKeys), storagePreimageMaxBypassedKeys)
		}
		// Re-marking an already-bypassed duplicate key at exact capacity must NOT trigger bypassAll!
		cDup.markBypassed(exact[:1])
		if cDup.bypassAll {
			t.Fatal("duplicate key at exact capacity prematurely triggered bypassAll")
		}
		// Adding one brand-new key past capacity MUST trigger bypassAll and release map!
		cDup.markBypassed([]pendingStoragePreimageWrite{{entry: storagePreimageCacheEntry{kLo: 9999999, kHi: 3}}})
		if !cDup.bypassAll || cDup.bypassedKeys != nil {
			t.Fatalf("overflow key expected bypassAll=true bypassedKeys=nil, got bypassAll=%v len=%d", cDup.bypassAll, len(cDup.bypassedKeys))
		}
	})
}
